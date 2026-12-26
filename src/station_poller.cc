#include "muon/instrument/station_poller.hh"

#include <algorithm>
#include <cmath>
#include <utility>

namespace muon::instrument {

namespace {

std::int64_t NowUtcNs() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

// observed_at.utc_ns extraction per DTO; DQM and DAQ have no per-sample observed time (0 = not tracked).
std::int64_t ObservedUtc(const DqmStatusDto&) noexcept { return 0; }
std::int64_t ObservedUtc(const DaqStatusDto&) noexcept { return 0; }
std::int64_t ObservedUtc(const ContextStateDto& d) noexcept { return d.observed_utc_ns; }
std::int64_t ObservedUtc(const LvStatusDto& d) noexcept { return d.observed_utc_ns; }
std::int64_t ObservedUtc(const HvStatusDto& d) noexcept { return d.observed_utc_ns; }
std::int64_t ObservedUtc(const GasStatusDto& d) noexcept { return d.observed_utc_ns; }
std::int64_t ObservedUtc(const EnvStatusDto& d) noexcept { return d.observed_utc_ns; }
std::int64_t ObservedUtc(const VibrationStatusDto& d) noexcept { return d.observed_utc_ns; }
std::int64_t ObservedUtc(const PoseStatusDto& d) noexcept { return d.observed_utc_ns; }

}  // namespace

struct StationPoller::Slot {
  virtual ~Slot() = default;

  std::string name{};
  bool required{false};
  double max_age_s{5.0};
  std::function<void()> post_poll{};

  // Guarded by StationPoller::mu_.
  bool ever_ok{false};
  bool last_ok{false};
  std::chrono::steady_clock::time_point last_ok_mono{};
  std::chrono::steady_clock::time_point last_advance_mono{};
  std::int64_t last_observed_utc_ns{0};
  std::uint32_t consecutive_failures{0};

  // Performs the (blocking) client call outside the lock and returns a committer to run under it.
  virtual std::function<void(bool replay_frozen)> PollOnce() = 0;
  virtual void ExportInto(StationSnapshot& snap,
                          std::chrono::steady_clock::time_point now_mono,
                          std::int64_t now_utc_ns,
                          const StationSafetyConfig& safety,
                          bool replay_frozen) const = 0;
};

namespace {

template <typename Dto>
struct TypedSlot final : StationPoller::Slot {
  std::function<Dto()> fetch{};
  DomainView<Dto> StationSnapshot::*field{nullptr};
  std::map<std::string, DomainView<Dto>> StationSnapshot::*map_field{nullptr};
  Dto last_good{};
  Dto last_dto{};

  std::function<void(bool replay_frozen)> PollOnce() override {
    Dto dto = fetch();
    const auto now = std::chrono::steady_clock::now();
    return [this, dto = std::move(dto), now](bool replay_frozen) mutable {
      last_dto = dto;
      if (dto.ok) {
        const std::int64_t obs = ObservedUtc(dto);
        if (!ever_ok || obs != last_observed_utc_ns || obs == 0 || replay_frozen) {
          last_advance_mono = now;
        }
        last_observed_utc_ns = obs;
        ever_ok = true;
        last_ok = true;
        last_ok_mono = now;
        consecutive_failures = 0;
        last_good = std::move(dto);
      } else {
        last_ok = false;
        ++consecutive_failures;
      }
    };
  }

  void ExportInto(StationSnapshot& snap,
                  std::chrono::steady_clock::time_point now_mono,
                  std::int64_t now_utc_ns,
                  const StationSafetyConfig& safety,
                  bool replay_frozen) const override {
    DomainView<Dto>& v = (map_field != nullptr) ? (snap.*map_field)[name] : (snap.*field);
    v.configured = true;
    v.required = required;
    v.reachable = last_ok;
    v.consecutive_failures = consecutive_failures;
    v.value = ever_ok ? last_good : last_dto;
    v.age_s = ever_ok ? std::chrono::duration<double>(now_mono - last_ok_mono).count() : 1e9;

    if (!ever_ok) {
      v.fresh = false;
      v.stale_reason = "never_reachable";
      return;
    }
    if (v.age_s > max_age_s) {
      v.fresh = false;
      v.stale_reason = "unreachable_for_" + std::to_string(static_cast<int>(v.age_s)) + "s";
      return;
    }
    if (last_observed_utc_ns > 0) {
      const double since_advance =
          std::chrono::duration<double>(now_mono - last_advance_mono).count();
      if (!replay_frozen && since_advance > max_age_s) {
        v.fresh = false;
        v.stale_reason = "frozen_value";
        return;
      }
      if (safety.time_source == StationTimeSource::kLive) {
        const double obs_age_s =
            std::fabs(static_cast<double>(now_utc_ns - last_observed_utc_ns)) * 1e-9;
        if (obs_age_s > max_age_s + safety.max_clock_skew_s) {
          v.fresh = false;
          v.stale_reason = "observed_time_out_of_range";
          return;
        }
      }
    }
    v.fresh = true;
    v.stale_reason.clear();
  }
};

template <typename Dto>
std::unique_ptr<StationPoller::Slot> MakeSlot(const std::string& name,
                                              const DomainEndpointSlot& cfg,
                                              const StationSafetyConfig& safety,
                                              std::function<Dto()> fetch,
                                              DomainView<Dto> StationSnapshot::*field) {
  auto s = std::make_unique<TypedSlot<Dto>>();
  s->name = name;
  s->required = (cfg.presence == DomainPresence::kRequired);
  s->max_age_s = (cfg.max_age_s > 0.0) ? cfg.max_age_s : safety.default_max_age_s;
  s->fetch = std::move(fetch);
  s->field = field;
  return s;
}

template <typename Dto>
std::unique_ptr<StationPoller::Slot> MakeMapSlot(
    const std::string& name,
    const DomainEndpointSlot& cfg,
    const StationSafetyConfig& safety,
    std::function<Dto()> fetch,
    std::map<std::string, DomainView<Dto>> StationSnapshot::*map_field) {
  auto s = std::make_unique<TypedSlot<Dto>>();
  s->name = name;
  s->required = (cfg.presence == DomainPresence::kRequired);
  s->max_age_s = (cfg.max_age_s > 0.0) ? cfg.max_age_s : safety.default_max_age_s;
  s->fetch = std::move(fetch);
  s->map_field = map_field;
  return s;
}

}  // namespace

StationPoller::StationPoller(const StationTopology& topology,
                             IDqmServiceClient* dqm,
                             const StationDomainClients& d,
                             IDaqServiceClient* daq)
    : safety_(topology.safety), dqm_(dqm), daq_(daq), context_(d.context.get()) {
  if (dqm_ != nullptr) {
    slots_.push_back(MakeSlot<DqmStatusDto>(
        "dqm", topology.dqm, safety_, [c = dqm_]() { return c->GetStatus(); },
        &StationSnapshot::dqm));
  }
  if (daq_ != nullptr) {
    DomainEndpointSlot daq_cfg = topology.daq;
    daq_cfg.presence = DomainPresence::kOptional;
    slots_.push_back(MakeSlot<DaqStatusDto>(
        "daq", daq_cfg, safety_, [c = daq_]() { return c->GetStatus(); },
        &StationSnapshot::daq));
  }
  if (context_ != nullptr) {
    auto s = MakeSlot<ContextStateDto>(
        "regimed", topology.regimed, safety_, [c = context_]() { return c->GetContextState(); },
        &StationSnapshot::context);
    s->post_poll = [this]() {
      std::uint64_t cursor = 0;
      {
        std::lock_guard<std::mutex> lk(mu_);
        cursor = backfill_cursor_;
      }
      auto bf = context_->PollBackfill(cursor);
      if (bf.ok && bf.next_cursor > cursor) {
        std::lock_guard<std::mutex> lk(mu_);
        backfill_cursor_ = bf.next_cursor;
        backfill_queue_.push_back(std::move(bf));
      }
    };
    slots_.push_back(std::move(s));
  }
  if (d.lv) {
    slots_.push_back(MakeSlot<LvStatusDto>(
        "lv", topology.lv, safety_, [c = d.lv.get()]() { return c->GetStatus(); },
        &StationSnapshot::lv));
  }
  if (d.hv) {
    slots_.push_back(MakeSlot<HvStatusDto>(
        "hv", topology.hv, safety_, [c = d.hv.get()]() { return c->GetStatus(); },
        &StationSnapshot::hv));
  }
  if (d.gas) {
    slots_.push_back(MakeSlot<GasStatusDto>(
        "gas", topology.gas, safety_, [c = d.gas.get()]() { return c->GetStatus(); },
        &StationSnapshot::gas));
  }
  if (d.env_internal) {
    slots_.push_back(MakeSlot<EnvStatusDto>(
        "env/internal", topology.env_internal, safety_,
        [c = d.env_internal.get()]() { return c->GetStatus(); }, &StationSnapshot::env_internal));
  }
  if (d.env_external) {
    slots_.push_back(MakeSlot<EnvStatusDto>(
        "env/external", topology.env_external, safety_,
        [c = d.env_external.get()]() { return c->GetStatus(); }, &StationSnapshot::env_external));
  }
  if (d.vibration_internal) {
    slots_.push_back(MakeSlot<VibrationStatusDto>(
        "vibration/internal", topology.vibration_internal, safety_,
        [c = d.vibration_internal.get()]() { return c->GetStatus(); },
        &StationSnapshot::vibration_internal));
  }
  if (d.vibration_external) {
    slots_.push_back(MakeSlot<VibrationStatusDto>(
        "vibration/external", topology.vibration_external, safety_,
        [c = d.vibration_external.get()]() { return c->GetStatus(); },
        &StationSnapshot::vibration_external));
  }
  if (d.pose) {
    slots_.push_back(MakeSlot<PoseStatusDto>(
        "pose", topology.pose, safety_, [c = d.pose.get()]() { return c->GetStatus(); },
        &StationSnapshot::pose));
  }
  auto slot_cfg_for = [&topology](const std::string& key) {
    if (const auto* sc = topology.FindSlot(key)) {
      return *sc;
    }
    DomainEndpointSlot def{};
    def.presence = DomainPresence::kOptional;
    return def;
  };
  for (const auto& [k, cli] : d.extra_lv) {
    if (cli) {
      slots_.push_back(MakeMapSlot<LvStatusDto>(
          k, slot_cfg_for(k), safety_, [c = cli.get()]() { return c->GetStatus(); },
          &StationSnapshot::extra_lv));
    }
  }
  for (const auto& [k, cli] : d.extra_hv) {
    if (cli) {
      slots_.push_back(MakeMapSlot<HvStatusDto>(
          k, slot_cfg_for(k), safety_, [c = cli.get()]() { return c->GetStatus(); },
          &StationSnapshot::extra_hv));
    }
  }
  for (const auto& [k, cli] : d.extra_gas) {
    if (cli) {
      slots_.push_back(MakeMapSlot<GasStatusDto>(
          k, slot_cfg_for(k), safety_, [c = cli.get()]() { return c->GetStatus(); },
          &StationSnapshot::extra_gas));
    }
  }
  for (const auto& [k, cli] : d.extra_env) {
    if (cli) {
      slots_.push_back(MakeMapSlot<EnvStatusDto>(
          k, slot_cfg_for(k), safety_, [c = cli.get()]() { return c->GetStatus(); },
          &StationSnapshot::extra_env));
    }
  }
  for (const auto& [k, cli] : d.extra_vibration) {
    if (cli) {
      slots_.push_back(MakeMapSlot<VibrationStatusDto>(
          k, slot_cfg_for(k), safety_, [c = cli.get()]() { return c->GetStatus(); },
          &StationSnapshot::extra_vibration));
    }
  }
  for (const auto& [k, cli] : d.extra_pose) {
    if (cli) {
      slots_.push_back(MakeMapSlot<PoseStatusDto>(
          k, slot_cfg_for(k), safety_, [c = cli.get()]() { return c->GetStatus(); },
          &StationSnapshot::extra_pose));
    }
  }
}

StationPoller::~StationPoller() { Stop(); }

void StationPoller::SetReplayClockFrozenFn(std::function<bool()> fn) {
  std::lock_guard<std::mutex> lk(mu_);
  replay_frozen_fn_ = std::move(fn);
}

bool StationPoller::has_any_source() const noexcept { return !slots_.empty(); }

void StationPoller::Start(CycleCallback on_cycle) {
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (started_) return;
    started_ = true;
    stopping_ = false;
  }
  on_cycle_ = std::move(on_cycle);
  for (auto& s : slots_) {
    threads_.emplace_back([this, raw = s.get()]() { PollLoop(raw); });
  }
  aggregator_ = std::thread([this]() { AggregatorLoop(); });
  command_worker_ = std::thread([this]() { CommandLoop(); });
}

void StationPoller::Stop() {
  {
    std::lock_guard<std::mutex> lk(mu_);
    if (!started_) return;
    stopping_ = true;
  }
  stop_cv_.notify_all();
  {
    std::lock_guard<std::mutex> lk(cmd_mu_);
  }
  cmd_cv_.notify_all();
  for (auto& t : threads_) {
    if (t.joinable()) t.join();
  }
  threads_.clear();
  if (aggregator_.joinable()) aggregator_.join();
  if (command_worker_.joinable()) command_worker_.join();
  std::lock_guard<std::mutex> lk(mu_);
  started_ = false;
}

void StationPoller::PollLoop(Slot* slot) {
  const auto interval = std::chrono::milliseconds(std::max<std::uint32_t>(20U, safety_.poll_interval_ms));
  while (true) {
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (stopping_) return;
    }
    auto commit = slot->PollOnce();  // blocking client call happens WITHOUT holding mu_
    {
      std::function<bool()> frozen_fn;
      {
        std::lock_guard<std::mutex> lk(mu_);
        frozen_fn = replay_frozen_fn_;
      }
      const bool replay_frozen =
          (safety_.time_source == StationTimeSource::kReplay && frozen_fn && frozen_fn());
      std::lock_guard<std::mutex> lk(mu_);
      commit(replay_frozen);
    }
    if (slot->post_poll) {
      slot->post_poll();
    }
    std::unique_lock<std::mutex> lk(mu_);
    // Use system_clock wait_until (pthread_cond_timedwait) rather than steady_clock wait_for
    // (pthread_cond_clockwait), which GCC 11 libtsan does not intercept cleanly.
    if (stop_cv_.wait_until(lk, std::chrono::system_clock::now() + interval,
                            [this]() { return stopping_; })) {
      return;
    }
  }
}

StationSnapshot StationPoller::Snapshot() const {
  StationSnapshot snap{};
  snap.taken_mono = std::chrono::steady_clock::now();
  snap.taken_utc_ns = NowUtcNs();
  std::function<bool()> frozen_fn;
  {
    std::lock_guard<std::mutex> lk(mu_);
    frozen_fn = replay_frozen_fn_;
  }
  const bool replay_frozen =
      (safety_.time_source == StationTimeSource::kReplay && frozen_fn && frozen_fn());
  std::lock_guard<std::mutex> lk(mu_);
  snap.cycle = cycle_;
  for (const auto& s : slots_) {
    s->ExportInto(snap, snap.taken_mono, snap.taken_utc_ns, safety_, replay_frozen);
  }
  return snap;
}

std::vector<ContextBackfillBatchDto> StationPoller::DrainBackfill() {
  std::lock_guard<std::mutex> lk(mu_);
  std::vector<ContextBackfillBatchDto> out;
  out.swap(backfill_queue_);
  return out;
}

void StationPoller::AggregatorLoop() {
  const auto interval = std::chrono::milliseconds(std::max<std::uint32_t>(20U, safety_.poll_interval_ms));
  while (true) {
    {
      std::unique_lock<std::mutex> lk(mu_);
      // Use system_clock wait_until (pthread_cond_timedwait) rather than steady_clock wait_for
      // (pthread_cond_clockwait), which GCC 11 libtsan does not intercept cleanly.
      if (stop_cv_.wait_until(lk, std::chrono::system_clock::now() + interval,
                              [this]() { return stopping_; })) {
        return;
      }
      ++cycle_;
    }
    if (on_cycle_) {
      on_cycle_(Snapshot());
    }
  }
}

void StationPoller::Dispatch(std::function<void()> fn) {
  {
    std::lock_guard<std::mutex> lk(cmd_mu_);
    cmd_queue_.push_back(std::move(fn));
  }
  cmd_cv_.notify_all();
}

void StationPoller::WaitDispatchIdle(std::chrono::milliseconds timeout) {
  std::unique_lock<std::mutex> lk(cmd_mu_);
  // Use system_clock wait_until (pthread_cond_timedwait) rather than steady_clock wait_for
  // (pthread_cond_clockwait), which GCC 11 libtsan does not intercept cleanly.
  cmd_cv_.wait_until(lk, std::chrono::system_clock::now() + timeout,
                     [this]() { return cmd_queue_.empty() && !cmd_busy_; });
}

void StationPoller::CommandLoop() {
  while (true) {
    std::function<void()> fn;
    {
      std::unique_lock<std::mutex> lk(cmd_mu_);
      cmd_cv_.wait(lk, [this]() {
        bool stop = false;
        {
          std::lock_guard<std::mutex> lk2(mu_);
          stop = stopping_;
        }
        return stop || !cmd_queue_.empty();
      });
      if (cmd_queue_.empty()) {
        return;  // stopping with nothing pending
      }
      fn = std::move(cmd_queue_.front());
      cmd_queue_.pop_front();
      cmd_busy_ = true;
    }
    try {
      fn();
    } catch (...) {
    }
    {
      std::lock_guard<std::mutex> lk(cmd_mu_);
      cmd_busy_ = false;
    }
    cmd_cv_.notify_all();
  }
}

template <typename Dto>
std::unique_ptr<StationPoller::Slot> MakeMapSlot(
    const std::string& name,
    const DomainEndpointSlot& cfg,
    const StationSafetyConfig& safety,
    std::function<Dto()> fetch,
    std::map<std::string, DomainView<Dto>> StationSnapshot::*map_field) {
  auto s = std::make_unique<TypedSlot<Dto>>();
  s->name = name;
  s->required = (cfg.presence == DomainPresence::kRequired);
  s->max_age_s = (cfg.max_age_s > 0.0) ? cfg.max_age_s : safety.default_max_age_s;
  s->fetch = std::move(fetch);
  s->map_field = map_field;
  return s;
}

}  // namespace muon::instrument
