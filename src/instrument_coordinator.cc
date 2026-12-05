#include "muon/instrument/instrument_coordinator.hh"

#include <sys/stat.h>

#include <algorithm>
#include <cmath>
#include <fstream>
#include <future>
#include <sstream>
#include <utility>

#include <asio/dispatch.hpp>
#include <asio/post.hpp>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::instrument {

namespace {

using Json = nlohmann::json;

std::int64_t NowUtcNs() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

bool EnsureDir(const std::string& dir) {
  if (dir.empty()) {
    return false;
  }
  struct stat st {};
  if (::stat(dir.c_str(), &st) == 0 && S_ISDIR(st.st_mode)) {
    return true;
  }
  std::string current;
  for (std::size_t i = 0; i < dir.size(); ++i) {
    current.push_back(dir[i]);
    if ((dir[i] == '/' && i > 0) || i + 1 == dir.size()) {
      ::mkdir(current.c_str(), 0755);
    }
  }
  return ::stat(dir.c_str(), &st) == 0 && S_ISDIR(st.st_mode);
}

bool WriteTextFile(const std::string& path, const std::string& content) {
  std::ofstream ofs(path, std::ios::binary | std::ios::trunc);
  if (!ofs.is_open()) {
    return false;
  }
  ofs.write(content.data(), static_cast<std::streamsize>(content.size()));
  return ofs.good();
}

bool HasChannelAddress(const std::vector<ChannelAddress>& list, const ChannelAddress& addr) {
  return std::any_of(list.begin(), list.end(), [&](const ChannelAddress& a) {
    return a.adm == addr.adm && a.chip == addr.chip && a.ch == addr.ch;
  });
}

std::string JoinStrings(const std::vector<std::string>& v, const char* sep) {
  std::string out;
  for (const auto& x : v) {
    if (!out.empty()) out += sep;
    out += x;
  }
  return out;
}

bool IsNonBypassableScopeToken(std::string_view tok) noexcept {
  return tok == "*" || tok == "all" || tok == "env_internal_extreme_overtemp" ||
         tok == "env_internal_overtemp" || tok == "env_internal_condensation_risk" ||
         tok == "gas_overpressure_inlet_closed" || tok == "hv_channel_tripped" ||
         tok == "hv_local_env_interlock";
}

bool IsRecognizedBypassScopeToken(std::string_view tok) noexcept {
  if (tok == "pose_tare" || tok == "vibration" || tok == "vibration_internal_acute_shock" ||
      tok == "staleness" || tok == "maintenance_domain_ops") {
    return true;
  }
  constexpr std::string_view kReqPrefix = "required_";
  constexpr std::string_view kStaleSuffix = "_stale";
  return tok.size() > kReqPrefix.size() + kStaleSuffix.size() &&
         tok.substr(0, kReqPrefix.size()) == kReqPrefix &&
         tok.substr(tok.size() - kStaleSuffix.size()) == kStaleSuffix;
}

bool ScopeContains(const std::vector<std::string>& scope, std::string_view token) noexcept {
  return std::any_of(scope.begin(), scope.end(),
                     [&](const std::string& s) { return s == token; });
}

bool ScopeCoversHazardKey(const std::vector<std::string>& scope, std::string_view key) noexcept {
  for (const auto& tok : scope) {
    if (tok == key) return true;
    if (tok == "vibration" && key == "vibration_internal_acute_shock") return true;
    if (tok == "staleness" && key.size() > 15U && key.substr(0, 9U) == "required_" &&
        key.substr(key.size() - 6U) == "_stale") {
      return true;
    }
  }
  return false;
}

}  // namespace

InstrumentCoordinator::InstrumentCoordinator(asio::io_context& io_ctx,
                                             CoordinatorOptions options,
                                             CampaignConfig config,
                                             std::unique_ptr<IDaqServiceClient> daq_client,
                                             std::unique_ptr<IDqmServiceClient> dqm_client,
                                             std::unique_ptr<ICalibrationRunner> calib_runner,
                                             IInstrumentServer* server,
                                             StationDomainClients domain_clients)
    : io_ctx_(io_ctx),
      strand_(asio::make_strand(io_ctx)),
      tick_timer_(strand_),
      lease_timer_(strand_),
      manual_revert_timer_(strand_),
      bypass_timer_(strand_),
      options_(std::move(options)),
      config_(std::move(config)),
      daq_client_(std::move(daq_client)),
      dqm_client_(std::move(dqm_client)),
      calib_runner_(std::move(calib_runner)),
      domains_(std::move(domain_clients)),
      server_(server),
      feedback_(config_.feedback_control, config_.rate_bands),
      extrinsics_synth_(options_.topology.site) {
  EnsureDir(options_.work_dir);
  if (!options_.conditions_db_dir.empty()) {
    std::string cb_err;
    if (conditions_bridge_.Open(options_.conditions_db_dir, cb_err)) {
      // ADR-018 P1-9: restore persisted threshold_epoch_id & LKG across coordinator restarts.
      std::optional<ThresholdEpochRecord> restored;
      std::string load_err;
      if (conditions_bridge_.LoadLatestThresholdEpoch(options_.campaign_id, restored, load_err) &&
          restored.has_value() && restored->threshold_epoch_id > 0U &&
          !restored->lkg_threshold_file.empty()) {
        threshold_epoch_id_ = restored->threshold_epoch_id;
        lkg_threshold_file_ = restored->lkg_threshold_file;
        lkg_threshold_sha256_ = restored->lkg_threshold_sha256;
        active_threshold_file_ = restored->active_threshold_file.empty()
                                     ? restored->lkg_threshold_file
                                     : restored->active_threshold_file;
        active_threshold_sha256_ = restored->active_threshold_sha256.empty()
                                       ? restored->lkg_threshold_sha256
                                       : restored->active_threshold_sha256;
        nominal_threshold_file_ = lkg_threshold_file_;
        nominal_threshold_sha256_ = lkg_threshold_sha256_;
        last_baseline_run_id_ = restored->last_baseline_run_id;
        last_baseline_sha256_ = restored->last_baseline_sha256;
        if (restored->has_baseline_stats) {
          prev_baseline_median_mean_ = restored->median_mean_adc;
          prev_baseline_median_sigma_ = restored->median_sigma_adc;
          has_prev_baseline_stats_ = true;
        }
      }
    }
  }
  RefreshSnapshot();
  // ADR-018 P0-2: every domain/DQM/context endpoint is polled on its own thread; the strand only
  // consumes freshness-evaluated StationSnapshot copies and never blocks on domain HTTP.
  poller_ = std::make_unique<StationPoller>(options_.topology, dqm_client_.get(), domains_);
  if (poller_->has_any_source()) {
    poller_->Start([this](const StationSnapshot& snap) { BridgeCycle(snap); });
  }
}

InstrumentCoordinator::~InstrumentCoordinator() {
  if (poller_) {
    poller_->Stop();
  }
  try {
    tick_timer_.cancel();
    lease_timer_.cancel();
    manual_revert_timer_.cancel();
    bypass_timer_.cancel();
  } catch (...) {
  }
}

void InstrumentCoordinator::AttachServer(IInstrumentServer* server) noexcept {
  server_ = server;
}

InstrumentStatusSnapshot InstrumentCoordinator::SnapshotStatus() const {
  std::lock_guard<std::mutex> lk(snapshot_mu_);
  auto snap = snapshot_;
  const auto now = std::chrono::steady_clock::now();
  if (snap.manual_auto_revert_armed) {
    snap.manual_auto_revert_remaining_s =
        (manual_revert_deadline_ > now)
            ? std::chrono::duration<double>(manual_revert_deadline_ - now).count()
            : 0.0;
  }
  if (snap.maintenance_bypass_active) {
    snap.maintenance_bypass_remaining_s =
        (bypass_deadline_ > now)
            ? std::chrono::duration<double>(bypass_deadline_ - now).count()
            : 0.0;
  }
  return snap;
}

std::string InstrumentCoordinator::RenderOpenMetrics() const {
  const auto st = SnapshotStatus();
  std::ostringstream oss;
  oss << "# TYPE muon_instrument_state_info info\n"
      << "muon_instrument_state_info{instance_id=\"" << st.instance_id << "\",safety=\""
      << CampaignStateMachine::ToString(st.safety) << "\",lifecycle=\""
      << CampaignStateMachine::ToString(st.lifecycle) << "\",regime=\""
      << CampaignStateMachine::ToString(st.regime) << "\",noise_level=\""
      << CampaignStateMachine::ToString(st.noise_level) << "\",motion_state=\""
      << CampaignStateMachine::ToString(st.motion_state) << "\",mode=\"" << st.mode
      << "\",health=\"" << st.health << "\"} 1\n"
      << "# TYPE muon_instrument_lease_held gauge\n"
      << "muon_instrument_lease_held " << (st.lease_held ? 1 : 0) << "\n"
      << "# TYPE muon_instrument_maintenance_bypass_active gauge\n"
      << "muon_instrument_maintenance_bypass_active " << (st.maintenance_bypass_active ? 1 : 0)
      << "\n"
      << "# TYPE muon_instrument_threshold_epoch_id gauge\n"
      << "muon_instrument_threshold_epoch_id " << st.threshold_epoch_id << "\n"
      << "# TYPE muon_instrument_baselines_completed_total counter\n"
      << "muon_instrument_baselines_completed_total " << st.baselines_completed << "\n"
      << "# TYPE muon_instrument_baselines_deferred_excavating_total counter\n"
      << "muon_instrument_baselines_deferred_excavating_total "
      << st.baselines_deferred_excavating << "\n"
      << "# TYPE muon_instrument_canaries_passed_total counter\n"
      << "muon_instrument_canaries_passed_total " << st.canaries_passed << "\n"
      << "# TYPE muon_instrument_canaries_failed_total counter\n"
      << "muon_instrument_canaries_failed_total " << st.canaries_failed << "\n"
      << "# TYPE muon_instrument_rollbacks_total counter\n"
      << "muon_instrument_rollbacks_total " << st.rollbacks_executed << "\n"
      << "# TYPE muon_instrument_safety_preemptions_total counter\n"
      << "muon_instrument_safety_preemptions_total " << st.safety_preemptions_executed << "\n"
      << "# TYPE muon_instrument_feedback_blank_epochs_total counter\n"
      << "muon_instrument_feedback_blank_epochs_total " << st.feedback_blank_epochs << "\n"
      << "# TYPE muon_instrument_hot_strips_masked gauge\n"
      << "muon_instrument_hot_strips_masked " << st.hot_strips_masked_runtime << "\n"
      << "# TYPE muon_instrument_transitions_total counter\n"
      << "muon_instrument_transitions_total " << st.transitions_total << "\n"
      << "# TYPE muon_instrument_trigger_rate_1s_hz gauge\n"
      << "muon_instrument_trigger_rate_1s_hz " << st.latest_trigger_rate_1s_hz << "\n"
      << "# TYPE muon_instrument_conditions_iovs_written_total counter\n"
      << "muon_instrument_conditions_iovs_written_total{subsystem=\"gas_gain_env\"} "
      << st.gas_gain_iovs_written << "\n"
      << "muon_instrument_conditions_iovs_written_total{subsystem=\"detector_attitude\"} "
      << st.attitude_iovs_written << "\n"
      << "muon_instrument_conditions_iovs_written_total{subsystem=\"station_extrinsics\"} "
      << st.extrinsics_iovs_written << "\n"
      << "muon_instrument_conditions_iovs_written_total{subsystem=\"context_interval\"} "
      << st.context_iovs_written << "\n"
      << "# EOF\n";
  return oss.str();
}

ControlActionResult InstrumentCoordinator::RequestStartCampaign() {
  std::promise<ControlActionResult> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, &prom]() {
    ControlActionResult res{};
    if (shutting_down_) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "SHUTTING_DOWN";
      res.detail = "Coordinator is shutting down.";
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }
    if (fsm_.is_safety_tripped()) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "SAFETY_INTERLOCKED";
      res.detail = "Cannot start autonomous campaign while SafetySupervisor is interlocked (" +
                   safety_reason_ + "). Acknowledge safety after clearing hazard.";
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }
    CancelManualAutoRevert();
    if (fsm_.is_autonomous()) {
      res.ok = true;
      res.status_code = 200;
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }
    const auto rec = fsm_.Handle(CampaignEvent::kStartAutonomous);
    if (!rec.accepted) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "INVALID_STATE_TRANSITION";
      res.detail = "Cannot start autonomous campaign from current state.";
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }
    last_error_.clear();
    RefreshSnapshot();
    EmitEvent("muon.instrument.campaign_started", "info", rec.summary);
    ScheduleTick(std::chrono::milliseconds(10));
    res.ok = true;
    res.status_code = 200;
    res.snapshot = SnapshotStatus();
    prom.set_value(std::move(res));
  });
  return fut.get();
}

ControlActionResult InstrumentCoordinator::RequestStopCampaign() {
  std::promise<ControlActionResult> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, &prom]() {
    ControlActionResult res{};
    CancelManualAutoRevert();
    tick_timer_.cancel();
    lease_timer_.cancel();
    const auto rec = fsm_.Handle(CampaignEvent::kStopCampaign);
    HandleTeardownFromTransition(rec);
    StopDaqIfRunning();
    ReleaseLeaseIfHeld();
    RefreshSnapshot();
    EmitEvent("muon.instrument.campaign_stopped", "info",
              rec.accepted ? rec.summary : "Campaign already idle");
    res.ok = true;
    res.status_code = 200;
    res.snapshot = SnapshotStatus();
    prom.set_value(std::move(res));
  });
  return fut.get();
}

ControlActionResult InstrumentCoordinator::RequestSetMode(const ModeChangeRequest& req) {
  std::promise<ControlActionResult> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, req, &prom]() {
    ControlActionResult res{};
    if (req.mode != "autonomous" && req.mode != "manual") {
      res.ok = false;
      res.status_code = 400;
      res.error_code = "INVALID_MODE";
      res.detail = "Mode must be 'autonomous' or 'manual'.";
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }

    if (req.mode == "manual") {
      tick_timer_.cancel();
      lease_timer_.cancel();
      const auto rec = fsm_.Handle(CampaignEvent::kEnterManualHold);
      HandleTeardownFromTransition(rec);
      StopDaqIfRunning();
      ReleaseLeaseIfHeld();

      std::uint32_t revert_s = 0;
      if (req.has_auto_revert_override) {
        revert_s = req.auto_revert_seconds;
      } else if (config_.control_lease.manual_auto_revert_enabled) {
        revert_s = config_.control_lease.manual_auto_revert_seconds;
      }
      if (revert_s > 0U) {
        ArmManualAutoRevert(revert_s);
      } else {
        CancelManualAutoRevert();
      }
      RefreshSnapshot();
      EmitEvent("muon.instrument.mode_changed",
                "info",
                "Switched to manual mode; DAQ lease released (SafetySupervisor remains active)",
                Json{{"mode", "manual"},
                     {"reason", req.reason},
                     {"auto_revert_seconds", revert_s}}
                    .dump());
      res.ok = true;
      res.status_code = 200;
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }

    // mode == "autonomous"
    if (fsm_.is_safety_tripped()) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "SAFETY_INTERLOCKED";
      res.detail = "Cannot resume autonomous mode while SafetySupervisor is interlocked (" +
                   safety_reason_ + ").";
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }
    CancelManualAutoRevert();
    if (!fsm_.is_autonomous()) {
      const auto rec = fsm_.Handle(CampaignEvent::kResumeAutonomous);
      if (!rec.accepted) {
        res.ok = false;
        res.status_code = 409;
        res.error_code = "INVALID_STATE_TRANSITION";
        res.detail = "Cannot resume autonomous mode from current state.";
        res.snapshot = SnapshotStatus();
        prom.set_value(std::move(res));
        return;
      }
      last_error_.clear();
      RefreshSnapshot();
      EmitEvent("muon.instrument.mode_changed",
                "info",
                "Resumed autonomous mode",
                Json{{"mode", "autonomous"}, {"reason", req.reason}}.dump());
      ScheduleTick(std::chrono::milliseconds(10));
    }
    res.ok = true;
    res.status_code = 200;
    res.snapshot = SnapshotStatus();
    prom.set_value(std::move(res));
  });
  return fut.get();
}

ControlActionResult InstrumentCoordinator::RequestSafetyAck(const SafetyAckRequest& req) {
  std::promise<ControlActionResult> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, req, &prom]() {
    ControlActionResult res{};
    // Non-blocking: reads the poller's latest freshness-evaluated snapshot (no domain HTTP here).
    const auto assessment = AssessHazards(poller_ ? poller_->Snapshot() : StationSnapshot{});
    const auto effective = SelectEffectiveHazard(assessment);
    if (effective.has_value()) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "HAZARD_STILL_ACTIVE";
      res.detail = "Cannot clear safety interlock; hazard still present: " + effective->key +
                   (effective->detail.empty() ? "" : " (" + effective->detail + ")");
      RefreshSnapshot();
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }

    if (domains_.vibration_internal) {
      auto* vi = domains_.vibration_internal.get();
      const std::string reason = req.reason.empty() ? "operator_ack" : req.reason;
      DispatchDomainCommand([vi, reason]() { (void)vi->AckShock(reason); });
    }
    const auto rec = fsm_.Handle(CampaignEvent::kSafetyAckReset);
    safety_reason_.clear();
    last_error_.clear();
    RefreshSnapshot();
    EmitEvent("muon.instrument.safety_acknowledged",
              "info",
              rec.accepted ? rec.summary : "Safety already normal",
              Json{{"reason", req.reason}}.dump());
    res.ok = true;
    res.status_code = 200;
    res.snapshot = SnapshotStatus();
    prom.set_value(std::move(res));
  });
  return fut.get();
}

ControlActionResult InstrumentCoordinator::RequestSafetyBypass(const SafetyBypassRequest& req) {
  std::promise<ControlActionResult> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, req, &prom]() {
    ControlActionResult res{};
    if (req.ttl_seconds > 86400U) {
      res.ok = false;
      res.status_code = 400;
      res.error_code = "TTL_TOO_LARGE";
      res.detail = "maintenance_bypass ttl_seconds must be <= 86400.";
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }

    if (req.ttl_seconds == 0U) {
      CancelMaintenanceBypass();
      if (poller_) {
        const auto a = AssessHazards(poller_->Snapshot());
        const auto eff = SelectEffectiveHazard(a);
        if (eff.has_value()) {
          TriggerSafetyPreemption(eff->key, eff->hard_shutdown, eff->detail);
        }
      }
    } else {
      if (req.operator_id.empty()) {
        res.ok = false;
        res.status_code = 400;
        res.error_code = "OPERATOR_ID_REQUIRED";
        res.detail = "maintenance_bypass requires a non-empty operator_id.";
        res.snapshot = SnapshotStatus();
        prom.set_value(std::move(res));
        return;
      }
      if (req.scope.empty()) {
        res.ok = false;
        res.status_code = 400;
        res.error_code = "BYPASS_SCOPE_REQUIRED";
        res.detail =
            "maintenance_bypass requires an explicit non-empty scope list of bypassable hazards/ops.";
        res.snapshot = SnapshotStatus();
        prom.set_value(std::move(res));
        return;
      }
      for (const auto& tok : req.scope) {
        if (IsNonBypassableScopeToken(tok)) {
          res.ok = false;
          res.status_code = 400;
          res.error_code = "NON_BYPASSABLE_HAZARD";
          res.detail = "Hazard/scope '" + tok + "' is non-bypassable and cannot be suppressed.";
          res.snapshot = SnapshotStatus();
          prom.set_value(std::move(res));
          return;
        }
        if (!IsRecognizedBypassScopeToken(tok)) {
          res.ok = false;
          res.status_code = 400;
          res.error_code = "INVALID_BYPASS_SCOPE";
          res.detail = "Unrecognized maintenance_bypass scope token: '" + tok + "'.";
          res.snapshot = SnapshotStatus();
          prom.set_value(std::move(res));
          return;
        }
      }

      ArmMaintenanceBypass(req.ttl_seconds, req.reason, req.operator_id, req.scope);
      const std::uint32_t ttl = req.ttl_seconds;
      const std::string audited_reason =
          req.operator_id + (req.reason.empty() ? "" : (": " + req.reason));
      const bool allow_pose_tare = ScopeContains(req.scope, "pose_tare");
      const bool allow_domain_ops = ScopeContains(req.scope, "maintenance_domain_ops");
      auto* lv = allow_domain_ops ? domains_.lv.get() : nullptr;
      auto* hv = allow_domain_ops ? domains_.hv.get() : nullptr;
      auto* gas = allow_domain_ops ? domains_.gas.get() : nullptr;
      auto* pose = allow_pose_tare ? domains_.pose.get() : nullptr;
      if (lv || hv || gas || pose) {
        DispatchDomainCommand([lv, hv, gas, pose, ttl, audited_reason]() {
          if (lv) (void)lv->SetMaintenanceBypass(ttl, audited_reason);
          if (hv) (void)hv->SetMaintenanceBypass(ttl, audited_reason);
          if (gas) (void)gas->SetMaintenanceBypass(ttl, audited_reason);
          if (pose) (void)pose->SetMaintenanceBypass(ttl, audited_reason);
        });
      }
    }

    RefreshSnapshot();
    res.ok = true;
    res.status_code = 200;
    res.snapshot = SnapshotStatus();
    prom.set_value(std::move(res));
  });
  return fut.get();
}

void InstrumentCoordinator::Shutdown() {
  // Join poll/aggregator threads first (outside the strand) so no new snapshots are posted.
  if (poller_) {
    poller_->WaitDispatchIdle(std::chrono::milliseconds(3000));
    poller_->Stop();
  }
  std::promise<void> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, &prom]() {
    shutting_down_ = true;
    CancelManualAutoRevert();
    CancelMaintenanceBypass();
    tick_timer_.cancel();
    lease_timer_.cancel();
    const auto rec = fsm_.Handle(CampaignEvent::kStopCampaign);
    HandleTeardownFromTransition(rec);
    StopDaqIfRunning();
    ReleaseLeaseIfHeld();
    conditions_bridge_.Close();
    RefreshSnapshot();
    prom.set_value();
  });
  fut.get();
}

void InstrumentCoordinator::ScheduleTick(std::chrono::milliseconds delay) {
  if (shutting_down_) {
    return;
  }
  tick_timer_.expires_after(delay);
  tick_timer_.async_wait([this](const asio::error_code& ec) {
    if (ec || shutting_down_) {
      return;
    }
    OnTick();
  });
}

void InstrumentCoordinator::DispatchDomainCommand(std::function<void()> fn) {
  if (poller_) {
    poller_->Dispatch(std::move(fn));
  } else {
    fn();
  }
}

InstrumentCoordinator::HazardAssessment InstrumentCoordinator::AssessHazards(
    const StationSnapshot& snap) const {
  HazardAssessment a{};
  auto add_hazard = [&a](const std::string& key,
                         const std::string& detail,
                         bool hard,
                         bool bypassable) {
    a.hazards.push_back(ActiveHazard{key, detail, hard, bypassable});
  };
  // Staleness supervision (ADR-018 P0-3): required -> bypassable hazard, optional -> degraded.
  auto check_fresh = [&](const auto& view, const char* name) {
    if (!view.configured || view.fresh) {
      return;
    }
    const std::string why = view.stale_reason.empty() ? "stale" : view.stale_reason;
    if (view.required) {
      add_hazard(std::string("required_") + name + "_stale", why, /*hard=*/false,
                 /*bypassable=*/true);
    } else {
      a.degraded.push_back(std::string(name) + ":" + why);
    }
  };
  check_fresh(snap.dqm, "dqm");
  check_fresh(snap.context, "regimed");
  check_fresh(snap.lv, "lv");
  check_fresh(snap.hv, "hv");
  check_fresh(snap.gas, "gas");
  check_fresh(snap.env_internal, "env_internal");
  check_fresh(snap.env_external, "env_external");
  check_fresh(snap.vibration_internal, "vibration_internal");
  check_fresh(snap.vibration_external, "vibration_external");
  check_fresh(snap.pose, "pose");

  // Physical hazards are evaluated ONLY from fresh values (never trust stale data).
  // ADR-018 P0-4: extreme overtemp, overtemp, condensation, overpressure, and HV trips/local
  // env interlocks are NON-BYPASSABLE physical safety interlocks.
  if (snap.hv.configured && snap.hv.fresh) {
    if (snap.hv.value.local_env_interlocked) {
      add_hazard("hv_local_env_interlock", snap.hv.value.local_env_interlock_reason,
                 /*hard=*/false, /*bypassable=*/false);
    }
    for (const auto& ch : snap.hv.value.channels) {
      if (ch.tripped || ch.state == "tripped") {
        add_hazard("hv_channel_tripped", ch.channel_id, /*hard=*/false, /*bypassable=*/false);
        break;
      }
    }
  }
  if (snap.gas.configured && snap.gas.fresh) {
    const auto& g = snap.gas.value;
    if (g.pressure_protection_state == "inlet_forced_closed" || g.box_pressure_kpa >= 2.0) {
      add_hazard("gas_overpressure_inlet_closed",
                 "box_pressure_kpa=" + std::to_string(g.box_pressure_kpa),
                 /*hard=*/false, /*bypassable=*/false);
    }
  }
  if (snap.env_internal.configured && snap.env_internal.fresh) {
    const auto& e = snap.env_internal.value;
    if (e.temperature_c >= 65.0) {
      add_hazard("env_internal_extreme_overtemp",
                 "temperature_c=" + std::to_string(e.temperature_c),
                 /*hard=*/true, /*bypassable=*/false);
    } else if (e.temperature_c >= 55.0) {
      add_hazard("env_internal_overtemp",
                 "temperature_c=" + std::to_string(e.temperature_c),
                 /*hard=*/false, /*bypassable=*/false);
    } else if (e.humidity_rh >= 85.0 || (e.temperature_c - e.dewpoint_c) < 2.0) {
      add_hazard("env_internal_condensation_risk",
                 "rh=" + std::to_string(e.humidity_rh) +
                     " dewpoint_margin_c=" + std::to_string(e.temperature_c - e.dewpoint_c),
                 /*hard=*/false, /*bypassable=*/false);
    }
  }
  if (snap.vibration_internal.configured && snap.vibration_internal.fresh &&
      snap.vibration_internal.value.shock_detected) {
    add_hazard("vibration_internal_acute_shock",
               "peak_g=" + std::to_string(snap.vibration_internal.value.peak_g),
               /*hard=*/false, /*bypassable=*/true);
  }
  return a;
}

bool InstrumentCoordinator::IsHazardBypassed(const ActiveHazard& h) const noexcept {
  if (!maintenance_bypass_active_ || !h.bypassable) {
    return false;
  }
  return ScopeCoversHazardKey(maintenance_bypass_scope_, h.key);
}

std::optional<InstrumentCoordinator::ActiveHazard> InstrumentCoordinator::SelectEffectiveHazard(
    const HazardAssessment& assessment) const {
  std::optional<ActiveHazard> chosen;
  for (const auto& h : assessment.hazards) {
    if (IsHazardBypassed(h)) {
      continue;
    }
    if (!chosen.has_value() || (h.hard_shutdown && !chosen->hard_shutdown) ||
        (!h.bypassable && chosen->bypassable && !chosen->hard_shutdown)) {
      chosen = h;
    }
  }
  return chosen;
}

void InstrumentCoordinator::BridgeCycle(const StationSnapshot& snap) {
  // Runs on the poller aggregator thread: ConditionsBridge is internally synchronized and its
  // fsync'd SQLite writes stay off the coordinator strand. Only FRESH values are persisted.
  if (conditions_bridge_.IsOpen()) {
    const bool is_replay =
        (options_.topology.safety.time_source == StationTimeSource::kReplay);
    auto pick_ts = [is_replay, &snap](std::int64_t domain_utc_ns) noexcept -> std::int64_t {
      if (domain_utc_ns > 0) return domain_utc_ns;
      return is_replay ? 0 : snap.taken_utc_ns;
    };

    std::string run_id;
    AttitudeInput attitude{};
    std::optional<RingPositionInput> ring_pos{};
    {
      std::lock_guard<std::mutex> lk(bridge_mu_);
      run_id = bridge_run_id_;
      if (snap.pose.configured && snap.pose.fresh) {
        const auto& ps = snap.pose.value;
        latest_attitude_.observed_utc_ns = pick_ts(ps.observed_utc_ns);
        latest_attitude_.roll_deg = ps.roll_deg;
        latest_attitude_.pitch_deg = ps.pitch_deg;
        latest_attitude_.yaw_deg = ps.yaw_deg;
        latest_attitude_.tare_locked = ps.tare_locked;
        latest_attitude_.tilt_shifted = ps.tilt_shifted;
      }
      if (snap.context.configured && snap.context.fresh && snap.context.value.has_ring_no) {
        RingPositionInput rp{};
        rp.valid = true;
        rp.ring_no = snap.context.value.ring_no;
        rp.has_chainage_m = snap.context.value.has_chainage_m;
        rp.chainage_m = snap.context.value.chainage_m;
        rp.position_source = "tbm_ring_log";
        rp.revision = 1;
        rp.valid_from_utc_ns = pick_ts(snap.context.value.observed_utc_ns);
        latest_ring_pos_ = rp;
      }
      attitude = latest_attitude_;
      ring_pos = latest_ring_pos_;
    }

    std::uint64_t errors = 0;
    auto note = [&errors](bool ok) {
      if (!ok) ++errors;
    };

    // GasGainEnv(t) from fresh env/internal + gas + hv only.
    const bool have_env = snap.env_internal.configured && snap.env_internal.fresh;
    const bool have_gas = snap.gas.configured && snap.gas.fresh;
    const bool have_hv = snap.hv.configured && snap.hv.fresh;
    if (have_env || have_gas || have_hv) {
      GasGainBridgeSample gg{};
      gg.observed_utc_ns = 0;
      if (have_env) {
        const auto& e = snap.env_internal.value;
        gg.box_temperature_c = e.temperature_c;
        gg.box_humidity_rh = e.humidity_rh;
        if (e.has_pressure_kpa) gg.ambient_baro_kpa = e.pressure_kpa;
        gg.observed_utc_ns = std::max(gg.observed_utc_ns, e.observed_utc_ns);
      } else if (snap.env_external.configured && snap.env_external.fresh &&
                 snap.env_external.value.has_pressure_kpa) {
        gg.ambient_baro_kpa = snap.env_external.value.pressure_kpa;
      }
      if (have_gas) {
        gg.box_pressure_gauge_kpa = snap.gas.value.box_pressure_kpa;
        gg.observed_utc_ns = std::max(gg.observed_utc_ns, snap.gas.value.observed_utc_ns);
      }
      if (have_hv) {
        for (const auto& ch : snap.hv.value.channels) {
          if (ch.role == "drift") {
            gg.drift_voltage_v = ch.voltage_v;
          } else {
            gg.mesh_voltages_v.push_back(ch.voltage_v);
          }
        }
        gg.observed_utc_ns = std::max(gg.observed_utc_ns, snap.hv.value.observed_utc_ns);
      }
      gg.observed_utc_ns = pick_ts(gg.observed_utc_ns);
      if (gg.observed_utc_ns > 0) {
        bool emitted = false;
        std::string sha, err;
        note(conditions_bridge_.MaybeRecordGasGainEnv(gg, options_.campaign_id, run_id, emitted,
                                                      sha, err));
      }
    }

    if (snap.pose.configured && snap.pose.fresh && attitude.observed_utc_ns > 0) {
      bool emitted = false;
      std::string sha, err;
      note(conditions_bridge_.MaybeRecordDetectorAttitude(attitude, options_.campaign_id, run_id,
                                                          emitted, sha, err));
    }
    if ((snap.pose.configured && snap.pose.fresh) || ring_pos.has_value()) {
      if (attitude.observed_utc_ns == 0) {
        attitude.observed_utc_ns =
            (ring_pos.has_value() && ring_pos->valid_from_utc_ns > 0)
                ? ring_pos->valid_from_utc_ns
                : pick_ts(0);
      }
      if (attitude.observed_utc_ns > 0) {
        const bool shock = snap.vibration_internal.configured && snap.vibration_internal.fresh &&
                           snap.vibration_internal.value.shock_detected;
        const auto ext = extrinsics_synth_.Synthesize(attitude, ring_pos);
        bool emitted = false;
        std::string sha, err;
        note(conditions_bridge_.MaybeRecordStationExtrinsics(ext, options_.campaign_id, run_id,
                                                             /*force_write=*/shock, emitted, sha,
                                                             err));
      }
    }

    // Reconciled rev >= 2 backfill fetched off-strand by the context poll thread.
    if (poller_) {
      for (const auto& bf : poller_->DrainBackfill()) {
        for (const auto& ci : bf.context_intervals) {
          std::string sha, err;
          note(conditions_bridge_.RecordContextInterval(ci, run_id, sha, err));
        }
        for (const auto& ri : bf.ring_intervals) {
          AttitudeInput att = attitude;
          if (att.observed_utc_ns == 0) att.observed_utc_ns = ri.valid_from_utc_ns;
          const auto ext = extrinsics_synth_.Synthesize(att, ri);
          bool emitted = false;
          std::string sha, err;
          note(conditions_bridge_.MaybeRecordStationExtrinsics(
              ext, options_.campaign_id, run_id, /*force_write=*/true, emitted, sha, err));
        }
      }
    }
    if (errors > 0U) {
      std::lock_guard<std::mutex> lk(bridge_mu_);
      bridge_write_errors_ += errors;
    }
  }

  asio::post(strand_, [this, snap]() { OnStationSnapshot(snap); });
}

void InstrumentCoordinator::OnStationSnapshot(const StationSnapshot& snap) {
  if (shutting_down_) {
    return;
  }
  latest_snapshot_ = snap;

  // 1. World-state blackboard (online == fresh).
  world_domains_.lv_online = snap.lv.configured && snap.lv.fresh;
  world_domains_.hv_online = snap.hv.configured && snap.hv.fresh;
  world_domains_.gas_online = snap.gas.configured && snap.gas.fresh;
  world_domains_.env_internal_online = snap.env_internal.configured && snap.env_internal.fresh;
  world_domains_.env_external_online = snap.env_external.configured && snap.env_external.fresh;
  world_domains_.vibration_internal_online =
      snap.vibration_internal.configured && snap.vibration_internal.fresh;
  world_domains_.vibration_external_online =
      snap.vibration_external.configured && snap.vibration_external.fresh;
  world_domains_.pose_online = snap.pose.configured && snap.pose.fresh;
  world_domains_.regimed_online = snap.context.configured && snap.context.fresh;

  if (world_domains_.hv_online) {
    double mean_mesh = 0.0;
    int n_mesh = 0;
    bool ramping = false;
    bool tripped = false;
    for (const auto& ch : snap.hv.value.channels) {
      if (ch.role != "drift") {
        mean_mesh += ch.voltage_v;
        ++n_mesh;
      }
      ramping = ramping || ch.state == "ramping_up" || ch.state == "ramping_down";
      tripped = tripped || ch.tripped || ch.state == "tripped";
    }
    world_domains_.mean_mesh_voltage_v = (n_mesh > 0) ? mean_mesh / n_mesh : 0.0;
    world_domains_.hv_ramping = ramping;
    world_domains_.hv_tripped = tripped;
  } else {
    world_domains_.hv_ramping = false;
  }
  if (world_domains_.gas_online) {
    world_domains_.box_pressure_kpa = snap.gas.value.box_pressure_kpa;
    world_domains_.gas_flow_in_sccm = snap.gas.value.flow_in_sccm;
  }
  if (world_domains_.env_internal_online) {
    world_domains_.box_temp_c = snap.env_internal.value.temperature_c;
    world_domains_.box_humidity_rh = snap.env_internal.value.humidity_rh;
  }
  if (world_domains_.env_external_online) {
    world_domains_.ambient_temp_c = snap.env_external.value.temperature_c;
  }
  if (world_domains_.vibration_internal_online) {
    world_domains_.vib_internal_vel_mm_s = snap.vibration_internal.value.vel_norm_mm_s;
    world_domains_.vib_shock_detected = snap.vibration_internal.value.shock_detected;
  }
  if (world_domains_.vibration_external_online) {
    world_domains_.vib_external_vel_mm_s = snap.vibration_external.value.vel_norm_mm_s;
  }
  world_domains_.vib_transmissibility =
      (world_domains_.vibration_internal_online && world_domains_.vibration_external_online &&
       world_domains_.vib_external_vel_mm_s > 0.01)
          ? world_domains_.vib_internal_vel_mm_s / world_domains_.vib_external_vel_mm_s
          : 0.0;
  if (world_domains_.pose_online) {
    world_domains_.pose_roll_deg = snap.pose.value.roll_deg;
    world_domains_.pose_pitch_deg = snap.pose.value.pitch_deg;
    world_domains_.pose_yaw_deg = snap.pose.value.yaw_deg;
    world_domains_.pose_tilt_shifted = snap.pose.value.tilt_shifted;
  }

  // 2. Orthogonal OperationalContext sync from fresh muon_regimed state.
  if (world_domains_.regimed_online) {
    const auto& ctx = snap.context.value;
    regime_label_ = ctx.regime_label;
    context_origin_tier_ = ctx.origin_tier;
    context_disagreement_ = ctx.disagreement_active;
    if (ctx.has_ring_no) {
      world_domains_.has_ring_no = true;
      world_domains_.ring_no = ctx.ring_no;
    }
    if (ctx.noise_level != fsm_.noise_level()) {
      CampaignEvent nev = CampaignEvent::kNoiseQuiet;
      if (ctx.noise_level == ContextNoiseLevel::kElevatedCoherent) {
        nev = CampaignEvent::kNoiseElevatedCoherent;
      } else if (ctx.noise_level == ContextNoiseLevel::kExtreme) {
        nev = CampaignEvent::kNoiseExtreme;
      }
      const auto rec = fsm_.Handle(nev);
      if (rec.accepted) {
        EmitEvent("muon.instrument.regime_changed",
                  ctx.noise_level == ContextNoiseLevel::kQuiet ? "info" : "warning",
                  "Operational context noise switched to " +
                      std::string(CampaignStateMachine::ToString(ctx.noise_level)),
                  Json{{"noise_level", std::string(CampaignStateMachine::ToString(ctx.noise_level))},
                       {"regime_label", ctx.regime_label},
                       {"origin_tier", ctx.origin_tier}}
                      .dump());
        if (conditions_bridge_.IsOpen()) {
          ContextIntervalBridgeRecord irec{};
          irec.campaign_id = options_.campaign_id;
          irec.revision = 1;
          irec.noise_level = std::string(CampaignStateMachine::ToString(ctx.noise_level));
          irec.motion_state = std::string(CampaignStateMachine::ToString(ctx.motion_state));
          irec.regime_label = ctx.regime_label;
          irec.confidence = ctx.confidence;
          irec.origin_tier = ctx.origin_tier;
          irec.start_utc_ns = (ctx.observed_utc_ns > 0) ? ctx.observed_utc_ns : snap.taken_utc_ns;
          std::string sha, err;
          std::string run_id;
          {
            std::lock_guard<std::mutex> lk(bridge_mu_);
            run_id = bridge_run_id_;
          }
          (void)conditions_bridge_.RecordContextInterval(irec, run_id, sha, err);
        }
      }
    }
    if (ctx.motion_state != fsm_.motion_state()) {
      (void)fsm_.Handle(ctx.motion_state == ContextMotionState::kMoving
                            ? CampaignEvent::kMotionMoving
                            : CampaignEvent::kMotionStationary);
    }
  }

  // 3. Hazard + staleness supervision (ADR-018 P0-4: non-bypassable hazards always preempt).
  const auto a = AssessHazards(snap);
  degraded_detail_ = JoinStrings(a.degraded, ", ");
  const auto eff = SelectEffectiveHazard(a);
  if (eff.has_value()) {
    TriggerSafetyPreemption(eff->key, eff->hard_shutdown, eff->detail);
  } else if (!fsm_.is_safety_tripped()) {
    if (!a.degraded.empty() && fsm_.safety() == SafetySupervisorState::kNormal) {
      const auto rec = fsm_.Handle(CampaignEvent::kSafetyDegrade);
      if (rec.accepted) {
        EmitEvent("muon.instrument.safety_degraded", "warning",
                  "Optional station domain(s) stale or unreachable: " + degraded_detail_,
                  Json{{"degraded", a.degraded}}.dump());
      }
    } else if (a.degraded.empty() && fsm_.safety() == SafetySupervisorState::kDegraded) {
      const auto rec = fsm_.Handle(CampaignEvent::kSafetyNormal);
      if (rec.accepted) {
        EmitEvent("muon.instrument.safety_recovered", "info",
                  "All configured station domains fresh again");
      }
    }
  }
  RefreshSnapshot();
}

void InstrumentCoordinator::TriggerSafetyPreemption(const std::string& reason,
                                                    bool hard_shutdown,
                                                    const std::string& detail) {
  const bool already_tripped = fsm_.is_safety_tripped() && (safety_reason_ == reason);
  safety_reason_ = reason;
  last_error_ = "Safety preemption: " + reason + (detail.empty() ? "" : " (" + detail + ")");

  const auto rec =
      fsm_.Handle(hard_shutdown ? CampaignEvent::kSafetyShutdown : CampaignEvent::kSafetyInterlock);
  HandleTeardownFromTransition(rec);

  if (!already_tripped) {
    ++safety_preemptions_executed_;
    // Downward lease-exempt safety verbs run on the poller's command worker so a slow or hung
    // domain endpoint can never block the strand (works in ManualHold and Idle too).
    auto* hv = domains_.hv.get();
    auto* lv = domains_.lv.get();
    DispatchDomainCommand([hv, lv, reason, hard_shutdown]() {
      if (hv) {
        if (hard_shutdown) {
          (void)hv->Abort(reason);
        } else {
          (void)hv->SafeStandby(reason);
        }
      }
      if (hard_shutdown && lv) {
        (void)lv->SafeStandby(reason);
      }
    });
    StopDaqIfRunning();
    EmitEvent("muon.instrument.safety_preempted",
              "critical",
              "SafetySupervisor preempted station (" + reason + ")",
              Json{{"reason", reason},
                   {"detail", detail},
                   {"hard_shutdown", hard_shutdown},
                   {"safety_state", std::string(CampaignStateMachine::ToString(fsm_.safety()))},
                   {"lifecycle", std::string(CampaignStateMachine::ToString(fsm_.lifecycle()))}}
                  .dump());
  }
}

void InstrumentCoordinator::ScheduleLeaseRenew() {
  if (shutting_down_ || !lease_held_) {
    return;
  }
  const std::uint32_t ttl_s = std::max<std::uint32_t>(10U, config_.control_lease.lease_ttl_seconds);
  const auto renew_period = std::chrono::seconds(std::max<std::uint32_t>(3U, ttl_s / 3U));
  lease_timer_.expires_after(renew_period);
  lease_timer_.async_wait([this](const asio::error_code& ec) {
    if (ec || shutting_down_ || !lease_held_) {
      return;
    }
    OnLeaseRenew();
  });
}

void InstrumentCoordinator::OnLeaseRenew() {
  if (!daq_client_ || !lease_held_) {
    return;
  }
  const auto res = daq_client_->RenewLease(
      lease_id_, static_cast<double>(config_.control_lease.lease_ttl_seconds));
  if (!res.ok) {
    const auto acq = daq_client_->AcquireLease(
        options_.instance_id, static_cast<double>(config_.control_lease.lease_ttl_seconds),
        lease_id_);
    if (acq.ok) {
      lease_id_ = acq.lease_id;
      lease_held_ = true;
    } else if (acq.locked_by_other) {
      lease_held_ = false;
      lease_id_.clear();
      last_error_ = "DAQ control lease preempted: " + acq.error;
      EmitEvent("muon.instrument.lease_lost", "critical", last_error_);
      const auto rec = fsm_.Handle(CampaignEvent::kFatalFault);
      HandleTeardownFromTransition(rec);
      RefreshSnapshot();
      return;
    }
  }
  ScheduleLeaseRenew();
}

void InstrumentCoordinator::ArmManualAutoRevert(std::uint32_t seconds) {
  manual_auto_revert_armed_ = true;
  manual_revert_deadline_ = std::chrono::steady_clock::now() + std::chrono::seconds(seconds);
  manual_revert_timer_.expires_after(std::chrono::seconds(seconds));
  manual_revert_timer_.async_wait([this](const asio::error_code& ec) {
    if (ec || shutting_down_) {
      return;
    }
    manual_auto_revert_armed_ = false;
    if (fsm_.lifecycle() == CampaignLifecycleState::kManualHold && !fsm_.is_safety_tripped()) {
      const auto rec = fsm_.Handle(CampaignEvent::kResumeAutonomous);
      if (rec.accepted) {
        RefreshSnapshot();
        EmitEvent("muon.instrument.manual_auto_reverted",
                  "warning",
                  "Manual hold auto-revert timer expired; resuming autonomous mode");
        ScheduleTick(std::chrono::milliseconds(10));
      }
    }
  });
}

void InstrumentCoordinator::CancelManualAutoRevert() {
  manual_auto_revert_armed_ = false;
  manual_revert_timer_.cancel();
}

void InstrumentCoordinator::ArmMaintenanceBypass(std::uint32_t ttl_seconds,
                                                 const std::string& reason,
                                                 const std::string& operator_id,
                                                 const std::vector<std::string>& scope) {
  maintenance_bypass_active_ = true;
  maintenance_bypass_reason_ = reason;
  maintenance_bypass_operator_id_ = operator_id;
  maintenance_bypass_scope_ = scope;
  bypass_deadline_ = std::chrono::steady_clock::now() + std::chrono::seconds(ttl_seconds);
  bypass_timer_.expires_after(std::chrono::seconds(ttl_seconds));
  EmitEvent("muon.instrument.maintenance_bypass_armed",
            "warning",
            "Armed scoped TTL maintenance bypass by " + operator_id,
            Json{{"ttl_seconds", ttl_seconds},
                 {"reason", reason},
                 {"operator_id", operator_id},
                 {"scope", scope}}
                .dump());
  bypass_timer_.async_wait([this](const asio::error_code& ec) {
    if (ec || shutting_down_) {
      return;
    }
    maintenance_bypass_active_ = false;
    maintenance_bypass_reason_.clear();
    maintenance_bypass_operator_id_.clear();
    maintenance_bypass_scope_.clear();
    EmitEvent("muon.instrument.maintenance_bypass_expired",
              "warning",
              "Maintenance bypass TTL expired; re-evaluating station safety");
    if (poller_) {
      const auto a = AssessHazards(poller_->Snapshot());
      const auto eff = SelectEffectiveHazard(a);
      if (eff.has_value()) {
        TriggerSafetyPreemption(eff->key, eff->hard_shutdown, eff->detail);
      }
    }
    RefreshSnapshot();
  });
}

void InstrumentCoordinator::CancelMaintenanceBypass() {
  maintenance_bypass_active_ = false;
  maintenance_bypass_reason_.clear();
  maintenance_bypass_operator_id_.clear();
  maintenance_bypass_scope_.clear();
  bypass_timer_.cancel();
}

void InstrumentCoordinator::HandleTeardownFromTransition(const StateTransitionRecord& rec) {
  if (rec.active_exits_triggered > 0U) {
    calib_capture_running_ = false;
    canary_running_ = false;
    StopDaqIfRunning();
  }
  if (rec.autonomous_exits_triggered > 0U) {
    lease_timer_.cancel();
    ReleaseLeaseIfHeld();
  }
}

void InstrumentCoordinator::StopDaqIfRunning() {
  if (!daq_client_) {
    return;
  }
  const auto st = daq_client_->GetStatus();
  if (!st.ok) {
    return;
  }
  if (st.state == "running" || st.state == "starting") {
    (void)daq_client_->Stop(lease_id_);
  }
}

void InstrumentCoordinator::ReleaseLeaseIfHeld() {
  if (!daq_client_ || !lease_held_) {
    lease_held_ = false;
    lease_id_.clear();
    return;
  }
  (void)daq_client_->ReleaseLease(lease_id_);
  lease_held_ = false;
  lease_id_.clear();
}

bool InstrumentCoordinator::EnsureDaqReadyForConfigure() {
  if (!daq_client_) {
    return false;
  }
  auto st = daq_client_->GetStatus();
  if (!st.ok) {
    last_error_ = "DAQ unreachable: " + st.error;
    return false;
  }
  if (st.state == "running" || st.state == "starting") {
    (void)daq_client_->Stop(lease_id_);
    st = daq_client_->GetStatus();
  }
  if (st.state == "fault") {
    (void)daq_client_->Reset(lease_id_);
    st = daq_client_->GetStatus();
  }
  if (st.state == "disconnected") {
    const auto conn = daq_client_->Connect(lease_id_);
    if (!conn.ok) {
      last_error_ = "DAQ connect failed: " + conn.error;
      return false;
    }
  }
  return true;
}

bool InstrumentCoordinator::StartPhysicsWithThreshold(const std::string& threshold_file,
                                                      const std::string& threshold_sha256,
                                                      const std::string& run_type,
                                                      std::string& error_out) {
  if (!EnsureDaqReadyForConfigure()) {
    error_out = last_error_;
    return false;
  }
  DaqConfigureParams params{};
  params.work_mode = "cosmic";
  params.fired_strips = config_.trigger.fired_strips;
  params.trigger_layers = config_.trigger.trigger_layers;
  params.threshold_file = threshold_file;
  params.campaign_id = options_.campaign_id;
  params.run_type = run_type;
  params.trigger_threshold_config_sha256 = threshold_sha256;
  params.threshold_epoch_id =
      (run_type == "canary") ? (threshold_epoch_id_ + 1U) : threshold_epoch_id_;

  const auto cfg_res = daq_client_->Configure(params, lease_id_);
  if (!cfg_res.ok) {
    error_out = "DAQ configure(" + run_type + ") failed: " + cfg_res.error;
    return false;
  }
  const auto start_res = daq_client_->Start(lease_id_);
  if (!start_res.ok) {
    error_out = "DAQ start(" + run_type + ") failed: " + start_res.error;
    return false;
  }
  const auto run_man = daq_client_->GetCurrentRun();
  if (run_man.ok && !run_man.run_id.empty()) {
    current_run_id_ = run_man.run_id;
    std::lock_guard<std::mutex> lk(bridge_mu_);
    bridge_run_id_ = current_run_id_;
  }
  return true;
}

void InstrumentCoordinator::PollDqmAndContext(DqmStatusDto& dqm_out) {
  // Non-blocking: DQM and context are polled off-strand by StationPoller (ADR-018 P0-2).
  const StationSnapshot snap = poller_ ? poller_->Snapshot() : StationSnapshot{};
  if (snap.dqm.configured && snap.dqm.fresh) {
    dqm_out = snap.dqm.value;
    latest_rate_1s_hz_ = dqm_out.trigger_rate_1s_hz;
    latest_rate_10s_hz_ = dqm_out.trigger_rate_10s_hz;
  } else {
    dqm_out = DqmStatusDto{};
    dqm_out.ok = false;
    dqm_out.error = snap.dqm.configured ? ("dqm stale: " + snap.dqm.stale_reason) : "dqm not configured";
  }

  // Context noise/motion sync happens in OnStationSnapshot from fresh muon_regimed state. When
  // regimed is absent or stale, fall back cleanly to muon_dqm's intrinsic regime classification.
  const bool regimed_fresh = snap.context.configured && snap.context.fresh;
  if (!regimed_fresh && dqm_out.ok) {
    context_origin_tier_ = "muon_intrinsic";
    regime_label_ = (dqm_out.regime == AcousticRegime::kExcavating) ? "dqm_coherent_burst" : "quiet";
    if (dqm_out.regime == AcousticRegime::kExcavating &&
        fsm_.regime() == AcousticRegime::kQuiet) {
      const auto rec = fsm_.Handle(CampaignEvent::kRegimeExcavating);
      if (rec.accepted) {
        EmitEvent("muon.instrument.regime_changed",
                  "warning",
                  "Acoustic regime switched to EXCAVATING (DQM intrinsic fallback)",
                  Json{{"regime", "EXCAVATING"}, {"source", dqm_out.regime_source}}.dump());
      }
    } else if (dqm_out.regime == AcousticRegime::kQuiet &&
               fsm_.regime() == AcousticRegime::kExcavating) {
      const auto rec = fsm_.Handle(CampaignEvent::kRegimeQuiet);
      if (rec.accepted) {
        EmitEvent("muon.instrument.regime_changed",
                  "info",
                  "Acoustic regime returned to QUIET",
                  Json{{"regime", "QUIET"}, {"source", dqm_out.regime_source}}.dump());
      }
    }
  }

  if (dqm_out.ok) {
    FeedbackObservation fobs{};
    fobs.mono_now = std::chrono::steady_clock::now();
    fobs.trigger_rate_hz = dqm_out.trigger_rate_1s_hz;
    fobs.is_quiet_regime = (fsm_.regime() == AcousticRegime::kQuiet);
    fobs.hv_ramping = world_domains_.hv_ramping;
    latest_feedback_ = feedback_.Observe(fobs);
  }
}

void InstrumentCoordinator::OnTick() {
  if (shutting_down_ || !fsm_.is_autonomous()) {
    RefreshSnapshot();
    return;
  }

  switch (fsm_.lifecycle()) {
    case CampaignLifecycleState::kBootstrap:
      StepBootstrap();
      break;
    case CampaignLifecycleState::kCalibrating:
      StepCalibrating();
      break;
    case CampaignLifecycleState::kCanaryVerify:
      StepCanaryVerify();
      break;
    case CampaignLifecycleState::kRunningPhysics:
      StepRunningPhysics();
      break;
    case CampaignLifecycleState::kPausedExcavating:
      StepPausedExcavating();
      break;
    case CampaignLifecycleState::kPausedMoving:
      StepPausedMoving();
      break;
    case CampaignLifecycleState::kEmiBackoff:
      StepEmiBackoff();
      break;
    case CampaignLifecycleState::kRollbackPending:
      StepRollbackPending();
      break;
    case CampaignLifecycleState::kIdle:
    case CampaignLifecycleState::kManualHold:
    case CampaignLifecycleState::kSafeFault:
      break;
  }
  RefreshSnapshot();
}

void InstrumentCoordinator::StepBootstrap() {
  if (!daq_client_) {
    last_error_ = "No DAQ client configured";
    const auto rec = fsm_.Handle(CampaignEvent::kFatalFault);
    HandleTeardownFromTransition(rec);
    return;
  }

  if (!lease_held_) {
    const auto lease = daq_client_->AcquireLease(
        options_.instance_id, static_cast<double>(config_.control_lease.lease_ttl_seconds));
    if (!lease.ok) {
      last_error_ = "Failed to acquire DAQ lease: " + lease.error;
      EmitEvent("muon.instrument.bootstrap_retry", "warning", last_error_);
      ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
      return;
    }
    lease_held_ = true;
    lease_id_ = lease.lease_id;
    ScheduleLeaseRenew();
  }

  if (!EnsureDaqReadyForConfigure()) {
    EmitEvent("muon.instrument.bootstrap_retry", "warning", last_error_);
    ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
    return;
  }

  if (config_.baseline_schedule.startup_baseline || lkg_threshold_file_.empty()) {
    (void)fsm_.Handle(CampaignEvent::kBootstrapReady);
    calib_capture_running_ = false;
    ScheduleTick(std::chrono::milliseconds(10));
    return;
  }

  std::string err;
  if (!StartPhysicsWithThreshold(lkg_threshold_file_, lkg_threshold_sha256_, "cosmic", err)) {
    last_error_ = err;
    ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
    return;
  }
  active_threshold_file_ = lkg_threshold_file_;
  active_threshold_sha256_ = lkg_threshold_sha256_;
  (void)fsm_.Handle(CampaignEvent::kCanaryPassed);
  ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
}

void InstrumentCoordinator::StepCalibrating() {
  const auto now = std::chrono::steady_clock::now();

  if (!calib_capture_running_) {
    if (!EnsureDaqReadyForConfigure()) {
      EmitEvent("muon.instrument.calibration_retry", "warning", last_error_);
      ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
      return;
    }

    DaqConfigureParams params{};
    params.work_mode = "baseline";
    params.fired_strips = config_.trigger.fired_strips;
    params.trigger_layers = config_.trigger.trigger_layers;
    params.campaign_id = options_.campaign_id;
    params.run_type = "baseline_calib";

    const auto cfg_res = daq_client_->Configure(params, lease_id_);
    if (!cfg_res.ok) {
      last_error_ = "DAQ configure(baseline) failed: " + cfg_res.error;
      EmitEvent("muon.instrument.calibration_failed", "critical", last_error_);
      const auto rec = fsm_.Handle(CampaignEvent::kCanaryFailed);
      HandleTeardownFromTransition(rec);
      ScheduleTick(std::chrono::milliseconds(50));
      return;
    }
    const auto start_res = daq_client_->Start(lease_id_);
    if (!start_res.ok) {
      last_error_ = "DAQ start(baseline) failed: " + start_res.error;
      EmitEvent("muon.instrument.calibration_failed", "critical", last_error_);
      const auto rec = fsm_.Handle(CampaignEvent::kCanaryFailed);
      HandleTeardownFromTransition(rec);
      ScheduleTick(std::chrono::milliseconds(50));
      return;
    }

    calib_capture_running_ = true;
    calib_capture_started_ = now;
    calib_capture_started_utc_ns_ = NowUtcNs();
    EmitEvent("muon.instrument.baseline_started", "info", "Started 0x0F baseline capture");
    ScheduleTick(std::chrono::milliseconds(options_.baseline_poll_step_ms));
    return;
  }

  const auto elapsed_s = std::chrono::duration<double>(now - calib_capture_started_).count();
  if (elapsed_s < static_cast<double>(config_.baseline_schedule.duration_seconds)) {
    ScheduleTick(std::chrono::milliseconds(options_.baseline_poll_step_ms));
    return;
  }

  (void)daq_client_->Stop(lease_id_);
  calib_capture_running_ = false;

  const auto run = daq_client_->GetCurrentRun();
  std::string resolved_run_dir = run.run_dir;
  if (resolved_run_dir.empty() && !run.run_id.empty() && !options_.daq_output_dir.empty()) {
    resolved_run_dir = options_.daq_output_dir + "/" + run.run_id;
  }
  if (!run.ok || resolved_run_dir.empty()) {
    last_error_ = "Failed to fetch baseline run manifest/dir: " + run.error;
    EmitEvent("muon.instrument.calibration_failed", "critical", last_error_);
    const auto rec = fsm_.Handle(CampaignEvent::kCanaryFailed);
    HandleTeardownFromTransition(rec);
    ScheduleTick(std::chrono::milliseconds(50));
    return;
  }

  last_baseline_run_id_ = run.run_id;
  ++cycle_seq_;
  const std::string cycle_dir = options_.work_dir + "/cycle_" + std::to_string(cycle_seq_);
  EnsureDir(cycle_dir);

  BaselineExtractRequest ext_req{};
  ext_req.input_path = resolved_run_dir;
  ext_req.out_csv = cycle_dir + "/pedestal_calibration.csv";
  ext_req.out_meta = cycle_dir + "/pedestal_calibration.meta.json";
  ext_req.channel_map_path = options_.channel_map_path;
  ext_req.conditions_db_dir = options_.conditions_db_dir;
  ext_req.contracts_dir = options_.contracts_dir;
  ext_req.regime = fsm_.regime();
  ext_req.campaign_id = options_.campaign_id;
  ext_req.snapshot_id = options_.campaign_id + "-ped-" + std::to_string(cycle_seq_);
  ext_req.valid_from_utc_ns = calib_capture_started_utc_ns_;

  const auto ext_res = calib_runner_->ExtractBaseline(ext_req);
  if (!ext_res.ok) {
    last_error_ = "Baseline extraction failed: " + ext_res.error;
    EmitEvent("muon.instrument.calibration_failed", "critical", last_error_);
    const auto rec = fsm_.Handle(CampaignEvent::kCanaryFailed);
    HandleTeardownFromTransition(rec);
    ScheduleTick(std::chrono::milliseconds(50));
    return;
  }

  if (!options_.conditions_db_dir.empty() && !ext_res.pedestal_iov_published) {
    // ADR-018 D4: without a pedestal IOV HitCalibrator silently falls back to static defaults.
    EmitEvent("muon.instrument.pedestal_iov_missing",
              "warning",
              "Baseline extracted but no pedestal IOV was published to conditions.db",
              Json{{"pedestal_sha256", ext_res.sha256}}.dump());
  }

  ++baselines_completed_;
  has_completed_baseline_ = true;
  last_baseline_completed_ = std::chrono::steady_clock::now();
  baseline_deferral_active_ = false;
  last_baseline_sha256_ = ext_res.sha256;

  // ADR-018 §D4: Once initial threshold epoch is established (`!lkg_threshold_file_.empty()`),
  // `frozen` (default) and `monitor_only` policies keep FPGA 0x04 thresholds fixed while
  // PedestalCalibration IOVs update downstream `HitCalibrator` continuously!
  if (!lkg_threshold_file_.empty()) {
    if (config_.hardware_threshold_policy == HardwareThresholdPolicy::kFrozen ||
        config_.hardware_threshold_policy == HardwareThresholdPolicy::kSafetyGuardOnly ||
        config_.rethreshold_policy == RethresholdPolicy::kFrozen ||
        config_.rethreshold_policy == RethresholdPolicy::kMonitorOnly) {
      prev_baseline_median_mean_ = ext_res.median_mean_adc;
      prev_baseline_median_sigma_ = ext_res.median_sigma_adc;
      has_prev_baseline_stats_ = true;
      std::string err;
      if (StartPhysicsWithThreshold(lkg_threshold_file_, lkg_threshold_sha256_, "cosmic", err)) {
        active_threshold_file_ = lkg_threshold_file_;
        active_threshold_sha256_ = lkg_threshold_sha256_;
        PersistThresholdEpochState();
        EmitEvent("muon.instrument.baseline_frozen_epoch",
                  "info",
                  "Recorded new PedestalCalibration IOV; keeping frozen FPGA threshold epoch",
                  Json{{"pedestal_sha256", ext_res.sha256},
                       {"threshold_epoch_id", threshold_epoch_id_}}
                      .dump());
        (void)fsm_.Handle(CampaignEvent::kCanaryPassed);
        ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
        return;
      }
    } else if (has_prev_baseline_stats_ && runtime_hot_mask_.empty()) {
      const double d_mean = std::fabs(ext_res.median_mean_adc - prev_baseline_median_mean_);
      const double d_sigma_ratio =
          (prev_baseline_median_sigma_ > 1e-6)
              ? std::fabs(ext_res.median_sigma_adc - prev_baseline_median_sigma_) /
                    prev_baseline_median_sigma_
              : 0.0;
      if (d_mean < config_.thresholds.drift_deadband_mean_adc &&
          d_sigma_ratio < config_.thresholds.drift_deadband_sigma_ratio) {
        std::string err;
        if (StartPhysicsWithThreshold(lkg_threshold_file_, lkg_threshold_sha256_, "cosmic", err)) {
          active_threshold_file_ = lkg_threshold_file_;
          active_threshold_sha256_ = lkg_threshold_sha256_;
          EmitEvent("muon.instrument.baseline_within_deadband",
                    "info",
                    "Baseline drift within deadband; keeping active LKG threshold",
                    Json{{"delta_mean_adc", d_mean}, {"delta_sigma_ratio", d_sigma_ratio}}.dump());
          (void)fsm_.Handle(CampaignEvent::kCanaryPassed);
          ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
          return;
        }
      }
    }
  }

  prev_baseline_median_mean_ = ext_res.median_mean_adc;
  prev_baseline_median_sigma_ = ext_res.median_sigma_adc;
  has_prev_baseline_stats_ = true;

  const std::string cfg_json_path = cycle_dir + "/campaign_config.resolved.json";
  WriteTextFile(cfg_json_path, SerializeCampaignConfigToJson(config_));

  BuildThresholdsRequest bld_req{};
  bld_req.pedestal_csv = ext_res.out_csv;
  bld_req.pedestal_meta = ext_res.out_meta;
  bld_req.campaign_config_path = cfg_json_path;
  bld_req.out_csv = cycle_dir + "/trigger_threshold_config.csv";
  bld_req.out_meta = cycle_dir + "/trigger_threshold_config.meta.json";
  bld_req.daq_th_csv = cycle_dir + "/daq_thresholds.csv";
  bld_req.channel_map_path = options_.channel_map_path;
  bld_req.conditions_db_dir = options_.conditions_db_dir;
  bld_req.contracts_dir = options_.contracts_dir;
  bld_req.snapshot_id = options_.campaign_id + "-th-" + std::to_string(cycle_seq_);
  bld_req.hot_mask_overlay = runtime_hot_mask_;

  const auto bld_res = calib_runner_->BuildThresholds(bld_req);
  if (!bld_res.ok || !bld_res.plane_budget_ok) {
    last_error_ = "Threshold build rejected: " + bld_res.error;
    EmitEvent("muon.instrument.threshold_build_rejected", "critical", last_error_);
    const auto rec = fsm_.Handle(CampaignEvent::kCanaryFailed);
    HandleTeardownFromTransition(rec);
    ScheduleTick(std::chrono::milliseconds(50));
    return;
  }

  candidate_threshold_file_ = bld_res.daq_th_csv.empty() ? bld_res.out_csv : bld_res.daq_th_csv;
  candidate_threshold_sha256_ = bld_res.sha256;
  canary_running_ = false;
  (void)fsm_.Handle(CampaignEvent::kBaselineComplete);
  ScheduleTick(std::chrono::milliseconds(10));
}

void InstrumentCoordinator::StepCanaryVerify() {
  const auto now = std::chrono::steady_clock::now();

  if (!canary_running_) {
    std::string err;
    if (!StartPhysicsWithThreshold(
            candidate_threshold_file_, candidate_threshold_sha256_, "canary", err)) {
      last_error_ = err;
      ++canaries_failed_;
      EmitEvent("muon.instrument.canary_failed", "critical", last_error_);
      (void)fsm_.Handle(CampaignEvent::kCanaryFailed);
      ScheduleTick(std::chrono::milliseconds(50));
      return;
    }

    const auto daq_st = daq_client_->GetStatus();
    canary_start_frames_ = daq_st.ok ? daq_st.valid_frames : 0U;
    canary_running_ = true;
    canary_started_ = now;
    canary_samples_ = 0U;
    canary_violations_ = 0U;
    EmitEvent("muon.instrument.canary_started",
              "info",
              "Started 0x0B canary verification",
              Json{{"threshold_sha256", candidate_threshold_sha256_},
                   {"duration_seconds", config_.rate_bands.canary_duration_seconds}}
                  .dump());
    ScheduleTick(std::chrono::milliseconds(options_.canary_poll_step_ms));
    return;
  }

  DqmStatusDto dqm{};
  PollDqmAndContext(dqm);
  const auto daq_st = daq_client_->GetStatus();
  if (!daq_st.ok || daq_st.state == "fault" || daq_st.health == "fault") {
    canary_running_ = false;
    ++canaries_failed_;
    last_error_ = "DAQ entered fault during canary verification";
    EmitEvent("muon.instrument.canary_failed", "critical", last_error_);
    (void)fsm_.Handle(CampaignEvent::kCanaryFailed);
    ScheduleTick(std::chrono::milliseconds(50));
    return;
  }

  const double elapsed_s = std::chrono::duration<double>(now - canary_started_).count();
  if (dqm.ok && elapsed_s >= std::min(1.0, 0.5 * config_.rate_bands.canary_duration_seconds)) {
    ++canary_samples_;
    const double rate = dqm.trigger_rate_1s_hz;
    const bool rate_too_high =
        (fsm_.regime() == AcousticRegime::kQuiet) && (rate > config_.rate_bands.abs_max_hz);
    const bool rate_too_low = (rate < config_.rate_bands.abs_min_hz);
    if (rate_too_high || rate_too_low) {
      ++canary_violations_;
    }
  }

  if (elapsed_s < static_cast<double>(config_.rate_bands.canary_duration_seconds)) {
    ScheduleTick(std::chrono::milliseconds(options_.canary_poll_step_ms));
    return;
  }

  canary_running_ = false;
  (void)daq_client_->Stop(lease_id_);

  const bool no_frames =
      (daq_st.valid_frames <= canary_start_frames_) && (!dqm.ok || dqm.frames == 0U);
  const bool rate_failed = (canary_samples_ > 0U) && (canary_violations_ * 2U > canary_samples_);
  if (no_frames || rate_failed) {
    ++canaries_failed_;
    last_error_ = no_frames ? "Canary produced zero frames"
                            : ("Canary rate out of bounds [" +
                               std::to_string(config_.rate_bands.abs_min_hz) + ", " +
                               std::to_string(config_.rate_bands.abs_max_hz) + "] Hz (observed " +
                               std::to_string(latest_rate_1s_hz_) + " Hz)");
    EmitEvent("muon.instrument.canary_failed",
              "critical",
              last_error_,
              Json{{"threshold_sha256", candidate_threshold_sha256_},
                   {"violations", canary_violations_},
                   {"samples", canary_samples_},
                   {"latest_rate_1s_hz", latest_rate_1s_hz_}}
                  .dump());
    (void)fsm_.Handle(CampaignEvent::kCanaryFailed);
    ScheduleTick(std::chrono::milliseconds(50));
    return;
  }

  ++canaries_passed_;
  ++threshold_epoch_id_;
  feedback_.NoteEpochChange("threshold_epoch_" + std::to_string(threshold_epoch_id_), now);
  if (latest_rate_1s_hz_ > 0.0) {
    feedback_.ResetBaselineReference(latest_rate_1s_hz_);
  }

  lkg_threshold_file_ = candidate_threshold_file_;
  lkg_threshold_sha256_ = candidate_threshold_sha256_;
  active_threshold_file_ = lkg_threshold_file_;
  active_threshold_sha256_ = lkg_threshold_sha256_;
  if (!dual_profile_excavating_active_) {
    nominal_threshold_file_ = lkg_threshold_file_;
    nominal_threshold_sha256_ = lkg_threshold_sha256_;
  }
  PersistThresholdEpochState();

  std::string err;
  if (!StartPhysicsWithThreshold(active_threshold_file_, active_threshold_sha256_, "cosmic", err)) {
    last_error_ = err;
    EmitEvent("muon.instrument.physics_start_failed", "critical", last_error_);
    (void)fsm_.Handle(CampaignEvent::kCanaryFailed);
    ScheduleTick(std::chrono::milliseconds(50));
    return;
  }

  EmitEvent("muon.instrument.canary_passed",
            "info",
            "Canary verified; promoted threshold snapshot to LKG and started cosmic run",
            Json{{"lkg_threshold_sha256", lkg_threshold_sha256_},
                 {"threshold_epoch_id", threshold_epoch_id_},
                 {"latest_rate_1s_hz", latest_rate_1s_hz_}}
                .dump());
  (void)fsm_.Handle(CampaignEvent::kCanaryPassed);
  ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
}

void InstrumentCoordinator::StepRunningPhysics() {
  const auto now = std::chrono::steady_clock::now();
  DqmStatusDto dqm{};
  PollDqmAndContext(dqm);

  // 1. Check motion policy when station is MOVING.
  if (fsm_.motion_state() == ContextMotionState::kMoving &&
      config_.motion_policy == MotionPolicy::kPauseRunsWhileMoving) {
    StopDaqIfRunning();
    EmitEvent("muon.instrument.moving_backoff",
              "warning",
              "Paused DAQ while station is MOVING (pause_runs_while_moving)");
    (void)fsm_.Handle(CampaignEvent::kEnterMovingBackoff);
    ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
    return;
  }

  // 2. Check TBM microphonics policy when EXCAVATING.
  if (fsm_.regime() == AcousticRegime::kExcavating) {
    if (config_.microphonics.policy == MicrophonicsMode::kStandbyVibrationBackoff) {
      StopDaqIfRunning();
      EmitEvent("muon.instrument.excavating_backoff",
                "warning",
                "Paused DAQ during TBM EXCAVATING microphonics (standby_vibration_backoff)");
      (void)fsm_.Handle(CampaignEvent::kEnterExcavatingBackoff);
      ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
      return;
    }
  }

  // 3. Check scheduled interleaved 0x0F baseline cadence (preferentially deferred to QUIET).
  if (config_.baseline_schedule.interval_seconds > 0U && has_completed_baseline_) {
    const double since_last_s =
        std::chrono::duration<double>(now - last_baseline_completed_).count();
    if (since_last_s >= static_cast<double>(config_.baseline_schedule.interval_seconds)) {
      if (fsm_.regime() == AcousticRegime::kExcavating) {
        if (!baseline_deferral_active_) {
          baseline_deferral_active_ = true;
          baseline_first_due_ = now;
          ++baselines_deferred_excavating_;
          EmitEvent("muon.instrument.baseline_deferred_excavating",
                    "info",
                    "Deferred scheduled 0x0F baseline because regime is EXCAVATING");
        }
        const double deferred_s =
            std::chrono::duration<double>(now - baseline_first_due_).count();
        if (deferred_s < static_cast<double>(config_.baseline_schedule.max_deferral_seconds)) {
          ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
          return;
        }
      }
      StopDaqIfRunning();
      calib_capture_running_ = false;
      (void)fsm_.Handle(CampaignEvent::kCalibrationDue);
      ScheduleTick(std::chrono::milliseconds(10));
      return;
    }
  }

  // 4. In QUIET only: check sustained single hot strips (adaptive mode) & Fast/Slow feedback!
  if (dqm.ok && fsm_.regime() == AcousticRegime::kQuiet) {
    if (config_.hardware_threshold_policy == HardwareThresholdPolicy::kAdaptiveBounded &&
        config_.hot_strip_policy == HotStripPolicy::kBoundedMaskOverlay &&
        !dqm.hot_strips.empty()) {
      bool added_new = false;
      for (const auto& hs : dqm.hot_strips) {
        const ChannelAddress addr{hs.adm, hs.chip, hs.ch};
        if (!HasChannelAddress(runtime_hot_mask_, addr)) {
          runtime_hot_mask_.push_back(addr);
          added_new = true;
        }
      }
      if (added_new) {
        EmitEvent("muon.instrument.hot_strip_overlay_updated",
                  "warning",
                  "Added sustained hot strip(s) to runtime mask overlay; triggering re-calibration",
                  Json{{"runtime_hot_mask_count", runtime_hot_mask_.size()}}.dump());
        StopDaqIfRunning();
        calib_capture_running_ = false;
        (void)fsm_.Handle(CampaignEvent::kCalibrationDue);
        ScheduleTick(std::chrono::milliseconds(10));
        return;
      }
    }

    if (latest_feedback_.fast_runaway_alert) {
      StopDaqIfRunning();
      emi_backoff_until_ = now + std::chrono::seconds(
                                     std::max<std::uint32_t>(1U, config_.baseline_schedule.cooldown_seconds));
      EmitEvent("muon.instrument.emi_backoff_entered",
                "critical",
                "Sustained runaway trigger rate in QUIET; entering EMI backoff");
      (void)fsm_.Handle(CampaignEvent::kEmiRunawayDetected);
      ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
      return;
    }
  }

  ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
}

void InstrumentCoordinator::StepPausedExcavating() {
  DqmStatusDto dqm{};
  PollDqmAndContext(dqm);
  if (fsm_.regime() == AcousticRegime::kQuiet) {
    std::string err;
    if (StartPhysicsWithThreshold(active_threshold_file_, active_threshold_sha256_, "cosmic", err)) {
      EmitEvent("muon.instrument.excavating_resumed",
                "info",
                "Regime returned to QUIET; resumed physics run");
      (void)fsm_.Handle(CampaignEvent::kExitExcavatingBackoff);
    } else {
      last_error_ = err;
    }
  }
  ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
}

void InstrumentCoordinator::StepPausedMoving() {
  DqmStatusDto dqm{};
  PollDqmAndContext(dqm);
  if (fsm_.motion_state() == ContextMotionState::kStationary) {
    std::string err;
    if (StartPhysicsWithThreshold(active_threshold_file_, active_threshold_sha256_, "cosmic", err)) {
      EmitEvent("muon.instrument.moving_resumed",
                "info",
                "Station returned to STATIONARY; resumed physics run");
      (void)fsm_.Handle(CampaignEvent::kExitMovingBackoff);
    } else {
      last_error_ = err;
    }
  }
  ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
}

void InstrumentCoordinator::StepEmiBackoff() {
  if (std::chrono::steady_clock::now() >= emi_backoff_until_) {
    calib_capture_running_ = false;
    EmitEvent("muon.instrument.emi_backoff_elapsed",
              "info",
              "EMI backoff elapsed; re-entering calibration");
    (void)fsm_.Handle(CampaignEvent::kEmiBackoffElapsed);
    ScheduleTick(std::chrono::milliseconds(10));
    return;
  }
  ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
}

void InstrumentCoordinator::StepRollbackPending() {
  if (lkg_threshold_file_.empty()) {
    EmitEvent("muon.instrument.rollback_no_lkg",
              "critical",
              "Rollback required but no last-known-good threshold exists; entering SafeFault");
    const auto rec = fsm_.Handle(CampaignEvent::kFatalFault);
    HandleTeardownFromTransition(rec);
    return;
  }

  std::string err;
  if (!StartPhysicsWithThreshold(lkg_threshold_file_, lkg_threshold_sha256_, "cosmic", err)) {
    last_error_ = "LKG rollback start failed: " + err;
    EmitEvent("muon.instrument.rollback_failed", "critical", last_error_);
    const auto rec = fsm_.Handle(CampaignEvent::kFatalFault);
    HandleTeardownFromTransition(rec);
    return;
  }

  ++rollbacks_executed_;
  active_threshold_file_ = lkg_threshold_file_;
  active_threshold_sha256_ = lkg_threshold_sha256_;
  PersistThresholdEpochState();
  EmitEvent("muon.instrument.canary_failed_rollback",
            "critical",
            "Rolled back to last-known-good TriggerThresholdConfig and resumed physics",
            Json{{"lkg_threshold_sha256", lkg_threshold_sha256_}, {"reason", last_error_}}.dump());
  (void)fsm_.Handle(CampaignEvent::kRollbackComplete);
  ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
}

void InstrumentCoordinator::PersistThresholdEpochState() {
  if (!conditions_bridge_.IsOpen() || threshold_epoch_id_ == 0U || lkg_threshold_file_.empty()) {
    return;
  }
  ThresholdEpochRecord rec{};
  rec.campaign_id = options_.campaign_id;
  rec.threshold_epoch_id = threshold_epoch_id_;
  rec.hardware_threshold_policy = ToString(config_.hardware_threshold_policy);
  rec.active_threshold_file = active_threshold_file_;
  rec.active_threshold_sha256 = active_threshold_sha256_;
  rec.lkg_threshold_file = lkg_threshold_file_;
  rec.lkg_threshold_sha256 = lkg_threshold_sha256_;
  rec.last_baseline_run_id = last_baseline_run_id_;
  rec.last_baseline_sha256 = last_baseline_sha256_;
  rec.has_baseline_stats = has_prev_baseline_stats_;
  rec.median_mean_adc = prev_baseline_median_mean_;
  rec.median_sigma_adc = prev_baseline_median_sigma_;
  rec.observed_utc_ns = NowUtcNs();
  std::string sha, err;
  (void)conditions_bridge_.RecordThresholdEpoch(rec, current_run_id_, sha, err);
}

void InstrumentCoordinator::EmitEvent(const std::string& type,
                                      const std::string& severity,
                                      const std::string& message,
                                      const std::string& data_json) {
  if (!server_) {
    return;
  }
  InstrumentCloudEvent ev{};
  ev.seq = ++event_seq_;
  ev.id = "inst-evt-" + std::to_string(ev.seq);
  ev.source = "/muon/instrument/" + options_.instance_id;
  ev.type = type;
  ev.severity = severity;
  ev.message = message;
  ev.data_json = data_json;
  server_->PublishEvent(ev);
}

void InstrumentCoordinator::RefreshSnapshotLocked() {
  snapshot_.instance_id = options_.instance_id;
  snapshot_.machine_id = options_.topology.machine_id;
  snapshot_.campaign_id = options_.campaign_id;
  snapshot_.safety = fsm_.safety();
  snapshot_.lifecycle = fsm_.lifecycle();
  snapshot_.regime = fsm_.regime();
  snapshot_.noise_level = fsm_.noise_level();
  snapshot_.motion_state = fsm_.motion_state();
  snapshot_.regime_label = regime_label_;
  snapshot_.context_origin_tier = context_origin_tier_;
  snapshot_.context_disagreement = context_disagreement_;

  if (fsm_.is_autonomous()) {
    snapshot_.mode = "autonomous";
  } else if (fsm_.lifecycle() == CampaignLifecycleState::kManualHold) {
    snapshot_.mode = "manual";
  } else if (fsm_.lifecycle() == CampaignLifecycleState::kSafeFault) {
    snapshot_.mode = "fault";
  } else {
    snapshot_.mode = "idle";
  }

  if (fsm_.is_safety_tripped() || fsm_.lifecycle() == CampaignLifecycleState::kSafeFault) {
    snapshot_.health = "fault";
  } else if (fsm_.safety() == SafetySupervisorState::kDegraded ||
             fsm_.lifecycle() == CampaignLifecycleState::kEmiBackoff ||
             fsm_.lifecycle() == CampaignLifecycleState::kRollbackPending ||
             fsm_.lifecycle() == CampaignLifecycleState::kPausedExcavating ||
             fsm_.lifecycle() == CampaignLifecycleState::kPausedMoving) {
    snapshot_.health = "degraded";
  } else {
    snapshot_.health = "ok";
  }

  snapshot_.lease_held = lease_held_;
  snapshot_.lease_id = lease_id_;
  snapshot_.manual_auto_revert_armed = manual_auto_revert_armed_;
  snapshot_.maintenance_bypass_active = maintenance_bypass_active_;
  snapshot_.maintenance_bypass_reason = maintenance_bypass_reason_;
  snapshot_.maintenance_bypass_operator_id = maintenance_bypass_operator_id_;
  snapshot_.maintenance_bypass_scope = maintenance_bypass_scope_;
  snapshot_.safety_reason = safety_reason_;

  snapshot_.hardware_threshold_policy = config_.hardware_threshold_policy;
  snapshot_.threshold_epoch_id = threshold_epoch_id_;
  snapshot_.active_threshold_sha256 = active_threshold_sha256_;
  snapshot_.active_threshold_file = active_threshold_file_;
  snapshot_.lkg_threshold_sha256 = lkg_threshold_sha256_;
  snapshot_.lkg_threshold_file = lkg_threshold_file_;
  snapshot_.last_baseline_run_id = last_baseline_run_id_;
  snapshot_.last_baseline_sha256 = last_baseline_sha256_;
  snapshot_.last_error = last_error_;

  snapshot_.feedback_blanked = latest_feedback_.blanking_active;
  snapshot_.feedback_ewma_rate_hz = latest_feedback_.slow_ewma_rate_hz;
  snapshot_.feedback_cusum_pos = latest_feedback_.cusum_pos;
  snapshot_.feedback_cusum_neg = latest_feedback_.cusum_neg;
  snapshot_.feedback_slow_drift_flagged = latest_feedback_.slow_drift_flagged;
  snapshot_.feedback_blank_epochs = feedback_.blank_epochs_triggered();

  snapshot_.gas_gain_iovs_written = conditions_bridge_.gas_gain_iovs_written();
  snapshot_.attitude_iovs_written = conditions_bridge_.attitude_iovs_written();
  snapshot_.extrinsics_iovs_written = conditions_bridge_.extrinsics_iovs_written();
  snapshot_.context_iovs_written = conditions_bridge_.context_iovs_written();

  snapshot_.baselines_completed = baselines_completed_;
  snapshot_.baselines_deferred_excavating = baselines_deferred_excavating_;
  snapshot_.canaries_passed = canaries_passed_;
  snapshot_.canaries_failed = canaries_failed_;
  snapshot_.rollbacks_executed = rollbacks_executed_;
  snapshot_.safety_preemptions_executed = safety_preemptions_executed_;
  snapshot_.hot_strips_masked_runtime = runtime_hot_mask_.size();
  snapshot_.transitions_total = fsm_.transition_count();
  snapshot_.latest_trigger_rate_1s_hz = latest_rate_1s_hz_;
  snapshot_.latest_trigger_rate_10s_hz = latest_rate_10s_hz_;
  snapshot_.domains = world_domains_;
  snapshot_.domains.degraded_detail = degraded_detail_;
}

void InstrumentCoordinator::RefreshSnapshot() {
  std::lock_guard<std::mutex> lk(snapshot_mu_);
  RefreshSnapshotLocked();
}

}  // namespace muon::instrument
