#include "muon/online_pipe/tap_bridge.hh"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <mutex>
#include <unordered_map>
#include <utility>
#include <vector>

#include "muon/online_pipe/frame_proto.hh"

namespace muon::online_pipe {

namespace {

struct StageTapRuntime {
  std::string compiled_stage_id;
  // Guarded separately from Bridge::ctrl_mu to avoid lock inversion with DisableTap() join.
  std::mutex topic_mu;
  std::unordered_map<std::string, std::uint32_t> topic_refcounts;
  bool rpc_pinned{false};
  std::uint32_t recording_refcount{0U};
  std::string rpc_topic;
  double max_hz{30.0};
  double active_hz{30.0};
  double max_mbps{0.0};
  std::uint32_t every_nth{1U};
  std::uint32_t max_rows_per_column{64U};
  std::vector<std::string> collections_filter;
  bool tap_active{false};
  std::atomic<std::uint64_t> seq_counter{0};
  std::atomic<std::uint64_t> call_counter{0};
  std::uint64_t window_bytes{0};
  std::chrono::steady_clock::time_point window_start{std::chrono::steady_clock::now()};
  std::chrono::steady_clock::time_point last_pub_time{
      std::chrono::steady_clock::time_point::min()};
};

std::string StripTapTopicPrefix(std::string_view topic) {
  const std::string_view pfx(kTopicPipelineTapPrefix);
  if (topic.size() <= pfx.size() || topic.compare(0U, pfx.size(), pfx) != 0) {
    return {};
  }
  std::string_view rest = topic.substr(pfx.size());
  while (!rest.empty() && rest.back() == '*') {
    rest.remove_suffix(1U);
  }
  while (!rest.empty() && rest.back() == '/') {
    rest.remove_suffix(1U);
  }
  return std::string(rest);
}

std::string ResolveStageId(const muon::pipeline::CompiledPipeline& pipe,
                           std::string_view requested) {
  const auto& order = pipe.execution_order();
  for (const auto& id : order) {
    if (id == requested) {
      return id;
    }
  }
  // Friendly stage aliases so external subscribers can subscribe by role name.
  if (requested == "cluster_finder" || requested == "cluster") {
    for (const auto& st : pipe.config().stages) {
      if (st.type == "StripClusterFinder" &&
          std::find(order.begin(), order.end(), st.id) != order.end()) {
        return st.id;
      }
    }
    for (const auto& id : order) {
      if (id == "strip_cluster") {
        return id;
      }
    }
  }
  return {};
}

}  // namespace

struct BackboneTapBridge::Impl : public std::enable_shared_from_this<BackboneTapBridge::Impl> {
  muon::backbone::StatePublisher& state_pub;
  std::string run_id;
  double default_max_hz{30.0};
  double default_max_mbps{0.0};

  mutable std::mutex ctrl_mu;
  mutable std::mutex run_id_mu;
  muon::pipeline::CompiledPipeline* pipe{nullptr};
  std::unordered_map<std::string, std::uint32_t> pending_topic_refs;
  std::unordered_map<std::string, std::shared_ptr<StageTapRuntime>> stage_states;

  std::atomic<std::uint64_t> dynamic_enables{0};
  std::atomic<std::uint64_t> dynamic_disables{0};
  std::atomic<std::uint64_t> samples_published{0};
  std::atomic<std::uint64_t> samples_throttled{0};

  Impl(muon::backbone::StatePublisher& pub, std::string rid, double hz, double mbps)
      : state_pub(pub),
        run_id(std::move(rid)),
        default_max_hz(hz > 0.0 ? hz : 0.0),
        default_max_mbps(mbps >= 0.0 ? mbps : 0.0) {}

  std::string CurrentRunId() const {
    std::lock_guard<std::mutex> rlk(run_id_mu);
    return run_id;
  }

  std::shared_ptr<StageTapRuntime> GetOrCreateStage(const std::string& compiled_id) {
    auto it = stage_states.find(compiled_id);
    if (it != stage_states.end()) {
      return it->second;
    }
    auto st = std::make_shared<StageTapRuntime>();
    st->compiled_stage_id = compiled_id;
    st->max_hz = default_max_hz;
    st->max_mbps = default_max_mbps;
    stage_states.emplace(compiled_id, st);
    return st;
  }

  void SyncStageTapLocked(const std::shared_ptr<StageTapRuntime>& st) {
    if (pipe == nullptr) {
      return;
    }

    bool should_be_active = false;
    bool has_recording = false;
    double pub_hz = default_max_hz;
    {
      std::lock_guard<std::mutex> tlk(st->topic_mu);
      const bool has_pub = st->rpc_pinned || !st->topic_refcounts.empty();
      has_recording = st->recording_refcount > 0U;
      should_be_active = has_pub || has_recording;
      pub_hz = st->max_hz;
    }
    // MuonCore TapDispatcher treats max_hz <= 0 as 30 Hz fallback; 1e7 yields 0 us min_interval.
    const double target_enable_hz = (has_recording || pub_hz <= 0.0) ? 1.0e7 : pub_hz;
    if (should_be_active && st->tap_active &&
        std::abs(st->active_hz - target_enable_hz) > 1e-6) {
      if (pipe->DisableTap(st->compiled_stage_id)) {
        dynamic_disables.fetch_add(1U, std::memory_order_relaxed);
      }
      st->tap_active = false;
    }

    if (should_be_active && !st->tap_active) {
      const muon::edm::BatchSchema* schema_ptr = &pipe->schema();
      std::weak_ptr<Impl> weak_self = weak_from_this();
      std::string err;
      if (pipe->EnableTap(
              st->compiled_stage_id, target_enable_hz,
              [weak_self, st, schema_ptr](std::string_view /*stage*/,
                                          const muon::edm::FrameLease& lease) {
                auto self = weak_self.lock();
                if (!self || !lease.valid()) {
                  return;
                }
                const std::string rid = self->CurrentRunId();
                std::vector<std::string> topics;
                double mbps_cap = 0.0;
                double eff_pub_hz = 0.0;
                bool recording_active = false;
                std::uint32_t max_rows = 64U;
                std::vector<std::string> cols_filter;
                const auto now = std::chrono::steady_clock::now();
                {
                  std::lock_guard<std::mutex> tlk(st->topic_mu);
                  recording_active = st->recording_refcount > 0U;
                  topics.reserve(st->topic_refcounts.size() + 1U);
                  for (const auto& kv : st->topic_refcounts) {
                    if (kv.second > 0U) {
                      topics.push_back(kv.first);
                    }
                  }
                  if (st->rpc_pinned && !st->rpc_topic.empty() &&
                      std::find(topics.begin(), topics.end(), st->rpc_topic) == topics.end()) {
                    topics.push_back(st->rpc_topic);
                  }
                  if (topics.empty()) {
                    return;
                  }
                  const std::uint64_t call_idx =
                      st->call_counter.fetch_add(1U, std::memory_order_relaxed);
                  if (st->every_nth > 1U && (call_idx % st->every_nth) != 0U) {
                    self->samples_throttled.fetch_add(1U, std::memory_order_relaxed);
                    return;
                  }
                  eff_pub_hz = st->max_hz;
                  if (recording_active && eff_pub_hz > 0.0 &&
                      st->last_pub_time != std::chrono::steady_clock::time_point::min()) {
                    const auto min_pub = std::chrono::microseconds(
                        static_cast<std::int64_t>(std::llround(1000000.0 / eff_pub_hz)));
                    if (now - st->last_pub_time < min_pub) {
                      self->samples_throttled.fetch_add(1U, std::memory_order_relaxed);
                      return;
                    }
                  }
                  st->last_pub_time = now;
                  mbps_cap = st->max_mbps;
                  max_rows = st->max_rows_per_column;
                  cols_filter = st->collections_filter;
                }

                const std::uint64_t seq_id =
                    st->seq_counter.fetch_add(1U, std::memory_order_relaxed) + 1U;
                const std::string primary_stage =
                    (topics.size() == 1U) ? StripTapTopicPrefix(topics.front())
                                          : st->compiled_stage_id;
                std::size_t sample_budget = 4U * 1024U * 1024U;
                if (mbps_cap > 0.0) {
                  const double max_bytes_per_s = (mbps_cap * 1000.0 * 1000.0) / 8.0;
                  sample_budget = std::min<std::size_t>(
                      sample_budget,
                      static_cast<std::size_t>(std::max(16384.0, max_bytes_per_s)));
                }
                muon::v1::PipelineTapSample sample;
                PopulateTapSampleFromFrame(*lease,
                                           *schema_ptr,
                                           primary_stage.empty() ? st->compiled_stage_id
                                                                 : primary_stage,
                                           rid,
                                           seq_id,
                                           sample,
                                           max_rows,
                                           cols_filter,
                                           sample_budget);
                std::string bytes;
                if (!sample.SerializeToString(&bytes)) {
                  return;
                }

                if (mbps_cap > 0.0) {
                  std::lock_guard<std::mutex> tlk(st->topic_mu);
                  const auto win_now = std::chrono::steady_clock::now();
                  const double elapsed =
                      std::chrono::duration<double>(win_now - st->window_start).count();
                  if (elapsed >= 1.0) {
                    st->window_start = win_now;
                    st->window_bytes = 0U;
                  }
                  const double max_bps = (mbps_cap * 1000.0 * 1000.0) / 8.0;
                  if (static_cast<double>(st->window_bytes + bytes.size()) > max_bps) {
                    self->samples_throttled.fetch_add(1U, std::memory_order_relaxed);
                    return;
                  }
                  st->window_bytes += bytes.size();
                }

                for (const auto& t : topics) {
                  self->state_pub.publish(t, bytes);
                  self->samples_published.fetch_add(1U, std::memory_order_relaxed);
                }
              },
              err)) {
        st->active_hz = target_enable_hz;
        st->tap_active = true;
        dynamic_enables.fetch_add(1U, std::memory_order_relaxed);
      }
    } else if (!should_be_active && st->tap_active) {
      if (pipe->DisableTap(st->compiled_stage_id)) {
        dynamic_disables.fetch_add(1U, std::memory_order_relaxed);
      }
      st->tap_active = false;
    }
  }

  void HandleSubscriptionEvent(std::string_view topic_prefix, bool subscribed) {
    const std::string req_stage = StripTapTopicPrefix(topic_prefix);
    if (req_stage.empty()) {
      return;
    }
    const std::string topic_str(topic_prefix);
    std::lock_guard<std::mutex> lk(ctrl_mu);
    if (subscribed) {
      ++pending_topic_refs[topic_str];
    } else {
      auto pit = pending_topic_refs.find(topic_str);
      if (pit != pending_topic_refs.end()) {
        if (pit->second <= 1U) {
          pending_topic_refs.erase(pit);
        } else {
          --pit->second;
        }
      }
    }
    if (pipe == nullptr) {
      return;
    }
    const std::string compiled_id = ResolveStageId(*pipe, req_stage);
    if (compiled_id.empty()) {
      return;
    }
    auto st = GetOrCreateStage(compiled_id);
    {
      std::lock_guard<std::mutex> tlk(st->topic_mu);
      if (subscribed) {
        ++st->topic_refcounts[topic_str];
      } else {
        auto tit = st->topic_refcounts.find(topic_str);
        if (tit != st->topic_refcounts.end()) {
          if (tit->second <= 1U) {
            st->topic_refcounts.erase(tit);
          } else {
            --tit->second;
          }
        }
      }
    }
    SyncStageTapLocked(st);
  }
};

BackboneTapBridge::BackboneTapBridge(muon::backbone::StatePublisher& state_pub,
                                     std::string run_id,
                                     double default_max_hz,
                                     double default_max_mbps)
    : impl_(std::make_shared<Impl>(
          state_pub, std::move(run_id), default_max_hz, default_max_mbps)) {}

BackboneTapBridge::~BackboneTapBridge() { DetachPipeline(); }

void BackboneTapBridge::InstallSubscriptionHook() {
  std::weak_ptr<Impl> weak_self = impl_;
  impl_->state_pub.set_subscription_hook(
      [weak_self](std::string_view topic_prefix, bool subscribed) {
        if (auto self = weak_self.lock()) {
          self->HandleSubscriptionEvent(topic_prefix, subscribed);
        }
      });
}

void BackboneTapBridge::OnSubscriptionChanged(std::string_view topic_prefix, bool subscribed) {
  impl_->HandleSubscriptionEvent(topic_prefix, subscribed);
}

void BackboneTapBridge::AttachPipeline(muon::pipeline::CompiledPipeline& pipe) {
  std::lock_guard<std::mutex> lk(impl_->ctrl_mu);
  impl_->pipe = &pipe;
  for (const auto& kv : impl_->pending_topic_refs) {
    if (kv.second == 0U) {
      continue;
    }
    const std::string req_stage = StripTapTopicPrefix(kv.first);
    const std::string compiled_id = ResolveStageId(pipe, req_stage);
    if (compiled_id.empty()) {
      continue;
    }
    auto st = impl_->GetOrCreateStage(compiled_id);
    {
      std::lock_guard<std::mutex> tlk(st->topic_mu);
      st->topic_refcounts[kv.first] = kv.second;
    }
  }
  for (auto& kv : impl_->stage_states) {
    if (kv.second) {
      impl_->SyncStageTapLocked(kv.second);
    }
  }
}

void BackboneTapBridge::DetachPipeline() {
  std::lock_guard<std::mutex> lk(impl_->ctrl_mu);
  if (impl_->pipe != nullptr) {
    for (auto& kv : impl_->stage_states) {
      if (kv.second && kv.second->tap_active) {
        if (impl_->pipe->DisableTap(kv.second->compiled_stage_id)) {
          impl_->dynamic_disables.fetch_add(1U, std::memory_order_relaxed);
        }
        kv.second->tap_active = false;
      }
    }
  }
  impl_->pipe = nullptr;
}

void BackboneTapBridge::SetRunId(std::string run_id) {
  if (run_id.empty()) {
    return;
  }
  std::lock_guard<std::mutex> rlk(impl_->run_id_mu);
  impl_->run_id = std::move(run_id);
}

bool BackboneTapBridge::ConfigureTap(const muon::v1::ConfigureTapRequest& req,
                                     muon::v1::CommandResponse& rep) {
  std::lock_guard<std::mutex> lk(impl_->ctrl_mu);
  if (impl_->pipe == nullptr) {
    rep.set_accepted(false);
    rep.set_error_code("PIPELINE_UNATTACHED");
    rep.set_message("pipeline is not attached");
    return false;
  }
  const std::string compiled_id = ResolveStageId(*impl_->pipe, req.stage_id());
  if (compiled_id.empty()) {
    rep.set_accepted(false);
    rep.set_error_code("UNKNOWN_STAGE");
    rep.set_message("unknown or pruned stage '" + req.stage_id() + "'");
    return false;
  }

  auto st = impl_->GetOrCreateStage(compiled_id);
  const bool was_active = st->tap_active;
  const double next_hz = (req.max_rate_hz() > 0.0) ? req.max_rate_hz() : 0.0;
  const double next_mbps =
      req.has_max_mbps() ? std::max(0.0, req.max_mbps()) : impl_->default_max_mbps;
  const std::uint32_t next_max_rows =
      req.has_max_rows_per_column() ? req.max_rows_per_column() : 64U;
  std::vector<std::string> next_cols(req.collections().begin(), req.collections().end());
  const std::uint32_t next_nth =
      (req.policy() == muon::v1::TAP_POLICY_EVERY_NTH && req.every_nth() > 0U)
          ? req.every_nth()
          : 1U;

  {
    std::lock_guard<std::mutex> tlk(st->topic_mu);
    st->max_hz = next_hz;
    st->max_mbps = next_mbps;
    st->every_nth = next_nth;
    st->max_rows_per_column = next_max_rows;
    st->collections_filter = std::move(next_cols);
    st->rpc_pinned = req.enable();
    st->rpc_topic = std::string(kTopicPipelineTapPrefix) + req.stage_id();
  }

  impl_->SyncStageTapLocked(st);

  rep.set_accepted(true);
  rep.set_previous_state(was_active ? "enabled" : "disabled");
  rep.set_state(st->tap_active ? "enabled" : "disabled");
  rep.set_health(muon::v1::HEALTH_OK);
  rep.set_action_summary("configured tap on " + compiled_id);
  return true;
}

bool BackboneTapBridge::AcquireRecordingPin(std::string_view requested_stage_id,
                                            std::string& resolved_stage_id_out,
                                            std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->ctrl_mu);
  if (impl_->pipe == nullptr) {
    error_out = "pipeline is not attached";
    return false;
  }
  const std::string compiled_id = ResolveStageId(*impl_->pipe, requested_stage_id);
  if (compiled_id.empty()) {
    error_out = "unknown or pruned stage '" + std::string(requested_stage_id) + "'";
    return false;
  }
  auto st = impl_->GetOrCreateStage(compiled_id);
  {
    std::lock_guard<std::mutex> tlk(st->topic_mu);
    ++st->recording_refcount;
  }
  impl_->SyncStageTapLocked(st);
  resolved_stage_id_out = compiled_id;
  return true;
}

void BackboneTapBridge::ReleaseRecordingPin(std::string_view resolved_stage_id) {
  std::lock_guard<std::mutex> lk(impl_->ctrl_mu);
  if (impl_->pipe == nullptr) {
    return;
  }
  auto it = impl_->stage_states.find(std::string(resolved_stage_id));
  if (it == impl_->stage_states.end() || !it->second) {
    return;
  }
  auto st = it->second;
  {
    std::lock_guard<std::mutex> tlk(st->topic_mu);
    if (st->recording_refcount > 0U) {
      --st->recording_refcount;
    }
  }
  impl_->SyncStageTapLocked(st);
}

TapBridgeStats BackboneTapBridge::Stats() const {
  std::lock_guard<std::mutex> lk(impl_->ctrl_mu);
  TapBridgeStats out{};
  out.dynamic_enables = impl_->dynamic_enables.load(std::memory_order_relaxed);
  out.dynamic_disables = impl_->dynamic_disables.load(std::memory_order_relaxed);
  out.samples_published = impl_->samples_published.load(std::memory_order_relaxed);
  out.samples_throttled = impl_->samples_throttled.load(std::memory_order_relaxed);
  for (const auto& kv : impl_->stage_states) {
    if (kv.second && kv.second->tap_active) {
      out.active_stages.push_back(kv.first);
    }
  }
  std::sort(out.active_stages.begin(), out.active_stages.end());
  return out;
}

}  // namespace muon::online_pipe
