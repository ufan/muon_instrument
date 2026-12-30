#include "muon/instrument/station_host.hh"

#include <sys/stat.h>

#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/steady_timer.hpp>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <filesystem>
#include <map>
#include <mutex>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

#include "muon/regime/tbm_replay.hh"
#include "muon/instrument/overview_helpers.hh"
#include "muon/instrument_core/types.hh"
#if defined(MUON_STATION_HOST_HAS_CORE) && MUON_STATION_HOST_HAS_CORE
#include "muon/pipeline/stage_registry.hh"
#endif
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/env.pb.h"
#include "muon/v1/gas.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/lv.pb.h"
#include "muon/v1/pose.pb.h"
#include "muon/v1/regime.pb.h"
#include "muon/v1/telemetry.pb.h"
#include "muon/v1/vibration.pb.h"

namespace muon::instrument {

namespace {

using Json = nlohmann::json;

bool IsInprocEndpoint(std::string_view ep) noexcept {
  return ep.empty() || ep == "none" || ep.rfind("inproc://", 0U) == 0U;
}

std::string ResolveSync2CallerRole(const muon::backbone::ControlContext& rctx,
                                   std::string_view server_endpoint) {
  if (!rctx.role.empty()) {
    return rctx.role;
  }
  if (rctx.auth_source.rfind("gateway", 0U) == 0U) {
    return "monitor_ro";
  }
  if (server_endpoint.rfind("inproc://", 0U) == 0U || muon::backbone::IsLocalKernelPeer(rctx)) {
    return "engineer";
  }
  return "monitor_ro";
}

bool BuildSync2RpcAuth(const muon::backbone::ControlContext& rctx,
                       std::string_view server_endpoint,
                       std::string_view req_lease_token,
                       ConditionsRpcAuth& auth_out,
                       muon::backbone::ControlStatus& err_out) {
  auth_out = ConditionsRpcAuth{};
  auto is_bg_role = [](std::string_view r) noexcept {
    std::string low;
    low.reserve(r.size());
    for (char ch : r) {
      low.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
    }
    return low == "break_glass" || low == "role_kind_break_glass";
  };
  const bool bg_claimed = (rctx.auth_source == "local_break_glass") || is_bg_role(rctx.role);
  if (bg_claimed) {
    std::string bg_deny;
    const bool inproc_ep = server_endpoint.rfind("inproc://", 0U) == 0U;
    const bool local_ok =
        (rctx.auth_source == "local_break_glass") &&
        (inproc_ep ? muon::backbone::IsLocalKernelPeer(rctx)
                   : muon::backbone::IsAuthorizedLocalBreakGlassPeer(rctx, &bg_deny));
    if (!local_ok) {
      err_out = muon::backbone::ControlStatus::FromErrorCode(
          muon::v1::ERROR_CODE_BREAK_GLASS_LOCAL_ONLY,
          !bg_deny.empty() ? bg_deny
                           : "BREAK_GLASS is restricted to local ipc:// kernel peers");
      err_out.request_id = rctx.request_id;
      return false;
    }
    auth_out.is_break_glass_local = true;
  }
  auth_out.caller_role = ResolveSync2CallerRole(rctx, server_endpoint);
  if (!req_lease_token.empty() && !rctx.lease_token.empty() &&
      !muon::backbone::ConstantTimeTokenEquals(req_lease_token, rctx.lease_token)) {
    err_out = muon::backbone::ControlStatus::FromErrorCode(
        muon::v1::ERROR_CODE_AUTHORITY_REQUIRED,
        "Conflicting lease_token between request payload and RPC envelope");
    err_out.request_id = rctx.request_id;
    return false;
  }
  auth_out.lease_token =
      !req_lease_token.empty() ? std::string(req_lease_token) : rctx.lease_token;
  return true;
}

regime::SignalObservation VibProtoToObs(const muon::v1::VibrationStatus& vs,
                                        std::uint64_t now_utc_ns) {
  regime::SignalObservation obs{};
  const auto& s = vs.sample();
  obs.source_id = !s.instance_id().empty() ? s.instance_id() : vs.identity().instance_id();
  obs.origin_tier = regime::OriginTier::kExternalSensor;
  obs.event_time_utc_ns =
      (s.observed_at().utc_ns() != 0ULL) ? s.observed_at().utc_ns() : now_utc_ns;
  obs.ingested_at_utc_ns = now_utc_ns;
  obs.payload_json = Json{
      {"zone", s.zone()},
      {"vel_norm_mm_s", s.vel_norm_mm_s()},
      {"peak_g", s.peak_g()},
      {"dynamic_rms_g", s.dynamic_rms_g()},
      {"shock_detected", s.shock_detected()},
      {"dom_freq_hz", {{"x", s.dom_freq_hz().x()}, {"y", s.dom_freq_hz().y()}, {"z", s.dom_freq_hz().z()}}},
  }.dump();
  return obs;
}

}  // namespace

struct StationHost::Impl {
  StationHostConfig cfg;
  std::string rpc_ep;
  std::string sync2_rpc_ep;
  std::string state_ep;

  std::unique_ptr<muon::backbone::BackboneContext> bb_ctx;
  std::unique_ptr<muon::backbone::ControlNodeHost> node_host;
  muon::backbone::ControlServer* rpc_endpoint_ptr{nullptr};
  muon::backbone::ControlServer* sync2_endpoint_ptr{nullptr};
  std::string internal_domains_rpc_ep{};
  muon::backbone::ControlServer* domains_rpc_endpoint_ptr{nullptr};
  std::mutex domain_proxy_mu;
  std::shared_ptr<muon::backbone::ControlClient> domain_proxy_client;
  std::unique_ptr<muon::backbone::StatePublisher> state_pub;

  hal::DeviceMap device_map;
  bool has_device_map{false};
  std::shared_ptr<hal::TraceReplayCursor> trace_cursor;
  std::unique_ptr<regime::TbmReplaySource> tbm_replay;
  std::mutex replay_mu;
  std::mutex replay_rpc_client_mu;
  std::unique_ptr<muon::backbone::ControlClient> replay_daq_rpc_client;
  bool replay_stopped{false};
  bool has_prev_replay_rec_utc{false};
  std::uint64_t prev_replay_rec_utc_ns{0};
  std::string last_csv_tbm_sig;
  std::uint64_t replay_tbm_events_fed{0};
  std::uint64_t replay_daq_frames{0};
  std::string replay_last_error;

  std::map<std::string, std::unique_ptr<domains::IDomainServer>> domain_servers;
  std::shared_ptr<domains::BoardSessionRegistry> board_sessions;
  std::shared_ptr<domains::AtomicLocalEnvCache> local_env_cache{
      std::make_shared<domains::AtomicLocalEnvCache>()};
  double min_gain_mesh_voltage_v{700.0};
  regime::RegimeStore regime_store;
  std::unique_ptr<regime::RegimeEngine> regime_engine;
  std::unique_ptr<regime::IRegimeServer> regime_server;

  struct BusWorker {
    std::string group_id;
    std::vector<std::string> domains;
    bool runs_regime_and_replay{false};
    std::unique_ptr<asio::io_context> io_ctx;
    std::unique_ptr<asio::executor_work_guard<asio::io_context::executor_type>> work_guard;
    std::unique_ptr<asio::steady_timer> tick_timer;
    std::thread worker_thread;
  };
  std::vector<std::unique_ptr<BusWorker>> bus_workers;
  bool hw_bus_isolation_active{false};

  std::unique_ptr<IInstrumentServer> inst_server;
  std::unique_ptr<StationCoreHost> core_host;
  std::atomic<StationCoreHost*> coord_ptr{nullptr};
  std::atomic<bool> accepting_rpcs{false};
  std::mutex coord_ready_mu;
  std::condition_variable coord_ready_cv;
  bool coord_ready{false};
  std::unique_ptr<telem_historian::TelemHistorian> telem_historian;
  std::unique_ptr<config_service::StationConfigService> config_service;

  std::vector<std::unique_ptr<muon::backbone::StateSubscriber>> overview_subs;
  std::mutex cache_mu;
  std::map<std::string, std::string> cached_topic_bytes;
  muon::v1::PipelineMetricsSnapshot cached_pipe_metrics;
  std::uint64_t pipe_metrics_seq{0};
  std::uint64_t last_fed_pipe_metrics_seq{0};

  std::atomic<bool> running{false};
  std::atomic<bool> stopping{false};

  explicit Impl(StationHostConfig c) : cfg(std::move(c)) {}

  void UpdateLocalEnvCacheFromEnvProto(const muon::v1::EnvStatus& env) noexcept {
    if (!local_env_cache) return;
    if (!std::isfinite(env.temperature_c()) || !std::isfinite(env.humidity_rh())) {
      return;
    }
    if (env.observed_at().utc_ns() == 0ULL && env.observed_at().mono_ns() == 0ULL) {
      return;
    }
    for (const auto& al : env.alarms()) {
      if (al.code() == "COMM_LOST" || al.code() == "BACKEND_UNBOUND" ||
          al.code() == "COMM_PENDING") {
        return;
      }
    }
    local_env_cache->Store(env.temperature_c(), env.humidity_rh(), env.observed_at().utc_ns(),
                           env.observed_at().mono_ns());
  }

  void OnSubscribedBusMessage(std::string_view topic, std::string_view payload) {
    if (topic.rfind("state/domain/", 0U) == 0U || topic.rfind("state/regime/", 0U) == 0U ||
        topic.rfind("state/daq/", 0U) == 0U || topic == "state/pipeline/metrics") {
      CacheTopicBytes(topic, payload);
    }
    if (telem_historian) {
      telem_historian->IngestStateMessage(topic, payload);
    }
  }

  void CacheTopicBytes(std::string_view topic, std::string_view payload) {
    if (topic == "state/domain/env/internal/status" || topic == "state/domain/env/status") {
      muon::v1::EnvStatus env;
      if (env.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
        UpdateLocalEnvCacheFromEnvProto(env);
      }
    }
    std::lock_guard<std::mutex> lk(cache_mu);
    cached_topic_bytes[std::string(topic)] = std::string(payload);
    if (topic == "state/pipeline/metrics") {
      muon::v1::PipelineMetricsSnapshot pm;
      if (pm.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
        cached_pipe_metrics = std::move(pm);
        ++pipe_metrics_seq;
      }
    }
  }

  std::string BuildOverviewProtoBytes(StationCoreHost* c) {
    if (!c) return {};
    const auto s = c->SnapshotStatus();
    muon::v1::StationOverview ov;
    {
      auto* is = ov.mutable_instrument();
      is->mutable_identity()->set_domain("instrument");
      is->mutable_identity()->set_instance_id(s.instance_id);
      is->mutable_identity()->set_target_id(s.machine_id);
      is->set_health(s.health == "fault" ? muon::v1::HEALTH_FAULT
                                         : (s.health == "degraded" ? muon::v1::HEALTH_DEGRADED
                                                                   : muon::v1::HEALTH_OK));
      switch (s.safety) {
        case SafetySupervisorState::kNormal:
          is->set_safety(s.maintenance_bypass_active ? muon::v1::SAFETY_STATE_BYPASSED
                                                     : muon::v1::SAFETY_STATE_NORMAL);
          break;
        case SafetySupervisorState::kDegraded:
          is->set_safety(muon::v1::SAFETY_STATE_DEGRADED);
          break;
        case SafetySupervisorState::kInterlocked:
          is->set_safety(muon::v1::SAFETY_STATE_INTERLOCKED);
          break;
        case SafetySupervisorState::kSafeShutdown:
          is->set_safety(muon::v1::SAFETY_STATE_SAFE_SHUTDOWN);
          break;
      }
      switch (s.lifecycle) {
        case CampaignLifecycleState::kIdle:
          is->set_lifecycle(muon::v1::LIFECYCLE_STATE_IDLE);
          break;
        case CampaignLifecycleState::kBootstrap:
          is->set_lifecycle(muon::v1::LIFECYCLE_STATE_PREPARING);
          break;
        case CampaignLifecycleState::kCalibrating:
          is->set_lifecycle(muon::v1::LIFECYCLE_STATE_CALIBRATING);
          break;
        case CampaignLifecycleState::kCanaryVerify:
          is->set_lifecycle(muon::v1::LIFECYCLE_STATE_VERIFYING);
          break;
        case CampaignLifecycleState::kRollbackPending:
          is->set_lifecycle(muon::v1::LIFECYCLE_STATE_ROLLING_BACK);
          break;
        case CampaignLifecycleState::kRunningPhysics:
          is->set_lifecycle(muon::v1::LIFECYCLE_STATE_ACQUIRING);
          break;
        case CampaignLifecycleState::kManualHold:
        case CampaignLifecycleState::kPausedExcavating:
        case CampaignLifecycleState::kPausedMoving:
        case CampaignLifecycleState::kEmiBackoff:
          is->set_lifecycle(muon::v1::LIFECYCLE_STATE_PAUSED);
          break;
        case CampaignLifecycleState::kSafeFault:
          is->set_lifecycle(muon::v1::LIFECYCLE_STATE_FAULT);
          break;
      }
      is->mutable_context()->set_regime_label(s.regime_label);
      is->set_campaign_id(s.campaign_id);
      is->set_current_run_id(!s.current_run_id.empty() ? s.current_run_id : s.last_baseline_run_id);
      is->set_threshold_epoch_id(s.threshold_epoch_id);
      is->set_geometry_epoch_id(std::max<std::uint64_t>(1U, s.geometry_epoch_id));
      is->mutable_authority()->set_kind(
          (s.mode == "manual" || s.lifecycle == CampaignLifecycleState::kManualHold)
              ? muon::v1::AUTHORITY_KIND_OPERATOR
              : muon::v1::AUTHORITY_KIND_AUTONOMOUS);
      is->mutable_authority()->set_principal(
          (s.mode == "manual" || s.lifecycle == CampaignLifecycleState::kManualHold)
              ? std::string{"manual"}
              : std::string{"autonomous"});
      is->mutable_maintenance_bypass()->set_active(s.maintenance_bypass_active);
      is->mutable_maintenance_bypass()->set_reason(s.maintenance_bypass_reason);
      is->mutable_maintenance_bypass()->set_issued_by(s.maintenance_bypass_operator_id);
      is->mutable_maintenance_bypass()->set_remaining_seconds(s.maintenance_bypass_remaining_s);
      for (const auto& sc : s.maintenance_bypass_scope) {
        is->mutable_maintenance_bypass()->add_scopes(sc);
      }
      if (!s.domains.degraded_detail.empty()) is->add_degraded_domains(s.domains.degraded_detail);
      if (!s.safety_reason.empty()) is->add_fault_domains(s.safety_reason);
      {
        auto* cs = is->mutable_conditions_status();
        cs->set_bootstrap_required(s.conditions_bootstrap_required);
        cs->set_active_condition_set(
            s.conditions_active_set.empty() ? "LIVE_ONLINE" : s.conditions_active_set);
        cs->set_probation_state(
            s.conditions_probation_state.empty() ? "IDLE" : s.conditions_probation_state);
        cs->set_probation_remaining_s(s.conditions_probation_remaining_s);
        cs->set_pending_u2_upgrade(s.conditions_pending_u2_upgrade);
        auto add_head = [&](const char* ctype, const std::string& sha) {
          if (sha.empty()) return;
          auto* h = cs->add_type_heads();
          h->set_condition_type(ctype);
          h->set_epoch_id(std::max<std::uint64_t>(1U, s.conditions_summary.active_epoch_id));
          h->set_payload_sha256_short(sha.substr(0, 12));
        };
        add_head("planar.channel_map", s.conditions_summary.active_channel_map_sha256);
        add_head("planar.geometry", s.conditions_summary.active_geometry_sha256);
        add_head("planar.pedestal", s.conditions_summary.active_pedestal_sha256);
        add_head("planar.trigger_threshold", s.conditions_summary.active_threshold_sha256);
        add_head("planar.alignment", s.conditions_summary.active_alignment_sha256);
      }
    }

    std::lock_guard<std::mutex> lk(cache_mu);
    static constexpr std::string_view kDomPfx = "state/domain/";
    static constexpr std::string_view kSuffix = "/status";
    auto ends_with_status = [](std::string_view s) noexcept {
      return s.size() >= kSuffix.size() &&
             s.compare(s.size() - kSuffix.size(), kSuffix.size(), kSuffix) == 0;
    };
    for (const auto& kv : cached_topic_bytes) {
      const std::string& t = kv.first;
      const std::string& bytes = kv.second;
      if (bytes.empty()) {
        continue;
      }
      if (t == "state/daq/status" ||
          (t.rfind("state/daq/", 0U) == 0U && ends_with_status(t))) {
        muon::v1::DaqStatus m;
        if (m.ParseFromString(bytes)) {
          std::string inst;
          static constexpr std::string_view kDaqPfx = "state/daq/";
          if (t != "state/daq/status" && t.size() > kDaqPfx.size() + kSuffix.size()) {
            inst = t.substr(kDaqPfx.size(), t.size() - kDaqPfx.size() - kSuffix.size());
          }
          UpsertSnapshotDaq(ov, m, t, inst);
        }
      } else if (t == "state/domain/hv/status" ||
                 (t.rfind("state/domain/hv/", 0U) == 0U && ends_with_status(t))) {
        muon::v1::HvStatus m;
        if (m.ParseFromString(bytes)) {
          std::string inst;
          if (t != "state/domain/hv/status" && t.size() > kDomPfx.size() + kSuffix.size()) {
            inst = t.substr(kDomPfx.size(), t.size() - kDomPfx.size() - kSuffix.size());
          }
          UpsertSnapshotHv(ov, m, t, inst);
        }
      } else if (t == "state/domain/lv/status" ||
                 (t.rfind("state/domain/lv/", 0U) == 0U && ends_with_status(t))) {
        muon::v1::LvStatus m;
        if (m.ParseFromString(bytes)) {
          std::string inst;
          if (t != "state/domain/lv/status" && t.size() > kDomPfx.size() + kSuffix.size()) {
            inst = t.substr(kDomPfx.size(), t.size() - kDomPfx.size() - kSuffix.size());
          }
          UpsertSnapshotLv(ov, m, t, inst);
        }
      } else if (t == "state/domain/gas/status" ||
                 (t.rfind("state/domain/gas/", 0U) == 0U && ends_with_status(t))) {
        muon::v1::GasStatus m;
        if (m.ParseFromString(bytes)) {
          std::string inst;
          if (t != "state/domain/gas/status" && t.size() > kDomPfx.size() + kSuffix.size()) {
            inst = t.substr(kDomPfx.size(), t.size() - kDomPfx.size() - kSuffix.size());
          }
          UpsertSnapshotGas(ov, m, t, inst);
        }
      } else if (t == "state/regime/status") {
        muon::v1::RegimeStatus m;
        if (m.ParseFromString(bytes)) UpsertSnapshotRegime(ov, m, t);
      } else if (t == "state/domain/pose/status" ||
                 (t.rfind("state/domain/pose/", 0U) == 0U && ends_with_status(t))) {
        muon::v1::PoseStatus m;
        if (m.ParseFromString(bytes)) {
          std::string inst;
          if (t != "state/domain/pose/status" && t.size() > kDomPfx.size() + kSuffix.size()) {
            inst = t.substr(kDomPfx.size(), t.size() - kDomPfx.size() - kSuffix.size());
          }
          UpsertSnapshotPose(ov, m, t, inst);
        }
      } else if ((t == "state/domain/env/status" || t.rfind("state/domain/env/", 0U) == 0U) &&
                 ends_with_status(t)) {
        muon::v1::EnvStatus m;
        if (m.ParseFromString(bytes)) {
          std::string inst;
          if (t.size() > kDomPfx.size() + kSuffix.size()) {
            inst = t.substr(kDomPfx.size(), t.size() - kDomPfx.size() - kSuffix.size());
          }
          UpsertSnapshotEnv(ov, m, t, inst);
        }
      } else if ((t == "state/domain/vibration/status" ||
                  t.rfind("state/domain/vibration/", 0U) == 0U) &&
                 ends_with_status(t)) {
        muon::v1::VibrationStatus m;
        if (m.ParseFromString(bytes)) {
          std::string inst;
          if (t.size() > kDomPfx.size() + kSuffix.size()) {
            inst = t.substr(kDomPfx.size(), t.size() - kDomPfx.size() - kSuffix.size());
          }
          UpsertSnapshotVibration(ov, m, t, inst);
        }
      }
    }

    const auto* daq_st = FindSnapshotDaq(ov);
    if (daq_st != nullptr &&
        (daq_st->state() == muon::v1::DAQ_STATE_RUNNING ||
         daq_st->state() == muon::v1::DAQ_STATE_STARTING) &&
        daq_st->mode() == muon::v1::DAQ_MODE_COSMIC) {
      bool low_gain = false;
      std::string detail;
      const auto* hv_st = FindSnapshotHv(ov);
      if (hv_st != nullptr && hv_st->channels_size() > 0 && min_gain_mesh_voltage_v > 0.0) {
        for (const auto& ch : hv_st->channels()) {
          const std::string& cid = ch.channel_id();
          const bool is_mesh = (ch.role() == "mesh") || (cid.find("mesh") != std::string::npos) ||
                               cid == "0" || cid == "1" || cid == "2";
          if (is_mesh && std::abs(ch.voltage_v()) < min_gain_mesh_voltage_v) {
            low_gain = true;
            detail = "DEGRADED_LAYER_LOW_GAIN(" + cid + "=" +
                     std::to_string(static_cast<long>(std::llround(std::abs(ch.voltage_v())))) +
                     "V)";
            break;
          }
        }
      }
      if (!low_gain && cached_pipe_metrics.total_tracks() >= 20ULL &&
          cached_pipe_metrics.window_track_rate_hz() > 0.1 &&
          cached_pipe_metrics.six_plane_fraction() > 0.0 &&
          cached_pipe_metrics.six_plane_fraction() < 0.45) {
        low_gain = true;
        detail = "DEGRADED_LAYER_LOW_GAIN(6P=" +
                 std::to_string(static_cast<long>(
                     std::llround(cached_pipe_metrics.six_plane_fraction() * 100.0))) +
                 "%)";
      }
      if (low_gain) {
        if (ov.instrument().health() == muon::v1::HEALTH_OK) {
          ov.mutable_instrument()->set_health(muon::v1::HEALTH_DEGRADED);
        }
        ov.mutable_instrument()->add_degraded_domains(detail);
      }
    }

    for (auto& ds : *ov.mutable_snapshots()) {
      const auto sit = domain_servers.find(ds.instance_id());
      if (sit != domain_servers.end() && sit->second != nullptr) {
        const std::string ct = sit->second->ReadCustomTelemetryJson();
        if (!ct.empty()) {
          ds.set_custom_telemetry_json(ct);
        }
      }
    }

    std::string out;
    (void)ov.SerializeToString(&out);
    return out;
  }

  ScenarioReplaySnapshot BuildScenarioReplaySnapshot() {
    ScenarioReplaySnapshot out{};
    if (trace_cursor && !trace_cursor->empty()) {
      out.clock_policy =
          (trace_cursor->clock_mode() == hal::ReplayClockMode::kRebased) ? "rebased" : "recorded";
      out.speedup = trace_cursor->speedup_factor();
      out.max_speed = trace_cursor->is_max_speed();
      out.loop = trace_cursor->is_loop();
      out.paused = trace_cursor->is_paused();
      out.virtual_utc_ns = trace_cursor->virtual_utc_ns();
      out.start_utc_ns = trace_cursor->start_utc_ns();
      out.end_utc_ns = trace_cursor->end_utc_ns();
      out.progress_ratio = trace_cursor->progress_ratio();
      out.sensor_frames = trace_cursor->frames_emitted();
      std::lock_guard<std::mutex> rlk(replay_mu);
      if (replay_stopped) {
        out.state = "idle";
      } else if (out.paused) {
        out.state = "paused";
      } else if (trace_cursor->is_at_eof()) {
        out.state = "ended";
      } else {
        out.state = "playing";
      }
      out.tbm_events = replay_tbm_events_fed;
      out.daq_frames = replay_daq_frames;
      out.last_error = replay_last_error;
    } else {
      out.clock_policy =
          (cfg.replay_clock_mode == hal::ReplayClockMode::kRebased) ? "rebased" : "recorded";
      out.speedup = cfg.replay_speedup;
      out.loop = cfg.replay_loop;
      std::lock_guard<std::mutex> rlk(replay_mu);
      out.tbm_events = replay_tbm_events_fed;
      out.daq_frames = replay_daq_frames;
      out.last_error = replay_last_error;
    }
    if (out.daq_frames == 0U) {
      std::lock_guard<std::mutex> lk(cache_mu);
      auto dit = cached_topic_bytes.find("state/daq/status");
      if (dit != cached_topic_bytes.end()) {
        muon::v1::DaqStatus ds;
        if (ds.ParseFromString(dit->second)) {
          out.daq_frames = ds.valid_frames();
        }
      }
    }
    return out;
  }

  muon::backbone::ControlClient* GetOrCreateReplayDaqRpcClientLocked() {
    if (cfg.replay_daq_rpc_endpoint.empty() || cfg.replay_daq_rpc_endpoint == "none" || !bb_ctx) {
      return nullptr;
    }
    if (!replay_daq_rpc_client) {
      replay_daq_rpc_client =
          std::make_unique<muon::backbone::ControlClient>(*bb_ctx, cfg.replay_daq_rpc_endpoint);
    }
    return replay_daq_rpc_client.get();
  }

  void PollDaqReplayStatusBestEffort() {
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(150);
    muon::v1::GetStatusRequest req;
    req.set_request_id("scenario-replay-poll");
    muon::backbone::TypedControlResult<muon::v1::ReplayStatus> res{};
    {
      std::lock_guard<std::mutex> clk(replay_rpc_client_mu);
      auto* cli = GetOrCreateReplayDaqRpcClientLocked();
      if (cli == nullptr) return;
      res = cli->call<muon::v1::GetStatusRequest, muon::v1::ReplayStatus>(
          "replay", "GetReplayStatus", req, ropts);
    }
    std::lock_guard<std::mutex> rlk(replay_mu);
    if (res.status.ok) {
      replay_daq_frames = res.reply.frames_published();
    }
  }

  void ForwardDaqReplayControlBestEffort(const ScenarioReplayCommand& cmd) {
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(500);
    std::string sync_err;
    {
      std::lock_guard<std::mutex> clk(replay_rpc_client_mu);
      auto* cli = GetOrCreateReplayDaqRpcClientLocked();
      if (cli == nullptr) return;
      if (cmd.action == "start") {
        muon::v1::ReplayStartRequest req;
        if (cmd.has_speedup) req.set_speedup(cmd.speedup);
        if (cmd.has_max_speed) req.set_pacing_mode(cmd.max_speed ? "max_speed" : "realtime");
        if (cmd.has_loop) req.set_loop(cmd.loop);
        if (trace_cursor) {
          req.set_clock_policy(
              trace_cursor->clock_mode() == hal::ReplayClockMode::kRebased ? "rebased" : "recorded");
        }
        const auto res = cli->call<muon::v1::ReplayStartRequest, muon::v1::CommandResponse>(
            "replay", "Start", req, ropts);
        if (!res.status.ok) sync_err = "daq replay Start: " + res.status.detail;
      } else if (cmd.action == "pause") {
        muon::v1::ReplaySimpleRequest req;
        req.set_reason("scenario_replay_pause");
        const auto res = cli->call<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
            "replay", "Pause", req, ropts);
        if (!res.status.ok) sync_err = "daq replay Pause: " + res.status.detail;
      } else if (cmd.action == "resume") {
        muon::v1::ReplaySimpleRequest req;
        req.set_reason("scenario_replay_resume");
        const auto res = cli->call<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
            "replay", "Resume", req, ropts);
        if (!res.status.ok) sync_err = "daq replay Resume: " + res.status.detail;
      } else if (cmd.action == "stop") {
        muon::v1::ReplaySimpleRequest req;
        req.set_reason("scenario_replay_stop");
        const auto res = cli->call<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
            "replay", "Stop", req, ropts);
        if (!res.status.ok) sync_err = "daq replay Stop: " + res.status.detail;
      } else if (cmd.action == "seek") {
        muon::v1::ReplaySeekRequest req;
        if (cmd.has_seek_utc_ns) req.set_utc_ns(cmd.seek_utc_ns);
        if (cmd.has_seek_progress_ratio) req.set_progress_ratio(cmd.seek_progress_ratio);
        const auto res = cli->call<muon::v1::ReplaySeekRequest, muon::v1::CommandResponse>(
            "replay", "Seek", req, ropts);
        if (!res.status.ok) sync_err = "daq replay Seek: " + res.status.detail;
      } else if (cmd.action == "set_speedup") {
        muon::v1::ReplaySpeedupRequest req;
        if (cmd.has_speedup) req.set_speedup(cmd.speedup);
        if (cmd.has_max_speed) req.set_pacing_mode(cmd.max_speed ? "max_speed" : "realtime");
        const auto res = cli->call<muon::v1::ReplaySpeedupRequest, muon::v1::CommandResponse>(
            "replay", "SetSpeedup", req, ropts);
        if (!res.status.ok) sync_err = "daq replay SetSpeedup: " + res.status.detail;
      }
    }
    PollDaqReplayStatusBestEffort();
    std::lock_guard<std::mutex> rlk(replay_mu);
    replay_last_error = sync_err;
  }

  void FeedRegimeFromStationState(std::uint64_t ref_utc_ns,
                                  const std::optional<hal::HistoricalStationFrame>& cur_frame,
                                  std::vector<regime::SignalObservation> extra_tbm_obs) {
    if (!regime_engine) return;
    std::vector<std::string> vib_payloads;
    bool have_new_pipe = false;
    muon::v1::PipelineMetricsSnapshot pipe_snap;
    {
      std::lock_guard<std::mutex> lk(cache_mu);
      for (const char* vt : {"state/domain/vibration/external/status",
                             "state/domain/vibration/internal/status",
                             "state/domain/vibration/status"}) {
        auto it = cached_topic_bytes.find(vt);
        if (it != cached_topic_bytes.end()) {
          vib_payloads.push_back(it->second);
        }
      }
      if (pipe_metrics_seq != last_fed_pipe_metrics_seq) {
        pipe_snap = cached_pipe_metrics;
        last_fed_pipe_metrics_seq = pipe_metrics_seq;
        have_new_pipe = true;
      }
    }

    const std::uint64_t now_mono = regime::RegimeEngine::NowMonoNs();
    const bool replay_mode = static_cast<bool>(trace_cursor);
    const std::uint64_t eff_ref_utc =
        (ref_utc_ns != 0ULL) ? ref_utc_ns : regime::RegimeEngine::NowUtcNs();

    std::vector<regime::SignalObservation> batch;
    batch.reserve(vib_payloads.size() + extra_tbm_obs.size() + 2U);
    for (auto& tobs : extra_tbm_obs) {
      batch.push_back(std::move(tobs));
    }

    if (cur_frame.has_value() &&
        (cur_frame->tbm_shield_state.has_value() || cur_frame->tbm_ring_no.has_value() ||
         cur_frame->tbm_chainage_m.has_value())) {
      const std::string sig =
          cur_frame->tbm_shield_state.value_or("") + "|" +
          (cur_frame->tbm_ring_no.has_value() ? std::to_string(*cur_frame->tbm_ring_no) : "") +
          "|" +
          (cur_frame->tbm_chainage_m.has_value() ? std::to_string(*cur_frame->tbm_chainage_m)
                                                 : "");
      bool should_emit = false;
      {
        std::lock_guard<std::mutex> rlk(replay_mu);
        if (sig != last_csv_tbm_sig) {
          last_csv_tbm_sig = sig;
          should_emit = true;
          ++replay_tbm_events_fed;
        }
      }
      if (should_emit) {
        Json pj = Json::object();
        if (cur_frame->tbm_shield_state.has_value()) {
          pj["shield_state"] = *cur_frame->tbm_shield_state;
        }
        if (cur_frame->tbm_ring_no.has_value()) {
          pj["ring_no"] = *cur_frame->tbm_ring_no;
        }
        if (cur_frame->tbm_chainage_m.has_value()) {
          pj["chainage_m"] = *cur_frame->tbm_chainage_m;
        }
        regime::SignalObservation cobs{};
        cobs.source_id = "trace-csv-tbm";
        cobs.origin_tier = regime::OriginTier::kOfficialLog;
        cobs.event_time_utc_ns = eff_ref_utc;
        cobs.ingested_at_utc_ns = eff_ref_utc;
        cobs.payload_json = pj.dump(-1, ' ', false, Json::error_handler_t::replace);
        batch.push_back(std::move(cobs));
      }
    }

    for (const auto& bytes : vib_payloads) {
      muon::v1::VibrationStatus vs;
      if (vs.ParseFromString(bytes)) {
        auto obs = VibProtoToObs(vs, eff_ref_utc);
        if (replay_mode) {
          obs.event_time_utc_ns = eff_ref_utc;
          obs.ingested_at_utc_ns = eff_ref_utc;
        }
        batch.push_back(std::move(obs));
      }
    }

    if (have_new_pipe) {
      regime::SignalObservation pobs{};
      pobs.source_id =
          !pipe_snap.pipeline_name().empty() ? pipe_snap.pipeline_name() : "muon-piped";
      pobs.origin_tier = regime::OriginTier::kMuonIntrinsic;
      pobs.event_time_utc_ns =
          (!replay_mode && pipe_snap.observed_at().utc_ns() != 0ULL)
              ? pipe_snap.observed_at().utc_ns()
              : eff_ref_utc;
      pobs.ingested_at_utc_ns = eff_ref_utc;
      pobs.payload_json = Json{
          {"coherent_burst_rate_hz", pipe_snap.coherent_burst_rate_hz()},
          {"event_rate_hz", pipe_snap.event_rate_hz()},
          {"track_rate_hz", pipe_snap.track_rate_hz()},
          {"clean_track_rate_hz", pipe_snap.clean_track_rate_hz()},
          {"total_events", pipe_snap.total_events()},
          {"total_raw_digis", pipe_snap.total_raw_digis()},
          {"total_tracks", pipe_snap.total_tracks()},
      }.dump();
      batch.push_back(std::move(pobs));
    }

    if (!batch.empty()) {
      (void)regime_engine->IngestObservations(batch, replay_mode, eff_ref_utc);
      if (regime_server) regime_server->PublishCurrentStatus();
    } else {
      regime_engine->Tick(eff_ref_utc, now_mono, replay_mode);
    }
  }

  void TickDomains(double dt_s, bool advance_cursor = true) {
    double domain_dt_s = dt_s;
    std::uint64_t ref_utc_ns = 0ULL;
    std::optional<hal::HistoricalStationFrame> cur_frame;
    std::vector<regime::SignalObservation> due_tbm_obs;

    if (trace_cursor && !trace_cursor->empty()) {
      bool cursor_reset_needed = false;
      bool is_paused = trace_cursor->is_paused();
      if (advance_cursor && !is_paused) {
        (void)trace_cursor->AdvanceFromMonotonic();
      }
      domain_dt_s = is_paused
                        ? 0.0
                        : std::clamp(dt_s * trace_cursor->speedup_factor(), 0.0, 30.0);
      cur_frame = trace_cursor->CurrentFrame();
      ref_utc_ns = trace_cursor->virtual_utc_ns();
      const std::uint64_t rec_now = trace_cursor->recorded_cursor_utc_ns();
      const bool rebased = (trace_cursor->clock_mode() == hal::ReplayClockMode::kRebased);
      const std::uint64_t rec_origin = trace_cursor->recorded_start_utc_ns();
      const std::uint64_t reb_origin = trace_cursor->start_utc_ns();
      {
        std::lock_guard<std::mutex> rlk(replay_mu);
        if (has_prev_replay_rec_utc && rec_now < prev_replay_rec_utc_ns) {
          cursor_reset_needed = true;
          last_csv_tbm_sig.clear();
          if (tbm_replay) {
            tbm_replay->SeekToRecordedUtcNs(rec_now);
          }
        }
        has_prev_replay_rec_utc = true;
        prev_replay_rec_utc_ns = rec_now;
        if (tbm_replay && !is_paused) {
          due_tbm_obs =
              tbm_replay->CollectUpTo(rec_now, rebased, rec_origin, reb_origin);
          replay_tbm_events_fed += due_tbm_obs.size();
        }
      }
      if (cursor_reset_needed && regime_engine) {
        regime_engine->ResetForReplay();
      }
    }

    // Tick env/internal before hv/* so AtomicLocalEnvCache has fresh local env on deterministic ticks.
    if (auto it = domain_servers.find("env/internal"); it != domain_servers.end() && it->second) {
      (void)it->second->TickOnce(domain_dt_s);
    }
    for (auto& kv : domain_servers) {
      if (kv.first == "env/internal") continue;
      if (kv.second) {
        (void)kv.second->TickOnce(domain_dt_s);
      }
    }
    FeedRegimeFromStationState(ref_utc_ns, cur_frame, std::move(due_tbm_obs));
    if (inst_server && coord_ptr.load(std::memory_order_acquire) != nullptr) {
      inst_server->PublishCurrentState();
    }
    if (trace_cursor && state_pub && state_pub->is_running()) {
      PollDaqReplayStatusBestEffort();
      (void)state_pub->publish_proto("state/hil_sim/status", BuildScenarioReplaySnapshotProto());
    }
  }

  void TickBusWorkerDomains(const BusWorker& worker, double dt_s) {
    if (worker.runs_regime_and_replay) {
      TickDomains(dt_s);
      return;
    }
    for (const auto& dom : worker.domains) {
      if (stopping.load(std::memory_order_acquire)) break;
      auto it = domain_servers.find(dom);
      if (it != domain_servers.end() && it->second) {
        (void)it->second->TickOnce(dt_s);
      }
    }
  }

  void ScheduleBusWorkerTick(BusWorker* worker) {
    if (!worker || !worker->tick_timer || stopping.load(std::memory_order_acquire)) {
      return;
    }
    const std::uint32_t period_ms = std::max<std::uint32_t>(50U, cfg.domain_tick_ms);
    worker->tick_timer->expires_after(std::chrono::milliseconds(period_ms));
    worker->tick_timer->async_wait([this, worker, period_ms](const asio::error_code& ec) {
      if (ec || stopping.load(std::memory_order_acquire)) return;
      TickBusWorkerDomains(*worker, static_cast<double>(period_ms) / 1000.0);
      ScheduleBusWorkerTick(worker);
    });
  }

  static std::vector<std::string> ResolveDomainPhysicalBusIds(const hal::DeviceMap& dmap,
                                                              const std::string& dom) {
    std::vector<std::string> bus_ids;
    auto add_bus = [&](const std::string& bid) {
      if (!bid.empty() && std::find(bus_ids.begin(), bus_ids.end(), bid) == bus_ids.end()) {
        bus_ids.push_back(bid);
      }
    };
    const std::string lookup =
        (dom == "env") ? std::string("env/internal")
                       : ((dom == "vibration") ? std::string("vibration/internal") : dom);

    if (dmap.schema_version == 2) {
      if (const auto* bnd = dmap.FindBinding(lookup)) {
        const Json pj = Json::parse(bnd->params_json.empty() ? "{}" : bnd->params_json, nullptr,
                                    false);
        if (pj.is_object()) {
          if (pj.contains("board") && pj["board"].is_string()) {
            if (const auto* brd = dmap.FindBoard(pj["board"].get<std::string>())) {
              add_bus(brd->bus_id);
            }
          }
          if (pj.contains("channels") && pj["channels"].is_array()) {
            for (const auto& ch : pj["channels"]) {
              if (ch.is_object() && ch.contains("board") && ch["board"].is_string()) {
                if (const auto* brd = dmap.FindBoard(ch["board"].get<std::string>())) {
                  add_bus(brd->bus_id);
                }
              }
            }
          }
        }
      }
      return bus_ids;
    }

    const auto devs = dmap.DevicesForDomain(lookup);
    for (const auto& d : devs) {
      add_bus(d.bus_id);
    }
    if (bus_ids.empty()) {
      const auto kind = domains::ClassifyDomainKind(dom);
      if (kind == domains::DomainKind::kLv && dom == "lv") {
        if (const auto* d = dmap.FindComponent("lv_pdu")) add_bus(d->bus_id);
      } else if (kind == domains::DomainKind::kHv && dom == "hv") {
        if (const auto* d = dmap.FindComponent("hv_bias_4ch")) add_bus(d->bus_id);
      } else if (kind == domains::DomainKind::kGas && dom == "gas") {
        if (const auto* d = dmap.FindComponent("gas_mfc")) add_bus(d->bus_id);
        if (const auto* d = dmap.FindComponent("gas_usrio")) add_bus(d->bus_id);
      } else if (kind == domains::DomainKind::kPose && dom == "pose") {
        if (const auto* d = dmap.FindComponent("box_inclinometer")) add_bus(d->bus_id);
      }
    }
    return bus_ids;
  }

  void BuildBusWorkerPlan(const std::vector<std::string>& enabled_domains, bool hw_mode) {
    bus_workers.clear();
    hw_bus_isolation_active = false;
    if (!hw_mode || !has_device_map || trace_cursor) {
      auto w = std::make_unique<BusWorker>();
      w->group_id = trace_cursor ? "bus_replay" : "bus_virtual";
      w->runs_regime_and_replay = true;
      w->domains = enabled_domains;
      bus_workers.push_back(std::move(w));
      return;
    }

    hw_bus_isolation_active = true;
    // Union-Find over physical bus_ids touched by each enabled domain so domains sharing a
    // physical RS-485/TCP bus share one serialized worker while disjoint physical buses run
    // on completely independent worker threads (TD-QUAL-28).
    std::map<std::string, std::string> parent;
    auto find_root = [&](const std::string& x) {
      std::string r = x;
      while (parent[r] != r) {
        r = parent[r];
      }
      std::string cur = x;
      while (parent[cur] != r) {
        std::string nxt = parent[cur];
        parent[cur] = r;
        cur = std::move(nxt);
      }
      return r;
    };
    auto unite = [&](const std::string& a, const std::string& b) {
      const std::string ra = find_root(a);
      const std::string rb = find_root(b);
      if (ra != rb) {
        if (ra < rb) parent[rb] = ra;
        else parent[ra] = rb;
      }
    };

    std::map<std::string, std::vector<std::string>> dom_buses;
    for (const auto& dom : enabled_domains) {
      auto bids = ResolveDomainPhysicalBusIds(device_map, dom);
      for (const auto& bid : bids) {
        if (parent.find(bid) == parent.end()) {
          parent[bid] = bid;
        }
      }
      for (std::size_t i = 1U; i < bids.size(); ++i) {
        unite(bids[0], bids[i]);
      }
      dom_buses.emplace(dom, std::move(bids));
    }

    std::map<std::string, std::vector<std::string>> root_buses;
    for (const auto& [bid, _] : parent) {
      root_buses[find_root(bid)].push_back(bid);
    }

    std::map<std::string, std::vector<std::string>> group_domains;
    for (const auto& dom : enabled_domains) {
      const auto& bids = dom_buses[dom];
      if (bids.empty()) {
        group_domains["bus_unbound"].push_back(dom);
      } else {
        const std::string root = find_root(bids.front());
        std::string gid;
        for (const auto& b : root_buses[root]) {
          if (!gid.empty()) gid += "+";
          gid += b;
        }
        group_domains[gid].push_back(dom);
      }
    }

    for (auto& [gid, doms] : group_domains) {
      // Order env/internal first within its bus group so AtomicLocalEnvCache refreshes promptly.
      std::stable_partition(doms.begin(), doms.end(),
                            [](const std::string& d) { return d == "env/internal"; });
      auto w = std::make_unique<BusWorker>();
      w->group_id = gid;
      w->domains = std::move(doms);
      w->runs_regime_and_replay = false;
      bus_workers.push_back(std::move(w));
    }
  }

  muon::v1::ScenarioReplayStatus BuildScenarioReplaySnapshotProto() {
    const auto s = BuildScenarioReplaySnapshot();
    muon::v1::ScenarioReplayStatus out;
    out.set_state(s.state);
    out.set_clock_policy(s.clock_policy);
    out.set_speedup(s.speedup);
    out.set_max_speed(s.max_speed);
    out.set_loop(s.loop);
    out.set_paused(s.paused);
    out.set_virtual_utc_ns(s.virtual_utc_ns);
    out.set_start_utc_ns(s.start_utc_ns);
    out.set_end_utc_ns(s.end_utc_ns);
    out.set_progress_ratio(s.progress_ratio);
    out.set_daq_frames(s.daq_frames);
    out.set_sensor_frames(s.sensor_frames);
    out.set_tbm_events(s.tbm_events);
    out.set_last_error(s.last_error);
    return out;
  }

  ScenarioReplaySnapshot HandleScenarioReplayControl(const ScenarioReplayCommand& cmd) {
    if (!trace_cursor || trace_cursor->empty()) {
      if (cmd.action == "pause" || cmd.action == "resume" || cmd.action == "stop" ||
          cmd.action == "start" || cmd.action == "seek" || cmd.action == "set_speedup") {
        ForwardDaqReplayControlBestEffort(cmd);
      }
      return BuildScenarioReplaySnapshot();
    }

    if (cmd.has_loop) {
      trace_cursor->SetLoop(cmd.loop);
    }
    if (cmd.has_speedup) {
      trace_cursor->SetSpeedup(cmd.speedup);
    }
    if (cmd.has_max_speed) {
      trace_cursor->SetMaxSpeed(cmd.max_speed);
    }

    bool do_reset = false;
    if (cmd.action == "start") {
      {
        std::lock_guard<std::mutex> rlk(replay_mu);
        replay_stopped = false;
      }
      if (trace_cursor->is_at_eof()) {
        (void)trace_cursor->SeekToProgress(0.0);
        do_reset = true;
      }
      trace_cursor->StartMonotonicPlayback(trace_cursor->speedup_factor());
    } else if (cmd.action == "pause") {
      trace_cursor->Pause();
    } else if (cmd.action == "resume") {
      {
        std::lock_guard<std::mutex> rlk(replay_mu);
        replay_stopped = false;
      }
      trace_cursor->Resume();
    } else if (cmd.action == "stop") {
      trace_cursor->Pause();
      (void)trace_cursor->SeekToProgress(0.0);
      {
        std::lock_guard<std::mutex> rlk(replay_mu);
        replay_stopped = true;
      }
      do_reset = true;
    } else if (cmd.action == "seek") {
      if (cmd.has_seek_utc_ns) {
        (void)trace_cursor->SeekToUtcNs(cmd.seek_utc_ns);
      } else if (cmd.has_seek_progress_ratio) {
        (void)trace_cursor->SeekToProgress(cmd.seek_progress_ratio);
      }
      do_reset = true;
    }

    if (do_reset) {
      const std::uint64_t rec_now = trace_cursor->recorded_cursor_utc_ns();
      {
        std::lock_guard<std::mutex> rlk(replay_mu);
        last_csv_tbm_sig.clear();
        has_prev_replay_rec_utc = true;
        prev_replay_rec_utc_ns = rec_now;
        if (tbm_replay) {
          tbm_replay->SeekToRecordedUtcNs(rec_now);
        }
      }
      if (regime_engine) {
        regime_engine->ResetForReplay();
      }
    }

    // Re-sync domains + regime immediately without advancing beyond the sought point.
    TickDomains(0.0, /*advance_cursor=*/false);
    ForwardDaqReplayControlBestEffort(cmd);
    return BuildScenarioReplaySnapshot();
  }
};

StationHost::StationHost(StationHostConfig config)
    : impl_(std::make_unique<Impl>(std::move(config))) {}

StationHost::~StationHost() { Stop(); }

bool StationHost::Start(std::string& error_out) {
  if (impl_->running.load(std::memory_order_acquire)) {
    return true;
  }
  impl_->stopping.store(false, std::memory_order_release);

  try {
    auto& c = impl_->cfg;
    if (!c.ipc_dir.empty()) {
      std::filesystem::create_directories(c.ipc_dir);
      ::chmod(c.ipc_dir.c_str(), 0700);
    }
    if (!c.rpc_endpoint.empty()) {
      impl_->rpc_ep = c.rpc_endpoint;
    } else if (!c.ipc_dir.empty()) {
      impl_->rpc_ep = "ipc://" + c.ipc_dir + "/muon-station.control.ipc";
    } else {
      impl_->rpc_ep = "inproc://muon/station/" + c.instance_id + "/rpc";
    }

    if (!c.state_endpoint.empty()) {
      impl_->state_ep = c.state_endpoint;
    } else if (!c.ipc_dir.empty()) {
      impl_->state_ep = "ipc://" + c.ipc_dir + "/muon-station.state.ipc";
    } else {
      impl_->state_ep = "inproc://muon/station/" + c.instance_id + "/state";
    }

    if (!c.sync2_rpc_endpoint.empty()) {
      impl_->sync2_rpc_ep = c.sync2_rpc_endpoint;
    } else if (!c.ipc_dir.empty()) {
      impl_->sync2_rpc_ep = "ipc://" + c.ipc_dir + "/muon-station-sync2.control.ipc";
    } else if (impl_->rpc_ep.compare(0U, 6U, "ipc://") == 0) {
      const auto slash = impl_->rpc_ep.rfind('/');
      if (slash != std::string::npos && slash >= 6U) {
        impl_->sync2_rpc_ep = impl_->rpc_ep.substr(0U, slash) + "/muon-station-sync2.control.ipc";
      } else {
        impl_->sync2_rpc_ep = "inproc://muon/station/" + c.instance_id + "/sync2";
      }
    } else {
      impl_->sync2_rpc_ep = "inproc://muon/station/" + c.instance_id + "/sync2";
    }

    // Prepare configs BEFORE starting Backbone endpoints.
    hal::TraceLoadOptions trace_opts{};
    if (!c.device_map_path.empty()) {
      if (!hal::LoadDeviceMapFromTomlFile(c.device_map_path, impl_->device_map, error_out)) {
        return false;
      }
      impl_->has_device_map = true;
    }

    if (c.mode == StationMode::kReplay && !c.replay_csv_path.empty()) {
      if (impl_->has_device_map) {
        const auto pdevs = impl_->device_map.DevicesForDomain("pose");
        if (!pdevs.empty()) {
          trace_opts.pose_axis_map = pdevs.front().pose_axis_map;
          trace_opts.pose_axis_sign = pdevs.front().pose_axis_sign;
        }
        const auto vdevs = impl_->device_map.DevicesForDomain("vibration/internal");
        if (!vdevs.empty()) {
          trace_opts.velocity_scale = vdevs.front().velocity_scale;
        }
      }
      std::vector<hal::HistoricalStationFrame> frames;
      if (!hal::LoadShentieCsvTrace(c.replay_csv_path, frames, error_out, trace_opts)) {
        return false;
      }
      impl_->trace_cursor = std::make_shared<hal::TraceReplayCursor>(
          std::move(frames), c.replay_speedup, c.replay_clock_mode);
      impl_->trace_cursor->SetLoop(c.replay_loop);
      impl_->trace_cursor->StartMonotonicPlayback(c.replay_speedup);
    }
    if (!c.replay_tbm_path.empty()) {
      impl_->tbm_replay = std::make_unique<regime::TbmReplaySource>();
      if (!impl_->tbm_replay->LoadFromFile(c.replay_tbm_path, error_out)) {
        return false;
      }
      if (impl_->trace_cursor && !impl_->trace_cursor->empty()) {
        impl_->tbm_replay->SeekToRecordedUtcNs(impl_->trace_cursor->recorded_start_utc_ns());
      }
    }

    StationCoreHostOptions coord_opts{};
    coord_opts.campaign_id = c.campaign_id;
    coord_opts.instance_id = c.instance_id;
    coord_opts.daq_output_dir = c.daq_output_dir;
    coord_opts.channel_map_path = c.channel_map_path;
    coord_opts.contracts_dir = c.contracts_dir;
    coord_opts.work_dir = c.work_dir.empty() ? (c.db_dir + "/work") : c.work_dir;
    coord_opts.bundle_stage_dir = c.bundle_stage_dir;
    coord_opts.conditions_db_dir =
        !c.conditions_db_dir.empty() ? c.conditions_db_dir : (c.db_dir + "/conditions");
    coord_opts.journal_db_path =
        !c.journal_db_path.empty() ? c.journal_db_path : (c.db_dir + "/instrument_journal.db");
    coord_opts.deployment_profile = c.deployment_profile;
    coord_opts.active_recipe = c.active_recipe;
    coord_opts.probation_duration_s = c.probation_duration_s;
    coord_opts.probation_tracks_required = c.probation_tracks_required;
    coord_opts.probation_stall_grace_s = c.probation_stall_grace_s;
    coord_opts.probation_noise_storm_ratio = c.probation_noise_storm_ratio;
    coord_opts.require_lease_for_domains = c.require_lease_for_domains;
    coord_opts.adopt_if_running = c.adopt_if_running;
    coord_opts.has_startup_baseline_override = c.has_startup_baseline_override;
    coord_opts.startup_baseline_override = c.startup_baseline_override;
    coord_opts.external_components_provider = []() {
      std::vector<muon::v1::ComponentDescriptor> out;
#if defined(MUON_STATION_HOST_HAS_CORE) && MUON_STATION_HOST_HAS_CORE
      const auto& creg = muon::pipeline::StageRegistry::Instance().component_registry();
      for (const auto& m : creg.ListMetadata()) {
        out.push_back(muon::instrument_core::ToProtoComponentDescriptor(m, "pipeline_stage"));
      }
#endif
      for (const auto& m : domains::DomainBackendRegistry::Global().ListMetadata()) {
        out.push_back(muon::instrument_core::ToProtoComponentDescriptor(m, "domain_backend"));
      }
      return out;
    };
    coord_opts.domain_capabilities_provider = [this]() {
      std::map<std::string, muon::v1::DomainBackendCapabilities> out;
      for (const auto& [dom_id, srv] : impl_->domain_servers) {
        if (srv != nullptr) {
          out.emplace(dom_id, srv->DescribeBackendCapabilities());
        }
      }
      return out;
    };

    if (!c.topology_path.empty()) {
      if (!LoadStationTopologyFromTomlFile(c.topology_path, coord_opts.topology, error_out)) {
        return false;
      }
    } else {
      // Consolidated sensible defaults when no external topology file is provided.
      coord_opts.topology.machine_id =
          impl_->has_device_map ? impl_->device_map.machine_id : "shentie-device-3";
      coord_opts.topology.lv.presence = DomainPresence::kOptional;
      coord_opts.topology.hv.presence = DomainPresence::kRequired;
      coord_opts.topology.gas.presence = DomainPresence::kRequired;
      coord_opts.topology.env_internal.presence = DomainPresence::kRequired;
      coord_opts.topology.env_external.presence = DomainPresence::kOptional;
      coord_opts.topology.vibration_internal.presence = DomainPresence::kOptional;
      coord_opts.topology.vibration_external.presence = DomainPresence::kOptional;
      coord_opts.topology.pose.presence = DomainPresence::kOptional;
      coord_opts.topology.regimed.presence =
          (c.role == StationRole::kFull) ? DomainPresence::kOptional : DomainPresence::kDisabled;
      if (impl_->has_device_map) {
        for (const auto& bnd : impl_->device_map.bindings) {
          if (coord_opts.topology.FindSlot(bnd.domain_instance) == nullptr &&
              domains::ClassifyDomainKind(bnd.domain_instance) != domains::DomainKind::kUnknown) {
            DomainEndpointSlot extra{};
            extra.presence = DomainPresence::kOptional;
            coord_opts.topology.extra_domains[bnd.domain_instance] = std::move(extra);
          }
        }
      }
    }
    impl_->min_gain_mesh_voltage_v = coord_opts.topology.safety.min_gain_mesh_voltage_v;

    if (c.mode == StationMode::kReplay) {
      coord_opts.topology.safety.time_source = StationTimeSource::kReplay;
      auto cursor_weak = std::weak_ptr<hal::TraceReplayCursor>(impl_->trace_cursor);
      coord_opts.replay_clock_frozen_fn = [cursor_weak]() {
        if (auto cur = cursor_weak.lock()) {
          return cur->is_paused() || cur->is_at_eof();
        }
        return false;
      };
    }
    if (!c.daq_rpc_endpoint.empty()) {
      if (c.daq_rpc_endpoint == "none") {
        coord_opts.topology.daq.presence = DomainPresence::kDisabled;
      } else {
        coord_opts.topology.daq.presence = DomainPresence::kRequired;
        coord_opts.topology.daq.rpc_endpoint = c.daq_rpc_endpoint;
        coord_opts.topology.daq.url = c.daq_rpc_endpoint;
        coord_opts.topology.daq.state_endpoint = c.daq_state_endpoint;
      }
    } else if (!c.daq_client_factory && c.topology_path.empty()) {
      coord_opts.topology.daq.presence = DomainPresence::kDisabled;
    }

    if (!c.pipe_rpc_endpoint.empty()) {
      if (c.pipe_rpc_endpoint == "none") {
        coord_opts.topology.dqm.presence = DomainPresence::kDisabled;
      } else {
        coord_opts.topology.dqm.presence = DomainPresence::kOptional;
        coord_opts.topology.dqm.rpc_endpoint = c.pipe_rpc_endpoint;
        coord_opts.topology.dqm.url = c.pipe_rpc_endpoint;
        coord_opts.topology.dqm.state_endpoint = c.pipe_state_endpoint;
      }
    } else if (!c.dqm_client_factory && c.topology_path.empty()) {
      coord_opts.topology.dqm.presence = DomainPresence::kDisabled;
    }

    if (!c.regime_rpc_endpoint.empty()) {
      if (c.regime_rpc_endpoint == "none") {
        coord_opts.topology.regimed.presence = DomainPresence::kDisabled;
      } else {
        coord_opts.topology.regimed.presence = DomainPresence::kOptional;
        coord_opts.topology.regimed.rpc_endpoint = c.regime_rpc_endpoint;
        coord_opts.topology.regimed.url = c.regime_rpc_endpoint;
      }
    }
    if (!c.regime_state_endpoint.empty()) {
      coord_opts.topology.regimed.state_endpoint = c.regime_state_endpoint;
    }

    CampaignConfig camp_cfg = MakeDefaultLab3SigmaConfig();
    if (!c.campaign_config_path.empty()) {
      if (!LoadCampaignConfigAuto(c.campaign_config_path, camp_cfg, error_out)) {
        return false;
      }
      coord_opts.campaign_config_path = c.campaign_config_path;
      if ((coord_opts.campaign_id.empty() || coord_opts.campaign_id == "default-campaign" ||
           coord_opts.campaign_id == "camp-default" || coord_opts.campaign_id == "camp-001") &&
          !camp_cfg.campaign_name.empty()) {
        coord_opts.campaign_id = camp_cfg.campaign_name;
      }
    }

    std::filesystem::create_directories(c.db_dir);
    if (!impl_->regime_store.Open(c.db_dir + "/regime", error_out)) {
      return false;
    }

    const std::string eff_history_rpc =
        !c.history_rpc_endpoint.empty() ? c.history_rpc_endpoint
                                        : coord_opts.topology.history_rpc_endpoint;
    const bool enable_embedded_telem_historian =
        (!eff_history_rpc.empty() && eff_history_rpc != "none") || !c.telem_sqlite_path.empty();
    const bool history_rpc_is_inproc =
        (eff_history_rpc == "shared") || IsInprocEndpoint(eff_history_rpc);
    const bool config_rpc_is_inproc =
        (c.config_rpc_endpoint == "shared") || IsInprocEndpoint(c.config_rpc_endpoint);
    const bool sync2_rpc_is_inproc = IsInprocEndpoint(impl_->sync2_rpc_ep);

    const bool daq_is_inproc =
        static_cast<bool>(c.daq_client_factory) ||
        (coord_opts.topology.daq.presence == DomainPresence::kDisabled) ||
        (IsInprocEndpoint(coord_opts.topology.daq.effective_rpc_endpoint()) &&
         IsInprocEndpoint(coord_opts.topology.daq.state_endpoint));
    const bool dqm_is_inproc =
        static_cast<bool>(c.dqm_client_factory) ||
        (coord_opts.topology.dqm.presence == DomainPresence::kDisabled) ||
        (IsInprocEndpoint(coord_opts.topology.dqm.effective_rpc_endpoint()) &&
         IsInprocEndpoint(coord_opts.topology.dqm.state_endpoint));

    auto slot_is_inproc = [](const DomainEndpointSlot& s) {
      return s.presence == DomainPresence::kDisabled ||
             (IsInprocEndpoint(s.effective_rpc_endpoint()) && IsInprocEndpoint(s.state_endpoint));
    };
    const bool coord_domains_inproc =
        slot_is_inproc(coord_opts.topology.lv) &&
        slot_is_inproc(coord_opts.topology.hv) &&
        slot_is_inproc(coord_opts.topology.gas) &&
        slot_is_inproc(coord_opts.topology.env_internal) &&
        slot_is_inproc(coord_opts.topology.env_external) &&
        slot_is_inproc(coord_opts.topology.vibration_internal) &&
        slot_is_inproc(coord_opts.topology.vibration_external) &&
        slot_is_inproc(coord_opts.topology.pose) &&
        slot_is_inproc(coord_opts.topology.regimed);
    const bool all_inproc = c.ipc_dir.empty() && IsInprocEndpoint(impl_->rpc_ep) &&
                            IsInprocEndpoint(impl_->state_ep) &&
                            IsInprocEndpoint(c.daq_rpc_endpoint) &&
                            IsInprocEndpoint(c.daq_state_endpoint) &&
                            IsInprocEndpoint(c.pipe_rpc_endpoint) &&
                            IsInprocEndpoint(c.pipe_state_endpoint) &&
                            IsInprocEndpoint(c.replay_daq_rpc_endpoint) &&
                            daq_is_inproc &&
                            dqm_is_inproc &&
                            history_rpc_is_inproc &&
                            config_rpc_is_inproc &&
                            sync2_rpc_is_inproc &&
                            ((c.role == StationRole::kFull) || coord_domains_inproc);

    // 1. Create shared BackboneContext + ControlNodeHost + StatePublisher.
    // For kFull, isolate embedded domains + regime onto an internal inproc:// ControlServer actor
    // so synchronous InstrumentControlService -> domain RPCs never re-enter the station RPC actor.
    impl_->bb_ctx = std::make_unique<muon::backbone::BackboneContext>(all_inproc ? 0 : 1);
    impl_->node_host = std::make_unique<muon::backbone::ControlNodeHost>(*impl_->bb_ctx);
    impl_->rpc_endpoint_ptr = &impl_->node_host->add_endpoint("station", impl_->rpc_ep);
    impl_->sync2_endpoint_ptr = &impl_->node_host->add_endpoint("sync2", impl_->sync2_rpc_ep);
    impl_->state_pub = std::make_unique<muon::backbone::StatePublisher>(*impl_->bb_ctx, impl_->state_ep);

    // 2 & 3. Consolidated in-process domain + regime servers (only in kFull host role).
    if (c.role == StationRole::kFull) {
      impl_->internal_domains_rpc_ep =
          "inproc://muon/station_domains/" + c.instance_id + "_" +
          std::to_string(reinterpret_cast<std::uintptr_t>(this)) + "/rpc";
      impl_->domains_rpc_endpoint_ptr =
          &impl_->node_host->add_endpoint("station_domains", impl_->internal_domains_rpc_ep);

      // Spawn ONLY slow-control/sensor domains that are NOT disabled in station_topology.toml ([P0-2], FR-005).
      const std::vector<std::string> domains = coord_opts.topology.EnabledSlowControlDomains();
      const bool hw_mode =
          impl_->has_device_map &&
          (c.mode == StationMode::kGen1 || c.sim_modbus_bus || !c.sim_modbus_buses.empty()) &&
          !impl_->trace_cursor;
      if (hw_mode) {
        impl_->board_sessions = std::make_shared<domains::BoardSessionRegistry>(
            &impl_->device_map, c.sim_modbus_bus,
            c.sim_modbus_buses.empty() ? nullptr : &c.sim_modbus_buses);
      }

      for (const auto& dom : domains) {
        domains::DomainServerConfig dcfg{};
        dcfg.domain_instance = dom;
        dcfg.target_id = coord_opts.topology.machine_id;
        dcfg.rpc_endpoint = impl_->internal_domains_rpc_ep;
        dcfg.state_endpoint = impl_->state_ep;
        dcfg.shared_context = impl_->bb_ctx.get();
        dcfg.shared_rpc_endpoint = impl_->domains_rpc_endpoint_ptr;
        dcfg.shared_state_pub = impl_->state_pub.get();
        dcfg.require_lease_for_commands = c.require_lease_for_domains;
        dcfg.enable_background_loop = false;
        dcfg.read_only = c.read_only;
        dcfg.advance_trace_cursor_on_tick = false;
        if (domains::ClassifyDomainKind(dom) == domains::DomainKind::kHv &&
            coord_opts.topology.env_internal.presence != DomainPresence::kDisabled) {
          dcfg.local_env_cache = impl_->local_env_cache;
          dcfg.suppress_cross_bus_local_env_modbus = true;
        }
        if (hw_mode) {
          dcfg.require_hardware = true;
          dcfg.device_map = &impl_->device_map;
          dcfg.board_sessions = impl_->board_sessions;
          dcfg.sim_bus = c.sim_modbus_bus;
          dcfg.sim_buses_by_id = c.sim_modbus_buses.empty() ? nullptr : &c.sim_modbus_buses;
        } else if (!impl_->trace_cursor) {
          dcfg.backend_id = "sim";
        }

        domains::DomainAdaptersBinding bind{};
        if (impl_->has_device_map &&
            domains::ClassifyDomainKind(dom) == domains::DomainKind::kPose) {
          const auto pdevs = impl_->device_map.DevicesForDomain(dom);
          if (!pdevs.empty()) {
            dcfg.pose_ref_roll_deg = pdevs.front().pose_ref_roll_deg;
            dcfg.pose_ref_pitch_deg = pdevs.front().pose_ref_pitch_deg;
            dcfg.pose_tilt_warn_deg = pdevs.front().pose_tilt_warn_deg;
          }
        }
        if (impl_->trace_cursor) {
          bind.trace_cursor = impl_->trace_cursor;
        }

        auto srv = domains::MakeBackboneDomainServer(dcfg, std::move(bind));
        if (!srv->Start(error_out)) {
          Stop();
          return false;
        }
        impl_->domain_servers.emplace(dom, std::move(srv));
      }

      // 3. Register consolidated RegimeEngine + BackboneRegimeServer onto shared endpoint + publisher.
      regime::RegimeEngineConfig reng_cfg{};
      reng_cfg.campaign_id = coord_opts.campaign_id;
      reng_cfg.instance_id = c.instance_id + "-regime";
      impl_->regime_engine = std::make_unique<regime::RegimeEngine>(reng_cfg, &impl_->regime_store);

      regime::RegimeServerConfig rsrv_cfg{};
      rsrv_cfg.rpc_endpoint = impl_->internal_domains_rpc_ep;
      rsrv_cfg.state_endpoint = impl_->state_ep;
      rsrv_cfg.instance_id = reng_cfg.instance_id;
      rsrv_cfg.shared_context = impl_->bb_ctx.get();
      rsrv_cfg.shared_rpc_endpoint = impl_->domains_rpc_endpoint_ptr;
      rsrv_cfg.shared_state_pub = impl_->state_pub.get();

      regime::RegimeServerCallbacks rcb{};
      rcb.get_status = [this]() { return impl_->regime_engine->SnapshotStatus(); };
      rcb.ingest_observations = [this](const std::vector<regime::SignalObservation>& batch) {
        return impl_->regime_engine->IngestObservations(batch);
      };
      rcb.get_backfill = [this](std::uint64_t since_id, std::size_t limit) {
        return impl_->regime_engine->DrainOrQueryBackfill(since_id, limit);
      };
      rcb.get_openmetrics = [this]() { return impl_->regime_engine->RenderOpenMetrics(); };

      impl_->regime_server = regime::MakeBackboneRegimeServer(rsrv_cfg, std::move(rcb));
      impl_->regime_engine->AttachServer(impl_->regime_server.get());
      if (!impl_->regime_server->Start(error_out)) {
        Stop();
        return false;
      }
    }

    // 4. Register BackboneInstrumentServer onto shared endpoint + publisher BEFORE bind!
    InstrumentServerConfig isrv_cfg{};
    isrv_cfg.rpc_endpoint = impl_->rpc_ep;
    isrv_cfg.state_endpoint = impl_->state_ep;
    isrv_cfg.instance_id = c.instance_id;
    isrv_cfg.shared_context = impl_->bb_ctx.get();
    isrv_cfg.shared_rpc_endpoint = impl_->rpc_endpoint_ptr;
    isrv_cfg.shared_state_pub = impl_->state_pub.get();

    impl_->accepting_rpcs.store(false, std::memory_order_release);
    {
      std::lock_guard<std::mutex> lk(impl_->coord_ready_mu);
      impl_->coord_ready = false;
    }
    auto raw_coord = [this]() -> StationCoreHost* {
      return impl_->coord_ptr.load(std::memory_order_acquire);
    };
    auto safe_coord = [this]() -> StationCoreHost* {
      if (impl_->accepting_rpcs.load(std::memory_order_acquire)) {
        std::unique_lock<std::mutex> lk(impl_->coord_ready_mu);
        // Use system_clock wait_until (pthread_cond_timedwait) rather than steady_clock wait_for
        // (pthread_cond_clockwait), which GCC 11 libtsan does not intercept cleanly.
        impl_->coord_ready_cv.wait_until(
            lk, std::chrono::system_clock::now() + std::chrono::seconds(5), [this]() {
              return impl_->coord_ready || impl_->stopping.load(std::memory_order_acquire);
            });
      }
      return impl_->coord_ptr.load(std::memory_order_acquire);
    };
    InstrumentServerCallbacks icb{};
    icb.get_status = [safe_coord]() {
      auto* p = safe_coord();
      return p ? p->SnapshotStatus() : InstrumentStatusSnapshot{};
    };
    icb.start_campaign = [safe_coord]() {
      auto* p = safe_coord();
      return p ? p->RequestStartCampaign()
               : ControlActionResult{false, 503, "STARTING", "coordinator starting", {}};
    };
    icb.stop_campaign = [safe_coord]() {
      auto* p = safe_coord();
      return p ? p->RequestStopCampaign()
               : ControlActionResult{false, 503, "STARTING", "coordinator starting", {}};
    };
    icb.set_mode = [safe_coord](const ModeChangeRequest& r) {
      auto* p = safe_coord();
      return p ? p->RequestSetMode(r)
               : ControlActionResult{false, 503, "STARTING", "coordinator starting", {}};
    };
    icb.safety_ack = [safe_coord](const SafetyAckRequest& r) {
      auto* p = safe_coord();
      return p ? p->RequestSafetyAck(r)
               : ControlActionResult{false, 503, "STARTING", "coordinator starting", {}};
    };
    icb.safety_preempt = [safe_coord](const std::string& verb,
                                      const std::string& issued_by,
                                      const std::string& reason) {
      auto* p = safe_coord();
      return p ? p->RequestSafetyPreempt(verb, issued_by, reason)
               : ControlActionResult{false, 503, "STARTING", "coordinator starting", {}};
    };
    icb.safety_bypass = [safe_coord](const SafetyBypassRequest& r) {
      auto* p = safe_coord();
      return p ? p->RequestSafetyBypass(r)
               : ControlActionResult{false, 503, "STARTING", "coordinator starting", {}};
    };
    icb.get_openmetrics = [safe_coord]() {
      auto* p = safe_coord();
      return p ? p->RenderOpenMetrics() : std::string{};
    };
    icb.fill_overview_proto_bytes = [this, safe_coord]() {
      return impl_->BuildOverviewProtoBytes(safe_coord());
    };
    icb.get_scenario_replay_status = [this]() {
      return impl_->BuildScenarioReplaySnapshot();
    };
    icb.control_scenario_replay = [this](const ScenarioReplayCommand& cmd) {
      return impl_->HandleScenarioReplayControl(cmd);
    };
    icb.apply_conditions_bundle = [safe_coord](const std::string& staged_path,
                                               const std::vector<std::uint8_t>& inline_zstd,
                                               const std::string& expected_sha256,
                                               int upgrade_mode,
                                               const std::string& issued_by,
                                               bool async_queue,
                                               const ConditionsRpcAuth& auth) {
      auto* p = safe_coord();
      return p ? p->RequestApplyConditionsBundle(staged_path, inline_zstd, expected_sha256,
                                                 upgrade_mode, issued_by, async_queue, auth)
               : ControlActionResult{false, 503, "STARTING", "coordinator starting", {}, 0U, {}, {},
                                     muon::v1::ERROR_CODE_UNAVAILABLE};
    };
    icb.rollback_conditions_epoch = [safe_coord](const std::string& reason,
                                                 const std::string& issued_by,
                                                 const ConditionsRpcAuth& auth) {
      auto* p = safe_coord();
      return p ? p->RequestRollbackConditionsEpoch(reason, issued_by, auth)
               : ControlActionResult{false, 503, "STARTING", "coordinator starting", {}, 0U, {}, {},
                                     muon::v1::ERROR_CODE_UNAVAILABLE};
    };

    // Register dedicated worker ControlServer `Sync-2` for synchronous bundle imports & exports
    // without ever blocking `station` RPC / SafetyPreempt!
    const std::string sync2_ep_copy = impl_->sync2_rpc_ep;
    for (const char* sname : {"sync2", "instrument", "muon.v1.InstrumentControlService"}) {
      impl_->sync2_endpoint_ptr
          ->register_handler<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
              sname, "ApplyConditionsBundle",
              [safe_coord, sync2_ep_copy](const muon::backbone::ControlContext& rctx,
                                          const muon::v1::ApplyConditionsBundleRequest& req,
                                          muon::v1::CommandResponse& rep) {
                auto* p = safe_coord();
                if (p == nullptr) {
                  return muon::backbone::ControlStatus::Error(503, "STARTING", "coordinator starting");
                }
                ConditionsRpcAuth auth{};
                muon::backbone::ControlStatus auth_err;
                if (!BuildSync2RpcAuth(rctx, sync2_ep_copy, req.lease_token(), auth, auth_err)) {
                  rep.set_request_id(rctx.request_id);
                  rep.set_accepted(false);
                  rep.set_code(auth_err.code);
                  rep.set_error_code(auth_err.error_code);
                  rep.set_message(auth_err.detail);
                  return auth_err;
                }
                const std::string actor =
                    !req.issued_by().empty()
                        ? req.issued_by()
                        : (!rctx.principal.empty() ? rctx.principal : rctx.caller);
                const std::vector<std::uint8_t> bytes(req.inline_zstd_bytes().begin(),
                                                      req.inline_zstd_bytes().end());
                const auto r = p->RequestApplyConditionsBundle(
                    req.staged_bundle_path(), bytes, req.expected_sha256(),
                    static_cast<int>(req.upgrade_mode()), actor, /*async_queue=*/false, auth);
                rep.set_request_id(rctx.request_id);
                rep.set_accepted(r.ok);
                if (r.code != muon::v1::ERROR_CODE_UNSPECIFIED) {
                  rep.set_code(r.code);
                }
                rep.set_error_code(r.error_code);
                rep.set_message(r.detail);
                rep.set_state(r.error_code.empty() ? "SYNC2_DONE" : r.error_code);
                if (r.ok) {
                  return muon::backbone::ControlStatus::Ok();
                }
                if (r.code != muon::v1::ERROR_CODE_UNSPECIFIED) {
                  auto st = muon::backbone::ControlStatus::FromErrorCode(r.code, r.detail);
                  if (r.status_code >= 400 && r.status_code < 600) {
                    st.status = r.status_code;
                  }
                  st.request_id = rctx.request_id;
                  return st;
                }
                return muon::backbone::ControlStatus::Error(r.status_code, r.error_code, r.detail);
              });
      impl_->sync2_endpoint_ptr
          ->register_handler<muon::v1::RollbackConditionsEpochRequest, muon::v1::CommandResponse>(
              sname, "RollbackConditionsEpoch",
              [safe_coord, sync2_ep_copy](const muon::backbone::ControlContext& rctx,
                                          const muon::v1::RollbackConditionsEpochRequest& req,
                                          muon::v1::CommandResponse& rep) {
                auto* p = safe_coord();
                if (p == nullptr) {
                  return muon::backbone::ControlStatus::Error(503, "STARTING", "coordinator starting");
                }
                ConditionsRpcAuth auth{};
                muon::backbone::ControlStatus auth_err;
                if (!BuildSync2RpcAuth(rctx, sync2_ep_copy, req.lease_token(), auth, auth_err)) {
                  rep.set_request_id(rctx.request_id);
                  rep.set_accepted(false);
                  rep.set_code(auth_err.code);
                  rep.set_error_code(auth_err.error_code);
                  rep.set_message(auth_err.detail);
                  return auth_err;
                }
                const std::string actor =
                    !req.issued_by().empty()
                        ? req.issued_by()
                        : (!rctx.principal.empty() ? rctx.principal : rctx.caller);
                const auto r = p->RequestRollbackConditionsEpoch(req.reason(), actor, auth);
                rep.set_request_id(rctx.request_id);
                rep.set_accepted(r.ok);
                if (r.code != muon::v1::ERROR_CODE_UNSPECIFIED) {
                  rep.set_code(r.code);
                }
                rep.set_error_code(r.error_code);
                rep.set_message(r.detail);
                rep.set_state(r.error_code.empty() ? "ROLLED_BACK_LKG" : r.error_code);
                if (r.ok) {
                  return muon::backbone::ControlStatus::Ok();
                }
                if (r.code != muon::v1::ERROR_CODE_UNSPECIFIED) {
                  auto st = muon::backbone::ControlStatus::FromErrorCode(r.code, r.detail);
                  if (r.status_code >= 400 && r.status_code < 600) {
                    st.status = r.status_code;
                  }
                  st.request_id = rctx.request_id;
                  return st;
                }
                return muon::backbone::ControlStatus::Error(r.status_code, r.error_code, r.detail);
              });
    }

    impl_->inst_server = MakeBackboneInstrumentServer(isrv_cfg, std::move(icb));
    if (!impl_->inst_server->Start(error_out)) {
      Stop();
      return false;
    }

    if (enable_embedded_telem_historian) {
      telem_historian::TelemHistorianConfig tcfg{};
      tcfg.station_id = coord_opts.topology.machine_id;
      tcfg.shared_context = impl_->bb_ctx.get();
      tcfg.sqlite_spool_path =
          !c.telem_sqlite_path.empty() ? c.telem_sqlite_path : (c.db_dir + "/telem_spool.sqlite");
      // Embedded TelemHistorian receives StateBus messages via StationHost::overview_subs
      // (zero duplicate StateSubscriber reactor threads; TD-QUAL-28).
      impl_->telem_historian = std::make_unique<telem_historian::TelemHistorian>(std::move(tcfg));
      if (!eff_history_rpc.empty() && eff_history_rpc != "none") {
        muon::backbone::ControlServer* hist_ep =
            (eff_history_rpc == impl_->rpc_ep || eff_history_rpc == "shared")
                ? impl_->rpc_endpoint_ptr
                : &impl_->node_host->add_endpoint("telemetry_history", eff_history_rpc);
        telem_historian::RegisterTelemetryHistoryRpcHandlers(*hist_ep, *impl_->telem_historian);
      }
    }

    // 4b. Register StationConfigService ("config" / "muon.v1.ConfigService") when config_dir or
    // topology/device_map path is available (unless disabled via config_rpc_endpoint == "none").
    std::string eff_config_dir = c.config_dir;
    if (eff_config_dir.empty() && !c.topology_path.empty()) {
      eff_config_dir = std::filesystem::path(c.topology_path).parent_path().string();
    } else if (eff_config_dir.empty() && !c.device_map_path.empty()) {
      eff_config_dir = std::filesystem::path(c.device_map_path).parent_path().string();
    }
    if (c.config_rpc_endpoint != "none" &&
        (!eff_config_dir.empty() || !c.config_rpc_endpoint.empty())) {
      config_service::StationConfigServiceOptions cs_opts{};
      cs_opts.config_dir =
          !eff_config_dir.empty() ? eff_config_dir : (c.db_dir + "/station_config");
      cs_opts.conditions_dir = coord_opts.conditions_db_dir;
      cs_opts.conditions_status_callback = [raw_coord]() {
        muon::v1::ConditionsStatusSummary cs;
        if (auto* p = raw_coord()) {
          const auto st = p->SnapshotStatus();
          cs.set_bootstrap_required(st.conditions_bootstrap_required);
          cs.set_active_condition_set(st.conditions_active_set);
          cs.set_probation_state(st.conditions_probation_state);
          cs.set_probation_remaining_s(st.conditions_probation_remaining_s);
          cs.set_pending_u2_upgrade(st.conditions_pending_u2_upgrade);
        }
        return cs;
      };
      cs_opts.on_conditions_mutated_callback = [raw_coord]() {
        if (auto* p = raw_coord()) {
          p->RefreshConditionsSummary();
        }
      };
      cs_opts.topology_path = c.topology_path;
      cs_opts.device_map_path = c.device_map_path;
      cs_opts.default_station_id = coord_opts.topology.machine_id;
      cs_opts.safety_lock_callback = [this, raw_coord]() {
        muon::v1::ConfigSafetyLock lock;
        bool daq_active = false;
        double max_hv_abs_v = 0.0;
        if (auto* p = raw_coord()) {
          const auto st = p->SnapshotStatus();
          if (st.lifecycle != CampaignLifecycleState::kIdle &&
              st.lifecycle != CampaignLifecycleState::kManualHold) {
            daq_active = true;
          }
          const auto v2_st = p->core().GetStatus();
          if (v2_st.lifecycle() != muon::v1::LIFECYCLE_STATE_IDLE) {
            daq_active = true;
          }
        }
        {
          std::lock_guard<std::mutex> lk(impl_->cache_mu);
          auto ends_with_status = [](std::string_view s) noexcept {
            static constexpr std::string_view kSfx = "/status";
            return s.size() >= kSfx.size() &&
                   s.compare(s.size() - kSfx.size(), kSfx.size(), kSfx) == 0;
          };
          for (const auto& [topic, payload] : impl_->cached_topic_bytes) {
            if (topic == "state/daq/status" ||
                (topic.rfind("state/daq/", 0U) == 0U && ends_with_status(topic))) {
              muon::v1::DaqStatus ds;
              if (ds.ParseFromString(payload) &&
                  (ds.state() == muon::v1::DAQ_STATE_RUNNING ||
                   ds.state() == muon::v1::DAQ_STATE_INITIALIZING ||
                   ds.state() == muon::v1::DAQ_STATE_CONFIGURING ||
                   ds.state() == muon::v1::DAQ_STATE_STARTING ||
                   ds.state() == muon::v1::DAQ_STATE_STOPPING)) {
                daq_active = true;
              }
            } else if (topic == "state/domain/hv/status" ||
                       (topic.rfind("state/domain/hv/", 0U) == 0U && ends_with_status(topic))) {
              muon::v1::HvStatus hs;
              if (hs.ParseFromString(payload)) {
                for (const auto& ch : hs.channels()) {
                  max_hv_abs_v = std::max(max_hv_abs_v, std::abs(ch.voltage_v()));
                  if (ch.state() == muon::v1::HV_STATE_ON ||
                      ch.state() == muon::v1::HV_STATE_RAMPING_UP) {
                    max_hv_abs_v = std::max(max_hv_abs_v, std::abs(ch.setpoint_v()));
                  }
                }
              }
            }
          }
        }
        lock.set_daq_active(daq_active);
        lock.set_max_hv_abs_v(max_hv_abs_v);
        lock.set_hv_active(max_hv_abs_v > 50.0);
        lock.set_locked(daq_active || (max_hv_abs_v > 50.0));
        if (lock.locked()) {
          std::string reason = "Live safety lock active:";
          if (daq_active) reason += " DAQ running";
          if (max_hv_abs_v > 50.0) {
            reason += " |HV|=" + std::to_string(static_cast<int>(std::llround(max_hv_abs_v))) +
                      " V > 50 V";
          }
          lock.set_reason(reason);
        } else {
          lock.set_reason("idle");
        }
        return lock;
      };
      auto sync_entry_to_core = [](muon::instrument_core::InstrumentCore& core_ref,
                                   const muon::v1::ApprovedProfileEntry& entry) {
        std::string sync_err;
        if (entry.kind() == "recipe") {
          muon::instrument_core::RecipeDefinition parsed{};
          muon::v1::ValidateRecipeResponse vrep;
          if (muon::instrument_core::ValidateRecipeToml(
                  entry.content_toml(), muon::v1::PRODUCT_PROFILE_UNSPECIFIED, &parsed, vrep)) {
            if (parsed.recipe_id.empty()) parsed.recipe_id = entry.profile_id();
            (void)core_ref.RegisterOrUpdateRecipe(parsed, sync_err);
          }
        } else if (entry.kind() == "deployment_profile") {
          muon::instrument_core::DeploymentProfileDefinition dp{};
          std::vector<muon::component::Diagnostic> diags;
          if (muon::instrument_core::ValidateDeploymentProfileToml(entry.content_toml(), dp,
                                                                   diags)) {
            if (dp.profile_id.empty()) dp.profile_id = entry.profile_id();
            (void)core_ref.RegisterOrUpdateDeploymentProfile(dp, sync_err);
          }
        }
      };
      cs_opts.profile_published_callback =
          [this, raw_coord, sync_entry_to_core](const muon::v1::ApprovedProfileEntry& entry) {
            if (auto* p = raw_coord()) {
              sync_entry_to_core(p->core(), entry);
              if (impl_->inst_server) {
                impl_->inst_server->PublishCurrentState();
              }
            }
          };
      cs_opts.profile_applied_callback =
          [this, raw_coord](const std::string& dep_profile,
                            const std::string& active_rec,
                            const std::string& author) {
            if (auto* p = raw_coord()) {
              std::string perr;
              (void)p->core().SetDeploymentProfile(dep_profile, active_rec, author, perr);
              if (impl_->inst_server) {
                impl_->inst_server->PublishCurrentState();
              }
            }
          };
      impl_->config_service = std::make_unique<config_service::StationConfigService>(std::move(cs_opts));
      if (coord_opts.deployment_profile.empty()) {
        muon::v1::GetStationConfigRequest gcreq;
        muon::v1::StationConfigSnapshot gcsnap;
        impl_->config_service->GetStationConfig(gcreq, gcsnap);
        if (gcsnap.has_active_deployment_profile() && !gcsnap.active_deployment_profile().empty()) {
          coord_opts.deployment_profile = gcsnap.active_deployment_profile();
        }
        if (coord_opts.active_recipe.empty() && gcsnap.has_active_recipe()) {
          coord_opts.active_recipe = gcsnap.active_recipe();
        }
      }
      muon::backbone::ControlServer* cfg_ep =
          (c.config_rpc_endpoint.empty() || c.config_rpc_endpoint == "shared" ||
           c.config_rpc_endpoint == impl_->rpc_ep)
              ? impl_->rpc_endpoint_ptr
              : &impl_->node_host->add_endpoint("config", c.config_rpc_endpoint);
      config_service::RegisterConfigServiceRpcHandlers(*cfg_ep, *impl_->config_service);
      if (impl_->sync2_endpoint_ptr != nullptr && impl_->sync2_endpoint_ptr != cfg_ep) {
        config_service::RegisterConfigServiceRpcHandlers(*impl_->sync2_endpoint_ptr,
                                                         *impl_->config_service);
      }
    }

    if (c.role == StationRole::kFull) {
      impl_->rpc_endpoint_ptr->set_fallback_handler(
          [this](const muon::backbone::ControlContext& rctx,
                 const std::string& req_bytes) -> muon::backbone::RawControlResponse {
            muon::backbone::ControlClient* proxy = nullptr;
            {
              std::lock_guard<std::mutex> dlk(impl_->domain_proxy_mu);
              proxy = impl_->domain_proxy_client.get();
            }
            if (proxy == nullptr) {
              return {muon::backbone::ControlStatus::Error(503, "UNAVAILABLE",
                                                 "Station domain proxy not ready"),
                      {}};
            }
            std::string bg_deny;
            const bool is_bg = (rctx.auth_source == "local_break_glass");
            if (is_bg && !muon::backbone::IsAuthorizedLocalBreakGlassPeer(rctx, &bg_deny)) {
              return {muon::backbone::ControlStatus::Error(
                          403, "BREAK_GLASS_LOCAL_ONLY",
                          !bg_deny.empty()
                              ? bg_deny
                              : "BREAK_GLASS requires an authorized local ipc:// peer"),
                      {}};
            }
            if (rctx.method == "ManageLease") {
              muon::v1::ManageLeaseRequest lreq;
              if (lreq.ParseFromArray(req_bytes.data(), static_cast<int>(req_bytes.size())) &&
                  lreq.action() == muon::v1::LEASE_ACTION_FORCE_RECLAIM &&
                  !muon::backbone::IsAuthorizedLocalBreakGlassPeer(rctx, &bg_deny)) {
                return {muon::backbone::ControlStatus::Error(
                            403,
                            is_bg ? "BREAK_GLASS_LOCAL_ONLY" : "FORCE_RECLAIM_FORBIDDEN",
                            !bg_deny.empty()
                                ? bg_deny
                                : "FORCE_RECLAIM is restricted to authorized local SO_PEERCRED break-glass"),
                        {}};
              }
            }
            muon::backbone::ControlCallOptions opts{};
            opts.timeout = std::chrono::milliseconds(3000);
            opts.request_id = rctx.request_id;
            opts.lease_token = rctx.lease_token;
            opts.caller = rctx.caller;
            opts.principal = rctx.principal;
            opts.role = rctx.role;
            opts.auth_source = rctx.auth_source;
            opts.peer_uid = rctx.peer_uid;
            opts.peer_gid = rctx.peer_gid;
            // External fallback must never impersonate internal InstrumentCore service headers.
            auto is_internal_claim = [](std::string_view v) noexcept {
              return v == "service" || v == "ROLE_KIND_SERVICE" ||
                     v == "muon_instrument_core" || v == "muon-stationd" ||
                     v == "muon_stationd" || v == "instrument_core" || v == "coordinator";
            };
            if (!is_bg) {
              if (is_internal_claim(opts.role)) opts.role.clear();
              if (is_internal_claim(opts.caller)) opts.caller.clear();
              if (is_internal_claim(opts.principal)) opts.principal.clear();
            }
            return proxy->call_raw(rctx.service, rctx.method, req_bytes, opts);
          });
    }

    // 5. Bind ALL Backbone sockets BEFORE any StateSubscriber or ControlClient connects (ZMQ inproc:// rule!).
    impl_->accepting_rpcs.store(true, std::memory_order_release);
    impl_->state_pub->start();
    impl_->node_host->start_all();

    if (c.role == StationRole::kFull) {
      std::lock_guard<std::mutex> dlk(impl_->domain_proxy_mu);
      impl_->domain_proxy_client = std::make_shared<muon::backbone::ControlClient>(
          *impl_->bb_ctx, impl_->internal_domains_rpc_ep);
      const std::vector<std::string> enabled_doms = coord_opts.topology.EnabledSlowControlDomains();
      const bool hw_mode =
          impl_->has_device_map &&
          (c.mode == StationMode::kGen1 || c.sim_modbus_bus || !c.sim_modbus_buses.empty()) &&
          !impl_->trace_cursor;
      impl_->BuildBusWorkerPlan(enabled_doms, hw_mode);
    }

    if (impl_->telem_historian) {
      if (!impl_->telem_historian->Start(error_out)) {
        Stop();
        return false;
      }
    }

    // 6. Attach shared overview cache + embedded TelemHistorian subscriber(s).
    std::set<std::string> attached_state_eps;
    auto attach_sub = [&](const std::string& ep, std::initializer_list<const char*> prefixes) {
      if (ep.empty() || ep == "none" || !attached_state_eps.insert(ep).second) {
        return;
      }
      auto sub = std::make_unique<muon::backbone::StateSubscriber>(*impl_->bb_ctx, ep);
      if (impl_->telem_historian) {
        sub->subscribe("state/");
        sub->subscribe("event/");
      } else {
        for (const char* pfx : prefixes) {
          sub->subscribe(pfx);
        }
      }
      sub->set_handler([this](std::string_view topic, std::string_view payload) {
        impl_->OnSubscribedBusMessage(topic, payload);
      });
      sub->start();
      impl_->overview_subs.push_back(std::move(sub));
    };

    if (c.role == StationRole::kFull) {
      attach_sub(impl_->state_ep, {"state/domain/", "state/regime/"});
    } else {
      std::set<std::string> ext_eps;
      const std::vector<const DomainEndpointSlot*> eps = {
          &coord_opts.topology.lv,
          &coord_opts.topology.hv,
          &coord_opts.topology.gas,
          &coord_opts.topology.env_internal,
          &coord_opts.topology.env_external,
          &coord_opts.topology.vibration_internal,
          &coord_opts.topology.vibration_external,
          &coord_opts.topology.pose,
          &coord_opts.topology.regimed,
      };
      for (const auto* epcfg : eps) {
        if (epcfg->presence != DomainPresence::kDisabled &&
            !epcfg->state_endpoint.empty() && epcfg->state_endpoint != "none") {
          ext_eps.insert(epcfg->state_endpoint);
        }
      }
      for (const auto& [_, eslot] : coord_opts.topology.extra_domains) {
        if (eslot.presence != DomainPresence::kDisabled && !eslot.state_endpoint.empty() &&
            eslot.state_endpoint != "none") {
          ext_eps.insert(eslot.state_endpoint);
        }
      }
      for (const auto& state_ep : ext_eps) {
        attach_sub(state_ep, {"state/domain/", "state/regime/"});
      }
      if (impl_->telem_historian) {
        attach_sub(impl_->state_ep, {"state/", "event/"});
      }
    }

    attach_sub(c.daq_state_endpoint, {"state/daq/"});
    attach_sub(c.pipe_state_endpoint, {"state/pipeline/metrics"});

    if (c.role == StationRole::kFull) {
      // Populate initial LVC domain/regime states immediately.
      impl_->TickDomains(0.05);
    }

    // 7. Wire StationCoreHost clients pointing at internal_domains_rpc_ep (kFull) or external endpoints (kCoordinator).
    if (c.role == StationRole::kFull) {
      coord_opts.topology.lv.rpc_endpoint = impl_->internal_domains_rpc_ep;
      coord_opts.topology.hv.rpc_endpoint = impl_->internal_domains_rpc_ep;
      coord_opts.topology.gas.rpc_endpoint = impl_->internal_domains_rpc_ep;
      coord_opts.topology.env_internal.rpc_endpoint = impl_->internal_domains_rpc_ep;
      coord_opts.topology.env_external.rpc_endpoint = impl_->internal_domains_rpc_ep;
      coord_opts.topology.vibration_internal.rpc_endpoint = impl_->internal_domains_rpc_ep;
      coord_opts.topology.vibration_external.rpc_endpoint = impl_->internal_domains_rpc_ep;
      coord_opts.topology.pose.rpc_endpoint = impl_->internal_domains_rpc_ep;
      coord_opts.topology.regimed.rpc_endpoint = impl_->internal_domains_rpc_ep;
      for (auto& [_, eslot] : coord_opts.topology.extra_domains) {
        eslot.rpc_endpoint = impl_->internal_domains_rpc_ep;
      }
    }

    const int rto = static_cast<int>(coord_opts.topology.safety.domain_read_timeout_ms);
    std::shared_ptr<muon::backbone::ControlClient> shared_internal_cli;
    if (c.role == StationRole::kFull) {
      std::lock_guard<std::mutex> dlk(impl_->domain_proxy_mu);
      shared_internal_cli = impl_->domain_proxy_client;
    }
    auto shared_for = [&](const std::string& ep) -> std::shared_ptr<muon::backbone::ControlClient> {
      return (shared_internal_cli && ep == impl_->internal_domains_rpc_ep) ? shared_internal_cli
                                                                           : nullptr;
    };
    StationDomainClients dom_clients{};
    if (coord_opts.topology.regimed.presence != DomainPresence::kDisabled &&
        !coord_opts.topology.regimed.effective_rpc_endpoint().empty()) {
      const auto& ep = coord_opts.topology.regimed.effective_rpc_endpoint();
      dom_clients.context =
          MakeBackboneContextServiceClient(*impl_->bb_ctx, ep, rto, {}, shared_for(ep));
    }
    if (coord_opts.topology.lv.presence != DomainPresence::kDisabled &&
        !coord_opts.topology.lv.effective_rpc_endpoint().empty()) {
      const auto& ep = coord_opts.topology.lv.effective_rpc_endpoint();
      dom_clients.lv =
          MakeBackboneLvDomainClient(*impl_->bb_ctx, ep, rto, "lv", {}, shared_for(ep));
    }
    if (coord_opts.topology.hv.presence != DomainPresence::kDisabled &&
        !coord_opts.topology.hv.effective_rpc_endpoint().empty()) {
      const auto& ep = coord_opts.topology.hv.effective_rpc_endpoint();
      dom_clients.hv =
          MakeBackboneHvDomainClient(*impl_->bb_ctx, ep, rto, "hv", {}, shared_for(ep));
    }
    if (coord_opts.topology.gas.presence != DomainPresence::kDisabled &&
        !coord_opts.topology.gas.effective_rpc_endpoint().empty()) {
      const auto& ep = coord_opts.topology.gas.effective_rpc_endpoint();
      dom_clients.gas =
          MakeBackboneGasDomainClient(*impl_->bb_ctx, ep, rto, "gas", {}, shared_for(ep));
    }
    if (coord_opts.topology.env_internal.presence != DomainPresence::kDisabled &&
        !coord_opts.topology.env_internal.effective_rpc_endpoint().empty()) {
      const auto& ep = coord_opts.topology.env_internal.effective_rpc_endpoint();
      dom_clients.env_internal = MakeBackboneEnvDomainClient(
          *impl_->bb_ctx, ep, rto, "env/internal", {}, shared_for(ep));
    }
    if (coord_opts.topology.env_external.presence != DomainPresence::kDisabled &&
        !coord_opts.topology.env_external.effective_rpc_endpoint().empty()) {
      const auto& ep = coord_opts.topology.env_external.effective_rpc_endpoint();
      dom_clients.env_external = MakeBackboneEnvDomainClient(
          *impl_->bb_ctx, ep, rto, "env/external", {}, shared_for(ep));
    }
    if (coord_opts.topology.vibration_internal.presence != DomainPresence::kDisabled &&
        !coord_opts.topology.vibration_internal.effective_rpc_endpoint().empty()) {
      const auto& ep = coord_opts.topology.vibration_internal.effective_rpc_endpoint();
      dom_clients.vibration_internal = MakeBackboneVibrationDomainClient(
          *impl_->bb_ctx, ep, rto, "vibration/internal", {}, shared_for(ep));
    }
    if (coord_opts.topology.vibration_external.presence != DomainPresence::kDisabled &&
        !coord_opts.topology.vibration_external.effective_rpc_endpoint().empty()) {
      const auto& ep = coord_opts.topology.vibration_external.effective_rpc_endpoint();
      dom_clients.vibration_external = MakeBackboneVibrationDomainClient(
          *impl_->bb_ctx, ep, rto, "vibration/external", {}, shared_for(ep));
    }
    if (coord_opts.topology.pose.presence != DomainPresence::kDisabled &&
        !coord_opts.topology.pose.effective_rpc_endpoint().empty()) {
      const auto& ep = coord_opts.topology.pose.effective_rpc_endpoint();
      dom_clients.pose =
          MakeBackbonePoseDomainClient(*impl_->bb_ctx, ep, rto, "pose", {}, shared_for(ep));
    }
    for (const auto& [edom, eslot] : coord_opts.topology.extra_domains) {
      if (eslot.presence == DomainPresence::kDisabled ||
          eslot.effective_rpc_endpoint().empty()) {
        continue;
      }
      const std::string& ep = eslot.effective_rpc_endpoint();
      switch (domains::ClassifyDomainKind(edom)) {
        case domains::DomainKind::kLv:
          dom_clients.extra_lv[edom] =
              MakeBackboneLvDomainClient(*impl_->bb_ctx, ep, rto, edom, {}, shared_for(ep));
          break;
        case domains::DomainKind::kHv:
          dom_clients.extra_hv[edom] =
              MakeBackboneHvDomainClient(*impl_->bb_ctx, ep, rto, edom, {}, shared_for(ep));
          break;
        case domains::DomainKind::kGas:
          dom_clients.extra_gas[edom] =
              MakeBackboneGasDomainClient(*impl_->bb_ctx, ep, rto, edom, {}, shared_for(ep));
          break;
        case domains::DomainKind::kEnv:
          dom_clients.extra_env[edom] =
              MakeBackboneEnvDomainClient(*impl_->bb_ctx, ep, rto, edom, {}, shared_for(ep));
          break;
        case domains::DomainKind::kVibration:
          dom_clients.extra_vibration[edom] = MakeBackboneVibrationDomainClient(
              *impl_->bb_ctx, ep, rto, edom, {}, shared_for(ep));
          break;
        case domains::DomainKind::kPose:
          dom_clients.extra_pose[edom] =
              MakeBackbonePoseDomainClient(*impl_->bb_ctx, ep, rto, edom, {}, shared_for(ep));
          break;
        case domains::DomainKind::kUnknown:
          break;
      }
    }

    std::unique_ptr<IDaqServiceClient> daq_client;
    if (c.daq_client_factory) {
      daq_client = c.daq_client_factory();
    } else if (coord_opts.topology.daq.presence != DomainPresence::kDisabled &&
               !coord_opts.topology.daq.effective_rpc_endpoint().empty()) {
      daq_client = MakeBackboneDaqServiceClient(
          *impl_->bb_ctx, coord_opts.topology.daq.effective_rpc_endpoint(), 5000,
          coord_opts.topology.daq.state_endpoint);
    }

    std::unique_ptr<IDqmServiceClient> dqm_client;
    if (c.dqm_client_factory) {
      dqm_client = c.dqm_client_factory();
    } else if (coord_opts.topology.dqm.presence != DomainPresence::kDisabled &&
               !coord_opts.topology.dqm.effective_rpc_endpoint().empty()) {
      dqm_client = MakeBackboneDqmServiceClient(
          *impl_->bb_ctx, coord_opts.topology.dqm.effective_rpc_endpoint(), rto,
          coord_opts.topology.dqm.state_endpoint);
    }

    std::unique_ptr<ICalibrationRunner> calib_runner =
        c.calib_runner_factory ? c.calib_runner_factory()
                               : MakeSubprocessCalibrationRunner(c.calib_bin);

    if (c.role == StationRole::kFull && impl_->hw_bus_isolation_active) {
      // Tick RegimeEngine + overview publication on StationCoreHost's non-blocking poll pool
      // (zero physical Modbus bus coupling, zero extra OS threads).
      coord_opts.post_poll_tick_hook = [this]() {
        if (impl_->stopping.load(std::memory_order_acquire)) return;
        impl_->FeedRegimeFromStationState(0ULL, std::nullopt, {});
        if (impl_->inst_server && impl_->coord_ptr.load(std::memory_order_acquire) != nullptr) {
          impl_->inst_server->PublishCurrentState();
        }
      };
    }

    impl_->core_host = std::make_unique<StationCoreHost>(
        coord_opts, camp_cfg, std::move(daq_client), std::move(dqm_client),
        std::move(calib_runner), nullptr, std::move(dom_clients));
    if (impl_->config_service) {
      std::string sync_err;
      for (const auto& entry : impl_->config_service->ListApprovedProfiles()) {
        if (entry.kind() == "recipe") {
          muon::instrument_core::RecipeDefinition parsed{};
          muon::v1::ValidateRecipeResponse vrep;
          if (muon::instrument_core::ValidateRecipeToml(
                  entry.content_toml(), muon::v1::PRODUCT_PROFILE_UNSPECIFIED, &parsed, vrep)) {
            if (parsed.recipe_id.empty()) parsed.recipe_id = entry.profile_id();
            (void)impl_->core_host->core().RegisterOrUpdateRecipe(parsed, sync_err);
          }
        } else if (entry.kind() == "deployment_profile") {
          muon::instrument_core::DeploymentProfileDefinition dp{};
          std::vector<muon::component::Diagnostic> diags;
          if (muon::instrument_core::ValidateDeploymentProfileToml(entry.content_toml(), dp,
                                                                   diags)) {
            if (dp.profile_id.empty()) dp.profile_id = entry.profile_id();
            (void)impl_->core_host->core().RegisterOrUpdateDeploymentProfile(dp, sync_err);
          }
        }
      }
      if (!coord_opts.deployment_profile.empty() || !coord_opts.active_recipe.empty()) {
        (void)impl_->core_host->core().SetDeploymentProfile(
            coord_opts.deployment_profile.empty() ? "field_tbm" : coord_opts.deployment_profile,
            coord_opts.active_recipe, "station_host_init", sync_err);
      }
    }
    impl_->core_host->RefreshConditionsSummary();
    impl_->coord_ptr.store(impl_->core_host.get(), std::memory_order_release);
    {
      std::lock_guard<std::mutex> lk(impl_->coord_ready_mu);
      impl_->coord_ready = true;
    }
    impl_->coord_ready_cv.notify_all();
    impl_->core_host->AttachServer(impl_->inst_server.get());
    impl_->inst_server->AttachCore(&impl_->core_host->core());

    if (c.role == StationRole::kFull) {
      for (auto& w : impl_->bus_workers) {
        w->io_ctx = std::make_unique<asio::io_context>();
        w->work_guard =
            std::make_unique<asio::executor_work_guard<asio::io_context::executor_type>>(
                asio::make_work_guard(*w->io_ctx));
        w->tick_timer = std::make_unique<asio::steady_timer>(*w->io_ctx);
        impl_->ScheduleBusWorkerTick(w.get());
        Impl::BusWorker* wptr = w.get();
        w->worker_thread = std::thread([wptr]() { wptr->io_ctx->run(); });
      }
    }
    impl_->inst_server->PublishCurrentState();
    impl_->running.store(true, std::memory_order_release);

    if (c.auto_start) {
      (void)impl_->core_host->RequestStartCampaign();
    }
    return true;
  } catch (const std::exception& ex) {
    error_out = ex.what();
    {
      std::lock_guard<std::mutex> lk(impl_->coord_ready_mu);
      impl_->coord_ready = true;
    }
    impl_->coord_ready_cv.notify_all();
    Stop();
    return false;
  }
}

void StationHost::Stop() {
  impl_->stopping.store(true, std::memory_order_release);
  impl_->running.store(false, std::memory_order_release);
  {
    std::lock_guard<std::mutex> lk(impl_->coord_ready_mu);
    impl_->coord_ready = true;
  }
  impl_->coord_ready_cv.notify_all();

  // 1. Stop periodic per-bus worker threads FIRST so no new Modbus ticks begin.
  for (auto& w : impl_->bus_workers) {
    if (w && w->io_ctx) {
      Impl::BusWorker* wptr = w.get();
      asio::post(*w->io_ctx, [wptr]() {
        if (wptr->tick_timer) {
          try {
            wptr->tick_timer->cancel();
          } catch (...) {
          }
        }
      });
    }
    if (w && w->work_guard) {
      w->work_guard->reset();
    }
    if (w && w->io_ctx) {
      w->io_ctx->stop();
    }
  }
  for (auto& w : impl_->bus_workers) {
    if (w && w->worker_thread.joinable()) {
      w->worker_thread.join();
    }
    if (w) {
      w->tick_timer.reset();
      w->work_guard.reset();
      w->io_ctx.reset();
    }
  }
  impl_->bus_workers.clear();

  // 2. Drain outer station & sync2 RPC endpoints BEFORE nulling coord_ptr / shutting down Coordinator,
  // while keeping internal `domains_rpc_endpoint_ptr` alive so Coordinator/Core lease release succeeds!
  if (impl_->rpc_endpoint_ptr) {
    impl_->rpc_endpoint_ptr->set_fallback_handler(nullptr);
    impl_->rpc_endpoint_ptr->stop();
  }
  if (impl_->sync2_endpoint_ptr) {
    impl_->sync2_endpoint_ptr->stop();
  }
  if (impl_->inst_server) {
    impl_->inst_server->AttachCore(nullptr);
  }
  impl_->coord_ptr.store(nullptr, std::memory_order_release);

  // 3. Shut down StationCoreHost + InstrumentCore while internal domains RPC remains live.
  if (impl_->core_host) {
    impl_->core_host->Shutdown();
    impl_->core_host.reset();
  }

  for (auto& sub : impl_->overview_subs) {
    if (sub) sub->stop();
  }
  impl_->overview_subs.clear();

  // Stop shared ControlNodeHost BEFORE destroying services/handlers registered on its endpoints!
  if (impl_->node_host) {
    impl_->node_host->stop_all();
    impl_->node_host.reset();
  }
  impl_->rpc_endpoint_ptr = nullptr;
  impl_->sync2_endpoint_ptr = nullptr;
  impl_->domains_rpc_endpoint_ptr = nullptr;

  if (impl_->telem_historian) {
    impl_->telem_historian->Stop();
  }

  if (impl_->inst_server) {
    impl_->inst_server->Stop();
    impl_->inst_server.reset();
  }
  {
    std::lock_guard<std::mutex> rclk(impl_->replay_rpc_client_mu);
    if (impl_->replay_daq_rpc_client) {
      impl_->replay_daq_rpc_client->stop();
      impl_->replay_daq_rpc_client.reset();
    }
  }
  {
    std::lock_guard<std::mutex> dlk(impl_->domain_proxy_mu);
    if (impl_->domain_proxy_client) {
      impl_->domain_proxy_client->stop();
      impl_->domain_proxy_client.reset();
    }
  }
  if (impl_->regime_server) {
    impl_->regime_server->Stop();
    impl_->regime_server.reset();
  }
  for (auto& kv : impl_->domain_servers) {
    if (kv.second) kv.second->Stop();
  }
  impl_->domain_servers.clear();

  if (impl_->state_pub) {
    impl_->state_pub->stop();
    impl_->state_pub.reset();
  }
  impl_->regime_engine.reset();
  impl_->regime_store.Close();
  if (impl_->bb_ctx) {
    impl_->bb_ctx->shutdown();
    impl_->bb_ctx.reset();
  }
  impl_->config_service.reset();
  impl_->telem_historian.reset();
}

void StationHost::TickDomainsOnce(double dt_s) { impl_->TickDomains(dt_s); }

muon::backbone::BackboneContext* StationHost::backbone_context() noexcept { return impl_->bb_ctx.get(); }

int StationHost::backbone_io_threads() const noexcept {
  return impl_->bb_ctx ? impl_->bb_ctx->io_threads() : -1;
}

const std::string& StationHost::rpc_endpoint() const noexcept { return impl_->rpc_ep; }

const std::string& StationHost::sync2_rpc_endpoint() const noexcept { return impl_->sync2_rpc_ep; }

const std::string& StationHost::state_endpoint() const noexcept { return impl_->state_ep; }

StationCoreHost* StationHost::core_host() noexcept { return impl_->core_host.get(); }

muon::instrument_core::InstrumentCore* StationHost::instrument_core() noexcept {
  return impl_->core_host ? &impl_->core_host->core() : nullptr;
}

domains::IDomainServer* StationHost::domain_server(std::string_view domain) const {
  const auto it = impl_->domain_servers.find(std::string(domain));
  return (it != impl_->domain_servers.end()) ? it->second.get() : nullptr;
}

std::vector<std::string> StationHost::bus_worker_ids() const {
  std::vector<std::string> out;
  out.reserve(impl_->bus_workers.size());
  for (const auto& w : impl_->bus_workers) {
    if (w) out.push_back(w->group_id);
  }
  return out;
}

regime::RegimeEngine* StationHost::regime_engine() noexcept {
  return impl_->regime_engine.get();
}

telem_historian::TelemHistorian* StationHost::telem_historian() noexcept {
  return impl_->telem_historian.get();
}

config_service::StationConfigService* StationHost::config_service() noexcept {
  return impl_->config_service.get();
}

}  // namespace muon::instrument
