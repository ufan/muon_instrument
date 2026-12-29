#include "muon/instrument/instrument_server.hh"

#include <atomic>
#include <cctype>
#include <chrono>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

#include "muon/backbone/backbone.hh"
#include "muon/instrument/overview_helpers.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/instrument.pb.h"

namespace muon::instrument {

namespace {

using Json = nlohmann::json;

#ifndef MUON_INSTRUMENT_GIT_SHA
#define MUON_INSTRUMENT_GIT_SHA "unknown"
#endif

bool IsInprocEndpoint(std::string_view ep) noexcept {
  return ep.rfind("inproc://", 0U) == 0U;
}

std::string ResolveRpcCallerRole(const muon::backbone::ControlContext& rctx,
                                 std::string_view server_endpoint) {
  if (!rctx.role.empty()) {
    return rctx.role;
  }
  if (rctx.auth_source.rfind("gateway", 0U) == 0U) {
    return "monitor_ro";
  }
  if (IsInprocEndpoint(server_endpoint) || muon::backbone::IsLocalKernelPeer(rctx)) {
    return "engineer";
  }
  return "monitor_ro";
}

bool BuildConditionsRpcAuth(const muon::backbone::ControlContext& rctx,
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
    const bool local_ok =
        (rctx.auth_source == "local_break_glass") &&
        (IsInprocEndpoint(server_endpoint) ? muon::backbone::IsLocalKernelPeer(rctx)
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
  auth_out.caller_role = ResolveRpcCallerRole(rctx, server_endpoint);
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

std::uint64_t NowUtcNs() noexcept {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
}

std::uint64_t NowMonoNs() noexcept {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

muon::v1::Health ToProtoHealth(std::string_view h) noexcept {
  if (h == "fault") return muon::v1::HEALTH_FAULT;
  if (h == "degraded") return muon::v1::HEALTH_DEGRADED;
  if (h == "ok") return muon::v1::HEALTH_OK;
  return muon::v1::HEALTH_UNSPECIFIED;
}

muon::backbone::ControlStatus MakeRpcError(int status,
                                  const std::string& code,
                                  const std::string& detail,
                                  const std::string& req_id = {}) {
  muon::backbone::ControlStatus st = muon::backbone::ControlStatus::Error(status, code, detail, code);
  st.request_id = req_id;
  return st;
}

void FillDomainSummary(muon::v1::StationOverview& ov,
                       const std::string& domain,
                       bool configured,
                       bool online,
                       const std::string& detail,
                       const std::string& state = {}) {
  if (!configured) return;
  UpsertDomainSummary(ov, domain, domain,
                      online ? muon::v1::HEALTH_OK : muon::v1::HEALTH_DEGRADED,
                      !state.empty() ? state : (online ? "online" : "stale"), detail, NowUtcNs());
}

muon::v1::SafetyState ToProtoSafetyState(const InstrumentStatusSnapshot& s) noexcept {
  switch (s.safety) {
    case SafetySupervisorState::kNormal:
      return s.maintenance_bypass_active ? muon::v1::SAFETY_STATE_BYPASSED
                                         : muon::v1::SAFETY_STATE_NORMAL;
    case SafetySupervisorState::kDegraded:
      return muon::v1::SAFETY_STATE_DEGRADED;
    case SafetySupervisorState::kInterlocked:
      return muon::v1::SAFETY_STATE_INTERLOCKED;
    case SafetySupervisorState::kSafeShutdown:
      return muon::v1::SAFETY_STATE_SAFE_SHUTDOWN;
  }
  return muon::v1::SAFETY_STATE_UNSPECIFIED;
}

muon::v1::LifecycleState ToProtoLifecycleState(CampaignLifecycleState lc) noexcept {
  switch (lc) {
    case CampaignLifecycleState::kIdle:
      return muon::v1::LIFECYCLE_STATE_IDLE;
    case CampaignLifecycleState::kBootstrap:
      return muon::v1::LIFECYCLE_STATE_PREPARING;
    case CampaignLifecycleState::kCalibrating:
      return muon::v1::LIFECYCLE_STATE_CALIBRATING;
    case CampaignLifecycleState::kCanaryVerify:
      return muon::v1::LIFECYCLE_STATE_VERIFYING;
    case CampaignLifecycleState::kRollbackPending:
      return muon::v1::LIFECYCLE_STATE_ROLLING_BACK;
    case CampaignLifecycleState::kRunningPhysics:
      return muon::v1::LIFECYCLE_STATE_ACQUIRING;
    case CampaignLifecycleState::kManualHold:
    case CampaignLifecycleState::kPausedExcavating:
    case CampaignLifecycleState::kPausedMoving:
    case CampaignLifecycleState::kEmiBackoff:
      return muon::v1::LIFECYCLE_STATE_PAUSED;
    case CampaignLifecycleState::kSafeFault:
      return muon::v1::LIFECYCLE_STATE_FAULT;
  }
  return muon::v1::LIFECYCLE_STATE_UNSPECIFIED;
}

muon::v1::InstrumentStatus SnapshotToInstrumentStatusProto(const InstrumentStatusSnapshot& s) {
  muon::v1::InstrumentStatus out;
  auto* id = out.mutable_identity();
  id->set_domain("instrument");
  id->set_instance_id(s.instance_id);
  id->set_target_id(s.machine_id);
  id->set_git_sha(MUON_INSTRUMENT_GIT_SHA);
  id->set_contract_version(2U);

  out.set_health(ToProtoHealth(s.health));
  auto* ts = out.mutable_observed_at();
  ts->set_utc_ns(NowUtcNs());
  ts->set_mono_ns(NowMonoNs());
  ts->set_sync_state(muon::v1::SYNC_STATE_NTP);

  out.set_safety(ToProtoSafetyState(s));
  out.set_lifecycle(ToProtoLifecycleState(s.lifecycle));

  auto* auth = out.mutable_authority();
  auth->set_kind((s.mode == "manual" || s.lifecycle == CampaignLifecycleState::kManualHold)
                     ? muon::v1::AUTHORITY_KIND_OPERATOR
                     : muon::v1::AUTHORITY_KIND_AUTONOMOUS);
  auth->set_principal(
      (s.mode == "manual" || s.lifecycle == CampaignLifecycleState::kManualHold)
          ? std::string{"manual"}
          : std::string{"autonomous"});
  auth->set_auto_revert_enabled(s.manual_auto_revert_armed);
  auth->set_remaining_ttl_seconds(
      s.manual_auto_revert_remaining_s > 0.0
          ? static_cast<std::uint32_t>(s.manual_auto_revert_remaining_s)
          : 0U);

  auto* ctx = out.mutable_context();
  ctx->set_regime_label(
      !s.regime_label.empty()
          ? s.regime_label
          : (std::string(ToString(s.noise_level)) + ":" +
             std::string(ToString(s.motion_state))));

  if (s.lifecycle == CampaignLifecycleState::kManualHold) {
    out.add_pause_reasons(muon::v1::PAUSE_REASON_OPERATOR);
  } else if (s.lifecycle == CampaignLifecycleState::kPausedExcavating) {
    out.add_pause_reasons(muon::v1::PAUSE_REASON_MICROPHONICS);
  } else if (s.lifecycle == CampaignLifecycleState::kPausedMoving) {
    out.add_pause_reasons(muon::v1::PAUSE_REASON_MOTION);
  } else if (s.lifecycle == CampaignLifecycleState::kEmiBackoff) {
    out.add_pause_reasons(muon::v1::PAUSE_REASON_EMI_RUNAWAY);
  }

  auto* flt = out.mutable_fault();
  const bool fault_latched = (s.lifecycle == CampaignLifecycleState::kSafeFault);
  flt->set_latched(fault_latched);
  flt->set_cause(fault_latched ? muon::v1::FAULT_CAUSE_SAFETY_INTERLOCK
                               : muon::v1::FAULT_CAUSE_NONE);
  if (!s.safety_reason.empty()) {
    flt->set_detail(s.safety_reason);
  } else if (!s.last_error.empty()) {
    flt->set_detail(s.last_error);
  }
  flt->set_requires_safety_ack(s.safety == SafetySupervisorState::kInterlocked ||
                               s.safety == SafetySupervisorState::kSafeShutdown);
  flt->set_requires_fault_reset(fault_latched);

  auto* bp = out.mutable_maintenance_bypass();
  bp->set_active(s.maintenance_bypass_active);
  bp->set_reason(s.maintenance_bypass_reason);
  bp->set_issued_by(s.maintenance_bypass_operator_id);
  bp->set_remaining_seconds(s.maintenance_bypass_remaining_s);
  for (const auto& sc : s.maintenance_bypass_scope) {
    bp->add_scopes(sc);
  }

  out.set_campaign_id(s.campaign_id);
  out.set_current_run_id(!s.current_run_id.empty() ? s.current_run_id : s.last_baseline_run_id);
  out.set_threshold_epoch_id(s.threshold_epoch_id);
  out.set_geometry_epoch_id(std::max<std::uint64_t>(1U, s.geometry_epoch_id));
  if (!s.domains.degraded_detail.empty()) {
    out.add_degraded_domains(s.domains.degraded_detail);
  }
  if (!s.safety_reason.empty()) {
    out.add_fault_domains(s.safety_reason);
  }

  {
    auto* cs = out.mutable_conditions_status();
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

  if (s.lifecycle != CampaignLifecycleState::kIdle &&
      s.lifecycle != CampaignLifecycleState::kSafeFault) {
    auto* rec = out.mutable_active_recipe();
    rec->set_recipe_id(s.lifecycle == CampaignLifecycleState::kCalibrating
                           ? "pedestal_calibration"
                           : "continuous_campaign");
    rec->set_current_step_id(std::string(ToString(s.lifecycle)));
    rec->set_current_step_type("legacy_coordinator_phase");
  }
  auto* prof = out.mutable_profile();
  prof->set_profile_id("continuous_campaign");
  prof->set_product(muon::v1::PRODUCT_PROFILE_FIELD);

  const auto catalog = BuildActionCatalogFromDescriptor(&out);
  for (const auto& a : catalog.current_allowed()) {
    *out.add_allowed_actions() = a;
  }
  return out;
}

muon::v1::ScenarioReplayStatus ToScenarioReplayProto(const ScenarioReplaySnapshot& s) {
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

muon::v1::StationOverview BuildDefaultOverview(const InstrumentStatusSnapshot& s) {
  muon::v1::StationOverview ov;
  *ov.mutable_instrument() = SnapshotToInstrumentStatusProto(s);
  FillDomainSummary(ov, "lv", s.domains.lv_online, s.domains.lv_online, "");
  FillDomainSummary(ov, "hv", s.domains.hv_online, s.domains.hv_online,
                    "mean=" + std::to_string(static_cast<int>(s.domains.mean_mesh_voltage_v)) + "V");
  FillDomainSummary(ov, "gas", s.domains.gas_online, s.domains.gas_online,
                    "flow=" + std::to_string(s.domains.gas_flow_in_sccm) + "sccm P=" +
                        std::to_string(s.domains.box_pressure_kpa) + "kPa");
  FillDomainSummary(ov, "env/internal", s.domains.env_internal_online,
                    s.domains.env_internal_online,
                    "T=" + std::to_string(s.domains.box_temp_c) + "C");
  FillDomainSummary(ov, "env/external", s.domains.env_external_online,
                    s.domains.env_external_online,
                    "T=" + std::to_string(s.domains.ambient_temp_c) + "C");
  FillDomainSummary(ov, "vibration/internal", s.domains.vibration_internal_online,
                    s.domains.vibration_internal_online,
                    "vel=" + std::to_string(s.domains.vib_internal_vel_mm_s) + "mm/s");
  FillDomainSummary(ov, "vibration/external", s.domains.vibration_external_online,
                    s.domains.vibration_external_online,
                    "vel=" + std::to_string(s.domains.vib_external_vel_mm_s) + "mm/s");
  FillDomainSummary(ov, "pose", s.domains.pose_online, s.domains.pose_online, "");
  FillDomainSummary(ov, "regime", s.domains.regimed_online, s.domains.regimed_online,
                    s.regime_label);
  return ov;
}

void FillControlReply(const std::string& req_id,
                      const ControlActionResult& r,
                      muon::v1::CommandResponse& rep) {
  rep.set_request_id(req_id);
  rep.set_accepted(r.ok);
  rep.set_state(!r.state_override.empty() ? r.state_override
                                          : std::string(ToString(r.snapshot.lifecycle)));
  rep.set_health(ToProtoHealth(r.snapshot.health));
  rep.set_error_code(r.error_code);
  if (r.code != muon::v1::ERROR_CODE_UNSPECIFIED) {
    rep.set_code(r.code);
  }
  rep.set_message(r.detail);
  if (!r.action_summary_json.empty()) {
    rep.set_action_summary(r.action_summary_json);
    return;
  }
  const Json summary = {
      {"mode", r.snapshot.mode},
      {"safety", ToString(r.snapshot.safety)},
      {"lifecycle", ToString(r.snapshot.lifecycle)},
      {"lease_held", r.snapshot.lease_held},
      {"holder",
       r.snapshot.lease_held
           ? r.snapshot.instance_id
           : (r.snapshot.mode == "manual" ? std::string{"manual"} : std::string{})},
      {"threshold_epoch_id", r.snapshot.threshold_epoch_id},
  };
  rep.set_action_summary(summary.dump());
}

muon::backbone::ControlStatus StatusFromControlAction(const ControlActionResult& r,
                                           const std::string& req_id) {
  if (r.ok) {
    return muon::backbone::ControlStatus::Ok();
  }
  if (r.code != muon::v1::ERROR_CODE_UNSPECIFIED) {
    auto st = muon::backbone::ControlStatus::FromErrorCode(r.code, r.detail);
    if (r.status_code >= 400 && r.status_code < 600) {
      st.status = r.status_code;
    }
    st.request_id = req_id;
    return st;
  }
  const int st = (r.status_code >= 400 && r.status_code < 600) ? r.status_code : 409;
  return MakeRpcError(st, r.error_code.empty() ? "REJECTED" : r.error_code, r.detail, req_id);
}

void FillCommandReplyFromOutcome(const std::string& req_id,
                                 const muon::instrument_core::ControlActionOutcome& o,
                                 muon::v1::CommandResponse& rep) {
  rep.set_request_id(req_id);
  rep.set_accepted(o.ok);
  rep.set_state(muon::instrument_core::ControlStatechart::ToString(o.status.lifecycle()));
  rep.set_health(o.status.health());
  rep.set_error_code(o.error_code);
  rep.set_code(o.code);
  rep.set_message(o.message);
  if (!o.result_json.empty()) {
    rep.set_result_json(o.result_json);
  }
  if (o.has_transition) {
    rep.set_previous_state(
        muon::instrument_core::ControlStatechart::ToString(o.transition.previous_lifecycle()));
  }
  const Json summary = {
      {"authority",
       muon::instrument_core::ControlStatechart::ToString(o.status.authority().kind())},
      {"safety", muon::instrument_core::ControlStatechart::ToString(o.status.safety())},
      {"lifecycle", muon::instrument_core::ControlStatechart::ToString(o.status.lifecycle())},
      {"recipe", o.status.active_recipe().recipe_id()},
  };
  rep.set_action_summary(summary.dump());
}

muon::backbone::ControlStatus RpcStatusFromOutcome(const muon::instrument_core::ControlActionOutcome& o,
                                        const std::string& req_id) {
  if (o.ok) {
    return muon::backbone::ControlStatus::Ok();
  }
  const auto ec = (o.code != muon::v1::ERROR_CODE_UNSPECIFIED)
                      ? o.code
                      : muon::v1::ERROR_CODE_GUARD_REJECTED;
  auto st = muon::backbone::ControlStatus::FromErrorCode(ec, o.message);
  st.status = (o.status_code >= 400 && o.status_code < 600) ? o.status_code : 409;
  if (!o.error_code.empty()) st.error_code = o.error_code;
  st.request_id = req_id;
  return st;
}

void MergeLowGainDegradedFromOverview(const muon::v1::InstrumentStatus& src_ov_inst,
                                      muon::v1::InstrumentStatus& dst) {
  bool added = false;
  for (const auto& d : src_ov_inst.degraded_domains()) {
    if (d.rfind("DEGRADED_LAYER_LOW_GAIN", 0U) == 0U) {
      bool exists = false;
      for (const auto& cur : dst.degraded_domains()) {
        if (cur == d) {
          exists = true;
          break;
        }
      }
      if (!exists) {
        dst.add_degraded_domains(d);
      }
      added = true;
    }
  }
  if (added && dst.health() == muon::v1::HEALTH_OK) {
    dst.set_health(muon::v1::HEALTH_DEGRADED);
  }
}

}  // namespace

class BackboneInstrumentServer final : public IInstrumentServer {
 public:
  BackboneInstrumentServer(InstrumentServerConfig config, InstrumentServerCallbacks callbacks)
      : cfg_(std::move(config)), cb_(std::move(callbacks)), core_(cb_.core) {}

  ~BackboneInstrumentServer() override { Stop(); }

  void AttachCore(muon::instrument_core::InstrumentCore* core) override {
    if (auto* prev = core_.exchange(core, std::memory_order_acq_rel)) {
      if (prev != core) {
        prev->SetJournalObserver(nullptr);
        prev->SetStatusObserver(nullptr);
      }
    }
    if (core != nullptr && running_.load(std::memory_order_acquire)) {
      WireCoreObservers(core);
      PublishCurrentState();
    }
  }

  bool Start(std::string& error_out) override {
    std::lock_guard<std::mutex> lk(life_mu_);
    if (running_.load(std::memory_order_acquire)) {
      return true;
    }
    try {
      if (cfg_.shared_context != nullptr) {
        ctx_ = static_cast<muon::backbone::BackboneContext*>(cfg_.shared_context);
      } else {
        const bool inproc = IsInprocEndpoint(cfg_.rpc_endpoint) &&
                            (cfg_.state_endpoint.empty() || cfg_.state_endpoint == "none" ||
                             IsInprocEndpoint(cfg_.state_endpoint));
        owned_ctx_ = std::make_unique<muon::backbone::BackboneContext>(inproc ? 0 : 1);
        ctx_ = owned_ctx_.get();
      }

      if (cfg_.shared_state_pub != nullptr) {
        state_pub_ = static_cast<muon::backbone::StatePublisher*>(cfg_.shared_state_pub);
      } else if (!cfg_.state_endpoint.empty() && cfg_.state_endpoint != "none") {
        owned_state_pub_ =
            std::make_unique<muon::backbone::StatePublisher>(*ctx_, cfg_.state_endpoint);
        state_pub_ = owned_state_pub_.get();
      }

      muon::backbone::ControlServer* ep =
          static_cast<muon::backbone::ControlServer*>(cfg_.shared_rpc_endpoint);
      if (ep == nullptr) {
        owned_host_ = std::make_unique<muon::backbone::ControlNodeHost>(*ctx_);
        ep = &owned_host_->add_endpoint("station", cfg_.rpc_endpoint);
      }

      RegisterHandlers(*ep);

      if (auto* core = core_.load(std::memory_order_acquire)) {
        WireCoreObservers(core);
      }

      if (owned_state_pub_) {
        owned_state_pub_->start();
      }
      if (owned_host_) {
        owned_host_->start_all();
      }

      running_.store(true, std::memory_order_release);
      PublishCurrentState();
      return true;
    } catch (const std::exception& ex) {
      error_out = ex.what();
      StopLocked();
      return false;
    }
  }

  void Stop() override {
    std::lock_guard<std::mutex> lk(life_mu_);
    StopLocked();
  }

  std::string rpc_endpoint() const override { return cfg_.rpc_endpoint; }
  std::string state_endpoint() const override { return cfg_.state_endpoint; }

  void PublishEvent(const InstrumentCloudEvent& ev) override {
    PublishCurrentState();
    if (!state_pub_ || !running_.load(std::memory_order_acquire)) {
      return;
    }
    Json ce = {
        {"specversion", "1.0"},
        {"id", ev.id},
        {"source", ev.source},
        {"type", ev.type},
        {"severity", ev.severity},
        {"message", ev.message},
    };
    if (!ev.data_json.empty()) {
      auto parsed = Json::parse(ev.data_json, nullptr, false);
      ce["data"] = parsed.is_discarded() ? Json(ev.data_json) : std::move(parsed);
    }
    state_pub_->publish("event/instrument/lifecycle", ce.dump());
  }

  void PublishCurrentState() override {
    if (!state_pub_ || !running_.load(std::memory_order_acquire)) {
      return;
    }
    auto* core = core_.load(std::memory_order_acquire);
    const auto snap = cb_.get_status ? cb_.get_status() : InstrumentStatusSnapshot{};
    auto inst_proto =
        core != nullptr ? core->GetStatus() : SnapshotToInstrumentStatusProto(snap);
    if (core != nullptr && cb_.get_status) {
      const auto csnap = SnapshotToInstrumentStatusProto(snap);
      *inst_proto.mutable_conditions_status() = csnap.conditions_status();
    }
    state_pub_->publish_proto("state/instrument/status", inst_proto);

    if (core != nullptr) {
      const auto caps = core->GetCapabilities();
      state_pub_->publish_proto("state/instrument/capabilities", caps);
    }

    if (cb_.get_scenario_replay_status) {
      state_pub_->publish_proto("state/hil_sim/status",
                                ToScenarioReplayProto(cb_.get_scenario_replay_status()));
    }

    if (cb_.fill_overview_proto_bytes) {
      std::string bytes = cb_.fill_overview_proto_bytes();
      if (!bytes.empty()) {
        muon::v1::StationOverview ov;
        if (core != nullptr && ov.ParseFromString(bytes)) {
          const muon::v1::InstrumentStatus prev_ov_inst = ov.instrument();
          *ov.mutable_instrument() = inst_proto;
          MergeLowGainDegradedFromOverview(prev_ov_inst, *ov.mutable_instrument());
          state_pub_->publish_proto("state/instrument/overview", ov);
        } else {
          state_pub_->publish("state/instrument/overview", bytes);
        }
        return;
      }
    }
    if (core != nullptr) {
      state_pub_->publish_proto("state/instrument/overview", core->GetOverview());
      return;
    }
    const auto ov = BuildDefaultOverview(snap);
    state_pub_->publish_proto("state/instrument/overview", ov);
  }

 private:
  void WireCoreObservers(muon::instrument_core::InstrumentCore* core) {
    if (core == nullptr) return;
    core->SetJournalObserver([this](const muon::v1::JournalEntry& je) {
      if (state_pub_ && running_.load(std::memory_order_acquire)) {
        state_pub_->publish_proto("event/instrument/journal", je);
      }
    });
    core->SetStatusObserver([this](const muon::v1::InstrumentStatus&) {
      if (running_.load(std::memory_order_acquire)) {
        PublishCurrentState();
      }
    });
  }

  void StopLocked() {
    running_.store(false, std::memory_order_release);
    if (auto* core = core_.exchange(nullptr, std::memory_order_acq_rel)) {
      core->SetJournalObserver(nullptr);
      core->SetStatusObserver(nullptr);
    }
    if (owned_host_) {
      owned_host_->stop_all();
      owned_host_.reset();
    }
    if (owned_state_pub_) {
      owned_state_pub_->stop();
      owned_state_pub_.reset();
    }
    if (owned_ctx_) {
      owned_ctx_->shutdown();
      owned_ctx_.reset();
    }
    state_pub_ = nullptr;
    ctx_ = nullptr;
  }

  void RegisterHandlers(muon::backbone::ControlServer& ep) {
    // Canonical v2 InstrumentControlService (exclusive owner of `"instrument"` service key).
    for (const char* isvc :
         {"instrument", "InstrumentControlService", "muon.v1.InstrumentControlService"}) {
      ep.register_handler<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
          isvc, "GetStatus",
          [this](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
                 muon::v1::InstrumentStatus& rep) {
            if (auto* core = core_.load(std::memory_order_acquire)) {
              rep = core->GetStatus();
              if (cb_.get_status) {
                const auto csnap = SnapshotToInstrumentStatusProto(cb_.get_status());
                *rep.mutable_conditions_status() = csnap.conditions_status();
              }
              return muon::backbone::ControlStatus::Ok();
            }
            if (!cb_.get_status) {
              return MakeRpcError(500, "NO_CALLBACK", "get_status missing");
            }
            rep = SnapshotToInstrumentStatusProto(cb_.get_status());
            return muon::backbone::ControlStatus::Ok();
          });

      ep.register_handler<muon::v1::GetStatusRequest, muon::v1::StationOverview>(
          isvc, "GetOverview",
          [this](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
                 muon::v1::StationOverview& rep) {
            auto* core = core_.load(std::memory_order_acquire);
            if (cb_.fill_overview_proto_bytes) {
              const std::string bytes = cb_.fill_overview_proto_bytes();
              if (!bytes.empty() && rep.ParseFromString(bytes)) {
                if (core != nullptr) {
                  const muon::v1::InstrumentStatus prev_ov_inst = rep.instrument();
                  *rep.mutable_instrument() = core->GetStatus();
                  *rep.mutable_instrument()->mutable_conditions_status() =
                      prev_ov_inst.conditions_status();
                  MergeLowGainDegradedFromOverview(prev_ov_inst, *rep.mutable_instrument());
                }
                return muon::backbone::ControlStatus::Ok();
              }
            }
            if (core != nullptr) {
              rep = core->GetOverview();
              return muon::backbone::ControlStatus::Ok();
            }
            if (!cb_.get_status) {
              return MakeRpcError(500, "NO_CALLBACK", "get_status missing");
            }
            rep = BuildDefaultOverview(cb_.get_status());
            return muon::backbone::ControlStatus::Ok();
          });

      ep.register_handler<muon::v1::GetStatusRequest, muon::v1::CapabilityDescriptor>(
          isvc, "GetCapabilities",
          [this](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
                 muon::v1::CapabilityDescriptor& rep) {
            if (auto* core = core_.load(std::memory_order_acquire)) {
              rep = core->GetCapabilities();
              return muon::backbone::ControlStatus::Ok();
            }
            const auto snap = cb_.get_status ? cb_.get_status() : InstrumentStatusSnapshot{};
            rep.set_station_id(snap.instance_id.empty() ? cfg_.instance_id : snap.instance_id);
            rep.set_station_label(rep.station_id());
            rep.set_product(muon::v1::PRODUCT_PROFILE_FIELD);
            rep.add_equipped_services("muon.v1.InstrumentControlService");
            return muon::backbone::ControlStatus::Ok();
          });

      ep.register_handler<muon::v1::ListActionsRequest, muon::v1::ListActionsResponse>(
          isvc, "ListActions",
          [this](const muon::backbone::ControlContext&, const muon::v1::ListActionsRequest&,
                 muon::v1::ListActionsResponse& rep) {
            if (auto* core = core_.load(std::memory_order_acquire)) {
              rep = core->ListActions();
              return muon::backbone::ControlStatus::Ok();
            }
            if (cb_.get_status) {
              const auto inst = SnapshotToInstrumentStatusProto(cb_.get_status());
              rep = BuildActionCatalogFromDescriptor(&inst);
            } else {
              rep = BuildActionCatalogFromDescriptor(nullptr);
            }
            return muon::backbone::ControlStatus::Ok();
          });

      ep.register_handler<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
          isvc, "RequestAuthority",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::RequestAuthorityRequest& req,
                 muon::v1::RequestAuthorityResponse& rep) {
            if (auto* core = core_.load(std::memory_order_acquire)) {
              const bool inproc_ep = IsInprocEndpoint(cfg_.rpc_endpoint);
              const bool local_ipc = inproc_ep || muon::backbone::IsLocalKernelPeer(rctx);
              if (req.kind() == muon::v1::AUTHORITY_KIND_BREAK_GLASS && !inproc_ep &&
                  !muon::backbone::IsAuthorizedLocalBreakGlassPeer(rctx)) {
                return MakeRpcError(
                    403, "BREAK_GLASS_LOCAL_ONLY",
                    "BREAK_GLASS authority requires an authorized local ipc:// peer",
                    rctx.request_id);
              }
              muon::v1::RequestAuthorityRequest eff_req = req;
              if (rctx.auth_source.rfind("gateway", 0U) == 0U && !rctx.principal.empty()) {
                if (!eff_req.principal().empty() && eff_req.principal() != rctx.principal) {
                  return MakeRpcError(
                      403, "PERMISSION_DENIED",
                      "Authority principal '" + eff_req.principal() +
                          "' does not match authenticated gateway principal '" + rctx.principal + "'",
                      rctx.request_id);
                }
                eff_req.set_principal(rctx.principal);
              }
              const std::string role = ResolveRpcCallerRole(rctx, cfg_.rpc_endpoint);
              const auto o = core->RequestAuthority(eff_req, role, local_ipc);
              PublishCurrentState();
              rep.set_granted(o.ok);
              rep.set_code(o.code);
              rep.set_message(o.message);
              rep.set_authority_token(o.authority_token);
              *rep.mutable_authority() = o.status.authority();
              return RpcStatusFromOutcome(o, rctx.request_id);
            }
            if (!cb_.set_mode) {
              return MakeRpcError(500, "NO_CALLBACK", "set_mode missing", rctx.request_id);
            }
            ModeChangeRequest mreq{};
            mreq.mode = (req.kind() == muon::v1::AUTHORITY_KIND_AUTONOMOUS) ? "autonomous" : "manual";
            mreq.reason = !req.reason().empty() ? req.reason()
                                                : ("RequestAuthority by " + req.principal());
            if (req.ttl_seconds() > 0U && mreq.mode == "manual") {
              mreq.has_auto_revert_override = true;
              mreq.auto_revert_seconds = req.ttl_seconds();
            }
            const auto r = cb_.set_mode(mreq);
            PublishCurrentState();
            const auto inst = SnapshotToInstrumentStatusProto(r.snapshot);
            rep.set_granted(r.ok);
            rep.set_code(r.ok ? muon::v1::ERROR_CODE_UNSPECIFIED
                              : muon::v1::ERROR_CODE_GUARD_REJECTED);
            rep.set_message(r.detail);
            *rep.mutable_authority() = inst.authority();
            return StatusFromControlAction(r, rctx.request_id);
          });

      ep.register_handler<muon::v1::ReleaseAuthorityRequest, muon::v1::ReleaseAuthorityResponse>(
          isvc, "ReleaseAuthority",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::ReleaseAuthorityRequest& req,
                 muon::v1::ReleaseAuthorityResponse& rep) {
            if (auto* core = core_.load(std::memory_order_acquire)) {
              const std::string actor = !rctx.principal.empty() ? rctx.principal : rctx.caller;
              const std::string role = ResolveRpcCallerRole(rctx, cfg_.rpc_endpoint);
              const auto o = core->ReleaseAuthority(req, actor, role);
              PublishCurrentState();
              rep.set_released(o.ok);
              rep.set_code(o.code);
              rep.set_message(o.message);
              *rep.mutable_authority() = o.status.authority();
              return RpcStatusFromOutcome(o, rctx.request_id);
            }
            if (!cb_.set_mode) {
              return MakeRpcError(500, "NO_CALLBACK", "set_mode missing", rctx.request_id);
            }
            ModeChangeRequest mreq{};
            mreq.mode = "autonomous";
            mreq.reason = !req.reason().empty() ? req.reason() : "ReleaseAuthority";
            const auto r = cb_.set_mode(mreq);
            PublishCurrentState();
            const auto inst = SnapshotToInstrumentStatusProto(r.snapshot);
            rep.set_released(r.ok);
            rep.set_code(r.ok ? muon::v1::ERROR_CODE_UNSPECIFIED
                              : muon::v1::ERROR_CODE_GUARD_REJECTED);
            rep.set_message(r.detail);
            *rep.mutable_authority() = inst.authority();
            return StatusFromControlAction(r, rctx.request_id);
          });

      ep.register_handler<muon::v1::StartRecipeRequest, muon::v1::CommandResponse>(
          isvc, "StartRecipe",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::StartRecipeRequest& req,
                 muon::v1::CommandResponse& rep) {
            const std::string rid = rctx.request_id;
            if (auto* core = core_.load(std::memory_order_acquire)) {
              const std::string actor = !rctx.principal.empty() ? rctx.principal : rctx.caller;
              muon::v1::StartRecipeRequest sreq = req;
              if (sreq.recipe_id() == "pedestal_calibration") {
                sreq.set_recipe_id("pedestal");
              }
              const std::string role = ResolveRpcCallerRole(rctx, cfg_.rpc_endpoint);
              const auto o = core->StartRecipe(sreq, actor, role);
              PublishCurrentState();
              FillCommandReplyFromOutcome(rid, o, rep);
              return RpcStatusFromOutcome(o, rid);
            }
            const std::string& recipe = req.recipe_id();
            if (recipe.empty() || recipe == "continuous_campaign") {
              if (!cb_.start_campaign) {
                return MakeRpcError(500, "NO_CALLBACK", "start_campaign missing", rid);
              }
              const auto r = cb_.start_campaign();
              PublishCurrentState();
              FillControlReply(rid, r, rep);
              return StatusFromControlAction(r, rid);
            }
            auto st = muon::backbone::ControlStatus::FromErrorCode(
                muon::v1::ERROR_CODE_NOT_FOUND, "Unknown recipe_id '" + recipe + "'");
            st.request_id = rid;
            return st;
          });

      ep.register_handler<muon::v1::StopRecipeRequest, muon::v1::CommandResponse>(
          isvc, "StopRecipe",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::StopRecipeRequest& req,
                 muon::v1::CommandResponse& rep) {
            const std::string rid = rctx.request_id;
            if (auto* core = core_.load(std::memory_order_acquire)) {
              const std::string actor = !rctx.principal.empty() ? rctx.principal : rctx.caller;
              const std::string role = ResolveRpcCallerRole(rctx, cfg_.rpc_endpoint);
              const auto o = core->StopRecipe(req, actor, role);
              PublishCurrentState();
              FillCommandReplyFromOutcome(rid, o, rep);
              return RpcStatusFromOutcome(o, rid);
            }
            if (!cb_.stop_campaign) {
              return MakeRpcError(500, "NO_CALLBACK", "stop_campaign missing", rid);
            }
            const auto r = cb_.stop_campaign();
            PublishCurrentState();
            FillControlReply(rid, r, rep);
            return StatusFromControlAction(r, rid);
          });

      ep.register_handler<muon::v1::PauseRecipeRequest, muon::v1::CommandResponse>(
          isvc, "PauseRecipe",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::PauseRecipeRequest& req,
                 muon::v1::CommandResponse& rep) {
            const std::string rid = rctx.request_id;
            auto* core = core_.load(std::memory_order_acquire);
            if (core == nullptr) {
              return MakeRpcError(500, "NO_CORE", "InstrumentCore not attached", rid);
            }
            const std::string actor = !rctx.principal.empty() ? rctx.principal : rctx.caller;
            const std::string role = ResolveRpcCallerRole(rctx, cfg_.rpc_endpoint);
            const auto o = core->PauseRecipe(req, actor, role);
            PublishCurrentState();
            FillCommandReplyFromOutcome(rid, o, rep);
            return RpcStatusFromOutcome(o, rid);
          });

      ep.register_handler<muon::v1::ResumeRecipeRequest, muon::v1::CommandResponse>(
          isvc, "ResumeRecipe",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::ResumeRecipeRequest& req,
                 muon::v1::CommandResponse& rep) {
            const std::string rid = rctx.request_id;
            auto* core = core_.load(std::memory_order_acquire);
            if (core == nullptr) {
              return MakeRpcError(500, "NO_CORE", "InstrumentCore not attached", rid);
            }
            const std::string actor = !rctx.principal.empty() ? rctx.principal : rctx.caller;
            const std::string role = ResolveRpcCallerRole(rctx, cfg_.rpc_endpoint);
            const auto o = core->ResumeRecipe(req, actor, role);
            PublishCurrentState();
            FillCommandReplyFromOutcome(rid, o, rep);
            return RpcStatusFromOutcome(o, rid);
          });

      ep.register_handler<muon::v1::ListRecipesRequest, muon::v1::ListRecipesResponse>(
          isvc, "ListRecipes",
          [this](const muon::backbone::ControlContext&, const muon::v1::ListRecipesRequest& req,
                 muon::v1::ListRecipesResponse& rep) {
            if (auto* core = core_.load(std::memory_order_acquire)) {
              rep = core->ListRecipes(req);
              return muon::backbone::ControlStatus::Ok();
            }
            auto* camp = rep.add_recipes();
            camp->set_recipe_id("continuous_campaign");
            camp->set_label("Continuous Campaign");
            camp->add_supported_products(muon::v1::PRODUCT_PROFILE_FIELD);
            return muon::backbone::ControlStatus::Ok();
          });

      ep.register_handler<muon::v1::ValidateRecipeRequest, muon::v1::ValidateRecipeResponse>(
          isvc, "ValidateRecipe",
          [this](const muon::backbone::ControlContext&, const muon::v1::ValidateRecipeRequest& req,
                 muon::v1::ValidateRecipeResponse& rep) {
            if (auto* core = core_.load(std::memory_order_acquire)) {
              rep = core->ValidateRecipe(req);
              return muon::backbone::ControlStatus::Ok();
            }
            (void)muon::instrument_core::ValidateRecipeToml(
                req.definition_toml(), req.target_product(), nullptr, rep);
            return muon::backbone::ControlStatus::Ok();
          });

      ep.register_handler<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
          isvc, "SafetyPreempt",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::SafetyCommandRequest& req,
                 muon::v1::CommandResponse& rep) {
            if (auto* core = core_.load(std::memory_order_acquire)) {
              const std::string actor = !rctx.principal.empty() ? rctx.principal : rctx.caller;
              const std::string role = ResolveRpcCallerRole(rctx, cfg_.rpc_endpoint);
              const auto o = core->SafetyPreempt(req, actor, role);
              PublishCurrentState();
              FillCommandReplyFromOutcome(rctx.request_id, o, rep);
              return RpcStatusFromOutcome(o, rctx.request_id);
            }
            const std::string verb =
                (req.verb() == muon::v1::SAFETY_PREEMPTION_ABORT) ? "abort" : "safe_standby";
            if (!cb_.safety_preempt) {
              return MakeRpcError(500, "NO_CALLBACK", "safety_preempt callback missing",
                                  rctx.request_id);
            }
            const auto r = cb_.safety_preempt(verb, req.issued_by(), req.reason());
            PublishCurrentState();
            FillControlReply(rctx.request_id, r, rep);
            return StatusFromControlAction(r, rctx.request_id);
          });

      ep.register_handler<muon::v1::SafetyAckRequest, muon::v1::CommandResponse>(
          isvc, "SafetyAck",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::SafetyAckRequest& req,
                 muon::v1::CommandResponse& rep) {
            if (auto* core = core_.load(std::memory_order_acquire)) {
              const std::string actor = !rctx.principal.empty() ? rctx.principal : rctx.caller;
              const std::string role = ResolveRpcCallerRole(rctx, cfg_.rpc_endpoint);
              const auto o = core->SafetyAck(req, actor, role);
              PublishCurrentState();
              FillCommandReplyFromOutcome(rctx.request_id, o, rep);
              return RpcStatusFromOutcome(o, rctx.request_id);
            }
            if (!cb_.safety_ack) {
              return MakeRpcError(500, "NO_CALLBACK", "safety_ack missing", rctx.request_id);
            }
            muon::instrument::SafetyAckRequest sreq{};
            sreq.reason = req.has_reason() && !req.reason().empty() ? req.reason()
                                                                    : std::string{"operator_ack"};
            const auto r = cb_.safety_ack(sreq);
            PublishCurrentState();
            FillControlReply(rctx.request_id, r, rep);
            return StatusFromControlAction(r, rctx.request_id);
          });

      ep.register_handler<muon::v1::FaultResetRequest, muon::v1::CommandResponse>(
          isvc, "FaultReset",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::FaultResetRequest& req,
                 muon::v1::CommandResponse& rep) {
            auto* core = core_.load(std::memory_order_acquire);
            if (core == nullptr) {
              return MakeRpcError(500, "NO_CORE", "InstrumentCore not attached", rctx.request_id);
            }
            ConditionsRpcAuth auth{};
            muon::backbone::ControlStatus auth_err;
            if (!BuildConditionsRpcAuth(rctx, cfg_.rpc_endpoint, req.authority_token(), auth,
                                        auth_err)) {
              rep.set_request_id(rctx.request_id);
              rep.set_accepted(false);
              rep.set_code(auth_err.code);
              rep.set_error_code(auth_err.error_code);
              rep.set_message(auth_err.detail);
              return auth_err;
            }
            muon::v1::FaultResetRequest eff_req = req;
            if (eff_req.authority_token().empty() && !auth.lease_token.empty()) {
              eff_req.set_authority_token(auth.lease_token);
            }
            const std::string actor = !rctx.principal.empty() ? rctx.principal : rctx.caller;
            const auto o =
                core->FaultReset(eff_req, actor, auth.caller_role, auth.is_break_glass_local);
            PublishCurrentState();
            FillCommandReplyFromOutcome(rctx.request_id, o, rep);
            return RpcStatusFromOutcome(o, rctx.request_id);
          });

      ep.register_handler<muon::v1::SetBypassRequest, muon::v1::SetBypassResponse>(
          isvc, "SetBypass",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::SetBypassRequest& req,
                 muon::v1::SetBypassResponse& rep) {
            if (auto* core = core_.load(std::memory_order_acquire)) {
              const std::string actor = !rctx.principal.empty() ? rctx.principal : rctx.caller;
              const std::string role = ResolveRpcCallerRole(rctx, cfg_.rpc_endpoint);
              muon::v1::ErrorCode ec = muon::v1::ERROR_CODE_UNSPECIFIED;
              int http_st = 200;
              rep = core->SetBypass(req, actor, &ec, &http_st, role);
              PublishCurrentState();
              if (!rep.ok()) {
                auto st = muon::backbone::ControlStatus::FromErrorCode(ec, rep.message());
                st.status = http_st;
                st.request_id = rctx.request_id;
                return st;
              }
              return muon::backbone::ControlStatus::Ok();
            }
            if (!cb_.safety_bypass) {
              return MakeRpcError(500, "NO_CALLBACK", "safety_bypass missing", rctx.request_id);
            }
            SafetyBypassRequest breq{};
            breq.ttl_seconds = req.enable() ? req.ttl_seconds() : 0U;
            breq.reason = req.reason();
            breq.operator_id = !req.issued_by().empty() ? req.issued_by() : rctx.caller;
            for (const auto& sc : req.scopes()) {
              breq.scope.push_back(sc);
            }
            const auto r = cb_.safety_bypass(breq);
            PublishCurrentState();
            rep.set_ok(r.ok);
            rep.set_error_code(r.error_code);
            rep.set_message(r.detail);
            return StatusFromControlAction(r, rctx.request_id);
          });

      ep.register_handler<muon::v1::DomainCommandRequest, muon::v1::CommandResponse>(
          isvc, "DomainCommand",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::DomainCommandRequest& req,
                 muon::v1::CommandResponse& rep) {
            auto* core = core_.load(std::memory_order_acquire);
            if (core == nullptr) {
              return MakeRpcError(500, "NO_CORE", "InstrumentCore not attached", rctx.request_id);
            }
            const std::string actor = !rctx.principal.empty() ? rctx.principal : rctx.caller;
            const std::string role = ResolveRpcCallerRole(rctx, cfg_.rpc_endpoint);
            const auto o = core->DomainCommand(req, actor, role);
            PublishCurrentState();
            FillCommandReplyFromOutcome(rctx.request_id, o, rep);
            return RpcStatusFromOutcome(o, rctx.request_id);
          });

      ep.register_handler<muon::v1::AckAlarmRequest, muon::v1::AckAlarmResponse>(
          isvc, "AckAlarm",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::AckAlarmRequest& req,
                 muon::v1::AckAlarmResponse& rep) {
            auto* core = core_.load(std::memory_order_acquire);
            if (core == nullptr) {
              return MakeRpcError(500, "NO_CORE", "InstrumentCore not attached", rctx.request_id);
            }
            const std::string actor = !rctx.principal.empty() ? rctx.principal : rctx.caller;
            const std::string role = ResolveRpcCallerRole(rctx, cfg_.rpc_endpoint);
            rep = core->AckAlarm(req, actor, role);
            PublishCurrentState();
            if (!rep.ok()) {
              auto st = muon::backbone::ControlStatus::FromErrorCode(rep.code(), rep.message());
              st.request_id = rctx.request_id;
              return st;
            }
            return muon::backbone::ControlStatus::Ok();
          });

      ep.register_handler<muon::v1::QueryJournalRequest, muon::v1::QueryJournalResponse>(
          isvc, "QueryJournal",
          [this](const muon::backbone::ControlContext&, const muon::v1::QueryJournalRequest& req,
                 muon::v1::QueryJournalResponse& rep) {
            if (auto* core = core_.load(std::memory_order_acquire)) {
              rep = core->QueryJournal(req);
            }
            return muon::backbone::ControlStatus::Ok();
          });

      ep.register_handler<muon::v1::SignOffQcRequest, muon::v1::SignOffQcResponse>(
          isvc, "SignOffQc",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::SignOffQcRequest& req,
                 muon::v1::SignOffQcResponse& rep) {
            auto* core = core_.load(std::memory_order_acquire);
            if (core == nullptr) {
              return MakeRpcError(500, "NO_CORE", "InstrumentCore not attached", rctx.request_id);
            }
            const std::string actor = !rctx.principal.empty() ? rctx.principal : rctx.caller;
            const std::string role = ResolveRpcCallerRole(rctx, cfg_.rpc_endpoint);
            rep = core->SignOffQc(req, actor, role);
            PublishCurrentState();
            if (!rep.ok()) {
              auto st = muon::backbone::ControlStatus::FromErrorCode(rep.code(), rep.message());
              st.request_id = rctx.request_id;
              return st;
            }
            return muon::backbone::ControlStatus::Ok();
          });

      ep.register_handler<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
          isvc, "ApplyConditionsBundle",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::ApplyConditionsBundleRequest& req,
                 muon::v1::CommandResponse& rep) {
            if (!cb_.apply_conditions_bundle) {
              return MakeRpcError(501, "NOT_CONFIGURED", "apply_conditions_bundle callback missing",
                                  rctx.request_id);
            }
            ConditionsRpcAuth auth{};
            muon::backbone::ControlStatus auth_err;
            if (!BuildConditionsRpcAuth(rctx, cfg_.rpc_endpoint, req.lease_token(), auth,
                                        auth_err)) {
              rep.set_request_id(rctx.request_id);
              rep.set_accepted(false);
              rep.set_code(auth_err.code);
              rep.set_error_code(auth_err.error_code);
              rep.set_message(auth_err.detail);
              return auth_err;
            }
            const std::string actor = !req.issued_by().empty()
                                          ? req.issued_by()
                                          : (!rctx.principal.empty() ? rctx.principal : rctx.caller);
            const std::vector<std::uint8_t> bytes(req.inline_zstd_bytes().begin(),
                                                  req.inline_zstd_bytes().end());
            // Enqueue asynchronously onto dedicated Sync-2 worker thread so SafetyPreempt on
            // the station ControlServer is NEVER blocked (< 25 ms SLA even for 16 MiB imports!).
            const auto r = cb_.apply_conditions_bundle(
                req.staged_bundle_path(), bytes, req.expected_sha256(),
                static_cast<int>(req.upgrade_mode()), actor, /*async_queue=*/true, auth);
            FillControlReply(rctx.request_id, r, rep);
            return StatusFromControlAction(r, rctx.request_id);
          });

      ep.register_handler<muon::v1::RollbackConditionsEpochRequest, muon::v1::CommandResponse>(
          isvc, "RollbackConditionsEpoch",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::RollbackConditionsEpochRequest& req,
                 muon::v1::CommandResponse& rep) {
            if (!cb_.rollback_conditions_epoch) {
              return MakeRpcError(501, "NOT_CONFIGURED",
                                  "rollback_conditions_epoch callback missing", rctx.request_id);
            }
            ConditionsRpcAuth auth{};
            muon::backbone::ControlStatus auth_err;
            if (!BuildConditionsRpcAuth(rctx, cfg_.rpc_endpoint, req.lease_token(), auth,
                                        auth_err)) {
              rep.set_request_id(rctx.request_id);
              rep.set_accepted(false);
              rep.set_code(auth_err.code);
              rep.set_error_code(auth_err.error_code);
              rep.set_message(auth_err.detail);
              return auth_err;
            }
            const std::string actor = !req.issued_by().empty()
                                          ? req.issued_by()
                                          : (!rctx.principal.empty() ? rctx.principal : rctx.caller);
            const auto r = cb_.rollback_conditions_epoch(req.reason(), actor, auth);
            PublishCurrentState();
            FillControlReply(rctx.request_id, r, rep);
            return StatusFromControlAction(r, rctx.request_id);
          });
    }

    for (const char* sr_svc :
         {"scenario_replay", "ScenarioReplayService", "muon.v1.ScenarioReplayService"}) {
      ep.register_handler<muon::v1::GetStatusRequest, muon::v1::ScenarioReplayStatus>(
          sr_svc, "GetStatus",
          [this](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
                 muon::v1::ScenarioReplayStatus& rep) {
            if (cb_.get_scenario_replay_status) {
              rep = ToScenarioReplayProto(cb_.get_scenario_replay_status());
            } else {
              rep.set_state("idle");
            }
            return muon::backbone::ControlStatus::Ok();
          });
      ep.register_handler<muon::v1::ScenarioReplayControlRequest, muon::v1::ScenarioReplayStatus>(
          sr_svc, "Control",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::ScenarioReplayControlRequest& req,
                 muon::v1::ScenarioReplayStatus& rep) {
            if (!cb_.control_scenario_replay) {
              return MakeRpcError(501, "NOT_CONFIGURED", "scenario_replay callback missing",
                                  rctx.request_id);
            }
            ScenarioReplayCommand cmd{};
            cmd.action = req.action();
            if (req.has_speedup()) {
              cmd.has_speedup = true;
              cmd.speedup = req.speedup();
            }
            if (req.has_max_speed()) {
              cmd.has_max_speed = true;
              cmd.max_speed = req.max_speed();
            }
            if (req.has_seek_utc_ns()) {
              cmd.has_seek_utc_ns = true;
              cmd.seek_utc_ns = req.seek_utc_ns();
            }
            if (req.has_seek_progress_ratio()) {
              cmd.has_seek_progress_ratio = true;
              cmd.seek_progress_ratio = req.seek_progress_ratio();
            }
            if (req.has_loop()) {
              cmd.has_loop = true;
              cmd.loop = req.loop();
            }
            rep = ToScenarioReplayProto(cb_.control_scenario_replay(cmd));
            if (state_pub_ && running_.load(std::memory_order_acquire)) {
              state_pub_->publish_proto("state/hil_sim/status", rep);
            }
            return muon::backbone::ControlStatus::Ok();
          });
    }
  }

  InstrumentServerConfig cfg_;
  InstrumentServerCallbacks cb_;
  std::atomic<muon::instrument_core::InstrumentCore*> core_{nullptr};
  std::mutex life_mu_;
  std::atomic<bool> running_{false};
  std::unique_ptr<muon::backbone::BackboneContext> owned_ctx_;
  std::unique_ptr<muon::backbone::ControlNodeHost> owned_host_;
  std::unique_ptr<muon::backbone::StatePublisher> owned_state_pub_;
  muon::backbone::BackboneContext* ctx_{nullptr};
  muon::backbone::StatePublisher* state_pub_{nullptr};
};

std::unique_ptr<IInstrumentServer> MakeBackboneInstrumentServer(
    InstrumentServerConfig config,
    InstrumentServerCallbacks callbacks) {
  return std::make_unique<BackboneInstrumentServer>(std::move(config), std::move(callbacks));
}

void MergeLowGainDegradedFromOverview(const muon::v1::InstrumentStatus& src_ov_inst,
                                      muon::v1::InstrumentStatus& dst) {
  bool added = false;
  for (const auto& d : src_ov_inst.degraded_domains()) {
    if (d.rfind("DEGRADED_LAYER_LOW_GAIN", 0U) == 0U) {
      bool exists = false;
      for (const auto& cur : dst.degraded_domains()) {
        if (cur == d) {
          exists = true;
          break;
        }
      }
      if (!exists) {
        dst.add_degraded_domains(d);
      }
      added = true;
    }
  }
  if (added && dst.health() == muon::v1::HEALTH_OK) {
    dst.set_health(muon::v1::HEALTH_DEGRADED);
  }
}

}  // namespace muon::instrument
