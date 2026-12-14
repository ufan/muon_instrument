#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include <google/protobuf/descriptor.h>

#include "muon/v1/instrument.pb.h"

namespace muon::instrument {

/// Finds a DomainSnapshot in StationOverview matching `kind` and optional `instance_id`.
/// If `instance_id` is empty, returns the first snapshot matching `kind`.
inline const muon::v1::DomainSnapshot* FindDomainSnapshot(const muon::v1::StationOverview& ov,
                                                          std::string_view kind,
                                                          std::string_view instance_id = {}) {
  for (const auto& s : ov.snapshots()) {
    if (s.kind() != kind) {
      continue;
    }
    if (instance_id.empty() || s.instance_id() == instance_id) {
      return &s;
    }
  }
  return nullptr;
}

inline muon::v1::DomainSnapshot* MutableOrAddDomainSnapshot(muon::v1::StationOverview& ov,
                                                            std::string_view kind,
                                                            std::string_view instance_id,
                                                            std::string_view state_topic) {
  for (auto& s : *ov.mutable_snapshots()) {
    if (s.kind() == kind && s.instance_id() == instance_id) {
      if (!state_topic.empty()) {
        s.set_state_topic(std::string(state_topic));
      }
      return &s;
    }
  }
  auto* added = ov.add_snapshots();
  added->set_kind(std::string(kind));
  added->set_instance_id(std::string(instance_id));
  added->set_state_topic(std::string(state_topic));
  return added;
}

inline void UpsertDomainSummary(muon::v1::StationOverview& ov,
                                std::string_view instance_id,
                                std::string_view domain,
                                muon::v1::Health health,
                                std::string_view state,
                                std::string_view summary,
                                std::uint64_t observed_utc_ns) {
  muon::v1::DomainSummary* target = nullptr;
  for (auto& ds : *ov.mutable_domains()) {
    if (ds.instance_id() == instance_id && ds.domain() == domain) {
      target = &ds;
      break;
    }
  }
  if (target == nullptr) {
    target = ov.add_domains();
    target->set_instance_id(std::string(instance_id));
    target->set_domain(std::string(domain));
  }
  target->set_health(health);
  if (!state.empty()) {
    target->set_state(std::string(state));
  }
  target->set_summary(std::string(summary));
  if (observed_utc_ns > 0U) {
    target->set_observed_utc_ns(observed_utc_ns);
  }
}

inline const muon::v1::DaqStatus* FindSnapshotDaq(const muon::v1::StationOverview& ov,
                                                  std::string_view instance_id = {}) {
  const auto* snap = FindDomainSnapshot(ov, "daq", instance_id);
  return (snap != nullptr && snap->has_daq()) ? &snap->daq() : nullptr;
}

inline const muon::v1::HvStatus* FindSnapshotHv(const muon::v1::StationOverview& ov,
                                                std::string_view instance_id = {}) {
  const auto* snap = FindDomainSnapshot(ov, "hv", instance_id);
  return (snap != nullptr && snap->has_hv()) ? &snap->hv() : nullptr;
}

inline const muon::v1::LvStatus* FindSnapshotLv(const muon::v1::StationOverview& ov,
                                                std::string_view instance_id = {}) {
  const auto* snap = FindDomainSnapshot(ov, "lv", instance_id);
  return (snap != nullptr && snap->has_lv()) ? &snap->lv() : nullptr;
}

inline const muon::v1::GasStatus* FindSnapshotGas(const muon::v1::StationOverview& ov,
                                                  std::string_view instance_id = {}) {
  const auto* snap = FindDomainSnapshot(ov, "gas", instance_id);
  return (snap != nullptr && snap->has_gas()) ? &snap->gas() : nullptr;
}

inline const muon::v1::PoseStatus* FindSnapshotPose(const muon::v1::StationOverview& ov,
                                                    std::string_view instance_id = {}) {
  const auto* snap = FindDomainSnapshot(ov, "pose", instance_id);
  return (snap != nullptr && snap->has_pose()) ? &snap->pose() : nullptr;
}

inline const muon::v1::RegimeStatus* FindSnapshotRegime(const muon::v1::StationOverview& ov,
                                                        std::string_view instance_id = {}) {
  const auto* snap = FindDomainSnapshot(ov, "regime", instance_id);
  return (snap != nullptr && snap->has_regime()) ? &snap->regime() : nullptr;
}

inline std::vector<const muon::v1::EnvStatus*> CollectSnapshotEnvs(
    const muon::v1::StationOverview& ov) {
  std::vector<const muon::v1::EnvStatus*> out;
  for (const auto& s : ov.snapshots()) {
    if (s.kind() == "env" && s.has_env()) {
      out.push_back(&s.env());
    }
  }
  return out;
}

inline std::vector<const muon::v1::VibrationStatus*> CollectSnapshotVibrations(
    const muon::v1::StationOverview& ov) {
  std::vector<const muon::v1::VibrationStatus*> out;
  for (const auto& s : ov.snapshots()) {
    if (s.kind() == "vibration" && s.has_vibration()) {
      out.push_back(&s.vibration());
    }
  }
  return out;
}

inline void UpsertSnapshotDaq(muon::v1::StationOverview& ov,
                              const muon::v1::DaqStatus& msg,
                              std::string_view state_topic = "daq/status",
                              std::string_view instance_override = {}) {
  const std::string inst = !instance_override.empty()
                               ? std::string(instance_override)
                               : (!msg.identity().instance_id().empty() ? msg.identity().instance_id()
                                                                        : std::string("daq"));
  auto* snap = MutableOrAddDomainSnapshot(ov, "daq", inst, state_topic);
  snap->set_health(msg.health());
  *snap->mutable_observed_at() = msg.observed_at();
  *snap->mutable_daq() = msg;
  UpsertDomainSummary(ov, inst, "daq", msg.health(),
                      muon::v1::DaqFsmState_Name(msg.state()),
                      msg.run_id(), msg.observed_at().utc_ns());
}

inline void UpsertSnapshotHv(muon::v1::StationOverview& ov,
                             const muon::v1::HvStatus& msg,
                             std::string_view state_topic = "domains/hv/status",
                             std::string_view instance_override = {}) {
  const std::string inst = !instance_override.empty()
                               ? std::string(instance_override)
                               : (!msg.identity().instance_id().empty() ? msg.identity().instance_id()
                                                                        : std::string("hv"));
  auto* snap = MutableOrAddDomainSnapshot(ov, "hv", inst, state_topic);
  snap->set_health(msg.health());
  *snap->mutable_observed_at() = msg.observed_at();
  *snap->mutable_hv() = msg;
  UpsertDomainSummary(ov, inst, "hv", msg.health(), "online", "", msg.observed_at().utc_ns());
}

inline void UpsertSnapshotLv(muon::v1::StationOverview& ov,
                             const muon::v1::LvStatus& msg,
                             std::string_view state_topic = "domains/lv/status",
                             std::string_view instance_override = {}) {
  const std::string inst = !instance_override.empty()
                               ? std::string(instance_override)
                               : (!msg.identity().instance_id().empty() ? msg.identity().instance_id()
                                                                        : std::string("lv"));
  auto* snap = MutableOrAddDomainSnapshot(ov, "lv", inst, state_topic);
  snap->set_health(msg.health());
  *snap->mutable_observed_at() = msg.observed_at();
  *snap->mutable_lv() = msg;
  UpsertDomainSummary(ov, inst, "lv", msg.health(), "online", "", msg.observed_at().utc_ns());
}

inline void UpsertSnapshotGas(muon::v1::StationOverview& ov,
                              const muon::v1::GasStatus& msg,
                              std::string_view state_topic = "domains/gas/status",
                              std::string_view instance_override = {}) {
  const std::string inst = !instance_override.empty()
                               ? std::string(instance_override)
                               : (!msg.identity().instance_id().empty() ? msg.identity().instance_id()
                                                                        : std::string("gas"));
  auto* snap = MutableOrAddDomainSnapshot(ov, "gas", inst, state_topic);
  snap->set_health(msg.health());
  *snap->mutable_observed_at() = msg.observed_at();
  *snap->mutable_gas() = msg;
  UpsertDomainSummary(ov, inst, "gas", msg.health(), msg.mfc_open() ? "flowing" : "closed", "",
                      msg.observed_at().utc_ns());
}

inline void UpsertSnapshotEnv(muon::v1::StationOverview& ov,
                              const muon::v1::EnvStatus& msg,
                              std::string_view state_topic = {},
                              std::string_view instance_override = {}) {
  std::string inst(instance_override);
  if (inst.empty()) {
    if (!msg.zone().empty()) {
      inst = "env/" + msg.zone();
    } else if (!msg.identity().instance_id().empty()) {
      inst = msg.identity().instance_id();
    } else {
      inst = "env/internal";
    }
  }
  const std::string topic =
      !state_topic.empty() ? std::string(state_topic) : ("domains/" + inst + "/status");
  auto* snap = MutableOrAddDomainSnapshot(ov, "env", inst, topic);
  snap->set_health(msg.health());
  *snap->mutable_observed_at() = msg.observed_at();
  *snap->mutable_env() = msg;
  UpsertDomainSummary(ov, inst, "env", msg.health(), "online", "", msg.observed_at().utc_ns());
}

inline void UpsertSnapshotVibration(muon::v1::StationOverview& ov,
                                    const muon::v1::VibrationStatus& msg,
                                    std::string_view state_topic = {},
                                    std::string_view instance_override = {}) {
  std::string inst(instance_override);
  if (inst.empty()) {
    if (!msg.sample().zone().empty()) {
      inst = "vibration/" + msg.sample().zone();
    } else if (!msg.identity().instance_id().empty()) {
      inst = msg.identity().instance_id();
    } else {
      inst = "vibration/internal";
    }
  }
  const std::string topic =
      !state_topic.empty() ? std::string(state_topic) : ("domains/" + inst + "/status");
  auto* snap = MutableOrAddDomainSnapshot(ov, "vibration", inst, topic);
  snap->set_health(msg.health());
  *snap->mutable_observed_at() = msg.sample().observed_at();
  *snap->mutable_vibration() = msg;
  UpsertDomainSummary(ov, inst, "vibration", msg.health(), "online", "",
                      msg.sample().observed_at().utc_ns());
}

inline void UpsertSnapshotPose(muon::v1::StationOverview& ov,
                               const muon::v1::PoseStatus& msg,
                               std::string_view state_topic = "domains/pose/status",
                               std::string_view instance_override = {}) {
  const std::string inst = !instance_override.empty()
                               ? std::string(instance_override)
                               : (!msg.identity().instance_id().empty() ? msg.identity().instance_id()
                                                                        : std::string("pose"));
  auto* snap = MutableOrAddDomainSnapshot(ov, "pose", inst, state_topic);
  snap->set_health(msg.health());
  *snap->mutable_observed_at() = msg.attitude().observed_at();
  *snap->mutable_pose() = msg;
  UpsertDomainSummary(ov, inst, "pose", msg.health(), "online", "",
                      msg.attitude().observed_at().utc_ns());
}

inline void UpsertSnapshotRegime(muon::v1::StationOverview& ov,
                                 const muon::v1::RegimeStatus& msg,
                                 std::string_view state_topic = "regime/status",
                                 std::string_view instance_override = {}) {
  const std::string inst = !instance_override.empty()
                               ? std::string(instance_override)
                               : (!msg.identity().instance_id().empty() ? msg.identity().instance_id()
                                                                        : std::string("regime"));
  auto* snap = MutableOrAddDomainSnapshot(ov, "regime", inst, state_topic);
  snap->set_health(msg.health());
  *snap->mutable_observed_at() = msg.state().observed_at();
  *snap->mutable_regime() = msg;
  UpsertDomainSummary(ov, inst, "regime", msg.health(), msg.state().regime_label(), "",
                      msg.state().observed_at().utc_ns());
}

inline std::string SafetyStateToLegacyString(muon::v1::SafetyState s) {
  switch (s) {
    case muon::v1::SAFETY_STATE_NORMAL:
    case muon::v1::SAFETY_STATE_BYPASSED:
      return "normal";
    case muon::v1::SAFETY_STATE_DEGRADED:
      return "degraded";
    case muon::v1::SAFETY_STATE_INTERLOCKED:
      return "interlocked";
    case muon::v1::SAFETY_STATE_SAFE_SHUTDOWN:
      return "safe_shutdown";
    default:
      return "normal";
  }
}

inline std::string LifecycleStateToLegacyString(muon::v1::LifecycleState s) {
  switch (s) {
    case muon::v1::LIFECYCLE_STATE_IDLE:
      return "idle";
    case muon::v1::LIFECYCLE_STATE_PREPARING:
      return "bootstrap";
    case muon::v1::LIFECYCLE_STATE_CALIBRATING:
      return "calibrating";
    case muon::v1::LIFECYCLE_STATE_VERIFYING:
      return "canary";
    case muon::v1::LIFECYCLE_STATE_ROLLING_BACK:
      return "rollback";
    case muon::v1::LIFECYCLE_STATE_ACQUIRING:
      return "running_physics";
    case muon::v1::LIFECYCLE_STATE_PAUSED:
      return "manual_hold";
    case muon::v1::LIFECYCLE_STATE_FAULT:
      return "safe_fault";
    default:
      return "idle";
  }
}

/// Converts v2 InstrumentStatus into the 1-release-compatibility CoordinatorStatus projection.
inline muon::v1::CoordinatorStatus CoordinatorStatusFromInstrumentStatus(
    const muon::v1::InstrumentStatus& inst) {
  muon::v1::CoordinatorStatus out;
  *out.mutable_identity() = inst.identity();
  if (out.identity().domain().empty() || out.identity().domain() == "instrument") {
    out.mutable_identity()->set_domain("coordinator");
  }
  out.set_health(inst.health());
  *out.mutable_observed_at() = inst.observed_at();
  out.set_safety_state(SafetyStateToLegacyString(inst.safety()));
  out.set_lifecycle_state(LifecycleStateToLegacyString(inst.lifecycle()));
  out.set_context_state(inst.context().regime_label());
  out.set_campaign_id(inst.campaign_id());
  out.set_current_run_id(inst.current_run_id());
  out.set_threshold_epoch_id(inst.threshold_epoch_id());
  out.set_geometry_epoch_id(inst.geometry_epoch_id());
  const bool is_manual =
      (inst.authority().kind() == muon::v1::AUTHORITY_KIND_OPERATOR ||
       inst.authority().kind() == muon::v1::AUTHORITY_KIND_MAINTENANCE ||
       inst.authority().kind() == muon::v1::AUTHORITY_KIND_BREAK_GLASS ||
       inst.lifecycle() == muon::v1::LIFECYCLE_STATE_PAUSED);
  out.mutable_lease()->set_holder(inst.authority().principal());
  out.mutable_lease()->set_manual_override(is_manual);
  *out.mutable_maintenance_bypass() = inst.maintenance_bypass();
  for (const auto& d : inst.degraded_domains()) {
    out.add_degraded_domains(d);
  }
  for (const auto& f : inst.fault_domains()) {
    out.add_fault_domains(f);
  }
  return out;
}

/// Evaluates the generated descriptor Action Catalog on `muon.v1.InstrumentControlService`.
inline muon::v1::ListActionsResponse BuildActionCatalogFromDescriptor(
    const muon::v1::InstrumentStatus* status = nullptr) {
  muon::v1::ListActionsResponse rep;
  (void)muon::v1::InstrumentStatus::descriptor();
  const auto* pool = google::protobuf::DescriptorPool::generated_pool();
  const auto* svc_desc =
      pool ? pool->FindServiceByName("muon.v1.InstrumentControlService") : nullptr;
  if (svc_desc == nullptr) {
    return rep;
  }

  const bool m2_safety_trip =
      (status != nullptr && (status->safety() == muon::v1::SAFETY_STATE_INTERLOCKED ||
                             status->safety() == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN));
  const bool m2_fault =
      (status != nullptr && status->lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT);

  for (int i = 0; i < svc_desc->method_count(); ++i) {
    const auto* md = svc_desc->method(i);
    if (md == nullptr) {
      continue;
    }
    const auto& spec = md->options().GetExtension(muon::v1::action);
    auto* entry = rep.add_actions();
    entry->set_service_name(svc_desc->full_name());
    entry->set_rpc_method(md->name());
    *entry->mutable_spec() = spec;
    entry->set_request_type(md->input_type()->full_name());
    entry->set_response_type(md->output_type()->full_name());

    auto* allowed = rep.add_current_allowed();
    allowed->set_verb(spec.verb());
    allowed->set_rpc_method(md->name());
    allowed->set_confirmation_level(spec.confirmation_level());
    allowed->set_safety_exempt(spec.safety_exempt());
    allowed->set_required_role(spec.required_role());

    const muon::v1::AuthorityKind cur_auth =
        (status != nullptr && status->has_authority() &&
         status->authority().kind() != muon::v1::AUTHORITY_KIND_UNSPECIFIED)
            ? status->authority().kind()
            : muon::v1::AUTHORITY_KIND_AUTONOMOUS;
    const muon::v1::LifecycleState cur_lc =
        (status != nullptr) ? status->lifecycle() : muon::v1::LIFECYCLE_STATE_IDLE;
    const std::string_view mname = md->name();

    bool auth_ok = (spec.allowed_authorities_size() == 0);
    for (int j = 0; j < spec.allowed_authorities_size(); ++j) {
      if (spec.allowed_authorities(j) == cur_auth) {
        auth_ok = true;
        break;
      }
    }

    if (spec.safety_exempt()) {
      allowed->set_enabled(true);
      allowed->set_reason_code(muon::v1::ERROR_CODE_UNSPECIFIED);
      allowed->set_reason(spec.summary());
    } else if (!auth_ok) {
      allowed->set_enabled(false);
      allowed->set_reason_code(muon::v1::ERROR_CODE_AUTHORITY_REQUIRED);
      allowed->set_reason("Requires matching control authority");
    } else if (mname == "StartRecipe" && m2_safety_trip) {
      allowed->set_enabled(false);
      allowed->set_reason_code(muon::v1::ERROR_CODE_SAFETY_INTERLOCKED);
      allowed->set_reason("Safety supervisor interlocked");
    } else if (mname == "StartRecipe" && (m2_fault || cur_lc != muon::v1::LIFECYCLE_STATE_IDLE)) {
      allowed->set_enabled(false);
      allowed->set_reason_code(m2_fault ? muon::v1::ERROR_CODE_FAULT_LATCHED
                                        : muon::v1::ERROR_CODE_RECIPE_ACTIVE);
      allowed->set_reason(m2_fault ? "Lifecycle fault latched" : "Recipe already active");
    } else if (mname == "StopRecipe" && cur_lc == muon::v1::LIFECYCLE_STATE_IDLE) {
      allowed->set_enabled(false);
      allowed->set_reason_code(muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE);
      allowed->set_reason("No active recipe to stop");
    } else if (mname == "PauseRecipe" &&
               cur_lc != muon::v1::LIFECYCLE_STATE_ACQUIRING &&
               cur_lc != muon::v1::LIFECYCLE_STATE_CALIBRATING &&
               cur_lc != muon::v1::LIFECYCLE_STATE_VERIFYING &&
               cur_lc != muon::v1::LIFECYCLE_STATE_PREPARING) {
      allowed->set_enabled(false);
      allowed->set_reason_code(muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE);
      allowed->set_reason("Lifecycle is not acquiring/active");
    } else if (mname == "ResumeRecipe" && cur_lc != muon::v1::LIFECYCLE_STATE_PAUSED) {
      allowed->set_enabled(false);
      allowed->set_reason_code(muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE);
      allowed->set_reason("Lifecycle is not paused");
    } else if (mname == "SafetyAck" && !m2_safety_trip) {
      allowed->set_enabled(false);
      allowed->set_reason_code(muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE);
      allowed->set_reason("SafetySupervisor is not interlocked");
    } else if (mname == "FaultReset" && (!m2_fault || m2_safety_trip)) {
      allowed->set_enabled(false);
      allowed->set_reason_code(m2_safety_trip ? muon::v1::ERROR_CODE_SAFETY_INTERLOCKED
                                              : muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE);
      allowed->set_reason(m2_safety_trip ? "Acknowledge safety before FaultReset"
                                         : "Lifecycle is not in Fault");
    } else {
      allowed->set_enabled(true);
      allowed->set_reason_code(muon::v1::ERROR_CODE_UNSPECIFIED);
      allowed->set_reason(spec.summary());
    }
  }
  return rep;
}

}  // namespace muon::instrument
