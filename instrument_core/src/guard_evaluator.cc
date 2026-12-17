#include "muon/instrument_core/guard_evaluator.hh"

#include <algorithm>
#include <cctype>
#include <string>
#include <utility>
#include <vector>

#include <google/protobuf/descriptor.h>

#include "muon/instrument_core/types.hh"

namespace muon::instrument_core {

namespace {

bool IsAuthorityInSpec(muon::v1::AuthorityKind auth,
                       const muon::v1::ActionCatalogSpec& spec) {
  if (spec.allowed_authorities_size() == 0) {
    return true;
  }
  for (int i = 0; i < spec.allowed_authorities_size(); ++i) {
    if (spec.allowed_authorities(i) == auth) {
      return true;
    }
  }
  return false;
}

bool IsMutatingLifecycleMethod(std::string_view rpc_method) {
  return rpc_method == "StartRecipe" || rpc_method == "StopRecipe" ||
         rpc_method == "PauseRecipe" || rpc_method == "ResumeRecipe" ||
         rpc_method == "DomainCommand";
}

bool ContainsNonBypassableToken(const std::vector<std::string>& scopes) {
  for (const auto& s : scopes) {
    std::string lower;
    lower.reserve(s.size());
    for (char c : s) {
      lower.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
    }
    if (lower == "all" || lower == "*" || lower == "estop" || lower == "e_stop" ||
        lower == "safety_loop" || lower == "local_safety_loop" ||
        lower == "hv_trip" || lower == "hv_local_env" || lower == "gas_overpressure") {
      return true;
    }
  }
  return false;
}

bool AreScopesRecognized(const std::vector<std::string>& scopes) {
  static constexpr const char* kRecognized[] = {
      "env",        "env/internal", "env/external",
      "vibration",  "vibration/internal", "vibration/external",
      "vibration_internal_acute_shock",
      "pose",       "pose:tilt_shifted", "pose_tilt", "pose_tare",
      "gas",        "gas:flow",     "lv",         "hv",
      "daq",        "regime",       "optional_domains",
      "staleness",  "maintenance_domain_ops",
      "temp_excursion", "disk_full",
  };
  for (const auto& sc : scopes) {
    bool match = false;
    for (const char* k : kRecognized) {
      if (sc == k) {
        match = true;
        break;
      }
    }
    if (!match) {
      return false;
    }
  }
  return true;
}

muon::v1::RoleKind ParseRoleKind(std::string_view role_str) noexcept {
  std::string lower;
  lower.reserve(role_str.size());
  for (char c : role_str) {
    lower.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
  }
  if (lower == "monitor_ro" || lower == "role_kind_monitor_ro" || lower == "readonly" ||
      lower == "read_only" || lower == "viewer") {
    return muon::v1::ROLE_KIND_MONITOR_RO;
  }
  if (lower == "operator" || lower == "role_kind_operator") {
    return muon::v1::ROLE_KIND_OPERATOR;
  }
  if (lower == "engineer" || lower == "role_kind_engineer" || lower == "maintenance" ||
      lower == "admin" || lower == "break_glass" || lower == "role_kind_break_glass") {
    return muon::v1::ROLE_KIND_ENGINEER;
  }
  if (lower == "oem_app" || lower == "role_kind_oem_app" || lower == "oem" ||
      lower == "external") {
    return muon::v1::ROLE_KIND_OEM_APP;
  }
  if (lower == "service" || lower == "role_kind_service" || lower == "internal" ||
      lower == "system") {
    return muon::v1::ROLE_KIND_SERVICE;
  }
  return muon::v1::ROLE_KIND_UNSPECIFIED;
}

bool RoleSatisfies(muon::v1::RoleKind actual, muon::v1::RoleKind required) noexcept {
  if (required == muon::v1::ROLE_KIND_UNSPECIFIED ||
      required == muon::v1::ROLE_KIND_MONITOR_RO) {
    return actual != muon::v1::ROLE_KIND_UNSPECIFIED;
  }
  switch (actual) {
    case muon::v1::ROLE_KIND_SERVICE:
      return true;
    case muon::v1::ROLE_KIND_ENGINEER:
      return required == muon::v1::ROLE_KIND_MONITOR_RO ||
             required == muon::v1::ROLE_KIND_OPERATOR ||
             required == muon::v1::ROLE_KIND_ENGINEER;
    case muon::v1::ROLE_KIND_OEM_APP:
      // OEM_APP satisfies MONITOR_RO, OPERATOR, and OEM_APP, NEVER ENGINEER/SERVICE!
      return required == muon::v1::ROLE_KIND_MONITOR_RO ||
             required == muon::v1::ROLE_KIND_OPERATOR ||
             required == muon::v1::ROLE_KIND_OEM_APP;
    case muon::v1::ROLE_KIND_OPERATOR:
      return required == muon::v1::ROLE_KIND_MONITOR_RO ||
             required == muon::v1::ROLE_KIND_OPERATOR;
    case muon::v1::ROLE_KIND_MONITOR_RO:
      return required == muon::v1::ROLE_KIND_MONITOR_RO;
    default:
      return false;
  }
}

bool MaintenanceScopeCoversDomain(const std::vector<std::string>& scopes,
                                  std::string_view domain) noexcept {
  if (scopes.empty()) {
    return true;
  }
  for (const auto& s : scopes) {
    if (s == domain || s == "maintenance_domain_ops") {
      return true;
    }
    if (s == "env" && (domain == "env" || domain == "env/internal" || domain == "env/external")) {
      return true;
    }
    if (s == "vibration" &&
        (domain == "vibration" || domain == "vibration/internal" ||
         domain == "vibration/external")) {
      return true;
    }
    if ((s == "pose_tare" || s == "pose_tilt" || s == "pose:tilt_shifted") && domain == "pose") {
      return true;
    }
    if (s == "gas:flow" && domain == "gas") {
      return true;
    }
    if (s == "optional_domains" &&
        (domain == "env/external" || domain == "vibration/external" || domain == "pose")) {
      return true;
    }
  }
  return false;
}

}  // namespace

struct GuardEvaluator::Impl {
  std::vector<muon::v1::ActionCatalogEntry> entries;

  Impl() {
    (void)muon::v1::InstrumentStatus::descriptor();
    const auto* svc =
        google::protobuf::DescriptorPool::generated_pool()->FindServiceByName(
            "muon.v1.InstrumentControlService");
    if (svc != nullptr) {
      entries.reserve(static_cast<std::size_t>(svc->method_count()));
      for (int i = 0; i < svc->method_count(); ++i) {
        const auto* m = svc->method(i);
        muon::v1::ActionCatalogEntry entry;
        entry.set_service_name("instrument");
        entry.set_rpc_method(m->name());
        entry.set_request_type(m->input_type()->full_name());
        entry.set_response_type(m->output_type()->full_name());
        if (m->options().HasExtension(muon::v1::action)) {
          *entry.mutable_spec() = m->options().GetExtension(muon::v1::action);
        } else {
          entry.mutable_spec()->set_verb(m->name());
        }
        entries.push_back(std::move(entry));
      }
    }
  }

  const muon::v1::ActionCatalogEntry* FindEntry(std::string_view rpc_method) const {
    for (const auto& e : entries) {
      if (e.rpc_method() == rpc_method || e.spec().verb() == rpc_method) {
        return &e;
      }
    }
    return nullptr;
  }

  GuardDecision EvaluateEntry(const muon::v1::ActionCatalogEntry& entry,
                              const GuardEvaluationContext& ctx,
                              bool check_request_fields) const {
    GuardDecision out{};
    const auto& spec = entry.spec();
    const auto& fsm = ctx.fsm;
    const auto& method = entry.rpc_method();

    // 0. Enforce caller RoleKind lattice fail-closed when checking request fields, BEFORE safety_exempt!
    if (check_request_fields &&
        spec.required_role() != muon::v1::ROLE_KIND_UNSPECIFIED &&
        spec.required_role() != muon::v1::ROLE_KIND_MONITOR_RO) {
      const auto actual_role = ParseRoleKind(ctx.caller_role);
      if (!RoleSatisfies(actual_role, spec.required_role())) {
        out.allowed = false;
        out.error_code = muon::v1::ERROR_CODE_PERMISSION_DENIED;
        out.http_status = 403;
        out.reason = "Role '" + ctx.caller_role + "' does not satisfy required role " +
                     muon::v1::RoleKind_Name(spec.required_role()) + " for '" + method + "'";
        return out;
      }
    }

    if (spec.safety_exempt()) {
      out.allowed = true;
      out.http_status = 200;
      return out;
    }

    // 1. Check current AuthorityKind against allowed_authorities from protobuf catalog.
    if (!IsAuthorityInSpec(fsm.authority, spec)) {
      out.allowed = false;
      out.error_code = muon::v1::ERROR_CODE_AUTHORITY_REQUIRED;
      out.http_status = 403;
      out.reason = std::string("Action '") + method + "' requires explicit control authority "
                   "(current=" + ControlStatechart::ToString(fsm.authority) + ")";
      return out;
    }

    // 2. Evaluate explicit guard_ids declared in protobuf ActionCatalogSpec.
    for (const auto& gid : spec.guard_ids()) {
      if (gid == "safety_not_interlocked") {
        const bool recovery_or_safe_off =
            (method == "DomainCommand" && check_request_fields && ctx.domain_command_is_read_only &&
             fsm.safety != muon::v1::SAFETY_STATE_SAFE_SHUTDOWN);
        if (!recovery_or_safe_off &&
            (fsm.safety == muon::v1::SAFETY_STATE_INTERLOCKED ||
             fsm.safety == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN)) {
          out.allowed = false;
          out.error_code = muon::v1::ERROR_CODE_SAFETY_INTERLOCKED;
          out.http_status = 409;
          out.reason = "SafetySupervisor is interlocked (" + fsm.safety_reason + ")";
          return out;
        }
      } else if (gid == "safety_normal") {
        if (fsm.safety == muon::v1::SAFETY_STATE_INTERLOCKED ||
            fsm.safety == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN ||
            fsm.fault.requires_safety_ack) {
          out.allowed = false;
          out.error_code = muon::v1::ERROR_CODE_SAFETY_INTERLOCKED;
          out.http_status = 409;
          out.reason = "SafetyAck must clear latched Safety interlock before FaultReset";
          return out;
        }
      } else if (gid == "lifecycle_not_fault") {
        if (fsm.lifecycle == muon::v1::LIFECYCLE_STATE_FAULT) {
          out.allowed = false;
          out.error_code = muon::v1::ERROR_CODE_FAULT_LATCHED;
          out.http_status = 409;
          out.reason = "Lifecycle fault is latched (" + fsm.fault.detail +
                       "); run FaultReset first";
          return out;
        }
      } else if (gid == "lifecycle_acquiring") {
        if (fsm.lifecycle != muon::v1::LIFECYCLE_STATE_ACQUIRING &&
            fsm.lifecycle != muon::v1::LIFECYCLE_STATE_PAUSED) {
          out.allowed = false;
          out.error_code = muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE;
          out.http_status = 409;
          out.reason = std::string("Cannot pause while lifecycle is '") +
                       ControlStatechart::ToString(fsm.lifecycle) + "'";
          return out;
        }
      } else if (gid == "lifecycle_paused") {
        if (fsm.lifecycle != muon::v1::LIFECYCLE_STATE_PAUSED) {
          out.allowed = false;
          out.error_code = muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE;
          out.http_status = 409;
          out.reason = std::string("Cannot resume while lifecycle is '") +
                       ControlStatechart::ToString(fsm.lifecycle) + "'";
          return out;
        }
      } else if (gid == "hazards_cleared") {
        if (fsm.safety != muon::v1::SAFETY_STATE_INTERLOCKED &&
            fsm.safety != muon::v1::SAFETY_STATE_SAFE_SHUTDOWN) {
          out.allowed = false;
          out.error_code = muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE;
          out.http_status = 409;
          out.reason = "SafetySupervisor is not interlocked";
          return out;
        }
        if (!ctx.hazards_clear) {
          out.allowed = false;
          out.error_code = muon::v1::ERROR_CODE_HAZARD_ACTIVE;
          out.http_status = 409;
          out.reason = "Hazard still active: " + ctx.hazard_summary;
          return out;
        }
      } else if (gid == "fault_cause_cleared") {
        if (fsm.lifecycle != muon::v1::LIFECYCLE_STATE_FAULT) {
          out.allowed = false;
          out.error_code = muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE;
          out.http_status = 409;
          out.reason = "Lifecycle is not in Fault state";
          return out;
        }
        if (!ctx.hazards_clear) {
          out.allowed = false;
          out.error_code = muon::v1::ERROR_CODE_HAZARD_ACTIVE;
          out.http_status = 409;
          out.reason = "Physical hazard still active: " + ctx.hazard_summary;
          return out;
        }
        if (check_request_fields && ctx.any_break_glass_lease) {
          out.allowed = false;
          out.error_code = muon::v1::ERROR_CODE_AUTHORITY_CONFLICT;
          out.http_status = 409;
          out.reason =
              "Active break_glass domain lease must be released before FaultReset";
          return out;
        }
      } else if (gid == "authority_holder_check") {
        if (check_request_fields &&
            fsm.authority != muon::v1::AUTHORITY_KIND_AUTONOMOUS &&
            !fsm.authority_detail.authority_token.empty()) {
          // Strict token check for mutating commands while an explicit operator/maintenance
          // session holds authority (empty token never bypasses held_token!).
          if (ctx.authority_token.empty() ||
              !ControlStatechart::ConstantTimeTokenEquals(
                  ctx.authority_token, fsm.authority_detail.authority_token)) {
            out.allowed = false;
            out.error_code = muon::v1::ERROR_CODE_AUTHORITY_REQUIRED;
            out.http_status = 403;
            out.reason = "Authority token required or mismatched for current holder '" +
                         fsm.authority_detail.principal + "'";
            return out;
          }
        }
      } else if (gid == "authority_conflict_check") {
        if (check_request_fields) {
          if (fsm.authority == muon::v1::AUTHORITY_KIND_BREAK_GLASS &&
              ctx.requested_authority != muon::v1::AUTHORITY_KIND_BREAK_GLASS) {
            out.allowed = false;
            out.error_code = muon::v1::ERROR_CODE_AUTHORITY_CONFLICT;
            out.http_status = 409;
            out.reason =
                "BREAK_GLASS authority must be exited via ReleaseAuthority (latching recovery fault)";
            return out;
          }
          const std::string& held = fsm.authority_detail.authority_token;
          const bool token_match =
              !held.empty() && !ctx.authority_token.empty() &&
              ControlStatechart::ConstantTimeTokenEquals(ctx.authority_token, held);
          const bool maint_escalation =
              (ctx.requested_authority == muon::v1::AUTHORITY_KIND_MAINTENANCE &&
               fsm.authority == muon::v1::AUTHORITY_KIND_OPERATOR &&
               ctx.preempt_existing);
          if (fsm.authority != muon::v1::AUTHORITY_KIND_AUTONOMOUS &&
              ctx.requested_authority != muon::v1::AUTHORITY_KIND_BREAK_GLASS &&
              !token_match && !maint_escalation) {
            out.allowed = false;
            out.error_code = muon::v1::ERROR_CODE_AUTHORITY_CONFLICT;
            out.http_status = 409;
            out.reason = "Control authority already held by '" +
                         fsm.authority_detail.principal + "' (" +
                         ControlStatechart::ToString(fsm.authority) +
                         "); peer takeover requires active token or Maintenance escalation";
            return out;
          }
        }
      } else if (gid == "role_scope_check") {
        if (check_request_fields) {
          if (ctx.requested_authority == muon::v1::AUTHORITY_KIND_UNSPECIFIED) {
            out.allowed = false;
            out.error_code = muon::v1::ERROR_CODE_INVALID_ARGUMENT;
            out.http_status = 400;
            out.reason = "AuthorityKind must not be UNSPECIFIED";
            return out;
          }
          if (ctx.requested_authority == muon::v1::AUTHORITY_KIND_BREAK_GLASS &&
              !ctx.is_local_ipc) {
            out.allowed = false;
            out.error_code = muon::v1::ERROR_CODE_BREAK_GLASS_LOCAL_ONLY;
            out.http_status = 403;
            out.reason =
                "BREAK_GLASS authority is only permitted over local ipc:// peer sockets";
            return out;
          }
          if (ctx.requested_authority == muon::v1::AUTHORITY_KIND_MAINTENANCE) {
            const auto actual_role = ParseRoleKind(ctx.caller_role);
            if (!RoleSatisfies(actual_role, muon::v1::ROLE_KIND_ENGINEER)) {
              out.allowed = false;
              out.error_code = muon::v1::ERROR_CODE_PERMISSION_DENIED;
              out.http_status = 403;
              out.reason = "MAINTENANCE authority requires ROLE_KIND_ENGINEER (caller role='" +
                           ctx.caller_role + "')";
              return out;
            }
          }
          if (!ctx.requested_scopes.empty() && !AreScopesRecognized(ctx.requested_scopes)) {
            out.allowed = false;
            out.error_code = muon::v1::ERROR_CODE_SCOPE_VIOLATION;
            out.http_status = 400;
            out.reason = "Requested authority scope contains unrecognized domain/scope token";
            return out;
          }
        }
      } else if (gid == "maintenance_scope_check") {
        if (check_request_fields &&
            fsm.authority == muon::v1::AUTHORITY_KIND_MAINTENANCE &&
            !fsm.authority_detail.scopes.empty()) {
          if (ctx.target_domain.empty() ||
              !MaintenanceScopeCoversDomain(fsm.authority_detail.scopes, ctx.target_domain)) {
            out.allowed = false;
            out.error_code = muon::v1::ERROR_CODE_SCOPE_VIOLATION;
            out.http_status = 403;
            out.reason = "Domain '" + ctx.target_domain +
                         "' is outside current MAINTENANCE authority scopes";
            return out;
          }
        }
      } else if (gid == "recipe_exists") {
        if (fsm.lifecycle != muon::v1::LIFECYCLE_STATE_IDLE) {
          out.allowed = false;
          out.error_code = muon::v1::ERROR_CODE_RECIPE_ACTIVE;
          out.http_status = 409;
          out.reason = std::string("Recipe already active (lifecycle=") +
                       ControlStatechart::ToString(fsm.lifecycle) + ")";
          return out;
        }
        if (check_request_fields && !ctx.recipe_exists) {
          out.allowed = false;
          out.error_code = muon::v1::ERROR_CODE_NOT_FOUND;
          out.http_status = 404;
          out.reason = "Requested recipe is not approved or registered";
          return out;
        }
      } else if (gid == "bypass_ttl_bounded") {
        if (check_request_fields && ctx.bypass_enable) {
          if (ctx.bypass_ttl_seconds == 0U || ctx.bypass_ttl_seconds > 86400U ||
              ctx.bypass_reason.empty()) {
            out.allowed = false;
            out.error_code = muon::v1::ERROR_CODE_BYPASS_INVALID;
            out.http_status = 400;
            out.reason = "Bypass requires ttl_seconds in (0, 86400] and non-empty reason";
            return out;
          }
        }
      } else if (gid == "bypass_scope_valid") {
        if (check_request_fields && ctx.bypass_enable) {
          if (ctx.bypass_scopes.empty() || ContainsNonBypassableToken(ctx.bypass_scopes) ||
              !AreScopesRecognized(ctx.bypass_scopes)) {
            out.allowed = false;
            out.error_code = muon::v1::ERROR_CODE_BYPASS_INVALID;
            out.http_status = 400;
            out.reason = "Bypass scope is empty, unrecognized, or targets a non-bypassable "
                         "safety hazard";
            return out;
          }
        }
      } else if (gid == "alarm_exists") {
        if (check_request_fields) {
          if (ctx.alarm_id.empty()) {
            out.allowed = false;
            out.error_code = muon::v1::ERROR_CODE_INVALID_ARGUMENT;
            out.http_status = 400;
            out.reason = "alarm_id must not be empty";
            return out;
          }
          if (!ctx.alarm_exists) {
            out.allowed = false;
            out.error_code = muon::v1::ERROR_CODE_NOT_FOUND;
            out.http_status = 404;
            out.reason = "Alarm not found: " + ctx.alarm_id;
            return out;
          }
        }
      } else if (gid == "qc_signoff_valid") {
        if (check_request_fields && ctx.qc_decision.empty()) {
          out.allowed = false;
          out.error_code = muon::v1::ERROR_CODE_INVALID_ARGUMENT;
          out.http_status = 400;
          out.reason = "QC sign-off decision must not be empty";
          return out;
        }
      } else {
        out.allowed = false;
        out.error_code = muon::v1::ERROR_CODE_INTERNAL;
        out.http_status = 500;
        out.reason = "Unrecognized fail-closed guard_id '" + gid + "'";
        return out;
      }
    }

    // 3. Method-specific structural checks
    if (method == "StopRecipe") {
      if (fsm.lifecycle == muon::v1::LIFECYCLE_STATE_IDLE) {
        out.allowed = false;
        out.error_code = muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE;
        out.http_status = 409;
        out.reason = "No active recipe to stop (lifecycle is IDLE)";
        return out;
      }
    } else if (method == "DomainCommand" && check_request_fields) {
      if (ctx.domain_command_has_lease_verb) {
        out.allowed = false;
        out.error_code = muon::v1::ERROR_CODE_PERMISSION_DENIED;
        out.http_status = 403;
        out.reason = "Lease management verbs are forbidden inside DomainCommand.generic";
        return out;
      }
      if (!ctx.domain_equipped) {
        out.allowed = false;
        out.error_code = muon::v1::ERROR_CODE_NOT_FOUND;
        out.http_status = 404;
        out.reason = "Target domain '" + ctx.target_domain +
                     "' is disabled or not equipped in active DeploymentProfile";
        return out;
      }
    }

    // 4. Reject conflicting lifecycle/domain commands while DAQ is in transitional 9-state wait.
    if (IsMutatingLifecycleMethod(method) && IsDaqTransitionalState(ctx.daq_state)) {
      out.allowed = false;
      out.error_code = muon::v1::ERROR_CODE_BUSY_RETRYABLE;
      out.http_status = 409;
      out.reason = "DAQ is currently in transitional state '" + ctx.daq_state +
                   "'; wait for settling";
      return out;
    }

    out.allowed = true;
    out.http_status = 200;
    return out;
  }
};

GuardEvaluator::GuardEvaluator() : impl_(std::make_unique<Impl>()) {}
GuardEvaluator::~GuardEvaluator() = default;

std::vector<muon::v1::ActionCatalogEntry> GuardEvaluator::ListCatalogEntries() const {
  return impl_->entries;
}

GuardDecision GuardEvaluator::Evaluate(std::string_view rpc_method,
                                       const GuardEvaluationContext& ctx) const {
  const auto* entry = impl_->FindEntry(rpc_method);
  if (entry == nullptr) {
    GuardDecision nf{};
    nf.allowed = false;
    nf.error_code = muon::v1::ERROR_CODE_UNKNOWN_METHOD;
    nf.http_status = 404;
    nf.reason = "Unknown InstrumentControlService RPC method: " + std::string(rpc_method);
    return nf;
  }
  return impl_->EvaluateEntry(*entry, ctx, /*check_request_fields=*/true);
}

std::vector<muon::v1::AllowedAction> GuardEvaluator::BuildAllowedActions(
    const StatechartSnapshot& fsm,
    std::string_view daq_state) const {
  GuardEvaluationContext ctx{};
  ctx.fsm = fsm;
  ctx.daq_state = std::string(daq_state);
  ctx.hazards_clear = fsm.active_hazards.empty();
  if (!fsm.active_hazards.empty()) {
    ctx.hazard_summary = fsm.active_hazards.front().key;
  }

  std::vector<muon::v1::AllowedAction> out;
  out.reserve(impl_->entries.size());
  for (const auto& entry : impl_->entries) {
    const GuardDecision dec = impl_->EvaluateEntry(entry, ctx, /*check_request_fields=*/false);
    muon::v1::AllowedAction aa;
    aa.set_verb(entry.spec().verb());
    aa.set_rpc_method(entry.rpc_method());
    aa.set_enabled(dec.allowed);
    aa.set_reason_code(dec.error_code);
    aa.set_reason(dec.allowed ? entry.spec().summary() : dec.reason);
    aa.set_confirmation_level(entry.spec().confirmation_level());
    aa.set_safety_exempt(entry.spec().safety_exempt());
    aa.set_required_role(entry.spec().required_role());
    out.push_back(std::move(aa));
  }
  return out;
}

void GuardEvaluator::FillListActions(const StatechartSnapshot& fsm,
                                     std::string_view daq_state,
                                     muon::v1::ListActionsResponse& out) const {
  out.Clear();
  for (const auto& entry : impl_->entries) {
    *out.add_actions() = entry;
  }
  for (const auto& aa : BuildAllowedActions(fsm, daq_state)) {
    *out.add_current_allowed() = aa;
  }
}

}  // namespace muon::instrument_core
