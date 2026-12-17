#include "muon/instrument/safety_supervisor_service.hh"

#include <algorithm>
#include <cmath>
#include <string>

namespace muon::instrument {

bool SafetySupervisorService::IsNonBypassableScopeToken(std::string_view tok) noexcept {
  return tok == "*" || tok == "all" || tok == "env_internal_extreme_overtemp" ||
         tok == "env_internal_overtemp" || tok == "env_internal_condensation_risk" ||
         tok == "env_internal_sensor_nan" || tok == "gas_overpressure_inlet_closed" ||
         tok == "gas_pressure_sensor_nan" || tok == "hv_channel_tripped" ||
         tok == "hv_local_env_interlock";
}

bool SafetySupervisorService::IsRecognizedBypassScopeToken(std::string_view tok) noexcept {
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

bool SafetySupervisorService::ScopeContains(const std::vector<std::string>& scope,
                                            std::string_view token) noexcept {
  return std::any_of(scope.begin(), scope.end(),
                     [&](const std::string& s) { return s == token; });
}

bool SafetySupervisorService::ScopeCoversHazardKey(const std::vector<std::string>& scope,
                                                   std::string_view key) noexcept {
  for (const auto& tok : scope) {
    if (tok == key) return true;
    if (tok == "vibration" && key == "vibration_internal_acute_shock") return true;
    if (tok == "staleness" && key.size() > 15U && key.substr(0, 9U) == "required_" &&
        key.substr(key.size() - 6U) == "_stale") {
      // Blanket "staleness" bypass must not silently blind safety-critical physical-interlock
      // domains; operators must explicitly name e.g. "required_env_internal_stale" if needed.
      if (key == "required_env_internal_stale" || key == "required_hv_stale" ||
          key == "required_gas_stale") {
        continue;
      }
      return true;
    }
  }
  return false;
}

BypassValidationResult SafetySupervisorService::ValidateBypassRequest(
    const SafetyBypassRequest& req) {
  BypassValidationResult res{};
  if (req.ttl_seconds > 86400U) {
    res.ok = false;
    res.error_code = "TTL_TOO_LARGE";
    res.detail = "maintenance_bypass ttl_seconds must be <= 86400.";
    return res;
  }
  if (req.ttl_seconds == 0U) {
    res.ok = true;
    return res;
  }
  if (req.operator_id.empty()) {
    res.ok = false;
    res.error_code = "OPERATOR_ID_REQUIRED";
    res.detail = "maintenance_bypass requires a non-empty operator_id.";
    return res;
  }
  if (req.scope.empty()) {
    res.ok = false;
    res.error_code = "BYPASS_SCOPE_REQUIRED";
    res.detail =
        "maintenance_bypass requires an explicit non-empty scope list of bypassable hazards/ops.";
    return res;
  }
  for (const auto& tok : req.scope) {
    if (IsNonBypassableScopeToken(tok)) {
      res.ok = false;
      res.error_code = "NON_BYPASSABLE_HAZARD";
      res.detail = "Hazard/scope '" + tok + "' is non-bypassable and cannot be suppressed.";
      return res;
    }
    if (!IsRecognizedBypassScopeToken(tok)) {
      res.ok = false;
      res.error_code = "INVALID_BYPASS_SCOPE";
      res.detail = "Unrecognized maintenance_bypass scope token: '" + tok + "'.";
      return res;
    }
  }
  return res;
}

HazardAssessment SafetySupervisorService::AssessHazards(const StationSnapshot& snap) {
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
    if (!std::isfinite(g.box_pressure_kpa)) {
      add_hazard("gas_pressure_sensor_nan", "non-finite box_pressure_kpa",
                 /*hard=*/false, /*bypassable=*/false);
    } else if (g.pressure_protection_state == "inlet_forced_closed" ||
               g.box_pressure_kpa >= 2.0) {
      add_hazard("gas_overpressure_inlet_closed",
                 "box_pressure_kpa=" + std::to_string(g.box_pressure_kpa),
                 /*hard=*/false, /*bypassable=*/false);
    }
  }
  if (snap.env_internal.configured && snap.env_internal.fresh) {
    const auto& e = snap.env_internal.value;
    if (!std::isfinite(e.temperature_c) || !std::isfinite(e.humidity_rh) ||
        !std::isfinite(e.dewpoint_c)) {
      add_hazard("env_internal_sensor_nan", "non-finite internal env telemetry",
                 /*hard=*/false, /*bypassable=*/false);
    } else if (e.temperature_c >= 65.0) {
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
  // ADR-018 P2-4: unexpected structural tilt shift degrades SafetySupervisor without halting DAQ.
  if (snap.pose.configured && snap.pose.fresh && snap.pose.value.tilt_shifted) {
    a.degraded.push_back("pose:tilt_shifted");
  }
  // Roll up fresh domain-level HEALTH_DEGRADED / HEALTH_FAULT so InstrumentStatus never reports
  // HEALTH_OK with empty degraded_domains while a configured domain is degraded or faulted.
  auto check_domain_health = [&](const auto& view, const char* name) {
    if (!view.configured || !view.fresh) return;
    if (view.value.health == "degraded" || view.value.health == "fault") {
      a.degraded.push_back(std::string(name) + ":" + view.value.health);
    }
  };
  check_domain_health(snap.lv, "lv");
  check_domain_health(snap.hv, "hv");
  check_domain_health(snap.gas, "gas");
  check_domain_health(snap.env_internal, "env_internal");
  check_domain_health(snap.env_external, "env_external");
  check_domain_health(snap.vibration_internal, "vibration_internal");
  check_domain_health(snap.vibration_external, "vibration_external");
  check_domain_health(snap.pose, "pose");
  check_domain_health(snap.context, "regimed");
  check_domain_health(snap.dqm, "dqm");
  return a;
}

bool SafetySupervisorService::IsHazardBypassed(
    const ActiveHazard& h,
    bool maintenance_bypass_active,
    const std::vector<std::string>& maintenance_bypass_scope) noexcept {
  if (!maintenance_bypass_active || !h.bypassable) {
    return false;
  }
  return ScopeCoversHazardKey(maintenance_bypass_scope, h.key);
}

std::optional<ActiveHazard> SafetySupervisorService::SelectEffectiveHazard(
    const HazardAssessment& assessment,
    bool maintenance_bypass_active,
    const std::vector<std::string>& maintenance_bypass_scope) {
  std::optional<ActiveHazard> chosen;
  for (const auto& h : assessment.hazards) {
    if (IsHazardBypassed(h, maintenance_bypass_active, maintenance_bypass_scope)) {
      continue;
    }
    if (!chosen.has_value() || (h.hard_shutdown && !chosen->hard_shutdown) ||
        (!h.bypassable && chosen->bypassable && !chosen->hard_shutdown)) {
      chosen = h;
    }
  }
  return chosen;
}

}  // namespace muon::instrument
