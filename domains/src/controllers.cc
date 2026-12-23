#include "muon/domains/controllers.hh"

#include <algorithm>
#include <cmath>
#include <utility>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <nlohmann/json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::domains {

namespace {

using Json = nlohmann::json;

Json TimestampToJson(const HostTimestamp& ts) {
  return Json{
      {"utc_ns", ts.utc_ns},
      {"mono_ns", ts.mono_ns},
      {"boot_id", ts.boot_id},
      {"uncertainty_ns", ts.uncertainty_ns},
      {"sync_state", ts.sync_state},
  };
}

Json IdentityToJson(const ServiceIdentity& id) {
  Json j = {
      {"domain", id.domain},
      {"instance_id", id.instance_id},
      {"core_git_sha", id.core_git_sha},
      {"contract_version", id.contract_version},
      {"capabilities", id.capabilities},
  };
  if (!id.target_id.empty()) {
    j["target_id"] = id.target_id;
  }
  return j;
}

double WrapAngleDeg180(double deg) noexcept {
  while (deg > 180.0) deg -= 360.0;
  while (deg < -180.0) deg += 360.0;
  return deg;
}

}  // namespace

// ============================================================================
// 1. LvController
// ============================================================================

LvController::LvController(std::string instance_id, std::string target_id) {
  identity_.domain = "lv";
  identity_.instance_id = std::move(instance_id);
  identity_.target_id = std::move(target_id);
  identity_.capabilities = {
      "rail_switching",
      "protected_host_comms_rails",
      "per_rail_vi_telemetry",
      "safe_standby",
      "abort",
  };

  rails_ = {
      {"ipc", "Host Industrial PC", true, true, 12.0, 1.2, 12.0, 1.2},
      {"comms", "Switch & RS-485 Gateways", true, true, 12.0, 0.4, 12.0, 0.4},
      {"sensors", "Environmental & Attitude Sensors", false, true, 12.0, 0.15, 12.0, 0.15},
      {"hv_supply", "High-Voltage Module Supply", false, false, 12.0, 0.8, 0.0, 0.0},
      {"daq", "DAQ Readout Master", false, false, 12.0, 1.0, 0.0, 0.0},
      {"fec_top", "Top Micromegas FEC", false, false, 12.0, 1.1, 0.0, 0.0},
      {"fec_mid", "Middle Micromegas FEC", false, false, 12.0, 0.9, 0.0, 0.0},
      {"fec_bot", "Bottom Micromegas FEC", false, false, 12.0, 0.9, 0.0, 0.0},
      {"aux", "Battery / Auxiliary Rail", false, false, 12.0, 0.3, 0.0, 0.0},
      {"ext", "Expansion Payload Rail", false, false, 12.0, 1.4, 0.0, 0.0},
  };
  observed_at_ = MakeCurrentHostTimestamp();
}

void LvController::AdoptHardwareState(const LvPlantInputs& plant_in) {
  if (!plant_in.has_measurements) return;
  for (std::size_t i = 0; i < rails_.size() && i < kRailCount; ++i) {
    rails_[i].enabled = rails_[i].protected_on ? true : plant_in.enabled[i];
    rails_[i].voltage_v = plant_in.voltage_v[i];
    rails_[i].current_a = plant_in.current_a[i];
  }
}

bool LvController::SetRail(std::string_view rail_id,
                           bool enabled,
                           std::string& error_code,
                           std::string& error_msg) {
  for (auto& rail : rails_) {
    if (rail.rail_id == rail_id) {
      if (!enabled && rail.protected_on) {
        error_code = "PROTECTED_RAIL_IMMUTABLE";
        error_msg = "rail '" + rail.rail_id + "' is protected_on and cannot be disabled";
        return false;
      }
      rail.enabled = enabled;
      rail.voltage_v = enabled ? rail.nominal_voltage_v : 0.0;
      rail.current_a = enabled ? rail.nominal_current_a : 0.0;
      return true;
    }
  }
  error_code = "UNKNOWN_RAIL";
  error_msg = "unknown rail_id '" + std::string(rail_id) + "'";
  return false;
}

void LvController::SafeStandby() {
  for (auto& rail : rails_) {
    if (rail.protected_on) {
      rail.enabled = true;
      rail.voltage_v = rail.nominal_voltage_v;
      rail.current_a = rail.nominal_current_a;
    } else {
      rail.enabled = false;
      rail.voltage_v = 0.0;
      rail.current_a = 0.0;
    }
  }
}

void LvController::Abort() {
  // Even on emergency Abort, ipc and comms remain powered so host/telemetry stays reachable!
  SafeStandby();
}

LvPlantOutputs LvController::Step(double /*dt_s*/, const LvPlantInputs* plant_in) {
  observed_at_ = MakeCurrentHostTimestamp(plant_in ? plant_in->observed_utc_ns : 0U);
  alarms_.clear();
  health_ = DomainHealth::kOk;

  LvPlantOutputs out{};
  for (std::size_t i = 0; i < rails_.size(); ++i) {
    auto& r = rails_[i];
    if (r.protected_on) {
      r.enabled = true;
    }
    if (plant_in != nullptr && plant_in->has_measurements) {
      if (!r.protected_on) {
        r.enabled = plant_in->enabled[i];
      }
      r.voltage_v = plant_in->voltage_v[i];
      r.current_a = plant_in->current_a[i];
      if (r.enabled && r.voltage_v < r.nominal_voltage_v * 0.8) {
        health_ = DomainHealth::kDegraded;
        alarms_.push_back(AlarmRecord{
            "lv-uv-" + r.rail_id,
            DomainHealth::kDegraded,
            "LV_UNDERVOLTAGE",
            "Rail " + r.rail_id + " undervoltage",
            observed_at_,
            false,
            false,
        });
      }
    } else {
      r.voltage_v = r.enabled ? r.nominal_voltage_v : 0.0;
      r.current_a = r.enabled ? r.nominal_current_a : 0.0;
    }
    out.coil_enable[i] = r.enabled;
  }
  return out;
}

LvPlantOutputs LvController::CurrentPlantOutputs() const noexcept {
  LvPlantOutputs out{};
  for (std::size_t i = 0; i < rails_.size() && i < kRailCount; ++i) {
    out.coil_enable[i] = rails_[i].protected_on ? true : rails_[i].enabled;
  }
  return out;
}

const LvRailState* LvController::FindRail(std::string_view rail_id) const noexcept {
  for (const auto& r : rails_) {
    if (r.rail_id == rail_id) return &r;
  }
  return nullptr;
}

std::string LvController::state_summary() const {
  std::size_t payload_on = 0U;
  for (const auto& r : rails_) {
    if (!r.protected_on && r.enabled) ++payload_on;
  }
  return (payload_on > 0U) ? "payload_powered" : "standby_protected_only";
}

std::string LvController::ToContractJsonString() const {
  Json rails_arr = Json::array();
  for (const auto& r : rails_) {
    rails_arr.push_back(Json{
        {"rail_id", r.rail_id},
        {"label", r.label},
        {"protected_on", r.protected_on},
        {"enabled", r.enabled},
        {"voltage_v", r.voltage_v},
        {"current_a", r.current_a},
    });
  }
  const Json doc = {
      {"identity", IdentityToJson(identity_)},
      {"health", ToString(health_)},
      {"observed_at", TimestampToJson(observed_at_)},
      {"rails", std::move(rails_arr)},
  };
  return doc.dump();
}

// ============================================================================
// 2. HvController
// ============================================================================

HvController::HvController(std::string instance_id, std::string target_id) {
  identity_.domain = "hv";
  identity_.instance_id = std::move(instance_id);
  identity_.target_id = std::move(target_id);
  identity_.capabilities = {
      "4ch_mesh_drift_bias",
      "controlled_dv_dt_ramp",
      "nanoamp_overcurrent_trip",
      "local_env_condensation_overtemp_interlock",
      "safe_standby",
      "abort",
  };

  channels_ = {
      {"mesh_top", "mesh", "off", 0.0, 0.0, 0.0, 20.0, 50.0, 1000.0, true, false},
      {"mesh_mid", "mesh", "off", 0.0, 0.0, 0.0, 20.0, 50.0, 1000.0, true, false},
      {"mesh_bot", "mesh", "off", 0.0, 0.0, 0.0, 20.0, 50.0, 1000.0, true, false},
      {"drift", "drift", "off", 0.0, 0.0, 0.0, 25.0, 50.0, 1500.0, true, false},
  };
  observed_at_ = MakeCurrentHostTimestamp();
}

bool HvController::SetChannel(std::string_view channel_id,
                              const HvChannelConfigUpdate& update,
                              std::string& error_code,
                              std::string& error_msg) {
  for (std::size_t i = 0; i < channels_.size(); ++i) {
    auto& ch = channels_[i];
    if (ch.channel_id == channel_id) {
      if (ch.tripped) {
        error_code = "HV_CHANNEL_TRIPPED";
        error_msg = "channel '" + ch.channel_id + "' is tripped; clear_trip required first";
        return false;
      }
      if (update.setpoint_v.has_value()) {
        if (!std::isfinite(*update.setpoint_v) || *update.setpoint_v < 0.0 ||
            *update.setpoint_v > 2500.0) {
          error_code = "INVALID_SETPOINT";
          error_msg = "setpoint_v must be finite and in [0, 2500] V";
          return false;
        }
        if (local_env_interlocked_ && *update.setpoint_v > 0.0) {
          error_code = "HV_LOCAL_ENV_INTERLOCKED";
          error_msg = "HV local environmental interlock active (" + local_env_interlock_reason_ +
                      "); clear_trip required after environment returns to safe range";
          return false;
        }
        if (emergency_cut_latched_ && *update.setpoint_v > 0.0) {
          error_code = "HV_EMERGENCY_CUT_LATCHED";
          error_msg = "HV emergency cut is latched; clear_trip required before energizing";
          return false;
        }
        ch.setpoint_v = *update.setpoint_v;
      }
      if (update.ramp_up_v_per_s.has_value()) {
        if (!std::isfinite(*update.ramp_up_v_per_s) || *update.ramp_up_v_per_s < 0.1 ||
            *update.ramp_up_v_per_s > 500.0) {
          error_code = "INVALID_RAMP_RATE";
          error_msg = "ramp_up_v_per_s must be finite and in [0.1, 500]";
          return false;
        }
        ch.ramp_up_v_per_s = *update.ramp_up_v_per_s;
      }
      if (update.ramp_down_v_per_s.has_value()) {
        if (!std::isfinite(*update.ramp_down_v_per_s) || *update.ramp_down_v_per_s < 0.1 ||
            *update.ramp_down_v_per_s > 1000.0) {
          error_code = "INVALID_RAMP_RATE";
          error_msg = "ramp_down_v_per_s must be finite and in [0.1, 1000]";
          return false;
        }
        ch.ramp_down_v_per_s = *update.ramp_down_v_per_s;
      }
      if (update.current_limit_na.has_value()) {
        if (!std::isfinite(*update.current_limit_na) || *update.current_limit_na < 0.0) {
          error_code = "INVALID_CURRENT_LIMIT";
          error_msg = "current_limit_na must be finite and >= 0";
          return false;
        }
        ch.current_limit_na = *update.current_limit_na;
      }
      if (update.current_limit_enabled.has_value()) {
        ch.current_limit_enabled = *update.current_limit_enabled;
      }
      RecomputeHealthAndState(i);
      return true;
    }
  }
  error_code = "UNKNOWN_CHANNEL";
  error_msg = "unknown HV channel_id '" + std::string(channel_id) + "'";
  return false;
}

bool HvController::ClearTrip(std::string_view channel_id_or_all,
                             std::string& error_code,
                             std::string& error_msg) {
  bool matched = false;
  for (std::size_t i = 0; i < channels_.size(); ++i) {
    if (channel_id_or_all == "all" || channel_id_or_all.empty() ||
        channels_[i].channel_id == channel_id_or_all) {
      matched = true;
      channels_[i].tripped = false;
      channels_[i].setpoint_v = 0.0;
      channels_[i].current_na = 0.0;
      RecomputeHealthAndState(i);
    }
  }
  if (!matched) {
    error_code = "UNKNOWN_CHANNEL";
    error_msg = "unknown HV channel_id '" + std::string(channel_id_or_all) + "'";
    return false;
  }
  if (local_env_interlocked_) {
    if (local_env_fault_active_) {
      error_code = "HV_LOCAL_ENV_HAZARD_ACTIVE";
      error_msg = "cannot clear HV local environmental interlock while hazard (" +
                  local_env_interlock_reason_ + ") is still active";
      return false;
    }
    local_env_interlocked_ = false;
    local_env_interlock_reason_.clear();
  }
  emergency_cut_latched_ = false;
  alarms_.clear();
  health_ = DomainHealth::kOk;
  for (const auto& ch : channels_) {
    if (ch.tripped) {
      health_ = DomainHealth::kFault;
    }
  }
  return true;
}

void HvController::SetLocalEnvLimits(double overtemp_c,
                                     double extreme_overtemp_c,
                                     double max_rh,
                                     double min_dewpoint_margin_c) noexcept {
  local_overtemp_c_ = overtemp_c;
  local_extreme_overtemp_c_ = extreme_overtemp_c;
  local_max_rh_ = max_rh;
  local_min_dewpoint_margin_c_ = min_dewpoint_margin_c;
}

void HvController::AdoptHardwareConfig(const HvPlantOutputs& hw_cfg) {
  for (std::size_t i = 0; i < channels_.size() && i < kChannelCount; ++i) {
    auto& ch = channels_[i];
    if (std::isfinite(hw_cfg.setpoint_v[i]) && hw_cfg.setpoint_v[i] >= 0.0 &&
        hw_cfg.setpoint_v[i] <= 2500.0) {
      ch.setpoint_v = hw_cfg.power_enable[i] ? hw_cfg.setpoint_v[i] : 0.0;
    }
    if (std::isfinite(hw_cfg.ramp_up_v_per_s[i]) && hw_cfg.ramp_up_v_per_s[i] >= 0.1 &&
        hw_cfg.ramp_up_v_per_s[i] <= 500.0) {
      ch.ramp_up_v_per_s = hw_cfg.ramp_up_v_per_s[i];
    }
    if (std::isfinite(hw_cfg.ramp_down_v_per_s[i]) && hw_cfg.ramp_down_v_per_s[i] >= 0.1 &&
        hw_cfg.ramp_down_v_per_s[i] <= 1000.0) {
      ch.ramp_down_v_per_s = hw_cfg.ramp_down_v_per_s[i];
    }
    if (std::isfinite(hw_cfg.current_limit_na[i]) && hw_cfg.current_limit_na[i] >= 0.0) {
      ch.current_limit_na = hw_cfg.current_limit_na[i];
    }
    ch.current_limit_enabled = hw_cfg.current_limit_enabled[i];
    RecomputeHealthAndState(i);
  }
}

void HvController::SafeStandby() {
  emergency_cut_latched_ = false;
  for (std::size_t i = 0; i < channels_.size(); ++i) {
    auto& ch = channels_[i];
    ch.setpoint_v = 0.0;
    if (!ch.tripped) {
      ch.state = (ch.voltage_v > 0.05) ? "ramping_down" : "off";
    }
  }
}

void HvController::Abort() {
  emergency_cut_latched_ = true;
  for (auto& ch : channels_) {
    ch.setpoint_v = 0.0;
    ch.voltage_v = 0.0;
    ch.current_na = 0.0;
    if (!ch.tripped) {
      ch.state = "off";
    }
  }
}

void HvController::RecomputeHealthAndState(std::size_t idx) {
  auto& ch = channels_[idx];
  if (ch.tripped) {
    ch.state = "tripped";
    return;
  }
  constexpr double kZeroEpsV = 0.05;
  // Real Gen-1 HV modules exhibit up to ~5-8 V static analog readback offset at 870-975 V (~0.9%);
  // once |dV| <= 0.5 V across >= 3 consecutive polls within 1.2% (min 10 V), classify as settled "on".
  const double tight_tol_v = std::max(kZeroEpsV, std::min(5.0, ch.setpoint_v * 0.005));
  const double settled_tol_v = std::max(10.0, ch.setpoint_v * 0.012);
  const double settle_tol_v =
      (idx < stable_v_ticks_.size() && stable_v_ticks_[idx] >= 3U && ch.setpoint_v > kZeroEpsV)
          ? settled_tol_v
          : tight_tol_v;
  if (ch.setpoint_v <= kZeroEpsV && ch.voltage_v <= kZeroEpsV) {
    ch.state = "off";
  } else if (ch.voltage_v + settle_tol_v < ch.setpoint_v) {
    ch.state = "ramping_up";
  } else if (ch.voltage_v > ch.setpoint_v + settle_tol_v) {
    ch.state = "ramping_down";
  } else {
    ch.state = "on";
  }
}

HvPlantOutputs HvController::CurrentPlantOutputs() const noexcept {
  HvPlantOutputs out{};
  out.emergency_zero_cut = emergency_cut_latched_;
  for (std::size_t i = 0; i < channels_.size(); ++i) {
    const auto& ch = channels_[i];
    out.power_enable[i] =
        (!ch.tripped && !emergency_cut_latched_ && (ch.setpoint_v > 0.0 || ch.voltage_v > 0.05));
    out.setpoint_v[i] = ch.setpoint_v;
    out.ramp_up_v_per_s[i] = ch.ramp_up_v_per_s;
    out.ramp_down_v_per_s[i] = ch.ramp_down_v_per_s;
    out.current_limit_na[i] = ch.current_limit_na;
    out.current_limit_enabled[i] = ch.current_limit_enabled;
  }
  return out;
}

HvPlantOutputs HvController::Step(double dt_s, const HvPlantInputs* plant_in) {
  const double step_s = std::max(0.0, dt_s);
  observed_at_ = MakeCurrentHostTimestamp(plant_in ? plant_in->observed_utc_ns : 0U);

  // Domain-local autonomous condensation/overtemperature interlock (P0-4 / future MCU firmware).
  if (plant_in != nullptr && plant_in->has_local_env) {
    const double t_c = plant_in->local_temp_c;
    const double raw_rh = plant_in->local_humidity_rh;
    std::string env_reason;
    bool extreme_cut = false;
    double rh = 0.0;
    double margin_c = 0.0;
    if (!std::isfinite(t_c) || !std::isfinite(raw_rh)) {
      env_reason = "local_env_sensor_nan";
    } else {
      rh = std::clamp(raw_rh, 0.0, 100.0);
      const double dew_c = EnvController::ComputeMagnusDewpointC(t_c, rh);
      margin_c = t_c - dew_c;
      if (!std::isfinite(dew_c) || !std::isfinite(margin_c)) {
        env_reason = "local_env_sensor_nan";
      } else if (t_c >= local_extreme_overtemp_c_) {
        env_reason = "local_extreme_overtemp";
        extreme_cut = true;
      } else if (t_c >= local_overtemp_c_) {
        env_reason = "local_overtemp";
      } else if (rh >= local_max_rh_ || margin_c < local_min_dewpoint_margin_c_) {
        env_reason = "local_condensation_risk";
      }
    }

    local_env_fault_active_ = !env_reason.empty();
    if (local_env_fault_active_) {
      const bool newly_latched =
          !local_env_interlocked_ || (extreme_cut && !emergency_cut_latched_);
      local_env_interlocked_ = true;
      local_env_interlock_reason_ = env_reason;
      if (extreme_cut) {
        emergency_cut_latched_ = true;
      }
      for (auto& ch : channels_) {
        ch.setpoint_v = 0.0;
        if (extreme_cut) {
          ch.voltage_v = 0.0;
          ch.current_na = 0.0;
        }
      }
      if (newly_latched) {
        alarms_.push_back(AlarmRecord{
            "hv-local-env-interlock",
            DomainHealth::kFault,
            extreme_cut ? "HV_LOCAL_EXTREME_OVERTEMP" : "HV_LOCAL_ENV_INTERLOCK",
            "HV autonomous local cutoff triggered (" + env_reason + ", T=" + std::to_string(t_c) +
                " C, RH=" + std::to_string(rh) + "%, margin=" + std::to_string(margin_c) + " C)",
            observed_at_,
            true,
            false,
        });
      }
    }
  }

  HvPlantOutputs out{};
  out.emergency_zero_cut = emergency_cut_latched_;

  for (std::size_t i = 0; i < channels_.size(); ++i) {
    auto& ch = channels_[i];

    if (plant_in != nullptr && plant_in->use_measured_current) {
      ch.current_na = plant_in->current_na[i];
    }

    const bool hw_trip = (plant_in != nullptr && plant_in->hw_tripped[i]);
    const bool sw_trip = (ch.current_limit_enabled && ch.current_na > ch.current_limit_na);
    if (!ch.tripped && (hw_trip || sw_trip)) {
      ch.tripped = true;
      ch.state = "tripped";
      ch.setpoint_v = 0.0;
      ch.voltage_v = 0.0;
      alarms_.push_back(AlarmRecord{
          "hv-trip-" + ch.channel_id,
          DomainHealth::kFault,
          "HV_OVERCURRENT_TRIP",
          "HV channel '" + ch.channel_id + "' exceeded current limit (" +
              std::to_string(ch.current_na) + " nA > " + std::to_string(ch.current_limit_na) +
              " nA)",
          observed_at_,
          true,
          false,
      });
    }

    if (!ch.tripped) {
      if (plant_in != nullptr && plant_in->use_measured_voltage && !emergency_cut_latched_) {
        const double next_v = plant_in->voltage_v[i];
        if (std::abs(next_v - prev_measured_v_[i]) <= 0.5) {
          if (stable_v_ticks_[i] < 100U) ++stable_v_ticks_[i];
        } else {
          stable_v_ticks_[i] = 0U;
        }
        prev_measured_v_[i] = next_v;
        ch.voltage_v = next_v;
      } else if (emergency_cut_latched_) {
        ch.voltage_v = 0.0;
      } else if (step_s > 0.0) {
        if (ch.voltage_v < ch.setpoint_v) {
          ch.voltage_v = std::min(ch.setpoint_v, ch.voltage_v + ch.ramp_up_v_per_s * step_s);
        } else if (ch.voltage_v > ch.setpoint_v) {
          ch.voltage_v = std::max(ch.setpoint_v, ch.voltage_v - ch.ramp_down_v_per_s * step_s);
        }
      }
      if (ch.setpoint_v == 0.0 && ch.voltage_v < 1e-4) {
        ch.voltage_v = 0.0;
      }
      if (plant_in == nullptr || !plant_in->use_measured_current) {
        // Simulated leakage current (~0.05 nA / V) when no external current is injected.
        ch.current_na = (ch.voltage_v > 0.0) ? (ch.voltage_v * 0.05) : 0.0;
      }
    }

    RecomputeHealthAndState(i);

    out.power_enable[i] = (!ch.tripped && (ch.setpoint_v > 0.0 || ch.voltage_v > 0.05));
    out.setpoint_v[i] = ch.setpoint_v;
    out.ramp_up_v_per_s[i] = ch.ramp_up_v_per_s;
    out.ramp_down_v_per_s[i] = ch.ramp_down_v_per_s;
    out.current_limit_na[i] = ch.current_limit_na;
    out.current_limit_enabled[i] = ch.current_limit_enabled;
  }

  health_ = local_env_interlocked_ ? DomainHealth::kFault : DomainHealth::kOk;
  for (const auto& ch : channels_) {
    if (ch.tripped) {
      health_ = DomainHealth::kFault;
      break;
    }
  }
  return out;
}

const HvChannelState* HvController::FindChannel(std::string_view channel_id) const noexcept {
  for (const auto& ch : channels_) {
    if (ch.channel_id == channel_id) return &ch;
  }
  return nullptr;
}

std::string HvController::state_summary() const {
  bool any_trip = false;
  bool any_ramp_down = false;
  bool any_ramp_up = false;
  bool any_on = false;
  for (const auto& ch : channels_) {
    if (ch.state == "tripped") any_trip = true;
    else if (ch.state == "ramping_down") any_ramp_down = true;
    else if (ch.state == "ramping_up") any_ramp_up = true;
    else if (ch.state == "on") any_on = true;
  }
  if (any_trip) return "tripped";
  if (any_ramp_down) return "ramping_down";
  if (any_ramp_up) return "ramping_up";
  if (any_on) return "on";
  return "off";
}

std::string HvController::ToContractJsonString() const {
  Json ch_arr = Json::array();
  for (const auto& ch : channels_) {
    ch_arr.push_back(Json{
        {"channel_id", ch.channel_id},
        {"role", ch.role},
        {"state", ch.state},
        {"setpoint_v", ch.setpoint_v},
        {"voltage_v", ch.voltage_v},
        {"current_na", ch.current_na},
        {"ramp_up_v_per_s", ch.ramp_up_v_per_s},
        {"ramp_down_v_per_s", ch.ramp_down_v_per_s},
        {"current_limit_na", ch.current_limit_na},
        {"current_limit_enabled", ch.current_limit_enabled},
        {"tripped", ch.tripped},
    });
  }
  const Json doc = {
      {"identity", IdentityToJson(identity_)},
      {"health", ToString(health_)},
      {"observed_at", TimestampToJson(observed_at_)},
      {"local_env_interlocked", local_env_interlocked_},
      {"local_env_interlock_reason", local_env_interlock_reason_},
      {"channels", std::move(ch_arr)},
  };
  return doc.dump();
}

// ============================================================================
// 3. GasController
// ============================================================================

GasController::GasController(std::string instance_id, std::string target_id) {
  identity_.domain = "gas";
  identity_.instance_id = std::move(instance_id);
  identity_.target_id = std::move(target_id);
  identity_.capabilities = {
      "unified_mfc_usrio_loop",
      "auto_cycle_duty_saving",
      "valve_lead_lag_3s",
      "overpressure_autonomous_relief",
      "safe_standby",
      "abort",
  };
  observed_at_ = MakeCurrentHostTimestamp();
}

void GasController::ApplyFlowDemandEdge(bool want_flow) {
  if (want_flow == desired_flow_on_) {
    return;
  }
  desired_flow_on_ = want_flow;
  if (want_flow) {
    // Lead on open: open outlet valve IMMEDIATELY, wait 3.0 s before opening MFC!
    close_lag_remaining_s_ = 0.0;
    if (!cmd_outlet_valve_open_) {
      cmd_outlet_valve_open_ = true;
      cmd_mfc_open_ = false;
      open_lead_remaining_s_ = kValveLeadLagSeconds;
    } else if (!cmd_mfc_open_) {
      open_lead_remaining_s_ = kValveLeadLagSeconds;
    }
  } else {
    // Lag on close: close MFC IMMEDIATELY, wait 3.0 s before closing outlet valve!
    open_lead_remaining_s_ = 0.0;
    cmd_mfc_open_ = false;
    if (cmd_outlet_valve_open_) {
      close_lag_remaining_s_ = kValveLeadLagSeconds;
    }
  }
  EvaluatePressureProtection();
}

bool GasController::SetMode(std::string_view mode,
                            std::optional<double> cycle_on_minutes,
                            std::optional<double> cycle_off_minutes,
                            std::string& error_code,
                            std::string& error_msg) {
  if (mode != "continuous" && mode != "auto_cycle" && mode != "closed" && mode != "purge") {
    error_code = "INVALID_GAS_MODE";
    error_msg = "unsupported gas mode '" + std::string(mode) + "'";
    return false;
  }
  if (cycle_on_minutes.has_value()) {
    if (*cycle_on_minutes <= 0.0 || !std::isfinite(*cycle_on_minutes)) {
      error_code = "INVALID_CYCLE_MINUTES";
      error_msg = "cycle_on_minutes must be > 0";
      return false;
    }
    cycle_on_minutes_ = *cycle_on_minutes;
  }
  if (cycle_off_minutes.has_value()) {
    if (*cycle_off_minutes <= 0.0 || !std::isfinite(*cycle_off_minutes)) {
      error_code = "INVALID_CYCLE_MINUTES";
      error_msg = "cycle_off_minutes must be > 0";
      return false;
    }
    cycle_off_minutes_ = *cycle_off_minutes;
  }

  mode_ = std::string(mode);
  if (mode_ == "purge" && flow_set_sccm_ < 100.0) {
    flow_set_sccm_ = 100.0;
  }

  if (mode_ == "continuous" || mode_ == "purge") {
    cycle_remaining_s_ = 0.0;
    ApplyFlowDemandEdge(flow_set_sccm_ > 0.0);
  } else if (mode_ == "closed") {
    cycle_remaining_s_ = 0.0;
    ApplyFlowDemandEdge(false);
  } else if (mode_ == "auto_cycle") {
    auto_phase_on_ = true;
    cycle_remaining_s_ = cycle_on_minutes_ * 60.0;
    ApplyFlowDemandEdge(flow_set_sccm_ > 0.0);
  }
  return true;
}

bool GasController::SetFlow(double flow_set_sccm,
                            std::string& error_code,
                            std::string& error_msg) {
  if (!std::isfinite(flow_set_sccm) || flow_set_sccm < 0.0) {
    error_code = "INVALID_FLOW_SETPOINT";
    error_msg = "flow_set_sccm must be >= 0";
    return false;
  }
  flow_set_sccm_ = flow_set_sccm;
  if (mode_ == "continuous" || mode_ == "purge" || (mode_ == "auto_cycle" && auto_phase_on_)) {
    ApplyFlowDemandEdge(flow_set_sccm_ > 0.0);
  }
  return true;
}

void GasController::SafeStandby() {
  mode_ = "closed";
  cycle_remaining_s_ = 0.0;
  ApplyFlowDemandEdge(false);
}

void GasController::Abort() {
  mode_ = "closed";
  cycle_remaining_s_ = 0.0;
  desired_flow_on_ = false;
  open_lead_remaining_s_ = 0.0;
  close_lag_remaining_s_ = 0.0;
  cmd_mfc_open_ = false;
  cmd_outlet_valve_open_ = true;  // Safe over-pressure relief posture on emergency abort!
  EvaluatePressureProtection();
}

void GasController::AdoptHardwareState(const GasPlantInputs& plant_in) {
  if (!plant_in.has_actuator_feedback) return;
  if (std::isfinite(plant_in.hw_flow_set_sccm) && plant_in.hw_flow_set_sccm >= 0.0) {
    flow_set_sccm_ = plant_in.hw_flow_set_sccm;
  }
  cmd_mfc_open_ = plant_in.hw_mfc_open;
  cmd_outlet_valve_open_ = plant_in.hw_outlet_valve_open;
  mfc_open_ = plant_in.hw_mfc_open;
  outlet_valve_open_ = plant_in.hw_outlet_valve_open;
  desired_flow_on_ = (plant_in.hw_mfc_open || plant_in.hw_outlet_valve_open);
  mode_ = desired_flow_on_ ? "continuous" : "closed";
  open_lead_remaining_s_ = 0.0;
  close_lag_remaining_s_ = 0.0;
}

void GasController::EvaluatePressureProtection() {
  alarms_.clear();
  mfc_open_ = cmd_mfc_open_;
  outlet_valve_open_ = cmd_outlet_valve_open_;

  if (box_pressure_kpa_ >= 2.0) {
    pressure_protection_state_ = "inlet_forced_closed";
    mfc_open_ = false;
    outlet_valve_open_ = true;
    health_ = DomainHealth::kFault;
    alarms_.push_back(AlarmRecord{
        "gas-overpressure-critical",
        DomainHealth::kFault,
        "GAS_INLET_FORCED_CLOSED",
        "Box pressure >= 2.0 kPa; inlet MFC forced closed and outlet relief forced open",
        observed_at_,
        false,
        false,
    });
  } else if (box_pressure_kpa_ >= 1.0) {
    pressure_protection_state_ = "relief_valve_forced_open";
    outlet_valve_open_ = true;
    health_ = DomainHealth::kDegraded;
    alarms_.push_back(AlarmRecord{
        "gas-overpressure-relief",
        DomainHealth::kDegraded,
        "GAS_RELIEF_VALVE_FORCED_OPEN",
        "Box pressure >= 1.0 kPa; outlet relief valve forced open",
        observed_at_,
        false,
        false,
    });
  } else if (box_pressure_kpa_ >= 0.5) {
    pressure_protection_state_ = "warn_high";
    health_ = DomainHealth::kDegraded;
    alarms_.push_back(AlarmRecord{
        "gas-overpressure-warn",
        DomainHealth::kDegraded,
        "GAS_PRESSURE_WARN_HIGH",
        "Box pressure >= 0.5 kPa high warning",
        observed_at_,
        false,
        false,
    });
  } else {
    pressure_protection_state_ = "normal";
    health_ = DomainHealth::kOk;
  }
  if (pressure_sensor_fault_) {
    if (health_ == DomainHealth::kOk) {
      health_ = DomainHealth::kDegraded;
    }
    alarms_.push_back(AlarmRecord{
        "gas-pressure-sensor-loop",
        DomainHealth::kDegraded,
        "GAS_PRESSURE_SENSOR_FAULT",
        "Gas box pressure 4-20 mA sensor loop open or unpowered (< 3.5 mA)",
        observed_at_,
        false,
        false,
    });
  }
}

GasPlantOutputs GasController::Step(double dt_s, const GasPlantInputs* plant_in) {
  const double step_s = std::max(0.0, dt_s);
  observed_at_ = MakeCurrentHostTimestamp(plant_in ? plant_in->observed_utc_ns : 0U);

  auto advance_valve_timers = [this](double d) {
    if (desired_flow_on_) {
      if (cmd_outlet_valve_open_ && !cmd_mfc_open_) {
        open_lead_remaining_s_ = std::max(0.0, open_lead_remaining_s_ - d);
        if (open_lead_remaining_s_ <= 1e-9) {
          open_lead_remaining_s_ = 0.0;
          cmd_mfc_open_ = true;
        }
      }
    } else {
      if (!cmd_mfc_open_ && cmd_outlet_valve_open_ && close_lag_remaining_s_ > 0.0) {
        close_lag_remaining_s_ = std::max(0.0, close_lag_remaining_s_ - d);
        if (close_lag_remaining_s_ <= 1e-9) {
          close_lag_remaining_s_ = 0.0;
          cmd_outlet_valve_open_ = false;
        }
      }
    }
  };

  if (mode_ == "auto_cycle" && step_s > 0.0) {
    double rem_step = step_s;
    while (rem_step > 0.0) {
      if (rem_step < cycle_remaining_s_) {
        cycle_remaining_s_ -= rem_step;
        advance_valve_timers(rem_step);
        rem_step = 0.0;
      } else {
        const double consumed = cycle_remaining_s_;
        advance_valve_timers(consumed);
        rem_step -= consumed;
        auto_phase_on_ = !auto_phase_on_;
        cycle_remaining_s_ = (auto_phase_on_ ? cycle_on_minutes_ : cycle_off_minutes_) * 60.0;
        ApplyFlowDemandEdge(auto_phase_on_ && flow_set_sccm_ > 0.0);
        if (cycle_remaining_s_ <= 0.0) break;
      }
    }
  } else if (step_s > 0.0) {
    advance_valve_timers(step_s);
  }

  if (plant_in != nullptr && plant_in->has_measurements) {
    box_pressure_kpa_ = plant_in->box_pressure_kpa;
    pressure_sensor_fault_ = plant_in->pressure_sensor_fault;
  } else {
    pressure_sensor_fault_ = false;
  }

  EvaluatePressureProtection();

  if (plant_in != nullptr && plant_in->has_measurements) {
    flow_in_sccm_ = std::max(0.0, plant_in->flow_in_sccm);
    flow_out_sccm_ = std::max(0.0, plant_in->flow_out_sccm);
    if (plant_in->flow_sum_sccm >= 0.0) {
      flow_sum_sccm_ = plant_in->flow_sum_sccm;
    } else if (step_s > 0.0) {
      flow_sum_sccm_ += flow_in_sccm_ * (step_s / 60.0);
    }
  } else {
    flow_in_sccm_ = mfc_open_ ? flow_set_sccm_ : 0.0;
    flow_out_sccm_ = (mfc_open_ && outlet_valve_open_) ? (flow_set_sccm_ * 0.98) : 0.0;
    if (step_s > 0.0) {
      flow_sum_sccm_ += flow_in_sccm_ * (step_s / 60.0);
    }
  }
  flow_leak_diff_sccm_ = flow_in_sccm_ - flow_out_sccm_;

  GasPlantOutputs out{};
  out.mfc_open = mfc_open_;
  out.outlet_valve_open = outlet_valve_open_;
  out.flow_set_sccm = flow_set_sccm_;
  return out;
}

GasPlantOutputs GasController::CurrentPlantOutputs() const noexcept {
  return GasPlantOutputs{mfc_open_, outlet_valve_open_, flow_set_sccm_};
}

std::string GasController::ToContractJsonString() const {
  const Json doc = {
      {"identity", IdentityToJson(identity_)},
      {"health", ToString(health_)},
      {"observed_at", TimestampToJson(observed_at_)},
      {"mode", mode_},
      {"flow_in_sccm", flow_in_sccm_},
      {"flow_set_sccm", flow_set_sccm_},
      {"flow_out_sccm", flow_out_sccm_},
      {"flow_leak_diff_sccm", flow_leak_diff_sccm_},
      {"flow_sum_sccm", flow_sum_sccm_},
      {"box_pressure_kpa", box_pressure_kpa_},
      {"mfc_open", mfc_open_},
      {"outlet_valve_open", outlet_valve_open_},
      {"cycle_on_minutes", cycle_on_minutes_},
      {"cycle_off_minutes", cycle_off_minutes_},
      {"cycle_remaining_s", cycle_remaining_s_},
      {"pressure_protection_state", pressure_protection_state_},
  };
  return doc.dump();
}

// ============================================================================
// 4. EnvController
// ============================================================================

EnvController::EnvController(std::string zone, std::string instance_id, std::string target_id)
    : zone_((zone == "external") ? "external" : "internal") {
  identity_.domain = "env";
  identity_.instance_id = instance_id.empty() ? ("env/" + zone_) : std::move(instance_id);
  identity_.target_id = std::move(target_id);
  identity_.capabilities = {
      "temperature_humidity_monitoring",
      "magnus_dewpoint_calculation",
  };
  if (zone_ == "internal") {
    identity_.capabilities.push_back("detector_box_condensation_guard");
  }
  dewpoint_c_ = ComputeMagnusDewpointC(temperature_c_, humidity_rh_);
  observed_at_ = MakeCurrentHostTimestamp();
}

double EnvController::ComputeMagnusDewpointC(double temperature_c, double humidity_rh) noexcept {
  constexpr double kA = 17.625;
  constexpr double kB = 243.04;
  const double rh = std::clamp(humidity_rh, 0.1, 100.0);
  const double gamma = std::log(rh / 100.0) + (kA * temperature_c) / (kB + temperature_c);
  return (kB * gamma) / (kA - gamma);
}

void EnvController::Step(double /*dt_s*/, const EnvPlantInputs* plant_in) {
  observed_at_ = MakeCurrentHostTimestamp(plant_in ? plant_in->observed_utc_ns : 0U);
  if (plant_in != nullptr) {
    temperature_c_ = plant_in->temperature_c;
    humidity_rh_ = std::clamp(plant_in->humidity_rh, 0.0, 100.0);
    pressure_kpa_ = plant_in->pressure_kpa;
    hvac_running_ = plant_in->hvac_running;
    hvac_set_temp_c_ = plant_in->hvac_set_temp_c;
    hvac_fault_code_ = plant_in->hvac_fault_code;
  }
  dewpoint_c_ = ComputeMagnusDewpointC(temperature_c_, humidity_rh_);

  alarms_.clear();
  health_ = DomainHealth::kOk;

  if (zone_ == "internal") {
    const double margin_c = temperature_c_ - dewpoint_c_;
    if (margin_c < 1.0 || temperature_c_ > 60.0 || humidity_rh_ > 92.0) {
      health_ = DomainHealth::kFault;
    } else if (margin_c < 2.0 || humidity_rh_ > 85.0 || temperature_c_ > 55.0) {
      health_ = DomainHealth::kDegraded;
    }

    if (margin_c < 2.0) {
      const DomainHealth sev = (margin_c < 1.0) ? DomainHealth::kFault : DomainHealth::kDegraded;
      alarms_.push_back(AlarmRecord{
          "env-condensation-margin",
          sev,
          "ENV_CONDENSATION_MARGIN_LOW",
          "Detector box condensation margin < 2.0 C",
          observed_at_,
          false,
          false,
      });
    }
    if (humidity_rh_ > 85.0) {
      const DomainHealth sev =
          (humidity_rh_ > 92.0) ? DomainHealth::kFault : DomainHealth::kDegraded;
      alarms_.push_back(AlarmRecord{
          "env-high-rh",
          sev,
          "ENV_INTERNAL_HIGH_HUMIDITY",
          "Detector box relative humidity > 85%",
          observed_at_,
          false,
          false,
      });
    }
    if (temperature_c_ > 55.0) {
      const DomainHealth sev =
          (temperature_c_ > 60.0) ? DomainHealth::kFault : DomainHealth::kDegraded;
      alarms_.push_back(AlarmRecord{
          "env-high-temp",
          sev,
          "ENV_INTERNAL_OVERHEAT",
          "Detector box temperature > 55.0 C",
          observed_at_,
          false,
          false,
      });
    }
  } else {
    // External ambient tunnel sensor: only fault on out-of-range hardware readings.
    if (temperature_c_ < -40.0 || temperature_c_ > 85.0) {
      health_ = DomainHealth::kFault;
      alarms_.push_back(AlarmRecord{
          "env-ext-range",
          DomainHealth::kFault,
          "ENV_EXTERNAL_SENSOR_RANGE",
          "Ambient sensor temperature out of physical range",
          observed_at_,
          false,
          false,
      });
    }
  }
}

std::string EnvController::ToContractJsonString() const {
  Json doc = {
      {"identity", IdentityToJson(identity_)},
      {"health", ToString(health_)},
      {"observed_at", TimestampToJson(observed_at_)},
      {"zone", zone_},
      {"temperature_c", temperature_c_},
      {"humidity_rh", humidity_rh_},
      {"dewpoint_c", dewpoint_c_},
  };
  if (pressure_kpa_.has_value()) {
    doc["pressure_kpa"] = *pressure_kpa_;
  }
  return doc.dump();
}

// ============================================================================
// 5. VibrationController
// ============================================================================

VibrationController::VibrationController(std::string zone,
                                         std::string instance_id,
                                         std::string target_id,
                                         double shock_threshold_g,
                                         double shock_vel_mm_s)
    : zone_((zone == "external") ? "external" : "internal"),
      shock_threshold_g_(shock_threshold_g),
      shock_vel_mm_s_(shock_vel_mm_s) {
  identity_.domain = "vibration";
  identity_.instance_id =
      instance_id.empty() ? ("vibration/" + zone_) : std::move(instance_id);
  identity_.target_id = std::move(target_id);
  identity_.capabilities = {
      "3axis_accel_vel_disp_freq",
      "shock_detection_latch",
  };
  observed_at_ = MakeCurrentHostTimestamp();
}

void VibrationController::SetThresholds(double shock_threshold_g, double shock_vel_mm_s) noexcept {
  shock_threshold_g_ = shock_threshold_g;
  shock_vel_mm_s_ = shock_vel_mm_s;
}

void VibrationController::SetDcTauSeconds(double dc_tau_s) noexcept {
  dc_tau_s_ = (std::isfinite(dc_tau_s) && dc_tau_s > 0.0) ? dc_tau_s : 30.0;
}

void VibrationController::AckShock() {
  shock_detected_ = false;
  alarms_.clear();
  health_ = DomainHealth::kOk;
}

void VibrationController::Step(double dt_s, const VibrationPlantInputs* plant_in) {
  observed_at_ = MakeCurrentHostTimestamp(plant_in ? plant_in->observed_utc_ns : 0U);
  if (plant_in != nullptr) {
    accel_g_ = plant_in->accel_g;
    vel_mm_s_ = plant_in->vel_mm_s;
    disp_um_ = plant_in->disp_um;
    dom_freq_hz_ = plant_in->dom_freq_hz;
    sensor_temp_c_ = plant_in->sensor_temp_c;
    band_powers_ = plant_in->band_powers;

    // P1-4: track static (DC) gravity vector per axis and compute peak/RMS on the dynamic residual.
    if (!has_dc_baseline_) {
      const double raw_mag =
          std::sqrt(accel_g_.x * accel_g_.x + accel_g_.y * accel_g_.y + accel_g_.z * accel_g_.z);
      // Only latch first sample as static gravity when |a| <= 1.25 g so an initial shock is never
      // absorbed into the DC baseline.
      if (raw_mag <= 1.25) {
        gravity_dc_g_ = accel_g_;
      } else {
        gravity_dc_g_ = hal::Axis3d{0.0, 0.0, 0.0};
      }
      has_dc_baseline_ = true;
    }
  }

  dynamic_accel_g_.x = accel_g_.x - gravity_dc_g_.x;
  dynamic_accel_g_.y = accel_g_.y - gravity_dc_g_.y;
  dynamic_accel_g_.z = accel_g_.z - gravity_dc_g_.z;

  const double dax2 = dynamic_accel_g_.x * dynamic_accel_g_.x;
  const double day2 = dynamic_accel_g_.y * dynamic_accel_g_.y;
  const double daz2 = dynamic_accel_g_.z * dynamic_accel_g_.z;
  peak_g_ = std::sqrt(dax2 + day2 + daz2);
  dynamic_rms_g_ = std::sqrt((dax2 + day2 + daz2) / 3.0);
  vel_norm_mm_s_ = std::sqrt(vel_mm_s_.x * vel_mm_s_.x + vel_mm_s_.y * vel_mm_s_.y +
                             vel_mm_s_.z * vel_mm_s_.z);

  // Slowly adapt the DC gravity estimate only during quiet/non-shock motion.
  if (plant_in != nullptr && has_dc_baseline_ && peak_g_ < 0.5 * shock_threshold_g_) {
    const double step_s = std::max(0.0, dt_s);
    const double alpha =
        (step_s > 0.0 && dc_tau_s_ > 0.0) ? std::clamp(step_s / (dc_tau_s_ + step_s), 0.0, 0.05)
                                          : 0.02;
    gravity_dc_g_.x += alpha * (accel_g_.x - gravity_dc_g_.x);
    gravity_dc_g_.y += alpha * (accel_g_.y - gravity_dc_g_.y);
    gravity_dc_g_.z += alpha * (accel_g_.z - gravity_dc_g_.z);
  }

  if (!shock_detected_ &&
      (peak_g_ > shock_threshold_g_ || vel_norm_mm_s_ > shock_vel_mm_s_)) {
    shock_detected_ = true;
    const DomainHealth sev =
        (zone_ == "internal") ? DomainHealth::kFault : DomainHealth::kDegraded;
    health_ = sev;
    alarms_.push_back(AlarmRecord{
        "vib-shock-" + zone_,
        sev,
        "VIBRATION_SHOCK_DETECTED",
        "Mechanical shock threshold exceeded in zone '" + zone_ + "'",
        observed_at_,
        true,
        false,
    });
  } else if (shock_detected_) {
    health_ = (zone_ == "internal") ? DomainHealth::kFault : DomainHealth::kDegraded;
  } else {
    health_ = DomainHealth::kOk;
  }
}

std::string VibrationController::ToContractJsonString() const {
  Json sample = {
      {"instance_id", identity_.instance_id},
      {"zone", zone_},
      {"observed_at", TimestampToJson(observed_at_)},
      {"accel_g", {{"x", accel_g_.x}, {"y", accel_g_.y}, {"z", accel_g_.z}}},
      {"dynamic_accel_g",
       {{"x", dynamic_accel_g_.x}, {"y", dynamic_accel_g_.y}, {"z", dynamic_accel_g_.z}}},
      {"gravity_dc_g", {{"x", gravity_dc_g_.x}, {"y", gravity_dc_g_.y}, {"z", gravity_dc_g_.z}}},
      {"dynamic_rms_g", dynamic_rms_g_},
      {"peak_g", peak_g_},
      {"vel_mm_s", {{"x", vel_mm_s_.x}, {"y", vel_mm_s_.y}, {"z", vel_mm_s_.z}}},
      {"vel_norm_mm_s", vel_norm_mm_s_},
      {"disp_um", {{"x", disp_um_.x}, {"y", disp_um_.y}, {"z", disp_um_.z}}},
      {"dom_freq_hz", {{"x", dom_freq_hz_.x}, {"y", dom_freq_hz_.y}, {"z", dom_freq_hz_.z}}},
      {"sensor_temp_c", sensor_temp_c_},
      {"shock_detected", shock_detected_},
  };
  if (!band_powers_.empty()) {
    sample["band_powers"] = band_powers_;
  }
  const Json doc = {
      {"identity", IdentityToJson(identity_)},
      {"health", ToString(health_)},
      {"sample", std::move(sample)},
  };
  return doc.dump();
}

// ============================================================================
// 6. PoseController
// ============================================================================

PoseController::PoseController(std::string instance_id,
                               std::string target_id,
                               double tilt_warn_deg)
    : tilt_warn_deg_(tilt_warn_deg) {
  identity_.domain = "pose";
  identity_.instance_id = std::move(instance_id);
  identity_.target_id = std::move(target_id);
  identity_.capabilities = {
      "3axis_detector_attitude",
      "guarded_maintenance_tare",
      "tilt_shift_detection",
  };
  observed_at_ = MakeCurrentHostTimestamp();
}

void PoseController::SetReferenceAngles(double ref_roll_deg, double ref_pitch_deg) noexcept {
  ref_roll_deg_ = WrapAngleDeg180(ref_roll_deg);
  ref_pitch_deg_ = WrapAngleDeg180(ref_pitch_deg);
  has_reference_ = true;
  ref_samples_.clear();
}

void PoseController::RefreshBypassState(bool maintenance_bypass_active) noexcept {
  tare_locked_ = !maintenance_bypass_active;
}

PosePlantOutputs PoseController::ConsumePendingOutputs() noexcept {
  PosePlantOutputs out{};
  out.trigger_hw_tare = pending_hw_tare_;
  pending_hw_tare_ = false;
  return out;
}

bool PoseController::Tare(bool maintenance_bypass_active,
                          std::string& error_code,
                          std::string& error_msg) {
  return ConfigureTare(maintenance_bypass_active, false, std::nullopt, std::nullopt, std::nullopt,
                       error_code, error_msg);
}

bool PoseController::ConfigureTare(bool maintenance_bypass_active,
                                   bool clear_tare,
                                   std::optional<double> ref_roll_deg,
                                   std::optional<double> ref_pitch_deg,
                                   std::optional<double> ref_yaw_deg,
                                   std::string& error_code,
                                   std::string& error_msg) {
  if (!maintenance_bypass_active) {
    error_code = "MAINTENANCE_BYPASS_REQUIRED";
    error_msg = "Active maintenance_bypass TTL is required to tare detector pose";
    return false;
  }
  if (clear_tare) {
    tare_roll_deg_ = 0.0;
    tare_pitch_deg_ = 0.0;
    tare_yaw_deg_ = 0.0;
    ref_roll_deg_ = 0.0;
    ref_pitch_deg_ = 0.0;
    has_reference_ = false;
    ref_samples_.clear();
    pending_hw_tare_ = false;
    RecomputeAttitude(maintenance_bypass_active);
    return true;
  }
  if (!ref_roll_deg.has_value() && !ref_pitch_deg.has_value() && !ref_yaw_deg.has_value()) {
    tare_roll_deg_ = raw_roll_deg_;
    tare_pitch_deg_ = raw_pitch_deg_;
    tare_yaw_deg_ = raw_yaw_deg_;
    ref_roll_deg_ = 0.0;
    ref_pitch_deg_ = 0.0;
    has_reference_ = true;
    ref_samples_.clear();
    pending_hw_tare_ = true;
    RecomputeAttitude(maintenance_bypass_active);
    return true;
  }
  if (ref_roll_deg.has_value()) {
    const double r = WrapAngleDeg180(*ref_roll_deg);
    tare_roll_deg_ = WrapAngleDeg180(raw_roll_deg_ - r);
    ref_roll_deg_ = r;
  }
  if (ref_pitch_deg.has_value()) {
    const double p = WrapAngleDeg180(*ref_pitch_deg);
    tare_pitch_deg_ = WrapAngleDeg180(raw_pitch_deg_ - p);
    ref_pitch_deg_ = p;
  }
  if (ref_yaw_deg.has_value()) {
    const double y = WrapAngleDeg180(*ref_yaw_deg);
    tare_yaw_deg_ = WrapAngleDeg180(raw_yaw_deg_ - y);
  }
  has_reference_ = true;
  ref_samples_.clear();
  pending_hw_tare_ = true;
  RecomputeAttitude(maintenance_bypass_active);
  return true;
}

void PoseController::SetOutdoorExtrinsics(StationExtrinsicsData extrinsics) {
  outdoor_extrinsics_ = std::move(extrinsics);
}

void PoseController::ClearOutdoorExtrinsics() {
  outdoor_extrinsics_.reset();
}

void PoseController::RecomputeAttitude(bool maintenance_bypass_active) {
  tare_locked_ = !maintenance_bypass_active;
  roll_deg_ = WrapAngleDeg180(raw_roll_deg_ - tare_roll_deg_);
  pitch_deg_ = WrapAngleDeg180(raw_pitch_deg_ - tare_pitch_deg_);
  yaw_deg_ = WrapAngleDeg180(raw_yaw_deg_ - tare_yaw_deg_);

  if (has_reference_) {
    tilt_shifted_ =
        (std::abs(WrapAngleDeg180(roll_deg_ - ref_roll_deg_)) > tilt_warn_deg_) ||
        (std::abs(WrapAngleDeg180(pitch_deg_ - ref_pitch_deg_)) > tilt_warn_deg_);
  } else {
    tilt_shifted_ = false;
  }

  alarms_.clear();
  if (tilt_shifted_) {
    health_ = DomainHealth::kDegraded;
    alarms_.push_back(AlarmRecord{
        "pose-tilt-shifted",
        DomainHealth::kDegraded,
        "POSE_TILT_SHIFTED",
        "Detector roll/pitch shifted beyond tilt_warn_deg threshold",
        observed_at_,
        false,
        false,
    });
  } else {
    health_ = DomainHealth::kOk;
  }
}

PosePlantOutputs PoseController::Step(double /*dt_s*/,
                                      const PosePlantInputs* plant_in,
                                      bool maintenance_bypass_active) {
  observed_at_ = MakeCurrentHostTimestamp(plant_in ? plant_in->observed_utc_ns : 0U);
  if (plant_in != nullptr) {
    raw_roll_deg_ = plant_in->raw_roll_deg;
    raw_pitch_deg_ = plant_in->raw_pitch_deg;
    raw_yaw_deg_ = plant_in->raw_yaw_deg;
    sensor_temp_c_ = plant_in->sensor_temp_c;

    // P1-6: if no nominal reference was configured, auto-latch from the first stable window.
    if (!has_reference_) {
      const double cur_r = WrapAngleDeg180(raw_roll_deg_ - tare_roll_deg_);
      const double cur_p = WrapAngleDeg180(raw_pitch_deg_ - tare_pitch_deg_);
      ref_samples_.emplace_back(cur_r, cur_p);
      if (ref_samples_.size() > ref_latch_window_) {
        ref_samples_.erase(ref_samples_.begin());
      }
      if (ref_samples_.size() >= ref_latch_window_) {
        double max_dr = 0.0;
        double max_dp = 0.0;
        double sum_dr = 0.0;
        double sum_dp = 0.0;
        const double r0 = ref_samples_.front().first;
        const double p0 = ref_samples_.front().second;
        for (const auto& s : ref_samples_) {
          const double dr = WrapAngleDeg180(s.first - r0);
          const double dp = WrapAngleDeg180(s.second - p0);
          max_dr = std::max(max_dr, std::abs(dr));
          max_dp = std::max(max_dp, std::abs(dp));
          sum_dr += dr;
          sum_dp += dp;
        }
        if (max_dr <= tilt_warn_deg_ && max_dp <= tilt_warn_deg_) {
          const auto n = static_cast<double>(ref_samples_.size());
          ref_roll_deg_ = WrapAngleDeg180(r0 + sum_dr / n);
          ref_pitch_deg_ = WrapAngleDeg180(p0 + sum_dp / n);
          has_reference_ = true;
          ref_samples_.clear();
        }
      }
    }
  }
  RecomputeAttitude(maintenance_bypass_active);

  return ConsumePendingOutputs();
}

std::string PoseController::ToContractJsonString() const {
  Json att = {
      {"observed_at", TimestampToJson(observed_at_)},
      {"roll_deg", roll_deg_},
      {"pitch_deg", pitch_deg_},
      {"yaw_deg", yaw_deg_},
      {"ref_roll_deg", ref_roll_deg_},
      {"ref_pitch_deg", ref_pitch_deg_},
      {"reference_latched", has_reference_},
      {"sensor_temp_c", sensor_temp_c_},
      {"tare_locked", tare_locked_},
      {"tilt_shifted", tilt_shifted_},
      {"cov_3x3_deg2", cov_3x3_deg2_},
  };
  Json doc = {
      {"identity", IdentityToJson(identity_)},
      {"health", ToString(health_)},
      {"attitude", std::move(att)},
  };
  if (outdoor_extrinsics_.has_value()) {
    const auto& ex = *outdoor_extrinsics_;
    Json ex_j = {
        {"site_origin_id", ex.site_origin_id},
        {"geometry_epoch_id", ex.geometry_epoch_id},
        {"revision", ex.revision},
        {"position_source", ex.position_source},
        {"site_pose_6dof",
         {
             {"x_m", ex.site_pose_6dof.x_m},
             {"y_m", ex.site_pose_6dof.y_m},
             {"z_m", ex.site_pose_6dof.z_m},
             {"roll_deg", ex.site_pose_6dof.roll_deg},
             {"pitch_deg", ex.site_pose_6dof.pitch_deg},
             {"yaw_deg", ex.site_pose_6dof.yaw_deg},
         }},
        {"cov_6x6", ex.cov_6x6},
        {"valid_from_utc_ns", ex.valid_from_utc_ns},
    };
    if (ex.ring_no.has_value()) ex_j["ring_no"] = *ex.ring_no;
    if (ex.chainage_m.has_value()) ex_j["chainage_m"] = *ex.chainage_m;
    if (ex.wgs84.has_value()) {
      ex_j["wgs84"] = {
          {"lat_deg", ex.wgs84->lat_deg},
          {"lon_deg", ex.wgs84->lon_deg},
          {"height_m", ex.wgs84->height_m},
      };
    }
    if (ex.valid_to_utc_ns.has_value()) ex_j["valid_to_utc_ns"] = *ex.valid_to_utc_ns;
    doc["outdoor_extrinsics"] = std::move(ex_j);
  }
  return doc.dump();
}

// ============================================================================
// HistoricalStationFrame -> PlantInputs mappers
// ============================================================================

LvPlantInputs MakeLvInputsFromTrace(const hal::HistoricalStationFrame& frame,
                                    const LvController& current_lv) {
  LvPlantInputs in{};
  in.observed_utc_ns = frame.event_time_utc_ns;
  if (!frame.has_lv) {
    // Synthesize healthy nominal 12V/24V/48V rails when LV is enabled.
    in.has_measurements = false;
    (void)current_lv;
    return in;
  }
  in.has_measurements = true;
  const auto& rails = current_lv.rails();
  for (std::size_t i = 0; i < rails.size() && i < LvController::kRailCount; ++i) {
    in.enabled[i] = rails[i].enabled;
    in.voltage_v[i] = rails[i].enabled ? rails[i].nominal_voltage_v : 0.0;
    in.current_a[i] = rails[i].enabled ? rails[i].nominal_current_a : 0.0;
  }
  return in;
}

HvPlantInputs MakeHvInputsFromTrace(const hal::HistoricalStationFrame& frame) {
  HvPlantInputs in{};
  in.observed_utc_ns = frame.event_time_utc_ns;
  in.use_measured_voltage = true;
  in.use_measured_current = true;
  in.voltage_v = frame.hv_v;
  in.current_na = frame.hv_i_na;
  in.has_local_env = true;
  in.local_temp_c = frame.env_internal_temp_c;
  in.local_humidity_rh = frame.env_internal_rh;
  return in;
}

GasPlantInputs MakeGasInputsFromTrace(const hal::HistoricalStationFrame& frame) {
  GasPlantInputs in{};
  in.observed_utc_ns = frame.event_time_utc_ns;
  in.has_measurements = true;
  in.flow_in_sccm = frame.flow_in_sccm;
  in.flow_out_sccm = frame.flow_out_sccm;
  in.flow_sum_sccm = frame.flow_sum_sccm;
  in.box_pressure_kpa = frame.box_pressure_kpa;
  return in;
}

EnvPlantInputs MakeEnvInputsFromTrace(const hal::HistoricalStationFrame& frame,
                                      std::string_view zone) {
  EnvPlantInputs in{};
  in.observed_utc_ns = frame.event_time_utc_ns;
  if (zone == "external") {
    in.temperature_c = frame.env_external_temp_c;
    in.humidity_rh = frame.env_external_rh;
  } else {
    in.temperature_c = frame.env_internal_temp_c;
    in.humidity_rh = frame.env_internal_rh;
    in.hvac_running = frame.hvac_running;
    in.hvac_set_temp_c = frame.hvac_set_temp_c;
    in.hvac_fault_code = frame.hvac_fault_code;
  }
  return in;
}

VibrationPlantInputs MakeVibrationInputsFromTrace(const hal::HistoricalStationFrame& frame,
                                                  std::string_view zone) {
  VibrationPlantInputs in{};
  in.observed_utc_ns = frame.event_time_utc_ns;
  const auto& src = (zone == "external") ? frame.vib_external : frame.vib_internal;
  in.accel_g = src.accel_g;
  in.vel_mm_s = src.vel_mm_s;
  in.disp_um = src.disp_um;
  in.dom_freq_hz = src.dom_freq_hz;
  in.sensor_temp_c = src.temp_c;
  return in;
}

PosePlantInputs MakePoseInputsFromTrace(const hal::HistoricalStationFrame& frame) {
  PosePlantInputs in{};
  in.observed_utc_ns = frame.event_time_utc_ns;
  in.raw_roll_deg = frame.pose_roll_deg;
  in.raw_pitch_deg = frame.pose_pitch_deg;
  in.raw_yaw_deg = frame.pose_yaw_deg;
  in.sensor_temp_c = frame.pose_temp_c;
  return in;
}

}  // namespace muon::domains
