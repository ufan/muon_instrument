#include "muon/instrument/campaign_config.hh"

#include <cmath>
#include <fstream>
#include <sstream>
#include <string>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <nlohmann/json.hpp>
#include <toml.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::instrument {

namespace {

using Json = nlohmann::json;

bool EndsWith(std::string_view s, std::string_view suffix) {
  return s.size() >= suffix.size() && s.substr(s.size() - suffix.size()) == suffix;
}

Json TomlNodeToJson(const toml::node& node);

Json TomlTableToJson(const toml::table& tbl) {
  Json obj = Json::object();
  for (const auto& [k, v] : tbl) {
    obj[std::string(k.str())] = TomlNodeToJson(v);
  }
  return obj;
}

Json TomlArrayToJson(const toml::array& arr) {
  Json out = Json::array();
  for (const auto& elem : arr) {
    out.push_back(TomlNodeToJson(elem));
  }
  return out;
}

Json TomlNodeToJson(const toml::node& node) {
  if (const auto* tbl = node.as_table()) {
    return TomlTableToJson(*tbl);
  }
  if (const auto* arr = node.as_array()) {
    return TomlArrayToJson(*arr);
  }
  if (const auto* s = node.as_string()) {
    return Json(s->get());
  }
  if (const auto* i = node.as_integer()) {
    return Json(static_cast<std::int64_t>(i->get()));
  }
  if (const auto* f = node.as_floating_point()) {
    return Json(f->get());
  }
  if (const auto* b = node.as_boolean()) {
    return Json(b->get());
  }
  return Json(nullptr);
}

bool ParseCampaignJson(const Json& j, CampaignConfig& out, std::string& error_out) {
  if (!j.is_object()) {
    error_out = "campaign config root must be an object";
    return false;
  }

  CampaignConfig cfg = MakeDefaultLab3SigmaConfig();

  if (j.contains("deployment_profile") && j["deployment_profile"].is_string()) {
    const std::string p = j["deployment_profile"].get<std::string>();
    if (p == "field_tbm") {
      cfg = MakeDefaultFieldTbm4SigmaConfig();
    } else if (p == "lab_bench") {
      cfg = MakeDefaultLab3SigmaConfig();
    } else if (p == "field_open_sky") {
      cfg = MakeDefaultFieldTbm4SigmaConfig();
      cfg.deployment_profile = DeploymentProfile::kFieldOpenSky;
    } else if (p == "custom") {
      cfg.deployment_profile = DeploymentProfile::kCustom;
    } else {
      error_out = "unknown deployment_profile: " + p;
      return false;
    }
  }

  if (j.contains("schema_version") && j["schema_version"].is_number_integer()) {
    cfg.schema_version = j["schema_version"].get<int>();
  }
  if (j.contains("campaign_name") && j["campaign_name"].is_string()) {
    cfg.campaign_name = j["campaign_name"].get<std::string>();
  }
  if (j.contains("firmware_convention") && j["firmware_convention"].is_string()) {
    const std::string v = j["firmware_convention"].get<std::string>();
    if (v == "field_relative") {
      cfg.firmware_convention = FirmwareConvention::kFieldRelative;
    } else if (v == "lab_absolute") {
      cfg.firmware_convention = FirmwareConvention::kLabAbsolute;
    } else {
      error_out = "unknown firmware_convention: " + v;
      return false;
    }
  }
  if (j.contains("hardware_threshold_policy") && j["hardware_threshold_policy"].is_string()) {
    const std::string v = j["hardware_threshold_policy"].get<std::string>();
    if (v == "frozen") {
      cfg.hardware_threshold_policy = HardwareThresholdPolicy::kFrozen;
    } else if (v == "safety_guard_only" || v == "monitor_only") {
      cfg.hardware_threshold_policy = HardwareThresholdPolicy::kSafetyGuardOnly;
    } else if (v == "drift_trend" || v == "adaptive_bounded") {
      cfg.hardware_threshold_policy = HardwareThresholdPolicy::kDriftTrend;
    } else if (v == "rate_stabilized") {
      cfg.hardware_threshold_policy = HardwareThresholdPolicy::kRateStabilized;
    } else {
      error_out = "unknown hardware_threshold_policy: " + v;
      return false;
    }
  }
  if (j.contains("rethreshold_policy") && j["rethreshold_policy"].is_string()) {
    const std::string v = j["rethreshold_policy"].get<std::string>();
    if (v == "frozen") {
      cfg.rethreshold_policy = RethresholdPolicy::kFrozen;
    } else if (v == "drift_deadband") {
      cfg.rethreshold_policy = RethresholdPolicy::kDriftDeadband;
    } else if (v == "monitor_only") {
      cfg.rethreshold_policy = RethresholdPolicy::kMonitorOnly;
    } else {
      error_out = "unknown rethreshold_policy: " + v;
      return false;
    }
  }
  if (j.contains("hot_strip_policy") && j["hot_strip_policy"].is_string()) {
    const std::string v = j["hot_strip_policy"].get<std::string>();
    if (v == "alert_only") {
      cfg.hot_strip_policy = HotStripPolicy::kAlertOnly;
    } else if (v == "bounded_mask_overlay") {
      cfg.hot_strip_policy = HotStripPolicy::kBoundedMaskOverlay;
    } else {
      error_out = "unknown hot_strip_policy: " + v;
      return false;
    }
  }
  if (j.contains("motion_policy") && j["motion_policy"].is_string()) {
    const std::string v = j["motion_policy"].get<std::string>();
    if (v == "record_with_pose_iov" || v == "track_continuous_iov") {
      cfg.motion_policy = MotionPolicy::kRecordWithPoseIov;
    } else if (v == "pause_runs_while_moving" || v == "split_run_on_move") {
      cfg.motion_policy = MotionPolicy::kPauseRunsWhileMoving;
    } else {
      error_out = "unknown motion_policy: " + v;
      return false;
    }
  }
  if (j.contains("alignment_policy") && j["alignment_policy"].is_string()) {
    const std::string v = j["alignment_policy"].get<std::string>();
    if (v == "stage_for_approval") {
      cfg.alignment_policy = AlignmentPolicy::kStageForApproval;
    } else if (v == "auto_shadow_canary") {
      cfg.alignment_policy = AlignmentPolicy::kAutoShadowCanary;
    } else if (v == "monitor_only" || v == "manual_only") {
      cfg.alignment_policy = AlignmentPolicy::kManualOnly;
    } else {
      error_out = "unknown alignment_policy: " + v;
      return false;
    }
  }

  if (j.contains("trigger") && j["trigger"].is_object()) {
    const auto& t = j["trigger"];
    if (t.contains("fired_strips")) {
      cfg.trigger.fired_strips = t["fired_strips"].get<std::uint32_t>();
    } else if (t.contains("threshold_count")) {
      cfg.trigger.fired_strips = t["threshold_count"].get<std::uint32_t>();
    }
    if (t.contains("trigger_layers")) {
      cfg.trigger.trigger_layers = t["trigger_layers"].get<std::uint32_t>();
    }
  }

  if (j.contains("thresholds") && j["thresholds"].is_object()) {
    const auto& th = j["thresholds"];
    if (th.contains("preset") && th["preset"].is_string()) {
      const std::string p = th["preset"].get<std::string>();
      if (p == "lab_3sigma") {
        cfg.thresholds.preset = ThresholdPreset::kLab3Sigma;
        cfg.thresholds.k_sigma = 3.0;
      } else if (p == "field_tbm_4sigma") {
        cfg.thresholds.preset = ThresholdPreset::kFieldTbm4Sigma;
        cfg.thresholds.k_sigma = 4.0;
      } else if (p == "custom") {
        cfg.thresholds.preset = ThresholdPreset::kCustom;
      }
    }
    if (th.contains("k_sigma")) cfg.thresholds.k_sigma = th["k_sigma"].get<double>();
    if (th.contains("min_delta_adc")) {
      cfg.thresholds.min_delta_adc = th["min_delta_adc"].get<std::uint32_t>();
    }
    if (th.contains("max_delta_adc")) {
      cfg.thresholds.max_delta_adc = th["max_delta_adc"].get<std::uint32_t>();
    }
    if (th.contains("field_relative_mask_wire")) {
      cfg.thresholds.field_relative_mask_wire = th["field_relative_mask_wire"].get<std::uint32_t>();
    }
    if (th.contains("lab_absolute_mask_wire")) {
      cfg.thresholds.lab_absolute_mask_wire = th["lab_absolute_mask_wire"].get<std::uint32_t>();
    }
    if (th.contains("drift_deadband_mean_adc")) {
      cfg.thresholds.drift_deadband_mean_adc = th["drift_deadband_mean_adc"].get<double>();
    }
    if (th.contains("drift_deadband_sigma_ratio")) {
      cfg.thresholds.drift_deadband_sigma_ratio = th["drift_deadband_sigma_ratio"].get<double>();
    }
    if (th.contains("manual_mask_channels") && th["manual_mask_channels"].is_array()) {
      cfg.thresholds.manual_mask_channels.clear();
      for (const auto& item : th["manual_mask_channels"]) {
        ChannelAddress a{};
        a.adm = static_cast<std::uint8_t>(item.at("adm").get<int>());
        a.chip = static_cast<std::uint8_t>(item.at("chip").get<int>());
        a.ch = static_cast<std::uint8_t>(item.at("ch").get<int>());
        cfg.thresholds.manual_mask_channels.push_back(a);
      }
    }
  }

  if (j.contains("baseline_schedule") && j["baseline_schedule"].is_object()) {
    const auto& b = j["baseline_schedule"];
    if (b.contains("startup_baseline")) cfg.baseline_schedule.startup_baseline = b["startup_baseline"].get<bool>();
    if (b.contains("interval_seconds")) cfg.baseline_schedule.interval_seconds = b["interval_seconds"].get<std::uint32_t>();
    if (b.contains("duration_seconds")) cfg.baseline_schedule.duration_seconds = b["duration_seconds"].get<std::uint32_t>();
    if (b.contains("min_frames_per_adm")) cfg.baseline_schedule.min_frames_per_adm = b["min_frames_per_adm"].get<std::uint32_t>();
    if (b.contains("cooldown_seconds")) cfg.baseline_schedule.cooldown_seconds = b["cooldown_seconds"].get<std::uint32_t>();
    if (b.contains("max_deferral_seconds")) cfg.baseline_schedule.max_deferral_seconds = b["max_deferral_seconds"].get<std::uint32_t>();
    if (b.contains("max_deadtime_fraction")) cfg.baseline_schedule.max_deadtime_fraction = b["max_deadtime_fraction"].get<double>();
  }

  if (j.contains("health_budgets") && j["health_budgets"].is_object()) {
    const auto& h = j["health_budgets"];
    if (h.contains("plane_warn_masked_frac")) cfg.health_budgets.plane_warn_masked_frac = h["plane_warn_masked_frac"].get<double>();
    if (h.contains("plane_max_masked_frac")) cfg.health_budgets.plane_max_masked_frac = h["plane_max_masked_frac"].get<double>();
    if (h.contains("chi2_ndf_max")) cfg.health_budgets.chi2_ndf_max = h["chi2_ndf_max"].get<double>();
    if (h.contains("sigma_inflation_max_ratio")) cfg.health_budgets.sigma_inflation_max_ratio = h["sigma_inflation_max_ratio"].get<double>();
  }

  if (j.contains("rate_bands") && j["rate_bands"].is_object()) {
    const auto& r = j["rate_bands"];
    if (r.contains("abs_min_hz")) cfg.rate_bands.abs_min_hz = r["abs_min_hz"].get<double>();
    if (r.contains("abs_max_hz")) cfg.rate_bands.abs_max_hz = r["abs_max_hz"].get<double>();
    if (r.contains("canary_duration_seconds")) cfg.rate_bands.canary_duration_seconds = r["canary_duration_seconds"].get<std::uint32_t>();
    if (r.contains("relative_warn_ratio")) cfg.rate_bands.relative_warn_ratio = r["relative_warn_ratio"].get<double>();
    if (r.contains("runaway_hz")) cfg.rate_bands.runaway_hz = r["runaway_hz"].get<double>();
    if (r.contains("runaway_hold_seconds")) cfg.rate_bands.runaway_hold_seconds = r["runaway_hold_seconds"].get<std::uint32_t>();
  }

  if (j.contains("microphonics") && j["microphonics"].is_object()) {
    const auto& m = j["microphonics"];
    if (m.contains("policy") && m["policy"].is_string()) {
      const std::string p = m["policy"].get<std::string>();
      if (p == "record_and_tag") {
        cfg.microphonics.policy = MicrophonicsMode::kRecordAndTag;
      } else if (p == "dual_profile") {
        cfg.microphonics.policy = MicrophonicsMode::kDualProfile;
      } else if (p == "standby_vibration_backoff") {
        cfg.microphonics.policy = MicrophonicsMode::kStandbyVibrationBackoff;
      } else {
        error_out = "unknown microphonics.policy: " + p;
        return false;
      }
    }
    if (m.contains("coherent_strip_threshold")) cfg.microphonics.coherent_strip_threshold = m["coherent_strip_threshold"].get<std::uint32_t>();
    if (m.contains("excavating_burst_rate_hz")) cfg.microphonics.excavating_burst_rate_hz = m["excavating_burst_rate_hz"].get<double>();
    if (m.contains("excavating_enter_seconds")) cfg.microphonics.excavating_enter_seconds = m["excavating_enter_seconds"].get<std::uint32_t>();
    if (m.contains("quiet_exit_seconds")) cfg.microphonics.quiet_exit_seconds = m["quiet_exit_seconds"].get<std::uint32_t>();
    if (m.contains("excavating_k_sigma")) cfg.microphonics.excavating_k_sigma = m["excavating_k_sigma"].get<double>();
    if (m.contains("backoff_max_mb_per_s")) cfg.microphonics.backoff_max_mb_per_s = m["backoff_max_mb_per_s"].get<double>();
  }

  if (j.contains("feedback_control") && j["feedback_control"].is_object()) {
    const auto& f = j["feedback_control"];
    if (f.contains("fast_window_seconds")) {
      cfg.feedback_control.fast_window_seconds = f["fast_window_seconds"].get<std::uint32_t>();
    }
    if (f.contains("slow_ewma_alpha")) {
      cfg.feedback_control.slow_ewma_alpha = f["slow_ewma_alpha"].get<double>();
    } else if (f.contains("ewma_alpha")) {
      cfg.feedback_control.slow_ewma_alpha = f["ewma_alpha"].get<double>();
    }
    if (f.contains("cusum_slack_k")) {
      cfg.feedback_control.cusum_slack_k = f["cusum_slack_k"].get<double>();
    } else if (f.contains("cusum_slack_sigma")) {
      cfg.feedback_control.cusum_slack_k = f["cusum_slack_sigma"].get<double>();
    }
    if (f.contains("cusum_threshold_h")) {
      cfg.feedback_control.cusum_threshold_h = f["cusum_threshold_h"].get<double>();
    } else if (f.contains("cusum_threshold_sigma")) {
      cfg.feedback_control.cusum_threshold_h = f["cusum_threshold_sigma"].get<double>();
    }
    if (f.contains("hysteresis_clear_ratio")) {
      cfg.feedback_control.hysteresis_clear_ratio = f["hysteresis_clear_ratio"].get<double>();
    }
    if (f.contains("settling_blank_seconds")) {
      cfg.feedback_control.settling_blank_seconds =
          f["settling_blank_seconds"].get<std::uint32_t>();
    }
  }

  if (j.contains("control_lease") && j["control_lease"].is_object()) {
    const auto& l = j["control_lease"];
    if (l.contains("manual_auto_revert_enabled")) cfg.control_lease.manual_auto_revert_enabled = l["manual_auto_revert_enabled"].get<bool>();
    if (l.contains("manual_auto_revert_seconds")) cfg.control_lease.manual_auto_revert_seconds = l["manual_auto_revert_seconds"].get<std::uint32_t>();
    if (l.contains("lease_ttl_seconds")) cfg.control_lease.lease_ttl_seconds = l["lease_ttl_seconds"].get<std::uint32_t>();
  }

  if (!ValidateCampaignConfig(cfg, error_out)) {
    return false;
  }

  out = std::move(cfg);
  return true;
}

}  // namespace

bool ValidateCampaignConfig(const CampaignConfig& cfg, std::string& error_out) {
  error_out.clear();
  if (cfg.schema_version != 1) {
    error_out = "schema_version must be 1";
    return false;
  }
  if (cfg.campaign_name.empty() || cfg.campaign_name.size() > 128U) {
    error_out = "campaign_name must be 1..128 characters";
    return false;
  }
  if (cfg.trigger.fired_strips < 1U || cfg.trigger.fired_strips > 128U) {
    error_out = "trigger.fired_strips must be in [1, 128]";
    return false;
  }
  if (cfg.trigger.trigger_layers < 1U || cfg.trigger.trigger_layers > 8U) {
    error_out = "trigger.trigger_layers must be in [1, 8]";
    return false;
  }
  if (!std::isfinite(cfg.thresholds.k_sigma) || cfg.thresholds.k_sigma < 1.0 ||
      cfg.thresholds.k_sigma > 12.0) {
    error_out = "thresholds.k_sigma must be in [1.0, 12.0]";
    return false;
  }
  if (cfg.thresholds.min_delta_adc > 16384U) {
    error_out = "thresholds.min_delta_adc must be in [0, 16384]";
    return false;
  }
  if (cfg.thresholds.max_delta_adc < 256U || cfg.thresholds.max_delta_adc > 65535U) {
    error_out = "thresholds.max_delta_adc must be in [256, 65535]";
    return false;
  }
  if (cfg.thresholds.min_delta_adc > cfg.thresholds.max_delta_adc) {
    error_out = "thresholds.min_delta_adc must be <= thresholds.max_delta_adc";
    return false;
  }
  if (!std::isfinite(cfg.thresholds.drift_deadband_mean_adc) ||
      cfg.thresholds.drift_deadband_mean_adc < 1.0) {
    error_out = "thresholds.drift_deadband_mean_adc must be >= 1.0";
    return false;
  }
  if (!std::isfinite(cfg.thresholds.drift_deadband_sigma_ratio) ||
      cfg.thresholds.drift_deadband_sigma_ratio < 0.01 ||
      cfg.thresholds.drift_deadband_sigma_ratio > 2.0) {
    error_out = "thresholds.drift_deadband_sigma_ratio must be in [0.01, 2.0]";
    return false;
  }
  for (const auto& m : cfg.thresholds.manual_mask_channels) {
    if (m.adm > 7U || m.chip > 23U || m.ch > 127U) {
      error_out = "thresholds.manual_mask_channels entry out of bounds (adm<=7, chip<=23, ch<=127)";
      return false;
    }
  }
  if (cfg.baseline_schedule.interval_seconds < 60U ||
      cfg.baseline_schedule.interval_seconds > 604800U) {
    error_out = "baseline_schedule.interval_seconds must be in [60, 604800]";
    return false;
  }
  if (cfg.baseline_schedule.duration_seconds < 3U ||
      cfg.baseline_schedule.duration_seconds > 120U) {
    error_out = "baseline_schedule.duration_seconds must be in [3, 120]";
    return false;
  }
  if (cfg.baseline_schedule.min_frames_per_adm < 50U ||
      cfg.baseline_schedule.min_frames_per_adm > 100000U) {
    error_out = "baseline_schedule.min_frames_per_adm must be in [50, 100000]";
    return false;
  }
  if (cfg.baseline_schedule.cooldown_seconds < 30U ||
      cfg.baseline_schedule.cooldown_seconds > 86400U) {
    error_out = "baseline_schedule.cooldown_seconds must be in [30, 86400]";
    return false;
  }
  if (cfg.baseline_schedule.max_deferral_seconds < 60U ||
      cfg.baseline_schedule.max_deferral_seconds > 86400U) {
    error_out = "baseline_schedule.max_deferral_seconds must be in [60, 86400]";
    return false;
  }
  if (!std::isfinite(cfg.baseline_schedule.max_deadtime_fraction) ||
      cfg.baseline_schedule.max_deadtime_fraction < 0.001 ||
      cfg.baseline_schedule.max_deadtime_fraction > 0.2) {
    error_out = "baseline_schedule.max_deadtime_fraction must be in [0.001, 0.2]";
    return false;
  }
  if (!std::isfinite(cfg.health_budgets.plane_warn_masked_frac) ||
      cfg.health_budgets.plane_warn_masked_frac < 0.0 ||
      cfg.health_budgets.plane_warn_masked_frac > 1.0 ||
      !std::isfinite(cfg.health_budgets.plane_max_masked_frac) ||
      cfg.health_budgets.plane_max_masked_frac < 0.0 ||
      cfg.health_budgets.plane_max_masked_frac > 1.0 ||
      cfg.health_budgets.plane_warn_masked_frac > cfg.health_budgets.plane_max_masked_frac) {
    error_out = "health_budgets masked fractions must satisfy 0 <= warn <= max <= 1";
    return false;
  }
  if (!std::isfinite(cfg.health_budgets.chi2_ndf_max) || cfg.health_budgets.chi2_ndf_max < 1.5 ||
      cfg.health_budgets.chi2_ndf_max > 100.0) {
    error_out = "health_budgets.chi2_ndf_max must be in [1.5, 100.0]";
    return false;
  }
  if (!std::isfinite(cfg.health_budgets.sigma_inflation_max_ratio) ||
      cfg.health_budgets.sigma_inflation_max_ratio < 1.05 ||
      cfg.health_budgets.sigma_inflation_max_ratio > 10.0) {
    error_out = "health_budgets.sigma_inflation_max_ratio must be in [1.05, 10.0]";
    return false;
  }
  if (!std::isfinite(cfg.rate_bands.abs_min_hz) || cfg.rate_bands.abs_min_hz < 0.0 ||
      !std::isfinite(cfg.rate_bands.abs_max_hz) || cfg.rate_bands.abs_max_hz < 0.1 ||
      cfg.rate_bands.abs_min_hz >= cfg.rate_bands.abs_max_hz) {
    error_out = "rate_bands must satisfy 0 <= abs_min_hz < abs_max_hz (abs_max_hz >= 0.1)";
    return false;
  }
  if (cfg.rate_bands.canary_duration_seconds < 5U ||
      cfg.rate_bands.canary_duration_seconds > 300U) {
    error_out = "rate_bands.canary_duration_seconds must be in [5, 300]";
    return false;
  }
  if (!std::isfinite(cfg.rate_bands.relative_warn_ratio) ||
      cfg.rate_bands.relative_warn_ratio < 1.1 || cfg.rate_bands.relative_warn_ratio > 20.0) {
    error_out = "rate_bands.relative_warn_ratio must be in [1.1, 20.0]";
    return false;
  }
  if (!std::isfinite(cfg.rate_bands.runaway_hz) || cfg.rate_bands.runaway_hz < 10.0) {
    error_out = "rate_bands.runaway_hz must be >= 10.0";
    return false;
  }
  if (cfg.rate_bands.runaway_hold_seconds < 5U || cfg.rate_bands.runaway_hold_seconds > 600U) {
    error_out = "rate_bands.runaway_hold_seconds must be in [5, 600]";
    return false;
  }
  if (cfg.microphonics.coherent_strip_threshold < 10U ||
      cfg.microphonics.coherent_strip_threshold > 256U) {
    error_out = "microphonics.coherent_strip_threshold must be in [10, 256]";
    return false;
  }
  if (!std::isfinite(cfg.microphonics.excavating_burst_rate_hz) ||
      cfg.microphonics.excavating_burst_rate_hz < 1.0) {
    error_out = "microphonics.excavating_burst_rate_hz must be >= 1.0";
    return false;
  }
  if (cfg.microphonics.excavating_enter_seconds < 1U ||
      cfg.microphonics.excavating_enter_seconds > 600U) {
    error_out = "microphonics.excavating_enter_seconds must be in [1, 600]";
    return false;
  }
  if (cfg.microphonics.quiet_exit_seconds < 5U || cfg.microphonics.quiet_exit_seconds > 1800U) {
    error_out = "microphonics.quiet_exit_seconds must be in [5, 1800]";
    return false;
  }
  if (!std::isfinite(cfg.microphonics.excavating_k_sigma) ||
      cfg.microphonics.excavating_k_sigma < 2.0 || cfg.microphonics.excavating_k_sigma > 12.0) {
    error_out = "microphonics.excavating_k_sigma must be in [2.0, 12.0]";
    return false;
  }
  if (!std::isfinite(cfg.microphonics.backoff_max_mb_per_s) ||
      cfg.microphonics.backoff_max_mb_per_s < 0.1) {
    error_out = "microphonics.backoff_max_mb_per_s must be >= 0.1";
    return false;
  }
  if (!std::isfinite(cfg.feedback_control.slow_ewma_alpha) ||
      cfg.feedback_control.slow_ewma_alpha < 0.001 ||
      cfg.feedback_control.slow_ewma_alpha > 1.0) {
    error_out = "feedback_control.ewma_alpha must be in [0.001, 1.0]";
    return false;
  }
  if (!std::isfinite(cfg.feedback_control.cusum_slack_k) ||
      cfg.feedback_control.cusum_slack_k < 0.1 || cfg.feedback_control.cusum_slack_k > 5.0) {
    error_out = "feedback_control.cusum_slack_sigma must be in [0.1, 5.0]";
    return false;
  }
  if (!std::isfinite(cfg.feedback_control.cusum_threshold_h) ||
      cfg.feedback_control.cusum_threshold_h < 1.0 ||
      cfg.feedback_control.cusum_threshold_h > 50.0) {
    error_out = "feedback_control.cusum_threshold_sigma must be in [1.0, 50.0]";
    return false;
  }
  if (cfg.feedback_control.settling_blank_seconds > 3600U) {
    error_out = "feedback_control.settling_blank_seconds must be in [0, 3600]";
    return false;
  }
  if (cfg.control_lease.manual_auto_revert_seconds > 86400U) {
    error_out = "control_lease.manual_auto_revert_seconds must be in [0, 86400]";
    return false;
  }
  if (cfg.control_lease.lease_ttl_seconds < 5U || cfg.control_lease.lease_ttl_seconds > 3600U) {
    error_out = "control_lease.lease_ttl_seconds must be in [5, 3600]";
    return false;
  }
  return true;
}

const char* ToString(DeploymentProfile v) noexcept {
  switch (v) {
    case DeploymentProfile::kLabBench: return "lab_bench";
    case DeploymentProfile::kFieldTbm: return "field_tbm";
    case DeploymentProfile::kFieldOpenSky: return "field_open_sky";
    case DeploymentProfile::kCustom: return "custom";
  }
  return "custom";
}

const char* ToString(FirmwareConvention v) noexcept {
  switch (v) {
    case FirmwareConvention::kFieldRelative: return "field_relative";
    case FirmwareConvention::kLabAbsolute: return "lab_absolute";
  }
  return "lab_absolute";
}

const char* ToString(HardwareThresholdPolicy v) noexcept {
  switch (v) {
    case HardwareThresholdPolicy::kFrozen: return "frozen";
    case HardwareThresholdPolicy::kSafetyGuardOnly: return "safety_guard_only";
    case HardwareThresholdPolicy::kDriftTrend: return "drift_trend";
    case HardwareThresholdPolicy::kRateStabilized: return "rate_stabilized";
  }
  return "frozen";
}

const char* ToString(RethresholdPolicy v) noexcept {
  switch (v) {
    case RethresholdPolicy::kFrozen: return "frozen";
    case RethresholdPolicy::kDriftDeadband: return "drift_deadband";
    case RethresholdPolicy::kMonitorOnly: return "monitor_only";
  }
  return "frozen";
}

const char* ToString(HotStripPolicy v) noexcept {
  switch (v) {
    case HotStripPolicy::kAlertOnly: return "alert_only";
    case HotStripPolicy::kBoundedMaskOverlay: return "bounded_mask_overlay";
  }
  return "bounded_mask_overlay";
}

const char* ToString(MotionPolicy v) noexcept {
  switch (v) {
    case MotionPolicy::kRecordWithPoseIov: return "track_continuous_iov";
    case MotionPolicy::kPauseRunsWhileMoving: return "split_run_on_move";
  }
  return "track_continuous_iov";
}

const char* ToString(AlignmentPolicy v) noexcept {
  switch (v) {
    case AlignmentPolicy::kStageForApproval: return "stage_for_approval";
    case AlignmentPolicy::kAutoShadowCanary: return "auto_shadow_canary";
    case AlignmentPolicy::kManualOnly: return "monitor_only";
  }
  return "stage_for_approval";
}

const char* ToString(ThresholdPreset v) noexcept {
  switch (v) {
    case ThresholdPreset::kLab3Sigma: return "lab_3sigma";
    case ThresholdPreset::kFieldTbm4Sigma: return "field_tbm_4sigma";
    case ThresholdPreset::kCustom: return "custom";
  }
  return "custom";
}

const char* ToString(MicrophonicsMode v) noexcept {
  switch (v) {
    case MicrophonicsMode::kRecordAndTag: return "record_and_tag";
    case MicrophonicsMode::kDualProfile: return "dual_profile";
    case MicrophonicsMode::kStandbyVibrationBackoff: return "standby_vibration_backoff";
  }
  return "record_and_tag";
}

CampaignConfig MakeDefaultLab3SigmaConfig() {
  CampaignConfig cfg{};
  cfg.schema_version = 1;
  cfg.campaign_name = "lab-3sigma-default";
  cfg.deployment_profile = DeploymentProfile::kLabBench;
  cfg.firmware_convention = FirmwareConvention::kLabAbsolute;
  cfg.hardware_threshold_policy = HardwareThresholdPolicy::kFrozen;
  cfg.rethreshold_policy = RethresholdPolicy::kFrozen;
  cfg.hot_strip_policy = HotStripPolicy::kBoundedMaskOverlay;
  cfg.motion_policy = MotionPolicy::kRecordWithPoseIov;
  cfg.trigger = TriggerPolicy{2U, 2U};
  cfg.thresholds.preset = ThresholdPreset::kLab3Sigma;
  cfg.thresholds.k_sigma = 3.0;
  cfg.baseline_schedule.startup_baseline = true;
  cfg.baseline_schedule.interval_seconds = 3600U;
  cfg.baseline_schedule.duration_seconds = 10U;
  cfg.rate_bands.abs_min_hz = 0.5;
  cfg.rate_bands.abs_max_hz = 250.0;
  cfg.rate_bands.canary_duration_seconds = 15U;
  cfg.control_lease.manual_auto_revert_enabled = false;
  cfg.control_lease.manual_auto_revert_seconds = 0U;
  cfg.control_lease.lease_ttl_seconds = 120U;
  return cfg;
}

CampaignConfig MakeDefaultFieldTbm4SigmaConfig() {
  CampaignConfig cfg = MakeDefaultLab3SigmaConfig();
  cfg.campaign_name = "field-tbm-4sigma-default";
  cfg.deployment_profile = DeploymentProfile::kFieldTbm;
  cfg.firmware_convention = FirmwareConvention::kFieldRelative;
  cfg.hardware_threshold_policy = HardwareThresholdPolicy::kFrozen;
  cfg.motion_policy = MotionPolicy::kRecordWithPoseIov;
  cfg.trigger = TriggerPolicy{2U, 3U};
  cfg.thresholds.preset = ThresholdPreset::kFieldTbm4Sigma;
  cfg.thresholds.k_sigma = 4.0;
  cfg.rate_bands.abs_min_hz = 0.2;
  cfg.rate_bands.abs_max_hz = 150.0;
  cfg.rate_bands.canary_duration_seconds = 20U;
  cfg.microphonics.policy = MicrophonicsMode::kRecordAndTag;
  cfg.control_lease.manual_auto_revert_enabled = true;
  cfg.control_lease.manual_auto_revert_seconds = 1800U;
  cfg.control_lease.lease_ttl_seconds = 300U;
  return cfg;
}

std::string SerializeCampaignConfigToJson(const CampaignConfig& cfg) {
  Json manual_arr = Json::array();
  for (const auto& c : cfg.thresholds.manual_mask_channels) {
    manual_arr.push_back(Json{{"adm", c.adm}, {"chip", c.chip}, {"ch", c.ch}});
  }
  const Json j{
      {"schema_version", cfg.schema_version},
      {"campaign_name", cfg.campaign_name},
      {"deployment_profile", ToString(cfg.deployment_profile)},
      {"firmware_convention", ToString(cfg.firmware_convention)},
      {"hardware_threshold_policy", ToString(cfg.hardware_threshold_policy)},
      {"rethreshold_policy", ToString(cfg.rethreshold_policy)},
      {"hot_strip_policy", ToString(cfg.hot_strip_policy)},
      {"motion_policy", ToString(cfg.motion_policy)},
      {"alignment_policy", ToString(cfg.alignment_policy)},
      {"trigger",
       {
           {"fired_strips", cfg.trigger.fired_strips},
           {"trigger_layers", cfg.trigger.trigger_layers},
       }},
      {"thresholds",
       {
           {"preset", ToString(cfg.thresholds.preset)},
           {"k_sigma", cfg.thresholds.k_sigma},
           {"min_delta_adc", cfg.thresholds.min_delta_adc},
           {"max_delta_adc", cfg.thresholds.max_delta_adc},
           {"field_relative_mask_wire", cfg.thresholds.field_relative_mask_wire},
           {"lab_absolute_mask_wire", cfg.thresholds.lab_absolute_mask_wire},
           {"drift_deadband_mean_adc", cfg.thresholds.drift_deadband_mean_adc},
           {"drift_deadband_sigma_ratio", cfg.thresholds.drift_deadband_sigma_ratio},
           {"manual_mask_channels", std::move(manual_arr)},
       }},
      {"baseline_schedule",
       {
           {"startup_baseline", cfg.baseline_schedule.startup_baseline},
           {"interval_seconds", cfg.baseline_schedule.interval_seconds},
           {"duration_seconds", cfg.baseline_schedule.duration_seconds},
           {"min_frames_per_adm", cfg.baseline_schedule.min_frames_per_adm},
           {"cooldown_seconds", cfg.baseline_schedule.cooldown_seconds},
           {"max_deferral_seconds", cfg.baseline_schedule.max_deferral_seconds},
           {"max_deadtime_fraction", cfg.baseline_schedule.max_deadtime_fraction},
       }},
      {"health_budgets",
       {
           {"plane_warn_masked_frac", cfg.health_budgets.plane_warn_masked_frac},
           {"plane_max_masked_frac", cfg.health_budgets.plane_max_masked_frac},
           {"chi2_ndf_max", cfg.health_budgets.chi2_ndf_max},
           {"sigma_inflation_max_ratio", cfg.health_budgets.sigma_inflation_max_ratio},
       }},
      {"rate_bands",
       {
           {"abs_min_hz", cfg.rate_bands.abs_min_hz},
           {"abs_max_hz", cfg.rate_bands.abs_max_hz},
           {"canary_duration_seconds", cfg.rate_bands.canary_duration_seconds},
           {"relative_warn_ratio", cfg.rate_bands.relative_warn_ratio},
           {"runaway_hz", cfg.rate_bands.runaway_hz},
           {"runaway_hold_seconds", cfg.rate_bands.runaway_hold_seconds},
       }},
      {"microphonics",
       {
           {"policy", ToString(cfg.microphonics.policy)},
           {"coherent_strip_threshold", cfg.microphonics.coherent_strip_threshold},
           {"excavating_burst_rate_hz", cfg.microphonics.excavating_burst_rate_hz},
           {"excavating_enter_seconds", cfg.microphonics.excavating_enter_seconds},
           {"quiet_exit_seconds", cfg.microphonics.quiet_exit_seconds},
           {"excavating_k_sigma", cfg.microphonics.excavating_k_sigma},
           {"backoff_max_mb_per_s", cfg.microphonics.backoff_max_mb_per_s},
       }},
      {"feedback_control",
       {
           {"ewma_alpha", cfg.feedback_control.slow_ewma_alpha},
           {"cusum_slack_sigma", cfg.feedback_control.cusum_slack_k},
           {"cusum_threshold_sigma", cfg.feedback_control.cusum_threshold_h},
           {"settling_blank_seconds", cfg.feedback_control.settling_blank_seconds},
       }},
      {"control_lease",
       {
           {"manual_auto_revert_enabled", cfg.control_lease.manual_auto_revert_enabled},
           {"manual_auto_revert_seconds", cfg.control_lease.manual_auto_revert_seconds},
           {"lease_ttl_seconds", cfg.control_lease.lease_ttl_seconds},
       }},
  };
  return j.dump(2);
}

bool LoadCampaignConfigFromTomlFile(const std::string& path,
                                    CampaignConfig& out,
                                    std::string& error_out) {
  try {
    const toml::table tbl = toml::parse_file(path);
    return ParseCampaignJson(TomlTableToJson(tbl), out, error_out);
  } catch (const std::exception& e) {
    error_out = std::string("failed to parse TOML campaign config: ") + e.what();
    return false;
  }
}

bool LoadCampaignConfigFromJsonString(std::string_view json_text,
                                      CampaignConfig& out,
                                      std::string& error_out) {
  try {
    const Json j = Json::parse(json_text.begin(), json_text.end());
    return ParseCampaignJson(j, out, error_out);
  } catch (const std::exception& e) {
    error_out = std::string("failed to parse JSON campaign config: ") + e.what();
    return false;
  }
}

bool LoadCampaignConfigFromJsonFile(const std::string& path,
                                    CampaignConfig& out,
                                    std::string& error_out) {
  std::ifstream ifs(path);
  if (!ifs.is_open()) {
    error_out = "failed to open campaign config file: " + path;
    return false;
  }
  try {
    Json j = Json::parse(ifs);
    return ParseCampaignJson(j, out, error_out);
  } catch (const std::exception& e) {
    error_out = std::string("failed to parse JSON campaign config: ") + e.what();
    return false;
  }
}

bool LoadCampaignConfigAuto(const std::string& path,
                            CampaignConfig& out,
                            std::string& error_out) {
  if (EndsWith(path, ".toml")) {
    return LoadCampaignConfigFromTomlFile(path, out, error_out);
  }
  return LoadCampaignConfigFromJsonFile(path, out, error_out);
}

}  // namespace muon::instrument
