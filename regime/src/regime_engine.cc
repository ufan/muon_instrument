#include "muon/regime/regime_engine.hh"

#include <time.h>

#include <algorithm>
#include <cctype>
#include <cmath>
#include <fstream>
#include <numeric>
#include <sstream>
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

namespace muon::regime {

namespace {

using Json = nlohmann::json;

std::string ReadLinuxBootId() {
  std::ifstream ifs("/proc/sys/kernel/random/boot_id");
  std::string id;
  if (ifs.is_open() && std::getline(ifs, id)) {
    while (!id.empty() && (id.back() == '\n' || id.back() == '\r' || id.back() == ' ')) {
      id.pop_back();
    }
    if (!id.empty()) {
      return id;
    }
  }
  return "boot-local-fallback";
}

std::string ToLowerAscii(std::string s) {
  for (char& c : s) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  return s;
}

std::string TrimAscii(std::string s) {
  std::size_t a = 0;
  while (a < s.size() && (s[a] == ' ' || s[a] == '\t' || s[a] == '\r' || s[a] == '\n')) {
    ++a;
  }
  std::size_t b = s.size();
  while (b > a &&
         (s[b - 1] == ' ' || s[b - 1] == '\t' || s[b - 1] == '\r' || s[b - 1] == '\n')) {
    --b;
  }
  return s.substr(a, b - a);
}

bool TryExtractInt64(const Json& j, const char* key, std::int64_t& out) {
  if (!j.contains(key)) return false;
  const auto& v = j[key];
  if (v.is_number_integer()) {
    out = v.get<std::int64_t>();
    return true;
  }
  if (v.is_number_float()) {
    out = static_cast<std::int64_t>(std::llround(v.get<double>()));
    return true;
  }
  if (v.is_string()) {
    try {
      out = std::stoll(TrimAscii(v.get<std::string>()));
      return true;
    } catch (...) {
      return false;
    }
  }
  return false;
}

bool TryExtractUint64(const Json& j, const char* key, std::uint64_t& out) {
  std::int64_t tmp = 0;
  if (!TryExtractInt64(j, key, tmp) || tmp < 0) return false;
  out = static_cast<std::uint64_t>(tmp);
  return true;
}

bool TryExtractDouble(const Json& j, const char* key, double& out) {
  if (!j.contains(key)) return false;
  const auto& v = j[key];
  if (v.is_number()) {
    const double d = v.get<double>();
    if (std::isfinite(d)) {
      out = d;
      return true;
    }
    return false;
  }
  if (v.is_string()) {
    try {
      const double d = std::stod(TrimAscii(v.get<std::string>()));
      if (std::isfinite(d)) {
        out = d;
        return true;
      }
    } catch (...) {
      return false;
    }
  }
  return false;
}

bool ExtractVibrationMetrics(const Json& root,
                             const std::string& source_id,
                             bool& is_external,
                             double& vel_norm_mm_s,
                             double& max_dom_freq_hz,
                             bool& shock_detected) {
  const Json& s = (root.contains("sample") && root["sample"].is_object()) ? root["sample"] : root;

  const std::string zone = ToLowerAscii(s.value("zone", std::string{}));
  const std::string src_lower = ToLowerAscii(source_id);
  if (zone == "external") {
    is_external = true;
  } else if (zone == "internal") {
    is_external = false;
  } else {
    is_external = (src_lower.find("internal") == std::string::npos &&
                   src_lower.find("vib_int") == std::string::npos);
  }

  vel_norm_mm_s = 0.0;
  bool got_vel = TryExtractDouble(s, "vel_norm_mm_s", vel_norm_mm_s);
  if (!got_vel && s.contains("vel_mm_s")) {
    const auto& v = s["vel_mm_s"];
    if (v.is_object()) {
      double vx = 0.0;
      double vy = 0.0;
      double vz = 0.0;
      const bool hx = TryExtractDouble(v, "x", vx);
      const bool hy = TryExtractDouble(v, "y", vy);
      const bool hz = TryExtractDouble(v, "z", vz);
      if (hx || hy || hz) {
        vel_norm_mm_s = std::sqrt(vx * vx + vy * vy + vz * vz);
        got_vel = true;
      }
    } else if (v.is_number()) {
      vel_norm_mm_s = std::abs(v.get<double>());
      got_vel = true;
    }
  }

  max_dom_freq_hz = 0.0;
  bool got_freq = false;
  if (s.contains("dom_freq_hz")) {
    const auto& f = s["dom_freq_hz"];
    if (f.is_object()) {
      double fx = 0.0;
      double fy = 0.0;
      double fz = 0.0;
      TryExtractDouble(f, "x", fx);
      TryExtractDouble(f, "y", fy);
      TryExtractDouble(f, "z", fz);
      max_dom_freq_hz = std::max({std::abs(fx), std::abs(fy), std::abs(fz)});
      got_freq = true;
    } else if (f.is_number()) {
      max_dom_freq_hz = std::abs(f.get<double>());
      got_freq = true;
    }
  }

  shock_detected = s.value("shock_detected", false);
  return got_vel || got_freq || s.contains("shock_detected");
}

bool IsFresh(const ExtractedTierEstimate& est,
             std::uint64_t ref_utc_ns,
             std::uint64_t holdover_ttl_ns) noexcept {
  if (!est.valid) return false;
  if (est.explicit_end_utc_ns > 0ULL && ref_utc_ns <= est.explicit_end_utc_ns &&
      ref_utc_ns >= est.event_time_utc_ns) {
    return true;
  }
  if (ref_utc_ns <= est.event_time_utc_ns) return true;
  return (ref_utc_ns - est.event_time_utc_ns) <= holdover_ttl_ns;
}

std::string ContextIntervalJsonString(const ContextInterval& ci) {
  Json j = {
      {"campaign_id", ci.campaign_id},
      {"revision", ci.revision},
      {"noise_level", std::string(ToString(ci.noise_level))},
      {"motion_state", std::string(ToString(ci.motion_state))},
      {"regime_label", ci.regime_label},
      {"confidence", ci.confidence},
      {"origin_tier", std::string(ToString(ci.origin_tier))},
      {"start_utc_ns", ci.start_utc_ns},
      {"end_utc_ns", ci.end_utc_ns},
  };
  return j.dump();
}

std::string RingIntervalJsonString(const TbmRingInterval& ri) {
  Json j = {
      {"ring_no", ri.ring_no},
      {"start_utc_ns", ri.start_utc_ns},
      {"end_utc_ns", ri.end_utc_ns},
      {"origin_tier", std::string(ToString(ri.origin_tier))},
      {"revision", ri.revision},
  };
  if (ri.has_chainage_m) {
    j["chainage_m"] = ri.chainage_m;
  }
  return j.dump();
}

}  // namespace

// ---------------------------------------------------------------------------
// OfficialLogExtractor
// ---------------------------------------------------------------------------

bool OfficialLogExtractor::ParsePayload(const SignalObservation& obs,
                                        ExtractedTierEstimate& out,
                                        std::string& error_out) {
  out = ExtractedTierEstimate{};
  Json j;
  try {
    j = Json::parse(obs.payload_json.empty() ? "{}" : obs.payload_json);
  } catch (const std::exception& e) {
    error_out = std::string("invalid official_log JSON: ") + e.what();
    return false;
  }
  if (!j.is_object()) {
    error_out = "official_log payload must be a JSON object";
    return false;
  }

  // Merge nested `shield_raw` (stringified JSON from MySQL detector_api or nested object) cleanly.
  if (j.contains("shield_raw")) {
    Json raw_obj;
    if (j["shield_raw"].is_string()) {
      raw_obj = Json::parse(j["shield_raw"].get<std::string>(), nullptr, false);
    } else if (j["shield_raw"].is_object()) {
      raw_obj = j["shield_raw"];
    }
    if (raw_obj.is_object()) {
      for (auto it = raw_obj.begin(); it != raw_obj.end(); ++it) {
        if (!j.contains(it.key())) {
          j[it.key()] = it.value();
        }
      }
    }
  }

  if (j.contains("is_valid")) {
    const auto& iv = j["is_valid"];
    if ((iv.is_boolean() && !iv.get<bool>()) ||
        (iv.is_number_integer() && iv.get<std::int64_t>() == 0)) {
      out.valid = false;
      error_out = "official_log record marked is_valid=0";
      return false;
    }
  }
  if (j.contains("valid")) {
    const auto& vv = j["valid"];
    if ((vv.is_boolean() && !vv.get<bool>()) ||
        (vv.is_number_integer() && vv.get<std::int64_t>() == 0)) {
      out.valid = false;
      error_out = "official_log record marked valid=false";
      return false;
    }
  }

  out.origin_tier = OriginTier::kOfficialLog;
  out.event_time_utc_ns = obs.event_time_utc_ns;
  out.confidence = j.value("confidence", 0.95);

  std::string raw_state;
  if (j.contains("SHIELD_STATE") && j["SHIELD_STATE"].is_string()) {
    raw_state = TrimAscii(j["SHIELD_STATE"].get<std::string>());
  } else if (j.contains("shield_state") && j["shield_state"].is_string()) {
    raw_state = TrimAscii(j["shield_state"].get<std::string>());
  } else if (j.contains("tbm_state") && j["tbm_state"].is_string()) {
    raw_state = TrimAscii(j["tbm_state"].get<std::string>());
  } else if (j.contains("state") && j["state"].is_string()) {
    raw_state = TrimAscii(j["state"].get<std::string>());
  }

  const std::string lower_state = ToLowerAscii(raw_state);
  bool matched_state = false;
  if (raw_state == "掘进" || lower_state == "excavating" || lower_state == "tbm_excavating" ||
      lower_state == "boring") {
    out.noise_level = NoiseLevel::kElevatedCoherent;
    out.motion_state = MotionState::kMoving;
    out.regime_label = "tbm_excavating";
    matched_state = true;
  } else if (raw_state == "拼装" || lower_state == "ring_build" || lower_state == "tbm_ring_build" ||
             lower_state == "erecting") {
    out.noise_level = NoiseLevel::kQuiet;
    out.motion_state = MotionState::kStationary;
    out.regime_label = "tbm_ring_build";
    matched_state = true;
  } else if (raw_state == "停止" || lower_state == "stopped" || lower_state == "tbm_stopped" ||
             lower_state == "idle" || lower_state == "standby") {
    out.noise_level = NoiseLevel::kQuiet;
    out.motion_state = MotionState::kStationary;
    out.regime_label = "tbm_stopped";
    matched_state = true;
  } else {
    // Allow explicit schema fields if present in pre-normalized official logs.
    if (j.contains("noise_level") && j["noise_level"].is_string()) {
      matched_state = ParseNoiseLevel(j["noise_level"].get<std::string>(), out.noise_level);
    }
    if (j.contains("motion_state") && j["motion_state"].is_string()) {
      ParseMotionState(j["motion_state"].get<std::string>(), out.motion_state);
    }
    if (j.contains("regime_label") && j["regime_label"].is_string()) {
      out.regime_label = j["regime_label"].get<std::string>();
      matched_state = true;
    }
  }

  std::int64_t ring_val = 0;
  if (TryExtractInt64(j, "ring_no", ring_val) || TryExtractInt64(j, "ring_number", ring_val) ||
      TryExtractInt64(j, "RING_NO", ring_val) || TryExtractInt64(j, "RING_NUMBER", ring_val) ||
      TryExtractInt64(j, "CURRENT_RINGNUM", ring_val)) {
    out.has_ring_no = true;
    out.ring_no = ring_val;
    if (!matched_state) {
      // Pure shield_ring record without SHIELD_STATE defaults to ring record context.
      out.noise_level = NoiseLevel::kQuiet;
      out.motion_state = MotionState::kStationary;
      out.regime_label = "tbm_ring_record";
      matched_state = true;
    }
  }

  double chain_val = 0.0;
  if (TryExtractDouble(j, "chainage_m", chain_val) || TryExtractDouble(j, "chainage", chain_val) ||
      TryExtractDouble(j, "CHAINAGE_M", chain_val) || TryExtractDouble(j, "real_mileage", chain_val) ||
      TryExtractDouble(j, "REAL_MILEAGE", chain_val)) {
    out.has_chainage_m = true;
    out.chainage_m = chain_val;
  }

  std::uint64_t end_ns = 0;
  if (TryExtractUint64(j, "end_utc_ns", end_ns) || TryExtractUint64(j, "ring_end_utc_ns", end_ns)) {
    out.explicit_end_utc_ns = end_ns;
  }

  std::uint64_t rev = 0;
  if (TryExtractUint64(j, "revision", rev) && rev >= 1ULL) {
    out.explicit_revision = static_cast<std::uint32_t>(rev);
  }

  if (!matched_state && !out.has_ring_no) {
    error_out = "official_log payload missing recognized SHIELD_STATE / shield_state / ring_no";
    return false;
  }

  out.valid = true;
  return true;
}

bool OfficialLogExtractor::UpdateLive(const SignalObservation& obs,
                                      ExtractedTierEstimate& out,
                                      std::string& error_out) {
  ExtractedTierEstimate parsed{};
  if (!ParsePayload(obs, parsed, error_out)) {
    return false;
  }
  // Carry forward last known live ring_no / chainage_m if an official state update omits them.
  if (!parsed.has_ring_no && latest_.valid && latest_.has_ring_no) {
    parsed.has_ring_no = true;
    parsed.ring_no = latest_.ring_no;
  }
  if (!parsed.has_chainage_m && latest_.valid && latest_.has_chainage_m &&
      (!parsed.has_ring_no || !latest_.has_ring_no || parsed.ring_no == latest_.ring_no)) {
    parsed.has_chainage_m = true;
    parsed.chainage_m = latest_.chainage_m;
  }
  latest_ = parsed;
  out = latest_;
  return true;
}

// ---------------------------------------------------------------------------
// VibrationRegimeExtractor
// ---------------------------------------------------------------------------

VibrationRegimeExtractor::VibrationRegimeExtractor(const RegimeEngineConfig& cfg) : cfg_(cfg) {}

void VibrationRegimeExtractor::StepChannel(ChannelTracker& ch,
                                           std::uint64_t event_time_utc_ns,
                                           double vel_norm_mm_s,
                                           double max_dom_freq_hz,
                                           bool shock_detected) {
  ch.initialized = true;
  ch.last_event_utc_ns = event_time_utc_ns;

  const std::size_t sta_cap = std::max<std::size_t>(1U, cfg_.vib_sta_window_samples);
  const std::size_t lta_cap = std::max<std::size_t>(2U, cfg_.vib_lta_window_samples);

  const double default_ambient_lta = std::max(0.05, cfg_.vib_quiet_vel_max_mm_s * 0.5);
  const double lta_before =
      ch.lta_samples.empty()
          ? default_ambient_lta
          : (std::accumulate(ch.lta_samples.begin(), ch.lta_samples.end(), 0.0) /
             static_cast<double>(ch.lta_samples.size()));

  ch.sta_samples.push_back(vel_norm_mm_s);
  while (ch.sta_samples.size() > sta_cap) {
    ch.sta_samples.pop_front();
  }
  const double sta = std::accumulate(ch.sta_samples.begin(), ch.sta_samples.end(), 0.0) /
                     static_cast<double>(ch.sta_samples.size());
  const double safe_lta = std::max(0.02, lta_before);
  const double sta_lta = sta / safe_lta;
  ch.last_sta_lta_ratio = sta_lta;

  const bool is_extreme_sample =
      (vel_norm_mm_s >= cfg_.vib_extreme_vel_min_mm_s) ||
      (shock_detected && vel_norm_mm_s >= cfg_.vib_excavating_vel_min_mm_s * 2.0);
  const bool is_excavating_sample =
      (vel_norm_mm_s >= cfg_.vib_excavating_vel_min_mm_s &&
       max_dom_freq_hz >= cfg_.vib_excavating_freq_min_hz);
  const bool is_quiet_sample =
      (!shock_detected && vel_norm_mm_s <= cfg_.vib_quiet_vel_max_mm_s);

  // Update background LTA only on quiet samples while in kQuiet so sustained TBM boring
  // does not wash out the pre-event ambient noise floor.
  if (ch.current_noise == NoiseLevel::kQuiet && is_quiet_sample) {
    ch.lta_samples.push_back(std::max(0.02, vel_norm_mm_s));
    while (ch.lta_samples.size() > lta_cap) {
      ch.lta_samples.pop_front();
    }
  }

  const std::uint32_t req_extreme = std::max<std::uint32_t>(1U, cfg_.vib_extreme_enter_samples);
  const std::uint32_t req_enter = std::max<std::uint32_t>(1U, cfg_.vib_hysteresis_enter_samples);
  const std::uint32_t req_exit = std::max<std::uint32_t>(1U, cfg_.vib_hysteresis_exit_samples);

  if (is_extreme_sample) {
    ++ch.extreme_count;
    ++ch.enter_count;
    ch.exit_count = 0;
    if (ch.extreme_count >= req_extreme && sta_lta >= cfg_.vib_sta_lta_enter_ratio) {
      ch.current_noise = NoiseLevel::kExtreme;
      ch.current_label = "vib_extreme_shock";
    } else if (ch.current_noise == NoiseLevel::kQuiet && ch.enter_count >= req_enter &&
               sta_lta >= cfg_.vib_sta_lta_enter_ratio) {
      ch.current_noise = NoiseLevel::kElevatedCoherent;
      ch.current_label = "vib_excavating";
    }
    return;
  }

  ch.extreme_count = 0;

  if (is_excavating_sample) {
    ++ch.enter_count;
    ch.exit_count = 0;
    if (ch.current_noise == NoiseLevel::kQuiet) {
      if (ch.enter_count >= req_enter && sta_lta >= cfg_.vib_sta_lta_enter_ratio) {
        ch.current_noise = NoiseLevel::kElevatedCoherent;
        ch.current_label = "vib_excavating";
      }
    } else if (ch.current_noise == NoiseLevel::kExtreme && ch.enter_count >= req_exit) {
      // Step down from extreme shock to steady excavating once extreme shock subsides.
      ch.current_noise = NoiseLevel::kElevatedCoherent;
      ch.current_label = "vib_excavating";
    }
    return;
  }

  // Non-excavating sample resets enter_count so isolated single-sample spikes never accumulate.
  ch.enter_count = 0;

  if (is_quiet_sample) {
    if (ch.current_noise != NoiseLevel::kQuiet) {
      ++ch.exit_count;
      if (ch.exit_count >= req_exit && sta <= cfg_.vib_quiet_vel_max_mm_s &&
          (sta_lta <= cfg_.vib_sta_lta_exit_ratio || sta <= cfg_.vib_quiet_vel_max_mm_s)) {
        ch.current_noise = NoiseLevel::kQuiet;
        ch.current_label = "vib_quiet";
        ch.exit_count = 0;
      }
    }
  } else {
    // Intermediate band (between quiet_max and excavating_min): hold current state (hysteresis).
    ch.exit_count = 0;
  }
}

bool VibrationRegimeExtractor::UpdateLive(const SignalObservation& obs,
                                          std::uint64_t holdover_ttl_ns,
                                          ExtractedTierEstimate& out,
                                          std::string& error_out) {
  Json j;
  try {
    j = Json::parse(obs.payload_json.empty() ? "{}" : obs.payload_json);
  } catch (const std::exception& e) {
    error_out = std::string("invalid vibration JSON: ") + e.what();
    return false;
  }
  if (!j.is_object()) {
    error_out = "vibration payload must be a JSON object";
    return false;
  }

  // Support explicit pre-classified external_sensor observations if provided.
  if (j.contains("noise_level") && j["noise_level"].is_string() && !j.contains("vel_mm_s") &&
      !j.contains("vel_norm_mm_s") && !j.contains("sample")) {
    NoiseLevel nl = NoiseLevel::kQuiet;
    if (!ParseNoiseLevel(j["noise_level"].get<std::string>(), nl)) {
      error_out = "invalid noise_level in external_sensor payload";
      return false;
    }
    fused_latest_ = ExtractedTierEstimate{};
    fused_latest_.valid = true;
    fused_latest_.origin_tier = OriginTier::kExternalSensor;
    fused_latest_.event_time_utc_ns = obs.event_time_utc_ns;
    fused_latest_.noise_level = nl;
    fused_latest_.motion_state = MotionState::kStationary;
    fused_latest_.regime_label = j.value(
        "regime_label",
        nl == NoiseLevel::kExtreme
            ? std::string("vib_extreme_shock")
            : (nl == NoiseLevel::kElevatedCoherent ? std::string("vib_excavating")
                                                   : std::string("vib_quiet")));
    fused_latest_.confidence = j.value("confidence", 0.85);
    out = fused_latest_;
    return true;
  }

  bool is_ext = true;
  double vel = 0.0;
  double freq = 0.0;
  bool shock = false;
  if (!ExtractVibrationMetrics(j, obs.source_id, is_ext, vel, freq, shock)) {
    error_out = "vibration payload missing vel_norm_mm_s / vel_mm_s / dom_freq_hz";
    return false;
  }

  if (is_ext) {
    StepChannel(ext_channel_, obs.event_time_utc_ns, vel, freq, shock);
  } else {
    StepChannel(int_channel_, obs.event_time_utc_ns, vel, freq, shock);
  }

  const bool ext_fresh =
      ext_channel_.initialized &&
      (obs.event_time_utc_ns <= ext_channel_.last_event_utc_ns ||
       (obs.event_time_utc_ns - ext_channel_.last_event_utc_ns) <= holdover_ttl_ns);
  const bool int_fresh =
      int_channel_.initialized &&
      (obs.event_time_utc_ns <= int_channel_.last_event_utc_ns ||
       (obs.event_time_utc_ns - int_channel_.last_event_utc_ns) <= holdover_ttl_ns);

  fused_latest_ = ExtractedTierEstimate{};
  fused_latest_.valid = true;
  fused_latest_.origin_tier = OriginTier::kExternalSensor;
  fused_latest_.event_time_utc_ns = obs.event_time_utc_ns;
  fused_latest_.motion_state = MotionState::kStationary;

  if (ext_fresh) {
    // Prefer unattenuated external rock sensor while keeping safety max if internal box is shocked.
    fused_latest_.noise_level = ext_channel_.current_noise;
    fused_latest_.regime_label = ext_channel_.current_label;
    fused_latest_.confidence = 0.88;
    if (int_fresh &&
        static_cast<int>(int_channel_.current_noise) > static_cast<int>(ext_channel_.current_noise)) {
      fused_latest_.noise_level = int_channel_.current_noise;
      fused_latest_.regime_label = int_channel_.current_label;
    }
  } else if (int_fresh) {
    fused_latest_.noise_level = int_channel_.current_noise;
    fused_latest_.regime_label = int_channel_.current_label;
    fused_latest_.confidence = 0.80;
  }

  out = fused_latest_;
  return true;
}

bool VibrationRegimeExtractor::ParsePointStateless(const RegimeEngineConfig& cfg,
                                                   const SignalObservation& obs,
                                                   ExtractedTierEstimate& out,
                                                   std::string& error_out) {
  out = ExtractedTierEstimate{};
  Json j;
  try {
    j = Json::parse(obs.payload_json.empty() ? "{}" : obs.payload_json);
  } catch (const std::exception& e) {
    error_out = std::string("invalid vibration JSON: ") + e.what();
    return false;
  }
  if (!j.is_object()) {
    error_out = "vibration payload must be a JSON object";
    return false;
  }

  out.origin_tier = OriginTier::kExternalSensor;
  out.event_time_utc_ns = obs.event_time_utc_ns;
  out.motion_state = MotionState::kStationary;
  out.confidence = j.value("confidence", 0.85);
  TryExtractUint64(j, "end_utc_ns", out.explicit_end_utc_ns);

  if (j.contains("noise_level") && j["noise_level"].is_string()) {
    if (!ParseNoiseLevel(j["noise_level"].get<std::string>(), out.noise_level)) {
      error_out = "invalid noise_level in vibration backfill";
      return false;
    }
    out.regime_label = j.value(
        "regime_label",
        out.noise_level == NoiseLevel::kExtreme
            ? std::string("vib_extreme_shock")
            : (out.noise_level == NoiseLevel::kElevatedCoherent ? std::string("vib_excavating")
                                                                : std::string("vib_quiet")));
    out.valid = true;
    return true;
  }

  bool is_ext = true;
  double vel = 0.0;
  double freq = 0.0;
  bool shock = false;
  if (!ExtractVibrationMetrics(j, obs.source_id, is_ext, vel, freq, shock)) {
    error_out = "vibration backfill missing velocity/frequency metrics";
    return false;
  }
  (void)is_ext;
  if (vel >= cfg.vib_extreme_vel_min_mm_s ||
      (shock && vel >= cfg.vib_excavating_vel_min_mm_s * 2.0)) {
    out.noise_level = NoiseLevel::kExtreme;
    out.regime_label = "vib_extreme_shock";
  } else if (vel >= cfg.vib_excavating_vel_min_mm_s && freq >= cfg.vib_excavating_freq_min_hz) {
    out.noise_level = NoiseLevel::kElevatedCoherent;
    out.regime_label = "vib_excavating";
  } else {
    out.noise_level = NoiseLevel::kQuiet;
    out.regime_label = "vib_quiet";
  }
  out.valid = true;
  return true;
}

// ---------------------------------------------------------------------------
// DqmIntrinsicExtractor
// ---------------------------------------------------------------------------

DqmIntrinsicExtractor::DqmIntrinsicExtractor(const RegimeEngineConfig& cfg) : cfg_(cfg) {}

bool DqmIntrinsicExtractor::UpdateLive(const SignalObservation& obs,
                                       ExtractedTierEstimate& out,
                                       std::string& error_out) {
  Json j;
  try {
    j = Json::parse(obs.payload_json.empty() ? "{}" : obs.payload_json);
  } catch (const std::exception& e) {
    error_out = std::string("invalid dqm JSON: ") + e.what();
    return false;
  }
  if (!j.is_object()) {
    error_out = "dqm payload must be a JSON object";
    return false;
  }

  ExtractedTierEstimate est{};
  est.valid = true;
  est.origin_tier = OriginTier::kMuonIntrinsic;
  est.event_time_utc_ns = obs.event_time_utc_ns;
  est.motion_state = MotionState::kStationary;
  est.confidence = j.value("confidence", 0.70);

  NoiseLevel explicit_nl = NoiseLevel::kQuiet;
  if (j.contains("muon_intrinsic_noise_level") && j["muon_intrinsic_noise_level"].is_string() &&
      ParseNoiseLevel(j["muon_intrinsic_noise_level"].get<std::string>(), explicit_nl)) {
    est.noise_level = explicit_nl;
    est.regime_label =
        (explicit_nl == NoiseLevel::kQuiet) ? "dqm_quiet" : "dqm_coherent_burst";
  } else if (j.contains("noise_level") && j["noise_level"].is_string() &&
             ParseNoiseLevel(j["noise_level"].get<std::string>(), explicit_nl)) {
    est.noise_level = explicit_nl;
    est.regime_label =
        (explicit_nl == NoiseLevel::kQuiet) ? "dqm_quiet" : "dqm_coherent_burst";
  } else {
    const std::string reg = ToLowerAscii(j.value("regime", std::string{}));
    double burst_rate_hz = 0.0;
    const bool has_rate = TryExtractDouble(j, "coherent_burst_rate_hz", burst_rate_hz);

    std::uint64_t burst_count = 0;
    bool has_count = TryExtractUint64(j, "coherent_burst_count", burst_count);
    if (!has_count && j.contains("event") && j["event"].is_object()) {
      has_count = TryExtractUint64(j["event"], "coherent_burst_count", burst_count);
    }

    double computed_rate_hz = burst_rate_hz;
    if (!has_rate && has_count && has_prev_burst_ && obs.event_time_utc_ns > prev_event_utc_ns_ &&
        burst_count >= prev_burst_count_) {
      const double dt_s =
          static_cast<double>(obs.event_time_utc_ns - prev_event_utc_ns_) * 1e-9;
      if (dt_s > 0.0) {
        computed_rate_hz = static_cast<double>(burst_count - prev_burst_count_) / dt_s;
      }
    }
    const bool had_prev_burst = has_prev_burst_;
    if (has_count) {
      has_prev_burst_ = true;
      prev_burst_count_ = burst_count;
      prev_event_utc_ns_ = obs.event_time_utc_ns;
    }

    const bool explicit_excav = (reg == "excavating");
    const bool above_enter =
        (computed_rate_hz >= cfg_.coherent_burst_rate_hz) ||
        (!has_rate && !had_prev_burst && has_count &&
         burst_count >= cfg_.coherent_burst_count_threshold);
    const bool below_exit = (computed_rate_hz < cfg_.coherent_burst_rate_hz * 0.5);

    if (explicit_excav) {
      burst_active_ = true;
      burst_enter_streak_ = 3U;
      burst_exit_streak_ = 0U;
    } else if (!burst_active_) {
      if (above_enter) {
        ++burst_enter_streak_;
        if (burst_enter_streak_ >= 3U) {
          burst_active_ = true;
          burst_exit_streak_ = 0U;
        }
      } else {
        burst_enter_streak_ = 0U;
      }
    } else {
      if (below_exit) {
        ++burst_exit_streak_;
        if (burst_exit_streak_ >= 5U) {
          burst_active_ = false;
          burst_enter_streak_ = 0U;
        }
      } else {
        burst_exit_streak_ = 0U;
      }
    }

    if (burst_active_) {
      est.noise_level = cfg_.muon_intrinsic_noise_level;
      est.regime_label = "dqm_coherent_burst";
    } else {
      est.noise_level = NoiseLevel::kQuiet;
      est.regime_label = "dqm_quiet";
    }
  }

  if (j.contains("regime_label") && j["regime_label"].is_string()) {
    est.regime_label = j["regime_label"].get<std::string>();
  }

  latest_ = est;
  out = latest_;
  return true;
}

bool DqmIntrinsicExtractor::ParsePointStateless(const RegimeEngineConfig& cfg,
                                                const SignalObservation& obs,
                                                ExtractedTierEstimate& out,
                                                std::string& error_out) {
  DqmIntrinsicExtractor tmp(cfg);
  return tmp.UpdateLive(obs, out, error_out);
}

// ---------------------------------------------------------------------------
// RegimeEngine
// ---------------------------------------------------------------------------

std::uint64_t RegimeEngine::NowUtcNs() noexcept {
  timespec ts{};
  ::clock_gettime(CLOCK_REALTIME, &ts);
  if (ts.tv_sec < 0) return 0;
  return static_cast<std::uint64_t>(ts.tv_sec) * 1000000000ULL +
         static_cast<std::uint64_t>(ts.tv_nsec);
}

std::uint64_t RegimeEngine::NowMonoNs() noexcept {
  timespec ts{};
  ::clock_gettime(CLOCK_MONOTONIC, &ts);
  if (ts.tv_sec < 0) return 0;
  return static_cast<std::uint64_t>(ts.tv_sec) * 1000000000ULL +
         static_cast<std::uint64_t>(ts.tv_nsec);
}

RegimeEngine::RegimeEngine(RegimeEngineConfig config, RegimeStore* store)
    : cfg_(std::move(config)),
      store_(store),
      boot_id_(ReadLinuxBootId()),
      vibration_extractor_(cfg_),
      dqm_extractor_(cfg_) {
  live_state_.observed_utc_ns = NowUtcNs();
  live_state_.observed_mono_ns = NowMonoNs();
  live_state_.noise_level = NoiseLevel::kQuiet;
  live_state_.motion_state = MotionState::kStationary;
  live_state_.regime_label = "quiet";
  live_state_.confidence = 1.0;
  live_state_.origin_tier = OriginTier::kHoldover;
  live_state_.disagreement_active = false;

  HydrateExistingBackfillFromStoreLocked();
}

void RegimeEngine::AttachServer(IRegimeServer* server) {
  std::lock_guard<std::mutex> lk(mu_);
  server_ = server;
}

void RegimeEngine::HydrateExistingBackfillFromStoreLocked() {
  if (store_ == nullptr || !store_->is_open()) return;
  std::string err;
  std::vector<ContextInterval> cis;
  if (store_->QueryContextIntervals(2U, 0ULL, cis, err)) {
    for (const auto& ci : cis) {
      QueueBackfillContextLocked(ci, ci.start_utc_ns);
    }
  }
  std::vector<TbmRingInterval> ris;
  if (store_->QueryTbmRingIntervals(2U, 0ULL, ris, err)) {
    for (const auto& ri : ris) {
      QueueBackfillRingLocked(ri, ri.start_utc_ns);
    }
  }
}

IngestResult RegimeEngine::IngestObservation(const SignalObservation& obs) {
  return IngestObservations(std::vector<SignalObservation>{obs});
}

IngestResult RegimeEngine::IngestObservations(const std::vector<SignalObservation>& observations) {
  return IngestObservations(observations, false, 0ULL);
}

IngestResult RegimeEngine::IngestObservations(const std::vector<SignalObservation>& observations,
                                                bool replay_mode,
                                                std::uint64_t reference_utc_ns) {
  std::lock_guard<std::mutex> lk(mu_);
  IngestResult res{};
  if (observations.empty()) {
    if (replay_mode && reference_utc_ns > 0ULL && has_open_live_context_) {
      RecomputeLiveFusionLocked(reference_utc_ns, NowMonoNs());
    }
    res.state = live_state_;
    return res;
  }

  std::vector<SignalObservation> live_batch;
  std::vector<SignalObservation> delayed_batch;
  live_batch.reserve(observations.size());
  delayed_batch.reserve(observations.size());

  const std::uint64_t fallback_now_ns =
      (reference_utc_ns > 0ULL) ? reference_utc_ns : NowUtcNs();
  for (auto obs : observations) {
    if (obs.source_id.empty()) {
      res.ok = false;
      res.status_code = 400;
      res.error_code = "INVALID_OBSERVATION";
      res.detail = "source_id must not be empty";
      res.state = live_state_;
      return res;
    }
    if (obs.ingested_at_utc_ns == 0ULL || (replay_mode && reference_utc_ns > 0ULL)) {
      obs.ingested_at_utc_ns = fallback_now_ns;
    }
    if (obs.event_time_utc_ns == 0ULL) {
      obs.event_time_utc_ns = obs.ingested_at_utc_ns;
    }

    if (store_ != nullptr && store_->is_open()) {
      std::string db_err;
      if (!store_->AppendObservation(obs, db_err)) {
        res.ok = false;
        res.status_code = 500;
        res.error_code = "STORE_APPEND_FAILED";
        res.detail = db_err;
        res.state = live_state_;
        return res;
      }
      if (cfg_.observation_retention_ns > 0ULL && cfg_.observation_prune_interval_rows > 0U) {
        ++observations_since_last_prune_;
        if (observations_since_last_prune_ >= cfg_.observation_prune_interval_rows) {
          observations_since_last_prune_ = 0U;
          const std::uint64_t prune_now =
              (replay_mode && reference_utc_ns > 0ULL) ? reference_utc_ns : obs.ingested_at_utc_ns;
          if (prune_now > cfg_.observation_retention_ns) {
            std::uint64_t pruned = 0U;
            std::string prune_err;
            (void)store_->PruneObservationsOlderThan(
                prune_now - cfg_.observation_retention_ns, pruned, prune_err);
          }
        }
      }
    }

    const std::uint64_t effective_now =
        (replay_mode && reference_utc_ns > 0ULL) ? reference_utc_ns : obs.ingested_at_utc_ns;
    const std::uint64_t lag_ns =
        (effective_now > obs.event_time_utc_ns) ? (effective_now - obs.event_time_utc_ns) : 0ULL;
    if (lag_ns <= cfg_.max_live_lag_ns ||
        (replay_mode && reference_utc_ns > 0ULL && obs.event_time_utc_ns <= reference_utc_ns &&
         (obs.origin_tier == OriginTier::kOfficialLog ||
          obs.origin_tier == OriginTier::kExternalSensor ||
          obs.origin_tier == OriginTier::kMuonIntrinsic))) {
      live_batch.push_back(std::move(obs));
    } else {
      delayed_batch.push_back(std::move(obs));
    }
  }

  for (const auto& obs : live_batch) {
    std::string err;
    if (!ProcessLiveObservationLocked(obs, err)) {
      res.ok = false;
      res.status_code = 400;
      res.error_code = "EXTRACTOR_PARSE_FAILED";
      res.detail = err;
      res.state = live_state_;
      return res;
    }
    ++counters_.observations_ingested_total;
    ++counters_.live_observations_total;
    ++res.ingested_count;
    ++res.live_count;
  }

  if (!delayed_batch.empty()) {
    std::size_t reconciled = 0;
    std::string err;
    if (!ProcessBackfillBatchLocked(delayed_batch, reconciled, err)) {
      res.ok = false;
      res.status_code = 400;
      res.error_code = "BACKFILL_RECONCILE_FAILED";
      res.detail = err;
      res.state = live_state_;
      return res;
    }
    counters_.observations_ingested_total += delayed_batch.size();
    counters_.backfill_observations_total += delayed_batch.size();
    res.ingested_count += delayed_batch.size();
    res.backfill_count += delayed_batch.size();
    res.reconciled_intervals += reconciled;
  }

  counters_.pending_backfill_items = pending_backfill_.size();
  res.state = live_state_;
  return res;
}

bool RegimeEngine::ProcessLiveObservationLocked(const SignalObservation& obs,
                                                std::string& error_out) {
  ExtractedTierEstimate est{};
  switch (obs.origin_tier) {
    case OriginTier::kOfficialLog:
      if (!official_extractor_.UpdateLive(obs, est, error_out)) return false;
      break;
    case OriginTier::kExternalSensor:
      if (!vibration_extractor_.UpdateLive(obs, cfg_.holdover_ttl_ns, est, error_out)) return false;
      break;
    case OriginTier::kMuonIntrinsic:
      if (!dqm_extractor_.UpdateLive(obs, est, error_out)) return false;
      break;
    case OriginTier::kHoldover:
      error_out = "cannot directly ingest synthetic holdover tier observation";
      return false;
  }

  const std::uint64_t ref_utc =
      has_open_live_context_ ? std::max(live_state_.observed_utc_ns, obs.event_time_utc_ns)
                             : obs.event_time_utc_ns;
  RecomputeLiveFusionLocked(ref_utc, NowMonoNs());
  return true;
}

void RegimeEngine::RecomputeLiveFusionLocked(std::uint64_t ref_utc_ns, std::uint64_t ref_mono_ns) {
  const ContextState prev = live_state_;
  const bool prev_had_open = has_open_live_context_;

  const auto& off = official_extractor_.latest();
  const auto& vib = vibration_extractor_.latest();
  const auto& dqm = dqm_extractor_.latest();

  const bool off_fresh = IsFresh(off, ref_utc_ns, cfg_.holdover_ttl_ns);
  const bool vib_fresh = IsFresh(vib, ref_utc_ns, cfg_.holdover_ttl_ns);
  const bool dqm_fresh = IsFresh(dqm, ref_utc_ns, cfg_.holdover_ttl_ns);

  ContextState next{};
  next.observed_utc_ns = ref_utc_ns;
  next.observed_mono_ns = ref_mono_ns > 0ULL ? ref_mono_ns : NowMonoNs();

  if (!off_fresh && !vib_fresh && !dqm_fresh) {
    // All live tiers expired -> holdover preserving conservative noise floor if previously set.
    next.origin_tier = OriginTier::kHoldover;
    next.noise_level = prev_had_open ? prev.noise_level : NoiseLevel::kQuiet;
    next.motion_state = MotionState::kStationary;
    next.regime_label = prev_had_open ? "holdover" : "quiet";
    next.confidence = prev_had_open ? 0.50 : 1.0;
    next.disagreement_active = false;
    next.has_ring_no = prev.has_ring_no;
    next.ring_no = prev.ring_no;
    next.has_chainage_m = prev.has_chainage_m;
    next.chainage_m = prev.chainage_m;
  } else {
    // Select primary context by tier priority: official_log > external_sensor > muon_intrinsic.
    ExtractedTierEstimate primary{};
    if (off_fresh) {
      primary = off;
    } else if (vib_fresh) {
      primary = vib;
    } else {
      primary = dqm;
    }

    // Conservative safety max on noise_level across ALL fresh tiers!
    NoiseLevel max_noise = primary.noise_level;
    if (off_fresh) max_noise = MaxNoiseLevel(max_noise, off.noise_level);
    if (vib_fresh) max_noise = MaxNoiseLevel(max_noise, vib.noise_level);
    if (dqm_fresh) max_noise = MaxNoiseLevel(max_noise, dqm.noise_level);

    const bool safety_disagreement =
        (static_cast<std::uint8_t>(max_noise) > static_cast<std::uint8_t>(primary.noise_level));

    next.noise_level = max_noise;
    next.motion_state = primary.motion_state;
    next.regime_label = primary.regime_label;
    next.confidence = safety_disagreement ? std::min(primary.confidence, 0.75) : primary.confidence;
    next.origin_tier = primary.origin_tier;
    next.disagreement_active = safety_disagreement;

    if (off_fresh && off.has_ring_no) {
      next.has_ring_no = true;
      next.ring_no = off.ring_no;
      next.has_chainage_m = off.has_chainage_m;
      next.chainage_m = off.chainage_m;
    } else {
      next.has_ring_no = prev.has_ring_no;
      next.ring_no = prev.ring_no;
      next.has_chainage_m = prev.has_chainage_m;
      next.chainage_m = prev.chainage_m;
    }
  }

  if (next.disagreement_active && !prev.disagreement_active) {
    ++counters_.disagreements_total;
  }

  const bool state_changed =
      !prev_had_open || prev.noise_level != next.noise_level ||
      prev.motion_state != next.motion_state || prev.regime_label != next.regime_label ||
      prev.origin_tier != next.origin_tier;

  const bool ring_changed =
      next.has_ring_no && (!has_open_live_ring_ || open_live_ring_.ring_no != next.ring_no);

  live_state_ = next;
  RecordLiveIntervalsLocked(ref_utc_ns, state_changed, ring_changed);
}

void RegimeEngine::RecordLiveIntervalsLocked(std::uint64_t transition_utc_ns,
                                             bool state_changed,
                                             bool ring_changed) {
  std::string ignored_err;
  if (state_changed) {
    if (has_open_live_context_) {
      open_live_context_.end_utc_ns =
          std::max(open_live_context_.start_utc_ns, transition_utc_ns);
      if (store_ != nullptr && store_->is_open()) {
        store_->UpsertContextInterval(open_live_context_, ignored_err);
      }
    }

    open_live_context_ = ContextInterval{};
    open_live_context_.campaign_id = cfg_.campaign_id;
    open_live_context_.revision = 1U;
    open_live_context_.noise_level = live_state_.noise_level;
    open_live_context_.motion_state = live_state_.motion_state;
    open_live_context_.regime_label = live_state_.regime_label;
    open_live_context_.confidence = live_state_.confidence;
    open_live_context_.origin_tier = live_state_.origin_tier;
    open_live_context_.start_utc_ns = transition_utc_ns;
    open_live_context_.end_utc_ns = 0ULL;
    has_open_live_context_ = true;

    if (store_ != nullptr && store_->is_open()) {
      store_->UpsertContextInterval(open_live_context_, ignored_err);
    }
    ++counters_.context_transitions_total;

    EmitCloudEventLocked("muon.regime.context_transition",
                         live_state_.disagreement_active ? "degraded" : "ok",
                         "Live operational context transitioned to " + live_state_.regime_label,
                         ContextIntervalJsonString(open_live_context_));
  }

  if (ring_changed) {
    if (has_open_live_ring_) {
      open_live_ring_.end_utc_ns = std::max(open_live_ring_.start_utc_ns, transition_utc_ns);
      if (store_ != nullptr && store_->is_open()) {
        store_->UpsertTbmRingInterval(open_live_ring_, ignored_err);
      }
    }

    open_live_ring_ = TbmRingInterval{};
    open_live_ring_.ring_no = live_state_.ring_no;
    open_live_ring_.has_chainage_m = live_state_.has_chainage_m;
    open_live_ring_.chainage_m = live_state_.chainage_m;
    open_live_ring_.start_utc_ns = transition_utc_ns;
    open_live_ring_.end_utc_ns = 0ULL;
    open_live_ring_.origin_tier = live_state_.origin_tier;
    open_live_ring_.revision = 1U;
    has_open_live_ring_ = true;

    if (store_ != nullptr && store_->is_open()) {
      store_->UpsertTbmRingInterval(open_live_ring_, ignored_err);
    }
    ++counters_.ring_transitions_total;

    EmitCloudEventLocked("muon.regime.ring_transition",
                         "ok",
                         "Live TBM ring transitioned to " + std::to_string(open_live_ring_.ring_no),
                         RingIntervalJsonString(open_live_ring_));
  } else if (has_open_live_ring_ && live_state_.has_chainage_m &&
             (!open_live_ring_.has_chainage_m ||
              std::abs(open_live_ring_.chainage_m - live_state_.chainage_m) > 1e-6)) {
    open_live_ring_.has_chainage_m = true;
    open_live_ring_.chainage_m = live_state_.chainage_m;
    if (store_ != nullptr && store_->is_open()) {
      store_->UpsertTbmRingInterval(open_live_ring_, ignored_err);
    }
  }
}

bool RegimeEngine::ProcessBackfillBatchLocked(const std::vector<SignalObservation>& delayed_batch,
                                              std::size_t& reconciled_out,
                                              std::string& error_out) {
  reconciled_out = 0;

  // Sort delayed batch chronologically by event_time_utc_ns without touching live_state_!
  std::vector<SignalObservation> sorted = delayed_batch;
  std::stable_sort(sorted.begin(),
                   sorted.end(),
                   [](const SignalObservation& a, const SignalObservation& b) {
                     return a.event_time_utc_ns < b.event_time_utc_ns;
                   });

  struct ParsedBackfill {
    SignalObservation obs;
    ExtractedTierEstimate est;
  };
  std::vector<ParsedBackfill> parsed;
  parsed.reserve(sorted.size());

  for (const auto& obs : sorted) {
    ExtractedTierEstimate est{};
    switch (obs.origin_tier) {
      case OriginTier::kOfficialLog:
        if (!OfficialLogExtractor::ParsePayload(obs, est, error_out)) return false;
        break;
      case OriginTier::kExternalSensor:
        if (!VibrationRegimeExtractor::ParsePointStateless(cfg_, obs, est, error_out)) return false;
        break;
      case OriginTier::kMuonIntrinsic:
        if (!DqmIntrinsicExtractor::ParsePointStateless(cfg_, obs, est, error_out)) return false;
        break;
      case OriginTier::kHoldover:
        error_out = "cannot backfill synthetic holdover tier";
        return false;
    }
    parsed.push_back(ParsedBackfill{obs, std::move(est)});
  }

  // Determine next revision >= 2 when updating overlapping historical timestamps.
  auto next_ctx_revision_for = [this](std::uint64_t start_ns, std::uint32_t hint_rev) -> std::uint32_t {
    std::uint32_t rev = std::max<std::uint32_t>(2U, hint_rev);
    if (store_ != nullptr && store_->is_open()) {
      std::vector<ContextInterval> existing;
      std::string err;
      if (store_->QueryContextIntervals(2U, start_ns, existing, err)) {
        for (const auto& e : existing) {
          if (e.campaign_id == cfg_.campaign_id && e.start_utc_ns == start_ns && e.revision >= rev) {
            rev = e.revision + 1U;
          }
        }
      }
    }
    return rev;
  };

  auto next_ring_revision_for = [this](std::int64_t ring_no,
                                       std::uint64_t start_ns,
                                       std::uint32_t hint_rev) -> std::uint32_t {
    std::uint32_t rev = std::max<std::uint32_t>(2U, hint_rev);
    if (store_ != nullptr && store_->is_open()) {
      std::vector<TbmRingInterval> existing;
      std::string err;
      if (store_->QueryTbmRingIntervals(2U, start_ns, existing, err)) {
        for (const auto& e : existing) {
          if (e.ring_no == ring_no && e.start_utc_ns == start_ns && e.revision >= rev) {
            rev = e.revision + 1U;
          }
        }
      }
    }
    return rev;
  };

  // Reconcile ContextIntervals across the delayed batch.
  std::vector<std::pair<ContextInterval, std::uint64_t>> ctx_to_commit;
  for (std::size_t i = 0; i < parsed.size(); ++i) {
    const auto& cur = parsed[i];
    if (has_open_backfill_context_ &&
        cur.est.event_time_utc_ns >= open_backfill_context_.start_utc_ns) {
      const bool same_ctx =
          (open_backfill_context_.noise_level == cur.est.noise_level &&
           open_backfill_context_.motion_state == cur.est.motion_state &&
           open_backfill_context_.regime_label == cur.est.regime_label &&
           open_backfill_context_.origin_tier == cur.est.origin_tier);
      if (same_ctx) {
        if (cur.est.explicit_end_utc_ns > open_backfill_context_.end_utc_ns) {
          open_backfill_context_.end_utc_ns = cur.est.explicit_end_utc_ns;
        }
        continue;
      }
      if (open_backfill_context_.end_utc_ns == 0ULL) {
        open_backfill_context_.end_utc_ns = cur.est.event_time_utc_ns;
        ctx_to_commit.emplace_back(open_backfill_context_, cur.obs.ingested_at_utc_ns);
      }
      has_open_backfill_context_ = false;
    }

    ContextInterval ci{};
    ci.campaign_id = cfg_.campaign_id;
    ci.revision = next_ctx_revision_for(cur.est.event_time_utc_ns, cur.est.explicit_revision);
    ci.noise_level = cur.est.noise_level;
    ci.motion_state = cur.est.motion_state;
    ci.regime_label = cur.est.regime_label;
    ci.confidence = cur.est.confidence;
    ci.origin_tier = cur.est.origin_tier;
    ci.start_utc_ns = cur.est.event_time_utc_ns;
    ci.end_utc_ns = cur.est.explicit_end_utc_ns;

    // Look ahead within the batch to bound end_utc_ns if a subsequent transition follows.
    if (ci.end_utc_ns == 0ULL) {
      std::size_t j = i + 1U;
      while (j < parsed.size()) {
        const auto& nxt = parsed[j].est;
        const bool same =
            (nxt.noise_level == ci.noise_level && nxt.motion_state == ci.motion_state &&
             nxt.regime_label == ci.regime_label && nxt.origin_tier == ci.origin_tier);
        if (!same) {
          ci.end_utc_ns = nxt.event_time_utc_ns;
          break;
        }
        if (nxt.explicit_end_utc_ns > ci.end_utc_ns) {
          ci.end_utc_ns = nxt.explicit_end_utc_ns;
        }
        i = j;  // Coalesce identical consecutive observations.
        ++j;
      }
    }

    ctx_to_commit.emplace_back(ci, cur.obs.ingested_at_utc_ns);
    if (ci.end_utc_ns == 0ULL) {
      open_backfill_context_ = ci;
      has_open_backfill_context_ = true;
    } else {
      has_open_backfill_context_ = false;
    }
  }

  // Reconcile TbmRingIntervals across delayed observations carrying ring_no.
  std::vector<std::pair<TbmRingInterval, std::uint64_t>> rings_to_commit;
  for (std::size_t i = 0; i < parsed.size(); ++i) {
    const auto& cur = parsed[i];
    if (!cur.est.has_ring_no) continue;

    if (has_open_backfill_ring_ &&
        cur.est.event_time_utc_ns >= open_backfill_ring_.start_utc_ns) {
      if (open_backfill_ring_.ring_no == cur.est.ring_no) {
        if (cur.est.has_chainage_m) {
          open_backfill_ring_.has_chainage_m = true;
          open_backfill_ring_.chainage_m = cur.est.chainage_m;
        }
        if (cur.est.explicit_end_utc_ns > open_backfill_ring_.end_utc_ns) {
          open_backfill_ring_.end_utc_ns = cur.est.explicit_end_utc_ns;
        }
        continue;
      }
      if (open_backfill_ring_.end_utc_ns == 0ULL) {
        open_backfill_ring_.end_utc_ns = cur.est.event_time_utc_ns;
        rings_to_commit.emplace_back(open_backfill_ring_, cur.obs.ingested_at_utc_ns);
      }
      has_open_backfill_ring_ = false;
    }

    TbmRingInterval ri{};
    ri.ring_no = cur.est.ring_no;
    ri.has_chainage_m = cur.est.has_chainage_m;
    ri.chainage_m = cur.est.chainage_m;
    ri.start_utc_ns = cur.est.event_time_utc_ns;
    ri.end_utc_ns = cur.est.explicit_end_utc_ns;
    ri.origin_tier = cur.est.origin_tier;
    ri.revision =
        next_ring_revision_for(cur.est.ring_no, cur.est.event_time_utc_ns, cur.est.explicit_revision);

    if (ri.end_utc_ns == 0ULL) {
      for (std::size_t j = i + 1U; j < parsed.size(); ++j) {
        const auto& nxt = parsed[j].est;
        if (!nxt.has_ring_no) continue;
        if (nxt.ring_no != ri.ring_no) {
          ri.end_utc_ns = nxt.event_time_utc_ns;
          break;
        }
        if (nxt.has_chainage_m) {
          ri.has_chainage_m = true;
          ri.chainage_m = nxt.chainage_m;
        }
        if (nxt.explicit_end_utc_ns > ri.end_utc_ns) {
          ri.end_utc_ns = nxt.explicit_end_utc_ns;
        }
        i = j;
      }
    }

    rings_to_commit.emplace_back(ri, cur.obs.ingested_at_utc_ns);
    if (ri.end_utc_ns == 0ULL) {
      open_backfill_ring_ = ri;
      has_open_backfill_ring_ = true;
    } else {
      has_open_backfill_ring_ = false;
    }
  }

  for (const auto& [ci, ing_ns] : ctx_to_commit) {
    if (store_ != nullptr && store_->is_open()) {
      if (!store_->UpsertContextInterval(ci, error_out)) return false;
    }
    QueueBackfillContextLocked(ci, ing_ns);
    ++reconciled_out;
  }

  for (const auto& [ri, ing_ns] : rings_to_commit) {
    if (store_ != nullptr && store_->is_open()) {
      if (!store_->UpsertTbmRingInterval(ri, error_out)) return false;
    }
    QueueBackfillRingLocked(ri, ing_ns);
    ++reconciled_out;
  }

  if (reconciled_out > 0U) {
    Json ev_data = {
        {"reconciled_intervals", reconciled_out},
        {"context_intervals_count", ctx_to_commit.size()},
        {"tbm_ring_intervals_count", rings_to_commit.size()},
        {"next_backfill_id", next_backfill_id_},
    };
    EmitCloudEventLocked("muon.regime.backfill_reconciled",
                         "ok",
                         "Reconciled delayed historical backfill intervals",
                         ev_data.dump());
  }
  return true;
}

void RegimeEngine::QueueBackfillContextLocked(const ContextInterval& ci,
                                              std::uint64_t ingested_at_utc_ns) {
  PendingBackfillItem item{};
  item.id = ++next_backfill_id_;
  item.kind = BackfillKind::kContextInterval;
  item.ingested_at_utc_ns = ingested_at_utc_ns;
  item.context_interval = ci;
  pending_backfill_.push_back(std::move(item));
  while (pending_backfill_.size() > std::max<std::size_t>(16U, cfg_.max_pending_backfill_items)) {
    pending_backfill_.pop_front();
  }
}

void RegimeEngine::QueueBackfillRingLocked(const TbmRingInterval& ri,
                                           std::uint64_t ingested_at_utc_ns) {
  PendingBackfillItem item{};
  item.id = ++next_backfill_id_;
  item.kind = BackfillKind::kTbmRingInterval;
  item.ingested_at_utc_ns = ingested_at_utc_ns;
  item.ring_interval = ri;
  pending_backfill_.push_back(std::move(item));
  while (pending_backfill_.size() > std::max<std::size_t>(16U, cfg_.max_pending_backfill_items)) {
    pending_backfill_.pop_front();
  }
}

void RegimeEngine::ResetForReplay() {
  std::lock_guard<std::mutex> lk(mu_);
  official_extractor_ = OfficialLogExtractor();
  vibration_extractor_ = VibrationRegimeExtractor(cfg_);
  dqm_extractor_ = DqmIntrinsicExtractor(cfg_);
  live_state_ = ContextState{};
  has_open_live_context_ = false;
  open_live_context_ = ContextInterval{};
  has_open_live_ring_ = false;
  open_live_ring_ = TbmRingInterval{};
}

void RegimeEngine::Tick(std::uint64_t now_utc_ns, std::uint64_t now_mono_ns, bool /*replay_mode*/) {
  std::lock_guard<std::mutex> lk(mu_);
  if (!has_open_live_context_) return;
  RecomputeLiveFusionLocked(now_utc_ns > 0ULL ? now_utc_ns : NowUtcNs(),
                            now_mono_ns > 0ULL ? now_mono_ns : NowMonoNs());
}

ContextState RegimeEngine::CurrentState() const {
  std::lock_guard<std::mutex> lk(mu_);
  return live_state_;
}

RegimeStatusSnapshot RegimeEngine::SnapshotStatus() const {
  std::lock_guard<std::mutex> lk(mu_);
  RegimeStatusSnapshot snap{};
  snap.instance_id = cfg_.instance_id;
  snap.campaign_id = cfg_.campaign_id;
  snap.boot_id = boot_id_;
  snap.sync_state = "synced_ntp";
  snap.uncertainty_ns = 10000000ULL;
  snap.health = live_state_.disagreement_active ? "degraded" : "ok";
  snap.state = live_state_;
  snap.counters = counters_;
  snap.counters.pending_backfill_items = pending_backfill_.size();
  return snap;
}

BackfillQueryResult RegimeEngine::DrainOrQueryBackfill(std::uint64_t since_id,
                                                       std::size_t limit) const {
  std::lock_guard<std::mutex> lk(mu_);
  BackfillQueryResult out{};
  out.since_id = since_id;
  out.next_id = since_id;
  const std::size_t max_items = std::max<std::size_t>(1U, limit);

  for (const auto& item : pending_backfill_) {
    if (item.id <= since_id) continue;
    out.items.push_back(item);
    out.next_id = item.id;
    if (out.items.size() >= max_items) {
      break;
    }
  }
  if (out.items.empty() && next_backfill_id_ > since_id && pending_backfill_.empty()) {
    out.next_id = next_backfill_id_;
  }
  return out;
}

BackfillWindowResult RegimeEngine::QueryBackfillWindow(std::uint64_t start_utc_ns,
                                                       std::uint64_t end_utc_ns,
                                                       std::size_t limit) const {
  std::lock_guard<std::mutex> lk(mu_);
  BackfillWindowResult out{};
  const std::size_t max_items = std::max<std::size_t>(1U, limit);

  auto matches_window = [start_utc_ns, end_utc_ns](std::uint64_t s, std::uint64_t e) -> bool {
    if (end_utc_ns > 0ULL) {
      const bool after_start = (e == 0ULL) || (e >= start_utc_ns);
      const bool before_end = (s <= end_utc_ns);
      return after_start && before_end;
    }
    return (start_utc_ns == 0ULL) || (s >= start_utc_ns) || (e > 0ULL && e >= start_utc_ns);
  };

  if (store_ != nullptr && store_->is_open()) {
    std::vector<ContextInterval> db_ctx;
    std::vector<TbmRingInterval> db_rings;
    std::string ignored_err;
    if (store_->QueryContextIntervals(2U, 0ULL, db_ctx, ignored_err)) {
      for (auto& ci : db_ctx) {
        if (matches_window(ci.start_utc_ns, ci.end_utc_ns)) {
          out.intervals.push_back(std::move(ci));
          if (out.intervals.size() >= max_items) break;
        }
      }
    }
    if (store_->QueryTbmRingIntervals(2U, 0ULL, db_rings, ignored_err)) {
      for (auto& ri : db_rings) {
        if (matches_window(ri.start_utc_ns, ri.end_utc_ns)) {
          out.ring_intervals.push_back(std::move(ri));
          if (out.ring_intervals.size() >= max_items) break;
        }
      }
    }
    return out;
  }

  for (const auto& item : pending_backfill_) {
    if (item.kind == BackfillKind::kContextInterval) {
      if (out.intervals.size() < max_items &&
          matches_window(item.context_interval.start_utc_ns, item.context_interval.end_utc_ns)) {
        out.intervals.push_back(item.context_interval);
      }
    } else {
      if (out.ring_intervals.size() < max_items &&
          matches_window(item.ring_interval.start_utc_ns, item.ring_interval.end_utc_ns)) {
        out.ring_intervals.push_back(item.ring_interval);
      }
    }
  }
  return out;
}

std::string RegimeEngine::RenderOpenMetrics() const {
  const auto snap = SnapshotStatus();
  std::ostringstream oss;
  oss << "# HELP muon_regime_noise_level Current fused noise level (0=quiet,1=elevated_coherent,2=extreme).\n"
      << "# TYPE muon_regime_noise_level gauge\n"
      << "muon_regime_noise_level " << static_cast<int>(snap.state.noise_level) << "\n"
      << "# HELP muon_regime_motion_state Current fused motion state (0=stationary,1=moving).\n"
      << "# TYPE muon_regime_motion_state gauge\n"
      << "muon_regime_motion_state " << static_cast<int>(snap.state.motion_state) << "\n"
      << "# HELP muon_regime_disagreement_active Safety disagreement override active (0 or 1).\n"
      << "# TYPE muon_regime_disagreement_active gauge\n"
      << "muon_regime_disagreement_active " << (snap.state.disagreement_active ? 1 : 0) << "\n"
      << "# HELP muon_regime_confidence Current fused context confidence [0,1].\n"
      << "# TYPE muon_regime_confidence gauge\n"
      << "muon_regime_confidence " << snap.state.confidence << "\n"
      << "# HELP muon_regime_observations_ingested Counts total observations ingested.\n"
      << "# TYPE muon_regime_observations_ingested counter\n"
      << "muon_regime_observations_ingested_total " << snap.counters.observations_ingested_total
      << "\n"
      << "# HELP muon_regime_backfill_observations Counts delayed backfill observations ingested.\n"
      << "# TYPE muon_regime_backfill_observations counter\n"
      << "muon_regime_backfill_observations_total " << snap.counters.backfill_observations_total
      << "\n"
      << "# HELP muon_regime_context_transitions Counts live operational context transitions.\n"
      << "# TYPE muon_regime_context_transitions counter\n"
      << "muon_regime_context_transitions_total " << snap.counters.context_transitions_total << "\n"
      << "# HELP muon_regime_ring_transitions Counts live TBM ring transitions.\n"
      << "# TYPE muon_regime_ring_transitions counter\n"
      << "muon_regime_ring_transitions_total " << snap.counters.ring_transitions_total << "\n"
      << "# HELP muon_regime_disagreements Counts safety disagreement episodes.\n"
      << "# TYPE muon_regime_disagreements counter\n"
      << "muon_regime_disagreements_total " << snap.counters.disagreements_total << "\n"
      << "# EOF\n";
  return oss.str();
}

void RegimeEngine::EmitCloudEventLocked(const std::string& type,
                                        const std::string& severity,
                                        const std::string& message,
                                        const std::string& data_json) {
  if (server_ == nullptr) return;
  RegimeCloudEvent ev{};
  ev.seq = ++event_seq_;
  ev.id = "reg-evt-" + std::to_string(ev.seq);
  ev.source = "/muon/regime/" + cfg_.instance_id;
  ev.type = type;
  ev.severity = severity;
  ev.message = message;
  ev.data_json = data_json;
  server_->PublishEvent(ev);
}

}  // namespace muon::regime
