#include "muon/telem_historian/telem_historian.hh"

#include <errno.h>
#include <fcntl.h>
#include <sqlite3.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <iomanip>
#include <sstream>
#include <utility>

#include <nlohmann/json.hpp>

#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/env.pb.h"
#include "muon/v1/gas.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/instrument_control.pb.h"
#include "muon/v1/lv.pb.h"
#include "muon/v1/pose.pb.h"
#include "muon/v1/regime.pb.h"
#include "muon/v1/telemetry.pb.h"
#include "muon/v1/vibration.pb.h"

namespace muon::telem_historian {

namespace {

using Json = nlohmann::json;

bool IsInprocEndpoint(std::string_view ep) noexcept {
  return ep.rfind("inproc://", 0U) == 0U;
}

bool EndsWith(std::string_view str, std::string_view suffix) noexcept {
  return str.size() >= suffix.size() &&
         str.compare(str.size() - suffix.size(), suffix.size(), suffix) == 0;
}

std::string SanitizeName(std::string_view s) {
  std::string out;
  out.reserve(s.size());
  for (char ch : s) {
    const unsigned char u = static_cast<unsigned char>(ch);
    if (std::isalnum(u) != 0 || ch == '_') {
      out.push_back(ch);
    } else if (ch == '-' || ch == '/' || ch == '.') {
      out.push_back('_');
    }
  }
  return out.empty() ? std::string("unknown") : out;
}

std::string EscapeLpTag(std::string_view s) {
  std::string out;
  out.reserve(s.size());
  for (char ch : s) {
    if (ch == ',' || ch == '=' || ch == ' ') {
      out.push_back('\\');
    }
    if (ch == '\n' || ch == '\r') {
      out.push_back(' ');
    } else {
      out.push_back(ch);
    }
  }
  return out.empty() ? std::string("none") : out;
}

std::string EscapeLpString(std::string_view s) {
  std::string out;
  out.reserve(s.size() + 2U);
  for (char ch : s) {
    if (ch == '"' || ch == '\\') {
      out.push_back('\\');
    }
    if (ch == '\n' || ch == '\r') {
      out.push_back(' ');
    } else {
      out.push_back(ch);
    }
  }
  return out;
}

void FlattenJsonObject(const Json& obj,
                       const std::string& prefix,
                       std::map<std::string, FieldValue>& fields) {
  if (!obj.is_object()) {
    return;
  }
  for (auto it = obj.begin(); it != obj.end(); ++it) {
    const std::string key =
        prefix.empty() ? SanitizeName(it.key()) : (prefix + "_" + SanitizeName(it.key()));
    const auto& v = it.value();
    if (v.is_object()) {
      FlattenJsonObject(v, key, fields);
    } else if (v.is_boolean()) {
      fields[key] = v.get<bool>();
    } else if (v.is_number_integer()) {
      fields[key] = static_cast<std::int64_t>(v.get<std::int64_t>());
    } else if (v.is_number_unsigned()) {
      fields[key] = static_cast<std::int64_t>(v.get<std::uint64_t>());
    } else if (v.is_number_float()) {
      const double dv = v.get<double>();
      if (std::isfinite(dv)) {
        fields[key] = dv;
      }
    } else if (v.is_string()) {
      fields[key] = v.get<std::string>();
    }
  }
}

std::uint64_t ExtractSourceUtcNsFromJson(const Json& j, bool& has_src) {
  has_src = false;
  auto try_ts = [&](const Json& obj) -> std::uint64_t {
    if (obj.is_object() && obj.contains("utc_ns") &&
        (obj["utc_ns"].is_number_unsigned() || obj["utc_ns"].is_number_integer())) {
      const auto v = obj["utc_ns"].get<std::uint64_t>();
      if (v > 0ULL) {
        has_src = true;
        return v;
      }
    }
    return 0ULL;
  };
  if (j.contains("observed_at")) {
    const auto v = try_ts(j["observed_at"]);
    if (has_src) return v;
  }
  if (j.contains("sample") && j["sample"].is_object() && j["sample"].contains("observed_at")) {
    const auto v = try_ts(j["sample"]["observed_at"]);
    if (has_src) return v;
  }
  if (j.contains("state") && j["state"].is_object() && j["state"].contains("observed_at")) {
    const auto v = try_ts(j["state"]["observed_at"]);
    if (has_src) return v;
  }
  if (j.contains("attitude") && j["attitude"].is_object() && j["attitude"].contains("observed_at")) {
    const auto v = try_ts(j["attitude"]["observed_at"]);
    if (has_src) return v;
  }
  if (j.contains("event_time_utc_ns") &&
      (j["event_time_utc_ns"].is_number_unsigned() ||
       j["event_time_utc_ns"].is_number_integer())) {
    const auto v = j["event_time_utc_ns"].get<std::uint64_t>();
    if (v > 0ULL) {
      has_src = true;
      return v;
    }
  }
  return 0ULL;
}

void ApplyProtoTimestamp(const muon::v1::Timestamp& ts,
                         std::uint64_t ingested_utc_ns,
                         TelemetryPoint& pt) {
  pt.ingested_at_utc_ns = ingested_utc_ns;
  if (ts.utc_ns() > 0ULL) {
    pt.event_time_utc_ns = ts.utc_ns();
    pt.has_source_event_time = true;
  } else {
    pt.event_time_utc_ns = ingested_utc_ns;
    pt.has_source_event_time = false;
  }
}

std::string HealthLabel(muon::v1::Health h) {
  switch (h) {
    case muon::v1::HEALTH_OK:
      return "ok";
    case muon::v1::HEALTH_DEGRADED:
      return "degraded";
    case muon::v1::HEALTH_FAULT:
      return "fault";
    default:
      return "unspecified";
  }
}

TelemetryPoint MakeBasePoint(const std::string& station_id,
                             const std::string& domain,
                             const std::string& instance_id,
                             const std::string& measurement,
                             std::uint64_t ingested_utc_ns) {
  TelemetryPoint pt{};
  pt.measurement = measurement;
  pt.station_id = station_id;
  pt.domain = domain;
  pt.instance_id = instance_id.empty() ? domain : instance_id;
  pt.ingested_at_utc_ns = ingested_utc_ns;
  pt.event_time_utc_ns = ingested_utc_ns;
  return pt;
}

}  // namespace

std::uint64_t TelemHistorian::NowUtcNs() noexcept {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
}

std::uint64_t TelemHistorian::NowMonoNs() noexcept {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

bool ProjectDomainStatusJson(const std::string& station_id,
                             const std::string& domain,
                             const std::string& instance_id,
                             const std::string& raw_json,
                             std::uint64_t ingested_at_utc_ns,
                             TelemetryPoint& out,
                             std::string& error_out) {
  Json j;
  try {
    j = Json::parse(raw_json);
    if (!j.is_object()) {
      error_out = "telemetry JSON root must be an object";
      return false;
    }
  } catch (const std::exception& ex) {
    error_out = ex.what();
    return false;
  }

  out = TelemetryPoint{};
  out.station_id = station_id.empty() ? "station-01" : station_id;
  out.domain = domain.empty() ? "unknown" : domain;
  out.instance_id = instance_id.empty() ? out.domain : instance_id;
  out.measurement = "muon_" + SanitizeName(out.domain);
  out.ingested_at_utc_ns = ingested_at_utc_ns;

  bool has_src = false;
  const std::uint64_t src_ns = ExtractSourceUtcNsFromJson(j, has_src);
  out.has_source_event_time = has_src;
  out.event_time_utc_ns = has_src ? src_ns : ingested_at_utc_ns;

  FlattenJsonObject(j, "", out.fields);
  if (out.fields.empty()) {
    out.fields["alive"] = true;
  }
  return true;
}

bool ProjectStateBusMessage(const std::string& station_id,
                            std::string_view topic,
                            std::string_view payload,
                            std::uint64_t ingested_at_utc_ns,
                            std::vector<TelemetryPoint>& out_points,
                            std::string& error_out) {
  out_points.clear();
  const std::string t(topic);

  auto check_parse = [&](bool ok, const char* msg_name) {
    if (!ok) {
      error_out = std::string("failed to parse ") + msg_name + " on topic " + t;
    }
    return ok;
  };

  if (t == "state/daq/status" || (t.rfind("state/daq/", 0U) == 0U && EndsWith(t, "/status"))) {
    muon::v1::DaqStatus st;
    if (!check_parse(st.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "DaqStatus")) {
      return false;
    }
    TelemetryPoint pt = MakeBasePoint(station_id, "daq", st.identity().instance_id(), "muon_daq",
                                      ingested_at_utc_ns);
    ApplyProtoTimestamp(st.observed_at(), ingested_at_utc_ns, pt);
    pt.fields["health"] = HealthLabel(st.health());
    pt.fields["state"] = static_cast<std::int64_t>(st.state());
    pt.fields["mode"] = static_cast<std::int64_t>(st.mode());
    pt.fields["valid_frames"] = static_cast<std::int64_t>(st.valid_frames());
    pt.fields["dropped_frames"] = static_cast<std::int64_t>(st.dropped_frames());
    pt.fields["crc_errors"] = static_cast<std::int64_t>(st.crc_errors());
    pt.fields["total_bytes"] = static_cast<std::int64_t>(st.total_bytes());
    pt.fields["threshold_epoch_id"] = static_cast<std::int64_t>(st.threshold_epoch_id());
    if (!st.run_id().empty()) pt.fields["run_id"] = st.run_id();
    out_points.push_back(std::move(pt));
    return true;
  }

  if (t == "state/daq_replay/status") {
    muon::v1::ReplayStatus rep;
    if (!check_parse(rep.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "ReplayStatus")) {
      return false;
    }
    TelemetryPoint pt = MakeBasePoint(station_id, "daq_replay", rep.identity().instance_id(),
                                      "muon_daq_replay", ingested_at_utc_ns);
    ApplyProtoTimestamp(rep.observed_at(), ingested_at_utc_ns, pt);
    pt.fields["state"] = static_cast<std::int64_t>(rep.state());
    pt.fields["paused"] = rep.paused();
    pt.fields["frames_published"] = static_cast<std::int64_t>(rep.frames_published());
    pt.fields["bytes_published"] = static_cast<std::int64_t>(rep.bytes_published());
    pt.fields["speedup"] = rep.speedup();
    pt.fields["progress_ratio"] = rep.progress_ratio();
    if (!rep.source_path().empty()) pt.fields["source_path"] = rep.source_path();
    out_points.push_back(std::move(pt));
    return true;
  }

  if (t == "state/pipeline/metrics") {
    muon::v1::PipelineMetricsSnapshot snap;
    if (!check_parse(snap.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "PipelineMetricsSnapshot")) {
      return false;
    }
    TelemetryPoint pt = MakeBasePoint(station_id, "pipeline", snap.pipeline_name(),
                                      "muon_pipeline", ingested_at_utc_ns);
    ApplyProtoTimestamp(snap.observed_at(), ingested_at_utc_ns, pt);
    pt.fields["total_frames"] = static_cast<std::int64_t>(snap.total_frames());
    pt.fields["total_events"] = static_cast<std::int64_t>(snap.total_events());
    pt.fields["total_raw_digis"] = static_cast<std::int64_t>(snap.total_raw_digis());
    pt.fields["total_tracks"] = static_cast<std::int64_t>(snap.total_tracks());
    // Persist sliding-window instantaneous rates rather than run-cumulative N_total / elapsed_s
    // one-shot scalar averages (which asymptotically freeze flat and waste rollup writes on SBCs).
    const double win_ev_hz =
        (snap.window_event_rate_hz() > 0.0 || snap.total_events() > 0ULL)
            ? snap.window_event_rate_hz()
            : snap.event_rate_hz();
    const double fallback_tr_hz =
        (snap.clean_track_rate_hz() > 0.0) ? snap.clean_track_rate_hz() : snap.track_rate_hz();
    const double win_tr_hz =
        (snap.window_track_rate_hz() > 0.0 || snap.total_tracks() > 0ULL)
            ? snap.window_track_rate_hz()
            : fallback_tr_hz;
    pt.fields["window_event_rate_hz"] = win_ev_hz;
    pt.fields["window_track_rate_hz"] = win_tr_hz;
    pt.fields["active_recordings"] = static_cast<std::int64_t>(snap.active_recordings());
    if (!snap.run_id().empty()) pt.fields["run_id"] = snap.run_id();
    out_points.push_back(std::move(pt));
    return true;
  }

  if (t == "state/pipeline/recordings") {
    muon::v1::GetRecordingsResponse recs;
    if (!check_parse(recs.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "GetRecordingsResponse")) {
      return false;
    }
    std::int64_t active_cnt = 0;
    std::uint64_t total_frames = 0ULL;
    std::uint64_t total_bytes = 0ULL;
    for (const auto& r : recs.recordings()) {
      if (r.active()) ++active_cnt;
      total_frames += r.frames_written();
      total_bytes += r.bytes_written();
    }
    TelemetryPoint pt = MakeBasePoint(station_id, "pipeline", "recordings",
                                      "muon_pipeline_recordings", ingested_at_utc_ns);
    pt.fields["total_recordings"] = static_cast<std::int64_t>(recs.recordings_size());
    pt.fields["active_recordings"] = active_cnt;
    pt.fields["frames_written"] = static_cast<std::int64_t>(total_frames);
    pt.fields["bytes_written"] = static_cast<std::int64_t>(total_bytes);
    out_points.push_back(std::move(pt));
    return true;
  }

  const bool is_tracks_sub = (t.rfind("state/pipeline/tracks/", 0U) == 0U);
  if (t == "state/pipeline/tracks" || is_tracks_sub || t.rfind("tap/pipeline/", 0U) == 0U ||
      t == "tap") {
    muon::v1::PipelineTapSample sample;
    if (!check_parse(sample.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "PipelineTapSample")) {
      return false;
    }
    const bool is_tracks = (t == "state/pipeline/tracks" || is_tracks_sub);
    TelemetryPoint pt = MakeBasePoint(
        station_id, is_tracks ? "pipeline" : "tap", sample.stage_id(),
        is_tracks ? "muon_pipeline_tracks" : "muon_tap", ingested_at_utc_ns);
    if (is_tracks) {
      pt.tags["track_category"] =
          is_tracks_sub ? std::string(t.substr(std::string_view("state/pipeline/tracks/").size()))
                        : std::string("all");
    }
    ApplyProtoTimestamp(sample.observed_at(), ingested_at_utc_ns, pt);
    pt.fields["stage_id"] = sample.stage_id();
    if (!sample.run_id().empty()) pt.fields["run_id"] = sample.run_id();
    pt.fields["seq_id"] = static_cast<std::int64_t>(sample.seq_id());
    pt.fields["frame_count_in_batch"] =
        static_cast<std::int64_t>(sample.frame_count_in_batch());
    pt.fields["total_rows_in_batch"] =
        static_cast<std::int64_t>(sample.total_rows_in_batch());
    pt.fields["digis_count"] = static_cast<std::int64_t>(sample.digis_size());
    pt.fields["hits_count"] = static_cast<std::int64_t>(sample.hits_size());
    pt.fields["clusters_count"] = static_cast<std::int64_t>(sample.clusters_size());
    pt.fields["spacepoints_count"] = static_cast<std::int64_t>(sample.spacepoints_size());
    pt.fields["tracks_count"] = static_cast<std::int64_t>(sample.tracks_size());
    pt.fields["column_payloads_count"] =
        static_cast<std::int64_t>(sample.column_payloads_size());
    out_points.push_back(std::move(pt));
    return true;
  }

  if (t == "state/hil_sim/status") {
    muon::v1::ScenarioReplayStatus rep;
    if (!check_parse(rep.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "ScenarioReplayStatus")) {
      return false;
    }
    TelemetryPoint pt = MakeBasePoint(station_id, "hil_sim", "hil_sim",
                                      "muon_hil_sim", ingested_at_utc_ns);
    pt.fields["state"] = rep.state();
    pt.fields["clock_policy"] = rep.clock_policy();
    pt.fields["speedup"] = rep.speedup();
    pt.fields["max_speed"] = rep.max_speed();
    pt.fields["loop"] = rep.loop();
    pt.fields["paused"] = rep.paused();
    pt.fields["virtual_utc_ns"] = static_cast<std::int64_t>(rep.virtual_utc_ns());
    pt.fields["progress_ratio"] = rep.progress_ratio();
    pt.fields["daq_frames"] = static_cast<std::int64_t>(rep.daq_frames());
    pt.fields["sensor_frames"] = static_cast<std::int64_t>(rep.sensor_frames());
    pt.fields["tbm_events"] = static_cast<std::int64_t>(rep.tbm_events());
    out_points.push_back(std::move(pt));
    return true;
  }

  if (t == "state/workbench_replay/session") {
    muon::v1::ReplaySessionSnapshot sess;
    if (!check_parse(sess.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "ReplaySessionSnapshot")) {
      return false;
    }
    TelemetryPoint pt = MakeBasePoint(station_id, "workbench_replay",
                                      sess.session_id().empty() ? "workbench_replay"
                                                                : sess.session_id(),
                                      "muon_workbench_replay", ingested_at_utc_ns);
    pt.fields["state"] = sess.state();
    pt.fields["progress_pct"] = sess.progress_pct();
    pt.fields["speedup"] = sess.speedup();
    out_points.push_back(std::move(pt));
    return true;
  }

  if ((t == "state/domain/hv/status" ||
       (t.rfind("state/domain/hv/", 0U) == 0U && EndsWith(t, "/status")))) {
    muon::v1::HvStatus hv;
    if (!check_parse(hv.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "HvStatus")) {
      return false;
    }
    TelemetryPoint pt = MakeBasePoint(station_id, "hv", hv.identity().instance_id(), "muon_hv",
                                      ingested_at_utc_ns);
    ApplyProtoTimestamp(hv.observed_at(), ingested_at_utc_ns, pt);
    pt.fields["health"] = HealthLabel(hv.health());
    for (const auto& ch : hv.channels()) {
      const std::string p = SanitizeName(ch.channel_id());
      pt.fields[p + "_voltage_v"] = ch.voltage_v();
      pt.fields[p + "_setpoint_v"] = ch.setpoint_v();
      pt.fields[p + "_current_na"] = ch.current_na();
      pt.fields[p + "_tripped"] = ch.tripped();
    }
    out_points.push_back(std::move(pt));
    return true;
  }

  if ((t == "state/domain/lv/status" ||
       (t.rfind("state/domain/lv/", 0U) == 0U && EndsWith(t, "/status")))) {
    muon::v1::LvStatus lv;
    if (!check_parse(lv.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "LvStatus")) {
      return false;
    }
    TelemetryPoint pt = MakeBasePoint(station_id, "lv", lv.identity().instance_id(), "muon_lv",
                                      ingested_at_utc_ns);
    ApplyProtoTimestamp(lv.observed_at(), ingested_at_utc_ns, pt);
    pt.fields["health"] = HealthLabel(lv.health());
    for (const auto& rl : lv.rails()) {
      const std::string p = SanitizeName(rl.rail_id());
      pt.fields[p + "_enabled"] = rl.enabled();
      pt.fields[p + "_voltage_v"] = rl.voltage_v();
      pt.fields[p + "_current_a"] = rl.current_a();
    }
    out_points.push_back(std::move(pt));
    return true;
  }

  if ((t == "state/domain/gas/status" ||
       (t.rfind("state/domain/gas/", 0U) == 0U && EndsWith(t, "/status")))) {
    muon::v1::GasStatus gas;
    if (!check_parse(gas.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "GasStatus")) {
      return false;
    }
    TelemetryPoint pt = MakeBasePoint(station_id, "gas", gas.identity().instance_id(), "muon_gas",
                                      ingested_at_utc_ns);
    ApplyProtoTimestamp(gas.observed_at(), ingested_at_utc_ns, pt);
    pt.fields["health"] = HealthLabel(gas.health());
    pt.fields["flow_in_sccm"] = gas.flow_in_sccm();
    pt.fields["flow_set_sccm"] = gas.flow_set_sccm();
    pt.fields["flow_out_sccm"] = gas.flow_out_sccm();
    pt.fields["box_pressure_kpa"] = gas.box_pressure_kpa();
    pt.fields["mfc_open"] = gas.mfc_open();
    pt.fields["outlet_valve_open"] = gas.outlet_valve_open();
    out_points.push_back(std::move(pt));
    return true;
  }

  if ((t == "state/domain/env/status" ||
       (t.rfind("state/domain/env/", 0U) == 0U && EndsWith(t, "/status")))) {
    muon::v1::EnvStatus env;
    if (!check_parse(env.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "EnvStatus")) {
      return false;
    }
    TelemetryPoint pt = MakeBasePoint(station_id, "env", env.identity().instance_id(), "muon_env",
                                      ingested_at_utc_ns);
    ApplyProtoTimestamp(env.observed_at(), ingested_at_utc_ns, pt);
    pt.tags["zone"] = env.zone();
    pt.fields["health"] = HealthLabel(env.health());
    pt.fields["temperature_c"] = env.temperature_c();
    pt.fields["humidity_rh"] = env.humidity_rh();
    pt.fields["dewpoint_c"] = env.dewpoint_c();
    pt.fields["pressure_kpa"] = env.pressure_kpa();
    out_points.push_back(std::move(pt));
    return true;
  }

  if ((t == "state/domain/vibration/status" ||
       (t.rfind("state/domain/vibration/", 0U) == 0U && EndsWith(t, "/status")))) {
    muon::v1::VibrationStatus vib;
    if (!check_parse(vib.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "VibrationStatus")) {
      return false;
    }
    const auto& s = vib.sample();
    TelemetryPoint pt = MakeBasePoint(station_id, "vibration", vib.identity().instance_id(),
                                      "muon_vibration", ingested_at_utc_ns);
    ApplyProtoTimestamp(s.observed_at(), ingested_at_utc_ns, pt);
    pt.tags["zone"] = s.zone();
    pt.fields["health"] = HealthLabel(vib.health());
    pt.fields["sample_vel_norm_mm_s"] = s.vel_norm_mm_s();
    pt.fields["sample_peak_g"] = s.peak_g();
    pt.fields["sample_dynamic_rms_g"] = s.dynamic_rms_g();
    pt.fields["sample_dom_freq_hz_z"] = s.dom_freq_hz().z();
    pt.fields["sample_shock_detected"] = s.shock_detected();
    out_points.push_back(std::move(pt));
    return true;
  }

  if ((t == "state/domain/pose/status" ||
       (t.rfind("state/domain/pose/", 0U) == 0U && EndsWith(t, "/status")))) {
    muon::v1::PoseStatus pose;
    if (!check_parse(pose.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "PoseStatus")) {
      return false;
    }
    const auto& a = pose.attitude();
    TelemetryPoint pt = MakeBasePoint(station_id, "pose", pose.identity().instance_id(),
                                      "muon_pose", ingested_at_utc_ns);
    ApplyProtoTimestamp(a.observed_at(), ingested_at_utc_ns, pt);
    pt.fields["health"] = HealthLabel(pose.health());
    pt.fields["attitude_roll_deg"] = a.roll_deg();
    pt.fields["attitude_pitch_deg"] = a.pitch_deg();
    pt.fields["attitude_yaw_deg"] = a.yaw_deg();
    pt.fields["attitude_tare_locked"] = a.tare_locked();
    pt.fields["attitude_tilt_shifted"] = a.tilt_shifted();
    out_points.push_back(std::move(pt));
    return true;
  }

  if (t == "state/regime/status") {
    muon::v1::RegimeStatus reg;
    if (!check_parse(reg.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "RegimeStatus")) {
      return false;
    }
    const auto& cs = reg.state();
    TelemetryPoint pt = MakeBasePoint(station_id, "regime", reg.identity().instance_id(),
                                      "muon_regime", ingested_at_utc_ns);
    ApplyProtoTimestamp(cs.observed_at(), ingested_at_utc_ns, pt);
    pt.fields["health"] = HealthLabel(reg.health());
    pt.fields["state_regime_label"] = cs.regime_label();
    pt.fields["state_confidence"] = cs.confidence();
    pt.fields["state_disagreement_active"] = cs.disagreement_active();
    pt.fields["state_ring_no"] = static_cast<std::int64_t>(cs.ring_no());
    pt.fields["state_chainage_m"] = cs.chainage_m();
    out_points.push_back(std::move(pt));
    return true;
  }

  if (t == "state/instrument/status") {
    muon::v1::InstrumentStatus inst;
    if (!check_parse(inst.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "InstrumentStatus")) {
      return false;
    }
    TelemetryPoint pt = MakeBasePoint(station_id, "instrument", inst.identity().instance_id(),
                                      "muon_instrument", ingested_at_utc_ns);
    ApplyProtoTimestamp(inst.observed_at(), ingested_at_utc_ns, pt);
    pt.fields["health"] = HealthLabel(inst.health());
    pt.fields["safety_state"] = muon::v1::SafetyState_Name(inst.safety());
    pt.fields["lifecycle_state"] = muon::v1::LifecycleState_Name(inst.lifecycle());
    pt.fields["authority_kind"] = muon::v1::AuthorityKind_Name(inst.authority().kind());
    pt.fields["context_state"] = inst.context().regime_label();
    pt.fields["threshold_epoch_id"] = static_cast<std::int64_t>(inst.threshold_epoch_id());
    pt.fields["geometry_epoch_id"] = static_cast<std::int64_t>(inst.geometry_epoch_id());
    out_points.push_back(std::move(pt));
    return true;
  }

  if (t == "state/instrument/overview" || t == "state/instrument/capabilities") {
    return true;
  }

  if (t == "event/instrument/journal") {
    muon::v1::JournalEntry je;
    if (!check_parse(je.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "JournalEntry")) {
      return false;
    }
    TelemetryPoint pt = MakeBasePoint(station_id, "journal", station_id,
                                      "muon_journal", ingested_at_utc_ns);
    ApplyProtoTimestamp(je.occurred_at(), ingested_at_utc_ns, pt);
    pt.fields["seq"] = static_cast<std::int64_t>(je.seq());
    pt.fields["kind"] = muon::v1::JournalEntryKind_Name(je.kind());
    pt.fields["principal"] = je.principal();
    pt.fields["verb"] = je.verb();
    pt.fields["target"] = je.target();
    pt.fields["accepted"] = je.accepted();
    if (!je.summary().empty()) pt.fields["summary"] = je.summary();
    out_points.push_back(std::move(pt));
    return true;
  }

  if (t == "state/telemetry/metrics" || t == "event/telemetry/metrics") {
    muon::v1::MetricBatch mb;
    if (!check_parse(mb.ParseFromArray(payload.data(), static_cast<int>(payload.size())),
                     "MetricBatch")) {
      return false;
    }
    TelemetryPoint pt = MakeBasePoint(station_id, "metrics", mb.source_id(), "muon_metrics",
                                      ingested_at_utc_ns);
    ApplyProtoTimestamp(mb.observed_at(), ingested_at_utc_ns, pt);
    for (const auto& s : mb.samples()) {
      const std::string fname = SanitizeName(s.scope()) + "_" + SanitizeName(s.name());
      if (std::isfinite(s.value())) {
        pt.fields[fname] = s.value();
      }
    }
    if (pt.fields.empty()) pt.fields["alive"] = true;
    out_points.push_back(std::move(pt));
    return true;
  }

  // Fallback for JSON telemetry payloads (e.g. CloudEvents / custom metrics).
  if (!payload.empty() && (payload.front() == '{' || payload.front() == ' ')) {
    TelemetryPoint pt{};
    if (ProjectDomainStatusJson(station_id, SanitizeName(t), t, std::string(payload),
                                ingested_at_utc_ns, pt, error_out)) {
      out_points.push_back(std::move(pt));
      return true;
    }
  }

  return true;
}

std::string FormatInfluxLineProtocol(const TelemetryPoint& pt) {
  std::ostringstream oss;
  oss << SanitizeName(pt.measurement) << ",station=" << EscapeLpTag(pt.station_id)
      << ",domain=" << EscapeLpTag(pt.domain) << ",instance=" << EscapeLpTag(pt.instance_id);
  for (const auto& kv : pt.tags) {
    oss << "," << SanitizeName(kv.first) << "=" << EscapeLpTag(kv.second);
  }
  oss << " ";

  bool first = true;
  for (const auto& kv : pt.fields) {
    if (!first) oss << ",";
    first = false;
    oss << SanitizeName(kv.first) << "=";
    if (std::holds_alternative<std::int64_t>(kv.second)) {
      oss << std::get<std::int64_t>(kv.second) << "i";
    } else if (std::holds_alternative<double>(kv.second)) {
      std::ostringstream num;
      num << std::setprecision(12) << std::get<double>(kv.second);
      oss << num.str();
    } else if (std::holds_alternative<bool>(kv.second)) {
      oss << (std::get<bool>(kv.second) ? "true" : "false");
    } else {
      oss << "\"" << EscapeLpString(std::get<std::string>(kv.second)) << "\"";
    }
  }
  if (first) {
    oss << "alive=true";
  }
  oss << " " << pt.event_time_utc_ns;
  return oss.str();
}

std::string FormatJsonlRecord(const TelemetryPoint& pt) {
  Json fields_j = Json::object();
  for (const auto& kv : pt.fields) {
    if (std::holds_alternative<std::int64_t>(kv.second)) {
      fields_j[kv.first] = std::get<std::int64_t>(kv.second);
    } else if (std::holds_alternative<double>(kv.second)) {
      fields_j[kv.first] = std::get<double>(kv.second);
    } else if (std::holds_alternative<bool>(kv.second)) {
      fields_j[kv.first] = std::get<bool>(kv.second);
    } else {
      fields_j[kv.first] = std::get<std::string>(kv.second);
    }
  }
  Json j = {
      {"measurement", pt.measurement},
      {"station", pt.station_id},
      {"domain", pt.domain},
      {"instance", pt.instance_id},
      {"event_time_utc_ns", pt.event_time_utc_ns},
      {"ingested_at_utc_ns", pt.ingested_at_utc_ns},
      {"time_source", pt.has_source_event_time ? "source_event_time" : "ingested_at_utc_ns"},
      {"tags", pt.tags},
      {"fields", std::move(fields_j)},
  };
  return j.dump(-1, ' ', false, nlohmann::json::error_handler_t::replace);
}

TelemHistorian::TelemHistorian(TelemHistorianConfig config) : cfg_(std::move(config)) {}

TelemHistorian::~TelemHistorian() { Stop(); }

bool TelemHistorian::Start(std::string& error_out) {
  if (running_.load(std::memory_order_acquire)) {
    return true;
  }

  if (!cfg_.sqlite_spool_path.empty()) {
    std::lock_guard<std::mutex> lk(sink_mu_);
    std::error_code fs_ec;
    const auto parent = std::filesystem::path(cfg_.sqlite_spool_path).parent_path();
    if (!parent.empty()) {
      std::filesystem::create_directories(parent, fs_ec);
    }
    if (::sqlite3_open(cfg_.sqlite_spool_path.c_str(), &sqlite_db_) != SQLITE_OK) {
      error_out = sqlite_db_ ? ::sqlite3_errmsg(sqlite_db_) : "sqlite3_open failed";
      CloseSinksLocked();
      return false;
    }
    const char* ddl =
        "PRAGMA journal_mode=WAL;"
        "PRAGMA synchronous=NORMAL;"
        "CREATE TABLE IF NOT EXISTS telem_spool ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT,"
        "event_time_utc_ns INTEGER NOT NULL,"
        "ingested_at_utc_ns INTEGER NOT NULL,"
        "measurement TEXT NOT NULL,"
        "domain TEXT NOT NULL,"
        "instance_id TEXT NOT NULL,"
        "json_line TEXT NOT NULL"
        ");"
        "CREATE INDEX IF NOT EXISTS idx_telem_spool_ts ON telem_spool(event_time_utc_ns);"
        "CREATE TABLE IF NOT EXISTS telem_rollup_10s ("
        "bucket_utc_s INTEGER NOT NULL,"
        "measurement TEXT NOT NULL,"
        "domain TEXT NOT NULL,"
        "instance_id TEXT NOT NULL,"
        "field_key TEXT NOT NULL,"
        "min_val REAL NOT NULL,"
        "max_val REAL NOT NULL,"
        "sum_val REAL NOT NULL,"
        "sample_count INTEGER NOT NULL,"
        "PRIMARY KEY(bucket_utc_s, measurement, domain, instance_id, field_key)"
        ");"
        "CREATE TABLE IF NOT EXISTS telem_rollup_1m ("
        "bucket_utc_s INTEGER NOT NULL,"
        "measurement TEXT NOT NULL,"
        "domain TEXT NOT NULL,"
        "instance_id TEXT NOT NULL,"
        "field_key TEXT NOT NULL,"
        "min_val REAL NOT NULL,"
        "max_val REAL NOT NULL,"
        "sum_val REAL NOT NULL,"
        "sample_count INTEGER NOT NULL,"
        "PRIMARY KEY(bucket_utc_s, measurement, domain, instance_id, field_key)"
        ");"
        "CREATE TABLE IF NOT EXISTS telem_rollup_10m ("
        "bucket_utc_s INTEGER NOT NULL,"
        "measurement TEXT NOT NULL,"
        "domain TEXT NOT NULL,"
        "instance_id TEXT NOT NULL,"
        "field_key TEXT NOT NULL,"
        "min_val REAL NOT NULL,"
        "max_val REAL NOT NULL,"
        "sum_val REAL NOT NULL,"
        "sample_count INTEGER NOT NULL,"
        "PRIMARY KEY(bucket_utc_s, measurement, domain, instance_id, field_key)"
        ");";
    char* errmsg = nullptr;
    if (::sqlite3_exec(sqlite_db_, ddl, nullptr, nullptr, &errmsg) != SQLITE_OK) {
      error_out = errmsg ? errmsg : "sqlite DDL failed";
      ::sqlite3_free(errmsg);
      CloseSinksLocked();
      return false;
    }
    sqlite3_stmt* cnt_stmt = nullptr;
    if (::sqlite3_prepare_v2(sqlite_db_, "SELECT COUNT(*) FROM telem_spool;", -1, &cnt_stmt,
                             nullptr) == SQLITE_OK) {
      if (::sqlite3_step(cnt_stmt) == SQLITE_ROW) {
        sqlite_row_count_ = static_cast<std::size_t>(::sqlite3_column_int64(cnt_stmt, 0));
      }
      ::sqlite3_finalize(cnt_stmt);
    }

    static constexpr const char* kInsertSql =
        "INSERT INTO telem_spool(event_time_utc_ns,ingested_at_utc_ns,measurement,domain,"
        "instance_id,json_line) VALUES(?,?,?,?,?,?);";
    static constexpr const char* kRollup10sSql =
        "INSERT INTO telem_rollup_10s("
        "bucket_utc_s,measurement,domain,instance_id,field_key,min_val,max_val,sum_val,"
        "sample_count) VALUES(?,?,?,?,?,?,?,?,1) "
        "ON CONFLICT(bucket_utc_s,measurement,domain,instance_id,field_key) DO UPDATE SET "
        "min_val=MIN(telem_rollup_10s.min_val,excluded.min_val),"
        "max_val=MAX(telem_rollup_10s.max_val,excluded.max_val),"
        "sum_val=telem_rollup_10s.sum_val+excluded.sum_val,"
        "sample_count=telem_rollup_10s.sample_count+1;";
    static constexpr const char* kRollup1mSql =
        "INSERT INTO telem_rollup_1m("
        "bucket_utc_s,measurement,domain,instance_id,field_key,min_val,max_val,sum_val,"
        "sample_count) VALUES(?,?,?,?,?,?,?,?,1) "
        "ON CONFLICT(bucket_utc_s,measurement,domain,instance_id,field_key) DO UPDATE SET "
        "min_val=MIN(telem_rollup_1m.min_val,excluded.min_val),"
        "max_val=MAX(telem_rollup_1m.max_val,excluded.max_val),"
        "sum_val=telem_rollup_1m.sum_val+excluded.sum_val,"
        "sample_count=telem_rollup_1m.sample_count+1;";
    static constexpr const char* kRollup10mSql =
        "INSERT INTO telem_rollup_10m("
        "bucket_utc_s,measurement,domain,instance_id,field_key,min_val,max_val,sum_val,"
        "sample_count) VALUES(?,?,?,?,?,?,?,?,1) "
        "ON CONFLICT(bucket_utc_s,measurement,domain,instance_id,field_key) DO UPDATE SET "
        "min_val=MIN(telem_rollup_10m.min_val,excluded.min_val),"
        "max_val=MAX(telem_rollup_10m.max_val,excluded.max_val),"
        "sum_val=telem_rollup_10m.sum_val+excluded.sum_val,"
        "sample_count=telem_rollup_10m.sample_count+1;";
    if (::sqlite3_prepare_v2(sqlite_db_, kInsertSql, -1, &stmt_insert_spool_, nullptr) !=
            SQLITE_OK ||
        ::sqlite3_prepare_v2(sqlite_db_, kRollup10sSql, -1, &stmt_rollup_10s_, nullptr) !=
            SQLITE_OK ||
        ::sqlite3_prepare_v2(sqlite_db_, kRollup1mSql, -1, &stmt_rollup_1m_, nullptr) !=
            SQLITE_OK ||
        ::sqlite3_prepare_v2(sqlite_db_, kRollup10mSql, -1, &stmt_rollup_10m_, nullptr) !=
            SQLITE_OK) {
      error_out = ::sqlite3_errmsg(sqlite_db_);
      CloseSinksLocked();
      return false;
    }
    last_sqlite_flush_tp_ = std::chrono::steady_clock::now();
    last_wal_checkpoint_tp_ = last_sqlite_flush_tp_;
  }

  const bool has_state_eps = !cfg_.state_endpoints.empty();
  const bool has_own_rpc_ep =
      (cfg_.shared_rpc_endpoint == nullptr) && !cfg_.history_rpc_endpoint.empty() &&
      cfg_.history_rpc_endpoint != "none";

  if (has_state_eps || has_own_rpc_ep) {
    if (cfg_.shared_context != nullptr) {
      ctx_ = cfg_.shared_context;
    } else {
      bool all_inproc = true;
      for (const auto& ep : cfg_.state_endpoints) {
        if (!ep.empty() && !IsInprocEndpoint(ep)) {
          all_inproc = false;
          break;
        }
      }
      if (all_inproc && has_own_rpc_ep && !IsInprocEndpoint(cfg_.history_rpc_endpoint)) {
        all_inproc = false;
      }
      owned_ctx_ = std::make_unique<muon::backbone::BackboneContext>(all_inproc ? 0 : 1);
      ctx_ = owned_ctx_.get();
    }
  }

  if (!cfg_.unix_socket_path.empty()) {
    std::lock_guard<std::mutex> lk(sink_mu_);
    (void)EnsureUnixSocketConnectedLocked();
  }

  if (!cfg_.sqlite_spool_path.empty()) {
    {
      std::lock_guard<std::mutex> qlk(queue_mu_);
      stop_sqlite_worker_ = false;
    }
    sqlite_worker_active_.store(true, std::memory_order_release);
    sqlite_worker_ = std::thread([this]() { SqliteWorkerLoop(); });
    {
      std::lock_guard<std::mutex> qlk(queue_mu_);
      sqlite_worker_tid_ = sqlite_worker_.get_id();
    }
  }

  if (cfg_.shared_rpc_endpoint != nullptr) {
    RegisterTelemetryHistoryRpcHandlers(*cfg_.shared_rpc_endpoint, *this);
  } else if (has_own_rpc_ep && ctx_ != nullptr) {
    rpc_host_ = std::make_unique<muon::backbone::ControlNodeHost>(*ctx_);
    auto& ep = rpc_host_->add_endpoint("telem_historian_rpc", cfg_.history_rpc_endpoint);
    RegisterTelemetryHistoryRpcHandlers(ep, *this);
    rpc_host_->start_all();
  }

  if (has_state_eps && ctx_ != nullptr) {
    std::vector<std::string> prefixes = cfg_.state_prefixes;
    if (prefixes.empty()) {
      prefixes = {"state/", "event/"};
    }

    for (const auto& ep : cfg_.state_endpoints) {
      if (ep.empty()) continue;
      muon::backbone::StateSubscriberOptions sopts{};
      sopts.rcvhwm = cfg_.subscriber_rcvhwm;
      auto sub = std::make_unique<muon::backbone::StateSubscriber>(*ctx_, ep, sopts);
      for (const auto& pfx : prefixes) {
        sub->subscribe(pfx);
      }
      sub->set_handler([this](std::string_view topic, std::string_view payload) {
        OnStateMessage(topic, payload);
      });
      sub->start();
      subs_.push_back(std::move(sub));
    }
  }

  running_.store(true, std::memory_order_release);
  return true;
}

void TelemHistorian::Stop() {
  running_.store(false, std::memory_order_release);
  if (rpc_host_) {
    rpc_host_->stop_all();
    rpc_host_.reset();
  }
  for (auto& s : subs_) {
    if (s) s->stop();
  }
  subs_.clear();
  if (owned_ctx_) {
    owned_ctx_->shutdown();
    owned_ctx_.reset();
  }
  ctx_ = nullptr;

  if (sqlite_worker_.joinable()) {
    {
      std::lock_guard<std::mutex> qlk(queue_mu_);
      stop_sqlite_worker_ = true;
    }
    queue_cv_.notify_all();
    sqlite_worker_.join();
  }
  {
    std::lock_guard<std::mutex> qlk(queue_mu_);
    sqlite_worker_tid_ = std::thread::id{};
  }
  sqlite_worker_active_.store(false, std::memory_order_release);

  std::vector<PendingSqliteRecord> leftover;
  {
    std::lock_guard<std::mutex> qlk(queue_mu_);
    leftover.swap(async_sqlite_queue_);
    flushed_seq_ = enqueued_seq_;
  }
  flushed_cv_.notify_all();

  std::lock_guard<std::mutex> lk(sink_mu_);
  if (!leftover.empty()) {
    pending_sqlite_.insert(pending_sqlite_.end(), std::make_move_iterator(leftover.begin()),
                           std::make_move_iterator(leftover.end()));
  }
  CloseSinksLocked();
}

void TelemHistorian::SqliteWorkerLoop() {
  auto last_worker_flush_tp = std::chrono::steady_clock::now();
  while (true) {
    std::vector<PendingSqliteRecord> batch;
    std::uint64_t batch_seq = 0U;
    bool should_stop = false;
    {
      std::unique_lock<std::mutex> qlk(queue_mu_);
      auto ready = [this]() {
        return stop_sqlite_worker_ || async_sqlite_queue_.size() >= 32U ||
               flush_requested_seq_ > flushed_seq_;
      };
      if (!ready()) {
        // Use system_clock wait_until (pthread_cond_timedwait) for GCC libtsan compatibility.
        queue_cv_.wait_until(
            qlk, std::chrono::system_clock::now() + std::chrono::milliseconds(250), ready);
      }
      should_stop = stop_sqlite_worker_;
      const auto now = std::chrono::steady_clock::now();
      const bool due_timer =
          !async_sqlite_queue_.empty() &&
          (now - last_worker_flush_tp) >= std::chrono::milliseconds(1000);
      const bool flush_req = (flush_requested_seq_ > flushed_seq_);
      if (!async_sqlite_queue_.empty() &&
          (should_stop || async_sqlite_queue_.size() >= 32U || flush_req || due_timer)) {
        batch.swap(async_sqlite_queue_);
        batch_seq = enqueued_seq_;
      } else if (flush_req && async_sqlite_queue_.empty()) {
        batch_seq = enqueued_seq_;
      }
    }

    if (!batch.empty()) {
      std::lock_guard<std::mutex> slk(sink_mu_);
      pending_sqlite_.insert(pending_sqlite_.end(), std::make_move_iterator(batch.begin()),
                             std::make_move_iterator(batch.end()));
      (void)FlushSqliteLocked();
      last_worker_flush_tp = std::chrono::steady_clock::now();
    }

    if (batch_seq > 0U) {
      {
        std::lock_guard<std::mutex> qlk(queue_mu_);
        if (batch_seq > flushed_seq_) {
          flushed_seq_ = batch_seq;
        }
      }
      flushed_cv_.notify_all();
    }

    if (should_stop) {
      break;
    }
  }
}

void TelemHistorian::IngestStateMessage(std::string_view topic, std::string_view payload) {
  OnStateMessage(topic, payload);
}

void TelemHistorian::DrainAsyncSqliteQueue() const {
  if (cfg_.sqlite_spool_path.empty()) {
    return;
  }
  if (sqlite_worker_active_.load(std::memory_order_acquire)) {
    std::unique_lock<std::mutex> qlk(queue_mu_);
    if (std::this_thread::get_id() != sqlite_worker_tid_) {
      const std::uint64_t target_seq = enqueued_seq_;
      if (target_seq <= flushed_seq_ && async_sqlite_queue_.empty()) {
        return;
      }
      if (target_seq > flush_requested_seq_) {
        flush_requested_seq_ = target_seq;
      }
      queue_cv_.notify_one();
      flushed_cv_.wait_until(
          qlk, std::chrono::system_clock::now() + std::chrono::seconds(5),
          [this, target_seq]() { return flushed_seq_ >= target_seq || stop_sqlite_worker_; });
      return;
    }
  }
  std::lock_guard<std::mutex> lk(sink_mu_);
  if (sqlite_db_ != nullptr && !pending_sqlite_.empty()) {
    (void)const_cast<TelemHistorian*>(this)->FlushSqliteLocked();
  }
}

void TelemHistorian::CloseSinksLocked() noexcept {
  try {
    (void)FlushSqliteLocked(true);
  } catch (...) {
  }
  pending_sqlite_.clear();
  if (spool_fd_ >= 0) {
    ::close(spool_fd_);
    spool_fd_ = -1;
  }
  if (stmt_insert_spool_ != nullptr) {
    ::sqlite3_finalize(stmt_insert_spool_);
    stmt_insert_spool_ = nullptr;
  }
  if (stmt_rollup_10s_ != nullptr) {
    ::sqlite3_finalize(stmt_rollup_10s_);
    stmt_rollup_10s_ = nullptr;
  }
  if (stmt_rollup_1m_ != nullptr) {
    ::sqlite3_finalize(stmt_rollup_1m_);
    stmt_rollup_1m_ = nullptr;
  }
  if (stmt_rollup_10m_ != nullptr) {
    ::sqlite3_finalize(stmt_rollup_10m_);
    stmt_rollup_10m_ = nullptr;
  }
  if (sqlite_db_ != nullptr) {
    ::sqlite3_close(sqlite_db_);
    sqlite_db_ = nullptr;
  }
  if (unix_fd_ >= 0) {
    ::close(unix_fd_);
    unix_fd_ = -1;
  }
}

void TelemHistorian::OnStateMessage(std::string_view topic, std::string_view payload) {
  state_messages_received_.fetch_add(1U, std::memory_order_relaxed);
  state_bytes_received_.fetch_add(payload.size(), std::memory_order_relaxed);

  std::vector<TelemetryPoint> pts;
  std::string err;
  if (!ProjectStateBusMessage(cfg_.station_id, topic, payload, NowUtcNs(), pts, err)) {
    proto_decode_errors_.fetch_add(1U, std::memory_order_relaxed);
    return;
  }
  for (const auto& pt : pts) {
    if (pt.has_source_event_time && pt.event_time_utc_ns > 0ULL && !pt.instance_id.empty()) {
      bool is_alias_dup = false;
      {
        std::lock_guard<std::mutex> lk(queue_mu_);
        const std::string key = pt.measurement + ":" + pt.domain + ":" + pt.instance_id;
        auto it = last_topic_event_ns_by_instance_.find(key);
        if (it != last_topic_event_ns_by_instance_.end() &&
            it->second.second == pt.event_time_utc_ns &&
            it->second.first != topic) {
          is_alias_dup = true;
        } else {
          last_topic_event_ns_by_instance_[key] = {std::string(topic), pt.event_time_utc_ns};
        }
      }
      if (is_alias_dup) {
        continue;
      }
    }
    (void)EmitPoint(pt);
  }
}

void TelemHistorian::PollOnce() {
  DrainAsyncSqliteQueue();
  if (!cfg_.unix_socket_path.empty()) {
    std::lock_guard<std::mutex> lk(sink_mu_);
    if (unix_fd_ < 0) {
      (void)EnsureUnixSocketConnectedLocked();
    }
  }
}

bool TelemHistorian::EmitPoint(const TelemetryPoint& pt) {
  bool ok = true;
  if (cfg_.format == OutputFormat::kInfluxLineProtocol || cfg_.format == OutputFormat::kBoth) {
    ok = WriteRawLineNonBlocking(FormatInfluxLineProtocol(pt) + "\n") && ok;
  }
  const std::string json_line = FormatJsonlRecord(pt);
  if (cfg_.format == OutputFormat::kJsonl || cfg_.format == OutputFormat::kBoth) {
    ok = WriteRawLineNonBlocking(json_line + "\n") && ok;
  }
  if (!cfg_.sqlite_spool_path.empty()) {
    if (sqlite_worker_active_.load(std::memory_order_acquire)) {
      bool should_notify = false;
      {
        std::lock_guard<std::mutex> qlk(queue_mu_);
        if (async_sqlite_queue_.size() >= max_async_queue_rows_) {
          records_dropped_backpressure_.fetch_add(1U, std::memory_order_relaxed);
          return false;
        }
        async_sqlite_queue_.push_back(PendingSqliteRecord{pt, json_line});
        ++enqueued_seq_;
        should_notify = (async_sqlite_queue_.size() >= 32U);
      }
      if (should_notify) {
        queue_cv_.notify_one();
      }
    } else {
      std::lock_guard<std::mutex> lk(sink_mu_);
      pending_sqlite_.push_back(PendingSqliteRecord{pt, json_line});
      const auto now = std::chrono::steady_clock::now();
      if (pending_sqlite_.size() >= 32U ||
          (now - last_sqlite_flush_tp_) >= std::chrono::milliseconds(1000)) {
        (void)FlushSqliteLocked();
      }
    }
  }
  return ok;
}

bool TelemHistorian::WriteRawLineNonBlocking(const std::string& line_with_nl) {
  std::lock_guard<std::mutex> lk(sink_mu_);
  bool any_written = false;
  bool any_dropped = false;

  if (!cfg_.spool_path.empty()) {
    if (WriteToSpoolLocked(line_with_nl)) any_written = true;
    else any_dropped = true;
  }
  if (!cfg_.unix_socket_path.empty()) {
    if (WriteToUnixSocketLocked(line_with_nl)) any_written = true;
    else any_dropped = true;
  }

  if (cfg_.spool_path.empty() && cfg_.unix_socket_path.empty() &&
      !cfg_.sqlite_spool_path.empty()) {
    any_written = true;
  }

  if (any_dropped) {
    records_dropped_backpressure_.fetch_add(1U, std::memory_order_relaxed);
    return false;
  }
  if (any_written) {
    records_emitted_.fetch_add(1U, std::memory_order_relaxed);
  }
  return true;
}

bool TelemHistorian::WriteToSpoolLocked(const std::string& line_with_nl) {
  if (spool_fd_ < 0) {
    std::error_code fs_ec;
    const auto parent = std::filesystem::path(cfg_.spool_path).parent_path();
    if (!parent.empty()) std::filesystem::create_directories(parent, fs_ec);
    spool_fd_ = ::open(cfg_.spool_path.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (spool_fd_ < 0) return false;
    struct stat st {};
    if (::fstat(spool_fd_, &st) == 0) {
      spool_bytes_written_ = static_cast<std::size_t>(st.st_size);
    }
  }

  if (cfg_.max_spool_bytes > 0U &&
      spool_bytes_written_ + line_with_nl.size() > cfg_.max_spool_bytes) {
    ::close(spool_fd_);
    spool_fd_ = -1;
    const std::string rotated = cfg_.spool_path + ".1";
    (void)::rename(cfg_.spool_path.c_str(), rotated.c_str());
    spool_fd_ = ::open(cfg_.spool_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (spool_fd_ < 0) return false;
    spool_bytes_written_ = 0U;
    spool_rotations_.fetch_add(1U, std::memory_order_relaxed);
  }

  const ssize_t n = ::write(spool_fd_, line_with_nl.data(), line_with_nl.size());
  if (n > 0) {
    spool_bytes_written_ += static_cast<std::size_t>(n);
    return static_cast<std::size_t>(n) == line_with_nl.size();
  }
  return false;
}

bool TelemHistorian::WriteSingleToSqliteLocked(const TelemetryPoint& pt,
                                               const std::string& json_line) {
  if (sqlite_db_ == nullptr || stmt_insert_spool_ == nullptr) return false;
  ::sqlite3_reset(stmt_insert_spool_);
  ::sqlite3_clear_bindings(stmt_insert_spool_);
  ::sqlite3_bind_int64(stmt_insert_spool_, 1, static_cast<sqlite3_int64>(pt.event_time_utc_ns));
  ::sqlite3_bind_int64(stmt_insert_spool_, 2, static_cast<sqlite3_int64>(pt.ingested_at_utc_ns));
  ::sqlite3_bind_text(stmt_insert_spool_, 3, pt.measurement.c_str(),
                      static_cast<int>(pt.measurement.size()), SQLITE_TRANSIENT);
  ::sqlite3_bind_text(stmt_insert_spool_, 4, pt.domain.c_str(), static_cast<int>(pt.domain.size()),
                      SQLITE_TRANSIENT);
  ::sqlite3_bind_text(stmt_insert_spool_, 5, pt.instance_id.c_str(),
                      static_cast<int>(pt.instance_id.size()), SQLITE_TRANSIENT);
  ::sqlite3_bind_text(stmt_insert_spool_, 6, json_line.c_str(), static_cast<int>(json_line.size()),
                      SQLITE_TRANSIENT);
  const bool inserted = (::sqlite3_step(stmt_insert_spool_) == SQLITE_DONE);
  ::sqlite3_reset(stmt_insert_spool_);
  if (!inserted) return false;

  sqlite_rows_written_.fetch_add(1U, std::memory_order_relaxed);
  ++sqlite_row_count_;

  const std::int64_t ts_s = static_cast<std::int64_t>(pt.event_time_utc_ns / 1000000000ULL);
  if (ts_s > 0 && !pt.fields.empty()) {
    const std::int64_t bucket_10s = (ts_s / 10LL) * 10LL;
    const std::int64_t bucket_1m = (ts_s / 60LL) * 60LL;
    const std::int64_t bucket_10m = (ts_s / 600LL) * 600LL;
    auto upsert_rollup = [&](::sqlite3_stmt* rstmt, std::int64_t bucket_s) {
      if (rstmt == nullptr) return;
      for (const auto& kv : pt.fields) {
        double num_val = 0.0;
        bool is_num = false;
        if (const auto* dv = std::get_if<double>(&kv.second)) {
          if (std::isfinite(*dv)) {
            num_val = *dv;
            is_num = true;
          }
        } else if (const auto* iv = std::get_if<std::int64_t>(&kv.second)) {
          num_val = static_cast<double>(*iv);
          is_num = true;
        }
        if (!is_num) continue;
        ::sqlite3_reset(rstmt);
        ::sqlite3_clear_bindings(rstmt);
        ::sqlite3_bind_int64(rstmt, 1, static_cast<sqlite3_int64>(bucket_s));
        ::sqlite3_bind_text(rstmt, 2, pt.measurement.c_str(),
                            static_cast<int>(pt.measurement.size()), SQLITE_TRANSIENT);
        ::sqlite3_bind_text(rstmt, 3, pt.domain.c_str(), static_cast<int>(pt.domain.size()),
                            SQLITE_TRANSIENT);
        ::sqlite3_bind_text(rstmt, 4, pt.instance_id.c_str(),
                            static_cast<int>(pt.instance_id.size()), SQLITE_TRANSIENT);
        ::sqlite3_bind_text(rstmt, 5, kv.first.c_str(), static_cast<int>(kv.first.size()),
                            SQLITE_TRANSIENT);
        ::sqlite3_bind_double(rstmt, 6, num_val);
        ::sqlite3_bind_double(rstmt, 7, num_val);
        ::sqlite3_bind_double(rstmt, 8, num_val);
        (void)::sqlite3_step(rstmt);
      }
      ::sqlite3_reset(rstmt);
    };
    upsert_rollup(stmt_rollup_10s_, bucket_10s);
    upsert_rollup(stmt_rollup_1m_, bucket_1m);
    upsert_rollup(stmt_rollup_10m_, bucket_10m);
  }
  return true;
}

bool TelemHistorian::FlushSqliteLocked(bool force_exact_cap) {
  if (sqlite_db_ == nullptr || (pending_sqlite_.empty() && !force_exact_cap)) {
    return true;
  }
  char* errmsg = nullptr;
  if (::sqlite3_exec(sqlite_db_, "BEGIN IMMEDIATE;", nullptr, nullptr, &errmsg) != SQLITE_OK) {
    if (errmsg != nullptr) ::sqlite3_free(errmsg);
    return false;
  }

  std::int64_t latest_ts_s = 0;
  for (const auto& rec : pending_sqlite_) {
    (void)WriteSingleToSqliteLocked(rec.pt, rec.json_line);
    const auto ts_s = static_cast<std::int64_t>(rec.pt.event_time_utc_ns / 1000000000ULL);
    if (ts_s > latest_ts_s) latest_ts_s = ts_s;
  }

  if (latest_ts_s > 0 && (sqlite_row_count_ % 512U) < pending_sqlite_.size()) {
    const std::string p10s = "DELETE FROM telem_rollup_10s WHERE bucket_utc_s < " +
                             std::to_string(latest_ts_s - 6LL * 3600LL) + ";";
    const std::string p1 = "DELETE FROM telem_rollup_1m WHERE bucket_utc_s < " +
                           std::to_string(latest_ts_s - 7LL * 86400LL) + ";";
    const std::string p10 = "DELETE FROM telem_rollup_10m WHERE bucket_utc_s < " +
                            std::to_string(latest_ts_s - 90LL * 86400LL) + ";";
    (void)::sqlite3_exec(sqlite_db_, p10s.c_str(), nullptr, nullptr, &errmsg);
    if (errmsg != nullptr) { ::sqlite3_free(errmsg); errmsg = nullptr; }
    (void)::sqlite3_exec(sqlite_db_, p1.c_str(), nullptr, nullptr, &errmsg);
    if (errmsg != nullptr) { ::sqlite3_free(errmsg); errmsg = nullptr; }
    (void)::sqlite3_exec(sqlite_db_, p10.c_str(), nullptr, nullptr, &errmsg);
    if (errmsg != nullptr) { ::sqlite3_free(errmsg); errmsg = nullptr; }
  }

  bool evicted_in_batch = false;
  if (cfg_.max_sqlite_spool_rows > 0U) {
    const std::size_t evict_slack =
        (!force_exact_cap && cfg_.max_sqlite_spool_rows >= 100U)
            ? std::min<std::size_t>(cfg_.max_sqlite_spool_rows / 20U, 5000U)
            : 0U;
    if (sqlite_row_count_ > cfg_.max_sqlite_spool_rows + evict_slack) {
      const std::size_t target_rows =
          (evict_slack > 0U && cfg_.max_sqlite_spool_rows > evict_slack / 2U)
              ? (cfg_.max_sqlite_spool_rows - evict_slack / 2U)
              : cfg_.max_sqlite_spool_rows;
      const std::size_t excess = sqlite_row_count_ - target_rows;
      const std::string del_sql =
          "DELETE FROM telem_spool WHERE id IN (SELECT id FROM telem_spool ORDER BY id ASC LIMIT " +
          std::to_string(excess) + ");";
      if (::sqlite3_exec(sqlite_db_, del_sql.c_str(), nullptr, nullptr, &errmsg) == SQLITE_OK) {
        const int changed = ::sqlite3_changes(sqlite_db_);
        if (changed > 0) {
          evicted_in_batch = true;
          sqlite_rows_evicted_.fetch_add(static_cast<std::uint64_t>(changed),
                                         std::memory_order_relaxed);
          sqlite_row_count_ =
              (sqlite_row_count_ > static_cast<std::size_t>(changed))
                  ? (sqlite_row_count_ - static_cast<std::size_t>(changed))
                  : 0U;
        }
      } else if (errmsg != nullptr) {
        ::sqlite3_free(errmsg);
        errmsg = nullptr;
      }
    }
  }

  if (::sqlite3_exec(sqlite_db_, "COMMIT;", nullptr, nullptr, &errmsg) != SQLITE_OK) {
    if (errmsg != nullptr) { ::sqlite3_free(errmsg); errmsg = nullptr; }
    (void)::sqlite3_exec(sqlite_db_, "ROLLBACK;", nullptr, nullptr, nullptr);
    return false;
  }

  // Rate-limit WAL TRUNCATE checkpoints to chunk evictions (>= 5 min apart) or shutdown so steady
  // 7x24 ingestion never triggers a 1 Hz full WAL fsync/truncate storm.
  const auto now_tp = std::chrono::steady_clock::now();
  if (evicted_in_batch &&
      (force_exact_cap ||
       (now_tp - last_wal_checkpoint_tp_) >= std::chrono::seconds(300))) {
    if (::sqlite3_exec(sqlite_db_, "PRAGMA wal_checkpoint(TRUNCATE);", nullptr, nullptr, &errmsg) !=
        SQLITE_OK) {
      if (errmsg != nullptr) { ::sqlite3_free(errmsg); errmsg = nullptr; }
    }
    last_wal_checkpoint_tp_ = now_tp;
  }

  pending_sqlite_.clear();
  last_sqlite_flush_tp_ = now_tp;
  return true;
}

bool TelemHistorian::EnsureUnixSocketConnectedLocked() {
  if (unix_fd_ >= 0) return true;
  if (cfg_.unix_socket_path.empty() ||
      cfg_.unix_socket_path.size() >= sizeof(sockaddr_un::sun_path)) {
    return false;
  }
  const int fd = ::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  if (fd < 0) return false;
  if (cfg_.unix_sndbuf_bytes > 0) {
    ::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &cfg_.unix_sndbuf_bytes,
                 static_cast<socklen_t>(sizeof(cfg_.unix_sndbuf_bytes)));
  }
  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  std::memcpy(addr.sun_path, cfg_.unix_socket_path.data(), cfg_.unix_socket_path.size());
  addr.sun_path[cfg_.unix_socket_path.size()] = '\0';
  if (::connect(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    return false;
  }
  unix_fd_ = fd;
  return true;
}

bool TelemHistorian::WriteToUnixSocketLocked(const std::string& line_with_nl) {
  if (!EnsureUnixSocketConnectedLocked()) {
    return false;
  }
  const ssize_t n =
      ::send(unix_fd_, line_with_nl.data(), line_with_nl.size(), MSG_DONTWAIT | MSG_NOSIGNAL);
  if (n == static_cast<ssize_t>(line_with_nl.size())) {
    return true;
  }
  if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
    return false;
  }
  ::close(unix_fd_);
  unix_fd_ = -1;
  return false;
}

TelemHistorianCounters TelemHistorian::SnapshotCounters() const noexcept {
  try {
    DrainAsyncSqliteQueue();
  } catch (...) {
  }
  TelemHistorianCounters c{};
  c.records_emitted = records_emitted_.load(std::memory_order_relaxed);
  c.records_dropped_backpressure = records_dropped_backpressure_.load(std::memory_order_relaxed);
  c.state_messages_received = state_messages_received_.load(std::memory_order_relaxed);
  c.state_bytes_received = state_bytes_received_.load(std::memory_order_relaxed);
  c.proto_decode_errors = proto_decode_errors_.load(std::memory_order_relaxed);
  c.sqlite_rows_written = sqlite_rows_written_.load(std::memory_order_relaxed);
  c.sqlite_rows_evicted = sqlite_rows_evicted_.load(std::memory_order_relaxed);
  c.spool_rotations = spool_rotations_.load(std::memory_order_relaxed);
  return c;
}

namespace {

std::string InferRollupUnit(std::string_view field_key) {
  if (EndsWith(field_key, "_hz")) return "Hz";
  if (EndsWith(field_key, "_c")) return "degC";
  if (EndsWith(field_key, "_rh")) return "%RH";
  if (EndsWith(field_key, "_kpa")) return "kPa";
  if (EndsWith(field_key, "_sccm")) return "sccm";
  if (EndsWith(field_key, "_voltage_v") || EndsWith(field_key, "_setpoint_v") ||
      EndsWith(field_key, "_v")) {
    return "V";
  }
  if (EndsWith(field_key, "_current_na") || EndsWith(field_key, "_na")) return "nA";
  if (EndsWith(field_key, "_current_ua") || EndsWith(field_key, "_ua")) return "uA";
  if (EndsWith(field_key, "_current_a")) return "A";
  if (EndsWith(field_key, "_mm_s")) return "mm/s";
  if (EndsWith(field_key, "_peak_g") || EndsWith(field_key, "_rms_g")) return "g";
  if (EndsWith(field_key, "_deg")) return "deg";
  if (EndsWith(field_key, "_chainage_m")) return "m";
  if (EndsWith(field_key, "_bytes") || field_key.rfind("bytes_", 0U) == 0U) return "B";
  if (EndsWith(field_key, "_us")) return "us";
  if (EndsWith(field_key, "_ms")) return "ms";
  if (EndsWith(field_key, "_ns")) return "ns";
  return {};
}

std::string_view StripDomainPrefixFromInstance(std::string_view domain,
                                                std::string_view instance_id) noexcept {
  if (!domain.empty() && instance_id.size() > domain.size() + 1U &&
      instance_id.compare(0U, domain.size(), domain) == 0) {
    const char sep = instance_id[domain.size()];
    if (sep == '/' || sep == '-' || sep == '.') {
      return instance_id.substr(domain.size() + 1U);
    }
  }
  return instance_id;
}

bool IsExternalZoneInstance(std::string_view domain, std::string_view instance_id) noexcept {
  const std::string_view short_inst = StripDomainPrefixFromInstance(domain, instance_id);
  return short_inst == "external" || instance_id == "external" ||
         EndsWith(instance_id, "/external") || EndsWith(instance_id, "-external");
}

bool MetricKeyMatchesRow(std::string_view req_key,
                         std::string_view measurement,
                         std::string_view domain,
                         std::string_view instance_id,
                         std::string_view field_key) {
  if (req_key.empty()) return false;
  const std::string_view short_inst = StripDomainPrefixFromInstance(domain, instance_id);
  const bool is_external = IsExternalZoneInstance(domain, instance_id);

  auto match2 = [&](std::string_view pfx, char sep, std::string_view sfx) {
    return !pfx.empty() && req_key.size() == pfx.size() + 1U + sfx.size() &&
           req_key.compare(0U, pfx.size(), pfx) == 0 &&
           req_key[pfx.size()] == sep &&
           req_key.compare(pfx.size() + 1U, sfx.size(), sfx) == 0;
  };
  auto match3 = [&](std::string_view a, char s1, std::string_view b, char s2,
                    std::string_view c) {
    return !a.empty() && !b.empty() &&
           req_key.size() == a.size() + 1U + b.size() + 1U + c.size() &&
           req_key.compare(0U, a.size(), a) == 0 &&
           req_key[a.size()] == s1 &&
           req_key.compare(a.size() + 1U, b.size(), b) == 0 &&
           req_key[a.size() + 1U + b.size()] == s2 &&
           req_key.compare(a.size() + 1U + b.size() + 1U, c.size(), c) == 0;
  };

  // Explicit instance / zone matches (e.g. `env.internal.temperature_c`, `env.external.temperature_c`)
  if (match2(instance_id, '.', field_key) || match2(instance_id, '/', field_key)) {
    return true;
  }
  if (match3(domain, '.', instance_id, '.', field_key) ||
      match3(domain, '/', instance_id, '.', field_key) ||
      match3(domain, '/', instance_id, '/', field_key)) {
    return true;
  }
  if (short_inst != instance_id &&
      (match3(domain, '.', short_inst, '.', field_key) ||
       match3(domain, '/', short_inst, '.', field_key) ||
       match3(domain, '/', short_inst, '/', field_key))) {
    return true;
  }

  // Unzoned primary domain queries (`env.temperature_c`, `vibration.sample_peak_g`) exclude
  // outdoor/external sensor instances so ambient external sensors never corrupt internal chamber series.
  if (is_external) {
    return false;
  }
  if (req_key == field_key) return true;
  if (match2(domain, '.', field_key) || match2(domain, '/', field_key)) return true;
  if (match2(measurement, '.', field_key)) return true;
  return false;
}

struct RollupAggPoint {
  std::uint64_t count{0};
  double min_val{0.0};
  double max_val{0.0};
  double sum_val{0.0};
};

struct RollupSeriesAccum {
  std::string field_key;
  std::map<std::int64_t, RollupAggPoint> buckets;
};

bool ExecuteQueryRollupsOnSqlite(::sqlite3* db,
                                 const muon::v1::QueryRollupsRequest& req,
                                 const char* table,
                                 std::int64_t bucket_step_s,
                                 const std::string& eff_res,
                                 std::uint32_t max_buckets,
                                 muon::v1::QueryRollupsResponse& resp,
                                 std::string* error_out) {
  if (db == nullptr) {
    return true;
  }
  std::string sql =
      std::string("SELECT bucket_utc_s, measurement, domain, instance_id, field_key, "
                  "min_val, max_val, sum_val, sample_count FROM ") +
      table;
  const bool has_since = req.since_utc_ms() > 0;
  const bool has_until = req.until_utc_ms() > 0;
  if (has_since && has_until) {
    sql += " WHERE bucket_utc_s >= ?1 AND bucket_utc_s <= ?2";
  } else if (has_since) {
    sql += " WHERE bucket_utc_s >= ?1";
  } else if (has_until) {
    sql += " WHERE bucket_utc_s <= ?1";
  }
  sql += " ORDER BY bucket_utc_s ASC;";

  ::sqlite3_stmt* stmt = nullptr;
  const int prep_rc = ::sqlite3_prepare_v2(db, sql.c_str(), -1, &stmt, nullptr);
  if (prep_rc != SQLITE_OK) {
    const std::string msg = ::sqlite3_errmsg(db);
    if (msg.find("no such table") != std::string::npos) {
      return true;
    }
    if (error_out != nullptr) {
      *error_out = msg;
    }
    return false;
  }

  int bind_idx = 1;
  if (has_since) {
    const std::int64_t since_s = (req.since_utc_ms() + 999LL) / 1000LL;
    ::sqlite3_bind_int64(stmt, bind_idx++, static_cast<sqlite3_int64>(since_s));
  }
  if (has_until) {
    const std::int64_t until_s = req.until_utc_ms() / 1000LL;
    ::sqlite3_bind_int64(stmt, bind_idx++, static_cast<sqlite3_int64>(until_s));
  }

  std::vector<std::string> requested_keys;
  requested_keys.reserve(static_cast<std::size_t>(req.metric_keys_size()));
  for (const auto& k : req.metric_keys()) {
    if (!k.empty() &&
        std::find(requested_keys.begin(), requested_keys.end(), k) == requested_keys.end()) {
      requested_keys.push_back(k);
    }
  }

  std::map<std::string, RollupSeriesAccum> series_map;
  auto merge_point = [&](const std::string& skey,
                         const std::string& fkey,
                         std::int64_t raw_bucket_s,
                         double min_v,
                         double max_v,
                         double sum_v,
                         std::uint64_t cnt) {
    const std::int64_t bucket_s =
        (bucket_step_s > 1LL) ? ((raw_bucket_s / bucket_step_s) * bucket_step_s) : raw_bucket_s;
    auto& acc = series_map[skey];
    if (acc.field_key.empty()) {
      acc.field_key = fkey;
    }
    auto it = acc.buckets.find(bucket_s);
    if (it == acc.buckets.end()) {
      acc.buckets.emplace(bucket_s, RollupAggPoint{cnt, min_v, max_v, sum_v});
    } else {
      it->second.min_val = std::min(it->second.min_val, min_v);
      it->second.max_val = std::max(it->second.max_val, max_v);
      it->second.sum_val += sum_v;
      it->second.count += cnt;
    }
  };

  int step_rc = SQLITE_OK;
  while ((step_rc = ::sqlite3_step(stmt)) == SQLITE_ROW) {
    const std::int64_t bucket_s = ::sqlite3_column_int64(stmt, 0);
    const auto* meas_p = reinterpret_cast<const char*>(::sqlite3_column_text(stmt, 1));
    const auto* dom_p = reinterpret_cast<const char*>(::sqlite3_column_text(stmt, 2));
    const auto* inst_p = reinterpret_cast<const char*>(::sqlite3_column_text(stmt, 3));
    const auto* fld_p = reinterpret_cast<const char*>(::sqlite3_column_text(stmt, 4));
    const double min_v = ::sqlite3_column_double(stmt, 5);
    const double max_v = ::sqlite3_column_double(stmt, 6);
    const double sum_v = ::sqlite3_column_double(stmt, 7);
    const std::int64_t cnt_i = ::sqlite3_column_int64(stmt, 8);
    if (cnt_i <= 0) continue;

    const std::string meas = meas_p ? meas_p : "";
    const std::string dom = dom_p ? dom_p : "";
    const std::string inst = inst_p ? inst_p : "";
    const std::string fld = fld_p ? fld_p : "";
    if (fld.empty()) continue;

    const auto cnt = static_cast<std::uint64_t>(cnt_i);
    if (!requested_keys.empty()) {
      for (const auto& rk : requested_keys) {
        if (MetricKeyMatchesRow(rk, meas, dom, inst, fld)) {
          merge_point(rk, fld, bucket_s, min_v, max_v, sum_v, cnt);
        }
      }
    } else {
      const bool is_external = IsExternalZoneInstance(dom, inst);
      const std::string canonical =
          dom.empty() ? fld : (is_external ? (dom + ".external." + fld) : (dom + "." + fld));
      merge_point(canonical, fld, bucket_s, min_v, max_v, sum_v, cnt);
    }
  }
  ::sqlite3_finalize(stmt);

  if (step_rc != SQLITE_DONE) {
    if (error_out != nullptr) {
      *error_out = ::sqlite3_errmsg(db);
    }
    return false;
  }

  auto emit_series = [&](const std::string& skey, const RollupSeriesAccum& acc) {
    if (acc.buckets.empty()) return;
    auto* ser = resp.add_series();
    ser->set_metric_key(skey);
    ser->set_resolution(eff_res);
    ser->set_unit(InferRollupUnit(acc.field_key));

    auto begin_it = acc.buckets.begin();
    if (acc.buckets.size() > max_buckets) {
      begin_it = std::prev(acc.buckets.end(), static_cast<std::ptrdiff_t>(max_buckets));
    }
    for (auto it = begin_it; it != acc.buckets.end(); ++it) {
      auto* b = ser->add_buckets();
      b->set_bucket_start_utc_ms(it->first * 1000LL);
      b->set_count(it->second.count);
      b->set_min_val(it->second.min_val);
      b->set_max_val(it->second.max_val);
      b->set_mean_val(it->second.count > 0U
                          ? (it->second.sum_val / static_cast<double>(it->second.count))
                          : 0.0);
    }
  };

  if (!requested_keys.empty()) {
    for (const auto& rk : requested_keys) {
      auto it = series_map.find(rk);
      if (it != series_map.end()) {
        emit_series(rk, it->second);
      }
    }
  } else {
    for (const auto& kv : series_map) {
      emit_series(kv.first, kv.second);
    }
  }
  return true;
}

}  // namespace

bool TelemHistorian::QueryRollups(const muon::v1::QueryRollupsRequest& req,
                                  muon::v1::QueryRollupsResponse& resp,
                                  std::string* error_out) const {
  resp.Clear();
  resp.set_source("telem_historian_sqlite");

  if (req.since_utc_ms() > 0 && req.until_utc_ms() > 0 &&
      req.since_utc_ms() > req.until_utc_ms()) {
    return true;
  }

  const std::uint32_t max_buckets =
      (req.max_buckets_per_series() > 0U) ? req.max_buckets_per_series() : 2000U;

  std::string res = req.resolution();
  for (char& ch : res) {
    ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
  }
  const char* table = "telem_rollup_1m";
  std::int64_t bucket_step_s = 60LL;
  std::string eff_res = "1m";
  if (res == "10s") {
    table = "telem_rollup_10s";
    bucket_step_s = 10LL;
    eff_res = "10s";
  } else if (res == "1m" || res == "60s") {
    table = "telem_rollup_1m";
    bucket_step_s = 60LL;
    eff_res = "1m";
  } else if (res == "5m" || res == "300s") {
    table = "telem_rollup_1m";
    bucket_step_s = 300LL;
    eff_res = "5m";
  } else if (res == "10m" || res == "600s") {
    table = "telem_rollup_10m";
    bucket_step_s = 600LL;
    eff_res = "10m";
  } else if (res == "1h" || res == "60m" || res == "3600s") {
    table = "telem_rollup_10m";
    bucket_step_s = 3600LL;
    eff_res = "1h";
  } else if (res.empty() || res == "auto") {
    const std::int64_t since_ms = req.since_utc_ms();
    const std::int64_t until_ms =
        (req.until_utc_ms() > 0) ? req.until_utc_ms()
                                 : static_cast<std::int64_t>(NowUtcNs() / 1000000ULL);
    if (since_ms > 0 && until_ms > since_ms) {
      const std::int64_t span_ms = until_ms - since_ms;
      if (span_ms > static_cast<std::int64_t>(max_buckets) * 60000LL ||
          span_ms > 7LL * 86400LL * 1000LL) {
        table = "telem_rollup_10m";
        bucket_step_s = 600LL;
        eff_res = "10m";
      }
    }
  } else {
    if (error_out != nullptr) {
      *error_out = "unsupported rollup resolution '" + req.resolution() +
                   "' (expected 10s|1m|5m|10m|1h|auto)";
    }
    return false;
  }

  if (cfg_.sqlite_spool_path.empty()) {
    return true;
  }

  auto run_query = [&](::sqlite3* db) -> bool {
    if (!ExecuteQueryRollupsOnSqlite(
            db, req, table, bucket_step_s, eff_res, max_buckets, resp, error_out)) {
      return false;
    }
    // Cascading retention fallback: when querying historical spans beyond a finer table's
    // retention window (10s: 6h, 1m: 7d, 10m: 90d), transparently step down to the next
    // available rollup tier instead of returning an empty plot.
    if (eff_res == "10s" && resp.series_size() == 0) {
      if (!ExecuteQueryRollupsOnSqlite(
              db, req, "telem_rollup_1m", 60LL, "1m", max_buckets, resp, error_out)) {
        return false;
      }
      if (resp.series_size() == 0) {
        return ExecuteQueryRollupsOnSqlite(
            db, req, "telem_rollup_10m", 600LL, "10m", max_buckets, resp, error_out);
      }
      return true;
    }
    if ((eff_res == "1m" || eff_res == "5m") && resp.series_size() == 0) {
      return ExecuteQueryRollupsOnSqlite(
          db, req, "telem_rollup_10m", 600LL, "10m", max_buckets, resp, error_out);
    }
    return true;
  };

  const bool is_mem_db = (cfg_.sqlite_spool_path == ":memory:" ||
                          cfg_.sqlite_spool_path.find("mode=memory") != std::string::npos);
  DrainAsyncSqliteQueue();
  if (is_mem_db) {
    std::lock_guard<std::mutex> lk(sink_mu_);
    return run_query(sqlite_db_);
  }

  std::error_code fs_ec;
  if (!std::filesystem::exists(cfg_.sqlite_spool_path, fs_ec)) {
    return true;
  }

  ::sqlite3* ro_db = nullptr;
  const int open_rc = ::sqlite3_open_v2(
      cfg_.sqlite_spool_path.c_str(), &ro_db, SQLITE_OPEN_READONLY | SQLITE_OPEN_NOMUTEX, nullptr);
  if (open_rc != SQLITE_OK) {
    if (ro_db != nullptr) {
      if (error_out != nullptr) {
        *error_out = ::sqlite3_errmsg(ro_db);
      }
      ::sqlite3_close(ro_db);
    } else if (error_out != nullptr) {
      *error_out = "sqlite3_open_v2(READONLY) failed";
    }
    return false;
  }
  ::sqlite3_busy_timeout(ro_db, 1000);
  const bool ok = run_query(ro_db);
  ::sqlite3_close(ro_db);
  return ok;
}

void RegisterTelemetryHistoryRpcHandlers(muon::backbone::ControlServer& endpoint,
                                         TelemHistorian& historian) {
  auto handler = [&historian](const muon::backbone::ControlContext&,
                              const muon::v1::QueryRollupsRequest& req,
                              muon::v1::QueryRollupsResponse& rep) -> muon::backbone::ControlStatus {
    std::string err;
    if (!historian.QueryRollups(req, rep, &err)) {
      const bool bad_arg = err.find("unsupported rollup resolution") != std::string::npos;
      return muon::backbone::ControlStatus::Error(
          bad_arg ? 400 : 500,
          bad_arg ? "INVALID_ARGUMENT" : "SQLITE_QUERY_FAILED",
          err.empty() ? "QueryRollups failed" : err);
    }
    return muon::backbone::ControlStatus::Ok();
  };

  for (const char* svc_name : {
           "muon.v1.TelemetryHistoryService",
           "TelemetryHistoryService",
           "telemetry_history",
           "history",
       }) {
    endpoint.register_handler<muon::v1::QueryRollupsRequest, muon::v1::QueryRollupsResponse>(
        svc_name, "QueryRollups", handler);
  }
}

}  // namespace muon::telem_historian
