#include <CLI/CLI.hpp>
#include <nlohmann/json.hpp>

#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/backbone/logging.hh"
#include "muon/backbone/sd_notify.hh"
#include "muon/domains/controllers.hh"
#include "muon/domains/gen1_modbus_adapters.hh"
#include "muon/hal/mbusd_server.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/hal/trace_replay.hh"
#include "muon/instrument/cli_config_env.hh"
#include "muon/regime/tbm_replay.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/regime.pb.h"

namespace {

using Json = nlohmann::json;

volatile std::sig_atomic_t g_stop_requested = 0;

void HandleSignal(int) noexcept { g_stop_requested = 1; }

std::uint64_t NowUtcNs() noexcept {
  const auto now = std::chrono::system_clock::now().time_since_epoch();
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(now).count());
}

void SplitInt32Be(std::int32_t val, std::uint16_t& hi_out, std::uint16_t& lo_out) noexcept {
  const auto u = static_cast<std::uint32_t>(val);
  hi_out = static_cast<std::uint16_t>((u >> 16U) & 0xFFFFU);
  lo_out = static_cast<std::uint16_t>(u & 0xFFFFU);
}

std::uint16_t ClampU16(double v) noexcept {
  if (!std::isfinite(v) || v <= 0.0) return 0U;
  if (v >= 65535.0) return 65535U;
  return static_cast<std::uint16_t>(std::llround(v));
}

void SeedHvHoldingAndInputs(muon::hal::SimModbusBus& bus,
                            std::uint8_t unit_id,
                            const std::array<double, 4>& voltage_v,
                            const std::array<double, 4>& current_na,
                            bool seed_holding) {
  muon::domains::Gen1HvModbusAdapter::SeedSimInputRegisters(bus, unit_id, voltage_v, current_na);
  if (!seed_holding) return;
  for (std::size_t ch = 0; ch < 4U; ++ch) {
    const auto base_addr = static_cast<std::uint16_t>(40U * (ch + 1U));
    std::vector<std::uint16_t> hr(14U, 0U);
    hr[0] = 1U;  // hw_on = true
    hr[1] = (voltage_v[ch] > 1.0) ? 1U : 0U;
    hr[2] = ClampU16(voltage_v[ch] * 10.0);
    hr[3] = 200U;  // 20 V/s with hr[4]=10 (1.0 s)
    hr[4] = 10U;
    hr[5] = 500U;  // 50 V/s with hr[6]=10 (1.0 s)
    hr[6] = 10U;
    hr[10] = 4U;  // hardware cut on overcurrent
    std::uint16_t cli_hi = 0U;
    std::uint16_t cli_lo = 0U;
    SplitInt32Be(10000, cli_hi, cli_lo);  // 1000.0 nA default limit
    hr[11] = cli_hi;
    hr[12] = cli_lo;
    bus.SetHoldingRegisters(unit_id, base_addr, hr);
  }
}

struct PlantBuses {
  std::shared_ptr<muon::hal::SimModbusBus> pwr{std::make_shared<muon::hal::SimModbusBus>()};
  std::shared_ptr<muon::hal::SimModbusBus> box{std::make_shared<muon::hal::SimModbusBus>()};
  std::shared_ptr<muon::hal::SimModbusBus> mfc{std::make_shared<muon::hal::SimModbusBus>()};
  std::shared_ptr<muon::hal::SimModbusBus> ext{std::make_shared<muon::hal::SimModbusBus>()};
  std::shared_ptr<muon::hal::SimModbusBus> usrio{std::make_shared<muon::hal::SimModbusBus>()};
};

void ApplyFrameToBuses(const muon::hal::HistoricalStationFrame& f,
                       const PlantBuses& buses,
                       double flow_out_gas_factor,
                       double velocity_scale,
                       bool seed_hv_holding) {
  static const muon::domains::LvController kRefLv;
  muon::domains::Gen1LvModbusAdapter::SeedSimRegisters(*buses.pwr, 1U, kRefLv);
  SeedHvHoldingAndInputs(*buses.pwr, 8U, f.hv_v, f.hv_i_na, seed_hv_holding);

  muon::domains::Gen1EnvModbusAdapter::SeedSimFloat100Registers(
      *buses.box, 5U, f.env_internal_temp_c, f.env_internal_rh);
  muon::domains::Gen1PoseModbusAdapter::SeedSimRegisters(
      *buses.box, 7U, f.pose_roll_deg, f.pose_pitch_deg, f.pose_yaw_deg, f.pose_temp_c);
  muon::domains::Gen1VibrationModbusAdapter::SeedSimRegisters(
      *buses.box, 8U, f.vib_internal, velocity_scale);

  muon::domains::Gen1GasModbusAdapter::SeedSimRegisters(
      *buses.mfc, 4U, *buses.usrio, 10U,
      f.flow_in_sccm, f.flow_set_sccm, f.flow_out_sccm * flow_out_gas_factor,
      f.flow_sum_sccm, f.box_pressure_kpa, f.mfc_open, f.outlet_valve_open);

  muon::domains::Gen1EnvModbusAdapter::SeedSimFloat100Registers(
      *buses.ext, 6U, f.env_external_temp_c, f.env_external_rh);
  muon::domains::Gen1VibrationModbusAdapter::SeedSimRegisters(
      *buses.ext, 9U, f.vib_external, velocity_scale);
}

muon::hal::HistoricalStationFrame MakeDefaultFrame() {
  muon::hal::HistoricalStationFrame f{};
  f.has_lv = true;
  f.hv_v = {520.0, 520.0, 520.0, 820.0};
  f.hv_i_na = {12.0, 12.0, 12.0, 4.0};
  f.flow_in_sccm = 20.0;
  f.flow_set_sccm = 20.0;
  f.flow_out_sccm = 19.6;
  f.flow_sum_sccm = 100.0;
  f.box_pressure_kpa = 0.25;
  f.mfc_open = true;
  f.outlet_valve_open = true;
  f.env_internal_temp_c = 25.0;
  f.env_internal_rh = 40.0;
  f.env_external_temp_c = 26.0;
  f.env_external_rh = 60.0;
  f.pose_roll_deg = 0.68;
  f.pose_pitch_deg = 32.44;
  f.pose_yaw_deg = 0.0;
  f.pose_temp_c = 25.0;
  f.vib_internal.accel_g = {0.0, 0.0, 1.0};
  f.vib_internal.vel_mm_s = {0.1, 0.1, 0.1};
  f.vib_internal.temp_c = 25.0;
  f.vib_external.accel_g = {0.0, 0.0, 1.0};
  f.vib_external.vel_mm_s = {0.2, 0.2, 0.2};
  f.vib_external.temp_c = 26.0;
  return f;
}

void ParseVibrationJson(const Json& j,
                        double fallback_temp,
                        muon::hal::VibrationSnapshot& out) {
  if (!j.is_object()) return;
  auto read_axis = [](const Json& parent, const char* key, muon::hal::Axis3d& dst) {
    if (!parent.contains(key)) return;
    const auto& v = parent[key];
    if (v.is_array() && v.size() >= 3U) {
      dst.x = v[0].get<double>();
      dst.y = v[1].get<double>();
      dst.z = v[2].get<double>();
    } else if (v.is_object()) {
      dst.x = v.value("x", dst.x);
      dst.y = v.value("y", dst.y);
      dst.z = v.value("z", dst.z);
    }
  };
  read_axis(j, "accel_g", out.accel_g);
  read_axis(j, "vel_mm_s", out.vel_mm_s);
  read_axis(j, "disp_um", out.disp_um);
  read_axis(j, "dom_freq_hz", out.dom_freq_hz);
  out.temp_c = j.value("temp_c", fallback_temp);
}

std::optional<std::uint64_t> ParseTimestampFieldNs(const Json& j, const char* ns_key,
                                                   const char* iso_key) {
  if (j.contains(ns_key) && j[ns_key].is_number_unsigned()) {
    return j[ns_key].get<std::uint64_t>();
  }
  if (j.contains(ns_key) && j[ns_key].is_number_integer()) {
    const auto v = j[ns_key].get<std::int64_t>();
    if (v > 0) return static_cast<std::uint64_t>(v);
  }
  if (j.contains(iso_key) && j[iso_key].is_string()) {
    return muon::hal::ParseUtcNsFromIso8601(j[iso_key].get<std::string>());
  }
  return std::nullopt;
}

bool ParseSensorJson(const Json& j, muon::hal::HistoricalStationFrame& out) {
  const auto ts = ParseTimestampFieldNs(j, "event_time_utc_ns", "timestamp");
  if (!ts.has_value()) return false;
  out = muon::hal::HistoricalStationFrame{};
  out.event_time_utc_ns = *ts;
  out.has_lv = j.value("has_lv", true);

  if (j.contains("hv_v") && j["hv_v"].is_array()) {
    for (std::size_t i = 0; i < 4U && i < j["hv_v"].size(); ++i) {
      if (j["hv_v"][i].is_number()) out.hv_v[i] = j["hv_v"][i].get<double>();
    }
  }
  if (j.contains("hv_i_na") && j["hv_i_na"].is_array()) {
    for (std::size_t i = 0; i < 4U && i < j["hv_i_na"].size(); ++i) {
      if (j["hv_i_na"][i].is_number()) out.hv_i_na[i] = j["hv_i_na"][i].get<double>();
    }
  }

  out.flow_in_sccm = j.value("flow_in_sccm", 0.0);
  out.flow_set_sccm = j.value("flow_set_sccm", out.flow_in_sccm);
  out.flow_out_sccm = j.value("flow_out_sccm", 0.0);
  out.flow_sum_sccm = j.value("flow_sum_sccm", 0.0);
  out.box_pressure_kpa = j.value("box_pressure_kpa", 0.0);
  out.mfc_open = j.value("mfc_open", out.flow_in_sccm > 0.1 || out.flow_set_sccm > 0.1);
  out.outlet_valve_open = j.value("outlet_valve_open", out.mfc_open || out.flow_out_sccm > 0.1);

  out.env_internal_temp_c = j.value("env_internal_temp_c", 25.0);
  out.env_internal_rh = j.value("env_internal_rh", 45.0);
  out.env_external_temp_c = j.value("env_external_temp_c", 25.0);
  out.env_external_rh = j.value("env_external_rh", 60.0);

  out.pose_roll_deg = j.value("pose_roll_deg", 0.0);
  out.pose_pitch_deg = j.value("pose_pitch_deg", 0.0);
  out.pose_yaw_deg = j.value("pose_yaw_deg", 0.0);
  out.pose_temp_c = j.value("pose_temp_c", out.env_internal_temp_c);

  out.vib_internal.temp_c = out.env_internal_temp_c;
  out.vib_external.temp_c = out.env_external_temp_c;
  if (j.contains("vib_internal")) {
    ParseVibrationJson(j["vib_internal"], out.env_internal_temp_c, out.vib_internal);
  }
  if (j.contains("vib_external")) {
    ParseVibrationJson(j["vib_external"], out.env_external_temp_c, out.vib_external);
  }

  if (j.contains("shield_state") && j["shield_state"].is_string()) {
    out.tbm_shield_state = j["shield_state"].get<std::string>();
  }
  if (j.contains("ring_number") && j["ring_number"].is_number_integer()) {
    out.tbm_ring_no = j["ring_number"].get<int>();
  }
  if (j.contains("chainage_m") && j["chainage_m"].is_number()) {
    out.tbm_chainage_m = j["chainage_m"].get<double>();
  }
  return true;
}

bool ParseTbmJson(const Json& j, muon::regime::TbmReplayRecord& out) {
  const auto ts = ParseTimestampFieldNs(j, "event_time_utc_ns", "timestamp");
  if (!ts.has_value()) return false;
  out = muon::regime::TbmReplayRecord{};
  out.recorded_utc_ns = *ts;
  out.end_recorded_utc_ns = j.value("end_recorded_utc_ns", *ts);
  out.source_id = j.value("source_id", std::string("db_tbm"));
  if (j.contains("payload") && j["payload"].is_object()) {
    out.payload_json = j["payload"].dump(-1, ' ', false, Json::error_handler_t::replace);
  } else if (j.contains("payload_json") && j["payload_json"].is_string()) {
    out.payload_json = j["payload_json"].get<std::string>();
  } else {
    out.payload_json = j.dump(-1, ' ', false, Json::error_handler_t::replace);
  }
  return true;
}

class ControlSink {
 public:
  void AttachFd(int fd) {
    std::lock_guard<std::mutex> lk(mu_);
    fd_ = fd;
    use_stdout_ = false;
  }
  void EnableStdout() {
    std::lock_guard<std::mutex> lk(mu_);
    fd_ = -1;
    use_stdout_ = true;
  }
  void SendCommand(const Json& cmd) {
    const std::string line = cmd.dump() + "\n";
    std::lock_guard<std::mutex> lk(mu_);
    if (use_stdout_) {
      std::cout << line << std::flush;
      return;
    }
    if (fd_ < 0) return;
    const char* ptr = line.data();
    std::size_t rem = line.size();
    while (rem > 0U) {
      const ssize_t n = ::write(fd_, ptr, rem);
      if (n <= 0) {
        fd_ = -1;
        break;
      }
      ptr += n;
      rem -= static_cast<std::size_t>(n);
    }
  }

 private:
  std::mutex mu_;
  int fd_{-1};
  bool use_stdout_{false};
};

struct ReplayEngineState {
  std::mutex mu;

  // Offline backing store (when loaded from CSV/TBM files)
  bool offline_mode{false};
  std::vector<muon::hal::HistoricalStationFrame> all_sensors;
  std::size_t offline_sensor_idx{0};
  muon::regime::TbmReplaySource offline_tbm;

  // Streaming sliding buffer
  std::deque<muon::hal::HistoricalStationFrame> stream_sensors;
  std::deque<muon::regime::TbmReplayRecord> stream_tbms;
  std::size_t max_buffer_frames{4096U};
  bool stream_eof{false};

  std::uint64_t meta_start_utc_ns{0ULL};
  std::uint64_t meta_end_utc_ns{0ULL};
  std::uint64_t recorded_origin_utc_ns{0ULL};
  std::uint64_t current_recorded_utc_ns{0ULL};
  std::uint64_t rebase_origin_utc_ns{0ULL};

  muon::hal::ReplayClockMode clock_mode{muon::hal::ReplayClockMode::kRebased};
  double speedup{1.0};
  bool max_speed{false};
  bool loop{false};
  bool paused{false};
  bool stopped{false};
  bool at_eof{false};
  bool seeded_first_hv_holding{false};

  std::chrono::steady_clock::time_point anchor_steady{};
  std::uint64_t anchor_recorded_utc_ns{0ULL};
  bool anchor_valid{false};

  std::optional<muon::hal::HistoricalStationFrame> active_frame;
  std::uint64_t sensor_records_received{0ULL};
  std::uint64_t tbm_records_received{0ULL};
  std::uint64_t sensor_frames_emitted{0ULL};
  std::uint64_t daq_frames_reported{0ULL};
  std::uint64_t tbm_events_emitted{0ULL};
  std::uint64_t last_ack_recorded_utc_ns{0ULL};
  std::uint64_t frames_since_ack{0ULL};
  std::string last_csv_tbm_sig;
  std::string last_error;

  std::uint64_t MapUtcLocked(std::uint64_t rec_ns) const noexcept {
    if (rec_ns == 0ULL) return 0ULL;
    if (clock_mode == muon::hal::ReplayClockMode::kRecorded) {
      return rec_ns;
    }
    const std::uint64_t orig =
        (recorded_origin_utc_ns != 0ULL) ? recorded_origin_utc_ns : rec_ns;
    const std::uint64_t delta = (rec_ns >= orig) ? (rec_ns - orig) : 0ULL;
    return rebase_origin_utc_ns + delta;
  }

  std::uint64_t StartRecordedUtcLocked() const noexcept {
    if (meta_start_utc_ns != 0ULL) return meta_start_utc_ns;
    if (recorded_origin_utc_ns != 0ULL) return recorded_origin_utc_ns;
    if (!all_sensors.empty()) return all_sensors.front().event_time_utc_ns;
    if (!stream_sensors.empty()) return stream_sensors.front().event_time_utc_ns;
    return 0ULL;
  }

  std::uint64_t EndRecordedUtcLocked() const noexcept {
    if (meta_end_utc_ns != 0ULL) return meta_end_utc_ns;
    if (!all_sensors.empty()) return all_sensors.back().event_time_utc_ns;
    if (!stream_sensors.empty()) return stream_sensors.back().event_time_utc_ns;
    return StartRecordedUtcLocked();
  }

  muon::v1::ScenarioReplayStatus ToStatusProtoLocked() const {
    muon::v1::ScenarioReplayStatus s;
    if (stopped) {
      s.set_state("idle");
    } else if (paused) {
      s.set_state("paused");
    } else if (at_eof) {
      s.set_state("ended");
    } else {
      s.set_state("playing");
    }
    s.set_clock_policy(clock_mode == muon::hal::ReplayClockMode::kRebased ? "rebased"
                                                                          : "recorded");
    s.set_speedup(speedup);
    s.set_max_speed(max_speed);
    s.set_loop(loop);
    s.set_paused(paused);

    const std::uint64_t rec_start = StartRecordedUtcLocked();
    const std::uint64_t rec_end = EndRecordedUtcLocked();
    const std::uint64_t rec_cur =
        (current_recorded_utc_ns != 0ULL) ? current_recorded_utc_ns : rec_start;
    s.set_start_utc_ns(MapUtcLocked(rec_start));
    s.set_end_utc_ns(MapUtcLocked(rec_end));
    s.set_virtual_utc_ns(MapUtcLocked(rec_cur));

    double ratio = 0.0;
    if (rec_end > rec_start && rec_cur >= rec_start) {
      ratio = std::clamp(
          static_cast<double>(rec_cur - rec_start) / static_cast<double>(rec_end - rec_start),
          0.0, 1.0);
    } else if (at_eof) {
      ratio = 1.0;
    }
    s.set_progress_ratio(ratio);
    s.set_sensor_frames(sensor_frames_emitted);
    s.set_daq_frames(daq_frames_reported);
    s.set_tbm_events(tbm_events_emitted);
    s.set_last_error(last_error);
    return s;
  }
};

void ForwardTbmBatchToRegime(muon::backbone::ControlClient* regime_rpc,
                             bool replay_mode,
                             std::uint64_t reference_utc_ns,
                             const std::vector<muon::regime::TbmReplayRecord>& batch,
                             std::uint64_t& tbm_counter,
                             std::string& last_err_out) {
  if (batch.empty() || regime_rpc == nullptr) return;
  muon::v1::IngestObservationsRequest req;
  req.set_replay_mode(replay_mode);
  if (reference_utc_ns != 0ULL) {
    req.set_reference_utc_ns(reference_utc_ns);
  }
  const std::uint64_t now_ns = NowUtcNs();
  for (const auto& rec : batch) {
    auto* obs = req.add_observations();
    obs->set_source(muon::v1::SIGNAL_SOURCE_OFFICIAL_LOG);
    obs->set_event_time_utc_ns(rec.recorded_utc_ns);
    obs->set_ingested_at_utc_ns(replay_mode ? rec.recorded_utc_ns : now_ns);
    auto* tbm = obs->mutable_tbm();
    tbm->set_raw_json(rec.payload_json);

    auto pj = Json::parse(rec.payload_json, nullptr, false);
    if (pj.is_object()) {
      if (pj.contains("SHIELD_STATE") && pj["SHIELD_STATE"].is_string()) {
        tbm->set_shield_state(pj["SHIELD_STATE"].get<std::string>());
      } else if (pj.contains("shield_state") && pj["shield_state"].is_string()) {
        tbm->set_shield_state(pj["shield_state"].get<std::string>());
      } else if (pj.contains("state") && pj["state"].is_string()) {
        tbm->set_shield_state(pj["state"].get<std::string>());
      }
      if (pj.contains("ring_no") && pj["ring_no"].is_number_integer()) {
        tbm->set_ring_no(pj["ring_no"].get<std::int64_t>());
      } else if (pj.contains("ring_number") && pj["ring_number"].is_number_integer()) {
        tbm->set_ring_no(pj["ring_number"].get<std::int64_t>());
      }
      if (pj.contains("chainage_m") && pj["chainage_m"].is_number()) {
        tbm->set_chainage_m(pj["chainage_m"].get<double>());
      }
    }
  }

  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(1000);
  const auto res =
      regime_rpc->call<muon::v1::IngestObservationsRequest, muon::v1::IngestObservationsResponse>(
          "regime", "IngestObservations", req, ropts);
  if (!res.status.ok) {
    last_err_out = "regime IngestObservations: " + res.status.detail;
  } else {
    tbm_counter += batch.size();
  }
}

void ForwardDaqReplayControl(muon::backbone::ControlClient* daq_rpc,
                             const muon::v1::ScenarioReplayControlRequest& cmd,
                             std::uint64_t& daq_frames_out,
                             std::string& last_err_out) {
  if (daq_rpc == nullptr) return;
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(1000);
  const auto& action = cmd.action();
  if (action == "start") {
    muon::v1::ReplayStartRequest req;
    if (cmd.has_speedup()) req.set_speedup(cmd.speedup());
    if (cmd.has_max_speed()) req.set_pacing_mode(cmd.max_speed() ? "max_speed" : "realtime");
    if (cmd.has_loop()) req.set_loop(cmd.loop());
    const auto r =
        daq_rpc->call<muon::v1::ReplayStartRequest, muon::v1::CommandResponse>(
            "replay", "Start", req, ropts);
    if (!r.status.ok) last_err_out = "daq replay Start: " + r.status.detail;
  } else if (action == "pause") {
    muon::v1::ReplaySimpleRequest req;
    req.set_reason("plant_replayd_pause");
    const auto r =
        daq_rpc->call<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
            "replay", "Pause", req, ropts);
    if (!r.status.ok) last_err_out = "daq replay Pause: " + r.status.detail;
  } else if (action == "resume") {
    muon::v1::ReplaySimpleRequest req;
    req.set_reason("plant_replayd_resume");
    const auto r =
        daq_rpc->call<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
            "replay", "Resume", req, ropts);
    if (!r.status.ok) last_err_out = "daq replay Resume: " + r.status.detail;
  } else if (action == "stop") {
    muon::v1::ReplaySimpleRequest req;
    req.set_reason("plant_replayd_stop");
    const auto r =
        daq_rpc->call<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
            "replay", "Stop", req, ropts);
    if (!r.status.ok) last_err_out = "daq replay Stop: " + r.status.detail;
  } else if (action == "seek") {
    muon::v1::ReplaySeekRequest req;
    if (cmd.has_seek_utc_ns()) req.set_utc_ns(cmd.seek_utc_ns());
    if (cmd.has_seek_progress_ratio()) req.set_progress_ratio(cmd.seek_progress_ratio());
    const auto r =
        daq_rpc->call<muon::v1::ReplaySeekRequest, muon::v1::CommandResponse>(
            "replay", "Seek", req, ropts);
    if (!r.status.ok) last_err_out = "daq replay Seek: " + r.status.detail;
  } else if (action == "set_speedup") {
    muon::v1::ReplaySpeedupRequest req;
    if (cmd.has_speedup()) req.set_speedup(cmd.speedup());
    if (cmd.has_max_speed()) req.set_pacing_mode(cmd.max_speed() ? "max_speed" : "realtime");
    const auto r =
        daq_rpc->call<muon::v1::ReplaySpeedupRequest, muon::v1::CommandResponse>(
            "replay", "SetSpeedup", req, ropts);
    if (!r.status.ok) last_err_out = "daq replay SetSpeedup: " + r.status.detail;
  }

  muon::v1::GetStatusRequest greq;
  const auto st = daq_rpc->call<muon::v1::GetStatusRequest, muon::v1::ReplayStatus>(
      "replay", "GetReplayStatus", greq, ropts);
  if (st.status.ok) {
    daq_frames_out = st.reply.frames_published();
  }
}

void IngestJsonLine(const std::string& line, ReplayEngineState& st) {
  if (line.empty()) return;
  auto j = Json::parse(line, nullptr, false);
  if (!j.is_object()) return;

  const std::string typ = j.value("type", "");
  if (typ == "window_meta") {
    const auto start_ns = ParseTimestampFieldNs(j, "start_utc_ns", "start_iso");
    const auto end_ns = ParseTimestampFieldNs(j, "end_utc_ns", "end_iso");
    std::lock_guard<std::mutex> lk(st.mu);
    if (start_ns.has_value()) {
      st.meta_start_utc_ns = *start_ns;
      if (st.recorded_origin_utc_ns == 0ULL) {
        st.recorded_origin_utc_ns = *start_ns;
      }
    }
    if (end_ns.has_value()) {
      st.meta_end_utc_ns = *end_ns;
    }
    return;
  }

  if (typ == "eof") {
    std::lock_guard<std::mutex> lk(st.mu);
    st.stream_eof = true;
    return;
  }

  if (typ == "tbm") {
    muon::regime::TbmReplayRecord rec;
    if (!ParseTbmJson(j, rec)) return;
    std::lock_guard<std::mutex> lk(st.mu);
    ++st.tbm_records_received;
    st.stream_tbms.push_back(std::move(rec));
    return;
  }

  if (typ == "sensor" || typ.empty()) {
    muon::hal::HistoricalStationFrame f;
    if (!ParseSensorJson(j, f)) return;
    std::lock_guard<std::mutex> lk(st.mu);
    st.stream_eof = false;
    if (st.recorded_origin_utc_ns == 0ULL) {
      st.recorded_origin_utc_ns = f.event_time_utc_ns;
    }
    ++st.sensor_records_received;
    st.stream_sensors.push_back(std::move(f));
  }
}

void ReadStreamLoopFromFd(int fd,
                          ReplayEngineState& st,
                          std::atomic<bool>& stop_flag,
                          std::size_t max_buffer_frames) {
  std::string pending;
  char buf[8192];
  while (!stop_flag.load(std::memory_order_acquire)) {
    bool buffer_full = false;
    {
      std::lock_guard<std::mutex> lk(st.mu);
      buffer_full = (st.stream_sensors.size() >= max_buffer_frames);
    }
    if (buffer_full) {
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      continue;
    }

    struct pollfd pfd{};
    pfd.fd = fd;
    pfd.events = POLLIN;
    const int prc = ::poll(&pfd, 1, 100);
    if (prc < 0) {
      if (errno == EINTR) continue;
      break;
    }
    if (prc == 0) continue;
    if ((pfd.revents & POLLIN) != 0) {
      const ssize_t n = ::read(fd, buf, sizeof(buf));
      if (n == 0) {
        std::lock_guard<std::mutex> lk(st.mu);
        st.stream_eof = true;
        break;
      }
      if (n < 0) {
        if (errno == EINTR || errno == EAGAIN) continue;
        break;
      }
      pending.append(buf, static_cast<std::size_t>(n));
      std::size_t pos = 0;
      while (true) {
        const std::size_t nl = pending.find('\n', pos);
        if (nl == std::string::npos) break;
        std::string line = pending.substr(pos, nl - pos);
        if (!line.empty() && line.back() == '\r') line.pop_back();
        IngestJsonLine(line, st);
        pos = nl + 1U;
      }
      if (pos > 0U) {
        pending.erase(0U, pos);
      }
      continue;
    }
    if ((pfd.revents & (POLLHUP | POLLERR)) != 0) {
      std::lock_guard<std::mutex> lk(st.mu);
      st.stream_eof = true;
      break;
    }
  }
}

}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGINT, HandleSignal);
  std::signal(SIGTERM, HandleSignal);
  std::signal(SIGPIPE, SIG_IGN);

  std::string listen_host = "0.0.0.0";
  std::uint16_t port_pwr = 15505;
  std::uint16_t port_box = 15330;
  std::uint16_t port_mfc = 15501;
  std::uint16_t port_ext = 15331;
  std::uint16_t port_usrio = 15503;

  std::string rpc_endpoint = "tcp://0.0.0.0:5563";
  std::string daq_replay_rpc;
  std::string regime_rpc;
  std::string stream_socket_path;
  bool stream_stdin = false;
  std::string replay_csv_path;
  std::string replay_tbm_path;
  std::string clock_str = "rebased";
  double speedup = 1.0;
  bool loop_replay = false;
  bool start_paused = false;
  double flow_out_gas_factor = 0.63;
  double velocity_scale = 0.01;
  std::uint32_t tick_ms = 100U;
  std::size_t max_buffer_frames = 4096U;
  std::string ready_file;
  std::string summary_file;
  bool exit_on_eof = false;
  std::string log_file;
  std::string log_level = "INFO";
  bool quiet = false;

  CLI::App app{
      "muon-hil-simd - Multi-Bus Gen-1 Modbus-TCP & DB Stream HIL Plant Simulator"};
  muon::instrument::ConfigureCliConfigFile(
      app, "--cli-config", "MUON_HIL_SIMD_CONFIG",
      "Read CLI options from INI/TOML config file", argc, argv);
  app.add_option("--listen-host", listen_host, "Modbus-TCP bind host (default: 0.0.0.0)");
  app.add_option("--port-pwr", port_pwr, "bus_pwr_rtu Modbus-TCP port (LV uid=1, HV uid=8)");
  app.add_option("--port-box", port_box, "bus_box_tcp Modbus-TCP port (Env uid=5, Pose uid=7, Vib uid=8)");
  app.add_option("--port-mfc", port_mfc, "bus_mfc_rtu Modbus-TCP port (Gas MFC uid=4)");
  app.add_option("--port-ext", port_ext, "bus_ext_tcp Modbus-TCP port (Ext Env uid=6, Ext Vib uid=9)");
  app.add_option("--port-usrio", port_usrio, "bus_usrio_rtu Modbus-TCP port (Gas USR-IO uid=10)");
  app.add_option("--control-endpoint,--rpc-endpoint", rpc_endpoint,
                 "ScenarioReplayService Backbone ControlBus bind URI")
      ->envname("MUON_HIL_SIM_CONTROL");
  app.add_option("--daq-replay-control,--daq-replay-rpc", daq_replay_rpc,
                 "Optional muon-daq-replayd ReplayService ControlBus URI")
      ->envname("MUON_REPLAY_CONTROL");
  app.add_option("--regime-control,--regime-rpc", regime_rpc,
                 "Optional muon-stationd/muon-regimed RegimeService ControlBus URI for TBM feed")
      ->envname("MUON_REGIME_CONTROL");
  app.add_option("--stream-socket", stream_socket_path, "UNIX stream socket path for live DB JSONL chunks");
  app.add_flag("--stream-stdin", stream_stdin, "Read live DB JSONL chunks from stdin");
  app.add_option("--replay-csv", replay_csv_path, "Offline fallback 55-col Shentie CSV trace");
  app.add_option("--replay-tbm", replay_tbm_path, "Offline fallback TBM JSON/JSONL/CSV trace");
  app.add_option("--clock", clock_str, "Clock policy: rebased | recorded");
  app.add_option("--speedup", speedup, "Initial replay speedup multiplier");
  app.add_flag("--loop", loop_replay, "Loop offline CSV/TBM playback at EOF");
  app.add_flag("--start-paused", start_paused, "Start paused until ScenarioReplayService resume/start");
  app.add_option("--flow-out-gas-factor", flow_out_gas_factor,
                 "Gas factor matching device_map.toml (default: 0.63)");
  app.add_option("--velocity-scale", velocity_scale,
                 "Vibration velocity register scale (default: 0.01 mm/s/count)");
  app.add_option("--tick-ms", tick_ms, "Modbus/TBM replay tick period (ms)");
  app.add_option("--max-buffer-frames", max_buffer_frames, "Max buffered JSONL sensor frames in RAM");
  app.add_option("--ready-file", ready_file, "Optional JSON file written with bound ports on startup");
  app.add_option("--summary-file", summary_file, "Optional JSON file written with drain/completeness metrics on exit");
  app.add_flag("--exit-on-eof", exit_on_eof, "Exit cleanly once input stream reaches EOF and drains");
  app.add_option("--log-file", log_file, "Optional rotating log file path");
  app.add_option("--log-level", log_level, "Quill log level (INFO|WARN|ERROR|DEBUG)");
  app.add_flag("--quiet", quiet, "Suppress stderr status logs");

  CLI11_PARSE(app, argc, argv);

  muon::backbone::DaemonLogOptions log_opts{};
  log_opts.log_file = log_file;
  log_opts.level = log_level;
  log_opts.quiet = quiet;
  auto* logger = muon::backbone::InitDaemonLogging("muon-hil-simd", log_opts);

  ReplayEngineState engine;
  engine.max_buffer_frames = std::max<std::size_t>(128U, max_buffer_frames);
  engine.speedup = (std::isfinite(speedup) && speedup > 0.0) ? speedup : 1.0;
  engine.loop = loop_replay;
  engine.paused = start_paused;
  engine.rebase_origin_utc_ns = NowUtcNs();
  if (clock_str == "recorded") {
    engine.clock_mode = muon::hal::ReplayClockMode::kRecorded;
  } else if (clock_str == "rebased") {
    engine.clock_mode = muon::hal::ReplayClockMode::kRebased;
  } else {
    std::cerr << "Invalid --clock (expected rebased|recorded): " << clock_str << "\n";
    return 2;
  }

  if (!replay_csv_path.empty()) {
    std::string err;
    muon::hal::TraceLoadOptions opts{};
    opts.velocity_scale = velocity_scale;
    if (!muon::hal::LoadShentieCsvTrace(replay_csv_path, engine.all_sensors, err, opts)) {
      std::cerr << "Failed to load --replay-csv: " << err << "\n";
      return 1;
    }
    engine.offline_mode = true;
    engine.sensor_records_received = engine.all_sensors.size();
    if (!engine.all_sensors.empty()) {
      engine.recorded_origin_utc_ns = engine.all_sensors.front().event_time_utc_ns;
      engine.current_recorded_utc_ns = engine.recorded_origin_utc_ns;
    }
  }
  if (!replay_tbm_path.empty()) {
    std::string err;
    if (!engine.offline_tbm.LoadFromFile(replay_tbm_path, err)) {
      std::cerr << "Failed to load --replay-tbm: " << err << "\n";
      return 1;
    }
  }

  PlantBuses buses;
  ApplyFrameToBuses(MakeDefaultFrame(), buses, flow_out_gas_factor, velocity_scale, true);

  auto start_bus_server = [&](std::uint16_t port,
                              const std::shared_ptr<muon::hal::SimModbusBus>& bus,
                              std::unique_ptr<muon::hal::MbusdServer>& srv_out,
                              const char* label) -> bool {
    muon::hal::MbusdConfig mcfg{};
    mcfg.listen_host = listen_host;
    mcfg.listen_port = port;
    mcfg.upstream_uri = std::string("sim://") + label;
    mcfg.command_delay_ms = 0;
    mcfg.timeout_ms = 500;
    srv_out = std::make_unique<muon::hal::MbusdServer>(
        mcfg, std::make_unique<muon::hal::SimModbusClient>(bus), bus);
    std::string err;
    if (!srv_out->Start(err)) {
      std::cerr << "Failed to start MbusdServer(" << label << "): " << err << "\n";
      return false;
    }
    return true;
  };

  std::unique_ptr<muon::hal::MbusdServer> srv_pwr, srv_box, srv_mfc, srv_ext, srv_usrio;
  if (!start_bus_server(port_pwr, buses.pwr, srv_pwr, "pwr") ||
      !start_bus_server(port_box, buses.box, srv_box, "box") ||
      !start_bus_server(port_mfc, buses.mfc, srv_mfc, "mfc") ||
      !start_bus_server(port_ext, buses.ext, srv_ext, "ext") ||
      !start_bus_server(port_usrio, buses.usrio, srv_usrio, "usrio")) {
    return 1;
  }

  muon::backbone::BackboneContext bb_ctx(1);
  muon::backbone::ControlNodeHost host(bb_ctx);
  auto& ep = host.add_endpoint("scenario_replay", rpc_endpoint);

  std::unique_ptr<muon::backbone::ControlClient> daq_rpc_cli;
  if (!daq_replay_rpc.empty() && daq_replay_rpc != "none") {
    daq_rpc_cli = std::make_unique<muon::backbone::ControlClient>(bb_ctx, daq_replay_rpc);
  }
  std::unique_ptr<muon::backbone::ControlClient> regime_rpc_cli;
  if (!regime_rpc.empty() && regime_rpc != "none") {
    regime_rpc_cli = std::make_unique<muon::backbone::ControlClient>(bb_ctx, regime_rpc);
  }

  ControlSink ctrl_sink;
  if (stream_stdin && stream_socket_path.empty()) {
    ctrl_sink.EnableStdout();
  }

  ep.register_handler<muon::v1::GetStatusRequest, muon::v1::ScenarioReplayStatus>(
      "scenario_replay", "GetStatus",
      [&](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
          muon::v1::ScenarioReplayStatus& rep) {
        if (daq_rpc_cli) {
          muon::v1::GetStatusRequest greq;
          muon::backbone::ControlCallOptions ropts{};
          ropts.timeout = std::chrono::milliseconds(500);
          const auto dr = daq_rpc_cli->call<muon::v1::GetStatusRequest, muon::v1::ReplayStatus>(
              "replay", "GetReplayStatus", greq, ropts);
          if (dr.status.ok) {
            std::lock_guard<std::mutex> lk(engine.mu);
            engine.daq_frames_reported = dr.reply.frames_published();
          }
        }
        std::lock_guard<std::mutex> lk(engine.mu);
        rep = engine.ToStatusProtoLocked();
        return muon::backbone::ControlStatus::Ok();
      });

  ep.register_handler<muon::v1::ScenarioReplayControlRequest, muon::v1::ScenarioReplayStatus>(
      "scenario_replay", "Control",
      [&](const muon::backbone::ControlContext&, const muon::v1::ScenarioReplayControlRequest& req,
          muon::v1::ScenarioReplayStatus& rep) {
        const auto& act = req.action();
        if (act != "start" && act != "pause" && act != "resume" && act != "stop" &&
            act != "seek" && act != "set_speedup") {
          return muon::backbone::ControlStatus::Error(
              400, "INVALID_ARGUMENT", "unsupported scenario_replay action: " + act,
              "INVALID_ARGUMENT");
        }
        std::optional<std::uint64_t> seek_request_utc;
        {
          std::lock_guard<std::mutex> lk(engine.mu);
          if (req.has_loop()) engine.loop = req.loop();
          if (req.has_speedup() && std::isfinite(req.speedup()) && req.speedup() > 0.0) {
            // Re-anchor smoothly when changing speedup so simulated clock doesn't jump.
            if (engine.anchor_valid && !engine.paused && !engine.stopped) {
              const auto now_s = std::chrono::steady_clock::now();
              const double dt_s = std::chrono::duration<double>(now_s - engine.anchor_steady).count();
              engine.anchor_recorded_utc_ns +=
                  static_cast<std::uint64_t>(std::max(0.0, dt_s) * engine.speedup * 1e9);
              engine.anchor_steady = now_s;
            }
            engine.speedup = req.speedup();
          }
          if (req.has_max_speed()) engine.max_speed = req.max_speed();

          if (act == "start") {
            engine.stopped = false;
            engine.paused = false;
            engine.at_eof = false;
            engine.anchor_steady = std::chrono::steady_clock::now();
            engine.anchor_valid = true;
            if (engine.offline_mode && engine.offline_sensor_idx >= engine.all_sensors.size()) {
              engine.offline_sensor_idx = 0U;
              engine.seeded_first_hv_holding = false;
            }
          } else if (act == "pause") {
            if (engine.anchor_valid && !engine.paused) {
              const auto now_s = std::chrono::steady_clock::now();
              const double dt_s = std::chrono::duration<double>(now_s - engine.anchor_steady).count();
              engine.anchor_recorded_utc_ns +=
                  static_cast<std::uint64_t>(std::max(0.0, dt_s) * engine.speedup * 1e9);
            }
            engine.paused = true;
          } else if (act == "resume") {
            engine.stopped = false;
            engine.paused = false;
            engine.anchor_steady = std::chrono::steady_clock::now();
            engine.anchor_valid = true;
          } else if (act == "stop") {
            engine.stopped = true;
            engine.paused = true;
            engine.anchor_valid = false;
          } else if (act == "seek") {
            const std::uint64_t rs = engine.StartRecordedUtcLocked();
            const std::uint64_t re = engine.EndRecordedUtcLocked();
            std::uint64_t target_rec = engine.current_recorded_utc_ns;
            if (req.has_seek_utc_ns()) {
              if (engine.clock_mode == muon::hal::ReplayClockMode::kRebased &&
                  req.seek_utc_ns() >= engine.rebase_origin_utc_ns) {
                target_rec =
                    engine.recorded_origin_utc_ns + (req.seek_utc_ns() - engine.rebase_origin_utc_ns);
              } else {
                target_rec = req.seek_utc_ns();
              }
            } else if (req.has_seek_progress_ratio() && re > rs) {
              const double r = std::clamp(req.seek_progress_ratio(), 0.0, 1.0);
              target_rec = rs + static_cast<std::uint64_t>(r * static_cast<double>(re - rs));
            }
            engine.at_eof = false;
            engine.current_recorded_utc_ns = target_rec;
            engine.anchor_recorded_utc_ns = target_rec;
            engine.anchor_steady = std::chrono::steady_clock::now();
            engine.anchor_valid = true;
            engine.seeded_first_hv_holding = false;

            if (engine.offline_mode) {
              const auto it = std::lower_bound(
                  engine.all_sensors.begin(), engine.all_sensors.end(), target_rec,
                  [](const muon::hal::HistoricalStationFrame& f, std::uint64_t t) {
                    return f.event_time_utc_ns < t;
                  });
              engine.offline_sensor_idx = static_cast<std::size_t>(it - engine.all_sensors.begin());
              engine.offline_tbm.SeekToRecordedUtcNs(target_rec);
            } else {
              while (!engine.stream_sensors.empty() &&
                     engine.stream_sensors.front().event_time_utc_ns < target_rec) {
                engine.stream_sensors.pop_front();
              }
              while (!engine.stream_tbms.empty() &&
                     engine.stream_tbms.front().recorded_utc_ns < target_rec) {
                engine.stream_tbms.pop_front();
              }
              if (engine.stream_sensors.empty()) {
                seek_request_utc = target_rec;
              }
            }
          }
        }
        if (seek_request_utc.has_value()) {
          ctrl_sink.SendCommand(Json{{"cmd", "seek"}, {"utc_ns", *seek_request_utc}});
        }

        std::uint64_t df = 0ULL;
        std::string sync_err;
        ForwardDaqReplayControl(daq_rpc_cli.get(), req, df, sync_err);

        std::lock_guard<std::mutex> lk(engine.mu);
        if (daq_rpc_cli) engine.daq_frames_reported = df;
        if (!sync_err.empty()) engine.last_error = sync_err;
        rep = engine.ToStatusProtoLocked();
        return muon::backbone::ControlStatus::Ok();
      });

  host.start_all();

  if (!ready_file.empty()) {
    const Json rj = {
        {"listen_host", listen_host},
        {"port_pwr", srv_pwr->bound_port()},
        {"port_box", srv_box->bound_port()},
        {"port_mfc", srv_mfc->bound_port()},
        {"port_ext", srv_ext->bound_port()},
        {"port_usrio", srv_usrio->bound_port()},
        {"rpc_endpoint", ep.endpoint()},
    };
    const std::string tmp_path = ready_file + ".tmp";
    std::ofstream rfs(tmp_path);
    rfs << rj.dump(2) << "\n";
    rfs.close();
    std::filesystem::rename(tmp_path, ready_file);
  }

  LOG_INFO(logger,
           "muon_plant_replayd ready rpc={} pwr=:{} box=:{} mfc=:{} ext=:{} usrio=:{}",
           ep.endpoint(), srv_pwr->bound_port(), srv_box->bound_port(),
           srv_mfc->bound_port(), srv_ext->bound_port(), srv_usrio->bound_port());
  if (!quiet) {
    std::cout << "muon_plant_replayd rpc=" << ep.endpoint()
              << " pwr=" << srv_pwr->bound_port() << " box=" << srv_box->bound_port()
              << " mfc=" << srv_mfc->bound_port() << " ext=" << srv_ext->bound_port()
              << " usrio=" << srv_usrio->bound_port() << std::endl;
  }
  (void)muon::backbone::SdNotifyReady("listening");

  std::atomic<bool> stream_stop{false};
  std::thread stream_thread;
  int unix_listen_fd = -1;

  if (!stream_socket_path.empty()) {
    std::filesystem::remove(stream_socket_path);
    unix_listen_fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
    if (unix_listen_fd < 0) {
      std::cerr << "Failed to create UNIX stream socket: " << std::strerror(errno) << "\n";
      return 1;
    }
    struct sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    if (stream_socket_path.size() >= sizeof(addr.sun_path)) {
      std::cerr << "--stream-socket path too long: " << stream_socket_path << "\n";
      return 1;
    }
    std::strncpy(addr.sun_path, stream_socket_path.c_str(), sizeof(addr.sun_path) - 1U);
    if (::bind(unix_listen_fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) != 0 ||
        ::listen(unix_listen_fd, 4) != 0) {
      std::cerr << "Failed to bind/listen UNIX stream socket " << stream_socket_path << ": "
                << std::strerror(errno) << "\n";
      return 1;
    }
    stream_thread = std::thread([&]() {
      while (!stream_stop.load(std::memory_order_acquire)) {
        struct pollfd pfd{};
        pfd.fd = unix_listen_fd;
        pfd.events = POLLIN;
        if (::poll(&pfd, 1, 100) <= 0) continue;
        const int cli_fd = ::accept(unix_listen_fd, nullptr, nullptr);
        if (cli_fd < 0) continue;
        ctrl_sink.AttachFd(cli_fd);
        ReadStreamLoopFromFd(cli_fd, engine, stream_stop, engine.max_buffer_frames);
        ctrl_sink.AttachFd(-1);
        ::close(cli_fd);
      }
    });
  } else if (stream_stdin) {
    stream_thread = std::thread([&]() {
      ReadStreamLoopFromFd(STDIN_FILENO, engine, stream_stop, engine.max_buffer_frames);
    });
  }

  const auto tick_dur = std::chrono::milliseconds(std::max<std::uint32_t>(20U, tick_ms));
  while (g_stop_requested == 0) {
    (void)muon::backbone::SdNotifyWatchdog();
    std::optional<muon::hal::HistoricalStationFrame> emit_frame;
    bool seed_hv_hold = false;
    std::vector<muon::regime::TbmReplayRecord> tbm_batch;
    bool replay_mode_flag = false;
    std::uint64_t mapped_ref_utc_ns = 0ULL;
    std::optional<std::uint64_t> ack_rec_ns;

    {
      std::lock_guard<std::mutex> lk(engine.mu);
      const auto now_s = std::chrono::steady_clock::now();

      if (!engine.paused && !engine.stopped) {
        if (engine.offline_mode) {
          if (!engine.all_sensors.empty()) {
            if (!engine.anchor_valid) {
              engine.anchor_steady = now_s;
              engine.anchor_recorded_utc_ns =
                  engine.all_sensors[std::min(engine.offline_sensor_idx, engine.all_sensors.size() - 1U)]
                      .event_time_utc_ns;
              engine.anchor_valid = true;
            }
            if (engine.max_speed) {
              if (engine.offline_sensor_idx < engine.all_sensors.size()) {
                const auto& f = engine.all_sensors[engine.offline_sensor_idx++];
                emit_frame = f;
                engine.current_recorded_utc_ns = f.event_time_utc_ns;
              }
            } else {
              const double elapsed_s =
                  std::chrono::duration<double>(now_s - engine.anchor_steady).count();
              const std::uint64_t target_rec =
                  engine.anchor_recorded_utc_ns +
                  static_cast<std::uint64_t>(std::max(0.0, elapsed_s) * engine.speedup * 1e9);
              while (engine.offline_sensor_idx < engine.all_sensors.size() &&
                     engine.all_sensors[engine.offline_sensor_idx].event_time_utc_ns <= target_rec) {
                emit_frame = engine.all_sensors[engine.offline_sensor_idx++];
                engine.current_recorded_utc_ns = emit_frame->event_time_utc_ns;
              }
              if (engine.offline_sensor_idx == 0U && !engine.active_frame.has_value()) {
                emit_frame = engine.all_sensors.front();
                engine.offline_sensor_idx = 1U;
                engine.current_recorded_utc_ns = emit_frame->event_time_utc_ns;
              }
            }
            if (engine.offline_sensor_idx >= engine.all_sensors.size()) {
              if (engine.loop) {
                engine.offline_sensor_idx = 0U;
                engine.anchor_steady = now_s;
                engine.anchor_recorded_utc_ns = engine.all_sensors.front().event_time_utc_ns;
                engine.offline_tbm.SeekToRecordedUtcNs(engine.anchor_recorded_utc_ns);
              } else {
                engine.at_eof = true;
              }
            }
          }
        } else {
          // Live JSONL streaming mode
          if (!engine.stream_sensors.empty()) {
            if (!engine.anchor_valid) {
              engine.anchor_steady = now_s;
              engine.anchor_recorded_utc_ns = engine.stream_sensors.front().event_time_utc_ns;
              engine.anchor_valid = true;
              if (engine.recorded_origin_utc_ns == 0ULL) {
                engine.recorded_origin_utc_ns = engine.anchor_recorded_utc_ns;
              }
              engine.rebase_origin_utc_ns = NowUtcNs();
            }
            if (engine.max_speed) {
              emit_frame = std::move(engine.stream_sensors.front());
              engine.stream_sensors.pop_front();
              engine.current_recorded_utc_ns = emit_frame->event_time_utc_ns;
            } else {
              const double elapsed_s =
                  std::chrono::duration<double>(now_s - engine.anchor_steady).count();
              const std::uint64_t target_rec =
                  engine.anchor_recorded_utc_ns +
                  static_cast<std::uint64_t>(std::max(0.0, elapsed_s) * engine.speedup * 1e9);
              while (!engine.stream_sensors.empty() &&
                     engine.stream_sensors.front().event_time_utc_ns <= target_rec) {
                emit_frame = std::move(engine.stream_sensors.front());
                engine.stream_sensors.pop_front();
                engine.current_recorded_utc_ns = emit_frame->event_time_utc_ns;
              }
              if (!emit_frame.has_value() && !engine.active_frame.has_value() &&
                  !engine.stream_sensors.empty()) {
                emit_frame = std::move(engine.stream_sensors.front());
                engine.stream_sensors.pop_front();
                engine.current_recorded_utc_ns = emit_frame->event_time_utc_ns;
              }
            }
          } else if (engine.stream_eof) {
            engine.at_eof = true;
          }
        }
      }

      if (emit_frame.has_value()) {
        engine.active_frame = emit_frame;
        ++engine.sensor_frames_emitted;
        ++engine.frames_since_ack;
        if (!engine.seeded_first_hv_holding) {
          seed_hv_hold = true;
          engine.seeded_first_hv_holding = true;
        }
        if (engine.frames_since_ack >= 128U) {
          ack_rec_ns = emit_frame->event_time_utc_ns;
          engine.last_ack_recorded_utc_ns = *ack_rec_ns;
          engine.frames_since_ack = 0U;
        }
        // Inline CSV TBM change detection
        if (emit_frame->tbm_shield_state.has_value() || emit_frame->tbm_ring_no.has_value() ||
            emit_frame->tbm_chainage_m.has_value()) {
          const std::string sig =
              emit_frame->tbm_shield_state.value_or("") + "|" +
              (emit_frame->tbm_ring_no.has_value() ? std::to_string(*emit_frame->tbm_ring_no) : "") +
              "|" +
              (emit_frame->tbm_chainage_m.has_value() ? std::to_string(*emit_frame->tbm_chainage_m)
                                                      : "");
          if (sig != engine.last_csv_tbm_sig) {
            engine.last_csv_tbm_sig = sig;
            Json pj = Json::object();
            if (emit_frame->tbm_shield_state.has_value()) {
              pj["SHIELD_STATE"] = *emit_frame->tbm_shield_state;
            }
            if (emit_frame->tbm_ring_no.has_value()) {
              pj["ring_no"] = *emit_frame->tbm_ring_no;
            }
            if (emit_frame->tbm_chainage_m.has_value()) {
              pj["chainage_m"] = *emit_frame->tbm_chainage_m;
            }
            muon::regime::TbmReplayRecord trec{};
            trec.recorded_utc_ns = engine.MapUtcLocked(emit_frame->event_time_utc_ns);
            trec.source_id = "sensor_tbm";
            trec.payload_json = pj.dump(-1, ' ', false, Json::error_handler_t::replace);
            tbm_batch.push_back(std::move(trec));
          }
        }
      }

      const std::uint64_t rec_now = engine.current_recorded_utc_ns;
      replay_mode_flag = (engine.clock_mode == muon::hal::ReplayClockMode::kRecorded);
      mapped_ref_utc_ns = engine.MapUtcLocked(rec_now);

      if (!engine.paused && !engine.stopped && rec_now != 0ULL) {
        while (!engine.stream_tbms.empty() &&
               engine.stream_tbms.front().recorded_utc_ns <= rec_now) {
          auto rec = std::move(engine.stream_tbms.front());
          engine.stream_tbms.pop_front();
          rec.recorded_utc_ns = engine.MapUtcLocked(rec.recorded_utc_ns);
          tbm_batch.push_back(std::move(rec));
        }
        if (engine.offline_mode && !engine.offline_tbm.empty()) {
          const auto extra = engine.offline_tbm.CollectUpTo(
              rec_now, !replay_mode_flag, engine.recorded_origin_utc_ns,
              engine.rebase_origin_utc_ns);
          for (const auto& s : extra) {
            muon::regime::TbmReplayRecord tr;
            tr.recorded_utc_ns = s.event_time_utc_ns;
            tr.source_id = s.source_id;
            tr.payload_json = s.payload_json;
            tbm_batch.push_back(std::move(tr));
          }
        }
      }
    }

    if (emit_frame.has_value()) {
      ApplyFrameToBuses(*emit_frame, buses, flow_out_gas_factor, velocity_scale, seed_hv_hold);
    }
    if (ack_rec_ns.has_value()) {
      ctrl_sink.SendCommand(Json{{"cmd", "ack"}, {"recorded_utc_ns", *ack_rec_ns}});
    }
    if (!tbm_batch.empty() && regime_rpc_cli) {
      std::string err;
      std::uint64_t inc = 0ULL;
      ForwardTbmBatchToRegime(regime_rpc_cli.get(), replay_mode_flag, mapped_ref_utc_ns,
                              tbm_batch, inc, err);
      std::lock_guard<std::mutex> lk(engine.mu);
      engine.tbm_events_emitted += inc;
      if (!err.empty()) engine.last_error = err;
    }

    if (exit_on_eof) {
      std::lock_guard<std::mutex> lk(engine.mu);
      if (engine.at_eof && engine.stream_sensors.empty() && engine.stream_tbms.empty()) {
        break;
      }
    }

    std::this_thread::sleep_for(tick_dur);
  }

  // Final DAQ replay status snapshot before writing drain/completeness summary.
  if (daq_rpc_cli) {
    muon::v1::GetStatusRequest greq;
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(500);
    const auto dr = daq_rpc_cli->call<muon::v1::GetStatusRequest, muon::v1::ReplayStatus>(
        "replay", "GetReplayStatus", greq, ropts);
    if (dr.status.ok) {
      std::lock_guard<std::mutex> lk(engine.mu);
      engine.daq_frames_reported = dr.reply.frames_published();
    }
  }
  {
    Json summary;
    {
      std::lock_guard<std::mutex> lk(engine.mu);
      const auto proto = engine.ToStatusProtoLocked();
      summary = {
          {"state", proto.state()},
          {"clock_policy", proto.clock_policy()},
          {"speedup", proto.speedup()},
          {"loop", proto.loop()},
          {"stream_eof", engine.stream_eof},
          {"at_eof", engine.at_eof},
          {"progress_ratio", proto.progress_ratio()},
          {"start_utc_ns", proto.start_utc_ns()},
          {"end_utc_ns", proto.end_utc_ns()},
          {"virtual_utc_ns", proto.virtual_utc_ns()},
          {"sensor_records_received", engine.sensor_records_received},
          {"sensor_frames_emitted", engine.sensor_frames_emitted},
          {"tbm_records_received", engine.tbm_records_received},
          {"tbm_events_emitted", engine.tbm_events_emitted},
          {"daq_frames_reported", engine.daq_frames_reported},
          {"last_error", engine.last_error},
      };
    }
    LOG_INFO(logger, "PLANT_REPLAYD_SUMMARY {}", summary.dump());
    if (!summary_file.empty()) {
      const std::string tmp_path = summary_file + ".tmp";
      std::ofstream sfs(tmp_path);
      sfs << summary.dump(2) << "\n";
      sfs.close();
      std::filesystem::rename(tmp_path, summary_file);
    }
  }

  (void)muon::backbone::SdNotifyStopping("stopping");
  stream_stop.store(true, std::memory_order_release);
  if (unix_listen_fd >= 0) {
    ::close(unix_listen_fd);
  }
  if (!stream_socket_path.empty()) {
    std::error_code ec;
    std::filesystem::remove(stream_socket_path, ec);
  }
  if (stream_thread.joinable()) {
    stream_thread.join();
  }
  host.stop_all();
  bb_ctx.shutdown();
  srv_usrio->Stop();
  srv_ext->Stop();
  srv_mfc->Stop();
  srv_box->Stop();
  srv_pwr->Stop();
  return 0;
}
