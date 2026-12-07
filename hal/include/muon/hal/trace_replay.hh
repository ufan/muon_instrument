#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace muon::hal {

struct Axis3d {
  double x{0.0};
  double y{0.0};
  double z{0.0};
};

struct VibrationSnapshot {
  Axis3d accel_g{};
  Axis3d vel_mm_s{};
  Axis3d disp_um{};
  Axis3d dom_freq_hz{};
  double temp_c{25.0};
};

struct HistoricalStationFrame {
  std::uint64_t event_time_utc_ns{0};

  bool has_lv{false};
  std::array<double, 4> hv_v{0.0, 0.0, 0.0, 0.0};
  std::array<double, 4> hv_i_na{0.0, 0.0, 0.0, 0.0};

  double flow_in_sccm{0.0};
  double flow_set_sccm{0.0};
  double flow_out_sccm{0.0};
  double flow_sum_sccm{0.0};
  double box_pressure_kpa{0.0};
  bool mfc_open{false};
  bool outlet_valve_open{false};

  double env_internal_temp_c{25.0};
  double env_internal_rh{45.0};
  double env_external_temp_c{25.0};
  double env_external_rh{60.0};

  VibrationSnapshot vib_internal{};
  VibrationSnapshot vib_external{};

  double pose_roll_deg{0.0};
  double pose_pitch_deg{0.0};
  double pose_yaw_deg{0.0};
  double pose_temp_c{25.0};

  std::optional<std::string> tbm_shield_state;  // e.g. "停止", "拼装", "掘进"
  std::optional<int> tbm_ring_no;
  std::optional<double> tbm_chainage_m;

  std::optional<bool> hvac_running;
  std::optional<double> hvac_inside_temp_c;
  std::optional<double> hvac_outside_temp_c;
  std::optional<double> hvac_set_temp_c;
  std::optional<std::uint32_t> hvac_fault_code;
};

// Parses "YYYY-MM-DD HH:MM:SS[.fff]" in Beijing Time (UTC+8) and subtracts 8h -> UTC ns.
[[nodiscard]] std::optional<std::uint64_t> ParseUtcNsFromBjtDatetime(std::string_view bjt_str);

// Parses ISO-8601 UTC/offset datetime ("YYYY-MM-DDTHH:MM:SS[.fff][Z|+HH:MM|-HH:MM]") -> UTC ns.
[[nodiscard]] std::optional<std::uint64_t> ParseUtcNsFromIso8601(std::string_view iso_str);

// Formats UTC nanoseconds as ISO-8601 string ("YYYY-MM-DDTHH:MM:SSZ").
[[nodiscard]] std::string FormatUtcNsAsIso8601(std::uint64_t utc_ns);

struct TraceLoadOptions {
  // WitMotion WTVB01-485 register 0x3A..0x3C counts are in 0.01 mm/s; legacy Node-RED / MySQL
  // stored raw counts without scaling (P1-5). Override to 1.0 if CSV values are already in mm/s.
  double velocity_scale{0.01};
  // Inclinometer axis mapping [roll_src, pitch_src, yaw_src] from raw [angle_x, angle_y, angle_z].
  std::array<int, 3> pose_axis_map{0, 1, 2};
  std::array<double, 3> pose_axis_sign{1.0, 1.0, 1.0};
};

// Loads exported MySQL shentie 55-column CSVs (or Node-RED station CSVs) sorted by event_time_utc_ns.
[[nodiscard]] bool LoadShentieCsvTrace(const std::string& csv_path,
                                       std::vector<HistoricalStationFrame>& out,
                                       std::string& err,
                                       const TraceLoadOptions& options = {});

// Station-wide replay clock policy (P1-1):
//   kRecorded: emit historical event_time_utc_ns recorded in the CSV trace.
//   kRebased:  rebase event_time_utc_ns monotonically onto rebase_origin_utc_ns + (t - t0).
enum class ReplayClockMode {
  kRecorded,
  kRebased,
};

class TraceReplayCursor {
 public:
  TraceReplayCursor() = default;
  explicit TraceReplayCursor(std::vector<HistoricalStationFrame> frames,
                             double speedup_factor = 1.0,
                             ReplayClockMode clock_mode = ReplayClockMode::kRecorded,
                             std::uint64_t rebase_origin_utc_ns = 0U);

  void SetFrames(std::vector<HistoricalStationFrame> frames);
  void SetSpeedupFactor(double speedup_factor);
  void SetClockMode(ReplayClockMode clock_mode, std::uint64_t rebase_origin_utc_ns = 0U);
  [[nodiscard]] double speedup_factor() const noexcept;
  [[nodiscard]] ReplayClockMode clock_mode() const noexcept;
  [[nodiscard]] std::uint64_t rebase_origin_utc_ns() const noexcept;

  [[nodiscard]] std::size_t size() const noexcept;
  [[nodiscard]] bool empty() const noexcept;
  [[nodiscard]] std::size_t current_index() const noexcept;
  [[nodiscard]] std::uint64_t cursor_utc_ns() const noexcept;

  // Synchronized multi-domain replay controls (P1-1 / Issue #2).
  void Pause();
  void Resume();
  bool SeekToUtcNs(std::uint64_t target_utc_ns);
  bool SeekToProgress(double progress_ratio);
  void SetSpeedup(double speedup_factor);
  void SetMaxSpeed(bool max_speed);
  void SetLoop(bool loop);

  [[nodiscard]] bool is_paused() const noexcept;
  [[nodiscard]] bool is_at_eof() const noexcept;
  [[nodiscard]] bool is_max_speed() const noexcept;
  [[nodiscard]] bool is_loop() const noexcept;
  [[nodiscard]] std::uint64_t virtual_utc_ns() const noexcept;
  [[nodiscard]] std::uint64_t recorded_cursor_utc_ns() const noexcept;
  [[nodiscard]] std::uint64_t start_utc_ns() const noexcept;
  [[nodiscard]] std::uint64_t end_utc_ns() const noexcept;
  [[nodiscard]] std::uint64_t recorded_start_utc_ns() const noexcept;
  [[nodiscard]] std::uint64_t recorded_end_utc_ns() const noexcept;
  [[nodiscard]] double progress_ratio() const noexcept;
  [[nodiscard]] std::uint64_t frames_emitted() const noexcept;

  bool StepToIndex(std::size_t index);
  bool StepByNs(std::uint64_t dt_ns);

  // Anchors CLOCK_MONOTONIC steady_clock to the current cursor position for scaled playback.
  void StartMonotonicPlayback(double speedup_factor);
  bool AdvanceFromMonotonic();

  [[nodiscard]] std::optional<HistoricalStationFrame> CurrentFrame() const;

 private:
  [[nodiscard]] std::uint64_t EffectiveRebaseOriginLocked() const noexcept;
  [[nodiscard]] std::uint64_t MapTimestampLocked(std::uint64_t recorded_utc_ns) const noexcept;
  [[nodiscard]] std::size_t IndexForRecordedUtcLocked(std::uint64_t recorded_utc_ns) const noexcept;
  void SeekRecordedUtcLocked(std::uint64_t recorded_utc_ns);

  mutable std::mutex mu_;
  std::vector<HistoricalStationFrame> frames_;
  std::size_t current_index_{0};
  std::uint64_t cursor_utc_ns_{0};
  double speedup_factor_{1.0};
  ReplayClockMode clock_mode_{ReplayClockMode::kRecorded};
  std::uint64_t rebase_origin_utc_ns_{0};
  bool monotonic_active_{false};
  bool paused_{false};
  bool max_speed_{false};
  bool loop_{false};
  bool at_eof_{false};
  bool initial_frame_emitted_{false};
  std::uint64_t frames_emitted_{0};
  std::chrono::steady_clock::time_point anchor_mono_{};
  std::uint64_t anchor_utc_ns_{0};
};

}  // namespace muon::hal
