#pragma once

#include "muon/domains/domain_common.hh"
#include "muon/hal/trace_replay.hh"

#include <array>
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace muon::domains {

// ============================================================================
// 1. LV Controller (10 named 12V rails; protected_on = true on ipc & comms)
// ============================================================================

struct LvRailState {
  std::string rail_id;
  std::string label;
  bool protected_on{false};
  bool enabled{false};
  double nominal_voltage_v{12.0};
  double nominal_current_a{0.5};
  double voltage_v{0.0};
  double current_a{0.0};
};

struct LvPlantInputs {
  std::uint64_t observed_utc_ns{0};
  bool has_measurements{false};
  std::array<bool, 10> enabled{};
  std::array<double, 10> voltage_v{};
  std::array<double, 10> current_a{};
};

struct LvPlantOutputs {
  std::array<bool, 10> coil_enable{};
};

class LvController {
 public:
  static constexpr std::size_t kRailCount = 10U;

  explicit LvController(std::string instance_id = "lv",
                        std::string target_id = "shentie-device-3");

  void AdoptHardwareState(const LvPlantInputs& plant_in);

  bool SetRail(std::string_view rail_id,
               bool enabled,
               std::string& error_code,
               std::string& error_msg);

  void SafeStandby();
  void Abort();

  LvPlantOutputs Step(double dt_s, const LvPlantInputs* plant_in = nullptr);
  [[nodiscard]] LvPlantOutputs CurrentPlantOutputs() const noexcept;

  [[nodiscard]] const std::vector<LvRailState>& rails() const noexcept { return rails_; }
  [[nodiscard]] const LvRailState* FindRail(std::string_view rail_id) const noexcept;
  [[nodiscard]] DomainHealth health() const noexcept { return health_; }
  [[nodiscard]] const std::vector<AlarmRecord>& alarms() const noexcept { return alarms_; }
  [[nodiscard]] std::uint64_t observed_utc_ns() const noexcept { return observed_at_.utc_ns; }
  [[nodiscard]] const HostTimestamp& observed_at() const noexcept { return observed_at_; }
  [[nodiscard]] const ServiceIdentity& identity() const noexcept { return identity_; }
  [[nodiscard]] std::string state_summary() const;
  [[nodiscard]] std::string ToContractJsonString() const;

 private:
  ServiceIdentity identity_;
  std::vector<LvRailState> rails_;
  HostTimestamp observed_at_;
  DomainHealth health_{DomainHealth::kOk};
  std::vector<AlarmRecord> alarms_;
};

// ============================================================================
// 2. HV Controller (4 channels: mesh_top, mesh_mid, mesh_bot, drift)
// ============================================================================

struct HvChannelState {
  std::string channel_id;
  std::string role;   // "mesh" | "drift"
  std::string state;  // "off" | "ramping_up" | "on" | "ramping_down" | "tripped"
  double setpoint_v{0.0};
  double voltage_v{0.0};
  double current_na{0.0};
  double ramp_up_v_per_s{20.0};
  double ramp_down_v_per_s{50.0};
  double current_limit_na{1000.0};
  bool current_limit_enabled{true};
  bool tripped{false};
};

struct HvChannelConfigUpdate {
  std::optional<double> setpoint_v;
  std::optional<double> ramp_up_v_per_s;
  std::optional<double> ramp_down_v_per_s;
  std::optional<double> current_limit_na;
  std::optional<bool> current_limit_enabled;
};

struct HvPlantInputs {
  std::uint64_t observed_utc_ns{0};
  bool use_measured_voltage{false};
  bool use_measured_current{false};
  std::array<double, 4> voltage_v{0.0, 0.0, 0.0, 0.0};
  std::array<double, 4> current_na{0.0, 0.0, 0.0, 0.0};
  std::array<bool, 4> hw_tripped{false, false, false, false};
  // Local box environment feed for autonomous domain-level condensation/overtemp cutoff (P0-4).
  bool has_local_env{false};
  double local_temp_c{25.0};
  double local_humidity_rh{45.0};
};

struct HvPlantOutputs {
  std::array<bool, 4> power_enable{false, false, false, false};
  std::array<double, 4> setpoint_v{0.0, 0.0, 0.0, 0.0};
  std::array<double, 4> ramp_up_v_per_s{20.0, 20.0, 20.0, 20.0};
  std::array<double, 4> ramp_down_v_per_s{50.0, 50.0, 50.0, 50.0};
  std::array<double, 4> current_limit_na{1000.0, 1000.0, 1000.0, 1000.0};
  std::array<bool, 4> current_limit_enabled{true, true, true, true};
  bool emergency_zero_cut{false};
};

class HvController {
 public:
  static constexpr std::size_t kChannelCount = 4U;

  explicit HvController(std::string instance_id = "hv",
                        std::string target_id = "shentie-device-3");

  bool SetChannel(std::string_view channel_id,
                  const HvChannelConfigUpdate& update,
                  std::string& error_code,
                  std::string& error_msg);

  bool ClearTrip(std::string_view channel_id_or_all,
                 std::string& error_code,
                 std::string& error_msg);

  // Sets setpoint_v = 0 and transitions active channels to "ramping_down" at ramp_down_v_per_s.
  void SafeStandby();

  // Immediately cuts output to 0 V ("off") on non-tripped channels.
  void Abort();

  void SetLocalEnvLimits(double overtemp_c,
                         double extreme_overtemp_c,
                         double max_rh,
                         double min_dewpoint_margin_c) noexcept;

  // Bumpless startup adoption from live hardware holding registers.
  void AdoptHardwareConfig(const HvPlantOutputs& hw_cfg);

  HvPlantOutputs Step(double dt_s, const HvPlantInputs* plant_in = nullptr);
  [[nodiscard]] HvPlantOutputs CurrentPlantOutputs() const noexcept;

  [[nodiscard]] const std::vector<HvChannelState>& channels() const noexcept { return channels_; }
  [[nodiscard]] const HvChannelState* FindChannel(std::string_view channel_id) const noexcept;
  [[nodiscard]] bool local_env_interlocked() const noexcept { return local_env_interlocked_; }
  [[nodiscard]] const std::string& local_env_interlock_reason() const noexcept {
    return local_env_interlock_reason_;
  }
  [[nodiscard]] bool emergency_cut_latched() const noexcept { return emergency_cut_latched_; }
  [[nodiscard]] DomainHealth health() const noexcept { return health_; }
  [[nodiscard]] const std::vector<AlarmRecord>& alarms() const noexcept { return alarms_; }
  [[nodiscard]] std::uint64_t observed_utc_ns() const noexcept { return observed_at_.utc_ns; }
  [[nodiscard]] const HostTimestamp& observed_at() const noexcept { return observed_at_; }
  [[nodiscard]] const ServiceIdentity& identity() const noexcept { return identity_; }
  [[nodiscard]] std::string state_summary() const;
  [[nodiscard]] std::string ToContractJsonString() const;

 private:
  void RecomputeHealthAndState(std::size_t idx);

  ServiceIdentity identity_;
  std::vector<HvChannelState> channels_;
  HostTimestamp observed_at_;
  DomainHealth health_{DomainHealth::kOk};
  std::vector<AlarmRecord> alarms_;
  bool emergency_cut_latched_{false};

  double local_overtemp_c_{55.0};
  double local_extreme_overtemp_c_{65.0};
  double local_max_rh_{85.0};
  double local_min_dewpoint_margin_c_{2.0};
  bool local_env_interlocked_{false};
  bool local_env_fault_active_{false};
  std::string local_env_interlock_reason_{};
  std::array<double, kChannelCount> prev_measured_v_{};
  std::array<std::uint32_t, kChannelCount> stable_v_ticks_{};
};

// ============================================================================
// 3. Gas Controller (MFC + USR-IO unified, 3.0s valve lead/lag, 3-tier relief)
// ============================================================================

struct GasPlantInputs {
  std::uint64_t observed_utc_ns{0};
  bool has_measurements{false};
  double flow_in_sccm{0.0};
  double flow_out_sccm{0.0};
  double flow_sum_sccm{-1.0};  // < 0 means controller integrates simulated flow_sum_sccm
  double box_pressure_kpa{0.0};
  bool pressure_sensor_fault{false};
  bool has_actuator_feedback{false};
  bool hw_mfc_open{false};
  bool hw_outlet_valve_open{false};
  double hw_flow_set_sccm{0.0};
};

struct GasPlantOutputs {
  bool mfc_open{false};
  bool outlet_valve_open{false};
  double flow_set_sccm{30.0};
};

class GasController {
 public:
  static constexpr double kValveLeadLagSeconds = 3.0;

  explicit GasController(std::string instance_id = "gas",
                         std::string target_id = "shentie-device-3");

  bool SetMode(std::string_view mode,
               std::optional<double> cycle_on_minutes,
               std::optional<double> cycle_off_minutes,
               std::string& error_code,
               std::string& error_msg);

  bool SetFlow(double flow_set_sccm, std::string& error_code, std::string& error_msg);

  void SafeStandby();
  void Abort();
  void AdoptHardwareState(const GasPlantInputs& plant_in);

  GasPlantOutputs Step(double dt_s, const GasPlantInputs* plant_in = nullptr);
  [[nodiscard]] GasPlantOutputs CurrentPlantOutputs() const noexcept;

  [[nodiscard]] const std::string& mode() const noexcept { return mode_; }
  [[nodiscard]] double flow_in_sccm() const noexcept { return flow_in_sccm_; }
  [[nodiscard]] double flow_set_sccm() const noexcept { return flow_set_sccm_; }
  [[nodiscard]] double flow_out_sccm() const noexcept { return flow_out_sccm_; }
  [[nodiscard]] double flow_leak_diff_sccm() const noexcept { return flow_leak_diff_sccm_; }
  [[nodiscard]] double flow_sum_sccm() const noexcept { return flow_sum_sccm_; }
  [[nodiscard]] double box_pressure_kpa() const noexcept { return box_pressure_kpa_; }
  [[nodiscard]] bool mfc_open() const noexcept { return mfc_open_; }
  [[nodiscard]] bool outlet_valve_open() const noexcept { return outlet_valve_open_; }
  [[nodiscard]] double cycle_on_minutes() const noexcept { return cycle_on_minutes_; }
  [[nodiscard]] double cycle_off_minutes() const noexcept { return cycle_off_minutes_; }
  [[nodiscard]] double cycle_remaining_s() const noexcept { return cycle_remaining_s_; }
  [[nodiscard]] const std::string& pressure_protection_state() const noexcept {
    return pressure_protection_state_;
  }
  [[nodiscard]] bool pressure_sensor_fault() const noexcept { return pressure_sensor_fault_; }
  [[nodiscard]] DomainHealth health() const noexcept { return health_; }
  [[nodiscard]] const std::vector<AlarmRecord>& alarms() const noexcept { return alarms_; }
  [[nodiscard]] std::uint64_t observed_utc_ns() const noexcept { return observed_at_.utc_ns; }
  [[nodiscard]] const HostTimestamp& observed_at() const noexcept { return observed_at_; }
  [[nodiscard]] const ServiceIdentity& identity() const noexcept { return identity_; }
  [[nodiscard]] std::string state_summary() const { return mode_; }
  [[nodiscard]] std::string ToContractJsonString() const;

 private:
  void ApplyFlowDemandEdge(bool want_flow);
  void EvaluatePressureProtection();

  ServiceIdentity identity_;
  std::string mode_{"closed"};
  double flow_in_sccm_{0.0};
  double flow_set_sccm_{30.0};
  double flow_out_sccm_{0.0};
  double flow_leak_diff_sccm_{0.0};
  double flow_sum_sccm_{0.0};
  double box_pressure_kpa_{0.1};

  bool desired_flow_on_{false};
  bool cmd_mfc_open_{false};
  bool cmd_outlet_valve_open_{false};
  bool mfc_open_{false};
  bool outlet_valve_open_{false};
  double open_lead_remaining_s_{0.0};
  double close_lag_remaining_s_{0.0};

  bool auto_phase_on_{true};
  double cycle_on_minutes_{30.0};
  double cycle_off_minutes_{30.0};
  double cycle_remaining_s_{0.0};

  std::string pressure_protection_state_{"normal"};
  bool pressure_sensor_fault_{false};
  HostTimestamp observed_at_;
  DomainHealth health_{DomainHealth::kOk};
  std::vector<AlarmRecord> alarms_;
};

// ============================================================================
// 4. Env Controller ("internal" | "external", Magnus dewpoint + alarms)
// ============================================================================

struct EnvPlantInputs {
  std::uint64_t observed_utc_ns{0};
  double temperature_c{25.0};
  double humidity_rh{45.0};
  std::optional<double> pressure_kpa;
  std::optional<bool> hvac_running;
  std::optional<double> hvac_set_temp_c;
  std::optional<std::uint32_t> hvac_fault_code;
};

class EnvController {
 public:
  explicit EnvController(std::string zone = "internal",
                         std::string instance_id = "",
                         std::string target_id = "shentie-device-3");

  static double ComputeMagnusDewpointC(double temperature_c, double humidity_rh) noexcept;

  void Step(double dt_s, const EnvPlantInputs* plant_in = nullptr);

  [[nodiscard]] const std::string& zone() const noexcept { return zone_; }
  [[nodiscard]] double temperature_c() const noexcept { return temperature_c_; }
  [[nodiscard]] double humidity_rh() const noexcept { return humidity_rh_; }
  [[nodiscard]] double dewpoint_c() const noexcept { return dewpoint_c_; }
  [[nodiscard]] std::optional<double> pressure_kpa() const noexcept { return pressure_kpa_; }
  [[nodiscard]] std::optional<bool> hvac_running() const noexcept { return hvac_running_; }
  [[nodiscard]] std::optional<double> hvac_set_temp_c() const noexcept { return hvac_set_temp_c_; }
  [[nodiscard]] std::optional<std::uint32_t> hvac_fault_code() const noexcept {
    return hvac_fault_code_;
  }
  [[nodiscard]] DomainHealth health() const noexcept { return health_; }
  [[nodiscard]] const std::vector<AlarmRecord>& alarms() const noexcept { return alarms_; }
  [[nodiscard]] std::uint64_t observed_utc_ns() const noexcept { return observed_at_.utc_ns; }
  [[nodiscard]] const HostTimestamp& observed_at() const noexcept { return observed_at_; }
  [[nodiscard]] const ServiceIdentity& identity() const noexcept { return identity_; }
  [[nodiscard]] std::string state_summary() const { return ToString(health_); }
  [[nodiscard]] std::string ToContractJsonString() const;

 private:
  ServiceIdentity identity_;
  std::string zone_;
  double temperature_c_{25.0};
  double humidity_rh_{45.0};
  double dewpoint_c_{12.2};
  std::optional<double> pressure_kpa_;
  std::optional<bool> hvac_running_;
  std::optional<double> hvac_set_temp_c_;
  std::optional<std::uint32_t> hvac_fault_code_;
  HostTimestamp observed_at_;
  DomainHealth health_{DomainHealth::kOk};
  std::vector<AlarmRecord> alarms_;
};

// ============================================================================
// 5. Vibration Controller ("internal" | "external", shock latching)
// ============================================================================

struct VibrationPlantInputs {
  std::uint64_t observed_utc_ns{0};
  hal::Axis3d accel_g{};
  hal::Axis3d vel_mm_s{};
  hal::Axis3d disp_um{};
  hal::Axis3d dom_freq_hz{};
  double sensor_temp_c{25.0};
  std::map<std::string, double> band_powers;
};

class VibrationController {
 public:
  explicit VibrationController(std::string zone = "internal",
                               std::string instance_id = "",
                               std::string target_id = "shentie-device-3",
                               double shock_threshold_g = 1.5,
                               double shock_vel_mm_s = 15.0);

  void SetThresholds(double shock_threshold_g, double shock_vel_mm_s) noexcept;
  void SetDcTauSeconds(double dc_tau_s) noexcept;
  void AckShock();

  void Step(double dt_s, const VibrationPlantInputs* plant_in = nullptr);

  [[nodiscard]] const std::string& zone() const noexcept { return zone_; }
  [[nodiscard]] const hal::Axis3d& accel_g() const noexcept { return accel_g_; }
  [[nodiscard]] const hal::Axis3d& dynamic_accel_g() const noexcept { return dynamic_accel_g_; }
  [[nodiscard]] const hal::Axis3d& gravity_dc_g() const noexcept { return gravity_dc_g_; }
  [[nodiscard]] const hal::Axis3d& vel_mm_s() const noexcept { return vel_mm_s_; }
  [[nodiscard]] const hal::Axis3d& disp_um() const noexcept { return disp_um_; }
  [[nodiscard]] const hal::Axis3d& dom_freq_hz() const noexcept { return dom_freq_hz_; }
  [[nodiscard]] double dynamic_rms_g() const noexcept { return dynamic_rms_g_; }
  [[nodiscard]] double peak_g() const noexcept { return peak_g_; }
  [[nodiscard]] double vel_norm_mm_s() const noexcept { return vel_norm_mm_s_; }
  [[nodiscard]] double sensor_temp_c() const noexcept { return sensor_temp_c_; }
  [[nodiscard]] bool shock_detected() const noexcept { return shock_detected_; }
  [[nodiscard]] DomainHealth health() const noexcept { return health_; }
  [[nodiscard]] const std::vector<AlarmRecord>& alarms() const noexcept { return alarms_; }
  [[nodiscard]] std::uint64_t observed_utc_ns() const noexcept { return observed_at_.utc_ns; }
  [[nodiscard]] const HostTimestamp& observed_at() const noexcept { return observed_at_; }
  [[nodiscard]] const ServiceIdentity& identity() const noexcept { return identity_; }
  [[nodiscard]] std::string state_summary() const {
    return shock_detected_ ? "shock_latched" : "monitoring";
  }
  [[nodiscard]] std::string ToContractJsonString() const;

 private:
  ServiceIdentity identity_;
  std::string zone_;
  double shock_threshold_g_{1.5};
  double shock_vel_mm_s_{15.0};

  hal::Axis3d accel_g_{};
  hal::Axis3d gravity_dc_g_{};
  hal::Axis3d dynamic_accel_g_{};
  bool has_dc_baseline_{false};
  double dc_tau_s_{30.0};
  hal::Axis3d vel_mm_s_{};
  hal::Axis3d disp_um_{};
  hal::Axis3d dom_freq_hz_{};
  double dynamic_rms_g_{0.0};
  double peak_g_{0.0};
  double vel_norm_mm_s_{0.0};
  double sensor_temp_c_{25.0};
  bool shock_detected_{false};
  std::map<std::string, double> band_powers_;

  HostTimestamp observed_at_;
  DomainHealth health_{DomainHealth::kOk};
  std::vector<AlarmRecord> alarms_;
};

// ============================================================================
// 6. Pose Controller (3-axis DetectorAttitude, guarded Tare, StationExtrinsics)
// ============================================================================

struct Wgs84Coord {
  double lat_deg{0.0};
  double lon_deg{0.0};
  double height_m{0.0};
};

struct SitePose6Dof {
  double x_m{0.0};
  double y_m{0.0};
  double z_m{0.0};
  double roll_deg{0.0};
  double pitch_deg{0.0};
  double yaw_deg{0.0};
};

struct StationExtrinsicsData {
  std::string site_origin_id{"shentie-line-1"};
  int geometry_epoch_id{1};
  int revision{1};
  std::string position_source{"gnss_rtk"};
  std::optional<int> ring_no;
  std::optional<double> chainage_m;
  std::optional<Wgs84Coord> wgs84;
  SitePose6Dof site_pose_6dof{};
  std::array<double, 36> cov_6x6{};
  std::uint64_t valid_from_utc_ns{0};
  std::optional<std::uint64_t> valid_to_utc_ns;
};

struct PosePlantInputs {
  std::uint64_t observed_utc_ns{0};
  double raw_roll_deg{0.0};
  double raw_pitch_deg{0.0};
  double raw_yaw_deg{0.0};
  double sensor_temp_c{25.0};
};

struct PosePlantOutputs {
  bool trigger_hw_tare{false};
};

class PoseController {
 public:
  explicit PoseController(std::string instance_id = "pose",
                          std::string target_id = "shentie-device-3",
                          double tilt_warn_deg = 0.5);

  void SetTiltWarnDeg(double tilt_warn_deg) noexcept { tilt_warn_deg_ = tilt_warn_deg; }
  void SetReferenceAngles(double ref_roll_deg, double ref_pitch_deg) noexcept;
  void SetRefLatchWindow(std::size_t samples) noexcept {
    ref_latch_window_ = (samples > 0U) ? samples : 1U;
  }
  void RefreshBypassState(bool maintenance_bypass_active) noexcept;
  [[nodiscard]] PosePlantOutputs ConsumePendingOutputs() noexcept;

  // Guarded Tare: REJECTS with error_code = "MAINTENANCE_BYPASS_REQUIRED" unless
  // maintenance_bypass_active is true!
  bool Tare(bool maintenance_bypass_active,
            std::string& error_code,
            std::string& error_msg);

  bool ConfigureTare(bool maintenance_bypass_active,
                     bool clear_tare,
                     std::optional<double> ref_roll_deg,
                     std::optional<double> ref_pitch_deg,
                     std::optional<double> ref_yaw_deg,
                     std::string& error_code,
                     std::string& error_msg);

  void SetOutdoorExtrinsics(StationExtrinsicsData extrinsics);
  void ClearOutdoorExtrinsics();

  PosePlantOutputs Step(double dt_s,
                        const PosePlantInputs* plant_in = nullptr,
                        bool maintenance_bypass_active = false);

  [[nodiscard]] double roll_deg() const noexcept { return roll_deg_; }
  [[nodiscard]] double pitch_deg() const noexcept { return pitch_deg_; }
  [[nodiscard]] double yaw_deg() const noexcept { return yaw_deg_; }
  [[nodiscard]] double ref_roll_deg() const noexcept { return ref_roll_deg_; }
  [[nodiscard]] double ref_pitch_deg() const noexcept { return ref_pitch_deg_; }
  [[nodiscard]] bool reference_latched() const noexcept { return has_reference_; }
  [[nodiscard]] double sensor_temp_c() const noexcept { return sensor_temp_c_; }
  [[nodiscard]] bool tare_locked() const noexcept { return tare_locked_; }
  [[nodiscard]] bool tilt_shifted() const noexcept { return tilt_shifted_; }
  [[nodiscard]] const std::array<double, 9>& cov_3x3_deg2() const noexcept { return cov_3x3_deg2_; }
  [[nodiscard]] const std::optional<StationExtrinsicsData>& outdoor_extrinsics() const noexcept {
    return outdoor_extrinsics_;
  }
  [[nodiscard]] DomainHealth health() const noexcept { return health_; }
  [[nodiscard]] const std::vector<AlarmRecord>& alarms() const noexcept { return alarms_; }
  [[nodiscard]] std::uint64_t observed_utc_ns() const noexcept { return observed_at_.utc_ns; }
  [[nodiscard]] const HostTimestamp& observed_at() const noexcept { return observed_at_; }
  [[nodiscard]] const ServiceIdentity& identity() const noexcept { return identity_; }
  [[nodiscard]] std::string state_summary() const {
    return tilt_shifted_ ? "tilt_shifted" : "nominal";
  }
  [[nodiscard]] std::string ToContractJsonString() const;

 private:
  void RecomputeAttitude(bool maintenance_bypass_active);

  ServiceIdentity identity_;
  double tilt_warn_deg_{0.5};
  double raw_roll_deg_{0.0};
  double raw_pitch_deg_{0.0};
  double raw_yaw_deg_{0.0};
  double tare_roll_deg_{0.0};
  double tare_pitch_deg_{0.0};
  double tare_yaw_deg_{0.0};
  double ref_roll_deg_{0.0};
  double ref_pitch_deg_{0.0};
  bool has_reference_{false};
  std::size_t ref_latch_window_{3U};
  std::vector<std::pair<double, double>> ref_samples_;

  double roll_deg_{0.0};
  double pitch_deg_{0.0};
  double yaw_deg_{0.0};
  double sensor_temp_c_{25.0};
  bool tare_locked_{true};
  bool tilt_shifted_{false};
  bool pending_hw_tare_{false};
  std::array<double, 9> cov_3x3_deg2_{0.01, 0.0, 0.0, 0.0, 0.01, 0.0, 0.0, 0.0, 0.04};
  std::optional<StationExtrinsicsData> outdoor_extrinsics_;

  HostTimestamp observed_at_;
  DomainHealth health_{DomainHealth::kOk};
  std::vector<AlarmRecord> alarms_;
};

// Feed helpers mapping HistoricalStationFrame into controller PlantInputs.
[[nodiscard]] LvPlantInputs MakeLvInputsFromTrace(const hal::HistoricalStationFrame& frame,
                                                  const LvController& current_lv);
[[nodiscard]] HvPlantInputs MakeHvInputsFromTrace(const hal::HistoricalStationFrame& frame);
[[nodiscard]] GasPlantInputs MakeGasInputsFromTrace(const hal::HistoricalStationFrame& frame);
[[nodiscard]] EnvPlantInputs MakeEnvInputsFromTrace(const hal::HistoricalStationFrame& frame,
                                                    std::string_view zone);
[[nodiscard]] VibrationPlantInputs MakeVibrationInputsFromTrace(
    const hal::HistoricalStationFrame& frame,
    std::string_view zone);
[[nodiscard]] PosePlantInputs MakePoseInputsFromTrace(const hal::HistoricalStationFrame& frame);

}  // namespace muon::domains
