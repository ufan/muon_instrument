#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "muon/instrument/campaign_config.hh"
#include "muon/instrument/conditions_bridge.hh"
#include "muon/instrument/instrument_types.hh"
#include "muon/instrument_core/instrument_core.hh"

namespace muon::instrument {

// Pure C++17 transport-agnostic outer server interface (ADR-016, ADR-017, ADR-018).
// LibhvInstrumentServer implements this for Buildroot edge; a future GrpcInstrumentServer
// binds the exact same callbacks on rich Linux servers.

struct InstrumentCloudEvent {
  std::uint64_t seq{0};
  std::string id{};
  std::string source{};
  std::string type{};
  std::string severity{"info"};
  std::string message{};
  std::string data_json{"{}"};
};

struct DomainSummarySnapshot {
  bool lv_online{false};
  bool hv_online{false};
  bool gas_online{false};
  bool env_internal_online{false};
  bool env_external_online{false};
  bool vibration_internal_online{false};
  bool vibration_external_online{false};
  bool pose_online{false};
  bool regimed_online{false};

  double box_temp_c{0.0};
  double box_humidity_rh{0.0};
  double ambient_temp_c{0.0};
  double box_pressure_kpa{0.0};
  double gas_flow_in_sccm{0.0};
  double mean_mesh_voltage_v{0.0};
  bool hv_ramping{false};
  bool hv_tripped{false};
  double vib_internal_vel_mm_s{0.0};
  double vib_external_vel_mm_s{0.0};
  double vib_transmissibility{0.0};
  bool vib_shock_detected{false};
  double pose_roll_deg{0.0};
  double pose_pitch_deg{0.0};
  double pose_yaw_deg{0.0};
  bool pose_tilt_shifted{false};
  bool has_ring_no{false};
  std::int64_t ring_no{0};
  std::string degraded_detail{};  // optional domains currently stale/unreachable
};

struct InstrumentStatusSnapshot {
  std::string instance_id{"muon-instrument-01"};
  std::string machine_id{"default-bench"};
  std::string campaign_id{};
  std::string mode{"autonomous"};  // "autonomous" | "manual" | "idle" | "fault"
  SafetySupervisorState safety{SafetySupervisorState::kNormal};
  CampaignLifecycleState lifecycle{CampaignLifecycleState::kIdle};
  AcousticRegime regime{AcousticRegime::kQuiet};
  ContextNoiseLevel noise_level{ContextNoiseLevel::kQuiet};
  ContextMotionState motion_state{ContextMotionState::kStationary};
  std::string regime_label{"quiet"};
  std::string context_origin_tier{"muon_intrinsic"};
  bool context_disagreement{false};
  std::string health{"ok"};
  bool lease_held{false};
  std::string lease_id{};
  bool manual_auto_revert_armed{false};
  double manual_auto_revert_remaining_s{0.0};

  bool maintenance_bypass_active{false};
  double maintenance_bypass_remaining_s{0.0};
  std::string maintenance_bypass_reason{};
  std::string maintenance_bypass_operator_id{};
  std::vector<std::string> maintenance_bypass_scope{};
  std::string safety_reason{};

  // Provenance of active & last-known-good thresholds + epoch tracking.
  HardwareThresholdPolicy hardware_threshold_policy{HardwareThresholdPolicy::kFrozen};
  std::uint64_t threshold_epoch_id{0};
  std::uint64_t geometry_epoch_id{1};
  std::string current_run_id{};
  bool alignment_recalib_needed{false};
  std::string alignment_recalib_reason{};
  std::string active_threshold_sha256{};
  std::string active_threshold_file{};
  std::string lkg_threshold_sha256{};
  std::string lkg_threshold_file{};
  std::string last_baseline_run_id{};
  std::string last_baseline_sha256{};
  std::string last_error{};

  // Feedback controller & ConditionsBridge telemetry.
  bool feedback_blanked{false};
  double feedback_ewma_rate_hz{0.0};
  double feedback_cusum_pos{0.0};
  double feedback_cusum_neg{0.0};
  bool feedback_slow_drift_flagged{false};
  std::uint64_t feedback_blank_epochs{0};
  std::uint64_t gas_gain_iovs_written{0};
  std::uint64_t attitude_iovs_written{0};
  std::uint64_t extrinsics_iovs_written{0};
  std::uint64_t context_iovs_written{0};

  // Counters & live observability.
  std::uint64_t baselines_completed{0};
  std::uint64_t baselines_deferred_excavating{0};
  std::uint64_t canaries_passed{0};
  std::uint64_t canaries_failed{0};
  std::uint64_t rollbacks_executed{0};
  std::uint64_t safety_preemptions_executed{0};
  std::uint64_t hot_strips_masked_runtime{0};
  std::uint64_t transitions_total{0};
  double latest_trigger_rate_1s_hz{0.0};
  double latest_trigger_rate_10s_hz{0.0};

  // v3 Conditions & Sync-2 Probation state (published on InstrumentStatus.conditions_status).
  bool conditions_bootstrap_required{false};
  std::string conditions_active_set{"LIVE_ONLINE"};
  std::string conditions_probation_state{"IDLE"};
  std::uint32_t conditions_probation_remaining_s{0};
  bool conditions_pending_u2_upgrade{false};
  ConditionsSummaryDto conditions_summary{};

  DomainSummarySnapshot domains{};
};

struct ModeChangeRequest {
  std::string mode{};             // "autonomous" | "manual"
  std::string reason{};
  bool has_auto_revert_override{false};
  std::uint32_t auto_revert_seconds{0};
};

struct SafetyBypassRequest {
  std::uint32_t ttl_seconds{0};
  std::string reason{};
  std::string operator_id{};
  std::vector<std::string> scope{};
};

struct SafetyAckRequest {
  std::string reason{};
};

struct CalibrationRunParams {
  std::string kind{"full"};
  bool has_k_sigma{false};
  double k_sigma{3.0};
  bool has_duration_s{false};
  std::uint32_t duration_s{0};
};

struct ScenarioReplaySnapshot {
  std::string state{"idle"};
  std::string clock_policy{"recorded"};
  double speedup{1.0};
  bool max_speed{false};
  bool loop{false};
  bool paused{false};
  std::uint64_t virtual_utc_ns{0};
  std::uint64_t start_utc_ns{0};
  std::uint64_t end_utc_ns{0};
  double progress_ratio{0.0};
  std::uint64_t daq_frames{0};
  std::uint64_t sensor_frames{0};
  std::uint64_t tbm_events{0};
  std::string last_error{};
};

struct ScenarioReplayCommand {
  std::string action{};
  bool has_speedup{false};
  double speedup{1.0};
  bool has_max_speed{false};
  bool max_speed{false};
  bool has_seek_utc_ns{false};
  std::uint64_t seek_utc_ns{0};
  bool has_seek_progress_ratio{false};
  double seek_progress_ratio{0.0};
  bool has_loop{false};
  bool loop{false};
};

struct ConditionsRpcAuth {
  std::string caller_role{"engineer"};
  std::string lease_token{};
  bool is_break_glass_local{false};
  bool bypass_auth{false};
};

struct ControlActionResult {
  bool ok{false};
  int status_code{200};
  std::string error_code{};
  std::string detail{};
  InstrumentStatusSnapshot snapshot{};
  std::uint64_t sync2_job_id{0};
  std::string state_override{};
  std::string action_summary_json{};
  muon::v1::ErrorCode code{muon::v1::ERROR_CODE_UNSPECIFIED};
};

struct InstrumentServerCallbacks {
  muon::instrument_core::InstrumentCore* core{nullptr};
  std::function<InstrumentStatusSnapshot()> get_status;
  std::function<ControlActionResult()> start_campaign;
  std::function<ControlActionResult()> stop_campaign;
  std::function<ControlActionResult(const ModeChangeRequest&)> set_mode;
  std::function<ControlActionResult(const SafetyAckRequest&)> safety_ack;
  std::function<ControlActionResult(const SafetyBypassRequest&)> safety_bypass;
  std::function<std::string()> get_openmetrics;
  std::function<ControlActionResult(const std::string& verb,
                                    const std::string& issued_by,
                                    const std::string& reason)>
      safety_preempt;
  std::function<std::string()> fill_overview_proto_bytes;
  std::function<ScenarioReplaySnapshot()> get_scenario_replay_status;
  std::function<ScenarioReplaySnapshot(const ScenarioReplayCommand&)> control_scenario_replay;
  std::function<ControlActionResult(const std::string& staged_bundle_path,
                                    const std::vector<std::uint8_t>& inline_zstd_bytes,
                                    const std::string& expected_sha256,
                                    int upgrade_mode,
                                    const std::string& issued_by,
                                    bool async_queue,
                                    const ConditionsRpcAuth& auth)>
      apply_conditions_bundle;
  std::function<ControlActionResult(const std::string& reason,
                                    const std::string& issued_by,
                                    const ConditionsRpcAuth& auth)>
      rollback_conditions_epoch;
};

struct InstrumentServerConfig {
  std::string rpc_endpoint{"ipc:///tmp/muon_station_rpc.ipc"};
  std::string state_endpoint{"ipc:///tmp/muon_station_state.ipc"};
  std::string instance_id{"muon-instrument-01"};

  // Optional shared Backbone primitives (for consolidated inproc:// / stationd hosting).
  void* shared_context{nullptr};
  void* shared_rpc_endpoint{nullptr};
  void* shared_state_pub{nullptr};
};

class IInstrumentServer {
 public:
  virtual ~IInstrumentServer() = default;
  virtual bool Start(std::string& error_out) = 0;
  virtual void Stop() = 0;
  virtual std::string rpc_endpoint() const = 0;
  virtual std::string state_endpoint() const = 0;
  virtual void PublishEvent(const InstrumentCloudEvent& ev) = 0;
  virtual void PublishCurrentState() {}
  virtual void AttachCore(muon::instrument_core::InstrumentCore* /*core*/) {}
};

std::unique_ptr<IInstrumentServer> MakeBackboneInstrumentServer(
    InstrumentServerConfig config,
    InstrumentServerCallbacks callbacks);

}  // namespace muon::instrument
