#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include <asio/io_context.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>

#include "muon/instrument/campaign_config.hh"
#include "muon/instrument/campaign_state_machine.hh"
#include "muon/instrument/conditions_bridge.hh"
#include "muon/instrument/domain_clients.hh"
#include "muon/instrument/extrinsics_synthesizer.hh"
#include "muon/instrument/feedback_controller.hh"
#include "muon/instrument/instrument_server.hh"
#include "muon/instrument/safety_supervisor_service.hh"
#include "muon/instrument/station_poller.hh"
#include "muon/instrument/station_topology.hh"
#include "muon/instrument_core/instrument_core.hh"

namespace muon::instrument {

struct CoordinatorOptions {
  std::string instance_id{"muon-instrument-01"};
  std::string campaign_id{"camp-001"};
  std::string work_dir{"/tmp/muon_instrument_work"};
  std::string daq_output_dir{};
  std::string channel_map_path{};
  std::string conditions_db_dir{};
  std::string contracts_dir{};
  std::string campaign_config_path{};
  StationTopology topology{};
  std::uint32_t poll_interval_ms{500};
  std::uint32_t safety_poll_interval_ms{500};
  std::uint32_t baseline_poll_step_ms{250};
  std::uint32_t canary_poll_step_ms{250};
  std::string deployment_profile{"field_tbm"};
  std::string active_recipe{};
  std::string journal_db_path{};
  bool require_lease_for_domains{true};
  bool adopt_if_running{false};
  bool has_startup_baseline_override{false};
  bool startup_baseline_override{true};
  std::function<std::vector<muon::v1::ComponentDescriptor>()> external_components_provider{};
  std::function<bool()> replay_clock_frozen_fn{};
};

// Core 7x24 field and interactive lab instrument coordinator running strictly on Standalone Asio
// (asio::io_context + asio::strand + asio::steady_timer ONLY; ZERO libhv dependency!).
class InstrumentCoordinator {
 public:
  InstrumentCoordinator(asio::io_context& io_ctx,
                        CoordinatorOptions options,
                        CampaignConfig config,
                        std::unique_ptr<IDaqServiceClient> daq_client,
                        std::unique_ptr<IDqmServiceClient> dqm_client,
                        std::unique_ptr<ICalibrationRunner> calib_runner,
                        IInstrumentServer* server = nullptr,
                        StationDomainClients domain_clients = {});
  ~InstrumentCoordinator();

  InstrumentCoordinator(const InstrumentCoordinator&) = delete;
  InstrumentCoordinator& operator=(const InstrumentCoordinator&) = delete;

  void AttachServer(IInstrumentServer* server) noexcept;

  // Thread-safe operations (may be called from HTTP/gRPC adapter threads or main).
  InstrumentStatusSnapshot SnapshotStatus() const;
  std::string RenderOpenMetrics() const;
  ControlActionResult RequestStartCampaign();
  ControlActionResult RequestStopCampaign();
  ControlActionResult RequestSetMode(const ModeChangeRequest& req);
  ControlActionResult RequestSafetyPreempt(const std::string& verb,
                                           const std::string& issued_by,
                                           const std::string& reason);
  ControlActionResult RequestSafetyAck(const SafetyAckRequest& req);
  ControlActionResult RequestSafetyBypass(const SafetyBypassRequest& req);
  ControlActionResult RequestRunCalibration(const CalibrationRunParams& req);

  ControlActionResult RequestPauseFromV2(muon::v1::PauseReason reason_kind,
                                         const std::string& reason);
  ControlActionResult RequestResumeFromV2(const std::string& reason);
  ControlActionResult RequestFaultResetFromV2(const std::string& reason);
  void SyncManualModeFromCore(bool manual,
                              std::uint32_t ttl_seconds,
                              const std::string& reason);
  void SyncSafetyPreemptFromV2(const std::string& verb,
                               const std::string& issued_by,
                               const std::string& reason);
  void SyncSafetyAckOnlyFromV2(const std::string& reason);
  void SyncSafetyBypassOnlyFromV2(const SafetyBypassRequest& req);

  [[nodiscard]] muon::instrument_core::InstrumentCore& core() noexcept { return *core_; }
  [[nodiscard]] const muon::instrument_core::InstrumentCore& core() const noexcept { return *core_; }
  [[nodiscard]] bool core_owns_active_daq_run() const noexcept {
    return core_owns_active_daq_run_;
  }

  // Cleanly stops timers, halts active DAQ run if owned, and releases DAQ lease.
  void Shutdown();

 private:
  void ScheduleTick(std::chrono::milliseconds delay);
  void OnTick();

  // Aggregator thread (off-strand): deadband IOV bridging from fresh snapshot values only.
  void BridgeCycle(const StationSnapshot& snap);
  // Strand: world-state, context FSM sync, hazard and staleness supervision.
  void OnStationSnapshot(const StationSnapshot& snap);
  [[nodiscard]] HazardAssessment AssessHazards(const StationSnapshot& snap) const;
  [[nodiscard]] bool IsHazardBypassed(const ActiveHazard& h) const noexcept;
  [[nodiscard]] std::optional<ActiveHazard> SelectEffectiveHazard(
      const HazardAssessment& assessment) const;
  void TriggerSafetyPreemption(const std::string& reason, bool hard_shutdown,
                               const std::string& detail = {});
  void DispatchDomainCommand(std::function<void()> fn);

  void ScheduleLeaseRenew();
  void OnLeaseRenew();

  void ArmManualAutoRevert(std::uint32_t seconds);
  void CancelManualAutoRevert();

  void ArmMaintenanceBypass(std::uint32_t ttl_seconds,
                            const std::string& reason,
                            const std::string& operator_id,
                            const std::vector<std::string>& scope);
  void CancelMaintenanceBypass();

  void StepBootstrap();
  void StepCalibrating();
  void OnBaselineExtractFinished(std::uint64_t job_gen,
                                 const std::string& cycle_dir,
                                 BaselineExtractResult ext_res);
  void OnThresholdsBuilt(std::uint64_t job_gen, BuildThresholdsResult bld_res);
  void JoinCalibWorker();
  void StepCanaryVerify();
  void StepRunningPhysics();
  void StepPausedExcavating();
  void StepPausedMoving();
  void StepEmiBackoff();
  void StepRollbackPending();

  void HandleTeardownFromTransition(const StateTransitionRecord& rec);
  void PersistThresholdEpochState();
  void StopDaqIfRunning();
  void ReleaseLeaseIfHeld();
  bool EnsureDaqReadyForConfigure();
  bool StartPhysicsWithThreshold(const std::string& threshold_file,
                                 const std::string& threshold_sha256,
                                 const std::string& run_type,
                                 std::string& error_out);
  void PollDqmAndContext(DqmStatusDto& dqm_out);
  void EmitEvent(const std::string& type,
                 const std::string& severity,
                 const std::string& message,
                 const std::string& data_json = "{}");
  void RefreshSnapshotLocked();
  void RefreshSnapshot();

  asio::io_context& io_ctx_;
  asio::strand<asio::io_context::executor_type> strand_;
  asio::steady_timer tick_timer_;
  asio::steady_timer lease_timer_;
  asio::steady_timer manual_revert_timer_;
  asio::steady_timer bypass_timer_;

  CoordinatorOptions options_;
  CampaignConfig config_;
  std::unique_ptr<IDaqServiceClient> daq_client_;
  std::unique_ptr<IDqmServiceClient> dqm_client_;
  std::unique_ptr<ICalibrationRunner> calib_runner_;
  StationDomainClients domains_;
  IInstrumentServer* server_{nullptr};
  // Declared after the clients it borrows so it is destroyed (threads joined) first.
  std::unique_ptr<StationPoller> poller_;

  CampaignStateMachine fsm_;
  FeedbackController feedback_;
  ExtrinsicsSynthesizer extrinsics_synth_;
  ConditionsBridge conditions_bridge_;

  // Strand-owned orchestration state (never touched outside strand_ except copied into snapshot_).
  bool shutting_down_{false};
  bool core_owns_active_daq_run_{false};
  bool v2_manual_authority_{false};
  bool operator_paused_{false};
  bool paused_owned_coordinator_daq_{false};
  bool lease_held_{false};
  std::string lease_id_{};
  std::string current_run_id_{};
  std::uint64_t geometry_epoch_id_{1};
  bool alignment_recalib_needed_{false};
  std::string alignment_recalib_reason_{};
  bool prev_pose_tilt_shifted_{false};
  bool prev_vib_shock_detected_{false};
  bool prev_dqm_recalib_needed_{false};

  // Safety & TTL maintenance bypass state.
  bool maintenance_bypass_active_{false};
  std::chrono::steady_clock::time_point bypass_deadline_{};
  std::string maintenance_bypass_reason_{};
  std::string maintenance_bypass_operator_id_{};
  std::vector<std::string> maintenance_bypass_scope_{};
  std::string safety_reason_{};
  std::uint64_t safety_preemptions_executed_{0};

  // World-state blackboard + context tracking (strand-owned).
  DomainSummarySnapshot world_domains_{};
  StationSnapshot latest_snapshot_{};
  std::string degraded_detail_{};
  std::string regime_label_{"quiet"};
  std::string context_origin_tier_{"muon_intrinsic"};
  bool context_disagreement_{false};
  std::int64_t active_context_start_utc_ns_{0};
  FeedbackDecision latest_feedback_{};
  bool slow_drift_event_emitted_{false};
  bool has_slow_drift_recal_{false};
  std::chrono::steady_clock::time_point last_slow_drift_recal_{};

  // Bridge state (aggregator thread; guarded by bridge_mu_).
  mutable std::mutex bridge_mu_;
  std::string bridge_run_id_{};
  AttitudeInput latest_attitude_{};
  std::optional<RingPositionInput> latest_ring_pos_{};
  std::uint64_t bridge_write_errors_{0};

  // Calibration & canary workflow sub-progress.
  bool calib_capture_running_{false};
  bool calib_job_inflight_{false};
  std::uint64_t calib_job_gen_{0};
  std::thread calib_worker_;
  std::chrono::steady_clock::time_point calib_capture_started_{};
  std::int64_t calib_capture_started_utc_ns_{0};
  std::chrono::steady_clock::time_point last_baseline_completed_{};
  bool has_completed_baseline_{false};
  bool baseline_deferral_active_{false};
  std::chrono::steady_clock::time_point baseline_first_due_{};

  double prev_baseline_median_mean_{0.0};
  double prev_baseline_median_sigma_{0.0};
  bool has_prev_baseline_stats_{false};

  std::uint64_t threshold_epoch_id_{0};
  std::string candidate_threshold_file_{};
  std::string candidate_threshold_sha256_{};
  bool canary_running_{false};
  std::chrono::steady_clock::time_point canary_started_{};
  std::uint32_t canary_samples_{0};
  std::uint32_t canary_violations_{0};
  double canary_rate_sum_{0.0};
  std::uint64_t canary_start_frames_{0};

  std::string active_threshold_file_{};
  std::string active_threshold_sha256_{};
  std::string lkg_threshold_file_{};
  std::string lkg_threshold_sha256_{};
  std::string last_baseline_run_id_{};
  std::string last_baseline_sha256_{};
  std::string last_error_{};

  bool dual_profile_excavating_active_{false};
  std::string nominal_threshold_file_{};
  std::string nominal_threshold_sha256_{};

  std::chrono::steady_clock::time_point emi_backoff_until_{};

  bool manual_auto_revert_armed_{false};
  std::chrono::steady_clock::time_point manual_revert_deadline_{};

  std::vector<ChannelAddress> runtime_hot_mask_{};
  std::uint64_t cycle_seq_{0};
  std::uint64_t event_seq_{0};
  std::uint64_t baselines_completed_{0};
  std::uint64_t baselines_deferred_excavating_{0};
  std::uint64_t canaries_passed_{0};
  std::uint64_t canaries_failed_{0};
  std::uint64_t rollbacks_executed_{0};
  double latest_rate_1s_hz_{0.0};
  double latest_rate_10s_hz_{0.0};

  mutable std::mutex snapshot_mu_;
  InstrumentStatusSnapshot snapshot_{};
  std::chrono::steady_clock::time_point snapshot_manual_revert_deadline_{};
  std::chrono::steady_clock::time_point snapshot_bypass_deadline_{};

  // Declared last so borrowed clients/domains outlive core_ during destruction.
  std::unique_ptr<muon::instrument_core::InstrumentCore> core_;
};

}  // namespace muon::instrument
