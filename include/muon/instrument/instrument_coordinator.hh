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
#include <asio/strand.hpp>

#include "muon/instrument/campaign_config.hh"
#include "muon/instrument/conditions_bridge.hh"
#include "muon/instrument/domain_clients.hh"
#include "muon/instrument/extrinsics_synthesizer.hh"
#include "muon/instrument/instrument_server.hh"
#include "muon/instrument/instrument_types.hh"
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

// Thin host adapter around the authoritative `Muon::InstrumentCore` runtime:
// - Runs `StationPoller` + `ConditionsBridge` (slow-control, attitude, extrinsics & context IOVs)
// - Evaluates hazards and feeds `StationHealthObservation` into `core_->OnStationObservation()`
// - Projects UI/OpenMetrics snapshots cleanly from `core_` (zero duplicate FSM or timers).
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

  // Thread-safe operations forwarding to core_ / projecting from core_.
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

  [[nodiscard]] muon::instrument_core::InstrumentCore& core() noexcept { return *core_; }
  [[nodiscard]] const muon::instrument_core::InstrumentCore& core() const noexcept { return *core_; }
  [[nodiscard]] bool core_owns_active_daq_run() const noexcept {
    return core_ ? core_->core_owns_active_daq_run() : false;
  }

  void Shutdown();

 private:
  void BridgeCycle(const StationSnapshot& snap);
  void OnStationSnapshot(const StationSnapshot& snap);
  [[nodiscard]] HazardAssessment AssessHazards(const StationSnapshot& snap) const;
  void DispatchDomainCommand(std::function<void()> fn);
  void EmitEvent(const std::string& type,
                 const std::string& severity,
                 const std::string& message,
                 const std::string& data_json = "{}");
  void RefreshSnapshot();
  [[nodiscard]] InstrumentStatusSnapshot BuildSnapshotFromCore() const;

  asio::io_context& io_ctx_;
  asio::strand<asio::io_context::executor_type> strand_;
  CoordinatorOptions options_;
  CampaignConfig config_;

  std::unique_ptr<IDaqServiceClient> daq_client_;
  std::unique_ptr<IDqmServiceClient> dqm_client_;
  std::unique_ptr<ICalibrationRunner> calib_runner_;
  StationDomainClients domains_;
  IInstrumentServer* server_{nullptr};

  ConditionsBridge conditions_bridge_;
  ExtrinsicsSynthesizer extrinsics_synth_;
  std::unique_ptr<StationPoller> poller_;

  std::atomic<bool> shutting_down_{false};
  std::uint64_t geometry_epoch_id_{1};
  std::uint64_t event_seq_{0};

  // Strand-owned world observation projections:
  mutable std::mutex world_mu_;
  DomainSummarySnapshot world_domains_{};
  bool prev_vib_shock_detected_{false};
  bool prev_pose_tilt_shifted_{false};
  bool prev_dqm_recalib_needed_{false};
  bool alignment_recalib_needed_{false};
  std::string alignment_recalib_reason_{};
  ContextNoiseLevel last_noise_level_{ContextNoiseLevel::kQuiet};
  ContextMotionState last_motion_state_{ContextMotionState::kStationary};
  std::string regime_label_{"quiet"};
  std::string context_origin_tier_{"muon_intrinsic"};
  bool context_disagreement_{false};
  std::string degraded_detail_{};
  double latest_rate_1s_hz_{0.0};
  double latest_rate_10s_hz_{0.0};

  // Private coordinator session token when RequestSetMode("manual") grants OPERATOR on core_.
  mutable std::mutex coord_auth_mu_;
  std::string coord_authority_token_{};

  // Bridge state (poller aggregator thread; guarded by bridge_mu_).
  mutable std::mutex bridge_mu_;
  std::string bridge_run_id_{};
  AttitudeInput latest_attitude_{};
  std::optional<RingPositionInput> latest_ring_pos_{};
  std::uint64_t bridge_write_errors_{0};

  mutable std::mutex snapshot_mu_;
  InstrumentStatusSnapshot snapshot_{};

  // Declared last so borrowed clients/domains/conditions_bridge_ outlive core_ during destruction.
  std::unique_ptr<muon::instrument_core::InstrumentCore> core_;
};

}  // namespace muon::instrument
