#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "muon/instrument/campaign_config.hh"
#include "muon/instrument/domain_clients.hh"
#include "muon/instrument/instrument_server.hh"
#include "muon/instrument/instrument_types.hh"
#include "muon/instrument/safety_supervisor_service.hh"
#include "muon/instrument/station_topology.hh"
#include "muon/instrument_core/instrument_core.hh"

namespace muon::instrument {

struct StationCoreHostOptions {
  std::string instance_id{"muon-instrument-01"};
  std::string campaign_id{"camp-001"};
  std::string work_dir{"/tmp/muon_instrument_work"};
  std::string daq_output_dir{};
  std::string channel_map_path{};
  std::string conditions_db_dir{};
  std::string bundle_stage_dir{};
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
  std::function<std::map<std::string, muon::v1::DomainBackendCapabilities>()>
      domain_capabilities_provider{};
  std::function<bool()> replay_clock_frozen_fn{};
  // Optional non-blocking periodic housekeeping callback invoked on StationCoreHost's poll pool
  // (used by StationHost to tick RegimeEngine without sharing threads with physical Modbus buses).
  std::function<void()> post_poll_tick_hook{};
  double probation_duration_s{300.0};
  std::uint32_t probation_tracks_required{200U};
  double probation_stall_grace_s{3.0};
  double probation_noise_storm_ratio{10.0};
};

/// Authoritative single-host adapter around `Muon::InstrumentCore` (`ADR-023`, `TD-ARCH-3A`).
///
/// Replaces the retired legacy `InstrumentCoordinator` + `StationPoller` (`N+2` thread explosion):
/// - Uses a bounded 2-worker non-blocking Asio poll pool (isolating hung endpoints without
///   spawning per-domain OS threads or an external host `asio::io_context` thread).
/// - Feeds `ConditionsBridge` + `ExtrinsicsSynthesizer` + `SafetySupervisorService` into
///   `InstrumentCore::OnStationObservation()`.
/// - Executes `Sync-2` online/quiesce conditions bundle upgrades & probation watchdog on an
///   on-demand worker thread (zero idle steady-state Sync-2 thread).
class StationCoreHost {
 public:
  StationCoreHost(StationCoreHostOptions options,
                  CampaignConfig config,
                  std::unique_ptr<IDaqServiceClient> daq_client,
                  std::unique_ptr<IDqmServiceClient> dqm_client,
                  std::unique_ptr<ICalibrationRunner> calib_runner,
                  IInstrumentServer* server = nullptr,
                  StationDomainClients domain_clients = {});
  ~StationCoreHost();

  StationCoreHost(const StationCoreHost&) = delete;
  StationCoreHost& operator=(const StationCoreHost&) = delete;

  void AttachServer(IInstrumentServer* server) noexcept;

  [[nodiscard]] InstrumentStatusSnapshot SnapshotStatus() const;
  [[nodiscard]] std::string RenderOpenMetrics() const;
  ControlActionResult RequestStartCampaign();
  ControlActionResult RequestStopCampaign(const std::string& authority_token_override = {});
  ControlActionResult RequestSetMode(const ModeChangeRequest& req);
  ControlActionResult RequestSafetyPreempt(const std::string& verb,
                                           const std::string& issued_by,
                                           const std::string& reason);
  ControlActionResult RequestSafetyAck(const SafetyAckRequest& req);
  ControlActionResult RequestSafetyBypass(const SafetyBypassRequest& req);
  ControlActionResult RequestRunCalibration(const CalibrationRunParams& req);
  ControlActionResult RequestApplyConditionsBundle(
      const std::string& staged_bundle_path,
      const std::vector<std::uint8_t>& inline_zstd_bytes,
      const std::string& expected_sha256,
      int upgrade_mode,
      const std::string& issued_by,
      bool async_queue = false,
      const ConditionsRpcAuth& auth = {});
  ControlActionResult RequestRollbackConditionsEpoch(
      const std::string& reason,
      const std::string& issued_by,
      const ConditionsRpcAuth& auth = {});
  void RefreshConditionsSummary();
  [[nodiscard]] ConditionsSummaryDto QueryConditionsSummary() const;

  [[nodiscard]] muon::instrument_core::InstrumentCore& core() noexcept;
  [[nodiscard]] const muon::instrument_core::InstrumentCore& core() const noexcept;
  [[nodiscard]] bool core_owns_active_daq_run() const noexcept;

  void Shutdown();

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::instrument
