#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>

#include "muon/backbone/backbone.hh"
#include "muon/config_service/station_config_service.hh"
#include "muon/domains/domain_server.hh"
#include "muon/hal/device_map.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/hal/trace_replay.hh"
#include "muon/instrument/campaign_config.hh"
#include "muon/instrument/domain_clients.hh"
#include "muon/instrument/station_core_host.hh"
#include "muon/regime/regime_engine.hh"
#include "muon/regime/regime_server.hh"
#include "muon/regime/regime_store.hh"
#include "muon/telem_historian/telem_historian.hh"

namespace muon::instrument {

enum class StationMode {
  kSim,
  kGen1,
  kReplay,
};

enum class StationRole {
  kFull = 0,
  kCoordinator = 1,
};

struct StationHostConfig {
  StationMode mode{StationMode::kSim};
  StationRole role{StationRole::kFull};
  std::string deployment_profile{};
  std::string active_recipe{};
  std::string journal_db_path{};
  std::string conditions_db_dir{};
  std::string regime_rpc_endpoint{};
  std::string regime_state_endpoint{};
  std::string device_map_path{};
  std::string topology_path{};
  std::string campaign_config_path{};
  std::string replay_csv_path{};
  double replay_speedup{1.0};
  hal::ReplayClockMode replay_clock_mode{hal::ReplayClockMode::kRecorded};
  bool replay_loop{false};
  std::string replay_tbm_path{};
  std::string replay_daq_rpc_endpoint{};

  // Transport: empty ipc_dir defaults to pure zero-I/O-thread inproc:// endpoints!
  // Setting ipc_dir binds external ipc://<ipc_dir>/muon-station.{control,state}.ipc endpoints.
  std::string ipc_dir{};
  std::string rpc_endpoint{};
  std::string state_endpoint{};

  // Optional external DAQ & online pipeline endpoints.
  std::string daq_rpc_endpoint{};
  std::string daq_state_endpoint{};
  std::string pipe_rpc_endpoint{};
  std::string pipe_state_endpoint{};

  // Optional embedded TelemHistorian SQLite spool & TelemetryHistoryService RPC bind endpoint.
  std::string history_rpc_endpoint{};
  std::string telem_sqlite_path{};

  // Optional StationConfigService directory & RPC bind endpoint (auto-enabled when config_dir or topology_path is set).
  std::string config_dir{};
  std::string config_rpc_endpoint{};
  std::string sync2_rpc_endpoint{};

  double probation_duration_s{300.0};
  std::uint32_t probation_tracks_required{200U};
  double probation_stall_grace_s{3.0};
  double probation_noise_storm_ratio{10.0};

  std::string db_dir{"/tmp/muon_stationd"};
  std::string work_dir{};
  std::string bundle_stage_dir{};
  std::string daq_output_dir{};
  std::string channel_map_path{};
  std::string contracts_dir{};
  std::string calib_bin{"muon-pipe"};
  std::string campaign_id{"default-campaign"};
  std::string instance_id{"muon-station-01"};

  bool read_only{false};
  bool require_lease_for_domains{true};
  bool has_startup_baseline_override{false};
  bool startup_baseline_override{true};
  bool adopt_if_running{false};
  std::uint32_t domain_tick_ms{200};
  bool auto_start{false};

  // Test/embedding hooks
  std::shared_ptr<hal::SimModbusBus> sim_modbus_bus{};
  std::map<std::string, std::shared_ptr<hal::SimModbusBus>> sim_modbus_buses{};
  std::function<std::unique_ptr<IDaqServiceClient>()> daq_client_factory{};
  std::function<std::unique_ptr<IDqmServiceClient>()> dqm_client_factory{};
  std::function<std::unique_ptr<ICalibrationRunner>()> calib_runner_factory{};
};

/// Consolidated v3 Station Host running in-process domains (`lv`, `hv`, `gas`, `env/*`,
/// `vibration/*`, `pose`) + `RegimeEngine` + `StationCoreHost` (`Muon::InstrumentCore`) over ONE
/// shared `muon::backbone::BackboneContext` (`io_threads=0` in pure `inproc://` mode).
class StationHost {
 public:
  explicit StationHost(StationHostConfig config);
  ~StationHost();

  StationHost(const StationHost&) = delete;
  StationHost& operator=(const StationHost&) = delete;

  bool Start(std::string& error_out);
  void Stop();

  // Deterministic tick helper (steps all domains + feeds RegimeEngine) for testing/runtime.
  void TickDomainsOnce(double dt_s = 0.05);

  [[nodiscard]] muon::backbone::BackboneContext* backbone_context() noexcept;
  [[nodiscard]] int backbone_io_threads() const noexcept;
  [[nodiscard]] const std::string& rpc_endpoint() const noexcept;
  [[nodiscard]] const std::string& sync2_rpc_endpoint() const noexcept;
  [[nodiscard]] const std::string& state_endpoint() const noexcept;

  [[nodiscard]] StationCoreHost* core_host() noexcept;
  [[nodiscard]] muon::instrument_core::InstrumentCore* instrument_core() noexcept;
  [[nodiscard]] domains::IDomainServer* domain_server(std::string_view domain) const;
  [[nodiscard]] std::vector<std::string> bus_worker_ids() const;
  [[nodiscard]] regime::RegimeEngine* regime_engine() noexcept;
  [[nodiscard]] telem_historian::TelemHistorian* telem_historian() noexcept;
  [[nodiscard]] config_service::StationConfigService* config_service() noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::instrument
