#pragma once

#include "muon/backbone/backbone.hh"
#include "muon/domains/board_session_registry.hh"
#include "muon/domains/controllers.hh"
#include "muon/domains/domain_backend.hh"
#include "muon/domains/domain_common.hh"
#include "muon/domains/gen1_modbus_adapters.hh"
#include "muon/hal/device_map.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/hal/trace_replay.hh"

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace muon::domains {

struct DomainServerConfig {
  // Canonical or N-instance domain ID: "lv", "hv", "hv/dut", "gas", "env/internal",
  // "env/external", "vibration/internal", "vibration/external", "pose", etc.
  std::string domain_instance{"lv"};
  std::string target_id{"shentie-device-3"};

  // Optional explicit backend component ID ("sim", "trace_replay", "gen1_modbus",
  // "psb_hv", "psb_lv", "psb_ext_env", or a dynamic plugin backend ID).
  // When empty, resolved from device_map->FindBinding(domain_instance), legacy_adapters,
  // or require_hardware (never falling back to "sim" when require_hardware is true!).
  std::string backend_id{};
  std::string backend_params_json{"{}"};
  std::vector<std::string> plugin_paths{};

  // When true (all non-sim station / gen1 hardware modes), unbound hardware or communication
  // failures fail closed (HEALTH_FAULT, frozen observed_at) and never fall back to Sim ([P0-1]).
  bool require_hardware{false};
  const hal::DeviceMap* device_map{nullptr};
  std::shared_ptr<BoardSessionRegistry> board_sessions;
  std::shared_ptr<hal::SimModbusBus> sim_bus;
  const std::map<std::string, std::shared_ptr<hal::SimModbusBus>>* sim_buses_by_id{nullptr};

  // Backbone endpoints (used when standalone; ignored if external endpoint/publisher attached).
  std::string rpc_endpoint{"ipc:///tmp/muon-lv.control.ipc"};
  std::string state_endpoint{"ipc:///tmp/muon-lv.state.ipc"};
  // Optional StateBus topic override (defaults to "state/domain/<domain_instance>/status").
  std::string state_topic{};

  // Shared Backbone objects for consolidated in-process hosting (inproc:// / shared IPC).
  // When non-null, server registers onto shared_endpoint / shared_state_pub without owning them.
  muon::backbone::BackboneContext* shared_context{nullptr};
  muon::backbone::ControlServer* shared_rpc_endpoint{nullptr};
  muon::backbone::StatePublisher* shared_state_pub{nullptr};

  bool require_lease_for_commands{true};
  bool enable_background_loop{false};
  int background_tick_ms{200};

  // Optional pose nominal mounting angles (if both omitted, PoseController auto-latches).
  std::optional<double> pose_ref_roll_deg;
  std::optional<double> pose_ref_pitch_deg;
  double pose_tilt_warn_deg{0.5};

  // Optional env/internal Backbone RPC endpoint for HV autonomous local environmental interlock
  // when HV does not have a direct local env Modbus binding or atomic LVC cache.
  std::string local_env_rpc_endpoint{};
  std::string local_env_rpc_service{"env/internal"};
  // Optional atomic LVC cache fed by in-process env/internal updates (eliminates blocking RPCs
  // and cross-bus Modbus reads inside HvDomainServer::TickOnce, TD-QUAL-28).
  std::shared_ptr<const AtomicLocalEnvCache> local_env_cache{};
  bool suppress_cross_bus_local_env_modbus{false};

  // Observe-only / shadow commissioning mode: polls hardware telemetry, adopts state, never
  // writes hardware actuator outputs, and rejects mutating commands with error_code=READ_ONLY_MODE.
  bool read_only{false};
  // When true (standalone domaind), TickOnce() advances adapters.trace_cursor on every tick.
  // StationDomainBundle disables per-server auto-advance so a shared cursor advances at most once
  // per station tick instead of Nx across domains.
  bool advance_trace_cursor_on_tick{true};
};

[[nodiscard]] DomainAdaptersBinding BuildModbusAdaptersFromDeviceMap(
    const hal::DeviceMap& map,
    std::string_view domain_instance,
    std::shared_ptr<hal::SimModbusBus> sim_bus = nullptr,
    const std::map<std::string, std::shared_ptr<hal::SimModbusBus>>* sim_buses_by_id = nullptr,
    bool suppress_cross_bus_local_env_modbus = false);

class IDomainServer {
 public:
  virtual ~IDomainServer() = default;

  virtual bool Start(std::string& error_out) = 0;
  virtual void Stop() = 0;

  [[nodiscard]] virtual const std::string& rpc_endpoint() const noexcept = 0;
  [[nodiscard]] virtual const std::string& state_endpoint() const noexcept = 0;
  [[nodiscard]] virtual const std::string& domain_instance() const noexcept = 0;
  [[nodiscard]] virtual muon::v1::DomainBackendCapabilities DescribeBackendCapabilities() const = 0;
  [[nodiscard]] virtual std::string ReadCustomTelemetryJson() const = 0;

  // Deterministic step hook for tests (polls bound backend/trace if present, steps backend,
  // publishes latest proto status to StatePublisher).
  virtual bool TickOnce(double dt_s, std::string& error_out) = 0;
  bool TickOnce(double dt_s) {
    std::string ignored;
    return TickOnce(dt_s, ignored);
  }
};

[[nodiscard]] std::unique_ptr<IDomainServer> MakeBackboneDomainServer(
    DomainServerConfig config,
    DomainAdaptersBinding adapters = {},
    std::unique_ptr<IDomainBackend> explicit_backend = nullptr);

// Consolidated in-process host running slow-control/sensor domains on a single shared
// BackboneContext (supports io_threads=0 inproc:// or ipc:// / tcp:// endpoints).
class StationDomainBundle {
 public:
  explicit StationDomainBundle(muon::backbone::BackboneContext* external_ctx = nullptr);
  ~StationDomainBundle();

  StationDomainBundle(const StationDomainBundle&) = delete;
  StationDomainBundle& operator=(const StationDomainBundle&) = delete;

  bool StartAll(const std::string& target_id = "shentie-device-3",
                bool require_lease_for_commands = true,
                const hal::DeviceMap* device_map = nullptr,
                std::shared_ptr<hal::SimModbusBus> sim_bus = nullptr,
                std::shared_ptr<hal::TraceReplayCursor> trace_cursor = nullptr,
                std::string* error_out = nullptr,
                const std::string& rpc_endpoint = "inproc://muon/station/domains/rpc",
                const std::string& state_endpoint = "inproc://muon/station/domains/state",
                bool enable_background_loop = false,
                bool sim_only = false,
                bool advance_cursor_on_tick_all = true,
                const std::vector<std::string>* enabled_domains = nullptr,
                const std::vector<std::string>* plugin_paths = nullptr);

  void StopAll();
  void TickAll(double dt_s);

  [[nodiscard]] IDomainServer* GetServer(std::string_view domain_instance) const;
  [[nodiscard]] const std::string& rpc_endpoint() const noexcept { return rpc_endpoint_; }
  [[nodiscard]] const std::string& state_endpoint() const noexcept { return state_endpoint_; }
  [[nodiscard]] std::vector<std::string> DomainInstances() const;
  [[nodiscard]] std::map<std::string, muon::v1::DomainBackendCapabilities>
  CollectBackendCapabilities() const;
  [[nodiscard]] std::shared_ptr<BoardSessionRegistry> board_sessions() const noexcept {
    return board_sessions_;
  }

 private:
  muon::backbone::BackboneContext* external_ctx_{nullptr};
  std::unique_ptr<muon::backbone::BackboneContext> owned_ctx_;
  std::unique_ptr<muon::backbone::ControlNodeHost> node_host_;
  muon::backbone::ControlServer* endpoint_{nullptr};
  std::unique_ptr<muon::backbone::StatePublisher> state_pub_;
  std::shared_ptr<BoardSessionRegistry> board_sessions_;
  std::string rpc_endpoint_;
  std::string state_endpoint_;
  std::map<std::string, std::unique_ptr<IDomainServer>> servers_;
  std::shared_ptr<hal::TraceReplayCursor> trace_cursor_;
  bool advance_cursor_on_tick_all_{true};
};

}  // namespace muon::domains
