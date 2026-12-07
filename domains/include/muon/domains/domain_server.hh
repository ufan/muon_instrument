#pragma once

#include "muon/backbone/backbone.hh"
#include "muon/domains/controllers.hh"
#include "muon/domains/domain_common.hh"
#include "muon/domains/gen1_modbus_adapters.hh"
#include "muon/hal/device_map.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/hal/trace_replay.hh"

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace muon::domains {

struct DomainServerConfig {
  // One of: "lv", "hv", "gas", "env/internal", "env/external",
  //         "vibration/internal", "vibration/external", "pose"
  std::string domain_instance{"lv"};
  std::string target_id{"shentie-device-3"};

  // Backbone endpoints (used when standalone; ignored if external endpoint/publisher attached).
  std::string rpc_endpoint{"ipc:///tmp/muon_domain_lv_rpc.ipc"};
  std::string state_endpoint{"ipc:///tmp/muon_domain_lv_state.ipc"};
  // Optional StateBus topic override (defaults to "domains/<domain_instance>/status").
  std::string state_topic{};
  // When true and domain_instance has a zone suffix (e.g. "env/internal"), also publish alias
  // "domains/env/status" / "domains/vibration/status" for Gateway compatibility.
  bool publish_base_topic_alias{false};

  // Shared Backbone objects for consolidated in-process hosting (inproc:// / shared IPC).
  // When non-null, server registers onto shared_endpoint / shared_state_pub without owning them.
  muon::bb::BackboneContext* shared_context{nullptr};
  muon::bb::ServiceEndpoint* shared_rpc_endpoint{nullptr};
  muon::bb::StatePublisher* shared_state_pub{nullptr};

  bool require_lease_for_commands{false};
  bool enable_background_loop{false};
  int background_tick_ms{200};

  // Optional pose nominal mounting angles (if both omitted, PoseController auto-latches).
  std::optional<double> pose_ref_roll_deg;
  std::optional<double> pose_ref_pitch_deg;
  double pose_tilt_warn_deg{0.5};

  // Optional env/internal Backbone RPC endpoint for HV autonomous local environmental interlock
  // when HV does not have a direct local env Modbus binding.
  std::string local_env_rpc_endpoint{};
  std::string local_env_rpc_service{"env/internal"};

  // Observe-only / shadow commissioning mode: polls hardware telemetry, adopts state, never
  // writes Modbus actuator outputs, and rejects mutating commands with error_code=READ_ONLY_MODE.
  bool read_only{false};
  // When true (standalone domaind), TickOnce() advances adapters.trace_cursor on every tick.
  // StationDomainBundle disables per-server auto-advance so a shared cursor advances at most once
  // per station tick instead of 8x across domains.
  bool advance_trace_cursor_on_tick{true};
};

struct DomainAdaptersBinding {
  std::shared_ptr<Gen1LvModbusAdapter> lv_modbus;
  std::shared_ptr<Gen1HvModbusAdapter> hv_modbus;
  std::shared_ptr<Gen1EnvModbusAdapter> hv_local_env_modbus;
  std::shared_ptr<Gen1GasModbusAdapter> gas_modbus;
  std::shared_ptr<Gen1EnvModbusAdapter> env_modbus;
  std::shared_ptr<Gen1VibrationModbusAdapter> vib_modbus;
  std::shared_ptr<Gen1PoseModbusAdapter> pose_modbus;
  std::shared_ptr<hal::TraceReplayCursor> trace_cursor;
};

[[nodiscard]] DomainAdaptersBinding BuildModbusAdaptersFromDeviceMap(
    const hal::DeviceMap& map,
    std::string_view domain_instance,
    std::shared_ptr<hal::SimModbusBus> sim_bus = nullptr,
    const std::map<std::string, std::shared_ptr<hal::SimModbusBus>>* sim_buses_by_id = nullptr);

class IDomainServer {
 public:
  virtual ~IDomainServer() = default;

  virtual bool Start(std::string& error_out) = 0;
  virtual void Stop() = 0;

  [[nodiscard]] virtual const std::string& rpc_endpoint() const noexcept = 0;
  [[nodiscard]] virtual const std::string& state_endpoint() const noexcept = 0;
  [[nodiscard]] virtual const std::string& domain_instance() const noexcept = 0;

  // Deterministic step hook for tests (polls bound adapter/trace if present, steps controller,
  // publishes latest proto status to StatePublisher).
  virtual bool TickOnce(double dt_s, std::string& error_out) = 0;
  bool TickOnce(double dt_s) {
    std::string ignored;
    return TickOnce(dt_s, ignored);
  }
};

[[nodiscard]] std::unique_ptr<IDomainServer> MakeBackboneDomainServer(
    DomainServerConfig config,
    DomainAdaptersBinding adapters = {});

// Consolidated in-process host running slow-control/sensor domains on a single shared
// BackboneContext (supports io_threads=0 inproc:// or ipc:// / tcp:// endpoints).
class StationDomainBundle {
 public:
  explicit StationDomainBundle(muon::bb::BackboneContext* external_ctx = nullptr);
  ~StationDomainBundle();

  StationDomainBundle(const StationDomainBundle&) = delete;
  StationDomainBundle& operator=(const StationDomainBundle&) = delete;

  bool StartAll(const std::string& target_id = "shentie-device-3",
                bool require_lease_for_commands = false,
                const hal::DeviceMap* device_map = nullptr,
                std::shared_ptr<hal::SimModbusBus> sim_bus = nullptr,
                std::shared_ptr<hal::TraceReplayCursor> trace_cursor = nullptr,
                std::string* error_out = nullptr,
                const std::string& rpc_endpoint = "inproc://muon/station/domains/rpc",
                const std::string& state_endpoint = "inproc://muon/station/domains/state",
                bool enable_background_loop = false,
                bool sim_only = false,
                bool advance_cursor_on_tick_all = true);

  void StopAll();
  void TickAll(double dt_s);

  [[nodiscard]] IDomainServer* GetServer(std::string_view domain_instance) const;
  [[nodiscard]] const std::string& rpc_endpoint() const noexcept { return rpc_endpoint_; }
  [[nodiscard]] const std::string& state_endpoint() const noexcept { return state_endpoint_; }
  [[nodiscard]] std::vector<std::string> DomainInstances() const;

 private:
  muon::bb::BackboneContext* external_ctx_{nullptr};
  std::unique_ptr<muon::bb::BackboneContext> owned_ctx_;
  std::unique_ptr<muon::bb::NodeHost> node_host_;
  muon::bb::ServiceEndpoint* endpoint_{nullptr};
  std::unique_ptr<muon::bb::StatePublisher> state_pub_;
  std::string rpc_endpoint_;
  std::string state_endpoint_;
  std::map<std::string, std::unique_ptr<IDomainServer>> servers_;
  std::shared_ptr<hal::TraceReplayCursor> trace_cursor_;
  bool advance_cursor_on_tick_all_{true};
};

}  // namespace muon::domains
