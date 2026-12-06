#pragma once

#include "muon/domains/controllers.hh"
#include "muon/domains/domain_common.hh"
#include "muon/domains/gen1_modbus_adapters.hh"
#include "muon/hal/device_map.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/hal/trace_replay.hh"

#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace muon::domains {

struct DomainServerConfig {
  // One of: "lv", "hv", "gas", "env/internal", "env/external",
  //         "vibration/internal", "vibration/external", "pose"
  std::string domain_instance{"lv"};
  std::string target_id{"shentie-device-3"};
  std::string bind_host{"127.0.0.1"};
  std::uint16_t bind_port{0};  // 0 = ephemeral port
  bool require_lease_for_commands{false};
  bool enable_background_loop{false};
  int background_tick_ms{200};
  // Optional pose nominal mounting angles (if both omitted, PoseController auto-latches from
  // first stable window).
  std::optional<double> pose_ref_roll_deg;
  std::optional<double> pose_ref_pitch_deg;
  double pose_tilt_warn_deg{0.5};
  // Optional Bearer / X-Muon-Auth-Token required for all mutating POST routes (P1-8).
  // Mandatory when bind_host is non-loopback.
  std::string auth_token{};
  // Optional env/internal domain service URL for HV autonomous local environmental interlock
  // when HV does not have a direct local env Modbus binding (Claude P0-2).
  std::string local_env_url{};
  // Observe-only / shadow commissioning mode: polls hardware telemetry but NEVER writes
  // Modbus actuator outputs and rejects mutating actuator commands with HTTP 409.
  bool read_only{false};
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
    std::shared_ptr<hal::SimModbusBus> sim_bus = nullptr);

class IDomainServer {
 public:
  virtual ~IDomainServer() = default;

  virtual bool Start(std::string& error_out) = 0;
  virtual void Stop() = 0;

  [[nodiscard]] virtual std::uint16_t bound_port() const noexcept = 0;
  [[nodiscard]] virtual std::string base_url() const = 0;
  [[nodiscard]] virtual const std::string& domain_instance() const noexcept = 0;

  // Deterministic step hook for tests (polls bound adapter/trace if present, steps controller).
  virtual bool TickOnce(double dt_s, std::string& error_out) = 0;
  bool TickOnce(double dt_s) {
    std::string ignored;
    return TickOnce(dt_s, ignored);
  }
};

[[nodiscard]] std::unique_ptr<IDomainServer> MakeLibhvDomainServer(
    DomainServerConfig config,
    DomainAdaptersBinding adapters = {});

// In-process multi-port bundle hosting all 8 slow-control/sensor domains on loopback ports.
class StationDomainBundle {
 public:
  StationDomainBundle() = default;
  ~StationDomainBundle();

  StationDomainBundle(const StationDomainBundle&) = delete;
  StationDomainBundle& operator=(const StationDomainBundle&) = delete;

  bool StartAll(const std::string& target_id = "shentie-device-3",
                bool require_lease_for_commands = false,
                const hal::DeviceMap* device_map = nullptr,
                std::shared_ptr<hal::SimModbusBus> sim_bus = nullptr,
                std::shared_ptr<hal::TraceReplayCursor> trace_cursor = nullptr,
                std::string* error_out = nullptr);

  void StopAll();
  void TickAll(double dt_s);

  [[nodiscard]] IDomainServer* GetServer(std::string_view domain_instance) const;
  [[nodiscard]] std::string BaseUrlFor(std::string_view domain_instance) const;
  [[nodiscard]] std::vector<std::string> DomainInstances() const;

 private:
  std::map<std::string, std::unique_ptr<IDomainServer>> servers_;
};

}  // namespace muon::domains
