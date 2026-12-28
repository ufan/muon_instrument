#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include <nlohmann/json.hpp>

#include "muon/backbone/backbone.hh"
#include "muonctl_support.hh"

namespace muon::instrument::cli {

struct HwUsbOptions {
  std::string sysfs_root{"/sys/bus/usb/devices"};
  std::string devbus_root{"/dev/bus/usb"};
};

struct HwModbusOptions {
  std::string device_map_path{};
  std::string topology_path{};
  bool probe_registers{false};
  bool direct_maintenance{false};
  std::string filter_bus_id{};
  int explicit_unit_id{0};  // 1..247 when > 0
  bool read_input_regs{false};
  bool explicit_register_bank{false};
  bool explicit_reg_addr{false};
  std::uint16_t reg_addr{0};
  std::uint16_t reg_count{4};
  int timeout_ms{300};
};

struct HwIpcOptions {
  int timeout_ms{250};
  bool probe_zmq_rpc{true};
};

struct HwSqliteOptions {
  std::vector<std::string> db_paths{};
};

[[nodiscard]] nlohmann::json InspectHwUsb(const HwUsbOptions& opts = {});
[[nodiscard]] std::string FormatHwUsbHuman(const nlohmann::json& report);

[[nodiscard]] nlohmann::json InspectHwModbus(const HwModbusOptions& opts);
[[nodiscard]] std::string FormatHwModbusHuman(const nlohmann::json& report);

[[nodiscard]] nlohmann::json InspectHwIpc(muon::backbone::BackboneContext& ctx,
                                          const MuonctlResolvedTopology& topo,
                                          const HwIpcOptions& opts = {});
[[nodiscard]] std::string FormatHwIpcHuman(const nlohmann::json& report);

[[nodiscard]] nlohmann::json InspectHwSqlite(const HwSqliteOptions& opts,
                                             bool* all_ok_out = nullptr);
[[nodiscard]] std::string FormatHwSqliteHuman(const nlohmann::json& report);

[[nodiscard]] nlohmann::json InspectHwClock();
[[nodiscard]] std::string FormatHwClockHuman(const nlohmann::json& report);

}  // namespace muon::instrument::cli
