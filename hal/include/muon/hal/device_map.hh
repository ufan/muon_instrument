#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <vector>

namespace muon::hal {

struct BusConfig {
  std::string bus_id;
  std::string uri;
  bool shared{false};
  std::string mux_listen_uri;
  int command_delay_ms{5};
  int timeout_ms{250};

  [[nodiscard]] std::string EffectiveClientUri() const {
    if (shared && !mux_listen_uri.empty()) {
      return mux_listen_uri;
    }
    return uri;
  }
};

struct DeviceBinding {
  std::string component_id;
  std::string domain_instance;
  std::string bus_id;
  std::uint8_t unit_id{1};
  std::string driver_model;
};

struct DeviceMap {
  int schema_version{1};
  std::string machine_id;
  std::map<std::string, BusConfig> buses;
  std::vector<DeviceBinding> devices;

  [[nodiscard]] const BusConfig* FindBus(std::string_view bus_id) const noexcept;
  [[nodiscard]] std::vector<DeviceBinding> DevicesForDomain(std::string_view domain_instance) const;
  [[nodiscard]] const DeviceBinding* FindComponent(std::string_view component_id) const noexcept;
};

[[nodiscard]] bool LoadDeviceMapFromTomlFile(const std::string& path,
                                             DeviceMap& out,
                                             std::string& error_out);

[[nodiscard]] bool LoadDeviceMapFromJsonString(std::string_view json_text,
                                               DeviceMap& out,
                                               std::string& error_out);

[[nodiscard]] std::string SerializeDeviceMapToJson(const DeviceMap& map);

}  // namespace muon::hal
