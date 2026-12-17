#pragma once

#include <array>
#include <cstdint>
#include <map>
#include <optional>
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

  // Optional per-device sensor scaling & mounting calibration (P1-5, P1-6).
  double velocity_scale{0.01};  // raw WTVB01-485 count -> mm/s (0.01 mm/s per LSB)
  double flow_out_gas_factor{1.0};  // divisor for USR-IO outlet flow (e.g. 0.63 for Ar/CO2 on device-3)
  bool pressure_sensor_installed{true};  // set false when 4-20 mA gas box pressure transmitter is absent
  std::array<int, 3> pose_axis_map{0, 1, 2};
  std::array<double, 3> pose_axis_sign{1.0, 1.0, 1.0};
  std::array<double, 3> pose_mount_rpy_deg{0.0, 0.0, 0.0};  // 3D SO(3) sensor->detector mounting Euler RPY
  std::optional<double> pose_ref_roll_deg;
  std::optional<double> pose_ref_pitch_deg;
  double pose_tilt_warn_deg{0.5};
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
