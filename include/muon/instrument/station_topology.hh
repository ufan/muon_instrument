#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace muon::instrument {

enum class DomainPresence {
  kDisabled,
  kOptional,
  kRequired,
};

struct DomainEndpointSlot {
  DomainPresence presence{DomainPresence::kDisabled};
  std::string url{};
};

struct TunnelAlignmentWaypoint {
  double chainage_m{0.0};
  std::int64_t ring_no{0};
  double x_m{0.0};
  double y_m{0.0};
  double z_m{0.0};
  double azimuth_deg{0.0};
  double grade_deg{0.0};
};

struct SiteExtrinsicsConfig {
  std::string site_origin_id{"default-site"};
  std::uint32_t geometry_epoch_id{1};
  double origin_lat_deg{22.543096};
  double origin_lon_deg{114.057865};
  double origin_height_m{0.0};
  double ring_pitch_m{1.50};  // Standard 1.5 m shield tunnel ring width
  double lever_arm_x_m{0.0};
  double lever_arm_y_m{0.0};
  double lever_arm_z_m{0.0};
  double static_x_m{0.0};
  double static_y_m{0.0};
  double static_z_m{0.0};
  double static_yaw_deg{0.0};
  std::vector<TunnelAlignmentWaypoint> tunnel_waypoints{};
};

// Per-machine station domain topology (ADR-018 §3.2):
// Every slow-control/sensor domain and regimed is configurable as disabled | optional | required.
struct StationTopology {
  int schema_version{1};
  std::string machine_id{"default-bench"};
  SiteExtrinsicsConfig site{};

  DomainEndpointSlot daq{DomainPresence::kRequired, "http://127.0.0.1:8080"};
  DomainEndpointSlot dqm{DomainPresence::kOptional, "http://127.0.0.1:8081"};
  DomainEndpointSlot regimed{DomainPresence::kDisabled, "http://127.0.0.1:8083"};

  DomainEndpointSlot lv{DomainPresence::kDisabled, ""};
  DomainEndpointSlot hv{DomainPresence::kDisabled, ""};
  DomainEndpointSlot gas{DomainPresence::kDisabled, ""};
  DomainEndpointSlot env_internal{DomainPresence::kDisabled, ""};
  DomainEndpointSlot env_external{DomainPresence::kDisabled, ""};
  DomainEndpointSlot vibration_internal{DomainPresence::kDisabled, ""};
  DomainEndpointSlot vibration_external{DomainPresence::kDisabled, ""};
  DomainEndpointSlot pose{DomainPresence::kDisabled, ""};
};

[[nodiscard]] const char* ToString(DomainPresence p) noexcept;
[[nodiscard]] bool ParseDomainPresence(std::string_view s, DomainPresence& out) noexcept;

[[nodiscard]] bool LoadStationTopologyFromTomlFile(const std::string& path,
                                                   StationTopology& out,
                                                   std::string& error_out);

}  // namespace muon::instrument
