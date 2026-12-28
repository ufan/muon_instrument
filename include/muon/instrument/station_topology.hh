#pragma once

#include <cstdint>
#include <map>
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
  std::string url{};             // Legacy / generic endpoint alias
  std::string rpc_endpoint{};    // Backbone ROUTER/DEALER endpoint (inproc://, ipc://, tcp://)
  std::string state_endpoint{};  // Optional Backbone XPUB StateBus endpoint
  // Maximum tolerated age of the last good sample (poll freshness, frozen-value detection and,
  // in live time mode, observed_at.utc_ns age). <= 0 uses StationSafetyConfig::default_max_age_s.
  double max_age_s{0.0};

  [[nodiscard]] const std::string& effective_rpc_endpoint() const noexcept {
    return !rpc_endpoint.empty() ? rpc_endpoint : url;
  }
};

enum class StationTimeSource {
  kLive,    // observed_at.utc_ns must track the host UTC clock within max_age + max_clock_skew
  kReplay,  // historical traces: only poll freshness and frozen-value detection apply
};

// ADR-018 safety supervision tuning (all optional in station_topology.toml [safety]).
struct StationSafetyConfig {
  StationTimeSource time_source{StationTimeSource::kLive};
  std::uint32_t poll_interval_ms{500};
  double default_max_age_s{5.0};
  double max_clock_skew_s{2.0};
  std::uint32_t domain_connect_timeout_ms{500};
  std::uint32_t domain_read_timeout_ms{1500};
  // Minimum expected |mesh voltage| during cosmic acquisition before raising low-gain warning
  // (<= 0 disables the voltage-floor warning for custom low-bias detectors/mixtures).
  double min_gain_mesh_voltage_v{700.0};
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
  StationSafetyConfig safety{};

  DomainEndpointSlot daq{DomainPresence::kRequired, "ipc:///tmp/muon-daq.control.ipc",
                         "ipc:///tmp/muon-daq.control.ipc", "ipc:///tmp/muon-daq.state.ipc"};
  DomainEndpointSlot dqm{DomainPresence::kOptional, "ipc:///tmp/muon-pipe.control.ipc",
                         "ipc:///tmp/muon-pipe.control.ipc", "ipc:///tmp/muon-pipe.state.ipc"};
  DomainEndpointSlot regimed{DomainPresence::kDisabled, "ipc:///tmp/muon-regime.control.ipc",
                             "ipc:///tmp/muon-regime.control.ipc",
                             "ipc:///tmp/muon-regime.state.ipc"};

  DomainEndpointSlot lv{DomainPresence::kDisabled, "", "", ""};
  DomainEndpointSlot hv{DomainPresence::kDisabled, "", "", ""};
  DomainEndpointSlot gas{DomainPresence::kDisabled, "", "", ""};
  DomainEndpointSlot env_internal{DomainPresence::kDisabled, "", "", ""};
  DomainEndpointSlot env_external{DomainPresence::kDisabled, "", "", ""};
  DomainEndpointSlot vibration_internal{DomainPresence::kDisabled, "", "", ""};
  DomainEndpointSlot vibration_external{DomainPresence::kDisabled, "", "", ""};
  DomainEndpointSlot pose{DomainPresence::kDisabled, "", "", ""};

  // Additional N-instance slow-control/sensor domains keyed by canonical domain_instance
  // (e.g. "hv/dut", "gas/aux", "lv/rack2", "env/cabinet"; ADR-030 §5).
  std::map<std::string, DomainEndpointSlot> extra_domains{};

  // Optional Backbone RPC endpoint serving muon.v1.TelemetryHistoryService (QueryRollups).
  std::string history_rpc_endpoint{};

  [[nodiscard]] const DomainEndpointSlot* FindSlot(std::string_view domain_instance) const noexcept;
  [[nodiscard]] std::vector<std::string> EnabledSlowControlDomains() const;
};

[[nodiscard]] const char* ToString(DomainPresence p) noexcept;
[[nodiscard]] bool ParseDomainPresence(std::string_view s, DomainPresence& out) noexcept;

[[nodiscard]] bool LoadStationTopologyFromTomlFile(const std::string& path,
                                                   StationTopology& out,
                                                   std::string& error_out);

}  // namespace muon::instrument
