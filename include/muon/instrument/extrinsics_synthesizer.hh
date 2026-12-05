#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <string>

#include "muon/instrument/station_topology.hh"

namespace muon::instrument {

struct AttitudeInput {
  std::int64_t observed_utc_ns{0};
  double roll_deg{0.0};
  double pitch_deg{0.0};
  double yaw_deg{0.0};
  bool tare_locked{true};
  bool tilt_shifted{false};
};

struct RingPositionInput {
  bool valid{false};
  std::int64_t ring_no{0};
  bool has_chainage_m{false};
  double chainage_m{0.0};
  std::string position_source{"tbm_ring_log"};  // "tbm_ring_log" | "tbm_plc" | "tbm_ring_holdover"
  std::int32_t revision{1};
  std::int64_t valid_from_utc_ns{0};
  std::int64_t valid_to_utc_ns{0};
};

struct SynthesizedExtrinsics {
  std::string site_origin_id{};
  std::uint32_t geometry_epoch_id{1};
  std::int32_t revision{1};
  std::string position_source{"static_survey"};
  bool has_ring_no{false};
  std::int64_t ring_no{0};
  bool has_chainage_m{false};
  double chainage_m{0.0};
  double lat_deg{0.0};
  double lon_deg{0.0};
  double height_m{0.0};
  double x_m{0.0};
  double y_m{0.0};
  double z_m{0.0};
  double roll_deg{0.0};
  double pitch_deg{0.0};
  double yaw_deg{0.0};
  std::array<double, 36> cov_6x6{};
  std::int64_t valid_from_utc_ns{0};
  std::int64_t valid_to_utc_ns{0};
};

// Synthesizes 6-DoF SiteFrame + WGS-84 StationExtrinsics from TunnelAlignment(ring_no/chainage)
// or static survey + 3D lever arm + live/interpolated DetectorAttitude (ADR-018 §D8).
class ExtrinsicsSynthesizer {
 public:
  explicit ExtrinsicsSynthesizer(SiteExtrinsicsConfig site_cfg = {});

  void SetSiteConfig(SiteExtrinsicsConfig site_cfg);

  [[nodiscard]] SynthesizedExtrinsics Synthesize(
      const AttitudeInput& attitude,
      const std::optional<RingPositionInput>& ring_pos = std::nullopt) const;

  [[nodiscard]] static std::string ToJson(const SynthesizedExtrinsics& ext);

 private:
  SiteExtrinsicsConfig site_{};
};

}  // namespace muon::instrument
