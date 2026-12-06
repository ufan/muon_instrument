#include "muon/instrument/extrinsics_synthesizer.hh"

#include <algorithm>
#include <cmath>
#include <utility>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <nlohmann/json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::instrument {

namespace {

constexpr double kPi = 3.14159265358979323846;
constexpr double kDegToRad = kPi / 180.0;
constexpr double kWgs84EquatorialRadiusM = 6378137.0;

double NormalizeDeg180(double deg) noexcept {
  while (deg > 180.0) deg -= 360.0;
  while (deg < -180.0) deg += 360.0;
  return deg;
}

void EnuToWgs84Approx(double origin_lat_deg,
                      double origin_lon_deg,
                      double origin_h_m,
                      double east_m,
                      double north_m,
                      double up_m,
                      double& lat_out,
                      double& lon_out,
                      double& h_out) noexcept {
  const double lat_rad = origin_lat_deg * kDegToRad;
  const double dlat_rad = north_m / kWgs84EquatorialRadiusM;
  const double cos_lat = std::max(1e-6, std::cos(lat_rad));
  const double dlon_rad = east_m / (kWgs84EquatorialRadiusM * cos_lat);
  lat_out = std::clamp(origin_lat_deg + dlat_rad / kDegToRad, -90.0, 90.0);
  lon_out = NormalizeDeg180(origin_lon_deg + dlon_rad / kDegToRad);
  h_out = origin_h_m + up_m;
}

void RotateBodyLeverArmToEnu(double roll_deg,
                             double pitch_deg,
                             double yaw_deg,
                             double lx,
                             double ly,
                             double lz,
                             double& dx,
                             double& dy,
                             double& dz) noexcept {
  const double r = roll_deg * kDegToRad;
  const double p = pitch_deg * kDegToRad;
  const double y = yaw_deg * kDegToRad;
  const double cr = std::cos(r), sr = std::sin(r);
  const double cp = std::cos(p), sp = std::sin(p);
  const double cy = std::cos(y), sy = std::sin(y);

  // ZYX intrinsic rotation Rz(yaw) * Ry(pitch) * Rx(roll).
  dx = cy * cp * lx + (cy * sp * sr - sy * cr) * ly + (cy * sp * cr + sy * sr) * lz;
  dy = sy * cp * lx + (sy * sp * sr + cy * cr) * ly + (sy * sp * cr - cy * sr) * lz;
  dz = -sp * lx + cp * sr * ly + cp * cr * lz;
}

}  // namespace

ExtrinsicsSynthesizer::ExtrinsicsSynthesizer(SiteExtrinsicsConfig site_cfg)
    : site_(std::move(site_cfg)) {}

void ExtrinsicsSynthesizer::SetSiteConfig(SiteExtrinsicsConfig site_cfg) {
  site_ = std::move(site_cfg);
}

SynthesizedExtrinsics ExtrinsicsSynthesizer::Synthesize(
    const AttitudeInput& attitude,
    const std::optional<RingPositionInput>& ring_pos) const {
  SynthesizedExtrinsics out{};
  out.site_origin_id = site_.site_origin_id.empty() ? "default-site" : site_.site_origin_id;
  out.geometry_epoch_id = std::max<std::uint32_t>(1U, site_.geometry_epoch_id);
  out.valid_from_utc_ns = attitude.observed_utc_ns;

  double base_x = site_.static_x_m;
  double base_y = site_.static_y_m;
  double base_z = site_.static_z_m;
  double base_yaw_deg = site_.static_yaw_deg;
  double pos_sigma_m = 0.05;

  if (ring_pos.has_value() && ring_pos->valid) {
    out.revision = std::max<std::int32_t>(1, ring_pos->revision);
    out.position_source = ring_pos->position_source;
    out.has_ring_no = true;
    out.ring_no = ring_pos->ring_no;
    const double s_m = ring_pos->has_chainage_m
                           ? ring_pos->chainage_m
                           : (static_cast<double>(ring_pos->ring_no) * site_.ring_pitch_m);
    out.has_chainage_m = true;
    out.chainage_m = s_m;
    if (ring_pos->valid_from_utc_ns > 0) {
      out.valid_from_utc_ns = ring_pos->valid_from_utc_ns;
    }
    out.valid_to_utc_ns = ring_pos->valid_to_utc_ns;
    pos_sigma_m = (ring_pos->position_source == "tbm_ring_holdover") ? 3.0 : 0.75;

    if (site_.tunnel_waypoints.empty()) {
      // Straight tunnel alignment along static_yaw_deg when no polyline waypoints are supplied.
      const double az_rad = site_.static_yaw_deg * kDegToRad;
      base_x = site_.static_x_m + s_m * std::sin(az_rad);
      base_y = site_.static_y_m + s_m * std::cos(az_rad);
      base_z = site_.static_z_m;
    } else if (site_.tunnel_waypoints.size() == 1U ||
               s_m <= site_.tunnel_waypoints.front().chainage_m) {
      const auto& w = site_.tunnel_waypoints.front();
      const double ds = s_m - w.chainage_m;
      const double az_rad = w.azimuth_deg * kDegToRad;
      const double gr_rad = w.grade_deg * kDegToRad;
      base_x = w.x_m + ds * std::cos(gr_rad) * std::sin(az_rad);
      base_y = w.y_m + ds * std::cos(gr_rad) * std::cos(az_rad);
      base_z = w.z_m + ds * std::sin(gr_rad);
      base_yaw_deg = w.azimuth_deg;
    } else if (s_m >= site_.tunnel_waypoints.back().chainage_m) {
      const auto& w = site_.tunnel_waypoints.back();
      const double ds = s_m - w.chainage_m;
      const double az_rad = w.azimuth_deg * kDegToRad;
      const double gr_rad = w.grade_deg * kDegToRad;
      base_x = w.x_m + ds * std::cos(gr_rad) * std::sin(az_rad);
      base_y = w.y_m + ds * std::cos(gr_rad) * std::cos(az_rad);
      base_z = w.z_m + ds * std::sin(gr_rad);
      base_yaw_deg = w.azimuth_deg;
    } else {
      for (std::size_t i = 0; i + 1U < site_.tunnel_waypoints.size(); ++i) {
        const auto& a = site_.tunnel_waypoints[i];
        const auto& b = site_.tunnel_waypoints[i + 1U];
        if (s_m >= a.chainage_m && s_m <= b.chainage_m) {
          const double span = std::max(1e-6, b.chainage_m - a.chainage_m);
          const double u = std::clamp((s_m - a.chainage_m) / span, 0.0, 1.0);
          base_x = a.x_m + u * (b.x_m - a.x_m);
          base_y = a.y_m + u * (b.y_m - a.y_m);
          base_z = a.z_m + u * (b.z_m - a.z_m);
          base_yaw_deg = a.azimuth_deg + u * NormalizeDeg180(b.azimuth_deg - a.azimuth_deg);
          break;
        }
      }
    }
  } else {
    out.revision = 1;
    out.position_source = "static_survey";
  }

  out.roll_deg = NormalizeDeg180(attitude.roll_deg);
  out.pitch_deg = NormalizeDeg180(attitude.pitch_deg);
  out.yaw_deg = NormalizeDeg180(base_yaw_deg + attitude.yaw_deg);

  double dx = 0.0, dy = 0.0, dz = 0.0;
  RotateBodyLeverArmToEnu(out.roll_deg, out.pitch_deg, out.yaw_deg,
                          site_.lever_arm_x_m, site_.lever_arm_y_m, site_.lever_arm_z_m,
                          dx, dy, dz);
  out.x_m = base_x + dx;
  out.y_m = base_y + dy;
  out.z_m = base_z + dz;

  EnuToWgs84Approx(site_.origin_lat_deg, site_.origin_lon_deg, site_.origin_height_m,
                   out.x_m, out.y_m, out.z_m,
                   out.lat_deg, out.lon_deg, out.height_m);

  out.cov_6x6.fill(0.0);
  const double pvar = pos_sigma_m * pos_sigma_m;
  const double att_sigma_deg = attitude.tilt_shifted ? 0.50 : 0.05;
  const double avar = att_sigma_deg * att_sigma_deg;
  out.cov_6x6[0 * 6 + 0] = pvar;
  out.cov_6x6[1 * 6 + 1] = pvar;
  out.cov_6x6[2 * 6 + 2] = pvar;
  out.cov_6x6[3 * 6 + 3] = avar;
  out.cov_6x6[4 * 6 + 4] = avar;
  out.cov_6x6[5 * 6 + 5] = std::max(avar, 0.25);
  return out;
}

std::string ExtrinsicsSynthesizer::ToJson(const SynthesizedExtrinsics& ext) {
  nlohmann::json cov = nlohmann::json::array();
  for (double v : ext.cov_6x6) {
    cov.push_back(v);
  }
  nlohmann::json j = {
      {"site_origin_id", ext.site_origin_id},
      {"geometry_epoch_id", ext.geometry_epoch_id},
      {"revision", ext.revision},
      {"position_source", ext.position_source},
      {"wgs84",
       {
           {"lat_deg", ext.lat_deg},
           {"lon_deg", ext.lon_deg},
           {"height_m", ext.height_m},
       }},
      {"site_pose_6dof",
       {
           {"x_m", ext.x_m},
           {"y_m", ext.y_m},
           {"z_m", ext.z_m},
           {"roll_deg", ext.roll_deg},
           {"pitch_deg", ext.pitch_deg},
           {"yaw_deg", ext.yaw_deg},
       }},
      {"cov_6x6", std::move(cov)},
      {"valid_from_utc_ns", ext.valid_from_utc_ns},
  };
  if (ext.has_ring_no) {
    j["ring_no"] = ext.ring_no;
  }
  if (ext.has_chainage_m) {
    j["chainage_m"] = ext.chainage_m;
  }
  if (ext.valid_to_utc_ns > 0) {
    j["valid_to_utc_ns"] = ext.valid_to_utc_ns;
  }
  return j.dump();
}

}  // namespace muon::instrument
