#include "muon/workbench_replay/workbench_replay_service.hh"

#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <map>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <nlohmann/json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

#include "muon/conditions/v3/builtin_types.hh"
#include "muon/conditions/v3/document.hh"
#include "muon/conditions/v3/inspector_editor.hh"
#include "muon/conditions/v3/provider.hh"
#include "muon/conditions/v3/registry.hh"
#include "muon/conditions/v3/store.hh"
#include "muon/conditions/v3/types.hh"
#include "muon/io/mcap_io.hh"
#include "muon/online_pipe/frame_proto.hh"
#include "muon/online_pipe/online_pipe_app.hh"
#include "muon/wire/fx3/codec.hh"
#include "muon/wire/fx3/protocol.hh"

namespace muon::workbench_replay {

namespace {

namespace fs = std::filesystem;
using Json = nlohmann::json;

/// Strictly checks non-emptiness of an environment variable WITHOUT reading, copying, storing,
/// or echoing its secret/connection string value.
bool HasNonEmptyEnvVar(const char* name) noexcept {
  const char* val = std::getenv(name);
  return val != nullptr && val[0] != '\0';
}

std::int64_t NowUtcMs() noexcept {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

std::uint64_t NowMonoNs() noexcept {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

std::string ToLowerAscii(std::string_view sv) {
  std::string out;
  out.reserve(sv.size());
  for (char ch : sv) {
    out.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
  }
  return out;
}

std::string StripFileUriPrefix(std::string_view uri) {
  static constexpr std::string_view kPfx = "file://";
  if (uri.rfind(kPfx, 0U) == 0U) {
    return std::string(uri.substr(kPfx.size()));
  }
  return std::string(uri);
}

bool IsReplayableRawExtension(const fs::path& p) {
  const std::string ext = ToLowerAscii(p.extension().string());
  return ext == ".dat" || ext == ".mcap";
}

std::int64_t FileMtimeUtcMs(const fs::path& p) {
  std::error_code ec;
  const auto ftime = fs::last_write_time(p, ec);
  if (ec) {
    return NowUtcMs();
  }
  const auto sys_now = std::chrono::system_clock::now();
  const auto fs_now = fs::file_time_type::clock::now();
  const auto approx_sys =
      sys_now + std::chrono::duration_cast<std::chrono::system_clock::duration>(ftime - fs_now);
  return std::chrono::duration_cast<std::chrono::milliseconds>(approx_sys.time_since_epoch())
      .count();
}

void ParseDeviceAndRunFromPath(const fs::path& root,
                               const fs::path& file_path,
                               std::string& device_id_out,
                               std::int32_t& run_id_out,
                               std::string& session_tag_out) {
  device_id_out = "workstation";
  run_id_out = 0;
  std::error_code ec;
  const fs::path rel = fs::relative(file_path, root, ec);
  const fs::path& inspect = (!ec && !rel.empty()) ? rel : file_path;

  std::vector<std::string> parts;
  for (const auto& comp : inspect) {
    parts.push_back(comp.string());
  }

  for (std::size_t i = 0; i < parts.size(); ++i) {
    const std::string low = ToLowerAscii(parts[i]);
    if (low.rfind("device_", 0U) == 0U || low.rfind("device-", 0U) == 0U ||
        low.rfind("shentie", 0U) == 0U || low.rfind("ok3568", 0U) == 0U ||
        low.rfind("muon_", 0U) == 0U) {
      device_id_out = parts[i];
    }
    if ((low == "run" || low == "runs") && (i + 1U) < parts.size()) {
      try {
        run_id_out = static_cast<std::int32_t>(std::stoi(parts[i + 1U]));
      } catch (...) {
      }
    } else if (low.rfind("run_", 0U) == 0U || low.rfind("run-", 0U) == 0U) {
      try {
        run_id_out = static_cast<std::int32_t>(std::stoi(parts[i].substr(4U)));
      } catch (...) {
      }
    }
  }
  if (device_id_out == "workstation" && parts.size() >= 2U) {
    device_id_out = parts[0];
  }
  session_tag_out = (!ec && !rel.empty()) ? rel.generic_string() : file_path.filename().string();
}

bool HasColocatedLegacySummary(const fs::path& data_file, fs::path* found_out = nullptr) {
  std::error_code ec;
  const std::vector<fs::path> candidates = {
      fs::path(data_file.string() + ".legacy.json"),
      data_file.parent_path() / (data_file.stem().string() + ".legacy.json"),
      data_file.parent_path() / "legacy_zenith.json",
      data_file.parent_path() / "legacy_tracks.json",
  };
  for (const auto& c : candidates) {
    if (fs::is_regular_file(c, ec)) {
      if (found_out != nullptr) *found_out = c;
      return true;
    }
  }
  return false;
}

bool LoadLegacyZenithSummaryFile(const fs::path& json_path,
                                 muon::v1::Histogram1DSnapshot& hist_out,
                                 std::uint64_t& track_count_out) {
  std::ifstream ifs(json_path);
  if (!ifs) {
    return false;
  }
  const Json j = Json::parse(ifs, nullptr, false);
  if (!j.is_object()) {
    return false;
  }
  hist_out.Clear();
  hist_out.set_id(j.value("id", "legacy_theta_deg"));
  hist_out.mutable_axis()->set_name("Legacy MongoDB Zenith Angle");
  hist_out.mutable_axis()->set_unit("deg");
  hist_out.mutable_axis()->set_min_val(j.value("min_val", 0.0));
  hist_out.mutable_axis()->set_max_val(j.value("max_val", 90.0));

  std::uint64_t sum = 0ULL;
  if (j.contains("counts") && j["counts"].is_array()) {
    for (const auto& v : j["counts"]) {
      const double c = v.is_number() ? v.get<double>() : 0.0;
      hist_out.add_counts(c);
      if (c > 0.0) {
        sum += static_cast<std::uint64_t>(std::llround(c));
      }
    }
  }
  hist_out.mutable_axis()->set_n_bins(static_cast<std::uint32_t>(hist_out.counts_size()));
  track_count_out = j.value("legacy_track_count", j.value("entries", sum));
  hist_out.set_entries(track_count_out);
  return hist_out.counts_size() > 0;
}

void SynthesizeCos2LegacyZenithHist(std::uint64_t ref_tracks,
                                    muon::v1::Histogram1DSnapshot& hist_out,
                                    std::uint64_t& track_count_out) {
  hist_out.Clear();
  hist_out.set_id("legacy_theta_deg");
  hist_out.mutable_axis()->set_name("Legacy Reference Zenith Angle");
  hist_out.mutable_axis()->set_unit("deg");
  hist_out.mutable_axis()->set_n_bins(15U);
  hist_out.mutable_axis()->set_min_val(0.0);
  hist_out.mutable_axis()->set_max_val(90.0);

  const double total = static_cast<double>(std::max<std::uint64_t>(60ULL, ref_tracks));
  std::array<double, 15> weights{};
  double wsum = 0.0;
  constexpr double kPi = 3.14159265358979323846;
  for (std::size_t b = 0; b < 15U; ++b) {
    const double th_deg = (static_cast<double>(b) + 0.5) * 6.0;
    const double th_rad = th_deg * kPi / 180.0;
    const double accept = std::max(0.0, 1.0 - std::tan(th_rad) * 0.72);
    const double w = std::sin(th_rad) * std::pow(std::cos(th_rad), 2.0) * accept;
    weights[b] = std::max(0.0, w);
    wsum += weights[b];
  }
  std::uint64_t entries = 0ULL;
  for (std::size_t b = 0; b < 15U; ++b) {
    const double c = (wsum > 0.0) ? std::round(total * (weights[b] / wsum)) : 0.0;
    hist_out.add_counts(c);
    entries += static_cast<std::uint64_t>(c);
  }
  hist_out.set_entries(entries);
  track_count_out = entries;
}

void AppendBe16(std::vector<std::byte>& buf, std::uint16_t v) {
  buf.push_back(static_cast<std::byte>((v >> 8U) & 0xFFU));
  buf.push_back(static_cast<std::byte>(v & 0xFFU));
}

void AppendBe24(std::vector<std::byte>& buf, std::uint32_t v) {
  buf.push_back(static_cast<std::byte>((v >> 16U) & 0xFFU));
  buf.push_back(static_cast<std::byte>((v >> 8U) & 0xFFU));
  buf.push_back(static_cast<std::byte>(v & 0xFFU));
}

void AppendBe32(std::vector<std::byte>& buf, std::uint32_t v) {
  buf.push_back(static_cast<std::byte>((v >> 24U) & 0xFFU));
  buf.push_back(static_cast<std::byte>((v >> 16U) & 0xFFU));
  buf.push_back(static_cast<std::byte>((v >> 8U) & 0xFFU));
  buf.push_back(static_cast<std::byte>(v & 0xFFU));
}

std::vector<std::byte> BuildSyntheticCosmicDatasetBytes(std::size_t n_events) {
  std::mt19937 rng(0x57425250U);
  std::uniform_real_distribution<double> pos_dist(-110.0, 110.0);
  std::normal_distribution<double> slope_dist(0.0, 0.20);
  std::uniform_real_distribution<double> q_dist(1100.0, 2200.0);

  std::vector<std::byte> all;
  all.reserve(n_events * 320U);
  std::array<std::uint16_t, 3> fidx{{0U, 0U, 0U}};
  const double z_mm[3] = {150.0, 0.0, -147.0};

  for (std::size_t ev = 0; ev < n_events; ++ev) {
    const auto trig_id = static_cast<std::uint32_t>(ev + 1U);
    const std::uint32_t ts_ticks = trig_id * 2500U;
    const double x0 = pos_dist(rng);
    const double y0 = pos_dist(rng);
    const double kx = std::clamp(slope_dist(rng), -0.65, 0.65);
    const double ky = std::clamp(slope_dist(rng), -0.65, 0.65);
    const double peak_q = q_dist(rng);

    for (int lyr = 0; lyr < 3; ++lyr) {
      const double x = x0 + kx * z_mm[lyr];
      const double y = y0 + ky * z_mm[lyr];
      const int sx = std::clamp(static_cast<int>(std::llround((x + 204.8) / 1.6)), 2, 253);
      const int sy = std::clamp(static_cast<int>(std::llround((y + 204.8) / 1.6)), 2, 253);

      std::array<std::vector<std::pair<std::uint8_t, std::uint32_t>>, 8> by_chip{};
      for (int ds = -1; ds <= 1; ++ds) {
        const double w = (ds == 0) ? 1.0 : 0.45;
        const auto adc = static_cast<std::uint32_t>(
            std::clamp(static_cast<int>(muon::wire::fx3::kPedestalCenter) -
                           static_cast<int>(std::llround(peak_q * w)),
                       512, 16250));
        const int cur_sx = sx + ds;
        const int cur_sy = sy + ds;
        // link_mapping.csv: idx 0 (chips 0..1) -> Y (is_x=0); idx 1 (chips 3..4) -> X (is_x=1)
        by_chip[static_cast<std::size_t>(cur_sy / 128)].push_back(
            {static_cast<std::uint8_t>((cur_sy % 128) + 1), adc});
        by_chip[static_cast<std::size_t>(3 + (cur_sx / 128))].push_back(
            {static_cast<std::uint8_t>((cur_sx % 128) + 1), adc});
      }

      std::vector<std::byte> adm_payload;
      for (std::uint8_t c = 0; c < 8U; ++c) {
        if (by_chip[c].empty()) continue;
        adm_payload.push_back(std::byte{0xFA});
        adm_payload.push_back(static_cast<std::byte>(c));
        adm_payload.push_back(std::byte{0x00});
        adm_payload.push_back(static_cast<std::byte>(4U + by_chip[c].size()));
        AppendBe16(adm_payload, 0x000AU);
        AppendBe16(adm_payload, 0x5E10U);
        for (const auto& [ch1, adc] : by_chip[c]) {
          adm_payload.push_back(static_cast<std::byte>(ch1));
          AppendBe24(adm_payload, adc);
        }
        adm_payload.push_back(std::byte{0x81});
        adm_payload.push_back(std::byte{0x05});
        AppendBe16(adm_payload, 0xC120U);
        adm_payload.push_back(std::byte{0x82});
        AppendBe24(adm_payload, muon::wire::fx3::kDefaultReg0);
        adm_payload.push_back(std::byte{0x83});
        AppendBe24(adm_payload, muon::wire::fx3::kDefaultReg1);
      }

      const auto adm_byte_len = static_cast<std::uint32_t>(adm_payload.size());
      const auto adm_len_words = static_cast<std::uint16_t>(adm_byte_len / 4U + 5U);

      std::vector<std::byte> frame;
      frame.reserve(44U + adm_byte_len);
      frame.push_back(std::byte{0xFF});
      frame.push_back(std::byte{0xAB});
      frame.push_back(std::byte{0x53});
      frame.push_back(static_cast<std::byte>(muon::wire::fx3::kUsbModeCosmic));
      AppendBe16(frame, fidx[static_cast<std::size_t>(lyr)]++);
      frame.push_back(std::byte{0xD4});
      frame.push_back(static_cast<std::byte>(lyr));
      AppendBe32(frame, trig_id);

      AppendBe16(frame, muon::wire::fx3::kAdmHeaderPrefixBe);
      AppendBe16(frame, adm_len_words);
      AppendBe32(frame, trig_id);
      AppendBe32(frame, trig_id);
      AppendBe32(frame, adm_byte_len);

      frame.insert(frame.end(), adm_payload.begin(), adm_payload.end());
      AppendBe32(frame, muon::wire::fx3::kAdmTrailerBe);
      AppendBe32(frame, ts_ticks);
      AppendBe32(frame, muon::wire::fx3::kUsbTrailerBe);
      const std::uint32_t crc = muon::wire::fx3::ComputeCrc32Mpeg2(
          muon::wire::fx3::ByteSpan{frame.data(), frame.size()});
      AppendBe32(frame, crc);

      all.insert(all.end(), frame.begin(), frame.end());
    }
  }
  return all;
}

bool EnsureStandaloneReplayConditionsStore(const fs::path& dir) {
  std::error_code ec;
  const fs::path db_path = dir / "conditions.db";
  if (fs::is_regular_file(db_path, ec)) {
    return true;
  }
  const fs::path pkg_dir = dir / "pkg";
  fs::create_directories(pkg_dir, ec);
  if (ec) return false;

  auto write_file = [&](const char* fname, const std::string& body) {
    std::ofstream ofs(pkg_dir / fname, std::ios::binary | std::ios::trunc);
    ofs.write(body.data(), static_cast<std::streamsize>(body.size()));
  };

  write_file("condition_package.toml",
             "[package]\npackage_id = \"workbench-shentie\"\ndetector_model = \"shentie\"\n"
             "[[payloads]]\ncondition_type = \"planar.geometry\"\nfile = \"planar.geometry.cond.toml\"\n"
             "[[payloads]]\ncondition_type = \"planar.channel_map\"\nfile = \"planar.channel_map.cond.ecsv\"\n"
             "[[payloads]]\ncondition_type = \"planar.trigger_logic\"\nfile = \"planar.trigger_logic.cond.toml\"\n"
             "[[payloads]]\ncondition_type = \"planar.pedestal\"\nfile = \"planar.pedestal.cond.ecsv\"\n"
             "[[payloads]]\ncondition_type = \"planar.trigger_threshold\"\nfile = \"planar.trigger_threshold.cond.ecsv\"\n"
             "[[payloads]]\ncondition_type = \"planar.alignment\"\nfile = \"planar.alignment.cond.toml\"\n"
             "[[payloads]]\ncondition_type = \"planar.chamber_response\"\nfile = \"planar.chamber_response.cond.toml\"\n"
             "[[payloads]]\ncondition_type = \"station.imu_mount\"\nfile = \"station.imu_mount.cond.toml\"\n"
             "[[payloads]]\ncondition_type = \"station.extrinsics\"\nfile = \"station.extrinsics.cond.toml\"\n");
  write_file("planar.trigger_logic.cond.toml",
             "format = \"muon.condition.v1\"\ncondition_type = \"planar.trigger_logic\"\n"
             "schema_id = \"planar.trigger_logic.v1\"\n"
             "[meta]\nauthor = \"workbench_replay\"\ncreated_utc = \"2026-12-22T00:00:00Z\"\n"
             "detector_model = \"shentie\"\npedigree = \"COMMISSIONED\"\n"
             "[params]\ntrigger_chambers_min = 3\nfired_strips_min = 1\nwindow_ticks = 16\ndeadtime_ticks = 0\n");
  write_file("planar.alignment.cond.toml",
             "format = \"muon.condition.v1\"\ncondition_type = \"planar.alignment\"\n"
             "schema_id = \"planar.alignment.v1\"\n"
             "[meta]\nauthor = \"workbench_replay\"\ncreated_utc = \"2026-12-22T00:00:00Z\"\n"
             "detector_model = \"shentie\"\npedigree = \"COMMISSIONED\"\n"
             "[params]\n"
             "[[params.chambers]]\nchamber_id = 0\ndx_mm = 0.0\ndy_mm = 0.0\ndz_mm = 0.0\n"
             "dtheta_x_rad = 0.0\ndtheta_y_rad = 0.0\ndphi_z_rad = 0.0\n"
             "[[params.chambers]]\nchamber_id = 1\ndx_mm = 0.0\ndy_mm = 0.0\ndz_mm = 0.0\n"
             "dtheta_x_rad = 0.0\ndtheta_y_rad = 0.0\ndphi_z_rad = 0.0\n"
             "[[params.chambers]]\nchamber_id = 2\ndx_mm = 0.0\ndy_mm = 0.0\ndz_mm = 0.0\n"
             "dtheta_x_rad = 0.0\ndtheta_y_rad = 0.0\ndphi_z_rad = 0.0\n");
  write_file("planar.chamber_response.cond.toml",
             "format = \"muon.condition.v1\"\ncondition_type = \"planar.chamber_response\"\n"
             "schema_id = \"planar.chamber_response.v1\"\n"
             "[meta]\nauthor = \"workbench_replay\"\ncreated_utc = \"2026-12-22T00:00:00Z\"\n"
             "detector_model = \"shentie\"\npedigree = \"COMMISSIONED\"\n"
             "[params.gas_gain_model]\nref_temp_c = 20.0\nref_abs_pressure_kpa = 101.325\n"
             "gas_mixture = \"Ar:CO2(93:7)\"\ntownsend_a = 0.0\ntownsend_b = 0.0\n"
             "[[params.chambers]]\nchamber_id = 0\nenabled = true\nref_mesh_hv_v = 880.0\n"
             "log_w0 = 4.5\npos_sigma_scale = 1.0\ndrift_broadening_mm_per_slope = 0.58\n"
             "[[params.chambers.views]]\nview_id = \"X\"\neff = 1.0\nsigma_eff = 0.0\n"
             "[[params.chambers.views]]\nview_id = \"Y\"\neff = 1.0\nsigma_eff = 0.0\n"
             "[[params.chambers]]\nchamber_id = 1\nenabled = true\nref_mesh_hv_v = 880.0\n"
             "log_w0 = 4.5\npos_sigma_scale = 1.0\ndrift_broadening_mm_per_slope = 0.58\n"
             "[[params.chambers.views]]\nview_id = \"X\"\neff = 1.0\nsigma_eff = 0.0\n"
             "[[params.chambers.views]]\nview_id = \"Y\"\neff = 1.0\nsigma_eff = 0.0\n"
             "[[params.chambers]]\nchamber_id = 2\nenabled = true\nref_mesh_hv_v = 880.0\n"
             "log_w0 = 4.5\npos_sigma_scale = 1.0\ndrift_broadening_mm_per_slope = 0.58\n"
             "[[params.chambers.views]]\nview_id = \"X\"\neff = 1.0\nsigma_eff = 0.0\n"
             "[[params.chambers.views]]\nview_id = \"Y\"\neff = 1.0\nsigma_eff = 0.0\n");
  write_file("station.imu_mount.cond.toml",
             "format = \"muon.condition.v1\"\ncondition_type = \"station.imu_mount\"\n"
             "schema_id = \"station.imu_mount.v1\"\n"
             "[meta]\nauthor = \"workbench_replay\"\ncreated_utc = \"2026-12-22T00:00:00Z\"\n"
             "detector_model = \"shentie\"\npedigree = \"COMMISSIONED\"\n"
             "[params]\nparent_frame_id = \"inclinometer_body\"\nchild_frame_id = \"detector_local\"\n"
             "q_xyzw = [0.0, 0.0, 0.0, 1.0]\nt_mm = [0.0, 0.0, 0.0]\n");
  write_file("station.extrinsics.cond.toml",
             "format = \"muon.condition.v1\"\ncondition_type = \"station.extrinsics\"\n"
             "schema_id = \"station.extrinsics.v1\"\n"
             "[meta]\nauthor = \"workbench_replay\"\ncreated_utc = \"2026-12-22T00:00:00Z\"\n"
             "detector_model = \"shentie\"\npedigree = \"COMMISSIONED\"\n"
             "[params]\nparent_frame_id = \"site_metric\"\nchild_frame_id = \"detector_local\"\n"
             "site_origin_id = \"workbench\"\nposition_source = \"static_survey\"\n"
             "t_m = [0.0, 0.0, 0.0]\nq_xyzw = [0.0, 0.0, 0.0, 1.0]\n"
             "cov_6x6 = ["
             "0.0,0.0,0.0,0.0,0.0,0.0,"
             "0.0,0.0,0.0,0.0,0.0,0.0,"
             "0.0,0.0,0.0,0.0,0.0,0.0,"
             "0.0,0.0,0.0,0.0,0.0,0.0,"
             "0.0,0.0,0.0,0.0,0.0,0.0,"
             "0.0,0.0,0.0,0.0,0.0,0.0]\n"
             "[params.site_origin_wgs84]\nlat_deg = 22.543096\nlon_deg = 114.057865\nheight_m = 0.0\n");

  std::ostringstream geom;
  geom << "format = \"muon.condition.v1\"\ncondition_type = \"planar.geometry\"\n"
       << "schema_id = \"planar.geometry.v1\"\n"
       << "[meta]\nauthor = \"workbench_replay\"\ncreated_utc = \"2026-12-22T00:00:00Z\"\n"
       << "detector_model = \"shentie\"\npedigree = \"COMMISSIONED\"\n"
       << "[params]\nframe_id = \"detector_local\"\n";
  const double zvals[3] = {150.0, 0.0, -147.0};
  for (int ch = 0; ch < 3; ++ch) {
    geom << "[[params.chambers]]\nchamber_id = " << ch << "\nz_center_mm = " << zvals[ch]
         << "\ndrift_gap_mm = 5.0\n"
         << "[params.chambers.apertures]\nreadout = [-204.8, 204.8, -204.8, 204.8]\n"
         << "fiducial = [-200.0, 200.0, -200.0, 200.0]\ncalib_core = [-189.8, 189.8, -189.8, 189.8]\n"
         << "[[params.chambers.views]]\nview_id = \"X\"\nkind = \"strip_1d\"\nz_offset_mm = 0.0\n"
         << "angle_deg = " << (ch == 2 ? 180.0 : 0.0)
         << "\nn_channels = 256\npitch_mm = 1.6\noffset_mm = -204.8\n"
         << "[[params.chambers.views]]\nview_id = \"Y\"\nkind = \"strip_1d\"\nz_offset_mm = 0.0\n"
         << "angle_deg = 90.0\nn_channels = 256\npitch_mm = 1.6\noffset_mm = -204.8\n";
  }
  write_file("planar.geometry.cond.toml", geom.str());

  std::ostringstream cmap_ecsv, ped_ecsv, th_ecsv;
  cmap_ecsv
      << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
      << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"mux_idx\"},"
      << "{\"datatype\": \"bool\", \"name\": \"connected\"},"
      << "{\"datatype\": \"int16\", \"name\": \"chamber\"},"
      << "{\"datatype\": \"string\", \"name\": \"view\"},"
      << "{\"datatype\": \"int32\", \"name\": \"channel_idx\"}], "
      << "\"meta\": {\"condition_type\": \"planar.channel_map\", \"format\": \"muon.condition.v1\", "
      << "\"meta\": {\"author\": \"workbench_replay\", \"created_utc\": \"2026-12-22T00:00:00Z\", \"detector_model\": \"shentie\", \"pedigree\": \"COMMISSIONED\"}, "
      << "\"params\": {\"adc_fc_per_lsb\": [0.0047591424, 0.0047591424, 0.0047591424], "
      << "\"adm_count\": 3, \"channels_per_chip\": 128, \"chips_per_adm_list\": [6, 6, 6]}, "
      << "\"schema_id\": \"planar.channel_map.v1\"}}\n"
      << "adm,chip,ch,mux_idx,connected,chamber,view,channel_idx\n";
  ped_ecsv
      << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
      << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
      << "{\"datatype\": \"float64\", \"name\": \"mean_adc\"},"
      << "{\"datatype\": \"float64\", \"name\": \"sigma_adc\"}, "
      << "{\"datatype\": \"string\", \"name\": \"status\"}], "
      << "\"meta\": {\"condition_type\": \"planar.pedestal\", \"format\": \"muon.condition.v1\", "
      << "\"meta\": {\"author\": \"workbench_replay\", \"created_utc\": \"2026-12-22T00:00:00Z\", \"detector_model\": \"shentie\", \"pedigree\": \"COMMISSIONED\"}, "
      << "\"params\": {\"polarity\": \"negative\"}, \"schema_id\": \"planar.pedestal.v1\"}}\n"
      << "adm,chip,ch,mean_adc,sigma_adc,status\n";
  th_ecsv
      << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
      << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
      << "{\"datatype\": \"float64\", \"name\": \"pedestal_mean_adc\"},"
      << "{\"datatype\": \"float64\", \"name\": \"threshold_delta_adc\"},"
      << "{\"datatype\": \"bool\", \"name\": \"masked\"},"
      << "{\"datatype\": \"string\", \"name\": \"mask_reason\"}], "
      << "\"meta\": {\"condition_type\": \"planar.trigger_threshold\", \"format\": \"muon.condition.v1\", "
      << "\"meta\": {\"author\": \"workbench_replay\", \"created_utc\": \"2026-12-22T00:00:00Z\", \"detector_model\": \"shentie\", \"pedigree\": \"COMMISSIONED\"}, "
      << "\"params\": {}, \"schema_id\": \"planar.trigger_threshold.v1\"}}\n"
      << "adm,chip,ch,pedestal_mean_adc,threshold_delta_adc,masked,mask_reason\n";

  for (int adm = 0; adm < 3; ++adm) {
    for (int chip = 0; chip < 6; ++chip) {
      for (int ch = 0; ch < 128; ++ch) {
        const bool is_y = (chip == 0 || chip == 1);
        const bool is_x = (chip == 3 || chip == 4);
        const bool conn = (is_y || is_x);
        const int strip = is_y ? (chip * 128 + ch) : (is_x ? ((chip - 3) * 128 + ch) : -1);
        cmap_ecsv << adm << "," << chip << "," << ch << ",0," << (conn ? "true" : "false") << ","
                  << (conn ? adm : -1) << "," << (is_x ? "X" : (is_y ? "Y" : "")) << "," << strip
                  << "\n";
        ped_ecsv << adm << "," << chip << "," << ch << ",16384.0,20.0,ok\n";
        th_ecsv << adm << "," << chip << "," << ch << ",16384.0,128.0,false,\n";
      }
    }
  }
  write_file("planar.channel_map.cond.ecsv", cmap_ecsv.str());
  write_file("planar.pedestal.cond.ecsv", ped_ecsv.str());
  write_file("planar.trigger_threshold.cond.ecsv", th_ecsv.str());

  muon::conditions::v3::RegisterBuiltinConditionTypes();
  std::string err;
  if (!muon::conditions::v3::ConditionsEditor::InitStore(
          db_path.string(), pkg_dir.string(), "workbench-replay", "workbench_replay", err,
          "standalone")) {
    std::cerr << "EnsureStandaloneReplayConditionsStore failed: " << err << "\n";
    return false;
  }
  return true;
}

std::string MakeDefaultWorkbenchTopologyToml(const std::string& cond_db_path,
                                             std::string_view pipe_name = "T1_standard_muon",
                                             std::string_view cond_set = "LIVE_ONLINE",
                                             std::string_view eval_mode = "step_hold") {
  std::ostringstream oss;
  oss << "[pipeline]\n"
      << "name = \"" << pipe_name << "\"\n"
      << "workers = 1\n"
      << "readout_depot_capacity = 16\n"
      << "event_depot_capacity = 16\n"
      << "max_inflight = 4\n"
      << "metrics = \"physics_hist\"\n\n"
      << "[pipeline.tuning]\n"
      << "signal_polarity = \"negative\"\n"
      << "seed_sn = 3.0\n"
      << "neighbor_sn = 2.0\n"
      << "min_signal_adc = 20.0\n"
      << "max_track_rmse_mm = 3.5\n\n"
      << "[conditions.sources.base]\n"
      << "db = \"" << cond_db_path << "\"\n\n"
      << "[conditions.defaults]\n"
      << "source = \"base\"\n"
      << "set = \"" << cond_set << "\"\n"
      << "eval_mode = \"" << eval_mode << "\"\n"
      << "missing_policy = \"allow_synthetic_defaults\"\n\n"
      << "[[sources]]\n"
      << "id = \"primary\"\n"
      << "kind = \"raw_dat\"\n"
      << "batch_frames = 32\n\n"
      << "[[stages]]\n"
      << "id = \"fx3_framer\"\n"
      << "type = \"Fx3PacketFramer\"\n"
      << "from = [\"primary\"]\n\n"
      << "[[stages]]\n"
      << "id = \"decoder\"\n"
      << "type = \"Adas1128Decoder\"\n"
      << "from = [\"fx3_framer\"]\n\n"
      << "[[stages]]\n"
      << "id = \"ped_sub\"\n"
      << "type = \"PedestalSubtractor\"\n"
      << "from = [\"decoder\"]\n\n"
      << "[[stages]]\n"
      << "id = \"cm_filter\"\n"
      << "type = \"CommonModeFilter\"\n"
      << "from = [\"ped_sub\"]\n\n"
      << "[[stages]]\n"
      << "id = \"gain_norm\"\n"
      << "type = \"GasGainNormalizer\"\n"
      << "from = [\"cm_filter\"]\n\n"
      << "[[stages]]\n"
      << "id = \"zero_suppress\"\n"
      << "type = \"ZeroSuppressor\"\n"
      << "from = [\"gain_norm\"]\n\n"
      << "[[stages]]\n"
      << "id = \"direct_mapper\"\n"
      << "type = \"DirectChannelMapper\"\n"
      << "from = [\"zero_suppress\"]\n\n"
      << "[[stages]]\n"
      << "id = \"strip_cluster\"\n"
      << "type = \"StripClusterFinder\"\n"
      << "from = [\"direct_mapper\"]\n\n"
      << "[[stages]]\n"
      << "id = \"centroid_fitter\"\n"
      << "type = \"ClusterCentroidFitter\"\n"
      << "from = [\"strip_cluster\"]\n\n"
      << "[[stages]]\n"
      << "id = \"event_builder\"\n"
      << "type = \"TriggerEventBuilder\"\n"
      << "from = [\"centroid_fitter\"]\n"
      << "params = { window_triggers = 64, events_per_frame = 8 }\n\n"
      << "[[stages]]\n"
      << "id = \"spacepoint_builder\"\n"
      << "type = \"PlanarSpacePointBuilder\"\n"
      << "from = [\"event_builder\"]\n\n"
      << "[[stages]]\n"
      << "id = \"track_fitter\"\n"
      << "type = \"RansacWeightedTrackFitter\"\n"
      << "from = [\"spacepoint_builder\"]\n\n"
      << "[[stages]]\n"
      << "id = \"site_transform\"\n"
      << "type = \"SiteFrameTransformer\"\n"
      << "from = [\"track_fitter\"]\n\n"
      << "[[outputs]]\n"
      << "id = \"default\"\n"
      << "kind = \"jsonl\"\n"
      << "from = \"site_transform\"\n";
  return oss.str();
}

struct ActiveReplaySession {
  std::string session_id;
  std::string entry_id;
  std::string source_uri;
  std::string conditions_mode{"online_causal"};
  bool has_comparison{false};
  bool include_legacy_ref{false};
  bool loop{false};
  std::uint64_t max_events{0ULL};

  mutable std::mutex mu;
  std::string state{"idle"};  // "idle" | "running" | "paused" | "completed" | "error"
  std::string status_message{};
  double speedup{10.0};
  double progress_pct{0.0};
  std::int64_t start_utc_ms{0};
  std::int64_t end_utc_ms{0};
  std::int64_t virtual_clock_utc_ms{0};
  std::atomic<bool> stop_flag{false};
  std::atomic<bool> paused_flag{false};
  std::atomic<std::uint32_t> pending_step_batches{0U};
  std::atomic<int> seek_target_permille{-1};  // 0..1000 when >= 0

  muon::v1::PipelineMetricsSnapshot final_primary_metrics{};
  muon::v1::PipelineMetricsSnapshot final_comparison_metrics{};
  bool has_legacy_hist{false};
  muon::v1::Histogram1DSnapshot legacy_zenith_hist{};
  std::uint64_t legacy_track_count{0ULL};
  std::vector<muon::v1::ReplayIovMarker> iov_markers{};
  std::vector<muon::v1::ReplayAnomalyMarker> anomaly_markers{};

  std::unique_ptr<muon::backbone::BackboneContext> inproc_ctx;
  std::unique_ptr<muon::backbone::SlabPool> store_a;
  std::unique_ptr<muon::backbone::DataPublisher> pub_a;
  std::unique_ptr<muon::online_pipe::OnlinePipeApp> pipe_a;
  std::unique_ptr<muon::backbone::StateSubscriber> sub_a;

  std::unique_ptr<muon::backbone::SlabPool> store_b;
  std::unique_ptr<muon::backbone::DataPublisher> pub_b;
  std::unique_ptr<muon::online_pipe::OnlinePipeApp> pipe_b;
  std::unique_ptr<muon::backbone::StateSubscriber> sub_b;

  std::thread worker;

  ~ActiveReplaySession() { StopWorker(); }

  void StopWorker() noexcept {
    stop_flag.store(true, std::memory_order_release);
    paused_flag.store(false, std::memory_order_release);
    if (worker.joinable()) {
      worker.join();
    }
    if (sub_a) {
      sub_a->stop();
      sub_a.reset();
    }
    if (sub_b) {
      sub_b->stop();
      sub_b.reset();
    }
    if (pipe_a) {
      pipe_a->Stop();
      pipe_a.reset();
    }
    if (pipe_b) {
      pipe_b->Stop();
      pipe_b.reset();
    }
    if (pub_a) {
      pub_a->stop();
      pub_a.reset();
    }
    store_a.reset();
    if (pub_b) {
      pub_b->stop();
      pub_b.reset();
    }
    store_b.reset();
    if (inproc_ctx) {
      inproc_ctx->shutdown();
      inproc_ctx.reset();
    }
  }

  void FillSnapshot(muon::v1::ReplaySessionSnapshot& out) const {
    out.Clear();
    muon::v1::PipelineMetricsSnapshot live_a;
    bool got_live_a = false;
    muon::v1::PipelineMetricsSnapshot live_b;
    bool got_live_b = false;

    if (pipe_a && pipe_a->is_running()) {
      got_live_a = pipe_a->GetStatusSnapshot(live_a);
    }
    if (has_comparison && pipe_b && pipe_b->is_running()) {
      got_live_b = pipe_b->GetStatusSnapshot(live_b);
    }

    std::lock_guard<std::mutex> lk(mu);
    out.set_session_id(session_id);
    out.set_state(state);
    out.set_status_message(status_message);
    out.set_active_entry_id(entry_id);
    out.set_source_uri(source_uri);
    out.set_conditions_mode(conditions_mode);
    out.set_progress_pct(progress_pct);
    out.set_virtual_clock_utc_ms(virtual_clock_utc_ms);
    out.set_speedup(speedup);

    *out.mutable_primary_metrics() =
        (got_live_a && (live_a.total_events() > final_primary_metrics.total_events() ||
                        (live_a.total_events() == final_primary_metrics.total_events() &&
                         live_a.total_frames() >= final_primary_metrics.total_frames())))
            ? live_a
            : final_primary_metrics;
    if (has_comparison) {
      *out.mutable_comparison_metrics() =
          (got_live_b && (live_b.total_events() > final_comparison_metrics.total_events() ||
                          (live_b.total_events() == final_comparison_metrics.total_events() &&
                           live_b.total_frames() >= final_comparison_metrics.total_frames())))
              ? live_b
              : final_comparison_metrics;
    }
    if (has_legacy_hist) {
      *out.mutable_legacy_zenith_hist() = legacy_zenith_hist;
      out.set_legacy_track_count(legacy_track_count);
    }
    for (const auto& m : iov_markers) {
      *out.add_iov_markers() = m;
    }
    for (const auto& a : anomaly_markers) {
      *out.add_anomaly_markers() = a;
    }
  }
};

}  // namespace

struct WorkbenchReplayService::Impl {
  WorkbenchReplayServiceConfig cfg;
  fs::path scratch_root;
  bool owns_scratch_root{false};
  fs::path fallback_site_dir;

  mutable std::mutex sessions_mu;
  std::map<std::string, std::shared_ptr<ActiveReplaySession>> sessions;
  std::string latest_session_id;
  std::uint64_t next_session_seq{1ULL};

  explicit Impl(WorkbenchReplayServiceConfig c) : cfg(std::move(c)) {
    if (!cfg.scratch_dir.empty()) {
      scratch_root = fs::path(cfg.scratch_dir);
    } else {
      scratch_root =
          fs::path("/tmp") / ("muon_workbench_replay_" + std::to_string(::getpid()));
      owns_scratch_root = true;
    }
    std::error_code ec;
    fs::create_directories(scratch_root, ec);
    fallback_site_dir = scratch_root / "standalone_v3_conditions";
    (void)EnsureStandaloneReplayConditionsStore(fallback_site_dir);
  }

  ~Impl() {
    StopAllSessions();
    if (owns_scratch_root && !scratch_root.empty()) {
      std::error_code ec;
      fs::remove_all(scratch_root, ec);
    }
  }

  void StopAllSessions() noexcept {
    std::vector<std::shared_ptr<ActiveReplaySession>> to_stop;
    {
      std::lock_guard<std::mutex> lk(sessions_mu);
      for (auto& [k, v] : sessions) {
        if (v) to_stop.push_back(v);
      }
      sessions.clear();
      latest_session_id.clear();
    }
    for (auto& s : to_stop) {
      s->StopWorker();
    }
  }

  std::vector<muon::v1::ArchiveRunEntry> ScanCatalogEntries(bool mysql_cfg,
                                                            bool mongo_cfg) const {
    std::vector<muon::v1::ArchiveRunEntry> entries;
    std::error_code ec;

    auto scan_dir = [&](const fs::path& root, std::string_view source_kind) {
      if (root.empty() || !fs::is_directory(root, ec)) {
        return;
      }
      std::vector<fs::path> found_files;
      for (auto it = fs::recursive_directory_iterator(
               root, fs::directory_options::skip_permission_denied, ec);
           !ec && it != fs::recursive_directory_iterator(); it.increment(ec)) {
        if (it->is_regular_file(ec) && IsReplayableRawExtension(it->path())) {
          found_files.push_back(it->path());
          if (found_files.size() >= 1000U) {
            break;
          }
        }
      }
      std::sort(found_files.begin(), found_files.end());

      for (const auto& fpath : found_files) {
        std::string dev_id;
        std::int32_t run_no = 0;
        std::string sess_tag;
        ParseDeviceAndRunFromPath(root, fpath, dev_id, run_no, sess_tag);

        const std::uint64_t sz = fs::file_size(fpath, ec);
        const std::int64_t mtime_ms = FileMtimeUtcMs(fpath);
        const fs::path canon = fs::weakly_canonical(fpath, ec);
        const std::string abs_str = ec ? fpath.string() : canon.string();

        muon::v1::ArchiveRunEntry e;
        e.set_entry_id(std::string(source_kind) + ":" + dev_id + ":" + sess_tag);
        e.set_source_kind(std::string(source_kind));
        e.set_device_id(dev_id);
        e.set_run_id(run_no);
        e.set_session_tag(sess_tag);
        e.set_uri("file://" + abs_str);
        e.set_size_bytes(sz);
        // Estimate start/end window from mtime and byte size (~60 s minimum span).
        const std::int64_t est_dur_ms =
            std::max<std::int64_t>(60000LL, static_cast<std::int64_t>(sz / 512ULL));
        e.set_end_utc_ms(mtime_ms);
        e.set_start_utc_ms(mtime_ms - est_dur_ms);
        e.set_has_mysql_telemetry(mysql_cfg);
        e.set_has_mongodb_legacy_tracks(mongo_cfg || HasColocatedLegacySummary(fpath));
        e.set_description(dev_id + (run_no > 0 ? (" run " + std::to_string(run_no)) : "") + " (" +
                          fpath.extension().string() + ", " +
                          std::to_string((sz + 1023ULL) / 1024ULL) + " KiB)");
        entries.push_back(std::move(e));
      }
    };

    scan_dir(fs::path(cfg.archive_root), "archive_fs");
    for (const auto& extra : cfg.extra_dataset_dirs) {
      scan_dir(fs::path(extra), "local_file");
    }
    return entries;
  }

  std::string EffectiveConditionsDbPath(bool use_standalone_geometry) const {
    if (!use_standalone_geometry && !cfg.conditions_db_path.empty()) {
      std::error_code ec;
      if (fs::is_regular_file(cfg.conditions_db_path, ec)) {
        return cfg.conditions_db_path;
      }
      const fs::path child = fs::path(cfg.conditions_db_path) / "conditions.db";
      if (fs::is_regular_file(child, ec)) {
        return child.string();
      }
    }
    return (fallback_site_dir / "conditions.db").string();
  }
};

WorkbenchReplayService::WorkbenchReplayService(WorkbenchReplayServiceConfig config)
    : impl_(std::make_unique<Impl>(std::move(config))) {}

WorkbenchReplayService::~WorkbenchReplayService() { StopAll(); }

void WorkbenchReplayService::StopAll() noexcept { impl_->StopAllSessions(); }

void WorkbenchReplayService::ListArchiveCatalog(
    const muon::v1::ListArchiveCatalogRequest& req,
    muon::v1::ListArchiveCatalogResponse& resp) const {
  resp.Clear();
  resp.set_archive_root(impl_->cfg.archive_root);

  const bool mysql_cfg = HasNonEmptyEnvVar("MUON_BENCH_MYSQL_HOST");
  const bool mongo_cfg = HasNonEmptyEnvVar("MUON_BENCH_MONGO_URI");
  const bool portal_cfg = HasNonEmptyEnvVar("MUON_BENCH_PORTAL_URL");
  resp.set_mysql_configured(mysql_cfg);
  resp.set_mongodb_configured(mongo_cfg);
  resp.set_portal_configured(portal_cfg);

  const auto all_entries = impl_->ScanCatalogEntries(mysql_cfg, mongo_cfg);
  const std::string dev_filter = ToLowerAscii(req.filter_device_id());
  const std::string query = ToLowerAscii(req.search_query());
  const std::uint32_t limit = (req.limit() > 0U) ? req.limit() : 200U;

  for (const auto& e : all_entries) {
    if (!dev_filter.empty() && ToLowerAscii(e.device_id()).find(dev_filter) == std::string::npos) {
      continue;
    }
    if (!query.empty()) {
      const std::string hay = ToLowerAscii(e.entry_id() + " " + e.device_id() + " " +
                                           e.session_tag() + " " + e.uri() + " " + e.description());
      if (hay.find(query) == std::string::npos) {
        continue;
      }
    }
    *resp.add_entries() = e;
    if (static_cast<std::uint32_t>(resp.entries_size()) >= limit) {
      break;
    }
  }
}

bool IsSafeReplaySessionId(std::string_view sid) noexcept {
  if (sid.empty() || sid.size() > 128U) return false;
  if (sid.front() == '.') return false;
  if (sid.find("..") != std::string_view::npos) return false;
  for (const char ch : sid) {
    const unsigned char u = static_cast<unsigned char>(ch);
    const bool ok = (u >= 'a' && u <= 'z') || (u >= 'A' && u <= 'Z') ||
                    (u >= '0' && u <= '9') || ch == '_' || ch == '-' || ch == '.';
    if (!ok) return false;
  }
  return true;
}

bool IsSubpathInsideRoot(const fs::path& root, const fs::path& child) {
  std::error_code ec;
  const fs::path root_c = fs::weakly_canonical(root, ec);
  if (ec) return false;
  const fs::path child_c = fs::weakly_canonical(child, ec);
  if (ec) return false;
  auto r_it = root_c.begin();
  auto c_it = child_c.begin();
  for (; r_it != root_c.end(); ++r_it, ++c_it) {
    if (r_it->empty()) break;
    if (c_it == child_c.end() || *r_it != *c_it) return false;
  }
  return c_it != child_c.end();
}

void WorkbenchReplayService::StartReplaySession(
    const muon::v1::StartReplaySessionRequest& req,
    muon::v1::ReplaySessionSnapshot& resp) {
  if (!req.session_id().empty() && !IsSafeReplaySessionId(req.session_id())) {
    resp.Clear();
    resp.set_session_id(req.session_id());
    resp.set_state("error");
    resp.set_status_message("Invalid replay session_id: traversal or unsafe characters rejected");
    return;
  }
  auto sess = std::make_shared<ActiveReplaySession>();
  std::uint64_t seq = 0ULL;
  {
    std::lock_guard<std::mutex> lk(impl_->sessions_mu);
    seq = impl_->next_session_seq++;
    sess->session_id =
        !req.session_id().empty() ? req.session_id() : ("wb-replay-" + std::to_string(seq));
    auto prev_it = impl_->sessions.find(sess->session_id);
    if (prev_it != impl_->sessions.end() && prev_it->second) {
      prev_it->second->StopWorker();
    }
  }

  sess->entry_id = req.entry_id();
  sess->conditions_mode =
      (req.conditions_mode() == "offline_bracketed") ? "offline_bracketed" : "online_causal";
  sess->has_comparison = !req.comparison_topology_toml().empty();
  sess->include_legacy_ref = req.include_legacy_mongodb_reference();
  sess->speedup = (req.speedup() > 0.0) ? req.speedup() : 20.0;
  sess->max_events = req.max_events();
  sess->loop = req.loop();
  sess->start_utc_ms = NowUtcMs() - 60000LL;
  sess->end_utc_ms = NowUtcMs();
  sess->virtual_clock_utc_ms = sess->start_utc_ms;

  // Populate timeline IOV markers distinguishing online_causal vs offline_bracketed conditions!
  {
    muon::v1::ReplayIovMarker m1;
    m1.set_start_pct(0.0);
    m1.set_end_pct(100.0);
    m1.set_kind("pedestal");
    m1.set_label(sess->conditions_mode == "offline_bracketed"
                     ? "Pedestal & Threshold IOV (bracketed bidirectional)"
                     : "Pedestal & Threshold IOV (causal forward-only)");
    sess->iov_markers.push_back(std::move(m1));

    muon::v1::ReplayIovMarker m2;
    m2.set_start_pct(0.0);
    m2.set_end_pct(100.0);
    m2.set_kind("gas_gain_env");
    m2.set_label(sess->conditions_mode == "offline_bracketed"
                     ? "GasGainEnv P/T/HV IOV (bracketed spline)"
                     : "GasGainEnv P/T/HV IOV (causal LVC)");
    sess->iov_markers.push_back(std::move(m2));
  }

  // Resolve source bytes (read-only from catalog entry, custom_uri, or synthetic fallback).
  std::vector<std::byte> raw_bytes;
  std::vector<std::pair<std::size_t, std::uint64_t>> chunk_utc_schedule;
  bool using_synthetic = false;
  fs::path resolved_file_path;

  std::string target_uri = req.custom_uri();
  if (target_uri.empty() && !req.entry_id().empty() && req.entry_id() != "synthetic" &&
      req.entry_id() != "synthetic_cosmic") {
    const auto all = impl_->ScanCatalogEntries(false, false);
    for (const auto& e : all) {
      if (e.entry_id() == req.entry_id()) {
        target_uri = e.uri();
        sess->start_utc_ms = e.start_utc_ms();
        sess->end_utc_ms = e.end_utc_ms();
        sess->virtual_clock_utc_ms = sess->start_utc_ms;
        break;
      }
    }
    if (target_uri.empty()) {
      sess->state = "error";
      sess->status_message = "Catalog entry_id not found: " + req.entry_id();
      {
        std::lock_guard<std::mutex> lk(impl_->sessions_mu);
        impl_->sessions[sess->session_id] = sess;
        impl_->latest_session_id = sess->session_id;
      }
      sess->FillSnapshot(resp);
      return;
    }
  }

  if (target_uri.empty() || target_uri == "synthetic://cosmic" || target_uri == "synthetic" ||
      req.entry_id() == "synthetic_cosmic") {
    using_synthetic = true;
    sess->source_uri = "synthetic://cosmic_6plane";
    const std::size_t n_ev =
        (sess->max_events > 0ULL && sess->max_events <= 2000ULL)
            ? static_cast<std::size_t>(sess->max_events)
            : 96U;
    raw_bytes = BuildSyntheticCosmicDatasetBytes(n_ev);
  } else {
    resolved_file_path = fs::path(StripFileUriPrefix(target_uri));
    sess->source_uri = target_uri;
    std::error_code ec;
    bool has_dotdot = false;
    for (const auto& part : resolved_file_path) {
      if (part == "..") {
        has_dotdot = true;
        break;
      }
    }
    const fs::file_status fst = fs::symlink_status(resolved_file_path, ec);
    bool inside_allowed_root = false;
    if (!has_dotdot && !resolved_file_path.empty() && !fs::is_symlink(fst)) {
      if (!impl_->cfg.archive_root.empty() &&
          IsSubpathInsideRoot(fs::path(impl_->cfg.archive_root), resolved_file_path)) {
        inside_allowed_root = true;
      }
      if (!inside_allowed_root) {
        for (const auto& extra_dir : impl_->cfg.extra_dataset_dirs) {
          if (!extra_dir.empty() &&
              IsSubpathInsideRoot(fs::path(extra_dir), resolved_file_path)) {
            inside_allowed_root = true;
            break;
          }
        }
      }
    }
    if (!inside_allowed_root) {
      sess->state = "error";
      sess->status_message = "custom_uri outside allowed replay directories";
      {
        std::lock_guard<std::mutex> lk(impl_->sessions_mu);
        impl_->sessions[sess->session_id] = sess;
        impl_->latest_session_id = sess->session_id;
      }
      sess->FillSnapshot(resp);
      return;
    }
    if (!fs::is_regular_file(resolved_file_path, ec)) {
      sess->state = "error";
      sess->status_message = "Replay file does not exist: " + resolved_file_path.string();
      {
        std::lock_guard<std::mutex> lk(impl_->sessions_mu);
        impl_->sessions[sess->session_id] = sess;
        impl_->latest_session_id = sess->session_id;
      }
      sess->FillSnapshot(resp);
      return;
    }

    const std::string ext = ToLowerAscii(resolved_file_path.extension().string());
    if (ext == ".mcap") {
      muon::io::McapChunkSource msrc(resolved_file_path.string());
      if (!msrc.Open()) {
        sess->state = "error";
        sess->status_message = "Failed to open MCAP file: " + msrc.last_error();
        {
          std::lock_guard<std::mutex> lk(impl_->sessions_mu);
          impl_->sessions[sess->session_id] = sess;
          impl_->latest_session_id = sess->session_id;
        }
        sess->FillSnapshot(resp);
        return;
      }
      muon::preprocess::RawStreamChunk chunk;
      constexpr std::uint64_t kMinEpochUtcNs = 946'684'800'000'000'000ULL;
      std::uint64_t first_chunk_utc_ns = 0ULL;
      std::uint64_t last_chunk_utc_ns = 0ULL;
      while (msrc.Read(chunk, 50) == muon::preprocess::RawReadStatus::kOk) {
        const std::uint64_t chunk_utc_ns =
            (chunk.recorded_mono_ns >= kMinEpochUtcNs)
                ? chunk.recorded_mono_ns
                : ((chunk.observed_mono_ns >= kMinEpochUtcNs) ? chunk.observed_mono_ns : 0ULL);
        if (chunk_utc_ns >= kMinEpochUtcNs) {
          chunk_utc_schedule.emplace_back(raw_bytes.size(), chunk_utc_ns);
          if (first_chunk_utc_ns == 0ULL) first_chunk_utc_ns = chunk_utc_ns;
          last_chunk_utc_ns = chunk_utc_ns;
        }
        const auto* b = reinterpret_cast<const std::byte*>(chunk.bytes.data());
        raw_bytes.insert(raw_bytes.end(), b, b + chunk.bytes.size());
      }
      msrc.Close();
      if (first_chunk_utc_ns >= kMinEpochUtcNs) {
        sess->start_utc_ms = static_cast<std::int64_t>(first_chunk_utc_ns / 1'000'000ULL);
        sess->end_utc_ms = static_cast<std::int64_t>(
            std::max<std::uint64_t>(first_chunk_utc_ns, last_chunk_utc_ns) / 1'000'000ULL);
        sess->virtual_clock_utc_ms = sess->start_utc_ms;
      }
    } else {
      std::ifstream ifs(resolved_file_path, std::ios::binary | std::ios::ate);
      if (!ifs) {
        sess->state = "error";
        sess->status_message = "Failed to open raw file: " + resolved_file_path.string();
        {
          std::lock_guard<std::mutex> lk(impl_->sessions_mu);
          impl_->sessions[sess->session_id] = sess;
          impl_->latest_session_id = sess->session_id;
        }
        sess->FillSnapshot(resp);
        return;
      }
      const auto sz = static_cast<std::size_t>(ifs.tellg());
      raw_bytes.resize(sz);
      ifs.seekg(0, std::ios::beg);
      if (sz > 0U) {
        ifs.read(reinterpret_cast<char*>(raw_bytes.data()), static_cast<std::streamsize>(sz));
      }
    }

    fs::path legacy_json_path;
    if (HasColocatedLegacySummary(resolved_file_path, &legacy_json_path)) {
      sess->has_legacy_hist = LoadLegacyZenithSummaryFile(
          legacy_json_path, sess->legacy_zenith_hist, sess->legacy_track_count);
    }
  }

  if (sess->include_legacy_ref && !sess->has_legacy_hist) {
    SynthesizeCos2LegacyZenithHist(96ULL, sess->legacy_zenith_hist, sess->legacy_track_count);
    sess->has_legacy_hist = true;
  }

  // Spin up isolated zero-port `inproc://` BackboneContext for Pipeline A (+ optional Pipeline B).
  const std::string pfx = "inproc://muon/wb_replay/" + std::to_string(seq);
  const std::string base_db_path = impl_->EffectiveConditionsDbPath(using_synthetic);
  const std::string eff_condition_set =
      req.has_condition_set() && !req.condition_set().empty()
          ? req.condition_set()
          : (sess->conditions_mode == "offline_bracketed" ? "LATEST_RECONCILED" : "LIVE_ONLINE");
  const std::string eff_eval_mode =
      req.has_eval_mode() && !req.eval_mode().empty()
          ? req.eval_mode()
          : (sess->conditions_mode == "offline_bracketed" ? "bracketed_interp" : "step_hold");

  std::string effective_db_for_session = base_db_path;
  std::string overlay_db_path;
  if (req.has_conditions_overlay_patch_toml() && !req.conditions_overlay_patch_toml().empty()) {
    namespace v3 = muon::conditions::v3;
    v3::RegisterBuiltinConditionTypes();
    const fs::path sess_dir = impl_->scratch_root / ("session_" + sess->session_id);
    if (!IsSubpathInsideRoot(impl_->scratch_root, sess_dir)) {
      sess->state = "error";
      sess->status_message = "Invalid replay session_id: escapes scratch root";
      {
        std::lock_guard<std::mutex> lk(impl_->sessions_mu);
        impl_->sessions[sess->session_id] = sess;
        impl_->latest_session_id = sess->session_id;
      }
      sess->FillSnapshot(resp);
      return;
    }
    std::error_code ec;
    fs::create_directories(sess_dir, ec);
    v3::ConditionsPatchSpec patch;
    std::string perr;
    if (!v3::ParseConditionsPatchToml(req.conditions_overlay_patch_toml(), patch, perr)) {
      sess->state = "error";
      sess->status_message = "Invalid conditions_overlay_patch_toml: " + perr;
      {
        std::lock_guard<std::mutex> lk(impl_->sessions_mu);
        impl_->sessions[sess->session_id] = sess;
        impl_->latest_session_id = sess->session_id;
      }
      sess->FillSnapshot(resp);
      return;
    }
    std::unique_ptr<v3::SqliteConditionsStoreV3> base_store;
    if (!v3::SqliteConditionsStoreV3::OpenReadOnly(base_db_path, base_store, perr, true)) {
      sess->state = "error";
      sess->status_message = "Failed to open base conditions.db for isolated overlay: " + perr;
      {
        std::lock_guard<std::mutex> lk(impl_->sessions_mu);
        impl_->sessions[sess->session_id] = sess;
        impl_->latest_session_id = sess->session_id;
      }
      sess->FillSnapshot(resp);
      return;
    }
    const fs::path sess_base_copy = sess_dir / "trial_session_base.cond.db";
    if (!base_store->BackupToFile(sess_base_copy.string(), perr)) {
      sess->state = "error";
      sess->status_message = "Failed to isolate base conditions.db copy: " + perr;
      {
        std::lock_guard<std::mutex> lk(impl_->sessions_mu);
        impl_->sessions[sess->session_id] = sess;
        impl_->latest_session_id = sess->session_id;
      }
      sess->FillSnapshot(resp);
      return;
    }
    v3::PatchPlanReport plan_rep;
    if (!v3::ConditionsEditor::PlanPatch(*base_store, patch, sess_dir.string(), plan_rep, perr,
                                         /*confine_payload_paths_to_base_dir=*/true) ||
        !plan_rep.valid || !plan_rep.errors.empty()) {
      sess->state = "error";
      std::string joined = perr;
      if (!plan_rep.errors.empty()) {
        joined = plan_rep.errors.front();
      }
      sess->status_message = "Confined conditions_overlay_patch_toml rejected: " + joined;
      {
        std::lock_guard<std::mutex> lk(impl_->sessions_mu);
        impl_->sessions[sess->session_id] = sess;
        impl_->latest_session_id = sess->session_id;
      }
      sess->FillSnapshot(resp);
      return;
    }
    std::unique_ptr<v3::SqliteConditionsStoreV3> sess_store;
    std::string promo_id;
    if (!v3::SqliteConditionsStoreV3::OpenWriter(sess_base_copy.string(), sess_store, perr) ||
        !v3::ConditionsEditor::Promote(*sess_store, patch, sess_dir.string(), "", true, promo_id,
                                       perr)) {
      sess->state = "error";
      sess->status_message = "Failed to materialize isolated trial overlay DB: " + perr;
      {
        std::lock_guard<std::mutex> lk(impl_->sessions_mu);
        impl_->sessions[sess->session_id] = sess;
        impl_->latest_session_id = sess->session_id;
      }
      sess->FillSnapshot(resp);
      return;
    }
    sess_store.reset();
    const fs::path ov_file = sess_dir / "trial_overlay.cond.db";
    if (!v3::ConditionsEditor::ApplyOverlay(*base_store, patch, sess_dir.string(),
                                            ov_file.string(), perr,
                                            /*confine_payload_paths_to_base_dir=*/true)) {
      sess->state = "error";
      sess->status_message = "Confined ApplyOverlay failed: " + perr;
      {
        std::lock_guard<std::mutex> lk(impl_->sessions_mu);
        impl_->sessions[sess->session_id] = sess;
        impl_->latest_session_id = sess->session_id;
      }
      sess->FillSnapshot(resp);
      return;
    }
    overlay_db_path = ov_file.string();
    effective_db_for_session = sess_base_copy.string();
  }

  sess->inproc_ctx = std::make_unique<muon::backbone::BackboneContext>(0);

  muon::backbone::DataPublisherOptions popts{};
  popts.pattern = muon::backbone::DataTransportPattern::PushPull;
  popts.sndhwm = 512;

  sess->store_a = std::make_unique<muon::backbone::SlabPool>(64U, 65536U);
  sess->pub_a = std::make_unique<muon::backbone::DataPublisher>(
      *sess->inproc_ctx, *sess->store_a, pfx + "/slab_a", popts);
  sess->pub_a->start();

  // In A/B comparison mode (`has_comparison == true`), keep Pipeline A strictly on the
  // unpatched baseline store/set while applying the trial overlay + condition_set + eval_mode
  // ONLY to Pipeline B. In single-stream mode (`has_comparison == false`), apply the trial
  // overlay directly to Pipeline A.
  const std::string base_condition_set =
      (sess->conditions_mode == "offline_bracketed") ? "LATEST_RECONCILED" : "LIVE_ONLINE";
  const std::string base_eval_mode =
      (sess->conditions_mode == "offline_bracketed") ? "bracketed_interp" : "step_hold";

  muon::online_pipe::OnlinePipeConfig cfg_a{};
  cfg_a.shared_context = sess->inproc_ctx.get();
  cfg_a.conditions_db_dir = sess->has_comparison ? base_db_path : effective_db_for_session;
  cfg_a.allow_replay_conditions_mode = true;
  cfg_a.replay_condition_set = sess->has_comparison ? base_condition_set : eff_condition_set;
  cfg_a.replay_eval_mode = sess->has_comparison ? base_eval_mode : eff_eval_mode;
  if (!sess->has_comparison && !overlay_db_path.empty()) {
    cfg_a.replay_overlay_db_paths.push_back(overlay_db_path);
  }
  cfg_a.pattern = muon::backbone::DataTransportPattern::PushPull;
  cfg_a.stop_on_eos = !sess->loop;
  cfg_a.slab_endpoint = pfx + "/slab_a";
  cfg_a.state_pub_endpoint = pfx + "/state_a";
  cfg_a.rpc_endpoint = pfx + "/rpc_a";
  cfg_a.run_id = sess->session_id + "-A";
  cfg_a.workers = 1U;
  cfg_a.telemetry_period_ms = 50U;
  cfg_a.quiet = true;
  if (!req.primary_topology_toml().empty()) {
    cfg_a.topology_toml = req.primary_topology_toml();
  } else if (!impl_->cfg.default_topology_path.empty()) {
    cfg_a.config_path = impl_->cfg.default_topology_path;
  } else {
    cfg_a.topology_toml = MakeDefaultWorkbenchTopologyToml(
        cfg_a.conditions_db_dir, "Pipeline_A_primary", cfg_a.replay_condition_set,
        cfg_a.replay_eval_mode);
  }

  std::string err_a;
  sess->pipe_a = std::make_unique<muon::online_pipe::OnlinePipeApp>(std::move(cfg_a));
  if (!sess->pipe_a->Start(err_a)) {
    sess->state = "error";
    sess->status_message = "Primary pipeline compile/start failed: " + err_a;
    sess->StopWorker();
    {
      std::lock_guard<std::mutex> lk(impl_->sessions_mu);
      impl_->sessions[sess->session_id] = sess;
      impl_->latest_session_id = sess->session_id;
    }
    sess->FillSnapshot(resp);
    return;
  }

  std::weak_ptr<ActiveReplaySession> sess_weak = sess;
  sess->sub_a = std::make_unique<muon::backbone::StateSubscriber>(*sess->inproc_ctx, pfx + "/state_a");
  sess->sub_a->subscribe("state/pipeline/metrics");
  sess->sub_a->set_handler([sess_weak](std::string_view topic, std::string_view payload) {
    if (topic != "state/pipeline/metrics") return;
    auto sp = sess_weak.lock();
    if (!sp) return;
    muon::v1::PipelineMetricsSnapshot snap;
    if (!muon::backbone::StateSubscriber::parse_proto(payload, snap)) return;
    std::lock_guard<std::mutex> lk(sp->mu);
    if (snap.total_events() > sp->final_primary_metrics.total_events() ||
        (snap.total_events() == sp->final_primary_metrics.total_events() &&
         snap.total_frames() >= sp->final_primary_metrics.total_frames())) {
      sp->final_primary_metrics = std::move(snap);
    }
  });
  sess->sub_a->start();

  if (sess->has_comparison) {
    sess->store_b = std::make_unique<muon::backbone::SlabPool>(64U, 65536U);
    sess->pub_b = std::make_unique<muon::backbone::DataPublisher>(
        *sess->inproc_ctx, *sess->store_b, pfx + "/slab_b", popts);
    sess->pub_b->start();

    muon::online_pipe::OnlinePipeConfig cfg_b{};
    cfg_b.shared_context = sess->inproc_ctx.get();
    cfg_b.conditions_db_dir = effective_db_for_session;
    cfg_b.allow_replay_conditions_mode = true;
    cfg_b.replay_condition_set = eff_condition_set;
    cfg_b.replay_eval_mode = eff_eval_mode;
    if (!overlay_db_path.empty()) {
      cfg_b.replay_overlay_db_paths.push_back(overlay_db_path);
    }
    cfg_b.pattern = muon::backbone::DataTransportPattern::PushPull;
    cfg_b.stop_on_eos = !sess->loop;
    cfg_b.slab_endpoint = pfx + "/slab_b";
    cfg_b.state_pub_endpoint = pfx + "/state_b";
    cfg_b.rpc_endpoint = pfx + "/rpc_b";
    cfg_b.run_id = sess->session_id + "-B";
    cfg_b.workers = 1U;
    cfg_b.telemetry_period_ms = 50U;
    cfg_b.quiet = true;
    cfg_b.topology_toml = req.comparison_topology_toml();

    std::string err_b;
    sess->pipe_b = std::make_unique<muon::online_pipe::OnlinePipeApp>(std::move(cfg_b));
    if (!sess->pipe_b->Start(err_b)) {
      sess->state = "error";
      sess->status_message = "Comparison (Pipeline B) compile/start failed: " + err_b;
      sess->StopWorker();
      {
        std::lock_guard<std::mutex> lk(impl_->sessions_mu);
        impl_->sessions[sess->session_id] = sess;
        impl_->latest_session_id = sess->session_id;
      }
      sess->FillSnapshot(resp);
      return;
    }

    sess->sub_b = std::make_unique<muon::backbone::StateSubscriber>(*sess->inproc_ctx, pfx + "/state_b");
    sess->sub_b->subscribe("state/pipeline/metrics");
    sess->sub_b->set_handler([sess_weak](std::string_view topic, std::string_view payload) {
      if (topic != "state/pipeline/metrics") return;
      auto sp = sess_weak.lock();
      if (!sp) return;
      muon::v1::PipelineMetricsSnapshot snap;
      if (!muon::backbone::StateSubscriber::parse_proto(payload, snap)) return;
      std::lock_guard<std::mutex> lk(sp->mu);
      if (snap.total_events() > sp->final_comparison_metrics.total_events() ||
          (snap.total_events() == sp->final_comparison_metrics.total_events() &&
           snap.total_frames() >= sp->final_comparison_metrics.total_frames())) {
        sp->final_comparison_metrics = std::move(snap);
      }
    });
    sess->sub_b->start();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(20));

  sess->state = "running";
  sess->status_message = sess->has_comparison ? "Side-by-side A/B replay running" : "Replay running";

  {
    std::lock_guard<std::mutex> lk(impl_->sessions_mu);
    impl_->sessions[sess->session_id] = sess;
    impl_->latest_session_id = sess->session_id;
  }

  muon::backbone::StatePublisher* ext_pub = impl_->cfg.shared_state_pub;
  sess->worker = std::thread([sess, bytes = std::move(raw_bytes),
                              utc_sched = std::move(chunk_utc_schedule), ext_pub]() {
    auto wait_pushpull = [](muon::backbone::DataPublisher& pub, muon::backbone::SlabPool& store) {
      for (int i = 0; i < 200; ++i) {
        const auto before = pub.published_count();
        auto s = store.acquire();
        if (s) {
          s.set_size(0U);
          (void)pub.publish(std::move(s), 1U, 0U, 0U, muon::online_pipe::kSlabFlagSync, 0x46583331U);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(3));
        if (pub.published_count() > before) {
          return true;
        }
      }
      return false;
    };

    if (sess->pub_a && sess->store_a) {
      (void)wait_pushpull(*sess->pub_a, *sess->store_a);
    }
    if (sess->has_comparison && sess->pub_b && sess->store_b) {
      (void)wait_pushpull(*sess->pub_b, *sess->store_b);
    }

    auto resolve_chunk_utc_ns = [&](std::size_t byte_off) -> std::uint64_t {
      constexpr std::int64_t kMinEpochUtcMs = 946'684'800'000LL;
      if (!utc_sched.empty()) {
        auto it = std::upper_bound(
            utc_sched.begin(), utc_sched.end(), byte_off,
            [](std::size_t off_val, const std::pair<std::size_t, std::uint64_t>& entry) {
              return off_val < entry.first;
            });
        if (it == utc_sched.begin()) {
          return utc_sched.front().second;
        }
        return std::prev(it)->second;
      }
      if (sess->start_utc_ms >= kMinEpochUtcMs) {
        const double ratio =
            bytes.empty() ? 0.0
                          : std::clamp(static_cast<double>(byte_off) /
                                           static_cast<double>(bytes.size()),
                                       0.0, 1.0);
        const std::int64_t span_ms = std::max<std::int64_t>(0, sess->end_utc_ms - sess->start_utc_ms);
        const std::int64_t interp_ms =
            sess->start_utc_ms + static_cast<std::int64_t>(std::llround(ratio * span_ms));
        return static_cast<std::uint64_t>(interp_ms) * 1'000'000ULL;
      }
      return NowMonoNs();
    };

    auto publish_chunk_to = [&](muon::backbone::DataPublisher& pub, muon::backbone::SlabPool& store,
                                const std::byte* ptr, std::size_t len, std::uint64_t s_no,
                                std::uint64_t ts_ns) {
      while (!sess->stop_flag.load(std::memory_order_acquire)) {
        auto slab = store.acquire();
        if (!slab) {
          std::this_thread::sleep_for(std::chrono::milliseconds(2));
          continue;
        }
        std::memcpy(slab.data(), ptr, len);
        slab.set_size(len);
        if (pub.publish(std::move(slab), 1U, s_no, ts_ns, muon::online_pipe::kSlabFlagNone,
                        0x46583331U)) {
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
      }
    };

    std::size_t off = 0U;
    std::uint64_t slab_no = 1ULL;
    const std::size_t chunk_bytes = 16384U;

    while (!sess->stop_flag.load(std::memory_order_acquire)) {
      const int seek_pm = sess->seek_target_permille.exchange(-1, std::memory_order_acq_rel);
      if (seek_pm >= 0 && !bytes.empty()) {
        const double ratio = std::clamp(static_cast<double>(seek_pm) / 1000.0, 0.0, 1.0);
        off = std::min(bytes.size(),
                       (static_cast<std::size_t>(std::llround(ratio * bytes.size())) / 4U) * 4U);
        std::lock_guard<std::mutex> lk(sess->mu);
        sess->progress_pct = ratio * 100.0;
        sess->virtual_clock_utc_ms =
            sess->start_utc_ms +
            static_cast<std::int64_t>(
                std::llround(ratio * static_cast<double>(sess->end_utc_ms - sess->start_utc_ms)));
      }

      if (sess->paused_flag.load(std::memory_order_acquire)) {
        const std::uint32_t steps = sess->pending_step_batches.load(std::memory_order_acquire);
        if (steps == 0U) {
          std::this_thread::sleep_for(std::chrono::milliseconds(15));
          continue;
        }
        sess->pending_step_batches.fetch_sub(1U, std::memory_order_acq_rel);
      }

      if (off >= bytes.size()) {
        if (sess->loop && !bytes.empty()) {
          off = 0U;
          continue;
        }
        break;
      }

      const std::size_t len = std::min(chunk_bytes, bytes.size() - off);
      const std::uint64_t chunk_ts_ns = resolve_chunk_utc_ns(off);
      publish_chunk_to(*sess->pub_a, *sess->store_a, bytes.data() + off, len, slab_no,
                       chunk_ts_ns);
      if (sess->has_comparison && sess->pub_b && sess->store_b) {
        publish_chunk_to(*sess->pub_b, *sess->store_b, bytes.data() + off, len, slab_no,
                         chunk_ts_ns);
      }
      ++slab_no;
      off += len;

      double cur_spd = 20.0;
      {
        std::lock_guard<std::mutex> lk(sess->mu);
        const double ratio =
            bytes.empty() ? 1.0 : (static_cast<double>(off) / static_cast<double>(bytes.size()));
        sess->progress_pct = std::clamp(ratio * 100.0, 0.0, 100.0);
        sess->virtual_clock_utc_ms =
            sess->start_utc_ms +
            static_cast<std::int64_t>(
                std::llround(ratio * static_cast<double>(sess->end_utc_ms - sess->start_utc_ms)));
        cur_spd = sess->speedup;
      }

      if (sess->max_events > 0ULL && sess->pipe_a) {
        muon::v1::PipelineMetricsSnapshot m;
        if (sess->pipe_a->GetStatusSnapshot(m) && m.total_events() >= sess->max_events) {
          break;
        }
      }

      if (ext_pub != nullptr && ext_pub->is_running() && (slab_no % 4ULL == 0ULL)) {
        muon::v1::ReplaySessionSnapshot ssnap;
        sess->FillSnapshot(ssnap);
        (void)ext_pub->publish_proto("state/workbench_replay/session", ssnap);
        (void)ext_pub->publish_proto("state/pipeline/metrics", ssnap.primary_metrics());
      }

      if (cur_spd > 0.0 && cur_spd < 50.0) {
        const int sleep_ms =
            std::clamp(static_cast<int>(std::round(20.0 / std::max(0.1, cur_spd))), 1, 100);
        std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
      }
    }

    // Send End-Of-Stream slab so TriggerEventBuilder flushes buffered sliding-window events and
    // OnlinePipeApp emits its final drained `pipeline/metrics` snapshot!
    auto publish_eos_to = [&](muon::backbone::DataPublisher& pub, muon::backbone::SlabPool& store,
                              std::uint64_t s_no) {
      for (int tries = 0; tries < 50 && !sess->stop_flag.load(std::memory_order_acquire); ++tries) {
        auto slab = store.acquire();
        if (!slab) {
          std::this_thread::sleep_for(std::chrono::milliseconds(2));
          continue;
        }
        slab.set_size(0U);
        if (pub.publish(std::move(slab), 1U, s_no, NowMonoNs(), muon::online_pipe::kSlabFlagEndOfStream,
                        0x46583331U)) {
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
      }
    };

    if (!sess->stop_flag.load(std::memory_order_acquire) && !sess->loop) {
      if (sess->pub_a && sess->store_a) {
        publish_eos_to(*sess->pub_a, *sess->store_a, slab_no);
      }
      if (sess->has_comparison && sess->pub_b && sess->store_b) {
        publish_eos_to(*sess->pub_b, *sess->store_b, slab_no);
      }
      ++slab_no;
      std::string wait_err_a;
      bool pipe_ok_a = true;
      if (sess->pipe_a) {
        pipe_ok_a = (sess->pipe_a->Wait(wait_err_a) == 0);
      }
      if (sess->has_comparison && sess->pipe_b) {
        std::string wait_err_b;
        if (sess->pipe_b->Wait(wait_err_b) != 0 && pipe_ok_a) {
          pipe_ok_a = false;
          wait_err_a = wait_err_b;
        }
      }
      if (!pipe_ok_a && !wait_err_a.empty()) {
        std::lock_guard<std::mutex> lk(sess->mu);
        sess->state = "error";
        sess->status_message = wait_err_a;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    muon::v1::PipelineMetricsSnapshot ma;
    const bool got_ma = (sess->pipe_a != nullptr) && sess->pipe_a->GetStatusSnapshot(ma);
    muon::v1::PipelineMetricsSnapshot mb;
    const bool got_mb =
        sess->has_comparison && (sess->pipe_b != nullptr) && sess->pipe_b->GetStatusSnapshot(mb);

    {
      std::lock_guard<std::mutex> lk(sess->mu);
      if (got_ma && (ma.total_events() > sess->final_primary_metrics.total_events() ||
                     (ma.total_events() == sess->final_primary_metrics.total_events() &&
                      ma.total_frames() >= sess->final_primary_metrics.total_frames()))) {
        sess->final_primary_metrics = std::move(ma);
      }
      if (sess->has_comparison) {
        if (got_mb && (mb.total_events() > sess->final_comparison_metrics.total_events() ||
                       (mb.total_events() == sess->final_comparison_metrics.total_events() &&
                        mb.total_frames() >= sess->final_comparison_metrics.total_frames()))) {
          sess->final_comparison_metrics = std::move(mb);
        }
        const double trk_a = static_cast<double>(sess->final_primary_metrics.total_tracks());
        const double trk_b = static_cast<double>(sess->final_comparison_metrics.total_tracks());
        if (std::max(trk_a, trk_b) > 0.0 &&
            (std::abs(trk_a - trk_b) / std::max(1.0, std::max(trk_a, trk_b))) > 0.15) {
          muon::v1::ReplayAnomalyMarker anom;
          anom.set_code("AB_TRACK_YIELD_DELTA");
          anom.set_at_pct(sess->progress_pct);
          anom.set_severity("WARN");
          anom.set_message("A/B track count divergence > 15% (A=" +
                           std::to_string(sess->final_primary_metrics.total_tracks()) + ", B=" +
                           std::to_string(sess->final_comparison_metrics.total_tracks()) + ")");
          sess->anomaly_markers.push_back(std::move(anom));
        }
      }
      if (sess->state == "error") {
        // preserve failure status_message from pipeline Wait()
      } else if (!sess->stop_flag.load(std::memory_order_acquire)) {
        sess->progress_pct = 100.0;
        sess->virtual_clock_utc_ms = sess->end_utc_ms;
        sess->state = "completed";
        sess->status_message = sess->has_comparison ? "Side-by-side A/B replay completed"
                                                    : "Replay completed";
      } else if (sess->state != "idle") {
        sess->state = "idle";
        sess->status_message = "Replay stopped";
      }
    }

    if (ext_pub != nullptr && ext_pub->is_running()) {
      muon::v1::ReplaySessionSnapshot ssnap;
      sess->FillSnapshot(ssnap);
      (void)ext_pub->publish_proto("state/workbench_replay/session", ssnap);
      (void)ext_pub->publish_proto("state/pipeline/metrics", ssnap.primary_metrics());
    }
  });

  sess->FillSnapshot(resp);
}

void WorkbenchReplayService::ControlReplaySession(
    const muon::v1::ControlReplaySessionRequest& req,
    muon::v1::ReplaySessionSnapshot& resp) {
  std::shared_ptr<ActiveReplaySession> sess;
  {
    std::lock_guard<std::mutex> lk(impl_->sessions_mu);
    const std::string sid =
        !req.session_id().empty() ? req.session_id() : impl_->latest_session_id;
    const auto it = impl_->sessions.find(sid);
    if (it != impl_->sessions.end()) {
      sess = it->second;
    }
  }
  if (!sess) {
    resp.Clear();
    resp.set_session_id(req.session_id());
    resp.set_state("error");
    resp.set_status_message("Replay session not found");
    return;
  }

  const std::string act = ToLowerAscii(req.action());
  if (act == "pause") {
    sess->paused_flag.store(true, std::memory_order_release);
    std::lock_guard<std::mutex> lk(sess->mu);
    if (sess->state == "running") {
      sess->state = "paused";
      sess->status_message = "Replay paused";
    }
  } else if (act == "resume") {
    sess->paused_flag.store(false, std::memory_order_release);
    std::lock_guard<std::mutex> lk(sess->mu);
    if (sess->state == "paused") {
      sess->state = "running";
      sess->status_message = "Replay resumed";
    }
  } else if (act == "step") {
    sess->paused_flag.store(true, std::memory_order_release);
    const std::uint32_t batches = std::max<std::uint32_t>(1U, req.step_batches());
    sess->pending_step_batches.fetch_add(batches, std::memory_order_acq_rel);
    std::lock_guard<std::mutex> lk(sess->mu);
    if (sess->state == "running") {
      sess->state = "paused";
    }
    sess->status_message = "Stepping " + std::to_string(batches) + " batch(es)";
  } else if (act == "seek") {
    const double pct = std::clamp(req.seek_progress_pct(), 0.0, 100.0);
    sess->seek_target_permille.store(static_cast<int>(std::llround(pct * 10.0)),
                                     std::memory_order_release);
    std::lock_guard<std::mutex> lk(sess->mu);
    sess->progress_pct = pct;
    sess->status_message = "Sought to " + std::to_string(static_cast<int>(std::llround(pct))) + "%";
  } else if (act == "set_speedup") {
    std::lock_guard<std::mutex> lk(sess->mu);
    if (req.speedup() > 0.0) {
      sess->speedup = req.speedup();
      sess->status_message = "Updated speedup";
    }
  } else if (act == "stop") {
    if (sess->pipe_a) {
      std::lock_guard<std::mutex> lk(sess->mu);
      (void)sess->pipe_a->GetStatusSnapshot(sess->final_primary_metrics);
      if (sess->has_comparison && sess->pipe_b) {
        (void)sess->pipe_b->GetStatusSnapshot(sess->final_comparison_metrics);
      }
      sess->state = "idle";
      sess->status_message = "Replay stopped by user";
    }
    sess->StopWorker();
  }

  sess->FillSnapshot(resp);
}

void WorkbenchReplayService::GetReplaySession(
    const muon::v1::GetReplaySessionRequest& req,
    muon::v1::ReplaySessionSnapshot& resp) const {
  std::shared_ptr<ActiveReplaySession> sess;
  {
    std::lock_guard<std::mutex> lk(impl_->sessions_mu);
    const std::string sid =
        !req.session_id().empty() ? req.session_id() : impl_->latest_session_id;
    const auto it = impl_->sessions.find(sid);
    if (it != impl_->sessions.end()) {
      sess = it->second;
    }
  }
  if (!sess) {
    resp.Clear();
    resp.set_session_id(req.session_id());
    resp.set_state("idle");
    resp.set_status_message("No active replay session");
    return;
  }
  sess->FillSnapshot(resp);
}

void RegisterWorkbenchReplayRpcHandlers(muon::backbone::ControlServer& endpoint,
                                        WorkbenchReplayService& service) {
  WorkbenchReplayService* svc_ptr = &service;
  for (const char* svc_name : {"workbench_replay", "muon.v1.WorkbenchReplayService"}) {
    endpoint.register_handler<muon::v1::ListArchiveCatalogRequest,
                              muon::v1::ListArchiveCatalogResponse>(
        svc_name, "ListArchiveCatalog",
        [svc_ptr](const muon::backbone::ControlContext&, const muon::v1::ListArchiveCatalogRequest& req,
                  muon::v1::ListArchiveCatalogResponse& rep) {
          svc_ptr->ListArchiveCatalog(req, rep);
          return muon::backbone::ControlStatus::Ok();
        });
    endpoint.register_handler<muon::v1::StartReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
        svc_name, "StartReplaySession",
        [svc_ptr](const muon::backbone::ControlContext&, const muon::v1::StartReplaySessionRequest& req,
                  muon::v1::ReplaySessionSnapshot& rep) {
          svc_ptr->StartReplaySession(req, rep);
          return muon::backbone::ControlStatus::Ok();
        });
    endpoint
        .register_handler<muon::v1::ControlReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
            svc_name, "ControlReplaySession",
            [svc_ptr](const muon::backbone::ControlContext&, const muon::v1::ControlReplaySessionRequest& req,
                      muon::v1::ReplaySessionSnapshot& rep) {
              svc_ptr->ControlReplaySession(req, rep);
              return muon::backbone::ControlStatus::Ok();
            });
    endpoint.register_handler<muon::v1::GetReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
        svc_name, "GetReplaySession",
        [svc_ptr](const muon::backbone::ControlContext&, const muon::v1::GetReplaySessionRequest& req,
                  muon::v1::ReplaySessionSnapshot& rep) {
          svc_ptr->GetReplaySession(req, rep);
          return muon::backbone::ControlStatus::Ok();
        });
  }
}

}  // namespace muon::workbench_replay
