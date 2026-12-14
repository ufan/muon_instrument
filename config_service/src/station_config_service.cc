#include "muon/config_service/station_config_service.hh"

#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <map>
#include <mutex>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <nlohmann/json.hpp>
#include <toml.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

#include "muon/instrument_core/recipe_components.hh"
#include "muon/instrument_core/types.hh"

#if defined(MUON_CONFIG_SERVICE_HAS_CORE) && MUON_CONFIG_SERVICE_HAS_CORE
#include "muon/calibration/calibration_stages.hh"
#include "muon/conditions/channel_map.hh"
#include "muon/conditions/detector_geometry.hh"
#include "muon/edm/column_schema.hh"
#include "muon/edm/readout_edm.hh"
#include "muon/monitoring/monitoring_stages.hh"
#include "muon/pipeline/pipeline_compiler.hh"
#include "muon/preprocess/preprocess_stages.hh"
#include "muon/recon/recon_stages.hh"
#endif

namespace muon::config_service {

namespace {

namespace fs = std::filesystem;
using Json = nlohmann::json;

std::int64_t NowUtcMs() noexcept {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

std::string ReadTextFileIfExists(const fs::path& p) {
  std::error_code ec;
  if (p.empty() || !fs::is_regular_file(p, ec)) {
    return {};
  }
  std::ifstream ifs(p, std::ios::in | std::ios::binary);
  if (!ifs) {
    return {};
  }
  std::ostringstream oss;
  oss << ifs.rdbuf();
  return oss.str();
}

bool AtomicWriteFile(const fs::path& dst, std::string_view content, std::string& error_out) {
  std::error_code ec;
  const fs::path parent = dst.parent_path();
  if (!parent.empty()) {
    fs::create_directories(parent, ec);
    if (ec) {
      error_out = "failed to create parent directory '" + parent.string() + "': " + ec.message();
      return false;
    }
  }

  static std::uint64_t s_tmp_seq = 0;
  const fs::path tmp =
      parent / (dst.filename().string() + ".tmp." + std::to_string(::getpid()) + "." +
                std::to_string(++s_tmp_seq));
  {
    std::ofstream ofs(tmp, std::ios::out | std::ios::binary | std::ios::trunc);
    if (!ofs) {
      error_out = "failed to open temp file for atomic write: " + tmp.string();
      return false;
    }
    if (!content.empty()) {
      ofs.write(content.data(), static_cast<std::streamsize>(content.size()));
    }
    ofs.flush();
    if (!ofs) {
      error_out = "failed to flush temp file: " + tmp.string();
      std::error_code rm_ec;
      fs::remove(tmp, rm_ec);
      return false;
    }
  }
  fs::rename(tmp, dst, ec);
  if (ec) {
    error_out =
        "failed to atomically rename '" + tmp.string() + "' -> '" + dst.string() + "': " + ec.message();
    std::error_code rm_ec;
    fs::remove(tmp, rm_ec);
    return false;
  }
  return true;
}

void AddDiag(muon::v1::ValidateStationConfigResponse& resp,
             std::string_view severity,
             std::string_view scope,
             std::string_view field_path,
             std::string_view message) {
  auto* d = resp.add_diagnostics();
  d->set_severity(std::string(severity));
  d->set_scope(std::string(scope));
  d->set_field_path(std::string(field_path));
  d->set_message(std::string(message));
}

bool HasValidBackboneEndpointScheme(std::string_view uri) {
  if (uri == "none" || uri == "shared") {
    return true;
  }
  constexpr std::string_view kSchemes[] = {"ipc://", "tcp://", "inproc://"};
  for (const auto sc : kSchemes) {
    if (uri.size() > sc.size() && uri.substr(0, sc.size()) == sc) {
      return true;
    }
  }
  return false;
}

bool HasValidModbusBusScheme(std::string_view uri) {
  constexpr std::string_view kSchemes[] = {"rtu://", "rtu-tcp://", "tcp://", "sim://", "replay://"};
  for (const auto sc : kSchemes) {
    if (uri.size() > sc.size() && uri.substr(0, sc.size()) == sc) {
      return true;
    }
  }
  return false;
}

bool IsValidDomainPresence(std::string_view p) {
  return p == "required" || p == "optional" || p == "disabled" || p == "off" || p == "none";
}

bool IsKnownBuiltinProfile(std::string_view kind, std::string_view profile_id) {
  if (profile_id.empty()) {
    return true;
  }
  if (kind == "pipeline") {
    return profile_id == "T1_standard_muon" || profile_id == "T2_noisy_pedestal_cm" ||
           profile_id == "T9_dut_calibration_bench" || profile_id == "T10_qc_benchmark" ||
           profile_id == "T2_fast_online" || profile_id == "T2_calib_partial" ||
           profile_id == "T3_calibration" || profile_id == "T4_mux_muon" ||
           profile_id == "T5_aux_fused" || profile_id == "T6_alignment" ||
           profile_id == "T7_two_tier_mva" || profile_id == "T8_mixed_detector" ||
           profile_id == "T9_full_dual_wp" || profile_id == "T10_4layer_muon" ||
           profile_id == "T11_dual_working_point_muon" || profile_id == "T12_guarded_mva_muon";
  }
  if (kind == "mva") {
    return profile_id == "balanced" || profile_id == "tight" || profile_id == "high_eff" ||
           profile_id == "analytic_baseline" || profile_id == "dual_working_points";
  }
  if (kind == "qc") {
    return profile_id == "field_target" || profile_id == "universal_field" ||
           profile_id == "open_sky_bench" || profile_id == "underground_science_6p" ||
           profile_id == "telescope_6plane_default" || profile_id == "lab_3sigma_default" ||
           profile_id == "tunnel_quiet" || profile_id == "tunnel_excavating" ||
           profile_id == "dut_calibration_bench" || profile_id == "canary_fast" ||
           profile_id == "mixed_testbench";
  }
  if (kind == "conditions") {
    return profile_id == "default_6plane_conditions";
  }
  if (kind == "deployment_profile") {
    muon::instrument_core::DeploymentProfileDefinition dp;
    return muon::instrument_core::FindBuiltinDeploymentProfile(profile_id, dp);
  }
  if (kind == "recipe") {
    muon::instrument_core::RecipeDefinition rp;
    return muon::instrument_core::FindBuiltinRecipe(profile_id, rp);
  }
  return false;
}

const std::vector<muon::v1::ApprovedProfileEntry>& GetBuiltinApprovedProfiles() {
  static const std::vector<muon::v1::ApprovedProfileEntry> kBuiltins = []() {
    auto make_entry = [](const char* id, const char* kind, const char* label, const char* desc,
                         const char* toml_body) {
      muon::v1::ApprovedProfileEntry e;
      e.set_profile_id(id);
      e.set_kind(kind);
      e.set_label(label);
      e.set_description(desc);
      e.set_content_toml(toml_body);
      e.set_published_utc_ms(0);
      e.set_published_by("builtin");
      return e;
    };

    auto make_pipe_toml = [](const char* name, double seed_sn, double neighbor_sn,
                             double max_rmse_mm) {
      std::ostringstream oss;
      oss << "[pipeline]\n"
          << "name = \"" << name << "\"\n\n"
          << "[conditions]\n"
          << "detector_model = \"shentie\"\n"
          << "signal_polarity = \"negative\"\n"
          << "seed_sn = " << std::fixed << std::setprecision(1) << seed_sn << "\n"
          << "neighbor_sn = " << neighbor_sn << "\n"
          << "min_signal_adc = 20.0\n"
          << "max_track_rmse_mm = " << max_rmse_mm << "\n\n"
          << "[[sources]]\n"
          << "id = \"primary\"\n"
          << "kind = \"raw_dat\"\n"
          << "batch_frames = 64\n\n"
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
          << "from = [\"centroid_fitter\"]\n\n"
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
          << "from = [\"track_fitter\"]\n";
      return oss.str();
    };

    const std::string t1 = make_pipe_toml("T1_standard_muon", 3.0, 2.0, 3.0);
    const std::string t2 = make_pipe_toml("T2_noisy_pedestal_cm", 4.0, 2.5, 2.5);
    const std::string t9 = make_pipe_toml("T9_dut_calibration_bench", 3.0, 2.0, 3.5);
    const std::string t10 = make_pipe_toml("T10_qc_benchmark", 3.0, 2.0, 2.5);

    std::vector<muon::v1::ApprovedProfileEntry> out;
    out.push_back(make_entry(
        "T1_standard_muon", "pipeline", "T1: Standard 6-Plane Muography",
        "Baseline 6-plane Micromegas muography reconstruction DAG", t1.c_str()));
    out.push_back(make_entry(
        "T2_noisy_pedestal_cm", "pipeline", "T2: Noisy Pedestal & Common-Mode",
        "Tightened pedestal subtraction and common-mode suppression for high-EMI environments",
        t2.c_str()));
    out.push_back(make_entry(
        "T9_dut_calibration_bench", "pipeline", "T9: DUT Calibration Bench",
        "Device-under-test calibration and tag-and-probe efficiency topology", t9.c_str()));
    out.push_back(make_entry(
        "T10_qc_benchmark", "pipeline", "T10: Full QC Benchmark",
        "6-plane reconstruction DAG paired with online 9-check Muon::Qc benchmarking",
        t10.c_str()));
    out.push_back(make_entry(
        "field_target", "qc", "Universal Field Target QC",
        "Universal field-deployment QC profile with target object in view (target-invariant efficiency, 2D MIP charge, RMSE & pulls; open-sky cos^2 TVD disabled)",
        "profile_id = \"field_target\"\n"
        "[stats]\nmin_events_qc = 200\nmin_tracks_qc = 80\n"
        "[thresholds]\nmin_plane_balance_ratio = 0.55\nmax_rmse_p90_mm = 2.5\n"
        "min_ontrack_charge_mpv_fc = 15.0\nmax_ontrack_charge_mpv_fc = 180.0\n"
        "[angular]\nenable_angular_tvd_check = false\nmax_angular_tvd_vs_cos2 = 1.0\n"));
    out.push_back(make_entry(
        "open_sky_bench", "qc", "Open-Sky Calibration QC",
        "Open-sky calibration campaign QC profile with cos^2(theta) acceptance check",
        "profile_id = \"open_sky_bench\"\n"
        "[stats]\nmin_events_qc = 200\nmin_tracks_qc = 100\n"
        "[thresholds]\nmin_plane_balance_ratio = 0.55\nmax_rmse_p90_mm = 2.5\n"
        "[angular]\nenable_angular_tvd_check = true\nmax_angular_tvd_vs_cos2 = 0.18\n"));
    out.push_back(make_entry(
        "tunnel_quiet", "qc", "Tunnel Quiet Overburden QC",
        "Underground tunnel quiet-operations QC profile (overburden angular spectrum; cos^2 TVD disabled)",
        "profile_id = \"tunnel_quiet\"\n"
        "[stats]\nmin_events_qc = 100\nmin_tracks_qc = 40\n"
        "[thresholds]\nmin_plane_balance_ratio = 0.55\nmax_rmse_p90_mm = 2.5\n"
        "[angular]\nenable_angular_tvd_check = false\nmax_angular_tvd_vs_cos2 = 1.0\n"));
    out.push_back(make_entry(
        "tunnel_excavating", "qc", "Tunnel Active Excavation QC",
        "Underground tunnel active-excavation QC profile (microphonics/vibration tolerant; cos^2 TVD disabled)",
        "profile_id = \"tunnel_excavating\"\n"
        "[stats]\nmin_events_qc = 100\nmin_tracks_qc = 40\n"
        "[thresholds]\nmin_plane_balance_ratio = 0.50\nmax_rmse_p90_mm = 3.2\n"
        "[angular]\nenable_angular_tvd_check = false\nmax_angular_tvd_vs_cos2 = 1.0\n"));
    out.push_back(make_entry(
        "canary_fast", "qc", "Fast Post-Calib Canary QC",
        "Fast online / post-calibration canary QC profile with low-latency statistical floors",
        "profile_id = \"canary_fast\"\n"
        "[stats]\nmin_events_qc = 50\nmin_tracks_qc = 20\n"
        "[thresholds]\nmin_plane_balance_ratio = 0.50\nmax_rmse_p90_mm = 2.8\n"
        "[angular]\nenable_angular_tvd_check = false\nmax_angular_tvd_vs_cos2 = 1.0\n"));
    out.push_back(make_entry(
        "underground_science_6p", "qc", "Underground Science 6-Plane QC",
        "Underground overburden muography science-readiness QC thresholds (open-sky cos^2 TVD disabled)",
        "profile_id = \"underground_science_6p\"\n"
        "[stats]\nmin_events_qc = 150\nmin_tracks_qc = 80\n"
        "[thresholds]\nmin_plane_balance_ratio = 0.50\nmax_rmse_p90_mm = 2.2\n"
        "[angular]\nenable_angular_tvd_check = false\nmax_angular_tvd_vs_cos2 = 1.0\n"));
    out.push_back(make_entry(
        "default_6plane_conditions", "conditions", "Default 6-Plane Conditions",
        "Baseline 6-plane Micromegas channel map, geometry, and negative strip polarity",
        "[conditions]\n"
        "profile_id = \"default_6plane_conditions\"\n"
        "detector_model = \"shentie\"\n"
        "signal_polarity = \"negative\"\n"
        "seed_sn = 3.0\n"
        "neighbor_sn = 2.0\n"));
    for (const auto& dp : muon::instrument_core::BuiltinDeploymentProfiles()) {
      out.push_back(make_entry(dp.profile_id.c_str(), "deployment_profile", dp.label.c_str(),
                               dp.description.c_str(), dp.content_toml.c_str()));
    }
    for (const auto& rp : muon::instrument_core::BuiltinRecipes()) {
      out.push_back(make_entry(rp.recipe_id.c_str(), "recipe", rp.label.c_str(),
                               rp.description.c_str(), rp.definition_toml.c_str()));
    }
    return out;
  }();
  return kBuiltins;
}

void UpsertApprovedProfileByKindAndId(std::vector<muon::v1::ApprovedProfileEntry>& list,
                                      const muon::v1::ApprovedProfileEntry& entry) {
  if (entry.profile_id().empty()) {
    return;
  }
  for (auto& existing : list) {
    if (existing.kind() == entry.kind() && existing.profile_id() == entry.profile_id()) {
      existing = entry;
      return;
    }
  }
  list.push_back(entry);
}

Json TomlNodeToJson(const toml::node& node);

Json TomlTableToJson(const toml::table& tbl) {
  Json obj = Json::object();
  for (const auto& [k, v] : tbl) {
    obj[std::string(k.str())] = TomlNodeToJson(v);
  }
  return obj;
}

Json TomlArrayToJson(const toml::array& arr) {
  Json out = Json::array();
  for (const auto& elem : arr) {
    out.push_back(TomlNodeToJson(elem));
  }
  return out;
}

Json TomlNodeToJson(const toml::node& node) {
  if (const auto* tbl = node.as_table()) return TomlTableToJson(*tbl);
  if (const auto* arr = node.as_array()) return TomlArrayToJson(*arr);
  if (const auto* s = node.as_string()) return Json(s->get());
  if (const auto* i = node.as_integer()) return Json(static_cast<std::int64_t>(i->get()));
  if (const auto* f = node.as_floating_point()) return Json(f->get());
  if (const auto* b = node.as_boolean()) return Json(b->get());
  return Json(nullptr);
}

std::string FormatTomlNumber(double v) {
  std::ostringstream oss;
  oss << std::setprecision(10) << v;
  std::string s = oss.str();
  if (s.find('.') == std::string::npos && s.find('e') == std::string::npos &&
      s.find('E') == std::string::npos) {
    s += ".0";
  }
  return s;
}

struct PatchedConfigTomls {
  std::string topology_toml;
  std::string device_map_toml;
  std::string gateway_toml;
  bool touched_topology{false};
  bool touched_device_map{false};
  bool touched_gateway{false};
};

std::string CanonDomainKeyForToml(std::string_view key) {
  std::string s(key);
  std::replace(s.begin(), s.end(), '_', '/');
  if (s == "env_internal") return "env/internal";
  if (s == "env_external") return "env/external";
  if (s == "vibration_internal") return "vibration/internal";
  if (s == "vibration_external") return "vibration/external";
  return s;
}

std::string UnderscoreDomainKey(std::string_view key) {
  std::string s(key);
  std::replace(s.begin(), s.end(), '/', '_');
  return s;
}

bool ParseFiniteDoubleStrict(const std::string& v, const std::string& k, double& out, std::string& err) {
  std::size_t pos = 0;
  try {
    out = std::stod(v, &pos);
  } catch (...) {
    err = "site_params['" + k + "'] is not a valid number: " + v;
    return false;
  }
  if (pos != v.size() || !std::isfinite(out)) {
    err = "site_params['" + k + "'] is not a finite number: " + v;
    return false;
  }
  return true;
}

bool ParseInt64Strict(const std::string& v, const std::string& k, long long& out, std::string& err) {
  std::size_t pos = 0;
  try {
    out = std::stoll(v, &pos);
  } catch (...) {
    err = "site_params['" + k + "'] is not a valid integer: " + v;
    return false;
  }
  if (pos != v.size()) {
    err = "site_params['" + k + "'] must be an integer: " + v;
    return false;
  }
  return true;
}

bool ApplySiteParamsToAllTomls(const std::string& base_topo,
                                const std::string& base_dev,
                                const std::string& base_gw,
                                const google::protobuf::Map<std::string, std::string>& site_params,
                                PatchedConfigTomls& out,
                                std::string& err_out) {
  out.topology_toml = base_topo;
  out.device_map_toml = base_dev;
  out.gateway_toml = base_gw;
  if (site_params.empty()) {
    return true;
  }
  try {
    toml::table topo_root = base_topo.empty() ? toml::table{} : toml::parse(base_topo);
    if (base_topo.empty()) {
      topo_root.insert_or_assign("schema_version", 1);
      topo_root.insert_or_assign("machine_id", "muon-station-01");
    }
    toml::table site_tbl;
    if (const auto* existing_site = topo_root["site"].as_table()) {
      site_tbl = *existing_site;
    }
    toml::table storage_tbl;
    if (const auto* existing_st = topo_root["storage"].as_table()) {
      storage_tbl = *existing_st;
    }
    toml::table domains_tbl;
    if (const auto* existing_doms = topo_root["domains"].as_table()) {
      domains_tbl = *existing_doms;
    }
    toml::table devpath_tbl;
    if (const auto* existing_dp = topo_root["device_map"].as_table()) {
      devpath_tbl = *existing_dp;
    }

    toml::table gw_root = base_gw.empty() ? toml::table{} : toml::parse(base_gw);
    if (base_gw.empty()) {
      gw_root.insert_or_assign("schema_version", 1);
    }
    toml::table gw_http_tbl;
    if (const auto* existing_http = gw_root["http"].as_table()) {
      gw_http_tbl = *existing_http;
    }
    toml::table gw_ui_tbl;
    if (const auto* existing_ui = gw_root["ui"].as_table()) {
      gw_ui_tbl = *existing_ui;
    }

    toml::table dev_root = base_dev.empty() ? toml::table{} : toml::parse(base_dev);
    if (base_dev.empty()) {
      dev_root.insert_or_assign("schema_version", 1);
    }

    static const std::set<std::string> kFloatSiteKeys = {
        "origin_lat_deg", "origin_lon_deg",    "origin_height_m", "ring_pitch_m",
        "lever_arm_x_m",  "lever_arm_y_m",     "lever_arm_z_m",   "static_x_m",
        "static_y_m",     "static_z_m",        "static_yaw_deg",  "azimuth_deg",
        "pitch_deg",      "roll_deg",          "target_distance_m",
    };
    static const std::set<std::string> kIntSiteKeys = {"geometry_epoch_id"};

    std::string twin_tag;
    std::string twin_url;
    bool has_twin_tag = false;
    bool has_twin_url = false;

    for (const auto& [k, v] : site_params) {
      if (k == "machine_id") {
        topo_root.insert_or_assign("machine_id", v);
        out.touched_topology = true;
        continue;
      }
      if (k == "site_origin_id") {
        topo_root.insert_or_assign("site_origin_id", v);
        site_tbl.insert_or_assign("site_origin_id", v);
        out.touched_topology = true;
        continue;
      }
      if (k.rfind("storage.", 0U) == 0U) {
        const std::string sub = k.substr(8U);
        if (sub == "mcap_root_dir") {
          storage_tbl.insert_or_assign("mcap_root_dir", v);
        } else if (sub == "low_disk_warn_gb" || sub == "low_disk_stop_gb" ||
                   sub == "ring_buffer_max_gb" || sub == "ring_max_gb") {
          double dv = 0.0;
          if (!ParseFiniteDoubleStrict(v, k, dv, err_out)) return false;
          if ((sub == "low_disk_warn_gb" || sub == "low_disk_stop_gb") && dv <= 0.0) {
            err_out = "site_params['" + k + "'] must be > 0";
            return false;
          }
          if (dv < 0.0) {
            err_out = "site_params['" + k + "'] must be >= 0";
            return false;
          }
          storage_tbl.insert_or_assign(sub, dv);
          if (sub == "ring_buffer_max_gb") storage_tbl.insert_or_assign("ring_max_gb", dv);
        } else if (sub == "retention_hours") {
          double dv = 0.0;
          if (!ParseFiniteDoubleStrict(v, k, dv, err_out)) return false;
          if (dv < 0.0) {
            err_out = "site_params['" + k + "'] must be >= 0";
            return false;
          }
          storage_tbl.insert_or_assign("retention_hours", dv);
        } else {
          storage_tbl.insert_or_assign(sub, v);
        }
        out.touched_topology = true;
        continue;
      }
      if (k.rfind("domain_presence.", 0U) == 0U) {
        if (v != "required" && v != "optional" && v != "disabled") {
          err_out = "site_params['" + k + "'] must be required|optional|disabled (got '" + v + "')";
          return false;
        }
        const std::string raw_dom = k.substr(16U);
        const std::string canon_dom = CanonDomainKeyForToml(raw_dom);
        const std::string under_dom = UnderscoreDomainKey(canon_dom);
        std::string target_key = canon_dom;
        if (!domains_tbl.contains(canon_dom) && domains_tbl.contains(under_dom)) {
          target_key = under_dom;
        }
        if (const auto* dt = domains_tbl[target_key].as_table()) {
          toml::table updated = *dt;
          updated.insert_or_assign("presence", v);
          domains_tbl.insert_or_assign(target_key, std::move(updated));
        } else if (domains_tbl[target_key].is_string()) {
          domains_tbl.insert_or_assign(target_key, v);
        } else {
          toml::table created;
          created.insert_or_assign("presence", v);
          domains_tbl.insert_or_assign(target_key, std::move(created));
        }
        out.touched_topology = true;
        continue;
      }
      if (k.rfind("gateway.", 0U) == 0U) {
        const std::string sub = k.substr(8U);
        if (sub == "bind_host") {
          gw_http_tbl.insert_or_assign("bind_host", v);
        } else if (sub == "http_port" || sub == "bind_port") {
          long long iv = 0;
          if (!ParseInt64Strict(v, k, iv, err_out) || iv < 1 || iv > 65535) {
            if (err_out.empty()) err_out = "site_params['" + k + "'] must be in [1, 65535]";
            return false;
          }
          gw_http_tbl.insert_or_assign("bind_port", static_cast<std::int64_t>(iv));
        } else if (sub == "cors_allowed_origin") {
          gw_http_tbl.insert_or_assign("cors_allowed_origin", v);
        } else if (sub == "default_app") {
          gw_ui_tbl.insert_or_assign("default_app", v);
        } else if (sub == "twin_plugin_tag") {
          twin_tag = v;
          has_twin_tag = true;
        } else if (sub == "twin_plugin_url") {
          twin_url = v;
          has_twin_url = true;
        } else {
          gw_http_tbl.insert_or_assign(sub, v);
        }
        out.touched_gateway = true;
        continue;
      }
      if (k.rfind("device_map.", 0U) == 0U) {
        const std::string sub = k.substr(11U);
        if (sub == "machine_id") {
          dev_root.insert_or_assign("machine_id", v);
          out.touched_device_map = true;
        } else if (sub == "path") {
          devpath_tbl.insert_or_assign("path", v);
          out.touched_topology = true;
        } else if (sub == "devices_json") {
          Json parsed = Json::parse(v, nullptr, false);
          if (!parsed.is_array()) {
            err_out = "site_params['device_map.devices_json'] must be a JSON array";
            return false;
          }
          toml::table buses_tbl;
          if (const auto* eb = dev_root["buses"].as_table()) {
            buses_tbl = *eb;
          }
          toml::array devs_arr;
          for (const auto& item : parsed) {
            if (!item.is_object()) continue;
            const std::string bid = item.value("bus_id", std::string{});
            const std::string buri = item.value("bus_uri", std::string{});
            if (!bid.empty() && !buri.empty()) {
              toml::table bt;
              if (const auto* ebt = buses_tbl[bid].as_table()) bt = *ebt;
              bt.insert_or_assign("uri", buri);
              buses_tbl.insert_or_assign(bid, std::move(bt));
            }
            toml::table dt;
            dt.insert_or_assign("component_id", item.value("component_id", std::string{}));
            dt.insert_or_assign("domain_instance", item.value("domain_instance", std::string{}));
            dt.insert_or_assign("bus_id", bid);
            dt.insert_or_assign("unit_id", static_cast<std::int64_t>(item.value("unit_id", 1)));
            dt.insert_or_assign("driver_model", item.value("driver_model", std::string{}));
            if (item.contains("poll_ms")) {
              dt.insert_or_assign("poll_ms", static_cast<std::int64_t>(item.value("poll_ms", 500)));
            }
            devs_arr.push_back(std::move(dt));
          }
          dev_root.insert_or_assign("buses", std::move(buses_tbl));
          dev_root.insert_or_assign("devices", std::move(devs_arr));
          out.touched_device_map = true;
        }
        continue;
      }

      out.touched_topology = true;
      if (kFloatSiteKeys.count(k) > 0U) {
        double dv = 0.0;
        if (!ParseFiniteDoubleStrict(v, k, dv, err_out)) return false;
        (void)FormatTomlNumber(dv);
        site_tbl.insert_or_assign(k, dv);
      } else if (kIntSiteKeys.count(k) > 0U) {
        long long iv = 0;
        if (!ParseInt64Strict(v, k, iv, err_out) || iv < 0) {
          if (err_out.empty()) err_out = "site_params['" + k + "'] must be a non-negative integer";
          return false;
        }
        site_tbl.insert_or_assign(k, static_cast<std::int64_t>(iv));
      } else {
        site_tbl.insert_or_assign(k, v);
      }
    }

    if (out.touched_topology) {
      if (!site_tbl.empty()) topo_root.insert_or_assign("site", std::move(site_tbl));
      if (!storage_tbl.empty()) topo_root.insert_or_assign("storage", std::move(storage_tbl));
      if (!domains_tbl.empty()) topo_root.insert_or_assign("domains", std::move(domains_tbl));
      if (!devpath_tbl.empty()) topo_root.insert_or_assign("device_map", std::move(devpath_tbl));
      std::ostringstream oss;
      oss << topo_root << "\n";
      out.topology_toml = oss.str();
    }
    if (out.touched_gateway) {
      if (has_twin_tag || has_twin_url) {
        if (!twin_tag.empty() && !twin_url.empty()) {
          toml::array arr;
          toml::table entry;
          entry.insert_or_assign("tag", twin_tag);
          entry.insert_or_assign("module_url", twin_url);
          entry.insert_or_assign("label", twin_tag);
          arr.push_back(std::move(entry));
          gw_ui_tbl.insert_or_assign("twin_plugins", std::move(arr));
        } else if (has_twin_tag && has_twin_url && twin_tag.empty() && twin_url.empty()) {
          gw_ui_tbl.insert_or_assign("twin_plugins", toml::array{});
        }
      }
      if (!gw_http_tbl.empty()) gw_root.insert_or_assign("http", std::move(gw_http_tbl));
      if (!gw_ui_tbl.empty()) gw_root.insert_or_assign("ui", std::move(gw_ui_tbl));
      std::ostringstream oss;
      oss << gw_root << "\n";
      out.gateway_toml = oss.str();
    }
    if (out.touched_device_map) {
      std::ostringstream oss;
      oss << dev_root << "\n";
      out.device_map_toml = oss.str();
    }
    return true;
  } catch (const std::exception& ex) {
    err_out = std::string("failed to merge site_params: ") + ex.what();
    return false;
  }
}

void ExtractSiteParamsFromConfigTomls(const std::string& topo_toml,
                                       const std::string& dev_toml,
                                       const std::string& gw_toml,
                                       std::string& station_id_out,
                                       google::protobuf::Map<std::string, std::string>& site_out) {
  if (!topo_toml.empty()) {
    try {
      const toml::table root = toml::parse(topo_toml);
      if (const auto* mid = root["machine_id"].as_string()) {
        if (!mid->get().empty()) {
          station_id_out = mid->get();
        }
      }
      if (const auto* sid = root["site_origin_id"].as_string()) {
        site_out["site_origin_id"] = sid->get();
      }
      if (const auto* st = root["site"].as_table()) {
        for (const auto& [k, v] : *st) {
          const std::string key(k.str());
          if (const auto* s = v.as_string()) {
            site_out[key] = s->get();
          } else if (const auto* i = v.as_integer()) {
            site_out[key] = std::to_string(i->get());
          } else if (const auto* f = v.as_floating_point()) {
            site_out[key] = FormatTomlNumber(f->get());
          } else if (const auto* b = v.as_boolean()) {
            site_out[key] = b->get() ? "true" : "false";
          }
        }
      }
      if (const auto* stg = root["storage"].as_table()) {
        for (const auto& [k, v] : *stg) {
          const std::string key = "storage." + std::string(k.str());
          if (const auto* s = v.as_string()) {
            site_out[key] = s->get();
          } else if (const auto* i = v.as_integer()) {
            site_out[key] = std::to_string(i->get());
          } else if (const auto* f = v.as_floating_point()) {
            site_out[key] = FormatTomlNumber(f->get());
          } else if (const auto* b = v.as_boolean()) {
            site_out[key] = b->get() ? "true" : "false";
          }
        }
      }
      if (const auto* doms = root["domains"].as_table()) {
        for (const auto& [dk, dv] : *doms) {
          const std::string dkey = "domain_presence." + UnderscoreDomainKey(dk.str());
          if (const auto* ps = dv.as_string()) {
            site_out[dkey] = ps->get();
          } else if (const auto* dt = dv.as_table()) {
            if (const auto* pnode = (*dt)["presence"].as_string()) {
              site_out[dkey] = pnode->get();
            }
          }
        }
      }
      if (const auto* dm = root["device_map"].as_table()) {
        if (const auto* p = (*dm)["path"].as_string()) {
          site_out["device_map.path"] = p->get();
        }
      }
    } catch (...) {
    }
  }
  if (!gw_toml.empty()) {
    try {
      const toml::table gw = toml::parse(gw_toml);
      if (const auto* http = gw["http"].as_table()) {
        if (const auto* bh = (*http)["bind_host"].as_string()) {
          site_out["gateway.bind_host"] = bh->get();
        }
        if (const auto* bp = (*http)["bind_port"].as_integer()) {
          site_out["gateway.http_port"] = std::to_string(bp->get());
          site_out["gateway.bind_port"] = std::to_string(bp->get());
        }
        if (const auto* co = (*http)["cors_allowed_origin"].as_string()) {
          site_out["gateway.cors_allowed_origin"] = co->get();
        }
      }
      if (const auto* ui = gw["ui"].as_table()) {
        if (const auto* da = (*ui)["default_app"].as_string()) {
          site_out["gateway.default_app"] = da->get();
        }
        if (const auto* tp = (*ui)["twin_plugins"].as_array(); tp && !tp->empty()) {
          if (const auto* first = (*tp)[0].as_table()) {
            if (const auto* t = (*first)["tag"].as_string()) {
              site_out["gateway.twin_plugin_tag"] = t->get();
            }
            if (const auto* u = (*first)["module_url"].as_string()) {
              site_out["gateway.twin_plugin_url"] = u->get();
            }
          }
        }
      }
    } catch (...) {
    }
  }
  if (!dev_toml.empty()) {
    try {
      const toml::table dev = toml::parse(dev_toml);
      if (const auto* mid = dev["machine_id"].as_string()) {
        site_out["device_map.machine_id"] = mid->get();
      }
    } catch (...) {
    }
  }
}

/// Checks whether a gateway.toml update changes ONLY safe UI metadata (`[ui]` / `[metadata]`)
/// while leaving `[http]`, `[backbone]`, `[auth]`, and all transport/RPC bindings untouched.
bool IsGatewayChangeSafeUiMetadataOnly(const std::string& old_gateway_toml,
                                       const std::string& new_gateway_toml) {
  if (old_gateway_toml == new_gateway_toml) {
    return true;
  }
  try {
    const toml::table old_tbl =
        old_gateway_toml.empty() ? toml::table{} : toml::parse(old_gateway_toml);
    const toml::table new_tbl =
        new_gateway_toml.empty() ? toml::table{} : toml::parse(new_gateway_toml);
    Json old_j = TomlTableToJson(old_tbl);
    Json new_j = TomlTableToJson(new_tbl);
    old_j.erase("ui");
    new_j.erase("ui");
    old_j.erase("metadata");
    new_j.erase("metadata");
    return old_j == new_j;
  } catch (...) {
    return false;
  }
}

/// Checks whether a station_topology.toml update changes ONLY safe UI/display metadata (`[ui]` /
/// `[metadata]`) while leaving `machine_id`, `[site]`, `[safety]`, `[domains]`, and `[backbone]`
/// untouched.
bool IsTopologyChangeSafeUiMetadataOnly(const std::string& old_topo_toml,
                                        const std::string& new_topo_toml) {
  if (old_topo_toml == new_topo_toml) {
    return true;
  }
  try {
    const toml::table old_tbl = old_topo_toml.empty() ? toml::table{} : toml::parse(old_topo_toml);
    const toml::table new_tbl = new_topo_toml.empty() ? toml::table{} : toml::parse(new_topo_toml);
    Json old_j = TomlTableToJson(old_tbl);
    Json new_j = TomlTableToJson(new_tbl);
    old_j.erase("ui");
    new_j.erase("ui");
    old_j.erase("metadata");
    new_j.erase("metadata");
    return old_j == new_j;
  } catch (...) {
    return false;
  }
}

#if defined(MUON_CONFIG_SERVICE_HAS_CORE) && MUON_CONFIG_SERVICE_HAS_CORE
void EnsureCoreStagesRegisteredOnce() {
  static std::once_flag s_once;
  std::call_once(s_once, []() {
    muon::edm::RegisterBuiltinEdmColumns();
    muon::preprocess::RegisterPreprocessStages();
    muon::recon::RegisterReconStages();
    muon::calibration::RegisterCalibrationStages();
    muon::monitoring::RegisterMonitoringStages();
    muon::pipeline::PipelineCompiler::RegisterSourceSchemaReader(
        "raw_dat",
        [](const muon::pipeline::SourceSpec& spec, muon::edm::BatchSchema& schema,
           std::string& err) -> bool {
          const std::string tag = spec.column_tag.empty() ? "raw.bytes" : spec.column_tag;
          return schema.DeclareColumn(tag, muon::edm::RawBytesSlice::kTypeName, spec.id, &err) !=
                 muon::edm::kInvalidSlotId;
        });
    muon::pipeline::PipelineCompiler::RegisterSourceSchemaReader(
        "mcap",
        [](const muon::pipeline::SourceSpec& spec, muon::edm::BatchSchema& schema,
           std::string& err) -> bool {
          const std::string tag = spec.column_tag.empty() ? "raw.bytes" : spec.column_tag;
          return schema.DeclareColumn(tag, muon::edm::RawBytesSlice::kTypeName, spec.id, &err) !=
                 muon::edm::kInvalidSlotId;
        });
  });
}

std::shared_ptr<const muon::conditions::ChannelMap> BuildFallbackSyntheticChannelMap() {
  static std::shared_ptr<const muon::conditions::ChannelMap> s_cached = []() {
    muon::conditions::ChannelMapMeta meta{};
    meta.schema_version = 1;
    meta.map_id = "synthetic_6plane_shentie";
    meta.detector_model = "shentie";
    meta.site_id = "bench";
    meta.layer_count = 3U;
    meta.adm_count = 3U;
    meta.chips_per_adm = 4U;
    meta.channels_per_chip = 128U;

    std::vector<muon::conditions::ChannelMappingEntry> entries;
    entries.reserve(3U * 4U * 128U);
    for (std::uint8_t adm = 0; adm < 3U; ++adm) {
      for (std::uint8_t chip = 0; chip < 4U; ++chip) {
        for (std::uint8_t ch = 0; ch < 128U; ++ch) {
          muon::conditions::ChannelMappingEntry e{};
          e.adm = adm;
          e.chip = chip;
          e.ch = ch;
          e.connected = true;
          e.layer = static_cast<std::int8_t>(adm);
          e.axis = (chip < 2U) ? 'X' : 'Y';
          e.strip = static_cast<std::int16_t>((chip % 2U) * 128U + ch);
          entries.push_back(e);
        }
      }
    }
    meta.mapped_count = static_cast<std::uint32_t>(entries.size());
    meta.unconnected_count = 0U;

    auto cmap = std::make_shared<muon::conditions::ChannelMap>();
    std::string err;
    if (!muon::conditions::ChannelMap::Build(std::move(meta), std::move(entries), *cmap, err)) {
      return std::shared_ptr<const muon::conditions::ChannelMap>{};
    }
    return std::shared_ptr<const muon::conditions::ChannelMap>(std::move(cmap));
  }();
  return s_cached;
}

bool ValidatePipelineProfileViaCore(std::string_view content_toml,
                                    const std::string& base_dir,
                                    std::string& error_out) {
  EnsureCoreStagesRegisteredOnce();
  muon::pipeline::PipelineConfig pcfg{};
  if (!muon::pipeline::LoadPipelineConfigFromTomlString(content_toml, base_dir, pcfg, error_out)) {
    return false;
  }
  if (pcfg.sources.empty()) {
    muon::pipeline::SourceSpec src{};
    src.id = "primary";
    src.kind = "raw_dat";
    src.batch_frames = 64U;
    pcfg.sources.push_back(std::move(src));
  }
  for (auto& s : pcfg.sources) {
    if (s.kind.empty()) {
      s.kind = "raw_dat";
    }
  }
  muon::pipeline::CompileOptions copts{};
  copts.override_workers = 1U;
  // Provide an in-memory fallback ConditionsBundle when relative legacy/config paths are absent.
  std::error_code ec;
  const bool site_dir_exists =
      !pcfg.conditions.site_config_dir.empty() &&
      (fs::is_directory(pcfg.conditions.site_config_dir, ec) ||
       (!base_dir.empty() &&
        fs::is_directory(fs::path(base_dir) / pcfg.conditions.site_config_dir, ec)));
  if (!site_dir_exists && !pcfg.conditions.channel_map) {
    muon::pipeline::ConditionsBundle fallback = pcfg.conditions;
    fallback.site_config_dir.clear();
    fallback.channel_map = BuildFallbackSyntheticChannelMap();
    fallback.geometry = std::make_shared<const muon::conditions::DetectorGeometry>(
        muon::conditions::DetectorGeometry::MakeDefaultShentie());
    copts.override_conditions = std::move(fallback);
  }

  std::unique_ptr<muon::pipeline::CompiledPipeline> compiled;
  return muon::pipeline::PipelineCompiler::Compile(pcfg, copts, compiled, error_out);
}
#endif

}  // namespace

struct StationConfigService::Impl {
  mutable std::mutex mu;
  StationConfigServiceOptions opts;

  fs::path config_dir;
  fs::path topology_file;
  fs::path device_map_file;
  fs::path gateway_file;
  fs::path approved_profiles_file;
  fs::path state_meta_file;
  fs::path revisions_dir;

  std::string current_revision_id{"rev-0000-initial"};
  std::string active_pipeline_profile{"T1_standard_muon"};
  std::string active_mva_working_point{"balanced"};
  std::string active_qc_profile{"field_target"};
  std::string active_deployment_profile{"field_tbm"};
  std::string active_recipe{"continuous_campaign"};
  std::uint64_t next_rev_seq{1};

  std::vector<muon::v1::ApprovedProfileEntry> approved_profiles;
  std::vector<muon::v1::ConfigRevisionEntry> history;

  explicit Impl(StationConfigServiceOptions o) : opts(std::move(o)) {
    if (!opts.config_dir.empty()) {
      config_dir = fs::path(opts.config_dir);
    } else if (!opts.topology_path.empty()) {
      config_dir = fs::path(opts.topology_path).parent_path();
    } else if (!opts.device_map_path.empty()) {
      config_dir = fs::path(opts.device_map_path).parent_path();
    } else {
      config_dir = fs::path("/tmp/muon_station_config_" + std::to_string(::getpid()));
    }
    opts.config_dir = config_dir.string();

    topology_file = !opts.topology_path.empty() ? fs::path(opts.topology_path)
                                                : (config_dir / "station_topology.toml");
    device_map_file = !opts.device_map_path.empty() ? fs::path(opts.device_map_path)
                                                    : (config_dir / "device_map.toml");
    gateway_file = !opts.gateway_path.empty() ? fs::path(opts.gateway_path)
                                              : (config_dir / "gateway.toml");
    approved_profiles_file = config_dir / "approved_profiles.json";
    revisions_dir = config_dir / ".revisions";
    state_meta_file = revisions_dir / "index.json";

    LoadPersistedCatalogAndHistoryLocked();
  }

  void LoadPersistedCatalogAndHistoryLocked() {
    // Load approved_profiles.json (read-only; never creates files during startup).
    const std::string prof_text = ReadTextFileIfExists(approved_profiles_file);
    if (!prof_text.empty()) {
      const Json j = Json::parse(prof_text, nullptr, false);
      if (!j.is_discarded()) {
        const Json* arr = nullptr;
        if (j.is_array()) {
          arr = &j;
        } else if (j.is_object() && j.contains("profiles") && j["profiles"].is_array()) {
          arr = &j["profiles"];
          if (j.contains("active_pipeline_profile") && j["active_pipeline_profile"].is_string()) {
            active_pipeline_profile = j["active_pipeline_profile"].get<std::string>();
          }
          if (j.contains("active_mva_working_point") &&
              j["active_mva_working_point"].is_string()) {
            active_mva_working_point = j["active_mva_working_point"].get<std::string>();
          }
          if (j.contains("active_qc_profile") && j["active_qc_profile"].is_string()) {
            active_qc_profile = j["active_qc_profile"].get<std::string>();
          }
          if (j.contains("active_deployment_profile") &&
              j["active_deployment_profile"].is_string()) {
            active_deployment_profile = j["active_deployment_profile"].get<std::string>();
          }
          if (j.contains("active_recipe") && j["active_recipe"].is_string()) {
            active_recipe = j["active_recipe"].get<std::string>();
          }
        }
        if (arr != nullptr) {
          approved_profiles.clear();
          for (const auto& item : *arr) {
            if (!item.is_object()) continue;
            muon::v1::ApprovedProfileEntry p;
            p.set_profile_id(item.value("profile_id", ""));
            p.set_kind(item.value("kind", ""));
            p.set_label(item.value("label", ""));
            p.set_description(item.value("description", ""));
            p.set_content_toml(item.value("content_toml", ""));
            p.set_published_utc_ms(item.value("published_utc_ms", std::int64_t{0}));
            p.set_published_by(item.value("published_by", ""));
            if (!p.profile_id().empty()) {
              UpsertApprovedProfileByKindAndId(approved_profiles, p);
            }
          }
        }
      }
    }

    // Load .revisions/index.json if present.
    const std::string idx_text = ReadTextFileIfExists(state_meta_file);
    if (!idx_text.empty()) {
      const Json j = Json::parse(idx_text, nullptr, false);
      if (j.is_object()) {
        current_revision_id = j.value("current_revision_id", current_revision_id);
        active_pipeline_profile = j.value("active_pipeline_profile", active_pipeline_profile);
        active_mva_working_point = j.value("active_mva_working_point", active_mva_working_point);
        active_qc_profile = j.value("active_qc_profile", active_qc_profile);
        active_deployment_profile =
            j.value("active_deployment_profile", active_deployment_profile);
        active_recipe = j.value("active_recipe", active_recipe);
        next_rev_seq = j.value("next_rev_seq", next_rev_seq);
        if (j.contains("history") && j["history"].is_array()) {
          history.clear();
          for (const auto& hj : j["history"]) {
            if (!hj.is_object()) continue;
            muon::v1::ConfigRevisionEntry e;
            e.set_revision_id(hj.value("revision_id", ""));
            e.set_created_utc_ms(hj.value("created_utc_ms", std::int64_t{0}));
            e.set_author(hj.value("author", ""));
            e.set_summary(hj.value("summary", ""));
            if (hj.contains("scopes_changed") && hj["scopes_changed"].is_array()) {
              for (const auto& sc : hj["scopes_changed"]) {
                if (sc.is_string()) e.add_scopes_changed(sc.get<std::string>());
              }
            }
            if (!e.revision_id().empty()) {
              history.push_back(std::move(e));
            }
          }
        }
      }
    }
  }

  bool PersistApprovedProfilesLocked(std::string& err_out) {
    Json arr = Json::array();
    for (const auto& p : approved_profiles) {
      arr.push_back({
          {"profile_id", p.profile_id()},
          {"kind", p.kind()},
          {"label", p.label()},
          {"description", p.description()},
          {"content_toml", p.content_toml()},
          {"published_utc_ms", p.published_utc_ms()},
          {"published_by", p.published_by()},
      });
    }
    Json root = {
        {"active_pipeline_profile", active_pipeline_profile},
        {"active_mva_working_point", active_mva_working_point},
        {"active_qc_profile", active_qc_profile},
        {"active_deployment_profile", active_deployment_profile},
        {"active_recipe", active_recipe},
        {"profiles", std::move(arr)},
    };
    return AtomicWriteFile(approved_profiles_file, root.dump(2) + "\n", err_out);
  }

  bool PersistRevisionIndexLocked(std::string& err_out) {
    Json harr = Json::array();
    for (const auto& h : history) {
      Json sc = Json::array();
      for (const auto& s : h.scopes_changed()) sc.push_back(s);
      harr.push_back({
          {"revision_id", h.revision_id()},
          {"created_utc_ms", h.created_utc_ms()},
          {"author", h.author()},
          {"summary", h.summary()},
          {"scopes_changed", std::move(sc)},
      });
    }
    Json root = {
        {"current_revision_id", current_revision_id},
        {"active_pipeline_profile", active_pipeline_profile},
        {"active_mva_working_point", active_mva_working_point},
        {"active_qc_profile", active_qc_profile},
        {"active_deployment_profile", active_deployment_profile},
        {"active_recipe", active_recipe},
        {"next_rev_seq", next_rev_seq},
        {"history", std::move(harr)},
    };
    return AtomicWriteFile(state_meta_file, root.dump(2) + "\n", err_out);
  }

  bool WriteRevisionBundleLocked(const std::string& rev_id,
                                 const std::string& topo_toml,
                                 const std::string& dev_toml,
                                 const std::string& gw_toml,
                                 const std::string& pipe_prof,
                                 const std::string& mva_wp,
                                 const std::string& qc_prof,
                                 const std::string& dep_prof,
                                 const std::string& recipe_id,
                                 std::string& err_out) {
    const fs::path rdir = revisions_dir / rev_id;
    std::error_code ec;
    fs::create_directories(rdir, ec);
    if (ec) {
      err_out = "failed to create revision directory '" + rdir.string() + "': " + ec.message();
      return false;
    }
    if (!topo_toml.empty() &&
        !AtomicWriteFile(rdir / "station_topology.toml", topo_toml, err_out)) {
      return false;
    }
    if (!dev_toml.empty() && !AtomicWriteFile(rdir / "device_map.toml", dev_toml, err_out)) {
      return false;
    }
    if (!gw_toml.empty() && !AtomicWriteFile(rdir / "gateway.toml", gw_toml, err_out)) {
      return false;
    }
    Json meta = {
        {"revision_id", rev_id},
        {"has_topology", !topo_toml.empty()},
        {"has_device_map", !dev_toml.empty()},
        {"has_gateway", !gw_toml.empty()},
        {"active_pipeline_profile", pipe_prof},
        {"active_mva_working_point", mva_wp},
        {"active_qc_profile", qc_prof},
        {"active_deployment_profile", dep_prof},
        {"active_recipe", recipe_id},
    };
    return AtomicWriteFile(rdir / "meta.json", meta.dump(2) + "\n", err_out);
  }

  muon::v1::ConfigSafetyLock EvaluateSafetyLock() const {
    if (opts.safety_lock_callback) {
      muon::v1::ConfigSafetyLock lk = opts.safety_lock_callback();
      const bool should_lock = lk.locked() || lk.daq_active() || (std::abs(lk.max_hv_abs_v()) > 50.0);
      lk.set_locked(should_lock);
      if (std::abs(lk.max_hv_abs_v()) > 50.0) {
        lk.set_hv_active(true);
      }
      if (should_lock && lk.reason().empty()) {
        if (lk.daq_active() && std::abs(lk.max_hv_abs_v()) > 50.0) {
          lk.set_reason("Live safety lock active: DAQ running and |HV| > 50 V");
        } else if (lk.daq_active()) {
          lk.set_reason("Live safety lock active: DAQ acquisition running");
        } else {
          lk.set_reason("Live safety lock active: |HV| exceeds 50 V threshold");
        }
      }
      return lk;
    }
    muon::v1::ConfigSafetyLock unlocked{};
    unlocked.set_locked(false);
    unlocked.set_reason("idle");
    return unlocked;
  }

  bool IsApprovedOrBuiltinProfileLocked(std::string_view kind, std::string_view id) const {
    if (id.empty() || IsKnownBuiltinProfile(kind, id)) {
      return true;
    }
    for (const auto& p : approved_profiles) {
      if (p.profile_id() == id &&
          (p.kind() == kind || (kind == "mva" && p.kind() == "operating"))) {
        return true;
      }
    }
    return false;
  }

  void BuildSnapshotLocked(bool include_raw_toml,
                           bool include_history,
                           muon::v1::StationConfigSnapshot& out) const {
    out.Clear();
    const std::string topo_toml = ReadTextFileIfExists(topology_file);
    const std::string dev_toml = ReadTextFileIfExists(device_map_file);
    const std::string gw_toml = ReadTextFileIfExists(gateway_file);

    std::string station_id = opts.default_station_id;
    ExtractSiteParamsFromConfigTomls(topo_toml, dev_toml, gw_toml, station_id,
                                     *out.mutable_site_params());
    if (station_id == opts.default_station_id && !dev_toml.empty()) {
      try {
        const toml::table dt = toml::parse(dev_toml);
        if (const auto* mid = dt["machine_id"].as_string()) {
          if (!mid->get().empty()) station_id = mid->get();
        }
      } catch (...) {
      }
    }

    out.set_station_id(station_id);
    out.set_revision_id(current_revision_id);
    if (include_raw_toml) {
      out.set_station_topology_toml(topo_toml);
      out.set_device_map_toml(dev_toml);
      out.set_gateway_toml(gw_toml);
    }
    out.set_active_pipeline_profile(active_pipeline_profile);
    out.set_active_mva_working_point(active_mva_working_point);
    out.set_active_qc_profile(active_qc_profile);
    out.set_active_deployment_profile(active_deployment_profile);
    out.set_active_recipe(active_recipe);

    std::vector<muon::v1::ApprovedProfileEntry> effective_profiles = GetBuiltinApprovedProfiles();
    for (const auto& p : approved_profiles) {
      UpsertApprovedProfileByKindAndId(effective_profiles, p);
    }
    for (const auto& p : effective_profiles) {
      *out.add_approved_profiles() = p;
    }
    if (include_history) {
      for (const auto& h : history) {
        *out.add_history() = h;
      }
    }
    *out.mutable_safety_lock() = EvaluateSafetyLock();
  }

  void ValidateLocked(const muon::v1::ValidateStationConfigRequest& req,
                      muon::v1::ValidateStationConfigResponse& resp,
                      PatchedConfigTomls* merged_out = nullptr) const {
    resp.Clear();

    const std::string disk_topo = ReadTextFileIfExists(topology_file);
    const std::string disk_dev = ReadTextFileIfExists(device_map_file);
    const std::string disk_gw = ReadTextFileIfExists(gateway_file);

    std::string eff_topo = req.has_station_topology_toml() ? req.station_topology_toml() : disk_topo;
    std::string eff_dev = req.has_device_map_toml() ? req.device_map_toml() : disk_dev;
    std::string eff_gw = req.has_gateway_toml() ? req.gateway_toml() : disk_gw;
    PatchedConfigTomls patched{};
    if (!req.site_params().empty()) {
      std::string merge_err;
      if (!ApplySiteParamsToAllTomls(eff_topo, eff_dev, eff_gw, req.site_params(), patched,
                                     merge_err)) {
        AddDiag(resp, "ERROR", "site_params", "site", merge_err);
      } else {
        eff_topo = patched.topology_toml;
        eff_dev = patched.device_map_toml;
        eff_gw = patched.gateway_toml;
      }
    }
    if (merged_out != nullptr) {
      patched.topology_toml = eff_topo;
      patched.device_map_toml = eff_dev;
      patched.gateway_toml = eff_gw;
      *merged_out = patched;
    }

    const std::string eff_pipe =
        req.has_active_pipeline_profile() ? req.active_pipeline_profile() : active_pipeline_profile;
    const std::string eff_mva = req.has_active_mva_working_point() ? req.active_mva_working_point()
                                                                   : active_mva_working_point;
    const std::string eff_qc =
        req.has_active_qc_profile() ? req.active_qc_profile() : active_qc_profile;
    const std::string eff_dep = req.has_active_deployment_profile()
                                    ? req.active_deployment_profile()
                                    : active_deployment_profile;
    const std::string eff_rec =
        req.has_active_recipe() ? req.active_recipe() : active_recipe;

    // Track changed scopes accurately.
    if ((req.has_station_topology_toml() || patched.touched_topology) && eff_topo != disk_topo) {
      resp.add_changed_scopes("station_topology");
    }
    if (!req.site_params().empty()) {
      resp.add_changed_scopes("site_params");
    }
    if ((req.has_device_map_toml() || patched.touched_device_map) && eff_dev != disk_dev) {
      resp.add_changed_scopes("device_map");
    }
    if ((req.has_gateway_toml() || patched.touched_gateway) && eff_gw != disk_gw) {
      resp.add_changed_scopes("gateway");
    }
    if (req.has_active_pipeline_profile() && eff_pipe != active_pipeline_profile) {
      resp.add_changed_scopes("active_pipeline_profile");
    }
    if (req.has_active_mva_working_point() && eff_mva != active_mva_working_point) {
      resp.add_changed_scopes("active_mva_working_point");
    }
    if (req.has_active_qc_profile() && eff_qc != active_qc_profile) {
      resp.add_changed_scopes("active_qc_profile");
    }
    if (req.has_active_deployment_profile() && eff_dep != active_deployment_profile) {
      resp.add_changed_scopes("active_deployment_profile");
    }
    if (req.has_active_recipe() && eff_rec != active_recipe) {
      resp.add_changed_scopes("active_recipe");
    }

    std::string topo_machine_id;
    std::set<std::string> required_slowctrl_domains;

    // 1. Validate station_topology.toml
    if (req.has_station_topology_toml() || !eff_topo.empty()) {
      if (eff_topo.empty()) {
        AddDiag(resp, "ERROR", "station_topology", "root", "station_topology.toml cannot be empty");
      } else {
        try {
          const toml::table root = toml::parse(eff_topo);
          const auto* sv = root["schema_version"].as_integer();
          if (sv == nullptr || sv->get() != 1) {
            AddDiag(resp, "ERROR", "station_topology", "schema_version",
                    "station_topology.toml must declare integer schema_version = 1");
          }
          const auto* mid = root["machine_id"].as_string();
          if (mid == nullptr || mid->get().empty()) {
            AddDiag(resp, "ERROR", "station_topology", "machine_id",
                    "station_topology.toml must declare non-empty string machine_id");
          } else {
            topo_machine_id = mid->get();
          }

          if (const auto* site = root["site"].as_table()) {
            auto check_range = [&](const char* key, double lo, double hi) {
              double val = 0.0;
              bool has = false;
              if (const auto* f = (*site)[key].as_floating_point()) {
                val = f->get();
                has = true;
              } else if (const auto* i = (*site)[key].as_integer()) {
                val = static_cast<double>(i->get());
                has = true;
              } else if ((*site)[key]) {
                AddDiag(resp, "ERROR", "station_topology", std::string("site.") + key,
                        std::string("site.") + key + " must be numeric");
                return;
              }
              if (has && (val < lo || val > hi || !std::isfinite(val))) {
                AddDiag(resp, "ERROR", "station_topology", std::string("site.") + key,
                        std::string("site.") + key + " out of valid range [" +
                            FormatTomlNumber(lo) + ", " + FormatTomlNumber(hi) + "]");
              }
            };
            check_range("origin_lat_deg", -90.0, 90.0);
            check_range("origin_lon_deg", -180.0, 180.0);
            check_range("ring_pitch_m", 0.0, 1000.0);
          }

          if (const auto* sf = root["safety"].as_table()) {
            if (const auto* ts = (*sf)["time_source"].as_string()) {
              if (ts->get() != "live" && ts->get() != "replay") {
                AddDiag(resp, "ERROR", "station_topology", "safety.time_source",
                        "safety.time_source must be 'live' or 'replay'");
              }
            }
          }

          if (const auto* st = root["station"].as_table()) {
            for (const char* ek : {"rpc_endpoint", "state_endpoint"}) {
              if (const auto* ep = (*st)[ek].as_string()) {
                if (!ep->get().empty() && !HasValidBackboneEndpointScheme(ep->get())) {
                  AddDiag(resp, "ERROR", "station_topology", std::string("station.") + ek,
                          "invalid Backbone endpoint URI scheme: " + ep->get());
                }
              }
            }
          }

          if (const auto* doms = root["domains"].as_table()) {
            static const std::set<std::string> kSlowCtrlNames = {
                "lv",           "hv",           "gas",          "env/internal",
                "env_internal", "env/external", "env_external", "vibration/internal",
                "vibration_internal", "vibration/external", "vibration_external", "pose",
            };
            for (const auto& [dk, dv] : *doms) {
              const std::string dname(dk.str());
              const std::string fprefix = "domains." + dname;
              if (const auto* ps = dv.as_string()) {
                if (!IsValidDomainPresence(ps->get())) {
                  AddDiag(resp, "ERROR", "station_topology", fprefix,
                          "invalid domain presence '" + ps->get() +
                              "' (expected required|optional|disabled)");
                }
                continue;
              }
              const auto* dt = dv.as_table();
              if (dt == nullptr) {
                AddDiag(resp, "ERROR", "station_topology", fprefix,
                        "domain entry must be a table or presence string");
                continue;
              }
              std::string presence = "optional";
              if (const auto* pnode = (*dt)["presence"].as_string()) {
                presence = pnode->get();
                if (!IsValidDomainPresence(presence)) {
                  AddDiag(resp, "ERROR", "station_topology", fprefix + ".presence",
                          "invalid domain presence '" + presence + "'");
                }
              }
              if (presence == "required" && kSlowCtrlNames.count(dname) > 0U) {
                std::string canon = dname;
                std::replace(canon.begin(), canon.end(), '_', '/');
                required_slowctrl_domains.insert(canon);
              }
              for (const char* ek : {"rpc_endpoint", "state_endpoint", "url"}) {
                if (const auto* ep = (*dt)[ek].as_string()) {
                  if (!ep->get().empty() && !HasValidBackboneEndpointScheme(ep->get())) {
                    AddDiag(resp, "ERROR", "station_topology", fprefix + "." + ek,
                            "invalid Backbone endpoint URI scheme: " + ep->get());
                  }
                }
              }
            }
          }
        } catch (const std::exception& ex) {
          AddDiag(resp, "ERROR", "station_topology", "syntax",
                  std::string("TOML syntax error in station_topology.toml: ") + ex.what());
        }
      }
    }

    // 2. Validate device_map.toml
    if (req.has_device_map_toml() || !eff_dev.empty()) {
      if (eff_dev.empty()) {
        AddDiag(resp, "ERROR", "device_map", "root", "device_map.toml cannot be empty");
      } else {
        try {
          const toml::table root = toml::parse(eff_dev);
          const auto* sv = root["schema_version"].as_integer();
          if (sv == nullptr || sv->get() != 1) {
            AddDiag(resp, "ERROR", "device_map", "schema_version",
                    "device_map.toml must declare integer schema_version = 1");
          }
          const auto* mid = root["machine_id"].as_string();
          if (mid == nullptr || mid->get().empty()) {
            AddDiag(resp, "ERROR", "device_map", "machine_id",
                    "device_map.toml must declare non-empty string machine_id");
          } else if (!topo_machine_id.empty() && mid->get() != topo_machine_id) {
            AddDiag(resp, "WARN", "device_map", "machine_id",
                    "device_map.toml machine_id ('" + mid->get() +
                        "') differs from station_topology.toml ('" + topo_machine_id + "')");
          }

          std::set<std::string> defined_buses;
          const auto* buses = root["buses"].as_table();
          if (buses == nullptr || buses->empty()) {
            AddDiag(resp, "ERROR", "device_map", "buses",
                    "device_map.toml must define at least one bus under [buses.<id>]");
          } else {
            for (const auto& [bk, bv] : *buses) {
              const std::string bid(bk.str());
              const auto* bt = bv.as_table();
              if (bt == nullptr) {
                AddDiag(resp, "ERROR", "device_map", "buses." + bid, "bus entry must be a table");
                continue;
              }
              defined_buses.insert(bid);
              const auto* uri = (*bt)["uri"].as_string();
              if (uri == nullptr || uri->get().empty()) {
                AddDiag(resp, "ERROR", "device_map", "buses." + bid + ".uri",
                        "bus '" + bid + "' missing required string uri");
              } else if (!HasValidModbusBusScheme(uri->get())) {
                AddDiag(resp, "ERROR", "device_map", "buses." + bid + ".uri",
                        "bus '" + bid + "' has unsupported URI scheme: " + uri->get());
              }
              const bool shared = (*bt)["shared"].value_or(false);
              if (const auto* mux = (*bt)["mux_listen_uri"].as_string()) {
                if (!mux->get().empty() && mux->get().rfind("tcp://", 0U) != 0U) {
                  AddDiag(resp, "ERROR", "device_map", "buses." + bid + ".mux_listen_uri",
                          "mux_listen_uri must use tcp:// scheme");
                }
              } else if (shared) {
                AddDiag(resp, "WARN", "device_map", "buses." + bid + ".mux_listen_uri",
                        "shared bus '" + bid + "' has no mux_listen_uri for muon_mbusd");
              }
            }
          }

          const auto* devs = root["devices"].as_array();
          if (devs == nullptr) {
            AddDiag(resp, "ERROR", "device_map", "devices",
                    "device_map.toml missing [[devices]] array");
          } else {
            std::set<std::string> seen_components;
            std::set<std::pair<std::string, std::int64_t>> seen_bus_units;
            std::set<std::string> mapped_domains;
            int idx = 0;
            for (const auto& dnode : *devs) {
              const std::string pfx = "devices[" + std::to_string(idx++) + "]";
              const auto* dt = dnode.as_table();
              if (dt == nullptr) {
                AddDiag(resp, "ERROR", "device_map", pfx, "device entry must be a table");
                continue;
              }
              const auto* cid = (*dt)["component_id"].as_string();
              const auto* dom = (*dt)["domain_instance"].as_string();
              const auto* bid = (*dt)["bus_id"].as_string();
              const auto* uid = (*dt)["unit_id"].as_integer();
              const auto* drv = (*dt)["driver_model"].as_string();
              if (!cid || cid->get().empty()) {
                AddDiag(resp, "ERROR", "device_map", pfx + ".component_id",
                        "missing non-empty component_id");
              } else if (!seen_components.insert(cid->get()).second) {
                AddDiag(resp, "ERROR", "device_map", pfx + ".component_id",
                        "duplicate component_id '" + cid->get() + "'");
              }
              if (!dom || dom->get().empty()) {
                AddDiag(resp, "ERROR", "device_map", pfx + ".domain_instance",
                        "missing non-empty domain_instance");
              } else {
                mapped_domains.insert(dom->get());
              }
              if (!bid || bid->get().empty()) {
                AddDiag(resp, "ERROR", "device_map", pfx + ".bus_id", "missing non-empty bus_id");
              } else if (defined_buses.count(bid->get()) == 0U) {
                AddDiag(resp, "ERROR", "device_map", pfx + ".bus_id",
                        "references undefined bus_id '" + bid->get() + "'");
              }
              if (!uid || uid->get() < 1 || uid->get() > 247) {
                AddDiag(resp, "ERROR", "device_map", pfx + ".unit_id",
                        "unit_id must be an integer in [1, 247]");
              } else if (bid && !bid->get().empty() &&
                         !seen_bus_units.insert({bid->get(), uid->get()}).second) {
                AddDiag(resp, "ERROR", "device_map", pfx + ".unit_id",
                        "duplicate slave unit_id " + std::to_string(uid->get()) + " on bus '" +
                            bid->get() + "'");
              }
              if (!drv || drv->get().empty()) {
                AddDiag(resp, "ERROR", "device_map", pfx + ".driver_model",
                        "missing non-empty driver_model");
              }
            }
            for (const auto& req_dom : required_slowctrl_domains) {
              if (mapped_domains.count(req_dom) == 0U) {
                AddDiag(resp, "WARN", "device_map", "devices",
                        "required topology domain '" + req_dom +
                            "' has no device binding in device_map.toml");
              }
            }
          }
        } catch (const std::exception& ex) {
          AddDiag(resp, "ERROR", "device_map", "syntax",
                  std::string("TOML syntax error in device_map.toml: ") + ex.what());
        }
      }
    }

    // 3. Validate gateway.toml (optional)
    if ((req.has_gateway_toml() || patched.touched_gateway) && !eff_gw.empty()) {
      try {
        const toml::table root = toml::parse(eff_gw);
        if (const auto* http = root["http"].as_table()) {
          if (const auto* port = (*http)["bind_port"].as_integer()) {
            if (port->get() < 1 || port->get() > 65535) {
              AddDiag(resp, "ERROR", "gateway", "http.bind_port",
                      "http.bind_port must be in [1, 65535]");
            }
          }
        }
        if (const auto* bb = root["backbone"].as_table()) {
          if (const auto* se = (*bb)["state_endpoints"].as_array()) {
            int i = 0;
            for (const auto& elem : *se) {
              const auto* s = elem.as_string();
              if (!s || !HasValidBackboneEndpointScheme(s->get())) {
                AddDiag(resp, "ERROR", "gateway",
                        "backbone.state_endpoints[" + std::to_string(i) + "]",
                        "invalid Backbone StateBus endpoint URI");
              }
              ++i;
            }
          }
          if (const auto* rpcs = (*bb)["rpc_endpoints"].as_table()) {
            for (const auto& [rk, rv] : *rpcs) {
              const auto* s = rv.as_string();
              if (!s || !HasValidBackboneEndpointScheme(s->get())) {
                AddDiag(resp, "ERROR", "gateway",
                        "backbone.rpc_endpoints." + std::string(rk.str()),
                        "invalid Backbone RPC endpoint URI");
              }
            }
          }
        }
        if (const auto* ui = root["ui"].as_table()) {
          static const std::set<std::string> kAllowedApps = {
              "monitor",  "operator", "workbench", "lab",
              "daq",      "slowctrl", "qc",        "ops",
              "replay",   "lab-desktop",
          };
          if (const auto* da = (*ui)["default_app"].as_string()) {
            if (!da->get().empty() && kAllowedApps.count(da->get()) == 0U) {
              AddDiag(resp, "ERROR", "gateway", "ui.default_app",
                      "unknown UI surface '" + da->get() + "'");
            }
          }
        }
      } catch (const std::exception& ex) {
        AddDiag(resp, "ERROR", "gateway", "syntax",
                std::string("TOML syntax error in gateway.toml: ") + ex.what());
      }
    }

    // 4. Validate approved profile references
    if (!IsApprovedOrBuiltinProfileLocked("pipeline", eff_pipe)) {
      AddDiag(resp, "ERROR", "approved_profiles", "active_pipeline_profile",
              "pipeline profile '" + eff_pipe + "' is not in the approved catalog");
    }
    if (!IsApprovedOrBuiltinProfileLocked("mva", eff_mva)) {
      AddDiag(resp, "ERROR", "approved_profiles", "active_mva_working_point",
              "MVA working point '" + eff_mva + "' is not in the approved catalog");
    }
    if (!IsApprovedOrBuiltinProfileLocked("qc", eff_qc)) {
      AddDiag(resp, "ERROR", "approved_profiles", "active_qc_profile",
              "QC profile '" + eff_qc + "' is not in the approved catalog");
    }
    if (!IsApprovedOrBuiltinProfileLocked("deployment_profile", eff_dep)) {
      AddDiag(resp, "ERROR", "approved_profiles", "active_deployment_profile",
              "Deployment profile '" + eff_dep + "' is not in the approved catalog");
    }
    if (!IsApprovedOrBuiltinProfileLocked("recipe", eff_rec)) {
      AddDiag(resp, "ERROR", "approved_profiles", "active_recipe",
              "Recipe '" + eff_rec + "' is not in the approved catalog");
    }

    bool has_error = false;
    for (const auto& d : resp.diagnostics()) {
      if (d.severity() == "ERROR") {
        has_error = true;
        break;
      }
    }
    resp.set_valid(!has_error);
  }
};

StationConfigService::StationConfigService(StationConfigServiceOptions options)
    : impl_(std::make_unique<Impl>(std::move(options))) {}

StationConfigService::~StationConfigService() = default;

const std::string& StationConfigService::config_dir() const noexcept {
  return impl_->opts.config_dir;
}

void StationConfigService::SetSafetyLockCallback(std::function<muon::v1::ConfigSafetyLock()> cb) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->opts.safety_lock_callback = std::move(cb);
}

void StationConfigService::SetProfileAppliedCallback(
    std::function<void(const std::string&, const std::string&, const std::string&)> cb) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->opts.profile_applied_callback = std::move(cb);
}

void StationConfigService::SetProfilePublishedCallback(
    std::function<void(const muon::v1::ApprovedProfileEntry&)> cb) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->opts.profile_published_callback = std::move(cb);
}

std::vector<muon::v1::ApprovedProfileEntry> StationConfigService::ListApprovedProfiles() const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  return impl_->approved_profiles;
}

void StationConfigService::GetStationConfig(const muon::v1::GetStationConfigRequest& req,
                                            muon::v1::StationConfigSnapshot& resp) const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->BuildSnapshotLocked(req.include_raw_toml(), req.include_history(), resp);
}

void StationConfigService::ValidateStationConfig(
    const muon::v1::ValidateStationConfigRequest& req,
    muon::v1::ValidateStationConfigResponse& resp) const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->ValidateLocked(req, resp, nullptr);
}

void StationConfigService::ApplyStationConfig(const muon::v1::ApplyStationConfigRequest& req,
                                              muon::v1::ApplyStationConfigResponse& resp) {
  std::function<void(const std::string&, const std::string&, const std::string&)> prof_cb;
  std::string applied_dep;
  std::string applied_rec;
  const std::string applied_author = req.author().empty() ? "operator" : req.author();
  {
    std::lock_guard<std::mutex> lk(impl_->mu);
    resp.Clear();

    PatchedConfigTomls patched{};
    impl_->ValidateLocked(req.staged(), *resp.mutable_validation(), &patched);
    if (!resp.validation().valid()) {
      resp.set_ok(false);
      std::string first_err = "Configuration validation failed";
      for (const auto& d : resp.validation().diagnostics()) {
        if (d.severity() == "ERROR") {
          first_err = d.scope() + " (" + d.field_path() + "): " + d.message();
          break;
        }
      }
      resp.set_message(first_err);
      impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
      return;
    }

    const std::string disk_topo = ReadTextFileIfExists(impl_->topology_file);
    const std::string disk_dev = ReadTextFileIfExists(impl_->device_map_file);
    const std::string disk_gw = ReadTextFileIfExists(impl_->gateway_file);

    const bool write_topo =
        req.staged().has_station_topology_toml() || patched.touched_topology;
    const bool write_dev =
        req.staged().has_device_map_toml() || patched.touched_device_map;
    const bool write_gw =
        req.staged().has_gateway_toml() || patched.touched_gateway;
    const std::string next_topo = write_topo ? patched.topology_toml : disk_topo;
    const std::string next_dev = write_dev ? patched.device_map_toml : disk_dev;
    const std::string next_gw = write_gw ? patched.gateway_toml : disk_gw;
    const std::string next_pipe = req.staged().has_active_pipeline_profile()
                                      ? req.staged().active_pipeline_profile()
                                      : impl_->active_pipeline_profile;
    const std::string next_mva = req.staged().has_active_mva_working_point()
                                     ? req.staged().active_mva_working_point()
                                     : impl_->active_mva_working_point;
    const std::string next_qc = req.staged().has_active_qc_profile()
                                    ? req.staged().active_qc_profile()
                                    : impl_->active_qc_profile;
    const std::string next_dep = req.staged().has_active_deployment_profile()
                                     ? req.staged().active_deployment_profile()
                                     : impl_->active_deployment_profile;
    const std::string next_rec = req.staged().has_active_recipe()
                                     ? req.staged().active_recipe()
                                     : impl_->active_recipe;

    // Enforce live safety lock (`daq_active || max_hv_abs_v > 50.0` or non-Idle lifecycle).
    const muon::v1::ConfigSafetyLock lock = impl_->EvaluateSafetyLock();
    if (lock.locked()) {
      const bool mutates_hw_or_runtime =
          (next_dev != disk_dev) || !req.staged().site_params().empty() ||
          !IsTopologyChangeSafeUiMetadataOnly(disk_topo, next_topo) ||
          !IsGatewayChangeSafeUiMetadataOnly(disk_gw, next_gw) ||
          (next_pipe != impl_->active_pipeline_profile) ||
          (next_mva != impl_->active_mva_working_point) ||
          (next_qc != impl_->active_qc_profile) ||
          (next_dep != impl_->active_deployment_profile) ||
          (next_rec != impl_->active_recipe);
      if (!req.force_safe_only() || mutates_hw_or_runtime) {
        resp.set_ok(false);
        resp.set_message(
            lock.reason().empty()
                ? "Rejected by live safety lock (DAQ active, non-Idle lifecycle, or |HV| > 50 V)"
                : (lock.reason() +
                   (mutates_hw_or_runtime && req.force_safe_only()
                        ? " [hardware/bus/runtime mutation blocked even with force_safe_only]"
                        : "")));
        impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
        return;
      }
    }

    std::string err;
    if (impl_->history.empty() &&
        (!disk_topo.empty() || !disk_dev.empty() || !disk_gw.empty())) {
      const std::string base_rev = "rev-0000-initial";
      if (!impl_->WriteRevisionBundleLocked(
              base_rev, disk_topo, disk_dev, disk_gw, impl_->active_pipeline_profile,
              impl_->active_mva_working_point, impl_->active_qc_profile,
              impl_->active_deployment_profile, impl_->active_recipe, err)) {
        resp.set_ok(false);
        resp.set_message(err);
        impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
        return;
      }
      muon::v1::ConfigRevisionEntry base_entry;
      base_entry.set_revision_id(base_rev);
      base_entry.set_created_utc_ms(NowUtcMs());
      base_entry.set_author("system");
      base_entry.set_summary("Initial baseline snapshot prior to first ConfigService apply");
      base_entry.add_scopes_changed("baseline");
      impl_->history.push_back(std::move(base_entry));
    }

    const std::int64_t now_ms = NowUtcMs();
    std::ostringstream rev_ss;
    rev_ss << "rev-" << now_ms << "-" << std::setw(4) << std::setfill('0') << impl_->next_rev_seq++;
    const std::string new_rev_id = rev_ss.str();

    if (!impl_->WriteRevisionBundleLocked(new_rev_id, next_topo, next_dev, next_gw, next_pipe,
                                          next_mva, next_qc, next_dep, next_rec, err)) {
      resp.set_ok(false);
      resp.set_message(err);
      impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
      return;
    }

    if (write_topo && !next_topo.empty() &&
        !AtomicWriteFile(impl_->topology_file, next_topo, err)) {
      resp.set_ok(false);
      resp.set_message(err);
      impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
      return;
    }
    if (write_dev && !next_dev.empty() &&
        !AtomicWriteFile(impl_->device_map_file, next_dev, err)) {
      resp.set_ok(false);
      resp.set_message(err);
      impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
      return;
    }
    if (write_gw && !next_gw.empty() &&
        !AtomicWriteFile(impl_->gateway_file, next_gw, err)) {
      resp.set_ok(false);
      resp.set_message(err);
      impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
      return;
    }

    const bool dep_changed =
        (next_dep != impl_->active_deployment_profile) || (next_rec != impl_->active_recipe);
    impl_->active_pipeline_profile = next_pipe;
    impl_->active_mva_working_point = next_mva;
    impl_->active_qc_profile = next_qc;
    impl_->active_deployment_profile = next_dep;
    impl_->active_recipe = next_rec;
    impl_->current_revision_id = new_rev_id;

    muon::v1::ConfigRevisionEntry rev_entry;
    rev_entry.set_revision_id(new_rev_id);
    rev_entry.set_created_utc_ms(now_ms);
    rev_entry.set_author(applied_author);
    rev_entry.set_summary(req.comment().empty() ? "Applied station configuration" : req.comment());
    for (const auto& sc : resp.validation().changed_scopes()) {
      rev_entry.add_scopes_changed(sc);
    }
    if (rev_entry.scopes_changed_size() == 0) {
      rev_entry.add_scopes_changed("no_op_checkpoint");
    }
    impl_->history.push_back(std::move(rev_entry));

    (void)impl_->PersistApprovedProfilesLocked(err);
    if (!impl_->PersistRevisionIndexLocked(err)) {
      resp.set_ok(false);
      resp.set_message(err);
      impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
      return;
    }

    if (dep_changed && impl_->opts.profile_applied_callback) {
      prof_cb = impl_->opts.profile_applied_callback;
      applied_dep = impl_->active_deployment_profile;
      applied_rec = impl_->active_recipe;
    }
    resp.set_ok(true);
    resp.set_new_revision_id(new_rev_id);
    resp.set_message("Configuration applied atomically (" + new_rev_id + ")");
    impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
  }
  if (prof_cb) {
    prof_cb(applied_dep, applied_rec, applied_author);
  }
}

void StationConfigService::RollbackStationConfig(
    const muon::v1::RollbackStationConfigRequest& req,
    muon::v1::ApplyStationConfigResponse& resp) {
  std::function<void(const std::string&, const std::string&, const std::string&)> prof_cb;
  std::string rest_dep_cb;
  std::string rest_rec_cb;
  const std::string rb_author = req.author().empty() ? "operator" : req.author();
  {
    std::lock_guard<std::mutex> lk(impl_->mu);
    resp.Clear();

  const muon::v1::ConfigSafetyLock lock = impl_->EvaluateSafetyLock();
  if (lock.locked()) {
    resp.set_ok(false);
    resp.set_message(lock.reason().empty()
                         ? "Rollback rejected by live safety lock (DAQ active or |HV| > 50 V)"
                         : lock.reason());
    impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
    return;
  }

  std::string target_rev = req.target_revision_id();
  if (target_rev.empty() || target_rev == "previous") {
    if (impl_->history.size() < 2U) {
      resp.set_ok(false);
      resp.set_message("No previous revision available to roll back to");
      impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
      return;
    }
    target_rev = impl_->history[impl_->history.size() - 2U].revision_id();
  }

  const fs::path rdir = impl_->revisions_dir / target_rev;
  std::error_code ec;
  if (!fs::is_directory(rdir, ec)) {
    resp.set_ok(false);
    resp.set_message("Target revision '" + target_rev + "' not found in .revisions/");
    impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
    return;
  }

  const std::string meta_txt = ReadTextFileIfExists(rdir / "meta.json");
  const Json meta = meta_txt.empty() ? Json::object() : Json::parse(meta_txt, nullptr, false);
  const std::string rest_topo = ReadTextFileIfExists(rdir / "station_topology.toml");
  const std::string rest_dev = ReadTextFileIfExists(rdir / "device_map.toml");
  const std::string rest_gw = ReadTextFileIfExists(rdir / "gateway.toml");
  const std::string rest_pipe =
      meta.is_object() ? meta.value("active_pipeline_profile", impl_->active_pipeline_profile)
                       : impl_->active_pipeline_profile;
  const std::string rest_mva =
      meta.is_object() ? meta.value("active_mva_working_point", impl_->active_mva_working_point)
                       : impl_->active_mva_working_point;
  const std::string rest_qc =
      meta.is_object() ? meta.value("active_qc_profile", impl_->active_qc_profile)
                       : impl_->active_qc_profile;
  const std::string rest_dep =
      meta.is_object() ? meta.value("active_deployment_profile", impl_->active_deployment_profile)
                       : impl_->active_deployment_profile;
  const std::string rest_rec =
      meta.is_object() ? meta.value("active_recipe", impl_->active_recipe)
                       : impl_->active_recipe;

  muon::v1::ValidateStationConfigRequest vreq;
  if (!rest_topo.empty()) vreq.set_station_topology_toml(rest_topo);
  if (!rest_dev.empty()) vreq.set_device_map_toml(rest_dev);
  if (!rest_gw.empty()) vreq.set_gateway_toml(rest_gw);
  vreq.set_active_pipeline_profile(rest_pipe);
  vreq.set_active_mva_working_point(rest_mva);
  vreq.set_active_qc_profile(rest_qc);
  vreq.set_active_deployment_profile(rest_dep);
  vreq.set_active_recipe(rest_rec);

  impl_->ValidateLocked(vreq, *resp.mutable_validation(), nullptr);
  if (!resp.validation().valid()) {
    resp.set_ok(false);
    resp.set_message("Target revision '" + target_rev + "' failed preflight validation");
    impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
    return;
  }

  const std::int64_t now_ms = NowUtcMs();
  std::ostringstream rev_ss;
  rev_ss << "rev-" << now_ms << "-" << std::setw(4) << std::setfill('0') << impl_->next_rev_seq++;
  const std::string new_rev_id = rev_ss.str();

  std::string err;
  if (!impl_->WriteRevisionBundleLocked(new_rev_id, rest_topo, rest_dev, rest_gw, rest_pipe,
                                        rest_mva, rest_qc, rest_dep, rest_rec, err)) {
    resp.set_ok(false);
    resp.set_message(err);
    impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
    return;
  }

  if (!rest_topo.empty() && !AtomicWriteFile(impl_->topology_file, rest_topo, err)) {
    resp.set_ok(false);
    resp.set_message(err);
    impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
    return;
  }
  if (!rest_dev.empty() && !AtomicWriteFile(impl_->device_map_file, rest_dev, err)) {
    resp.set_ok(false);
    resp.set_message(err);
    impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
    return;
  }
  if (!rest_gw.empty() && !AtomicWriteFile(impl_->gateway_file, rest_gw, err)) {
    resp.set_ok(false);
    resp.set_message(err);
    impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
    return;
  }

  const bool dep_changed =
      (rest_dep != impl_->active_deployment_profile) || (rest_rec != impl_->active_recipe);
  impl_->active_pipeline_profile = rest_pipe;
  impl_->active_mva_working_point = rest_mva;
  impl_->active_qc_profile = rest_qc;
  impl_->active_deployment_profile = rest_dep;
  impl_->active_recipe = rest_rec;
  impl_->current_revision_id = new_rev_id;

  muon::v1::ConfigRevisionEntry rev_entry;
  rev_entry.set_revision_id(new_rev_id);
  rev_entry.set_created_utc_ms(now_ms);
  rev_entry.set_author(rb_author);
  rev_entry.set_summary("Rolled back to " + target_rev +
                        (req.reason().empty() ? "" : (": " + req.reason())));
  rev_entry.add_scopes_changed("rollback:" + target_rev);
  impl_->history.push_back(std::move(rev_entry));

  (void)impl_->PersistApprovedProfilesLocked(err);
  if (!impl_->PersistRevisionIndexLocked(err)) {
    resp.set_ok(false);
    resp.set_message(err);
    impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
    return;
  }

  if (dep_changed && impl_->opts.profile_applied_callback) {
    prof_cb = impl_->opts.profile_applied_callback;
    rest_dep_cb = rest_dep;
    rest_rec_cb = rest_rec;
  }
  resp.set_ok(true);
  resp.set_new_revision_id(new_rev_id);
  resp.set_message("Rolled back to " + target_rev + " as " + new_rev_id);
  impl_->BuildSnapshotLocked(true, true, *resp.mutable_snapshot());
  }
  if (prof_cb) {
    prof_cb(rest_dep_cb, rest_rec_cb, rb_author);
  }
}

void StationConfigService::PublishApprovedProfile(
    const muon::v1::PublishApprovedProfileRequest& req,
    muon::v1::PublishApprovedProfileResponse& resp) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  resp.Clear();

  const auto& in = req.profile();
  if (in.profile_id().empty()) {
    resp.set_ok(false);
    resp.set_message("profile.profile_id must be non-empty");
    return;
  }
  static const std::set<std::string> kKinds = {
      "pipeline", "qc", "operating", "conditions", "deployment_profile", "recipe"};
  if (kKinds.count(in.kind()) == 0U) {
    resp.set_ok(false);
    resp.set_message(
        "profile.kind must be one of pipeline|qc|operating|conditions|deployment_profile|recipe");
    return;
  }
  if (in.content_toml().empty()) {
    resp.set_ok(false);
    resp.set_message("profile.content_toml must be non-empty");
    return;
  }

  if (in.kind() == "recipe") {
    muon::v1::ValidateRecipeResponse vrep;
    if (!muon::instrument_core::ValidateRecipeToml(
            in.content_toml(), muon::v1::PRODUCT_PROFILE_UNSPECIFIED, nullptr, vrep)) {
      resp.set_ok(false);
      std::string msg = "Recipe validation failed";
      if (vrep.diagnostics_size() > 0) msg += ": " + vrep.diagnostics(0).message();
      resp.set_message(msg);
      return;
    }
  } else if (in.kind() == "deployment_profile") {
    muon::instrument_core::DeploymentProfileDefinition dp{};
    std::vector<muon::component::Diagnostic> diags;
    if (!muon::instrument_core::ValidateDeploymentProfileToml(in.content_toml(), dp, diags)) {
      resp.set_ok(false);
      std::string msg = "Deployment profile validation failed";
      if (!diags.empty()) msg += ": " + diags.front().message;
      resp.set_message(msg);
      return;
    }
  }

  // 1. Parse TOML syntax first.
  try {
    const toml::table parsed = toml::parse(in.content_toml());
    if (in.kind() == "qc") {
      if (parsed.empty()) {
        resp.set_ok(false);
        resp.set_message("QC profile TOML must contain at least one section or check threshold");
        return;
      }
    }
  } catch (const std::exception& ex) {
    resp.set_ok(false);
    resp.set_message(std::string("Invalid profile TOML syntax: ") + ex.what());
    return;
  }

  // 2. Dry-run compile pipeline DAG via PipelineCompiler when kind == "pipeline".
  if (in.kind() == "pipeline") {
    std::string pipe_err;
    if (impl_->opts.pipeline_validator_callback) {
      if (!impl_->opts.pipeline_validator_callback(in.content_toml(), pipe_err)) {
        resp.set_ok(false);
        resp.set_message("PipelineCompiler validation failed: " + pipe_err);
        return;
      }
    } else {
#if defined(MUON_CONFIG_SERVICE_HAS_CORE) && MUON_CONFIG_SERVICE_HAS_CORE
      if (!ValidatePipelineProfileViaCore(in.content_toml(), impl_->config_dir.string(),
                                          pipe_err)) {
        resp.set_ok(false);
        resp.set_message("PipelineCompiler validation failed: " + pipe_err);
        return;
      }
#endif
    }
  }

  muon::v1::ApprovedProfileEntry pub = in;
  if (pub.label().empty()) {
    pub.set_label(pub.profile_id());
  }
  if (pub.published_utc_ms() <= 0) {
    pub.set_published_utc_ms(NowUtcMs());
  }
  if (pub.published_by().empty()) {
    pub.set_published_by("workbench");
  }

  bool updated = false;
  for (auto& existing : impl_->approved_profiles) {
    if (existing.profile_id() == pub.profile_id() && existing.kind() == pub.kind()) {
      existing = pub;
      updated = true;
      break;
    }
  }
  if (!updated) {
    impl_->approved_profiles.push_back(pub);
  }

  std::string err;
  if (!impl_->PersistApprovedProfilesLocked(err)) {
    resp.set_ok(false);
    resp.set_message(err);
    return;
  }

  resp.set_ok(true);
  resp.set_message(updated ? ("Updated approved profile '" + pub.profile_id() + "'")
                           : ("Published approved profile '" + pub.profile_id() + "'"));
  const auto pub_cb = impl_->opts.profile_published_callback;
  *resp.mutable_published() = pub;
  if (pub_cb) {
    pub_cb(pub);
  }
}

void RegisterConfigServiceRpcHandlers(muon::bb::ServiceEndpoint& endpoint,
                                      StationConfigService& service) {
  StationConfigService* svc_ptr = &service;
  auto require_engineer_if_gateway = [](const muon::bb::RpcContext& rctx,
                                        muon::bb::RpcStatus& err_out) -> bool {
    if (rctx.auth_source.rfind("gateway", 0U) == 0U &&
        rctx.role != "engineer" && rctx.role != "service") {
      err_out = muon::bb::RpcStatus::FromErrorCode(
          muon::v1::ERROR_CODE_PERMISSION_DENIED,
          "ConfigService mutation via gateway requires ENGINEER role");
      err_out.request_id = rctx.request_id;
      return false;
    }
    return true;
  };
  for (const char* svc_name : {"config", "muon.v1.ConfigService"}) {
    endpoint.register_handler<muon::v1::GetStationConfigRequest, muon::v1::StationConfigSnapshot>(
        svc_name, "GetStationConfig",
        [svc_ptr](const muon::bb::RpcContext&, const muon::v1::GetStationConfigRequest& req,
                  muon::v1::StationConfigSnapshot& rep) {
          svc_ptr->GetStationConfig(req, rep);
          return muon::bb::RpcStatus::Ok();
        });
    endpoint.register_handler<muon::v1::ValidateStationConfigRequest,
                              muon::v1::ValidateStationConfigResponse>(
        svc_name, "ValidateStationConfig",
        [svc_ptr](const muon::bb::RpcContext&, const muon::v1::ValidateStationConfigRequest& req,
                  muon::v1::ValidateStationConfigResponse& rep) {
          svc_ptr->ValidateStationConfig(req, rep);
          return muon::bb::RpcStatus::Ok();
        });
    endpoint
        .register_handler<muon::v1::ApplyStationConfigRequest, muon::v1::ApplyStationConfigResponse>(
            svc_name, "ApplyStationConfig",
            [svc_ptr, require_engineer_if_gateway](const muon::bb::RpcContext& rctx,
                                                  const muon::v1::ApplyStationConfigRequest& req,
                                                  muon::v1::ApplyStationConfigResponse& rep) {
              muon::bb::RpcStatus auth_err = muon::bb::RpcStatus::Ok();
              if (!require_engineer_if_gateway(rctx, auth_err)) return auth_err;
              muon::v1::ApplyStationConfigRequest eff = req;
              if (!rctx.principal.empty() &&
                  (eff.author().empty() || rctx.auth_source.rfind("gateway", 0U) == 0U)) {
                eff.set_author(rctx.principal);
              }
              svc_ptr->ApplyStationConfig(eff, rep);
              return muon::bb::RpcStatus::Ok();
            });
    endpoint.register_handler<muon::v1::RollbackStationConfigRequest,
                              muon::v1::ApplyStationConfigResponse>(
        svc_name, "RollbackStationConfig",
        [svc_ptr, require_engineer_if_gateway](const muon::bb::RpcContext& rctx,
                                              const muon::v1::RollbackStationConfigRequest& req,
                                              muon::v1::ApplyStationConfigResponse& rep) {
          muon::bb::RpcStatus auth_err = muon::bb::RpcStatus::Ok();
          if (!require_engineer_if_gateway(rctx, auth_err)) return auth_err;
          muon::v1::RollbackStationConfigRequest eff = req;
          if (!rctx.principal.empty() &&
              (eff.author().empty() || rctx.auth_source.rfind("gateway", 0U) == 0U)) {
            eff.set_author(rctx.principal);
          }
          svc_ptr->RollbackStationConfig(eff, rep);
          return muon::bb::RpcStatus::Ok();
        });
    endpoint.register_handler<muon::v1::PublishApprovedProfileRequest,
                              muon::v1::PublishApprovedProfileResponse>(
        svc_name, "PublishApprovedProfile",
        [svc_ptr, require_engineer_if_gateway](const muon::bb::RpcContext& rctx,
                                              const muon::v1::PublishApprovedProfileRequest& req,
                                              muon::v1::PublishApprovedProfileResponse& rep) {
          muon::bb::RpcStatus auth_err = muon::bb::RpcStatus::Ok();
          if (!require_engineer_if_gateway(rctx, auth_err)) return auth_err;
          muon::v1::PublishApprovedProfileRequest eff = req;
          if (!rctx.principal.empty() &&
              (eff.profile().published_by().empty() ||
               rctx.auth_source.rfind("gateway", 0U) == 0U)) {
            eff.mutable_profile()->set_published_by(rctx.principal);
          }
          svc_ptr->PublishApprovedProfile(eff, rep);
          return muon::bb::RpcStatus::Ok();
        });
  }
}

}  // namespace muon::config_service
