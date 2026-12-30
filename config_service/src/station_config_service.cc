#include "muon/config_service/station_config_service.hh"

#include <unistd.h>

#include <algorithm>
#include <atomic>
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

#include "muon/conditions/v3/builtin_types.hh"
#include "muon/conditions/v3/document.hh"
#include "muon/conditions/v3/inspector_editor.hh"
#include "muon/conditions/v3/registry.hh"
#include "muon/conditions/v3/store.hh"
#include "muon/conditions/v3/types.hh"
#include "muon/instrument/conditions_bridge.hh"
#include "muon/instrument_core/recipe_components.hh"
#include "muon/instrument_core/types.hh"

#if defined(MUON_CONFIG_SERVICE_HAS_CORE) && MUON_CONFIG_SERVICE_HAS_CORE
#include "muon/calibration/calibration_stages.hh"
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
  constexpr std::string_view kSchemes[] = {
      "rtu://", "rtu-tcp://", "tcp://", "canfd://", "scpi://", "sim://", "replay://"};
  for (const auto sc : kSchemes) {
    if (uri.size() > sc.size() && uri.substr(0, sc.size()) == sc) {
      return true;
    }
  }
  return false;
}

void InsertJsonValueIntoTomlTable(toml::table& tbl, const std::string& key, const Json& val);

void PushJsonValueIntoTomlArray(toml::array& arr, const Json& elem) {
  if (elem.is_boolean()) {
    arr.push_back(elem.get<bool>());
  } else if (elem.is_number_integer()) {
    arr.push_back(static_cast<std::int64_t>(elem.get<std::int64_t>()));
  } else if (elem.is_number_float()) {
    arr.push_back(elem.get<double>());
  } else if (elem.is_string()) {
    arr.push_back(elem.get<std::string>());
  } else if (elem.is_array()) {
    toml::array sub_arr;
    for (const auto& sub_elem : elem) {
      PushJsonValueIntoTomlArray(sub_arr, sub_elem);
    }
    arr.push_back(std::move(sub_arr));
  } else if (elem.is_object()) {
    toml::table sub_tbl;
    for (auto it = elem.begin(); it != elem.end(); ++it) {
      InsertJsonValueIntoTomlTable(sub_tbl, it.key(), it.value());
    }
    arr.push_back(std::move(sub_tbl));
  }
}

void InsertJsonValueIntoTomlTable(toml::table& tbl, const std::string& key, const Json& val) {
  if (val.is_boolean()) {
    tbl.insert_or_assign(key, val.get<bool>());
  } else if (val.is_number_integer()) {
    tbl.insert_or_assign(key, static_cast<std::int64_t>(val.get<std::int64_t>()));
  } else if (val.is_number_float()) {
    tbl.insert_or_assign(key, val.get<double>());
  } else if (val.is_string()) {
    tbl.insert_or_assign(key, val.get<std::string>());
  } else if (val.is_array()) {
    toml::array arr;
    for (const auto& elem : val) {
      PushJsonValueIntoTomlArray(arr, elem);
    }
    tbl.insert_or_assign(key, std::move(arr));
  } else if (val.is_object()) {
    toml::table sub;
    for (auto it = val.begin(); it != val.end(); ++it) {
      InsertJsonValueIntoTomlTable(sub, it.key(), it.value());
    }
    tbl.insert_or_assign(key, std::move(sub));
  }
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
  std::string extrinsics_toml;
  bool touched_topology{false};
  bool touched_device_map{false};
  bool touched_gateway{false};
  bool touched_extrinsics{false};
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
                                const std::string& base_ext,
                                const google::protobuf::Map<std::string, std::string>& site_params,
                                PatchedConfigTomls& out,
                                std::string& err_out) {
  out.topology_toml = base_topo;
  out.device_map_toml = base_dev;
  out.gateway_toml = base_gw;
  out.extrinsics_toml = base_ext;
  if (site_params.empty()) {
    return true;
  }
  try {
    toml::table topo_root = base_topo.empty() ? toml::table{} : toml::parse(base_topo);
    if (base_topo.empty()) {
      topo_root.insert_or_assign("schema_version", 1);
      topo_root.insert_or_assign("machine_id", "muon-station-01");
    }
    // Remove forbidden legacy [site] / site_origin_id if carried in older snapshots (OD-05).
    topo_root.erase("site");
    topo_root.erase("site_origin_id");

    toml::table ext_root = base_ext.empty() ? toml::table{} : toml::parse(base_ext);
    if (base_ext.empty()) {
      ext_root.insert_or_assign("format", "muon.condition.v1");
      ext_root.insert_or_assign("condition_type", "station.extrinsics");
      ext_root.insert_or_assign("schema_id", "station.extrinsics.v1");
      toml::table meta;
      meta.insert_or_assign("author", "config_service");
      meta.insert_or_assign("created_utc", "2026-12-22T00:00:00Z");
      meta.insert_or_assign("pedigree", "COMMISSIONED");
      ext_root.insert_or_assign("meta", std::move(meta));
    }
    toml::table ext_params;
    if (const auto* ep = ext_root["params"].as_table()) {
      ext_params = *ep;
    }
    if (!ext_params.contains("parent_frame_id")) {
      ext_params.insert_or_assign("parent_frame_id", "site_metric");
    }
    if (!ext_params.contains("child_frame_id")) {
      ext_params.insert_or_assign("child_frame_id", "detector_local");
    }
    if (!ext_params.contains("position_source")) {
      ext_params.insert_or_assign("position_source", "static_survey");
    }
    toml::table ext_wgs;
    if (const auto* ew = ext_params["site_origin_wgs84"].as_table()) {
      ext_wgs = *ew;
    }
    std::array<double, 3> ext_tm{{0.0, 0.0, 0.0}};
    if (const auto* tm = ext_params["t_m"].as_array(); tm != nullptr && tm->size() >= 3) {
      for (std::size_t i = 0; i < 3; ++i) {
        if (const auto* fp = (*tm)[i].as_floating_point()) ext_tm[i] = fp->get();
        else if (const auto* iv = (*tm)[i].as_integer()) ext_tm[i] = static_cast<double>(iv->get());
      }
    }
    toml::table site_tbl;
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
        ext_params.insert_or_assign("site_origin_id", v);
        out.touched_extrinsics = true;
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
          // Index existing [[devices]] tables by component_id so driver calibration/mounting
          // parameters (pose_mount_rpy_deg, flow_out_gas_factor, pressure_sensor_installed,
          // velocity_scale, custom params) are never wiped on UI/API save ([P0-3]).
          std::map<std::string, toml::table> existing_devs_by_cid;
          if (const auto* edevs = dev_root["devices"].as_array()) {
            for (const auto& enode : *edevs) {
              if (const auto* et = enode.as_table()) {
                if (const auto* ecid = (*et)["component_id"].as_string();
                    ecid != nullptr && !ecid->get().empty()) {
                  existing_devs_by_cid.emplace(ecid->get(), *et);
                }
              }
            }
          }
          toml::array devs_arr;
          for (const auto& item : parsed) {
            if (!item.is_object()) continue;
            const std::string cid_val = item.value("component_id", std::string{});
            const std::string bid = item.value("bus_id", std::string{});
            const std::string buri = item.value("bus_uri", std::string{});
            if (!bid.empty() && !buri.empty()) {
              toml::table bt;
              if (const auto* ebt = buses_tbl[bid].as_table()) bt = *ebt;
              bt.insert_or_assign("uri", buri);
              buses_tbl.insert_or_assign(bid, std::move(bt));
            }
            toml::table dt;
            const auto eit = existing_devs_by_cid.find(cid_val);
            if (eit != existing_devs_by_cid.end()) {
              dt = eit->second;
            }
            if (item.contains("extra_toml_lines") && item["extra_toml_lines"].is_array()) {
              std::ostringstream extra_oss;
              for (const auto& ln : item["extra_toml_lines"]) {
                if (ln.is_string() && !ln.get<std::string>().empty()) {
                  extra_oss << ln.get<std::string>() << "\n";
                }
              }
              const std::string extra_snippet = extra_oss.str();
              if (!extra_snippet.empty()) {
                try {
                  const toml::table parsed_extra = toml::parse(extra_snippet);
                  for (const auto& [ek, ev] : parsed_extra) {
                    dt.insert_or_assign(ek.str(), ev);
                  }
                } catch (...) {
                }
              }
            }
            for (auto jit = item.begin(); jit != item.end(); ++jit) {
              const std::string& jk = jit.key();
              if (jk == "component_id" || jk == "domain_instance" || jk == "bus_id" ||
                  jk == "bus_uri" || jk == "unit_id" || jk == "driver_model" ||
                  jk == "poll_ms" || jk == "extra_toml_lines") {
                continue;
              }
              InsertJsonValueIntoTomlTable(dt, jk, jit.value());
            }
            dt.insert_or_assign("component_id", cid_val);
            dt.insert_or_assign("domain_instance", item.value("domain_instance", std::string{}));
            dt.insert_or_assign("bus_id", bid);
            dt.insert_or_assign("unit_id", static_cast<std::int64_t>(item.value("unit_id", 1)));
            dt.insert_or_assign("driver_model", item.value("driver_model", std::string{}));
            if (item.contains("poll_ms") && item["poll_ms"].is_number_integer()) {
              dt.insert_or_assign("poll_ms", static_cast<std::int64_t>(item.value("poll_ms", 500)));
            }
            devs_arr.push_back(std::move(dt));
          }
          dev_root.insert_or_assign("buses", std::move(buses_tbl));
          dev_root.insert_or_assign("devices", std::move(devs_arr));
          out.touched_device_map = true;
        } else if (sub == "v2_json") {
          const Json parsed = Json::parse(v, nullptr, false);
          if (!parsed.is_object()) {
            err_out = "site_params['device_map.v2_json'] must be a JSON object";
            return false;
          }
          toml::table existing_buses;
          if (const auto* eb = dev_root["buses"].as_table()) existing_buses = *eb;
          toml::table existing_boards;
          if (const auto* ebr = dev_root["boards"].as_table()) existing_boards = *ebr;
          std::map<std::string, toml::table> existing_bindings_by_dom;
          if (const auto* ebnd = dev_root["bindings"].as_array()) {
            for (const auto& enode : *ebnd) {
              if (const auto* et = enode.as_table()) {
                if (const auto* edom = (*et)["domain_instance"].as_string();
                    edom != nullptr && !edom->get().empty()) {
                  existing_bindings_by_dom.emplace(edom->get(), *et);
                }
              }
            }
          }

          toml::table next_buses = existing_buses;
          if (parsed.contains("buses")) {
            if (parsed["buses"].is_object()) {
              for (auto bit = parsed["buses"].begin(); bit != parsed["buses"].end(); ++bit) {
                if (!bit.value().is_object()) continue;
                toml::table bt;
                if (const auto* ebt = existing_buses[bit.key()].as_table()) bt = *ebt;
                for (auto fit = bit.value().begin(); fit != bit.value().end(); ++fit) {
                  InsertJsonValueIntoTomlTable(bt, fit.key(), fit.value());
                }
                next_buses.insert_or_assign(bit.key(), std::move(bt));
              }
            } else if (parsed["buses"].is_array()) {
              for (const auto& bitem : parsed["buses"]) {
                if (!bitem.is_object()) continue;
                const std::string bid = bitem.value("bus_id", std::string{});
                if (bid.empty()) continue;
                toml::table bt;
                if (const auto* ebt = existing_buses[bid].as_table()) bt = *ebt;
                for (auto fit = bitem.begin(); fit != bitem.end(); ++fit) {
                  if (fit.key() == "bus_id") continue;
                  InsertJsonValueIntoTomlTable(bt, fit.key(), fit.value());
                }
                next_buses.insert_or_assign(bid, std::move(bt));
              }
            }
          }

          toml::table next_boards;
          if (!parsed.contains("boards")) {
            next_boards = existing_boards;
          } else if (parsed["boards"].is_array()) {
            for (const auto& item : parsed["boards"]) {
              if (!item.is_object()) continue;
              const std::string board_id = item.value("board_id", std::string{});
              const std::string bid = item.value("bus_id", std::string{});
              const std::string buri = item.value("bus_uri", std::string{});
              if (!bid.empty() && !buri.empty()) {
                toml::table bt;
                if (const auto* ebt = next_buses[bid].as_table()) bt = *ebt;
                bt.insert_or_assign("uri", buri);
                next_buses.insert_or_assign(bid, std::move(bt));
              }
              if (board_id.empty()) continue;

              toml::table brt;
              if (const auto* ebrt = existing_boards[board_id].as_table()) {
                brt = *ebrt;
              }
              if (item.contains("extra_toml") && item["extra_toml"].is_string()) {
                const std::string extra_toml = item["extra_toml"].get<std::string>();
                if (!extra_toml.empty()) {
                  try {
                    const toml::table parsed_extra = toml::parse(extra_toml);
                    for (const auto& [ek, ev] : parsed_extra) {
                      brt.insert_or_assign(ek.str(), ev);
                    }
                  } catch (const std::exception& ex) {
                    err_out = "invalid board extra_toml for '" + board_id + "': " + ex.what();
                    return false;
                  }
                }
              }
              if (!bid.empty()) brt.insert_or_assign("bus_id", bid);
              if (item.contains("model") && item["model"].is_string()) {
                brt.insert_or_assign("model", item["model"].get<std::string>());
              }

              toml::table addr_tbl;
              if (const auto* eaddr = brt["address"].as_table()) addr_tbl = *eaddr;
              if (item.contains("address") && item["address"].is_object()) {
                addr_tbl.clear();
                for (auto ait = item["address"].begin(); ait != item["address"].end(); ++ait) {
                  InsertJsonValueIntoTomlTable(addr_tbl, ait.key(), ait.value());
                }
              } else {
                if (item.contains("slave_id")) {
                  if (item["slave_id"].is_null()) addr_tbl.erase("slave_id");
                  else if (item["slave_id"].is_number_integer()) {
                    addr_tbl.erase("node_id");
                    addr_tbl.erase("endpoint");
                    addr_tbl.insert_or_assign(
                        "slave_id", static_cast<std::int64_t>(item["slave_id"].get<std::int64_t>()));
                  }
                }
                if (item.contains("node_id")) {
                  if (item["node_id"].is_null()) addr_tbl.erase("node_id");
                  else if (item["node_id"].is_number_integer()) {
                    addr_tbl.erase("slave_id");
                    addr_tbl.erase("endpoint");
                    addr_tbl.insert_or_assign(
                        "node_id", static_cast<std::int64_t>(item["node_id"].get<std::int64_t>()));
                  }
                }
                if (item.contains("endpoint")) {
                  if (item["endpoint"].is_null()) addr_tbl.erase("endpoint");
                  else if (item["endpoint"].is_string() &&
                           !item["endpoint"].get<std::string>().empty()) {
                    addr_tbl.erase("slave_id");
                    addr_tbl.erase("node_id");
                    addr_tbl.insert_or_assign("endpoint", item["endpoint"].get<std::string>());
                  }
                }
              }
              if (!addr_tbl.empty()) {
                brt.insert_or_assign("address", std::move(addr_tbl));
              }
              if (item.contains("params") && item["params"].is_object()) {
                toml::table pt;
                if (const auto* ept = brt["params"].as_table()) pt = *ept;
                for (auto pit = item["params"].begin(); pit != item["params"].end(); ++pit) {
                  InsertJsonValueIntoTomlTable(pt, pit.key(), pit.value());
                }
                brt.insert_or_assign("params", std::move(pt));
              }
              next_boards.insert_or_assign(board_id, std::move(brt));
            }
          } else {
            err_out = "site_params['device_map.v2_json'].boards must be a JSON array";
            return false;
          }

          if (!parsed.contains("bindings") || !parsed["bindings"].is_array()) {
            err_out = "site_params['device_map.v2_json'].bindings must be a JSON array";
            return false;
          }
          toml::array next_bindings;
          for (const auto& bitem : parsed["bindings"]) {
            if (!bitem.is_object()) continue;
            const std::string dom = bitem.value("domain_instance", std::string{});
            toml::table bndt;
            const auto ebit = existing_bindings_by_dom.find(dom);
            if (ebit != existing_bindings_by_dom.end()) {
              bndt = ebit->second;
            }
            bndt.insert_or_assign("domain_instance", dom);
            bndt.insert_or_assign("backend", bitem.value("backend", std::string{}));
            if (bitem.contains("poll_ms") && bitem["poll_ms"].is_number_integer()) {
              bndt.insert_or_assign(
                  "poll_ms", static_cast<std::int64_t>(bitem["poll_ms"].get<std::int64_t>()));
            }
            if (bitem.contains("params_toml") && bitem["params_toml"].is_string()) {
              const std::string ptoml = bitem["params_toml"].get<std::string>();
              if (ptoml.empty()) {
                bndt.erase("params");
              } else {
                try {
                  toml::table parsed_params = toml::parse(ptoml);
                  bndt.insert_or_assign("params", std::move(parsed_params));
                } catch (const std::exception& ex) {
                  err_out = "invalid binding params_toml for '" + dom + "': " + ex.what();
                  return false;
                }
              }
            } else if (bitem.contains("params") && bitem["params"].is_object()) {
              toml::table pt;
              if (const auto* ept = bndt["params"].as_table()) pt = *ept;
              for (auto pit = bitem["params"].begin(); pit != bitem["params"].end(); ++pit) {
                InsertJsonValueIntoTomlTable(pt, pit.key(), pit.value());
              }
              bndt.insert_or_assign("params", std::move(pt));
            }
            if (bitem.contains("board") && bitem["board"].is_string()) {
              const std::string bref = bitem["board"].get<std::string>();
              toml::table pt;
              if (const auto* ept = bndt["params"].as_table()) pt = *ept;
              if (!bref.empty()) {
                pt.insert_or_assign("board", bref);
                bndt.insert_or_assign("params", std::move(pt));
              } else if (!bitem.contains("params_toml")) {
                pt.erase("board");
                if (pt.empty()) bndt.erase("params");
                else bndt.insert_or_assign("params", std::move(pt));
              }
            }
            next_bindings.push_back(std::move(bndt));
          }

          dev_root.insert_or_assign("schema_version", static_cast<std::int64_t>(2));
          dev_root.erase("devices");
          dev_root.insert_or_assign("buses", std::move(next_buses));
          dev_root.insert_or_assign("boards", std::move(next_boards));
          dev_root.insert_or_assign("bindings", std::move(next_bindings));
          out.touched_device_map = true;
        }
        continue;
      }

      out.touched_extrinsics = true;
      if (kFloatSiteKeys.count(k) > 0U) {
        double dv = 0.0;
        if (!ParseFiniteDoubleStrict(v, k, dv, err_out)) return false;
        (void)FormatTomlNumber(dv);
        if (k == "origin_lat_deg") ext_wgs.insert_or_assign("lat_deg", dv);
        else if (k == "origin_lon_deg") ext_wgs.insert_or_assign("lon_deg", dv);
        else if (k == "origin_height_m") ext_wgs.insert_or_assign("height_m", dv);
        else if (k == "lever_arm_x_m") ext_tm[0] = dv;
        else if (k == "lever_arm_y_m") ext_tm[1] = dv;
        else if (k == "lever_arm_z_m") ext_tm[2] = dv;
        else site_tbl.insert_or_assign(k, dv);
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

    if (out.touched_extrinsics) {
      toml::array tm_arr;
      tm_arr.push_back(ext_tm[0]);
      tm_arr.push_back(ext_tm[1]);
      tm_arr.push_back(ext_tm[2]);
      ext_params.insert_or_assign("t_m", std::move(tm_arr));
      if (!ext_params.contains("q_xyzw")) {
        toml::array q_arr;
        q_arr.push_back(0.0);
        q_arr.push_back(0.0);
        q_arr.push_back(0.0);
        q_arr.push_back(1.0);
        ext_params.insert_or_assign("q_xyzw", std::move(q_arr));
      }
      if (!ext_params.contains("cov_6x6")) {
        toml::array cov_arr;
        for (int ci = 0; ci < 36; ++ci) cov_arr.push_back(0.0);
        ext_params.insert_or_assign("cov_6x6", std::move(cov_arr));
      }
      if (!ext_wgs.empty()) {
        ext_params.insert_or_assign("site_origin_wgs84", std::move(ext_wgs));
      }
      for (const auto& [sk, sv] : site_tbl) {
        ext_params.insert_or_assign(sk, sv);
      }
      ext_root.insert_or_assign("params", std::move(ext_params));
      std::ostringstream eoss;
      eoss << ext_root << "\n";
      out.extrinsics_toml = eoss.str();
    }
    if (out.touched_topology) {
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
                                       const std::string& ext_toml,
                                       std::string& station_id_out,
                                       google::protobuf::Map<std::string, std::string>& site_out) {
  if (!ext_toml.empty()) {
    try {
      const toml::table eroot = toml::parse(ext_toml);
      if (const auto* params = eroot["params"].as_table()) {
        if (const auto* sid = (*params)["site_origin_id"].as_string()) {
          site_out["site_origin_id"] = sid->get();
        }
        if (const auto* tm = (*params)["t_m"].as_array(); tm != nullptr && tm->size() >= 3) {
          auto read_tm = [&](std::size_t idx) -> std::string {
            if (const auto* fp = (*tm)[idx].as_floating_point()) return FormatTomlNumber(fp->get());
            if (const auto* iv = (*tm)[idx].as_integer()) return std::to_string(iv->get());
            return "0";
          };
          site_out["lever_arm_x_m"] = read_tm(0);
          site_out["lever_arm_y_m"] = read_tm(1);
          site_out["lever_arm_z_m"] = read_tm(2);
        }
        if (const auto* wgs = (*params)["site_origin_wgs84"].as_table()) {
          auto read_wgs = [&](const char* wk, const char* sk) {
            if (const auto* fp = (*wgs)[wk].as_floating_point()) site_out[sk] = FormatTomlNumber(fp->get());
            else if (const auto* iv = (*wgs)[wk].as_integer()) site_out[sk] = std::to_string(iv->get());
          };
          read_wgs("lat_deg", "origin_lat_deg");
          read_wgs("lon_deg", "origin_lon_deg");
          read_wgs("height_m", "origin_height_m");
        }
        for (const auto& [k, v] : *params) {
          const std::string key(k.str());
          if (key == "parent_frame_id" || key == "child_frame_id" || key == "position_source" ||
              key == "t_m" || key == "q_xyzw" || key == "cov_6x6" || key == "site_origin_wgs84" ||
              key == "site_origin_id") {
            continue;
          }
          if (const auto* s = v.as_string()) site_out[key] = s->get();
          else if (const auto* i = v.as_integer()) site_out[key] = std::to_string(i->get());
          else if (const auto* f = v.as_floating_point()) site_out[key] = FormatTomlNumber(f->get());
          else if (const auto* b = v.as_boolean()) site_out[key] = b->get() ? "true" : "false";
        }
      }
    } catch (...) {
    }
  }
  if (!topo_toml.empty()) {
    try {
      const toml::table root = toml::parse(topo_toml);
      if (const auto* mid = root["machine_id"].as_string()) {
        if (!mid->get().empty()) {
          station_id_out = mid->get();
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

std::string ResolveOrBuildFallbackV3PackageDir(const std::string& base_dir) {
  std::error_code ec;
  auto probe_from = [&](fs::path cur) -> std::string {
    for (int depth = 0; depth < 8 && !cur.empty(); ++depth) {
      for (const char* rel : {"share/muon_core/conditions/shentie",
                              "sysroot/usr/share/muon_core/conditions/shentie",
                              "core/configs/conditions/shentie",
                              "src/core/configs/conditions/shentie"}) {
        const fs::path cand = cur / rel;
        if (fs::is_regular_file(cand / "condition_package.toml", ec)) {
          return cand.string();
        }
      }
      const fs::path parent = cur.parent_path();
      if (parent == cur) break;
      cur = parent;
    }
    return {};
  };
  if (!base_dir.empty()) {
    const auto p = probe_from(fs::path(base_dir));
    if (!p.empty()) return p;
  }
  const fs::path exe_path = fs::read_symlink("/proc/self/exe", ec);
  if (!ec && !exe_path.empty()) {
    const auto p_exe = probe_from(exe_path.parent_path());
    if (!p_exe.empty()) return p_exe;
  }
  const auto p_cwd = probe_from(fs::current_path(ec));
  if (!p_cwd.empty()) return p_cwd;

  // Relocated fallback: materialize a minimal valid v3 ConditionPackage once in /tmp.
  const fs::path pkg_dir = fs::path("/tmp") / ("muon_cfg_svc_v3_pkg_" + std::to_string(::getpid()));
  if (fs::is_regular_file(pkg_dir / "condition_package.toml", ec)) {
    return pkg_dir.string();
  }
  fs::create_directories(pkg_dir, ec);
  auto write_if_missing = [&](const char* name, const std::string& body) {
    std::ofstream ofs(pkg_dir / name, std::ios::binary | std::ios::trunc);
    ofs.write(body.data(), static_cast<std::streamsize>(body.size()));
  };
  write_if_missing("condition_package.toml",
                   "[package]\npackage_id = \"shentie-fallback\"\ndetector_model = \"shentie\"\n"
                   "[[payloads]]\ncondition_type = \"planar.geometry\"\nfile = \"planar.geometry.cond.toml\"\n"
                   "[[payloads]]\ncondition_type = \"planar.channel_map\"\nfile = \"planar.channel_map.cond.ecsv\"\n");
  write_if_missing(
      "planar.geometry.cond.toml",
      "format = \"muon.condition.v1\"\ncondition_type = \"planar.geometry\"\nschema_id = \"planar.geometry.v1\"\n"
      "[meta]\nauthor = \"config_service\"\ncreated_utc = \"2026-12-22T00:00:00Z\"\n"
      "detector_model = \"shentie\"\npedigree = \"COMMISSIONED\"\n"
      "[params]\nframe_id = \"detector_local\"\n"
      "[[params.chambers]]\nchamber_id = 0\nz_center_mm = 150.0\ndrift_gap_mm = 5.0\n"
      "[params.chambers.apertures]\nreadout = [-204.8, 204.8, -204.8, 204.8]\n"
      "fiducial = [-200.0, 200.0, -200.0, 200.0]\ncalib_core = [-189.8, 189.8, -189.8, 189.8]\n"
      "[[params.chambers.views]]\nview_id = \"X\"\nkind = \"strip_1d\"\nz_offset_mm = 0.0\nangle_deg = 0.0\n"
      "n_channels = 256\npitch_mm = 1.6\noffset_mm = -204.8\n"
      "[[params.chambers.views]]\nview_id = \"Y\"\nkind = \"strip_1d\"\nz_offset_mm = 0.0\nangle_deg = 90.0\n"
      "n_channels = 256\npitch_mm = 1.6\noffset_mm = -204.8\n");

  std::ostringstream ecsv;
  ecsv << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
       << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
       << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
       << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
       << "{\"datatype\": \"uint8\", \"name\": \"mux_idx\"},"
       << "{\"datatype\": \"bool\", \"name\": \"connected\"},"
       << "{\"datatype\": \"int16\", \"name\": \"chamber\"},"
       << "{\"datatype\": \"string\", \"name\": \"view\"},"
       << "{\"datatype\": \"int32\", \"name\": \"channel_idx\"}], "
       << "\"meta\": {\"condition_type\": \"planar.channel_map\", \"format\": \"muon.condition.v1\", "
       << "\"meta\": {\"author\": \"config_service\", \"created_utc\": \"2026-12-22T00:00:00Z\", \"detector_model\": \"shentie\", \"pedigree\": \"COMMISSIONED\"}, "
       << "\"params\": {\"adc_fc_per_lsb\": [0.0047591424], "
       << "\"adm_count\": 1, \"channels_per_chip\": 128, \"chips_per_adm_list\": [4]}, "
       << "\"schema_id\": \"planar.channel_map.v1\"}}\n"
       << "adm,chip,ch,mux_idx,connected,chamber,view,channel_idx\n";
  for (int chip = 0; chip < 4; ++chip) {
    for (int ch = 0; ch < 128; ++ch) {
      ecsv << "0," << chip << "," << ch << ",0,true,0," << (chip < 2 ? "X" : "Y") << ","
           << ((chip % 2) * 128 + ch) << "\n";
    }
  }
  write_if_missing("planar.channel_map.cond.ecsv", ecsv.str());
  return pkg_dir.string();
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
  std::error_code ec;
  const bool has_pkg =
      pcfg.conditions.binding.package_dir.has_value() &&
      (fs::is_directory(*pcfg.conditions.binding.package_dir, ec) ||
       (!base_dir.empty() &&
        fs::is_directory(fs::path(base_dir) / *pcfg.conditions.binding.package_dir, ec)));
  const bool has_db =
      pcfg.conditions.binding.db_path.has_value() &&
      fs::is_regular_file(*pcfg.conditions.binding.db_path, ec);
  if (!has_pkg && !has_db && !pcfg.conditions.binding.mcap_bundle_zstd_bytes.has_value()) {
    auto binding = pcfg.conditions.binding;
    binding.package_dir = ResolveOrBuildFallbackV3PackageDir(base_dir);
    copts.override_conditions_binding = std::move(binding);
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
  fs::path extrinsics_file;
  fs::path conditions_dir;
  fs::path conditions_db_file;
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
    extrinsics_file = config_dir / "station.extrinsics.cond.toml";
    const std::string raw_cond =
        !opts.conditions_dir.empty() ? opts.conditions_dir : (config_dir / "conditions").string();
    const auto resolved_cond = muon::instrument::ResolveConditionsStoreDirAndDbFile(raw_cond);
    conditions_dir = fs::path(resolved_cond.store_dir);
    conditions_db_file = fs::path(resolved_cond.db_file);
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
                                 const std::string& ext_toml,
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
    if (!ext_toml.empty() &&
        !AtomicWriteFile(rdir / "station.extrinsics.cond.toml", ext_toml, err_out)) {
      return false;
    }
    Json meta = {
        {"revision_id", rev_id},
        {"has_topology", !topo_toml.empty()},
        {"has_device_map", !dev_toml.empty()},
        {"has_gateway", !gw_toml.empty()},
        {"has_extrinsics", !ext_toml.empty()},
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
    const std::string ext_toml = ReadTextFileIfExists(extrinsics_file);

    std::string station_id = opts.default_station_id;
    ExtractSiteParamsFromConfigTomls(topo_toml, dev_toml, gw_toml, ext_toml, station_id,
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
    const std::string disk_ext = ReadTextFileIfExists(extrinsics_file);

    std::string eff_topo = req.has_station_topology_toml() ? req.station_topology_toml() : disk_topo;
    std::string eff_dev = req.has_device_map_toml() ? req.device_map_toml() : disk_dev;
    std::string eff_gw = req.has_gateway_toml() ? req.gateway_toml() : disk_gw;
    std::string eff_ext = disk_ext;
    PatchedConfigTomls patched{};
    if (!req.site_params().empty()) {
      std::string merge_err;
      if (!ApplySiteParamsToAllTomls(eff_topo, eff_dev, eff_gw, eff_ext, req.site_params(),
                                     patched, merge_err)) {
        AddDiag(resp, "ERROR", "site_params", "site", merge_err);
      } else {
        eff_topo = patched.topology_toml;
        eff_dev = patched.device_map_toml;
        eff_gw = patched.gateway_toml;
        eff_ext = patched.extrinsics_toml;
      }
    }
    if (merged_out != nullptr) {
      patched.topology_toml = eff_topo;
      patched.device_map_toml = eff_dev;
      patched.gateway_toml = eff_gw;
      patched.extrinsics_toml = eff_ext;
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

          if (root["site"].is_table() || root["site_origin_id"].is_string()) {
            AddDiag(resp, "ERROR", "station_topology", "site",
                    "legacy [site] / site_origin_id is forbidden in station_topology.toml "
                    "(OD-05); migrate pose to station.extrinsics in v3 conditions");
          }
          if (!req.site_params().empty()) {
            auto check_site_range = [&](const char* key, double lo, double hi) {
              auto it = req.site_params().find(key);
              if (it == req.site_params().end()) return;
              double val = 0.0;
              std::string perr;
              if (!ParseFiniteDoubleStrict(it->second, key, val, perr) || val < lo || val > hi) {
                AddDiag(resp, "ERROR", "site_params", key,
                        std::string(key) + " out of valid range [" + FormatTomlNumber(lo) + ", " +
                            FormatTomlNumber(hi) + "]");
              }
            };
            check_site_range("origin_lat_deg", -90.0, 90.0);
            check_site_range("origin_lon_deg", -180.0, 180.0);
            check_site_range("ring_pitch_m", 0.0, 1000.0);
          }

          if (const auto* sf = root["safety"].as_table()) {
            if (const auto* ts = (*sf)["time_source"].as_string()) {
              if (ts->get() != "live" && ts->get() != "replay") {
                AddDiag(resp, "ERROR", "station_topology", "safety.time_source",
                        "safety.time_source must be 'live' or 'replay'");
              }
            }
            auto read_num = [](const toml::table& tbl, std::string_view k, double& val_out) -> bool {
              if (const auto* f = tbl[k].as_floating_point()) {
                val_out = f->get();
                return true;
              }
              if (const auto* i = tbl[k].as_integer()) {
                val_out = static_cast<double>(i->get());
                return true;
              }
              return false;
            };
            double sw = 0.0;
            double si = 0.0;
            const bool has_sw = sf->contains("stale_warn_s");
            const bool has_si = sf->contains("stale_interlock_s");
            if (has_sw) {
              if (!read_num(*sf, "stale_warn_s", sw) || !std::isfinite(sw) || sw <= 0.0) {
                AddDiag(resp, "ERROR", "station_topology", "safety.stale_warn_s",
                        "safety.stale_warn_s must be a positive number");
              }
            }
            if (has_si) {
              if (!read_num(*sf, "stale_interlock_s", si) || !std::isfinite(si) || si <= 0.0) {
                AddDiag(resp, "ERROR", "station_topology", "safety.stale_interlock_s",
                        "safety.stale_interlock_s must be a positive number");
              }
            }
            if (has_sw && has_si && sw > 0.0 && si > 0.0 && si < sw) {
              AddDiag(resp, "ERROR", "station_topology", "safety.stale_interlock_s",
                      "safety.stale_interlock_s must be >= safety.stale_warn_s");
            }
          }

          if (const auto* st = root["station"].as_table()) {
            for (const char* ek : {"control_endpoint", "rpc_endpoint", "state_endpoint"}) {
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
              for (const char* ek : {"control_endpoint", "rpc_endpoint", "state_endpoint", "url"}) {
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
          const std::int64_t sv_val = (sv != nullptr) ? sv->get() : 0;
          if (sv == nullptr || (sv_val != 1 && sv_val != 2)) {
            AddDiag(resp, "ERROR", "device_map", "schema_version",
                    "device_map.toml must declare integer schema_version = 1 or 2");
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

          if (sv_val == 2) {
            std::set<std::string> defined_boards;
            std::set<std::pair<std::string, std::int64_t>> seen_board_slaves;
            if (const auto* boards = root["boards"].as_table()) {
              for (const auto& [brk, brv] : *boards) {
                const std::string brid(brk.str());
                const auto* brt = brv.as_table();
                if (brt == nullptr) {
                  AddDiag(resp, "ERROR", "device_map", "boards." + brid,
                          "board entry must be a table");
                  continue;
                }
                defined_boards.insert(brid);
                const auto* bid = (*brt)["bus_id"].as_string();
                const auto* mdl = (*brt)["model"].as_string();
                const auto* addr = (*brt)["address"].as_table();
                if (!bid || bid->get().empty() || defined_buses.count(bid->get()) == 0U) {
                  AddDiag(resp, "ERROR", "device_map", "boards." + brid + ".bus_id",
                          "board '" + brid + "' references missing/undefined bus_id");
                }
                if (!mdl || mdl->get().empty()) {
                  AddDiag(resp, "ERROR", "device_map", "boards." + brid + ".model",
                          "board '" + brid + "' missing non-empty model");
                }
                if (!addr || addr->empty()) {
                  AddDiag(resp, "ERROR", "device_map", "boards." + brid + ".address",
                          "board '" + brid + "' missing non-empty address table");
                } else if (const auto* sid = (*addr)["slave_id"].as_integer()) {
                  if (sid->get() < 1 || sid->get() > 247) {
                    AddDiag(resp, "ERROR", "device_map", "boards." + brid + ".address.slave_id",
                            "slave_id must be in [1, 247]");
                  } else if (bid && !seen_board_slaves.insert({bid->get(), sid->get()}).second) {
                    AddDiag(resp, "ERROR", "device_map", "boards." + brid + ".address.slave_id",
                            "duplicate physical board slave_id on bus '" + bid->get() + "'");
                  }
                }
              }
            }
            const auto* bnds = root["bindings"].as_array();
            if (bnds == nullptr) {
              AddDiag(resp, "ERROR", "device_map", "bindings",
                      "device_map.toml v2 missing [[bindings]] array");
            } else {
              std::set<std::string> mapped_domains;
              int idx = 0;
              for (const auto& bnode : *bnds) {
                const std::string pfx = "bindings[" + std::to_string(idx++) + "]";
                const auto* bt = bnode.as_table();
                if (bt == nullptr) {
                  AddDiag(resp, "ERROR", "device_map", pfx, "binding entry must be a table");
                  continue;
                }
                const auto* dom = (*bt)["domain_instance"].as_string();
                const auto* bkd = (*bt)["backend"].as_string();
                if (!dom || dom->get().empty()) {
                  AddDiag(resp, "ERROR", "device_map", pfx + ".domain_instance",
                          "missing non-empty domain_instance");
                } else if (!mapped_domains.insert(dom->get()).second) {
                  AddDiag(resp, "ERROR", "device_map", pfx + ".domain_instance",
                          "duplicate binding for domain_instance '" + dom->get() + "'");
                }
                if (!bkd || bkd->get().empty()) {
                  AddDiag(resp, "ERROR", "device_map", pfx + ".backend",
                          "missing non-empty backend");
                }
                if (const auto* pt = (*bt)["params"].as_table()) {
                  if (const auto* bref = (*pt)["board"].as_string()) {
                    if (!bref->get().empty() && defined_boards.count(bref->get()) == 0U) {
                      AddDiag(resp, "ERROR", "device_map", pfx + ".params.board",
                              "references undefined board '" + bref->get() + "'");
                    }
                  }
                  if (const auto* chs = (*pt)["channels"].as_array()) {
                    int cidx = 0;
                    for (const auto& cnode : *chs) {
                      if (const auto* ct = cnode.as_table()) {
                        if (const auto* cbref = (*ct)["board"].as_string()) {
                          if (!cbref->get().empty() && defined_boards.count(cbref->get()) == 0U) {
                            AddDiag(resp, "ERROR", "device_map",
                                    pfx + ".params.channels[" + std::to_string(cidx) + "].board",
                                    "channel references undefined board '" + cbref->get() + "'");
                          }
                        }
                      }
                      ++cidx;
                    }
                  }
                }
              }
              for (const auto& req_dom : required_slowctrl_domains) {
                if (mapped_domains.count(req_dom) == 0U) {
                  AddDiag(resp, "WARN", "device_map", "bindings",
                          "required topology domain '" + req_dom +
                              "' has no binding in device_map.toml");
                }
              }
            }
          } else {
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
          if (const auto* ctrls = (*bb)["control_endpoints"].as_table()) {
            for (const auto& [rk, rv] : *ctrls) {
              const auto* s = rv.as_string();
              if (!s || !HasValidBackboneEndpointScheme(s->get())) {
                AddDiag(resp, "ERROR", "gateway",
                        "backbone.control_endpoints." + std::string(rk.str()),
                        "invalid Backbone ControlBus endpoint URI");
              }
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
    const std::string disk_ext = ReadTextFileIfExists(impl_->extrinsics_file);

    const bool write_topo =
        req.staged().has_station_topology_toml() || patched.touched_topology;
    const bool write_dev =
        req.staged().has_device_map_toml() || patched.touched_device_map;
    const bool write_gw =
        req.staged().has_gateway_toml() || patched.touched_gateway;
    const bool write_ext = patched.touched_extrinsics;
    const std::string next_topo = write_topo ? patched.topology_toml : disk_topo;
    const std::string next_dev = write_dev ? patched.device_map_toml : disk_dev;
    const std::string next_gw = write_gw ? patched.gateway_toml : disk_gw;
    const std::string next_ext = write_ext ? patched.extrinsics_toml : disk_ext;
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
        (!disk_topo.empty() || !disk_dev.empty() || !disk_gw.empty() || !disk_ext.empty())) {
      const std::string base_rev = "rev-0000-initial";
      if (!impl_->WriteRevisionBundleLocked(
              base_rev, disk_topo, disk_dev, disk_gw, disk_ext, impl_->active_pipeline_profile,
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

    if (!impl_->WriteRevisionBundleLocked(new_rev_id, next_topo, next_dev, next_gw, next_ext,
                                          next_pipe, next_mva, next_qc, next_dep, next_rec, err)) {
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
    if (write_ext && !next_ext.empty() &&
        !AtomicWriteFile(impl_->extrinsics_file, next_ext, err)) {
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
  const std::string rest_ext = ReadTextFileIfExists(rdir / "station.extrinsics.cond.toml");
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
  if (!impl_->WriteRevisionBundleLocked(new_rev_id, rest_topo, rest_dev, rest_gw, rest_ext,
                                        rest_pipe, rest_mva, rest_qc, rest_dep, rest_rec, err)) {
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
  if (!rest_ext.empty() && !AtomicWriteFile(impl_->extrinsics_file, rest_ext, err)) {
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

  bool is_existing_overwrite = false;
  for (const auto& existing : impl_->approved_profiles) {
    if (existing.profile_id() == in.profile_id() && existing.kind() == in.kind()) {
      is_existing_overwrite = true;
      break;
    }
  }
  const bool is_active_profile =
      (in.kind() == "deployment_profile" && in.profile_id() == impl_->active_deployment_profile) ||
      (in.kind() == "recipe" && in.profile_id() == impl_->active_recipe) ||
      (is_existing_overwrite &&
       (in.kind() == "pipeline" || in.kind() == "operating" || in.kind() == "qc" ||
        in.kind() == "conditions"));
  if (is_active_profile) {
    const muon::v1::ConfigSafetyLock lock = impl_->EvaluateSafetyLock();
    if (lock.locked()) {
      resp.set_ok(false);
      resp.set_message("Rejected by active safety lock: " + lock.reason());
      return;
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

void StationConfigService::SetConditionsDir(std::string dir) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  const auto resolved = muon::instrument::ResolveConditionsStoreDirAndDbFile(dir);
  impl_->conditions_dir = fs::path(resolved.store_dir);
  impl_->conditions_db_file = fs::path(resolved.db_file);
}

void StationConfigService::SetConditionsStatusCallback(
    std::function<muon::v1::ConditionsStatusSummary()> cb) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->opts.conditions_status_callback = std::move(cb);
}

void StationConfigService::InitConditionsGenesis(
    const muon::v1::InitConditionsGenesisRequest& req,
    muon::v1::InitConditionsGenesisResponse& resp) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  resp.Clear();
  namespace v3 = muon::conditions::v3;
  v3::RegisterBuiltinConditionTypes();

  const muon::v1::ConfigSafetyLock lock = impl_->EvaluateSafetyLock();
  if (lock.locked()) {
    resp.set_ok(false);
    resp.set_code(muon::v1::ERROR_CODE_SAFETY_INTERLOCKED);
    resp.set_message("InitConditionsGenesis blocked by safety lock: " + lock.reason());
    return;
  }

  std::error_code ec;
  fs::create_directories(impl_->conditions_dir, ec);
  if (ec) {
    resp.set_ok(false);
    resp.set_code(muon::v1::ERROR_CODE_INTERNAL);
    resp.set_message("Failed to create conditions_dir: " + ec.message());
    return;
  }
  const fs::path db_path = impl_->conditions_db_file;
  const std::string station_id =
      req.station_id().empty() ? impl_->opts.default_station_id : req.station_id();
  const std::string author = req.author().empty() ? "commissioner" : req.author();
  std::string err;

  auto is_safe_pkg_id = [](std::string_view id) -> bool {
    if (id.empty() || id.size() > 64U || id == "." || id == "..") return false;
    for (const char ch : id) {
      const unsigned char u = static_cast<unsigned char>(ch);
      const bool ok = (u >= 'a' && u <= 'z') || (u >= 'A' && u <= 'Z') ||
                      (u >= '0' && u <= '9') || ch == '_' || ch == '-' || ch == '.';
      if (!ok) return false;
    }
    return true;
  };
  if (req.inline_package_zstd_bytes().empty() && req.package_toml().empty() &&
      !req.package_id().empty() && !is_safe_pkg_id(req.package_id())) {
    resp.set_ok(false);
    resp.set_code(muon::v1::ERROR_CODE_INVALID_ARGUMENT);
    resp.set_message("Invalid package_id (allowed characters: [A-Za-z0-9._-]+): " +
                     req.package_id());
    return;
  }

  auto check_existing_commissioned = [&](bool& exists_out,
                                         bool& commissioned_out,
                                         std::string& existing_station_out,
                                         std::string& check_err) -> bool {
    exists_out = fs::exists(db_path, ec);
    commissioned_out = false;
    existing_station_out.clear();
    if (!exists_out) return true;
    std::unique_ptr<v3::SqliteConditionsStoreV3> est;
    if (!v3::SqliteConditionsStoreV3::OpenReadOnly(db_path.string(), est, check_err)) {
      return false;
    }
    v3::StationMetaRecord sm{};
    if (est->ReadStationMeta(sm, check_err)) {
      existing_station_out = sm.station_id;
      if (sm.last_applied_bundle_seq > 0U) {
        commissioned_out = true;
      }
    }
    if (!commissioned_out) {
      for (const char* ct : {v3::PlanarChannelMap::kTypeId, v3::PlanarGeometry::kTypeId,
                             v3::PlanarPedestal::kTypeId, v3::PlanarTriggerThreshold::kTypeId,
                             v3::PlanarAlignment::kTypeId, v3::PlanarTriggerLogic::kTypeId}) {
        std::vector<v3::EffectiveWindow> wins;
        std::string werr;
        if (est->ListWindowsInRange(ct, v3::kTimelineOnline, 0, v3::kOpenEndedValidToNs, nullptr,
                                    wins, werr) &&
            !wins.empty()) {
          commissioned_out = true;
          break;
        }
      }
    }
    return true;
  };

  bool db_exists = false;
  bool already_commissioned = false;
  std::string existing_station_id;
  if (!check_existing_commissioned(db_exists, already_commissioned, existing_station_id, err)) {
    resp.set_ok(false);
    resp.set_code(muon::v1::ERROR_CODE_INTERNAL);
    resp.set_message(err);
    return;
  }
  if (already_commissioned) {
    resp.set_ok(false);
    resp.set_code(muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE);
    resp.set_message("Conditions store is already commissioned; use Sync-2 bundle upgrade");
    return;
  }

  auto apply_genesis_from_pkg_dir = [&](const fs::path& pkg_dir, std::string& gerr) -> bool {
    if (!db_exists) {
      return v3::ConditionsEditor::InitStore(db_path.string(), pkg_dir.string(), station_id,
                                             author, gerr, "standalone");
    }
    const fs::path tmp_gen =
        impl_->conditions_dir /
        ("tmp_genesis_" + std::to_string(NowUtcMs()) + "_" + std::to_string(::getpid()) + ".db");
    struct TmpGuard {
      fs::path p;
      ~TmpGuard() {
        std::error_code rm_ec;
        fs::remove(p, rm_ec);
        fs::remove(fs::path(p.string() + "-shm"), rm_ec);
        fs::remove(fs::path(p.string() + "-wal"), rm_ec);
        fs::remove(fs::path(p.string() + "-journal"), rm_ec);
      }
    } tmp_guard{tmp_gen};
    if (!v3::ConditionsEditor::InitStore(tmp_gen.string(), pkg_dir.string(), station_id, author,
                                         gerr, "standalone")) {
      return false;
    }
    std::unique_ptr<v3::SqliteConditionsStoreV3> tmp_st;
    if (!v3::SqliteConditionsStoreV3::OpenReadOnly(tmp_gen.string(), tmp_st, gerr)) {
      return false;
    }
    v3::BundleMetaRecord bm{};
    bm.bundle_seq = 1U;
    bm.target_station_id = station_id;
    bm.activation_policy = "auto";
    bm.created_utc_ns = NowUtcMs() * 1000000LL;
    std::vector<std::uint8_t> zbytes;
    if (!tmp_st->ExportZstdBundle(zbytes, gerr, bm)) {
      return false;
    }
    tmp_st.reset();

    muon::instrument::ConditionsBridge bridge;
    if (!bridge.Open(impl_->conditions_db_file.string(), station_id, gerr)) {
      return false;
    }
    if (!bridge.UpdateUncommissionedStationId(station_id, gerr)) {
      bridge.Close();
      return false;
    }
    muon::instrument::Sync2ApplySummary sum{};
    if (!bridge.ApplySync2Bundle("", zbytes, author,
                                 req.reason().empty() ? "InitConditionsGenesis" : req.reason(),
                                 true, sum, gerr)) {
      bridge.Close();
      return false;
    }
    bridge.Close();
    return true;
  };

  if (!req.inline_package_zstd_bytes().empty()) {
    muon::instrument::ConditionsBridge bridge;
    if (!bridge.Open(impl_->conditions_db_file.string(), station_id, err)) {
      resp.set_ok(false);
      resp.set_code(muon::v1::ERROR_CODE_INTERNAL);
      resp.set_message(err);
      return;
    }
    if (!bridge.UpdateUncommissionedStationId(station_id, err)) {
      bridge.Close();
      resp.set_ok(false);
      resp.set_code(muon::v1::ERROR_CODE_INVALID_ARGUMENT);
      resp.set_message(err);
      return;
    }
    const std::vector<std::uint8_t> bytes(req.inline_package_zstd_bytes().begin(),
                                          req.inline_package_zstd_bytes().end());
    muon::instrument::Sync2ApplySummary sum{};
    if (!bridge.ApplySync2Bundle("", bytes, author,
                                 req.reason().empty() ? "InitConditionsGenesis" : req.reason(),
                                 true, sum, err)) {
      resp.set_ok(false);
      resp.set_code(muon::v1::ERROR_CODE_INVALID_ARGUMENT);
      resp.set_message(err);
      return;
    }
    bridge.Close();
  } else if (!req.package_toml().empty()) {
    // Defense-in-depth: validate [[payloads]] file entries before writing temp package or DB.
    try {
      const toml::table ptbl = toml::parse(req.package_toml());
      if (const auto* payloads = ptbl["payloads"].as_array()) {
        for (const auto& elem : *payloads) {
          const auto* entry = elem.as_table();
          if (!entry) continue;
          for (const char* fkey : {"file", "path", "source", "payload_path"}) {
            if (const auto* fv = (*entry)[fkey].as_string()) {
              const std::string& pstr = fv->get();
              const fs::path fp(pstr);
              bool unsafe = pstr.empty() || fp.is_absolute() ||
                            pstr.find('/') != std::string::npos ||
                            pstr.find('\\') != std::string::npos;
              if (!unsafe) {
                for (const auto& part : fp) {
                  if (part == "..") {
                    unsafe = true;
                    break;
                  }
                }
              }
              if (unsafe) {
                resp.set_ok(false);
                resp.set_code(muon::v1::ERROR_CODE_INVALID_ARGUMENT);
                resp.set_message(
                    "Invalid package_toml [[payloads]] file path (must be a local filename): " +
                    pstr);
                return;
              }
            }
          }
        }
      }
    } catch (const toml::parse_error& perr) {
      resp.set_ok(false);
      resp.set_code(muon::v1::ERROR_CODE_INVALID_ARGUMENT);
      resp.set_message(std::string("Invalid package_toml: ") + perr.what());
      return;
    }
    const fs::path tmp_pkg = impl_->conditions_dir / ("genesis_pkg_" + std::to_string(NowUtcMs()));
    fs::create_directories(tmp_pkg, ec);
    if (!AtomicWriteFile(tmp_pkg / "condition_package.toml", req.package_toml(), err) ||
        !apply_genesis_from_pkg_dir(tmp_pkg, err)) {
      fs::remove_all(tmp_pkg, ec);
      resp.set_ok(false);
      resp.set_code(muon::v1::ERROR_CODE_INVALID_ARGUMENT);
      resp.set_message(err);
      return;
    }
    fs::remove_all(tmp_pkg, ec);
  } else {
    const std::string pkg_id = req.package_id().empty() ? "shentie" : req.package_id();
    if (!is_safe_pkg_id(pkg_id)) {
      resp.set_ok(false);
      resp.set_code(muon::v1::ERROR_CODE_INVALID_ARGUMENT);
      resp.set_message("Invalid package_id (allowed characters: [A-Za-z0-9._-]+): " + pkg_id);
      return;
    }
    fs::path pkg_dir;
    auto probe = [&](fs::path root) {
      for (int d = 0; d < 8 && !root.empty(); ++d) {
        for (const char* rel : {"share/muon_core/conditions",
                                "sysroot/usr/share/muon_core/conditions",
                                "core/configs/conditions",
                                "src/core/configs/conditions"}) {
          const fs::path c1 = root / rel / pkg_id;
          if (fs::is_regular_file(c1 / "condition_package.toml", ec)) {
            pkg_dir = c1;
            return true;
          }
        }
        const fs::path parent = root.parent_path();
        if (parent == root) break;
        root = parent;
      }
      return false;
    };
    const fs::path exe_path = fs::read_symlink("/proc/self/exe", ec);
    const fs::path exe_dir = (!ec && !exe_path.empty()) ? exe_path.parent_path() : fs::path{};
    if (!probe(impl_->config_dir) && (exe_dir.empty() || !probe(exe_dir)) &&
        !probe(fs::current_path(ec))) {
      if (pkg_id == "shentie") {
        pkg_dir = fs::path(ResolveOrBuildFallbackV3PackageDir(impl_->config_dir.string()));
      }
    }
    if (pkg_dir.empty() || !fs::is_regular_file(pkg_dir / "condition_package.toml", ec)) {
      resp.set_ok(false);
      resp.set_code(muon::v1::ERROR_CODE_INVALID_ARGUMENT);
      resp.set_message("Unknown conditions package_id: " + pkg_id);
      return;
    }
    if (!apply_genesis_from_pkg_dir(pkg_dir, err)) {
      resp.set_ok(false);
      resp.set_code(muon::v1::ERROR_CODE_INVALID_ARGUMENT);
      resp.set_message(err);
      return;
    }
  }

  if (impl_->opts.on_conditions_mutated_callback) {
    impl_->opts.on_conditions_mutated_callback();
  }
  resp.set_ok(true);
  resp.set_code(muon::v1::ERROR_CODE_UNSPECIFIED);
  resp.set_message("Conditions v3 store initialized at " + db_path.string());
  if (impl_->opts.conditions_status_callback) {
    *resp.mutable_conditions_status() = impl_->opts.conditions_status_callback();
  } else {
    resp.mutable_conditions_status()->set_bootstrap_required(false);
    resp.mutable_conditions_status()->set_active_condition_set(v3::kConditionSetLiveOnline);
    resp.mutable_conditions_status()->set_probation_state("IDLE");
  }
}

void StationConfigService::QueryConditionsSwimlanes(
    const muon::v1::QueryConditionsSwimlanesRequest& req,
    muon::v1::QueryConditionsSwimlanesResponse& resp) const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  resp.Clear();
  namespace v3 = muon::conditions::v3;
  v3::RegisterBuiltinConditionTypes();

  const fs::path db_path = impl_->conditions_db_file;
  std::unique_ptr<v3::SqliteConditionsStoreV3> store;
  std::string err;
  if (!v3::SqliteConditionsStoreV3::OpenReadOnly(db_path.string(), store, err)) {
    resp.set_ok(false);
    resp.set_message(err);
    return;
  }
  std::shared_ptr<const v3::IConditionsStore> overlay;
  if (!req.overlay_path().empty()) {
    const fs::path ov_cand(req.overlay_path());
    bool has_dotdot = false;
    for (const auto& part : ov_cand) {
      if (part == "..") {
        has_dotdot = true;
        break;
      }
    }
    std::error_code ec;
    const fs::file_status fst = fs::symlink_status(ov_cand, ec);
    const fs::path canon_root = fs::weakly_canonical(impl_->conditions_dir, ec);
    const fs::path canon_ov = fs::weakly_canonical(ov_cand, ec);
    auto is_inside = [&](const fs::path& root, const fs::path& child) {
      if (root.empty() || child.empty()) return false;
      auto r_it = root.begin();
      auto c_it = child.begin();
      for (; r_it != root.end(); ++r_it, ++c_it) {
        if (r_it->empty()) break;
        if (c_it == child.end() || *r_it != *c_it) return false;
      }
      return c_it != child.end();
    };
    if (has_dotdot || ec || fs::is_symlink(fst) || !fs::is_regular_file(fst) ||
        !is_inside(canon_root, canon_ov)) {
      resp.set_ok(false);
      resp.set_message("overlay_path must be a non-symlink regular file inside conditions_dir");
      return;
    }
    std::unique_ptr<v3::SqliteConditionsStoreV3> ov_store;
    if (!v3::SqliteConditionsStoreV3::OpenReadOnly(canon_ov.string(), ov_store, err)) {
      resp.set_ok(false);
      resp.set_message("failed to open overlay_path: " + err);
      return;
    }
    overlay = std::shared_ptr<v3::SqliteConditionsStoreV3>(std::move(ov_store));
  }

  v3::ConditionsInspector inspector(std::shared_ptr<v3::SqliteConditionsStoreV3>(std::move(store)));
  std::vector<std::string> ctypes(req.condition_types().begin(), req.condition_types().end());
  const std::string cset =
      req.condition_set().empty() ? std::string(v3::kConditionSetLiveOnline) : req.condition_set();
  const std::int64_t from_ns = req.from_utc_ns();
  const std::int64_t to_ns =
      (req.to_utc_ns() > from_ns) ? req.to_utc_ns() : (NowUtcMs() * 1000000LL + 1000000000LL);
  const std::size_t max_b =
      std::min<std::size_t>(v3::ConditionsInspector::kMaxSwimlaneBuckets,
                            std::max<std::uint32_t>(1U, req.max_buckets() == 0U ? 250U : req.max_buckets()));

  std::vector<v3::SwimlaneSeries> series;
  if (!inspector.QuerySwimlanes(ctypes, cset, from_ns, to_ns, max_b, series, err, overlay)) {
    resp.set_ok(false);
    resp.set_message(err);
    return;
  }
  resp.set_ok(true);
  resp.set_condition_set(cset);
  for (const auto& s : series) {
    auto* pb_s = resp.add_series();
    pb_s->set_condition_type(s.condition_type);
    pb_s->set_total_spans_unbucketed(static_cast<std::uint32_t>(s.spans.size()));
    bool any_bucketed = false;
    for (const auto& sp : s.spans) {
      auto* pb_sp = pb_s->add_spans();
      pb_sp->set_condition_type(sp.condition_type);
      pb_sp->set_timeline(sp.timeline);
      pb_sp->set_valid_from_ns(sp.valid_from_ns);
      pb_sp->set_valid_to_ns(sp.valid_to_ns);
      pb_sp->set_open_ended(sp.valid_to_ns == v3::kOpenEndedValidToNs);
      pb_sp->set_epoch_id(sp.epoch_id);
      pb_sp->set_payload_sha256(sp.payload_sha256);
      pb_sp->set_stale(sp.stale);
      pb_sp->set_origin_uid(sp.origin_label);
      if (sp.coalesced_count > 1U) any_bucketed = true;
    }
    pb_s->set_bucketed(any_bucketed);
  }
}

void StationConfigService::GetConditionPayload(
    const muon::v1::GetConditionPayloadRequest& req,
    muon::v1::GetConditionPayloadResponse& resp) const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  resp.Clear();
  namespace v3 = muon::conditions::v3;
  v3::RegisterBuiltinConditionTypes();

  const fs::path db_path = impl_->conditions_db_file;
  std::unique_ptr<v3::SqliteConditionsStoreV3> store;
  std::string err;
  if (!v3::SqliteConditionsStoreV3::OpenReadOnly(db_path.string(), store, err)) {
    resp.set_ok(false);
    resp.set_message(err);
    return;
  }

  std::string sha = req.payload_sha256();
  std::string calib_json = "{}";
  if (sha.empty()) {
    const std::string cset =
        req.condition_set().empty() ? std::string(v3::kConditionSetLiveOnline) : req.condition_set();
    const std::int64_t at_ns = (req.at_utc_ns() > 0) ? req.at_utc_ns() : (v3::kOpenEndedValidToNs - 1);
    std::optional<v3::EffectiveWindow> win;
    if (!store->Resolve(req.condition_type(), cset, true, at_ns, win, err) || !win.has_value()) {
      resp.set_ok(false);
      resp.set_message(err.empty() ? "No matching condition window found" : err);
      return;
    }
    sha = win->payload_sha256;
    calib_json = win->calibration_json;
  }

  v3::StoredPayloadInfo pinfo{};
  if (!store->GetPayloadInfo(sha, pinfo, err)) {
    resp.set_ok(false);
    resp.set_message(err);
    return;
  }
  v3::ConditionDocument doc;
  if (!store->LoadDocument(sha, calib_json, doc, err)) {
    resp.set_ok(false);
    resp.set_message(err);
    return;
  }

  std::string meta_j, cal_j, params_j;
  (void)doc.ExportMetaJsonString(meta_j, err);
  (void)doc.ExportCalibrationJsonString(cal_j, err);
  (void)doc.ExportParamsJsonString(params_j, err);

  resp.set_ok(true);
  resp.set_condition_type(doc.condition_type());
  resp.set_schema_id(doc.schema_id());
  resp.set_payload_sha256(sha);
  resp.set_payload_format(pinfo.payload_format == v3::PayloadFormat::kArrowZst ? "arrow_zst"
                                                                                : "json_zst");
  resp.set_meta_json(meta_j);
  resp.set_calibration_json(cal_j.empty() ? calib_json : cal_j);
  resp.set_params_json(params_j);
  if (doc.repr_kind() == v3::ConditionReprKind::kArrowTable) {
    const std::size_t total_rows = doc.ArrowRowCount();
    resp.set_total_rows(static_cast<std::uint32_t>(total_rows));
    if (req.include_rows()) {
      const std::size_t offset = static_cast<std::size_t>(req.row_offset());
      const std::size_t eff_limit =
          (req.row_limit() > 0U) ? std::min<std::size_t>(req.row_limit(), 2000U) : 500U;
      std::string ecsv_text;
      if (v3::FormatCondEcsv(doc, ecsv_text, err)) {
        auto split_csv = [](std::string_view line) -> std::vector<std::string> {
          std::vector<std::string> fields;
          std::string cur;
          bool in_quotes = false;
          for (std::size_t i = 0; i < line.size(); ++i) {
            const char c = line[i];
            if (in_quotes) {
              if (c == '"' && i + 1 < line.size() && line[i + 1] == '"') {
                cur.push_back('"');
                ++i;
              } else if (c == '"') {
                in_quotes = false;
              } else {
                cur.push_back(c);
              }
            } else {
              if (c == '"') {
                in_quotes = true;
              } else if (c == ',') {
                fields.push_back(std::move(cur));
                cur.clear();
              } else {
                cur.push_back(c);
              }
            }
          }
          fields.push_back(std::move(cur));
          return fields;
        };

        std::istringstream iss(ecsv_text);
        std::string line;
        std::map<std::string, std::string> col_types;
        std::vector<std::string> headers;
        Json rows_j = Json::array();
        std::size_t row_idx = 0U;
        while (std::getline(iss, line)) {
          if (!line.empty() && line.back() == '\r') line.pop_back();
          if (line.empty()) continue;
          if (line[0] == '#') {
            std::string_view sv(line);
            sv.remove_prefix(1U);
            while (!sv.empty() && (sv.front() == ' ' || sv.front() == '\t')) sv.remove_prefix(1U);
            if (!sv.empty() && sv.front() == '{') {
              const auto hdr_j = Json::parse(sv, nullptr, false);
              if (hdr_j.is_object() && hdr_j.contains("datatype") && hdr_j["datatype"].is_array()) {
                for (const auto& dt : hdr_j["datatype"]) {
                  if (dt.is_object()) {
                    const std::string cname = dt.value("name", "");
                    const std::string ctype = dt.value("datatype", "string");
                    if (!cname.empty()) col_types[cname] = ctype;
                  }
                }
              }
            }
            continue;
          }
          if (headers.empty()) {
            headers = split_csv(line);
            continue;
          }
          if (row_idx < offset) {
            ++row_idx;
            continue;
          }
          if (rows_j.size() >= eff_limit) {
            break;
          }
          const auto vals = split_csv(line);
          Json row_obj = Json::object();
          for (std::size_t ci = 0; ci < headers.size() && ci < vals.size(); ++ci) {
            const std::string& hname = headers[ci];
            const std::string& val = vals[ci];
            const auto it = col_types.find(hname);
            const std::string& dt = (it != col_types.end()) ? it->second : std::string("string");
            if (dt == "bool") {
              row_obj[hname] = (val == "true" || val == "1");
            } else if (dt.rfind("int", 0U) == 0U || dt.rfind("uint", 0U) == 0U) {
              try {
                row_obj[hname] = std::stoll(val);
              } catch (...) {
                row_obj[hname] = val;
              }
            } else if (dt.rfind("float", 0U) == 0U) {
              try {
                row_obj[hname] = std::stod(val);
              } catch (...) {
                row_obj[hname] = val;
              }
            } else {
              row_obj[hname] = val;
            }
          }
          rows_j.push_back(std::move(row_obj));
          ++row_idx;
        }
        Json cols_j = Json::array();
        for (const auto& h : headers) cols_j.push_back(h);
        const Json out_j = {
            {"columns", std::move(cols_j)},
            {"rows", std::move(rows_j)},
            {"row_offset", offset},
            {"row_limit", eff_limit},
            {"total_rows", total_rows},
        };
        resp.set_rows_json(out_j.dump());
      } else {
        std::string env_json;
        if (doc.ExportJsonTreeString(env_json, err)) {
          resp.set_rows_json(env_json);
        }
      }
    }
  }
}

void StationConfigService::DiffConditionPayloads(
    const muon::v1::DiffConditionPayloadsRequest& req,
    muon::v1::DiffConditionPayloadsResponse& resp) const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  resp.Clear();
  namespace v3 = muon::conditions::v3;
  v3::RegisterBuiltinConditionTypes();

  const fs::path db_path = impl_->conditions_db_file;
  std::unique_ptr<v3::SqliteConditionsStoreV3> store;
  std::string err;
  if (!v3::SqliteConditionsStoreV3::OpenReadOnly(db_path.string(), store, err)) {
    resp.set_ok(false);
    resp.set_message(err);
    return;
  }

  v3::ConditionsInspector inspector(std::shared_ptr<v3::SqliteConditionsStoreV3>(std::move(store)));
  v3::DiffQueryOpts opts{};
  opts.offset = req.offset();
  opts.limit = std::min<std::size_t>(v3::DiffQueryOpts::kMaxDiffRows,
                                     req.limit() == 0U ? v3::DiffQueryOpts::kMaxDiffRows : req.limit());
  if (req.has_chamber()) opts.chamber = req.chamber();
  if (req.has_view()) opts.view = req.view();

  if (!req.lhs_sha256().empty() && !req.rhs_sha256().empty()) {
    v3::ConditionDiffResult dres{};
    if (!inspector.DiffPayloads(req.lhs_sha256(), req.rhs_sha256(), opts, dres, err)) {
      resp.set_ok(false);
      resp.set_message(err);
      return;
    }
    resp.set_ok(true);
    resp.set_condition_type(dres.condition_type);
    resp.set_summary_json(dres.summary_json);
    resp.set_total_changed_rows(static_cast<std::uint32_t>(dres.total_changes));
    for (const auto& r : dres.rows) {
      auto* pr = resp.add_rows();
      pr->set_key(r.key);
      pr->set_field(r.field);
      pr->set_lhs_value(r.lhs_value);
      pr->set_rhs_value(r.rhs_value);
      if (r.has_delta_numeric) pr->set_delta(r.delta_numeric);
    }
    return;
  }

  const std::string lhs_set =
      req.lhs_set().empty() ? std::string(v3::kConditionSetLiveOnline) : req.lhs_set();
  const std::string rhs_set =
      req.rhs_set().empty() ? std::string(v3::kConditionSetLatestReconciled) : req.rhs_set();
  std::vector<v3::SetDiffSpanEntry> entries;
  if (!inspector.DiffConditionSets(lhs_set, rhs_set, req.from_utc_ns(),
                                   req.to_utc_ns() > req.from_utc_ns() ? req.to_utc_ns()
                                                                       : (NowUtcMs() * 1000000LL),
                                   opts, entries, err)) {
    resp.set_ok(false);
    resp.set_message(err);
    return;
  }
  resp.set_ok(true);
  resp.set_condition_type(req.condition_type());
  Json summary = Json::array();
  std::uint32_t total = 0U;
  for (const auto& e : entries) {
    if (!req.condition_type().empty() && e.condition_type != req.condition_type()) {
      continue;
    }
    summary.push_back({{"condition_type", e.condition_type},
                       {"lhs_sha256", e.lhs_sha256},
                       {"rhs_sha256", e.rhs_sha256}});
    if (e.semantic_diff.has_value()) {
      total += static_cast<std::uint32_t>(e.semantic_diff->total_changes);
      for (const auto& r : e.semantic_diff->rows) {
        if (resp.rows_size() >= static_cast<int>(opts.limit)) break;
        auto* pr = resp.add_rows();
        pr->set_key(r.key);
        pr->set_field(r.field);
        pr->set_lhs_value(r.lhs_value);
        pr->set_rhs_value(r.rhs_value);
        if (r.has_delta_numeric) pr->set_delta(r.delta_numeric);
      }
    }
  }
  resp.set_summary_json(summary.dump());
  resp.set_total_changed_rows(total);
}

void StationConfigService::ExportConditionsBundle(
    const muon::v1::ExportConditionsBundleRequest& req,
    muon::v1::ExportConditionsBundleResponse& resp) const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  resp.Clear();
  namespace v3 = muon::conditions::v3;
  v3::RegisterBuiltinConditionTypes();

  const fs::path db_path = impl_->conditions_db_file;
  std::unique_ptr<v3::SqliteConditionsStoreV3> store;
  std::string err;
  if (!v3::SqliteConditionsStoreV3::OpenReadOnly(db_path.string(), store, err)) {
    resp.set_ok(false);
    resp.set_message(err);
    return;
  }

  v3::StationMetaRecord sm{};
  if (!store->ReadStationMeta(sm, err)) {
    resp.set_ok(false);
    resp.set_message(err);
    return;
  }
  const std::int64_t now_ns = NowUtcMs() * 1000000LL;
  const std::string eff_station_id =
      sm.station_id.empty() ? impl_->opts.default_station_id : sm.station_id;
  const std::uint64_t export_bundle_seq =
      std::max<std::uint64_t>(1U, sm.last_applied_bundle_seq + 1U);

  std::vector<std::uint8_t> zbytes;
  const bool has_filter =
      !req.condition_set().empty() || !req.timeline().empty() || req.since_commit_seq() > 0;
  if (!has_filter) {
    v3::BundleMetaRecord bmeta{};
    bmeta.bundle_seq = export_bundle_seq;
    bmeta.target_station_id = eff_station_id;
    bmeta.activation_policy = "auto";
    bmeta.created_utc_ns = now_ns;
    if (!store->ExportZstdBundle(zbytes, err, bmeta)) {
      resp.set_ok(false);
      resp.set_message(err);
      return;
    }
  } else {
    v3::RegisterBuiltinConditionTypes();
    sm.deployment_tier = "portable_bundle";

    std::optional<v3::ConditionSetRecord> requested_cs;
    if (!req.condition_set().empty()) {
      v3::ConditionSetRecord cs{};
      if (!store->GetConditionSet(req.condition_set(), cs, err)) {
        resp.set_ok(false);
        resp.set_message("Unknown condition_set '" + req.condition_set() + "': " + err);
        return;
      }
      requested_cs = std::move(cs);
    }

    std::unique_ptr<v3::SqliteConditionsStoreV3> filtered;
    if (!v3::SqliteConditionsStoreV3::CreateInMemoryWriter(sm, filtered, err)) {
      resp.set_ok(false);
      resp.set_message(err);
      return;
    }

    std::vector<v3::ConditionTypeTraits> all_types;
    if (!store->ListRegisteredTypes(all_types, err)) {
      resp.set_ok(false);
      resp.set_message(err);
      return;
    }
    for (const auto& t : all_types) {
      if (!filtered->EnsureTypeRegistered(t, t.schema_json.empty() ? "{}" : t.schema_json,
                                          now_ns, err)) {
        resp.set_ok(false);
        resp.set_message(err);
        return;
      }
    }

    std::set<std::string> copied_payloads;
    for (const auto& t : all_types) {
      std::vector<v3::TimelineRecord> src_tls;
      if (!store->ListTimelines(t.condition_type, src_tls, err)) continue;

      std::vector<std::string> target_tls;
      if (requested_cs.has_value()) {
        const auto it = requested_cs->members.find(t.condition_type);
        if (it != requested_cs->members.end()) {
          if (req.timeline().empty() || it->second == req.timeline()) {
            target_tls.push_back(it->second);
          }
        }
      } else if (!req.timeline().empty()) {
        target_tls.push_back(req.timeline());
      } else {
        for (const auto& tl : src_tls) target_tls.push_back(tl.timeline);
      }

      for (const auto& tl_name : target_tls) {
        v3::TimelineRecord tl_rec{};
        bool found_tl = false;
        for (const auto& candidate : src_tls) {
          if (candidate.timeline == tl_name) {
            tl_rec = candidate;
            found_tl = true;
            break;
          }
        }
        if (!found_tl) continue;
        // Ensure parent timeline (e.g. `online` for `reconciled`/study branches) exists first
        // to satisfy `cond_timelines(condition_type, parent_timeline)` foreign key constraint.
        if (tl_rec.parent_timeline.has_value() && !tl_rec.parent_timeline->empty()) {
          for (const auto& p_cand : src_tls) {
            if (p_cand.timeline == *tl_rec.parent_timeline) {
              if (!filtered->EnsureTimeline(p_cand, err)) {
                resp.set_ok(false);
                resp.set_message(err);
                return;
              }
              break;
            }
          }
        }
        if (!filtered->EnsureTimeline(tl_rec, err)) {
          resp.set_ok(false);
          resp.set_message(err);
          return;
        }

        std::vector<v3::EffectiveWindow> wins;
        if (!store->ListWindowsInRange(t.condition_type, tl_name, 0, v3::kOpenEndedValidToNs,
                                       nullptr, wins, err)) {
          resp.set_ok(false);
          resp.set_message(err);
          return;
        }
        for (const auto& w : wins) {
          if (req.since_commit_seq() > 0 &&
              static_cast<std::int64_t>(w.origin_seq) <= req.since_commit_seq()) {
            continue;
          }
          if (!w.payload_sha256.empty() && copied_payloads.insert(w.payload_sha256).second) {
            v3::ConditionDocument doc;
            if (!store->LoadDocument(w.payload_sha256, "{}", doc, err)) {
              resp.set_ok(false);
              resp.set_message(err);
              return;
            }
            v3::PayloadFormat pfmt = (doc.repr_kind() == v3::ConditionReprKind::kArrowTable)
                                         ? v3::PayloadFormat::kArrowZst
                                         : v3::PayloadFormat::kJsonZst;
            v3::StoredPayloadInfo pinfo{};
            if (store->GetPayloadInfo(w.payload_sha256, pinfo, err)) {
              pfmt = pinfo.payload_format;
            }
            std::string dummy_sha;
            if (!filtered->PutPayload(doc, pfmt, w.committed_utc_ns, dummy_sha, err)) {
              resp.set_ok(false);
              resp.set_message(err);
              return;
            }
          }
          v3::WindowInsertSpec ins{};
          ins.condition_type = w.condition_type;
          ins.timeline = w.timeline;
          ins.valid_from_ns = w.raw_valid_from_ns;
          ins.valid_to_ns = w.raw_valid_to_ns;
          ins.is_epoch_promotion = w.is_epoch_promotion;
          ins.epoch_id = w.epoch_id;
          if (!w.payload_sha256.empty()) {
            ins.payload_sha256 = w.payload_sha256;
          } else {
            ins.is_revert_to_parent = true;
          }
          ins.boot_session_seq = std::nullopt;
          ins.observed_mono_ns = w.committed_utc_ns;
          v3::ClockQuality cq = v3::ClockQuality::kSyncedNtp;
          (void)v3::ParseClockQuality(w.clock_quality, cq);
          ins.clock_quality = cq;
          ins.committed_utc_ns = w.committed_utc_ns;
          ins.source_run_id = w.source_run_id;
          ins.campaign_id = w.campaign_id;
          ins.author = w.author;
          ins.calibration_json = w.calibration_json.empty() ? "{}" : w.calibration_json;
          std::uint64_t oseq = 0U, lseq = 0U;
          if (!filtered->InsertWindow(ins, oseq, lseq, err)) {
            resp.set_ok(false);
            resp.set_message(err);
            return;
          }
        }
      }
    }

    if (requested_cs.has_value()) {
      v3::ConditionSetRecord out_cs = *requested_cs;
      if (!req.timeline().empty()) {
        std::map<std::string, std::string> filtered_members;
        for (const auto& [k, v] : out_cs.members) {
          if (v == req.timeline()) filtered_members[k] = v;
        }
        out_cs.members = std::move(filtered_members);
      }
      if (!filtered->UpsertConditionSet(out_cs, out_cs.locked, err)) {
        resp.set_ok(false);
        resp.set_message(err);
        return;
      }
    } else {
      std::vector<v3::ConditionSetRecord> all_sets;
      if (store->ListConditionSets(all_sets, err)) {
        for (auto cs : all_sets) {
          if (!req.timeline().empty()) {
            std::map<std::string, std::string> fm;
            for (const auto& [k, v] : cs.members) {
              if (v == req.timeline()) fm[k] = v;
            }
            cs.members = std::move(fm);
          }
          if (!cs.members.empty()) {
            (void)filtered->UpsertConditionSet(cs, cs.locked, err);
          }
        }
      }
    }

    v3::BundleMetaRecord bmeta{};
    bmeta.bundle_seq = export_bundle_seq;
    bmeta.target_station_id = eff_station_id;
    bmeta.activation_policy = "auto";
    bmeta.created_utc_ns = now_ns;
    if (!filtered->ExportZstdBundle(zbytes, err, bmeta)) {
      resp.set_ok(false);
      resp.set_message(err);
      return;
    }
  }

  std::string sha;
  (void)v3::Sha256Hex(
      std::string_view(reinterpret_cast<const char*>(zbytes.data()), zbytes.size()), sha);

  if (req.inline_bytes()) {
    constexpr std::size_t kMaxInlineExportBytes = 16U * 1024U * 1024U;
    if (zbytes.size() > kMaxInlineExportBytes) {
      resp.set_ok(false);
      resp.set_message("Inline exported bundle exceeds 16 MiB limit");
      return;
    }
    resp.set_ok(true);
    resp.set_message("Exported v3 .cond.db.zst snapshot (inline)");
    resp.set_bundle_sha256(sha);
    resp.set_byte_size(static_cast<std::uint64_t>(zbytes.size()));
    resp.set_inline_zstd_bytes(zbytes.data(), zbytes.size());
    return;
  }

  static std::atomic<std::uint64_t> g_export_bundle_seq{0};
  const std::uint64_t uniq = g_export_bundle_seq.fetch_add(1ULL, std::memory_order_relaxed);
  std::error_code ec;
  const fs::path export_dir = impl_->conditions_dir / "exports";
  fs::create_directories(export_dir, ec);
  // Best-effort cleanup of stale export files older than 15 minutes.
  {
    const auto now_ft = fs::file_time_type::clock::now();
    std::error_code dec;
    for (const auto& entry : fs::directory_iterator(export_dir, dec)) {
      if (!entry.is_regular_file(dec)) continue;
      const std::string fname = entry.path().filename().string();
      if (fname.rfind("conditions_", 0U) != 0U) continue;
      const auto mtime = entry.last_write_time(dec);
      if (!dec && (now_ft - mtime) > std::chrono::minutes(15)) {
        std::error_code rec;
        fs::remove(entry.path(), rec);
      }
    }
  }
  const std::string tag = std::to_string(NowUtcMs()) + "_" + std::to_string(::getpid()) + "_" +
                          std::to_string(uniq);
  const fs::path tmp_file = export_dir / ("conditions_" + tag + ".tmp");
  const fs::path out_file = export_dir / ("conditions_" + tag + ".cond.db.zst");
  {
    std::ofstream ofs(tmp_file, std::ios::binary | std::ios::trunc);
    ofs.write(reinterpret_cast<const char*>(zbytes.data()),
              static_cast<std::streamsize>(zbytes.size()));
    ofs.flush();
    if (!ofs.good()) {
      fs::remove(tmp_file, ec);
      resp.set_ok(false);
      resp.set_message("Failed to write exported bundle file: " + out_file.string());
      return;
    }
  }
  fs::rename(tmp_file, out_file, ec);
  if (ec) {
    fs::remove(tmp_file, ec);
    resp.set_ok(false);
    resp.set_message("Failed to finalize exported bundle file: " + ec.message());
    return;
  }

  resp.set_ok(true);
  resp.set_message("Exported v3 .cond.db.zst snapshot");
  resp.set_staged_bundle_path(out_file.string());
  resp.set_bundle_sha256(sha);
  resp.set_byte_size(static_cast<std::uint64_t>(zbytes.size()));
}

void RegisterConfigServiceRpcHandlers(muon::backbone::ControlServer& endpoint,
                                      StationConfigService& service) {
  StationConfigService* svc_ptr = &service;
  auto require_engineer_if_gateway = [](const muon::backbone::ControlContext& rctx,
                                        muon::backbone::ControlStatus& err_out) -> bool {
    if (rctx.auth_source.rfind("gateway", 0U) == 0U &&
        rctx.role != "engineer" && rctx.role != "service") {
      err_out = muon::backbone::ControlStatus::FromErrorCode(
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
        [svc_ptr](const muon::backbone::ControlContext&, const muon::v1::GetStationConfigRequest& req,
                  muon::v1::StationConfigSnapshot& rep) {
          svc_ptr->GetStationConfig(req, rep);
          return muon::backbone::ControlStatus::Ok();
        });
    endpoint.register_handler<muon::v1::ValidateStationConfigRequest,
                              muon::v1::ValidateStationConfigResponse>(
        svc_name, "ValidateStationConfig",
        [svc_ptr](const muon::backbone::ControlContext&, const muon::v1::ValidateStationConfigRequest& req,
                  muon::v1::ValidateStationConfigResponse& rep) {
          svc_ptr->ValidateStationConfig(req, rep);
          return muon::backbone::ControlStatus::Ok();
        });
    endpoint
        .register_handler<muon::v1::ApplyStationConfigRequest, muon::v1::ApplyStationConfigResponse>(
            svc_name, "ApplyStationConfig",
            [svc_ptr, require_engineer_if_gateway](const muon::backbone::ControlContext& rctx,
                                                  const muon::v1::ApplyStationConfigRequest& req,
                                                  muon::v1::ApplyStationConfigResponse& rep) {
              muon::backbone::ControlStatus auth_err = muon::backbone::ControlStatus::Ok();
              if (!require_engineer_if_gateway(rctx, auth_err)) return auth_err;
              muon::v1::ApplyStationConfigRequest eff = req;
              if (!rctx.principal.empty() &&
                  (eff.author().empty() || rctx.auth_source.rfind("gateway", 0U) == 0U)) {
                eff.set_author(rctx.principal);
              }
              svc_ptr->ApplyStationConfig(eff, rep);
              return muon::backbone::ControlStatus::Ok();
            });
    endpoint.register_handler<muon::v1::RollbackStationConfigRequest,
                              muon::v1::ApplyStationConfigResponse>(
        svc_name, "RollbackStationConfig",
        [svc_ptr, require_engineer_if_gateway](const muon::backbone::ControlContext& rctx,
                                              const muon::v1::RollbackStationConfigRequest& req,
                                              muon::v1::ApplyStationConfigResponse& rep) {
          muon::backbone::ControlStatus auth_err = muon::backbone::ControlStatus::Ok();
          if (!require_engineer_if_gateway(rctx, auth_err)) return auth_err;
          muon::v1::RollbackStationConfigRequest eff = req;
          if (!rctx.principal.empty() &&
              (eff.author().empty() || rctx.auth_source.rfind("gateway", 0U) == 0U)) {
            eff.set_author(rctx.principal);
          }
          svc_ptr->RollbackStationConfig(eff, rep);
          return muon::backbone::ControlStatus::Ok();
        });
    endpoint.register_handler<muon::v1::PublishApprovedProfileRequest,
                              muon::v1::PublishApprovedProfileResponse>(
        svc_name, "PublishApprovedProfile",
        [svc_ptr, require_engineer_if_gateway](const muon::backbone::ControlContext& rctx,
                                              const muon::v1::PublishApprovedProfileRequest& req,
                                              muon::v1::PublishApprovedProfileResponse& rep) {
          muon::backbone::ControlStatus auth_err = muon::backbone::ControlStatus::Ok();
          if (!require_engineer_if_gateway(rctx, auth_err)) return auth_err;
          muon::v1::PublishApprovedProfileRequest eff = req;
          if (!rctx.principal.empty() &&
              (eff.profile().published_by().empty() ||
               rctx.auth_source.rfind("gateway", 0U) == 0U)) {
            eff.mutable_profile()->set_published_by(rctx.principal);
          }
          svc_ptr->PublishApprovedProfile(eff, rep);
          return muon::backbone::ControlStatus::Ok();
        });
    endpoint.register_handler<muon::v1::InitConditionsGenesisRequest,
                              muon::v1::InitConditionsGenesisResponse>(
        svc_name, "InitConditionsGenesis",
        [svc_ptr, require_engineer_if_gateway](const muon::backbone::ControlContext& rctx,
                                              const muon::v1::InitConditionsGenesisRequest& req,
                                              muon::v1::InitConditionsGenesisResponse& rep) {
          muon::backbone::ControlStatus auth_err = muon::backbone::ControlStatus::Ok();
          if (!require_engineer_if_gateway(rctx, auth_err)) return auth_err;
          muon::v1::InitConditionsGenesisRequest eff = req;
          if (!rctx.principal.empty() &&
              (eff.author().empty() || rctx.auth_source.rfind("gateway", 0U) == 0U)) {
            eff.set_author(rctx.principal);
          }
          svc_ptr->InitConditionsGenesis(eff, rep);
          return muon::backbone::ControlStatus::Ok();
        });
    endpoint.register_handler<muon::v1::QueryConditionsSwimlanesRequest,
                              muon::v1::QueryConditionsSwimlanesResponse>(
        svc_name, "QueryConditionsSwimlanes",
        [svc_ptr](const muon::backbone::ControlContext&,
                  const muon::v1::QueryConditionsSwimlanesRequest& req,
                  muon::v1::QueryConditionsSwimlanesResponse& rep) {
          svc_ptr->QueryConditionsSwimlanes(req, rep);
          return muon::backbone::ControlStatus::Ok();
        });
    endpoint.register_handler<muon::v1::GetConditionPayloadRequest,
                              muon::v1::GetConditionPayloadResponse>(
        svc_name, "GetConditionPayload",
        [svc_ptr](const muon::backbone::ControlContext&,
                  const muon::v1::GetConditionPayloadRequest& req,
                  muon::v1::GetConditionPayloadResponse& rep) {
          svc_ptr->GetConditionPayload(req, rep);
          return muon::backbone::ControlStatus::Ok();
        });
    endpoint.register_handler<muon::v1::DiffConditionPayloadsRequest,
                              muon::v1::DiffConditionPayloadsResponse>(
        svc_name, "DiffConditionPayloads",
        [svc_ptr](const muon::backbone::ControlContext&,
                  const muon::v1::DiffConditionPayloadsRequest& req,
                  muon::v1::DiffConditionPayloadsResponse& rep) {
          svc_ptr->DiffConditionPayloads(req, rep);
          return muon::backbone::ControlStatus::Ok();
        });
    endpoint.register_handler<muon::v1::ExportConditionsBundleRequest,
                              muon::v1::ExportConditionsBundleResponse>(
        svc_name, "ExportConditionsBundle",
        [svc_ptr](const muon::backbone::ControlContext&,
                  const muon::v1::ExportConditionsBundleRequest& req,
                  muon::v1::ExportConditionsBundleResponse& rep) {
          svc_ptr->ExportConditionsBundle(req, rep);
          return muon::backbone::ControlStatus::Ok();
        });
  }
}

}  // namespace muon::config_service
