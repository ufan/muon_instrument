#include "muon/conditions/v3/inspector_editor.hh"
#include "muon/conditions/v3/registry.hh"
#include "muon/conditions/v3/store.hh"
#include "muon/config_service/station_config_service.hh"
#include "muon/hal/device_map.hh"
#include "muon/instrument/conditions_bridge.hh"
#include "muon/instrument/station_host.hh"

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

#define EXPECT_TRUE(cond)                                                          \
  do {                                                                             \
    if (!(cond)) {                                                                 \
      std::cerr << "FAIL [" << __FILE__ << ":" << __LINE__ << "]: " #cond << "\n"; \
      std::exit(1);                                                                \
    }                                                                              \
  } while (0)

namespace {

namespace fs = std::filesystem;

struct ScopedTempDir {
  fs::path path;
  explicit ScopedTempDir(std::string_view tag)
      : path(fs::path("/tmp") /
             (std::string(tag) + "_" + std::to_string(static_cast<long>(::getpid())))) {
    std::error_code ec;
    fs::remove_all(path, ec);
    fs::create_directories(path, ec);
  }
  ~ScopedTempDir() {
    std::error_code ec;
    fs::remove_all(path, ec);
  }
};

void WriteText(const fs::path& p, std::string_view txt) {
  fs::create_directories(p.parent_path());
  std::ofstream ofs(p, std::ios::trunc | std::ios::binary);
  ofs.write(txt.data(), static_cast<std::streamsize>(txt.size()));
}

void TestValidateApplySafetyLockRollbackAndPublish() {
  ScopedTempDir tmp("muon_cfg_svc_unit");
  const fs::path cfg_dir = tmp.path / "station_cfg";
  fs::create_directories(cfg_dir);

  const std::string initial_topo =
      "schema_version = 1\n"
      "machine_id = \"shentie-bench-01\"\n"
      "[domains.daq]\n"
      "presence = \"required\"\n"
      "rpc_endpoint = \"ipc:///tmp/daq.ipc\"\n"
      "[domains.hv]\n"
      "presence = \"required\"\n"
      "rpc_endpoint = \"ipc:///tmp/hv.ipc\"\n";

  const std::string initial_extrinsics =
      "format = \"muon.condition.v1\"\n"
      "condition_type = \"station.extrinsics\"\n"
      "schema_id = \"station.extrinsics.v1\"\n"
      "[meta]\n"
      "author = \"cfg-svc-test\"\n"
      "created_utc = \"2026-12-22T00:00:00Z\"\n"
      "pedigree = \"COMMISSIONED\"\n"
      "[params]\n"
      "parent_frame_id = \"site_metric\"\n"
      "child_frame_id = \"detector_local\"\n"
      "site_origin_id = \"tunnel-a\"\n"
      "position_source = \"static_survey\"\n"
      "t_m = [0.0, 0.0, 0.0]\n"
      "q_xyzw = [0.0, 0.0, 0.0, 1.0]\n"
      "ring_pitch_m = 1.5\n"
      "[params.site_origin_wgs84]\n"
      "lat_deg = 22.543\n"
      "lon_deg = 114.057\n"
      "height_m = 0.0\n";

  const std::string initial_dev =
      "schema_version = 1\n"
      "machine_id = \"shentie-bench-01\"\n"
      "[buses.bus0]\n"
      "uri = \"rtu:///dev/ttyS5?baud=19200\"\n"
      "shared = true\n"
      "mux_listen_uri = \"tcp://127.0.0.1:15505\"\n"
      "[[devices]]\n"
      "component_id = \"hv_bias\"\n"
      "domain_instance = \"hv\"\n"
      "bus_id = \"bus0\"\n"
      "unit_id = 8\n"
      "driver_model = \"gen1_hv_4ch\"\n";

  const std::string initial_gw =
      "schema_version = 1\n"
      "[http]\n"
      "bind_host = \"0.0.0.0\"\n"
      "bind_port = 8080\n"
      "[ui]\n"
      "default_app = \"operator\"\n";

  WriteText(cfg_dir / "station_topology.toml", initial_topo);
  WriteText(cfg_dir / "station.extrinsics.cond.toml", initial_extrinsics);
  WriteText(cfg_dir / "device_map.toml", initial_dev);
  WriteText(cfg_dir / "gateway.toml", initial_gw);

  std::atomic<bool> daq_active{false};
  std::atomic<double> max_hv_v{0.0};

  muon::config_service::StationConfigServiceOptions opts{};
  opts.config_dir = cfg_dir.string();
  opts.safety_lock_callback = [&]() {
    muon::v1::ConfigSafetyLock lk;
    lk.set_daq_active(daq_active.load());
    lk.set_max_hv_abs_v(max_hv_v.load());
    lk.set_hv_active(max_hv_v.load() > 50.0);
    lk.set_locked(daq_active.load() || max_hv_v.load() > 50.0);
    return lk;
  };

  muon::config_service::StationConfigService svc(std::move(opts));

  // 1. GetStationConfig (fresh station without approved_profiles.json seeds 7 built-in profiles)
  {
    EXPECT_TRUE(!fs::exists(cfg_dir / "approved_profiles.json"));
    muon::v1::GetStationConfigRequest req;
    req.set_include_raw_toml(true);
    req.set_include_history(true);
    muon::v1::StationConfigSnapshot snap;
    svc.GetStationConfig(req, snap);
    EXPECT_TRUE(snap.station_id() == "shentie-bench-01");
    EXPECT_TRUE(snap.station_topology_toml() == initial_topo);
    EXPECT_TRUE(snap.device_map_toml() == initial_dev);
    EXPECT_TRUE(snap.gateway_toml() == initial_gw);
    EXPECT_TRUE(!snap.safety_lock().locked());
    EXPECT_TRUE(snap.site_params().at("site_origin_id") == "tunnel-a");

    EXPECT_TRUE(snap.approved_profiles_size() == 22);
    std::set<std::pair<std::string, std::string>> seen_builtins;
    for (const auto& ap : snap.approved_profiles()) {
      seen_builtins.emplace(ap.kind(), ap.profile_id());
      EXPECT_TRUE(ap.published_by() == "builtin");
      EXPECT_TRUE(!ap.content_toml().empty());
    }
    EXPECT_TRUE(seen_builtins.count({"recipe", "device_commissioning"}) == 1U);
    EXPECT_TRUE(seen_builtins.count({"pipeline", "T1_standard_muon"}) == 1U);
    EXPECT_TRUE(seen_builtins.count({"pipeline", "T2_noisy_pedestal_cm"}) == 1U);
    EXPECT_TRUE(seen_builtins.count({"pipeline", "T9_dut_calibration_bench"}) == 1U);
    EXPECT_TRUE(seen_builtins.count({"pipeline", "T10_qc_benchmark"}) == 1U);
    EXPECT_TRUE(seen_builtins.count({"qc", "field_target"}) == 1U);
    EXPECT_TRUE(seen_builtins.count({"qc", "open_sky_bench"}) == 1U);
    EXPECT_TRUE(seen_builtins.count({"qc", "tunnel_quiet"}) == 1U);
    EXPECT_TRUE(seen_builtins.count({"qc", "tunnel_excavating"}) == 1U);
    EXPECT_TRUE(seen_builtins.count({"qc", "canary_fast"}) == 1U);
    EXPECT_TRUE(seen_builtins.count({"qc", "underground_science_6p"}) == 1U);
    EXPECT_TRUE(seen_builtins.count({"conditions", "default_6plane_conditions"}) == 1U);
    EXPECT_TRUE(seen_builtins.count({"deployment_profile", "field_tbm"}) == 1U);
    EXPECT_TRUE(seen_builtins.count({"deployment_profile", "daq_only"}) == 1U);
    EXPECT_TRUE(seen_builtins.count({"recipe", "continuous_campaign"}) == 1U);
    EXPECT_TRUE(seen_builtins.count({"recipe", "cosmic_run"}) == 1U);

    // Selecting any seeded built-in profile must pass ValidateStationConfig on a fresh station!
    for (const char* pid : {"T1_standard_muon", "T2_noisy_pedestal_cm",
                            "T9_dut_calibration_bench", "T10_qc_benchmark"}) {
      muon::v1::ValidateStationConfigRequest vreq;
      vreq.set_active_pipeline_profile(pid);
      vreq.set_active_qc_profile("underground_science_6p");
      muon::v1::ValidateStationConfigResponse vresp;
      svc.ValidateStationConfig(vreq, vresp);
      EXPECT_TRUE(vresp.valid());
    }
  }

  // 2. ValidateStationConfig: catch broken bus reference & unapproved profile without disk mutation
  {
    muon::v1::ValidateStationConfigRequest vreq;
    vreq.set_device_map_toml(
        "schema_version = 1\n"
        "machine_id = \"shentie-bench-01\"\n"
        "[buses.bus0]\n"
        "uri = \"tcp://127.0.0.1:1502\"\n"
        "[[devices]]\n"
        "component_id = \"bad_dev\"\n"
        "domain_instance = \"hv\"\n"
        "bus_id = \"nonexistent_bus\"\n"
        "unit_id = 2\n"
        "driver_model = \"gen1_hv_4ch\"\n");
    vreq.set_active_pipeline_profile("unapproved_custom_dag_99");
    muon::v1::ValidateStationConfigResponse vresp;
    svc.ValidateStationConfig(vreq, vresp);
    EXPECT_TRUE(!vresp.valid());
    EXPECT_TRUE(vresp.diagnostics_size() >= 2);
    EXPECT_TRUE(!fs::exists(cfg_dir / ".revisions"));
  }

  // 3. PublishApprovedProfile: PipelineCompiler rejects invalid stage type, accepts valid DAG
  {
    muon::v1::PublishApprovedProfileRequest bad_pub;
    bad_pub.mutable_profile()->set_profile_id("bad_pipe_v1");
    bad_pub.mutable_profile()->set_kind("pipeline");
    bad_pub.mutable_profile()->set_content_toml(
        "[pipeline]\nname = \"bad\"\n[[stages]]\nid = \"s1\"\ntype = \"NonExistentStageType\"\n");
    muon::v1::PublishApprovedProfileResponse bad_resp;
    svc.PublishApprovedProfile(bad_pub, bad_resp);
#if defined(MUON_CONFIG_SERVICE_HAS_CORE) && MUON_CONFIG_SERVICE_HAS_CORE
    EXPECT_TRUE(!bad_resp.ok());
#endif

    muon::v1::PublishApprovedProfileRequest good_pub;
    auto* p = good_pub.mutable_profile();
    p->set_profile_id("T1_approved_custom");
    p->set_kind("pipeline");
    p->set_label("Approved Bench T1");
    p->set_published_by("physicist");
    p->set_content_toml(
        "[pipeline]\n"
        "name = \"T1_approved_custom\"\n"
        "[[sources]]\n"
        "id = \"primary\"\n"
        "kind = \"raw_dat\"\n"
        "[[stages]]\n"
        "id = \"fx3_framer\"\n"
        "type = \"Fx3PacketFramer\"\n"
        "from = [\"primary\"]\n"
        "[[stages]]\n"
        "id = \"decoder\"\n"
        "type = \"Adas1128Decoder\"\n"
        "from = [\"fx3_framer\"]\n");
    muon::v1::PublishApprovedProfileResponse good_resp;
    svc.PublishApprovedProfile(good_pub, good_resp);
    EXPECT_TRUE(good_resp.ok());
    EXPECT_TRUE(good_resp.published().profile_id() == "T1_approved_custom");

    // User-published profile merges on top of built-in profiles (11 + 1 = 12), and publishing an
    // override for an existing (kind, profile_id) deduplicates cleanly in-place (still 12)!
    muon::v1::PublishApprovedProfileRequest override_pub;
    auto* op = override_pub.mutable_profile();
    op->set_profile_id("open_sky_bench");
    op->set_kind("qc");
    op->set_label("Custom Site Open-Sky Bench");
    op->set_published_by("commissioner");
    op->set_content_toml("profile_id = \"open_sky_bench\"\n[stats]\nmin_events_qc = 250\n");
    muon::v1::PublishApprovedProfileResponse override_resp;
    svc.PublishApprovedProfile(override_pub, override_resp);
    EXPECT_TRUE(override_resp.ok());

    muon::v1::GetStationConfigRequest sreq;
    muon::v1::StationConfigSnapshot snap_after_pub;
    svc.GetStationConfig(sreq, snap_after_pub);
    EXPECT_TRUE(snap_after_pub.approved_profiles_size() == 23);
    int open_sky_count = 0;
    for (const auto& ap : snap_after_pub.approved_profiles()) {
      if (ap.kind() == "qc" && ap.profile_id() == "open_sky_bench") {
        ++open_sky_count;
        EXPECT_TRUE(ap.label() == "Custom Site Open-Sky Bench");
        EXPECT_TRUE(ap.published_by() == "commissioner");
      }
    }
    EXPECT_TRUE(open_sky_count == 1);
  }

  // 4. ApplyStationConfig when unlocked -> creates baseline + new revision atomically
  std::string rev1_id;
  {
    muon::v1::ApplyStationConfigRequest areq;
    areq.set_author("engineer");
    areq.set_comment("Switch to T1_approved_custom and update site_origin_id");
    areq.mutable_staged()->set_active_pipeline_profile("T1_approved_custom");
    (*areq.mutable_staged()->mutable_site_params())["site_origin_id"] = "tunnel-b-ring42";
    muon::v1::ApplyStationConfigResponse aresp;
    svc.ApplyStationConfig(areq, aresp);
    EXPECT_TRUE(aresp.ok());
    rev1_id = aresp.new_revision_id();
    EXPECT_TRUE(!rev1_id.empty());
    EXPECT_TRUE(aresp.snapshot().active_pipeline_profile() == "T1_approved_custom");
    EXPECT_TRUE(aresp.snapshot().site_params().at("site_origin_id") == "tunnel-b-ring42");
    EXPECT_TRUE(aresp.snapshot().history_size() == 2);  // rev-0000-initial + rev1
  }

  // 5. Safety Lock enforcement: |HV| = 880 V (> 50 V) MUST block hardware/bus mutations even with
  // force_safe_only = true, while allowing strictly safe UI metadata changes in gateway.toml!
  max_hv_v.store(-880.0);
  {
    muon::v1::ApplyStationConfigRequest hw_req;
    hw_req.set_author("engineer");
    hw_req.set_force_safe_only(true);
    hw_req.mutable_staged()->set_device_map_toml(
        "schema_version = 1\n"
        "machine_id = \"shentie-bench-01\"\n"
        "[buses.bus0]\n"
        "uri = \"tcp://127.0.0.1:19999\"\n"
        "[[devices]]\n"
        "component_id = \"hv_bias\"\n"
        "domain_instance = \"hv\"\n"
        "bus_id = \"bus0\"\n"
        "unit_id = 8\n"
        "driver_model = \"gen1_hv_4ch\"\n");
    muon::v1::ApplyStationConfigResponse hw_resp;
    svc.ApplyStationConfig(hw_req, hw_resp);
    EXPECT_TRUE(!hw_resp.ok());
    EXPECT_TRUE(hw_resp.snapshot().safety_lock().locked());

    // Safe UI metadata change (`[ui].default_app`) without force_safe_only -> blocked
    const std::string ui_only_gw =
        "schema_version = 1\n"
        "[http]\n"
        "bind_host = \"0.0.0.0\"\n"
        "bind_port = 8080\n"
        "[ui]\n"
        "default_app = \"monitor\"\n";

    muon::v1::ApplyStationConfigRequest ui_blocked;
    ui_blocked.set_force_safe_only(false);
    ui_blocked.mutable_staged()->set_gateway_toml(ui_only_gw);
    muon::v1::ApplyStationConfigResponse ui_blocked_resp;
    svc.ApplyStationConfig(ui_blocked, ui_blocked_resp);
    EXPECT_TRUE(!ui_blocked_resp.ok());

    // Safe UI metadata change WITH force_safe_only = true -> allowed!
    muon::v1::ApplyStationConfigRequest ui_allowed;
    ui_allowed.set_force_safe_only(true);
    ui_allowed.set_author("operator");
    ui_allowed.set_comment("Switch default UI surface to monitor");
    ui_allowed.mutable_staged()->set_gateway_toml(ui_only_gw);
    muon::v1::ApplyStationConfigResponse ui_allowed_resp;
    svc.ApplyStationConfig(ui_allowed, ui_allowed_resp);
    EXPECT_TRUE(ui_allowed_resp.ok());

    // Rollback while HV locked -> blocked!
    muon::v1::RollbackStationConfigRequest rb_locked;
    rb_locked.set_target_revision_id("rev-0000-initial");
    muon::v1::ApplyStationConfigResponse rb_locked_resp;
    svc.RollbackStationConfig(rb_locked, rb_locked_resp);
    EXPECT_TRUE(!rb_locked_resp.ok());
  }

  // 6. Ramp HV safe (10 V <= 50 V) & DAQ idle -> Rollback to rev-0000-initial succeeds!
  max_hv_v.store(10.0);
  daq_active.store(false);
  {
    muon::v1::RollbackStationConfigRequest rb_req;
    rb_req.set_target_revision_id("rev-0000-initial");
    rb_req.set_author("engineer");
    rb_req.set_reason("Restore initial commissioning baseline");
    muon::v1::ApplyStationConfigResponse rb_resp;
    svc.RollbackStationConfig(rb_req, rb_resp);
    EXPECT_TRUE(rb_resp.ok());
    EXPECT_TRUE(rb_resp.snapshot().active_pipeline_profile() == "T1_standard_muon");
    EXPECT_TRUE(rb_resp.snapshot().site_params().at("site_origin_id") == "tunnel-a");
    EXPECT_TRUE(rb_resp.snapshot().gateway_toml() == initial_gw);
  }
}

void TestStationHostConfigServiceRpcWiring() {
  ScopedTempDir tmp("muon_stationd_cfg_rpc");
  const fs::path cfg_dir = tmp.path / "cfg";
  const fs::path db_dir = tmp.path / "db";
  fs::create_directories(cfg_dir);

  WriteText(cfg_dir / "station_topology.toml",
            "schema_version = 1\n"
            "machine_id = \"stationd-cfg-host\"\n"
            "[domains.daq]\n"
            "presence = \"disabled\"\n"
            "[domains.dqm]\n"
            "presence = \"disabled\"\n"
            "[domains.hv]\n"
            "presence = \"optional\"\n");

  muon::instrument::StationHostConfig hcfg{};
  hcfg.mode = muon::instrument::StationMode::kSim;
  hcfg.config_dir = cfg_dir.string();
  hcfg.topology_path = (cfg_dir / "station_topology.toml").string();
  hcfg.db_dir = db_dir.string();
  hcfg.instance_id = "stationd-cfg-host";

  muon::instrument::StationHost host(hcfg);
  std::string err;
  EXPECT_TRUE(host.Start(err));
  EXPECT_TRUE(host.config_service() != nullptr);

  muon::backbone::ControlClient cli(*host.backbone_context(), host.rpc_endpoint());
  muon::v1::GetStationConfigRequest greq;
  greq.set_include_raw_toml(true);
  greq.set_include_history(true);
  const auto gres = cli.call<muon::v1::GetStationConfigRequest, muon::v1::StationConfigSnapshot>(
      "config", "GetStationConfig", greq);
  EXPECT_TRUE(gres.status.ok);
  EXPECT_TRUE(gres.reply.station_id() == "stationd-cfg-host");

  const auto gres_fq = cli.call<muon::v1::GetStationConfigRequest, muon::v1::StationConfigSnapshot>(
      "muon.v1.ConfigService", "GetStationConfig", greq);
  EXPECT_TRUE(gres_fq.status.ok);
  EXPECT_TRUE(gres_fq.reply.station_id() == "stationd-cfg-host");

  // [P0-1] Live StationHost boots with empty Day-0 conditions.db (bootstrap_required == true).
  // Calling ConfigService/InitConditionsGenesis with package_id must commission it cleanly!
  {
    muon::v1::GetStatusRequest st_req;
    const auto st0 = cli.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
        "instrument", "GetStatus", st_req);
    EXPECT_TRUE(st0.status.ok);
    EXPECT_TRUE(st0.reply.conditions_status().bootstrap_required());

    muon::v1::InitConditionsGenesisRequest gen_req;
    gen_req.set_package_id("shentie");
    gen_req.set_station_id("stationd-cfg-host");
    gen_req.set_author("day0_wizard");
    const auto gen_res =
        cli.call<muon::v1::InitConditionsGenesisRequest, muon::v1::InitConditionsGenesisResponse>(
            "config", "InitConditionsGenesis", gen_req);
    EXPECT_TRUE(gen_res.status.ok);
    EXPECT_TRUE(gen_res.reply.ok());
    EXPECT_TRUE(!gen_res.reply.conditions_status().bootstrap_required());

    const auto st1 = cli.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
        "instrument", "GetStatus", st_req);
    EXPECT_TRUE(st1.status.ok);
    EXPECT_TRUE(!st1.reply.conditions_status().bootstrap_required());

    // Calling InitConditionsGenesis a second time on already-commissioned store MUST fail!
    const auto gen_dup =
        cli.call<muon::v1::InitConditionsGenesisRequest, muon::v1::InitConditionsGenesisResponse>(
            "config", "InitConditionsGenesis", gen_req);
    EXPECT_TRUE(gen_dup.status.ok);
    EXPECT_TRUE(!gen_dup.reply.ok());
    EXPECT_TRUE(gen_dup.reply.code() == muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE);
  }
  cli.stop();

  host.Stop();
}

void TestShippedGatewayTomlConfigs() {
  const fs::path src_root(MUON_INSTRUMENT_SOURCE_DIR);
  struct ExpectedBundle {
    const char* name;
    const char* expected_config_rpc;
  };
  const ExpectedBundle kBundles[] = {
      {"shentie_device_3", "config = \"ipc:///tmp/muon-station.control.ipc\""},
      {"shentie_device_4", "config = \"ipc:///tmp/muon-station.control.ipc\""},
      {"muon_150test", "config = \"ipc:///tmp/muon-station.control.ipc\""},
      {"ok3568_replay_bench", "config = \"tcp://127.0.0.1:5570\""},
  };

  for (const auto& b : kBundles) {
    const fs::path bundle_dir = src_root / "config" / b.name;
    const fs::path gw_path = bundle_dir / "gateway.toml";
    EXPECT_TRUE(fs::is_regular_file(gw_path));
    std::ifstream ifs(gw_path, std::ios::in | std::ios::binary);
    std::ostringstream oss;
    oss << ifs.rdbuf();
    const std::string gw_toml = oss.str();

    EXPECT_TRUE(gw_toml.find(b.expected_config_rpc) != std::string::npos);
    EXPECT_TRUE(gw_toml.find("cors_allowed_origin = \"*\"") != std::string::npos);
    EXPECT_TRUE(gw_toml.find("default_app = \"operator\"") != std::string::npos);
    EXPECT_TRUE(gw_toml.find(
                    "enabled_apps = [\"monitor\", \"operator\", \"workbench\", \"lab\"]") !=
                std::string::npos);

    if (std::string_view(b.name) == "shentie_device_3" ||
        std::string_view(b.name) == "shentie_device_4" ||
        std::string_view(b.name) == "muon_150test" ||
        std::string_view(b.name) == "ok3568_replay_bench") {
      // [SYS-04] / [P2-3] Field & bench configs enforce OD-04 5-service RPC perimeter (no legacy domain keys).
      const std::set<std::string> kOd04Allowed = {
          "instrument", "config", "pipeline", "workbench_replay", "telemetry_history"};
      std::istringstream iss(gw_toml);
      std::string line;
      bool in_rpcs = false;
      while (std::getline(iss, line)) {
        const auto hash = line.find('#');
        if (hash != std::string::npos) line.resize(hash);
        auto trim = [](std::string s) {
          const auto a = s.find_first_not_of(" \t\r\n");
          if (a == std::string::npos) return std::string{};
          const auto z = s.find_last_not_of(" \t\r\n");
          return s.substr(a, z - a + 1);
        };
        line = trim(line);
        if (line.empty()) continue;
        if (line.front() == '[') {
          in_rpcs = (line == "[backbone.control_endpoints]");
          continue;
        }
        if (in_rpcs) {
          const auto eq = line.find('=');
          if (eq != std::string::npos) {
            std::string key = trim(line.substr(0, eq));
            if (key.size() >= 2 && key.front() == '"' && key.back() == '"') {
              key = key.substr(1, key.size() - 2);
            }
            EXPECT_TRUE(kOd04Allowed.count(key) == 1U);
          }
        }
      }
    }

    muon::config_service::StationConfigServiceOptions opts{};
    opts.config_dir = bundle_dir.string();
    muon::config_service::StationConfigService svc(std::move(opts));
    muon::v1::ValidateStationConfigRequest vreq;
    vreq.set_gateway_toml(gw_toml);
    muon::v1::ValidateStationConfigResponse vresp;
    svc.ValidateStationConfig(vreq, vresp);
    EXPECT_TRUE(vresp.valid());
  }
}

void TestStructuredSiteParamsPatching() {
  ScopedTempDir tmp("muon_cfg_site_params");
  const fs::path cfg_dir = tmp.path / "station_cfg";
  fs::create_directories(cfg_dir);

  WriteText(cfg_dir / "station_topology.toml",
            "schema_version = 1\n"
            "machine_id = \"bench-sp\"\n"
            "[domains.hv]\n"
            "presence = \"required\"\n"
            "rpc_endpoint = \"ipc:///tmp/hv.ipc\"\n"
            "[domains.\"env/internal\"]\n"
            "presence = \"optional\"\n"
            "rpc_endpoint = \"ipc:///tmp/env_i.ipc\"\n");
  WriteText(cfg_dir / "station.extrinsics.cond.toml",
            "format = \"muon.condition.v1\"\n"
            "condition_type = \"station.extrinsics\"\n"
            "schema_id = \"station.extrinsics.v1\"\n"
            "[params]\n"
            "parent_frame_id = \"site_metric\"\n"
            "child_frame_id = \"detector_local\"\n"
            "site_origin_id = \"orig\"\n"
            "t_m = [0.0, 0.0, 0.0]\n"
            "q_xyzw = [0.0, 0.0, 0.0, 1.0]\n");
  WriteText(cfg_dir / "device_map.toml",
            "schema_version = 1\n"
            "machine_id = \"bench-sp\"\n"
            "[buses.b0]\nuri = \"tcp://127.0.0.1:1502\"\n"
            "[[devices]]\ncomponent_id = \"hv0\"\ndomain_instance = \"hv\"\n"
            "bus_id = \"b0\"\nunit_id = 8\ndriver_model = \"gen1_hv_4ch\"\n");
  WriteText(cfg_dir / "gateway.toml",
            "schema_version = 1\n"
            "[http]\n"
            "bind_host = \"127.0.0.1\"\n"
            "bind_port = 8080\n"
            "cors_allowed_origin = \"http://localhost:8080\"\n");

  muon::config_service::StationConfigServiceOptions opts{};
  opts.config_dir = cfg_dir.string();
  muon::config_service::StationConfigService svc(std::move(opts));

  muon::v1::ApplyStationConfigRequest areq;
  areq.set_author("eng-sp");
  areq.set_comment("Structured site_params update across topology + gateway + device_map");
  auto& sp = *areq.mutable_staged()->mutable_site_params();
  sp["storage.mcap_root_dir"] = "/var/muon/mcap";
  sp["storage.low_disk_warn_gb"] = "12.5";
  sp["storage.low_disk_stop_gb"] = "3.0";
  sp["storage.ring_buffer_max_gb"] = "80.0";
  sp["domain_presence.env_internal"] = "required";
  sp["gateway.bind_host"] = "0.0.0.0";
  sp["gateway.http_port"] = "9090";
  sp["gateway.cors_allowed_origin"] = "https://ops.example";
  sp["device_map.machine_id"] = "bench-sp";
  sp["device_map.path"] = cfg_dir.string() + "/device_map.toml";

  muon::v1::ApplyStationConfigResponse aresp;
  svc.ApplyStationConfig(areq, aresp);
  EXPECT_TRUE(aresp.ok());
  const auto& snap = aresp.snapshot();
  EXPECT_TRUE(snap.site_params().at("storage.mcap_root_dir") == "/var/muon/mcap");
  EXPECT_TRUE(snap.site_params().at("storage.low_disk_warn_gb") == "12.5");
  EXPECT_TRUE(snap.site_params().at("storage.ring_buffer_max_gb") == "80.0");
  EXPECT_TRUE(snap.site_params().at("domain_presence.env_internal") == "required");
  EXPECT_TRUE(snap.site_params().at("gateway.bind_host") == "0.0.0.0");
  EXPECT_TRUE(snap.site_params().at("gateway.http_port") == "9090");
  EXPECT_TRUE(snap.gateway_toml().find("bind_port = 9090") != std::string::npos);
  EXPECT_TRUE(snap.station_topology_toml().find("required") != std::string::npos);
}

void TestConditionsV3ConfigServiceRpcsAndLegacySiteRejection() {
  ScopedTempDir tmp("muon_cfg_v3_rpcs");
  const fs::path cfg_dir = tmp.path / "station_cfg";
  const fs::path cond_dir = tmp.path / "cond_db";
  fs::create_directories(cfg_dir);
  fs::create_directories(cond_dir);

  WriteText(cfg_dir / "station_topology.toml",
            "schema_version = 1\n"
            "machine_id = \"shentie-v3-rpc\"\n"
            "[domains.daq]\n"
            "presence = \"required\"\n"
            "rpc_endpoint = \"ipc:///tmp/daq.ipc\"\n");
  WriteText(cfg_dir / "station.extrinsics.cond.toml",
            "format = \"muon.condition.v1\"\n"
            "condition_type = \"station.extrinsics\"\n"
            "schema_id = \"station.extrinsics.v1\"\n"
            "[meta]\nauthor = \"test\"\ncreated_utc = \"2026-12-22T00:00:00Z\"\n"
            "detector_model = \"shentie\"\npedigree = \"COMMISSIONED\"\n"
            "[params]\nparent_frame_id = \"site_metric\"\nchild_frame_id = \"detector_local\"\n"
            "site_origin_id = \"rpc-bench\"\nposition_source = \"static_survey\"\n"
            "t_m = [0.0, 0.0, 0.0]\nq_xyzw = [0.0, 0.0, 0.0, 1.0]\n"
            "cov_6x6 = [0,0,0,0,0,0, 0,0,0,0,0,0, 0,0,0,0,0,0, 0,0,0,0,0,0, 0,0,0,0,0,0, 0,0,0,0,0,0]\n"
            "[params.site_origin_wgs84]\nlat_deg = 22.5\nlon_deg = 114.0\nheight_m = 0.0\n");
  WriteText(cfg_dir / "device_map.toml",
            "schema_version = 1\nmachine_id = \"shentie-v3-rpc\"\n"
            "[buses.b0]\nuri = \"tcp://127.0.0.1:1502\"\n");
  WriteText(cfg_dir / "gateway.toml",
            "schema_version = 1\n[http]\nbind_host = \"127.0.0.1\"\nbind_port = 8080\n");

  muon::config_service::StationConfigServiceOptions opts{};
  opts.config_dir = cfg_dir.string();
  opts.conditions_dir = cond_dir.string();
  opts.default_station_id = "shentie-v3-rpc";
  muon::config_service::StationConfigService svc(std::move(opts));

  // 1. OD-05 negative test: [site] or site_origin_id inside station_topology.toml MUST be rejected.
  {
    muon::v1::ValidateStationConfigRequest vreq;
    vreq.set_station_topology_toml(
        "schema_version = 1\nmachine_id = \"bad\"\n[site]\nsite_origin_id = \"legacy\"\n");
    muon::v1::ValidateStationConfigResponse vresp;
    svc.ValidateStationConfig(vreq, vresp);
    EXPECT_TRUE(!vresp.valid());
    bool saw_od05 = false;
    for (const auto& d : vresp.diagnostics()) {
      if (d.message().find("OD-05") != std::string::npos ||
          d.field_path() == "site") {
        saw_od05 = true;
      }
    }
    EXPECT_TRUE(saw_od05);
  }

  // 2. InitConditionsGenesis -> initializes canonical v3 store at cond_dir/conditions.db
  {
    muon::v1::InitConditionsGenesisRequest greq;
    greq.set_package_id("shentie");
    greq.set_station_id("shentie-v3-rpc");
    greq.set_author("cfg_svc_test");
    muon::v1::InitConditionsGenesisResponse gresp;
    svc.InitConditionsGenesis(greq, gresp);
    EXPECT_TRUE(gresp.ok());
    EXPECT_TRUE(fs::is_regular_file(cond_dir / "conditions.db"));
  }

  // 3. QueryConditionsSwimlanes
  {
    muon::v1::QueryConditionsSwimlanesRequest qreq;
    qreq.set_condition_set("LIVE_ONLINE");
    qreq.add_condition_types("planar.geometry");
    muon::v1::QueryConditionsSwimlanesResponse qresp;
    svc.QueryConditionsSwimlanes(qreq, qresp);
    EXPECT_TRUE(qresp.ok());
    EXPECT_TRUE(qresp.series_size() >= 1);
    EXPECT_TRUE(qresp.series(0).spans_size() >= 1);
  }

  // 4. GetConditionPayload + DiffConditionPayloads
  std::string geom_sha;
  {
    muon::v1::GetConditionPayloadRequest preq;
    preq.set_condition_type("planar.geometry");
    preq.set_condition_set("LIVE_ONLINE");
    preq.set_include_rows(true);
    muon::v1::GetConditionPayloadResponse presp;
    svc.GetConditionPayload(preq, presp);
    EXPECT_TRUE(presp.ok());
    EXPECT_TRUE(!presp.payload_sha256().empty());
    EXPECT_TRUE(!presp.params_json().empty());
    geom_sha = presp.payload_sha256();

    muon::v1::DiffConditionPayloadsRequest dreq;
    dreq.set_condition_type("planar.geometry");
    dreq.set_lhs_sha256(geom_sha);
    dreq.set_rhs_sha256(geom_sha);
    muon::v1::DiffConditionPayloadsResponse dresp;
    svc.DiffConditionPayloads(dreq, dresp);
    EXPECT_TRUE(dresp.ok());
    EXPECT_TRUE(dresp.total_changed_rows() == 0U);
  }

  // 4b. [P2-1] GetConditionPayload pagination (`row_offset` + `row_limit`) on ArrowTable (`planar.pedestal`)
  {
    muon::v1::GetConditionPayloadRequest p1;
    p1.set_condition_type("planar.pedestal");
    p1.set_condition_set("LIVE_ONLINE");
    p1.set_include_rows(true);
    p1.set_row_offset(0U);
    p1.set_row_limit(5U);
    muon::v1::GetConditionPayloadResponse r1;
    svc.GetConditionPayload(p1, r1);
    EXPECT_TRUE(r1.ok());
    EXPECT_TRUE(r1.total_rows() > 15U);
    const auto j1 = nlohmann::json::parse(r1.rows_json(), nullptr, false);
    EXPECT_TRUE(j1.is_object() && j1.contains("rows") && j1["rows"].is_array());
    EXPECT_TRUE(j1["rows"].size() == 5U);

    muon::v1::GetConditionPayloadRequest p2 = p1;
    p2.set_row_offset(10U);
    p2.set_row_limit(5U);
    muon::v1::GetConditionPayloadResponse r2;
    svc.GetConditionPayload(p2, r2);
    EXPECT_TRUE(r2.ok());
    const auto j2 = nlohmann::json::parse(r2.rows_json(), nullptr, false);
    EXPECT_TRUE(j2.is_object() && j2.contains("rows") && j2["rows"].is_array());
    EXPECT_TRUE(j2["rows"].size() == 5U);
    EXPECT_TRUE(j2.value("row_offset", 999U) == 10U);
    EXPECT_TRUE(j1["rows"].dump() != j2["rows"].dump());
  }

  // 4c. [P1-2] Confine `package_id` in InitConditionsGenesis & `overlay_path` in QueryConditionsSwimlanes
  {
    for (const char* bad_pkg : {"../../etc", "/etc/passwd", "foo/bar", "a\\b"}) {
      muon::v1::InitConditionsGenesisRequest breq;
      breq.set_package_id(bad_pkg);
      breq.set_station_id("shentie-v3-rpc");
      muon::v1::InitConditionsGenesisResponse bresp;
      svc.InitConditionsGenesis(breq, bresp);
      EXPECT_TRUE(!bresp.ok());
      EXPECT_TRUE(bresp.code() == muon::v1::ERROR_CODE_INVALID_ARGUMENT);
    }
    for (const char* bad_ov : {"/etc/passwd", "/tmp/../etc/passwd"}) {
      muon::v1::QueryConditionsSwimlanesRequest qbad;
      qbad.set_condition_set("LIVE_ONLINE");
      qbad.add_condition_types("planar.geometry");
      qbad.set_overlay_path(bad_ov);
      muon::v1::QueryConditionsSwimlanesResponse qrbad;
      svc.QueryConditionsSwimlanes(qbad, qrbad);
      EXPECT_TRUE(!qrbad.ok());
    }

    // [P0-1] Round 10: package_toml [[payloads]] file confinement & zero temp residue
    const fs::path p0_cond = tmp.path / "cond_p0_pkg_toml";
    fs::create_directories(p0_cond);
    muon::config_service::StationConfigServiceOptions p0_opts{};
    p0_opts.config_dir = cfg_dir.string();
    p0_opts.conditions_dir = p0_cond.string();
    p0_opts.default_station_id = "shentie-v3-rpc";
    muon::config_service::StationConfigService p0_svc(std::move(p0_opts));
    for (const char* evil_file : {"/etc/passwd", "../outside.cond.toml"}) {
      muon::v1::InitConditionsGenesisRequest pt_req;
      pt_req.set_station_id("shentie-v3-rpc");
      pt_req.set_package_toml(
          "format = \"muon.condition_package.v1\"\n"
          "detector_model = \"shentie\"\n"
          "[[payloads]]\n"
          "condition_type = \"planar.alignment\"\n"
          "file = \"" +
          std::string(evil_file) + "\"\n");
      muon::v1::InitConditionsGenesisResponse pt_resp;
      p0_svc.InitConditionsGenesis(pt_req, pt_resp);
      EXPECT_TRUE(!pt_resp.ok());
      EXPECT_TRUE(pt_resp.code() == muon::v1::ERROR_CODE_INVALID_ARGUMENT);
      std::error_code tec;
      for (const auto& ent : fs::directory_iterator(p0_cond, tec)) {
        const auto fn = ent.path().filename().string();
        EXPECT_TRUE(fn.rfind("tmp_genesis_", 0U) != 0U);
        EXPECT_TRUE(fn.rfind("genesis_pkg_", 0U) != 0U);
      }
    }
  }

  // 5. ExportConditionsBundle -> returns valid zstd bundle readable via OpenInMemoryFromZstd
  {
    muon::v1::ExportConditionsBundleRequest ereq;
    ereq.set_condition_set("LIVE_ONLINE");
    ereq.set_inline_bytes(true);
    muon::v1::ExportConditionsBundleResponse eresp;
    svc.ExportConditionsBundle(ereq, eresp);
    EXPECT_TRUE(eresp.ok());
    EXPECT_TRUE(!eresp.inline_zstd_bytes().empty());
    EXPECT_TRUE(!eresp.bundle_sha256().empty());
    std::unique_ptr<muon::conditions::v3::SqliteConditionsStoreV3> mem;
    std::string merr;
    EXPECT_TRUE(muon::conditions::v3::SqliteConditionsStoreV3::OpenInMemoryFromZstd(
        eresp.inline_zstd_bytes(), mem, merr));
    std::optional<muon::conditions::v3::BundleMetaRecord> bmeta;
    EXPECT_TRUE(mem->ReadBundleMeta(bmeta, merr));
    EXPECT_TRUE(bmeta.has_value());
    EXPECT_TRUE(bmeta->bundle_seq >= 1U);
    EXPECT_TRUE(bmeta->target_station_id == "shentie-v3-rpc");
  }

  // 6. Concurrent ExportConditionsBundle across 8 threads -> 8 unique files, zero collision.
  {
    constexpr int kThreads = 8;
    std::vector<std::thread> workers;
    std::vector<muon::v1::ExportConditionsBundleResponse> resps(kThreads);
    for (int i = 0; i < kThreads; ++i) {
      workers.emplace_back([&, i]() {
        muon::v1::ExportConditionsBundleRequest ereq;
        ereq.set_condition_set("LIVE_ONLINE");
        ereq.set_timeline("online");
        ereq.set_inline_bytes(false);
        svc.ExportConditionsBundle(ereq, resps[i]);
      });
    }
    for (auto& th : workers) th.join();

    std::set<std::string> unique_paths;
    for (int i = 0; i < kThreads; ++i) {
      EXPECT_TRUE(resps[i].ok());
      EXPECT_TRUE(!resps[i].staged_bundle_path().empty());
      EXPECT_TRUE(fs::is_regular_file(resps[i].staged_bundle_path()));
      EXPECT_TRUE(unique_paths.insert(resps[i].staged_bundle_path()).second);
      std::ifstream ifs(resps[i].staged_bundle_path(), std::ios::binary);
      std::string file_bytes((std::istreambuf_iterator<char>(ifs)),
                             std::istreambuf_iterator<char>());
      std::unique_ptr<muon::conditions::v3::SqliteConditionsStoreV3> mem;
      std::string merr;
      EXPECT_TRUE(muon::conditions::v3::SqliteConditionsStoreV3::OpenInMemoryFromZstd(
          file_bytes, mem, merr));
    }
  }

  // 7. Filtered ExportConditionsBundle: honors condition_set, timeline, since_commit_seq,
  //    and rejects unknown condition_set cleanly.
  {
    muon::v1::ExportConditionsBundleRequest bad_req;
    bad_req.set_condition_set("NO_SUCH_SET");
    muon::v1::ExportConditionsBundleResponse bad_resp;
    svc.ExportConditionsBundle(bad_req, bad_resp);
    EXPECT_TRUE(!bad_resp.ok());

    std::unique_ptr<muon::conditions::v3::SqliteConditionsStoreV3> wstore;
    std::string werr;
    EXPECT_TRUE(muon::conditions::v3::SqliteConditionsStoreV3::OpenWriter(
        (cond_dir / "conditions.db").string(), wstore, werr));
    std::uint64_t max_seq_before = 0U;
    for (const auto& t : {"planar.channel_map", "planar.geometry", "planar.pedestal",
                          "planar.trigger_threshold", "planar.alignment",
                          "planar.trigger_logic"}) {
      std::vector<muon::conditions::v3::EffectiveWindow> tw;
      if (wstore->ListWindowsInRange(t, muon::conditions::v3::kTimelineReconciled, 0,
                                     muon::conditions::v3::kOpenEndedValidToNs, nullptr, tw,
                                     werr)) {
        for (const auto& w : tw) max_seq_before = std::max(max_seq_before, w.origin_seq);
      }
      if (wstore->ListWindowsInRange(t, muon::conditions::v3::kTimelineOnline, 0,
                                     muon::conditions::v3::kOpenEndedValidToNs, nullptr, tw,
                                     werr)) {
        for (const auto& w : tw) max_seq_before = std::max(max_seq_before, w.origin_seq);
      }
    }
    EXPECT_TRUE(max_seq_before > 0U);

    muon::conditions::v3::ConditionMeta delta_meta{};
    delta_meta.author = "delta_test";
    delta_meta.created_utc = "2026-12-22T01:00:00Z";
    delta_meta.detector_model = "shentie";
    delta_meta.pedigree = "COMMISSIONED";
    muon::conditions::v3::ConditionDocument delta_doc;
    EXPECT_TRUE(muon::conditions::v3::ConditionDocument::FromJsonTreeString(
        muon::conditions::v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1",
        delta_meta, std::nullopt,
        R"({"trigger_chambers_min":3,"fired_strips_min":2,"window_ticks":64,"deadtime_ticks":4})",
        delta_doc, werr));
    EXPECT_TRUE(muon::conditions::v3::ConditionsEditor::PutWindow(
        *wstore, muon::conditions::v3::PlanarTriggerLogic::kTypeId,
        muon::conditions::v3::kTimelineReconciled, 1790000000000000000LL, std::nullopt,
        delta_doc, 42U, "delta_test", "since_commit_seq_test", werr));
    wstore.reset();

    muon::v1::ExportConditionsBundleRequest dreq;
    dreq.set_condition_set("LATEST_RECONCILED");
    dreq.set_timeline("reconciled");
    dreq.set_since_commit_seq(static_cast<std::int64_t>(max_seq_before));
    dreq.set_inline_bytes(true);
    muon::v1::ExportConditionsBundleResponse dresp;
    svc.ExportConditionsBundle(dreq, dresp);
    if (!dresp.ok()) {
      std::cerr << "ExportConditionsBundle filtered error: " << dresp.message() << "\n";
    }
    EXPECT_TRUE(dresp.ok());
    std::unique_ptr<muon::conditions::v3::SqliteConditionsStoreV3> dmem;
    EXPECT_TRUE(muon::conditions::v3::SqliteConditionsStoreV3::OpenInMemoryFromZstd(
        dresp.inline_zstd_bytes(), dmem, werr));

    std::vector<muon::conditions::v3::EffectiveWindow> d_tl;
    EXPECT_TRUE(dmem->ListWindowsInRange(
        muon::conditions::v3::PlanarTriggerLogic::kTypeId,
        muon::conditions::v3::kTimelineReconciled, 0,
        muon::conditions::v3::kOpenEndedValidToNs, nullptr, d_tl, werr));
    EXPECT_TRUE(d_tl.size() == 1U);
    EXPECT_TRUE(d_tl[0].epoch_id == 42U);

    // Online timeline was filtered out by condition_set/timeline AND since_commit_seq!
    std::vector<muon::conditions::v3::EffectiveWindow> d_geom;
    if (dmem->ListWindowsInRange(muon::conditions::v3::PlanarGeometry::kTypeId,
                                 muon::conditions::v3::kTimelineOnline, 0,
                                 muon::conditions::v3::kOpenEndedValidToNs, nullptr, d_geom,
                                 werr)) {
      EXPECT_TRUE(d_geom.empty());
    }
    std::optional<muon::conditions::v3::BundleMetaRecord> dmeta;
    EXPECT_TRUE(dmem->ReadBundleMeta(dmeta, werr));
    EXPECT_TRUE(dmeta.has_value());
    EXPECT_TRUE(dmeta->bundle_seq >= 1U);
    EXPECT_TRUE(dmeta->target_station_id == "shentie-v3-rpc");
  }

  // 8. [SYS-01] + [SYS-02] Round 11 regression:
  //    (a) Day-0 uncommissioned DB with continuous stream rows (gas/attitude/extrinsics/context)
  //        MUST still allow InitConditionsGenesis with non-default station_id ([SYS-02]).
  //    (b) All stream/canary ConditionDocuments MUST carry non-empty meta.detector_model
  //        passing Draft 2020-12 envelope schema, AND ExportConditionsBundle (both unfiltered
  //        and filtered) MUST attach valid cond_bundle_meta (bundle_seq >= 1, target_station_id)
  //        so re-upload via InspectCandidateBundle + ApplySync2Bundle round-trips cleanly ([SYS-01]).
  {
    namespace v3 = muon::conditions::v3;
    const fs::path stream_cond = tmp.path / "cond_sys01_sys02";
    fs::create_directories(stream_cond);
    std::string berr;
    {
      muon::instrument::ConditionsBridge br;
      EXPECT_TRUE(br.Open(stream_cond.string(), "station-default", berr));

      muon::instrument::GasGainBridgeSample g{};
      g.observed_utc_ns = 1790001000000000000LL;
      g.box_temperature_c = 23.0;
      g.ambient_baro_kpa = 101.2;
      g.drift_voltage_v = 975.0;
      g.mesh_voltages_v = {495.0, 495.0, 495.0};
      bool emitted = false;
      std::string sha;
      EXPECT_TRUE(br.MaybeRecordGasGainEnv(g, "camp-r11", "run-r11", emitted, sha, berr));
      EXPECT_TRUE(emitted);

      muon::instrument::AttitudeInput att{};
      att.observed_utc_ns = 1790001001000000000LL;
      att.roll_deg = 0.2;
      att.pitch_deg = -0.1;
      att.yaw_deg = 12.0;
      EXPECT_TRUE(br.MaybeRecordDetectorAttitude(att, "camp-r11", "run-r11", emitted, sha, berr));
      EXPECT_TRUE(emitted);

      muon::instrument::SynthesizedExtrinsics ext{};
      ext.valid_from_utc_ns = 1790001002000000000LL;
      ext.site_origin_id = "r11-site";
      ext.x_m = 1.0;
      ext.y_m = 2.0;
      ext.z_m = 3.0;
      EXPECT_TRUE(
          br.MaybeRecordStationExtrinsics(ext, "camp-r11", "run-r11", true, emitted, sha, berr));
      EXPECT_TRUE(emitted);

      muon::instrument::ContextIntervalBridgeRecord ctx{};
      ctx.campaign_id = "camp-r11";
      ctx.start_utc_ns = 1790001003000000000LL;
      ctx.noise_level = "quiet";
      ctx.motion_state = "stationary";
      ctx.regime_label = "nominal";
      EXPECT_TRUE(br.RecordContextInterval(ctx, "run-r11", sha, berr));
      br.Close();
    }

    // [SYS-02]: Commissioning with non-default station_id AFTER stream rows must succeed!
    muon::config_service::StationConfigServiceOptions r11_opts{};
    r11_opts.config_dir = cfg_dir.string();
    r11_opts.conditions_dir = stream_cond.string();
    r11_opts.default_station_id = "shentie-r11-day0";
    muon::config_service::StationConfigService r11_svc(std::move(r11_opts));

    muon::v1::InitConditionsGenesisRequest greq;
    greq.set_package_id("shentie");
    greq.set_station_id("shentie-r11-day0");
    greq.set_author("r11_test");
    muon::v1::InitConditionsGenesisResponse gresp;
    r11_svc.InitConditionsGenesis(greq, gresp);
    if (!gresp.ok()) {
      std::cerr << "[SYS-02] InitConditionsGenesis error: " << gresp.message() << "\n";
    }
    EXPECT_TRUE(gresp.ok());
    EXPECT_TRUE(!gresp.conditions_status().bootstrap_required());
    {
      std::error_code tec;
      for (const auto& ent : fs::directory_iterator(stream_cond, tec)) {
        const auto fn = ent.path().filename().string();
        EXPECT_TRUE(fn.rfind("tmp_genesis_", 0U) != 0U);
      }
    }

    // Write valid 0x04 canary pedestal + threshold commit too (tests line 1400 detector_model).
    const fs::path ped_ecsv = tmp.path / "r11_ped.cond.ecsv";
    WriteText(ped_ecsv,
              "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
              "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
              "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
              "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
              "{\"datatype\": \"float64\", \"name\": \"mean_adc\"},"
              "{\"datatype\": \"float64\", \"name\": \"sigma_adc\"},"
              "{\"datatype\": \"string\", \"name\": \"status\"}], "
              "\"meta\": {\"condition_type\": \"planar.pedestal\", \"format\": \"muon.condition.v1\", "
              "\"meta\": {\"author\": \"r11\", \"created_utc\": \"2026-12-23T00:00:00Z\", "
              "\"detector_model\": \"shentie\", \"pedigree\": \"CALIBRATED\"}, "
              "\"params\": {\"polarity\": \"negative\"}, \"schema_id\": \"planar.pedestal.v1\"}}\n"
              "adm,chip,ch,mean_adc,sigma_adc,status\n0,0,0,16384.0,250.0,ok\n");
    const fs::path th_ecsv = tmp.path / "r11_th.cond.ecsv";
    WriteText(th_ecsv,
              "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
              "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
              "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
              "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
              "{\"datatype\": \"float64\", \"name\": \"pedestal_mean_adc\"},"
              "{\"datatype\": \"float64\", \"name\": \"threshold_delta_adc\"},"
              "{\"datatype\": \"bool\", \"name\": \"masked\"},"
              "{\"datatype\": \"string\", \"name\": \"mask_reason\"}], "
              "\"meta\": {\"condition_type\": \"planar.trigger_threshold\", \"format\": \"muon.condition.v1\", "
              "\"meta\": {\"author\": \"r11\", \"created_utc\": \"2026-12-23T00:00:00Z\", "
              "\"detector_model\": \"shentie\", \"pedigree\": \"CALIBRATED\"}, "
              "\"params\": {}, \"schema_id\": \"planar.trigger_threshold.v1\"}}\n"
              "adm,chip,ch,pedestal_mean_adc,threshold_delta_adc,masked,mask_reason\n"
              "0,0,0,16384.0,128.0,false,\n");
    {
      muon::instrument::ConditionsBridge br;
      EXPECT_TRUE(br.Open(stream_cond.string(), "shentie-r11-day0", berr));
      muon::instrument::ThresholdEpochRecord ep_rec{};
      ep_rec.campaign_id = "camp-r11";
      ep_rec.threshold_epoch_id = 2U;
      ep_rec.observed_utc_ns = 1790001004000000000LL;
      std::string ped_sha, th_sha;
      EXPECT_TRUE(br.CommitCanaryPedestalAndThresholdOnline(
          2U, "camp-r11", "run-r11-canary", ped_ecsv.string(), th_ecsv.string(), "frozen",
          ep_rec, ped_sha, th_sha, berr));
      br.Close();
    }

    // [SYS-01] Bug A check: EVERY stream & canary payload must have non-empty detector_model
    // and pass ValidateDocumentAgainstEmbeddedSchema.
    {
      std::unique_ptr<v3::SqliteConditionsStoreV3> st;
      EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenReadOnly(
          (stream_cond / "conditions.db").string(), st, berr));
      for (const char* ct : {v3::GasOperatingState::kTypeId, v3::StationAttitude::kTypeId,
                             v3::StationExtrinsics::kTypeId, v3::StationContext::kTypeId}) {
        std::vector<v3::EffectiveWindow> wins;
        EXPECT_TRUE(st->ListWindowsInRange(ct, v3::kTimelineOnline, 0, v3::kOpenEndedValidToNs,
                                           nullptr, wins, berr));
        EXPECT_TRUE(!wins.empty());
        v3::ConditionDocument doc;
        EXPECT_TRUE(st->LoadDocument(wins.back().payload_sha256, "{}", doc, berr));
        EXPECT_TRUE(!doc.meta().detector_model.empty());
        EXPECT_TRUE(v3::ValidateDocumentAgainstEmbeddedSchema(doc, berr));
      }
    }

    // [SYS-01] Bug B + Sync-2 re-upload round-trip (unfiltered GET /conditions/bundle equivalent).
    muon::v1::ExportConditionsBundleRequest xreq;
    xreq.set_inline_bytes(true);
    muon::v1::ExportConditionsBundleResponse xresp;
    r11_svc.ExportConditionsBundle(xreq, xresp);
    EXPECT_TRUE(xresp.ok());
    const std::vector<std::uint8_t> xbytes(xresp.inline_zstd_bytes().begin(),
                                           xresp.inline_zstd_bytes().end());
    {
      std::unique_ptr<v3::SqliteConditionsStoreV3> xmem;
      EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenInMemoryFromZstd(
          xresp.inline_zstd_bytes(), xmem, berr));
      std::optional<v3::BundleMetaRecord> xbmeta;
      EXPECT_TRUE(xmem->ReadBundleMeta(xbmeta, berr));
      EXPECT_TRUE(xbmeta.has_value());
      EXPECT_TRUE(xbmeta->bundle_seq >= 1U);
      EXPECT_TRUE(xbmeta->target_station_id == "shentie-r11-day0");
    }
    {
      muon::instrument::ConditionsBridge br;
      EXPECT_TRUE(br.Open(stream_cond.string(), "shentie-r11-day0", berr));
      bool ch_changed = false;
      std::string in_ch, in_geo;
      std::uint64_t bseq = 0U;
      EXPECT_TRUE(br.InspectCandidateBundle("", xbytes, ch_changed, in_ch, in_geo, bseq, berr));
      muon::instrument::Sync2ApplySummary asum{};
      EXPECT_TRUE(br.ApplySync2Bundle("", xbytes, "r11_roundtrip", "sys01_roundtrip", false,
                                      asum, berr));
      EXPECT_TRUE(asum.ok);
      br.Close();
    }
  }
}

void TestInlineExportAndActiveProfileSafetyLock() {
  const fs::path base =
      fs::path("/tmp") / ("muon_cfg_p1_sub1b_" + std::to_string(static_cast<long>(::getpid())));
  std::error_code ec;
  fs::remove_all(base, ec);
  fs::create_directories(base / "cfg", ec);
  fs::create_directories(base / "cond", ec);

  std::atomic<bool> hv_locked{false};
  muon::config_service::StationConfigServiceOptions opts{};
  opts.config_dir = (base / "cfg").string();
  opts.conditions_dir = (base / "cond").string();
  opts.default_station_id = "station-p1-1b";
  opts.safety_lock_callback = [&]() {
    muon::v1::ConfigSafetyLock lk;
    lk.set_locked(hv_locked.load());
    lk.set_hv_active(hv_locked.load());
    lk.set_max_hv_abs_v(hv_locked.load() ? 880.0 : 0.0);
    lk.set_reason(hv_locked.load() ? "|HV|=880 V > 50 V" : "idle");
    return lk;
  };
  muon::config_service::StationConfigService svc(std::move(opts));

  // Initialize a minimal v3 conditions store for ExportConditionsBundle(inline_bytes=true).
  {
    muon::instrument::ConditionsBridge br;
    std::string err;
    EXPECT_TRUE(br.Open((base / "cond").string(), "station-p1-1b", err));
    muon::instrument::GasGainBridgeSample g{};
    g.observed_utc_ns = 1'700'000'000'000'000'000LL;
    g.box_temperature_c = 23.0;
    g.ambient_baro_kpa = 101.2;
    g.drift_voltage_v = 975.0;
    g.mesh_voltages_v = {495.0, 495.0, 495.0};
    bool emitted = false;
    std::string sha;
    EXPECT_TRUE(br.MaybeRecordGasGainEnv(g, "camp-1b", "run-1b", emitted, sha, err));
    br.Close();
  }
  muon::v1::ExportConditionsBundleRequest ereq;
  ereq.set_inline_bytes(true);
  muon::v1::ExportConditionsBundleResponse eresp;
  svc.ExportConditionsBundle(ereq, eresp);
  EXPECT_TRUE(eresp.ok());
  EXPECT_TRUE(eresp.staged_bundle_path().empty());
  EXPECT_TRUE(!eresp.inline_zstd_bytes().empty());
  EXPECT_TRUE(!fs::exists(base / "cond" / "exports"));

  // PublishApprovedProfile rejects overwriting active deployment_profile while safety lock is on.
  hv_locked.store(true);
  muon::v1::PublishApprovedProfileRequest preq;
  auto* prof = preq.mutable_profile();
  prof->set_profile_id("field_tbm");
  prof->set_kind("deployment_profile");
  prof->set_content_toml("[deployment_profile]\nid = \"field_tbm\"\nlabel = \"Field TBM\"\n");
  muon::v1::PublishApprovedProfileResponse presp;
  svc.PublishApprovedProfile(preq, presp);
  EXPECT_TRUE(!presp.ok());
  EXPECT_TRUE(presp.message().find("safety lock") != std::string::npos);

  fs::remove_all(base, ec);
  std::cout << "  [PASS] inline ExportConditionsBundle leaves no export files + active profile safety lock\n";
}

void TestV2DeviceMapLosslessRoundTripAndValidation() {
  ScopedTempDir tmp("muon_cfg_svc_v2_dmap");
  const fs::path cfg_dir = tmp.path / "station_cfg";
  fs::create_directories(cfg_dir);

  WriteText(cfg_dir / "station_topology.toml",
            "schema_version = 1\n"
            "machine_id = \"gen2-bench-02\"\n"
            "[domains.hv]\npresence = \"required\"\n"
            "[domains.lv]\npresence = \"required\"\n"
            "[domains.\"env/internal\"]\npresence = \"optional\"\n");

  const std::string initial_v2_dev = R"toml(schema_version = 2
machine_id = "gen2-bench-02"

[buses.bus_psb_rs485]
uri = "rtu:///dev/ttyS5?baud=115200&parity=N&data=8&stop=1"
shared = true
mux_listen_uri = "tcp://127.0.0.1:15505"
timeout_ms = 250

[boards.hvb_1]
bus_id = "bus_psb_rs485"
model = "jw_hvb"
address = { slave_id = 1 }
[boards.hvb_1.params]
firmware_profile = "rev_b"

[boards.hvb_2]
bus_id = "bus_psb_rs485"
model = "jw_hvb"
address = { slave_id = 2 }

[boards.lvb_1]
bus_id = "bus_psb_rs485"
model = "jw_lvb"
address = { slave_id = 3 }

[[bindings]]
domain_instance = "hv"
backend = "psb_hv"
poll_ms = 200
[bindings.params]
channels = [
  { id = "mesh_top", role = "mesh", board = "hvb_1", ch = 0, polarity = "positive" },
  { id = "drift_cathode", role = "drift", board = "hvb_2", ch = 1, polarity = "negative" },
]

[[bindings]]
domain_instance = "lv"
backend = "psb_lv"
poll_ms = 500
[bindings.params]
board = "lvb_1"
rails = [
  { ch = 0, id = "ipc", label = "OK3568 Host", nominal_voltage_v = 12.0, policy_protected_on = true },
]
)toml";
  WriteText(cfg_dir / "device_map.toml", initial_v2_dev);

  muon::config_service::StationConfigServiceOptions opts{};
  opts.config_dir = cfg_dir.string();
  muon::config_service::StationConfigService svc(std::move(opts));

  // 1) Duplicate slave_id or dangling board ref in device_map.v2_json MUST fail preflight!
  {
    nlohmann::json bad_v2 = {
        {"schema_version", 2},
        {"boards",
         {{{"board_id", "hvb_1"},
           {"bus_id", "bus_psb_rs485"},
           {"bus_uri", "rtu:///dev/ttyS5?baud=115200&parity=N&data=8&stop=1"},
           {"model", "jw_hvb"},
           {"slave_id", 2}},
          {{"board_id", "hvb_2"},
           {"bus_id", "bus_psb_rs485"},
           {"bus_uri", "rtu:///dev/ttyS5?baud=115200&parity=N&data=8&stop=1"},
           {"model", "jw_hvb"},
           {"slave_id", 2}}}},
        {"bindings",
         {{{"domain_instance", "hv"}, {"backend", "psb_hv"}, {"board", "missing_board"}}}},
    };
    muon::v1::ValidateStationConfigRequest vreq;
    (*vreq.mutable_site_params())["device_map.v2_json"] = bad_v2.dump();
    muon::v1::ValidateStationConfigResponse vresp;
    svc.ValidateStationConfig(vreq, vresp);
    EXPECT_TRUE(!vresp.valid());
    EXPECT_TRUE(vresp.diagnostics_size() >= 2);
  }

  // 2) ApplyStationConfig with device_map.v2_json updates board slave_id & adds env/internal
  // sharing hvb_1 WITHOUT clobbering schema_version=2 into v1 [[devices]] and WITHOUT losing
  // bus shared/mux_listen_uri/timeout_ms, [boards.hvb_1.params], or hv/lv nested arrays!
  {
    nlohmann::json good_v2 = {
        {"schema_version", 2},
        {"boards",
         {{{"board_id", "hvb_1"},
           {"bus_id", "bus_psb_rs485"},
           {"bus_uri", "rtu:///dev/ttyS5?baud=230400&parity=N&data=8&stop=1"},
           {"model", "jw_hvb"},
           {"slave_id", 11}},
          {{"board_id", "hvb_2"},
           {"bus_id", "bus_psb_rs485"},
           {"bus_uri", "rtu:///dev/ttyS5?baud=230400&parity=N&data=8&stop=1"},
           {"model", "jw_hvb"},
           {"slave_id", 12}},
          {{"board_id", "lvb_1"},
           {"bus_id", "bus_psb_rs485"},
           {"bus_uri", "rtu:///dev/ttyS5?baud=230400&parity=N&data=8&stop=1"},
           {"model", "jw_lvb"},
           {"slave_id", 13}}}},
        {"bindings",
         {{{"domain_instance", "hv"}, {"backend", "psb_hv"}, {"poll_ms", 200}},
          {{"domain_instance", "lv"}, {"backend", "psb_lv"}, {"poll_ms", 500}, {"board", "lvb_1"}},
          {{"domain_instance", "env/internal"},
           {"backend", "psb_ext_env"},
           {"poll_ms", 500},
           {"params_toml", "board = \"hvb_1\"\nzone = \"internal\"\n"}}}},
    };
    muon::v1::ApplyStationConfigRequest areq;
    areq.set_author("commissioner");
    areq.set_comment("Update v2 PSB board addresses and add env/internal binding");
    (*areq.mutable_staged()->mutable_site_params())["device_map.machine_id"] = "gen2-bench-02";
    (*areq.mutable_staged()->mutable_site_params())["device_map.v2_json"] = good_v2.dump();
    muon::v1::ApplyStationConfigResponse aresp;
    svc.ApplyStationConfig(areq, aresp);
    EXPECT_TRUE(aresp.ok());

    const std::string saved_toml = aresp.snapshot().device_map_toml();
    EXPECT_TRUE(saved_toml.find("[[devices]]") == std::string::npos);

    muon::hal::DeviceMap parsed_map;
    std::string merr;
    EXPECT_TRUE(muon::hal::LoadDeviceMapFromTomlString(saved_toml, parsed_map, merr));
    EXPECT_TRUE(parsed_map.schema_version == 2);
    EXPECT_TRUE(parsed_map.devices.empty());
    EXPECT_TRUE(parsed_map.boards.size() == 3U);
    EXPECT_TRUE(parsed_map.bindings.size() == 3U);

    const auto* bus = parsed_map.FindBus("bus_psb_rs485");
    EXPECT_TRUE(bus != nullptr);
    EXPECT_TRUE(bus->uri.find("baud=230400") != std::string::npos);
    EXPECT_TRUE(bus->shared);
    EXPECT_TRUE(bus->mux_listen_uri == "tcp://127.0.0.1:15505");
    EXPECT_TRUE(bus->timeout_ms == 250);

    const auto* hvb1 = parsed_map.FindBoard("hvb_1");
    EXPECT_TRUE(hvb1 != nullptr && hvb1->slave_id.value_or(0) == 11U);
    EXPECT_TRUE(hvb1->params_json.find("rev_b") != std::string::npos);

    const auto* hv_bnd = parsed_map.FindBinding("hv");
    EXPECT_TRUE(hv_bnd != nullptr && hv_bnd->backend == "psb_hv");
    EXPECT_TRUE(hv_bnd->params_json.find("drift_cathode") != std::string::npos);

    const auto* lv_bnd = parsed_map.FindBinding("lv");
    EXPECT_TRUE(lv_bnd != nullptr && lv_bnd->params_json.find("policy_protected_on") != std::string::npos);

    const auto* env_bnd = parsed_map.FindBinding("env/internal");
    EXPECT_TRUE(env_bnd != nullptr && env_bnd->backend == "psb_ext_env");
    EXPECT_TRUE(env_bnd->params_json.find("hvb_1") != std::string::npos);
  }
  std::cout << "  [PASS] device_map.toml schema_version=2 lossless round-trip and validation\n";
}

}  // namespace

int main() {
  TestValidateApplySafetyLockRollbackAndPublish();
  TestStationHostConfigServiceRpcWiring();
  TestShippedGatewayTomlConfigs();
  TestStructuredSiteParamsPatching();
  TestConditionsV3ConfigServiceRpcsAndLegacySiteRejection();
  TestInlineExportAndActiveProfileSafetyLock();
  TestV2DeviceMapLosslessRoundTripAndValidation();
  std::cout << "instrument.config_service_test PASS\n";
  return 0;
}
