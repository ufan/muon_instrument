#include "muon/config_service/station_config_service.hh"
#include "muon/instrument/station_host.hh"

#include <unistd.h>

#include <atomic>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>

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
      "[site]\n"
      "site_origin_id = \"tunnel-a\"\n"
      "origin_lat_deg = 22.543\n"
      "origin_lon_deg = 114.057\n"
      "ring_pitch_m = 1.5\n"
      "[domains.daq]\n"
      "presence = \"required\"\n"
      "rpc_endpoint = \"ipc:///tmp/daq.ipc\"\n"
      "[domains.hv]\n"
      "presence = \"required\"\n"
      "rpc_endpoint = \"ipc:///tmp/hv.ipc\"\n";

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

  // 1. GetStationConfig
  {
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

  muon::bb::RpcClient cli(*host.backbone_context(), host.rpc_endpoint());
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
  cli.stop();

  host.Stop();
}

}  // namespace

int main() {
  TestValidateApplySafetyLockRollbackAndPublish();
  TestStationHostConfigServiceRpcWiring();
  std::cout << "instrument.config_service_test PASS\n";
  return 0;
}
