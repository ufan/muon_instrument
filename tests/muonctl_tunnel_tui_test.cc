#include "muon/backbone/backbone.hh"
#include "muon/config_service/station_config_service.hh"
#include "muon/hal/mbusd_server.hh"
#include "muon/instrument/overview_helpers.hh"
#include "muon/v1/instrument_control.pb.h"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/env.pb.h"
#include "muon/v1/gas.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/lv.pb.h"
#include "muon/v1/pose.pb.h"
#include "muon/v1/telemetry.pb.h"
#include "muonctl_hw.hh"
#include "muonctl_support.hh"
#include "muonctl_tui.hh"
#if defined(MUON_TEST_HAS_ONLINE_PIPE)
#include "muon/online_pipe/online_pipe_app.hh"
#endif

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sqlite3.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

#define EXPECT_TRUE(cond)                                                              \
  do {                                                                                 \
    if (!(cond)) {                                                                     \
      std::cerr << "FAIL [" << __FILE__ << ":" << __LINE__ << "]: " #cond << "\n";     \
      std::exit(1);                                                                    \
    }                                                                                  \
  } while (0)

namespace {

namespace fs = std::filesystem;
using Json = nlohmann::json;

struct CmdCapture {
  int exit_code{-1};
  std::string out{};
  std::string err{};
};

CmdCapture RunMuonctlProcess(const std::vector<std::string>& args,
                             const std::vector<std::pair<std::string, std::string>>& env_overrides = {},
                             const std::string& cwd = {}) {
  const std::string bin = MUON_CTL_BIN_HINT;
  int out_pipe[2]{-1, -1};
  int err_pipe[2]{-1, -1};
  EXPECT_TRUE(::pipe(out_pipe) == 0);
  EXPECT_TRUE(::pipe(err_pipe) == 0);

  const pid_t pid = ::fork();
  EXPECT_TRUE(pid >= 0);
  if (pid == 0) {
    ::close(out_pipe[0]);
    ::close(err_pipe[0]);
    ::dup2(out_pipe[1], STDOUT_FILENO);
    ::dup2(err_pipe[1], STDERR_FILENO);
    ::close(out_pipe[1]);
    ::close(err_pipe[1]);

    if (!cwd.empty()) {
      if (::chdir(cwd.c_str()) != 0) {
        _exit(126);
      }
    }
    for (const auto& [k, v] : env_overrides) {
      if (v == "__UNSET__") {
        ::unsetenv(k.c_str());
      } else {
        ::setenv(k.c_str(), v.c_str(), 1);
      }
    }

    std::vector<std::string> full;
    full.reserve(args.size() + 1U);
    full.push_back(bin);
    full.insert(full.end(), args.begin(), args.end());

    std::vector<char*> argv;
    argv.reserve(full.size() + 1U);
    for (auto& s : full) {
      argv.push_back(s.data());
    }
    argv.push_back(nullptr);
    ::execv(argv[0], argv.data());
    _exit(127);
  }

  ::close(out_pipe[1]);
  ::close(err_pipe[1]);

  std::string stdout_data;
  std::string stderr_data;
  std::thread t_err([&]() {
    char buf[4096];
    for (;;) {
      const ssize_t n = ::read(err_pipe[0], buf, sizeof(buf));
      if (n <= 0) break;
      stderr_data.append(buf, static_cast<std::size_t>(n));
    }
  });
  {
    char buf[4096];
    for (;;) {
      const ssize_t n = ::read(out_pipe[0], buf, sizeof(buf));
      if (n <= 0) break;
      stdout_data.append(buf, static_cast<std::size_t>(n));
    }
  }
  t_err.join();
  ::close(out_pipe[0]);
  ::close(err_pipe[0]);

  int status = 0;
  EXPECT_TRUE(::waitpid(pid, &status, 0) == pid);
  CmdCapture cap{};
  cap.exit_code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
  cap.out = std::move(stdout_data);
  cap.err = std::move(stderr_data);
  return cap;
}

std::size_t CountHighBytes(std::string_view s) {
  std::size_t count = 0U;
  for (char ch : s) {
    if (static_cast<unsigned char>(ch) >= 0x80U) {
      ++count;
    }
  }
  return count;
}

bool ContainsBrailleUtf8Glyph(std::string_view s) {
  for (std::size_t i = 0U; i + 2U < s.size(); ++i) {
    const auto b0 = static_cast<unsigned char>(s[i]);
    const auto b1 = static_cast<unsigned char>(s[i + 1U]);
    const auto b2 = static_cast<unsigned char>(s[i + 2U]);
    // Unicode Braille Patterns U+2800..U+28FF encode as E2 A0..A3 80..BF in UTF-8
    if (b0 == 0xE2U && (b1 >= 0xA0U && b1 <= 0xA3U) && (b2 >= 0x80U && b2 <= 0xBFU)) {
      if (!(b1 == 0xA0U && b2 == 0x80U)) {  // non-empty Braille dot mask U+2801..U+28FF
        return true;
      }
    }
  }
  return false;
}

void TestTopologyParsingAndAutoDiscovery() {
  const std::string base = "/tmp/muonctl_topo_test_" + std::to_string(::getpid());
  fs::remove_all(base);
  fs::create_directories(base + "/xdg");
  fs::create_directories(base + "/cwd_test");

  // 1. Verify ipc://%t expansion with XDG_RUNTIME_DIR and fallback /run/user/<uid>.
  ::setenv("XDG_RUNTIME_DIR", (base + "/xdg/").c_str(), 1);
  EXPECT_TRUE(muon::instrument::cli::ExpandRuntimeDirUri("ipc://%t/muon/station_rpc.ipc") ==
              "ipc://" + base + "/xdg/muon/station_rpc.ipc");
  ::unsetenv("XDG_RUNTIME_DIR");
  const std::string expected_uid_rt =
      "/run/user/" + std::to_string(static_cast<unsigned long>(::geteuid()));
  EXPECT_TRUE(muon::instrument::cli::ExpandRuntimeDirUri("ipc://%t/muon/state.ipc") ==
              "ipc://" + expected_uid_rt + "/muon/state.ipc");

  // 2. Write a station_topology.toml using ipc://%t specifiers and per-service endpoints.
  ::setenv("XDG_RUNTIME_DIR", (base + "/xdg").c_str(), 1);
  const std::string topo_file = base + "/cwd_test/station_topology.toml";
  {
    std::ofstream ofs(topo_file);
    ofs << "schema_version = 1\n"
        << "machine_id = \"ok3568-tunnel-03\"\n"
        << "[station]\n"
        << "rpc_endpoint = \"ipc://%t/station_rpc.ipc\"\n"
        << "state_endpoint = \"ipc://%t/station_state.ipc\"\n"
        << "[domains.daq]\n"
        << "presence = \"required\"\n"
        << "rpc_endpoint = \"ipc://%t/daq_rpc.ipc\"\n"
        << "state_endpoint = \"ipc://%t/daq_state.ipc\"\n"
        << "[domains.dqm]\n"
        << "presence = \"optional\"\n"
        << "rpc_endpoint = \"ipc://%t/pipe_rpc.ipc\"\n"
        << "state_endpoint = \"ipc://%t/pipe_state.ipc\"\n"
        << "[domains.replay]\n"
        << "presence = \"optional\"\n"
        << "rpc_endpoint = \"ipc://%t/replay_rpc.ipc\"\n"
        << "[domains.hv]\n"
        << "presence = \"required\"\n"
        << "rpc_endpoint = \"ipc://%t/hv_rpc.ipc\"\n"
        << "state_endpoint = \"ipc://%t/hv_state.ipc\"\n"
        << "[domains.gas]\n"
        << "presence = \"disabled\"\n";
  }

  // Explicit --topology load
  {
    muon::instrument::cli::MuonctlEndpointOverrides ov{};
    ov.explicit_topology_path = topo_file;
    muon::instrument::cli::MuonctlResolvedTopology resolved{};
    std::string err;
    EXPECT_TRUE(muon::instrument::cli::ResolveMuonctlEndpoints(ov, resolved, err));
    EXPECT_TRUE(resolved.topology_loaded);
    EXPECT_TRUE(resolved.topology.machine_id == "ok3568-tunnel-03");
    EXPECT_TRUE(resolved.station_rpc == "ipc://" + base + "/xdg/station_rpc.ipc");
    EXPECT_TRUE(resolved.station_state == "ipc://" + base + "/xdg/station_state.ipc");
    EXPECT_TRUE(resolved.daq_rpc == "ipc://" + base + "/xdg/daq_rpc.ipc");
    EXPECT_TRUE(resolved.pipe_rpc == "ipc://" + base + "/xdg/pipe_rpc.ipc");
    EXPECT_TRUE(resolved.pipe_state == "ipc://" + base + "/xdg/pipe_state.ipc");
    EXPECT_TRUE(resolved.replay_rpc == "ipc://" + base + "/xdg/replay_rpc.ipc");
    EXPECT_TRUE(resolved.RpcForService("hv") == "ipc://" + base + "/xdg/hv_rpc.ipc");
    EXPECT_TRUE(resolved.RpcForService("HvService") == "ipc://" + base + "/xdg/hv_rpc.ipc");
    EXPECT_TRUE(resolved.RpcForService("PipelineService") == "ipc://" + base + "/xdg/pipe_rpc.ipc");
  }

  // Explicit --state-sub and --rpc CLI flags must override station_topology.toml!
  {
    muon::instrument::cli::MuonctlEndpointOverrides ov{};
    ov.explicit_topology_path = topo_file;
    ov.has_rpc_override = true;
    ov.rpc_override = "ipc://%t/override_rpc.ipc";
    ov.has_state_sub_override = true;
    ov.state_sub_override = "ipc://%t/override_state.ipc";
    muon::instrument::cli::MuonctlResolvedTopology resolved{};
    std::string err;
    EXPECT_TRUE(muon::instrument::cli::ResolveMuonctlEndpoints(ov, resolved, err));
    EXPECT_TRUE(resolved.RpcForService("hv") == "ipc://" + base + "/xdg/override_rpc.ipc");
    EXPECT_TRUE(resolved.station_state == "ipc://" + base + "/xdg/override_state.ipc");
    const auto watch_eps = resolved.StateEndpointsForWatch();
    EXPECT_TRUE(watch_eps.size() == 1U &&
                watch_eps[0] == "ipc://" + base + "/xdg/override_state.ipc");
  }

  // Auto-discovery via MUON_STATION_TOPOLOGY env var
  {
    ::setenv("MUON_STATION_TOPOLOGY", topo_file.c_str(), 1);
    EXPECT_TRUE(muon::instrument::cli::DiscoverDefaultTopologyPath() == topo_file);
    muon::instrument::cli::MuonctlEndpointOverrides ov{};
    muon::instrument::cli::MuonctlResolvedTopology resolved{};
    std::string err;
    EXPECT_TRUE(muon::instrument::cli::ResolveMuonctlEndpoints(ov, resolved, err));
    EXPECT_TRUE(resolved.topology_loaded && resolved.topology.machine_id == "ok3568-tunnel-03");
    ::unsetenv("MUON_STATION_TOPOLOGY");
  }

  // Auto-discovery via ./station_topology.toml in CWD (verified via child process)
  {
    const auto cap = RunMuonctlProcess(
        {"tui", "--dump-frame", "--ascii", "--tab", "1"},
        {{"XDG_RUNTIME_DIR", base + "/xdg"}, {"MUON_STATION_TOPOLOGY", "__UNSET__"}},
        base + "/cwd_test");
    EXPECT_TRUE(cap.exit_code == 0);
    EXPECT_TRUE(cap.out.find("ok3568-tunnel-03") != std::string::npos);
    EXPECT_TRUE(CountHighBytes(cap.out) == 0U);
  }

  // Real ok3568_replay_bench/station_topology.toml inference: consolidated muon_stationd
  // shared across slow-control domains on tcp://127.0.0.1:5570 / tcp://127.0.0.1:5571.
  {
    const std::string ok3568_topo =
        std::string(MUON_INSTRUMENT_SOURCE_DIR) +
        "/config/ok3568_replay_bench/station_topology.toml";
    if (fs::is_regular_file(ok3568_topo)) {
      muon::instrument::cli::MuonctlEndpointOverrides ov{};
      ov.explicit_topology_path = ok3568_topo;
      muon::instrument::cli::MuonctlResolvedTopology resolved{};
      std::string err;
      EXPECT_TRUE(muon::instrument::cli::ResolveMuonctlEndpoints(ov, resolved, err));
      EXPECT_TRUE(resolved.station_rpc == "tcp://127.0.0.1:5570");
      EXPECT_TRUE(resolved.station_state == "tcp://127.0.0.1:5571");
    }
  }

  ::unsetenv("XDG_RUNTIME_DIR");
  fs::remove_all(base);
  std::cout << "  [PASS] station_topology.toml parsing, ipc://%t expansion & auto-discovery\n";
}

void TestInprocDynamicRpcAndQcHelpers() {
  muon::backbone::BackboneContext ctx(0);
  muon::backbone::ControlNodeHost host(ctx);
  auto& ep = host.add_endpoint("inproc_all", "inproc://muonctl_unit_rpc");
  ep.register_handler<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
      "instrument", "GetStatus",
      [](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest& req,
         muon::v1::InstrumentStatus& rep) {
        rep.mutable_identity()->set_instance_id("inproc-station-1");
        rep.set_health(muon::v1::HEALTH_OK);
        rep.set_safety(muon::v1::SAFETY_STATE_NORMAL);
        rep.set_lifecycle(muon::v1::LIFECYCLE_STATE_ACQUIRING);
        rep.set_current_run_id("run-" + req.request_id());
        return muon::backbone::ControlStatus::Ok();
      });
  host.start_all();

  muon::instrument::cli::MuonctlResolvedTopology topo{};
  topo.station_rpc = "inproc://muonctl_unit_rpc";
  topo.service_rpc_map["instrument"] = "inproc://muonctl_unit_rpc";

  muon::instrument::cli::DynamicRpcCatalog catalog;
  std::string derr;
  EXPECT_TRUE(catalog.LoadDefaultOrPath("", derr));
  EXPECT_TRUE(catalog.services().size() >= 10U);

  std::string reply_json;
  muon::backbone::ControlStatus st{};
  EXPECT_TRUE(catalog.InvokeRpc(ctx, topo, "muon.v1.InstrumentControlService", "GetStatus",
                                "{\"request_id\":\"inproc42\"}", "", 1000, reply_json, st));
  EXPECT_TRUE(st.ok);
  const auto parsed = Json::parse(reply_json);
  EXPECT_TRUE(parsed["identity"]["instance_id"] == "inproc-station-1");
  EXPECT_TRUE(parsed["current_run_id"] == "run-inproc42");

  host.stop_all();
  ctx.shutdown();
  std::cout << "  [PASS] inproc:// DynamicRpcCatalog DescriptorPool + DynamicMessageFactory\n";
}

void TestLiveIpcSubcommandsAndTuiDumpFrames() {
  const std::string base = "/tmp/muonctl_ipc_e2e_" + std::to_string(::getpid());
  fs::remove_all(base);
  fs::create_directories(base);

  const std::string station_rpc = "ipc://" + base + "/station_rpc.ipc";
  const std::string station_state = "ipc://" + base + "/station_state.ipc";
  const std::string daq_rpc = "ipc://" + base + "/daq_rpc.ipc";
  const std::string pipe_rpc = "ipc://" + base + "/pipe_rpc.ipc";
  const std::string pipe_state = "ipc://" + base + "/pipe_state.ipc";
  const std::string replay_rpc = "ipc://" + base + "/replay_rpc.ipc";
  const std::string topo_path = base + "/station_topology.toml";

  {
    std::ofstream ofs(topo_path);
    ofs << "schema_version = 1\n"
        << "machine_id = \"tunnel-station-e2e\"\n"
        << "[station]\n"
        << "rpc_endpoint = \"" << station_rpc << "\"\n"
        << "state_endpoint = \"" << station_state << "\"\n"
        << "[domains.daq]\n"
        << "presence = \"required\"\n"
        << "rpc_endpoint = \"" << daq_rpc << "\"\n"
        << "[domains.dqm]\n"
        << "presence = \"optional\"\n"
        << "rpc_endpoint = \"" << pipe_rpc << "\"\n"
        << "state_endpoint = \"" << pipe_state << "\"\n"
        << "[domains.replay]\n"
        << "presence = \"optional\"\n"
        << "rpc_endpoint = \"" << replay_rpc << "\"\n"
        << "[domains.hv]\n"
        << "presence = \"required\"\n"
        << "rpc_endpoint = \"" << station_rpc << "\"\n"
        << "[domains.gas]\n"
        << "presence = \"optional\"\n"
        << "rpc_endpoint = \"" << station_rpc << "\"\n"
        << "[domains.\"env/internal\"]\n"
        << "presence = \"required\"\n"
        << "rpc_endpoint = \"" << station_rpc << "\"\n"
        << "[domains.pose]\n"
        << "presence = \"disabled\"\n"
        << "[domains.lv]\n"
        << "presence = \"disabled\"\n";
  }

  muon::backbone::BackboneContext ctx(1);
  muon::backbone::ControlNodeHost host(ctx);
  muon::backbone::StatePublisher station_pub(ctx, station_state);
  muon::backbone::StatePublisher pipe_pub(ctx, pipe_state);

  std::atomic<int> daq_state_code{static_cast<int>(muon::v1::DAQ_STATE_RUNNING)};
  std::atomic<int> replay_start_calls{0};
  std::atomic<int> replay_pause_calls{0};
  std::atomic<int> replay_resume_calls{0};
  std::atomic<int> replay_stop_calls{0};
  std::atomic<int> tap_enable_calls{0};
  std::atomic<int> tap_disable_calls{0};
  std::atomic<bool> tap_currently_enabled{false};
  std::atomic<double> last_hv_setpoint_v{880.0};

  // Build rich PipelineMetricsSnapshot with 9-check Muon::Qc report + Zenith 0-90 histogram
  auto make_pipe_metrics = []() {
    muon::v1::PipelineMetricsSnapshot pm;
    pm.set_pipeline_name("tunnel_6plane_online");
    pm.set_run_id("run-tunnel-007");
    pm.set_total_frames(4200);
    pm.set_total_events(1250);
    pm.set_total_tracks(910);
    pm.set_event_rate_hz(48.5);
    pm.set_track_rate_hz(35.2);
    pm.set_clean_track_rate_hz(33.8);
    pm.set_window_event_rate_hz(49.1);
    pm.set_readout_pool_in_use(6);
    pm.set_readout_pool_capacity(64);
    pm.set_event_pool_in_use(4);
    pm.set_event_pool_capacity(64);

    auto add_stage = [&](const char* id, const char* type, std::uint64_t in_r,
                         std::uint64_t out_r, double p50, double p99, double hz) {
      auto* s = pm.add_stages();
      s->set_stage_id(id);
      s->set_stage_type(type);
      s->set_in_rows(in_r);
      s->set_out_rows(out_r);
      s->set_p50_exec_us(p50);
      s->set_p99_exec_us(p99);
      s->set_rate_hz(hz);
    };
    add_stage("raw_unpack", "Fx3RawUnpacker", 4200, 18900, 12.4, 29.1, 49.1);
    add_stage("strip_cluster", "StripClusterFinder", 18900, 7520, 24.0, 58.5, 49.1);
    add_stage("spacepoint_3zone", "SpacePointBuilder", 7520, 3100, 19.2, 41.0, 49.1);
    add_stage("track_fit_3d", "LinearTrackFitter3D", 3100, 910, 46.5, 142.8, 49.1);

    auto* h_theta = pm.add_histograms_1d();
    h_theta->set_id("theta");
    h_theta->mutable_axis()->set_name("Zenith Angle");
    h_theta->mutable_axis()->set_unit("deg");
    h_theta->mutable_axis()->set_n_bins(15);
    h_theta->mutable_axis()->set_min_val(0.0);
    h_theta->mutable_axis()->set_max_val(90.0);
    h_theta->set_entries(910);
    const double counts[15] = {95, 130, 142, 128, 110, 92, 74, 55, 38, 22, 12, 7, 3, 2, 0};
    for (double c : counts) h_theta->add_counts(c);

    auto* qc = pm.mutable_live_qc();
    qc->set_profile_id("underground_science_6p");
    qc->set_run_id("run-tunnel-007");
    qc->set_usability_status("SCIENCE_READY");
    qc->set_overall_pass(true);
    qc->set_events_evaluated(1250);
    qc->set_tracks_evaluated(910);
    qc->set_geometry_epoch_id(3);

    auto add_check = [&](const char* comp, const char* id, const char* sev, double obs,
                         const char* thr, const char* msg) {
      auto* f = qc->add_findings();
      f->set_component_id(comp);
      f->set_check_id(id);
      f->set_severity(sev);
      f->set_observed_value(obs);
      f->set_threshold_expr(thr);
      f->set_message(msg);
    };
    add_check("readout_integrity_qc", "event_statistics", "PASS", 1250.0, ">= 150",
              "Sufficient event statistics for QC");
    add_check("readout_integrity_qc", "timestamp_monotonicity", "PASS", 0.0, "<= 0.05",
              "Event timestamps monotonic");
    add_check("calibration_health_qc", "pedestal_fallback_fraction", "PASS", 0.0, "<= 0.010000",
              "Pedestal calibration active on all chips");
    add_check("strip_health_qc", "hot_strip_occupancy", "PASS", 0.041, "<= 0.150000",
              "Maximum strip occupancy within limit");
    add_check("plane_cluster_qc", "plane_balance_ratio", "PASS", 0.892, ">= 0.500000",
              "All 6 Micromegas planes balanced");
    add_check("tag_and_probe_efficiency_qc", "min_layer_efficiency_2d", "PASS", 0.946,
              ">= 0.780000", "All layers exceed science-grade 2D efficiency");
    add_check("tracking_statistical_qc", "full_plane_fraction", "PASS", 0.972, ">= 0.600000",
              "6-plane track fraction healthy");
    add_check("tracking_statistical_qc", "rmse_p90_mm", "WARN", 1.85, "<= 1.800000",
              "Slight residual broadening under TBM vibration");
    add_check("angular_exposure_qc", "angular_tvd_vs_cos2", "PASS", 0.118, "<= 0.250000",
              "Zenith spectrum consistent with overburden acceptance");
    return pm;
  };

  // 1. Station + HV service endpoint
  auto& st_ep = host.add_endpoint("station_ep", station_rpc);
  st_ep.register_handler<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
      "instrument", "GetStatus",
      [](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
         muon::v1::InstrumentStatus& rep) {
        rep.mutable_identity()->set_instance_id("tunnel-station-e2e");
        rep.set_health(muon::v1::HEALTH_OK);
        rep.set_safety(muon::v1::SAFETY_STATE_NORMAL);
        rep.set_lifecycle(muon::v1::LIFECYCLE_STATE_ACQUIRING);
        rep.set_current_run_id("run-tunnel-007");
        rep.set_threshold_epoch_id(5);
        rep.set_geometry_epoch_id(3);
        return muon::backbone::ControlStatus::Ok();
      });
  auto build_ov = [&](muon::v1::StationOverview& ov) {
    ov.mutable_instrument()->mutable_identity()->set_instance_id("tunnel-station-e2e");
    ov.mutable_instrument()->set_health(muon::v1::HEALTH_OK);
    ov.mutable_instrument()->set_safety(muon::v1::SAFETY_STATE_NORMAL);
    ov.mutable_instrument()->set_lifecycle(muon::v1::LIFECYCLE_STATE_ACQUIRING);
    ov.mutable_instrument()->set_current_run_id("run-tunnel-007");
    muon::v1::DaqStatus dq;
    dq.set_state(
        static_cast<muon::v1::DaqFsmState>(daq_state_code.load(std::memory_order_relaxed)));
    dq.set_valid_frames(4200);
    muon::instrument::UpsertSnapshotDaq(ov, dq);
    muon::v1::HvStatus hv;
    hv.set_health(muon::v1::HEALTH_OK);
    auto* ch = hv.add_channels();
    ch->set_channel_id("mesh_top");
    ch->set_state(muon::v1::HV_STATE_ON);
    ch->set_setpoint_v(last_hv_setpoint_v.load(std::memory_order_relaxed));
    ch->set_voltage_v(last_hv_setpoint_v.load(std::memory_order_relaxed));
    ch->set_current_na(9.5);
    muon::instrument::UpsertSnapshotHv(ov, hv);
    muon::v1::GasStatus gas;
    gas.set_health(muon::v1::HEALTH_OK);
    gas.set_mfc_open(true);
    gas.set_flow_in_sccm(15.0);
    gas.set_flow_set_sccm(15.0);
    gas.set_box_pressure_kpa(9.45);
    muon::instrument::UpsertSnapshotGas(ov, gas);
    muon::v1::EnvStatus env;
    env.set_health(muon::v1::HEALTH_OK);
    env.set_zone("internal");
    env.set_temperature_c(24.8);
    env.set_humidity_rh(44.0);
    env.set_dewpoint_c(11.7);
    muon::instrument::UpsertSnapshotEnv(ov, env);
  };
  st_ep.register_handler<muon::v1::GetStatusRequest, muon::v1::StationOverview>(
      "instrument", "GetOverview",
      [&](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
          muon::v1::StationOverview& ov) {
        build_ov(ov);
        return muon::backbone::ControlStatus::Ok();
      });
  st_ep.register_handler<muon::v1::HvSetChannelRequest, muon::v1::CommandResponse>(
      "hv", "SetChannel",
      [&](const muon::backbone::ControlContext&, const muon::v1::HvSetChannelRequest& req,
          muon::v1::CommandResponse& rep) {
        if (req.has_setpoint_v()) {
          last_hv_setpoint_v.store(req.setpoint_v(), std::memory_order_relaxed);
        }
        rep.set_accepted(true);
        rep.set_state("HV_STATE_ON");
        rep.set_message("updated " + req.channel_id());
        return muon::backbone::ControlStatus::Ok();
      });

  // 2. DAQ service endpoint
  auto& daq_ep = host.add_endpoint("daq_ep", daq_rpc);
  daq_ep.register_handler<muon::v1::GetStatusRequest, muon::v1::DaqStatus>(
      "daq", "GetStatus",
      [&](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
          muon::v1::DaqStatus& rep) {
        rep.mutable_identity()->set_domain("daq");
        rep.mutable_identity()->set_instance_id("muon_daqd_0");
        rep.set_health(muon::v1::HEALTH_OK);
        rep.set_state(
            static_cast<muon::v1::DaqFsmState>(daq_state_code.load(std::memory_order_relaxed)));
        rep.set_run_id("run-tunnel-007");
        rep.set_valid_frames(4200);
        rep.set_slab_free(56);
        rep.set_slab_total(64);
        return muon::backbone::ControlStatus::Ok();
      });

  // 3. Replay service endpoint
  auto& rep_ep = host.add_endpoint("replay_ep", replay_rpc);
  rep_ep.register_handler<muon::v1::GetStatusRequest, muon::v1::ReplayStatus>(
      "replay", "GetReplayStatus",
      [&](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
          muon::v1::ReplayStatus& rep) {
        rep.mutable_identity()->set_domain("replay");
        rep.mutable_identity()->set_instance_id("muon_replay_0");
        rep.set_state(replay_start_calls.load() > replay_stop_calls.load()
                          ? muon::v1::DAQ_STATE_RUNNING
                          : muon::v1::DAQ_STATE_IDLE);
        rep.set_paused(replay_pause_calls.load() > replay_resume_calls.load());
        rep.set_source_path("/data/golden_run.mcap");
        rep.set_speedup(2.0);
        rep.set_progress_ratio(0.42);
        rep.set_frames_published(840);
        return muon::backbone::ControlStatus::Ok();
      });
  rep_ep.register_handler<muon::v1::ReplayStartRequest, muon::v1::CommandResponse>(
      "replay", "Start",
      [&](const muon::backbone::ControlContext&, const muon::v1::ReplayStartRequest&,
          muon::v1::CommandResponse& rep) {
        replay_start_calls.fetch_add(1, std::memory_order_relaxed);
        rep.set_accepted(true);
        rep.set_state("RUNNING");
        rep.set_message("replay started");
        return muon::backbone::ControlStatus::Ok();
      });
  rep_ep.register_handler<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
      "replay", "Pause",
      [&](const muon::backbone::ControlContext&, const muon::v1::ReplaySimpleRequest&,
          muon::v1::CommandResponse& rep) {
        replay_pause_calls.fetch_add(1, std::memory_order_relaxed);
        rep.set_accepted(true);
        rep.set_state("PAUSED");
        return muon::backbone::ControlStatus::Ok();
      });
  rep_ep.register_handler<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
      "replay", "Resume",
      [&](const muon::backbone::ControlContext&, const muon::v1::ReplaySimpleRequest&,
          muon::v1::CommandResponse& rep) {
        replay_resume_calls.fetch_add(1, std::memory_order_relaxed);
        rep.set_accepted(true);
        rep.set_state("RUNNING");
        return muon::backbone::ControlStatus::Ok();
      });
  rep_ep.register_handler<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
      "replay", "Stop",
      [&](const muon::backbone::ControlContext&, const muon::v1::ReplaySimpleRequest&,
          muon::v1::CommandResponse& rep) {
        replay_stop_calls.fetch_add(1, std::memory_order_relaxed);
        rep.set_accepted(true);
        rep.set_state("IDLE");
        return muon::backbone::ControlStatus::Ok();
      });

  // 4. Pipeline service endpoint
  auto& pipe_ep = host.add_endpoint("pipe_ep", pipe_rpc);
  pipe_ep.register_handler<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
      "pipeline", "GetStatus",
      [&](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
          muon::v1::PipelineMetricsSnapshot& rep) {
        rep = make_pipe_metrics();
        return muon::backbone::ControlStatus::Ok();
      });
  pipe_ep.register_handler<muon::v1::ConfigureTapRequest, muon::v1::CommandResponse>(
      "pipeline", "ConfigureTap",
      [&](const muon::backbone::ControlContext&, const muon::v1::ConfigureTapRequest& req,
          muon::v1::CommandResponse& rep) {
        if (req.enable()) {
          tap_enable_calls.fetch_add(1, std::memory_order_relaxed);
          tap_currently_enabled.store(true, std::memory_order_release);
        } else {
          tap_disable_calls.fetch_add(1, std::memory_order_relaxed);
          tap_currently_enabled.store(false, std::memory_order_release);
        }
        rep.set_accepted(true);
        rep.set_state(req.enable() ? "TAP_ENABLED" : "TAP_DISABLED");
        return muon::backbone::ControlStatus::Ok();
      });

  station_pub.start();
  pipe_pub.start();
  host.start_all();
  pipe_pub.publish_proto("state/pipeline/metrics", make_pipe_metrics());

  // Background tap sample emitter while tap is enabled
  std::atomic<bool> stop_emitter{false};
  std::thread tap_emitter([&]() {
    std::uint64_t seq = 1;
    while (!stop_emitter.load(std::memory_order_acquire)) {
      if (tap_currently_enabled.load(std::memory_order_acquire)) {
        muon::v1::PipelineTapSample s;
        s.set_stage_id("strip_cluster");
        s.set_run_id("run-tunnel-007");
        s.set_seq_id(seq++);
        s.set_frame_count_in_batch(4);
        s.set_total_rows_in_batch(18);
        for (int i = 0; i < 6; ++i) {
          auto* d = s.add_digis();
          d->set_adm(0);
          d->set_chip(1);
          d->set_channel(static_cast<std::uint32_t>(16 * i + 5));
          d->set_adc_calibrated(320.0 + 95.0 * static_cast<double>(i));
        }
        auto* c = s.add_clusters();
        c->set_layer(1);
        c->set_axis(0);
        c->set_center_mm(-18.5);
        c->set_charge_sum(1420.0);
        c->set_width(3);
        auto* tr = s.add_tracks();
        tr->set_x0_mm(-12.4);
        tr->set_y0_mm(24.8);
        tr->set_kx(0.14);
        tr->set_ky(-0.09);
        tr->set_theta_deg(11.8);
        tr->set_phi_deg(-32.7);
        tr->set_n_layers(6);
        tr->set_rmse_mm(0.214);
        pipe_pub.publish_proto("tap/pipeline/strip_cluster", s);
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(35));
    }
  });

  // ---- Test A: Offline `muonctl rpc --list` (human & JSON) ----
  {
    const auto list_txt = RunMuonctlProcess({"rpc", "--list"});
    EXPECT_TRUE(list_txt.exit_code == 0);
    EXPECT_TRUE(list_txt.out.find("muon.v1.InstrumentControlService") != std::string::npos);
    EXPECT_TRUE(list_txt.out.find("muon.v1.PipelineService") != std::string::npos);
    EXPECT_TRUE(list_txt.out.find("muon.v1.ReplayService") != std::string::npos);

    const auto list_json = RunMuonctlProcess({"rpc", "--list", "--json"});
    EXPECT_TRUE(list_json.exit_code == 0);
    const auto j = Json::parse(list_json.out);
    EXPECT_TRUE(j["service_count"].get<int>() >= 10);
  }

  // ---- Test B: Dynamic JSON-to-Protobuf `muonctl rpc` over IPC via --topology ----
  {
    const auto st_cap = RunMuonctlProcess(
        {"--topology", topo_path, "rpc", "InstrumentControlService", "GetStatus",
         "{\"request_id\":\"ipc-dyn\"}"});
    EXPECT_TRUE(st_cap.exit_code == 0);
    const auto st_j = Json::parse(st_cap.out);
    EXPECT_TRUE(st_j["identity"]["instance_id"] == "tunnel-station-e2e");
    EXPECT_TRUE(st_j["lifecycle"] == "LIFECYCLE_STATE_ACQUIRING");

    const auto hv_cap = RunMuonctlProcess(
        {"--topology", topo_path, "rpc", "HvService", "SetChannel",
         "{\"channel_id\":\"mesh_top\",\"setpoint_v\":905.5,\"enable\":true}"});
    EXPECT_TRUE(hv_cap.exit_code == 0);
    const auto hv_j = Json::parse(hv_cap.out);
    EXPECT_TRUE(hv_j["accepted"] == true);
    EXPECT_TRUE(std::abs(last_hv_setpoint_v.load() - 905.5) < 1e-6);
  }

  // ---- Test C: `muonctl qc` human 9-check table & `--json` ----
  {
    const auto qc_txt = RunMuonctlProcess({"--topology", topo_path, "qc"});
    EXPECT_TRUE(qc_txt.exit_code == 0);
    EXPECT_TRUE(qc_txt.out.find("SCIENCE_READY") != std::string::npos);
    EXPECT_TRUE(qc_txt.out.find("min_layer_efficiency_2d") != std::string::npos);
    EXPECT_TRUE(qc_txt.out.find("angular_tvd_vs_cos2") != std::string::npos);

    const auto qc_json = RunMuonctlProcess({"--topology", topo_path, "qc", "--json"});
    EXPECT_TRUE(qc_json.exit_code == 0);
    const auto qj = Json::parse(qc_json.out);
    EXPECT_TRUE(qj["usability_status"] == "SCIENCE_READY");
    EXPECT_TRUE(qj["findings"].size() == 9U);
  }

  // ---- Test D: `muonctl tap` streaming + reliable ConfigureTap(enable:false) on exit & SIGINT ----
  {
    const auto tap_cap = RunMuonctlProcess(
        {"--topology", topo_path, "tap", "strip_cluster", "--hz", "20", "--count", "3",
         "--duration-ms", "4000"});
    EXPECT_TRUE(tap_cap.exit_code == 0);
    EXPECT_TRUE(tap_cap.out.find("ADAS1128 strip-ADC") != std::string::npos);
    EXPECT_TRUE(tap_cap.out.find("Clusters/SpacePoints") != std::string::npos);
    EXPECT_TRUE(tap_cap.out.find("6-Plane Tracks") != std::string::npos);
    EXPECT_TRUE(tap_enable_calls.load() == 1);
    EXPECT_TRUE(tap_disable_calls.load() == 1);
    EXPECT_TRUE(!tap_currently_enabled.load());

    // Also test SIGINT termination during open-ended `muonctl tap --count 0`
    const pid_t tap_pid = ::fork();
    EXPECT_TRUE(tap_pid >= 0);
    if (tap_pid == 0) {
      ::execl(MUON_CTL_BIN_HINT, MUON_CTL_BIN_HINT, "--topology", topo_path.c_str(), "tap",
              "strip_cluster", "--count", "0", "--json", static_cast<char*>(nullptr));
      _exit(127);
    }
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(3000);
    while (!tap_currently_enabled.load(std::memory_order_acquire) &&
           std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_TRUE(tap_currently_enabled.load());
    ::kill(tap_pid, SIGINT);
    int tap_st = 0;
    ::waitpid(tap_pid, &tap_st, 0);
    EXPECT_TRUE(tap_enable_calls.load() == 2);
    EXPECT_TRUE(tap_disable_calls.load() == 2);
    EXPECT_TRUE(!tap_currently_enabled.load());
  }

  // ---- Test E: `muonctl replay` Live-DAQ mutual-exclusion pre-check ----
  {
    // DAQ is currently DAQ_STATE_RUNNING -> replay start MUST be rejected!
    const auto blocked =
        RunMuonctlProcess({"--topology", topo_path, "replay", "start", "--json"});
    EXPECT_TRUE(blocked.exit_code != 0);
    const auto bj = Json::parse(blocked.out);
    EXPECT_TRUE(bj["error_code"] == "LIVE_DAQ_ACTIVE");
    EXPECT_TRUE(replay_start_calls.load() == 0);

    // Switch DAQ to IDLE -> replay start/pause/resume/status/stop must succeed!
    daq_state_code.store(static_cast<int>(muon::v1::DAQ_STATE_IDLE), std::memory_order_relaxed);
    EXPECT_TRUE(RunMuonctlProcess({"--topology", topo_path, "replay", "start"}).exit_code == 0);
    EXPECT_TRUE(replay_start_calls.load() == 1);
    EXPECT_TRUE(RunMuonctlProcess({"--topology", topo_path, "replay", "pause"}).exit_code == 0);
    EXPECT_TRUE(replay_pause_calls.load() == 1);
    EXPECT_TRUE(RunMuonctlProcess({"--topology", topo_path, "replay", "resume"}).exit_code == 0);
    EXPECT_TRUE(replay_resume_calls.load() == 1);
    const auto rstat =
        RunMuonctlProcess({"--topology", topo_path, "replay", "status", "--json"});
    EXPECT_TRUE(rstat.exit_code == 0);
    EXPECT_TRUE(Json::parse(rstat.out)["frames_published"] == "840");

    // Symmetric mutual exclusion: while Replay is actively playing, `muonctl daq start` and
    // `muonctl daq start-baseline` MUST be rejected with 409 REPLAY_ACTIVE!
    const auto daq_blocked =
        RunMuonctlProcess({"--topology", topo_path, "daq", "start", "--json"});
    EXPECT_TRUE(daq_blocked.exit_code != 0);
    EXPECT_TRUE(Json::parse(daq_blocked.out)["error_code"] == "REPLAY_ACTIVE");

    const auto base_blocked =
        RunMuonctlProcess({"--topology", topo_path, "daq", "start-baseline", "--json"});
    EXPECT_TRUE(base_blocked.exit_code != 0);
    EXPECT_TRUE(Json::parse(base_blocked.out)["error_code"] == "REPLAY_ACTIVE");

    EXPECT_TRUE(RunMuonctlProcess({"--topology", topo_path, "replay", "stop"}).exit_code == 0);
    EXPECT_TRUE(replay_stop_calls.load() == 1);
  }

  // ---- Test F: `muonctl tui --dump-frame` across ALL 6 tabs in Unicode & ASCII/TERM=linux ----
  const char* expected_tab_markers[6] = {
      "ISA-101 SUBSYSTEM OPERATING ENVELOPES",
      "VIRTUAL REPLAY & MUTUAL-EXCLUSION GUARD",
      "SLOW-CONTROL DOMAINS",
      "DAG PIPELINE STAGES",
      "MUON::QC 9-CHECK SCORECARD",
      "STATEBUS LVC TOPICS",
  };
  for (int tab = 1; tab <= 6; ++tab) {
    // 1. Rich Terminal Mode (`--rich` and default UTF-8 PTY): UTF-8 box-drawing + Braille glyphs!
    const auto rich = RunMuonctlProcess(
        {"--topology", topo_path, "tui", "--dump-frame", "--rich", "--tab", std::to_string(tab)},
        {{"TERM", "xterm-256color"}, {"LC_ALL", "C.UTF-8"}});
    EXPECT_TRUE(rich.exit_code == 0);
    EXPECT_TRUE(CountHighBytes(rich.out) > 0U);
    EXPECT_TRUE(rich.out.find("[RICH-UTF8]") != std::string::npos);
    EXPECT_TRUE(rich.out.find(expected_tab_markers[tab - 1]) != std::string::npos);
    if (tab == 1 || tab == 4 || tab == 5) {
      EXPECT_TRUE(ContainsBrailleUtf8Glyph(rich.out));
    }

    // 2. Explicit --ascii mode: ZERO bytes >= 0x80 and ZERO ANSI green codes!
    const auto asc = RunMuonctlProcess(
        {"--topology", topo_path, "tui", "--dump-frame", "--ascii", "--tab",
         std::to_string(tab)},
        {{"TERM", "xterm-256color"}, {"LC_ALL", "C.UTF-8"}});
    EXPECT_TRUE(asc.exit_code == 0);
    if (CountHighBytes(asc.out) != 0U) {
      std::cerr << "Tab " << tab << " --ascii contained " << CountHighBytes(asc.out)
                << " bytes >= 0x80!\n";
    }
    EXPECT_TRUE(CountHighBytes(asc.out) == 0U);
    EXPECT_TRUE(asc.out.find(expected_tab_markers[tab - 1]) != std::string::npos);
    // ISA-101 Zero-Green audit: prohibit ANSI SGR green foreground/background (32, 92, 42, 102)
    EXPECT_TRUE(asc.out.find("\x1b[32m") == std::string::npos);
    EXPECT_TRUE(asc.out.find("\x1b[92m") == std::string::npos);
    EXPECT_TRUE(asc.out.find("\x1b[42m") == std::string::npos);
    EXPECT_TRUE(asc.out.find("\x1b[102m") == std::string::npos);

    // 3. UTF-8 TERM=linux now defaults to Rich Terminal Mode (while LC_ALL=C auto-falls back to 7-bit ASCII)!
    const auto linux_utf8 = RunMuonctlProcess(
        {"--topology", topo_path, "tui", "--dump-frame", "--tab", std::to_string(tab)},
        {{"TERM", "linux"}, {"LC_ALL", "C.UTF-8"}});
    EXPECT_TRUE(linux_utf8.exit_code == 0);
    EXPECT_TRUE(CountHighBytes(linux_utf8.out) > 0U);

    const auto vt100_fb = RunMuonctlProcess(
        {"--topology", topo_path, "tui", "--dump-frame", "--tab", std::to_string(tab)},
        {{"TERM", "vt100"}, {"LC_ALL", "C.UTF-8"}});
    EXPECT_TRUE(vt100_fb.exit_code == 0);
    EXPECT_TRUE(CountHighBytes(vt100_fb.out) == 0U);
  }

  // Verify 2-mode ShouldUseAsciiTui matrix: Rich default for SSH/tmux/screen/UTF-8 TERM=linux;
  // Serial-ASCII fallback ONLY on --ascii, serial UART (/dev/ttyS*, ttyAMA*, ttyFIQ*, ttyUSB*, ttyACM*),
  // TERM=vt100|vt102|vt220|dumb, or non-UTF-8 C/POSIX locales!
  EXPECT_TRUE(!muon::instrument::cli::ShouldUseAsciiTui(false, false, "xterm-256color", "en_US.UTF-8", "/dev/pts/0"));
  EXPECT_TRUE(!muon::instrument::cli::ShouldUseAsciiTui(false, false, "tmux-256color", "C.UTF-8", "/dev/pts/1"));
  EXPECT_TRUE(!muon::instrument::cli::ShouldUseAsciiTui(false, false, "screen-256color", "C.UTF-8", "/dev/pts/2"));
  EXPECT_TRUE(!muon::instrument::cli::ShouldUseAsciiTui(false, false, "linux", "en_US.UTF-8", "/dev/tty1"));
  EXPECT_TRUE(muon::instrument::cli::ShouldUseAsciiTui(false, false, "xterm-256color", "en_US.UTF-8", "/dev/ttyS0"));
  EXPECT_TRUE(muon::instrument::cli::ShouldUseAsciiTui(false, false, "xterm-256color", "en_US.UTF-8", "/dev/ttyAMA0"));
  EXPECT_TRUE(muon::instrument::cli::ShouldUseAsciiTui(false, false, "xterm-256color", "en_US.UTF-8", "/dev/ttyFIQ0"));
  EXPECT_TRUE(muon::instrument::cli::ShouldUseAsciiTui(false, false, "xterm-256color", "en_US.UTF-8", "/dev/ttyUSB0"));
  EXPECT_TRUE(muon::instrument::cli::ShouldUseAsciiTui(false, false, "xterm-256color", "en_US.UTF-8", "/dev/ttyACM0"));
  EXPECT_TRUE(muon::instrument::cli::ShouldUseAsciiTui(false, false, "vt100", "en_US.UTF-8", "/dev/pts/0"));
  EXPECT_TRUE(muon::instrument::cli::ShouldUseAsciiTui(false, false, "vt102", "en_US.UTF-8", "/dev/pts/0"));
  EXPECT_TRUE(muon::instrument::cli::ShouldUseAsciiTui(false, false, "vt220", "en_US.UTF-8", "/dev/pts/0"));
  EXPECT_TRUE(muon::instrument::cli::ShouldUseAsciiTui(false, false, "dumb", "en_US.UTF-8", "/dev/pts/0"));
  EXPECT_TRUE(muon::instrument::cli::ShouldUseAsciiTui(false, false, "xterm-256color", "C", "/dev/pts/0"));
  EXPECT_TRUE(muon::instrument::cli::ShouldUseAsciiTui(false, false, "xterm-256color", "POSIX", "/dev/pts/0"));

  // Verify [ Cancel ] is strictly default-focused across Safe Standby, Abort, and Setpoint modals!
  for (const char* modal_name : {"safe_standby", "abort", "slowctrl_edit"}) {
    const auto mcap = RunMuonctlProcess(
        {"--topology", topo_path, "tui", "--dump-frame", "--ascii", "--modal", modal_name});
    EXPECT_TRUE(mcap.exit_code == 0);
    EXPECT_TRUE(CountHighBytes(mcap.out) == 0U);
    EXPECT_TRUE(mcap.out.find("[> Cancel <]") != std::string::npos);
    EXPECT_TRUE(mcap.out.find("[> Confirm <]") == std::string::npos);
    EXPECT_TRUE(mcap.out.find("[> Apply <]") == std::string::npos);
  }

  // ---- Test G: `muonctl qc` StateBus LVC fallback when PipelineService RPC is stopped ----
  pipe_ep.stop();
  {
    const auto qc_lvc = RunMuonctlProcess(
        {"--topology", topo_path, "--pipe-rpc", "ipc://" + base + "/offline_pipe_rpc.ipc",
         "qc", "--json"});
    EXPECT_TRUE(qc_lvc.exit_code == 0);
    const auto qlj = Json::parse(qc_lvc.out);
    EXPECT_TRUE(qlj["usability_status"] == "SCIENCE_READY");
    EXPECT_TRUE(qlj["source"].get<std::string>().rfind("lvc:", 0U) == 0U);
  }

  stop_emitter.store(true, std::memory_order_release);
  tap_emitter.join();
  host.stop_all();
  pipe_pub.stop();
  station_pub.stop();
  ctx.shutdown();
  fs::remove_all(base);
  std::cout << "  [PASS] Live IPC rpc/qc/tap/replay + 6-tab FTXUI Unicode & TERM=linux ASCII E2E\n";
}

void TestStandaloneDomainEndpointsWithoutStationd() {
  // Exact regression test for [QA-P2-TUI-1]: per-domain muon_domaind topology (like
  // shentie_device_3/station_topology.toml) where muon_stationd (station/GetOverview) is NOT
  // running and slow-control domains live on separate ipc:// endpoints.
  const std::string base = "/tmp/muonctl_standalone_doms_" + std::to_string(::getpid());
  fs::remove_all(base);
  fs::create_directories(base);

  const std::string hv_rpc = "ipc://" + base + "/domain_hv_rpc.ipc";
  const std::string gas_rpc = "ipc://" + base + "/domain_gas_rpc.ipc";
  const std::string env_rpc = "ipc://" + base + "/domain_env_internal_rpc.ipc";
  const std::string pose_rpc = "ipc://" + base + "/domain_pose_rpc.ipc";
  const std::string lv_rpc = "ipc://" + base + "/domain_lv_rpc.ipc";
  const std::string topo_path = base + "/station_topology.toml";

  {
    std::ofstream ofs(topo_path);
    ofs << "schema_version = 1\n"
        << "machine_id = \"shentie-standalone-doms\"\n"
        << "[station]\n"
        << "rpc_endpoint = \"ipc://" << base << "/nonexistent_station_rpc.ipc\"\n"
        << "[domains.hv]\n"
        << "presence = \"required\"\n"
        << "rpc_endpoint = \"" << hv_rpc << "\"\n"
        << "[domains.gas]\n"
        << "presence = \"required\"\n"
        << "rpc_endpoint = \"" << gas_rpc << "\"\n"
        << "[domains.\"env/internal\"]\n"
        << "presence = \"required\"\n"
        << "rpc_endpoint = \"" << env_rpc << "\"\n"
        << "[domains.pose]\n"
        << "presence = \"optional\"\n"
        << "rpc_endpoint = \"" << pose_rpc << "\"\n"
        << "[domains.lv]\n"
        << "presence = \"optional\"\n"
        << "rpc_endpoint = \"" << lv_rpc << "\"\n";
  }

  muon::backbone::BackboneContext ctx(1);
  muon::backbone::ControlNodeHost host(ctx);

  std::atomic<double> hv_last_sp{-490.0};
  std::atomic<int> hv_clear_calls{0};
  std::atomic<int> hv_off_calls{0};
  std::atomic<bool> lv_last_en{true};
  std::atomic<int> lv_off_calls{0};
  std::atomic<double> gas_last_flow{22.5};
  std::atomic<int> gas_stop_calls{0};
  std::atomic<double> pose_last_ref_pitch{0.0};

  auto& hv_ep = host.add_endpoint("hv_only", hv_rpc);
  hv_ep.register_handler<muon::v1::GetStatusRequest, muon::v1::HvStatus>(
      "hv", "GetStatus",
      [&](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&, muon::v1::HvStatus& rep) {
        rep.set_health(muon::v1::HEALTH_OK);
        auto* ch = rep.add_channels();
        ch->set_channel_id("mesh_bot");
        ch->set_state(muon::v1::HV_STATE_ON);
        ch->set_setpoint_v(hv_last_sp.load());
        ch->set_voltage_v(hv_last_sp.load());
        ch->set_current_na(6.2);
        return muon::backbone::ControlStatus::Ok();
      });
  hv_ep.register_handler<muon::v1::HvSetChannelRequest, muon::v1::CommandResponse>(
      "hv", "SetChannel",
      [&](const muon::backbone::ControlContext&, const muon::v1::HvSetChannelRequest& req,
          muon::v1::CommandResponse& rep) {
        if (req.has_setpoint_v()) hv_last_sp.store(req.setpoint_v());
        rep.set_accepted(true);
        rep.set_state("HV_STATE_ON");
        return muon::backbone::ControlStatus::Ok();
      });
  hv_ep.register_handler<muon::v1::HvClearTripRequest, muon::v1::CommandResponse>(
      "hv", "ClearTrip",
      [&](const muon::backbone::ControlContext&, const muon::v1::HvClearTripRequest&,
          muon::v1::CommandResponse& rep) {
        hv_clear_calls.fetch_add(1);
        rep.set_accepted(true);
        rep.set_state("CLEARED");
        return muon::backbone::ControlStatus::Ok();
      });
  hv_ep.register_handler<muon::v1::HvRampAllOffRequest, muon::v1::CommandResponse>(
      "hv", "RampAllOff",
      [&](const muon::backbone::ControlContext&, const muon::v1::HvRampAllOffRequest&,
          muon::v1::CommandResponse& rep) {
        hv_off_calls.fetch_add(1);
        rep.set_accepted(true);
        rep.set_state("RAMPING_OFF");
        return muon::backbone::ControlStatus::Ok();
      });

  auto& gas_ep = host.add_endpoint("gas_only", gas_rpc);
  gas_ep.register_handler<muon::v1::GetStatusRequest, muon::v1::GasStatus>(
      "gas", "GetStatus",
      [&](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
          muon::v1::GasStatus& rep) {
        rep.set_health(muon::v1::HEALTH_OK);
        rep.set_mfc_open(true);
        rep.set_flow_in_sccm(gas_last_flow.load());
        rep.set_flow_set_sccm(gas_last_flow.load());
        rep.set_box_pressure_kpa(9.81);
        return muon::backbone::ControlStatus::Ok();
      });
  gas_ep.register_handler<muon::v1::GasCommandRequest, muon::v1::CommandResponse>(
      "gas", "Command",
      [&](const muon::backbone::ControlContext&, const muon::v1::GasCommandRequest& req,
          muon::v1::CommandResponse& rep) {
        if (req.has_flow_set_sccm()) gas_last_flow.store(req.flow_set_sccm());
        rep.set_accepted(true);
        rep.set_state("CONTINUOUS");
        return muon::backbone::ControlStatus::Ok();
      });
  gas_ep.register_handler<muon::v1::GasSetFlowRequest, muon::v1::CommandResponse>(
      "gas", "SetFlow",
      [&](const muon::backbone::ControlContext&, const muon::v1::GasSetFlowRequest& req,
          muon::v1::CommandResponse& rep) {
        gas_last_flow.store(req.flow_set_sccm());
        rep.set_accepted(true);
        rep.set_state("FLOWING");
        return muon::backbone::ControlStatus::Ok();
      });
  gas_ep.register_handler<muon::v1::GasStopFlowRequest, muon::v1::CommandResponse>(
      "gas", "StopFlow",
      [&](const muon::backbone::ControlContext&, const muon::v1::GasStopFlowRequest&,
          muon::v1::CommandResponse& rep) {
        gas_stop_calls.fetch_add(1);
        rep.set_accepted(true);
        rep.set_state("CLOSED");
        return muon::backbone::ControlStatus::Ok();
      });

  auto& env_ep = host.add_endpoint("env_only", env_rpc);
  env_ep.register_handler<muon::v1::GetStatusRequest, muon::v1::EnvStatus>(
      "env/internal", "GetStatus",
      [](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&, muon::v1::EnvStatus& rep) {
        rep.set_health(muon::v1::HEALTH_OK);
        rep.set_zone("internal");
        rep.set_temperature_c(23.4);
        rep.set_humidity_rh(47.2);
        rep.set_dewpoint_c(11.4);
        return muon::backbone::ControlStatus::Ok();
      });

  auto& pose_ep = host.add_endpoint("pose_only", pose_rpc);
  pose_ep.register_handler<muon::v1::GetStatusRequest, muon::v1::PoseStatus>(
      "pose", "GetStatus",
      [](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&, muon::v1::PoseStatus& rep) {
        rep.set_health(muon::v1::HEALTH_OK);
        rep.mutable_attitude()->set_roll_deg(-0.45);
        rep.mutable_attitude()->set_pitch_deg(28.5);
        rep.mutable_attitude()->set_yaw_deg(112.0);
        rep.mutable_attitude()->set_tare_locked(true);
        return muon::backbone::ControlStatus::Ok();
      });
  pose_ep.register_handler<muon::v1::PoseTareRequest, muon::v1::CommandResponse>(
      "pose", "Tare",
      [&](const muon::backbone::ControlContext&, const muon::v1::PoseTareRequest& req,
          muon::v1::CommandResponse& rep) {
        if (req.has_ref_pitch_deg()) pose_last_ref_pitch.store(req.ref_pitch_deg());
        rep.set_accepted(true);
        rep.set_state("TARED");
        return muon::backbone::ControlStatus::Ok();
      });

  auto& lv_ep = host.add_endpoint("lv_only", lv_rpc);
  lv_ep.register_handler<muon::v1::GetStatusRequest, muon::v1::LvStatus>(
      "lv", "GetStatus",
      [&](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&, muon::v1::LvStatus& rep) {
        rep.set_health(muon::v1::HEALTH_OK);
        auto* r = rep.add_rails();
        r->set_rail_id("fe_12v");
        r->set_enabled(lv_last_en.load());
        r->set_voltage_v(12.05);
        r->set_current_a(1.85);
        return muon::backbone::ControlStatus::Ok();
      });
  lv_ep.register_handler<muon::v1::LvSetRailRequest, muon::v1::CommandResponse>(
      "lv", "SetRail",
      [&](const muon::backbone::ControlContext&, const muon::v1::LvSetRailRequest& req,
          muon::v1::CommandResponse& rep) {
        lv_last_en.store(req.enable());
        rep.set_accepted(true);
        rep.set_state(req.enable() ? "ON" : "OFF");
        return muon::backbone::ControlStatus::Ok();
      });
  lv_ep.register_handler<muon::v1::LvAllOffRequest, muon::v1::CommandResponse>(
      "lv", "AllOff",
      [&](const muon::backbone::ControlContext&, const muon::v1::LvAllOffRequest&,
          muon::v1::CommandResponse& rep) {
        lv_off_calls.fetch_add(1);
        rep.set_accepted(true);
        rep.set_state("ALL_OFF");
        return muon::backbone::ControlStatus::Ok();
      });

  host.start_all();

  const auto tab1 = RunMuonctlProcess(
      {"--topology", topo_path, "tui", "--dump-frame", "--ascii", "--tab", "1"});
  EXPECT_TRUE(tab1.exit_code == 0);
  EXPECT_TRUE(CountHighBytes(tab1.out) == 0U);
  EXPECT_TRUE(tab1.out.find("Vmax=490.0 V") != std::string::npos);
  EXPECT_TRUE(tab1.out.find("22.5 sccm") != std::string::npos);
  EXPECT_TRUE(tab1.out.find("23.4 C") != std::string::npos);
  EXPECT_TRUE(tab1.out.find("P=28.5 deg") != std::string::npos);

  const auto tab3 = RunMuonctlProcess(
      {"--topology", topo_path, "tui", "--dump-frame", "--ascii", "--tab", "3"});
  EXPECT_TRUE(tab3.exit_code == 0);
  EXPECT_TRUE(CountHighBytes(tab3.out) == 0U);
  EXPECT_TRUE(tab3.out.find("HV/mesh_bot") != std::string::npos);
  EXPECT_TRUE(tab3.out.find("-490.0 V / 6.2 nA") != std::string::npos);
  EXPECT_TRUE(tab3.out.find("22.5 sccm / 9.81 kPa") != std::string::npos);
  EXPECT_TRUE(tab3.out.find("23.4 C / 47.2% RH") != std::string::npos);
  EXPECT_TRUE(tab3.out.find("R=-0.45 P=28.50 deg") != std::string::npos);
  EXPECT_TRUE(tab3.out.find("12.05 V / 1.85 A") != std::string::npos);

  const auto tab6 = RunMuonctlProcess(
      {"--topology", topo_path, "tui", "--dump-frame", "--ascii", "--tab", "6"});
  EXPECT_TRUE(tab6.exit_code == 0);
  EXPECT_TRUE(CountHighBytes(tab6.out) == 0U);
  EXPECT_TRUE(tab6.out.find("state/domain/env/internal/status") != std::string::npos);

  // [P1-4] Field station without ReplayService (`topo.replay_rpc` offline or empty): Tab F2 hides
  // the legacy `VIRTUAL REPLAY` box completely!
  {
    const auto tab2_offline = RunMuonctlProcess(
        {"--topology", topo_path, "tui", "--dump-frame", "--ascii", "--tab", "2"});
    EXPECT_TRUE(tab2_offline.exit_code == 0);
    EXPECT_TRUE(CountHighBytes(tab2_offline.out) == 0U);
    EXPECT_TRUE(tab2_offline.out.find("F2:DAQ ") != std::string::npos);
    EXPECT_TRUE(tab2_offline.out.find("F2:DAQ/Replay") == std::string::npos);
    EXPECT_TRUE(tab2_offline.out.find("LIVE HARDWARE DAQ") != std::string::npos);
    EXPECT_TRUE(tab2_offline.out.find("VIRTUAL REPLAY") == std::string::npos);

    const auto tab2_empty = RunMuonctlProcess(
        {"--topology", topo_path, "--replay-rpc", "", "tui", "--dump-frame", "--ascii", "--tab",
         "2"});
    EXPECT_TRUE(tab2_empty.exit_code == 0);
    EXPECT_TRUE(tab2_empty.out.find("VIRTUAL REPLAY") == std::string::npos);
  }

  // [P1-1] Verify noun subcommand aliases (`muonctl hv|lv|gas|env|pose ...`) work identically to
  // `domains <name>` and hyphenated verbs!
  {
    const auto hv_def = RunMuonctlProcess({"--topology", topo_path, "hv", "--json"});
    const auto hv_st = RunMuonctlProcess({"--topology", topo_path, "hv", "status", "--json"});
    const auto hv_dom = RunMuonctlProcess({"--topology", topo_path, "domains", "hv", "--json"});
    EXPECT_TRUE(hv_def.exit_code == 0 && hv_st.exit_code == 0 && hv_dom.exit_code == 0);
    EXPECT_TRUE(Json::parse(hv_def.out) == Json::parse(hv_dom.out));
    EXPECT_TRUE(Json::parse(hv_st.out) == Json::parse(hv_dom.out));

    EXPECT_TRUE(RunMuonctlProcess({"--topology", topo_path, "hv", "set", "--channel", "mesh_bot",
                                   "--setpoint-v", "-512.5", "--enable"})
                    .exit_code == 0);
    EXPECT_TRUE(std::abs(hv_last_sp.load() - (-512.5)) < 1e-6);
    EXPECT_TRUE(
        RunMuonctlProcess({"--topology", topo_path, "hv", "clear-trip", "--channel", "mesh_bot"})
            .exit_code == 0);
    EXPECT_TRUE(hv_clear_calls.load() == 1);
    EXPECT_TRUE(RunMuonctlProcess({"--topology", topo_path, "hv", "ramp-all-off"}).exit_code == 0);
    EXPECT_TRUE(hv_off_calls.load() == 1);

    const auto lv_st = RunMuonctlProcess({"--topology", topo_path, "lv", "status", "--json"});
    const auto lv_dom = RunMuonctlProcess({"--topology", topo_path, "domains", "lv", "--json"});
    EXPECT_TRUE(lv_st.exit_code == 0 && lv_dom.exit_code == 0);
    EXPECT_TRUE(Json::parse(lv_st.out) == Json::parse(lv_dom.out));
    EXPECT_TRUE(
        RunMuonctlProcess({"--topology", topo_path, "lv", "set", "--rail", "fe_12v", "--disable"})
            .exit_code == 0);
    EXPECT_TRUE(!lv_last_en.load());
    EXPECT_TRUE(RunMuonctlProcess({"--topology", topo_path, "lv", "all-off"}).exit_code == 0);
    EXPECT_TRUE(lv_off_calls.load() == 1);

    const auto gas_st = RunMuonctlProcess({"--topology", topo_path, "gas", "status", "--json"});
    const auto gas_dom = RunMuonctlProcess({"--topology", topo_path, "domains", "gas", "--json"});
    EXPECT_TRUE(gas_st.exit_code == 0 && gas_dom.exit_code == 0);
    EXPECT_TRUE(Json::parse(gas_st.out) == Json::parse(gas_dom.out));
    EXPECT_TRUE(RunMuonctlProcess({"--topology", topo_path, "gas", "set", "--mode", "continuous",
                                   "--flow-sccm", "18.5"})
                    .exit_code == 0);
    EXPECT_TRUE(std::abs(gas_last_flow.load() - 18.5) < 1e-6);
    EXPECT_TRUE(
        RunMuonctlProcess({"--topology", topo_path, "gas", "set-flow", "--flow-sccm", "27.0"})
            .exit_code == 0);
    EXPECT_TRUE(std::abs(gas_last_flow.load() - 27.0) < 1e-6);
    EXPECT_TRUE(RunMuonctlProcess({"--topology", topo_path, "gas", "stop-flow"}).exit_code == 0);
    EXPECT_TRUE(gas_stop_calls.load() == 1);

    const auto env_def = RunMuonctlProcess({"--topology", topo_path, "env", "--json"});
    const auto env_st = RunMuonctlProcess({"--topology", topo_path, "env", "status", "--json"});
    EXPECT_TRUE(env_def.exit_code == 0 && env_st.exit_code == 0);
    EXPECT_TRUE(Json::parse(env_st.out).contains("env/internal"));

    const auto pose_st = RunMuonctlProcess({"--topology", topo_path, "pose", "status", "--json"});
    const auto pose_dom = RunMuonctlProcess({"--topology", topo_path, "domains", "pose", "--json"});
    EXPECT_TRUE(pose_st.exit_code == 0 && pose_dom.exit_code == 0);
    EXPECT_TRUE(Json::parse(pose_st.out) == Json::parse(pose_dom.out));
    EXPECT_TRUE(
        RunMuonctlProcess({"--topology", topo_path, "pose", "tare", "--ref-pitch", "29.25"})
            .exit_code == 0);
    EXPECT_TRUE(std::abs(pose_last_ref_pitch.load() - 29.25) < 1e-6);
  }

  host.stop_all();
  ctx.shutdown();
  fs::remove_all(base);
  std::cout << "  [PASS] Standalone per-domain slow-control RPC fallback without stationd\n";
}

void TestDualPlaneHwAndConfigCli() {
  const std::string base = "/tmp/muonctl_hw_cfg_" + std::to_string(::getpid());
  fs::remove_all(base);
  fs::create_directories(base + "/sysfs/2-1");
  fs::create_directories(base + "/sysfs/1-4");
  fs::create_directories(base + "/devbus/002");
  fs::create_directories(base + "/devbus/001");
  fs::create_directories(base + "/cfg");

  auto write_f = [](const std::string& p, const std::string& s) {
    std::ofstream ofs(p, std::ios::trunc);
    ofs << s;
  };

  // 1. Mock USB3 SuperSpeed FX3 (04b4:00f1 @ 5000 Mbps) + degraded USB2 FX3 (04b4:00f3 @ 480 Mbps)
  write_f(base + "/sysfs/2-1/idVendor", "04b4\n");
  write_f(base + "/sysfs/2-1/idProduct", "00f1\n");
  write_f(base + "/sysfs/2-1/busnum", "2\n");
  write_f(base + "/sysfs/2-1/devnum", "3\n");
  write_f(base + "/sysfs/2-1/speed", "5000\n");
  write_f(base + "/sysfs/2-1/product", "FX3 Streamer\n");
  write_f(base + "/devbus/002/003", "");

  write_f(base + "/sysfs/1-4/idVendor", "04b4\n");
  write_f(base + "/sysfs/1-4/idProduct", "00f3\n");
  write_f(base + "/sysfs/1-4/busnum", "1\n");
  write_f(base + "/sysfs/1-4/devnum", "7\n");
  write_f(base + "/sysfs/1-4/speed", "480\n");
  write_f(base + "/devbus/001/007", "");

  const auto usb_cap = RunMuonctlProcess(
      {"hw", "usb", "--sysfs-root", base + "/sysfs", "--devbus-root", base + "/devbus", "--json"});
  EXPECT_TRUE(usb_cap.exit_code == 0);
  const auto usb_j = Json::parse(usb_cap.out);
  EXPECT_TRUE(usb_j["fx3_count"] == 2);
  EXPECT_TRUE(usb_j["status"] == "DEGRADED_USB2");
  bool saw_ss = false;
  bool saw_usb2 = false;
  for (const auto& d : usb_j["devices"]) {
    if (d["negotiated_speed"] == "5000 Mbps SuperSpeed Gen1" && !d["degraded"].get<bool>()) {
      saw_ss = true;
    }
    if (d["negotiated_speed"] == "480 Mbps USB2 DEGRADED" && d["degraded"].get<bool>()) {
      saw_usb2 = true;
    }
  }
  EXPECT_TRUE(saw_ss && saw_usb2);

  // 2. Spin up a real MbusdServer TCP mux backed by SimModbusBus + guarded RTU bus in device_map.toml
  auto sim_bus = std::make_shared<muon::hal::SimModbusBus>(0);
  sim_bus->SetHoldingRegister(8U, 0U, 0x1234U);
  sim_bus->SetHoldingRegister(8U, 1U, 0x5678U);
  // USR-IO424T (`gen1_gas_usrio`) exposes FC04 input registers 0..3 (no holding register 0).
  sim_bus->SetInputRegisters(10U, 0U, {0x0FA0U, 0x03E8U});
  muon::hal::MbusdConfig mcfg{};
  mcfg.listen_host = "127.0.0.1";
  mcfg.listen_port = 0;
  mcfg.upstream_uri = "sim://hw_test";
  muon::hal::MbusdServer mbusd(
      mcfg, std::make_unique<muon::hal::SimModbusClient>(sim_bus), sim_bus);
  std::string merr;
  EXPECT_TRUE(mbusd.Start(merr));

  const std::string dm_path = base + "/cfg/device_map.toml";
  write_f(dm_path,
          "schema_version = 1\n"
          "machine_id = \"hw-plane-station\"\n"
          "[buses.bus_mux]\n"
          "uri = \"rtu:///dev/ttyS5?baud=19200\"\n"
          "shared = true\n"
          "mux_listen_uri = \"tcp://127.0.0.1:" +
              std::to_string(mbusd.bound_port()) +
              "\"\n"
              "[buses.bus_raw_rtu]\n"
              "uri = \"rtu:///dev/ttyS9?baud=9600\"\n"
              "shared = false\n"
              "[[devices]]\n"
              "component_id = \"hv_4ch\"\n"
              "domain_instance = \"hv\"\n"
              "bus_id = \"bus_mux\"\n"
              "unit_id = 8\n"
              "driver_model = \"gen1_hv_4ch\"\n"
              "[[devices]]\n"
              "component_id = \"gas_usrio\"\n"
              "domain_instance = \"gas\"\n"
              "bus_id = \"bus_mux\"\n"
              "unit_id = 10\n"
              "driver_model = \"gen1_gas_usrio\"\n"
              "[[devices]]\n"
              "component_id = \"gas_mfc\"\n"
              "domain_instance = \"gas\"\n"
              "bus_id = \"bus_raw_rtu\"\n"
              "unit_id = 4\n"
              "driver_model = \"gen1_gas_mfc\"\n");

  const auto mb_cap =
      RunMuonctlProcess({"hw", "modbus", "--device-map", dm_path, "--probe", "--count", "2", "--json"});
  EXPECT_TRUE(mb_cap.exit_code == 0);
  const auto mb_j = Json::parse(mb_cap.out);
  EXPECT_TRUE(mb_j["ok"].get<bool>());
  EXPECT_TRUE(mb_j["probes"].size() == 3U);
  EXPECT_TRUE(mb_j["probes"][0]["ok"].get<bool>());
  EXPECT_TRUE(mb_j["probes"][0]["register_bank"] == "holding");
  EXPECT_TRUE(mb_j["probes"][0]["registers"][0] == 0x1234U);
  EXPECT_TRUE(mb_j["probes"][1]["ok"].get<bool>());
  EXPECT_TRUE(mb_j["probes"][1]["register_bank"] == "input");
  EXPECT_TRUE(mb_j["probes"][1]["registers"][0] == 0x0FA0U);
  EXPECT_TRUE(mb_j["probes"][2]["skipped"].get<bool>());  // RTU collision guard active!
  mbusd.Stop();

  // 3. SQLite WAL read-only quick_check + table counts
  const std::string sql_path = base + "/telem_test.sqlite";
  {
    ::sqlite3* db = nullptr;
    EXPECT_TRUE(::sqlite3_open(sql_path.c_str(), &db) == SQLITE_OK);
    EXPECT_TRUE(::sqlite3_exec(db,
                               "PRAGMA journal_mode=WAL;"
                               "CREATE TABLE telem_rollup_1m(k TEXT, v REAL);"
                               "INSERT INTO telem_rollup_1m VALUES('hv.v', 880.0), ('daq.hz', 42.0);",
                               nullptr, nullptr, nullptr) == SQLITE_OK);
    ::sqlite3_close(db);
  }
  const auto sq_cap = RunMuonctlProcess({"hw", "sqlite", "--db", sql_path, "--json"});
  EXPECT_TRUE(sq_cap.exit_code == 0);
  const auto sq_j = Json::parse(sq_cap.out);
  EXPECT_TRUE(sq_j["ok"].get<bool>());
  EXPECT_TRUE(sq_j["databases"][0]["quick_check"] == "ok");
  EXPECT_TRUE(sq_j["databases"][0]["table_rows"]["telem_rollup_1m"] == 2);

  // 4. Clock adjtimex ground-truth
  const auto clk_cap = RunMuonctlProcess({"hw", "clock", "--json"});
  EXPECT_TRUE(clk_cap.exit_code == 0);
  const auto clk_j = Json::parse(clk_cap.out);
  EXPECT_TRUE(clk_j.contains("sync_state") && clk_j.contains("est_error_us"));

  // 5. `muonctl hw ipc` & `muonctl config get|validate|apply|rollback` over live IPC ConfigService
  const std::string cfg_rpc = "ipc://" + base + "/station_rpc.ipc";
  const std::string topo_path = base + "/cfg/station_topology.toml";
  write_f(topo_path,
          "schema_version = 1\n"
          "machine_id = \"hw-plane-station\"\n"
          "[station]\n"
          "rpc_endpoint = \"" +
              cfg_rpc +
              "\"\n"
              "[domains.daq]\n"
              "presence = \"optional\"\n");

  muon::config_service::StationConfigServiceOptions cs_opts{};
  cs_opts.config_dir = base + "/cfg";
  muon::config_service::StationConfigService cfg_svc(std::move(cs_opts));

  muon::backbone::BackboneContext ctx(1);
  muon::backbone::ControlNodeHost host(ctx);
  auto& ep = host.add_endpoint("station_cfg_ep", cfg_rpc);
  ep.register_handler<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
      "instrument", "GetStatus",
      [](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
         muon::v1::InstrumentStatus& rep) {
        rep.set_health(muon::v1::HEALTH_OK);
        return muon::backbone::ControlStatus::Ok();
      });
  muon::config_service::RegisterConfigServiceRpcHandlers(ep, cfg_svc);
  host.start_all();

  const auto ipc_cap = RunMuonctlProcess({"--topology", topo_path, "hw", "ipc", "--json"});
  EXPECT_TRUE(ipc_cap.exit_code == 0);
  EXPECT_TRUE(Json::parse(ipc_cap.out)["reachable_count"].get<int>() >= 1);

  const auto cget = RunMuonctlProcess({"--topology", topo_path, "config", "get", "--json"});
  EXPECT_TRUE(cget.exit_code == 0);
  EXPECT_TRUE(Json::parse(cget.out)["station_id"] == "hw-plane-station");

  const auto cval = RunMuonctlProcess(
      {"--topology", topo_path, "config", "validate", "--mva-wp", "tight", "--json"});
  EXPECT_TRUE(cval.exit_code == 0);
  EXPECT_TRUE(Json::parse(cval.out)["valid"].get<bool>());

  const auto capp = RunMuonctlProcess(
      {"--topology", topo_path, "config", "apply", "--mva-wp", "tight", "--comment", "cli-test",
       "--json"});
  EXPECT_TRUE(capp.exit_code == 0);
  EXPECT_TRUE(Json::parse(capp.out)["ok"].get<bool>());
  EXPECT_TRUE(Json::parse(capp.out)["snapshot"]["active_mva_working_point"] == "tight");

  const auto crb =
      RunMuonctlProcess({"--topology", topo_path, "config", "rollback", "previous", "--json"});
  EXPECT_TRUE(crb.exit_code == 0);
  EXPECT_TRUE(Json::parse(crb.out)["ok"].get<bool>());
  EXPECT_TRUE(Json::parse(crb.out)["snapshot"]["active_mva_working_point"] == "balanced");

  host.stop_all();
  ctx.shutdown();
  fs::remove_all(base);
  std::cout << "  [PASS] Dual-plane muonctl hw (usb/modbus/ipc/sqlite/clock) & muonctl config CLI\n";
}

void TestM4FiveTierMuonctlCli() {
  const std::string base = "/tmp/muonctl_m4_tiers_" + std::to_string(::getpid());
  fs::remove_all(base);
  fs::create_directories(base);

  const std::string st_ep = "ipc://" + base + "/station_rpc.ipc";
  const std::string hv_ep = "ipc://" + base + "/hv_rpc.ipc";
  muon::backbone::BackboneContext ctx(1);
  muon::backbone::ControlNodeHost host(ctx);
  auto& ep = host.add_endpoint("m4_station", st_ep);
  auto& hep = host.add_endpoint("m4_hv", hv_ep);

  std::atomic<bool> saw_bg_auth{false};
  std::atomic<bool> saw_bg_rel{false};
  std::atomic<bool> saw_local_bg_hv{false};

  ep.register_handler<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
      "instrument", "RequestAuthority",
      [&](const muon::backbone::ControlContext& rctx, const muon::v1::RequestAuthorityRequest& req,
          muon::v1::RequestAuthorityResponse& rep) {
        if (req.kind() == muon::v1::AUTHORITY_KIND_BREAK_GLASS) {
          saw_bg_auth.store(muon::backbone::IsAuthorizedLocalBreakGlassPeer(rctx),
                            std::memory_order_release);
        }
        rep.set_granted(true);
        rep.set_authority_token("tok-m4-cli");
        rep.mutable_authority()->set_kind(req.kind());
        rep.mutable_authority()->set_principal(req.principal());
        return muon::backbone::ControlStatus::Ok();
      });
  ep.register_handler<muon::v1::DomainCommandRequest, muon::v1::CommandResponse>(
      "instrument", "DomainCommand",
      [&](const muon::backbone::ControlContext&, const muon::v1::DomainCommandRequest& req,
          muon::v1::CommandResponse& rep) {
        rep.set_accepted(req.authority_token() == "tok-m4-cli");
        rep.set_state("executed");
        return muon::backbone::ControlStatus::Ok();
      });
  ep.register_handler<muon::v1::ReleaseAuthorityRequest, muon::v1::ReleaseAuthorityResponse>(
      "instrument", "ReleaseAuthority",
      [&](const muon::backbone::ControlContext&, const muon::v1::ReleaseAuthorityRequest& req,
          muon::v1::ReleaseAuthorityResponse& rep) {
        if (saw_bg_auth.load(std::memory_order_acquire)) {
          saw_bg_rel.store(true, std::memory_order_release);
        }
        rep.set_released(req.authority_token() == "tok-m4-cli");
        return muon::backbone::ControlStatus::Ok();
      });
  ep.register_handler<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
      "instrument", "SafetyPreempt",
      [&](const muon::backbone::ControlContext&, const muon::v1::SafetyCommandRequest&,
          muon::v1::CommandResponse& rep) {
        rep.set_accepted(true);
        rep.set_state("interlocked");
        return muon::backbone::ControlStatus::Ok();
      });
  hep.register_handler<muon::v1::HvRampAllOffRequest, muon::v1::CommandResponse>(
      "hv", "RampAllOff",
      [&](const muon::backbone::ControlContext& rctx, const muon::v1::HvRampAllOffRequest&,
          muon::v1::CommandResponse& rep) {
        const bool ok = (rctx.auth_source == "local_break_glass") &&
                        muon::backbone::IsAuthorizedLocalBreakGlassPeer(rctx);
        saw_local_bg_hv.store(ok, std::memory_order_release);
        rep.set_accepted(ok);
        rep.set_state("HV_STATE_OFF");
        return muon::backbone::ControlStatus::Ok();
      });

  host.start_all();

  // 1. Tier-2 `maint acquire` -> `maint cmd` -> `maint release`
  {
    const auto acq = RunMuonctlProcess(
        {"--station-rpc", st_ep, "--json", "maint", "acquire", "--scope", "hv", "--ttl", "120",
         "--reason", "tier2-check"});
    EXPECT_TRUE(acq.exit_code == 0 && Json::parse(acq.out)["granted"].get<bool>());
    const auto cmd = RunMuonctlProcess(
        {"--station-rpc", st_ep, "--json", "maint", "cmd", "hv", "ramp_all_off", "--token",
         "tok-m4-cli", "--reason", "tier2-maint-cmd"});
    EXPECT_TRUE(cmd.exit_code == 0 && Json::parse(cmd.out)["accepted"].get<bool>());
    const auto rel = RunMuonctlProcess(
        {"--station-rpc", st_ep, "--json", "maint", "release", "--token", "tok-m4-cli",
         "--reason", "done"});
    EXPECT_TRUE(rel.exit_code == 0 && Json::parse(rel.out)["released"].get<bool>());
  }

  // 2. Tier-3 `safety standby`
  {
    const auto sf = RunMuonctlProcess(
        {"--station-rpc", st_ep, "--json", "safety", "standby", "--reason", "tier3"});
    EXPECT_TRUE(sf.exit_code == 0 && Json::parse(sf.out)["accepted"].get<bool>());
  }

  // 3. Tier-4 `--break-glass` rejects tcp:// and succeeds on local ipc:// with 0600 journal!
  const std::string bg_journal = base + "/bg_journal.jsonl";
  {
    const auto bad = RunMuonctlProcess(
        {"--station-rpc", st_ep, "--break-glass", "--break-glass-reason", "remote-try",
         "--break-glass-journal", bg_journal, "--json", "hv", "ramp-all-off", "--rpc",
         "tcp://127.0.0.1:9999"});
    EXPECT_TRUE(bad.exit_code != 0);
    EXPECT_TRUE(bad.out.find("BREAK_GLASS_LOCAL_ONLY") != std::string::npos);

    const auto good = RunMuonctlProcess(
        {"--station-rpc", st_ep, "--break-glass", "--break-glass-reason", "emergency-cut",
         "--break-glass-journal", bg_journal, "--json", "hv", "ramp-all-off", "--rpc", hv_ep});
    EXPECT_TRUE(good.exit_code == 0 && Json::parse(good.out)["accepted"].get<bool>());
    EXPECT_TRUE(saw_local_bg_hv.load(std::memory_order_acquire) &&
                saw_bg_auth.load(std::memory_order_acquire) &&
                saw_bg_rel.load(std::memory_order_acquire));

    struct stat st{};
    EXPECT_TRUE(::stat(bg_journal.c_str(), &st) == 0);
    EXPECT_TRUE((st.st_mode & 0777) == 0600);
  }

  host.stop_all();
  ctx.shutdown();
  fs::remove_all(base);
  std::cout << "  [PASS] Tier 2/3/4 muonctl CLI (maint, safety, local ipc:// --break-glass + 0600 journal)\n";
}

void TestIpcDirAndSockDiscovery() {
  const fs::path base =
      fs::path("/tmp") / ("muon_ctl_ipcdir_" + std::to_string(static_cast<long>(::getpid())));
  std::error_code ec;
  fs::remove_all(base, ec);
  fs::create_directories(base, ec);
  // Create empty placeholder canonical UDS files to verify MUON_IPC_DIR auto-discovery.
  for (const char* name : {"muon-station.control.ipc", "muon-daq.control.ipc"}) {
    std::ofstream(base / name).close();
  }
  ::setenv("MUON_IPC_DIR", base.c_str(), 1);
  muon::instrument::cli::MuonctlEndpointOverrides ov{};
  muon::instrument::cli::MuonctlResolvedTopology topo{};
  std::string err;
  EXPECT_TRUE(muon::instrument::cli::ResolveMuonctlEndpoints(ov, topo, err));
  EXPECT_TRUE(topo.station_rpc == "ipc://" + (base / "muon-station.control.ipc").string());
  EXPECT_TRUE(topo.daq_rpc == "ipc://" + (base / "muon-daq.control.ipc").string());
  ::unsetenv("MUON_IPC_DIR");

  // Verify `muonctl safety abort --direct-ipc-dir <dir>` probes `<dir>/muon-daq.control.ipc`,
  // and `muonctl daq status --json` auto-discovers `MUON_IPC_DIR/muon-daq.control.ipc` via Muon::DaqHmi!
  muon::backbone::BackboneContext ctx(1);
  const std::string daq_ep = "ipc://" + (base / "muon-daq.control.ipc").string();
  std::atomic<bool> daq_aborted{false};
  muon::backbone::ControlServer daq_svc(ctx, daq_ep);
  daq_svc.register_handler<muon::v1::GetStatusRequest, muon::v1::DaqStatus>(
      "daq", "GetStatus",
      [](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
         muon::v1::DaqStatus& rep) {
        rep.mutable_identity()->set_domain("daq");
        rep.mutable_identity()->set_instance_id("daq-ipcdir-0");
        rep.set_health(muon::v1::HEALTH_OK);
        rep.set_state(muon::v1::DAQ_STATE_CONFIGURED);
        rep.set_board_variant("fx3_adas1128");
        rep.set_valid_frames(1234U);
        return muon::backbone::ControlStatus::Ok();
      });
  daq_svc.register_handler<muon::v1::DaqLifecycleRequest, muon::v1::CommandResponse>(
      "daq", "Abort",
      [&](const muon::backbone::ControlContext&, const muon::v1::DaqLifecycleRequest&,
          muon::v1::CommandResponse& rep) {
        daq_aborted.store(true);
        rep.set_accepted(true);
        rep.set_state("IDLE");
        return muon::backbone::ControlStatus::Ok();
      });
  daq_svc.start();

  // 1) `muonctl daq board-params --json` (offline Muon::DaqHmi schema reflection)
  const auto bp_res = RunMuonctlProcess({"daq", "board-params", "--json"});
  EXPECT_TRUE(bp_res.exit_code == 0);
  const auto bp_j = Json::parse(bp_res.out);
  EXPECT_TRUE(bp_j.is_object() || bp_j.is_array());
  EXPECT_TRUE(bp_res.out.find("fx3") != std::string::npos);

  // 2) `muonctl daq status --json` using ONLY MUON_IPC_DIR
  const auto daq_st = RunMuonctlProcess(
      {"daq", "status", "--json"},
      {{"MUON_IPC_DIR", base.string()}, {"MUON_STATION_TOPOLOGY", "__UNSET__"}},
      base.string());
  EXPECT_TRUE(daq_st.exit_code == 0);
  const auto daq_j = Json::parse(daq_st.out);
  EXPECT_TRUE(daq_j["state"] == "configured");
  EXPECT_TRUE(daq_j["valid_frames"] == 1234U);

  // 3) `muonctl safety abort --direct-ipc-dir <dir>`
  const auto res = RunMuonctlProcess(
      {"--station-control", "ipc://" + (base / "missing_station.control.ipc").string(),
       "--json", "safety", "abort", "--direct-ipc-dir", base.string()});
  EXPECT_TRUE(res.exit_code == 0);
  EXPECT_TRUE(daq_aborted.load());

  // 4) `muonctl gateway health` against zero-libhv loopback HTTP server
  {
    const int srv_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    EXPECT_TRUE(srv_fd >= 0);
    int yes = 1;
    (void)::setsockopt(srv_fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    struct sockaddr_in sin {};
    sin.sin_family = AF_INET;
    sin.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    sin.sin_port = 0;
    EXPECT_TRUE(::bind(srv_fd, reinterpret_cast<struct sockaddr*>(&sin), sizeof(sin)) == 0);
    socklen_t slen = sizeof(sin);
    EXPECT_TRUE(::getsockname(srv_fd, reinterpret_cast<struct sockaddr*>(&sin), &slen) == 0);
    const int gw_port = ntohs(sin.sin_port);
    EXPECT_TRUE(::listen(srv_fd, 4) == 0);

    std::thread http_srv([srv_fd]() {
      const int cfd = ::accept(srv_fd, nullptr, nullptr);
      if (cfd >= 0) {
        char rbuf[1024]{};
        (void)::recv(cfd, rbuf, sizeof(rbuf), 0);
        const std::string body = R"({"status":"ok","service":"muon-gatewayd"})";
        const std::string resp =
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: " +
            std::to_string(body.size()) + "\r\nConnection: close\r\n\r\n" + body;
        (void)::send(cfd, resp.data(), resp.size(), 0);
        ::close(cfd);
      }
      ::close(srv_fd);
    });

    const std::string gw_url = "http://127.0.0.1:" + std::to_string(gw_port);
    const auto gw_res =
        RunMuonctlProcess({"gateway", "health", "--url", gw_url, "--json"});
    http_srv.join();
    EXPECT_TRUE(gw_res.exit_code == 0);
    const auto gw_j = Json::parse(gw_res.out);
    EXPECT_TRUE(gw_j["status"] == "ok");
    EXPECT_TRUE(gw_j["service"] == "muon-gatewayd");
  }

  daq_svc.stop();
  ctx.shutdown();
  fs::remove_all(base, ec);
  std::cout << "  [PASS] MUON_IPC_DIR canonical UDS auto-discovery + muonctl daq/gateway/safety\n";
}

void TestActionsCatalogReflectionAndBenchSlices() {
  // 1. Verify `muonctl actions --json` reflects compiled (muon.v1.action) MethodOptions offline.
  const auto act_all = RunMuonctlProcess({"actions", "--json"});
  EXPECT_TRUE(act_all.exit_code == 0);
  const auto arr = Json::parse(act_all.out);
  EXPECT_TRUE(arr.is_array() && arr.size() >= 40U);

  bool saw_safety_preempt = false;
  bool saw_reload_topology = false;
  bool saw_daq_configure = false;
  for (const auto& item : arr) {
    const std::string method = item.value("method", "");
    const std::string svc = item.value("service", "");
    if (svc == "muon.v1.InstrumentControlService" && method == "SafetyPreempt") {
      saw_safety_preempt = true;
      EXPECT_TRUE(item.value("safety_exempt", false));
      EXPECT_TRUE(item.value("audit", false));
      EXPECT_TRUE(!item.value("verb", "").empty());
    } else if (svc == "muon.v1.PipelineService" && method == "ReloadTopology") {
      saw_reload_topology = true;
      EXPECT_TRUE(item.value("required_role", "") == "ROLE_KIND_ENGINEER");
    } else if (svc == "muon.v1.DaqService" && method == "Configure") {
      saw_daq_configure = true;
      EXPECT_TRUE(!item.value("summary", "").empty());
    }
  }
  EXPECT_TRUE(saw_safety_preempt && saw_reload_topology && saw_daq_configure);

  // Filtered `muonctl actions --service PipelineService --json`
  const auto act_pipe = RunMuonctlProcess({"actions", "--service", "PipelineService", "--json"});
  EXPECT_TRUE(act_pipe.exit_code == 0);
  const auto pipe_arr = Json::parse(act_pipe.out);
  EXPECT_TRUE(pipe_arr.is_array() && pipe_arr.size() >= 8U);
  for (const auto& item : pipe_arr) {
    EXPECT_TRUE(item.value("service", "") == "muon.v1.PipelineService");
  }

  // Table output check
  const auto act_tbl = RunMuonctlProcess({"actions", "--service", "hv"});
  EXPECT_TRUE(act_tbl.exit_code == 0);
  EXPECT_TRUE(act_tbl.out.find("HvService") != std::string::npos);
  EXPECT_TRUE(act_tbl.out.find("SetChannel") != std::string::npos);

  // 2. Verify MUON_IPC_DIR standalone slice discovery (`muon-pipe.control.ipc`, `muon-hv.control.ipc`)
  // and `muonctl tui --once` graceful degradation when stationd is offline!
  const fs::path base =
      fs::path("/tmp") / ("muon_ctl_m7_slice_" + std::to_string(static_cast<long>(::getpid())));
  std::error_code ec;
  fs::remove_all(base, ec);
  fs::create_directories(base, ec);

  muon::backbone::BackboneContext ctx(1);
  const std::string hv_ep = "ipc://" + (base / "muon-hv.control.ipc").string();
  muon::backbone::ControlServer hv_svc(ctx, hv_ep);
  hv_svc.register_handler<muon::v1::GetStatusRequest, muon::v1::HvStatus>(
      "hv", "GetStatus",
      [](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&, muon::v1::HvStatus& rep) {
        rep.mutable_identity()->set_instance_id("hv-slice-01");
        rep.set_health(muon::v1::HEALTH_OK);
        auto* ch = rep.add_channels();
        ch->set_channel_id("mesh_top");
        ch->set_state(muon::v1::HV_STATE_ON);
        ch->set_setpoint_v(840.0);
        ch->set_voltage_v(839.8);
        ch->set_current_na(12.5);
        return muon::backbone::ControlStatus::Ok();
      });
  hv_svc.start();

  // Check endpoint resolution under MUON_IPC_DIR with stationd offline
  ::setenv("MUON_IPC_DIR", base.c_str(), 1);
  {
    muon::instrument::cli::MuonctlEndpointOverrides ov{};
    muon::instrument::cli::MuonctlResolvedTopology resolved{};
    std::string err;
    EXPECT_TRUE(muon::instrument::cli::ResolveMuonctlEndpoints(ov, resolved, err));
    EXPECT_TRUE(resolved.pipe_rpc == "ipc://" + (base / "muon-pipe.control.ipc").string());
    EXPECT_TRUE(resolved.pipe_state == "ipc://" + (base / "muon-pipe.state.ipc").string());
    EXPECT_TRUE(resolved.RpcForService("hv") == hv_ep);
  }
  ::unsetenv("MUON_IPC_DIR");

  // Run `muonctl hv status --json` and `muonctl tui --once --ascii --tab 3` using ONLY MUON_IPC_DIR!
  const auto hv_cli = RunMuonctlProcess(
      {"hv", "status", "--json"},
      {{"MUON_IPC_DIR", base.string()}, {"MUON_STATION_TOPOLOGY", "__UNSET__"}},
      base.string());
  EXPECT_TRUE(hv_cli.exit_code == 0);
  EXPECT_TRUE(Json::parse(hv_cli.out)["hv"]["channels"][0]["channel_id"] == "mesh_top");

  const auto tui_once = RunMuonctlProcess(
      {"tui", "--once", "--ascii", "--tab", "3"},
      {{"MUON_IPC_DIR", base.string()}, {"MUON_STATION_TOPOLOGY", "__UNSET__"}},
      base.string());
  EXPECT_TRUE(tui_once.exit_code == 0);
  EXPECT_TRUE(tui_once.out.find("HV/mesh_top") != std::string::npos);
  EXPECT_TRUE(tui_once.out.find("839.8 V") != std::string::npos);

  hv_svc.stop();

#if defined(MUON_TEST_HAS_ONLINE_PIPE)
  // 3. Live `muonctl pipe status|topology|set|watch --once|reset-qc` against a real OnlinePipeApp!
  const std::string slab_ep = "ipc://" + (base / "muon-daq.data.ipc").string();
  const std::string pipe_rpc_ep = "ipc://" + (base / "muon-pipe.control.ipc").string();
  const std::string pipe_state_ep = "ipc://" + (base / "muon-pipe.state.ipc").string();

  muon::backbone::SlabPool slab_store(8U, 4096U);
  muon::backbone::DataPublisher slab_pub(ctx, slab_store, slab_ep);
  slab_pub.start();

  muon::online_pipe::OnlinePipeConfig pcfg{};
  pcfg.config_path = "T1_standard_muon.toml";
  pcfg.detector = "shentie";
  pcfg.slab_endpoint = slab_ep;
  pcfg.rpc_endpoint = pipe_rpc_ep;
  pcfg.state_pub_endpoint = pipe_state_ep;
  pcfg.workers = 1U;
  pcfg.quiet = true;

  muon::online_pipe::OnlinePipeApp pipe_app(pcfg);
  std::string perr;
  if (!pipe_app.Start(perr)) {
    std::cerr << "OnlinePipeApp::Start failed in muonctl_tunnel_tui_test: " << perr << "\n";
    EXPECT_TRUE(false);
  }

  const std::vector<std::pair<std::string, std::string>> slice_env = {
      {"MUON_IPC_DIR", base.string()},
      {"MUON_STATION_TOPOLOGY", "__UNSET__"},
  };

  // `muonctl pipe status --json`
  const auto p_st = RunMuonctlProcess({"pipe", "status", "--json"}, slice_env, base.string());
  EXPECT_TRUE(p_st.exit_code == 0);
  EXPECT_TRUE(Json::parse(p_st.out)["pipeline_name"] == "T1_standard_muon");

  // `muonctl pipe topology --raw`
  const auto p_raw = RunMuonctlProcess({"pipe", "topology", "--raw"}, slice_env, base.string());
  EXPECT_TRUE(p_raw.exit_code == 0);
  EXPECT_TRUE(p_raw.out.find("T1_standard_muon") != std::string::npos);

  // `muonctl pipe set event_builder.window_triggers=128 --json`
  const auto p_set = RunMuonctlProcess(
      {"pipe", "set", "event_builder.window_triggers=128", "--json"}, slice_env, base.string());
  EXPECT_TRUE(p_set.exit_code == 0);
  EXPECT_TRUE(Json::parse(p_set.out)["ok"].get<bool>());

  // Verify patched parameter took effect on the live OnlinePipeApp!
  const auto p_after_set =
      RunMuonctlProcess({"pipe", "topology", "--raw"}, slice_env, base.string());
  EXPECT_TRUE(p_after_set.exit_code == 0);
  EXPECT_TRUE(p_after_set.out.find("128") != std::string::npos);

  // Write modified topology file and run `muonctl pipe watch <file> --once --json`
  const fs::path watched_toml = base / "watched_tune.toml";
  {
    std::string tuned = p_after_set.out;
    const auto pos = tuned.find("T1_standard_muon");
    EXPECT_TRUE(pos != std::string::npos);
    tuned.replace(pos, std::string("T1_standard_muon").size(), "T1_watched_reload");
    std::ofstream(watched_toml) << tuned;
  }
  const auto p_watch = RunMuonctlProcess(
      {"pipe", "watch", watched_toml.string(), "--once", "--json"}, slice_env, base.string());
  EXPECT_TRUE(p_watch.exit_code == 0);
  EXPECT_TRUE(Json::parse(p_watch.out)["ok"].get<bool>());

  const auto p_st2 = RunMuonctlProcess({"pipe", "status", "--json"}, slice_env, base.string());
  EXPECT_TRUE(p_st2.exit_code == 0);
  EXPECT_TRUE(Json::parse(p_st2.out)["pipeline_name"] == "T1_watched_reload");

  // `muonctl pipe reset-qc --json`
  const auto p_rqc = RunMuonctlProcess({"pipe", "reset-qc", "--json"}, slice_env, base.string());
  EXPECT_TRUE(p_rqc.exit_code == 0);
  EXPECT_TRUE(Json::parse(p_rqc.out)["accepted"].get<bool>());

  // `muonctl tui --once --ascii --tab 4` in daq-pipe slice without stationd!
  const auto tui_pipe =
      RunMuonctlProcess({"tui", "--once", "--ascii", "--tab", "4"}, slice_env, base.string());
  EXPECT_TRUE(tui_pipe.exit_code == 0);
  EXPECT_TRUE(tui_pipe.out.find("T1_watched_reload") != std::string::npos);

  pipe_app.Stop();
  slab_pub.stop();
#endif

  ctx.shutdown();
  fs::remove_all(base, ec);
  std::cout << "  [PASS] muonctl actions reflection, MUON_IPC_DIR slices & muonctl pipe live hot-reload\n";
}

}  // namespace

int main() {
  TestTopologyParsingAndAutoDiscovery();
  TestInprocDynamicRpcAndQcHelpers();
  TestLiveIpcSubcommandsAndTuiDumpFrames();
  TestStandaloneDomainEndpointsWithoutStationd();
  TestDualPlaneHwAndConfigCli();
  TestM4FiveTierMuonctlCli();
  TestIpcDirAndSockDiscovery();
  TestActionsCatalogReflectionAndBenchSlices();
  std::cout << "instrument.muonctl_tunnel_tui_test PASS\n";
  return 0;
}
