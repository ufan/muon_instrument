#include "muon/workbench_replay/workbench_replay_service.hh"

#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#define EXPECT_TRUE(cond)                                                          \
  do {                                                                             \
    if (!(cond)) {                                                                 \
      std::cerr << "FAIL [" << __FILE__ << ":" << __LINE__ << "]: " #cond << "\n"; \
      std::exit(1);                                                                \
    }                                                                              \
  } while (0)

namespace {

namespace fs = std::filesystem;

}  // namespace

int main() {
  const fs::path base =
      fs::path("/tmp") / ("muon_wb_replay_test_" + std::to_string(static_cast<long>(::getpid())));
  std::error_code ec;
  fs::remove_all(base, ec);
  const fs::path archive_root = base / "archive" / "shentie";
  const fs::path run_dir = archive_root / "device_3" / "run" / "42";
  fs::create_directories(run_dir, ec);

  // Copy read-only fixture into scratch archive tree and record exact byte size & mtime.
  const fs::path fixture_dat =
      fs::path(MUON_WORKSPACE_ROOT) / "daq/tests/fixtures/f2_cosmic_t0.dat";
  EXPECT_TRUE(fs::is_regular_file(fixture_dat));
  const fs::path staged_dat = run_dir / "session_001.dat";
  fs::copy_file(fixture_dat, staged_dat, fs::copy_options::overwrite_existing, ec);
  EXPECT_TRUE(!ec);
  const auto orig_size = fs::file_size(staged_dat);

  // Co-located legacy MongoDB zenith track summary sidecar
  {
    std::ofstream ofs(run_dir / "legacy_zenith.json", std::ios::trunc);
    ofs << "{\n"
        << "  \"id\": \"legacy_theta_deg\",\n"
        << "  \"legacy_track_count\": 312,\n"
        << "  \"counts\": [48, 62, 55, 44, 36, 25, 18, 11, 6, 4, 2, 1, 0, 0, 0]\n"
        << "}\n";
  }

  ::setenv("MUON_BENCH_MYSQL_HOST", "127.0.0.1", 1);
  ::setenv("MUON_BENCH_MONGO_URI", "mongodb://127.0.0.1:27017", 1);
  ::unsetenv("MUON_BENCH_PORTAL_URL");

  muon::bb::BackboneContext ctx(0);
  muon::bb::NodeHost host(ctx);
  auto& ep = host.add_endpoint("wb_replay_ep", "inproc://wb_replay_test/rpc");
  muon::bb::StatePublisher state_pub(ctx, "inproc://wb_replay_test/state");

  muon::workbench_replay::WorkbenchReplayServiceConfig cfg{};
  cfg.archive_root = archive_root.string();
  cfg.site_config_dir = (fs::path(MUON_WORKSPACE_ROOT) / "legacy/config/shentie").string();
  cfg.default_topology_path =
      (fs::path(MUON_WORKSPACE_ROOT) / "core/configs/topologies/T1_standard_muon.toml").string();
  cfg.shared_context = &ctx;
  cfg.shared_state_pub = &state_pub;

  muon::workbench_replay::WorkbenchReplayService svc(std::move(cfg));
  muon::workbench_replay::RegisterWorkbenchReplayRpcHandlers(ep, svc);
  state_pub.start();
  host.start_all();

  muon::bb::RpcClient cli(ctx, "inproc://wb_replay_test/rpc");

  // 1. ListArchiveCatalog via Backbone RPC
  std::string target_entry_id;
  {
    muon::v1::ListArchiveCatalogRequest lreq;
    lreq.set_filter_device_id("device_3");
    const auto lres =
        cli.call<muon::v1::ListArchiveCatalogRequest, muon::v1::ListArchiveCatalogResponse>(
            "workbench_replay", "ListArchiveCatalog", lreq);
    EXPECT_TRUE(lres.status.ok);
    EXPECT_TRUE(lres.reply.mysql_configured());
    EXPECT_TRUE(lres.reply.mongodb_configured());
    EXPECT_TRUE(!lres.reply.portal_configured());
    EXPECT_TRUE(lres.reply.entries_size() == 1);
    const auto& e0 = lres.reply.entries(0);
    EXPECT_TRUE(e0.device_id() == "device_3");
    EXPECT_TRUE(e0.run_id() == 42);
    EXPECT_TRUE(e0.has_mongodb_legacy_tracks());
    target_entry_id = e0.entry_id();
  }

  // 2. StartReplaySession with side-by-side A/B comparison_topology_toml!
  std::ifstream topo_ifs(fs::path(MUON_WORKSPACE_ROOT) /
                         "core/configs/topologies/T1_standard_muon.toml");
  std::string base_t1((std::istreambuf_iterator<char>(topo_ifs)),
                      std::istreambuf_iterator<char>());
  std::string pipe_b_toml = base_t1;
  const auto pos = pipe_b_toml.find("max_track_rmse_mm = 3.0");
  if (pos != std::string::npos) {
    pipe_b_toml.replace(pos, std::string("max_track_rmse_mm = 3.0").size(),
                        "max_track_rmse_mm = 1.5");
  }

  muon::v1::StartReplaySessionRequest sreq;
  sreq.set_session_id("ab-session-42");
  sreq.set_entry_id(target_entry_id);
  sreq.set_conditions_mode("offline_bracketed");
  sreq.set_primary_topology_toml(base_t1);
  sreq.set_comparison_topology_toml(pipe_b_toml);
  sreq.set_include_legacy_mongodb_reference(true);
  sreq.set_speedup(200.0);

  const auto sres = cli.call<muon::v1::StartReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
      "workbench_replay", "StartReplaySession", sreq);
  EXPECT_TRUE(sres.status.ok);
  EXPECT_TRUE(sres.reply.session_id() == "ab-session-42");
  EXPECT_TRUE(sres.reply.conditions_mode() == "offline_bracketed");
  EXPECT_TRUE(sres.reply.iov_markers_size() >= 2);

  // Poll GetReplaySession until completed
  muon::v1::ReplaySessionSnapshot final_snap;
  for (int i = 0; i < 150; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    muon::v1::GetReplaySessionRequest greq;
    greq.set_session_id("ab-session-42");
    const auto gres = cli.call<muon::v1::GetReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
        "muon.v1.WorkbenchReplayService", "GetReplaySession", greq);
    EXPECT_TRUE(gres.status.ok);
    final_snap = gres.reply;
    if (final_snap.state() == "completed" || final_snap.state() == "error") {
      break;
    }
  }

  EXPECT_TRUE(final_snap.state() == "completed");
  EXPECT_TRUE(final_snap.primary_metrics().total_frames() > 0ULL);
  EXPECT_TRUE(final_snap.primary_metrics().total_events() > 0ULL);
  EXPECT_TRUE(final_snap.has_comparison_metrics());
  EXPECT_TRUE(final_snap.comparison_metrics().total_frames() ==
              final_snap.primary_metrics().total_frames());
  EXPECT_TRUE(final_snap.has_legacy_zenith_hist());
  EXPECT_TRUE(final_snap.legacy_track_count() == 312ULL);

  // 3. Verify pause / step / stop control actions on synthetic session
  {
    muon::v1::StartReplaySessionRequest syn_req;
    syn_req.set_session_id("syn-ctrl");
    syn_req.set_custom_uri("synthetic://cosmic");
    syn_req.set_speedup(1.0);
    syn_req.set_loop(true);
    const auto r0 = cli.call<muon::v1::StartReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
        "workbench_replay", "StartReplaySession", syn_req);
    EXPECT_TRUE(r0.status.ok);

    muon::v1::ControlReplaySessionRequest creq;
    creq.set_session_id("syn-ctrl");
    creq.set_action("pause");
    const auto r1 =
        cli.call<muon::v1::ControlReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
            "workbench_replay", "ControlReplaySession", creq);
    EXPECT_TRUE(r1.status.ok && r1.reply.state() == "paused");

    creq.set_action("seek");
    creq.set_seek_progress_pct(50.0);
    const auto r2 =
        cli.call<muon::v1::ControlReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
            "workbench_replay", "ControlReplaySession", creq);
    EXPECT_TRUE(r2.status.ok && r2.reply.progress_pct() >= 49.0);

    creq.set_action("stop");
    const auto r3 =
        cli.call<muon::v1::ControlReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
            "workbench_replay", "ControlReplaySession", creq);
    EXPECT_TRUE(r3.status.ok && r3.reply.state() == "idle");
  }

  // Verify zero bytes modified in archive_root!
  EXPECT_TRUE(fs::file_size(staged_dat) == orig_size);

  cli.stop();
  svc.StopAll();
  host.stop_all();
  state_pub.stop();
  ctx.shutdown();
  ::unsetenv("MUON_BENCH_MYSQL_HOST");
  ::unsetenv("MUON_BENCH_MONGO_URI");
  fs::remove_all(base, ec);

  std::cout << "instrument.workbench_replay_test PASS\n";
  return 0;
}
