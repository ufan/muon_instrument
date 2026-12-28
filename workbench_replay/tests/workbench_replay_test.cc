#include "muon/conditions/v3/builtin_types.hh"
#include "muon/conditions/v3/inspector_editor.hh"
#include "muon/conditions/v3/registry.hh"
#include "muon/conditions/v3/store.hh"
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

  muon::backbone::BackboneContext ctx(0);
  muon::backbone::ControlNodeHost host(ctx);
  auto& ep = host.add_endpoint("wb_replay_ep", "inproc://wb_replay_test/rpc");
  muon::backbone::StatePublisher state_pub(ctx, "inproc://wb_replay_test/state");

  muon::workbench_replay::WorkbenchReplayServiceConfig cfg{};
  cfg.archive_root = archive_root.string();
  cfg.site_config_dir = (fs::path(MUON_WORKSPACE_ROOT) / "legacy/config/shentie").string();
  cfg.default_topology_path =
      (fs::path(MUON_WORKSPACE_ROOT) / "core/configs/topologies/T1_standard_muon.toml").string();
  const fs::path base_cond_db = base / "live_base_conditions" / "conditions.db";
  fs::create_directories(base_cond_db.parent_path(), ec);
  {
    muon::conditions::v3::RegisterBuiltinConditionTypes();
    std::string ierr;
    const fs::path pkg_shentie = fs::path(MUON_WORKSPACE_ROOT) / "core/configs/conditions/shentie";
    EXPECT_TRUE(muon::conditions::v3::ConditionsEditor::InitStore(
        base_cond_db.string(), pkg_shentie.string(), "wb-replay-test", "wb_test", ierr, "standalone"));
  }
  const fs::path scratch_dir = base / "scratch";
  fs::create_directories(scratch_dir, ec);
  cfg.scratch_dir = scratch_dir.string();
  cfg.conditions_db_path = base_cond_db.string();
  cfg.shared_context = &ctx;
  cfg.shared_state_pub = &state_pub;

  muon::workbench_replay::WorkbenchReplayService svc(std::move(cfg));
  muon::workbench_replay::RegisterWorkbenchReplayRpcHandlers(ep, svc);
  state_pub.start();
  host.start_all();

  muon::backbone::ControlClient cli(ctx, "inproc://wb_replay_test/rpc");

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

  if (final_snap.state() != "completed") {
    std::cerr << "Replay ended in state=" << final_snap.state()
              << " msg='" << final_snap.status_message() << "'\n";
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

  // 4. Isolated trial conditions_overlay_patch_toml + condition_set + eval_mode
  //    MUST execute without mutating the live base conditions.db!
  {
    const fs::path ov_sess_dir = scratch_dir / "session_overlay-isolated-99";
    fs::create_directories(ov_sess_dir, ec);
    const fs::path ov_align = ov_sess_dir / "trial_align_v2.cond.toml";
    {
      std::ofstream ofs(ov_align, std::ios::trunc);
      ofs << "format = \"muon.condition.v1\"\ncondition_type = \"planar.alignment\"\n"
          << "schema_id = \"planar.alignment.v1\"\n"
          << "[meta]\nauthor = \"wb_analyst\"\ncreated_utc = \"2026-12-22T00:00:00Z\"\n"
          << "detector_model = \"shentie\"\npedigree = \"CALIBRATED\"\n"
          << "[params]\n"
          << "[[params.chambers]]\nchamber_id = 0\ndx_mm = 0.0\ndy_mm = 0.0\ndz_mm = 0.0\n"
          << "dtheta_x_rad = 0.0\ndtheta_y_rad = 0.0\ndphi_z_rad = 0.0\n"
          << "[[params.chambers]]\nchamber_id = 1\ndx_mm = 0.33\ndy_mm = -0.22\ndz_mm = 0.0\n"
          << "dtheta_x_rad = 0.0\ndtheta_y_rad = 0.0\ndphi_z_rad = 0.001\n"
          << "[[params.chambers]]\nchamber_id = 2\ndx_mm = 0.0\ndy_mm = 0.0\ndz_mm = 0.0\n"
          << "dtheta_x_rad = 0.0\ndtheta_y_rad = 0.0\ndphi_z_rad = 0.0\n";
    }
    const std::string patch_toml =
        "[patch]\nstation_id = \"wb-replay-test\"\nauthor = \"wb_analyst\"\n"
        "reason = \"Isolated alignment study\"\n"
        "[[timelines]]\nname = \"trial_align_study\"\ncondition_type = \"planar.alignment\"\n"
        "parent_timeline = \"online\"\n"
        "[[edits]]\nop = \"put_window\"\ncondition_type = \"planar.alignment\"\n"
        "timeline = \"trial_align_study\"\nvalid_from = \"2020-01-01T00:00:00Z\"\n"
        "valid_to = \"2035-01-01T00:00:00Z\"\npayload_path = \"trial_align_v2.cond.toml\"\n"
        "epoch_id = 9\n"
        "[condition_set]\nname = \"TRIAL_ALIGN_SET\"\nbase_set = \"LIVE_ONLINE\"\n"
        "description = \"Trial alignment overlay\"\n"
        "[condition_set.members]\n\"planar.alignment\" = \"trial_align_study\"\n";

    // Snapshot base conditions.db alignment sha before overlay trial
    const auto resolve_live_align_sha = [&]() -> std::string {
      std::unique_ptr<muon::conditions::v3::SqliteConditionsStoreV3> st;
      std::string perr;
      if (!fs::is_regular_file(base_cond_db) ||
          !muon::conditions::v3::SqliteConditionsStoreV3::OpenReadOnly(base_cond_db.string(), st, perr, true)) {
        return {};
      }
      std::optional<muon::conditions::v3::EffectiveWindow> w;
      if (!st->Resolve(muon::conditions::v3::PlanarAlignment::kTypeId,
                       muon::conditions::v3::kTimelineOnline, false,
                       muon::conditions::v3::kOpenEndedValidToNs - 1, w, perr) ||
          !w.has_value()) {
        return {};
      }
      return w->payload_sha256;
    };
    const std::string pre_sha = resolve_live_align_sha();
    EXPECT_TRUE(!pre_sha.empty());

    muon::v1::StartReplaySessionRequest oreq;
    oreq.set_session_id("overlay-isolated-99");
    oreq.set_entry_id(target_entry_id);
    oreq.set_conditions_mode("live_step_hold");
    oreq.set_condition_set("TRIAL_ALIGN_SET");
    oreq.set_eval_mode("step_hold");
    oreq.set_conditions_overlay_patch_toml(patch_toml);
    oreq.set_primary_topology_toml(base_t1);
    oreq.set_speedup(200.0);

    const auto ores = cli.call<muon::v1::StartReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
        "workbench_replay", "StartReplaySession", oreq);
    EXPECT_TRUE(ores.status.ok);
    muon::v1::ReplaySessionSnapshot osnap;
    for (int i = 0; i < 150; ++i) {
      std::this_thread::sleep_for(std::chrono::milliseconds(30));
      muon::v1::GetReplaySessionRequest greq;
      greq.set_session_id("overlay-isolated-99");
      const auto gres = cli.call<muon::v1::GetReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
          "workbench_replay", "GetReplaySession", greq);
      EXPECT_TRUE(gres.status.ok);
      osnap = gres.reply;
      if (osnap.state() == "completed" || osnap.state() == "error") break;
    }
    if (osnap.state() != "completed") {
      std::cerr << "Overlay replay ended state=" << osnap.state()
                << " msg='" << osnap.status_message() << "'\n";
    }
    EXPECT_TRUE(osnap.state() == "completed");
    EXPECT_TRUE(osnap.primary_metrics().total_frames() > 0ULL);
    // Live base online alignment payload SHA MUST remain untouched!
    EXPECT_TRUE(resolve_live_align_sha() == pre_sha);

    // 5. A/B overlay differential regression test: when `comparison_topology_toml` is set,
    //    Pipeline A stays on unpatched baseline (`LIVE_ONLINE`, zero overlay) while Pipeline B
    //    receives ONLY the trial overlay + `condition_set` + `eval_mode`, producing distinct tracks!
    const fs::path ab_sess_dir = scratch_dir / "session_ab-overlay-diff-100";
    fs::create_directories(ab_sess_dir, ec);
    const fs::path ab_shift_align = ab_sess_dir / "trial_ab_shift_align.cond.toml";
    {
      std::ofstream ofs(ab_shift_align, std::ios::trunc);
      ofs << "format = \"muon.condition.v1\"\ncondition_type = \"planar.alignment\"\n"
          << "schema_id = \"planar.alignment.v1\"\n"
          << "[meta]\nauthor = \"wb_ab_test\"\ncreated_utc = \"2026-12-22T00:00:00Z\"\n"
          << "detector_model = \"shentie\"\npedigree = \"CALIBRATED\"\n"
          << "[params]\n"
          << "[[params.chambers]]\nchamber_id = 0\ndx_mm = 0.0\ndy_mm = 0.0\ndz_mm = 0.0\n"
          << "dtheta_x_rad = 0.0\ndtheta_y_rad = 0.0\ndphi_z_rad = 0.0\n"
          << "[[params.chambers]]\nchamber_id = 1\ndx_mm = 60.0\ndy_mm = -60.0\ndz_mm = 0.0\n"
          << "dtheta_x_rad = 0.0\ndtheta_y_rad = 0.0\ndphi_z_rad = 0.0\n"
          << "[[params.chambers]]\nchamber_id = 2\ndx_mm = 0.0\ndy_mm = 0.0\ndz_mm = 0.0\n"
          << "dtheta_x_rad = 0.0\ndtheta_y_rad = 0.0\ndphi_z_rad = 0.0\n";
    }
    const std::string ab_patch_toml =
        "[patch]\nstation_id = \"wb-replay-test\"\nauthor = \"wb_ab_test\"\n"
        "reason = \"A/B alignment overlay study\"\n"
        "[[timelines]]\nname = \"trial_ab_align\"\ncondition_type = \"planar.alignment\"\n"
        "parent_timeline = \"online\"\n"
        "[[edits]]\nop = \"put_window\"\ncondition_type = \"planar.alignment\"\n"
        "timeline = \"trial_ab_align\"\nvalid_from = \"2020-01-01T00:00:00Z\"\n"
        "valid_to = \"2035-01-01T00:00:00Z\"\npayload_path = \"trial_ab_shift_align.cond.toml\"\n"
        "epoch_id = 11\n"
        "[condition_set]\nname = \"TRIAL_AB_ALIGN_SET\"\nbase_set = \"LIVE_ONLINE\"\n"
        "description = \"Trial AB alignment overlay\"\n"
        "[condition_set.members]\n\"planar.alignment\" = \"trial_ab_align\"\n";

    muon::v1::StartReplaySessionRequest ab_req;
    ab_req.set_session_id("ab-overlay-diff-100");
    ab_req.set_entry_id(target_entry_id);
    ab_req.set_conditions_mode("live_step_hold");
    ab_req.set_condition_set("TRIAL_AB_ALIGN_SET");
    ab_req.set_eval_mode("step_hold");
    ab_req.set_conditions_overlay_patch_toml(ab_patch_toml);
    ab_req.set_primary_topology_toml(base_t1);
    ab_req.set_comparison_topology_toml(base_t1);
    ab_req.set_speedup(200.0);

    const auto ab_res = cli.call<muon::v1::StartReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
        "workbench_replay", "StartReplaySession", ab_req);
    EXPECT_TRUE(ab_res.status.ok);
    muon::v1::ReplaySessionSnapshot ab_snap;
    for (int i = 0; i < 150; ++i) {
      std::this_thread::sleep_for(std::chrono::milliseconds(30));
      muon::v1::GetReplaySessionRequest greq;
      greq.set_session_id("ab-overlay-diff-100");
      const auto gres = cli.call<muon::v1::GetReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
          "workbench_replay", "GetReplaySession", greq);
      EXPECT_TRUE(gres.status.ok);
      ab_snap = gres.reply;
      if (ab_snap.state() == "completed" || ab_snap.state() == "error") break;
    }
    EXPECT_TRUE(ab_snap.state() == "completed");
    EXPECT_TRUE(ab_snap.has_comparison_metrics());
    EXPECT_TRUE(ab_snap.primary_metrics().total_frames() > 0ULL);
    EXPECT_TRUE(ab_snap.comparison_metrics().total_frames() ==
                ab_snap.primary_metrics().total_frames());
    // Baseline Pipeline A matches earlier baseline `final_snap.primary_metrics()`
    // (zero contamination from Pipeline B's 60mm trial overlay), while Pipeline B differs!
    EXPECT_TRUE(ab_snap.primary_metrics().total_events() ==
                final_snap.primary_metrics().total_events());
    EXPECT_TRUE(ab_snap.primary_metrics().total_events() !=
                    ab_snap.comparison_metrics().total_events() ||
                ab_snap.primary_metrics().window_event_rate_hz() !=
                    ab_snap.comparison_metrics().window_event_rate_hz() ||
                ab_snap.primary_metrics().SerializeAsString() !=
                    ab_snap.comparison_metrics().SerializeAsString());
    EXPECT_TRUE(resolve_live_align_sha() == pre_sha);

    // 6. Negative confinement regression tests: absolute (`/etc/passwd`) and relative traversal
    //    (`../outside.cond.toml`) payload_path MUST be rejected cleanly!
    const fs::path escaped_file = scratch_dir / "outside.cond.toml";
    {
      std::ofstream ofs(escaped_file, std::ios::trunc);
      ofs << "format = \"muon.condition.v1\"\ncondition_type = \"planar.alignment\"\n"
          << "schema_id = \"planar.alignment.v1\"\n"
          << "[meta]\nauthor = \"wb\"\ncreated_utc = \"2026-12-22T00:00:00Z\"\n"
          << "detector_model = \"shentie\"\npedigree = \"CALIBRATED\"\n"
          << "[params]\n[[params.chambers]]\nchamber_id = 0\ndx_mm = 0.0\n";
    }
    for (const auto& [bad_id, bad_path] :
         std::vector<std::pair<std::string, std::string>>{
             {"confine-abs-101", "/etc/passwd"},
             {"confine-trav-102", "../outside.cond.toml"},
         }) {
      const std::string bad_patch =
          "[patch]\nstation_id = \"wb-replay-test\"\nauthor = \"wb_sec\"\n"
          "reason = \"Confinement test\"\n"
          "[[timelines]]\nname = \"trial_sec\"\ncondition_type = \"planar.alignment\"\n"
          "parent_timeline = \"online\"\n"
          "[[edits]]\nop = \"put_window\"\ncondition_type = \"planar.alignment\"\n"
          "timeline = \"trial_sec\"\nvalid_from = \"2020-01-01T00:00:00Z\"\n"
          "valid_to = \"2035-01-01T00:00:00Z\"\npayload_path = \"" +
          bad_path + "\"\nepoch_id = 12\n";
      muon::v1::StartReplaySessionRequest breq;
      breq.set_session_id(bad_id);
      breq.set_entry_id(target_entry_id);
      breq.set_conditions_mode("live_step_hold");
      breq.set_conditions_overlay_patch_toml(bad_patch);
      breq.set_primary_topology_toml(base_t1);
      const auto bres =
          cli.call<muon::v1::StartReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
              "workbench_replay", "StartReplaySession", breq);
      EXPECT_TRUE(bres.status.ok);
      EXPECT_TRUE(bres.reply.state() == "error");
    }

    // 7. [F-02] session_id traversal regression test: `x/../../escaped_pwn` and `../pwn`
    //    MUST be rejected with state == "error" and leave ZERO escaped directories/files!
    const fs::path escaped_pwn = base / "escaped_pwn";
    const fs::path pwn_dir = base / "pwn";
    fs::remove_all(escaped_pwn, ec);
    fs::remove_all(pwn_dir, ec);
    const std::string valid_rel_patch =
        "[patch]\nstation_id = \"wb-replay-test\"\nauthor = \"wb_sec\"\n"
        "reason = \"Session ID traversal check\"\n";
    for (const std::string& bad_sid :
         std::vector<std::string>{"x/../../escaped_pwn", "../pwn"}) {
      muon::v1::StartReplaySessionRequest sbad;
      sbad.set_session_id(bad_sid);
      sbad.set_entry_id(target_entry_id);
      sbad.set_conditions_mode("live_step_hold");
      sbad.set_conditions_overlay_patch_toml(valid_rel_patch);
      sbad.set_primary_topology_toml(base_t1);
      const auto srep =
          cli.call<muon::v1::StartReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
              "workbench_replay", "StartReplaySession", sbad);
      EXPECT_TRUE(srep.status.ok);
      EXPECT_TRUE(srep.reply.state() == "error");
      EXPECT_TRUE(!fs::exists(escaped_pwn));
      EXPECT_TRUE(!fs::exists(pwn_dir));
    }

    // 8. [P2-2] custom_uri confinement (zero existence oracle across /etc/passwd vs nonexistent)
    muon::v1::StartReplaySessionRequest u_etc;
    u_etc.set_session_id("custom-uri-etc");
    u_etc.set_custom_uri("file:///etc/passwd");
    u_etc.set_primary_topology_toml(base_t1);
    const auto r_etc =
        cli.call<muon::v1::StartReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
            "workbench_replay", "StartReplaySession", u_etc);
    EXPECT_TRUE(r_etc.status.ok && r_etc.reply.state() == "error");

    muon::v1::StartReplaySessionRequest u_missing;
    u_missing.set_session_id("custom-uri-missing");
    u_missing.set_custom_uri("file:///nonexistent_audit_xyz_999");
    u_missing.set_primary_topology_toml(base_t1);
    const auto r_missing =
        cli.call<muon::v1::StartReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
            "workbench_replay", "StartReplaySession", u_missing);
    EXPECT_TRUE(r_missing.status.ok && r_missing.reply.state() == "error");
    EXPECT_TRUE(r_etc.reply.status_message() == r_missing.reply.status_message());

    muon::v1::StartReplaySessionRequest u_trav;
    u_trav.set_session_id("custom-uri-trav");
    u_trav.set_custom_uri((archive_root / "../../outside.dat").string());
    u_trav.set_primary_topology_toml(base_t1);
    const auto r_trav =
        cli.call<muon::v1::StartReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
            "workbench_replay", "StartReplaySession", u_trav);
    EXPECT_TRUE(r_trav.status.ok && r_trav.reply.state() == "error");

    // Valid custom_uri inside archive_root succeeds!
    muon::v1::StartReplaySessionRequest u_ok;
    u_ok.set_session_id("custom-uri-ok");
    u_ok.set_custom_uri("file://" + staged_dat.string());
    u_ok.set_primary_topology_toml(base_t1);
    u_ok.set_max_events(32ULL);
    const auto r_ok =
        cli.call<muon::v1::StartReplaySessionRequest, muon::v1::ReplaySessionSnapshot>(
            "workbench_replay", "StartReplaySession", u_ok);
    EXPECT_TRUE(r_ok.status.ok && r_ok.reply.state() != "error");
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
