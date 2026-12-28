#include <unistd.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>

#ifndef MUON_TEST_ASSERT
#define MUON_TEST_ASSERT(cond)                                                  \
  do {                                                                          \
    if (!(cond)) {                                                              \
      std::fprintf(stderr, "ASSERT FAILED [%s:%d]: %s\n", __FILE__, __LINE__,   \
                   #cond);                                                      \
      std::abort();                                                             \
    }                                                                           \
  } while (false)
#endif
#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/instrument/station_host.hh"
#include "muon/regime/tbm_replay.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/env.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/regime.pb.h"
#include "muon/v1/telemetry.pb.h"

namespace {

namespace fs = std::filesystem;

struct ScopedDir {
  fs::path path;
  explicit ScopedDir(fs::path p) : path(std::move(p)) { fs::create_directories(path); }
  ~ScopedDir() {
    std::error_code ec;
    fs::remove_all(path, ec);
  }
};

void TestTbmReplaySchemasAndRealFixtures(const fs::path& tmp_dir) {
  const fs::path ws_root(MUON_WORKSPACE_ROOT);
  const fs::path rings_json =
      ws_root / "testdata/scratch/shentie_v2_replay/device3_shield_rings_1367_1368.json";
  const fs::path api_json =
      ws_root / "testdata/scratch/shentie_v2_replay/tbm_api_labeled_slice.json";

  if (fs::exists(rings_json)) {
    muon::regime::TbmReplaySource src;
    std::string err;
    MUON_TEST_ASSERT(src.LoadFromFile(rings_json.string(), err));
    MUON_TEST_ASSERT(src.size() >= 2U);
    auto obs = src.CollectUpTo(src.last_recorded_utc_ns(), false, src.first_recorded_utc_ns(), 0ULL);
    MUON_TEST_ASSERT(obs.size() == src.size());
    muon::regime::ExtractedTierEstimate est{};
    MUON_TEST_ASSERT(muon::regime::OfficialLogExtractor::ParsePayload(obs.front(), est, err));
    MUON_TEST_ASSERT(est.valid && est.has_ring_no && est.ring_no == 1367);
  }

  if (fs::exists(api_json)) {
    muon::regime::TbmReplaySource src;
    std::string err;
    MUON_TEST_ASSERT(src.LoadFromFile(api_json.string(), err));
    MUON_TEST_ASSERT(!src.empty());
    auto obs = src.CollectUpTo(src.first_recorded_utc_ns(), false, src.first_recorded_utc_ns(), 0ULL);
    MUON_TEST_ASSERT(!obs.empty());
    muon::regime::ExtractedTierEstimate est{};
    MUON_TEST_ASSERT(muon::regime::OfficialLogExtractor::ParsePayload(obs.front(), est, err));
    MUON_TEST_ASSERT(est.valid && est.has_ring_no && est.ring_no == 766);
    MUON_TEST_ASSERT(est.regime_label == "tbm_excavating");
  }

  // Test stringified shield_raw + is_valid=0 rejection + CSV TBM schema.
  const fs::path tbm_mixed = tmp_dir / "tbm_mixed.json";
  {
    std::ofstream ofs(tbm_mixed);
    ofs << R"([
      {"timestamp": 1781400000, "ring_number": 1367, "is_valid": 1, "shield_raw": "{\"SHIELD_STATE\":\"拼装\",\"CURRENT_RINGNUM\":1367,\"REAL_MILEAGE\":512.4}"},
      {"timestamp": 1781400010, "ring_number": 9999, "is_valid": 0, "state": "掘进"}
    ])";
  }
  muon::regime::TbmReplaySource mixed;
  std::string err;
  MUON_TEST_ASSERT(mixed.LoadFromFile(tbm_mixed.string(), err));
  MUON_TEST_ASSERT(mixed.size() == 1U);
  auto obs = mixed.CollectUpTo(1781400020ULL * 1000000000ULL, false, 0ULL, 0ULL);
  MUON_TEST_ASSERT(obs.size() == 1U);
  muon::regime::ExtractedTierEstimate est{};
  MUON_TEST_ASSERT(muon::regime::OfficialLogExtractor::ParsePayload(obs.front(), est, err));
  MUON_TEST_ASSERT(est.ring_no == 1367);
  MUON_TEST_ASSERT(est.regime_label == "tbm_ring_build");
  MUON_TEST_ASSERT(est.has_chainage_m && std::abs(est.chainage_m - 512.4) < 1e-6);

  // Explicit is_valid=0 observation passed directly to OfficialLogExtractor must be rejected cleanly.
  muon::regime::SignalObservation invalid_obs{};
  invalid_obs.origin_tier = muon::regime::OriginTier::kOfficialLog;
  invalid_obs.event_time_utc_ns = 1781400010ULL * 1000000000ULL;
  invalid_obs.payload_json = R"({"ring_number":9999,"is_valid":0,"state":"掘进"})";
  MUON_TEST_ASSERT(!muon::regime::OfficialLogExtractor::ParsePayload(invalid_obs, est, err));
}

void TestStationHostSynchronizedScenarioReplay(const fs::path& tmp_dir) {
  const fs::path csv_path = tmp_dir / "station_trace.csv";
  {
    std::ofstream ofs(csv_path);
    ofs << "time,out_tempture,humidity,box_tempture,box_humidity,"
           "air_run_status,air_inside_temp,air_outside_temp,air_set_temp,air_fault_code,"
           "vibrate_vx,vibrate_vy,vibrate_vz,box_vibrate_vx,box_vibrate_vy,box_vibrate_vz,"
           "angle_x,angle_y,angle_z,shield_state,ring_number,chainage_m\n";
    ofs << "2026-06-14 10:00:00,26.5,55.0,23.5,42.0,1,23.1,26.8,22.0,0,10,5,3,1,1,1,0.1,0.2,0.0,停止,1367,100.0\n";
    ofs << "2026-06-14 10:00:10,26.7,55.5,24.0,43.0,1,23.4,27.0,22.0,0,20,10,5,2,2,2,0.1,0.2,0.0,拼装,1367,100.2\n";
    ofs << "2026-06-14 10:00:20,27.1,56.0,25.2,44.0,0,24.8,27.2,23.0,4,150,80,60,5,5,5,0.2,0.2,0.0,掘进,1368,100.9\n";
    ofs << "2026-06-14 10:00:30,27.4,56.5,25.5,44.5,1,24.0,27.3,22.5,0,12,6,4,1,1,1,0.1,0.2,0.0,停止,1368,101.0\n";
  }

  // Mock external muon_replay ReplayService endpoint + external pipeline StatePublisher.
  muon::backbone::BackboneContext mock_ctx(1);
  const std::string mock_replay_rpc = "ipc://" + (tmp_dir / "mock_replay_rpc.ipc").string();
  const std::string mock_pipe_state = "ipc://" + (tmp_dir / "mock_pipe_state.ipc").string();
  muon::backbone::ControlNodeHost mock_host(mock_ctx);
  auto& rep_ep = mock_host.add_endpoint("mock_replay", mock_replay_rpc);
  std::atomic<int> daq_pause_calls{0};
  std::atomic<int> daq_resume_calls{0};
  std::atomic<int> daq_seek_calls{0};
  std::atomic<int> daq_speedup_calls{0};
  std::atomic<std::uint64_t> daq_frames_published{42ULL};

  rep_ep.register_handler<muon::v1::GetStatusRequest, muon::v1::ReplayStatus>(
      "replay", "GetReplayStatus",
      [&](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
          muon::v1::ReplayStatus& rep) {
        rep.set_frames_published(daq_frames_published.load(std::memory_order_relaxed));
        rep.set_pacing_mode("max_speed");
        rep.set_speedup(5.0);
        return muon::backbone::ControlStatus::Ok();
      });
  rep_ep.register_handler<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
      "replay", "Pause",
      [&](const muon::backbone::ControlContext&, const muon::v1::ReplaySimpleRequest&,
          muon::v1::CommandResponse& rep) {
        daq_pause_calls.fetch_add(1, std::memory_order_relaxed);
        rep.set_accepted(true);
        return muon::backbone::ControlStatus::Ok();
      });
  rep_ep.register_handler<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
      "replay", "Resume",
      [&](const muon::backbone::ControlContext&, const muon::v1::ReplaySimpleRequest&,
          muon::v1::CommandResponse& rep) {
        daq_resume_calls.fetch_add(1, std::memory_order_relaxed);
        rep.set_accepted(true);
        return muon::backbone::ControlStatus::Ok();
      });
  rep_ep.register_handler<muon::v1::ReplaySeekRequest, muon::v1::CommandResponse>(
      "replay", "Seek",
      [&](const muon::backbone::ControlContext&, const muon::v1::ReplaySeekRequest&,
          muon::v1::CommandResponse& rep) {
        daq_seek_calls.fetch_add(1, std::memory_order_relaxed);
        rep.set_accepted(true);
        return muon::backbone::ControlStatus::Ok();
      });
  rep_ep.register_handler<muon::v1::ReplaySpeedupRequest, muon::v1::CommandResponse>(
      "replay", "SetSpeedup",
      [&](const muon::backbone::ControlContext&, const muon::v1::ReplaySpeedupRequest&,
          muon::v1::CommandResponse& rep) {
        daq_speedup_calls.fetch_add(1, std::memory_order_relaxed);
        rep.set_accepted(true);
        return muon::backbone::ControlStatus::Ok();
      });
  mock_host.start_all();

  muon::backbone::StatePublisher mock_pipe_pub(mock_ctx, mock_pipe_state);
  mock_pipe_pub.start();

  // Short-timeout replay topology to verify StationPoller does NOT raise frozen_value while paused!
  const fs::path topo_path = tmp_dir / "replay_topology.toml";
  {
    std::ofstream ofs(topo_path);
    ofs << R"(
[safety]
time_source = "replay"
poll_interval_ms = 50
default_max_age_s = 0.12
stale_recovery_delay_s = 0.0

[domains.daq]
presence = "disabled"

[domains.dqm]
presence = "disabled"

[domains.hv]
presence = "required"

[domains.gas]
presence = "required"

[domains.env_internal]
presence = "required"

[domains.pose]
presence = "optional"

[domains.regimed]
presence = "optional"
)";
  }

  muon::instrument::StationHostConfig hcfg{};
  hcfg.mode = muon::instrument::StationMode::kReplay;
  hcfg.topology_path = topo_path.string();
  hcfg.replay_csv_path = csv_path.string();
  hcfg.replay_clock_mode = muon::hal::ReplayClockMode::kRecorded;
  hcfg.replay_loop = false;
  hcfg.replay_speedup = 1.0;
  hcfg.ipc_dir = (tmp_dir / "station_ipc").string();
  hcfg.db_dir = (tmp_dir / "station_db").string();
  hcfg.replay_daq_rpc_endpoint = mock_replay_rpc;
  hcfg.pipe_state_endpoint = mock_pipe_state;
  hcfg.domain_tick_ms = 5000U;  // We step deterministically in test while IPC RPC stays live.
  hcfg.instance_id = "test-replay-station";

  muon::instrument::StationHost host(hcfg);
  std::string err;
  MUON_TEST_ASSERT(host.Start(err));

  muon::backbone::ControlClient rpc(mock_ctx, host.rpc_endpoint());
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(1500);

  // 1. Verify initial frame 0 emitted ONLY ONCE (not 8x across domains!) and HVAC fields mapped.
  {
    muon::v1::GetStatusRequest greq;
    const auto sres = rpc.call<muon::v1::GetStatusRequest, muon::v1::ScenarioReplayStatus>(
        "scenario_replay", "GetStatus", greq, ropts);
    MUON_TEST_ASSERT(sres.status.ok);
    MUON_TEST_ASSERT(sres.reply.sensor_frames() == 1U);
    MUON_TEST_ASSERT(sres.reply.daq_frames() == 42U);
    MUON_TEST_ASSERT(sres.reply.tbm_events() >= 1U);

    const auto eres = rpc.call<muon::v1::GetStatusRequest, muon::v1::EnvStatus>(
        "env/internal", "GetStatus", greq, ropts);
    MUON_TEST_ASSERT(eres.status.ok);
    MUON_TEST_ASSERT(eres.reply.has_hvac_running() && eres.reply.hvac_running() == true);
    MUON_TEST_ASSERT(eres.reply.has_hvac_set_temp_c() &&
           std::abs(eres.reply.hvac_set_temp_c() - 22.0) < 1e-6);
    MUON_TEST_ASSERT(eres.reply.has_hvac_fault_code() && eres.reply.hvac_fault_code() == 0U);
  }

  // 2. Enable max_speed=true and tick once -> advances strictly by +1 frame (sensor_frames == 2)!
  {
    muon::v1::ScenarioReplayControlRequest creq;
    creq.set_action("set_speedup");
    creq.set_speedup(10.0);
    creq.set_max_speed(true);
    const auto cres =
        rpc.call<muon::v1::ScenarioReplayControlRequest, muon::v1::ScenarioReplayStatus>(
            "scenario_replay", "Control", creq, ropts);
    MUON_TEST_ASSERT(cres.status.ok && cres.reply.max_speed());
    MUON_TEST_ASSERT(daq_speedup_calls.load() == 1);

    host.TickDomainsOnce(0.1);
    muon::v1::GetStatusRequest greq;
    const auto sres = rpc.call<muon::v1::GetStatusRequest, muon::v1::ScenarioReplayStatus>(
        "scenario_replay", "GetStatus", greq, ropts);
    MUON_TEST_ASSERT(sres.status.ok && sres.reply.sensor_frames() == 2U);

    const auto rres = rpc.call<muon::v1::GetStatusRequest, muon::v1::RegimeStatus>(
        "regime", "GetStatus", greq, ropts);
    MUON_TEST_ASSERT(rres.status.ok);
    MUON_TEST_ASSERT(rres.reply.state().regime_label() == "tbm_ring_build");
    MUON_TEST_ASSERT(rres.reply.state().ring_no() == 1367);
  }

  // 3. Publish external pipeline/metrics (kMuonIntrinsic) & seek to frame 2 ("掘进", ring 1368, HVAC fault=4).
  {
    muon::v1::PipelineMetricsSnapshot pms;
    pms.set_pipeline_name("t1_online");
    pms.set_run_id("run-replay-1");
    pms.set_total_events(500U);
    pms.set_total_raw_digis(6000U);
    pms.set_total_tracks(120U);
    pms.set_event_rate_hz(120.0);
    pms.set_track_rate_hz(24.0);
    pms.set_clean_track_rate_hz(20.0);
    MUON_TEST_ASSERT(mock_pipe_pub.publish_proto("state/pipeline/metrics", pms));
    std::this_thread::sleep_for(std::chrono::milliseconds(40));

    muon::v1::ScenarioReplayControlRequest creq;
    creq.set_action("seek");
    creq.set_seek_progress_ratio(0.68);  // ~20.4s -> frame index 2 (10:00:20)
    const auto cres =
        rpc.call<muon::v1::ScenarioReplayControlRequest, muon::v1::ScenarioReplayStatus>(
            "scenario_replay", "Control", creq, ropts);
    MUON_TEST_ASSERT(cres.status.ok);
    MUON_TEST_ASSERT(daq_seek_calls.load() == 1);

    muon::v1::GetStatusRequest greq;
    const auto eres = rpc.call<muon::v1::GetStatusRequest, muon::v1::EnvStatus>(
        "env/internal", "GetStatus", greq, ropts);
    MUON_TEST_ASSERT(eres.status.ok);
    MUON_TEST_ASSERT(eres.reply.has_hvac_running() && eres.reply.hvac_running() == false);
    MUON_TEST_ASSERT(eres.reply.has_hvac_fault_code() && eres.reply.hvac_fault_code() == 4U);

    const auto rres = rpc.call<muon::v1::GetStatusRequest, muon::v1::RegimeStatus>(
        "regime", "GetStatus", greq, ropts);
    MUON_TEST_ASSERT(rres.status.ok);
    MUON_TEST_ASSERT(rres.reply.state().regime_label() == "tbm_excavating");
    MUON_TEST_ASSERT(rres.reply.state().ring_no() == 1368);
  }

  // 4. Pause & sleep > default_max_age_s (0.12s): Coordinator MUST NOT raise frozen_value stale alarm!
  {
    muon::v1::ScenarioReplayControlRequest preq;
    preq.set_action("pause");
    const auto pres =
        rpc.call<muon::v1::ScenarioReplayControlRequest, muon::v1::ScenarioReplayStatus>(
            "scenario_replay", "Control", preq, ropts);
    MUON_TEST_ASSERT(pres.status.ok && pres.reply.paused() && pres.reply.state() == "paused");
    MUON_TEST_ASSERT(daq_pause_calls.load() == 1);

    const std::uint64_t frozen_frames = pres.reply.sensor_frames();
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    host.TickDomainsOnce(0.1);

    muon::v1::GetStatusRequest greq;
    const auto sres = rpc.call<muon::v1::GetStatusRequest, muon::v1::ScenarioReplayStatus>(
        "scenario_replay", "GetStatus", greq, ropts);
    MUON_TEST_ASSERT(sres.status.ok && sres.reply.sensor_frames() == frozen_frames);

    const auto cst = rpc.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
        "instrument", "GetStatus", greq, ropts);
    MUON_TEST_ASSERT(cst.status.ok);
    MUON_TEST_ASSERT(cst.reply.degraded_domains().empty());

    muon::v1::ScenarioReplayControlRequest rreq;
    rreq.set_action("resume");
    rreq.set_loop(true);
    const auto rres =
        rpc.call<muon::v1::ScenarioReplayControlRequest, muon::v1::ScenarioReplayStatus>(
            "scenario_replay", "Control", rreq, ropts);
    MUON_TEST_ASSERT(rres.status.ok && !rres.reply.paused() && rres.reply.loop());
    MUON_TEST_ASSERT(daq_resume_calls.load() == 1);
  }

  host.Stop();
  mock_pipe_pub.stop();
  mock_host.stop_all();
  mock_ctx.shutdown();
}

void TestStationHostRebasedClockMode(const fs::path& tmp_dir) {
  const fs::path csv_path = tmp_dir / "rebased_trace.csv";
  {
    std::ofstream ofs(csv_path);
    ofs << "time,out_tempture,humidity,box_tempture,box_humidity,shield_state,ring_number\n";
    ofs << "2026-06-14 10:00:00,25.0,50.0,24.0,45.0,停止,1367\n";
    ofs << "2026-06-14 10:01:00,25.5,51.0,24.2,45.5,掘进,1368\n";
  }

  muon::instrument::StationHostConfig hcfg{};
  hcfg.mode = muon::instrument::StationMode::kReplay;
  hcfg.replay_csv_path = csv_path.string();
  hcfg.replay_clock_mode = muon::hal::ReplayClockMode::kRebased;
  hcfg.replay_speedup = 1.0;
  hcfg.db_dir = (tmp_dir / "rebased_db").string();
  hcfg.domain_tick_ms = 5000U;
  hcfg.instance_id = "test-rebased-station";

  muon::instrument::StationHost host(hcfg);
  std::string err;
  MUON_TEST_ASSERT(host.Start(err));

  muon::backbone::ControlClient rpc(*host.backbone_context(), host.rpc_endpoint());
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(1500);

  muon::v1::GetStatusRequest greq;
  const auto sres = rpc.call<muon::v1::GetStatusRequest, muon::v1::ScenarioReplayStatus>(
      "scenario_replay", "GetStatus", greq, ropts);
  MUON_TEST_ASSERT(sres.status.ok);
  MUON_TEST_ASSERT(sres.reply.clock_policy() == "rebased");
  MUON_TEST_ASSERT(sres.reply.end_utc_ns() - sres.reply.start_utc_ns() == 60ULL * 1000000000ULL);
  // Seek via rebased virtual UTC timestamp halfway (30s -> still frame 0) vs end -> frame 1.
  muon::v1::ScenarioReplayControlRequest creq;
  creq.set_action("seek");
  creq.set_seek_utc_ns(sres.reply.end_utc_ns());
  const auto sres2 =
      rpc.call<muon::v1::ScenarioReplayControlRequest, muon::v1::ScenarioReplayStatus>(
          "scenario_replay", "Control", creq, ropts);
  MUON_TEST_ASSERT(sres2.status.ok);
  MUON_TEST_ASSERT(sres2.reply.virtual_utc_ns() == sres.reply.end_utc_ns());

  const auto rres = rpc.call<muon::v1::GetStatusRequest, muon::v1::RegimeStatus>(
      "regime", "GetStatus", greq, ropts);
  MUON_TEST_ASSERT(rres.status.ok);
  MUON_TEST_ASSERT(rres.reply.state().regime_label() == "tbm_excavating");
  MUON_TEST_ASSERT(rres.reply.state().ring_no() == 1368);

  host.Stop();
}

}  // namespace

int main() {
  ScopedDir tmp(fs::path("/tmp") /
                ("muon_scenario_replay_test_" + std::to_string(static_cast<long>(::getpid()))));
  TestTbmReplaySchemasAndRealFixtures(tmp.path);
  TestStationHostSynchronizedScenarioReplay(tmp.path);
  TestStationHostRebasedClockMode(tmp.path);
  std::cout << "scenario_replay_e2e_test ok\n";
  return 0;
}
