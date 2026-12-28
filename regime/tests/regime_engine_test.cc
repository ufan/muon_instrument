#include "muon/backbone/backbone.hh"
#include "muon/regime/regime_engine.hh"
#include "muon/regime/regime_server.hh"
#include "muon/regime/regime_store.hh"
#include "muon/regime/regime_types.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/regime.pb.h"

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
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

using namespace muon::regime;
using Json = nlohmann::json;

muon::backbone::ControlCallOptions DefaultRpcOpts() {
  muon::backbone::ControlCallOptions opts;
  opts.timeout = std::chrono::milliseconds(1500);
  return opts;
}

void TestPriorityFusionAndSafetyMax() {
  const std::string db_dir = "/tmp/muon_regime_test_fusion_" + std::to_string(::getpid());
  RegimeStore store;
  std::string err;
  EXPECT_TRUE(store.Open(db_dir, err));

  RegimeEngineConfig cfg{};
  cfg.campaign_id = "camp-shentie-01";
  cfg.vib_hysteresis_enter_samples = 1U;  // Direct single-step test for fusion logic
  cfg.vib_sta_window_samples = 1U;
  RegimeEngine engine(cfg, &store);

  const std::uint64_t t0 = 1700000000000000000ULL;

  // Step 1: Official log says TBM stopped ("停止") at ring 1365 -> quiet + stationary.
  SignalObservation off_stop{};
  off_stop.source_id = "tbm_plc";
  off_stop.origin_tier = OriginTier::kOfficialLog;
  off_stop.event_time_utc_ns = t0;
  off_stop.ingested_at_utc_ns = t0 + 100000000ULL;
  off_stop.payload_json =
      R"({"SHIELD_STATE":"停止","ring_no":1365,"chainage_m":2047.5})";
  auto r1 = engine.IngestObservation(off_stop);
  EXPECT_TRUE(r1.ok);
  EXPECT_TRUE(r1.state.origin_tier == OriginTier::kOfficialLog);
  EXPECT_TRUE(r1.state.noise_level == NoiseLevel::kQuiet);
  EXPECT_TRUE(r1.state.motion_state == MotionState::kStationary);
  EXPECT_TRUE(r1.state.regime_label == "tbm_stopped");
  EXPECT_TRUE(!r1.state.disagreement_active);
  EXPECT_TRUE(r1.state.has_ring_no && r1.state.ring_no == 1365);

  // Step 2: While official_log still says "停止" (quiet), vibration/external observes
  // elevated coherent boring/grouting vibration -> noise_level MUST take conservative safety max
  // (elevated_coherent) and flag disagreement_active = true!
  SignalObservation vib_hi{};
  vib_hi.source_id = "vibration/external";
  vib_hi.origin_tier = OriginTier::kExternalSensor;
  vib_hi.event_time_utc_ns = t0 + 1000000000ULL;
  vib_hi.ingested_at_utc_ns = t0 + 1100000000ULL;
  vib_hi.payload_json =
      R"({"zone":"external","vel_norm_mm_s":1.45,"dom_freq_hz":{"x":58.0,"y":62.0,"z":45.0},"shock_detected":false})";
  auto r2 = engine.IngestObservation(vib_hi);
  EXPECT_TRUE(r2.ok);
  EXPECT_TRUE(r2.state.origin_tier == OriginTier::kOfficialLog);
  EXPECT_TRUE(r2.state.motion_state == MotionState::kStationary);
  EXPECT_TRUE(r2.state.regime_label == "tbm_stopped");
  EXPECT_TRUE(r2.state.noise_level == NoiseLevel::kElevatedCoherent);
  EXPECT_TRUE(r2.state.disagreement_active);

  // Verify DQM intrinsic also elevates noise_level if sensors are absent/quiet.
  SignalObservation vib_quiet = vib_hi;
  vib_quiet.event_time_utc_ns = t0 + 2000000000ULL;
  vib_quiet.ingested_at_utc_ns = t0 + 2100000000ULL;
  vib_quiet.payload_json =
      R"({"zone":"external","vel_norm_mm_s":0.10,"dom_freq_hz":{"x":8.0,"y":9.0,"z":7.0},"shock_detected":false})";
  EXPECT_TRUE(engine.IngestObservation(vib_quiet).ok);

  SignalObservation dqm_burst{};
  dqm_burst.source_id = "muon_dqm";
  dqm_burst.origin_tier = OriginTier::kMuonIntrinsic;
  dqm_burst.event_time_utc_ns = t0 + 3000000000ULL;
  dqm_burst.ingested_at_utc_ns = t0 + 3100000000ULL;
  dqm_burst.payload_json = R"({"muon_intrinsic_noise_level":"elevated_coherent","coherent_burst_count":9})";
  auto r3 = engine.IngestObservation(dqm_burst);
  EXPECT_TRUE(r3.ok);
  EXPECT_TRUE(r3.state.noise_level == NoiseLevel::kElevatedCoherent);
  EXPECT_TRUE(r3.state.disagreement_active);

  store.Close();
  std::cout << "  [PASS] Test 1: priority fusion + conservative noise_level safety max\n";
}

void TestVibrationStaLtaAndHysteresis() {
  RegimeEngineConfig cfg{};
  cfg.campaign_id = "camp-vib-stalta";
  cfg.vib_quiet_vel_max_mm_s = 0.3;
  cfg.vib_excavating_vel_min_mm_s = 0.8;
  cfg.vib_excavating_freq_min_hz = 40.0;
  cfg.vib_extreme_vel_min_mm_s = 5.0;
  cfg.vib_sta_window_samples = 3U;
  cfg.vib_lta_window_samples = 12U;
  cfg.vib_sta_lta_enter_ratio = 2.0;
  cfg.vib_sta_lta_exit_ratio = 1.3;
  cfg.vib_hysteresis_enter_samples = 3U;
  cfg.vib_hysteresis_exit_samples = 3U;
  cfg.vib_extreme_enter_samples = 2U;

  RegimeEngine engine(cfg, nullptr);
  std::uint64_t ts = 1700001000000000000ULL;

  auto feed_vib = [&](double vel_mm_s, double freq_hz, bool shock = false) -> ContextState {
    ts += 1000000000ULL;
    Json p = {
        {"zone", "external"},
        {"vel_norm_mm_s", vel_mm_s},
        {"dom_freq_hz", {{"x", freq_hz}, {"y", freq_hz * 0.8}, {"z", freq_hz * 0.9}}},
        {"shock_detected", shock},
    };
    SignalObservation obs{};
    obs.source_id = "vibration/external";
    obs.origin_tier = OriginTier::kExternalSensor;
    obs.event_time_utc_ns = ts;
    obs.ingested_at_utc_ns = ts + 5000000ULL;
    obs.payload_json = p.dump();
    auto res = engine.IngestObservation(obs);
    EXPECT_TRUE(res.ok);
    return res.state;
  };

  // Seed quiet ambient background (< 0.3 mm/s).
  for (int i = 0; i < 6; ++i) {
    const auto st = feed_vib(0.14, 12.0);
    EXPECT_TRUE(st.noise_level == NoiseLevel::kQuiet);
    EXPECT_TRUE(st.regime_label == "vib_quiet");
  }

  // Inject isolated single-sample spike (1.6 mm/s @ 65 Hz) -> MUST NOT chatter!
  {
    const auto st_spike = feed_vib(1.60, 65.0);
    EXPECT_TRUE(st_spike.noise_level == NoiseLevel::kQuiet);
    const auto st_after = feed_vib(0.15, 11.0);
    EXPECT_TRUE(st_after.noise_level == NoiseLevel::kQuiet);
  }

  // Inject sustained TBM excavation (3 consecutive samples >= 0.8 mm/s @ >= 40 Hz, STA/LTA >= 2.0).
  EXPECT_TRUE(feed_vib(1.25, 55.0).noise_level == NoiseLevel::kQuiet);  // 1/3
  EXPECT_TRUE(feed_vib(1.30, 58.0).noise_level == NoiseLevel::kQuiet);  // 2/3
  {
    const auto st_exc = feed_vib(1.35, 60.0);  // 3/3 -> enters elevated_coherent!
    EXPECT_TRUE(st_exc.noise_level == NoiseLevel::kElevatedCoherent);
    EXPECT_TRUE(st_exc.regime_label == "vib_excavating");
  }

  // Single quiet dip during excavation -> MUST NOT drop out prematurely!
  EXPECT_TRUE(feed_vib(0.12, 10.0).noise_level == NoiseLevel::kElevatedCoherent);
  EXPECT_TRUE(feed_vib(1.28, 56.0).noise_level == NoiseLevel::kElevatedCoherent);

  // Return to quiet: requires 3 consecutive quiet samples + STA drained <= 0.3 mm/s.
  EXPECT_TRUE(feed_vib(0.12, 10.0).noise_level == NoiseLevel::kElevatedCoherent);  // 1/3
  EXPECT_TRUE(feed_vib(0.12, 10.0).noise_level == NoiseLevel::kElevatedCoherent);  // 2/3
  {
    const auto st_q = feed_vib(0.12, 10.0);  // 3/3 -> exits cleanly to quiet!
    EXPECT_TRUE(st_q.noise_level == NoiseLevel::kQuiet);
    EXPECT_TRUE(st_q.regime_label == "vib_quiet");
  }

  std::cout << "  [PASS] Test 2: STA/LTA + hysteresis classification without single-spike chatter\n";
}

// Covers P1-5: default RegimeEngine thresholds calibrated against scaled shentie-device-3 data
// (quiet ~0.15 mm/s, sustained excavation 3.5..7.9 mm/s @ 44 Hz -> elevated_coherent,
// shock 25..68 mm/s -> extreme).
void TestScaledDevice3RegimeThresholds() {
  RegimeEngineConfig cfg{};  // default config: vib_extreme_vel_min_mm_s = 12.0 mm/s
  cfg.campaign_id = "camp-shentie-device3-scaled";
  RegimeEngine engine(cfg, nullptr);
  std::uint64_t ts = 1781409600000000000ULL;

  auto feed = [&](double vel_mm_s, double freq_hz, bool shock = false) -> ContextState {
    ts += 1000000000ULL;
    Json p = {
        {"zone", "external"},
        {"vel_norm_mm_s", vel_mm_s},
        {"dom_freq_hz", {{"x", freq_hz}, {"y", freq_hz}, {"z", freq_hz}}},
        {"shock_detected", shock},
    };
    SignalObservation obs{};
    obs.source_id = "vibration/external";
    obs.origin_tier = OriginTier::kExternalSensor;
    obs.event_time_utc_ns = ts;
    obs.ingested_at_utc_ns = ts + 5000000ULL;
    obs.payload_json = p.dump();
    auto res = engine.IngestObservation(obs);
    EXPECT_TRUE(res.ok);
    return res.state;
  };

  for (int i = 0; i < 6; ++i) {
    EXPECT_TRUE(feed(0.15, 12.0).noise_level == NoiseLevel::kQuiet);
  }
  // Normal TBM excavation (p50=3.54, p95=7.92 mm/s @ 44 Hz) MUST classify as elevated_coherent,
  // NOT extreme!
  ContextState exc_state{};
  const double exc_vels[] = {3.54, 5.78, 7.09, 7.92, 6.20, 7.40};
  for (double v : exc_vels) {
    exc_state = feed(v, 43.9);
  }
  EXPECT_TRUE(exc_state.noise_level == NoiseLevel::kElevatedCoherent);
  EXPECT_TRUE(exc_state.regime_label == "vib_excavating");

  // Severe impact/blasting shock (25..68 mm/s) MUST escalate to extreme.
  ContextState shock_state{};
  shock_state = feed(28.5, 55.0);
  shock_state = feed(68.09, 60.0, true);
  EXPECT_TRUE(shock_state.noise_level == NoiseLevel::kExtreme);

  std::cout << "  [PASS] Test 2b: scaled shentie-device-3 quiet/excavating/extreme thresholds\n";
}

void TestDelayed24hBackfillAndHttpServerE2E() {
  const std::string db_dir = "/tmp/muon_regime_test_e2e_" + std::to_string(::getpid());
  RegimeStore store;
  std::string err;
  EXPECT_TRUE(store.Open(db_dir, err));

  RegimeEngineConfig cfg{};
  cfg.campaign_id = "camp-shentie-backfill";
  cfg.instance_id = "muon-regime-test";
  cfg.max_live_lag_ns = 30ULL * 1000000000ULL;
  RegimeEngine engine(cfg, &store);

  const std::string& dir = db_dir;
  const std::string rpc_ep = "ipc://" + dir + "/regime_rpc.ipc";
  const std::string state_ep = "ipc://" + dir + "/regime_state.ipc";
  RegimeServerConfig srv_cfg{};
  srv_cfg.rpc_endpoint = rpc_ep;
  srv_cfg.state_endpoint = state_ep;
  srv_cfg.instance_id = cfg.instance_id;

  RegimeServerCallbacks cb{};
  cb.get_status = [&engine]() { return engine.SnapshotStatus(); };
  cb.ingest_observations = [&engine](const std::vector<SignalObservation>& batch) {
    return engine.IngestObservations(batch);
  };
  cb.ingest_observations_with_mode =
      [&engine](const std::vector<SignalObservation>& batch,
                bool replay_mode,
                std::uint64_t ref_utc_ns) {
        return engine.IngestObservations(batch, replay_mode, ref_utc_ns);
      };
  cb.get_backfill = [&engine](std::uint64_t since_id, std::size_t limit) {
    return engine.DrainOrQueryBackfill(since_id, limit);
  };
  cb.query_backfill =
      [&engine](std::uint64_t start_utc_ns, std::uint64_t end_utc_ns, std::size_t limit) {
        return engine.QueryBackfillWindow(start_utc_ns, end_utc_ns, limit);
      };
  cb.get_openmetrics = [&engine]() { return engine.RenderOpenMetrics(); };

  auto server = MakeBackboneRegimeServer(srv_cfg, std::move(cb));
  engine.AttachServer(server.get());
  EXPECT_TRUE(server->Start(err));

  muon::backbone::BackboneContext cli_ctx(1);
  muon::backbone::ControlClient rpc(cli_ctx, rpc_ep);

  // Subscribe on StateBus XPUB to capture LVC replay + live RegimeStatus / telemetry events!
  std::atomic<int> regime_status_msgs{0};
  std::atomic<int> regime_event_msgs{0};
  std::atomic<bool> saw_backfill_event{false};
  std::atomic<bool> saw_transition_event{false};
  muon::backbone::StateSubscriber sub(cli_ctx, state_ep);
  sub.subscribe("regime/status");
  sub.subscribe("station/context");
  sub.subscribe("telemetry/regime_events");
  sub.set_handler([&](std::string_view topic, std::string_view payload) {
    if (topic == "regime/status") {
      muon::v1::RegimeStatus rs;
      if (muon::backbone::StateSubscriber::parse_proto(payload, rs) &&
          rs.identity().domain() == "regime") {
        regime_status_msgs.fetch_add(1, std::memory_order_relaxed);
      }
    } else if (topic == "telemetry/regime_events") {
      regime_event_msgs.fetch_add(1, std::memory_order_relaxed);
      if (payload.find("muon.regime.backfill_reconciled") != std::string::npos) {
        saw_backfill_event.store(true, std::memory_order_relaxed);
      }
      if (payload.find("muon.regime.context_transition") != std::string::npos) {
        saw_transition_event.store(true, std::memory_order_relaxed);
      }
    }
  });
  sub.start();
  {
    const auto d = std::chrono::steady_clock::now() + std::chrono::milliseconds(1500);
    while (regime_status_msgs.load() == 0 && std::chrono::steady_clock::now() < d) {
      std::this_thread::sleep_for(std::chrono::milliseconds(15));
    }
    EXPECT_TRUE(regime_status_msgs.load() >= 1);
  }

  // Establish live ContextState at t_now: quiet / stationary ("拼装", ring 1390).
  const std::uint64_t t_now = RegimeEngine::NowUtcNs();
  {
    muon::v1::IngestObservationsRequest req;
    auto* obs = req.add_observations();
    obs->set_source(muon::v1::SIGNAL_SOURCE_OFFICIAL_LOG);
    obs->set_event_time_utc_ns(t_now);
    obs->set_ingested_at_utc_ns(t_now);
    auto* tbm = obs->mutable_tbm();
    tbm->set_shield_state("拼装");
    tbm->set_ring_no(1390);
    tbm->set_chainage_m(2085.0);
    const auto post_live =
        rpc.call<muon::v1::IngestObservationsRequest, muon::v1::IngestObservationsResponse>(
            "regime", "IngestObservations", req, DefaultRpcOpts());
    if (!post_live.status.ok || !post_live.reply.accepted()) {
      std::cerr << "post_live failed: ok=" << post_live.status.ok
                << " st=" << post_live.status.status
                << " code=" << post_live.status.error_code
                << " detail=" << post_live.status.detail
                << " accepted=" << post_live.reply.accepted()
                << " msg=" << post_live.reply.message() << "\n";
    }
    EXPECT_TRUE(post_live.status.ok && post_live.reply.accepted());
    EXPECT_TRUE(post_live.reply.live_count() == 1U);
    EXPECT_TRUE(post_live.reply.current_state().noise_level() == muon::v1::NOISE_LEVEL_QUIET);
    EXPECT_TRUE(post_live.reply.current_state().motion_state() ==
                muon::v1::MOTION_STATE_STATIONARY);
    EXPECT_TRUE(post_live.reply.current_state().regime_label() == "tbm_ring_build");
    EXPECT_TRUE(post_live.reply.current_state().ring_no() == 1390);
  }

  const ContextState before_backfill = engine.CurrentState();

  // Now ingest a 24-hour delayed TBM daily log batch (ingested_at - event_time = 86400s) for ring 1368!
  const std::uint64_t kDayNs = 86400ULL * 1000000000ULL;
  const std::uint64_t t_hist_start = t_now - kDayNs;
  const std::uint64_t t_hist_mid = t_hist_start + 1800ULL * 1000000000ULL;
  const std::uint64_t t_hist_end = t_hist_start + 3600ULL * 1000000000ULL;
  {
    muon::v1::IngestObservationsRequest req;
    {
      auto* o1 = req.add_observations();
      o1->set_source(muon::v1::SIGNAL_SOURCE_OFFICIAL_LOG);
      o1->set_event_time_utc_ns(t_hist_start);
      o1->set_ingested_at_utc_ns(t_now);
      o1->mutable_tbm()->set_shield_state("掘进");
      o1->mutable_tbm()->set_ring_no(1368);
      o1->mutable_tbm()->set_chainage_m(2052.0);
    }
    {
      auto* o2 = req.add_observations();
      o2->set_source(muon::v1::SIGNAL_SOURCE_OFFICIAL_LOG);
      o2->set_event_time_utc_ns(t_hist_mid);
      o2->set_ingested_at_utc_ns(t_now);
      o2->mutable_tbm()->set_shield_state("拼装");
      o2->mutable_tbm()->set_ring_no(1368);
      o2->mutable_tbm()->set_chainage_m(2052.0);
      o2->mutable_tbm()->set_raw_json(
          Json{{"end_utc_ns", t_hist_end}}.dump());
    }
    const auto post_bf =
        rpc.call<muon::v1::IngestObservationsRequest, muon::v1::IngestObservationsResponse>(
            "regime", "IngestObservations", req, DefaultRpcOpts());
    EXPECT_TRUE(post_bf.status.ok && post_bf.reply.accepted());
    EXPECT_TRUE(post_bf.reply.live_count() == 0U);
    EXPECT_TRUE(post_bf.reply.backfill_count() == 2U);
  }

  // Prove live ContextState is 100% UNCHANGED by the 24h delayed batch!
  const ContextState after_backfill = engine.CurrentState();
  EXPECT_TRUE(after_backfill.observed_utc_ns == before_backfill.observed_utc_ns);
  EXPECT_TRUE(after_backfill.noise_level == NoiseLevel::kQuiet);
  EXPECT_TRUE(after_backfill.motion_state == MotionState::kStationary);
  EXPECT_TRUE(after_backfill.regime_label == "tbm_ring_build");
  EXPECT_TRUE(after_backfill.has_ring_no && after_backfill.ring_no == 1390);

  // Verify regime/GetStatus RPC returns proto matching context contract!
  {
    muon::v1::GetStatusRequest qreq;
    qreq.set_request_id("regime-status");
    const auto st_res = rpc.call<muon::v1::GetStatusRequest, muon::v1::RegimeStatus>(
        "regime", "GetStatus", qreq, DefaultRpcOpts());
    EXPECT_TRUE(st_res.status.ok);
    EXPECT_TRUE(st_res.reply.state().noise_level() == muon::v1::NOISE_LEVEL_QUIET);
    EXPECT_TRUE(st_res.reply.state().regime_label() == "tbm_ring_build");
    EXPECT_TRUE(st_res.reply.state().ring_no() == 1390);
    EXPECT_TRUE(st_res.reply.state().observed_at().utc_ns() == t_now);
  }

  // Verify revision = 2 ContextInterval and TbmRingInterval (ring_no=1368, chainage_m=2052.0)
  // are persisted in regime.db!
  {
    std::vector<ContextInterval> rev2_ctx;
    EXPECT_TRUE(store.QueryContextIntervals(2U, 0ULL, rev2_ctx, err));
    EXPECT_TRUE(rev2_ctx.size() == 2U);
    EXPECT_TRUE(rev2_ctx[0].revision == 2U);
    EXPECT_TRUE(rev2_ctx[0].regime_label == "tbm_excavating");
    EXPECT_TRUE(rev2_ctx[0].noise_level == NoiseLevel::kElevatedCoherent);
    EXPECT_TRUE(rev2_ctx[0].motion_state == MotionState::kMoving);
    EXPECT_TRUE(rev2_ctx[0].start_utc_ns == t_hist_start);
    EXPECT_TRUE(rev2_ctx[0].end_utc_ns == t_hist_mid);

    EXPECT_TRUE(rev2_ctx[1].revision == 2U);
    EXPECT_TRUE(rev2_ctx[1].regime_label == "tbm_ring_build");
    EXPECT_TRUE(rev2_ctx[1].end_utc_ns == t_hist_end);

    std::vector<TbmRingInterval> rev2_rings;
    EXPECT_TRUE(store.QueryTbmRingIntervals(2U, 0ULL, rev2_rings, err));
    EXPECT_TRUE(rev2_rings.size() == 1U);
    EXPECT_TRUE(rev2_rings[0].revision == 2U);
    EXPECT_TRUE(rev2_rings[0].ring_no == 1368);
    EXPECT_TRUE(rev2_rings[0].has_chainage_m);
    EXPECT_TRUE(std::abs(rev2_rings[0].chainage_m - 2052.0) < 1e-6);
    EXPECT_TRUE(rev2_rings[0].start_utc_ns == t_hist_start);
    EXPECT_TRUE(rev2_rings[0].end_utc_ns == t_hist_end);
  }

  // Verify regime/GetBackfill (GetBackfillRequest -> GetBackfillResponse) & ManageLease!
  {
    muon::v1::GetBackfillRequest breq;
    breq.set_start_utc_ns(0ULL);
    breq.set_end_utc_ns(t_hist_end + 1000ULL);
    breq.set_limit(500U);
    const auto bf_res = rpc.call<muon::v1::GetBackfillRequest, muon::v1::GetBackfillResponse>(
        "regime", "GetBackfill", breq, DefaultRpcOpts());
    EXPECT_TRUE(bf_res.status.ok);
    EXPECT_TRUE(bf_res.reply.intervals_size() == 2);
    EXPECT_TRUE(bf_res.reply.ring_intervals_size() == 1);
    EXPECT_TRUE(bf_res.reply.ring_intervals(0).ring_no() == 1368);

    muon::v1::GetBackfillRequest breq2;
    breq2.set_start_utc_ns(t_hist_end + 1ULL);
    breq2.set_limit(500U);
    const auto bf_res2 = rpc.call<muon::v1::GetBackfillRequest, muon::v1::GetBackfillResponse>(
        "regime", "GetBackfill", breq2, DefaultRpcOpts());
    EXPECT_TRUE(bf_res2.status.ok);
    EXPECT_TRUE(bf_res2.reply.intervals_size() == 0);

    muon::v1::ManageLeaseRequest lreq;
    lreq.set_action(muon::v1::LEASE_ACTION_ACQUIRE);
    lreq.set_holder("test-op");
    lreq.set_ttl_seconds(30U);
    const auto lres = rpc.call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
        "regime", "ManageLease", lreq, DefaultRpcOpts());
    EXPECT_TRUE(lres.status.ok && lres.reply.ok() && !lres.reply.lease().token().empty());
  }

  // Verify OpenMetrics counters & StateBus event emission!
  {
    const std::string om = engine.RenderOpenMetrics();
    EXPECT_TRUE(om.find("muon_regime_backfill_observations_total 2") != std::string::npos);
    EXPECT_TRUE(om.find("# EOF\n") != std::string::npos);

    const auto ed = std::chrono::steady_clock::now() + std::chrono::milliseconds(1500);
    while (!(saw_transition_event.load() && saw_backfill_event.load()) &&
           std::chrono::steady_clock::now() < ed) {
      std::this_thread::sleep_for(std::chrono::milliseconds(15));
    }
    EXPECT_TRUE(saw_transition_event.load());
    EXPECT_TRUE(saw_backfill_event.load());
  }

  // Also test PruneObservationsOlderThan on RegimeStore.
  {
    std::uint64_t pruned = 0;
    EXPECT_TRUE(store.PruneObservationsOlderThan(t_now + 1ULL, pruned, err));
    EXPECT_TRUE(pruned == 3ULL);
  }

  sub.stop();
  rpc.stop();
  cli_ctx.shutdown();
  server->Stop();
  store.Close();

  // Also verify shared inproc:// BackboneContext(0) mode for consolidated stationd hosting!
  {
    muon::backbone::BackboneContext inproc_ctx(0);
    muon::backbone::ControlNodeHost host(inproc_ctx);
    auto& ep = host.add_endpoint("regime", "inproc://test/regime/rpc");
    muon::backbone::StatePublisher pub(inproc_ctx, "inproc://test/regime/state");

    RegimeServerConfig icfg{};
    icfg.shared_context = &inproc_ctx;
    icfg.shared_rpc_endpoint = &ep;
    icfg.shared_state_pub = &pub;
    icfg.rpc_endpoint = "inproc://test/regime/rpc";
    icfg.state_endpoint = "inproc://test/regime/state";
    RegimeServerCallbacks icb{};
    icb.get_status = [&engine]() { return engine.SnapshotStatus(); };
    auto isrv = MakeBackboneRegimeServer(icfg, std::move(icb));
    EXPECT_TRUE(isrv->Start(err));
    pub.start();
    host.start_all();

    muon::backbone::ControlClient irpc(inproc_ctx, "inproc://test/regime/rpc");
    muon::v1::GetStatusRequest qreq;
    qreq.set_request_id("inproc-regime-get");
    const auto ires = irpc.call<muon::v1::GetStatusRequest, muon::v1::RegimeStatus>(
        "regime", "GetStatus", qreq, DefaultRpcOpts());
    EXPECT_TRUE(ires.status.ok && ires.reply.identity().domain() == "regime");

    irpc.stop();
    isrv->Stop();
    host.stop_all();
    pub.stop();
    inproc_ctx.shutdown();
  }

  std::cout << "  [PASS] Test 3 & 4: 24h backfill isolation + BackboneRegimeServer RPC/StateBus E2E\n";
}

void TestAutomaticObservationRetentionPruning() {
  const std::string dir =
      "/tmp/muon_regime_prune_" + std::to_string(static_cast<long>(::getpid()));
  std::error_code ec;
  std::filesystem::remove_all(dir, ec);
  RegimeStore store;
  std::string err;
  EXPECT_TRUE(store.Open(dir, err));

  RegimeEngineConfig cfg{};
  cfg.campaign_id = "prune-test";
  cfg.observation_retention_ns = 3600ULL * 1000000000ULL;
  cfg.observation_prune_interval_rows = 2U;
  RegimeEngine engine(cfg, &store);

  const std::uint64_t t_old = 1'700'000'000'000'000'000ULL;
  const std::uint64_t t_new = t_old + 7200ULL * 1000000000ULL;
  SignalObservation old_obs{};
  old_obs.source_id = "vib-int";
  old_obs.origin_tier = OriginTier::kExternalSensor;
  old_obs.event_time_utc_ns = t_old;
  old_obs.ingested_at_utc_ns = t_old;
  old_obs.payload_json = R"({"vel_norm_mm_s":0.1,"max_dom_freq_hz":10.0,"shock_detected":false})";
  EXPECT_TRUE(engine.IngestObservation(old_obs).ok);

  SignalObservation new_obs = old_obs;
  new_obs.event_time_utc_ns = t_new;
  new_obs.ingested_at_utc_ns = t_new;
  EXPECT_TRUE(engine.IngestObservation(new_obs).ok);

  // Calling PruneObservationsOlderThan with t_new returns 0 because automatic retention already
  // pruned t_old on the 2nd observation.
  std::uint64_t pruned = 99U;
  EXPECT_TRUE(store.PruneObservationsOlderThan(t_new - 10ULL, pruned, err));
  EXPECT_TRUE(pruned == 0ULL);

  store.Close();
  std::filesystem::remove_all(dir, ec);
  std::cout << "  [PASS] Test 5: automatic RegimeStore retention pruning + WAL truncate\n";
}

}  // namespace

int main() {
  TestPriorityFusionAndSafetyMax();
  TestVibrationStaLtaAndHysteresis();
  TestScaledDevice3RegimeThresholds();
  TestDelayed24hBackfillAndHttpServerE2E();
  TestAutomaticObservationRetentionPruning();
  std::cout << "regime_engine_test PASS\n";
  return 0;
}
