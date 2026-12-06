#include "muon/instrument/http_client.hh"
#include "muon/regime/regime_engine.hh"
#include "muon/regime/regime_server.hh"
#include "muon/regime/regime_store.hh"
#include "muon/regime/regime_types.hh"

#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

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

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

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

struct RawHttpReply {
  int status_code{0};
  std::string headers;
  std::string body;
};

int ConnectLoopback(std::uint16_t port) {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) return -1;
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
  if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    return -1;
  }
  return fd;
}

RawHttpReply HttpRequest(std::uint16_t port,
                         const std::string& method,
                         const std::string& path,
                         const std::string& body = "",
                         const std::string& auth_token = "") {
  const auto r = muon::instrument::HttpRequestSync(
      "http://127.0.0.1:" + std::to_string(port), method, path, body, {}, 2000, 4000, auth_token,
      "regime_engine_test");
  EXPECT_TRUE(r.error.empty());
  RawHttpReply out{};
  out.status_code = r.status_code;
  std::ostringstream hdrs;
  for (const auto& [k, v] : r.headers) {
    hdrs << k << ": " << v << "\r\n";
  }
  out.headers = hdrs.str();
  out.body = r.body;
  return out;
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

  RegimeServerConfig srv_cfg{};
  srv_cfg.bind_host = "127.0.0.1";
  srv_cfg.bind_port = static_cast<std::uint16_t>(18910 + (::getpid() % 300));
  srv_cfg.instance_id = cfg.instance_id;

  RegimeServerCallbacks cb{};
  cb.get_status = [&engine]() { return engine.SnapshotStatus(); };
  cb.ingest_observations = [&engine](const std::vector<SignalObservation>& batch) {
    return engine.IngestObservations(batch);
  };
  cb.get_backfill = [&engine](std::uint64_t since_id, std::size_t limit) {
    return engine.DrainOrQueryBackfill(since_id, limit);
  };
  cb.get_openmetrics = [&engine]() { return engine.RenderOpenMetrics(); };

  auto server = MakeLibhvRegimeServer(srv_cfg, std::move(cb));
  engine.AttachServer(server.get());
  EXPECT_TRUE(server->Start(err));
  const std::uint16_t port = server->bound_port();

  // Open SSE connection on /api/v1/regime/events to capture CloudEvents 1.0 stream!
  const int sse_fd = ConnectLoopback(port);
  EXPECT_TRUE(sse_fd >= 0);
  std::string sse_raw;
  {
    const std::string sse_req =
        "GET /api/v1/regime/events HTTP/1.1\r\n"
        "Host: 127.0.0.1:" +
        std::to_string(port) + "\r\nAccept: text/event-stream\r\n\r\n";
    EXPECT_TRUE(::send(sse_fd, sse_req.data(), sse_req.size(), MSG_NOSIGNAL) ==
                static_cast<ssize_t>(sse_req.size()));

    // Wait for initial SSE status event so subscriber registration is guaranteed complete.
    char init_buf[4096];
    const auto init_deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1500);
    while (std::chrono::steady_clock::now() < init_deadline) {
      pollfd pfd{sse_fd, POLLIN, 0};
      if (::poll(&pfd, 1, 100) <= 0) continue;
      const ssize_t n = ::recv(sse_fd, init_buf, sizeof(init_buf), 0);
      if (n <= 0) break;
      sse_raw.append(init_buf, static_cast<std::size_t>(n));
      if (sse_raw.find("muon.regime.status") != std::string::npos) break;
    }
    EXPECT_TRUE(sse_raw.find("muon.regime.status") != std::string::npos);
  }

  // Establish live ContextState at t_now: quiet / stationary ("拼装", ring 1390).
  const std::uint64_t t_now = RegimeEngine::NowUtcNs();
  {
    Json live_obs = {
        {"source_id", "tbm_live_plc"},
        {"origin_tier", "official_log"},
        {"event_time_utc_ns", t_now},
        {"ingested_at_utc_ns", t_now},
        {"payload",
         {
             {"SHIELD_STATE", "拼装"},
             {"ring_no", 1390},
             {"chainage_m", 2085.0},
         }},
    };
    const auto post_live =
        HttpRequest(port, "POST", "/api/v1/regime/observations", live_obs.dump());
    EXPECT_TRUE(post_live.status_code == 200);
    const Json rj = Json::parse(post_live.body);
    EXPECT_TRUE(rj.value("accepted", false));
    EXPECT_TRUE(rj.value("live_count", 0) == 1);
    EXPECT_TRUE(rj["state"]["noise_level"] == "quiet");
    EXPECT_TRUE(rj["state"]["motion_state"] == "stationary");
    EXPECT_TRUE(rj["state"]["regime_label"] == "tbm_ring_build");
    EXPECT_TRUE(rj["state"]["ring_no"] == 1390);
  }

  const ContextState before_backfill = engine.CurrentState();

  // Now POST a 24-hour delayed TBM daily log batch (ingested_at - event_time = 86400s) for ring 1368!
  const std::uint64_t kDayNs = 86400ULL * 1000000000ULL;
  const std::uint64_t t_hist_start = t_now - kDayNs;
  const std::uint64_t t_hist_mid = t_hist_start + 1800ULL * 1000000000ULL;
  const std::uint64_t t_hist_end = t_hist_start + 3600ULL * 1000000000ULL;
  {
    Json batch_body = {
        {"observations",
         Json::array({
             {
                 {"source_id", "shentie_daily_csv"},
                 {"origin_tier", "official_log"},
                 {"event_time_utc_ns", t_hist_start},
                 {"ingested_at_utc_ns", t_now},
                 {"payload",
                  {
                      {"SHIELD_STATE", "掘进"},
                      {"ring_no", 1368},
                      {"chainage_m", 2052.0},
                  }},
             },
             {
                 {"source_id", "shentie_daily_csv"},
                 {"origin_tier", "official_log"},
                 {"event_time_utc_ns", t_hist_mid},
                 {"ingested_at_utc_ns", t_now},
                 {"payload",
                  {
                      {"SHIELD_STATE", "拼装"},
                      {"ring_no", 1368},
                      {"chainage_m", 2052.0},
                      {"end_utc_ns", t_hist_end},
                  }},
             },
         })},
    };
    const auto post_bf =
        HttpRequest(port, "POST", "/api/v1/regime/observations", batch_body.dump());
    EXPECT_TRUE(post_bf.status_code == 200);
    const Json bf_reply = Json::parse(post_bf.body);
    EXPECT_TRUE(bf_reply.value("accepted", false));
    EXPECT_TRUE(bf_reply.value("live_count", 99) == 0);
    EXPECT_TRUE(bf_reply.value("backfill_count", 0) == 2);
    EXPECT_TRUE(bf_reply.value("reconciled_intervals", 0) >= 2);
  }

  // Prove live ContextState is 100% UNCHANGED by the 24h delayed batch!
  const ContextState after_backfill = engine.CurrentState();
  EXPECT_TRUE(after_backfill.observed_utc_ns == before_backfill.observed_utc_ns);
  EXPECT_TRUE(after_backfill.noise_level == NoiseLevel::kQuiet);
  EXPECT_TRUE(after_backfill.motion_state == MotionState::kStationary);
  EXPECT_TRUE(after_backfill.regime_label == "tbm_ring_build");
  EXPECT_TRUE(after_backfill.has_ring_no && after_backfill.ring_no == 1390);

  // Verify GET /api/v1/regime/status matches context.schema.json contract!
  {
    const auto st_http = HttpRequest(port, "GET", "/api/v1/regime/status");
    EXPECT_TRUE(st_http.status_code == 200);
    const Json sj = Json::parse(st_http.body);
    EXPECT_TRUE(sj["state"]["noise_level"] == "quiet");
    EXPECT_TRUE(sj["state"]["regime_label"] == "tbm_ring_build");
    EXPECT_TRUE(sj["state"]["ring_no"] == 1390);
    EXPECT_TRUE(sj["state"]["observed_at"]["utc_ns"].get<std::uint64_t>() == t_now);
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

  // Verify GET /api/v1/regime/backfill?since_id=0 exposes reconciled items and monotonic cursor!
  std::uint64_t cursor_next = 0;
  {
    const auto bf_http = HttpRequest(port, "GET", "/api/v1/regime/backfill?since_id=0");
    EXPECT_TRUE(bf_http.status_code == 200);
    const Json bfj = Json::parse(bf_http.body);
    cursor_next = bfj["next_id"].get<std::uint64_t>();
    EXPECT_TRUE(cursor_next >= 3U);
    EXPECT_TRUE(bfj["context_intervals"].size() == 2U);
    EXPECT_TRUE(bfj["tbm_ring_intervals"].size() == 1U);
    EXPECT_TRUE(bfj["tbm_ring_intervals"][0]["ring_no"] == 1368);
    EXPECT_TRUE(bfj["tbm_ring_intervals"][0]["revision"] == 2);

    // Subsequent poll at cursor_next returns empty incremental delta.
    const auto bf_http2 = HttpRequest(
        port, "GET", "/api/v1/regime/backfill?since_id=" + std::to_string(cursor_next));
    EXPECT_TRUE(bf_http2.status_code == 200);
    const Json bfj2 = Json::parse(bf_http2.body);
    EXPECT_TRUE(bfj2["items"].empty());
  }

  // Verify GET /metrics returns OpenMetrics 1.0 media type & counters!
  {
    const auto m_http = HttpRequest(port, "GET", "/metrics");
    EXPECT_TRUE(m_http.status_code == 200);
    EXPECT_TRUE(m_http.headers.find("application/openmetrics-text; version=1.0.0; charset=utf-8") !=
                std::string::npos);
    EXPECT_TRUE(m_http.body.find("muon_regime_backfill_observations_total 2") != std::string::npos);
    EXPECT_TRUE(m_http.body.find("# EOF\n") != std::string::npos);
  }

  // Verify SSE stream received CloudEvents 1.0 status + transition + backfill_reconciled!
  {
    char buf[4096];
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1500);
    while (std::chrono::steady_clock::now() < deadline) {
      pollfd pfd{sse_fd, POLLIN, 0};
      if (::poll(&pfd, 1, 100) <= 0) break;
      const ssize_t n = ::recv(sse_fd, buf, sizeof(buf), 0);
      if (n <= 0) break;
      sse_raw.append(buf, static_cast<std::size_t>(n));
      if (sse_raw.find("muon.regime.backfill_reconciled") != std::string::npos) break;
    }
    ::close(sse_fd);
    EXPECT_TRUE(sse_raw.find("\"specversion\":\"1.0\"") != std::string::npos);
    EXPECT_TRUE(sse_raw.find("muon.regime.status") != std::string::npos);
    EXPECT_TRUE(sse_raw.find("muon.regime.context_transition") != std::string::npos);
    EXPECT_TRUE(sse_raw.find("muon.regime.backfill_reconciled") != std::string::npos);
  }

  // Also test PruneObservationsOlderThan on RegimeStore.
  {
    std::uint64_t pruned = 0;
    EXPECT_TRUE(store.PruneObservationsOlderThan(t_now + 1ULL, pruned, err));
    EXPECT_TRUE(pruned == 3ULL);
  }

  server->Stop();
  store.Close();

  // Verify P1-8 auth guard on LibhvRegimeServer.
  {
    RegimeServerConfig bad_cfg = srv_cfg;
    bad_cfg.bind_host = "0.0.0.0";
    bad_cfg.auth_token.clear();
    auto bad_srv = MakeLibhvRegimeServer(bad_cfg, RegimeServerCallbacks{});
    std::string bind_err;
    EXPECT_TRUE(!bad_srv->Start(bind_err));

    RegimeServerConfig auth_cfg = srv_cfg;
    auth_cfg.bind_host = "127.0.0.1";
    auth_cfg.bind_port = 0U;
    auth_cfg.auth_token = "regime-tok-123";
    RegimeServerCallbacks acb{};
    acb.get_status = [&engine]() { return engine.SnapshotStatus(); };
    acb.ingest_observations = [&engine](const std::vector<SignalObservation>& b) {
      return engine.IngestObservations(b);
    };
    auto auth_srv = MakeLibhvRegimeServer(auth_cfg, std::move(acb));
    EXPECT_TRUE(auth_srv->Start(err));
    const std::string obs_json =
        R"({"source_id":"tbm_plc","origin_tier":"official_log","event_time_utc_ns":1700000000000000000,"payload":{"SHIELD_STATE":"停止"}})";
    EXPECT_TRUE(HttpRequest(auth_srv->bound_port(), "POST", "/api/v1/regime/observations", obs_json)
                    .status_code == 401);
    EXPECT_TRUE(HttpRequest(auth_srv->bound_port(), "POST", "/api/v1/regime/observations", obs_json,
                            "regime-tok-123")
                    .status_code == 200);
    auth_srv->Stop();
  }

  std::cout << "  [PASS] Test 3 & 4: 24h backfill isolation + LibhvRegimeServer HTTP/SSE/OpenMetrics/Auth E2E\n";
}

}  // namespace

int main() {
  TestPriorityFusionAndSafetyMax();
  TestVibrationStaLtaAndHysteresis();
  TestScaledDevice3RegimeThresholds();
  TestDelayed24hBackfillAndHttpServerE2E();
  std::cout << "regime_engine_test PASS\n";
  return 0;
}
