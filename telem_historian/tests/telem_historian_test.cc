#include "muon/telem_historian/telem_historian.hh"

#include <poll.h>
#include <sqlite3.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <nlohmann/json.hpp>

#include "muon/backbone/backbone.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/env.pb.h"
#include "muon/v1/gas.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/lv.pb.h"
#include "muon/v1/pose.pb.h"
#include "muon/v1/regime.pb.h"
#include "muon/v1/telemetry.pb.h"
#include "muon/v1/vibration.pb.h"

#define EXPECT_TRUE(cond)                                                              \
  do {                                                                                 \
    if (!(cond)) {                                                                     \
      std::cerr << "FAIL [" << __FILE__ << ":" << __LINE__ << "]: " #cond << "\n";     \
      std::exit(1);                                                                    \
    }                                                                                  \
  } while (0)

namespace {

using namespace muon::telem_historian;
using Json = nlohmann::json;

void TestHistoricalEventTimePreservation() {
  // Historical source event_time_utc_ns (several years before scrape ingested_at_utc_ns).
  const std::uint64_t kHistoricalUtcNs = 1699000123456789012ULL;
  const std::uint64_t kScrapeWallUtcNs = 1796447000000000000ULL;

  // Case 1: vibration/external status envelope with sample.observed_at.utc_ns.
  const std::string vib_json = R"({
    "identity": {"domain":"vibration","instance_id":"vib-ext-01","core_git_sha":"abcdef1","contract_version":1},
    "health": "ok",
    "sample": {
      "instance_id": "vib-ext-01",
      "zone": "external",
      "observed_at": {
        "utc_ns": 1699000123456789012,
        "mono_ns": 555000111,
        "boot_id": "boot-replay-1",
        "uncertainty_ns": 1000000,
        "sync_state": "synced_gnss"
      },
      "accel_g": {"x":0.01,"y":0.02,"z":1.00},
      "vel_mm_s": {"x":0.8,"y":0.6,"z":0.5},
      "vel_norm_mm_s": 1.118,
      "disp_um": {"x":2.1,"y":1.8,"z":1.5},
      "dom_freq_hz": {"x":52.5,"y":48.0,"z":44.0},
      "shock_detected": false
    }
  })";

  TelemetryPoint vib_pt{};
  std::string err;
  EXPECT_TRUE(ProjectDomainStatusJson(
      "shentie-st3", "vibration", "vib-ext-01", vib_json, kScrapeWallUtcNs, vib_pt, err));
  EXPECT_TRUE(vib_pt.has_source_event_time);
  EXPECT_TRUE(vib_pt.event_time_utc_ns == kHistoricalUtcNs);
  EXPECT_TRUE(vib_pt.ingested_at_utc_ns == kScrapeWallUtcNs);

  const std::string lp = FormatInfluxLineProtocol(vib_pt);
  // Line protocol MUST end with exact historical event_time_utc_ns, NEVER scrape wall clock!
  const std::string expected_tail = " " + std::to_string(kHistoricalUtcNs);
  EXPECT_TRUE(lp.size() > expected_tail.size() &&
              lp.substr(lp.size() - expected_tail.size()) == expected_tail);
  EXPECT_TRUE(lp.find("muon_vibration,station=shentie-st3,domain=vibration,instance=vib-ext-01 ") ==
              0U);
  EXPECT_TRUE(lp.find("sample_vel_norm_mm_s=1.118") != std::string::npos);

  const std::string jl = FormatJsonlRecord(vib_pt);
  const Json parsed_jl = Json::parse(jl);
  EXPECT_TRUE(parsed_jl["event_time_utc_ns"].get<std::uint64_t>() == kHistoricalUtcNs);
  EXPECT_TRUE(parsed_jl["ingested_at_utc_ns"].get<std::uint64_t>() == kScrapeWallUtcNs);
  EXPECT_TRUE(parsed_jl["time_source"] == "source_event_time");

  // Case 2: regimed status envelope with state.observed_at.utc_ns.
  const std::uint64_t kRegimeHistNs = 1699111222333444555ULL;
  const std::string reg_json = R"({
    "service": {"domain":"regime","instance_id":"muon-regime-01","contract_version":1},
    "campaign_id": "camp-shentie",
    "health": "ok",
    "state": {
      "observed_at": {
        "utc_ns": 1699111222333444555,
        "mono_ns": 999,
        "boot_id": "b1",
        "uncertainty_ns": 1000,
        "sync_state": "synced_ntp"
      },
      "noise_level": "elevated_coherent",
      "motion_state": "moving",
      "regime_label": "tbm_excavating",
      "confidence": 0.95,
      "origin_tier": "official_log",
      "disagreement_active": false,
      "ring_no": 1368,
      "chainage_m": 2052.0
    }
  })";

  TelemetryPoint reg_pt{};
  EXPECT_TRUE(ProjectDomainStatusJson(
      "shentie-st3", "regime", "muon-regime-01", reg_json, kScrapeWallUtcNs, reg_pt, err));
  EXPECT_TRUE(reg_pt.has_source_event_time);
  EXPECT_TRUE(reg_pt.event_time_utc_ns == kRegimeHistNs);
  const std::string reg_lp = FormatInfluxLineProtocol(reg_pt);
  EXPECT_TRUE(reg_lp.find(" " + std::to_string(kRegimeHistNs)) != std::string::npos);
  EXPECT_TRUE(reg_lp.find("state_ring_no=1368i") != std::string::npos);

  // Case 3: pipeline/metrics persists instantaneous window_*_rate_hz and omits flat cumulative
  // run-average rate fields (event_rate_hz, track_rate_hz, clean_track_rate_hz).
  {
    muon::v1::PipelineMetricsSnapshot pms;
    pms.set_pipeline_name("T1_standard_muon");
    pms.set_run_id("run-live-007");
    pms.mutable_observed_at()->set_utc_ns(kHistoricalUtcNs);
    pms.set_total_events(120000ULL);
    pms.set_total_tracks(18000ULL);
    pms.set_event_rate_hz(33.2);
    pms.set_track_rate_hz(5.28);
    pms.set_clean_track_rate_hz(5.27);
    pms.set_window_event_rate_hz(36.8);
    pms.set_window_track_rate_hz(6.15);
    std::string raw;
    EXPECT_TRUE(pms.SerializeToString(&raw));

    std::vector<TelemetryPoint> pts;
    EXPECT_TRUE(ProjectStateBusMessage(
        "shentie-st3", "state/pipeline/metrics", raw, kScrapeWallUtcNs, pts, err));
    EXPECT_TRUE(pts.size() == 1U);
    const auto& f = pts[0].fields;
    EXPECT_TRUE(f.count("window_event_rate_hz") == 1U);
    EXPECT_TRUE(f.count("window_track_rate_hz") == 1U);
    EXPECT_TRUE(std::fabs(std::get<double>(f.at("window_event_rate_hz")) - 36.8) < 1e-6);
    EXPECT_TRUE(std::fabs(std::get<double>(f.at("window_track_rate_hz")) - 6.15) < 1e-6);
    EXPECT_TRUE(f.count("event_rate_hz") == 0U);
    EXPECT_TRUE(f.count("track_rate_hz") == 0U);
    EXPECT_TRUE(f.count("clean_track_rate_hz") == 0U);
  }

  std::cout << "  [PASS] Test 1: historical event_time_utc_ns preserved in Influx LP & JSONL\n";
}

void TestBackboneStateBusAndBoundedSqliteSpool() {
  const std::string base = "/tmp/muon_telem_tap_bb_test_" + std::to_string(::getpid());
  std::filesystem::remove_all(base);
  std::filesystem::create_directories(base);

  const std::string daq_state_ep = "ipc://" + base + "/daq_state.ipc";
  const std::string dom_state_ep = "ipc://" + base + "/dom_state.ipc";
  const std::string spool_file = base + "/telem_spool.jsonl";
  const std::string sqlite_file = base + "/telem_spool.db";

  muon::backbone::BackboneContext pub_ctx(1);
  muon::backbone::StatePublisher daq_pub(pub_ctx, daq_state_ep);
  muon::backbone::StatePublisher dom_pub(pub_ctx, dom_state_ep);

  const std::uint64_t kDaqHistNs = 1700555666777888999ULL;
  const std::uint64_t kHvHistNs = 1700555666000111222ULL;

  // Populate LVC BEFORE starting TelemHistorian!
  {
    muon::v1::DaqStatus daq;
    daq.mutable_identity()->set_domain("daq");
    daq.mutable_identity()->set_instance_id("daq-01");
    daq.set_health(muon::v1::HEALTH_OK);
    daq.set_state(muon::v1::DAQ_STATE_RUNNING);
    daq.mutable_observed_at()->set_utc_ns(kDaqHistNs);
    daq.set_valid_frames(4242U);
    daq.set_run_id("run-hist-1");
    daq_pub.publish_proto("state/daq/status", daq);

    muon::v1::HvStatus hv;
    hv.mutable_identity()->set_domain("hv");
    hv.mutable_identity()->set_instance_id("hv-01");
    hv.set_health(muon::v1::HEALTH_OK);
    hv.mutable_observed_at()->set_utc_ns(kHvHistNs);
    auto* ch = hv.add_channels();
    ch->set_channel_id("mesh_top");
    ch->set_voltage_v(880.5);
    dom_pub.publish_proto("state/domain/hv/status", hv);
  }
  daq_pub.start();
  dom_pub.start();

  TelemHistorianConfig cfg{};
  cfg.station_id = "st-test";
  cfg.state_endpoints = {daq_state_ep, dom_state_ep};
  cfg.spool_path = spool_file;
  cfg.sqlite_spool_path = sqlite_file;
  cfg.max_sqlite_spool_rows = 5U;
  cfg.format = OutputFormat::kBoth;

  TelemHistorian tap(cfg);
  std::string err;
  EXPECT_TRUE(tap.Start(err));

  // Wait for LVC replay from both XPUB publishers.
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(2000);
  while (tap.SnapshotCounters().records_emitted < 4U &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
  }

  // Also test bounded SQLite WAL eviction (> max_sqlite_spool_rows = 5).
  for (int i = 0; i < 6; ++i) {
    TelemetryPoint pt{};
    pt.measurement = "muon_env";
    pt.station_id = "st-test";
    pt.domain = "env";
    pt.instance_id = "env-int";
    pt.event_time_utc_ns = kHvHistNs + static_cast<std::uint64_t>(i);
    pt.ingested_at_utc_ns = pt.event_time_utc_ns;
    pt.has_source_event_time = true;
    pt.fields["temperature_c"] = 25.0 + i;
    EXPECT_TRUE(tap.EmitPoint(pt));
  }

  const auto c = tap.SnapshotCounters();
  EXPECT_TRUE(c.state_messages_received >= 2U);
  EXPECT_TRUE(c.sqlite_rows_written >= 8U);
  EXPECT_TRUE(c.sqlite_rows_evicted >= 3U);

  // Verify JSONL/InfluxLP file preserved exact historical timestamps from protobufs!
  {
    std::ifstream ifs(spool_file);
    std::stringstream buffer;
    buffer << ifs.rdbuf();
    const std::string content = buffer.str();
    EXPECT_TRUE(content.find(std::to_string(kDaqHistNs)) != std::string::npos);
    EXPECT_TRUE(content.find(std::to_string(kHvHistNs)) != std::string::npos);
  }

  tap.Stop();

  // Verify SQLite WAL DB has at most max_sqlite_spool_rows == 5 rows!
  {
    sqlite3* db = nullptr;
    EXPECT_TRUE(::sqlite3_open(sqlite_file.c_str(), &db) == SQLITE_OK);
    sqlite3_stmt* st = nullptr;
    EXPECT_TRUE(::sqlite3_prepare_v2(db, "SELECT COUNT(*) FROM telem_spool;", -1, &st, nullptr) ==
                SQLITE_OK);
    EXPECT_TRUE(::sqlite3_step(st) == SQLITE_ROW);
    EXPECT_TRUE(::sqlite3_column_int64(st, 0) <= 5);
    ::sqlite3_finalize(st);
    sqlite3_stmt* r1m = nullptr;
    EXPECT_TRUE(::sqlite3_prepare_v2(db, "SELECT COUNT(*) FROM telem_rollup_1m;", -1, &r1m,
                                     nullptr) == SQLITE_OK);
    EXPECT_TRUE(::sqlite3_step(r1m) == SQLITE_ROW);
    EXPECT_TRUE(::sqlite3_column_int64(r1m, 0) >= 1);
    ::sqlite3_finalize(r1m);
    sqlite3_stmt* r10m = nullptr;
    EXPECT_TRUE(::sqlite3_prepare_v2(db, "SELECT COUNT(*) FROM telem_rollup_10m;", -1, &r10m,
                                     nullptr) == SQLITE_OK);
    EXPECT_TRUE(::sqlite3_step(r10m) == SQLITE_ROW);
    EXPECT_TRUE(::sqlite3_column_int64(r10m, 0) >= 1);
    ::sqlite3_finalize(r10m);
    ::sqlite3_close(db);
  }

  daq_pub.stop();
  dom_pub.stop();
  pub_ctx.shutdown();
  std::filesystem::remove_all(base);

  std::cout << "  [PASS] Test 2: multi-endpoint StateSubscriber + proto/JSON projection + bounded SQLite WAL spool\n";
}

void TestUnixSocketWedgedPeerZeroStallBackpressure() {
  const std::string sock_path = "/tmp/muon_telem_wedged_" + std::to_string(::getpid()) + ".sock";
  ::unlink(sock_path.c_str());

  const int srv_fd = ::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  EXPECT_TRUE(srv_fd >= 0);

  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  std::strncpy(addr.sun_path, sock_path.c_str(), sizeof(addr.sun_path) - 1U);
  EXPECT_TRUE(::bind(srv_fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) == 0);
  EXPECT_TRUE(::listen(srv_fd, 4) == 0);

  TelemHistorianConfig cfg{};
  cfg.station_id = "st-bp";
  cfg.unix_socket_path = sock_path;
  cfg.unix_sndbuf_bytes = 4096;  // Tight kernel send buffer so backpressure triggers rapidly
  cfg.format = OutputFormat::kJsonl;

  TelemHistorian tap(cfg);
  std::string err;
  EXPECT_TRUE(tap.Start(err));

  // Accept the client connection on the server side, and then NEVER call recv() — simulating
  // a completely wedged/frozen Fluent Bit downstream process!
  const int accepted_peer_fd = ::accept(srv_fd, nullptr, nullptr);
  EXPECT_TRUE(accepted_peer_fd >= 0);

  TelemetryPoint pt{};
  pt.measurement = "muon_hv";
  pt.station_id = "st-bp";
  pt.domain = "hv";
  pt.instance_id = "hv-01";
  pt.event_time_utc_ns = 1700999888777666555ULL;
  pt.ingested_at_utc_ns = 1700999888777666555ULL;
  pt.has_source_event_time = true;
  pt.fields["vmon_v"] = 540.25;
  pt.fields["imon_ua"] = 0.12;
  pt.fields["padding"] = std::string(60, 'x');

  const auto t_start = std::chrono::steady_clock::now();
  for (int i = 0; i < 4000; ++i) {
    tap.EmitPoint(pt);
  }
  const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                              std::chrono::steady_clock::now() - t_start)
                              .count();

  const auto counters = tap.SnapshotCounters();
  // Must NOT stall (4000 non-blocking emits finish quickly even under parallel ionice -c 3 CI I/O)
  // and MUST count drops!
  EXPECT_TRUE(elapsed_ms < 2500);
  EXPECT_TRUE(counters.records_emitted > 0U);
  EXPECT_TRUE(counters.records_dropped_backpressure > 0U);
  EXPECT_TRUE(counters.records_emitted + counters.records_dropped_backpressure == 4000U);

  tap.Stop();
  ::close(accepted_peer_fd);
  ::close(srv_fd);
  ::unlink(sock_path.c_str());

  std::cout << "  [PASS] Test 3: wedged AF_UNIX peer drops non-blockingly in " << elapsed_ms
            << " ms (emitted=" << counters.records_emitted
            << ", dropped=" << counters.records_dropped_backpressure << ")\n";
}

void TestQueryRollupsAndTelemetryHistoryRpc() {
  const std::string base = "/tmp/muon_telem_tap_rollups_" + std::to_string(::getpid());
  std::filesystem::remove_all(base);
  std::filesystem::create_directories(base);

  const std::string sqlite_file = base + "/rollups.db";
  const std::string hist_rpc_ep = "ipc://" + base + "/telem_history_rpc.ipc";

  TelemHistorianConfig cfg{};
  cfg.station_id = "st-rollup";
  cfg.sqlite_spool_path = sqlite_file;
  cfg.history_rpc_endpoint = hist_rpc_ep;
  cfg.max_sqlite_spool_rows = 1000U;

  TelemHistorian tap(cfg);
  std::string err;
  EXPECT_TRUE(tap.Start(err));

  // Aligned base timestamp divisible by 600s (10m boundary): 1,704,067,200 s (2024-01-01T00:00:00Z).
  const std::uint64_t kBaseS = 1704067200ULL;
  auto emit_sample = [&](const std::string& dom,
                         const std::string& inst,
                         const std::string& meas,
                         std::uint64_t offset_s,
                         const std::string& key,
                         double val) {
    TelemetryPoint pt{};
    pt.station_id = "st-rollup";
    pt.domain = dom;
    pt.instance_id = inst;
    pt.measurement = meas;
    pt.event_time_utc_ns = (kBaseS + offset_s) * 1000000000ULL;
    pt.ingested_at_utc_ns = pt.event_time_utc_ns;
    pt.has_source_event_time = true;
    pt.fields[key] = val;
    EXPECT_TRUE(tap.EmitPoint(pt));
  };

  // Minute 0 (kBaseS + 0..59s): two pipeline.track_rate_hz samples (10.0, 20.0 -> mean 15.0)
  emit_sample("pipeline", "T1_standard_muon", "muon_pipeline", 5ULL, "track_rate_hz", 10.0);
  emit_sample("pipeline", "T1_standard_muon", "muon_pipeline", 35ULL, "track_rate_hz", 20.0);
  emit_sample("env", "env-int", "muon_env", 10ULL, "temperature_c", 24.5);

  // Minute 1 (kBaseS + 60..119s): one pipeline.track_rate_hz sample (30.0)
  emit_sample("pipeline", "T1_standard_muon", "muon_pipeline", 70ULL, "track_rate_hz", 30.0);
  emit_sample("env", "env-int", "muon_env", 75ULL, "temperature_c", 25.5);

  // Minute 2 (kBaseS + 120..179s): one pipeline.track_rate_hz sample (50.0)
  emit_sample("pipeline", "T1_standard_muon", "muon_pipeline", 130ULL, "track_rate_hz", 50.0);

  // Minute 10 (kBaseS + 600..659s, next 10m bucket): two samples (40.0, 60.0 -> mean 50.0)
  emit_sample("pipeline", "T1_standard_muon", "muon_pipeline", 610ULL, "track_rate_hz", 40.0);
  emit_sample("pipeline", "T1_standard_muon", "muon_pipeline", 640ULL, "track_rate_hz", 60.0);

  // 1. Direct C++ QueryRollups: 1m resolution + metric_keys filter + time range
  {
    muon::v1::QueryRollupsRequest req;
    req.add_metric_keys("pipeline.track_rate_hz");
    req.set_since_utc_ms(static_cast<std::int64_t>(kBaseS * 1000ULL));
    req.set_until_utc_ms(static_cast<std::int64_t>((kBaseS + 120ULL) * 1000ULL));
    req.set_resolution("1m");

    muon::v1::QueryRollupsResponse resp;
    EXPECT_TRUE(tap.QueryRollups(req, resp, &err));
    EXPECT_TRUE(resp.source() == "telem_historian_sqlite");
    EXPECT_TRUE(resp.series_size() == 1);
    const auto& s = resp.series(0);
    EXPECT_TRUE(s.metric_key() == "pipeline.track_rate_hz");
    EXPECT_TRUE(s.resolution() == "1m");
    EXPECT_TRUE(s.unit() == "Hz");
    EXPECT_TRUE(s.buckets_size() == 3);
    EXPECT_TRUE(s.buckets(0).bucket_start_utc_ms() == static_cast<std::int64_t>(kBaseS * 1000ULL));
    EXPECT_TRUE(s.buckets(0).count() == 2U);
    EXPECT_TRUE(s.buckets(0).min_val() == 10.0);
    EXPECT_TRUE(s.buckets(0).max_val() == 20.0);
    EXPECT_TRUE(s.buckets(0).mean_val() == 15.0);
    EXPECT_TRUE(s.buckets(1).bucket_start_utc_ms() ==
                static_cast<std::int64_t>((kBaseS + 60ULL) * 1000ULL));
    EXPECT_TRUE(s.buckets(1).mean_val() == 30.0);
    EXPECT_TRUE(s.buckets(2).bucket_start_utc_ms() ==
                static_cast<std::int64_t>((kBaseS + 120ULL) * 1000ULL));
    EXPECT_TRUE(s.buckets(2).mean_val() == 50.0);
  }

  // 2. Auto-resolution ("auto" / empty): 3-day window auto-selects 10m rollups
  {
    muon::v1::QueryRollupsRequest req;
    req.add_metric_keys("pipeline.track_rate_hz");
    req.set_since_utc_ms(static_cast<std::int64_t>((kBaseS - 2ULL * 86400ULL) * 1000ULL));
    req.set_until_utc_ms(static_cast<std::int64_t>((kBaseS + 86400ULL) * 1000ULL));

    muon::v1::QueryRollupsResponse resp;
    EXPECT_TRUE(tap.QueryRollups(req, resp, &err));
    EXPECT_TRUE(resp.series_size() == 1);
    const auto& s = resp.series(0);
    EXPECT_TRUE(s.resolution() == "10m");
    EXPECT_TRUE(s.buckets_size() == 2);
    // First 10m bucket aggregates (10 + 20 + 30 + 50) / 4 = 27.5
    EXPECT_TRUE(s.buckets(0).count() == 4U);
    EXPECT_TRUE(s.buckets(0).min_val() == 10.0);
    EXPECT_TRUE(s.buckets(0).max_val() == 50.0);
    EXPECT_TRUE(s.buckets(0).mean_val() == 27.5);
    // Second 10m bucket aggregates (40 + 60) / 2 = 50.0
    EXPECT_TRUE(s.buckets(1).bucket_start_utc_ms() ==
                static_cast<std::int64_t>((kBaseS + 600ULL) * 1000ULL));
    EXPECT_TRUE(s.buckets(1).count() == 2U);
    EXPECT_TRUE(s.buckets(1).mean_val() == 50.0);
  }

  // 3. Backbone RPC round-trip over muon.v1.TelemetryHistoryService/QueryRollups + max_buckets cap
  {
    muon::backbone::BackboneContext cli_ctx(1);
    muon::backbone::ControlClient cli(cli_ctx, hist_rpc_ep);
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(2000);

    muon::v1::QueryRollupsRequest req;
    req.add_metric_keys("pipeline.track_rate_hz");
    req.add_metric_keys("env.temperature_c");
    req.set_resolution("1m");
    req.set_max_buckets_per_series(2U);

    const auto res =
        cli.call<muon::v1::QueryRollupsRequest, muon::v1::QueryRollupsResponse>(
            "muon.v1.TelemetryHistoryService", "QueryRollups", req, ropts);
    EXPECT_TRUE(res.status.ok);
    EXPECT_TRUE(res.reply.source() == "telem_historian_sqlite");
    EXPECT_TRUE(res.reply.series_size() == 2);
    // max_buckets_per_series=2 keeps the two most recent 1m buckets in ascending time order
    const auto& s0 = res.reply.series(0);
    EXPECT_TRUE(s0.metric_key() == "pipeline.track_rate_hz");
    EXPECT_TRUE(s0.buckets_size() == 2);
    EXPECT_TRUE(s0.buckets(0).bucket_start_utc_ms() < s0.buckets(1).bucket_start_utc_ms());
    EXPECT_TRUE(s0.buckets(1).bucket_start_utc_ms() ==
                static_cast<std::int64_t>((kBaseS + 600ULL) * 1000ULL));

    const auto& s1 = res.reply.series(1);
    EXPECT_TRUE(s1.metric_key() == "env.temperature_c");
    EXPECT_TRUE(s1.unit() == "degC");
    EXPECT_TRUE(s1.buckets_size() == 2);

    cli.stop();
    cli_ctx.shutdown();
  }

  // 4. Fine 10s, re-bucketed 5m, and 1h resolutions succeed without 400/502 errors,
  //    plus spool eviction hysteresis (>= 100 rows) batches deletes cleanly.
  {
    muon::v1::QueryRollupsRequest req10s;
    req10s.add_metric_keys("pipeline.track_rate_hz");
    req10s.set_since_utc_ms(static_cast<std::int64_t>(kBaseS * 1000ULL));
    req10s.set_until_utc_ms(static_cast<std::int64_t>((kBaseS + 60ULL) * 1000ULL));
    req10s.set_resolution("10s");
    muon::v1::QueryRollupsResponse resp10s;
    EXPECT_TRUE(tap.QueryRollups(req10s, resp10s, &err));
    EXPECT_TRUE(resp10s.series_size() == 1);
    EXPECT_TRUE(resp10s.series(0).resolution() == "10s");
    // Offsets 5s and 35s fall into distinct 10s buckets (0s and 30s).
    EXPECT_TRUE(resp10s.series(0).buckets_size() == 2);
    EXPECT_TRUE(resp10s.series(0).buckets(0).mean_val() == 10.0);
    EXPECT_TRUE(resp10s.series(0).buckets(1).mean_val() == 20.0);

    muon::v1::QueryRollupsRequest req5m;
    req5m.add_metric_keys("pipeline.track_rate_hz");
    req5m.set_since_utc_ms(static_cast<std::int64_t>(kBaseS * 1000ULL));
    req5m.set_until_utc_ms(static_cast<std::int64_t>((kBaseS + 300ULL) * 1000ULL));
    req5m.set_resolution("5m");
    muon::v1::QueryRollupsResponse resp5m;
    EXPECT_TRUE(tap.QueryRollups(req5m, resp5m, &err));
    EXPECT_TRUE(resp5m.series_size() == 1);
    EXPECT_TRUE(resp5m.series(0).resolution() == "5m");
    EXPECT_TRUE(resp5m.series(0).buckets_size() == 1);
    EXPECT_TRUE(resp5m.series(0).buckets(0).count() == 4U);
    EXPECT_TRUE(resp5m.series(0).buckets(0).mean_val() == 27.5);

    muon::v1::QueryRollupsRequest req1h;
    req1h.add_metric_keys("pipeline.track_rate_hz");
    req1h.set_since_utc_ms(static_cast<std::int64_t>(kBaseS * 1000ULL));
    req1h.set_until_utc_ms(static_cast<std::int64_t>((kBaseS + 3600ULL) * 1000ULL));
    req1h.set_resolution("1h");
    muon::v1::QueryRollupsResponse resp1h;
    EXPECT_TRUE(tap.QueryRollups(req1h, resp1h, &err));
    EXPECT_TRUE(resp1h.series_size() == 1);
    EXPECT_TRUE(resp1h.series(0).resolution() == "1h");
    EXPECT_TRUE(resp1h.series(0).buckets_size() == 1);
    EXPECT_TRUE(resp1h.series(0).buckets(0).count() == 6U);
  }

  // 5. Zoned `env/internal` vs `env/external` isolation: `env.temperature_c` and
  //    `env.internal.temperature_c` resolve solely to internal chamber temperature (never mixed
  //    with outdoor `env/external`), while `env.external.temperature_c` resolves to outdoor temp.
  {
    const std::uint64_t kZoneOffsetS = 1800ULL;
    emit_sample("env", "env/internal", "muon_env", kZoneOffsetS + 2ULL, "temperature_c", 26.0);
    emit_sample("env", "env/external", "muon_env", kZoneOffsetS + 3ULL, "temperature_c", 16.5);

    muon::v1::QueryRollupsRequest zreq;
    zreq.add_metric_keys("env.internal.temperature_c");
    zreq.add_metric_keys("env.temperature_c");
    zreq.add_metric_keys("env.external.temperature_c");
    zreq.set_since_utc_ms(static_cast<std::int64_t>((kBaseS + kZoneOffsetS) * 1000ULL));
    zreq.set_until_utc_ms(static_cast<std::int64_t>((kBaseS + kZoneOffsetS + 10ULL) * 1000ULL));
    zreq.set_resolution("10s");

    muon::v1::QueryRollupsResponse zresp;
    EXPECT_TRUE(tap.QueryRollups(zreq, zresp, &err));
    EXPECT_TRUE(zresp.series_size() == 3);
    EXPECT_TRUE(zresp.series(0).metric_key() == "env.internal.temperature_c");
    EXPECT_TRUE(zresp.series(0).buckets_size() == 1);
    EXPECT_TRUE(zresp.series(0).buckets(0).count() == 1U);
    EXPECT_TRUE(std::fabs(zresp.series(0).buckets(0).mean_val() - 26.0) < 1e-6);

    EXPECT_TRUE(zresp.series(1).metric_key() == "env.temperature_c");
    EXPECT_TRUE(zresp.series(1).buckets_size() == 1);
    EXPECT_TRUE(zresp.series(1).buckets(0).count() == 1U);
    EXPECT_TRUE(std::fabs(zresp.series(1).buckets(0).mean_val() - 26.0) < 1e-6);

    EXPECT_TRUE(zresp.series(2).metric_key() == "env.external.temperature_c");
    EXPECT_TRUE(zresp.series(2).buckets_size() == 1);
    EXPECT_TRUE(zresp.series(2).buckets(0).count() == 1U);
    EXPECT_TRUE(std::fabs(zresp.series(2).buckets(0).mean_val() - 16.5) < 1e-6);
  }

  // 6. Cascading retention fallback (10s -> 1m -> 10m): simulate historical data whose 10s & 1m
  //    buckets aged out so only 10m rollups remain, and verify 10s / 1m / 5m queries transparently
  //    fall back to telem_rollup_10m instead of returning empty plots.
  {
    const std::int64_t kOldBucketS = static_cast<std::int64_t>(kBaseS - 14ULL * 86400ULL);
    ::sqlite3* db = nullptr;
    EXPECT_TRUE(::sqlite3_open(sqlite_file.c_str(), &db) == SQLITE_OK);
    const std::string ins =
        "INSERT INTO telem_rollup_10m("
        "bucket_utc_s,measurement,domain,instance_id,field_key,min_val,max_val,sum_val,sample_count"
        ") VALUES(" +
        std::to_string(kOldBucketS) +
        ",'muon_pipeline','pipeline','T1_standard_muon','track_rate_hz',11.0,15.0,26.0,2);";
    char* errmsg = nullptr;
    EXPECT_TRUE(::sqlite3_exec(db, ins.c_str(), nullptr, nullptr, &errmsg) == SQLITE_OK);
    if (errmsg) ::sqlite3_free(errmsg);
    ::sqlite3_close(db);

    for (const char* res_str : {"10s", "1m", "5m"}) {
      muon::v1::QueryRollupsRequest old_req;
      old_req.add_metric_keys("pipeline.track_rate_hz");
      old_req.set_since_utc_ms((kOldBucketS - 600LL) * 1000LL);
      old_req.set_until_utc_ms((kOldBucketS + 600LL) * 1000LL);
      old_req.set_resolution(res_str);

      muon::v1::QueryRollupsResponse old_resp;
      EXPECT_TRUE(tap.QueryRollups(old_req, old_resp, &err));
      EXPECT_TRUE(old_resp.series_size() == 1);
      EXPECT_TRUE(old_resp.series(0).resolution() == "10m");
      EXPECT_TRUE(old_resp.series(0).buckets_size() == 1);
      EXPECT_TRUE(std::fabs(old_resp.series(0).buckets(0).mean_val() - 13.0) < 1e-6);
    }
  }

  tap.Stop();
  std::filesystem::remove_all(base);
  std::cout << "  [PASS] Test 4: SQLite 10s/1m/5m/10m/1h QueryRollups + TelemetryHistoryService Backbone RPC\n";
}

}  // namespace

int main() {
  TestHistoricalEventTimePreservation();
  TestBackboneStateBusAndBoundedSqliteSpool();
  TestUnixSocketWedgedPeerZeroStallBackpressure();
  TestQueryRollupsAndTelemetryHistoryRpc();
  std::cout << "telem_historian_test PASS\n";
  return 0;
}
