#include "muon/telem_tap/telem_tap.hh"

#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>
#include <zmq.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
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

using namespace muon::telem_tap;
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

  std::cout << "  [PASS] Test 1: historical event_time_utc_ns preserved in Influx LP & JSONL\n";
}

void TestNonBlockingZmqSubAndHttpPolling() {
  // Start a tiny local POSIX HTTP mock status server for dqm.
  const int listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
  EXPECT_TRUE(listen_fd >= 0);
  int reuse = 1;
  ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = 0;
  ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
  EXPECT_TRUE(::bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
  EXPECT_TRUE(::listen(listen_fd, 8) == 0);
  socklen_t alen = sizeof(addr);
  EXPECT_TRUE(::getsockname(listen_fd, reinterpret_cast<sockaddr*>(&addr), &alen) == 0);
  const std::uint16_t http_port = ntohs(addr.sin_port);

  const std::uint64_t kDqmSourceNs = 1700555666777888999ULL;
  std::atomic<bool> stop_http{false};
  std::thread http_srv([&]() {
    while (!stop_http.load()) {
      pollfd pfd{listen_fd, POLLIN, 0};
      if (::poll(&pfd, 1, 50) <= 0) continue;
      const int cfd = ::accept(listen_fd, nullptr, nullptr);
      if (cfd < 0) continue;
      char req_buf[1024];
      (void)::recv(cfd, req_buf, sizeof(req_buf), 0);
      const std::string body =
          R"({"health":"ok","observed_at":{"utc_ns":1700555666777888999,"mono_ns":100,"boot_id":"b","uncertainty_ns":1,"sync_state":"synced_ntp"},"event":{"trigger_rate_1s_hz":64.5,"coherent_burst_count":0}})";
      std::ostringstream resp;
      resp << "HTTP/1.1 200 OK\r\n"
           << "Content-Type: application/json\r\n"
           << "Content-Length: " << body.size() << "\r\n"
           << "Connection: close\r\n\r\n"
           << body;
      const std::string wire = resp.str();
      (void)::send(cfd, wire.data(), wire.size(), MSG_NOSIGNAL);
      ::close(cfd);
    }
  });

  // Start a local ZMQ_PUB socket over IPC.
  const std::string base = "/tmp/muon_telem_tap_test_" + std::to_string(::getpid());
  ::mkdir(base.c_str(), 0755);
  const std::string zmq_ep = "ipc://" + base + "/pub.ipc";
  const std::string spool_file = base + "/telem_spool.jsonl";

  void* zctx = ::zmq_ctx_new();
  void* zpub = ::zmq_socket(zctx, ZMQ_PUB);
  const int linger = 0;
  ::zmq_setsockopt(zpub, ZMQ_LINGER, &linger, sizeof(linger));
  EXPECT_TRUE(::zmq_bind(zpub, zmq_ep.c_str()) == 0);

  TelemTapConfig cfg{};
  cfg.station_id = "st-test";
  cfg.zmq_sub_endpoint = zmq_ep;
  cfg.dqm_url = "http://127.0.0.1:" + std::to_string(http_port);
  cfg.spool_path = spool_file;
  cfg.format = OutputFormat::kBoth;

  TelemTap tap(cfg);
  std::string err;
  EXPECT_TRUE(tap.Start(err));

  // Allow ZMQ_SUB subscription handshake to settle briefly, then publish frames.
  std::this_thread::sleep_for(std::chrono::milliseconds(80));
  const std::string zmsg =
      R"({"event_time_utc_ns":1700111000222333444,"hit_count":42,"plane_mask":15})";
  for (int i = 0; i < 5; ++i) {
    ::zmq_send(zpub, zmsg.data(), zmsg.size(), ZMQ_DONTWAIT);
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(30));

  tap.PollOnce();
  const auto c = tap.SnapshotCounters();
  EXPECT_TRUE(c.http_polls_ok >= 1U);
  EXPECT_TRUE(c.zmq_frames_received >= 1U);
  EXPECT_TRUE(c.records_emitted >= 2U);

  // Verify spool file contains exact source timestamps from both ZMQ frame and DQM HTTP status!
  {
    std::ifstream ifs(spool_file);
    std::stringstream buffer;
    buffer << ifs.rdbuf();
    const std::string content = buffer.str();
    EXPECT_TRUE(content.find(std::to_string(kDqmSourceNs)) != std::string::npos);
    EXPECT_TRUE(content.find("1700111000222333444") != std::string::npos);
  }

  tap.Stop();
  ::zmq_close(zpub);
  ::zmq_ctx_term(zctx);
  stop_http.store(true);
  http_srv.join();
  ::close(listen_fd);

  std::cout << "  [PASS] Test 2: non-blocking ZMQ_SUB + HTTP polling + spool projection\n";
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

  TelemTapConfig cfg{};
  cfg.station_id = "st-bp";
  cfg.unix_socket_path = sock_path;
  cfg.unix_sndbuf_bytes = 4096;  // Tight kernel send buffer so backpressure triggers rapidly
  cfg.format = OutputFormat::kJsonl;

  TelemTap tap(cfg);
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
  // Must NOT stall (4000 non-blocking emits finish in a few ms) and MUST count drops!
  EXPECT_TRUE(elapsed_ms < 500);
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

}  // namespace

int main() {
  TestHistoricalEventTimePreservation();
  TestNonBlockingZmqSubAndHttpPolling();
  TestUnixSocketWedgedPeerZeroStallBackpressure();
  std::cout << "telem_tap_test PASS\n";
  return 0;
}
