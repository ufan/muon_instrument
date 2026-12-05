#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include <asio/io_context.hpp>
#include <asio/signal_set.hpp>
#include <asio/steady_timer.hpp>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

#include "muon/regime/regime_engine.hh"
#include "muon/regime/regime_server.hh"
#include "muon/regime/regime_store.hh"

namespace {

using Json = nlohmann::json;

struct ParsedUrl {
  std::string host;
  std::uint16_t port{80};
  std::string path;
};

bool ParseHttpUrl(const std::string& url,
                  const std::string& default_path,
                  ParsedUrl& out,
                  std::string& err) {
  const std::string prefix = "http://";
  if (url.rfind(prefix, 0) != 0) {
    err = "unsupported URL scheme (expected http://): " + url;
    return false;
  }
  const std::string rest = url.substr(prefix.size());
  const std::size_t slash = rest.find('/');
  const std::string hostport = (slash == std::string::npos) ? rest : rest.substr(0, slash);
  out.path = (slash == std::string::npos || rest.substr(slash) == "/") ? default_path
                                                                       : rest.substr(slash);

  const std::size_t colon = hostport.rfind(':');
  if (colon != std::string::npos) {
    out.host = hostport.substr(0, colon);
    try {
      const int p = std::stoi(hostport.substr(colon + 1U));
      if (p <= 0 || p > 65535) {
        err = "port out of range in URL: " + url;
        return false;
      }
      out.port = static_cast<std::uint16_t>(p);
    } catch (...) {
      err = "invalid port in URL: " + url;
      return false;
    }
  } else {
    out.host = hostport;
    out.port = 80;
  }
  if (out.host.empty()) {
    err = "empty host in URL: " + url;
    return false;
  }
  return true;
}

bool HttpGetJsonBody(const std::string& url,
                     const std::string& default_path,
                     int timeout_ms,
                     std::string& body_out) {
  ParsedUrl u{};
  std::string err;
  if (!ParseHttpUrl(url, default_path, u, err)) return false;

  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  addrinfo* res = nullptr;
  const std::string port_str = std::to_string(u.port);
  if (::getaddrinfo(u.host.c_str(), port_str.c_str(), &hints, &res) != 0 || res == nullptr) {
    return false;
  }

  int fd = -1;
  for (addrinfo* rp = res; rp != nullptr; rp = rp->ai_next) {
    fd = ::socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
    if (fd < 0) continue;
    const int flags = ::fcntl(fd, F_GETFL, 0);
    ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    const int rc = ::connect(fd, rp->ai_addr, rp->ai_addrlen);
    if (rc == 0) {
      ::fcntl(fd, F_SETFL, flags);
      break;
    }
    if (errno == EINPROGRESS) {
      pollfd pfd{};
      pfd.fd = fd;
      pfd.events = POLLOUT;
      int so_err = 0;
      socklen_t slen = sizeof(so_err);
      if (::poll(&pfd, 1, timeout_ms) > 0 &&
          ::getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &slen) == 0 && so_err == 0) {
        ::fcntl(fd, F_SETFL, flags);
        break;
      }
    }
    ::close(fd);
    fd = -1;
  }
  ::freeaddrinfo(res);
  if (fd < 0) return false;

  std::ostringstream req;
  req << "GET " << u.path << " HTTP/1.1\r\n"
      << "Host: " << u.host << ":" << u.port << "\r\n"
      << "Connection: close\r\n\r\n";
  const std::string wire = req.str();

  std::size_t sent = 0;
  while (sent < wire.size()) {
    pollfd pfd{fd, POLLOUT, 0};
    if (::poll(&pfd, 1, timeout_ms) <= 0) {
      ::close(fd);
      return false;
    }
    const ssize_t n = ::send(fd, wire.data() + sent, wire.size() - sent, MSG_NOSIGNAL);
    if (n <= 0) {
      ::close(fd);
      return false;
    }
    sent += static_cast<std::size_t>(n);
  }

  std::string raw;
  char buf[4096];
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (true) {
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      ::close(fd);
      return false;
    }
    const int rem_ms = std::max(
        1, static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count()));
    pollfd pfd{fd, POLLIN, 0};
    if (::poll(&pfd, 1, rem_ms) <= 0) {
      ::close(fd);
      return false;
    }
    const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
    if (n < 0) {
      if (errno == EINTR) continue;
      ::close(fd);
      return false;
    }
    if (n == 0) break;
    raw.append(buf, static_cast<std::size_t>(n));
  }
  ::close(fd);

  const std::size_t hdr_end = raw.find("\r\n\r\n");
  if (hdr_end == std::string::npos) return false;
  std::istringstream hss(raw.substr(0, hdr_end));
  std::string http_ver;
  int status_code = 0;
  hss >> http_ver >> status_code;
  if (status_code < 200 || status_code >= 300) return false;
  body_out = raw.substr(hdr_end + 4U);
  return true;
}

std::uint64_t ExtractSourceUtcNs(const std::string& body, std::uint64_t fallback_utc_ns) {
  try {
    const Json j = Json::parse(body);
    if (j.contains("observed_at") && j["observed_at"].is_object() &&
        j["observed_at"].contains("utc_ns") && j["observed_at"]["utc_ns"].is_number_integer()) {
      const auto v = j["observed_at"]["utc_ns"].get<std::int64_t>();
      if (v > 0) return static_cast<std::uint64_t>(v);
    }
    if (j.contains("sample") && j["sample"].is_object() &&
        j["sample"].contains("observed_at") && j["sample"]["observed_at"].is_object() &&
        j["sample"]["observed_at"].contains("utc_ns") &&
        j["sample"]["observed_at"]["utc_ns"].is_number_integer()) {
      const auto v = j["sample"]["observed_at"]["utc_ns"].get<std::int64_t>();
      if (v > 0) return static_cast<std::uint64_t>(v);
    }
    if (j.contains("event_time_utc_ns") && j["event_time_utc_ns"].is_number_integer()) {
      const auto v = j["event_time_utc_ns"].get<std::int64_t>();
      if (v > 0) return static_cast<std::uint64_t>(v);
    }
  } catch (...) {
  }
  return fallback_utc_ns;
}

void PrintUsage() {
  std::cerr
      << "Usage: muon_regimed [options]\n"
      << "  --db-dir <dir>         SQLite regime.db directory (default: /tmp/muon_regimed)\n"
      << "  --http-host <host>     HTTP bind host (default: 127.0.0.1)\n"
      << "  --http-port <port>     HTTP bind port (default: 8083)\n"
      << "  --dqm-url <url>        Optional upstream muon_dqm URL\n"
      << "  --vib-ext-url <url>    Optional upstream vibration/external URL\n"
      << "  --vib-int-url <url>    Optional upstream vibration/internal URL\n"
      << "  --campaign-id <id>     Campaign identifier (default: default)\n"
      << "  --instance-id <id>     Service instance identifier (default: muon-regime-01)\n"
      << "  --poll-ms <ms>         Upstream poll period in milliseconds (default: 1000)\n"
      << "  --help                 Show this message\n";
}

}  // namespace

int main(int argc, char** argv) {
  std::string db_dir = "/tmp/muon_regimed";
  std::string dqm_url;
  std::string vib_ext_url;
  std::string vib_int_url;
  std::uint32_t poll_ms = 1000U;

  muon::regime::RegimeEngineConfig eng_cfg{};
  muon::regime::RegimeServerConfig srv_cfg{};

  for (int i = 1; i < argc; ++i) {
    const std::string_view arg = argv[i];
    auto next = [&](std::string& dst) -> bool {
      if (i + 1 >= argc) {
        std::cerr << "missing argument for " << arg << "\n";
        return false;
      }
      dst = argv[++i];
      return true;
    };

    if (arg == "--db-dir") {
      if (!next(db_dir)) return 2;
    } else if (arg == "--http-host") {
      if (!next(srv_cfg.bind_host)) return 2;
    } else if (arg == "--http-port") {
      std::string p;
      if (!next(p)) return 2;
      srv_cfg.bind_port = static_cast<std::uint16_t>(std::stoi(p));
    } else if (arg == "--dqm-url") {
      if (!next(dqm_url)) return 2;
    } else if (arg == "--vib-ext-url") {
      if (!next(vib_ext_url)) return 2;
    } else if (arg == "--vib-int-url") {
      if (!next(vib_int_url)) return 2;
    } else if (arg == "--campaign-id") {
      if (!next(eng_cfg.campaign_id)) return 2;
    } else if (arg == "--instance-id") {
      if (!next(eng_cfg.instance_id)) return 2;
      srv_cfg.instance_id = eng_cfg.instance_id;
    } else if (arg == "--poll-ms") {
      std::string ms;
      if (!next(ms)) return 2;
      poll_ms = static_cast<std::uint32_t>(std::max(50, std::stoi(ms)));
    } else if (arg == "--help" || arg == "-h") {
      PrintUsage();
      return 0;
    } else {
      std::cerr << "unknown option: " << arg << "\n";
      PrintUsage();
      return 2;
    }
  }

  muon::regime::RegimeStore store;
  std::string db_err;
  if (!store.Open(db_dir, db_err)) {
    std::cerr << "failed to open RegimeStore at " << db_dir << ": " << db_err << "\n";
    return 1;
  }

  muon::regime::RegimeEngine engine(eng_cfg, &store);

  muon::regime::RegimeServerCallbacks cb{};
  cb.get_status = [&engine]() { return engine.SnapshotStatus(); };
  cb.ingest_observations = [&engine](const std::vector<muon::regime::SignalObservation>& batch) {
    return engine.IngestObservations(batch);
  };
  cb.get_backfill = [&engine](std::uint64_t since_id, std::size_t limit) {
    return engine.DrainOrQueryBackfill(since_id, limit);
  };
  cb.get_openmetrics = [&engine]() { return engine.RenderOpenMetrics(); };

  auto server = muon::regime::MakeLibhvRegimeServer(srv_cfg, std::move(cb));
  engine.AttachServer(server.get());

  std::string srv_err;
  if (!server->Start(srv_err)) {
    std::cerr << "failed to start regime server: " << srv_err << "\n";
    return 1;
  }

  std::cout << "muon_regimed listening on http://" << srv_cfg.bind_host << ":"
            << server->bound_port() << " (db=" << store.db_path()
            << ", campaign=" << eng_cfg.campaign_id << ")" << std::endl;

  // Strictly Standalone Asio steady_timer (CLOCK_MONOTONIC) for upstream polling & holdover ticks!
  asio::io_context io_ctx;
  asio::steady_timer poll_timer(io_ctx);

  std::function<void()> schedule_poll;
  schedule_poll = [&]() {
    poll_timer.expires_after(std::chrono::milliseconds(poll_ms));
    poll_timer.async_wait([&](const asio::error_code& ec) {
      if (ec) return;
      const std::uint64_t now_utc = muon::regime::RegimeEngine::NowUtcNs();
      const std::uint64_t now_mono = muon::regime::RegimeEngine::NowMonoNs();

      std::vector<muon::regime::SignalObservation> polled;
      std::string body;
      if (!vib_ext_url.empty() && HttpGetJsonBody(vib_ext_url, "/api/v1/vibration/status", 250, body)) {
        muon::regime::SignalObservation obs{};
        obs.source_id = "vibration/external";
        obs.origin_tier = muon::regime::OriginTier::kExternalSensor;
        obs.event_time_utc_ns = ExtractSourceUtcNs(body, now_utc);
        obs.ingested_at_utc_ns = now_utc;
        obs.payload_json = std::move(body);
        polled.push_back(std::move(obs));
      }
      if (!vib_int_url.empty() && HttpGetJsonBody(vib_int_url, "/api/v1/vibration/status", 250, body)) {
        muon::regime::SignalObservation obs{};
        obs.source_id = "vibration/internal";
        obs.origin_tier = muon::regime::OriginTier::kExternalSensor;
        obs.event_time_utc_ns = ExtractSourceUtcNs(body, now_utc);
        obs.ingested_at_utc_ns = now_utc;
        obs.payload_json = std::move(body);
        polled.push_back(std::move(obs));
      }
      if (!dqm_url.empty() && HttpGetJsonBody(dqm_url, "/api/v1/dqm/status", 250, body)) {
        muon::regime::SignalObservation obs{};
        obs.source_id = "muon_dqm";
        obs.origin_tier = muon::regime::OriginTier::kMuonIntrinsic;
        obs.event_time_utc_ns = ExtractSourceUtcNs(body, now_utc);
        obs.ingested_at_utc_ns = now_utc;
        obs.payload_json = std::move(body);
        polled.push_back(std::move(obs));
      }

      if (!polled.empty()) {
        engine.IngestObservations(polled);
      } else {
        engine.Tick(now_utc, now_mono);
      }
      schedule_poll();
    });
  };
  schedule_poll();

  asio::signal_set signals(io_ctx, SIGINT, SIGTERM);
  signals.async_wait([&](const asio::error_code&, int) {
    poll_timer.cancel();
    io_ctx.stop();
  });

  io_ctx.run();

  server->Stop();
  store.Close();
  return 0;
}
