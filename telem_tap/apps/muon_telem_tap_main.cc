#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <functional>
#include <iostream>
#include <string>
#include <string_view>

#include <asio/io_context.hpp>
#include <asio/signal_set.hpp>
#include <asio/steady_timer.hpp>

#include "muon/telem_tap/telem_tap.hh"

namespace {

void PrintUsage() {
  std::cerr
      << "Usage: muon_telem_tap [options]\n"
      << "  --station-id <id>          Station identifier tag (default: station-01)\n"
      << "  --zmq-sub <endpoint>       Optional non-blocking ZMQ_SUB endpoint\n"
      << "  --instrumentd-url <url>    Optional muon_instrumentd HTTP base URL\n"
      << "  --dqm-url <url>            Optional muon_dqm HTTP base URL\n"
      << "  --regimed-url <url>        Optional muon_regimed HTTP base URL\n"
      << "  --domain-url <dom=url>     Repeatable domain status poll (<domain>=<http://host:port>)\n"
      << "  --spool-path <file>        Rotating append spool file path\n"
      << "  --max-spool-bytes <bytes>  Max spool file size before rotation (default: 16777216)\n"
      << "  --unix-socket <path>       Non-blocking AF_UNIX stream socket path\n"
      << "  --format <lp|jsonl|both>   Output format (default: jsonl)\n"
      << "  --poll-ms <ms>             Poll interval in milliseconds (default: 1000)\n"
      << "  --help                     Show this message\n";
}

bool ParseDomainTargetSpec(const std::string& spec, muon::telem_tap::DomainPollTarget& out) {
  const std::size_t eq = spec.find('=');
  if (eq == std::string::npos || eq == 0U || eq + 1U >= spec.size()) {
    return false;
  }
  out.domain = spec.substr(0, eq);
  out.instance_id = out.domain;
  out.base_url = spec.substr(eq + 1U);
  out.status_path = "/api/v1/" + out.domain + "/status";
  return true;
}

}  // namespace

int main(int argc, char** argv) {
  muon::telem_tap::TelemTapConfig cfg{};
  std::uint32_t poll_ms = 1000U;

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

    if (arg == "--station-id") {
      if (!next(cfg.station_id)) return 2;
    } else if (arg == "--zmq-sub") {
      if (!next(cfg.zmq_sub_endpoint)) return 2;
    } else if (arg == "--instrumentd-url") {
      if (!next(cfg.instrumentd_url)) return 2;
    } else if (arg == "--dqm-url") {
      if (!next(cfg.dqm_url)) return 2;
    } else if (arg == "--regimed-url") {
      if (!next(cfg.regimed_url)) return 2;
    } else if (arg == "--domain-url") {
      std::string spec;
      if (!next(spec)) return 2;
      muon::telem_tap::DomainPollTarget target{};
      if (!ParseDomainTargetSpec(spec, target)) {
        std::cerr << "invalid --domain-url (expected <domain>=<url>): " << spec << "\n";
        return 2;
      }
      cfg.domain_targets.push_back(std::move(target));
    } else if (arg == "--spool-path") {
      if (!next(cfg.spool_path)) return 2;
    } else if (arg == "--max-spool-bytes") {
      std::string b;
      if (!next(b)) return 2;
      cfg.max_spool_bytes = static_cast<std::size_t>(std::stoull(b));
    } else if (arg == "--unix-socket") {
      if (!next(cfg.unix_socket_path)) return 2;
    } else if (arg == "--format") {
      std::string f;
      if (!next(f)) return 2;
      if (f == "lp" || f == "influx") {
        cfg.format = muon::telem_tap::OutputFormat::kInfluxLineProtocol;
      } else if (f == "jsonl") {
        cfg.format = muon::telem_tap::OutputFormat::kJsonl;
      } else if (f == "both") {
        cfg.format = muon::telem_tap::OutputFormat::kBoth;
      } else {
        std::cerr << "unknown --format: " << f << " (expected lp|jsonl|both)\n";
        return 2;
      }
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

  muon::telem_tap::TelemTap tap(cfg);
  std::string err;
  if (!tap.Start(err)) {
    std::cerr << "failed to start muon_telem_tap: " << err << "\n";
    return 1;
  }

  std::cout << "muon_telem_tap started (station=" << cfg.station_id
            << ", spool=" << (cfg.spool_path.empty() ? "none" : cfg.spool_path)
            << ", unix_sock=" << (cfg.unix_socket_path.empty() ? "none" : cfg.unix_socket_path)
            << ")" << std::endl;

  // Strictly Standalone Asio steady_timer (CLOCK_MONOTONIC) for read-only polling!
  asio::io_context io_ctx;
  asio::steady_timer timer(io_ctx);

  std::function<void()> arm_timer;
  arm_timer = [&]() {
    timer.expires_after(std::chrono::milliseconds(poll_ms));
    timer.async_wait([&](const asio::error_code& ec) {
      if (ec) return;
      tap.PollOnce();
      arm_timer();
    });
  };
  tap.PollOnce();
  arm_timer();

  asio::signal_set signals(io_ctx, SIGINT, SIGTERM);
  signals.async_wait([&](const asio::error_code&, int) {
    timer.cancel();
    io_ctx.stop();
  });

  io_ctx.run();
  tap.Stop();
  return 0;
}
