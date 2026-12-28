#include "muon/backbone/logging.hh"
#include "muon/backbone/sd_notify.hh"
#include "muon/instrument/cli_config_env.hh"
#include "muon/telem_historian/telem_historian.hh"

#include <CLI/CLI.hpp>

#include <asio/io_context.hpp>
#include <asio/signal_set.hpp>
#include <asio/steady_timer.hpp>

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <string>
#include <vector>

int main(int argc, char** argv) {
  muon::telem_historian::TelemHistorianConfig cfg{};
  std::string format_str = "jsonl";
  std::uint32_t poll_ms = 1000U;
  std::string log_file;
  std::string log_level = "INFO";
  bool quiet = false;

  CLI::App app{"muon-telemd - Backbone StateBus Telemetry Historian & Bounded WAL Spool"};
  muon::instrument::ConfigureCliConfigFile(
      app, "--config", "MUON_TELEM_CONFIG", "Read CLI options from INI/TOML config file", argc,
      argv);
  app.add_option("--station-id", cfg.station_id, "Station identifier tag")
      ->envname("MUON_STATION_ID");
  app.add_option("--state-endpoint,--state", cfg.state_endpoints,
                 "Backbone XPUB StatePublisher endpoint(s) (repeatable: DAQ, pipe, domains, regime, coordinator)")
      ->envname("MUON_TELEM_STATE");
  app.add_option("--prefix", cfg.state_prefixes,
                 "Optional StateBus topic prefix filter(s) (repeatable)")
      ->envname("MUON_TELEM_PREFIX");
  app.add_option("--rcvhwm", cfg.subscriber_rcvhwm, "StateSubscriber ZMQ_RCVHWM")
      ->envname("MUON_TELEM_RCVHWM");
  app.add_option("--spool-path", cfg.spool_path, "Rotating append spool file path")
      ->envname("MUON_TELEM_SPOOL_PATH");
  app.add_option("--max-spool-bytes", cfg.max_spool_bytes, "Max rotating spool file size (bytes)")
      ->envname("MUON_TELEM_MAX_SPOOL_BYTES");
  app.add_option("--sqlite-spool", cfg.sqlite_spool_path, "Bounded SQLite3 WAL spool path")
      ->envname("MUON_TELEM_SQLITE_SPOOL");
  app.add_option("--max-sqlite-rows", cfg.max_sqlite_spool_rows,
                 "Max retained rows in SQLite spool")
      ->envname("MUON_TELEM_MAX_SQLITE_ROWS");
  app.add_option("--unix-socket", cfg.unix_socket_path,
                 "Non-blocking AF_UNIX stream socket path")
      ->envname("MUON_TELEM_UNIX_SOCKET");
  auto* opt_control =
      app.add_option("--control-endpoint,--history-rpc,--rpc-endpoint", cfg.history_rpc_endpoint,
                     "Optional Backbone ControlBus bind URI for muon.v1.TelemetryHistoryService ('none' disables)")
          ->envname("MUON_TELEM_CONTROL");
  app.add_option("--format", format_str, "Output format: lp | jsonl | both")
      ->envname("MUON_TELEM_FORMAT");
  app.add_option("--poll-ms", poll_ms, "Maintenance poll interval (ms)")
      ->envname("MUON_TELEM_POLL_MS");
  app.add_option("--log-file", log_file, "Optional rotating log file path")
      ->envname("MUON_TELEM_LOG_FILE");
  app.add_option("--log-level", log_level, "Quill log level (INFO|WARN|ERROR|DEBUG)")
      ->envname("MUON_LOG_LEVEL");
  app.add_flag("--quiet", quiet, "Suppress stderr log output");

  CLI11_PARSE(app, argc, argv);

  if (const char* env_ipc_dir = std::getenv("MUON_IPC_DIR");
      env_ipc_dir != nullptr && env_ipc_dir[0] != '\0') {
    std::string dir(env_ipc_dir);
    while (dir.size() > 1U && dir.back() == '/') {
      dir.pop_back();
    }
    if (opt_control->count() == 0U && cfg.history_rpc_endpoint.empty()) {
      cfg.history_rpc_endpoint = "ipc://" + dir + "/muon-telem.control.ipc";
    }
  }

  if (format_str == "lp" || format_str == "influx") {
    cfg.format = muon::telem_historian::OutputFormat::kInfluxLineProtocol;
  } else if (format_str == "jsonl") {
    cfg.format = muon::telem_historian::OutputFormat::kJsonl;
  } else if (format_str == "both") {
    cfg.format = muon::telem_historian::OutputFormat::kBoth;
  } else {
    std::cerr << "unknown --format: " << format_str << " (expected lp|jsonl|both)\n";
    return 2;
  }
  poll_ms = std::max<std::uint32_t>(50U, poll_ms);

  muon::telem_historian::TelemHistorian historian(cfg);
  std::string err;
  if (!historian.Start(err)) {
    std::cerr << "failed to start muon-telemd: " << err << "\n";
    return 1;
  }

  muon::backbone::DaemonLogOptions log_opts{};
  log_opts.log_file = log_file;
  log_opts.level = log_level;
  log_opts.quiet = quiet;
  auto* logger = muon::backbone::InitDaemonLogging("muon-telemd", log_opts);
  LOG_INFO(logger, "muon-telemd started station={} endpoints={}", cfg.station_id,
           cfg.state_endpoints.size());
  (void)muon::backbone::SdNotifyReady("running");

  if (!quiet) {
    std::cout << "muon-telemd started (station=" << cfg.station_id
              << ", state_endpoints=" << cfg.state_endpoints.size()
              << ", sqlite=" << (cfg.sqlite_spool_path.empty() ? "none" : cfg.sqlite_spool_path)
              << ", spool=" << (cfg.spool_path.empty() ? "none" : cfg.spool_path)
              << ", unix_sock=" << (cfg.unix_socket_path.empty() ? "none" : cfg.unix_socket_path)
              << ")" << std::endl;
  }

  asio::io_context io_ctx;
  asio::steady_timer timer(io_ctx);
  std::function<void()> arm_timer;
  arm_timer = [&]() {
    timer.expires_after(std::chrono::milliseconds(poll_ms));
    timer.async_wait([&](const asio::error_code& ec) {
      if (ec) return;
      (void)muon::backbone::SdNotifyWatchdog();
      historian.PollOnce();
      arm_timer();
    });
  };
  historian.PollOnce();
  arm_timer();

  asio::signal_set signals(io_ctx, SIGINT, SIGTERM);
  signals.async_wait([&](const asio::error_code&, int) {
    timer.cancel();
    io_ctx.stop();
  });

  io_ctx.run();
  LOG_INFO(logger, "muon-telemd shutting down");
  (void)muon::backbone::SdNotifyStopping("stopping");
  historian.Stop();
  return 0;
}
