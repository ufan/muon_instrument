#include <csignal>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

#include <asio/io_context.hpp>
#include <asio/signal_set.hpp>

#include "muon/instrument/campaign_config.hh"
#include "muon/instrument/domain_clients.hh"
#include "muon/instrument/instrument_coordinator.hh"
#include "muon/instrument/instrument_server.hh"

namespace {

void PrintUsage() {
  std::cerr << "Usage: muon_instrumentd [options]\n"
            << "  --config <campaign.toml|json>   CampaignConfig profile (default: lab_3sigma)\n"
            << "  --daq-url <url>                 muon_daqd HTTP URL (default: http://127.0.0.1:8080)\n"
            << "  --dqm-url <url>                 muon_dqm HTTP URL (default: http://127.0.0.1:8081)\n"
            << "  --calib-bin <path>              Path to muon_calib binary (default: muon_calib)\n"
            << "  --daq-output-dir <dir>          DAQ recording root dir (resolves <dir>/<run_id>)\n"
            << "  --channel-map <path>            ChannelMap dir or CSV\n"
            << "  --conditions-db <dir>           SQLite conditions store directory\n"
            << "  --contracts-dir <dir>           core/contracts directory for muon_calib validation\n"
            << "  --work-dir <dir>                Working directory for calibration cycles\n"
            << "  --campaign-id <id>              Campaign identifier\n"
            << "  --instance-id <id>              Service instance ID (default: muon-instrument-01)\n"
            << "  --http-host <host>              HTTP bind host (default: 127.0.0.1)\n"
            << "  --http-port <port>              HTTP bind port (default: 8082)\n"
            << "  --auto-start                    Start autonomous campaign immediately\n"
            << "  --help                          Show this message\n";
}

}  // namespace

int main(int argc, char** argv) {
  std::string config_path;
  std::string daq_url = "http://127.0.0.1:8080";
  std::string dqm_url = "http://127.0.0.1:8081";
  std::string calib_bin = "muon_calib";
  muon::instrument::CoordinatorOptions opts{};
  muon::instrument::InstrumentServerConfig srv_cfg{};
  bool auto_start = false;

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
    if (arg == "--config") {
      if (!next(config_path)) return 2;
    } else if (arg == "--daq-url") {
      if (!next(daq_url)) return 2;
    } else if (arg == "--dqm-url") {
      if (!next(dqm_url)) return 2;
    } else if (arg == "--calib-bin") {
      if (!next(calib_bin)) return 2;
    } else if (arg == "--daq-output-dir") {
      if (!next(opts.daq_output_dir)) return 2;
    } else if (arg == "--channel-map") {
      if (!next(opts.channel_map_path)) return 2;
    } else if (arg == "--conditions-db") {
      if (!next(opts.conditions_db_dir)) return 2;
    } else if (arg == "--contracts-dir") {
      if (!next(opts.contracts_dir)) return 2;
    } else if (arg == "--work-dir") {
      if (!next(opts.work_dir)) return 2;
    } else if (arg == "--campaign-id") {
      if (!next(opts.campaign_id)) return 2;
    } else if (arg == "--instance-id") {
      if (!next(opts.instance_id)) return 2;
      srv_cfg.instance_id = opts.instance_id;
    } else if (arg == "--http-host") {
      if (!next(srv_cfg.bind_host)) return 2;
    } else if (arg == "--http-port") {
      std::string p;
      if (!next(p)) return 2;
      srv_cfg.bind_port = static_cast<std::uint16_t>(std::stoi(p));
    } else if (arg == "--auto-start") {
      auto_start = true;
    } else if (arg == "--help" || arg == "-h") {
      PrintUsage();
      return 0;
    } else {
      std::cerr << "unknown option: " << arg << "\n";
      PrintUsage();
      return 2;
    }
  }

  muon::instrument::CampaignConfig camp_cfg = muon::instrument::MakeDefaultLab3SigmaConfig();
  if (!config_path.empty()) {
    std::string err;
    if (!muon::instrument::LoadCampaignConfigAuto(config_path, camp_cfg, err)) {
      std::cerr << "failed to load campaign config: " << err << "\n";
      return 1;
    }
    opts.campaign_config_path = config_path;
  }

  asio::io_context io_ctx;
  auto work_guard = asio::make_work_guard(io_ctx);

  muon::instrument::InstrumentCoordinator coordinator(
      io_ctx,
      opts,
      camp_cfg,
      muon::instrument::MakeHttpDaqServiceClient(daq_url),
      muon::instrument::MakeHttpDqmServiceClient(dqm_url),
      muon::instrument::MakeSubprocessCalibrationRunner(calib_bin));

  muon::instrument::InstrumentServerCallbacks cb{};
  cb.get_status = [&coordinator]() { return coordinator.SnapshotStatus(); };
  cb.start_campaign = [&coordinator]() { return coordinator.RequestStartCampaign(); };
  cb.stop_campaign = [&coordinator]() { return coordinator.RequestStopCampaign(); };
  cb.set_mode = [&coordinator](const muon::instrument::ModeChangeRequest& req) {
    return coordinator.RequestSetMode(req);
  };
  cb.get_openmetrics = [&coordinator]() { return coordinator.RenderOpenMetrics(); };

  auto server = muon::instrument::MakeLibhvInstrumentServer(srv_cfg, std::move(cb));
  coordinator.AttachServer(server.get());

  std::string srv_err;
  if (!server->Start(srv_err)) {
    std::cerr << "failed to start instrument server: " << srv_err << "\n";
    return 1;
  }

  std::cout << "muon_instrumentd listening on http://" << srv_cfg.bind_host << ":"
            << server->bound_port() << " (daq=" << daq_url << ", dqm=" << dqm_url
            << ", campaign=" << opts.campaign_id << ")" << std::endl;

  // Run Standalone Asio event loop on dedicated thread so synchronous RequestStartCampaign /
  // Shutdown from main or signal handler never deadlock.
  asio::signal_set signals(io_ctx, SIGINT, SIGTERM);
  signals.async_wait([&](const asio::error_code&, int) {
    work_guard.reset();
    io_ctx.stop();
  });

  std::thread io_thread([&io_ctx]() { io_ctx.run(); });

  if (auto_start) {
    const auto r = coordinator.RequestStartCampaign();
    if (!r.ok) {
      std::cerr << "auto-start failed: " << r.detail << "\n";
    }
  }

  io_thread.join();

  // Re-run io_ctx briefly to execute Shutdown() teardown cleanly and release DAQ lease.
  io_ctx.restart();
  auto shutdown_guard = asio::make_work_guard(io_ctx);
  std::thread shutdown_io([&io_ctx]() { io_ctx.run(); });
  coordinator.Shutdown();
  server->Stop();
  shutdown_guard.reset();
  io_ctx.stop();
  shutdown_io.join();
  return 0;
}
