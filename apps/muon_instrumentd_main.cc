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
#include "muon/instrument/http_client.hh"
#include "muon/instrument/instrument_coordinator.hh"
#include "muon/instrument/instrument_server.hh"
#include "muon/instrument/station_topology.hh"

namespace {

void PrintUsage() {
  std::cerr << "Usage: muon_instrumentd [options]\n"
            << "  --config <campaign.toml|json>   CampaignConfig profile (default: lab_3sigma)\n"
            << "  --topology <station.toml>       StationTopology file (all domains optional)\n"
            << "  --daq-url <url>                 muon_daqd HTTP URL (default: http://127.0.0.1:8080)\n"
            << "  --dqm-url <url>                 muon_dqm HTTP URL (default: http://127.0.0.1:8081)\n"
            << "  --regime-url <url>              muon_regimed HTTP URL (optional)\n"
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
            << "  --auth-token <token>            Bearer token for control POSTs (or MUON_AUTH_TOKEN)\n"
            << "  --auto-start                    Start autonomous campaign immediately\n"
            << "  --help                          Show this message\n";
}

}  // namespace

int main(int argc, char** argv) {
  std::string config_path;
  std::string topology_path;
  std::string daq_url_override;
  std::string dqm_url_override;
  std::string regime_url_override;
  std::string calib_bin = "muon_calib";
  muon::instrument::CoordinatorOptions opts{};
  muon::instrument::InstrumentServerConfig srv_cfg{};
  srv_cfg.auth_token = muon::instrument::ReadDefaultAuthTokenFromEnv();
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
    } else if (arg == "--topology") {
      if (!next(topology_path)) return 2;
    } else if (arg == "--daq-url") {
      if (!next(daq_url_override)) return 2;
    } else if (arg == "--dqm-url") {
      if (!next(dqm_url_override)) return 2;
    } else if (arg == "--regime-url") {
      if (!next(regime_url_override)) return 2;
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
    } else if (arg == "--auth-token") {
      if (!next(srv_cfg.auth_token)) return 2;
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

  if (!topology_path.empty()) {
    std::string topo_err;
    if (!muon::instrument::LoadStationTopologyFromTomlFile(topology_path, opts.topology,
                                                           topo_err)) {
      std::cerr << "failed to load station topology: " << topo_err << "\n";
      return 1;
    }
  }
  if (!daq_url_override.empty()) {
    opts.topology.daq.url = daq_url_override;
  }
  if (!dqm_url_override.empty()) {
    opts.topology.dqm.presence = muon::instrument::DomainPresence::kOptional;
    opts.topology.dqm.url = dqm_url_override;
  }
  if (!regime_url_override.empty()) {
    opts.topology.regimed.presence = muon::instrument::DomainPresence::kOptional;
    opts.topology.regimed.url = regime_url_override;
  }

  muon::instrument::CampaignConfig camp_cfg = muon::instrument::MakeDefaultLab3SigmaConfig();
  if (!config_path.empty()) {
    std::string err;
    if (!muon::instrument::LoadCampaignConfigAuto(config_path, camp_cfg, err)) {
      std::cerr << "failed to load campaign config: " << err << "\n";
      return 1;
    }
    opts.campaign_config_path = config_path;
  } else {
    std::string err;
    if (!muon::instrument::ValidateCampaignConfig(camp_cfg, err)) {
      std::cerr << "invalid default campaign config: " << err << "\n";
      return 1;
    }
  }

  auto is_enabled = [](const muon::instrument::DomainEndpointSlot& s) {
    return s.presence != muon::instrument::DomainPresence::kDisabled && !s.url.empty();
  };

  // Short, bounded per-domain timeouts: polling runs off-strand, and staleness supervision turns
  // persistent timeouts into Degraded (optional) or Interlocked (required).
  const int cto = static_cast<int>(opts.topology.safety.domain_connect_timeout_ms);
  const int rto = static_cast<int>(opts.topology.safety.domain_read_timeout_ms);
  const std::string& tok = srv_cfg.auth_token;
  muon::instrument::StationDomainClients dom_clients{};
  if (is_enabled(opts.topology.regimed)) {
    dom_clients.context =
        muon::instrument::MakeHttpContextServiceClient(opts.topology.regimed.url, cto, rto, tok);
  }
  if (is_enabled(opts.topology.lv)) {
    dom_clients.lv =
        muon::instrument::MakeHttpLvDomainClient(opts.topology.lv.url, cto, rto, tok);
  }
  if (is_enabled(opts.topology.hv)) {
    dom_clients.hv =
        muon::instrument::MakeHttpHvDomainClient(opts.topology.hv.url, cto, rto, tok);
  }
  if (is_enabled(opts.topology.gas)) {
    dom_clients.gas =
        muon::instrument::MakeHttpGasDomainClient(opts.topology.gas.url, cto, rto, tok);
  }
  if (is_enabled(opts.topology.env_internal)) {
    dom_clients.env_internal =
        muon::instrument::MakeHttpEnvDomainClient(opts.topology.env_internal.url, cto, rto, tok);
  }
  if (is_enabled(opts.topology.env_external)) {
    dom_clients.env_external =
        muon::instrument::MakeHttpEnvDomainClient(opts.topology.env_external.url, cto, rto, tok);
  }
  if (is_enabled(opts.topology.vibration_internal)) {
    dom_clients.vibration_internal = muon::instrument::MakeHttpVibrationDomainClient(
        opts.topology.vibration_internal.url, cto, rto, tok);
  }
  if (is_enabled(opts.topology.vibration_external)) {
    dom_clients.vibration_external = muon::instrument::MakeHttpVibrationDomainClient(
        opts.topology.vibration_external.url, cto, rto, tok);
  }
  if (is_enabled(opts.topology.pose)) {
    dom_clients.pose =
        muon::instrument::MakeHttpPoseDomainClient(opts.topology.pose.url, cto, rto, tok);
  }

  asio::io_context io_ctx;
  auto work_guard = asio::make_work_guard(io_ctx);

  std::unique_ptr<muon::instrument::IDaqServiceClient> daq_client;
  if (is_enabled(opts.topology.daq)) {
    daq_client = muon::instrument::MakeHttpDaqServiceClient(opts.topology.daq.url, 3000, 10000, tok);
  }
  std::unique_ptr<muon::instrument::IDqmServiceClient> dqm_client;
  if (is_enabled(opts.topology.dqm)) {
    dqm_client = muon::instrument::MakeHttpDqmServiceClient(opts.topology.dqm.url, cto, rto, tok);
  }

  muon::instrument::InstrumentCoordinator coordinator(
      io_ctx,
      opts,
      camp_cfg,
      std::move(daq_client),
      std::move(dqm_client),
      muon::instrument::MakeSubprocessCalibrationRunner(calib_bin),
      nullptr,
      std::move(dom_clients));

  muon::instrument::InstrumentServerCallbacks cb{};
  cb.get_status = [&coordinator]() { return coordinator.SnapshotStatus(); };
  cb.start_campaign = [&coordinator]() { return coordinator.RequestStartCampaign(); };
  cb.stop_campaign = [&coordinator]() { return coordinator.RequestStopCampaign(); };
  cb.set_mode = [&coordinator](const muon::instrument::ModeChangeRequest& req) {
    return coordinator.RequestSetMode(req);
  };
  cb.safety_ack = [&coordinator](const muon::instrument::SafetyAckRequest& req) {
    return coordinator.RequestSafetyAck(req);
  };
  cb.safety_bypass = [&coordinator](const muon::instrument::SafetyBypassRequest& req) {
    return coordinator.RequestSafetyBypass(req);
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
            << server->bound_port() << " (machine=" << opts.topology.machine_id
            << ", daq=" << opts.topology.daq.url << ", dqm=" << opts.topology.dqm.url
            << ", campaign=" << opts.campaign_id << ")" << std::endl;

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
