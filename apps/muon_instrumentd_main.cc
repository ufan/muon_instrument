#include <CLI/CLI.hpp>

#include <asio/io_context.hpp>
#include <asio/signal_set.hpp>
#include <asio/steady_timer.hpp>

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <functional>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

#include "muon/backbone/backbone.hh"
#include "muon/backbone/logging.hh"
#include "muon/backbone/sd_notify.hh"
#include "muon/instrument/campaign_config.hh"
#include "muon/instrument/cli_config_env.hh"
#include "muon/instrument/domain_clients.hh"
#include "muon/instrument/instrument_coordinator.hh"
#include "muon/instrument/instrument_server.hh"
#include "muon/instrument/station_topology.hh"

namespace {

bool IsInproc(std::string_view s) noexcept {
  return s.empty() || s.rfind("inproc://", 0U) == 0U;
}

}  // namespace

int main(int argc, char** argv) {
  std::string config_path;
  std::string topology_path;
  std::string rpc_ep = "ipc:///tmp/muon_station_rpc.ipc";
  std::string state_ep = "ipc:///tmp/muon_station_state.ipc";
  std::string daq_rpc_override;
  std::string daq_state_override;
  std::string pipe_rpc_override;
  std::string pipe_state_override;
  std::string regime_rpc_override;
  std::string regime_state_override;
  std::string calib_bin = "muon_calib";
  muon::instrument::CoordinatorOptions opts{};
  bool auto_start = false;
  std::string log_file;
  std::string log_level = "INFO";
  bool quiet = false;

  CLI::App app{"muon_instrumentd - Muon Instrument Campaign Coordinator (Backbone)"};
  muon::instrument::ConfigureCliConfigFile(
      app, "--cli-config", "MUON_INSTRUMENTD_CLI_CONFIG",
      "Read CLI options from INI/TOML config file", argc, argv);
  app.add_option("--config", config_path, "CampaignConfig profile (.toml | .json)")
      ->envname("MUON_CAMPAIGN_CONFIG");
  app.add_option("--topology", topology_path, "StationTopology TOML file")
      ->envname("MUON_TOPOLOGY");
  app.add_option("--rpc-endpoint", rpc_ep, "Backbone RPC bind endpoint")
      ->envname("MUON_STATION_RPC");
  app.add_option("--state-endpoint", state_ep, "Backbone StateBus XPUB endpoint")
      ->envname("MUON_STATION_STATE");
  app.add_option("--daq-rpc", daq_rpc_override, "Override DAQ Backbone RPC endpoint")
      ->envname("MUON_DAQ_RPC");
  app.add_option("--daq-state", daq_state_override, "Override DAQ Backbone StateBus endpoint")
      ->envname("MUON_DAQ_STATE");
  app.add_option("--pipe-rpc,--dqm-rpc", pipe_rpc_override,
                 "Override online pipeline / DQM RPC endpoint")
      ->envname("MUON_PIPE_RPC");
  app.add_option("--pipe-state,--dqm-state", pipe_state_override,
                 "Override online pipeline / DQM StateBus endpoint")
      ->envname("MUON_PIPE_STATE");
  app.add_option("--regime-rpc", regime_rpc_override, "Override Regime RPC endpoint")
      ->envname("MUON_REGIME_RPC");
  app.add_option("--regime-state", regime_state_override, "Override Regime StateBus endpoint")
      ->envname("MUON_REGIME_STATE");
  app.add_option("--calib-bin", calib_bin, "Path to muon_calib executable")
      ->envname("MUON_CALIB_BIN");
  app.add_option("--daq-output-dir", opts.daq_output_dir, "DAQ recording root directory")
      ->envname("MUON_DAQ_OUTPUT_DIR");
  app.add_option("--channel-map", opts.channel_map_path, "ChannelMap dir or CSV")
      ->envname("MUON_CHANNEL_MAP");
  app.add_option("--conditions-db", opts.conditions_db_dir, "SQLite conditions store directory")
      ->envname("MUON_CONDITIONS_DB");
  app.add_option("--contracts-dir", opts.contracts_dir, "Contracts dir for muon_calib validation")
      ->envname("MUON_CONTRACTS_DIR");
  app.add_option("--work-dir", opts.work_dir, "Working directory for calibration cycles")
      ->envname("MUON_WORK_DIR");
  app.add_option("--campaign-id", opts.campaign_id, "Campaign identifier")
      ->envname("MUON_CAMPAIGN_ID");
  app.add_option("--instance-id", opts.instance_id, "Service instance identifier")
      ->envname("MUON_INSTRUMENT_INSTANCE_ID");
  app.add_flag("--auto-start", auto_start, "Start autonomous campaign immediately")
      ->envname("MUON_AUTO_START");
  app.add_option("--log-file", log_file, "Optional rotating log file path")
      ->envname("MUON_INSTRUMENTD_LOG_FILE");
  app.add_option("--log-level", log_level, "Quill log level (INFO|WARN|ERROR|DEBUG)")
      ->envname("MUON_LOG_LEVEL");
  app.add_flag("--quiet", quiet, "Suppress stderr log output");

  CLI11_PARSE(app, argc, argv);

  if (!topology_path.empty()) {
    std::string topo_err;
    if (!muon::instrument::LoadStationTopologyFromTomlFile(topology_path, opts.topology,
                                                           topo_err)) {
      std::cerr << "failed to load station topology: " << topo_err << "\n";
      return 1;
    }
  }
  if (!daq_rpc_override.empty()) {
    opts.topology.daq.rpc_endpoint = daq_rpc_override;
    opts.topology.daq.url = daq_rpc_override;
  }
  if (!daq_state_override.empty()) {
    opts.topology.daq.state_endpoint = daq_state_override;
  }
  if (!pipe_rpc_override.empty()) {
    opts.topology.dqm.presence = muon::instrument::DomainPresence::kOptional;
    opts.topology.dqm.rpc_endpoint = pipe_rpc_override;
    opts.topology.dqm.url = pipe_rpc_override;
  }
  if (!pipe_state_override.empty()) {
    opts.topology.dqm.state_endpoint = pipe_state_override;
  }
  if (!regime_rpc_override.empty()) {
    opts.topology.regimed.presence = muon::instrument::DomainPresence::kOptional;
    opts.topology.regimed.rpc_endpoint = regime_rpc_override;
    opts.topology.regimed.url = regime_rpc_override;
  }
  if (!regime_state_override.empty()) {
    opts.topology.regimed.state_endpoint = regime_state_override;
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
    return s.presence != muon::instrument::DomainPresence::kDisabled &&
           !s.effective_rpc_endpoint().empty();
  };

  const bool all_inproc = IsInproc(rpc_ep) && IsInproc(state_ep) &&
                          (!is_enabled(opts.topology.daq) ||
                           IsInproc(opts.topology.daq.effective_rpc_endpoint())) &&
                          (!is_enabled(opts.topology.dqm) ||
                           IsInproc(opts.topology.dqm.effective_rpc_endpoint())) &&
                          (!is_enabled(opts.topology.regimed) ||
                           IsInproc(opts.topology.regimed.effective_rpc_endpoint()));
  muon::bb::BackboneContext bb_ctx(all_inproc ? 0 : 1);

  const int rto = static_cast<int>(opts.topology.safety.domain_read_timeout_ms);
  muon::instrument::StationDomainClients dom_clients{};
  if (is_enabled(opts.topology.regimed)) {
    dom_clients.context = muon::instrument::MakeBackboneContextServiceClient(
        bb_ctx, opts.topology.regimed.effective_rpc_endpoint(), rto,
        opts.topology.regimed.state_endpoint);
  }
  if (is_enabled(opts.topology.lv)) {
    dom_clients.lv = muon::instrument::MakeBackboneLvDomainClient(
        bb_ctx, opts.topology.lv.effective_rpc_endpoint(), rto, "lv",
        opts.topology.lv.state_endpoint);
  }
  if (is_enabled(opts.topology.hv)) {
    dom_clients.hv = muon::instrument::MakeBackboneHvDomainClient(
        bb_ctx, opts.topology.hv.effective_rpc_endpoint(), rto, "hv",
        opts.topology.hv.state_endpoint);
  }
  if (is_enabled(opts.topology.gas)) {
    dom_clients.gas = muon::instrument::MakeBackboneGasDomainClient(
        bb_ctx, opts.topology.gas.effective_rpc_endpoint(), rto, "gas",
        opts.topology.gas.state_endpoint);
  }
  if (is_enabled(opts.topology.env_internal)) {
    dom_clients.env_internal = muon::instrument::MakeBackboneEnvDomainClient(
        bb_ctx, opts.topology.env_internal.effective_rpc_endpoint(), rto, "env/internal",
        opts.topology.env_internal.state_endpoint);
  }
  if (is_enabled(opts.topology.env_external)) {
    dom_clients.env_external = muon::instrument::MakeBackboneEnvDomainClient(
        bb_ctx, opts.topology.env_external.effective_rpc_endpoint(), rto, "env/external",
        opts.topology.env_external.state_endpoint);
  }
  if (is_enabled(opts.topology.vibration_internal)) {
    dom_clients.vibration_internal = muon::instrument::MakeBackboneVibrationDomainClient(
        bb_ctx, opts.topology.vibration_internal.effective_rpc_endpoint(), rto,
        "vibration/internal", opts.topology.vibration_internal.state_endpoint);
  }
  if (is_enabled(opts.topology.vibration_external)) {
    dom_clients.vibration_external = muon::instrument::MakeBackboneVibrationDomainClient(
        bb_ctx, opts.topology.vibration_external.effective_rpc_endpoint(), rto,
        "vibration/external", opts.topology.vibration_external.state_endpoint);
  }
  if (is_enabled(opts.topology.pose)) {
    dom_clients.pose = muon::instrument::MakeBackbonePoseDomainClient(
        bb_ctx, opts.topology.pose.effective_rpc_endpoint(), rto, "pose",
        opts.topology.pose.state_endpoint);
  }

  std::unique_ptr<muon::instrument::IDaqServiceClient> daq_client;
  if (is_enabled(opts.topology.daq)) {
    daq_client = muon::instrument::MakeBackboneDaqServiceClient(
        bb_ctx, opts.topology.daq.effective_rpc_endpoint(), 5000,
        opts.topology.daq.state_endpoint);
  }
  std::unique_ptr<muon::instrument::IDqmServiceClient> dqm_client;
  if (is_enabled(opts.topology.dqm)) {
    dqm_client = muon::instrument::MakeBackboneDqmServiceClient(
        bb_ctx, opts.topology.dqm.effective_rpc_endpoint(), rto,
        opts.topology.dqm.state_endpoint);
  }

  asio::io_context io_ctx;
  auto work_guard = asio::make_work_guard(io_ctx);

  muon::instrument::InstrumentCoordinator coordinator(
      io_ctx,
      opts,
      camp_cfg,
      std::move(daq_client),
      std::move(dqm_client),
      muon::instrument::MakeSubprocessCalibrationRunner(calib_bin),
      nullptr,
      std::move(dom_clients));

  muon::instrument::InstrumentServerConfig srv_cfg{};
  srv_cfg.rpc_endpoint = rpc_ep;
  srv_cfg.state_endpoint = state_ep;
  srv_cfg.instance_id = opts.instance_id;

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
  cb.safety_preempt = [&coordinator](const std::string& verb,
                                     const std::string& issued_by,
                                     const std::string& reason) {
    return coordinator.RequestSafetyPreempt(verb, issued_by, reason);
  };
  cb.safety_bypass = [&coordinator](const muon::instrument::SafetyBypassRequest& req) {
    return coordinator.RequestSafetyBypass(req);
  };
  cb.run_calibration = [&coordinator](const muon::instrument::CalibrationRunParams& req) {
    return coordinator.RequestRunCalibration(req);
  };
  cb.get_openmetrics = [&coordinator]() { return coordinator.RenderOpenMetrics(); };

  auto server = muon::instrument::MakeBackboneInstrumentServer(srv_cfg, std::move(cb));
  coordinator.AttachServer(server.get());

  std::string srv_err;
  if (!server->Start(srv_err)) {
    std::cerr << "failed to start instrument server: " << srv_err << "\n";
    return 1;
  }

  muon::backbone::DaemonLogOptions log_opts{};
  log_opts.log_file = log_file;
  log_opts.level = log_level;
  log_opts.quiet = quiet;
  auto* logger = muon::backbone::InitDaemonLogging("muon_instrumentd", log_opts);
  LOG_INFO(logger, "muon_instrumentd started rpc={} state={} machine={}", server->rpc_endpoint(),
           server->state_endpoint(), opts.topology.machine_id);
  (void)muon::backbone::SdNotifyReady("running");

  if (!quiet) {
    std::cout << "muon_instrumentd rpc=" << server->rpc_endpoint()
              << " state=" << server->state_endpoint()
              << " machine=" << opts.topology.machine_id
              << " daq=" << opts.topology.daq.effective_rpc_endpoint()
              << " pipe=" << opts.topology.dqm.effective_rpc_endpoint()
              << " campaign=" << opts.campaign_id << std::endl;
  }

  const long wd_ms = muon::backbone::SdWatchdogIntervalMs();
  const long ping_every_ms = (wd_ms > 0L) ? std::max(500L, wd_ms / 2L) : 0L;
  asio::steady_timer watchdog_timer(io_ctx);
  std::function<void()> arm_watchdog;
  arm_watchdog = [&]() {
    if (ping_every_ms <= 0L) return;
    watchdog_timer.expires_after(std::chrono::milliseconds(ping_every_ms));
    watchdog_timer.async_wait([&](const asio::error_code& ec) {
      if (ec) return;
      (void)muon::backbone::SdNotifyWatchdog();
      arm_watchdog();
    });
  };
  arm_watchdog();

  asio::signal_set signals(io_ctx, SIGINT, SIGTERM);
  signals.async_wait([&](const asio::error_code&, int) {
    watchdog_timer.cancel();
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

  LOG_INFO(logger, "muon_instrumentd shutting down");
  (void)muon::backbone::SdNotifyStopping("stopping");

  io_ctx.restart();
  auto shutdown_guard = asio::make_work_guard(io_ctx);
  std::thread shutdown_io([&io_ctx]() { io_ctx.run(); });
  coordinator.Shutdown();
  server->Stop();
  shutdown_guard.reset();
  io_ctx.stop();
  shutdown_io.join();
  bb_ctx.shutdown();
  return 0;
}
