#include <CLI/CLI.hpp>

#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <string>
#include <thread>

#include "muon/backbone/logging.hh"
#include "muon/backbone/sd_notify.hh"
#include "muon/instrument/cli_config_env.hh"
#include "muon/instrument/station_host.hh"

namespace {

std::atomic<bool> g_stop_requested{false};

void OnSignal(int /*sig*/) { g_stop_requested.store(true, std::memory_order_release); }

}  // namespace

int main(int argc, char** argv) {
  muon::instrument::StationHostConfig cfg{};
  std::string mode_str = "sim";
  std::string role_str = "full";
  std::string replay_clock_str = "recorded";
  std::string log_file;
  std::string log_level = "INFO";
  bool quiet = false;
  bool no_require_lease = false;
  bool no_startup_baseline = false;

  CLI::App app{"muon_stationd - Consolidated v3 Muon Station Host (Domains + Regime + Coordinator)"};
  muon::instrument::ConfigureCliConfigFile(
      app, "--cli-config", "MUON_STATIOND_CLI_CONFIG",
      "Read CLI options from INI/TOML config file", argc, argv);
  app.add_option("--mode", mode_str, "Plant mode: sim | gen1 | replay")
      ->envname("MUON_STATION_MODE");
  app.add_option("--role", role_str, "Host role: full | coordinator")
      ->envname("MUON_STATION_ROLE");
  app.add_option("--deployment-profile", cfg.deployment_profile,
                 "Deployment profile: field_tbm | field_open_sky | lab | qc_bench | daq_only")
      ->envname("MUON_DEPLOYMENT_PROFILE");
  app.add_option("--recipe", cfg.active_recipe, "Default recipe ID")
      ->envname("MUON_ACTIVE_RECIPE");
  app.add_option("--device-map", cfg.device_map_path, "Station Modbus device_map.toml")
      ->envname("MUON_DEVICE_MAP");
  app.add_option("--topology", cfg.topology_path, "StationTopology TOML file")
      ->envname("MUON_TOPOLOGY");
  app.add_option("--config", cfg.campaign_config_path, "CampaignConfig (.toml | .json)")
      ->envname("MUON_CAMPAIGN_CONFIG");
  app.add_option("--replay-csv", cfg.replay_csv_path, "Historical CSV trace for replay mode")
      ->envname("MUON_REPLAY_CSV");
  app.add_option("--replay-clock", replay_clock_str, "Replay clock policy: recorded | rebased")
      ->envname("MUON_REPLAY_CLOCK");
  app.add_flag("--replay-loop", cfg.replay_loop, "Loop CSV/TBM scenario replay at EOF")
      ->envname("MUON_REPLAY_LOOP");
  app.add_option("--replay-tbm", cfg.replay_tbm_path,
                 "Optional TBM replay JSON/JSONL/CSV file (detector_api, shield_ring, csv)")
      ->envname("MUON_REPLAY_TBM");
  app.add_option("--replay-daq-rpc", cfg.replay_daq_rpc_endpoint,
                 "Optional muon_replay ReplayService RPC endpoint synchronized by ScenarioReplayService")
      ->envname("MUON_REPLAY_DAQ_RPC");
  app.add_option("--speedup", cfg.replay_speedup, "Replay speedup multiplier")
      ->envname("MUON_REPLAY_SPEEDUP");
  app.add_option("--ipc-dir", cfg.ipc_dir,
                 "Bind external IPC endpoints under <dir>/station_{rpc,state}.ipc (empty = pure inproc:// io_threads=0)")
      ->envname("MUON_IPC_DIR");
  app.add_option("--rpc-endpoint", cfg.rpc_endpoint, "Explicit Backbone RPC bind endpoint")
      ->envname("MUON_STATION_RPC");
  app.add_option("--state-endpoint", cfg.state_endpoint, "Explicit Backbone StateBus XPUB endpoint")
      ->envname("MUON_STATION_STATE");
  app.add_option("--daq-rpc", cfg.daq_rpc_endpoint, "Optional external muon_daqd RPC endpoint (or 'none')")
      ->envname("MUON_DAQ_RPC");
  app.add_option("--daq-state", cfg.daq_state_endpoint, "Optional external muon_daqd StateBus endpoint")
      ->envname("MUON_DAQ_STATE");
  app.add_option("--pipe-rpc", cfg.pipe_rpc_endpoint,
                 "Optional external muon_online_pipe RPC endpoint (or 'none')")
      ->envname("MUON_PIPE_RPC");
  app.add_option("--pipe-state", cfg.pipe_state_endpoint,
                 "Optional external muon_online_pipe StateBus endpoint")
      ->envname("MUON_PIPE_STATE");
  app.add_option("--dqm-rpc", cfg.pipe_rpc_endpoint,
                 "Alias for --pipe-rpc (external muon_online_pipe/DQM RPC endpoint)")
      ->envname("MUON_DQM_RPC");
  app.add_option("--dqm-state", cfg.pipe_state_endpoint,
                 "Alias for --pipe-state (external muon_online_pipe/DQM StateBus endpoint)")
      ->envname("MUON_DQM_STATE");
  app.add_option("--regime-rpc", cfg.regime_rpc_endpoint,
                 "Optional external muon_regimed RPC endpoint (used with --role coordinator)")
      ->envname("MUON_REGIME_RPC");
  app.add_option("--regime-state", cfg.regime_state_endpoint,
                 "Optional external muon_regimed StateBus endpoint (used with --role coordinator)")
      ->envname("MUON_REGIME_STATE");
  app.add_option("--conditions-db", cfg.conditions_db_dir,
                 "Conditions SQLite WAL directory (default <db-dir>/conditions)")
      ->envname("MUON_CONDITIONS_DB");
  app.add_option("--bundle-stage-dir", cfg.bundle_stage_dir,
                 "Allowed staging directory for Sync-2 .cond.db.zst bundle paths")
      ->envname("MUON_BUNDLE_STAGE_DIR");
  app.add_option("--journal-db", cfg.journal_db_path,
                 "Instrument Journal SQLite WAL path (default <db-dir>/instrument_journal.db)")
      ->envname("MUON_JOURNAL_DB");
  app.add_option("--history-rpc", cfg.history_rpc_endpoint,
                 "Optional Backbone RPC bind URI (or 'shared') for muon.v1.TelemetryHistoryService")
      ->envname("MUON_HISTORY_RPC");
  app.add_option("--telem-sqlite", cfg.telem_sqlite_path,
                 "Optional embedded TelemTap SQLite WAL spool path")
      ->envname("MUON_TELEM_TAP_SQLITE_SPOOL");
  app.add_option("--config-dir", cfg.config_dir,
                 "Optional station configuration directory served by muon.v1.ConfigService")
      ->envname("MUON_CONFIG_DIR");
  app.add_option("--config-rpc", cfg.config_rpc_endpoint,
                 "Optional Backbone RPC bind URI (or 'shared'/'none') for muon.v1.ConfigService")
      ->envname("MUON_CONFIG_RPC");
  app.add_option("--db-dir", cfg.db_dir, "Root directory for regime.db + conditions.db")
      ->envname("MUON_DB_DIR");
  app.add_option("--work-dir", cfg.work_dir, "Calibration cycle working directory")
      ->envname("MUON_WORK_DIR");
  app.add_option("--daq-output-dir", cfg.daq_output_dir, "DAQ recording root dir")
      ->envname("MUON_DAQ_OUTPUT_DIR");
  app.add_option("--channel-map", cfg.channel_map_path, "Channel map dir or CSV")
      ->envname("MUON_CHANNEL_MAP");
  app.add_option("--contracts-dir", cfg.contracts_dir, "Contracts directory")
      ->envname("MUON_CONTRACTS_DIR");
  app.add_option("--calib-bin", cfg.calib_bin, "Path to muon-pipe calibration executable")
      ->envname("MUON_CALIB_BIN");
  app.add_option("--campaign-id", cfg.campaign_id, "Campaign ID")
      ->envname("MUON_CAMPAIGN_ID");
  app.add_option("--instance-id", cfg.instance_id, "Station instance ID")
      ->envname("MUON_STATION_INSTANCE_ID");
  app.add_option("--domain-tick-ms", cfg.domain_tick_ms, "Domain & regime poll period (ms)")
      ->envname("MUON_DOMAIN_TICK_MS");
  app.add_flag("--read-only", cfg.read_only, "Commissioning read-only mode (no Modbus writes)")
      ->envname("MUON_READ_ONLY");
  app.add_flag("--require-lease", cfg.require_lease_for_domains,
               "Require ControlLease for direct domain RPC mutations")
      ->envname("MUON_REQUIRE_LEASE");
  app.add_flag("--no-require-lease", no_require_lease,
               "Disable ControlLease requirement on consolidated domain servers")
      ->envname("MUON_NO_REQUIRE_LEASE");
  app.add_flag("--adopt-running", cfg.adopt_if_running,
               "Adopt pre-existing running DAQ cosmic acquisition on startup without interrupting it")
      ->envname("MUON_ADOPT_RUNNING");
  app.add_flag("--no-startup-baseline", no_startup_baseline,
               "Skip initial 0x0F pedestal baseline on campaign startup")
      ->envname("MUON_NO_STARTUP_BASELINE");
  app.add_flag("--auto-start", cfg.auto_start, "Start autonomous campaign on boot")
      ->envname("MUON_AUTO_START");
  app.add_option("--log-file", log_file, "Optional rotating log file path")
      ->envname("MUON_STATIOND_LOG_FILE");
  app.add_option("--log-level", log_level, "Quill log level (INFO|WARN|ERROR|DEBUG)")
      ->envname("MUON_LOG_LEVEL");
  app.add_flag("--quiet", quiet, "Suppress stderr log output");

  CLI11_PARSE(app, argc, argv);

  if (mode_str == "sim") cfg.mode = muon::instrument::StationMode::kSim;
  else if (mode_str == "gen1") cfg.mode = muon::instrument::StationMode::kGen1;
  else if (mode_str == "replay") cfg.mode = muon::instrument::StationMode::kReplay;
  else {
    std::cerr << "Invalid --mode (expected sim|gen1|replay): " << mode_str << "\n";
    return 2;
  }

  if (role_str == "full") cfg.role = muon::instrument::StationRole::kFull;
  else if (role_str == "coordinator") cfg.role = muon::instrument::StationRole::kCoordinator;
  else {
    std::cerr << "Invalid --role (expected full|coordinator): " << role_str << "\n";
    return 2;
  }

  if (no_require_lease || cfg.deployment_profile == "daq_only") {
    cfg.require_lease_for_domains = false;
  }
  if (no_startup_baseline) {
    cfg.has_startup_baseline_override = true;
    cfg.startup_baseline_override = false;
  }

  if (replay_clock_str == "recorded") {
    cfg.replay_clock_mode = muon::hal::ReplayClockMode::kRecorded;
  } else if (replay_clock_str == "rebased") {
    cfg.replay_clock_mode = muon::hal::ReplayClockMode::kRebased;
  } else {
    std::cerr << "Invalid --replay-clock (expected recorded|rebased): " << replay_clock_str
              << "\n";
    return 2;
  }

  std::signal(SIGINT, OnSignal);
  std::signal(SIGTERM, OnSignal);

  muon::instrument::StationHost host(cfg);
  std::string err;
  if (!host.Start(err)) {
    std::cerr << "muon_stationd failed to start: " << err << "\n";
    return 1;
  }

  muon::backbone::DaemonLogOptions log_opts{};
  log_opts.log_file = log_file;
  log_opts.level = log_level;
  log_opts.quiet = quiet;
  auto* logger = muon::backbone::InitDaemonLogging("muon_stationd", log_opts);
  LOG_INFO(logger, "muon_stationd started mode={} io_threads={} rpc={} state={}", mode_str,
           host.backbone_io_threads(), host.rpc_endpoint(), host.state_endpoint());
  (void)muon::backbone::SdNotifyReady("running");
  const long wd_ms = muon::backbone::SdWatchdogIntervalMs();
  const long ping_every_ms = (wd_ms > 0L) ? std::max(500L, wd_ms / 2L) : 0L;
  auto last_wd_ping = std::chrono::steady_clock::now();

  if (!quiet) {
    std::cout << "muon_stationd started (mode=" << mode_str
              << ", io_threads=" << host.backbone_io_threads()
              << ", rpc=" << host.rpc_endpoint()
              << ", state=" << host.state_endpoint() << ")" << std::endl;
  }

  while (!g_stop_requested.load(std::memory_order_acquire)) {
    if (ping_every_ms > 0L) {
      const auto now = std::chrono::steady_clock::now();
      if (std::chrono::duration_cast<std::chrono::milliseconds>(now - last_wd_ping).count() >=
          ping_every_ms) {
        (void)muon::backbone::SdNotifyWatchdog();
        last_wd_ping = now;
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  LOG_INFO(logger, "muon_stationd shutting down");
  (void)muon::backbone::SdNotifyStopping("stopping");
  host.Stop();
  return 0;
}
