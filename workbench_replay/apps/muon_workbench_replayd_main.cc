#include <CLI/CLI.hpp>

#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/backbone/logging.hh"
#include "muon/backbone/sd_notify.hh"
#include "muon/instrument/cli_config_env.hh"
#include "muon/workbench_replay/workbench_replay_service.hh"

namespace {

std::atomic<bool> g_stop_requested{false};

void OnSignal(int /*sig*/) { g_stop_requested.store(true, std::memory_order_release); }

}  // namespace

int main(int argc, char** argv) {
  std::string rpc_endpoint = "ipc:///tmp/muon-workbench-replay.control.ipc";
  std::string state_pub_endpoint = "ipc:///tmp/muon-workbench-replay.state.ipc";
  muon::workbench_replay::WorkbenchReplayServiceConfig cfg{};
  std::string log_file;
  std::string log_level = "INFO";
  bool quiet = false;

  CLI::App app{
      "muon-workbench-replayd - Workstation/Server Archive/DB/Portal Analyst Replay Service "
      "(MuonCore native; distinct from muon-sim HIL target board simulator)"};
  muon::instrument::ConfigureCliConfigFile(
      app, "--cli-config", "MUON_WORKBENCH_REPLAYD_CLI_CONFIG",
      "Read CLI options from INI/TOML config file", argc, argv);

  auto* opt_control =
      app.add_option("--control-endpoint,--rpc-endpoint,--rpc", rpc_endpoint,
                     "Backbone ControlBus bind endpoint")
          ->envname("MUON_WORKBENCH_REPLAY_CONTROL");
  auto* opt_state =
      app.add_option("--state-endpoint,--state-pub", state_pub_endpoint,
                     "Backbone StateBus XPUB endpoint (or 'none' to disable)")
          ->envname("MUON_WORKBENCH_REPLAY_STATE");
  app.add_option("--archive-root", cfg.archive_root,
                 "Read-only fleet raw archive root (e.g. /data/muon/shentie)")
      ->envname("MUON_ARCHIVE_ROOT");
  app.add_option("--extra-dataset-dir", cfg.extra_dataset_dirs,
                 "Additional read-only dataset directory (repeatable, e.g. testdata)")
      ->envname("MUON_EXTRA_DATASET_DIR");
  app.add_option("--site-config-dir", cfg.site_config_dir,
                 "Optional detector site configuration directory")
      ->envname("MUON_SITE_CONFIG_DIR");
  app.add_option("--default-topology", cfg.default_topology_path,
                 "Optional default pipeline topology .toml path")
      ->envname("MUON_DEFAULT_TOPOLOGY");
  app.add_option("--log-file", log_file, "Optional rotating log file path")
      ->envname("MUON_WORKBENCH_REPLAYD_LOG_FILE");
  app.add_option("--log-level", log_level, "Quill log level (INFO|WARN|ERROR|DEBUG)")
      ->envname("MUON_LOG_LEVEL");
  app.add_flag("--quiet", quiet, "Suppress stderr/stdout startup log");

  CLI11_PARSE(app, argc, argv);

  if (const char* env_ipc_dir = std::getenv("MUON_IPC_DIR");
      env_ipc_dir != nullptr && env_ipc_dir[0] != '\0') {
    std::string dir(env_ipc_dir);
    while (dir.size() > 1U && dir.back() == '/') {
      dir.pop_back();
    }
    if (opt_control->count() == 0U) {
      rpc_endpoint = "ipc://" + dir + "/muon-workbench-replay.control.ipc";
    }
    if (opt_state->count() == 0U) {
      state_pub_endpoint = "ipc://" + dir + "/muon-workbench-replay.state.ipc";
    }
  }

  std::signal(SIGINT, OnSignal);
  std::signal(SIGTERM, OnSignal);

  const bool all_inproc =
      (rpc_endpoint.rfind("inproc://", 0U) == 0U) &&
      (state_pub_endpoint.empty() || state_pub_endpoint == "none" ||
       state_pub_endpoint.rfind("inproc://", 0U) == 0U);

  muon::backbone::BackboneContext ctx(all_inproc ? 0 : 1);
  muon::backbone::ControlNodeHost host(ctx);
  auto& ep = host.add_endpoint("workbench_replay", rpc_endpoint);

  std::unique_ptr<muon::backbone::StatePublisher> state_pub;
  if (!state_pub_endpoint.empty() && state_pub_endpoint != "none") {
    state_pub = std::make_unique<muon::backbone::StatePublisher>(ctx, state_pub_endpoint);
  }

  const std::string archive_root_copy = cfg.archive_root;
  cfg.shared_context = &ctx;
  cfg.shared_state_pub = state_pub.get();

  muon::workbench_replay::WorkbenchReplayService service(std::move(cfg));
  muon::workbench_replay::RegisterWorkbenchReplayRpcHandlers(ep, service);

  if (state_pub) {
    state_pub->start();
  }
  host.start_all();

  muon::backbone::DaemonLogOptions log_opts{};
  log_opts.log_file = log_file;
  log_opts.level = log_level;
  log_opts.quiet = quiet;
  auto* logger = muon::backbone::InitDaemonLogging("muon-workbench-replayd", log_opts);
  LOG_INFO(logger, "muon-workbench-replayd started control={} state={} archive_root={}",
           rpc_endpoint, state_pub_endpoint, archive_root_copy);
  (void)muon::backbone::SdNotifyReady("running");

  if (!quiet) {
    std::cout << "muon-workbench-replayd started (control=" << rpc_endpoint
              << ", state=" << state_pub_endpoint << ")" << std::endl;
  }

  while (!g_stop_requested.load(std::memory_order_acquire)) {
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  (void)muon::backbone::SdNotifyStopping("stopping");
  service.StopAll();
  host.stop_all();
  if (state_pub) {
    state_pub->stop();
  }
  ctx.shutdown();
  return 0;
}
