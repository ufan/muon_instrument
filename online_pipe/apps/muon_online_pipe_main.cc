#include <CLI/CLI.hpp>

#include <csignal>
#include <cstdlib>
#include <iostream>
#include <string>

#include "muon/online_pipe/online_pipe_app.hh"

namespace {

volatile std::sig_atomic_t g_stop_requested = 0;

void HandleSignal(int) noexcept { g_stop_requested = 1; }

}  // namespace

int main(int argc, char** argv) {
  muon::online::OnlinePipeConfig cfg{};
  std::string pattern_str = "pubsub";

  CLI::App app{"muon_online_pipe - Streaming Backbone + MuonCore Online Reconstruction Process"};
  app.add_option("--config", cfg.config_path, "Pipeline topology TOML config")->required();
  app.add_option("--plugin", cfg.plugins, "Dynamic plugin shared library (.so)");
  app.add_option("--detector", cfg.detector, "Detector preset (shentie | nankeda)");
  app.add_option("--site-config", cfg.site_config_dir, "Override detector config directory");
  app.add_option("--pedestal", cfg.pedestal_csv, "Override pedestal calibration CSV path");
  app.add_option("--gain", cfg.gain_csv, "Override gas-gain calibration CSV path");
  app.add_option("--aux-input,--input-aux", cfg.aux_input_csv, "Auxiliary sensor CSV input");
  app.add_option("--run-id", cfg.run_id, "Override run ID (defaults to TOML run_id)");
  app.add_option("--metrics", cfg.metrics_mode, "Metrics mode (off | basic | physics_hist)");
  app.add_option("--workers,-j", cfg.workers, "oneTBB worker threads (0 = auto)");
  app.add_option("--slab-endpoint,--slab-sub", cfg.slab_endpoint, "SlabSubscriber endpoint URI");
  app.add_option("--pattern", pattern_str, "Slab transport pattern (pubsub | pushpull)");
  app.add_option("--rcvhwm", cfg.rcvhwm, "SlabSubscriber ZMQ_RCVHWM");
  app.add_flag("--stop-on-eos", cfg.stop_on_eos, "Stop and flush cleanly upon DAQ EOS slab");
  app.add_option("--state-pub", cfg.state_pub_endpoint, "StatePublisher XPUB URI ('none' disables)");
  app.add_option("--rpc-endpoint", cfg.rpc_endpoint, "ServiceEndpoint RPC bind URI ('none' disables)");
  app.add_option("--replay-rpc", cfg.replay_rpc_endpoint, "Optional muon_replay RPC URI for readiness");
  app.add_option("--replay-state", cfg.replay_state_endpoint, "Optional muon_replay StatePublisher URI");
  app.add_option("--tracks-out,-o", cfg.tracks_out_path, "Output file path (.jsonl, .edm, .mcap)");
  app.add_option("--metrics-out", cfg.metrics_out_path, "Per-stage NodeMetrics output (.csv or .json)");
  app.add_option("--tap-max-hz", cfg.tap_default_max_hz, "Default dynamic tap rate limit (Hz)");
  app.add_option("--tap-max-mbps", cfg.tap_max_mbps, "Optional dynamic tap bandwidth limit (Mbps)");
  app.add_option("--telemetry-period-ms", cfg.telemetry_period_ms, "Telemetry metrics publish interval (ms)");
  app.add_flag("--quiet", cfg.quiet, "Suppress stderr runtime banner");

  CLI11_PARSE(app, argc, argv);

  if (pattern_str == "pubsub") {
    cfg.pattern = muon::bb::SlabTransportPattern::PubSub;
  } else if (pattern_str == "pushpull") {
    cfg.pattern = muon::bb::SlabTransportPattern::PushPull;
  } else {
    std::cerr << "error: invalid --pattern '" << pattern_str << "' (expected pubsub | pushpull)\n";
    return EXIT_FAILURE;
  }

  std::signal(SIGINT, HandleSignal);
  std::signal(SIGTERM, HandleSignal);
  std::signal(SIGPIPE, SIG_IGN);

  std::string err;
  const int rc = muon::online::RunOnlinePipeApp(cfg, &g_stop_requested, err);
  if (rc != 0 && !err.empty()) {
    std::cerr << "error: " << err << "\n";
  }
  return rc;
}
