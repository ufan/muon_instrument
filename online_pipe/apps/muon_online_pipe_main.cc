#include <CLI/CLI.hpp>

#include <atomic>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <string>

#include "muon/instrument/cli_config_env.hh"
#include "muon/online_pipe/online_pipe_app.hh"

namespace {

std::atomic<std::sig_atomic_t> g_stop_requested{0};
static_assert(std::atomic<std::sig_atomic_t>::is_always_lock_free,
              "signal handler requires lock-free atomic sig_atomic_t");

void HandleSignal(int) noexcept { g_stop_requested.store(1, std::memory_order_release); }

}  // namespace

int main(int argc, char** argv) {
  muon::online_pipe::OnlinePipeConfig cfg{};
  std::string pattern_str = "pubsub";

  CLI::App app{"muon-piped - Streaming Backbone + MuonCore Online Reconstruction Process"};
  muon::instrument::ConfigureCliConfigFile(
      app, "--cli-config", "MUON_PIPE_CLI_CONFIG", "Read CLI options from INI/TOML config file", argc,
      argv);
  app.add_option("--config", cfg.config_path, "Pipeline topology TOML config")
      ->envname("MUON_PIPE_CONFIG")
      ->required();
  app.add_option("--plugin", cfg.plugins, "Dynamic plugin shared library (.so)")
      ->envname("MUON_PIPE_PLUGINS");
  app.add_option("--detector", cfg.detector, "Detector preset (shentie | nankeda)")
      ->envname("MUON_PIPE_DETECTOR");
  app.add_option("--site-config", cfg.site_config_dir, "Override detector config directory")
      ->envname("MUON_PIPE_SITE_CONFIG");
  app.add_option("--conditions-db", cfg.conditions_db_dir, "Conditions SQLite store directory")
      ->envname("MUON_CONDITIONS_DB");
  app.add_option("--qc-profile", cfg.qc_profile,
                 "Live QC profile preset or TOML path (field_target|open_sky_bench|tunnel_quiet|tunnel_excavating|canary_fast|mixed_testbench|dut_calibration_bench)")
      ->envname("MUON_QC_PROFILE");
  app.add_option("--pedestal", cfg.pedestal_csv, "Override pedestal calibration CSV path")
      ->envname("MUON_PIPE_PEDESTAL");
  app.add_option("--gain", cfg.gain_csv, "Override gas-gain calibration CSV path")
      ->envname("MUON_PIPE_GAIN");
  app.add_option("--aux-input,--input-aux", cfg.aux_input_csv, "Auxiliary sensor CSV input")
      ->envname("MUON_PIPE_AUX_INPUT");
  app.add_option("--run-id", cfg.run_id, "Override run ID (defaults to TOML run_id)")
      ->envname("MUON_PIPE_RUN_ID");
  app.add_option("--metrics", cfg.metrics_mode, "Metrics mode (off | basic | physics_hist)")
      ->envname("MUON_PIPE_METRICS");
  app.add_option("--workers,-j", cfg.workers, "oneTBB worker threads (0 = auto)")
      ->envname("MUON_PIPE_WORKERS");
  auto* opt_data =
      app.add_option("--data-endpoint,--slab-endpoint,--slab-sub", cfg.slab_endpoint,
                     "DataSubscriber endpoint URI")
          ->envname("MUON_DAQ_DATA");
  app.add_option("--pattern", pattern_str, "Slab transport pattern (pubsub | pushpull)")
      ->envname("MUON_PIPE_PATTERN");
  app.add_option("--rcvhwm", cfg.rcvhwm, "DataSubscriber ZMQ_RCVHWM")
      ->envname("MUON_PIPE_RCVHWM");
  app.add_option("--max-slab-queue-mb", cfg.max_slab_queue_mb,
                 "Bounded slab queue memory ceiling in MiB (0 = unlimited)")
      ->envname("MUON_PIPE_MAX_SLAB_QUEUE_MB");
  app.add_flag("--stop-on-eos", cfg.stop_on_eos, "Stop and flush cleanly upon DAQ EOS slab")
      ->envname("MUON_PIPE_STOP_ON_EOS");
  auto* opt_state =
      app.add_option("--state-endpoint,--state-pub", cfg.state_pub_endpoint,
                     "StatePublisher XPUB URI ('none' disables)")
          ->envname("MUON_PIPE_STATE");
  auto* opt_control =
      app.add_option("--control-endpoint,--rpc-endpoint", cfg.rpc_endpoint,
                     "ControlServer bind URI ('none' disables)")
          ->envname("MUON_PIPE_CONTROL");
  app.add_option("--replay-control,--replay-rpc", cfg.replay_rpc_endpoint,
                 "Optional muon-daq-replayd ControlBus URI for readiness")
      ->envname("MUON_REPLAY_CONTROL");
  app.add_option("--replay-state", cfg.replay_state_endpoint,
                 "Optional muon-daq-replayd StatePublisher URI")
      ->envname("MUON_REPLAY_STATE");
  auto* opt_daq_state =
      app.add_option("--daq-state", cfg.daq_state_endpoint,
                     "Optional muon-daqd StatePublisher URI for run_id provenance ('none' disables)")
          ->envname("MUON_DAQ_STATE");
  app.add_option("--tracks-out,-o", cfg.tracks_out_path, "Output file path (.jsonl, .edm, .mcap)")
      ->envname("MUON_PIPE_TRACKS_OUT");
  app.add_option("--tracks-cols", cfg.tracks_out_cols,
                 "Columns persisted to --tracks-out ('all' keeps every column)")
      ->envname("MUON_PIPE_TRACKS_COLS");
  app.add_option("--tracks-max-segment-bytes", cfg.tracks_max_segment_bytes,
                 "Rotate --tracks-out into numbered segments at N bytes (0 = single file)")
      ->envname("MUON_TRACKS_MAX_SEGMENT_BYTES");
  app.add_option("--tracks-max-segment-seconds", cfg.tracks_max_segment_seconds,
                 "Rotate --tracks-out into numbered segments every N seconds (0 = unlimited)")
      ->envname("MUON_TRACKS_MAX_SEGMENT_SECONDS");
  app.add_option("--tracks-max-retained-segments", cfg.tracks_max_retained_segments,
                 "Max closed --tracks-out segments retained on disk (0 = unlimited)")
      ->envname("MUON_TRACKS_MAX_RETAINED_SEGMENTS");
  app.add_flag("--transform-spacepoints", cfg.transform_spacepoints,
               "Transform all candidate SpacePoints into world coordinates")
      ->envname("MUON_PIPE_TRANSFORM_SPACEPOINTS");
  app.add_option("--metrics-out", cfg.metrics_out_path, "Per-stage NodeMetrics output (.csv or .json)")
      ->envname("MUON_PIPE_METRICS_OUT");
  app.add_option("--tap-max-hz", cfg.tap_default_max_hz, "Default dynamic tap rate limit (Hz)")
      ->envname("MUON_PIPE_TAP_MAX_HZ");
  app.add_option("--tap-max-mbps", cfg.tap_max_mbps, "Optional dynamic tap bandwidth limit (Mbps)")
      ->envname("MUON_PIPE_TAP_MAX_MBPS");
  app.add_option("--telemetry-period-ms", cfg.telemetry_period_ms, "Telemetry metrics publish interval (ms)")
      ->envname("MUON_PIPE_TELEMETRY_PERIOD_MS");
  app.add_flag("--quiet", cfg.quiet, "Suppress stderr runtime banner")
      ->envname("MUON_PIPE_QUIET");
  app.add_option("--log-file", cfg.log_file, "Optional rotating log file path")
      ->envname("MUON_PIPE_LOG_FILE");
  app.add_option("--log-level", cfg.log_level, "Quill log level (INFO|WARN|ERROR|DEBUG)")
      ->envname("MUON_LOG_LEVEL");

  CLI11_PARSE(app, argc, argv);

  if (const char* env_ipc_dir = std::getenv("MUON_IPC_DIR");
      env_ipc_dir != nullptr && env_ipc_dir[0] != '\0') {
    std::string dir(env_ipc_dir);
    while (dir.size() > 1U && dir.back() == '/') {
      dir.pop_back();
    }
    if (opt_data->count() == 0U) {
      cfg.slab_endpoint = "ipc://" + dir + "/muon-daq.data.ipc";
    }
    if (opt_state->count() == 0U) {
      cfg.state_pub_endpoint = "ipc://" + dir + "/muon-pipe.state.ipc";
    }
    if (opt_control->count() == 0U) {
      cfg.rpc_endpoint = "ipc://" + dir + "/muon-pipe.control.ipc";
    }
    if (opt_daq_state->count() == 0U && cfg.daq_state_endpoint.empty()) {
      cfg.daq_state_endpoint = "ipc://" + dir + "/muon-daq.state.ipc";
    }
  }

  if (pattern_str == "pubsub") {
    cfg.pattern = muon::backbone::DataTransportPattern::PubSub;
  } else if (pattern_str == "pushpull") {
    cfg.pattern = muon::backbone::DataTransportPattern::PushPull;
  } else {
    std::cerr << "error: invalid --pattern '" << pattern_str << "' (expected pubsub | pushpull)\n";
    return EXIT_FAILURE;
  }

  std::signal(SIGINT, HandleSignal);
  std::signal(SIGTERM, HandleSignal);
  std::signal(SIGPIPE, SIG_IGN);

  std::string err;
  const int rc = muon::online_pipe::RunOnlinePipeApp(cfg, &g_stop_requested, err);
  if (rc != 0 && !err.empty()) {
    std::cerr << "error: " << err << "\n";
  }
  return rc;
}
