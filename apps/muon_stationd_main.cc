#include <CLI/CLI.hpp>

#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <string>
#include <thread>

#include "muon/instrument/station_host.hh"

namespace {

std::atomic<bool> g_stop_requested{false};

void OnSignal(int /*sig*/) { g_stop_requested.store(true, std::memory_order_release); }

}  // namespace

int main(int argc, char** argv) {
  muon::instrument::StationHostConfig cfg{};
  std::string mode_str = "sim";

  CLI::App app{"muon_stationd - Consolidated v3 Muon Station Host (Domains + Regime + Coordinator)"};
  app.add_option("--mode", mode_str, "Plant mode: sim | gen1 | replay");
  app.add_option("--device-map", cfg.device_map_path, "Station Modbus device_map.toml");
  app.add_option("--topology", cfg.topology_path, "StationTopology TOML file");
  app.add_option("--config", cfg.campaign_config_path, "CampaignConfig (.toml | .json)");
  app.add_option("--replay-csv", cfg.replay_csv_path, "Historical CSV trace for replay mode");
  app.add_option("--speedup", cfg.replay_speedup, "Replay speedup multiplier");
  app.add_option("--ipc-dir", cfg.ipc_dir,
                 "Bind external IPC endpoints under <dir>/station_{rpc,state}.ipc (empty = pure inproc:// io_threads=0)");
  app.add_option("--rpc-endpoint", cfg.rpc_endpoint, "Explicit Backbone RPC bind endpoint");
  app.add_option("--state-endpoint", cfg.state_endpoint, "Explicit Backbone StateBus XPUB endpoint");
  app.add_option("--daq-rpc", cfg.daq_rpc_endpoint, "Optional external muon_daqd RPC endpoint (or 'none')");
  app.add_option("--daq-state", cfg.daq_state_endpoint, "Optional external muon_daqd StateBus endpoint");
  app.add_option("--pipe-rpc", cfg.pipe_rpc_endpoint,
                 "Optional external muon_online_pipe RPC endpoint (or 'none')");
  app.add_option("--pipe-state", cfg.pipe_state_endpoint,
                 "Optional external muon_online_pipe StateBus endpoint");
  app.add_option("--db-dir", cfg.db_dir, "Root directory for regime.db + conditions.db");
  app.add_option("--work-dir", cfg.work_dir, "Calibration cycle working directory");
  app.add_option("--daq-output-dir", cfg.daq_output_dir, "DAQ recording root dir");
  app.add_option("--channel-map", cfg.channel_map_path, "Channel map dir or CSV");
  app.add_option("--contracts-dir", cfg.contracts_dir, "Contracts directory");
  app.add_option("--calib-bin", cfg.calib_bin, "Path to muon_calib executable");
  app.add_option("--campaign-id", cfg.campaign_id, "Campaign ID");
  app.add_option("--instance-id", cfg.instance_id, "Station instance ID");
  app.add_option("--domain-tick-ms", cfg.domain_tick_ms, "Domain & regime poll period (ms)");
  app.add_flag("--read-only", cfg.read_only, "Commissioning read-only mode (no Modbus writes)");
  app.add_flag("--require-lease", cfg.require_lease_for_domains,
               "Require ControlLease for direct domain RPC mutations");
  app.add_flag("--auto-start", cfg.auto_start, "Start autonomous campaign on boot");

  CLI11_PARSE(app, argc, argv);

  if (mode_str == "sim") cfg.mode = muon::instrument::StationMode::kSim;
  else if (mode_str == "gen1") cfg.mode = muon::instrument::StationMode::kGen1;
  else if (mode_str == "replay") cfg.mode = muon::instrument::StationMode::kReplay;
  else {
    std::cerr << "Invalid --mode (expected sim|gen1|replay): " << mode_str << "\n";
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

  std::cout << "muon_stationd started (mode=" << mode_str
            << ", io_threads=" << host.backbone_io_threads()
            << ", rpc=" << host.rpc_endpoint()
            << ", state=" << host.state_endpoint() << ")" << std::endl;

  while (!g_stop_requested.load(std::memory_order_acquire)) {
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  host.Stop();
  return 0;
}
