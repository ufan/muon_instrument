#include "muon/domains/domain_server.hh"
#include "muon/hal/device_map.hh"
#include "muon/hal/trace_replay.hh"

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace {

std::atomic<bool> g_stop_requested{false};

void OnSignal(int /*sig*/) {
  g_stop_requested.store(true);
}

void PrintUsage(const char* argv0) {
  std::cerr
      << "Usage:\n"
      << "  " << argv0 << " --domain <lv|hv|gas|env/internal|env/external|"
      << "vibration/internal|vibration/external|pose>\n"
      << "         [--host <127.0.0.1>] [--port <0>] [--device-map <device_map.toml>]\n"
      << "         [--replay-csv <trace.csv>] [--speedup <60.0>] [--tick-ms <200>] [--no-lease]\n";
}

}  // namespace

int main(int argc, char** argv) {
  muon::domains::DomainServerConfig cfg{};
  cfg.enable_background_loop = true;

  std::string device_map_path;
  std::string replay_csv_path;
  double speedup = 1.0;

  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg == "--domain" && i + 1 < argc) {
      cfg.domain_instance = argv[++i];
    } else if (arg == "--target-id" && i + 1 < argc) {
      cfg.target_id = argv[++i];
    } else if (arg == "--host" && i + 1 < argc) {
      cfg.bind_host = argv[++i];
    } else if (arg == "--port" && i + 1 < argc) {
      cfg.bind_port = static_cast<std::uint16_t>(std::stoi(argv[++i]));
    } else if (arg == "--device-map" && i + 1 < argc) {
      device_map_path = argv[++i];
    } else if (arg == "--replay-csv" && i + 1 < argc) {
      replay_csv_path = argv[++i];
    } else if (arg == "--speedup" && i + 1 < argc) {
      speedup = std::stod(argv[++i]);
    } else if (arg == "--tick-ms" && i + 1 < argc) {
      cfg.background_tick_ms = std::stoi(argv[++i]);
    } else if (arg == "--no-lease") {
      cfg.require_lease_for_commands = false;
    } else if (arg == "--help" || arg == "-h") {
      PrintUsage(argv[0]);
      return 0;
    } else {
      std::cerr << "Unknown argument: " << arg << "\n";
      PrintUsage(argv[0]);
      return 2;
    }
  }

  muon::domains::DomainAdaptersBinding adapters{};
  if (!device_map_path.empty()) {
    muon::hal::DeviceMap dmap{};
    std::string err;
    if (!muon::hal::LoadDeviceMapFromTomlFile(device_map_path, dmap, err)) {
      std::cerr << "Failed to load device_map: " << err << "\n";
      return 1;
    }
    cfg.target_id = dmap.machine_id;
    adapters = muon::domains::BuildModbusAdaptersFromDeviceMap(dmap, cfg.domain_instance);
  }

  if (!replay_csv_path.empty()) {
    std::vector<muon::hal::HistoricalStationFrame> frames;
    std::string err;
    if (!muon::hal::LoadShentieCsvTrace(replay_csv_path, frames, err)) {
      std::cerr << "Failed to load replay CSV: " << err << "\n";
      return 1;
    }
    adapters.trace_cursor =
        std::make_shared<muon::hal::TraceReplayCursor>(std::move(frames), speedup);
    adapters.trace_cursor->StartMonotonicPlayback(speedup);
  }

  std::signal(SIGINT, OnSignal);
  std::signal(SIGTERM, OnSignal);

  auto server = muon::domains::MakeLibhvDomainServer(cfg, std::move(adapters));
  std::string start_err;
  if (!server->Start(start_err)) {
    std::cerr << "muon_domaind start failed: " << start_err << "\n";
    return 1;
  }

  std::cout << "muon_domaind [" << server->domain_instance() << "] listening at "
            << server->base_url() << std::endl;

  while (!g_stop_requested.load()) {
    if (adapters.trace_cursor) {
      (void)adapters.trace_cursor->AdvanceFromMonotonic();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  server->Stop();
  return 0;
}
