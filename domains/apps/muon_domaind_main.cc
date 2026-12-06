#include "muon/domains/domain_server.hh"
#include "muon/hal/device_map.hh"
#include "muon/hal/trace_replay.hh"
#include "muon/instrument/http_client.hh"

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
      << "         [--replay-csv <trace.csv>] [--speedup <60.0>] [--tick-ms <200>]\n"
      << "         [--replay-clock <recorded|rebased>] [--replay-rebase-origin-ns <ns>]\n"
      << "         [--velocity-scale <0.01>] [--auth-token <token>] [--local-env-url <url>] [--no-lease] [--read-only]\n";
}

}  // namespace

int main(int argc, char** argv) {
  muon::domains::DomainServerConfig cfg{};
  cfg.enable_background_loop = true;
  cfg.auth_token = muon::instrument::ReadDefaultAuthTokenFromEnv();

  std::string device_map_path;
  std::string replay_csv_path;
  double speedup = 1.0;
  muon::hal::ReplayClockMode replay_clock_mode = muon::hal::ReplayClockMode::kRecorded;
  std::uint64_t replay_rebase_origin_ns = 0ULL;
  std::optional<double> velocity_scale_override;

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
    } else if (arg == "--replay-clock" && i + 1 < argc) {
      const std::string mode = argv[++i];
      if (mode == "rebased") {
        replay_clock_mode = muon::hal::ReplayClockMode::kRebased;
      } else if (mode == "recorded") {
        replay_clock_mode = muon::hal::ReplayClockMode::kRecorded;
      } else {
        std::cerr << "Invalid --replay-clock (expected recorded|rebased): " << mode << "\n";
        return 2;
      }
    } else if (arg == "--replay-rebase-origin-ns" && i + 1 < argc) {
      replay_rebase_origin_ns = std::stoull(argv[++i]);
    } else if (arg == "--velocity-scale" && i + 1 < argc) {
      velocity_scale_override = std::stod(argv[++i]);
    } else if (arg == "--tick-ms" && i + 1 < argc) {
      cfg.background_tick_ms = std::stoi(argv[++i]);
    } else if (arg == "--auth-token" && i + 1 < argc) {
      cfg.auth_token = argv[++i];
    } else if (arg == "--local-env-url" && i + 1 < argc) {
      cfg.local_env_url = argv[++i];
    } else if (arg == "--no-lease") {
      cfg.require_lease_for_commands = false;
    } else if (arg == "--read-only") {
      cfg.read_only = true;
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
  muon::hal::TraceLoadOptions trace_opts{};
  if (!device_map_path.empty()) {
    muon::hal::DeviceMap dmap{};
    std::string err;
    if (!muon::hal::LoadDeviceMapFromTomlFile(device_map_path, dmap, err)) {
      std::cerr << "Failed to load device_map: " << err << "\n";
      return 1;
    }
    cfg.target_id = dmap.machine_id;
    // When --replay-csv is active, trace_cursor is the plant source; device_map provides
    // machine_id and per-device scaling/mounting parameters without opening live Modbus buses.
    if (replay_csv_path.empty()) {
      adapters = muon::domains::BuildModbusAdaptersFromDeviceMap(dmap, cfg.domain_instance);
    }
    const auto devs = dmap.DevicesForDomain(cfg.domain_instance);
    if (!devs.empty()) {
      trace_opts.velocity_scale = devs.front().velocity_scale;
      if (cfg.domain_instance == "pose") {
        trace_opts.pose_axis_map = devs.front().pose_axis_map;
        trace_opts.pose_axis_sign = devs.front().pose_axis_sign;
        cfg.pose_ref_roll_deg = devs.front().pose_ref_roll_deg;
        cfg.pose_ref_pitch_deg = devs.front().pose_ref_pitch_deg;
        cfg.pose_tilt_warn_deg = devs.front().pose_tilt_warn_deg;
      }
    }
  }
  if (velocity_scale_override.has_value()) {
    trace_opts.velocity_scale = *velocity_scale_override;
  }

  if (!replay_csv_path.empty()) {
    std::vector<muon::hal::HistoricalStationFrame> frames;
    std::string err;
    if (!muon::hal::LoadShentieCsvTrace(replay_csv_path, frames, err, trace_opts)) {
      std::cerr << "Failed to load replay CSV: " << err << "\n";
      return 1;
    }
    adapters.trace_cursor = std::make_shared<muon::hal::TraceReplayCursor>(
        std::move(frames), speedup, replay_clock_mode, replay_rebase_origin_ns);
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
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  server->Stop();
  return 0;
}
