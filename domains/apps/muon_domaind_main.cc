#include "muon/domains/domain_server.hh"
#include "muon/hal/device_map.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/hal/trace_replay.hh"
#include "muon/instrument/cli_config_env.hh"

#include <CLI/CLI.hpp>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace {

std::atomic<bool> g_stop_requested{false};

void OnSignal(int /*sig*/) { g_stop_requested.store(true); }

std::string DefaultSanitizedDomainName(const std::string& domain) {
  std::string out = domain;
  for (char& ch : out) {
    if (ch == '/') ch = '_';
  }
  return out;
}

std::uint8_t DefaultUnitIdForDomain(const std::string& domain) noexcept {
  if (domain == "lv") return 1U;
  if (domain == "hv") return 8U;
  if (domain == "gas") return 4U;
  if (domain == "env/external") return 6U;
  if (domain == "env/internal" || domain == "env") return 5U;
  if (domain == "vibration/external") return 9U;
  if (domain == "vibration/internal" || domain == "vibration") return 8U;
  if (domain == "pose") return 7U;
  return 1U;
}

}  // namespace

int main(int argc, char** argv) {
  muon::domains::DomainServerConfig cfg{};
  cfg.domain_instance = "lv";
  cfg.enable_background_loop = true;
  cfg.rpc_endpoint.clear();
  cfg.state_endpoint.clear();

  std::string mode = "auto";  // auto | sim | gen1 | device_map | replay
  std::string backend_override;
  std::vector<std::string> plugin_paths;
  std::string device_map_path;
  std::string replay_csv_path;
  std::string modbus_host;
  std::uint16_t modbus_port = 15502U;
  std::uint16_t unit_id_override = 0U;
  double speedup = 1.0;
  std::string replay_clock_str = "recorded";
  std::uint64_t replay_rebase_origin_ns = 0ULL;
  std::optional<double> velocity_scale_override;
  bool no_lease = false;

  CLI::App app{"muon_domaind - Muon Slow-Control & Sensor Domain Daemon (Backbone)"};
  muon::instrument::ConfigureCliConfigFile(
      app, "--config", "MUON_DOMAIND_CONFIG", "Read CLI options from INI/TOML config file", argc,
      argv);
  app.add_option("--domain", cfg.domain_instance,
                 "Domain instance: lv | hv | gas | env/internal | env/external | "
                 "vibration/internal | vibration/external | pose")
      ->envname("MUON_DOMAIN")
      ->required();
  app.add_option("--mode", mode, "Driver mode: auto | sim | gen1 | device_map | replay")
      ->envname("MUON_DOMAIN_MODE");
  app.add_option("--backend", backend_override,
                 "Explicit IDomainBackend component ID (overrides device_map binding)")
      ->envname("MUON_DOMAIN_BACKEND");
  app.add_option("--plugin", plugin_paths,
                 "Dynamic IDomainBackend .so plugin path(s) (repeatable)")
      ->envname("MUON_DOMAIN_PLUGIN");
  app.add_option("--target-id", cfg.target_id, "Instrument/machine target ID")
      ->envname("MUON_TARGET_ID");
  app.add_option("--rpc-endpoint", cfg.rpc_endpoint, "Backbone RPC bind URI")
      ->envname("MUON_DOMAIN_RPC");
  app.add_option("--state-endpoint", cfg.state_endpoint, "Backbone StateBus XPUB URI")
      ->envname("MUON_DOMAIN_STATE");
  app.add_option("--device-map", device_map_path, "Station Modbus device_map.toml path")
      ->envname("MUON_DEVICE_MAP");
  app.add_option("--modbus-host", modbus_host, "Direct Modbus-TCP / mbusd host (when no device-map)")
      ->envname("MUON_MODBUS_HOST");
  app.add_option("--modbus-port", modbus_port, "Direct Modbus-TCP / mbusd port")
      ->envname("MUON_MODBUS_PORT");
  app.add_option("--unit-id", unit_id_override, "Override Modbus unit/slave ID")
      ->envname("MUON_MODBUS_UNIT_ID");
  app.add_option("--replay-csv", replay_csv_path, "Historical CSV trace replay file")
      ->envname("MUON_REPLAY_CSV");
  app.add_option("--speedup", speedup, "Replay playback speedup multiplier")
      ->envname("MUON_REPLAY_SPEEDUP");
  app.add_option("--replay-clock", replay_clock_str, "Replay clock mode: recorded | rebased")
      ->envname("MUON_REPLAY_CLOCK");
  app.add_option("--replay-rebase-origin-ns", replay_rebase_origin_ns,
                 "Replay rebase UTC origin nanoseconds")
      ->envname("MUON_REPLAY_REBASE_ORIGIN_NS");
  app.add_option("--velocity-scale", velocity_scale_override,
                 "Override vibration velocity LSB scale (mm/s)")
      ->envname("MUON_VELOCITY_SCALE");
  app.add_option("--tick-ms", cfg.background_tick_ms, "Background polling period (ms)")
      ->envname("MUON_DOMAIN_TICK_MS");
  app.add_option("--local-env-rpc", cfg.local_env_rpc_endpoint,
                 "Backbone RPC endpoint for env/internal (used by hv local env interlock)")
      ->envname("MUON_LOCAL_ENV_RPC");
  app.add_flag("--require-lease", cfg.require_lease_for_commands,
               "Require ControlLease token for mutating RPC commands")
      ->envname("MUON_REQUIRE_LEASE");
  app.add_flag("--no-lease", no_lease, "Disable ControlLease check for mutating commands")
      ->envname("MUON_NO_LEASE");
  app.add_flag("--read-only", cfg.read_only,
               "Commissioning observe-only mode (forbids Modbus actuator writes)")
      ->envname("MUON_READ_ONLY");

  CLI11_PARSE(app, argc, argv);

  if (no_lease) {
    cfg.require_lease_for_commands = false;
  }
  const std::string sanitized = DefaultSanitizedDomainName(cfg.domain_instance);
  const char* raw_ipc_dir = std::getenv("MUON_IPC_DIR");
  std::string ipc_base =
      (raw_ipc_dir != nullptr && raw_ipc_dir[0] != '\0') ? std::string(raw_ipc_dir) : "/tmp";
  while (ipc_base.size() > 1U && ipc_base.back() == '/') {
    ipc_base.pop_back();
  }
  if (cfg.rpc_endpoint.empty()) {
    cfg.rpc_endpoint = "ipc://" + ipc_base + "/muon_domain_" + sanitized + "_rpc.ipc";
  }
  if (cfg.state_endpoint.empty()) {
    cfg.state_endpoint = "ipc://" + ipc_base + "/muon_domain_" + sanitized + "_state.ipc";
  }
  cfg.publish_base_topic_alias =
      (cfg.domain_instance == "env/internal" || cfg.domain_instance == "vibration/internal");

  if (mode == "auto") {
    if (!replay_csv_path.empty()) mode = "replay";
    else if (!device_map_path.empty()) mode = "device_map";
    else if (!modbus_host.empty()) mode = "gen1";
    else mode = "sim";
  }

  cfg.backend_id = backend_override;
  cfg.plugin_paths = plugin_paths;
  if (mode == "sim" && cfg.backend_id.empty()) {
    cfg.backend_id = "sim";
  } else if (mode != "sim" && mode != "replay") {
    cfg.require_hardware = true;
  }

  muon::hal::ReplayClockMode replay_clock_mode = muon::hal::ReplayClockMode::kRecorded;
  if (replay_clock_str == "rebased") {
    replay_clock_mode = muon::hal::ReplayClockMode::kRebased;
  } else if (replay_clock_str != "recorded") {
    std::cerr << "Invalid --replay-clock (expected recorded|rebased): " << replay_clock_str
              << "\n";
    return 2;
  }

  muon::domains::DomainAdaptersBinding adapters{};
  muon::hal::TraceLoadOptions trace_opts{};
  muon::hal::DeviceMap dmap{};
  bool has_dmap = false;
  double resolved_vel_scale = 0.01;

  if (!device_map_path.empty()) {
    std::string err;
    if (!muon::hal::LoadDeviceMapFromTomlFile(device_map_path, dmap, err)) {
      std::cerr << "Failed to load device_map: " << err << "\n";
      return 1;
    }
    has_dmap = true;
    cfg.target_id = dmap.machine_id;
    if (mode != "sim" && mode != "replay" && modbus_host.empty()) {
      cfg.device_map = &dmap;
      cfg.board_sessions = std::make_shared<muon::domains::BoardSessionRegistry>(&dmap);
    }
    const auto devs = dmap.DevicesForDomain(cfg.domain_instance);
    if (!devs.empty()) {
      resolved_vel_scale = devs.front().velocity_scale;
      trace_opts.velocity_scale = devs.front().velocity_scale;
      if (muon::domains::ClassifyDomainKind(cfg.domain_instance) ==
          muon::domains::DomainKind::kPose) {
        trace_opts.pose_axis_map = devs.front().pose_axis_map;
        trace_opts.pose_axis_sign = devs.front().pose_axis_sign;
        cfg.pose_ref_roll_deg = devs.front().pose_ref_roll_deg;
        cfg.pose_ref_pitch_deg = devs.front().pose_ref_pitch_deg;
        cfg.pose_tilt_warn_deg = devs.front().pose_tilt_warn_deg;
      }
    }
  }
  (void)has_dmap;
  if (velocity_scale_override.has_value()) {
    resolved_vel_scale = *velocity_scale_override;
    trace_opts.velocity_scale = *velocity_scale_override;
  }

  if (mode == "gen1" && !modbus_host.empty()) {
    const std::string uri = "tcp://" + modbus_host + ":" + std::to_string(modbus_port);
    const std::uint8_t uid =
        unit_id_override != 0U ? static_cast<std::uint8_t>(unit_id_override)
                               : DefaultUnitIdForDomain(cfg.domain_instance);
    std::shared_ptr<muon::hal::IModbusClient> cli(muon::hal::MakeModbusClient(uri, 500));
    if (cfg.domain_instance == "lv") {
      adapters.lv_modbus = std::make_shared<muon::domains::Gen1LvModbusAdapter>(cli, uid);
    } else if (cfg.domain_instance == "hv") {
      adapters.hv_modbus = std::make_shared<muon::domains::Gen1HvModbusAdapter>(cli, uid);
    } else if (cfg.domain_instance == "gas") {
      adapters.gas_modbus = std::make_shared<muon::domains::Gen1GasModbusAdapter>(cli, uid, cli, 10U);
    } else if (cfg.domain_instance == "env/internal" || cfg.domain_instance == "env/external" ||
               cfg.domain_instance == "env") {
      adapters.env_modbus =
          std::make_shared<muon::domains::Gen1EnvModbusAdapter>(cli, uid, "gen1_env_float100");
    } else if (cfg.domain_instance == "vibration/internal" ||
               cfg.domain_instance == "vibration/external" ||
               cfg.domain_instance == "vibration") {
      adapters.vib_modbus =
          std::make_shared<muon::domains::Gen1VibrationModbusAdapter>(cli, uid, resolved_vel_scale);
    } else if (cfg.domain_instance == "pose") {
      adapters.pose_modbus = std::make_shared<muon::domains::Gen1PoseModbusAdapter>(cli, uid);
    }
  }

  if (mode == "replay" || !replay_csv_path.empty()) {
    if (replay_csv_path.empty()) {
      std::cerr << "--mode replay requires --replay-csv <path>\n";
      return 2;
    }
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

  auto server = muon::domains::MakeBackboneDomainServer(cfg, std::move(adapters));
  std::string start_err;
  if (!server->Start(start_err)) {
    std::cerr << "muon_domaind start failed: " << start_err << "\n";
    return 1;
  }

  std::cout << "muon_domaind [" << server->domain_instance() << "] mode=" << mode
            << " rpc=" << server->rpc_endpoint()
            << " state=" << server->state_endpoint() << std::endl;

  while (!g_stop_requested.load()) {
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  server->Stop();
  return 0;
}
