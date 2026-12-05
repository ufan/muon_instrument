#include "muon/hal/device_map.hh"
#include "muon/hal/mbusd_server.hh"

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <string>
#include <thread>

namespace {

std::atomic<bool> g_stop_requested{false};

void OnSignal(int /*sig*/) {
  g_stop_requested.store(true);
}

bool ParseListenAuthority(std::string spec,
                          std::string& host_out,
                          std::uint16_t& port_out,
                          std::string& err) {
  if (spec.rfind("tcp://", 0) == 0) {
    spec = spec.substr(6U);
  }
  const std::size_t colon = spec.rfind(':');
  if (colon == std::string::npos) {
    err = "expected <host:port> or tcp://<host:port>, got: " + spec;
    return false;
  }
  host_out = spec.substr(0, colon);
  if (host_out.empty()) {
    host_out = "127.0.0.1";
  }
  try {
    const int p = std::stoi(spec.substr(colon + 1U));
    if (p < 0 || p > 65535) {
      err = "port out of range: " + spec;
      return false;
    }
    port_out = static_cast<std::uint16_t>(p);
  } catch (...) {
    err = "invalid port in listen spec: " + spec;
    return false;
  }
  return true;
}

void PrintUsage(const char* argv0) {
  std::cerr << "Usage:\n"
            << "  " << argv0 << " --config <device_map.toml> --bus <bus_id>\n"
            << "  " << argv0
            << " --listen <host:port> --upstream <uri> [--delay-ms <n>] [--timeout-ms <n>]\n";
}

}  // namespace

int main(int argc, char** argv) {
  std::string config_path;
  std::string bus_id;
  std::string listen_spec;
  std::string upstream_uri;
  int delay_ms = -1;
  int timeout_ms = -1;
  int max_consecutive_writes = 4;

  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg == "--config" && i + 1 < argc) {
      config_path = argv[++i];
    } else if (arg == "--bus" && i + 1 < argc) {
      bus_id = argv[++i];
    } else if (arg == "--listen" && i + 1 < argc) {
      listen_spec = argv[++i];
    } else if (arg == "--upstream" && i + 1 < argc) {
      upstream_uri = argv[++i];
    } else if (arg == "--delay-ms" && i + 1 < argc) {
      delay_ms = std::stoi(argv[++i]);
    } else if (arg == "--timeout-ms" && i + 1 < argc) {
      timeout_ms = std::stoi(argv[++i]);
    } else if (arg == "--max-writes" && i + 1 < argc) {
      max_consecutive_writes = std::stoi(argv[++i]);
    } else if (arg == "--help" || arg == "-h") {
      PrintUsage(argv[0]);
      return 0;
    } else {
      std::cerr << "Unknown argument: " << arg << "\n";
      PrintUsage(argv[0]);
      return 2;
    }
  }

  muon::hal::MbusdConfig mcfg{};
  mcfg.max_consecutive_writes = max_consecutive_writes;

  if (!config_path.empty()) {
    if (bus_id.empty()) {
      std::cerr << "--bus <bus_id> is required when --config is specified\n";
      return 2;
    }
    muon::hal::DeviceMap dmap{};
    std::string err;
    if (!muon::hal::LoadDeviceMapFromTomlFile(config_path, dmap, err)) {
      std::cerr << "Failed to load device map: " << err << "\n";
      return 1;
    }
    const auto* bus = dmap.FindBus(bus_id);
    if (bus == nullptr) {
      std::cerr << "Bus '" << bus_id << "' not found in " << config_path << "\n";
      return 1;
    }
    mcfg.upstream_uri = bus->uri;
    mcfg.command_delay_ms = bus->command_delay_ms;
    mcfg.timeout_ms = bus->timeout_ms;

    const std::string chosen_listen = !listen_spec.empty() ? listen_spec : bus->mux_listen_uri;
    if (chosen_listen.empty()) {
      std::cerr << "Bus '" << bus_id << "' has no mux_listen_uri and --listen was not passed\n";
      return 1;
    }
    if (!ParseListenAuthority(chosen_listen, mcfg.listen_host, mcfg.listen_port, err)) {
      std::cerr << err << "\n";
      return 1;
    }
  } else {
    if (listen_spec.empty() || upstream_uri.empty()) {
      PrintUsage(argv[0]);
      return 2;
    }
    std::string err;
    if (!ParseListenAuthority(listen_spec, mcfg.listen_host, mcfg.listen_port, err)) {
      std::cerr << err << "\n";
      return 1;
    }
    mcfg.upstream_uri = upstream_uri;
  }

  if (delay_ms >= 0) {
    mcfg.command_delay_ms = delay_ms;
  }
  if (timeout_ms >= 20) {
    mcfg.timeout_ms = timeout_ms;
  }

  std::signal(SIGINT, OnSignal);
  std::signal(SIGTERM, OnSignal);

  muon::hal::MbusdServer server(mcfg);
  std::string start_err;
  if (!server.Start(start_err)) {
    std::cerr << "muon_mbusd start failed: " << start_err << "\n";
    return 1;
  }

  std::cout << "muon_mbusd listening on " << mcfg.listen_host << ":" << server.bound_port()
            << " -> upstream " << mcfg.upstream_uri
            << " (delay_ms=" << mcfg.command_delay_ms << ")" << std::endl;

  while (!g_stop_requested.load()) {
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }

  server.Stop();
  return 0;
}
