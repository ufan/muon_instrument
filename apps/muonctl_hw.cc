#include "muonctl_hw.hh"

#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <sqlite3.h>
#include <sys/socket.h>
#include <sys/timex.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "muon/hal/device_map.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/telemetry.pb.h"

namespace muon::instrument::cli {

namespace {

namespace fs = std::filesystem;
using Json = nlohmann::json;

std::string TrimWhitespace(std::string s) {
  while (!s.empty() && std::isspace(static_cast<unsigned char>(s.back())) != 0) {
    s.pop_back();
  }
  std::size_t first = 0U;
  while (first < s.size() && std::isspace(static_cast<unsigned char>(s[first])) != 0) {
    ++first;
  }
  return first > 0U ? s.substr(first) : s;
}

std::string ToLowerStr(std::string_view sv) {
  std::string out;
  out.reserve(sv.size());
  for (char c : sv) {
    out.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
  }
  return out;
}

std::string ReadSysfsAttr(const fs::path& p) {
  std::error_code ec;
  if (!fs::is_regular_file(p, ec)) {
    return {};
  }
  std::ifstream ifs(p);
  if (!ifs) {
    return {};
  }
  std::string line;
  std::getline(ifs, line);
  return TrimWhitespace(std::move(line));
}

bool ParseTcpUriHostPort(std::string_view uri, std::string& host_out, int& port_out) {
  static constexpr std::string_view kTcp = "tcp://";
  if (uri.rfind(kTcp, 0U) != 0U) {
    return false;
  }
  std::string rest(uri.substr(kTcp.size()));
  const auto qpos = rest.find('?');
  if (qpos != std::string::npos) {
    rest.resize(qpos);
  }
  const auto cpos = rest.rfind(':');
  if (cpos == std::string::npos || cpos == 0U || cpos + 1U >= rest.size()) {
    return false;
  }
  host_out = rest.substr(0U, cpos);
  if (host_out == "*") {
    host_out = "127.0.0.1";
  }
  try {
    port_out = std::stoi(rest.substr(cpos + 1U));
    return port_out >= 1 && port_out <= 65535;
  } catch (...) {
    return false;
  }
}

bool ProbeTcpConnect(const std::string& host, int port, int timeout_ms, std::string& detail_out) {
  struct addrinfo hints {};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  struct addrinfo* res = nullptr;
  const std::string port_str = std::to_string(port);
  if (::getaddrinfo(host.c_str(), port_str.c_str(), &hints, &res) != 0 || res == nullptr) {
    detail_out = "getaddrinfo failed for " + host + ":" + port_str;
    return false;
  }

  bool ok = false;
  for (auto* ai = res; ai != nullptr; ai = ai->ai_next) {
    const int fd = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if (fd < 0) continue;
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags >= 0) {
      (void)::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }
    const int rc = ::connect(fd, ai->ai_addr, ai->ai_addrlen);
    if (rc == 0) {
      ok = true;
      ::close(fd);
      break;
    }
    if (errno == EINPROGRESS) {
      struct pollfd pfd {};
      pfd.fd = fd;
      pfd.events = POLLOUT;
      const int prc = ::poll(&pfd, 1U, std::max(30, timeout_ms));
      if (prc > 0 && (pfd.revents & POLLOUT) != 0) {
        int so_err = 0;
        socklen_t slen = sizeof(so_err);
        if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &slen) == 0 && so_err == 0) {
          ok = true;
          ::close(fd);
          break;
        }
      }
    }
    ::close(fd);
  }
  ::freeaddrinfo(res);
  detail_out = ok ? ("connected " + host + ":" + port_str)
                  : ("unreachable " + host + ":" + port_str);
  return ok;
}

std::string ExtractRtuDeviceNode(std::string_view uri) {
  static constexpr std::string_view kRtu = "rtu://";
  if (uri.rfind(kRtu, 0U) != 0U) {
    return {};
  }
  std::string rest(uri.substr(kRtu.size()));
  const auto qpos = rest.find('?');
  if (qpos != std::string::npos) {
    rest.resize(qpos);
  }
  return rest;
}

std::string DiscoverDeviceMapPath(const HwModbusOptions& opts) {
  if (!opts.device_map_path.empty()) {
    return opts.device_map_path;
  }
  if (const char* env_dm = std::getenv("MUON_DEVICE_MAP"); env_dm != nullptr && env_dm[0] != '\0') {
    return std::string(env_dm);
  }
  std::error_code ec;
  if (!opts.topology_path.empty()) {
    const fs::path sibling = fs::path(opts.topology_path).parent_path() / "device_map.toml";
    if (fs::is_regular_file(sibling, ec)) {
      return sibling.string();
    }
  }
  const std::string topo_auto = DiscoverDefaultTopologyPath();
  if (!topo_auto.empty()) {
    const fs::path sibling = fs::path(topo_auto).parent_path() / "device_map.toml";
    if (fs::is_regular_file(sibling, ec)) {
      return sibling.string();
    }
  }
  if (fs::is_regular_file("./device_map.toml", ec)) {
    return "./device_map.toml";
  }
  if (fs::is_regular_file("/etc/muon/device_map.toml", ec)) {
    return "/etc/muon/device_map.toml";
  }
  return {};
}

}  // namespace

// ============================================================================
// 1. muonctl hw usb
// ============================================================================

Json InspectHwUsb(const HwUsbOptions& opts) {
  Json devices = Json::array();
  bool any_degraded = false;
  std::error_code ec;
  const fs::path root(opts.sysfs_root);

  if (fs::is_directory(root, ec)) {
    std::vector<fs::path> entries;
    for (const auto& entry : fs::directory_iterator(root, ec)) {
      entries.push_back(entry.path());
    }
    std::sort(entries.begin(), entries.end());

    for (const auto& dpath : entries) {
      const std::string vid = ToLowerStr(ReadSysfsAttr(dpath / "idVendor"));
      const std::string pid = ToLowerStr(ReadSysfsAttr(dpath / "idProduct"));
      if (vid != "04b4" || (pid != "00f1" && pid != "00f3")) {
        continue;
      }

      const std::string bus_s = ReadSysfsAttr(dpath / "busnum");
      const std::string dev_s = ReadSysfsAttr(dpath / "devnum");
      const std::string spd_s = ReadSysfsAttr(dpath / "speed");
      const std::string prod = ReadSysfsAttr(dpath / "product");
      const std::string mfg = ReadSysfsAttr(dpath / "manufacturer");
      const std::string ser = ReadSysfsAttr(dpath / "serial");

      int busnum = 0;
      int devnum = 0;
      double speed_mbps = 0.0;
      try {
        if (!bus_s.empty()) busnum = std::stoi(bus_s);
      } catch (...) {
      }
      try {
        if (!dev_s.empty()) devnum = std::stoi(dev_s);
      } catch (...) {
      }
      try {
        if (!spd_s.empty()) speed_mbps = std::stod(spd_s);
      } catch (...) {
      }

      std::string driver = "unbound";
      const fs::path drv_link = dpath / "driver";
      if (fs::is_symlink(drv_link, ec)) {
        const fs::path target = fs::read_symlink(drv_link, ec);
        if (!ec && !target.empty()) {
          driver = target.filename().string();
        }
      }

      std::ostringstream devnode_ss;
      devnode_ss << opts.devbus_root << "/" << std::setw(3) << std::setfill('0') << busnum << "/"
                 << std::setw(3) << std::setfill('0') << devnum;
      const std::string devnode = devnode_ss.str();
      std::string perms = "missing";
      if (fs::exists(devnode, ec)) {
        if (::access(devnode.c_str(), R_OK | W_OK) == 0) {
          perms = "rw";
        } else if (::access(devnode.c_str(), R_OK) == 0) {
          perms = "ro_no_write";
        } else {
          perms = "permission_denied";
        }
      }

      bool degraded = false;
      std::string link_label;
      if (speed_mbps >= 10000.0) {
        link_label = "10000 Mbps SuperSpeedPlus Gen2";
      } else if (speed_mbps >= 5000.0) {
        link_label = "5000 Mbps SuperSpeed Gen1";
      } else if (std::abs(speed_mbps - 480.0) < 1.0) {
        link_label = "480 Mbps USB2 DEGRADED";
        degraded = true;
      } else if (speed_mbps > 0.0) {
        link_label = spd_s + " Mbps USB1.x DEGRADED";
        degraded = true;
      } else {
        link_label = "unknown speed";
        degraded = true;
      }
      if (degraded) {
        any_degraded = true;
      }

      devices.push_back({
          {"sysfs_name", dpath.filename().string()},
          {"vid_pid", vid + ":" + pid},
          {"fx3_role", (pid == "00f3") ? "bootloader" : "streamer_firmware"},
          {"busnum", busnum},
          {"devnum", devnum},
          {"devnode", devnode},
          {"speed_mbps", speed_mbps},
          {"negotiated_speed", link_label},
          {"degraded", degraded},
          {"driver", driver},
          {"permissions", perms},
          {"manufacturer", mfg},
          {"product", prod},
          {"serial", ser},
      });
    }
  }

  std::string status = "NO_FX3_DEVICE";
  if (!devices.empty()) {
    status = any_degraded ? "DEGRADED_USB2" : "OK_SUPERSPEED";
  }
  return Json{
      {"sysfs_root", opts.sysfs_root},
      {"status", status},
      {"fx3_count", devices.size()},
      {"degraded", any_degraded},
      {"devices", std::move(devices)},
  };
}

std::string FormatHwUsbHuman(const Json& report) {
  std::ostringstream oss;
  oss << "USB / Cypress FX3 Ground-Truth (" << report.value("sysfs_root", "") << "): "
      << report.value("status", "UNKNOWN") << " [fx3_count=" << report.value("fx3_count", 0)
      << "]\n";
  if (!report.contains("devices") || report["devices"].empty()) {
    oss << "  (no Cypress FX3 04b4:00f1 / 04b4:00f3 devices detected)\n";
    return oss.str();
  }
  for (const auto& d : report["devices"]) {
    oss << "  - " << d.value("sysfs_name", "?") << " [" << d.value("vid_pid", "") << " "
        << d.value("fx3_role", "") << "] bus=" << d.value("busnum", 0)
        << " dev=" << d.value("devnum", 0) << " speed=\"" << d.value("negotiated_speed", "")
        << "\" driver=" << d.value("driver", "") << " perms=" << d.value("permissions", "")
        << " node=" << d.value("devnode", "") << "\n";
  }
  return oss.str();
}

// ============================================================================
// 2. muonctl hw modbus
// ============================================================================

Json InspectHwModbus(const HwModbusOptions& opts) {
  const std::string dm_path = DiscoverDeviceMapPath(opts);
  if (dm_path.empty()) {
    return Json{
        {"ok", false},
        {"status", "NO_DEVICE_MAP"},
        {"detail", "No device_map.toml discovered (pass --device-map <path>)"},
        {"buses", Json::array()},
        {"probes", Json::array()},
    };
  }

  muon::hal::DeviceMap dmap{};
  std::string load_err;
  if (!muon::hal::LoadDeviceMapFromTomlFile(dm_path, dmap, load_err)) {
    return Json{
        {"ok", false},
        {"device_map_path", dm_path},
        {"status", "INVALID_DEVICE_MAP"},
        {"detail", load_err},
        {"buses", Json::array()},
        {"probes", Json::array()},
    };
  }

  Json buses_arr = Json::array();
  std::map<std::string, std::string> probeable_uri_by_bus;

  for (const auto& [bus_id, bc] : dmap.buses) {
    if (!opts.filter_bus_id.empty() && bus_id != opts.filter_bus_id) {
      continue;
    }
    std::string mode = "unknown";
    bool reachable = false;
    std::string detail;
    std::string safe_client_uri;

    if (bc.shared && !bc.mux_listen_uri.empty()) {
      mode = "mbusd_tcp_mux";
      std::string host;
      int port = 0;
      if (ParseTcpUriHostPort(bc.mux_listen_uri, host, port)) {
        reachable = ProbeTcpConnect(host, port, opts.timeout_ms, detail);
        if (reachable) {
          safe_client_uri = bc.mux_listen_uri;
        }
      } else {
        detail = "invalid mux_listen_uri: " + bc.mux_listen_uri;
      }
    } else if (bc.uri.rfind("tcp://", 0U) == 0U) {
      mode = "direct_tcp_gateway";
      std::string host;
      int port = 0;
      if (ParseTcpUriHostPort(bc.uri, host, port)) {
        reachable = ProbeTcpConnect(host, port, opts.timeout_ms, detail);
        if (reachable) {
          safe_client_uri = bc.uri;
        }
      } else {
        detail = "invalid tcp uri: " + bc.uri;
      }
    } else if (bc.uri.rfind("sim://", 0U) == 0U) {
      mode = "sim_bus";
      reachable = true;
      detail = "in-memory SimModbusBus";
      safe_client_uri = bc.uri;
    } else if (bc.uri.rfind("rtu://", 0U) == 0U) {
      const std::string tty_node = ExtractRtuDeviceNode(bc.uri);
      std::error_code ec;
      const bool dev_exists = !tty_node.empty() && fs::exists(tty_node, ec);
      if (opts.direct_maintenance) {
        mode = "direct_rtu_maintenance";
        reachable = dev_exists && (::access(tty_node.c_str(), R_OK | W_OK) == 0);
        detail = reachable ? ("maintenance direct RTU enabled on " + tty_node)
                           : ("UART device unavailable or no rw permission: " + tty_node);
        if (reachable) {
          safe_client_uri = bc.uri;
        }
      } else {
        mode = "rtu_guarded_skip";
        reachable = dev_exists;
        detail = (dev_exists ? ("UART node exists (" + tty_node + "); ")
                             : ("UART node absent (" + tty_node + "); ")) +
                 "direct open skipped to prevent collision on live serial bus "
                 "(use muon-mbusd mux_listen_uri or pass --direct-maintenance when stopped)";
      }
    } else {
      detail = "unprobed scheme: " + bc.uri;
    }

    if (!safe_client_uri.empty()) {
      probeable_uri_by_bus[bus_id] = safe_client_uri;
    }

    Json mapped_devs = Json::array();
    for (const auto& d : dmap.devices) {
      if (d.bus_id == bus_id) {
        mapped_devs.push_back({
            {"component_id", d.component_id},
            {"domain_instance", d.domain_instance},
            {"unit_id", d.unit_id},
            {"driver_model", d.driver_model},
        });
      }
    }

    buses_arr.push_back({
        {"bus_id", bus_id},
        {"uri", bc.uri},
        {"shared", bc.shared},
        {"mux_listen_uri", bc.mux_listen_uri},
        {"access_mode", mode},
        {"reachable", reachable},
        {"detail", detail},
        {"devices", std::move(mapped_devs)},
    });
  }

  Json probes_arr = Json::array();
  const bool want_probe = opts.probe_registers || (opts.explicit_unit_id > 0);
  if (want_probe) {
    struct ProbeTarget {
      std::string bus_id;
      std::string component_id;
      std::uint8_t unit_id;
      bool use_input_regs;
      std::uint16_t reg_addr;
    };
    std::vector<ProbeTarget> targets;
    if (opts.explicit_unit_id > 0) {
      std::string chosen_bus = opts.filter_bus_id;
      std::string chosen_driver;
      if (chosen_bus.empty()) {
        for (const auto& d : dmap.devices) {
          if (d.unit_id == static_cast<std::uint8_t>(opts.explicit_unit_id)) {
            chosen_bus = d.bus_id;
            chosen_driver = d.driver_model;
            break;
          }
        }
        if (chosen_bus.empty() && !dmap.buses.empty()) {
          chosen_bus = dmap.buses.begin()->first;
        }
      } else {
        for (const auto& d : dmap.devices) {
          if (d.bus_id == chosen_bus &&
              d.unit_id == static_cast<std::uint8_t>(opts.explicit_unit_id)) {
            chosen_driver = d.driver_model;
            break;
          }
        }
      }
      const bool use_fc04 = opts.explicit_register_bank
                                ? opts.read_input_regs
                                : (opts.read_input_regs || chosen_driver == "gen1_gas_usrio");
      targets.push_back({chosen_bus, "manual_unit_" + std::to_string(opts.explicit_unit_id),
                         static_cast<std::uint8_t>(opts.explicit_unit_id), use_fc04, opts.reg_addr});
    } else {
      for (const auto& d : dmap.devices) {
        if (!opts.filter_bus_id.empty() && d.bus_id != opts.filter_bus_id) continue;
        // USR-IO424T (`gen1_gas_usrio`) exposes analog channels in FC04 input registers 0..3
        // and throws Illegal data address on FC03 holding register 0 (verified on shentie-device-4).
        const bool use_fc04 = opts.explicit_register_bank
                                  ? opts.read_input_regs
                                  : (opts.read_input_regs || d.driver_model == "gen1_gas_usrio");
        targets.push_back({d.bus_id, d.component_id, d.unit_id, use_fc04, opts.reg_addr});
      }
    }

    for (const auto& t : targets) {
      const auto uri_it = probeable_uri_by_bus.find(t.bus_id);
      if (uri_it == probeable_uri_by_bus.end()) {
        probes_arr.push_back({
            {"bus_id", t.bus_id},
            {"component_id", t.component_id},
            {"unit_id", t.unit_id},
            {"ok", false},
            {"skipped", true},
            {"detail", "bus not safely probeable without mux_listen_uri or --direct-maintenance"},
        });
        continue;
      }

      auto cli = muon::hal::MakeModbusClient(uri_it->second, opts.timeout_ms);
      std::string cerr;
      if (!cli || !cli->Connect(cerr)) {
        probes_arr.push_back({
            {"bus_id", t.bus_id},
            {"component_id", t.component_id},
            {"unit_id", t.unit_id},
            {"client_uri", uri_it->second},
            {"ok", false},
            {"skipped", false},
            {"detail", "Connect failed: " + cerr},
        });
        continue;
      }

      const std::uint16_t cnt = std::clamp<std::uint16_t>(opts.reg_count, 1U, 32U);
      std::vector<std::uint16_t> regs;
      std::string rerr;
      const bool rok =
          t.use_input_regs ? cli->ReadInputRegisters(t.unit_id, t.reg_addr, cnt, regs, rerr)
                           : cli->ReadHoldingRegisters(t.unit_id, t.reg_addr, cnt, regs, rerr);
      cli->Close();

      probes_arr.push_back({
          {"bus_id", t.bus_id},
          {"component_id", t.component_id},
          {"unit_id", t.unit_id},
          {"client_uri", uri_it->second},
          {"register_bank", t.use_input_regs ? "input" : "holding"},
          {"addr", t.reg_addr},
          {"count", cnt},
          {"ok", rok},
          {"skipped", false},
          {"registers", regs},
          {"detail", rok ? "read_ok" : rerr},
      });
    }
  }

  return Json{
      {"ok", true},
      {"device_map_path", dm_path},
      {"machine_id", dmap.machine_id},
      {"direct_maintenance", opts.direct_maintenance},
      {"bus_count", buses_arr.size()},
      {"buses", std::move(buses_arr)},
      {"probes", std::move(probes_arr)},
  };
}

std::string FormatHwModbusHuman(const Json& report) {
  std::ostringstream oss;
  if (!report.value("ok", false)) {
    oss << "Modbus Ground-Truth: " << report.value("status", "ERROR") << " ("
        << report.value("detail", "") << ")\n";
    return oss.str();
  }
  oss << "Modbus Ground-Truth (" << report.value("device_map_path", "")
      << ", machine=" << report.value("machine_id", "") << "):\n";
  for (const auto& b : report["buses"]) {
    oss << "  - Bus " << b.value("bus_id", "") << " [" << b.value("access_mode", "")
        << "] reachable=" << (b.value("reachable", false) ? "yes" : "no")
        << " uri=" << b.value("uri", "");
    if (!b.value("mux_listen_uri", "").empty()) {
      oss << " mux=" << b.value("mux_listen_uri", "");
    }
    oss << " (" << b.value("detail", "") << ")\n";
  }
  if (report.contains("probes") && !report["probes"].empty()) {
    oss << "  Read-Only Slave Register Probes:\n";
    for (const auto& p : report["probes"]) {
      oss << "    * " << p.value("component_id", "") << " (bus=" << p.value("bus_id", "")
          << " uid=" << p.value("unit_id", 0) << "): ";
      if (p.value("ok", false)) {
        oss << "OK [";
        const auto& regs = p["registers"];
        for (std::size_t i = 0; i < regs.size(); ++i) {
          if (i > 0U) oss << ", ";
          oss << "0x" << std::hex << std::uppercase << std::setw(4) << std::setfill('0')
              << regs[i].get<unsigned>() << std::dec << std::nouppercase;
        }
        oss << "]\n";
      } else {
        oss << (p.value("skipped", false) ? "SKIPPED (" : "FAIL (") << p.value("detail", "")
            << ")\n";
      }
    }
  }
  return oss.str();
}

// ============================================================================
// 3. muonctl hw ipc
// ============================================================================

Json InspectHwIpc(muon::backbone::BackboneContext& ctx,
                  const MuonctlResolvedTopology& topo,
                  const HwIpcOptions& opts) {
  struct EpEntry {
    std::string role;
    std::string kind;  // "rpc" | "state"
    std::string service_probe;
    std::string uri;
  };
  std::vector<EpEntry> list = {
      {"station_rpc", "rpc", "instrument", topo.station_rpc},
      {"station_state", "state", "", topo.station_state},
      {"daq_rpc", "rpc", "daq", topo.daq_rpc},
      {"daq_state", "state", "", topo.daq_state},
      {"pipe_rpc", "rpc", "pipeline", topo.pipe_rpc},
      {"pipe_state", "state", "", topo.pipe_state},
  };
  std::set<std::string> seen_roles;
  for (const auto& e : list) seen_roles.insert(e.role + "|" + e.uri);
  for (const auto& [svc, ep] : topo.service_rpc_map) {
    if (ep.empty() || ep == "none") continue;
    const std::string key = "rpc:" + svc + "|" + ep;
    if (seen_roles.insert(key).second && ep != topo.station_rpc && ep != topo.daq_rpc &&
        ep != topo.pipe_rpc) {
      list.push_back({"rpc:" + svc, "rpc", svc, ep});
    }
  }

  Json eps_json = Json::array();
  int live_count = 0;
  std::error_code ec;

  for (const auto& item : list) {
    if (item.uri.empty() || item.uri == "none") continue;
    std::string transport = "other";
    bool socket_exists = false;
    bool transport_reachable = false;
    bool zmq_alive = false;
    std::string perms = "-";
    std::string detail;

    if (item.uri.rfind("ipc://", 0U) == 0U) {
      transport = "ipc_uds";
      const std::string spath = item.uri.substr(6U);
      socket_exists = fs::exists(spath, ec);
      const bool is_sock = socket_exists && fs::is_socket(spath, ec);
      if (socket_exists) {
        perms = (::access(spath.c_str(), R_OK | W_OK) == 0) ? "rw" : "denied";
      }
      transport_reachable = is_sock && (perms == "rw");
      detail = is_sock ? ("uds_socket_present (" + spath + ")")
                       : ("uds_socket_absent (" + spath + ")");
    } else if (item.uri.rfind("tcp://", 0U) == 0U) {
      transport = "tcp";
      std::string host;
      int port = 0;
      if (ParseTcpUriHostPort(item.uri, host, port)) {
        transport_reachable = ProbeTcpConnect(host, port, opts.timeout_ms, detail);
        socket_exists = transport_reachable;
      } else {
        detail = "invalid tcp endpoint";
      }
    } else if (item.uri.rfind("inproc://", 0U) == 0U) {
      transport = "inproc";
      socket_exists = true;
      transport_reachable = true;
      detail = "in-process ZMQ endpoint";
    }

    if (opts.probe_zmq_rpc && item.kind == "rpc" && transport_reachable &&
        !item.service_probe.empty()) {
      muon::backbone::ControlClient cli(ctx, item.uri);
      muon::backbone::ControlCallOptions ropts{};
      ropts.timeout = std::chrono::milliseconds(std::clamp(opts.timeout_ms, 80, 600));
      muon::v1::GetStatusRequest req;
      req.set_request_id("hw-ipc-probe");
      std::string req_bytes;
      (void)req.SerializeToString(&req_bytes);
      const auto r = cli.call_raw(item.service_probe, "GetStatus", req_bytes, ropts);
      cli.stop();
      zmq_alive = r.status.ok;
      if (zmq_alive) {
        detail += " [zmq_rpc_ok]";
      }
    } else if (item.kind == "state" && transport_reachable) {
      zmq_alive = true;
    }

    if (transport_reachable) {
      ++live_count;
    }

    eps_json.push_back({
        {"role", item.role},
        {"kind", item.kind},
        {"uri", item.uri},
        {"transport", transport},
        {"socket_exists", socket_exists},
        {"reachable", transport_reachable},
        {"zmq_alive", zmq_alive},
        {"permissions", perms},
        {"detail", detail},
    });
  }

  return Json{
      {"topology_loaded", topo.topology_loaded},
      {"topology_path", topo.topology_path},
      {"endpoint_count", eps_json.size()},
      {"reachable_count", live_count},
      {"endpoints", std::move(eps_json)},
  };
}

std::string FormatHwIpcHuman(const Json& report) {
  std::ostringstream oss;
  oss << "Backbone IPC / ZMQ Endpoint Ground-Truth (topology="
      << (report.value("topology_path", "").empty() ? "defaults"
                                                    : report.value("topology_path", ""))
      << ", reachable=" << report.value("reachable_count", 0) << "/"
      << report.value("endpoint_count", 0) << "):\n";
  for (const auto& e : report["endpoints"]) {
    oss << "  - " << std::left << std::setw(16) << e.value("role", "") << " "
        << std::setw(10) << (e.value("reachable", false) ? "REACHABLE" : "OFFLINE")
        << " zmq=" << (e.value("zmq_alive", false) ? "alive " : "no    ") << " "
        << e.value("uri", "") << " (" << e.value("detail", "") << ")\n";
  }
  return oss.str();
}

// ============================================================================
// 4. muonctl hw sqlite
// ============================================================================

Json InspectHwSqlite(const HwSqliteOptions& opts, bool* all_ok_out) {
  std::vector<std::string> paths = opts.db_paths;
  std::error_code ec;
  if (paths.empty()) {
    for (const char* def_p : {
             "/tmp/muon_stationd/telem_spool.sqlite",
             "/tmp/muon_stationd/conditions/conditions.db",
             "/tmp/muon_stationd/regime/regime.db",
         }) {
      if (fs::is_regular_file(def_p, ec)) {
        paths.emplace_back(def_p);
      }
    }
  }

  Json dbs = Json::array();
  bool all_ok = true;

  for (const auto& p : paths) {
    const fs::path fpath(p);
    if (!fs::is_regular_file(fpath, ec)) {
      all_ok = false;
      dbs.push_back({
          {"path", p},
          {"ok", false},
          {"quick_check", "FILE_NOT_FOUND"},
          {"detail", "SQLite database file does not exist"},
      });
      continue;
    }

    ::sqlite3* db = nullptr;
    const int orc = ::sqlite3_open_v2(p.c_str(), &db, SQLITE_OPEN_READONLY, nullptr);
    if (orc != SQLITE_OK || db == nullptr) {
      all_ok = false;
      const std::string emsg = db != nullptr ? ::sqlite3_errmsg(db) : "sqlite3_open_v2 failed";
      if (db != nullptr) ::sqlite3_close(db);
      dbs.push_back({
          {"path", p},
          {"ok", false},
          {"quick_check", "OPEN_FAILED"},
          {"detail", emsg},
      });
      continue;
    }
    ::sqlite3_busy_timeout(db, 500);

    auto query_single_text = [&](const char* sql) -> std::string {
      ::sqlite3_stmt* st = nullptr;
      std::string val;
      if (::sqlite3_prepare_v2(db, sql, -1, &st, nullptr) == SQLITE_OK && st != nullptr) {
        if (::sqlite3_step(st) == SQLITE_ROW) {
          const unsigned char* txt = ::sqlite3_column_text(st, 0);
          if (txt != nullptr) {
            val = reinterpret_cast<const char*>(txt);
          }
        }
      }
      if (st != nullptr) ::sqlite3_finalize(st);
      return val;
    };

    const std::string quick_chk = query_single_text("PRAGMA quick_check;");
    const std::string journal_mode = query_single_text("PRAGMA journal_mode;");

    std::vector<std::string> tables;
    {
      ::sqlite3_stmt* st = nullptr;
      if (::sqlite3_prepare_v2(
              db,
              "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' "
              "ORDER BY name;",
              -1, &st, nullptr) == SQLITE_OK &&
          st != nullptr) {
        while (::sqlite3_step(st) == SQLITE_ROW) {
          const unsigned char* t = ::sqlite3_column_text(st, 0);
          if (t != nullptr) tables.emplace_back(reinterpret_cast<const char*>(t));
        }
      }
      if (st != nullptr) ::sqlite3_finalize(st);
    }

    Json table_counts = Json::object();
    for (const auto& tname : tables) {
      std::string escaped;
      for (char ch : tname) {
        if (ch == '"') escaped += "\"\"";
        else escaped.push_back(ch);
      }
      const std::string csql = "SELECT COUNT(*) FROM \"" + escaped + "\";";
      ::sqlite3_stmt* st = nullptr;
      std::int64_t cnt = 0;
      if (::sqlite3_prepare_v2(db, csql.c_str(), -1, &st, nullptr) == SQLITE_OK && st != nullptr) {
        if (::sqlite3_step(st) == SQLITE_ROW) {
          cnt = ::sqlite3_column_int64(st, 0);
        }
      }
      if (st != nullptr) ::sqlite3_finalize(st);
      table_counts[tname] = cnt;
    }

    ::sqlite3_close(db);

    const std::uint64_t db_bytes = fs::file_size(fpath, ec);
    const fs::path wal_path(p + "-wal");
    const fs::path shm_path(p + "-shm");
    const bool wal_exists = fs::is_regular_file(wal_path, ec);
    const std::uint64_t wal_bytes = wal_exists ? fs::file_size(wal_path, ec) : 0ULL;
    const std::uint64_t shm_bytes =
        fs::is_regular_file(shm_path, ec) ? fs::file_size(shm_path, ec) : 0ULL;

    const bool qc_ok = (ToLowerStr(quick_chk) == "ok");
    if (!qc_ok) {
      all_ok = false;
    }

    dbs.push_back({
        {"path", p},
        {"ok", qc_ok},
        {"readonly_open", true},
        {"quick_check", quick_chk},
        {"journal_mode", journal_mode},
        {"db_size_bytes", db_bytes},
        {"wal_present", wal_exists},
        {"wal_size_bytes", wal_bytes},
        {"shm_size_bytes", shm_bytes},
        {"table_count", tables.size()},
        {"table_rows", std::move(table_counts)},
    });
  }

  if (all_ok_out != nullptr) {
    *all_ok_out = all_ok;
  }
  return Json{
      {"ok", all_ok},
      {"database_count", dbs.size()},
      {"databases", std::move(dbs)},
  };
}

std::string FormatHwSqliteHuman(const Json& report) {
  std::ostringstream oss;
  oss << "SQLite Read-Only Health & WAL Inspection (databases="
      << report.value("database_count", 0) << "):\n";
  if (!report.contains("databases") || report["databases"].empty()) {
    oss << "  (no SQLite databases specified or found in default spool locations)\n";
    return oss.str();
  }
  for (const auto& d : report["databases"]) {
    oss << "  - " << d.value("path", "") << ": quick_check=" << d.value("quick_check", "")
        << " journal=" << d.value("journal_mode", "")
        << " size=" << d.value("db_size_bytes", 0ULL)
        << "B wal=" << d.value("wal_size_bytes", 0ULL) << "B";
    if (d.contains("table_rows") && d["table_rows"].is_object()) {
      oss << " tables={";
      bool first = true;
      for (auto it = d["table_rows"].begin(); it != d["table_rows"].end(); ++it) {
        if (!first) oss << ", ";
        first = false;
        oss << it.key() << ":" << it.value().get<std::int64_t>();
      }
      oss << "}";
    }
    oss << "\n";
  }
  return oss.str();
}

// ============================================================================
// 5. muonctl hw clock
// ============================================================================

Json InspectHwClock() {
  struct timespec ts_real {};
  struct timespec ts_mono {};
  (void)::clock_gettime(CLOCK_REALTIME, &ts_real);
  (void)::clock_gettime(CLOCK_MONOTONIC, &ts_mono);

  const std::uint64_t utc_ns = static_cast<std::uint64_t>(ts_real.tv_sec) * 1000000000ULL +
                               static_cast<std::uint64_t>(ts_real.tv_nsec);
  const std::uint64_t mono_ns = static_cast<std::uint64_t>(ts_mono.tv_sec) * 1000000000ULL +
                                static_cast<std::uint64_t>(ts_mono.tv_nsec);

  struct tm utc_tm {};
  ::gmtime_r(&ts_real.tv_sec, &utc_tm);
  char iso_buf[64]{};
  std::snprintf(iso_buf, sizeof(iso_buf), "%04d-%02d-%02dT%02d:%02d:%02d.%03ldZ",
                utc_tm.tm_year + 1900, utc_tm.tm_mon + 1, utc_tm.tm_mday, utc_tm.tm_hour,
                utc_tm.tm_min, utc_tm.tm_sec, ts_real.tv_nsec / 1000000L);

  struct timex tx {};
  tx.modes = 0;  // Read-only kernel clock state query!
  const int arc = ::adjtimex(&tx);

  const bool unsync_flag = (arc < 0) || (arc == TIME_ERROR) || ((tx.status & STA_UNSYNC) != 0);
  const std::string sync_state = unsync_flag ? "unsynchronized" : "synchronized";
  const std::int64_t est_error_us = static_cast<std::int64_t>(tx.esterror);
  const std::int64_t max_error_us = static_cast<std::int64_t>(tx.maxerror);
  const double offset_us = ((tx.status & STA_NANO) != 0)
                               ? (static_cast<double>(tx.offset) / 1000.0)
                               : static_cast<double>(tx.offset);
  const double freq_ppm = static_cast<double>(tx.freq) / 65536.0;

  return Json{
      {"sync_state", sync_state},
      {"synchronized", !unsync_flag},
      {"adjtimex_rc", arc},
      {"status_flags", tx.status},
      {"est_error_us", est_error_us},
      {"max_error_us", max_error_us},
      {"offset_us", offset_us},
      {"freq_ppm", freq_ppm},
      {"utc_iso8601", std::string(iso_buf)},
      {"utc_ns", utc_ns},
      {"mono_ns", mono_ns},
  };
}

std::string FormatHwClockHuman(const Json& report) {
  std::ostringstream oss;
  oss << "System & Kernel Clock Ground-Truth (adjtimex):\n"
      << "  UTC         : " << report.value("utc_iso8601", "")
      << " (mono_ns=" << report.value("mono_ns", 0ULL) << ")\n"
      << "  Sync State  : " << report.value("sync_state", "unknown") << "\n"
      << "  Est. Error  : " << report.value("est_error_us", std::int64_t{0}) << " us"
      << " (max_error=" << report.value("max_error_us", std::int64_t{0}) << " us, offset="
      << std::fixed << std::setprecision(1) << report.value("offset_us", 0.0) << " us, freq="
      << std::setprecision(3) << report.value("freq_ppm", 0.0) << " ppm)\n";
  return oss.str();
}

}  // namespace muon::instrument::cli
