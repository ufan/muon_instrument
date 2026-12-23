#include "muon/hal/device_map.hh"

#include <set>
#include <string>
#include <utility>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <nlohmann/json.hpp>
#include <toml.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::hal {

namespace {

using Json = nlohmann::json;

bool HasValidBusScheme(std::string_view uri) {
  constexpr std::string_view kSchemes[] = {
      "rtu://",
      "rtu-tcp://",
      "tcp://",
      "canfd://",
      "scpi://",
      "sim://",
      "replay://",
  };
  for (const auto scheme : kSchemes) {
    if (uri.size() > scheme.size() && uri.substr(0, scheme.size()) == scheme) {
      return true;
    }
  }
  return false;
}

bool HasValidTransportName(std::string_view transport) {
  constexpr std::string_view kTransports[] = {
      "modbus_rtu",
      "modbus_tcp",
      "canfd",
      "scpi",
      "sim",
      "replay",
  };
  for (const auto t : kTransports) {
    if (transport == t) {
      return true;
    }
  }
  return false;
}

bool HasTcpScheme(std::string_view uri) {
  constexpr std::string_view kTcp = "tcp://";
  return uri.size() > kTcp.size() && uri.substr(0, kTcp.size()) == kTcp;
}

Json TomlNodeToJson(const toml::node& node);

Json TomlTableToJson(const toml::table& tbl) {
  Json obj = Json::object();
  for (const auto& [k, v] : tbl) {
    obj[std::string(k.str())] = TomlNodeToJson(v);
  }
  return obj;
}

Json TomlArrayToJson(const toml::array& arr) {
  Json out = Json::array();
  for (const auto& elem : arr) {
    out.push_back(TomlNodeToJson(elem));
  }
  return out;
}

Json TomlNodeToJson(const toml::node& node) {
  if (const auto* tbl = node.as_table()) {
    return TomlTableToJson(*tbl);
  }
  if (const auto* arr = node.as_array()) {
    return TomlArrayToJson(*arr);
  }
  if (const auto* s = node.as_string()) {
    return Json(s->get());
  }
  if (const auto* i = node.as_integer()) {
    return Json(static_cast<std::int64_t>(i->get()));
  }
  if (const auto* f = node.as_floating_point()) {
    return Json(f->get());
  }
  if (const auto* b = node.as_boolean()) {
    return Json(b->get());
  }
  return Json(nullptr);
}

bool IsKnownV1DeviceKey(std::string_view key) {
  constexpr std::string_view kKnown[] = {
      "component_id",
      "domain_instance",
      "bus_id",
      "unit_id",
      "driver_model",
      "velocity_scale",
      "flow_out_gas_factor",
      "pressure_sensor_installed",
      "pose_axis_map",
      "pose_axis_sign",
      "pose_mount_rpy_deg",
      "pose_ref_roll_deg",
      "pose_ref_pitch_deg",
      "pose_tilt_warn_deg",
  };
  for (const auto k : kKnown) {
    if (key == k) {
      return true;
    }
  }
  return false;
}

bool ParseBusesJson(const Json& j, DeviceMap& parsed, std::string& error_out) {
  if (!j.contains("buses") || !j["buses"].is_object() || j["buses"].empty()) {
    error_out = "device_map must contain at least one bus in buses";
    return false;
  }
  for (auto it = j["buses"].begin(); it != j["buses"].end(); ++it) {
    const std::string& bus_id = it.key();
    const Json& bj = it.value();
    if (bus_id.empty() || !bj.is_object()) {
      error_out = "invalid bus definition for '" + bus_id + "'";
      return false;
    }
    BusConfig bc{};
    bc.bus_id = bus_id;
    if (bj.contains("transport")) {
      if (!bj["transport"].is_string() || !HasValidTransportName(bj["transport"].get<std::string>())) {
        error_out = "bus '" + bus_id + "' has invalid transport";
        return false;
      }
      bc.transport = bj["transport"].get<std::string>();
    }
    if (!bj.contains("uri") || !bj["uri"].is_string()) {
      error_out = "bus '" + bus_id + "' missing string uri";
      return false;
    }
    bc.uri = bj["uri"].get<std::string>();
    if (!HasValidBusScheme(bc.uri)) {
      error_out = "bus '" + bus_id + "' has unsupported uri scheme: " + bc.uri;
      return false;
    }
    if (bj.contains("shared")) {
      if (!bj["shared"].is_boolean()) {
        error_out = "bus '" + bus_id + "' shared must be boolean";
        return false;
      }
      bc.shared = bj["shared"].get<bool>();
    }
    if (bj.contains("mux_listen_uri")) {
      if (!bj["mux_listen_uri"].is_string()) {
        error_out = "bus '" + bus_id + "' mux_listen_uri must be string";
        return false;
      }
      bc.mux_listen_uri = bj["mux_listen_uri"].get<std::string>();
      if (!bc.mux_listen_uri.empty() && !HasTcpScheme(bc.mux_listen_uri)) {
        error_out = "bus '" + bus_id + "' mux_listen_uri must use tcp:// scheme";
        return false;
      }
    }
    if (bj.contains("command_delay_ms")) {
      if (!bj["command_delay_ms"].is_number_integer()) {
        error_out = "bus '" + bus_id + "' command_delay_ms must be integer";
        return false;
      }
      bc.command_delay_ms = bj["command_delay_ms"].get<int>();
      if (bc.command_delay_ms < 0 || bc.command_delay_ms > 5000) {
        error_out = "bus '" + bus_id + "' command_delay_ms out of [0, 5000]";
        return false;
      }
    }
    if (bj.contains("timeout_ms")) {
      if (!bj["timeout_ms"].is_number_integer()) {
        error_out = "bus '" + bus_id + "' timeout_ms must be integer";
        return false;
      }
      bc.timeout_ms = bj["timeout_ms"].get<int>();
      if (bc.timeout_ms < 20 || bj["timeout_ms"].get<int>() > 10000) {
        error_out = "bus '" + bus_id + "' timeout_ms out of [20, 10000]";
        return false;
      }
    }
    parsed.buses.emplace(bus_id, std::move(bc));
  }
  return true;
}

bool ParseV1DevicesAndSynthesizeBindings(const Json& j, DeviceMap& parsed, std::string& error_out) {
  if (!j.contains("devices") || !j["devices"].is_array()) {
    error_out = "device_map v1 missing devices array";
    return false;
  }

  std::set<std::string> seen_components;
  std::set<std::pair<std::string, std::uint8_t>> seen_bus_units;
  std::set<std::string> seen_domains_order;
  std::vector<std::string> ordered_domains;

  for (const auto& dj : j["devices"]) {
    if (!dj.is_object()) {
      error_out = "device entry must be an object";
      return false;
    }
    for (const char* req_key :
         {"component_id", "domain_instance", "bus_id", "unit_id", "driver_model"}) {
      if (!dj.contains(req_key)) {
        error_out = std::string("device entry missing required field: ") + req_key;
        return false;
      }
    }
    if (!dj["component_id"].is_string() || !dj["domain_instance"].is_string() ||
        !dj["bus_id"].is_string() || !dj["unit_id"].is_number_integer() ||
        !dj["driver_model"].is_string()) {
      error_out = "device entry required fields have invalid types";
      return false;
    }

    DeviceBinding db{};
    db.component_id = dj["component_id"].get<std::string>();
    db.domain_instance = dj["domain_instance"].get<std::string>();
    db.bus_id = dj["bus_id"].get<std::string>();
    const int uid = dj["unit_id"].get<int>();
    db.driver_model = dj["driver_model"].get<std::string>();

    if (db.component_id.empty() || db.domain_instance.empty() || db.bus_id.empty() ||
        db.driver_model.empty()) {
      error_out = "device entry string fields must be non-empty";
      return false;
    }
    if (uid < 1 || uid > 247) {
      error_out = "device '" + db.component_id + "' unit_id out of [1, 247]";
      return false;
    }
    db.unit_id = static_cast<std::uint8_t>(uid);

    if (parsed.buses.find(db.bus_id) == parsed.buses.end()) {
      error_out = "device '" + db.component_id + "' references unknown bus_id '" + db.bus_id + "'";
      return false;
    }
    if (!seen_components.insert(db.component_id).second) {
      error_out = "duplicate component_id '" + db.component_id + "'";
      return false;
    }
    if (!seen_bus_units.insert({db.bus_id, db.unit_id}).second) {
      error_out = "duplicate unit_id " + std::to_string(uid) + " on bus '" + db.bus_id + "'";
      return false;
    }
    if (dj.contains("velocity_scale")) {
      if (!dj["velocity_scale"].is_number()) {
        error_out = "device '" + db.component_id + "' velocity_scale must be numeric";
        return false;
      }
      db.velocity_scale = dj["velocity_scale"].get<double>();
      if (db.velocity_scale <= 0.0 || db.velocity_scale > 100.0) {
        error_out = "device '" + db.component_id + "' velocity_scale out of (0, 100]";
        return false;
      }
    }
    if (dj.contains("flow_out_gas_factor")) {
      if (!dj["flow_out_gas_factor"].is_number()) {
        error_out = "device '" + db.component_id + "' flow_out_gas_factor must be numeric";
        return false;
      }
      db.flow_out_gas_factor = dj["flow_out_gas_factor"].get<double>();
      if (db.flow_out_gas_factor <= 0.0 || db.flow_out_gas_factor > 10.0) {
        error_out = "device '" + db.component_id + "' flow_out_gas_factor out of (0, 10]";
        return false;
      }
    }
    if (dj.contains("pose_axis_map")) {
      if (!dj["pose_axis_map"].is_array() || dj["pose_axis_map"].size() != 3U) {
        error_out = "device '" + db.component_id + "' pose_axis_map must be array of 3 ints";
        return false;
      }
      for (std::size_t i = 0; i < 3U; ++i) {
        if (!dj["pose_axis_map"][i].is_number_integer()) {
          error_out = "device '" + db.component_id + "' pose_axis_map elements must be integers";
          return false;
        }
        const int idx = dj["pose_axis_map"][i].get<int>();
        if (idx < 0 || idx > 2) {
          error_out = "device '" + db.component_id + "' pose_axis_map element out of [0, 2]";
          return false;
        }
        db.pose_axis_map[i] = idx;
      }
    }
    if (dj.contains("pose_axis_sign")) {
      if (!dj["pose_axis_sign"].is_array() || dj["pose_axis_sign"].size() != 3U) {
        error_out = "device '" + db.component_id + "' pose_axis_sign must be array of 3 numbers";
        return false;
      }
      for (std::size_t i = 0; i < 3U; ++i) {
        if (!dj["pose_axis_sign"][i].is_number()) {
          error_out = "device '" + db.component_id + "' pose_axis_sign elements must be numeric";
          return false;
        }
        const double s = dj["pose_axis_sign"][i].get<double>();
        if (s != 1.0 && s != -1.0) {
          error_out = "device '" + db.component_id + "' pose_axis_sign elements must be 1 or -1";
          return false;
        }
        db.pose_axis_sign[i] = s;
      }
    }
    if (dj.contains("pressure_sensor_installed")) {
      if (!dj["pressure_sensor_installed"].is_boolean()) {
        error_out = "device '" + db.component_id + "' pressure_sensor_installed must be boolean";
        return false;
      }
      db.pressure_sensor_installed = dj["pressure_sensor_installed"].get<bool>();
    }
    if (dj.contains("pose_mount_rpy_deg")) {
      if (!dj["pose_mount_rpy_deg"].is_array() || dj["pose_mount_rpy_deg"].size() != 3U) {
        error_out = "device '" + db.component_id + "' pose_mount_rpy_deg must be array of 3 numbers";
        return false;
      }
      for (std::size_t i = 0; i < 3U; ++i) {
        if (!dj["pose_mount_rpy_deg"][i].is_number()) {
          error_out = "device '" + db.component_id + "' pose_mount_rpy_deg elements must be numeric";
          return false;
        }
        db.pose_mount_rpy_deg[i] = dj["pose_mount_rpy_deg"][i].get<double>();
      }
    }
    if (dj.contains("pose_ref_roll_deg") && dj["pose_ref_roll_deg"].is_number()) {
      db.pose_ref_roll_deg = dj["pose_ref_roll_deg"].get<double>();
    }
    if (dj.contains("pose_ref_pitch_deg") && dj["pose_ref_pitch_deg"].is_number()) {
      db.pose_ref_pitch_deg = dj["pose_ref_pitch_deg"].get<double>();
    }
    if (dj.contains("pose_tilt_warn_deg")) {
      if (!dj["pose_tilt_warn_deg"].is_number() || dj["pose_tilt_warn_deg"].get<double>() <= 0.0) {
        error_out = "device '" + db.component_id + "' pose_tilt_warn_deg must be > 0";
        return false;
      }
      db.pose_tilt_warn_deg = dj["pose_tilt_warn_deg"].get<double>();
    }

    Json extras = Json::object();
    for (auto it = dj.begin(); it != dj.end(); ++it) {
      if (!IsKnownV1DeviceKey(it.key())) {
        extras[it.key()] = it.value();
      }
    }
    db.extra_params_json = extras.dump();

    if (seen_domains_order.insert(db.domain_instance).second) {
      ordered_domains.push_back(db.domain_instance);
    }
    parsed.devices.push_back(std::move(db));
  }

  // Synthesize v2 gen1_modbus bindings so DomainServiceHost uses one unified path (ADR-030 §3).
  for (const auto& dom : ordered_domains) {
    DomainBinding bnd{};
    bnd.domain_instance = dom;
    bnd.backend = "gen1_modbus";
    bnd.params_json = "{}";
    parsed.bindings.push_back(std::move(bnd));
  }
  return true;
}

bool ParseV2BoardsAndBindings(const Json& j, DeviceMap& parsed, std::string& error_out) {
  std::set<std::pair<std::string, std::uint8_t>> seen_bus_slaves;
  std::set<std::pair<std::string, std::uint32_t>> seen_bus_nodes;

  if (j.contains("boards")) {
    if (!j["boards"].is_object()) {
      error_out = "device_map v2 boards must be a table/object";
      return false;
    }
    for (auto it = j["boards"].begin(); it != j["boards"].end(); ++it) {
      const std::string& board_id = it.key();
      const Json& bj = it.value();
      if (board_id.empty() || !bj.is_object()) {
        error_out = "invalid board definition for '" + board_id + "'";
        return false;
      }
      if (!bj.contains("bus_id") || !bj["bus_id"].is_string() || bj["bus_id"].get<std::string>().empty()) {
        error_out = "board '" + board_id + "' missing non-empty bus_id";
        return false;
      }
      if (!bj.contains("model") || !bj["model"].is_string() || bj["model"].get<std::string>().empty()) {
        error_out = "board '" + board_id + "' missing non-empty model";
        return false;
      }
      if (!bj.contains("address") || !bj["address"].is_object() || bj["address"].empty()) {
        error_out = "board '" + board_id + "' missing non-empty address table";
        return false;
      }

      BoardSpec bs{};
      bs.board_id = board_id;
      bs.bus_id = bj["bus_id"].get<std::string>();
      bs.model = bj["model"].get<std::string>();
      if (parsed.buses.find(bs.bus_id) == parsed.buses.end()) {
        error_out = "board '" + board_id + "' references unknown bus_id '" + bs.bus_id + "'";
        return false;
      }

      const Json& addr = bj["address"];
      bs.address_json = addr.dump();
      if (addr.contains("slave_id") || addr.contains("unit_id")) {
        const Json& sid_j = addr.contains("slave_id") ? addr["slave_id"] : addr["unit_id"];
        if (!sid_j.is_number_integer()) {
          error_out = "board '" + board_id + "' slave_id/unit_id must be integer";
          return false;
        }
        const int sid = sid_j.get<int>();
        if (sid < 1 || sid > 247) {
          error_out = "board '" + board_id + "' slave_id out of [1, 247]";
          return false;
        }
        bs.slave_id = static_cast<std::uint8_t>(sid);
        if (!seen_bus_slaves.insert({bs.bus_id, *bs.slave_id}).second) {
          error_out = "duplicate physical board slave_id " + std::to_string(sid) +
                      " on bus '" + bs.bus_id + "'";
          return false;
        }
      }
      if (addr.contains("node_id")) {
        if (!addr["node_id"].is_number_integer()) {
          error_out = "board '" + board_id + "' node_id must be integer";
          return false;
        }
        const std::int64_t nid = addr["node_id"].get<std::int64_t>();
        if (nid < 0 || nid > 0x1FFFFFFFLL) {
          error_out = "board '" + board_id + "' node_id out of 29-bit CAN range";
          return false;
        }
        bs.node_id = static_cast<std::uint32_t>(nid);
        if (!seen_bus_nodes.insert({bs.bus_id, *bs.node_id}).second) {
          error_out = "duplicate physical board node_id " + std::to_string(nid) +
                      " on bus '" + bs.bus_id + "'";
          return false;
        }
      }
      if (addr.contains("endpoint")) {
        if (!addr["endpoint"].is_string() || addr["endpoint"].get<std::string>().empty()) {
          error_out = "board '" + board_id + "' endpoint must be non-empty string";
          return false;
        }
        bs.endpoint = addr["endpoint"].get<std::string>();
      }

      if (bj.contains("params")) {
        if (!bj["params"].is_object()) {
          error_out = "board '" + board_id + "' params must be an object";
          return false;
        }
        bs.params_json = bj["params"].dump();
      }
      parsed.boards.emplace(board_id, std::move(bs));
    }
  }

  if (!j.contains("bindings") || !j["bindings"].is_array()) {
    error_out = "device_map v2 missing bindings array";
    return false;
  }

  std::set<std::string> seen_domains;
  for (const auto& bnj : j["bindings"]) {
    if (!bnj.is_object()) {
      error_out = "binding entry must be an object";
      return false;
    }
    if (!bnj.contains("domain_instance") || !bnj["domain_instance"].is_string() ||
        bnj["domain_instance"].get<std::string>().empty()) {
      error_out = "binding entry missing non-empty domain_instance";
      return false;
    }
    if (!bnj.contains("backend") || !bnj["backend"].is_string() ||
        bnj["backend"].get<std::string>().empty()) {
      error_out = "binding entry missing non-empty backend";
      return false;
    }
    DomainBinding bnd{};
    bnd.domain_instance = bnj["domain_instance"].get<std::string>();
    bnd.backend = bnj["backend"].get<std::string>();
    if (!seen_domains.insert(bnd.domain_instance).second) {
      error_out = "duplicate binding for domain_instance '" + bnd.domain_instance + "'";
      return false;
    }
    if (bnj.contains("params")) {
      if (!bnj["params"].is_object()) {
        error_out = "binding '" + bnd.domain_instance + "' params must be an object";
        return false;
      }
      const Json& pj = bnj["params"];
      // Validate referenced board IDs if conventional board / channels[].board fields exist.
      if (pj.contains("board") && pj["board"].is_string()) {
        const std::string ref = pj["board"].get<std::string>();
        if (!ref.empty() && parsed.boards.find(ref) == parsed.boards.end()) {
          error_out = "binding '" + bnd.domain_instance + "' references unknown board '" + ref + "'";
          return false;
        }
      }
      if (pj.contains("channels") && pj["channels"].is_array()) {
        for (const auto& chj : pj["channels"]) {
          if (chj.is_object() && chj.contains("board") && chj["board"].is_string()) {
            const std::string ref = chj["board"].get<std::string>();
            if (!ref.empty() && parsed.boards.find(ref) == parsed.boards.end()) {
              error_out = "binding '" + bnd.domain_instance +
                          "' channel references unknown board '" + ref + "'";
              return false;
            }
          }
        }
      }
      bnd.params_json = pj.dump();
    }
    parsed.bindings.push_back(std::move(bnd));
  }
  return true;
}

bool ParseDeviceMapJson(const Json& j, DeviceMap& out, std::string& error_out) {
  if (!j.is_object()) {
    error_out = "device_map root must be an object";
    return false;
  }

  DeviceMap parsed{};
  if (!j.contains("schema_version") || !j["schema_version"].is_number_integer()) {
    error_out = "device_map missing integer schema_version";
    return false;
  }
  parsed.schema_version = j["schema_version"].get<int>();
  if (parsed.schema_version != 1 && parsed.schema_version != 2) {
    error_out = "unsupported device_map schema_version: " + std::to_string(parsed.schema_version);
    return false;
  }

  if (!j.contains("machine_id") || !j["machine_id"].is_string()) {
    error_out = "device_map missing string machine_id";
    return false;
  }
  parsed.machine_id = j["machine_id"].get<std::string>();
  if (parsed.machine_id.empty()) {
    error_out = "device_map machine_id must be non-empty";
    return false;
  }

  if (!ParseBusesJson(j, parsed, error_out)) {
    return false;
  }

  if (parsed.schema_version == 1) {
    if (!ParseV1DevicesAndSynthesizeBindings(j, parsed, error_out)) {
      return false;
    }
  } else {
    if (!ParseV2BoardsAndBindings(j, parsed, error_out)) {
      return false;
    }
  }

  out = std::move(parsed);
  return true;
}

}  // namespace

const BusConfig* DeviceMap::FindBus(std::string_view bus_id) const noexcept {
  const auto it = buses.find(std::string(bus_id));
  if (it == buses.end()) {
    return nullptr;
  }
  return &it->second;
}

std::vector<DeviceBinding> DeviceMap::DevicesForDomain(std::string_view domain_instance) const {
  std::vector<DeviceBinding> result;
  for (const auto& dev : devices) {
    if (dev.domain_instance == domain_instance) {
      result.push_back(dev);
    }
  }
  return result;
}

const DeviceBinding* DeviceMap::FindComponent(std::string_view component_id) const noexcept {
  for (const auto& dev : devices) {
    if (dev.component_id == component_id) {
      return &dev;
    }
  }
  return nullptr;
}

const BoardSpec* DeviceMap::FindBoard(std::string_view board_id) const noexcept {
  const auto it = boards.find(std::string(board_id));
  if (it == boards.end()) {
    return nullptr;
  }
  return &it->second;
}

const DomainBinding* DeviceMap::FindBinding(std::string_view domain_instance) const noexcept {
  for (const auto& b : bindings) {
    if (b.domain_instance == domain_instance) {
      return &b;
    }
  }
  return nullptr;
}

bool DeviceMap::HasDomainBinding(std::string_view domain_instance) const noexcept {
  if (FindBinding(domain_instance) != nullptr) {
    return true;
  }
  for (const auto& d : devices) {
    if (d.domain_instance == domain_instance) {
      return true;
    }
  }
  return false;
}

bool LoadDeviceMapFromTomlFile(const std::string& path, DeviceMap& out, std::string& error_out) {
  try {
    const toml::table tbl = toml::parse_file(path);
    return ParseDeviceMapJson(TomlTableToJson(tbl), out, error_out);
  } catch (const std::exception& e) {
    error_out = std::string("failed to parse TOML device_map: ") + e.what();
    return false;
  }
}

bool LoadDeviceMapFromTomlString(std::string_view toml_text,
                                 DeviceMap& out,
                                 std::string& error_out) {
  try {
    const toml::table tbl = toml::parse(toml_text);
    return ParseDeviceMapJson(TomlTableToJson(tbl), out, error_out);
  } catch (const std::exception& e) {
    error_out = std::string("failed to parse TOML device_map string: ") + e.what();
    return false;
  }
}

bool LoadDeviceMapFromJsonString(std::string_view json_text,
                                 DeviceMap& out,
                                 std::string& error_out) {
  try {
    const Json j = Json::parse(json_text.begin(), json_text.end());
    return ParseDeviceMapJson(j, out, error_out);
  } catch (const std::exception& e) {
    error_out = std::string("failed to parse JSON device_map: ") + e.what();
    return false;
  }
}

std::string SerializeDeviceMapToJson(const DeviceMap& map) {
  Json buses_obj = Json::object();
  for (const auto& [id, b] : map.buses) {
    Json bj = {
        {"uri", b.uri},
        {"shared", b.shared},
        {"command_delay_ms", b.command_delay_ms},
        {"timeout_ms", b.timeout_ms},
    };
    if (!b.transport.empty()) {
      bj["transport"] = b.transport;
    }
    if (!b.mux_listen_uri.empty()) {
      bj["mux_listen_uri"] = b.mux_listen_uri;
    }
    buses_obj[id] = std::move(bj);
  }

  if (map.schema_version == 2) {
    Json boards_obj = Json::object();
    for (const auto& [id, brd] : map.boards) {
      Json addr = Json::parse(brd.address_json, nullptr, false);
      if (!addr.is_object()) {
        addr = Json::object();
        if (brd.slave_id.has_value()) addr["slave_id"] = *brd.slave_id;
        if (brd.node_id.has_value()) addr["node_id"] = *brd.node_id;
        if (!brd.endpoint.empty()) addr["endpoint"] = brd.endpoint;
      }
      Json bj = {
          {"bus_id", brd.bus_id},
          {"address", std::move(addr)},
          {"model", brd.model},
      };
      Json params = Json::parse(brd.params_json, nullptr, false);
      if (params.is_object() && !params.empty()) {
        bj["params"] = std::move(params);
      }
      boards_obj[id] = std::move(bj);
    }

    Json bindings_arr = Json::array();
    for (const auto& bnd : map.bindings) {
      Json bnj = {
          {"domain_instance", bnd.domain_instance},
          {"backend", bnd.backend},
      };
      Json params = Json::parse(bnd.params_json, nullptr, false);
      if (params.is_object() && !params.empty()) {
        bnj["params"] = std::move(params);
      }
      bindings_arr.push_back(std::move(bnj));
    }

    Json root = {
        {"schema_version", 2},
        {"machine_id", map.machine_id},
        {"buses", std::move(buses_obj)},
        {"bindings", std::move(bindings_arr)},
    };
    if (!boards_obj.empty()) {
      root["boards"] = std::move(boards_obj);
    }
    return root.dump(2);
  }

  Json devs_arr = Json::array();
  for (const auto& d : map.devices) {
    Json dj = {
        {"component_id", d.component_id},
        {"domain_instance", d.domain_instance},
        {"bus_id", d.bus_id},
        {"unit_id", d.unit_id},
        {"driver_model", d.driver_model},
        {"velocity_scale", d.velocity_scale},
        {"flow_out_gas_factor", d.flow_out_gas_factor},
        {"pressure_sensor_installed", d.pressure_sensor_installed},
        {"pose_axis_map", d.pose_axis_map},
        {"pose_axis_sign", d.pose_axis_sign},
        {"pose_mount_rpy_deg", d.pose_mount_rpy_deg},
        {"pose_tilt_warn_deg", d.pose_tilt_warn_deg},
    };
    if (d.pose_ref_roll_deg.has_value()) dj["pose_ref_roll_deg"] = *d.pose_ref_roll_deg;
    if (d.pose_ref_pitch_deg.has_value()) dj["pose_ref_pitch_deg"] = *d.pose_ref_pitch_deg;
    Json extras = Json::parse(d.extra_params_json, nullptr, false);
    if (extras.is_object()) {
      for (auto it = extras.begin(); it != extras.end(); ++it) {
        if (!dj.contains(it.key())) {
          dj[it.key()] = it.value();
        }
      }
    }
    devs_arr.push_back(std::move(dj));
  }

  const Json root = {
      {"schema_version", map.schema_version},
      {"machine_id", map.machine_id},
      {"buses", std::move(buses_obj)},
      {"devices", std::move(devs_arr)},
  };
  return root.dump(2);
}

}  // namespace muon::hal
