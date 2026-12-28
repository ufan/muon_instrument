#include "muonctl_support.hh"

#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/env.pb.h"
#include "muon/v1/gas.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/instrument_control.pb.h"
#include "muon/v1/lv.pb.h"
#include "muon/v1/pose.pb.h"
#include "muon/v1/regime.pb.h"
#include "muon/v1/telemetry.pb.h"
#include "muon/v1/vibration.pb.h"

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iomanip>
#include <mutex>
#include <set>
#include <sstream>
#include <thread>

#include <google/protobuf/descriptor.h>
#include <google/protobuf/descriptor.pb.h>
#include <google/protobuf/dynamic_message.h>
#include <google/protobuf/util/json_util.h>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <toml.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::instrument::cli {

namespace {

namespace fs = std::filesystem;
using Json = nlohmann::json;

std::string ToLowerAscii(std::string_view sv) {
  std::string out;
  out.reserve(sv.size());
  for (char ch : sv) {
    out.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
  }
  return out;
}

void AppendUniqueEndpoint(std::vector<std::string>& vec, const std::string& ep) {
  if (ep.empty() || ep == "none") {
    return;
  }
  if (std::find(vec.begin(), vec.end(), ep) == vec.end()) {
    vec.push_back(ep);
  }
}

std::vector<std::string> CanonicalAliasesForProtoService(std::string_view short_name) {
  if (short_name == "InstrumentControlService") return {"instrument"};
  if (short_name == "DaqService") return {"daq"};
  if (short_name == "ReplayService") return {"replay"};
  if (short_name == "ScenarioReplayService") return {"scenario_replay"};
  if (short_name == "PipelineService") return {"pipeline", "dqm"};
  if (short_name == "RegimeService") return {"regime"};
  if (short_name == "LvService") return {"lv"};
  if (short_name == "HvService") return {"hv"};
  if (short_name == "GasService") return {"gas"};
  if (short_name == "EnvService") {
    return {"env", "env/internal", "env_internal", "env/external", "env_external"};
  }
  if (short_name == "VibrationService") {
    return {"vibration", "vibration/internal", "vib_internal", "vibration/external", "vib_external"};
  }
  if (short_name == "PoseService") return {"pose"};
  if (short_name == "TelemetryHistoryService") {
    return {"telemetry_history", "telem_historian", "history"};
  }
  if (short_name == "ConfigService") return {"config"};
  if (short_name == "WorkbenchReplayService") return {"workbench_replay"};
  return {};
}

std::string CanonicalServiceGroupKey(std::string_view svc) {
  const std::string low = ToLowerAscii(svc);
  if (low == "instrument" || low == "instrumentcontrolservice" ||
      low == "muon.v1.instrumentcontrolservice") {
    return "instrument";
  }
  if (low == "scenario_replay" || low == "scenarioreplayservice" ||
      low == "muon.v1.scenarioreplayservice") {
    return "scenario_replay";
  }
  if (low == "daq" || low == "daqservice" || low == "muon.v1.daqservice") {
    return "daq";
  }
  if (low == "replay" || low == "replayservice" || low == "muon.v1.replayservice") {
    return "replay";
  }
  if (low == "pipeline" || low == "dqm" || low == "pipelineservice" ||
      low == "muon.v1.pipelineservice") {
    return "pipeline";
  }
  if (low == "regime" || low == "regimed" || low == "regimeservice" ||
      low == "muon.v1.regimeservice") {
    return "regime";
  }
  if (low == "lv" || low == "lvservice" || low == "muon.v1.lvservice") {
    return "lv";
  }
  if (low == "hv" || low == "hvservice" || low == "muon.v1.hvservice") {
    return "hv";
  }
  if (low == "gas" || low == "gasservice" || low == "muon.v1.gasservice") {
    return "gas";
  }
  if (low == "env/external" || low == "env_external") {
    return "env/external";
  }
  if (low == "env" || low == "env/internal" || low == "env_internal" ||
      low == "envservice" || low == "muon.v1.envservice") {
    return "env/internal";
  }
  if (low == "vibration/external" || low == "vib_external") {
    return "vibration/external";
  }
  if (low == "vibration" || low == "vibration/internal" || low == "vib_internal" ||
      low == "vibrationservice" || low == "muon.v1.vibrationservice") {
    return "vibration/internal";
  }
  if (low == "pose" || low == "poseservice" || low == "muon.v1.poseservice") {
    return "pose";
  }
  if (low == "history" || low == "telem_historian" || low == "telem_tap" ||
      low == "telemetry_history" || low == "telemetryhistoryservice" ||
      low == "muon.v1.telemetryhistoryservice") {
    return "history";
  }
  if (low == "config" || low == "configservice" || low == "muon.v1.configservice") {
    return "config";
  }
  if (low == "workbench_replay" || low == "workbenchreplayservice" ||
      low == "muon.v1.workbenchreplayservice") {
    return "workbench_replay";
  }
  return std::string(svc);
}

bool EndsWithPbBin(const fs::path& p) {
  const std::string name = p.filename().string();
  static constexpr std::string_view kSuffix = ".pb.bin";
  return name.size() > kSuffix.size() &&
         name.compare(name.size() - kSuffix.size(), kSuffix.size(), kSuffix) == 0;
}

std::string ReadSlotRpcFromTable(const toml::table& tbl, std::string_view key) {
  const auto* node = tbl.get(key);
  if (node == nullptr) return {};
  if (const auto* st = node->as_table()) {
    if (const auto* c = (*st)["control_endpoint"].as_string()) return c->get();
    if (const auto* r = (*st)["rpc_endpoint"].as_string()) return r->get();
    if (const auto* u = (*st)["url"].as_string()) return u->get();
  }
  return {};
}

std::string ReadSlotStateFromTable(const toml::table& tbl, std::string_view key) {
  const auto* node = tbl.get(key);
  if (node == nullptr) return {};
  if (const auto* st = node->as_table()) {
    if (const auto* s = (*st)["state_endpoint"].as_string()) return s->get();
  }
  return {};
}

}  // namespace

std::string ExpandRuntimeDirUri(std::string uri) {
  static constexpr std::string_view kPrefix = "ipc://%t";
  if (uri.rfind(kPrefix, 0U) == 0U &&
      (uri.size() == kPrefix.size() || uri[kPrefix.size()] == '/')) {
    std::string rt;
    if (const char* xdg = std::getenv("XDG_RUNTIME_DIR"); xdg != nullptr && xdg[0] != '\0') {
      rt = xdg;
    } else {
      rt = "/run/user/" + std::to_string(static_cast<unsigned long>(::geteuid()));
    }
    while (rt.size() > 1U && rt.back() == '/') {
      rt.pop_back();
    }
    if (!rt.empty()) {
      uri.replace(6U, 2U, rt);
    }
  }
  return uri;
}

bool IsEndpointLikelyReachable(std::string_view uri) {
  if (uri.empty() || uri == "none") {
    return false;
  }
  static constexpr std::string_view kIpcPrefix = "ipc://";
  if (uri.rfind(kIpcPrefix, 0U) == 0U) {
    const std::string sock_path(uri.substr(kIpcPrefix.size()));
    if (sock_path.empty() || sock_path[0] == '@') {
      return true;
    }
    std::error_code ec;
    return fs::exists(sock_path, ec);
  }
  return true;
}

std::string MuonctlResolvedTopology::RpcForService(std::string_view service_name,
                                                   std::string_view subcommand_override) const {
  if (!subcommand_override.empty()) {
    return ExpandRuntimeDirUri(std::string(subcommand_override));
  }
  if (global_rpc_override_active && !global_rpc_override.empty()) {
    return global_rpc_override;
  }
  const auto exact_it = service_rpc_map.find(std::string(service_name));
  if (exact_it != service_rpc_map.end() && !exact_it->second.empty()) {
    return exact_it->second;
  }
  const std::string group = CanonicalServiceGroupKey(service_name);
  const auto grp_it = service_rpc_map.find(group);
  if (grp_it != service_rpc_map.end() && !grp_it->second.empty()) {
    return grp_it->second;
  }
  return station_rpc;
}

std::vector<std::string> MuonctlResolvedTopology::StateEndpointsForTap() const {
  std::vector<std::string> eps;
  if (global_state_override_active && !global_state_override.empty()) {
    AppendUniqueEndpoint(eps, global_state_override);
  }
  AppendUniqueEndpoint(eps, pipe_state);
  AppendUniqueEndpoint(eps, station_state);
  return eps;
}

std::vector<std::string> MuonctlResolvedTopology::StateEndpointsForWatch() const {
  if (global_state_override_active && !global_state_override.empty()) {
    return {global_state_override};
  }
  if (!all_state_endpoints.empty()) {
    return all_state_endpoints;
  }
  return {station_state};
}

std::string DiscoverDefaultTopologyPath() {
  if (const char* env_topo = std::getenv("MUON_STATION_TOPOLOGY");
      env_topo != nullptr && env_topo[0] != '\0') {
    return std::string(env_topo);
  }
  std::error_code ec;
  if (fs::is_regular_file("./station_topology.toml", ec)) {
    return "./station_topology.toml";
  }
  if (fs::is_regular_file("/etc/muon/station_topology.toml", ec)) {
    return "/etc/muon/station_topology.toml";
  }
  return {};
}

bool ResolveMuonctlEndpoints(const MuonctlEndpointOverrides& ov,
                             MuonctlResolvedTopology& out,
                             std::string& error_out) {
  MuonctlResolvedTopology resolved{};

  // Prefer MUON_IPC_DIR (canonical muon-<svc>.{control,state}.ipc) or /run/muon before /tmp.
  const char* raw_ipc_dir = std::getenv("MUON_IPC_DIR");
  std::string ipc_dir = (raw_ipc_dir != nullptr && raw_ipc_dir[0] != '\0') ? std::string(raw_ipc_dir) : std::string{};
  while (ipc_dir.size() > 1U && ipc_dir.back() == '/') {
    ipc_dir.pop_back();
  }

  auto pick_default_sock = [&](std::initializer_list<std::string_view> ipc_dir_candidates,
                               std::string_view ipc_dir_default,
                               std::string_view run_sock_name,
                               std::string_view tmp_fallback) {
    if (!ipc_dir.empty()) {
      for (std::string_view name : ipc_dir_candidates) {
        const std::string cand = ipc_dir + "/" + std::string(name);
        if (::access(cand.c_str(), F_OK) == 0) {
          return "ipc://" + cand;
        }
      }
      return "ipc://" + ipc_dir + "/" + std::string(ipc_dir_default);
    }
    const std::string run_sock = "/run/muon/" + std::string(run_sock_name);
    if (::access(run_sock.c_str(), F_OK) == 0) {
      return "ipc://" + run_sock;
    }
    return std::string(tmp_fallback);
  };
  resolved.station_rpc = pick_default_sock(
      {"muon-station.control.ipc"}, "muon-station.control.ipc", "muon-station.control.ipc",
      resolved.station_rpc);
  resolved.station_state = pick_default_sock(
      {"muon-station.state.ipc"}, "muon-station.state.ipc", "muon-station.state.ipc",
      resolved.station_state);
  resolved.daq_rpc = pick_default_sock(
      {"muon-daq.control.ipc"}, "muon-daq.control.ipc", "muon-daq.control.ipc", resolved.daq_rpc);
  resolved.daq_state = pick_default_sock(
      {"muon-daq.state.ipc"}, "muon-daq.state.ipc", "muon-daq.state.ipc", resolved.daq_state);
  resolved.pipe_rpc = pick_default_sock(
      {"muon-pipe.control.ipc"}, "muon-pipe.control.ipc", "muon-pipe.control.ipc",
      resolved.pipe_rpc);
  resolved.pipe_state = pick_default_sock(
      {"muon-pipe.state.ipc"}, "muon-pipe.state.ipc", "muon-pipe.state.ipc",
      resolved.pipe_state);
  resolved.regime_rpc = resolved.station_rpc;
  resolved.replay_rpc = pick_default_sock(
      {"muon-daq-replay.control.ipc"}, "muon-daq-replay.control.ipc",
      "muon-daq-replay.control.ipc", resolved.replay_rpc);
  resolved.replay_state = pick_default_sock(
      {"muon-daq-replay.state.ipc"}, "muon-daq-replay.state.ipc",
      "muon-daq-replay.state.ipc", resolved.replay_state);

  std::string chosen_topo_path = ov.explicit_topology_path;
  bool topo_required = !chosen_topo_path.empty();
  if (chosen_topo_path.empty()) {
    if (const char* env_topo = std::getenv("MUON_STATION_TOPOLOGY");
        env_topo != nullptr && env_topo[0] != '\0') {
      chosen_topo_path = env_topo;
      topo_required = true;
    } else {
      chosen_topo_path = DiscoverDefaultTopologyPath();
    }
  }

  if (!chosen_topo_path.empty()) {
    muon::instrument::StationTopology parsed{};
    std::string load_err;
    if (!muon::instrument::LoadStationTopologyFromTomlFile(chosen_topo_path, parsed, load_err)) {
      if (topo_required) {
        error_out = load_err;
        return false;
      }
    } else {
      resolved.topology_loaded = true;
      resolved.topology_path = chosen_topo_path;

      auto expand_slot = [](muon::instrument::DomainEndpointSlot& slot) {
        slot.url = ExpandRuntimeDirUri(std::move(slot.url));
        slot.rpc_endpoint = ExpandRuntimeDirUri(std::move(slot.rpc_endpoint));
        slot.state_endpoint = ExpandRuntimeDirUri(std::move(slot.state_endpoint));
      };
      expand_slot(parsed.daq);
      expand_slot(parsed.dqm);
      expand_slot(parsed.regimed);
      expand_slot(parsed.lv);
      expand_slot(parsed.hv);
      expand_slot(parsed.gas);
      expand_slot(parsed.env_internal);
      expand_slot(parsed.env_external);
      expand_slot(parsed.vibration_internal);
      expand_slot(parsed.vibration_external);
      expand_slot(parsed.pose);
      parsed.history_rpc_endpoint = ExpandRuntimeDirUri(std::move(parsed.history_rpc_endpoint));

      if (!parsed.daq.effective_rpc_endpoint().empty()) {
        resolved.daq_rpc = parsed.daq.effective_rpc_endpoint();
      }
      if (!parsed.daq.state_endpoint.empty()) {
        resolved.daq_state = parsed.daq.state_endpoint;
      }
      if (!parsed.dqm.effective_rpc_endpoint().empty()) {
        resolved.pipe_rpc = parsed.dqm.effective_rpc_endpoint();
      }
      if (!parsed.dqm.state_endpoint.empty()) {
        resolved.pipe_state = parsed.dqm.state_endpoint;
      }

      // Inspect additional station/backbone/replay/rpc_routes tables in station_topology.toml.
      bool explicit_station_rpc_in_toml = false;
      bool explicit_station_state_in_toml = false;
      try {
        const toml::table root = toml::parse_file(chosen_topo_path);
        if (const auto* st_ctrl = root["station_control_endpoint"].as_string()) {
          resolved.station_rpc = ExpandRuntimeDirUri(st_ctrl->get());
          explicit_station_rpc_in_toml = true;
        } else if (const auto* st_rpc = root["station_rpc_endpoint"].as_string()) {
          resolved.station_rpc = ExpandRuntimeDirUri(st_rpc->get());
          explicit_station_rpc_in_toml = true;
        }
        if (const auto* st_sub = root["station_state_endpoint"].as_string()) {
          resolved.station_state = ExpandRuntimeDirUri(st_sub->get());
          explicit_station_state_in_toml = true;
        }
        if (const auto* st_tbl = root["station"].as_table()) {
          if (const auto* c = (*st_tbl)["control_endpoint"].as_string()) {
            resolved.station_rpc = ExpandRuntimeDirUri(c->get());
            explicit_station_rpc_in_toml = true;
          } else if (const auto* r = (*st_tbl)["rpc_endpoint"].as_string()) {
            resolved.station_rpc = ExpandRuntimeDirUri(r->get());
            explicit_station_rpc_in_toml = true;
          }
          if (const auto* s = (*st_tbl)["state_endpoint"].as_string()) {
            resolved.station_state = ExpandRuntimeDirUri(s->get());
            explicit_station_state_in_toml = true;
          }
        }
        if (const auto* bb_tbl = root["backbone"].as_table()) {
          if (const auto* c = (*bb_tbl)["control_endpoint"].as_string()) {
            resolved.station_rpc = ExpandRuntimeDirUri(c->get());
            explicit_station_rpc_in_toml = true;
          } else if (const auto* r = (*bb_tbl)["rpc_endpoint"].as_string()) {
            resolved.station_rpc = ExpandRuntimeDirUri(r->get());
            explicit_station_rpc_in_toml = true;
          }
          if (const auto* s = (*bb_tbl)["state_endpoint"].as_string()) {
            resolved.station_state = ExpandRuntimeDirUri(s->get());
            explicit_station_state_in_toml = true;
          } else if (const auto* sarr = (*bb_tbl)["state_endpoints"].as_array()) {
            for (const auto& elem : *sarr) {
              if (const auto* es = elem.as_string()) {
                const std::string expanded = ExpandRuntimeDirUri(es->get());
                if (!explicit_station_state_in_toml && !expanded.empty()) {
                  resolved.station_state = expanded;
                  explicit_station_state_in_toml = true;
                }
                AppendUniqueEndpoint(resolved.all_state_endpoints, expanded);
              }
            }
          }
          for (std::string_view tbl_key : {"control_endpoints", "rpc_endpoints"}) {
            if (const auto* bb_rpcs = (*bb_tbl)[tbl_key].as_table()) {
              for (const auto& [k, v] : *bb_rpcs) {
                if (const auto* vs = v.as_string()) {
                  const std::string exp = ExpandRuntimeDirUri(vs->get());
                  const std::string grp = CanonicalServiceGroupKey(k.str());
                  resolved.service_rpc_map[std::string(k.str())] = exp;
                  resolved.service_rpc_map[grp] = exp;
                  if (grp == "instrument" || grp == "station") {
                    resolved.station_rpc = exp;
                    explicit_station_rpc_in_toml = true;
                  } else if (grp == "replay") {
                    resolved.replay_rpc = exp;
                  } else if (grp == "daq") {
                    resolved.daq_rpc = exp;
                  } else if (grp == "pipeline") {
                    resolved.pipe_rpc = exp;
                  } else if (grp == "regime") {
                    resolved.regime_rpc = exp;
                  }
                }
              }
            }
          }
        }
        if (const auto* doms = root["domains"].as_table()) {
          for (std::string_view sk : {"station", "coordinator", "instrument"}) {
            const std::string sr = ReadSlotRpcFromTable(*doms, sk);
            if (!sr.empty()) {
              resolved.station_rpc = ExpandRuntimeDirUri(sr);
              explicit_station_rpc_in_toml = true;
            }
            const std::string ss = ReadSlotStateFromTable(*doms, sk);
            if (!ss.empty()) {
              resolved.station_state = ExpandRuntimeDirUri(ss);
              explicit_station_state_in_toml = true;
            }
          }
          const std::string rep_r = ReadSlotRpcFromTable(*doms, "replay");
          if (!rep_r.empty()) {
            resolved.replay_rpc = ExpandRuntimeDirUri(rep_r);
          }
          const std::string rep_s = ReadSlotStateFromTable(*doms, "replay");
          if (!rep_s.empty()) {
            resolved.replay_state = ExpandRuntimeDirUri(rep_s);
          }
          for (std::string_view sr_key : {"hil_sim", "scenario_replay"}) {
            const std::string srep_r = ReadSlotRpcFromTable(*doms, sr_key);
            if (!srep_r.empty()) {
              resolved.service_rpc_map["scenario_replay"] = ExpandRuntimeDirUri(srep_r);
            }
          }
        }
        for (std::string_view route_tbl_key : {"control_routes", "rpc_routes"}) {
          if (const auto* routes = root[route_tbl_key].as_table()) {
            for (const auto& [k, v] : *routes) {
              if (const auto* vs = v.as_string()) {
                const std::string exp = ExpandRuntimeDirUri(vs->get());
                resolved.service_rpc_map[std::string(k.str())] = exp;
                resolved.service_rpc_map[CanonicalServiceGroupKey(k.str())] = exp;
              }
            }
          }
        }
      } catch (...) {
      }

      const auto domain_slots = {&parsed.regimed,
                                 &parsed.lv,
                                 &parsed.hv,
                                 &parsed.gas,
                                 &parsed.env_internal,
                                 &parsed.env_external,
                                 &parsed.vibration_internal,
                                 &parsed.vibration_external,
                                 &parsed.pose};

      if (!explicit_station_rpc_in_toml) {
        const std::string& hv_ctrl = parsed.hv.effective_rpc_endpoint();
        const std::string& lv_ctrl = parsed.lv.effective_rpc_endpoint();
        if (hv_ctrl.find("muon-station.control") != std::string::npos ||
            hv_ctrl.find("station_rpc") != std::string::npos) {
          resolved.station_rpc = hv_ctrl;
        } else if (lv_ctrl.find("muon-station.control") != std::string::npos ||
                   lv_ctrl.find("station_rpc") != std::string::npos) {
          resolved.station_rpc = lv_ctrl;
        } else {
          // Infer consolidated muon-stationd ControlBus endpoint when >= 2 station/slow-control
          // domains share the same non-empty control_endpoint (e.g. tcp://127.0.0.1:5570).
          std::unordered_map<std::string, int> rpc_counts;
          std::string best_ep;
          int best_cnt = 0;
          for (const auto* sl : domain_slots) {
            const std::string& ep = sl->effective_rpc_endpoint();
            if (!ep.empty() && ep != "none") {
              const int c = ++rpc_counts[ep];
              if (c > best_cnt) {
                best_cnt = c;
                best_ep = ep;
              }
            }
          }
          if (best_cnt >= 2) {
            resolved.station_rpc = best_ep;
          }
        }
      }
      if (!explicit_station_state_in_toml) {
        if (parsed.hv.state_endpoint.find("muon-station.state") != std::string::npos ||
            parsed.hv.state_endpoint.find("station_state") != std::string::npos) {
          resolved.station_state = parsed.hv.state_endpoint;
        } else if (parsed.lv.state_endpoint.find("muon-station.state") != std::string::npos ||
                   parsed.lv.state_endpoint.find("station_state") != std::string::npos) {
          resolved.station_state = parsed.lv.state_endpoint;
        } else {
          std::unordered_map<std::string, int> state_counts;
          std::string best_ep;
          int best_cnt = 0;
          for (const auto* sl : domain_slots) {
            const std::string& ep = sl->state_endpoint;
            if (!ep.empty() && ep != "none") {
              const int c = ++state_counts[ep];
              if (c > best_cnt) {
                best_cnt = c;
                best_ep = ep;
              }
            }
          }
          if (best_cnt >= 2) {
            resolved.station_state = best_ep;
          }
        }
      }

      if (parsed.regimed.presence != muon::instrument::DomainPresence::kDisabled &&
          !parsed.regimed.effective_rpc_endpoint().empty()) {
        resolved.regime_rpc = parsed.regimed.effective_rpc_endpoint();
      } else {
        resolved.regime_rpc = resolved.station_rpc;
      }

      resolved.topology = std::move(parsed);
    }
  }

  if (!resolved.topology_loaded) {
    resolved.regime_rpc = resolved.station_rpc;
  }

  // Apply explicit CLI/env flags (highest precedence, 100% backward-compatible).
  if (ov.has_station_rpc && !ov.station_rpc.empty()) {
    resolved.station_rpc = ExpandRuntimeDirUri(ov.station_rpc);
    if (!ov.has_regime_rpc && !resolved.topology_loaded) {
      resolved.regime_rpc = resolved.station_rpc;
    }
  }
  if (ov.has_rpc_override && !ov.rpc_override.empty()) {
    resolved.global_rpc_override_active = true;
    resolved.global_rpc_override = ExpandRuntimeDirUri(ov.rpc_override);
    if (!ov.has_station_rpc) {
      resolved.station_rpc = resolved.global_rpc_override;
    }
  }
  if (ov.has_station_state && !ov.station_state.empty()) {
    resolved.station_state = ExpandRuntimeDirUri(ov.station_state);
    resolved.global_state_override_active = true;
    resolved.global_state_override = resolved.station_state;
  }
  if (ov.has_state_sub_override && !ov.state_sub_override.empty()) {
    resolved.station_state = ExpandRuntimeDirUri(ov.state_sub_override);
    resolved.global_state_override_active = true;
    resolved.global_state_override = resolved.station_state;
  }
  if (ov.has_daq_rpc && !ov.daq_rpc.empty()) {
    resolved.daq_rpc = ExpandRuntimeDirUri(ov.daq_rpc);
  }
  if (ov.has_pipe_rpc && !ov.pipe_rpc.empty()) {
    resolved.pipe_rpc = ExpandRuntimeDirUri(ov.pipe_rpc);
  }
  if (ov.has_pipe_state && !ov.pipe_state.empty()) {
    resolved.pipe_state = ExpandRuntimeDirUri(ov.pipe_state);
  }
  if (ov.has_regime_rpc && !ov.regime_rpc.empty()) {
    resolved.regime_rpc = ExpandRuntimeDirUri(ov.regime_rpc);
  } else if (!resolved.topology_loaded) {
    resolved.regime_rpc = resolved.station_rpc;
  }
  if (ov.has_replay_rpc && !ov.replay_rpc.empty()) {
    resolved.replay_rpc = ExpandRuntimeDirUri(ov.replay_rpc);
  }

  // Build unified service -> RPC endpoint table.
  auto bind_default_if_unset = [&](const std::string& key, const std::string& ep) {
    if (!ep.empty() && resolved.service_rpc_map.find(key) == resolved.service_rpc_map.end()) {
      resolved.service_rpc_map[key] = ep;
    }
  };

  bind_default_if_unset("instrument", resolved.station_rpc);
  bind_default_if_unset("station", resolved.station_rpc);
  bind_default_if_unset("config", resolved.station_rpc);
  bind_default_if_unset("scenario_replay", resolved.station_rpc);
  bind_default_if_unset("daq", resolved.daq_rpc);
  bind_default_if_unset("pipeline", resolved.pipe_rpc);
  bind_default_if_unset("replay", resolved.replay_rpc);
  bind_default_if_unset("regime", resolved.regime_rpc);

  const auto& tp = resolved.topology;
  const bool station_reachable = IsEndpointLikelyReachable(resolved.station_rpc);
  auto slugify_dom = [](std::string_view dom) {
    std::string s(dom);
    for (char& ch : s) {
      if (ch == '/' || ch == '_') ch = '-';
    }
    return s;
  };
  auto discover_standalone_domain_sock = [&](std::string_view dom,
                                             std::string_view plane_suffix) -> std::string {
    const std::string slug = slugify_dom(dom);
    std::vector<std::string> names = {
        "muon-" + slug + "." + std::string(plane_suffix) + ".ipc",
    };
    const auto slash = dom.find('/');
    if (slash != std::string_view::npos && dom.substr(slash + 1U) == "internal") {
      const std::string base(dom.substr(0U, slash));
      names.push_back("muon-" + base + "." + std::string(plane_suffix) + ".ipc");
    }
    std::vector<std::string> dirs;
    if (!ipc_dir.empty()) {
      dirs.push_back(ipc_dir);
    } else {
      dirs.push_back("/run/muon");
      dirs.push_back("/tmp");
    }
    for (const auto& d : dirs) {
      for (const auto& n : names) {
        const std::string cand = d + "/" + n;
        if (::access(cand.c_str(), F_OK) == 0) {
          return "ipc://" + cand;
        }
      }
    }
    if (!ipc_dir.empty() && !station_reachable && plane_suffix == "control") {
      return "ipc://" + ipc_dir + "/muon-" + slug + ".control.ipc";
    }
    return {};
  };

  auto domain_ep_or_station = [&](std::string_view dom,
                                  const muon::instrument::DomainEndpointSlot& slot) {
    if (!ov.has_station_rpc) {
      if (resolved.topology_loaded && !slot.effective_rpc_endpoint().empty()) {
        return slot.effective_rpc_endpoint();
      }
      if (!resolved.topology_loaded) {
        const std::string standalone = discover_standalone_domain_sock(dom, "control");
        if (!standalone.empty()) {
          return standalone;
        }
      }
    }
    return resolved.station_rpc;
  };
  bind_default_if_unset("lv", domain_ep_or_station("lv", tp.lv));
  bind_default_if_unset("hv", domain_ep_or_station("hv", tp.hv));
  bind_default_if_unset("gas", domain_ep_or_station("gas", tp.gas));
  bind_default_if_unset("env/internal", domain_ep_or_station("env/internal", tp.env_internal));
  bind_default_if_unset("env/external", domain_ep_or_station("env/external", tp.env_external));
  bind_default_if_unset("vibration/internal",
                        domain_ep_or_station("vibration/internal", tp.vibration_internal));
  bind_default_if_unset("vibration/external",
                        domain_ep_or_station("vibration/external", tp.vibration_external));
  bind_default_if_unset("pose", domain_ep_or_station("pose", tp.pose));
  if (!tp.history_rpc_endpoint.empty() && tp.history_rpc_endpoint != "shared") {
    bind_default_if_unset("history", tp.history_rpc_endpoint);
  } else {
    bind_default_if_unset("history", resolved.station_rpc);
  }

  // Assemble deduplicated StateBus endpoints.
  AppendUniqueEndpoint(resolved.all_state_endpoints, resolved.station_state);
  if (resolved.topology_loaded && !resolved.global_state_override_active) {
    AppendUniqueEndpoint(resolved.all_state_endpoints, tp.daq.state_endpoint);
    AppendUniqueEndpoint(resolved.all_state_endpoints, tp.dqm.state_endpoint);
    if (tp.regimed.presence != muon::instrument::DomainPresence::kDisabled) {
      AppendUniqueEndpoint(resolved.all_state_endpoints, tp.regimed.state_endpoint);
    }
    for (const auto* slot : {&tp.lv, &tp.hv, &tp.gas, &tp.env_internal, &tp.env_external,
                             &tp.vibration_internal, &tp.vibration_external, &tp.pose}) {
      if (slot->presence != muon::instrument::DomainPresence::kDisabled) {
        AppendUniqueEndpoint(resolved.all_state_endpoints, slot->state_endpoint);
      }
    }
    AppendUniqueEndpoint(resolved.all_state_endpoints, resolved.replay_state);
  } else if (!resolved.global_state_override_active) {
    if (ov.has_pipe_state || IsEndpointLikelyReachable(resolved.pipe_state)) {
      AppendUniqueEndpoint(resolved.all_state_endpoints, resolved.pipe_state);
    }
    if (IsEndpointLikelyReachable(resolved.daq_state)) {
      AppendUniqueEndpoint(resolved.all_state_endpoints, resolved.daq_state);
    }
    if (IsEndpointLikelyReachable(resolved.replay_state)) {
      AppendUniqueEndpoint(resolved.all_state_endpoints, resolved.replay_state);
    }
    for (std::string_view dom : {"lv", "hv", "gas", "env/internal", "env/external",
                                 "vibration/internal", "vibration/external", "pose"}) {
      const std::string st_ep = discover_standalone_domain_sock(dom, "state");
      if (!st_ep.empty() && IsEndpointLikelyReachable(st_ep)) {
        AppendUniqueEndpoint(resolved.all_state_endpoints, st_ep);
      }
    }
  }

  out = std::move(resolved);
  return true;
}

// ---------------- DynamicRpcCatalog ----------------

struct DynamicRpcCatalog::Impl {
  // IMPORTANT: pool MUST outlive factory!
  std::unique_ptr<google::protobuf::DescriptorPool> pool;
  std::unique_ptr<google::protobuf::DynamicMessageFactory> factory;
  std::string loaded_source;
  std::vector<DiscoveredRpcService> services;

  struct MethodBinding {
    const google::protobuf::ServiceDescriptor* service_desc{nullptr};
    const google::protobuf::MethodDescriptor* method_desc{nullptr};
    std::vector<std::string> wire_service_candidates{};
  };

  std::unordered_map<std::string, MethodBinding> route_map;
  std::vector<std::pair<std::string, std::string>> topic_prefix_types;

  Impl() {
    topic_prefix_types = {
        {"state/instrument/status", "muon.v1.InstrumentStatus"},
        {"state/instrument/capabilities", "muon.v1.CapabilityDescriptor"},
        {"state/instrument/overview", "muon.v1.StationOverview"},
        {"state/instrument/actions", "muon.v1.ListActionsResponse"},
        {"state/instrument/alarms", "muon.v1.AlarmRecord"},
        {"event/instrument/journal", "muon.v1.JournalEntry"},
        {"state/regime/status", "muon.v1.RegimeStatus"},
        {"state/daq/status", "muon.v1.DaqStatus"},
        {"state/daq/", "muon.v1.DaqStatus"},
        {"state/daq_replay/status", "muon.v1.ReplayStatus"},
        {"state/hil_sim/status", "muon.v1.ScenarioReplayStatus"},
        {"state/pipeline/metrics", "muon.v1.PipelineMetricsSnapshot"},
        {"state/pipeline/topology", "muon.v1.PipelineTopologySnapshot"},
        {"state/pipeline/recordings", "muon.v1.GetRecordingsResponse"},
        {"state/pipeline/tracks", "muon.v1.PipelineTapSample"},
        {"state/pipeline/tracks/", "muon.v1.PipelineTapSample"},
        {"tap/pipeline/", "muon.v1.PipelineTapSample"},
        {"state/domain/hv/", "muon.v1.HvStatus"},
        {"state/domain/lv/", "muon.v1.LvStatus"},
        {"state/domain/gas/", "muon.v1.GasStatus"},
        {"state/domain/env/", "muon.v1.EnvStatus"},
        {"state/domain/vibration/", "muon.v1.VibrationStatus"},
        {"state/domain/pose/", "muon.v1.PoseStatus"},
        {"state/workbench_replay/session", "muon.v1.ReplaySessionSnapshot"},
    };
  }
};

DynamicRpcCatalog::DynamicRpcCatalog() : impl_(std::make_unique<Impl>()) {}
DynamicRpcCatalog::~DynamicRpcCatalog() = default;

bool DynamicRpcCatalog::is_loaded() const noexcept {
  return impl_->pool != nullptr && impl_->factory != nullptr;
}

const std::string& DynamicRpcCatalog::loaded_source() const noexcept {
  return impl_->loaded_source;
}

const std::vector<DiscoveredRpcService>& DynamicRpcCatalog::services() const noexcept {
  return impl_->services;
}

bool DynamicRpcCatalog::LoadDefaultOrPath(const std::string& explicit_path,
                                          std::string& error_out) {
  if (!explicit_path.empty()) {
    return LoadFromPath(explicit_path, error_out);
  }
  if (const char* env_dir = std::getenv("MUON_CONTRACTS_DESCRIPTOR_DIR");
      env_dir != nullptr && env_dir[0] != '\0') {
    std::error_code ec;
    if (fs::exists(env_dir, ec)) {
      return LoadFromPath(env_dir, error_out);
    }
  }
  if (const char* env_file = std::getenv("MUON_CONTRACTS_DESCRIPTOR_FILE");
      env_file != nullptr && env_file[0] != '\0') {
    std::error_code ec;
    if (fs::exists(env_file, ec)) {
      return LoadFromPath(env_file, error_out);
    }
  }

  std::vector<fs::path> candidates;
  {
    char exe_buf[4096]{};
    const ssize_t n = ::readlink("/proc/self/exe", exe_buf, sizeof(exe_buf) - 1U);
    if (n > 0) {
      exe_buf[n] = '\0';
      const fs::path exe_dir = fs::path(exe_buf).parent_path();
      candidates.push_back(exe_dir / ".." / "share" / "muon_contracts" / "contracts.d");
      candidates.push_back(exe_dir / ".." / "share" / "muon_contracts" / "contracts.pb.bin");
      candidates.push_back(exe_dir / "_deps" / "contracts_stage" / "share" / "muon_contracts" /
                           "contracts.d");
      candidates.push_back(exe_dir / "_deps" / "contracts_stage" / "share" / "muon_contracts" /
                           "contracts.pb.bin");
      candidates.push_back(exe_dir / ".." / "_deps" / "contracts_stage" / "share" /
                           "muon_contracts" / "contracts.d");
      candidates.push_back(exe_dir / ".." / "_deps" / "contracts_stage" / "share" /
                           "muon_contracts" / "contracts.pb.bin");
    }
  }
#ifdef MUON_CONTRACTS_DESCRIPTOR_DIR
  if (std::string_view(MUON_CONTRACTS_DESCRIPTOR_DIR).size() > 0U) {
    candidates.emplace_back(MUON_CONTRACTS_DESCRIPTOR_DIR);
  }
#endif
#ifdef MUON_CONTRACTS_DESCRIPTOR_FILE
  if (std::string_view(MUON_CONTRACTS_DESCRIPTOR_FILE).size() > 0U) {
    candidates.emplace_back(MUON_CONTRACTS_DESCRIPTOR_FILE);
  }
#endif

  for (const auto& cand : candidates) {
    std::error_code ec;
    if (fs::exists(cand, ec)) {
      const fs::path norm = fs::weakly_canonical(cand, ec);
      return LoadFromPath(ec ? cand.string() : norm.string(), error_out);
    }
  }

  error_out =
      "No Protobuf descriptor set found (checked MUON_CONTRACTS_DESCRIPTOR_DIR, "
      "MUON_CONTRACTS_DESCRIPTOR_FILE, ../share/muon_contracts/contracts.d, and build stage)";
  return false;
}

bool DynamicRpcCatalog::LoadFromPath(const std::string& file_or_dir, std::string& error_out) {
  std::error_code ec;
  const fs::path root_path(file_or_dir);
  if (!fs::exists(root_path, ec)) {
    error_out = "descriptor path does not exist: " + file_or_dir;
    return false;
  }

  std::vector<fs::path> pb_files;
  if (fs::is_directory(root_path, ec)) {
    for (const auto& entry : fs::directory_iterator(root_path, ec)) {
      if (entry.is_regular_file(ec) && EndsWithPbBin(entry.path())) {
        pb_files.push_back(entry.path());
      }
    }
    std::sort(pb_files.begin(), pb_files.end());
    if (pb_files.empty()) {
      const fs::path fallback_combined = root_path / "contracts.pb.bin";
      if (fs::is_regular_file(fallback_combined, ec)) {
        pb_files.push_back(fallback_combined);
      }
    }
  } else if (fs::is_regular_file(root_path, ec)) {
    pb_files.push_back(root_path);
  }

  if (pb_files.empty()) {
    error_out = "no *.pb.bin descriptor files found in: " + file_or_dir;
    return false;
  }

  std::unordered_map<std::string, google::protobuf::FileDescriptorProto> protos_by_name;
  std::vector<std::string> discovery_order;
  for (const auto& fpath : pb_files) {
    std::ifstream ifs(fpath, std::ios::binary);
    if (!ifs) {
      error_out = "failed to open descriptor file: " + fpath.string();
      return false;
    }
    google::protobuf::FileDescriptorSet fds;
    if (!fds.ParseFromIstream(&ifs)) {
      error_out = "failed to parse FileDescriptorSet: " + fpath.string();
      return false;
    }
    for (int i = 0; i < fds.file_size(); ++i) {
      const auto& fp = fds.file(i);
      if (protos_by_name.find(fp.name()) == protos_by_name.end()) {
        discovery_order.push_back(fp.name());
        protos_by_name.emplace(fp.name(), fp);
      }
    }
  }

  auto next_pool = std::make_unique<google::protobuf::DescriptorPool>();
  std::set<std::string> visiting;
  std::vector<const google::protobuf::FileDescriptor*> built_fds;

  std::function<bool(const std::string&)> build_rec = [&](const std::string& fname) -> bool {
    if (next_pool->FindFileByName(fname) != nullptr) {
      return true;
    }
    const auto it = protos_by_name.find(fname);
    if (it == protos_by_name.end()) {
      error_out = "missing imported proto dependency '" + fname + "' in descriptor set";
      return false;
    }
    if (!visiting.insert(fname).second) {
      error_out = "circular proto dependency involving '" + fname + "'";
      return false;
    }
    for (int d = 0; d < it->second.dependency_size(); ++d) {
      if (!build_rec(it->second.dependency(d))) {
        return false;
      }
    }
    visiting.erase(fname);
    const auto* fd = next_pool->BuildFile(it->second);
    if (fd == nullptr) {
      error_out = "DescriptorPool::BuildFile failed for '" + fname + "'";
      return false;
    }
    built_fds.push_back(fd);
    return true;
  };

  for (const auto& fname : discovery_order) {
    if (!build_rec(fname)) {
      return false;
    }
  }

  auto next_factory = std::make_unique<google::protobuf::DynamicMessageFactory>(next_pool.get());
  std::vector<DiscoveredRpcService> next_services;
  std::unordered_map<std::string, Impl::MethodBinding> next_routes;

  for (const auto* fd : built_fds) {
    for (int s = 0; s < fd->service_count(); ++s) {
      const auto* svc = fd->service(s);
      DiscoveredRpcService sinfo{};
      sinfo.full_name = svc->full_name();
      sinfo.short_name = svc->name();
      sinfo.aliases = CanonicalAliasesForProtoService(svc->name());

      std::vector<std::string> wire_candidates;
      for (const auto& al : sinfo.aliases) {
        AppendUniqueEndpoint(wire_candidates, al);
      }
      AppendUniqueEndpoint(wire_candidates, svc->full_name());
      AppendUniqueEndpoint(wire_candidates, svc->name());

      for (int m = 0; m < svc->method_count(); ++m) {
        const auto* md = svc->method(m);
        sinfo.methods.push_back(DiscoveredRpcMethod{
            md->name(),
            md->input_type()->full_name(),
            md->output_type()->full_name(),
        });

        Impl::MethodBinding binding{};
        binding.service_desc = svc;
        binding.method_desc = md;
        binding.wire_service_candidates = wire_candidates;

        auto reg_key = [&](std::string_view svc_key) {
          const std::string k = ToLowerAscii(svc_key) + "/" + ToLowerAscii(md->name());
          next_routes[k] = binding;
        };
        reg_key(svc->full_name());
        reg_key(svc->name());
        for (const auto& al : sinfo.aliases) {
          reg_key(al);
        }
      }
      next_services.push_back(std::move(sinfo));
    }
  }

  std::sort(next_services.begin(), next_services.end(),
            [](const DiscoveredRpcService& a, const DiscoveredRpcService& b) {
              return a.full_name < b.full_name;
            });

  impl_->factory.reset();
  impl_->pool = std::move(next_pool);
  impl_->factory = std::move(next_factory);
  impl_->loaded_source = file_or_dir;
  impl_->services = std::move(next_services);
  impl_->route_map = std::move(next_routes);
  return true;
}

Json DynamicRpcCatalog::ServicesToJson() const {
  Json arr = Json::array();
  for (const auto& s : impl_->services) {
    Json methods = Json::array();
    for (const auto& m : s.methods) {
      methods.push_back({
          {"name", m.name},
          {"input_type", m.input_type},
          {"output_type", m.output_type},
      });
    }
    arr.push_back({
        {"full_name", s.full_name},
        {"short_name", s.short_name},
        {"aliases", s.aliases},
        {"methods", std::move(methods)},
    });
  }
  return Json{
      {"descriptor_source", impl_->loaded_source},
      {"service_count", impl_->services.size()},
      {"services", std::move(arr)},
  };
}

std::string DynamicRpcCatalog::FormatServicesTable() const {
  std::ostringstream oss;
  oss << "Discovered Backbone Services (" << impl_->services.size() << " from "
      << impl_->loaded_source << "):\n";
  for (const auto& s : impl_->services) {
    oss << "\n  " << s.full_name;
    if (!s.aliases.empty()) {
      oss << "  [aliases: ";
      for (std::size_t i = 0; i < s.aliases.size(); ++i) {
        if (i > 0U) oss << ", ";
        oss << s.aliases[i];
      }
      oss << "]";
    }
    oss << "\n";
    for (const auto& m : s.methods) {
      oss << "    - " << std::left << std::setw(20) << m.name << " (" << m.input_type << ") -> "
          << m.output_type << "\n";
    }
  }
  return oss.str();
}

bool DynamicRpcCatalog::InvokeRpc(muon::backbone::BackboneContext& ctx,
                                  const MuonctlResolvedTopology& topo,
                                  std::string_view service_name,
                                  std::string_view method_name,
                                  std::string_view json_request_body,
                                  std::string_view rpc_endpoint_override,
                                  int timeout_ms,
                                  std::string& reply_json_out,
                                  muon::backbone::ControlStatus& rpc_status_out) const {
  if (!is_loaded()) {
    rpc_status_out =
        muon::backbone::ControlStatus::Error(500, "DESCRIPTORS_NOT_LOADED", "DescriptorPool is not loaded");
    return false;
  }

  const std::string route_key = ToLowerAscii(service_name) + "/" + ToLowerAscii(method_name);
  const auto it = impl_->route_map.find(route_key);
  if (it == impl_->route_map.end()) {
    rpc_status_out = muon::backbone::ControlStatus::Error(
        404, "UNKNOWN_RPC_METHOD",
        "Unknown service/method '" + std::string(service_name) + "/" + std::string(method_name) +
            "' in loaded Protobuf descriptors");
    return false;
  }

  const auto& binding = it->second;
  const auto* in_proto = impl_->factory->GetPrototype(binding.method_desc->input_type());
  const auto* out_proto = impl_->factory->GetPrototype(binding.method_desc->output_type());
  if (in_proto == nullptr || out_proto == nullptr) {
    rpc_status_out = muon::backbone::ControlStatus::Error(
        500, "DYNAMIC_PROTOTYPE_ERROR", "Failed to build DynamicMessageFactory prototype");
    return false;
  }

  std::unique_ptr<google::protobuf::Message> req_msg(in_proto->New());
  const std::string eff_json = json_request_body.empty() ? "{}" : std::string(json_request_body);
  google::protobuf::util::JsonParseOptions parse_opts;
  parse_opts.ignore_unknown_fields = false;
  const auto jst = google::protobuf::util::JsonStringToMessage(eff_json, req_msg.get(), parse_opts);
  if (!jst.ok()) {
    rpc_status_out = muon::backbone::ControlStatus::Error(
        400, "INVALID_JSON_PAYLOAD",
        "JsonStringToMessage failed for " + binding.method_desc->input_type()->full_name() + ": " +
            std::string(jst.message()));
    return false;
  }

  std::string req_bytes;
  if (!req_msg->SerializeToString(&req_bytes)) {
    rpc_status_out = muon::backbone::ControlStatus::Error(
        500, "SERIALIZE_FAILED", "Failed to serialize dynamic Protobuf request");
    return false;
  }

  const std::string endpoint = topo.RpcForService(service_name, rpc_endpoint_override);
  muon::backbone::ControlClient client(ctx, endpoint);
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(std::max(100, timeout_ms));
  ropts.caller = "muonctl-rpc";

  // Try caller's exact service name first, then canonical wire service names if server returned 404.
  std::vector<std::string> candidates;
  AppendUniqueEndpoint(candidates, std::string(service_name));
  for (const auto& wc : binding.wire_service_candidates) {
    AppendUniqueEndpoint(candidates, wc);
  }

  muon::backbone::RawControlResponse raw_res{};
  for (std::size_t i = 0; i < candidates.size(); ++i) {
    raw_res = client.call_raw(candidates[i], binding.method_desc->name(), req_bytes, ropts);
    if (raw_res.status.ok) {
      break;
    }
    const bool is_not_found =
        (raw_res.status.status == 404 || raw_res.status.error_code == "NOT_FOUND" ||
         raw_res.status.error_code == "METHOD_NOT_FOUND" ||
         raw_res.status.error_code == "SERVICE_NOT_FOUND");
    if (!is_not_found) {
      break;
    }
  }
  client.stop();

  rpc_status_out = raw_res.status;
  if (!raw_res.status.ok) {
    return false;
  }

  std::unique_ptr<google::protobuf::Message> rep_msg(out_proto->New());
  if (!rep_msg->ParseFromArray(raw_res.payload.data(),
                               static_cast<int>(raw_res.payload.size()))) {
    rpc_status_out = muon::backbone::ControlStatus::Error(
        502, "BAD_REPLY_PROTO",
        "Failed to parse binary reply as " + binding.method_desc->output_type()->full_name());
    return false;
  }

  google::protobuf::util::JsonPrintOptions print_opts;
  print_opts.always_print_primitive_fields = true;
  print_opts.preserve_proto_field_names = true;
  print_opts.add_whitespace = true;
  reply_json_out.clear();
  const auto pst =
      google::protobuf::util::MessageToJsonString(*rep_msg, &reply_json_out, print_opts);
  if (!pst.ok()) {
    rpc_status_out = muon::backbone::ControlStatus::Error(
        500, "JSON_ENCODE_FAILED",
        "MessageToJsonString failed: " + std::string(pst.message()));
    return false;
  }
  return true;
}

bool DynamicRpcCatalog::DecodeStateTopicToJson(std::string_view topic,
                                               std::string_view payload,
                                               Json& json_out) const {
  if (!is_loaded()) {
    return false;
  }
  std::string msg_type_name;
  for (const auto& [pfx, type_name] : impl_->topic_prefix_types) {
    if (pfx.back() == '/') {
      if (topic.rfind(pfx, 0U) == 0U) {
        msg_type_name = type_name;
        break;
      }
    } else if (topic == pfx) {
      msg_type_name = type_name;
      break;
    }
  }
  if (msg_type_name.empty()) {
    return false;
  }
  const auto* desc = impl_->pool->FindMessageTypeByName(msg_type_name);
  if (desc == nullptr) {
    return false;
  }
  const auto* proto = impl_->factory->GetPrototype(desc);
  if (proto == nullptr) {
    return false;
  }
  std::unique_ptr<google::protobuf::Message> msg(proto->New());
  if (!msg->ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
    return false;
  }
  google::protobuf::util::JsonPrintOptions opt;
  opt.always_print_primitive_fields = true;
  opt.preserve_proto_field_names = true;
  std::string jstr;
  if (!google::protobuf::util::MessageToJsonString(*msg, &jstr, opt).ok()) {
    return false;
  }
  auto parsed = Json::parse(jstr, nullptr, false);
  if (parsed.is_discarded()) {
    return false;
  }
  json_out = std::move(parsed);
  return true;
}

// ---------------- Action Catalog Reflection & Pipeline TOML Patching ----------------

std::vector<ReflectedActionEntry> ReflectCompiledActionCatalog(std::string_view service_filter) {
  // Force-reference compiled .pb.h descriptors so linker retains every service in generated_pool().
  (void)muon::v1::ActionCatalogSpec::descriptor();
  (void)muon::v1::InstrumentStatus::descriptor();
  (void)muon::v1::StationConfigSnapshot::descriptor();
  (void)muon::v1::PipelineMetricsSnapshot::descriptor();
  (void)muon::v1::DaqStatus::descriptor();
  (void)muon::v1::ReplayStatus::descriptor();
  (void)muon::v1::HvStatus::descriptor();
  (void)muon::v1::LvStatus::descriptor();
  (void)muon::v1::GasStatus::descriptor();
  (void)muon::v1::EnvStatus::descriptor();
  (void)muon::v1::VibrationStatus::descriptor();
  (void)muon::v1::PoseStatus::descriptor();
  (void)muon::v1::RegimeStatus::descriptor();

  static constexpr std::array<std::string_view, 15> kCanonicalServices = {
      "muon.v1.InstrumentControlService",
      "muon.v1.ConfigService",
      "muon.v1.PipelineService",
      "muon.v1.WorkbenchReplayService",
      "muon.v1.TelemetryHistoryService",
      "muon.v1.DaqService",
      "muon.v1.ReplayService",
      "muon.v1.ScenarioReplayService",
      "muon.v1.HvService",
      "muon.v1.LvService",
      "muon.v1.GasService",
      "muon.v1.EnvService",
      "muon.v1.VibrationService",
      "muon.v1.PoseService",
      "muon.v1.RegimeService",
  };

  const std::string filt_low = ToLowerAscii(service_filter);
  const std::string filt_group =
      filt_low.empty() ? std::string{} : CanonicalServiceGroupKey(filt_low);

  const auto* pool = google::protobuf::DescriptorPool::generated_pool();
  std::vector<ReflectedActionEntry> out;
  if (pool == nullptr) {
    return out;
  }

  for (std::string_view svc_full : kCanonicalServices) {
    const auto* svc = pool->FindServiceByName(std::string(svc_full));
    if (svc == nullptr) {
      continue;
    }
    if (!filt_low.empty()) {
      const std::string full_low = ToLowerAscii(svc->full_name());
      const std::string short_low = ToLowerAscii(svc->name());
      const std::string svc_grp = CanonicalServiceGroupKey(svc->name());
      bool match = (full_low.find(filt_low) != std::string::npos) ||
                   (short_low.find(filt_low) != std::string::npos) ||
                   (svc_grp == filt_group);
      if (!match) {
        for (const auto& al : CanonicalAliasesForProtoService(svc->name())) {
          if (ToLowerAscii(al) == filt_low) {
            match = true;
            break;
          }
        }
      }
      if (!match) {
        continue;
      }
    }

    for (int i = 0; i < svc->method_count(); ++i) {
      const auto* md = svc->method(i);
      if (md == nullptr) continue;
      ReflectedActionEntry e{};
      e.service = svc->full_name();
      e.short_service = svc->name();
      e.method = md->name();
      if (md->options().HasExtension(muon::v1::action)) {
        const auto& spec = md->options().GetExtension(muon::v1::action);
        e.verb = spec.verb().empty() ? md->name() : spec.verb();
        e.required_role = muon::v1::RoleKind_Name(spec.required_role());
        for (int a = 0; a < spec.allowed_authorities_size(); ++a) {
          e.allowed_authorities.push_back(
              muon::v1::AuthorityKind_Name(
                  static_cast<muon::v1::AuthorityKind>(spec.allowed_authorities(a))));
        }
        for (int g = 0; g < spec.guard_ids_size(); ++g) {
          e.guard_ids.push_back(spec.guard_ids(g));
        }
        e.confirmation_level = muon::v1::ConfirmationLevel_Name(spec.confirmation_level());
        e.audit = spec.audit();
        e.safety_exempt = spec.safety_exempt();
        e.summary = spec.summary();
      } else {
        e.verb = md->name();
        e.required_role = muon::v1::RoleKind_Name(muon::v1::ROLE_KIND_UNSPECIFIED);
        e.confirmation_level =
            muon::v1::ConfirmationLevel_Name(muon::v1::CONFIRMATION_LEVEL_UNSPECIFIED);
      }
      out.push_back(std::move(e));
    }
  }
  return out;
}

Json ActionCatalogToJson(const std::vector<ReflectedActionEntry>& entries) {
  Json arr = Json::array();
  for (const auto& e : entries) {
    arr.push_back({
        {"service", e.service},
        {"method", e.method},
        {"verb", e.verb},
        {"required_role", e.required_role},
        {"allowed_authorities", e.allowed_authorities},
        {"confirmation_level", e.confirmation_level},
        {"audit", e.audit},
        {"safety_exempt", e.safety_exempt},
        {"summary", e.summary},
    });
  }
  return arr;
}

std::string FormatActionCatalogTable(const std::vector<ReflectedActionEntry>& entries) {
  auto trim_prefix = [](std::string s, std::string_view pfx) {
    if (s.rfind(pfx, 0U) == 0U) {
      s.erase(0U, pfx.size());
    }
    return s;
  };
  std::ostringstream oss;
  oss << std::left << std::setw(26) << "SERVICE" << " "
      << std::setw(24) << "METHOD" << " "
      << std::setw(26) << "VERB" << " "
      << std::setw(11) << "ROLE" << " "
      << std::setw(14) << "CONFIRM" << " "
      << std::setw(5) << "AUDIT" << " "
      << std::setw(6) << "EXEMPT" << " "
      << std::setw(22) << "AUTHORITIES" << " SUMMARY\n";
  oss << std::string(150, '-') << "\n";
  for (const auto& e : entries) {
    std::string auths;
    for (std::size_t i = 0; i < e.allowed_authorities.size(); ++i) {
      if (i > 0U) auths += ",";
      std::string a = trim_prefix(e.allowed_authorities[i], "AUTHORITY_KIND_");
      if (a == "AUTONOMOUS") a = "AUTO";
      else if (a == "OPERATOR") a = "OP";
      else if (a == "MAINTENANCE") a = "MAINT";
      else if (a == "EXTERNAL") a = "EXT";
      else if (a == "BREAK_GLASS") a = "BG";
      auths += a;
    }
    oss << std::left << std::setw(26) << e.short_service.substr(0, 26) << " "
        << std::setw(24) << e.method.substr(0, 24) << " "
        << std::setw(26) << e.verb.substr(0, 26) << " "
        << std::setw(11) << trim_prefix(e.required_role, "ROLE_KIND_").substr(0, 11) << " "
        << std::setw(14)
        << trim_prefix(e.confirmation_level, "CONFIRMATION_LEVEL_").substr(0, 14) << " "
        << std::setw(5) << (e.audit ? "yes" : "no") << " "
        << std::setw(6) << (e.safety_exempt ? "yes" : "no") << " "
        << std::setw(22) << auths.substr(0, 22) << " "
        << e.summary << "\n";
  }
  return oss.str();
}

bool PatchPipelineTopologyToml(std::string_view raw_topology_toml,
                               const std::vector<std::string>& assignments,
                               std::string& patched_toml_out,
                               std::string& error_out) {
  if (assignments.empty()) {
    error_out = "At least one <stage.key=val> assignment is required";
    return false;
  }

  toml::table root;
  try {
    root = toml::parse(raw_topology_toml);
  } catch (const toml::parse_error& err) {
    std::ostringstream oss;
    oss << "Failed to parse active pipeline topology TOML: " << err.description();
    error_out = oss.str();
    return false;
  }

  auto assign_typed_scalar = [](toml::table& dst, const std::string& key, const std::string& val) {
    if (val == "true") {
      dst.insert_or_assign(key, true);
      return;
    }
    if (val == "false") {
      dst.insert_or_assign(key, false);
      return;
    }
    if (!val.empty()) {
      char* end_int = nullptr;
      const long long iv = std::strtoll(val.c_str(), &end_int, 10);
      if (end_int != val.c_str() && *end_int == '\0') {
        dst.insert_or_assign(key, static_cast<std::int64_t>(iv));
        return;
      }
      char* end_flt = nullptr;
      const double dv = std::strtod(val.c_str(), &end_flt);
      if (end_flt != val.c_str() && *end_flt == '\0' && std::isfinite(dv)) {
        dst.insert_or_assign(key, dv);
        return;
      }
      try {
        auto parsed_expr = toml::parse("v = " + val);
        if (const auto* n = parsed_expr.get("v")) {
          dst.insert_or_assign(key, *n);
          return;
        }
      } catch (...) {
      }
    }
    dst.insert_or_assign(key, val);
  };

  for (const auto& expr : assignments) {
    const auto eq = expr.find('=');
    if (eq == std::string::npos || eq == 0U) {
      error_out = "Invalid parameter assignment '" + expr + "' (expected <stage.key=val>)";
      return false;
    }
    const std::string lhs = expr.substr(0U, eq);
    const std::string rhs = expr.substr(eq + 1U);

    std::string stage_name;
    std::string param_key;
    if (lhs.rfind("pipeline.tuning.", 0U) == 0U) {
      stage_name = "pipeline.tuning";
      param_key = lhs.substr(16U);
    } else {
      const auto dot = lhs.find('.');
      if (dot == std::string::npos || dot == 0U || dot + 1U >= lhs.size()) {
        error_out = "Invalid parameter path '" + lhs + "' (expected <stage>.<key>=<val>)";
        return false;
      }
      stage_name = lhs.substr(0U, dot);
      param_key = lhs.substr(dot + 1U);
    }

    if (stage_name == "tuning" || stage_name == "pipeline.tuning") {
      if (!root["pipeline"].is_table()) {
        root.insert_or_assign("pipeline", toml::table{});
      }
      auto* pipe_tbl = root["pipeline"].as_table();
      if (!(*pipe_tbl)["tuning"].is_table()) {
        pipe_tbl->insert_or_assign("tuning", toml::table{});
      }
      assign_typed_scalar(*(*pipe_tbl)["tuning"].as_table(), param_key, rhs);
      continue;
    }

    bool patched = false;
    if (auto* st_arr = root["stages"].as_array()) {
      for (auto& elem : *st_arr) {
        auto* st_tbl = elem.as_table();
        if (st_tbl == nullptr) continue;
        const auto id_opt = (*st_tbl)["id"].value<std::string>();
        const auto name_opt = (*st_tbl)["name"].value<std::string>();
        if ((id_opt && *id_opt == stage_name) || (name_opt && *name_opt == stage_name)) {
          if (!(*st_tbl)["params"].is_table()) {
            st_tbl->insert_or_assign("params", toml::table{});
          }
          assign_typed_scalar(*(*st_tbl)["params"].as_table(), param_key, rhs);
          patched = true;
          break;
        }
      }
    } else if (auto* st_map = root["stages"].as_table()) {
      if (auto* st_tbl = (*st_map)[stage_name].as_table()) {
        if (!(*st_tbl)["params"].is_table()) {
          st_tbl->insert_or_assign("params", toml::table{});
        }
        assign_typed_scalar(*(*st_tbl)["params"].as_table(), param_key, rhs);
        patched = true;
      }
    }

    if (!patched) {
      error_out = "Stage '" + stage_name + "' not found in active pipeline topology";
      return false;
    }
  }

  std::ostringstream oss;
  oss << root;
  patched_toml_out = oss.str();
  if (patched_toml_out.empty() || patched_toml_out.back() != '\n') {
    patched_toml_out.push_back('\n');
  }
  return true;
}

// ---------------- QC, Tap & Mutual-Exclusion Helpers ----------------

muon::v1::QcReportSnapshot SynthesizeDefaultNineCheckQcReport(std::string_view run_id) {
  muon::v1::QcReportSnapshot qc;
  qc.set_profile_id("telescope_6plane_default");
  qc.set_run_id(std::string(run_id));
  qc.set_usability_status("INCONCLUSIVE_LOW_STATS");
  qc.set_overall_pass(false);
  qc.set_events_evaluated(0ULL);
  qc.set_tracks_evaluated(0ULL);
  qc.set_geometry_epoch_id(1ULL);

  struct CanonicalCheck {
    const char* component_id;
    const char* check_id;
    const char* threshold_expr;
    const char* waiting_msg;
  };
  static constexpr CanonicalCheck kNineChecks[9] = {
      {"readout_integrity_qc", "event_statistics", ">= 150", "Awaiting minimum event statistics"},
      {"readout_integrity_qc", "timestamp_monotonicity", "<= 0.05",
       "Awaiting readout frame stream"},
      {"calibration_health_qc", "pedestal_fallback_fraction", "<= 0.010000",
       "Awaiting pedestal calibration evaluation"},
      {"strip_health_qc", "hot_strip_occupancy", "<= 0.150000",
       "Awaiting strip occupancy accumulation"},
      {"plane_cluster_qc", "plane_balance_ratio", ">= 0.500000",
       "Awaiting 6-plane cluster balance stats"},
      {"tag_and_probe_efficiency_qc", "min_layer_efficiency_2d", ">= 0.780000",
       "Awaiting tag-and-probe track sample"},
      {"tracking_statistical_qc", "full_plane_fraction", ">= 0.600000",
       "Awaiting 6-plane reconstructed tracks"},
      {"tracking_statistical_qc", "rmse_p90_mm", "<= 2.500000",
       "Awaiting track residual distribution"},
      {"angular_exposure_qc", "angular_tvd_vs_cos2", "<= 0.250000",
       "Awaiting zenith angular acceptance sample"},
  };
  for (const auto& ck : kNineChecks) {
    auto* f = qc.add_findings();
    f->set_component_id(ck.component_id);
    f->set_check_id(ck.check_id);
    f->set_severity("INCONCLUSIVE_LOW_STATS");
    f->set_observed_value(0.0);
    f->set_threshold_expr(ck.threshold_expr);
    f->set_message(ck.waiting_msg);
  }
  return qc;
}

bool QueryPipelineMetricsOrLvc(muon::backbone::BackboneContext& ctx,
                               const MuonctlResolvedTopology& topo,
                               int timeout_ms,
                               muon::v1::PipelineMetricsSnapshot& snapshot_out,
                               std::string& source_out,
                               std::string& error_out) {
  std::string rpc_err;
  if (IsEndpointLikelyReachable(topo.pipe_rpc)) {
    muon::backbone::ControlClient rpc(ctx, topo.pipe_rpc);
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(std::max(150, timeout_ms));
    muon::v1::GetStatusRequest req;
    req.set_request_id("muonctl-qc");
    auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
        "pipeline", "GetStatus", req, ropts);
    if (!res.status.ok &&
        (res.status.status == 404 || res.status.error_code == "NOT_FOUND")) {
      res = rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
          "muon.v1.PipelineService", "GetStatus", req, ropts);
    }
    rpc.stop();
    if (res.status.ok) {
      snapshot_out = std::move(res.reply);
      source_out = "rpc:" + topo.pipe_rpc;
      return true;
    }
    rpc_err = res.status.error_code + ": " + res.status.detail;
  } else {
    rpc_err = "endpoint unreachable (" + topo.pipe_rpc + ")";
  }

  // Fallback to StateBus LVC ("state/pipeline/metrics").
  const auto state_eps = topo.StateEndpointsForTap();
  std::vector<std::string> reachable_eps;
  for (const auto& ep : state_eps) {
    if (IsEndpointLikelyReachable(ep)) {
      reachable_eps.push_back(ep);
    }
  }

  if (!reachable_eps.empty()) {
    std::mutex mu;
    std::atomic<bool> got{false};
    muon::v1::PipelineMetricsSnapshot lvc_snap;
    std::string got_ep;
    std::vector<std::unique_ptr<muon::backbone::StateSubscriber>> subs;
    for (const auto& ep : reachable_eps) {
      auto sub = std::make_unique<muon::backbone::StateSubscriber>(ctx, ep);
      sub->subscribe("state/pipeline/metrics");
      sub->set_handler([&, ep](std::string_view /*topic*/, std::string_view payload) {
        muon::v1::PipelineMetricsSnapshot parsed;
        if (parsed.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
          std::lock_guard<std::mutex> lk(mu);
          if (!got.load(std::memory_order_relaxed)) {
            lvc_snap = std::move(parsed);
            got_ep = ep;
            got.store(true, std::memory_order_release);
          }
        }
      });
      sub->start();
      subs.push_back(std::move(sub));
    }
    const int wait_ms = std::clamp(timeout_ms, 150, 1200);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(wait_ms);
    while (!got.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(15));
    }
    for (auto& s : subs) {
      s->stop();
    }
    if (got.load(std::memory_order_acquire)) {
      snapshot_out = std::move(lvc_snap);
      source_out = "lvc:" + got_ep;
      return true;
    }
  }

  error_out = "PipelineService/GetStatus failed (" + rpc_err +
              ") and no LVC snapshot on state/pipeline/metrics";
  return false;
}

Json QcReportToJson(const muon::v1::QcReportSnapshot& qc,
                    std::string_view pipeline_name,
                    std::string_view source) {
  Json findings = Json::array();
  for (const auto& f : qc.findings()) {
    findings.push_back({
        {"component_id", f.component_id()},
        {"check_id", f.check_id()},
        {"severity", f.severity()},
        {"observed_value", f.observed_value()},
        {"threshold_expr", f.threshold_expr()},
        {"message", f.message()},
    });
  }
  return Json{
      {"pipeline_name", std::string(pipeline_name)},
      {"source", std::string(source)},
      {"profile_id", qc.profile_id()},
      {"run_id", qc.run_id()},
      {"usability_status", qc.usability_status()},
      {"overall_pass", qc.overall_pass()},
      {"events_evaluated", qc.events_evaluated()},
      {"tracks_evaluated", qc.tracks_evaluated()},
      {"geometry_epoch_id", qc.geometry_epoch_id()},
      {"findings", std::move(findings)},
  };
}

std::string FormatQcReportHuman(const muon::v1::QcReportSnapshot& qc,
                                std::string_view pipeline_name,
                                std::string_view source) {
  std::ostringstream oss;
  const std::string status =
      qc.usability_status().empty() ? "INCONCLUSIVE_LOW_STATS" : qc.usability_status();
  oss << "+------------------------------------------------------------------------------------------------------+\n";
  oss << "| MUON::QC USABILITY: " << std::left << std::setw(26) << status
      << " OVERALL: " << std::setw(8) << (qc.overall_pass() ? "PASS" : "HOLD/FAIL")
      << " PROFILE: " << std::setw(26)
      << (qc.profile_id().empty() ? "default" : qc.profile_id()).substr(0, 26) << " |\n";
  oss << "| RUN: " << std::left << std::setw(22)
      << (qc.run_id().empty() ? "-" : qc.run_id()).substr(0, 22)
      << " EVENTS: " << std::setw(10) << qc.events_evaluated()
      << " TRACKS: " << std::setw(10) << qc.tracks_evaluated()
      << " GEOM_EPOCH: " << std::setw(6) << qc.geometry_epoch_id()
      << " PIPE: " << std::setw(12)
      << (pipeline_name.empty() ? "-" : std::string(pipeline_name)).substr(0, 12) << " |\n";
  if (!source.empty()) {
    oss << "| SOURCE: " << std::left << std::setw(93) << std::string(source).substr(0, 93) << " |\n";
  }
  oss << "+----+----------------------------+----------+--------------+--------------------+---------------------+\n";
  oss << "| #  | CHECK_ID                   | STATUS   | OBSERVED     | THRESHOLD          | MESSAGE             |\n";
  oss << "+----+----------------------------+----------+--------------+--------------------+---------------------+\n";

  int idx = 1;
  for (const auto& f : qc.findings()) {
    std::string sev = f.severity();
    if (sev == "INCONCLUSIVE_LOW_STATS") {
      sev = "LOW_STAT";
    }
    std::ostringstream val_ss;
    val_ss << std::fixed << std::setprecision(4) << f.observed_value();
    oss << "| " << std::right << std::setw(2) << idx++ << " | "
        << std::left << std::setw(26) << f.check_id().substr(0, 26) << " | "
        << std::setw(8) << sev.substr(0, 8) << " | "
        << std::right << std::setw(12) << val_ss.str().substr(0, 12) << " | "
        << std::left << std::setw(18) << f.threshold_expr().substr(0, 18) << " | "
        << f.message() << "\n";
  }
  oss << "+----+----------------------------+----------+--------------+--------------------+---------------------+\n";
  return oss.str();
}

Json TapSampleToJson(const muon::v1::PipelineTapSample& sample) {
  std::string jstr;
  google::protobuf::util::JsonPrintOptions opt;
  opt.always_print_primitive_fields = true;
  opt.preserve_proto_field_names = true;
  if (google::protobuf::util::MessageToJsonString(sample, &jstr, opt).ok()) {
    auto parsed = Json::parse(jstr, nullptr, false);
    if (!parsed.is_discarded()) {
      return parsed;
    }
  }
  return Json{{"stage_id", sample.stage_id()}, {"seq_id", sample.seq_id()}};
}

std::string FormatTapSampleHuman(const muon::v1::PipelineTapSample& sample, bool /*ascii_only*/) {
  std::ostringstream oss;
  oss << "[TAP stage=" << sample.stage_id() << " seq=" << sample.seq_id()
      << " run=" << (sample.run_id().empty() ? "-" : sample.run_id())
      << " batch_frames=" << sample.frame_count_in_batch()
      << " rows=" << sample.total_rows_in_batch() << "]";

  // 1. ADAS1128 Strip-ADC summary (digis + strip hits)
  if (sample.digis_size() > 0 || sample.hits_size() > 0) {
    double max_adc = 0.0;
    int top_adm = 0;
    int top_chip = 0;
    int top_ch = 0;
    std::array<double, 16> bins{};
    for (const auto& d : sample.digis()) {
      const double v =
          std::abs(d.adc_calibrated() != 0.0 ? d.adc_calibrated()
                                             : static_cast<double>(d.adc_signed()));
      const std::size_t b = std::min<std::size_t>(15U, (d.channel() * 16U) / 128U);
      bins[b] = std::max(bins[b], v);
      if (v >= max_adc) {
        max_adc = v;
        top_adm = static_cast<int>(d.adm());
        top_chip = static_cast<int>(d.chip());
        top_ch = static_cast<int>(d.channel());
      }
    }
    for (const auto& h : sample.hits()) {
      const double v = std::abs(h.charge());
      const std::size_t b = std::min<std::size_t>(15U, (h.strip() * 16U) / 256U);
      bins[b] = std::max(bins[b], v);
      if (v > max_adc) {
        max_adc = v;
      }
    }
    static constexpr char kRamp[] = " .:-=+*#%@";
    std::string spark(16U, '.');
    for (std::size_t i = 0; i < 16U; ++i) {
      if (max_adc > 0.0) {
        const int lvl =
            std::clamp(static_cast<int>(std::round((bins[i] / max_adc) * 9.0)), 0, 9);
        spark[i] = kRamp[lvl];
      }
    }
    oss << "\n  ADAS1128 strip-ADC: digis=" << sample.digis_size()
        << " hits=" << sample.hits_size() << " peak=" << std::fixed << std::setprecision(1)
        << max_adc;
    if (sample.digis_size() > 0) {
      oss << " (adm=" << top_adm << " chip=" << top_chip << " ch=" << top_ch << ")";
    }
    oss << " profile=[" << spark << "]";
  }

  // 2. Cluster / spacepoint summary
  if (sample.clusters_size() > 0 || sample.spacepoints_size() > 0) {
    double q_total = 0.0;
    double w_sum = 0.0;
    for (const auto& c : sample.clusters()) {
      q_total += c.charge_sum();
      w_sum += static_cast<double>(c.width());
    }
    const double mean_w =
        sample.clusters_size() > 0 ? (w_sum / static_cast<double>(sample.clusters_size())) : 0.0;
    oss << "\n  Clusters/SpacePoints: clusters=" << sample.clusters_size()
        << " mean_width=" << std::fixed << std::setprecision(2) << mean_w
        << " charge_sum=" << std::setprecision(1) << q_total
        << " spacepoints=" << sample.spacepoints_size();
  }

  // 3. 6-plane Track3D summary
  if (sample.tracks_size() > 0) {
    const auto& t0 = sample.tracks(0);
    oss << "\n  6-Plane Tracks: count=" << sample.tracks_size() << " lead=(planes=" << t0.n_layers()
        << " theta=" << std::fixed << std::setprecision(2) << t0.theta_deg() << " deg"
        << " phi=" << t0.phi_deg() << " deg"
        << " x0=" << std::setprecision(1) << t0.x0_mm() << " mm"
        << " y0=" << t0.y0_mm() << " mm"
        << " rmse=" << std::setprecision(3) << t0.rmse_mm() << " mm)";
  }

  if (sample.digis_size() == 0 && sample.hits_size() == 0 && sample.clusters_size() == 0 &&
      sample.spacepoints_size() == 0 && sample.tracks_size() == 0) {
    oss << " cols=" << sample.column_payloads_size();
  }
  return oss.str();
}

bool CheckLiveDaqInactiveForReplay(muon::backbone::BackboneContext& ctx,
                                   const MuonctlResolvedTopology& topo,
                                   int timeout_ms,
                                   std::string& conflict_reason_out) {
  if (!IsEndpointLikelyReachable(topo.daq_rpc)) {
    return true;
  }
  muon::backbone::ControlClient daq_cli(ctx, topo.daq_rpc);
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(std::clamp(timeout_ms, 150, 1000));

  muon::v1::GetStatusRequest req;
  req.set_request_id("muonctl-excl-check-daq");
  const auto res =
      daq_cli.call<muon::v1::GetStatusRequest, muon::v1::DaqStatus>("daq", "GetStatus", req, ropts);
  if (!res.status.ok) {
    daq_cli.stop();
    return true;
  }

  // Distinguish live muon_daqd from muon_replay when sharing an endpoint.
  if (topo.daq_rpc == topo.replay_rpc) {
    const auto rep_probe = daq_cli.call<muon::v1::GetStatusRequest, muon::v1::ReplayStatus>(
        "replay", "GetReplayStatus", req, ropts);
    if (rep_probe.status.ok) {
      daq_cli.stop();
      return true;
    }
  }
  daq_cli.stop();

  if (res.reply.identity().domain() == "replay" ||
      res.reply.identity().instance_id().find("replay") != std::string::npos) {
    return true;
  }

  if (res.reply.state() == muon::v1::DAQ_STATE_RUNNING ||
      res.reply.state() == muon::v1::DAQ_STATE_STARTING) {
    conflict_reason_out = "Mutual exclusion violation: Live DAQ is currently RUNNING on " +
                          topo.daq_rpc +
                          (res.reply.run_id().empty() ? "" : (" (run_id=" + res.reply.run_id() + ")")) +
                          ". Stop Live DAQ before starting or resuming Replay.";
    return false;
  }
  return true;
}

bool CheckReplayInactiveForLiveDaq(muon::backbone::BackboneContext& ctx,
                                   const MuonctlResolvedTopology& topo,
                                   int timeout_ms,
                                   std::string& conflict_reason_out) {
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(std::clamp(timeout_ms, 150, 1000));
  muon::v1::GetStatusRequest req;
  req.set_request_id("muonctl-excl-check-replay");

  if (IsEndpointLikelyReachable(topo.replay_rpc)) {
    muon::backbone::ControlClient rep_cli(ctx, topo.replay_rpc);
    const auto rres = rep_cli.call<muon::v1::GetStatusRequest, muon::v1::ReplayStatus>(
        "replay", "GetReplayStatus", req, ropts);
    rep_cli.stop();
    if (rres.status.ok &&
        (rres.reply.state() == muon::v1::DAQ_STATE_RUNNING ||
         rres.reply.state() == muon::v1::DAQ_STATE_STARTING) &&
        !rres.reply.paused()) {
      conflict_reason_out =
          "Mutual exclusion violation: ReplayService is actively playing on " + topo.replay_rpc +
          ". Stop Replay before starting Live DAQ.";
      return false;
    }
  }

  const std::string sr_ep = topo.RpcForService("scenario_replay");
  if (IsEndpointLikelyReachable(sr_ep)) {
    muon::backbone::ControlClient sr_cli(ctx, sr_ep);
    const auto sres = sr_cli.call<muon::v1::GetStatusRequest, muon::v1::ScenarioReplayStatus>(
        "scenario_replay", "GetStatus", req, ropts);
    sr_cli.stop();
    if (sres.status.ok && sres.reply.state() == "playing") {
      conflict_reason_out =
          "Mutual exclusion violation: ScenarioReplayService is actively playing on " + sr_ep +
          ". Stop Scenario Replay before starting Live DAQ.";
      return false;
    }
  }
  return true;
}

}  // namespace muon::instrument::cli
