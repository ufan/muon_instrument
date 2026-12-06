#include <CLI/CLI.hpp>

#include <google/protobuf/util/json_util.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <nlohmann/json.hpp>

#include "muon/backbone/backbone.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/domains.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/telemetry.pb.h"

namespace {

using Json = nlohmann::json;

std::atomic<bool> g_stop_watch{false};

void OnSignal(int /*sig*/) { g_stop_watch.store(true, std::memory_order_release); }

template <typename TProto>
Json ProtoToJson(const TProto& msg) {
  std::string out;
  google::protobuf::util::JsonPrintOptions opt;
  opt.always_print_primitive_fields = true;
  opt.preserve_proto_field_names = true;
  if (google::protobuf::util::MessageToJsonString(msg, &out, opt).ok()) {
    auto parsed = Json::parse(out, nullptr, false);
    if (!parsed.is_discarded()) {
      return parsed;
    }
  }
  return Json::object();
}

void PrintRpcFailure(const muon::bb::RpcStatus& st, bool as_json) {
  if (as_json) {
    std::cout << Json{
        {"ok", false},
        {"status", st.status},
        {"error_code", st.error_code},
        {"detail", st.detail},
    }.dump(2) << "\n";
  } else {
    std::cerr << "RPC error (" << st.status << " " << st.error_code << "): " << st.detail << "\n";
  }
}

void PrintCommandResponse(const muon::v1::CommandResponse& rep, bool as_json) {
  if (as_json) {
    std::cout << ProtoToJson(rep).dump(2) << "\n";
  } else {
    std::cout << (rep.accepted() ? "ACCEPTED" : "REJECTED")
              << " state=" << rep.state()
              << (rep.error_code().empty() ? "" : (" error=" + rep.error_code()))
              << (rep.message().empty() ? "" : (" message=\"" + rep.message() + "\""))
              << (rep.action_summary().empty() ? "" : (" summary=" + rep.action_summary()))
              << "\n";
  }
}

std::string HealthName(muon::v1::Health h) {
  switch (h) {
    case muon::v1::HEALTH_OK: return "ok";
    case muon::v1::HEALTH_DEGRADED: return "degraded";
    case muon::v1::HEALTH_FAULT: return "fault";
    default: return "unspecified";
  }
}

std::string DecodeStatePayloadSummary(std::string_view topic, std::string_view payload, bool as_json) {
  auto fmt_proto = [&](const auto& msg) -> std::string {
    if (as_json) {
      return Json{{"topic", std::string(topic)}, {"data", ProtoToJson(msg)}}.dump();
    }
    return "[" + std::string(topic) + "] " + ProtoToJson(msg).dump();
  };

  if (topic == "coordinator/status") {
    muon::v1::CoordinatorStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "station/overview") {
    muon::v1::StationOverview m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "station/context") {
    muon::v1::ContextState m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "regime/status") {
    muon::v1::RegimeStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "daq/status") {
    muon::v1::DaqStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "pipeline/metrics") {
    muon::v1::PipelineMetricsSnapshot m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "domains/hv/status") {
    muon::v1::HvStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "domains/lv/status") {
    muon::v1::LvStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "domains/gas/status") {
    muon::v1::GasStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic.rfind("domains/env/", 0U) == 0U || topic == "domains/env/status") {
    muon::v1::EnvStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic.rfind("domains/vibration/", 0U) == 0U || topic == "domains/vibration/status") {
    muon::v1::VibrationStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "domains/pose/status") {
    muon::v1::PoseStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  }
  return as_json ? Json{{"topic", std::string(topic)}, {"raw", std::string(payload)}}.dump()
                 : ("[" + std::string(topic) + "] " + std::string(payload));
}

}  // namespace

int main(int argc, char** argv) {
  std::string station_rpc = "ipc:///tmp/muon_station_rpc.ipc";
  std::string station_state = "ipc:///tmp/muon_station_state.ipc";
  std::string daq_rpc = "ipc:///tmp/muon_daq_rpc.ipc";
  std::string pipe_rpc = "ipc:///tmp/muon_pipe_rpc.ipc";
  std::string regime_rpc;
  int timeout_ms = 2000;
  bool as_json = false;

  CLI::App app{"muonctl - Unified Muon v3 Backbone Operator CLI (Zero HTTP)"};
  app.require_subcommand(1);
  app.add_option("--station-rpc", station_rpc, "Station / coordinator Backbone RPC endpoint");
  app.add_option("--station-state", station_state, "Station Backbone StateBus XPUB endpoint");
  app.add_option("--daq-rpc", daq_rpc, "DAQ Backbone RPC endpoint");
  app.add_option("--pipe-rpc", pipe_rpc, "Online pipeline Backbone RPC endpoint");
  app.add_option("--regime-rpc", regime_rpc,
                 "Regime Backbone RPC endpoint (defaults to --station-rpc)");
  app.add_option("--timeout-ms", timeout_ms, "RPC call timeout in ms");
  app.add_flag("--json", as_json, "Output structured JSON");

  auto* sc_status = app.add_subcommand("status", "Show coordinator/station status");
  auto* sc_overview = app.add_subcommand("overview", "Show full StationOverview");
  auto* sc_start = app.add_subcommand("start-campaign", "Start autonomous campaign");
  auto* sc_stop = app.add_subcommand("stop-campaign", "Stop autonomous campaign");

  std::string mode_val = "manual";
  std::string mode_reason = "muonctl";
  std::uint32_t mode_revert_s = 0U;
  auto* sc_mode = app.add_subcommand("mode", "Switch autonomous <-> manual mode");
  sc_mode->add_option("target_mode", mode_val, "autonomous | manual")->required();
  sc_mode->add_option("--reason", mode_reason, "Reason");
  sc_mode->add_option("--auto-revert-s", mode_revert_s, "Optional auto-revert seconds");

  std::string lease_op = "status";
  std::string lease_holder = "muonctl";
  std::uint32_t lease_ttl = 60U;
  bool lease_manual = true;
  auto* sc_lease = app.add_subcommand("lease", "Inspect or manage station lease");
  sc_lease->add_option("op", lease_op, "status | acquire | release");
  sc_lease->add_option("--holder", lease_holder, "Lease holder");
  sc_lease->add_option("--ttl", lease_ttl, "Lease TTL seconds");
  sc_lease->add_flag("--manual,!--auto", lease_manual, "Acquire manual override lease");

  std::string ack_reason = "operator_ack";
  auto* sc_ack = app.add_subcommand("safety-ack", "Acknowledge cleared safety interlock");
  sc_ack->add_option("--reason", ack_reason, "Acknowledge reason");

  std::uint32_t bp_ttl = 60U;
  std::string bp_reason = "maintenance";
  std::string bp_op = "operator";
  std::vector<std::string> bp_scope;
  bool bp_cancel = false;
  std::string bp_target = "station";
  auto* sc_bypass = app.add_subcommand("bypass", "Arm or cancel TTL maintenance bypass");
  sc_bypass->add_option("--ttl", bp_ttl, "Bypass TTL seconds (0 cancels)");
  sc_bypass->add_option("--reason", bp_reason, "Maintenance reason");
  sc_bypass->add_option("--operator", bp_op, "Operator ID");
  sc_bypass->add_option("--scope", bp_scope, "Hazard scope(s)");
  sc_bypass->add_flag("--cancel", bp_cancel, "Cancel active bypass");
  sc_bypass->add_option("--target", bp_target, "Target service (station|hv|lv|gas|pose)");

  std::string sp_verb = "safe_standby";
  std::string sp_target = "station";
  std::string sp_reason = "operator_safety_preempt";
  auto* sc_preempt =
      app.add_subcommand("safety-preempt", "Issue lease-exempt downward safety preemption");
  sc_preempt->add_option("verb", sp_verb, "safe_standby | abort")->required();
  sc_preempt->add_option("--target", sp_target, "Target service (station|hv|lv|gas)");
  sc_preempt->add_option("--reason", sp_reason, "Preemption reason");

  std::string dom_name = "all";
  std::string dom_rpc_override;
  auto* sc_domains = app.add_subcommand("domains", "Inspect slow-control domain status");
  sc_domains->add_option("domain", dom_name, "all | lv | hv | gas | env/internal | env/external | vibration/internal | vibration/external | pose");
  sc_domains->add_option("--rpc", dom_rpc_override, "Override domain RPC endpoint");

  std::string hv_ch = "mesh_top";
  double hv_sp = 0.0;
  bool hv_enable = true;
  std::string hv_lease;
  std::string hv_rpc;
  auto* sc_hv_set = app.add_subcommand("hv-set", "Configure HV channel setpoint/enable");
  sc_hv_set->add_option("--channel", hv_ch, "Channel ID")->required();
  sc_hv_set->add_option("--setpoint-v", hv_sp, "Setpoint voltage (V)");
  sc_hv_set->add_flag("--enable,!--disable", hv_enable, "Enable or disable channel");
  sc_hv_set->add_option("--lease-token", hv_lease, "Optional lease token");
  sc_hv_set->add_option("--rpc", hv_rpc, "Override HV RPC endpoint");

  std::string lv_rail;
  bool lv_enable = true;
  std::string lv_lease;
  std::string lv_rpc;
  auto* sc_lv_set = app.add_subcommand("lv-set", "Enable/disable LV rail");
  sc_lv_set->add_option("--rail", lv_rail, "Rail ID")->required();
  sc_lv_set->add_flag("--enable,!--disable", lv_enable, "Enable or disable rail");
  sc_lv_set->add_option("--lease-token", lv_lease, "Optional lease token");
  sc_lv_set->add_option("--rpc", lv_rpc, "Override LV RPC endpoint");

  std::string gas_mode = "closed";
  double gas_flow = 0.0;
  std::string gas_lease;
  std::string gas_rpc;
  auto* sc_gas_set = app.add_subcommand("gas-set", "Configure gas mode/flow");
  sc_gas_set->add_option("--mode", gas_mode, "continuous | auto_cycle | closed | purge");
  sc_gas_set->add_option("--flow-sccm", gas_flow, "Flow setpoint (sccm)");
  sc_gas_set->add_option("--lease-token", gas_lease, "Optional lease token");
  sc_gas_set->add_option("--rpc", gas_rpc, "Override Gas RPC endpoint");

  std::string pose_rpc;
  auto* sc_pose_tare = app.add_subcommand("pose-tare", "Trigger guarded Pose tare");
  sc_pose_tare->add_option("--rpc", pose_rpc, "Override Pose RPC endpoint");

  std::string reg_op = "status";
  std::uint64_t reg_since = 0ULL;
  auto* sc_regime = app.add_subcommand("regime", "Query operational context or backfill");
  sc_regime->add_option("op", reg_op, "status | backfill");
  sc_regime->add_option("--since-id", reg_since, "Backfill cursor ID");

  std::string daq_op = "status";
  std::string daq_lease;
  std::string daq_work_mode;
  auto* sc_daq = app.add_subcommand("daq", "Inspect or command muon_daqd");
  sc_daq->add_option("op", daq_op, "status | prepare | connect | configure | start | stop | abort | reset");
  sc_daq->add_option("--work-mode", daq_work_mode, "baseline | cosmic (for configure/start)");
  sc_daq->add_option("--lease-token", daq_lease, "Lease token");

  std::string pipe_op = "status";
  std::string pipe_stage;
  bool pipe_tap_en = true;
  double pipe_max_hz = 10.0;
  auto* sc_pipe = app.add_subcommand("pipeline", "Inspect muon_online_pipe or configure tap");
  sc_pipe->add_option("op", pipe_op, "status | tap");
  sc_pipe->add_option("--stage", pipe_stage, "Stage ID for tap");
  sc_pipe->add_flag("--enable,!--disable", pipe_tap_en, "Enable or disable tap");
  sc_pipe->add_option("--max-hz", pipe_max_hz, "Max tap rate Hz");

  std::vector<std::string> watch_eps;
  std::vector<std::string> watch_prefixes;
  int watch_count = 0;
  int watch_duration_ms = 0;
  auto* sc_watch = app.add_subcommand("watch", "Stream live Backbone StateBus topics");
  sc_watch->add_option("--endpoint", watch_eps, "StateBus XPUB endpoint(s)");
  sc_watch->add_option("--prefix", watch_prefixes, "Topic prefix filter(s)");
  sc_watch->add_option("--count", watch_count, "Stop after N messages (0 = infinite)");
  sc_watch->add_option("--duration-ms", watch_duration_ms, "Stop after N ms (0 = infinite)");

  CLI11_PARSE(app, argc, argv);

  const std::string resolved_regime_rpc = regime_rpc.empty() ? station_rpc : regime_rpc;
  auto make_opts = [&]() {
    muon::bb::RpcCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(std::max(100, timeout_ms));
    return ropts;
  };

  auto is_inproc = [](std::string_view ep) { return ep.rfind("inproc://", 0U) == 0U; };
  muon::bb::BackboneContext ctx(is_inproc(station_rpc) ? 0 : 1);
  int exit_code = 0;

  if (*sc_status) {
    muon::bb::RpcClient rpc(ctx, station_rpc);
    muon::v1::CommandRequest req;
    req.set_command("GetStatus");
    const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::CoordinatorStatus>(
        "station", "GetStatus", req, make_opts());
    if (!res.status.ok) {
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else if (as_json) {
      std::cout << ProtoToJson(res.reply).dump(2) << "\n";
    } else {
      const auto& c = res.reply;
      std::cout << "Station: instance=" << c.identity().instance_id()
                << " target=" << c.identity().target_id()
                << " health=" << HealthName(c.health())
                << " safety=" << c.safety_state()
                << " lifecycle=" << c.lifecycle_state()
                << " context=" << c.context_state()
                << " run=" << (c.current_run_id().empty() ? "-" : c.current_run_id())
                << " threshold_epoch=" << c.threshold_epoch_id()
                << " bypass=" << (c.maintenance_bypass().active() ? "active" : "off")
                << "\n";
    }
  } else if (*sc_overview) {
    muon::bb::RpcClient rpc(ctx, station_rpc);
    muon::v1::CommandRequest req;
    req.set_command("GetOverview");
    const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::StationOverview>(
        "station", "GetOverview", req, make_opts());
    if (!res.status.ok) {
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else if (as_json) {
      std::cout << ProtoToJson(res.reply).dump(2) << "\n";
    } else {
      const auto& ov = res.reply;
      std::cout << "Overview: coordinator=" << ov.coordinator().lifecycle_state()
                << " safety=" << ov.coordinator().safety_state()
                << " hv=" << HealthName(ov.hv().health())
                << " lv=" << HealthName(ov.lv().health())
                << " gas=" << HealthName(ov.gas().health())
                << " envs=" << ov.envs_size()
                << " vibrations=" << ov.vibrations_size()
                << " regime=" << ov.regime().state().regime_label()
                << "\n";
    }
  } else if (*sc_start) {
    muon::bb::RpcClient rpc(ctx, station_rpc);
    muon::v1::CommandRequest req;
    req.set_command("StartCampaign");
    req.set_issued_by("muonctl");
    const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::CommandResponse>(
        "station", "StartCampaign", req, make_opts());
    if (!res.status.ok) {
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else {
      PrintCommandResponse(res.reply, as_json);
    }
  } else if (*sc_stop) {
    muon::bb::RpcClient rpc(ctx, station_rpc);
    muon::v1::CommandRequest req;
    req.set_command("StopCampaign");
    req.set_issued_by("muonctl");
    const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::CommandResponse>(
        "station", "StopCampaign", req, make_opts());
    if (!res.status.ok) {
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else {
      PrintCommandResponse(res.reply, as_json);
    }
  } else if (*sc_mode) {
    muon::bb::RpcClient rpc(ctx, station_rpc);
    muon::v1::CommandRequest req;
    req.set_command("SetMode");
    req.set_issued_by("muonctl");
    Json p = {{"mode", mode_val}, {"reason", mode_reason}};
    if (mode_revert_s > 0U) p["auto_revert_seconds"] = mode_revert_s;
    req.set_json_params(p.dump());
    const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::CommandResponse>(
        "station", "SetMode", req, make_opts());
    if (!res.status.ok) {
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else {
      PrintCommandResponse(res.reply, as_json);
    }
  } else if (*sc_lease) {
    muon::bb::RpcClient rpc(ctx, station_rpc);
    if (lease_op == "acquire") {
      muon::v1::AcquireLeaseRequest req;
      req.set_holder(lease_holder);
      req.set_ttl_seconds(lease_ttl);
      req.set_manual_override(lease_manual);
      const auto res = rpc.call<muon::v1::AcquireLeaseRequest, muon::v1::CommandResponse>(
          "station", "AcquireLease", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        PrintCommandResponse(res.reply, as_json);
      }
    } else {
      muon::v1::CommandRequest req;
      req.set_command("ManageLease");
      req.set_json_params(
          Json{{"action", lease_op}, {"ttl_seconds", lease_ttl}, {"reason", "muonctl"}}.dump());
      const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::CommandResponse>(
          "station", "ManageLease", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        PrintCommandResponse(res.reply, as_json);
      }
    }
  } else if (*sc_ack) {
    muon::bb::RpcClient rpc(ctx, station_rpc);
    muon::v1::CommandRequest req;
    req.set_command("SafetyAck");
    req.set_issued_by("muonctl");
    req.set_json_params(Json{{"reason", ack_reason}}.dump());
    const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::CommandResponse>(
        "station", "SafetyAck", req, make_opts());
    if (!res.status.ok) {
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else {
      PrintCommandResponse(res.reply, as_json);
    }
  } else if (*sc_bypass) {
    muon::bb::RpcClient rpc(ctx, station_rpc);
    muon::v1::CommandRequest req;
    req.set_command("SafetyBypass");
    req.set_issued_by(bp_op);
    const std::uint32_t eff_ttl = bp_cancel ? 0U : bp_ttl;
    req.set_json_params(Json{{"ttl_seconds", eff_ttl},
                             {"reason", bp_reason},
                             {"operator_id", bp_op},
                             {"scope", bp_scope}}
                            .dump());
    const std::string method = (bp_target == "station") ? "SafetyBypass" : "SetBypass";
    const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::CommandResponse>(
        bp_target, method, req, make_opts());
    if (!res.status.ok) {
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else {
      PrintCommandResponse(res.reply, as_json);
    }
  } else if (*sc_preempt) {
    muon::bb::RpcClient rpc(ctx, station_rpc);
    muon::v1::SafetyCommandRequest req;
    req.set_verb(sp_verb == "abort" ? muon::v1::SAFETY_PREEMPTION_ABORT
                                    : muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
    req.set_issued_by("muonctl");
    req.set_reason(sp_reason);
    const std::string method = (sp_target == "station") ? "SafetyPreempt" : "SafetyCommand";
    const auto res = rpc.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
        sp_target, method, req, make_opts());
    if (!res.status.ok) {
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else {
      PrintCommandResponse(res.reply, as_json);
    }
  } else if (*sc_domains) {
    const std::string target_ep = dom_rpc_override.empty() ? station_rpc : dom_rpc_override;
    muon::bb::RpcClient rpc(ctx, target_ep);
    std::vector<std::string> targets;
    if (dom_name == "all") {
      targets = {"lv",           "hv",           "gas",          "env/internal",
                 "env/external", "vibration/internal", "vibration/external", "pose"};
    } else {
      targets = {dom_name};
    }
    Json out_map = Json::object();
    for (const auto& d : targets) {
      muon::v1::CommandRequest req;
      req.set_command("GetStatus");
      if (d == "lv") {
        auto r = rpc.call<muon::v1::CommandRequest, muon::v1::LvStatus>(d, "GetStatus", req, make_opts());
        if (r.status.ok) out_map[d] = ProtoToJson(r.reply);
      } else if (d == "hv") {
        auto r = rpc.call<muon::v1::CommandRequest, muon::v1::HvStatus>(d, "GetStatus", req, make_opts());
        if (r.status.ok) out_map[d] = ProtoToJson(r.reply);
      } else if (d == "gas") {
        auto r = rpc.call<muon::v1::CommandRequest, muon::v1::GasStatus>(d, "GetStatus", req, make_opts());
        if (r.status.ok) out_map[d] = ProtoToJson(r.reply);
      } else if (d.rfind("env", 0U) == 0U) {
        auto r = rpc.call<muon::v1::CommandRequest, muon::v1::EnvStatus>(d, "GetStatus", req, make_opts());
        if (r.status.ok) out_map[d] = ProtoToJson(r.reply);
      } else if (d.rfind("vibration", 0U) == 0U) {
        auto r = rpc.call<muon::v1::CommandRequest, muon::v1::VibrationStatus>(d, "GetStatus", req, make_opts());
        if (r.status.ok) out_map[d] = ProtoToJson(r.reply);
      } else if (d == "pose") {
        auto r = rpc.call<muon::v1::CommandRequest, muon::v1::PoseStatus>(d, "GetStatus", req, make_opts());
        if (r.status.ok) out_map[d] = ProtoToJson(r.reply);
      }
    }
    if (as_json) {
      std::cout << out_map.dump(2) << "\n";
    } else {
      for (auto it = out_map.begin(); it != out_map.end(); ++it) {
        std::cout << it.key() << ": " << it.value().dump() << "\n";
      }
    }
    if (out_map.empty()) exit_code = 1;
  } else if (*sc_hv_set) {
    muon::bb::RpcClient rpc(ctx, hv_rpc.empty() ? station_rpc : hv_rpc);
    muon::v1::HvSetChannelRequest req;
    req.set_channel_id(hv_ch);
    req.set_enable(hv_enable);
    req.set_setpoint_v(hv_sp);
    req.set_issued_by("muonctl");
    req.set_lease_token(hv_lease);
    const auto res = rpc.call<muon::v1::HvSetChannelRequest, muon::v1::CommandResponse>(
        "hv", "SetChannel", req, make_opts());
    if (!res.status.ok) {
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else {
      PrintCommandResponse(res.reply, as_json);
    }
  } else if (*sc_lv_set) {
    muon::bb::RpcClient rpc(ctx, lv_rpc.empty() ? station_rpc : lv_rpc);
    muon::v1::LvSetRailRequest req;
    req.set_rail_id(lv_rail);
    req.set_enable(lv_enable);
    req.set_issued_by("muonctl");
    req.set_lease_token(lv_lease);
    const auto res = rpc.call<muon::v1::LvSetRailRequest, muon::v1::CommandResponse>(
        "lv", "SetRail", req, make_opts());
    if (!res.status.ok) {
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else {
      PrintCommandResponse(res.reply, as_json);
    }
  } else if (*sc_gas_set) {
    muon::bb::RpcClient rpc(ctx, gas_rpc.empty() ? station_rpc : gas_rpc);
    muon::v1::GasCommandRequest req;
    if (gas_mode == "continuous") req.set_mode(muon::v1::GAS_MODE_CONTINUOUS);
    else if (gas_mode == "auto_cycle") req.set_mode(muon::v1::GAS_MODE_AUTO_CYCLE);
    else if (gas_mode == "purge") req.set_mode(muon::v1::GAS_MODE_PURGE);
    else req.set_mode(muon::v1::GAS_MODE_CLOSED);
    req.set_flow_set_sccm(gas_flow);
    req.set_issued_by("muonctl");
    req.set_lease_token(gas_lease);
    const auto res = rpc.call<muon::v1::GasCommandRequest, muon::v1::CommandResponse>(
        "gas", "Command", req, make_opts());
    if (!res.status.ok) {
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else {
      PrintCommandResponse(res.reply, as_json);
    }
  } else if (*sc_pose_tare) {
    muon::bb::RpcClient rpc(ctx, pose_rpc.empty() ? station_rpc : pose_rpc);
    muon::v1::CommandRequest req;
    req.set_command("tare");
    req.set_issued_by("muonctl");
    const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::CommandResponse>(
        "pose", "Tare", req, make_opts());
    if (!res.status.ok) {
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else {
      PrintCommandResponse(res.reply, as_json);
    }
  } else if (*sc_regime) {
    muon::bb::RpcClient rpc(ctx, resolved_regime_rpc);
    if (reg_op == "backfill") {
      muon::v1::CommandRequest req;
      req.set_command("GetBackfill");
      req.set_json_params(Json{{"since_id", reg_since}, {"limit", 500}}.dump());
      const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::CommandResponse>(
          "regime", "GetBackfill", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        std::cout << res.reply.action_summary() << "\n";
      }
    } else {
      muon::v1::CommandRequest req;
      req.set_command("GetStatus");
      const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::RegimeStatus>(
          "regime", "GetStatus", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else if (as_json) {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      } else {
        const auto& s = res.reply.state();
        std::cout << "Regime: label=" << s.regime_label()
                  << " ring=" << s.ring_no()
                  << " confidence=" << s.confidence()
                  << " disagreement=" << (s.disagreement_active() ? "true" : "false")
                  << "\n";
      }
    }
  } else if (*sc_daq) {
    muon::bb::RpcClient rpc(ctx, daq_rpc);
    if (daq_op == "status") {
      muon::v1::CommandRequest req;
      req.set_command("GetStatus");
      const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::DaqStatus>(
          "daq", "GetStatus", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else if (as_json) {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      } else {
        std::cout << "DAQ: state=" << static_cast<int>(res.reply.state())
                  << " run_id=" << (res.reply.run_id().empty() ? "-" : res.reply.run_id())
                  << " valid_frames=" << res.reply.valid_frames()
                  << " dropped=" << res.reply.dropped_frames()
                  << "\n";
      }
    } else if (daq_op == "start") {
      muon::v1::DaqStartRunRequest req;
      req.set_lease_token(daq_lease);
      if (daq_work_mode == "baseline") req.set_mode(muon::v1::DAQ_MODE_BASELINE);
      else if (daq_work_mode == "cosmic") req.set_mode(muon::v1::DAQ_MODE_COSMIC);
      const auto res = rpc.call<muon::v1::DaqStartRunRequest, muon::v1::CommandResponse>(
          "daq", "StartRun", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        PrintCommandResponse(res.reply, as_json);
      }
    } else if (daq_op == "stop") {
      muon::v1::DaqStopRunRequest req;
      req.set_reason("muonctl_stop");
      req.set_lease_token(daq_lease);
      const auto res = rpc.call<muon::v1::DaqStopRunRequest, muon::v1::CommandResponse>(
          "daq", "StopRun", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        PrintCommandResponse(res.reply, as_json);
      }
    } else {
      std::string method = daq_op;
      if (!method.empty()) method[0] = static_cast<char>(std::toupper(method[0]));
      muon::v1::CommandRequest req;
      req.set_command(method);
      req.set_issued_by("muonctl");
      req.set_lease_token(daq_lease);
      if (daq_op == "configure" && !daq_work_mode.empty()) {
        req.set_json_params(Json{{"work_mode", daq_work_mode}}.dump());
      }
      const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::CommandResponse>(
          "daq", method, req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        PrintCommandResponse(res.reply, as_json);
      }
    }
  } else if (*sc_pipe) {
    muon::bb::RpcClient rpc(ctx, pipe_rpc);
    if (pipe_op == "tap") {
      muon::v1::ConfigureTapRequest req;
      req.set_stage_id(pipe_stage);
      req.set_enable(pipe_tap_en);
      req.set_max_rate_hz(pipe_max_hz);
      req.set_policy(muon::v1::TAP_POLICY_LATEST_HZ);
      const auto res = rpc.call<muon::v1::ConfigureTapRequest, muon::v1::CommandResponse>(
          "pipeline", "ConfigureTap", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        PrintCommandResponse(res.reply, as_json);
      }
    } else {
      muon::v1::CommandRequest req;
      req.set_command("GetStatus");
      const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::PipelineMetricsSnapshot>(
          "pipeline", "GetStatus", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else if (as_json) {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      } else {
        std::cout << "Pipeline: name=" << res.reply.pipeline_name()
                  << " frames=" << res.reply.total_frames()
                  << " events=" << res.reply.total_events()
                  << " tracks=" << res.reply.total_tracks()
                  << " event_rate_hz=" << res.reply.event_rate_hz()
                  << "\n";
      }
    }
  } else if (*sc_watch) {
    std::signal(SIGINT, OnSignal);
    std::signal(SIGTERM, OnSignal);
    if (watch_eps.empty()) watch_eps.push_back(station_state);
    if (watch_prefixes.empty()) {
      watch_prefixes = {"coordinator/", "station/", "domains/", "regime/", "daq/", "pipeline/"};
    }

    std::atomic<int> seen{0};
    std::vector<std::unique_ptr<muon::bb::StateSubscriber>> subs;
    for (const auto& ep : watch_eps) {
      auto sub = std::make_unique<muon::bb::StateSubscriber>(ctx, ep);
      for (const auto& pfx : watch_prefixes) sub->subscribe(pfx);
      sub->set_handler([&](std::string_view topic, std::string_view payload) {
        std::cout << DecodeStatePayloadSummary(topic, payload, as_json) << std::endl;
        const int n = seen.fetch_add(1, std::memory_order_relaxed) + 1;
        if (watch_count > 0 && n >= watch_count) {
          g_stop_watch.store(true, std::memory_order_release);
        }
      });
      sub->start();
      subs.push_back(std::move(sub));
    }

    const auto start_tp = std::chrono::steady_clock::now();
    while (!g_stop_watch.load(std::memory_order_acquire)) {
      if (watch_duration_ms > 0) {
        const auto el = std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::steady_clock::now() - start_tp)
                            .count();
        if (el >= watch_duration_ms) break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    for (auto& s : subs) {
      s->stop();
    }
  }

  ctx.shutdown();
  return exit_code;
}
