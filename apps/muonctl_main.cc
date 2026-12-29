#include <CLI/CLI.hpp>

#include <google/protobuf/util/json_util.h>

#include <fcntl.h>
#include <pwd.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <nlohmann/json.hpp>

#include "muon/backbone/backbone.hh"
#include "muon/daq/hmi/daq_hmi.hh"
#include "muon/instrument/cli_config_env.hh"
#include "muon/instrument/overview_helpers.hh"
#include "muon/instrument_core/types.hh"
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
#include "muonctl_gateway.hh"
#include "muonctl_hw.hh"
#include "muonctl_shell.hh"
#include "muonctl_support.hh"
#include "muonctl_tui.hh"

namespace {

using Json = nlohmann::json;

std::atomic<bool> g_stop_watch{false};

void OnSignal(int /*sig*/) { g_stop_watch.store(true, std::memory_order_release); }

class ScopedWatchSignalGuard {
 public:
  ScopedWatchSignalGuard() noexcept {
    g_stop_watch.store(false, std::memory_order_release);
    struct sigaction sa{};
    sa.sa_handler = OnSignal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;  // Non-SA_RESTART so foreground streaming aborts cleanly on Ctrl-C
    if (::sigaction(SIGINT, &sa, &prev_int_) == 0) {
      has_int_ = true;
    }
    if (::sigaction(SIGTERM, &sa, &prev_term_) == 0) {
      has_term_ = true;
    }
  }

  ~ScopedWatchSignalGuard() noexcept {
    if (has_int_) {
      (void)::sigaction(SIGINT, &prev_int_, nullptr);
    }
    if (has_term_) {
      (void)::sigaction(SIGTERM, &prev_term_, nullptr);
    }
  }

  ScopedWatchSignalGuard(const ScopedWatchSignalGuard&) = delete;
  ScopedWatchSignalGuard& operator=(const ScopedWatchSignalGuard&) = delete;

 private:
  struct sigaction prev_int_{};
  struct sigaction prev_term_{};
  bool has_int_{false};
  bool has_term_{false};
};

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

void PrintRpcFailure(const muon::backbone::ControlStatus& st, bool as_json) {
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

  if (topic == "state/instrument/status") {
    muon::v1::InstrumentStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "event/instrument/journal") {
    muon::v1::JournalEntry m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "state/instrument/actions") {
    muon::v1::ListActionsResponse m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "state/instrument/capabilities") {
    muon::v1::CapabilityDescriptor m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "state/instrument/overview") {
    muon::v1::StationOverview m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "state/instrument/alarms") {
    muon::v1::AlarmRecord m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "state/regime/status") {
    muon::v1::RegimeStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "state/daq/status" ||
             (topic.rfind("state/daq/", 0U) == 0U && topic.size() > 17U &&
              topic.substr(topic.size() - 7U) == "/status")) {
    muon::v1::DaqStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "state/daq_replay/status") {
    muon::v1::ReplayStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "state/pipeline/metrics") {
    muon::v1::PipelineMetricsSnapshot m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "state/pipeline/recordings") {
    muon::v1::GetRecordingsResponse m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic.rfind("tap/pipeline/", 0U) == 0U ||
             topic.rfind("state/pipeline/tracks", 0U) == 0U) {
    muon::v1::PipelineTapSample m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "state/hil_sim/status") {
    muon::v1::ScenarioReplayStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "state/domain/hv/status") {
    muon::v1::HvStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "state/domain/lv/status") {
    muon::v1::LvStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "state/domain/gas/status") {
    muon::v1::GasStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic.rfind("state/domain/env/", 0U) == 0U) {
    muon::v1::EnvStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic.rfind("state/domain/vibration/", 0U) == 0U) {
    muon::v1::VibrationStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "state/domain/pose/status") {
    muon::v1::PoseStatus m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  } else if (topic == "state/workbench_replay/session") {
    muon::v1::ReplaySessionSnapshot m;
    if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) return fmt_proto(m);
  }
  const bool printable_ascii = std::all_of(payload.begin(), payload.end(), [](unsigned char c) {
    return (c >= 0x20U && c < 0x7FU) || c == '\n' || c == '\r' || c == '\t';
  });
  const std::string safe_raw = printable_ascii
                                   ? std::string(payload)
                                   : ("<binary bytes=" + std::to_string(payload.size()) + ">");
  return as_json ? Json{{"topic", std::string(topic)}, {"raw", safe_raw}}.dump()
                 : ("[" + std::string(topic) + "] " + safe_raw);
}

std::string ResolveBreakGlassReason(int argc, char** argv, std::string_view bg_opt) {
  if (!bg_opt.empty()) {
    return std::string(bg_opt);
  }
  for (int i = 1; i < argc; ++i) {
    const std::string_view arg(argv[i]);
    if (arg == "--reason" && (i + 1) < argc) {
      return std::string(argv[i + 1]);
    }
    if (arg.rfind("--reason=", 0U) == 0U) {
      return std::string(arg.substr(9U));
    }
  }
  return {};
}

bool IsLocalIpcEndpoint(std::string_view ep) noexcept {
  return ep.rfind("ipc://", 0U) == 0U;
}

bool RejectNonLocalBreakGlass(std::string_view ep, bool as_json) {
  if (IsLocalIpcEndpoint(ep)) return false;
  muon::backbone::ControlStatus st = muon::backbone::ControlStatus::Error(
      403, "BREAK_GLASS_LOCAL_ONLY",
      "ERROR_CODE_BREAK_GLASS_LOCAL_ONLY: --break-glass requires a local ipc:// Unix socket "
      "endpoint (refused endpoint '" +
          std::string(ep) + "')",
      "Break-Glass Local Only");
  PrintRpcFailure(st, as_json);
  return true;
}

std::string CurrentLocalUsername() {
  const uid_t uid = ::geteuid();
  if (struct passwd* pw = ::getpwuid(uid)) {
    if (pw->pw_name != nullptr && pw->pw_name[0] != '\0') {
      return std::string(pw->pw_name);
    }
  }
  return "uid-" + std::to_string(static_cast<unsigned long>(uid));
}

std::string ResolveBreakGlassJournalPath(const std::string& explicit_path) {
  if (!explicit_path.empty()) return explicit_path;
  if (const char* env_p = std::getenv("MUON_BREAK_GLASS_JOURNAL"); env_p && env_p[0] != '\0') {
    return std::string(env_p);
  }
  const char* xdg = std::getenv("XDG_STATE_HOME");
  const std::filesystem::path base =
      (xdg && xdg[0] != '\0') ? std::filesystem::path(xdg) : std::filesystem::path("/tmp");
  return (base / "muon" / "break_glass_journal.jsonl").string();
}

void WriteBreakGlassJournalEntry(const std::string& explicit_path,
                                 std::string_view target,
                                 std::string_view verb,
                                 std::string_view reason,
                                 bool accepted,
                                 std::string_view detail) {
  const std::string jpath = ResolveBreakGlassJournalPath(explicit_path);
  std::error_code ec;
  const std::filesystem::path p(jpath);
  if (!p.parent_path().empty()) {
    std::filesystem::create_directories(p.parent_path(), ec);
  }
  const int fd = ::open(jpath.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0600);
  if (fd < 0) return;
  (void)::fchmod(fd, 0600);
  const auto now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                          std::chrono::system_clock::now().time_since_epoch())
                          .count();
  const Json row = {
      {"utc_ns", now_ns},
      {"uid", static_cast<std::uint64_t>(::geteuid())},
      {"user", CurrentLocalUsername()},
      {"target", std::string(target)},
      {"verb", std::string(verb)},
      {"reason", std::string(reason)},
      {"accepted", accepted},
      {"detail", std::string(detail)},
  };
  const std::string line = row.dump() + "\n";
  const ssize_t wr = ::write(fd, line.data(), line.size());
  (void)wr;
  ::close(fd);
}

void NotifyStationBreakGlassIfReachable(muon::backbone::BackboneContext& ctx,
                                        std::string_view station_rpc,
                                        int timeout_ms,
                                        std::string_view reason) {
  if (!IsLocalIpcEndpoint(station_rpc) || !muon::instrument::cli::IsEndpointLikelyReachable(station_rpc)) {
    return;
  }
  muon::backbone::ControlClient srpc(ctx, std::string(station_rpc));
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(std::max(100, timeout_ms));
  ropts.auth_source = "local_break_glass";
  ropts.role = "break_glass";
  ropts.caller = "muonctl:break_glass";

  muon::v1::RequestAuthorityRequest areq;
  areq.set_kind(muon::v1::AUTHORITY_KIND_BREAK_GLASS);
  areq.set_principal(CurrentLocalUsername());
  areq.set_reason(reason.empty() ? std::string{"local_break_glass"} : std::string(reason));
  areq.set_preempt_existing(true);
  const auto ares = srpc.call<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
      "instrument", "RequestAuthority", areq, ropts);
  if (ares.status.ok && ares.reply.granted() && !ares.reply.authority_token().empty()) {
    muon::v1::ReleaseAuthorityRequest rreq;
    rreq.set_authority_token(ares.reply.authority_token());
    rreq.set_reason("break_glass_recovery_completed");
    (void)srpc.call<muon::v1::ReleaseAuthorityRequest, muon::v1::ReleaseAuthorityResponse>(
        "instrument", "ReleaseAuthority", rreq, ropts);
  }
  srpc.stop();
}

int RunMuonctlInvocation(int argc,
                         char** argv,
                         bool allow_tty_auto_shell,
                         std::string_view inherited_authority_token);

int DispatchMuonctlFromShell(const std::vector<std::string>& args,
                             std::string_view default_authority_token) {
  std::vector<std::string> storage;
  storage.reserve(args.size() + 1U);
  storage.emplace_back("muonctl");
  storage.insert(storage.end(), args.begin(), args.end());

  std::vector<char*> ptrs;
  ptrs.reserve(storage.size() + 1U);
  for (auto& s : storage) {
    ptrs.push_back(s.data());
  }
  ptrs.push_back(nullptr);
  return RunMuonctlInvocation(
      static_cast<int>(storage.size()), ptrs.data(), /*allow_tty_auto_shell=*/false,
      default_authority_token);
}

int RunMuonctlInvocation(int argc,
                         char** argv,
                         bool allow_tty_auto_shell,
                         std::string_view inherited_authority_token) {
  g_stop_watch.store(false, std::memory_order_release);

  std::string topology_path;
  std::string station_rpc = "ipc:///tmp/muon-station.control.ipc";
  std::string global_rpc;
  std::string station_state = "ipc:///tmp/muon-station.state.ipc";
  std::string global_state_sub;
  std::string daq_rpc = "ipc:///tmp/muon-daq.control.ipc";
  std::string pipe_rpc = "ipc:///tmp/muon-pipe.control.ipc";
  std::string pipe_state = "ipc:///tmp/muon-pipe.state.ipc";
  std::string regime_rpc;
  std::string replay_rpc = "ipc:///tmp/muon-daq-replay.control.ipc";
  std::string gateway_url;
  std::string gateway_token;
  int timeout_ms = 2000;
  bool as_json = false;

  const bool interactive_zero_cmd_eligible =
      allow_tty_auto_shell && (::isatty(STDIN_FILENO) != 0) && (::isatty(STDOUT_FILENO) != 0);

  CLI::App app{"muonctl - Unified Muon v3 Operator CLI, Conversational REPL & Tunnel TUI"};
  muon::instrument::ConfigureCliConfigFile(
      app, "--config", "MUONCTL_CONFIG", "Read CLI options from INI/TOML config file", argc, argv);
  app.fallthrough();
  if (interactive_zero_cmd_eligible) {
    app.require_subcommand(0, 1);
  } else {
    app.require_subcommand(1);
  }

  auto* opt_topology =
      app.add_option("--topology", topology_path,
                     "StationTopology TOML path (auto-discovers MUON_STATION_TOPOLOGY -> "
                     "./station_topology.toml -> /etc/muon/station_topology.toml)");
  auto* opt_station_rpc =
      app.add_option("--station-control,--station-rpc", station_rpc,
                     "Station / coordinator Backbone ControlBus endpoint")
          ->envname("MUON_STATION_CONTROL");
  auto* opt_global_rpc =
      app.add_option("--control-endpoint,--rpc", global_rpc,
                     "Explicit Backbone ControlBus endpoint override");
  auto* opt_station_state =
      app.add_option("--station-state", station_state, "Station Backbone StateBus XPUB endpoint")
          ->envname("MUON_STATION_STATE");
  auto* opt_state_sub =
      app.add_option("--state-sub", global_state_sub,
                     "Explicit Backbone StateBus subscriber endpoint override");
  auto* opt_daq_rpc =
      app.add_option("--daq-control,--daq-rpc", daq_rpc, "DAQ Backbone ControlBus endpoint")
          ->envname("MUON_DAQ_CONTROL");
  auto* opt_pipe_rpc =
      app.add_option("--pipe-control,--pipe-rpc", pipe_rpc,
                     "Online pipeline Backbone ControlBus endpoint")
          ->envname("MUON_PIPE_CONTROL");
  auto* opt_pipe_state =
      app.add_option("--pipe-state", pipe_state, "Online pipeline StateBus XPUB endpoint")
          ->envname("MUON_PIPE_STATE");
  auto* opt_regime_rpc =
      app.add_option("--regime-control,--regime-rpc", regime_rpc,
                     "Regime Backbone ControlBus endpoint (defaults to topology or --station-control)")
          ->envname("MUON_REGIME_CONTROL");
  auto* opt_replay_rpc =
      app.add_option("--replay-control,--replay-rpc", replay_rpc,
                     "ReplayService Backbone ControlBus endpoint")
          ->envname("MUON_REPLAY_CONTROL");
  auto* opt_gateway_url =
      app.add_option("--url,-u", gateway_url,
                     "Remote muon-gatewayd base URL (env MUON_GATEWAY_URL used by `muonctl gateway` or when no local IPC socket exists)");
  auto* opt_gateway_token =
      app.add_option("--token,--gateway-token,--control-token", gateway_token,
                     "Control Bearer token for remote muon-gatewayd HTTP/WS operations")
          ->envname("MUON_CONTROL_TOKEN");
  auto* opt_timeout_ms = app.add_option("--timeout-ms", timeout_ms, "ControlBus/HTTP call timeout in ms")
                             ->envname("MUONCTL_TIMEOUT_MS");
  app.add_flag("--json", as_json, "Output structured JSON")
      ->envname("MUONCTL_JSON");
  bool break_glass = false;
  std::string break_glass_reason;
  std::string break_glass_journal_path;
  app.add_flag("--break-glass", break_glass,
               "Tier-4 local kernel SO_PEERCRED emergency bypass (ipc:// only; writes 0600 journal)");
  app.add_option("--break-glass-reason", break_glass_reason,
                 "Mandatory non-empty reason when --break-glass is used");
  app.add_option("--break-glass-journal", break_glass_journal_path,
                 "Override 0600 JSONL audit journal path for --break-glass");

  auto* sc_status = app.add_subcommand("status", "Show instrument status");
  auto* sc_overview = app.add_subcommand("overview", "Show full StationOverview");
  auto* sc_start = app.add_subcommand("start-campaign", "Start autonomous campaign");
  auto* sc_stop = app.add_subcommand("stop-campaign", "Stop autonomous campaign");

  std::string cal_kind = "full";
  double cal_k_sigma = 0.0;
  std::uint32_t cal_duration_s = 0U;
  auto* sc_cal = app.add_subcommand("run-calibration", "Trigger on-demand baseline/threshold calibration");
  auto* opt_cal_kind = sc_cal->add_option("--kind", cal_kind, "baseline | thresholds | full | alignment");
  (void)opt_cal_kind;
  auto* opt_cal_ksig = sc_cal->add_option("--k-sigma", cal_k_sigma, "Override threshold k_sigma");
  auto* opt_cal_dur = sc_cal->add_option("--duration-s", cal_duration_s, "Override baseline duration (s)");

  std::string mode_val = "manual";
  std::string mode_reason = "muonctl";
  std::uint32_t mode_revert_s = 0U;
  auto* sc_mode = app.add_subcommand("mode", "Switch autonomous <-> manual mode");
  sc_mode->add_option("target_mode", mode_val, "autonomous | manual | maintenance")->required();
  sc_mode->add_option("--reason", mode_reason, "Reason");
  sc_mode->add_option("--auto-revert-s", mode_revert_s, "Optional auto-revert seconds (uses RequestAuthority)");

  std::string lease_op = "status";
  std::string lease_holder = "muonctl";
  std::string lease_token;
  std::uint32_t lease_ttl = 60U;
  bool lease_manual = true;
  std::string lease_target = "instrument";
  auto* sc_lease = app.add_subcommand("lease", "Inspect or manage instrument authority / domain lease");
  sc_lease->add_option("op", lease_op, "status | acquire | renew | release | reclaim");
  sc_lease->add_option("--holder", lease_holder, "Lease / authority holder");
  sc_lease->add_option("--token", lease_token, "Lease / authority token");
  sc_lease->add_option("--ttl", lease_ttl, "Lease TTL seconds");
  sc_lease->add_flag("--manual,!--auto", lease_manual, "Acquire manual override authority");
  sc_lease->add_option("--target", lease_target, "Target service (instrument|daq|regime|hv|lv|gas|env|vibration|pose)");

  std::string ack_reason = "operator_ack";
  auto* sc_ack = app.add_subcommand("safety-ack", "Acknowledge cleared safety interlock");
  sc_ack->add_option("--reason", ack_reason, "Acknowledge reason");

  std::string fr_reason = "operator_fault_reset";
  std::string fr_token;
  auto* sc_fault_reset =
      app.add_subcommand("fault-reset", "Clear latched instrument lifecycle fault");
  sc_fault_reset->add_option("--reason", fr_reason, "Fault reset reason");
  sc_fault_reset->add_option("--token,--lease-token", fr_token,
                             "Optional authority / lease token");

  std::uint32_t bp_ttl = 60U;
  std::string bp_reason = "maintenance";
  std::string bp_op = "operator";
  bool bp_cancel = false;
  std::string bp_target = "instrument";
  auto* sc_bypass = app.add_subcommand("bypass", "Arm or cancel TTL maintenance bypass");
  sc_bypass->add_option("--ttl", bp_ttl, "Bypass TTL seconds (0 cancels)");
  sc_bypass->add_option("--reason", bp_reason, "Maintenance reason");
  sc_bypass->add_option("--operator", bp_op, "Operator ID");
  sc_bypass->add_flag("--cancel", bp_cancel, "Cancel active bypass");
  sc_bypass->add_option("--target", bp_target, "Target service (instrument|daq|hv|lv|gas|env|vibration|pose)");

  std::string sp_verb = "safe_standby";
  std::string sp_target = "instrument";
  std::string sp_reason = "operator_safety_preempt";
  auto* sc_preempt =
      app.add_subcommand("safety-preempt", "Issue lease-exempt downward safety preemption");
  sc_preempt->add_option("verb", sp_verb, "safe_standby | abort")->required();
  sc_preempt->add_option("--target", sp_target, "Target service (instrument|daq|hv|lv|gas)");
  sc_preempt->add_option("--reason", sp_reason, "Preemption reason");

  // ---- Tier-2 Maintenance (`muonctl maint`) & Tier-3 Safety (`muonctl safety`) ----
  auto* sc_maint = app.add_subcommand(
      "maint", "Tier-2 Maintenance workflow via InstrumentControlService (acquire | cmd | release)");
  sc_maint->require_subcommand(1);
  sc_maint->fallthrough();

  std::vector<std::string> maint_scopes;
  std::uint32_t maint_ttl_s = 600U;
  std::string maint_reason = "maintenance";
  std::string maint_principal = CurrentLocalUsername();
  auto* sc_maint_acq =
      sc_maint->add_subcommand("acquire", "Acquire scoped Maintenance authority lease");
  sc_maint_acq->add_option("--scope", maint_scopes, "Scoped domain(s) (hv|lv|gas|pose|daq|...)");
  sc_maint_acq->add_option("--ttl", maint_ttl_s, "Lease TTL in seconds");
  sc_maint_acq->add_option("--reason", maint_reason, "Maintenance reason")->required();
  sc_maint_acq->add_option("--principal", maint_principal, "Operator/engineer principal");

  std::string maint_cmd_dom;
  std::string maint_cmd_verb;
  std::string maint_token;
  std::string maint_params_json;
  std::string maint_ch = "mesh_top";
  double maint_sp = 0.0;
  bool maint_enable = true;
  double maint_flow = 0.0;
  auto* sc_maint_cmd =
      sc_maint->add_subcommand("cmd", "Execute proxied DomainCommand under Maintenance authority");
  sc_maint_cmd->add_option("domain", maint_cmd_dom, "Domain (hv|lv|gas|pose|vibration|daq)")
      ->required();
  sc_maint_cmd->add_option("verb", maint_cmd_verb,
                           "Command verb (set_channel|ramp_all_off|clear_trip|set_rail|all_off|"
                           "set_flow|stop_flow|tare|ack_shock|start|stop|abort|reset|connect)")
      ->required();
  sc_maint_cmd->add_option("--token", maint_token, "Maintenance authority_token")->required();
  sc_maint_cmd->add_option("--reason", maint_reason, "Command reason");
  sc_maint_cmd->add_option("--channel", maint_ch, "Target channel/rail ID");
  auto* opt_mc_sp = sc_maint_cmd->add_option("--setpoint-v", maint_sp, "HV setpoint voltage");
  auto* opt_mc_en = sc_maint_cmd->add_flag("--enable,!--disable", maint_enable, "Enable/disable");
  auto* opt_mc_fl = sc_maint_cmd->add_option("--flow-sccm", maint_flow, "Gas flow sccm");
  sc_maint_cmd->add_option("--params", maint_params_json, "Optional JSON params for generic verbs");

  auto* sc_maint_rel = sc_maint->add_subcommand("release", "Release Maintenance authority lease");
  sc_maint_rel->add_option("--token", maint_token, "Maintenance authority_token")->required();
  sc_maint_rel->add_option("--reason", maint_reason, "Release reason");

  auto* sc_safety = app.add_subcommand(
      "safety", "Tier-3 Lease-exempt emergency standby/abort preemption (station + direct IPC)");
  sc_safety->require_subcommand(1);
  sc_safety->fallthrough();
  std::string safety_reason = "operator_safety_preempt";
  std::string safety_direct_dir;
  auto* sc_safety_standby =
      sc_safety->add_subcommand("standby", "Trigger SAFE_STANDBY preemption");
  sc_safety_standby->add_option("--reason", safety_reason, "Reason");
  sc_safety_standby->add_option("--direct-ipc-dir", safety_direct_dir,
                                "Also dispatch direct ipc:// domain/daq preemption in this dir");
  auto* sc_safety_abort =
      sc_safety->add_subcommand("abort", "Trigger emergency ABORT preemption");
  sc_safety_abort->add_option("--reason", safety_reason, "Reason");
  sc_safety_abort->add_option("--direct-ipc-dir", safety_direct_dir,
                              "Also dispatch direct ipc:// domain/daq abort in this dir");

  std::string dom_name = "all";
  std::string dom_rpc_override;
  auto* sc_domains = app.add_subcommand("domains", "Inspect slow-control domain status");
  sc_domains->add_option("domain", dom_name, "all | lv | hv | gas | env/internal | env/external | vibration/internal | vibration/external | pose");
  sc_domains->add_option("--rpc", dom_rpc_override, "Override domain RPC endpoint");

  std::string hv_ch = "mesh_top";
  double hv_sp = 0.0;
  double hv_ramp_up = 0.0;
  double hv_ramp_down = 0.0;
  double hv_ilim = 0.0;
  bool hv_enable = true;
  bool hv_ilim_en = true;
  std::string hv_lease;
  std::string hv_rpc;
  struct HvSetOptRefs {
    CLI::Option* sp{nullptr};
    CLI::Option* en{nullptr};
    CLI::Option* ru{nullptr};
    CLI::Option* rd{nullptr};
    CLI::Option* il{nullptr};
    CLI::Option* ilen{nullptr};
  };
  auto bind_hv_set_opts = [&](CLI::App* cmd) {
    HvSetOptRefs r{};
    cmd->add_option("--channel", hv_ch, "Channel ID")->required();
    r.sp = cmd->add_option("--setpoint-v", hv_sp, "Setpoint voltage (V)");
    r.en = cmd->add_flag("--enable,!--disable", hv_enable, "Enable or disable channel");
    r.ru = cmd->add_option("--ramp-up", hv_ramp_up, "Ramp up rate (V/s)");
    r.rd = cmd->add_option("--ramp-down", hv_ramp_down, "Ramp down rate (V/s)");
    r.il = cmd->add_option("--current-limit-na", hv_ilim, "Current trip limit (nA)");
    r.ilen = cmd->add_flag("--current-limit,!--no-current-limit", hv_ilim_en,
                           "Enable/disable current trip");
    cmd->add_option("--lease-token", hv_lease, "Optional lease token");
    cmd->add_option("--rpc", hv_rpc, "Override HV RPC endpoint");
    return r;
  };
  auto* sc_hv_set = app.add_subcommand("hv-set", "Configure HV channel setpoint/enable");
  const auto hv_set_opts_flat = bind_hv_set_opts(sc_hv_set);

  std::string hv_clr_ch = "all";
  std::string hv_clr_reason = "operator_clear_trip";
  std::string hv_clr_lease;
  std::string hv_clr_rpc;
  auto bind_hv_clr_opts = [&](CLI::App* cmd) {
    cmd->add_option("--channel", hv_clr_ch, "Channel ID or 'all'");
    cmd->add_option("--reason", hv_clr_reason, "Reason");
    cmd->add_option("--lease-token", hv_clr_lease, "Optional lease token");
    cmd->add_option("--rpc", hv_clr_rpc, "Override HV RPC endpoint");
  };
  auto* sc_hv_clr = app.add_subcommand("hv-clear-trip", "Clear latched HV channel trip / interlock");
  bind_hv_clr_opts(sc_hv_clr);

  std::string hv_off_reason = "operator_ramp_all_off";
  std::string hv_off_lease;
  std::string hv_off_rpc;
  auto bind_hv_off_opts = [&](CLI::App* cmd) {
    cmd->add_option("--reason", hv_off_reason, "Reason");
    cmd->add_option("--lease-token", hv_off_lease, "Optional lease token");
    cmd->add_option("--rpc", hv_off_rpc, "Override HV RPC endpoint");
  };
  auto* sc_hv_off = app.add_subcommand("hv-ramp-all-off", "Ramp all HV channels smoothly to 0 V");
  bind_hv_off_opts(sc_hv_off);

  auto* sc_hv =
      app.add_subcommand("hv", "Inspect or command HV domain (status|set|clear-trip|ramp-all-off)");
  sc_hv->require_subcommand(0, 1);
  sc_hv->fallthrough();
  sc_hv->add_option("--rpc", dom_rpc_override, "Override HV RPC endpoint");
  auto* sc_hv_noun_status = sc_hv->add_subcommand("status", "Inspect HV domain status");
  sc_hv_noun_status->fallthrough();
  sc_hv_noun_status->add_option("--rpc", dom_rpc_override, "Override HV RPC endpoint");
  auto* sc_hv_noun_set = sc_hv->add_subcommand("set", "Configure HV channel setpoint/enable");
  sc_hv_noun_set->fallthrough();
  const auto hv_set_opts_noun = bind_hv_set_opts(sc_hv_noun_set);
  auto* sc_hv_noun_clr =
      sc_hv->add_subcommand("clear-trip", "Clear latched HV channel trip / interlock");
  sc_hv_noun_clr->fallthrough();
  bind_hv_clr_opts(sc_hv_noun_clr);
  auto* sc_hv_noun_off =
      sc_hv->add_subcommand("ramp-all-off", "Ramp all HV channels smoothly to 0 V");
  sc_hv_noun_off->fallthrough();
  bind_hv_off_opts(sc_hv_noun_off);

  std::string lv_rail;
  bool lv_enable = true;
  std::string lv_lease;
  std::string lv_rpc;
  auto bind_lv_set_opts = [&](CLI::App* cmd) {
    cmd->add_option("--rail", lv_rail, "Rail ID")->required();
    cmd->add_flag("--enable,!--disable", lv_enable, "Enable or disable rail");
    cmd->add_option("--lease-token", lv_lease, "Optional lease token");
    cmd->add_option("--rpc", lv_rpc, "Override LV RPC endpoint");
  };
  auto* sc_lv_set = app.add_subcommand("lv-set", "Enable/disable LV rail");
  bind_lv_set_opts(sc_lv_set);

  std::string lv_off_reason = "operator_lv_all_off";
  std::string lv_off_lease;
  std::string lv_off_rpc;
  auto bind_lv_off_opts = [&](CLI::App* cmd) {
    cmd->add_option("--reason", lv_off_reason, "Reason");
    cmd->add_option("--lease-token", lv_off_lease, "Optional lease token");
    cmd->add_option("--rpc", lv_off_rpc, "Override LV RPC endpoint");
  };
  auto* sc_lv_off = app.add_subcommand("lv-all-off", "Disable all non-protected LV rails");
  bind_lv_off_opts(sc_lv_off);

  auto* sc_lv = app.add_subcommand("lv", "Inspect or command LV domain (status|set|all-off)");
  sc_lv->require_subcommand(0, 1);
  sc_lv->fallthrough();
  sc_lv->add_option("--rpc", dom_rpc_override, "Override LV RPC endpoint");
  auto* sc_lv_noun_status = sc_lv->add_subcommand("status", "Inspect LV domain status");
  sc_lv_noun_status->fallthrough();
  sc_lv_noun_status->add_option("--rpc", dom_rpc_override, "Override LV RPC endpoint");
  auto* sc_lv_noun_set = sc_lv->add_subcommand("set", "Enable/disable LV rail");
  sc_lv_noun_set->fallthrough();
  bind_lv_set_opts(sc_lv_noun_set);
  auto* sc_lv_noun_off = sc_lv->add_subcommand("all-off", "Disable all non-protected LV rails");
  sc_lv_noun_off->fallthrough();
  bind_lv_off_opts(sc_lv_noun_off);

  std::string gas_mode = "closed";
  double gas_flow = 0.0;
  double gas_on_m = 0.0;
  double gas_off_m = 0.0;
  bool gas_purge = false;
  std::string gas_lease;
  std::string gas_rpc;
  struct GasSetOptRefs {
    CLI::Option* mode{nullptr};
    CLI::Option* flow{nullptr};
    CLI::Option* on{nullptr};
    CLI::Option* off{nullptr};
    CLI::Option* purge{nullptr};
  };
  auto bind_gas_set_opts = [&](CLI::App* cmd) {
    GasSetOptRefs r{};
    r.mode = cmd->add_option("--mode", gas_mode, "continuous | auto_cycle | closed | purge");
    r.flow = cmd->add_option("--flow-sccm", gas_flow, "Flow setpoint (sccm)");
    r.on = cmd->add_option("--cycle-on-min", gas_on_m, "Auto-cycle ON minutes");
    r.off = cmd->add_option("--cycle-off-min", gas_off_m, "Auto-cycle OFF minutes");
    r.purge = cmd->add_flag("--purge", gas_purge, "Enable purge mode");
    cmd->add_option("--lease-token", gas_lease, "Optional lease token");
    cmd->add_option("--rpc", gas_rpc, "Override Gas RPC endpoint");
    return r;
  };
  auto* sc_gas_set = app.add_subcommand("gas-set", "Configure gas mode/flow/duty");
  const auto gas_set_opts_flat = bind_gas_set_opts(sc_gas_set);

  double gas_sf_sccm = 30.0;
  bool gas_sf_purge = false;
  std::string gas_sf_lease;
  std::string gas_sf_rpc;
  auto bind_gas_flow_opts = [&](CLI::App* cmd) {
    cmd->add_option("--flow-sccm", gas_sf_sccm, "Flow setpoint (sccm)")->required();
    auto* p = cmd->add_flag("--purge", gas_sf_purge, "Enable purge");
    cmd->add_option("--lease-token", gas_sf_lease, "Optional lease token");
    cmd->add_option("--rpc", gas_sf_rpc, "Override Gas RPC endpoint");
    return p;
  };
  auto* sc_gas_flow = app.add_subcommand("gas-set-flow", "Set MFC flow setpoint (GasService.SetFlow)");
  auto* opt_gsf_purge = bind_gas_flow_opts(sc_gas_flow);

  std::string gas_stop_reason = "operator_stop_flow";
  std::string gas_stop_lease;
  std::string gas_stop_rpc;
  auto bind_gas_stop_opts = [&](CLI::App* cmd) {
    cmd->add_option("--reason", gas_stop_reason, "Reason");
    cmd->add_option("--lease-token", gas_stop_lease, "Optional lease token");
    cmd->add_option("--rpc", gas_stop_rpc, "Override Gas RPC endpoint");
  };
  auto* sc_gas_stop = app.add_subcommand("gas-stop-flow", "Stop gas flow and close inlet/valve safely");
  bind_gas_stop_opts(sc_gas_stop);

  auto* sc_gas = app.add_subcommand(
      "gas", "Inspect or command Gas domain (status|set|set-flow|stop-flow)");
  sc_gas->require_subcommand(0, 1);
  sc_gas->fallthrough();
  sc_gas->add_option("--rpc", dom_rpc_override, "Override Gas RPC endpoint");
  auto* sc_gas_noun_status = sc_gas->add_subcommand("status", "Inspect Gas domain status");
  sc_gas_noun_status->fallthrough();
  sc_gas_noun_status->add_option("--rpc", dom_rpc_override, "Override Gas RPC endpoint");
  auto* sc_gas_noun_set = sc_gas->add_subcommand("set", "Configure gas mode/flow/duty");
  sc_gas_noun_set->fallthrough();
  const auto gas_set_opts_noun = bind_gas_set_opts(sc_gas_noun_set);
  auto* sc_gas_noun_flow =
      sc_gas->add_subcommand("set-flow", "Set MFC flow setpoint (GasService.SetFlow)");
  sc_gas_noun_flow->fallthrough();
  auto* opt_gsf_purge_noun = bind_gas_flow_opts(sc_gas_noun_flow);
  auto* sc_gas_noun_stop =
      sc_gas->add_subcommand("stop-flow", "Stop gas flow and close inlet/valve safely");
  sc_gas_noun_stop->fallthrough();
  bind_gas_stop_opts(sc_gas_noun_stop);

  std::string env_noun_zone = "env";
  auto* sc_env = app.add_subcommand("env", "Inspect environmental domain status (status)");
  sc_env->require_subcommand(0, 1);
  sc_env->fallthrough();
  sc_env->add_option("--zone", env_noun_zone, "env | env/internal | env/external");
  sc_env->add_option("--rpc", dom_rpc_override, "Override Env RPC endpoint");
  auto* sc_env_noun_status =
      sc_env->add_subcommand("status", "Inspect environmental domain status");
  sc_env_noun_status->fallthrough();
  sc_env_noun_status->add_option("--zone", env_noun_zone, "env | env/internal | env/external");
  sc_env_noun_status->add_option("--rpc", dom_rpc_override, "Override Env RPC endpoint");

  std::string vib_zone = "vibration/internal";
  std::string vib_ack_reason = "operator_ack_shock";
  std::string vib_lease;
  std::string vib_rpc;
  auto bind_vib_ack_opts = [&](CLI::App* cmd) {
    cmd->add_option("--zone", vib_zone, "vibration/internal | vibration/external");
    cmd->add_option("--reason", vib_ack_reason, "Reason");
    cmd->add_option("--lease-token", vib_lease, "Optional lease token");
    cmd->add_option("--rpc", vib_rpc, "Override Vibration RPC endpoint");
  };
  auto* sc_vib_ack = app.add_subcommand("vib-ack-shock", "Acknowledge latched vibration shock alarm");
  bind_vib_ack_opts(sc_vib_ack);

  std::string vib_noun_zone = "vibration";
  auto* sc_vib = app.add_subcommand(
      "vibration", "Inspect or command Vibration domain (status|ack-shock)");
  sc_vib->require_subcommand(0, 1);
  sc_vib->fallthrough();
  sc_vib->add_option("--zone", vib_noun_zone, "vibration | vibration/internal | vibration/external");
  sc_vib->add_option("--rpc", dom_rpc_override, "Override Vibration RPC endpoint");
  auto* sc_vib_noun_status =
      sc_vib->add_subcommand("status", "Inspect vibration domain status");
  sc_vib_noun_status->fallthrough();
  sc_vib_noun_status->add_option("--zone", vib_noun_zone,
                                 "vibration | vibration/internal | vibration/external");
  sc_vib_noun_status->add_option("--rpc", dom_rpc_override, "Override Vibration RPC endpoint");
  auto* sc_vib_noun_ack =
      sc_vib->add_subcommand("ack-shock", "Acknowledge latched vibration shock alarm");
  sc_vib_noun_ack->fallthrough();
  bind_vib_ack_opts(sc_vib_noun_ack);

  std::string pose_rpc;
  std::string pose_lease;
  double pose_ref_roll = 0.0;
  double pose_ref_pitch = 0.0;
  double pose_ref_yaw = 0.0;
  bool pose_clear = false;
  struct PoseTareOptRefs {
    CLI::Option* roll{nullptr};
    CLI::Option* pitch{nullptr};
    CLI::Option* yaw{nullptr};
  };
  auto bind_pose_tare_opts = [&](CLI::App* cmd) {
    PoseTareOptRefs r{};
    cmd->add_option("--rpc", pose_rpc, "Override Pose RPC endpoint");
    cmd->add_option("--lease-token", pose_lease, "Optional lease token");
    r.roll = cmd->add_option("--ref-roll", pose_ref_roll, "Reference roll (deg)");
    r.pitch = cmd->add_option("--ref-pitch", pose_ref_pitch, "Reference pitch (deg)");
    r.yaw = cmd->add_option("--ref-yaw", pose_ref_yaw, "Reference yaw (deg)");
    cmd->add_flag("--clear", pose_clear, "Clear existing tare");
    return r;
  };
  auto* sc_pose_tare = app.add_subcommand("pose-tare", "Trigger or clear guarded Pose tare");
  const auto pose_tare_opts_flat = bind_pose_tare_opts(sc_pose_tare);

  auto* sc_pose = app.add_subcommand("pose", "Inspect or command Pose domain (status|tare)");
  sc_pose->require_subcommand(0, 1);
  sc_pose->fallthrough();
  sc_pose->add_option("--rpc", dom_rpc_override, "Override Pose RPC endpoint");
  auto* sc_pose_noun_status = sc_pose->add_subcommand("status", "Inspect Pose domain status");
  sc_pose_noun_status->fallthrough();
  sc_pose_noun_status->add_option("--rpc", dom_rpc_override, "Override Pose RPC endpoint");
  auto* sc_pose_noun_tare = sc_pose->add_subcommand("tare", "Trigger or clear guarded Pose tare");
  sc_pose_noun_tare->fallthrough();
  const auto pose_tare_opts_noun = bind_pose_tare_opts(sc_pose_noun_tare);

  std::string reg_op = "status";
  std::uint64_t reg_start_ns = 0ULL;
  std::uint64_t reg_end_ns = 0ULL;
  std::uint32_t reg_limit = 500U;
  auto* sc_regime = app.add_subcommand("regime", "Query operational context or backfill");
  sc_regime->add_option("op", reg_op, "status | backfill");
  sc_regime->add_option("--start-utc-ns,--since-id", reg_start_ns, "Backfill start UTC ns");
  sc_regime->add_option("--end-utc-ns", reg_end_ns, "Backfill end UTC ns (0 = open)");
  sc_regime->add_option("--limit", reg_limit, "Max intervals");

  auto* sc_daq = app.add_subcommand(
      "daq", "Inspect or command muon-daqd (Muon::DaqHmi local ControlBus/StateBus/DataBus or remote --url)");

  auto* sc_gateway = app.add_subcommand(
      "gateway", "Query or stream muon-gatewayd HTTP/REST/SSE/WebSocket endpoints");

  std::string pipe_op = "status";
  std::string pipe_stage;
  bool pipe_tap_en = true;
  double pipe_max_hz = 10.0;
  double pipe_max_mbps = 0.0;
  std::uint32_t pipe_max_rows = 0U;
  std::string pipe_rec_id = "rec-1";
  std::string pipe_out_path;
  std::string pipe_fmt = "edm";
  std::vector<std::string> pipe_cols;
  std::uint64_t pipe_max_frames = 0ULL;
  auto* sc_pipe = app.add_subcommand("pipeline", "Inspect muon_online_pipe, configure tap, or record stage");
  sc_pipe->add_option("op", pipe_op, "status | tap | record | recordings | stop");
  sc_pipe->add_option("--stage", pipe_stage, "Stage ID for tap/record");
  sc_pipe->add_flag("--enable,!--disable", pipe_tap_en, "Enable or disable tap/recording");
  sc_pipe->add_option("--max-hz", pipe_max_hz, "Max tap rate Hz (<= 0 unthrottled)");
  auto* opt_pmbps = sc_pipe->add_option("--max-mbps", pipe_max_mbps, "Max tap bandwidth Mbps");
  auto* opt_prows = sc_pipe->add_option("--max-rows", pipe_max_rows, "Max rows per column (0 unlimited)");
  sc_pipe->add_option("--recording-id", pipe_rec_id, "Recording identifier");
  sc_pipe->add_option("--out", pipe_out_path, "Stage recording output path");
  sc_pipe->add_option("--format", pipe_fmt, "edm | mcap | jsonl");
  sc_pipe->add_option("--columns", pipe_cols, "Column filter tags");
  auto* opt_pmf = sc_pipe->add_option("--max-frames", pipe_max_frames, "Max frames to record");

  std::string pr_id = "rec-1";
  std::string pr_stage;
  bool pr_enable = true;
  std::string pr_out;
  std::string pr_fmt = "edm";
  std::vector<std::string> pr_cols;
  std::uint64_t pr_max_frames = 0ULL;
  auto* sc_pipe_rec = app.add_subcommand("pipe-record", "Start or stop dynamic pipeline stage recording");
  sc_pipe_rec->add_option("--id,--recording-id", pr_id, "Recording ID");
  sc_pipe_rec->add_option("--stage", pr_stage, "Stage ID");
  sc_pipe_rec->add_flag("--enable,!--disable", pr_enable, "Enable or stop recording");
  sc_pipe_rec->add_option("--out", pr_out, "Output file path");
  sc_pipe_rec->add_option("--format", pr_fmt, "edm | mcap | jsonl");
  sc_pipe_rec->add_option("--columns", pr_cols, "Column tags filter");
  auto* opt_pr_mf = sc_pipe_rec->add_option("--max-frames", pr_max_frames, "Optional max frames");

  std::string sr_op = "status";
  double sr_speedup = 1.0;
  bool sr_max_speed = false;
  bool sr_loop = false;
  std::uint64_t sr_seek_utc = 0ULL;
  double sr_seek_ratio = 0.0;
  auto* sc_sreplay = app.add_subcommand("scenario-replay", "Control or inspect synchronized multi-domain ScenarioReplayService");
  sc_sreplay->add_option("op", sr_op, "status | start | pause | resume | stop | seek | set_speedup");
  auto* opt_sr_spd = sc_sreplay->add_option("--speedup", sr_speedup, "Replay speedup multiplier");
  auto* opt_sr_ms = sc_sreplay->add_flag("--max-speed,!--no-max-speed", sr_max_speed, "Enable/disable max-speed stepping");
  auto* opt_sr_loop = sc_sreplay->add_flag("--loop,!--no-loop", sr_loop, "Enable/disable looping at EOF");
  auto* opt_sr_utc = sc_sreplay->add_option("--seek-utc-ns", sr_seek_utc, "Seek target UTC ns");
  auto* opt_sr_rat = sc_sreplay->add_option("--seek-progress", sr_seek_ratio, "Seek normalized progress [0,1]");

  std::vector<std::string> watch_eps;
  std::vector<std::string> watch_prefixes;
  int watch_count = 0;
  int watch_duration_ms = 0;
  auto* sc_watch = app.add_subcommand("watch", "Stream live Backbone StateBus topics");
  sc_watch->add_option("--endpoint", watch_eps, "StateBus XPUB endpoint(s)");
  sc_watch->add_option("--prefix", watch_prefixes, "Topic prefix filter(s)");
  sc_watch->add_option("--count", watch_count, "Stop after N messages (0 = infinite)");
  sc_watch->add_option("--duration-ms", watch_duration_ms, "Stop after N ms (0 = infinite)");

  // ---- New Phase-2 Underground Tunnel Subcommands ----
  auto* sc_qc =
      app.add_subcommand("qc", "Query live Muon::Qc usability banner & 9-check scorecard");

  std::string tap_stage_id;
  double tap_hz = 5.0;
  int tap_count = 10;
  int tap_duration_ms = 0;
  auto* sc_tap = app.add_subcommand(
      "tap", "Stream live PipelineService NodeTap strip-ADC / cluster / 6-plane track samples");
  sc_tap->add_option("stage_id", tap_stage_id, "Pipeline stage ID to tap")->required();
  sc_tap->add_option("--hz", tap_hz, "Maximum tap sample rate in Hz (default 5)");
  sc_tap->add_option("--count", tap_count, "Stop after N tap samples (0 = until SIGINT)");
  sc_tap->add_option("--duration-ms", tap_duration_ms, "Optional max wait duration in ms (0 = infinite)");

  std::string rep_op = "status";
  std::string rep_source;
  std::string rep_pacing;
  double rep_speedup = 1.0;
  std::string rep_clock;
  bool rep_loop = false;
  std::string rep_lease;
  std::string rep_sub_rpc;
  auto* sc_replay = app.add_subcommand(
      "replay",
      "[DEPRECATED: use WorkbenchReplayService / muon-sim] Control HIL/legacy ReplayService");
  sc_replay->add_option("op", rep_op, "status | start | pause | resume | stop");
  auto* opt_rep_src = sc_replay->add_option("--source", rep_source, "MCAP/raw replay source path");
  auto* opt_rep_pac = sc_replay->add_option("--pacing", rep_pacing, "original | scaled | max");
  auto* opt_rep_spd = sc_replay->add_option("--speedup", rep_speedup, "Replay speedup multiplier");
  auto* opt_rep_clk = sc_replay->add_option("--clock", rep_clock, "recorded | host | live");
  auto* opt_rep_loop = sc_replay->add_flag("--loop,!--no-loop", rep_loop, "Loop replay at EOF");
  sc_replay->add_option("--lease-token", rep_lease, "Optional lease token");
  sc_replay->add_option("--rpc", rep_sub_rpc, "Override ReplayService RPC endpoint");

  // ---- Hardware Ground-Truth Introspection Plane (`muonctl hw`) ----
  auto* sc_hw = app.add_subcommand(
      "hw", "Hardware ground-truth introspection plane (usb|modbus|ipc|sqlite|clock|status)");
  sc_hw->require_subcommand(1);
  sc_hw->fallthrough();

  muon::instrument::cli::HwUsbOptions hw_usb_opts{};
  muon::instrument::cli::HwModbusOptions hw_mb_opts{};
  muon::instrument::cli::HwIpcOptions hw_ipc_opts{};
  muon::instrument::cli::HwSqliteOptions hw_sql_opts{};

  auto* sc_hw_status =
      sc_hw->add_subcommand("status", "Unified hardware ground-truth report (usb+modbus+ipc+sqlite+clock)");
  sc_hw_status->add_option("--sysfs-root", hw_usb_opts.sysfs_root, "Override Linux USB sysfs root");
  sc_hw_status->add_option("--devbus-root", hw_usb_opts.devbus_root, "Override /dev/bus/usb root");
  sc_hw_status->add_option("--device-map", hw_mb_opts.device_map_path, "Station device_map.toml");
  sc_hw_status->add_option("--db", hw_sql_opts.db_paths, "SQLite database path(s) to check");

  auto* sc_hw_usb =
      sc_hw->add_subcommand("usb", "Inspect Linux sysfs Cypress FX3 USB3/USB2 link speed & driver");
  sc_hw_usb->add_option("--sysfs-root", hw_usb_opts.sysfs_root, "Override Linux USB sysfs root");
  sc_hw_usb->add_option("--devbus-root", hw_usb_opts.devbus_root, "Override /dev/bus/usb root");

  auto* sc_hw_modbus = sc_hw->add_subcommand(
      "modbus", "Inspect device_map.toml buses, muon_mbusd TCP mux, and safe read-only slave registers");
  sc_hw_modbus->add_option("--device-map", hw_mb_opts.device_map_path, "Station device_map.toml");
  sc_hw_modbus->add_option("--bus", hw_mb_opts.filter_bus_id, "Filter to specific bus_id");
  sc_hw_modbus->add_flag("--probe", hw_mb_opts.probe_registers,
                         "Probe read-only registers across mapped slave devices via muon_mbusd/TCP");
  sc_hw_modbus->add_option("--unit", hw_mb_opts.explicit_unit_id,
                           "Explicit slave unit_id (1..247) for read-only register probe");
  auto* opt_hw_mb_bank = sc_hw_modbus->add_flag(
      "--input,!--holding", hw_mb_opts.read_input_regs,
      "Read input registers (--input) instead of holding registers");
  auto* opt_hw_mb_addr =
      sc_hw_modbus->add_option("--addr", hw_mb_opts.reg_addr, "Starting register address (default 0)");
  sc_hw_modbus->add_option("--count", hw_mb_opts.reg_count, "Register count to read (1..32)");
  sc_hw_modbus->add_flag(
      "--direct-maintenance", hw_mb_opts.direct_maintenance,
      "Allow direct maintenance open of serial RTU /dev/ttyS* when live daemons are stopped");

  auto* sc_hw_ipc =
      sc_hw->add_subcommand("ipc", "Inspect UDS socket files & ZMQ Backbone endpoint liveness");
  sc_hw_ipc->add_flag("--no-zmq-probe", [&](std::int64_t c) { hw_ipc_opts.probe_zmq_rpc = (c == 0); },
                      "Skip active ZMQ GetStatus probe");

  auto* sc_hw_sqlite = sc_hw->add_subcommand(
      "sqlite", "Run SQLITE_OPEN_READONLY PRAGMA quick_check, WAL size & table row counts");
  sc_hw_sqlite->add_option("--db", hw_sql_opts.db_paths,
                           "SQLite database path(s) (e.g. telem_spool.sqlite, conditions.db)");

  auto* sc_hw_clock = sc_hw->add_subcommand(
      "clock", "Inspect UTC/monotonic clocks and kernel adjtimex synchronization state");

  // ---- Role-Partitioned ConfigService CLI (`muonctl config`) ----
  auto* sc_cfg = app.add_subcommand(
      "config", "Inspect, validate, atomically apply, or roll back station configs via ConfigService");
  sc_cfg->require_subcommand(1);
  sc_cfg->fallthrough();
  std::string cfg_rpc_override;
  sc_cfg->add_option("--rpc", cfg_rpc_override, "Override ConfigService Backbone RPC endpoint");

  bool cfg_include_raw = true;
  bool cfg_include_hist = true;
  auto* sc_cfg_get = sc_cfg->add_subcommand("get", "Fetch active StationConfigSnapshot");
  sc_cfg_get->add_flag("--raw-toml,!--no-raw-toml", cfg_include_raw, "Include raw TOML contents");
  sc_cfg_get->add_flag("--history,!--no-history", cfg_include_hist, "Include revision history");

  std::string cfg_topo_file;
  std::string cfg_dev_file;
  std::string cfg_gw_file;
  std::string cfg_pipe_prof;
  std::string cfg_mva_wp;
  std::string cfg_qc_prof;
  std::string cfg_author = "muonctl";
  std::string cfg_comment;
  bool cfg_force_safe_only = false;

  auto* sc_cfg_val = sc_cfg->add_subcommand(
      "validate", "Dry-run validate staged TOML files & profile selections without disk mutation");
  sc_cfg_val->add_option("--topology-file", cfg_topo_file, "Staged station_topology.toml path");
  sc_cfg_val->add_option("--device-map-file", cfg_dev_file, "Staged device_map.toml path");
  sc_cfg_val->add_option("--gateway-file", cfg_gw_file, "Staged gateway.toml path");
  auto* opt_cv_pp =
      sc_cfg_val->add_option("--pipeline-profile", cfg_pipe_prof, "Active pipeline profile ID");
  auto* opt_cv_mva =
      sc_cfg_val->add_option("--mva-wp", cfg_mva_wp, "Active MVA working point ID");
  auto* opt_cv_qc = sc_cfg_val->add_option("--qc-profile", cfg_qc_prof, "Active QC profile ID");

  auto* sc_cfg_apply = sc_cfg->add_subcommand(
      "apply", "Validate and atomically apply staged station configuration (safety-lock guarded)");
  sc_cfg_apply->add_option("--topology-file", cfg_topo_file, "Staged station_topology.toml path");
  sc_cfg_apply->add_option("--device-map-file", cfg_dev_file, "Staged device_map.toml path");
  sc_cfg_apply->add_option("--gateway-file", cfg_gw_file, "Staged gateway.toml path");
  auto* opt_ca_pp =
      sc_cfg_apply->add_option("--pipeline-profile", cfg_pipe_prof, "Active pipeline profile ID");
  auto* opt_ca_mva =
      sc_cfg_apply->add_option("--mva-wp", cfg_mva_wp, "Active MVA working point ID");
  auto* opt_ca_qc = sc_cfg_apply->add_option("--qc-profile", cfg_qc_prof, "Active QC profile ID");
  sc_cfg_apply->add_option("--author", cfg_author, "Revision author");
  sc_cfg_apply->add_option("--comment", cfg_comment, "Revision summary comment");
  sc_cfg_apply->add_flag("--force-safe-only", cfg_force_safe_only,
                         "Allow strictly safe UI metadata changes while DAQ/HV safety lock is active");

  std::string cfg_rb_rev;
  std::string cfg_rb_reason;
  auto* sc_cfg_rb = sc_cfg->add_subcommand(
      "rollback", "Atomically roll back station configuration to a previous revision");
  sc_cfg_rb->add_option("revision_id", cfg_rb_rev, "Target revision_id (omit or 'previous' for prior)");
  sc_cfg_rb->add_option("--author", cfg_author, "Rollback author");
  sc_cfg_rb->add_option("--reason", cfg_rb_reason, "Rollback reason");

  auto* sc_cond = app.add_subcommand(
      "conditions",
      "Inspect and manage v3 conditions (status|history|diff-staged|apply|rollback|export-delta)");
  sc_cond->require_subcommand(1);
  std::string cond_rpc_ov;
  sc_cond->add_option("--rpc", cond_rpc_ov, "Override station/Sync-2/config RPC endpoint");
  auto* sc_cond_status = sc_cond->add_subcommand("status", "Show active conditions & probation status");
  sc_cond_status->fallthrough();
  std::string cond_hist_set = "LIVE_ONLINE";
  std::vector<std::string> cond_hist_types;
  std::uint32_t cond_hist_buckets = 200U;
  std::int64_t cond_hist_from_ns = 0;
  std::int64_t cond_hist_to_ns = 0;
  auto* sc_cond_hist = sc_cond->add_subcommand("history", "Query v3 conditions swimlane history");
  sc_cond_hist->fallthrough();
  sc_cond_hist->add_option("--set", cond_hist_set, "Condition set (LIVE_ONLINE|LATEST_RECONCILED)");
  sc_cond_hist->add_option("--type", cond_hist_types, "Condition type filter (repeatable)");
  sc_cond_hist->add_option("--max-buckets", cond_hist_buckets, "Max buckets per type (<= 1000)");
  sc_cond_hist->add_option("--from-ns", cond_hist_from_ns, "Start UTC ns");
  sc_cond_hist->add_option("--to-ns", cond_hist_to_ns, "End UTC ns");

  std::string cond_diff_type;
  std::string cond_diff_lhs_sha;
  std::string cond_diff_rhs_sha;
  std::string cond_diff_lhs_set = "LIVE_ONLINE";
  std::string cond_diff_rhs_set = "LATEST_RECONCILED";
  std::uint32_t cond_diff_limit = 100U;
  std::uint32_t cond_diff_offset = 0U;
  auto* sc_cond_diff = sc_cond->add_subcommand("diff-staged", "Diff staged vs online condition payloads/sets");
  sc_cond_diff->fallthrough();
  sc_cond_diff->add_option("--type", cond_diff_type, "Condition type");
  sc_cond_diff->add_option("--lhs-sha", cond_diff_lhs_sha, "LHS payload SHA-256");
  sc_cond_diff->add_option("--rhs-sha", cond_diff_rhs_sha, "RHS payload SHA-256");
  sc_cond_diff->add_option("--lhs-set", cond_diff_lhs_set, "LHS condition set");
  sc_cond_diff->add_option("--rhs-set", cond_diff_rhs_set, "RHS condition set");
  sc_cond_diff->add_option("--limit", cond_diff_limit, "Row limit (<= 500)");
  sc_cond_diff->add_option("--offset", cond_diff_offset, "Row offset");

  std::string cond_apply_path;
  std::string cond_apply_sha;
  std::string cond_apply_mode = "auto";
  std::string cond_apply_by = "operator";
  std::string cond_apply_token;
  bool cond_apply_inline = false;
  auto* sc_cond_apply = sc_cond->add_subcommand("apply", "Apply .cond.db.zst bundle via Sync-2");
  sc_cond_apply->fallthrough();
  sc_cond_apply->add_option("bundle", cond_apply_path, "Staged .cond.db.zst bundle path")->required();
  sc_cond_apply->add_option("--sha256", cond_apply_sha, "Expected bundle SHA-256");
  sc_cond_apply->add_option("--mode", cond_apply_mode, "auto | hot_immediate | controlled_quiesce_now");
  sc_cond_apply->add_option("--issued-by", cond_apply_by, "Issuer principal");
  sc_cond_apply->add_option("--token,--lease-token", cond_apply_token, "Authority / lease token");
  sc_cond_apply->add_flag("--inline", cond_apply_inline, "Send bundle bytes inline");

  std::string cond_rb_reason = "operator_rollback";
  std::string cond_rb_by = "operator";
  std::string cond_rb_token;
  auto* sc_cond_rb = sc_cond->add_subcommand("rollback", "Rollback online conditions to Last Known Good");
  sc_cond_rb->fallthrough();
  sc_cond_rb->add_option("--reason", cond_rb_reason, "Rollback reason");
  sc_cond_rb->add_option("--issued-by", cond_rb_by, "Issuer principal");
  sc_cond_rb->add_option("--token,--lease-token", cond_rb_token, "Authority / lease token");

  std::string cond_exp_out;
  std::string cond_exp_set = "LIVE_ONLINE";
  bool cond_exp_inline = false;
  auto* sc_cond_exp = sc_cond->add_subcommand("export-delta", "Export .cond.db.zst snapshot bundle");
  sc_cond_exp->fallthrough();
  sc_cond_exp->add_option("-o,--output", cond_exp_out, "Optional local output .cond.db.zst path");
  sc_cond_exp->add_option("--set", cond_exp_set, "Condition set");
  sc_cond_exp->add_flag("--inline", cond_exp_inline, "Return bundle bytes inline");

  bool rpc_list_only = false;
  std::string rpc_desc_path;
  std::string rpc_sub_ep;
  std::string rpc_service;
  std::string rpc_method;
  std::string rpc_body = "{}";
  auto* sc_rpc = app.add_subcommand(
      "rpc", "Dynamic schema-driven Backbone RPC invoker (DescriptorPool + DynamicMessageFactory)");
  sc_rpc->fallthrough();
  sc_rpc->add_flag("--list", rpc_list_only, "List all discovered Backbone RPC services & methods offline");
  sc_rpc->add_option("--descriptors", rpc_desc_path, "Explicit contracts.d dir or contracts.pb.bin path");
  sc_rpc->add_option("--rpc", rpc_sub_ep, "Override target Backbone RPC endpoint");
  sc_rpc->add_option("service", rpc_service, "Service full name, short name, or alias");
  sc_rpc->add_option("method", rpc_method, "Method name");
  sc_rpc->add_option("json_body", rpc_body, "JSON request payload (defaults to '{}')");

  // ---- Action Catalog Reflection (`muonctl actions`) ----
  std::string actions_service_filter;
  auto* sc_actions = app.add_subcommand(
      "actions",
      "Reflect compiled (muon.v1.action) MethodOptions catalog across all muon.v1.* services");
  sc_actions->fallthrough();
  sc_actions->add_option("--service", actions_service_filter,
                         "Optional service name or alias filter (e.g. PipelineService, daq, hv)");

  // ---- Live Pipeline Tuning & Hot-Reload CLI (`muonctl pipe`) ----
  auto* sc_pipe_ng = app.add_subcommand(
      "pipe",
      "Live PipelineService CLI (status|topology|validate|reload|set|watch|tap|record|reset-qc)");
  sc_pipe_ng->require_subcommand(1);
  sc_pipe_ng->fallthrough();
  std::string pipe_ng_endpoint;
  std::string pipe_ng_state_endpoint;
  sc_pipe_ng->add_option("--endpoint", pipe_ng_endpoint, "Override PipelineService RPC endpoint");
  sc_pipe_ng->add_option("--state-endpoint", pipe_ng_state_endpoint,
                         "Override PipelineService StateBus XPUB endpoint");

  auto* sc_png_status = sc_pipe_ng->add_subcommand("status", "Read PipelineService/GetStatus");
  sc_png_status->fallthrough();
  sc_png_status->add_option("--endpoint", pipe_ng_endpoint,
                            "Override PipelineService RPC endpoint");

  bool png_topo_raw = false;
  auto* sc_png_topo = sc_pipe_ng->add_subcommand(
      "topology", "Read PipelineService/GetTopology (--raw prints raw TOML for redirection)");
  sc_png_topo->fallthrough();
  sc_png_topo->add_flag("--raw", png_topo_raw, "Print raw topology TOML directly");
  sc_png_topo->add_option("--endpoint", pipe_ng_endpoint,
                          "Override PipelineService RPC endpoint");

  std::string png_toml_file;
  auto* sc_png_val =
      sc_pipe_ng->add_subcommand("validate", "Dry-run validate a pipeline topology TOML file");
  sc_png_val->fallthrough();
  sc_png_val->add_option("toml_file", png_toml_file, "Pipeline topology TOML path")->required();
  sc_png_val->add_option("--endpoint", pipe_ng_endpoint,
                         "Override PipelineService RPC endpoint");

  bool png_persist = false;
  auto* sc_png_reload = sc_pipe_ng->add_subcommand(
      "reload", "Validate and hot-reload a pipeline topology TOML when idle");
  sc_png_reload->fallthrough();
  sc_png_reload->add_option("toml_file", png_toml_file, "Pipeline topology TOML path")->required();
  sc_png_reload->add_flag("--persist", png_persist, "Persist reloaded TOML to active config_path");
  sc_png_reload->add_option("--endpoint", pipe_ng_endpoint,
                            "Override PipelineService RPC endpoint");

  std::vector<std::string> png_set_exprs;
  auto* sc_png_set = sc_pipe_ng->add_subcommand(
      "set", "Patch <stage.key=val>... on active topology, validate, and hot-reload");
  sc_png_set->fallthrough();
  sc_png_set->add_option("assignments", png_set_exprs, "Stage parameter patch(es) <stage.key=val>")
      ->required();
  sc_png_set->add_flag("--persist", png_persist, "Persist patched TOML to active config_path");
  sc_png_set->add_option("--endpoint", pipe_ng_endpoint,
                         "Override PipelineService RPC endpoint");

  int png_watch_interval_ms = 300;
  bool png_watch_once = false;
  auto* sc_png_watch = sc_pipe_ng->add_subcommand(
      "watch", "Watch a topology TOML file and hot-reload PipelineService on save");
  sc_png_watch->fallthrough();
  sc_png_watch->add_option("toml_file", png_toml_file, "Pipeline topology TOML path")->required();
  sc_png_watch->add_option("--interval-ms", png_watch_interval_ms, "File poll interval in ms");
  sc_png_watch->add_flag("--once", png_watch_once,
                         "Run one validation+reload pass and exit 0/1");
  sc_png_watch->add_flag("--persist", png_persist, "Persist reloaded TOML to active config_path");
  sc_png_watch->add_option("--endpoint", pipe_ng_endpoint,
                           "Override PipelineService RPC endpoint");

  std::string png_tap_stage;
  double png_tap_max_hz = 10.0;
  int png_tap_count = 5;
  int png_tap_wait_ms = 5000;
  std::string png_tap_out;
  auto* sc_png_tap = sc_pipe_ng->add_subcommand(
      "tap", "Enable ConfigureTap and capture PipelineTapSample frames from StateBus");
  sc_png_tap->fallthrough();
  sc_png_tap->add_option("stage_id", png_tap_stage, "Stage ID to tap")->required();
  sc_png_tap->add_option("--max-hz", png_tap_max_hz, "Maximum tap rate in Hz (default 10)");
  sc_png_tap->add_option("--count", png_tap_count, "Number of frames to capture (default 5)");
  sc_png_tap->add_option("--wait-ms", png_tap_wait_ms, "Max wait time in ms (default 5000)");
  sc_png_tap->add_option("--out", png_tap_out, "Optional JSONL output file path");
  sc_png_tap->add_option("--endpoint", pipe_ng_endpoint,
                         "Override PipelineService RPC endpoint");
  sc_png_tap->add_option("--state-endpoint", pipe_ng_state_endpoint,
                         "Override PipelineService StateBus XPUB endpoint");

  std::string png_rec_stage;
  bool png_rec_start = false;
  bool png_rec_stop = false;
  bool png_rec_list = false;
  std::string png_rec_output;
  std::string png_rec_fmt;
  std::string png_rec_id;
  std::vector<std::string> png_rec_cols;
  std::uint64_t png_rec_max_events = 0ULL;
  auto* sc_png_rec = sc_pipe_ng->add_subcommand(
      "record", "Start, stop, or list intermediate EDM/MCAP/JSONL stage recordings");
  sc_png_rec->fallthrough();
  sc_png_rec->add_option("stage_id", png_rec_stage, "Stage ID to record");
  sc_png_rec->add_flag("--start", png_rec_start, "Start stage recording");
  sc_png_rec->add_flag("--stop", png_rec_stop, "Stop active stage recording");
  sc_png_rec->add_flag("--list", png_rec_list, "List stage recordings");
  sc_png_rec->add_option("--output,--out", png_rec_output, "Output file path");
  sc_png_rec->add_option("--format", png_rec_fmt, "edm | mcap | jsonl");
  sc_png_rec->add_option("--id,--recording-id", png_rec_id, "Optional recording ID");
  sc_png_rec->add_option("--columns", png_rec_cols, "Optional column tags filter");
  auto* opt_png_rec_max = sc_png_rec->add_option(
      "--max-events,--max-frames", png_rec_max_events, "Optional max frames/batches to record");
  sc_png_rec->add_option("--endpoint", pipe_ng_endpoint,
                         "Override PipelineService RPC endpoint");

  std::string png_rqc_reason = "muonctl pipe reset-qc";
  std::string png_rqc_profile;
  bool png_rqc_preserve = false;
  auto* sc_png_rqc =
      sc_pipe_ng->add_subcommand("reset-qc", "Reset accumulated online QC histograms & counters");
  sc_png_rqc->fallthrough();
  sc_png_rqc->add_option("--reason", png_rqc_reason, "Reset reason");
  sc_png_rqc->add_option("--profile", png_rqc_profile, "Optional replacement QC profile ID");
  sc_png_rqc->add_flag("--preserve", png_rqc_preserve, "Preserve existing accumulators");
  sc_png_rqc->add_option("--endpoint", pipe_ng_endpoint,
                         "Override PipelineService RPC endpoint");

  muon::instrument::cli::MuonctlTuiOptions tui_opts{};
  auto* sc_tui = app.add_subcommand(
      "tui", "Full-screen 6-tab FTXUI console (Rich UTF-8/Braille default; Serial-ASCII --ascii fallback)");
  sc_tui->fallthrough();
  sc_tui->add_flag("--ascii", tui_opts.force_ascii,
                   "Force pure 7-bit Serial-ASCII 16-color fallback (auto on UART ttyS*/vt100/dumb/LANG=C)");
  sc_tui->add_flag("--rich,--unicode", tui_opts.force_unicode,
                   "Force Rich UTF-8 box-drawing, Braille 2x4 plots & TrueColor ISA-101 palette");
  sc_tui->add_flag("--dump-frame,--once", tui_opts.dump_frame,
                   "Render one 120x36 frame off-screen to stdout and exit 0 (no PTY required)");
  sc_tui->add_option("--tab", tui_opts.initial_tab, "Initial / dumped tab (1..6)")
      ->check(CLI::Range(1, 6));
  sc_tui->add_option("--poll-ms", tui_opts.poll_interval_ms, "Background refresh period in ms");
  sc_tui->add_option("--descriptors", tui_opts.descriptor_path,
                     "Optional contracts.d dir or contracts.pb.bin path");
  sc_tui->add_option("--modal", tui_opts.initial_modal,
                     "Optional initial modal for --dump-frame (safe_standby|abort|slowctrl_edit)");

  muon::instrument::cli::MuonctlShellOptions shell_opts{};
  auto* sc_shell = app.add_subcommand(
      "shell",
      "Interactive conversational Three-Bus REPL shell (replxx Tab completion, lease heartbeat & StateBus alarms)");
  sc_shell->alias("repl");
  sc_shell->fallthrough();
  sc_shell->add_option(
      "--focus", shell_opts.focus,
      "Initial focus scope (station|daq|pipe|hv|lv|gas|env|env/internal|env/external|"
      "vibration|vibration/internal|vibration/external|pose|regime|conditions|gateway)");
  sc_shell->add_option("--history-file", shell_opts.history_file,
                       "Override 0600 history file path (default: $MUON_SHELL_HISTORY or XDG state)");
  sc_shell->add_flag("--no-history", shell_opts.no_history,
                     "Disable persistent history file loading and saving");
  sc_shell->add_flag("--no-async-events", shell_opts.no_async_events,
                     "Disable background StateBus subscriber & async fault/alarm prompt notifications");
  sc_shell->add_option("--script,-f", shell_opts.script_file,
                       "Execute REPL commands sequentially from a batch script file");

  // Split passthrough tail for `muonctl daq <args...>` and `muonctl gateway <args...>` before
  // CLI11_PARSE so `app.fallthrough()` never hijacks or rejects subcommand arguments or `--help`.
  int parse_argc = argc;
  std::vector<std::string> passthrough_sub_args;
  {
    auto top_opt_takes_val = [](std::string_view arg) noexcept {
      return arg == "--config" || arg == "--topology" || arg == "--station-control" ||
             arg == "--station-rpc" || arg == "--control-endpoint" || arg == "--rpc" ||
             arg == "--station-state" || arg == "--state-sub" || arg == "--daq-control" ||
             arg == "--daq-rpc" || arg == "--pipe-control" || arg == "--pipe-rpc" ||
             arg == "--pipe-state" || arg == "--regime-control" || arg == "--regime-rpc" ||
             arg == "--replay-control" || arg == "--replay-rpc" || arg == "--url" ||
             arg == "-u" || arg == "--token" || arg == "--gateway-token" ||
             arg == "--control-token" || arg == "--timeout-ms" ||
             arg == "--break-glass-reason" || arg == "--break-glass-journal";
    };
    for (int i = 1; i < argc; ++i) {
      const std::string_view tok(argv[i]);
      if (tok == "--") {
        break;
      }
      if (!tok.empty() && tok[0] == '-') {
        if (top_opt_takes_val(tok) && (i + 1) < argc) {
          ++i;
        }
        continue;
      }
      if (tok == "daq" || tok == "gateway") {
        parse_argc = i + 1;
        for (int j = i + 1; j < argc; ++j) {
          passthrough_sub_args.emplace_back(argv[j]);
        }
      }
      break;
    }
  }

  CLI11_PARSE(app, parse_argc, argv);

  auto populate_shell_inherited_opts = [&](muon::instrument::cli::MuonctlShellOptions& sopts) {
    if (opt_topology->count() > 0) sopts.endpoint_overrides.explicit_topology_path = topology_path;
    sopts.endpoint_overrides.has_station_rpc = (opt_station_rpc->count() > 0);
    sopts.endpoint_overrides.station_rpc = station_rpc;
    sopts.endpoint_overrides.has_rpc_override = (opt_global_rpc->count() > 0);
    sopts.endpoint_overrides.rpc_override = global_rpc;
    sopts.endpoint_overrides.has_station_state = (opt_station_state->count() > 0);
    sopts.endpoint_overrides.station_state = station_state;
    sopts.endpoint_overrides.has_state_sub_override = (opt_state_sub->count() > 0);
    sopts.endpoint_overrides.state_sub_override = global_state_sub;
    sopts.endpoint_overrides.has_daq_rpc = (opt_daq_rpc->count() > 0);
    sopts.endpoint_overrides.daq_rpc = daq_rpc;
    sopts.endpoint_overrides.has_pipe_rpc = (opt_pipe_rpc->count() > 0);
    sopts.endpoint_overrides.pipe_rpc = pipe_rpc;
    sopts.endpoint_overrides.has_pipe_state = (opt_pipe_state->count() > 0);
    sopts.endpoint_overrides.pipe_state = pipe_state;
    sopts.endpoint_overrides.has_regime_rpc = (opt_regime_rpc->count() > 0);
    sopts.endpoint_overrides.regime_rpc = regime_rpc;
    sopts.endpoint_overrides.has_replay_rpc = (opt_replay_rpc->count() > 0);
    sopts.endpoint_overrides.replay_rpc = replay_rpc;
    sopts.has_gateway_url = (opt_gateway_url->count() > 0);
    sopts.gateway_url = gateway_url;
    sopts.has_gateway_token = (opt_gateway_token->count() > 0);
    sopts.gateway_token = gateway_token;
    sopts.has_timeout_ms = (opt_timeout_ms->count() > 0);
    sopts.timeout_ms = timeout_ms;
    sopts.as_json = as_json;
  };

  // Explicit `muonctl shell` / `muonctl repl`, OR interactive TTY zero-subcommand auto-entry.
  if (*sc_shell || (interactive_zero_cmd_eligible && app.get_subcommands().empty())) {
    populate_shell_inherited_opts(shell_opts);
    return muon::instrument::cli::RunMuonctlShell(shell_opts, DispatchMuonctlFromShell);
  }

  // `muonctl gateway {health,overview,taps,metrics,state,rpc,sse,ws,tap-ws,control}` runs directly
  // over Asio TCP without loading Backbone descriptors or topology files.
  if (*sc_gateway) {
    if (!passthrough_sub_args.empty() &&
        (passthrough_sub_args[0] == "shell" || passthrough_sub_args[0] == "repl")) {
      populate_shell_inherited_opts(shell_opts);
      shell_opts.focus = "gateway";
      return muon::instrument::cli::RunMuonctlShell(shell_opts, DispatchMuonctlFromShell);
    }
    const char* env_gw_url = std::getenv("MUON_GATEWAY_URL");
    const std::string_view eff_gw_url =
        (opt_gateway_url->count() > 0)
            ? std::string_view(gateway_url)
            : ((env_gw_url != nullptr) ? std::string_view(env_gw_url) : std::string_view{});
    return muon::instrument::cli::RunGatewayCliArgs(
        passthrough_sub_args,
        eff_gw_url,
        gateway_token,
        opt_timeout_ms->count() > 0 ? timeout_ms : 0,
        as_json);
  }

  // Offline `muonctl actions` reflects compiled (muon.v1.action) MethodOptions directly.
  if (*sc_actions) {
    const auto entries = muon::instrument::cli::ReflectCompiledActionCatalog(actions_service_filter);
    if (as_json) {
      std::cout << muon::instrument::cli::ActionCatalogToJson(entries).dump(2) << "\n";
    } else {
      std::cout << muon::instrument::cli::FormatActionCatalogTable(entries);
    }
    return entries.empty() ? 1 : 0;
  }

  // Offline `muonctl rpc --list` requires zero Backbone sockets or topology files.
  if (*sc_rpc && rpc_list_only) {
    muon::instrument::cli::DynamicRpcCatalog catalog;
    std::string derr;
    if (!catalog.LoadDefaultOrPath(rpc_desc_path, derr)) {
      if (as_json) {
        std::cout << Json{{"ok", false}, {"error", derr}}.dump(2) << "\n";
      } else {
        std::cerr << "Descriptor load error: " << derr << "\n";
      }
      return 1;
    }
    if (as_json) {
      std::cout << catalog.ServicesToJson().dump(2) << "\n";
    } else {
      std::cout << catalog.FormatServicesTable();
    }
    return 0;
  }

  muon::instrument::cli::MuonctlEndpointOverrides ep_ov{};
  if (opt_topology->count() > 0) ep_ov.explicit_topology_path = topology_path;
  ep_ov.has_station_rpc = (opt_station_rpc->count() > 0);
  ep_ov.station_rpc = station_rpc;
  ep_ov.has_rpc_override = (opt_global_rpc->count() > 0);
  ep_ov.rpc_override = global_rpc;
  ep_ov.has_station_state = (opt_station_state->count() > 0);
  ep_ov.station_state = station_state;
  ep_ov.has_state_sub_override = (opt_state_sub->count() > 0);
  ep_ov.state_sub_override = global_state_sub;
  ep_ov.has_daq_rpc = (opt_daq_rpc->count() > 0);
  ep_ov.daq_rpc = daq_rpc;
  ep_ov.has_pipe_rpc = (opt_pipe_rpc->count() > 0);
  ep_ov.pipe_rpc = pipe_rpc;
  ep_ov.has_pipe_state = (opt_pipe_state->count() > 0);
  ep_ov.pipe_state = pipe_state;
  ep_ov.has_regime_rpc = (opt_regime_rpc->count() > 0);
  ep_ov.regime_rpc = regime_rpc;
  ep_ov.has_replay_rpc = (opt_replay_rpc->count() > 0);
  ep_ov.replay_rpc = replay_rpc;

  muon::instrument::cli::MuonctlResolvedTopology topo{};
  std::string topo_err;
  if (!muon::instrument::cli::ResolveMuonctlEndpoints(ep_ov, topo, topo_err)) {
    if (as_json) {
      std::cout << Json{{"ok", false}, {"error_code", "TOPOLOGY_ERROR"}, {"detail", topo_err}}
                       .dump(2)
                << "\n";
    } else {
      std::cerr << "Topology error: " << topo_err << "\n";
    }
    return 1;
  }

  station_rpc = topo.station_rpc;
  station_state = topo.station_state;
  daq_rpc = topo.daq_rpc;
  pipe_rpc = topo.pipe_rpc;
  const std::string resolved_regime_rpc = topo.regime_rpc;

  auto make_opts = [&]() {
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(std::max(100, timeout_ms));
    if (!inherited_authority_token.empty()) {
      ropts.lease_token = std::string(inherited_authority_token);
    }
    if (break_glass) {
      ropts.auth_source = "local_break_glass";
      ropts.role = "break_glass";
      ropts.caller = "muonctl:break_glass";
    } else {
      ropts.caller = "muonctl";
    }
    return ropts;
  };

  const std::string eff_bg_reason =
      break_glass ? ResolveBreakGlassReason(argc, argv, break_glass_reason) : std::string{};
  if (break_glass && !*sc_daq && eff_bg_reason.empty()) {
    if (as_json) {
      std::cout << Json{{"ok", false},
                        {"error_code", "BREAK_GLASS_REASON_REQUIRED"},
                        {"detail", "--break-glass requires a non-empty --reason or --break-glass-reason"}}
                       .dump(2)
                << "\n";
    } else {
      std::cerr << "--break-glass requires a non-empty --reason or --break-glass-reason\n";
    }
    return 2;
  }

  auto is_inproc = [](std::string_view ep) { return ep.rfind("inproc://", 0U) == 0U; };
  muon::backbone::BackboneContext ctx(is_inproc(station_rpc) ? 0 : 1);
  int exit_code = 0;

  auto handle_cmd_res = [&](const auto& res, std::string_view bg_target = {},
                            std::string_view bg_verb = {}) {
    if (!res.status.ok) {
      if (break_glass && !bg_target.empty()) {
        WriteBreakGlassJournalEntry(break_glass_journal_path, bg_target, bg_verb, eff_bg_reason,
                                    false, res.status.detail);
      }
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else {
      if (break_glass && !bg_target.empty()) {
        WriteBreakGlassJournalEntry(break_glass_journal_path, bg_target, bg_verb, eff_bg_reason,
                                    res.reply.accepted(), res.reply.message());
        if (bg_target != "instrument" && bg_target != "station") {
          NotifyStationBreakGlassIfReachable(ctx, station_rpc, timeout_ms, eff_bg_reason);
        }
      }
      PrintCommandResponse(res.reply, as_json);
      if (!res.reply.accepted()) {
        exit_code = 1;
      }
    }
  };

  const bool is_hv_status = *sc_hv && (!*sc_hv_noun_set && !*sc_hv_noun_clr && !*sc_hv_noun_off);
  const bool is_lv_status = *sc_lv && (!*sc_lv_noun_set && !*sc_lv_noun_off);
  const bool is_gas_status =
      *sc_gas && (!*sc_gas_noun_set && !*sc_gas_noun_flow && !*sc_gas_noun_stop);
  const bool is_env_status = static_cast<bool>(*sc_env);
  const bool is_vib_status = *sc_vib && !*sc_vib_noun_ack;
  const bool is_pose_status = *sc_pose && !*sc_pose_noun_tare;

  (void)sc_hv_noun_status;
  (void)sc_lv_noun_status;
  (void)sc_gas_noun_status;
  (void)sc_env_noun_status;
  (void)sc_vib_noun_status;
  (void)sc_pose_noun_status;

  if (*sc_status) {
    muon::backbone::ControlClient rpc(ctx, station_rpc);
    muon::v1::GetStatusRequest req;
    req.set_request_id("muonctl-status");
    const auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
        "instrument", "GetStatus", req, make_opts());
    if (!res.status.ok) {
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else if (as_json) {
      std::cout << ProtoToJson(res.reply).dump(2) << "\n";
    } else {
      const auto& c = res.reply;
      std::cout << "Instrument: instance=" << c.identity().instance_id()
                << " target=" << c.identity().target_id()
                << " health=" << HealthName(c.health())
                << " safety=" << muon::v1::SafetyState_Name(c.safety())
                << " lifecycle=" << muon::v1::LifecycleState_Name(c.lifecycle())
                << " authority=" << muon::v1::AuthorityKind_Name(c.authority().kind())
                << " context=" << c.context().regime_label()
                << " run=" << (c.current_run_id().empty() ? "-" : c.current_run_id())
                << " threshold_epoch=" << c.threshold_epoch_id()
                << " bypass=" << (c.maintenance_bypass().active() ? "active" : "off")
                << "\n";
    }
  } else if (*sc_overview) {
    muon::backbone::ControlClient rpc(ctx, station_rpc);
    muon::v1::GetStatusRequest req;
    req.set_request_id("muonctl-overview");
    const auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::StationOverview>(
        "instrument", "GetOverview", req, make_opts());
    if (!res.status.ok) {
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else if (as_json) {
      std::cout << ProtoToJson(res.reply).dump(2) << "\n";
    } else {
      const auto& ov = res.reply;
      const auto* hv = muon::instrument::FindSnapshotHv(ov);
      const auto* lv = muon::instrument::FindSnapshotLv(ov);
      const auto* gas = muon::instrument::FindSnapshotGas(ov);
      const auto* reg = muon::instrument::FindSnapshotRegime(ov);
      const auto envs = muon::instrument::CollectSnapshotEnvs(ov);
      const auto vibs = muon::instrument::CollectSnapshotVibrations(ov);
      std::cout << "Overview: instrument=" << muon::v1::LifecycleState_Name(ov.instrument().lifecycle())
                << " safety=" << muon::v1::SafetyState_Name(ov.instrument().safety())
                << " hv=" << HealthName(hv ? hv->health() : muon::v1::HEALTH_UNSPECIFIED)
                << " lv=" << HealthName(lv ? lv->health() : muon::v1::HEALTH_UNSPECIFIED)
                << " gas=" << HealthName(gas ? gas->health() : muon::v1::HEALTH_UNSPECIFIED)
                << " envs=" << envs.size()
                << " vibrations=" << vibs.size()
                << " regime=" << (reg ? reg->state().regime_label() : std::string("-"))
                << "\n";
    }
  } else if (*sc_start) {
    muon::backbone::ControlClient rpc(ctx, station_rpc);
    muon::v1::StartRecipeRequest req;
    req.set_recipe_id("continuous_campaign");
    req.set_reason("muonctl start-campaign");
    handle_cmd_res(rpc.call<muon::v1::StartRecipeRequest, muon::v1::CommandResponse>(
        "instrument", "StartRecipe", req, make_opts()));
  } else if (*sc_stop) {
    muon::backbone::ControlClient rpc(ctx, station_rpc);
    muon::v1::StopRecipeRequest req;
    req.set_reason("muonctl stop-campaign");
    handle_cmd_res(rpc.call<muon::v1::StopRecipeRequest, muon::v1::CommandResponse>(
        "instrument", "StopRecipe", req, make_opts()));
  } else if (*sc_cal) {
    muon::backbone::ControlClient rpc(ctx, station_rpc);
    muon::v1::StartRecipeRequest req;
    req.set_recipe_id(cal_kind == "alignment" ? "alignment" : "pedestal");
    req.set_reason("muonctl run-calibration:" + cal_kind);
    Json params = Json::object();
    if (!cal_kind.empty()) params["kind"] = cal_kind;
    if (opt_cal_ksig->count() > 0) params["k_sigma"] = cal_k_sigma;
    if (opt_cal_dur->count() > 0) params["duration_s"] = cal_duration_s;
    req.set_params_override_json(params.dump());
    handle_cmd_res(rpc.call<muon::v1::StartRecipeRequest, muon::v1::CommandResponse>(
        "instrument", "StartRecipe", req, make_opts()));
  } else if (*sc_mode) {
    muon::backbone::ControlClient rpc(ctx, station_rpc);
    if (mode_val == "autonomous") {
      muon::v1::ReleaseAuthorityRequest req;
      req.set_authority_token(lease_token);
      req.set_reason(mode_reason);
      const auto res =
          rpc.call<muon::v1::ReleaseAuthorityRequest, muon::v1::ReleaseAuthorityResponse>(
              "instrument", "ReleaseAuthority", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else if (as_json) {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      } else {
        std::cout << (res.reply.released() ? "RELEASED" : "REJECTED")
                  << " authority=" << muon::v1::AuthorityKind_Name(res.reply.authority().kind())
                  << "\n";
      }
      if (res.status.ok && !res.reply.released()) exit_code = 1;
    } else {
      muon::v1::RequestAuthorityRequest req;
      req.set_kind(mode_val == "maintenance" ? muon::v1::AUTHORITY_KIND_MAINTENANCE
                                             : muon::v1::AUTHORITY_KIND_OPERATOR);
      req.set_principal(CurrentLocalUsername());
      req.set_ttl_seconds(mode_revert_s > 0U ? mode_revert_s : 120U);
      req.set_reason(mode_reason);
      req.set_authority_token(lease_token);
      auto ropts = make_opts();
      if (mode_val == "maintenance" && !break_glass) ropts.role = "engineer";
      const auto res =
          rpc.call<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
              "instrument", "RequestAuthority", req, ropts);
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else if (as_json) {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      } else {
        std::cout << (res.reply.granted() ? "GRANTED" : "REJECTED")
                  << " token=" << res.reply.authority_token()
                  << " principal=" << res.reply.authority().principal() << "\n";
      }
      if (res.status.ok && !res.reply.granted()) exit_code = 1;
    }
  } else if (*sc_lease) {
    const std::string eff_target =
        (lease_target == "station" || lease_target == "coordinator") ? "instrument" : lease_target;
    const std::string target_ep = (eff_target == "instrument") ? station_rpc : topo.RpcForService(eff_target);
    if (break_glass && RejectNonLocalBreakGlass(target_ep, as_json)) {
      WriteBreakGlassJournalEntry(break_glass_journal_path, eff_target, "lease:" + lease_op,
                                  eff_bg_reason, false, "non_local_endpoint");
      ctx.shutdown();
      return 1;
    }
    muon::backbone::ControlClient rpc(ctx, target_ep);
    if (eff_target == "instrument") {
      if (lease_op == "release") {
        muon::v1::ReleaseAuthorityRequest req;
        req.set_authority_token(lease_token);
        req.set_reason(break_glass ? eff_bg_reason : "muonctl lease release");
        const auto res =
            rpc.call<muon::v1::ReleaseAuthorityRequest, muon::v1::ReleaseAuthorityResponse>(
                "instrument", "ReleaseAuthority", req, make_opts());
        if (!res.status.ok) {
          PrintRpcFailure(res.status, as_json);
          exit_code = 1;
        } else if (as_json) {
          std::cout << ProtoToJson(res.reply).dump(2) << "\n";
        } else {
          std::cout << (res.reply.released() ? "RELEASED" : "REJECTED") << "\n";
        }
        if (res.status.ok && !res.reply.released()) exit_code = 1;
      } else if (lease_op == "acquire" || lease_op == "renew" || lease_op == "reclaim") {
        muon::v1::RequestAuthorityRequest req;
        if (break_glass || lease_op == "reclaim") {
          req.set_kind(muon::v1::AUTHORITY_KIND_BREAK_GLASS);
          req.set_preempt_existing(true);
        } else {
          req.set_kind(lease_manual ? muon::v1::AUTHORITY_KIND_OPERATOR
                                    : muon::v1::AUTHORITY_KIND_AUTONOMOUS);
        }
        req.set_principal(lease_holder);
        req.set_ttl_seconds(lease_ttl);
        req.set_authority_token(lease_token);
        req.set_reason(break_glass ? eff_bg_reason : ("muonctl lease " + lease_op));
        const auto res =
            rpc.call<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
                "instrument", "RequestAuthority", req, make_opts());
        if (!res.status.ok) {
          if (break_glass) {
            WriteBreakGlassJournalEntry(break_glass_journal_path, eff_target, "lease:" + lease_op,
                                        eff_bg_reason, false, res.status.detail);
          }
          PrintRpcFailure(res.status, as_json);
          exit_code = 1;
        } else {
          if (break_glass) {
            WriteBreakGlassJournalEntry(break_glass_journal_path, eff_target, "lease:" + lease_op,
                                        eff_bg_reason, res.reply.granted(), res.reply.message());
          }
          if (as_json) {
            std::cout << ProtoToJson(res.reply).dump(2) << "\n";
          } else {
            std::cout << (res.reply.granted() ? "GRANTED" : "REJECTED")
                      << " token=" << res.reply.authority_token()
                      << " principal=" << res.reply.authority().principal() << "\n";
          }
          if (!res.reply.granted()) exit_code = 1;
        }
      } else {
        muon::v1::GetStatusRequest req;
        req.set_request_id("muonctl-lease-status");
        const auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
            "instrument", "GetStatus", req, make_opts());
        if (!res.status.ok) {
          PrintRpcFailure(res.status, as_json);
          exit_code = 1;
        } else if (as_json) {
          std::cout << ProtoToJson(res.reply.authority()).dump(2) << "\n";
        } else {
          std::cout << "authority=" << muon::v1::AuthorityKind_Name(res.reply.authority().kind())
                    << " principal=" << res.reply.authority().principal()
                    << " ttl_s=" << res.reply.authority().remaining_ttl_seconds() << "\n";
        }
      }
    } else {
      muon::v1::ManageLeaseRequest req;
      if (lease_op == "acquire") req.set_action(muon::v1::LEASE_ACTION_ACQUIRE);
      else if (lease_op == "renew") req.set_action(muon::v1::LEASE_ACTION_RENEW);
      else if (lease_op == "release") req.set_action(muon::v1::LEASE_ACTION_RELEASE);
      else if (lease_op == "reclaim") req.set_action(muon::v1::LEASE_ACTION_FORCE_RECLAIM);
      else req.set_action(muon::v1::LEASE_ACTION_GET);
      req.set_holder(lease_holder);
      req.set_token(lease_token);
      req.set_ttl_seconds(lease_ttl);
      req.set_manual_override(lease_manual);
      req.set_reason(break_glass ? eff_bg_reason : "muonctl");
      const auto res = rpc.call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
          eff_target, "ManageLease", req, make_opts());
      if (!res.status.ok) {
        if (break_glass) {
          WriteBreakGlassJournalEntry(break_glass_journal_path, eff_target, "lease:" + lease_op,
                                      eff_bg_reason, false, res.status.detail);
        }
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        if (break_glass && lease_op == "reclaim") {
          WriteBreakGlassJournalEntry(break_glass_journal_path, eff_target, "lease:reclaim",
                                      eff_bg_reason, res.reply.ok(), res.reply.lease().holder());
          NotifyStationBreakGlassIfReachable(ctx, station_rpc, timeout_ms, eff_bg_reason);
        }
        if (as_json) {
          std::cout << ProtoToJson(res.reply).dump(2) << "\n";
        } else {
          std::cout << (res.reply.ok() ? "OK" : "ERR")
                    << " token=" << res.reply.lease().token()
                    << " holder=" << res.reply.lease().holder() << "\n";
        }
      }
    }
  } else if (*sc_ack) {
    muon::backbone::ControlClient rpc(ctx, station_rpc);
    muon::v1::SafetyAckRequest req;
    req.set_reason(ack_reason);
    req.set_issued_by("muonctl");
    handle_cmd_res(rpc.call<muon::v1::SafetyAckRequest, muon::v1::CommandResponse>(
        "instrument", "SafetyAck", req, make_opts()));
  } else if (*sc_fault_reset) {
    const std::string eff_reason = break_glass ? eff_bg_reason : fr_reason;
    const char* env_gw = std::getenv("MUON_GATEWAY_URL");
    bool local_station_ipc_present =
        (opt_station_rpc->count() > 0) || (opt_global_rpc->count() > 0);
    if (!local_station_ipc_present && station_rpc.rfind("ipc://", 0U) == 0U) {
      std::error_code ec;
      local_station_ipc_present = std::filesystem::exists(station_rpc.substr(6U), ec);
    }
    if (break_glass && (opt_gateway_url->count() > 0)) {
      (void)RejectNonLocalBreakGlass(gateway_url, as_json);
      WriteBreakGlassJournalEntry(break_glass_journal_path, "instrument", "fault_reset",
                                  eff_bg_reason, false, "non_local_endpoint");
      ctx.shutdown();
      return 1;
    }
    const bool use_remote_gw =
        !break_glass &&
        ((opt_gateway_url->count() > 0) ||
         (env_gw != nullptr && *env_gw != '\0' && !local_station_ipc_present));

    bool top_token_in_argv = false;
    for (int i = 1; i < parse_argc; ++i) {
      const std::string_view a(argv[i]);
      if (a == "--token" || a.rfind("--token=", 0U) == 0U) {
        top_token_in_argv = true;
        break;
      }
    }
    std::string eff_auth_tok = fr_token;
    if (eff_auth_tok.empty() && !lease_token.empty()) {
      eff_auth_tok = lease_token;
    }
    if (eff_auth_tok.empty() && !inherited_authority_token.empty()) {
      eff_auth_tok = std::string(inherited_authority_token);
    }
    if (eff_auth_tok.empty() && !use_remote_gw && top_token_in_argv && !gateway_token.empty()) {
      eff_auth_tok = gateway_token;
    }

    if (use_remote_gw) {
      const std::string rem_url =
          (opt_gateway_url->count() > 0) ? gateway_url : std::string(env_gw);
      Json body = {{"reason", eff_reason}};
      if (!eff_auth_tok.empty()) {
        body["authority_token"] = eff_auth_tok;
      }
      int http_st = 0;
      std::string resp_body;
      std::string rem_err;
      if (!muon::instrument::cli::InvokeGatewayRemoteRpcJson(
              rem_url, gateway_token, "instrument", "FaultReset", body.dump(), timeout_ms, http_st,
              resp_body, rem_err)) {
        PrintRpcFailure(
            muon::backbone::ControlStatus::Error(502, "GATEWAY_UNREACHABLE", rem_err), as_json);
        exit_code = 1;
      } else if (http_st >= 400) {
        const auto parsed = Json::parse(resp_body, nullptr, false);
        const std::string err_code =
            (parsed.is_object() && parsed.contains("error_code") &&
             parsed["error_code"].is_string())
                ? parsed["error_code"].get<std::string>()
                : std::string("GATEWAY_RPC_REJECTED");
        const std::string detail =
            (parsed.is_object() && parsed.contains("detail") && parsed["detail"].is_string())
                ? parsed["detail"].get<std::string>()
                : resp_body;
        PrintRpcFailure(muon::backbone::ControlStatus::Error(http_st, err_code, detail), as_json);
        exit_code = 1;
      } else {
        muon::v1::CommandResponse rep;
        google::protobuf::util::JsonParseOptions jopt;
        jopt.ignore_unknown_fields = true;
        if (google::protobuf::util::JsonStringToMessage(resp_body, &rep, jopt).ok()) {
          PrintCommandResponse(rep, as_json);
          if (!rep.accepted()) {
            exit_code = 1;
          }
        } else {
          const auto parsed = Json::parse(resp_body, nullptr, false);
          if (as_json) {
            std::cout << (parsed.is_discarded() ? resp_body : parsed.dump(2)) << "\n";
          } else {
            std::cout << resp_body << "\n";
          }
          if (parsed.is_object() && !parsed.value("accepted", true)) {
            exit_code = 1;
          }
        }
      }
    } else {
      if (break_glass && RejectNonLocalBreakGlass(station_rpc, as_json)) {
        WriteBreakGlassJournalEntry(break_glass_journal_path, "instrument", "fault_reset",
                                    eff_bg_reason, false, "non_local_endpoint");
        ctx.shutdown();
        return 1;
      }
      muon::backbone::ControlClient rpc(ctx, station_rpc);
      muon::v1::FaultResetRequest req;
      req.set_reason(eff_reason);
      if (!eff_auth_tok.empty()) {
        req.set_authority_token(eff_auth_tok);
      }
      auto copts = make_opts();
      if (!eff_auth_tok.empty()) {
        copts.lease_token = eff_auth_tok;
      }
      handle_cmd_res(rpc.call<muon::v1::FaultResetRequest, muon::v1::CommandResponse>(
                         "instrument", "FaultReset", req, copts),
                     "instrument", "fault_reset");
      rpc.stop();
    }
  } else if (*sc_bypass) {
    const std::string eff_bp_target =
        (bp_target == "station" || bp_target == "coordinator") ? "instrument" : bp_target;
    muon::backbone::ControlClient rpc(
        ctx, (eff_bp_target == "instrument") ? station_rpc : topo.RpcForService(eff_bp_target));
    muon::v1::SetBypassRequest req;
    req.set_enable(!bp_cancel && bp_ttl > 0U);
    req.set_ttl_seconds(bp_cancel ? 0U : bp_ttl);
    req.set_reason(bp_reason);
    req.set_issued_by(bp_op);
    const auto res = rpc.call<muon::v1::SetBypassRequest, muon::v1::SetBypassResponse>(
        eff_bp_target, "SetBypass", req, make_opts());
    if (!res.status.ok) {
      PrintRpcFailure(res.status, as_json);
      exit_code = 1;
    } else if (as_json) {
      std::cout << ProtoToJson(res.reply).dump(2) << "\n";
    } else {
      std::cout << (res.reply.ok() ? "OK" : "ERR")
                << " active=" << (res.reply.bypass().active() ? "true" : "false")
                << " remaining=" << res.reply.bypass().remaining_seconds() << "s\n";
    }
  } else if (*sc_preempt) {
    const std::string eff_sp_target =
        (sp_target == "station" || sp_target == "coordinator") ? "instrument" : sp_target;
    const std::string sp_ep =
        (eff_sp_target == "instrument") ? station_rpc : topo.RpcForService(eff_sp_target);
    if (break_glass && RejectNonLocalBreakGlass(sp_ep, as_json)) {
      ctx.shutdown();
      return 1;
    }
    muon::backbone::ControlClient rpc(ctx, sp_ep);
    muon::v1::SafetyCommandRequest req;
    req.set_verb(sp_verb == "abort" ? muon::v1::SAFETY_PREEMPTION_ABORT
                                    : muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
    req.set_issued_by("muonctl");
    req.set_reason(sp_reason);
    const std::string method = (eff_sp_target == "instrument") ? "SafetyPreempt" : "SafetyCommand";
    handle_cmd_res(rpc.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
        eff_sp_target, method, req, make_opts()),
        eff_sp_target, sp_verb);
  } else if (*sc_maint) {
    if (break_glass && RejectNonLocalBreakGlass(station_rpc, as_json)) {
      ctx.shutdown();
      return 1;
    }
    muon::backbone::ControlClient rpc(ctx, station_rpc);
    muon::backbone::ControlCallOptions maint_opts = make_opts();
    if (!break_glass) maint_opts.role = "engineer";
    if (*sc_maint_acq) {
      muon::v1::RequestAuthorityRequest req;
      req.set_kind(muon::v1::AUTHORITY_KIND_MAINTENANCE);
      req.set_principal(maint_principal);
      req.set_ttl_seconds(maint_ttl_s);
      req.set_reason(maint_reason);
      for (const auto& s : maint_scopes) req.add_scopes(s);
      const auto res =
          rpc.call<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
              "instrument", "RequestAuthority", req, maint_opts);
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else if (as_json) {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      } else {
        std::cout << (res.reply.granted() ? "GRANTED" : "REJECTED")
                  << " token=" << res.reply.authority_token()
                  << " principal=" << res.reply.authority().principal() << "\n";
      }
      if (res.status.ok && !res.reply.granted()) exit_code = 1;
    } else if (*sc_maint_rel) {
      muon::v1::ReleaseAuthorityRequest req;
      req.set_authority_token(maint_token);
      req.set_reason(maint_reason);
      const auto res =
          rpc.call<muon::v1::ReleaseAuthorityRequest, muon::v1::ReleaseAuthorityResponse>(
              "instrument", "ReleaseAuthority", req, maint_opts);
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else if (as_json) {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      } else {
        std::cout << (res.reply.released() ? "RELEASED" : "REJECTED") << "\n";
      }
      if (res.status.ok && !res.reply.released()) exit_code = 1;
    } else if (*sc_maint_cmd) {
      muon::v1::DomainCommandRequest req;
      req.set_instance_id(maint_cmd_dom);
      req.set_authority_token(maint_token);
      req.set_reason(maint_reason);
      if (maint_cmd_dom == "hv" && maint_cmd_verb == "set_channel") {
        auto* h = req.mutable_hv_set_channel();
        h->set_channel_id(maint_ch);
        if (opt_mc_en->count() > 0) h->set_enable(maint_enable);
        if (opt_mc_sp->count() > 0) h->set_setpoint_v(maint_sp);
        h->set_issued_by(CurrentLocalUsername());
      } else if (maint_cmd_dom == "hv" && maint_cmd_verb == "ramp_all_off") {
        req.mutable_hv_ramp_all_off()->set_reason(maint_reason);
      } else if (maint_cmd_dom == "hv" && maint_cmd_verb == "clear_trip") {
        auto* c = req.mutable_hv_clear_trip();
        c->set_channel_id(maint_ch);
        c->set_reason(maint_reason);
      } else if (maint_cmd_dom == "lv" && maint_cmd_verb == "set_rail") {
        auto* l = req.mutable_lv_set_rail();
        l->set_rail_id(maint_ch);
        l->set_enable(maint_enable);
      } else if (maint_cmd_dom == "lv" && maint_cmd_verb == "all_off") {
        req.mutable_lv_all_off()->set_reason(maint_reason);
      } else if (maint_cmd_dom == "gas" && maint_cmd_verb == "set_flow") {
        auto* g = req.mutable_gas_set_flow();
        if (opt_mc_fl->count() > 0) g->set_flow_set_sccm(maint_flow);
      } else if (maint_cmd_dom == "gas" && maint_cmd_verb == "stop_flow") {
        req.mutable_gas_stop_flow()->set_reason(maint_reason);
      } else if (maint_cmd_dom == "pose" && maint_cmd_verb == "tare") {
        req.mutable_pose_tare()->set_clear_tare(!maint_enable);
      } else if (maint_cmd_dom == "vibration" && maint_cmd_verb == "ack_shock") {
        req.mutable_vibration_ack_shock()->set_reason(maint_reason);
      } else if (maint_cmd_dom == "daq" && maint_cmd_verb == "start") {
        req.mutable_daq_start_run()->set_comment(maint_reason);
      } else if (maint_cmd_dom == "daq" && maint_cmd_verb == "stop") {
        req.mutable_daq_stop_run()->set_reason(maint_reason);
      } else if (maint_cmd_dom == "daq" && maint_cmd_verb == "connect") {
        req.mutable_daq_prepare();
      } else {
        auto* gen = req.mutable_generic();
        gen->set_command(maint_cmd_verb);
        if (!maint_params_json.empty()) gen->set_json_params(maint_params_json);
      }
      handle_cmd_res(rpc.call<muon::v1::DomainCommandRequest, muon::v1::CommandResponse>(
          "instrument", "DomainCommand", req, maint_opts),
          maint_cmd_dom, maint_cmd_verb);
    }
    rpc.stop();
  } else if (*sc_safety) {
    const auto verb = *sc_safety_abort ? muon::v1::SAFETY_PREEMPTION_ABORT
                                       : muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY;
    if (break_glass && RejectNonLocalBreakGlass(station_rpc, as_json)) {
      ctx.shutdown();
      return 1;
    }
    muon::backbone::ControlClient srpc(ctx, station_rpc);
    muon::v1::SafetyCommandRequest req;
    req.set_verb(verb);
    req.set_issued_by(CurrentLocalUsername());
    req.set_reason(safety_reason);
    const auto st_res = srpc.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
        "instrument", "SafetyPreempt", req, make_opts());
    srpc.stop();
    if (!safety_direct_dir.empty() || !st_res.status.ok) {
      Json dir_rep = Json::object();
      auto direct_ep = [&](std::string_view svc) {
        if (!safety_direct_dir.empty()) {
          std::vector<std::string> candidates;
          if (svc == "daq") {
            candidates = {
                "ipc://" + safety_direct_dir + "/muon-daq.control.ipc",
            };
          } else {
            std::string slug(svc);
            for (char& ch : slug) {
              if (ch == '/' || ch == '_') ch = '-';
            }
            candidates = {
                "ipc://" + safety_direct_dir + "/muon-" + slug + ".control.ipc",
            };
          }
          for (const auto& cand : candidates) {
            if (muon::instrument::cli::IsEndpointLikelyReachable(cand)) return cand;
          }
          return candidates.front();
        }
        return topo.RpcForService(svc);
      };
      const std::vector<const char*> direct_doms =
          *sc_safety_abort
              ? std::vector<const char*>{"hv", "lv", "gas"}
              : (muon::instrument_core::ShouldPreemptGasOnSafeStandby(safety_reason)
                     ? std::vector<const char*>{"hv", "gas"}
                     : std::vector<const char*>{"hv"});
      for (const char* dom : direct_doms) {
        const std::string ep = direct_ep(dom);
        if (!muon::instrument::cli::IsEndpointLikelyReachable(ep)) continue;
        muon::backbone::ControlClient drpc(ctx, ep);
        auto r = drpc.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
            dom, "SafetyCommand", req, make_opts());
        dir_rep[dom] = r.status.ok && r.reply.accepted();
        drpc.stop();
      }
      const std::string daq_ep = direct_ep("daq");
      if (muon::instrument::cli::IsEndpointLikelyReachable(daq_ep)) {
        muon::backbone::ControlClient drpc(ctx, daq_ep);
        if (*sc_safety_abort) {
          muon::v1::DaqLifecycleRequest dreq;
          dreq.set_issued_by(CurrentLocalUsername());
          dreq.set_reason(safety_reason);
          auto r = drpc.call<muon::v1::DaqLifecycleRequest, muon::v1::CommandResponse>(
              "daq", "Abort", dreq, make_opts());
          dir_rep["daq"] = r.status.ok && r.reply.accepted();
        } else {
          muon::v1::DaqStopRunRequest dreq;
          dreq.set_reason(safety_reason);
          auto r = drpc.call<muon::v1::DaqStopRunRequest, muon::v1::CommandResponse>(
              "daq", "StopRun", dreq, make_opts());
          dir_rep["daq"] = r.status.ok && r.reply.accepted();
        }
        drpc.stop();
      }
      if (as_json) {
        std::cout << Json{{"station_ok", st_res.status.ok && st_res.reply.accepted()},
                          {"direct", dir_rep}}.dump(2)
                  << "\n";
      } else {
        std::cout << "safety " << (*sc_safety_abort ? "abort" : "standby")
                  << " station=" << (st_res.status.ok ? "OK" : "UNREACHABLE")
                  << " direct=" << dir_rep.dump() << "\n";
      }
      if (!st_res.status.ok && dir_rep.empty()) exit_code = 1;
    } else {
      handle_cmd_res(st_res, "instrument", *sc_safety_abort ? "safety:abort" : "safety:standby");
    }
  } else if (*sc_domains || is_hv_status || is_lv_status || is_gas_status || is_env_status ||
             is_vib_status || is_pose_status) {
    std::string eff_dom = dom_name;
    if (is_hv_status) eff_dom = "hv";
    else if (is_lv_status) eff_dom = "lv";
    else if (is_gas_status) eff_dom = "gas";
    else if (is_env_status) eff_dom = env_noun_zone;
    else if (is_vib_status) eff_dom = vib_noun_zone;
    else if (is_pose_status) eff_dom = "pose";

    std::vector<std::string> targets;
    if (eff_dom == "all") {
      targets = {"lv",           "hv",           "gas",          "env/internal",
                 "env/external", "vibration/internal", "vibration/external", "pose"};
    } else if (eff_dom == "env") {
      targets = {"env/internal", "env/external"};
    } else if (eff_dom == "vibration") {
      targets = {"vibration/internal", "vibration/external"};
    } else {
      targets = {eff_dom};
    }
    Json out_map = Json::object();
    for (const auto& d : targets) {
      const std::string target_ep = topo.RpcForService(d, dom_rpc_override);
      if ((eff_dom == "all" || eff_dom == "env" || eff_dom == "vibration") &&
          !muon::instrument::cli::IsEndpointLikelyReachable(target_ep)) {
        continue;
      }
      muon::backbone::ControlClient rpc(ctx, target_ep);
      muon::v1::GetStatusRequest req;
      req.set_request_id("muonctl-dom-" + d);
      if (d == "lv") {
        auto r = rpc.call<muon::v1::GetStatusRequest, muon::v1::LvStatus>(d, "GetStatus", req, make_opts());
        if (r.status.ok) out_map[d] = ProtoToJson(r.reply);
      } else if (d == "hv") {
        auto r = rpc.call<muon::v1::GetStatusRequest, muon::v1::HvStatus>(d, "GetStatus", req, make_opts());
        if (r.status.ok) out_map[d] = ProtoToJson(r.reply);
      } else if (d == "gas") {
        auto r = rpc.call<muon::v1::GetStatusRequest, muon::v1::GasStatus>(d, "GetStatus", req, make_opts());
        if (r.status.ok) out_map[d] = ProtoToJson(r.reply);
      } else if (d.rfind("env", 0U) == 0U) {
        auto r = rpc.call<muon::v1::GetStatusRequest, muon::v1::EnvStatus>(d, "GetStatus", req, make_opts());
        if (r.status.ok) out_map[d] = ProtoToJson(r.reply);
      } else if (d.rfind("vibration", 0U) == 0U) {
        auto r = rpc.call<muon::v1::GetStatusRequest, muon::v1::VibrationStatus>(d, "GetStatus", req, make_opts());
        if (r.status.ok) out_map[d] = ProtoToJson(r.reply);
      } else if (d == "pose") {
        auto r = rpc.call<muon::v1::GetStatusRequest, muon::v1::PoseStatus>(d, "GetStatus", req, make_opts());
        if (r.status.ok) out_map[d] = ProtoToJson(r.reply);
      }
      rpc.stop();
    }
    if (eff_dom == "env" && out_map.empty()) {
      const std::string fallback_ep = topo.RpcForService("env", dom_rpc_override);
      if (muon::instrument::cli::IsEndpointLikelyReachable(fallback_ep)) {
        muon::backbone::ControlClient rpc(ctx, fallback_ep);
        muon::v1::GetStatusRequest req;
        req.set_request_id("muonctl-dom-env");
        auto r = rpc.call<muon::v1::GetStatusRequest, muon::v1::EnvStatus>(
            "env", "GetStatus", req, make_opts());
        if (r.status.ok) out_map["env"] = ProtoToJson(r.reply);
        rpc.stop();
      }
    } else if (eff_dom == "vibration" && out_map.empty()) {
      const std::string fallback_ep = topo.RpcForService("vibration", dom_rpc_override);
      if (muon::instrument::cli::IsEndpointLikelyReachable(fallback_ep)) {
        muon::backbone::ControlClient rpc(ctx, fallback_ep);
        muon::v1::GetStatusRequest req;
        req.set_request_id("muonctl-dom-vib");
        auto r = rpc.call<muon::v1::GetStatusRequest, muon::v1::VibrationStatus>(
            "vibration", "GetStatus", req, make_opts());
        if (r.status.ok) out_map["vibration"] = ProtoToJson(r.reply);
        rpc.stop();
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
  } else if (*sc_hv_set || *sc_hv_noun_set) {
    const std::string eff_rpc = !hv_rpc.empty() ? hv_rpc : dom_rpc_override;
    const std::string ep = topo.RpcForService("hv", eff_rpc);
    if (break_glass && RejectNonLocalBreakGlass(ep, as_json)) {
      WriteBreakGlassJournalEntry(break_glass_journal_path, "hv", "SetChannel", eff_bg_reason,
                                  false, "non_local_endpoint");
      ctx.shutdown();
      return 1;
    }
    const auto& refs = *sc_hv_noun_set ? hv_set_opts_noun : hv_set_opts_flat;
    muon::backbone::ControlClient rpc(ctx, ep);
    muon::v1::HvSetChannelRequest req;
    req.set_channel_id(hv_ch);
    if (refs.en->count() > 0) req.set_enable(hv_enable);
    if (refs.sp->count() > 0) req.set_setpoint_v(hv_sp);
    if (refs.ru->count() > 0) req.set_ramp_up_v_per_s(hv_ramp_up);
    if (refs.rd->count() > 0) req.set_ramp_down_v_per_s(hv_ramp_down);
    if (refs.il->count() > 0) req.set_current_limit_na(hv_ilim);
    if (refs.ilen->count() > 0) req.set_current_limit_enabled(hv_ilim_en);
    req.set_issued_by("muonctl");
    req.set_lease_token(hv_lease);
    handle_cmd_res(rpc.call<muon::v1::HvSetChannelRequest, muon::v1::CommandResponse>(
        "hv", "SetChannel", req, make_opts()),
        "hv", "SetChannel:" + hv_ch);
  } else if (*sc_hv_clr || *sc_hv_noun_clr) {
    const std::string eff_rpc = !hv_clr_rpc.empty() ? hv_clr_rpc : dom_rpc_override;
    const std::string ep = topo.RpcForService("hv", eff_rpc);
    if (break_glass && RejectNonLocalBreakGlass(ep, as_json)) {
      ctx.shutdown();
      return 1;
    }
    muon::backbone::ControlClient rpc(ctx, ep);
    muon::v1::HvClearTripRequest req;
    req.set_channel_id(hv_clr_ch);
    req.set_issued_by("muonctl");
    req.set_reason(break_glass ? eff_bg_reason : hv_clr_reason);
    req.set_lease_token(hv_clr_lease);
    handle_cmd_res(rpc.call<muon::v1::HvClearTripRequest, muon::v1::CommandResponse>(
        "hv", "ClearTrip", req, make_opts()),
        "hv", "ClearTrip:" + hv_clr_ch);
  } else if (*sc_hv_off || *sc_hv_noun_off) {
    const std::string eff_rpc = !hv_off_rpc.empty() ? hv_off_rpc : dom_rpc_override;
    const std::string ep = topo.RpcForService("hv", eff_rpc);
    if (break_glass && RejectNonLocalBreakGlass(ep, as_json)) {
      WriteBreakGlassJournalEntry(break_glass_journal_path, "hv", "RampAllOff", eff_bg_reason,
                                  false, "non_local_endpoint");
      ctx.shutdown();
      return 1;
    }
    muon::backbone::ControlClient rpc(ctx, ep);
    muon::v1::HvRampAllOffRequest req;
    req.set_issued_by("muonctl");
    req.set_reason(break_glass ? eff_bg_reason : hv_off_reason);
    req.set_lease_token(hv_off_lease);
    handle_cmd_res(rpc.call<muon::v1::HvRampAllOffRequest, muon::v1::CommandResponse>(
        "hv", "RampAllOff", req, make_opts()),
        "hv", "RampAllOff");
  } else if (*sc_lv_set || *sc_lv_noun_set) {
    const std::string eff_rpc = !lv_rpc.empty() ? lv_rpc : dom_rpc_override;
    const std::string ep = topo.RpcForService("lv", eff_rpc);
    if (break_glass && RejectNonLocalBreakGlass(ep, as_json)) {
      WriteBreakGlassJournalEntry(break_glass_journal_path, "lv", "SetRail", eff_bg_reason, false,
                                  "non_local_endpoint");
      ctx.shutdown();
      return 1;
    }
    muon::backbone::ControlClient rpc(ctx, ep);
    muon::v1::LvSetRailRequest req;
    req.set_rail_id(lv_rail);
    req.set_enable(lv_enable);
    req.set_issued_by("muonctl");
    req.set_lease_token(lv_lease);
    handle_cmd_res(rpc.call<muon::v1::LvSetRailRequest, muon::v1::CommandResponse>(
        "lv", "SetRail", req, make_opts()),
        "lv", "SetRail:" + lv_rail);
  } else if (*sc_lv_off || *sc_lv_noun_off) {
    const std::string eff_rpc = !lv_off_rpc.empty() ? lv_off_rpc : dom_rpc_override;
    const std::string ep = topo.RpcForService("lv", eff_rpc);
    if (break_glass && RejectNonLocalBreakGlass(ep, as_json)) {
      WriteBreakGlassJournalEntry(break_glass_journal_path, "lv", "AllOff", eff_bg_reason, false,
                                  "non_local_endpoint");
      ctx.shutdown();
      return 1;
    }
    muon::backbone::ControlClient rpc(ctx, ep);
    muon::v1::LvAllOffRequest req;
    req.set_issued_by("muonctl");
    req.set_reason(break_glass ? eff_bg_reason : lv_off_reason);
    req.set_lease_token(lv_off_lease);
    handle_cmd_res(rpc.call<muon::v1::LvAllOffRequest, muon::v1::CommandResponse>(
        "lv", "AllOff", req, make_opts()),
        "lv", "AllOff");
  } else if (*sc_gas_set || *sc_gas_noun_set) {
    const std::string eff_rpc = !gas_rpc.empty() ? gas_rpc : dom_rpc_override;
    const std::string ep = topo.RpcForService("gas", eff_rpc);
    if (break_glass && RejectNonLocalBreakGlass(ep, as_json)) {
      WriteBreakGlassJournalEntry(break_glass_journal_path, "gas", "Command", eff_bg_reason, false,
                                  "non_local_endpoint");
      ctx.shutdown();
      return 1;
    }
    const auto& refs = *sc_gas_noun_set ? gas_set_opts_noun : gas_set_opts_flat;
    muon::backbone::ControlClient rpc(ctx, ep);
    muon::v1::GasCommandRequest req;
    if (refs.mode->count() > 0) {
      if (gas_mode == "continuous") req.set_mode(muon::v1::GAS_MODE_CONTINUOUS);
      else if (gas_mode == "auto_cycle") req.set_mode(muon::v1::GAS_MODE_AUTO_CYCLE);
      else if (gas_mode == "purge") req.set_mode(muon::v1::GAS_MODE_PURGE);
      else req.set_mode(muon::v1::GAS_MODE_CLOSED);
    }
    if (refs.flow->count() > 0) req.set_flow_set_sccm(gas_flow);
    if (refs.on->count() > 0) req.set_cycle_on_minutes(gas_on_m);
    if (refs.off->count() > 0) req.set_cycle_off_minutes(gas_off_m);
    if (refs.purge->count() > 0) req.set_purge(gas_purge);
    req.set_issued_by("muonctl");
    req.set_lease_token(gas_lease);
    handle_cmd_res(rpc.call<muon::v1::GasCommandRequest, muon::v1::CommandResponse>(
        "gas", "Command", req, make_opts()),
        "gas", "Command");
  } else if (*sc_gas_flow || *sc_gas_noun_flow) {
    const std::string eff_rpc = !gas_sf_rpc.empty() ? gas_sf_rpc : dom_rpc_override;
    const std::string ep = topo.RpcForService("gas", eff_rpc);
    if (break_glass && RejectNonLocalBreakGlass(ep, as_json)) {
      ctx.shutdown();
      return 1;
    }
    auto* eff_purge = *sc_gas_noun_flow ? opt_gsf_purge_noun : opt_gsf_purge;
    muon::backbone::ControlClient rpc(ctx, ep);
    muon::v1::GasSetFlowRequest req;
    req.set_flow_set_sccm(gas_sf_sccm);
    if (eff_purge->count() > 0) req.set_purge(gas_sf_purge);
    req.set_issued_by("muonctl");
    req.set_lease_token(gas_sf_lease);
    handle_cmd_res(rpc.call<muon::v1::GasSetFlowRequest, muon::v1::CommandResponse>(
        "gas", "SetFlow", req, make_opts()),
        "gas", "SetFlow");
  } else if (*sc_gas_stop || *sc_gas_noun_stop) {
    const std::string eff_rpc = !gas_stop_rpc.empty() ? gas_stop_rpc : dom_rpc_override;
    const std::string ep = topo.RpcForService("gas", eff_rpc);
    if (break_glass && RejectNonLocalBreakGlass(ep, as_json)) {
      ctx.shutdown();
      return 1;
    }
    muon::backbone::ControlClient rpc(ctx, ep);
    muon::v1::GasStopFlowRequest req;
    req.set_issued_by("muonctl");
    req.set_reason(break_glass ? eff_bg_reason : gas_stop_reason);
    req.set_lease_token(gas_stop_lease);
    handle_cmd_res(rpc.call<muon::v1::GasStopFlowRequest, muon::v1::CommandResponse>(
        "gas", "StopFlow", req, make_opts()),
        "gas", "StopFlow");
  } else if (*sc_vib_ack || *sc_vib_noun_ack) {
    const std::string eff_zone =
        (*sc_vib_noun_ack && vib_noun_zone != "vibration" && vib_zone == "vibration/internal")
            ? vib_noun_zone
            : vib_zone;
    const std::string eff_rpc = !vib_rpc.empty() ? vib_rpc : dom_rpc_override;
    const std::string ep = topo.RpcForService(eff_zone, eff_rpc);
    if (break_glass && RejectNonLocalBreakGlass(ep, as_json)) {
      ctx.shutdown();
      return 1;
    }
    muon::backbone::ControlClient rpc(ctx, ep);
    muon::v1::VibrationAckShockRequest req;
    req.set_issued_by("muonctl");
    req.set_reason(break_glass ? eff_bg_reason : vib_ack_reason);
    req.set_lease_token(vib_lease);
    handle_cmd_res(rpc.call<muon::v1::VibrationAckShockRequest, muon::v1::CommandResponse>(
        eff_zone, "AckShock", req, make_opts()),
        eff_zone, "AckShock");
  } else if (*sc_pose_tare || *sc_pose_noun_tare) {
    const std::string eff_rpc = !pose_rpc.empty() ? pose_rpc : dom_rpc_override;
    const std::string ep = topo.RpcForService("pose", eff_rpc);
    if (break_glass && RejectNonLocalBreakGlass(ep, as_json)) {
      ctx.shutdown();
      return 1;
    }
    const auto& refs = *sc_pose_noun_tare ? pose_tare_opts_noun : pose_tare_opts_flat;
    muon::backbone::ControlClient rpc(ctx, ep);
    muon::v1::PoseTareRequest req;
    req.set_issued_by("muonctl");
    req.set_lease_token(pose_lease);
    if (pose_clear) req.set_clear_tare(true);
    if (refs.roll->count() > 0) req.set_ref_roll_deg(pose_ref_roll);
    if (refs.pitch->count() > 0) req.set_ref_pitch_deg(pose_ref_pitch);
    if (refs.yaw->count() > 0) req.set_ref_yaw_deg(pose_ref_yaw);
    handle_cmd_res(rpc.call<muon::v1::PoseTareRequest, muon::v1::CommandResponse>(
        "pose", "Tare", req, make_opts()),
        "pose", "Tare");
  } else if (*sc_regime) {
    muon::backbone::ControlClient rpc(ctx, resolved_regime_rpc);
    if (reg_op == "backfill") {
      muon::v1::GetBackfillRequest req;
      req.set_start_utc_ns(reg_start_ns);
      req.set_end_utc_ns(reg_end_ns);
      req.set_limit(reg_limit);
      const auto res = rpc.call<muon::v1::GetBackfillRequest, muon::v1::GetBackfillResponse>(
          "regime", "GetBackfill", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      }
    } else {
      muon::v1::GetStatusRequest req;
      req.set_request_id("muonctl-regime");
      const auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::RegimeStatus>(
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
    std::vector<std::string> daq_raw_args = passthrough_sub_args;

    if (!daq_raw_args.empty() && (daq_raw_args[0] == "shell" || daq_raw_args[0] == "repl")) {
      populate_shell_inherited_opts(shell_opts);
      shell_opts.focus = "daq";
      CLI::App dshell{"muonctl daq shell", "muonctl daq shell"};
      dshell.add_option("--history-file", shell_opts.history_file);
      dshell.add_flag("--no-history", shell_opts.no_history);
      dshell.add_flag("--no-async-events", shell_opts.no_async_events);
      dshell.add_option("--script,-f", shell_opts.script_file);
      std::vector<const char*> ptrs;
      ptrs.reserve(daq_raw_args.size() + 1U);
      ptrs.push_back("muonctl daq shell");
      for (std::size_t idx = 1U; idx < daq_raw_args.size(); ++idx) {
        ptrs.push_back(daq_raw_args[idx].c_str());
      }
      ptrs.push_back(nullptr);
      try {
        dshell.parse(static_cast<int>(ptrs.size() - 1U), ptrs.data());
      } catch (const CLI::ParseError& e) {
        ctx.shutdown();
        return dshell.exit(e);
      }
      ctx.shutdown();
      return muon::instrument::cli::RunMuonctlShell(shell_opts, DispatchMuonctlFromShell);
    }

    bool has_inline_url = false;
    bool has_inline_json = false;
    bool has_inline_control_ep = false;
    bool has_inline_state_ep = false;
    bool has_inline_timeout = false;
    bool has_inline_break_glass = false;
    bool has_inline_reason = false;
    std::string inline_control_ep;
    bool wants_daq_help = daq_raw_args.empty();
    for (std::size_t idx = 0U; idx < daq_raw_args.size(); ++idx) {
      const auto& tok = daq_raw_args[idx];
      if (tok == "--help" || tok == "-h") {
        wants_daq_help = true;
      } else if (tok == "--url" || tok == "-u" || tok.rfind("--url=", 0U) == 0U) {
        has_inline_url = true;
      } else if (tok == "--json") {
        has_inline_json = true;
      } else if (tok == "--control-endpoint") {
        has_inline_control_ep = true;
        if ((idx + 1U) < daq_raw_args.size()) inline_control_ep = daq_raw_args[idx + 1U];
      } else if (tok.rfind("--control-endpoint=", 0U) == 0U) {
        has_inline_control_ep = true;
        inline_control_ep = tok.substr(std::string("--control-endpoint=").size());
      } else if (tok == "--state-endpoint" || tok.rfind("--state-endpoint=", 0U) == 0U) {
        has_inline_state_ep = true;
      } else if (tok == "--timeout-ms" || tok.rfind("--timeout-ms=", 0U) == 0U) {
        has_inline_timeout = true;
      } else if (tok == "--break-glass") {
        has_inline_break_glass = true;
      } else if (tok == "--reason" || tok.rfind("--reason=", 0U) == 0U) {
        has_inline_reason = true;
      }
    }

    if (wants_daq_help) {
      ctx.shutdown();
      return muon::daq::hmi::RunDaqCliArgs(daq_raw_args);
    }

    const bool eff_daq_json = as_json || has_inline_json;
    const bool explicit_remote_url = (opt_gateway_url->count() > 0) || has_inline_url;
    if (break_glass && explicit_remote_url) {
      (void)RejectNonLocalBreakGlass(!gateway_url.empty() ? gateway_url : "http://gateway",
                                     eff_daq_json);
      WriteBreakGlassJournalEntry(break_glass_journal_path, "daq", "remote_url", eff_bg_reason,
                                  false, "non_local_endpoint");
      ctx.shutdown();
      return 1;
    }
    const char* env_daq_gw = std::getenv("MUON_GATEWAY_URL");
    bool local_daq_ipc_present = has_inline_control_ep || (opt_daq_rpc->count() > 0);
    if (!local_daq_ipc_present && topo.daq_rpc.rfind("ipc://", 0U) == 0U) {
      std::error_code ec;
      local_daq_ipc_present = std::filesystem::exists(topo.daq_rpc.substr(6U), ec);
    }
    std::string first_daq_positional;
    for (const auto& tok : daq_raw_args) {
      if (!tok.empty() && tok.front() != '-') {
        first_daq_positional = tok;
        break;
      }
    }
    const bool is_local_only_hmi_verb =
        (first_daq_positional == "board-params" || first_daq_positional == "watch" ||
         first_daq_positional == "tap-raw" || first_daq_positional == "tui" ||
         first_daq_positional == "tail-state" || first_daq_positional == "lease" ||
         first_daq_positional == "replay");
    const bool use_remote_url =
        !break_glass && !has_inline_break_glass &&
        (explicit_remote_url ||
         (env_daq_gw != nullptr && *env_daq_gw != '\0' && !local_daq_ipc_present &&
          !is_local_only_hmi_verb));

    if (use_remote_url) {
      std::string rem_url =
          !gateway_url.empty() ? gateway_url : (env_daq_gw != nullptr ? env_daq_gw : "");
      std::string rem_tok = gateway_token;
      std::string daq_op = "status";
      std::string daq_lease;
      std::string daq_work_mode;
      std::string daq_th_file;
      std::string daq_data_dir;
      std::string daq_th_mode;
      std::string daq_run_id;
      std::string daq_run_type;
      std::string daq_comment;
      std::string daq_reason;
      std::string daq_recording_raw;
      bool daq_record_mcap = false;
      bool daq_no_record_mcap = false;
      std::optional<std::uint32_t> daq_th_count;
      std::optional<std::uint32_t> daq_trig_layers;
      std::optional<std::uint32_t> daq_adc_gain;
      std::uint32_t daq_dur_s = 0U;
      bool rem_json = eff_daq_json;

      CLI::App rem_app{"muonctl --url <gateway> daq", "muonctl daq"};
      rem_app.add_option("--url,-u", rem_url, "Remote muon-gatewayd base URL");
      rem_app.add_option("--token,-t", rem_tok, "Control Bearer token");
      rem_app.add_flag("--json", rem_json, "Output JSON");
      rem_app.add_option("--timeout-ms", timeout_ms, "HTTP timeout ms");
      rem_app.add_option("op", daq_op, "DAQ operation");
      rem_app.add_option("--mode,--work-mode", daq_work_mode, "baseline | cosmic");
      rem_app.add_option("--threshold-file,--threshold-csv,--thresholds-file", daq_th_file,
                         "Threshold CSV/JSON file");
      rem_app.add_option("--fired-strips,--threshold-count", daq_th_count,
                         "Trigger threshold count");
      rem_app.add_option("--trigger-layers", daq_trig_layers, "Trigger layers");
      rem_app.add_option("--data-dir,--mcap-dir,--output-dir", daq_data_dir,
                         "MCAP output directory");
      rem_app.add_option("--threshold-mode,--threshold-convention", daq_th_mode,
                         "field_relative | lab_absolute");
      rem_app.add_option("--adc-gain-code", daq_adc_gain, "ADAS1128 CR0 F[7:0] gain (1..255)");
      auto* opt_rem_rec =
          rem_app.add_option("--recording", daq_recording_raw, "true | false")
              ->multi_option_policy(CLI::MultiOptionPolicy::TakeLast);
      rem_app.add_flag("--record-mcap", daq_record_mcap, "Enable MCAP recording");
      rem_app.add_flag("--no-record-mcap", daq_no_record_mcap, "Disable MCAP recording");
      rem_app.add_option("--run-id", daq_run_id, "Explicit run ID");
      rem_app.add_option("--run-type", daq_run_type, "Run type");
      rem_app.add_option("--comment", daq_comment, "Optional run comment");
      auto* opt_rem_dur = rem_app.add_option("--duration-s", daq_dur_s, "Duration (s)");
      rem_app.add_option("--lease-token,--lease-id", daq_lease, "Lease token");
      rem_app.add_option("--reason", daq_reason, "Reason");

      std::vector<const char*> ptrs;
      ptrs.reserve(daq_raw_args.size() + 2U);
      ptrs.push_back("muonctl daq");
      for (const auto& a : daq_raw_args) ptrs.push_back(a.c_str());
      ptrs.push_back(nullptr);
      try {
        rem_app.parse(static_cast<int>(ptrs.size() - 1U), ptrs.data());
      } catch (const CLI::ParseError& e) {
        ctx.shutdown();
        return rem_app.exit(e);
      }

      std::optional<bool> daq_recording_resolved;
      {
        bool want_true = daq_record_mcap;
        bool want_false = daq_no_record_mcap;
        for (const auto& raw_v : opt_rem_rec->results()) {
          std::string low;
          low.reserve(raw_v.size());
          for (unsigned char c : raw_v) low.push_back(static_cast<char>(std::tolower(c)));
          if (low == "true" || low == "1") {
            want_true = true;
          } else if (low == "false" || low == "0") {
            want_false = true;
          } else {
            const std::string rec_err =
                "invalid --recording value '" + raw_v + "' (expected true|false|1|0)";
            if (rem_json) {
              std::cout << Json{{"ok", false},
                                {"error_code", "INVALID_PARAMETERS"},
                                {"detail", rec_err}}
                               .dump(2)
                        << "\n";
            } else {
              std::cerr << "error: " << rec_err << "\n";
            }
            ctx.shutdown();
            return 2;
          }
        }
        if (want_true && want_false) {
          const std::string rec_err =
              "conflicting MCAP recording flags: cannot combine enabling and disabling options";
          if (rem_json) {
            std::cout << Json{{"ok", false},
                              {"error_code", "INVALID_PARAMETERS"},
                              {"detail", rec_err}}
                             .dump(2)
                      << "\n";
          } else {
            std::cerr << "error: " << rec_err << "\n";
          }
          ctx.shutdown();
          return 2;
        }
        if (want_true) daq_recording_resolved = true;
        else if (want_false) daq_recording_resolved = false;
      }

      std::string method = "GetStatus";
      Json body = Json::object();
      if (daq_op == "status") {
        method = "GetStatus";
        body["request_id"] = "muonctl-remote-daq";
      } else if (daq_op == "prepare" || daq_op == "connect") {
        method = (daq_op == "prepare") ? "Prepare" : "Connect";
        body["issued_by"] = "muonctl";
        if (!daq_lease.empty()) body["lease_token"] = daq_lease;
      } else if (daq_op == "configure") {
        method = "Configure";
        body["issued_by"] = "muonctl";
        if (!daq_lease.empty()) body["lease_token"] = daq_lease;
        if (!daq_th_file.empty()) body["thresholds_file"] = daq_th_file;
        if (!daq_data_dir.empty()) body["data_dir"] = daq_data_dir;
        if (daq_th_count.has_value()) body["fired_strips"] = *daq_th_count;
        if (daq_trig_layers.has_value()) body["trigger_layers"] = *daq_trig_layers;
        if (daq_adc_gain.has_value()) body["adc_gain_code"] = *daq_adc_gain;
        if (!daq_th_mode.empty()) body["threshold_convention"] = daq_th_mode;
        if (!daq_run_type.empty()) body["run_type"] = daq_run_type;
        Json extra = Json::object();
        if (!daq_work_mode.empty()) extra["work_mode"] = daq_work_mode;
        if (daq_recording_resolved.has_value()) {
          extra["recording_enabled"] = *daq_recording_resolved ? "true" : "false";
        }
        if (!extra.empty()) body["extra_params"] = std::move(extra);
      } else if (daq_op == "set-thresholds") {
        method = "SetThresholds";
        body["issued_by"] = "muonctl";
        body["thresholds_file"] = daq_th_file;
        if (!daq_lease.empty()) body["lease_token"] = daq_lease;
      } else if (daq_op == "baseline" || daq_op == "start-baseline") {
        method = "StartBaseline";
        body["issued_by"] = "muonctl";
        if (!daq_lease.empty()) body["lease_token"] = daq_lease;
        if (!daq_data_dir.empty()) body["output_dir"] = daq_data_dir;
        if (opt_rem_dur->count() > 0 && daq_dur_s > 0U) body["duration_s"] = daq_dur_s;
      } else if (daq_op == "start" || daq_op == "start-run") {
        if (daq_adc_gain.has_value() || !daq_th_mode.empty()) {
          Json pre_body = {{"issued_by", "muonctl"}};
          if (!daq_lease.empty()) pre_body["lease_token"] = daq_lease;
          if (daq_adc_gain.has_value()) pre_body["adc_gain_code"] = *daq_adc_gain;
          if (!daq_th_mode.empty()) pre_body["threshold_convention"] = daq_th_mode;
          if (!daq_work_mode.empty()) pre_body["extra_params"] = {{"work_mode", daq_work_mode}};
          if (daq_trig_layers.has_value() && *daq_trig_layers > 0U) {
            pre_body["trigger_layers"] = *daq_trig_layers;
          }
          if (daq_th_count.has_value() && *daq_th_count > 0U) {
            pre_body["fired_strips"] = *daq_th_count;
          }
          if (!daq_th_file.empty()) pre_body["thresholds_file"] = daq_th_file;
          int pre_st = 0;
          std::string pre_resp;
          std::string pre_err;
          if (!muon::instrument::cli::InvokeGatewayRemoteRpcJson(
                  rem_url, rem_tok, "daq", "Configure", pre_body.dump(), timeout_ms, pre_st,
                  pre_resp, pre_err)) {
            std::cerr << "error: " << pre_err << "\n";
            ctx.shutdown();
            return 2;
          }
          const auto pre_parsed = Json::parse(pre_resp, nullptr, false);
          if (pre_st >= 400 ||
              (pre_parsed.is_object() && !pre_parsed.value("accepted", true))) {
            if (rem_json) {
              std::cout << (pre_parsed.is_discarded() ? pre_resp : pre_parsed.dump(2)) << "\n";
            } else {
              std::cout << pre_resp << "\n";
            }
            ctx.shutdown();
            return 1;
          }
        }
        method = "StartRun";
        if (!daq_lease.empty()) body["lease_token"] = daq_lease;
        if (!daq_run_id.empty()) body["run_id"] = daq_run_id;
        if (!daq_run_type.empty()) body["run_type"] = daq_run_type;
        if (daq_work_mode == "baseline") body["mode"] = "DAQ_MODE_BASELINE";
        else if (daq_work_mode == "cosmic") body["mode"] = "DAQ_MODE_COSMIC";
        if (daq_trig_layers.has_value()) body["trigger_layers"] = *daq_trig_layers;
        if (daq_th_count.has_value()) body["threshold_count"] = *daq_th_count;
        if (!daq_th_file.empty()) body["threshold_csv_path"] = daq_th_file;
        if (!daq_data_dir.empty()) body["mcap_output_dir"] = daq_data_dir;
        if (daq_recording_resolved.has_value()) body["record_mcap"] = *daq_recording_resolved;
        if (opt_rem_dur->count() > 0 && daq_dur_s > 0U) body["duration_s"] = daq_dur_s;
        if (!daq_comment.empty()) body["comment"] = daq_comment;
      } else if (daq_op == "stop" || daq_op == "stop-run") {
        method = "StopRun";
        body["reason"] = daq_reason.empty() ? "muonctl_stop" : daq_reason;
        if (!daq_lease.empty()) body["lease_token"] = daq_lease;
      } else {
        method = "Reset";
        if (daq_op == "disconnect") method = "Disconnect";
        else if (daq_op == "abort") method = "Abort";
        else if (daq_op == "recover") method = "Recover";
        else if (daq_op == "reset-counters") method = "ResetCounters";
        body["issued_by"] = "muonctl";
        body["reason"] = daq_reason.empty() ? ("muonctl_" + daq_op) : daq_reason;
        if (!daq_lease.empty()) body["lease_token"] = daq_lease;
      }

      int http_st = 0;
      std::string resp_body;
      std::string rem_err;
      if (!muon::instrument::cli::InvokeGatewayRemoteRpcJson(
              rem_url, rem_tok, "daq", method, body.dump(), timeout_ms, http_st, resp_body,
              rem_err)) {
        std::cerr << "error: " << rem_err << "\n";
        ctx.shutdown();
        return 2;
      }
      if (rem_json) {
        auto parsed = Json::parse(resp_body, nullptr, false);
        std::cout << (parsed.is_discarded() ? resp_body : parsed.dump(2)) << "\n";
      } else {
        std::cout << resp_body << "\n";
      }
      ctx.shutdown();
      return (http_st >= 400) ? 1 : 0;
    }

    // Direct local Muon::DaqHmi delegation (`board-params`, `status`, `watch`, `tap-raw`, `tui`,
    // `prepare`, `connect`, `configure`, `set-thresholds`, `start-run`, `stop-run`, `baseline`,
    // `recover`, `reset-counters`, `lease`, `bypass`, `safety`, `tail-state`, `replay`, ...),
    // forwarding top-level `--break-glass` (and `--reason` onto verbs that accept `--reason`).
    auto takes_value_before_verb = [](std::string_view flag) noexcept {
      return flag == "--control-endpoint" || flag == "--state-endpoint" ||
             flag == "--data-endpoint" || flag == "--service" || flag == "--instance-id" ||
             flag == "--timeout-ms" || flag == "--lease-token" || flag == "--lease-id" ||
             flag == "--caller" || flag == "--actor" || flag == "--config";
    };
    std::size_t verb_idx = daq_raw_args.size();
    for (std::size_t i = 0U; i < daq_raw_args.size(); ++i) {
      const std::string& tok = daq_raw_args[i];
      if (!tok.empty() && tok[0] == '-') {
        if (takes_value_before_verb(tok) && (i + 1U) < daq_raw_args.size()) {
          ++i;
        }
        continue;
      }
      verb_idx = i;
      break;
    }

    for (auto& tok : daq_raw_args) {
      if (tok == "--thresholds-file") {
        tok = "--threshold-file";
      } else if (tok.rfind("--thresholds-file=", 0U) == 0U) {
        tok.replace(0U, std::string("--thresholds-file=").size(), "--threshold-file=");
      }
    }

    std::string norm_verb;
    if (verb_idx < daq_raw_args.size()) {
      const std::string orig_verb = daq_raw_args[verb_idx];
      if (orig_verb == "start") {
        daq_raw_args[verb_idx] = "start-run";
        for (std::size_t j = verb_idx + 1U; j < daq_raw_args.size(); ++j) {
          if (daq_raw_args[j] == "--work-mode") {
            daq_raw_args[j] = "--mode";
          }
        }
      } else if (orig_verb == "start-baseline") {
        daq_raw_args[verb_idx] = "baseline";
      } else if (orig_verb == "stop") {
        daq_raw_args[verb_idx] = "stop-run";
      } else if (orig_verb == "abort" || orig_verb == "reset") {
        daq_raw_args[verb_idx] = "recover";
        daq_raw_args.insert(
            daq_raw_args.begin() + static_cast<std::ptrdiff_t>(verb_idx + 1U),
            {"--action", orig_verb});
      }
      norm_verb = daq_raw_args[verb_idx];
    }

    std::string second_daq_positional;
    if (verb_idx < daq_raw_args.size()) {
      auto takes_value_after_verb = [&](std::string_view flag) noexcept {
        if (takes_value_before_verb(flag)) return true;
        return flag == "--owner" || flag == "--holder" || flag == "--token" || flag == "--ttl" ||
               flag == "--reason" || flag == "--action";
      };
      for (std::size_t j = verb_idx + 1U; j < daq_raw_args.size(); ++j) {
        const std::string& tok = daq_raw_args[j];
        if (!tok.empty() && tok[0] == '-') {
          if (takes_value_after_verb(tok) && (j + 1U) < daq_raw_args.size()) {
            ++j;
          }
          continue;
        }
        second_daq_positional = tok;
        break;
      }
    }

    const bool is_daq_readonly_verb =
        (norm_verb == "status" || norm_verb == "board-params" || norm_verb == "tail-state" ||
         norm_verb == "tap-raw" || norm_verb == "tui" ||
         (norm_verb == "lease" &&
          (second_daq_positional.empty() || second_daq_positional == "status" ||
           second_daq_positional == "get")) ||
         (norm_verb == "replay" && second_daq_positional == "status"));
    const std::string eff_daq_bg_reason =
        (break_glass || has_inline_break_glass)
            ? (!eff_bg_reason.empty() ? eff_bg_reason
                                      : ResolveBreakGlassReason(argc, argv, break_glass_reason))
            : std::string{};
    const std::string eff_daq_ep = has_inline_control_ep ? inline_control_ep : daq_rpc;
    if ((break_glass || has_inline_break_glass) && !is_daq_readonly_verb &&
        RejectNonLocalBreakGlass(eff_daq_ep, eff_daq_json)) {
      WriteBreakGlassJournalEntry(break_glass_journal_path, "daq",
                                  norm_verb.empty() ? "daq" : norm_verb, eff_daq_bg_reason, false,
                                  "non_local_endpoint");
      ctx.shutdown();
      return 1;
    }

    if (break_glass && !eff_daq_bg_reason.empty() && !has_inline_reason &&
        (norm_verb == "disconnect" || norm_verb == "stop-run" || norm_verb == "recover" ||
         (norm_verb == "lease" && !is_daq_readonly_verb) || norm_verb == "bypass" ||
         norm_verb == "safety")) {
      daq_raw_args.push_back("--reason");
      daq_raw_args.push_back(eff_daq_bg_reason);
    }

    if (norm_verb == "start-run" || norm_verb == "baseline") {
      std::string conflict;
      if (!muon::instrument::cli::CheckReplayInactiveForLiveDaq(ctx, topo, timeout_ms, conflict)) {
        if (eff_daq_json) {
          std::cout << Json{{"ok", false},
                            {"status", 409},
                            {"error_code", "REPLAY_ACTIVE"},
                            {"detail", conflict}}
                           .dump(2)
                    << "\n";
        } else {
          std::cerr << "REJECTED (REPLAY_ACTIVE): " << conflict << "\n";
        }
        ctx.shutdown();
        return 1;
      }
    }

    std::vector<std::string> hmi_args;
    if (!has_inline_control_ep &&
        (ep_ov.has_daq_rpc || ep_ov.has_rpc_override || topo.topology_loaded)) {
      hmi_args.push_back("--control-endpoint");
      hmi_args.push_back(daq_rpc);
    }
    if (!has_inline_state_ep &&
        (ep_ov.has_state_sub_override || topo.topology_loaded) &&
        !topo.daq_state.empty()) {
      hmi_args.push_back("--state-endpoint");
      hmi_args.push_back(topo.daq_state);
    }
    if (as_json && !has_inline_json) {
      hmi_args.push_back("--json");
    }
    if (opt_timeout_ms->count() > 0 && !has_inline_timeout) {
      hmi_args.push_back("--timeout-ms");
      hmi_args.push_back(std::to_string(timeout_ms));
    }
    if (break_glass && !has_inline_break_glass) {
      hmi_args.push_back("--break-glass");
    }
    hmi_args.insert(hmi_args.end(), daq_raw_args.begin(), daq_raw_args.end());

    const int daq_rc = muon::daq::hmi::RunDaqCliArgs(hmi_args);
    if ((break_glass || has_inline_break_glass) && !is_daq_readonly_verb) {
      const std::string j_reason =
          !eff_daq_bg_reason.empty() ? eff_daq_bg_reason : std::string("daq_break_glass");
      WriteBreakGlassJournalEntry(break_glass_journal_path, "daq",
                                  norm_verb.empty() ? "daq" : norm_verb, j_reason, daq_rc == 0,
                                  daq_rc == 0 ? "accepted" : "rejected");
      if (daq_rc == 0) {
        NotifyStationBreakGlassIfReachable(ctx, station_rpc, timeout_ms, j_reason);
      }
    }
    ctx.shutdown();
    return daq_rc;
  } else if (*sc_pipe || *sc_pipe_rec) {
    muon::backbone::ControlClient rpc(ctx, pipe_rpc);
    const std::string eff_op = *sc_pipe_rec ? std::string{"record"} : pipe_op;
    if (eff_op == "tap") {
      muon::v1::ConfigureTapRequest req;
      req.set_stage_id(pipe_stage);
      req.set_enable(pipe_tap_en);
      req.set_max_rate_hz(pipe_max_hz);
      req.set_policy(muon::v1::TAP_POLICY_LATEST_HZ);
      if (opt_pmbps->count() > 0) req.set_max_mbps(pipe_max_mbps);
      if (opt_prows->count() > 0) req.set_max_rows_per_column(pipe_max_rows);
      handle_cmd_res(rpc.call<muon::v1::ConfigureTapRequest, muon::v1::CommandResponse>(
          "pipeline", "ConfigureTap", req, make_opts()));
    } else if (eff_op == "record") {
      muon::v1::RecordStageRequest req;
      req.set_recording_id(*sc_pipe_rec ? pr_id : pipe_rec_id);
      req.set_stage_id(*sc_pipe_rec ? pr_stage : pipe_stage);
      req.set_enable(*sc_pipe_rec ? pr_enable : pipe_tap_en);
      req.set_output_path(*sc_pipe_rec ? pr_out : pipe_out_path);
      req.set_format(*sc_pipe_rec ? pr_fmt : pipe_fmt);
      for (const auto& col : (*sc_pipe_rec ? pr_cols : pipe_cols)) {
        req.add_columns(col);
      }
      if (*sc_pipe_rec ? (opt_pr_mf->count() > 0) : (opt_pmf->count() > 0)) {
        req.set_max_frames(*sc_pipe_rec ? pr_max_frames : pipe_max_frames);
      }
      const auto res = rpc.call<muon::v1::RecordStageRequest, muon::v1::RecordStageStatus>(
          "pipeline", "RecordStage", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      }
    } else if (eff_op == "recordings") {
      muon::v1::GetStatusRequest req;
      req.set_request_id("muonctl-recordings");
      const auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::GetRecordingsResponse>(
          "pipeline", "GetRecordings", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      }
    } else if (eff_op == "stop") {
      muon::v1::PipelineStopRequest req;
      req.set_reason("muonctl_stop");
      handle_cmd_res(rpc.call<muon::v1::PipelineStopRequest, muon::v1::CommandResponse>(
          "pipeline", "Stop", req, make_opts()));
    } else {
      muon::v1::GetStatusRequest req;
      req.set_request_id("muonctl-pipe");
      const auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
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
                  << " active_recordings=" << res.reply.active_recordings()
                  << "\n";
      }
    }
  } else if (*sc_sreplay) {
    muon::backbone::ControlClient rpc(ctx, topo.RpcForService("scenario_replay"));
    if (sr_op == "status") {
      muon::v1::GetStatusRequest req;
      req.set_request_id("muonctl-sreplay");
      const auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::ScenarioReplayStatus>(
          "scenario_replay", "GetStatus", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      }
    } else {
      muon::v1::ScenarioReplayControlRequest req;
      req.set_action(sr_op);
      if (opt_sr_spd->count() > 0) req.set_speedup(sr_speedup);
      if (opt_sr_ms->count() > 0) req.set_max_speed(sr_max_speed);
      if (opt_sr_loop->count() > 0) req.set_loop(sr_loop);
      if (opt_sr_utc->count() > 0) req.set_seek_utc_ns(sr_seek_utc);
      if (opt_sr_rat->count() > 0) req.set_seek_progress_ratio(sr_seek_ratio);
      const auto res =
          rpc.call<muon::v1::ScenarioReplayControlRequest, muon::v1::ScenarioReplayStatus>(
              "scenario_replay", "Control", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      }
    }
  } else if (*sc_watch) {
    ScopedWatchSignalGuard watch_sig_guard;
    if (watch_eps.empty()) {
      watch_eps = topo.StateEndpointsForWatch();
    } else {
      for (auto& ep : watch_eps) ep = muon::instrument::cli::ExpandRuntimeDirUri(std::move(ep));
    }
    if (watch_prefixes.empty()) {
      watch_prefixes = {"state/", "event/"};
    }

    std::atomic<int> seen{0};
    std::vector<std::unique_ptr<muon::backbone::StateSubscriber>> subs;
    for (const auto& ep : watch_eps) {
      auto sub = std::make_unique<muon::backbone::StateSubscriber>(ctx, ep);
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
  } else if (*sc_qc) {
    muon::v1::PipelineMetricsSnapshot snap;
    std::string source;
    std::string qerr;
    if (!muon::instrument::cli::QueryPipelineMetricsOrLvc(ctx, topo, timeout_ms, snap, source, qerr)) {
      if (as_json) {
        std::cout << Json{{"ok", false}, {"error_code", "QC_UNAVAILABLE"}, {"detail", qerr}}
                         .dump(2)
                  << "\n";
      } else {
        std::cerr << "muonctl qc error: " << qerr << "\n";
      }
      exit_code = 1;
    } else {
      const muon::v1::QcReportSnapshot qc =
          snap.has_live_qc() ? snap.live_qc()
                             : muon::instrument::cli::SynthesizeDefaultNineCheckQcReport(snap.run_id());
      if (as_json) {
        std::cout << muon::instrument::cli::QcReportToJson(qc, snap.pipeline_name(), source).dump(2) << "\n";
      } else {
        std::cout << muon::instrument::cli::FormatQcReportHuman(qc, snap.pipeline_name(), source);
      }
    }
  } else if (*sc_tap) {
    ScopedWatchSignalGuard tap_sig_guard;
    if (tap_stage_id == "tap/daq/raw_diag" || tap_stage_id == "daq/raw_diag") {
      std::vector<std::string> daq_tap_args = {
          "--state-endpoint", topo.daq_state,
          "tail-state",
          "--topic", "tap/daq/raw_diag",
          "--count", std::to_string(tap_count),
          "--wait-ms", std::to_string(tap_duration_ms > 0 ? tap_duration_ms : 0),
      };
      if (as_json) {
        daq_tap_args.push_back("--json");
      }
      ctx.shutdown();
      return muon::daq::hmi::RunDaqCliArgs(daq_tap_args);
    }
    if (tap_stage_id.rfind("tap/pipeline/", 0U) == 0U) {
      tap_stage_id.erase(0U, std::string("tap/pipeline/").size());
    }

    muon::backbone::ControlClient rpc(ctx, pipe_rpc);
    muon::v1::ConfigureTapRequest en_req;
    en_req.set_stage_id(tap_stage_id);
    en_req.set_enable(true);
    en_req.set_policy(muon::v1::TAP_POLICY_LATEST_HZ);
    en_req.set_max_rate_hz(tap_hz);
    const auto en_res = rpc.call<muon::v1::ConfigureTapRequest, muon::v1::CommandResponse>(
        "pipeline", "ConfigureTap", en_req, make_opts());
    if (!en_res.status.ok || !en_res.reply.accepted()) {
      if (!en_res.status.ok) {
        PrintRpcFailure(en_res.status, as_json);
      } else {
        PrintCommandResponse(en_res.reply, as_json);
      }
      rpc.stop();
      exit_code = 1;
    } else {
      // RAII scope guard guaranteeing ConfigureTap(enable: false) is sent on every exit path!
      struct TapDisableGuard {
        muon::backbone::ControlClient& client;
        std::string stage;
        muon::backbone::ControlCallOptions opts;
        ~TapDisableGuard() {
          muon::v1::ConfigureTapRequest dis_req;
          dis_req.set_stage_id(stage);
          dis_req.set_enable(false);
          (void)client.call<muon::v1::ConfigureTapRequest, muon::v1::CommandResponse>(
              "pipeline", "ConfigureTap", dis_req, opts);
          client.stop();
        }
      } tap_guard{rpc, tap_stage_id, make_opts()};

      const std::string tap_topic = "tap/pipeline/" + tap_stage_id;
      std::atomic<int> received{0};
      std::vector<std::unique_ptr<muon::backbone::StateSubscriber>> subs;
      for (const auto& ep : topo.StateEndpointsForTap()) {
        auto sub = std::make_unique<muon::backbone::StateSubscriber>(ctx, ep);
        sub->subscribe(tap_topic);
        sub->set_handler([&](std::string_view /*topic*/, std::string_view payload) {
          muon::v1::PipelineTapSample sample;
          if (!sample.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
            return;
          }
          const int prev = received.fetch_add(1, std::memory_order_acq_rel);
          if (tap_count > 0 && prev >= tap_count) {
            g_stop_watch.store(true, std::memory_order_release);
            return;
          }
          if (as_json) {
            std::cout << muon::instrument::cli::TapSampleToJson(sample).dump() << std::endl;
          } else {
            std::cout << muon::instrument::cli::FormatTapSampleHuman(sample) << std::endl;
          }
          if (tap_count > 0 && (prev + 1) >= tap_count) {
            g_stop_watch.store(true, std::memory_order_release);
          }
        });
        sub->start();
        subs.push_back(std::move(sub));
      }

      const auto start_tp = std::chrono::steady_clock::now();
      while (!g_stop_watch.load(std::memory_order_acquire)) {
        if (tap_duration_ms > 0) {
          const auto el = std::chrono::duration_cast<std::chrono::milliseconds>(
                              std::chrono::steady_clock::now() - start_tp)
                              .count();
          if (el >= tap_duration_ms) break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(15));
      }
      for (auto& s : subs) {
        s->stop();
      }
    }
  } else if (*sc_replay) {
    std::cerr << "[DEPRECATED] 'muonctl replay' targets HIL/legacy ReplayService; use "
                 "WorkbenchReplayService (muon-workbench-replayd) for analyst replay or muon-hil-simd "
                 "for target board HIL verification.\n";
    const std::string target_rep_ep = topo.RpcForService("replay", rep_sub_rpc);
    if (rep_op == "start" || rep_op == "resume") {
      std::string conflict;
      if (!muon::instrument::cli::CheckLiveDaqInactiveForReplay(ctx, topo, timeout_ms, conflict)) {
        if (as_json) {
          std::cout << Json{{"ok", false},
                            {"status", 409},
                            {"error_code", "LIVE_DAQ_ACTIVE"},
                            {"detail", conflict}}
                           .dump(2)
                    << "\n";
        } else {
          std::cerr << "REJECTED (LIVE_DAQ_ACTIVE): " << conflict << "\n";
        }
        ctx.shutdown();
        return 1;
      }
    }

    muon::backbone::ControlClient rpc(ctx, target_rep_ep);
    if (rep_op == "status") {
      muon::v1::GetStatusRequest req;
      req.set_request_id("muonctl-replay-status");
      const auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::ReplayStatus>(
          "replay", "GetReplayStatus", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else if (as_json) {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      } else {
        std::cout << "Replay: state=" << static_cast<int>(res.reply.state())
                  << " paused=" << (res.reply.paused() ? "true" : "false")
                  << " frames=" << res.reply.frames_published()
                  << " speedup=" << res.reply.speedup()
                  << " progress=" << (res.reply.progress_ratio() * 100.0) << "%"
                  << " source=" << (res.reply.source_path().empty() ? "-" : res.reply.source_path())
                  << "\n";
      }
    } else if (rep_op == "start") {
      muon::v1::ReplayStartRequest req;
      if (opt_rep_src->count() > 0) req.set_source_path(rep_source);
      if (opt_rep_pac->count() > 0) req.set_pacing_mode(rep_pacing);
      if (opt_rep_spd->count() > 0) req.set_speedup(rep_speedup);
      if (opt_rep_clk->count() > 0) req.set_clock_policy(rep_clock);
      if (opt_rep_loop->count() > 0) req.set_loop(rep_loop);
      req.set_lease_token(rep_lease);
      handle_cmd_res(rpc.call<muon::v1::ReplayStartRequest, muon::v1::CommandResponse>(
          "replay", "Start", req, make_opts()));
    } else if (rep_op == "pause" || rep_op == "resume" || rep_op == "stop") {
      std::string method = "Stop";
      if (rep_op == "pause") method = "Pause";
      else if (rep_op == "resume") method = "Resume";
      muon::v1::ReplaySimpleRequest req;
      req.set_reason("muonctl_replay_" + rep_op);
      handle_cmd_res(rpc.call<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
          "replay", method, req, make_opts()));
    } else {
      std::cerr << "Invalid replay verb '" << rep_op
                << "' (expected status|start|pause|resume|stop)\n";
      exit_code = 2;
    }
    rpc.stop();
  } else if (*sc_rpc) {
    if (rpc_service.empty() || rpc_method.empty()) {
      std::cerr << "Usage: muonctl rpc <service> <method> ['{json_body}']  (or muonctl rpc --list)\n";
      ctx.shutdown();
      return 2;
    }
    muon::instrument::cli::DynamicRpcCatalog catalog;
    std::string derr;
    if (!catalog.LoadDefaultOrPath(rpc_desc_path, derr)) {
      if (as_json) {
        std::cout << Json{{"ok", false}, {"error_code", "DESCRIPTORS_ERROR"}, {"detail", derr}}
                         .dump(2)
                  << "\n";
      } else {
        std::cerr << "Descriptor load error: " << derr << "\n";
      }
      ctx.shutdown();
      return 1;
    }
    std::string reply_json;
    muon::backbone::ControlStatus st;
    if (!catalog.InvokeRpc(ctx, topo, rpc_service, rpc_method, rpc_body, rpc_sub_ep, timeout_ms,
                           reply_json, st)) {
      PrintRpcFailure(st, as_json);
      exit_code = 1;
    } else {
      std::cout << reply_json;
      if (reply_json.empty() || reply_json.back() != '\n') {
        std::cout << "\n";
      }
    }
  } else if (*sc_hw) {
    hw_mb_opts.topology_path = topo.topology_path;
    hw_mb_opts.timeout_ms = std::clamp(timeout_ms, 80, 2000);
    hw_ipc_opts.timeout_ms = std::clamp(timeout_ms, 80, 1000);

    if (*sc_hw_usb) {
      const auto rep = muon::instrument::cli::InspectHwUsb(hw_usb_opts);
      if (as_json) {
        std::cout << rep.dump(2) << "\n";
      } else {
        std::cout << muon::instrument::cli::FormatHwUsbHuman(rep);
      }
    } else if (*sc_hw_modbus) {
      hw_mb_opts.explicit_register_bank = (opt_hw_mb_bank->count() > 0U);
      hw_mb_opts.explicit_reg_addr = (opt_hw_mb_addr->count() > 0U);
      const auto rep = muon::instrument::cli::InspectHwModbus(hw_mb_opts);
      if (as_json) {
        std::cout << rep.dump(2) << "\n";
      } else {
        std::cout << muon::instrument::cli::FormatHwModbusHuman(rep);
      }
      if (!rep.value("ok", false)) exit_code = 1;
    } else if (*sc_hw_ipc) {
      const auto rep = muon::instrument::cli::InspectHwIpc(ctx, topo, hw_ipc_opts);
      if (as_json) {
        std::cout << rep.dump(2) << "\n";
      } else {
        std::cout << muon::instrument::cli::FormatHwIpcHuman(rep);
      }
    } else if (*sc_hw_sqlite) {
      bool sql_ok = true;
      const auto rep = muon::instrument::cli::InspectHwSqlite(hw_sql_opts, &sql_ok);
      if (as_json) {
        std::cout << rep.dump(2) << "\n";
      } else {
        std::cout << muon::instrument::cli::FormatHwSqliteHuman(rep);
      }
      if (!sql_ok) exit_code = 1;
    } else if (*sc_hw_clock) {
      const auto rep = muon::instrument::cli::InspectHwClock();
      if (as_json) {
        std::cout << rep.dump(2) << "\n";
      } else {
        std::cout << muon::instrument::cli::FormatHwClockHuman(rep);
      }
    } else if (*sc_hw_status) {
      const auto r_usb = muon::instrument::cli::InspectHwUsb(hw_usb_opts);
      const auto r_mb = muon::instrument::cli::InspectHwModbus(hw_mb_opts);
      const auto r_ipc = muon::instrument::cli::InspectHwIpc(ctx, topo, hw_ipc_opts);
      bool sql_ok = true;
      const auto r_sql = muon::instrument::cli::InspectHwSqlite(hw_sql_opts, &sql_ok);
      const auto r_clk = muon::instrument::cli::InspectHwClock();
      if (as_json) {
        std::cout << Json{
            {"usb", r_usb},
            {"modbus", r_mb},
            {"ipc", r_ipc},
            {"sqlite", r_sql},
            {"clock", r_clk},
        }.dump(2) << "\n";
      } else {
        std::cout << muon::instrument::cli::FormatHwUsbHuman(r_usb) << "\n"
                  << muon::instrument::cli::FormatHwModbusHuman(r_mb) << "\n"
                  << muon::instrument::cli::FormatHwIpcHuman(r_ipc) << "\n"
                  << muon::instrument::cli::FormatHwSqliteHuman(r_sql) << "\n"
                  << muon::instrument::cli::FormatHwClockHuman(r_clk);
      }
      if (!sql_ok) exit_code = 1;
    }
  } else if (*sc_cfg) {
    const std::string target_cfg_ep = topo.RpcForService("config", cfg_rpc_override);
    muon::backbone::ControlClient rpc(ctx, target_cfg_ep);

    auto read_staged_file = [&](const std::string& path, std::string& out) -> bool {
      std::ifstream ifs(path, std::ios::in | std::ios::binary);
      if (!ifs) {
        if (as_json) {
          std::cout << Json{{"ok", false},
                            {"error_code", "FILE_READ_ERROR"},
                            {"detail", "Cannot open file: " + path}}
                           .dump(2)
                    << "\n";
        } else {
          std::cerr << "Cannot open file: " << path << "\n";
        }
        return false;
      }
      std::ostringstream oss;
      oss << ifs.rdbuf();
      out = oss.str();
      return true;
    };

    auto populate_staged_req = [&](muon::v1::ValidateStationConfigRequest& vreq,
                                   bool is_apply) -> bool {
      std::string content;
      if (!cfg_topo_file.empty()) {
        if (!read_staged_file(cfg_topo_file, content)) return false;
        vreq.set_station_topology_toml(content);
      }
      if (!cfg_dev_file.empty()) {
        if (!read_staged_file(cfg_dev_file, content)) return false;
        vreq.set_device_map_toml(content);
      }
      if (!cfg_gw_file.empty()) {
        if (!read_staged_file(cfg_gw_file, content)) return false;
        vreq.set_gateway_toml(content);
      }
      if ((is_apply ? opt_ca_pp->count() : opt_cv_pp->count()) > 0) {
        vreq.set_active_pipeline_profile(cfg_pipe_prof);
      }
      if ((is_apply ? opt_ca_mva->count() : opt_cv_mva->count()) > 0) {
        vreq.set_active_mva_working_point(cfg_mva_wp);
      }
      if ((is_apply ? opt_ca_qc->count() : opt_cv_qc->count()) > 0) {
        vreq.set_active_qc_profile(cfg_qc_prof);
      }
      return true;
    };

    if (*sc_cfg_get) {
      muon::v1::GetStationConfigRequest req;
      req.set_include_raw_toml(cfg_include_raw);
      req.set_include_history(cfg_include_hist);
      const auto res =
          rpc.call<muon::v1::GetStationConfigRequest, muon::v1::StationConfigSnapshot>(
              "config", "GetStationConfig", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else if (as_json) {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      } else {
        const auto& s = res.reply;
        std::cout << "Station Config: station_id=" << s.station_id()
                  << " revision=" << s.revision_id()
                  << " pipeline=" << s.active_pipeline_profile()
                  << " mva_wp=" << s.active_mva_working_point()
                  << " qc=" << s.active_qc_profile()
                  << " locked=" << (s.safety_lock().locked() ? "YES" : "no")
                  << " approved_profiles=" << s.approved_profiles_size()
                  << " revisions=" << s.history_size() << "\n";
      }
    } else if (*sc_cfg_val) {
      muon::v1::ValidateStationConfigRequest req;
      if (!populate_staged_req(req, false)) {
        exit_code = 1;
      } else {
        const auto res = rpc.call<muon::v1::ValidateStationConfigRequest,
                                  muon::v1::ValidateStationConfigResponse>(
            "config", "ValidateStationConfig", req, make_opts());
        if (!res.status.ok) {
          PrintRpcFailure(res.status, as_json);
          exit_code = 1;
        } else {
          if (as_json) {
            std::cout << ProtoToJson(res.reply).dump(2) << "\n";
          } else {
            std::cout << (res.reply.valid() ? "VALID" : "INVALID")
                      << " (diagnostics=" << res.reply.diagnostics_size() << ")\n";
            for (const auto& d : res.reply.diagnostics()) {
              std::cout << "  [" << d.severity() << "] " << d.scope() << " (" << d.field_path()
                        << "): " << d.message() << "\n";
            }
          }
          if (!res.reply.valid()) exit_code = 1;
        }
      }
    } else if (*sc_cfg_apply) {
      muon::v1::ApplyStationConfigRequest req;
      if (!populate_staged_req(*req.mutable_staged(), true)) {
        exit_code = 1;
      } else {
        req.set_author(cfg_author);
        req.set_comment(cfg_comment);
        req.set_force_safe_only(cfg_force_safe_only);
        const auto res =
            rpc.call<muon::v1::ApplyStationConfigRequest, muon::v1::ApplyStationConfigResponse>(
                "config", "ApplyStationConfig", req, make_opts());
        if (!res.status.ok) {
          PrintRpcFailure(res.status, as_json);
          exit_code = 1;
        } else {
          if (as_json) {
            std::cout << ProtoToJson(res.reply).dump(2) << "\n";
          } else {
            std::cout << (res.reply.ok() ? "APPLIED" : "REJECTED")
                      << " rev=" << (res.reply.new_revision_id().empty() ? "-" : res.reply.new_revision_id())
                      << " message=\"" << res.reply.message() << "\"\n";
          }
          if (!res.reply.ok()) exit_code = 1;
        }
      }
    } else if (*sc_cfg_rb) {
      muon::v1::RollbackStationConfigRequest req;
      req.set_target_revision_id(cfg_rb_rev);
      req.set_author(cfg_author);
      req.set_reason(cfg_rb_reason);
      const auto res =
          rpc.call<muon::v1::RollbackStationConfigRequest, muon::v1::ApplyStationConfigResponse>(
              "config", "RollbackStationConfig", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        if (as_json) {
          std::cout << ProtoToJson(res.reply).dump(2) << "\n";
        } else {
          std::cout << (res.reply.ok() ? "ROLLED_BACK" : "REJECTED")
                    << " rev=" << (res.reply.new_revision_id().empty() ? "-" : res.reply.new_revision_id())
                    << " message=\"" << res.reply.message() << "\"\n";
        }
        if (!res.reply.ok()) exit_code = 1;
      }
    }
    rpc.stop();
  } else if (*sc_cond) {
    const std::string target_ep = !cond_rpc_ov.empty() ? cond_rpc_ov : station_rpc;
    const std::string cfg_ep = !cond_rpc_ov.empty()
                                   ? cond_rpc_ov
                                   : topo.RpcForService("config", station_rpc);
    if (*sc_cond_status) {
      muon::backbone::ControlClient rpc(ctx, target_ep);
      muon::v1::GetStatusRequest req;
      req.set_request_id("muonctl-cond-status");
      const auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
          "instrument", "GetStatus", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        const auto& cs = res.reply.conditions_status();
        if (as_json) {
          std::cout << ProtoToJson(cs).dump(2) << "\n";
        } else {
          std::cout << "Conditions: active_set=" << cs.active_condition_set()
                    << " probation=" << cs.probation_state()
                    << " remaining_s=" << cs.probation_remaining_s()
                    << " pending_u2=" << (cs.pending_u2_upgrade() ? "YES" : "no")
                    << " bootstrap_required=" << (cs.bootstrap_required() ? "YES" : "no")
                    << " heads=" << cs.type_heads_size() << "\n";
          for (const auto& h : cs.type_heads()) {
            std::cout << "  " << h.condition_type() << ": epoch=" << h.epoch_id()
                      << " sha=" << h.payload_sha256_short()
                      << (h.stale() ? " [STALE]" : "") << "\n";
          }
        }
      }
      rpc.stop();
    } else if (*sc_cond_hist) {
      muon::backbone::ControlClient rpc(ctx, cfg_ep);
      muon::v1::QueryConditionsSwimlanesRequest req;
      req.set_condition_set(cond_hist_set);
      req.set_max_buckets(cond_hist_buckets);
      req.set_from_utc_ns(cond_hist_from_ns);
      req.set_to_utc_ns(cond_hist_to_ns);
      for (const auto& t : cond_hist_types) req.add_condition_types(t);
      const auto res = rpc.call<muon::v1::QueryConditionsSwimlanesRequest,
                                muon::v1::QueryConditionsSwimlanesResponse>(
          "config", "QueryConditionsSwimlanes", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else if (as_json) {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      } else {
        std::cout << "Swimlanes (set=" << res.reply.condition_set()
                  << ", series=" << res.reply.series_size() << "):\n";
        for (const auto& s : res.reply.series()) {
          std::cout << "  " << s.condition_type() << ": " << s.spans_size() << " spans\n";
        }
      }
      rpc.stop();
    } else if (*sc_cond_diff) {
      muon::backbone::ControlClient rpc(ctx, cfg_ep);
      muon::v1::DiffConditionPayloadsRequest req;
      req.set_condition_type(cond_diff_type);
      req.set_lhs_sha256(cond_diff_lhs_sha);
      req.set_rhs_sha256(cond_diff_rhs_sha);
      req.set_lhs_set(cond_diff_lhs_set);
      req.set_rhs_set(cond_diff_rhs_set);
      req.set_limit(cond_diff_limit);
      req.set_offset(cond_diff_offset);
      const auto res = rpc.call<muon::v1::DiffConditionPayloadsRequest,
                                muon::v1::DiffConditionPayloadsResponse>(
          "config", "DiffConditionPayloads", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else if (as_json) {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      } else {
        std::cout << "Diff total_changed_rows=" << res.reply.total_changed_rows()
                  << " rows=" << res.reply.rows_size() << "\n";
        for (const auto& r : res.reply.rows()) {
          std::cout << "  " << r.key() << "." << r.field() << ": " << r.lhs_value() << " -> "
                    << r.rhs_value() << "\n";
        }
      }
      rpc.stop();
    } else if (*sc_cond_apply) {
      muon::backbone::ControlClient rpc(ctx, target_ep);
      muon::v1::ApplyConditionsBundleRequest req;
      req.set_expected_sha256(cond_apply_sha);
      req.set_issued_by(cond_apply_by);
      if (cond_apply_mode == "hot_immediate" || cond_apply_mode == "hot_u1") {
        req.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
      } else if (cond_apply_mode == "idle_only") {
        req.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_IDLE_ONLY);
      } else if (cond_apply_mode == "controlled_quiesce_now") {
        req.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_CONTROLLED_QUIESCE_NOW);
      } else {
        req.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_UNSPECIFIED);
      }
      {
        (void)cond_apply_inline;  // Always stream bytes over RPC rather than sending unconfined host paths.
        std::ifstream ifs(cond_apply_path, std::ios::binary | std::ios::ate);
        if (!ifs) {
          PrintRpcFailure(muon::backbone::ControlStatus::Error(400, "FILE_ERROR", "Cannot open bundle"), as_json);
          exit_code = 1;
        } else {
          const auto sz = ifs.tellg();
          if (sz <= 0 || sz > static_cast<std::streamoff>(16ULL * 1024ULL * 1024ULL)) {
            PrintRpcFailure(muon::backbone::ControlStatus::Error(400, "FILE_ERROR",
                                                       "Bundle file empty or exceeds 16 MiB limit"),
                            as_json);
            exit_code = 1;
          } else {
            ifs.seekg(0, std::ios::beg);
            std::string raw(static_cast<std::size_t>(sz), '\0');
            if (!ifs.read(raw.data(), sz)) {
              PrintRpcFailure(muon::backbone::ControlStatus::Error(400, "FILE_ERROR", "Failed reading bundle"),
                              as_json);
              exit_code = 1;
            } else {
              req.set_inline_zstd_bytes(raw);
            }
          }
        }
      }
      if (exit_code == 0) {
        if (!cond_apply_token.empty()) {
          req.set_lease_token(cond_apply_token);
        }
        auto copts = make_opts();
        if (!cond_apply_token.empty()) {
          copts.lease_token = cond_apply_token;
        }
        const auto res = rpc.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
            "instrument", "ApplyConditionsBundle", req, copts);
        handle_cmd_res(res, "instrument", "apply_conditions_bundle");
      }
      rpc.stop();
    } else if (*sc_cond_rb) {
      muon::backbone::ControlClient rpc(ctx, target_ep);
      muon::v1::RollbackConditionsEpochRequest req;
      req.set_reason(cond_rb_reason);
      req.set_issued_by(cond_rb_by);
      if (!cond_rb_token.empty()) {
        req.set_lease_token(cond_rb_token);
      }
      auto copts = make_opts();
      if (!cond_rb_token.empty()) {
        copts.lease_token = cond_rb_token;
      }
      const auto res = rpc.call<muon::v1::RollbackConditionsEpochRequest, muon::v1::CommandResponse>(
          "instrument", "RollbackConditionsEpoch", req, copts);
      handle_cmd_res(res, "instrument", "rollback_conditions_epoch");
      rpc.stop();
    } else if (*sc_cond_exp) {
      muon::backbone::ControlClient rpc(ctx, cfg_ep);
      muon::v1::ExportConditionsBundleRequest req;
      req.set_condition_set(cond_exp_set);
      req.set_inline_bytes(cond_exp_inline || !cond_exp_out.empty());
      const auto res = rpc.call<muon::v1::ExportConditionsBundleRequest,
                                muon::v1::ExportConditionsBundleResponse>(
          "config", "ExportConditionsBundle", req, make_opts());
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else {
        if (!cond_exp_out.empty() && !res.reply.inline_zstd_bytes().empty()) {
          std::ofstream ofs(cond_exp_out, std::ios::binary | std::ios::trunc);
          ofs.write(res.reply.inline_zstd_bytes().data(),
                    static_cast<std::streamsize>(res.reply.inline_zstd_bytes().size()));
        }
        if (as_json) {
          std::cout << Json{
              {"ok", res.reply.ok()},
              {"message", res.reply.message()},
              {"staged_bundle_path", res.reply.staged_bundle_path()},
              {"bundle_sha256", res.reply.bundle_sha256()},
              {"byte_size", res.reply.byte_size()},
              {"output", cond_exp_out},
          }.dump(2) << "\n";
        } else {
          std::cout << "Exported bundle sha256=" << res.reply.bundle_sha256()
                    << " bytes=" << res.reply.byte_size()
                    << " path=" << (cond_exp_out.empty() ? res.reply.staged_bundle_path() : cond_exp_out)
                    << "\n";
        }
        if (!res.reply.ok()) exit_code = 1;
      }
      rpc.stop();
    }
  } else if (*sc_pipe_ng) {
    const bool use_remote_gateway_pipe =
        (opt_gateway_url->count() > 0) && pipe_ng_endpoint.empty() &&
        (opt_pipe_rpc->count() == 0) && (opt_global_rpc->count() == 0);
    if (use_remote_gateway_pipe && (*sc_png_status || (*sc_png_topo && !png_topo_raw))) {
      ctx.shutdown();
      std::vector<std::string> gw_args = {
          "rpc", "pipeline", *sc_png_status ? "GetStatus" : "GetTopology", "{}"};
      return muon::instrument::cli::RunGatewayCliArgs(
          gw_args,
          gateway_url,
          gateway_token,
          opt_timeout_ms->count() > 0 ? timeout_ms : 0,
          as_json);
    }

    const std::string target_pipe_rpc =
        !pipe_ng_endpoint.empty() ? muon::instrument::cli::ExpandRuntimeDirUri(pipe_ng_endpoint) : pipe_rpc;

    auto read_toml_file = [&](const std::string& path, std::string& content_out) -> bool {
      if (path == "-") {
        std::ostringstream oss;
        oss << std::cin.rdbuf();
        content_out = oss.str();
        return true;
      }
      std::ifstream ifs(path, std::ios::in | std::ios::binary);
      if (!ifs) {
        if (as_json) {
          std::cout << Json{{"ok", false},
                            {"error_code", "FILE_READ_ERROR"},
                            {"detail", "Cannot open TOML file: " + path}}
                           .dump(2)
                    << "\n";
        } else {
          std::cerr << "Cannot open TOML file: " << path << "\n";
        }
        return false;
      }
      std::ostringstream oss;
      oss << ifs.rdbuf();
      content_out = oss.str();
      return true;
    };

    auto print_val_diags = [](const muon::v1::ValidateTopologyResponse& v) {
      for (const auto& d : v.diagnostics()) {
        std::cerr << "  [" << d.severity() << "]"
                  << (d.stage_id().empty() ? "" : (" (" + d.stage_id() + ")")) << ": "
                  << d.message() << "\n";
      }
    };

    if (*sc_png_status) {
      muon::backbone::ControlClient rpc(ctx, target_pipe_rpc);
      muon::v1::GetStatusRequest req;
      req.set_request_id("muonctl-pipe-status");
      const auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
          "pipeline", "GetStatus", req, make_opts());
      rpc.stop();
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else if (as_json) {
        std::cout << ProtoToJson(res.reply).dump(2) << "\n";
      } else {
        const std::string qc_st =
            res.reply.has_live_qc() ? res.reply.live_qc().usability_status() : "-";
        std::cout << "Pipeline: name=" << res.reply.pipeline_name()
                  << " run=" << (res.reply.run_id().empty() ? "-" : res.reply.run_id())
                  << " frames=" << res.reply.total_frames()
                  << " events=" << res.reply.total_events()
                  << " tracks=" << res.reply.total_tracks()
                  << " event_rate_hz=" << res.reply.event_rate_hz()
                  << " track_rate_hz=" << res.reply.track_rate_hz()
                  << " stages=" << res.reply.stages_size()
                  << " active_recordings=" << res.reply.active_recordings()
                  << " qc=" << qc_st << "\n";
      }
    } else if (*sc_png_topo) {
      muon::backbone::ControlClient rpc(ctx, target_pipe_rpc);
      muon::v1::GetStatusRequest req;
      req.set_request_id("muonctl-pipe-topology");
      const auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineTopologySnapshot>(
          "pipeline", "GetTopology", req, make_opts());
      rpc.stop();
      if (!res.status.ok) {
        PrintRpcFailure(res.status, as_json);
        exit_code = 1;
      } else if (png_topo_raw) {
        std::cout << res.reply.topology_toml();
        if (!res.reply.topology_toml().empty() && res.reply.topology_toml().back() != '\n') {
          std::cout << "\n";
        }
      } else if (as_json) {
        auto j = ProtoToJson(res.reply);
        j["raw_topology_toml"] = res.reply.topology_toml();
        std::cout << j.dump(2) << "\n";
      } else {
        std::cout << "Topology: pipeline=" << res.reply.pipeline_name()
                  << " active_run=" << (res.reply.active_run() ? "true" : "false")
                  << " mode=" << res.reply.active_mode()
                  << " nodes=" << res.reply.nodes_size()
                  << " edges=" << res.reply.edges_size() << "\n";
        for (const auto& n : res.reply.nodes()) {
          std::cout << "  [" << n.stage_id() << "] type=" << n.stage_type();
          if (!n.params_toml().empty()) {
            std::string flat = n.params_toml();
            std::replace(flat.begin(), flat.end(), '\n', ' ');
            std::cout << " params={ " << flat << "}";
          }
          std::cout << "\n";
        }
      }
    } else if (*sc_png_val) {
      std::string toml_text;
      if (!read_toml_file(png_toml_file, toml_text)) {
        exit_code = 1;
      } else {
        muon::backbone::ControlClient rpc(ctx, target_pipe_rpc);
        muon::v1::ValidateTopologyRequest req;
        req.set_topology_toml(toml_text);
        const auto res =
            rpc.call<muon::v1::ValidateTopologyRequest, muon::v1::ValidateTopologyResponse>(
                "pipeline", "ValidateTopology", req, make_opts());
        rpc.stop();
        if (!res.status.ok) {
          PrintRpcFailure(res.status, as_json);
          exit_code = 1;
        } else {
          if (as_json) {
            std::cout << ProtoToJson(res.reply).dump(2) << "\n";
          } else {
            std::cout << (res.reply.valid() ? "VALID" : "INVALID")
                      << " pipeline=" << res.reply.pipeline_name()
                      << " nodes=" << res.reply.resolved_nodes_size()
                      << " diagnostics=" << res.reply.diagnostics_size() << "\n";
            print_val_diags(res.reply);
          }
          if (!res.reply.valid()) exit_code = 1;
        }
      }
    } else if (*sc_png_reload) {
      std::string toml_text;
      if (!read_toml_file(png_toml_file, toml_text)) {
        exit_code = 1;
      } else {
        muon::backbone::ControlClient rpc(ctx, target_pipe_rpc);
        muon::v1::ReloadTopologyRequest req;
        req.set_topology_toml(toml_text);
        req.set_persist_to_active_path(png_persist);
        auto ropts = make_opts();
        ropts.timeout = std::chrono::milliseconds(std::max(5500, timeout_ms));
        const auto res =
            rpc.call<muon::v1::ReloadTopologyRequest, muon::v1::ReloadTopologyResponse>(
                "pipeline", "ReloadTopology", req, ropts);
        rpc.stop();
        if (!res.status.ok) {
          PrintRpcFailure(res.status, as_json);
          exit_code = 1;
        } else {
          if (as_json) {
            std::cout << ProtoToJson(res.reply).dump(2) << "\n";
          } else {
            std::cout << (res.reply.ok() ? "RELOADED" : "REJECTED") << " message=\""
                      << res.reply.message() << "\"\n";
            if (!res.reply.ok()) print_val_diags(res.reply.validation());
          }
          if (!res.reply.ok()) exit_code = 1;
        }
      }
    } else if (*sc_png_set) {
      muon::backbone::ControlClient rpc(ctx, target_pipe_rpc);
      muon::v1::GetStatusRequest greq;
      greq.set_request_id("muonctl-pipe-set-get");
      const auto gres = rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineTopologySnapshot>(
          "pipeline", "GetTopology", greq, make_opts());
      if (!gres.status.ok) {
        PrintRpcFailure(gres.status, as_json);
        exit_code = 1;
      } else {
        std::string patched_toml;
        std::string perr;
        if (!muon::instrument::cli::PatchPipelineTopologyToml(gres.reply.topology_toml(), png_set_exprs,
                                                  patched_toml, perr)) {
          if (as_json) {
            std::cout << Json{{"ok", false}, {"error_code", "PATCH_ERROR"}, {"detail", perr}}
                             .dump(2)
                      << "\n";
          } else {
            std::cerr << "Parameter patch error: " << perr << "\n";
          }
          exit_code = 1;
        } else {
          muon::v1::ValidateTopologyRequest vreq;
          vreq.set_topology_toml(patched_toml);
          const auto vres =
              rpc.call<muon::v1::ValidateTopologyRequest, muon::v1::ValidateTopologyResponse>(
                  "pipeline", "ValidateTopology", vreq, make_opts());
          if (!vres.status.ok) {
            PrintRpcFailure(vres.status, as_json);
            exit_code = 1;
          } else if (!vres.reply.valid()) {
            if (as_json) {
              std::cout << Json{{"ok", false},
                                {"error_code", "VALIDATION_FAILED"},
                                {"validation", ProtoToJson(vres.reply)}}
                               .dump(2)
                        << "\n";
            } else {
              std::cerr << "Validation failed for patched topology:\n";
              print_val_diags(vres.reply);
            }
            exit_code = 1;
          } else {
            muon::v1::ReloadTopologyRequest rreq;
            rreq.set_topology_toml(patched_toml);
            rreq.set_persist_to_active_path(png_persist);
            auto ropts = make_opts();
            ropts.timeout = std::chrono::milliseconds(std::max(5500, timeout_ms));
            const auto rres =
                rpc.call<muon::v1::ReloadTopologyRequest, muon::v1::ReloadTopologyResponse>(
                    "pipeline", "ReloadTopology", rreq, ropts);
            if (!rres.status.ok) {
              PrintRpcFailure(rres.status, as_json);
              exit_code = 1;
            } else {
              if (as_json) {
                std::cout << ProtoToJson(rres.reply).dump(2) << "\n";
              } else {
                std::cout << (rres.reply.ok() ? "RELOADED" : "REJECTED") << " message=\""
                          << rres.reply.message() << "\"\n";
                if (!rres.reply.ok()) print_val_diags(rres.reply.validation());
              }
              if (!rres.reply.ok()) exit_code = 1;
            }
          }
        }
      }
      rpc.stop();
    } else if (*sc_png_watch) {
      ScopedWatchSignalGuard pwatch_sig_guard;
      muon::backbone::ControlClient rpc(ctx, target_pipe_rpc);

      auto run_one_reload_pass = [&](const std::string& toml_text) -> bool {
        muon::v1::ValidateTopologyRequest vreq;
        vreq.set_topology_toml(toml_text);
        const auto vres =
            rpc.call<muon::v1::ValidateTopologyRequest, muon::v1::ValidateTopologyResponse>(
                "pipeline", "ValidateTopology", vreq, make_opts());
        if (!vres.status.ok) {
          PrintRpcFailure(vres.status, as_json);
          return false;
        }
        if (!vres.reply.valid()) {
          if (as_json) {
            std::cout << Json{{"ok", false},
                              {"error_code", "VALIDATION_FAILED"},
                              {"validation", ProtoToJson(vres.reply)}}
                             .dump()
                      << std::endl;
          } else {
            std::cerr << "[watch] INVALID topology:\n";
            print_val_diags(vres.reply);
          }
          return false;
        }
        muon::v1::ReloadTopologyRequest rreq;
        rreq.set_topology_toml(toml_text);
        rreq.set_persist_to_active_path(png_persist);
        auto ropts = make_opts();
        ropts.timeout = std::chrono::milliseconds(std::max(5500, timeout_ms));
        const auto rres =
            rpc.call<muon::v1::ReloadTopologyRequest, muon::v1::ReloadTopologyResponse>(
                "pipeline", "ReloadTopology", rreq, ropts);
        if (!rres.status.ok) {
          PrintRpcFailure(rres.status, as_json);
          return false;
        }
        if (as_json) {
          std::cout << ProtoToJson(rres.reply).dump(png_watch_once ? 2 : -1) << std::endl;
        } else {
          std::cout << "[watch] " << (rres.reply.ok() ? "RELOADED" : "REJECTED") << ": "
                    << rres.reply.message() << std::endl;
          if (!rres.reply.ok()) print_val_diags(rres.reply.validation());
        }
        return rres.reply.ok();
      };

      std::string last_content;
      if (!read_toml_file(png_toml_file, last_content)) {
        exit_code = 1;
      } else if (png_watch_once) {
        if (!run_one_reload_pass(last_content)) {
          exit_code = 1;
        }
      } else {
        std::error_code ec;
        auto last_mtime = std::filesystem::last_write_time(png_toml_file, ec);
        if (!as_json) {
          std::cerr << "[watch] Watching " << png_toml_file << " every " << png_watch_interval_ms
                    << " ms (Ctrl-C to stop)...\n";
        }
        const int sleep_ms = std::max(50, png_watch_interval_ms);
        while (!g_stop_watch.load(std::memory_order_acquire)) {
          std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
          if (g_stop_watch.load(std::memory_order_acquire)) break;
          std::error_code cur_ec;
          const auto cur_mtime = std::filesystem::last_write_time(png_toml_file, cur_ec);
          if (cur_ec) continue;
          std::string cur_content;
          if (cur_mtime != last_mtime || true) {
            std::ifstream ifs(png_toml_file, std::ios::in | std::ios::binary);
            if (!ifs) continue;
            std::ostringstream oss;
            oss << ifs.rdbuf();
            cur_content = oss.str();
          }
          if (!cur_content.empty() && cur_content != last_content) {
            last_mtime = cur_mtime;
            last_content = cur_content;
            (void)run_one_reload_pass(cur_content);
          }
        }
      }
      rpc.stop();
    } else if (*sc_png_tap) {
      ScopedWatchSignalGuard ptap_sig_guard;
      if (png_tap_stage.rfind("tap/pipeline/", 0U) == 0U) {
        png_tap_stage.erase(0U, std::string("tap/pipeline/").size());
      }
      muon::backbone::ControlClient rpc(ctx, target_pipe_rpc);
      muon::v1::ConfigureTapRequest en_req;
      en_req.set_stage_id(png_tap_stage);
      en_req.set_enable(true);
      en_req.set_policy(muon::v1::TAP_POLICY_LATEST_HZ);
      en_req.set_max_rate_hz(png_tap_max_hz);
      const auto en_res = rpc.call<muon::v1::ConfigureTapRequest, muon::v1::CommandResponse>(
          "pipeline", "ConfigureTap", en_req, make_opts());
      if (!en_res.status.ok || !en_res.reply.accepted()) {
        if (!en_res.status.ok) {
          PrintRpcFailure(en_res.status, as_json);
        } else {
          PrintCommandResponse(en_res.reply, as_json);
        }
        rpc.stop();
        exit_code = 1;
      } else {
        struct PipeTapDisableGuard {
          muon::backbone::ControlClient& client;
          std::string stage;
          muon::backbone::ControlCallOptions opts;
          ~PipeTapDisableGuard() {
            muon::v1::ConfigureTapRequest dis_req;
            dis_req.set_stage_id(stage);
            dis_req.set_enable(false);
            (void)client.call<muon::v1::ConfigureTapRequest, muon::v1::CommandResponse>(
                "pipeline", "ConfigureTap", dis_req, opts);
            client.stop();
          }
        } tap_guard{rpc, png_tap_stage, make_opts()};

        std::ofstream out_ofs;
        if (!png_tap_out.empty()) {
          std::error_code fs_ec;
          const auto parent = std::filesystem::path(png_tap_out).parent_path();
          if (!parent.empty()) std::filesystem::create_directories(parent, fs_ec);
          out_ofs.open(png_tap_out, std::ios::out | std::ios::trunc);
        }

        std::vector<std::string> tap_state_eps;
        if (!pipe_ng_state_endpoint.empty()) {
          tap_state_eps.push_back(muon::instrument::cli::ExpandRuntimeDirUri(pipe_ng_state_endpoint));
        } else {
          tap_state_eps = topo.StateEndpointsForTap();
        }

        const std::string tap_topic = "tap/pipeline/" + png_tap_stage;
        std::mutex io_mu;
        std::atomic<int> received{0};
        std::vector<std::unique_ptr<muon::backbone::StateSubscriber>> subs;
        for (const auto& ep : tap_state_eps) {
          auto sub = std::make_unique<muon::backbone::StateSubscriber>(ctx, ep);
          sub->subscribe(tap_topic);
          sub->set_handler([&](std::string_view /*topic*/, std::string_view payload) {
            muon::v1::PipelineTapSample sample;
            if (!sample.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
              return;
            }
            const int prev = received.fetch_add(1, std::memory_order_acq_rel);
            if (png_tap_count > 0 && prev >= png_tap_count) {
              g_stop_watch.store(true, std::memory_order_release);
              return;
            }
            const std::string jline = muon::instrument::cli::TapSampleToJson(sample).dump();
            {
              std::lock_guard<std::mutex> lk(io_mu);
              if (out_ofs.is_open()) {
                out_ofs << jline << "\n";
                out_ofs.flush();
              }
              std::cout << jline << std::endl;
            }
            if (png_tap_count > 0 && (prev + 1) >= png_tap_count) {
              g_stop_watch.store(true, std::memory_order_release);
            }
          });
          sub->start();
          subs.push_back(std::move(sub));
        }

        const auto start_tp = std::chrono::steady_clock::now();
        while (!g_stop_watch.load(std::memory_order_acquire)) {
          if (png_tap_wait_ms > 0) {
            const auto el = std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::steady_clock::now() - start_tp)
                                .count();
            if (el >= png_tap_wait_ms) break;
          }
          std::this_thread::sleep_for(std::chrono::milliseconds(15));
        }
        for (auto& s : subs) {
          s->stop();
        }
      }
    } else if (*sc_png_rec) {
      muon::backbone::ControlClient rpc(ctx, target_pipe_rpc);
      if (png_rec_list) {
        muon::v1::GetStatusRequest req;
        req.set_request_id("muonctl-pipe-record-list");
        const auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::GetRecordingsResponse>(
            "pipeline", "GetRecordings", req, make_opts());
        if (!res.status.ok) {
          PrintRpcFailure(res.status, as_json);
          exit_code = 1;
        } else if (as_json) {
          if (png_rec_stage.empty()) {
            std::cout << ProtoToJson(res.reply).dump(2) << "\n";
          } else {
            muon::v1::GetRecordingsResponse filtered;
            for (const auto& r : res.reply.recordings()) {
              if (r.stage_id() == png_rec_stage) *filtered.add_recordings() = r;
            }
            std::cout << ProtoToJson(filtered).dump(2) << "\n";
          }
        } else {
          for (const auto& r : res.reply.recordings()) {
            if (!png_rec_stage.empty() && r.stage_id() != png_rec_stage) continue;
            std::cout << r.recording_id() << " stage=" << r.stage_id()
                      << " active=" << (r.active() ? "true" : "false")
                      << " frames=" << r.frames_written() << " bytes=" << r.bytes_written()
                      << " path=" << r.output_path() << "\n";
          }
        }
      } else {
        if (png_rec_stage.empty() && png_rec_id.empty()) {
          std::cerr << "muonctl pipe record requires <stage_id> (or --list)\n";
          exit_code = 2;
        } else {
          const bool enable = png_rec_stop ? false : true;
          (void)png_rec_start;
          muon::v1::RecordStageRequest req;
          req.set_recording_id(png_rec_id);
          req.set_stage_id(png_rec_stage);
          req.set_enable(enable);
          req.set_output_path(png_rec_output);
          req.set_format(png_rec_fmt);
          for (const auto& c : png_rec_cols) req.add_columns(c);
          if (opt_png_rec_max->count() > 0 && png_rec_max_events > 0ULL) {
            req.set_max_frames(png_rec_max_events);
          }
          const auto res = rpc.call<muon::v1::RecordStageRequest, muon::v1::RecordStageStatus>(
              "pipeline", "RecordStage", req, make_opts());
          if (!res.status.ok) {
            PrintRpcFailure(res.status, as_json);
            exit_code = 1;
          } else {
            if (as_json) {
              std::cout << ProtoToJson(res.reply).dump(2) << "\n";
            } else {
              std::cout << (res.reply.ok() ? "OK" : "REJECTED")
                        << " id=" << res.reply.recording_id()
                        << " stage=" << res.reply.stage_id()
                        << " active=" << (res.reply.active() ? "true" : "false")
                        << " frames=" << res.reply.frames_written()
                        << " message=\"" << res.reply.message() << "\"\n";
            }
            if (!res.reply.ok()) exit_code = 1;
          }
        }
      }
      rpc.stop();
    } else if (*sc_png_rqc) {
      muon::backbone::ControlClient rpc(ctx, target_pipe_rpc);
      muon::v1::ResetQcRequest req;
      req.set_reason(png_rqc_reason);
      req.set_issued_by(CurrentLocalUsername());
      if (!png_rqc_profile.empty()) req.set_qc_profile(png_rqc_profile);
      if (png_rqc_preserve) req.set_preserve_accumulators(true);
      handle_cmd_res(rpc.call<muon::v1::ResetQcRequest, muon::v1::CommandResponse>(
          "pipeline", "ResetQc", req, make_opts()));
      rpc.stop();
    }
  } else if (*sc_tui) {
    tui_opts.timeout_ms = timeout_ms;
    exit_code = muon::instrument::cli::RunMuonctlTui(ctx, topo, tui_opts);
  }

  ctx.shutdown();
  return exit_code;
}

}  // namespace

int main(int argc, char** argv) {
  return RunMuonctlInvocation(argc, argv, /*allow_tty_auto_shell=*/true, {});
}
