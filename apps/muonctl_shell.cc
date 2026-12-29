#include "muonctl_shell.hh"

#include <CLI/CLI.hpp>
#include <nlohmann/json.hpp>

#include <pwd.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/daq/hardware/board_variant_registry.hh"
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

namespace muon::instrument::cli {

namespace {

namespace fs = std::filesystem;
using Json = nlohmann::json;

volatile std::sig_atomic_t g_shell_fg_interrupted = 0;

void OnShellForegroundSigint(int /*sig*/) noexcept {
  g_shell_fg_interrupted = 1;
}

/// Installs a non-SA_RESTART SIGINT handler across the REPL session and explicitly re-installs
/// non-SA_RESTART disposition around foreground commands so child library std::signal() wrappers
/// never leave SA_RESTART or SIG_DFL behind.
class ScopedShellSigintGuard {
 public:
  ScopedShellSigintGuard() noexcept {
    g_shell_fg_interrupted = 0;
    struct sigaction sa{};
    sa.sa_handler = OnShellForegroundSigint;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;  // Strictly NO SA_RESTART so blocking waits wake immediately on Ctrl-C
    if (::sigaction(SIGINT, &sa, &prev_int_) == 0) {
      installed_ = true;
    }
    prev_pipe_ = std::signal(SIGPIPE, SIG_IGN);
  }

  ~ScopedShellSigintGuard() noexcept {
    if (installed_) {
      (void)::sigaction(SIGINT, &prev_int_, nullptr);
    }
    if (prev_pipe_ != SIG_ERR) {
      (void)std::signal(SIGPIPE, prev_pipe_);
    }
  }

  static void ReassertNonRestartSigint() noexcept {
    g_shell_fg_interrupted = 0;
    struct sigaction sa{};
    sa.sa_handler = OnShellForegroundSigint;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    (void)::sigaction(SIGINT, &sa, nullptr);
  }

  ScopedShellSigintGuard(const ScopedShellSigintGuard&) = delete;
  ScopedShellSigintGuard& operator=(const ScopedShellSigintGuard&) = delete;

 private:
  struct sigaction prev_int_{};
  void (*prev_pipe_)(int){SIG_DFL};
  bool installed_{false};
};

std::string ToLowerAscii(std::string_view sv) {
  std::string out;
  out.reserve(sv.size());
  for (char ch : sv) {
    out.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
  }
  return out;
}

std::string TrimAscii(std::string_view sv) {
  while (!sv.empty() && std::isspace(static_cast<unsigned char>(sv.front())) != 0) {
    sv.remove_prefix(1U);
  }
  while (!sv.empty() && std::isspace(static_cast<unsigned char>(sv.back())) != 0) {
    sv.remove_suffix(1U);
  }
  return std::string(sv);
}

bool StartsWith(std::string_view s, std::string_view pfx) noexcept {
  return s.size() >= pfx.size() && s.substr(0U, pfx.size()) == pfx;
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

std::string FormatShortTimestampNow() {
  using namespace std::chrono;
  const auto now = system_clock::now();
  const auto ms = duration_cast<milliseconds>(now.time_since_epoch()) % 1000;
  const std::time_t tt = system_clock::to_time_t(now);
  struct tm tm_buf{};
  localtime_r(&tt, &tm_buf);
  char buf[32]{};
  std::snprintf(buf, sizeof(buf), "%02d:%02d:%02d.%03d",
                tm_buf.tm_hour, tm_buf.tm_min, tm_buf.tm_sec,
                static_cast<int>(ms.count()));
  return std::string(buf);
}

const char* DaqStateName(muon::v1::DaqFsmState s) noexcept {
  switch (s) {
    case muon::v1::DAQ_STATE_OFFLINE:
      return "offline";
    case muon::v1::DAQ_STATE_INITIALIZING:
      return "initializing";
    case muon::v1::DAQ_STATE_IDLE:
      return "idle";
    case muon::v1::DAQ_STATE_CONFIGURING:
      return "configuring";
    case muon::v1::DAQ_STATE_CONFIGURED:
      return "configured";
    case muon::v1::DAQ_STATE_STARTING:
      return "starting";
    case muon::v1::DAQ_STATE_RUNNING:
      return "running";
    case muon::v1::DAQ_STATE_STOPPING:
      return "stopping";
    case muon::v1::DAQ_STATE_FAULT:
      return "fault";
    default:
      return "offline";
  }
}

const char* DaqFaultSubstateName(muon::v1::DaqFaultSubstate fs) noexcept {
  switch (fs) {
    case muon::v1::DAQ_FAULT_SUBSTATE_NONE:
      return "none";
    case muon::v1::DAQ_FAULT_SUBSTATE_RECOVERING:
      return "recovering";
    case muon::v1::DAQ_FAULT_SUBSTATE_LATCHED:
      return "latched";
    default:
      return "none";
  }
}

const char* HealthLabel(muon::v1::Health h) noexcept {
  switch (h) {
    case muon::v1::HEALTH_OK:
      return "ok";
    case muon::v1::HEALTH_DEGRADED:
      return "degraded";
    case muon::v1::HEALTH_FAULT:
      return "fault";
    default:
      return "unknown";
  }
}

std::string InstrumentStateLabel(const muon::v1::InstrumentStatus& st) {
  if (st.safety() == muon::v1::SAFETY_STATE_INTERLOCKED ||
      st.safety() == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN) {
    return "interlocked";
  }
  switch (st.lifecycle()) {
    case muon::v1::LIFECYCLE_STATE_IDLE:
      return "idle";
    case muon::v1::LIFECYCLE_STATE_PREPARING:
      return "preparing";
    case muon::v1::LIFECYCLE_STATE_CALIBRATING:
      return "calibrating";
    case muon::v1::LIFECYCLE_STATE_VERIFYING:
      return "verifying";
    case muon::v1::LIFECYCLE_STATE_ROLLING_BACK:
      return "rolling_back";
    case muon::v1::LIFECYCLE_STATE_ACQUIRING:
      return "acquiring";
    case muon::v1::LIFECYCLE_STATE_PAUSED:
      return "paused";
    case muon::v1::LIFECYCLE_STATE_FAULT:
      return "fault";
    default:
      break;
  }
  return HealthLabel(st.health());
}

static constexpr std::array<std::string_view, 16> kValidFocusScopes = {
    "station",
    "daq",
    "pipe",
    "hv",
    "lv",
    "gas",
    "env",
    "env/internal",
    "env/external",
    "vibration",
    "vibration/internal",
    "vibration/external",
    "pose",
    "regime",
    "conditions",
    "gateway",
};

static constexpr std::array<std::string_view, 9> kReplBuiltins = {
    "use",
    "lease",
    "endpoints",
    "env",
    "help",
    "?",
    "history",
    "clear",
    "quit",
};

std::string SnakeToKebabFlag(std::string_view snake) {
  std::string out = "--";
  out.reserve(snake.size() + 2U);
  for (char ch : snake) {
    out.push_back(ch == '_' ? '-' : ch);
  }
  return out;
}

bool LooksNumericOrBoolOrLiteral(std::string_view tok) noexcept {
  if (tok.empty()) {
    return false;
  }
  if (tok == "true" || tok == "false" || tok == "cosmic" || tok == "baseline") {
    return true;
  }
  if ((tok.front() == '"' && tok.back() == '"') || (tok.front() == '\'' && tok.back() == '\'')) {
    return true;
  }
  std::size_t idx = 0U;
  if (tok[0] == '+' || tok[0] == '-') {
    if (tok.size() == 1U) {
      return false;
    }
    idx = 1U;
  }
  if (idx + 2U <= tok.size() && tok[idx] == '0' &&
      (tok[idx + 1U] == 'x' || tok[idx + 1U] == 'X')) {
    if (idx + 2U == tok.size()) {
      return false;
    }
    for (std::size_t i = idx + 2U; i < tok.size(); ++i) {
      if (std::isxdigit(static_cast<unsigned char>(tok[i])) == 0) {
        return false;
      }
    }
    return true;
  }
  bool saw_digit = false;
  bool saw_dot = false;
  for (std::size_t i = idx; i < tok.size(); ++i) {
    const unsigned char c = static_cast<unsigned char>(tok[i]);
    if (std::isdigit(c) != 0) {
      saw_digit = true;
    } else if (c == '.' && !saw_dot) {
      saw_dot = true;
    } else {
      return false;
    }
  }
  return saw_digit;
}

bool HasExplicitLeaseFlag(const std::vector<std::string>& args) noexcept {
  for (const auto& a : args) {
    if (a == "--lease-token" || a == "--lease-id" || a == "--token" ||
        StartsWith(a, "--lease-token=") || StartsWith(a, "--lease-id=") ||
        StartsWith(a, "--token=")) {
      return true;
    }
  }
  return false;
}

bool HasFlag(const std::vector<std::string>& args, std::string_view flag) noexcept {
  const std::string eq = std::string(flag) + "=";
  for (const auto& a : args) {
    if (a == flag || StartsWith(a, eq)) {
      return true;
    }
  }
  return false;
}

/// Maps a focus scope to the canonical service key used for `lease acquire|status|release`.
/// Returns empty string for scopes without control leases (`pipe`, `gateway`).
std::string LeaseTargetForScope(std::string_view scope, const MuonctlResolvedTopology& topo) {
  const std::string norm = NormalizeShellFocusScope(scope);
  if (norm == "station" || norm == "conditions") {
    return "instrument";
  }
  if (norm == "daq" || norm == "hv" || norm == "lv" || norm == "gas" ||
      norm == "env/internal" || norm == "env/external" ||
      norm == "vibration/internal" || norm == "vibration/external" ||
      norm == "pose" || norm == "regime") {
    return norm;
  }
  if (norm == "env") {
    if (IsEndpointLikelyReachable(topo.RpcForService("env/internal"))) {
      return "env/internal";
    }
    return "env";
  }
  if (norm == "vibration") {
    if (IsEndpointLikelyReachable(topo.RpcForService("vibration/internal"))) {
      return "vibration/internal";
    }
    return "vibration";
  }
  return {};
}

// ============================================================================
// Dynamic Completion, Hint & Syntax Highlighting Catalog
// ============================================================================

class ShellCompletionCatalog {
 public:
  ShellCompletionCatalog() {
    actions_ = ReflectCompiledActionCatalog();
    for (const auto& a : actions_) {
      if (!a.verb.empty()) {
        action_verbs_.push_back(a.verb);
        action_summary_by_verb_[a.verb] = a.summary;
      }
      if (!a.short_service.empty() && !a.method.empty()) {
        service_methods_[a.short_service].push_back(a.method);
      }
      for (const auto& alias : ServiceAliases(a.short_service)) {
        if (!a.method.empty()) {
          service_methods_[alias].push_back(a.method);
        }
      }
    }
    DeduplicateVec(action_verbs_);
    for (auto& [k, methods] : service_methods_) {
      (void)k;
      DeduplicateVec(methods);
    }

    // Introspect BoardVariantRegistry descriptors & JSON Schema parameters dynamically.
    auto& reg = muon::daq::BoardVariantRegistry::Instance();
    (void)reg.HasVariant("fx3_adas1128");
    for (const auto& desc : reg.ListDescriptors()) {
      if (!desc.canonical_name.empty()) {
        board_variants_.push_back(desc.canonical_name);
      }
      for (const auto& al : desc.aliases) {
        if (!al.empty()) {
          board_variants_.push_back(al);
        }
      }
      if (!desc.param_schema.json_schema.empty()) {
        const auto j = Json::parse(desc.param_schema.json_schema, nullptr, false);
        if (j.is_object() && j.contains("properties") && j["properties"].is_object()) {
          for (auto it = j["properties"].begin(); it != j["properties"].end(); ++it) {
            const std::string flag = SnakeToKebabFlag(it.key());
            daq_schema_flags_.push_back(flag);
            daq_schema_kv_keys_.push_back(it.key() + "=");
            if (it.value().is_object() && it.value().contains("enum") &&
                it.value()["enum"].is_array()) {
              for (const auto& ev : it.value()["enum"]) {
                if (ev.is_string()) {
                  flag_enum_values_[flag].push_back(ev.get<std::string>());
                }
              }
            }
          }
        }
      }
    }
    // Always include canonical baseline variants & CLI flags even if plugins aren't loaded.
    for (const char* bv : {"fx3_adas1128", "fx3", "mock_fx3", "mock"}) {
      board_variants_.emplace_back(bv);
    }
    DeduplicateVec(board_variants_);
    for (const char* f : {
             "--work-mode",
             "--threshold-mode",
             "--threshold-convention",
             "--threshold-file",
             "--board-variant",
             "--board",
             "--data-dir",
             "--detector-id",
             "--site-id",
             "--fired-strips",
             "--threshold-count",
             "--per-adm-threshold-count",
             "--trigger-layers",
             "--chips-per-adm",
             "--chips-per-adm-list",
             "--adm-select",
             "--expected-chip-mask",
             "--adc-gain-code",
             "--window-ticks",
             "--deadtime-ticks",
             "--segment-max-bytes",
             "--segment-max-seconds",
             "--usb-port-path",
             "--usb-queue-depth",
             "--usb-transfer-kb",
             "--slab-capacity-mb",
             "--mcap-compression",
             "--mock-rate-hz",
             "--auto-threshold-mode",
             "--k-sigma",
             "--per-adm-k-sigma",
             "--pedestal-file",
             "--reg0",
             "--per-adm-reg0",
             "--per-chip-gain-f",
             "--reg1",
             "--default-threshold",
             "--clear-thresholds",
             "--recording",
             "--conditions-snapshot-id",
             "--campaign-id",
             "--run-type",
             "--params-json",
             "--timeout-ms",
             "--json",
         }) {
      daq_schema_flags_.emplace_back(f);
    }
    DeduplicateVec(daq_schema_flags_);
    DeduplicateVec(daq_schema_kv_keys_);

    flag_enum_values_["--work-mode"] = {"cosmic", "baseline"};
    flag_enum_values_["--mode"] = {"cosmic", "baseline"};
    flag_enum_values_["--threshold-mode"] = {"field_relative", "lab_absolute"};
    flag_enum_values_["--threshold-convention"] = {"field_relative", "lab_absolute"};
    flag_enum_values_["--mcap-compression"] = {"zstd-fast", "zstd", "none"};
    flag_enum_values_["--board-variant"] = board_variants_;
    flag_enum_values_["--board"] = board_variants_;
    flag_enum_values_["--pattern"] = {"pubsub", "pushpull"};
    flag_enum_values_["--format"] = {"edm", "mcap", "jsonl"};
    for (auto& [k, vals] : flag_enum_values_) {
      (void)k;
      DeduplicateVec(vals);
    }

    // Canonical ADR-033 Three-Bus topics.
    state_topics_ = {
        "state/daq/status",
        "state/daq_replay/status",
        "state/instrument/status",
        "state/instrument/capabilities",
        "state/instrument/overview",
        "state/instrument/actions",
        "state/instrument/alarms",
        "state/pipeline/metrics",
        "state/pipeline/recordings",
        "state/pipeline/tracks",
        "state/regime/status",
        "state/domain/hv/status",
        "state/domain/lv/status",
        "state/domain/gas/status",
        "state/domain/env/internal/status",
        "state/domain/env/external/status",
        "state/domain/vibration/internal/status",
        "state/domain/vibration/external/status",
        "state/domain/pose/status",
        "state/hil_sim/status",
        "state/workbench_replay/session",
        "event/instrument/lifecycle",
        "event/instrument/journal",
        "event/regime/transitions",
    };
    tap_topics_ = {
        "tap/daq/raw_diag",
        "tap/pipeline/raw_unpack",
        "tap/pipeline/pedestal",
        "tap/pipeline/cluster",
        "tap/pipeline/spacepoint",
        "tap/pipeline/track",
    };
    all_topics_ = state_topics_;
    all_topics_.insert(all_topics_.end(), tap_topics_.begin(), tap_topics_.end());

    scope_verbs_["daq"] = {
        "status",         "board-params",  "prepare",       "connect",
        "disconnect",     "configure",     "set-thresholds","watch",
        "start-run",      "start-baseline","baseline",      "stop-run",
        "tap-raw",        "tail-state",    "recover",       "reset-counters",
        "bypass",         "safety",        "replay",        "tui",
    };
    scope_verbs_["pipe"] = {
        "status",   "topology", "validate", "reload",   "watch",
        "set",      "tap",      "record",   "reset-qc",
    };
    scope_verbs_["gateway"] = {
        "health", "overview", "taps", "metrics", "state",
        "rpc",    "sse",      "ws",   "tap-ws",  "control",
    };
    scope_verbs_["conditions"] = {
        "status", "history", "diff-staged", "apply", "rollback", "export-delta",
    };
    scope_verbs_["hv"] = {"status", "set", "clear-trip", "ramp-all-off"};
    scope_verbs_["lv"] = {"status", "set", "all-off"};
    scope_verbs_["gas"] = {"status", "set", "set-flow", "stop-flow"};
    scope_verbs_["env"] = {"status"};
    scope_verbs_["env/internal"] = {"status"};
    scope_verbs_["env/external"] = {"status"};
    scope_verbs_["vibration"] = {"status", "ack-shock"};
    scope_verbs_["vibration/internal"] = {"status", "ack-shock"};
    scope_verbs_["vibration/external"] = {"status", "ack-shock"};
    scope_verbs_["pose"] = {"status", "tare"};
    scope_verbs_["regime"] = {"status", "backfill"};
    scope_verbs_["config"] = {"get", "validate", "apply", "rollback"};
    scope_verbs_["hw"] = {"status", "usb", "modbus", "ipc", "sqlite", "clock"};
    scope_verbs_["maint"] = {"acquire", "cmd", "release"};
    scope_verbs_["safety"] = {"standby", "abort"};
    scope_verbs_["station"] = {
        "status",         "overview",       "start-campaign", "stop-campaign",
        "run-calibration","mode",           "safety-ack",     "fault-reset",
        "bypass",         "safety-preempt", "maint",          "safety",
        "domains",        "config",         "conditions",     "hw",
        "qc",             "watch",          "tap",            "actions",
        "rpc",            "tui",
    };

    top_level_cmds_ = {
        "station",        "daq",            "pipe",           "gateway",
        "conditions",     "hv",             "lv",             "gas",
        "env",            "vibration",      "pose",           "regime",
        "config",         "hw",             "maint",          "safety",
        "actions",        "tap",            "watch",          "qc",
        "rpc",            "tui",            "status",         "overview",
        "start-campaign", "stop-campaign",  "run-calibration","mode",
        "safety-ack",     "fault-reset",    "bypass",         "safety-preempt",
        "domains",
        "hv-set",         "hv-clear-trip",  "hv-ramp-all-off","lv-set",
        "lv-all-off",     "gas-set",        "gas-set-flow",   "gas-stop-flow",
        "vib-ack-shock",  "pose-tare",      "pipeline",       "pipe-record",
        "scenario-replay","replay",
    };
  }

  [[nodiscard]] const std::vector<std::string>& VerbsForScope(std::string_view scope) const {
    static const std::vector<std::string> kEmpty;
    const auto it = scope_verbs_.find(std::string(scope));
    return (it != scope_verbs_.end()) ? it->second : kEmpty;
  }

  [[nodiscard]] bool IsBareVerbForFocus(std::string_view focus, std::string_view verb) const {
    const auto& verbs = VerbsForScope(focus);
    if (std::find(verbs.begin(), verbs.end(), verb) != verbs.end()) {
      return true;
    }
    if (focus == "daq" &&
        (verb == "start" || verb == "stop" || verb == "abort" || verb == "reset")) {
      return true;
    }
    return false;
  }

  [[nodiscard]] bool IsValidFirstToken(std::string_view focus, std::string_view tok) const {
    if (tok == "exit") {
      return true;
    }
    for (std::string_view b : kReplBuiltins) {
      if (tok == b) {
        return true;
      }
    }
    if (IsBareVerbForFocus(focus, tok)) {
      return true;
    }
    return std::find(top_level_cmds_.begin(), top_level_cmds_.end(), tok) != top_level_cmds_.end();
  }

  [[nodiscard]] const std::vector<ReflectedActionEntry>& actions() const noexcept {
    return actions_;
  }
  [[nodiscard]] const std::vector<std::string>& board_variants() const noexcept {
    return board_variants_;
  }
  [[nodiscard]] const std::vector<std::string>& daq_schema_flags() const noexcept {
    return daq_schema_flags_;
  }

  [[nodiscard]] CompletionResult Complete(std::string_view active_focus,
                                          std::string_view line_up_to_cursor) const {
    CompletionResult res{};
    if (IsInsideUnquotedComment(line_up_to_cursor)) {
      res.replace_byte_offset = line_up_to_cursor.size();
      return res;
    }

    // Split completed tokens prior to the active word break (' ', '\t', '=').
    std::size_t last_ws = std::string_view::npos;
    std::size_t last_eq = std::string_view::npos;
    bool in_single = false;
    bool in_double = false;
    for (std::size_t i = 0U; i < line_up_to_cursor.size(); ++i) {
      const char c = line_up_to_cursor[i];
      if (c == '\\' && !in_single && (i + 1U) < line_up_to_cursor.size()) {
        ++i;
        continue;
      }
      if (c == '\'' && !in_double) {
        in_single = !in_single;
      } else if (c == '"' && !in_single) {
        in_double = !in_double;
      } else if (!in_single && !in_double) {
        if (c == ' ' || c == '\t') {
          last_ws = i;
        } else if (c == '=') {
          last_eq = i;
        }
      }
    }

    const bool completing_after_eq =
        (last_eq != std::string_view::npos) &&
        (last_ws == std::string_view::npos || last_eq > last_ws);
    const std::size_t token_start = (last_ws == std::string_view::npos) ? 0U : (last_ws + 1U);
    res.replace_byte_offset = completing_after_eq ? (last_eq + 1U) : token_start;
    const std::string_view prefix = line_up_to_cursor.substr(res.replace_byte_offset);

    std::vector<std::string> prev_tokens;
    if (token_start > 0U) {
      std::string dummy_err;
      (void)TokenizeShellLine(line_up_to_cursor.substr(0U, token_start), prev_tokens, dummy_err);
    }

    std::unordered_set<std::string> added;
    auto add_cand = [&](const std::string& cand, TokenColor color) {
      if (StartsWith(cand, prefix) && added.insert(cand).second) {
        res.candidates.push_back({cand, color});
      }
    };

    // Completing value directly after `--flag=` or `key=`.
    if (completing_after_eq) {
      const std::string key_part(line_up_to_cursor.substr(token_start, last_eq - token_start));
      const auto eit = flag_enum_values_.find(key_part);
      if (eit != flag_enum_values_.end()) {
        for (const auto& v : eit->second) {
          add_cand(v, TokenColor::Value);
        }
      }
      return res;
    }

    // First token completion: active-focus bare verbs + REPL built-ins + top-level scopes/cmds.
    if (prev_tokens.empty()) {
      for (const auto& v : VerbsForScope(active_focus)) {
        add_cand(v, TokenColor::Command);
      }
      for (std::string_view b : kReplBuiltins) {
        if (b != "?") {
          add_cand(std::string(b), TokenColor::Command);
        }
      }
      add_cand("exit", TokenColor::Command);
      for (std::string_view sc : kValidFocusScopes) {
        if (sc.find('/') == std::string_view::npos) {
          add_cand(std::string(sc), TokenColor::Domain);
        }
      }
      for (const auto& top : top_level_cmds_) {
        add_cand(top, TokenColor::Command);
      }
      return res;
    }

    const std::string& first = prev_tokens[0];
    const std::string& last_prev = prev_tokens.back();

    // Flag-value completion when previous token is an enum-bearing flag (e.g. `--work-mode `).
    if (const auto fit = flag_enum_values_.find(last_prev); fit != flag_enum_values_.end()) {
      for (const auto& v : fit->second) {
        add_cand(v, TokenColor::Value);
      }
      return res;
    }
    if (last_prev == "--topic" || last_prev == "--prefix") {
      for (const auto& t : all_topics_) {
        add_cand(t, TokenColor::Domain);
      }
      return res;
    }
    if (last_prev == "--target") {
      for (std::string_view sc : kValidFocusScopes) {
        if (sc != "pipe" && sc != "gateway" && sc != "conditions") {
          add_cand(std::string(sc), TokenColor::Domain);
        }
      }
      return res;
    }
    if (last_prev == "--service") {
      for (const auto& [svc, methods] : service_methods_) {
        (void)methods;
        add_cand(svc, TokenColor::Domain);
      }
      return res;
    }

    // Built-in `use <scope>`
    if (first == "use") {
      if (prev_tokens.size() == 1U) {
        for (std::string_view sc : kValidFocusScopes) {
          add_cand(std::string(sc), TokenColor::Domain);
        }
      }
      return res;
    }

    // Built-in `lease ...`
    if (first == "lease") {
      if (prev_tokens.size() == 1U && !StartsWith(prefix, "-")) {
        for (const char* op : {"acquire", "status", "release", "renew", "force-reclaim"}) {
          add_cand(op, TokenColor::Command);
        }
      }
      for (const char* fl :
           {"--ttl", "--holder", "--target", "--manual-override", "--maintenance", "--json"}) {
        add_cand(fl, TokenColor::Flag);
      }
      return res;
    }

    // Built-in `help <cmd|action>`
    if (first == "help" || first == "?") {
      if (prev_tokens.size() == 1U) {
        for (const auto& v : VerbsForScope(active_focus)) {
          add_cand(v, TokenColor::Command);
        }
        for (std::string_view b : kReplBuiltins) {
          if (b != "?") add_cand(std::string(b), TokenColor::Command);
        }
        for (const auto& top : top_level_cmds_) {
          add_cand(top, TokenColor::Domain);
        }
        for (const auto& av : action_verbs_) {
          add_cand(av, TokenColor::Command);
        }
      }
      return res;
    }

    // Top-level `rpc <service> <method>`
    if (first == "rpc") {
      if (prev_tokens.size() == 1U && !StartsWith(prefix, "-")) {
        for (const auto& [svc, methods] : service_methods_) {
          (void)methods;
          add_cand(svc, TokenColor::Domain);
        }
      } else if (prev_tokens.size() == 2U && !StartsWith(prev_tokens[1], "-")) {
        if (const auto mit = service_methods_.find(prev_tokens[1]); mit != service_methods_.end()) {
          for (const auto& m : mit->second) {
            add_cand(m, TokenColor::Command);
          }
        }
      }
      for (const char* fl : {"--list", "--rpc", "--descriptors", "--json"}) {
        add_cand(fl, TokenColor::Flag);
      }
      return res;
    }

    if (first == "actions") {
      for (const char* fl : {"--service", "--json"}) {
        add_cand(fl, TokenColor::Flag);
      }
      return res;
    }

    // Resolve effective (scope, subverb) pair for scoped or bare command lines.
    std::string eff_scope(active_focus);
    std::string eff_verb;
    std::size_t sub_arg_offset = 1U;
    if (scope_verbs_.find(first) != scope_verbs_.end() && !IsBareVerbForFocus(active_focus, first)) {
      eff_scope = first;
      if (prev_tokens.size() == 1U && !StartsWith(prefix, "-")) {
        for (const auto& sv : VerbsForScope(eff_scope)) {
          add_cand(sv, TokenColor::Command);
        }
        add_cand("--json", TokenColor::Flag);
        return res;
      }
      if (prev_tokens.size() >= 2U) {
        eff_verb = prev_tokens[1];
        sub_arg_offset = 2U;
      }
    } else if (scope_verbs_.find(first) != scope_verbs_.end() && first == active_focus) {
      eff_scope = first;
      if (prev_tokens.size() == 1U && !StartsWith(prefix, "-")) {
        for (const auto& sv : VerbsForScope(eff_scope)) {
          add_cand(sv, TokenColor::Command);
        }
        return res;
      }
      if (prev_tokens.size() >= 2U) {
        eff_verb = prev_tokens[1];
        sub_arg_offset = 2U;
      }
    } else if (first == "tap") {
      eff_scope = (active_focus == "pipe") ? "pipe" : "station";
      eff_verb = "tap";
      sub_arg_offset = 1U;
    } else if (first == "watch" && active_focus != "daq" && active_focus != "pipe") {
      eff_scope = "station";
      eff_verb = "watch";
      sub_arg_offset = 1U;
    } else {
      eff_verb = first;
      sub_arg_offset = 1U;
    }

    // Topic completions for `tap`, `tail-state`, `watch`, `gateway state|ws|sse|tap-ws`.
    if (eff_verb == "tap") {
      if (prev_tokens.size() == sub_arg_offset && !StartsWith(prefix, "-")) {
        for (const auto& t : tap_topics_) {
          add_cand(t, TokenColor::Domain);
        }
        for (const char* stg : {"raw_unpack", "pedestal", "cluster", "spacepoint", "track"}) {
          add_cand(stg, TokenColor::Domain);
        }
      }
      for (const char* fl :
           {"--max-hz", "--hz", "--count", "--wait-ms", "--duration-ms", "--out", "--json"}) {
        add_cand(fl, TokenColor::Flag);
      }
      return res;
    }

    if (eff_scope == "daq" && eff_verb == "tail-state") {
      if (!StartsWith(prefix, "-")) {
        for (const auto& t : state_topics_) {
          if (StartsWith(t, "state/daq") || StartsWith(t, "tap/daq")) {
            add_cand(t, TokenColor::Domain);
          }
        }
        add_cand("tap/daq/raw_diag", TokenColor::Domain);
      }
      for (const char* fl : {"--topic", "--count", "--wait-ms", "--json"}) {
        add_cand(fl, TokenColor::Flag);
      }
      return res;
    }

    if (eff_scope == "gateway" &&
        (eff_verb == "state" || eff_verb == "ws" || eff_verb == "sse" || eff_verb == "tap-ws")) {
      if (!StartsWith(prefix, "-")) {
        const auto& src = (eff_verb == "tap-ws") ? tap_topics_ : all_topics_;
        for (const auto& t : src) {
          add_cand(t, TokenColor::Domain);
        }
      }
      for (const char* fl :
           {"--url", "--token", "--topic", "--prefix", "--count", "--duration-ms", "--max-hz",
            "--json"}) {
        add_cand(fl, TokenColor::Flag);
      }
      return res;
    }

    if (eff_scope == "daq") {
      if (eff_verb == "configure") {
        for (const auto& fl : daq_schema_flags_) {
          add_cand(fl, TokenColor::Flag);
        }
      } else if (eff_verb == "prepare" || eff_verb == "connect" || eff_verb == "board-params") {
        for (const char* fl :
             {"--board-variant", "--board", "--usb-serial", "--usb-port-path", "--plugin",
              "--timeout-ms", "--json"}) {
          add_cand(fl, TokenColor::Flag);
        }
      } else if (eff_verb == "start-run" || eff_verb == "start") {
        for (const char* fl :
             {"--run-id", "--mode", "--run-type", "--trigger-layers", "--threshold-count",
              "--threshold-csv", "--mcap-dir", "--record-mcap", "--no-record-mcap",
              "--duration-s", "--comment", "--json"}) {
          add_cand(fl, TokenColor::Flag);
        }
      } else if (eff_verb == "set-thresholds") {
        for (const char* fl : {"--threshold-file", "--mode", "--k-sigma", "--json"}) {
          add_cand(fl, TokenColor::Flag);
        }
      } else if (eff_verb == "tap-raw") {
        for (const char* fl : {"--count", "--wait-ms", "--timeout-ms", "--pattern", "--json"}) {
          add_cand(fl, TokenColor::Flag);
        }
      } else if (eff_verb == "watch") {
        for (const char* fl : {"--interval-ms", "--once", "--restart-active", "--json"}) {
          add_cand(fl, TokenColor::Flag);
        }
      } else if (eff_verb == "recover") {
        for (const char* fl : {"--action", "--reason", "--json"}) {
          add_cand(fl, TokenColor::Flag);
        }
      } else {
        for (const char* fl : {"--reason", "--timeout-ms", "--json"}) {
          add_cand(fl, TokenColor::Flag);
        }
      }
      return res;
    }

    if (eff_scope == "pipe") {
      if (eff_verb == "topology") {
        add_cand("--raw", TokenColor::Flag);
      } else if (eff_verb == "reload" || eff_verb == "set") {
        add_cand("--persist", TokenColor::Flag);
      } else if (eff_verb == "watch") {
        for (const char* fl : {"--interval-ms", "--once", "--persist"}) {
          add_cand(fl, TokenColor::Flag);
        }
      } else if (eff_verb == "record") {
        for (const char* fl :
             {"--start", "--stop", "--list", "--out", "--format", "--id", "--max-frames"}) {
          add_cand(fl, TokenColor::Flag);
        }
      } else if (eff_verb == "reset-qc") {
        for (const char* fl : {"--reason", "--profile", "--preserve"}) {
          add_cand(fl, TokenColor::Flag);
        }
      }
      add_cand("--endpoint", TokenColor::Flag);
      add_cand("--json", TokenColor::Flag);
      return res;
    }

    if (eff_scope == "hv" && eff_verb == "set") {
      for (const char* fl :
           {"--channel", "--setpoint-v", "--enable", "--disable", "--ramp-up", "--ramp-down",
            "--current-limit-na", "--json"}) {
        add_cand(fl, TokenColor::Flag);
      }
      return res;
    }
    if (eff_scope == "lv" && eff_verb == "set") {
      for (const char* fl : {"--rail", "--enable", "--disable", "--json"}) {
        add_cand(fl, TokenColor::Flag);
      }
      return res;
    }
    if (eff_scope == "gas" && (eff_verb == "set" || eff_verb == "set-flow")) {
      for (const char* fl :
           {"--mode", "--flow-sccm", "--cycle-on-min", "--cycle-off-min", "--purge", "--json"}) {
        add_cand(fl, TokenColor::Flag);
      }
      return res;
    }
    if (eff_scope == "pose" && eff_verb == "tare") {
      for (const char* fl : {"--ref-roll", "--ref-pitch", "--ref-yaw", "--clear", "--json"}) {
        add_cand(fl, TokenColor::Flag);
      }
      return res;
    }

    add_cand("--json", TokenColor::Flag);
    add_cand("--help", TokenColor::Flag);
    return res;
  }

  [[nodiscard]] std::string Hint(std::string_view active_focus,
                                 std::string_view line_up_to_cursor) const {
    if (line_up_to_cursor.empty() || IsInsideUnquotedComment(line_up_to_cursor)) {
      return {};
    }
    const std::string trimmed = TrimAscii(line_up_to_cursor);
    const bool ends_with_space =
        !line_up_to_cursor.empty() &&
        (line_up_to_cursor.back() == ' ' || line_up_to_cursor.back() == '\t');

    if (!ends_with_space) {
      if (trimmed == "use") {
        return " <station|daq|pipe|hv|lv|gas|env|vibration|pose|gateway>";
      }
      if (trimmed == "lease") {
        return " <acquire|status|release> [--ttl 60]";
      }
      if (trimmed == "lease acquire") {
        return " [--ttl 60] [--holder <name>]";
      }
      if ((active_focus == "daq" && trimmed == "configure") || trimmed == "daq configure") {
        return " [--work-mode cosmic|baseline] [--trigger-layers 3] [--threshold-count 2]";
      }
      if ((active_focus == "daq" && trimmed == "start-run") || trimmed == "daq start-run") {
        return " [--run-id <id>] [--mode cosmic|baseline] [--no-record-mcap]";
      }
      if ((active_focus == "daq" && trimmed == "tap-raw") || trimmed == "daq tap-raw") {
        return " [--count 1] [--timeout-ms 4000] [--json]";
      }
      if ((active_focus == "daq" && trimmed == "tail-state") || trimmed == "daq tail-state") {
        return " [--topic state/daq/status] [--count N] [--wait-ms 5000]";
      }
      if (trimmed == "tap" || trimmed == "pipe tap") {
        return " <stage_id|tap/daq/raw_diag> [--max-hz 10] [--count 5]";
      }
      if ((active_focus == "pipe" && trimmed == "set") || trimmed == "pipe set") {
        return " <stage.param=value> [--persist]";
      }

      // Single-candidate inline suffix hint for partial token typing.
      const CompletionResult cr = Complete(active_focus, line_up_to_cursor);
      if (cr.candidates.size() == 1U && cr.replace_byte_offset < line_up_to_cursor.size()) {
        const std::string_view typed = line_up_to_cursor.substr(cr.replace_byte_offset);
        const std::string& cand = cr.candidates[0].replacement;
        if (cand.size() > typed.size() && StartsWith(cand, typed)) {
          return cand.substr(typed.size());
        }
      }
    }
    return {};
  }

  [[nodiscard]] std::vector<SyntaxSpan> Highlight(std::string_view active_focus,
                                                  std::string_view line) const {
    std::vector<SyntaxSpan> spans;
    if (line.empty()) {
      return spans;
    }

    std::size_t i = 0U;
    std::size_t tok_index = 0U;
    std::string first_tok;
    while (i < line.size()) {
      while (i < line.size() && (line[i] == ' ' || line[i] == '\t')) {
        ++i;
      }
      if (i >= line.size()) {
        break;
      }
      if (line[i] == '#') {
        spans.push_back({i, line.size() - i, TokenColor::Comment});
        break;
      }

      const std::size_t start = i;
      bool in_single = false;
      bool in_double = false;
      while (i < line.size()) {
        const char c = line[i];
        if (c == '\\' && !in_single && (i + 1U) < line.size()) {
          i += 2U;
          continue;
        }
        if (c == '\'' && !in_double) {
          in_single = !in_single;
          ++i;
          continue;
        }
        if (c == '"' && !in_single) {
          in_double = !in_double;
          ++i;
          continue;
        }
        if (!in_single && !in_double && (c == ' ' || c == '\t')) {
          break;
        }
        ++i;
      }

      const std::size_t len = i - start;
      const std::string_view raw_tok = line.substr(start, len);

      if (tok_index == 0U) {
        first_tok = std::string(raw_tok);
        const bool valid = IsValidFirstToken(active_focus, raw_tok);
        spans.push_back({start, len, valid ? TokenColor::Command : TokenColor::Error});
      } else if (StartsWith(raw_tok, "-")) {
        const auto eq = raw_tok.find('=');
        if (eq == std::string_view::npos) {
          spans.push_back({start, len, TokenColor::Flag});
        } else {
          spans.push_back({start, eq, TokenColor::Flag});
          if (eq + 1U < len) {
            spans.push_back({start + eq + 1U, len - eq - 1U, TokenColor::Value});
          }
        }
      } else if (raw_tok.find('=') != std::string_view::npos && raw_tok.front() != '"' &&
                 raw_tok.front() != '\'') {
        const auto eq = raw_tok.find('=');
        if (eq > 0U) {
          spans.push_back({start, eq, TokenColor::Flag});
        }
        spans.push_back({start + eq, len - eq, TokenColor::Value});
      } else if (StartsWith(raw_tok, "state/") || StartsWith(raw_tok, "event/") ||
                 StartsWith(raw_tok, "tap/") || StartsWith(raw_tok, "daq/") ||
                 !NormalizeShellFocusScope(raw_tok).empty()) {
        if (tok_index == 1U && scope_verbs_.find(first_tok) != scope_verbs_.end() &&
            IsBareVerbForFocus(first_tok, raw_tok)) {
          spans.push_back({start, len, TokenColor::Command});
        } else {
          spans.push_back({start, len, TokenColor::Domain});
        }
      } else if (tok_index == 1U &&
                 (first_tok == "lease" || scope_verbs_.find(first_tok) != scope_verbs_.end())) {
        spans.push_back({start, len, TokenColor::Command});
      } else if (LooksNumericOrBoolOrLiteral(raw_tok)) {
        spans.push_back({start, len, TokenColor::Value});
      }

      ++tok_index;
    }

    return spans;
  }

  [[nodiscard]] std::string LookupActionSummary(std::string_view verb) const {
    const auto it = action_summary_by_verb_.find(std::string(verb));
    return (it != action_summary_by_verb_.end()) ? it->second : std::string{};
  }

 private:
  static void DeduplicateVec(std::vector<std::string>& v) {
    std::unordered_set<std::string> seen;
    std::vector<std::string> out;
    out.reserve(v.size());
    for (auto& item : v) {
      if (!item.empty() && seen.insert(item).second) {
        out.push_back(std::move(item));
      }
    }
    v = std::move(out);
  }

  static std::vector<std::string> ServiceAliases(std::string_view short_svc) {
    if (short_svc == "InstrumentControlService") return {"instrument", "station"};
    if (short_svc == "DaqService") return {"daq"};
    if (short_svc == "PipelineService") return {"pipeline", "pipe"};
    if (short_svc == "ConfigService") return {"config"};
    if (short_svc == "HvService") return {"hv"};
    if (short_svc == "LvService") return {"lv"};
    if (short_svc == "GasService") return {"gas"};
    if (short_svc == "EnvService") return {"env", "env/internal", "env/external"};
    if (short_svc == "VibrationService") {
      return {"vibration", "vibration/internal", "vibration/external"};
    }
    if (short_svc == "PoseService") return {"pose"};
    if (short_svc == "RegimeService") return {"regime"};
    if (short_svc == "ReplayService") return {"replay"};
    if (short_svc == "ScenarioReplayService") return {"scenario_replay"};
    if (short_svc == "WorkbenchReplayService") return {"workbench_replay"};
    return {};
  }

  static bool IsInsideUnquotedComment(std::string_view s) noexcept {
    bool in_single = false;
    bool in_double = false;
    bool at_token_start = true;
    for (std::size_t i = 0U; i < s.size(); ++i) {
      const char c = s[i];
      if (c == '\\' && !in_single && (i + 1U) < s.size()) {
        at_token_start = false;
        ++i;
        continue;
      }
      if (c == '\'' && !in_double) {
        in_single = !in_single;
        at_token_start = false;
      } else if (c == '"' && !in_single) {
        in_double = !in_double;
        at_token_start = false;
      } else if (!in_single && !in_double) {
        if (c == '#' && at_token_start) {
          return true;
        }
        at_token_start = (c == ' ' || c == '\t');
      }
    }
    return false;
  }

  std::vector<ReflectedActionEntry> actions_{};
  std::vector<std::string> action_verbs_{};
  std::unordered_map<std::string, std::string> action_summary_by_verb_{};
  std::unordered_map<std::string, std::vector<std::string>> service_methods_{};
  std::vector<std::string> board_variants_{};
  std::vector<std::string> daq_schema_flags_{};
  std::vector<std::string> daq_schema_kv_keys_{};
  std::unordered_map<std::string, std::vector<std::string>> flag_enum_values_{};
  std::vector<std::string> state_topics_{};
  std::vector<std::string> tap_topics_{};
  std::vector<std::string> all_topics_{};
  std::unordered_map<std::string, std::vector<std::string>> scope_verbs_{};
  std::vector<std::string> top_level_cmds_{};
};

// ============================================================================
// Session Lease Manager (Acquire + Monotonic Background Renewal + Clean Release)
// ============================================================================

struct HeldLeaseEntry {
  std::string target{};  // "instrument", "daq", "hv", ...
  std::string endpoint{};
  std::string token{};
  std::string holder{};
  std::uint32_t ttl_s{60U};
  bool is_station_authority{false};
  bool maintenance_authority{false};
  bool manual_override{true};
  std::uint32_t consecutive_failures{0U};
  std::chrono::steady_clock::time_point next_renew_tp{};
};

class ShellLeaseManager {
 public:
  using LeaseLostCallback = std::function<void(const std::string& target,
                                               const std::string& reason)>;

  ShellLeaseManager(muon::backbone::BackboneContext& ctx,
                    int timeout_ms,
                    LeaseLostCallback on_lost)
      : ctx_(ctx),
        timeout_ms_(std::max(250, timeout_ms)),
        on_lost_(std::move(on_lost)),
        worker_([this]() { RenewalLoop(); }) {}

  ~ShellLeaseManager() {
    ShutdownAndReleaseAll();
  }

  ShellLeaseManager(const ShellLeaseManager&) = delete;
  ShellLeaseManager& operator=(const ShellLeaseManager&) = delete;

  static std::chrono::seconds ComputeRenewalInterval(std::uint32_t ttl_s) noexcept {
    if (ttl_s <= 5U) {
      return std::chrono::seconds(std::max<std::uint32_t>(1U, ttl_s / 2U));
    }
    return std::chrono::seconds(std::max<std::uint32_t>(5U, ttl_s / 3U));
  }

  [[nodiscard]] std::string HeldTokenForTarget(std::string_view target) const {
    if (target.empty()) {
      return {};
    }
    std::lock_guard<std::mutex> lk(mu_);
    const auto it = held_.find(std::string(target));
    return (it != held_.end()) ? it->second.token : std::string{};
  }

  [[nodiscard]] bool HasLeaseForTarget(std::string_view target) const {
    return !HeldTokenForTarget(target).empty();
  }

  [[nodiscard]] std::map<std::string, HeldLeaseEntry> SnapshotAll() const {
    std::lock_guard<std::mutex> lk(mu_);
    return held_;
  }

  int AcquireOrReclaim(const std::string& target,
                       const std::string& endpoint,
                       std::uint32_t ttl_s,
                       const std::string& holder,
                       bool manual_override,
                       bool maintenance_authority,
                       bool force_reclaim,
                       bool as_json) {
    const std::uint32_t eff_ttl = std::max<std::uint32_t>(3U, ttl_s);
    const std::string existing_tok = HeldTokenForTarget(target);
    muon::backbone::ControlClient rpc(ctx_, endpoint);
    muon::backbone::ControlCallOptions opts{};
    opts.timeout = std::chrono::milliseconds(timeout_ms_);
    opts.caller = "muonctl:shell";

    if (target == "instrument") {
      muon::v1::RequestAuthorityRequest req;
      if (force_reclaim) {
        req.set_kind(muon::v1::AUTHORITY_KIND_BREAK_GLASS);
        req.set_preempt_existing(true);
        opts.auth_source = "local_break_glass";
        opts.role = "break_glass";
      } else if (maintenance_authority) {
        req.set_kind(muon::v1::AUTHORITY_KIND_MAINTENANCE);
        opts.role = "engineer";
      } else {
        req.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
      }
      req.set_principal(holder);
      req.set_ttl_seconds(eff_ttl);
      if (!existing_tok.empty()) {
        req.set_authority_token(existing_tok);
      }
      req.set_reason("muonctl shell lease acquire");
      const auto res =
          rpc.call<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
              "instrument", "RequestAuthority", req, opts);
      rpc.stop();
      if (!res.status.ok) {
        PrintRpcError(res.status, as_json);
        return 1;
      }
      if (!res.reply.granted() || res.reply.authority_token().empty()) {
        if (as_json) {
          std::cout << Json{
              {"ok", false},
              {"target", target},
              {"granted", false},
              {"message", res.reply.message()},
          }.dump(2) << "\n";
        } else {
          std::cerr << "Lease rejected on station: " << res.reply.message() << "\n";
        }
        return 1;
      }
      HeldLeaseEntry entry{};
      entry.target = target;
      entry.endpoint = endpoint;
      entry.token = res.reply.authority_token();
      entry.holder = holder;
      entry.ttl_s = eff_ttl;
      entry.is_station_authority = true;
      entry.maintenance_authority = maintenance_authority;
      entry.manual_override = manual_override;
      entry.next_renew_tp = std::chrono::steady_clock::now() + ComputeRenewalInterval(eff_ttl);
      {
        std::lock_guard<std::mutex> lk(mu_);
        held_[target] = entry;
      }
      cv_.notify_all();
      if (as_json) {
        std::cout << Json{
            {"ok", true},
            {"target", target},
            {"held_by_shell", true},
            {"holder", holder},
            {"token", entry.token},
            {"ttl_seconds", eff_ttl},
            {"renew_interval_seconds", ComputeRenewalInterval(eff_ttl).count()},
        }.dump(2) << "\n";
      } else {
        std::cout << "ok target=station holder=" << holder
                  << " token=" << entry.token
                  << " ttl=" << eff_ttl << "s (auto-renew every "
                  << ComputeRenewalInterval(eff_ttl).count() << "s)\n";
      }
      return 0;
    }

    muon::v1::ManageLeaseRequest req;
    req.set_action(force_reclaim ? muon::v1::LEASE_ACTION_FORCE_RECLAIM
                                 : muon::v1::LEASE_ACTION_ACQUIRE);
    req.set_holder(holder);
    if (!existing_tok.empty()) {
      req.set_token(existing_tok);
    }
    req.set_ttl_seconds(eff_ttl);
    req.set_manual_override(manual_override);
    req.set_reason("muonctl shell lease acquire");
    const auto res = rpc.call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
        target, "ManageLease", req, opts);
    rpc.stop();
    if (!res.status.ok) {
      PrintRpcError(res.status, as_json);
      return 1;
    }
    if (!res.reply.ok() || res.reply.lease().token().empty()) {
      if (as_json) {
        std::cout << Json{
            {"ok", false},
            {"target", target},
            {"error_code", res.reply.error_code()},
            {"message", res.reply.message()},
            {"current_holder", res.reply.lease().holder()},
        }.dump(2) << "\n";
      } else {
        std::cerr << "rejected target=" << target
                  << " holder=" << res.reply.lease().holder()
                  << " error=" << res.reply.error_code()
                  << " message=\"" << res.reply.message() << "\"\n";
      }
      return 1;
    }

    HeldLeaseEntry entry{};
    entry.target = target;
    entry.endpoint = endpoint;
    entry.token = res.reply.lease().token();
    entry.holder = res.reply.lease().holder().empty() ? holder : res.reply.lease().holder();
    entry.ttl_s = eff_ttl;
    entry.is_station_authority = false;
    entry.manual_override = manual_override;
    entry.next_renew_tp = std::chrono::steady_clock::now() + ComputeRenewalInterval(eff_ttl);
    {
      std::lock_guard<std::mutex> lk(mu_);
      held_[target] = entry;
    }
    cv_.notify_all();
    if (as_json) {
      std::cout << Json{
          {"ok", true},
          {"target", target},
          {"held_by_shell", true},
          {"holder", entry.holder},
          {"token", entry.token},
          {"ttl_seconds", eff_ttl},
          {"renew_interval_seconds", ComputeRenewalInterval(eff_ttl).count()},
      }.dump(2) << "\n";
    } else {
      std::cout << "ok target=" << target
                << " holder=" << entry.holder
                << " token=" << entry.token
                << " ttl=" << eff_ttl << "s (auto-renew every "
                << ComputeRenewalInterval(eff_ttl).count() << "s)\n";
    }
    return 0;
  }

  int QueryStatus(const std::string& target, const std::string& endpoint, bool as_json) const {
    HeldLeaseEntry local_entry{};
    bool has_local = false;
    {
      std::lock_guard<std::mutex> lk(mu_);
      const auto it = held_.find(target);
      if (it != held_.end()) {
        has_local = true;
        local_entry = it->second;
      }
    }

    muon::backbone::ControlClient rpc(ctx_, endpoint);
    muon::backbone::ControlCallOptions opts{};
    opts.timeout = std::chrono::milliseconds(timeout_ms_);
    opts.caller = "muonctl:shell";

    if (target == "instrument") {
      muon::v1::GetStatusRequest req;
      req.set_request_id("muonctl-shell-lease-status");
      const auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
          "instrument", "GetStatus", req, opts);
      rpc.stop();
      if (!res.status.ok) {
        PrintRpcError(res.status, as_json);
        return 1;
      }
      if (as_json) {
        std::cout << Json{
            {"ok", true},
            {"target", "station"},
            {"held_by_shell", has_local},
            {"authority_kind", muon::v1::AuthorityKind_Name(res.reply.authority().kind())},
            {"principal", res.reply.authority().principal()},
            {"remaining_ttl_seconds", res.reply.authority().remaining_ttl_seconds()},
            {"token", has_local ? local_entry.token : ""},
        }.dump(2) << "\n";
      } else {
        std::cout << "target=station held_by_shell=" << (has_local ? "true" : "false")
                  << " authority=" << muon::v1::AuthorityKind_Name(res.reply.authority().kind())
                  << " principal=" << res.reply.authority().principal()
                  << " remaining_ttl=" << res.reply.authority().remaining_ttl_seconds() << "s\n";
      }
      return 0;
    }

    muon::v1::ManageLeaseRequest req;
    req.set_action(muon::v1::LEASE_ACTION_GET);
    const auto res = rpc.call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
        target, "ManageLease", req, opts);
    rpc.stop();
    if (!res.status.ok) {
      PrintRpcError(res.status, as_json);
      return 1;
    }
    const bool token_matches =
        has_local && !res.reply.lease().token().empty() &&
        res.reply.lease().token() == local_entry.token;
    if (as_json) {
      std::cout << Json{
          {"ok", res.reply.ok()},
          {"target", target},
          {"held_by_shell", has_local && (token_matches || res.reply.lease().holder() == local_entry.holder)},
          {"holder", res.reply.lease().holder()},
          {"token", has_local ? local_entry.token : res.reply.lease().token()},
          {"expires_mono_ns", res.reply.lease().expires_mono_ns()},
      }.dump(2) << "\n";
    } else {
      std::cout << "target=" << target
                << " held_by_shell=" << (has_local ? "true" : "false")
                << " holder=" << (res.reply.lease().holder().empty() ? "-" : res.reply.lease().holder())
                << " token=" << (has_local ? local_entry.token
                                           : (res.reply.lease().token().empty() ? "-" : res.reply.lease().token()))
                << "\n";
    }
    return 0;
  }

  int Release(const std::string& target, bool as_json) {
    HeldLeaseEntry removed{};
    bool had_local = false;
    {
      std::lock_guard<std::mutex> lk(mu_);
      const auto it = held_.find(target);
      if (it != held_.end()) {
        removed = it->second;
        had_local = true;
        held_.erase(it);
      }
    }
    cv_.notify_all();

    if (!had_local) {
      if (as_json) {
        std::cout << Json{{"ok", true}, {"target", target}, {"released", false},
                          {"message", "no lease held in this shell session"}}
                         .dump(2)
                  << "\n";
      } else {
        std::cout << "No active lease held in shell for target '" << target << "'\n";
      }
      return 0;
    }

    const bool ok = SendReleaseRpc(removed, as_json, /*quiet=*/false);
    return ok ? 0 : 1;
  }

  void ShutdownAndReleaseAll() {
    std::map<std::string, HeldLeaseEntry> to_release;
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (stopping_) {
        return;
      }
      stopping_ = true;
      to_release.swap(held_);
    }
    cv_.notify_all();
    if (worker_.joinable()) {
      worker_.join();
    }
    for (const auto& [target, entry] : to_release) {
      (void)target;
      (void)SendReleaseRpc(entry, /*as_json=*/false, /*quiet=*/true);
    }
  }

 private:
  static void PrintRpcError(const muon::backbone::ControlStatus& st, bool as_json) {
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

  bool SendReleaseRpc(const HeldLeaseEntry& entry, bool as_json, bool quiet) {
    muon::backbone::ControlClient rpc(ctx_, entry.endpoint);
    muon::backbone::ControlCallOptions opts{};
    opts.timeout = std::chrono::milliseconds(std::min(timeout_ms_, 1500));
    opts.caller = "muonctl:shell";
    opts.lease_token = entry.token;

    if (entry.is_station_authority) {
      if (entry.maintenance_authority) {
        opts.role = "engineer";
      }
      muon::v1::ReleaseAuthorityRequest req;
      req.set_authority_token(entry.token);
      req.set_reason("muonctl shell lease release");
      const auto res =
          rpc.call<muon::v1::ReleaseAuthorityRequest, muon::v1::ReleaseAuthorityResponse>(
              "instrument", "ReleaseAuthority", req, opts);
      rpc.stop();
      if (!quiet) {
        if (!res.status.ok) {
          PrintRpcError(res.status, as_json);
          return false;
        }
        if (as_json) {
          std::cout << Json{{"ok", res.reply.released()},
                            {"target", "station"},
                            {"released", res.reply.released()}}
                           .dump(2)
                    << "\n";
        } else {
          std::cout << (res.reply.released() ? "released" : "rejected") << " target=station\n";
        }
      }
      return res.status.ok && res.reply.released();
    }

    muon::v1::ManageLeaseRequest req;
    req.set_action(muon::v1::LEASE_ACTION_RELEASE);
    req.set_holder(entry.holder);
    req.set_token(entry.token);
    req.set_reason("muonctl shell lease release");
    const auto res = rpc.call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
        entry.target, "ManageLease", req, opts);
    rpc.stop();
    if (!quiet) {
      if (!res.status.ok) {
        PrintRpcError(res.status, as_json);
        return false;
      }
      if (as_json) {
        std::cout << Json{{"ok", res.reply.ok()},
                          {"target", entry.target},
                          {"released", res.reply.ok()},
                          {"message", res.reply.message()}}
                         .dump(2)
                  << "\n";
      } else {
        std::cout << (res.reply.ok() ? "released" : "rejected")
                  << " target=" << entry.target << "\n";
      }
    }
    return res.status.ok && res.reply.ok();
  }

  void RenewalLoop() {
    std::unique_lock<std::mutex> lk(mu_);
    while (!stopping_) {
      if (held_.empty()) {
        cv_.wait(lk, [this]() { return stopping_ || !held_.empty(); });
        continue;
      }

      auto earliest = std::chrono::steady_clock::time_point::max();
      for (const auto& [k, e] : held_) {
        (void)k;
        if (e.next_renew_tp < earliest) {
          earliest = e.next_renew_tp;
        }
      }

      if (std::chrono::steady_clock::now() < earliest) {
        cv_.wait_until(lk, earliest);
        continue;
      }

      const auto now = std::chrono::steady_clock::now();
      std::vector<HeldLeaseEntry> due;
      for (const auto& [k, e] : held_) {
        (void)k;
        if (e.next_renew_tp <= now) {
          due.push_back(e);
        }
      }
      lk.unlock();

      std::vector<std::pair<std::string, std::string>> lost_notifications;
      for (const auto& entry : due) {
        bool rejected = false;
        bool transport_fail = false;
        std::string fail_reason;

        muon::backbone::ControlClient rpc(ctx_, entry.endpoint);
        muon::backbone::ControlCallOptions opts{};
        opts.timeout = std::chrono::milliseconds(std::min(timeout_ms_, 2000));
        opts.caller = "muonctl:shell:heartbeat";
        opts.lease_token = entry.token;

        if (entry.is_station_authority) {
          if (entry.maintenance_authority) {
            opts.role = "engineer";
          }
          muon::v1::RequestAuthorityRequest req;
          req.set_kind(entry.maintenance_authority ? muon::v1::AUTHORITY_KIND_MAINTENANCE
                                                   : muon::v1::AUTHORITY_KIND_OPERATOR);
          req.set_principal(entry.holder);
          req.set_ttl_seconds(entry.ttl_s);
          req.set_authority_token(entry.token);
          req.set_reason("muonctl shell lease heartbeat");
          const auto res =
              rpc.call<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
                  "instrument", "RequestAuthority", req, opts);
          if (!res.status.ok) {
            if (res.status.status >= 400 && res.status.status < 500) {
              rejected = true;
            } else {
              transport_fail = true;
            }
            fail_reason = res.status.detail;
          } else if (!res.reply.granted()) {
            rejected = true;
            fail_reason = res.reply.message();
          }
        } else {
          muon::v1::ManageLeaseRequest req;
          req.set_action(muon::v1::LEASE_ACTION_RENEW);
          req.set_holder(entry.holder);
          req.set_token(entry.token);
          req.set_ttl_seconds(entry.ttl_s);
          req.set_manual_override(entry.manual_override);
          req.set_reason("muonctl shell lease heartbeat");
          const auto res = rpc.call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
              entry.target, "ManageLease", req, opts);
          if (!res.status.ok) {
            if (res.status.status >= 400 && res.status.status < 500) {
              rejected = true;
            } else {
              transport_fail = true;
            }
            fail_reason = res.status.detail;
          } else if (!res.reply.ok()) {
            rejected = true;
            fail_reason = res.reply.message();
          }
        }
        rpc.stop();

        std::lock_guard<std::mutex> ulk(mu_);
        if (stopping_) {
          break;
        }
        const auto it = held_.find(entry.target);
        if (it == held_.end() || it->second.token != entry.token) {
          continue;
        }
        if (rejected || (transport_fail && ++it->second.consecutive_failures >= 2U)) {
          held_.erase(it);
          lost_notifications.emplace_back(
              entry.target,
              fail_reason.empty() ? "lease expired or preempted" : fail_reason);
        } else if (transport_fail) {
          it->second.next_renew_tp =
              std::chrono::steady_clock::now() + std::chrono::seconds(2);
        } else {
          it->second.consecutive_failures = 0U;
          it->second.next_renew_tp =
              std::chrono::steady_clock::now() + ComputeRenewalInterval(it->second.ttl_s);
        }
      }

      for (const auto& [target, reason] : lost_notifications) {
        if (on_lost_) {
          on_lost_(target, reason);
        }
      }

      lk.lock();
    }
  }

  muon::backbone::BackboneContext& ctx_;
  int timeout_ms_{2000};
  LeaseLostCallback on_lost_{};
  mutable std::mutex mu_;
  std::condition_variable cv_;
  bool stopping_{false};
  std::map<std::string, HeldLeaseEntry> held_{};
  std::thread worker_;
};

// ============================================================================
// Live Background StateBus Tracker & Async Fault/Alarm Notifier
// ============================================================================

class ShellStateMonitor {
 public:
  using AsyncEventCallback = std::function<void(bool prompt_changed,
                                                const std::string& async_notice)>;

  ShellStateMonitor(muon::backbone::BackboneContext& ctx,
                    const MuonctlResolvedTopology& topo,
                    bool enabled,
                    AsyncEventCallback on_event)
      : ctx_(ctx), enabled_(enabled), on_event_(std::move(on_event)) {
    // Seed initial default states.
    focus_states_["daq"] = "offline";
    focus_states_["station"] = "offline";
    focus_states_["conditions"] = "offline";
    focus_states_["pipe"] = "offline";
    focus_states_["gateway"] = "ready";

    if (!enabled_) {
      return;
    }

    std::vector<std::string> endpoints;
    auto add_ep = [&](const std::string& ep) {
      if (ep.empty() || ep == "none") {
        return;
      }
      if (std::find(endpoints.begin(), endpoints.end(), ep) == endpoints.end()) {
        endpoints.push_back(ep);
      }
    };

    const char* raw_ipc_dir = std::getenv("MUON_IPC_DIR");
    const bool has_ipc_dir = (raw_ipc_dir != nullptr && raw_ipc_dir[0] != '\0');
    if (has_ipc_dir) {
      add_ep(topo.daq_state);
      add_ep(topo.station_state);
      add_ep(topo.pipe_state);
      std::error_code ec;
      if (fs::is_directory(raw_ipc_dir, ec)) {
        for (const auto& entry : fs::directory_iterator(raw_ipc_dir, ec)) {
          const std::string fname = entry.path().filename().string();
          if (fname.size() > 10U &&
              fname.compare(fname.size() - 10U, 10U, ".state.ipc") == 0) {
            add_ep("ipc://" + entry.path().string());
          }
        }
      }
    } else {
      for (const auto& ep : {topo.daq_state, topo.station_state, topo.pipe_state, topo.replay_state}) {
        if (IsEndpointLikelyReachable(ep) || topo.global_state_override_active) {
          add_ep(ep);
        }
      }
      for (const auto& ep : topo.all_state_endpoints) {
        if (IsEndpointLikelyReachable(ep)) {
          add_ep(ep);
        }
      }
    }

    for (const auto& ep : endpoints) {
      auto sub = std::make_unique<muon::backbone::StateSubscriber>(ctx_, ep);
      sub->subscribe("state/");
      sub->subscribe("event/");
      sub->set_handler([this](std::string_view topic, std::string_view payload) {
        OnMessage(topic, payload);
      });
      subs_.push_back(std::move(sub));
    }
  }

  ~ShellStateMonitor() {
    Stop();
  }

  ShellStateMonitor(const ShellStateMonitor&) = delete;
  ShellStateMonitor& operator=(const ShellStateMonitor&) = delete;

  void Start() {
    for (auto& s : subs_) {
      s->start();
    }
  }

  void Stop() {
    for (auto& s : subs_) {
      s->stop();
    }
    subs_.clear();
  }

  void WaitInitialLvc(std::string_view focus, std::chrono::milliseconds max_wait) {
    if (!enabled_ || subs_.empty()) {
      return;
    }
    const std::string key(focus);
    std::unique_lock<std::mutex> lk(mu_);
    (void)lvc_cv_.wait_for(lk, max_wait, [&]() {
      return received_topics_.find(key) != received_topics_.end();
    });
  }

  [[nodiscard]] std::string StateForFocus(std::string_view focus) const {
    std::lock_guard<std::mutex> lk(mu_);
    const auto it = focus_states_.find(std::string(focus));
    if (it != focus_states_.end() && !it->second.empty()) {
      return it->second;
    }
    return "offline";
  }

  [[nodiscard]] std::map<std::string, std::string> SnapshotStates() const {
    std::lock_guard<std::mutex> lk(mu_);
    return focus_states_;
  }

  void UpdateFocusStateDirect(std::string_view focus, std::string state) {
    std::lock_guard<std::mutex> lk(mu_);
    focus_states_[std::string(focus)] = std::move(state);
  }

 private:
  struct TopicAlarmTracker {
    muon::v1::Health prev_health{muon::v1::HEALTH_UNSPECIFIED};
    std::string prev_fault_substate{"none"};
    std::set<std::string> active_alarm_keys{};
  };

  void OnMessage(std::string_view topic, std::string_view payload) {
    bool state_changed = false;
    std::vector<std::string> notices;

    {
      std::lock_guard<std::mutex> lk(mu_);
      const std::string ts = FormatShortTimestampNow();

      auto check_alarms_and_health =
          [&](const std::string& scope_key,
              muon::v1::Health health,
              std::string_view fault_substate,
              const google::protobuf::RepeatedPtrField<muon::v1::AlarmRecord>& alarms,
              std::string_view extra_detail = {}) {
            auto& tr = trackers_[std::string(topic)];
            const bool health_fault_edge =
                (health == muon::v1::HEALTH_FAULT && tr.prev_health != muon::v1::HEALTH_FAULT);
            const bool substate_edge =
                (!fault_substate.empty() && fault_substate != "none" &&
                 fault_substate != tr.prev_fault_substate);
            tr.prev_health = health;
            if (!fault_substate.empty()) {
              tr.prev_fault_substate = std::string(fault_substate);
            }

            std::set<std::string> next_keys;
            bool emitted_alarm_record = false;
            for (const auto& a : alarms) {
              const std::string key =
                  !a.alarm_id().empty() ? a.alarm_id() : (a.code() + ":" + a.message());
              if (key.empty()) {
                continue;
              }
              next_keys.insert(key);
              if (tr.active_alarm_keys.find(key) == tr.active_alarm_keys.end()) {
                const char* tag =
                    (a.severity() == muon::v1::HEALTH_FAULT || health == muon::v1::HEALTH_FAULT)
                        ? "[FAULT]"
                        : "[ALARM]";
                std::ostringstream oss;
                oss << tag << " " << ts << " " << scope_key;
                if (!a.code().empty()) {
                  oss << " (" << a.code() << ")";
                }
                if (!a.message().empty()) {
                  oss << ": " << a.message();
                }
                oss << "\n";
                notices.push_back(oss.str());
                emitted_alarm_record = true;
              }
            }
            tr.active_alarm_keys = std::move(next_keys);

            if ((health_fault_edge || substate_edge) && !emitted_alarm_record) {
              std::ostringstream oss;
              oss << "[FAULT] " << ts << " " << scope_key << ": health=fault";
              if (!fault_substate.empty() && fault_substate != "none") {
                oss << " fault_substate=" << fault_substate;
              }
              if (!extra_detail.empty()) {
                oss << " (" << extra_detail << ")";
              }
              oss << "\n";
              notices.push_back(oss.str());
            }
          };

      auto set_focus_state = [&](const std::string& scope, const std::string& next_st) {
        received_topics_.insert(scope);
        auto& cur = focus_states_[scope];
        if (cur != next_st) {
          cur = next_st;
          state_changed = true;
        }
      };

      if (topic == "state/daq/status" ||
          (StartsWith(topic, "state/daq/") && topic.size() > 17U &&
           topic.substr(topic.size() - 7U) == "/status")) {
        muon::v1::DaqStatus m;
        if (muon::backbone::StateSubscriber::parse_proto(payload, m)) {
          const std::string st_name = DaqStateName(m.state());
          const std::string fs_name = DaqFaultSubstateName(m.fault_substate());
          set_focus_state("daq", st_name);
          check_alarms_and_health("daq", m.health(), fs_name, m.alarms(), st_name);
        }
      } else if (topic == "state/instrument/status") {
        muon::v1::InstrumentStatus m;
        if (muon::backbone::StateSubscriber::parse_proto(payload, m)) {
          const std::string st_name = InstrumentStateLabel(m);
          set_focus_state("station", st_name);
          set_focus_state("conditions",
                          m.conditions_status().probation_state().empty()
                              ? st_name
                              : ToLowerAscii(m.conditions_status().probation_state()));
          check_alarms_and_health("station", m.health(),
                                  m.fault().latched() ? "latched" : "none",
                                  m.alarms(), m.fault().detail());
        }
      } else if (topic == "state/instrument/alarms") {
        muon::v1::AlarmRecord a;
        if (muon::backbone::StateSubscriber::parse_proto(payload, a)) {
          const std::string key =
              !a.alarm_id().empty() ? a.alarm_id() : (a.code() + ":" + a.message());
          auto& tr = trackers_[std::string(topic)];
          if (!key.empty() && tr.active_alarm_keys.insert(key).second) {
            const char* tag = (a.severity() == muon::v1::HEALTH_FAULT) ? "[FAULT]" : "[ALARM]";
            notices.push_back(std::string(tag) + " " + ts + " station (" + a.code() +
                              "): " + a.message() + "\n");
          }
        }
      } else if (topic == "state/pipeline/metrics") {
        muon::v1::PipelineMetricsSnapshot m;
        if (muon::backbone::StateSubscriber::parse_proto(payload, m)) {
          const std::string st =
              (!m.run_id().empty() || m.event_rate_hz() > 0.0) ? "running" : "idle";
          set_focus_state("pipe", st);
        }
      } else if (topic == "state/domain/hv/status") {
        muon::v1::HvStatus m;
        if (muon::backbone::StateSubscriber::parse_proto(payload, m)) {
          set_focus_state("hv", HealthLabel(m.health()));
          check_alarms_and_health("hv", m.health(), "none", m.alarms());
        }
      } else if (topic == "state/domain/lv/status") {
        muon::v1::LvStatus m;
        if (muon::backbone::StateSubscriber::parse_proto(payload, m)) {
          set_focus_state("lv", HealthLabel(m.health()));
          check_alarms_and_health("lv", m.health(), "none", m.alarms());
        }
      } else if (topic == "state/domain/gas/status") {
        muon::v1::GasStatus m;
        if (muon::backbone::StateSubscriber::parse_proto(payload, m)) {
          set_focus_state("gas", HealthLabel(m.health()));
          check_alarms_and_health("gas", m.health(), "none", m.alarms());
        }
      } else if (StartsWith(topic, "state/domain/env/")) {
        muon::v1::EnvStatus m;
        if (muon::backbone::StateSubscriber::parse_proto(payload, m)) {
          const std::string scope =
              (topic.find("/external/") != std::string_view::npos) ? "env/external" : "env/internal";
          set_focus_state(scope, HealthLabel(m.health()));
          set_focus_state("env", HealthLabel(m.health()));
          check_alarms_and_health(scope, m.health(), "none", m.alarms());
        }
      } else if (StartsWith(topic, "state/domain/vibration/")) {
        muon::v1::VibrationStatus m;
        if (muon::backbone::StateSubscriber::parse_proto(payload, m)) {
          const std::string scope =
              (topic.find("/external/") != std::string_view::npos) ? "vibration/external"
                                                                   : "vibration/internal";
          set_focus_state(scope, HealthLabel(m.health()));
          set_focus_state("vibration", HealthLabel(m.health()));
          check_alarms_and_health(scope, m.health(), "none", m.alarms());
        }
      } else if (topic == "state/domain/pose/status") {
        muon::v1::PoseStatus m;
        if (muon::backbone::StateSubscriber::parse_proto(payload, m)) {
          set_focus_state("pose", HealthLabel(m.health()));
          check_alarms_and_health("pose", m.health(), "none", m.alarms());
        }
      } else if (topic == "state/regime/status") {
        muon::v1::RegimeStatus m;
        if (muon::backbone::StateSubscriber::parse_proto(payload, m)) {
          set_focus_state("regime",
                          m.state().regime_label().empty() ? HealthLabel(m.health())
                                                           : m.state().regime_label());
        }
      } else if (topic == "event/instrument/lifecycle") {
        const auto j = Json::parse(payload, nullptr, false);
        if (j.is_object()) {
          const std::string sev = ToLowerAscii(j.value("severity", ""));
          const std::string typ = ToLowerAscii(j.value("type", ""));
          const std::string src = j.value("source", "instrument");
          const std::string msg = j.value("message", "");
          const bool is_fault =
              (sev == "fault" || sev == "critical" || sev == "error" ||
               typ.find("fault") != std::string::npos ||
               typ.find("interlock") != std::string::npos);
          const bool is_alarm =
              is_fault || sev == "alarm" || sev == "warn" || sev == "warning" ||
              typ.find("alarm") != std::string::npos;
          if (is_alarm) {
            const char* tag = is_fault ? "[FAULT]" : "[ALARM]";
            notices.push_back(std::string(tag) + " " + ts + " " + src + " (" +
                              j.value("type", "lifecycle") + "): " + msg + "\n");
          }
        }
      } else if (topic == "event/instrument/journal") {
        muon::v1::JournalEntry je;
        if (muon::backbone::StateSubscriber::parse_proto(payload, je)) {
          if (je.kind() == muon::v1::JOURNAL_ENTRY_KIND_ALARM_EVENT && je.has_alarm()) {
            const char* tag =
                (je.alarm().severity() == muon::v1::HEALTH_FAULT) ? "[FAULT]" : "[ALARM]";
            notices.push_back(std::string(tag) + " " + ts + " journal (" + je.alarm().code() +
                              "): " + je.alarm().message() + "\n");
          } else if (je.has_transition() &&
                     (je.transition().next_lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT ||
                      je.transition().next_safety() == muon::v1::SAFETY_STATE_INTERLOCKED)) {
            notices.push_back("[FAULT] " + ts + " station transition: " + je.summary() + "\n");
          }
        }
      }
    }

    lvc_cv_.notify_all();

    if (on_event_ && (state_changed || !notices.empty())) {
      std::string combined;
      for (const auto& n : notices) {
        combined += n;
      }
      on_event_(state_changed, combined);
    }
  }

  muon::backbone::BackboneContext& ctx_;
  bool enabled_{true};
  AsyncEventCallback on_event_{};
  mutable std::mutex mu_;
  std::condition_variable lvc_cv_;
  std::map<std::string, std::string> focus_states_{};
  std::unordered_set<std::string> received_topics_{};
  std::unordered_map<std::string, TopicAlarmTracker> trackers_{};
  std::vector<std::unique_ptr<muon::backbone::StateSubscriber>> subs_{};
};

}  // namespace

// ============================================================================
// Public Helpers
// ============================================================================

std::string ResolveDefaultShellHistoryPath() {
  if (const char* env_h = std::getenv("MUON_SHELL_HISTORY");
      env_h != nullptr && env_h[0] != '\0') {
    return std::string(env_h);
  }
  if (const char* xdg = std::getenv("XDG_STATE_HOME"); xdg != nullptr && xdg[0] != '\0') {
    return (fs::path(xdg) / "muon" / "muonctl_history").string();
  }
  if (const char* home = std::getenv("HOME"); home != nullptr && home[0] != '\0') {
    return (fs::path(home) / ".local" / "state" / "muon" / "muonctl_history").string();
  }
  if (struct passwd* pw = ::getpwuid(::geteuid());
      pw != nullptr && pw->pw_dir != nullptr && pw->pw_dir[0] != '\0') {
    return (fs::path(pw->pw_dir) / ".local" / "state" / "muon" / "muonctl_history").string();
  }
  return "/tmp/muon-" + std::to_string(static_cast<unsigned long>(::geteuid())) +
         "/muonctl_history";
}

std::string NormalizeShellFocusScope(std::string_view raw_scope) {
  const std::string low = ToLowerAscii(TrimAscii(raw_scope));
  if (low == "station" || low == "instrument" || low == "coordinator") {
    return "station";
  }
  if (low == "daq") {
    return "daq";
  }
  if (low == "pipe" || low == "pipeline" || low == "dqm") {
    return "pipe";
  }
  if (low == "hv" || low == "lv" || low == "gas" || low == "env" ||
      low == "vibration" || low == "pose" || low == "regime" ||
      low == "conditions" || low == "gateway") {
    return low;
  }
  if (low == "env/internal" || low == "env_internal" || low == "env-internal") {
    return "env/internal";
  }
  if (low == "env/external" || low == "env_external" || low == "env-external") {
    return "env/external";
  }
  if (low == "vibration/internal" || low == "vib_internal" || low == "vibration_internal" ||
      low == "vibration-internal") {
    return "vibration/internal";
  }
  if (low == "vibration/external" || low == "vib_external" || low == "vibration_external" ||
      low == "vibration-external") {
    return "vibration/external";
  }
  return {};
}

std::string DetectAutoFocusScope(const MuonctlEndpointOverrides& overrides,
                                 const MuonctlResolvedTopology& topo) {
  const char* raw_ipc = std::getenv("MUON_IPC_DIR");
  if (raw_ipc != nullptr && raw_ipc[0] != '\0') {
    std::string ipc_dir(raw_ipc);
    while (ipc_dir.size() > 1U && ipc_dir.back() == '/') {
      ipc_dir.pop_back();
    }
    auto has_sock = [&](std::string_view fname) noexcept {
      const std::string full = ipc_dir + "/" + std::string(fname);
      return ::access(full.c_str(), F_OK) == 0;
    };

    if (has_sock("muon-station.control.ipc")) {
      return "station";
    }
    if (has_sock("muon-daq.control.ipc")) {
      return "daq";
    }
    if (has_sock("muon-pipe.control.ipc")) {
      return "pipe";
    }

    static constexpr std::array<std::pair<std::string_view, std::string_view>, 11> kDomSocks = {{
        {"muon-hv.control.ipc", "hv"},
        {"muon-lv.control.ipc", "lv"},
        {"muon-gas.control.ipc", "gas"},
        {"muon-env.control.ipc", "env"},
        {"muon-env-internal.control.ipc", "env/internal"},
        {"muon-env-external.control.ipc", "env/external"},
        {"muon-vibration.control.ipc", "vibration"},
        {"muon-vibration-internal.control.ipc", "vibration/internal"},
        {"muon-vibration-external.control.ipc", "vibration/external"},
        {"muon-pose.control.ipc", "pose"},
        {"muon-regime.control.ipc", "regime"},
    }};
    std::string matched_dom;
    int dom_count = 0;
    for (const auto& [sock_name, scope_name] : kDomSocks) {
      if (has_sock(sock_name)) {
        matched_dom = std::string(scope_name);
        ++dom_count;
      }
    }
    if (dom_count == 1) {
      return matched_dom;
    }
    return "station";
  }

  // Fallback to explicit CLI endpoint overrides when MUON_IPC_DIR is unset.
  if (overrides.has_daq_rpc && !overrides.has_station_rpc) {
    return "daq";
  }
  if (overrides.has_pipe_rpc && !overrides.has_station_rpc && !overrides.has_daq_rpc) {
    return "pipe";
  }
  if (!IsEndpointLikelyReachable(topo.station_rpc)) {
    if (IsEndpointLikelyReachable(topo.daq_rpc)) {
      return "daq";
    }
    if (IsEndpointLikelyReachable(topo.pipe_rpc)) {
      return "pipe";
    }
  }
  return "station";
}

bool TokenizeShellLine(std::string_view line,
                       std::vector<std::string>& tokens_out,
                       std::string& error_out) {
  tokens_out.clear();
  error_out.clear();

  std::size_t i = 0U;
  while (i < line.size()) {
    while (i < line.size() && (line[i] == ' ' || line[i] == '\t')) {
      ++i;
    }
    if (i >= line.size() || line[i] == '#') {
      break;
    }

    std::string cur;
    bool in_single = false;
    bool in_double = false;
    while (i < line.size()) {
      const char c = line[i];
      if (in_single) {
        if (c == '\'') {
          in_single = false;
        } else {
          cur.push_back(c);
        }
        ++i;
      } else if (in_double) {
        if (c == '"') {
          in_double = false;
          ++i;
        } else if (c == '\\') {
          if (i + 1U >= line.size()) {
            error_out = "trailing backslash inside double quotes";
            return false;
          }
          const char next = line[i + 1U];
          if (next == '"' || next == '\\' || next == '$' || next == '`') {
            cur.push_back(next);
          } else {
            cur.push_back('\\');
            cur.push_back(next);
          }
          i += 2U;
        } else {
          cur.push_back(c);
          ++i;
        }
      } else {
        if (c == ' ' || c == '\t') {
          break;
        }
        if (c == '\'') {
          in_single = true;
          ++i;
        } else if (c == '"') {
          in_double = true;
          ++i;
        } else if (c == '\\') {
          if (i + 1U >= line.size()) {
            error_out = "trailing backslash at end of line";
            return false;
          }
          cur.push_back(line[i + 1U]);
          i += 2U;
        } else {
          cur.push_back(c);
          ++i;
        }
      }
    }

    if (in_single) {
      error_out = "unterminated single-quoted string";
      return false;
    }
    if (in_double) {
      error_out = "unterminated double-quoted string";
      return false;
    }

    tokens_out.push_back(std::move(cur));
  }

  return true;
}

// ============================================================================
// Main Interactive / Batch REPL Engine
// ============================================================================

int RunMuonctlShell(const MuonctlShellOptions& options,
                    MuonctlDispatchFn dispatch_fn,
                    IShellLineEditor* custom_editor) {
  ScopedShellSigintGuard sigint_guard;

  MuonctlResolvedTopology topo{};
  std::string topo_err;
  if (!ResolveMuonctlEndpoints(options.endpoint_overrides, topo, topo_err)) {
    std::cerr << "Topology error: " << topo_err << "\n";
    return 1;
  }

  std::string active_focus;
  if (!options.focus.empty()) {
    active_focus = NormalizeShellFocusScope(options.focus);
    if (active_focus.empty()) {
      std::cerr << "Invalid --focus '" << options.focus
                << "' (expected station|daq|pipe|hv|lv|gas|env|env/internal|env/external|"
                   "vibration|vibration/internal|vibration/external|pose|regime|conditions|gateway)\n";
      return 2;
    }
  } else {
    active_focus = DetectAutoFocusScope(options.endpoint_overrides, topo);
  }

  std::unique_ptr<IShellLineEditor> owned_editor;
  IShellLineEditor* editor = custom_editor;
  if (editor == nullptr) {
    owned_editor = MakeReplxxLineEditor();
    editor = owned_editor.get();
  }

  const bool use_script_file = !options.script_file.empty();
  std::ifstream script_ifs;
  if (use_script_file) {
    script_ifs.open(options.script_file);
    if (!script_ifs.is_open()) {
      std::cerr << "Cannot open --script file: " << options.script_file << "\n";
      return 1;
    }
  }

  const bool interactive_tty =
      !use_script_file && (::isatty(STDIN_FILENO) != 0) && (::isatty(STDOUT_FILENO) != 0);

  const std::string history_path =
      options.no_history ? std::string{}
                         : (!options.history_file.empty() ? options.history_file
                                                          : ResolveDefaultShellHistoryPath());
  if (!history_path.empty() && !use_script_file) {
    (void)editor->load_history(history_path, 500U);
  }

  auto is_inproc = [](std::string_view ep) noexcept { return StartsWith(ep, "inproc://"); };
  muon::backbone::BackboneContext shell_ctx(is_inproc(topo.station_rpc) ? 0 : 1);

  std::mutex prompt_mu;
  std::atomic<bool> at_prompt{false};

  std::unique_ptr<ShellLeaseManager> lease_mgr;
  std::unique_ptr<ShellStateMonitor> state_mon;

  auto build_prompt_locked = [&]() -> std::string {
    std::string st = state_mon ? state_mon->StateForFocus(active_focus) : std::string{"offline"};
    if (active_focus == "gateway") {
      st = (options.has_gateway_url || std::getenv("MUON_GATEWAY_URL") != nullptr)
               ? "remote"
               : "local";
    }
    const std::string lease_target = LeaseTargetForScope(active_focus, topo);
    const bool has_lease =
        !lease_target.empty() && lease_mgr && lease_mgr->HasLeaseForTarget(lease_target);
    std::string p = "muon[" + active_focus;
    if (!st.empty()) {
      p += ":" + st;
    }
    if (has_lease) {
      p += "|lease:held";
    }
    p += "]> ";
    return p;
  };

  lease_mgr = std::make_unique<ShellLeaseManager>(
      shell_ctx,
      options.timeout_ms,
      [&](const std::string& lost_target, const std::string& reason) {
        std::string new_prompt;
        {
          std::lock_guard<std::mutex> lk(prompt_mu);
          new_prompt = build_prompt_locked();
        }
        if (interactive_tty && at_prompt.load(std::memory_order_acquire)) {
          (void)editor->set_prompt_async(new_prompt);
          (void)editor->print_async("[LEASE] " + FormatShortTimestampNow() + " " + lost_target +
                                    " lease lost/preempted: " + reason + "\n");
        }
      });

  state_mon = std::make_unique<ShellStateMonitor>(
      shell_ctx,
      topo,
      !options.no_async_events,
      [&](bool prompt_changed, const std::string& async_notice) {
        std::string new_prompt;
        {
          std::lock_guard<std::mutex> lk(prompt_mu);
          if (prompt_changed || !async_notice.empty()) {
            new_prompt = build_prompt_locked();
          }
        }
        if (interactive_tty && at_prompt.load(std::memory_order_acquire)) {
          if (!new_prompt.empty()) {
            (void)editor->set_prompt_async(new_prompt);
          }
          if (!async_notice.empty()) {
            (void)editor->print_async(async_notice);
          }
        }
      });
  // Start StateSubscriber threads only AFTER `lease_mgr` and `state_mon` unique_ptrs are assigned.
  state_mon->Start();

  // Give local StateBus LVC up to 80 ms to populate initial focus state before first prompt.
  state_mon->WaitInitialLvc(active_focus, std::chrono::milliseconds(80));

  ShellCompletionCatalog completion_catalog;
  editor->set_completer([&](std::string_view input) {
    std::string focus_copy;
    {
      std::lock_guard<std::mutex> lk(prompt_mu);
      focus_copy = active_focus;
    }
    return completion_catalog.Complete(focus_copy, input);
  });
  editor->set_hinter([&](std::string_view input) {
    std::string focus_copy;
    {
      std::lock_guard<std::mutex> lk(prompt_mu);
      focus_copy = active_focus;
    }
    return completion_catalog.Hint(focus_copy, input);
  });
  editor->set_highlighter([&](std::string_view input) {
    std::string focus_copy;
    {
      std::lock_guard<std::mutex> lk(prompt_mu);
      focus_copy = active_focus;
    }
    return completion_catalog.Highlight(focus_copy, input);
  });

  auto print_endpoints = [&](bool json_out) {
    const char* raw_ipc = std::getenv("MUON_IPC_DIR");
    const char* raw_gw = std::getenv("MUON_GATEWAY_URL");
    const std::string eff_gw =
        options.has_gateway_url ? options.gateway_url : (raw_gw != nullptr ? raw_gw : "");
    const auto states = state_mon->SnapshotStates();
    const auto leases = lease_mgr->SnapshotAll();

    if (json_out) {
      Json leases_json = Json::object();
      for (const auto& [k, e] : leases) {
        leases_json[k] = {
            {"holder", e.holder},
            {"token", e.token},
            {"ttl_seconds", e.ttl_s},
            {"endpoint", e.endpoint},
        };
      }
      std::cout << Json{
          {"active_focus", active_focus},
          {"muon_ipc_dir", raw_ipc != nullptr ? raw_ipc : ""},
          {"gateway_url", eff_gw},
          {"topology_path", topo.topology_path},
          {"endpoints",
           {
               {"station_control", topo.station_rpc},
               {"station_state", topo.station_state},
               {"daq_control", topo.daq_rpc},
               {"daq_state", topo.daq_state},
               {"pipe_control", topo.pipe_rpc},
               {"pipe_state", topo.pipe_state},
               {"regime_control", topo.regime_rpc},
               {"replay_control", topo.replay_rpc},
           }},
          {"cached_states", states},
          {"held_leases", std::move(leases_json)},
      }.dump(2) << "\n";
      return;
    }

    std::cout << "Active Focus    : " << active_focus << " (state="
              << state_mon->StateForFocus(active_focus) << ")\n"
              << "MUON_IPC_DIR    : " << (raw_ipc != nullptr ? raw_ipc : "(unset)") << "\n"
              << "MUON_GATEWAY_URL: " << (eff_gw.empty() ? "(unset)" : eff_gw) << "\n"
              << "Station Control : " << topo.station_rpc << "\n"
              << "Station State   : " << topo.station_state << "\n"
              << "DAQ Control     : " << topo.daq_rpc << "\n"
              << "DAQ State       : " << topo.daq_state << "\n"
              << "Pipe Control    : " << topo.pipe_rpc << "\n"
              << "Pipe State      : " << topo.pipe_state << "\n";
    if (leases.empty()) {
      std::cout << "Held Leases     : (none)\n";
    } else {
      for (const auto& [target, entry] : leases) {
        std::cout << "Held Lease [" << target << "]: holder=" << entry.holder
                  << " ttl=" << entry.ttl_s << "s token=" << entry.token << "\n";
      }
    }
  };

  auto print_help = [&](const std::vector<std::string>& args) {
    if (args.size() >= 2U) {
      const std::string& target_cmd = args[1];
      if (target_cmd == "use") {
        std::cout << "use [<scope>] — Switch active focus scope ("
                  << "station, daq, pipe, hv, lv, gas, env, env/internal, env/external, "
                     "vibration, vibration/internal, vibration/external, pose, regime, "
                     "conditions, gateway).\n";
        return;
      }
      if (target_cmd == "lease") {
        std::cout << "lease <acquire|status|release|force-reclaim> [--ttl <sec>] [--holder <name>]"
                     " [--target <scope>] [--manual-override] [--maintenance] [--json]\n"
                  << "  Acquires and background-renews a live ControlBus lease or station authority"
                     " token, auto-injecting it into commands in this REPL session.\n";
        return;
      }
      const std::string action_sum = completion_catalog.LookupActionSummary(target_cmd);
      if (!action_sum.empty()) {
        std::cout << target_cmd << " — " << action_sum << "\n";
        return;
      }
      // Delegate detailed CLI11 subcommand `--help` to re-entrant muonctl!
      std::vector<std::string> help_args;
      if (completion_catalog.IsBareVerbForFocus(active_focus, target_cmd) &&
          active_focus != "station") {
        const std::string base_scope =
            StartsWith(active_focus, "env/") ? "env"
            : (StartsWith(active_focus, "vibration/") ? "vibration" : active_focus);
        help_args = {base_scope, target_cmd, "--help"};
      } else {
        help_args = {target_cmd, "--help"};
      }
      (void)dispatch_fn(help_args, {});
      return;
    }

    std::cout << "muonctl shell — Conversational Muon Three-Bus REPL (focus: " << active_focus
              << ")\n"
              << "Session built-ins:\n"
              << "  use [<scope>]                 Switch active focus scope (or list scopes)\n"
              << "  lease <acquire|status|release> [--ttl 60] [--holder <name>] [--target <scope>]\n"
              << "  endpoints | env [--json]      Show ControlBus/StateBus/Gateway URIs & leases\n"
              << "  help [<cmd>] | ?              Contextual help & compiled schema summary\n"
              << "  history | clear | quit | exit\n\n"
              << "Bare commands in current focus [" << active_focus << "]:\n  ";
    const auto& verbs = completion_catalog.VerbsForScope(active_focus);
    for (std::size_t idx = 0U; idx < verbs.size(); ++idx) {
      if (idx > 0U) {
        std::cout << ", ";
      }
      std::cout << verbs[idx];
    }
    std::cout << "\n";
    if (active_focus == "daq") {
      std::cout << "Registered BoardVariantRegistry variants: ";
      const auto& bvs = completion_catalog.board_variants();
      for (std::size_t idx = 0U; idx < bvs.size(); ++idx) {
        if (idx > 0U) std::cout << ", ";
        std::cout << bvs[idx];
      }
      std::cout << "\n";
    }
    std::cout << "Cross-scope commands always available: station, daq, pipe, gateway, conditions,"
                 " hv, lv, gas, env, vibration, pose, regime, actions, tap, watch, hw, config, rpc\n";
  };

  auto prepend_inherited_top_flags = [&](std::vector<std::string>& out_args,
                                         const std::vector<std::string>& user_args) {
    const auto& ov = options.endpoint_overrides;
    if (!ov.explicit_topology_path.empty() && !HasFlag(user_args, "--topology")) {
      out_args.push_back("--topology");
      out_args.push_back(ov.explicit_topology_path);
    }
    if (ov.has_station_rpc && !HasFlag(user_args, "--station-control") &&
        !HasFlag(user_args, "--station-rpc")) {
      out_args.push_back("--station-control");
      out_args.push_back(ov.station_rpc);
    }
    if (ov.has_rpc_override && !HasFlag(user_args, "--control-endpoint")) {
      out_args.push_back("--control-endpoint");
      out_args.push_back(ov.rpc_override);
    }
    if (ov.has_station_state && !HasFlag(user_args, "--station-state")) {
      out_args.push_back("--station-state");
      out_args.push_back(ov.station_state);
    }
    if (ov.has_state_sub_override && !HasFlag(user_args, "--state-sub")) {
      out_args.push_back("--state-sub");
      out_args.push_back(ov.state_sub_override);
    }
    if (ov.has_daq_rpc && !HasFlag(user_args, "--daq-control") &&
        !HasFlag(user_args, "--daq-rpc")) {
      out_args.push_back("--daq-control");
      out_args.push_back(ov.daq_rpc);
    }
    if (ov.has_pipe_rpc && !HasFlag(user_args, "--pipe-control") &&
        !HasFlag(user_args, "--pipe-rpc")) {
      out_args.push_back("--pipe-control");
      out_args.push_back(ov.pipe_rpc);
    }
    if (ov.has_pipe_state && !HasFlag(user_args, "--pipe-state")) {
      out_args.push_back("--pipe-state");
      out_args.push_back(ov.pipe_state);
    }
    if (ov.has_regime_rpc && !HasFlag(user_args, "--regime-control")) {
      out_args.push_back("--regime-control");
      out_args.push_back(ov.regime_rpc);
    }
    if (ov.has_replay_rpc && !HasFlag(user_args, "--replay-control")) {
      out_args.push_back("--replay-control");
      out_args.push_back(ov.replay_rpc);
    }
    if (options.has_gateway_url && !HasFlag(user_args, "--url") && !HasFlag(user_args, "-u")) {
      out_args.push_back("--url");
      out_args.push_back(options.gateway_url);
    }
    if (options.has_gateway_token && !HasFlag(user_args, "--token") &&
        !HasFlag(user_args, "--control-token")) {
      out_args.push_back("--token");
      out_args.push_back(options.gateway_token);
    }
    if (options.has_timeout_ms && !HasFlag(user_args, "--timeout-ms")) {
      out_args.push_back("--timeout-ms");
      out_args.push_back(std::to_string(options.timeout_ms));
    }
    if (options.as_json && !HasFlag(user_args, "--json")) {
      out_args.push_back("--json");
    }
  };

  int last_rc = 0;

  for (;;) {
    ReadResult rr{};
    if (use_script_file) {
      std::string sline;
      if (!std::getline(script_ifs, sline)) {
        rr.status = ReadStatus::Eof;
      } else {
        if (!sline.empty() && sline.back() == '\r') {
          sline.pop_back();
        }
        rr.status = ReadStatus::Line;
        rr.line = std::move(sline);
      }
    } else {
      std::string prompt;
      {
        std::lock_guard<std::mutex> lk(prompt_mu);
        prompt = build_prompt_locked();
      }
      at_prompt.store(true, std::memory_order_release);
      rr = editor->read_line(prompt);
      at_prompt.store(false, std::memory_order_release);
    }

    if (rr.status == ReadStatus::Interrupted) {
      // Ctrl-C at prompt cancels only the partially typed line and keeps shell + lease alive.
      continue;
    }
    if (rr.status == ReadStatus::Eof) {
      break;
    }

    const std::string trimmed_raw = TrimAscii(rr.line);
    if (trimmed_raw.empty()) {
      continue;
    }
    if (!use_script_file && !options.no_history) {
      editor->add_history(trimmed_raw);
    }

    std::vector<std::string> tokens;
    std::string parse_err;
    if (!TokenizeShellLine(rr.line, tokens, parse_err)) {
      std::cerr << "Parse error: " << parse_err << "\n";
      last_rc = 2;
      continue;
    }
    if (tokens.empty()) {
      // Comment-only line (e.g. `# 中文注释`).
      continue;
    }

    const std::string& cmd = tokens[0];

    // 1. Built-in REPL exit
    if (cmd == "quit" || cmd == "exit") {
      last_rc = 0;
      break;
    }

    // 2. Built-in `clear`
    if (cmd == "clear") {
      editor->clear_screen();
      last_rc = 0;
      continue;
    }

    // 3. Built-in `history`
    if (cmd == "history") {
      const auto entries = editor->history_entries();
      for (std::size_t idx = 0U; idx < entries.size(); ++idx) {
        std::cout << std::setw(4) << (idx + 1U) << "  " << entries[idx] << "\n";
      }
      last_rc = 0;
      continue;
    }

    // 4. Built-in `use [<scope>]`
    if (cmd == "use") {
      if (tokens.size() == 1U) {
        std::cout << "Active focus: " << active_focus << " (state="
                  << state_mon->StateForFocus(active_focus) << ")\nAvailable scopes: ";
        for (std::size_t idx = 0U; idx < kValidFocusScopes.size(); ++idx) {
          if (idx > 0U) std::cout << ", ";
          std::cout << kValidFocusScopes[idx];
        }
        std::cout << "\n";
        last_rc = 0;
        continue;
      }
      if (tokens.size() > 2U) {
        std::cerr << "Usage: use [<scope>]\n";
        last_rc = 2;
        continue;
      }
      const std::string next_focus = NormalizeShellFocusScope(tokens[1]);
      if (next_focus.empty()) {
        std::cerr << "Unknown scope '" << tokens[1] << "' (run 'use' to list valid scopes)\n";
        last_rc = 2;
        continue;
      }
      {
        std::lock_guard<std::mutex> lk(prompt_mu);
        active_focus = next_focus;
      }
      last_rc = 0;
      continue;
    }

    // 5. Built-in `endpoints` / `env`
    if (cmd == "endpoints" || cmd == "env") {
      const bool json_out = options.as_json || HasFlag(tokens, "--json");
      print_endpoints(json_out);
      last_rc = 0;
      continue;
    }

    // 6. Built-in `help` / `?`
    if (cmd == "help" || cmd == "?") {
      print_help(tokens);
      last_rc = 0;
      continue;
    }

    // 7. Built-in `lease`
    if (cmd == "lease") {
      std::string op = "status";
      std::uint32_t ttl_s = 60U;
      std::string holder = "muonctl:" + CurrentLocalUsername();
      std::string target_arg;
      bool manual_override = true;
      bool maintenance_auth = false;
      bool json_out = options.as_json;

      CLI::App lapp{"lease - Manage active session ControlBus lease / station authority", "lease"};
      lapp.add_option("op", op, "acquire | status | release | renew | force-reclaim");
      lapp.add_option("--ttl", ttl_s, "Lease TTL in seconds (default 60)");
      lapp.add_option("--holder,--owner,--principal", holder, "Lease holder identity");
      lapp.add_option("--target", target_arg, "Override target scope (daq|station|hv|...)");
      lapp.add_flag("--manual-override,!--no-manual-override", manual_override,
                    "Request manual override lease");
      lapp.add_flag("--maintenance", maintenance_auth,
                    "Acquire station AUTHORITY_KIND_MAINTENANCE");
      lapp.add_flag("--json", json_out, "Output structured JSON");

      std::vector<const char*> ptrs;
      ptrs.reserve(tokens.size() + 1U);
      for (const auto& t : tokens) ptrs.push_back(t.c_str());
      ptrs.push_back(nullptr);
      bool parse_ok = true;
      try {
        lapp.parse(static_cast<int>(tokens.size()), ptrs.data());
      } catch (const CLI::ParseError& e) {
        last_rc = lapp.exit(e);
        parse_ok = false;
      }
      if (!parse_ok) {
        continue;
      }

      const std::string scope_for_lease = target_arg.empty() ? active_focus : target_arg;
      const std::string target_svc = LeaseTargetForScope(scope_for_lease, topo);
      if (target_svc.empty()) {
        std::cerr << "Scope '" << scope_for_lease
                  << "' does not manage a domain lease (switch focus via 'use daq' or pass "
                     "'--target daq|station|hv|lv|gas|env|vibration|pose|regime')\n";
        last_rc = 2;
        continue;
      }
      const std::string target_ep =
          (target_svc == "instrument") ? topo.station_rpc : topo.RpcForService(target_svc);

      if (op == "acquire" || op == "renew" || op == "force-reclaim" || op == "reclaim") {
        const bool reclaim = (op == "force-reclaim" || op == "reclaim");
        last_rc = lease_mgr->AcquireOrReclaim(target_svc, target_ep, ttl_s, holder,
                                              manual_override, maintenance_auth, reclaim,
                                              json_out);
      } else if (op == "release") {
        last_rc = lease_mgr->Release(target_svc, json_out);
      } else if (op == "status" || op == "get") {
        last_rc = lease_mgr->QueryStatus(target_svc, target_ep, json_out);
      } else {
        std::cerr << "Unknown lease action '" << op
                  << "' (expected acquire | status | release | force-reclaim)\n";
        last_rc = 2;
      }
      continue;
    }

    // 8. Re-entrant Command Dispatch into `muonctl`
    std::vector<std::string> routed_tokens;
    std::string effective_domain_scope = active_focus;

    if (cmd == "station") {
      // Explicit `station <verb> ...` from any focus dispatches top-level station verb.
      effective_domain_scope = "station";
      if (tokens.size() == 1U) {
        routed_tokens.push_back("status");
      } else {
        routed_tokens.assign(tokens.begin() + 1, tokens.end());
      }
    } else if (completion_catalog.IsBareVerbForFocus(active_focus, cmd) &&
               active_focus != "station") {
      if (active_focus == "daq") {
        routed_tokens.push_back("daq");
        const std::string daq_tok = lease_mgr->HeldTokenForTarget("daq");
        if (!daq_tok.empty() && !HasExplicitLeaseFlag(tokens)) {
          routed_tokens.push_back("--lease-token");
          routed_tokens.push_back(daq_tok);
        }
        routed_tokens.insert(routed_tokens.end(), tokens.begin(), tokens.end());
      } else if (active_focus == "pipe" || active_focus == "gateway" ||
                 active_focus == "conditions" || active_focus == "hv" ||
                 active_focus == "lv" || active_focus == "gas" ||
                 active_focus == "pose" || active_focus == "regime") {
        routed_tokens.push_back(active_focus);
        routed_tokens.insert(routed_tokens.end(), tokens.begin(), tokens.end());
      } else if (active_focus == "env" || StartsWith(active_focus, "env/")) {
        routed_tokens.push_back("env");
        routed_tokens.insert(routed_tokens.end(), tokens.begin(), tokens.end());
        if (active_focus != "env" && !HasFlag(tokens, "--zone")) {
          routed_tokens.push_back("--zone");
          routed_tokens.push_back(active_focus);
        }
      } else if (active_focus == "vibration" || StartsWith(active_focus, "vibration/")) {
        routed_tokens.push_back("vibration");
        routed_tokens.insert(routed_tokens.end(), tokens.begin(), tokens.end());
        if (active_focus != "vibration" && !HasFlag(tokens, "--zone")) {
          routed_tokens.push_back("--zone");
          routed_tokens.push_back(active_focus);
        }
      } else {
        routed_tokens = tokens;
      }
    } else {
      // Explicit top-level command (`daq ...`, `pipe ...`, `gateway ...`, `actions ...`, `hv ...`)
      effective_domain_scope = NormalizeShellFocusScope(cmd);
      if (effective_domain_scope.empty()) {
        effective_domain_scope = "station";
      }
      if (cmd == "daq") {
        routed_tokens.push_back("daq");
        const std::string daq_tok = lease_mgr->HeldTokenForTarget("daq");
        if (!daq_tok.empty() && !HasExplicitLeaseFlag(tokens)) {
          routed_tokens.push_back("--lease-token");
          routed_tokens.push_back(daq_tok);
        }
        routed_tokens.insert(routed_tokens.end(), tokens.begin() + 1, tokens.end());
      } else {
        routed_tokens = tokens;
      }
    }

    // Inject held domain lease `--lease-token <tok>` into mutating slow-control / conditions verbs
    // whenever not already provided by the user.
    if (!routed_tokens.empty() && routed_tokens[0] != "daq" &&
        !HasExplicitLeaseFlag(routed_tokens)) {
      const std::string& top = routed_tokens[0];
      const std::string sub = (routed_tokens.size() >= 2U) ? routed_tokens[1] : std::string{};
      auto append_lease_if_held = [&](std::string_view lease_svc) {
        const std::string tok = lease_mgr->HeldTokenForTarget(lease_svc);
        if (!tok.empty()) {
          routed_tokens.push_back("--lease-token");
          routed_tokens.push_back(tok);
        }
      };

      if ((top == "hv" && (sub == "set" || sub == "clear-trip" || sub == "ramp-all-off")) ||
          top == "hv-set" || top == "hv-clear-trip" || top == "hv-ramp-all-off") {
        append_lease_if_held("hv");
      } else if ((top == "lv" && (sub == "set" || sub == "all-off")) ||
                 top == "lv-set" || top == "lv-all-off") {
        append_lease_if_held("lv");
      } else if ((top == "gas" && (sub == "set" || sub == "set-flow" || sub == "stop-flow")) ||
                 top == "gas-set" || top == "gas-set-flow" || top == "gas-stop-flow") {
        append_lease_if_held("gas");
      } else if ((top == "vibration" && sub == "ack-shock") || top == "vib-ack-shock") {
        std::string vib_svc = LeaseTargetForScope(active_focus, topo);
        if (!StartsWith(vib_svc, "vibration")) {
          vib_svc = LeaseTargetForScope("vibration", topo);
        }
        append_lease_if_held(vib_svc);
      } else if ((top == "pose" && sub == "tare") || top == "pose-tare") {
        append_lease_if_held("pose");
      } else if ((top == "conditions" && (sub == "apply" || sub == "rollback")) ||
                 top == "fault-reset") {
        append_lease_if_held("instrument");
      }
    }

    std::vector<std::string> full_args;
    prepend_inherited_top_flags(full_args, routed_tokens);
    full_args.insert(full_args.end(), routed_tokens.begin(), routed_tokens.end());

    const std::string station_auth_tok = lease_mgr->HeldTokenForTarget("instrument");

    ScopedShellSigintGuard::ReassertNonRestartSigint();
    last_rc = dispatch_fn(full_args, station_auth_tok);
    ScopedShellSigintGuard::ReassertNonRestartSigint();
    std::cout << std::flush;
    std::cerr << std::flush;
  }

  state_mon->Stop();
  lease_mgr->ShutdownAndReleaseAll();

  if (!history_path.empty() && !use_script_file) {
    (void)editor->save_history(history_path);
  }

  shell_ctx.shutdown();
  return last_rc;
}

}  // namespace muon::instrument::cli
