#pragma once

#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "muon/component/types.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/component.pb.h"
#include "muon/v1/instrument_control.pb.h"

namespace muon::instrument_core {

/// Returns current UNIX wall-clock nanoseconds (UTC).
[[nodiscard]] inline std::int64_t NowUtcNs() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

/// Returns monotonic steady-clock nanoseconds.
[[nodiscard]] inline std::uint64_t NowMonoNs() noexcept {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

/// Populates a contracts Timestamp message.
[[nodiscard]] inline muon::v1::Timestamp MakeTimestampProto(
    std::int64_t utc_ns = 0,
    std::uint64_t mono_ns = 0) {
  muon::v1::Timestamp ts;
  ts.set_utc_ns(static_cast<std::uint64_t>(utc_ns > 0 ? utc_ns : NowUtcNs()));
  ts.set_mono_ns(mono_ns > 0U ? mono_ns : NowMonoNs());
  return ts;
}

/// True iff the DAQ state string represents a transitional 9-state lifecycle phase
/// ("initializing", "configuring", "starting", or "stopping").
[[nodiscard]] inline bool IsDaqTransitionalState(std::string_view state) noexcept {
  return state == "initializing" || state == "configuring" || state == "starting" ||
         state == "stopping" || state == "DAQ_STATE_INITIALIZING" ||
         state == "DAQ_STATE_CONFIGURING" || state == "DAQ_STATE_STARTING" ||
         state == "DAQ_STATE_STOPPING";
}

/// True iff `reason` contains an active gas-domain hazard indicator requiring gas inlet
/// preemption on SAFE_STANDBY (`TD-QUAL-22`): `gas_overpressure` (including
/// `gas_overpressure_inlet_closed`), `gas_pressure_sensor_nan`, `gas_underpressure`,
/// `gas_leak`, `gas_fault`, or a token-bounded `gas:` prefix (case-insensitive).
/// Non-gas hazards (`hv_*`, `env_*`, `vibration_*`), staleness (`required_*_stale`),
/// and generic station `SafetyPreempt(SAFE_STANDBY)` return `false` so continuous
/// Micromegas chamber purge/flush flow remains active during standby.
[[nodiscard]] inline bool ShouldPreemptGasOnSafeStandby(std::string_view reason) noexcept {
  if (reason.empty()) {
    return false;
  }
  auto ascii_lower = [](char c) noexcept -> char {
    return (c >= 'A' && c <= 'Z') ? static_cast<char>(c - 'A' + 'a') : c;
  };
  auto is_ascii_alnum = [](char c) noexcept -> bool {
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9');
  };
  auto match_at = [&](std::size_t pos, std::string_view needle) noexcept -> bool {
    if (pos + needle.size() > reason.size()) {
      return false;
    }
    for (std::size_t i = 0U; i < needle.size(); ++i) {
      if (ascii_lower(reason[pos + i]) != needle[i]) {
        return false;
      }
    }
    return true;
  };

  static constexpr std::string_view kGasHazardTokens[] = {
      "gas_overpressure",
      "gas_pressure_sensor_nan",
      "gas_underpressure",
      "gas_leak",
      "gas_fault",
  };

  for (std::size_t i = 0U; i < reason.size(); ++i) {
    if (ascii_lower(reason[i]) != 'g') {
      continue;
    }
    const bool non_alnum_prev = (i == 0U) || !is_ascii_alnum(reason[i - 1U]);
    if (!non_alnum_prev) {
      continue;
    }
    for (std::string_view tok : kGasHazardTokens) {
      if (match_at(i, tok)) {
        return true;
      }
    }
    const bool strict_tok_start =
        (i == 0U) || (!is_ascii_alnum(reason[i - 1U]) && reason[i - 1U] != '_');
    if (strict_tok_start && match_at(i, "gas:")) {
      return true;
    }
  }
  return false;
}

/// Converts a Muon::Component Diagnostic to protobuf muon::v1::Diagnostic.
[[nodiscard]] inline muon::v1::Diagnostic ToProtoDiagnostic(
    const muon::component::Diagnostic& d) {
  muon::v1::Diagnostic out;
  switch (d.severity) {
    case muon::component::DiagnosticSeverity::kInfo:
      out.set_severity(muon::v1::DIAGNOSTIC_SEVERITY_INFO);
      break;
    case muon::component::DiagnosticSeverity::kWarning:
      out.set_severity(muon::v1::DIAGNOSTIC_SEVERITY_WARNING);
      break;
    case muon::component::DiagnosticSeverity::kError:
      out.set_severity(muon::v1::DIAGNOSTIC_SEVERITY_ERROR);
      break;
    default:
      out.set_severity(muon::v1::DIAGNOSTIC_SEVERITY_UNSPECIFIED);
      break;
  }
  out.set_code(d.code);
  out.set_component_id(d.subject_id);
  out.set_field_path(d.field_path);
  out.set_message(d.message);
  return out;
}

/// Converts a Muon::Component ParamSchemaSpec to protobuf muon::v1::ParamSchema.
[[nodiscard]] inline muon::v1::ParamSchema ToProtoParamSchema(
    const muon::component::ParamSchemaSpec& spec) {
  muon::v1::ParamSchema out;
  out.set_schema_json(spec.json_schema);
  out.set_default_json(spec.defaults_json);
  out.set_default_toml(spec.default_toml);
  out.set_ui_schema_json(spec.ui_schema_json);
  return out;
}

/// Converts ComponentKind to protobuf ComponentKind.
[[nodiscard]] inline muon::v1::ComponentKind ToProtoComponentKind(
    muon::component::ComponentKind kind) noexcept {
  switch (kind) {
    case muon::component::ComponentKind::kPipelineStage:
      return muon::v1::COMPONENT_KIND_PIPELINE_STAGE;
    case muon::component::ComponentKind::kRecipeStep:
      return muon::v1::COMPONENT_KIND_RECIPE_STEP;
    case muon::component::ComponentKind::kPolicyPlugin:
      return muon::v1::COMPONENT_KIND_POLICY_PLUGIN;
    case muon::component::ComponentKind::kHalDriver:
      return muon::v1::COMPONENT_KIND_HAL_DRIVER;
    case muon::component::ComponentKind::kBoardAdapter:
      return muon::v1::COMPONENT_KIND_BOARD_ADAPTER;
    case muon::component::ComponentKind::kConditionType:
      return muon::v1::COMPONENT_KIND_CONDITION_TYPE;
    case muon::component::ComponentKind::kConditionDerivation:
      return muon::v1::COMPONENT_KIND_CONDITION_DERIVATION;
    case muon::component::ComponentKind::kAcceptanceModel:
      return muon::v1::COMPONENT_KIND_ACCEPTANCE_MODEL;
    case muon::component::ComponentKind::kDomainBackend:
      return muon::v1::COMPONENT_KIND_DOMAIN_BACKEND;
    default:
      return muon::v1::COMPONENT_KIND_UNSPECIFIED;
  }
}

/// Converts ComponentMeta to protobuf ComponentDescriptor.
[[nodiscard]] inline muon::v1::ComponentDescriptor ToProtoComponentDescriptor(
    const muon::component::ComponentMeta& meta,
    std::string_view category = {}) {
  muon::v1::ComponentDescriptor out;
  out.set_type_name(meta.type_id);
  out.set_kind(ToProtoComponentKind(meta.kind));
  out.set_category(!category.empty() ? std::string(category) : meta.category);
  out.set_description(meta.description);
  for (const auto& port : meta.ports) {
    auto* pp = out.add_ports();
    pp->set_port_name(port.port_name);
    pp->set_type_name(port.type_name);
    pp->set_direction(port.direction);
    pp->set_required(port.required);
  }
  *out.mutable_param_schema() = ToProtoParamSchema(meta.param_schema);
  auto* pi = out.mutable_plugin_info();
  pi->set_abi_version(meta.abi_version);
  pi->set_core_version(!meta.core_version.empty() ? meta.core_version : meta.version);
  pi->set_kind(ToProtoComponentKind(meta.kind));
  pi->set_plugin_id(!meta.plugin_id.empty() ? meta.plugin_id : meta.type_id);
  pi->set_is_dynamic_plugin(meta.is_dynamic_plugin);
  return out;
}

struct CoreIdentity {
  std::string instance_id{"muon-instrument-01"};
  std::string station_id{"default-station"};
  std::string campaign_id{"camp-001"};
  std::string role{"full"};
  std::string git_sha{};
};

struct ActiveHazardInfo {
  std::string key{};
  std::string detail{};
  bool hard_shutdown{false};
  bool bypassable{false};
};

struct BypassInfo {
  bool active{false};
  std::string reason{};
  std::string issued_by{};
  double remaining_seconds{0.0};
  std::vector<std::string> scopes{};
};

struct DomainLeaseInfo {
  bool ok{false};
  std::string domain{};
  std::string holder{};
  std::string token{};
  std::uint32_t ttl_seconds{30};
  bool active{false};
  bool locked_by_other{false};
  std::string error_code{};
  std::string message{};
};

struct ShutdownOptions {
  bool stop_daq_even_if_unowned{false};
  std::uint32_t quiesce_timeout_ms{3000};
};

struct ControlActionOutcome {
  bool ok{false};
  int status_code{200};
  std::string error_code{};
  muon::v1::ErrorCode code{muon::v1::ERROR_CODE_UNSPECIFIED};
  std::string message{};
  std::string hint{};
  std::string authority_token{};
  std::string result_json{};
  muon::v1::InstrumentStatus status{};
  bool has_transition{false};
  muon::v1::TransitionRecord transition{};
};

/// Dual notification emitted by InstrumentCore (live journal entry + legacy CloudEvent string tuple).
struct CoreEventNotification {
  std::string legacy_event_type{};
  std::string severity{"info"};
  std::string message{};
  std::string data_json{"{}"};
  bool emit_legacy_cloud_event{true};
};

/// Live calibration/canary/feedback telemetry owned and exposed by InstrumentCore.
struct CoreCalibrationTelemetry {
  std::uint64_t threshold_epoch_id{0};
  std::string hardware_threshold_policy{"frozen"};
  std::string active_threshold_file{};
  std::string active_threshold_sha256{};
  std::string lkg_threshold_file{};
  std::string lkg_threshold_sha256{};
  std::string last_baseline_run_id{};
  std::string last_baseline_sha256{};
  std::string last_error{};
  std::uint64_t baselines_completed{0};
  std::uint64_t baselines_deferred_excavating{0};
  std::uint64_t canaries_passed{0};
  std::uint64_t canaries_failed{0};
  std::uint64_t rollbacks_executed{0};
  std::uint64_t safety_preemptions_executed{0};
  std::uint64_t hot_strips_masked_runtime{0};
  bool feedback_blanked{false};
  double feedback_ewma_rate_hz{0.0};
  double feedback_cusum_pos{0.0};
  double feedback_cusum_neg{0.0};
  bool feedback_slow_drift_flagged{false};
  std::uint64_t feedback_blank_epochs{0};
  double latest_trigger_rate_1s_hz{0.0};
  double latest_trigger_rate_10s_hz{0.0};
};

}  // namespace muon::instrument_core
