#include "muon/domains/domain_backend.hh"
#include "psb_session_internal.hh"

#include <psb/enums.h>
#include <psb/psb_board.h>
#include <psb/types_si.h>

#include <algorithm>
#include <cmath>
#include <set>
#include <sstream>
#include <utility>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <nlohmann/json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::domains {

namespace {

using Json = nlohmann::json;

std::shared_ptr<BoardSessionRegistry> EnsureBoardRegistry(const BackendBuildContext& ctx) {
  if (ctx.board_sessions != nullptr) {
    return ctx.board_sessions;
  }
  return std::make_shared<BoardSessionRegistry>(ctx.device_map, ctx.sim_bus, ctx.sim_buses_by_id);
}

// ============================================================================
// 1. PsbHvBackend ("psb_hv"): N-boards-to-1-domain HV channel aggregation
// ============================================================================

class PsbHvBackend final : public IHvBackend {
 public:
  struct MappedHvChannel {
    std::string channel_id;
    std::string role{"mesh"};
    std::string board_id;
    int hw_channel{0};
    muon::v1::HvPolarity configured_polarity{muon::v1::HV_POLARITY_UNSPECIFIED};
  };

  static std::unique_ptr<PsbHvBackend> Create(const BackendBuildContext& ctx,
                                              std::string& error_out) {
    Json p = Json::parse(ctx.params_json.empty() ? "{}" : ctx.params_json, nullptr, false);
    if (!p.is_object()) {
      error_out = "psb_hv params must be a JSON object";
      return nullptr;
    }

    std::vector<MappedHvChannel> mapped;
    if (p.contains("channels") && p["channels"].is_array() && !p["channels"].empty()) {
      std::set<std::string> seen_ids;
      for (const auto& cj : p["channels"]) {
        if (!cj.is_object() || !cj.contains("id") || !cj["id"].is_string() ||
            !cj.contains("board") || !cj["board"].is_string() || !cj.contains("ch") ||
            !cj["ch"].is_number_integer()) {
          error_out = "psb_hv channels[] entries require string 'id', string 'board', int 'ch'";
          return nullptr;
        }
        MappedHvChannel mc{};
        mc.channel_id = cj["id"].get<std::string>();
        mc.role = cj.value("role", std::string{"mesh"});
        mc.board_id = cj["board"].get<std::string>();
        mc.hw_channel = cj["ch"].get<int>();
        if (mc.channel_id.empty() || mc.board_id.empty() || mc.hw_channel < 0) {
          error_out = "psb_hv channel entry has invalid id/board/ch";
          return nullptr;
        }
        if (!seen_ids.insert(mc.channel_id).second) {
          error_out = "psb_hv duplicate logical channel_id '" + mc.channel_id + "'";
          return nullptr;
        }
        const std::string pol = cj.value("polarity", std::string{});
        if (pol == "negative") {
          mc.configured_polarity = muon::v1::HV_POLARITY_NEGATIVE;
        } else if (pol == "positive") {
          mc.configured_polarity = muon::v1::HV_POLARITY_POSITIVE;
        }
        mapped.push_back(std::move(mc));
      }
    } else if (p.contains("board") && p["board"].is_string()) {
      const std::string bid = p["board"].get<std::string>();
      const int n_ch = p.value("channel_count", 2);
      for (int i = 0; i < n_ch; ++i) {
        MappedHvChannel mc{};
        mc.channel_id = "ch" + std::to_string(i);
        mc.role = (i + 1 == n_ch && n_ch > 1) ? "drift" : "mesh";
        mc.board_id = bid;
        mc.hw_channel = i;
        mapped.push_back(std::move(mc));
      }
    } else {
      error_out = "psb_hv requires params.channels[] or params.board";
      return nullptr;
    }

    auto reg = EnsureBoardRegistry(ctx);
    return std::unique_ptr<PsbHvBackend>(new PsbHvBackend(
        ctx.domain_instance, ctx.target_id, ctx.read_only, std::move(reg), std::move(mapped)));
  }

  [[nodiscard]] std::string backend_id() const override { return "psb_hv"; }
  [[nodiscard]] std::string backend_version() const override { return fw_summary_; }
  [[nodiscard]] std::string hardware_model() const override { return "jw_hvb_neg"; }
  [[nodiscard]] bool is_read_only() const noexcept override { return read_only_; }

  void DescribeCapabilities(muon::v1::DomainBackendCapabilities& out) const override {
    IDomainBackend::DescribeCapabilities(out);
    out.set_instance_id(identity_.instance_id);
    out.set_channel_count(static_cast<std::uint32_t>(channels_.size()));
    for (const auto& mc : channels_) {
      out.add_channel_ids(mc.channel_id);
    }
    for (const auto& f : identity_.capabilities) {
      out.add_features(f);
    }
    out.add_features("shared_board_session");
    for (const char* mf : {"voltage_v", "current_na", "setpoint_v", "ramp_up_v_per_s",
                           "ramp_down_v_per_s", "current_limit_na", "tripped", "polarity"}) {
      out.add_measured_fields(mf);
    }
    if (!read_only_) {
      for (const char* wf : {"enable", "setpoint_v", "ramp_up_v_per_s", "ramp_down_v_per_s",
                             "current_limit_na", "current_limit_enabled"}) {
        out.add_writable_fields(wf);
      }
    }
    auto add_lim = [&](const char* k, double mn, double mx, double st, const char* u) {
      auto* l = out.add_numeric_limits();
      l->set_key(k);
      l->set_min_value(mn);
      l->set_max_value(mx);
      l->set_step(st);
      l->set_unit(u);
    };
    add_lim("setpoint_v", 0.0, 1500.0, 0.1, "V");
    add_lim("ramp_up_v_per_s", 1.0, 500.0, 0.5, "V/s");
    add_lim("ramp_down_v_per_s", 1.0, 1000.0, 0.5, "V/s");

    auto* diag = out.add_custom_actions();
    diag->set_name("read_psb_diagnostics");
    diag->set_title("Read PSB Board Diagnostics");
    diag->set_summary("Return per-board MCU firmware, fault mask, and cooldown diagnostics");
    diag->set_mutating(false);
    diag->set_required_role(muon::v1::ROLE_KIND_MONITOR_RO);
    diag->set_confirmation_level(muon::v1::CONFIRMATION_LEVEL_NONE);
    diag->set_params_schema_json(R"({"type":"object","additionalProperties":false})");
    out.set_custom_telemetry_schema_json(
        R"({"type":"object","properties":{"boards":{"type":"object"}}})");
  }

  [[nodiscard]] std::string ReadCustomTelemetryJson() const override {
    Json boards = Json::object();
    for (const auto& [bid, snap] : board_snapshots_) {
      if (!snap) continue;
      boards[bid] = {
          {"variant", snap->poll.board.variantName},
          {"firmware", snap->poll.board.fwVersionString},
          {"fault_cause", snap->poll.board.faultCause},
          {"uptime_s", snap->poll.board.uptimeSec},
      };
    }
    return Json{{"boards", std::move(boards)}}.dump();
  }

  bool ExecuteCustomCommand(std::string_view command,
                            std::string_view /*json_params*/,
                            std::string& result_json_out,
                            std::string& error_code,
                            std::string& error_msg) override {
    if (command == "read_psb_diagnostics") {
      result_json_out = ReadCustomTelemetryJson();
      return true;
    }
    return IDomainBackend::ExecuteCustomCommand(command, {}, result_json_out, error_code,
                                                error_msg);
  }

  bool Step(double /*dt_s*/,
            bool /*maintenance_bypass_active*/,
            const LocalEnvFeed* /*local_env*/,
            std::string& error_out) override {
    std::map<std::string, std::shared_ptr<const PsbPollSnapshot>> polled;
    for (const auto& bid : unique_boards_) {
      std::shared_ptr<const PsbPollSnapshot> snap;
      std::string berr;
      if (!sessions_->PollPsbBoard(bid, /*max_age_ms=*/80, snap, berr) || !snap) {
        comm_fault_ = true;
        comm_error_ = berr.empty() ? ("failed to poll PSB board '" + bid + "'") : berr;
        if (fault_raised_at_.utc_ns == 0ULL) {
          fault_raised_at_ = MakeCurrentHostTimestamp();
        }
        error_out = comm_error_;
        return false;
      }
      polled.emplace(bid, std::move(snap));
    }

    board_snapshots_ = std::move(polled);
    comm_fault_ = false;
    comm_error_.clear();
    ever_polled_ = true;

    HostTimestamp latest{};
    std::ostringstream fw_ss;
    bool first_fw = true;
    for (const auto& [bid, snap] : board_snapshots_) {
      if (snap->observed_at.utc_ns > latest.utc_ns) {
        latest = snap->observed_at;
      }
      if (!first_fw) fw_ss << ",";
      first_fw = false;
      fw_ss << bid << ":" << snap->poll.board.variantName << "@v"
            << snap->poll.board.fwVersionString;
    }
    last_valid_observed_at_ = latest;
    fw_summary_ = fw_ss.str();
    RecomputeHealthAndAlarms();
    return true;
  }

  void FillStatus(muon::v1::HvStatus& out) const override {
    FillDomainProtoIdentity(identity_, backend_id(), backend_version(), out.mutable_identity());
    out.set_health(ToDomainProtoHealth(health()));
    FillDomainProtoTimestamp(ever_polled_ ? last_valid_observed_at_ : HostTimestamp{},
                             out.mutable_observed_at());

    for (const auto& mc : channels_) {
      auto* pc = out.add_channels();
      pc->set_channel_id(mc.channel_id);
      pc->set_role(mc.role);

      const auto bit = board_snapshots_.find(mc.board_id);
      if (bit == board_snapshots_.end() || !bit->second ||
          mc.hw_channel >= static_cast<int>(bit->second->poll.channels.size())) {
        pc->set_state(muon::v1::HV_STATE_UNSPECIFIED);
        pc->set_polarity(mc.configured_polarity);
        continue;
      }

      const auto& snap = *bit->second;
      const auto& st = snap.poll.channels[static_cast<std::size_t>(mc.hw_channel)];
      const psb::ChannelConfigSi cfg =
          (mc.hw_channel < static_cast<int>(snap.channel_configs.size()))
              ? snap.channel_configs[static_cast<std::size_t>(mc.hw_channel)]
              : psb::ChannelConfigSi{};

      const muon::v1::HvPolarity pol = ResolvePolarity(mc, st, cfg);
      pc->set_polarity(pol);
      pc->set_setpoint_v(std::abs(cfg.configuredTargetVoltageV));
      pc->set_voltage_v(std::abs(st.measuredVoltageV));
      pc->set_current_na(std::abs(st.measuredCurrentA) * 1.0e9);

      const double up_rate =
          (cfg.rampUpIntervalSec > 0U)
              ? (cfg.rampUpStepV / static_cast<double>(cfg.rampUpIntervalSec))
              : cfg.rampUpStepV;
      const double down_rate =
          (cfg.rampDownIntervalSec > 0U)
              ? (cfg.rampDownStepV / static_cast<double>(cfg.rampDownIntervalSec))
              : cfg.rampDownStepV;
      pc->set_ramp_up_v_per_s(up_rate);
      pc->set_ramp_down_v_per_s(down_rate);
      pc->set_current_limit_na(std::abs(cfg.currentLimitThresholdA) * 1.0e9);
      pc->set_current_limit_enabled(cfg.currentProtectionMode != psb::ProtectionMode::Disabled);
      pc->set_tripped(st.activeFault);

      if (st.activeFault) {
        pc->set_state(muon::v1::HV_STATE_TRIPPED);
      } else if (st.rampingActive) {
        const bool up = st.outputEnableActive &&
                        (std::abs(st.operationalTargetVoltageV) + 1e-3 >=
                         std::abs(st.measuredVoltageV));
        pc->set_state(up ? muon::v1::HV_STATE_RAMPING_UP : muon::v1::HV_STATE_RAMPING_DOWN);
      } else if (st.isOutputOn) {
        pc->set_state(muon::v1::HV_STATE_ON);
      } else {
        pc->set_state(muon::v1::HV_STATE_OFF);
      }
    }

    FillDomainProtoAlarms(alarms_, out.mutable_alarms());
    if (comm_fault_ || !ever_polled_) {
      auto* rec = out.add_alarms();
      rec->set_alarm_id(identity_.instance_id + "-comm");
      rec->set_severity(muon::v1::HEALTH_FAULT);
      rec->set_code(comm_fault_ ? "COMM_LOST" : "COMM_PENDING");
      rec->set_message(comm_fault_ ? comm_error_ : "Awaiting initial PSB board poll");
      const HostTimestamp ts =
          (fault_raised_at_.utc_ns != 0ULL) ? fault_raised_at_ : MakeCurrentHostTimestamp();
      FillDomainProtoTimestamp(ts, rec->mutable_raised_at());
      rec->set_latched(true);
      rec->set_acknowledged(false);
    }
    out.set_local_env_interlocked(false);
  }

  bool SetChannel(std::string_view channel_id,
                  std::optional<bool> enable,
                  const HvChannelConfigUpdate& update,
                  std::string& error_code,
                  std::string& error_msg) override {
    const auto* mc = FindChannel(channel_id);
    if (mc == nullptr) {
      error_code = "UNKNOWN_CHANNEL";
      error_msg = "unknown HV channel_id '" + std::string(channel_id) + "'";
      return false;
    }
    if (update.setpoint_v.has_value() && (!std::isfinite(*update.setpoint_v) || *update.setpoint_v < 0.0)) {
      error_code = "INVALID_SETPOINT";
      error_msg = "setpoint_v magnitude must be finite and >= 0";
      return false;
    }
    if (read_only_) {
      error_code = "READ_ONLY_MODE";
      error_msg = "read_only mode forbids PSB HV writes";
      return false;
    }

    std::string berr;
    const bool ok = sessions_->ExecutePsbAction(
        mc->board_id, BusPriority::kCommand,
        [&](psb::PsbBoard& brd, std::vector<psb::ChannelConfigSi>& cfgs) -> psb::SdkResult {
          psb::ChannelConfigSi cur =
              (mc->hw_channel < static_cast<int>(cfgs.size()))
                  ? cfgs[static_cast<std::size_t>(mc->hw_channel)]
                  : psb::ChannelConfigSi{};

          if (update.ramp_up_v_per_s.has_value() || update.ramp_down_v_per_s.has_value()) {
            const double up_v = update.ramp_up_v_per_s.value_or(
                cur.rampUpIntervalSec > 0U ? cur.rampUpStepV / cur.rampUpIntervalSec
                                           : std::max(1.0, cur.rampUpStepV));
            const double dn_v = update.ramp_down_v_per_s.value_or(
                cur.rampDownIntervalSec > 0U ? cur.rampDownStepV / cur.rampDownIntervalSec
                                             : std::max(1.0, cur.rampDownStepV));
            auto rr = brd.setRampConfig(mc->hw_channel, up_v, 1U, dn_v, 1U);
            if (!rr.ok()) return rr;
            cur.rampUpStepV = up_v;
            cur.rampUpIntervalSec = 1U;
            cur.rampDownStepV = dn_v;
            cur.rampDownIntervalSec = 1U;
          }

          if (update.current_limit_na.has_value() || update.current_limit_enabled.has_value()) {
            const bool en_lim = update.current_limit_enabled.value_or(
                cur.currentProtectionMode != psb::ProtectionMode::Disabled);
            const double lim_a =
                update.current_limit_na.has_value()
                    ? (*update.current_limit_na * 1.0e-9)
                    : std::abs(cur.currentLimitThresholdA);
            const bool neg = (mc->configured_polarity == muon::v1::HV_POLARITY_NEGATIVE) ||
                             (cur.configuredTargetVoltageV < -0.1);
            const double signed_lim_a = neg ? -std::abs(lim_a) : std::abs(lim_a);
            const auto mode =
                en_lim ? psb::ProtectionMode::ApplyOutputAction : psb::ProtectionMode::Disabled;
            const auto act = (cur.currentProtectionAction == psb::OutputAction::None)
                                 ? psb::OutputAction::DisableGraceful
                                 : cur.currentProtectionAction;
            auto pr = brd.setOvercurrentProtection(mc->hw_channel, mode, act, signed_lim_a,
                                                   cur.currentSafeBandPct, cur.autoDerateStepV);
            if (!pr.ok()) return pr;
            cur.currentProtectionMode = mode;
            cur.currentProtectionAction = act;
            cur.currentLimitThresholdA = signed_lim_a;
          }

          if (update.setpoint_v.has_value()) {
            const bool neg = (mc->configured_polarity == muon::v1::HV_POLARITY_NEGATIVE) ||
                             (mc->configured_polarity == muon::v1::HV_POLARITY_UNSPECIFIED &&
                              cur.configuredTargetVoltageV < -0.1);
            const double signed_v = neg ? -std::abs(*update.setpoint_v) : std::abs(*update.setpoint_v);
            auto vr = brd.setTargetVoltageV(mc->hw_channel, signed_v);
            if (!vr.ok()) return vr;
            cur.configuredTargetVoltageV = signed_v;
          }

          const bool want_enable =
              enable.has_value()
                  ? *enable
                  : (update.setpoint_v.has_value() ? (*update.setpoint_v > 0.0) : false);
          if (enable.has_value() || update.setpoint_v.has_value()) {
            auto er = want_enable ? brd.enableOutput(mc->hw_channel)
                                  : brd.disableOutput(mc->hw_channel, /*immediate=*/false);
            if (!er.ok()) return er;
          }

          if (mc->hw_channel < static_cast<int>(cfgs.size())) {
            cfgs[static_cast<std::size_t>(mc->hw_channel)] = cur;
          }
          return psb::SdkResult::success();
        },
        berr);

    if (!ok) {
      error_code = "PSB_COMMAND_FAILED";
      error_msg = berr;
      return false;
    }
    std::string poll_err;
    (void)Step(0.0, false, nullptr, poll_err);
    return true;
  }

  bool RampAllOff(std::string_view reason,
                  std::string& error_code,
                  std::string& error_msg) override {
    if (!SafetyPreempt(muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY, reason, error_msg)) {
      error_code = "PSB_RAMP_OFF_FAILED";
      return false;
    }
    return true;
  }

  bool ClearTrip(std::string_view channel_id_or_all,
                 std::string& error_code,
                 std::string& error_msg) override {
    if (read_only_) {
      error_code = "READ_ONLY_MODE";
      error_msg = "read_only mode forbids PSB ClearTrip";
      return false;
    }
    bool matched = false;
    for (const auto& mc : channels_) {
      if (channel_id_or_all != "all" && !channel_id_or_all.empty() &&
          mc.channel_id != channel_id_or_all) {
        continue;
      }
      matched = true;
      std::string berr;
      const bool ok = sessions_->ExecutePsbAction(
          mc.board_id, BusPriority::kCommand,
          [&](psb::PsbBoard& brd, std::vector<psb::ChannelConfigSi>&) -> psb::SdkResult {
            return brd.clearChannelFaults(mc.hw_channel, /*clearHistory=*/false);
          },
          berr);
      if (!ok) {
        error_code = "PSB_CLEAR_TRIP_FAILED";
        error_msg = berr;
        return false;
      }
    }
    if (!matched) {
      error_code = "UNKNOWN_CHANNEL";
      error_msg = "unknown HV channel_id '" + std::string(channel_id_or_all) + "'";
      return false;
    }
    std::string poll_err;
    (void)Step(0.0, false, nullptr, poll_err);
    return true;
  }

  bool SafetyPreempt(muon::v1::SafetyPreemptionVerb verb,
                     std::string_view /*reason*/,
                     std::string& error_out) override {
    if (read_only_) {
      error_out = "read_only mode forbids PSB safety writes";
      return false;
    }
    const bool immediate = (verb == muon::v1::SAFETY_PREEMPTION_ABORT);
    bool all_ok = true;
    std::string first_err;
    for (const auto& bid : unique_boards_) {
      std::vector<int> board_chs;
      for (const auto& mc : channels_) {
        if (mc.board_id == bid) {
          board_chs.push_back(mc.hw_channel);
        }
      }
      std::string berr;
      const bool ok = sessions_->ExecutePsbAction(
          bid, BusPriority::kEmergency,
          [&](psb::PsbBoard& brd, std::vector<psb::ChannelConfigSi>&) -> psb::SdkResult {
            psb::SdkResult first_fail = psb::SdkResult::success();
            for (int ch : board_chs) {
              const auto r = immediate ? brd.emergencyShutdownChannel(ch)
                                       : brd.disableOutput(ch, /*immediate=*/false);
              if (!r.ok() && first_fail.ok()) {
                first_fail = r;
              }
            }
            return first_fail;
          },
          berr);
      if (!ok) {
        all_ok = false;
        if (first_err.empty()) first_err = berr;
      }
    }
    if (!all_ok) {
      error_out = first_err;
      return false;
    }
    std::string poll_err;
    (void)Step(0.0, false, nullptr, poll_err);
    return true;
  }

  [[nodiscard]] std::string state_summary() const override {
    if (comm_fault_ || !ever_polled_) return "comm_fault";
    bool any_trip = false;
    bool any_ramp = false;
    bool any_on = false;
    for (const auto& mc : channels_) {
      const auto bit = board_snapshots_.find(mc.board_id);
      if (bit == board_snapshots_.end() || !bit->second ||
          mc.hw_channel >= static_cast<int>(bit->second->poll.channels.size())) {
        continue;
      }
      const auto& st = bit->second->poll.channels[static_cast<std::size_t>(mc.hw_channel)];
      if (st.activeFault) any_trip = true;
      else if (st.rampingActive) any_ramp = true;
      else if (st.isOutputOn) any_on = true;
    }
    if (any_trip) return "tripped";
    if (any_ramp) return "ramping";
    if (any_on) return "on";
    return "off";
  }

  [[nodiscard]] DomainHealth health() const noexcept override {
    if (comm_fault_ || !ever_polled_) {
      return DomainHealth::kFault;
    }
    return computed_health_;
  }

 private:
  PsbHvBackend(std::string domain_instance,
               std::string target_id,
               bool read_only,
               std::shared_ptr<BoardSessionRegistry> sessions,
               std::vector<MappedHvChannel> channels)
      : read_only_(read_only),
        sessions_(std::move(sessions)),
        channels_(std::move(channels)) {
    identity_.domain = "hv";
    identity_.instance_id = std::move(domain_instance);
    identity_.target_id = std::move(target_id);
    identity_.capabilities = {
        "onboard_mcu_ramp_and_trip",
        "multi_board_channel_aggregation",
        "picoamp_current_telemetry",
        "safe_standby",
        "abort",
    };
    for (const auto& mc : channels_) {
      if (std::find(unique_boards_.begin(), unique_boards_.end(), mc.board_id) ==
          unique_boards_.end()) {
        unique_boards_.push_back(mc.board_id);
      }
    }
  }

  [[nodiscard]] const MappedHvChannel* FindChannel(std::string_view id) const noexcept {
    for (const auto& mc : channels_) {
      if (mc.channel_id == id) return &mc;
    }
    return nullptr;
  }

  [[nodiscard]] static muon::v1::HvPolarity ResolvePolarity(const MappedHvChannel& mc,
                                                            const psb::ChannelStatusSi& st,
                                                            const psb::ChannelConfigSi& cfg) {
    if (mc.configured_polarity != muon::v1::HV_POLARITY_UNSPECIFIED) {
      return mc.configured_polarity;
    }
    if (st.measuredVoltageV < -0.1 || cfg.configuredTargetVoltageV < -0.1) {
      return muon::v1::HV_POLARITY_NEGATIVE;
    }
    return muon::v1::HV_POLARITY_POSITIVE;
  }

  void RecomputeHealthAndAlarms() {
    alarms_.clear();
    computed_health_ = DomainHealth::kOk;
    for (const auto& [bid, snap] : board_snapshots_) {
      if (!snap) continue;
      if (snap->poll.board.faultCause != 0U) {
        computed_health_ = DomainHealth::kFault;
        alarms_.push_back(AlarmRecord{
            identity_.instance_id + "-" + bid + "-sysfault",
            DomainHealth::kFault,
            "HV_SYSTEM_FAULT",
            "Board " + bid + " fault_cause=0x" + std::to_string(snap->poll.board.faultCause),
            snap->observed_at,
            true,
            false,
        });
      }
    }
    for (const auto& mc : channels_) {
      const auto bit = board_snapshots_.find(mc.board_id);
      if (bit == board_snapshots_.end() || !bit->second ||
          mc.hw_channel >= static_cast<int>(bit->second->poll.channels.size())) {
        continue;
      }
      const auto& snap = *bit->second;
      const auto& st = snap.poll.channels[static_cast<std::size_t>(mc.hw_channel)];
      if (st.activeFault) {
        computed_health_ = DomainHealth::kFault;
        alarms_.push_back(AlarmRecord{
            identity_.instance_id + "-" + mc.channel_id + "-trip",
            DomainHealth::kFault,
            "HV_CHANNEL_TRIPPED",
            "Channel " + mc.channel_id + " tripped (fault_mask=" +
                std::to_string(st.activeFaultFlags) + ")",
            snap.observed_at,
            true,
            false,
        });
      } else if (st.cooldownActive && computed_health_ == DomainHealth::kOk) {
        computed_health_ = DomainHealth::kDegraded;
        alarms_.push_back(AlarmRecord{
            identity_.instance_id + "-" + mc.channel_id + "-cooldown",
            DomainHealth::kDegraded,
            "HV_AUTO_RETRY_COOLDOWN",
            "Channel " + mc.channel_id + " in auto-retry cooldown (" +
                std::to_string(st.cooldownRemainingSec) + " s remaining)",
            snap.observed_at,
            false,
            false,
        });
      }
    }
  }

  ServiceIdentity identity_;
  bool read_only_{false};
  std::shared_ptr<BoardSessionRegistry> sessions_;
  std::vector<MappedHvChannel> channels_;
  std::vector<std::string> unique_boards_;

  std::map<std::string, std::shared_ptr<const PsbPollSnapshot>> board_snapshots_;
  bool ever_polled_{false};
  bool comm_fault_{false};
  std::string comm_error_;
  HostTimestamp fault_raised_at_{};
  HostTimestamp last_valid_observed_at_{};
  std::string fw_summary_{"psb_v4"};
  DomainHealth computed_health_{DomainHealth::kOk};
  std::vector<AlarmRecord> alarms_;
};

// ============================================================================
// 2. PsbLvBackend ("psb_lv"): Capability-gated LV board backend (jw_lvb)
// ============================================================================

class PsbLvBackend final : public ILvBackend {
 public:
  struct MappedLvRail {
    int hw_channel{0};
    std::string rail_id;
    std::string label;
    double nominal_voltage_v{12.0};
    bool policy_protected_on{false};
  };

  static std::unique_ptr<PsbLvBackend> Create(const BackendBuildContext& ctx,
                                              std::string& error_out) {
    Json p = Json::parse(ctx.params_json.empty() ? "{}" : ctx.params_json, nullptr, false);
    if (!p.is_object() || !p.contains("board") || !p["board"].is_string() ||
        p["board"].get<std::string>().empty()) {
      error_out = "psb_lv requires non-empty string params.board";
      return nullptr;
    }
    const std::string board_id = p["board"].get<std::string>();
    std::vector<MappedLvRail> rails;
    if (p.contains("rails") && p["rails"].is_array()) {
      std::set<std::string> seen;
      for (const auto& rj : p["rails"]) {
        if (!rj.is_object() || !rj.contains("ch") || !rj["ch"].is_number_integer() ||
            !rj.contains("id") || !rj["id"].is_string()) {
          error_out = "psb_lv rails[] entries require int 'ch' and string 'id'";
          return nullptr;
        }
        MappedLvRail mr{};
        mr.hw_channel = rj["ch"].get<int>();
        mr.rail_id = rj["id"].get<std::string>();
        mr.label = rj.value("label", mr.rail_id);
        mr.nominal_voltage_v = rj.value("nominal_voltage_v", 12.0);
        mr.policy_protected_on =
            rj.value("policy_protected_on", rj.value("protected_on", false));
        if (mr.hw_channel < 0 || mr.rail_id.empty() || !seen.insert(mr.rail_id).second) {
          error_out = "psb_lv invalid or duplicate rail definition '" + mr.rail_id + "'";
          return nullptr;
        }
        rails.push_back(std::move(mr));
      }
    }

    auto reg = EnsureBoardRegistry(ctx);
    return std::unique_ptr<PsbLvBackend>(new PsbLvBackend(
        ctx.domain_instance, ctx.target_id, ctx.read_only, std::move(reg), board_id,
        std::move(rails)));
  }

  [[nodiscard]] std::string backend_id() const override { return "psb_lv"; }
  [[nodiscard]] std::string backend_version() const override { return fw_summary_; }
  [[nodiscard]] std::string hardware_model() const override { return "jw_lvb"; }
  [[nodiscard]] bool is_read_only() const noexcept override { return read_only_; }

  void DescribeCapabilities(muon::v1::DomainBackendCapabilities& out) const override {
    IDomainBackend::DescribeCapabilities(out);
    out.set_instance_id(identity_.instance_id);
    out.set_channel_count(static_cast<std::uint32_t>(rails_.size()));
    for (const auto& mr : rails_) {
      out.add_channel_ids(mr.rail_id);
      const bool hw_locked =
          snapshot_ != nullptr &&
          mr.hw_channel < static_cast<int>(snapshot_->poll.channels.size()) &&
          !snapshot_->poll.channels[static_cast<std::size_t>(mr.hw_channel)].hasOutputEnable;
      if (mr.policy_protected_on || hw_locked) {
        out.add_protected_channel_ids(mr.rail_id);
      }
    }
    for (const auto& f : identity_.capabilities) {
      out.add_features(f);
    }
    out.add_features("shared_board_session");
    for (const char* mf : {"enabled", "voltage_v", "current_a", "tripped", "current_limit_a"}) {
      out.add_measured_fields(mf);
    }
    if (!read_only_) {
      out.add_writable_fields("enable");
    }
    auto* diag = out.add_custom_actions();
    diag->set_name("read_psb_diagnostics");
    diag->set_title("Read PSB LV Board Diagnostics");
    diag->set_summary("Return PSB LV board firmware, uptime, and fault cause diagnostics");
    diag->set_mutating(false);
    diag->set_required_role(muon::v1::ROLE_KIND_MONITOR_RO);
    diag->set_confirmation_level(muon::v1::CONFIRMATION_LEVEL_NONE);
    diag->set_params_schema_json(R"({"type":"object","additionalProperties":false})");
  }

  [[nodiscard]] std::string ReadCustomTelemetryJson() const override {
    if (!snapshot_) return "{}";
    return Json{
        {"board_id", board_id_},
        {"variant", snapshot_->poll.board.variantName},
        {"firmware", snapshot_->poll.board.fwVersionString},
        {"fault_cause", snapshot_->poll.board.faultCause},
        {"uptime_s", snapshot_->poll.board.uptimeSec},
    }
        .dump();
  }

  bool ExecuteCustomCommand(std::string_view command,
                            std::string_view /*json_params*/,
                            std::string& result_json_out,
                            std::string& error_code,
                            std::string& error_msg) override {
    if (command == "read_psb_diagnostics") {
      result_json_out = ReadCustomTelemetryJson();
      return true;
    }
    return IDomainBackend::ExecuteCustomCommand(command, {}, result_json_out, error_code,
                                                error_msg);
  }

  bool Step(double /*dt_s*/,
            bool /*maintenance_bypass_active*/,
            const LocalEnvFeed* /*local_env*/,
            std::string& error_out) override {
    std::shared_ptr<const PsbPollSnapshot> snap;
    std::string berr;
    if (!sessions_->PollPsbBoard(board_id_, /*max_age_ms=*/80, snap, berr) || !snap) {
      comm_fault_ = true;
      comm_error_ = berr.empty() ? ("failed to poll PSB LV board '" + board_id_ + "'") : berr;
      if (fault_raised_at_.utc_ns == 0ULL) {
        fault_raised_at_ = MakeCurrentHostTimestamp();
      }
      error_out = comm_error_;
      return false;
    }

    if (rails_.empty()) {
      for (std::size_t i = 0; i < snap->poll.channels.size(); ++i) {
        MappedLvRail mr{};
        mr.hw_channel = static_cast<int>(i);
        mr.rail_id = (i == 0U) ? "ipc" : ("ch" + std::to_string(i));
        mr.label = "Rail " + std::to_string(i);
        mr.nominal_voltage_v = 12.0;
        rails_.push_back(std::move(mr));
      }
    }

    snapshot_ = std::move(snap);
    comm_fault_ = false;
    comm_error_.clear();
    ever_polled_ = true;
    last_valid_observed_at_ = snapshot_->observed_at;
    fw_summary_ = snapshot_->poll.board.variantName + "@v" + snapshot_->poll.board.fwVersionString;
    RecomputeHealthAndAlarms();
    return true;
  }

  void FillStatus(muon::v1::LvStatus& out) const override {
    FillDomainProtoIdentity(identity_, backend_id(), backend_version(), out.mutable_identity());
    out.set_health(ToDomainProtoHealth(health()));
    FillDomainProtoTimestamp(ever_polled_ ? last_valid_observed_at_ : HostTimestamp{},
                             out.mutable_observed_at());

    for (const auto& mr : rails_) {
      auto* pr = out.add_rails();
      pr->set_rail_id(mr.rail_id);
      pr->set_label(mr.label);
      pr->set_nominal_voltage_v(mr.nominal_voltage_v);
      if (!snapshot_ || mr.hw_channel >= static_cast<int>(snapshot_->poll.channels.size())) {
        pr->set_protected_on(mr.policy_protected_on);
        pr->set_enabled(false);
        continue;
      }
      const auto& st = snapshot_->poll.channels[static_cast<std::size_t>(mr.hw_channel)];
      const bool hw_locked_on = !st.hasOutputEnable;
      const bool rail_enabled =
          (hw_locked_on && !st.hasAdjustableVoltage)
              ? (!st.hasVoltageMeasurement || std::abs(st.measuredVoltageV) > 0.5)
              : st.isOutputOn;
      pr->set_protected_on(hw_locked_on || mr.policy_protected_on);
      pr->set_enabled(rail_enabled);
      pr->set_voltage_v(st.measuredVoltageV);
      pr->set_current_a(st.measuredCurrentA);
      pr->set_tripped(st.activeFault);
      if (mr.hw_channel < static_cast<int>(snapshot_->channel_configs.size())) {
        const auto& cfg = snapshot_->channel_configs[static_cast<std::size_t>(mr.hw_channel)];
        if (cfg.currentProtectionMode != psb::ProtectionMode::Disabled) {
          pr->set_current_limit_a(std::abs(cfg.currentLimitThresholdA));
        }
      }
    }

    FillDomainProtoAlarms(alarms_, out.mutable_alarms());
    if (comm_fault_ || !ever_polled_) {
      auto* rec = out.add_alarms();
      rec->set_alarm_id(identity_.instance_id + "-comm");
      rec->set_severity(muon::v1::HEALTH_FAULT);
      rec->set_code(comm_fault_ ? "COMM_LOST" : "COMM_PENDING");
      rec->set_message(comm_fault_ ? comm_error_ : "Awaiting initial PSB LV board poll");
      const HostTimestamp ts =
          (fault_raised_at_.utc_ns != 0ULL) ? fault_raised_at_ : MakeCurrentHostTimestamp();
      FillDomainProtoTimestamp(ts, rec->mutable_raised_at());
      rec->set_latched(true);
      rec->set_acknowledged(false);
    }
  }

  bool SetRail(std::string_view rail_id,
               bool enable,
               std::string& error_code,
               std::string& error_msg) override {
    const auto* mr = FindRail(rail_id);
    if (mr == nullptr) {
      error_code = "UNKNOWN_RAIL";
      error_msg = "unknown LV rail_id '" + std::string(rail_id) + "'";
      return false;
    }
    const bool hw_locked =
        snapshot_ != nullptr &&
        mr->hw_channel < static_cast<int>(snapshot_->poll.channels.size()) &&
        !snapshot_->poll.channels[static_cast<std::size_t>(mr->hw_channel)].hasOutputEnable;
    if (!enable && (mr->policy_protected_on || hw_locked)) {
      error_code = "PROTECTED_RAIL_IMMUTABLE";
      error_msg = "rail '" + mr->rail_id + "' is protected_on and cannot be disabled";
      return false;
    }
    if (enable && hw_locked) {
      // Hardware-locked always-on rail (e.g. jw_lvb CH0) is already permanently enabled.
      return true;
    }
    if (read_only_) {
      error_code = "READ_ONLY_MODE";
      error_msg = "read_only mode forbids PSB LV writes";
      return false;
    }

    std::string berr;
    const bool ok = sessions_->ExecutePsbAction(
        board_id_, BusPriority::kCommand,
        [&](psb::PsbBoard& brd, std::vector<psb::ChannelConfigSi>&) -> psb::SdkResult {
          return enable ? brd.enableOutput(mr->hw_channel)
                        : brd.disableOutput(mr->hw_channel, /*immediate=*/false);
        },
        berr);
    if (!ok) {
      if (berr.find("output enable") != std::string::npos) {
        error_code = "PROTECTED_RAIL_IMMUTABLE";
      } else {
        error_code = "PSB_COMMAND_FAILED";
      }
      error_msg = berr;
      return false;
    }
    std::string poll_err;
    (void)Step(0.0, false, nullptr, poll_err);
    return true;
  }

  bool AllOff(std::string_view reason,
              std::string& error_code,
              std::string& error_msg) override {
    if (!SafetyPreempt(muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY, reason, error_msg)) {
      error_code = "PSB_ALL_OFF_FAILED";
      return false;
    }
    return true;
  }

  bool SafetyPreempt(muon::v1::SafetyPreemptionVerb verb,
                     std::string_view /*reason*/,
                     std::string& error_out) override {
    if (read_only_) {
      error_out = "read_only mode forbids PSB LV safety writes";
      return false;
    }
    const bool immediate = (verb == muon::v1::SAFETY_PREEMPTION_ABORT);
    std::string berr;
    const bool ok = sessions_->ExecutePsbAction(
        board_id_, BusPriority::kEmergency,
        [&](psb::PsbBoard& brd, std::vector<psb::ChannelConfigSi>&) -> psb::SdkResult {
          psb::BoardPollSi cur_poll{};
          const auto pr = brd.poll(cur_poll);
          if (!pr.ok()) return pr;
          psb::SdkResult first_err = psb::SdkResult::success();
          if (!rails_.empty()) {
            for (const auto& mr : rails_) {
              if (mr.policy_protected_on) continue;
              if (mr.hw_channel < static_cast<int>(cur_poll.channels.size()) &&
                  !cur_poll.channels[static_cast<std::size_t>(mr.hw_channel)].hasOutputEnable) {
                continue;
              }
              const auto r = brd.disableOutput(mr.hw_channel, immediate);
              if (!r.ok() && first_err.ok()) first_err = r;
            }
          } else {
            for (std::size_t i = 0; i < cur_poll.channels.size(); ++i) {
              if (!cur_poll.channels[i].hasOutputEnable) continue;
              const auto r = brd.disableOutput(static_cast<int>(i), immediate);
              if (!r.ok() && first_err.ok()) first_err = r;
            }
          }
          return first_err;
        },
        berr);
    if (!ok) {
      error_out = berr;
      return false;
    }
    std::string poll_err;
    (void)Step(0.0, false, nullptr, poll_err);
    return true;
  }

  [[nodiscard]] std::string state_summary() const override {
    if (comm_fault_ || !ever_polled_ || !snapshot_) return "comm_fault";
    std::size_t on_cnt = 0;
    for (const auto& mr : rails_) {
      if (mr.hw_channel < static_cast<int>(snapshot_->poll.channels.size()) &&
          snapshot_->poll.channels[static_cast<std::size_t>(mr.hw_channel)].isOutputOn) {
        ++on_cnt;
      }
    }
    return std::to_string(on_cnt) + "/" + std::to_string(rails_.size()) + "_rails_on";
  }

  [[nodiscard]] DomainHealth health() const noexcept override {
    if (comm_fault_ || !ever_polled_) return DomainHealth::kFault;
    return computed_health_;
  }

 private:
  PsbLvBackend(std::string domain_instance,
               std::string target_id,
               bool read_only,
               std::shared_ptr<BoardSessionRegistry> sessions,
               std::string board_id,
               std::vector<MappedLvRail> rails)
      : read_only_(read_only),
        sessions_(std::move(sessions)),
        board_id_(std::move(board_id)),
        rails_(std::move(rails)) {
    identity_.domain = "lv";
    identity_.instance_id = std::move(domain_instance);
    identity_.target_id = std::move(target_id);
    identity_.capabilities = {
        "rail_switching",
        "capability_locked_protected_rails",
        "per_rail_vi_telemetry",
        "onboard_overcurrent_trip",
        "safe_standby",
        "abort",
    };
  }

  [[nodiscard]] const MappedLvRail* FindRail(std::string_view id) const noexcept {
    for (const auto& mr : rails_) {
      if (mr.rail_id == id) return &mr;
    }
    return nullptr;
  }

  void RecomputeHealthAndAlarms() {
    alarms_.clear();
    computed_health_ = DomainHealth::kOk;
    if (!snapshot_) return;
    for (const auto& mr : rails_) {
      if (mr.hw_channel >= static_cast<int>(snapshot_->poll.channels.size())) continue;
      const auto& st = snapshot_->poll.channels[static_cast<std::size_t>(mr.hw_channel)];
      if (st.activeFault) {
        computed_health_ = DomainHealth::kFault;
        alarms_.push_back(AlarmRecord{
            identity_.instance_id + "-" + mr.rail_id + "-trip",
            DomainHealth::kFault,
            "LV_RAIL_TRIPPED",
            "LV rail " + mr.rail_id + " tripped (fault_mask=" +
                std::to_string(st.activeFaultFlags) + ")",
            snapshot_->observed_at,
            true,
            false,
        });
      } else if (st.isOutputOn && st.hasVoltageMeasurement &&
                 st.measuredVoltageV < mr.nominal_voltage_v * 0.8) {
        if (computed_health_ == DomainHealth::kOk) {
          computed_health_ = DomainHealth::kDegraded;
        }
        alarms_.push_back(AlarmRecord{
            identity_.instance_id + "-" + mr.rail_id + "-uv",
            DomainHealth::kDegraded,
            "LV_UNDERVOLTAGE",
            "LV rail " + mr.rail_id + " undervoltage",
            snapshot_->observed_at,
            false,
            false,
        });
      }
    }
  }

  ServiceIdentity identity_;
  bool read_only_{false};
  std::shared_ptr<BoardSessionRegistry> sessions_;
  std::string board_id_;
  std::vector<MappedLvRail> rails_;

  std::shared_ptr<const PsbPollSnapshot> snapshot_;
  bool ever_polled_{false};
  bool comm_fault_{false};
  std::string comm_error_;
  HostTimestamp fault_raised_at_{};
  HostTimestamp last_valid_observed_at_{};
  std::string fw_summary_{"psb_v4"};
  DomainHealth computed_health_{DomainHealth::kOk};
  std::vector<AlarmRecord> alarms_;
};

// ============================================================================
// 3. PsbExtEnvBackend ("psb_ext_env"): Shared jw_hvb EXT_ENV (BME280) reader
// ============================================================================

class PsbExtEnvBackend final : public IEnvBackend {
 public:
  static std::unique_ptr<PsbExtEnvBackend> Create(const BackendBuildContext& ctx,
                                                  std::string& error_out) {
    Json p = Json::parse(ctx.params_json.empty() ? "{}" : ctx.params_json, nullptr, false);
    if (!p.is_object() || !p.contains("board") || !p["board"].is_string() ||
        p["board"].get<std::string>().empty()) {
      error_out = "psb_ext_env requires non-empty string params.board";
      return nullptr;
    }
    const std::string board_id = p["board"].get<std::string>();
    const std::string zone =
        p.value("zone", ExtractDomainZoneOrInstance(ctx.domain_instance, "internal"));
    auto reg = EnsureBoardRegistry(ctx);
    return std::unique_ptr<PsbExtEnvBackend>(
        new PsbExtEnvBackend(ctx.domain_instance, ctx.target_id, zone, std::move(reg), board_id));
  }

  [[nodiscard]] std::string backend_id() const override { return "psb_ext_env"; }
  [[nodiscard]] std::string backend_version() const override { return fw_summary_; }
  [[nodiscard]] std::string hardware_model() const override { return "jw_hvb_ext_env_bme280"; }

  void DescribeCapabilities(muon::v1::DomainBackendCapabilities& out) const override {
    IDomainBackend::DescribeCapabilities(out);
    out.set_instance_id(identity_.instance_id);
    out.set_channel_count(1U);
    out.add_channel_ids(zone_);
    for (const auto& f : identity_.capabilities) {
      out.add_features(f);
    }
    for (const char* mf : {"temperature_c", "humidity_rh", "dewpoint_c"}) {
      out.add_measured_fields(mf);
    }
    if (pressure_kpa_.has_value()) {
      out.add_measured_fields("pressure_kpa");
    }
  }

  bool Step(double /*dt_s*/,
            bool /*maintenance_bypass_active*/,
            const LocalEnvFeed* /*local_env*/,
            std::string& error_out) override {
    std::shared_ptr<const PsbPollSnapshot> snap;
    std::string berr;
    // Share recent poll from sibling psb_hv within 180 ms (zero duplicate RS-485 reads!).
    if (!sessions_->PollPsbBoard(board_id_, /*max_age_ms=*/180, snap, berr) || !snap) {
      comm_fault_ = true;
      comm_error_ = berr.empty() ? ("failed to poll PSB EXT_ENV board '" + board_id_ + "'") : berr;
      if (fault_raised_at_.utc_ns == 0ULL) {
        fault_raised_at_ = MakeCurrentHostTimestamp();
      }
      error_out = comm_error_;
      return false;
    }

    comm_fault_ = false;
    comm_error_.clear();
    fw_summary_ = snap->poll.board.variantName + "@v" + snap->poll.board.fwVersionString;

    const auto& env = snap->poll.environment;
    if (!env.hasExtSensor || !env.extDataValid || !env.extTempC.has_value() ||
        !env.extHumidityPct.has_value()) {
      sensor_invalid_ = true;
      sensor_error_ = !env.hasExtSensor
                          ? ("board '" + board_id_ + "' does not advertise SYS_CAP_EXT_ENV_SENSOR")
                          : ("board '" + board_id_ + "' EXT_ENV data invalid/stale (status=0x" +
                             std::to_string(env.extStatusFlags) + ")");
      if (fault_raised_at_.utc_ns == 0ULL) {
        fault_raised_at_ = MakeCurrentHostTimestamp();
      }
      error_out = sensor_error_;
      return false;
    }

    sensor_invalid_ = false;
    sensor_error_.clear();
    ever_polled_ = true;
    last_valid_observed_at_ = snap->observed_at;
    temperature_c_ = *env.extTempC;
    humidity_rh_ = *env.extHumidityPct;
    dewpoint_c_ = EnvController::ComputeMagnusDewpointC(temperature_c_, humidity_rh_);
    if (env.extPressureHpa.has_value()) {
      pressure_kpa_ = (*env.extPressureHpa) * 0.1;  // hPa -> kPa
    } else {
      pressure_kpa_.reset();
    }
    return true;
  }

  void FillStatus(muon::v1::EnvStatus& out) const override {
    FillDomainProtoIdentity(identity_, backend_id(), backend_version(), out.mutable_identity());
    out.set_health(ToDomainProtoHealth(health()));
    FillDomainProtoTimestamp(ever_polled_ ? last_valid_observed_at_ : HostTimestamp{},
                             out.mutable_observed_at());
    out.set_zone(zone_);
    out.set_temperature_c(temperature_c_);
    out.set_humidity_rh(humidity_rh_);
    out.set_dewpoint_c(dewpoint_c_);
    if (pressure_kpa_.has_value()) {
      out.set_pressure_kpa(*pressure_kpa_);
    }

    if (comm_fault_ || sensor_invalid_ || !ever_polled_) {
      auto* rec = out.add_alarms();
      rec->set_alarm_id(identity_.instance_id + "-ext-env");
      rec->set_severity(muon::v1::HEALTH_FAULT);
      rec->set_code(comm_fault_ ? "COMM_LOST"
                                : (sensor_invalid_ ? "EXT_ENV_NOT_VALID" : "COMM_PENDING"));
      rec->set_message(comm_fault_ ? comm_error_
                                   : (sensor_invalid_ ? sensor_error_
                                                      : "Awaiting initial PSB EXT_ENV poll"));
      const HostTimestamp ts =
          (fault_raised_at_.utc_ns != 0ULL) ? fault_raised_at_ : MakeCurrentHostTimestamp();
      FillDomainProtoTimestamp(ts, rec->mutable_raised_at());
      rec->set_latched(true);
      rec->set_acknowledged(false);
    }
  }

  bool SafetyPreempt(muon::v1::SafetyPreemptionVerb /*verb*/,
                     std::string_view /*reason*/,
                     std::string& /*error_out*/) override {
    return true;
  }

  [[nodiscard]] std::string state_summary() const override { return ToString(health()); }
  [[nodiscard]] DomainHealth health() const noexcept override {
    if (comm_fault_ || sensor_invalid_ || !ever_polled_) {
      return DomainHealth::kFault;
    }
    return DomainHealth::kOk;
  }

 private:
  PsbExtEnvBackend(std::string domain_instance,
                   std::string target_id,
                   std::string zone,
                   std::shared_ptr<BoardSessionRegistry> sessions,
                   std::string board_id)
      : zone_(std::move(zone)),
        sessions_(std::move(sessions)),
        board_id_(std::move(board_id)) {
    identity_.domain = "env";
    identity_.instance_id = std::move(domain_instance);
    identity_.target_id = std::move(target_id);
    identity_.capabilities = {
        "temperature_humidity_pressure",
        "magnus_dewpoint",
        "shared_psb_board_session",
    };
  }

  ServiceIdentity identity_;
  std::string zone_;
  std::shared_ptr<BoardSessionRegistry> sessions_;
  std::string board_id_;

  bool ever_polled_{false};
  bool comm_fault_{false};
  bool sensor_invalid_{false};
  std::string comm_error_;
  std::string sensor_error_;
  HostTimestamp fault_raised_at_{};
  HostTimestamp last_valid_observed_at_{};
  std::string fw_summary_{"psb_v4"};
  double temperature_c_{0.0};
  double humidity_rh_{0.0};
  double dewpoint_c_{0.0};
  std::optional<double> pressure_kpa_;
};

}  // namespace

void RegisterBuiltinPsbBackends(DomainBackendRegistry& registry) {
  {
    muon::component::ComponentMeta meta{};
    meta.kind = muon::component::ComponentKind::kDomainBackend;
    meta.type_id = "psb_hv";
    meta.display_name = "PSB Protocol v4.x Multi-Board HV Backend";
    meta.category = "psb_v4";
    meta.description =
        "In-process Psb::Sdk HV backend supporting N-board channel aggregation (jw_hvb)";
    meta.param_schema.json_schema = R"({
      "type": "object",
      "properties": {
        "board": { "type": "string" },
        "channel_count": { "type": "integer", "minimum": 1, "maximum": 16 },
        "channels": {
          "type": "array",
          "minItems": 1,
          "items": {
            "type": "object",
            "required": ["id", "board", "ch"],
            "properties": {
              "id": { "type": "string", "minLength": 1 },
              "role": { "type": "string" },
              "board": { "type": "string", "minLength": 1 },
              "ch": { "type": "integer", "minimum": 0 },
              "polarity": { "type": "string", "enum": ["positive", "negative"] }
            }
          }
        }
      }
    })";
    (void)registry.Register(std::move(meta), &PsbHvBackend::Create);
  }

  {
    muon::component::ComponentMeta meta{};
    meta.kind = muon::component::ComponentKind::kDomainBackend;
    meta.type_id = "psb_lv";
    meta.display_name = "PSB Protocol v4.x Capability-Driven LV Backend";
    meta.category = "psb_v4";
    meta.description =
        "In-process Psb::Sdk LV backend with capability-derived protected rails (jw_lvb)";
    meta.param_schema.json_schema = R"({
      "type": "object",
      "required": ["board"],
      "properties": {
        "board": { "type": "string", "minLength": 1 },
        "rails": {
          "type": "array",
          "items": {
            "type": "object",
            "required": ["ch", "id"],
            "properties": {
              "ch": { "type": "integer", "minimum": 0 },
              "id": { "type": "string", "minLength": 1 },
              "label": { "type": "string" },
              "nominal_voltage_v": { "type": "number" },
              "policy_protected_on": { "type": "boolean" },
              "protected_on": { "type": "boolean" }
            }
          }
        }
      }
    })";
    (void)registry.Register(std::move(meta), &PsbLvBackend::Create);
  }

  {
    muon::component::ComponentMeta meta{};
    meta.kind = muon::component::ComponentKind::kDomainBackend;
    meta.type_id = "psb_ext_env";
    meta.display_name = "PSB Protocol v4.x Shared EXT_ENV (BME280) Backend";
    meta.category = "psb_v4";
    meta.description =
        "In-process Psb::Sdk environment backend sharing a jw_hvb board session with zero extra polls";
    meta.param_schema.json_schema = R"({
      "type": "object",
      "required": ["board"],
      "properties": {
        "board": { "type": "string", "minLength": 1 },
        "zone": { "type": "string" },
        "pause_i2c_during_physics": { "type": "boolean" }
      }
    })";
    (void)registry.Register(std::move(meta), &PsbExtEnvBackend::Create);
  }
}

}  // namespace muon::domains
