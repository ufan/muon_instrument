#include "muon/domains/domain_backend.hh"
#include "muon/domains/domain_server.hh"

#include <algorithm>
#include <cmath>
#include <limits>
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

muon::v1::SyncState ToProtoSyncState(std::string_view s) noexcept {
  if (s == "synced_ptp") return muon::v1::SYNC_STATE_PTP;
  if (s == "synced_gnss") return muon::v1::SYNC_STATE_GNSS;
  if (s == "holdover") return muon::v1::SYNC_STATE_HOLDOVER;
  if (s == "unsynced") return muon::v1::SYNC_STATE_UNSYNCED;
  return muon::v1::SYNC_STATE_NTP;
}

muon::v1::HvChannelState ToProtoHvState(std::string_view st) noexcept {
  if (st == "off") return muon::v1::HV_STATE_OFF;
  if (st == "ramping_up") return muon::v1::HV_STATE_RAMPING_UP;
  if (st == "on") return muon::v1::HV_STATE_ON;
  if (st == "ramping_down") return muon::v1::HV_STATE_RAMPING_DOWN;
  if (st == "tripped") return muon::v1::HV_STATE_TRIPPED;
  return muon::v1::HV_STATE_UNSPECIFIED;
}

muon::v1::GasMode ToProtoGasMode(std::string_view m) noexcept {
  if (m == "continuous") return muon::v1::GAS_MODE_CONTINUOUS;
  if (m == "auto_cycle") return muon::v1::GAS_MODE_AUTO_CYCLE;
  if (m == "closed") return muon::v1::GAS_MODE_CLOSED;
  if (m == "purge") return muon::v1::GAS_MODE_PURGE;
  return muon::v1::GAS_MODE_UNSPECIFIED;
}

muon::v1::PressureProtectionState ToProtoPressureState(std::string_view s) noexcept {
  if (s == "normal") return muon::v1::PRESSURE_PROT_NORMAL;
  if (s == "warn_high") return muon::v1::PRESSURE_PROT_WARN_HIGH;
  if (s == "relief_valve_forced_open") return muon::v1::PRESSURE_PROT_RELIEF_VALVE_FORCED_OPEN;
  if (s == "inlet_forced_closed") return muon::v1::PRESSURE_PROT_INLET_FORCED_CLOSED;
  return muon::v1::PRESSURE_PROT_UNSPECIFIED;
}

// Fail-closed liveness tracker shared across all hardware-bound Gen-1 backends ([P0-1], ADR-030 §2).
struct HardwareLivenessTracker {
  bool hardware_mode{false};
  bool unbound{false};
  bool comm_fault{false};
  bool ever_polled{false};
  std::string fault_code{"BACKEND_UNBOUND"};
  std::string fault_message{"Hardware backend has no bound device adapter"};
  HostTimestamp fault_raised_at{};
  HostTimestamp last_valid_observed_at{};

  void MarkUnbound(std::string_view domain_instance) {
    hardware_mode = true;
    unbound = true;
    comm_fault = true;
    fault_code = "BACKEND_UNBOUND";
    fault_message = "No hardware device binding configured for domain '" +
                    std::string(domain_instance) + "'";
    if (fault_raised_at.utc_ns == 0ULL) {
      fault_raised_at = MakeCurrentHostTimestamp();
    }
  }

  void MarkCommError(std::string_view code, const std::string& msg) {
    if (!comm_fault || fault_code != code) {
      fault_raised_at = MakeCurrentHostTimestamp();
    }
    comm_fault = true;
    fault_code = std::string(code);
    fault_message = msg.empty() ? std::string("Hardware Modbus communication failure") : msg;
  }

  void MarkPollOk(const HostTimestamp& ts) {
    if (!unbound) {
      comm_fault = false;
      fault_message.clear();
      ever_polled = true;
      last_valid_observed_at = ts;
    }
  }

  [[nodiscard]] bool is_faulted() const noexcept { return hardware_mode && (unbound || comm_fault); }

  [[nodiscard]] HostTimestamp EffectiveObservedAt(const HostTimestamp& ctrl_ts) const noexcept {
    if (!hardware_mode) {
      return ctrl_ts;
    }
    return ever_polled ? last_valid_observed_at : HostTimestamp{};
  }

  [[nodiscard]] DomainHealth EffectiveHealth(DomainHealth ctrl_h) const noexcept {
    if (!hardware_mode) {
      return ctrl_h;
    }
    if (is_faulted() || !ever_polled) {
      return DomainHealth::kFault;
    }
    return ctrl_h;
  }

  void AppendFaultAlarm(std::string_view domain_instance,
                        google::protobuf::RepeatedPtrField<muon::v1::AlarmRecord>* dst) const {
    if (!hardware_mode || (!is_faulted() && ever_polled) || dst == nullptr) {
      return;
    }
    auto* rec = dst->Add();
    rec->set_alarm_id(std::string(domain_instance) + "-hw-liveness");
    rec->set_severity(muon::v1::HEALTH_FAULT);
    rec->set_code(is_faulted() ? fault_code : "COMM_PENDING");
    rec->set_message(is_faulted() ? fault_message : "Awaiting initial hardware poll");
    const HostTimestamp ts =
        (fault_raised_at.utc_ns != 0ULL) ? fault_raised_at : MakeCurrentHostTimestamp();
    FillDomainProtoTimestamp(ts, rec->mutable_raised_at());
    rec->set_latched(true);
    rec->set_acknowledged(false);
  }
};

enum class HostControllerFlavor : std::uint8_t {
  kSim = 0,
  kTraceReplay = 1,
  kGen1Modbus = 2,
};

const char* FlavorBackendId(HostControllerFlavor f) noexcept {
  switch (f) {
    case HostControllerFlavor::kSim:
      return "sim";
    case HostControllerFlavor::kTraceReplay:
      return "trace_replay";
    case HostControllerFlavor::kGen1Modbus:
      return "gen1_modbus";
  }
  return "sim";
}

// ============================================================================
// Quarantined Host-Controller Backends (sim / trace_replay / gen1_modbus)
// ============================================================================

class HostLvBackend final : public ILvBackend {
 public:
  HostLvBackend(const BackendBuildContext& ctx, HostControllerFlavor flavor)
      : domain_instance_(ctx.domain_instance),
        read_only_(ctx.read_only),
        flavor_(flavor),
        ctrl_(ctx.domain_instance, ctx.target_id),
        modbus_(ctx.legacy_adapters.lv_modbus),
        trace_(ctx.trace_cursor ? ctx.trace_cursor : ctx.legacy_adapters.trace_cursor) {
    if (flavor_ == HostControllerFlavor::kGen1Modbus) {
      liveness_.hardware_mode = true;
      if (!modbus_ && ctx.device_map != nullptr) {
        const auto bind = BuildModbusAdaptersFromDeviceMap(
            *ctx.device_map, ctx.domain_instance, ctx.sim_bus, ctx.sim_buses_by_id);
        modbus_ = bind.lv_modbus;
      }
      if (!modbus_) {
        liveness_.MarkUnbound(domain_instance_);
      }
    } else if (flavor_ == HostControllerFlavor::kTraceReplay && trace_) {
      if (const auto opt = trace_->CurrentFrame(); opt.has_value()) {
        const auto in = MakeLvInputsFromTrace(*opt, ctrl_);
        (void)ctrl_.Step(0.0, &in);
      }
    }
  }

  [[nodiscard]] std::string backend_id() const override { return FlavorBackendId(flavor_); }
  [[nodiscard]] std::string backend_version() const override { return "1.0"; }
  [[nodiscard]] std::string hardware_model() const override {
    return (flavor_ == HostControllerFlavor::kGen1Modbus) ? "gen1_lv_10ch" : FlavorBackendId(flavor_);
  }
  [[nodiscard]] bool is_simulated() const noexcept override {
    return flavor_ == HostControllerFlavor::kSim;
  }
  [[nodiscard]] bool is_read_only() const noexcept override { return read_only_; }

  void DescribeCapabilities(muon::v1::DomainBackendCapabilities& out) const override {
    IDomainBackend::DescribeCapabilities(out);
    out.set_instance_id(domain_instance_);
    out.set_channel_count(static_cast<std::uint32_t>(ctrl_.rails().size()));
    for (const auto& r : ctrl_.rails()) {
      out.add_channel_ids(r.rail_id);
      if (r.protected_on) {
        out.add_protected_channel_ids(r.rail_id);
      }
    }
    for (const char* f :
         {"set_rail", "all_off", "protected_rails", "rail_vi_telemetry", "safe_standby", "abort"}) {
      out.add_features(f);
    }
    for (const char* mf : {"enabled", "voltage_v", "current_a", "nominal_voltage_v"}) {
      out.add_measured_fields(mf);
    }
    if (!read_only_) {
      out.add_writable_fields("enable");
    }
    auto* lim = out.add_numeric_limits();
    lim->set_key("voltage_v");
    lim->set_min_value(0.0);
    lim->set_max_value(15.0);
    lim->set_step(0.001);
    lim->set_unit("V");
  }

  bool Step(double dt_s,
            bool /*maintenance_bypass_active*/,
            const LocalEnvFeed* /*local_env*/,
            std::string& error_out) override {
    if (flavor_ == HostControllerFlavor::kGen1Modbus) {
      if (!modbus_) {
        error_out = liveness_.fault_message;
        return false;
      }
      LvPlantInputs in{};
      if (!modbus_->PollInputs(in, error_out)) {
        liveness_.MarkCommError("COMM_LOST", error_out);
        return false;
      }
      if (!adopted_initial_hw_) {
        ctrl_.AdoptHardwareState(in);
        adopted_initial_hw_ = true;
      }
      const auto out = ctrl_.Step(dt_s, &in);
      if (!read_only_) {
        std::string werr;
        if (!modbus_->ApplyOutputs(out, werr)) {
          error_out = werr;
          liveness_.MarkCommError("COMM_WRITE_FAILED", werr);
          return false;
        }
      }
      liveness_.MarkPollOk(ctrl_.observed_at());
      return true;
    }

    if (flavor_ == HostControllerFlavor::kTraceReplay) {
      if (trace_) {
        if (const auto opt = trace_->CurrentFrame(); opt.has_value()) {
          const auto in = MakeLvInputsFromTrace(*opt, ctrl_);
          (void)ctrl_.Step(dt_s, &in);
          return true;
        }
      }
      (void)ctrl_.Step(dt_s, nullptr);
      return true;
    }

    (void)ctrl_.Step(dt_s, nullptr);
    return true;
  }

  void FillStatus(muon::v1::LvStatus& out) const override {
    FillDomainProtoIdentity(ctrl_.identity(), backend_id(), backend_version(),
                            out.mutable_identity());
    out.set_health(ToDomainProtoHealth(health()));
    FillDomainProtoTimestamp(liveness_.EffectiveObservedAt(ctrl_.observed_at()),
                             out.mutable_observed_at());
    for (const auto& r : ctrl_.rails()) {
      auto* pr = out.add_rails();
      pr->set_rail_id(r.rail_id);
      pr->set_label(r.label);
      pr->set_protected_on(r.protected_on);
      pr->set_enabled(r.enabled);
      pr->set_voltage_v(r.voltage_v);
      pr->set_current_a(r.current_a);
      pr->set_nominal_voltage_v(r.nominal_voltage_v);
      pr->set_tripped(false);
    }
    FillDomainProtoAlarms(ctrl_.alarms(), out.mutable_alarms());
    liveness_.AppendFaultAlarm(domain_instance_, out.mutable_alarms());
  }

  bool SetRail(std::string_view rail_id,
               bool enable,
               std::string& error_code,
               std::string& error_msg) override {
    std::optional<double> prev_v;
    std::optional<double> prev_i;
    if (flavor_ == HostControllerFlavor::kGen1Modbus) {
      if (const auto* r = ctrl_.FindRail(rail_id)) {
        prev_v = r->voltage_v;
        prev_i = r->current_a;
      }
    }
    if (!ctrl_.SetRail(rail_id, enable, error_code, error_msg)) {
      return false;
    }
    if (flavor_ == HostControllerFlavor::kGen1Modbus) {
      // Do not overwrite hardware telemetry or pass if hardware write fails.
      if (!modbus_) {
        error_code = "BACKEND_UNBOUND";
        error_msg = liveness_.fault_message;
        return false;
      }
      if (!read_only_) {
        std::string werr;
        if (!modbus_->ApplyOutputs(ctrl_.CurrentPlantOutputs(), werr)) {
          liveness_.MarkCommError("COMM_WRITE_FAILED", werr);
          error_code = "COMM_WRITE_FAILED";
          error_msg = werr;
          return false;
        }
      }
      (void)prev_v;
      (void)prev_i;
    }
    return true;
  }

  bool AllOff(std::string_view /*reason*/,
              std::string& error_code,
              std::string& error_msg) override {
    ctrl_.SafeStandby();
    if (flavor_ == HostControllerFlavor::kGen1Modbus && !read_only_) {
      if (!modbus_) {
        error_code = "BACKEND_UNBOUND";
        error_msg = liveness_.fault_message;
        return false;
      }
      std::string werr;
      if (!modbus_->ApplyOutputs(ctrl_.CurrentPlantOutputs(), werr)) {
        liveness_.MarkCommError("COMM_WRITE_FAILED", werr);
        error_code = "COMM_WRITE_FAILED";
        error_msg = werr;
        return false;
      }
    }
    return true;
  }

  bool SafetyPreempt(muon::v1::SafetyPreemptionVerb verb,
                     std::string_view /*reason*/,
                     std::string& error_out) override {
    if (verb == muon::v1::SAFETY_PREEMPTION_ABORT) {
      ctrl_.Abort();
    } else {
      ctrl_.SafeStandby();
    }
    if (flavor_ == HostControllerFlavor::kGen1Modbus && !read_only_) {
      if (!modbus_) {
        error_out = liveness_.fault_message;
        return false;
      }
      if (!modbus_->ApplyOutputs(ctrl_.CurrentPlantOutputs(), error_out)) {
        liveness_.MarkCommError("COMM_WRITE_FAILED", error_out);
        return false;
      }
    }
    return true;
  }

  [[nodiscard]] std::string state_summary() const override { return ctrl_.state_summary(); }
  [[nodiscard]] DomainHealth health() const noexcept override {
    return liveness_.EffectiveHealth(ctrl_.health());
  }

 private:
  std::string domain_instance_;
  bool read_only_{false};
  HostControllerFlavor flavor_;
  LvController ctrl_;
  std::shared_ptr<Gen1LvModbusAdapter> modbus_;
  std::shared_ptr<hal::TraceReplayCursor> trace_;
  bool adopted_initial_hw_{false};
  HardwareLivenessTracker liveness_;
};

class HostHvBackend final : public IHvBackend {
 public:
  HostHvBackend(const BackendBuildContext& ctx, HostControllerFlavor flavor)
      : domain_instance_(ctx.domain_instance),
        read_only_(ctx.read_only),
        flavor_(flavor),
        ctrl_(ctx.domain_instance, ctx.target_id),
        modbus_(ctx.legacy_adapters.hv_modbus),
        local_env_modbus_(ctx.legacy_adapters.hv_local_env_modbus),
        trace_(ctx.trace_cursor ? ctx.trace_cursor : ctx.legacy_adapters.trace_cursor) {
    if (flavor_ == HostControllerFlavor::kGen1Modbus) {
      liveness_.hardware_mode = true;
      if (!modbus_ && ctx.device_map != nullptr) {
        const auto bind = BuildModbusAdaptersFromDeviceMap(
            *ctx.device_map, ctx.domain_instance, ctx.sim_bus, ctx.sim_buses_by_id,
            ctx.suppress_cross_bus_local_env_modbus);
        modbus_ = bind.hv_modbus;
        if (!local_env_modbus_ && !ctx.suppress_cross_bus_local_env_modbus) {
          local_env_modbus_ = bind.hv_local_env_modbus;
        }
      }
      if (!modbus_) {
        liveness_.MarkUnbound(domain_instance_);
      }
    } else if (flavor_ == HostControllerFlavor::kTraceReplay && trace_) {
      if (const auto opt = trace_->CurrentFrame(); opt.has_value()) {
        const auto in = MakeHvInputsFromTrace(*opt);
        (void)ctrl_.Step(0.0, &in);
      }
    }
  }

  [[nodiscard]] std::string backend_id() const override { return FlavorBackendId(flavor_); }
  [[nodiscard]] std::string backend_version() const override { return "1.0"; }
  [[nodiscard]] std::string hardware_model() const override {
    return (flavor_ == HostControllerFlavor::kGen1Modbus) ? "gen1_hv_4ch" : FlavorBackendId(flavor_);
  }
  [[nodiscard]] bool is_simulated() const noexcept override {
    return flavor_ == HostControllerFlavor::kSim;
  }
  [[nodiscard]] bool is_read_only() const noexcept override { return read_only_; }
  [[nodiscard]] bool NeedsRemoteLocalEnv() const noexcept override {
    return local_env_modbus_ == nullptr;
  }

  void DescribeCapabilities(muon::v1::DomainBackendCapabilities& out) const override {
    IDomainBackend::DescribeCapabilities(out);
    out.set_instance_id(domain_instance_);
    out.set_channel_count(static_cast<std::uint32_t>(ctrl_.channels().size()));
    for (const auto& ch : ctrl_.channels()) {
      out.add_channel_ids(ch.channel_id);
    }
    for (const char* f : {"set_channel", "ramp_control", "current_limit", "trip_reset",
                          "local_env_interlock", "polarity:positive", "safe_standby", "abort"}) {
      out.add_features(f);
    }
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
    add_lim("setpoint_v", 0.0, 2000.0, 0.1, "V");
    add_lim("ramp_up_v_per_s", 0.1, 500.0, 0.1, "V/s");
    add_lim("ramp_down_v_per_s", 0.1, 1000.0, 0.1, "V/s");
    add_lim("current_limit_na", 0.0, 200000000.0, 1.0, "nA");
  }

  bool Step(double dt_s,
            bool /*maintenance_bypass_active*/,
            const LocalEnvFeed* local_env,
            std::string& error_out) override {
    if (flavor_ == HostControllerFlavor::kGen1Modbus) {
      if (!modbus_) {
        error_out = liveness_.fault_message;
        return false;
      }
      if (!adopted_initial_hw_) {
        HvPlantOutputs initial_cfg{};
        if (!modbus_->PollInitialConfig(initial_cfg, error_out)) {
          liveness_.MarkCommError("COMM_LOST", error_out);
          return false;
        }
        ctrl_.AdoptHardwareConfig(initial_cfg);
        adopted_initial_hw_ = true;
      }
      HvPlantInputs in{};
      if (!modbus_->PollInputs(in, error_out)) {
        // Never allow auxiliary local_env feeds to mask a dead HV RS-485 link ([P0-1])!
        liveness_.MarkCommError("COMM_LOST", error_out);
        return false;
      }
      if (local_env_modbus_) {
        EnvPlantInputs ein{};
        std::string eerr;
        if (local_env_modbus_->PollInputs(ein, eerr)) {
          in.has_local_env = true;
          in.local_temp_c = ein.temperature_c;
          in.local_humidity_rh = ein.humidity_rh;
        }
      } else if (local_env != nullptr && local_env->valid) {
        in.has_local_env = true;
        in.local_temp_c = local_env->temperature_c;
        in.local_humidity_rh = local_env->humidity_rh;
      }
      const auto out = ctrl_.Step(dt_s, &in);
      if (!read_only_) {
        std::string werr;
        if (!modbus_->ApplyOutputs(out, werr)) {
          error_out = werr;
          liveness_.MarkCommError("COMM_WRITE_FAILED", werr);
          return false;
        }
      }
      liveness_.MarkPollOk(ctrl_.observed_at());
      return true;
    }

    HvPlantInputs in{};
    const HvPlantInputs* pin = nullptr;
    if (flavor_ == HostControllerFlavor::kTraceReplay && trace_) {
      if (const auto opt = trace_->CurrentFrame(); opt.has_value()) {
        in = MakeHvInputsFromTrace(*opt);
        pin = &in;
      }
    }
    if (local_env_modbus_) {
      EnvPlantInputs ein{};
      std::string eerr;
      if (local_env_modbus_->PollInputs(ein, eerr)) {
        in.has_local_env = true;
        in.local_temp_c = ein.temperature_c;
        in.local_humidity_rh = ein.humidity_rh;
        if (pin == nullptr) {
          in.observed_utc_ns = ein.observed_utc_ns;
          pin = &in;
        }
      }
    } else if (local_env != nullptr && local_env->valid) {
      in.has_local_env = true;
      in.local_temp_c = local_env->temperature_c;
      in.local_humidity_rh = local_env->humidity_rh;
      if (pin == nullptr) {
        in.observed_utc_ns = local_env->observed_utc_ns;
        pin = &in;
      }
    }
    (void)ctrl_.Step(dt_s, pin);
    return true;
  }

  void FillStatus(muon::v1::HvStatus& out) const override {
    FillDomainProtoIdentity(ctrl_.identity(), backend_id(), backend_version(),
                            out.mutable_identity());
    out.set_health(ToDomainProtoHealth(health()));
    FillDomainProtoTimestamp(liveness_.EffectiveObservedAt(ctrl_.observed_at()),
                             out.mutable_observed_at());
    for (const auto& ch : ctrl_.channels()) {
      auto* pc = out.add_channels();
      pc->set_channel_id(ch.channel_id);
      pc->set_role(ch.role);
      pc->set_state(ToProtoHvState(ch.state));
      pc->set_setpoint_v(ch.setpoint_v);
      pc->set_voltage_v(ch.voltage_v);
      pc->set_current_na(ch.current_na);
      pc->set_ramp_up_v_per_s(ch.ramp_up_v_per_s);
      pc->set_ramp_down_v_per_s(ch.ramp_down_v_per_s);
      pc->set_current_limit_na(ch.current_limit_na);
      pc->set_current_limit_enabled(ch.current_limit_enabled);
      pc->set_tripped(ch.tripped);
      pc->set_polarity(muon::v1::HV_POLARITY_POSITIVE);
    }
    FillDomainProtoAlarms(ctrl_.alarms(), out.mutable_alarms());
    liveness_.AppendFaultAlarm(domain_instance_, out.mutable_alarms());
    out.set_local_env_interlocked(ctrl_.local_env_interlocked());
  }

  bool SetChannel(std::string_view channel_id,
                  std::optional<bool> enable,
                  const HvChannelConfigUpdate& update,
                  std::string& error_code,
                  std::string& error_msg) override {
    HvChannelConfigUpdate eff = update;
    if (enable.has_value() && !*enable) {
      eff.setpoint_v = 0.0;
    }
    if (!ctrl_.SetChannel(channel_id, eff, error_code, error_msg)) {
      return false;
    }
    if (flavor_ == HostControllerFlavor::kGen1Modbus && !read_only_) {
      if (!modbus_) {
        error_code = "BACKEND_UNBOUND";
        error_msg = liveness_.fault_message;
        return false;
      }
      std::string werr;
      if (!modbus_->ApplyOutputs(ctrl_.CurrentPlantOutputs(), werr)) {
        liveness_.MarkCommError("COMM_WRITE_FAILED", werr);
        error_code = "COMM_WRITE_FAILED";
        error_msg = werr;
        return false;
      }
    }
    return true;
  }

  bool RampAllOff(std::string_view /*reason*/,
                  std::string& error_code,
                  std::string& error_msg) override {
    ctrl_.SafeStandby();
    if (flavor_ == HostControllerFlavor::kGen1Modbus && !read_only_) {
      if (!modbus_) {
        error_code = "BACKEND_UNBOUND";
        error_msg = liveness_.fault_message;
        return false;
      }
      std::string werr;
      if (!modbus_->ApplyOutputs(ctrl_.CurrentPlantOutputs(), werr)) {
        liveness_.MarkCommError("COMM_WRITE_FAILED", werr);
        error_code = "COMM_WRITE_FAILED";
        error_msg = werr;
        return false;
      }
    }
    return true;
  }

  bool ClearTrip(std::string_view channel_id_or_all,
                 std::string& error_code,
                 std::string& error_msg) override {
    if (!ctrl_.ClearTrip(channel_id_or_all, error_code, error_msg)) {
      return false;
    }
    if (flavor_ == HostControllerFlavor::kGen1Modbus && !read_only_) {
      if (!modbus_) {
        error_code = "BACKEND_UNBOUND";
        error_msg = liveness_.fault_message;
        return false;
      }
      std::string werr;
      if (!modbus_->ApplyOutputs(ctrl_.CurrentPlantOutputs(), werr)) {
        liveness_.MarkCommError("COMM_WRITE_FAILED", werr);
        error_code = "COMM_WRITE_FAILED";
        error_msg = werr;
        return false;
      }
    }
    return true;
  }

  bool SafetyPreempt(muon::v1::SafetyPreemptionVerb verb,
                     std::string_view /*reason*/,
                     std::string& error_out) override {
    if (verb == muon::v1::SAFETY_PREEMPTION_ABORT) {
      ctrl_.Abort();
    } else {
      ctrl_.SafeStandby();
    }
    if (flavor_ == HostControllerFlavor::kGen1Modbus && !read_only_) {
      if (!modbus_) {
        error_out = liveness_.fault_message;
        return false;
      }
      if (!modbus_->ApplyOutputs(ctrl_.CurrentPlantOutputs(), error_out)) {
        liveness_.MarkCommError("COMM_WRITE_FAILED", error_out);
        return false;
      }
    }
    return true;
  }

  [[nodiscard]] std::string state_summary() const override { return ctrl_.state_summary(); }
  [[nodiscard]] DomainHealth health() const noexcept override {
    return liveness_.EffectiveHealth(ctrl_.health());
  }

 private:
  std::string domain_instance_;
  bool read_only_{false};
  HostControllerFlavor flavor_;
  HvController ctrl_;
  std::shared_ptr<Gen1HvModbusAdapter> modbus_;
  std::shared_ptr<Gen1EnvModbusAdapter> local_env_modbus_;
  std::shared_ptr<hal::TraceReplayCursor> trace_;
  bool adopted_initial_hw_{false};
  HardwareLivenessTracker liveness_;
};

class HostGasBackend final : public IGasBackend {
 public:
  HostGasBackend(const BackendBuildContext& ctx, HostControllerFlavor flavor)
      : domain_instance_(ctx.domain_instance),
        read_only_(ctx.read_only),
        flavor_(flavor),
        ctrl_(ctx.domain_instance, ctx.target_id),
        modbus_(ctx.legacy_adapters.gas_modbus),
        trace_(ctx.trace_cursor ? ctx.trace_cursor : ctx.legacy_adapters.trace_cursor) {
    if (flavor_ == HostControllerFlavor::kGen1Modbus) {
      liveness_.hardware_mode = true;
      if (!modbus_ && ctx.device_map != nullptr) {
        const auto bind = BuildModbusAdaptersFromDeviceMap(
            *ctx.device_map, ctx.domain_instance, ctx.sim_bus, ctx.sim_buses_by_id);
        modbus_ = bind.gas_modbus;
      }
      if (!modbus_) {
        liveness_.MarkUnbound(domain_instance_);
      }
    } else if (flavor_ == HostControllerFlavor::kTraceReplay && trace_) {
      if (const auto opt = trace_->CurrentFrame(); opt.has_value()) {
        const auto in = MakeGasInputsFromTrace(*opt);
        (void)ctrl_.Step(0.0, &in);
      }
    }
  }

  [[nodiscard]] std::string backend_id() const override { return FlavorBackendId(flavor_); }
  [[nodiscard]] std::string backend_version() const override { return "1.0"; }
  [[nodiscard]] std::string hardware_model() const override {
    return (flavor_ == HostControllerFlavor::kGen1Modbus) ? "gen1_gas_mfc+usrio"
                                                          : FlavorBackendId(flavor_);
  }
  [[nodiscard]] bool is_simulated() const noexcept override {
    return flavor_ == HostControllerFlavor::kSim;
  }
  [[nodiscard]] bool is_read_only() const noexcept override { return read_only_; }

  void DescribeCapabilities(muon::v1::DomainBackendCapabilities& out) const override {
    IDomainBackend::DescribeCapabilities(out);
    out.set_instance_id(domain_instance_);
    out.set_channel_count(1U);
    out.add_channel_ids("mfc0");
    const bool has_pressure =
        (flavor_ != HostControllerFlavor::kGen1Modbus) ||
        (modbus_ != nullptr && modbus_->pressure_sensor_installed());
    for (const char* f : {"set_flow", "stop_flow", "auto_cycle", "outlet_flow_meter",
                          "safe_standby", "abort"}) {
      out.add_features(f);
    }
    if (has_pressure) {
      out.add_features("box_pressure_sensor");
    }
    out.add_supported_modes("CONTINUOUS");
    out.add_supported_modes("AUTO_CYCLE");
    out.add_supported_modes("CLOSED");
    if (flavor_ != HostControllerFlavor::kGen1Modbus) {
      out.add_supported_modes("PURGE");
    }
    for (const char* mf : {"flow_in_sccm", "flow_set_sccm", "flow_out_sccm",
                           "flow_leak_diff_sccm", "flow_sum_sccm", "mfc_open",
                           "outlet_valve_open"}) {
      out.add_measured_fields(mf);
    }
    if (has_pressure) {
      out.add_measured_fields("box_pressure_kpa");
    }
    if (!read_only_) {
      for (const char* wf : {"mode", "flow_set_sccm", "cycle_on_minutes", "cycle_off_minutes"}) {
        out.add_writable_fields(wf);
      }
    }
    auto* lim = out.add_numeric_limits();
    lim->set_key("flow_set_sccm");
    lim->set_min_value(0.0);
    lim->set_max_value(100.0);
    lim->set_step(0.1);
    lim->set_unit("sccm");
  }

  bool Step(double dt_s,
            bool /*maintenance_bypass_active*/,
            const LocalEnvFeed* /*local_env*/,
            std::string& error_out) override {
    if (flavor_ == HostControllerFlavor::kGen1Modbus) {
      if (!modbus_) {
        error_out = liveness_.fault_message;
        return false;
      }
      GasPlantInputs in{};
      if (!modbus_->PollInputs(in, error_out)) {
        liveness_.MarkCommError("COMM_LOST", error_out);
        return false;
      }
      if (!adopted_initial_hw_) {
        ctrl_.AdoptHardwareState(in);
        adopted_initial_hw_ = true;
      }
      const auto out = ctrl_.Step(dt_s, &in);
      if (!read_only_) {
        std::string werr;
        if (!modbus_->ApplyOutputs(out, werr)) {
          error_out = werr;
          liveness_.MarkCommError("COMM_WRITE_FAILED", werr);
          return false;
        }
      }
      liveness_.MarkPollOk(ctrl_.observed_at());
      return true;
    }

    if (flavor_ == HostControllerFlavor::kTraceReplay && trace_) {
      if (const auto opt = trace_->CurrentFrame(); opt.has_value()) {
        const auto in = MakeGasInputsFromTrace(*opt);
        (void)ctrl_.Step(dt_s, &in);
        return true;
      }
    }
    (void)ctrl_.Step(dt_s, nullptr);
    return true;
  }

  void FillStatus(muon::v1::GasStatus& out) const override {
    FillDomainProtoIdentity(ctrl_.identity(), backend_id(), backend_version(),
                            out.mutable_identity());
    out.set_health(ToDomainProtoHealth(health()));
    FillDomainProtoTimestamp(liveness_.EffectiveObservedAt(ctrl_.observed_at()),
                             out.mutable_observed_at());
    out.set_mode(ToProtoGasMode(ctrl_.mode()));
    out.set_flow_in_sccm(ctrl_.flow_in_sccm());
    out.set_flow_set_sccm(ctrl_.flow_set_sccm());
    out.set_flow_out_sccm(ctrl_.flow_out_sccm());
    out.set_flow_leak_diff_sccm(ctrl_.flow_leak_diff_sccm());
    out.set_flow_sum_sccm(ctrl_.flow_sum_sccm());
    out.set_box_pressure_kpa(ctrl_.box_pressure_kpa());
    out.set_mfc_open(ctrl_.mfc_open());
    out.set_outlet_valve_open(ctrl_.outlet_valve_open());
    out.set_cycle_on_minutes(ctrl_.cycle_on_minutes());
    out.set_cycle_off_minutes(ctrl_.cycle_off_minutes());
    out.set_cycle_remaining_s(ctrl_.cycle_remaining_s());
    out.set_pressure_protection_state(ToProtoPressureState(ctrl_.pressure_protection_state()));
    FillDomainProtoAlarms(ctrl_.alarms(), out.mutable_alarms());
    liveness_.AppendFaultAlarm(domain_instance_, out.mutable_alarms());
  }

  bool SetMode(std::string_view mode,
               std::optional<double> cycle_on_minutes,
               std::optional<double> cycle_off_minutes,
               std::string& error_code,
               std::string& error_msg) override {
    const std::string target_mode = !mode.empty() ? std::string(mode) : ctrl_.mode();
    if (!ctrl_.SetMode(target_mode, cycle_on_minutes, cycle_off_minutes, error_code, error_msg)) {
      return false;
    }
    return PushHwIfNeeded(error_code, error_msg);
  }

  bool SetFlow(double flow_set_sccm,
               std::string& error_code,
               std::string& error_msg) override {
    if (!ctrl_.SetFlow(flow_set_sccm, error_code, error_msg)) {
      return false;
    }
    return PushHwIfNeeded(error_code, error_msg);
  }

  bool StopFlow(std::string_view /*reason*/,
                std::string& error_code,
                std::string& error_msg) override {
    ctrl_.SafeStandby();
    return PushHwIfNeeded(error_code, error_msg);
  }

  bool SafetyPreempt(muon::v1::SafetyPreemptionVerb verb,
                     std::string_view /*reason*/,
                     std::string& error_out) override {
    if (verb == muon::v1::SAFETY_PREEMPTION_ABORT) {
      ctrl_.Abort();
    } else {
      ctrl_.SafeStandby();
    }
    std::string ec;
    return PushHwIfNeeded(ec, error_out);
  }

  [[nodiscard]] std::string state_summary() const override { return ctrl_.state_summary(); }
  [[nodiscard]] DomainHealth health() const noexcept override {
    return liveness_.EffectiveHealth(ctrl_.health());
  }

 private:
  bool PushHwIfNeeded(std::string& error_code, std::string& error_msg) {
    if (flavor_ == HostControllerFlavor::kGen1Modbus && !read_only_) {
      if (!modbus_) {
        error_code = "BACKEND_UNBOUND";
        error_msg = liveness_.fault_message;
        return false;
      }
      std::string werr;
      if (!modbus_->ApplyOutputs(ctrl_.CurrentPlantOutputs(), werr)) {
        liveness_.MarkCommError("COMM_WRITE_FAILED", werr);
        error_code = "COMM_WRITE_FAILED";
        error_msg = werr;
        return false;
      }
    }
    return true;
  }

  std::string domain_instance_;
  bool read_only_{false};
  HostControllerFlavor flavor_;
  GasController ctrl_;
  std::shared_ptr<Gen1GasModbusAdapter> modbus_;
  std::shared_ptr<hal::TraceReplayCursor> trace_;
  bool adopted_initial_hw_{false};
  HardwareLivenessTracker liveness_;
};

class HostEnvBackend final : public IEnvBackend {
 public:
  HostEnvBackend(const BackendBuildContext& ctx, HostControllerFlavor flavor)
      : domain_instance_(ctx.domain_instance),
        flavor_(flavor),
        ctrl_(ExtractDomainZoneOrInstance(ctx.domain_instance, "internal"),
              ctx.domain_instance,
              ctx.target_id),
        modbus_(ctx.legacy_adapters.env_modbus),
        trace_(ctx.trace_cursor ? ctx.trace_cursor : ctx.legacy_adapters.trace_cursor) {
    if (flavor_ == HostControllerFlavor::kGen1Modbus) {
      liveness_.hardware_mode = true;
      if (!modbus_ && ctx.device_map != nullptr) {
        const auto bind = BuildModbusAdaptersFromDeviceMap(
            *ctx.device_map, ctx.domain_instance, ctx.sim_bus, ctx.sim_buses_by_id);
        modbus_ = bind.env_modbus;
      }
      if (!modbus_) {
        liveness_.MarkUnbound(domain_instance_);
      }
    } else if (flavor_ == HostControllerFlavor::kTraceReplay && trace_) {
      if (const auto opt = trace_->CurrentFrame(); opt.has_value()) {
        const auto in = MakeEnvInputsFromTrace(*opt, ctrl_.zone());
        ctrl_.Step(0.0, &in);
      }
    }
  }

  [[nodiscard]] std::string backend_id() const override { return FlavorBackendId(flavor_); }
  [[nodiscard]] std::string backend_version() const override { return "1.0"; }
  [[nodiscard]] std::string hardware_model() const override {
    if (flavor_ == HostControllerFlavor::kGen1Modbus && modbus_ != nullptr) {
      return modbus_->driver_model();
    }
    return FlavorBackendId(flavor_);
  }
  [[nodiscard]] bool is_simulated() const noexcept override {
    return flavor_ == HostControllerFlavor::kSim;
  }

  void DescribeCapabilities(muon::v1::DomainBackendCapabilities& out) const override {
    IDomainBackend::DescribeCapabilities(out);
    out.set_instance_id(domain_instance_);
    out.set_channel_count(1U);
    out.add_channel_ids(ctrl_.zone());
    out.add_features("temperature_humidity");
    out.add_features("magnus_dewpoint");
    for (const char* mf : {"temperature_c", "humidity_rh", "dewpoint_c"}) {
      out.add_measured_fields(mf);
    }
    if (ctrl_.pressure_kpa().has_value()) {
      out.add_features("barometric_pressure");
      out.add_measured_fields("pressure_kpa");
    }
  }

  bool Step(double dt_s,
            bool /*maintenance_bypass_active*/,
            const LocalEnvFeed* /*local_env*/,
            std::string& error_out) override {
    if (flavor_ == HostControllerFlavor::kGen1Modbus) {
      if (!modbus_) {
        error_out = liveness_.fault_message;
        return false;
      }
      EnvPlantInputs in{};
      if (!modbus_->PollInputs(in, error_out)) {
        liveness_.MarkCommError("COMM_LOST", error_out);
        return false;
      }
      ctrl_.Step(dt_s, &in);
      liveness_.MarkPollOk(ctrl_.observed_at());
      return true;
    }

    if (flavor_ == HostControllerFlavor::kTraceReplay && trace_) {
      if (const auto opt = trace_->CurrentFrame(); opt.has_value()) {
        const auto in = MakeEnvInputsFromTrace(*opt, ctrl_.zone());
        ctrl_.Step(dt_s, &in);
        return true;
      }
    }
    ctrl_.Step(dt_s, nullptr);
    return true;
  }

  void FillStatus(muon::v1::EnvStatus& out) const override {
    FillDomainProtoIdentity(ctrl_.identity(), backend_id(), backend_version(),
                            out.mutable_identity());
    out.set_health(ToDomainProtoHealth(health()));
    FillDomainProtoTimestamp(liveness_.EffectiveObservedAt(ctrl_.observed_at()),
                             out.mutable_observed_at());
    out.set_zone(ctrl_.zone());
    out.set_temperature_c(ctrl_.temperature_c());
    out.set_humidity_rh(ctrl_.humidity_rh());
    out.set_dewpoint_c(ctrl_.dewpoint_c());
    if (ctrl_.pressure_kpa().has_value()) out.set_pressure_kpa(*ctrl_.pressure_kpa());
    if (ctrl_.hvac_running().has_value()) out.set_hvac_running(*ctrl_.hvac_running());
    if (ctrl_.hvac_set_temp_c().has_value()) out.set_hvac_set_temp_c(*ctrl_.hvac_set_temp_c());
    if (ctrl_.hvac_fault_code().has_value()) out.set_hvac_fault_code(*ctrl_.hvac_fault_code());
    FillDomainProtoAlarms(ctrl_.alarms(), out.mutable_alarms());
    liveness_.AppendFaultAlarm(domain_instance_, out.mutable_alarms());
  }

  bool SafetyPreempt(muon::v1::SafetyPreemptionVerb /*verb*/,
                     std::string_view /*reason*/,
                     std::string& /*error_out*/) override {
    return true;
  }

  [[nodiscard]] std::string state_summary() const override { return ctrl_.state_summary(); }
  [[nodiscard]] DomainHealth health() const noexcept override {
    return liveness_.EffectiveHealth(ctrl_.health());
  }

 private:
  std::string domain_instance_;
  HostControllerFlavor flavor_;
  EnvController ctrl_;
  std::shared_ptr<Gen1EnvModbusAdapter> modbus_;
  std::shared_ptr<hal::TraceReplayCursor> trace_;
  HardwareLivenessTracker liveness_;
};

class HostVibrationBackend final : public IVibrationBackend {
 public:
  HostVibrationBackend(const BackendBuildContext& ctx, HostControllerFlavor flavor)
      : domain_instance_(ctx.domain_instance),
        flavor_(flavor),
        ctrl_(ExtractDomainZoneOrInstance(ctx.domain_instance, "internal"),
              ctx.domain_instance,
              ctx.target_id),
        modbus_(ctx.legacy_adapters.vib_modbus),
        trace_(ctx.trace_cursor ? ctx.trace_cursor : ctx.legacy_adapters.trace_cursor) {
    if (flavor_ == HostControllerFlavor::kGen1Modbus) {
      liveness_.hardware_mode = true;
      if (!modbus_ && ctx.device_map != nullptr) {
        const auto bind = BuildModbusAdaptersFromDeviceMap(
            *ctx.device_map, ctx.domain_instance, ctx.sim_bus, ctx.sim_buses_by_id);
        modbus_ = bind.vib_modbus;
      }
      if (!modbus_) {
        liveness_.MarkUnbound(domain_instance_);
      }
    } else if (flavor_ == HostControllerFlavor::kTraceReplay && trace_) {
      if (const auto opt = trace_->CurrentFrame(); opt.has_value()) {
        const auto in = MakeVibrationInputsFromTrace(*opt, ctrl_.zone());
        ctrl_.Step(0.0, &in);
      }
    }
  }

  [[nodiscard]] std::string backend_id() const override { return FlavorBackendId(flavor_); }
  [[nodiscard]] std::string backend_version() const override { return "1.0"; }
  [[nodiscard]] std::string hardware_model() const override {
    return (flavor_ == HostControllerFlavor::kGen1Modbus) ? "gen1_vib_witsensor"
                                                          : FlavorBackendId(flavor_);
  }
  [[nodiscard]] bool is_simulated() const noexcept override {
    return flavor_ == HostControllerFlavor::kSim;
  }

  void DescribeCapabilities(muon::v1::DomainBackendCapabilities& out) const override {
    IDomainBackend::DescribeCapabilities(out);
    out.set_instance_id(domain_instance_);
    out.set_channel_count(3U);
    for (const char* ax : {"x", "y", "z"}) out.add_channel_ids(ax);
    for (const char* f : {"rms_3axis", "shock_latch", "ack_shock"}) out.add_features(f);
    for (const char* mf : {"accel_g", "dynamic_rms_g", "vel_mm_s", "vel_norm_mm_s", "disp_um",
                           "dom_freq_hz", "sensor_temp_c", "shock_detected"}) {
      out.add_measured_fields(mf);
    }
  }

  bool Step(double dt_s,
            bool /*maintenance_bypass_active*/,
            const LocalEnvFeed* /*local_env*/,
            std::string& error_out) override {
    if (flavor_ == HostControllerFlavor::kGen1Modbus) {
      if (!modbus_) {
        error_out = liveness_.fault_message;
        return false;
      }
      VibrationPlantInputs in{};
      if (!modbus_->PollInputs(in, error_out)) {
        liveness_.MarkCommError("COMM_LOST", error_out);
        return false;
      }
      ctrl_.Step(dt_s, &in);
      liveness_.MarkPollOk(ctrl_.observed_at());
      return true;
    }

    if (flavor_ == HostControllerFlavor::kTraceReplay && trace_) {
      if (const auto opt = trace_->CurrentFrame(); opt.has_value()) {
        const auto in = MakeVibrationInputsFromTrace(*opt, ctrl_.zone());
        ctrl_.Step(dt_s, &in);
        return true;
      }
    }
    ctrl_.Step(dt_s, nullptr);
    return true;
  }

  void FillStatus(muon::v1::VibrationStatus& out) const override {
    FillDomainProtoIdentity(ctrl_.identity(), backend_id(), backend_version(),
                            out.mutable_identity());
    out.set_health(ToDomainProtoHealth(health()));
    auto* s = out.mutable_sample();
    s->set_instance_id(ctrl_.identity().instance_id);
    s->set_zone(ctrl_.zone());
    FillDomainProtoTimestamp(liveness_.EffectiveObservedAt(ctrl_.observed_at()),
                             s->mutable_observed_at());
    s->mutable_accel_g()->set_x(ctrl_.accel_g().x);
    s->mutable_accel_g()->set_y(ctrl_.accel_g().y);
    s->mutable_accel_g()->set_z(ctrl_.accel_g().z);
    s->set_dynamic_rms_g(ctrl_.dynamic_rms_g());
    s->set_peak_g(ctrl_.peak_g());
    s->mutable_vel_mm_s()->set_x(ctrl_.vel_mm_s().x);
    s->mutable_vel_mm_s()->set_y(ctrl_.vel_mm_s().y);
    s->mutable_vel_mm_s()->set_z(ctrl_.vel_mm_s().z);
    s->set_vel_norm_mm_s(ctrl_.vel_norm_mm_s());
    s->mutable_disp_um()->set_x(ctrl_.disp_um().x);
    s->mutable_disp_um()->set_y(ctrl_.disp_um().y);
    s->mutable_disp_um()->set_z(ctrl_.disp_um().z);
    s->mutable_dom_freq_hz()->set_x(ctrl_.dom_freq_hz().x);
    s->mutable_dom_freq_hz()->set_y(ctrl_.dom_freq_hz().y);
    s->mutable_dom_freq_hz()->set_z(ctrl_.dom_freq_hz().z);
    s->set_sensor_temp_c(ctrl_.sensor_temp_c());
    s->set_shock_detected(ctrl_.shock_detected());
    FillDomainProtoAlarms(ctrl_.alarms(), out.mutable_alarms());
    liveness_.AppendFaultAlarm(domain_instance_, out.mutable_alarms());
  }

  bool AckShock(std::string_view /*reason*/,
                std::string& /*error_code*/,
                std::string& /*error_msg*/) override {
    ctrl_.AckShock();
    return true;
  }

  bool SafetyPreempt(muon::v1::SafetyPreemptionVerb /*verb*/,
                     std::string_view /*reason*/,
                     std::string& /*error_out*/) override {
    return true;
  }

  [[nodiscard]] std::string state_summary() const override { return ctrl_.state_summary(); }
  [[nodiscard]] DomainHealth health() const noexcept override {
    return liveness_.EffectiveHealth(ctrl_.health());
  }

 private:
  std::string domain_instance_;
  HostControllerFlavor flavor_;
  VibrationController ctrl_;
  std::shared_ptr<Gen1VibrationModbusAdapter> modbus_;
  std::shared_ptr<hal::TraceReplayCursor> trace_;
  HardwareLivenessTracker liveness_;
};

class HostPoseBackend final : public IPoseBackend {
 public:
  HostPoseBackend(const BackendBuildContext& ctx, HostControllerFlavor flavor)
      : domain_instance_(ctx.domain_instance),
        read_only_(ctx.read_only),
        flavor_(flavor),
        ctrl_(ctx.domain_instance, ctx.target_id, ctx.pose_tilt_warn_deg),
        modbus_(ctx.legacy_adapters.pose_modbus),
        trace_(ctx.trace_cursor ? ctx.trace_cursor : ctx.legacy_adapters.trace_cursor) {
    if (ctx.pose_ref_roll_deg.has_value() && ctx.pose_ref_pitch_deg.has_value()) {
      ctrl_.SetReferenceAngles(*ctx.pose_ref_roll_deg, *ctx.pose_ref_pitch_deg);
    }
    if (flavor_ == HostControllerFlavor::kGen1Modbus) {
      liveness_.hardware_mode = true;
      if (!modbus_ && ctx.device_map != nullptr) {
        const auto bind = BuildModbusAdaptersFromDeviceMap(
            *ctx.device_map, ctx.domain_instance, ctx.sim_bus, ctx.sim_buses_by_id);
        modbus_ = bind.pose_modbus;
      }
      if (!modbus_) {
        liveness_.MarkUnbound(domain_instance_);
      }
    } else if (flavor_ == HostControllerFlavor::kTraceReplay && trace_) {
      if (const auto opt = trace_->CurrentFrame(); opt.has_value()) {
        const auto in = MakePoseInputsFromTrace(*opt);
        (void)ctrl_.Step(0.0, &in, false);
      }
    }
  }

  [[nodiscard]] std::string backend_id() const override { return FlavorBackendId(flavor_); }
  [[nodiscard]] std::string backend_version() const override { return "1.0"; }
  [[nodiscard]] std::string hardware_model() const override {
    return (flavor_ == HostControllerFlavor::kGen1Modbus) ? "gen1_pose_inclinometer"
                                                          : FlavorBackendId(flavor_);
  }
  [[nodiscard]] bool is_simulated() const noexcept override {
    return flavor_ == HostControllerFlavor::kSim;
  }
  [[nodiscard]] bool is_read_only() const noexcept override { return read_only_; }

  void DescribeCapabilities(muon::v1::DomainBackendCapabilities& out) const override {
    IDomainBackend::DescribeCapabilities(out);
    out.set_instance_id(domain_instance_);
    out.set_channel_count(3U);
    for (const char* ax : {"roll", "pitch", "yaw"}) out.add_channel_ids(ax);
    for (const char* f : {"so3_mount_transform", "tilt_alarm", "guarded_tare"}) {
      out.add_features(f);
    }
    for (const char* mf : {"roll_deg", "pitch_deg", "yaw_deg", "sensor_temp_c", "tare_locked",
                           "tilt_shifted"}) {
      out.add_measured_fields(mf);
    }
    if (!read_only_) {
      out.add_writable_fields("tare");
    }
  }

  bool Step(double dt_s,
            bool maintenance_bypass_active,
            const LocalEnvFeed* /*local_env*/,
            std::string& error_out) override {
    if (flavor_ == HostControllerFlavor::kGen1Modbus) {
      if (!modbus_) {
        error_out = liveness_.fault_message;
        return false;
      }
      PosePlantInputs in{};
      if (!modbus_->PollInputs(in, error_out)) {
        liveness_.MarkCommError("COMM_LOST", error_out);
        return false;
      }
      const auto out = ctrl_.Step(dt_s, &in, maintenance_bypass_active);
      if (out.trigger_hw_tare && !read_only_) {
        std::string werr;
        if (!modbus_->ApplyOutputs(out, werr)) {
          error_out = werr;
          liveness_.MarkCommError("COMM_WRITE_FAILED", werr);
          return false;
        }
      }
      liveness_.MarkPollOk(ctrl_.observed_at());
      return true;
    }

    if (flavor_ == HostControllerFlavor::kTraceReplay && trace_) {
      if (const auto opt = trace_->CurrentFrame(); opt.has_value()) {
        const auto in = MakePoseInputsFromTrace(*opt);
        (void)ctrl_.Step(dt_s, &in, maintenance_bypass_active);
        return true;
      }
    }
    (void)ctrl_.Step(dt_s, nullptr, maintenance_bypass_active);
    return true;
  }

  void FillStatus(muon::v1::PoseStatus& out) const override {
    FillDomainProtoIdentity(ctrl_.identity(), backend_id(), backend_version(),
                            out.mutable_identity());
    out.set_health(ToDomainProtoHealth(health()));
    auto* att = out.mutable_attitude();
    FillDomainProtoTimestamp(liveness_.EffectiveObservedAt(ctrl_.observed_at()),
                             att->mutable_observed_at());
    att->set_roll_deg(ctrl_.roll_deg());
    att->set_pitch_deg(ctrl_.pitch_deg());
    att->set_yaw_deg(ctrl_.yaw_deg());
    att->set_sensor_temp_c(ctrl_.sensor_temp_c());
    att->set_tare_locked(ctrl_.tare_locked());
    att->set_tilt_shifted(ctrl_.tilt_shifted());
    for (double c : ctrl_.cov_3x3_deg2()) {
      att->add_cov_3x3_deg2(c);
    }
    if (ctrl_.outdoor_extrinsics().has_value()) {
      const auto& ex = *ctrl_.outdoor_extrinsics();
      auto* px = out.mutable_outdoor_extrinsics();
      px->set_site_origin_id(ex.site_origin_id);
      px->set_geometry_epoch_id(static_cast<std::uint64_t>(ex.geometry_epoch_id));
      px->set_revision(static_cast<std::uint32_t>(ex.revision));
      px->set_position_source(ex.position_source);
      if (ex.ring_no.has_value()) px->set_ring_no(*ex.ring_no);
      if (ex.chainage_m.has_value()) px->set_chainage_m(*ex.chainage_m);
      if (ex.wgs84.has_value()) {
        px->mutable_wgs84()->set_lat_deg(ex.wgs84->lat_deg);
        px->mutable_wgs84()->set_lon_deg(ex.wgs84->lon_deg);
        px->mutable_wgs84()->set_height_m(ex.wgs84->height_m);
      }
      px->mutable_site_pose_6dof()->set_x_m(ex.site_pose_6dof.x_m);
      px->mutable_site_pose_6dof()->set_y_m(ex.site_pose_6dof.y_m);
      px->mutable_site_pose_6dof()->set_z_m(ex.site_pose_6dof.z_m);
      px->mutable_site_pose_6dof()->set_roll_deg(ex.site_pose_6dof.roll_deg);
      px->mutable_site_pose_6dof()->set_pitch_deg(ex.site_pose_6dof.pitch_deg);
      px->mutable_site_pose_6dof()->set_yaw_deg(ex.site_pose_6dof.yaw_deg);
      for (double c : ex.cov_6x6) {
        px->add_cov_6x6(c);
      }
      px->set_valid_from_utc_ns(ex.valid_from_utc_ns);
      if (ex.valid_to_utc_ns.has_value()) px->set_valid_to_utc_ns(*ex.valid_to_utc_ns);
    }
    FillDomainProtoAlarms(ctrl_.alarms(), out.mutable_alarms());
    liveness_.AppendFaultAlarm(domain_instance_, out.mutable_alarms());
  }

  void RefreshBypassState(bool maintenance_bypass_active) noexcept override {
    ctrl_.RefreshBypassState(maintenance_bypass_active);
  }

  bool ConfigureTare(bool maintenance_bypass_active,
                     bool clear_tare,
                     std::optional<double> ref_roll_deg,
                     std::optional<double> ref_pitch_deg,
                     std::optional<double> ref_yaw_deg,
                     std::string& error_code,
                     std::string& error_msg) override {
    if (!ctrl_.ConfigureTare(maintenance_bypass_active, clear_tare, ref_roll_deg, ref_pitch_deg,
                             ref_yaw_deg, error_code, error_msg)) {
      return false;
    }
    if (flavor_ == HostControllerFlavor::kGen1Modbus && !read_only_) {
      const auto out = ctrl_.ConsumePendingOutputs();
      if (out.trigger_hw_tare) {
        if (!modbus_) {
          error_code = "BACKEND_UNBOUND";
          error_msg = liveness_.fault_message;
          return false;
        }
        std::string werr;
        if (!modbus_->ApplyOutputs(out, werr)) {
          liveness_.MarkCommError("COMM_WRITE_FAILED", werr);
          error_code = "COMM_WRITE_FAILED";
          error_msg = werr;
          return false;
        }
      }
    }
    return true;
  }

  bool SafetyPreempt(muon::v1::SafetyPreemptionVerb /*verb*/,
                     std::string_view /*reason*/,
                     std::string& /*error_out*/) override {
    return true;
  }

  [[nodiscard]] std::string state_summary() const override { return ctrl_.state_summary(); }
  [[nodiscard]] DomainHealth health() const noexcept override {
    return liveness_.EffectiveHealth(ctrl_.health());
  }

 private:
  std::string domain_instance_;
  bool read_only_{false};
  HostControllerFlavor flavor_;
  PoseController ctrl_;
  std::shared_ptr<Gen1PoseModbusAdapter> modbus_;
  std::shared_ptr<hal::TraceReplayCursor> trace_;
  HardwareLivenessTracker liveness_;
};

std::unique_ptr<IDomainBackend> MakeHostFlavorBackend(const BackendBuildContext& ctx,
                                                      HostControllerFlavor flavor,
                                                      std::string& error_out) {
  switch (ClassifyDomainKind(ctx.domain_instance)) {
    case DomainKind::kLv:
      return std::make_unique<HostLvBackend>(ctx, flavor);
    case DomainKind::kHv:
      return std::make_unique<HostHvBackend>(ctx, flavor);
    case DomainKind::kGas:
      return std::make_unique<HostGasBackend>(ctx, flavor);
    case DomainKind::kEnv:
      return std::make_unique<HostEnvBackend>(ctx, flavor);
    case DomainKind::kVibration:
      return std::make_unique<HostVibrationBackend>(ctx, flavor);
    case DomainKind::kPose:
      return std::make_unique<HostPoseBackend>(ctx, flavor);
    case DomainKind::kUnknown:
      break;
  }
  error_out = "unsupported domain_instance '" + ctx.domain_instance + "'";
  return nullptr;
}

}  // namespace

void IDomainBackend::DescribeCapabilities(muon::v1::DomainBackendCapabilities& out) const {
  out.set_domain_kind(DomainKindName(kind()));
  out.set_backend_id(backend_id());
  out.set_backend_version(backend_version());
  out.set_hardware_model(hardware_model());
  out.set_is_simulated(is_simulated());
  out.set_read_only(is_read_only());
}

bool IDomainBackend::ExecuteCustomCommand(std::string_view command,
                                          std::string_view /*json_params*/,
                                          std::string& /*result_json_out*/,
                                          std::string& error_code,
                                          std::string& error_msg) {
  error_code = "UNSUPPORTED_CUSTOM_COMMAND";
  error_msg = "Backend '" + backend_id() + "' does not implement custom action '" +
              std::string(command) + "'";
  return false;
}

DomainKind ClassifyDomainKind(std::string_view domain_instance) noexcept {
  const auto slash = domain_instance.find('/');
  const std::string_view prefix =
      (slash == std::string_view::npos) ? domain_instance : domain_instance.substr(0, slash);
  if (prefix == "lv") return DomainKind::kLv;
  if (prefix == "hv") return DomainKind::kHv;
  if (prefix == "gas") return DomainKind::kGas;
  if (prefix == "env") return DomainKind::kEnv;
  if (prefix == "vibration" || prefix == "vib") return DomainKind::kVibration;
  if (prefix == "pose") return DomainKind::kPose;
  return DomainKind::kUnknown;
}

std::string DomainKindName(DomainKind kind) {
  switch (kind) {
    case DomainKind::kLv:
      return "lv";
    case DomainKind::kHv:
      return "hv";
    case DomainKind::kGas:
      return "gas";
    case DomainKind::kEnv:
      return "env";
    case DomainKind::kVibration:
      return "vibration";
    case DomainKind::kPose:
      return "pose";
    case DomainKind::kUnknown:
      break;
  }
  return "unknown";
}

std::string ExtractDomainZoneOrInstance(std::string_view domain_instance,
                                        std::string_view default_zone) {
  const auto slash = domain_instance.find('/');
  if (slash == std::string_view::npos || slash + 1U >= domain_instance.size()) {
    return std::string(default_zone);
  }
  return std::string(domain_instance.substr(slash + 1U));
}

muon::v1::Health ToDomainProtoHealth(DomainHealth h) noexcept {
  switch (h) {
    case DomainHealth::kOk:
      return muon::v1::HEALTH_OK;
    case DomainHealth::kDegraded:
      return muon::v1::HEALTH_DEGRADED;
    case DomainHealth::kFault:
      return muon::v1::HEALTH_FAULT;
  }
  return muon::v1::HEALTH_UNSPECIFIED;
}

void FillDomainProtoTimestamp(const HostTimestamp& src, muon::v1::Timestamp* dst) {
  if (dst == nullptr) return;
  dst->set_utc_ns(src.utc_ns);
  dst->set_mono_ns(src.mono_ns);
  dst->set_boot_id(src.boot_id);
  const std::uint64_t clamped_unc =
      std::min<std::uint64_t>(src.uncertainty_ns, std::numeric_limits<std::uint32_t>::max());
  dst->set_uncertainty_ns(static_cast<std::uint32_t>(clamped_unc));
  dst->set_sync_state(ToProtoSyncState(src.sync_state));
}

void FillDomainProtoIdentity(const ServiceIdentity& src,
                             std::string_view backend_id,
                             std::string_view backend_version,
                             muon::v1::ServiceIdentity* dst) {
  if (dst == nullptr) return;
  dst->set_domain(src.domain);
  dst->set_instance_id(src.instance_id);
  dst->set_target_id(src.target_id);
  dst->set_git_sha(src.core_git_sha);
  dst->set_contract_version(static_cast<std::uint32_t>(src.contract_version));
  dst->clear_capabilities();
  for (const auto& cap : src.capabilities) {
    dst->add_capabilities(cap);
  }
  if (!backend_id.empty()) {
    dst->set_backend_id(std::string(backend_id));
  }
  if (!backend_version.empty()) {
    dst->set_backend_version(std::string(backend_version));
  }
}

void FillDomainProtoAlarms(const std::vector<AlarmRecord>& alarms,
                           google::protobuf::RepeatedPtrField<muon::v1::AlarmRecord>* dst) {
  if (dst == nullptr) return;
  dst->Clear();
  for (const auto& a : alarms) {
    auto* rec = dst->Add();
    rec->set_alarm_id(a.alarm_id);
    rec->set_severity(ToDomainProtoHealth(a.severity));
    rec->set_code(a.code);
    rec->set_message(a.message);
    FillDomainProtoTimestamp(a.raised_at, rec->mutable_raised_at());
    rec->set_latched(a.latched);
    rec->set_acknowledged(a.acknowledged);
  }
}

void RegisterBuiltinSimAndGen1Backends(DomainBackendRegistry& registry) {
  const std::string open_obj_schema = R"({"type":"object"})";

  {
    muon::component::ComponentMeta meta{};
    meta.kind = muon::component::ComponentKind::kDomainBackend;
    meta.type_id = "sim";
    meta.display_name = "In-Memory Domain Simulator";
    meta.category = "simulation";
    meta.description = "Deterministic hardware-free domain simulator (explicit sim mode only)";
    meta.param_schema.json_schema = open_obj_schema;
    (void)registry.Register(
        std::move(meta),
        [](const BackendBuildContext& ctx, std::string& err) -> std::unique_ptr<IDomainBackend> {
          return MakeHostFlavorBackend(ctx, HostControllerFlavor::kSim, err);
        });
  }

  {
    muon::component::ComponentMeta meta{};
    meta.kind = muon::component::ComponentKind::kDomainBackend;
    meta.type_id = "trace_replay";
    meta.display_name = "Historical CSV Trace Replay Backend";
    meta.category = "replay";
    meta.description = "Replays recorded station slow-control CSV frames via TraceReplayCursor";
    meta.param_schema.json_schema = open_obj_schema;
    (void)registry.Register(
        std::move(meta),
        [](const BackendBuildContext& ctx, std::string& err) -> std::unique_ptr<IDomainBackend> {
          return MakeHostFlavorBackend(ctx, HostControllerFlavor::kTraceReplay, err);
        });
  }

  {
    muon::component::ComponentMeta meta{};
    meta.kind = muon::component::ComponentKind::kDomainBackend;
    meta.type_id = "gen1_modbus";
    meta.display_name = "Legacy Gen-1 Node-RED Migration Modbus Backend";
    meta.category = "legacy_gen1";
    meta.description =
        "Quarantined Gen-1 host controller + Modbus RTU/TCP register adapters (shentie-device-3/4)";
    meta.param_schema.json_schema = open_obj_schema;
    (void)registry.Register(
        std::move(meta),
        [](const BackendBuildContext& ctx, std::string& err) -> std::unique_ptr<IDomainBackend> {
          return MakeHostFlavorBackend(ctx, HostControllerFlavor::kGen1Modbus, err);
        });
  }
}

DomainBackendRegistry::DomainBackendRegistry() {
  RegisterBuiltinSimAndGen1Backends(*this);
  RegisterBuiltinPsbBackends(*this);
}

DomainBackendRegistry& DomainBackendRegistry::Global() {
  static DomainBackendRegistry instance;
  return instance;
}

bool DomainBackendRegistry::Register(muon::component::ComponentMeta meta, FactoryFn factory) {
  meta.kind = muon::component::ComponentKind::kDomainBackend;
  return registry_.Register(std::move(meta), std::move(factory));
}

bool DomainBackendRegistry::Has(std::string_view backend_type_id) const {
  return registry_.Has(backend_type_id);
}

std::optional<muon::component::ComponentMeta> DomainBackendRegistry::FindMeta(
    std::string_view backend_type_id) const {
  return registry_.FindMeta(backend_type_id);
}

std::vector<muon::component::ComponentMeta> DomainBackendRegistry::ListMetadata() const {
  return registry_.ListMetadata();
}

std::unique_ptr<IDomainBackend> DomainBackendRegistry::Create(std::string_view backend_type_id,
                                                              const BackendBuildContext& ctx,
                                                              std::string& error_out) const {
  std::vector<muon::component::Diagnostic> diags;
  const std::string params = ctx.params_json.empty() ? std::string{"{}"} : ctx.params_json;
  if (!registry_.ValidateJsonParams(backend_type_id, params, ctx.domain_instance, diags)) {
    error_out = diags.empty() ? ("invalid parameters for domain backend '" +
                                 std::string(backend_type_id) + "'")
                              : diags.front().message;
    return nullptr;
  }
  auto backend = registry_.Create(backend_type_id, ctx, error_out);
  if (!backend && error_out.empty()) {
    error_out = "failed to instantiate domain backend '" + std::string(backend_type_id) + "'";
  }
  return backend;
}

bool DomainBackendRegistry::LoadPlugin(const std::string& so_path, std::string& error_out) {
  muon::component::Diagnostic diag{};
  const bool ok = registry_.LoadPlugin(
      so_path, "MuonRegisterDomainBackends", /*allow_legacy_without_info=*/false,
      [this](void* sym) {
        auto fn = reinterpret_cast<MuonRegisterDomainBackendsFn>(sym);
        if (fn != nullptr) {
          fn(*this);
        }
      },
      diag);
  if (!ok) {
    error_out = diag.message;
  }
  return ok;
}

}  // namespace muon::domains
