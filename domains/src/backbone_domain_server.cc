#include "muon/domains/domain_server.hh"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <iostream>
#include <limits>
#include <mutex>
#include <sstream>
#include <thread>
#include <utility>

#include <nlohmann/json.hpp>

#include "muon/v1/common.pb.h"
#include "muon/v1/env.pb.h"
#include "muon/v1/gas.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/lv.pb.h"
#include "muon/v1/pose.pb.h"
#include "muon/v1/vibration.pb.h"

namespace muon::domains {

namespace {

using Json = nlohmann::json;

muon::v1::Health ToProtoHealth(DomainHealth h) noexcept {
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

muon::v1::SyncState ToProtoSyncState(std::string_view s) noexcept {
  if (s == "synced_ptp") return muon::v1::SYNC_STATE_PTP;
  if (s == "synced_gnss") return muon::v1::SYNC_STATE_GNSS;
  if (s == "holdover") return muon::v1::SYNC_STATE_HOLDOVER;
  if (s == "unsynced") return muon::v1::SYNC_STATE_UNSYNCED;
  return muon::v1::SYNC_STATE_NTP;
}

void FillProtoTimestamp(const HostTimestamp& src, muon::v1::Timestamp* dst) {
  if (!dst) return;
  dst->set_utc_ns(src.utc_ns);
  dst->set_mono_ns(src.mono_ns);
  dst->set_boot_id(src.boot_id);
  const std::uint64_t clamped_unc =
      std::min<std::uint64_t>(src.uncertainty_ns, std::numeric_limits<std::uint32_t>::max());
  dst->set_uncertainty_ns(static_cast<std::uint32_t>(clamped_unc));
  dst->set_sync_state(ToProtoSyncState(src.sync_state));
}

void FillProtoIdentity(const ServiceIdentity& src, muon::v1::ServiceIdentity* dst) {
  if (!dst) return;
  dst->set_domain(src.domain);
  dst->set_instance_id(src.instance_id);
  dst->set_target_id(src.target_id);
  dst->set_git_sha(src.core_git_sha);
  dst->set_contract_version(static_cast<std::uint32_t>(src.contract_version));
  dst->clear_capabilities();
  for (const auto& cap : src.capabilities) {
    dst->add_capabilities(cap);
  }
}

void FillProtoAlarms(const std::vector<AlarmRecord>& alarms,
                     google::protobuf::RepeatedPtrField<muon::v1::AlarmRecord>* dst) {
  if (!dst) return;
  dst->Clear();
  for (const auto& a : alarms) {
    auto* rec = dst->Add();
    rec->set_alarm_id(a.alarm_id);
    rec->set_severity(ToProtoHealth(a.severity));
    rec->set_code(a.code);
    rec->set_message(a.message);
    FillProtoTimestamp(a.raised_at, rec->mutable_raised_at());
    rec->set_latched(a.latched);
    rec->set_acknowledged(a.acknowledged);
  }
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

std::string GasModeFromProto(muon::v1::GasMode m) {
  switch (m) {
    case muon::v1::GAS_MODE_CONTINUOUS:
      return "continuous";
    case muon::v1::GAS_MODE_AUTO_CYCLE:
      return "auto_cycle";
    case muon::v1::GAS_MODE_CLOSED:
      return "closed";
    case muon::v1::GAS_MODE_PURGE:
      return "purge";
    default:
      return {};
  }
}

muon::v1::PressureProtectionState ToProtoPressureState(std::string_view s) noexcept {
  if (s == "normal") return muon::v1::PRESSURE_PROT_NORMAL;
  if (s == "warn_high") return muon::v1::PRESSURE_PROT_WARN_HIGH;
  if (s == "relief_valve_forced_open") return muon::v1::PRESSURE_PROT_RELIEF_VALVE_FORCED_OPEN;
  if (s == "inlet_forced_closed") return muon::v1::PRESSURE_PROT_INLET_FORCED_CLOSED;
  return muon::v1::PRESSURE_PROT_UNSPECIFIED;
}

bool IsInprocEndpoint(std::string_view ep) noexcept {
  return ep.rfind("inproc://", 0U) == 0U;
}

bool IsServiceOrCoreCaller(const muon::bb::RpcContext* rctx) noexcept {
  if (rctx == nullptr) return false;
  if (rctx->auth_source.rfind("gateway", 0U) == 0U || rctx->auth_source == "tcp_unverified") {
    return false;
  }
  if (!muon::bb::IsLocalKernelPeer(*rctx)) {
    return false;
  }
  return rctx->role == "service" || rctx->caller == "muon_instrument_core" ||
         rctx->caller == "muon_stationd" || rctx->principal == "instrument_core" ||
         rctx->principal == "coordinator" || rctx->principal == "service";
}

bool IsLocalBreakGlassRequest(const muon::bb::RpcContext* rctx) noexcept {
  return rctx != nullptr && rctx->auth_source == "local_break_glass";
}

muon::bb::RpcStatus MakeRpcError(int status,
                                  const std::string& code,
                                  const std::string& detail,
                                  const std::string& title = {},
                                  const std::string& req_id = {}) {
  muon::bb::RpcStatus st =
      muon::bb::RpcStatus::Error(status, code, detail, title.empty() ? code : title);
  st.request_id = req_id;
  return st;
}

void FillProtoLease(const LeaseSnapshot& src,
                    muon::v1::ControlLease* dst,
                    bool include_token = true) {
  if (!dst) return;
  dst->set_holder(src.owner);
  if (include_token) {
    dst->set_token(src.lease_id);
  } else {
    dst->clear_token();
  }
  const auto now_mono = std::chrono::steady_clock::now().time_since_epoch();
  const std::uint64_t mono_ns = static_cast<std::uint64_t>(std::max<std::int64_t>(
      0, std::chrono::duration_cast<std::chrono::nanoseconds>(now_mono).count()));
  dst->set_acquired_mono_ns(src.active ? mono_ns : 0ULL);
  if (src.active && src.remaining_seconds > 0.0) {
    dst->set_expires_mono_ns(
        mono_ns + static_cast<std::uint64_t>(src.remaining_seconds * 1e9));
  } else {
    dst->set_expires_mono_ns(0ULL);
  }
  dst->set_manual_override(false);
}

void FillProtoBypass(const MaintenanceBypassSnapshot& src, muon::v1::MaintenanceBypass* dst) {
  if (!dst) return;
  dst->set_active(src.active);
  dst->set_reason(src.reason);
  dst->set_issued_by(src.issued_by);
  dst->set_remaining_seconds(src.remaining_seconds);
}

Json LeaseSnapshotToJson(const LeaseSnapshot& s, bool include_token = true) {
  Json out = {{"active", s.active},
              {"owner", s.owner},
              {"remaining_seconds", s.remaining_seconds}};
  if (include_token) {
    out["lease_id"] = s.lease_id;
  }
  return out;
}

Json BypassSnapshotToJson(const MaintenanceBypassSnapshot& s) {
  return Json{{"active", s.active},
              {"reason", s.reason},
              {"issued_by", s.issued_by},
              {"remaining_seconds", s.remaining_seconds}};
}

std::string DefaultStateTopic(std::string_view domain_instance) {
  return "domains/" + std::string(domain_instance) + "/status";
}

}  // namespace

DomainAdaptersBinding BuildModbusAdaptersFromDeviceMap(
    const hal::DeviceMap& map,
    std::string_view domain_instance,
    std::shared_ptr<hal::SimModbusBus> sim_bus,
    const std::map<std::string, std::shared_ptr<hal::SimModbusBus>>* sim_buses_by_id) {
  DomainAdaptersBinding out{};

  auto sim_for = [&](const hal::DeviceBinding& b) -> std::shared_ptr<hal::SimModbusBus> {
    if (sim_buses_by_id != nullptr) {
      const auto it = sim_buses_by_id->find(b.bus_id);
      if (it != sim_buses_by_id->end()) {
        return it->second;
      }
    }
    return sim_bus;
  };

  auto find_dev = [&](std::string_view component_id, std::string_view dom)
      -> const hal::DeviceBinding* {
    if (!component_id.empty()) {
      if (const auto* b = map.FindComponent(component_id)) {
        return b;
      }
    }
    const auto vec = map.DevicesForDomain(dom);
    if (!vec.empty()) {
      return map.FindComponent(vec.front().component_id);
    }
    return nullptr;
  };

  if (domain_instance == "lv") {
    if (const auto* b = find_dev("lv_pdu", "lv")) {
      if (auto cli = MakeClientForDeviceBinding(map, *b, sim_for(*b))) {
        out.lv_modbus = std::make_shared<Gen1LvModbusAdapter>(std::move(cli), b->unit_id);
      }
    }
  } else if (domain_instance == "hv") {
    if (const auto* b = find_dev("hv_bias_4ch", "hv")) {
      if (auto cli = MakeClientForDeviceBinding(map, *b, sim_for(*b))) {
        out.hv_modbus = std::make_shared<Gen1HvModbusAdapter>(std::move(cli), b->unit_id);
      }
    }
    if (const auto* env_b = find_dev("box_th_sensor", "env/internal")) {
      if (auto env_cli = MakeClientForDeviceBinding(map, *env_b, sim_for(*env_b))) {
        out.hv_local_env_modbus = std::make_shared<Gen1EnvModbusAdapter>(
            std::move(env_cli), env_b->unit_id, env_b->driver_model);
      }
    }
  } else if (domain_instance == "gas") {
    const auto devs = map.DevicesForDomain("gas");
    const hal::DeviceBinding* mfc_b = map.FindComponent("gas_mfc");
    const hal::DeviceBinding* usrio_b = map.FindComponent("gas_usrio");
    for (const auto& d : devs) {
      if (mfc_b == nullptr && d.driver_model == "gen1_gas_mfc") mfc_b = &d;
      if (usrio_b == nullptr && d.driver_model == "gen1_gas_usrio") usrio_b = &d;
    }
    if (mfc_b != nullptr && usrio_b != nullptr) {
      auto mfc_cli = MakeClientForDeviceBinding(map, *mfc_b, sim_for(*mfc_b));
      auto usrio_cli = MakeClientForDeviceBinding(map, *usrio_b, sim_for(*usrio_b));
      if (mfc_cli && usrio_cli) {
        out.gas_modbus = std::make_shared<Gen1GasModbusAdapter>(
            std::move(mfc_cli), mfc_b->unit_id, std::move(usrio_cli), usrio_b->unit_id,
            usrio_b->flow_out_gas_factor, usrio_b->pressure_sensor_installed);
      }
    }
  } else if (domain_instance == "env/internal" || domain_instance == "env/external" ||
             domain_instance == "env") {
    const std::string_view lookup =
        (domain_instance == "env") ? std::string_view("env/internal") : domain_instance;
    if (const auto* b = find_dev("", lookup)) {
      if (auto cli = MakeClientForDeviceBinding(map, *b, sim_for(*b))) {
        out.env_modbus =
            std::make_shared<Gen1EnvModbusAdapter>(std::move(cli), b->unit_id, b->driver_model);
      }
    }
  } else if (domain_instance == "vibration/internal" ||
             domain_instance == "vibration/external" ||
             domain_instance == "vibration") {
    const std::string_view lookup =
        (domain_instance == "vibration") ? std::string_view("vibration/internal") : domain_instance;
    if (const auto* b = find_dev("", lookup)) {
      if (auto cli = MakeClientForDeviceBinding(map, *b, sim_for(*b))) {
        out.vib_modbus = std::make_shared<Gen1VibrationModbusAdapter>(
            std::move(cli), b->unit_id, b->velocity_scale);
      }
    }
  } else if (domain_instance == "pose") {
    if (const auto* b = find_dev("box_inclinometer", "pose")) {
      if (auto cli = MakeClientForDeviceBinding(map, *b, sim_for(*b))) {
        out.pose_modbus = std::make_shared<Gen1PoseModbusAdapter>(
            std::move(cli), b->unit_id, b->pose_axis_map, b->pose_axis_sign,
            b->pose_mount_rpy_deg);
      }
    }
  }
  return out;
}

class BackboneDomainServer final : public IDomainServer {
 public:
  BackboneDomainServer(DomainServerConfig config, DomainAdaptersBinding adapters)
      : cfg_(std::move(config)), adapters_(std::move(adapters)) {
    if (cfg_.domain_instance == "lv") {
      lv_ = std::make_unique<LvController>("lv", cfg_.target_id);
    } else if (cfg_.domain_instance == "hv") {
      hv_ = std::make_unique<HvController>("hv", cfg_.target_id);
    } else if (cfg_.domain_instance == "gas") {
      gas_ = std::make_unique<GasController>("gas", cfg_.target_id);
    } else if (cfg_.domain_instance == "env/external") {
      env_ = std::make_unique<EnvController>("external", "env/external", cfg_.target_id);
    } else if (cfg_.domain_instance == "env/internal" || cfg_.domain_instance == "env") {
      env_ = std::make_unique<EnvController>("internal", cfg_.domain_instance, cfg_.target_id);
    } else if (cfg_.domain_instance == "vibration/external") {
      vib_ = std::make_unique<VibrationController>(
          "external", "vibration/external", cfg_.target_id);
    } else if (cfg_.domain_instance == "vibration/internal" ||
               cfg_.domain_instance == "vibration") {
      vib_ = std::make_unique<VibrationController>(
          "internal", cfg_.domain_instance, cfg_.target_id);
    } else if (cfg_.domain_instance == "pose") {
      pose_ = std::make_unique<PoseController>("pose", cfg_.target_id, cfg_.pose_tilt_warn_deg);
      if (cfg_.pose_ref_roll_deg.has_value() && cfg_.pose_ref_pitch_deg.has_value()) {
        pose_->SetReferenceAngles(*cfg_.pose_ref_roll_deg, *cfg_.pose_ref_pitch_deg);
      }
    }
    state_topic_ = cfg_.state_topic.empty() ? DefaultStateTopic(cfg_.domain_instance)
                                            : cfg_.state_topic;
  }

  ~BackboneDomainServer() override { Stop(); }

  bool Start(std::string& error_out) override {
    std::lock_guard<std::mutex> life_lk(lifecycle_mu_);
    if (running_.load(std::memory_order_acquire)) {
      return true;
    }
    if (!lv_ && !hv_ && !gas_ && !env_ && !vib_ && !pose_) {
      error_out = "unsupported domain_instance: " + cfg_.domain_instance;
      return false;
    }

    try {
      if (cfg_.shared_context != nullptr) {
        ctx_ = cfg_.shared_context;
      } else {
        const bool inproc = IsInprocEndpoint(cfg_.rpc_endpoint) &&
                            (cfg_.state_endpoint.empty() || cfg_.state_endpoint == "none" ||
                             IsInprocEndpoint(cfg_.state_endpoint)) &&
                            (cfg_.local_env_rpc_endpoint.empty() ||
                             IsInprocEndpoint(cfg_.local_env_rpc_endpoint));
        owned_ctx_ = std::make_unique<muon::bb::BackboneContext>(inproc ? 0 : 1);
        ctx_ = owned_ctx_.get();
      }

      if (cfg_.shared_state_pub != nullptr) {
        state_pub_ = cfg_.shared_state_pub;
      } else if (!cfg_.state_endpoint.empty() && cfg_.state_endpoint != "none") {
        owned_state_pub_ =
            std::make_unique<muon::bb::StatePublisher>(*ctx_, cfg_.state_endpoint);
        state_pub_ = owned_state_pub_.get();
      }

      muon::bb::ServiceEndpoint* ep = cfg_.shared_rpc_endpoint;
      if (ep == nullptr) {
        owned_host_ = std::make_unique<muon::bb::NodeHost>(*ctx_);
        ep = &owned_host_->add_endpoint("domain_" + cfg_.domain_instance, cfg_.rpc_endpoint);
      }

      RegisterHandlers(*ep);

      if (owned_state_pub_) {
        owned_state_pub_->start();
      }
      if (owned_host_) {
        owned_host_->start_all();
      }

      if (adapters_.trace_cursor) {
        std::lock_guard<std::mutex> lk(mu_);
        PrimeTraceSnapshotLocked();
      }
      PublishCurrentState();
      running_.store(true, std::memory_order_release);

      if (cfg_.enable_background_loop) {
        stop_bg_.store(false, std::memory_order_release);
        const int tick_ms = std::max(20, cfg_.background_tick_ms);
        bg_thread_ = std::thread([this, tick_ms]() {
          while (!stop_bg_.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(tick_ms));
            if (stop_bg_.load(std::memory_order_acquire)) break;
            std::string err;
            if (!TickOnce(static_cast<double>(tick_ms) / 1000.0, err)) {
              std::cerr << "[muon_domaind:" << cfg_.domain_instance << "] poll warning: "
                        << err << "\n";
            }
          }
        });
      }
      return true;
    } catch (const std::exception& ex) {
      error_out = ex.what();
      StopLocked();
      return false;
    }
  }

  void Stop() override {
    std::lock_guard<std::mutex> life_lk(lifecycle_mu_);
    StopLocked();
  }

  [[nodiscard]] const std::string& rpc_endpoint() const noexcept override {
    return cfg_.rpc_endpoint;
  }
  [[nodiscard]] const std::string& state_endpoint() const noexcept override {
    return cfg_.state_endpoint;
  }
  [[nodiscard]] const std::string& domain_instance() const noexcept override {
    return cfg_.domain_instance;
  }

  bool TickOnce(double dt_s, std::string& error_out) override {
    // Poll optional remote local_env RPC outside mutex so network I/O never stalls RPC handlers.
    bool have_remote_env = false;
    double remote_temp_c = 25.0;
    double remote_rh = 45.0;
    if (hv_ && !adapters_.hv_local_env_modbus && !cfg_.local_env_rpc_endpoint.empty()) {
      have_remote_env = PollRemoteLocalEnv(remote_temp_c, remote_rh);
    }

    bool poll_ok = true;
    std::lock_guard<std::mutex> lk(mu_);
    const bool bypass_active = bypass_.IsActive();
    const double step_dt_s =
        (cfg_.advance_trace_cursor_on_tick && adapters_.trace_cursor)
            ? (adapters_.trace_cursor->is_paused()
                   ? 0.0
                   : std::clamp(dt_s * adapters_.trace_cursor->speedup_factor(), 0.0, 30.0))
            : dt_s;
    if (cfg_.advance_trace_cursor_on_tick && adapters_.trace_cursor) {
      (void)adapters_.trace_cursor->AdvanceFromMonotonic();
    }

    if (lv_) {
      LvPlantInputs in{};
      const LvPlantInputs* pin = nullptr;
      if (adapters_.lv_modbus) {
        if (adapters_.lv_modbus->PollInputs(in, error_out)) {
          pin = &in;
          if (!adopted_initial_hw_) {
            lv_->AdoptHardwareState(in);
            adopted_initial_hw_ = true;
          }
        } else {
          poll_ok = false;
        }
      } else if (adapters_.trace_cursor) {
        hal::HistoricalStationFrame f{};
        if (NextTraceFrame(f)) {
          in = MakeLvInputsFromTrace(f, *lv_);
          pin = &in;
        }
      }
      const auto out = lv_->Step(step_dt_s, pin);
      if (adapters_.lv_modbus && poll_ok && !cfg_.read_only) {
        std::string werr;
        if (!adapters_.lv_modbus->ApplyOutputs(out, werr)) {
          error_out = werr;
          poll_ok = false;
        }
      }
    } else if (hv_) {
      HvPlantInputs in{};
      const HvPlantInputs* pin = nullptr;
      if (adapters_.hv_modbus) {
        if (!adopted_initial_hw_ && !adapters_.trace_cursor) {
          HvPlantOutputs initial_cfg{};
          if (adapters_.hv_modbus->PollInitialConfig(initial_cfg, error_out)) {
            hv_->AdoptHardwareConfig(initial_cfg);
            adopted_initial_hw_ = true;
          } else {
            poll_ok = false;
          }
        }
        if (adapters_.hv_modbus->PollInputs(in, error_out)) {
          pin = &in;
        } else {
          poll_ok = false;
        }
      } else if (adapters_.trace_cursor) {
        hal::HistoricalStationFrame f{};
        if (NextTraceFrame(f)) {
          in = MakeHvInputsFromTrace(f);
          pin = &in;
        }
      }

      if (adapters_.hv_local_env_modbus) {
        EnvPlantInputs ein{};
        std::string eerr;
        if (adapters_.hv_local_env_modbus->PollInputs(ein, eerr)) {
          in.has_local_env = true;
          in.local_temp_c = ein.temperature_c;
          in.local_humidity_rh = ein.humidity_rh;
          if (pin == nullptr) {
            in.observed_utc_ns = ein.observed_utc_ns;
            pin = &in;
          }
        }
      } else if (have_remote_env) {
        in.has_local_env = true;
        in.local_temp_c = remote_temp_c;
        in.local_humidity_rh = remote_rh;
        if (pin == nullptr) {
          in.observed_utc_ns = MakeCurrentHostTimestamp().utc_ns;
          pin = &in;
        }
      }

      const auto out = hv_->Step(step_dt_s, pin);
      if (adapters_.hv_modbus && poll_ok && !cfg_.read_only) {
        std::string werr;
        if (!adapters_.hv_modbus->ApplyOutputs(out, werr)) {
          error_out = werr;
          poll_ok = false;
        }
      }
    } else if (gas_) {
      GasPlantInputs in{};
      const GasPlantInputs* pin = nullptr;
      if (adapters_.gas_modbus) {
        if (adapters_.gas_modbus->PollInputs(in, error_out)) {
          pin = &in;
          if (!adopted_initial_hw_) {
            gas_->AdoptHardwareState(in);
            adopted_initial_hw_ = true;
          }
        } else {
          poll_ok = false;
        }
      } else if (adapters_.trace_cursor) {
        hal::HistoricalStationFrame f{};
        if (NextTraceFrame(f)) {
          in = MakeGasInputsFromTrace(f);
          pin = &in;
        }
      }
      const auto out = gas_->Step(step_dt_s, pin);
      if (adapters_.gas_modbus && poll_ok && !cfg_.read_only) {
        std::string werr;
        if (!adapters_.gas_modbus->ApplyOutputs(out, werr)) {
          error_out = werr;
          poll_ok = false;
        }
      }
    } else if (env_) {
      EnvPlantInputs in{};
      const EnvPlantInputs* pin = nullptr;
      if (adapters_.env_modbus) {
        if (adapters_.env_modbus->PollInputs(in, error_out)) {
          pin = &in;
        } else {
          poll_ok = false;
        }
      } else if (adapters_.trace_cursor) {
        hal::HistoricalStationFrame f{};
        if (NextTraceFrame(f)) {
          in = MakeEnvInputsFromTrace(f, env_->zone());
          pin = &in;
        }
      }
      env_->Step(step_dt_s, pin);
    } else if (vib_) {
      VibrationPlantInputs in{};
      const VibrationPlantInputs* pin = nullptr;
      if (adapters_.vib_modbus) {
        if (adapters_.vib_modbus->PollInputs(in, error_out)) {
          pin = &in;
        } else {
          poll_ok = false;
        }
      } else if (adapters_.trace_cursor) {
        hal::HistoricalStationFrame f{};
        if (NextTraceFrame(f)) {
          in = MakeVibrationInputsFromTrace(f, vib_->zone());
          pin = &in;
        }
      }
      vib_->Step(step_dt_s, pin);
    } else if (pose_) {
      PosePlantInputs in{};
      const PosePlantInputs* pin = nullptr;
      if (adapters_.pose_modbus) {
        if (adapters_.pose_modbus->PollInputs(in, error_out)) {
          pin = &in;
        } else {
          poll_ok = false;
        }
      } else if (adapters_.trace_cursor) {
        hal::HistoricalStationFrame f{};
        if (NextTraceFrame(f)) {
          in = MakePoseInputsFromTrace(f);
          pin = &in;
        }
      }
      const auto out = pose_->Step(step_dt_s, pin, bypass_active);
      if (adapters_.pose_modbus && out.trigger_hw_tare && !cfg_.read_only) {
        std::string werr;
        if (!adapters_.pose_modbus->ApplyOutputs(out, werr)) {
          error_out = werr;
          poll_ok = false;
        }
      }
    }

    PublishCurrentStateLocked();
    return poll_ok;
  }

 private:
  void PrimeTraceSnapshotLocked() {
    hal::HistoricalStationFrame f{};
    if (!NextTraceFrame(f)) {
      return;
    }
    if (lv_) {
      const auto in = MakeLvInputsFromTrace(f, *lv_);
      (void)lv_->Step(0.0, &in);
    } else if (hv_) {
      const auto in = MakeHvInputsFromTrace(f);
      (void)hv_->Step(0.0, &in);
    } else if (gas_) {
      const auto in = MakeGasInputsFromTrace(f);
      (void)gas_->Step(0.0, &in);
    } else if (env_) {
      const auto in = MakeEnvInputsFromTrace(f, env_->zone());
      env_->Step(0.0, &in);
    } else if (vib_) {
      const auto in = MakeVibrationInputsFromTrace(f, vib_->zone());
      vib_->Step(0.0, &in);
    } else if (pose_) {
      const auto in = MakePoseInputsFromTrace(f);
      (void)pose_->Step(0.0, &in, bypass_.IsActive());
    }
  }

  void StopLocked() {
    running_.store(false, std::memory_order_release);
    stop_bg_.store(true, std::memory_order_release);
    if (bg_thread_.joinable()) {
      bg_thread_.join();
    }
    if (local_env_rpc_client_) {
      local_env_rpc_client_->stop();
      local_env_rpc_client_.reset();
    }
    if (owned_host_) {
      owned_host_->stop_all();
      owned_host_.reset();
    }
    if (owned_state_pub_) {
      owned_state_pub_->stop();
      owned_state_pub_.reset();
    }
    if (owned_ctx_) {
      owned_ctx_->shutdown();
      owned_ctx_.reset();
    }
    state_pub_ = nullptr;
    ctx_ = nullptr;
  }

  bool PollRemoteLocalEnv(double& temp_c, double& rh) {
    if (!ctx_ || cfg_.local_env_rpc_endpoint.empty()) {
      return false;
    }
    if (!local_env_rpc_client_) {
      local_env_rpc_client_ =
          std::make_unique<muon::bb::RpcClient>(*ctx_, cfg_.local_env_rpc_endpoint);
    }
    muon::v1::GetStatusRequest req;
    req.set_request_id("hv-local-env");
    req.set_include_alarms(false);
    muon::bb::RpcCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(300);
    const auto res = local_env_rpc_client_->call<muon::v1::GetStatusRequest, muon::v1::EnvStatus>(
        cfg_.local_env_rpc_service, "GetStatus", req, ropts);
    if (!res.status.ok) {
      return false;
    }
    temp_c = res.reply.temperature_c();
    rh = res.reply.humidity_rh();
    return std::isfinite(temp_c) && std::isfinite(rh);
  }

  std::string CurrentStateSummaryLocked() const {
    if (lv_) return lv_->state_summary();
    if (hv_) return hv_->state_summary();
    if (gas_) return gas_->state_summary();
    if (env_) return env_->state_summary();
    if (vib_) return vib_->state_summary();
    if (pose_) return pose_->state_summary();
    return {};
  }

  DomainHealth CurrentHealthLocked() const noexcept {
    if (lv_) return lv_->health();
    if (hv_) return hv_->health();
    if (gas_) return gas_->health();
    if (env_) return env_->health();
    if (vib_) return vib_->health();
    if (pose_) return pose_->health();
    return DomainHealth::kOk;
  }

  muon::v1::LvStatus BuildLvStatusLocked() const {
    muon::v1::LvStatus out;
    FillProtoIdentity(lv_->identity(), out.mutable_identity());
    out.set_health(ToProtoHealth(lv_->health()));
    FillProtoTimestamp(lv_->observed_at(), out.mutable_observed_at());
    for (const auto& r : lv_->rails()) {
      auto* pr = out.add_rails();
      pr->set_rail_id(r.rail_id);
      pr->set_label(r.label);
      pr->set_protected_on(r.protected_on);
      pr->set_enabled(r.enabled);
      pr->set_voltage_v(r.voltage_v);
      pr->set_current_a(r.current_a);
    }
    FillProtoAlarms(lv_->alarms(), out.mutable_alarms());
    return out;
  }

  muon::v1::HvStatus BuildHvStatusLocked() const {
    muon::v1::HvStatus out;
    FillProtoIdentity(hv_->identity(), out.mutable_identity());
    out.set_health(ToProtoHealth(hv_->health()));
    FillProtoTimestamp(hv_->observed_at(), out.mutable_observed_at());
    for (const auto& ch : hv_->channels()) {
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
    }
    FillProtoAlarms(hv_->alarms(), out.mutable_alarms());
    out.set_local_env_interlocked(hv_->local_env_interlocked());
    FillProtoLease(lease_.GetSnapshot(), out.mutable_lease(), /*include_token=*/false);
    FillProtoBypass(bypass_.GetSnapshot(), out.mutable_maintenance_bypass());
    return out;
  }

  muon::v1::GasStatus BuildGasStatusLocked() const {
    muon::v1::GasStatus out;
    FillProtoIdentity(gas_->identity(), out.mutable_identity());
    out.set_health(ToProtoHealth(gas_->health()));
    FillProtoTimestamp(gas_->observed_at(), out.mutable_observed_at());
    out.set_mode(ToProtoGasMode(gas_->mode()));
    out.set_flow_in_sccm(gas_->flow_in_sccm());
    out.set_flow_set_sccm(gas_->flow_set_sccm());
    out.set_flow_out_sccm(gas_->flow_out_sccm());
    out.set_flow_leak_diff_sccm(gas_->flow_leak_diff_sccm());
    out.set_flow_sum_sccm(gas_->flow_sum_sccm());
    out.set_box_pressure_kpa(gas_->box_pressure_kpa());
    out.set_mfc_open(gas_->mfc_open());
    out.set_outlet_valve_open(gas_->outlet_valve_open());
    out.set_cycle_on_minutes(gas_->cycle_on_minutes());
    out.set_cycle_off_minutes(gas_->cycle_off_minutes());
    out.set_cycle_remaining_s(gas_->cycle_remaining_s());
    out.set_pressure_protection_state(ToProtoPressureState(gas_->pressure_protection_state()));
    FillProtoAlarms(gas_->alarms(), out.mutable_alarms());
    return out;
  }

  muon::v1::EnvStatus BuildEnvStatusLocked() const {
    muon::v1::EnvStatus out;
    FillProtoIdentity(env_->identity(), out.mutable_identity());
    out.set_health(ToProtoHealth(env_->health()));
    FillProtoTimestamp(env_->observed_at(), out.mutable_observed_at());
    out.set_zone(env_->zone());
    out.set_temperature_c(env_->temperature_c());
    out.set_humidity_rh(env_->humidity_rh());
    out.set_dewpoint_c(env_->dewpoint_c());
    if (env_->pressure_kpa().has_value()) {
      out.set_pressure_kpa(*env_->pressure_kpa());
    }
    if (env_->hvac_running().has_value()) {
      out.set_hvac_running(*env_->hvac_running());
    }
    if (env_->hvac_set_temp_c().has_value()) {
      out.set_hvac_set_temp_c(*env_->hvac_set_temp_c());
    }
    if (env_->hvac_fault_code().has_value()) {
      out.set_hvac_fault_code(*env_->hvac_fault_code());
    }
    FillProtoAlarms(env_->alarms(), out.mutable_alarms());
    return out;
  }

  muon::v1::VibrationStatus BuildVibStatusLocked() const {
    muon::v1::VibrationStatus out;
    FillProtoIdentity(vib_->identity(), out.mutable_identity());
    out.set_health(ToProtoHealth(vib_->health()));
    auto* s = out.mutable_sample();
    s->set_instance_id(vib_->identity().instance_id);
    s->set_zone(vib_->zone());
    FillProtoTimestamp(vib_->observed_at(), s->mutable_observed_at());
    s->mutable_accel_g()->set_x(vib_->accel_g().x);
    s->mutable_accel_g()->set_y(vib_->accel_g().y);
    s->mutable_accel_g()->set_z(vib_->accel_g().z);
    s->set_dynamic_rms_g(vib_->dynamic_rms_g());
    s->set_peak_g(vib_->peak_g());
    s->mutable_vel_mm_s()->set_x(vib_->vel_mm_s().x);
    s->mutable_vel_mm_s()->set_y(vib_->vel_mm_s().y);
    s->mutable_vel_mm_s()->set_z(vib_->vel_mm_s().z);
    s->set_vel_norm_mm_s(vib_->vel_norm_mm_s());
    s->mutable_disp_um()->set_x(vib_->disp_um().x);
    s->mutable_disp_um()->set_y(vib_->disp_um().y);
    s->mutable_disp_um()->set_z(vib_->disp_um().z);
    s->mutable_dom_freq_hz()->set_x(vib_->dom_freq_hz().x);
    s->mutable_dom_freq_hz()->set_y(vib_->dom_freq_hz().y);
    s->mutable_dom_freq_hz()->set_z(vib_->dom_freq_hz().z);
    s->set_sensor_temp_c(vib_->sensor_temp_c());
    s->set_shock_detected(vib_->shock_detected());
    FillProtoAlarms(vib_->alarms(), out.mutable_alarms());
    return out;
  }

  muon::v1::PoseStatus BuildPoseStatusLocked() const {
    muon::v1::PoseStatus out;
    FillProtoIdentity(pose_->identity(), out.mutable_identity());
    out.set_health(ToProtoHealth(pose_->health()));
    auto* att = out.mutable_attitude();
    FillProtoTimestamp(pose_->observed_at(), att->mutable_observed_at());
    att->set_roll_deg(pose_->roll_deg());
    att->set_pitch_deg(pose_->pitch_deg());
    att->set_yaw_deg(pose_->yaw_deg());
    att->set_sensor_temp_c(pose_->sensor_temp_c());
    att->set_tare_locked(pose_->tare_locked());
    att->set_tilt_shifted(pose_->tilt_shifted());
    for (double c : pose_->cov_3x3_deg2()) {
      att->add_cov_3x3_deg2(c);
    }
    if (pose_->outdoor_extrinsics().has_value()) {
      const auto& ex = *pose_->outdoor_extrinsics();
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
    FillProtoAlarms(pose_->alarms(), out.mutable_alarms());
    return out;
  }

  void PublishCurrentState() {
    std::lock_guard<std::mutex> lk(mu_);
    PublishCurrentStateLocked();
  }

  void PublishCurrentStateLocked() {
    if (!state_pub_) return;
    std::string alias;
    if (cfg_.publish_base_topic_alias) {
      if (cfg_.domain_instance == "env/internal") alias = "domains/env/status";
      else if (cfg_.domain_instance == "vibration/internal") alias = "domains/vibration/status";
    }

    if (lv_) {
      const auto msg = BuildLvStatusLocked();
      state_pub_->publish_proto(state_topic_, msg);
    } else if (hv_) {
      const auto msg = BuildHvStatusLocked();
      state_pub_->publish_proto(state_topic_, msg);
    } else if (gas_) {
      const auto msg = BuildGasStatusLocked();
      state_pub_->publish_proto(state_topic_, msg);
    } else if (env_) {
      const auto msg = BuildEnvStatusLocked();
      state_pub_->publish_proto(state_topic_, msg);
      if (!alias.empty()) state_pub_->publish_proto(alias, msg);
    } else if (vib_) {
      const auto msg = BuildVibStatusLocked();
      state_pub_->publish_proto(state_topic_, msg);
      if (!alias.empty()) state_pub_->publish_proto(alias, msg);
    } else if (pose_) {
      const auto msg = BuildPoseStatusLocked();
      state_pub_->publish_proto(state_topic_, msg);
    }
  }

  bool AuthorizeMutationLocked(const std::string& lease_tok,
                               bool bypass_lease,
                               const std::string& req_id,
                               muon::bb::RpcStatus& err_out,
                               const muon::bb::RpcContext* rctx = nullptr) {
    if (cfg_.read_only) {
      err_out = MakeRpcError(
          409, "READ_ONLY_MODE",
          "Domain server is running in --read-only commissioning mode; hardware writes disabled",
          "Read Only Mode", req_id);
      return false;
    }
    if (!bypass_lease) {
      if (IsLocalBreakGlassRequest(rctx)) {
        std::string bg_deny;
        if (!muon::bb::IsAuthorizedLocalBreakGlassPeer(*rctx, &bg_deny)) {
          err_out = MakeRpcError(403, "BREAK_GLASS_LOCAL_ONLY", bg_deny,
                                 "Break-Glass Local Only", req_id);
          return false;
        }
        const std::string bg_owner =
            "break_glass:" + muon::bb::ResolvePeerUsername(rctx->peer_uid);
        (void)lease_.ForceReclaim(bg_owner, 300.0);
        PublishCurrentStateLocked();
        return true;
      }
      bool locked_by_other = false;
      std::string err_code;
      std::string detail;
      if (!lease_.CheckCommandAccess(lease_tok, cfg_.require_lease_for_commands, locked_by_other,
                                     err_code, detail)) {
        err_out = MakeRpcError(423, err_code, detail, "Control Lease Locked", req_id);
        return false;
      }
    }
    return true;
  }

  void PushOutputsToHardwareLocked() {
    if (cfg_.read_only) return;
    std::string err;
    if (lv_ && adapters_.lv_modbus) {
      (void)adapters_.lv_modbus->ApplyOutputs(lv_->Step(0.0, nullptr), err);
    } else if (hv_ && adapters_.hv_modbus) {
      (void)adapters_.hv_modbus->ApplyOutputs(hv_->CurrentPlantOutputs(), err);
    } else if (gas_ && adapters_.gas_modbus) {
      (void)adapters_.gas_modbus->ApplyOutputs(gas_->Step(0.0, nullptr), err);
    } else if (pose_ && adapters_.pose_modbus) {
      const auto out = pose_->ConsumePendingOutputs();
      if (out.trigger_hw_tare) {
        (void)adapters_.pose_modbus->ApplyOutputs(out, err);
      }
    }
  }

  muon::bb::RpcStatus ExecuteSafetyVerbLocked(muon::v1::SafetyPreemptionVerb verb,
                                              const std::string& req_id,
                                              const std::string& reason,
                                              muon::v1::CommandResponse& rep) {
    muon::bb::RpcStatus err_st = muon::bb::RpcStatus::Ok();
    if (!AuthorizeMutationLocked("", /*bypass_lease=*/true, req_id, err_st)) {
      rep.set_request_id(req_id);
      rep.set_accepted(false);
      rep.set_error_code(err_st.error_code);
      rep.set_message(err_st.detail);
      return err_st;
    }

    const std::string prev = CurrentStateSummaryLocked();
    const bool is_abort = (verb == muon::v1::SAFETY_PREEMPTION_ABORT);
    if (lv_) {
      if (is_abort) lv_->Abort();
      else lv_->SafeStandby();
    } else if (hv_) {
      if (is_abort) hv_->Abort();
      else hv_->SafeStandby();
    } else if (gas_) {
      if (is_abort) gas_->Abort();
      else gas_->SafeStandby();
    }
    PushOutputsToHardwareLocked();
    PublishCurrentStateLocked();

    rep.set_request_id(req_id);
    rep.set_accepted(true);
    rep.set_previous_state(prev);
    rep.set_state(CurrentStateSummaryLocked());
    rep.set_health(ToProtoHealth(CurrentHealthLocked()));
    rep.set_action_summary(is_abort ? "abort" : "safe_standby");
    rep.set_message(reason);
    return muon::bb::RpcStatus::Ok();
  }

  muon::bb::RpcStatus HandleLeaseActionLocked(const Json& p,
                                              const std::string& req_id,
                                              muon::v1::CommandResponse& rep,
                                              const muon::bb::RpcContext* rctx = nullptr) {
    const std::string action = p.value("action", p.value("op", std::string{"status"}));
    LeaseResult res{};
    if (action == "status" || action == "get") {
      res.ok = true;
      res.snapshot = lease_.GetSnapshot();
    } else if (action == "acquire") {
      const std::string owner = p.value("owner", p.value("holder", std::string{"operator"}));
      const double ttl = p.value("ttl_seconds", 30.0);
      const std::string existing = p.value("lease_id", std::string{});
      res = lease_.Acquire(owner, ttl, existing);
    } else if (action == "renew") {
      res = lease_.Renew(p.value("lease_id", std::string{}), p.value("ttl_seconds", 30.0));
    } else if (action == "release") {
      res = lease_.Release(p.value("lease_id", std::string{}));
    } else if (action == "force_reclaim") {
      std::string bg_deny;
      const bool is_bg = rctx != nullptr && IsLocalBreakGlassRequest(rctx) &&
                         muon::bb::IsAuthorizedLocalBreakGlassPeer(*rctx, &bg_deny);
      if (!IsServiceOrCoreCaller(rctx) && !is_bg) {
        const std::string ec = IsLocalBreakGlassRequest(rctx) ? "BREAK_GLASS_LOCAL_ONLY"
                                                              : "FORCE_RECLAIM_FORBIDDEN";
        const std::string msg =
            !bg_deny.empty()
                ? bg_deny
                : "FORCE_RECLAIM is restricted to InstrumentCore or local SO_PEERCRED break-glass";
        return MakeRpcError(403, ec, msg, "Force Reclaim Forbidden", req_id);
      }
      const std::string owner =
          is_bg ? ("break_glass:" + muon::bb::ResolvePeerUsername(rctx->peer_uid))
                : p.value("owner", p.value("holder", std::string{"instrument_core"}));
      const double ttl = p.value("ttl_seconds", 30.0);
      res = lease_.ForceReclaim(owner, ttl);
    } else {
      return MakeRpcError(400, "INVALID_LEASE_ACTION", "Unknown lease action: " + action,
                          "Invalid Lease Action", req_id);
    }
    rep.set_request_id(req_id);
    rep.set_accepted(res.ok);
    rep.set_previous_state(CurrentStateSummaryLocked());
    rep.set_state(CurrentStateSummaryLocked());
    rep.set_health(ToProtoHealth(CurrentHealthLocked()));
    const bool include_tok = res.ok && action != "status" && action != "get" && action != "release";
    rep.set_action_summary(LeaseSnapshotToJson(res.snapshot, include_tok).dump());
    rep.set_error_code(res.error_code);
    rep.set_message(res.message);
    if (!res.ok) {
      const int code = res.locked_by_other ? 423 : 400;
      return MakeRpcError(code, res.error_code, res.message, "Control Lease Error", req_id);
    }
    PublishCurrentStateLocked();
    return muon::bb::RpcStatus::Ok();
  }

  muon::bb::RpcStatus HandleBypassActionLocked(const Json& p,
                                               const std::string& req_id,
                                               const std::string& issued_by,
                                               muon::v1::CommandResponse& rep,
                                               const std::string& lease_tok = {},
                                               const muon::bb::RpcContext* rctx = nullptr) {
    muon::bb::RpcStatus auth_err = muon::bb::RpcStatus::Ok();
    if (!AuthorizeMutationLocked(lease_tok, IsServiceOrCoreCaller(rctx), req_id, auth_err, rctx)) {
      return auth_err;
    }
    double ttl_s = 0.0;
    try {
      if (p.contains("ttl_seconds")) {
        if (!p["ttl_seconds"].is_number()) {
          return MakeRpcError(400, "INVALID_PARAMETERS", "ttl_seconds must be numeric",
                              "Invalid Parameters", req_id);
        }
        ttl_s = p["ttl_seconds"].get<double>();
      }
    } catch (const std::exception& ex) {
      return MakeRpcError(400, "INVALID_PARAMETERS", ex.what(), "Invalid Parameters", req_id);
    }

    const std::string reason = p.value("reason", std::string{});
    const std::string actor = p.value("issued_by", issued_by.empty() ? std::string{"operator"}
                                                                     : issued_by);
    if (ttl_s <= 0.0) {
      bypass_.Clear();
    } else {
      if (!bypass_.Activate(ttl_s, reason.empty() ? "maintenance" : reason, actor)) {
        return MakeRpcError(400, "INVALID_BYPASS_TTL",
                            "ttl_seconds must be in (0, 86400] with non-empty reason",
                            "Invalid Bypass TTL", req_id);
      }
    }

    if (pose_) {
      // Preserves existing observed_at without overwriting trace replay UTC timestamp.
      pose_->RefreshBypassState(bypass_.IsActive());
    }
    PublishCurrentStateLocked();
    rep.set_request_id(req_id);
    rep.set_accepted(true);
    rep.set_previous_state(CurrentStateSummaryLocked());
    rep.set_state(CurrentStateSummaryLocked());
    rep.set_health(ToProtoHealth(CurrentHealthLocked()));
    rep.set_action_summary(BypassSnapshotToJson(bypass_.GetSnapshot()).dump());
    rep.set_message("maintenance_bypass updated");
    return muon::bb::RpcStatus::Ok();
  }

  muon::bb::RpcStatus HandleCommandRequest(const muon::bb::RpcContext& rctx,
                                           const muon::v1::CommandRequest& req,
                                           muon::v1::CommandResponse& rep) {
    const std::string req_id = !req.request_id().empty() ? req.request_id() : rctx.request_id;
    const std::string tok = !req.lease_token().empty() ? req.lease_token() : rctx.lease_token;

    Json params = Json::object();
    if (!req.json_params().empty()) {
      try {
        params = Json::parse(req.json_params());
        if (!params.is_object()) {
          return MakeRpcError(400, "INVALID_PARAMETERS", "json_params must be a JSON object",
                              "Invalid Parameters", req_id);
        }
      } catch (const std::exception& ex) {
        return MakeRpcError(400, "INVALID_JSON", ex.what(), "Invalid JSON", req_id);
      }
    }

    // Normalize command verb from req.command or params["action"]/params["command"].
    std::string cmd = req.command();
    if (cmd.empty() || cmd == "Command" || cmd == "command") {
      cmd = params.value("command", params.value("action", cmd));
    }
    const Json& subp = (params.contains("parameters") && params["parameters"].is_object())
                           ? params["parameters"]
                           : params;

    std::lock_guard<std::mutex> lk(mu_);
    if (cmd == "manage_lease" || cmd == "lease" || cmd == "acquire" || cmd == "renew" ||
        cmd == "release" || cmd == "force_reclaim") {
      Json lp = subp;
      if (!lp.contains("action") &&
          (cmd == "acquire" || cmd == "renew" || cmd == "release" || cmd == "force_reclaim")) {
        lp["action"] = cmd;
      }
      return HandleLeaseActionLocked(lp, req_id, rep, &rctx);
    }
    if (cmd == "set_bypass" || cmd == "bypass") {
      return HandleBypassActionLocked(subp, req_id, req.issued_by(), rep, tok, &rctx);
    }
    if (cmd == "safe_standby") {
      return ExecuteSafetyVerbLocked(muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY, req_id,
                                     subp.value("reason", std::string{"safe_standby"}), rep);
    }
    if (cmd == "abort") {
      return ExecuteSafetyVerbLocked(muon::v1::SAFETY_PREEMPTION_ABORT, req_id,
                                     subp.value("reason", std::string{"abort"}), rep);
    }

    muon::bb::RpcStatus err_st = muon::bb::RpcStatus::Ok();
    if (!AuthorizeMutationLocked(tok, /*bypass_lease=*/false, req_id, err_st, &rctx)) {
      rep.set_request_id(req_id);
      rep.set_accepted(false);
      rep.set_error_code(err_st.error_code);
      rep.set_message(err_st.detail);
      return err_st;
    }

    const std::string prev = CurrentStateSummaryLocked();
    std::string ec;
    std::string em;
    bool ok = false;

    try {
      if (lv_ && cmd == "set_rail") {
        if (!subp.contains("rail_id") || !subp["rail_id"].is_string() ||
            !subp.contains("enable") || !subp["enable"].is_boolean()) {
          return MakeRpcError(400, "INVALID_PARAMETERS",
                              "set_rail requires string rail_id and boolean enable",
                              "Invalid Parameters", req_id);
        }
        ok = lv_->SetRail(subp["rail_id"].get<std::string>(), subp["enable"].get<bool>(), ec, em);
      } else if (hv_ && cmd == "set_channel") {
        if (!subp.contains("channel_id") || !subp["channel_id"].is_string()) {
          return MakeRpcError(400, "INVALID_PARAMETERS", "set_channel requires string channel_id",
                              "Invalid Parameters", req_id);
        }
        HvChannelConfigUpdate upd{};
        if (subp.contains("enable") && subp["enable"].is_boolean() && !subp["enable"].get<bool>()) {
          upd.setpoint_v = 0.0;
        } else if (subp.contains("setpoint_v")) {
          if (!subp["setpoint_v"].is_number()) {
            return MakeRpcError(400, "INVALID_PARAMETERS", "setpoint_v must be a number",
                                "Invalid Parameters", req_id);
          }
          upd.setpoint_v = subp["setpoint_v"].get<double>();
        }
        if (subp.contains("ramp_up_v_per_s")) {
          if (!subp["ramp_up_v_per_s"].is_number()) {
            return MakeRpcError(400, "INVALID_PARAMETERS", "ramp_up_v_per_s must be numeric",
                                "Invalid Parameters", req_id);
          }
          upd.ramp_up_v_per_s = subp["ramp_up_v_per_s"].get<double>();
        }
        if (subp.contains("ramp_down_v_per_s")) {
          if (!subp["ramp_down_v_per_s"].is_number()) {
            return MakeRpcError(400, "INVALID_PARAMETERS", "ramp_down_v_per_s must be numeric",
                                "Invalid Parameters", req_id);
          }
          upd.ramp_down_v_per_s = subp["ramp_down_v_per_s"].get<double>();
        }
        if (subp.contains("current_limit_na")) {
          if (!subp["current_limit_na"].is_number()) {
            return MakeRpcError(400, "INVALID_PARAMETERS", "current_limit_na must be numeric",
                                "Invalid Parameters", req_id);
          }
          upd.current_limit_na = subp["current_limit_na"].get<double>();
        }
        if (subp.contains("current_limit_enabled")) {
          if (!subp["current_limit_enabled"].is_boolean()) {
            return MakeRpcError(400, "INVALID_PARAMETERS",
                                "current_limit_enabled must be boolean", "Invalid Parameters",
                                req_id);
          }
          upd.current_limit_enabled = subp["current_limit_enabled"].get<bool>();
        }
        ok = hv_->SetChannel(subp["channel_id"].get<std::string>(), upd, ec, em);
      } else if (hv_ && cmd == "clear_trip") {
        ok = hv_->ClearTrip(subp.value("channel_id", std::string{"all"}), ec, em);
      } else if (gas_ && (cmd == "set_mode" || cmd == "set_flow")) {
        ok = true;
        if (subp.contains("mode")) {
          if (!subp["mode"].is_string()) {
            return MakeRpcError(400, "INVALID_PARAMETERS", "mode must be a string",
                                "Invalid Parameters", req_id);
          }
          std::optional<double> on_m;
          std::optional<double> off_m;
          if (subp.contains("cycle_on_minutes")) {
            on_m = subp["cycle_on_minutes"].get<double>();
          }
          if (subp.contains("cycle_off_minutes")) {
            off_m = subp["cycle_off_minutes"].get<double>();
          }
          ok = gas_->SetMode(subp["mode"].get<std::string>(), on_m, off_m, ec, em);
        }
        if (ok && subp.contains("flow_set_sccm")) {
          if (!subp["flow_set_sccm"].is_number()) {
            return MakeRpcError(400, "INVALID_PARAMETERS", "flow_set_sccm must be numeric",
                                "Invalid Parameters", req_id);
          }
          ok = gas_->SetFlow(subp["flow_set_sccm"].get<double>(), ec, em);
        }
      } else if (vib_ && cmd == "ack_shock") {
        vib_->AckShock();
        ok = true;
      } else if (pose_ && cmd == "tare") {
        ok = pose_->Tare(bypass_.IsActive(), ec, em);
      } else {
        return MakeRpcError(400, "UNSUPPORTED_COMMAND",
                            "Unsupported command '" + cmd + "' for domain " + cfg_.domain_instance,
                            "Unsupported Command", req_id);
      }
    } catch (const std::exception& ex) {
      return MakeRpcError(400, "INVALID_PARAMETERS", ex.what(), "Invalid Parameters", req_id);
    }

    rep.set_request_id(req_id);
    rep.set_accepted(ok);
    rep.set_previous_state(prev);
    rep.set_state(CurrentStateSummaryLocked());
    rep.set_health(ToProtoHealth(CurrentHealthLocked()));
    rep.set_action_summary(cmd);
    rep.set_error_code(ec);
    rep.set_message(em);

    if (!ok) {
      const int http_st =
          (ec == "MAINTENANCE_BYPASS_REQUIRED" || ec == "HV_CHANNEL_TRIPPED" ||
           ec == "HV_LOCAL_ENV_INTERLOCKED" || ec == "HV_LOCAL_ENV_HAZARD_ACTIVE" ||
           ec == "HV_EMERGENCY_CUT_LATCHED" || ec == "PROTECTED_RAIL_IMMUTABLE")
              ? 409
              : 400;
      return MakeRpcError(http_st, ec, em, ec, req_id);
    }

    PushOutputsToHardwareLocked();
    PublishCurrentStateLocked();
    return muon::bb::RpcStatus::Ok();
  }

  void RegisterHandlers(muon::bb::ServiceEndpoint& ep) {
    std::vector<std::string> services{cfg_.domain_instance};
    if (cfg_.domain_instance == "env/internal") {
      services.emplace_back("env_internal");
    } else if (cfg_.domain_instance == "env/external") {
      services.emplace_back("env_external");
    } else if (cfg_.domain_instance == "vibration/internal") {
      services.emplace_back("vib_internal");
    } else if (cfg_.domain_instance == "vibration/external") {
      services.emplace_back("vib_external");
    }
    if (cfg_.shared_rpc_endpoint == nullptr) {
      if (cfg_.domain_instance == "env/internal" || cfg_.domain_instance == "env/external") {
        services.emplace_back("env");
      } else if (cfg_.domain_instance == "vibration/internal" ||
                 cfg_.domain_instance == "vibration/external") {
        services.emplace_back("vibration");
      }
    } else {
      if (cfg_.domain_instance == "env/internal") services.emplace_back("env");
      else if (cfg_.domain_instance == "vibration/internal") services.emplace_back("vibration");
    }

    for (const auto& svc : services) {
      // Common lease/bypass/command/safety handlers across all domains
      ep.register_handler<muon::v1::CommandRequest, muon::v1::CommandResponse>(
          svc, "Command",
          [this](const muon::bb::RpcContext& rctx, const muon::v1::CommandRequest& req,
                 muon::v1::CommandResponse& rep) {
            return HandleCommandRequest(rctx, req, rep);
          });

      ep.register_handler<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
          svc, "ManageLease",
          [this](const muon::bb::RpcContext& rctx, const muon::v1::ManageLeaseRequest& req,
                 muon::v1::ManageLeaseResponse& rep) {
            std::lock_guard<std::mutex> lk(mu_);
            const double ttl = req.ttl_seconds() > 0U ? static_cast<double>(req.ttl_seconds())
                                                      : 30.0;
            const std::string owner = !req.holder().empty() ? req.holder()
                                                            : std::string{"operator"};
            LeaseResult res{};
            switch (req.action()) {
              case muon::v1::LEASE_ACTION_GET:
              case muon::v1::LEASE_ACTION_UNSPECIFIED:
                res.ok = true;
                res.snapshot = lease_.GetSnapshot();
                break;
              case muon::v1::LEASE_ACTION_ACQUIRE:
                res = lease_.Acquire(owner, ttl, req.token());
                break;
              case muon::v1::LEASE_ACTION_RENEW:
                res = lease_.Renew(req.token(), ttl);
                break;
              case muon::v1::LEASE_ACTION_RELEASE:
                res = lease_.Release(req.token());
                break;
              case muon::v1::LEASE_ACTION_FORCE_RECLAIM: {
                std::string bg_deny;
                const bool is_bg = IsLocalBreakGlassRequest(&rctx) &&
                                   muon::bb::IsAuthorizedLocalBreakGlassPeer(rctx, &bg_deny);
                if (!IsServiceOrCoreCaller(&rctx) && !is_bg) {
                  rep.set_ok(false);
                  const std::string ec = IsLocalBreakGlassRequest(&rctx)
                                             ? "BREAK_GLASS_LOCAL_ONLY"
                                             : "FORCE_RECLAIM_FORBIDDEN";
                  const std::string msg =
                      !bg_deny.empty()
                          ? bg_deny
                          : "FORCE_RECLAIM is restricted to InstrumentCore or local SO_PEERCRED break-glass";
                  rep.set_error_code(ec);
                  rep.set_message(msg);
                  FillProtoLease(lease_.GetSnapshot(), rep.mutable_lease(), /*include_token=*/false);
                  return MakeRpcError(403, ec, msg, "Force Reclaim Forbidden", rctx.request_id);
                }
                const std::string bg_owner =
                    is_bg ? ("break_glass:" + muon::bb::ResolvePeerUsername(rctx.peer_uid))
                          : owner;
                res = lease_.ForceReclaim(bg_owner, ttl);
                break;
              }
              default:
                res.ok = false;
                res.error_code = "INVALID_LEASE_ACTION";
                res.message = "Unknown lease action";
                res.snapshot = lease_.GetSnapshot();
                break;
            }
            rep.set_ok(res.ok);
            rep.set_error_code(res.error_code);
            rep.set_message(res.message);
            const bool is_get = (req.action() == muon::v1::LEASE_ACTION_GET ||
                                 req.action() == muon::v1::LEASE_ACTION_UNSPECIFIED);
            const bool include_token =
                res.ok && !is_get && req.action() != muon::v1::LEASE_ACTION_RELEASE;
            FillProtoLease(res.snapshot, rep.mutable_lease(), include_token);
            if (!res.ok) {
              const int code = res.locked_by_other ? 423 : 400;
              return MakeRpcError(code, res.error_code, res.message, "Control Lease Error",
                                  rctx.request_id);
            }
            PublishCurrentStateLocked();
            return muon::bb::RpcStatus::Ok();
          });

      ep.register_handler<muon::v1::SetBypassRequest, muon::v1::SetBypassResponse>(
          svc, "SetBypass",
          [this](const muon::bb::RpcContext& rctx, const muon::v1::SetBypassRequest& req,
                 muon::v1::SetBypassResponse& rep) {
            std::lock_guard<std::mutex> lk(mu_);
            const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                               : rctx.lease_token;
            muon::bb::RpcStatus err_st = muon::bb::RpcStatus::Ok();
            if (!AuthorizeMutationLocked(tok, IsServiceOrCoreCaller(&rctx), rctx.request_id,
                                         err_st, &rctx)) {
              rep.set_ok(false);
              rep.set_error_code(err_st.error_code);
              rep.set_message(err_st.detail);
              FillProtoBypass(bypass_.GetSnapshot(), rep.mutable_bypass());
              return err_st;
            }
            const std::string actor = !req.issued_by().empty() ? req.issued_by()
                                                               : std::string{"operator"};
            const double ttl_s = static_cast<double>(req.ttl_seconds());
            if (!req.enable() || ttl_s <= 0.0) {
              bypass_.Clear();
            } else {
              const std::string reason = req.reason().empty() ? std::string{"maintenance"}
                                                              : req.reason();
              if (!bypass_.Activate(ttl_s, reason, actor)) {
                rep.set_ok(false);
                rep.set_error_code("INVALID_BYPASS_TTL");
                rep.set_message("ttl_seconds must be in (0, 86400] with non-empty reason");
                FillProtoBypass(bypass_.GetSnapshot(), rep.mutable_bypass());
                return MakeRpcError(400, "INVALID_BYPASS_TTL", rep.message(),
                                    "Invalid Bypass TTL", rctx.request_id);
              }
            }
            if (pose_) {
              pose_->RefreshBypassState(bypass_.IsActive());
            }
            PublishCurrentStateLocked();
            rep.set_ok(true);
            rep.set_message("maintenance_bypass updated");
            FillProtoBypass(bypass_.GetSnapshot(), rep.mutable_bypass());
            return muon::bb::RpcStatus::Ok();
          });

      ep.register_handler<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
          svc, "SafetyCommand",
          [this](const muon::bb::RpcContext& rctx, const muon::v1::SafetyCommandRequest& req,
                 muon::v1::CommandResponse& rep) {
            std::lock_guard<std::mutex> lk(mu_);
            return ExecuteSafetyVerbLocked(req.verb(), rctx.request_id, req.reason(), rep);
          });

      if (lv_) {
        ep.register_handler<muon::v1::GetStatusRequest, muon::v1::LvStatus>(
            svc, "GetStatus",
            [this](const muon::bb::RpcContext&, const muon::v1::GetStatusRequest&,
                   muon::v1::LvStatus& rep) {
              std::lock_guard<std::mutex> lk(mu_);
              rep = BuildLvStatusLocked();
              return muon::bb::RpcStatus::Ok();
            });
        ep.register_handler<muon::v1::LvSetRailRequest, muon::v1::CommandResponse>(
            svc, "SetRail",
            [this](const muon::bb::RpcContext& rctx, const muon::v1::LvSetRailRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::bb::RpcStatus err_st = muon::bb::RpcStatus::Ok();
              if (!AuthorizeMutationLocked(tok, false, req_id, err_st, &rctx)) {
                return err_st;
              }
              const std::string prev = lv_->state_summary();
              std::string ec, em;
              const bool ok = lv_->SetRail(req.rail_id(), req.enable(), ec, em);
              rep.set_request_id(req_id);
              rep.set_accepted(ok);
              rep.set_previous_state(prev);
              rep.set_state(lv_->state_summary());
              rep.set_health(ToProtoHealth(lv_->health()));
              rep.set_action_summary(req.rail_id());
              rep.set_error_code(ec);
              rep.set_message(em);
              if (!ok) {
                return MakeRpcError(ec == "PROTECTED_RAIL_IMMUTABLE" ? 409 : 400, ec, em, ec, req_id);
              }
              PushOutputsToHardwareLocked();
              PublishCurrentStateLocked();
              return muon::bb::RpcStatus::Ok();
            });
        ep.register_handler<muon::v1::LvAllOffRequest, muon::v1::CommandResponse>(
            svc, "AllOff",
            [this](const muon::bb::RpcContext& rctx, const muon::v1::LvAllOffRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::bb::RpcStatus err_st = muon::bb::RpcStatus::Ok();
              if (!AuthorizeMutationLocked(tok, false, req_id, err_st, &rctx)) {
                return err_st;
              }
              const std::string prev = lv_->state_summary();
              lv_->SafeStandby();
              rep.set_request_id(req_id);
              rep.set_accepted(true);
              rep.set_previous_state(prev);
              rep.set_state(lv_->state_summary());
              rep.set_health(ToProtoHealth(lv_->health()));
              rep.set_action_summary("all_off");
              rep.set_message(req.reason());
              PushOutputsToHardwareLocked();
              PublishCurrentStateLocked();
              return muon::bb::RpcStatus::Ok();
            });
      } else if (hv_) {
        ep.register_handler<muon::v1::GetStatusRequest, muon::v1::HvStatus>(
            svc, "GetStatus",
            [this](const muon::bb::RpcContext&, const muon::v1::GetStatusRequest&,
                   muon::v1::HvStatus& rep) {
              std::lock_guard<std::mutex> lk(mu_);
              rep = BuildHvStatusLocked();
              return muon::bb::RpcStatus::Ok();
            });
        ep.register_handler<muon::v1::HvSetChannelRequest, muon::v1::CommandResponse>(
            svc, "SetChannel",
            [this](const muon::bb::RpcContext& rctx, const muon::v1::HvSetChannelRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::bb::RpcStatus err_st = muon::bb::RpcStatus::Ok();
              if (!AuthorizeMutationLocked(tok, false, req_id, err_st, &rctx)) {
                return err_st;
              }
              HvChannelConfigUpdate upd{};
              if (req.has_enable() && !req.enable()) {
                upd.setpoint_v = 0.0;
              } else if (req.has_setpoint_v()) {
                upd.setpoint_v = req.setpoint_v();
              }
              if (req.has_ramp_v_per_s()) {
                upd.ramp_up_v_per_s = req.ramp_v_per_s();
                upd.ramp_down_v_per_s = req.ramp_v_per_s();
              }
              if (req.has_ramp_up_v_per_s()) {
                upd.ramp_up_v_per_s = req.ramp_up_v_per_s();
              }
              if (req.has_ramp_down_v_per_s()) {
                upd.ramp_down_v_per_s = req.ramp_down_v_per_s();
              }
              if (req.has_current_limit_na()) {
                upd.current_limit_na = req.current_limit_na();
              }
              if (req.has_current_limit_enabled()) {
                upd.current_limit_enabled = req.current_limit_enabled();
              }
              const std::string prev = hv_->state_summary();
              std::string ec, em;
              const bool ok = hv_->SetChannel(req.channel_id(), upd, ec, em);
              rep.set_request_id(req_id);
              rep.set_accepted(ok);
              rep.set_previous_state(prev);
              rep.set_state(hv_->state_summary());
              rep.set_health(ToProtoHealth(hv_->health()));
              rep.set_action_summary(req.channel_id());
              rep.set_error_code(ec);
              rep.set_message(em);
              if (!ok) {
                const int st_code =
                    (ec == "HV_CHANNEL_TRIPPED" || ec == "HV_LOCAL_ENV_INTERLOCKED" ||
                     ec == "HV_EMERGENCY_CUT_LATCHED")
                        ? 409
                        : 400;
                return MakeRpcError(st_code, ec, em, ec, req_id);
              }
              PushOutputsToHardwareLocked();
              PublishCurrentStateLocked();
              return muon::bb::RpcStatus::Ok();
            });
        ep.register_handler<muon::v1::HvRampAllOffRequest, muon::v1::CommandResponse>(
            svc, "RampAllOff",
            [this](const muon::bb::RpcContext& rctx, const muon::v1::HvRampAllOffRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::bb::RpcStatus err_st = muon::bb::RpcStatus::Ok();
              if (!AuthorizeMutationLocked(tok, false, req_id, err_st, &rctx)) {
                return err_st;
              }
              const std::string prev = hv_->state_summary();
              hv_->SafeStandby();
              rep.set_request_id(req_id);
              rep.set_accepted(true);
              rep.set_previous_state(prev);
              rep.set_state(hv_->state_summary());
              rep.set_health(ToProtoHealth(hv_->health()));
              rep.set_action_summary("ramp_all_off");
              rep.set_message(req.reason());
              PushOutputsToHardwareLocked();
              PublishCurrentStateLocked();
              return muon::bb::RpcStatus::Ok();
            });
        ep.register_handler<muon::v1::HvClearTripRequest, muon::v1::CommandResponse>(
            svc, "ClearTrip",
            [this](const muon::bb::RpcContext& rctx, const muon::v1::HvClearTripRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::bb::RpcStatus err_st = muon::bb::RpcStatus::Ok();
              if (!AuthorizeMutationLocked(tok, false, req_id, err_st, &rctx)) {
                return err_st;
              }
              const std::string prev = hv_->state_summary();
              std::string ec, em;
              const std::string ch = req.channel_id().empty() ? std::string{"all"}
                                                              : req.channel_id();
              const bool ok = hv_->ClearTrip(ch, ec, em);
              rep.set_request_id(req_id);
              rep.set_accepted(ok);
              rep.set_previous_state(prev);
              rep.set_state(hv_->state_summary());
              rep.set_health(ToProtoHealth(hv_->health()));
              rep.set_action_summary("clear_trip:" + ch);
              rep.set_error_code(ec);
              rep.set_message(em);
              if (!ok) {
                const int st_code =
                    (ec == "HV_LOCAL_ENV_HAZARD_ACTIVE" || ec == "HV_LOCAL_ENV_INTERLOCKED") ? 409
                                                                                             : 400;
                return MakeRpcError(st_code, ec, em, ec, req_id);
              }
              PushOutputsToHardwareLocked();
              PublishCurrentStateLocked();
              return muon::bb::RpcStatus::Ok();
            });
      } else if (gas_) {
        ep.register_handler<muon::v1::GetStatusRequest, muon::v1::GasStatus>(
            svc, "GetStatus",
            [this](const muon::bb::RpcContext&, const muon::v1::GetStatusRequest&,
                   muon::v1::GasStatus& rep) {
              std::lock_guard<std::mutex> lk(mu_);
              rep = BuildGasStatusLocked();
              return muon::bb::RpcStatus::Ok();
            });
        auto handle_gas_cmd = [this](const muon::bb::RpcContext& rctx,
                                     const muon::v1::GasCommandRequest& req,
                                     muon::v1::CommandResponse& rep) {
          const std::string req_id = rctx.request_id;
          const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                             : rctx.lease_token;
          std::lock_guard<std::mutex> lk(mu_);
          muon::bb::RpcStatus err_st = muon::bb::RpcStatus::Ok();
          if (!AuthorizeMutationLocked(tok, false, req_id, err_st, &rctx)) {
            return err_st;
          }
          const std::string prev = gas_->state_summary();
          std::string ec, em;
          bool ok = true;
          std::string mstr;
          if (req.has_purge() && req.purge()) {
            mstr = "purge";
          } else if (req.has_mode()) {
            mstr = GasModeFromProto(req.mode());
            if (mstr.empty()) {
              ec = "INVALID_GAS_MODE";
              em = "mode must be continuous, auto_cycle, closed, or purge";
              ok = false;
            }
          }
          std::optional<double> on_m =
              req.has_cycle_on_minutes() ? std::optional<double>(req.cycle_on_minutes())
                                         : std::nullopt;
          std::optional<double> off_m =
              req.has_cycle_off_minutes() ? std::optional<double>(req.cycle_off_minutes())
                                          : std::nullopt;
          if (ok && (!mstr.empty() || on_m.has_value() || off_m.has_value())) {
            const std::string target_mode = !mstr.empty() ? mstr : gas_->mode();
            ok = gas_->SetMode(target_mode, on_m, off_m, ec, em);
          }
          if (ok && req.has_flow_set_sccm()) {
            ok = gas_->SetFlow(req.flow_set_sccm(), ec, em);
          }
          rep.set_request_id(req_id);
          rep.set_accepted(ok);
          rep.set_previous_state(prev);
          rep.set_state(gas_->state_summary());
          rep.set_health(ToProtoHealth(gas_->health()));
          rep.set_action_summary(gas_->mode());
          rep.set_error_code(ec);
          rep.set_message(em);
          if (!ok) {
            return MakeRpcError(400, ec, em, ec, req_id);
          }
          PushOutputsToHardwareLocked();
          PublishCurrentStateLocked();
          return muon::bb::RpcStatus::Ok();
        };
        ep.register_handler<muon::v1::GasCommandRequest, muon::v1::CommandResponse>(
            svc, "Command", handle_gas_cmd);
        ep.register_handler<muon::v1::GasCommandRequest, muon::v1::CommandResponse>(
            svc, "SetMode", handle_gas_cmd);
        ep.register_handler<muon::v1::GasCommandRequest, muon::v1::CommandResponse>(
            svc, "ConfigureDuty", handle_gas_cmd);
        ep.register_handler<muon::v1::GasSetFlowRequest, muon::v1::CommandResponse>(
            svc, "SetFlow",
            [this](const muon::bb::RpcContext& rctx, const muon::v1::GasSetFlowRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::bb::RpcStatus err_st = muon::bb::RpcStatus::Ok();
              if (!AuthorizeMutationLocked(tok, false, req_id, err_st, &rctx)) {
                return err_st;
              }
              const std::string prev = gas_->state_summary();
              std::string ec, em;
              bool ok = true;
              if (req.has_purge() && req.purge()) {
                ok = gas_->SetMode("purge", std::nullopt, std::nullopt, ec, em);
              }
              if (ok) {
                ok = gas_->SetFlow(req.flow_set_sccm(), ec, em);
              }
              rep.set_request_id(req_id);
              rep.set_accepted(ok);
              rep.set_previous_state(prev);
              rep.set_state(gas_->state_summary());
              rep.set_health(ToProtoHealth(gas_->health()));
              rep.set_action_summary("set_flow");
              rep.set_error_code(ec);
              rep.set_message(em);
              if (!ok) {
                return MakeRpcError(400, ec, em, ec, req_id);
              }
              PushOutputsToHardwareLocked();
              PublishCurrentStateLocked();
              return muon::bb::RpcStatus::Ok();
            });
        ep.register_handler<muon::v1::GasStopFlowRequest, muon::v1::CommandResponse>(
            svc, "StopFlow",
            [this](const muon::bb::RpcContext& rctx, const muon::v1::GasStopFlowRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::bb::RpcStatus err_st = muon::bb::RpcStatus::Ok();
              if (!AuthorizeMutationLocked(tok, false, req_id, err_st, &rctx)) {
                return err_st;
              }
              const std::string prev = gas_->state_summary();
              gas_->SafeStandby();
              rep.set_request_id(req_id);
              rep.set_accepted(true);
              rep.set_previous_state(prev);
              rep.set_state(gas_->state_summary());
              rep.set_health(ToProtoHealth(gas_->health()));
              rep.set_action_summary("stop_flow");
              rep.set_message(req.reason());
              PushOutputsToHardwareLocked();
              PublishCurrentStateLocked();
              return muon::bb::RpcStatus::Ok();
            });
      } else if (env_) {
        ep.register_handler<muon::v1::GetStatusRequest, muon::v1::EnvStatus>(
            svc, "GetStatus",
            [this](const muon::bb::RpcContext&, const muon::v1::GetStatusRequest&,
                   muon::v1::EnvStatus& rep) {
              std::lock_guard<std::mutex> lk(mu_);
              rep = BuildEnvStatusLocked();
              return muon::bb::RpcStatus::Ok();
            });
      } else if (vib_) {
        ep.register_handler<muon::v1::GetStatusRequest, muon::v1::VibrationStatus>(
            svc, "GetStatus",
            [this](const muon::bb::RpcContext&, const muon::v1::GetStatusRequest&,
                   muon::v1::VibrationStatus& rep) {
              std::lock_guard<std::mutex> lk(mu_);
              rep = BuildVibStatusLocked();
              return muon::bb::RpcStatus::Ok();
            });
        ep.register_handler<muon::v1::VibrationAckShockRequest, muon::v1::CommandResponse>(
            svc, "AckShock",
            [this](const muon::bb::RpcContext& rctx, const muon::v1::VibrationAckShockRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::bb::RpcStatus err_st = muon::bb::RpcStatus::Ok();
              if (!AuthorizeMutationLocked(tok, false, req_id, err_st, &rctx)) {
                return err_st;
              }
              const std::string prev = vib_->state_summary();
              vib_->AckShock();
              rep.set_request_id(req_id);
              rep.set_accepted(true);
              rep.set_previous_state(prev);
              rep.set_state(vib_->state_summary());
              rep.set_health(ToProtoHealth(vib_->health()));
              rep.set_action_summary("ack_shock");
              rep.set_message(req.reason());
              PublishCurrentStateLocked();
              return muon::bb::RpcStatus::Ok();
            });
      } else if (pose_) {
        ep.register_handler<muon::v1::GetStatusRequest, muon::v1::PoseStatus>(
            svc, "GetStatus",
            [this](const muon::bb::RpcContext&, const muon::v1::GetStatusRequest&,
                   muon::v1::PoseStatus& rep) {
              std::lock_guard<std::mutex> lk(mu_);
              rep = BuildPoseStatusLocked();
              return muon::bb::RpcStatus::Ok();
            });
        ep.register_handler<muon::v1::PoseTareRequest, muon::v1::CommandResponse>(
            svc, "Tare",
            [this](const muon::bb::RpcContext& rctx, const muon::v1::PoseTareRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::bb::RpcStatus err_st = muon::bb::RpcStatus::Ok();
              if (!AuthorizeMutationLocked(tok, false, req_id, err_st, &rctx)) {
                return err_st;
              }
              const std::string prev = pose_->state_summary();
              std::string ec, em;
              const bool clear_tare = req.has_clear_tare() && req.clear_tare();
              const std::optional<double> r_roll =
                  req.has_ref_roll_deg() ? std::optional<double>(req.ref_roll_deg()) : std::nullopt;
              const std::optional<double> r_pitch =
                  req.has_ref_pitch_deg() ? std::optional<double>(req.ref_pitch_deg())
                                          : std::nullopt;
              const std::optional<double> r_yaw =
                  req.has_ref_yaw_deg() ? std::optional<double>(req.ref_yaw_deg()) : std::nullopt;
              const bool ok =
                  pose_->ConfigureTare(bypass_.IsActive(), clear_tare, r_roll, r_pitch, r_yaw,
                                       ec, em);
              rep.set_request_id(req_id);
              rep.set_accepted(ok);
              rep.set_previous_state(prev);
              rep.set_state(pose_->state_summary());
              rep.set_health(ToProtoHealth(pose_->health()));
              rep.set_action_summary(clear_tare ? "clear_tare" : "tare");
              rep.set_error_code(ec);
              rep.set_message(em);
              if (!ok) {
                const int http_st = (ec == "MAINTENANCE_BYPASS_REQUIRED") ? 409 : 400;
                return MakeRpcError(http_st, ec, em, ec, req_id);
              }
              PushOutputsToHardwareLocked();
              PublishCurrentStateLocked();
              return muon::bb::RpcStatus::Ok();
            });
      }
    }
  }

  DomainServerConfig cfg_;
  DomainAdaptersBinding adapters_;

  bool NextTraceFrame(hal::HistoricalStationFrame& frame_out) const {
    if (!adapters_.trace_cursor) return false;
    const auto opt = adapters_.trace_cursor->CurrentFrame();
    if (!opt.has_value()) return false;
    frame_out = *opt;
    return true;
  }

  mutable std::mutex lifecycle_mu_;
  std::atomic<bool> running_{false};
  std::atomic<bool> stop_bg_{false};
  std::thread bg_thread_;

  std::unique_ptr<muon::bb::BackboneContext> owned_ctx_;
  std::unique_ptr<muon::bb::NodeHost> owned_host_;
  std::unique_ptr<muon::bb::StatePublisher> owned_state_pub_;
  muon::bb::BackboneContext* ctx_{nullptr};
  muon::bb::StatePublisher* state_pub_{nullptr};
  std::string state_topic_;

  std::unique_ptr<muon::bb::RpcClient> local_env_rpc_client_;

  mutable std::mutex mu_;
  bool adopted_initial_hw_{false};
  std::unique_ptr<LvController> lv_;
  std::unique_ptr<HvController> hv_;
  std::unique_ptr<GasController> gas_;
  std::unique_ptr<EnvController> env_;
  std::unique_ptr<VibrationController> vib_;
  std::unique_ptr<PoseController> pose_;
  LeaseManager lease_;
  MaintenanceBypassState bypass_;
};

std::unique_ptr<IDomainServer> MakeBackboneDomainServer(DomainServerConfig config,
                                                        DomainAdaptersBinding adapters) {
  return std::make_unique<BackboneDomainServer>(std::move(config), std::move(adapters));
}

StationDomainBundle::StationDomainBundle(muon::bb::BackboneContext* external_ctx)
    : external_ctx_(external_ctx) {}

StationDomainBundle::~StationDomainBundle() { StopAll(); }

bool StationDomainBundle::StartAll(const std::string& target_id,
                                   bool require_lease_for_commands,
                                   const hal::DeviceMap* device_map,
                                   std::shared_ptr<hal::SimModbusBus> sim_bus,
                                   std::shared_ptr<hal::TraceReplayCursor> trace_cursor,
                                   std::string* error_out,
                                   const std::string& rpc_endpoint,
                                   const std::string& state_endpoint,
                                   bool enable_background_loop,
                                   bool sim_only,
                                   bool advance_cursor_on_tick_all) {
  StopAll();
  rpc_endpoint_ = rpc_endpoint;
  state_endpoint_ = state_endpoint;
  trace_cursor_ = trace_cursor;
  advance_cursor_on_tick_all_ = advance_cursor_on_tick_all;

  muon::bb::BackboneContext* ctx = external_ctx_;
  if (ctx == nullptr) {
    const bool inproc = IsInprocEndpoint(rpc_endpoint_) &&
                        (state_endpoint_.empty() || IsInprocEndpoint(state_endpoint_));
    owned_ctx_ = std::make_unique<muon::bb::BackboneContext>(inproc ? 0 : 1);
    ctx = owned_ctx_.get();
  }

  try {
    node_host_ = std::make_unique<muon::bb::NodeHost>(*ctx);
    endpoint_ = &node_host_->add_endpoint("station_domains", rpc_endpoint_);
    if (!state_endpoint_.empty() && state_endpoint_ != "none") {
      state_pub_ = std::make_unique<muon::bb::StatePublisher>(*ctx, state_endpoint_);
    }

    const std::vector<std::string> domains = {
        "lv",           "hv",           "gas",          "env/internal",
        "env/external", "vibration/internal", "vibration/external", "pose",
    };

    for (const auto& dom : domains) {
      DomainServerConfig cfg{};
      cfg.domain_instance = dom;
      cfg.target_id = target_id;
      cfg.rpc_endpoint = rpc_endpoint_;
      cfg.state_endpoint = state_endpoint_;
      cfg.shared_context = ctx;
      cfg.shared_rpc_endpoint = endpoint_;
      cfg.shared_state_pub = state_pub_.get();
      cfg.require_lease_for_commands = require_lease_for_commands;
      cfg.enable_background_loop = enable_background_loop;
      cfg.publish_base_topic_alias = (dom == "env/internal" || dom == "vibration/internal");
      cfg.advance_trace_cursor_on_tick = false;

      DomainAdaptersBinding bind{};
      if (device_map != nullptr && !sim_only) {
        bind = BuildModbusAdaptersFromDeviceMap(*device_map, dom, sim_bus);
      }
      if (device_map != nullptr && dom == "pose") {
        const auto devs = device_map->DevicesForDomain("pose");
        if (!devs.empty()) {
          cfg.pose_ref_roll_deg = devs.front().pose_ref_roll_deg;
          cfg.pose_ref_pitch_deg = devs.front().pose_ref_pitch_deg;
          cfg.pose_tilt_warn_deg = devs.front().pose_tilt_warn_deg;
        }
      }
      if (trace_cursor) {
        bind.trace_cursor = trace_cursor;
      }

      auto srv = MakeBackboneDomainServer(cfg, std::move(bind));
      std::string err;
      if (!srv->Start(err)) {
        if (error_out) *error_out = err;
        StopAll();
        return false;
      }
      servers_.emplace(dom, std::move(srv));
    }

    if (state_pub_) {
      state_pub_->start();
    }
    node_host_->start_all();
    for (auto& kv : servers_) {
      if (kv.second) (void)kv.second->TickOnce(0.05);
    }
    return true;
  } catch (const std::exception& ex) {
    if (error_out) *error_out = ex.what();
    StopAll();
    return false;
  }
}

void StationDomainBundle::StopAll() {
  for (auto& kv : servers_) {
    if (kv.second) kv.second->Stop();
  }
  servers_.clear();
  if (node_host_) {
    node_host_->stop_all();
    node_host_.reset();
  }
  endpoint_ = nullptr;
  if (state_pub_) {
    state_pub_->stop();
    state_pub_.reset();
  }
  if (owned_ctx_) {
    owned_ctx_->shutdown();
    owned_ctx_.reset();
  }
}

void StationDomainBundle::TickAll(double dt_s) {
  double eff_dt = dt_s;
  if (advance_cursor_on_tick_all_ && trace_cursor_) {
    eff_dt = trace_cursor_->is_paused()
                 ? 0.0
                 : std::clamp(dt_s * trace_cursor_->speedup_factor(), 0.0, 30.0);
    (void)trace_cursor_->AdvanceFromMonotonic();
  }
  for (auto& kv : servers_) {
    if (kv.second) (void)kv.second->TickOnce(eff_dt);
  }
}

IDomainServer* StationDomainBundle::GetServer(std::string_view domain_instance) const {
  const auto it = servers_.find(std::string(domain_instance));
  return (it != servers_.end()) ? it->second.get() : nullptr;
}

std::vector<std::string> StationDomainBundle::DomainInstances() const {
  std::vector<std::string> out;
  out.reserve(servers_.size());
  for (const auto& kv : servers_) {
    out.push_back(kv.first);
  }
  return out;
}

}  // namespace muon::domains
