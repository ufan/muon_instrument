#include "muon/domains/domain_server.hh"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <iostream>
#include <limits>
#include <mutex>
#include <set>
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

bool IsInprocEndpoint(std::string_view ep) noexcept {
  return ep.rfind("inproc://", 0U) == 0U;
}

bool IsServiceOrCoreCaller(const muon::backbone::ControlContext* rctx) noexcept {
  if (rctx == nullptr) return false;
  if (rctx->auth_source.rfind("gateway", 0U) == 0U || rctx->auth_source == "tcp_unverified") {
    return false;
  }
  if (!muon::backbone::IsLocalKernelPeer(*rctx)) {
    return false;
  }
  return rctx->role == "service" || rctx->caller == "muon_instrument_core" ||
         rctx->caller == "muon-stationd" || rctx->caller == "muon_stationd" ||
         rctx->principal == "instrument_core" || rctx->principal == "coordinator" ||
         rctx->principal == "service";
}

bool IsLocalBreakGlassRequest(const muon::backbone::ControlContext* rctx) noexcept {
  return rctx != nullptr && rctx->auth_source == "local_break_glass";
}

muon::backbone::ControlStatus MakeRpcError(int status,
                                 const std::string& code,
                                 const std::string& detail,
                                 const std::string& title = {},
                                 const std::string& req_id = {}) {
  muon::backbone::ControlStatus st =
      muon::backbone::ControlStatus::Error(status, code, detail, title.empty() ? code : title);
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
  return "state/domain/" + std::string(domain_instance) + "/status";
}

}  // namespace

DomainAdaptersBinding BuildModbusAdaptersFromDeviceMap(
    const hal::DeviceMap& map,
    std::string_view domain_instance,
    std::shared_ptr<hal::SimModbusBus> sim_bus,
    const std::map<std::string, std::shared_ptr<hal::SimModbusBus>>* sim_buses_by_id,
    bool suppress_cross_bus_local_env_modbus) {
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
    const auto vec = map.DevicesForDomain(dom);
    if (!vec.empty()) {
      return map.FindComponent(vec.front().component_id);
    }
    if (!component_id.empty()) {
      if (const auto* b = map.FindComponent(component_id)) {
        return b;
      }
    }
    return nullptr;
  };

  const DomainKind kind = ClassifyDomainKind(domain_instance);
  if (kind == DomainKind::kLv) {
    const std::string_view comp = (domain_instance == "lv") ? "lv_pdu" : "";
    if (const auto* b = find_dev(comp, domain_instance)) {
      if (auto cli = MakeClientForDeviceBinding(map, *b, sim_for(*b))) {
        out.lv_modbus = std::make_shared<Gen1LvModbusAdapter>(std::move(cli), b->unit_id);
      }
    }
  } else if (kind == DomainKind::kHv) {
    const std::string_view comp = (domain_instance == "hv") ? "hv_bias_4ch" : "";
    const hal::DeviceBinding* hv_b = find_dev(comp, domain_instance);
    if (hv_b != nullptr) {
      if (auto cli = MakeClientForDeviceBinding(map, *hv_b, sim_for(*hv_b))) {
        out.hv_modbus = std::make_shared<Gen1HvModbusAdapter>(std::move(cli), hv_b->unit_id);
      }
    }
    if (!suppress_cross_bus_local_env_modbus) {
      if (const auto* env_b = find_dev("box_th_sensor", "env/internal")) {
        if (auto env_cli = MakeClientForDeviceBinding(map, *env_b, sim_for(*env_b))) {
          out.hv_local_env_modbus = std::make_shared<Gen1EnvModbusAdapter>(
              std::move(env_cli), env_b->unit_id, env_b->driver_model);
        }
      }
    }
  } else if (kind == DomainKind::kGas) {
    const auto devs = map.DevicesForDomain(domain_instance);
    const hal::DeviceBinding* mfc_b =
        (domain_instance == "gas") ? map.FindComponent("gas_mfc") : nullptr;
    const hal::DeviceBinding* usrio_b =
        (domain_instance == "gas") ? map.FindComponent("gas_usrio") : nullptr;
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
  } else if (kind == DomainKind::kEnv) {
    const std::string_view lookup =
        (domain_instance == "env") ? std::string_view("env/internal") : domain_instance;
    if (const auto* b = find_dev("", lookup)) {
      if (auto cli = MakeClientForDeviceBinding(map, *b, sim_for(*b))) {
        out.env_modbus =
            std::make_shared<Gen1EnvModbusAdapter>(std::move(cli), b->unit_id, b->driver_model);
      }
    }
  } else if (kind == DomainKind::kVibration) {
    const std::string_view lookup =
        (domain_instance == "vibration") ? std::string_view("vibration/internal") : domain_instance;
    if (const auto* b = find_dev("", lookup)) {
      if (auto cli = MakeClientForDeviceBinding(map, *b, sim_for(*b))) {
        out.vib_modbus = std::make_shared<Gen1VibrationModbusAdapter>(
            std::move(cli), b->unit_id, b->velocity_scale);
      }
    }
  } else if (kind == DomainKind::kPose) {
    const std::string_view comp = (domain_instance == "pose") ? "box_inclinometer" : "";
    if (const auto* b = find_dev(comp, domain_instance)) {
      if (auto cli = MakeClientForDeviceBinding(map, *b, sim_for(*b))) {
        out.pose_modbus = std::make_shared<Gen1PoseModbusAdapter>(
            std::move(cli), b->unit_id, b->pose_axis_map, b->pose_axis_sign,
            b->pose_mount_rpy_deg);
      }
    }
  }
  return out;
}

class BackboneDomainServer final : public IDomainServer, private IBackendEventSink {
 public:
  BackboneDomainServer(DomainServerConfig config,
                       DomainAdaptersBinding adapters,
                       std::unique_ptr<IDomainBackend> explicit_backend)
      : cfg_(std::move(config)),
        adapters_(std::move(adapters)),
        backend_(std::move(explicit_backend)) {
    state_topic_ = cfg_.state_topic.empty() ? DefaultStateTopic(cfg_.domain_instance)
                                            : cfg_.state_topic;
  }

  ~BackboneDomainServer() override { Stop(); }

  bool Start(std::string& error_out) override {
    std::lock_guard<std::mutex> life_lk(lifecycle_mu_);
    if (running_.load(std::memory_order_acquire)) {
      return true;
    }

    const DomainKind expected_kind = ClassifyDomainKind(cfg_.domain_instance);
    if (expected_kind == DomainKind::kUnknown) {
      error_out = "unsupported domain_instance: " + cfg_.domain_instance;
      return false;
    }

    if (!EnsureBackendInitialized(expected_kind, error_out)) {
      return false;
    }
    backend_->SetEventSink(this);

    try {
      if (cfg_.shared_context != nullptr) {
        ctx_ = cfg_.shared_context;
      } else {
        const bool inproc = IsInprocEndpoint(cfg_.rpc_endpoint) &&
                            (cfg_.state_endpoint.empty() || cfg_.state_endpoint == "none" ||
                             IsInprocEndpoint(cfg_.state_endpoint)) &&
                            (cfg_.local_env_rpc_endpoint.empty() ||
                             IsInprocEndpoint(cfg_.local_env_rpc_endpoint));
        owned_ctx_ = std::make_unique<muon::backbone::BackboneContext>(inproc ? 0 : 1);
        ctx_ = owned_ctx_.get();
      }

      if (cfg_.shared_state_pub != nullptr) {
        state_pub_ = cfg_.shared_state_pub;
      } else if (!cfg_.state_endpoint.empty() && cfg_.state_endpoint != "none") {
        owned_state_pub_ =
            std::make_unique<muon::backbone::StatePublisher>(*ctx_, cfg_.state_endpoint);
        state_pub_ = owned_state_pub_.get();
      }

      muon::backbone::ControlServer* ep = cfg_.shared_rpc_endpoint;
      if (ep == nullptr) {
        owned_host_ = std::make_unique<muon::backbone::ControlNodeHost>(*ctx_);
        ep = &owned_host_->add_endpoint("domain_" + cfg_.domain_instance, cfg_.rpc_endpoint);
      }

      RegisterHandlers(*ep);

      if (owned_state_pub_) {
        owned_state_pub_->start();
      }
      if (owned_host_) {
        owned_host_->start_all();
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
              std::cerr << "[muon-domaind:" << cfg_.domain_instance << "] poll warning: "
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

  [[nodiscard]] muon::v1::DomainBackendCapabilities DescribeBackendCapabilities() const override {
    std::lock_guard<std::mutex> lk(mu_);
    muon::v1::DomainBackendCapabilities out;
    if (backend_) {
      backend_->DescribeCapabilities(out);
      if (out.instance_id().empty()) {
        out.set_instance_id(cfg_.domain_instance);
      }
      if (cfg_.read_only) {
        out.set_read_only(true);
      }
    } else {
      out.set_domain_kind(DomainKindName(ClassifyDomainKind(cfg_.domain_instance)));
      out.set_instance_id(cfg_.domain_instance);
      out.set_read_only(cfg_.read_only);
    }
    return out;
  }

  [[nodiscard]] std::string ReadCustomTelemetryJson() const override {
    std::lock_guard<std::mutex> lk(mu_);
    return backend_ ? backend_->ReadCustomTelemetryJson() : std::string{};
  }

  bool TickOnce(double dt_s, std::string& error_out) override {
    // Prefer lock-free atomic LVC cache (TD-QUAL-28) over blocking remote RPC.
    LocalEnvFeed remote_env{};
    if (hv_ != nullptr && hv_->NeedsRemoteLocalEnv()) {
      if (cfg_.local_env_cache != nullptr) {
        remote_env = cfg_.local_env_cache->Load();
      } else if (!cfg_.local_env_rpc_endpoint.empty()) {
        remote_env.valid = PollRemoteLocalEnv(remote_env.temperature_c, remote_env.humidity_rh);
        if (remote_env.valid) {
          const auto ts = MakeCurrentHostTimestamp();
          remote_env.observed_utc_ns = ts.utc_ns;
          remote_env.observed_mono_ns = ts.mono_ns;
        }
      }
    }

    std::lock_guard<std::mutex> lk(mu_);
    if (!backend_) {
      error_out = "domain backend not initialized";
      return false;
    }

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

    const bool poll_ok =
        backend_->Step(step_dt_s, bypass_active, remote_env.valid ? &remote_env : nullptr,
                       error_out);
    PublishCurrentStateLocked();
    return poll_ok;
  }

 private:
  void OnBackendStateChanged() override {
    if (!running_.load(std::memory_order_acquire)) {
      return;
    }
    PublishCurrentState();
  }

  bool EnsureBackendInitialized(DomainKind expected_kind, std::string& error_out) {
    if (!backend_) {
      for (const auto& so_path : cfg_.plugin_paths) {
        if (!DomainBackendRegistry::Global().LoadPlugin(so_path, error_out)) {
          return false;
        }
      }

      std::string chosen_backend = cfg_.backend_id;
      std::string chosen_params = cfg_.backend_params_json.empty() ? "{}" : cfg_.backend_params_json;

      if (chosen_backend.empty()) {
        if (adapters_.trace_cursor != nullptr) {
          chosen_backend = "trace_replay";
        } else if (adapters_.HasAnyHardwareAdapter()) {
          chosen_backend = "gen1_modbus";
        } else if (cfg_.device_map != nullptr) {
          const std::string_view lookup =
              (cfg_.domain_instance == "env")
                  ? std::string_view("env/internal")
                  : ((cfg_.domain_instance == "vibration")
                         ? std::string_view("vibration/internal")
                         : std::string_view(cfg_.domain_instance));
          if (const auto* bnd = cfg_.device_map->FindBinding(lookup)) {
            chosen_backend = bnd->backend;
            if ((chosen_params.empty() || chosen_params == "{}") && !bnd->params_json.empty()) {
              chosen_params = bnd->params_json;
            }
          } else if (cfg_.require_hardware) {
            // Hardware mode without a binding in device_map MUST fail closed via gen1_modbus
            // unbound fault ([P0-1]), never silently running Sim!
            chosen_backend = "gen1_modbus";
          } else {
            chosen_backend = "sim";
          }
        } else if (cfg_.require_hardware) {
          chosen_backend = "gen1_modbus";
        } else {
          chosen_backend = "sim";
        }
      }

      BackendBuildContext bctx{};
      bctx.domain_instance = cfg_.domain_instance;
      bctx.target_id = cfg_.target_id;
      bctx.params_json = chosen_params;
      bctx.read_only = cfg_.read_only;
      bctx.require_hardware = cfg_.require_hardware;
      bctx.suppress_cross_bus_local_env_modbus =
          cfg_.suppress_cross_bus_local_env_modbus || (cfg_.local_env_cache != nullptr);
      bctx.device_map = cfg_.device_map;
      bctx.board_sessions = cfg_.board_sessions;
      bctx.sim_bus = cfg_.sim_bus;
      bctx.sim_buses_by_id = cfg_.sim_buses_by_id;
      bctx.trace_cursor = adapters_.trace_cursor;
      bctx.pose_ref_roll_deg = cfg_.pose_ref_roll_deg;
      bctx.pose_ref_pitch_deg = cfg_.pose_ref_pitch_deg;
      bctx.pose_tilt_warn_deg = cfg_.pose_tilt_warn_deg;
      bctx.legacy_adapters = adapters_;

      backend_ = DomainBackendRegistry::Global().Create(chosen_backend, bctx, error_out);
      if (!backend_) {
        return false;
      }
    }

    if (backend_->kind() != expected_kind) {
      error_out = "backend '" + backend_->backend_id() + "' kind '" +
                  DomainKindName(backend_->kind()) + "' mismatches domain '" +
                  cfg_.domain_instance + "' (" + DomainKindName(expected_kind) + ")";
      backend_.reset();
      return false;
    }

    if (!backend_->Initialize(error_out)) {
      backend_.reset();
      return false;
    }

    lv_ = dynamic_cast<ILvBackend*>(backend_.get());
    hv_ = dynamic_cast<IHvBackend*>(backend_.get());
    gas_ = dynamic_cast<IGasBackend*>(backend_.get());
    env_ = dynamic_cast<IEnvBackend*>(backend_.get());
    vib_ = dynamic_cast<IVibrationBackend*>(backend_.get());
    pose_ = dynamic_cast<IPoseBackend*>(backend_.get());
    return true;
  }

  void StopLocked() {
    running_.store(false, std::memory_order_release);
    stop_bg_.store(true, std::memory_order_release);
    if (bg_thread_.joinable()) {
      bg_thread_.join();
    }
    if (owned_host_) {
      owned_host_->stop_all();
      owned_host_.reset();
    }
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (backend_) {
        backend_->SetEventSink(nullptr);
        backend_->Shutdown();
      }
      if (local_env_rpc_client_) {
        local_env_rpc_client_->stop();
        local_env_rpc_client_.reset();
      }
      state_pub_ = nullptr;
      ctx_ = nullptr;
    }
    if (owned_state_pub_) {
      owned_state_pub_->stop();
      owned_state_pub_.reset();
    }
    if (owned_ctx_) {
      owned_ctx_->shutdown();
      owned_ctx_.reset();
    }
  }

  bool PollRemoteLocalEnv(double& temp_c, double& rh) {
    if (!ctx_ || cfg_.local_env_rpc_endpoint.empty()) {
      return false;
    }
    if (!local_env_rpc_client_) {
      local_env_rpc_client_ =
          std::make_unique<muon::backbone::ControlClient>(*ctx_, cfg_.local_env_rpc_endpoint);
    }
    muon::v1::GetStatusRequest req;
    req.set_request_id("hv-local-env");
    req.set_include_alarms(false);
    muon::backbone::ControlCallOptions ropts{};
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
    return backend_ ? backend_->state_summary() : std::string{};
  }

  DomainHealth CurrentHealthLocked() const noexcept {
    return backend_ ? backend_->health() : DomainHealth::kFault;
  }

  template <typename ProtoStatusT>
  void StampGovernanceEnvelopeLocked(ProtoStatusT& out) const {
    if (backend_ && out.identity().capabilities_size() == 0) {
      muon::v1::DomainBackendCapabilities bcaps;
      backend_->DescribeCapabilities(bcaps);
      for (const auto& feat : bcaps.features()) {
        out.mutable_identity()->add_capabilities(feat);
      }
    }
    FillProtoLease(lease_.GetSnapshot(), out.mutable_lease(), /*include_token=*/false);
    FillProtoBypass(bypass_.GetSnapshot(), out.mutable_maintenance_bypass());
  }

  muon::v1::LvStatus BuildLvStatusLocked() const {
    muon::v1::LvStatus out;
    if (lv_) lv_->FillStatus(out);
    StampGovernanceEnvelopeLocked(out);
    return out;
  }

  muon::v1::HvStatus BuildHvStatusLocked() const {
    muon::v1::HvStatus out;
    if (hv_) hv_->FillStatus(out);
    StampGovernanceEnvelopeLocked(out);
    return out;
  }

  muon::v1::GasStatus BuildGasStatusLocked() const {
    muon::v1::GasStatus out;
    if (gas_) gas_->FillStatus(out);
    StampGovernanceEnvelopeLocked(out);
    return out;
  }

  muon::v1::EnvStatus BuildEnvStatusLocked() const {
    muon::v1::EnvStatus out;
    if (env_) env_->FillStatus(out);
    StampGovernanceEnvelopeLocked(out);
    return out;
  }

  muon::v1::VibrationStatus BuildVibStatusLocked() const {
    muon::v1::VibrationStatus out;
    if (vib_) vib_->FillStatus(out);
    StampGovernanceEnvelopeLocked(out);
    return out;
  }

  muon::v1::PoseStatus BuildPoseStatusLocked() const {
    muon::v1::PoseStatus out;
    if (pose_) pose_->FillStatus(out);
    StampGovernanceEnvelopeLocked(out);
    return out;
  }

  void PublishCurrentState() {
    std::lock_guard<std::mutex> lk(mu_);
    PublishCurrentStateLocked();
  }

  void PublishCurrentStateLocked() {
    if (!state_pub_) return;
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
    } else if (vib_) {
      const auto msg = BuildVibStatusLocked();
      state_pub_->publish_proto(state_topic_, msg);
    } else if (pose_) {
      const auto msg = BuildPoseStatusLocked();
      state_pub_->publish_proto(state_topic_, msg);
    }
  }

  bool AuthorizeMutationLocked(const std::string& lease_tok,
                               bool bypass_lease,
                               const std::string& req_id,
                               muon::backbone::ControlStatus& err_out,
                               const muon::backbone::ControlContext* rctx = nullptr) {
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
        if (!muon::backbone::IsAuthorizedLocalBreakGlassPeer(*rctx, &bg_deny)) {
          err_out = MakeRpcError(403, "BREAK_GLASS_LOCAL_ONLY", bg_deny,
                                 "Break-Glass Local Only", req_id);
          return false;
        }
        const std::string bg_owner =
            "break_glass:" + muon::backbone::ResolvePeerUsername(rctx->peer_uid);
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

  muon::backbone::ControlStatus ExecuteSafetyVerbLocked(muon::v1::SafetyPreemptionVerb verb,
                                              const std::string& req_id,
                                              const std::string& reason,
                                              muon::v1::CommandResponse& rep) {
    muon::backbone::ControlStatus err_st = muon::backbone::ControlStatus::Ok();
    if (!AuthorizeMutationLocked("", /*bypass_lease=*/true, req_id, err_st)) {
      rep.set_request_id(req_id);
      rep.set_accepted(false);
      rep.set_error_code(err_st.error_code);
      rep.set_message(err_st.detail);
      return err_st;
    }

    const std::string prev = CurrentStateSummaryLocked();
    const bool is_abort = (verb == muon::v1::SAFETY_PREEMPTION_ABORT);
    std::string hw_err;
    const bool ok = backend_ ? backend_->SafetyPreempt(verb, reason, hw_err) : false;
    PublishCurrentStateLocked();

    rep.set_request_id(req_id);
    rep.set_accepted(ok);
    rep.set_previous_state(prev);
    rep.set_state(CurrentStateSummaryLocked());
    rep.set_health(ToDomainProtoHealth(CurrentHealthLocked()));
    rep.set_action_summary(is_abort ? "abort" : "safe_standby");
    if (!ok) {
      rep.set_error_code("SAFETY_PREEMPT_FAILED");
      rep.set_message(hw_err);
      return MakeRpcError(500, "SAFETY_PREEMPT_FAILED", hw_err, "Safety Preempt Failed", req_id);
    }
    rep.set_message(reason);
    return muon::backbone::ControlStatus::Ok();
  }

  muon::backbone::ControlStatus HandleLeaseActionLocked(const Json& p,
                                              const std::string& req_id,
                                              muon::v1::CommandResponse& rep,
                                              const muon::backbone::ControlContext* rctx = nullptr) {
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
                         muon::backbone::IsAuthorizedLocalBreakGlassPeer(*rctx, &bg_deny);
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
          is_bg ? ("break_glass:" + muon::backbone::ResolvePeerUsername(rctx->peer_uid))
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
    rep.set_health(ToDomainProtoHealth(CurrentHealthLocked()));
    const bool include_tok = res.ok && action != "status" && action != "get" && action != "release";
    rep.set_action_summary(LeaseSnapshotToJson(res.snapshot, include_tok).dump());
    rep.set_error_code(res.error_code);
    rep.set_message(res.message);
    if (!res.ok) {
      const int code = res.locked_by_other ? 423 : 400;
      return MakeRpcError(code, res.error_code, res.message, "Control Lease Error", req_id);
    }
    PublishCurrentStateLocked();
    return muon::backbone::ControlStatus::Ok();
  }

  muon::backbone::ControlStatus HandleBypassActionLocked(const Json& p,
                                               const std::string& req_id,
                                               const std::string& issued_by,
                                               muon::v1::CommandResponse& rep,
                                               const std::string& lease_tok = {},
                                               const muon::backbone::ControlContext* rctx = nullptr) {
    muon::backbone::ControlStatus auth_err = muon::backbone::ControlStatus::Ok();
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
      pose_->RefreshBypassState(bypass_.IsActive());
    }
    PublishCurrentStateLocked();
    rep.set_request_id(req_id);
    rep.set_accepted(true);
    rep.set_previous_state(CurrentStateSummaryLocked());
    rep.set_state(CurrentStateSummaryLocked());
    rep.set_health(ToDomainProtoHealth(CurrentHealthLocked()));
    rep.set_action_summary(BypassSnapshotToJson(bypass_.GetSnapshot()).dump());
    rep.set_message("maintenance_bypass updated");
    return muon::backbone::ControlStatus::Ok();
  }

  muon::backbone::ControlStatus HandleCommandRequest(const muon::backbone::ControlContext& rctx,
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
    if (cmd == "get_custom_telemetry") {
      rep.set_request_id(req_id);
      rep.set_accepted(true);
      rep.set_previous_state(CurrentStateSummaryLocked());
      rep.set_state(CurrentStateSummaryLocked());
      rep.set_health(ToDomainProtoHealth(CurrentHealthLocked()));
      rep.set_action_summary("get_custom_telemetry");
      const std::string ct = backend_ ? backend_->ReadCustomTelemetryJson() : std::string{};
      rep.set_result_json(ct.empty() ? "{}" : ct);
      return muon::backbone::ControlStatus::Ok();
    }

    // Check if `cmd` matches a backend-advertised custom action (DescribeCapabilities().custom_actions)
    // so read-only custom queries (`mutating == false`) execute without a mutating lease and
    // JSON Schema parameter validation runs before backend dispatch.
    std::optional<muon::v1::DomainCustomActionSpec> matched_custom;
    if (backend_) {
      muon::v1::DomainBackendCapabilities bcaps;
      backend_->DescribeCapabilities(bcaps);
      for (const auto& ca : bcaps.custom_actions()) {
        if (ca.name() == cmd) {
          matched_custom = ca;
          break;
        }
      }
    }

    if (matched_custom.has_value()) {
      if (matched_custom->mutating()) {
        muon::backbone::ControlStatus err_st = muon::backbone::ControlStatus::Ok();
        if (!AuthorizeMutationLocked(tok, /*bypass_lease=*/false, req_id, err_st, &rctx)) {
          rep.set_request_id(req_id);
          rep.set_accepted(false);
          rep.set_error_code(err_st.error_code);
          rep.set_message(err_st.detail);
          return err_st;
        }
      }
      const std::string subp_json = subp.dump();
      if (!matched_custom->params_schema_json().empty()) {
        std::vector<muon::component::Diagnostic> diags;
        if (!muon::component::ValidateJsonParams(
                matched_custom->params_schema_json(), subp_json, cmd, diags)) {
          const std::string msg =
              diags.empty() ? ("Invalid parameters for custom action '" + cmd + "'")
                            : diags.front().message;
          return MakeRpcError(400, "INVALID_PARAMETERS", msg, "Invalid Parameters", req_id);
        }
      }
      const std::string prev = CurrentStateSummaryLocked();
      std::string res_json;
      std::string ec;
      std::string em;
      const bool ok = backend_->ExecuteCustomCommand(cmd, subp_json, res_json, ec, em);
      rep.set_request_id(req_id);
      rep.set_accepted(ok);
      rep.set_previous_state(prev);
      rep.set_state(CurrentStateSummaryLocked());
      rep.set_health(ToDomainProtoHealth(CurrentHealthLocked()));
      rep.set_action_summary(cmd);
      rep.set_error_code(ec);
      rep.set_message(em);
      if (!res_json.empty()) {
        rep.set_result_json(res_json);
      }
      if (matched_custom->mutating()) {
        PublishCurrentStateLocked();
      }
      if (!ok) {
        const int st_code = (ec == "READ_ONLY_MODE") ? 409 : 400;
        return MakeRpcError(st_code, ec.empty() ? "CUSTOM_COMMAND_FAILED" : ec, em,
                            ec.empty() ? "CUSTOM_COMMAND_FAILED" : ec, req_id);
      }
      return muon::backbone::ControlStatus::Ok();
    }

    muon::backbone::ControlStatus err_st = muon::backbone::ControlStatus::Ok();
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
    std::string custom_res_json;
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
        std::optional<bool> enable_opt;
        if (subp.contains("enable")) {
          if (!subp["enable"].is_boolean()) {
            return MakeRpcError(400, "INVALID_PARAMETERS", "enable must be boolean",
                                "Invalid Parameters", req_id);
          }
          enable_opt = subp["enable"].get<bool>();
        }
        HvChannelConfigUpdate upd{};
        if (subp.contains("setpoint_v")) {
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
        ok = hv_->SetChannel(subp["channel_id"].get<std::string>(), enable_opt, upd, ec, em);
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
        ok = vib_->AckShock(subp.value("reason", std::string{"ack_shock"}), ec, em);
      } else if (pose_ && cmd == "tare") {
        ok = pose_->ConfigureTare(bypass_.IsActive(), false, std::nullopt, std::nullopt,
                                  std::nullopt, ec, em);
      } else if (backend_ &&
                 backend_->ExecuteCustomCommand(cmd, subp.dump(), custom_res_json, ec, em)) {
        ok = true;
      } else {
        if (!ec.empty() && ec != "UNSUPPORTED_CUSTOM_COMMAND") {
          return MakeRpcError(ec == "READ_ONLY_MODE" ? 409 : 400, ec, em, ec, req_id);
        }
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
    rep.set_health(ToDomainProtoHealth(CurrentHealthLocked()));
    rep.set_action_summary(cmd);
    rep.set_error_code(ec);
    rep.set_message(em);
    if (!custom_res_json.empty()) {
      rep.set_result_json(custom_res_json);
    }

    if (!ok) {
      const int http_st =
          (ec == "MAINTENANCE_BYPASS_REQUIRED" || ec == "HV_CHANNEL_TRIPPED" ||
           ec == "HV_LOCAL_ENV_INTERLOCKED" || ec == "HV_LOCAL_ENV_HAZARD_ACTIVE" ||
           ec == "HV_EMERGENCY_CUT_LATCHED" || ec == "PROTECTED_RAIL_IMMUTABLE")
              ? 409
              : 400;
      PublishCurrentStateLocked();
      return MakeRpcError(http_st, ec, em, ec, req_id);
    }

    PublishCurrentStateLocked();
    return muon::backbone::ControlStatus::Ok();
  }

  void RegisterHandlers(muon::backbone::ControlServer& ep) {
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
      ep.register_handler<muon::v1::GetStatusRequest, muon::v1::DomainBackendCapabilities>(
          svc, "GetCapabilities",
          [this](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
                 muon::v1::DomainBackendCapabilities& rep) {
            rep = DescribeBackendCapabilities();
            return muon::backbone::ControlStatus::Ok();
          });

      ep.register_handler<muon::v1::CommandRequest, muon::v1::CommandResponse>(
          svc, "CustomCommand",
          [this](const muon::backbone::ControlContext& rctx, const muon::v1::CommandRequest& req,
                 muon::v1::CommandResponse& rep) {
            return HandleCommandRequest(rctx, req, rep);
          });

      if (!gas_) {
        ep.register_handler<muon::v1::CommandRequest, muon::v1::CommandResponse>(
            svc, "Command",
            [this](const muon::backbone::ControlContext& rctx, const muon::v1::CommandRequest& req,
                   muon::v1::CommandResponse& rep) {
              return HandleCommandRequest(rctx, req, rep);
            });
      }

      ep.register_handler<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
          svc, "ManageLease",
          [this](const muon::backbone::ControlContext& rctx, const muon::v1::ManageLeaseRequest& req,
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
                                   muon::backbone::IsAuthorizedLocalBreakGlassPeer(rctx, &bg_deny);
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
                    is_bg ? ("break_glass:" + muon::backbone::ResolvePeerUsername(rctx.peer_uid))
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
            return muon::backbone::ControlStatus::Ok();
          });

      ep.register_handler<muon::v1::SetBypassRequest, muon::v1::SetBypassResponse>(
          svc, "SetBypass",
          [this](const muon::backbone::ControlContext& rctx, const muon::v1::SetBypassRequest& req,
                 muon::v1::SetBypassResponse& rep) {
            std::lock_guard<std::mutex> lk(mu_);
            const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                               : rctx.lease_token;
            muon::backbone::ControlStatus err_st = muon::backbone::ControlStatus::Ok();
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
            return muon::backbone::ControlStatus::Ok();
          });

      ep.register_handler<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
          svc, "SafetyCommand",
          [this](const muon::backbone::ControlContext& rctx, const muon::v1::SafetyCommandRequest& req,
                 muon::v1::CommandResponse& rep) {
            std::lock_guard<std::mutex> lk(mu_);
            return ExecuteSafetyVerbLocked(req.verb(), rctx.request_id, req.reason(), rep);
          });

      if (lv_) {
        ep.register_handler<muon::v1::GetStatusRequest, muon::v1::LvStatus>(
            svc, "GetStatus",
            [this](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
                   muon::v1::LvStatus& rep) {
              std::lock_guard<std::mutex> lk(mu_);
              rep = BuildLvStatusLocked();
              return muon::backbone::ControlStatus::Ok();
            });
        ep.register_handler<muon::v1::LvSetRailRequest, muon::v1::CommandResponse>(
            svc, "SetRail",
            [this](const muon::backbone::ControlContext& rctx, const muon::v1::LvSetRailRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::backbone::ControlStatus err_st = muon::backbone::ControlStatus::Ok();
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
              rep.set_health(ToDomainProtoHealth(lv_->health()));
              rep.set_action_summary(req.rail_id());
              rep.set_error_code(ec);
              rep.set_message(em);
              PublishCurrentStateLocked();
              if (!ok) {
                return MakeRpcError(ec == "PROTECTED_RAIL_IMMUTABLE" ? 409 : 400, ec, em, ec,
                                    req_id);
              }
              return muon::backbone::ControlStatus::Ok();
            });
        ep.register_handler<muon::v1::LvAllOffRequest, muon::v1::CommandResponse>(
            svc, "AllOff",
            [this](const muon::backbone::ControlContext& rctx, const muon::v1::LvAllOffRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::backbone::ControlStatus err_st = muon::backbone::ControlStatus::Ok();
              if (!AuthorizeMutationLocked(tok, false, req_id, err_st, &rctx)) {
                return err_st;
              }
              const std::string prev = lv_->state_summary();
              std::string ec, em;
              const bool ok = lv_->AllOff(req.reason(), ec, em);
              rep.set_request_id(req_id);
              rep.set_accepted(ok);
              rep.set_previous_state(prev);
              rep.set_state(lv_->state_summary());
              rep.set_health(ToDomainProtoHealth(lv_->health()));
              rep.set_action_summary("all_off");
              rep.set_error_code(ec);
              rep.set_message(ok ? req.reason() : em);
              PublishCurrentStateLocked();
              if (!ok) {
                return MakeRpcError(400, ec, em, ec, req_id);
              }
              return muon::backbone::ControlStatus::Ok();
            });
      } else if (hv_) {
        ep.register_handler<muon::v1::GetStatusRequest, muon::v1::HvStatus>(
            svc, "GetStatus",
            [this](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
                   muon::v1::HvStatus& rep) {
              std::lock_guard<std::mutex> lk(mu_);
              rep = BuildHvStatusLocked();
              return muon::backbone::ControlStatus::Ok();
            });
        ep.register_handler<muon::v1::HvSetChannelRequest, muon::v1::CommandResponse>(
            svc, "SetChannel",
            [this](const muon::backbone::ControlContext& rctx, const muon::v1::HvSetChannelRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::backbone::ControlStatus err_st = muon::backbone::ControlStatus::Ok();
              if (!AuthorizeMutationLocked(tok, false, req_id, err_st, &rctx)) {
                return err_st;
              }
              std::optional<bool> enable_opt;
              if (req.has_enable()) {
                enable_opt = req.enable();
              }
              HvChannelConfigUpdate upd{};
              if (req.has_setpoint_v()) {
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
              const bool ok = hv_->SetChannel(req.channel_id(), enable_opt, upd, ec, em);
              rep.set_request_id(req_id);
              rep.set_accepted(ok);
              rep.set_previous_state(prev);
              rep.set_state(hv_->state_summary());
              rep.set_health(ToDomainProtoHealth(hv_->health()));
              rep.set_action_summary(req.channel_id());
              rep.set_error_code(ec);
              rep.set_message(em);
              PublishCurrentStateLocked();
              if (!ok) {
                const int st_code =
                    (ec == "HV_CHANNEL_TRIPPED" || ec == "HV_LOCAL_ENV_INTERLOCKED" ||
                     ec == "HV_EMERGENCY_CUT_LATCHED")
                        ? 409
                        : 400;
                return MakeRpcError(st_code, ec, em, ec, req_id);
              }
              return muon::backbone::ControlStatus::Ok();
            });
        ep.register_handler<muon::v1::HvRampAllOffRequest, muon::v1::CommandResponse>(
            svc, "RampAllOff",
            [this](const muon::backbone::ControlContext& rctx, const muon::v1::HvRampAllOffRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::backbone::ControlStatus err_st = muon::backbone::ControlStatus::Ok();
              if (!AuthorizeMutationLocked(tok, false, req_id, err_st, &rctx)) {
                return err_st;
              }
              const std::string prev = hv_->state_summary();
              std::string ec, em;
              const bool ok = hv_->RampAllOff(req.reason(), ec, em);
              rep.set_request_id(req_id);
              rep.set_accepted(ok);
              rep.set_previous_state(prev);
              rep.set_state(hv_->state_summary());
              rep.set_health(ToDomainProtoHealth(hv_->health()));
              rep.set_action_summary("ramp_all_off");
              rep.set_error_code(ec);
              rep.set_message(ok ? req.reason() : em);
              PublishCurrentStateLocked();
              if (!ok) {
                return MakeRpcError(400, ec, em, ec, req_id);
              }
              return muon::backbone::ControlStatus::Ok();
            });
        ep.register_handler<muon::v1::HvClearTripRequest, muon::v1::CommandResponse>(
            svc, "ClearTrip",
            [this](const muon::backbone::ControlContext& rctx, const muon::v1::HvClearTripRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::backbone::ControlStatus err_st = muon::backbone::ControlStatus::Ok();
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
              rep.set_health(ToDomainProtoHealth(hv_->health()));
              rep.set_action_summary("clear_trip:" + ch);
              rep.set_error_code(ec);
              rep.set_message(em);
              PublishCurrentStateLocked();
              if (!ok) {
                const int st_code =
                    (ec == "HV_LOCAL_ENV_HAZARD_ACTIVE" || ec == "HV_LOCAL_ENV_INTERLOCKED") ? 409
                                                                                             : 400;
                return MakeRpcError(st_code, ec, em, ec, req_id);
              }
              return muon::backbone::ControlStatus::Ok();
            });
      } else if (gas_) {
        ep.register_handler<muon::v1::GetStatusRequest, muon::v1::GasStatus>(
            svc, "GetStatus",
            [this](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
                   muon::v1::GasStatus& rep) {
              std::lock_guard<std::mutex> lk(mu_);
              rep = BuildGasStatusLocked();
              return muon::backbone::ControlStatus::Ok();
            });
        auto handle_gas_cmd = [this](const muon::backbone::ControlContext& rctx,
                                     const muon::v1::GasCommandRequest& req,
                                     muon::v1::CommandResponse& rep) {
          const std::string req_id = rctx.request_id;
          const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                             : rctx.lease_token;
          std::lock_guard<std::mutex> lk(mu_);
          muon::backbone::ControlStatus err_st = muon::backbone::ControlStatus::Ok();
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
            ok = gas_->SetMode(mstr, on_m, off_m, ec, em);
          }
          if (ok && req.has_flow_set_sccm()) {
            ok = gas_->SetFlow(req.flow_set_sccm(), ec, em);
          }
          rep.set_request_id(req_id);
          rep.set_accepted(ok);
          rep.set_previous_state(prev);
          rep.set_state(gas_->state_summary());
          rep.set_health(ToDomainProtoHealth(gas_->health()));
          rep.set_action_summary(gas_->state_summary());
          rep.set_error_code(ec);
          rep.set_message(em);
          PublishCurrentStateLocked();
          if (!ok) {
            return MakeRpcError(400, ec, em, ec, req_id);
          }
          return muon::backbone::ControlStatus::Ok();
        };
        ep.register_handler<muon::v1::GasCommandRequest, muon::v1::CommandResponse>(
            svc, "Command", handle_gas_cmd);
        ep.register_handler<muon::v1::GasCommandRequest, muon::v1::CommandResponse>(
            svc, "SetMode", handle_gas_cmd);
        ep.register_handler<muon::v1::GasCommandRequest, muon::v1::CommandResponse>(
            svc, "ConfigureDuty", handle_gas_cmd);
        ep.register_handler<muon::v1::GasSetFlowRequest, muon::v1::CommandResponse>(
            svc, "SetFlow",
            [this](const muon::backbone::ControlContext& rctx, const muon::v1::GasSetFlowRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::backbone::ControlStatus err_st = muon::backbone::ControlStatus::Ok();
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
              rep.set_health(ToDomainProtoHealth(gas_->health()));
              rep.set_action_summary("set_flow");
              rep.set_error_code(ec);
              rep.set_message(em);
              PublishCurrentStateLocked();
              if (!ok) {
                return MakeRpcError(400, ec, em, ec, req_id);
              }
              return muon::backbone::ControlStatus::Ok();
            });
        ep.register_handler<muon::v1::GasStopFlowRequest, muon::v1::CommandResponse>(
            svc, "StopFlow",
            [this](const muon::backbone::ControlContext& rctx, const muon::v1::GasStopFlowRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::backbone::ControlStatus err_st = muon::backbone::ControlStatus::Ok();
              if (!AuthorizeMutationLocked(tok, false, req_id, err_st, &rctx)) {
                return err_st;
              }
              const std::string prev = gas_->state_summary();
              std::string ec, em;
              const bool ok = gas_->StopFlow(req.reason(), ec, em);
              rep.set_request_id(req_id);
              rep.set_accepted(ok);
              rep.set_previous_state(prev);
              rep.set_state(gas_->state_summary());
              rep.set_health(ToDomainProtoHealth(gas_->health()));
              rep.set_action_summary("stop_flow");
              rep.set_error_code(ec);
              rep.set_message(ok ? req.reason() : em);
              PublishCurrentStateLocked();
              if (!ok) {
                return MakeRpcError(400, ec, em, ec, req_id);
              }
              return muon::backbone::ControlStatus::Ok();
            });
      } else if (env_) {
        ep.register_handler<muon::v1::GetStatusRequest, muon::v1::EnvStatus>(
            svc, "GetStatus",
            [this](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
                   muon::v1::EnvStatus& rep) {
              std::lock_guard<std::mutex> lk(mu_);
              rep = BuildEnvStatusLocked();
              return muon::backbone::ControlStatus::Ok();
            });
      } else if (vib_) {
        ep.register_handler<muon::v1::GetStatusRequest, muon::v1::VibrationStatus>(
            svc, "GetStatus",
            [this](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
                   muon::v1::VibrationStatus& rep) {
              std::lock_guard<std::mutex> lk(mu_);
              rep = BuildVibStatusLocked();
              return muon::backbone::ControlStatus::Ok();
            });
        ep.register_handler<muon::v1::VibrationAckShockRequest, muon::v1::CommandResponse>(
            svc, "AckShock",
            [this](const muon::backbone::ControlContext& rctx, const muon::v1::VibrationAckShockRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::backbone::ControlStatus err_st = muon::backbone::ControlStatus::Ok();
              if (!AuthorizeMutationLocked(tok, false, req_id, err_st, &rctx)) {
                return err_st;
              }
              const std::string prev = vib_->state_summary();
              std::string ec, em;
              const bool ok = vib_->AckShock(req.reason(), ec, em);
              rep.set_request_id(req_id);
              rep.set_accepted(ok);
              rep.set_previous_state(prev);
              rep.set_state(vib_->state_summary());
              rep.set_health(ToDomainProtoHealth(vib_->health()));
              rep.set_action_summary("ack_shock");
              rep.set_error_code(ec);
              rep.set_message(ok ? req.reason() : em);
              PublishCurrentStateLocked();
              if (!ok) {
                return MakeRpcError(400, ec, em, ec, req_id);
              }
              return muon::backbone::ControlStatus::Ok();
            });
      } else if (pose_) {
        ep.register_handler<muon::v1::GetStatusRequest, muon::v1::PoseStatus>(
            svc, "GetStatus",
            [this](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
                   muon::v1::PoseStatus& rep) {
              std::lock_guard<std::mutex> lk(mu_);
              rep = BuildPoseStatusLocked();
              return muon::backbone::ControlStatus::Ok();
            });
        ep.register_handler<muon::v1::PoseTareRequest, muon::v1::CommandResponse>(
            svc, "Tare",
            [this](const muon::backbone::ControlContext& rctx, const muon::v1::PoseTareRequest& req,
                   muon::v1::CommandResponse& rep) {
              const std::string req_id = rctx.request_id;
              const std::string tok = !req.lease_token().empty() ? req.lease_token()
                                                                 : rctx.lease_token;
              std::lock_guard<std::mutex> lk(mu_);
              muon::backbone::ControlStatus err_st = muon::backbone::ControlStatus::Ok();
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
              rep.set_health(ToDomainProtoHealth(pose_->health()));
              rep.set_action_summary(clear_tare ? "clear_tare" : "tare");
              rep.set_error_code(ec);
              rep.set_message(em);
              PublishCurrentStateLocked();
              if (!ok) {
                const int http_st = (ec == "MAINTENANCE_BYPASS_REQUIRED") ? 409 : 400;
                return MakeRpcError(http_st, ec, em, ec, req_id);
              }
              return muon::backbone::ControlStatus::Ok();
            });
      }
    }
  }

  DomainServerConfig cfg_;
  DomainAdaptersBinding adapters_;

  mutable std::mutex lifecycle_mu_;
  std::atomic<bool> running_{false};
  std::atomic<bool> stop_bg_{false};
  std::thread bg_thread_;

  std::unique_ptr<muon::backbone::BackboneContext> owned_ctx_;
  std::unique_ptr<muon::backbone::ControlNodeHost> owned_host_;
  std::unique_ptr<muon::backbone::StatePublisher> owned_state_pub_;
  muon::backbone::BackboneContext* ctx_{nullptr};
  muon::backbone::StatePublisher* state_pub_{nullptr};
  std::string state_topic_;

  std::unique_ptr<muon::backbone::ControlClient> local_env_rpc_client_;

  mutable std::mutex mu_;
  std::unique_ptr<IDomainBackend> backend_;
  ILvBackend* lv_{nullptr};
  IHvBackend* hv_{nullptr};
  IGasBackend* gas_{nullptr};
  IEnvBackend* env_{nullptr};
  IVibrationBackend* vib_{nullptr};
  IPoseBackend* pose_{nullptr};
  LeaseManager lease_;
  MaintenanceBypassState bypass_;
};

std::unique_ptr<IDomainServer> MakeBackboneDomainServer(
    DomainServerConfig config,
    DomainAdaptersBinding adapters,
    std::unique_ptr<IDomainBackend> explicit_backend) {
  return std::make_unique<BackboneDomainServer>(std::move(config), std::move(adapters),
                                                std::move(explicit_backend));
}

StationDomainBundle::StationDomainBundle(muon::backbone::BackboneContext* external_ctx)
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
                                   bool advance_cursor_on_tick_all,
                                   const std::vector<std::string>* enabled_domains,
                                   const std::vector<std::string>* plugin_paths) {
  StopAll();
  rpc_endpoint_ = rpc_endpoint;
  state_endpoint_ = state_endpoint;
  trace_cursor_ = trace_cursor;
  advance_cursor_on_tick_all_ = advance_cursor_on_tick_all;

  muon::backbone::BackboneContext* ctx = external_ctx_;
  if (ctx == nullptr) {
    const bool inproc = IsInprocEndpoint(rpc_endpoint_) &&
                        (state_endpoint_.empty() || IsInprocEndpoint(state_endpoint_));
    owned_ctx_ = std::make_unique<muon::backbone::BackboneContext>(inproc ? 0 : 1);
    ctx = owned_ctx_.get();
  }

  try {
    node_host_ = std::make_unique<muon::backbone::ControlNodeHost>(*ctx);
    endpoint_ = &node_host_->add_endpoint("station_domains", rpc_endpoint_);
    if (!state_endpoint_.empty() && state_endpoint_ != "none") {
      state_pub_ = std::make_unique<muon::backbone::StatePublisher>(*ctx, state_endpoint_);
    }

    if (device_map != nullptr && !sim_only) {
      board_sessions_ = std::make_shared<BoardSessionRegistry>(device_map, sim_bus);
    }

    std::vector<std::string> domains;
    if (enabled_domains != nullptr) {
      domains = *enabled_domains;
    } else {
      domains = {
          "lv",           "hv",           "gas",          "env/internal",
          "env/external", "vibration/internal", "vibration/external", "pose",
      };
      if (device_map != nullptr) {
        std::set<std::string> existing(domains.begin(), domains.end());
        for (const auto& bnd : device_map->bindings) {
          if (ClassifyDomainKind(bnd.domain_instance) != DomainKind::kUnknown &&
              existing.insert(bnd.domain_instance).second) {
            domains.push_back(bnd.domain_instance);
          }
        }
      }
    }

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
      cfg.advance_trace_cursor_on_tick = false;
      cfg.device_map = sim_only ? nullptr : device_map;
      cfg.board_sessions = board_sessions_;
      cfg.sim_bus = sim_bus;
      cfg.require_hardware = (device_map != nullptr && !sim_only && trace_cursor == nullptr);
      if (sim_only && trace_cursor == nullptr) {
        cfg.backend_id = "sim";
      }
      if (plugin_paths != nullptr) {
        cfg.plugin_paths = *plugin_paths;
      }

      DomainAdaptersBinding bind{};
      if (device_map != nullptr && ClassifyDomainKind(dom) == DomainKind::kPose) {
        const auto devs = device_map->DevicesForDomain(dom);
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
  if (node_host_) {
    node_host_->stop_all();
    node_host_.reset();
  }
  endpoint_ = nullptr;
  for (auto& kv : servers_) {
    if (kv.second) kv.second->Stop();
  }
  servers_.clear();
  board_sessions_.reset();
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

std::map<std::string, muon::v1::DomainBackendCapabilities>
StationDomainBundle::CollectBackendCapabilities() const {
  std::map<std::string, muon::v1::DomainBackendCapabilities> out;
  for (const auto& kv : servers_) {
    if (kv.second) {
      out.emplace(kv.first, kv.second->DescribeBackendCapabilities());
    }
  }
  return out;
}

}  // namespace muon::domains
