#pragma once

#include "muon/component/component_registry.hh"
#include "muon/component/types.hh"
#include "muon/domains/board_session_registry.hh"
#include "muon/domains/controllers.hh"
#include "muon/domains/domain_common.hh"
#include "muon/domains/gen1_modbus_adapters.hh"
#include "muon/hal/device_map.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/hal/trace_replay.hh"

#include "muon/v1/common.pb.h"
#include "muon/v1/env.pb.h"
#include "muon/v1/gas.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/lv.pb.h"
#include "muon/v1/pose.pb.h"
#include "muon/v1/vibration.pb.h"

#include <atomic>
#include <cstdint>
#include <cstring>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace muon::domains {

enum class DomainKind : std::uint8_t {
  kUnknown = 0,
  kLv = 1,
  kHv = 2,
  kGas = 3,
  kEnv = 4,
  kVibration = 5,
  kPose = 6,
};

// Classifies canonical and N-instance domain identifiers ("hv", "hv/dut", "env/internal",
// "vibration/external", "gas/aux", "lv/rack2", "pose/mast").
[[nodiscard]] DomainKind ClassifyDomainKind(std::string_view domain_instance) noexcept;
[[nodiscard]] std::string DomainKindName(DomainKind kind);
[[nodiscard]] std::string ExtractDomainZoneOrInstance(std::string_view domain_instance,
                                                      std::string_view default_zone = "internal");

struct DomainAdaptersBinding {
  std::shared_ptr<Gen1LvModbusAdapter> lv_modbus;
  std::shared_ptr<Gen1HvModbusAdapter> hv_modbus;
  std::shared_ptr<Gen1EnvModbusAdapter> hv_local_env_modbus;
  std::shared_ptr<Gen1GasModbusAdapter> gas_modbus;
  std::shared_ptr<Gen1EnvModbusAdapter> env_modbus;
  std::shared_ptr<Gen1VibrationModbusAdapter> vib_modbus;
  std::shared_ptr<Gen1PoseModbusAdapter> pose_modbus;
  std::shared_ptr<hal::TraceReplayCursor> trace_cursor;

  [[nodiscard]] bool HasAnyHardwareAdapter() const noexcept {
    return lv_modbus != nullptr || hv_modbus != nullptr || gas_modbus != nullptr ||
           env_modbus != nullptr || vib_modbus != nullptr || pose_modbus != nullptr;
  }
};

struct LocalEnvFeed {
  bool valid{false};
  double temperature_c{25.0};
  double humidity_rh{45.0};
  std::uint64_t observed_utc_ns{0};
  std::uint64_t observed_mono_ns{0};
};

// Lock-free atomic LVC cache for feeding local cabinet temperature/RH into HvController
// without blocking RPCs or cross-bus Modbus reads inside HvDomainServer::TickOnce (TD-QUAL-28).
class AtomicLocalEnvCache {
 public:
  void Store(double temperature_c,
             double humidity_rh,
             std::uint64_t observed_utc_ns,
             std::uint64_t observed_mono_ns) noexcept {
    std::uint64_t t_bits = 0ULL;
    std::uint64_t h_bits = 0ULL;
    std::memcpy(&t_bits, &temperature_c, sizeof(t_bits));
    std::memcpy(&h_bits, &humidity_rh, sizeof(h_bits));
    const std::uint64_t s = seq_.load(std::memory_order_relaxed);
    seq_.store(s + 1ULL, std::memory_order_release);
    temp_bits_.store(t_bits, std::memory_order_relaxed);
    rh_bits_.store(h_bits, std::memory_order_relaxed);
    utc_ns_.store(observed_utc_ns, std::memory_order_relaxed);
    mono_ns_.store(observed_mono_ns, std::memory_order_relaxed);
    valid_.store(true, std::memory_order_relaxed);
    seq_.store(s + 2ULL, std::memory_order_release);
  }

  void Invalidate() noexcept {
    const std::uint64_t s = seq_.load(std::memory_order_relaxed);
    seq_.store(s + 1ULL, std::memory_order_release);
    valid_.store(false, std::memory_order_relaxed);
    seq_.store(s + 2ULL, std::memory_order_release);
  }

  [[nodiscard]] LocalEnvFeed Load() const noexcept {
    for (int attempt = 0; attempt < 16; ++attempt) {
      const std::uint64_t s1 = seq_.load(std::memory_order_acquire);
      if ((s1 & 1ULL) != 0ULL) {
        continue;
      }
      LocalEnvFeed out{};
      out.valid = valid_.load(std::memory_order_relaxed);
      const std::uint64_t t_bits = temp_bits_.load(std::memory_order_relaxed);
      const std::uint64_t h_bits = rh_bits_.load(std::memory_order_relaxed);
      out.observed_utc_ns = utc_ns_.load(std::memory_order_relaxed);
      out.observed_mono_ns = mono_ns_.load(std::memory_order_relaxed);
      std::atomic_thread_fence(std::memory_order_acquire);
      const std::uint64_t s2 = seq_.load(std::memory_order_relaxed);
      if (s1 == s2) {
        if (out.valid) {
          std::memcpy(&out.temperature_c, &t_bits, sizeof(out.temperature_c));
          std::memcpy(&out.humidity_rh, &h_bits, sizeof(out.humidity_rh));
        }
        return out;
      }
    }
    return LocalEnvFeed{};
  }

 private:
  std::atomic<std::uint64_t> seq_{0ULL};
  std::atomic<bool> valid_{false};
  std::atomic<std::uint64_t> temp_bits_{0ULL};
  std::atomic<std::uint64_t> rh_bits_{0ULL};
  std::atomic<std::uint64_t> utc_ns_{0ULL};
  std::atomic<std::uint64_t> mono_ns_{0ULL};
};

// Async notification sink allowing event-driven backends (e.g. SocketCAN fault frames) to wake
// DomainServiceHost for immediate StateBus publication without waiting for the poll timer.
class IBackendEventSink {
 public:
  virtual ~IBackendEventSink() = default;
  virtual void OnBackendStateChanged() = 0;
};

struct BackendBuildContext {
  std::string domain_instance;
  std::string target_id{"shentie-device-3"};
  std::string params_json{"{}"};
  bool read_only{false};
  bool require_hardware{false};
  bool suppress_cross_bus_local_env_modbus{false};
  const hal::DeviceMap* device_map{nullptr};
  std::shared_ptr<BoardSessionRegistry> board_sessions;
  std::shared_ptr<hal::SimModbusBus> sim_bus;
  const std::map<std::string, std::shared_ptr<hal::SimModbusBus>>* sim_buses_by_id{nullptr};
  std::shared_ptr<hal::TraceReplayCursor> trace_cursor;
  std::optional<double> pose_ref_roll_deg;
  std::optional<double> pose_ref_pitch_deg;
  double pose_tilt_warn_deg{0.5};
  DomainAdaptersBinding legacy_adapters{};
};

// Base backend interface registered in Muon::Component (ComponentKind::kDomainBackend, ADR-030 §2).
// Exposes a uniform lifecycle, capability-discovery, observation, and vendor-extension contract so
// clients (StationHost, EdgeGateway, muonctl, Web/Desktop UI, OEM apps) adapt dynamically to
// Gen-1 Modbus, PSB v4, CAN-FD custom boards, and COTS .so plugins without losing board-specific
// customization.
class IDomainBackend {
 public:
  virtual ~IDomainBackend() = default;

  // --- 1. Common Identity & Lifecycle Interface ---
  [[nodiscard]] virtual DomainKind kind() const noexcept = 0;
  [[nodiscard]] virtual std::string backend_id() const = 0;
  [[nodiscard]] virtual std::string backend_version() const { return {}; }
  [[nodiscard]] virtual std::string hardware_model() const { return {}; }
  [[nodiscard]] virtual bool is_simulated() const noexcept { return false; }
  [[nodiscard]] virtual bool is_read_only() const noexcept { return false; }

  // Optional deterministic open/close hooks for hardware sessions, sockets, or CAN-FD descriptors.
  virtual bool Initialize(std::string& /*error_out*/) { return true; }
  virtual void Shutdown() noexcept {}
  virtual void SetEventSink(IBackendEventSink* /*sink*/) noexcept {}

  // --- 2. Common Capability-Discovery Interface ---
  // Populates structured capability metadata: channel/rail topology, feature tokens, supported
  // operating modes, measured/writable fields, numeric envelopes, and custom action / telemetry
  // JSON Schemas. Base implementation fills identity fields (`domain_kind`, `backend_id`,
  // `backend_version`, `hardware_model`, `is_simulated`, `read_only`).
  virtual void DescribeCapabilities(muon::v1::DomainBackendCapabilities& out) const;

  // --- 3. Common Cyclic Execution & Safety Interface ---
  // Polls / advances the backend by dt_s. Returns false if hardware I/O failed; implementations
  // MUST fail closed (HEALTH_FAULT, frozen observed_at) rather than simulating nominal telemetry.
  virtual bool Step(double dt_s,
                    bool maintenance_bypass_active,
                    const LocalEnvFeed* local_env,
                    std::string& error_out) = 0;

  virtual bool SafetyPreempt(muon::v1::SafetyPreemptionVerb verb,
                             std::string_view reason,
                             std::string& error_out) = 0;

  // --- 4. Common Observation & Polymorphic Serialization Interface ---
  [[nodiscard]] virtual std::string state_summary() const = 0;
  [[nodiscard]] virtual DomainHealth health() const noexcept = 0;
  virtual bool SerializeStatusProto(std::string& proto_bytes_out,
                                    std::string& proto_type_name_out) const = 0;

  // --- 5. Customization & Vendor Extension Escape Hatch ---
  // Optional vendor/board-specific telemetry JSON object matching
  // DomainBackendCapabilities.custom_telemetry_schema_json.
  [[nodiscard]] virtual std::string ReadCustomTelemetryJson() const { return {}; }

  // Executes a backend-declared custom action (advertised in DescribeCapabilities().custom_actions).
  // BackboneDomainServer validates json_params against the action's params_schema_json and
  // enforces mutating vs read-only lease/authority governance automatically before calling this.
  virtual bool ExecuteCustomCommand(std::string_view command,
                                    std::string_view json_params,
                                    std::string& result_json_out,
                                    std::string& error_code,
                                    std::string& error_msg);
};

class ILvBackend : public IDomainBackend {
 public:
  [[nodiscard]] DomainKind kind() const noexcept final { return DomainKind::kLv; }
  virtual void FillStatus(muon::v1::LvStatus& out) const = 0;
  bool SerializeStatusProto(std::string& proto_bytes_out,
                            std::string& proto_type_name_out) const override {
    muon::v1::LvStatus st;
    FillStatus(st);
    proto_type_name_out = "muon.v1.LvStatus";
    return st.SerializeToString(&proto_bytes_out);
  }
  virtual bool SetRail(std::string_view rail_id,
                       bool enable,
                       std::string& error_code,
                       std::string& error_msg) = 0;
  virtual bool AllOff(std::string_view reason,
                      std::string& error_code,
                      std::string& error_msg) = 0;
};

class IHvBackend : public IDomainBackend {
 public:
  [[nodiscard]] DomainKind kind() const noexcept final { return DomainKind::kHv; }
  [[nodiscard]] virtual bool NeedsRemoteLocalEnv() const noexcept { return false; }
  virtual void FillStatus(muon::v1::HvStatus& out) const = 0;
  bool SerializeStatusProto(std::string& proto_bytes_out,
                            std::string& proto_type_name_out) const override {
    muon::v1::HvStatus st;
    FillStatus(st);
    proto_type_name_out = "muon.v1.HvStatus";
    return st.SerializeToString(&proto_bytes_out);
  }
  virtual bool SetChannel(std::string_view channel_id,
                          std::optional<bool> enable,
                          const HvChannelConfigUpdate& update,
                          std::string& error_code,
                          std::string& error_msg) = 0;
  virtual bool RampAllOff(std::string_view reason,
                          std::string& error_code,
                          std::string& error_msg) = 0;
  virtual bool ClearTrip(std::string_view channel_id_or_all,
                         std::string& error_code,
                         std::string& error_msg) = 0;
};

class IGasBackend : public IDomainBackend {
 public:
  [[nodiscard]] DomainKind kind() const noexcept final { return DomainKind::kGas; }
  virtual void FillStatus(muon::v1::GasStatus& out) const = 0;
  bool SerializeStatusProto(std::string& proto_bytes_out,
                            std::string& proto_type_name_out) const override {
    muon::v1::GasStatus st;
    FillStatus(st);
    proto_type_name_out = "muon.v1.GasStatus";
    return st.SerializeToString(&proto_bytes_out);
  }
  virtual bool SetMode(std::string_view mode,
                       std::optional<double> cycle_on_minutes,
                       std::optional<double> cycle_off_minutes,
                       std::string& error_code,
                       std::string& error_msg) = 0;
  virtual bool SetFlow(double flow_set_sccm,
                       std::string& error_code,
                       std::string& error_msg) = 0;
  virtual bool StopFlow(std::string_view reason,
                        std::string& error_code,
                        std::string& error_msg) = 0;
};

class IEnvBackend : public IDomainBackend {
 public:
  [[nodiscard]] DomainKind kind() const noexcept final { return DomainKind::kEnv; }
  virtual void FillStatus(muon::v1::EnvStatus& out) const = 0;
  bool SerializeStatusProto(std::string& proto_bytes_out,
                            std::string& proto_type_name_out) const override {
    muon::v1::EnvStatus st;
    FillStatus(st);
    proto_type_name_out = "muon.v1.EnvStatus";
    return st.SerializeToString(&proto_bytes_out);
  }
};

class IVibrationBackend : public IDomainBackend {
 public:
  [[nodiscard]] DomainKind kind() const noexcept final { return DomainKind::kVibration; }
  virtual void FillStatus(muon::v1::VibrationStatus& out) const = 0;
  bool SerializeStatusProto(std::string& proto_bytes_out,
                            std::string& proto_type_name_out) const override {
    muon::v1::VibrationStatus st;
    FillStatus(st);
    proto_type_name_out = "muon.v1.VibrationStatus";
    return st.SerializeToString(&proto_bytes_out);
  }
  virtual bool AckShock(std::string_view reason,
                        std::string& error_code,
                        std::string& error_msg) = 0;
};

class IPoseBackend : public IDomainBackend {
 public:
  [[nodiscard]] DomainKind kind() const noexcept final { return DomainKind::kPose; }
  virtual void FillStatus(muon::v1::PoseStatus& out) const = 0;
  bool SerializeStatusProto(std::string& proto_bytes_out,
                            std::string& proto_type_name_out) const override {
    muon::v1::PoseStatus st;
    FillStatus(st);
    proto_type_name_out = "muon.v1.PoseStatus";
    return st.SerializeToString(&proto_bytes_out);
  }
  virtual void RefreshBypassState(bool maintenance_bypass_active) noexcept = 0;
  virtual bool ConfigureTare(bool maintenance_bypass_active,
                             bool clear_tare,
                             std::optional<double> ref_roll_deg,
                             std::optional<double> ref_pitch_deg,
                             std::optional<double> ref_yaw_deg,
                             std::string& error_code,
                             std::string& error_msg) = 0;
};

// Domain backend component registry backed by Muon::Component (ABI-checked .so plugin loading).
class DomainBackendRegistry {
 public:
  using UnderlyingRegistry =
      muon::component::ComponentRegistry<IDomainBackend,
                                         const BackendBuildContext&,
                                         std::string&>;
  using FactoryFn = UnderlyingRegistry::FactoryFn;

  DomainBackendRegistry();

  static DomainBackendRegistry& Global();

  bool Register(muon::component::ComponentMeta meta, FactoryFn factory);
  [[nodiscard]] bool Has(std::string_view backend_type_id) const;
  [[nodiscard]] std::optional<muon::component::ComponentMeta> FindMeta(
      std::string_view backend_type_id) const;
  [[nodiscard]] std::vector<muon::component::ComponentMeta> ListMetadata() const;

  [[nodiscard]] std::unique_ptr<IDomainBackend> Create(std::string_view backend_type_id,
                                                       const BackendBuildContext& ctx,
                                                       std::string& error_out) const;

  // Loads a dynamic .so domain backend plugin exporting MuonGetPluginInfo()
  // (ComponentKind::kDomainBackend) and MuonRegisterDomainBackends(DomainBackendRegistry&).
  [[nodiscard]] bool LoadPlugin(const std::string& so_path, std::string& error_out);

 private:
  UnderlyingRegistry registry_{muon::component::ComponentKind::kDomainBackend};
};

using MuonRegisterDomainBackendsFn = void (*)(DomainBackendRegistry&);

#define MUON_DEFINE_DOMAIN_BACKEND_PLUGIN(PluginIdLiteral) \
  MUON_DEFINE_PLUGIN_INFO(::muon::component::ComponentKind::kDomainBackend, PluginIdLiteral)

// Builtin registration hooks (called automatically by DomainBackendRegistry::DomainBackendRegistry).
void RegisterBuiltinSimAndGen1Backends(DomainBackendRegistry& registry);
void RegisterBuiltinPsbBackends(DomainBackendRegistry& registry);

// Shared proto serialization helpers for IDomainBackend implementations.
void FillDomainProtoTimestamp(const HostTimestamp& src, muon::v1::Timestamp* dst);
void FillDomainProtoIdentity(const ServiceIdentity& src,
                             std::string_view backend_id,
                             std::string_view backend_version,
                             muon::v1::ServiceIdentity* dst);
void FillDomainProtoAlarms(const std::vector<AlarmRecord>& alarms,
                           google::protobuf::RepeatedPtrField<muon::v1::AlarmRecord>* dst);
[[nodiscard]] muon::v1::Health ToDomainProtoHealth(DomainHealth h) noexcept;

}  // namespace muon::domains
