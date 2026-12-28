#include "muon/backbone/backbone.hh"
#include "muon/config_service/station_config_service.hh"
#include "muon/domains/board_session_registry.hh"
#include "muon/domains/domain_backend.hh"
#include "muon/domains/domain_server.hh"
#include "muon/domains/gen1_modbus_adapters.hh"
#include "muon/hal/device_map.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/instrument/station_host.hh"
#include "muon/instrument/station_topology.hh"
#include "muon/instrument_core/instrument_core.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/env.pb.h"
#include "muon/v1/gas.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/lv.pb.h"
#include "muon/v1/pose.pb.h"
#include "muon/v1/vibration.pb.h"

#include <psb/enums.h>
#include <psb/transport/modbus_transport.h>

#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstdlib>

#ifndef MUON_TEST_ASSERT
#define MUON_TEST_ASSERT(cond)                                                  \
  do {                                                                          \
    if (!(cond)) {                                                              \
      std::fprintf(stderr, "ASSERT FAILED [%s:%d]: %s\n", __FILE__, __LINE__,   \
                   #cond);                                                      \
      std::abort();                                                             \
    }                                                                           \
  } while (false)
#endif
#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <nlohmann/json.hpp>

namespace {

namespace fs = std::filesystem;
using Json = nlohmann::json;

muon::backbone::ControlCallOptions RpcOpts() {
  muon::backbone::ControlCallOptions opts;
  opts.timeout = std::chrono::milliseconds(2000);
  return opts;
}

template <typename TReq, typename TRep>
bool CallRpc(muon::backbone::ControlClient& cli,
             const std::string& service,
             const std::string& method,
             const TReq& req,
             TRep& rep_out) {
  auto res = cli.call<TReq, TRep>(service, method, req, RpcOpts());
  if (!res.status.ok) return false;
  rep_out = std::move(res.reply);
  return true;
}

fs::path MakeTempTestDir(const std::string& tag) {
  const auto dir =
      fs::temp_directory_path() /
      ("muon_domain_backends_" + tag + "_" + std::to_string(static_cast<long>(::getpid())));
  std::error_code ec;
  fs::remove_all(dir, ec);
  fs::create_directories(dir, ec);
  return dir;
}

// Protocol v4.0 wire constants matching firmware_include/reg_store/reg_map.h & modbus_view.def.
constexpr std::uint16_t kSysProtocolMajor = 0;
constexpr std::uint16_t kSysProtocolMinor = 1;
constexpr std::uint16_t kSysVariantId = 2;
constexpr std::uint16_t kSysCapFlags = 3;
constexpr std::uint16_t kSysSupportedChannels = 4;
constexpr std::uint16_t kSysActiveChMask = 5;
constexpr std::uint16_t kSysBoardTemp = 6;
constexpr std::uint16_t kSysBoardHum = 7;
constexpr std::uint16_t kSysUptimeHi = 8;
constexpr std::uint16_t kSysFwVersionHi = 10;
constexpr std::uint16_t kSysActiveOpMode = 12;
constexpr std::uint16_t kSysCurrentUnitExp = 15;
constexpr std::uint16_t kSysExtEnvTemp = 17;
constexpr std::uint16_t kSysExtEnvHum = 18;
constexpr std::uint16_t kSysExtEnvPress = 19;
constexpr std::uint16_t kSysExtEnvStatus = 20;
constexpr std::uint16_t kSysVoltageUnitExp = 21;

constexpr std::uint16_t kSysCapAutoMode = 0x0001;
constexpr std::uint16_t kSysCapEnvSensor = 0x0002;
constexpr std::uint16_t kSysCapExtEnvSensor = 0x0008;

constexpr std::uint16_t kExtEnvPresent = 0x0001;
constexpr std::uint16_t kExtEnvValid = 0x0002;

constexpr std::uint16_t kChCapOutputEnable = 0x0001;
constexpr std::uint16_t kChCapRawDrive = 0x0002;
constexpr std::uint16_t kChCapVoltMeas = 0x0004;
constexpr std::uint16_t kChCapCurrMeas = 0x0008;
constexpr std::uint16_t kChCapHwStatus = 0x0010;

constexpr std::uint16_t ChBase(int ch) {
  return static_cast<std::uint16_t>(40 + ch * 64);
}

// Wraps psb::MemoryModbusTransport with realistic Protocol v4.0 command->status transitions.
class VirtualPsbFirmwareTransport final : public psb::IModbusTransport {
 public:
  VirtualPsbFirmwareTransport() = default;

  psb::MemoryModbusTransport& mem() noexcept { return mem_; }
  std::int32_t getHoldingReg32SignedLocked(int slave_id, std::uint16_t addr) const {
    std::lock_guard<std::mutex> lock(mu_);
    return mem_.getHoldingReg32Signed(slave_id, addr);
  }

  void SetSlaveFault(int slave_id, bool faulted) {
    std::lock_guard<std::mutex> lock(mu_);
    faulted_slaves_[slave_id] = faulted;
  }

  void ConfigureHvbSlave(int slave_id, bool with_ext_env, bool negative_ch1) {
    std::lock_guard<std::mutex> lock(mu_);
    mem_.addSlave(slave_id, 1200);
    mem_.setInputReg(slave_id, kSysProtocolMajor, 4);
    mem_.setInputReg(slave_id, kSysProtocolMinor, 0);
    mem_.setInputReg(slave_id, kSysVariantId, 1);  // jw_hvb
    std::uint16_t sys_caps = kSysCapAutoMode | kSysCapEnvSensor;
    if (with_ext_env) {
      sys_caps = static_cast<std::uint16_t>(sys_caps | kSysCapExtEnvSensor);
    }
    mem_.setInputReg(slave_id, kSysCapFlags, sys_caps);
    mem_.setInputReg(slave_id, kSysSupportedChannels, 2);
    mem_.setInputReg(slave_id, kSysActiveChMask, 0x0003);
    mem_.setInputReg(slave_id, kSysBoardTemp, 290);  // 29.0 C
    mem_.setInputReg(slave_id, kSysBoardHum, 380);   // 38.0 %RH
    mem_.setInputReg32(slave_id, kSysUptimeHi, 7200);
    mem_.setInputReg32(slave_id, kSysFwVersionHi, (4U << 16U) | (1U << 8U) | 0U);
    mem_.setInputReg(slave_id, kSysActiveOpMode, 0);
    mem_.setInputReg(slave_id, kSysCurrentUnitExp,
                     static_cast<std::uint16_t>(static_cast<std::int16_t>(-12)));  // 1 pA/LSB
    mem_.setInputReg(slave_id, kSysVoltageUnitExp,
                     static_cast<std::uint16_t>(static_cast<std::int16_t>(-3)));   // 1 mV/LSB

    if (with_ext_env) {
      mem_.setInputReg(slave_id, kSysExtEnvTemp, 246);     // 24.6 C
      mem_.setInputReg(slave_id, kSysExtEnvHum, 485);      // 48.5 %RH
      mem_.setInputReg(slave_id, kSysExtEnvPress, 10132);  // 1013.2 hPa -> 101.32 kPa
      mem_.setInputReg(slave_id, kSysExtEnvStatus, kExtEnvPresent | kExtEnvValid);
      mem_.setHoldingReg(slave_id, 4, 2);
    }

    const std::uint16_t hv_ch_caps =
        kChCapOutputEnable | kChCapRawDrive | kChCapVoltMeas | kChCapCurrMeas | kChCapHwStatus;
    for (int ch = 0; ch < 2; ++ch) {
      const std::uint16_t base = ChBase(ch);
      const bool is_neg = (ch == 1 && negative_ch1);
      const std::int32_t v_mv = is_neg ? -1450000 : (870000 + ch * 10000);
      const std::int32_t i_pa = is_neg ? -18500 : (12400 + ch * 1100);  // 18.5 nA / 12.4 nA
      mem_.setInputReg(slave_id, static_cast<std::uint16_t>(base + 10), hv_ch_caps);
      mem_.setInputReg(
          slave_id, base,
          psb::ChStatus::OUTPUT_DRIVE_NONZERO | psb::ChStatus::OUTPUT_ENABLE_ACTIVE);
      mem_.setInputReg32Signed(slave_id, static_cast<std::uint16_t>(base + 8), v_mv);
      mem_.setInputReg32Signed(slave_id, static_cast<std::uint16_t>(base + 12), v_mv);
      mem_.setInputReg32Signed(slave_id, static_cast<std::uint16_t>(base + 16), i_pa);

      mem_.setHoldingReg(slave_id, static_cast<std::uint16_t>(base + 3), 1);
      mem_.setHoldingReg32Signed(slave_id, static_cast<std::uint16_t>(base + 4), v_mv);
      mem_.setHoldingReg32(slave_id, static_cast<std::uint16_t>(base + 6), 50000);   // 50 V/step
      mem_.setHoldingReg(slave_id, static_cast<std::uint16_t>(base + 8), 1);         // 1 s
      mem_.setHoldingReg(slave_id, static_cast<std::uint16_t>(base + 9), 1);         // 1 s
      mem_.setHoldingReg32(slave_id, static_cast<std::uint16_t>(base + 10), 80000);  // 80 V/step
      mem_.setHoldingReg(slave_id, static_cast<std::uint16_t>(base + 18),
                         static_cast<std::uint16_t>(psb::ProtectionMode::ApplyOutputAction));
      mem_.setHoldingReg(slave_id, static_cast<std::uint16_t>(base + 19),
                         static_cast<std::uint16_t>(psb::OutputAction::DisableImmediate));
      mem_.setHoldingReg32Signed(slave_id, static_cast<std::uint16_t>(base + 20),
                                 500000);  // 500 nA
    }
  }

  void ConfigureLvbSlave(int slave_id) {
    std::lock_guard<std::mutex> lock(mu_);
    mem_.addSlave(slave_id, 1200);
    mem_.setInputReg(slave_id, kSysProtocolMajor, 4);
    mem_.setInputReg(slave_id, kSysProtocolMinor, 0);
    mem_.setInputReg(slave_id, kSysVariantId, 2);  // jw_lvb
    mem_.setInputReg(slave_id, kSysCapFlags, 0);
    mem_.setInputReg(slave_id, kSysSupportedChannels, 4);
    mem_.setInputReg(slave_id, kSysActiveChMask, 0x0007);
    mem_.setInputReg32(slave_id, kSysUptimeHi, 7200);
    mem_.setInputReg32(slave_id, kSysFwVersionHi, (4U << 16U) | 2U);
    mem_.setInputReg(slave_id, kSysCurrentUnitExp,
                     static_cast<std::uint16_t>(static_cast<std::int16_t>(-6)));  // 1 uA/LSB
    mem_.setInputReg(slave_id, kSysVoltageUnitExp,
                     static_cast<std::uint16_t>(static_cast<std::int16_t>(-3)));  // 1 mV/LSB

    for (int ch = 0; ch < 4; ++ch) {
      const std::uint16_t base = ChBase(ch);
      // CH0 = sense-only always-on rail (0x000C: !hasOutputEnable -> auto protected_on).
      // CH1..3 = switchable fixed-voltage rails (0x000D: hasOutputEnable, !hasAdjustableVoltage).
      const std::uint16_t caps = (ch == 0)
                                     ? (kChCapVoltMeas | kChCapCurrMeas)
                                     : (kChCapOutputEnable | kChCapVoltMeas | kChCapCurrMeas);
      mem_.setInputReg(slave_id, static_cast<std::uint16_t>(base + 10), caps);
      const bool on = (ch <= 2);
      const std::int32_t nom_mv = (ch == 3) ? 24000 : 12050;
      mem_.setInputReg(slave_id, base,
                       (ch > 0 && on) ? psb::ChStatus::OUTPUT_ENABLE_ACTIVE : 0);
      mem_.setInputReg32Signed(slave_id, static_cast<std::uint16_t>(base + 12),
                               on ? nom_mv : 0);
      mem_.setInputReg32Signed(slave_id, static_cast<std::uint16_t>(base + 16),
                               on ? (850000 + ch * 100000) : 0);  // 0.85 A .. 1.05 A
      mem_.setHoldingReg(slave_id, static_cast<std::uint16_t>(base + 3), on ? 1 : 0);
      mem_.setHoldingReg(slave_id, static_cast<std::uint16_t>(base + 18),
                         static_cast<std::uint16_t>(psb::ProtectionMode::ApplyOutputAction));
      mem_.setHoldingReg(slave_id, static_cast<std::uint16_t>(base + 19),
                         static_cast<std::uint16_t>(psb::OutputAction::DisableImmediate));
      mem_.setHoldingReg32Signed(slave_id, static_cast<std::uint16_t>(base + 20),
                                 3000000);  // 3.0 A limit
    }
  }

  bool isConnected() const override { return true; }
  std::string lastError() const override {
    std::lock_guard<std::mutex> lock(mu_);
    return last_err_;
  }

  bool readInputRegs(int slaveId,
                     std::uint16_t addr,
                     std::uint16_t count,
                     std::uint16_t* out,
                     int timeoutOverrideMs = -1) override {
    std::lock_guard<std::mutex> lock(mu_);
    if (IsFaultedLocked(slaveId)) {
      last_err_ = "simulated RS-485 timeout";
      return false;
    }
    const bool ok = mem_.readInputRegs(slaveId, addr, count, out, timeoutOverrideMs);
    if (!ok) last_err_ = mem_.lastError();
    return ok;
  }

  bool readHoldingRegs(int slaveId,
                       std::uint16_t addr,
                       std::uint16_t count,
                       std::uint16_t* out,
                       int timeoutOverrideMs = -1) override {
    std::lock_guard<std::mutex> lock(mu_);
    if (IsFaultedLocked(slaveId)) {
      last_err_ = "simulated RS-485 timeout";
      return false;
    }
    const bool ok = mem_.readHoldingRegs(slaveId, addr, count, out, timeoutOverrideMs);
    if (!ok) last_err_ = mem_.lastError();
    return ok;
  }

  bool writeRegs(int slaveId,
                 std::uint16_t addr,
                 std::uint16_t count,
                 const std::uint16_t* values,
                 int timeoutOverrideMs = -1) override {
    std::lock_guard<std::mutex> lock(mu_);
    if (IsFaultedLocked(slaveId)) {
      last_err_ = "simulated RS-485 write timeout";
      return false;
    }
    if (!mem_.writeRegs(slaveId, addr, count, values, timeoutOverrideMs)) {
      last_err_ = mem_.lastError();
      return false;
    }
    ApplyFirmwareEffectsLocked(slaveId, addr, count);
    return true;
  }

 private:
  bool IsFaultedLocked(int slave_id) const {
    const auto it = faulted_slaves_.find(slave_id);
    return it != faulted_slaves_.end() && it->second;
  }

  void ApplyFirmwareEffectsLocked(int slave_id, std::uint16_t addr, std::uint16_t count) {
    if (addr < 40U || addr >= 1064U) return;
    const int ch = static_cast<int>((addr - 40U) / 64U);
    const std::uint16_t base = ChBase(ch);
    const std::uint16_t caps =
        mem_.getInputReg(slave_id, static_cast<std::uint16_t>(base + 10));
    const bool has_drive = (caps & kChCapRawDrive) != 0U;

    const auto touches = [&](std::uint16_t off) {
      const std::uint16_t target = static_cast<std::uint16_t>(base + off);
      return target >= addr && target < static_cast<std::uint16_t>(addr + count);
    };

    if (touches(4) && has_drive) {
      const std::int32_t cfg_mv =
          mem_.getHoldingReg32Signed(slave_id, static_cast<std::uint16_t>(base + 4));
      mem_.setInputReg32Signed(slave_id, static_cast<std::uint16_t>(base + 8), cfg_mv);
      const std::uint16_t st = mem_.getInputReg(slave_id, base);
      if ((st & psb::ChStatus::OUTPUT_ENABLE_ACTIVE) != 0U) {
        mem_.setInputReg32Signed(slave_id, static_cast<std::uint16_t>(base + 12), cfg_mv);
      }
    }

    if (touches(0)) {
      const auto act = static_cast<psb::OutputAction>(mem_.getHoldingReg(slave_id, base));
      if (act == psb::OutputAction::Enable) {
        const std::uint16_t bits =
            has_drive
                ? static_cast<std::uint16_t>(psb::ChStatus::OUTPUT_ENABLE_ACTIVE |
                                             psb::ChStatus::OUTPUT_DRIVE_NONZERO)
                : psb::ChStatus::OUTPUT_ENABLE_ACTIVE;
        mem_.setInputReg(slave_id, base, bits);
        const std::int32_t v_mv =
            has_drive
                ? mem_.getHoldingReg32Signed(slave_id, static_cast<std::uint16_t>(base + 4))
                : ((ch == 3) ? 24000 : 12050);
        mem_.setInputReg32Signed(slave_id, static_cast<std::uint16_t>(base + 8), v_mv);
        mem_.setInputReg32Signed(slave_id, static_cast<std::uint16_t>(base + 12), v_mv);
      } else if (act == psb::OutputAction::DisableGraceful) {
        if (has_drive) {
          mem_.setInputReg(slave_id, base,
                           psb::ChStatus::OUTPUT_ENABLE_ACTIVE |
                               psb::ChStatus::OUTPUT_DRIVE_NONZERO |
                               psb::ChStatus::RAMPING_ACTIVE);
          mem_.setInputReg32Signed(slave_id, static_cast<std::uint16_t>(base + 8), 0);
        } else {
          mem_.setInputReg(slave_id, base, 0);
          mem_.setInputReg32Signed(slave_id, static_cast<std::uint16_t>(base + 12), 0);
          mem_.setInputReg32Signed(slave_id, static_cast<std::uint16_t>(base + 16), 0);
        }
      } else if (act == psb::OutputAction::DisableImmediate) {
        mem_.setInputReg(slave_id, base, 0);
        mem_.setInputReg32Signed(slave_id, static_cast<std::uint16_t>(base + 8), 0);
        mem_.setInputReg32Signed(slave_id, static_cast<std::uint16_t>(base + 12), 0);
        mem_.setInputReg32Signed(slave_id, static_cast<std::uint16_t>(base + 16), 0);
      }
    }

    if (touches(1)) {
      const auto fcmd = static_cast<psb::ChannelFaultCommand>(
          mem_.getHoldingReg(slave_id, static_cast<std::uint16_t>(base + 1)));
      if (fcmd == psb::ChannelFaultCommand::ClearActiveFaultBlock) {
        std::uint16_t st = mem_.getInputReg(slave_id, base);
        st = static_cast<std::uint16_t>(st & ~psb::ChStatus::ACTIVE_FAULT);
        mem_.setInputReg(slave_id, base, st);
        mem_.setInputReg(slave_id, static_cast<std::uint16_t>(base + 1), 0);
      }
    }
  }

  mutable std::mutex mu_;
  psb::MemoryModbusTransport mem_;
  std::map<int, bool> faulted_slaves_;
  std::string last_err_;
};

// ---------------------------------------------------------------------------
// 1. [P0-1] Fail-closed hardware liveness (gen1_modbus & unbound require_hardware)
// ---------------------------------------------------------------------------
void TestP01FailClosedHardwareLiveness() {
  muon::backbone::BackboneContext ctx(0);
  auto sim_bus = std::make_shared<muon::hal::SimModbusBus>();
  muon::domains::Gen1HvModbusAdapter::SeedSimInputRegisters(
      *sim_bus, 8, {880.0, 880.0, 880.0, 880.0}, {12.0, 11.5, 11.8, 12.2});

  auto hv_client = std::make_shared<muon::hal::SimModbusClient>(sim_bus);
  muon::domains::DomainAdaptersBinding adapters{};
  adapters.hv_modbus = std::make_shared<muon::domains::Gen1HvModbusAdapter>(hv_client, 8);

  muon::domains::DomainServerConfig cfg{};
  cfg.domain_instance = "hv";
  cfg.require_hardware = true;
  cfg.require_lease_for_commands = false;
  cfg.shared_context = &ctx;
  cfg.rpc_endpoint = "inproc://muon/test/p01/hv_rpc";
  cfg.state_endpoint = "inproc://muon/test/p01/hv_state";

  auto srv = muon::domains::MakeBackboneDomainServer(cfg, adapters);
  std::string err;
  MUON_TEST_ASSERT(srv->Start(err));
  MUON_TEST_ASSERT(srv->TickOnce(0.1, err));

  muon::backbone::ControlClient cli(ctx, cfg.rpc_endpoint);
  muon::v1::HvStatus st1;
  MUON_TEST_ASSERT(CallRpc(cli, "hv", "GetStatus", muon::v1::GetStatusRequest{}, st1));
  MUON_TEST_ASSERT(st1.health() == muon::v1::HEALTH_OK);
  MUON_TEST_ASSERT(st1.identity().backend_id() == "gen1_modbus");
  const auto last_good_utc_ns = st1.observed_at().utc_ns();
  MUON_TEST_ASSERT(last_good_utc_ns > 0ULL);
  MUON_TEST_ASSERT(std::abs(st1.channels(0).voltage_v() - 880.0) < 0.5);

  // Inject RS-485 bus dropout on unit 8: MUST fail closed immediately with frozen observed_at
  // and MUST NOT advance any simulated plant voltage ramp!
  std::this_thread::sleep_for(std::chrono::milliseconds(5));
  sim_bus->SetUnitFault(8, true);
  MUON_TEST_ASSERT(!srv->TickOnce(1.0, err));

  muon::v1::HvStatus st2;
  MUON_TEST_ASSERT(CallRpc(cli, "hv", "GetStatus", muon::v1::GetStatusRequest{}, st2));
  MUON_TEST_ASSERT(st2.health() == muon::v1::HEALTH_FAULT);
  MUON_TEST_ASSERT(st2.observed_at().utc_ns() == last_good_utc_ns);
  bool found_comm_lost = false;
  for (const auto& a : st2.alarms()) {
    if (a.code() == "COMM_LOST") found_comm_lost = true;
  }
  MUON_TEST_ASSERT(found_comm_lost);

  // Unbound hardware domain (require_hardware=true, zero adapter binding) fails closed too.
  muon::domains::DomainServerConfig unbound_cfg{};
  unbound_cfg.domain_instance = "gas";
  unbound_cfg.require_hardware = true;
  unbound_cfg.shared_context = &ctx;
  unbound_cfg.rpc_endpoint = "inproc://muon/test/p01/gas_rpc";
  unbound_cfg.state_endpoint = "inproc://muon/test/p01/gas_state";
  auto unbound_srv = muon::domains::MakeBackboneDomainServer(unbound_cfg);
  MUON_TEST_ASSERT(unbound_srv->Start(err));
  MUON_TEST_ASSERT(!unbound_srv->TickOnce(0.2, err));

  muon::backbone::ControlClient gas_cli(ctx, unbound_cfg.rpc_endpoint);
  muon::v1::GasStatus gst;
  MUON_TEST_ASSERT(CallRpc(gas_cli, "gas", "GetStatus", muon::v1::GetStatusRequest{}, gst));
  MUON_TEST_ASSERT(gst.health() == muon::v1::HEALTH_FAULT);
  MUON_TEST_ASSERT(gst.observed_at().utc_ns() == 0ULL);
  bool found_unbound = false;
  for (const auto& a : gst.alarms()) {
    if (a.code() == "BACKEND_UNBOUND") found_unbound = true;
  }
  MUON_TEST_ASSERT(found_unbound);

  unbound_srv->Stop();
  srv->Stop();
}

// ---------------------------------------------------------------------------
// 2. ADR-030 device_map v2 + BoardSessionRegistry + PsbDomainBackend (psb_hv, psb_lv, psb_ext_env)
// ---------------------------------------------------------------------------
void TestPsbDomainBackendsAndSharedBoardSession() {
  const std::string v2_toml = R"toml(
schema_version = 2
machine_id = "gen2-bench-01"

[buses.bus_psb_rs485]
uri = "rtu:///dev/ttyS5?baud=115200&parity=N&data=8&stop=1"
timeout_ms = 250

[buses.bus_gas_can]
uri = "canfd://can0?nominal_bitrate=1000000&data_bitrate=4000000"
timeout_ms = 100

[boards.hvb_1]
bus_id = "bus_psb_rs485"
model = "jw_hvb"
address = { slave_id = 1 }

[boards.hvb_2]
bus_id = "bus_psb_rs485"
model = "jw_hvb"
address = { slave_id = 2 }

[boards.lvb_1]
bus_id = "bus_psb_rs485"
model = "jw_lvb"
address = { slave_id = 3 }

[[bindings]]
domain_instance = "hv"
backend = "psb_hv"
poll_ms = 200
[bindings.params]
channels = [
  { id = "mesh_top", role = "mesh", board = "hvb_1", ch = 0, polarity = "positive" },
  { id = "mesh_mid", role = "mesh", board = "hvb_1", ch = 1, polarity = "positive" },
  { id = "mesh_bot", role = "mesh", board = "hvb_2", ch = 0, polarity = "positive" },
  { id = "drift_cathode", role = "drift", board = "hvb_2", ch = 1, polarity = "negative" },
]

[[bindings]]
domain_instance = "env/internal"
backend = "psb_ext_env"
poll_ms = 500
[bindings.params]
board = "hvb_1"
zone = "internal"

[[bindings]]
domain_instance = "lv"
backend = "psb_lv"
poll_ms = 500
[bindings.params]
board = "lvb_1"
rails = [
  { ch = 0, id = "ipc", label = "OK3568 Host", nominal_voltage_v = 12.0 },
  { ch = 1, id = "comms", label = "Switch & LTE", nominal_voltage_v = 12.0, policy_protected_on = true },
  { ch = 2, id = "daq", label = "FX3 Readout", nominal_voltage_v = 12.0 },
  { ch = 3, id = "hv_supply", label = "HVB 24V Bus", nominal_voltage_v = 24.0 },
]
)toml";

  muon::hal::DeviceMap map;
  std::string err;
  MUON_TEST_ASSERT(muon::hal::LoadDeviceMapFromTomlString(v2_toml, map, err));
  MUON_TEST_ASSERT(map.schema_version == 2);
  MUON_TEST_ASSERT(map.boards.size() == 3U);
  MUON_TEST_ASSERT(map.bindings.size() == 3U);
  MUON_TEST_ASSERT(map.buses.at("bus_gas_can").uri.rfind("canfd://", 0U) == 0U);

  auto psb_transport = std::make_shared<VirtualPsbFirmwareTransport>();
  psb_transport->ConfigureHvbSlave(/*slave_id=*/1, /*with_ext_env=*/true, /*negative_ch1=*/false);
  psb_transport->ConfigureHvbSlave(/*slave_id=*/2, /*with_ext_env=*/false, /*negative_ch1=*/true);
  psb_transport->ConfigureLvbSlave(/*slave_id=*/3);

  auto sessions = std::make_shared<muon::domains::BoardSessionRegistry>(&map);
  sessions->InjectPsbTransport("bus_psb_rs485", psb_transport);

  muon::backbone::BackboneContext ctx(0);
  muon::backbone::ControlNodeHost host(ctx);
  auto& ep = host.add_endpoint("domains", "inproc://muon/test/psb/rpc");
  muon::backbone::StatePublisher pub(ctx, "inproc://muon/test/psb/state");

  auto make_srv = [&](const std::string& dom) {
    muon::domains::DomainServerConfig c{};
    c.domain_instance = dom;
    c.target_id = "gen2-bench-01";
    c.require_hardware = true;
    c.require_lease_for_commands = true;
    c.device_map = &map;
    c.board_sessions = sessions;
    c.shared_context = &ctx;
    c.shared_rpc_endpoint = &ep;
    c.shared_state_pub = &pub;
    return muon::domains::MakeBackboneDomainServer(c);
  };

  auto hv_srv = make_srv("hv");
  auto env_srv = make_srv("env/internal");
  auto lv_srv = make_srv("lv");
  MUON_TEST_ASSERT(hv_srv->Start(err) && env_srv->Start(err) && lv_srv->Start(err));
  host.start_all();

  // Step hv and env/internal back-to-back: hvb_1 MUST only be polled ONCE on the wire!
  MUON_TEST_ASSERT(hv_srv->TickOnce(0.1, err));
  MUON_TEST_ASSERT(env_srv->TickOnce(0.1, err));
  MUON_TEST_ASSERT(lv_srv->TickOnce(0.1, err));
  MUON_TEST_ASSERT(sessions->BoardWirePollCount("hvb_1") == 1ULL);
  MUON_TEST_ASSERT(sessions->BoardWirePollCount("hvb_2") == 1ULL);
  MUON_TEST_ASSERT(sessions->BoardWirePollCount("lvb_1") == 1ULL);

  muon::backbone::ControlClient cli(ctx, "inproc://muon/test/psb/rpc");

  // Verify 4-channel HV aggregation across hvb_1 + hvb_2, polarity, and picoamp current_na.
  muon::v1::HvStatus hv_st;
  MUON_TEST_ASSERT(CallRpc(cli, "hv", "GetStatus", muon::v1::GetStatusRequest{}, hv_st));
  MUON_TEST_ASSERT(hv_st.health() == muon::v1::HEALTH_OK);
  MUON_TEST_ASSERT(hv_st.identity().backend_id() == "psb_hv");
  MUON_TEST_ASSERT(hv_st.identity().backend_version().find("jw_hvb") != std::string::npos);
  MUON_TEST_ASSERT(hv_st.channels_size() == 4);
  MUON_TEST_ASSERT(hv_st.channels(0).channel_id() == "mesh_top");
  MUON_TEST_ASSERT(hv_st.channels(0).polarity() == muon::v1::HV_POLARITY_POSITIVE);
  MUON_TEST_ASSERT(std::abs(hv_st.channels(0).voltage_v() - 870.0) < 0.05);
  MUON_TEST_ASSERT(std::abs(hv_st.channels(0).current_na() - 12.4) < 0.05);
  MUON_TEST_ASSERT(hv_st.channels(3).channel_id() == "drift_cathode");
  MUON_TEST_ASSERT(hv_st.channels(3).polarity() == muon::v1::HV_POLARITY_NEGATIVE);
  // Contract magnitudes remain non-negative >= 0 V even for negative-polarity cathode!
  MUON_TEST_ASSERT(std::abs(hv_st.channels(3).voltage_v() - 1450.0) < 0.05);
  MUON_TEST_ASSERT(std::abs(hv_st.channels(3).current_na() - 18.5) < 0.05);

  // Verify shared EXT_ENV BME280 telemetry (1013.2 hPa -> 101.32 kPa + Magnus dewpoint).
  muon::v1::EnvStatus env_st;
  MUON_TEST_ASSERT(CallRpc(cli, "env/internal", "GetStatus", muon::v1::GetStatusRequest{}, env_st));
  MUON_TEST_ASSERT(env_st.health() == muon::v1::HEALTH_OK);
  MUON_TEST_ASSERT(env_st.identity().backend_id() == "psb_ext_env");
  MUON_TEST_ASSERT(std::abs(env_st.temperature_c() - 24.6) < 0.05);
  MUON_TEST_ASSERT(std::abs(env_st.humidity_rh() - 48.5) < 0.05);
  MUON_TEST_ASSERT(env_st.has_pressure_kpa() && std::abs(env_st.pressure_kpa() - 101.32) < 0.05);
  MUON_TEST_ASSERT(env_st.dewpoint_c() > 10.0 && env_st.dewpoint_c() < 16.0);

  // Verify LV capability-derived protected_on on CH0 (!hasOutputEnable), policy_protected_on on CH1,
  // nominal_voltage_v, current_limit_a, and uniform lease redaction on GetStatus.
  muon::v1::ManageLeaseRequest acq;
  acq.set_action(muon::v1::LEASE_ACTION_ACQUIRE);
  acq.set_holder("break_glass:commissioning_eng");
  acq.set_ttl_seconds(30);
  acq.set_manual_override(true);
  muon::v1::ManageLeaseResponse lv_lease_resp;
  MUON_TEST_ASSERT(CallRpc(cli, "lv", "ManageLease", acq, lv_lease_resp));
  MUON_TEST_ASSERT(lv_lease_resp.ok());
  const std::string lv_token = lv_lease_resp.lease().token();
  MUON_TEST_ASSERT(!lv_token.empty());

  muon::v1::LvStatus lv_st;
  MUON_TEST_ASSERT(CallRpc(cli, "lv", "GetStatus", muon::v1::GetStatusRequest{}, lv_st));
  MUON_TEST_ASSERT(lv_st.identity().backend_id() == "psb_lv");
  MUON_TEST_ASSERT(lv_st.has_lease());
  MUON_TEST_ASSERT(lv_st.lease().holder() == "break_glass:commissioning_eng");
  MUON_TEST_ASSERT(lv_st.lease().token().empty());  // Token MUST be redacted on public GetStatus!
  MUON_TEST_ASSERT(lv_st.rails_size() == 4);
  MUON_TEST_ASSERT(lv_st.rails(0).rail_id() == "ipc");
  MUON_TEST_ASSERT(lv_st.rails(0).protected_on());  // Auto-derived from CH0 caps=0x000C (!hasOutputEnable)
  MUON_TEST_ASSERT(lv_st.rails(0).enabled());
  MUON_TEST_ASSERT(std::abs(lv_st.rails(0).nominal_voltage_v() - 12.0) < 1e-6);
  MUON_TEST_ASSERT(std::abs(lv_st.rails(0).current_limit_a() - 3.0) < 1e-6);
  MUON_TEST_ASSERT(lv_st.rails(1).protected_on());  // policy_protected_on = true
  MUON_TEST_ASSERT(!lv_st.rails(2).protected_on());
  MUON_TEST_ASSERT(std::abs(lv_st.rails(3).nominal_voltage_v() - 24.0) < 1e-6);

  // Attempting to disable protected CH0 ("ipc") MUST be rejected with 409 PROTECTED_RAIL_IMMUTABLE!
  muon::v1::LvSetRailRequest dis_ipc;
  dis_ipc.set_lease_token(lv_token);
  dis_ipc.set_rail_id("ipc");
  dis_ipc.set_enable(false);
  muon::v1::CommandResponse cmd_resp;
  const auto dis_res = cli.call<muon::v1::LvSetRailRequest, muon::v1::CommandResponse>(
      "lv", "SetRail", dis_ipc, RpcOpts());
  MUON_TEST_ASSERT(!dis_res.status.ok);
  MUON_TEST_ASSERT(dis_res.status.status == 409);
  MUON_TEST_ASSERT(dis_res.status.error_code == "PROTECTED_RAIL_IMMUTABLE");

  // Enabling switchable 24 V rail ("hv_supply", CH3) succeeds and updates live readback.
  muon::v1::LvSetRailRequest en_24v;
  en_24v.set_lease_token(lv_token);
  en_24v.set_rail_id("hv_supply");
  en_24v.set_enable(true);
  MUON_TEST_ASSERT(CallRpc(cli, "lv", "SetRail", en_24v, cmd_resp));
  MUON_TEST_ASSERT(cmd_resp.accepted());
  MUON_TEST_ASSERT(CallRpc(cli, "lv", "GetStatus", muon::v1::GetStatusRequest{}, lv_st));
  MUON_TEST_ASSERT(lv_st.rails(3).enabled());
  MUON_TEST_ASSERT(std::abs(lv_st.rails(3).voltage_v() - 24.0) < 0.1);

  // Negative-polarity HV SetChannel writes signed negative mV to hvb_2 CH1 while reporting +1500 V magnitude!
  muon::v1::ManageLeaseResponse hv_lease_resp;
  MUON_TEST_ASSERT(CallRpc(cli, "hv", "ManageLease", acq, hv_lease_resp));
  MUON_TEST_ASSERT(hv_lease_resp.ok());
  muon::v1::HvSetChannelRequest set_neg;
  set_neg.set_lease_token(hv_lease_resp.lease().token());
  set_neg.set_channel_id("drift_cathode");
  set_neg.set_setpoint_v(1500.0);
  MUON_TEST_ASSERT(CallRpc(cli, "hv", "SetChannel", set_neg, cmd_resp));
  MUON_TEST_ASSERT(cmd_resp.accepted());
  MUON_TEST_ASSERT(CallRpc(cli, "hv", "GetStatus", muon::v1::GetStatusRequest{}, hv_st));
  MUON_TEST_ASSERT(std::abs(hv_st.channels(3).voltage_v() - 1500.0) < 0.1);
  MUON_TEST_ASSERT(
      psb_transport->getHoldingReg32SignedLocked(2, static_cast<std::uint16_t>(ChBase(1) + 4)) ==
      -1500000);

  // Emergency SafetyCommand(ABORT) cuts HV immediately and shuts down switchable LV rails while
  // keeping protected_on rails (CH0 ipc & CH1 comms) energized!
  muon::v1::SafetyCommandRequest abort_req;
  abort_req.set_verb(muon::v1::SAFETY_PREEMPTION_ABORT);
  abort_req.set_issued_by("unit_test");
  abort_req.set_reason("unit-test-abort");
  MUON_TEST_ASSERT(CallRpc(cli, "hv", "SafetyCommand", abort_req, cmd_resp) && cmd_resp.accepted());
  MUON_TEST_ASSERT(CallRpc(cli, "lv", "SafetyCommand", abort_req, cmd_resp) && cmd_resp.accepted());
  MUON_TEST_ASSERT(hv_srv->TickOnce(0.1, err));
  MUON_TEST_ASSERT(lv_srv->TickOnce(0.1, err));

  MUON_TEST_ASSERT(CallRpc(cli, "hv", "GetStatus", muon::v1::GetStatusRequest{}, hv_st));
  MUON_TEST_ASSERT(std::abs(hv_st.channels(0).voltage_v()) < 1e-6);
  MUON_TEST_ASSERT(std::abs(hv_st.channels(3).voltage_v()) < 1e-6);

  MUON_TEST_ASSERT(CallRpc(cli, "lv", "GetStatus", muon::v1::GetStatusRequest{}, lv_st));
  MUON_TEST_ASSERT(lv_st.rails(0).enabled());   // ipc protected_on preserved
  MUON_TEST_ASSERT(lv_st.rails(1).enabled());   // comms protected_on preserved
  MUON_TEST_ASSERT(!lv_st.rails(2).enabled());  // daq cut
  MUON_TEST_ASSERT(!lv_st.rails(3).enabled());  // hv_supply cut

  lv_srv->Stop();
  env_srv->Stop();
  hv_srv->Stop();
  host.stop_all();
}

// ---------------------------------------------------------------------------
// 3. Dynamic .so IDomainBackend plugin loading + JSON-Schema validation (ADR-030 §2)
// ---------------------------------------------------------------------------
void TestDynamicCotsDomainBackendPlugin() {
  const std::string plugin_so = MUON_MOCK_COTS_DOMAIN_PLUGIN_PATH;
  MUON_TEST_ASSERT(!plugin_so.empty() && fs::exists(plugin_so));

  auto& reg = muon::domains::DomainBackendRegistry::Global();
  std::string err;
  MUON_TEST_ASSERT(reg.LoadPlugin(plugin_so, err));
  MUON_TEST_ASSERT(reg.Has("mock_cots_gas"));
  const auto meta = reg.FindMeta("mock_cots_gas");
  MUON_TEST_ASSERT(meta.has_value());
  MUON_TEST_ASSERT(meta->kind == muon::component::ComponentKind::kDomainBackend);

  // JSON-Schema validation MUST reject unknown properties!
  muon::domains::BackendBuildContext bad_ctx{};
  bad_ctx.domain_instance = "gas/aux";
  bad_ctx.params_json = R"({"model":"alicat","bogus_field":true})";
  MUON_TEST_ASSERT(reg.Create("mock_cots_gas", bad_ctx, err) == nullptr);
  MUON_TEST_ASSERT(!err.empty());

  // Valid plugin instantiation inside BackboneDomainServer via plugin_paths:
  muon::backbone::BackboneContext ctx(0);
  muon::domains::DomainServerConfig cfg{};
  cfg.domain_instance = "gas/aux";
  cfg.backend_id = "mock_cots_gas";
  cfg.backend_params_json = R"({"model":"horiba-sec-z500","max_flow_sccm":150.0})";
  cfg.plugin_paths = {plugin_so};
  cfg.require_hardware = true;
  cfg.require_lease_for_commands = false;
  cfg.shared_context = &ctx;
  cfg.rpc_endpoint = "inproc://muon/test/plugin/gas_rpc";
  cfg.state_endpoint = "inproc://muon/test/plugin/gas_state";

  auto srv = muon::domains::MakeBackboneDomainServer(cfg);
  MUON_TEST_ASSERT(srv->Start(err));
  MUON_TEST_ASSERT(srv->TickOnce(0.1, err));

  muon::backbone::ControlClient cli(ctx, cfg.rpc_endpoint);
  muon::v1::GasSetFlowRequest f_req;
  f_req.set_flow_set_sccm(42.5);
  muon::v1::CommandResponse f_resp;
  MUON_TEST_ASSERT(CallRpc(cli, "gas/aux", "SetFlow", f_req, f_resp));
  MUON_TEST_ASSERT(f_resp.accepted());

  muon::v1::GasStatus gst;
  MUON_TEST_ASSERT(CallRpc(cli, "gas/aux", "GetStatus", muon::v1::GetStatusRequest{}, gst));
  MUON_TEST_ASSERT(gst.identity().backend_id() == "mock_cots_gas");
  MUON_TEST_ASSERT(gst.identity().backend_version() == "horiba-sec-z500@1.2.0");
  MUON_TEST_ASSERT(gst.identity().capabilities_size() > 0);
  MUON_TEST_ASSERT(std::abs(gst.flow_in_sccm() - 42.5) < 1e-6);

  // Verify GetCapabilities RPC + polymorphic custom actions & JSON-Schema parameter validation:
  muon::v1::DomainBackendCapabilities bcaps;
  MUON_TEST_ASSERT(CallRpc(cli, "gas/aux", "GetCapabilities", muon::v1::GetStatusRequest{}, bcaps));
  MUON_TEST_ASSERT(bcaps.domain_kind() == "gas");
  MUON_TEST_ASSERT(bcaps.instance_id() == "gas/aux");
  MUON_TEST_ASSERT(bcaps.backend_id() == "mock_cots_gas");
  MUON_TEST_ASSERT(bcaps.hardware_model() == "horiba-sec-z500");
  MUON_TEST_ASSERT(bcaps.supported_modes_size() == 2);
  MUON_TEST_ASSERT(bcaps.numeric_limits_size() == 1);
  MUON_TEST_ASSERT(std::abs(bcaps.numeric_limits(0).max_value() - 150.0) < 1e-6);
  MUON_TEST_ASSERT(bcaps.custom_actions_size() == 2);

  // Invalid custom action parameter (enum mismatch) MUST be rejected by JSON-Schema validator (400):
  muon::v1::CommandRequest bad_sp;
  bad_sp.set_command("select_gas_species");
  bad_sp.set_json_params(R"({"species":"Xe-invalid"})");
  const auto bad_sp_res =
      cli.call<muon::v1::CommandRequest, muon::v1::CommandResponse>("gas/aux", "CustomCommand",
                                                                     bad_sp, RpcOpts());
  MUON_TEST_ASSERT(!bad_sp_res.status.ok);
  MUON_TEST_ASSERT(bad_sp_res.status.status == 400);

  // Valid mutating custom action updates species & returns structured result_json:
  muon::v1::CommandRequest good_sp;
  good_sp.set_command("select_gas_species");
  good_sp.set_json_params(R"({"species":"Ar"})");
  muon::v1::CommandResponse good_sp_resp;
  MUON_TEST_ASSERT(CallRpc(cli, "gas/aux", "CustomCommand", good_sp, good_sp_resp));
  MUON_TEST_ASSERT(good_sp_resp.accepted());
  const auto sp_j = nlohmann::json::parse(good_sp_resp.result_json());
  MUON_TEST_ASSERT(sp_j["gas_species"] == "Ar");
  MUON_TEST_ASSERT(std::abs(sp_j["gas_factor"].get<double>() - 1.45) < 1e-6);

  srv->Stop();

  // Verify read-only custom query (`mutating == false`) succeeds WITHOUT a ControlLease even when
  // `require_lease_for_commands = true`, while mutating custom action requires a lease!
  cfg.require_lease_for_commands = true;
  auto leased_srv = muon::domains::MakeBackboneDomainServer(cfg);
  MUON_TEST_ASSERT(leased_srv->Start(err));
  muon::backbone::ControlClient lcli(ctx, cfg.rpc_endpoint);

  muon::v1::CommandRequest ro_diag;
  ro_diag.set_command("read_mfc_diagnostics");
  ro_diag.set_json_params("{}");
  muon::v1::CommandResponse ro_resp;
  MUON_TEST_ASSERT(CallRpc(lcli, "gas/aux", "CustomCommand", ro_diag, ro_resp));
  MUON_TEST_ASSERT(ro_resp.accepted());
  MUON_TEST_ASSERT(nlohmann::json::parse(ro_resp.result_json())["gas_species"] == "Ar/CO2-93/7");

  const auto unleased_mut = lcli.call<muon::v1::CommandRequest, muon::v1::CommandResponse>(
      "gas/aux", "CustomCommand", good_sp, RpcOpts());
  MUON_TEST_ASSERT(!unleased_mut.status.ok);
  MUON_TEST_ASSERT(unleased_mut.status.status == 423);

  leased_srv->Stop();
}

// ---------------------------------------------------------------------------
// 4. [P0-2], N-instance extra domains ("hv/dut"), & cross-domain Break-Glass detection
// ---------------------------------------------------------------------------
void TestP02TopologySelectiveSpawnAndExtraDomainPreemption() {
  const auto tmp = MakeTempTestDir("p02_extra");
  const auto topo_path = tmp / "station_topology.toml";
  {
    std::ofstream out(topo_path);
    out << R"toml(
schema_version = 1
machine_id = "bench-selective-01"

[safety]
min_gain_mesh_voltage_v = 650.0

[domains]
daq = "optional"
dqm = "disabled"
regimed = "disabled"
hv = "required"
lv = "optional"
gas = "disabled"
"env/internal" = "required"
"env/external" = "disabled"
"vibration/internal" = "disabled"
"vibration/external" = "disabled"
pose = "disabled"
"hv/dut" = "optional"
)toml";
  }

  muon::instrument::StationTopology topo;
  std::string err;
  MUON_TEST_ASSERT(muon::instrument::LoadStationTopologyFromTomlFile(topo_path.string(), topo, err));
  MUON_TEST_ASSERT(std::abs(topo.safety.min_gain_mesh_voltage_v - 650.0) < 1e-6);
  const auto enabled = topo.EnabledSlowControlDomains();
  MUON_TEST_ASSERT(std::find(enabled.begin(), enabled.end(), "hv") != enabled.end());
  MUON_TEST_ASSERT(std::find(enabled.begin(), enabled.end(), "hv/dut") != enabled.end());
  MUON_TEST_ASSERT(std::find(enabled.begin(), enabled.end(), "gas") == enabled.end());
  MUON_TEST_ASSERT(std::find(enabled.begin(), enabled.end(), "pose") == enabled.end());

  muon::instrument::StationHostConfig hcfg{};
  hcfg.mode = muon::instrument::StationMode::kSim;
  hcfg.role = muon::instrument::StationRole::kFull;
  hcfg.instance_id = "bench-selective-01";
  hcfg.topology_path = topo_path.string();
  hcfg.config_dir = tmp.string();
  hcfg.db_dir = (tmp / "db").string();
  hcfg.work_dir = (tmp / "work").string();
  hcfg.require_lease_for_domains = false;

  muon::instrument::StationHost host(hcfg);
  MUON_TEST_ASSERT(host.Start(err));
  host.TickDomainsOnce(0.1);

  // [P0-2]: Disabled domains MUST NOT be spawned; extra domain "hv/dut" MUST be spawned!
  MUON_TEST_ASSERT(host.domain_server("hv") != nullptr);
  MUON_TEST_ASSERT(host.domain_server("lv") != nullptr);
  MUON_TEST_ASSERT(host.domain_server("env/internal") != nullptr);
  MUON_TEST_ASSERT(host.domain_server("hv/dut") != nullptr);
  MUON_TEST_ASSERT(host.domain_server("gas") == nullptr);
  MUON_TEST_ASSERT(host.domain_server("pose") == nullptr);
  MUON_TEST_ASSERT(host.domain_server("env/external") == nullptr);
  MUON_TEST_ASSERT(host.domain_server("vibration/internal") == nullptr);

  // Energize extra domain "hv/dut" via StationHost's unified rpc_endpoint(),
  // then trigger InstrumentCoordinator SafetyPreempt(ABORT) and confirm "hv/dut" is preempted to 0 V!
  muon::backbone::ControlClient dom_cli(*host.backbone_context(), host.rpc_endpoint());
  muon::v1::HvSetChannelRequest set_dut;
  set_dut.set_channel_id("mesh_top");
  set_dut.set_setpoint_v(700.0);
  set_dut.set_ramp_up_v_per_s(500.0);
  muon::v1::CommandResponse dut_resp;
  MUON_TEST_ASSERT(CallRpc(dom_cli, "hv/dut", "SetChannel", set_dut, dut_resp) && dut_resp.accepted());
  for (int i = 0; i < 6; ++i) {
    host.TickDomainsOnce(0.5);
  }
  muon::v1::HvStatus dut_before;
  MUON_TEST_ASSERT(CallRpc(dom_cli, "hv/dut", "GetStatus", muon::v1::GetStatusRequest{}, dut_before));
  MUON_TEST_ASSERT(dut_before.channels(0).voltage_v() > 600.0);

  const auto pre_res =
      host.core_host()->RequestSafetyPreempt("abort", "test_operator", "verify-extra-preempt");
  MUON_TEST_ASSERT(pre_res.ok);

  // Give async domain dispatch strand a brief moment to complete inproc RPCs.
  bool dut_cut = false;
  for (int attempt = 0; attempt < 30; ++attempt) {
    host.TickDomainsOnce(0.05);
    muon::v1::HvStatus dut_after;
    if (CallRpc(dom_cli, "hv/dut", "GetStatus", muon::v1::GetStatusRequest{}, dut_after) &&
        std::abs(dut_after.channels(0).voltage_v()) < 1e-6) {
      dut_cut = true;
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
  }
  MUON_TEST_ASSERT(dut_cut);

  // Verify GetCapabilities exposes COMPONENT_KIND_DOMAIN_BACKEND descriptors!
  const auto caps = host.instrument_core()->GetCapabilities();
  bool saw_psb_hv = false;
  bool saw_gen1 = false;
  for (const auto& c : caps.registered_components()) {
    if (c.kind() == muon::v1::COMPONENT_KIND_DOMAIN_BACKEND) {
      if (c.type_name() == "psb_hv") saw_psb_hv = true;
      if (c.type_name() == "gen1_modbus") saw_gen1 = true;
    }
  }
  MUON_TEST_ASSERT(saw_psb_hv && saw_gen1);

  host.Stop();

  // Also verify InstrumentCore detects non-HV break_glass lease (e.g. on LvStatus)!
  muon::instrument_core::InstrumentCoreOptions icfg{};
  icfg.identity.instance_id = "core-bg-test";
  icfg.work_dir = (tmp / "core_bg").string();
  icfg.journal_db_path = (tmp / "bg_journal.sqlite").string();
  muon::instrument_core::InstrumentCore core(icfg, muon::instrument_core::InstrumentCorePorts{});
  MUON_TEST_ASSERT(core.Start(err));

  muon::instrument_core::StationHealthObservation obs{};
  obs.observed_utc_ns = 1700000000000000000LL;
  muon::v1::DomainSnapshot lv_snap;
  lv_snap.set_instance_id("lv");
  lv_snap.set_kind("lv");
  lv_snap.mutable_lv()->mutable_lease()->set_holder("break_glass:field_tech");
  obs.domain_snapshots.push_back(lv_snap);
  core.OnStationObservation(obs);

  const auto c_status = core.GetStatus();
  MUON_TEST_ASSERT(c_status.lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT);
  MUON_TEST_ASSERT(c_status.fault().cause() == muon::v1::FAULT_CAUSE_BREAK_GLASS);
  core.Shutdown();

  std::error_code ec;
  fs::remove_all(tmp, ec);
}

// ---------------------------------------------------------------------------
// 5. [P0-3] StationConfigService preserves extra [[devices]] parameters & validates v2 device_map
// ---------------------------------------------------------------------------
void TestP03ConfigServicePreservesDeviceExtrasAndValidatesV2() {
  const auto tmp = MakeTempTestDir("p03_cfg");
  const auto topo_path = tmp / "station_topology.toml";
  const auto dmap_path = tmp / "device_map.toml";

  {
    std::ofstream out(topo_path);
    out << R"toml(
schema_version = 1
machine_id = "shentie-device-4"

[domains]
daq = "required"
hv = "required"
gas = "required"
"env/internal" = "required"
"vibration/internal" = "optional"
pose = "optional"
)toml";
  }
  {
    std::ofstream out(dmap_path);
    out << R"toml(
schema_version = 1
machine_id = "shentie-device-4"

[buses.bus_mfc_rtu]
uri = "rtu:///dev/ttyS1?baud=9600&parity=N&data=8&stop=1"

[buses.bus_box_tcp]
uri = "tcp://192.168.0.7:1330"

[[devices]]
component_id = "gas_mfc"
domain_instance = "gas"
bus_id = "bus_mfc_rtu"
unit_id = 4
driver_model = "gen1_gas_mfc"
poll_ms = 1000
flow_out_gas_factor = 1.39
pressure_sensor_installed = false

[[devices]]
component_id = "box_inclinometer"
domain_instance = "pose"
bus_id = "bus_box_tcp"
unit_id = 7
driver_model = "gen1_pose_inclinometer"
poll_ms = 500
pose_mount_rpy_deg = [180.0, 0.0, 90.0]

[[devices]]
component_id = "box_vib_sensor"
domain_instance = "vibration/internal"
bus_id = "bus_box_tcp"
unit_id = 6
driver_model = "gen1_vib_3axis_vel"
poll_ms = 500
velocity_scale = 0.01
)toml";
  }

  muon::config_service::StationConfigServiceOptions opts{};
  opts.config_dir = tmp.string();
  muon::config_service::StationConfigService svc(opts);

  // Edit gas_mfc poll_ms via staged.site_params["device_map.devices_json"] WITHOUT sending the
  // extra driver fields in JSON — server MUST preserve existing per-component extra fields!
  const Json edited_devices = Json::array({
      {
          {"component_id", "gas_mfc"},
          {"domain_instance", "gas"},
          {"bus_id", "bus_mfc_rtu"},
          {"bus_uri", "rtu:///dev/ttyS1?baud=9600&parity=N&data=8&stop=1"},
          {"unit_id", 4},
          {"driver_model", "gen1_gas_mfc"},
          {"poll_ms", 750},
      },
      {
          {"component_id", "box_inclinometer"},
          {"domain_instance", "pose"},
          {"bus_id", "bus_box_tcp"},
          {"bus_uri", "tcp://192.168.0.7:1330"},
          {"unit_id", 7},
          {"driver_model", "gen1_pose_inclinometer"},
          {"poll_ms", 500},
      },
      {
          {"component_id", "box_vib_sensor"},
          {"domain_instance", "vibration/internal"},
          {"bus_id", "bus_box_tcp"},
          {"bus_uri", "tcp://192.168.0.7:1330"},
          {"unit_id", 6},
          {"driver_model", "gen1_vib_3axis_vel"},
          {"poll_ms", 500},
      },
  });

  muon::v1::ApplyStationConfigRequest apply_req;
  apply_req.set_author("unit_test");
  apply_req.set_comment("update gas poll_ms preserving driver calibration fields");
  (*apply_req.mutable_staged()->mutable_site_params())["device_map.devices_json"] =
      edited_devices.dump();
  muon::v1::ApplyStationConfigResponse apply_resp;
  svc.ApplyStationConfig(apply_req, apply_resp);
  MUON_TEST_ASSERT(apply_resp.ok());

  muon::hal::DeviceMap reloaded;
  std::string err;
  MUON_TEST_ASSERT(muon::hal::LoadDeviceMapFromTomlFile(dmap_path.string(), reloaded, err));
  const auto* gas_dev = reloaded.FindComponent("gas_mfc");
  const auto* pose_dev = reloaded.FindComponent("box_inclinometer");
  const auto* vib_dev = reloaded.FindComponent("box_vib_sensor");
  MUON_TEST_ASSERT(gas_dev != nullptr);
  MUON_TEST_ASSERT(std::abs(gas_dev->flow_out_gas_factor - 1.39) < 1e-6);
  MUON_TEST_ASSERT(!gas_dev->pressure_sensor_installed);
  MUON_TEST_ASSERT(pose_dev != nullptr);
  MUON_TEST_ASSERT(std::abs(pose_dev->pose_mount_rpy_deg[0] - 180.0) < 1e-6);
  MUON_TEST_ASSERT(std::abs(pose_dev->pose_mount_rpy_deg[2] - 90.0) < 1e-6);
  MUON_TEST_ASSERT(vib_dev != nullptr && std::abs(vib_dev->velocity_scale - 0.01) < 1e-6);

  // Also verify ValidateStationConfig accepts schema_version = 2 device_map.toml with canfd://!
  muon::v1::ValidateStationConfigRequest v2_val_req;
  v2_val_req.set_device_map_toml(R"toml(
schema_version = 2
machine_id = "shentie-device-4"

[buses.bus_psb]
uri = "rtu:///dev/ttyS5?baud=115200&parity=N&data=8&stop=1"

[buses.bus_can]
uri = "canfd://can0?nominal_bitrate=1000000&data_bitrate=4000000"

[boards.hvb_1]
bus_id = "bus_psb"
model = "jw_hvb"
address = { slave_id = 1 }

[[bindings]]
domain_instance = "hv"
backend = "psb_hv"
[bindings.params]
board = "hvb_1"
)toml");
  muon::v1::ValidateStationConfigResponse v2_val_resp;
  svc.ValidateStationConfig(v2_val_req, v2_val_resp);
  MUON_TEST_ASSERT(v2_val_resp.valid());

  std::error_code ec;
  fs::remove_all(tmp, ec);
}

// ---------------------------------------------------------------------------
// 6. Verify shentie-device-4 production config bundle auto-upgrades cleanly
// ---------------------------------------------------------------------------
void TestShentieDevice4ConfigCompatibility() {
  const fs::path src_dir = MUON_INSTRUMENT_SOURCE_DIR;
  const fs::path s4_dmap = src_dir / "config" / "shentie_device_4" / "device_map.toml";
  const fs::path s4_topo = src_dir / "config" / "shentie_device_4" / "station_topology.toml";
  MUON_TEST_ASSERT(fs::exists(s4_dmap) && fs::exists(s4_topo));

  muon::hal::DeviceMap dmap;
  std::string err;
  MUON_TEST_ASSERT(muon::hal::LoadDeviceMapFromTomlFile(s4_dmap.string(), dmap, err));
  MUON_TEST_ASSERT(dmap.schema_version == 1);
  MUON_TEST_ASSERT(!dmap.devices.empty());
  MUON_TEST_ASSERT(!dmap.bindings.empty());
  for (const auto& b : dmap.bindings) {
    MUON_TEST_ASSERT(b.backend == "gen1_modbus");
  }

  muon::instrument::StationTopology topo;
  MUON_TEST_ASSERT(muon::instrument::LoadStationTopologyFromTomlFile(s4_topo.string(), topo, err));
  MUON_TEST_ASSERT(topo.machine_id == "shentie-device-4");

  muon::config_service::StationConfigServiceOptions opts{};
  opts.config_dir = (src_dir / "config" / "shentie_device_4").string();
  muon::config_service::StationConfigService svc(opts);
  muon::v1::ValidateStationConfigRequest vreq;
  muon::v1::ValidateStationConfigResponse vresp;
  svc.ValidateStationConfig(vreq, vresp);
  MUON_TEST_ASSERT(vresp.valid());
}

}  // namespace

int main() {
  TestP01FailClosedHardwareLiveness();
  TestPsbDomainBackendsAndSharedBoardSession();
  TestDynamicCotsDomainBackendPlugin();
  TestP02TopologySelectiveSpawnAndExtraDomainPreemption();
  TestP03ConfigServicePreservesDeviceExtrasAndValidatesV2();
  TestShentieDevice4ConfigCompatibility();
  std::cout << "[PASS] domain_backends_test (ADR-030, P0-1..3, PsbDomainBackend, .so plugin)\n";
  return 0;
}
