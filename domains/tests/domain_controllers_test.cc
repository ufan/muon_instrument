#include "muon/backbone/backbone.hh"
#include "muon/domains/controllers.hh"
#include "muon/domains/domain_common.hh"
#include "muon/domains/domain_server.hh"
#include "muon/domains/gen1_modbus_adapters.hh"
#include "muon/hal/mbusd_server.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/env.pb.h"
#include "muon/v1/gas.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/lv.pb.h"
#include "muon/v1/pose.pb.h"
#include "muon/v1/vibration.pb.h"

#include <unistd.h>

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
#include <cstring>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <nlohmann/json.hpp>

namespace {

using Json = nlohmann::json;

muon::backbone::ControlCallOptions DefaultRpcOpts() {
  muon::backbone::ControlCallOptions opts;
  opts.timeout = std::chrono::milliseconds(1500);
  return opts;
}

// Covers requirement: instrument:FR-DOM-001 (LvController protected rails ipc & comms)
void TestFrDom001LvProtectedRails() {
  muon::domains::LvController lv;
  MUON_TEST_ASSERT(lv.rails().size() == 10U);
  MUON_TEST_ASSERT(lv.FindRail("ipc")->protected_on);
  MUON_TEST_ASSERT(lv.FindRail("comms")->protected_on);
  MUON_TEST_ASSERT(lv.FindRail("ipc")->enabled);
  MUON_TEST_ASSERT(lv.FindRail("comms")->enabled);

  std::string err_code;
  std::string err_msg;
  MUON_TEST_ASSERT(!lv.SetRail("ipc", false, err_code, err_msg));
  MUON_TEST_ASSERT(err_code == "PROTECTED_RAIL_IMMUTABLE");
  MUON_TEST_ASSERT(!lv.SetRail("comms", false, err_code, err_msg));
  MUON_TEST_ASSERT(err_code == "PROTECTED_RAIL_IMMUTABLE");

  MUON_TEST_ASSERT(lv.SetRail("daq", true, err_code, err_msg));
  MUON_TEST_ASSERT(lv.SetRail("hv_supply", true, err_code, err_msg));
  MUON_TEST_ASSERT(lv.FindRail("daq")->enabled);

  lv.SafeStandby();
  MUON_TEST_ASSERT(lv.FindRail("ipc")->enabled);
  MUON_TEST_ASSERT(lv.FindRail("comms")->enabled);
  MUON_TEST_ASSERT(!lv.FindRail("daq")->enabled);
  MUON_TEST_ASSERT(!lv.FindRail("hv_supply")->enabled);

  MUON_TEST_ASSERT(lv.SetRail("fec_top", true, err_code, err_msg));
  lv.Abort();
  MUON_TEST_ASSERT(lv.FindRail("ipc")->enabled);
  MUON_TEST_ASSERT(lv.FindRail("comms")->enabled);
  MUON_TEST_ASSERT(!lv.FindRail("fec_top")->enabled);

  const Json j = Json::parse(lv.ToContractJsonString());
  MUON_TEST_ASSERT(j["identity"]["domain"] == "lv");
  MUON_TEST_ASSERT(j["rails"].size() == 10U);
}

// Covers requirement: instrument:FR-DOM-002 (HvController ramp, trip, safe_standby vs abort)
void TestFrDom002HvRampTripStandbyAbort() {
  muon::domains::HvController hv;
  std::string err_code;
  std::string err_msg;

  muon::domains::HvChannelConfigUpdate upd{};
  upd.setpoint_v = 500.0;
  upd.ramp_up_v_per_s = 100.0;
  upd.ramp_down_v_per_s = 50.0;
  upd.current_limit_na = 400.0;
  upd.current_limit_enabled = true;
  MUON_TEST_ASSERT(hv.SetChannel("mesh_top", upd, err_code, err_msg));

  (void)hv.Step(2.0);
  MUON_TEST_ASSERT(hv.FindChannel("mesh_top")->state == "ramping_up");
  MUON_TEST_ASSERT(std::abs(hv.FindChannel("mesh_top")->voltage_v - 200.0) < 1e-6);

  (void)hv.Step(3.0);
  MUON_TEST_ASSERT(hv.FindChannel("mesh_top")->state == "on");
  MUON_TEST_ASSERT(std::abs(hv.FindChannel("mesh_top")->voltage_v - 500.0) < 1e-6);

  // SafeStandby sets setpoint=0 and ramps down smoothly instead of cutting immediately!
  hv.SafeStandby();
  MUON_TEST_ASSERT(hv.FindChannel("mesh_top")->state == "ramping_down");
  MUON_TEST_ASSERT(std::abs(hv.FindChannel("mesh_top")->voltage_v - 500.0) < 1e-6);

  (void)hv.Step(2.0);
  MUON_TEST_ASSERT(hv.FindChannel("mesh_top")->state == "ramping_down");
  MUON_TEST_ASSERT(std::abs(hv.FindChannel("mesh_top")->voltage_v - 400.0) < 1e-6);

  // Abort cuts output to 0 V immediately and latches emergency cut until ClearTrip!
  hv.Abort();
  MUON_TEST_ASSERT(hv.FindChannel("mesh_top")->state == "off");
  MUON_TEST_ASSERT(std::abs(hv.FindChannel("mesh_top")->voltage_v) < 1e-6);
  MUON_TEST_ASSERT(!hv.SetChannel("mesh_top", upd, err_code, err_msg));
  MUON_TEST_ASSERT(err_code == "HV_EMERGENCY_CUT_LATCHED");
  MUON_TEST_ASSERT(hv.ClearTrip("all", err_code, err_msg));

  // Re-ramp and inject over-current trip.
  MUON_TEST_ASSERT(hv.SetChannel("mesh_top", upd, err_code, err_msg));
  (void)hv.Step(5.0);
  MUON_TEST_ASSERT(hv.FindChannel("mesh_top")->state == "on");

  muon::domains::HvPlantInputs trip_in{};
  trip_in.use_measured_current = true;
  trip_in.current_na = {650.0, 0.0, 0.0, 0.0};
  (void)hv.Step(0.1, &trip_in);

  MUON_TEST_ASSERT(hv.FindChannel("mesh_top")->tripped);
  MUON_TEST_ASSERT(hv.FindChannel("mesh_top")->state == "tripped");
  MUON_TEST_ASSERT(hv.health() == muon::domains::DomainHealth::kFault);
  MUON_TEST_ASSERT(!hv.SetChannel("mesh_top", upd, err_code, err_msg));

  MUON_TEST_ASSERT(hv.ClearTrip("mesh_top", err_code, err_msg));
  MUON_TEST_ASSERT(!hv.FindChannel("mesh_top")->tripped);
  MUON_TEST_ASSERT(hv.health() == muon::domains::DomainHealth::kOk);

  // P0-4: autonomous domain-local condensation & extreme overtemperature cutoff inside HvController.
  MUON_TEST_ASSERT(hv.SetChannel("mesh_top", upd, err_code, err_msg));
  (void)hv.Step(5.0);
  MUON_TEST_ASSERT(hv.FindChannel("mesh_top")->state == "on");

  muon::domains::HvPlantInputs humid_in{};
  humid_in.has_local_env = true;
  humid_in.local_temp_c = 28.0;
  humid_in.local_humidity_rh = 92.0;  // Condensation risk -> ramp-down interlock!
  (void)hv.Step(1.0, &humid_in);
  MUON_TEST_ASSERT(hv.local_env_interlocked());
  MUON_TEST_ASSERT(hv.local_env_interlock_reason() == "local_condensation_risk");
  MUON_TEST_ASSERT(hv.FindChannel("mesh_top")->setpoint_v == 0.0);
  MUON_TEST_ASSERT(hv.FindChannel("mesh_top")->voltage_v < 500.0);
  MUON_TEST_ASSERT(hv.health() == muon::domains::DomainHealth::kFault);
  // Cannot re-energize or clear while local env hazard is active!
  MUON_TEST_ASSERT(!hv.SetChannel("mesh_top", upd, err_code, err_msg));
  MUON_TEST_ASSERT(err_code == "HV_LOCAL_ENV_INTERLOCKED");
  MUON_TEST_ASSERT(!hv.ClearTrip("all", err_code, err_msg));
  MUON_TEST_ASSERT(err_code == "HV_LOCAL_ENV_HAZARD_ACTIVE");

  // Extreme overtemp (>= 65 C) performs immediate 0 V cut!
  muon::domains::HvPlantInputs hot_in{};
  hot_in.has_local_env = true;
  hot_in.local_temp_c = 67.0;
  hot_in.local_humidity_rh = 30.0;
  (void)hv.Step(0.1, &hot_in);
  MUON_TEST_ASSERT(hv.local_env_interlock_reason() == "local_extreme_overtemp");
  MUON_TEST_ASSERT(std::abs(hv.FindChannel("mesh_top")->voltage_v) < 1e-6);

  // Recover local environment -> ClearTrip succeeds and HV can be re-enabled.
  muon::domains::HvPlantInputs safe_env{};
  safe_env.has_local_env = true;
  safe_env.local_temp_c = 28.0;
  safe_env.local_humidity_rh = 40.0;
  (void)hv.Step(0.1, &safe_env);
  MUON_TEST_ASSERT(hv.ClearTrip("all", err_code, err_msg));
  MUON_TEST_ASSERT(!hv.local_env_interlocked());
  MUON_TEST_ASSERT(hv.health() == muon::domains::DomainHealth::kOk);
}

// Covers requirement: instrument:FR-DOM-003 (GasController 3s lead/lag, auto_cycle, relief)
void TestFrDom003GasLeadLagAutoCycleOverpressure() {
  muon::domains::GasController gas;
  std::string err_code;
  std::string err_msg;

  MUON_TEST_ASSERT(!gas.mfc_open());
  MUON_TEST_ASSERT(!gas.outlet_valve_open());

  MUON_TEST_ASSERT(gas.SetFlow(40.0, err_code, err_msg));
  MUON_TEST_ASSERT(gas.SetMode("continuous", std::nullopt, std::nullopt, err_code, err_msg));

  // Lead on open: outlet opens FIRST at t=0, MFC stays closed for 3.0 s!
  MUON_TEST_ASSERT(gas.outlet_valve_open());
  MUON_TEST_ASSERT(!gas.mfc_open());

  (void)gas.Step(2.0);
  MUON_TEST_ASSERT(gas.outlet_valve_open());
  MUON_TEST_ASSERT(!gas.mfc_open());

  (void)gas.Step(1.0);
  MUON_TEST_ASSERT(gas.outlet_valve_open());
  MUON_TEST_ASSERT(gas.mfc_open());
  MUON_TEST_ASSERT(std::abs(gas.flow_in_sccm() - 40.0) < 1e-6);

  // Lag on close: MFC closes FIRST at t=0, outlet stays open for 3.0 s!
  MUON_TEST_ASSERT(gas.SetMode("closed", std::nullopt, std::nullopt, err_code, err_msg));
  MUON_TEST_ASSERT(!gas.mfc_open());
  MUON_TEST_ASSERT(gas.outlet_valve_open());

  (void)gas.Step(2.0);
  MUON_TEST_ASSERT(!gas.mfc_open());
  MUON_TEST_ASSERT(gas.outlet_valve_open());

  (void)gas.Step(1.0);
  MUON_TEST_ASSERT(!gas.mfc_open());
  MUON_TEST_ASSERT(!gas.outlet_valve_open());

  // Auto-cycle: 6 s ON (0.1 min), 6 s OFF (0.1 min)
  MUON_TEST_ASSERT(gas.SetMode("auto_cycle", 0.1, 0.1, err_code, err_msg));
  MUON_TEST_ASSERT(gas.outlet_valve_open());
  MUON_TEST_ASSERT(!gas.mfc_open());
  (void)gas.Step(3.0);  // 3s into ON -> MFC opens
  MUON_TEST_ASSERT(gas.mfc_open());
  (void)gas.Step(3.0);  // 6s boundary -> transitions to OFF: MFC closes, outlet lags open
  MUON_TEST_ASSERT(!gas.mfc_open());
  MUON_TEST_ASSERT(gas.outlet_valve_open());
  (void)gas.Step(3.0);  // 3s into OFF -> outlet closes
  MUON_TEST_ASSERT(!gas.outlet_valve_open());

  // 3-tier autonomous over-pressure relief
  muon::domains::GasPlantInputs pin{};
  pin.has_measurements = true;
  pin.flow_in_sccm = 40.0;
  pin.flow_out_sccm = 35.0;

  pin.box_pressure_kpa = 0.65;
  (void)gas.Step(0.1, &pin);
  MUON_TEST_ASSERT(gas.pressure_protection_state() == "warn_high");
  MUON_TEST_ASSERT(gas.health() == muon::domains::DomainHealth::kDegraded);
  MUON_TEST_ASSERT(std::abs(gas.flow_leak_diff_sccm() - 5.0) < 1e-6);

  pin.box_pressure_kpa = 1.25;
  (void)gas.Step(0.1, &pin);
  MUON_TEST_ASSERT(gas.pressure_protection_state() == "relief_valve_forced_open");
  MUON_TEST_ASSERT(gas.outlet_valve_open());

  // Re-open continuous flow, then inject >= 2.0 kPa critical overpressure
  MUON_TEST_ASSERT(gas.SetMode("continuous", std::nullopt, std::nullopt, err_code, err_msg));
  pin.box_pressure_kpa = 0.2;
  (void)gas.Step(3.5, &pin);
  MUON_TEST_ASSERT(gas.mfc_open());

  pin.box_pressure_kpa = 2.1;
  (void)gas.Step(0.1, &pin);
  MUON_TEST_ASSERT(gas.pressure_protection_state() == "inlet_forced_closed");
  MUON_TEST_ASSERT(!gas.mfc_open());
  MUON_TEST_ASSERT(gas.outlet_valve_open());
  MUON_TEST_ASSERT(gas.health() == muon::domains::DomainHealth::kFault);
}

// Covers requirement: instrument:FR-DOM-004 (EnvController internal vs external dewpoint/alarms)
void TestFrDom004EnvInternalVsExternal() {
  muon::domains::EnvController env_in("internal");
  muon::domains::EnvController env_ext("external");

  muon::domains::EnvPlantInputs humid{};
  humid.temperature_c = 28.0;
  humid.humidity_rh = 90.0;  // Dewpoint ~26.2 C -> margin ~1.8 C < 2.0 C, RH > 85%

  env_in.Step(1.0, &humid);
  env_ext.Step(1.0, &humid);

  MUON_TEST_ASSERT(std::abs(env_in.dewpoint_c() - env_ext.dewpoint_c()) < 1e-6);
  MUON_TEST_ASSERT(env_in.temperature_c() - env_in.dewpoint_c() < 2.0);
  MUON_TEST_ASSERT(env_in.health() == muon::domains::DomainHealth::kDegraded);
  MUON_TEST_ASSERT(!env_in.alarms().empty());
  // External tunnel ambient is allowed high RH without box condensation alarm!
  MUON_TEST_ASSERT(env_ext.health() == muon::domains::DomainHealth::kOk);
}

// Covers requirement: instrument:FR-DOM-005 (VibrationController shock detection & latch)
void TestFrDom005VibrationShockLatch() {
  muon::domains::VibrationController vib_in("internal", "vibration/internal", "shentie-device-3",
                                            1.5, 15.0);
  muon::domains::VibrationPlantInputs quiet{};
  quiet.accel_g = {0.01, 0.02, 0.02};
  quiet.vel_mm_s = {3.0, 4.0, 12.0};
  vib_in.Step(1.0, &quiet);
  MUON_TEST_ASSERT(std::abs(vib_in.vel_norm_mm_s() - 13.0) < 1e-6);
  MUON_TEST_ASSERT(!vib_in.shock_detected());

  muon::domains::VibrationPlantInputs shock{};
  shock.accel_g = {0.2, 0.3, 2.0};
  shock.vel_mm_s = {5.0, 5.0, 20.0};
  vib_in.Step(0.1, &shock);
  MUON_TEST_ASSERT(vib_in.shock_detected());
  MUON_TEST_ASSERT(vib_in.health() == muon::domains::DomainHealth::kFault);

  // Remains latched even after vibration returns to quiet!
  vib_in.Step(1.0, &quiet);
  MUON_TEST_ASSERT(vib_in.shock_detected());

  vib_in.AckShock();
  MUON_TEST_ASSERT(!vib_in.shock_detected());
  MUON_TEST_ASSERT(vib_in.health() == muon::domains::DomainHealth::kOk);

  // P1-4: static 1g gravity on a tilted sensor (e.g. device-3 32.4 deg pitch) must be removed
  // from dynamic_rms_g and peak_g, while a real +1.6g dynamic impulse still trips shock!
  muon::domains::VibrationController vib_grav("external", "vibration/external", "shentie-device-3",
                                              1.5, 15.0);
  muon::domains::VibrationPlantInputs tilted_quiet{};
  tilted_quiet.accel_g = {0.534, 0.840, 0.036};  // |a| = 0.996 g static gravity
  tilted_quiet.vel_mm_s = {0.09, 0.06, 0.11};
  for (int i = 0; i < 5; ++i) {
    vib_grav.Step(1.0, &tilted_quiet);
  }
  MUON_TEST_ASSERT(vib_grav.peak_g() < 0.01);
  MUON_TEST_ASSERT(vib_grav.dynamic_rms_g() < 0.01);
  MUON_TEST_ASSERT(!vib_grav.shock_detected());

  muon::domains::VibrationPlantInputs tilted_shock = tilted_quiet;
  tilted_shock.accel_g.z += 1.65;
  vib_grav.Step(0.1, &tilted_shock);
  MUON_TEST_ASSERT(vib_grav.peak_g() > 1.5);
  MUON_TEST_ASSERT(vib_grav.shock_detected());
}

// Covers requirement: instrument:FR-DOM-006 (PoseController guarded tare, auto-latch & tilt shift)
void TestFrDom006PoseGuardedTare() {
  // 1. Explicit configured reference (0, 0) immediately flags a 1.25 deg tilt shift.
  muon::domains::PoseController pose("pose", "shentie-device-3", 0.5);
  pose.SetReferenceAngles(0.0, 0.0);
  muon::domains::PosePlantInputs tilted{};
  tilted.raw_roll_deg = 1.25;
  tilted.raw_pitch_deg = -0.80;
  tilted.raw_yaw_deg = 12.0;

  (void)pose.Step(1.0, &tilted, false);
  MUON_TEST_ASSERT(pose.tilt_shifted());
  MUON_TEST_ASSERT(pose.tare_locked());
  MUON_TEST_ASSERT(pose.health() == muon::domains::DomainHealth::kDegraded);

  std::string err_code;
  std::string err_msg;
  MUON_TEST_ASSERT(!pose.Tare(false, err_code, err_msg));
  MUON_TEST_ASSERT(err_code == "MAINTENANCE_BYPASS_REQUIRED");

  MUON_TEST_ASSERT(pose.Tare(true, err_code, err_msg));
  const auto out = pose.Step(0.0, &tilted, true);
  MUON_TEST_ASSERT(out.trigger_hw_tare);
  MUON_TEST_ASSERT(!pose.tilt_shifted());
  MUON_TEST_ASSERT(std::abs(pose.roll_deg()) < 1e-6);
  MUON_TEST_ASSERT(std::abs(pose.pitch_deg()) < 1e-6);

  // 2. P1-6: without configured reference, a detector mounted at 32.44 deg pitch latches its
  //    reference after a stable window without false-alarming, then alarms on a >0.5 deg shift!
  muon::domains::PoseController mounted("pose", "shentie-device-3", 0.5);
  muon::domains::PosePlantInputs nominal{};
  nominal.raw_roll_deg = 0.68;
  nominal.raw_pitch_deg = 32.44;
  nominal.raw_yaw_deg = -161.4;
  for (int i = 0; i < 3; ++i) {
    (void)mounted.Step(1.0, &nominal, false);
    MUON_TEST_ASSERT(!mounted.tilt_shifted());
  }
  MUON_TEST_ASSERT(mounted.reference_latched());
  MUON_TEST_ASSERT(std::abs(mounted.ref_pitch_deg() - 32.44) < 1e-6);
  MUON_TEST_ASSERT(mounted.health() == muon::domains::DomainHealth::kOk);

  muon::domains::PosePlantInputs shifted = nominal;
  shifted.raw_pitch_deg = 33.20;  // +0.76 deg shift > 0.5 deg
  (void)mounted.Step(1.0, &shifted, false);
  MUON_TEST_ASSERT(mounted.tilt_shifted());
  MUON_TEST_ASSERT(mounted.health() == muon::domains::DomainHealth::kDegraded);
}

// Covers requirement: instrument:FR-DOM-007 (BackboneDomainServer RPC/StateBus + Mbusd E2E)
void TestFrDom007BackboneServerAndModbusE2e() {
  const std::string tmp_dir =
      "/tmp/muon_domains_bb_test_" + std::to_string(static_cast<long>(::getpid()));
  std::filesystem::create_directories(tmp_dir);

  auto sim_bus = std::make_shared<muon::hal::SimModbusBus>(1);
  muon::domains::Gen1HvModbusAdapter::SeedSimInputRegisters(
      *sim_bus, 8U, {520.0, 520.0, 520.0, 850.0}, {10.0, 11.0, 12.0, 5.0});
  muon::domains::Gen1PoseModbusAdapter::SeedSimRegisters(*sim_bus, 7U, 1.4, -0.9, 30.0, 28.5);

  muon::hal::MbusdConfig mb_cfg{};
  mb_cfg.listen_host = "127.0.0.1";
  mb_cfg.listen_port = 0U;
  mb_cfg.upstream_uri = "sim://e2e_bus";
  mb_cfg.command_delay_ms = 1;

  muon::hal::MbusdServer mbusd(mb_cfg, nullptr, sim_bus);
  std::string err;
  MUON_TEST_ASSERT(mbusd.Start(err));
  const std::string mux_uri = "tcp://127.0.0.1:" + std::to_string(mbusd.bound_port());

  muon::backbone::BackboneContext cli_ctx(1);

  // 1. HV Domain Server over MbusdServer + Gen1HvModbusAdapter
  muon::domains::DomainAdaptersBinding hv_bind{};
  hv_bind.hv_modbus = std::make_shared<muon::domains::Gen1HvModbusAdapter>(
      std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 8U);

  muon::domains::DomainServerConfig hv_cfg{};
  hv_cfg.domain_instance = "hv";
  hv_cfg.rpc_endpoint = "ipc://" + tmp_dir + "/hv_rpc.ipc";
  hv_cfg.state_endpoint = "ipc://" + tmp_dir + "/hv_state.ipc";
  hv_cfg.require_lease_for_commands = true;
  auto hv_srv = muon::domains::MakeBackboneDomainServer(hv_cfg, hv_bind);
  MUON_TEST_ASSERT(hv_srv->Start(err));
  MUON_TEST_ASSERT(hv_srv->TickOnce(0.1, err));

  muon::backbone::ControlClient hv_rpc(cli_ctx, hv_srv->rpc_endpoint());
  {
    muon::v1::GetStatusRequest req;
    req.set_request_id("hv-get");
    const auto st_res = hv_rpc.call<muon::v1::GetStatusRequest, muon::v1::HvStatus>(
        "hv", "GetStatus", req, DefaultRpcOpts());
    MUON_TEST_ASSERT(st_res.status.ok);
    MUON_TEST_ASSERT(st_res.reply.identity().domain() == "hv");
    MUON_TEST_ASSERT(st_res.reply.channels_size() == 4);
    MUON_TEST_ASSERT(std::abs(st_res.reply.channels(0).voltage_v() - 520.0) < 0.2);
  }

  // Acquire lease for operator_a via typed ManageLeaseRequest
  std::string lease_a;
  {
    muon::v1::ManageLeaseRequest lreq;
    lreq.set_action(muon::v1::LEASE_ACTION_ACQUIRE);
    lreq.set_holder("operator_a");
    lreq.set_ttl_seconds(60U);
    const auto lres = hv_rpc.call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
        "hv", "ManageLease", lreq, DefaultRpcOpts());
    MUON_TEST_ASSERT(lres.status.ok && lres.reply.ok());
    lease_a = lres.reply.lease().token();
    MUON_TEST_ASSERT(!lease_a.empty());
  }

  // Competing lease acquire rejected with 423!
  {
    muon::v1::ManageLeaseRequest lreq;
    lreq.set_action(muon::v1::LEASE_ACTION_ACQUIRE);
    lreq.set_holder("operator_b");
    lreq.set_ttl_seconds(60U);
    const auto lres = hv_rpc.call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
        "hv", "ManageLease", lreq, DefaultRpcOpts());
    MUON_TEST_ASSERT(!lres.status.ok && lres.status.status == 423);
  }

  // Mutating command without lease_a rejected with 423!
  {
    muon::v1::HvSetChannelRequest creq;
    creq.set_channel_id("mesh_top");
    creq.set_enable(true);
    creq.set_setpoint_v(530.0);
    const auto cres = hv_rpc.call<muon::v1::HvSetChannelRequest, muon::v1::CommandResponse>(
        "hv", "SetChannel", creq, DefaultRpcOpts());
    MUON_TEST_ASSERT(!cres.status.ok && cres.status.status == 423);
  }

  // Mutating command WITH lease_a accepted (and written through MbusdServer to SimModbusBus)!
  {
    muon::v1::HvSetChannelRequest creq;
    creq.set_channel_id("mesh_top");
    creq.set_enable(true);
    creq.set_setpoint_v(530.0);
    creq.set_lease_token(lease_a);
    const auto cres = hv_rpc.call<muon::v1::HvSetChannelRequest, muon::v1::CommandResponse>(
        "hv", "SetChannel", creq, DefaultRpcOpts());
    MUON_TEST_ASSERT(cres.status.ok && cres.reply.accepted());
    MUON_TEST_ASSERT(sim_bus->GetHoldingRegister(8U, 42U) == 5300U);  // 530.0 V * 10
  }

  // Lease-exempt SafetyCommand safe_standby and abort succeed WITHOUT lease even while leased!
  {
    muon::v1::SafetyCommandRequest sreq;
    sreq.set_verb(muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
    sreq.set_issued_by("test");
    sreq.set_reason("test_standby");
    const auto sres = hv_rpc.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
        "hv", "SafetyCommand", sreq, DefaultRpcOpts());
    MUON_TEST_ASSERT(sres.status.ok && sres.reply.accepted());
    MUON_TEST_ASSERT(sim_bus->GetHoldingRegister(8U, 42U) == 0U);

    sreq.set_verb(muon::v1::SAFETY_PREEMPTION_ABORT);
    sreq.set_reason("emergency");
    const auto ares = hv_rpc.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
        "hv", "SafetyCommand", sreq, DefaultRpcOpts());
    MUON_TEST_ASSERT(ares.status.ok && ares.reply.accepted());

    muon::v1::HvClearTripRequest creq;
    creq.set_channel_id("all");
    creq.set_lease_token(lease_a);
    creq.set_reason("clear_after_abort_test");
    const auto clr_res = hv_rpc.call<muon::v1::HvClearTripRequest, muon::v1::CommandResponse>(
        "hv", "ClearTrip", creq, DefaultRpcOpts());
    MUON_TEST_ASSERT(clr_res.status.ok && clr_res.reply.accepted());
  }

  // 2. Pose Domain Server over MbusdServer + Gen1PoseModbusAdapter (guarded tare + StateBus LVC)
  muon::domains::DomainAdaptersBinding pose_bind{};
  pose_bind.pose_modbus = std::make_shared<muon::domains::Gen1PoseModbusAdapter>(
      std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 7U);

  muon::domains::DomainServerConfig pose_cfg{};
  pose_cfg.domain_instance = "pose";
  pose_cfg.rpc_endpoint = "ipc://" + tmp_dir + "/pose_rpc.ipc";
  pose_cfg.state_endpoint = "ipc://" + tmp_dir + "/pose_state.ipc";
  pose_cfg.require_lease_for_commands = false;
  auto pose_srv = muon::domains::MakeBackboneDomainServer(pose_cfg, pose_bind);
  MUON_TEST_ASSERT(pose_srv->Start(err));
  MUON_TEST_ASSERT(pose_srv->TickOnce(0.1, err));

  muon::backbone::ControlClient pose_rpc(cli_ctx, pose_srv->rpc_endpoint());

  // Tare rejected without active maintenance bypass!
  {
    muon::v1::PoseTareRequest treq;
    treq.set_issued_by("test");
    const auto tres = pose_rpc.call<muon::v1::PoseTareRequest, muon::v1::CommandResponse>(
        "pose", "Tare", treq, DefaultRpcOpts());
    MUON_TEST_ASSERT(!tres.status.ok && tres.status.status == 409);
    MUON_TEST_ASSERT(tres.status.error_code == "MAINTENANCE_BYPASS_REQUIRED");
  }

  // Activate TTL maintenance bypass, then Tare succeeds and writes 0xB588 unlock to unit 7!
  {
    muon::v1::SetBypassRequest breq;
    breq.set_enable(true);
    breq.set_ttl_seconds(120U);
    breq.set_reason("re-leveling frame");
    breq.set_issued_by("test");
    const auto bres = pose_rpc.call<muon::v1::SetBypassRequest, muon::v1::SetBypassResponse>(
        "pose", "SetBypass", breq, DefaultRpcOpts());
    MUON_TEST_ASSERT(bres.status.ok && bres.reply.ok() && bres.reply.bypass().active());

    muon::v1::PoseTareRequest treq;
    treq.set_issued_by("test");
    const auto tres = pose_rpc.call<muon::v1::PoseTareRequest, muon::v1::CommandResponse>(
        "pose", "Tare", treq, DefaultRpcOpts());
    MUON_TEST_ASSERT(tres.status.ok && tres.reply.accepted());
    MUON_TEST_ASSERT(sim_bus->GetHoldingRegister(7U, 0x69U) == 0xB588U);
  }

  // Verify StateBus XPUB LVC replays PoseStatus immediately on subscription!
  {
    std::atomic<bool> got_pose_lvc{false};
    muon::backbone::StateSubscriber sub(cli_ctx, pose_srv->state_endpoint());
    sub.subscribe("state/domain/pose/status");
    sub.set_handler([&](std::string_view topic, std::string_view payload) {
      if (topic == "state/domain/pose/status") {
        muon::v1::PoseStatus ps;
        if (muon::backbone::StateSubscriber::parse_proto(payload, ps) && ps.identity().domain() == "pose") {
          got_pose_lvc.store(true, std::memory_order_release);
        }
      }
    });
    sub.start();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1500);
    while (!got_pose_lvc.load(std::memory_order_acquire) &&
           std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(15));
    }
    sub.stop();
    MUON_TEST_ASSERT(got_pose_lvc.load());
  }

  // Verify Pose domain replay preserves historical observed_at.utc_ns across status & bypass!
  {
    muon::hal::HistoricalStationFrame hf{};
    hf.event_time_utc_ns = 1781409600000000000ULL;
    hf.pose_roll_deg = 0.68;
    hf.pose_pitch_deg = 32.44;
    hf.pose_yaw_deg = -161.4;
    auto cursor = std::make_shared<muon::hal::TraceReplayCursor>(
        std::vector<muon::hal::HistoricalStationFrame>{hf}, 1.0);
    muon::domains::DomainAdaptersBinding rp_bind{};
    rp_bind.trace_cursor = cursor;
    muon::domains::DomainServerConfig rp_cfg{};
    rp_cfg.domain_instance = "pose";
    rp_cfg.rpc_endpoint = "ipc://" + tmp_dir + "/pose_rp_rpc.ipc";
    rp_cfg.state_endpoint = "ipc://" + tmp_dir + "/pose_rp_state.ipc";
    rp_cfg.require_lease_for_commands = false;
    auto rp_srv = muon::domains::MakeBackboneDomainServer(rp_cfg, rp_bind);
    MUON_TEST_ASSERT(rp_srv->Start(err));
    MUON_TEST_ASSERT(rp_srv->TickOnce(0.1, err));

    muon::backbone::ControlClient rp_rpc(cli_ctx, rp_srv->rpc_endpoint());
    muon::v1::GetStatusRequest qreq;
    qreq.set_request_id("pose-rp-get");
    const auto r1 = rp_rpc.call<muon::v1::GetStatusRequest, muon::v1::PoseStatus>(
        "pose", "GetStatus", qreq, DefaultRpcOpts());
    MUON_TEST_ASSERT(r1.status.ok);
    MUON_TEST_ASSERT(r1.reply.attitude().observed_at().utc_ns() == 1781409600000000000ULL);
    MUON_TEST_ASSERT(!r1.reply.attitude().tilt_shifted());
    MUON_TEST_ASSERT(r1.reply.identity().git_sha() != "0000000");
    MUON_TEST_ASSERT(!r1.reply.identity().git_sha().empty());

    // Activating bypass on Pose MUST NOT overwrite observed_at.utc_ns with wall clock!
    muon::v1::SetBypassRequest breq;
    breq.set_enable(true);
    breq.set_ttl_seconds(30U);
    breq.set_reason("pose bypass check");
    const auto bp_r = rp_rpc.call<muon::v1::SetBypassRequest, muon::v1::SetBypassResponse>(
        "pose", "SetBypass", breq, DefaultRpcOpts());
    MUON_TEST_ASSERT(bp_r.status.ok && bp_r.reply.ok());

    const auto r2 = rp_rpc.call<muon::v1::GetStatusRequest, muon::v1::PoseStatus>(
        "pose", "GetStatus", qreq, DefaultRpcOpts());
    MUON_TEST_ASSERT(r2.status.ok);
    MUON_TEST_ASSERT(r2.reply.attitude().observed_at().utc_ns() == 1781409600000000000ULL);
    MUON_TEST_ASSERT(!r2.reply.attitude().tare_locked());
    rp_srv->Stop();
  }

  // Verify malformed JSON parameter type returns 400 cleanly; keep all Gen-1 RMW & scaling checks.
  {
    muon::v1::CommandRequest bad_cmd;
    bad_cmd.set_command("set_channel");
    bad_cmd.set_lease_token(lease_a);
    bad_cmd.set_json_params(R"({"channel_id":"mesh_top","setpoint_v":"bad"})");
    const auto bad_type = hv_rpc.call<muon::v1::CommandRequest, muon::v1::CommandResponse>(
        "hv", "Command", bad_cmd, DefaultRpcOpts());
    MUON_TEST_ASSERT(!bad_type.status.ok && bad_type.status.status == 400);

    // TryDecodeFloatAbcd rejects NaN/Inf; HV read-modify-write preserves polarity, ramp time,
    // unknown vendor regs, uses mode-4 current limit, and clears HW switch bit on emergency cut.
    float f_nan = 0.0F;
    MUON_TEST_ASSERT(!muon::domains::TryDecodeFloatAbcd(0x7FC0U, 0x0000U, f_nan));
    MUON_TEST_ASSERT(!muon::domains::TryDecodeFloatAbcd(0x7F80U, 0x0000U, f_nan));
    sim_bus->SetHoldingRegisters(
        8U, 40U, {257U, 1U, 8800U, 500U, 20U, 300U, 10U, 0U, 0U, 20000U, 4U, 0U, 30000U, 0x1234U});
    muon::domains::Gen1HvModbusAdapter hv_rmw_ad(
        std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 8U);
    muon::domains::HvPlantOutputs adopted_hv{};
    MUON_TEST_ASSERT(hv_rmw_ad.PollInitialConfig(adopted_hv, err));
    MUON_TEST_ASSERT(adopted_hv.power_enable[0] == true);
    MUON_TEST_ASSERT(std::abs(adopted_hv.setpoint_v[0] - 880.0) < 1e-6);
    MUON_TEST_ASSERT(std::abs(adopted_hv.ramp_up_v_per_s[0] - 25.0) < 1e-6);
    MUON_TEST_ASSERT(std::abs(adopted_hv.current_limit_na[0] - 3000.0) < 1e-6);

    muon::domains::HvPlantOutputs hv_out = adopted_hv;
    hv_out.setpoint_v[0] = 850.0;
    hv_out.current_limit_na[0] = 10000.0;  // 100000 (0.1 nA) > 65535 -> tests 32-bit split!
    MUON_TEST_ASSERT(hv_rmw_ad.ApplyOutputs(hv_out, err));
    MUON_TEST_ASSERT(sim_bus->GetHoldingRegister(8U, 40U) == 257U);     // preserved negative polarity + HW ON
    MUON_TEST_ASSERT(sim_bus->GetHoldingRegister(8U, 44U) == 20U);      // preserved up_t = 2.0s
    MUON_TEST_ASSERT(sim_bus->GetHoldingRegister(8U, 49U) == 20000U);   // preserved voltage limit
    MUON_TEST_ASSERT(sim_bus->GetHoldingRegister(8U, 50U) == 4U);       // mode 4 = HW cut on overcurrent
    MUON_TEST_ASSERT(sim_bus->GetHoldingRegister(8U, 51U) == 1U);       // 100000 >> 16
    MUON_TEST_ASSERT(sim_bus->GetHoldingRegister(8U, 52U) == 34464U);   // 100000 & 0xFFFF
    MUON_TEST_ASSERT(sim_bus->GetHoldingRegister(8U, 53U) == 0x1234U);  // preserved unknown reg 13

    hv_out.emergency_zero_cut = true;
    hv_out.power_enable[0] = false;
    hv_out.setpoint_v[0] = 0.0;
    MUON_TEST_ASSERT(hv_rmw_ad.ApplyOutputs(hv_out, err));
    MUON_TEST_ASSERT(sim_bus->GetHoldingRegister(8U, 40U) == 256U);  // HW switch cleared, polarity kept!
    MUON_TEST_ASSERT(sim_bus->GetHoldingRegister(8U, 41U) == 0U);    // SW switch cleared!

    // Read-only commissioning mode polls telemetry, adopts hardware state, never writes outputs,
    // and rejects mutating commands with 409 READ_ONLY_MODE.
    {
      sim_bus->SetHoldingRegisters(
          8U, 40U, {1U, 1U, 8800U, 500U, 20U, 300U, 10U, 0U, 0U, 20000U, 4U, 0U, 30000U, 0U});
      muon::domains::DomainAdaptersBinding ro_bind{};
      ro_bind.hv_modbus = std::make_shared<muon::domains::Gen1HvModbusAdapter>(
          std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 8U);
      muon::domains::DomainServerConfig ro_cfg{};
      ro_cfg.domain_instance = "hv";
      ro_cfg.rpc_endpoint = "ipc://" + tmp_dir + "/hv_ro_rpc.ipc";
      ro_cfg.state_endpoint = "ipc://" + tmp_dir + "/hv_ro_state.ipc";
      ro_cfg.read_only = true;
      auto ro_srv = muon::domains::MakeBackboneDomainServer(ro_cfg, ro_bind);
      MUON_TEST_ASSERT(ro_srv->Start(err));
      MUON_TEST_ASSERT(ro_srv->TickOnce(0.1, err));

      muon::backbone::ControlClient ro_rpc(cli_ctx, ro_srv->rpc_endpoint());
      muon::v1::GetStatusRequest qreq;
      qreq.set_request_id("hv-ro-get");
      const auto ro_st = ro_rpc.call<muon::v1::GetStatusRequest, muon::v1::HvStatus>(
          "hv", "GetStatus", qreq, DefaultRpcOpts());
      MUON_TEST_ASSERT(ro_st.status.ok);
      MUON_TEST_ASSERT(std::abs(ro_st.reply.channels(0).setpoint_v() - 880.0) < 0.1);

      muon::domains::HvController hv_plateau;
      muon::domains::HvPlantOutputs plateau_cfg{};
      plateau_cfg.power_enable = {true, true, true, true};
      plateau_cfg.setpoint_v = {880.0, 890.0, 880.0, 985.0};
      hv_plateau.AdoptHardwareConfig(plateau_cfg);
      muon::domains::HvPlantInputs plateau_in{};
      plateau_in.use_measured_voltage = true;
      plateau_in.use_measured_current = true;
      plateau_in.voltage_v = {879.0, 888.9, 877.9, 984.0};
      plateau_in.current_na = {5.9, -2.3, 2.4, -3.1};
      (void)hv_plateau.Step(0.5, &plateau_in);
      for (const auto& ch : hv_plateau.channels()) {
        MUON_TEST_ASSERT(ch.state == "on");
      }
      MUON_TEST_ASSERT(hv_plateau.state_summary() == "on");

      muon::v1::SafetyCommandRequest abreq;
      abreq.set_verb(muon::v1::SAFETY_PREEMPTION_ABORT);
      abreq.set_reason("read_only_guard_check");
      const auto ro_cmd = ro_rpc.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
          "hv", "SafetyCommand", abreq, DefaultRpcOpts());
      MUON_TEST_ASSERT(!ro_cmd.status.ok && ro_cmd.status.status == 409);
      MUON_TEST_ASSERT(ro_cmd.status.error_code == "READ_ONLY_MODE");
      MUON_TEST_ASSERT(sim_bus->GetHoldingRegister(8U, 42U) == 8800U);  // hardware untouched!
      ro_srv->Stop();
    }

    // Gas adapter flags < 3.5 mA pressure loop fault as degraded without dropping live flow,
    // and applies Ar/CO2 flow_out_gas_factor = 0.63.
    {
      muon::domains::Gen1GasModbusAdapter::SeedSimRegisters(
          *sim_bus, 4U, *sim_bus, 10U, 15.0, 15.0, 9.45, 1000.0, 0.0, true, true);
      sim_bus->SetInputRegisters(10U, 2U, {0U, 0U});
      muon::domains::Gen1GasModbusAdapter gas_ad(
          std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 4U,
          std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 10U,
          0.63);
      muon::domains::GasPlantInputs gpin{};
      MUON_TEST_ASSERT(gas_ad.PollInputs(gpin, err));
      MUON_TEST_ASSERT(gpin.pressure_sensor_fault == true);
      MUON_TEST_ASSERT(gpin.has_actuator_feedback == true);
      MUON_TEST_ASSERT(gpin.hw_mfc_open == true);
      MUON_TEST_ASSERT(gpin.hw_outlet_valve_open == true);
      MUON_TEST_ASSERT(std::abs(gpin.flow_in_sccm - 15.0) < 0.05);
      MUON_TEST_ASSERT(std::abs(gpin.flow_out_sccm - 15.0) < 0.1);  // 9.45 / 0.63 = 15.0 sccm
      muon::domains::GasController gctrl;
      gctrl.AdoptHardwareState(gpin);
      (void)gctrl.Step(0.1, &gpin);
      MUON_TEST_ASSERT(gctrl.mode() == "continuous");
      MUON_TEST_ASSERT(gctrl.health() == muon::domains::DomainHealth::kDegraded);
      MUON_TEST_ASSERT(!gctrl.alarms().empty() && gctrl.alarms()[0].code == "GAS_PRESSURE_SENSOR_FAULT");
    }

    // Live HV local env interlock via direct hv_local_env_modbus adapter.
    {
      muon::domains::Gen1EnvModbusAdapter::SeedSimTh10sbRegisters(*sim_bus, 5U, 70.0, 40.0);
      muon::domains::DomainAdaptersBinding hv_env_bind{};
      hv_env_bind.hv_modbus = std::make_shared<muon::domains::Gen1HvModbusAdapter>(
          std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 8U);
      hv_env_bind.hv_local_env_modbus = std::make_shared<muon::domains::Gen1EnvModbusAdapter>(
          std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 5U,
          "th10sb");
      muon::domains::DomainServerConfig hv_env_cfg{};
      hv_env_cfg.domain_instance = "hv";
      hv_env_cfg.rpc_endpoint = "ipc://" + tmp_dir + "/hv_env_rpc.ipc";
      hv_env_cfg.state_endpoint = "ipc://" + tmp_dir + "/hv_env_state.ipc";
      hv_env_cfg.require_lease_for_commands = false;
      auto hv_env_srv = muon::domains::MakeBackboneDomainServer(hv_env_cfg, hv_env_bind);
      MUON_TEST_ASSERT(hv_env_srv->Start(err));
      MUON_TEST_ASSERT(hv_env_srv->TickOnce(0.1, err));

      muon::backbone::ControlClient hv_env_rpc(cli_ctx, hv_env_srv->rpc_endpoint());
      muon::v1::GetStatusRequest qreq;
      qreq.set_request_id("hv-env-get");
      const auto hst = hv_env_rpc.call<muon::v1::GetStatusRequest, muon::v1::HvStatus>(
          "hv", "GetStatus", qreq, DefaultRpcOpts());
      MUON_TEST_ASSERT(hst.status.ok);
      MUON_TEST_ASSERT(hst.reply.health() == muon::v1::HEALTH_FAULT);
      bool saw_extreme_overtemp = false;
      for (const auto& al : hst.reply.alarms()) {
        if (al.code() == "HV_LOCAL_EXTREME_OVERTEMP" || al.code() == "HV_LOCAL_ENV_INTERLOCK") {
          saw_extreme_overtemp = true;
        }
      }
      MUON_TEST_ASSERT(saw_extreme_overtemp);
      hv_env_srv->Stop();
    }
  }

  // Consolidated StationDomainBundle over pure inproc:// BackboneContext(0)!
  {
    muon::backbone::BackboneContext inproc_ctx(0);
    muon::domains::StationDomainBundle bundle(&inproc_ctx);
    MUON_TEST_ASSERT(bundle.StartAll("shentie-device-3", false, nullptr, nullptr, nullptr, &err,
                           "inproc://test/domains/rpc", "inproc://test/domains/state", false,
                           true));
    MUON_TEST_ASSERT(bundle.DomainInstances().size() == 8U);
    muon::backbone::ControlClient bundle_rpc(inproc_ctx, bundle.rpc_endpoint());
    muon::v1::GetStatusRequest qreq;
    qreq.set_request_id("bundle-get");
    const auto gas_st = bundle_rpc.call<muon::v1::GetStatusRequest, muon::v1::GasStatus>(
        "gas", "GetStatus", qreq, DefaultRpcOpts());
    MUON_TEST_ASSERT(gas_st.status.ok && gas_st.reply.identity().domain() == "gas");
    const auto env_ext_st = bundle_rpc.call<muon::v1::GetStatusRequest, muon::v1::EnvStatus>(
        "env/external", "GetStatus", qreq, DefaultRpcOpts());
    MUON_TEST_ASSERT(env_ext_st.status.ok && env_ext_st.reply.zone() == "external");

    // Verify Gas zero-flow ambiguity fix (mode + explicit flow_set_sccm=0.0) & SetFlow/StopFlow!
    {
      muon::v1::GasCommandRequest gcmd;
      gcmd.set_mode(muon::v1::GAS_MODE_CONTINUOUS);
      gcmd.set_flow_set_sccm(0.0);
      const auto gr = bundle_rpc.call<muon::v1::GasCommandRequest, muon::v1::CommandResponse>(
          "gas", "Command", gcmd, DefaultRpcOpts());
      MUON_TEST_ASSERT(gr.status.ok && gr.reply.accepted());
      const auto gs1 = bundle_rpc.call<muon::v1::GetStatusRequest, muon::v1::GasStatus>(
          "gas", "GetStatus", qreq, DefaultRpcOpts());
      MUON_TEST_ASSERT(gs1.status.ok && gs1.reply.mode() == muon::v1::GAS_MODE_CONTINUOUS);
      MUON_TEST_ASSERT(std::abs(gs1.reply.flow_set_sccm() - 0.0) < 1e-6);

      muon::v1::GasSetFlowRequest sfr;
      sfr.set_flow_set_sccm(25.0);
      const auto sf = bundle_rpc.call<muon::v1::GasSetFlowRequest, muon::v1::CommandResponse>(
          "gas", "SetFlow", sfr, DefaultRpcOpts());
      MUON_TEST_ASSERT(sf.status.ok && sf.reply.accepted());

      muon::v1::GasStopFlowRequest stopr;
      stopr.set_reason("test_stop_flow");
      const auto stf = bundle_rpc.call<muon::v1::GasStopFlowRequest, muon::v1::CommandResponse>(
          "gas", "StopFlow", stopr, DefaultRpcOpts());
      MUON_TEST_ASSERT(stf.status.ok && stf.reply.accepted());
    }
    bundle.StopAll();
    inproc_ctx.shutdown();
  }

  // Verify Gen1EnvModbusAdapter::SeedSimFloat100Registers round-trips over Modbus-TCP.
  {
    muon::domains::Gen1EnvModbusAdapter::SeedSimFloat100Registers(*sim_bus, 6U, -4.25, 67.5);
    muon::domains::Gen1EnvModbusAdapter env_float_ad(
        std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 6U,
        "gen1_env_float100");
    muon::domains::EnvPlantInputs epin{};
    MUON_TEST_ASSERT(env_float_ad.PollInputs(epin, err));
    MUON_TEST_ASSERT(std::abs(epin.temperature_c - (-4.25)) < 1e-4);
    MUON_TEST_ASSERT(std::abs(epin.humidity_rh - 67.5) < 1e-4);
  }

  // Verify Gen1VibrationModbusAdapter applies 0.01 mm/s velocity scaling.
  {
    muon::hal::VibrationSnapshot vs{};
    vs.accel_g = {0.01, 0.02, 0.98};
    vs.vel_mm_s = {1.95, 1.83, 3.00};
    muon::domains::Gen1VibrationModbusAdapter::SeedSimRegisters(*sim_bus, 9U, vs, 0.01);
    MUON_TEST_ASSERT(sim_bus->GetHoldingRegister(9U, 0x3AU) == 195U);
    muon::domains::Gen1VibrationModbusAdapter vib_ad(
        std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 9U,
        0.01);
    muon::domains::VibrationPlantInputs vpin{};
    MUON_TEST_ASSERT(vib_ad.PollInputs(vpin, err));
    MUON_TEST_ASSERT(std::abs(vpin.vel_mm_s.x - 1.95) < 1e-6);
    MUON_TEST_ASSERT(std::abs(vpin.vel_mm_s.z - 3.00) < 1e-6);
  }

  pose_srv->Stop();
  hv_srv->Stop();
  cli_ctx.shutdown();
  mbusd.Stop();
  std::filesystem::remove_all(tmp_dir);
}

void TestM4LeaseForceReclaimAndBreakGlassSecurity() {
  const std::string tmp_dir =
      "/tmp/muon_dom_m4_sec_" + std::to_string(static_cast<long>(::getpid()));
  std::filesystem::remove_all(tmp_dir);
  std::filesystem::create_directories(tmp_dir);

  muon::domains::DomainServerConfig hv_cfg{};
  hv_cfg.domain_instance = "hv";
  hv_cfg.rpc_endpoint = "ipc://" + tmp_dir + "/hv_rpc.ipc";
  hv_cfg.state_endpoint = "ipc://" + tmp_dir + "/hv_state.ipc";
  hv_cfg.require_lease_for_commands = true;
  auto hv_srv = muon::domains::MakeBackboneDomainServer(hv_cfg);
  std::string err;
  MUON_TEST_ASSERT(hv_srv->Start(err));
  MUON_TEST_ASSERT(hv_srv->TickOnce(0.1, err));

  muon::backbone::BackboneContext ctx(1);
  muon::backbone::ControlClient ipc_rpc(ctx, hv_cfg.rpc_endpoint);

  // Core service acquires lease.
  std::string core_tok;
  {
    muon::v1::ManageLeaseRequest lreq;
    lreq.set_action(muon::v1::LEASE_ACTION_ACQUIRE);
    lreq.set_holder("instrument_core");
    lreq.set_ttl_seconds(60U);
    muon::backbone::ControlCallOptions ropts{};
    ropts.role = "service";
    ropts.principal = "instrument_core";
    const auto r = ipc_rpc.call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
        "hv", "ManageLease", lreq, ropts);
    MUON_TEST_ASSERT(r.status.ok && r.reply.ok());
    core_tok = r.reply.lease().token();
  }

  // Ordinary operator CANNOT FORCE_RECLAIM.
  {
    muon::v1::ManageLeaseRequest lreq;
    lreq.set_action(muon::v1::LEASE_ACTION_FORCE_RECLAIM);
    lreq.set_holder("rogue-op");
    lreq.set_ttl_seconds(60U);
    muon::backbone::ControlCallOptions ropts{};
    ropts.role = "operator";
    ropts.principal = "alice";
    ropts.auth_source = "gateway";
    const auto r = ipc_rpc.call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
        "hv", "ManageLease", lreq, ropts);
    MUON_TEST_ASSERT(!r.status.ok && r.status.status == 403);
  }

  // Gateway CANNOT spoof local break-glass over tcp:// (backbone scrubs auth_source -> tcp_unverified,
  // so domain rejects unleased command with 423)!
  muon::domains::DomainServerConfig tcp_cfg{};
  tcp_cfg.domain_instance = "lv";
  tcp_cfg.rpc_endpoint = "tcp://127.0.0.1:24689";
  tcp_cfg.state_endpoint = "inproc://muon/test_lv_m4_state";
  tcp_cfg.require_lease_for_commands = true;
  auto lv_srv = muon::domains::MakeBackboneDomainServer(tcp_cfg);
  MUON_TEST_ASSERT(lv_srv->Start(err));
  muon::backbone::ControlClient tcp_rpc(ctx, tcp_cfg.rpc_endpoint);
  {
    muon::v1::LvAllOffRequest req;
    req.set_reason("spoof_tcp");
    muon::backbone::ControlCallOptions ropts{};
    ropts.auth_source = "local_break_glass";
    ropts.role = "break_glass";
    const auto r = tcp_rpc.call<muon::v1::LvAllOffRequest, muon::v1::CommandResponse>(
        "lv", "AllOff", req, ropts);
    MUON_TEST_ASSERT(!r.status.ok && r.status.status == 423);  // scrubbed to tcp_unverified -> lease required
  }

  // Genuine local ipc:// SO_PEERCRED break-glass succeeds even while core holds lease, and marks holder break_glass:<user>!
  {
    muon::v1::HvRampAllOffRequest req;
    req.set_reason("local_emergency");
    muon::backbone::ControlCallOptions ropts{};
    ropts.auth_source = "local_break_glass";
    ropts.role = "break_glass";
    const auto r = ipc_rpc.call<muon::v1::HvRampAllOffRequest, muon::v1::CommandResponse>(
        "hv", "RampAllOff", req, ropts);
    MUON_TEST_ASSERT(r.status.ok && r.reply.accepted());

    muon::v1::ManageLeaseRequest greq;
    greq.set_action(muon::v1::LEASE_ACTION_GET);
    const auto gr = ipc_rpc.call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
        "hv", "ManageLease", greq, DefaultRpcOpts());
    MUON_TEST_ASSERT(gr.status.ok && gr.reply.lease().token().empty());
    MUON_TEST_ASSERT(gr.reply.lease().holder().rfind("break_glass:", 0U) == 0U);
  }

  tcp_rpc.stop();
  ipc_rpc.stop();
  lv_srv->Stop();
  hv_srv->Stop();
  ctx.shutdown();
  std::filesystem::remove_all(tmp_dir);
}

}  // namespace

int main() {
  TestFrDom001LvProtectedRails();
  TestFrDom002HvRampTripStandbyAbort();
  TestFrDom003GasLeadLagAutoCycleOverpressure();
  TestFrDom004EnvInternalVsExternal();
  TestFrDom005VibrationShockLatch();
  TestFrDom006PoseGuardedTare();
  TestFrDom007BackboneServerAndModbusE2e();
  TestM4LeaseForceReclaimAndBreakGlassSecurity();
  std::cout << "All domain controllers & Backbone/Modbus E2E tests passed.\n";
  return 0;
}
