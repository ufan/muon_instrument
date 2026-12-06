#include "muon/domains/controllers.hh"
#include "muon/domains/domain_common.hh"
#include "muon/domains/domain_server.hh"
#include "muon/domains/gen1_modbus_adapters.hh"
#include "muon/hal/mbusd_server.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/instrument/http_client.hh"

#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cassert>
#include <chrono>
#include <cmath>
#include <cstring>
#include <iostream>
#include <map>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace {

using Json = nlohmann::json;

struct RawHttpResponse {
  int status{0};
  std::string body;
};

int ConnectLoopback(std::uint16_t port) {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  assert(fd >= 0);
  sockaddr_in sin{};
  sin.sin_family = AF_INET;
  sin.sin_port = htons(port);
  ::inet_pton(AF_INET, "127.0.0.1", &sin.sin_addr);
  const int rc = ::connect(fd, reinterpret_cast<sockaddr*>(&sin), sizeof(sin));
  assert(rc == 0);
  return fd;
}

RawHttpResponse DoLocalHttp(std::uint16_t port,
                            const std::string& method,
                            const std::string& path,
                            const std::string& body = "",
                            const std::string& lease_id = "",
                            const std::string& auth_token = "") {
  std::map<std::string, std::string> hdrs;
  if (!lease_id.empty()) {
    hdrs["X-Muon-Lease-Id"] = lease_id;
  }
  const auto r = muon::instrument::HttpRequestSync(
      "http://127.0.0.1:" + std::to_string(port), method, path, body, hdrs, 2000, 4000, auth_token,
      "domain_controllers_test");
  assert(r.error.empty());
  RawHttpResponse resp{};
  resp.status = r.status_code;
  resp.body = r.body;
  return resp;
}

// Covers requirement: instrument:FR-DOM-001 (LvController protected rails ipc & comms)
void TestFrDom001LvProtectedRails() {
  muon::domains::LvController lv;
  assert(lv.rails().size() == 10U);
  assert(lv.FindRail("ipc")->protected_on);
  assert(lv.FindRail("comms")->protected_on);
  assert(lv.FindRail("ipc")->enabled);
  assert(lv.FindRail("comms")->enabled);

  std::string err_code;
  std::string err_msg;
  assert(!lv.SetRail("ipc", false, err_code, err_msg));
  assert(err_code == "PROTECTED_RAIL_IMMUTABLE");
  assert(!lv.SetRail("comms", false, err_code, err_msg));
  assert(err_code == "PROTECTED_RAIL_IMMUTABLE");

  assert(lv.SetRail("daq", true, err_code, err_msg));
  assert(lv.SetRail("hv_supply", true, err_code, err_msg));
  assert(lv.FindRail("daq")->enabled);

  lv.SafeStandby();
  assert(lv.FindRail("ipc")->enabled);
  assert(lv.FindRail("comms")->enabled);
  assert(!lv.FindRail("daq")->enabled);
  assert(!lv.FindRail("hv_supply")->enabled);

  assert(lv.SetRail("fec_top", true, err_code, err_msg));
  lv.Abort();
  assert(lv.FindRail("ipc")->enabled);
  assert(lv.FindRail("comms")->enabled);
  assert(!lv.FindRail("fec_top")->enabled);

  const Json j = Json::parse(lv.ToContractJsonString());
  assert(j["identity"]["domain"] == "lv");
  assert(j["rails"].size() == 10U);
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
  assert(hv.SetChannel("mesh_top", upd, err_code, err_msg));

  (void)hv.Step(2.0);
  assert(hv.FindChannel("mesh_top")->state == "ramping_up");
  assert(std::abs(hv.FindChannel("mesh_top")->voltage_v - 200.0) < 1e-6);

  (void)hv.Step(3.0);
  assert(hv.FindChannel("mesh_top")->state == "on");
  assert(std::abs(hv.FindChannel("mesh_top")->voltage_v - 500.0) < 1e-6);

  // SafeStandby sets setpoint=0 and ramps down smoothly instead of cutting immediately!
  hv.SafeStandby();
  assert(hv.FindChannel("mesh_top")->state == "ramping_down");
  assert(std::abs(hv.FindChannel("mesh_top")->voltage_v - 500.0) < 1e-6);

  (void)hv.Step(2.0);
  assert(hv.FindChannel("mesh_top")->state == "ramping_down");
  assert(std::abs(hv.FindChannel("mesh_top")->voltage_v - 400.0) < 1e-6);

  // Abort cuts output to 0 V immediately and latches emergency cut until ClearTrip!
  hv.Abort();
  assert(hv.FindChannel("mesh_top")->state == "off");
  assert(std::abs(hv.FindChannel("mesh_top")->voltage_v) < 1e-6);
  assert(!hv.SetChannel("mesh_top", upd, err_code, err_msg));
  assert(err_code == "HV_EMERGENCY_CUT_LATCHED");
  assert(hv.ClearTrip("all", err_code, err_msg));

  // Re-ramp and inject over-current trip.
  assert(hv.SetChannel("mesh_top", upd, err_code, err_msg));
  (void)hv.Step(5.0);
  assert(hv.FindChannel("mesh_top")->state == "on");

  muon::domains::HvPlantInputs trip_in{};
  trip_in.use_measured_current = true;
  trip_in.current_na = {650.0, 0.0, 0.0, 0.0};
  (void)hv.Step(0.1, &trip_in);

  assert(hv.FindChannel("mesh_top")->tripped);
  assert(hv.FindChannel("mesh_top")->state == "tripped");
  assert(hv.health() == muon::domains::DomainHealth::kFault);
  assert(!hv.SetChannel("mesh_top", upd, err_code, err_msg));

  assert(hv.ClearTrip("mesh_top", err_code, err_msg));
  assert(!hv.FindChannel("mesh_top")->tripped);
  assert(hv.health() == muon::domains::DomainHealth::kOk);

  // P0-4: autonomous domain-local condensation & extreme overtemperature cutoff inside HvController.
  assert(hv.SetChannel("mesh_top", upd, err_code, err_msg));
  (void)hv.Step(5.0);
  assert(hv.FindChannel("mesh_top")->state == "on");

  muon::domains::HvPlantInputs humid_in{};
  humid_in.has_local_env = true;
  humid_in.local_temp_c = 28.0;
  humid_in.local_humidity_rh = 92.0;  // Condensation risk -> ramp-down interlock!
  (void)hv.Step(1.0, &humid_in);
  assert(hv.local_env_interlocked());
  assert(hv.local_env_interlock_reason() == "local_condensation_risk");
  assert(hv.FindChannel("mesh_top")->setpoint_v == 0.0);
  assert(hv.FindChannel("mesh_top")->voltage_v < 500.0);
  assert(hv.health() == muon::domains::DomainHealth::kFault);
  // Cannot re-energize or clear while local env hazard is active!
  assert(!hv.SetChannel("mesh_top", upd, err_code, err_msg));
  assert(err_code == "HV_LOCAL_ENV_INTERLOCKED");
  assert(!hv.ClearTrip("all", err_code, err_msg));
  assert(err_code == "HV_LOCAL_ENV_HAZARD_ACTIVE");

  // Extreme overtemp (>= 65 C) performs immediate 0 V cut!
  muon::domains::HvPlantInputs hot_in{};
  hot_in.has_local_env = true;
  hot_in.local_temp_c = 67.0;
  hot_in.local_humidity_rh = 30.0;
  (void)hv.Step(0.1, &hot_in);
  assert(hv.local_env_interlock_reason() == "local_extreme_overtemp");
  assert(std::abs(hv.FindChannel("mesh_top")->voltage_v) < 1e-6);

  // Recover local environment -> ClearTrip succeeds and HV can be re-enabled.
  muon::domains::HvPlantInputs safe_env{};
  safe_env.has_local_env = true;
  safe_env.local_temp_c = 28.0;
  safe_env.local_humidity_rh = 40.0;
  (void)hv.Step(0.1, &safe_env);
  assert(hv.ClearTrip("all", err_code, err_msg));
  assert(!hv.local_env_interlocked());
  assert(hv.health() == muon::domains::DomainHealth::kOk);
}

// Covers requirement: instrument:FR-DOM-003 (GasController 3s lead/lag, auto_cycle, relief)
void TestFrDom003GasLeadLagAutoCycleOverpressure() {
  muon::domains::GasController gas;
  std::string err_code;
  std::string err_msg;

  assert(!gas.mfc_open());
  assert(!gas.outlet_valve_open());

  assert(gas.SetFlow(40.0, err_code, err_msg));
  assert(gas.SetMode("continuous", std::nullopt, std::nullopt, err_code, err_msg));

  // Lead on open: outlet opens FIRST at t=0, MFC stays closed for 3.0 s!
  assert(gas.outlet_valve_open());
  assert(!gas.mfc_open());

  (void)gas.Step(2.0);
  assert(gas.outlet_valve_open());
  assert(!gas.mfc_open());

  (void)gas.Step(1.0);
  assert(gas.outlet_valve_open());
  assert(gas.mfc_open());
  assert(std::abs(gas.flow_in_sccm() - 40.0) < 1e-6);

  // Lag on close: MFC closes FIRST at t=0, outlet stays open for 3.0 s!
  assert(gas.SetMode("closed", std::nullopt, std::nullopt, err_code, err_msg));
  assert(!gas.mfc_open());
  assert(gas.outlet_valve_open());

  (void)gas.Step(2.0);
  assert(!gas.mfc_open());
  assert(gas.outlet_valve_open());

  (void)gas.Step(1.0);
  assert(!gas.mfc_open());
  assert(!gas.outlet_valve_open());

  // Auto-cycle: 6 s ON (0.1 min), 6 s OFF (0.1 min)
  assert(gas.SetMode("auto_cycle", 0.1, 0.1, err_code, err_msg));
  assert(gas.outlet_valve_open());
  assert(!gas.mfc_open());
  (void)gas.Step(3.0);  // 3s into ON -> MFC opens
  assert(gas.mfc_open());
  (void)gas.Step(3.0);  // 6s boundary -> transitions to OFF: MFC closes, outlet lags open
  assert(!gas.mfc_open());
  assert(gas.outlet_valve_open());
  (void)gas.Step(3.0);  // 3s into OFF -> outlet closes
  assert(!gas.outlet_valve_open());

  // 3-tier autonomous over-pressure relief
  muon::domains::GasPlantInputs pin{};
  pin.has_measurements = true;
  pin.flow_in_sccm = 40.0;
  pin.flow_out_sccm = 35.0;

  pin.box_pressure_kpa = 0.65;
  (void)gas.Step(0.1, &pin);
  assert(gas.pressure_protection_state() == "warn_high");
  assert(gas.health() == muon::domains::DomainHealth::kDegraded);
  assert(std::abs(gas.flow_leak_diff_sccm() - 5.0) < 1e-6);

  pin.box_pressure_kpa = 1.25;
  (void)gas.Step(0.1, &pin);
  assert(gas.pressure_protection_state() == "relief_valve_forced_open");
  assert(gas.outlet_valve_open());

  // Re-open continuous flow, then inject >= 2.0 kPa critical overpressure
  assert(gas.SetMode("continuous", std::nullopt, std::nullopt, err_code, err_msg));
  pin.box_pressure_kpa = 0.2;
  (void)gas.Step(3.5, &pin);
  assert(gas.mfc_open());

  pin.box_pressure_kpa = 2.1;
  (void)gas.Step(0.1, &pin);
  assert(gas.pressure_protection_state() == "inlet_forced_closed");
  assert(!gas.mfc_open());
  assert(gas.outlet_valve_open());
  assert(gas.health() == muon::domains::DomainHealth::kFault);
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

  assert(std::abs(env_in.dewpoint_c() - env_ext.dewpoint_c()) < 1e-6);
  assert(env_in.temperature_c() - env_in.dewpoint_c() < 2.0);
  assert(env_in.health() == muon::domains::DomainHealth::kDegraded);
  assert(!env_in.alarms().empty());
  // External tunnel ambient is allowed high RH without box condensation alarm!
  assert(env_ext.health() == muon::domains::DomainHealth::kOk);
}

// Covers requirement: instrument:FR-DOM-005 (VibrationController shock detection & latch)
void TestFrDom005VibrationShockLatch() {
  muon::domains::VibrationController vib_in("internal", "vibration/internal", "shentie-device-3",
                                            1.5, 15.0);
  muon::domains::VibrationPlantInputs quiet{};
  quiet.accel_g = {0.01, 0.02, 0.02};
  quiet.vel_mm_s = {3.0, 4.0, 12.0};
  vib_in.Step(1.0, &quiet);
  assert(std::abs(vib_in.vel_norm_mm_s() - 13.0) < 1e-6);
  assert(!vib_in.shock_detected());

  muon::domains::VibrationPlantInputs shock{};
  shock.accel_g = {0.2, 0.3, 2.0};
  shock.vel_mm_s = {5.0, 5.0, 20.0};
  vib_in.Step(0.1, &shock);
  assert(vib_in.shock_detected());
  assert(vib_in.health() == muon::domains::DomainHealth::kFault);

  // Remains latched even after vibration returns to quiet!
  vib_in.Step(1.0, &quiet);
  assert(vib_in.shock_detected());

  vib_in.AckShock();
  assert(!vib_in.shock_detected());
  assert(vib_in.health() == muon::domains::DomainHealth::kOk);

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
  assert(vib_grav.peak_g() < 0.01);
  assert(vib_grav.dynamic_rms_g() < 0.01);
  assert(!vib_grav.shock_detected());

  muon::domains::VibrationPlantInputs tilted_shock = tilted_quiet;
  tilted_shock.accel_g.z += 1.65;
  vib_grav.Step(0.1, &tilted_shock);
  assert(vib_grav.peak_g() > 1.5);
  assert(vib_grav.shock_detected());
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
  assert(pose.tilt_shifted());
  assert(pose.tare_locked());
  assert(pose.health() == muon::domains::DomainHealth::kDegraded);

  std::string err_code;
  std::string err_msg;
  assert(!pose.Tare(false, err_code, err_msg));
  assert(err_code == "MAINTENANCE_BYPASS_REQUIRED");

  assert(pose.Tare(true, err_code, err_msg));
  const auto out = pose.Step(0.0, &tilted, true);
  assert(out.trigger_hw_tare);
  assert(!pose.tilt_shifted());
  assert(std::abs(pose.roll_deg()) < 1e-6);
  assert(std::abs(pose.pitch_deg()) < 1e-6);

  // 2. P1-6: without configured reference, a detector mounted at 32.44 deg pitch latches its
  //    reference after a stable window without false-alarming, then alarms on a >0.5 deg shift!
  muon::domains::PoseController mounted("pose", "shentie-device-3", 0.5);
  muon::domains::PosePlantInputs nominal{};
  nominal.raw_roll_deg = 0.68;
  nominal.raw_pitch_deg = 32.44;
  nominal.raw_yaw_deg = -161.4;
  for (int i = 0; i < 3; ++i) {
    (void)mounted.Step(1.0, &nominal, false);
    assert(!mounted.tilt_shifted());
  }
  assert(mounted.reference_latched());
  assert(std::abs(mounted.ref_pitch_deg() - 32.44) < 1e-6);
  assert(mounted.health() == muon::domains::DomainHealth::kOk);

  muon::domains::PosePlantInputs shifted = nominal;
  shifted.raw_pitch_deg = 33.20;  // +0.76 deg shift > 0.5 deg
  (void)mounted.Step(1.0, &shifted, false);
  assert(mounted.tilt_shifted());
  assert(mounted.health() == muon::domains::DomainHealth::kDegraded);
}

// Covers requirement: instrument:FR-DOM-007 (LibhvDomainServer HTTP/SSE/Metrics + Mbusd E2E)
void TestFrDom007LibhvServerAndModbusE2e() {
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
  assert(mbusd.Start(err));
  const std::string mux_uri = "tcp://127.0.0.1:" + std::to_string(mbusd.bound_port());

  // 1. HV Domain Server over MbusdServer + Gen1HvModbusAdapter
  muon::domains::DomainAdaptersBinding hv_bind{};
  hv_bind.hv_modbus = std::make_shared<muon::domains::Gen1HvModbusAdapter>(
      std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 8U);

  muon::domains::DomainServerConfig hv_cfg{};
  hv_cfg.domain_instance = "hv";
  hv_cfg.require_lease_for_commands = true;
  auto hv_srv = muon::domains::MakeLibhvDomainServer(hv_cfg, hv_bind);
  assert(hv_srv->Start(err));
  assert(hv_srv->TickOnce(0.1, err));

  const auto hv_st_resp = DoLocalHttp(hv_srv->bound_port(), "GET", "/api/v1/domain/status");
  assert(hv_st_resp.status == 200);
  const Json hv_st = Json::parse(hv_st_resp.body);
  assert(hv_st["identity"]["domain"] == "hv");
  assert(hv_st.contains("capabilities"));
  assert(hv_st.contains("lease"));
  assert(hv_st.contains("maintenance_bypass"));
  assert(hv_st.contains("alarms"));
  assert(std::abs(hv_st["channels"][0]["voltage_v"].get<double>() - 520.0) < 0.2);

  // Acquire lease for operator_a
  const auto lease_resp = DoLocalHttp(
      hv_srv->bound_port(), "POST", "/api/v1/domain/lease/acquire",
      R"({"owner":"operator_a","ttl_seconds":60})");
  assert(lease_resp.status == 200);
  const std::string lease_a = Json::parse(lease_resp.body)["lease_id"].get<std::string>();
  assert(!lease_a.empty());

  // Competing lease acquire rejected with 423!
  const auto conflict_resp = DoLocalHttp(
      hv_srv->bound_port(), "POST", "/api/v1/domain/lease/acquire",
      R"({"owner":"operator_b","ttl_seconds":60})");
  assert(conflict_resp.status == 423);

  // Mutating command without lease_a rejected with 423!
  const auto unleased_cmd = DoLocalHttp(
      hv_srv->bound_port(), "POST", "/api/v1/domain/command",
      R"({"request_id":"r1","command":"set_channel","parameters":{"channel_id":"mesh_top","setpoint_v":530.0}})");
  assert(unleased_cmd.status == 423);

  // Mutating command WITH lease_a accepted (and written through MbusdServer to SimModbusBus)!
  const auto leased_cmd = DoLocalHttp(
      hv_srv->bound_port(), "POST", "/api/v1/domain/command",
      R"({"request_id":"r2","command":"set_channel","parameters":{"channel_id":"mesh_top","setpoint_v":530.0}})",
      lease_a);
  assert(leased_cmd.status == 200);
  assert(sim_bus->GetHoldingRegister(8U, 42U) == 5300U);  // 530.0 V * 10

  // Lease-exempt safe_standby and abort succeed WITHOUT lease even while operator_a holds lease!
  const auto sb_resp =
      DoLocalHttp(hv_srv->bound_port(), "POST", "/api/v1/domain/safe_standby", R"({"reason":"test"})");
  assert(sb_resp.status == 200);
  assert(sim_bus->GetHoldingRegister(8U, 42U) == 0U);

  const auto ab_resp =
      DoLocalHttp(hv_srv->bound_port(), "POST", "/api/v1/domain/abort", R"({"reason":"emergency"})");
  assert(ab_resp.status == 200);

  // 2. Pose Domain Server over MbusdServer + Gen1PoseModbusAdapter (guarded tare + SSE + metrics)
  muon::domains::DomainAdaptersBinding pose_bind{};
  pose_bind.pose_modbus = std::make_shared<muon::domains::Gen1PoseModbusAdapter>(
      std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 7U);

  muon::domains::DomainServerConfig pose_cfg{};
  pose_cfg.domain_instance = "pose";
  pose_cfg.require_lease_for_commands = false;
  auto pose_srv = muon::domains::MakeLibhvDomainServer(pose_cfg, pose_bind);
  assert(pose_srv->Start(err));
  assert(pose_srv->TickOnce(0.1, err));

  // Tare rejected without active maintenance bypass!
  const auto tare_rej = DoLocalHttp(
      pose_srv->bound_port(), "POST", "/api/v1/domain/command", R"({"command":"tare"})");
  assert(tare_rej.status == 409);
  assert(Json::parse(tare_rej.body)["error_code"] == "MAINTENANCE_BYPASS_REQUIRED");

  // Activate TTL maintenance bypass, then Tare succeeds and writes 0xB588 unlock to unit 7!
  const auto bp_ok = DoLocalHttp(
      pose_srv->bound_port(), "POST", "/api/v1/domain/bypass",
      R"({"ttl_seconds":120,"reason":"re-leveling frame"})");
  assert(bp_ok.status == 200);
  assert(Json::parse(bp_ok.body)["active"] == true);

  const auto tare_ok = DoLocalHttp(
      pose_srv->bound_port(), "POST", "/api/v1/domain/command", R"({"command":"tare"})");
  assert(tare_ok.status == 200);
  assert(sim_bus->GetHoldingRegister(7U, 0x69U) == 0xB588U);

  // Verify OpenMetrics /metrics endpoint
  const auto metrics_resp = DoLocalHttp(pose_srv->bound_port(), "GET", "/metrics");
  assert(metrics_resp.status == 200);
  assert(metrics_resp.body.find("muon_domain_health_state") != std::string::npos);
  assert(metrics_resp.body.find("# EOF\n") != std::string::npos);

  // Verify CloudEvents 1.0 SSE stream /api/v1/domain/events
  {
    const int sse_fd = ConnectLoopback(pose_srv->bound_port());
    const std::string sse_req =
        "GET /api/v1/domain/events HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: text/event-stream\r\n\r\n";
    assert(::send(sse_fd, sse_req.data(), sse_req.size(), MSG_NOSIGNAL) ==
           static_cast<ssize_t>(sse_req.size()));

    std::string sse_str;
    const auto sse_deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(1500);
    while (sse_str.find("\"specversion\":\"1.0\"") == std::string::npos &&
           std::chrono::steady_clock::now() < sse_deadline) {
      pollfd pfd{};
      pfd.fd = sse_fd;
      pfd.events = POLLIN;
      if (::poll(&pfd, 1, 200) <= 0) continue;
      char sse_buf[4096]{};
      const ssize_t n = ::recv(sse_fd, sse_buf, sizeof(sse_buf) - 1U, 0);
      if (n <= 0) break;
      sse_str.append(sse_buf, static_cast<std::size_t>(n));
    }
    assert(sse_str.find("text/event-stream") != std::string::npos);
    assert(sse_str.find("\"specversion\":\"1.0\"") != std::string::npos);
    ::close(sse_fd);
  }

  // Verify Pose domain replay preserves historical observed_at.utc_ns across status GETs (P1-1)!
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
    auto rp_srv = muon::domains::MakeLibhvDomainServer(rp_cfg, rp_bind);
    assert(rp_srv->Start(err));
    assert(rp_srv->TickOnce(0.1, err));
    const auto r1 = DoLocalHttp(rp_srv->bound_port(), "GET", "/api/v1/domain/status");
    assert(r1.status == 200);
    const Json pj = Json::parse(r1.body);
    assert(pj["attitude"]["observed_at"]["utc_ns"].get<std::uint64_t>() == 1781409600000000000ULL);
    assert(pj["attitude"]["tilt_shifted"].get<bool>() == false);
    assert(pj["identity"]["core_git_sha"].get<std::string>() != "0000000");
    assert(!pj["identity"]["core_git_sha"].get<std::string>().empty());

    // Activating bypass on Pose MUST NOT overwrite observed_at.utc_ns with wall clock!
    const auto bp_r = DoLocalHttp(rp_srv->bound_port(), "POST", "/api/v1/domain/bypass",
                                  R"({"ttl_seconds":30,"reason":"pose bypass check"})");
    assert(bp_r.status == 200);
    const auto r2 = DoLocalHttp(rp_srv->bound_port(), "GET", "/api/v1/domain/status");
    assert(r2.status == 200);
    const Json pj2 = Json::parse(r2.body);
    assert(pj2["attitude"]["observed_at"]["utc_ns"].get<std::uint64_t>() ==
           1781409600000000000ULL);
    assert(pj2["attitude"]["tare_locked"].get<bool>() == false);
    rp_srv->Stop();
  }

  // Verify P1-8 auth guard: non-loopback refused without token; 401 without Bearer; 200 with Bearer.
  {
    muon::domains::DomainServerConfig bad_cfg{};
    bad_cfg.domain_instance = "lv";
    bad_cfg.bind_host = "0.0.0.0";
    bad_cfg.bind_port = 0U;
    auto bad_srv = muon::domains::MakeLibhvDomainServer(bad_cfg);
    std::string bind_err;
    assert(!bad_srv->Start(bind_err));
    assert(bind_err.find("auth_token") != std::string::npos);

    // Empty bind_host maps to INADDR_ANY in libhv and must also be refused without auth_token.
    muon::domains::DomainServerConfig empty_host_cfg{};
    empty_host_cfg.domain_instance = "lv";
    empty_host_cfg.bind_host = "";
    empty_host_cfg.bind_port = 0U;
    auto empty_srv = muon::domains::MakeLibhvDomainServer(empty_host_cfg);
    bind_err.clear();
    assert(!empty_srv->Start(bind_err));
    assert(bind_err.find("auth_token") != std::string::npos);

    // Malformed JSON parameter type must return HTTP 400 cleanly (never crash domaind).
    const auto bad_type = DoLocalHttp(
        hv_srv->bound_port(), "POST", "/api/v1/domain/command",
        R"({"command":"set_channel","parameters":{"channel_id":"mesh_top","setpoint_v":"bad"}})",
        lease_a);
    assert(bad_type.status == 400);

    // TryDecodeFloatAbcd rejects NaN/Inf; HV read-modify-write preserves polarity, ramp time,
    // unknown vendor regs, uses mode-4 current limit, and clears HW switch bit on emergency cut.
    float f_nan = 0.0F;
    assert(!muon::domains::TryDecodeFloatAbcd(0x7FC0U, 0x0000U, f_nan));
    assert(!muon::domains::TryDecodeFloatAbcd(0x7F80U, 0x0000U, f_nan));
    sim_bus->SetHoldingRegisters(
        8U, 40U, {257U, 1U, 8800U, 500U, 20U, 300U, 10U, 0U, 0U, 20000U, 4U, 0U, 30000U, 0x1234U});
    muon::domains::Gen1HvModbusAdapter hv_rmw_ad(
        std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 8U);
    muon::domains::HvPlantOutputs adopted_hv{};
    assert(hv_rmw_ad.PollInitialConfig(adopted_hv, err));
    assert(adopted_hv.power_enable[0] == true);
    assert(std::abs(adopted_hv.setpoint_v[0] - 880.0) < 1e-6);
    assert(std::abs(adopted_hv.ramp_up_v_per_s[0] - 25.0) < 1e-6);
    assert(std::abs(adopted_hv.current_limit_na[0] - 3000.0) < 1e-6);

    muon::domains::HvPlantOutputs hv_out = adopted_hv;
    hv_out.setpoint_v[0] = 850.0;
    hv_out.current_limit_na[0] = 10000.0;  // 100000 (0.1 nA) > 65535 -> tests 32-bit split!
    assert(hv_rmw_ad.ApplyOutputs(hv_out, err));
    assert(sim_bus->GetHoldingRegister(8U, 40U) == 257U);     // preserved negative polarity + HW ON
    assert(sim_bus->GetHoldingRegister(8U, 44U) == 20U);      // preserved up_t = 2.0s
    assert(sim_bus->GetHoldingRegister(8U, 49U) == 20000U);   // preserved voltage limit
    assert(sim_bus->GetHoldingRegister(8U, 50U) == 4U);       // mode 4 = HW cut on overcurrent
    assert(sim_bus->GetHoldingRegister(8U, 51U) == 1U);       // 100000 >> 16
    assert(sim_bus->GetHoldingRegister(8U, 52U) == 34464U);   // 100000 & 0xFFFF
    assert(sim_bus->GetHoldingRegister(8U, 53U) == 0x1234U);  // preserved unknown reg 13

    hv_out.emergency_zero_cut = true;
    hv_out.power_enable[0] = false;
    hv_out.setpoint_v[0] = 0.0;
    assert(hv_rmw_ad.ApplyOutputs(hv_out, err));
    assert(sim_bus->GetHoldingRegister(8U, 40U) == 256U);  // HW switch cleared, polarity kept!
    assert(sim_bus->GetHoldingRegister(8U, 41U) == 0U);    // SW switch cleared!

    // Read-only commissioning mode polls telemetry, adopts hardware state, never writes outputs,
    // and rejects mutating commands with HTTP 409 READ_ONLY_MODE.
    {
      sim_bus->SetHoldingRegisters(
          8U, 40U, {1U, 1U, 8800U, 500U, 20U, 300U, 10U, 0U, 0U, 20000U, 4U, 0U, 30000U, 0U});
      muon::domains::DomainAdaptersBinding ro_bind{};
      ro_bind.hv_modbus = std::make_shared<muon::domains::Gen1HvModbusAdapter>(
          std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 8U);
      muon::domains::DomainServerConfig ro_cfg{};
      ro_cfg.domain_instance = "hv";
      ro_cfg.read_only = true;
      auto ro_srv = muon::domains::MakeLibhvDomainServer(ro_cfg, ro_bind);
      assert(ro_srv->Start(err));
      assert(ro_srv->TickOnce(0.1, err));
      const auto ro_st = DoLocalHttp(ro_srv->bound_port(), "GET", "/api/v1/domain/status");
      assert(ro_st.status == 200);
      const Json ro_j = Json::parse(ro_st.body);
      assert(std::abs(ro_j["channels"][0]["setpoint_v"].get<double>() - 880.0) < 0.1);
      // Real Gen-1 HV analog readback offset (~2.1 V at 880 V plateau) must settle as "on".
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
        assert(ch.state == "on");
      }
      assert(hv_plateau.state_summary() == "on");
      const auto ro_cmd = DoLocalHttp(ro_srv->bound_port(), "POST", "/api/v1/domain/abort", "{}");
      assert(ro_cmd.status == 409);
      assert(Json::parse(ro_cmd.body)["error_code"] == "READ_ONLY_MODE");
      assert(sim_bus->GetHoldingRegister(8U, 42U) == 8800U);  // hardware untouched!
      ro_srv->Stop();
    }

    // Gas adapter flags < 3.5 mA pressure loop fault as degraded without dropping live flow,
    // and applies Ar/CO2 flow_out_gas_factor = 0.63.
    {
      muon::domains::Gen1GasModbusAdapter::SeedSimRegisters(
          *sim_bus, 4U, *sim_bus, 10U, 15.0, 15.0, 9.45, 1000.0, 0.0, true, true);
      // Force AI2 = 0.0 uA (disconnected pressure loop, matching live shentie-device-3)
      sim_bus->SetInputRegisters(10U, 2U, {0U, 0U});
      muon::domains::Gen1GasModbusAdapter gas_ad(
          std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 4U,
          std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 10U,
          0.63);
      muon::domains::GasPlantInputs gpin{};
      assert(gas_ad.PollInputs(gpin, err));
      assert(gpin.pressure_sensor_fault == true);
      assert(gpin.has_actuator_feedback == true);
      assert(gpin.hw_mfc_open == true);
      assert(gpin.hw_outlet_valve_open == true);
      assert(std::abs(gpin.flow_in_sccm - 15.0) < 0.05);
      assert(std::abs(gpin.flow_out_sccm - 15.0) < 0.1);  // 9.45 / 0.63 = 15.0 sccm
      muon::domains::GasController gctrl;
      gctrl.AdoptHardwareState(gpin);
      (void)gctrl.Step(0.1, &gpin);
      assert(gctrl.mode() == "continuous");
      assert(gctrl.health() == muon::domains::DomainHealth::kDegraded);
      assert(!gctrl.alarms().empty() && gctrl.alarms()[0].code == "GAS_PRESSURE_SENSOR_FAULT");
    }

    // Live HV local env interlock via direct hv_local_env_modbus adapter (Claude P0-2).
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
      auto hv_env_srv = muon::domains::MakeLibhvDomainServer(hv_env_cfg, hv_env_bind);
      assert(hv_env_srv->Start(err));
      assert(hv_env_srv->TickOnce(0.1, err));
      const auto hst = DoLocalHttp(hv_env_srv->bound_port(), "GET", "/api/v1/domain/status");
      assert(hst.status == 200);
      const Json hj = Json::parse(hst.body);
      assert(hj["local_env_interlocked"].get<bool>() == true);
      assert(hj["local_env_interlock_reason"].get<std::string>() == "local_extreme_overtemp");
      hv_env_srv->Stop();
    }

    muon::domains::DomainServerConfig auth_cfg{};
    auth_cfg.domain_instance = "lv";
    auth_cfg.bind_host = "127.0.0.1";
    auth_cfg.bind_port = 0U;
    auth_cfg.auth_token = "shentie-secret-token";
    auto auth_srv = muon::domains::MakeLibhvDomainServer(auth_cfg);
    assert(auth_srv->Start(err));
    // GET remains readable for telemetry/status; mutating POSTs require Bearer token.
    const auto g = DoLocalHttp(auth_srv->bound_port(), "GET", "/api/v1/domain/status");
    assert(g.status == 200);
    const auto p_noauth = DoLocalHttp(auth_srv->bound_port(), "POST", "/api/v1/domain/safe_standby",
                                      R"({"reason":"unauth test"})");
    assert(p_noauth.status == 401);
    const auto p_ok = DoLocalHttp(auth_srv->bound_port(), "POST", "/api/v1/domain/safe_standby",
                                  R"({"reason":"auth test"})", "", "shentie-secret-token");
    assert(p_ok.status == 200);
    auth_srv->Stop();
  }

  // Verify Gen1VibrationModbusAdapter applies 0.01 mm/s velocity scaling (P1-5).
  {
    muon::hal::VibrationSnapshot vs{};
    vs.accel_g = {0.01, 0.02, 0.98};
    vs.vel_mm_s = {1.95, 1.83, 3.00};
    muon::domains::Gen1VibrationModbusAdapter::SeedSimRegisters(*sim_bus, 9U, vs, 0.01);
    assert(sim_bus->GetHoldingRegister(9U, 0x3AU) == 195U);
    muon::domains::Gen1VibrationModbusAdapter vib_ad(
        std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mux_uri, 500)), 9U,
        0.01);
    muon::domains::VibrationPlantInputs vpin{};
    assert(vib_ad.PollInputs(vpin, err));
    assert(std::abs(vpin.vel_mm_s.x - 1.95) < 1e-6);
    assert(std::abs(vpin.vel_mm_s.z - 3.00) < 1e-6);
  }

  pose_srv->Stop();
  hv_srv->Stop();
  mbusd.Stop();
}

}  // namespace

int main() {
  TestFrDom001LvProtectedRails();
  TestFrDom002HvRampTripStandbyAbort();
  TestFrDom003GasLeadLagAutoCycleOverpressure();
  TestFrDom004EnvInternalVsExternal();
  TestFrDom005VibrationShockLatch();
  TestFrDom006PoseGuardedTare();
  TestFrDom007LibhvServerAndModbusE2e();
  std::cout << "All domain controllers & HTTP/Modbus E2E tests passed.\n";
  return 0;
}
