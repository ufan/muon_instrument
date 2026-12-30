#include "muon/backbone/backbone.hh"
#include "muon/conditions/v3/builtin_types.hh"
#include "muon/conditions/v3/inspector_editor.hh"
#include "muon/conditions/v3/store.hh"
#include "muon/config_service/station_config_service.hh"
#include "muon/instrument/conditions_bridge.hh"
#include "muon/instrument/conditions_path.hh"
#include "muon/instrument/safety_supervisor_service.hh"
#include "muon/instrument/station_host.hh"
#include "muon/instrument_core/instrument_core.hh"
#include "muon/instrument_core/types.hh"
#if defined(MUON_TEST_HAS_ONLINE_PIPE)
#include "muon/online_pipe/online_pipe_app.hh"
#endif
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/gas.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/instrument_control.pb.h"
#include "muon/v1/lv.pb.h"
#include "muon/v1/telemetry.pb.h"

#include <asio.hpp>
#include <nlohmann/json.hpp>

#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#define EXPECT_TRUE(cond)                                                              \
  do {                                                                                 \
    if (!(cond)) {                                                                     \
      std::cerr << "FAIL [" << __FILE__ << ":" << __LINE__ << "]: " #cond << "\n";     \
      std::exit(1);                                                                    \
    }                                                                                  \
  } while (0)

namespace {

namespace fs = std::filesystem;
using Json = nlohmann::json;

struct ScratchDir {
  fs::path path;
  explicit ScratchDir(std::string_view tag) {
    static std::atomic<int> seq{0};
    const int n = ++seq;
    path = fs::temp_directory_path() /
           ("muon_inst_w2_" + std::string(tag) + "_" +
            std::to_string(static_cast<long>(::getpid())) + "_" + std::to_string(n));
    std::error_code ec;
    fs::remove_all(path, ec);
    fs::create_directories(path, ec);
  }
  ~ScratchDir() {
    std::error_code ec;
    fs::remove_all(path, ec);
  }
};

template <typename Pred>
bool WaitUntil(Pred&& pred, int timeout_ms = 3000) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  return pred();
}

struct CmdCapture {
  int exit_code{-1};
  std::string out{};
  std::string err{};
};

CmdCapture RunMuonctl(
    const std::vector<std::string>& args,
    const std::vector<std::pair<std::string, std::string>>& env_overrides = {}) {
  const std::string bin = MUON_CTL_BIN_HINT;
  int out_pipe[2]{-1, -1};
  int err_pipe[2]{-1, -1};
  EXPECT_TRUE(::pipe(out_pipe) == 0);
  EXPECT_TRUE(::pipe(err_pipe) == 0);

  const pid_t pid = ::fork();
  EXPECT_TRUE(pid >= 0);
  if (pid == 0) {
    ::close(out_pipe[0]);
    ::close(err_pipe[0]);
    ::dup2(out_pipe[1], STDOUT_FILENO);
    ::dup2(err_pipe[1], STDERR_FILENO);
    ::close(out_pipe[1]);
    ::close(err_pipe[1]);

    ::unsetenv("MUON_GATEWAY_URL");
    ::unsetenv("MUON_CONTROL_TOKEN");
    ::unsetenv("MUON_IPC_DIR");
    ::unsetenv("MUON_DAQ_CONTROL");
    ::unsetenv("MUON_STATION_CONTROL");
    ::setenv("MUONCTL_TIMEOUT_MS", "15000", 1);
    for (const auto& [k, v] : env_overrides) {
      if (v == "__UNSET__") {
        ::unsetenv(k.c_str());
      } else {
        ::setenv(k.c_str(), v.c_str(), 1);
      }
    }

    std::vector<char*> argv;
    argv.reserve(args.size() + 2U);
    std::string arg0 = bin;
    argv.push_back(arg0.data());
    std::vector<std::string> copy = args;
    for (auto& s : copy) {
      argv.push_back(s.data());
    }
    argv.push_back(nullptr);
    ::execv(bin.c_str(), argv.data());
    _exit(127);
  }

  ::close(out_pipe[1]);
  ::close(err_pipe[1]);

  auto drain_fd = [](int fd, std::string& dst) {
    char buf[4096];
    for (;;) {
      const ssize_t n = ::read(fd, buf, sizeof(buf));
      if (n > 0) {
        dst.append(buf, static_cast<std::size_t>(n));
      } else {
        break;
      }
    }
    ::close(fd);
  };

  CmdCapture cap{};
  std::thread t_out(drain_fd, out_pipe[0], std::ref(cap.out));
  std::thread t_err(drain_fd, err_pipe[0], std::ref(cap.err));
  t_out.join();
  t_err.join();

  int st = 0;
  EXPECT_TRUE(::waitpid(pid, &st, 0) == pid);
  cap.exit_code = WIFEXITED(st) ? WEXITSTATUS(st) : -1;
  return cap;
}

class FakeDaqClient final : public muon::instrument::IDaqServiceClient {
 public:
  muon::instrument::DaqStatusDto GetStatus() override {
    std::lock_guard<std::mutex> lk(mu);
    muon::instrument::DaqStatusDto d{};
    d.ok = true;
    d.state = state;
    d.health = "ok";
    d.link_state = "online";
    return d;
  }
  muon::instrument::DaqRunManifestDto GetCurrentRun() override { return {}; }
  muon::instrument::DaqLeaseDto AcquireLease(const std::string& owner,
                                             double ttl_s,
                                             const std::string&) override {
    return {true, false, "", true, owner, "fake-daq-lease", ttl_s};
  }
  muon::instrument::DaqLeaseDto RenewLease(const std::string& lid, double ttl_s) override {
    return {true, false, "", true, "coord", lid, ttl_s};
  }
  muon::instrument::DaqLeaseDto ReleaseLease(const std::string&) override {
    return {true, false, "", false, "", "", 0.0};
  }
  muon::instrument::DaqCommandResultDto Connect(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    state = "idle";
    return {true, false, 200, "offline", "idle", ""};
  }
  muon::instrument::DaqCommandResultDto Configure(const muon::instrument::DaqConfigureParams&,
                                                  const std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    state = "configured";
    return {true, false, 200, "idle", "configured", ""};
  }
  muon::instrument::DaqCommandResultDto Start(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    state = "running";
    return {true, false, 200, "configured", "running", ""};
  }
  muon::instrument::DaqCommandResultDto Stop(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    ++stop_calls;
    state = "configured";
    return {true, false, 200, "running", "configured", ""};
  }
  muon::instrument::DaqCommandResultDto Abort(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    ++abort_calls;
    state = "idle";
    return {true, false, 200, "running", "idle", ""};
  }
  muon::instrument::DaqCommandResultDto Reset(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    state = "idle";
    return {true, false, 200, "fault", "idle", ""};
  }

  std::mutex mu;
  std::string state{"running"};
  int stop_calls{0};
  int abort_calls{0};
};

class CountingDomainPort final : public muon::instrument_core::IDomainPort {
 public:
  explicit CountingDomainPort(std::string id) : id_(std::move(id)) {}
  std::string domain_id() const override { return id_; }

  muon::instrument_core::DomainLeaseInfo ManageLease(muon::v1::LeaseAction action,
                                                     const std::string& holder,
                                                     std::uint32_t /*ttl_seconds*/,
                                                     const std::string&,
                                                     const std::string&) override {
    muon::instrument_core::DomainLeaseInfo info{};
    info.domain = id_;
    info.active = (action != muon::v1::LEASE_ACTION_RELEASE);
    info.holder = holder;
    info.token = "tok-" + id_;
    return info;
  }

  muon::instrument_core::DomainPortCommandResult ExecuteDomainCommand(
      const muon::v1::DomainCommandRequest&,
      const std::string&) override {
    return {true, false, 200, "", "", "", "", "", ""};
  }

  muon::instrument_core::DomainPortCommandResult SafetyPreempt(
      muon::v1::SafetyPreemptionVerb verb,
      const std::string&,
      const std::string& reason) override {
    std::lock_guard<std::mutex> lk(mu);
    last_reason = reason;
    if (verb == muon::v1::SAFETY_PREEMPTION_ABORT) {
      ++abort_calls;
    } else {
      ++standby_calls;
    }
    return {true, false, 200, "", "", "", "", "", ""};
  }

  muon::instrument_core::DomainPortCommandResult SetBypass(const muon::v1::SetBypassRequest&,
                                                           const std::string&) override {
    return {true, false, 200, "", "", "", "", "", ""};
  }

  std::mutex mu;
  int standby_calls{0};
  int abort_calls{0};
  std::string last_reason;

 private:
  std::string id_;
};

// ============================================================================
// 1. TD-QUAL-22: SafetyPreempt(SAFE_STANDBY) Gas Blast-Radius Decoupling
// ============================================================================
void TestTdQual22GasSafeStandbyDecoupling() {
  using muon::instrument_core::ShouldPreemptGasOnSafeStandby;

  // 1a. Deterministic classifier checks (positive gas hazards vs non-gas / staleness / false-words)
  EXPECT_TRUE(ShouldPreemptGasOnSafeStandby("gas_overpressure"));
  EXPECT_TRUE(ShouldPreemptGasOnSafeStandby("gas_overpressure_inlet_closed(box_pressure_kpa=2.5)"));
  EXPECT_TRUE(ShouldPreemptGasOnSafeStandby("gas_pressure_sensor_nan(non-finite box_pressure_kpa)"));
  EXPECT_TRUE(ShouldPreemptGasOnSafeStandby("GAS_UNDERPRESSURE"));
  EXPECT_TRUE(ShouldPreemptGasOnSafeStandby("gas_leak"));
  EXPECT_TRUE(ShouldPreemptGasOnSafeStandby("Gas_Fault"));
  EXPECT_TRUE(ShouldPreemptGasOnSafeStandby("gas:manual_valve_trip"));
  EXPECT_TRUE(ShouldPreemptGasOnSafeStandby("hv_channel_tripped(ch0); gas:overpressure"));

  EXPECT_TRUE(!ShouldPreemptGasOnSafeStandby(""));
  EXPECT_TRUE(!ShouldPreemptGasOnSafeStandby("operator_safe_standby"));
  EXPECT_TRUE(!ShouldPreemptGasOnSafeStandby("operator_safety_preempt"));
  EXPECT_TRUE(!ShouldPreemptGasOnSafeStandby("hv_channel_tripped(mesh_top)"));
  EXPECT_TRUE(!ShouldPreemptGasOnSafeStandby("hv_trip"));
  EXPECT_TRUE(!ShouldPreemptGasOnSafeStandby("hv_local_env_interlock"));
  EXPECT_TRUE(!ShouldPreemptGasOnSafeStandby("env_internal_condensation_risk(rh=88)"));
  EXPECT_TRUE(!ShouldPreemptGasOnSafeStandby("env_internal_overtemp(temperature_c=57)"));
  EXPECT_TRUE(!ShouldPreemptGasOnSafeStandby("vibration_internal_acute_shock(peak_g=2.1)"));
  EXPECT_TRUE(!ShouldPreemptGasOnSafeStandby("required_gas_stale(stale)"));
  EXPECT_TRUE(!ShouldPreemptGasOnSafeStandby("required_hv_stale(never_observed)"));
  EXPECT_TRUE(!ShouldPreemptGasOnSafeStandby("biogas:unrelated"));
  EXPECT_TRUE(!ShouldPreemptGasOnSafeStandby("degas_leak"));
  EXPECT_TRUE(!ShouldPreemptGasOnSafeStandby("vegas_fault"));

  // 1b. InstrumentCore (--role coordinator) parity across `gas` and `gas/*` extra_domains
  {
    ScratchDir dir("td22_core");
    auto hv = std::make_shared<CountingDomainPort>("hv");
    auto lv = std::make_shared<CountingDomainPort>("lv");
    auto gas = std::make_shared<CountingDomainPort>("gas");
    auto gas_aux = std::make_shared<CountingDomainPort>("gas/aux");

    muon::instrument_core::InstrumentCoreOptions copts{};
    copts.identity.instance_id = "coord-td22";
    copts.work_dir = (dir.path / "work").string();
    copts.journal_db_path = (dir.path / "journal.db").string();
    copts.active_deployment_profile = "field_tbm";
    copts.require_lease_for_domains = false;

    muon::instrument_core::InstrumentCorePorts ports{};
    ports.hv = hv;
    ports.lv = lv;
    ports.gas = gas;
    ports.extra_domains["gas/aux"] = gas_aux;

    muon::instrument_core::InstrumentCore core(copts, ports);
    std::string err;
    EXPECT_TRUE(core.Start(err));

    // Non-gas SAFE_STANDBY (e.g. HV trip / operator standby): HV & LV port called, gas & gas/aux skipped!
    muon::v1::SafetyCommandRequest sreq;
    sreq.set_verb(muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
    sreq.set_reason("hv_channel_tripped(mesh_top)");
    EXPECT_TRUE(core.SafetyPreempt(sreq, "op1", "operator").ok);
    EXPECT_TRUE(hv->standby_calls == 1);
    EXPECT_TRUE(gas->standby_calls == 0);
    EXPECT_TRUE(gas_aux->standby_calls == 0);

    // Clear and trigger observation-driven condensation SAFE_STANDBY -> gas still preserved!
    muon::v1::SafetyAckRequest ack;
    ack.set_reason("ack1");
    EXPECT_TRUE(core.SafetyAck(ack, "op1", "operator").ok);
    muon::v1::FaultResetRequest fr;
    fr.set_reason("fr1");
    EXPECT_TRUE(core.FaultReset(fr, "op1", "operator").ok);

    muon::instrument_core::StationHealthObservation env_obs{};
    env_obs.dispatch_domain_safety = true;
    env_obs.hazards.push_back(
        {"env_internal_condensation_risk", "rh=90.0", /*hard=*/false, /*bypassable=*/false});
    core.OnStationObservation(env_obs);
    EXPECT_TRUE(hv->standby_calls == 2);
    EXPECT_TRUE(gas->standby_calls == 0);
    EXPECT_TRUE(gas_aux->standby_calls == 0);

    // Clear and trigger gas_overpressure observation -> gas & gas/aux ARE preempted on SAFE_STANDBY!
    env_obs.hazards.clear();
    core.OnStationObservation(env_obs);
    EXPECT_TRUE(core.SafetyAck(ack, "op1", "operator").ok);
    if (core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT) {
      EXPECT_TRUE(core.FaultReset(fr, "op1", "operator").ok);
    }
    EXPECT_TRUE(core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE);

    // [P0] Secondary gas hazard escalation while ALREADY in SAFETY_STATE_INTERLOCKED
    //      from a prior non-gas hazard (WITHOUT intermediate SafetyAck or FaultReset!):
    //   Tick 1: hv_channel_tripped -> INTERLOCKED, hv standby called, gas standby NOT called.
    //   Tick 2: hv_channel_tripped + gas_pressure_sensor_nan -> gas SafeStandby IS dispatched once!
    //   Tick 3: hv_channel_tripped + gas_pressure_sensor_nan + gas_overpressure_inlet_closed ->
    //           already preempted in this interlock episode, NOT spammed on Tick 3!
    muon::instrument_core::StationHealthObservation tick1_hv{};
    tick1_hv.dispatch_domain_safety = true;
    tick1_hv.hazards.push_back({"hv_channel_tripped", "mesh_top", false, false});
    core.OnStationObservation(tick1_hv);
    EXPECT_TRUE(core.GetStatus().safety() == muon::v1::SAFETY_STATE_INTERLOCKED);
    EXPECT_TRUE(hv->standby_calls == 3);
    EXPECT_TRUE(gas->standby_calls == 0);
    EXPECT_TRUE(gas_aux->standby_calls == 0);

    muon::instrument_core::StationHealthObservation tick2_hv_plus_gas = tick1_hv;
    tick2_hv_plus_gas.hazards.push_back(
        {"gas_pressure_sensor_nan", "non-finite box_pressure_kpa", false, false});
    core.OnStationObservation(tick2_hv_plus_gas);
    EXPECT_TRUE(core.GetStatus().safety() == muon::v1::SAFETY_STATE_INTERLOCKED);
    EXPECT_TRUE(gas->standby_calls == 1);
    EXPECT_TRUE(gas_aux->standby_calls == 1);

    muon::instrument_core::StationHealthObservation tick3_same_episode = tick2_hv_plus_gas;
    tick3_same_episode.hazards.push_back(
        {"gas_overpressure_inlet_closed", "box_pressure_kpa=2.5", false, false});
    core.OnStationObservation(tick3_same_episode);
    EXPECT_TRUE(gas->standby_calls == 1);
    EXPECT_TRUE(gas_aux->standby_calls == 1);

    // Clear episode, then verify direct gas_overpressure from NORMAL also dispatches once.
    tick3_same_episode.hazards.clear();
    core.OnStationObservation(tick3_same_episode);
    EXPECT_TRUE(core.SafetyAck(ack, "op1", "operator").ok);
    if (core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT) {
      EXPECT_TRUE(core.FaultReset(fr, "op1", "operator").ok);
    }

    muon::instrument_core::StationHealthObservation gas_obs{};
    gas_obs.dispatch_domain_safety = true;
    gas_obs.hazards.push_back(
        {"gas_overpressure_inlet_closed", "box_pressure_kpa=2.4", false, false});
    core.OnStationObservation(gas_obs);
    EXPECT_TRUE(gas->standby_calls == 2);
    EXPECT_TRUE(gas_aux->standby_calls == 2);

    // ABORT always preempts gas & gas/aux regardless of reason!
    muon::v1::SafetyCommandRequest areq;
    areq.set_verb(muon::v1::SAFETY_PREEMPTION_ABORT);
    areq.set_reason("operator_abort");
    EXPECT_TRUE(core.SafetyPreempt(areq, "op1", "operator").ok);
    EXPECT_TRUE(hv->abort_calls == 1);
    EXPECT_TRUE(gas->abort_calls == 1);
    EXPECT_TRUE(gas_aux->abort_calls == 1);

    core.Shutdown();
  }

  // 1c. Full in-process StationHost (`GenericDomainPortAdapter` + real Gas/HV/LV domain controllers)
  {
    ScratchDir dir("td22_station");
    auto* fake_daq = new FakeDaqClient();
    muon::instrument::StationHostConfig hcfg{};
    hcfg.mode = muon::instrument::StationMode::kSim;
    hcfg.role = muon::instrument::StationRole::kFull;
    hcfg.db_dir = (dir.path / "db").string();
    hcfg.work_dir = (dir.path / "work").string();
    hcfg.ipc_dir = (dir.path / "ipc").string();
    hcfg.require_lease_for_domains = false;
    hcfg.domain_tick_ms = 30U;
    hcfg.daq_client_factory = [fake_daq]() {
      return std::unique_ptr<muon::instrument::IDaqServiceClient>(fake_daq);
    };

    muon::instrument::StationHost host(hcfg);
    std::string err;
    EXPECT_TRUE(host.Start(err));

    muon::backbone::ControlClient rpc(*host.backbone_context(), host.rpc_endpoint());
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(15000);

    // Start continuous 15 sccm Ar/iC4H10 chamber flush, enable LV rail, and energize HV.
    {
      muon::v1::GasCommandRequest gcmd;
      gcmd.set_mode(muon::v1::GAS_MODE_CONTINUOUS);
      gcmd.set_flow_set_sccm(15.0);
      gcmd.set_issued_by("td22_test");
      const auto gr = rpc.call<muon::v1::GasCommandRequest, muon::v1::CommandResponse>(
          "gas", "Command", gcmd, ropts);
      EXPECT_TRUE(gr.status.ok && gr.reply.accepted());

      muon::v1::HvSetChannelRequest hvset;
      hvset.set_channel_id("mesh_top");
      hvset.set_enable(true);
      hvset.set_setpoint_v(520.0);
      hvset.set_issued_by("td22_test");
      const auto hr = rpc.call<muon::v1::HvSetChannelRequest, muon::v1::CommandResponse>(
          "hv", "SetChannel", hvset, ropts);
      EXPECT_TRUE(hr.status.ok && hr.reply.accepted());
    }
    host.TickDomainsOnce(3.5);

    // Issue non-gas SafetyPreempt(SAFE_STANDBY): HV ramps off & DAQ stops, while 15 sccm gas flush stays ON!
    {
      muon::v1::SafetyCommandRequest sp;
      sp.set_verb(muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
      sp.set_reason("hv_channel_tripped(mesh_top)");
      sp.set_issued_by("td22_test");
      const auto sr = rpc.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
          "instrument", "SafetyPreempt", sp, ropts);
      EXPECT_TRUE(sr.status.ok && sr.reply.accepted());
    }
    host.TickDomainsOnce(0.5);
    {
      muon::v1::GetStatusRequest q;
      const auto gst =
          rpc.call<muon::v1::GetStatusRequest, muon::v1::GasStatus>("gas", "GetStatus", q, ropts);
      EXPECT_TRUE(gst.status.ok);
      EXPECT_TRUE(gst.reply.mode() == muon::v1::GAS_MODE_CONTINUOUS);
      EXPECT_TRUE(gst.reply.mfc_open());
      EXPECT_TRUE(gst.reply.flow_in_sccm() == 15.0);
      EXPECT_TRUE(fake_daq->stop_calls >= 1);
    }

    // Issue gas-hazard SafetyPreempt(SAFE_STANDBY): gas inlet closes immediately!
    {
      muon::v1::SafetyCommandRequest sp;
      sp.set_verb(muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
      sp.set_reason("gas_overpressure_inlet_closed");
      sp.set_issued_by("td22_test");
      const auto sr = rpc.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
          "instrument", "SafetyPreempt", sp, ropts);
      EXPECT_TRUE(sr.status.ok && sr.reply.accepted());
      host.TickDomainsOnce(0.5);

      muon::v1::GetStatusRequest q;
      const auto gst =
          rpc.call<muon::v1::GetStatusRequest, muon::v1::GasStatus>("gas", "GetStatus", q, ropts);
      EXPECT_TRUE(gst.status.ok);
      EXPECT_TRUE(gst.reply.mode() == muon::v1::GAS_MODE_CLOSED);
      EXPECT_TRUE(!gst.reply.mfc_open());
      EXPECT_TRUE(gst.reply.flow_in_sccm() == 0.0);
    }

    // Re-open gas flush, then verify SafetyPreempt(ABORT) ALWAYS closes gas even for non-gas reason!
    {
      muon::v1::GasCommandRequest gcmd;
      gcmd.set_mode(muon::v1::GAS_MODE_CONTINUOUS);
      gcmd.set_flow_set_sccm(15.0);
      gcmd.set_issued_by("td22_test");
      const auto gr = rpc.call<muon::v1::GasCommandRequest, muon::v1::CommandResponse>(
          "gas", "Command", gcmd, ropts);
      EXPECT_TRUE(gr.status.ok && gr.reply.accepted());
      host.TickDomainsOnce(3.5);

      muon::v1::SafetyCommandRequest ab;
      ab.set_verb(muon::v1::SAFETY_PREEMPTION_ABORT);
      ab.set_reason("operator_emergency_abort");
      ab.set_issued_by("td22_test");
      const auto ar = rpc.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
          "instrument", "SafetyPreempt", ab, ropts);
      EXPECT_TRUE(ar.status.ok && ar.reply.accepted());
      host.TickDomainsOnce(0.5);

      muon::v1::GetStatusRequest q;
      const auto gst =
          rpc.call<muon::v1::GetStatusRequest, muon::v1::GasStatus>("gas", "GetStatus", q, ropts);
      EXPECT_TRUE(gst.status.ok);
      EXPECT_TRUE(gst.reply.mode() == muon::v1::GAS_MODE_CLOSED);
      EXPECT_TRUE(!gst.reply.mfc_open());
      EXPECT_TRUE(gst.reply.flow_in_sccm() == 0.0);
    }

    rpc.stop();
    host.Stop();
  }

  // 1d. `muonctl safety standby|abort --direct-ipc-dir` + direct `gas stop-flow` / `safety-preempt --target gas`
  {
    ScratchDir dir("td22_direct_cli");
    const fs::path ipc_dir = dir.path / "ipc";
    fs::create_directories(ipc_dir);

    muon::backbone::BackboneContext ctx(1);
    muon::backbone::ControlNodeHost nh(ctx);

    std::atomic<int> hv_safety{0};
    std::atomic<int> lv_safety{0};
    std::atomic<int> gas_safety{0};
    std::atomic<int> gas_stop_flow{0};
    std::atomic<int> daq_stop{0};
    std::atomic<int> daq_abort{0};

    const std::string hv_ep = "ipc://" + (ipc_dir / "muon-hv.control.ipc").string();
    const std::string lv_ep = "ipc://" + (ipc_dir / "muon-lv.control.ipc").string();
    const std::string gas_ep = "ipc://" + (ipc_dir / "muon-gas.control.ipc").string();
    const std::string daq_ep = "ipc://" + (ipc_dir / "muon-daq.control.ipc").string();
    const std::string dead_station_ep = "ipc://" + (ipc_dir / "dead-station.control.ipc").string();

    nh.add_endpoint("hv", hv_ep)
        .register_handler<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
            "hv", "SafetyCommand",
            [&](const muon::backbone::ControlContext&, const muon::v1::SafetyCommandRequest&,
                muon::v1::CommandResponse& rep) {
              hv_safety.fetch_add(1, std::memory_order_acq_rel);
              rep.set_accepted(true);
              return muon::backbone::ControlStatus::Ok();
            });
    nh.add_endpoint("lv", lv_ep)
        .register_handler<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
            "lv", "SafetyCommand",
            [&](const muon::backbone::ControlContext&, const muon::v1::SafetyCommandRequest&,
                muon::v1::CommandResponse& rep) {
              lv_safety.fetch_add(1, std::memory_order_acq_rel);
              rep.set_accepted(true);
              return muon::backbone::ControlStatus::Ok();
            });
    auto& gas_srv = nh.add_endpoint("gas", gas_ep);
    gas_srv.register_handler<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
        "gas", "SafetyCommand",
        [&](const muon::backbone::ControlContext&, const muon::v1::SafetyCommandRequest&,
            muon::v1::CommandResponse& rep) {
          gas_safety.fetch_add(1, std::memory_order_acq_rel);
          rep.set_accepted(true);
          return muon::backbone::ControlStatus::Ok();
        });
    gas_srv.register_handler<muon::v1::GasStopFlowRequest, muon::v1::CommandResponse>(
        "gas", "StopFlow",
        [&](const muon::backbone::ControlContext&, const muon::v1::GasStopFlowRequest&,
            muon::v1::CommandResponse& rep) {
          gas_stop_flow.fetch_add(1, std::memory_order_acq_rel);
          rep.set_accepted(true);
          return muon::backbone::ControlStatus::Ok();
        });
    auto& daq_srv = nh.add_endpoint("daq", daq_ep);
    daq_srv.register_handler<muon::v1::DaqStopRunRequest, muon::v1::CommandResponse>(
        "daq", "StopRun",
        [&](const muon::backbone::ControlContext&, const muon::v1::DaqStopRunRequest&,
            muon::v1::CommandResponse& rep) {
          daq_stop.fetch_add(1, std::memory_order_acq_rel);
          rep.set_accepted(true);
          return muon::backbone::ControlStatus::Ok();
        });
    daq_srv.register_handler<muon::v1::DaqLifecycleRequest, muon::v1::CommandResponse>(
        "daq", "Abort",
        [&](const muon::backbone::ControlContext&, const muon::v1::DaqLifecycleRequest&,
            muon::v1::CommandResponse& rep) {
          daq_abort.fetch_add(1, std::memory_order_acq_rel);
          rep.set_accepted(true);
          return muon::backbone::ControlStatus::Ok();
        });
    nh.start_all();

    // `safety standby --direct-ipc-dir`: preempts ONLY hv + daq StopRun (preserving lv and gas!)
    const auto sb = RunMuonctl({"--station-rpc", dead_station_ep, "--timeout-ms", "300", "--json",
                                "safety", "standby", "--direct-ipc-dir", ipc_dir.string()});
    EXPECT_TRUE(sb.exit_code == 0);
    const auto sb_json = Json::parse(sb.out);
    EXPECT_TRUE(sb_json["direct"].contains("hv") && sb_json["direct"]["hv"].get<bool>());
    EXPECT_TRUE(!sb_json["direct"].contains("lv"));
    EXPECT_TRUE(!sb_json["direct"].contains("gas"));
    EXPECT_TRUE(hv_safety.load() == 1);
    EXPECT_TRUE(daq_stop.load() == 1);
    EXPECT_TRUE(lv_safety.load() == 0);
    EXPECT_TRUE(gas_safety.load() == 0);

    // Explicit `safety-preempt safe_standby --target gas` and `gas stop-flow` remain 100% direct!
    const auto sp_gas = RunMuonctl(
        {"--rpc", gas_ep, "--json", "safety-preempt", "safe_standby", "--target", "gas"});
    EXPECT_TRUE(sp_gas.exit_code == 0 && Json::parse(sp_gas.out)["accepted"].get<bool>());
    EXPECT_TRUE(gas_safety.load() == 1);

    const auto sf_gas = RunMuonctl({"--json", "gas", "stop-flow", "--rpc", gas_ep});
    EXPECT_TRUE(sf_gas.exit_code == 0 && Json::parse(sf_gas.out)["accepted"].get<bool>());
    EXPECT_TRUE(gas_stop_flow.load() == 1);

    // `safety abort --direct-ipc-dir`: preempts hv, lv, gas, and daq Abort!
    const auto ab = RunMuonctl({"--station-rpc", dead_station_ep, "--timeout-ms", "300", "--json",
                                "safety", "abort", "--direct-ipc-dir", ipc_dir.string()});
    EXPECT_TRUE(ab.exit_code == 0);
    const auto ab_json = Json::parse(ab.out);
    EXPECT_TRUE(ab_json["direct"]["hv"].get<bool>());
    EXPECT_TRUE(ab_json["direct"]["lv"].get<bool>());
    EXPECT_TRUE(ab_json["direct"]["gas"].get<bool>());
    EXPECT_TRUE(ab_json["direct"]["daq"].get<bool>());
    EXPECT_TRUE(hv_safety.load() == 2);
    EXPECT_TRUE(lv_safety.load() == 1);
    EXPECT_TRUE(gas_safety.load() == 2);
    EXPECT_TRUE(daq_abort.load() == 1);

    nh.stop_all();
    ctx.shutdown();
  }

  std::cout << "  [PASS] TD-QUAL-22: SafetyPreempt(SAFE_STANDBY) gas flush preservation & hazard selectivity\n";
}

// ============================================================================
// 2. TD-QUAL-21: Seamless File-or-Directory `--conditions-db` Handling
// ============================================================================
void TestTdQual21ConditionsDbFileOrDir() {
  namespace v3 = muon::conditions::v3;
  v3::RegisterBuiltinConditionTypes();
  using muon::instrument::ResolveConditionsStoreDirAndDbFile;

  ScratchDir dir("td21_paths");
  const fs::path shentie_pkg =
      fs::path(MUON_WORKSPACE_ROOT) / "core/configs/conditions/shentie";
  EXPECT_TRUE(fs::is_directory(shentie_pkg));

  // 2a. Path resolver matrix: existing dir, non-existent dir, .db, .sqlite, .sqlite3, extensionless file
  {
    const fs::path existing_dir = dir.path / "existing_dir";
    fs::create_directories(existing_dir);
    const auto r1 = ResolveConditionsStoreDirAndDbFile(existing_dir.string());
    EXPECT_TRUE(r1.store_dir == existing_dir.string());
    EXPECT_TRUE(r1.db_file == (existing_dir / "conditions.db").string());

    const fs::path new_dir = dir.path / "brand_new_dir";
    const auto r2 = ResolveConditionsStoreDirAndDbFile(new_dir.string());
    EXPECT_TRUE(r2.store_dir == new_dir.string());
    EXPECT_TRUE(r2.db_file == (new_dir / "conditions.db").string());

    const fs::path explicit_db = dir.path / "parent_a" / "conditions.db";
    const auto r3 = ResolveConditionsStoreDirAndDbFile(explicit_db.string());
    EXPECT_TRUE(r3.store_dir == (dir.path / "parent_a").string());
    EXPECT_TRUE(r3.db_file == explicit_db.string());

    const fs::path custom_sqlite = dir.path / "parent_b" / "custom.sqlite";
    const auto r4 = ResolveConditionsStoreDirAndDbFile(custom_sqlite.string());
    EXPECT_TRUE(r4.store_dir == (dir.path / "parent_b").string());
    EXPECT_TRUE(r4.db_file == custom_sqlite.string());

    const fs::path custom_sqlite3 = dir.path / "parent_c" / "custom.sqlite3";
    const auto r5 = ResolveConditionsStoreDirAndDbFile(custom_sqlite3.string());
    EXPECT_TRUE(r5.store_dir == (dir.path / "parent_c").string());
    EXPECT_TRUE(r5.db_file == custom_sqlite3.string());

    const fs::path extless_file = dir.path / "extless_parent" / "my_store";
    std::string init_err;
    EXPECT_TRUE(v3::ConditionsEditor::InitStore(
        extless_file.string(), shentie_pkg.string(), "station-td21", "test", init_err,
        "standalone"));
    EXPECT_TRUE(fs::is_regular_file(extless_file));
    EXPECT_TRUE(!fs::is_directory(extless_file));

    const auto r6 = ResolveConditionsStoreDirAndDbFile(extless_file.string());
    EXPECT_TRUE(r6.store_dir == (dir.path / "extless_parent").string());
    EXPECT_TRUE(r6.db_file == extless_file.string());
  }

  // 2b. ConditionsBridge + StationHost + ConfigService with explicit file path (NEVER creates .../conditions.db/ dir!)
  {
    const fs::path explicit_file = dir.path / "station_explicit" / "conditions.db";
    muon::instrument::StationHostConfig hcfg{};
    hcfg.mode = muon::instrument::StationMode::kSim;
    hcfg.role = muon::instrument::StationRole::kFull;
    hcfg.db_dir = (dir.path / "station_db_root").string();
    hcfg.work_dir = (dir.path / "station_work").string();
    hcfg.config_dir = (dir.path / "station_cfg").string();
    hcfg.config_rpc_endpoint = "shared";
    hcfg.conditions_db_dir = explicit_file.string();
    hcfg.require_lease_for_domains = false;

    muon::instrument::StationHost host(hcfg);
    std::string err;
    EXPECT_TRUE(host.Start(err));
    EXPECT_TRUE(fs::is_regular_file(explicit_file));
    EXPECT_TRUE(!fs::is_directory(explicit_file));
    EXPECT_TRUE(!fs::exists(explicit_file / "conditions.db"));

    // Verify ConfigService genesis + swimlanes resolve the exact file path seamlessly!
    muon::backbone::ControlClient rpc(*host.backbone_context(), host.rpc_endpoint());
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(20000);

    muon::v1::InitConditionsGenesisRequest greq;
    greq.set_package_id("shentie");
    greq.set_station_id("shentie-device-3");
    greq.set_author("td21_test");
    const auto gres = rpc.call<muon::v1::InitConditionsGenesisRequest,
                               muon::v1::InitConditionsGenesisResponse>(
        "config", "InitConditionsGenesis", greq, ropts);
    if (!gres.status.ok || !gres.reply.ok()) {
      std::cerr << "InitConditionsGenesis failed: rpc_status=" << gres.status.status
                << " rpc_code=" << gres.status.error_code << " rpc_detail=" << gres.status.detail
                << " reply_msg=" << gres.reply.message() << "\n";
    }
    EXPECT_TRUE(gres.status.ok && gres.reply.ok());

    muon::v1::QueryConditionsSwimlanesRequest sreq;
    sreq.set_condition_set("LIVE_ONLINE");
    const auto sres = rpc.call<muon::v1::QueryConditionsSwimlanesRequest,
                               muon::v1::QueryConditionsSwimlanesResponse>(
        "config", "QueryConditionsSwimlanes", sreq, ropts);
    if (!sres.status.ok || !sres.reply.ok()) {
      std::cerr << "QueryConditionsSwimlanes failed: rpc_status=" << sres.status.status
                << " rpc_code=" << sres.status.error_code << " rpc_detail=" << sres.status.detail
                << " reply_msg=" << sres.reply.message() << "\n";
    }
    EXPECT_TRUE(sres.status.ok && sres.reply.ok());
    EXPECT_TRUE(sres.reply.series_size() >= 4);

    rpc.stop();
    host.Stop();
  }

  // 2c. Extensionless pre-initialized SQLite store + custom `.sqlite` across StationHost AND OnlinePipeApp
  const fs::path extless_db = dir.path / "extless_parent" / "my_store";
  const fs::path custom_sq_db = dir.path / "custom_sq_dir" / "custom_store.sqlite";
  {
    std::string ierr;
    EXPECT_TRUE(v3::ConditionsEditor::InitStore(
        custom_sq_db.string(), shentie_pkg.string(), "station-td21-sq", "test", ierr,
        "standalone"));
    EXPECT_TRUE(fs::is_regular_file(custom_sq_db));
  }

  for (const fs::path& db_input : {extless_db, custom_sq_db}) {
    muon::instrument::StationHostConfig hcfg{};
    hcfg.mode = muon::instrument::StationMode::kSim;
    hcfg.role = muon::instrument::StationRole::kFull;
    hcfg.db_dir = (dir.path / ("db_" + db_input.filename().string())).string();
    hcfg.work_dir = (dir.path / ("work_" + db_input.filename().string())).string();
    hcfg.conditions_db_dir = db_input.string();
    hcfg.require_lease_for_domains = false;

    muon::instrument::StationHost host(hcfg);
    std::string herr;
    EXPECT_TRUE(host.Start(herr));
    EXPECT_TRUE(fs::is_regular_file(db_input));
    EXPECT_TRUE(!fs::is_directory(db_input));
    const auto snap = host.core_host()->SnapshotStatus();
    EXPECT_TRUE(!snap.conditions_bootstrap_required);
    EXPECT_TRUE(snap.conditions_summary.conditions_db_path == db_input.string());
    host.Stop();

#if defined(MUON_TEST_HAS_ONLINE_PIPE)
    const fs::path pipe_tmp = dir.path / ("pipe_" + db_input.filename().string());
    fs::create_directories(pipe_tmp);
    const fs::path t1_toml =
        fs::path(MUON_WORKSPACE_ROOT) / "core/configs/topologies/T1_standard_muon.toml";
    const std::string slab_ep = "ipc://" + (pipe_tmp / "slab.ipc").string();
    const std::string state_ep = "ipc://" + (pipe_tmp / "state.ipc").string();
    const std::string rpc_ep = "ipc://" + (pipe_tmp / "rpc.ipc").string();

    muon::backbone::BackboneContext pctx(1);
    muon::backbone::SlabPool pool(16U, 65536U);
    muon::backbone::DataPublisher pub(
        pctx, pool, slab_ep,
        muon::backbone::DataPublisherOptions{muon::backbone::DataTransportPattern::PubSub, 64});
    pub.start();

    muon::online_pipe::OnlinePipeConfig pcfg{};
    pcfg.config_path = t1_toml.string();
    pcfg.conditions_db_dir = db_input.string();
    pcfg.slab_endpoint = slab_ep;
    pcfg.pattern = muon::backbone::DataTransportPattern::PubSub;
    pcfg.stop_on_eos = false;
    pcfg.state_pub_endpoint = state_ep;
    pcfg.rpc_endpoint = rpc_ep;
    pcfg.telemetry_period_ms = 50U;
    pcfg.quiet = true;

    std::atomic<int> app_rc{-1};
    std::string app_err;
    std::atomic<std::sig_atomic_t> stop_flag{0};
    std::thread app_thr([&]() {
      app_rc.store(muon::online_pipe::RunOnlinePipeApp(pcfg, &stop_flag, app_err),
                   std::memory_order_release);
    });

    bool pipe_ready = false;
    {
      muon::backbone::ControlClient pcli(pctx, rpc_ep);
      for (int i = 0; i < 1000; ++i) {
        if (app_rc.load(std::memory_order_acquire) != -1) break;
        if (fs::exists(pipe_tmp / "rpc.ipc")) {
          muon::backbone::ControlCallOptions copts{};
          copts.timeout = std::chrono::milliseconds(500);
          muon::v1::GetStatusRequest qreq;
          const auto r = pcli.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
              "pipeline", "GetStatus", qreq, copts);
          if (r.status.ok) {
            pipe_ready = true;
            break;
          }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
      }
      pcli.stop();
    }
    stop_flag.store(1, std::memory_order_release);
    if (app_thr.joinable()) app_thr.join();
    pub.stop();
    pctx.shutdown();
    if (!pipe_ready) {
      std::cerr << "OnlinePipeApp failed for '" << db_input.string() << "': " << app_err << "\n";
    }
    EXPECT_TRUE(pipe_ready);
#endif
  }

  std::cout << "  [PASS] TD-QUAL-21: Seamless file-or-directory --conditions-db across StationHost, ConfigService & OnlinePipeApp\n";
}

// ============================================================================
// 3. TD-QUAL-18: First-Class `muonctl fault-reset` Subcommand
// ============================================================================
void TestTdQual18MuonctlFaultReset() {
  ScratchDir dir("td18_fault_reset");
  const fs::path ipc_dir = dir.path / "ipc";
  fs::create_directories(ipc_dir);

  muon::instrument::StationHostConfig hcfg{};
  hcfg.mode = muon::instrument::StationMode::kSim;
  hcfg.role = muon::instrument::StationRole::kFull;
  hcfg.db_dir = (dir.path / "db").string();
  hcfg.work_dir = (dir.path / "work").string();
  hcfg.ipc_dir = ipc_dir.string();
  hcfg.require_lease_for_domains = false;
  hcfg.domain_tick_ms = 30U;

  muon::instrument::StationHost host(hcfg);
  std::string err;
  EXPECT_TRUE(host.Start(err));
  const std::string st_ep = host.rpc_endpoint();

  // Backward-compatibility check: `muonctl hv/gas/lv status --json` preserves `{"hv": ...}` etc.
  for (const char* dom : {"hv", "gas", "lv"}) {
    const auto st = RunMuonctl({"--json", dom, "status", "--rpc", st_ep});
    EXPECT_TRUE(st.exit_code == 0);
    const auto j = Json::parse(st.out);
    EXPECT_TRUE(j.is_object() && j.contains(dom));
  }

  // Trigger SafetyPreempt(SAFE_STANDBY) -> Safety INTERLOCKED + Lifecycle FAULT.
  {
    const auto sp =
        RunMuonctl({"--station-rpc", st_ep, "--json", "safety-preempt", "safe_standby"});
    EXPECT_TRUE(sp.exit_code == 0 && Json::parse(sp.out)["accepted"].get<bool>());
    EXPECT_TRUE(host.instrument_core()->GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT);
  }

  // `fault-reset` BEFORE `safety-ack` MUST fail non-zero!
  {
    const auto early = RunMuonctl({"--station-rpc", st_ep, "--json", "fault-reset"});
    EXPECT_TRUE(early.exit_code != 0);
    EXPECT_TRUE(host.instrument_core()->GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT);
  }

  // `safety-ack` clears Safety interlock while Lifecycle stays FAULT.
  {
    const auto ack = RunMuonctl({"--station-rpc", st_ep, "--json", "safety-ack"});
    EXPECT_TRUE(ack.exit_code == 0 && Json::parse(ack.out)["accepted"].get<bool>());
    EXPECT_TRUE(host.instrument_core()->GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT);
  }

  // Acquire manual Operator authority token; `fault-reset` without token fails, with `--token` succeeds!
  std::string op_token;
  {
    const auto acq =
        RunMuonctl({"--station-rpc", st_ep, "--json", "lease", "acquire", "--holder", "op_td18"});
    EXPECT_TRUE(acq.exit_code == 0);
    const auto aj = Json::parse(acq.out);
    EXPECT_TRUE(aj["granted"].get<bool>());
    op_token = aj["authority_token"].get<std::string>();
    EXPECT_TRUE(!op_token.empty());

    const auto no_tok = RunMuonctl({"--station-rpc", st_ep, "--json", "fault-reset"});
    EXPECT_TRUE(no_tok.exit_code != 0);

    const auto ok_reset = RunMuonctl(
        {"--station-rpc", st_ep, "fault-reset", "--token", op_token, "--reason", "op_cleared"});
    EXPECT_TRUE(ok_reset.exit_code == 0);
    EXPECT_TRUE(ok_reset.out.find("ACCEPTED") != std::string::npos);
    EXPECT_TRUE(host.instrument_core()->GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE);
  }

  // Latch fault again while `op_token` is STILL held, clear safety, and recover via local `--break-glass`!
  {
    EXPECT_TRUE(RunMuonctl({"--station-rpc", st_ep, "safety-preempt", "safe_standby"}).exit_code ==
                0);
    EXPECT_TRUE(RunMuonctl({"--station-rpc", st_ep, "safety-ack"}).exit_code == 0);
    EXPECT_TRUE(host.instrument_core()->GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT);

    const std::string bg_j = (dir.path / "bg_fault_reset.jsonl").string();
    const auto bg_fr = RunMuonctl({"--station-rpc", st_ep, "--break-glass",
                                   "--break-glass-reason", "emergency_fault_clear",
                                   "--break-glass-journal", bg_j, "--json", "fault-reset"});
    EXPECT_TRUE(bg_fr.exit_code == 0);
    const auto rj = Json::parse(bg_fr.out);
    EXPECT_TRUE(rj["accepted"].get<bool>());
    EXPECT_TRUE(host.instrument_core()->GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE);

    struct stat st{};
    EXPECT_TRUE(::stat(bg_j.c_str(), &st) == 0 && (st.st_mode & 0777) == 0600);
  }

  host.Stop();

  // `--url` Gateway HTTP RPC tunnel test (`POST /api/v1/rpc/instrument/FaultReset`)
  {
    asio::io_context io;
    asio::ip::tcp::acceptor acc(io, asio::ip::tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
    const std::uint16_t port = acc.local_endpoint().port();

    std::atomic<bool> next_accepted{true};
    std::mutex req_mu;
    std::string last_path;
    std::string last_auth_hdr;
    Json last_body;

    auto serve_one = [&]() {
      asio::ip::tcp::socket sock(io);
      acc.accept(sock);
      asio::streambuf buf;
      asio::error_code ec;
      asio::read_until(sock, buf, "\r\n\r\n", ec);
      std::istream is(&buf);
      std::string req_line;
      std::getline(is, req_line);
      std::istringstream rls(req_line);
      std::string method, path;
      rls >> method >> path;

      std::size_t content_len = 0U;
      std::string auth_hdr;
      std::string hline;
      while (std::getline(is, hline) && hline != "\r" && !hline.empty()) {
        if (hline.back() == '\r') hline.pop_back();
        if (hline.rfind("Content-Length:", 0U) == 0U || hline.rfind("content-length:", 0U) == 0U) {
          content_len = static_cast<std::size_t>(std::stoul(hline.substr(15U)));
        } else if (hline.rfind("Authorization:", 0U) == 0U ||
                   hline.rfind("authorization:", 0U) == 0U) {
          auth_hdr = hline.substr(14U);
          while (!auth_hdr.empty() && auth_hdr.front() == ' ') auth_hdr.erase(0U, 1U);
        }
      }
      std::string body_str(content_len, '\0');
      const std::size_t in_buf = std::min(content_len, buf.size());
      if (in_buf > 0U) {
        is.read(body_str.data(), static_cast<std::streamsize>(in_buf));
      }
      if (in_buf < content_len) {
        asio::read(sock, asio::buffer(body_str.data() + in_buf, content_len - in_buf), ec);
      }

      {
        std::lock_guard<std::mutex> lk(req_mu);
        last_path = path;
        last_auth_hdr = auth_hdr;
        last_body = Json::parse(body_str, nullptr, false);
      }

      const bool acc_val = next_accepted.load(std::memory_order_acquire);
      const std::string resp_json =
          Json{{"accepted", acc_val},
               {"state", acc_val ? "IDLE" : "FAULT"},
               {"error_code", acc_val ? "" : "ERROR_CODE_FAULT_LATCHED"},
               {"message", acc_val ? "Fault cleared via gateway" : "Fault cause active"}}
              .dump();
      std::ostringstream oss;
      oss << "HTTP/1.1 200 OK\r\n"
          << "Content-Type: application/json\r\n"
          << "Content-Length: " << resp_json.size() << "\r\n"
          << "Connection: close\r\n\r\n"
          << resp_json;
      const std::string wire = oss.str();
      asio::write(sock, asio::buffer(wire), ec);
      sock.close(ec);
    };

    const std::string gw_url = "http://127.0.0.1:" + std::to_string(port);

    // Accepted = true -> exit 0
    std::thread t1(serve_one);
    const auto r_ok =
        RunMuonctl({"--url", gw_url, "--token", "gw-bearer-123", "--json", "fault-reset",
                    "--lease-token", "lease-tok-456", "--reason", "gw_fault_reset"});
    t1.join();
    EXPECT_TRUE(r_ok.exit_code == 0);
    EXPECT_TRUE(Json::parse(r_ok.out)["accepted"].get<bool>());
    {
      std::lock_guard<std::mutex> lk(req_mu);
      EXPECT_TRUE(last_path == "/api/v1/rpc/instrument/FaultReset");
      EXPECT_TRUE(last_auth_hdr == "Bearer gw-bearer-123");
      EXPECT_TRUE(last_body["reason"] == "gw_fault_reset");
      EXPECT_TRUE(last_body["authority_token"] == "lease-tok-456");
    }

    // Accepted = false (even on HTTP 200 CommandResponse) -> exit non-zero!
    next_accepted.store(false, std::memory_order_release);
    std::thread t2(serve_one);
    const auto r_rej = RunMuonctl({"--url", gw_url, "--token", "gw-bearer-123", "fault-reset"});
    t2.join();
    EXPECT_TRUE(r_rej.exit_code != 0);
    EXPECT_TRUE(r_rej.out.find("REJECTED") != std::string::npos);
  }

  std::cout << "  [PASS] TD-QUAL-18: First-class `muonctl fault-reset` (IPC, lease token, break-glass & Gateway HTTP tunnel)\n";
}

// ============================================================================
// 4. TD-QUAL-17: Forward Top-Level `muonctl --break-glass` into `daq`
// ============================================================================
void TestTdQual17MuonctlBreakGlassDaqForwarding() {
  ScratchDir dir("td17_bg_daq");
  const std::string daq_ep = "ipc://" + (dir.path / "muon-daq.control.ipc").string();
  const std::string replay_ep = "ipc://" + (dir.path / "unused-replay.control.ipc").string();
  const std::string dead_station_ep = "ipc://" + (dir.path / "unused-station.control.ipc").string();
  const std::string bg_journal = (dir.path / "daq_bg_journal.jsonl").string();

  muon::backbone::BackboneContext ctx(1);
  muon::backbone::ControlNodeHost nh(ctx);
  auto& srv = nh.add_endpoint("daq", daq_ep);

  std::mutex call_mu;
  std::string last_method;
  std::string last_auth_source;
  muon::v1::DaqConfigureRequest last_cfg;
  muon::v1::DaqStartRunRequest last_start;
  muon::v1::DaqStopRunRequest last_stop;

  srv.register_handler<muon::v1::GetStatusRequest, muon::v1::DaqStatus>(
      "daq", "GetStatus",
      [&](const muon::backbone::ControlContext& rctx, const muon::v1::GetStatusRequest&,
          muon::v1::DaqStatus& rep) {
        std::lock_guard<std::mutex> lk(call_mu);
        last_method = "GetStatus";
        last_auth_source = rctx.auth_source;
        rep.mutable_identity()->set_domain("daq");
        rep.set_state(muon::v1::DAQ_STATE_CONFIGURED);
        rep.set_health(muon::v1::HEALTH_OK);
        return muon::backbone::ControlStatus::Ok();
      });

  srv.register_handler<muon::v1::DaqConfigureRequest, muon::v1::CommandResponse>(
      "daq", "Configure",
      [&](const muon::backbone::ControlContext& rctx, const muon::v1::DaqConfigureRequest& req,
          muon::v1::CommandResponse& rep) {
        std::lock_guard<std::mutex> lk(call_mu);
        last_method = "Configure";
        last_auth_source = rctx.auth_source;
        last_cfg = req;
        rep.set_accepted(true);
        rep.set_state("configured");
        return muon::backbone::ControlStatus::Ok();
      });

  srv.register_handler<muon::v1::DaqStartRunRequest, muon::v1::CommandResponse>(
      "daq", "StartRun",
      [&](const muon::backbone::ControlContext& rctx, const muon::v1::DaqStartRunRequest& req,
          muon::v1::CommandResponse& rep) {
        std::lock_guard<std::mutex> lk(call_mu);
        last_method = "StartRun";
        last_auth_source = rctx.auth_source;
        last_start = req;
        rep.set_accepted(true);
        rep.set_state("running");
        return muon::backbone::ControlStatus::Ok();
      });

  srv.register_handler<muon::v1::DaqStopRunRequest, muon::v1::CommandResponse>(
      "daq", "StopRun",
      [&](const muon::backbone::ControlContext& rctx, const muon::v1::DaqStopRunRequest& req,
          muon::v1::CommandResponse& rep) {
        std::lock_guard<std::mutex> lk(call_mu);
        last_method = "StopRun";
        last_auth_source = rctx.auth_source;
        last_stop = req;
        rep.set_accepted(true);
        rep.set_state("configured");
        return muon::backbone::ControlStatus::Ok();
      });

  srv.register_handler<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
      "daq", "ManageLease",
      [&](const muon::backbone::ControlContext& rctx, const muon::v1::ManageLeaseRequest&,
          muon::v1::ManageLeaseResponse& rep) {
        std::lock_guard<std::mutex> lk(call_mu);
        last_method = "ManageLease";
        last_auth_source = rctx.auth_source;
        rep.set_ok(true);
        rep.mutable_lease()->set_holder("station");
        return muon::backbone::ControlStatus::Ok();
      });

  const std::string rep_svc_ep = "ipc://" + (dir.path / "live-replay.control.ipc").string();
  nh.add_endpoint("replay", rep_svc_ep)
      .register_handler<muon::v1::GetStatusRequest, muon::v1::ReplayStatus>(
          "replay", "GetReplayStatus",
          [&](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
              muon::v1::ReplayStatus& rep) {
            rep.set_state(muon::v1::DAQ_STATE_IDLE);
            rep.set_health(muon::v1::HEALTH_OK);
            return muon::backbone::ControlStatus::Ok();
          });

  std::atomic<int> station_bg_notifications{0};
  const std::string live_station_ep = "ipc://" + (dir.path / "live-station.control.ipc").string();
  auto& st_srv = nh.add_endpoint("station", live_station_ep);
  st_srv.register_handler<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
      "instrument", "RequestAuthority",
      [&](const muon::backbone::ControlContext&, const muon::v1::RequestAuthorityRequest&,
          muon::v1::RequestAuthorityResponse& rep) {
        station_bg_notifications.fetch_add(1, std::memory_order_acq_rel);
        rep.set_granted(true);
        rep.set_authority_token("bg-tmp-tok");
        return muon::backbone::ControlStatus::Ok();
      });
  st_srv.register_handler<muon::v1::ReleaseAuthorityRequest, muon::v1::ReleaseAuthorityResponse>(
      "instrument", "ReleaseAuthority",
      [&](const muon::backbone::ControlContext&, const muon::v1::ReleaseAuthorityRequest&,
          muon::v1::ReleaseAuthorityResponse& rep) {
        rep.set_released(true);
        return muon::backbone::ControlStatus::Ok();
      });

  nh.start_all();

  // 4a. Top-level `muonctl --break-glass daq status` (no --break-glass-reason needed, calls GetStatus!)
  {
    const auto r = RunMuonctl({"--daq-rpc", daq_ep, "--station-rpc", dead_station_ep,
                               "--break-glass", "--json", "daq", "status"});
    EXPECT_TRUE(r.exit_code == 0);
    EXPECT_TRUE(Json::parse(r.out)["state"] == "configured");
    std::lock_guard<std::mutex> lk(call_mu);
    EXPECT_TRUE(last_method == "GetStatus");
    EXPECT_TRUE(last_auth_source == "local_break_glass");
  }

  // 4b. Top-level `muonctl --break-glass daq configure ...` forwards all symmetric DaqHmi flags + break-glass!
  {
    const auto r = RunMuonctl({"--daq-rpc", daq_ep, "--station-rpc", dead_station_ep,
                               "--break-glass-journal", bg_journal, "--break-glass", "--json",
                               "daq", "configure", "--mode", "cosmic", "--fired-strips", "2",
                               "--adc-gain-code", "16", "--no-record-mcap"});
    EXPECT_TRUE(r.exit_code == 0);
    EXPECT_TRUE(Json::parse(r.out)["accepted"].get<bool>());
    std::lock_guard<std::mutex> lk(call_mu);
    EXPECT_TRUE(last_method == "Configure");
    EXPECT_TRUE(last_auth_source == "local_break_glass");
    EXPECT_TRUE(last_cfg.fired_strips() == 2U);
    EXPECT_TRUE(last_cfg.adc_gain_code() == 16U);
    EXPECT_TRUE(last_cfg.extra_params().at("recording_enabled") == "false");
  }

  // 4c. Top-level `muonctl --break-glass --break-glass-reason <R> daq start-run ...`
  //     does NOT pass unknown `--break-glass-reason` to DaqHmi, calls StartRun, and writes 0600 journal!
  {
    const auto r = RunMuonctl({"--daq-rpc", daq_ep, "--replay-rpc", replay_ep, "--station-rpc",
                               dead_station_ep, "--break-glass-journal", bg_journal,
                               "--break-glass", "--break-glass-reason", "bench_bringup", "--json",
                               "daq", "start-run", "--mode", "cosmic", "--threshold-count", "3",
                               "--no-record-mcap"});
    EXPECT_TRUE(r.exit_code == 0);
    EXPECT_TRUE(Json::parse(r.out)["accepted"].get<bool>());
    {
      std::lock_guard<std::mutex> lk(call_mu);
      EXPECT_TRUE(last_method == "StartRun");
      EXPECT_TRUE(last_auth_source == "local_break_glass");
      EXPECT_TRUE(last_start.threshold_count() == 3U);
      EXPECT_TRUE(!last_start.record_mcap());
    }
    struct stat st{};
    EXPECT_TRUE(::stat(bg_journal.c_str(), &st) == 0 && (st.st_mode & 0777) == 0600);
    std::ifstream jfs(bg_journal);
    const std::string jcontent((std::istreambuf_iterator<char>(jfs)),
                               std::istreambuf_iterator<char>());
    EXPECT_TRUE(jcontent.find("bench_bringup") != std::string::npos);
  }

  // 4d. Top-level `muonctl --break-glass --break-glass-reason <R> daq stop` forwards `--reason <R>` to StopRun!
  {
    const auto r = RunMuonctl({"--daq-rpc", daq_ep, "--station-rpc", dead_station_ep,
                               "--break-glass-journal", bg_journal, "--break-glass",
                               "--break-glass-reason", "emergency_daq_stop", "--json", "daq",
                               "stop"});
    EXPECT_TRUE(r.exit_code == 0);
    std::lock_guard<std::mutex> lk(call_mu);
    EXPECT_TRUE(last_method == "StopRun");
    EXPECT_TRUE(last_auth_source == "local_break_glass");
    EXPECT_TRUE(last_stop.reason() == "emergency_daq_stop");
  }

  // 4e. Duplicate `--break-glass` before AND after `daq` deduplicates cleanly; non-local tcp:// rejected!
  {
    const auto dup = RunMuonctl({"--daq-rpc", daq_ep, "--station-rpc", dead_station_ep,
                                 "--break-glass", "--json", "daq", "--break-glass", "status"});
    EXPECT_TRUE(dup.exit_code == 0);

    const auto bad_tcp = RunMuonctl(
        {"--station-rpc", dead_station_ep, "--break-glass-journal", bg_journal, "--break-glass",
         "--json", "daq", "--control-endpoint", "tcp://127.0.0.1:19999", "stop-run"});
    EXPECT_TRUE(bad_tcp.exit_code != 0);
    EXPECT_TRUE(bad_tcp.out.find("BREAK_GLASS_LOCAL_ONLY") != std::string::npos);
  }

  // 4f. Read-only two-word DAQ subverbs (`daq lease status`, `daq lease get`, `daq replay status`)
  //     with `--break-glass` MUST NOT write break-glass journal or notify stationd!
  {
    const std::string ro_journal = (dir.path / "ro_should_not_exist.jsonl").string();
    station_bg_notifications.store(0, std::memory_order_release);

    const auto ls = RunMuonctl({"--daq-rpc", daq_ep, "--station-rpc", live_station_ep,
                                "--break-glass-journal", ro_journal, "--break-glass", "--json",
                                "daq", "lease", "status"});
    EXPECT_TRUE(ls.exit_code == 0);
    const auto lg = RunMuonctl({"--daq-rpc", daq_ep, "--station-rpc", live_station_ep,
                                "--break-glass-journal", ro_journal, "--break-glass", "--json",
                                "daq", "lease", "get"});
    EXPECT_TRUE(lg.exit_code == 0);
    const auto rs = RunMuonctl({"--station-rpc", live_station_ep, "--break-glass-journal",
                                ro_journal, "--break-glass", "--json", "daq",
                                "--control-endpoint", rep_svc_ep, "replay", "status"});
    EXPECT_TRUE(rs.exit_code == 0);

    EXPECT_TRUE(!fs::exists(ro_journal));
    EXPECT_TRUE(station_bg_notifications.load(std::memory_order_acquire) == 0);
  }

  // 4g. Inline `muonctl daq --break-glass stop-run --reason <R>` records `<R>` in 0600 journal!
  {
    const std::string inl_journal = (dir.path / "inline_bg_reason.jsonl").string();
    const auto r = RunMuonctl({"--daq-rpc", daq_ep, "--station-rpc", live_station_ep,
                               "--break-glass-journal", inl_journal, "--json", "daq",
                               "--break-glass", "stop-run", "--reason", "inline_stop_reason"});
    EXPECT_TRUE(r.exit_code == 0);
    std::ifstream ifs(inl_journal);
    const std::string jtxt((std::istreambuf_iterator<char>(ifs)), std::istreambuf_iterator<char>());
    EXPECT_TRUE(jtxt.find("inline_stop_reason") != std::string::npos);
    EXPECT_TRUE(station_bg_notifications.load(std::memory_order_acquire) == 1);
  }

  // 4h. Remote `muonctl --url <gw> daq configure|start-run` accepts all symmetric TD-QUAL-17 aliases!
  {
    asio::io_context io;
    asio::ip::tcp::acceptor acc(
        io, asio::ip::tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
    const std::string gw_url = "http://127.0.0.1:" + std::to_string(acc.local_endpoint().port());
    Json captured_req;
    std::string captured_path;

    auto serve_daq_rpc = [&]() {
      asio::ip::tcp::socket sock(io);
      acc.accept(sock);
      asio::streambuf buf;
      asio::error_code ec;
      asio::read_until(sock, buf, "\r\n\r\n", ec);
      std::istream is(&buf);
      std::string req_line;
      std::getline(is, req_line);
      std::istringstream rls(req_line);
      std::string m;
      rls >> m >> captured_path;
      std::size_t clen = 0U;
      std::string hl;
      while (std::getline(is, hl) && hl != "\r" && !hl.empty()) {
        if (hl.back() == '\r') hl.pop_back();
        if (hl.rfind("Content-Length:", 0U) == 0U || hl.rfind("content-length:", 0U) == 0U) {
          clen = static_cast<std::size_t>(std::stoul(hl.substr(15U)));
        }
      }
      std::string bstr(clen, '\0');
      const std::size_t ready = std::min(clen, buf.size());
      if (ready > 0U) is.read(bstr.data(), static_cast<std::streamsize>(ready));
      if (ready < clen) asio::read(sock, asio::buffer(bstr.data() + ready, clen - ready), ec);
      captured_req = Json::parse(bstr, nullptr, false);

      const std::string resp = R"({"accepted":true,"state":"running"})";
      std::ostringstream oss;
      oss << "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "
          << resp.size() << "\r\nConnection: close\r\n\r\n"
          << resp;
      const std::string wire = oss.str();
      asio::write(sock, asio::buffer(wire), ec);
      sock.close(ec);
    };

    std::thread t_cfg(serve_daq_rpc);
    const auto r_cfg = RunMuonctl(
        {"--url", gw_url, "--json", "daq", "configure", "--work-mode", "cosmic", "--fired-strips",
         "2", "--threshold-file", "/tmp/th.csv", "--data-dir", "/tmp/mcap", "--recording",
         "false"});
    t_cfg.join();
    EXPECT_TRUE(r_cfg.exit_code == 0);
    EXPECT_TRUE(captured_path == "/api/v1/rpc/daq/Configure");
    EXPECT_TRUE(captured_req["fired_strips"] == 2);
    EXPECT_TRUE(captured_req["thresholds_file"] == "/tmp/th.csv");
    EXPECT_TRUE(captured_req["data_dir"] == "/tmp/mcap");
    EXPECT_TRUE(captured_req["extra_params"]["work_mode"] == "cosmic");
    EXPECT_TRUE(captured_req["extra_params"]["recording_enabled"] == "false");

    std::thread t_sr(serve_daq_rpc);
    const auto r_sr = RunMuonctl(
        {"--url", gw_url, "--json", "daq", "start-run", "--work-mode", "cosmic", "--fired-strips",
         "3", "--threshold-file", "/tmp/th2.csv", "--data-dir", "/tmp/mcap2", "--recording",
         "true"});
    t_sr.join();
    EXPECT_TRUE(r_sr.exit_code == 0);
    EXPECT_TRUE(captured_path == "/api/v1/rpc/daq/StartRun");
    EXPECT_TRUE(captured_req["mode"] == "DAQ_MODE_COSMIC");
    EXPECT_TRUE(captured_req["threshold_count"] == 3);
    EXPECT_TRUE(captured_req["threshold_csv_path"] == "/tmp/th2.csv");
    EXPECT_TRUE(captured_req["mcap_output_dir"] == "/tmp/mcap2");
    EXPECT_TRUE(captured_req["record_mcap"] == true);
  }

  nh.stop_all();
  ctx.shutdown();
  std::cout << "  [PASS] TD-QUAL-17: Top-level `muonctl --break-glass` forwarding into `Muon::DaqHmi`\n";
}

// ============================================================================
// 5. TD-QUAL-23: ConditionsBridge::EnsureInitGenesis Nominal Gas & Type Parity
// ============================================================================
void TestTdQual23EnsureInitGenesisNominalGasState() {
  namespace v3 = muon::conditions::v3;
  v3::RegisterBuiltinConditionTypes();

  ScratchDir dir("td23_genesis");
  const fs::path shentie_pkg =
      fs::path(MUON_WORKSPACE_ROOT) / "core/configs/conditions/shentie";
  EXPECT_TRUE(fs::is_directory(shentie_pkg));

  muon::instrument::ConditionsBridge bridge;
  const std::string store_dir = (dir.path / "cond_store").string();
  const std::string station_id = "st-td23-bridge";
  std::string err;
  EXPECT_TRUE(bridge.Open(store_dir, station_id, err));
  EXPECT_TRUE(bridge.EnsureInitGenesis(shentie_pkg.string(), station_id, "td23_test", err));
  const std::string db_path = v3::ResolveConditionsDbFilePath(store_dir, false);
  bridge.Close();

  v3::ConditionsBindingConfig bcfg{};
  bcfg.db_path = db_path;
  std::unique_ptr<v3::ConditionsProvider> prov;
  EXPECT_TRUE(v3::ConditionsProvider::Open(bcfg, prov, err));
  std::shared_ptr<const v3::ConditionsSlice> slice;
  EXPECT_TRUE(prov->AcquireSlice(0, slice, err));
  EXPECT_TRUE(slice != nullptr);

  const auto gslot = prov->ResolveSlot(v3::GasOperatingState::kTypeId);
  const auto gas = slice->Get<v3::GasOperatingState>(gslot);
  const auto gain = slice->GetDerived<v3::PlanarGasGainTable>();
  EXPECT_TRUE(gas != nullptr);
  EXPECT_TRUE(gain != nullptr);
  EXPECT_TRUE(gas->hv_state == "on");
  EXPECT_TRUE(gain->relative_gain_per_chamber.size() == 3U);
  for (double g : gain->relative_gain_per_chamber) {
    EXPECT_TRUE(std::abs(g - 1.0) < 1e-6);
  }
  std::cout << "  [PASS] TD-QUAL-23: ConditionsBridge::EnsureInitGenesis seeds nominal t=0 gas.operating_state\n";
}

}  // namespace

int main(int argc, char** argv) {
  std::string filter;
  if (argc > 1 && argv[1] != nullptr) {
    filter = argv[1];
  }

  auto wants = [&](std::string_view tag) {
    return filter.empty() || filter.find(tag) != std::string::npos;
  };

  int ran = 0;
  if (wants("TD-QUAL-22")) {
    TestTdQual22GasSafeStandbyDecoupling();
    ++ran;
  }
  if (wants("TD-QUAL-21")) {
    TestTdQual21ConditionsDbFileOrDir();
    ++ran;
  }
  if (wants("TD-QUAL-18")) {
    TestTdQual18MuonctlFaultReset();
    ++ran;
  }
  if (wants("TD-QUAL-17")) {
    TestTdQual17MuonctlBreakGlassDaqForwarding();
    ++ran;
  }
  if (wants("TD-QUAL-23")) {
    TestTdQual23EnsureInitGenesisNominalGasState();
    ++ran;
  }
  EXPECT_TRUE(ran > 0);
  return 0;
}
