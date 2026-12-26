#include "muon/backbone/backbone.hh"
#include "muon/config_service/station_config_service.hh"
#include "muon/domains/domain_server.hh"
#include "muon/instrument/instrument_coordinator.hh"
#include "muon/instrument/safety_supervisor_service.hh"
#include "muon/instrument/station_host.hh"
#include "muon/instrument/station_poller.hh"

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include "muon/instrument_core/control_statechart.hh"
#include "muon/instrument_core/guard_evaluator.hh"
#include "muon/instrument_core/instrument_core.hh"
#include "muon/instrument_core/instrument_journal.hh"
#include "muon/instrument_core/recipe_components.hh"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/instrument_control.pb.h"

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#define EXPECT_TRUE(cond)                                                          \
  do {                                                                             \
    if (!(cond)) {                                                                 \
      std::cerr << "FAIL [" << __FILE__ << ":" << __LINE__ << "]: " #cond << "\n"; \
      std::exit(1);                                                                \
    }                                                                              \
  } while (0)

namespace {

namespace fs = std::filesystem;
using namespace muon::instrument_core;

struct ScopedTempDir {
  fs::path path;
  explicit ScopedTempDir(std::string_view tag)
      : path(fs::path("/tmp") /
             (std::string(tag) + "_" + std::to_string(static_cast<long>(::getpid())))) {
    std::error_code ec;
    fs::remove_all(path, ec);
    fs::create_directories(path, ec);
  }
  ~ScopedTempDir() {
    std::error_code ec;
    fs::remove_all(path, ec);
  }
};

void WriteFileText(const fs::path& p, std::string_view text) {
  std::error_code ec;
  fs::create_directories(p.parent_path(), ec);
  std::ofstream ofs(p, std::ios::binary | std::ios::trunc);
  ofs.write(text.data(), static_cast<std::streamsize>(text.size()));
}

template <typename Pred>
bool WaitUntil(Pred&& pred, int timeout_ms) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
  }
  return pred();
}

class MockDaqPort final : public IDaqPort {
 public:
  std::mutex mu;
  std::string state{"idle"};
  bool lease_active{false};
  std::string lease_holder{};
  std::string lease_token{"mock-daq-lease-1"};
  int start_calls{0};
  int stop_calls{0};
  int configure_calls{0};
  std::vector<std::string> call_log;
  std::atomic<int> transition_reads_remaining{0};
  std::string target_after_transition{"configured"};
  std::string current_run_dir{};

  DaqPortStatus GetStatus() override {
    std::lock_guard<std::mutex> lk(mu);
    if (transition_reads_remaining.load(std::memory_order_acquire) > 0) {
      if (transition_reads_remaining.fetch_sub(1, std::memory_order_acq_rel) <= 1) {
        state = target_after_transition;
      }
    }
    DaqPortStatus st{};
    st.configured = true;
    st.ok = true;
    st.fresh = true;
    st.state = state;
    st.health = "ok";
    st.valid_frames = 120;
    st.current_run_id = (state == "running") ? "run-mock-01" : "";
    st.current_run_dir = current_run_dir;
    return st;
  }

  DaqPortRunManifest GetCurrentRun() override {
    std::lock_guard<std::mutex> lk(mu);
    DaqPortRunManifest m{};
    m.run_id = "run-mock-01";
    m.run_dir = current_run_dir;
    return m;
  }

  DomainLeaseInfo AcquireLease(const std::string& holder,
                               std::uint32_t ttl_seconds,
                               const std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    lease_active = true;
    lease_holder = holder;
    return {true, "daq", holder, lease_token, ttl_seconds, true, false, ""};
  }

  DomainLeaseInfo RenewLease(const std::string& token, std::uint32_t ttl_seconds) override {
    std::lock_guard<std::mutex> lk(mu);
    const bool match = lease_active && token == lease_token;
    return {match, "daq", lease_holder, token, ttl_seconds, match, false, match ? "" : "bad token"};
  }

  DomainLeaseInfo ReleaseLease(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    lease_active = false;
    lease_holder.clear();
    return {true, "daq", "", "", 0U, false, false, ""};
  }

  DaqPortCommandResult Connect(const std::string& lease_token_in) override {
    std::lock_guard<std::mutex> lk(mu);
    if (lease_active && lease_token_in != lease_token) {
      return {false, true, 423, "LEASE_REQUIRED", "locked", state, state};
    }
    call_log.push_back("connect");
    const std::string prev = state;
    if (state == "idle") state = "connected";
    return {true, false, 200, "", "", prev, state};
  }

  DaqPortCommandResult Configure(const DaqPortConfigureParams&,
                                 const std::string& lease_token_in) override {
    std::lock_guard<std::mutex> lk(mu);
    if (lease_active && lease_token_in != lease_token) {
      return {false, true, 423, "LEASE_REQUIRED", "locked", state, state};
    }
    ++configure_calls;
    call_log.push_back("configure");
    const std::string prev = state;
    state = "configured";
    return {true, false, 200, "", "", prev, state};
  }

  DaqPortCommandResult Start(const std::string& lease_token_in) override {
    std::lock_guard<std::mutex> lk(mu);
    if (lease_active && lease_token_in != lease_token) {
      return {false, true, 423, "LEASE_REQUIRED", "locked", state, state};
    }
    ++start_calls;
    call_log.push_back("start");
    const std::string prev = state;
    state = "running";
    return {true, false, 200, "", "", prev, state};
  }

  DaqPortCommandResult Stop(const std::string& lease_token_in) override {
    std::lock_guard<std::mutex> lk(mu);
    if (lease_active && lease_token_in != lease_token) {
      return {false, true, 423, "LEASE_REQUIRED", "locked", state, state};
    }
    ++stop_calls;
    call_log.push_back("stop");
    const std::string prev = state;
    state = "configured";
    return {true, false, 200, "", "", prev, state};
  }

  DaqPortCommandResult Abort(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    call_log.push_back("abort");
    const std::string prev = state;
    state = "idle";
    return {true, false, 200, "", "", prev, state};
  }

  DaqPortCommandResult Reset(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    call_log.push_back("reset");
    const std::string prev = state;
    state = "idle";
    return {true, false, 200, "", "", prev, state};
  }
};

class MockDomainPort final : public IDomainPort {
 public:
  explicit MockDomainPort(std::string dom) : domain_(std::move(dom)) {}

  std::string domain_id() const override { return domain_; }

  DomainLeaseInfo ManageLease(muon::v1::LeaseAction action,
                              const std::string& holder,
                              std::uint32_t ttl_seconds,
                              const std::string& token,
                              const std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    if (action == muon::v1::LEASE_ACTION_RELEASE) {
      lease_active = false;
      return {true, domain_, "", "", 0U, false, false, ""};
    }
    if (action == muon::v1::LEASE_ACTION_FORCE_RECLAIM) {
      ++force_reclaim_calls;
      lease_active = true;
      lease_holder = holder;
      return {true, domain_, holder,
              reclaim_token.empty() ? (domain_ + "-lease") : reclaim_token,
              ttl_seconds, true, false, ""};
    }
    lease_active = true;
    lease_holder = holder;
    return {true, domain_, holder, token.empty() ? (domain_ + "-lease") : token, ttl_seconds, true,
            false, ""};
  }

  DomainPortCommandResult ExecuteDomainCommand(const muon::v1::DomainCommandRequest& req,
                                               const std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    executed_cases.push_back(req.command_case());
    if (req.command_case() == muon::v1::DomainCommandRequest::kHvClearTrip) {
      hv_tripped = false;
    }
    return {true, false, 200, "", domain_ + " ok", "ok", "ok", "executed"};
  }

  DomainPortCommandResult SafetyPreempt(muon::v1::SafetyPreemptionVerb,
                                        const std::string&,
                                        const std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    ++safety_preempts;
    return {true, false, 200, "", "preempted", "on", "standby", "safety_preempt"};
  }

  DomainPortCommandResult SetBypass(const muon::v1::SetBypassRequest& req,
                                    const std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    bypass_enabled = req.enable();
    return {true, false, 200, "", "bypass updated", "normal", "bypassed", "set_bypass"};
  }

  std::mutex mu;
  std::string domain_;
  bool lease_active{false};
  std::string lease_holder{};
  bool hv_tripped{false};
  int safety_preempts{0};
  int force_reclaim_calls{0};
  std::string reclaim_token{};
  bool bypass_enabled{false};
  std::vector<muon::v1::DomainCommandRequest::CommandCase> executed_cases;
};

class MockDqmPort final : public IDqmPort {
 public:
  std::mutex mu;
  bool ok{true};
  double trigger_rate_1s_hz{12.0};
  double trigger_rate_10s_hz{12.0};
  std::uint64_t frames{200};
  std::string health{"ok"};
  std::string qc_status{"PASS"};

  DqmPortStatus GetStatus() override {
    std::lock_guard<std::mutex> lk(mu);
    DqmPortStatus out{};
    out.ok = ok;
    out.health = health;
    out.frames = frames;
    out.valid_frames = frames;
    out.trigger_rate_1s_hz = trigger_rate_1s_hz;
    out.trigger_rate_10s_hz = trigger_rate_10s_hz;
    out.live_qc_usability_status = qc_status;
    return out;
  }
};

class MockCalibrationPort final : public ICalibrationPort {
 public:
  std::mutex mu;
  int build_count{0};
  bool fail_commit_canary{false};
  CalibThresholdEpochState last_recorded{};

  CalibBaselineResult ExtractBaseline(const CalibBaselineRequest& req) override {
    if (!req.out_csv.empty()) WriteFileText(req.out_csv, "ch,mean,sigma\n0,100,1.2\n");
    if (!req.out_meta.empty()) WriteFileText(req.out_meta, "{\"ok\":true}\n");
    CalibBaselineResult r{};
    r.ok = true;
    r.out_csv = req.out_csv;
    r.out_meta = req.out_meta;
    r.sha256 = "ped-sha-" + std::to_string(build_count + 1);
    r.frames_processed = 100;
    r.channels_fitted = 64;
    r.median_mean_adc = 100.0 + static_cast<double>(build_count) * 55.0;
    r.median_sigma_adc = 1.2 + static_cast<double>(build_count) * 0.5;
    return r;
  }

  CalibThresholdResult BuildThresholds(const CalibThresholdRequest& req) override {
    std::lock_guard<std::mutex> lk(mu);
    ++build_count;
    if (!req.out_csv.empty()) WriteFileText(req.out_csv, "ch,thr\n0,105\n");
    if (!req.out_meta.empty()) WriteFileText(req.out_meta, "{\"ok\":true}\n");
    if (!req.daq_th_csv.empty()) {
      WriteFileText(req.daq_th_csv, "ch,thr\n0," + std::to_string(100 + build_count) + "\n");
    }
    CalibThresholdResult r{};
    r.ok = true;
    r.out_csv = req.out_csv;
    r.out_meta = req.out_meta;
    r.daq_th_csv = req.daq_th_csv;
    r.sha256 = "candsha" + std::string(6, '0' + static_cast<char>(build_count % 10));
    r.plane_budget_ok = true;
    return r;
  }

  bool RecordThresholdEpoch(const CalibThresholdEpochState& st,
                            const std::string&,
                            std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    last_recorded = st;
    return true;
  }

  bool CommitCanaryPedestalAndThresholdOnline(
      std::uint64_t,
      const std::string&,
      const std::string&,
      const std::string&,
      const std::string&,
      const std::string&,
      const CalibThresholdEpochState&,
      std::string&,
      std::string&,
      std::string& error_out) override {
    std::lock_guard<std::mutex> lk(mu);
    if (fail_commit_canary) {
      error_out = "simulated CommitCanaryPedestalAndThresholdOnline DB failure";
      return false;
    }
    return true;
  }
};

// Test 1: 4-region ControlStatechart + multi-reason Paused + Operator/Maintenance TTL auto-revert.
void TestControlStatechartRegionsAndTtl() {
  ControlStatechart sc;
  auto snap = sc.Snapshot();
  EXPECT_TRUE(snap.authority == muon::v1::AUTHORITY_KIND_AUTONOMOUS);
  EXPECT_TRUE(snap.lifecycle == muon::v1::LIFECYCLE_STATE_IDLE);
  EXPECT_TRUE(snap.safety == muon::v1::SAFETY_STATE_NORMAL);

  EXPECT_TRUE(sc.BeginPreparing("continuous_campaign", "start"));
  EXPECT_TRUE(sc.EnterCalibrating("step_pedestal", "calib"));
  EXPECT_TRUE(sc.EnterVerifying("step_canary", "canary"));
  EXPECT_TRUE(sc.EnterAcquiring("step_acq", "physics"));
  snap = sc.Snapshot();
  EXPECT_TRUE(snap.lifecycle == muon::v1::LIFECYCLE_STATE_ACQUIRING);

  // Multi-reason Paused: MICROPHONICS + MOTION requires BOTH cleared before returning to ACQUIRING!
  EXPECT_TRUE(sc.AddPauseReason(muon::v1::PAUSE_REASON_MICROPHONICS, "tbm_excavating"));
  EXPECT_TRUE(sc.AddPauseReason(muon::v1::PAUSE_REASON_MOTION, "ring_advance"));
  snap = sc.Snapshot();
  EXPECT_TRUE(snap.lifecycle == muon::v1::LIFECYCLE_STATE_PAUSED);
  EXPECT_TRUE(snap.pause_reasons.size() == 2U);

  EXPECT_TRUE(!sc.RemovePauseReason(muon::v1::PAUSE_REASON_MICROPHONICS, "quiet_again"));
  snap = sc.Snapshot();
  EXPECT_TRUE(snap.lifecycle == muon::v1::LIFECYCLE_STATE_PAUSED);
  EXPECT_TRUE(snap.pause_reasons.size() == 1U);
  EXPECT_TRUE(snap.pause_reasons.front() == muon::v1::PAUSE_REASON_MOTION);

  EXPECT_TRUE(sc.RemovePauseReason(muon::v1::PAUSE_REASON_MOTION, "stationary"));
  snap = sc.Snapshot();
  EXPECT_TRUE(snap.lifecycle == muon::v1::LIFECYCLE_STATE_ACQUIRING);
  EXPECT_TRUE(snap.pause_reasons.empty());

  // Monotonic Operator TTL auto-revert (ttl=1s).
  auto auth = sc.RequestAuthority(muon::v1::AUTHORITY_KIND_OPERATOR, "op1", "operator", 1U, {},
                                  false, "bench check");
  EXPECT_TRUE(auth.ok && !auth.authority_token.empty());
  EXPECT_TRUE(sc.Snapshot().authority == muon::v1::AUTHORITY_KIND_OPERATOR);

  // Conflict rejected without preempt_existing.
  auto conflict = sc.RequestAuthority(muon::v1::AUTHORITY_KIND_MAINTENANCE, "eng1", "engineer",
                                      10U, {}, false, "no preempt");
  EXPECT_TRUE(!conflict.ok);

  std::this_thread::sleep_for(std::chrono::milliseconds(1150));
  muon::v1::TransitionRecord ttl_tr;
  EXPECT_TRUE(sc.TickAuthorityTtl(&ttl_tr));
  EXPECT_TRUE(sc.Snapshot().authority == muon::v1::AUTHORITY_KIND_AUTONOMOUS);

  // Monotonic Maintenance TTL auto-revert (ttl=1s).
  auto maint = sc.RequestAuthority(muon::v1::AUTHORITY_KIND_MAINTENANCE, "eng1", "engineer", 1U,
                                   {"hv", "pose"}, false, "maint");
  EXPECT_TRUE(maint.ok);
  EXPECT_TRUE(sc.Snapshot().authority == muon::v1::AUTHORITY_KIND_MAINTENANCE);
  std::this_thread::sleep_for(std::chrono::milliseconds(1150));
  EXPECT_TRUE(sc.TickAuthorityTtl(&ttl_tr));
  EXPECT_TRUE(sc.Snapshot().authority == muon::v1::AUTHORITY_KIND_AUTONOMOUS);
  std::cout << "  [PASS] Test 1: 4-region ControlStatechart + multi-reason Pause + TTL auto-revert\n";
}

// Test 2: GuardEvaluator covers all 20 RPCs (zero placeholders, DAQ transitional -> BUSY_RETRYABLE).
void TestGuardEvaluatorCatalogAndTransitionalBusy() {
  GuardEvaluator ge;
  const auto entries = ge.ListCatalogEntries();
  EXPECT_TRUE(entries.size() == 22U);
  for (const auto& e : entries) {
    EXPECT_TRUE(!e.rpc_method().empty());
    EXPECT_TRUE(e.spec().summary().find("Lands in M3") == std::string::npos);
  }

  ControlStatechart sc;
  const auto actions = ge.BuildAllowedActions(sc.Snapshot(), "idle");
  EXPECT_TRUE(actions.size() == 22U);
  for (const auto& a : actions) {
    EXPECT_TRUE(a.reason().find("Lands in M3") == std::string::npos);
  }

  // Transitional DAQ states ("initializing", "configuring", "starting", "stopping") reject
  // mutating lifecycle/domain RPCs with ERROR_CODE_BUSY_RETRYABLE.
  EXPECT_TRUE(sc.BeginPreparing("cosmic_run", "prep"));
  EXPECT_TRUE(sc.EnterAcquiring("acquire", "daq_started", nullptr));
  auto op = sc.RequestAuthority(muon::v1::AUTHORITY_KIND_OPERATOR, "op", "operator", 30U, {},
                                false, "check");
  EXPECT_TRUE(op.ok);

  for (const char* daq_tr : {"initializing", "configuring", "starting", "stopping"}) {
    GuardEvaluationContext ctx{};
    ctx.fsm = sc.Snapshot();
    ctx.daq_state = daq_tr;
    ctx.authority_token = op.authority_token;
    ctx.target_domain = "daq";
    ctx.domain_equipped = true;

    const auto dec = ge.Evaluate("DomainCommand", ctx);
    EXPECT_TRUE(!dec.allowed);
    EXPECT_TRUE(dec.error_code == muon::v1::ERROR_CODE_BUSY_RETRYABLE);

    const auto pdec = ge.Evaluate("PauseRecipe", ctx);
    EXPECT_TRUE(!pdec.allowed);
    EXPECT_TRUE(pdec.error_code == muon::v1::ERROR_CODE_BUSY_RETRYABLE);
  }
  std::cout << "  [PASS] Test 2: GuardEvaluator 20 RPCs & DAQ transitional BUSY_RETRYABLE\n";
}

// Test 3: Safety preemption under Operator preserves Operator + latches Fault + two-step Recovery.
void TestSafetyUnderOperatorAndTwoStepRecovery() {
  ScopedTempDir tmp("muon_ic_m3_t3");
  auto daq = std::make_shared<MockDaqPort>();
  auto hv = std::make_shared<MockDomainPort>("hv");
  InstrumentCoreOptions opts{};
  opts.work_dir = (tmp.path / "work").string();
  opts.active_deployment_profile = "field_tbm";
  opts.default_recipe_id = "continuous_campaign";
  opts.require_lease_for_domains = true;
  InstrumentCorePorts ports{};
  ports.daq = daq;
  ports.hv = hv;

  InstrumentCore core(opts, ports);
  std::string err;
  EXPECT_TRUE(core.Start(err));

  muon::v1::RequestAuthorityRequest areq;
  areq.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
  areq.set_principal("op-safety");
  areq.set_ttl_seconds(60U);
  areq.set_reason("manual checkout");
  const auto ares = core.RequestAuthority(areq, "operator", true);
  EXPECT_TRUE(ares.ok && !ares.authority_token.empty());

  // Feed physical hazard while in Operator -> preserves Authority::OPERATOR while latching
  // Safety::INTERLOCKED and Lifecycle::FAULT!
  StationHealthObservation haz_obs{};
  haz_obs.hazards.push_back(
      {"env_internal_condensation_risk", "rh=94%", /*hard=*/false, /*bypassable=*/false});
  core.OnStationObservation(haz_obs);

  auto st = core.GetStatus();
  EXPECT_TRUE(st.authority().kind() == muon::v1::AUTHORITY_KIND_OPERATOR);
  EXPECT_TRUE(st.safety() == muon::v1::SAFETY_STATE_INTERLOCKED);
  EXPECT_TRUE(st.lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT);
  EXPECT_TRUE(st.fault().requires_safety_ack());
  EXPECT_TRUE(st.fault().requires_fault_reset());

  // Energizing DomainCommand (HvSetChannel) MUST be rejected while INTERLOCKED,
  // while recovery DomainCommand (HvClearTrip) MUST be allowed with Operator token.
  {
    muon::v1::DomainCommandRequest energize;
    energize.set_instance_id("hv");
    energize.set_authority_token(ares.authority_token);
    auto* hc = energize.mutable_hv_set_channel();
    hc->set_channel_id("mesh_top");
    hc->set_enable(true);
    hc->set_setpoint_v(850.0);
    const auto rej = core.DomainCommand(energize, "op-safety");
    EXPECT_TRUE(!rej.ok && rej.code == muon::v1::ERROR_CODE_SAFETY_INTERLOCKED);

    muon::v1::DomainCommandRequest clr;
    clr.set_instance_id("hv");
    clr.set_authority_token(ares.authority_token);
    clr.mutable_hv_clear_trip()->set_channel_id("all");
    const auto ok_clr = core.DomainCommand(clr, "op-safety");
    EXPECT_TRUE(ok_clr.ok);
  }

  // FaultReset MUST be rejected before SafetyAck!
  {
    muon::v1::FaultResetRequest fr;
    fr.set_authority_token(ares.authority_token);
    fr.set_reason("premature");
    const auto r = core.FaultReset(fr, "op-safety");
    EXPECT_TRUE(!r.ok && r.code == muon::v1::ERROR_CODE_SAFETY_INTERLOCKED);
  }

  // SafetyAck MUST be rejected while hazard is still active!
  {
    muon::v1::SafetyAckRequest sa;
    sa.set_reason("still wet");
    const auto r = core.SafetyAck(sa, "op-safety");
    EXPECT_TRUE(!r.ok && r.code == muon::v1::ERROR_CODE_HAZARD_ACTIVE);
  }

  // Clear hazard -> Step 1: SafetyAck succeeds (Safety -> NORMAL, Lifecycle still FAULT) ->
  // Step 2: FaultReset succeeds (Lifecycle -> IDLE, Authority preserved).
  StationHealthObservation clean_obs{};
  core.OnStationObservation(clean_obs);
  {
    muon::v1::SafetyAckRequest sa;
    sa.set_reason("hazard cleared");
    const auto r1 = core.SafetyAck(sa, "op-safety");
    EXPECT_TRUE(r1.ok);
    EXPECT_TRUE(r1.status.safety() == muon::v1::SAFETY_STATE_NORMAL);
    EXPECT_TRUE(r1.status.lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT);

    muon::v1::FaultResetRequest fr;
    fr.set_authority_token(ares.authority_token);
    fr.set_reason("reset complete");
    const auto r2 = core.FaultReset(fr, "op-safety");
    EXPECT_TRUE(r2.ok);
    EXPECT_TRUE(r2.status.safety() == muon::v1::SAFETY_STATE_NORMAL);
    EXPECT_TRUE(r2.status.lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE);
    EXPECT_TRUE(r2.status.authority().kind() == muon::v1::AUTHORITY_KIND_OPERATOR);
  }

  core.Shutdown();
  std::cout << "  [PASS] Test 3: Safety preemption under Operator + two-step SafetyAck->FaultReset\n";
}

// Test 4: 12 SafetySupervisor hazards + SetBypass accepts bypassable scopes & rejects non-bypassable.
void TestHazardsAndBypassGuards() {
  using namespace muon::instrument;

  // Verify SafetySupervisorService assesses all distinct physical/staleness/tilt hazard classes.
  StationSnapshot base{};
  auto make_fresh_view = [](auto& view) {
    view.configured = true;
    view.fresh = true;
    view.required = true;
  };
  make_fresh_view(base.lv);
  make_fresh_view(base.hv);
  make_fresh_view(base.gas);
  make_fresh_view(base.env_internal);
  make_fresh_view(base.env_external);
  make_fresh_view(base.vibration_internal);
  make_fresh_view(base.pose);
  base.env_internal.value.temperature_c = 25.0;
  base.env_internal.value.humidity_rh = 40.0;
  base.env_internal.value.dewpoint_c = 10.0;

  // 1..5: required domain staleness hazards
  {
    StationSnapshot s = base;
    s.lv.fresh = false;
    s.hv.fresh = false;
    s.gas.fresh = false;
    s.env_internal.fresh = false;
    s.vibration_internal.fresh = false;
    const auto a = SafetySupervisorService::AssessHazards(s);
    EXPECT_TRUE(a.hazards.size() == 5U);
  }
  // 6..12: physical & interlock hazards
  {
    StationSnapshot s = base;
    s.hv.value.local_env_interlocked = true;
    s.hv.value.channels.push_back(HvChannelDto{"mesh_top", "mesh", "tripped", 0, 0, 0, true});
    s.gas.value.box_pressure_kpa = 2.5;
    s.env_internal.value.temperature_c = 66.0;
    s.vibration_internal.value.shock_detected = true;
    s.pose.value.tilt_shifted = true;
    const auto a = SafetySupervisorService::AssessHazards(s);
    EXPECT_TRUE(a.hazards.size() >= 5U);
    EXPECT_TRUE(!a.degraded.empty());  // pose:tilt_shifted

    StationSnapshot s_nan = base;
    s_nan.gas.value.box_pressure_kpa = std::numeric_limits<double>::quiet_NaN();
    s_nan.env_internal.value.humidity_rh = 92.0;  // NaN gas + condensation
    const auto a_nan = SafetySupervisorService::AssessHazards(s_nan);
    EXPECT_TRUE(a_nan.hazards.size() >= 2U);
  }

  ScopedTempDir tmp("muon_ic_m3_t4");
  InstrumentCoreOptions opts{};
  opts.work_dir = (tmp.path / "work").string();
  opts.require_lease_for_domains = false;
  InstrumentCore core(opts);
  std::string err;
  EXPECT_TRUE(core.Start(err));

  muon::v1::RequestAuthorityRequest areq;
  areq.set_kind(muon::v1::AUTHORITY_KIND_MAINTENANCE);
  areq.set_principal("eng-bypass");
  areq.set_ttl_seconds(60U);
  const auto ares = core.RequestAuthority(areq, "engineer", true);
  EXPECT_TRUE(ares.ok);

  // Reject non-bypassable tokens.
  for (const char* bad : {"hv_trip", "gas_overpressure", "all", "*"}) {
    muon::v1::SetBypassRequest breq;
    breq.set_lease_token(ares.authority_token);
    breq.set_issued_by("eng-bypass");
    breq.set_enable(true);
    breq.set_ttl_seconds(60U);
    breq.set_reason("attempt bad bypass");
    breq.add_scopes(bad);
    muon::v1::ErrorCode ec = muon::v1::ERROR_CODE_UNSPECIFIED;
    int http = 0;
    const auto bres = core.SetBypass(breq, "eng-bypass", &ec, &http);
    EXPECT_TRUE(!bres.ok() && !bres.bypass().active());
    EXPECT_TRUE(ec == muon::v1::ERROR_CODE_BYPASS_INVALID);
    EXPECT_TRUE(http == 400);
  }

  // Accept valid scoped bypassable tokens ("vibration", "pose") and then clear it.
  {
    muon::v1::SetBypassRequest breq;
    breq.set_lease_token(ares.authority_token);
    breq.set_issued_by("eng-bypass");
    breq.set_enable(true);
    breq.set_ttl_seconds(120U);
    breq.set_reason("alignment check");
    breq.add_scopes("vibration");
    breq.add_scopes("pose");
    muon::v1::ErrorCode ec = muon::v1::ERROR_CODE_UNSPECIFIED;
    int http = 0;
    const auto bres = core.SetBypass(breq, "eng-bypass", &ec, &http);
    EXPECT_TRUE(bres.ok() && bres.bypass().active());
    EXPECT_TRUE(http == 200);
    EXPECT_TRUE(core.GetStatus().maintenance_bypass().active());

    // While vibration bypass is armed, a bypassable acute-shock hazard transitions
    // Safety -> BYPASSED instead of INTERLOCKED!
    StationHealthObservation shock_obs{};
    shock_obs.hazards.push_back(
        {"vibration_internal_acute_shock", "peak_g=2.5", /*hard=*/false, /*bypassable=*/true});
    core.OnStationObservation(shock_obs);
    EXPECT_TRUE(core.GetStatus().safety() == muon::v1::SAFETY_STATE_BYPASSED);

    muon::v1::SetBypassRequest clr;
    clr.set_lease_token(ares.authority_token);
    clr.set_issued_by("eng-bypass");
    clr.set_enable(false);
    clr.set_reason("done");
    const auto cres = core.SetBypass(clr, "eng-bypass", &ec, &http);
    EXPECT_TRUE(cres.ok() && !cres.bypass().active());
    EXPECT_TRUE(http == 200);
  }

  core.Shutdown();
  std::cout << "  [PASS] Test 4: Safety hazards + SetBypass scoped allow / non-bypassable reject\n";
}

// Test 5: Shutdown() ownership guard: adopt_if_running preserves external run; core-owned stops DAQ.
void TestShutdownOwnershipGuard() {
  ScopedTempDir tmp("muon_ic_m3_t5");

  // Case A: Pre-running DAQ adopted via adopt_if_running -> Shutdown() MUST NOT call Stop().
  {
    auto daq = std::make_shared<MockDaqPort>();
    daq->state = "running";

    InstrumentCoreOptions opts{};
    opts.work_dir = (tmp.path / "adopt").string();
    opts.active_deployment_profile = "field_tbm";
    opts.startup_baseline_override = true;
    opts.startup_baseline_value = false;
    opts.adopt_if_running_override = true;
    opts.adopt_if_running_value = true;
    opts.require_lease_for_domains = false;
    InstrumentCorePorts ports{};
    ports.daq = daq;

    InstrumentCore core(opts, ports);
    std::string err;
    EXPECT_TRUE(core.Start(err));

    muon::v1::StartRecipeRequest sreq;
    sreq.set_recipe_id("cosmic_run");
    sreq.set_reason("adopt live");
    const auto sres = core.StartRecipe(sreq, "op");
    EXPECT_TRUE(sres.ok);

    EXPECT_TRUE(WaitUntil([&]() { return core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING; }, 3000));
    EXPECT_TRUE(!core.core_owns_active_daq_run());

    core.Shutdown();
    EXPECT_TRUE(daq->stop_calls == 0);
    EXPECT_TRUE(daq->state == "running");
  }

  // Case B: Idle DAQ started by Core -> Shutdown() MUST call Stop().
  {
    auto daq = std::make_shared<MockDaqPort>();
    daq->state = "configured";

    InstrumentCoreOptions opts{};
    opts.work_dir = (tmp.path / "owned").string();
    opts.active_deployment_profile = "daq_only";
    opts.require_lease_for_domains = false;
    InstrumentCorePorts ports{};
    ports.daq = daq;

    InstrumentCore core(opts, ports);
    std::string err;
    EXPECT_TRUE(core.Start(err));

    muon::v1::StartRecipeRequest sreq;
    sreq.set_recipe_id("cosmic_run");
    sreq.set_reason("start fresh");
    const auto sres = core.StartRecipe(sreq, "op");
    EXPECT_TRUE(sres.ok);

    EXPECT_TRUE(WaitUntil([&]() {
      std::lock_guard<std::mutex> lk(daq->mu);
      return daq->start_calls >= 1 && core.core_owns_active_daq_run();
    }, 3000));

    core.Shutdown();
    EXPECT_TRUE(daq->stop_calls >= 1);
    EXPECT_TRUE(daq->state == "configured");
  }

  std::cout << "  [PASS] Test 5: Shutdown() ownership guard (adopt_if_running vs core-owned)\n";
}

// Test 6: 9-state DAQ transitional settling ("starting" -> "configured" / "stopping" -> "configured").
void TestDaqTransitionalSettling() {
  ScopedTempDir tmp("muon_ic_m3_t6");
  auto daq = std::make_shared<MockDaqPort>();
  daq->state = "stopping";
  daq->target_after_transition = "configured";
  daq->transition_reads_remaining.store(3, std::memory_order_release);

  InstrumentCoreOptions opts{};
  opts.work_dir = (tmp.path / "work").string();
  opts.active_deployment_profile = "daq_only";
  opts.require_lease_for_domains = false;
  InstrumentCorePorts ports{};
  ports.daq = daq;

  InstrumentCore core(opts, ports);
  std::string err;
  EXPECT_TRUE(core.Start(err));

  std::string settled_state;
  EXPECT_TRUE(core.WaitDaqSettled(3000U, &settled_state));
  EXPECT_TRUE(settled_state == "configured");
  EXPECT_TRUE(!IsDaqTransitionalState(settled_state));

  // Verify GuardEvaluator blocks DomainCommand while "starting", then accepts once settled to "configured".
  {
    std::lock_guard<std::mutex> lk(daq->mu);
    daq->state = "starting";
    daq->target_after_transition = "running";
    daq->transition_reads_remaining.store(0, std::memory_order_release);
  }
  muon::v1::RequestAuthorityRequest areq;
  areq.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
  areq.set_principal("op-daq");
  areq.set_ttl_seconds(30U);
  const auto ares = core.RequestAuthority(areq, "operator", true);
  EXPECT_TRUE(ares.ok);

  muon::v1::DomainCommandRequest dcmd;
  dcmd.set_instance_id("daq");
  dcmd.set_authority_token(ares.authority_token);
  dcmd.mutable_daq_start_run();
  const auto busy = core.DomainCommand(dcmd, "op-daq");
  EXPECT_TRUE(!busy.ok && busy.code == muon::v1::ERROR_CODE_BUSY_RETRYABLE);

  {
    std::lock_guard<std::mutex> lk(daq->mu);
    daq->state = "configured";
  }
  const auto started = core.DomainCommand(dcmd, "op-daq");
  EXPECT_TRUE(started.ok);

  core.Shutdown();
  std::cout << "  [PASS] Test 6: 9-state DAQ transitional settling & guard behavior\n";
}

// Test 7: ValidateRecipe positive and negative diagnostics against ComponentRegistry Draft 2020-12.
void TestValidateRecipeDiagnostics() {
  ScopedTempDir tmp("muon_ic_m3_t7");
  InstrumentCoreOptions opts{};
  opts.work_dir = (tmp.path / "work").string();
  InstrumentCore core(opts);

  // Positive case: valid TOML recipe with policy + step.
  {
    muon::v1::ValidateRecipeRequest req;
    req.set_target_product(muon::v1::PRODUCT_PROFILE_LAB);
    req.set_definition_toml(R"(
[recipe]
id = "custom_lab_check"
label = "Custom Lab Check"
products = ["lab", "field"]

[policies.emi_runaway]
enabled = true
rate_high_hz = 1500.0

[[steps]]
id = "ramp_hv"
type = "hv_ramp_to"
[steps.params]
voltage_v = 880.0
settle_timeout_s = 30

[[steps]]
id = "acquire_10s"
type = "daq_acquire"
[steps.params]
continuous = false
duration_s = 10
)");
    const auto resp = core.ValidateRecipe(req);
    EXPECT_TRUE(resp.valid());
    EXPECT_TRUE(resp.parsed().recipe_id() == "custom_lab_check");
    EXPECT_TRUE(resp.parsed().steps_size() == 2);
  }

  // Negative 1: unknown step type
  {
    muon::v1::ValidateRecipeRequest req;
    req.set_definition_toml(R"(
[recipe]
id = "bad_step_recipe"

[[steps]]
id = "bad_step"
type = "quantum_warp"
)");
    const auto resp = core.ValidateRecipe(req);
    EXPECT_TRUE(!resp.valid());
    EXPECT_TRUE(resp.diagnostics_size() >= 1);
  }

  // Negative 2: JSON Schema violation (voltage_v exceeds maximum=1200, missing required "rail" on lv_set)
  {
    muon::v1::ValidateRecipeRequest req;
    req.set_definition_toml(R"(
[recipe]
id = "bad_schema_recipe"

[[steps]]
id = "overvolt"
type = "hv_ramp_to"
[steps.params]
voltage_v = 9999.0

[[steps]]
id = "missing_rail"
type = "lv_set"
[steps.params]
enable = true
)");
    const auto resp = core.ValidateRecipe(req);
    EXPECT_TRUE(!resp.valid());
    EXPECT_TRUE(resp.diagnostics_size() >= 2);
  }

  // Negative 3: unknown PolicyPlugin
  {
    muon::v1::ValidateRecipeRequest req;
    req.set_definition_toml(R"(
[recipe]
id = "bad_policy_recipe"

[policies.nonexistent_policy]
enabled = true

[[steps]]
id = "wait_1"
type = "delay_wait"
[steps.params]
duration_s = 1.0
)");
    const auto resp = core.ValidateRecipe(req);
    EXPECT_TRUE(!resp.valid());
    EXPECT_TRUE(resp.diagnostics_size() >= 1);
  }

  std::cout << "  [PASS] Test 7: ValidateRecipe positive & negative ComponentRegistry diagnostics\n";
}

// Test 8: SqliteInstrumentJournal WAL persistence across reopen, max_rows retention,
// CheckpointTruncate, ISA-18.2 Alarm lifecycle, and SignOffQc.
void TestSqliteInstrumentJournalWalAndAlarms() {
  ScopedTempDir tmp("muon_ic_m3_t8");
  const fs::path db_path = tmp.path / "journal.db";
  std::string err;

  // Phase A: bounded retention max_rows = 5, append 12 entries, raise an active alarm, signoff QC.
  {
    SqliteInstrumentJournal j;
    JournalOpenOptions jopts{};
    jopts.db_path = db_path.string();
    jopts.max_rows = 5U;
    EXPECT_TRUE(j.Open(jopts, err));

    const auto alarm1 = j.RaiseAlarm("condensation_warn", muon::v1::HEALTH_DEGRADED,
                                     "ENV_CONDENSATION", "env/internal", "RH approached 88%", true);
    EXPECT_TRUE(alarm1.state() == muon::v1::ALARM_STATE_ACTIVE_UNACKED);

    for (int i = 0; i < 12; ++i) {
      muon::v1::JournalEntry e;
      e.set_kind(muon::v1::JOURNAL_ENTRY_KIND_COMMAND);
      e.set_principal("op");
      e.set_verb("step");
      e.set_target("daq");
      e.set_accepted(true);
      e.set_summary("entry " + std::to_string(i));
      EXPECT_TRUE(j.Append(std::move(e)) > 0U);
    }

    // Acknowledge ISA-18.2 alarm -> ACTIVE_ACKED, then clear condition -> CLEARED.
    muon::v1::AckAlarmRequest ack;
    ack.set_alarm_id("condensation_warn");
    ack.set_target_state(muon::v1::ALARM_STATE_ACTIVE_ACKED);
    ack.set_reason("fan enabled");
    const auto ack_res = j.AckAlarm(ack, "op1", muon::v1::ROLE_KIND_OPERATOR);
    EXPECT_TRUE(ack_res.ok());
    EXPECT_TRUE(ack_res.alarm().state() == muon::v1::ALARM_STATE_ACTIVE_ACKED);

    const auto cleared = j.ClearAlarmCondition("condensation_warn", "dry again");
    EXPECT_TRUE(cleared.state() == muon::v1::ALARM_STATE_CLEARED);

    muon::v1::SignOffQcRequest qc;
    qc.set_profile_id("qc_bench");
    qc.set_run_id("run-qc-01");
    qc.set_decision("pass");
    qc.set_comment("plateau > 98% eff");
    const auto qc_res = j.SignOffQc(qc, "eng1", muon::v1::ROLE_KIND_ENGINEER);
    EXPECT_TRUE(qc_res.ok() && qc_res.journal_seq() > 0U);

    muon::v1::QueryJournalRequest qreq;
    qreq.set_limit(100U);
    const auto qres = j.Query(qreq);
    EXPECT_TRUE(static_cast<std::size_t>(qres.entries_size()) <= 5U);

    EXPECT_TRUE(j.CheckpointTruncate(err));
    j.Close();
  }

  // Phase B: reopen same DB file on disk -> persisted records survived close/checkpoint!
  {
    SqliteInstrumentJournal j2;
    JournalOpenOptions jopts2{};
    jopts2.db_path = db_path.string();
    jopts2.max_rows = 50U;
    EXPECT_TRUE(j2.Open(jopts2, err));
    EXPECT_TRUE(j2.LatestSeq() >= 14U);

    muon::v1::QueryJournalRequest qreq;
    qreq.set_limit(50U);
    const auto qres = j2.Query(qreq);
    EXPECT_TRUE(qres.entries_size() >= 1 && qres.entries_size() <= 5);
    EXPECT_TRUE(j2.ActiveAlarms().empty());  // Was cleared above.
    j2.Close();
  }

  std::cout << "  [PASS] Test 8: SqliteInstrumentJournal WAL persistence, bounded rows, ISA-18.2 & QcSignOff\n";
}

// Test 9: StationConfigService T2 deployment_profile & recipe Validate/Apply/Rollback + safety lock.
void TestConfigServiceT2ProfilesAndSafetyLock() {
  using namespace muon::config_service;
  ScopedTempDir tmp("muon_ic_m3_t9");
  const fs::path cfg_dir = tmp.path / "station_cfg";

  WriteFileText(cfg_dir / "station_topology.toml",
                "schema_version = 1\n"
                "machine_id = \"shentie-m3-test\"\n"
                "[domains.daq]\n"
                "presence = \"required\"\n"
                "rpc_endpoint = \"inproc://daq\"\n"
                "[domains.hv]\n"
                "presence = \"optional\"\n"
                "rpc_endpoint = \"inproc://hv\"\n");
  WriteFileText(cfg_dir / "station.extrinsics.cond.toml",
                "format = \"muon.condition.v1\"\n"
                "condition_type = \"station.extrinsics\"\n"
                "schema_id = \"station.extrinsics.v1\"\n"
                "[payload.wgs84_origin]\n"
                "lat_deg = 22.5\n"
                "lon_deg = 114.0\n"
                "height_m = 0.0\n"
                "[payload.ring_frame]\n"
                "ring_pitch_m = 1.5\n"
                "origin_ring_no = 0\n");
  WriteFileText(cfg_dir / "device_map.toml",
                "schema_version = 1\n"
                "machine_id = \"shentie-m3-test\"\n"
                "[buses.bus0]\n"
                "uri = \"rtu:///dev/ttyS5?baud=19200\"\n"
                "shared = true\n"
                "mux_listen_uri = \"tcp://127.0.0.1:15505\"\n"
                "[[devices]]\n"
                "component_id = \"hv_bias\"\n"
                "domain_instance = \"hv\"\n"
                "bus_id = \"bus0\"\n"
                "unit_id = 8\n"
                "driver_model = \"gen1_hv_4ch\"\n");
  WriteFileText(cfg_dir / "gateway.toml",
                "schema_version = 1\n"
                "[http]\n"
                "bind_host = \"127.0.0.1\"\n"
                "bind_port = 8080\n"
                "[ui]\n"
                "default_app = \"operator\"\n");

  std::atomic<bool> locked{false};
  std::string cb_dep, cb_rec;
  int cb_count = 0;

  StationConfigServiceOptions copts{};
  copts.config_dir = cfg_dir.string();
  copts.default_station_id = "shentie-m3-test";
  copts.safety_lock_callback = [&]() {
    muon::v1::ConfigSafetyLock lock;
    lock.set_locked(locked.load(std::memory_order_acquire));
    lock.set_daq_active(lock.locked());
    if (lock.locked()) lock.set_reason("DAQ active in test");
    return lock;
  };
  copts.profile_applied_callback = [&](const std::string& dep, const std::string& rec,
                                       const std::string&) {
    cb_dep = dep;
    cb_rec = rec;
    ++cb_count;
  };

  StationConfigService svc(copts);
  muon::v1::StationConfigSnapshot snap;
  svc.GetStationConfig({}, snap);
  EXPECT_TRUE(snap.active_deployment_profile() == "field_tbm");
  EXPECT_TRUE(snap.active_recipe() == "continuous_campaign");
  const std::string rev0 = snap.revision_id();

  // Validate unknown deployment_profile -> ERROR
  {
    muon::v1::ValidateStationConfigRequest vreq;
    vreq.set_active_deployment_profile("no_such_profile");
    muon::v1::ValidateStationConfigResponse vresp;
    svc.ValidateStationConfig(vreq, vresp);
    EXPECT_TRUE(!vresp.valid());
  }

  // When safety lock is locked, ApplyStationConfig MUST reject switching active_deployment_profile!
  locked.store(true, std::memory_order_release);
  {
    muon::v1::ApplyStationConfigRequest areq;
    areq.mutable_staged()->set_active_deployment_profile("lab");
    areq.mutable_staged()->set_active_recipe("cosmic_run");
    areq.set_author("op");
    muon::v1::ApplyStationConfigResponse aresp;
    svc.ApplyStationConfig(areq, aresp);
    EXPECT_TRUE(!aresp.ok());
  }

  // Unlock -> Apply succeeds, callback fires outside lock, and Rollback restores rev0!
  locked.store(false, std::memory_order_release);
  {
    muon::v1::ApplyStationConfigRequest areq;
    areq.mutable_staged()->set_active_deployment_profile("lab");
    areq.mutable_staged()->set_active_recipe("cosmic_run");
    areq.set_author("op");
    muon::v1::ApplyStationConfigResponse aresp;
    svc.ApplyStationConfig(areq, aresp);
    EXPECT_TRUE(aresp.ok());
    EXPECT_TRUE(aresp.snapshot().active_deployment_profile() == "lab");
    EXPECT_TRUE(aresp.snapshot().active_recipe() == "cosmic_run");
    EXPECT_TRUE(cb_dep == "lab" && cb_rec == "cosmic_run" && cb_count == 1);

    muon::v1::RollbackStationConfigRequest rbreq;
    rbreq.set_target_revision_id(rev0);
    rbreq.set_author("op");
    rbreq.set_reason("restore baseline profile");
    muon::v1::ApplyStationConfigResponse rbresp;
    svc.RollbackStationConfig(rbreq, rbresp);
    EXPECT_TRUE(rbresp.ok());
    EXPECT_TRUE(rbresp.snapshot().active_deployment_profile() == "field_tbm");
    EXPECT_TRUE(rbresp.snapshot().active_recipe() == "continuous_campaign");
  }

  std::cout << "  [PASS] Test 9: StationConfigService T2 profiles/recipes + safety lock + rollback\n";
}

// Test 10: StationHost StationRole::kCoordinator startup + GetCapabilities over inproc://!
void TestStationHostCoordinatorRole() {
  using namespace muon::instrument;
  ScopedTempDir tmp("muon_ic_m3_t10");

  StationHostConfig hcfg{};
  hcfg.mode = StationMode::kSim;
  hcfg.role = StationRole::kCoordinator;
  hcfg.deployment_profile = "field_open_sky";
  hcfg.active_recipe = "cosmic_run";
  hcfg.db_dir = (tmp.path / "db").string();
  hcfg.work_dir = (tmp.path / "work").string();
  hcfg.journal_db_path = (tmp.path / "journal.db").string();
  hcfg.instance_id = "coord-only-inproc";
  hcfg.campaign_id = "camp-coord";
  hcfg.require_lease_for_domains = false;
  hcfg.auto_start = false;

  StationHost host(hcfg);
  std::string err;
  EXPECT_TRUE(host.Start(err));
  EXPECT_TRUE(host.backbone_io_threads() == 0);
  EXPECT_TRUE(host.domain_server("hv") == nullptr);   // Coordinator role runs no embedded domain bundle!
  EXPECT_TRUE(host.domain_server("lv") == nullptr);

  muon::bb::RpcClient rpc(*host.backbone_context(), host.rpc_endpoint());
  muon::bb::RpcCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(1500);

  muon::v1::GetStatusRequest qreq;
  qreq.set_request_id("coord-caps");
  const auto caps = rpc.call<muon::v1::GetStatusRequest, muon::v1::CapabilityDescriptor>(
      "instrument", "GetCapabilities", qreq, ropts);
  EXPECT_TRUE(caps.status.ok);
  EXPECT_TRUE(caps.reply.product() == muon::v1::PRODUCT_PROFILE_FIELD);
  EXPECT_TRUE(caps.reply.registered_components_size() >= 17);  // 7 policies + 10 recipe steps (+ Core stages)

  const auto st = rpc.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
      "instrument", "GetStatus", qreq, ropts);
  EXPECT_TRUE(st.status.ok);
  EXPECT_TRUE(st.reply.profile().profile_id() == "field_open_sky");
  EXPECT_TRUE(st.reply.allowed_actions_size() == 22);

  rpc.stop();
  host.Stop();
  std::cout << "  [PASS] Test 10: StationHost StationRole::kCoordinator + GetCapabilities over inproc://\n";
}

// Test 11: Startup/StartRecipe journal entries + SetDeploymentProfile/StartRecipe override preservation.
void TestStartupOverridesPreservedAndInitialJournal() {
  ScopedTempDir tmp("muon_ic_m3_t11");

  // Case A: Start() + StartRecipe() + OnStationObservation() populate SQLite WAL journal.
  {
    auto daq = std::make_shared<MockDaqPort>();
    daq->state = "configured";

    InstrumentCoreOptions opts{};
    opts.work_dir = (tmp.path / "sync_journal").string();
    opts.journal_db_path = (tmp.path / "sync_journal.db").string();
    opts.active_deployment_profile = "field_tbm";
    opts.default_recipe_id = "continuous_campaign";
    opts.startup_baseline_override = true;
    opts.startup_baseline_value = false;
    opts.require_lease_for_domains = false;
    InstrumentCorePorts ports{};
    ports.daq = daq;

    InstrumentCore core(opts, ports);
    std::string err;
    EXPECT_TRUE(core.Start(err));

    muon::v1::QueryJournalRequest q1;
    q1.set_limit(20U);
    const auto j1 = core.QueryJournal(q1);
    EXPECT_TRUE(j1.entries_size() >= 1);
    EXPECT_TRUE(j1.entries(0).verb() == "core_started");

    muon::v1::StartRecipeRequest sreq;
    sreq.set_recipe_id("continuous_campaign");
    sreq.set_reason("journal_test");
    EXPECT_TRUE(core.StartRecipe(sreq, "op1", "operator").ok);
    EXPECT_TRUE(WaitUntil([&]() {
      return core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING;
    }, 3000));
    StationHealthObservation obs{};
    obs.hazards.clear();
    core.OnStationObservation(obs);
    const auto j2 = core.QueryJournal(q1);
    EXPECT_TRUE(j2.entries_size() >= 2);
    core.Shutdown();
  }

  // Case B: SetDeploymentProfile("field_tbm") preserves startup_baseline/adopt_if_running overrides
  // and StartRecipe("continuous_campaign") adopts pre-running DAQ without running pedestal_calib.
  {
    auto daq = std::make_shared<MockDaqPort>();
    daq->state = "configured";

    InstrumentCoreOptions opts{};
    opts.work_dir = (tmp.path / "override_adopt").string();
    opts.active_deployment_profile = "field_tbm";
    opts.default_recipe_id = "continuous_campaign";
    opts.startup_baseline_override = true;
    opts.startup_baseline_value = false;
    opts.adopt_if_running_override = true;
    opts.adopt_if_running_value = true;
    opts.require_lease_for_domains = false;
    InstrumentCorePorts ports{};
    ports.daq = daq;

    InstrumentCore core(opts, ports);
    std::string err;
    EXPECT_TRUE(core.Start(err));
    EXPECT_TRUE(core.SetDeploymentProfile("field_tbm", "continuous_campaign", "op", err));

    {
      std::lock_guard<std::mutex> lk(daq->mu);
      daq->state = "running";
    }
    muon::v1::StartRecipeRequest sreq;
    sreq.set_recipe_id("continuous_campaign");
    sreq.set_reason("adopt continuous campaign");
    const auto sres = core.StartRecipe(sreq, "op");
    EXPECT_TRUE(sres.ok);

    EXPECT_TRUE(WaitUntil(
        [&]() { return core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING; },
        3000));
    EXPECT_TRUE(!core.core_owns_active_daq_run());
    {
      std::lock_guard<std::mutex> lk(daq->mu);
      EXPECT_TRUE(daq->configure_calls == 0);
      EXPECT_TRUE(daq->start_calls == 0);
    }

    core.Shutdown();
    EXPECT_TRUE(daq->stop_calls == 0);
    EXPECT_TRUE(daq->state == "running");
  }

  std::cout << "  [PASS] Test 11: Initial/SyncObservedLifecycle journal + override preservation across SetDeploymentProfile/StartRecipe\n";
}

// Test 12: M3.5 regressions — Option C Asymmetric Hybrid + Pause/Resume/TTL Auto-Resume,
// empty-token ReleaseAuthority block, Role/Maintenance scope enforcement, BuildAllowedActions
// hazard gating, SetBypass clear propagation, and IDLE ReleaseAuthority non-spontaneous invariant.
void TestM35OptionCAndSplitBrainRegressions() {
  ScopedTempDir tmp("muon_ic_m35_t12");

  // 12a. ToProtoParamSchema preserves default_toml and ui_schema_json distinctly.
  {
    muon::component::ParamSchemaSpec pspec{};
    pspec.json_schema = R"({"type":"object"})";
    pspec.defaults_json = R"({"k":1})";
    pspec.default_toml = "k = 1\n";
    pspec.ui_schema_json = R"({"ui:order":["k"]})";
    const auto pproto = ToProtoParamSchema(pspec);
    EXPECT_TRUE(pproto.default_toml() == "k = 1\n");
    EXPECT_TRUE(pproto.ui_schema_json() == R"({"ui:order":["k"]})");
  }

  // 12b. Option C + PauseRecipe/ResumeRecipe DAQ restart + TTL expiry auto-resume + empty-token block
  // + role/maintenance scope + SetBypass disable propagation + BuildAllowedActions hazard gating.
  {
    auto daq = std::make_shared<MockDaqPort>();
    daq->state = "configured";
    auto hv = std::make_shared<MockDomainPort>("hv");
    auto pose = std::make_shared<MockDomainPort>("pose");

    InstrumentCoreOptions opts{};
    opts.work_dir = (tmp.path / "opt_c").string();
    opts.active_deployment_profile = "field_tbm";
    opts.require_lease_for_domains = false;
    opts.poll_interval_ms = 80U;
    InstrumentCorePorts ports{};
    ports.daq = daq;
    ports.hv = hv;
    ports.pose = pose;

    InstrumentCore core(opts, ports);
    std::string err;
    EXPECT_TRUE(core.Start(err));

    // StartRecipe("cosmic_run") allowed under AUTONOMOUS (1-click autonomous kickoff from IDLE).
    muon::v1::StartRecipeRequest sreq;
    sreq.set_recipe_id("cosmic_run");
    sreq.set_reason("autonomous kickoff");
    const auto sres = core.StartRecipe(sreq, "op1", "operator");
    EXPECT_TRUE(sres.ok);
    EXPECT_TRUE(WaitUntil([&]() {
      std::lock_guard<std::mutex> lk(daq->mu);
      return core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING &&
             daq->state == "running" && daq->start_calls == 1;
    }, 3000));

    // Under AUTONOMOUS, PauseRecipe and StopRecipe MUST be rejected (403 AUTHORITY_REQUIRED)!
    {
      muon::v1::PauseRecipeRequest preq;
      preq.set_reason("drive-by pause");
      const auto prej = core.PauseRecipe(preq, "op1", "operator");
      EXPECT_TRUE(!prej.ok && prej.status_code == 403 &&
                  prej.code == muon::v1::ERROR_CODE_AUTHORITY_REQUIRED);

      muon::v1::StopRecipeRequest streq;
      streq.set_reason("drive-by stop");
      const auto strej = core.StopRecipe(streq, "op1", "operator");
      EXPECT_TRUE(!strej.ok && strej.status_code == 403 &&
                  strej.code == muon::v1::ERROR_CODE_AUTHORITY_REQUIRED);
    }

    // Acquire OPERATOR authority -> empty-token ReleaseAuthority MUST fail 403!
    muon::v1::RequestAuthorityRequest areq;
    areq.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
    areq.set_principal("op1");
    areq.set_ttl_seconds(30U);
    areq.set_reason("pause checkout");
    const auto ares = core.RequestAuthority(areq, "operator", true);
    EXPECT_TRUE(ares.ok && !ares.authority_token.empty());

    {
      muon::v1::ReleaseAuthorityRequest empty_rel;
      empty_rel.set_reason("empty token exploit");
      const auto rrej = core.ReleaseAuthority(empty_rel, "attacker", "operator");
      EXPECT_TRUE(!rrej.ok && rrej.status_code == 403 &&
                  rrej.code == muon::v1::ERROR_CODE_AUTHORITY_REQUIRED);
      EXPECT_TRUE(core.GetStatus().authority().kind() == muon::v1::AUTHORITY_KIND_OPERATOR);
    }

    // PauseRecipe under OPERATOR stops DAQ; ResumeRecipe restarts DAQ!
    {
      muon::v1::PauseRecipeRequest preq;
      preq.set_authority_token(ares.authority_token);
      preq.set_reason("operator pause");
      const auto pok = core.PauseRecipe(preq, "op1", "operator");
      EXPECT_TRUE(pok.ok);
      EXPECT_TRUE(pok.status.lifecycle() == muon::v1::LIFECYCLE_STATE_PAUSED);
      {
        std::lock_guard<std::mutex> lk(daq->mu);
        EXPECT_TRUE(daq->state == "configured" && daq->stop_calls == 1);
      }

      muon::v1::ResumeRecipeRequest rreq;
      rreq.set_authority_token(ares.authority_token);
      rreq.set_reason("operator resume");
      const auto rok = core.ResumeRecipe(rreq, "op1", "operator");
      EXPECT_TRUE(rok.ok);
      EXPECT_TRUE(rok.status.lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING);
      {
        std::lock_guard<std::mutex> lk(daq->mu);
        EXPECT_TRUE(daq->state == "running" && daq->start_calls == 2);
      }
    }

    // Peer operator takeover WITHOUT active token MUST be rejected (no peer stealing)!
    {
      muon::v1::RequestAuthorityRequest steal_req;
      steal_req.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
      steal_req.set_principal("op2_stealer");
      steal_req.set_ttl_seconds(30U);
      steal_req.set_preempt_existing(true);
      steal_req.set_reason("attempted peer steal");
      const auto s_rej = core.RequestAuthority(steal_req, "operator", true);
      EXPECT_TRUE(!s_rej.ok && s_rej.status_code == 409);
      EXPECT_TRUE(core.GetStatus().authority().principal() == "op1");
    }

    // Re-acquire/renew OPERATOR WITH active token & ttl=1s, PauseRecipe, then let TTL expire ->
    // MUST auto-revert to AUTONOMOUS, auto-clear PAUSE_REASON_OPERATOR, and restart DAQ!
    {
      muon::v1::RequestAuthorityRequest short_req;
      short_req.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
      short_req.set_principal("op1");
      short_req.set_ttl_seconds(1U);
      short_req.set_preempt_existing(true);
      short_req.set_authority_token(ares.authority_token);
      short_req.set_reason("short ttl pause");
      const auto s_auth = core.RequestAuthority(short_req, "operator", true);
      EXPECT_TRUE(s_auth.ok);

      muon::v1::PauseRecipeRequest preq;
      preq.set_authority_token(s_auth.authority_token);
      preq.set_reason("pause before disconnect");
      EXPECT_TRUE(core.PauseRecipe(preq, "op1", "operator").ok);
      {
        std::lock_guard<std::mutex> lk(daq->mu);
        EXPECT_TRUE(daq->state == "configured");
      }

      EXPECT_TRUE(WaitUntil([&]() {
        const auto st = core.GetStatus();
        std::lock_guard<std::mutex> lk(daq->mu);
        return st.authority().kind() == muon::v1::AUTHORITY_KIND_AUTONOMOUS &&
               st.lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING &&
               st.pause_reasons_size() == 0 && daq->state == "running" && daq->start_calls == 3;
      }, 6000));
    }

    // Role lattice: MAINTENANCE rejected for "operator" and "oem_app", allowed for "engineer".
    {
      muon::v1::RequestAuthorityRequest mreq;
      mreq.set_kind(muon::v1::AUTHORITY_KIND_MAINTENANCE);
      mreq.set_principal("eng1");
      mreq.set_ttl_seconds(30U);
      mreq.add_scopes("pose");
      EXPECT_TRUE(!core.RequestAuthority(mreq, "operator", true).ok);
      EXPECT_TRUE(!core.RequestAuthority(mreq, "oem_app", true).ok);
      const auto mok = core.RequestAuthority(mreq, "engineer", true);
      EXPECT_TRUE(mok.ok);

      // StopRecipe is allowed under MAINTENANCE!
      muon::v1::StopRecipeRequest streq;
      streq.set_authority_token(mok.authority_token);
      streq.set_reason("maintenance stop");
      EXPECT_TRUE(core.StopRecipe(streq, "eng1", "engineer").ok);
      EXPECT_TRUE(core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE);

      // Scoped MAINTENANCE(["pose"]) rejects HV DomainCommand (403 SCOPE_VIOLATION) and allows Pose!
      muon::v1::DomainCommandRequest hv_cmd;
      hv_cmd.set_instance_id("hv");
      hv_cmd.set_authority_token(mok.authority_token);
      hv_cmd.mutable_hv_ramp_all_off()->set_reason("out of scope");
      const auto hv_rej = core.DomainCommand(hv_cmd, "eng1", "engineer");
      EXPECT_TRUE(!hv_rej.ok && hv_rej.status_code == 403 &&
                  hv_rej.code == muon::v1::ERROR_CODE_SCOPE_VIOLATION);

      muon::v1::DomainCommandRequest pose_cmd;
      pose_cmd.set_instance_id("pose");
      pose_cmd.set_authority_token(mok.authority_token);
      pose_cmd.mutable_pose_tare();
      EXPECT_TRUE(core.DomainCommand(pose_cmd, "eng1", "engineer").ok);

      // SetBypass enable + disable propagates enable=false downward to domain port!
      muon::v1::SetBypassRequest ben;
      ben.set_lease_token(mok.authority_token);
      ben.set_issued_by("eng1");
      ben.set_enable(true);
      ben.set_ttl_seconds(60U);
      ben.set_reason("maint ops");
      ben.add_scopes("maintenance_domain_ops");
      EXPECT_TRUE(core.SetBypass(ben, "eng1", nullptr, nullptr, "engineer").ok());
      EXPECT_TRUE(hv->bypass_enabled);

      muon::v1::SetBypassRequest bdis;
      bdis.set_lease_token(mok.authority_token);
      bdis.set_issued_by("eng1");
      bdis.set_enable(false);
      bdis.set_reason("done");
      EXPECT_TRUE(core.SetBypass(bdis, "eng1", nullptr, nullptr, "engineer").ok());
      EXPECT_TRUE(!hv->bypass_enabled);
    }

    // BuildAllowedActions disables SafetyAck and FaultReset while physical hazard is active!
    {
      StationHealthObservation haz{};
      haz.hazards.push_back({"hv_trip", "ch0 trip", true, false});
      core.OnStationObservation(haz);
      const auto st = core.GetStatus();
      bool found_ack = false;
      bool found_rst = false;
      for (const auto& aa : st.allowed_actions()) {
        if (aa.rpc_method() == "SafetyAck") {
          found_ack = true;
          EXPECT_TRUE(!aa.enabled());
        } else if (aa.rpc_method() == "FaultReset") {
          found_rst = true;
          EXPECT_TRUE(!aa.enabled());
        }
      }
      EXPECT_TRUE(found_ack && found_rst);
    }

    core.Shutdown();
  }

  // 12c. StationHost RequestAuthority(OPERATOR) -> ReleaseAuthority from IDLE stays IDLE!
  {
    using namespace muon::instrument;
    StationHostConfig hcfg{};
    hcfg.mode = StationMode::kSim;
    hcfg.role = StationRole::kCoordinator;
    hcfg.deployment_profile = "lab";
    hcfg.active_recipe = "continuous_campaign";
    hcfg.db_dir = (tmp.path / "idle_host_db").string();
    hcfg.work_dir = (tmp.path / "idle_host_work").string();
    hcfg.journal_db_path = (tmp.path / "idle_host_journal.db").string();
    hcfg.instance_id = "idle-release-check";
    hcfg.require_lease_for_domains = false;
    hcfg.auto_start = false;

    StationHost host(hcfg);
    std::string herr;
    EXPECT_TRUE(host.Start(herr));
    muon::bb::RpcClient rpc(*host.backbone_context(), host.rpc_endpoint());
    muon::bb::RpcCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(1500);

    muon::v1::RequestAuthorityRequest areq;
    areq.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
    areq.set_principal("lab-user");
    areq.set_ttl_seconds(30U);
    const auto ares = rpc.call<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
        "instrument", "RequestAuthority", areq, ropts);
    EXPECT_TRUE(ares.status.ok && ares.reply.granted());

    muon::v1::ReleaseAuthorityRequest rel;
    rel.set_authority_token(ares.reply.authority_token());
    rel.set_reason("done browsing");
    const auto rres = rpc.call<muon::v1::ReleaseAuthorityRequest, muon::v1::ReleaseAuthorityResponse>(
        "instrument", "ReleaseAuthority", rel, ropts);
    EXPECT_TRUE(rres.status.ok && rres.reply.released());

    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    muon::v1::GetStatusRequest qreq;
    const auto st = rpc.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
        "instrument", "GetStatus", qreq, ropts);
    EXPECT_TRUE(st.status.ok);
    EXPECT_TRUE(st.reply.lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE);
    EXPECT_TRUE(host.coordinator()->SnapshotStatus().lifecycle == CampaignLifecycleState::kIdle);

    rpc.stop();
    host.Stop();
  }

  std::cout << "  [PASS] Test 12: M3.5 Option C, TTL auto-resume, token/role/scope guards & IDLE release invariant\n";
}

void TestM4BreakGlassFaultAndLeaseRecovery() {
  ScopedTempDir tmp("muon_m4_bg");

  // 1. InstrumentCore detects local break-glass lease holder on HV/DAQ -> latches Fault(BREAK_GLASS),
  //    then FaultReset force-reclaims domain lease & clears fault back to IDLE!
  {
    auto hv = std::make_shared<MockDomainPort>("hv");
    auto daq = std::make_shared<MockDaqPort>();
    hv->reclaim_token = "tok-hv-reclaimed";

    InstrumentCoreOptions opts{};
    opts.identity.instance_id = "inst-m4-test";
    opts.work_dir = (tmp.path / "core_work").string();
    opts.journal_db_path = (tmp.path / "core_journal.db").string();
    opts.active_deployment_profile = "field_tbm";
    opts.require_lease_for_domains = true;
    opts.domain_lease_ttl_seconds = 10U;

    InstrumentCorePorts ports{};
    ports.hv = hv;
    ports.daq = daq;
    InstrumentCore core(opts, ports);
    std::string err;
    EXPECT_TRUE(core.Start(err));
    std::this_thread::sleep_for(std::chrono::milliseconds(80));

    // Simulate local break-glass takeover reported via observation / snapshot!
    StationHealthObservation bg_obs{};
    bg_obs.break_glass_detected = true;
    bg_obs.break_glass_detail = "break_glass:yong";
    bg_obs.any_active_break_glass_lease = true;
    core.OnStationObservation(bg_obs);

    const auto st1 = core.GetStatus();
    EXPECT_TRUE(st1.lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT);
    EXPECT_TRUE(st1.fault().cause() == muon::v1::FAULT_CAUSE_BREAK_GLASS);
    EXPECT_TRUE(!st1.fault().requires_safety_ack());
    EXPECT_TRUE(st1.fault().requires_fault_reset());

    // FaultReset MUST reject (409) while an active break_glass:* domain lease still exists!
    muon::v1::FaultResetRequest fr;
    fr.set_reason("post_break_glass_recovery");
    EXPECT_TRUE(!core.FaultReset(fr, "eng-recover", "engineer").ok);

    // Clear active break-glass domain lease marker -> FaultReset succeeds -> IDLE + reclaim HV!
    bg_obs.any_active_break_glass_lease = false;
    bg_obs.break_glass_detected = false;
    core.OnStationObservation(bg_obs);
    const auto fres = core.FaultReset(fr, "eng-recover", "engineer");
    EXPECT_TRUE(fres.ok);
    EXPECT_TRUE(fres.status.lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE);
    EXPECT_TRUE(hv->force_reclaim_calls >= 1);
    EXPECT_TRUE(core.CurrentDomainLeaseToken("hv") == "tok-hv-reclaimed");
    core.Shutdown();
  }

  // 2. ConfigService Gateway Role Enforcement + RequestAuthority principal anti-impersonation!
  {
    using namespace muon::instrument;
    StationHostConfig hcfg{};
    hcfg.mode = StationMode::kSim;
    hcfg.role = StationRole::kCoordinator;
    hcfg.deployment_profile = "lab";
    hcfg.active_recipe = "continuous_campaign";
    hcfg.config_dir = (tmp.path / "cfg").string();
    std::filesystem::create_directories(hcfg.config_dir);
    WriteFileText(std::filesystem::path(hcfg.config_dir) / "station_topology.toml",
                  "schema_version = 1\nmachine_id = \"m4-test\"\n");
    WriteFileText(std::filesystem::path(hcfg.config_dir) / "device_map.toml",
                  "schema_version = 1\nmachine_id = \"m4-test\"\n[buses.b0]\nuri = \"tcp://127.0.0.1:1502\"\n"
                  "[[devices]]\ncomponent_id = \"hv0\"\ndomain_instance = \"hv\"\nbus_id = \"b0\"\nunit_id = 8\ndriver_model = \"gen1_hv_4ch\"\n");
    WriteFileText(std::filesystem::path(hcfg.config_dir) / "gateway.toml",
                  "schema_version = 1\n[http]\nbind_port = 8080\n");
    hcfg.db_dir = (tmp.path / "host_db").string();
    hcfg.work_dir = (tmp.path / "host_work").string();
    hcfg.journal_db_path = (tmp.path / "host_journal.db").string();
    hcfg.require_lease_for_domains = false;
    hcfg.auto_start = false;

    StationHost host(hcfg);
    std::string herr;
    EXPECT_TRUE(host.Start(herr));
    muon::bb::RpcClient rpc(*host.backbone_context(), host.rpc_endpoint());

    // Gateway principal spoofing must fail 403!
    muon::v1::RequestAuthorityRequest spoof;
    spoof.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
    spoof.set_principal("admin_other");
    spoof.set_ttl_seconds(30U);
    muon::bb::RpcCallOptions gw_op{};
    gw_op.auth_source = "gateway";
    gw_op.principal = "alice";
    gw_op.role = "operator";
    const auto sres = rpc.call<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
        "instrument", "RequestAuthority", spoof, gw_op);
    EXPECT_TRUE(!sres.status.ok && sres.status.status == 403);

    // Operator cannot ApplyStationConfig via gateway (requires ENGINEER) -> 403!
    muon::v1::ApplyStationConfigRequest areq;
    areq.mutable_staged()->set_active_qc_profile("open_sky_bench");
    const auto cres = rpc.call<muon::v1::ApplyStationConfigRequest, muon::v1::ApplyStationConfigResponse>(
        "config", "ApplyStationConfig", areq, gw_op);
    EXPECT_TRUE(!cres.status.ok && cres.status.status == 403);

    // Engineer succeeds and author is bound to principal!
    muon::bb::RpcCallOptions gw_eng = gw_op;
    gw_eng.role = "engineer";
    gw_eng.principal = "eng_bob";
    const auto eres = rpc.call<muon::v1::ApplyStationConfigRequest, muon::v1::ApplyStationConfigResponse>(
        "config", "ApplyStationConfig", areq, gw_eng);
    EXPECT_TRUE(eres.status.ok && eres.reply.ok());
    EXPECT_TRUE(eres.reply.snapshot().history_size() >= 1);
    EXPECT_TRUE(eres.reply.snapshot().history(eres.reply.snapshot().history_size() - 1).author() ==
                "eng_bob");

    rpc.stop();
    host.Stop();
  }

    std::cout << "  [PASS] Test 13: Break-glass Fault(BREAK_GLASS) latch/FaultReset reclaim & Gateway anti-impersonation\n";
}

// Test 14: Step 2 regressions — external DAQ stop/fault reconciliation, bypass-expiry hazard
// re-evaluation, and real canary_verify promote + LKG rollback inside InstrumentCore.
void TestM4Step2ConsolidationRegressions() {
  ScopedTempDir tmp("muon_ic_m4_s2");

  // 1) Closed-loop ACQUIRING reconciliation on external DAQ stop & fault, plus bypass-expiry re-eval.
  {
    auto daq = std::make_shared<MockDaqPort>();
    daq->state = "configured";
    auto hv = std::make_shared<MockDomainPort>("hv");

    InstrumentCoreOptions opts{};
    opts.work_dir = (tmp.path / "recon_work").string();
    opts.journal_db_path = (tmp.path / "recon.db").string();
    opts.active_deployment_profile = "field_tbm";
    opts.startup_baseline_override = true;
    opts.startup_baseline_value = false;
    opts.adopt_if_running_override = true;
    opts.adopt_if_running_value = false;
    opts.require_lease_for_domains = false;
    opts.poll_interval_ms = 40U;
    InstrumentCorePorts ports{};
    ports.daq = daq;
    ports.hv = hv;

    InstrumentCore core(opts, ports);
    std::string err;
    EXPECT_TRUE(core.Start(err));

    muon::v1::StartRecipeRequest sreq;
    sreq.set_recipe_id("continuous_campaign");
    EXPECT_TRUE(core.StartRecipe(sreq, "op1", "operator").ok);
    EXPECT_TRUE(WaitUntil([&]() {
      return core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING;
    }, 3000));

    // Wait for ScheduleTick to observe DAQ running so acq_saw_daq_running latches, then stop externally.
    std::this_thread::sleep_for(std::chrono::milliseconds(140));
    core.OnStationObservation(StationHealthObservation{});

    {
      std::lock_guard<std::mutex> lk(daq->mu);
      daq->state = "configured";
    }
    EXPECT_TRUE(WaitUntil([&]() {
      return core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE;
    }, 3000));

    // Restart and simulate external DAQ fault -> Fault(FAULT_CAUSE_DOMAIN_FAULT).
    EXPECT_TRUE(core.StartRecipe(sreq, "op1", "operator").ok);
    EXPECT_TRUE(WaitUntil([&]() {
      return core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING;
    }, 3000));
    std::this_thread::sleep_for(std::chrono::milliseconds(140));
    {
      std::lock_guard<std::mutex> lk(daq->mu);
      daq->state = "fault";
    }
    EXPECT_TRUE(WaitUntil([&]() {
      const auto st = core.GetStatus();
      return st.lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT &&
             st.fault().cause() == muon::v1::FAULT_CAUSE_DOMAIN_FAULT;
    }, 3000));
    muon::v1::FaultResetRequest fr;
    fr.set_reason("clear_ext_daq_fault");
    EXPECT_TRUE(core.FaultReset(fr, "eng", "engineer").ok);

    // Bypass expiry MUST re-evaluate cached hazards immediately without needing another observation!
    muon::v1::RequestAuthorityRequest areq;
    areq.set_kind(muon::v1::AUTHORITY_KIND_MAINTENANCE);
    areq.set_principal("eng1");
    areq.set_ttl_seconds(30U);
    areq.add_scopes("hv");
    const auto mauth = core.RequestAuthority(areq, "engineer", true);
    EXPECT_TRUE(mauth.ok);

    muon::v1::SetBypassRequest breq;
    breq.set_enable(true);
    breq.set_ttl_seconds(1U);
    breq.add_scopes("vibration_internal_acute_shock");
    breq.set_reason("maint_drill");
    breq.set_lease_token(mauth.authority_token);
    breq.set_issued_by("eng1");
    muon::v1::ErrorCode bec = muon::v1::ERROR_CODE_UNSPECIFIED;
    int bcode = 0;
    EXPECT_TRUE(core.SetBypass(breq, "eng1", &bec, &bcode, "engineer").ok());

    StationHealthObservation shock_obs{};
    shock_obs.hazards.push_back(
        {"vibration_internal_acute_shock", "Severe TBM shock", false, true});
    core.OnStationObservation(shock_obs);
    EXPECT_TRUE(core.GetStatus().safety() == muon::v1::SAFETY_STATE_BYPASSED);

    // Do NOT resend shock_obs: bypass TTL expiry alone must trip INTERLOCKED via cached hazards!
    EXPECT_TRUE(WaitUntil([&]() {
      return core.GetStatus().safety() == muon::v1::SAFETY_STATE_INTERLOCKED;
    }, 2500));
    core.Shutdown();
  }

  // 2) Real canary_verify PASS promotes immutable LKG epoch, and second FAIL triggers ROLLING_BACK!
  {
    auto daq = std::make_shared<MockDaqPort>();
    daq->state = "configured";
    daq->current_run_dir = (tmp.path / "canary_daq_run").string();
    fs::create_directories(daq->current_run_dir);
    auto dqm = std::make_shared<MockDqmPort>();
    dqm->trigger_rate_1s_hz = 12.0;
    dqm->frames = 250;
    auto calib = std::make_shared<MockCalibrationPort>();

    InstrumentCoreOptions opts{};
    opts.work_dir = (tmp.path / "canary_work").string();
    opts.journal_db_path = (tmp.path / "canary.db").string();
    opts.active_deployment_profile = "field_tbm";
    opts.startup_baseline_override = true;
    opts.startup_baseline_value = true;
    opts.require_lease_for_domains = false;
    opts.poll_interval_ms = 40U;
    opts.baseline_duration_s = 1U;
    opts.canary_duration_s = 1U;
    opts.canary_poll_step_ms = 50U;
    opts.canary_min_rate_hz = 2.0;
    opts.canary_max_rate_hz = 50.0;
    opts.hardware_threshold_policy = "auto_drift";
    opts.rethreshold_policy = "auto_rethreshold";
    InstrumentCorePorts ports{};
    ports.daq = daq;
    ports.dqm = dqm;
    ports.calib = calib;

    InstrumentCore core(opts, ports);
    std::string err;
    EXPECT_TRUE(core.Start(err));

    muon::v1::StartRecipeRequest sreq;
    sreq.set_recipe_id("continuous_campaign");
    EXPECT_TRUE(core.StartRecipe(sreq, "op1", "operator").ok);
    EXPECT_TRUE(WaitUntil([&]() {
      return core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING;
    }, 6000));
    const auto telem1 = core.GetCalibrationTelemetry();
    EXPECT_TRUE(telem1.canaries_passed >= 1U);
    EXPECT_TRUE(!telem1.lkg_threshold_sha256.empty());
    const std::string promoted_sha = telem1.lkg_threshold_sha256;

    // Now set DQM trigger rate outside allowed canary bounds -> recalibrate fails canary & rolls back LKG!
    {
      std::lock_guard<std::mutex> lk(dqm->mu);
      dqm->trigger_rate_1s_hz = 0.05;
    }
    EXPECT_TRUE(core.TriggerOnDemandCalibration(
        "full", std::nullopt, std::nullopt, "op1", "recal canary rollback test").ok);
    EXPECT_TRUE(WaitUntil([&]() {
      const auto t = core.GetCalibrationTelemetry();
      return t.rollbacks_executed >= 1U &&
             core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING;
    }, 8000));
    EXPECT_TRUE(core.GetCalibrationTelemetry().lkg_threshold_sha256 == promoted_sha);
    core.Shutdown();
  }

  std::cout << "  [PASS] Test 14: Step 2 closed-loop reconciliation, bypass re-eval & canary LKG rollback\n";
}

// Test 15: M4 Audit hardening regressions (fail-closed role checks, missing DQM canary fail,
// external DAQ "connected" idle stop reconciliation, and PAUSED on-demand calibration reject).
void TestM4AuditHardeningRegressions() {
  // 15a. Fail-closed role checks on GuardEvaluator + InstrumentCore RPCs
  {
    ScopedTempDir tmp("muon_ic_m4_audit_roles");
    auto daq = std::make_shared<MockDaqPort>();
    daq->state = "configured";
    auto dqm = std::make_shared<MockDqmPort>();
    auto calib = std::make_shared<MockCalibrationPort>();
    InstrumentCoreOptions opts{};
    opts.work_dir = (tmp.path / "work").string();
    opts.journal_db_path = (tmp.path / "journal.db").string();
    opts.active_deployment_profile = "field_tbm";
    opts.startup_baseline_override = true;
    opts.startup_baseline_value = false;
    opts.require_lease_for_domains = false;
    opts.poll_interval_ms = 40U;
    InstrumentCorePorts ports{};
    ports.daq = daq;
    ports.dqm = dqm;
    ports.calib = calib;

    InstrumentCore core(opts, ports);
    std::string err;
    EXPECT_TRUE(core.Start(err));

    muon::v1::SetBypassRequest breq;
    breq.set_enable(true);
    breq.set_ttl_seconds(30U);
    breq.set_reason("bad role");
    breq.add_scopes("vibration");
    for (const char* bad_role : {"", "monitor_ro", "operator"}) {
      muon::v1::ErrorCode ec = muon::v1::ERROR_CODE_UNSPECIFIED;
      int http = 0;
      const auto res = core.SetBypass(breq, "actor", &ec, &http, bad_role);
      EXPECT_TRUE(!res.ok() && http == 403 && ec == muon::v1::ERROR_CODE_PERMISSION_DENIED);
    }

    muon::v1::SignOffQcRequest qreq;
    qreq.set_run_id("run1");
    qreq.set_decision("SCIENCE_READY");
    EXPECT_TRUE(!core.SignOffQc(qreq, "actor", "").ok());
    EXPECT_TRUE(!core.SignOffQc(qreq, "actor", "operator").ok());

    muon::v1::RequestAuthorityRequest mreq;
    mreq.set_kind(muon::v1::AUTHORITY_KIND_MAINTENANCE);
    mreq.set_principal("op_escalate");
    mreq.add_scopes("hv");
    EXPECT_TRUE(core.RequestAuthority(mreq, "operator", false).status_code == 403);
    EXPECT_TRUE(core.RequestAuthority(mreq, "", false).status_code == 403);

    muon::v1::SafetyCommandRequest sreq;
    sreq.set_verb(muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
    EXPECT_TRUE(core.SafetyPreempt(sreq, "ro", "monitor_ro").status_code == 403);
    EXPECT_TRUE(core.SafetyPreempt(sreq, "empty", "").status_code == 403);

    // 15b. External DAQ "connected" (DAQ_STATE_IDLE) reconciles ACQUIRING -> IDLE cleanly,
    // and TriggerOnDemandCalibration rejects PAUSED.
    muon::v1::RequestAuthorityRequest op_req;
    op_req.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
    op_req.set_principal("op1");
    op_req.set_ttl_seconds(60U);
    const auto op = core.RequestAuthority(op_req, "operator", true);
    EXPECT_TRUE(op.ok);

    muon::v1::StartRecipeRequest start_req;
    start_req.set_recipe_id("continuous_campaign");
    start_req.set_authority_token(op.authority_token);
    EXPECT_TRUE(core.StartRecipe(start_req, "op1", "operator").ok);
    EXPECT_TRUE(WaitUntil([&]() {
      return core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING;
    }, 4000));

    muon::v1::PauseRecipeRequest preq;
    preq.set_authority_token(op.authority_token);
    EXPECT_TRUE(core.PauseRecipe(preq, "op1", "operator").ok);
    EXPECT_TRUE(core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_PAUSED);
    EXPECT_TRUE(core.TriggerOnDemandCalibration("full", std::nullopt, std::nullopt, "op1", "bad")
                    .status_code == 409);

    muon::v1::ResumeRecipeRequest rreq;
    rreq.set_authority_token(op.authority_token);
    EXPECT_TRUE(core.ResumeRecipe(rreq, "op1", "operator").ok);
    EXPECT_TRUE(WaitUntil([&]() {
      return core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING;
    }, 3000));

    {
      std::lock_guard<std::mutex> lk(daq->mu);
      daq->state = "connected";
    }
    EXPECT_TRUE(WaitUntil([&]() {
      return core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE;
    }, 4000));

    core.Shutdown();
  }

  // 15c. Unreachable DQM must FAIL canary rate verification instead of promoting candidate to LKG.
  {
    ScopedTempDir tmp("muon_ic_m4_audit_dqm_missing");
    auto daq = std::make_shared<MockDaqPort>();
    daq->state = "configured";
    daq->current_run_dir = (tmp.path / "canary_daq_run").string();
    fs::create_directories(daq->current_run_dir);
    auto dqm = std::make_shared<MockDqmPort>();
    auto calib = std::make_shared<MockCalibrationPort>();
    dqm->ok = false;  // DQM offline/unreachable during startup canary!

    InstrumentCoreOptions opts{};
    opts.work_dir = (tmp.path / "work").string();
    opts.journal_db_path = (tmp.path / "journal.db").string();
    opts.active_deployment_profile = "field_tbm";
    opts.startup_baseline_override = true;
    opts.startup_baseline_value = true;
    opts.require_lease_for_domains = false;
    opts.poll_interval_ms = 40U;
    opts.baseline_duration_s = 1U;
    opts.canary_duration_s = 1U;
    opts.canary_poll_step_ms = 50U;
    opts.canary_min_rate_hz = 2.0;
    opts.canary_max_rate_hz = 50.0;
    opts.hardware_threshold_policy = "auto_drift";
    opts.rethreshold_policy = "auto_rethreshold";
    InstrumentCorePorts ports{};
    ports.daq = daq;
    ports.dqm = dqm;
    ports.calib = calib;

    InstrumentCore core(opts, ports);
    std::string err;
    EXPECT_TRUE(core.Start(err));

    muon::v1::StartRecipeRequest sreq;
    sreq.set_recipe_id("continuous_campaign");
    EXPECT_TRUE(core.StartRecipe(sreq, "op1", "operator").ok);
    EXPECT_TRUE(WaitUntil([&]() {
      const auto t = core.GetCalibrationTelemetry();
      return t.canaries_failed >= 1U &&
             core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT;
    }, 8000));
    EXPECT_TRUE(core.GetCalibrationTelemetry().canaries_passed == 0U);
    EXPECT_TRUE(core.GetCalibrationTelemetry().lkg_threshold_sha256.empty());
    core.Shutdown();
  }

  // 15d. [P2-2] CommitCanaryPedestalAndThresholdOnline failure after passed 0x04 canary MUST NOT
  // promote LKG or enter LIFECYCLE_STATE_ACQUIRING; must fail cleanly into FAULT!
  {
    ScopedTempDir tmp("muon_ic_m4_audit_commit_fail");
    auto daq = std::make_shared<MockDaqPort>();
    daq->state = "configured";
    daq->current_run_dir = (tmp.path / "canary_daq_run").string();
    fs::create_directories(daq->current_run_dir);
    auto dqm = std::make_shared<MockDqmPort>();
    auto calib = std::make_shared<MockCalibrationPort>();
    calib->fail_commit_canary = true;

    InstrumentCoreOptions opts{};
    opts.work_dir = (tmp.path / "work").string();
    opts.journal_db_path = (tmp.path / "journal.db").string();
    opts.active_deployment_profile = "field_tbm";
    opts.startup_baseline_override = true;
    opts.startup_baseline_value = true;
    opts.require_lease_for_domains = false;
    opts.poll_interval_ms = 40U;
    opts.baseline_duration_s = 1U;
    opts.canary_duration_s = 1U;
    opts.canary_poll_step_ms = 50U;
    opts.canary_min_rate_hz = 2.0;
    opts.canary_max_rate_hz = 50.0;
    opts.hardware_threshold_policy = "auto_drift";
    opts.rethreshold_policy = "auto_rethreshold";
    InstrumentCorePorts ports{};
    ports.daq = daq;
    ports.dqm = dqm;
    ports.calib = calib;

    InstrumentCore core(opts, ports);
    std::string err;
    EXPECT_TRUE(core.Start(err));

    muon::v1::StartRecipeRequest sreq;
    sreq.set_recipe_id("continuous_campaign");
    EXPECT_TRUE(core.StartRecipe(sreq, "op1", "operator").ok);
    EXPECT_TRUE(WaitUntil([&]() {
      const auto t = core.GetCalibrationTelemetry();
      return t.canaries_failed >= 1U &&
             core.GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT;
    }, 8000));
    EXPECT_TRUE(core.GetCalibrationTelemetry().canaries_passed == 0U);
    EXPECT_TRUE(core.GetCalibrationTelemetry().lkg_threshold_sha256.empty());
    core.Shutdown();
  }

  std::cout << "  [PASS] Test 15: M4 audit hardening (roles, PAUSED calib, connected stop, missing DQM canary, commit failure)\n";
}

class FakeS3DaqClient final : public muon::instrument::IDaqServiceClient {
 public:
  std::mutex mu;
  bool ok{true};
  bool has_lease{false};
  std::string lease_holder{};
  std::uint64_t lease_expires_utc_ns{0};
  double lease_remaining_seconds{0.0};
  bool maintenance_bypass_active{false};
  std::string maintenance_bypass_reason{};
  std::string maintenance_bypass_issued_by{};
  double maintenance_bypass_remaining_seconds{0.0};
  std::uint64_t status_calls{0};

  muon::instrument::DaqStatusDto GetStatus() override {
    std::lock_guard<std::mutex> lk(mu);
    ++status_calls;
    muon::instrument::DaqStatusDto out{};
    out.ok = ok;
    out.state = "idle";
    out.health = "ok";
    out.link_state = "online";
    out.storage_state = "ready";
    out.has_lease = has_lease;
    out.lease_holder = lease_holder;
    out.lease_expires_utc_ns = lease_expires_utc_ns;
    out.lease_remaining_seconds = lease_remaining_seconds;
    out.maintenance_bypass_active = maintenance_bypass_active;
    out.maintenance_bypass_reason = maintenance_bypass_reason;
    out.maintenance_bypass_issued_by = maintenance_bypass_issued_by;
    out.maintenance_bypass_remaining_seconds = maintenance_bypass_remaining_seconds;
    return out;
  }

  muon::instrument::DaqRunManifestDto GetCurrentRun() override { return {}; }
  muon::instrument::DaqLeaseDto AcquireLease(const std::string&, double, const std::string&) override {
    return {true, false, {}, true, "instrument_core", "tok-1", 30.0};
  }
  muon::instrument::DaqLeaseDto RenewLease(const std::string&, double) override {
    return {true, false, {}, true, "instrument_core", "tok-1", 30.0};
  }
  muon::instrument::DaqLeaseDto ReleaseLease(const std::string&) override {
    return {true, false, {}, false, {}, {}, 0.0};
  }
  muon::instrument::DaqCommandResultDto Connect(const std::string&) override { return {true}; }
  muon::instrument::DaqCommandResultDto Configure(const muon::instrument::DaqConfigureParams&,
                                                  const std::string&) override {
    return {true};
  }
  muon::instrument::DaqCommandResultDto Start(const std::string&) override { return {true}; }
  muon::instrument::DaqCommandResultDto Stop(const std::string&) override { return {true}; }
  muon::instrument::DaqCommandResultDto Abort(const std::string&) override { return {true}; }
  muon::instrument::DaqCommandResultDto Reset(const std::string&) override { return {true}; }
};

void TestS3DaqPollerBreakGlassPropagation() {
  ScopedTempDir tmp("muon_s3_daq_bg");
  auto daq_holder = std::make_unique<FakeS3DaqClient>();
  auto* daq = daq_holder.get();

  muon::instrument::CoordinatorOptions copts{};
  copts.instance_id = "inst-s3-test";
  copts.campaign_id = "camp-s3";
  copts.work_dir = (tmp.path / "work").string();
  copts.conditions_db_dir = (tmp.path / "conditions").string();
  copts.journal_db_path = (tmp.path / "journal.db").string();
  copts.poll_interval_ms = 25U;
  copts.require_lease_for_domains = false;
  copts.topology.machine_id = "shentie-device-3";
  copts.topology.daq.presence = muon::instrument::DomainPresence::kRequired;

  // Verify SafetySupervisorService::AssessHazards ignores snap.daq even if unconfigured/stale.
  {
    muon::instrument::StationSnapshot stale_daq_snap{};
    stale_daq_snap.daq.configured = true;
    stale_daq_snap.daq.required = false;
    stale_daq_snap.daq.fresh = false;
    stale_daq_snap.daq.stale_reason = "never_reachable";
    const auto haz = muon::instrument::SafetySupervisorService::AssessHazards(stale_daq_snap);
    EXPECT_TRUE(haz.hazards.empty());
    EXPECT_TRUE(haz.degraded.empty());
  }

  asio::io_context io_ctx;
  auto work = asio::make_work_guard(io_ctx);
  std::thread io_thr([&]() { io_ctx.run(); });

  muon::instrument::InstrumentCoordinator coord(
      io_ctx, copts, muon::instrument::MakeDefaultLab3SigmaConfig(), std::move(daq_holder),
      nullptr, nullptr, nullptr, muon::instrument::StationDomainClients{});

  EXPECT_TRUE(WaitUntil([&]() {
    std::lock_guard<std::mutex> lk(daq->mu);
    return daq->status_calls >= 1U;
  }, 3000));
  EXPECT_TRUE(coord.core().GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE);
  EXPECT_TRUE(coord.core().GetStatus().safety() == muon::v1::SAFETY_STATE_NORMAL);

  // Activate break_glass:field_op lease and maintenance bypass on DAQ status.
  {
    std::lock_guard<std::mutex> lk(daq->mu);
    daq->has_lease = true;
    daq->lease_holder = "break_glass:field_op";
    daq->lease_expires_utc_ns = 987654321ULL;
    daq->lease_remaining_seconds = 45.0;
    daq->maintenance_bypass_active = true;
    daq->maintenance_bypass_reason = "emergency_probe";
    daq->maintenance_bypass_issued_by = "field_op";
    daq->maintenance_bypass_remaining_seconds = 120.0;
  }

  EXPECT_TRUE(WaitUntil([&]() {
    const auto st = coord.core().GetStatus();
    return st.lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT &&
           st.fault().cause() == muon::v1::FAULT_CAUSE_BREAK_GLASS;
  }, 4000));

  // Verify overview snapshot carries DaqStatus.lease + maintenance_bypass end-to-end.
  {
    const auto ov = coord.core().GetOverview();
    bool saw_daq = false;
    for (const auto& ds : ov.snapshots()) {
      if (ds.kind() == "daq" && ds.has_daq()) {
        saw_daq = true;
        EXPECT_TRUE(ds.daq().has_lease());
        EXPECT_TRUE(ds.daq().lease().holder() == "break_glass:field_op");
        EXPECT_TRUE(ds.daq().has_maintenance_bypass());
        EXPECT_TRUE(ds.daq().maintenance_bypass().active());
        EXPECT_TRUE(ds.daq().maintenance_bypass().reason() == "emergency_probe");
      }
    }
    EXPECT_TRUE(saw_daq);
  }

  // Both FaultReset and SafetyAck MUST fail while break_glass:field_op lease is held on DAQ!
  muon::v1::FaultResetRequest fr;
  fr.set_reason("post_break_glass");
  EXPECT_TRUE(!coord.core().FaultReset(fr, "eng1", "engineer").ok);
  muon::v1::SafetyAckRequest sa;
  sa.set_reason("post_break_glass_ack");
  EXPECT_TRUE(!coord.core().SafetyAck(sa, "op1", "operator").ok);

  // Release break_glass lease on DAQ and wait for StationPoller to observe the cleared lease.
  std::uint64_t calls_at_release = 0;
  {
    std::lock_guard<std::mutex> lk(daq->mu);
    daq->has_lease = false;
    daq->lease_holder.clear();
    daq->lease_expires_utc_ns = 0;
    daq->lease_remaining_seconds = 0.0;
    daq->maintenance_bypass_active = false;
    daq->maintenance_bypass_reason.clear();
    daq->maintenance_bypass_issued_by.clear();
    daq->maintenance_bypass_remaining_seconds = 0.0;
    calls_at_release = daq->status_calls;
  }
  EXPECT_TRUE(WaitUntil([&]() {
    std::lock_guard<std::mutex> lk(daq->mu);
    if (daq->status_calls < calls_at_release + 2U) return false;
    const auto ov = coord.core().GetOverview();
    for (const auto& ds : ov.snapshots()) {
      if (ds.kind() == "daq" && ds.has_daq()) {
        return !ds.daq().has_lease();
      }
    }
    return false;
  }, 4000));

  const auto reset_res = coord.core().FaultReset(fr, "eng1", "engineer");
  EXPECT_TRUE(reset_res.ok);
  EXPECT_TRUE(reset_res.status.lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE);

  coord.Shutdown();
  work.reset();
  io_ctx.stop();
  io_thr.join();
  std::cout << "  [PASS] Test 16: S-3 DAQ StationPoller -> InstrumentCoordinator -> InstrumentCore break_glass latch & recovery\n";
}

}  // namespace

int main() {
  std::cout << "Running instrument.instrument_core_m3_test...\n";
  TestControlStatechartRegionsAndTtl();
  TestGuardEvaluatorCatalogAndTransitionalBusy();
  TestSafetyUnderOperatorAndTwoStepRecovery();
  TestHazardsAndBypassGuards();
  TestShutdownOwnershipGuard();
  TestDaqTransitionalSettling();
  TestValidateRecipeDiagnostics();
  TestSqliteInstrumentJournalWalAndAlarms();
  TestConfigServiceT2ProfilesAndSafetyLock();
  TestStationHostCoordinatorRole();
  TestStartupOverridesPreservedAndInitialJournal();
  TestM35OptionCAndSplitBrainRegressions();
  TestM4BreakGlassFaultAndLeaseRecovery();
  TestM4Step2ConsolidationRegressions();
  TestM4AuditHardeningRegressions();
  TestS3DaqPollerBreakGlassPropagation();
  std::cout << "instrument.instrument_core_m3_test PASS (16/16)\n";
  return 0;
}
