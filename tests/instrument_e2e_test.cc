#include "muon/instrument/campaign_config.hh"
#include "muon/instrument/domain_clients.hh"
#include "muon/instrument/http_client.hh"
#include "muon/instrument/instrument_coordinator.hh"
#include "muon/instrument/instrument_server.hh"

#include <signal.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <asio/io_context.hpp>

#define EXPECT_TRUE(cond)                                                              \
  do {                                                                                 \
    if (!(cond)) {                                                                     \
      std::cerr << "FAIL [" << __FILE__ << ":" << __LINE__ << "]: " #cond << "\n";     \
      std::exit(1);                                                                    \
    }                                                                                  \
  } while (0)

namespace {

using namespace muon::instrument;

std::int64_t TestNowUtcNs() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

struct FakeEnvState {
  std::mutex mu;
  std::string daq_state{"disconnected"};
  bool lease_active{false};
  std::string lease_owner{};
  std::string lease_id{};
  std::uint64_t valid_frames{1000};
  std::uint64_t run_seq{0};
  std::string last_run_id{};
  std::string last_run_type{};
  std::string last_threshold_file{};
  std::string last_threshold_sha{};
  std::uint32_t last_fired_strips{0};
  std::uint32_t last_trigger_layers{0};

  AcousticRegime dqm_regime{AcousticRegime::kQuiet};
  double dqm_rate_1s_hz{65.0};
  std::vector<DqmHotStripDto> dqm_hot_strips{};

  std::uint64_t calib_seq{0};
  std::uint64_t last_threshold_epoch_id{0};
  double next_median_mean{10000.0};
  double next_median_sigma{600.0};
};

class FakeDaqClient final : public IDaqServiceClient {
 public:
  explicit FakeDaqClient(std::shared_ptr<FakeEnvState> st) : st_(std::move(st)) {}

  DaqStatusDto GetStatus() override {
    std::lock_guard<std::mutex> lk(st_->mu);
    if (st_->daq_state == "running") st_->valid_frames += 50;
    DaqStatusDto d{};
    d.ok = true;
    d.state = st_->daq_state;
    d.health = (st_->daq_state == "fault") ? "fault" : "ok";
    d.link_state = (st_->daq_state == "disconnected") ? "offline" : "online";
    d.valid_frames = st_->valid_frames;
    return d;
  }

  DaqRunManifestDto GetCurrentRun() override {
    std::lock_guard<std::mutex> lk(st_->mu);
    DaqRunManifestDto m{};
    m.ok = !st_->last_run_id.empty();
    m.run_id = st_->last_run_id;
    m.run_dir = "/tmp/fake_daq/" + st_->last_run_id;
    m.run_type = st_->last_run_type;
    return m;
  }

  DaqLeaseDto AcquireLease(const std::string& owner,
                           double ttl_seconds,
                           const std::string& existing) override {
    std::lock_guard<std::mutex> lk(st_->mu);
    DaqLeaseDto l{};
    if (st_->lease_active && existing != st_->lease_id) {
      l.locked_by_other = true;
      l.error = "locked";
      return l;
    }
    st_->lease_active = true;
    st_->lease_owner = owner;
    if (st_->lease_id.empty()) st_->lease_id = "fake-lease-1";
    l.ok = true;
    l.active = true;
    l.owner = owner;
    l.lease_id = st_->lease_id;
    l.remaining_seconds = ttl_seconds;
    return l;
  }

  DaqLeaseDto RenewLease(const std::string& lease_id, double ttl_seconds) override {
    std::lock_guard<std::mutex> lk(st_->mu);
    DaqLeaseDto l{};
    if (!st_->lease_active || lease_id != st_->lease_id) {
      l.error = "not held";
      return l;
    }
    l.ok = true;
    l.active = true;
    l.owner = st_->lease_owner;
    l.lease_id = st_->lease_id;
    l.remaining_seconds = ttl_seconds;
    return l;
  }

  DaqLeaseDto ReleaseLease(const std::string& lease_id) override {
    std::lock_guard<std::mutex> lk(st_->mu);
    DaqLeaseDto l{};
    if (st_->lease_active && lease_id == st_->lease_id) {
      st_->lease_active = false;
      st_->lease_owner.clear();
      st_->lease_id.clear();
    }
    l.ok = true;
    l.active = false;
    return l;
  }

  DaqCommandResultDto Connect(const std::string& lease_id) override {
    std::lock_guard<std::mutex> lk(st_->mu);
    if (st_->lease_active && lease_id != st_->lease_id) return {false, true, 423, "", "", "locked"};
    st_->daq_state = "connected";
    return {true, false, 200, "disconnected", "connected", ""};
  }

  DaqCommandResultDto Configure(const DaqConfigureParams& params,
                                const std::string& lease_id) override {
    std::lock_guard<std::mutex> lk(st_->mu);
    if (st_->lease_active && lease_id != st_->lease_id) return {false, true, 423, "", "", "locked"};
    st_->last_run_type = params.run_type;
    st_->last_threshold_file = params.threshold_file;
    st_->last_threshold_sha = params.trigger_threshold_config_sha256;
    st_->last_threshold_epoch_id = params.threshold_epoch_id;
    st_->last_fired_strips = params.fired_strips;
    st_->last_trigger_layers = params.trigger_layers;
    st_->daq_state = "configured";
    return {true, false, 200, "connected", "configured", ""};
  }

  DaqCommandResultDto Start(const std::string& lease_id) override {
    std::lock_guard<std::mutex> lk(st_->mu);
    if (st_->lease_active && lease_id != st_->lease_id) return {false, true, 423, "", "", "locked"};
    st_->last_run_id = "fake-run-" + std::to_string(++st_->run_seq);
    st_->daq_state = "running";
    return {true, false, 200, "configured", "running", ""};
  }

  DaqCommandResultDto Stop(const std::string& lease_id) override {
    std::lock_guard<std::mutex> lk(st_->mu);
    if (st_->lease_active && lease_id != st_->lease_id) return {false, true, 423, "", "", "locked"};
    st_->daq_state = "configured";
    return {true, false, 200, "running", "configured", ""};
  }

  DaqCommandResultDto Abort(const std::string&) override {
    std::lock_guard<std::mutex> lk(st_->mu);
    st_->daq_state = "fault";
    return {true, false, 200, "running", "fault", ""};
  }

  DaqCommandResultDto Reset(const std::string&) override {
    std::lock_guard<std::mutex> lk(st_->mu);
    st_->daq_state = "disconnected";
    return {true, false, 200, "fault", "disconnected", ""};
  }

 private:
  std::shared_ptr<FakeEnvState> st_;
};

class FakeDqmClient final : public IDqmServiceClient {
 public:
  explicit FakeDqmClient(std::shared_ptr<FakeEnvState> st) : st_(std::move(st)) {}

  DqmStatusDto GetStatus() override {
    std::lock_guard<std::mutex> lk(st_->mu);
    DqmStatusDto d{};
    d.ok = true;
    d.health = "ok";
    d.regime = st_->dqm_regime;
    d.frames = st_->valid_frames;
    d.valid_frames = st_->valid_frames;
    d.trigger_rate_1s_hz = st_->dqm_rate_1s_hz;
    d.trigger_rate_10s_hz = st_->dqm_rate_1s_hz;
    d.hot_strips = st_->dqm_hot_strips;
    return d;
  }

 private:
  std::shared_ptr<FakeEnvState> st_;
};

class FakeCalibRunner final : public ICalibrationRunner {
 public:
  explicit FakeCalibRunner(std::shared_ptr<FakeEnvState> st) : st_(std::move(st)) {}

  BaselineExtractResult ExtractBaseline(const BaselineExtractRequest& req) override {
    std::lock_guard<std::mutex> lk(st_->mu);
    const std::uint64_t seq = ++st_->calib_seq;
    BaselineExtractResult r{};
    r.ok = true;
    r.out_csv = req.out_csv;
    r.out_meta = req.out_meta;
    r.sha256 = "ped-sha-" + std::to_string(seq);
    r.frames_processed = 1000;
    r.channels_fitted = 2304;
    r.median_mean_adc = st_->next_median_mean;
    r.median_sigma_adc = st_->next_median_sigma;
    return r;
  }

  BuildThresholdsResult BuildThresholds(const BuildThresholdsRequest& req) override {
    std::lock_guard<std::mutex> lk(st_->mu);
    const std::uint64_t seq = st_->calib_seq;
    BuildThresholdsResult r{};
    r.ok = true;
    r.plane_budget_ok = true;
    r.out_csv = req.out_csv;
    r.out_meta = req.out_meta;
    r.daq_th_csv = req.daq_th_csv;
    r.sha256 = "th-sha-" + std::to_string(seq);
    r.masked_total = 798U + static_cast<std::uint32_t>(req.hot_mask_overlay.size());
    r.masked_unconnected = 768U;
    r.masked_emi = 30U;
    r.masked_manual = static_cast<std::uint32_t>(req.hot_mask_overlay.size());
    return r;
  }

 private:
  std::shared_ptr<FakeEnvState> st_;
};

class RecordingServer final : public IInstrumentServer {
 public:
  bool Start(std::string&) override { return true; }
  void Stop() override {}
  std::uint16_t bound_port() const noexcept override { return 0; }
  void PublishEvent(const InstrumentCloudEvent& ev) override {
    std::lock_guard<std::mutex> lk(mu);
    events.push_back(ev);
  }
  bool HasEventType(const std::string& type) {
    std::lock_guard<std::mutex> lk(mu);
    for (const auto& e : events) {
      if (e.type == type) return true;
    }
    return false;
  }

  std::mutex mu;
  std::vector<InstrumentCloudEvent> events;
};

template <typename Pred>
bool WaitUntil(Pred&& pred, int timeout_ms) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  return pred();
}

void RunDeterministicScenarios() {
  // Covers instrument:FR-002, FR-003, FR-004, FR-005 on Standalone Asio + HFSM2 with
  // zero HTTP/libhv dependency in InstrumentCoordinator!
  auto env = std::make_shared<FakeEnvState>();

  CampaignConfig cfg = MakeDefaultLab3SigmaConfig();
  cfg.hardware_threshold_policy = HardwareThresholdPolicy::kAdaptiveBounded;
  cfg.rethreshold_policy = RethresholdPolicy::kDriftDeadband;
  cfg.baseline_schedule.duration_seconds = 1U;
  cfg.baseline_schedule.interval_seconds = 2U;
  cfg.baseline_schedule.max_deferral_seconds = 30U;
  cfg.rate_bands.canary_duration_seconds = 1U;
  cfg.rate_bands.abs_min_hz = 5.0;
  cfg.rate_bands.abs_max_hz = 200.0;
  cfg.thresholds.drift_deadband_mean_adc = 20.0;
  cfg.control_lease.lease_ttl_seconds = 30U;
  cfg.control_lease.manual_auto_revert_enabled = true;
  cfg.control_lease.manual_auto_revert_seconds = 1U;

  CoordinatorOptions opts{};
  opts.campaign_id = "camp-det-test";
  opts.work_dir = "/tmp/muon_inst_det_test";
  opts.poll_interval_ms = 50U;
  opts.baseline_poll_step_ms = 50U;
  opts.canary_poll_step_ms = 50U;
  opts.topology.safety.poll_interval_ms = 50U;

  asio::io_context io_ctx;
  auto guard = asio::make_work_guard(io_ctx);
  RecordingServer rec_server;

  InstrumentCoordinator coord(io_ctx,
                              opts,
                              cfg,
                              std::make_unique<FakeDaqClient>(env),
                              std::make_unique<FakeDqmClient>(env),
                              std::make_unique<FakeCalibRunner>(env),
                              &rec_server);

  std::thread io_thread([&io_ctx]() { io_ctx.run(); });

  // Scenario 1: Startup 0x0F -> extraction -> 0x0B canary PASS -> RunningPhysics (LKG promoted).
  EXPECT_TRUE(coord.RequestStartCampaign().ok);
  EXPECT_TRUE(WaitUntil(
      [&]() { return coord.SnapshotStatus().lifecycle == CampaignLifecycleState::kRunningPhysics; },
      6000));
  auto st = coord.SnapshotStatus();
  EXPECT_TRUE(st.lease_held);
  EXPECT_TRUE(st.baselines_completed >= 1U);
  EXPECT_TRUE(st.canaries_passed == 1U);
  EXPECT_TRUE(st.lkg_threshold_sha256 == "th-sha-1");
  EXPECT_TRUE(st.active_threshold_sha256 == "th-sha-1");

  // Scenario 2: TBM microphonics (EXCAVATING) defers scheduled 0x0F baseline & never masks strips!
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->dqm_regime = AcousticRegime::kExcavating;
    env->dqm_hot_strips.push_back(DqmHotStripDto{0, 1, 5, 0, 'X', 12, 0.95, 25.0});
  }
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto s = coord.SnapshotStatus();
        return s.regime == AcousticRegime::kExcavating && s.baselines_deferred_excavating >= 1U;
      },
      5000));
  st = coord.SnapshotStatus();
  EXPECT_TRUE(st.lifecycle == CampaignLifecycleState::kRunningPhysics);
  EXPECT_TRUE(st.hot_strips_masked_runtime == 0U);  // Zero single-strip masking during EXCAVATING!

  // Scenario 3: Return to QUIET with drift > deadband AND bad canary rate -> automatic rollback to LKG!
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->dqm_hot_strips.clear();
    env->dqm_regime = AcousticRegime::kQuiet;
    env->next_median_mean = 10200.0;  // Exceeds 20 ADC deadband -> triggers new threshold + canary.
    env->dqm_rate_1s_hz = 999.0;      // Violates abs_max_hz=200 -> forces canary FAIL!
  }
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto s = coord.SnapshotStatus();
        return s.rollbacks_executed >= 1U &&
               s.lifecycle == CampaignLifecycleState::kRunningPhysics;
      },
      8000));
  st = coord.SnapshotStatus();
  EXPECT_TRUE(st.canaries_failed >= 1U);
  EXPECT_TRUE(st.active_threshold_sha256 == "th-sha-1");  // Rolled back to LKG!
  EXPECT_TRUE(rec_server.HasEventType("muon.instrument.canary_failed_rollback"));
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->dqm_rate_1s_hz = 65.0;  // Restore healthy rate.
  }

  // Scenario 4: Explicit autonomous -> manual lease release + monotonic steady_timer auto-revert!
  ModeChangeRequest mreq{};
  mreq.mode = "manual";
  mreq.reason = "operator_desktop_check";
  mreq.has_auto_revert_override = true;
  mreq.auto_revert_seconds = 1U;
  auto mres = coord.RequestSetMode(mreq);
  EXPECT_TRUE(mres.ok);
  EXPECT_TRUE(mres.snapshot.lifecycle == CampaignLifecycleState::kManualHold);
  EXPECT_TRUE(!mres.snapshot.lease_held);
  {
    std::lock_guard<std::mutex> lk(env->mu);
    EXPECT_TRUE(!env->lease_active);
    EXPECT_TRUE(env->daq_state != "running");
  }

  // Wait for 1s monotonic auto-revert back to autonomous!
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto s = coord.SnapshotStatus();
        return s.mode == "autonomous" && s.lease_held;
      },
      5000));

  // Verify OpenMetrics exposition includes # EOF and key metrics.
  const std::string om = coord.RenderOpenMetrics();
  EXPECT_TRUE(om.find("muon_instrument_rollbacks_total 1") != std::string::npos);
  EXPECT_TRUE(om.find("# EOF\n") != std::string::npos);

  coord.Shutdown();
  guard.reset();
  io_ctx.stop();
  io_thread.join();
  std::cout << "  [PASS] deterministic coordinator scenarios (FR-002..FR-005)\n";
}

class FakeHvClient final : public IHvDomainClient {
 public:
  explicit FakeHvClient(std::shared_ptr<FakeEnvState> st) : st_(std::move(st)) {}
  HvStatusDto GetStatus() override {
    std::lock_guard<std::mutex> lk(mu_);
    HvStatusDto d{};
    d.ok = true;
    d.health = tripped_ ? "fault" : "ok";
    d.observed_utc_ns = TestNowUtcNs();
    d.channels.push_back(HvChannelDto{"mesh_top", "mesh", ramping_ ? "ramping_down" : "on", 880.0,
                                      mesh_v_, 12.0, tripped_});
    d.channels.push_back(HvChannelDto{"drift", "drift", "on", 980.0, 980.0, 5.0, false});
    return d;
  }
  DomainSafetyActionDto SafeStandby(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu_);
    ++safe_standby_calls;
    ramping_ = true;
    return {true, 200, ""};
  }
  DomainSafetyActionDto Abort(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu_);
    ++abort_calls;
    mesh_v_ = 0.0;
    return {true, 200, ""};
  }
  DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t ttl, const std::string&) override {
    std::lock_guard<std::mutex> lk(mu_);
    last_bypass_ttl = ttl;
    return {true, 200, ""};
  }

  std::mutex mu_;
  std::shared_ptr<FakeEnvState> st_;
  double mesh_v_{880.0};
  bool ramping_{false};
  bool tripped_{false};
  int safe_standby_calls{0};
  int abort_calls{0};
  std::uint32_t last_bypass_ttl{0};
};

class FakeEnvInternalClient final : public IEnvDomainClient {
 public:
  EnvStatusDto GetStatus() override {
    std::lock_guard<std::mutex> lk(mu);
    EnvStatusDto d{};
    d.ok = true;
    d.health = "ok";
    d.observed_utc_ns = TestNowUtcNs();
    d.zone = "internal";
    d.temperature_c = temp_c;
    d.humidity_rh = rh;
    d.dewpoint_c = dewpoint_c;
    return d;
  }
  std::mutex mu;
  double temp_c{26.0};
  double rh{42.0};
  double dewpoint_c{12.0};
};

class FakePoseClient final : public IPoseDomainClient {
 public:
  PoseStatusDto GetStatus() override {
    std::lock_guard<std::mutex> lk(mu);
    PoseStatusDto d{};
    d.ok = true;
    d.health = "ok";
    d.observed_utc_ns = TestNowUtcNs();
    d.roll_deg = roll_deg;
    d.pitch_deg = pitch_deg;
    d.yaw_deg = yaw_deg;
    return d;
  }
  DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t, const std::string&) override {
    return {true, 200, ""};
  }
  std::mutex mu;
  double roll_deg{0.4};
  double pitch_deg{-1.2};
  double yaw_deg{15.0};
};

class FakeContextClient final : public IContextServiceClient {
 public:
  ContextStateDto GetContextState() override {
    std::lock_guard<std::mutex> lk(mu);
    ContextStateDto out = state;
    out.observed_utc_ns = TestNowUtcNs();
    return out;
  }
  ContextBackfillBatchDto PollBackfill(std::uint64_t since) override {
    std::lock_guard<std::mutex> lk(mu);
    ContextBackfillBatchDto out{};
    out.ok = true;
    if (since < backfill_cursor) {
      out.next_cursor = backfill_cursor;
      out.context_intervals = backfill_ctx;
      out.ring_intervals = backfill_rings;
    } else {
      out.next_cursor = since;
    }
    return out;
  }
  std::mutex mu;
  ContextStateDto state{true, "", 1781409600000000000LL, ContextNoiseLevel::kQuiet,
                        ContextMotionState::kStationary, "tbm_stopped", 0.95, "official_log",
                        false, true, 1368, true, 2052.0};
  std::uint64_t backfill_cursor{0};
  std::vector<ContextIntervalBridgeRecord> backfill_ctx{};
  std::vector<RingPositionInput> backfill_rings{};
};

class FakeVibrationInternalClient final : public IVibrationDomainClient {
 public:
  VibrationStatusDto GetStatus() override {
    std::lock_guard<std::mutex> lk(mu);
    VibrationStatusDto d{};
    d.ok = true;
    d.health = shock ? "fault" : "ok";
    d.observed_utc_ns = TestNowUtcNs();
    d.zone = "internal";
    d.vel_norm_mm_s = shock ? 20.0 : 0.1;
    d.peak_g = shock ? 2.1 : 0.01;
    d.shock_detected = shock;
    return d;
  }
  DomainSafetyActionDto AckShock(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu);
    ++ack_calls;
    return {true, 200, ""};
  }
  std::mutex mu;
  bool shock{false};
  int ack_calls{0};
};

void RunConditionsBridgeAppendOnlyAndMonotonicTest() {
  // ADR-018 P1-2 & P1-3: ConditionsBridge enforces strictly monotonic valid_from_ns on open-ended
  // causal IOVs and never mutates existing rows.
  const std::string dir = "/tmp/muon_inst_bridge_mono_" + std::to_string(::getpid());
  ConditionsBridge bridge;
  std::string err;
  EXPECT_TRUE(bridge.Open(dir, err));

  GasGainBridgeSample s1{};
  s1.observed_utc_ns = 1781409600000000000LL;
  s1.box_temperature_c = 25.0;
  s1.box_pressure_gauge_kpa = 0.2;
  s1.mesh_voltages_v = {520.0, 520.0, 520.0};
  bool emitted = false;
  std::string sha;
  EXPECT_TRUE(bridge.MaybeRecordGasGainEnv(s1, "camp-m", "run-1", emitted, sha, err));
  EXPECT_TRUE(emitted);

  // Forward timestamp succeeds (exceeds temp deadband).
  GasGainBridgeSample s2 = s1;
  s2.observed_utc_ns = 1781409660000000000LL;
  s2.box_temperature_c = 27.0;
  EXPECT_TRUE(bridge.MaybeRecordGasGainEnv(s2, "camp-m", "run-1", emitted, sha, err));
  EXPECT_TRUE(emitted);
  EXPECT_TRUE(bridge.gas_gain_iovs_written() == 2U);

  // Backwards timestamp MUST be rejected!
  GasGainBridgeSample s_back = s2;
  s_back.observed_utc_ns = 1781409630000000000LL;  // < s2.observed_utc_ns
  s_back.box_temperature_c = 30.0;
  EXPECT_TRUE(!bridge.MaybeRecordGasGainEnv(s_back, "camp-m", "run-1", emitted, sha, err));
  EXPECT_TRUE(err.find("non-monotonic") != std::string::npos);
  EXPECT_TRUE(!emitted);
  EXPECT_TRUE(bridge.gas_gain_iovs_written() == 2U);

  bridge.Close();
  std::cout << "  [PASS] ConditionsBridge append-only & monotonic valid_from_ns enforcement\n";
}

void RunV2SafetyBridgeAndFrozenPolicyScenarios() {
  // Covers ADR-018:
  //   1. Default `frozen` FPGA threshold policy (0x0F updates PedestalCalibration while keeping
  //      threshold_epoch_id == 1 & active_threshold_sha256 frozen!)
  //   2. 24/7 SafetySupervisor preemption in ManualHold + scoped TTL maintenance_bypass + SafetyAck
  //   3. Single-writer ConditionsBridge + ExtrinsicsSynthesizer (GasGainEnv, Attitude,
  //      StationExtrinsics rev 1 + delayed TBM ring rev 2 backfill into conditions.db!)
  auto env = std::make_shared<FakeEnvState>();
  auto* hv_raw = new FakeHvClient(env);
  auto* envi_raw = new FakeEnvInternalClient();
  auto* vibi_raw = new FakeVibrationInternalClient();
  auto* pose_raw = new FakePoseClient();
  auto* ctx_raw = new FakeContextClient();

  StationDomainClients doms{};
  doms.hv.reset(hv_raw);
  doms.env_internal.reset(envi_raw);
  doms.vibration_internal.reset(vibi_raw);
  doms.pose.reset(pose_raw);
  doms.context.reset(ctx_raw);

  CampaignConfig cfg = MakeDefaultLab3SigmaConfig();  // Default hardware_threshold_policy == kFrozen!
  EXPECT_TRUE(cfg.hardware_threshold_policy == HardwareThresholdPolicy::kFrozen);
  cfg.baseline_schedule.duration_seconds = 1U;
  cfg.baseline_schedule.interval_seconds = 1U;
  cfg.rate_bands.canary_duration_seconds = 1U;
  cfg.feedback_control.settling_blank_seconds = 2U;

  const std::string cond_dir = "/tmp/muon_inst_v2_cond_" + std::to_string(::getpid());
  CoordinatorOptions opts{};
  opts.campaign_id = "camp-v2-test";
  opts.work_dir = "/tmp/muon_inst_v2_work_" + std::to_string(::getpid());
  opts.conditions_db_dir = cond_dir;
  opts.poll_interval_ms = 50U;
  opts.safety_poll_interval_ms = 50U;
  opts.baseline_poll_step_ms = 50U;
  opts.canary_poll_step_ms = 50U;
  opts.topology.safety.poll_interval_ms = 50U;
  opts.topology.machine_id = "shentie-device-3";
  opts.topology.site.site_origin_id = "shentie-line-1";
  opts.topology.site.lever_arm_z_m = 1.25;

  asio::io_context io_ctx;
  auto guard = asio::make_work_guard(io_ctx);
  RecordingServer rec_server;

  InstrumentCoordinator coord(io_ctx, opts, cfg, std::make_unique<FakeDaqClient>(env),
                              std::make_unique<FakeDqmClient>(env),
                              std::make_unique<FakeCalibRunner>(env), &rec_server,
                              std::move(doms));

  std::thread io_thread([&io_ctx]() { io_ctx.run(); });

  // 1. Start campaign -> reaches RunningPhysics with threshold_epoch_id == 1; then a 2nd 0x0F
  //    baseline runs with huge drift, yet `frozen` policy keeps threshold_epoch_id == 1 & th-sha-1!
  EXPECT_TRUE(coord.RequestStartCampaign().ok);
  EXPECT_TRUE(WaitUntil(
      [&]() { return coord.SnapshotStatus().lifecycle == CampaignLifecycleState::kRunningPhysics; },
      6000));
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->next_median_mean = 11500.0;  // Large pedestal shift!
  }
  EXPECT_TRUE(WaitUntil([&]() { return coord.SnapshotStatus().baselines_completed >= 2U; }, 6000));
  auto st = coord.SnapshotStatus();
  EXPECT_TRUE(st.threshold_epoch_id == 1U);
  EXPECT_TRUE(st.active_threshold_sha256 == "th-sha-1");
  EXPECT_TRUE(st.gas_gain_iovs_written >= 1U);
  EXPECT_TRUE(st.attitude_iovs_written >= 1U);
  EXPECT_TRUE(st.extrinsics_iovs_written >= 1U);

  // 2. Inject 24h delayed TBM Ring 1369 backfill -> ConditionsBridge writes rev 2 extrinsics & context!
  {
    std::lock_guard<std::mutex> lk(ctx_raw->mu);
    ContextIntervalBridgeRecord ci{};
    ci.campaign_id = "camp-v2-test";
    ci.revision = 2;
    ci.noise_level = "elevated_coherent";
    ci.motion_state = "moving";
    ci.regime_label = "tbm_excavating";
    ci.origin_tier = "official_log";
    ci.start_utc_ns = 1781323200000000000LL;
    ci.end_utc_ns = 1781325000000000000LL;
    ctx_raw->backfill_ctx.push_back(ci);

    RingPositionInput rp{};
    rp.valid = true;
    rp.ring_no = 1369;
    rp.has_chainage_m = true;
    rp.chainage_m = 2053.5;
    rp.revision = 2;
    rp.valid_from_utc_ns = 1781323200000000000LL;
    rp.valid_to_utc_ns = 1781325000000000000LL;
    ctx_raw->backfill_rings.push_back(rp);
    ctx_raw->backfill_cursor = 1U;
  }
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto s = coord.SnapshotStatus();
        return s.context_iovs_written >= 1U && s.extrinsics_iovs_written >= 2U;
      },
      3000));

  // 3. Switch to ManualHold -> trigger condensation risk in env/internal -> SafetySupervisor
  //    MUST still fire lease-exempt hv.SafeStandby() even in ManualHold!
  ModeChangeRequest mreq{};
  mreq.mode = "manual";
  mreq.reason = "bench_test";
  EXPECT_TRUE(coord.RequestSetMode(mreq).ok);
  {
    std::lock_guard<std::mutex> lk(envi_raw->mu);
    envi_raw->rh = 92.0;
    envi_raw->dewpoint_c = 25.2;  // T - T_dew = 0.8 C < 2.0 C -> condensation interlock!
  }
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto s = coord.SnapshotStatus();
        return s.safety == SafetySupervisorState::kInterlocked &&
               s.safety_preemptions_executed >= 1U;
      },
      3000));
  // Lease-exempt safe_standby is dispatched asynchronously on the poller command worker.
  EXPECT_TRUE(WaitUntil(
      [&]() {
        std::lock_guard<std::mutex> lk(hv_raw->mu_);
        return hv_raw->safe_standby_calls >= 1;
      },
      2000));
  // SafetyAck MUST fail with 409 while hazard is still active!
  EXPECT_TRUE(!coord.RequestSafetyAck({"premature_ack"}).ok);

  // P0-4: Maintenance bypass validation & non-bypassable physical hazard enforcement!
  // (a) Missing operator_id -> rejected 400
  {
    const auto r = coord.RequestSafetyBypass({10U, "no_operator", "", {"vibration"}});
    EXPECT_TRUE(!r.ok && r.status_code == 400 && r.error_code == "OPERATOR_ID_REQUIRED");
  }
  // (b) Missing scope -> rejected 400
  {
    const auto r = coord.RequestSafetyBypass({10U, "no_scope", "alice", {}});
    EXPECT_TRUE(!r.ok && r.status_code == 400 && r.error_code == "BYPASS_SCOPE_REQUIRED");
  }
  // (c) Non-bypassable hazard or wildcard in scope -> rejected 400
  {
    const auto r1 =
        coord.RequestSafetyBypass({10U, "bad_scope", "alice", {"env_internal_condensation_risk"}});
    EXPECT_TRUE(!r1.ok && r1.status_code == 400 && r1.error_code == "NON_BYPASSABLE_HAZARD");
    const auto r2 = coord.RequestSafetyBypass({10U, "wildcard", "alice", {"all"}});
    EXPECT_TRUE(!r2.ok && r2.status_code == 400 && r2.error_code == "NON_BYPASSABLE_HAZARD");
  }
  // (d) Valid scoped bypass for vibration MUST NOT suppress active non-bypassable condensation!
  {
    const auto r = coord.RequestSafetyBypass({10U, "vib_work", "alice", {"vibration"}});
    EXPECT_TRUE(r.ok);
    EXPECT_TRUE(r.snapshot.maintenance_bypass_operator_id == "alice");
    EXPECT_TRUE(!coord.RequestSafetyAck({"still_condensing"}).ok);
    EXPECT_TRUE(coord.RequestSafetyBypass({0U, "cancel", "alice", {}}).ok);
  }

  // Clear condensation hazard -> SafetyAck succeeds cleanly!
  {
    std::lock_guard<std::mutex> lk(envi_raw->mu);
    envi_raw->rh = 40.0;
    envi_raw->dewpoint_c = 10.0;
  }
  EXPECT_TRUE(WaitUntil([&]() { return coord.RequestSafetyAck({"hazard_cleared"}).ok; }, 2000));
  EXPECT_TRUE(coord.SnapshotStatus().safety == SafetySupervisorState::kNormal);

  // (e) Bypassable hazard (vibration shock): scoped 1s TTL bypass allows SafetyAck, and upon TTL
  //     expiry while shock remains active, SafetySupervisor automatically re-interlocks!
  {
    std::lock_guard<std::mutex> lk(vibi_raw->mu);
    vibi_raw->shock = true;
  }
  EXPECT_TRUE(WaitUntil(
      [&]() { return coord.SnapshotStatus().safety == SafetySupervisorState::kInterlocked; },
      3000));
  EXPECT_TRUE(!coord.RequestSafetyAck({"shock_active"}).ok);
  EXPECT_TRUE(
      coord.RequestSafetyBypass({1U, "bench_shock_work", "bob", {"vibration_internal_acute_shock"}})
          .ok);
  EXPECT_TRUE(coord.RequestSafetyAck({"bypassed_shock_ack"}).ok);
  EXPECT_TRUE(coord.SnapshotStatus().safety == SafetySupervisorState::kNormal);
  // Keep shock latched so TTL expiry re-interlocks!
  {
    std::lock_guard<std::mutex> lk(vibi_raw->mu);
    vibi_raw->shock = true;
  }
  EXPECT_TRUE(WaitUntil(
      [&]() { return coord.SnapshotStatus().safety == SafetySupervisorState::kInterlocked; },
      3000));
  {
    std::lock_guard<std::mutex> lk(vibi_raw->mu);
    vibi_raw->shock = false;
  }
  EXPECT_TRUE(WaitUntil([&]() { return coord.RequestSafetyAck({"shock_cleared"}).ok; }, 2000));
  EXPECT_TRUE(coord.SnapshotStatus().safety == SafetySupervisorState::kNormal);

  coord.Shutdown();
  guard.reset();
  io_ctx.stop();
  io_thread.join();
  std::cout << "  [PASS] v2 frozen-threshold, 24/7 safety preemption, TTL bypass & ConditionsBridge\n";
}

class BlockingHvClient final : public IHvDomainClient {
 public:
  HvStatusDto GetStatus() override {
    // Simulates a hung/black-holed endpoint: every poll blocks far longer than the 50 ms poll period.
    std::this_thread::sleep_for(std::chrono::milliseconds(600));
    HvStatusDto d{};
    d.ok = false;
    d.error = "read timeout";
    return d;
  }
  DomainSafetyActionDto SafeStandby(const std::string&) override {
    safe_standby_calls.fetch_add(1);
    return {true, 200, ""};
  }
  DomainSafetyActionDto Abort(const std::string&) override { return {true, 200, ""}; }
  DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t, const std::string&) override {
    return {true, 200, ""};
  }
  std::atomic<int> safe_standby_calls{0};
};

class ScriptedEnvClient final : public IEnvDomainClient {
 public:
  EnvStatusDto GetStatus() override {
    std::lock_guard<std::mutex> lk(mu);
    EnvStatusDto d{};
    d.ok = true;
    d.health = "ok";
    d.zone = "internal";
    d.temperature_c = 26.0;
    d.humidity_rh = 40.0;
    d.dewpoint_c = 11.0;
    // frozen == the sensor keeps answering ok with the SAME sample (dead bus behind the service).
    d.observed_utc_ns = frozen ? frozen_ns : TestNowUtcNs();
    return d;
  }
  std::mutex mu;
  bool frozen{false};
  std::int64_t frozen_ns{0};
};

class UnreachablePoseClient final : public IPoseDomainClient {
 public:
  PoseStatusDto GetStatus() override {
    PoseStatusDto d{};
    d.ok = false;
    d.error = "connection refused";
    return d;
  }
  DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t, const std::string&) override {
    return {true, 200, ""};
  }
};

void RunPollerRobustnessAndStalenessScenarios() {
  // ADR-018 P0-2 / P0-3 regression:
  //   (a) a hung domain endpoint must NOT block the coordinator strand (API latency stays low);
  //   (b) a REQUIRED domain returning frozen data must interlock the station;
  //   (c) stale/unreachable OPTIONAL domains must put SafetySupervisor into Degraded;
  //   (d) stale data is never used to evaluate physical hazards.
  auto env = std::make_shared<FakeEnvState>();
  auto* hv_raw = new BlockingHvClient();
  auto* envi_raw = new ScriptedEnvClient();

  StationDomainClients doms{};
  doms.hv.reset(hv_raw);
  doms.env_internal.reset(envi_raw);
  doms.pose.reset(new UnreachablePoseClient());

  CampaignConfig cfg = MakeDefaultLab3SigmaConfig();
  CoordinatorOptions opts{};
  opts.campaign_id = "camp-robust-test";
  opts.work_dir = "/tmp/muon_inst_robust_work_" + std::to_string(::getpid());
  opts.poll_interval_ms = 50U;
  opts.topology.safety.poll_interval_ms = 50U;
  opts.topology.safety.default_max_age_s = 1.0;
  opts.topology.hv.presence = DomainPresence::kOptional;
  opts.topology.pose.presence = DomainPresence::kOptional;
  opts.topology.env_internal.presence = DomainPresence::kRequired;

  asio::io_context io_ctx;
  auto guard = asio::make_work_guard(io_ctx);
  RecordingServer rec_server;
  InstrumentCoordinator coord(io_ctx, opts, cfg, std::make_unique<FakeDaqClient>(env),
                              std::make_unique<FakeDqmClient>(env),
                              std::make_unique<FakeCalibRunner>(env), &rec_server,
                              std::move(doms));
  std::thread io_thread([&io_ctx]() { io_ctx.run(); });

  // (c) hv (hung) and pose (unreachable) are optional -> Degraded, never Interlocked.
  EXPECT_TRUE(WaitUntil(
      [&]() { return coord.SnapshotStatus().safety == SafetySupervisorState::kDegraded; }, 4000));
  {
    const auto st = coord.SnapshotStatus();
    EXPECT_TRUE(st.domains.degraded_detail.find("pose") != std::string::npos);
    EXPECT_TRUE(st.domains.degraded_detail.find("hv") != std::string::npos);
    EXPECT_TRUE(st.domains.env_internal_online);
    EXPECT_TRUE(rec_server.HasEventType("muon.instrument.safety_degraded"));
  }

  // (a) operator API round-trips through the strand stay fast while hv polls block for 1.5 s.
  for (int i = 0; i < 5; ++i) {
    const auto t0 = std::chrono::steady_clock::now();
    ModeChangeRequest m{};
    m.mode = (i % 2 == 0) ? "manual" : "autonomous";
    (void)coord.RequestSetMode(m);
    const auto dt_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                           std::chrono::steady_clock::now() - t0)
                           .count();
    EXPECT_TRUE(dt_ms < 300);
  }
  ModeChangeRequest manual{};
  manual.mode = "manual";
  EXPECT_TRUE(coord.RequestSetMode(manual).ok);

  // (b) required env/internal keeps answering ok but with a frozen sample -> Interlocked.
  {
    std::lock_guard<std::mutex> lk(envi_raw->mu);
    envi_raw->frozen = true;
    envi_raw->frozen_ns = TestNowUtcNs();
  }
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto s = coord.SnapshotStatus();
        return s.safety == SafetySupervisorState::kInterlocked &&
               s.safety_reason == "required_env_internal_stale";
      },
      4000));
  // Lease-exempt safe_standby was dispatched off-strand even though hv's poll endpoint is hung.
  EXPECT_TRUE(WaitUntil([&]() { return hv_raw->safe_standby_calls.load() >= 1; }, 2000));
  EXPECT_TRUE(!coord.SnapshotStatus().domains.env_internal_online);
  EXPECT_TRUE(!coord.RequestSafetyAck({"too_early"}).ok);

  // Recover env (fresh samples again) -> ack succeeds -> optional domains still stale -> Degraded.
  {
    std::lock_guard<std::mutex> lk(envi_raw->mu);
    envi_raw->frozen = false;
  }
  EXPECT_TRUE(WaitUntil([&]() { return coord.SnapshotStatus().domains.env_internal_online; }, 3000));
  EXPECT_TRUE(coord.RequestSafetyAck({"env_recovered"}).ok);
  EXPECT_TRUE(WaitUntil(
      [&]() { return coord.SnapshotStatus().safety == SafetySupervisorState::kDegraded; }, 3000));

  coord.Shutdown();
  guard.reset();
  io_ctx.stop();
  io_thread.join();
  std::cout << "  [PASS] off-strand polling, hung-domain isolation, staleness interlock/degrade\n";
}

bool FileExecutable(const std::string& path) {
  struct stat st {};
  return ::stat(path.c_str(), &st) == 0 && (st.st_mode & S_IXUSR) != 0;
}

pid_t SpawnProcess(const std::vector<std::string>& args) {
  const pid_t pid = ::fork();
  if (pid == 0) {
    // Redirect child stdout/stderr to /dev/null to keep test output tidy.
    FILE* devnull = std::fopen("/dev/null", "w");
    if (devnull) {
      ::dup2(fileno(devnull), STDOUT_FILENO);
      ::dup2(fileno(devnull), STDERR_FILENO);
      std::fclose(devnull);
    }
    std::vector<char*> argv;
    for (const auto& a : args) argv.push_back(const_cast<char*>(a.c_str()));
    argv.push_back(nullptr);
    ::execv(argv[0], argv.data());
    _exit(127);
  }
  return pid;
}

void KillProcess(pid_t pid) {
  if (pid <= 0) return;
  ::kill(pid, SIGTERM);
  for (int i = 0; i < 50; ++i) {
    int status = 0;
    if (::waitpid(pid, &status, WNOHANG) == pid) return;
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  ::kill(pid, SIGKILL);
  int status = 0;
  ::waitpid(pid, &status, 0);
}

void RunLiveWorkspaceProcessE2E() {
  const std::string ws = MUON_WORKSPACE_ROOT;
  const std::string daqd_bin = ws + "/core/build/dev/daq/muon_daqd";
  const std::string dqm_bin = ws + "/core/build/dev/monitoring/muon_dqm";
  const std::string calib_bin = ws + "/core/build/dev/calibration/muon_calib";
  const std::string contracts_dir = ws + "/core/contracts";
  const std::string channel_map_dir = ws + "/legacy/config/shentie";

  if (!FileExecutable(daqd_bin) || !FileExecutable(dqm_bin) || !FileExecutable(calib_bin)) {
    std::cout << "  [SKIP] live sibling core binaries not built (standalone instrument CI mode)\n";
    return;
  }

  const std::string base = "/tmp/muon_instrument_live_e2e_" + std::to_string(::getpid());
  const std::string daq_out = base + "/daq_runs";
  const std::string cond_db = base + "/conditions_db";
  const std::string work_dir = base + "/work";
  const std::string zmq_ep = "ipc://" + base + "/raw_tap.ipc";
  ::mkdir(base.c_str(), 0755);
  ::mkdir(daq_out.c_str(), 0755);
  ::mkdir(cond_db.c_str(), 0755);
  ::mkdir(work_dir.c_str(), 0755);

  const int daq_port = 18880 + (::getpid() % 200);
  const int dqm_port = daq_port + 1;
  const int inst_port = daq_port + 2;

  const std::string mock_file = ws + "/core/daq/tests/fixtures/f1_baseline_t0.dat";
  const pid_t daqd_pid = SpawnProcess({
      daqd_bin,
      "--mode=mock",
      "--mock-file=" + mock_file,
      "--mock-loop",
      "--mock-chunk-interval-ms=20",
      "--http-port=" + std::to_string(daq_port),
      "--output-dir=" + daq_out,
      "--zmq-endpoint=" + zmq_ep,
  });

  const pid_t dqm_pid = SpawnProcess({
      dqm_bin,
      "--mode",
      "live",
      "--endpoint",
      zmq_ep,
      "--channel-map",
      channel_map_dir,
      "--conditions-db",
      cond_db,
      "--http-port",
      std::to_string(dqm_port),
  });

  auto cleanup = [&]() {
    KillProcess(dqm_pid);
    KillProcess(daqd_pid);
  };

  auto daq_client_probe = MakeHttpDaqServiceClient("http://127.0.0.1:" + std::to_string(daq_port));
  auto dqm_client_probe = MakeHttpDqmServiceClient("http://127.0.0.1:" + std::to_string(dqm_port));
  if (!WaitUntil([&]() { return daq_client_probe->GetStatus().ok && dqm_client_probe->GetStatus().ok; },
                 8000)) {
    cleanup();
    std::cerr << "FAIL: live muon_daqd/muon_dqm did not become ready\n";
    std::exit(1);
  }

  CampaignConfig cfg = MakeDefaultLab3SigmaConfig();
  cfg.baseline_schedule.duration_seconds = 3U;  // schema minimum = 3
  cfg.baseline_schedule.interval_seconds = 3600U;
  cfg.rate_bands.canary_duration_seconds = 5U;  // schema minimum = 5
  cfg.rate_bands.abs_min_hz = 0.0;
  cfg.rate_bands.abs_max_hz = 50000.0;
  cfg.rate_bands.runaway_hz = 100000.0;
  cfg.health_budgets.plane_max_masked_frac = 1.0;
  {
    std::string cfg_err;
    EXPECT_TRUE(ValidateCampaignConfig(cfg, cfg_err));
  }

  CoordinatorOptions opts{};
  opts.campaign_id = "camp-live-mock-e2e";
  opts.work_dir = work_dir;
  opts.daq_output_dir = daq_out;
  opts.channel_map_path = channel_map_dir;
  opts.conditions_db_dir = cond_db;
  opts.contracts_dir = contracts_dir;
  opts.poll_interval_ms = 100U;
  opts.baseline_poll_step_ms = 100U;
  opts.canary_poll_step_ms = 100U;
  opts.topology.safety.poll_interval_ms = 100U;

  asio::io_context io_ctx;
  auto guard = asio::make_work_guard(io_ctx);
  InstrumentCoordinator coord(
      io_ctx,
      opts,
      cfg,
      MakeHttpDaqServiceClient("http://127.0.0.1:" + std::to_string(daq_port)),
      MakeHttpDqmServiceClient("http://127.0.0.1:" + std::to_string(dqm_port)),
      MakeSubprocessCalibrationRunner(calib_bin));

  InstrumentServerConfig srv_cfg{};
  srv_cfg.bind_port = static_cast<std::uint16_t>(inst_port);
  InstrumentServerCallbacks cb{};
  cb.get_status = [&]() { return coord.SnapshotStatus(); };
  cb.start_campaign = [&]() { return coord.RequestStartCampaign(); };
  cb.stop_campaign = [&]() { return coord.RequestStopCampaign(); };
  cb.set_mode = [&](const ModeChangeRequest& r) { return coord.RequestSetMode(r); };
  cb.get_openmetrics = [&]() { return coord.RenderOpenMetrics(); };

  auto server = MakeLibhvInstrumentServer(srv_cfg, std::move(cb));
  coord.AttachServer(server.get());
  std::string srv_err;
  EXPECT_TRUE(server->Start(srv_err));

  std::thread io_thread([&io_ctx]() { io_ctx.run(); });

  EXPECT_TRUE(coord.RequestStartCampaign().ok);
  const bool reached_physics = WaitUntil(
      [&]() {
        const auto s = coord.SnapshotStatus();
        return s.lifecycle == CampaignLifecycleState::kRunningPhysics ||
               s.lifecycle == CampaignLifecycleState::kSafeFault;
      },
      25000);
  const auto st = coord.SnapshotStatus();
  if (!reached_physics || st.lifecycle != CampaignLifecycleState::kRunningPhysics) {
    std::cerr << "FAIL: live E2E did not reach RunningPhysics (lifecycle="
              << CampaignStateMachine::ToString(st.lifecycle) << ", last_error=" << st.last_error
              << ")\n";
    coord.Shutdown();
    server->Stop();
    guard.reset();
    io_ctx.stop();
    io_thread.join();
    cleanup();
    std::exit(1);
  }
  EXPECT_TRUE(st.lease_held);
  EXPECT_TRUE(!st.lkg_threshold_sha256.empty());
  EXPECT_TRUE(st.baselines_completed >= 1U);
  EXPECT_TRUE(st.canaries_passed >= 1U);

  // Verify external un-leased command against muon_daqd is rejected with 423 Locked!
  const auto locked_probe = daq_client_probe->Stop("");
  EXPECT_TRUE(locked_probe.lease_locked);

  // Switch to manual mode -> lease MUST be released so un-leased muon_daqd command succeeds!
  ModeChangeRequest mreq{};
  mreq.mode = "manual";
  mreq.reason = "live_e2e_handoff";
  mreq.has_auto_revert_override = true;
  mreq.auto_revert_seconds = 1U;
  const auto mres = coord.RequestSetMode(mreq);
  EXPECT_TRUE(mres.ok);
  EXPECT_TRUE(!mres.snapshot.lease_held);

  // Now an external operator (no lease header) can control muon_daqd!
  const auto ext_daq = daq_client_probe->GetStatus();
  EXPECT_TRUE(ext_daq.ok);
  EXPECT_TRUE(ext_daq.state != "running");

  // Wait for 2s auto-revert to reclaim lease and re-enter autonomous!
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto s = coord.SnapshotStatus();
        return s.mode == "autonomous" && s.lease_held;
      },
      6000));

  coord.Shutdown();
  server->Stop();
  guard.reset();
  io_ctx.stop();
  io_thread.join();
  cleanup();
  std::cout << "  [PASS] live workspace E2E (muon_daqd + muon_dqm + muon_calib + muon_instrumentd)\n";
}

}  // namespace

void RunCampaignConfigSchemaParityAndValidationTest() {
  // ADR-018 P1-7 & P2-2: lossless schema enum round-trip + startup bounds validation.
  std::string err;
  CampaignConfig def = MakeDefaultLab3SigmaConfig();
  EXPECT_TRUE(def.hardware_threshold_policy == HardwareThresholdPolicy::kFrozen);
  EXPECT_TRUE(def.rethreshold_policy == RethresholdPolicy::kFrozen);
  EXPECT_TRUE(ValidateCampaignConfig(def, err));

  // Schema-valid `rethreshold_policy = "frozen"` and `hardware_threshold_policy = "rate_stabilized"`
  // must parse cleanly and serialize back without collapsing into `drift_trend`!
  const std::string json_in = SerializeCampaignConfigToJson(def);
  CampaignConfig parsed{};
  EXPECT_TRUE(LoadCampaignConfigFromJsonString(json_in, parsed, err));
  EXPECT_TRUE(parsed.rethreshold_policy == RethresholdPolicy::kFrozen);

  std::string rs_json = json_in;
  const std::size_t pos = rs_json.find("\"frozen\"");
  EXPECT_TRUE(pos != std::string::npos);
  rs_json.replace(pos, 8U, "\"rate_stabilized\"");
  CampaignConfig rs_cfg{};
  EXPECT_TRUE(LoadCampaignConfigFromJsonString(rs_json, rs_cfg, err));
  EXPECT_TRUE(rs_cfg.hardware_threshold_policy == HardwareThresholdPolicy::kRateStabilized);
  EXPECT_TRUE(std::string(ToString(rs_cfg.hardware_threshold_policy)) == "rate_stabilized");
  EXPECT_TRUE(SerializeCampaignConfigToJson(rs_cfg).find("\"rate_stabilized\"") != std::string::npos);

  // Startup validation rejects schema-invalid bounds!
  CampaignConfig bad_interval = def;
  bad_interval.baseline_schedule.interval_seconds = 10U;  // schema min is 60
  EXPECT_TRUE(!ValidateCampaignConfig(bad_interval, err));

  CampaignConfig bad_delta = def;
  bad_delta.thresholds.min_delta_adc = 4096U;
  bad_delta.thresholds.max_delta_adc = 512U;
  EXPECT_TRUE(!ValidateCampaignConfig(bad_delta, err));

  std::cout << "  [PASS] CampaignConfig schema enum parity & startup validation\n";
}

void RunThresholdEpochPersistenceAcrossRestartTest() {
  // ADR-018 P1-9: threshold_epoch_id and LKG survive muon_instrumentd restart via
  // ConditionsBridge (`trigger_threshold_epoch` IOV) and are passed into DAQ Configure.
  const std::string cond_dir = "/tmp/muon_inst_epoch_persist_" + std::to_string(::getpid());
  const std::string work_dir = "/tmp/muon_inst_epoch_work_" + std::to_string(::getpid());

  auto env = std::make_shared<FakeEnvState>();
  CampaignConfig cfg = MakeDefaultLab3SigmaConfig();
  cfg.hardware_threshold_policy = HardwareThresholdPolicy::kFrozen;
  cfg.rethreshold_policy = RethresholdPolicy::kFrozen;
  cfg.baseline_schedule.startup_baseline = true;
  cfg.baseline_schedule.duration_seconds = 1U;
  cfg.baseline_schedule.interval_seconds = 3600U;
  cfg.rate_bands.canary_duration_seconds = 1U;

  CoordinatorOptions opts{};
  opts.campaign_id = "camp-epoch-restart";
  opts.work_dir = work_dir;
  opts.conditions_db_dir = cond_dir;
  opts.poll_interval_ms = 50U;
  opts.baseline_poll_step_ms = 50U;
  opts.canary_poll_step_ms = 50U;
  opts.topology.safety.poll_interval_ms = 50U;

  // Instance #1: runs startup baseline -> canary -> promotes threshold_epoch_id == 1.
  {
    asio::io_context io_ctx;
    auto guard = asio::make_work_guard(io_ctx);
    InstrumentCoordinator coord1(io_ctx, opts, cfg, std::make_unique<FakeDaqClient>(env),
                                 std::make_unique<FakeDqmClient>(env),
                                 std::make_unique<FakeCalibRunner>(env));
    std::thread io_thread([&io_ctx]() { io_ctx.run(); });

    EXPECT_TRUE(coord1.RequestStartCampaign().ok);
    EXPECT_TRUE(WaitUntil(
        [&]() {
          return coord1.SnapshotStatus().lifecycle == CampaignLifecycleState::kRunningPhysics;
        },
        6000));
    const auto s1 = coord1.SnapshotStatus();
    EXPECT_TRUE(s1.threshold_epoch_id == 1U);
    EXPECT_TRUE(s1.lkg_threshold_sha256 == "th-sha-1");
    {
      std::lock_guard<std::mutex> lk(env->mu);
      EXPECT_TRUE(env->last_threshold_epoch_id == 1U);
    }

    coord1.Shutdown();
    guard.reset();
    io_ctx.stop();
    io_thread.join();
  }

  // Instance #2 (simulated restart with startup_baseline=false): MUST immediately restore
  // threshold_epoch_id == 1 and LKG without re-calibrating or incrementing the epoch!
  {
    CampaignConfig cfg2 = cfg;
    cfg2.baseline_schedule.startup_baseline = false;
    {
      std::lock_guard<std::mutex> lk(env->mu);
      env->last_threshold_epoch_id = 0U;
    }
    asio::io_context io_ctx;
    auto guard = asio::make_work_guard(io_ctx);
    InstrumentCoordinator coord2(io_ctx, opts, cfg2, std::make_unique<FakeDaqClient>(env),
                                 std::make_unique<FakeDqmClient>(env),
                                 std::make_unique<FakeCalibRunner>(env));
    // Restored immediately on construction before campaign even starts!
    const auto pre = coord2.SnapshotStatus();
    EXPECT_TRUE(pre.threshold_epoch_id == 1U);
    EXPECT_TRUE(pre.lkg_threshold_sha256 == "th-sha-1");

    std::thread io_thread([&io_ctx]() { io_ctx.run(); });
    EXPECT_TRUE(coord2.RequestStartCampaign().ok);
    EXPECT_TRUE(WaitUntil(
        [&]() {
          return coord2.SnapshotStatus().lifecycle == CampaignLifecycleState::kRunningPhysics;
        },
        4000));
    const auto s2 = coord2.SnapshotStatus();
    EXPECT_TRUE(s2.threshold_epoch_id == 1U);
    EXPECT_TRUE(s2.baselines_completed == 0U);
    EXPECT_TRUE(s2.active_threshold_sha256 == "th-sha-1");
    {
      std::lock_guard<std::mutex> lk(env->mu);
      EXPECT_TRUE(env->last_threshold_epoch_id == 1U);
    }

    coord2.Shutdown();
    guard.reset();
    io_ctx.stop();
    io_thread.join();
  }
  std::cout << "  [PASS] Threshold epoch & LKG persistence across restart + DAQ Configure forwarding\n";
}

void RunInstrumentServerAuthTest() {
  // ADR-018 P1-8: non-loopback bind without auth_token is rejected; mutating POST requires Bearer.
  InstrumentServerConfig bad_cfg{};
  bad_cfg.bind_host = "0.0.0.0";
  bad_cfg.bind_port = 0U;
  auto bad_srv = MakeLibhvInstrumentServer(bad_cfg, InstrumentServerCallbacks{});
  std::string err;
  EXPECT_TRUE(!bad_srv->Start(err));
  EXPECT_TRUE(err.find("auth_token") != std::string::npos);

  // Empty bind_host resolves to INADDR_ANY in libhv and must also be refused without auth_token.
  InstrumentServerConfig empty_cfg{};
  empty_cfg.bind_host = "";
  empty_cfg.bind_port = 0U;
  auto empty_srv = MakeLibhvInstrumentServer(empty_cfg, InstrumentServerCallbacks{});
  err.clear();
  EXPECT_TRUE(!empty_srv->Start(err));
  EXPECT_TRUE(err.find("auth_token") != std::string::npos);

  InstrumentServerConfig ok_cfg{};
  ok_cfg.bind_host = "127.0.0.1";
  ok_cfg.bind_port = 0U;
  ok_cfg.auth_token = "inst-secret-token";
  InstrumentServerCallbacks cb{};
  cb.get_status = []() { return InstrumentStatusSnapshot{}; };
  cb.stop_campaign = []() {
    ControlActionResult r{};
    r.ok = true;
    r.status_code = 200;
    return r;
  };
  auto srv = MakeLibhvInstrumentServer(ok_cfg, std::move(cb));
  EXPECT_TRUE(srv->Start(err));
  const std::string base = "http://127.0.0.1:" + std::to_string(srv->bound_port());
  EXPECT_TRUE(HttpRequestSync(base, "GET", "/api/v1/instrument/status").status_code == 200);
  EXPECT_TRUE(HttpRequestSync(base, "POST", "/api/v1/instrument/campaign/stop").status_code == 401);
  EXPECT_TRUE(HttpRequestSync(base, "POST", "/api/v1/instrument/campaign/stop", "", {}, 2000, 4000,
                              "inst-secret-token", "test-operator")
                  .status_code == 200);
  srv->Stop();
  std::cout << "  [PASS] LibhvInstrumentServer non-loopback guard & Bearer auth (P1-8)\n";
}

int main() {
  RunCampaignConfigSchemaParityAndValidationTest();
  RunInstrumentServerAuthTest();
  RunDeterministicScenarios();
  RunConditionsBridgeAppendOnlyAndMonotonicTest();
  RunThresholdEpochPersistenceAcrossRestartTest();
  RunV2SafetyBridgeAndFrozenPolicyScenarios();
  RunPollerRobustnessAndStalenessScenarios();
  RunLiveWorkspaceProcessE2E();
  std::cout << "instrument.e2e_test PASS\n";
  return 0;
}
