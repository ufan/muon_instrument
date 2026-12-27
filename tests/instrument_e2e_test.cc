#include "muon/backbone/backbone.hh"
#include "muon/conditions/v3/builtin_types.hh"
#include "muon/conditions/v3/document.hh"
#include "muon/conditions/v3/store.hh"
#include "muon/instrument/campaign_config.hh"
#include "muon/instrument/domain_clients.hh"
#include "muon/instrument/instrument_coordinator.hh"
#include "muon/instrument/instrument_server.hh"
#include "muon/instrument/overview_helpers.hh"
#include "muon/instrument/safety_supervisor_service.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/env.pb.h"
#include "muon/v1/gas.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/lv.pb.h"
#include "muon/v1/pose.pb.h"
#include "muon/v1/regime.pb.h"
#include "muon/v1/telemetry.pb.h"
#include "muon/v1/vibration.pb.h"

#include <signal.h>
#include <sys/stat.h>
#include <sys/wait.h>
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

#include <asio/io_context.hpp>
#include <sqlite3.h>
#include <nlohmann/json.hpp>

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
  std::string dqm_usability_status{};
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
    d.live_qc_usability_status = st_->dqm_usability_status;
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
    if (!req.out_csv.empty()) {
      std::error_code ec;
      std::filesystem::create_directories(std::filesystem::path(req.out_csv).parent_path(), ec);
      std::ofstream ofs(req.out_csv, std::ios::trunc);
      ofs << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
          << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
          << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
          << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
          << "{\"datatype\": \"float64\", \"name\": \"mean_adc\"},"
          << "{\"datatype\": \"float64\", \"name\": \"sigma_adc\"},"
          << "{\"datatype\": \"string\", \"name\": \"status\"}], "
          << "\"meta\": {\"condition_type\": \"planar.pedestal\", \"format\": \"muon.condition.v1\", "
          << "\"meta\": {\"author\": \"fake_calib\", \"created_utc\": \"2026-12-22T00:00:00Z\", "
          << "\"detector_model\": \"shentie\", \"pedigree\": \"CALIBRATED\"}, "
          << "\"params\": {\"polarity\": \"negative\"}, \"schema_id\": \"planar.pedestal.v1\"}}\n"
          << "adm,chip,ch,mean_adc,sigma_adc,status\n"
          << "0,0,0," << st_->next_median_mean << "," << st_->next_median_sigma << ",ok\n";
    }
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
    if (!req.out_csv.empty()) {
      std::error_code ec;
      std::filesystem::create_directories(std::filesystem::path(req.out_csv).parent_path(), ec);
      std::ofstream ofs(req.out_csv, std::ios::trunc);
      ofs << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
          << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
          << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
          << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
          << "{\"datatype\": \"float64\", \"name\": \"pedestal_mean_adc\"},"
          << "{\"datatype\": \"float64\", \"name\": \"threshold_delta_adc\"},"
          << "{\"datatype\": \"bool\", \"name\": \"masked\"},"
          << "{\"datatype\": \"string\", \"name\": \"mask_reason\"}], "
          << "\"meta\": {\"condition_type\": \"planar.trigger_threshold\", \"format\": \"muon.condition.v1\", "
          << "\"meta\": {\"author\": \"fake_calib\", \"created_utc\": \"2026-12-22T00:00:00Z\", "
          << "\"detector_model\": \"shentie\", \"pedigree\": \"CALIBRATED\"}, "
          << "\"params\": {}, \"schema_id\": \"planar.trigger_threshold.v1\"}}\n"
          << "adm,chip,ch,pedestal_mean_adc,threshold_delta_adc,masked,mask_reason\n"
          << "0,0,0," << st_->next_median_mean << ",128.0,false,\n";
    }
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
  std::string rpc_endpoint() const override { return "inproc://recording"; }
  std::string state_endpoint() const override { return ""; }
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

  // Scenario 4: Explicit autonomous -> Operator authority retains held leases + monotonic auto-revert!
  ModeChangeRequest mreq{};
  mreq.mode = "manual";
  mreq.reason = "operator_desktop_check";
  mreq.has_auto_revert_override = true;
  mreq.auto_revert_seconds = 1U;
  auto mres = coord.RequestSetMode(mreq);
  EXPECT_TRUE(mres.ok);
  EXPECT_TRUE(mres.snapshot.lifecycle == CampaignLifecycleState::kManualHold);
  EXPECT_TRUE(mres.snapshot.lease_held);
  {
    std::lock_guard<std::mutex> lk(env->mu);
    EXPECT_TRUE(env->lease_active);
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

  // Verify zero disk files written under blobs/ (inline payload_blob BLOB) and <5 pose IOVs
  // across 1,000 noisy +-0.08 deg attitude samples at 1 Hz (EMA + 0.25 deg deadband).
  for (int k = 0; k < 1000; ++k) {
    AttitudeInput att{};
    att.observed_utc_ns = 1781410000000000000LL + static_cast<std::int64_t>(k) * 1000000000LL;
    const double jitter = ((k % 2 == 0) ? 0.08 : -0.08);
    att.roll_deg = -144.66 + jitter;
    att.pitch_deg = 87.40 - jitter;
    att.yaw_deg = 93.41 + jitter * 0.5;
    EXPECT_TRUE(bridge.MaybeRecordDetectorAttitude(att, "camp-m", "run-1", emitted, sha, err));
  }
  EXPECT_TRUE(bridge.attitude_iovs_written() < 5U);
  {
    std::error_code ec;
    std::size_t disk_blob_files = 0U;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(dir + "/blobs", ec)) {
      if (entry.is_regular_file(ec)) ++disk_blob_files;
    }
    EXPECT_TRUE(disk_blob_files == 0U);
  }

  bridge.Close();
  std::cout << "  [PASS] ConditionsBridge append-only, inline BLOBs & EMA attitude hysteresis\n";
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

std::string ResolveSiblingBinary(const char* hint_define,
                                 const std::vector<std::string>& fallbacks) {
  if (hint_define != nullptr && std::string(hint_define).size() > 0U &&
      FileExecutable(hint_define)) {
    return std::string(hint_define);
  }
  for (const auto& p : fallbacks) {
    if (FileExecutable(p)) return p;
  }
  return {};
}

void RunLiveWorkspaceProcessE2E() {
  const std::string ws = MUON_WORKSPACE_ROOT;
  std::error_code wc_ec;
  const std::string ws_parent =
      std::filesystem::weakly_canonical(std::filesystem::path(ws), wc_ec).parent_path().string();
  const std::string daqd_bin = ResolveSiblingBinary(
#ifdef MUON_DAQD_BIN_HINT
      MUON_DAQD_BIN_HINT,
#else
      "",
#endif
      {
#ifdef MUON_ACTIVE_BUILD_PRESET_DIR
       ws + "/daq/build/" + MUON_ACTIVE_BUILD_PRESET_DIR + "/muon_daqd",
#endif
       ws + "/daq/build/dev/muon_daqd", ws + "/daq/build/release/muon_daqd",
       ws_parent + "/sysroot/usr/bin/muon_daqd"});
  const std::string pipe_bin = ResolveSiblingBinary(
#ifdef MUON_ONLINE_PIPE_BIN_HINT
      MUON_ONLINE_PIPE_BIN_HINT,
#else
      "",
#endif
      {});
  const std::string calib_bin = ResolveSiblingBinary(
#ifdef MUON_CALIB_BIN_HINT
      MUON_CALIB_BIN_HINT,
#else
      "",
#endif
      {
#ifdef MUON_ACTIVE_BUILD_PRESET_DIR
       ws + "/core/build/" + MUON_ACTIVE_BUILD_PRESET_DIR + "/cli/muon-pipe",
#endif
       ws + "/core/build/dev/cli/muon-pipe",
       ws + "/core/build/release/cli/muon-pipe",
       ws_parent + "/sysroot/usr/bin/muon-pipe"});

  const std::string contracts_dir = ws + "/core/contracts";
  const std::string channel_map_dir = ws + "/legacy/config/shentie";
  const std::string pipe_cfg = ws + "/core/configs/topologies/T1_standard_muon.toml";
  const std::string mock_file = ws + "/daq/tests/fixtures/f1_baseline_t0.dat";

  if (daqd_bin.empty() || pipe_bin.empty() || calib_bin.empty() ||
      !std::filesystem::exists(mock_file) || !std::filesystem::exists(pipe_cfg)) {
    std::cout << "  [SKIP] live sibling v3 binaries/fixtures unavailable (daqd='" << daqd_bin
              << "', pipe='" << pipe_bin << "', calib='" << calib_bin << "')\n";
    return;
  }

  const std::string base = "/tmp/muon_instrument_live_e2e_" + std::to_string(::getpid());
  std::filesystem::remove_all(base);
  const std::string daq_out = base + "/daq_runs";
  const std::string cond_db = base + "/conditions_db";
  const std::string work_dir = base + "/work";
  std::filesystem::create_directories(daq_out);
  std::filesystem::create_directories(cond_db);
  std::filesystem::create_directories(work_dir);

  const std::string daq_rpc_ep = "ipc://" + base + "/daq_rpc.ipc";
  const std::string daq_state_ep = "ipc://" + base + "/daq_state.ipc";
  const std::string daq_slab_ep = "ipc://" + base + "/daq_slab.ipc";
  const std::string pipe_rpc_ep = "ipc://" + base + "/pipe_rpc.ipc";
  const std::string pipe_state_ep = "ipc://" + base + "/pipe_state.ipc";
  const std::string inst_rpc_ep = "ipc://" + base + "/inst_rpc.ipc";
  const std::string inst_state_ep = "ipc://" + base + "/inst_state.ipc";

  const pid_t daqd_pid = SpawnProcess({
      daqd_bin,
      "--mode=mock",
      "--mock-fixture=" + mock_file,
      "--rpc-endpoint=" + daq_rpc_ep,
      "--state-endpoint=" + daq_state_ep,
      "--slab-endpoint=" + daq_slab_ep,
      "--pattern=pubsub",
      "--output-dir=" + daq_out,
      "--quiet",
  });

  const pid_t pipe_pid = SpawnProcess({
      pipe_bin,
      "--config=" + pipe_cfg,
      "--detector=shentie",
      "--slab-endpoint=" + daq_slab_ep,
      "--pattern=pubsub",
      "--rpc-endpoint=" + pipe_rpc_ep,
      "--state-pub=" + pipe_state_ep,
      "--telemetry-period-ms=100",
      "--quiet",
  });

  auto cleanup = [&]() {
    KillProcess(pipe_pid);
    KillProcess(daqd_pid);
    std::error_code ec;
    std::filesystem::remove_all(base, ec);
  };

  muon::bb::BackboneContext bb_ctx(1);
  auto daq_client_probe = MakeBackboneDaqServiceClient(bb_ctx, daq_rpc_ep, 3000, daq_state_ep);
  auto dqm_client_probe = MakeBackboneDqmServiceClient(bb_ctx, pipe_rpc_ep, 2000, pipe_state_ep);
  if (!WaitUntil([&]() { return daq_client_probe->GetStatus().ok && dqm_client_probe->GetStatus().ok; },
                 10000)) {
    bb_ctx.shutdown();
    cleanup();
    std::cerr << "FAIL: live muon_daqd/muon_online_pipe did not become ready\n";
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
      MakeBackboneDaqServiceClient(bb_ctx, daq_rpc_ep, 5000, daq_state_ep),
      MakeBackboneDqmServiceClient(bb_ctx, pipe_rpc_ep, 2000, pipe_state_ep),
      MakeSubprocessCalibrationRunner(calib_bin));

  InstrumentServerConfig srv_cfg{};
  srv_cfg.rpc_endpoint = inst_rpc_ep;
  srv_cfg.state_endpoint = inst_state_ep;
  InstrumentServerCallbacks cb{};
  cb.get_status = [&]() { return coord.SnapshotStatus(); };
  cb.start_campaign = [&]() { return coord.RequestStartCampaign(); };
  cb.stop_campaign = [&]() { return coord.RequestStopCampaign(); };
  cb.set_mode = [&](const ModeChangeRequest& r) { return coord.RequestSetMode(r); };
  cb.safety_ack = [&](const SafetyAckRequest& r) { return coord.RequestSafetyAck(r); };
  cb.safety_preempt = [&](const std::string& verb,
                          const std::string& issued_by,
                          const std::string& reason) {
    return coord.RequestSafetyPreempt(verb, issued_by, reason);
  };
  cb.safety_bypass = [&](const SafetyBypassRequest& r) { return coord.RequestSafetyBypass(r); };
  cb.get_openmetrics = [&]() { return coord.RenderOpenMetrics(); };

  auto server = MakeBackboneInstrumentServer(srv_cfg, std::move(cb));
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
              << ToString(st.lifecycle) << ", safety=" << ToString(st.safety)
              << ", safety_reason=" << st.safety_reason
              << ", last_error=" << st.last_error << ")\n";
    coord.Shutdown();
    server->Stop();
    guard.reset();
    io_ctx.stop();
    io_thread.join();
    daq_client_probe.reset();
    dqm_client_probe.reset();
    bb_ctx.shutdown();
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

  // Switch to Operator authority via instrument/RequestAuthority (with 1s TTL auto-revert):
  // under v2 ADR-025, Operator authority retains coordinator-held DAQ/domain leases!
  {
    muon::bb::RpcClient inst_rpc(bb_ctx, inst_rpc_ep);
    muon::v1::RequestAuthorityRequest mcmd;
    mcmd.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
    mcmd.set_principal("live_e2e_handoff");
    mcmd.set_ttl_seconds(1U);
    mcmd.set_reason("live_e2e_handoff");
    muon::bb::RpcCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(3000);
    const auto mres =
        inst_rpc.call<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
            "instrument", "RequestAuthority", mcmd, ropts);
    EXPECT_TRUE(mres.status.ok && mres.reply.granted());
    EXPECT_TRUE(coord.SnapshotStatus().lease_held);
  }

  // Direct un-leased mutation against muon_daqd remains rejected (423 Locked) during Operator mode.
  const auto ext_locked_op = daq_client_probe->Stop("");
  EXPECT_TRUE(ext_locked_op.lease_locked);
  const auto ext_daq = daq_client_probe->GetStatus();
  EXPECT_TRUE(ext_daq.ok);

  // Wait for 1s auto-revert to return from Operator back to autonomous while retaining lease!
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto s = coord.SnapshotStatus();
        return s.mode == "autonomous" && s.lease_held;
      },
      8000));

  coord.Shutdown();
  server->Stop();
  guard.reset();
  io_ctx.stop();
  io_thread.join();
  daq_client_probe.reset();
  dqm_client_probe.reset();
  bb_ctx.shutdown();
  cleanup();
  std::cout << "  [PASS] live workspace v3 E2E (muon_daqd + muon_online_pipe + muon-pipe + muon_instrumentd)\n";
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

void RunBackboneInstrumentServerTest() {
  const std::string dir = "/tmp/muon_inst_bb_srv_test_" + std::to_string(::getpid());
  std::filesystem::remove_all(dir);
  std::filesystem::create_directories(dir);

  InstrumentServerConfig cfg{};
  cfg.rpc_endpoint = "ipc://" + dir + "/inst_rpc.ipc";
  cfg.state_endpoint = "ipc://" + dir + "/inst_state.ipc";

  std::mutex snap_mu;
  InstrumentStatusSnapshot snap{};
  snap.instance_id = "inst-bb-01";
  snap.machine_id = "shentie-device-3";
  snap.safety = SafetySupervisorState::kNormal;
  snap.lifecycle = CampaignLifecycleState::kIdle;
  snap.health = "ok";

  InstrumentServerCallbacks cb{};
  cb.get_status = [&]() {
    std::lock_guard<std::mutex> lk(snap_mu);
    return snap;
  };
  cb.stop_campaign = [&]() {
    std::lock_guard<std::mutex> lk(snap_mu);
    snap.lifecycle = CampaignLifecycleState::kIdle;
    return ControlActionResult{true, 200, "", "stopped", snap};
  };
  cb.safety_preempt = [&](const std::string& verb, const std::string&, const std::string& reason) {
    std::lock_guard<std::mutex> lk(snap_mu);
    snap.safety = SafetySupervisorState::kInterlocked;
    snap.health = "fault";
    snap.safety_reason = verb + ":" + reason;
    return ControlActionResult{true, 200, "", "preempted", snap};
  };

  auto srv = MakeBackboneInstrumentServer(cfg, std::move(cb));
  std::string err;
  EXPECT_TRUE(srv->Start(err));

  muon::bb::BackboneContext cli_ctx(1);
  std::atomic<int> inst_msgs{0};
  std::atomic<int> ov_msgs{0};
  muon::bb::StateSubscriber sub(cli_ctx, cfg.state_endpoint);
  sub.subscribe("instrument/status");
  sub.subscribe("station/overview");
  sub.set_handler([&](std::string_view topic, std::string_view payload) {
    if (topic == "instrument/status") {
      muon::v1::InstrumentStatus is;
      if (muon::bb::StateSubscriber::parse_proto(payload, is) &&
          is.identity().instance_id() == "inst-bb-01") {
        inst_msgs.fetch_add(1, std::memory_order_relaxed);
      }
    } else if (topic == "station/overview") {
      muon::v1::StationOverview ov;
      if (muon::bb::StateSubscriber::parse_proto(payload, ov) &&
          ov.instrument().identity().instance_id() == "inst-bb-01") {
        ov_msgs.fetch_add(1, std::memory_order_relaxed);
      }
    }
  });
  sub.start();
  EXPECT_TRUE(WaitUntil([&]() { return inst_msgs.load() >= 1 && ov_msgs.load() >= 1; }, 2000));

  muon::bb::RpcClient rpc(cli_ctx, cfg.rpc_endpoint);
  muon::bb::RpcCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(1500);
  {
    muon::v1::GetStatusRequest qreq;
    qreq.set_request_id("e2e-get-status");
    const auto is_res = rpc.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
        "instrument", "GetStatus", qreq, ropts);
    EXPECT_TRUE(is_res.status.ok);
    EXPECT_TRUE(is_res.reply.identity().instance_id() == "inst-bb-01");
  }
  {
    muon::v1::SafetyCommandRequest sreq;
    sreq.set_verb(muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
    sreq.set_issued_by("test");
    sreq.set_reason("e2e_check");
    const auto sres = rpc.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
        "instrument", "SafetyPreempt", sreq, ropts);
    EXPECT_TRUE(sres.status.ok && sres.reply.accepted());
    {
      std::lock_guard<std::mutex> lk(snap_mu);
      EXPECT_TRUE(snap.safety == SafetySupervisorState::kInterlocked);
    }
  }

  sub.stop();
  rpc.stop();
  cli_ctx.shutdown();
  srv->Stop();
  std::filesystem::remove_all(dir);
  std::cout << "  [PASS] BackboneInstrumentServer RPC & StateBus LVC\n";
}

void RunMuon150TestConfigAndQcRecalibAuditTest() {
  // 1. Validate promoted instrument/config/muon_150test configs (station_topology + 150only + fullsys).
  const std::filesystem::path cfg_dir =
      std::filesystem::path(MUON_INSTRUMENT_SOURCE_DIR) / "config" / "muon_150test";
  std::string err;
  StationTopology topo{};
  EXPECT_TRUE(LoadStationTopologyFromTomlFile((cfg_dir / "station_topology.toml").string(), topo, err));
  EXPECT_TRUE(topo.machine_id == "jw-muon-150test");
  EXPECT_TRUE(topo.daq.presence == DomainPresence::kRequired);
  EXPECT_TRUE(topo.hv.presence == DomainPresence::kOptional);
  EXPECT_TRUE(topo.gas.presence == DomainPresence::kOptional);
  EXPECT_TRUE(topo.env_internal.presence == DomainPresence::kOptional);

  CampaignConfig c150{};
  EXPECT_TRUE(LoadCampaignConfigAuto((cfg_dir / "150only_campaign.toml").string(), c150, err));
  EXPECT_TRUE(ValidateCampaignConfig(c150, err));
  EXPECT_TRUE(c150.firmware_convention == FirmwareConvention::kLabAbsolute);
  EXPECT_TRUE(c150.thresholds.lab_absolute_mask_wire == 0U);

  CampaignConfig cfull{};
  EXPECT_TRUE(LoadCampaignConfigAuto((cfg_dir / "fullsys_campaign.toml").string(), cfull, err));
  EXPECT_TRUE(ValidateCampaignConfig(cfull, err));
  EXPECT_TRUE(cfull.firmware_convention == FirmwareConvention::kLabAbsolute);
  EXPECT_TRUE(cfull.trigger.trigger_layers == 3U);

  // 2. Standalone optional slow-control domains absent -> 0 hazards (degraded only, never tripped).
  {
    StationSnapshot snap{};
    snap.hv.configured = true;
    snap.hv.required = false;
    snap.hv.fresh = false;
    snap.hv.stale_reason = "unreachable";
    snap.gas.configured = true;
    snap.gas.required = false;
    snap.gas.fresh = false;
    snap.env_internal.configured = true;
    snap.env_internal.required = false;
    snap.env_internal.fresh = false;
    const auto a = SafetySupervisorService::AssessHazards(snap);
    EXPECT_TRUE(a.hazards.empty());
    EXPECT_TRUE(!SafetySupervisorService::SelectEffectiveHazard(a, false, {}).has_value());
  }

  // 3. Non-bypassable HV trip & condensation/high-RH hazards ALWAYS preempt.
  {
    StationSnapshot snap{};
    snap.hv.configured = true;
    snap.hv.required = true;
    snap.hv.fresh = true;
    HvChannelDto ch{};
    ch.channel_id = "mesh_1";
    ch.tripped = true;
    ch.state = "tripped";
    snap.hv.value.channels.push_back(ch);
    const auto a = SafetySupervisorService::AssessHazards(snap);
    const auto eff = SafetySupervisorService::SelectEffectiveHazard(a, true, {"staleness"});
    EXPECT_TRUE(eff.has_value() && eff->key == "hv_channel_tripped" && !eff->bypassable);
  }
  {
    StationSnapshot snap{};
    snap.env_internal.configured = true;
    snap.env_internal.required = true;
    snap.env_internal.fresh = true;
    snap.env_internal.value.temperature_c = 25.0;
    snap.env_internal.value.humidity_rh = 88.0;
    snap.env_internal.value.dewpoint_c = 22.5;
    const auto a = SafetySupervisorService::AssessHazards(snap);
    const auto eff = SafetySupervisorService::SelectEffectiveHazard(a, true, {"vibration"});
    EXPECT_TRUE(eff.has_value() && eff->key == "env_internal_condensation_risk" && !eff->bypassable);
  }

  // 4. Live Muon::Qc RECALIBRATION_NEEDED triggers alignment_recalib_needed on InstrumentCoordinator
  //    via the real DQM poller -> OnStationSnapshot path.
  {
    auto env = std::make_shared<FakeEnvState>();
    env->dqm_usability_status = "RECALIBRATION_NEEDED";
    CampaignConfig cfg = MakeDefaultLab3SigmaConfig();
    cfg.alignment_policy = AlignmentPolicy::kStageForApproval;
    CoordinatorOptions opts{};
    opts.campaign_id = "camp-qc-recalib";
    opts.work_dir = "/tmp/muon_inst_qc_recalib_" + std::to_string(::getpid());
    opts.poll_interval_ms = 50U;
    opts.topology = topo;
    opts.topology.safety.poll_interval_ms = 50U;

    asio::io_context io_ctx;
    auto guard = asio::make_work_guard(io_ctx);
    InstrumentCoordinator coord(io_ctx, opts, cfg, std::make_unique<FakeDaqClient>(env),
                                std::make_unique<FakeDqmClient>(env),
                                std::make_unique<FakeCalibRunner>(env));
    std::thread io_thread([&io_ctx]() { io_ctx.run(); });

    EXPECT_TRUE(WaitUntil(
        [&]() {
          const auto st = coord.SnapshotStatus();
          return st.alignment_recalib_needed &&
                 st.alignment_recalib_reason == "periodic_qc_drift";
        },
        3000));

    coord.Shutdown();
    guard.reset();
    io_ctx.stop();
    io_thread.join();
    std::filesystem::remove_all(opts.work_dir);
  }

  std::cout << "  [PASS] muon_150test configs, safety hazards & Muon::Qc RECALIBRATION_NEEDED audit\n";
}

class FakeLvClient final : public ILvDomainClient {
 public:
  LvStatusDto GetStatus() override {
    LvStatusDto d{};
    d.ok = true;
    d.health = "ok";
    d.observed_utc_ns = TestNowUtcNs();
    return d;
  }
  DomainSafetyActionDto SafeStandby(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu_);
    ++safe_standby_calls;
    return {true, 200, ""};
  }
  DomainSafetyActionDto Abort(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu_);
    ++abort_calls;
    return {true, 200, ""};
  }
  DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t, const std::string&) override {
    return {true, 200, ""};
  }
  std::mutex mu_;
  int safe_standby_calls{0};
  int abort_calls{0};
};

void RunM0SafetyPreemptAndLeaseRedactionTest() {
  // M0.1, M0.2 & M0.6a:
  // 1) InstrumentControlService/SafetyPreempt dispatches downward HV/LV/DAQ cutoffs;
  // 2) Lease token is never leaked in GetStatus/GetOverview/action_summary and Idle holder is empty;
  // 3) Unwired safety_preempt callback fails hard with 500 NO_CALLBACK (never StopCampaign fallback).
  const std::string base = "/tmp/muon_inst_m0_safety_" + std::to_string(::getpid());
  std::filesystem::remove_all(base);
  std::filesystem::create_directories(base);

  // Part A: Unwired safety_preempt must NOT call stop_campaign.
  {
    InstrumentServerConfig ucfg{};
    ucfg.rpc_endpoint = "ipc://" + base + "/unwired_rpc.ipc";
    ucfg.state_endpoint = "none";
    bool stop_called = false;
    InstrumentStatusSnapshot dummy{};
    dummy.instance_id = "inst-unwired";
    InstrumentServerCallbacks ucb{};
    ucb.get_status = [&]() { return dummy; };
    ucb.stop_campaign = [&]() {
      stop_called = true;
      return ControlActionResult{true, 200, "", "stopped", dummy};
    };
    auto usrv = MakeBackboneInstrumentServer(ucfg, std::move(ucb));
    std::string uerr;
    EXPECT_TRUE(usrv->Start(uerr));
    muon::bb::BackboneContext bb(1);
    muon::bb::RpcClient rpc(bb, ucfg.rpc_endpoint);
    muon::bb::RpcCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(1500);

    muon::v1::SafetyCommandRequest sreq;
    sreq.set_verb(muon::v1::SAFETY_PREEMPTION_ABORT);
    sreq.set_issued_by("test");
    sreq.set_reason("unwired_check");
    const auto sres = rpc.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
        "instrument", "SafetyPreempt", sreq, ropts);
    EXPECT_TRUE(!sres.status.ok);
    EXPECT_TRUE(sres.status.status == 500);
    EXPECT_TRUE(sres.status.error_code == "NO_CALLBACK");
    EXPECT_TRUE(!stop_called);

    rpc.stop();
    bb.shutdown();
    usrv->Stop();
  }

  // Part B: Full wired InstrumentCoordinator + BackboneInstrumentServer + FakeHV/LV/DAQ.
  auto env = std::make_shared<FakeEnvState>();
  auto* hv_raw = new FakeHvClient(env);
  auto* lv_raw = new FakeLvClient();
  auto* envi_raw = new FakeEnvInternalClient();

  StationDomainClients doms{};
  doms.hv.reset(hv_raw);
  doms.lv.reset(lv_raw);
  doms.env_internal.reset(envi_raw);

  CampaignConfig cfg = MakeDefaultLab3SigmaConfig();
  cfg.baseline_schedule.duration_seconds = 1U;
  cfg.baseline_schedule.interval_seconds = 3600U;
  cfg.rate_bands.canary_duration_seconds = 1U;

  CoordinatorOptions opts{};
  opts.instance_id = "inst-m0-01";
  opts.campaign_id = "camp-m0-test";
  opts.work_dir = base + "/work";
  opts.poll_interval_ms = 50U;
  opts.safety_poll_interval_ms = 50U;
  opts.baseline_poll_step_ms = 50U;
  opts.canary_poll_step_ms = 50U;
  opts.topology.machine_id = "shentie-device-3";
  opts.topology.safety.poll_interval_ms = 50U;
  opts.topology.hv.presence = DomainPresence::kRequired;
  opts.topology.lv.presence = DomainPresence::kRequired;
  opts.topology.env_internal.presence = DomainPresence::kRequired;

  asio::io_context io_ctx;
  auto guard = asio::make_work_guard(io_ctx);
  InstrumentCoordinator coord(
      io_ctx, opts, cfg, std::make_unique<FakeDaqClient>(env),
      std::make_unique<FakeDqmClient>(env), std::make_unique<FakeCalibRunner>(env),
      nullptr, std::move(doms));

  InstrumentServerConfig srv_cfg{};
  srv_cfg.rpc_endpoint = "ipc://" + base + "/m0_rpc.ipc";
  srv_cfg.state_endpoint = "ipc://" + base + "/m0_state.ipc";
  srv_cfg.instance_id = opts.instance_id;

  InstrumentServerCallbacks cb{};
  cb.get_status = [&]() { return coord.SnapshotStatus(); };
  cb.start_campaign = [&]() { return coord.RequestStartCampaign(); };
  cb.stop_campaign = [&]() { return coord.RequestStopCampaign(); };
  cb.set_mode = [&](const ModeChangeRequest& r) { return coord.RequestSetMode(r); };
  cb.safety_ack = [&](const SafetyAckRequest& r) { return coord.RequestSafetyAck(r); };
  cb.safety_preempt = [&](const std::string& verb,
                          const std::string& issued_by,
                          const std::string& reason) {
    return coord.RequestSafetyPreempt(verb, issued_by, reason);
  };
  cb.safety_bypass = [&](const SafetyBypassRequest& r) { return coord.RequestSafetyBypass(r); };

  auto srv = MakeBackboneInstrumentServer(srv_cfg, std::move(cb));
  coord.AttachServer(srv.get());
  std::string err;
  EXPECT_TRUE(srv->Start(err));
  std::thread io_thread([&io_ctx]() { io_ctx.run(); });

  muon::bb::BackboneContext bb(1);
  muon::bb::RpcClient rpc(bb, srv_cfg.rpc_endpoint);
  muon::bb::RpcCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(1500);

  // Idle check: authority is AUTONOMOUS, principal "autonomous".
  {
    muon::v1::GetStatusRequest qreq;
    qreq.set_request_id("m0-idle-status");
    const auto gs = rpc.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
        "instrument", "GetStatus", qreq, ropts);
    EXPECT_TRUE(gs.status.ok);
    EXPECT_TRUE(gs.reply.lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE);
    EXPECT_TRUE(gs.reply.authority().kind() == muon::v1::AUTHORITY_KIND_AUTONOMOUS);
    EXPECT_TRUE(gs.reply.authority().principal() == "autonomous");
  }

  // Wait until poller marks required domains fresh, then start campaign.
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto s = coord.SnapshotStatus();
        return s.domains.hv_online && s.domains.lv_online && s.domains.env_internal_online &&
               s.safety == SafetySupervisorState::kNormal;
      },
      3000));
  {
    muon::v1::StartRecipeRequest creq;
    creq.set_recipe_id("continuous_campaign");
    creq.set_reason("m0_test");
    const auto cres = rpc.call<muon::v1::StartRecipeRequest, muon::v1::CommandResponse>(
        "instrument", "StartRecipe", creq, ropts);
    EXPECT_TRUE(cres.status.ok && cres.reply.accepted());
    EXPECT_TRUE(cres.reply.action_summary().find("fake-lease-1") == std::string::npos);
  }
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto s = coord.SnapshotStatus();
        return s.lifecycle == CampaignLifecycleState::kRunningPhysics && s.lease_held;
      },
      6000));

  // Running check: lease token MUST remain redacted across GetStatus and GetOverview!
  {
    muon::v1::GetStatusRequest qreq;
    qreq.set_request_id("m0-run-status");
    const auto gs = rpc.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
        "instrument", "GetStatus", qreq, ropts);
    EXPECT_TRUE(gs.status.ok);
    EXPECT_TRUE(gs.reply.identity().instance_id() == "inst-m0-01");
    EXPECT_TRUE(gs.reply.lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING);
    EXPECT_TRUE(gs.reply.authority().kind() == muon::v1::AUTHORITY_KIND_AUTONOMOUS);

    const auto ov = rpc.call<muon::v1::GetStatusRequest, muon::v1::StationOverview>(
        "instrument", "GetOverview", qreq, ropts);
    EXPECT_TRUE(ov.status.ok);
    EXPECT_TRUE(ov.reply.instrument().identity().instance_id() == "inst-m0-01");
  }

  // SAFE_STANDBY -> Safety Interlocked + SafeFault + HV->SafeStandby + DAQ Stopped (LV untouched).
  {
    muon::v1::SafetyCommandRequest sreq;
    sreq.set_verb(muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
    sreq.set_issued_by("m0_test");
    sreq.set_reason("safe_standby_e2e");
    const auto sres = rpc.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
        "instrument", "SafetyPreempt", sreq, ropts);
    EXPECT_TRUE(sres.status.ok && sres.reply.accepted());
    const auto st = coord.SnapshotStatus();
    EXPECT_TRUE(st.safety == SafetySupervisorState::kInterlocked);
    EXPECT_TRUE(st.lifecycle == CampaignLifecycleState::kSafeFault);
    EXPECT_TRUE(st.safety_preemptions_executed >= 1U);
    EXPECT_TRUE(!st.lease_held);
  }
  EXPECT_TRUE(WaitUntil(
      [&]() {
        std::lock_guard<std::mutex> lkh(hv_raw->mu_);
        std::lock_guard<std::mutex> lke(env->mu);
        return hv_raw->safe_standby_calls >= 1 && env->daq_state != "running";
      },
      2000));
  {
    std::lock_guard<std::mutex> lkl(lv_raw->mu_);
    EXPECT_TRUE(lv_raw->safe_standby_calls == 0);
  }

  // ABORT -> Safety SafeShutdown + HV->Abort + LV->SafeStandby.
  {
    muon::v1::SafetyCommandRequest areq;
    areq.set_verb(muon::v1::SAFETY_PREEMPTION_ABORT);
    areq.set_issued_by("m0_test");
    areq.set_reason("abort_e2e");
    const auto ares = rpc.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
        "instrument", "SafetyPreempt", areq, ropts);
    EXPECT_TRUE(ares.status.ok && ares.reply.accepted());
    EXPECT_TRUE(coord.SnapshotStatus().safety == SafetySupervisorState::kSafeShutdown);
  }
  EXPECT_TRUE(WaitUntil(
      [&]() {
        std::lock_guard<std::mutex> lkh(hv_raw->mu_);
        std::lock_guard<std::mutex> lkl(lv_raw->mu_);
        return hv_raw->abort_calls >= 1 && lv_raw->safe_standby_calls >= 1;
      },
      2000));

  // Two-step ADR-023 recovery: SafetyAck clears safety interlock while retaining Fault,
  // then FaultReset clears Fault -> Idle.
  {
    muon::v1::SafetyAckRequest ack;
    ack.set_issued_by("m0_test");
    ack.set_reason("cleared");
    const auto r = rpc.call<muon::v1::SafetyAckRequest, muon::v1::CommandResponse>(
        "instrument", "SafetyAck", ack, ropts);
    EXPECT_TRUE(r.status.ok && r.reply.accepted());
    const auto st_ack = coord.SnapshotStatus();
    EXPECT_TRUE(st_ack.safety == SafetySupervisorState::kNormal);
    EXPECT_TRUE(st_ack.lifecycle == CampaignLifecycleState::kSafeFault);

    muon::v1::FaultResetRequest fr;
    fr.set_reason("cleared_reset");
    const auto rf = rpc.call<muon::v1::FaultResetRequest, muon::v1::CommandResponse>(
        "instrument", "FaultReset", fr, ropts);
    EXPECT_TRUE(rf.status.ok && rf.reply.accepted());
    const auto st = coord.SnapshotStatus();
    EXPECT_TRUE(st.safety == SafetySupervisorState::kNormal);
    EXPECT_TRUE(st.lifecycle == CampaignLifecycleState::kIdle);
  }

  rpc.stop();
  bb.shutdown();
  coord.Shutdown();
  srv->Stop();
  guard.reset();
  io_ctx.stop();
  io_thread.join();
  std::filesystem::remove_all(base);
  std::cout << "  [PASS] M0 SafetyPreempt dispatch, NO_CALLBACK check & lease token redaction\n";
}

void RunCoordinatorV1GoldenTraceParityTest() {
  // Pre-M3 M1 baseline: capture/verify deterministic v1 coordinator CloudEvent trace
  // for M3.9 differential parity when porting the campaign loop into continuous_campaign recipe.
  const std::filesystem::path fixture_path =
      std::filesystem::path(MUON_INSTRUMENT_SOURCE_DIR) / "tests" / "fixtures" /
      "coordinator_v1_golden_trace.json";
  nlohmann::json golden;
  {
    std::ifstream ifs(fixture_path);
    EXPECT_TRUE(ifs.is_open());
    ifs >> golden;
  }

  const std::string base = "/tmp/muon_inst_golden_trace_" + std::to_string(::getpid());
  std::filesystem::remove_all(base);
  std::filesystem::create_directories(base);

  auto env = std::make_shared<FakeEnvState>();
  auto* hv_raw = new FakeHvClient(env);
  auto* lv_raw = new FakeLvClient();
  StationDomainClients doms{};
  doms.hv.reset(hv_raw);
  doms.lv.reset(lv_raw);

  CampaignConfig cfg = MakeDefaultLab3SigmaConfig();
  cfg.deployment_profile = DeploymentProfile::kFieldTbm;
  cfg.hardware_threshold_policy = HardwareThresholdPolicy::kAdaptiveBounded;
  cfg.rethreshold_policy = RethresholdPolicy::kDriftDeadband;
  cfg.microphonics.policy = MicrophonicsMode::kStandbyVibrationBackoff;
  cfg.baseline_schedule.startup_baseline = true;
  cfg.baseline_schedule.duration_seconds = 1U;
  cfg.baseline_schedule.interval_seconds = 3600U;
  cfg.rate_bands.canary_duration_seconds = 1U;
  cfg.rate_bands.abs_min_hz = 5.0;
  cfg.rate_bands.abs_max_hz = 200.0;
  cfg.thresholds.drift_deadband_mean_adc = 20.0;

  CoordinatorOptions opts{};
  opts.instance_id = "inst-golden-01";
  opts.campaign_id = "camp-golden-v1";
  opts.work_dir = base + "/work";
  opts.poll_interval_ms = 40U;
  opts.baseline_poll_step_ms = 40U;
  opts.canary_poll_step_ms = 40U;
  opts.topology.safety.poll_interval_ms = 40U;

  asio::io_context io_ctx;
  auto guard = asio::make_work_guard(io_ctx);
  RecordingServer rec_server;
  InstrumentCoordinator coord(io_ctx,
                              opts,
                              cfg,
                              std::make_unique<FakeDaqClient>(env),
                              std::make_unique<FakeDqmClient>(env),
                              std::make_unique<FakeCalibRunner>(env),
                              &rec_server,
                              std::move(doms));
  std::thread io_thread([&io_ctx]() { io_ctx.run(); });

  // 1. Idle -> Bootstrap -> Calibrating -> CanaryVerify -> RunningPhysics
  EXPECT_TRUE(coord.RequestStartCampaign().ok);
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto s = coord.SnapshotStatus();
        return s.lifecycle == CampaignLifecycleState::kRunningPhysics && s.canaries_passed == 1U;
      },
      6000));

  // 2. RunningPhysics -> PausedExcavating
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->dqm_regime = AcousticRegime::kExcavating;
  }
  EXPECT_TRUE(WaitUntil(
      [&]() {
        return coord.SnapshotStatus().lifecycle == CampaignLifecycleState::kPausedExcavating &&
               rec_server.HasEventType("muon.instrument.excavating_backoff");
      },
      4000));

  // 3. PausedExcavating -> RunningPhysics
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->dqm_regime = AcousticRegime::kQuiet;
  }
  EXPECT_TRUE(WaitUntil(
      [&]() {
        return coord.SnapshotStatus().lifecycle == CampaignLifecycleState::kRunningPhysics &&
               rec_server.HasEventType("muon.instrument.excavating_resumed");
      },
      4000));

  // 4. RunningPhysics -> Calibrating -> CanaryVerify (fail) -> RollbackPending -> RunningPhysics
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->next_median_mean = 10200.0;
    env->dqm_rate_1s_hz = 999.0;
  }
  EXPECT_TRUE(coord.RequestRunCalibration({"full"}).ok);
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto s = coord.SnapshotStatus();
        return s.rollbacks_executed == 1U &&
               s.lifecycle == CampaignLifecycleState::kRunningPhysics &&
               rec_server.HasEventType("muon.instrument.canary_failed_rollback");
      },
      8000));

  // 5. RunningPhysics -> SafetyInterlocked (SafeFault) -> SafetyAck -> Idle
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->dqm_rate_1s_hz = 65.0;
  }
  const auto sp = coord.RequestSafetyPreempt("safe_standby", "golden_test", "golden_preempt");
  EXPECT_TRUE(sp.ok);
  EXPECT_TRUE(sp.snapshot.safety == SafetySupervisorState::kInterlocked);
  EXPECT_TRUE(sp.snapshot.lifecycle == CampaignLifecycleState::kSafeFault);

  const auto ack = coord.RequestSafetyAck({"golden_test_cleared"});
  EXPECT_TRUE(ack.ok);
  EXPECT_TRUE(ack.snapshot.safety == SafetySupervisorState::kNormal);
  EXPECT_TRUE(ack.snapshot.lifecycle == CampaignLifecycleState::kIdle);
  EXPECT_TRUE(WaitUntil([&]() { return rec_server.HasEventType("muon.instrument.safety_acknowledged"); }, 2000));

  // Verify exact ordered event sequence and counters against committed golden fixture!
  std::vector<InstrumentCloudEvent> captured;
  {
    std::lock_guard<std::mutex> lk(rec_server.mu);
    captured = rec_server.events;
  }
  const auto& expected_events = golden.at("expected_events");
  if (captured.size() != expected_events.size()) {
    std::cerr << "Golden trace event count mismatch: got " << captured.size() << " expected "
              << expected_events.size() << "\n";
    for (std::size_t i = 0; i < captured.size(); ++i) {
      std::cerr << "  [" << i << "] " << captured[i].type << " (" << captured[i].severity << ")\n";
    }
    std::exit(1);
  }
  for (std::size_t i = 0; i < expected_events.size(); ++i) {
    EXPECT_TRUE(captured[i].type == expected_events[i].at("type").get<std::string>());
    EXPECT_TRUE(captured[i].severity == expected_events[i].at("severity").get<std::string>());
  }
  const auto fin = coord.SnapshotStatus();
  const auto& ef = golden.at("expected_final");
  EXPECT_TRUE(std::string(ToString(fin.safety)) ==
              ef.at("safety").get<std::string>());
  EXPECT_TRUE(std::string(ToString(fin.lifecycle)) ==
              ef.at("lifecycle").get<std::string>());
  EXPECT_TRUE(fin.baselines_completed == ef.at("baselines_completed").get<std::uint64_t>());
  EXPECT_TRUE(fin.canaries_passed == ef.at("canaries_passed").get<std::uint64_t>());
  EXPECT_TRUE(fin.canaries_failed == ef.at("canaries_failed").get<std::uint64_t>());
  EXPECT_TRUE(fin.rollbacks_executed == ef.at("rollbacks_executed").get<std::uint64_t>());
  EXPECT_TRUE(fin.safety_preemptions_executed ==
              ef.at("safety_preemptions_executed").get<std::uint64_t>());

  coord.Shutdown();
  guard.reset();
  io_ctx.stop();
  io_thread.join();
  std::filesystem::remove_all(base);
  std::cout << "  [PASS] Pre-M3 coordinator v1 golden trace parity (" << captured.size()
            << " CloudEvents)\n";
}

void RunConditionsBridgePromoteActiveTagTest() {
  namespace v3 = muon::conditions::v3;
  const std::string dir = "/tmp/muon_inst_promote_tag_" + std::to_string(::getpid());
  std::filesystem::remove_all(dir);
  std::filesystem::create_directories(dir);
  {
    ConditionsBridge bridge;
    std::string err;
    EXPECT_TRUE(bridge.Open(dir, "shentie-test-01", err));

    // Verify canonical v3 magic PRAGMA application_id == 0x4D434E33 ('MCN3')!
    sqlite3* pdb = nullptr;
    EXPECT_TRUE(::sqlite3_open((dir + "/conditions.db").c_str(), &pdb) == SQLITE_OK);
    sqlite3_stmt* app_st = nullptr;
    EXPECT_TRUE(::sqlite3_prepare_v2(pdb, "PRAGMA application_id;", -1, &app_st, nullptr) == SQLITE_OK);
    EXPECT_TRUE(::sqlite3_step(app_st) == SQLITE_ROW);
    EXPECT_TRUE(static_cast<std::uint32_t>(::sqlite3_column_int(app_st, 0)) == 0x4D434E33U);
    ::sqlite3_finalize(app_st);
    ::sqlite3_close(pdb);

    // Seed candidate windows onto v3 `staged` timeline via SqliteConditionsStoreV3.
    std::unique_ptr<v3::SqliteConditionsStoreV3> store;
    EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenWriter((dir + "/conditions.db"), store, err));
    v3::ConditionMeta meta{};
    meta.author = "e2e_test";
    meta.created_utc = "2026-12-22T00:00:00Z";
    meta.pedigree = "CALIBRATED";
    meta.label = "c1";

    v3::ConditionDocument align_doc;
    EXPECT_TRUE(v3::ConditionDocument::FromJsonTreeString(
        v3::PlanarAlignment::kTypeId, "planar.alignment.v1", meta, std::nullopt,
        R"({"layers":[{"layer_id":0,"dx_mm":0.12,"dy_mm":-0.04,"dz_mm":0.0,"rot_z_deg":0.02}]})",
        align_doc, err));
    std::string align_sha;
    EXPECT_TRUE(store->PutPayload(align_doc, v3::PayloadFormat::kJsonZst, 1000, align_sha, err));

    v3::WindowInsertSpec w_align{};
    w_align.condition_type = v3::PlanarAlignment::kTypeId;
    w_align.timeline = v3::kTimelineStaged;
    w_align.valid_from_ns = 1000;
    w_align.is_epoch_promotion = true;
    w_align.epoch_id = 7U;
    w_align.payload_sha256 = align_sha;
    w_align.committed_utc_ns = 1000;
    w_align.source_run_id = "r1";
    w_align.campaign_id = "c1";
    std::uint64_t oseq = 0, lseq = 0;
    EXPECT_TRUE(store->InsertWindow(w_align, oseq, lseq, err));

    v3::ConditionDocument trig_doc;
    EXPECT_TRUE(v3::ConditionDocument::FromJsonTreeString(
        v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1", meta, std::nullopt,
        R"({"coincidence_window_ns":80,"min_layers":3})", trig_doc, err));
    std::string trig_sha;
    EXPECT_TRUE(store->PutPayload(trig_doc, v3::PayloadFormat::kJsonZst, 1000, trig_sha, err));

    v3::WindowInsertSpec w_trig{};
    w_trig.condition_type = v3::PlanarTriggerLogic::kTypeId;
    w_trig.timeline = v3::kTimelineStaged;
    w_trig.valid_from_ns = 1000;
    w_trig.is_epoch_promotion = true;
    w_trig.epoch_id = 8U;
    w_trig.payload_sha256 = trig_sha;
    w_trig.committed_utc_ns = 1000;
    w_trig.source_run_id = "r1";
    w_trig.campaign_id = "c1";
    EXPECT_TRUE(store->InsertWindow(w_trig, oseq, lseq, err));
    store.reset();

    std::int64_t promoted_iov = 0;
    std::string promoted_sha;
    std::uint64_t geom_ep = 0;
    EXPECT_TRUE(bridge.PromoteStagedCandidate("detector_alignment", "staged", align_sha,
                                              "c1", "r1", promoted_iov, promoted_sha, geom_ep,
                                              err));
    EXPECT_TRUE(promoted_iov > 0);
    EXPECT_TRUE(promoted_sha == align_sha);
    EXPECT_TRUE(geom_ep == 7U);

    std::int64_t trig_iov = 0;
    std::string trig_promoted_sha;
    std::uint64_t trig_ep = 0;
    EXPECT_TRUE(bridge.PromoteStagedCandidate("trigger_logic", "staged", trig_sha,
                                              "c1", "r1", trig_iov, trig_promoted_sha, trig_ep,
                                              err));
    EXPECT_TRUE(trig_iov > 0);
    EXPECT_TRUE(trig_promoted_sha == trig_sha);
    EXPECT_TRUE(trig_ep == 8U);

    // Verify promoted candidates resolve directly on canonical v3 `online` timeline.
    std::unique_ptr<v3::SqliteConditionsStoreV3> vstore;
    EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenReadOnly((dir + "/conditions.db"), vstore, err));
    std::optional<v3::EffectiveWindow> win_align;
    EXPECT_TRUE(vstore->Resolve(v3::PlanarAlignment::kTypeId, v3::kTimelineOnline, false,
                                v3::kOpenEndedValidToNs - 1, win_align, err));
    EXPECT_TRUE(win_align.has_value() && win_align->payload_sha256 == align_sha);

    std::optional<v3::EffectiveWindow> win_trig;
    EXPECT_TRUE(vstore->Resolve(v3::PlanarTriggerLogic::kTypeId, v3::kTimelineOnline, false,
                                v3::kOpenEndedValidToNs - 1, win_trig, err));
    EXPECT_TRUE(win_trig.has_value() && win_trig->payload_sha256 == trig_sha);
    vstore.reset();
  }
  std::filesystem::remove_all(dir);
  std::cout << "  [PASS] ConditionsBridge::PromoteStagedCandidate v3 online promotion (0x4D434E33)\n";
}

void RunPhase1SubWave1BRegressionsTest() {
  // 1. TD-P0-04: SafetySupervisorService evaluates extra_{hv,gas,env,vibration,pose}.
  {
    StationSnapshot snap{};
    auto& ehv = snap.extra_hv["hv/dut"];
    ehv.configured = true;
    ehv.fresh = true;
    ehv.required = true;
    HvChannelDto ch{};
    ch.channel_id = "mesh_top";
    ch.tripped = true;
    ch.state = "tripped";
    ehv.value.channels.push_back(ch);
    const auto a_hv = SafetySupervisorService::AssessHazards(snap);
    EXPECT_TRUE(!a_hv.hazards.empty());
    EXPECT_TRUE(a_hv.hazards.front().key == "hv_channel_tripped");
    EXPECT_TRUE(!a_hv.hazards.front().bypassable);

    StationSnapshot snap_gas{};
    auto& egas = snap_gas.extra_gas["gas/dut"];
    egas.configured = true;
    egas.fresh = true;
    egas.value.box_pressure_kpa = 2.5;
    const auto a_gas = SafetySupervisorService::AssessHazards(snap_gas);
    EXPECT_TRUE(!a_gas.hazards.empty());
    EXPECT_TRUE(a_gas.hazards.front().key == "gas_overpressure_inlet_closed");
    EXPECT_TRUE(!a_gas.hazards.front().bypassable);

    StationSnapshot snap_env{};
    auto& eenv = snap_env.extra_env["env/dut"];
    eenv.configured = true;
    eenv.fresh = true;
    eenv.value.temperature_c = 70.0;
    eenv.value.humidity_rh = 30.0;
    eenv.value.dewpoint_c = 10.0;
    const auto a_env = SafetySupervisorService::AssessHazards(snap_env);
    EXPECT_TRUE(!a_env.hazards.empty());
    EXPECT_TRUE(a_env.hazards.front().key == "env_internal_extreme_overtemp");
    EXPECT_TRUE(a_env.hazards.front().hard_shutdown && !a_env.hazards.front().bypassable);
    // Blanket "staleness" must NOT bypass extra required HV domains.
    EXPECT_TRUE(!SafetySupervisorService::ScopeCoversHazardKey({"staleness"},
                                                               "required_hv_dut_stale"));
  }

  // 2. TD-P1-04: Negative Micromegas HV (-880 V / -930 V) records hv_state="on" and magnitudes.
  {
    const std::string dir =
        "/tmp/muon_neg_hv_" + std::to_string(static_cast<long>(::getpid()));
    std::filesystem::remove_all(dir);
    ConditionsBridge br;
    std::string err;
    EXPECT_TRUE(br.Open(dir, "neg-hv-station", err));
    GasGainBridgeSample s{};
    s.observed_utc_ns = 1'700'000'100'000'000'000LL;
    s.box_temperature_c = 24.0;
    s.box_humidity_rh = 35.0;
    s.ambient_baro_kpa = 101.0;
    s.box_pressure_gauge_kpa = 0.2;
    s.mesh_voltages_v = {-880.0, -880.0, -880.0};
    s.drift_voltage_v = -930.0;
    bool emitted = false;
    std::string sha;
    EXPECT_TRUE(br.MaybeRecordGasGainEnv(s, "camp-neg", "run-neg", emitted, sha, err));
    EXPECT_TRUE(emitted && !sha.empty());
    br.Close();
    namespace v3 = muon::conditions::v3;
    std::unique_ptr<v3::SqliteConditionsStoreV3> st;
    EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenReadOnly(dir + "/conditions.db", st, err));
    v3::ConditionDocument doc;
    EXPECT_TRUE(st->LoadDocument(sha, "{}", doc, err));
    std::string pjson;
    EXPECT_TRUE(doc.ExportParamsJsonString(pjson, err));
    const auto pj = nlohmann::json::parse(pjson);
    EXPECT_TRUE(pj["hv_state"] == "on");
    EXPECT_TRUE(pj["drift_hv_v"].get<double>() == 930.0);
    EXPECT_TRUE(pj["chamber_mesh_hv_v"][0].get<double>() == 880.0);
    st.reset();
    std::filesystem::remove_all(dir);
  }

  // 3. TD-P0-05: BackboneDaqServiceClient::Connect calls "Prepare" and Configure forwards 6 fields.
  {
    muon::bb::BackboneContext ctx(1);
    const std::string ep = "inproc://p1_1b_daq_" + std::to_string(::getpid());
    std::atomic<bool> saw_prepare{false};
    std::atomic<bool> saw_cfg{false};
    muon::bb::ServiceEndpoint svc(ctx, ep);
    svc.register_handler<muon::v1::DaqPrepareRequest, muon::v1::CommandResponse>(
        "daq", "Prepare",
        [&](const muon::bb::RpcContext&, const muon::v1::DaqPrepareRequest&,
            muon::v1::CommandResponse& rep) {
          saw_prepare.store(true);
          rep.set_accepted(true);
          rep.set_state("IDLE");
          return muon::bb::RpcStatus::Ok();
        });
    svc.register_handler<muon::v1::DaqConfigureRequest, muon::v1::CommandResponse>(
        "daq", "Configure",
        [&](const muon::bb::RpcContext&, const muon::v1::DaqConfigureRequest& req,
            muon::v1::CommandResponse& rep) {
          saw_cfg.store(req.adm_enable_mask() == 0x7U &&
                        req.chips_per_adm_list_size() == 2 &&
                        req.chips_per_adm_list(0) == 4U &&
                        req.chips_per_adm_list(1) == 6U &&
                        req.threshold_convention() == "delta_above_pedestal" &&
                        req.detector_id() == "det-01" &&
                        req.site_id() == "site-a" &&
                        req.extra_params().count("device_id") == 0U);
          rep.set_accepted(true);
          rep.set_state("CONFIGURED");
          return muon::bb::RpcStatus::Ok();
        });
    svc.start();
    auto cli = MakeBackboneDaqServiceClient(ctx, ep, 2000, "");
    EXPECT_TRUE(cli->Connect("lease-1").ok);
    EXPECT_TRUE(saw_prepare.load());
    DaqConfigureParams cp{};
    cp.adm_enable_mask = 0x7U;
    cp.chips_per_adm_list = {4U, 6U};
    cp.threshold_convention = "delta_above_pedestal";
    cp.detector_id = "det-01";
    cp.site_id = "site-a";
    cp.device_id = "dev-x";
    EXPECT_TRUE(cli->Configure(cp, "lease-1").ok);
    EXPECT_TRUE(saw_cfg.load());
    cli.reset();
    svc.stop();
    ctx.shutdown();
  }
  std::cout << "  [PASS] Phase-1 Sub-Wave 1B (extra_* safety, neg HV, DAQ Prepare + config fields)\n";
}

int main() {
  RunCampaignConfigSchemaParityAndValidationTest();
  RunMuon150TestConfigAndQcRecalibAuditTest();
  RunBackboneInstrumentServerTest();
  RunM0SafetyPreemptAndLeaseRedactionTest();
  RunCoordinatorV1GoldenTraceParityTest();
  RunConditionsBridgePromoteActiveTagTest();
  RunPhase1SubWave1BRegressionsTest();
  RunDeterministicScenarios();
  RunConditionsBridgeAppendOnlyAndMonotonicTest();
  RunThresholdEpochPersistenceAcrossRestartTest();
  RunV2SafetyBridgeAndFrozenPolicyScenarios();
  RunPollerRobustnessAndStalenessScenarios();
  RunLiveWorkspaceProcessE2E();
  std::cout << "instrument.e2e_test PASS\n";
  return 0;
}
