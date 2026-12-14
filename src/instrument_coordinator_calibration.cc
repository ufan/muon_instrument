#include "muon/instrument/instrument_coordinator.hh"

#include <sys/stat.h>

#include <algorithm>
#include <cmath>
#include <fstream>
#include <string>

#include <asio/post.hpp>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <nlohmann/json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::instrument {

namespace {

using Json = nlohmann::json;

std::int64_t NowUtcNs() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

bool EnsureDir(const std::string& dir) {
  if (dir.empty()) {
    return false;
  }
  struct stat st {};
  if (::stat(dir.c_str(), &st) == 0 && S_ISDIR(st.st_mode)) {
    return true;
  }
  std::string current;
  for (std::size_t i = 0; i < dir.size(); ++i) {
    current.push_back(dir[i]);
    if ((dir[i] == '/' && i > 0) || i + 1 == dir.size()) {
      ::mkdir(current.c_str(), 0755);
    }
  }
  return ::stat(dir.c_str(), &st) == 0 && S_ISDIR(st.st_mode);
}

bool WriteTextFile(const std::string& path, const std::string& content) {
  std::ofstream ofs(path, std::ios::binary | std::ios::trunc);
  if (!ofs.is_open()) {
    return false;
  }
  ofs.write(content.data(), static_cast<std::streamsize>(content.size()));
  return ofs.good();
}

bool CopyFileToImmutablePath(const std::string& src, const std::string& dst) {
  struct stat st {};
  if (::stat(src.c_str(), &st) != 0 || !S_ISREG(st.st_mode)) {
    return false;
  }
  std::ifstream ifs(src, std::ios::binary);
  if (!ifs.is_open()) return false;
  std::ofstream ofs(dst, std::ios::binary | std::ios::trunc);
  if (!ofs.is_open()) return false;
  ofs << ifs.rdbuf();
  ofs.flush();
  return ofs.good();
}

bool HasChannelAddress(const std::vector<ChannelAddress>& list, const ChannelAddress& addr) {
  return std::any_of(list.begin(), list.end(), [&](const ChannelAddress& a) {
    return a.adm == addr.adm && a.chip == addr.chip && a.ch == addr.ch;
  });
}

}  // namespace

void InstrumentCoordinator::OnTick() {
  if (shutting_down_ || !fsm_.is_autonomous() || operator_paused_) {
    RefreshSnapshot();
    return;
  }

  switch (fsm_.lifecycle()) {
    case CampaignLifecycleState::kBootstrap:
      StepBootstrap();
      break;
    case CampaignLifecycleState::kCalibrating:
      StepCalibrating();
      break;
    case CampaignLifecycleState::kCanaryVerify:
      StepCanaryVerify();
      break;
    case CampaignLifecycleState::kRunningPhysics:
      StepRunningPhysics();
      break;
    case CampaignLifecycleState::kPausedExcavating:
      StepPausedExcavating();
      break;
    case CampaignLifecycleState::kPausedMoving:
      StepPausedMoving();
      break;
    case CampaignLifecycleState::kEmiBackoff:
      StepEmiBackoff();
      break;
    case CampaignLifecycleState::kRollbackPending:
      StepRollbackPending();
      break;
    case CampaignLifecycleState::kIdle:
    case CampaignLifecycleState::kManualHold:
    case CampaignLifecycleState::kSafeFault:
      break;
  }
  RefreshSnapshot();
}

void InstrumentCoordinator::StepBootstrap() {
  if (!daq_client_) {
    last_error_ = "No DAQ client configured";
    const auto rec = fsm_.Handle(CampaignEvent::kFatalFault);
    HandleTeardownFromTransition(rec);
    return;
  }

  if (!lease_held_) {
    const std::string existing_tok =
        !lease_id_.empty() ? lease_id_ : (core_ ? core_->CurrentDomainLeaseToken("daq") : std::string{});
    const auto lease = daq_client_->AcquireLease(
        options_.instance_id, static_cast<double>(config_.control_lease.lease_ttl_seconds),
        existing_tok);
    if (!lease.ok) {
      last_error_ = "Failed to acquire DAQ lease: " + lease.error;
      EmitEvent("muon.instrument.bootstrap_retry", "warning", last_error_);
      ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
      return;
    }
    lease_held_ = true;
    lease_id_ = lease.lease_id;
    ScheduleLeaseRenew();
  }

  const bool eff_startup_baseline =
      options_.has_startup_baseline_override ? options_.startup_baseline_override
                                             : config_.baseline_schedule.startup_baseline;

  // Live bench / cosmic adoption: when adopt_if_running is set and startup baseline is disabled,
  // adopt an already-running DAQ cosmic run without interrupting or claiming stop-ownership.
  if (options_.adopt_if_running && !eff_startup_baseline) {
    const auto cur_st = daq_client_->GetStatus();
    if (!cur_st.ok) {
      last_error_ = "Failed to query DAQ status for adoption: " + cur_st.error;
      EmitEvent("muon.instrument.bootstrap_retry", "warning", last_error_);
      ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
      return;
    }
    if (cur_st.state == "running") {
      core_owns_active_daq_run_ = false;
      const auto run_man = daq_client_->GetCurrentRun();
      if (run_man.ok && !run_man.run_id.empty()) {
        current_run_id_ = run_man.run_id;
        std::lock_guard<std::mutex> lk(bridge_mu_);
        bridge_run_id_ = current_run_id_;
      }
      (void)fsm_.Handle(CampaignEvent::kCanaryPassed);
      RefreshSnapshot();
      ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
      return;
    }
  }

  if (!EnsureDaqReadyForConfigure()) {
    EmitEvent("muon.instrument.bootstrap_retry", "warning", last_error_);
    ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
    return;
  }

  const bool explicit_no_startup_baseline =
      options_.has_startup_baseline_override && !options_.startup_baseline_override;
  if (eff_startup_baseline || (lkg_threshold_file_.empty() && !explicit_no_startup_baseline)) {
    (void)fsm_.Handle(CampaignEvent::kBootstrapReady);
    calib_capture_running_ = false;
    ScheduleTick(std::chrono::milliseconds(10));
    return;
  }

  std::string err;
  if (!StartPhysicsWithThreshold(lkg_threshold_file_, lkg_threshold_sha256_, "cosmic", err)) {
    last_error_ = err;
    ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
    return;
  }
  active_threshold_file_ = lkg_threshold_file_;
  active_threshold_sha256_ = lkg_threshold_sha256_;
  (void)fsm_.Handle(CampaignEvent::kCanaryPassed);
  ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
}

void InstrumentCoordinator::StepCalibrating() {
  if (calib_job_inflight_) {
    ScheduleTick(std::chrono::milliseconds(options_.baseline_poll_step_ms));
    return;
  }
  const auto now = std::chrono::steady_clock::now();

  if (!calib_capture_running_) {
    if (!EnsureDaqReadyForConfigure()) {
      EmitEvent("muon.instrument.calibration_retry", "warning", last_error_);
      ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
      return;
    }

    DaqConfigureParams params{};
    params.work_mode = "baseline";
    params.fired_strips = config_.trigger.fired_strips;
    params.trigger_layers = config_.trigger.trigger_layers;
    params.campaign_id = options_.campaign_id;
    params.run_type = "baseline_calib";

    const auto cfg_res = daq_client_->Configure(params, lease_id_);
    if (!cfg_res.ok) {
      last_error_ = "DAQ configure(baseline) failed: " + cfg_res.error;
      EmitEvent("muon.instrument.calibration_failed", "critical", last_error_);
      const auto rec = fsm_.Handle(CampaignEvent::kCanaryFailed);
      HandleTeardownFromTransition(rec);
      ScheduleTick(std::chrono::milliseconds(50));
      return;
    }
    const auto start_res = daq_client_->Start(lease_id_);
    if (!start_res.ok) {
      last_error_ = "DAQ start(baseline) failed: " + start_res.error;
      EmitEvent("muon.instrument.calibration_failed", "critical", last_error_);
      const auto rec = fsm_.Handle(CampaignEvent::kCanaryFailed);
      HandleTeardownFromTransition(rec);
      ScheduleTick(std::chrono::milliseconds(50));
      return;
    }
    core_owns_active_daq_run_ = true;

    calib_capture_running_ = true;
    calib_capture_started_ = now;
    calib_capture_started_utc_ns_ = NowUtcNs();
    EmitEvent("muon.instrument.baseline_started", "info", "Started 0x0F baseline capture");
    ScheduleTick(std::chrono::milliseconds(options_.baseline_poll_step_ms));
    return;
  }

  const auto elapsed_s = std::chrono::duration<double>(now - calib_capture_started_).count();
  if (elapsed_s < static_cast<double>(config_.baseline_schedule.duration_seconds)) {
    ScheduleTick(std::chrono::milliseconds(options_.baseline_poll_step_ms));
    return;
  }

  const auto pre_stop_run = daq_client_->GetCurrentRun();
  (void)daq_client_->Stop(lease_id_);
  core_owns_active_daq_run_ = false;
  calib_capture_running_ = false;

  auto run = daq_client_->GetCurrentRun();
  if (run.run_id.empty() && !pre_stop_run.run_id.empty()) {
    run.run_id = pre_stop_run.run_id;
  }
  if (run.run_dir.empty() && !pre_stop_run.run_dir.empty()) {
    run.run_dir = pre_stop_run.run_dir;
  }
  run.ok = run.ok || !run.run_id.empty();
  std::string resolved_run_dir = run.run_dir;
  if (resolved_run_dir.empty() && !run.run_id.empty() && !options_.daq_output_dir.empty()) {
    resolved_run_dir = options_.daq_output_dir + "/" + run.run_id;
  }
  if (!run.ok || resolved_run_dir.empty()) {
    last_error_ = "Failed to fetch baseline run manifest/dir: " + run.error;
    EmitEvent("muon.instrument.calibration_failed", "critical", last_error_);
    const auto rec = fsm_.Handle(CampaignEvent::kCanaryFailed);
    HandleTeardownFromTransition(rec);
    ScheduleTick(std::chrono::milliseconds(50));
    return;
  }

  last_baseline_run_id_ = run.run_id;
  ++cycle_seq_;
  const std::string cycle_dir = options_.work_dir + "/cycle_" + std::to_string(cycle_seq_);
  EnsureDir(cycle_dir);

  BaselineExtractRequest ext_req{};
  ext_req.input_path = resolved_run_dir;
  ext_req.out_csv = cycle_dir + "/pedestal_calibration.csv";
  ext_req.out_meta = cycle_dir + "/pedestal_calibration.meta.json";
  ext_req.channel_map_path = options_.channel_map_path;
  ext_req.conditions_db_dir = options_.conditions_db_dir;
  ext_req.contracts_dir = options_.contracts_dir;
  ext_req.regime = fsm_.regime();
  ext_req.campaign_id = options_.campaign_id;
  ext_req.snapshot_id = options_.campaign_id + "-ped-" + std::to_string(cycle_seq_);
  ext_req.valid_from_utc_ns = calib_capture_started_utc_ns_;

  // Offload synchronous muon_calib extraction off the coordinator strand so SafetySupervisor
  // OnStationSnapshot callbacks remain strictly non-blocking during calibration (Claude P0-1).
  JoinCalibWorker();
  calib_job_inflight_ = true;
  const std::uint64_t job_gen = ++calib_job_gen_;
  calib_worker_ = std::thread([this, job_gen, cycle_dir, ext_req]() {
    BaselineExtractResult ext_res{};
    try {
      ext_res = calib_runner_->ExtractBaseline(ext_req);
    } catch (const std::exception& e) {
      ext_res.ok = false;
      ext_res.error = e.what();
    } catch (...) {
      ext_res.ok = false;
      ext_res.error = "unknown exception in ExtractBaseline";
    }
    asio::post(strand_, [this, job_gen, cycle_dir, ext_res = std::move(ext_res)]() mutable {
      OnBaselineExtractFinished(job_gen, cycle_dir, std::move(ext_res));
    });
  });
  ScheduleTick(std::chrono::milliseconds(options_.baseline_poll_step_ms));
}

void InstrumentCoordinator::OnBaselineExtractFinished(std::uint64_t job_gen,
                                                      const std::string& cycle_dir,
                                                      BaselineExtractResult ext_res) {
  if (shutting_down_ || job_gen != calib_job_gen_ ||
      fsm_.lifecycle() != CampaignLifecycleState::kCalibrating) {
    calib_job_inflight_ = false;
    return;
  }

  if (!ext_res.ok) {
    calib_job_inflight_ = false;
    last_error_ = "Baseline extraction failed: " + ext_res.error;
    EmitEvent("muon.instrument.calibration_failed", "critical", last_error_);
    const auto rec = fsm_.Handle(CampaignEvent::kCanaryFailed);
    HandleTeardownFromTransition(rec);
    RefreshSnapshot();
    ScheduleTick(std::chrono::milliseconds(50));
    return;
  }

  if (!options_.conditions_db_dir.empty() && !ext_res.pedestal_iov_published) {
    // ADR-018 D4: without a pedestal IOV HitCalibrator silently falls back to static defaults.
    EmitEvent("muon.instrument.pedestal_iov_missing",
              "warning",
              "Baseline extracted but no pedestal IOV was published to conditions.db",
              Json{{"pedestal_sha256", ext_res.sha256}}.dump());
  }

  ++baselines_completed_;
  has_completed_baseline_ = true;
  last_baseline_completed_ = std::chrono::steady_clock::now();
  baseline_deferral_active_ = false;
  last_baseline_sha256_ = ext_res.sha256;

  // ADR-018 §D4: Once initial threshold epoch is established (`!lkg_threshold_file_.empty()`),
  // `frozen` (default) and `monitor_only` policies keep FPGA 0x04 thresholds fixed while
  // PedestalCalibration IOVs update downstream `HitCalibrator` continuously!
  if (!lkg_threshold_file_.empty()) {
    if (config_.hardware_threshold_policy == HardwareThresholdPolicy::kFrozen ||
        config_.hardware_threshold_policy == HardwareThresholdPolicy::kSafetyGuardOnly ||
        config_.rethreshold_policy == RethresholdPolicy::kFrozen ||
        config_.rethreshold_policy == RethresholdPolicy::kMonitorOnly) {
      prev_baseline_median_mean_ = ext_res.median_mean_adc;
      prev_baseline_median_sigma_ = ext_res.median_sigma_adc;
      has_prev_baseline_stats_ = true;
      std::string err;
      if (StartPhysicsWithThreshold(lkg_threshold_file_, lkg_threshold_sha256_, "cosmic", err)) {
        calib_job_inflight_ = false;
        active_threshold_file_ = lkg_threshold_file_;
        active_threshold_sha256_ = lkg_threshold_sha256_;
        PersistThresholdEpochState();
        EmitEvent("muon.instrument.baseline_frozen_epoch",
                  "info",
                  "Recorded new PedestalCalibration IOV; keeping frozen FPGA threshold epoch",
                  Json{{"pedestal_sha256", ext_res.sha256},
                       {"threshold_epoch_id", threshold_epoch_id_}}
                      .dump());
        (void)fsm_.Handle(CampaignEvent::kCanaryPassed);
        RefreshSnapshot();
        ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
        return;
      }
    } else if (has_prev_baseline_stats_ && runtime_hot_mask_.empty()) {
      const double d_mean = std::fabs(ext_res.median_mean_adc - prev_baseline_median_mean_);
      const double d_sigma_ratio =
          (prev_baseline_median_sigma_ > 1e-6)
              ? std::fabs(ext_res.median_sigma_adc - prev_baseline_median_sigma_) /
                    prev_baseline_median_sigma_
              : 0.0;
      if (d_mean < config_.thresholds.drift_deadband_mean_adc &&
          d_sigma_ratio < config_.thresholds.drift_deadband_sigma_ratio) {
        std::string err;
        if (StartPhysicsWithThreshold(lkg_threshold_file_, lkg_threshold_sha256_, "cosmic", err)) {
          calib_job_inflight_ = false;
          active_threshold_file_ = lkg_threshold_file_;
          active_threshold_sha256_ = lkg_threshold_sha256_;
          EmitEvent("muon.instrument.baseline_within_deadband",
                    "info",
                    "Baseline drift within deadband; keeping active LKG threshold",
                    Json{{"delta_mean_adc", d_mean}, {"delta_sigma_ratio", d_sigma_ratio}}.dump());
          (void)fsm_.Handle(CampaignEvent::kCanaryPassed);
          RefreshSnapshot();
          ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
          return;
        }
      }
    }
  }

  prev_baseline_median_mean_ = ext_res.median_mean_adc;
  prev_baseline_median_sigma_ = ext_res.median_sigma_adc;
  has_prev_baseline_stats_ = true;

  const std::string cfg_json_path = cycle_dir + "/campaign_config.resolved.json";
  WriteTextFile(cfg_json_path, SerializeCampaignConfigToJson(config_));

  BuildThresholdsRequest bld_req{};
  bld_req.pedestal_csv = ext_res.out_csv;
  bld_req.pedestal_meta = ext_res.out_meta;
  bld_req.campaign_config_path = cfg_json_path;
  bld_req.out_csv = cycle_dir + "/trigger_threshold_config.csv";
  bld_req.out_meta = cycle_dir + "/trigger_threshold_config.meta.json";
  bld_req.daq_th_csv = cycle_dir + "/daq_thresholds.csv";
  bld_req.channel_map_path = options_.channel_map_path;
  bld_req.conditions_db_dir = options_.conditions_db_dir;
  bld_req.contracts_dir = options_.contracts_dir;
  bld_req.snapshot_id = options_.campaign_id + "-th-" + std::to_string(cycle_seq_);
  bld_req.hot_mask_overlay = runtime_hot_mask_;

  JoinCalibWorker();
  calib_worker_ = std::thread([this, job_gen, bld_req]() {
    BuildThresholdsResult bld_res{};
    try {
      bld_res = calib_runner_->BuildThresholds(bld_req);
    } catch (const std::exception& e) {
      bld_res.ok = false;
      bld_res.error = e.what();
    } catch (...) {
      bld_res.ok = false;
      bld_res.error = "unknown exception in BuildThresholds";
    }
    asio::post(strand_, [this, job_gen, bld_res = std::move(bld_res)]() mutable {
      OnThresholdsBuilt(job_gen, std::move(bld_res));
    });
  });
}

void InstrumentCoordinator::OnThresholdsBuilt(std::uint64_t job_gen,
                                              BuildThresholdsResult bld_res) {
  calib_job_inflight_ = false;
  if (shutting_down_ || job_gen != calib_job_gen_ ||
      fsm_.lifecycle() != CampaignLifecycleState::kCalibrating) {
    return;
  }
  if (!bld_res.ok || !bld_res.plane_budget_ok) {
    last_error_ = "Threshold build rejected: " + bld_res.error;
    EmitEvent("muon.instrument.threshold_build_rejected", "critical", last_error_);
    const auto rec = fsm_.Handle(CampaignEvent::kCanaryFailed);
    HandleTeardownFromTransition(rec);
    RefreshSnapshot();
    ScheduleTick(std::chrono::milliseconds(50));
    return;
  }

  candidate_threshold_file_ = bld_res.daq_th_csv.empty() ? bld_res.out_csv : bld_res.daq_th_csv;
  candidate_threshold_sha256_ = bld_res.sha256;
  canary_running_ = false;
  (void)fsm_.Handle(CampaignEvent::kBaselineComplete);
  RefreshSnapshot();
  ScheduleTick(std::chrono::milliseconds(10));
}

void InstrumentCoordinator::StepCanaryVerify() {
  const auto now = std::chrono::steady_clock::now();

  if (!canary_running_) {
    std::string err;
    if (!StartPhysicsWithThreshold(
            candidate_threshold_file_, candidate_threshold_sha256_, "canary", err)) {
      last_error_ = err;
      ++canaries_failed_;
      EmitEvent("muon.instrument.canary_failed", "critical", last_error_);
      (void)fsm_.Handle(CampaignEvent::kCanaryFailed);
      ScheduleTick(std::chrono::milliseconds(50));
      return;
    }

    const auto daq_st = daq_client_->GetStatus();
    canary_start_frames_ = daq_st.ok ? daq_st.valid_frames : 0U;
    canary_running_ = true;
    canary_started_ = now;
    canary_samples_ = 0U;
    canary_violations_ = 0U;
    canary_rate_sum_ = 0.0;
    EmitEvent("muon.instrument.canary_started",
              "info",
              "Started 0x0B canary verification",
              Json{{"threshold_sha256", candidate_threshold_sha256_},
                   {"duration_seconds", config_.rate_bands.canary_duration_seconds}}
                  .dump());
    ScheduleTick(std::chrono::milliseconds(options_.canary_poll_step_ms));
    return;
  }

  DqmStatusDto dqm{};
  PollDqmAndContext(dqm);
  const auto daq_st = daq_client_->GetStatus();
  if (!daq_st.ok || daq_st.state == "fault" || daq_st.health == "fault") {
    canary_running_ = false;
    ++canaries_failed_;
    last_error_ = "DAQ entered fault during canary verification";
    EmitEvent("muon.instrument.canary_failed", "critical", last_error_);
    (void)fsm_.Handle(CampaignEvent::kCanaryFailed);
    ScheduleTick(std::chrono::milliseconds(50));
    return;
  }

  const double elapsed_s = std::chrono::duration<double>(now - canary_started_).count();
  if (dqm.ok && elapsed_s >= std::min(1.0, 0.5 * config_.rate_bands.canary_duration_seconds)) {
    ++canary_samples_;
    const double rate = dqm.trigger_rate_1s_hz;
    canary_rate_sum_ += rate;
    const bool rate_too_high =
        (fsm_.regime() == AcousticRegime::kQuiet) && (rate > config_.rate_bands.abs_max_hz);
    const bool rate_too_low = (rate < config_.rate_bands.abs_min_hz);
    if (rate_too_high || rate_too_low) {
      ++canary_violations_;
    }
  }

  if (elapsed_s < static_cast<double>(config_.rate_bands.canary_duration_seconds)) {
    ScheduleTick(std::chrono::milliseconds(options_.canary_poll_step_ms));
    return;
  }

  canary_running_ = false;
  (void)daq_client_->Stop(lease_id_);

  const bool no_frames =
      (daq_st.valid_frames <= canary_start_frames_) && (!dqm.ok || dqm.frames == 0U);
  const bool rate_failed = (canary_samples_ > 0U) && (canary_violations_ * 2U > canary_samples_);
  if (no_frames || rate_failed) {
    ++canaries_failed_;
    last_error_ = no_frames ? "Canary produced zero frames"
                            : ("Canary rate out of bounds [" +
                               std::to_string(config_.rate_bands.abs_min_hz) + ", " +
                               std::to_string(config_.rate_bands.abs_max_hz) + "] Hz (observed " +
                               std::to_string(latest_rate_1s_hz_) + " Hz)");
    EmitEvent("muon.instrument.canary_failed",
              "critical",
              last_error_,
              Json{{"threshold_sha256", candidate_threshold_sha256_},
                   {"violations", canary_violations_},
                   {"samples", canary_samples_},
                   {"latest_rate_1s_hz", latest_rate_1s_hz_}}
                  .dump());
    (void)fsm_.Handle(CampaignEvent::kCanaryFailed);
    ScheduleTick(std::chrono::milliseconds(50));
    return;
  }

  ++canaries_passed_;
  ++threshold_epoch_id_;
  feedback_.NoteEpochChange("threshold_epoch_" + std::to_string(threshold_epoch_id_), now);
  const double canary_mean_rate =
      (canary_samples_ > 0U) ? (canary_rate_sum_ / static_cast<double>(canary_samples_))
                             : latest_rate_1s_hz_;
  if (canary_mean_rate > 0.0) {
    feedback_.ResetBaselineReference(canary_mean_rate);
  }

  // Promote candidate threshold CSV to an immutable epoch-keyed path so future cycles/restarts
  // can never overwrite the restored LKG threshold file in place (Claude P0-3).
  std::string promoted_lkg_path = candidate_threshold_file_;
  if (!options_.work_dir.empty() && !candidate_threshold_file_.empty()) {
    const std::string sha_prefix =
        candidate_threshold_sha256_.size() >= 12U ? candidate_threshold_sha256_.substr(0, 12U)
                                                  : std::string("epoch");
    const std::string immutable_dst = options_.work_dir + "/lkg_epoch_" +
                                      std::to_string(threshold_epoch_id_) + "_" + sha_prefix +
                                      ".csv";
    if (CopyFileToImmutablePath(candidate_threshold_file_, immutable_dst)) {
      promoted_lkg_path = immutable_dst;
    }
  }
  lkg_threshold_file_ = promoted_lkg_path;
  lkg_threshold_sha256_ = candidate_threshold_sha256_;
  active_threshold_file_ = lkg_threshold_file_;
  active_threshold_sha256_ = lkg_threshold_sha256_;
  if (!dual_profile_excavating_active_) {
    nominal_threshold_file_ = lkg_threshold_file_;
    nominal_threshold_sha256_ = lkg_threshold_sha256_;
  }
  PersistThresholdEpochState();

  std::string err;
  if (!StartPhysicsWithThreshold(active_threshold_file_, active_threshold_sha256_, "cosmic", err)) {
    last_error_ = err;
    EmitEvent("muon.instrument.physics_start_failed", "critical", last_error_);
    (void)fsm_.Handle(CampaignEvent::kCanaryFailed);
    ScheduleTick(std::chrono::milliseconds(50));
    return;
  }

  EmitEvent("muon.instrument.canary_passed",
            "info",
            "Canary verified; promoted threshold snapshot to LKG and started cosmic run",
            Json{{"lkg_threshold_sha256", lkg_threshold_sha256_},
                 {"threshold_epoch_id", threshold_epoch_id_},
                 {"latest_rate_1s_hz", latest_rate_1s_hz_}}
                .dump());
  (void)fsm_.Handle(CampaignEvent::kCanaryPassed);
  ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
}

void InstrumentCoordinator::StepRunningPhysics() {
  const auto now = std::chrono::steady_clock::now();
  DqmStatusDto dqm{};
  PollDqmAndContext(dqm);

  // 1. Check motion policy when station is MOVING.
  if (fsm_.motion_state() == ContextMotionState::kMoving &&
      config_.motion_policy == MotionPolicy::kPauseRunsWhileMoving) {
    StopDaqIfRunning();
    EmitEvent("muon.instrument.moving_backoff",
              "warning",
              "Paused DAQ while station is MOVING (pause_runs_while_moving)");
    (void)fsm_.Handle(CampaignEvent::kEnterMovingBackoff);
    ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
    return;
  }

  // 2. Check TBM microphonics policy when EXCAVATING.
  if (fsm_.regime() == AcousticRegime::kExcavating) {
    if (config_.microphonics.policy == MicrophonicsMode::kStandbyVibrationBackoff) {
      StopDaqIfRunning();
      EmitEvent("muon.instrument.excavating_backoff",
                "warning",
                "Paused DAQ during TBM EXCAVATING microphonics (standby_vibration_backoff)");
      (void)fsm_.Handle(CampaignEvent::kEnterExcavatingBackoff);
      ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
      return;
    }
  }

  // 3. Check scheduled interleaved 0x0F baseline cadence (preferentially deferred to QUIET).
  if (config_.baseline_schedule.interval_seconds > 0U && has_completed_baseline_) {
    const double since_last_s =
        std::chrono::duration<double>(now - last_baseline_completed_).count();
    if (since_last_s >= static_cast<double>(config_.baseline_schedule.interval_seconds)) {
      if (fsm_.regime() == AcousticRegime::kExcavating) {
        if (!baseline_deferral_active_) {
          baseline_deferral_active_ = true;
          baseline_first_due_ = now;
          ++baselines_deferred_excavating_;
          EmitEvent("muon.instrument.baseline_deferred_excavating",
                    "info",
                    "Deferred scheduled 0x0F baseline because regime is EXCAVATING");
        }
        const double deferred_s =
            std::chrono::duration<double>(now - baseline_first_due_).count();
        if (deferred_s < static_cast<double>(config_.baseline_schedule.max_deferral_seconds)) {
          ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
          return;
        }
      }
      StopDaqIfRunning();
      calib_capture_running_ = false;
      (void)fsm_.Handle(CampaignEvent::kCalibrationDue);
      ScheduleTick(std::chrono::milliseconds(10));
      return;
    }
  }

  // 4. In QUIET only: check sustained single hot strips (adaptive mode) & Fast/Slow feedback!
  if (dqm.ok && fsm_.regime() == AcousticRegime::kQuiet) {
    if (config_.hardware_threshold_policy == HardwareThresholdPolicy::kAdaptiveBounded &&
        config_.hot_strip_policy == HotStripPolicy::kBoundedMaskOverlay &&
        !dqm.hot_strips.empty()) {
      bool added_new = false;
      for (const auto& hs : dqm.hot_strips) {
        const ChannelAddress addr{hs.adm, hs.chip, hs.ch};
        if (!HasChannelAddress(runtime_hot_mask_, addr)) {
          runtime_hot_mask_.push_back(addr);
          added_new = true;
        }
      }
      if (added_new) {
        EmitEvent("muon.instrument.hot_strip_overlay_updated",
                  "warning",
                  "Added sustained hot strip(s) to runtime mask overlay; triggering re-calibration",
                  Json{{"runtime_hot_mask_count", runtime_hot_mask_.size()}}.dump());
        StopDaqIfRunning();
        calib_capture_running_ = false;
        (void)fsm_.Handle(CampaignEvent::kCalibrationDue);
        ScheduleTick(std::chrono::milliseconds(10));
        return;
      }
    }

    if (latest_feedback_.fast_runaway_alert) {
      StopDaqIfRunning();
      emi_backoff_until_ =
          now + std::chrono::seconds(
                    std::max<std::uint32_t>(1U, config_.baseline_schedule.cooldown_seconds));
      EmitEvent("muon.instrument.emi_backoff_entered",
                "critical",
                "Sustained runaway trigger rate in QUIET; entering EMI backoff");
      (void)fsm_.Handle(CampaignEvent::kEmiRunawayDetected);
      ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
      return;
    }

    // ADR-018 P2-3: Consume slow-horizon EWMA+CUSUM drift signal in QUIET.
    if (latest_feedback_.slow_drift_flagged) {
      if (!slow_drift_event_emitted_) {
        slow_drift_event_emitted_ = true;
        EmitEvent("muon.instrument.slow_rate_drift_detected",
                  "warning",
                  "Slow-horizon EWMA/CUSUM detected sustained quiet trigger-rate drift",
                  Json{{"ewma_rate_hz", latest_feedback_.slow_ewma_rate_hz},
                       {"cusum_pos", latest_feedback_.cusum_pos},
                       {"cusum_neg", latest_feedback_.cusum_neg},
                       {"hardware_policy", ToString(config_.hardware_threshold_policy)},
                       {"rethreshold_policy", ToString(config_.rethreshold_policy)}}
                      .dump());
      }
      const bool policy_allows_recal =
          (config_.hardware_threshold_policy == HardwareThresholdPolicy::kRateStabilized ||
           config_.hardware_threshold_policy == HardwareThresholdPolicy::kDriftTrend) &&
          config_.rethreshold_policy != RethresholdPolicy::kFrozen &&
          config_.rethreshold_policy != RethresholdPolicy::kMonitorOnly;
      if (policy_allows_recal) {
        const double since_recal_s =
            has_slow_drift_recal_
                ? std::chrono::duration<double>(now - last_slow_drift_recal_).count()
                : static_cast<double>(config_.baseline_schedule.cooldown_seconds) + 1.0;
        if (since_recal_s >= static_cast<double>(config_.baseline_schedule.cooldown_seconds)) {
          has_slow_drift_recal_ = true;
          last_slow_drift_recal_ = now;
          slow_drift_event_emitted_ = false;
          StopDaqIfRunning();
          calib_capture_running_ = false;
          (void)fsm_.Handle(CampaignEvent::kCalibrationDue);
          ScheduleTick(std::chrono::milliseconds(10));
          return;
        }
      }
    } else {
      slow_drift_event_emitted_ = false;
    }
  }

  ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
}

void InstrumentCoordinator::StepPausedExcavating() {
  DqmStatusDto dqm{};
  PollDqmAndContext(dqm);
  if (fsm_.regime() == AcousticRegime::kQuiet) {
    std::string err;
    if (StartPhysicsWithThreshold(active_threshold_file_, active_threshold_sha256_, "cosmic",
                                  err)) {
      EmitEvent("muon.instrument.excavating_resumed",
                "info",
                "Regime returned to QUIET; resumed physics run");
      (void)fsm_.Handle(CampaignEvent::kExitExcavatingBackoff);
    } else {
      last_error_ = err;
    }
  }
  ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
}

void InstrumentCoordinator::StepPausedMoving() {
  DqmStatusDto dqm{};
  PollDqmAndContext(dqm);
  if (fsm_.motion_state() == ContextMotionState::kStationary) {
    std::string err;
    if (StartPhysicsWithThreshold(active_threshold_file_, active_threshold_sha256_, "cosmic",
                                  err)) {
      EmitEvent("muon.instrument.moving_resumed",
                "info",
                "Station returned to STATIONARY; resumed physics run");
      (void)fsm_.Handle(CampaignEvent::kExitMovingBackoff);
    } else {
      last_error_ = err;
    }
  }
  ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
}

void InstrumentCoordinator::StepEmiBackoff() {
  if (std::chrono::steady_clock::now() >= emi_backoff_until_) {
    calib_capture_running_ = false;
    EmitEvent("muon.instrument.emi_backoff_elapsed",
              "info",
              "EMI backoff elapsed; re-entering calibration");
    (void)fsm_.Handle(CampaignEvent::kEmiBackoffElapsed);
    ScheduleTick(std::chrono::milliseconds(10));
    return;
  }
  ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
}

void InstrumentCoordinator::StepRollbackPending() {
  if (lkg_threshold_file_.empty()) {
    EmitEvent("muon.instrument.rollback_no_lkg",
              "critical",
              "Rollback required but no last-known-good threshold exists; entering SafeFault");
    const auto rec = fsm_.Handle(CampaignEvent::kFatalFault);
    HandleTeardownFromTransition(rec);
    return;
  }

  std::string err;
  if (!StartPhysicsWithThreshold(lkg_threshold_file_, lkg_threshold_sha256_, "cosmic", err)) {
    last_error_ = "LKG rollback start failed: " + err;
    EmitEvent("muon.instrument.rollback_failed", "critical", last_error_);
    const auto rec = fsm_.Handle(CampaignEvent::kFatalFault);
    HandleTeardownFromTransition(rec);
    return;
  }

  ++rollbacks_executed_;
  active_threshold_file_ = lkg_threshold_file_;
  active_threshold_sha256_ = lkg_threshold_sha256_;
  PersistThresholdEpochState();
  EmitEvent("muon.instrument.canary_failed_rollback",
            "critical",
            "Rolled back to last-known-good TriggerThresholdConfig and resumed physics",
            Json{{"lkg_threshold_sha256", lkg_threshold_sha256_}, {"reason", last_error_}}.dump());
  (void)fsm_.Handle(CampaignEvent::kRollbackComplete);
  ScheduleTick(std::chrono::milliseconds(options_.poll_interval_ms));
}

}  // namespace muon::instrument
