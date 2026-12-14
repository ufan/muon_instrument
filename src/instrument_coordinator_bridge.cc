#include "muon/instrument/instrument_coordinator.hh"

#include <algorithm>
#include <chrono>
#include <string>
#include <thread>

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

}  // namespace

void InstrumentCoordinator::BridgeCycle(const StationSnapshot& snap) {
  // Runs on the poller aggregator thread: ConditionsBridge is internally synchronized and its
  // fsync'd SQLite writes stay off the coordinator strand. Only FRESH values are persisted.
  if (conditions_bridge_.IsOpen()) {
    const bool is_replay =
        (options_.topology.safety.time_source == StationTimeSource::kReplay);
    auto pick_ts = [is_replay, &snap](std::int64_t domain_utc_ns) noexcept -> std::int64_t {
      if (domain_utc_ns > 0) return domain_utc_ns;
      return is_replay ? 0 : snap.taken_utc_ns;
    };

    std::string run_id;
    AttitudeInput attitude{};
    std::optional<RingPositionInput> ring_pos{};
    {
      std::lock_guard<std::mutex> lk(bridge_mu_);
      run_id = bridge_run_id_;
      if (snap.pose.configured && snap.pose.fresh) {
        const auto& ps = snap.pose.value;
        latest_attitude_.observed_utc_ns = pick_ts(ps.observed_utc_ns);
        latest_attitude_.roll_deg = ps.roll_deg;
        latest_attitude_.pitch_deg = ps.pitch_deg;
        latest_attitude_.yaw_deg = ps.yaw_deg;
        latest_attitude_.tare_locked = ps.tare_locked;
        latest_attitude_.tilt_shifted = ps.tilt_shifted;
      }
      if (snap.context.configured && snap.context.fresh && snap.context.value.has_ring_no) {
        RingPositionInput rp{};
        rp.valid = true;
        rp.ring_no = snap.context.value.ring_no;
        rp.has_chainage_m = snap.context.value.has_chainage_m;
        rp.chainage_m = snap.context.value.chainage_m;
        rp.position_source = "tbm_ring_log";
        rp.revision = 1;
        rp.valid_from_utc_ns = pick_ts(snap.context.value.observed_utc_ns);
        latest_ring_pos_ = rp;
      }
      attitude = latest_attitude_;
      ring_pos = latest_ring_pos_;
    }

    std::uint64_t errors = 0;
    auto note = [&errors](bool ok) {
      if (!ok) ++errors;
    };

    // GasGainEnv(t) from fresh env/internal + gas + hv only.
    const bool have_env = snap.env_internal.configured && snap.env_internal.fresh;
    const bool have_gas = snap.gas.configured && snap.gas.fresh;
    const bool have_hv = snap.hv.configured && snap.hv.fresh;
    if (have_env || have_gas || have_hv) {
      GasGainBridgeSample gg{};
      gg.observed_utc_ns = 0;
      if (have_env) {
        const auto& e = snap.env_internal.value;
        gg.box_temperature_c = e.temperature_c;
        gg.box_humidity_rh = e.humidity_rh;
        if (e.has_pressure_kpa) gg.ambient_baro_kpa = e.pressure_kpa;
        gg.observed_utc_ns = std::max(gg.observed_utc_ns, e.observed_utc_ns);
      } else if (snap.env_external.configured && snap.env_external.fresh &&
                 snap.env_external.value.has_pressure_kpa) {
        gg.ambient_baro_kpa = snap.env_external.value.pressure_kpa;
      }
      if (have_gas) {
        gg.box_pressure_gauge_kpa = snap.gas.value.box_pressure_kpa;
        gg.observed_utc_ns = std::max(gg.observed_utc_ns, snap.gas.value.observed_utc_ns);
      }
      if (have_hv) {
        for (const auto& ch : snap.hv.value.channels) {
          if (ch.role == "drift") {
            gg.drift_voltage_v = ch.voltage_v;
          } else {
            gg.mesh_voltages_v.push_back(ch.voltage_v);
          }
        }
        gg.observed_utc_ns = std::max(gg.observed_utc_ns, snap.hv.value.observed_utc_ns);
      }
      gg.observed_utc_ns = pick_ts(gg.observed_utc_ns);
      if (gg.observed_utc_ns > 0) {
        bool emitted = false;
        std::string sha, err;
        note(conditions_bridge_.MaybeRecordGasGainEnv(gg, options_.campaign_id, run_id, emitted,
                                                      sha, err));
      }
    }

    if (snap.pose.configured && snap.pose.fresh && attitude.observed_utc_ns > 0) {
      bool emitted = false;
      std::string sha, err;
      note(conditions_bridge_.MaybeRecordDetectorAttitude(attitude, options_.campaign_id, run_id,
                                                          emitted, sha, err));
    }
    if ((snap.pose.configured && snap.pose.fresh) || ring_pos.has_value()) {
      if (attitude.observed_utc_ns == 0) {
        attitude.observed_utc_ns =
            (ring_pos.has_value() && ring_pos->valid_from_utc_ns > 0)
                ? ring_pos->valid_from_utc_ns
                : pick_ts(0);
      }
      if (attitude.observed_utc_ns > 0) {
        const bool shock = snap.vibration_internal.configured && snap.vibration_internal.fresh &&
                           snap.vibration_internal.value.shock_detected;
        const auto ext = extrinsics_synth_.Synthesize(attitude, ring_pos);
        bool emitted = false;
        std::string sha, err;
        note(conditions_bridge_.MaybeRecordStationExtrinsics(ext, options_.campaign_id, run_id,
                                                             /*force_write=*/shock, emitted, sha,
                                                             err));
      }
    }

    // Reconciled rev >= 2 backfill fetched off-strand by the context poll thread.
    if (poller_) {
      for (const auto& bf : poller_->DrainBackfill()) {
        for (const auto& ci : bf.context_intervals) {
          std::string sha, err;
          note(conditions_bridge_.RecordContextInterval(ci, run_id, sha, err));
        }
        for (const auto& ri : bf.ring_intervals) {
          AttitudeInput att = attitude;
          if (att.observed_utc_ns == 0) att.observed_utc_ns = ri.valid_from_utc_ns;
          const auto ext = extrinsics_synth_.Synthesize(att, ri);
          bool emitted = false;
          std::string sha, err;
          note(conditions_bridge_.MaybeRecordStationExtrinsics(
              ext, options_.campaign_id, run_id, /*force_write=*/true, emitted, sha, err));
        }
      }
    }
    if (errors > 0U) {
      std::lock_guard<std::mutex> lk(bridge_mu_);
      bridge_write_errors_ += errors;
    }
  }

  asio::post(strand_, [this, snap]() { OnStationSnapshot(snap); });
}

void InstrumentCoordinator::PersistThresholdEpochState() {
  if (!conditions_bridge_.IsOpen() || threshold_epoch_id_ == 0U || lkg_threshold_file_.empty()) {
    return;
  }
  ThresholdEpochRecord rec{};
  rec.campaign_id = options_.campaign_id;
  rec.threshold_epoch_id = threshold_epoch_id_;
  rec.hardware_threshold_policy = ToString(config_.hardware_threshold_policy);
  rec.active_threshold_file = active_threshold_file_;
  rec.active_threshold_sha256 = active_threshold_sha256_;
  rec.lkg_threshold_file = lkg_threshold_file_;
  rec.lkg_threshold_sha256 = lkg_threshold_sha256_;
  rec.last_baseline_run_id = last_baseline_run_id_;
  rec.last_baseline_sha256 = last_baseline_sha256_;
  rec.has_baseline_stats = has_prev_baseline_stats_;
  rec.median_mean_adc = prev_baseline_median_mean_;
  rec.median_sigma_adc = prev_baseline_median_sigma_;
  rec.observed_utc_ns = NowUtcNs();
  std::string sha, err;
  (void)conditions_bridge_.RecordThresholdEpoch(rec, current_run_id_, sha, err);
}

void InstrumentCoordinator::HandleTeardownFromTransition(const StateTransitionRecord& rec) {
  const auto lc = fsm_.lifecycle();
  const bool manual_hold = (lc == CampaignLifecycleState::kManualHold);
  if (rec.active_exits_triggered > 0U && !manual_hold) {
    ++calib_job_gen_;
    calib_job_inflight_ = false;
    calib_capture_running_ = false;
    canary_running_ = false;
    StopDaqIfRunning();
  }
  if (rec.autonomous_exits_triggered > 0U && !manual_hold) {
    lease_timer_.cancel();
    ReleaseLeaseIfHeld();
  }
}

void InstrumentCoordinator::StopDaqIfRunning() {
  if (!daq_client_) {
    core_owns_active_daq_run_ = false;
    return;
  }
  auto st = daq_client_->GetStatus();
  if (!st.ok) {
    return;
  }
  const auto wait_settle = [&](std::uint32_t ms) {
    const auto dl = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
    while (st.ok && muon::instrument_core::IsDaqTransitionalState(st.state) &&
           std::chrono::steady_clock::now() < dl && !shutting_down_) {
      std::this_thread::sleep_for(std::chrono::milliseconds(25));
      st = daq_client_->GetStatus();
    }
  };
  wait_settle(3000U);
  if (st.state == "running" || st.state == "starting") {
    (void)daq_client_->Stop(lease_id_);
    st = daq_client_->GetStatus();
    wait_settle(3000U);
  }
  core_owns_active_daq_run_ = false;
}

void InstrumentCoordinator::ReleaseLeaseIfHeld() {
  if (!daq_client_ || !lease_held_) {
    lease_held_ = false;
    lease_id_.clear();
    return;
  }
  // When InstrumentCore is attached and still running, it shares the station DAQ lease
  // (instance_id) and releases all domain leases deterministically during Shutdown().
  if (!core_ || shutting_down_) {
    (void)daq_client_->ReleaseLease(lease_id_);
  }
  lease_held_ = false;
  lease_id_.clear();
}

bool InstrumentCoordinator::EnsureDaqReadyForConfigure() {
  if (!daq_client_) {
    return false;
  }
  auto st = daq_client_->GetStatus();
  if (!st.ok) {
    last_error_ = "DAQ unreachable: " + st.error;
    return false;
  }
  const auto dl = std::chrono::steady_clock::now() + std::chrono::milliseconds(5000);
  while (st.ok && muon::instrument_core::IsDaqTransitionalState(st.state) &&
         std::chrono::steady_clock::now() < dl && !shutting_down_) {
    std::this_thread::sleep_for(std::chrono::milliseconds(25));
    st = daq_client_->GetStatus();
  }
  if (muon::instrument_core::IsDaqTransitionalState(st.state)) {
    last_error_ = "DAQ transitional state '" + st.state + "' did not settle in time";
    return false;
  }
  if (st.state == "running" || st.state == "starting") {
    (void)daq_client_->Stop(lease_id_);
    st = daq_client_->GetStatus();
    const auto stop_dl = std::chrono::steady_clock::now() + std::chrono::milliseconds(3000);
    while (st.ok && muon::instrument_core::IsDaqTransitionalState(st.state) &&
           std::chrono::steady_clock::now() < stop_dl && !shutting_down_) {
      std::this_thread::sleep_for(std::chrono::milliseconds(25));
      st = daq_client_->GetStatus();
    }
  }
  core_owns_active_daq_run_ = false;
  if (st.state == "fault") {
    (void)daq_client_->Reset(lease_id_);
    st = daq_client_->GetStatus();
  }
  if (st.state == "disconnected") {
    const auto conn = daq_client_->Connect(lease_id_);
    if (!conn.ok) {
      last_error_ = "DAQ connect failed: " + conn.error;
      return false;
    }
  }
  return true;
}

bool InstrumentCoordinator::StartPhysicsWithThreshold(const std::string& threshold_file,
                                                      const std::string& threshold_sha256,
                                                      const std::string& run_type,
                                                      std::string& error_out) {
  if (!EnsureDaqReadyForConfigure()) {
    error_out = last_error_;
    return false;
  }
  DaqConfigureParams params{};
  params.work_mode = "cosmic";
  params.fired_strips = config_.trigger.fired_strips;
  params.trigger_layers = config_.trigger.trigger_layers;
  params.threshold_file = threshold_file;
  params.campaign_id = options_.campaign_id;
  params.run_type = run_type;
  params.trigger_threshold_config_sha256 = threshold_sha256;
  params.threshold_epoch_id =
      (run_type == "canary") ? (threshold_epoch_id_ + 1U) : threshold_epoch_id_;

  const auto cfg_res = daq_client_->Configure(params, lease_id_);
  if (!cfg_res.ok) {
    error_out = "DAQ configure(" + run_type + ") failed: " + cfg_res.error;
    return false;
  }
  const auto start_res = daq_client_->Start(lease_id_);
  if (!start_res.ok) {
    error_out = "DAQ start(" + run_type + ") failed: " + start_res.error;
    return false;
  }
  core_owns_active_daq_run_ = true;
  if (core_) {
    std::lock_guard<std::mutex> lk(bridge_mu_);
    // Core tracks run acquisition lifecycle in lockstep.
  }
  const auto run_man = daq_client_->GetCurrentRun();
  if (run_man.ok && !run_man.run_id.empty()) {
    current_run_id_ = run_man.run_id;
    std::lock_guard<std::mutex> lk(bridge_mu_);
    bridge_run_id_ = current_run_id_;
  }
  return true;
}

void InstrumentCoordinator::PollDqmAndContext(DqmStatusDto& dqm_out) {
  // Non-blocking: DQM and context are polled off-strand by StationPoller (ADR-018 P0-2).
  const StationSnapshot snap = poller_ ? poller_->Snapshot() : StationSnapshot{};
  if (snap.dqm.configured && snap.dqm.fresh) {
    dqm_out = snap.dqm.value;
    latest_rate_1s_hz_ = dqm_out.trigger_rate_1s_hz;
    latest_rate_10s_hz_ = dqm_out.trigger_rate_10s_hz;
  } else {
    dqm_out = DqmStatusDto{};
    dqm_out.ok = false;
    dqm_out.error =
        snap.dqm.configured ? ("dqm stale: " + snap.dqm.stale_reason) : "dqm not configured";
  }

  // Context noise/motion sync happens in OnStationSnapshot from fresh muon_regimed state. When
  // regimed is absent or stale, fall back cleanly to muon_dqm's intrinsic regime classification.
  const bool regimed_fresh = snap.context.configured && snap.context.fresh;
  if (!regimed_fresh && dqm_out.ok) {
    context_origin_tier_ = "muon_intrinsic";
    regime_label_ =
        (dqm_out.regime == AcousticRegime::kExcavating) ? "dqm_coherent_burst" : "quiet";
    if (dqm_out.regime == AcousticRegime::kExcavating &&
        fsm_.regime() == AcousticRegime::kQuiet) {
      const auto rec = fsm_.Handle(CampaignEvent::kRegimeExcavating);
      if (rec.accepted) {
        EmitEvent("muon.instrument.regime_changed",
                  "warning",
                  "Acoustic regime switched to EXCAVATING (DQM intrinsic fallback)",
                  Json{{"regime", "EXCAVATING"}, {"source", dqm_out.regime_source}}.dump());
      }
    } else if (dqm_out.regime == AcousticRegime::kQuiet &&
               fsm_.regime() == AcousticRegime::kExcavating) {
      const auto rec = fsm_.Handle(CampaignEvent::kRegimeQuiet);
      if (rec.accepted) {
        EmitEvent("muon.instrument.regime_changed",
                  "info",
                  "Acoustic regime returned to QUIET",
                  Json{{"regime", "QUIET"}, {"source", dqm_out.regime_source}}.dump());
      }
    }
  }

  if (dqm_out.ok) {
    FeedbackObservation fobs{};
    fobs.mono_now = std::chrono::steady_clock::now();
    fobs.trigger_rate_hz = dqm_out.trigger_rate_1s_hz;
    // baseline_sigma_scale_hz = 0.0 -> Poisson-derived scale inside FeedbackController (P2-3).
    fobs.baseline_sigma_scale_hz = 0.0;
    fobs.is_quiet_regime = (fsm_.regime() == AcousticRegime::kQuiet);
    fobs.hv_ramping = world_domains_.hv_ramping;
    latest_feedback_ = feedback_.Observe(fobs);
  }
}

}  // namespace muon::instrument
