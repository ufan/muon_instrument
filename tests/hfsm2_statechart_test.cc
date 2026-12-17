#include "muon/instrument_core/control_statechart.hh"
#include "muon/instrument/feedback_controller.hh"
#include "muon/instrument/safety_supervisor_service.hh"

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <thread>

#define EXPECT_TRUE(cond)                                                              \
  do {                                                                                 \
    if (!(cond)) {                                                                     \
      std::cerr << "FAIL [" << __FILE__ << ":" << __LINE__ << "]: " #cond << "\n";     \
      std::exit(1);                                                                    \
    }                                                                                  \
  } while (0)

int main() {
  using namespace muon::instrument;
  using namespace muon::instrument_core;

  // instrument:FR-001: 4-region orthogonal HFSM2 ControlStatechart & strict per-state edges.
  ControlStatechart fsm;
  {
    const auto s0 = fsm.Snapshot();
    EXPECT_TRUE(s0.authority == muon::v1::AUTHORITY_KIND_AUTONOMOUS);
    EXPECT_TRUE(s0.lifecycle == muon::v1::LIFECYCLE_STATE_IDLE);
    EXPECT_TRUE(s0.safety == muon::v1::SAFETY_STATE_NORMAL);
    EXPECT_TRUE(s0.context.noise_level == "quiet");
    EXPECT_TRUE(s0.context.motion_state == "stationary");
  }

  // Strict per-state edges: Idle cannot jump directly to Verifying, RollingBack, or Acquiring
  // without first entering Preparing (or adopting running DAQ via BeginPreparing).
  EXPECT_TRUE(!fsm.EnterVerifying("illegal_v", "should_fail"));
  EXPECT_TRUE(fsm.Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_IDLE);
  EXPECT_TRUE(!fsm.EnterRollingBack("illegal_rb", "should_fail"));
  EXPECT_TRUE(fsm.Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_IDLE);

  // Legal forward progression: Idle -> Preparing -> Calibrating -> Verifying -> Acquiring.
  EXPECT_TRUE(fsm.BeginPreparing("continuous_campaign", "start"));
  EXPECT_TRUE(fsm.Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_PREPARING);
  EXPECT_TRUE(fsm.EnterCalibrating("step_pedestal", "calib"));
  EXPECT_TRUE(fsm.Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_CALIBRATING);
  EXPECT_TRUE(fsm.EnterVerifying("step_canary", "canary"));
  EXPECT_TRUE(fsm.Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_VERIFYING);
  EXPECT_TRUE(fsm.EnterAcquiring("step_acq", "physics"));
  EXPECT_TRUE(fsm.Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_ACQUIRING);

  // Context region stays strictly orthogonal to Lifecycle & Authority!
  EXPECT_TRUE(fsm.UpdateContext(
      {"elevated_coherent", "moving", "excavating", "self", false, false, 12.0, 12.0}));
  EXPECT_TRUE(fsm.Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_ACQUIRING);
  EXPECT_TRUE(fsm.Snapshot().context.noise_level == "elevated_coherent");
  EXPECT_TRUE(fsm.Snapshot().context.motion_state == "moving");

  // Canary rollback path: Acquiring -> Calibrating -> Verifying -> RollingBack -> Acquiring.
  EXPECT_TRUE(fsm.EnterCalibrating("recal_0x0F", "drift"));
  EXPECT_TRUE(fsm.EnterVerifying("canary_recal", "verify"));
  EXPECT_TRUE(fsm.EnterRollingBack("rollback_lkg", "canary fail"));
  EXPECT_TRUE(fsm.Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_ROLLING_BACK);
  EXPECT_TRUE(fsm.EnterAcquiring("resume_lkg", "lkg restored"));
  EXPECT_TRUE(fsm.Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_ACQUIRING);

  // Pause & resume preserves paused_from across Operator/Context pause reasons.
  EXPECT_TRUE(fsm.AddPauseReason(muon::v1::PAUSE_REASON_MICROPHONICS, "excavating"));
  EXPECT_TRUE(fsm.Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_PAUSED);
  EXPECT_TRUE(fsm.RemovePauseReason(muon::v1::PAUSE_REASON_MICROPHONICS, "quiet"));
  EXPECT_TRUE(fsm.Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_ACQUIRING);

  // CSPRNG "auth-" token randomness, no-peer-steal preemption, and Maintenance escalation.
  const auto auth1 = fsm.RequestAuthority(
      muon::v1::AUTHORITY_KIND_OPERATOR, "op_alice", "operator", 30U, {}, false, "take control");
  EXPECT_TRUE(auth1.ok);
  EXPECT_TRUE(auth1.authority_token.rfind("auth-", 0U) == 0U);
  EXPECT_TRUE(auth1.authority_token.size() >= 37U);

  // Peer OPERATOR stealing WITHOUT valid token MUST fail (even with preempt_existing=true)!
  const auto steal = fsm.RequestAuthority(
      muon::v1::AUTHORITY_KIND_OPERATOR, "op_bob", "operator", 30U, {}, true, "peer steal");
  EXPECT_TRUE(!steal.ok && steal.status_code == 409);

  // MAINTENANCE escalating over OPERATOR with preempt_existing succeeds & invalidates op_alice token!
  const auto maint = fsm.RequestAuthority(
      muon::v1::AUTHORITY_KIND_MAINTENANCE, "eng_carol", "engineer", 30U, {"hv"}, true, "escalate");
  EXPECT_TRUE(maint.ok);
  EXPECT_TRUE(maint.authority_token != auth1.authority_token);
  EXPECT_TRUE(maint.authority_token.rfind("auth-", 0U) == 0U);
  EXPECT_TRUE(fsm.Snapshot().authority == muon::v1::AUTHORITY_KIND_MAINTENANCE);

  // >= 5 invalid tokens trigger 429 RATE_LIMITED throttle!
  for (int i = 0; i < 5; ++i) {
    const auto bad = fsm.RequestAuthority(
        muon::v1::AUTHORITY_KIND_OPERATOR, "op_bob", "operator", 30U, {}, true, "bad tok",
        "auth-0000000000000000000000000000000" + std::to_string(i));
    EXPECT_TRUE(!bad.ok && bad.status_code == 409);
  }
  const auto throttled = fsm.RequestAuthority(
      muon::v1::AUTHORITY_KIND_OPERATOR, "op_bob", "operator", 30U, {}, true, "throttled",
      "auth-11111111111111111111111111111111");
  EXPECT_TRUE(!throttled.ok && throttled.status_code == 429 &&
              throttled.code == muon::v1::ERROR_CODE_RATE_LIMITED);

  // Use a clean ControlStatechart for safety/fault recovery checks (unthrottled).
  ControlStatechart fsm_sf;
  EXPECT_TRUE(fsm_sf.BeginPreparing("continuous_campaign", "start"));
  EXPECT_TRUE(fsm_sf.EnterAcquiring("step_acq", "physics"));
  EXPECT_TRUE(fsm_sf.RaiseSafetyInterlock(true, true, "e_stop", {}, nullptr));
  EXPECT_TRUE(fsm_sf.Snapshot().safety == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN);
  EXPECT_TRUE(fsm_sf.Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_FAULT);
  // P0-2: SfSafeShutdown cannot exit via UpdateDegradedAndHazards without SafetyAck reset!
  fsm_sf.UpdateDegradedAndHazards({}, {}, {}, {});
  EXPECT_TRUE(fsm_sf.Snapshot().safety == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN);
  // P0-1: MAINTENANCE escalation requires ROLE_KIND_ENGINEER (fail-closed on operator/empty).
  EXPECT_TRUE(fsm_sf.RequestAuthority(muon::v1::AUTHORITY_KIND_MAINTENANCE, "op_x", "operator",
                                      30U, {"hv"}, true, "bad role")
                  .status_code == 403);
  EXPECT_TRUE(!fsm_sf.EnterAcquiring("illegal_exit", "must fail while faulted"));
  EXPECT_TRUE(!fsm_sf.ResetFault(false, "", "eng", "must ack safety first").ok);
  EXPECT_TRUE(fsm_sf.AcknowledgeSafety(false, "", "eng", "hazards cleared").ok);
  EXPECT_TRUE(fsm_sf.Snapshot().safety == muon::v1::SAFETY_STATE_NORMAL);
  EXPECT_TRUE(fsm_sf.Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_FAULT);
  EXPECT_TRUE(fsm_sf.ResetFault(false, "", "eng", "reset fault").ok);
  EXPECT_TRUE(fsm_sf.Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_IDLE);

  // P1-1: IDLE + INTERLOCKED must reject EnterCalibrating / Verifying / RollingBack / Acquiring.
  {
    ControlStatechart fsm_il;
    EXPECT_TRUE(fsm_il.RaiseSafetyInterlock(false, false, "interlock_in_idle", {}, nullptr));
    EXPECT_TRUE(fsm_il.Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_IDLE);
    EXPECT_TRUE(fsm_il.Snapshot().safety == muon::v1::SAFETY_STATE_INTERLOCKED);
    EXPECT_TRUE(!fsm_il.EnterCalibrating("s", "blocked"));
    EXPECT_TRUE(!fsm_il.EnterVerifying("s", "blocked"));
    EXPECT_TRUE(!fsm_il.EnterRollingBack("s", "blocked"));
    EXPECT_TRUE(!fsm_il.EnterAcquiring("s", "blocked"));
    EXPECT_TRUE(fsm_il.AcknowledgeSafety(false, "", "eng", "clear").ok);
    EXPECT_TRUE(fsm_il.Snapshot().safety == muon::v1::SAFETY_STATE_NORMAL);
  }

  // Standalone SafetySupervisorService tests (P2-4 pose:tilt_shifted -> degraded, P2-6 decoupled).
  {
    StationSnapshot snap{};
    snap.pose.configured = true;
    snap.pose.fresh = true;
    snap.pose.value.ok = true;
    snap.pose.value.tilt_shifted = true;
    const auto a = SafetySupervisorService::AssessHazards(snap);
    EXPECT_TRUE(a.hazards.empty());
    EXPECT_TRUE(a.degraded.size() == 1U && a.degraded[0] == "pose:tilt_shifted");

    // Non-bypassable condensation takes precedence over bypassable vibration shock.
    snap.env_internal.configured = true;
    snap.env_internal.fresh = true;
    snap.env_internal.value.temperature_c = 26.0;
    snap.env_internal.value.humidity_rh = 90.0;
    snap.env_internal.value.dewpoint_c = 25.0;
    snap.vibration_internal.configured = true;
    snap.vibration_internal.fresh = true;
    snap.vibration_internal.value.shock_detected = true;
    const auto a2 = SafetySupervisorService::AssessHazards(snap);
    const auto eff = SafetySupervisorService::SelectEffectiveHazard(
        a2, /*bypass_active=*/true, {"vibration_internal_acute_shock"});
    EXPECT_TRUE(eff.has_value());
    EXPECT_TRUE(eff->key == "env_internal_condensation_risk");
    EXPECT_TRUE(!eff->bypassable);

    // Claude P0-2: NaN env/gas telemetry fails closed as non-bypassable hazards, and blanket
    // "staleness" bypass never suppresses safety-critical required_env_internal_stale.
    StationSnapshot nan_snap{};
    nan_snap.env_internal.configured = true;
    nan_snap.env_internal.fresh = true;
    nan_snap.env_internal.value.temperature_c = std::numeric_limits<double>::quiet_NaN();
    const auto nan_a = SafetySupervisorService::AssessHazards(nan_snap);
    const auto nan_eff =
        SafetySupervisorService::SelectEffectiveHazard(nan_a, /*bypass_active=*/true, {"staleness"});
    EXPECT_TRUE(nan_eff.has_value());
    EXPECT_TRUE(nan_eff->key == "env_internal_sensor_nan");
    EXPECT_TRUE(!nan_eff->bypassable);

    StationSnapshot stale_env{};
    stale_env.env_internal.configured = true;
    stale_env.env_internal.required = true;
    stale_env.env_internal.fresh = false;
    stale_env.env_internal.stale_reason = "timeout";
    const auto se_a = SafetySupervisorService::AssessHazards(stale_env);
    const auto se_eff =
        SafetySupervisorService::SelectEffectiveHazard(se_a, /*bypass_active=*/true, {"staleness"});
    EXPECT_TRUE(se_eff.has_value());
    EXPECT_TRUE(se_eff->key == "required_env_internal_stale");
  }

  // Standalone FeedbackController Poisson sigma-scaling test (P2-3):
  // Underground low-rate station (~2 Hz) derives sigma ~ sqrt(2/10) = 0.447 Hz, so a +1.5 Hz
  // sustained drift triggers slow_drift_flagged cleanly (impossible with hardcoded 5 Hz sigma!).
  {
    FeedbackControlPolicy fpol{};
    fpol.settling_blank_seconds = 0U;
    fpol.slow_ewma_alpha = 0.25;
    fpol.cusum_slack_k = 0.5;
    fpol.cusum_threshold_h = 4.0;
    RateBandPolicy rpol{};
    FeedbackController fc(fpol, rpol);
    fc.ResetBaselineReference(2.0);

    auto t = std::chrono::steady_clock::now();
    FeedbackDecision last{};
    for (int i = 0; i < 12; ++i) {
      t += std::chrono::seconds(1);
      FeedbackObservation obs{};
      obs.mono_now = t;
      obs.trigger_rate_hz = 3.5;  // +1.5 Hz (~3.35 sigma at 2 Hz Poisson 10s scale)
      obs.baseline_sigma_scale_hz = 0.0;  // auto Poisson
      obs.is_quiet_regime = true;
      last = fc.Observe(obs);
    }
    EXPECT_TRUE(last.slow_drift_flagged);
    EXPECT_TRUE(fc.slow_drift_triggers() >= 1U);
  }

  std::cout << "instrument.hfsm2_statechart_test PASS (ControlStatechart + Safety + Feedback)\n";
  return 0;
}
