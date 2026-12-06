#include "muon/instrument/campaign_state_machine.hh"
#include "muon/instrument/feedback_controller.hh"
#include "muon/instrument/safety_supervisor_service.hh"

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <limits>

#define EXPECT_TRUE(cond)                                                              \
  do {                                                                                 \
    if (!(cond)) {                                                                     \
      std::cerr << "FAIL [" << __FILE__ << ":" << __LINE__ << "]: " #cond << "\n";     \
      std::exit(1);                                                                    \
    }                                                                                  \
  } while (0)

int main() {
  using namespace muon::instrument;

  // instrument:FR-001: 3-region orthogonal HFSM2 v2.12.1 statechart & guaranteed LCA exit chains.
  CampaignStateMachine fsm;
  EXPECT_TRUE(fsm.safety() == SafetySupervisorState::kNormal);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kIdle);
  EXPECT_TRUE(fsm.regime() == AcousticRegime::kQuiet);
  EXPECT_TRUE(fsm.noise_level() == ContextNoiseLevel::kQuiet);
  EXPECT_TRUE(fsm.motion_state() == ContextMotionState::kStationary);
  EXPECT_TRUE(!fsm.is_autonomous());
  EXPECT_TRUE(!fsm.is_active());

  // Start autonomous -> Bootstrap -> Calibrating -> CanaryVerify -> RunningPhysics.
  auto r = fsm.Handle(CampaignEvent::kStartAutonomous);
  EXPECT_TRUE(r.accepted);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kBootstrap);
  EXPECT_TRUE(fsm.is_autonomous());
  EXPECT_TRUE(!fsm.is_active());

  r = fsm.Handle(CampaignEvent::kBootstrapReady);
  EXPECT_TRUE(r.accepted);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kCalibrating);
  EXPECT_TRUE(fsm.is_active());

  // Region 3 (OperationalContext: Noise x Motion) transitions stay strictly orthogonal to Lifecycle!
  r = fsm.Handle(CampaignEvent::kRegimeExcavating);
  EXPECT_TRUE(r.accepted);
  EXPECT_TRUE(fsm.regime() == AcousticRegime::kExcavating);
  EXPECT_TRUE(fsm.noise_level() == ContextNoiseLevel::kElevatedCoherent);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kCalibrating);
  EXPECT_TRUE(r.active_exits_triggered == 0U);
  EXPECT_TRUE(r.autonomous_exits_triggered == 0U);

  r = fsm.Handle(CampaignEvent::kMotionMoving);
  EXPECT_TRUE(r.accepted);
  EXPECT_TRUE(fsm.motion_state() == ContextMotionState::kMoving);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kCalibrating);

  r = fsm.Handle(CampaignEvent::kBaselineComplete);
  EXPECT_TRUE(r.accepted);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kCanaryVerify);
  EXPECT_TRUE(fsm.regime() == AcousticRegime::kExcavating);

  // Canary FAIL -> RollbackPending -> RunningPhysics.
  r = fsm.Handle(CampaignEvent::kCanaryFailed);
  EXPECT_TRUE(r.accepted);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kRollbackPending);
  r = fsm.Handle(CampaignEvent::kRollbackComplete);
  EXPECT_TRUE(r.accepted);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kRunningPhysics);

  // Exiting from deep Autonomous::Active::RunningPhysics to ManualHold triggers BOTH
  // Active::exit() AND Autonomous::exit() via HFSM2 LCA teardown!
  r = fsm.Handle(CampaignEvent::kEnterManualHold);
  EXPECT_TRUE(r.accepted);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kManualHold);
  EXPECT_TRUE(!fsm.is_autonomous());
  EXPECT_TRUE(!fsm.is_active());
  EXPECT_TRUE(r.active_exits_triggered == 1U);
  EXPECT_TRUE(r.autonomous_exits_triggered == 1U);
  EXPECT_TRUE(fsm.regime() == AcousticRegime::kExcavating);
  EXPECT_TRUE(fsm.motion_state() == ContextMotionState::kMoving);

  // Region 1 (SafetySupervisor) preempts even in ManualHold & blocks Autonomous until acked!
  r = fsm.Handle(CampaignEvent::kSafetyInterlock);
  EXPECT_TRUE(r.accepted);
  EXPECT_TRUE(fsm.safety() == SafetySupervisorState::kInterlocked);
  EXPECT_TRUE(fsm.is_safety_tripped());
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kManualHold);
  // Attempting ResumeAutonomous while interlocked MUST be rejected!
  EXPECT_TRUE(!fsm.Handle(CampaignEvent::kResumeAutonomous).accepted);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kManualHold);

  // Operator safety ack clears Interlocked -> Normal so Autonomous can resume!
  r = fsm.Handle(CampaignEvent::kSafetyAckReset);
  EXPECT_TRUE(r.accepted);
  EXPECT_TRUE(fsm.safety() == SafetySupervisorState::kNormal);
  EXPECT_TRUE(!fsm.is_safety_tripped());

  // Return to Quiet & Stationary while in ManualHold.
  EXPECT_TRUE(fsm.Handle(CampaignEvent::kRegimeQuiet).accepted);
  EXPECT_TRUE(fsm.Handle(CampaignEvent::kMotionStationary).accepted);
  EXPECT_TRUE(fsm.regime() == AcousticRegime::kQuiet);
  EXPECT_TRUE(fsm.motion_state() == ContextMotionState::kStationary);

  // Resume Autonomous -> Bootstrap -> Active -> SafetyShutdown preempts Autonomous -> SafeFault!
  EXPECT_TRUE(fsm.Handle(CampaignEvent::kResumeAutonomous).accepted);
  EXPECT_TRUE(fsm.Handle(CampaignEvent::kBootstrapReady).accepted);
  EXPECT_TRUE(fsm.Handle(CampaignEvent::kBaselineComplete).accepted);
  EXPECT_TRUE(fsm.Handle(CampaignEvent::kCanaryPassed).accepted);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kRunningPhysics);

  r = fsm.Handle(CampaignEvent::kSafetyShutdown);
  EXPECT_TRUE(r.accepted);
  EXPECT_TRUE(fsm.safety() == SafetySupervisorState::kSafeShutdown);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kSafeFault);
  EXPECT_TRUE(r.active_exits_triggered == 1U);
  EXPECT_TRUE(r.autonomous_exits_triggered == 1U);
  EXPECT_TRUE(fsm.active_exit_count() == 2U);
  EXPECT_TRUE(fsm.autonomous_exit_count() == 2U);

  EXPECT_TRUE(fsm.Handle(CampaignEvent::kSafetyAckReset).accepted);
  EXPECT_TRUE(fsm.safety() == SafetySupervisorState::kNormal);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kIdle);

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

  std::cout << "instrument.hfsm2_statechart_test PASS (transitions=" << fsm.transition_count()
            << ", active_exits=" << fsm.active_exit_count()
            << ", autonomous_exits=" << fsm.autonomous_exit_count() << ")\n";
  return 0;
}
