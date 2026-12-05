#include "muon/instrument/campaign_state_machine.hh"

#include <cstdlib>
#include <iostream>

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

  std::cout << "instrument.hfsm2_statechart_test PASS (transitions=" << fsm.transition_count()
            << ", active_exits=" << fsm.active_exit_count()
            << ", autonomous_exits=" << fsm.autonomous_exit_count() << ")\n";
  return 0;
}
