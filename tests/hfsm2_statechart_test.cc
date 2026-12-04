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

  // instrument:FR-001: Orthogonal HFSM2 v2.12.1 statechart & guaranteed LCA exit chains.
  CampaignStateMachine fsm;
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kIdle);
  EXPECT_TRUE(fsm.regime() == AcousticRegime::kQuiet);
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

  // Region 2 (Regime) transitions MUST stay strictly orthogonal to Region 1 (Lifecycle).
  r = fsm.Handle(CampaignEvent::kRegimeExcavating);
  EXPECT_TRUE(r.accepted);
  EXPECT_TRUE(fsm.regime() == AcousticRegime::kExcavating);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kCalibrating);
  EXPECT_TRUE(r.active_exits_triggered == 0U);
  EXPECT_TRUE(r.autonomous_exits_triggered == 0U);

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

  // Exiting from deep Autonomous::Active::RunningPhysics to ManualHold MUST trigger BOTH
  // Active::exit() AND Autonomous::exit() via HFSM2 LCA teardown!
  r = fsm.Handle(CampaignEvent::kEnterManualHold);
  EXPECT_TRUE(r.accepted);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kManualHold);
  EXPECT_TRUE(!fsm.is_autonomous());
  EXPECT_TRUE(!fsm.is_active());
  EXPECT_TRUE(r.active_exits_triggered == 1U);
  EXPECT_TRUE(r.autonomous_exits_triggered == 1U);
  // Orthogonal regime remains EXCAVATING across lifecycle change!
  EXPECT_TRUE(fsm.regime() == AcousticRegime::kExcavating);

  // Return to Quiet while in ManualHold.
  r = fsm.Handle(CampaignEvent::kRegimeQuiet);
  EXPECT_TRUE(r.accepted);
  EXPECT_TRUE(fsm.regime() == AcousticRegime::kQuiet);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kManualHold);

  // Resume Autonomous -> Bootstrap -> Active -> FatalFault triggers both exits too!
  EXPECT_TRUE(fsm.Handle(CampaignEvent::kResumeAutonomous).accepted);
  EXPECT_TRUE(fsm.Handle(CampaignEvent::kBootstrapReady).accepted);
  EXPECT_TRUE(fsm.Handle(CampaignEvent::kBaselineComplete).accepted);
  EXPECT_TRUE(fsm.Handle(CampaignEvent::kCanaryPassed).accepted);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kRunningPhysics);

  r = fsm.Handle(CampaignEvent::kFatalFault);
  EXPECT_TRUE(r.accepted);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kSafeFault);
  EXPECT_TRUE(r.active_exits_triggered == 1U);
  EXPECT_TRUE(r.autonomous_exits_triggered == 1U);
  EXPECT_TRUE(fsm.active_exit_count() == 2U);
  EXPECT_TRUE(fsm.autonomous_exit_count() == 2U);

  EXPECT_TRUE(fsm.Handle(CampaignEvent::kResetFromFault).accepted);
  EXPECT_TRUE(fsm.lifecycle() == CampaignLifecycleState::kIdle);

  std::cout << "instrument.hfsm2_statechart_test PASS (transitions=" << fsm.transition_count()
            << ", active_exits=" << fsm.active_exit_count()
            << ", autonomous_exits=" << fsm.autonomous_exit_count() << ")\n";
  return 0;
}
