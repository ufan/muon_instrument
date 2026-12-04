#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace muon::instrument {

enum class CampaignLifecycleState {
  kIdle,
  kManualHold,
  kSafeFault,
  kBootstrap,
  kCalibrating,
  kCanaryVerify,
  kRunningPhysics,
  kPausedExcavating,
  kEmiBackoff,
  kRollbackPending,
};

enum class AcousticRegime {
  kQuiet,
  kExcavating,
};

enum class CampaignEvent {
  kStartAutonomous,
  kStopCampaign,
  kEnterManualHold,
  kResumeAutonomous,
  kBootstrapReady,
  kBaselineComplete,
  kCanaryPassed,
  kCanaryFailed,
  kRollbackComplete,
  kCalibrationDue,
  kEnterExcavatingBackoff,
  kExitExcavatingBackoff,
  kEmiRunawayDetected,
  kEmiBackoffElapsed,
  kFatalFault,
  kResetFromFault,
  kRegimeExcavating,
  kRegimeQuiet,
};

struct StateTransitionRecord {
  CampaignLifecycleState previous_lifecycle{CampaignLifecycleState::kIdle};
  CampaignLifecycleState next_lifecycle{CampaignLifecycleState::kIdle};
  AcousticRegime previous_regime{AcousticRegime::kQuiet};
  AcousticRegime next_regime{AcousticRegime::kQuiet};
  CampaignEvent event{CampaignEvent::kStopCampaign};
  bool accepted{false};
  std::uint64_t active_exits_triggered{0};
  std::uint64_t autonomous_exits_triggered{0};
  std::string summary{};
};

// 2-region orthogonal HFSM2 v2.12.1 statechart (instrument:FR-001, ADR-017):
//   Region 1 (Lifecycle): Idle | ManualHold | SafeFault |
//     C<Autonomous, Bootstrap, C<Active, Calibrating, CanaryVerify,
//       RunningPhysics, PausedExcavating, EmiBackoff, RollbackPending>>
//   Region 2 (Regime):    Quiet <-> Excavating (strictly orthogonal to Region 1).
//
// Enforces all three Stage-2 HFSM2 guardrails:
//   1. hfsm2::Config::ContextT<CampaignContext&> (explicit reference, zero copy)
//   2. static_assert-checked ChangeTo<S>() transition helper
//   3. HFSM2_ENABLE_TRANSITION_HISTORY ON / HFSM2_ENABLE_STRUCTURE_REPORT OFF
class CampaignStateMachine {
 public:
  CampaignStateMachine();
  ~CampaignStateMachine();

  CampaignStateMachine(const CampaignStateMachine&) = delete;
  CampaignStateMachine& operator=(const CampaignStateMachine&) = delete;

  [[nodiscard]] CampaignLifecycleState lifecycle() const noexcept;
  [[nodiscard]] AcousticRegime regime() const noexcept;
  [[nodiscard]] bool is_autonomous() const noexcept;
  [[nodiscard]] bool is_active() const noexcept;

  [[nodiscard]] std::uint64_t active_exit_count() const noexcept;
  [[nodiscard]] std::uint64_t autonomous_exit_count() const noexcept;
  [[nodiscard]] std::uint64_t transition_count() const noexcept;

  StateTransitionRecord Handle(CampaignEvent ev);

  [[nodiscard]] static std::string_view ToString(CampaignLifecycleState s) noexcept;
  [[nodiscard]] static std::string_view ToString(AcousticRegime r) noexcept;
  [[nodiscard]] static std::string_view ToString(CampaignEvent e) noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::instrument
