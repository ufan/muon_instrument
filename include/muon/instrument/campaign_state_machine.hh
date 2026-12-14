#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace muon::instrument {

enum class SafetySupervisorState {
  kNormal,
  kDegraded,
  kInterlocked,
  kSafeShutdown,
};

enum class CampaignLifecycleState {
  kIdle,
  kManualHold,
  kSafeFault,
  kBootstrap,
  kCalibrating,
  kCanaryVerify,
  kRunningPhysics,
  kPausedExcavating,
  kPausedMoving,
  kEmiBackoff,
  kRollbackPending,
};

enum class AcousticRegime {
  kQuiet,
  kExcavating,
};

enum class ContextNoiseLevel {
  kQuiet,
  kElevatedCoherent,
  kExtreme,
};

enum class ContextMotionState {
  kStationary,
  kMoving,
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
  kEnterMovingBackoff,
  kExitMovingBackoff,
  kEmiRunawayDetected,
  kEmiBackoffElapsed,
  kFatalFault,
  kResetFromFault,
  // Orthogonal OperationalContext events:
  kRegimeExcavating,
  kRegimeQuiet,
  kNoiseQuiet,
  kNoiseElevatedCoherent,
  kNoiseExtreme,
  kMotionStationary,
  kMotionMoving,
  // Orthogonal SafetySupervisor events (active 24/7 even in Idle and ManualHold):
  kSafetyNormal,
  kSafetyDegrade,
  kSafetyInterlock,
  kSafetyShutdown,
  kSafetyAckReset,
  kSafetyClearOnly,
};

struct StateTransitionRecord {
  SafetySupervisorState previous_safety{SafetySupervisorState::kNormal};
  SafetySupervisorState next_safety{SafetySupervisorState::kNormal};
  CampaignLifecycleState previous_lifecycle{CampaignLifecycleState::kIdle};
  CampaignLifecycleState next_lifecycle{CampaignLifecycleState::kIdle};
  AcousticRegime previous_regime{AcousticRegime::kQuiet};
  AcousticRegime next_regime{AcousticRegime::kQuiet};
  ContextNoiseLevel previous_noise{ContextNoiseLevel::kQuiet};
  ContextNoiseLevel next_noise{ContextNoiseLevel::kQuiet};
  ContextMotionState previous_motion{ContextMotionState::kStationary};
  ContextMotionState next_motion{ContextMotionState::kStationary};
  CampaignEvent event{CampaignEvent::kStopCampaign};
  bool accepted{false};
  std::uint64_t active_exits_triggered{0};
  std::uint64_t autonomous_exits_triggered{0};
  std::string summary{};
};

// 3-region orthogonal HFSM2 v2.12.1 statechart (instrument:FR-001, ADR-017, ADR-018):
//   Region 1 (SafetySupervisor): Normal | Degraded | Interlocked | SafeShutdown
//                                (runs 24/7 even when Lifecycle is Idle or ManualHold!)
//   Region 2 (Lifecycle):        Idle | ManualHold | SafeFault |
//     C<Autonomous, Bootstrap, C<Active, Calibrating, CanaryVerify,
//       RunningPhysics, PausedExcavating, PausedMoving, EmiBackoff, RollbackPending>>
//   Region 3 (OperationalContext): Orthogonal<NoiseRegion(Quiet | ElevatedCoherent | Extreme),
//                                             MotionRegion(Stationary | Moving)>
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

  [[nodiscard]] SafetySupervisorState safety() const noexcept;
  [[nodiscard]] CampaignLifecycleState lifecycle() const noexcept;
  [[nodiscard]] AcousticRegime regime() const noexcept;
  [[nodiscard]] ContextNoiseLevel noise_level() const noexcept;
  [[nodiscard]] ContextMotionState motion_state() const noexcept;
  [[nodiscard]] bool is_autonomous() const noexcept;
  [[nodiscard]] bool is_active() const noexcept;
  [[nodiscard]] bool is_safety_tripped() const noexcept;

  [[nodiscard]] std::uint64_t active_exit_count() const noexcept;
  [[nodiscard]] std::uint64_t autonomous_exit_count() const noexcept;
  [[nodiscard]] std::uint64_t transition_count() const noexcept;

  StateTransitionRecord Handle(CampaignEvent ev);

  [[nodiscard]] static std::string_view ToString(SafetySupervisorState s) noexcept;
  [[nodiscard]] static std::string_view ToString(CampaignLifecycleState s) noexcept;
  [[nodiscard]] static std::string_view ToString(AcousticRegime r) noexcept;
  [[nodiscard]] static std::string_view ToString(ContextNoiseLevel n) noexcept;
  [[nodiscard]] static std::string_view ToString(ContextMotionState m) noexcept;
  [[nodiscard]] static std::string_view ToString(CampaignEvent e) noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::instrument
