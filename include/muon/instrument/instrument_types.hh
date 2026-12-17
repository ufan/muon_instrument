#pragma once

#include <string_view>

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

[[nodiscard]] inline std::string_view ToString(SafetySupervisorState s) noexcept {
  switch (s) {
    case SafetySupervisorState::kNormal:
      return "normal";
    case SafetySupervisorState::kDegraded:
      return "degraded";
    case SafetySupervisorState::kInterlocked:
      return "interlocked";
    case SafetySupervisorState::kSafeShutdown:
      return "safe_shutdown";
  }
  return "normal";
}

[[nodiscard]] inline std::string_view ToString(CampaignLifecycleState s) noexcept {
  switch (s) {
    case CampaignLifecycleState::kIdle:
      return "idle";
    case CampaignLifecycleState::kManualHold:
      return "manual_hold";
    case CampaignLifecycleState::kSafeFault:
      return "safe_fault";
    case CampaignLifecycleState::kBootstrap:
      return "bootstrap";
    case CampaignLifecycleState::kCalibrating:
      return "calibrating";
    case CampaignLifecycleState::kCanaryVerify:
      return "canary_verify";
    case CampaignLifecycleState::kRunningPhysics:
      return "running_physics";
    case CampaignLifecycleState::kPausedExcavating:
      return "paused_excavating";
    case CampaignLifecycleState::kPausedMoving:
      return "paused_moving";
    case CampaignLifecycleState::kEmiBackoff:
      return "emi_backoff";
    case CampaignLifecycleState::kRollbackPending:
      return "rollback_pending";
  }
  return "idle";
}

[[nodiscard]] inline std::string_view ToString(AcousticRegime r) noexcept {
  switch (r) {
    case AcousticRegime::kQuiet:
      return "QUIET";
    case AcousticRegime::kExcavating:
      return "EXCAVATING";
  }
  return "QUIET";
}

[[nodiscard]] inline std::string_view ToString(ContextNoiseLevel n) noexcept {
  switch (n) {
    case ContextNoiseLevel::kQuiet:
      return "quiet";
    case ContextNoiseLevel::kElevatedCoherent:
      return "elevated_coherent";
    case ContextNoiseLevel::kExtreme:
      return "extreme";
  }
  return "quiet";
}

[[nodiscard]] inline std::string_view ToString(ContextMotionState m) noexcept {
  switch (m) {
    case ContextMotionState::kStationary:
      return "stationary";
    case ContextMotionState::kMoving:
      return "moving";
  }
  return "stationary";
}

}  // namespace muon::instrument
