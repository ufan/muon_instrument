#include "muon/instrument/campaign_state_machine.hh"

// Mandatory Stage-2 HFSM2 Guardrail #3:
// Keep TRANSITION_HISTORY ON and STRUCTURE_REPORT OFF (no RTTI / no 5.5x bloat).
#define HFSM2_ENABLE_TRANSITION_HISTORY
#ifdef HFSM2_ENABLE_STRUCTURE_REPORT
#undef HFSM2_ENABLE_STRUCTURE_REPORT
#endif

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wunused-parameter"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <hfsm2/machine.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::instrument {

namespace {

struct CampaignContext {
  CampaignLifecycleState lifecycle{CampaignLifecycleState::kIdle};
  AcousticRegime regime{AcousticRegime::kQuiet};
  bool in_autonomous{false};
  bool in_active{false};
  std::uint64_t active_exit_count{0};
  std::uint64_t autonomous_exit_count{0};
  std::uint64_t transition_count{0};

  // Per-event tracking.
  bool handled{false};
  std::string summary{};
};

// Mandatory Stage-2 HFSM2 Guardrail #1: explicit reference ContextT<CampaignContext&>.
using Config = hfsm2::Config::ContextT<CampaignContext&>;
using M = hfsm2::MachineT<Config>;

// Region 1 (Lifecycle) states.
struct LifecycleRegion;
struct Idle;
struct ManualHold;
struct SafeFault;
struct Autonomous;
struct Bootstrap;
struct Active;
struct Calibrating;
struct CanaryVerify;
struct RunningPhysics;
struct PausedExcavating;
struct EmiBackoff;
struct RollbackPending;

// Region 2 (Regime) states (strictly orthogonal to Lifecycle).
struct RegimeRegion;
struct Quiet;
struct Excavating;

// clang-format off
using FSM = M::OrthogonalPeerRoot<
    M::Composite<LifecycleRegion,
        Idle,
        ManualHold,
        SafeFault,
        M::Composite<Autonomous,
            Bootstrap,
            M::Composite<Active,
                Calibrating,
                CanaryVerify,
                RunningPhysics,
                PausedExcavating,
                EmiBackoff,
                RollbackPending
            >
        >
    >,
    M::Composite<RegimeRegion,
        Quiet,
        Excavating
    >
>;
// clang-format on

// Mandatory Stage-2 HFSM2 Guardrail #2: compile-time validated transition helper.
template <typename TState, typename TControl>
void ChangeTo(TControl& control) {
  static_assert(FSM::stateId<TState>() != hfsm2::INVALID_STATE_ID,
                "Target state is not registered in CampaignStateMachine HFSM2 topology");
  control.template changeTo<TState>();
}

struct LifecycleRegion : FSM::State {
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kFatalFault && ctx.lifecycle != CampaignLifecycleState::kSafeFault) {
      ctx.handled = true;
      ctx.summary = "fatal_fault -> SafeFault";
      ChangeTo<SafeFault>(control);
    } else if (ev == CampaignEvent::kStopCampaign &&
               ctx.lifecycle != CampaignLifecycleState::kIdle) {
      ctx.handled = true;
      ctx.summary = "stop_campaign -> Idle";
      ChangeTo<Idle>(control);
    }
  }
};

struct Idle : FSM::State {
  void enter(Control& control) {
    control.context().lifecycle = CampaignLifecycleState::kIdle;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kStartAutonomous || ev == CampaignEvent::kResumeAutonomous) {
      ctx.handled = true;
      ctx.summary = "Idle -> Autonomous::Bootstrap";
      ChangeTo<Autonomous>(control);
    } else if (ev == CampaignEvent::kEnterManualHold) {
      ctx.handled = true;
      ctx.summary = "Idle -> ManualHold";
      ChangeTo<ManualHold>(control);
    }
  }
};

struct ManualHold : FSM::State {
  void enter(Control& control) {
    control.context().lifecycle = CampaignLifecycleState::kManualHold;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kResumeAutonomous || ev == CampaignEvent::kStartAutonomous) {
      ctx.handled = true;
      ctx.summary = "ManualHold -> Autonomous::Bootstrap";
      ChangeTo<Autonomous>(control);
    }
  }
};

struct SafeFault : FSM::State {
  void enter(Control& control) {
    control.context().lifecycle = CampaignLifecycleState::kSafeFault;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kResetFromFault) {
      ctx.handled = true;
      ctx.summary = "SafeFault -> Idle";
      ChangeTo<Idle>(control);
    } else if (ev == CampaignEvent::kEnterManualHold) {
      ctx.handled = true;
      ctx.summary = "SafeFault -> ManualHold";
      ChangeTo<ManualHold>(control);
    } else if (ev == CampaignEvent::kStartAutonomous || ev == CampaignEvent::kResumeAutonomous) {
      ctx.handled = true;
      ctx.summary = "SafeFault -> Autonomous::Bootstrap";
      ChangeTo<Autonomous>(control);
    }
  }
};

struct Autonomous : FSM::State {
  void enter(Control& control) {
    control.context().in_autonomous = true;
  }
  void exit(Control& control) {
    control.context().in_autonomous = false;
    ++control.context().autonomous_exit_count;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kEnterManualHold) {
      ctx.handled = true;
      ctx.summary = "Autonomous -> ManualHold (LCA exit tears down DAQ & lease)";
      ChangeTo<ManualHold>(control);
    }
  }
};

struct Bootstrap : FSM::State {
  void enter(Control& control) {
    control.context().lifecycle = CampaignLifecycleState::kBootstrap;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kBootstrapReady) {
      ctx.handled = true;
      ctx.summary = "Bootstrap -> Active::Calibrating";
      ChangeTo<Calibrating>(control);
    } else if (ev == CampaignEvent::kCanaryPassed) {
      // Used when startup_baseline=false and an active LKG exists.
      ctx.handled = true;
      ctx.summary = "Bootstrap -> Active::RunningPhysics";
      ChangeTo<RunningPhysics>(control);
    }
  }
};

struct Active : FSM::State {
  void enter(Control& control) {
    control.context().in_active = true;
  }
  void exit(Control& control) {
    control.context().in_active = false;
    ++control.context().active_exit_count;
  }
};

struct Calibrating : FSM::State {
  void enter(Control& control) {
    control.context().lifecycle = CampaignLifecycleState::kCalibrating;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kBaselineComplete) {
      ctx.handled = true;
      ctx.summary = "Calibrating -> CanaryVerify";
      ChangeTo<CanaryVerify>(control);
    } else if (ev == CampaignEvent::kCanaryPassed) {
      // Within drift deadband: skip canary and return directly to RunningPhysics.
      ctx.handled = true;
      ctx.summary = "Calibrating (within deadband) -> RunningPhysics";
      ChangeTo<RunningPhysics>(control);
    } else if (ev == CampaignEvent::kCanaryFailed) {
      ctx.handled = true;
      ctx.summary = "Calibrating failed -> RollbackPending";
      ChangeTo<RollbackPending>(control);
    }
  }
};

struct CanaryVerify : FSM::State {
  void enter(Control& control) {
    control.context().lifecycle = CampaignLifecycleState::kCanaryVerify;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kCanaryPassed) {
      ctx.handled = true;
      ctx.summary = "CanaryVerify PASS -> RunningPhysics";
      ChangeTo<RunningPhysics>(control);
    } else if (ev == CampaignEvent::kCanaryFailed) {
      ctx.handled = true;
      ctx.summary = "CanaryVerify FAIL -> RollbackPending";
      ChangeTo<RollbackPending>(control);
    }
  }
};

struct RunningPhysics : FSM::State {
  void enter(Control& control) {
    control.context().lifecycle = CampaignLifecycleState::kRunningPhysics;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kCalibrationDue) {
      ctx.handled = true;
      ctx.summary = "RunningPhysics -> Calibrating";
      ChangeTo<Calibrating>(control);
    } else if (ev == CampaignEvent::kEnterExcavatingBackoff) {
      ctx.handled = true;
      ctx.summary = "RunningPhysics -> PausedExcavating";
      ChangeTo<PausedExcavating>(control);
    } else if (ev == CampaignEvent::kEmiRunawayDetected) {
      ctx.handled = true;
      ctx.summary = "RunningPhysics -> EmiBackoff";
      ChangeTo<EmiBackoff>(control);
    } else if (ev == CampaignEvent::kBaselineComplete) {
      // Dual-profile or hot-strip overlay re-threshold enters canary verification.
      ctx.handled = true;
      ctx.summary = "RunningPhysics -> CanaryVerify";
      ChangeTo<CanaryVerify>(control);
    }
  }
};

struct PausedExcavating : FSM::State {
  void enter(Control& control) {
    control.context().lifecycle = CampaignLifecycleState::kPausedExcavating;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kExitExcavatingBackoff) {
      ctx.handled = true;
      ctx.summary = "PausedExcavating -> RunningPhysics";
      ChangeTo<RunningPhysics>(control);
    }
  }
};

struct EmiBackoff : FSM::State {
  void enter(Control& control) {
    control.context().lifecycle = CampaignLifecycleState::kEmiBackoff;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kEmiBackoffElapsed) {
      ctx.handled = true;
      ctx.summary = "EmiBackoff -> Calibrating";
      ChangeTo<Calibrating>(control);
    }
  }
};

struct RollbackPending : FSM::State {
  void enter(Control& control) {
    control.context().lifecycle = CampaignLifecycleState::kRollbackPending;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kRollbackComplete) {
      ctx.handled = true;
      ctx.summary = "RollbackPending -> RunningPhysics (LKG restored)";
      ChangeTo<RunningPhysics>(control);
    }
  }
};

// Region 2 (Regime): strictly orthogonal Quiet <-> Excavating.
struct RegimeRegion : FSM::State {};

struct Quiet : FSM::State {
  void enter(Control& control) {
    control.context().regime = AcousticRegime::kQuiet;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kRegimeExcavating) {
      ctx.handled = true;
      ctx.summary = "Regime: QUIET -> EXCAVATING";
      ChangeTo<Excavating>(control);
    }
  }
};

struct Excavating : FSM::State {
  void enter(Control& control) {
    control.context().regime = AcousticRegime::kExcavating;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kRegimeQuiet) {
      ctx.handled = true;
      ctx.summary = "Regime: EXCAVATING -> QUIET";
      ChangeTo<Quiet>(control);
    }
  }
};

}  // namespace

struct CampaignStateMachine::Impl {
  CampaignContext ctx{};
  FSM::Instance machine;

  Impl() : machine(ctx) {}
};

CampaignStateMachine::CampaignStateMachine() : impl_(std::make_unique<Impl>()) {}
CampaignStateMachine::~CampaignStateMachine() = default;

CampaignLifecycleState CampaignStateMachine::lifecycle() const noexcept {
  return impl_->ctx.lifecycle;
}

AcousticRegime CampaignStateMachine::regime() const noexcept {
  return impl_->ctx.regime;
}

bool CampaignStateMachine::is_autonomous() const noexcept {
  return impl_->ctx.in_autonomous;
}

bool CampaignStateMachine::is_active() const noexcept {
  return impl_->ctx.in_active;
}

std::uint64_t CampaignStateMachine::active_exit_count() const noexcept {
  return impl_->ctx.active_exit_count;
}

std::uint64_t CampaignStateMachine::autonomous_exit_count() const noexcept {
  return impl_->ctx.autonomous_exit_count;
}

std::uint64_t CampaignStateMachine::transition_count() const noexcept {
  return impl_->ctx.transition_count;
}

StateTransitionRecord CampaignStateMachine::Handle(CampaignEvent ev) {
  auto& ctx = impl_->ctx;
  StateTransitionRecord rec{};
  rec.previous_lifecycle = ctx.lifecycle;
  rec.previous_regime = ctx.regime;
  rec.event = ev;

  const std::uint64_t active_exits_before = ctx.active_exit_count;
  const std::uint64_t auto_exits_before = ctx.autonomous_exit_count;

  ctx.handled = false;
  ctx.summary.clear();

  impl_->machine.react(ev);
  impl_->machine.update();

  rec.next_lifecycle = ctx.lifecycle;
  rec.next_regime = ctx.regime;
  rec.accepted = ctx.handled;
  rec.active_exits_triggered = ctx.active_exit_count - active_exits_before;
  rec.autonomous_exits_triggered = ctx.autonomous_exit_count - auto_exits_before;
  rec.summary = ctx.summary;

  if (rec.accepted) {
    ++ctx.transition_count;
  }
  return rec;
}

std::string_view CampaignStateMachine::ToString(CampaignLifecycleState s) noexcept {
  switch (s) {
    case CampaignLifecycleState::kIdle: return "idle";
    case CampaignLifecycleState::kManualHold: return "manual_hold";
    case CampaignLifecycleState::kSafeFault: return "safe_fault";
    case CampaignLifecycleState::kBootstrap: return "bootstrap";
    case CampaignLifecycleState::kCalibrating: return "calibrating";
    case CampaignLifecycleState::kCanaryVerify: return "canary_verify";
    case CampaignLifecycleState::kRunningPhysics: return "running_physics";
    case CampaignLifecycleState::kPausedExcavating: return "paused_excavating";
    case CampaignLifecycleState::kEmiBackoff: return "emi_backoff";
    case CampaignLifecycleState::kRollbackPending: return "rollback_pending";
  }
  return "idle";
}

std::string_view CampaignStateMachine::ToString(AcousticRegime r) noexcept {
  switch (r) {
    case AcousticRegime::kQuiet: return "QUIET";
    case AcousticRegime::kExcavating: return "EXCAVATING";
  }
  return "QUIET";
}

std::string_view CampaignStateMachine::ToString(CampaignEvent e) noexcept {
  switch (e) {
    case CampaignEvent::kStartAutonomous: return "start_autonomous";
    case CampaignEvent::kStopCampaign: return "stop_campaign";
    case CampaignEvent::kEnterManualHold: return "enter_manual_hold";
    case CampaignEvent::kResumeAutonomous: return "resume_autonomous";
    case CampaignEvent::kBootstrapReady: return "bootstrap_ready";
    case CampaignEvent::kBaselineComplete: return "baseline_complete";
    case CampaignEvent::kCanaryPassed: return "canary_passed";
    case CampaignEvent::kCanaryFailed: return "canary_failed";
    case CampaignEvent::kRollbackComplete: return "rollback_complete";
    case CampaignEvent::kCalibrationDue: return "calibration_due";
    case CampaignEvent::kEnterExcavatingBackoff: return "enter_excavating_backoff";
    case CampaignEvent::kExitExcavatingBackoff: return "exit_excavating_backoff";
    case CampaignEvent::kEmiRunawayDetected: return "emi_runaway_detected";
    case CampaignEvent::kEmiBackoffElapsed: return "emi_backoff_elapsed";
    case CampaignEvent::kFatalFault: return "fatal_fault";
    case CampaignEvent::kResetFromFault: return "reset_from_fault";
    case CampaignEvent::kRegimeExcavating: return "regime_excavating";
    case CampaignEvent::kRegimeQuiet: return "regime_quiet";
  }
  return "unknown";
}

}  // namespace muon::instrument
