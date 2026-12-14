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
  SafetySupervisorState safety{SafetySupervisorState::kNormal};
  CampaignLifecycleState lifecycle{CampaignLifecycleState::kIdle};
  ContextNoiseLevel noise{ContextNoiseLevel::kQuiet};
  ContextMotionState motion{ContextMotionState::kStationary};
  bool in_autonomous{false};
  bool in_active{false};
  std::uint64_t active_exit_count{0};
  std::uint64_t autonomous_exit_count{0};
  std::uint64_t transition_count{0};

  // Per-event tracking.
  bool handled{false};
  std::string summary{};

  [[nodiscard]] AcousticRegime derived_regime() const noexcept {
    return (noise == ContextNoiseLevel::kQuiet) ? AcousticRegime::kQuiet
                                                : AcousticRegime::kExcavating;
  }
};

// Mandatory Stage-2 HFSM2 Guardrail #1: explicit reference ContextT<CampaignContext&>.
using Config = hfsm2::Config::ContextT<CampaignContext&>;
using M = hfsm2::MachineT<Config>;

// Region 1: SafetySupervisor (active 24/7 across Idle, ManualHold, and Autonomous).
struct SafetyRegion;
struct SafetyNormal;
struct SafetyDegraded;
struct SafetyInterlocked;
struct SafetySafeShutdown;

// Region 2: CampaignLifecycle.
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
struct PausedMoving;
struct EmiBackoff;
struct RollbackPending;

// Region 3: OperationalContext (Orthogonal Noise x Motion).
struct OperationalContextRegion;
struct NoiseRegion;
struct NoiseQuiet;
struct NoiseElevatedCoherent;
struct NoiseExtreme;
struct MotionRegion;
struct MotionStationary;
struct MotionMoving;

// clang-format off
using FSM = M::OrthogonalPeerRoot<
    M::Composite<SafetyRegion,
        SafetyNormal,
        SafetyDegraded,
        SafetyInterlocked,
        SafetySafeShutdown
    >,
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
                PausedMoving,
                EmiBackoff,
                RollbackPending
            >
        >
    >,
    M::Orthogonal<OperationalContextRegion,
        M::Composite<NoiseRegion,
            NoiseQuiet,
            NoiseElevatedCoherent,
            NoiseExtreme
        >,
        M::Composite<MotionRegion,
            MotionStationary,
            MotionMoving
        >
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

void AppendSummary(CampaignContext& ctx, const char* msg) {
  if (!ctx.summary.empty()) {
    ctx.summary += "; ";
  }
  ctx.summary += msg;
}

// ---------------- Region 1: SafetySupervisor ----------------

struct SafetyRegion : FSM::State {
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kSafetyShutdown &&
        ctx.safety != SafetySupervisorState::kSafeShutdown) {
      ctx.handled = true;
      AppendSummary(ctx, "Safety -> SafeShutdown");
      ChangeTo<SafetySafeShutdown>(control);
    } else if (ev == CampaignEvent::kSafetyInterlock &&
               ctx.safety != SafetySupervisorState::kSafeShutdown &&
               ctx.safety != SafetySupervisorState::kInterlocked) {
      ctx.handled = true;
      AppendSummary(ctx, "Safety -> Interlocked");
      ChangeTo<SafetyInterlocked>(control);
    }
  }
};

struct SafetyNormal : FSM::State {
  void enter(Control& control) {
    control.context().safety = SafetySupervisorState::kNormal;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kSafetyDegrade) {
      ctx.handled = true;
      AppendSummary(ctx, "Safety: Normal -> Degraded");
      ChangeTo<SafetyDegraded>(control);
    }
  }
};

struct SafetyDegraded : FSM::State {
  void enter(Control& control) {
    control.context().safety = SafetySupervisorState::kDegraded;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kSafetyNormal || ev == CampaignEvent::kSafetyAckReset ||
        ev == CampaignEvent::kSafetyClearOnly) {
      ctx.handled = true;
      AppendSummary(ctx, "Safety: Degraded -> Normal");
      ChangeTo<SafetyNormal>(control);
    }
  }
};

struct SafetyInterlocked : FSM::State {
  void enter(Control& control) {
    control.context().safety = SafetySupervisorState::kInterlocked;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kSafetyAckReset || ev == CampaignEvent::kSafetyClearOnly) {
      ctx.handled = true;
      AppendSummary(ctx, "Safety: Interlocked -> Normal (operator ack)");
      ChangeTo<SafetyNormal>(control);
    }
  }
};

struct SafetySafeShutdown : FSM::State {
  void enter(Control& control) {
    control.context().safety = SafetySupervisorState::kSafeShutdown;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kSafetyAckReset || ev == CampaignEvent::kSafetyClearOnly) {
      ctx.handled = true;
      AppendSummary(ctx, "Safety: SafeShutdown -> Normal (operator ack)");
      ChangeTo<SafetyNormal>(control);
    }
  }
};

// ---------------- Region 2: CampaignLifecycle ----------------

struct LifecycleRegion : FSM::State {
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kFatalFault && ctx.lifecycle != CampaignLifecycleState::kSafeFault) {
      ctx.handled = true;
      AppendSummary(ctx, "fatal_fault -> SafeFault");
      ChangeTo<SafeFault>(control);
    } else if ((ev == CampaignEvent::kSafetyInterlock || ev == CampaignEvent::kSafetyShutdown) &&
               ctx.in_autonomous) {
      // Safety preemption tears down Autonomous::Active via LCA exit!
      // Note: if operator is in ManualHold, lifecycle stays ManualHold while SafetyRegion enters
      // Interlocked/SafeShutdown so downward safety preemption still fires 24/7!
      ctx.handled = true;
      AppendSummary(ctx, "safety_preemption -> SafeFault");
      ChangeTo<SafeFault>(control);
    } else if (ev == CampaignEvent::kStopCampaign &&
               ctx.lifecycle != CampaignLifecycleState::kIdle) {
      ctx.handled = true;
      AppendSummary(ctx, "stop_campaign -> Idle");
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
      if (ctx.safety == SafetySupervisorState::kInterlocked ||
          ctx.safety == SafetySupervisorState::kSafeShutdown) {
        return;  // Blocked while hardware safety interlock is latched!
      }
      ctx.handled = true;
      AppendSummary(ctx, "Idle -> Autonomous::Bootstrap");
      ChangeTo<Autonomous>(control);
    } else if (ev == CampaignEvent::kEnterManualHold) {
      ctx.handled = true;
      AppendSummary(ctx, "Idle -> ManualHold");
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
      if (ctx.safety == SafetySupervisorState::kInterlocked ||
          ctx.safety == SafetySupervisorState::kSafeShutdown) {
        return;  // Blocked while hardware safety interlock is latched!
      }
      ctx.handled = true;
      AppendSummary(ctx, "ManualHold -> Autonomous::Bootstrap");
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
    if (ev == CampaignEvent::kResetFromFault || ev == CampaignEvent::kSafetyAckReset) {
      ctx.handled = true;
      AppendSummary(ctx, "SafeFault -> Idle");
      ChangeTo<Idle>(control);
    } else if (ev == CampaignEvent::kEnterManualHold) {
      ctx.handled = true;
      AppendSummary(ctx, "SafeFault -> ManualHold");
      ChangeTo<ManualHold>(control);
    } else if (ev == CampaignEvent::kStartAutonomous || ev == CampaignEvent::kResumeAutonomous) {
      if (ctx.safety == SafetySupervisorState::kInterlocked ||
          ctx.safety == SafetySupervisorState::kSafeShutdown) {
        return;
      }
      ctx.handled = true;
      AppendSummary(ctx, "SafeFault -> Autonomous::Bootstrap");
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
      AppendSummary(ctx, "Autonomous -> ManualHold (LCA exit tears down DAQ & lease)");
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
      AppendSummary(ctx, "Bootstrap -> Active::Calibrating");
      ChangeTo<Calibrating>(control);
    } else if (ev == CampaignEvent::kCanaryPassed) {
      ctx.handled = true;
      AppendSummary(ctx, "Bootstrap -> Active::RunningPhysics");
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
      AppendSummary(ctx, "Calibrating -> CanaryVerify");
      ChangeTo<CanaryVerify>(control);
    } else if (ev == CampaignEvent::kCanaryPassed) {
      ctx.handled = true;
      AppendSummary(ctx, "Calibrating (frozen/within deadband) -> RunningPhysics");
      ChangeTo<RunningPhysics>(control);
    } else if (ev == CampaignEvent::kCanaryFailed) {
      ctx.handled = true;
      AppendSummary(ctx, "Calibrating failed -> RollbackPending");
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
      AppendSummary(ctx, "CanaryVerify PASS -> RunningPhysics");
      ChangeTo<RunningPhysics>(control);
    } else if (ev == CampaignEvent::kCanaryFailed) {
      ctx.handled = true;
      AppendSummary(ctx, "CanaryVerify FAIL -> RollbackPending");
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
      AppendSummary(ctx, "RunningPhysics -> Calibrating");
      ChangeTo<Calibrating>(control);
    } else if (ev == CampaignEvent::kEnterExcavatingBackoff) {
      ctx.handled = true;
      AppendSummary(ctx, "RunningPhysics -> PausedExcavating");
      ChangeTo<PausedExcavating>(control);
    } else if (ev == CampaignEvent::kEnterMovingBackoff) {
      ctx.handled = true;
      AppendSummary(ctx, "RunningPhysics -> PausedMoving");
      ChangeTo<PausedMoving>(control);
    } else if (ev == CampaignEvent::kEmiRunawayDetected) {
      ctx.handled = true;
      AppendSummary(ctx, "RunningPhysics -> EmiBackoff");
      ChangeTo<EmiBackoff>(control);
    } else if (ev == CampaignEvent::kBaselineComplete) {
      ctx.handled = true;
      AppendSummary(ctx, "RunningPhysics -> CanaryVerify");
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
      AppendSummary(ctx, "PausedExcavating -> RunningPhysics");
      ChangeTo<RunningPhysics>(control);
    }
  }
};

struct PausedMoving : FSM::State {
  void enter(Control& control) {
    control.context().lifecycle = CampaignLifecycleState::kPausedMoving;
  }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kExitMovingBackoff) {
      ctx.handled = true;
      AppendSummary(ctx, "PausedMoving -> RunningPhysics");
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
      AppendSummary(ctx, "EmiBackoff -> Calibrating");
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
      AppendSummary(ctx, "RollbackPending -> RunningPhysics (LKG restored)");
      ChangeTo<RunningPhysics>(control);
    }
  }
};

// ---------------- Region 3: OperationalContext (Noise x Motion) ----------------

struct OperationalContextRegion : FSM::State {};

struct NoiseRegion : FSM::State {
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if ((ev == CampaignEvent::kRegimeQuiet || ev == CampaignEvent::kNoiseQuiet) &&
        ctx.noise != ContextNoiseLevel::kQuiet) {
      ctx.handled = true;
      AppendSummary(ctx, "Context.Noise -> quiet");
      ChangeTo<NoiseQuiet>(control);
    } else if ((ev == CampaignEvent::kRegimeExcavating ||
                ev == CampaignEvent::kNoiseElevatedCoherent) &&
               ctx.noise != ContextNoiseLevel::kElevatedCoherent) {
      ctx.handled = true;
      AppendSummary(ctx, "Context.Noise -> elevated_coherent");
      ChangeTo<NoiseElevatedCoherent>(control);
    } else if (ev == CampaignEvent::kNoiseExtreme &&
               ctx.noise != ContextNoiseLevel::kExtreme) {
      ctx.handled = true;
      AppendSummary(ctx, "Context.Noise -> extreme");
      ChangeTo<NoiseExtreme>(control);
    }
  }
};

struct NoiseQuiet : FSM::State {
  void enter(Control& control) { control.context().noise = ContextNoiseLevel::kQuiet; }
};

struct NoiseElevatedCoherent : FSM::State {
  void enter(Control& control) {
    control.context().noise = ContextNoiseLevel::kElevatedCoherent;
  }
};

struct NoiseExtreme : FSM::State {
  void enter(Control& control) { control.context().noise = ContextNoiseLevel::kExtreme; }
};

struct MotionRegion : FSM::State {};

struct MotionStationary : FSM::State {
  void enter(Control& control) { control.context().motion = ContextMotionState::kStationary; }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kMotionMoving) {
      ctx.handled = true;
      AppendSummary(ctx, "Context.Motion: stationary -> moving");
      ChangeTo<MotionMoving>(control);
    }
  }
};

struct MotionMoving : FSM::State {
  void enter(Control& control) { control.context().motion = ContextMotionState::kMoving; }
  void react(const CampaignEvent& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev == CampaignEvent::kMotionStationary) {
      ctx.handled = true;
      AppendSummary(ctx, "Context.Motion: moving -> stationary");
      ChangeTo<MotionStationary>(control);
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

SafetySupervisorState CampaignStateMachine::safety() const noexcept {
  return impl_->ctx.safety;
}

CampaignLifecycleState CampaignStateMachine::lifecycle() const noexcept {
  return impl_->ctx.lifecycle;
}

AcousticRegime CampaignStateMachine::regime() const noexcept {
  return impl_->ctx.derived_regime();
}

ContextNoiseLevel CampaignStateMachine::noise_level() const noexcept {
  return impl_->ctx.noise;
}

ContextMotionState CampaignStateMachine::motion_state() const noexcept {
  return impl_->ctx.motion;
}

bool CampaignStateMachine::is_autonomous() const noexcept {
  return impl_->ctx.in_autonomous;
}

bool CampaignStateMachine::is_active() const noexcept {
  return impl_->ctx.in_active;
}

bool CampaignStateMachine::is_safety_tripped() const noexcept {
  return impl_->ctx.safety == SafetySupervisorState::kInterlocked ||
         impl_->ctx.safety == SafetySupervisorState::kSafeShutdown;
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
  rec.previous_safety = ctx.safety;
  rec.previous_lifecycle = ctx.lifecycle;
  rec.previous_regime = ctx.derived_regime();
  rec.previous_noise = ctx.noise;
  rec.previous_motion = ctx.motion;
  rec.event = ev;

  const std::uint64_t active_exits_before = ctx.active_exit_count;
  const std::uint64_t auto_exits_before = ctx.autonomous_exit_count;

  ctx.handled = false;
  ctx.summary.clear();

  impl_->machine.react(ev);
  impl_->machine.update();

  rec.next_safety = ctx.safety;
  rec.next_lifecycle = ctx.lifecycle;
  rec.next_regime = ctx.derived_regime();
  rec.next_noise = ctx.noise;
  rec.next_motion = ctx.motion;
  rec.accepted = ctx.handled;
  rec.active_exits_triggered = ctx.active_exit_count - active_exits_before;
  rec.autonomous_exits_triggered = ctx.autonomous_exit_count - auto_exits_before;
  rec.summary = ctx.summary;

  if (rec.accepted) {
    ++ctx.transition_count;
  }
  return rec;
}

std::string_view CampaignStateMachine::ToString(SafetySupervisorState s) noexcept {
  switch (s) {
    case SafetySupervisorState::kNormal: return "normal";
    case SafetySupervisorState::kDegraded: return "degraded";
    case SafetySupervisorState::kInterlocked: return "interlocked";
    case SafetySupervisorState::kSafeShutdown: return "safe_shutdown";
  }
  return "normal";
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
    case CampaignLifecycleState::kPausedMoving: return "paused_moving";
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

std::string_view CampaignStateMachine::ToString(ContextNoiseLevel n) noexcept {
  switch (n) {
    case ContextNoiseLevel::kQuiet: return "quiet";
    case ContextNoiseLevel::kElevatedCoherent: return "elevated_coherent";
    case ContextNoiseLevel::kExtreme: return "extreme";
  }
  return "quiet";
}

std::string_view CampaignStateMachine::ToString(ContextMotionState m) noexcept {
  switch (m) {
    case ContextMotionState::kStationary: return "stationary";
    case ContextMotionState::kMoving: return "moving";
  }
  return "stationary";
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
    case CampaignEvent::kEnterMovingBackoff: return "enter_moving_backoff";
    case CampaignEvent::kExitMovingBackoff: return "exit_moving_backoff";
    case CampaignEvent::kEmiRunawayDetected: return "emi_runaway_detected";
    case CampaignEvent::kEmiBackoffElapsed: return "emi_backoff_elapsed";
    case CampaignEvent::kFatalFault: return "fatal_fault";
    case CampaignEvent::kResetFromFault: return "reset_from_fault";
    case CampaignEvent::kRegimeExcavating: return "regime_excavating";
    case CampaignEvent::kRegimeQuiet: return "regime_quiet";
    case CampaignEvent::kNoiseQuiet: return "noise_quiet";
    case CampaignEvent::kNoiseElevatedCoherent: return "noise_elevated_coherent";
    case CampaignEvent::kNoiseExtreme: return "noise_extreme";
    case CampaignEvent::kMotionStationary: return "motion_stationary";
    case CampaignEvent::kMotionMoving: return "motion_moving";
    case CampaignEvent::kSafetyNormal: return "safety_normal";
    case CampaignEvent::kSafetyDegrade: return "safety_degrade";
    case CampaignEvent::kSafetyInterlock: return "safety_interlock";
    case CampaignEvent::kSafetyShutdown: return "safety_shutdown";
    case CampaignEvent::kSafetyAckReset: return "safety_ack_reset";
    case CampaignEvent::kSafetyClearOnly: return "safety_clear_only";
  }
  return "unknown";
}

}  // namespace muon::instrument
