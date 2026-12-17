#include "muon/instrument_core/control_statechart.hh"

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <mutex>
#include <random>
#include <set>
#include <sstream>
#include <utility>

#if defined(__linux__)
#include <sys/random.h>
#endif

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

namespace muon::instrument_core {

namespace {

using namespace hfsm2;

struct FsmContext {
  StatechartSnapshot snapshot{};
  std::set<muon::v1::PauseReason> pause_set{};
  muon::v1::LifecycleState paused_from{muon::v1::LIFECYCLE_STATE_ACQUIRING};
  std::uint32_t failed_token_attempts{0};
  std::chrono::steady_clock::time_point throttle_until{};
};

using Config = hfsm2::Config::ContextT<FsmContext&>;
using M = hfsm2::MachineT<Config>;

// Events dispatched into the 4 orthogonal regions.
struct EvAuthAutonomous {
  std::string principal{"autonomous"};
  std::string role{"service"};
};
struct EvAuthExplicit {
  muon::v1::AuthorityKind kind{muon::v1::AUTHORITY_KIND_OPERATOR};
  std::string principal{};
  std::string role{};
  std::string token{};
  std::uint32_t ttl_seconds{0};
  std::vector<std::string> scopes{};
  std::string reason{};
};

struct EvLcPrepare {
  std::string recipe_id{};
};
struct EvLcCalibrate {
  std::string step_id{};
};
struct EvLcVerify {
  std::string step_id{};
};
struct EvLcRollback {
  std::string step_id{};
};
struct EvLcAcquire {
  std::string step_id{};
};
struct EvLcPause {};
struct EvLcResume {};
struct EvLcIdle {};
struct EvLcResetFault {};
struct EvLcFault {
  muon::v1::FaultCause cause{muon::v1::FAULT_CAUSE_DOMAIN_FAULT};
  std::string detail{};
  bool requires_safety_ack{false};
};

struct EvSfNormal {};
struct EvSfDegraded {};
struct EvSfBypassed {};
struct EvSfInterlocked {
  bool hard_shutdown{false};
};
struct EvSfAckReset {
  bool degraded{false};
  bool bypassed{false};
};

struct EvCtxNoise {
  std::string noise_level{"quiet"};
};
struct EvCtxMotion {
  std::string motion_state{"stationary"};
};

// Forward region heads & states
struct AuthRegion;
struct AuthAutonomous;
struct AuthOperator;
struct AuthMaintenance;
struct AuthExternal;
struct AuthBreakGlass;

struct LcRegion;
struct LcIdle;
struct LcPreparing;
struct LcCalibrating;
struct LcVerifying;
struct LcRollingBack;
struct LcAcquiring;
struct LcPaused;
struct LcFault;

struct SfRegion;
struct SfNormal;
struct SfDegraded;
struct SfBypassed;
struct SfInterlocked;
struct SfSafeShutdown;

struct CtxRegion;
struct CtxNoiseRegion;
struct CtxQuiet;
struct CtxElevated;
struct CtxExtreme;
struct CtxMotionRegion;
struct CtxStationary;
struct CtxMoving;

using FSM = M::OrthogonalPeerRoot<
    M::Composite<AuthRegion, AuthAutonomous, AuthOperator, AuthMaintenance, AuthExternal, AuthBreakGlass>,
    M::Composite<LcRegion, LcIdle, LcPreparing, LcCalibrating, LcVerifying, LcRollingBack, LcAcquiring, LcPaused, LcFault>,
    M::Composite<SfRegion, SfNormal, SfDegraded, SfBypassed, SfInterlocked, SfSafeShutdown>,
    M::Orthogonal<CtxRegion,
                  M::Composite<CtxNoiseRegion, CtxQuiet, CtxElevated, CtxExtreme>,
                  M::Composite<CtxMotionRegion, CtxStationary, CtxMoving>>>;

struct AuthRegion : FSM::State {};
struct LcRegion : FSM::State {};
struct SfRegion : FSM::State {};
struct CtxRegion : FSM::State {};
struct CtxNoiseRegion : FSM::State {};
struct CtxMotionRegion : FSM::State {};

// ---------------- Region 1: Authority ----------------
struct AuthBase : FSM::State {
  using FSM::State::react;

  void react(const EvAuthAutonomous& ev, EventControl& control) {
    auto& s = control.context().snapshot;
    s.authority = muon::v1::AUTHORITY_KIND_AUTONOMOUS;
    s.authority_detail.kind = muon::v1::AUTHORITY_KIND_AUTONOMOUS;
    s.authority_detail.principal = ev.principal;
    s.authority_detail.role = ev.role;
    s.authority_detail.authority_token.clear();
    s.authority_detail.scopes.clear();
    s.authority_detail.ttl_seconds = 0;
    s.authority_detail.auto_revert_enabled = false;
    s.authority_detail.since_utc_ns = NowUtcNs();
    s.authority_detail.expires_utc_ns = 0;
    s.authority_detail.acquired_mono = std::chrono::steady_clock::now();
    s.authority_detail.expires_mono = {};
    ++s.authority_detail.generation;
    control.changeTo<AuthAutonomous>();
  }

  void react(const EvAuthExplicit& ev, EventControl& control) {
    auto& s = control.context().snapshot;
    const auto now_mono = std::chrono::steady_clock::now();
    const auto now_utc = NowUtcNs();
    s.authority = ev.kind;
    s.authority_detail.kind = ev.kind;
    s.authority_detail.principal = ev.principal;
    s.authority_detail.role = ev.role;
    s.authority_detail.authority_token = ev.token;
    s.authority_detail.scopes = ev.scopes;
    s.authority_detail.ttl_seconds = ev.ttl_seconds;
    s.authority_detail.auto_revert_enabled = (ev.ttl_seconds > 0U);
    s.authority_detail.since_utc_ns = now_utc;
    s.authority_detail.acquired_mono = now_mono;
    if (ev.ttl_seconds > 0U) {
      s.authority_detail.expires_mono = now_mono + std::chrono::seconds(ev.ttl_seconds);
      s.authority_detail.expires_utc_ns =
          now_utc + static_cast<std::int64_t>(ev.ttl_seconds) * 1000000000LL;
    } else {
      s.authority_detail.expires_mono = {};
      s.authority_detail.expires_utc_ns = 0;
    }
    ++s.authority_detail.generation;
    switch (ev.kind) {
      case muon::v1::AUTHORITY_KIND_OPERATOR:
        control.changeTo<AuthOperator>();
        break;
      case muon::v1::AUTHORITY_KIND_MAINTENANCE:
        control.changeTo<AuthMaintenance>();
        break;
      case muon::v1::AUTHORITY_KIND_EXTERNAL:
        control.changeTo<AuthExternal>();
        break;
      case muon::v1::AUTHORITY_KIND_BREAK_GLASS:
        control.changeTo<AuthBreakGlass>();
        break;
      default:
        control.changeTo<AuthAutonomous>();
        break;
    }
  }
};

struct AuthAutonomous : AuthBase {};
struct AuthOperator : AuthBase {};
struct AuthMaintenance : AuthBase {};
struct AuthExternal : AuthBase {};
struct AuthBreakGlass : AuthBase {};

// ---------------- Region 2: Lifecycle ----------------
// ---------------- Region 2: Lifecycle (Strict Per-State HFSM2 Edges) ----------------
namespace lc_detail {

inline void ApplyPrepare(FsmContext& ctx, const EvLcPrepare& ev) {
  ctx.pause_set.clear();
  ctx.snapshot.pause_reasons.clear();
  ctx.paused_from = muon::v1::LIFECYCLE_STATE_PREPARING;
  ctx.snapshot.lifecycle = muon::v1::LIFECYCLE_STATE_PREPARING;
  ctx.snapshot.current_recipe_id = ev.recipe_id;
  ctx.snapshot.current_step_id.clear();
}

inline void ApplyCalibrate(FsmContext& ctx, const EvLcCalibrate& ev) {
  ctx.paused_from = muon::v1::LIFECYCLE_STATE_CALIBRATING;
  ctx.snapshot.lifecycle = muon::v1::LIFECYCLE_STATE_CALIBRATING;
  ctx.snapshot.current_step_id = ev.step_id;
}

inline void ApplyVerify(FsmContext& ctx, const EvLcVerify& ev) {
  ctx.paused_from = muon::v1::LIFECYCLE_STATE_VERIFYING;
  ctx.snapshot.lifecycle = muon::v1::LIFECYCLE_STATE_VERIFYING;
  ctx.snapshot.current_step_id = ev.step_id;
}

inline void ApplyRollback(FsmContext& ctx, const EvLcRollback& ev) {
  ctx.paused_from = muon::v1::LIFECYCLE_STATE_ROLLING_BACK;
  ctx.snapshot.lifecycle = muon::v1::LIFECYCLE_STATE_ROLLING_BACK;
  ctx.snapshot.current_step_id = ev.step_id;
}

inline void ApplyAcquire(FsmContext& ctx, const EvLcAcquire& ev) {
  ctx.pause_set.clear();
  ctx.snapshot.pause_reasons.clear();
  ctx.paused_from = muon::v1::LIFECYCLE_STATE_ACQUIRING;
  ctx.snapshot.lifecycle = muon::v1::LIFECYCLE_STATE_ACQUIRING;
  if (!ev.step_id.empty()) {
    ctx.snapshot.current_step_id = ev.step_id;
  }
}

inline void ApplyPause(FsmContext& ctx) {
  if (ctx.snapshot.lifecycle != muon::v1::LIFECYCLE_STATE_PAUSED) {
    ctx.paused_from = ctx.snapshot.lifecycle;
  }
  ctx.snapshot.lifecycle = muon::v1::LIFECYCLE_STATE_PAUSED;
}

inline void ApplyIdle(FsmContext& ctx) {
  ctx.pause_set.clear();
  ctx.snapshot.pause_reasons.clear();
  ctx.paused_from = muon::v1::LIFECYCLE_STATE_ACQUIRING;
  ctx.snapshot.fault = {};
  ctx.snapshot.current_recipe_id.clear();
  ctx.snapshot.current_step_id.clear();
  ctx.snapshot.lifecycle = muon::v1::LIFECYCLE_STATE_IDLE;
}

inline void ApplyFault(FsmContext& ctx, const EvLcFault& ev) {
  ctx.pause_set.clear();
  ctx.snapshot.pause_reasons.clear();
  ctx.paused_from = muon::v1::LIFECYCLE_STATE_ACQUIRING;
  ctx.snapshot.lifecycle = muon::v1::LIFECYCLE_STATE_FAULT;
  ctx.snapshot.fault.latched = true;
  ctx.snapshot.fault.cause = ev.cause;
  ctx.snapshot.fault.detail = ev.detail;
  ctx.snapshot.fault.latched_utc_ns = NowUtcNs();
  if (ev.requires_safety_ack) {
    ctx.snapshot.fault.requires_safety_ack = true;
  }
  ctx.snapshot.fault.requires_fault_reset = true;
}

}  // namespace lc_detail

struct LcIdle : FSM::State {
  using FSM::State::react;
  void react(const EvLcPrepare& ev, EventControl& control) {
    lc_detail::ApplyPrepare(control.context(), ev);
    control.changeTo<LcPreparing>();
  }
  void react(const EvLcAcquire& ev, EventControl& control) {
    lc_detail::ApplyAcquire(control.context(), ev);
    control.changeTo<LcAcquiring>();
  }
  void react(const EvLcFault& ev, EventControl& control) {
    lc_detail::ApplyFault(control.context(), ev);
    control.changeTo<LcFault>();
  }
};

struct LcPreparing : FSM::State {
  using FSM::State::react;
  void react(const EvLcCalibrate& ev, EventControl& control) {
    lc_detail::ApplyCalibrate(control.context(), ev);
    control.changeTo<LcCalibrating>();
  }
  void react(const EvLcVerify& ev, EventControl& control) {
    lc_detail::ApplyVerify(control.context(), ev);
    control.changeTo<LcVerifying>();
  }
  void react(const EvLcAcquire& ev, EventControl& control) {
    lc_detail::ApplyAcquire(control.context(), ev);
    control.changeTo<LcAcquiring>();
  }
  void react(const EvLcPause&, EventControl& control) {
    lc_detail::ApplyPause(control.context());
    control.changeTo<LcPaused>();
  }
  void react(const EvLcIdle&, EventControl& control) {
    lc_detail::ApplyIdle(control.context());
    control.changeTo<LcIdle>();
  }
  void react(const EvLcFault& ev, EventControl& control) {
    lc_detail::ApplyFault(control.context(), ev);
    control.changeTo<LcFault>();
  }
};

struct LcCalibrating : FSM::State {
  using FSM::State::react;
  void react(const EvLcVerify& ev, EventControl& control) {
    lc_detail::ApplyVerify(control.context(), ev);
    control.changeTo<LcVerifying>();
  }
  void react(const EvLcAcquire& ev, EventControl& control) {
    lc_detail::ApplyAcquire(control.context(), ev);
    control.changeTo<LcAcquiring>();
  }
  void react(const EvLcPause&, EventControl& control) {
    lc_detail::ApplyPause(control.context());
    control.changeTo<LcPaused>();
  }
  void react(const EvLcIdle&, EventControl& control) {
    lc_detail::ApplyIdle(control.context());
    control.changeTo<LcIdle>();
  }
  void react(const EvLcFault& ev, EventControl& control) {
    lc_detail::ApplyFault(control.context(), ev);
    control.changeTo<LcFault>();
  }
};

struct LcVerifying : FSM::State {
  using FSM::State::react;
  void react(const EvLcAcquire& ev, EventControl& control) {
    lc_detail::ApplyAcquire(control.context(), ev);
    control.changeTo<LcAcquiring>();
  }
  void react(const EvLcRollback& ev, EventControl& control) {
    lc_detail::ApplyRollback(control.context(), ev);
    control.changeTo<LcRollingBack>();
  }
  void react(const EvLcPause&, EventControl& control) {
    lc_detail::ApplyPause(control.context());
    control.changeTo<LcPaused>();
  }
  void react(const EvLcIdle&, EventControl& control) {
    lc_detail::ApplyIdle(control.context());
    control.changeTo<LcIdle>();
  }
  void react(const EvLcFault& ev, EventControl& control) {
    lc_detail::ApplyFault(control.context(), ev);
    control.changeTo<LcFault>();
  }
};

struct LcRollingBack : FSM::State {
  using FSM::State::react;
  void react(const EvLcAcquire& ev, EventControl& control) {
    lc_detail::ApplyAcquire(control.context(), ev);
    control.changeTo<LcAcquiring>();
  }
  void react(const EvLcPause&, EventControl& control) {
    lc_detail::ApplyPause(control.context());
    control.changeTo<LcPaused>();
  }
  void react(const EvLcIdle&, EventControl& control) {
    lc_detail::ApplyIdle(control.context());
    control.changeTo<LcIdle>();
  }
  void react(const EvLcFault& ev, EventControl& control) {
    lc_detail::ApplyFault(control.context(), ev);
    control.changeTo<LcFault>();
  }
};

struct LcAcquiring : FSM::State {
  using FSM::State::react;
  void react(const EvLcCalibrate& ev, EventControl& control) {
    lc_detail::ApplyCalibrate(control.context(), ev);
    control.changeTo<LcCalibrating>();
  }
  void react(const EvLcVerify& ev, EventControl& control) {
    lc_detail::ApplyVerify(control.context(), ev);
    control.changeTo<LcVerifying>();
  }
  void react(const EvLcPause&, EventControl& control) {
    lc_detail::ApplyPause(control.context());
    control.changeTo<LcPaused>();
  }
  void react(const EvLcIdle&, EventControl& control) {
    lc_detail::ApplyIdle(control.context());
    control.changeTo<LcIdle>();
  }
  void react(const EvLcFault& ev, EventControl& control) {
    lc_detail::ApplyFault(control.context(), ev);
    control.changeTo<LcFault>();
  }
};

struct LcPaused : FSM::State {
  using FSM::State::react;
  void react(const EvLcResume&, EventControl& control) {
    auto& ctx = control.context();
    if (!ctx.pause_set.empty()) {
      return;
    }
    switch (ctx.paused_from) {
      case muon::v1::LIFECYCLE_STATE_PREPARING:
        ctx.snapshot.lifecycle = muon::v1::LIFECYCLE_STATE_PREPARING;
        control.changeTo<LcPreparing>();
        break;
      case muon::v1::LIFECYCLE_STATE_CALIBRATING:
        ctx.snapshot.lifecycle = muon::v1::LIFECYCLE_STATE_CALIBRATING;
        control.changeTo<LcCalibrating>();
        break;
      case muon::v1::LIFECYCLE_STATE_VERIFYING:
        ctx.snapshot.lifecycle = muon::v1::LIFECYCLE_STATE_VERIFYING;
        control.changeTo<LcVerifying>();
        break;
      case muon::v1::LIFECYCLE_STATE_ROLLING_BACK:
        ctx.snapshot.lifecycle = muon::v1::LIFECYCLE_STATE_ROLLING_BACK;
        control.changeTo<LcRollingBack>();
        break;
      case muon::v1::LIFECYCLE_STATE_ACQUIRING:
      default:
        ctx.snapshot.lifecycle = muon::v1::LIFECYCLE_STATE_ACQUIRING;
        control.changeTo<LcAcquiring>();
        break;
    }
  }
  void react(const EvLcIdle&, EventControl& control) {
    lc_detail::ApplyIdle(control.context());
    control.changeTo<LcIdle>();
  }
  void react(const EvLcFault& ev, EventControl& control) {
    lc_detail::ApplyFault(control.context(), ev);
    control.changeTo<LcFault>();
  }
};

struct LcFault : FSM::State {
  using FSM::State::react;
  void react(const EvLcResetFault&, EventControl& control) {
    lc_detail::ApplyIdle(control.context());
    control.changeTo<LcIdle>();
  }
  void react(const EvLcFault& ev, EventControl& control) {
    auto& ctx = control.context();
    if (ev.requires_safety_ack) {
      ctx.snapshot.fault.requires_safety_ack = true;
    }
    ctx.snapshot.fault.requires_fault_reset = true;
  }
};

// ---------------- Region 3: Safety ----------------
struct SfNonLatchedBase : FSM::State {
  using FSM::State::react;

  void react(const EvSfNormal&, EventControl& control) {
    control.context().snapshot.safety = muon::v1::SAFETY_STATE_NORMAL;
    control.context().snapshot.safety_reason.clear();
    control.context().snapshot.fault.requires_safety_ack = false;
    control.changeTo<SfNormal>();
  }
  void react(const EvSfDegraded&, EventControl& control) {
    control.context().snapshot.safety = muon::v1::SAFETY_STATE_DEGRADED;
    control.context().snapshot.fault.requires_safety_ack = false;
    control.changeTo<SfDegraded>();
  }
  void react(const EvSfBypassed&, EventControl& control) {
    control.context().snapshot.safety = muon::v1::SAFETY_STATE_BYPASSED;
    control.context().snapshot.fault.requires_safety_ack = false;
    control.changeTo<SfBypassed>();
  }
  void react(const EvSfInterlocked& ev, EventControl& control) {
    if (ev.hard_shutdown) {
      control.context().snapshot.safety = muon::v1::SAFETY_STATE_SAFE_SHUTDOWN;
      control.changeTo<SfSafeShutdown>();
    } else {
      control.context().snapshot.safety = muon::v1::SAFETY_STATE_INTERLOCKED;
      control.changeTo<SfInterlocked>();
    }
  }
};

struct SfNormal : SfNonLatchedBase {};
struct SfDegraded : SfNonLatchedBase {};
struct SfBypassed : SfNonLatchedBase {};

struct SfInterlocked : FSM::State {
  using FSM::State::react;

  void react(const EvSfInterlocked& ev, EventControl& control) {
    if (ev.hard_shutdown) {
      control.context().snapshot.safety = muon::v1::SAFETY_STATE_SAFE_SHUTDOWN;
      control.changeTo<SfSafeShutdown>();
    }
  }
  void react(const EvSfAckReset& ev, EventControl& control) {
    auto& snap = control.context().snapshot;
    snap.safety_reason.clear();
    snap.fault.requires_safety_ack = false;
    if (ev.bypassed) {
      snap.safety = muon::v1::SAFETY_STATE_BYPASSED;
      control.changeTo<SfBypassed>();
    } else if (ev.degraded) {
      snap.safety = muon::v1::SAFETY_STATE_DEGRADED;
      control.changeTo<SfDegraded>();
    } else {
      snap.safety = muon::v1::SAFETY_STATE_NORMAL;
      control.changeTo<SfNormal>();
    }
  }
};

struct SfSafeShutdown : FSM::State {
  using FSM::State::react;

  void react(const EvSfAckReset& ev, EventControl& control) {
    auto& snap = control.context().snapshot;
    snap.safety_reason.clear();
    snap.fault.requires_safety_ack = false;
    if (ev.bypassed) {
      snap.safety = muon::v1::SAFETY_STATE_BYPASSED;
      control.changeTo<SfBypassed>();
    } else if (ev.degraded) {
      snap.safety = muon::v1::SAFETY_STATE_DEGRADED;
      control.changeTo<SfDegraded>();
    } else {
      snap.safety = muon::v1::SAFETY_STATE_NORMAL;
      control.changeTo<SfNormal>();
    }
  }
};

// ---------------- Region 4: Context ----------------
struct CtxNoiseBase : FSM::State {
  using FSM::State::react;

  void react(const EvCtxNoise& ev, EventControl& control) {
    control.context().snapshot.context.noise_level = ev.noise_level;
    if (ev.noise_level == "extreme") {
      control.changeTo<CtxExtreme>();
    } else if (ev.noise_level == "elevated" || ev.noise_level == "elevated_coherent" ||
               ev.noise_level == "excavating") {
      control.changeTo<CtxElevated>();
    } else {
      control.changeTo<CtxQuiet>();
    }
  }
};

struct CtxQuiet : CtxNoiseBase {};
struct CtxElevated : CtxNoiseBase {};
struct CtxExtreme : CtxNoiseBase {};

struct CtxMotionBase : FSM::State {
  using FSM::State::react;

  void react(const EvCtxMotion& ev, EventControl& control) {
    control.context().snapshot.context.motion_state = ev.motion_state;
    if (ev.motion_state == "moving" || ev.motion_state == "vibration_moving") {
      control.changeTo<CtxMoving>();
    } else {
      control.changeTo<CtxStationary>();
    }
  }
};

struct CtxStationary : CtxMotionBase {};
struct CtxMoving : CtxMotionBase {};

std::string MakeAuthorityToken() {
  std::array<std::uint8_t, 16> bytes{};
  bool filled = false;
#if defined(__linux__)
  std::size_t off = 0;
  while (off < bytes.size()) {
    const ssize_t n = ::getrandom(bytes.data() + off, bytes.size() - off, 0);
    if (n > 0) {
      off += static_cast<std::size_t>(n);
    } else if (errno != EINTR) {
      break;
    }
  }
  filled = (off == bytes.size());
#endif
  if (!filled) {
    std::random_device rd;
    for (std::size_t i = 0; i < bytes.size(); i += 4U) {
      const std::uint32_t w = rd();
      bytes[i] = static_cast<std::uint8_t>(w & 0xFFU);
      bytes[i + 1U] = static_cast<std::uint8_t>((w >> 8U) & 0xFFU);
      bytes[i + 2U] = static_cast<std::uint8_t>((w >> 16U) & 0xFFU);
      bytes[i + 3U] = static_cast<std::uint8_t>((w >> 24U) & 0xFFU);
    }
  }
  static constexpr char kHex[] = "0123456789abcdef";
  std::string out = "auth-";
  out.reserve(5U + bytes.size() * 2U);
  for (std::uint8_t b : bytes) {
    out.push_back(kHex[(b >> 4U) & 0x0FU]);
    out.push_back(kHex[b & 0x0FU]);
  }
  return out;
}

void SyncPauseReasonsLocked(FsmContext& ctx) {
  ctx.snapshot.pause_reasons.assign(ctx.pause_set.begin(), ctx.pause_set.end());
}

muon::v1::TransitionRecord BuildTransition(
    const StatechartSnapshot& prev,
    const StatechartSnapshot& next,
    const std::string& principal,
    const std::string& trigger_event,
    const std::string& reason,
    std::uint64_t seq) {
  muon::v1::TransitionRecord rec;
  rec.set_seq(seq);
  *rec.mutable_occurred_at() = MakeTimestampProto();
  rec.set_previous_safety(prev.safety);
  rec.set_next_safety(next.safety);
  rec.set_previous_lifecycle(prev.lifecycle);
  rec.set_next_lifecycle(next.lifecycle);
  rec.set_previous_authority(prev.authority);
  rec.set_next_authority(next.authority);
  rec.set_principal(principal);
  rec.set_trigger_event(trigger_event);
  rec.set_reason(reason);
  return rec;
}

}  // namespace

struct ControlStatechart::Impl {
  mutable std::mutex mu;
  FsmContext ctx;
  FSM::Instance fsm;

  Impl() : fsm(ctx) {
    ctx.snapshot.authority = muon::v1::AUTHORITY_KIND_AUTONOMOUS;
    ctx.snapshot.lifecycle = muon::v1::LIFECYCLE_STATE_IDLE;
    ctx.snapshot.safety = muon::v1::SAFETY_STATE_NORMAL;
    ctx.snapshot.authority_detail.kind = muon::v1::AUTHORITY_KIND_AUTONOMOUS;
    ctx.snapshot.authority_detail.principal = "autonomous";
    ctx.snapshot.authority_detail.role = "service";
    ctx.snapshot.authority_detail.since_utc_ns = NowUtcNs();
    ctx.snapshot.authority_detail.acquired_mono = std::chrono::steady_clock::now();
    ctx.snapshot.fault.cause = muon::v1::FAULT_CAUSE_NONE;
    static_assert(FSM::stateId<AuthAutonomous>() != hfsm2::INVALID_STATE_ID,
                  "Invalid AuthAutonomous HFSM2 state");
    static_assert(FSM::stateId<LcIdle>() != hfsm2::INVALID_STATE_ID,
                  "Invalid LcIdle HFSM2 state");
    static_assert(FSM::stateId<SfNormal>() != hfsm2::INVALID_STATE_ID,
                  "Invalid SfNormal HFSM2 state");
  }

  template <typename Ev>
  bool DispatchTransitionLocked(const Ev& ev,
                                const std::string& principal,
                                const std::string& trigger_name,
                                const std::string& reason,
                                muon::v1::TransitionRecord* out_transition) {
    const StatechartSnapshot prev = ctx.snapshot;
    fsm.react(ev);
    const bool changed = (prev.authority != ctx.snapshot.authority) ||
                         (prev.lifecycle != ctx.snapshot.lifecycle) ||
                         (prev.safety != ctx.snapshot.safety);
    if (changed) {
      ++ctx.snapshot.transition_count;
      const auto tr = BuildTransition(prev, ctx.snapshot, principal, trigger_name, reason,
                                      ctx.snapshot.transition_count);
      if (out_transition != nullptr) {
        *out_transition = tr;
      }
    }
    return changed;
  }
};

ControlStatechart::ControlStatechart() : impl_(std::make_unique<Impl>()) {}
ControlStatechart::~ControlStatechart() = default;
ControlStatechart::ControlStatechart(ControlStatechart&&) noexcept = default;
ControlStatechart& ControlStatechart::operator=(ControlStatechart&&) noexcept = default;

StatechartSnapshot ControlStatechart::Snapshot() const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  StatechartSnapshot snap = impl_->ctx.snapshot;
  if (snap.authority != muon::v1::AUTHORITY_KIND_AUTONOMOUS &&
      snap.authority_detail.ttl_seconds > 0U &&
      snap.authority_detail.expires_mono != std::chrono::steady_clock::time_point{}) {
    const auto now = std::chrono::steady_clock::now();
    if (now >= snap.authority_detail.expires_mono) {
      snap.authority_detail.ttl_seconds = 0U;
    } else {
      const auto rem = std::chrono::duration_cast<std::chrono::seconds>(
          snap.authority_detail.expires_mono - now);
      snap.authority_detail.ttl_seconds = static_cast<std::uint32_t>(rem.count());
    }
  }
  return snap;
}

bool ControlStatechart::ConstantTimeTokenEquals(std::string_view a,
                                                std::string_view b) noexcept {
  const std::size_t max_len = std::max(a.size(), b.size());
  volatile unsigned char diff = static_cast<unsigned char>(a.size() ^ b.size());
  for (std::size_t i = 0; i < max_len; ++i) {
    const unsigned char ca = (i < a.size()) ? static_cast<unsigned char>(a[i]) : 0U;
    const unsigned char cb = (i < b.size()) ? static_cast<unsigned char>(b[i]) : 0U;
    diff = static_cast<unsigned char>(diff | (ca ^ cb));
  }
  return diff == 0U;
}

ControlActionOutcome ControlStatechart::RequestAuthority(
    muon::v1::AuthorityKind target_kind,
    const std::string& principal,
    const std::string& role,
    std::uint32_t ttl_seconds,
    const std::vector<std::string>& scopes,
    bool preempt_existing,
    const std::string& reason,
    const std::string& presented_token) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  ControlActionOutcome out{};

  if (target_kind == muon::v1::AUTHORITY_KIND_UNSPECIFIED) {
    out.ok = false;
    out.status_code = 400;
    out.error_code = "INVALID_AUTHORITY_KIND";
    out.code = muon::v1::ERROR_CODE_INVALID_ARGUMENT;
    out.message = "AuthorityKind must not be UNSPECIFIED";
    return out;
  }

  const auto now = std::chrono::steady_clock::now();
  if (impl_->ctx.throttle_until != std::chrono::steady_clock::time_point{} &&
      now < impl_->ctx.throttle_until) {
    out.ok = false;
    out.status_code = 429;
    out.error_code = "RATE_LIMITED";
    out.code = muon::v1::ERROR_CODE_RATE_LIMITED;
    out.message = "Too many invalid authority token attempts; retry shortly";
    return out;
  }

  const auto cur_kind = impl_->ctx.snapshot.authority;
  const std::string& cur_principal = impl_->ctx.snapshot.authority_detail.principal;
  const std::string& held_token = impl_->ctx.snapshot.authority_detail.authority_token;
  const std::string eff_principal = principal.empty() ? "operator" : principal;

  if (cur_kind == muon::v1::AUTHORITY_KIND_BREAK_GLASS &&
      target_kind != muon::v1::AUTHORITY_KIND_BREAK_GLASS) {
    out.ok = false;
    out.status_code = 409;
    out.error_code = "AUTHORITY_CONFLICT";
    out.code = muon::v1::ERROR_CODE_AUTHORITY_CONFLICT;
    out.message =
        "BREAK_GLASS authority must be released via ReleaseAuthority to latch recovery fault";
    return out;
  }

  const bool token_match =
      !held_token.empty() && !presented_token.empty() &&
      ConstantTimeTokenEquals(presented_token, held_token);
  auto is_engineer_role = [](std::string_view r) -> bool {
    std::string low;
    low.reserve(r.size());
    for (char c : r) {
      low.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
    }
    return low == "engineer" || low == "role_kind_engineer" || low == "maintenance" ||
           low == "admin" || low == "break_glass" || low == "role_kind_break_glass" ||
           low == "service" || low == "role_kind_service" || low == "internal" ||
           low == "system";
  };
  if (target_kind == muon::v1::AUTHORITY_KIND_MAINTENANCE && !is_engineer_role(role)) {
    out.ok = false;
    out.status_code = 403;
    out.error_code = "PERMISSION_DENIED";
    out.code = muon::v1::ERROR_CODE_PERMISSION_DENIED;
    out.message = "MAINTENANCE authority requires ROLE_KIND_ENGINEER (caller role='" +
                  role + "')";
    return out;
  }
  const bool maint_escalation =
      (target_kind == muon::v1::AUTHORITY_KIND_MAINTENANCE &&
       cur_kind == muon::v1::AUTHORITY_KIND_OPERATOR && preempt_existing);

  if (cur_kind != muon::v1::AUTHORITY_KIND_AUTONOMOUS &&
      target_kind != muon::v1::AUTHORITY_KIND_BREAK_GLASS &&
      !token_match && !maint_escalation) {
    if (!presented_token.empty()) {
      ++impl_->ctx.failed_token_attempts;
      if (impl_->ctx.failed_token_attempts >= 5U) {
        impl_->ctx.throttle_until = now + std::chrono::seconds(5);
      }
    }
    out.ok = false;
    out.status_code = 409;
    out.error_code = "AUTHORITY_CONFLICT";
    out.code = muon::v1::ERROR_CODE_AUTHORITY_CONFLICT;
    out.message = "Control authority already held by '" + cur_principal + "' (" +
                  ToString(cur_kind) +
                  "); active authority_token or Maintenance escalation required";
    return out;
  }
  if (token_match || target_kind == muon::v1::AUTHORITY_KIND_BREAK_GLASS || maint_escalation) {
    impl_->ctx.failed_token_attempts = 0U;
    impl_->ctx.throttle_until = {};
  }

  if (target_kind == muon::v1::AUTHORITY_KIND_AUTONOMOUS) {
    if (cur_kind == muon::v1::AUTHORITY_KIND_AUTONOMOUS) {
      out.ok = true;
      out.status_code = 200;
      out.message = "Already under AUTONOMOUS authority";
      return out;
    }
    muon::v1::TransitionRecord tr;
    if (impl_->DispatchTransitionLocked(EvAuthAutonomous{}, eff_principal, "request_authority",
                                        reason, &tr)) {
      out.has_transition = true;
      out.transition = std::move(tr);
    }
    out.ok = true;
    out.status_code = 200;
    out.message = "Reverted authority to AUTONOMOUS";
    return out;
  }

  // Same-kind renewal with valid token preserves the existing grant token; self-upgrade or
  // fresh acquisition mints a new 128-bit CSPRNG token.
  const std::string tok = (cur_kind == target_kind && token_match)
                              ? held_token
                              : MakeAuthorityToken();

  EvAuthExplicit ev{};
  ev.kind = target_kind;
  ev.principal = eff_principal;
  ev.role = role.empty() ? "operator" : role;
  ev.token = tok;
  ev.ttl_seconds = ttl_seconds;
  ev.scopes = scopes;
  ev.reason = reason;

  muon::v1::TransitionRecord tr;
  if (impl_->DispatchTransitionLocked(ev, eff_principal, "request_authority", reason, &tr)) {
    out.has_transition = true;
    out.transition = std::move(tr);
  }
  out.ok = true;
  out.status_code = 200;
  out.authority_token = tok;
  out.message = std::string("Granted ") + ToString(target_kind) + " authority to " + eff_principal;
  return out;
}

ControlActionOutcome ControlStatechart::ReleaseAuthority(
    const std::string& token,
    const std::string& reason,
    bool break_glass_recovery) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  ControlActionOutcome out{};

  const auto now = std::chrono::steady_clock::now();
  if (impl_->ctx.throttle_until != std::chrono::steady_clock::time_point{} &&
      now < impl_->ctx.throttle_until) {
    out.ok = false;
    out.status_code = 429;
    out.error_code = "RATE_LIMITED";
    out.code = muon::v1::ERROR_CODE_RATE_LIMITED;
    out.message = "Too many invalid authority token attempts; retry shortly";
    return out;
  }

  if (impl_->ctx.snapshot.authority == muon::v1::AUTHORITY_KIND_AUTONOMOUS) {
    out.ok = false;
    out.status_code = 409;
    out.error_code = "ALREADY_AUTONOMOUS";
    out.code = muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE;
    out.message = "Authority is already AUTONOMOUS";
    return out;
  }

  const std::string& held_token = impl_->ctx.snapshot.authority_detail.authority_token;
  if (held_token.empty() || token.empty() || !ConstantTimeTokenEquals(token, held_token)) {
    ++impl_->ctx.failed_token_attempts;
    if (impl_->ctx.failed_token_attempts >= 5U) {
      impl_->ctx.throttle_until = now + std::chrono::seconds(5);
    }
    out.ok = false;
    out.status_code = 403;
    out.error_code = "AUTHORITY_TOKEN_MISMATCH";
    out.code = muon::v1::ERROR_CODE_AUTHORITY_REQUIRED;
    out.message = "Authority token required or does not match current holder";
    return out;
  }
  impl_->ctx.failed_token_attempts = 0U;
  impl_->ctx.throttle_until = {};

  const bool was_break_glass =
      break_glass_recovery ||
      impl_->ctx.snapshot.authority == muon::v1::AUTHORITY_KIND_BREAK_GLASS;
  const std::string prev_principal = impl_->ctx.snapshot.authority_detail.principal;

  muon::v1::TransitionRecord tr;
  const bool changed = impl_->DispatchTransitionLocked(
      EvAuthAutonomous{}, prev_principal, "release_authority", reason, &tr);
  if (was_break_glass) {
    // ADR-023 / station-domains spec: releasing break-glass / recovering latches Fault(BREAK_GLASS).
    impl_->DispatchTransitionLocked(
        EvLcFault{muon::v1::FAULT_CAUSE_BREAK_GLASS,
                  reason.empty() ? "Break-glass manual intervention occurred; fault_reset required"
                                 : reason,
                  false},
        prev_principal, "break_glass_recovery_latch", reason, &tr);
    out.has_transition = true;
    out.transition = std::move(tr);
  } else if (changed) {
    out.has_transition = true;
    out.transition = std::move(tr);
  }
  out.ok = true;
  out.status_code = 200;
  out.message = was_break_glass ? "Released BREAK_GLASS; latched Fault(BREAK_GLASS)"
                                : "Released explicit authority; returned to AUTONOMOUS";
  return out;
}

bool ControlStatechart::TickAuthorityTtl(muon::v1::TransitionRecord* out_transition) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  const auto& det = impl_->ctx.snapshot.authority_detail;
  if (impl_->ctx.snapshot.authority == muon::v1::AUTHORITY_KIND_AUTONOMOUS ||
      det.ttl_seconds == 0U ||
      det.expires_mono == std::chrono::steady_clock::time_point{}) {
    return false;
  }
  if (std::chrono::steady_clock::now() < det.expires_mono) {
    return false;
  }
  return impl_->DispatchTransitionLocked(
      EvAuthAutonomous{}, det.principal, "authority_ttl_expired",
      "Operator authority TTL expired; reverted to AUTONOMOUS", out_transition);
}

bool ControlStatechart::BeginPreparing(const std::string& recipe_id,
                                       const std::string& reason,
                                       muon::v1::TransitionRecord* out_transition) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->ctx.snapshot.safety == muon::v1::SAFETY_STATE_INTERLOCKED ||
      impl_->ctx.snapshot.safety == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN ||
      impl_->ctx.snapshot.lifecycle == muon::v1::LIFECYCLE_STATE_FAULT) {
    return false;
  }
  return impl_->DispatchTransitionLocked(
      EvLcPrepare{recipe_id}, impl_->ctx.snapshot.authority_detail.principal, "start_recipe",
      reason, out_transition);
}

bool ControlStatechart::EnterCalibrating(const std::string& step_id,
                                         const std::string& reason,
                                         muon::v1::TransitionRecord* out_transition) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->ctx.snapshot.safety == muon::v1::SAFETY_STATE_INTERLOCKED ||
      impl_->ctx.snapshot.safety == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN ||
      impl_->ctx.snapshot.lifecycle == muon::v1::LIFECYCLE_STATE_FAULT) {
    return false;
  }
  return impl_->DispatchTransitionLocked(
      EvLcCalibrate{step_id}, impl_->ctx.snapshot.authority_detail.principal, "enter_calibrating",
      reason, out_transition);
}

bool ControlStatechart::EnterVerifying(const std::string& step_id,
                                       const std::string& reason,
                                       muon::v1::TransitionRecord* out_transition) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->ctx.snapshot.safety == muon::v1::SAFETY_STATE_INTERLOCKED ||
      impl_->ctx.snapshot.safety == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN ||
      impl_->ctx.snapshot.lifecycle == muon::v1::LIFECYCLE_STATE_FAULT) {
    return false;
  }
  return impl_->DispatchTransitionLocked(
      EvLcVerify{step_id}, impl_->ctx.snapshot.authority_detail.principal, "enter_verifying",
      reason, out_transition);
}

bool ControlStatechart::EnterRollingBack(const std::string& step_id,
                                         const std::string& reason,
                                         muon::v1::TransitionRecord* out_transition) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->ctx.snapshot.safety == muon::v1::SAFETY_STATE_INTERLOCKED ||
      impl_->ctx.snapshot.safety == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN ||
      impl_->ctx.snapshot.lifecycle == muon::v1::LIFECYCLE_STATE_FAULT) {
    return false;
  }
  return impl_->DispatchTransitionLocked(
      EvLcRollback{step_id}, impl_->ctx.snapshot.authority_detail.principal, "enter_rolling_back",
      reason, out_transition);
}

bool ControlStatechart::EnterAcquiring(const std::string& step_id,
                                       const std::string& reason,
                                       muon::v1::TransitionRecord* out_transition) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->ctx.snapshot.safety == muon::v1::SAFETY_STATE_INTERLOCKED ||
      impl_->ctx.snapshot.safety == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN ||
      impl_->ctx.snapshot.lifecycle == muon::v1::LIFECYCLE_STATE_FAULT) {
    return false;
  }
  return impl_->DispatchTransitionLocked(
      EvLcAcquire{step_id}, impl_->ctx.snapshot.authority_detail.principal, "enter_acquiring",
      reason, out_transition);
}

bool ControlStatechart::AddPauseReason(muon::v1::PauseReason reason_kind,
                                       const std::string& reason_text,
                                       muon::v1::TransitionRecord* out_transition) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  const auto lc = impl_->ctx.snapshot.lifecycle;
  if (lc == muon::v1::LIFECYCLE_STATE_IDLE || lc == muon::v1::LIFECYCLE_STATE_FAULT) {
    return false;
  }
  const bool added = impl_->ctx.pause_set.insert(reason_kind).second;
  SyncPauseReasonsLocked(impl_->ctx);
  if (lc != muon::v1::LIFECYCLE_STATE_PAUSED) {
    return impl_->DispatchTransitionLocked(
        EvLcPause{}, impl_->ctx.snapshot.authority_detail.principal, "pause_recipe", reason_text,
        out_transition);
  }
  return added;
}

bool ControlStatechart::RemovePauseReason(muon::v1::PauseReason reason_kind,
                                          const std::string& reason_text,
                                          muon::v1::TransitionRecord* out_transition) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->ctx.snapshot.lifecycle != muon::v1::LIFECYCLE_STATE_PAUSED) {
    impl_->ctx.pause_set.erase(reason_kind);
    SyncPauseReasonsLocked(impl_->ctx);
    return false;
  }
  impl_->ctx.pause_set.erase(reason_kind);
  SyncPauseReasonsLocked(impl_->ctx);
  if (impl_->ctx.pause_set.empty()) {
    return impl_->DispatchTransitionLocked(
        EvLcResume{}, impl_->ctx.snapshot.authority_detail.principal, "resume_recipe",
        reason_text, out_transition);
  }
  return false;
}

bool ControlStatechart::ReturnToIdle(const std::string& reason,
                                     muon::v1::TransitionRecord* out_transition) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  return impl_->DispatchTransitionLocked(
      EvLcIdle{}, impl_->ctx.snapshot.authority_detail.principal, "stop_recipe", reason,
      out_transition);
}

bool ControlStatechart::LatchFault(muon::v1::FaultCause cause,
                                   const std::string& detail,
                                   bool requires_safety_ack,
                                   muon::v1::TransitionRecord* out_transition) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  return impl_->DispatchTransitionLocked(
      EvLcFault{cause, detail, requires_safety_ack},
      impl_->ctx.snapshot.authority_detail.principal, "fault_latched", detail, out_transition);
}

void ControlStatechart::UpdateDegradedAndHazards(
    const std::vector<std::string>& degraded_domains,
    const std::vector<std::string>& fault_domains,
    const std::vector<ActiveHazardInfo>& bypassed_hazards,
    const BypassInfo& bypass_info) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  auto& s = impl_->ctx.snapshot;
  s.degraded_domains = degraded_domains;
  s.fault_domains = fault_domains;
  s.bypass = bypass_info;
  if (s.safety == muon::v1::SAFETY_STATE_INTERLOCKED ||
      s.safety == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN) {
    return;
  }
  if (bypass_info.active && !bypassed_hazards.empty()) {
    impl_->DispatchTransitionLocked(EvSfBypassed{}, s.authority_detail.principal,
                                    "safety_bypass_active", bypass_info.reason, nullptr);
  } else if (!degraded_domains.empty()) {
    impl_->DispatchTransitionLocked(EvSfDegraded{}, s.authority_detail.principal,
                                    "safety_degraded", "Optional domain(s) degraded/stale",
                                    nullptr);
  } else {
    impl_->DispatchTransitionLocked(EvSfNormal{}, s.authority_detail.principal,
                                    "safety_normal", "All configured domains healthy", nullptr);
  }
}

bool ControlStatechart::RaiseSafetyInterlock(
    bool hard_shutdown,
    bool explicit_preempt,
    const std::string& reason,
    const std::vector<ActiveHazardInfo>& active_hazards,
    muon::v1::TransitionRecord* out_transition) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  const StatechartSnapshot prev = impl_->ctx.snapshot;
  impl_->ctx.snapshot.safety_reason = reason;
  impl_->ctx.snapshot.active_hazards = active_hazards;

  impl_->fsm.react(EvSfInterlocked{hard_shutdown});

  // Safety-under-Operator (ADR-023 §1.3):
  // Any active safety interlock or explicit preemption transitions Lifecycle -> FAULT
  // while PRESERVING Authority! Only transient Idle+Autonomous non-preempt skips fault-latch.
  const bool should_latch_fault =
      explicit_preempt ||
      (prev.lifecycle != muon::v1::LIFECYCLE_STATE_IDLE) ||
      (prev.authority != muon::v1::AUTHORITY_KIND_AUTONOMOUS);
  if (should_latch_fault &&
      impl_->ctx.snapshot.lifecycle != muon::v1::LIFECYCLE_STATE_FAULT) {
    impl_->fsm.react(
        EvLcFault{muon::v1::FAULT_CAUSE_SAFETY_INTERLOCK, reason, true});
  } else if (impl_->ctx.snapshot.lifecycle == muon::v1::LIFECYCLE_STATE_FAULT) {
    impl_->ctx.snapshot.fault.requires_safety_ack = true;
    impl_->ctx.snapshot.fault.requires_fault_reset = true;
  }

  const bool changed = (prev.authority != impl_->ctx.snapshot.authority) ||
                       (prev.lifecycle != impl_->ctx.snapshot.lifecycle) ||
                       (prev.safety != impl_->ctx.snapshot.safety);
  if (changed) {
    ++impl_->ctx.snapshot.transition_count;
    const auto tr = BuildTransition(
        prev, impl_->ctx.snapshot, impl_->ctx.snapshot.authority_detail.principal,
        explicit_preempt ? "safety_preempt" : "safety_interlock", reason,
        impl_->ctx.snapshot.transition_count);
    if (out_transition != nullptr) {
      *out_transition = tr;
    }
  }
  return changed;
}

void ControlStatechart::ClearSafetyIfRecovered(const std::string&,
                                               muon::v1::TransitionRecord*) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->ctx.snapshot.active_hazards.clear();
}

ControlActionOutcome ControlStatechart::AcknowledgeSafety(
    bool hazards_still_active,
    const std::string& active_hazard_summary,
    const std::string& actor,
    const std::string& reason) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  ControlActionOutcome out{};

  auto& s = impl_->ctx.snapshot;
  if (s.safety != muon::v1::SAFETY_STATE_INTERLOCKED &&
      s.safety != muon::v1::SAFETY_STATE_SAFE_SHUTDOWN) {
    out.ok = false;
    out.status_code = 409;
    out.error_code = "SAFETY_NOT_INTERLOCKED";
    out.code = muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE;
    out.message = "SafetySupervisor is not currently interlocked";
    return out;
  }

  if (hazards_still_active) {
    out.ok = false;
    out.status_code = 409;
    out.error_code = "HAZARD_STILL_ACTIVE";
    out.code = muon::v1::ERROR_CODE_HAZARD_ACTIVE;
    out.message = "Cannot acknowledge safety; hazard still active: " + active_hazard_summary;
    return out;
  }

  s.active_hazards.clear();
  muon::v1::TransitionRecord tr;
  const bool next_degraded = !s.degraded_domains.empty();
  const bool next_bypassed = s.bypass.active && !s.bypass.scopes.empty();
  const bool changed = impl_->DispatchTransitionLocked(
      EvSfAckReset{next_degraded, next_bypassed}, actor, "safety_ack", reason, &tr);
  s.fault.requires_safety_ack = false;
  out.ok = true;
  out.status_code = 200;
  if (changed) {
    out.has_transition = true;
    out.transition = std::move(tr);
  }
  out.message = s.lifecycle == muon::v1::LIFECYCLE_STATE_FAULT
                    ? "Safety latch cleared; Lifecycle remains Fault until FaultReset"
                    : "Safety latch cleared";
  return out;
}

ControlActionOutcome ControlStatechart::ResetFault(
    bool hazards_still_active,
    const std::string& active_hazard_summary,
    const std::string& actor,
    const std::string& reason) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  ControlActionOutcome out{};

  const auto& s = impl_->ctx.snapshot;
  if (s.lifecycle != muon::v1::LIFECYCLE_STATE_FAULT) {
    out.ok = false;
    out.status_code = 409;
    out.error_code = "LIFECYCLE_NOT_FAULT";
    out.code = muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE;
    out.message = "Lifecycle is not in Fault state";
    return out;
  }

  if (s.safety == muon::v1::SAFETY_STATE_INTERLOCKED ||
      s.safety == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN ||
      s.fault.requires_safety_ack) {
    out.ok = false;
    out.status_code = 409;
    out.error_code = "SAFETY_ACK_REQUIRED";
    out.code = muon::v1::ERROR_CODE_SAFETY_INTERLOCKED;
    out.message = "Safety interlock must be acknowledged via SafetyAck before FaultReset";
    return out;
  }

  if (hazards_still_active) {
    out.ok = false;
    out.status_code = 409;
    out.error_code = "HAZARD_STILL_ACTIVE";
    out.code = muon::v1::ERROR_CODE_HAZARD_ACTIVE;
    out.message = "Cannot reset fault; hazard still active: " + active_hazard_summary;
    return out;
  }

  muon::v1::TransitionRecord tr;
  if (impl_->DispatchTransitionLocked(EvLcResetFault{}, actor, "fault_reset", reason, &tr)) {
    out.has_transition = true;
    out.transition = std::move(tr);
  }
  out.ok = true;
  out.status_code = 200;
  out.message = "Lifecycle fault reset; returned to IDLE";
  return out;
}

bool ControlStatechart::UpdateContext(const ContextStateView& next_context) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  auto& cur = impl_->ctx.snapshot.context;
  const bool changed = (cur.noise_level != next_context.noise_level) ||
                       (cur.motion_state != next_context.motion_state) ||
                       (cur.regime_label != next_context.regime_label) ||
                       (cur.origin_tier != next_context.origin_tier) ||
                       (cur.regime_authoritative != next_context.regime_authoritative) ||
                       (cur.disagreement_active != next_context.disagreement_active);
  if (cur.noise_level != next_context.noise_level) {
    impl_->fsm.react(EvCtxNoise{next_context.noise_level});
  }
  if (cur.motion_state != next_context.motion_state) {
    impl_->fsm.react(EvCtxMotion{next_context.motion_state});
  }
  cur = next_context;
  return changed;
}

const char* ControlStatechart::ToString(muon::v1::SafetyState s) noexcept {
  switch (s) {
    case muon::v1::SAFETY_STATE_NORMAL:
      return "normal";
    case muon::v1::SAFETY_STATE_DEGRADED:
      return "degraded";
    case muon::v1::SAFETY_STATE_BYPASSED:
      return "bypassed";
    case muon::v1::SAFETY_STATE_INTERLOCKED:
      return "interlocked";
    case muon::v1::SAFETY_STATE_SAFE_SHUTDOWN:
      return "safe_shutdown";
    default:
      return "unspecified";
  }
}

const char* ControlStatechart::ToString(muon::v1::LifecycleState s) noexcept {
  switch (s) {
    case muon::v1::LIFECYCLE_STATE_IDLE:
      return "idle";
    case muon::v1::LIFECYCLE_STATE_PREPARING:
      return "preparing";
    case muon::v1::LIFECYCLE_STATE_CALIBRATING:
      return "calibrating";
    case muon::v1::LIFECYCLE_STATE_VERIFYING:
      return "verifying";
    case muon::v1::LIFECYCLE_STATE_ROLLING_BACK:
      return "rolling_back";
    case muon::v1::LIFECYCLE_STATE_ACQUIRING:
      return "acquiring";
    case muon::v1::LIFECYCLE_STATE_PAUSED:
      return "paused";
    case muon::v1::LIFECYCLE_STATE_FAULT:
      return "fault";
    default:
      return "unspecified";
  }
}

const char* ControlStatechart::ToString(muon::v1::AuthorityKind a) noexcept {
  switch (a) {
    case muon::v1::AUTHORITY_KIND_AUTONOMOUS:
      return "autonomous";
    case muon::v1::AUTHORITY_KIND_OPERATOR:
      return "operator";
    case muon::v1::AUTHORITY_KIND_MAINTENANCE:
      return "maintenance";
    case muon::v1::AUTHORITY_KIND_EXTERNAL:
      return "external";
    case muon::v1::AUTHORITY_KIND_BREAK_GLASS:
      return "break_glass";
    default:
      return "unspecified";
  }
}

const char* ControlStatechart::ToString(muon::v1::PauseReason p) noexcept {
  switch (p) {
    case muon::v1::PAUSE_REASON_MICROPHONICS:
      return "microphonics";
    case muon::v1::PAUSE_REASON_MOTION:
      return "motion";
    case muon::v1::PAUSE_REASON_EMI_RUNAWAY:
      return "emi_runaway";
    case muon::v1::PAUSE_REASON_OPERATOR:
      return "operator";
    case muon::v1::PAUSE_REASON_POLICY:
      return "policy";
    case muon::v1::PAUSE_REASON_INTERLOCK_WAIT:
      return "interlock_wait";
    default:
      return "unspecified";
  }
}

const char* ControlStatechart::ToString(muon::v1::FaultCause f) noexcept {
  switch (f) {
    case muon::v1::FAULT_CAUSE_NONE:
      return "none";
    case muon::v1::FAULT_CAUSE_SAFETY_INTERLOCK:
      return "safety_interlock";
    case muon::v1::FAULT_CAUSE_BREAK_GLASS:
      return "break_glass";
    case muon::v1::FAULT_CAUSE_DOMAIN_FAULT:
      return "domain_fault";
    case muon::v1::FAULT_CAUSE_RECIPE_FAILURE:
      return "recipe_failure";
    case muon::v1::FAULT_CAUSE_CANARY_ROLLBACK_FAILED:
      return "canary_rollback_failed";
    case muon::v1::FAULT_CAUSE_STORAGE_FULL:
      return "storage_full";
    case muon::v1::FAULT_CAUSE_CONFIG_INVALID:
      return "config_invalid";
    default:
      return "unspecified";
  }
}

}  // namespace muon::instrument_core
