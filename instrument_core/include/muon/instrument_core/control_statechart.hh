#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "muon/instrument_core/types.hh"
#include "muon/v1/instrument_control.pb.h"

namespace muon::instrument_core {

struct AuthorityStateView {
  muon::v1::AuthorityKind kind{muon::v1::AUTHORITY_KIND_AUTONOMOUS};
  std::string principal{"autonomous"};
  std::string role{"service"};
  std::string authority_token{};
  std::vector<std::string> scopes{};
  std::uint32_t ttl_seconds{0};
  bool auto_revert_enabled{false};
  std::int64_t since_utc_ns{0};
  std::int64_t expires_utc_ns{0};
  std::chrono::steady_clock::time_point acquired_mono{};
  std::chrono::steady_clock::time_point expires_mono{};
  std::uint64_t generation{1};
};

struct FaultStateView {
  bool latched{false};
  muon::v1::FaultCause cause{muon::v1::FAULT_CAUSE_NONE};
  std::string detail{};
  std::int64_t latched_utc_ns{0};
  bool requires_safety_ack{false};
  bool requires_fault_reset{false};
};

struct ContextStateView {
  std::string noise_level{"quiet"};
  std::string motion_state{"stationary"};
  std::string regime_label{"quiet"};
  std::string origin_tier{"muon_intrinsic"};
  bool regime_authoritative{false};
  bool disagreement_active{false};
  double trigger_rate_1s_hz{0.0};
  double trigger_rate_10s_hz{0.0};
};

struct StatechartSnapshot {
  muon::v1::AuthorityKind authority{muon::v1::AUTHORITY_KIND_AUTONOMOUS};
  muon::v1::LifecycleState lifecycle{muon::v1::LIFECYCLE_STATE_IDLE};
  muon::v1::SafetyState safety{muon::v1::SAFETY_STATE_NORMAL};

  AuthorityStateView authority_detail{};
  FaultStateView fault{};
  ContextStateView context{};
  std::vector<muon::v1::PauseReason> pause_reasons{};

  std::string safety_reason{};
  std::vector<ActiveHazardInfo> active_hazards{};
  std::vector<std::string> degraded_domains{};
  std::vector<std::string> fault_domains{};
  BypassInfo bypass{};

  std::string current_recipe_id{};
  std::string current_step_id{};
  std::uint64_t transition_count{0};
};

/// 4-Region orthogonal HFSM2 v2.12.1 control statechart (`Authority | Lifecycle | Safety | Context`).
/// pImpl keeps <hfsm2/machine.hpp> strictly private to the compiled shared library.
class ControlStatechart {
 public:
  ControlStatechart();
  ~ControlStatechart();

  ControlStatechart(const ControlStatechart&) = delete;
  ControlStatechart& operator=(const ControlStatechart&) = delete;
  ControlStatechart(ControlStatechart&&) noexcept;
  ControlStatechart& operator=(ControlStatechart&&) noexcept;

  [[nodiscard]] StatechartSnapshot Snapshot() const;

  // ---------------- Region 1: Authority ----------------
  [[nodiscard]] ControlActionOutcome RequestAuthority(
      muon::v1::AuthorityKind target_kind,
      const std::string& principal,
      const std::string& role,
      std::uint32_t ttl_seconds,
      const std::vector<std::string>& scopes,
      bool preempt_existing,
      const std::string& reason,
      const std::string& presented_token = {});

  [[nodiscard]] ControlActionOutcome ReleaseAuthority(
      const std::string& token,
      const std::string& reason,
      bool break_glass_recovery = false);

  /// Evaluates TTL expiry on steady_clock; returns transition if auto-reverted.
  bool TickAuthorityTtl(muon::v1::TransitionRecord* out_transition = nullptr);

  // ---------------- Region 2: Lifecycle ----------------
  bool BeginPreparing(const std::string& recipe_id,
                      const std::string& reason,
                      muon::v1::TransitionRecord* out_transition = nullptr);
  bool EnterCalibrating(const std::string& step_id,
                        const std::string& reason,
                        muon::v1::TransitionRecord* out_transition = nullptr);
  bool EnterVerifying(const std::string& step_id,
                      const std::string& reason,
                      muon::v1::TransitionRecord* out_transition = nullptr);
  bool EnterRollingBack(const std::string& step_id,
                        const std::string& reason,
                        muon::v1::TransitionRecord* out_transition = nullptr);
  bool EnterAcquiring(const std::string& step_id,
                      const std::string& reason,
                      muon::v1::TransitionRecord* out_transition = nullptr);
  bool AddPauseReason(muon::v1::PauseReason reason_kind,
                      const std::string& reason_text,
                      muon::v1::TransitionRecord* out_transition = nullptr);
  bool RemovePauseReason(muon::v1::PauseReason reason_kind,
                         const std::string& reason_text,
                         muon::v1::TransitionRecord* out_transition = nullptr);
  bool ReturnToIdle(const std::string& reason,
                    muon::v1::TransitionRecord* out_transition = nullptr);
  bool LatchFault(muon::v1::FaultCause cause,
                  const std::string& detail,
                  bool requires_safety_ack,
                  muon::v1::TransitionRecord* out_transition = nullptr);

  // ---------------- Region 3: Safety & Two-Step Recovery ----------------
  void UpdateDegradedAndHazards(const std::vector<std::string>& degraded_domains,
                                const std::vector<std::string>& fault_domains,
                                const std::vector<ActiveHazardInfo>& bypassed_hazards,
                                const BypassInfo& bypass_info);

  /// Transitions Safety -> INTERLOCKED / SAFE_SHUTDOWN.
  /// If lifecycle != IDLE OR authority != AUTONOMOUS OR explicit_preempt, also latches
  /// Lifecycle -> FAULT(FAULT_CAUSE_SAFETY_INTERLOCK) while preserving Authority!
  bool RaiseSafetyInterlock(bool hard_shutdown,
                            bool explicit_preempt,
                            const std::string& reason,
                            const std::vector<ActiveHazardInfo>& active_hazards,
                            muon::v1::TransitionRecord* out_transition = nullptr);

  void ClearSafetyIfRecovered(const std::string& reason,
                              muon::v1::TransitionRecord* out_transition = nullptr);

  /// Step 1 of recovery: clears Safety SAFE_SHUTDOWN / INTERLOCKED once hazards clear,
  /// leaving Lifecycle::FAULT latched until FaultReset is invoked.
  [[nodiscard]] ControlActionOutcome AcknowledgeSafety(
      bool hazards_still_active,
      const std::string& active_hazard_summary,
      const std::string& actor,
      const std::string& reason);

  /// Step 2 of recovery: clears Lifecycle::FAULT -> IDLE when Safety is no longer interlocked
  /// and fault cause resolved.
  [[nodiscard]] ControlActionOutcome ResetFault(
      bool hazards_still_active,
      const std::string& active_hazard_summary,
      const std::string& actor,
      const std::string& reason);

  // ---------------- Region 4: Context ----------------
  bool UpdateContext(const ContextStateView& next_context);

  [[nodiscard]] static const char* ToString(muon::v1::SafetyState s) noexcept;
  [[nodiscard]] static const char* ToString(muon::v1::LifecycleState s) noexcept;
  [[nodiscard]] static const char* ToString(muon::v1::AuthorityKind a) noexcept;
  [[nodiscard]] static const char* ToString(muon::v1::PauseReason p) noexcept;
  [[nodiscard]] static const char* ToString(muon::v1::FaultCause f) noexcept;

  [[nodiscard]] static bool ConstantTimeTokenEquals(std::string_view a,
                                                    std::string_view b) noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::instrument_core
