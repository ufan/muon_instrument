#pragma once

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "muon/instrument_core/control_statechart.hh"
#include "muon/v1/instrument_control.pb.h"

namespace muon::instrument_core {

struct GuardEvaluationContext {
  StatechartSnapshot fsm{};
  std::string daq_state{};
  bool recipe_exists{true};
  std::string target_domain{};
  std::string authority_token{};
  std::string bypass_reason{};
  std::uint32_t bypass_ttl_seconds{0};
  std::vector<std::string> bypass_scopes{};
  std::vector<std::string> requested_scopes{};
  bool bypass_enable{false};
  bool hazards_clear{true};
  std::string hazard_summary{};
  bool domain_equipped{true};
  bool domain_command_is_read_only{false};
  bool domain_command_has_lease_verb{false};
  bool any_break_glass_lease{false};
  std::string alarm_id{};
  bool alarm_exists{true};
  std::string qc_decision{};
  bool is_local_ipc{false};
  std::string caller_role{"operator"};
  std::string caller_principal{};
  muon::v1::AuthorityKind requested_authority{muon::v1::AUTHORITY_KIND_UNSPECIFIED};
  bool preempt_existing{false};
};

struct GuardDecision {
  bool allowed{true};
  muon::v1::ErrorCode error_code{muon::v1::ERROR_CODE_UNSPECIFIED};
  int http_status{200};
  std::string reason{};
};

/// Evaluates InstrumentControlService Action Catalog guards derived directly from
/// protobuf MethodOptions `(muon.v1.action)` in instrument_control.proto.
class GuardEvaluator {
 public:
  GuardEvaluator();
  ~GuardEvaluator();

  GuardEvaluator(const GuardEvaluator&) = delete;
  GuardEvaluator& operator=(const GuardEvaluator&) = delete;

  /// Returns all static ActionCatalogEntry definitions inspected from the compiled proto service.
  [[nodiscard]] std::vector<muon::v1::ActionCatalogEntry> ListCatalogEntries() const;

  /// Evaluates a single RPC method against live state and request context.
  [[nodiscard]] GuardDecision Evaluate(std::string_view rpc_method,
                                       const GuardEvaluationContext& ctx) const;

  /// Evaluates every RPC in InstrumentControlService against the current statechart + DAQ state.
  [[nodiscard]] std::vector<muon::v1::AllowedAction> BuildAllowedActions(
      const StatechartSnapshot& fsm,
      std::string_view daq_state = {}) const;

  /// Fills ListActionsResponse cleanly.
  void FillListActions(const StatechartSnapshot& fsm,
                       std::string_view daq_state,
                       muon::v1::ListActionsResponse& out) const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::instrument_core
