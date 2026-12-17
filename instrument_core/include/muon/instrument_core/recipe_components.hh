#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "muon/component/component_registry.hh"
#include "muon/component/types.hh"
#include "muon/instrument_core/control_statechart.hh"
#include "muon/instrument_core/ports.hh"
#include "muon/v1/component.pb.h"
#include "muon/v1/instrument_control.pb.h"

namespace muon::instrument_core {

struct PolicySpec {
  std::string type_id{};
  bool enabled{true};
  std::string params_json{"{}"};
};

struct RecipeStepConfig {
  std::string step_id{};
  std::string step_type{};
  std::string on_failure{"fault"};  // "fault" | "abort" | "retry" | "skip" | "rollback"
  bool optional{false};
  std::string params_json{"{}"};
};

struct RecipeDefinition {
  std::string recipe_id{};
  std::string revision_id{"v1"};
  std::string label{};
  std::string description{};
  bool continuous{false};
  std::vector<muon::v1::ProductProfile> supported_products{};
  std::vector<RecipeStepConfig> steps{};
  std::vector<PolicySpec> policies{};
  std::string definition_toml{};
};

struct DeploymentProfileDefinition {
  std::string profile_id{};
  std::string label{};
  std::string description{};
  muon::v1::ProductProfile product{muon::v1::PRODUCT_PROFILE_FIELD};
  std::string default_app{"operator"};
  std::vector<std::string> enabled_apps{"monitor", "operator", "workbench", "lab"};
  std::string default_recipe{"continuous_campaign"};
  std::vector<std::string> allowed_recipes{};
  bool require_domain_leases{true};
  bool startup_baseline{true};
  bool adopt_if_running{false};
  std::set<std::string> enabled_domains{};
  std::set<std::string> disabled_hazards{};
  std::set<std::string> enabled_policies{};
  std::string content_toml{};
};

struct PolicyEvalContext {
  StatechartSnapshot snapshot{};
  StationHealthObservation observation{};
  DqmPortStatus dqm{};
  bool has_lkg_threshold{false};
  double time_since_last_baseline_s{0.0};
  double deferred_excavating_s{0.0};
  double time_since_slow_drift_recal_s{0.0};
  std::uint32_t baseline_interval_seconds{3600U};
  std::uint32_t baseline_cooldown_seconds{300U};
  std::uint32_t baseline_max_deferral_seconds{3600U};
  double drift_deadband_mean_adc{40.0};
  double drift_deadband_sigma_ratio{0.15};
  std::string hardware_threshold_policy{"frozen"};
  std::string rethreshold_policy{"frozen"};
  std::string hot_strip_policy{"bounded_mask_overlay"};
  std::string motion_policy{"record_with_pose_iov"};
  std::string microphonics_policy{"record_and_tag"};
  double canary_elapsed_s{0.0};
  double rate_abs_min_hz{0.5};
  double rate_abs_max_hz{200.0};
  double canary_rate_1s_hz{0.0};
  std::uint64_t canary_frames{0};
  std::uint64_t canary_samples{0};
  std::uint64_t canary_violations{0};
  bool fast_runaway_alert{false};
  bool slow_drift_flagged{false};
  bool allow_slow_drift_recal{false};
  std::vector<DqmHotChannel> existing_hot_mask{};
};

struct PolicyEvalDecision {
  bool request_pause_motion{false};
  bool request_resume_motion{false};
  bool request_pause_microphonics{false};
  bool request_resume_microphonics{false};
  bool request_recalibration{false};
  bool defer_recalibration{false};
  bool request_emi_backoff{false};
  bool canary_rate_violation{false};
  bool canary_no_frames{false};
  std::vector<DqmHotChannel> new_hot_strips{};
  std::string reason{};
};

/// Host runtime bridge exposed cleanly to executable IRecipeStep instances.
class IRecipeRuntimeHost {
 public:
  virtual ~IRecipeRuntimeHost() = default;

  [[nodiscard]] virtual StatechartSnapshot Snapshot() const = 0;
  [[nodiscard]] virtual bool ShouldAbort() const = 0;
  [[nodiscard]] virtual bool SleepInterruptible(double seconds) = 0;
  [[nodiscard]] virtual bool EnterCalibrating(const std::string& step_id,
                                              const std::string& reason) = 0;
  [[nodiscard]] virtual bool EnterVerifying(const std::string& step_id,
                                            const std::string& reason) = 0;
  [[nodiscard]] virtual bool EnterRollingBack(const std::string& step_id,
                                              const std::string& reason) = 0;
  [[nodiscard]] virtual bool EnterAcquiring(const std::string& step_id,
                                            const std::string& reason) = 0;
  [[nodiscard]] virtual bool LatchFault(muon::v1::FaultCause cause,
                                        const std::string& detail,
                                        bool requires_safety_ack) = 0;
  [[nodiscard]] virtual bool AddPauseReason(muon::v1::PauseReason reason_kind,
                                            const std::string& reason_text) = 0;
  [[nodiscard]] virtual bool RemovePauseReason(muon::v1::PauseReason reason_kind,
                                               const std::string& reason_text) = 0;
  virtual void EmitLegacyEvent(const std::string& event_type,
                               const std::string& severity,
                               const std::string& message,
                               const std::string& data_json = "{}") = 0;
  virtual void SetStepProgressNote(double ratio, const std::string& msg) = 0;
  virtual void SetDaqSwitching(bool switching) = 0;
  [[nodiscard]] virtual bool WaitDaqSettled(std::uint32_t timeout_ms,
                                            std::string* final_state_out) = 0;
  virtual void StopDaqOwnedRun(std::uint32_t timeout_ms) = 0;
  virtual bool RestartPausedOwnedDaqRun(std::string& err_out) = 0;
  virtual void SetCoreOwnsActiveDaqRun(bool owned) = 0;
  [[nodiscard]] virtual bool CoreOwnsActiveDaqRun() const = 0;
  virtual void SetPausedOwnedDaqRun(bool paused) = 0;
  [[nodiscard]] virtual IDaqPort* DaqPort() const = 0;
  [[nodiscard]] virtual IDqmPort* DqmPort() const = 0;
  [[nodiscard]] virtual ICalibrationPort* CalibPort() const = 0;
  [[nodiscard]] virtual IDomainPort* ResolveDomainPort(std::string_view domain) const = 0;
  [[nodiscard]] virtual std::string DomainLeaseToken(std::string_view domain) const = 0;
  [[nodiscard]] virtual bool IsDomainEnabled(std::string_view domain) const = 0;
  [[nodiscard]] virtual PolicyEvalDecision EvaluatePolicy(std::string_view policy_id,
                                                          const PolicyEvalContext& ctx) const = 0;
  [[nodiscard]] virtual PolicyEvalContext BuildPolicyEvalContext() const = 0;

  // Calibration & threshold promotion/rollback runtime hooks stored in InstrumentCore:
  [[nodiscard]] virtual bool RunPedestalCycle(const std::string& step_id,
                                              const std::string& params_json,
                                              bool& out_promoted_directly,
                                              std::string& err_out) = 0;
  [[nodiscard]] virtual bool RunCanaryAndPromoteOrRollback(const std::string& step_id,
                                                           const std::string& params_json,
                                                           bool& out_rolled_back,
                                                           std::string& err_out) = 0;
  [[nodiscard]] virtual bool StartPhysicsWithLkgOrCandidate(const std::string& run_type,
                                                            std::string& err_out) = 0;
  virtual void NoteBaselineDeferredExcavating() = 0;
  virtual void ApplyHotStripOverlay(const std::vector<DqmHotChannel>& strips) = 0;
  virtual void MarkSlowDriftRecalTriggered() = 0;
  [[nodiscard]] virtual std::string AdoptCurrentRunIdIfRunning() = 0;
  [[nodiscard]] virtual std::uint32_t PollIntervalMs() const = 0;
  [[nodiscard]] virtual double EmiCooldownSeconds() const = 0;
  virtual void RecordEmiBackoffEntered() = 0;
  [[nodiscard]] virtual bool ConsumeOnDemandCalibration(double& k_sigma_out,
                                                        std::uint32_t& duration_s_out) = 0;
};

struct RecipeStepExecContext {
  RecipeDefinition recipe{};
  RecipeStepConfig step{};
  std::string params_json{};
  bool startup_baseline{true};
  bool adopt_if_running{false};
  IRecipeRuntimeHost* host{nullptr};
};

struct RecipeStepExecResult {
  bool ok{true};
  bool fatal_fault{false};
  bool aborted{false};
  std::string error{};
};

/// Interface implemented by all policy plug-ins registered in PolicyPluginRegistry().
class IPolicyPlugin {
 public:
  virtual ~IPolicyPlugin() = default;
  [[nodiscard]] virtual muon::component::ComponentMeta Describe() const = 0;
  [[nodiscard]] virtual PolicyEvalDecision Evaluate(const PolicyEvalContext& ctx) const = 0;
};

/// Interface implemented by all recipe steps registered in RecipeStepRegistry().
class IRecipeStep {
 public:
  virtual ~IRecipeStep() = default;
  [[nodiscard]] virtual muon::component::ComponentMeta Describe() const = 0;
  [[nodiscard]] virtual RecipeStepExecResult Execute(RecipeStepExecContext& ctx) = 0;
};

/// Global process-lifetime ComponentRegistry for PolicyPlugin types.
[[nodiscard]] muon::component::ComponentRegistry<IPolicyPlugin>& PolicyPluginRegistry();

/// Global process-lifetime ComponentRegistry for RecipeStep types.
[[nodiscard]] muon::component::ComponentRegistry<IRecipeStep>& RecipeStepRegistry();

/// Registers all 7 built-in policy plug-ins and 10 built-in recipe step types (idempotent).
void RegisterBuiltinRecipeComponents();

/// Returns all 5 built-in approved deployment profiles (`field_tbm`, `field_open_sky`,
/// `lab`, `qc_bench`, `daq_only`).
[[nodiscard]] std::vector<DeploymentProfileDefinition> BuiltinDeploymentProfiles();

/// Resolves a deployment profile ID cleanly (returns std::nullopt semantics via bool).
bool FindBuiltinDeploymentProfile(std::string_view profile_id,
                                  DeploymentProfileDefinition& out);

/// Parses and validates a deployment profile TOML document.
bool ValidateDeploymentProfileToml(std::string_view toml_str,
                                   DeploymentProfileDefinition& out_profile,
                                   std::vector<muon::component::Diagnostic>& out_diags);

/// Returns all 5 built-in approved recipes (`continuous_campaign`, `cosmic_run`, `pedestal`,
/// `hv_scan`, `hv_plateau_scan`).
[[nodiscard]] std::vector<RecipeDefinition> BuiltinRecipes();

/// Finds a built-in recipe by ID.
bool FindBuiltinRecipe(std::string_view recipe_id, RecipeDefinition& out);

/// Parses and validates a TOML recipe against RecipeStepRegistry + PolicyPluginRegistry
/// Draft 2020-12 JSON schemas and product profile constraints.
bool ValidateRecipeToml(std::string_view definition_toml,
                        muon::v1::ProductProfile target_product,
                        RecipeDefinition* out_parsed,
                        muon::v1::ValidateRecipeResponse& out_response);

/// Converts a RecipeDefinition to protobuf RecipeDescriptor.
[[nodiscard]] muon::v1::RecipeDescriptor ToProtoRecipeDescriptor(
    const RecipeDefinition& def);

/// Populates ComponentDescriptor entries for all registered policy plug-ins and recipe steps.
void CollectRegisteredControlComponents(
    std::vector<muon::v1::ComponentDescriptor>& out);

}  // namespace muon::instrument_core
