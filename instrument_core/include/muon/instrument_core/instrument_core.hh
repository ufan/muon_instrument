#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "muon/instrument_core/control_statechart.hh"
#include "muon/instrument_core/guard_evaluator.hh"
#include "muon/instrument_core/instrument_journal.hh"
#include "muon/instrument_core/ports.hh"
#include "muon/instrument_core/recipe_components.hh"
#include "muon/instrument_core/types.hh"
#include "muon/v1/component.pb.h"
#include "muon/v1/instrument_control.pb.h"

namespace muon::instrument_core {

struct InstrumentCoreOptions {
  CoreIdentity identity{};
  std::string work_dir{"/tmp/muon_instrument_core"};
  std::string journal_db_path{};  // empty -> work_dir + "/journal.db"
  std::size_t journal_max_rows{100000U};
  std::string active_deployment_profile{"field_tbm"};
  std::string default_recipe_id{};
  bool startup_baseline_override{false};
  bool startup_baseline_value{true};
  bool adopt_if_running_override{false};
  bool adopt_if_running_value{false};
  bool require_lease_for_domains{true};
  std::uint32_t domain_lease_ttl_seconds{30U};
  std::uint32_t poll_interval_ms{250U};
  std::uint32_t baseline_duration_s{12U};
  std::uint32_t baseline_interval_seconds{3600U};
  std::uint32_t baseline_cooldown_seconds{300U};
  std::uint32_t baseline_max_deferral_seconds{3600U};
  std::uint32_t baseline_poll_step_ms{250U};
  std::uint32_t canary_duration_s{10U};
  std::uint32_t canary_poll_step_ms{250U};
  double canary_min_rate_hz{5.0};
  double canary_max_rate_hz{2500.0};
  double rate_runaway_hz{500.0};
  std::uint32_t rate_runaway_hold_seconds{30U};
  double emi_backoff_seconds{60.0};
  double drift_deadband_mean_adc{40.0};
  double drift_deadband_sigma_ratio{0.15};
  std::string daq_output_dir{};
  std::string channel_map_path{};
  std::string conditions_db_dir{};
  std::string contracts_dir{};
  std::string campaign_config_resolved_json{};
  std::uint32_t trigger_fired_strips{2U};
  std::uint32_t trigger_layers{2U};
  std::string threshold_convention{};
  std::vector<std::uint32_t> chips_per_adm_list{};
  std::optional<std::uint32_t> adm_enable_mask{};
  std::string detector_id{};
  std::string site_id{};
  std::string device_id{};
  std::string hardware_threshold_policy{"frozen"};
  std::string rethreshold_policy{"frozen"};
  std::string hot_strip_policy{"bounded_mask_overlay"};
  std::string motion_policy{"record_with_pose_iov"};
  std::string microphonics_policy{"record_and_tag"};
  std::uint32_t fast_feedback_window_seconds{10U};
  double feedback_slow_ewma_alpha{0.10};
  double feedback_cusum_slack_k{0.50};
  double feedback_cusum_threshold_h{4.00};
  double feedback_hysteresis_clear_ratio{0.50};
  std::uint32_t feedback_settling_blank_seconds{120U};
};

struct InstrumentCorePorts {
  std::shared_ptr<IDaqPort> daq{};
  std::shared_ptr<IDqmPort> dqm{};
  std::shared_ptr<IDomainPort> hv{};
  std::shared_ptr<IDomainPort> lv{};
  std::shared_ptr<IDomainPort> gas{};
  std::shared_ptr<IDomainPort> env_internal{};
  std::shared_ptr<IDomainPort> env_external{};
  std::shared_ptr<IDomainPort> vibration_internal{};
  std::shared_ptr<IDomainPort> vibration_external{};
  std::shared_ptr<IDomainPort> pose{};
  std::shared_ptr<IDomainPort> regime{};
  std::map<std::string, std::shared_ptr<IDomainPort>> extra_domains{};
  std::shared_ptr<ICalibrationPort> calib{};
  std::function<std::vector<muon::v1::ComponentDescriptor>()> external_components_provider{};
  std::function<std::map<std::string, muon::v1::DomainBackendCapabilities>()>
      domain_capabilities_provider{};
};

/// Shared pure C++17 instrument control runtime embedded identically into both
/// `muon_stationd --role=full|coordinator` and `Muon::InstrumentSdk::InstrumentRuntime`.
/// Zero Backbone, ZeroMQ, libhv, or libusb dependencies; Asio stays private via pImpl.
class InstrumentCore {
 public:
  using JournalObserver = std::function<void(const muon::v1::JournalEntry&)>;
  using StatusObserver = std::function<void(const muon::v1::InstrumentStatus&)>;
  using LegacyEventObserver = std::function<void(const CoreEventNotification&)>;
  using AuthorityExpiryObserver = std::function<void()>;

  explicit InstrumentCore(InstrumentCoreOptions options, InstrumentCorePorts ports = {});
  ~InstrumentCore();

  InstrumentCore(const InstrumentCore&) = delete;
  InstrumentCore& operator=(const InstrumentCore&) = delete;

  bool Start(std::string& error_out);
  void Shutdown(const ShutdownOptions& opts = {});
  [[nodiscard]] bool is_running() const noexcept;

  void SetJournalObserver(JournalObserver cb);
  void SetStatusObserver(StatusObserver cb);
  void SetLegacyEventObserver(LegacyEventObserver cb);
  void SetAuthorityExpiryObserver(AuthorityExpiryObserver cb);

  /// Feeds fresh domain/safety/context health observations from StationPoller or tests.
  void OnStationObservation(const StationHealthObservation& obs);

  // ---------------- All 20 InstrumentControlService Operations ----------------
  [[nodiscard]] muon::v1::InstrumentStatus GetStatus() const;
  [[nodiscard]] muon::v1::StationOverview GetOverview() const;
  [[nodiscard]] muon::v1::CapabilityDescriptor GetCapabilities() const;
  [[nodiscard]] muon::v1::ListActionsResponse ListActions() const;

  [[nodiscard]] ControlActionOutcome RequestAuthority(
      const muon::v1::RequestAuthorityRequest& req,
      const std::string& caller_role = "operator",
      bool is_local_ipc = false);

  [[nodiscard]] ControlActionOutcome ReleaseAuthority(
      const muon::v1::ReleaseAuthorityRequest& req,
      const std::string& principal = {},
      const std::string& caller_role = "operator");

  [[nodiscard]] ControlActionOutcome StartRecipe(
      const muon::v1::StartRecipeRequest& req,
      const std::string& principal = {},
      const std::string& caller_role = "operator");

  [[nodiscard]] ControlActionOutcome StopRecipe(
      const muon::v1::StopRecipeRequest& req,
      const std::string& principal = {},
      const std::string& caller_role = "operator");

  [[nodiscard]] ControlActionOutcome PauseRecipe(
      const muon::v1::PauseRecipeRequest& req,
      const std::string& principal = {},
      const std::string& caller_role = "operator");

  [[nodiscard]] ControlActionOutcome ResumeRecipe(
      const muon::v1::ResumeRecipeRequest& req,
      const std::string& principal = {},
      const std::string& caller_role = "operator");

  [[nodiscard]] muon::v1::ListRecipesResponse ListRecipes(
      const muon::v1::ListRecipesRequest& req) const;

  [[nodiscard]] muon::v1::ValidateRecipeResponse ValidateRecipe(
      const muon::v1::ValidateRecipeRequest& req) const;

  [[nodiscard]] ControlActionOutcome SafetyPreempt(
      const muon::v1::SafetyCommandRequest& req,
      const std::string& actor = {},
      const std::string& caller_role = "operator");

  [[nodiscard]] ControlActionOutcome SafetyAck(
      const muon::v1::SafetyAckRequest& req,
      const std::string& actor = {},
      const std::string& caller_role = "operator");

  [[nodiscard]] ControlActionOutcome FaultReset(
      const muon::v1::FaultResetRequest& req,
      const std::string& actor = {},
      const std::string& caller_role = "operator",
      bool is_break_glass_local = false);

  [[nodiscard]] muon::v1::SetBypassResponse SetBypass(
      const muon::v1::SetBypassRequest& req,
      const std::string& actor = {},
      muon::v1::ErrorCode* out_error = nullptr,
      int* out_http_status = nullptr,
      const std::string& caller_role = "engineer");

  [[nodiscard]] ControlActionOutcome DomainCommand(
      const muon::v1::DomainCommandRequest& req,
      const std::string& actor = {},
      const std::string& caller_role = "operator");

  [[nodiscard]] muon::v1::AckAlarmResponse AckAlarm(
      const muon::v1::AckAlarmRequest& req,
      const std::string& actor = {},
      const std::string& caller_role = "operator");

  [[nodiscard]] muon::v1::QueryJournalResponse QueryJournal(
      const muon::v1::QueryJournalRequest& req) const;

  [[nodiscard]] muon::v1::SignOffQcResponse SignOffQc(
      const muon::v1::SignOffQcRequest& req,
      const std::string& actor = {},
      const std::string& caller_role = "engineer");

  struct ConditionsAuthContext {
    std::string method{};
    std::string actor{};
    std::string caller_role{"engineer"};
    std::string authority_token{};
    std::string reason{};
    std::string target{"conditions"};
    bool is_break_glass_local{false};
    bool bypass_auth{false};
  };

  [[nodiscard]] ControlActionOutcome AuthorizeAndAuditConditionsMutation(
      const ConditionsAuthContext& ctx);

  // ---------------- Operational Helpers for StationHost / ConfigService / Coordinator ----------------
  bool SetDeploymentProfile(const std::string& profile_id,
                            const std::string& recipe_id,
                            const std::string& actor,
                            std::string& error_out);

  bool RegisterOrUpdateDeploymentProfile(const DeploymentProfileDefinition& profile,
                                         std::string& error_out);

  bool RegisterOrUpdateRecipe(const RecipeDefinition& recipe, std::string& error_out);

  /// Requests an on-demand 0x0F pedestal + canary cycle during an active continuous campaign.
  [[nodiscard]] ControlActionOutcome TriggerOnDemandCalibration(
      const std::string& kind = "full",
      std::optional<double> k_sigma = std::nullopt,
      std::optional<std::uint32_t> duration_s = std::nullopt,
      const std::string& actor = "operator",
      const std::string& reason = {});

  void SetGeometryEpoch(std::uint64_t geometry_epoch_id);
  void SetDaqSwitching(bool switching) noexcept;
  void UpdateActiveThresholdSnapshot(const std::string& file,
                                     const std::string& sha256,
                                     std::uint64_t epoch_id);
  [[nodiscard]] CoreCalibrationTelemetry GetCalibrationTelemetry() const;

  [[nodiscard]] std::string active_deployment_profile() const;
  [[nodiscard]] std::string active_recipe_id() const;
  [[nodiscard]] bool core_owns_active_daq_run() const noexcept;
  [[nodiscard]] bool has_active_core_recipe() const noexcept;
  [[nodiscard]] StatechartSnapshot SnapshotStatechart() const;
  [[nodiscard]] std::string CurrentDomainLeaseToken(std::string_view domain) const;

  /// Waits up to `timeout_ms` on worker context for DAQ transitional state to settle.
  bool WaitDaqSettled(std::uint32_t timeout_ms, std::string* final_state_out = nullptr) const;

  [[nodiscard]] IInstrumentJournal& journal();

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::instrument_core
