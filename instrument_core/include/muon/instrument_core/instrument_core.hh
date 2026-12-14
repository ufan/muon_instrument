#pragma once

#include <cstdint>
#include <functional>
#include <memory>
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
  std::uint32_t canary_duration_s{10U};
  double canary_min_rate_hz{5.0};
  double canary_max_rate_hz{2500.0};
  double emi_backoff_seconds{60.0};
};

struct InstrumentCorePorts {
  std::shared_ptr<IDaqPort> daq{};
  std::shared_ptr<IDomainPort> hv{};
  std::shared_ptr<IDomainPort> lv{};
  std::shared_ptr<IDomainPort> gas{};
  std::shared_ptr<IDomainPort> env_internal{};
  std::shared_ptr<IDomainPort> env_external{};
  std::shared_ptr<IDomainPort> vibration_internal{};
  std::shared_ptr<IDomainPort> vibration_external{};
  std::shared_ptr<IDomainPort> pose{};
  std::shared_ptr<IDomainPort> regime{};
  std::shared_ptr<ICalibrationPort> calib{};
  std::function<std::vector<muon::v1::ComponentDescriptor>()> external_components_provider{};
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
      const std::string& caller_role = {});

  /// Evaluates StartRecipe guards (role, authority, token, safety, lifecycle == IDLE, recipe_exists,
  /// DAQ non-transitional) without launching `RunRecipeAsync`, used when delegating
  /// `"continuous_campaign"` execution to `InstrumentCoordinator`.
  [[nodiscard]] ControlActionOutcome ValidateStartRecipe(
      const muon::v1::StartRecipeRequest& req,
      const std::string& caller_role = {}) const;

  /// Records a journal command entry when an external engine (`InstrumentCoordinator`) accepts
  /// `StartRecipe("continuous_campaign")`.
  void RecordExternalStartRecipe(const std::string& recipe_id,
                                 const std::string& principal = {},
                                 const std::string& reason = {});

  [[nodiscard]] ControlActionOutcome StartRecipe(
      const muon::v1::StartRecipeRequest& req,
      const std::string& principal = {},
      const std::string& caller_role = {});

  [[nodiscard]] ControlActionOutcome StopRecipe(
      const muon::v1::StopRecipeRequest& req,
      const std::string& principal = {},
      const std::string& caller_role = {});

  [[nodiscard]] ControlActionOutcome PauseRecipe(
      const muon::v1::PauseRecipeRequest& req,
      const std::string& principal = {},
      const std::string& caller_role = {});

  [[nodiscard]] ControlActionOutcome ResumeRecipe(
      const muon::v1::ResumeRecipeRequest& req,
      const std::string& principal = {},
      const std::string& caller_role = {});

  [[nodiscard]] muon::v1::ListRecipesResponse ListRecipes(
      const muon::v1::ListRecipesRequest& req) const;

  [[nodiscard]] muon::v1::ValidateRecipeResponse ValidateRecipe(
      const muon::v1::ValidateRecipeRequest& req) const;

  [[nodiscard]] ControlActionOutcome SafetyPreempt(
      const muon::v1::SafetyCommandRequest& req,
      const std::string& actor = {},
      const std::string& caller_role = {});

  [[nodiscard]] ControlActionOutcome SafetyAck(
      const muon::v1::SafetyAckRequest& req,
      const std::string& actor = {},
      const std::string& caller_role = {});

  [[nodiscard]] ControlActionOutcome FaultReset(
      const muon::v1::FaultResetRequest& req,
      const std::string& actor = {},
      const std::string& caller_role = {});

  [[nodiscard]] muon::v1::SetBypassResponse SetBypass(
      const muon::v1::SetBypassRequest& req,
      const std::string& actor = {},
      muon::v1::ErrorCode* out_error = nullptr,
      int* out_http_status = nullptr,
      const std::string& caller_role = {});

  [[nodiscard]] ControlActionOutcome DomainCommand(
      const muon::v1::DomainCommandRequest& req,
      const std::string& actor = {},
      const std::string& caller_role = {});

  [[nodiscard]] muon::v1::AckAlarmResponse AckAlarm(
      const muon::v1::AckAlarmRequest& req,
      const std::string& actor = {},
      const std::string& caller_role = {});

  [[nodiscard]] muon::v1::QueryJournalResponse QueryJournal(
      const muon::v1::QueryJournalRequest& req) const;

  [[nodiscard]] muon::v1::SignOffQcResponse SignOffQc(
      const muon::v1::SignOffQcRequest& req,
      const std::string& actor = {},
      const std::string& caller_role = {});

  // ---------------- Operational Helpers for StationHost / ConfigService / Coordinator ----------------
  bool SetDeploymentProfile(const std::string& profile_id,
                            const std::string& recipe_id,
                            const std::string& actor,
                            std::string& error_out);

  bool RegisterOrUpdateDeploymentProfile(const DeploymentProfileDefinition& profile,
                                         std::string& error_out);

  bool RegisterOrUpdateRecipe(const RecipeDefinition& recipe, std::string& error_out);

  /// Synchronizes core statechart/recipe summary from an external v1 coordinator driver.
  void SyncObservedLifecycle(muon::v1::LifecycleState lifecycle,
                             const std::string& recipe_id,
                             const std::string& step_id,
                             const std::string& step_type,
                             const std::string& current_run_id,
                             const std::vector<muon::v1::PauseReason>& pause_reasons,
                             const std::string& reason);

  /// Synchronizes threshold/geometry epochs and run metadata without altering lifecycle state.
  void SyncEpochAndRunMetadata(std::uint64_t threshold_epoch_id,
                               std::uint64_t geometry_epoch_id,
                               const std::string& current_run_id,
                               const std::string& daq_state = {});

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
