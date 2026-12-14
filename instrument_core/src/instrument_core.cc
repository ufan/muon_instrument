#include "muon/instrument_core/instrument_core.hh"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <future>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>
#include <nlohmann/json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

#include "muon/instrument_core/types.hh"

namespace muon::instrument_core {

namespace {

using Json = nlohmann::json;

bool ScopeCoversKey(const std::vector<std::string>& scopes, std::string_view key) {
  for (const auto& s : scopes) {
    if (s == key) return true;
    if (key.rfind("domain:", 0) == 0 && key.substr(7) == s) return true;
    if (key.rfind("pose", 0) == 0 && (s == "pose" || s == "pose_tilt" || s == "pose:tilt_shifted")) {
      return true;
    }
    if (key.rfind("env", 0) == 0 && (s == "env" || s == "env/internal" || s == "env/external")) {
      return true;
    }
    if (key.rfind("vib", 0) == 0 &&
        (s == "vibration" || s == "vibration/internal" || s == "vibration/external")) {
      return true;
    }
    if (s == "optional_domains" &&
        (key.find("env/external") != std::string_view::npos ||
         key.find("vibration/external") != std::string_view::npos ||
         key.find("pose") != std::string_view::npos)) {
      return true;
    }
  }
  return false;
}

bool IsSafeRecoveryOrOffCommand(const muon::v1::DomainCommandRequest& req) noexcept {
  switch (req.command_case()) {
    case muon::v1::DomainCommandRequest::kHvClearTrip:
    case muon::v1::DomainCommandRequest::kHvRampAllOff:
    case muon::v1::DomainCommandRequest::kLvAllOff:
    case muon::v1::DomainCommandRequest::kGasStopFlow:
    case muon::v1::DomainCommandRequest::kDaqStopRun:
    case muon::v1::DomainCommandRequest::kVibrationAckShock:
      return true;
    default:
      return false;
  }
}

std::string TargetDomainForCommand(const muon::v1::DomainCommandRequest& req) {
  if (!req.instance_id().empty()) {
    return req.instance_id();
  }
  switch (req.command_case()) {
    case muon::v1::DomainCommandRequest::kHvSetChannel:
    case muon::v1::DomainCommandRequest::kHvRampAllOff:
    case muon::v1::DomainCommandRequest::kHvClearTrip:
      return "hv";
    case muon::v1::DomainCommandRequest::kLvSetRail:
    case muon::v1::DomainCommandRequest::kLvAllOff:
      return "lv";
    case muon::v1::DomainCommandRequest::kGasCommand:
    case muon::v1::DomainCommandRequest::kGasSetFlow:
    case muon::v1::DomainCommandRequest::kGasStopFlow:
      return "gas";
    case muon::v1::DomainCommandRequest::kPoseTare:
      return "pose";
    case muon::v1::DomainCommandRequest::kVibrationAckShock:
      return "vibration/internal";
    case muon::v1::DomainCommandRequest::kDaqPrepare:
    case muon::v1::DomainCommandRequest::kDaqConfigure:
    case muon::v1::DomainCommandRequest::kDaqSetThresholds:
    case muon::v1::DomainCommandRequest::kDaqStartBaseline:
    case muon::v1::DomainCommandRequest::kDaqStartRun:
    case muon::v1::DomainCommandRequest::kDaqStopRun:
    case muon::v1::DomainCommandRequest::kDaqLifecycle:
      return "daq";
    default:
      return {};
  }
}

bool IsSafetyHazardNonBypassable(std::string_view key) {
  return key == "estop" || key == "local_safety_loop" || key == "hv_trip" ||
         key == "hv_local_env" || key == "gas_overpressure" || key == "gas_underpressure";
}

}  // namespace

struct InstrumentCore::Impl {
  InstrumentCoreOptions opts{};
  InstrumentCorePorts ports{};

  ControlStatechart fsm{};
  GuardEvaluator guards{};
  SqliteInstrumentJournal journal{};

  mutable std::mutex state_mu;
  std::atomic<bool> running{false};
  std::atomic<bool> shutting_down_{false};
  std::atomic<bool> core_owns_active_daq_run{false};
  std::atomic<std::uint64_t> recipe_run_gen{0};

  DeploymentProfileDefinition active_profile{};
  std::map<std::string, RecipeDefinition> recipes{};
  struct ActiveRecipeSummaryView {
    std::string recipe_id{};
    std::string revision_id{"v1"};
    std::uint32_t step_index{0};
    std::uint32_t step_count{0};
    std::string current_step_id{};
    std::string current_step_type{};
    double progress_ratio{0.0};
    std::string message{};
  } active_recipe{};

  StationHealthObservation latest_obs{};
  DaqPortStatus latest_daq{};
  BypassInfo bypass{};
  std::chrono::steady_clock::time_point bypass_deadline{};
  std::set<std::string> raised_alarm_ids{};
  std::unordered_map<std::string, DomainLeaseInfo> domain_leases{};
  std::uint64_t threshold_epoch_id{0};
  std::uint64_t geometry_epoch_id{1};

  JournalObserver journal_obs{};
  StatusObserver status_obs{};
  LegacyEventObserver legacy_obs{};

  // Private Asio strand + dedicated async worker threads (zero strand blocking!).
  std::unique_ptr<asio::io_context> io_ctx{};
  std::unique_ptr<asio::executor_work_guard<asio::io_context::executor_type>> work_guard{};
  std::unique_ptr<asio::strand<asio::io_context::executor_type>> strand{};
  std::unique_ptr<asio::steady_timer> tick_timer{};
  std::unique_ptr<asio::steady_timer> lease_timer{};
  std::thread strand_thread{};

  std::unique_ptr<asio::io_context> worker_io{};
  std::unique_ptr<asio::executor_work_guard<asio::io_context::executor_type>> worker_guard{};
  std::vector<std::thread> worker_threads{};
  std::condition_variable recipe_cv{};

  Impl(InstrumentCoreOptions options, InstrumentCorePorts p)
      : opts(std::move(options)), ports(std::move(p)) {
    RegisterBuiltinRecipeComponents();
    if (!FindBuiltinDeploymentProfile(opts.active_deployment_profile, active_profile)) {
      (void)FindBuiltinDeploymentProfile("field_tbm", active_profile);
    }
    if (!opts.default_recipe_id.empty()) {
      active_profile.default_recipe = opts.default_recipe_id;
    }
    if (opts.startup_baseline_override) {
      active_profile.startup_baseline = opts.startup_baseline_value;
    }
    if (opts.adopt_if_running_override) {
      active_profile.adopt_if_running = opts.adopt_if_running_value;
    }
    for (auto& r : BuiltinRecipes()) {
      recipes.emplace(r.recipe_id, std::move(r));
    }
  }

  IDomainPort* ResolveDomainPort(std::string_view domain) const {
    if (domain == "hv") return ports.hv.get();
    if (domain == "lv") return ports.lv.get();
    if (domain == "gas") return ports.gas.get();
    if (domain == "env/internal" || domain == "env") return ports.env_internal.get();
    if (domain == "env/external") return ports.env_external.get();
    if (domain == "vibration/internal" || domain == "vibration") {
      return ports.vibration_internal.get();
    }
    if (domain == "vibration/external") return ports.vibration_external.get();
    if (domain == "pose") return ports.pose.get();
    if (domain == "regime") return ports.regime.get();
    return nullptr;
  }

  bool IsDomainEnabledInProfileLocked(std::string_view domain) const {
    if (active_profile.enabled_domains.empty()) return true;
    return active_profile.enabled_domains.count(std::string(domain)) > 0U ||
           (domain == "env" && active_profile.enabled_domains.count("env/internal") > 0U) ||
           (domain == "vibration" &&
            active_profile.enabled_domains.count("vibration/internal") > 0U);
  }

  void PostWorker(std::function<void()> fn) {
    if (worker_io && !shutting_down_.load(std::memory_order_acquire)) {
      asio::post(*worker_io, std::move(fn));
    }
  }

  void RecordTransitionAndNotify(const muon::v1::TransitionRecord& tr,
                                 const std::string& summary) {
    muon::v1::JournalEntry je;
    je.set_kind(muon::v1::JOURNAL_ENTRY_KIND_STATE_TRANSITION);
    je.set_principal(tr.principal());
    je.set_role(muon::v1::ROLE_KIND_SERVICE);
    je.set_verb(tr.trigger_event());
    je.set_target(opts.identity.instance_id);
    je.set_accepted(true);
    je.set_summary(summary.empty() ? tr.reason() : summary);
    *je.mutable_transition() = tr;
    (void)journal.Append(std::move(je));
  }

  void NotifyLegacyEvent(const std::string& type,
                         const std::string& severity,
                         const std::string& message,
                         const std::string& data_json = "{}") {
    LegacyEventObserver cb;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      cb = legacy_obs;
    }
    if (cb) {
      CoreEventNotification n{};
      n.legacy_event_type = type;
      n.severity = severity;
      n.message = message;
      n.data_json = data_json;
      n.emit_legacy_cloud_event = true;
      cb(n);
    }
  }

  void NotifyStatus() {
    StatusObserver cb;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      cb = status_obs;
    }
    if (cb) {
      cb(BuildStatus());
    }
  }

  muon::v1::InstrumentStatus BuildStatus() const {
    const StatechartSnapshot fs = fsm.Snapshot();
    muon::v1::InstrumentStatus out;

    auto* id = out.mutable_identity();
    id->set_domain("instrument");
    id->set_instance_id(opts.identity.instance_id);
    id->set_target_id(opts.identity.station_id);
    id->set_git_sha(opts.identity.git_sha);
    id->set_contract_version(3U);

    if (fs.safety == muon::v1::SAFETY_STATE_INTERLOCKED ||
        fs.safety == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN ||
        fs.lifecycle == muon::v1::LIFECYCLE_STATE_FAULT) {
      out.set_health(muon::v1::HEALTH_FAULT);
    } else if (fs.safety == muon::v1::SAFETY_STATE_DEGRADED ||
               fs.safety == muon::v1::SAFETY_STATE_BYPASSED ||
               fs.lifecycle == muon::v1::LIFECYCLE_STATE_PAUSED ||
               fs.lifecycle == muon::v1::LIFECYCLE_STATE_ROLLING_BACK) {
      out.set_health(muon::v1::HEALTH_DEGRADED);
    } else {
      out.set_health(muon::v1::HEALTH_OK);
    }

    *out.mutable_observed_at() = MakeTimestampProto();
    out.set_safety(fs.safety);
    out.set_lifecycle(fs.lifecycle);

    auto* auth = out.mutable_authority();
    auth->set_kind(fs.authority_detail.kind);
    auth->set_principal(fs.authority_detail.principal);
    if (fs.authority_detail.since_utc_ns > 0) {
      auth->mutable_since()->set_utc_ns(
          static_cast<std::uint64_t>(fs.authority_detail.since_utc_ns));
    }
    if (fs.authority_detail.expires_utc_ns > 0) {
      auth->mutable_expires_at()->set_utc_ns(
          static_cast<std::uint64_t>(fs.authority_detail.expires_utc_ns));
    }
    for (const auto& sc : fs.authority_detail.scopes) {
      auth->add_scopes(sc);
    }
    auth->set_auto_revert_enabled(fs.authority_detail.auto_revert_enabled);
    auth->set_remaining_ttl_seconds(fs.authority_detail.ttl_seconds);
    auth->set_generation(fs.authority_detail.generation);

    auto* ctx = out.mutable_context();
    if (fs.context.noise_level == "extreme") {
      ctx->set_noise_level(muon::v1::NOISE_LEVEL_EXTREME);
    } else if (fs.context.noise_level == "elevated" ||
               fs.context.noise_level == "elevated_coherent" ||
               fs.context.noise_level == "excavating") {
      ctx->set_noise_level(muon::v1::NOISE_LEVEL_ELEVATED_COHERENT);
    } else {
      ctx->set_noise_level(muon::v1::NOISE_LEVEL_QUIET);
    }
    if (fs.context.motion_state == "moving" || fs.context.motion_state == "vibration_moving") {
      ctx->set_motion_state(muon::v1::MOTION_STATE_MOVING);
    } else {
      ctx->set_motion_state(muon::v1::MOTION_STATE_STATIONARY);
    }
    ctx->set_regime_label(fs.context.regime_label);
    if (fs.context.origin_tier == "official_log") {
      ctx->set_origin_tier(muon::v1::ORIGIN_TIER_OFFICIAL_LOG);
    } else if (fs.context.origin_tier == "external_sensor" ||
               fs.context.origin_tier == "regimed") {
      ctx->set_origin_tier(muon::v1::ORIGIN_TIER_EXTERNAL_SENSOR);
    } else if (fs.context.origin_tier == "holdover") {
      ctx->set_origin_tier(muon::v1::ORIGIN_TIER_HOLDOVER);
    } else {
      ctx->set_origin_tier(muon::v1::ORIGIN_TIER_MUON_INTRINSIC);
    }
    ctx->set_confidence(fs.context.regime_authoritative ? 1.0 : 0.7);
    ctx->set_disagreement_active(fs.context.disagreement_active);

    for (const auto pr : fs.pause_reasons) {
      out.add_pause_reasons(pr);
    }

    auto* flt = out.mutable_fault();
    flt->set_latched(fs.fault.latched);
    flt->set_cause(fs.fault.cause);
    flt->set_detail(fs.fault.detail);
    if (fs.fault.latched_utc_ns > 0) {
      flt->mutable_latched_at()->set_utc_ns(static_cast<std::uint64_t>(fs.fault.latched_utc_ns));
    }
    flt->set_requires_safety_ack(fs.fault.requires_safety_ack);
    flt->set_requires_fault_reset(fs.fault.requires_fault_reset);

    std::string daq_state;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      daq_state = latest_daq.state;

      auto* mb = out.mutable_maintenance_bypass();
      mb->set_active(bypass.active);
      mb->set_reason(bypass.reason);
      mb->set_issued_by(bypass.issued_by);
      if (bypass.active && bypass_deadline != std::chrono::steady_clock::time_point{}) {
        const auto now = std::chrono::steady_clock::now();
        const double rem = now < bypass_deadline
                               ? std::chrono::duration<double>(bypass_deadline - now).count()
                               : 0.0;
        mb->set_remaining_seconds(rem);
      }
      for (const auto& s : bypass.scopes) mb->add_scopes(s);

      auto* prof = out.mutable_profile();
      prof->set_profile_id(active_profile.profile_id);
      prof->set_revision_id("v1");
      prof->set_product(active_profile.product);
      prof->set_label(active_profile.label);

      if (!active_recipe.recipe_id.empty()) {
        auto* rec = out.mutable_active_recipe();
        rec->set_recipe_id(active_recipe.recipe_id);
        rec->set_revision_id(active_recipe.revision_id);
        rec->set_step_index(active_recipe.step_index);
        rec->set_step_count(active_recipe.step_count);
        rec->set_current_step_id(active_recipe.current_step_id);
        rec->set_current_step_type(active_recipe.current_step_type);
        rec->set_progress_ratio(active_recipe.progress_ratio);
        rec->set_message(active_recipe.message);
      }

      out.set_campaign_id(opts.identity.campaign_id);
      out.set_current_run_id(latest_daq.current_run_id);
      out.set_threshold_epoch_id(threshold_epoch_id);
      out.set_geometry_epoch_id(geometry_epoch_id);
    }

    for (const auto& d : fs.degraded_domains) out.add_degraded_domains(d);
    for (const auto& f : fs.fault_domains) out.add_fault_domains(f);

    out.set_journal_seq(journal.LatestSeq());
    for (auto& aa : guards.BuildAllowedActions(fs, daq_state)) {
      *out.add_allowed_actions() = std::move(aa);
    }
    for (auto& al : journal.ActiveAlarms()) {
      *out.add_alarms() = std::move(al);
    }
    return out;
  }

  std::vector<ActiveHazardInfo> FilterActiveHazardsLocked(
      const std::vector<ActiveHazardInfo>& raw,
      std::vector<ActiveHazardInfo>& bypassed_out) const {
    std::vector<ActiveHazardInfo> effective;
    const auto now = std::chrono::steady_clock::now();
    const bool bypass_on = bypass.active && now < bypass_deadline;
    for (const auto& h : raw) {
      if (active_profile.disabled_hazards.count(h.key) > 0U) {
        continue;
      }
      if (bypass_on && h.bypassable && !IsSafetyHazardNonBypassable(h.key) &&
          ScopeCoversKey(bypass.scopes, h.key)) {
        bypassed_out.push_back(h);
        continue;
      }
      effective.push_back(h);
    }
    return effective;
  }

  std::string CurrentDaqState() const {
    if (ports.daq) {
      const auto ds = ports.daq->GetStatus();
      if (ds.ok && !ds.state.empty()) {
        std::lock_guard<std::mutex> lk(state_mu);
        const_cast<DaqPortStatus&>(latest_daq) = ds;
        return ds.state;
      }
    }
    std::lock_guard<std::mutex> lk(state_mu);
    return latest_daq.state;
  }

  bool WaitDaqSettledInternal(std::uint32_t timeout_ms, std::string* final_state_out) const {
    if (!ports.daq) {
      if (final_state_out) *final_state_out = "idle";
      return true;
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (true) {
      const auto ds = ports.daq->GetStatus();
      {
        std::lock_guard<std::mutex> lk(state_mu);
        const_cast<DaqPortStatus&>(latest_daq) = ds;
      }
      if (final_state_out) *final_state_out = ds.state;
      if (!ds.ok || !IsDaqTransitionalState(ds.state)) {
        return ds.ok;
      }
      if (shutting_down_.load(std::memory_order_acquire) ||
          std::chrono::steady_clock::now() >= deadline) {
        return false;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
  }

  void EnsureAllDomainLeases(bool acquire_missing) {
    bool need_leases = false;
    std::unordered_map<std::string, DomainLeaseInfo> snapshot_leases;
    std::string holder;
    std::uint32_t ttl = 30U;
    std::set<std::string> enabled_domains;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      need_leases = opts.require_lease_for_domains && active_profile.require_domain_leases;
      if (!need_leases) return;
      snapshot_leases = domain_leases;
      holder = opts.identity.instance_id;
      ttl = std::max<std::uint32_t>(10U, opts.domain_lease_ttl_seconds);
      enabled_domains = active_profile.enabled_domains;
    }

    auto is_dom_enabled = [&enabled_domains](std::string_view d) {
      if (enabled_domains.empty()) return true;
      return enabled_domains.count(std::string(d)) > 0U ||
             (d == "env" && enabled_domains.count("env/internal") > 0U) ||
             (d == "vibration" && enabled_domains.count("vibration/internal") > 0U);
    };

    if (ports.daq && is_dom_enabled("daq")) {
      auto& info = snapshot_leases["daq"];
      if (!info.active && acquire_missing) {
        auto acq = ports.daq->AcquireLease(holder, ttl, info.token);
        if (acq.ok) info = std::move(acq);
      } else if (info.active) {
        auto ren = ports.daq->RenewLease(info.token, ttl);
        if (ren.ok) info = std::move(ren);
        else if (acquire_missing) {
          auto acq = ports.daq->AcquireLease(holder, ttl, info.token);
          if (acq.ok) info = std::move(acq);
          else info.active = false;
        }
      }
    }

    const std::vector<std::string> dom_names = {
        "hv", "lv", "gas", "pose", "vibration/internal", "vibration/external",
        "env/internal", "env/external", "regime"};
    for (const auto& dn : dom_names) {
      IDomainPort* dp = ResolveDomainPort(dn);
      if (dp == nullptr || !is_dom_enabled(dn)) continue;
      auto& info = snapshot_leases[dn];
      if (!info.active && acquire_missing) {
        auto acq = dp->ManageLease(muon::v1::LEASE_ACTION_ACQUIRE, holder, ttl, info.token,
                                   "instrument_core_lease");
        if (acq.ok) info = std::move(acq);
      } else if (info.active) {
        auto ren = dp->ManageLease(muon::v1::LEASE_ACTION_RENEW, holder, ttl, info.token,
                                   "instrument_core_renew");
        if (ren.ok) info = std::move(ren);
        else if (acquire_missing) {
          auto acq = dp->ManageLease(muon::v1::LEASE_ACTION_ACQUIRE, holder, ttl, info.token,
                                     "instrument_core_reacquire");
          if (acq.ok) info = std::move(acq);
          else info.active = false;
        }
      }
    }

    std::lock_guard<std::mutex> lk(state_mu);
    for (auto& [k, v] : snapshot_leases) {
      domain_leases[k] = std::move(v);
    }
  }

  void ReleaseAllDomainLeases() {
    std::unordered_map<std::string, DomainLeaseInfo> copy;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      copy.swap(domain_leases);
    }
    for (const auto& [dn, info] : copy) {
      if (!info.active || info.token.empty()) continue;
      if (dn == "daq") {
        if (ports.daq) (void)ports.daq->ReleaseLease(info.token);
      } else if (IDomainPort* dp = ResolveDomainPort(dn)) {
        (void)dp->ManageLease(muon::v1::LEASE_ACTION_RELEASE, info.holder, 0U, info.token,
                              "shutdown");
      }
    }
  }

  void DispatchSafetyPreemptToDomains(muon::v1::SafetyPreemptionVerb verb,
                                      const std::string& actor,
                                      const std::string& reason) {
    auto dispatch_one = [verb, actor, reason](const std::shared_ptr<IDomainPort>& dp) {
      if (dp) (void)dp->SafetyPreempt(verb, actor, reason);
    };
    dispatch_one(ports.hv);
    dispatch_one(ports.lv);
    dispatch_one(ports.gas);
    if (ports.daq) {
      std::string daq_tok;
      {
        std::lock_guard<std::mutex> lk(state_mu);
        const auto it = domain_leases.find("daq");
        if (it != domain_leases.end()) daq_tok = it->second.token;
      }
      if (verb == muon::v1::SAFETY_PREEMPTION_ABORT) {
        (void)ports.daq->Abort(daq_tok);
      } else {
        (void)ports.daq->Stop(daq_tok);
      }
      core_owns_active_daq_run.store(false, std::memory_order_release);
    }
  }

  void StopDaqOwnedRun(std::uint32_t timeout_ms) {
    if (!ports.daq || !core_owns_active_daq_run.load(std::memory_order_acquire)) {
      return;
    }
    std::string daq_tok;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      const auto it = domain_leases.find("daq");
      if (it != domain_leases.end()) daq_tok = it->second.token;
    }
    (void)WaitDaqSettledInternal(timeout_ms, nullptr);
    (void)ports.daq->Stop(daq_tok);
    (void)WaitDaqSettledInternal(timeout_ms, nullptr);
    core_owns_active_daq_run.store(false, std::memory_order_release);
  }

  void RunRecipeAsync(std::uint64_t gen, RecipeDefinition recipe, bool startup_bl, bool adopt_run) {
    const std::size_t nsteps = recipe.steps.size();
    EnsureAllDomainLeases(/*acquire_missing=*/true);
    std::string daq_tok;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      const auto it = domain_leases.find("daq");
      if (it != domain_leases.end()) daq_tok = it->second.token;
    }

    auto sleep_interruptible = [&](double seconds) -> bool {
      const auto end =
          std::chrono::steady_clock::now() +
          std::chrono::milliseconds(static_cast<std::int64_t>(seconds * 1000.0));
      while (std::chrono::steady_clock::now() < end) {
        if (shutting_down_.load(std::memory_order_acquire) ||
            recipe_run_gen.load(std::memory_order_acquire) != gen) {
          return false;
        }
        const auto st = fsm.Snapshot();
        if (st.lifecycle == muon::v1::LIFECYCLE_STATE_IDLE ||
            st.lifecycle == muon::v1::LIFECYCLE_STATE_FAULT) {
          return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      }
      return !shutting_down_.load(std::memory_order_acquire) &&
             recipe_run_gen.load(std::memory_order_acquire) == gen;
    };

    for (std::size_t idx = 0; idx < nsteps; ++idx) {
      if (shutting_down_.load(std::memory_order_acquire) ||
          recipe_run_gen.load(std::memory_order_acquire) != gen) {
        return;
      }
      const auto& step = recipe.steps[idx];
      {
        std::lock_guard<std::mutex> lk(state_mu);
        active_recipe.recipe_id = recipe.recipe_id;
        active_recipe.revision_id = recipe.revision_id;
        active_recipe.step_index = static_cast<std::uint32_t>(idx);
        active_recipe.step_count = static_cast<std::uint32_t>(nsteps);
        active_recipe.current_step_id = step.step_id;
        active_recipe.current_step_type = step.step_type;
        active_recipe.progress_ratio =
            nsteps > 0 ? static_cast<double>(idx) / static_cast<double>(nsteps) : 0.0;
        active_recipe.message = "Executing step " + step.step_id;
      }

      {
        muon::v1::JournalEntry je;
        je.set_kind(muon::v1::JOURNAL_ENTRY_KIND_RECIPE_STEP);
        je.set_principal(fsm.Snapshot().authority_detail.principal);
        je.set_role(muon::v1::ROLE_KIND_SERVICE);
        je.set_verb("step_started");
        je.set_target(recipe.recipe_id + ":" + step.step_id);
        je.set_accepted(true);
        je.set_summary("Recipe step started: " + step.step_type);
        (void)journal.Append(std::move(je));
      }

      Json params = Json::object();
      try {
        if (!step.params_json.empty()) params = Json::parse(step.params_json);
      } catch (...) {
      }

      if (step.step_type == "condition_check") {
        const auto s = fsm.Snapshot();
        if (params.value("require_safety_normal", true) &&
            (s.safety == muon::v1::SAFETY_STATE_INTERLOCKED ||
             s.safety == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN)) {
          muon::v1::TransitionRecord tr;
          if (fsm.LatchFault(muon::v1::FAULT_CAUSE_RECIPE_FAILURE,
                             "Condition check failed: safety interlocked", true, &tr)) {
            RecordTransitionAndNotify(tr, "Recipe precondition safety failure");
          }
          NotifyStatus();
          return;
        }
      } else if (step.step_type == "delay_wait") {
        const double d_s = params.value("duration_s", 1.0);
        if (!sleep_interruptible(d_s)) return;
      } else if (step.step_type == "pedestal_calib") {
        const bool skip_if_off = params.value("skip_if_startup_disabled", true);
        if (skip_if_off && !startup_bl) {
          continue;
        }
        muon::v1::TransitionRecord tr;
        if (fsm.EnterCalibrating(step.step_id, "Running 0x0F baseline pedestal calibration", &tr)) {
          RecordTransitionAndNotify(tr, "Entered Calibrating for " + step.step_id);
        }
        NotifyStatus();
        if (ports.daq) {
          (void)WaitDaqSettledInternal(5000U, nullptr);
          DaqPortConfigureParams cp{};
          cp.work_mode = "baseline";
          cp.run_type = "baseline_calib";
          cp.campaign_id = opts.identity.campaign_id;
          cp.target_id = opts.identity.station_id;
          (void)ports.daq->Connect(daq_tok);
          (void)WaitDaqSettledInternal(5000U, nullptr);
          (void)ports.daq->Configure(cp, daq_tok);
          (void)WaitDaqSettledInternal(5000U, nullptr);
          (void)ports.daq->Start(daq_tok);
          core_owns_active_daq_run.store(true, std::memory_order_release);
          (void)WaitDaqSettledInternal(5000U, nullptr);
          if (!sleep_interruptible(0.15)) return;
          (void)ports.daq->Stop(daq_tok);
          core_owns_active_daq_run.store(false, std::memory_order_release);
          (void)WaitDaqSettledInternal(5000U, nullptr);
        }
      } else if (step.step_type == "canary_verify") {
        if (!startup_bl && adopt_run && ports.daq) {
          const auto ds = ports.daq->GetStatus();
          if (ds.ok && ds.state == "running") {
            continue;
          }
        }
        muon::v1::TransitionRecord tr;
        if (fsm.EnterVerifying(step.step_id, "Verifying candidate trigger thresholds", &tr)) {
          RecordTransitionAndNotify(tr, "Entered Verifying for " + step.step_id);
        }
        NotifyStatus();
        if (!sleep_interruptible(0.1)) return;
      } else if (step.step_type == "daq_start") {
        const bool eff_adopt = adopt_run || params.value("adopt_if_running", false);
        if (ports.daq) {
          std::string settled_state;
          (void)WaitDaqSettledInternal(
              static_cast<std::uint32_t>(params.value("settle_timeout_s", 15.0) * 1000.0),
              &settled_state);
          const auto cur = ports.daq->GetStatus();
          if (eff_adopt && cur.ok && cur.state == "running") {
            // Adopt pre-existing live DAQ run cleanly WITHOUT owning its stop lifecycle!
            core_owns_active_daq_run.store(false, std::memory_order_release);
            muon::v1::TransitionRecord tr;
            if (fsm.EnterAcquiring(step.step_id, "Adopted active live DAQ cosmic run", &tr)) {
              RecordTransitionAndNotify(tr, "Adopted running DAQ cosmic acquisition");
            }
            NotifyStatus();
          } else {
            DaqPortConfigureParams cp{};
            cp.work_mode = params.value("work_mode", std::string{"cosmic"});
            cp.run_type = params.value("run_type", std::string{"cosmic"});
            cp.campaign_id = opts.identity.campaign_id;
            cp.target_id = opts.identity.station_id;
            (void)ports.daq->Connect(daq_tok);
            (void)WaitDaqSettledInternal(5000U, nullptr);
            (void)ports.daq->Configure(cp, daq_tok);
            (void)WaitDaqSettledInternal(5000U, nullptr);
            const auto sr = ports.daq->Start(daq_tok);
            (void)WaitDaqSettledInternal(5000U, nullptr);
            if (!sr.ok) {
              muon::v1::TransitionRecord tr;
              if (fsm.LatchFault(muon::v1::FAULT_CAUSE_RECIPE_FAILURE,
                                 "DAQ start failed: " + sr.message, false, &tr)) {
                RecordTransitionAndNotify(tr, "DAQ start failed");
              }
              NotifyStatus();
              return;
            }
            core_owns_active_daq_run.store(true, std::memory_order_release);
            muon::v1::TransitionRecord tr;
            if (fsm.EnterAcquiring(step.step_id, "Started cosmic DAQ acquisition", &tr)) {
              RecordTransitionAndNotify(tr, "DAQ acquisition started");
            }
            NotifyStatus();
          }
        } else {
          muon::v1::TransitionRecord tr;
          if (fsm.EnterAcquiring(step.step_id, "Acquisition active", &tr)) {
            RecordTransitionAndNotify(tr, "Entered Acquiring");
          }
          NotifyStatus();
        }
      } else if (step.step_type == "daq_acquire") {
        muon::v1::TransitionRecord tr;
        if (fsm.EnterAcquiring(step.step_id, "Supervising acquisition", &tr)) {
          RecordTransitionAndNotify(tr, "Supervising continuous acquisition");
        }
        NotifyStatus();
        const bool cont = params.value("continuous", recipe.continuous);
        if (cont) {
          {
            std::lock_guard<std::mutex> lk(state_mu);
            active_recipe.progress_ratio = 1.0;
            active_recipe.message = "Continuous acquisition active";
          }
          NotifyStatus();
          while (!shutting_down_.load(std::memory_order_acquire) &&
                 recipe_run_gen.load(std::memory_order_acquire) == gen) {
            const auto st = fsm.Snapshot();
            if (st.lifecycle == muon::v1::LIFECYCLE_STATE_IDLE ||
                st.lifecycle == muon::v1::LIFECYCLE_STATE_FAULT) {
              return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
          }
          return;
        } else {
          const double dur = params.value("duration_s", 10.0);
          if (!sleep_interruptible(dur)) return;
        }
      } else if (step.step_type == "daq_stop") {
        StopDaqOwnedRun(
            static_cast<std::uint32_t>(params.value("settle_timeout_s", 15.0) * 1000.0));
      } else if (step.step_type == "hv_ramp_to" && ports.hv &&
                 IsDomainEnabledInProfileLocked("hv")) {
        std::string hv_tok;
        {
          std::lock_guard<std::mutex> lk(state_mu);
          const auto it = domain_leases.find("hv");
          if (it != domain_leases.end()) hv_tok = it->second.token;
        }
        muon::v1::DomainCommandRequest dcmd;
        dcmd.set_instance_id("hv");
        dcmd.set_reason("recipe:" + step.step_id);
        auto* hc = dcmd.mutable_hv_set_channel();
        hc->set_channel_id("all");
        hc->set_enable(true);
        hc->set_setpoint_v(params.value("voltage_v", 850.0));
        (void)ports.hv->ExecuteDomainCommand(dcmd, hv_tok);
      } else if (step.step_type == "lv_set" && ports.lv && IsDomainEnabledInProfileLocked("lv")) {
        std::string lv_tok;
        {
          std::lock_guard<std::mutex> lk(state_mu);
          const auto it = domain_leases.find("lv");
          if (it != domain_leases.end()) lv_tok = it->second.token;
        }
        muon::v1::DomainCommandRequest dcmd;
        dcmd.set_instance_id("lv");
        dcmd.set_reason("recipe:" + step.step_id);
        auto* lc = dcmd.mutable_lv_set_rail();
        lc->set_rail_id(params.value("rail", std::string{"all"}));
        lc->set_enable(params.value("enable", true));
        (void)ports.lv->ExecuteDomainCommand(dcmd, lv_tok);
      } else if (step.step_type == "gas_flow" && ports.gas &&
                 IsDomainEnabledInProfileLocked("gas")) {
        std::string gas_tok;
        {
          std::lock_guard<std::mutex> lk(state_mu);
          const auto it = domain_leases.find("gas");
          if (it != domain_leases.end()) gas_tok = it->second.token;
        }
        muon::v1::DomainCommandRequest dcmd;
        dcmd.set_instance_id("gas");
        dcmd.set_reason("recipe:" + step.step_id);
        auto* gc = dcmd.mutable_gas_set_flow();
        gc->set_flow_set_sccm(params.value("flow_sccm", 40.0));
        (void)ports.gas->ExecuteDomainCommand(dcmd, gas_tok);
      }
    }

    if (shutting_down_.load(std::memory_order_acquire) ||
        recipe_run_gen.load(std::memory_order_acquire) != gen) {
      return;
    }

    {
      std::lock_guard<std::mutex> lk(state_mu);
      active_recipe = {};
    }
    muon::v1::TransitionRecord tr;
    if (fsm.ReturnToIdle("Recipe '" + recipe.recipe_id + "' completed", &tr)) {
      RecordTransitionAndNotify(tr, "Recipe completed normally");
    }
    NotifyStatus();
  }

  void ScheduleTick(std::chrono::milliseconds delay) {
    if (!tick_timer || shutting_down_.load(std::memory_order_acquire)) return;
    tick_timer->expires_after(delay);
    tick_timer->async_wait([this](const asio::error_code& ec) {
      if (ec || shutting_down_.load(std::memory_order_acquire)) return;
      muon::v1::TransitionRecord tr;
      if (fsm.TickAuthorityTtl(&tr)) {
        RecordTransitionAndNotify(tr, "Authority TTL expired; auto-reverted to AUTONOMOUS");
        NotifyStatus();
      }
      {
        std::lock_guard<std::mutex> lk(state_mu);
        if (bypass.active && bypass_deadline != std::chrono::steady_clock::time_point{} &&
            std::chrono::steady_clock::now() >= bypass_deadline) {
          bypass = {};
          bypass_deadline = {};
        }
      }
      ScheduleTick(std::chrono::milliseconds(opts.poll_interval_ms));
    });
  }

  void ScheduleLeaseRenew() {
    if (!lease_timer || shutting_down_.load(std::memory_order_acquire)) return;
    const std::uint32_t ttl_s = std::max<std::uint32_t>(10U, opts.domain_lease_ttl_seconds);
    const std::uint32_t period_s = std::max<std::uint32_t>(3U, ttl_s / 3U);
    lease_timer->expires_after(std::chrono::seconds(period_s));
    lease_timer->async_wait([this](const asio::error_code& ec) {
      if (ec || shutting_down_.load(std::memory_order_acquire)) return;
      PostWorker([this]() { EnsureAllDomainLeases(/*acquire_missing=*/false); });
      ScheduleLeaseRenew();
    });
  }
};

InstrumentCore::InstrumentCore(InstrumentCoreOptions options, InstrumentCorePorts ports)
    : impl_(std::make_unique<Impl>(std::move(options), std::move(ports))) {
  impl_->journal.SetEntryCallback([this](const muon::v1::JournalEntry& je) {
    JournalObserver obs;
    {
      std::lock_guard<std::mutex> lk(impl_->state_mu);
      obs = impl_->journal_obs;
    }
    if (obs) obs(je);
  });
}

InstrumentCore::~InstrumentCore() { Shutdown(); }

bool InstrumentCore::Start(std::string& error_out) {
  if (impl_->running.load(std::memory_order_acquire)) {
    return true;
  }
  impl_->shutting_down_.store(false, std::memory_order_release);

  JournalOpenOptions jopts{};
  jopts.max_rows = impl_->opts.journal_max_rows;
  if (!impl_->opts.journal_db_path.empty()) {
    jopts.db_path = impl_->opts.journal_db_path;
  } else if (!impl_->opts.work_dir.empty()) {
    jopts.db_path = impl_->opts.work_dir + "/instrument_journal.db";
  } else {
    jopts.db_path = ":memory:";
  }
  if (!impl_->journal.Open(jopts, error_out)) {
    return false;
  }

  impl_->io_ctx = std::make_unique<asio::io_context>();
  impl_->work_guard =
      std::make_unique<asio::executor_work_guard<asio::io_context::executor_type>>(
          asio::make_work_guard(*impl_->io_ctx));
  impl_->strand = std::make_unique<asio::strand<asio::io_context::executor_type>>(
      asio::make_strand(*impl_->io_ctx));
  impl_->tick_timer = std::make_unique<asio::steady_timer>(*impl_->strand);
  impl_->lease_timer = std::make_unique<asio::steady_timer>(*impl_->strand);

  impl_->worker_io = std::make_unique<asio::io_context>();
  impl_->worker_guard =
      std::make_unique<asio::executor_work_guard<asio::io_context::executor_type>>(
          asio::make_work_guard(*impl_->worker_io));

  impl_->strand_thread = std::thread([this]() { impl_->io_ctx->run(); });
  for (int i = 0; i < 2; ++i) {
    impl_->worker_threads.emplace_back([this]() { impl_->worker_io->run(); });
  }

  impl_->ScheduleTick(std::chrono::milliseconds(impl_->opts.poll_interval_ms));
  impl_->ScheduleLeaseRenew();

  // Acquire core-held leases asynchronously on worker pool so Start() never blocks.
  impl_->PostWorker([this]() { impl_->EnsureAllDomainLeases(/*acquire_missing=*/true); });

  {
    std::string prof_id;
    std::string rec_id;
    {
      std::lock_guard<std::mutex> lk(impl_->state_mu);
      prof_id = impl_->active_profile.profile_id;
      rec_id = !impl_->active_recipe.recipe_id.empty() ? impl_->active_recipe.recipe_id
                                                      : impl_->active_profile.default_recipe;
    }
    muon::v1::JournalEntry je;
    je.set_kind(muon::v1::JOURNAL_ENTRY_KIND_CONFIG_CHANGE);
    je.set_principal(impl_->opts.identity.instance_id.empty()
                         ? std::string{"instrument_core"}
                         : impl_->opts.identity.instance_id);
    je.set_role(muon::v1::ROLE_KIND_SERVICE);
    je.set_verb("core_started");
    je.set_target(prof_id);
    je.set_accepted(true);
    je.set_summary("InstrumentCore started (profile=" + prof_id + ", recipe=" + rec_id + ")");
    (void)impl_->journal.Append(std::move(je));
  }

  impl_->running.store(true, std::memory_order_release);
  return true;
}

void InstrumentCore::Shutdown(const ShutdownOptions& opts) {
  if (!impl_->running.exchange(false, std::memory_order_acq_rel)) {
    impl_->journal.Close();
    return;
  }
  impl_->shutting_down_.store(true, std::memory_order_release);
  ++impl_->recipe_run_gen;

  if (impl_->tick_timer) {
    try {
      impl_->tick_timer->cancel();
    } catch (...) {
    }
  }
  if (impl_->lease_timer) {
    try {
      impl_->lease_timer->cancel();
    } catch (...) {
    }
  }
  if (impl_->work_guard) impl_->work_guard->reset();
  if (impl_->worker_guard) impl_->worker_guard->reset();

  // Wait for worker threads to finish BEFORE stopping DAQ / releasing leases.
  for (auto& wt : impl_->worker_threads) {
    if (wt.joinable()) wt.join();
  }
  impl_->worker_threads.clear();

  if (impl_->io_ctx) impl_->io_ctx->stop();
  if (impl_->strand_thread.joinable()) impl_->strand_thread.join();

  // Ownership-guarded DAQ shutdown (M3.4 fix):
  // NEVER stop a pre-existing or adopted live DAQ run that InstrumentCore did not start!
  if (impl_->ports.daq &&
      (impl_->core_owns_active_daq_run.load(std::memory_order_acquire) ||
       opts.stop_daq_even_if_unowned)) {
    std::string daq_tok;
    {
      std::lock_guard<std::mutex> lk(impl_->state_mu);
      const auto it = impl_->domain_leases.find("daq");
      if (it != impl_->domain_leases.end()) daq_tok = it->second.token;
    }
    (void)impl_->WaitDaqSettledInternal(opts.quiesce_timeout_ms, nullptr);
    (void)impl_->ports.daq->Stop(daq_tok);
    (void)impl_->WaitDaqSettledInternal(opts.quiesce_timeout_ms, nullptr);
    impl_->core_owns_active_daq_run.store(false, std::memory_order_release);
  }

  impl_->ReleaseAllDomainLeases();
  impl_->lease_timer.reset();
  impl_->tick_timer.reset();
  impl_->strand.reset();
  impl_->work_guard.reset();
  impl_->io_ctx.reset();
  impl_->worker_guard.reset();
  impl_->worker_io.reset();
  impl_->journal.Close();
}

bool InstrumentCore::is_running() const noexcept {
  return impl_->running.load(std::memory_order_acquire);
}

void InstrumentCore::SetJournalObserver(JournalObserver cb) {
  std::lock_guard<std::mutex> lk(impl_->state_mu);
  impl_->journal_obs = std::move(cb);
}

void InstrumentCore::SetStatusObserver(StatusObserver cb) {
  std::lock_guard<std::mutex> lk(impl_->state_mu);
  impl_->status_obs = std::move(cb);
}

void InstrumentCore::SetLegacyEventObserver(LegacyEventObserver cb) {
  std::lock_guard<std::mutex> lk(impl_->state_mu);
  impl_->legacy_obs = std::move(cb);
}

void InstrumentCore::OnStationObservation(const StationHealthObservation& obs) {
  std::vector<ActiveHazardInfo> effective_hazards;
  std::vector<ActiveHazardInfo> bypassed_hazards;
  BypassInfo bypass_copy{};
  std::set<std::string> newly_raised;
  std::vector<std::string> cleared_alarm_ids;

  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    impl_->latest_obs = obs;
    effective_hazards = impl_->FilterActiveHazardsLocked(obs.hazards, bypassed_hazards);
    bypass_copy = impl_->bypass;

    std::set<std::string> active_keys;
    for (const auto& h : effective_hazards) {
      active_keys.insert(h.key);
      if (impl_->raised_alarm_ids.insert(h.key).second) {
        newly_raised.insert(h.key);
      }
    }
    for (auto it = impl_->raised_alarm_ids.begin(); it != impl_->raised_alarm_ids.end();) {
      if (active_keys.count(*it) == 0U) {
        cleared_alarm_ids.push_back(*it);
        it = impl_->raised_alarm_ids.erase(it);
      } else {
        ++it;
      }
    }
  }

  for (const auto& h : effective_hazards) {
    if (newly_raised.count(h.key) > 0U) {
      (void)impl_->journal.RaiseAlarm(
          h.key,
          h.hard_shutdown ? muon::v1::HEALTH_FAULT : muon::v1::HEALTH_DEGRADED,
          h.key, h.key, h.detail.empty() ? ("Safety hazard active: " + h.key) : h.detail, true);
    }
  }
  for (const auto& cid : cleared_alarm_ids) {
    (void)impl_->journal.ClearAlarmCondition(cid, "Hazard condition cleared");
  }

  ContextStateView csv{};
  csv.noise_level = obs.context_noise_level;
  csv.motion_state = obs.context_motion_state;
  csv.regime_label = obs.context_regime_label;
  csv.origin_tier = obs.context_origin_tier;
  csv.regime_authoritative = obs.regime_authoritative;
  csv.disagreement_active = obs.context_disagreement;
  csv.trigger_rate_1s_hz = obs.trigger_rate_1s_hz;
  csv.trigger_rate_10s_hz = obs.trigger_rate_10s_hz;
  (void)impl_->fsm.UpdateContext(csv);

  impl_->fsm.UpdateDegradedAndHazards(obs.degraded_domains, obs.fault_domains,
                                      bypassed_hazards, bypass_copy);

  if (!effective_hazards.empty()) {
    bool any_hard = false;
    std::string combined;
    for (const auto& h : effective_hazards) {
      if (h.hard_shutdown) any_hard = true;
      if (!combined.empty()) combined += "; ";
      combined += h.key + (h.detail.empty() ? "" : "(" + h.detail + ")");
    }
    muon::v1::TransitionRecord tr;
    const bool changed = impl_->fsm.RaiseSafetyInterlock(
        any_hard, /*explicit_preempt=*/false, combined, effective_hazards, &tr);
    if (changed) {
      impl_->RecordTransitionAndNotify(tr, "Hazard interlock: " + combined);
      if (obs.dispatch_domain_safety) {
        impl_->DispatchSafetyPreemptToDomains(
            any_hard ? muon::v1::SAFETY_PREEMPTION_ABORT
                     : muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY,
            "safety_supervisor", combined);
      }
    }
  } else {
    muon::v1::TransitionRecord tr;
    impl_->fsm.ClearSafetyIfRecovered("All physical hazards clear", &tr);
  }
}

muon::v1::InstrumentStatus InstrumentCore::GetStatus() const {
  return impl_->BuildStatus();
}

muon::v1::StationOverview InstrumentCore::GetOverview() const {
  muon::v1::StationOverview out;
  *out.mutable_instrument() = impl_->BuildStatus();
  std::lock_guard<std::mutex> lk(impl_->state_mu);
  for (const auto& ds : impl_->latest_obs.domain_snapshots) {
    *out.add_snapshots() = ds;
  }
  for (const auto& dsum : impl_->latest_obs.domain_summaries) {
    *out.add_domains() = dsum;
  }
  return out;
}

muon::v1::CapabilityDescriptor InstrumentCore::GetCapabilities() const {
  muon::v1::CapabilityDescriptor out;
  std::vector<muon::v1::ComponentDescriptor> comps;
  CollectRegisteredControlComponents(comps);
  if (impl_->ports.external_components_provider) {
    for (auto& ec : impl_->ports.external_components_provider()) {
      comps.push_back(std::move(ec));
    }
  }

  std::lock_guard<std::mutex> lk(impl_->state_mu);
  out.set_station_id(impl_->opts.identity.station_id);
  out.set_station_label(impl_->active_profile.label);
  out.set_gateway_version("3.0.0");
  out.set_product(impl_->active_profile.product);
  out.set_default_app(impl_->active_profile.default_app);
  for (const auto& a : impl_->active_profile.enabled_apps) out.add_enabled_apps(a);
  out.set_config_service_available(true);

  std::set<std::string> known = {"daq", "dqm", "regime", "lv", "hv", "gas",
                                 "env/internal", "env/external",
                                 "vibration/internal", "vibration/external", "pose"};
  for (const auto& dn : known) {
    const bool en = impl_->IsDomainEnabledInProfileLocked(dn);
    if (en) {
      out.add_equipped_services(dn);
    } else {
      out.add_unequipped_services(dn);
    }
    auto* dc = out.add_domains();
    dc->set_instance_id(dn);
    dc->set_kind(dn);
    dc->set_service(dn);
    dc->set_presence(en ? muon::v1::DOMAIN_PRESENCE_OPTIONAL : muon::v1::DOMAIN_PRESENCE_DISABLED);
    dc->set_equipped(en);
    dc->set_online(en);
  }
  for (auto& c : comps) {
    *out.add_registered_components() = std::move(c);
  }
  return out;
}

muon::v1::ListActionsResponse InstrumentCore::ListActions() const {
  muon::v1::ListActionsResponse rep;
  impl_->guards.FillListActions(impl_->fsm.Snapshot(), impl_->CurrentDaqState(), rep);
  return rep;
}

ControlActionOutcome InstrumentCore::RequestAuthority(
    const muon::v1::RequestAuthorityRequest& req,
    const std::string& caller_role,
    bool is_local_ipc) {
  if (req.kind() == muon::v1::AUTHORITY_KIND_BREAK_GLASS && !is_local_ipc) {
    ControlActionOutcome rej{};
    rej.ok = false;
    rej.status_code = 403;
    rej.error_code = "BREAK_GLASS_LOCAL_ONLY";
    rej.code = muon::v1::ERROR_CODE_BREAK_GLASS_LOCAL_ONLY;
    rej.message = "BREAK_GLASS authority is only permitted over local ipc:// peer sockets";
    rej.status = impl_->BuildStatus();
    return rej;
  }

  auto res = impl_->fsm.RequestAuthority(
      req.kind(), req.principal(), caller_role, req.ttl_seconds(),
      std::vector<std::string>(req.scopes().begin(), req.scopes().end()),
      req.preempt_existing(), req.reason());
  if (res.ok) {
    impl_->PostWorker([impl = impl_.get()]() { impl->EnsureAllDomainLeases(/*acquire_missing=*/true); });
    muon::v1::JournalEntry je;
    je.set_kind(req.kind() == muon::v1::AUTHORITY_KIND_BREAK_GLASS
                    ? muon::v1::JOURNAL_ENTRY_KIND_BREAK_GLASS
                    : muon::v1::JOURNAL_ENTRY_KIND_AUTHORITY_CHANGE);
    je.set_principal(req.principal().empty() ? "operator" : req.principal());
    je.set_role(muon::v1::ROLE_KIND_OPERATOR);
    je.set_verb("request_authority");
    je.set_target(ControlStatechart::ToString(req.kind()));
    je.set_accepted(true);
    je.set_summary(res.message);
    if (res.has_transition) *je.mutable_transition() = res.transition;
    (void)impl_->journal.Append(std::move(je));
    impl_->NotifyStatus();
  }
  res.status = impl_->BuildStatus();
  return res;
}

ControlActionOutcome InstrumentCore::ReleaseAuthority(
    const muon::v1::ReleaseAuthorityRequest& req,
    const std::string& principal) {
  const auto prev = impl_->fsm.Snapshot();
  auto res = impl_->fsm.ReleaseAuthority(req.authority_token(), req.reason(),
                                         prev.authority == muon::v1::AUTHORITY_KIND_BREAK_GLASS);
  if (res.ok) {
    muon::v1::JournalEntry je;
    je.set_kind(muon::v1::JOURNAL_ENTRY_KIND_AUTHORITY_CHANGE);
    je.set_principal(principal.empty() ? prev.authority_detail.principal : principal);
    je.set_role(muon::v1::ROLE_KIND_OPERATOR);
    je.set_verb("release_authority");
    je.set_target("autonomous");
    je.set_accepted(true);
    je.set_summary(res.message);
    if (res.has_transition) *je.mutable_transition() = res.transition;
    (void)impl_->journal.Append(std::move(je));
    impl_->NotifyStatus();
  }
  res.status = impl_->BuildStatus();
  return res;
}

ControlActionOutcome InstrumentCore::StartRecipe(
    const muon::v1::StartRecipeRequest& req,
    const std::string& principal) {
  RecipeDefinition chosen{};
  bool found = false;
  bool startup_bl = true;
  bool adopt_run = false;
  std::string rid = req.recipe_id();

  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    if (rid.empty()) rid = impl_->active_profile.default_recipe;
    const auto it = impl_->recipes.find(rid);
    if (it != impl_->recipes.end()) {
      chosen = it->second;
      found = true;
    }
    startup_bl = impl_->opts.startup_baseline_override
                     ? impl_->opts.startup_baseline_value
                     : impl_->active_profile.startup_baseline;
    adopt_run = impl_->opts.adopt_if_running_override
                    ? impl_->opts.adopt_if_running_value
                    : impl_->active_profile.adopt_if_running;
  }

  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  gctx.daq_state = impl_->CurrentDaqState();
  gctx.recipe_exists = found;
  gctx.authority_token = req.authority_token();
  const auto gdec = impl_->guards.Evaluate("StartRecipe", gctx);
  if (!gdec.allowed) {
    ControlActionOutcome rej{};
    rej.ok = false;
    rej.status_code = gdec.http_status;
    rej.code = gdec.error_code;
    rej.error_code = muon::v1::ErrorCode_Name(gdec.error_code);
    rej.message = gdec.reason;
    rej.status = impl_->BuildStatus();
    return rej;
  }

  muon::v1::TransitionRecord tr;
  if (!impl_->fsm.BeginPreparing(chosen.recipe_id, req.reason(), &tr)) {
    ControlActionOutcome rej{};
    rej.ok = false;
    rej.status_code = 409;
    rej.code = muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE;
    rej.error_code = "WRONG_LIFECYCLE_STATE";
    rej.message = "Unable to start recipe from current lifecycle/safety state";
    rej.status = impl_->BuildStatus();
    return rej;
  }

  const std::uint64_t gen = ++impl_->recipe_run_gen;
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    impl_->active_recipe.recipe_id = chosen.recipe_id;
    impl_->active_recipe.revision_id = chosen.revision_id;
    impl_->active_recipe.step_index = 0;
    impl_->active_recipe.step_count = static_cast<std::uint32_t>(chosen.steps.size());
    impl_->active_recipe.current_step_id =
        chosen.steps.empty() ? "" : chosen.steps.front().step_id;
    impl_->active_recipe.current_step_type =
        chosen.steps.empty() ? "" : chosen.steps.front().step_type;
    impl_->active_recipe.progress_ratio = 0.0;
    impl_->active_recipe.message = "Preparing recipe";
  }
  impl_->RecordTransitionAndNotify(tr, "Started recipe '" + chosen.recipe_id + "'");

  impl_->PostWorker([this, gen, chosen, startup_bl, adopt_run]() {
    impl_->RunRecipeAsync(gen, chosen, startup_bl, adopt_run);
  });

  muon::v1::JournalEntry cmd;
  cmd.set_kind(muon::v1::JOURNAL_ENTRY_KIND_COMMAND);
  cmd.set_principal(principal.empty() ? gctx.fsm.authority_detail.principal : principal);
  cmd.set_role(muon::v1::ROLE_KIND_OPERATOR);
  cmd.set_verb("start_recipe");
  cmd.set_target(chosen.recipe_id);
  cmd.set_accepted(true);
  cmd.set_summary("Started recipe '" + chosen.recipe_id + "'");
  (void)impl_->journal.Append(std::move(cmd));

  impl_->NotifyStatus();
  ControlActionOutcome out{};
  out.ok = true;
  out.status_code = 200;
  out.message = "Started recipe '" + chosen.recipe_id + "'";
  out.has_transition = true;
  out.transition = std::move(tr);
  out.status = impl_->BuildStatus();
  return out;
}

ControlActionOutcome InstrumentCore::StopRecipe(
    const muon::v1::StopRecipeRequest& req,
    const std::string& principal) {
  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  gctx.daq_state = impl_->CurrentDaqState();
  gctx.authority_token = req.authority_token();
  const auto gdec = impl_->guards.Evaluate("StopRecipe", gctx);
  if (!gdec.allowed) {
    ControlActionOutcome rej{};
    rej.ok = false;
    rej.status_code = gdec.http_status;
    rej.code = gdec.error_code;
    rej.error_code = muon::v1::ErrorCode_Name(gdec.error_code);
    rej.message = gdec.reason;
    rej.status = impl_->BuildStatus();
    return rej;
  }

  ++impl_->recipe_run_gen;
  impl_->StopDaqOwnedRun(3000U);
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    impl_->active_recipe = {};
  }

  muon::v1::TransitionRecord tr;
  (void)impl_->fsm.ReturnToIdle(req.reason().empty() ? "stop_recipe" : req.reason(), &tr);
  impl_->RecordTransitionAndNotify(tr, "Stopped recipe");

  muon::v1::JournalEntry cmd;
  cmd.set_kind(muon::v1::JOURNAL_ENTRY_KIND_COMMAND);
  cmd.set_principal(principal.empty() ? gctx.fsm.authority_detail.principal : principal);
  cmd.set_role(muon::v1::ROLE_KIND_OPERATOR);
  cmd.set_verb("stop_recipe");
  cmd.set_target(gctx.fsm.current_recipe_id);
  cmd.set_accepted(true);
  cmd.set_summary(req.reason().empty() ? "Stopped active recipe" : req.reason());
  (void)impl_->journal.Append(std::move(cmd));

  impl_->NotifyStatus();
  ControlActionOutcome out{};
  out.ok = true;
  out.status_code = 200;
  out.message = "Recipe stopped";
  out.has_transition = true;
  out.transition = std::move(tr);
  out.status = impl_->BuildStatus();
  return out;
}

ControlActionOutcome InstrumentCore::PauseRecipe(
    const muon::v1::PauseRecipeRequest& req,
    const std::string& principal) {
  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  gctx.daq_state = impl_->CurrentDaqState();
  gctx.authority_token = req.authority_token();
  const auto gdec = impl_->guards.Evaluate("PauseRecipe", gctx);
  if (!gdec.allowed) {
    ControlActionOutcome rej{};
    rej.ok = false;
    rej.status_code = gdec.http_status;
    rej.code = gdec.error_code;
    rej.error_code = muon::v1::ErrorCode_Name(gdec.error_code);
    rej.message = gdec.reason;
    rej.status = impl_->BuildStatus();
    return rej;
  }

  const auto reason_kind =
      req.reason_kind() != muon::v1::PAUSE_REASON_UNSPECIFIED
          ? req.reason_kind()
          : muon::v1::PAUSE_REASON_OPERATOR;

  muon::v1::TransitionRecord tr;
  const bool transitioned = impl_->fsm.AddPauseReason(reason_kind, req.reason(), &tr);
  if (impl_->core_owns_active_daq_run.load(std::memory_order_acquire)) {
    impl_->PostWorker([this]() { impl_->StopDaqOwnedRun(3000U); });
  }
  if (transitioned) {
    impl_->RecordTransitionAndNotify(tr, "Paused recipe (" +
                                             std::string(ControlStatechart::ToString(reason_kind)) +
                                             ")");
  }
  muon::v1::JournalEntry je;
  je.set_kind(muon::v1::JOURNAL_ENTRY_KIND_COMMAND);
  je.set_principal(principal.empty() ? gctx.fsm.authority_detail.principal : principal);
  je.set_role(muon::v1::ROLE_KIND_OPERATOR);
  je.set_verb("pause_recipe");
  je.set_target(ControlStatechart::ToString(reason_kind));
  je.set_accepted(true);
  je.set_summary(req.reason().empty() ? "Paused recipe" : req.reason());
  (void)impl_->journal.Append(std::move(je));

  impl_->NotifyStatus();
  ControlActionOutcome out{};
  out.ok = true;
  out.status_code = 200;
  out.message = "Recipe paused";
  out.has_transition = transitioned;
  if (transitioned) out.transition = std::move(tr);
  out.status = impl_->BuildStatus();
  return out;
}

ControlActionOutcome InstrumentCore::ResumeRecipe(
    const muon::v1::ResumeRecipeRequest& req,
    const std::string& principal) {
  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  gctx.daq_state = impl_->CurrentDaqState();
  gctx.authority_token = req.authority_token();
  const auto gdec = impl_->guards.Evaluate("ResumeRecipe", gctx);
  if (!gdec.allowed) {
    ControlActionOutcome rej{};
    rej.ok = false;
    rej.status_code = gdec.http_status;
    rej.code = gdec.error_code;
    rej.error_code = muon::v1::ErrorCode_Name(gdec.error_code);
    rej.message = gdec.reason;
    rej.status = impl_->BuildStatus();
    return rej;
  }

  muon::v1::TransitionRecord tr;
  const bool resumed = impl_->fsm.RemovePauseReason(muon::v1::PAUSE_REASON_OPERATOR, req.reason(),
                                                    &tr);
  const auto after = impl_->fsm.Snapshot();
  if (!resumed && after.lifecycle == muon::v1::LIFECYCLE_STATE_PAUSED) {
    ControlActionOutcome blocked{};
    blocked.ok = false;
    blocked.status_code = 409;
    blocked.code = muon::v1::ERROR_CODE_GUARD_REJECTED;
    blocked.error_code = "PAUSE_REASONS_REMAIN";
    blocked.message = "Operator pause cleared, but environmental/policy pause reasons remain active";
    blocked.status = impl_->BuildStatus();
    return blocked;
  }

  if (resumed) {
    impl_->RecordTransitionAndNotify(tr, "Resumed recipe acquisition");
  }
  muon::v1::JournalEntry je;
  je.set_kind(muon::v1::JOURNAL_ENTRY_KIND_COMMAND);
  je.set_principal(principal.empty() ? gctx.fsm.authority_detail.principal : principal);
  je.set_role(muon::v1::ROLE_KIND_OPERATOR);
  je.set_verb("resume_recipe");
  je.set_target(after.current_recipe_id);
  je.set_accepted(true);
  je.set_summary(req.reason().empty() ? "Resumed recipe" : req.reason());
  (void)impl_->journal.Append(std::move(je));

  impl_->NotifyStatus();
  ControlActionOutcome out{};
  out.ok = true;
  out.status_code = 200;
  out.message = "Recipe resumed";
  out.has_transition = resumed;
  if (resumed) out.transition = std::move(tr);
  out.status = impl_->BuildStatus();
  return out;
}

muon::v1::ListRecipesResponse InstrumentCore::ListRecipes(
    const muon::v1::ListRecipesRequest& req) const {
  muon::v1::ListRecipesResponse out;
  std::lock_guard<std::mutex> lk(impl_->state_mu);
  for (const auto& [rid, def] : impl_->recipes) {
    if (req.product_filter() != muon::v1::PRODUCT_PROFILE_UNSPECIFIED &&
        std::find(def.supported_products.begin(), def.supported_products.end(),
                  req.product_filter()) == def.supported_products.end()) {
      continue;
    }
    *out.add_recipes() = ToProtoRecipeDescriptor(def);
  }
  if (!impl_->active_recipe.recipe_id.empty()) {
    auto* act = out.mutable_active();
    act->set_recipe_id(impl_->active_recipe.recipe_id);
    act->set_revision_id(impl_->active_recipe.revision_id);
    act->set_step_index(impl_->active_recipe.step_index);
    act->set_step_count(impl_->active_recipe.step_count);
    act->set_current_step_id(impl_->active_recipe.current_step_id);
    act->set_current_step_type(impl_->active_recipe.current_step_type);
    act->set_progress_ratio(impl_->active_recipe.progress_ratio);
    act->set_message(impl_->active_recipe.message);
  }
  return out;
}

muon::v1::ValidateRecipeResponse InstrumentCore::ValidateRecipe(
    const muon::v1::ValidateRecipeRequest& req) const {
  muon::v1::ValidateRecipeResponse rep;
  auto target = req.target_product();
  if (target == muon::v1::PRODUCT_PROFILE_UNSPECIFIED) {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    target = impl_->active_profile.product;
  }
  (void)ValidateRecipeToml(req.definition_toml(), target, nullptr, rep);
  return rep;
}

ControlActionOutcome InstrumentCore::SafetyPreempt(
    const muon::v1::SafetyCommandRequest& req,
    const std::string& actor) {
  ++impl_->recipe_run_gen;
  const bool hard = (req.verb() == muon::v1::SAFETY_PREEMPTION_ABORT);
  const std::string who = !req.issued_by().empty() ? req.issued_by()
                                                   : (actor.empty() ? "operator" : actor);
  const std::string reason = req.reason().empty()
                                 ? (hard ? "operator_abort" : "operator_safe_standby")
                                 : req.reason();

  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    impl_->active_recipe = {};
  }

  muon::v1::TransitionRecord tr;
  const std::vector<ActiveHazardInfo> hlist = {
      ActiveHazardInfo{hard ? "operator_abort" : "operator_safe_standby", reason, hard, false}};
  const bool changed =
      impl_->fsm.RaiseSafetyInterlock(hard, /*explicit_preempt=*/true, reason, hlist, &tr);

  (void)impl_->journal.RaiseAlarm(
      "safety_preempt", muon::v1::HEALTH_FAULT, hard ? "SAFETY_ABORT" : "SAFETY_STANDBY",
      "instrument", reason, true);

  impl_->DispatchSafetyPreemptToDomains(req.verb(), who, reason);

  if (changed) {
    impl_->RecordTransitionAndNotify(tr, "Safety preemption executed: " + reason);
  }
  muon::v1::JournalEntry je;
  je.set_kind(muon::v1::JOURNAL_ENTRY_KIND_COMMAND);
  je.set_principal(who);
  je.set_role(muon::v1::ROLE_KIND_OPERATOR);
  je.set_verb("safety_preempt");
  je.set_target("instrument");
  je.set_accepted(true);
  je.set_summary(reason);
  (void)impl_->journal.Append(std::move(je));

  impl_->NotifyStatus();
  ControlActionOutcome out{};
  out.ok = true;
  out.status_code = 200;
  out.message = hard ? "Emergency abort preemption executed" : "Safe standby preemption executed";
  out.has_transition = changed;
  if (changed) out.transition = std::move(tr);
  out.status = impl_->BuildStatus();
  return out;
}

ControlActionOutcome InstrumentCore::SafetyAck(
    const muon::v1::SafetyAckRequest& req,
    const std::string& actor) {
  std::vector<ActiveHazardInfo> effective_hazards;
  std::vector<ActiveHazardInfo> bypassed;
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    effective_hazards = impl_->FilterActiveHazardsLocked(impl_->latest_obs.hazards, bypassed);
  }
  std::string haz_summary;
  if (!effective_hazards.empty()) {
    haz_summary = effective_hazards.front().key;
  }

  const std::string who = !req.issued_by().empty() ? req.issued_by()
                                                   : (actor.empty() ? "operator" : actor);
  auto res = impl_->fsm.AcknowledgeSafety(!effective_hazards.empty(), haz_summary, who,
                                          req.reason());
  if (res.ok) {
    (void)impl_->journal.ClearAlarmCondition("safety_preempt", req.reason());
    if (impl_->ports.vibration_internal) {
      muon::v1::DomainCommandRequest vr;
      vr.set_instance_id("vibration/internal");
      vr.mutable_vibration_ack_shock()->set_reason(
          req.reason().empty() ? "safety_ack" : req.reason());
      const std::string tok = CurrentDomainLeaseToken("vibration/internal");
      (void)impl_->ports.vibration_internal->ExecuteDomainCommand(vr, tok);
    }
    muon::v1::JournalEntry je;
    je.set_kind(muon::v1::JOURNAL_ENTRY_KIND_COMMAND);
    je.set_principal(who);
    je.set_role(muon::v1::ROLE_KIND_OPERATOR);
    je.set_verb("safety_ack");
    je.set_target("safety_supervisor");
    je.set_accepted(true);
    je.set_summary(res.message);
    if (res.has_transition) *je.mutable_transition() = res.transition;
    (void)impl_->journal.Append(std::move(je));
    impl_->NotifyStatus();
  }
  res.status = impl_->BuildStatus();
  return res;
}

ControlActionOutcome InstrumentCore::FaultReset(
    const muon::v1::FaultResetRequest& req,
    const std::string& actor) {
  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  gctx.authority_token = req.authority_token();

  std::vector<ActiveHazardInfo> effective_hazards;
  std::vector<ActiveHazardInfo> bypassed;
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    effective_hazards = impl_->FilterActiveHazardsLocked(impl_->latest_obs.hazards, bypassed);
  }
  gctx.hazards_clear = effective_hazards.empty();
  if (!effective_hazards.empty()) {
    gctx.hazard_summary = effective_hazards.front().key;
  }

  const auto gdec = impl_->guards.Evaluate("FaultReset", gctx);
  if (!gdec.allowed) {
    ControlActionOutcome rej{};
    rej.ok = false;
    rej.status_code = gdec.http_status;
    rej.code = gdec.error_code;
    rej.error_code = muon::v1::ErrorCode_Name(gdec.error_code);
    rej.message = gdec.reason;
    rej.status = impl_->BuildStatus();
    return rej;
  }

  const std::string who = actor.empty() ? gctx.fsm.authority_detail.principal : actor;
  auto res = impl_->fsm.ResetFault(!effective_hazards.empty(), gctx.hazard_summary, who,
                                   req.reason());
  if (res.ok) {
    muon::v1::JournalEntry je;
    je.set_kind(muon::v1::JOURNAL_ENTRY_KIND_COMMAND);
    je.set_principal(who);
    je.set_role(muon::v1::ROLE_KIND_OPERATOR);
    je.set_verb("fault_reset");
    je.set_target("lifecycle");
    je.set_accepted(true);
    je.set_summary(res.message);
    if (res.has_transition) *je.mutable_transition() = res.transition;
    (void)impl_->journal.Append(std::move(je));
    impl_->NotifyStatus();
  }
  res.status = impl_->BuildStatus();
  return res;
}

muon::v1::SetBypassResponse InstrumentCore::SetBypass(
    const muon::v1::SetBypassRequest& req,
    const std::string& actor,
    muon::v1::ErrorCode* out_error,
    int* out_http_status) {
  muon::v1::SetBypassResponse rep;
  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  gctx.authority_token = req.lease_token();
  gctx.bypass_enable = req.enable() && req.ttl_seconds() > 0U;
  gctx.bypass_ttl_seconds = req.ttl_seconds();
  gctx.bypass_reason = req.reason();
  gctx.bypass_scopes.assign(req.scopes().begin(), req.scopes().end());

  const auto gdec = impl_->guards.Evaluate("SetBypass", gctx);
  if (!gdec.allowed) {
    rep.set_ok(false);
    rep.set_error_code(muon::v1::ErrorCode_Name(gdec.error_code));
    rep.set_message(gdec.reason);
    if (out_error) *out_error = gdec.error_code;
    if (out_http_status) *out_http_status = gdec.http_status;
    return rep;
  }

  BypassInfo bi{};
  if (gctx.bypass_enable) {
    bi.active = true;
    bi.reason = req.reason();
    bi.issued_by = !req.issued_by().empty() ? req.issued_by() : actor;
    bi.remaining_seconds = static_cast<double>(req.ttl_seconds());
    bi.scopes = gctx.bypass_scopes;
  }
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    impl_->bypass = bi;
    impl_->bypass_deadline =
        bi.active ? (std::chrono::steady_clock::now() + std::chrono::seconds(req.ttl_seconds()))
                  : std::chrono::steady_clock::time_point{};
  }

  // Forward bypass downward to relevant domain services (e.g., pose, hv, lv, gas).
  for (const auto& sc : bi.scopes) {
    if (IDomainPort* dp = impl_->ResolveDomainPort(sc)) {
      (void)dp->SetBypass(req, CurrentDomainLeaseToken(sc));
    }
  }

  muon::v1::JournalEntry je;
  je.set_kind(muon::v1::JOURNAL_ENTRY_KIND_COMMAND);
  je.set_principal(actor.empty() ? "maintenance" : actor);
  je.set_role(muon::v1::ROLE_KIND_ENGINEER);
  je.set_verb("set_bypass");
  je.set_target("safety_supervisor");
  je.set_accepted(true);
  je.set_summary(bi.active ? ("Armed maintenance bypass: " + bi.reason)
                           : "Cleared maintenance bypass");
  (void)impl_->journal.Append(std::move(je));

  rep.set_ok(true);
  rep.set_message(bi.active ? "Maintenance bypass armed" : "Maintenance bypass cleared");
  auto* mb = rep.mutable_bypass();
  mb->set_active(bi.active);
  mb->set_reason(bi.reason);
  mb->set_issued_by(bi.issued_by);
  mb->set_remaining_seconds(bi.remaining_seconds);
  for (const auto& s : bi.scopes) mb->add_scopes(s);
  if (out_error) *out_error = muon::v1::ERROR_CODE_UNSPECIFIED;
  if (out_http_status) *out_http_status = 200;
  impl_->NotifyStatus();
  return rep;
}

ControlActionOutcome InstrumentCore::DomainCommand(
    const muon::v1::DomainCommandRequest& req,
    const std::string& actor) {
  const std::string target_domain = TargetDomainForCommand(req);
  bool equipped = false;
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    equipped = !target_domain.empty() && impl_->IsDomainEnabledInProfileLocked(target_domain) &&
               ((target_domain == "daq" && impl_->ports.daq != nullptr) ||
                (impl_->ResolveDomainPort(target_domain) != nullptr));
  }

  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  gctx.daq_state = impl_->CurrentDaqState();
  gctx.authority_token = req.authority_token();
  gctx.target_domain = target_domain;
  gctx.domain_equipped = equipped;
  gctx.domain_command_is_read_only = IsSafeRecoveryOrOffCommand(req);
  const auto gdec = impl_->guards.Evaluate("DomainCommand", gctx);
  if (!gdec.allowed) {
    ControlActionOutcome rej{};
    rej.ok = false;
    rej.status_code = gdec.http_status;
    rej.code = gdec.error_code;
    rej.error_code = muon::v1::ErrorCode_Name(gdec.error_code);
    rej.message = gdec.reason;
    rej.status = impl_->BuildStatus();
    return rej;
  }

  // Acquire/refresh core lease for target domain if needed, then execute via core-held lease token.
  impl_->EnsureAllDomainLeases(/*acquire_missing=*/true);
  std::string lease_tok;
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    const auto it = impl_->domain_leases.find(target_domain);
    if (it != impl_->domain_leases.end()) lease_tok = it->second.token;
  }

  DomainPortCommandResult dres{};
  if (target_domain == "daq" && impl_->ports.daq) {
    switch (req.command_case()) {
      case muon::v1::DomainCommandRequest::kDaqStartRun: {
        const auto cr = impl_->ports.daq->Start(lease_tok);
        dres.ok = cr.ok;
        dres.status_code = cr.status_code;
        dres.error_code = cr.error_code;
        dres.message = cr.message;
        dres.state = cr.state;
        dres.previous_state = cr.previous_state;
        if (cr.ok) impl_->core_owns_active_daq_run.store(true, std::memory_order_release);
        break;
      }
      case muon::v1::DomainCommandRequest::kDaqStopRun: {
        const auto sr = impl_->ports.daq->Stop(lease_tok);
        dres.ok = sr.ok;
        dres.status_code = sr.status_code;
        dres.error_code = sr.error_code;
        dres.message = sr.message;
        dres.state = sr.state;
        dres.previous_state = sr.previous_state;
        if (sr.ok) impl_->core_owns_active_daq_run.store(false, std::memory_order_release);
        break;
      }
      case muon::v1::DomainCommandRequest::kDaqPrepare: {
        const auto cr = impl_->ports.daq->Connect(lease_tok);
        dres.ok = cr.ok;
        dres.status_code = cr.status_code;
        dres.error_code = cr.error_code;
        dres.message = cr.message;
        dres.state = cr.state;
        dres.previous_state = cr.previous_state;
        break;
      }
      case muon::v1::DomainCommandRequest::kDaqConfigure: {
        DaqPortConfigureParams cp{};
        cp.run_type = req.daq_configure().has_run_type() ? req.daq_configure().run_type()
                                                         : std::string{"cosmic"};
        cp.work_mode = (cp.run_type == "baseline" || cp.run_type == "baseline_calib") ? "baseline"
                                                                                       : "cosmic";
        if (req.daq_configure().has_thresholds_file()) {
          cp.threshold_file = req.daq_configure().thresholds_file();
        }
        if (req.daq_configure().has_fired_strips()) {
          cp.fired_strips = req.daq_configure().fired_strips();
        }
        if (req.daq_configure().has_trigger_layers()) {
          cp.trigger_layers = req.daq_configure().trigger_layers();
        }
        const auto cr = impl_->ports.daq->Configure(cp, lease_tok);
        dres.ok = cr.ok;
        dres.status_code = cr.status_code;
        dres.error_code = cr.error_code;
        dres.message = cr.message;
        dres.state = cr.state;
        dres.previous_state = cr.previous_state;
        break;
      }
      case muon::v1::DomainCommandRequest::kDaqLifecycle: {
        const auto cr = impl_->ports.daq->Reset(lease_tok);
        dres.ok = cr.ok;
        dres.status_code = cr.status_code;
        dres.error_code = cr.error_code;
        dres.message = cr.message;
        dres.state = cr.state;
        dres.previous_state = cr.previous_state;
        break;
      }
      case muon::v1::DomainCommandRequest::kGeneric: {
        const std::string& act = req.generic().command();
        DaqPortCommandResult cr{};
        if (act == "start") cr = impl_->ports.daq->Start(lease_tok);
        else if (act == "stop") cr = impl_->ports.daq->Stop(lease_tok);
        else if (act == "abort") cr = impl_->ports.daq->Abort(lease_tok);
        else if (act == "reset") cr = impl_->ports.daq->Reset(lease_tok);
        else cr = impl_->ports.daq->Connect(lease_tok);
        dres.ok = cr.ok;
        dres.status_code = cr.status_code;
        dres.error_code = cr.error_code;
        dres.message = cr.message;
        dres.state = cr.state;
        dres.previous_state = cr.previous_state;
        if (cr.ok && act == "start") impl_->core_owns_active_daq_run.store(true, std::memory_order_release);
        if (cr.ok && (act == "stop" || act == "abort")) {
          impl_->core_owns_active_daq_run.store(false, std::memory_order_release);
        }
        break;
      }
      default:
        dres.ok = false;
        dres.status_code = 400;
        dres.error_code = "UNSUPPORTED_DAQ_COMMAND";
        dres.message = "Unsupported DAQ DomainCommand payload";
        break;
    }
  } else if (IDomainPort* dp = impl_->ResolveDomainPort(target_domain)) {
    dres = dp->ExecuteDomainCommand(req, lease_tok);
  }

  muon::v1::JournalEntry je;
  je.set_kind(muon::v1::JOURNAL_ENTRY_KIND_COMMAND);
  je.set_principal(actor.empty() ? gctx.fsm.authority_detail.principal : actor);
  je.set_role(muon::v1::ROLE_KIND_OPERATOR);
  je.set_verb("domain_command");
  je.set_target(target_domain);
  je.set_accepted(dres.ok);
  je.set_summary(dres.message.empty() ? ("DomainCommand on " + target_domain) : dres.message);
  (void)impl_->journal.Append(std::move(je));

  ControlActionOutcome out{};
  out.ok = dres.ok;
  out.status_code = dres.ok ? 200 : (dres.status_code >= 400 ? dres.status_code : 409);
  out.error_code = dres.error_code;
  out.code = dres.ok ? muon::v1::ERROR_CODE_UNSPECIFIED
                     : (dres.locked_by_other ? muon::v1::ERROR_CODE_LEASE_REQUIRED
                                             : muon::v1::ERROR_CODE_GUARD_REJECTED);
  out.message = dres.message;
  out.status = impl_->BuildStatus();
  return out;
}

muon::v1::AckAlarmResponse InstrumentCore::AckAlarm(
    const muon::v1::AckAlarmRequest& req,
    const std::string& actor) {
  auto rep = impl_->journal.AckAlarm(req, actor, muon::v1::ROLE_KIND_OPERATOR);
  impl_->NotifyStatus();
  return rep;
}

muon::v1::QueryJournalResponse InstrumentCore::QueryJournal(
    const muon::v1::QueryJournalRequest& req) const {
  return impl_->journal.Query(req);
}

muon::v1::SignOffQcResponse InstrumentCore::SignOffQc(
    const muon::v1::SignOffQcRequest& req,
    const std::string& actor) {
  return impl_->journal.SignOffQc(req, actor, muon::v1::ROLE_KIND_ENGINEER);
}

bool InstrumentCore::SetDeploymentProfile(const std::string& profile_id,
                                          const std::string& recipe_id,
                                          const std::string& actor,
                                          std::string& error_out) {
  const auto fsm_snap = impl_->fsm.Snapshot();
  if (fsm_snap.lifecycle != muon::v1::LIFECYCLE_STATE_IDLE) {
    error_out = std::string("Cannot change deployment profile while lifecycle is '") +
                ControlStatechart::ToString(fsm_snap.lifecycle) + "'";
    return false;
  }
  const std::string daq_state = impl_->CurrentDaqState();
  if (IsDaqTransitionalState(daq_state) || daq_state == "running") {
    error_out = "Cannot change deployment profile while DAQ is active or transitional (" +
                daq_state + ")";
    return false;
  }
  DeploymentProfileDefinition prof{};
  if (!FindBuiltinDeploymentProfile(profile_id, prof)) {
    error_out = "Unknown deployment_profile '" + profile_id + "'";
    return false;
  }
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    impl_->active_profile = prof;
    if (!recipe_id.empty() && impl_->recipes.count(recipe_id) > 0U) {
      impl_->active_profile.default_recipe = recipe_id;
    }
    if (impl_->opts.startup_baseline_override) {
      impl_->active_profile.startup_baseline = impl_->opts.startup_baseline_value;
    }
    if (impl_->opts.adopt_if_running_override) {
      impl_->active_profile.adopt_if_running = impl_->opts.adopt_if_running_value;
    }
  }
  muon::v1::JournalEntry je;
  je.set_kind(muon::v1::JOURNAL_ENTRY_KIND_CONFIG_CHANGE);
  je.set_principal(actor.empty() ? "config_service" : actor);
  je.set_role(muon::v1::ROLE_KIND_ENGINEER);
  je.set_verb("set_deployment_profile");
  je.set_target(profile_id);
  je.set_accepted(true);
  je.set_summary("Hot-swapped deployment profile to '" + profile_id + "'");
  (void)impl_->journal.Append(std::move(je));
  impl_->NotifyStatus();
  return true;
}

bool InstrumentCore::RegisterOrUpdateRecipe(const RecipeDefinition& recipe,
                                            std::string& error_out) {
  if (recipe.recipe_id.empty()) {
    error_out = "recipe_id must not be empty";
    return false;
  }
  std::lock_guard<std::mutex> lk(impl_->state_mu);
  impl_->recipes[recipe.recipe_id] = recipe;
  return true;
}

void InstrumentCore::SyncObservedLifecycle(muon::v1::LifecycleState lifecycle,
                                           const std::string& recipe_id,
                                           const std::string& step_id,
                                           const std::string& step_type,
                                           const std::string& current_run_id,
                                           const std::vector<muon::v1::PauseReason>& pause_reasons,
                                           const std::string& reason) {
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    impl_->latest_daq.current_run_id = current_run_id;
    if (lifecycle == muon::v1::LIFECYCLE_STATE_IDLE) {
      impl_->active_recipe = {};
    } else if (!recipe_id.empty()) {
      impl_->active_recipe.recipe_id = recipe_id;
      impl_->active_recipe.current_step_id = step_id;
      impl_->active_recipe.current_step_type = step_type;
      impl_->active_recipe.message = reason;
    }
  }
  const auto cur = impl_->fsm.Snapshot().lifecycle;
  auto record_tr = [&](bool accepted, const muon::v1::TransitionRecord& tr) {
    if (accepted) {
      impl_->RecordTransitionAndNotify(tr, reason);
    }
  };
  switch (lifecycle) {
    case muon::v1::LIFECYCLE_STATE_IDLE:
      if (cur != muon::v1::LIFECYCLE_STATE_IDLE && cur != muon::v1::LIFECYCLE_STATE_FAULT) {
        muon::v1::TransitionRecord tr;
        record_tr(impl_->fsm.ReturnToIdle(reason, &tr), tr);
      }
      break;
    case muon::v1::LIFECYCLE_STATE_PREPARING:
      if (cur == muon::v1::LIFECYCLE_STATE_IDLE) {
        muon::v1::TransitionRecord tr;
        record_tr(impl_->fsm.BeginPreparing(recipe_id, reason, &tr), tr);
      }
      break;
    case muon::v1::LIFECYCLE_STATE_CALIBRATING:
      if (cur != muon::v1::LIFECYCLE_STATE_CALIBRATING) {
        muon::v1::TransitionRecord tr;
        record_tr(impl_->fsm.EnterCalibrating(step_id, reason, &tr), tr);
      }
      break;
    case muon::v1::LIFECYCLE_STATE_VERIFYING:
      if (cur != muon::v1::LIFECYCLE_STATE_VERIFYING) {
        muon::v1::TransitionRecord tr;
        record_tr(impl_->fsm.EnterVerifying(step_id, reason, &tr), tr);
      }
      break;
    case muon::v1::LIFECYCLE_STATE_ROLLING_BACK:
      if (cur != muon::v1::LIFECYCLE_STATE_ROLLING_BACK) {
        muon::v1::TransitionRecord tr;
        record_tr(impl_->fsm.EnterRollingBack(step_id, reason, &tr), tr);
      }
      break;
    case muon::v1::LIFECYCLE_STATE_ACQUIRING:
      if (cur == muon::v1::LIFECYCLE_STATE_IDLE) {
        muon::v1::TransitionRecord tr;
        record_tr(impl_->fsm.BeginPreparing(recipe_id, reason, &tr), tr);
      }
      if (cur != muon::v1::LIFECYCLE_STATE_ACQUIRING) {
        muon::v1::TransitionRecord tr;
        record_tr(impl_->fsm.EnterAcquiring(step_id, reason, &tr), tr);
      }
      break;
    case muon::v1::LIFECYCLE_STATE_PAUSED:
      if (cur == muon::v1::LIFECYCLE_STATE_IDLE) {
        muon::v1::TransitionRecord tr;
        record_tr(impl_->fsm.BeginPreparing(recipe_id, reason, &tr), tr);
      }
      for (const auto pr : pause_reasons) {
        muon::v1::TransitionRecord tr;
        record_tr(impl_->fsm.AddPauseReason(pr, reason, &tr), tr);
      }
      if (pause_reasons.empty()) {
        muon::v1::TransitionRecord tr;
        record_tr(impl_->fsm.AddPauseReason(muon::v1::PAUSE_REASON_OPERATOR, reason, &tr), tr);
      }
      break;
    case muon::v1::LIFECYCLE_STATE_FAULT:
      if (cur != muon::v1::LIFECYCLE_STATE_FAULT) {
        muon::v1::TransitionRecord tr;
        record_tr(impl_->fsm.LatchFault(muon::v1::FAULT_CAUSE_SAFETY_INTERLOCK, reason, true, &tr),
                  tr);
      }
      break;
    default:
      break;
  }
}

std::string InstrumentCore::active_deployment_profile() const {
  std::lock_guard<std::mutex> lk(impl_->state_mu);
  return impl_->active_profile.profile_id;
}

std::string InstrumentCore::active_recipe_id() const {
  std::lock_guard<std::mutex> lk(impl_->state_mu);
  if (!impl_->active_recipe.recipe_id.empty()) return impl_->active_recipe.recipe_id;
  return impl_->active_profile.default_recipe;
}

bool InstrumentCore::core_owns_active_daq_run() const noexcept {
  return impl_->core_owns_active_daq_run.load(std::memory_order_acquire);
}

StatechartSnapshot InstrumentCore::SnapshotStatechart() const {
  return impl_->fsm.Snapshot();
}

std::string InstrumentCore::CurrentDomainLeaseToken(std::string_view domain) const {
  std::lock_guard<std::mutex> lk(impl_->state_mu);
  const auto it = impl_->domain_leases.find(std::string(domain));
  return (it != impl_->domain_leases.end() && it->second.active) ? it->second.token
                                                                  : std::string{};
}

bool InstrumentCore::WaitDaqSettled(std::uint32_t timeout_ms,
                                    std::string* final_state_out) const {
  return impl_->WaitDaqSettledInternal(timeout_ms, final_state_out);
}

IInstrumentJournal& InstrumentCore::journal() { return impl_->journal; }

}  // namespace muon::instrument_core
