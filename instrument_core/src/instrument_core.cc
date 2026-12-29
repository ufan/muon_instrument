#include "muon/instrument_core/instrument_core.hh"

#include <dirent.h>
#include <sys/stat.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <fstream>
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

#include "muon/instrument/feedback_controller.hh"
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

bool EnsureDir(const std::string& dir) {
  if (dir.empty()) return false;
  struct stat st {};
  if (::stat(dir.c_str(), &st) == 0 && S_ISDIR(st.st_mode)) return true;
  std::error_code ec;
  std::filesystem::create_directories(dir, ec);
  return !ec;
}

bool CopyFileToImmutablePath(const std::string& src, const std::string& dst) {
  struct stat st {};
  if (::stat(src.c_str(), &st) != 0 || !S_ISREG(st.st_mode)) return false;
  std::ifstream ifs(src, std::ios::binary);
  if (!ifs.is_open()) return false;
  std::ofstream ofs(dst, std::ios::binary | std::ios::trunc);
  if (!ofs.is_open()) return false;
  ofs << ifs.rdbuf();
  ofs.flush();
  return ofs.good();
}

std::uint64_t ScanMaxCycleSeqInDir(const std::string& work_dir) noexcept {
  std::uint64_t max_seq = 0U;
  DIR* d = ::opendir(work_dir.c_str());
  if (d == nullptr) return 0U;
  struct dirent* ent = nullptr;
  while ((ent = ::readdir(d)) != nullptr) {
    if (std::strncmp(ent->d_name, "cycle_", 6) != 0) continue;
    char* end = nullptr;
    const unsigned long long val = std::strtoull(ent->d_name + 6, &end, 10);
    if (end != ent->d_name + 6 && *end == '\0') {
      max_seq = std::max(max_seq, static_cast<std::uint64_t>(val));
    }
  }
  ::closedir(d);
  return max_seq;
}

bool WriteTextFile(const std::string& path, const std::string& content) {
  std::ofstream ofs(path, std::ios::binary | std::ios::trunc);
  if (!ofs.is_open()) return false;
  ofs.write(content.data(), static_cast<std::streamsize>(content.size()));
  return ofs.good();
}

std::string ToLowerAscii(std::string_view s) {
  std::string out;
  out.reserve(s.size());
  for (char c : s) {
    out.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
  }
  return out;
}

bool IsLeaseVerb(std::string_view v) {
  const std::string l = ToLowerAscii(v);
  return l == "manage_lease" || l == "lease" || l == "acquire" || l == "renew" ||
         l == "release" || l == "force_reclaim" || l == "manage-lease";
}

bool HasLeaseManagementVerb(const muon::v1::DomainCommandRequest& req) {
  if (req.command_case() != muon::v1::DomainCommandRequest::kGeneric) {
    return false;
  }
  if (IsLeaseVerb(req.generic().command())) {
    return true;
  }
  if (!req.generic().json_params().empty()) {
    try {
      const auto p = Json::parse(req.generic().json_params());
      if (p.is_object()) {
        if (p.contains("command") && p["command"].is_string() &&
            IsLeaseVerb(p["command"].get<std::string>())) {
          return true;
        }
        if (p.contains("action") && p["action"].is_string() &&
            IsLeaseVerb(p["action"].get<std::string>())) {
          return true;
        }
        if (p.contains("op") && p["op"].is_string() &&
            IsLeaseVerb(p["op"].get<std::string>())) {
          return true;
        }
      }
    } catch (...) {
    }
  }
  return false;
}

bool HasAnyActiveBreakGlassLease(const StationHealthObservation& obs) {
  if (obs.any_active_break_glass_lease) {
    return true;
  }
  auto is_bg = [](const muon::v1::ControlLease& l) {
    return l.holder().rfind("break_glass:", 0U) == 0U;
  };
  for (const auto& ds : obs.domain_snapshots) {
    if (ds.has_hv() && ds.hv().has_lease() && is_bg(ds.hv().lease())) return true;
    if (ds.has_lv() && ds.lv().has_lease() && is_bg(ds.lv().lease())) return true;
    if (ds.has_gas() && ds.gas().has_lease() && is_bg(ds.gas().lease())) return true;
    if (ds.has_env() && ds.env().has_lease() && is_bg(ds.env().lease())) return true;
    if (ds.has_vibration() && ds.vibration().has_lease() && is_bg(ds.vibration().lease())) {
      return true;
    }
    if (ds.has_pose() && ds.pose().has_lease() && is_bg(ds.pose().lease())) return true;
    if (ds.has_daq() && ds.daq().has_lease() && is_bg(ds.daq().lease())) return true;
    if (ds.summary().find("break_glass:") != std::string::npos) return true;
  }
  return false;
}

muon::instrument::FeedbackControlPolicy BuildFeedbackPolicy(const InstrumentCoreOptions& o) {
  muon::instrument::FeedbackControlPolicy p{};
  p.fast_window_seconds = o.fast_feedback_window_seconds;
  p.slow_ewma_alpha = o.feedback_slow_ewma_alpha;
  p.cusum_slack_k = o.feedback_cusum_slack_k;
  p.cusum_threshold_h = o.feedback_cusum_threshold_h;
  p.hysteresis_clear_ratio = o.feedback_hysteresis_clear_ratio;
  p.settling_blank_seconds = o.feedback_settling_blank_seconds;
  return p;
}

muon::instrument::RateBandPolicy BuildRateBandPolicy(const InstrumentCoreOptions& o) {
  muon::instrument::RateBandPolicy r{};
  r.abs_min_hz = o.canary_min_rate_hz;
  r.abs_max_hz = o.canary_max_rate_hz;
  r.canary_duration_seconds = o.canary_duration_s;
  r.runaway_hz = o.rate_runaway_hz;
  r.runaway_hold_seconds = o.rate_runaway_hold_seconds;
  return r;
}

}  // namespace

struct InstrumentCore::Impl {
  InstrumentCoreOptions opts{};
  InstrumentCorePorts ports{};

  ControlStatechart fsm{};
  GuardEvaluator guards{};
  SqliteInstrumentJournal journal{};

  mutable std::mutex state_mu;
  std::mutex lease_op_mu;
  std::atomic<bool> running{false};
  std::atomic<bool> shutting_down_{false};
  std::atomic<bool> core_owns_active_daq_run{false};
  std::atomic<bool> paused_owned_daq_run{false};
  std::atomic<bool> recipe_worker_active{false};
  std::atomic<std::uint64_t> recipe_run_gen{0};
  std::atomic<std::uint64_t> owned_daq_run_gen{0};
  std::uint32_t consecutive_daq_failures{0};

  DeploymentProfileDefinition active_profile{};
  std::map<std::string, DeploymentProfileDefinition> custom_profiles{};
  std::map<std::string, RecipeDefinition> recipes{};
  DaqPortConfigureParams last_daq_cfg{};
  std::string candidate_pedestal_file{};
  std::string candidate_pedestal_sha256{};
  double candidate_median_mean_adc{0.0};
  double candidate_median_sigma_adc{0.0};
  std::string candidate_threshold_file{};
  std::string candidate_threshold_ecsv_file{};
  std::string candidate_threshold_sha256{};
  std::set<std::string> exported_run_dirs{};
  std::string last_observed_run_dir{};
  std::string last_observed_run_id{};
  bool last_observed_daq_running{false};
  std::string active_threshold_file{};
  std::string active_threshold_sha256{};
  std::string lkg_threshold_file{};
  std::string lkg_threshold_sha256{};
  std::string last_baseline_run_id{};
  std::string last_baseline_sha256{};
  std::string last_error{};
  bool last_pedestal_promoted_directly{false};

  muon::instrument::FeedbackController feedback{
      BuildFeedbackPolicy(opts), BuildRateBandPolicy(opts)};
  muon::instrument::FeedbackDecision latest_feedback{};
  std::chrono::steady_clock::time_point last_baseline_completed{};
  bool has_completed_baseline{false};
  bool baseline_deferral_active{false};
  std::chrono::steady_clock::time_point baseline_first_due{};
  double prev_baseline_median_mean{0.0};
  double prev_baseline_median_sigma{0.0};
  bool has_prev_baseline_stats{false};
  bool slow_drift_event_emitted{false};
  bool has_slow_drift_recal{false};
  std::chrono::steady_clock::time_point last_slow_drift_recal{};
  std::vector<DqmHotChannel> runtime_hot_mask{};

  std::uint64_t cycle_seq{0};
  std::uint64_t baselines_completed{0};
  std::uint64_t baselines_deferred_excavating{0};
  std::uint64_t canaries_passed{0};
  std::uint64_t canaries_failed{0};
  std::uint64_t rollbacks_executed{0};
  std::uint64_t safety_preemptions_executed{0};
  bool gas_preempted_in_interlock_episode{false};
  double latest_rate_1s_hz{0.0};
  double latest_rate_10s_hz{0.0};

  std::atomic<bool> daq_switching{false};
  std::atomic<bool> acq_saw_daq_running{false};
  std::atomic<bool> on_demand_calib_requested{false};
  std::atomic<double> on_demand_calib_ksigma{0.0};
  std::atomic<std::uint32_t> on_demand_calib_duration_s{0U};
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
  AuthorityExpiryObserver auth_expiry_obs{};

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
    const auto it = ports.extra_domains.find(std::string(domain));
    if (it != ports.extra_domains.end()) return it->second.get();
    return nullptr;
  }

  std::vector<std::string> AllConfiguredDomainPortNames() const {
    std::vector<std::string> names = {
        "hv", "lv", "gas", "pose", "vibration/internal", "vibration/external",
        "env/internal", "env/external", "regime"};
    for (const auto& [k, dp] : ports.extra_domains) {
      if (dp && std::find(names.begin(), names.end(), k) == names.end()) {
        names.push_back(k);
      }
    }
    return names;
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
        std::string keep_run_id = latest_daq.current_run_id;
        const_cast<DaqPortStatus&>(latest_daq) = ds;
        if (ds.current_run_id.empty() && !keep_run_id.empty() &&
            (ds.state == "running" || ds.state == "starting")) {
          const_cast<DaqPortStatus&>(latest_daq).current_run_id = std::move(keep_run_id);
        }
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
        std::string keep_run_id = latest_daq.current_run_id;
        const_cast<DaqPortStatus&>(latest_daq) = ds;
        if (ds.current_run_id.empty() && !keep_run_id.empty() &&
            (ds.state == "running" || ds.state == "starting")) {
          const_cast<DaqPortStatus&>(latest_daq).current_run_id = std::move(keep_run_id);
        }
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

  void LatchBreakGlassFault(std::string_view source, std::string_view holder_or_detail) {
    const auto snap = fsm.Snapshot();
    if (snap.lifecycle == muon::v1::LIFECYCLE_STATE_FAULT &&
        snap.fault.cause == muon::v1::FAULT_CAUSE_BREAK_GLASS) {
      return;
    }
    const std::string msg = "Local SO_PEERCRED break-glass recovery observed on " +
                            std::string(source) + " (" + std::string(holder_or_detail) +
                            "); FaultReset required to reclaim leases";
    muon::v1::TransitionRecord tr;
    const bool changed = fsm.LatchFault(muon::v1::FAULT_CAUSE_BREAK_GLASS, msg,
                                        /*requires_safety_ack=*/false, &tr);
    (void)journal.RaiseAlarm("break_glass_recovery", muon::v1::HEALTH_FAULT,
                             "BREAK_GLASS_INVOKED", std::string(source), msg, true);
    muon::v1::JournalEntry je;
    je.set_kind(muon::v1::JOURNAL_ENTRY_KIND_BREAK_GLASS);
    je.set_principal(std::string(holder_or_detail));
    je.set_role(muon::v1::ROLE_KIND_SERVICE);
    je.set_verb("break_glass_detected");
    je.set_target(std::string(source));
    je.set_accepted(true);
    je.set_summary(msg);
    if (changed) {
      *je.mutable_transition() = tr;
      (void)journal.Append(std::move(je));
      RecordTransitionAndNotify(tr, msg);
    } else {
      (void)journal.Append(std::move(je));
    }
    NotifyStatus();
  }

  void EnsureAllDomainLeases(bool acquire_missing) {
    std::lock_guard<std::mutex> op_lk(lease_op_mu);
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

    auto check_break_glass = [&](std::string_view dn, const DomainLeaseInfo& res,
                                 auto&& get_fn) {
      if (res.holder.rfind("break_glass:", 0U) == 0U ||
          res.message.find("break_glass:") != std::string::npos) {
        LatchBreakGlassFault(dn, !res.holder.empty() ? res.holder : res.message);
        return;
      }
      const auto gl = get_fn();
      if (gl.holder.rfind("break_glass:", 0U) == 0U ||
          gl.message.find("break_glass:") != std::string::npos) {
        LatchBreakGlassFault(dn, !gl.holder.empty() ? gl.holder : gl.message);
      }
    };

    if (ports.daq && is_dom_enabled("daq")) {
      auto& info = snapshot_leases["daq"];
      if (!info.active && acquire_missing) {
        auto acq = ports.daq->AcquireLease(holder, ttl, info.token);
        if (acq.ok) {
          info = std::move(acq);
        } else {
          check_break_glass("daq", acq, [&]() { return ports.daq->GetLeaseStatus(); });
        }
      } else if (info.active) {
        auto ren = ports.daq->RenewLease(info.token, ttl);
        if (ren.ok) {
          info = std::move(ren);
        } else {
          check_break_glass("daq", ren, [&]() { return ports.daq->GetLeaseStatus(); });
          if (acquire_missing) {
            auto acq = ports.daq->AcquireLease(holder, ttl, info.token);
            if (acq.ok) {
              info = std::move(acq);
            } else {
              check_break_glass("daq", acq, [&]() { return ports.daq->GetLeaseStatus(); });
              info.active = false;
            }
          }
        }
      }
    }

    const std::vector<std::string> dom_names = AllConfiguredDomainPortNames();
    for (const auto& dn : dom_names) {
      IDomainPort* dp = ResolveDomainPort(dn);
      if (dp == nullptr || !is_dom_enabled(dn)) continue;
      auto& info = snapshot_leases[dn];
      auto query_dom = [&]() {
        return dp->ManageLease(muon::v1::LEASE_ACTION_GET, holder, 0U, {}, "inspect");
      };
      if (!info.active && acquire_missing) {
        auto acq = dp->ManageLease(muon::v1::LEASE_ACTION_ACQUIRE, holder, ttl, info.token,
                                   "instrument_core_lease");
        if (acq.ok) {
          info = std::move(acq);
        } else {
          check_break_glass(dn, acq, query_dom);
        }
      } else if (info.active) {
        auto ren = dp->ManageLease(muon::v1::LEASE_ACTION_RENEW, holder, ttl, info.token,
                                   "instrument_core_renew");
        if (ren.ok) {
          info = std::move(ren);
        } else {
          check_break_glass(dn, ren, query_dom);
          if (acquire_missing) {
            auto acq = dp->ManageLease(muon::v1::LEASE_ACTION_ACQUIRE, holder, ttl, info.token,
                                       "instrument_core_reacquire");
            if (acq.ok) {
              info = std::move(acq);
            } else {
              check_break_glass(dn, acq, query_dom);
              info.active = false;
            }
          }
        }
      }
    }

    std::lock_guard<std::mutex> lk(state_mu);
    for (auto& [k, v] : snapshot_leases) {
      domain_leases[k] = std::move(v);
    }
  }

  void ForceReclaimAllDomainLeases() {
    std::lock_guard<std::mutex> op_lk(lease_op_mu);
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
      auto rec = ports.daq->ForceReclaimLease(holder, ttl);
      if (rec.ok) snapshot_leases["daq"] = std::move(rec);
    }

    const std::vector<std::string> dom_names = AllConfiguredDomainPortNames();
    for (const auto& dn : dom_names) {
      IDomainPort* dp = ResolveDomainPort(dn);
      if (dp == nullptr || !is_dom_enabled(dn)) continue;
      auto rec = dp->ManageLease(muon::v1::LEASE_ACTION_FORCE_RECLAIM, holder, ttl, {},
                                 "fault_reset_reclaim");
      if (rec.ok) snapshot_leases[dn] = std::move(rec);
    }

    std::lock_guard<std::mutex> lk(state_mu);
    for (auto& [k, v] : snapshot_leases) {
      domain_leases[k] = std::move(v);
    }
  }

  void ReleaseAllDomainLeases() {
    std::lock_guard<std::mutex> op_lk(lease_op_mu);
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
    const bool preempt_gas =
        (verb == muon::v1::SAFETY_PREEMPTION_ABORT) || ShouldPreemptGasOnSafeStandby(reason);
    if (preempt_gas) {
      std::lock_guard<std::mutex> lk(state_mu);
      gas_preempted_in_interlock_episode = true;
    }
    auto is_gas_domain_key = [](std::string_view key) noexcept {
      return key == "gas" || key.rfind("gas/", 0U) == 0U;
    };
    auto dispatch_one = [verb, actor, reason](const std::shared_ptr<IDomainPort>& dp) {
      if (dp) (void)dp->SafetyPreempt(verb, actor, reason);
    };
    dispatch_one(ports.hv);
    dispatch_one(ports.lv);
    if (preempt_gas) {
      dispatch_one(ports.gas);
    }
    for (const auto& [k, dp] : ports.extra_domains) {
      if (dp && dp.get() != ports.hv.get() && dp.get() != ports.lv.get() &&
          dp.get() != ports.gas.get()) {
        if (!preempt_gas && is_gas_domain_key(k)) {
          continue;
        }
        dispatch_one(dp);
      }
    }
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

  bool EnsureDaqReadyForConfigureInternal(std::string& err_out) {
    if (!ports.daq) {
      err_out = "No DAQ port configured";
      return false;
    }
    auto st = ports.daq->GetStatus();
    if (!st.ok) {
      err_out = "DAQ unreachable: " + st.error;
      return false;
    }
    (void)WaitDaqSettledInternal(5000U, nullptr);
    st = ports.daq->GetStatus();
    if (IsDaqTransitionalState(st.state)) {
      err_out = "DAQ transitional state '" + st.state + "' did not settle in time";
      return false;
    }
    std::string daq_tok;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      const auto it = domain_leases.find("daq");
      if (it != domain_leases.end()) daq_tok = it->second.token;
    }
    if (st.state == "running" || st.state == "starting") {
      (void)ports.daq->Stop(daq_tok);
      (void)WaitDaqSettledInternal(3000U, nullptr);
      st = ports.daq->GetStatus();
    }
    core_owns_active_daq_run.store(false, std::memory_order_release);
    if (st.state == "fault" || st.state == "error") {
      (void)ports.daq->Reset(daq_tok);
      (void)WaitDaqSettledInternal(3000U, nullptr);
      st = ports.daq->GetStatus();
    }
    if (st.state == "disconnected" || st.state.empty()) {
      const auto conn = ports.daq->Connect(daq_tok);
      if (!conn.ok) {
        err_out = "DAQ connect failed: " + conn.message;
        return false;
      }
      (void)WaitDaqSettledInternal(3000U, nullptr);
    }
    return true;
  }

  void PersistThresholdEpochLocked(const std::string& run_id) {
    if (!ports.calib || threshold_epoch_id == 0U || lkg_threshold_file.empty()) {
      return;
    }
    CalibThresholdEpochState ep{};
    ep.campaign_id = opts.identity.campaign_id;
    ep.threshold_epoch_id = threshold_epoch_id;
    ep.hardware_threshold_policy = opts.hardware_threshold_policy;
    ep.active_threshold_file = active_threshold_file;
    ep.active_threshold_sha256 = active_threshold_sha256;
    ep.lkg_threshold_file = lkg_threshold_file;
    ep.lkg_threshold_sha256 = lkg_threshold_sha256;
    ep.last_baseline_run_id = last_baseline_run_id;
    ep.last_baseline_sha256 = last_baseline_sha256;
    ep.has_baseline_stats = has_prev_baseline_stats;
    ep.median_mean_adc = prev_baseline_median_mean;
    ep.median_sigma_adc = prev_baseline_median_sigma;
    ep.observed_utc_ns = NowUtcNs();
    std::string err;
    (void)ports.calib->RecordThresholdEpoch(ep, run_id, err);
  }

  bool StartPhysicsWithThresholdInternal(const std::string& threshold_file,
                                         const std::string& threshold_sha256,
                                         const std::string& run_type,
                                         std::string& err_out) {
    if (!ports.daq) {
      core_owns_active_daq_run.store(false, std::memory_order_release);
      acq_saw_daq_running.store(false, std::memory_order_release);
      return true;
    }
    EnsureAllDomainLeases(/*acquire_missing=*/true);
    std::string daq_tok;
    std::uint64_t next_ep = 0U;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      const auto it = domain_leases.find("daq");
      if (it != domain_leases.end()) daq_tok = it->second.token;
      next_ep = (run_type == "canary") ? (threshold_epoch_id + 1U) : threshold_epoch_id;
    }
    if (!EnsureDaqReadyForConfigureInternal(err_out)) {
      std::lock_guard<std::mutex> lk(state_mu);
      last_error = err_out;
      return false;
    }
    DaqPortConfigureParams cp{};
    cp.work_mode = "cosmic";
    cp.fired_strips = opts.trigger_fired_strips;
    cp.trigger_layers = opts.trigger_layers;
    cp.threshold_file = threshold_file;
    cp.campaign_id = opts.identity.campaign_id;
    cp.target_id = opts.identity.station_id;
    cp.run_type = run_type;
    cp.trigger_threshold_config_sha256 = threshold_sha256;
    cp.threshold_epoch_id = next_ep;
    cp.threshold_convention = opts.threshold_convention;
    cp.chips_per_adm_list = opts.chips_per_adm_list;
    cp.adm_enable_mask = opts.adm_enable_mask;
    cp.detector_id = opts.detector_id;
    cp.site_id = opts.site_id;
    cp.device_id = opts.device_id;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      last_daq_cfg = cp;
    }
    const auto cfg_res = ports.daq->Configure(cp, daq_tok);
    (void)WaitDaqSettledInternal(5000U, nullptr);
    if (!cfg_res.ok) {
      err_out = "DAQ configure(" + run_type + ") failed: " + cfg_res.message;
      std::lock_guard<std::mutex> lk(state_mu);
      last_error = err_out;
      return false;
    }
    const auto sr = ports.daq->Start(daq_tok);
    (void)WaitDaqSettledInternal(5000U, nullptr);
    if (!sr.ok) {
      err_out = "DAQ start(" + run_type + ") failed: " + sr.message;
      std::lock_guard<std::mutex> lk(state_mu);
      last_error = err_out;
      return false;
    }
    core_owns_active_daq_run.store(true, std::memory_order_release);
    owned_daq_run_gen.store(recipe_run_gen.load(std::memory_order_acquire),
                            std::memory_order_release);
    acq_saw_daq_running.store(true, std::memory_order_release);
    const auto run_man = ports.daq->GetCurrentRun();
    if (run_man.ok && !run_man.run_id.empty()) {
      std::lock_guard<std::mutex> lk(state_mu);
      latest_daq.current_run_id = run_man.run_id;
      if (!run_man.run_dir.empty()) latest_daq.current_run_dir = run_man.run_dir;
    }
    (void)CurrentDaqState();
    return true;
  }

  void ExportRunSnapshotOnSeal(const std::string& run_dir,
                                 const std::string& run_id,
                                 bool force_refresh = false) {
    if (!ports.calib || run_dir.empty()) {
      return;
    }
    std::error_code ec;
    if (!std::filesystem::is_directory(run_dir, ec)) {
      return;
    }
    const std::string zst_path = (std::filesystem::path(run_dir) / "conditions.cond.db.zst").string();
    {
      std::lock_guard<std::mutex> lk(state_mu);
      if (!force_refresh &&
          (exported_run_dirs.count(run_dir) > 0U || std::filesystem::is_regular_file(zst_path, ec))) {
        return;
      }
    }
    std::string err;
    if (ports.calib->ExportRunSnapshotZstd(zst_path, run_id, err)) {
      std::lock_guard<std::mutex> lk(state_mu);
      exported_run_dirs.insert(run_dir);
    }
  }

  void BootRecoverRunSnapshots() {
    if (!ports.calib || opts.daq_output_dir.empty()) {
      return;
    }
    std::error_code ec;
    if (!std::filesystem::is_directory(opts.daq_output_dir, ec)) {
      return;
    }
    for (const auto& entry : std::filesystem::directory_iterator(opts.daq_output_dir, ec)) {
      if (!entry.is_directory(ec)) continue;
      const auto dir_path = entry.path();
      if (std::filesystem::is_regular_file(dir_path / "conditions.cond.db.zst", ec)) {
        continue;
      }
      bool has_capture_artifacts = std::filesystem::is_regular_file(dir_path / "manifest.json", ec) ||
                                   std::filesystem::is_regular_file(dir_path / "run_manifest.json", ec);
      if (!has_capture_artifacts) {
        for (const auto& child : std::filesystem::directory_iterator(dir_path, ec)) {
          const auto ext = child.path().extension().string();
          if (ext == ".mcap" || ext == ".dat") {
            has_capture_artifacts = true;
            break;
          }
        }
      }
      if (has_capture_artifacts) {
        ExportRunSnapshotOnSeal(dir_path.string(), dir_path.filename().string(), false);
      }
    }
  }

  void StopDaqOwnedRun(std::uint32_t timeout_ms) {
    if (!ports.daq || !core_owns_active_daq_run.load(std::memory_order_acquire)) {
      return;
    }
    const auto pre_st = ports.daq->GetStatus();
    const auto pre_run = ports.daq->GetCurrentRun();
    std::string seal_dir = !pre_run.run_dir.empty() ? pre_run.run_dir : pre_st.current_run_dir;
    std::string seal_id = !pre_run.run_id.empty() ? pre_run.run_id : pre_st.current_run_id;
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
    acq_saw_daq_running.store(false, std::memory_order_release);
    if (!seal_dir.empty()) {
      ExportRunSnapshotOnSeal(seal_dir, seal_id, true);
    }
  }

  bool RestartPausedOwnedDaqRun(std::string& err_out) {
    if (!paused_owned_daq_run.exchange(false, std::memory_order_acq_rel)) {
      return true;
    }
    if (!ports.daq) {
      return true;
    }
    std::string th_file;
    std::string th_sha;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      th_file = !active_threshold_file.empty() ? active_threshold_file : lkg_threshold_file;
      th_sha = !active_threshold_sha256.empty() ? active_threshold_sha256 : lkg_threshold_sha256;
    }
    if (!StartPhysicsWithThresholdInternal(th_file, th_sha, "cosmic", err_out)) {
      muon::v1::TransitionRecord ftr;
      if (fsm.LatchFault(muon::v1::FAULT_CAUSE_RECIPE_FAILURE, err_out, false, &ftr)) {
        RecordTransitionAndNotify(ftr, err_out);
      }
      return false;
    }
    return true;
  }

  void AutoClearOperatorPauseOnAutonomousRevert(const std::string& reason) {
    const auto snap = fsm.Snapshot();
    if (snap.authority != muon::v1::AUTHORITY_KIND_AUTONOMOUS) {
      return;
    }
    const bool has_op_pause =
        std::find(snap.pause_reasons.begin(), snap.pause_reasons.end(),
                  muon::v1::PAUSE_REASON_OPERATOR) != snap.pause_reasons.end();
    if (!has_op_pause) {
      return;
    }
    muon::v1::TransitionRecord ptr;
    const bool resumed =
        fsm.RemovePauseReason(muon::v1::PAUSE_REASON_OPERATOR, reason, &ptr);
    if (resumed) {
      RecordTransitionAndNotify(ptr, "Auto-cleared operator pause on revert to AUTONOMOUS");
      if (paused_owned_daq_run.load(std::memory_order_acquire)) {
        const auto gen = recipe_run_gen.load(std::memory_order_acquire);
        PostWorker([this, gen]() {
          if (shutting_down_.load(std::memory_order_acquire) ||
              recipe_run_gen.load(std::memory_order_acquire) != gen) {
            return;
          }
          const auto st_now = fsm.Snapshot();
          if (st_now.lifecycle != muon::v1::LIFECYCLE_STATE_ACQUIRING) {
            return;
          }
          daq_switching.store(true, std::memory_order_release);
          std::string err;
          if (!RestartPausedOwnedDaqRun(err) && !err.empty()) {
            muon::v1::TransitionRecord ftr;
            if (fsm.LatchFault(muon::v1::FAULT_CAUSE_RECIPE_FAILURE, err, false, &ftr)) {
              RecordTransitionAndNotify(ftr, err);
            }
          }
          daq_switching.store(false, std::memory_order_release);
          NotifyStatus();
        });
      }
    }
  }

  PolicyEvalContext BuildPolicyEvalContextLocked() const {
    PolicyEvalContext ctx{};
    ctx.snapshot = fsm.Snapshot();
    ctx.observation = latest_obs;
    ctx.has_lkg_threshold = !lkg_threshold_file.empty();
    const auto now = std::chrono::steady_clock::now();
    ctx.time_since_last_baseline_s =
        has_completed_baseline
            ? std::chrono::duration<double>(now - last_baseline_completed).count()
            : 0.0;
    ctx.deferred_excavating_s =
        baseline_deferral_active
            ? std::chrono::duration<double>(now - baseline_first_due).count()
            : 0.0;
    ctx.time_since_slow_drift_recal_s =
        has_slow_drift_recal
            ? std::chrono::duration<double>(now - last_slow_drift_recal).count()
            : static_cast<double>(opts.baseline_cooldown_seconds) + 1.0;
    ctx.baseline_interval_seconds = opts.baseline_interval_seconds;
    ctx.baseline_cooldown_seconds = opts.baseline_cooldown_seconds;
    ctx.baseline_max_deferral_seconds = opts.baseline_max_deferral_seconds;
    ctx.drift_deadband_mean_adc = opts.drift_deadband_mean_adc;
    ctx.drift_deadband_sigma_ratio = opts.drift_deadband_sigma_ratio;
    ctx.hardware_threshold_policy = opts.hardware_threshold_policy;
    ctx.rethreshold_policy = opts.rethreshold_policy;
    ctx.hot_strip_policy = opts.hot_strip_policy;
    ctx.motion_policy = opts.motion_policy;
    ctx.microphonics_policy = opts.microphonics_policy;
    ctx.rate_abs_min_hz = opts.canary_min_rate_hz;
    ctx.rate_abs_max_hz = opts.canary_max_rate_hz;
    ctx.fast_runaway_alert = latest_feedback.fast_runaway_alert;
    ctx.slow_drift_flagged = latest_feedback.slow_drift_flagged;
    ctx.allow_slow_drift_recal =
        (opts.hardware_threshold_policy == "rate_stabilized" ||
         opts.hardware_threshold_policy == "drift_trend" ||
         opts.hardware_threshold_policy == "adaptive_bounded") &&
        opts.rethreshold_policy != "frozen" && opts.rethreshold_policy != "monitor_only";
    ctx.existing_hot_mask = runtime_hot_mask;
    return ctx;
  }

  PolicyEvalDecision EvaluatePolicyDirect(std::string_view policy_id,
                                          const PolicyEvalContext& ctx) const {
    {
      std::lock_guard<std::mutex> lk(state_mu);
      if (!active_profile.enabled_policies.empty() &&
          active_profile.enabled_policies.count(std::string(policy_id)) == 0U &&
          policy_id != "alignment_staging" && policy_id != "hot_strip_overlay") {
        return {};
      }
    }
    auto pol = PolicyPluginRegistry().Create(std::string(policy_id));
    return pol ? pol->Evaluate(ctx) : PolicyEvalDecision{};
  }

  bool SleepInterruptibleInternal(std::uint64_t gen, double seconds) {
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
      std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    return !shutting_down_.load(std::memory_order_acquire) &&
           recipe_run_gen.load(std::memory_order_acquire) == gen;
  }

  bool RunPedestalCycleInternal(std::uint64_t gen,
                                const std::string& step_id,
                                const std::string& params_json,
                                bool& out_promoted_directly,
                                std::string& err_out) {
    out_promoted_directly = false;
    Json params = Json::object();
    try {
      if (!params_json.empty()) params = Json::parse(params_json);
    } catch (...) {
    }

    daq_switching.store(true, std::memory_order_release);
    struct SwitchGuard {
      std::atomic<bool>& flg;
      ~SwitchGuard() { flg.store(false, std::memory_order_release); }
    } sg{daq_switching};

    {
      std::lock_guard<std::mutex> lk(state_mu);
      last_pedestal_promoted_directly = false;
      candidate_pedestal_file.clear();
      candidate_pedestal_sha256.clear();
      candidate_threshold_file.clear();
      candidate_threshold_ecsv_file.clear();
      candidate_threshold_sha256.clear();
    }

    muon::v1::TransitionRecord ctr;
    if (fsm.EnterCalibrating(step_id, "Running 0x0F baseline pedestal calibration", &ctr)) {
      RecordTransitionAndNotify(ctr, "Entered Calibrating for " + step_id);
    }
    NotifyStatus();

    if (!ports.daq) {
      return true;
    }

    EnsureAllDomainLeases(/*acquire_missing=*/true);
    std::string daq_tok;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      const auto it = domain_leases.find("daq");
      if (it != domain_leases.end()) daq_tok = it->second.token;
    }

    if (!EnsureDaqReadyForConfigureInternal(err_out)) {
      return false;
    }

    DaqPortConfigureParams cp{};
    cp.work_mode = "baseline";
    cp.fired_strips = opts.trigger_fired_strips;
    cp.trigger_layers = opts.trigger_layers;
    cp.campaign_id = opts.identity.campaign_id;
    cp.target_id = opts.identity.station_id;
    cp.run_type = "baseline_calib";
    cp.threshold_convention = opts.threshold_convention;
    cp.chips_per_adm_list = opts.chips_per_adm_list;
    cp.adm_enable_mask = opts.adm_enable_mask;
    cp.detector_id = opts.detector_id;
    cp.site_id = opts.site_id;
    cp.device_id = opts.device_id;

    const auto cfg_res = ports.daq->Configure(cp, daq_tok);
    (void)WaitDaqSettledInternal(5000U, nullptr);
    if (!cfg_res.ok) {
      err_out = "DAQ configure(baseline) failed: " + cfg_res.message;
      return false;
    }
    const auto start_res = ports.daq->Start(daq_tok);
    (void)WaitDaqSettledInternal(5000U, nullptr);
    if (!start_res.ok) {
      err_out = "DAQ start(baseline) failed: " + start_res.message;
      return false;
    }
    core_owns_active_daq_run.store(true, std::memory_order_release);
    owned_daq_run_gen.store(gen, std::memory_order_release);
    const auto calib_started_utc = NowUtcNs();
    NotifyLegacyEvent("muon.instrument.baseline_started", "info", "Started 0x0F baseline capture");

    const double dwell_s =
        ports.calib ? params.value("duration_s", static_cast<double>(opts.baseline_duration_s))
                    : 0.15;
    if (!SleepInterruptibleInternal(gen, dwell_s)) {
      StopDaqOwnedRun(3000U);
      err_out = "Baseline interrupted";
      return false;
    }

    const auto pre_stop_run = ports.daq->GetCurrentRun();
    const auto pre_stop_st = ports.daq->GetStatus();
    (void)ports.daq->Stop(daq_tok);
    core_owns_active_daq_run.store(false, std::memory_order_release);
    (void)WaitDaqSettledInternal(5000U, nullptr);

    auto run_man = ports.daq->GetCurrentRun();
    if (run_man.run_id.empty()) run_man.run_id = pre_stop_run.run_id;
    if (run_man.run_dir.empty()) run_man.run_dir = pre_stop_run.run_dir;
    if (run_man.run_id.empty()) run_man.run_id = pre_stop_st.current_run_id;
    if (run_man.run_dir.empty()) run_man.run_dir = pre_stop_st.current_run_dir;
    if (run_man.run_dir.empty() && !run_man.run_id.empty() && !opts.daq_output_dir.empty()) {
      run_man.run_dir = opts.daq_output_dir + "/" + run_man.run_id;
    }
    if (!run_man.run_dir.empty()) {
      ExportRunSnapshotOnSeal(run_man.run_dir, run_man.run_id, true);
    }

    if (!ports.calib || run_man.run_dir.empty()) {
      return true;
    }

    std::uint64_t seq = 0U;
    std::string regime_lbl = "quiet";
    {
      std::lock_guard<std::mutex> lk(state_mu);
      seq = ++cycle_seq;
      last_baseline_run_id = run_man.run_id;
      regime_lbl = latest_obs.context_regime_label.empty() ? "quiet"
                                                           : latest_obs.context_regime_label;
    }
    const std::string cycle_dir = opts.work_dir + "/cycle_" + std::to_string(seq);
    EnsureDir(cycle_dir);

    CalibBaselineRequest breq{};
    breq.input_path = run_man.run_dir;
    breq.out_csv = cycle_dir + "/pedestal_calibration.csv";
    breq.out_meta = cycle_dir + "/pedestal_calibration.meta.json";
    breq.channel_map_path = opts.channel_map_path;
    breq.conditions_db_dir = opts.conditions_db_dir;
    breq.contracts_dir = opts.contracts_dir;
    breq.regime_label = regime_lbl;
    breq.campaign_id = opts.identity.campaign_id;
    breq.source_run_id = run_man.run_id;
    breq.snapshot_id = opts.identity.campaign_id + "-ped-" + std::to_string(seq);
    breq.valid_from_utc_ns = calib_started_utc;

    const auto bres = ports.calib->ExtractBaseline(breq);
    if (!bres.ok) {
      err_out = "Baseline extraction failed: " + bres.error;
      NotifyLegacyEvent("muon.instrument.calibration_failed", "critical", err_out);
      return false;
    }
    {
      std::lock_guard<std::mutex> lk(state_mu);
      candidate_pedestal_file = bres.out_csv;
      candidate_pedestal_sha256 = bres.sha256;
      candidate_median_mean_adc = bres.median_mean_adc;
      candidate_median_sigma_adc = bres.median_sigma_adc;
    }
    if (bres.pedestal_iov_published && ports.dqm) {
      (void)ports.dqm->ReloadConditions("pedestal_calib");
    }

    bool skip_threshold_build = false;
    bool within_deadband = false;
    double d_mean = 0.0;
    double d_sigma_ratio = 0.0;
    std::string keep_lkg_file;
    std::string keep_lkg_sha;
    std::vector<DqmHotChannel> mask_copy;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      ++baselines_completed;
      has_completed_baseline = true;
      last_baseline_completed = std::chrono::steady_clock::now();
      baseline_deferral_active = false;
      last_baseline_sha256 = bres.sha256;

      const bool resume_if_unchanged = params.value("resume_acquiring_if_unchanged", true);
      if (!lkg_threshold_file.empty()) {
        if (opts.hardware_threshold_policy == "frozen" ||
            opts.rethreshold_policy == "frozen" ||
            opts.rethreshold_policy == "monitor_only") {
          prev_baseline_median_mean = bres.median_mean_adc;
          prev_baseline_median_sigma = bres.median_sigma_adc;
          has_prev_baseline_stats = true;
          skip_threshold_build = true;
          keep_lkg_file = lkg_threshold_file;
          keep_lkg_sha = lkg_threshold_sha256;
        } else if (has_prev_baseline_stats && runtime_hot_mask.empty()) {
          d_mean = std::fabs(bres.median_mean_adc - prev_baseline_median_mean);
          d_sigma_ratio =
              (prev_baseline_median_sigma > 1e-6)
                  ? std::fabs(bres.median_sigma_adc - prev_baseline_median_sigma) /
                        prev_baseline_median_sigma
                  : 0.0;
          if (d_mean < opts.drift_deadband_mean_adc &&
              d_sigma_ratio < opts.drift_deadband_sigma_ratio) {
            within_deadband = true;
            keep_lkg_file = lkg_threshold_file;
            keep_lkg_sha = lkg_threshold_sha256;
          }
        }
      }
      if (!resume_if_unchanged) {
        skip_threshold_build = false;
        within_deadband = false;
      }
      if (!skip_threshold_build && !within_deadband) {
        prev_baseline_median_mean = bres.median_mean_adc;
        prev_baseline_median_sigma = bres.median_sigma_adc;
        has_prev_baseline_stats = true;
        mask_copy = runtime_hot_mask;
      }
    }

    if (skip_threshold_build || within_deadband) {
      std::string start_err;
      if (!StartPhysicsWithThresholdInternal(keep_lkg_file, keep_lkg_sha, "cosmic", start_err)) {
        err_out = start_err;
        return false;
      }
      {
        std::lock_guard<std::mutex> lk(state_mu);
        active_threshold_file = keep_lkg_file;
        active_threshold_sha256 = keep_lkg_sha;
        last_pedestal_promoted_directly = true;
        if (skip_threshold_build) {
          PersistThresholdEpochLocked(latest_daq.current_run_id);
        }
      }
      muon::v1::TransitionRecord atr;
      if (fsm.EnterAcquiring(
              step_id,
              skip_threshold_build ? "Resumed cosmic physics with frozen LKG threshold"
                                   : "Resumed cosmic physics within drift deadband",
              &atr)) {
        RecordTransitionAndNotify(atr, "Entered Acquiring with active LKG threshold");
      }
      out_promoted_directly = true;
      NotifyStatus();
      return true;
    }

    const std::string cfg_json_path = cycle_dir + "/campaign_config.resolved.json";
    if (!opts.campaign_config_resolved_json.empty()) {
      (void)WriteTextFile(cfg_json_path, opts.campaign_config_resolved_json);
    }

    CalibThresholdRequest treq{};
    treq.pedestal_csv = bres.out_csv;
    treq.pedestal_meta = bres.out_meta;
    treq.campaign_config_path = opts.campaign_config_resolved_json.empty() ? std::string{}
                                                                           : cfg_json_path;
    treq.out_csv = cycle_dir + "/trigger_threshold_config.cond.ecsv";
    treq.out_meta = cycle_dir + "/trigger_threshold_config.meta.json";
    treq.daq_th_csv = cycle_dir + "/daq_thresholds.csv";
    treq.channel_map_path = opts.channel_map_path;
    treq.conditions_db_dir = opts.conditions_db_dir;
    treq.contracts_dir = opts.contracts_dir;
    treq.snapshot_id = opts.identity.campaign_id + "-th-" + std::to_string(seq);
    treq.hot_mask_overlay = std::move(mask_copy);

    const auto tres = ports.calib->BuildThresholds(treq);
    if (!tres.ok || !tres.plane_budget_ok) {
      err_out = "Threshold build rejected: " + tres.error;
      NotifyLegacyEvent("muon.instrument.threshold_build_rejected", "critical", err_out);
      return false;
    }

    {
      std::lock_guard<std::mutex> lk(state_mu);
      candidate_threshold_file = tres.out_csv;
      candidate_threshold_ecsv_file = tres.out_csv;
      candidate_threshold_sha256 = tres.sha256;
      if (params.value("update_lkg", false)) {
        lkg_threshold_file = candidate_threshold_file;
        lkg_threshold_sha256 = candidate_threshold_sha256;
        active_threshold_file = lkg_threshold_file;
        active_threshold_sha256 = lkg_threshold_sha256;
        ++threshold_epoch_id;
        PersistThresholdEpochLocked(latest_daq.current_run_id);
      }
    }
    return true;
  }

  bool RunCanaryAndPromoteOrRollbackInternal(std::uint64_t gen,
                                            const std::string& step_id,
                                            const std::string& params_json,
                                            bool& out_rolled_back,
                                            std::string& err_out) {
    out_rolled_back = false;
    bool promoted_prev = false;
    std::string keep_lkg_file;
    std::string keep_lkg_sha;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      if (last_pedestal_promoted_directly && !lkg_threshold_file.empty()) {
        last_pedestal_promoted_directly = false;
        promoted_prev = true;
        keep_lkg_file = lkg_threshold_file;
        keep_lkg_sha = lkg_threshold_sha256;
      } else if (candidate_threshold_file.empty() && !lkg_threshold_file.empty()) {
        promoted_prev = true;
        keep_lkg_file = lkg_threshold_file;
        keep_lkg_sha = lkg_threshold_sha256;
      }
    }
    if (promoted_prev) {
      if (!core_owns_active_daq_run.load(std::memory_order_acquire)) {
        std::string start_err;
        if (!StartPhysicsWithThresholdInternal(keep_lkg_file, keep_lkg_sha, "cosmic", start_err)) {
          err_out = start_err;
          return false;
        }
      }
      muon::v1::TransitionRecord atr;
      if (fsm.EnterAcquiring(step_id, "Keeping frozen/deadband LKG threshold", &atr)) {
        RecordTransitionAndNotify(atr, "Entered Acquiring with active LKG threshold");
      }
      NotifyStatus();
      return true;
    }

    Json params = Json::object();
    try {
      if (!params_json.empty()) params = Json::parse(params_json);
    } catch (...) {
    }
    const bool rollback_on_fail = params.value("rollback_on_fail", true);

    daq_switching.store(true, std::memory_order_release);
    struct SwitchGuard {
      std::atomic<bool>& flg;
      ~SwitchGuard() { flg.store(false, std::memory_order_release); }
    } sg{daq_switching};

    muon::v1::TransitionRecord vtr;
    if (fsm.EnterVerifying(step_id, "Verifying candidate trigger thresholds", &vtr)) {
      RecordTransitionAndNotify(vtr, "Entered Verifying for " + step_id);
    }
    NotifyStatus();

    std::string cand_file;
    std::string cand_ecsv_file;
    std::string cand_sha;
    std::string cand_ped_file;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      cand_file = candidate_threshold_file;
      cand_ecsv_file = candidate_threshold_ecsv_file;
      cand_sha = candidate_threshold_sha256;
      cand_ped_file = candidate_pedestal_file;
    }

    if (!ports.daq || !ports.calib) {
      if (!SleepInterruptibleInternal(gen, 0.08)) return false;
      {
        std::lock_guard<std::mutex> lk(state_mu);
        if (!cand_file.empty()) {
          lkg_threshold_file = cand_file;
          lkg_threshold_sha256 = cand_sha;
          active_threshold_file = cand_file;
          active_threshold_sha256 = cand_sha;
          ++threshold_epoch_id;
          ++canaries_passed;
        }
      }
      muon::v1::TransitionRecord atr;
      if (fsm.EnterAcquiring(step_id, "Canary passed", &atr)) {
        RecordTransitionAndNotify(atr, "Entered Acquiring");
      }
      NotifyStatus();
      return true;
    }

    const double canary_dur_s =
        params.value("duration_s", static_cast<double>(opts.canary_duration_s));
    const double min_hz = params.value("min_rate_hz", opts.canary_min_rate_hz);
    const double max_hz = params.value("max_rate_hz", opts.canary_max_rate_hz);

    if (!StartPhysicsWithThresholdInternal(cand_file, cand_sha, "canary", err_out)) {
      {
        std::lock_guard<std::mutex> lk(state_mu);
        ++canaries_failed;
        last_error = err_out;
      }
      NotifyLegacyEvent("muon.instrument.canary_failed", "critical", err_out);
      // Enter rollback or fault below
    } else {
      NotifyLegacyEvent("muon.instrument.canary_started", "info",
                        "Started 0x0B canary verification",
                        Json{{"threshold_sha256", cand_sha},
                             {"duration_seconds", canary_dur_s}}.dump());
      const auto start_st = ports.daq->GetStatus();
      const std::uint64_t start_frames = start_st.ok ? start_st.valid_frames : 0U;
      const auto canary_t0 = std::chrono::steady_clock::now();
      std::uint64_t samples = 0U;
      std::uint64_t violations = 0U;
      double rate_sum = 0.0;
      bool daq_fault = false;
      DqmPortStatus last_dqm{};

      while (true) {
        if (shutting_down_.load(std::memory_order_acquire) ||
            recipe_run_gen.load(std::memory_order_acquire) != gen) {
          StopDaqOwnedRun(3000U);
          err_out = "Canary interrupted";
          return false;
        }
        const auto st = ports.daq->GetStatus();
        if (!st.ok || st.state == "fault" || st.state == "error" || st.health == "fault") {
          daq_fault = true;
          err_out = "DAQ entered fault during canary verification";
          break;
        }
        if (ports.dqm) {
          last_dqm = ports.dqm->GetStatus();
          if (last_dqm.ok) {
            std::lock_guard<std::mutex> lk(state_mu);
            latest_rate_1s_hz = last_dqm.trigger_rate_1s_hz;
            latest_rate_10s_hz = last_dqm.trigger_rate_10s_hz;
          }
        }
        const double elapsed_s =
            std::chrono::duration<double>(std::chrono::steady_clock::now() - canary_t0).count();
        const double warmup_s =
            (canary_dur_s >= 4.0) ? 2.0 : std::min(1.0, 0.5 * canary_dur_s);
        if (last_dqm.ok && elapsed_s >= warmup_s) {
          PolicyEvalContext pctx{};
          {
            std::lock_guard<std::mutex> lk(state_mu);
            pctx = BuildPolicyEvalContextLocked();
          }
          pctx.dqm = last_dqm;
          pctx.canary_elapsed_s = elapsed_s;
          pctx.canary_rate_1s_hz = last_dqm.trigger_rate_1s_hz;
          pctx.canary_frames = last_dqm.frames;
          pctx.rate_abs_min_hz = min_hz;
          pctx.rate_abs_max_hz = max_hz;
          const auto dec = EvaluatePolicyDirect("alignment_staging", pctx);
          ++samples;
          rate_sum += last_dqm.trigger_rate_1s_hz;
          if (dec.canary_rate_violation) ++violations;
        }
        if (elapsed_s >= canary_dur_s) {
          break;
        }
        std::this_thread::sleep_for(
            std::chrono::milliseconds(std::max<std::uint32_t>(20U, opts.canary_poll_step_ms)));
      }

      const auto end_st = ports.daq->GetStatus();
      StopDaqOwnedRun(3000U);

      const bool dqm_missing = (ports.dqm != nullptr) && (samples == 0U || !last_dqm.ok);
      const bool no_frames =
          daq_fault || dqm_missing ||
          ((end_st.valid_frames <= start_frames) && (!last_dqm.ok || last_dqm.frames == 0U));
      const bool rate_failed = (samples > 0U) && (violations * 2U > samples);

      if (!no_frames && !rate_failed) {
        std::string promoted_lkg = cand_file;
        std::string prev_lkg_file;
        std::string prev_lkg_sha;
        std::uint64_t new_ep = 0U;
        CalibThresholdEpochState ep_commit{};
        std::string commit_run_id;
        double mean_r = 0.0;
        {
          std::lock_guard<std::mutex> lk(state_mu);
          prev_lkg_file = lkg_threshold_file;
          prev_lkg_sha = lkg_threshold_sha256;
          new_ep = threshold_epoch_id + 1U;
          if (!opts.work_dir.empty() && !cand_file.empty()) {
            const std::string sha_prefix =
                cand_sha.size() >= 12U ? cand_sha.substr(0, 12U) : std::string("epoch");
            const std::string imm = opts.work_dir + "/lkg_epoch_" + std::to_string(new_ep) +
                                    "_" + sha_prefix + ".cond.ecsv";
            if (CopyFileToImmutablePath(cand_file, imm)) promoted_lkg = imm;
          }
          mean_r =
              (samples > 0U) ? (rate_sum / static_cast<double>(samples)) : latest_rate_1s_hz;

          ep_commit.campaign_id = opts.identity.campaign_id;
          ep_commit.threshold_epoch_id = new_ep;
          ep_commit.hardware_threshold_policy = opts.hardware_threshold_policy;
          ep_commit.active_threshold_file = promoted_lkg;
          ep_commit.active_threshold_sha256 = cand_sha;
          ep_commit.lkg_threshold_file = promoted_lkg;
          ep_commit.lkg_threshold_sha256 = cand_sha;
          ep_commit.last_baseline_run_id = last_baseline_run_id;
          ep_commit.last_baseline_sha256 = last_baseline_sha256;
          ep_commit.has_baseline_stats = has_prev_baseline_stats;
          ep_commit.median_mean_adc = prev_baseline_median_mean;
          ep_commit.median_sigma_adc = prev_baseline_median_sigma;
          ep_commit.observed_utc_ns = NowUtcNs();
          commit_run_id = !last_baseline_run_id.empty() ? last_baseline_run_id
                                                        : latest_daq.current_run_id;
        }

        // Phase 2 atomic commit into `online` ONLY after 0x04 canary passed!
        bool commit_ok = true;
        std::string commit_err;
        if (ports.calib) {
          std::string ped_sha_out, th_sha_out;
          const std::string& th_src =
              !cand_ecsv_file.empty() ? cand_ecsv_file : promoted_lkg;
          commit_ok = ports.calib->CommitCanaryPedestalAndThresholdOnline(
              new_ep, opts.identity.campaign_id, commit_run_id, cand_ped_file, th_src,
              opts.hardware_threshold_policy, ep_commit, ped_sha_out, th_sha_out,
              commit_err);
        }

        if (!commit_ok) {
          if (promoted_lkg != cand_file && !promoted_lkg.empty()) {
            std::error_code rm_ec;
            std::filesystem::remove(promoted_lkg, rm_ec);
          }
          {
            std::lock_guard<std::mutex> lk(state_mu);
            ++canaries_failed;
            last_error = commit_err.empty()
                             ? "CommitCanaryPedestalAndThresholdOnline failed after passed canary"
                             : ("Canary online commit failed: " + commit_err);
            err_out = last_error;
          }
          NotifyLegacyEvent("muon.instrument.canary_commit_failed", "critical", err_out);
          if (rollback_on_fail && !prev_lkg_file.empty()) {
            muon::v1::TransitionRecord rtr;
            if (fsm.EnterRollingBack(step_id,
                                     "Rolling back to LKG threshold after online commit failure",
                                     &rtr)) {
              RecordTransitionAndNotify(rtr, "Entered RollingBack after commit failure");
            }
            NotifyStatus();
            std::string rb_err;
            if (!StartPhysicsWithThresholdInternal(prev_lkg_file, prev_lkg_sha, "cosmic",
                                                   rb_err)) {
              err_out = "LKG rollback after commit failure failed: " + rb_err;
              muon::v1::TransitionRecord ftr;
              if (fsm.LatchFault(muon::v1::FAULT_CAUSE_CANARY_ROLLBACK_FAILED, err_out, false,
                                 &ftr)) {
                RecordTransitionAndNotify(ftr, err_out);
              }
              NotifyStatus();
              return false;
            }
            std::uint64_t prev_ep_copy = 0U;
            std::string rb_run_id;
            {
              std::lock_guard<std::mutex> lk(state_mu);
              ++rollbacks_executed;
              active_threshold_file = prev_lkg_file;
              active_threshold_sha256 = prev_lkg_sha;
              prev_ep_copy = threshold_epoch_id;
              rb_run_id = latest_daq.current_run_id;
              PersistThresholdEpochLocked(rb_run_id);
            }
            if (ports.calib) {
              std::string rb_audit_err;
              (void)ports.calib->RecordCanaryRollbackAudit(
                  prev_ep_copy, opts.identity.campaign_id, rb_run_id, prev_lkg_sha,
                  "0x04 canary passed but online commit failed; restored LKG TriggerThresholdConfig",
                  rb_audit_err);
            }
            NotifyLegacyEvent("muon.instrument.canary_commit_failed_rollback", "critical",
                              "Canary commit failed; rolled back to LKG TriggerThresholdConfig",
                              Json{{"lkg_threshold_sha256", prev_lkg_sha}}.dump());
          }
          muon::v1::TransitionRecord ftr;
          if (fsm.LatchFault(muon::v1::FAULT_CAUSE_RECIPE_FAILURE, err_out, false, &ftr)) {
            RecordTransitionAndNotify(ftr, err_out);
          }
          NotifyStatus();
          return false;
        }

        {
          std::lock_guard<std::mutex> lk(state_mu);
          ++canaries_passed;
          threshold_epoch_id = new_ep;
          lkg_threshold_file = promoted_lkg;
          lkg_threshold_sha256 = cand_sha;
          active_threshold_file = lkg_threshold_file;
          active_threshold_sha256 = lkg_threshold_sha256;
          last_error.clear();
          feedback.NoteEpochChange("threshold_epoch_" + std::to_string(new_ep),
                                   std::chrono::steady_clock::now());
          if (mean_r > 0.0) feedback.ResetBaselineReference(mean_r);
        }

        if (ports.dqm) {
          (void)ports.dqm->ReloadConditions("canary_0x04_committed");
        }

        std::string phys_err;
        if (!StartPhysicsWithThresholdInternal(promoted_lkg, cand_sha, "cosmic", phys_err)) {
          err_out = phys_err;
          muon::v1::TransitionRecord ftr;
          if (fsm.LatchFault(muon::v1::FAULT_CAUSE_RECIPE_FAILURE, err_out, false, &ftr)) {
            RecordTransitionAndNotify(ftr, err_out);
          }
          NotifyStatus();
          return false;
        }
        NotifyLegacyEvent("muon.instrument.canary_passed", "info",
                          "Canary verified; promoted threshold snapshot to LKG",
                          Json{{"lkg_threshold_sha256", cand_sha},
                               {"threshold_epoch_id", new_ep}}.dump());
        muon::v1::TransitionRecord atr;
        if (fsm.EnterAcquiring(step_id, "Canary verified; running cosmic physics", &atr)) {
          RecordTransitionAndNotify(atr, "Entered Acquiring after canary verify");
        }
        NotifyStatus();
        return true;
      }

      // Canary FAILED -> record & handle LKG rollback!
      {
        std::lock_guard<std::mutex> lk(state_mu);
        ++canaries_failed;
        if (!daq_fault) {
          last_error = no_frames
                           ? (dqm_missing ? "Canary DQM telemetry missing/unreachable"
                                          : "Canary produced zero frames")
                           : ("Canary rate out of bounds [" + std::to_string(min_hz) + ", " +
                              std::to_string(max_hz) + "] Hz (observed " +
                              std::to_string(latest_rate_1s_hz) + " Hz)");
        } else {
          last_error = err_out;
        }
      }
      NotifyLegacyEvent("muon.instrument.canary_failed", "critical", last_error);
    }

    // Rollback to LKG threshold after canary failure.
    std::string lkg_file_copy;
    std::string lkg_sha_copy;
    std::uint64_t lkg_epoch_copy{0};
    {
      std::lock_guard<std::mutex> lk(state_mu);
      lkg_file_copy = lkg_threshold_file;
      lkg_sha_copy = lkg_threshold_sha256;
      lkg_epoch_copy = threshold_epoch_id;
    }
    if (!rollback_on_fail || lkg_file_copy.empty()) {
      err_out = lkg_file_copy.empty()
                    ? "Canary failed with no LKG threshold to roll back to"
                    : last_error;
      muon::v1::TransitionRecord ftr;
      if (fsm.LatchFault(muon::v1::FAULT_CAUSE_RECIPE_FAILURE, err_out, false, &ftr)) {
        RecordTransitionAndNotify(ftr, err_out);
      }
      NotifyStatus();
      return false;
    }

    muon::v1::TransitionRecord rtr;
    if (fsm.EnterRollingBack(step_id, "Rolling back to LKG threshold after canary failure", &rtr)) {
      RecordTransitionAndNotify(rtr, "Entered RollingBack");
    }
    NotifyStatus();

    std::string rb_err;
    if (!StartPhysicsWithThresholdInternal(lkg_file_copy, lkg_sha_copy, "cosmic", rb_err)) {
      err_out = "LKG rollback start failed: " + rb_err;
      muon::v1::TransitionRecord ftr;
      if (fsm.LatchFault(muon::v1::FAULT_CAUSE_CANARY_ROLLBACK_FAILED, err_out, false, &ftr)) {
        RecordTransitionAndNotify(ftr, err_out);
      }
      NotifyStatus();
      return false;
    }
    {
      std::lock_guard<std::mutex> lk(state_mu);
      ++rollbacks_executed;
      active_threshold_file = lkg_file_copy;
      active_threshold_sha256 = lkg_sha_copy;
      PersistThresholdEpochLocked(latest_daq.current_run_id);
    }
    if (ports.calib) {
      std::string rb_audit_err;
      if (!ports.calib->RecordCanaryRollbackAudit(
              lkg_epoch_copy, opts.identity.campaign_id, latest_daq.current_run_id, lkg_sha_copy,
              "0x04 canary failed; restored LKG TriggerThresholdConfig", rb_audit_err) &&
          !rb_audit_err.empty()) {
        NotifyLegacyEvent("muon.instrument.canary_rollback_audit_warning", "warning",
                          rb_audit_err);
      }
    }
    NotifyLegacyEvent("muon.instrument.canary_failed_rollback", "critical",
                      "Rolled back to last-known-good TriggerThresholdConfig and resumed physics",
                      Json{{"lkg_threshold_sha256", lkg_sha_copy}}.dump());
    muon::v1::TransitionRecord atr;
    if (fsm.EnterAcquiring(step_id, "Rollback complete; resumed LKG cosmic physics", &atr)) {
      RecordTransitionAndNotify(atr, "Resumed Acquiring after LKG rollback");
    }
    out_rolled_back = true;
    NotifyStatus();
    return true;
  }

  class RuntimeHostAdapter final : public IRecipeRuntimeHost {
   public:
    RuntimeHostAdapter(Impl& impl, std::uint64_t run_gen) : impl_(impl), gen_(run_gen) {}

    StatechartSnapshot Snapshot() const override { return impl_.fsm.Snapshot(); }
    bool ShouldAbort() const override {
      return impl_.shutting_down_.load(std::memory_order_acquire) ||
             impl_.recipe_run_gen.load(std::memory_order_acquire) != gen_;
    }
    bool SleepInterruptible(double seconds) override {
      return impl_.SleepInterruptibleInternal(gen_, seconds);
    }
    bool EnterCalibrating(const std::string& step_id, const std::string& reason) override {
      muon::v1::TransitionRecord tr;
      const bool ok = impl_.fsm.EnterCalibrating(step_id, reason, &tr);
      if (ok) impl_.RecordTransitionAndNotify(tr, reason);
      impl_.NotifyStatus();
      return ok;
    }
    bool EnterVerifying(const std::string& step_id, const std::string& reason) override {
      muon::v1::TransitionRecord tr;
      const bool ok = impl_.fsm.EnterVerifying(step_id, reason, &tr);
      if (ok) impl_.RecordTransitionAndNotify(tr, reason);
      impl_.NotifyStatus();
      return ok;
    }
    bool EnterRollingBack(const std::string& step_id, const std::string& reason) override {
      muon::v1::TransitionRecord tr;
      const bool ok = impl_.fsm.EnterRollingBack(step_id, reason, &tr);
      if (ok) impl_.RecordTransitionAndNotify(tr, reason);
      impl_.NotifyStatus();
      return ok;
    }
    bool EnterAcquiring(const std::string& step_id, const std::string& reason) override {
      if (impl_.ports.daq && impl_.ports.daq->GetStatus().state == "running") {
        impl_.acq_saw_daq_running.store(true, std::memory_order_release);
      }
      muon::v1::TransitionRecord tr;
      const bool ok = impl_.fsm.EnterAcquiring(step_id, reason, &tr);
      if (ok) impl_.RecordTransitionAndNotify(tr, reason);
      impl_.NotifyStatus();
      return ok;
    }
    bool LatchFault(muon::v1::FaultCause cause,
                    const std::string& detail,
                    bool requires_safety_ack) override {
      muon::v1::TransitionRecord tr;
      const bool ok = impl_.fsm.LatchFault(cause, detail, requires_safety_ack, &tr);
      if (ok) impl_.RecordTransitionAndNotify(tr, detail);
      impl_.NotifyStatus();
      return ok;
    }
    bool AddPauseReason(muon::v1::PauseReason reason_kind,
                        const std::string& reason_text) override {
      muon::v1::TransitionRecord tr;
      const bool ok = impl_.fsm.AddPauseReason(reason_kind, reason_text, &tr);
      if (ok) impl_.RecordTransitionAndNotify(tr, reason_text);
      impl_.NotifyStatus();
      return ok;
    }
    bool RemovePauseReason(muon::v1::PauseReason reason_kind,
                           const std::string& reason_text) override {
      muon::v1::TransitionRecord tr;
      const bool ok = impl_.fsm.RemovePauseReason(reason_kind, reason_text, &tr);
      if (ok) impl_.RecordTransitionAndNotify(tr, reason_text);
      impl_.NotifyStatus();
      return ok;
    }
    void EmitLegacyEvent(const std::string& event_type,
                         const std::string& severity,
                         const std::string& message,
                         const std::string& data_json) override {
      impl_.NotifyLegacyEvent(event_type, severity, message, data_json);
    }
    void SetStepProgressNote(double ratio, const std::string& msg) override {
      {
        std::lock_guard<std::mutex> lk(impl_.state_mu);
        impl_.active_recipe.progress_ratio = ratio;
        impl_.active_recipe.message = msg;
      }
      impl_.NotifyStatus();
    }
    void SetDaqSwitching(bool switching) override {
      impl_.daq_switching.store(switching, std::memory_order_release);
    }
    bool WaitDaqSettled(std::uint32_t timeout_ms, std::string* final_state_out) override {
      return impl_.WaitDaqSettledInternal(timeout_ms, final_state_out);
    }
    void StopDaqOwnedRun(std::uint32_t timeout_ms) override {
      impl_.StopDaqOwnedRun(timeout_ms);
    }
    bool RestartPausedOwnedDaqRun(std::string& err_out) override {
      return impl_.RestartPausedOwnedDaqRun(err_out);
    }
    void SetCoreOwnsActiveDaqRun(bool owned) override {
      if (owned) {
        impl_.owned_daq_run_gen.store(gen_, std::memory_order_release);
      }
      impl_.core_owns_active_daq_run.store(owned, std::memory_order_release);
    }
    bool CoreOwnsActiveDaqRun() const override {
      return impl_.core_owns_active_daq_run.load(std::memory_order_acquire);
    }
    void SetPausedOwnedDaqRun(bool paused) override {
      impl_.paused_owned_daq_run.store(paused, std::memory_order_release);
    }
    IDaqPort* DaqPort() const override { return impl_.ports.daq.get(); }
    IDqmPort* DqmPort() const override { return impl_.ports.dqm.get(); }
    ICalibrationPort* CalibPort() const override { return impl_.ports.calib.get(); }
    IDomainPort* ResolveDomainPort(std::string_view domain) const override {
      return impl_.ResolveDomainPort(domain);
    }
    std::string DomainLeaseToken(std::string_view domain) const override {
      std::lock_guard<std::mutex> lk(impl_.state_mu);
      const auto it = impl_.domain_leases.find(std::string(domain));
      return (it != impl_.domain_leases.end()) ? it->second.token : std::string{};
    }
    bool IsDomainEnabled(std::string_view domain) const override {
      std::lock_guard<std::mutex> lk(impl_.state_mu);
      return impl_.IsDomainEnabledInProfileLocked(domain);
    }
    PolicyEvalDecision EvaluatePolicy(std::string_view policy_id,
                                      const PolicyEvalContext& ctx) const override {
      return impl_.EvaluatePolicyDirect(policy_id, ctx);
    }
    PolicyEvalContext BuildPolicyEvalContext() const override {
      DqmPortStatus dqm{};
      if (impl_.ports.dqm) dqm = impl_.ports.dqm->GetStatus();
      std::lock_guard<std::mutex> lk(impl_.state_mu);
      auto ctx = impl_.BuildPolicyEvalContextLocked();
      ctx.dqm = dqm;
      if (dqm.ok) {
        if (impl_.latest_obs.observed_utc_ns == 0 && !impl_.latest_obs.regime_authoritative) {
          ctx.observation.context_regime_label = dqm.regime_label;
          ctx.observation.context_noise_level =
              (dqm.regime_label == "excavating") ? "extreme" : dqm.muon_intrinsic_noise_level;
        }
      }
      return ctx;
    }
    bool RunPedestalCycle(const std::string& step_id,
                          const std::string& params_json,
                          bool& out_promoted_directly,
                          std::string& err_out) override {
      return impl_.RunPedestalCycleInternal(gen_, step_id, params_json, out_promoted_directly,
                                            err_out);
    }
    bool RunCanaryAndPromoteOrRollback(const std::string& step_id,
                                       const std::string& params_json,
                                       bool& out_rolled_back,
                                       std::string& err_out) override {
      return impl_.RunCanaryAndPromoteOrRollbackInternal(gen_, step_id, params_json,
                                                          out_rolled_back, err_out);
    }
    bool StartPhysicsWithLkgOrCandidate(const std::string& run_type,
                                      std::string& err_out) override {
      std::string th_file;
      std::string th_sha;
      {
        std::lock_guard<std::mutex> lk(impl_.state_mu);
        th_file = !impl_.active_threshold_file.empty()
                      ? impl_.active_threshold_file
                      : (!impl_.lkg_threshold_file.empty() ? impl_.lkg_threshold_file
                                                           : impl_.candidate_threshold_file);
        th_sha = !impl_.active_threshold_sha256.empty()
                     ? impl_.active_threshold_sha256
                     : (!impl_.lkg_threshold_sha256.empty() ? impl_.lkg_threshold_sha256
                                                            : impl_.candidate_threshold_sha256);
      }
      return impl_.StartPhysicsWithThresholdInternal(th_file, th_sha, run_type, err_out);
    }
    void NoteBaselineDeferredExcavating() override {
      bool emit = false;
      {
        std::lock_guard<std::mutex> lk(impl_.state_mu);
        if (!impl_.baseline_deferral_active) {
          impl_.baseline_deferral_active = true;
          impl_.baseline_first_due = std::chrono::steady_clock::now();
          ++impl_.baselines_deferred_excavating;
          emit = true;
        }
      }
      if (emit) {
        impl_.NotifyLegacyEvent("muon.instrument.baseline_deferred_excavating", "info",
                                "Deferred scheduled 0x0F baseline because regime is EXCAVATING");
      }
    }
    void ApplyHotStripOverlay(const std::vector<DqmHotChannel>& strips) override {
      {
        std::lock_guard<std::mutex> lk(impl_.state_mu);
        for (const auto& s : strips) impl_.runtime_hot_mask.push_back(s);
      }
      impl_.NotifyLegacyEvent("muon.instrument.hot_strip_overlay_updated", "warning",
                              "Added sustained hot strip(s) to runtime mask overlay");
    }
    void MarkSlowDriftRecalTriggered() override {
      std::lock_guard<std::mutex> lk(impl_.state_mu);
      impl_.has_slow_drift_recal = true;
      impl_.last_slow_drift_recal = std::chrono::steady_clock::now();
      impl_.slow_drift_event_emitted = false;
    }
    std::string AdoptCurrentRunIdIfRunning() override {
      if (!impl_.ports.daq) return {};
      const auto rm = impl_.ports.daq->GetCurrentRun();
      const auto st = impl_.ports.daq->GetStatus();
      const std::string rid = !rm.run_id.empty() ? rm.run_id : st.current_run_id;
      if (!rid.empty()) {
        std::lock_guard<std::mutex> lk(impl_.state_mu);
        impl_.latest_daq.current_run_id = rid;
      }
      impl_.acq_saw_daq_running.store(true, std::memory_order_release);
      return rid;
    }
    std::uint32_t PollIntervalMs() const override {
      return std::max<std::uint32_t>(30U, impl_.opts.poll_interval_ms);
    }
    double EmiCooldownSeconds() const override {
      return std::max(0.5, static_cast<double>(impl_.opts.baseline_cooldown_seconds));
    }
    void RecordEmiBackoffEntered() override {
      // Tracked via PauseReason + Journal/LegacyEvent
    }
    bool ConsumeOnDemandCalibration(double& k_sigma_out, std::uint32_t& duration_s_out) override {
      if (!impl_.on_demand_calib_requested.exchange(false, std::memory_order_acq_rel)) {
        return false;
      }
      k_sigma_out = impl_.on_demand_calib_ksigma.load(std::memory_order_acquire);
      duration_s_out = impl_.on_demand_calib_duration_s.load(std::memory_order_acquire);
      return true;
    }

   private:
    Impl& impl_;
    std::uint64_t gen_;
  };

  void RunRecipeAsync(std::uint64_t gen, RecipeDefinition recipe, bool startup_bl, bool adopt_run) {
    recipe_worker_active.store(true, std::memory_order_release);
    struct RecipeWorkerGuard {
      Impl* self;
      std::uint64_t run_gen;
      ~RecipeWorkerGuard() {
        if (self->recipe_run_gen.load(std::memory_order_acquire) == run_gen) {
          self->recipe_worker_active.store(false, std::memory_order_release);
          self->daq_switching.store(false, std::memory_order_release);
        }
        const auto st = self->fsm.Snapshot();
        const bool aborted_or_terminal =
            self->shutting_down_.load(std::memory_order_acquire) ||
            self->recipe_run_gen.load(std::memory_order_acquire) != run_gen ||
            st.lifecycle == muon::v1::LIFECYCLE_STATE_IDLE ||
            st.lifecycle == muon::v1::LIFECYCLE_STATE_FAULT;
        if (aborted_or_terminal &&
            self->core_owns_active_daq_run.load(std::memory_order_acquire) &&
            self->owned_daq_run_gen.load(std::memory_order_acquire) == run_gen) {
          self->StopDaqOwnedRun(3000U);
        }
      }
    } worker_guard{this, gen};

    EnsureAllDomainLeases(/*acquire_missing=*/true);
    RuntimeHostAdapter host(*this, gen);
    const std::size_t nsteps = recipe.steps.size();

    for (std::size_t idx = 0; idx < nsteps; ++idx) {
      if (host.ShouldAbort()) return;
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

      auto step_impl = RecipeStepRegistry().Create(step.step_type);
      if (!step_impl) {
        if (step.optional || step.on_failure == "skip") continue;
        muon::v1::TransitionRecord tr;
        if (fsm.LatchFault(muon::v1::FAULT_CAUSE_RECIPE_FAILURE,
                           "Missing registered recipe step: " + step.step_type, false, &tr)) {
          RecordTransitionAndNotify(tr, "Unregistered recipe step");
        }
        NotifyStatus();
        return;
      }

      RecipeStepExecContext sctx{};
      sctx.recipe = recipe;
      sctx.step = step;
      sctx.params_json = step.params_json;
      sctx.startup_baseline = startup_bl;
      sctx.adopt_if_running = adopt_run;
      sctx.host = &host;

      const auto res = step_impl->Execute(sctx);
      if (!res.ok) {
        if (res.aborted || host.ShouldAbort()) return;
        if (step.optional || step.on_failure == "skip") continue;
        if (fsm.Snapshot().lifecycle != muon::v1::LIFECYCLE_STATE_FAULT) {
          muon::v1::TransitionRecord tr;
          if (fsm.LatchFault(muon::v1::FAULT_CAUSE_RECIPE_FAILURE,
                             res.error.empty() ? ("Step failed: " + step.step_id) : res.error,
                             false, &tr)) {
            RecordTransitionAndNotify(tr, "Recipe step failure");
          }
          NotifyStatus();
        }
        return;
      }
      if (res.aborted || host.ShouldAbort()) return;
    }

    if (host.ShouldAbort()) return;
    {
      std::lock_guard<std::mutex> lk(state_mu);
      active_recipe = {};
    }
    acq_saw_daq_running.store(false, std::memory_order_release);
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
        AutoClearOperatorPauseOnAutonomousRevert("authority_ttl_expired");
        AuthorityExpiryObserver exp_cb;
        {
          std::lock_guard<std::mutex> lk(state_mu);
          exp_cb = auth_expiry_obs;
        }
        if (exp_cb) {
          PostWorker([exp_cb]() { exp_cb(); });
        }
        NotifyStatus();
      }

      // Immediate hazard re-evaluation when maintenance bypass TTL expires (no poll lag).
      std::vector<ActiveHazardInfo> post_expiry_hazards;
      bool dispatch_preempt = false;
      std::vector<std::string> exp_degraded;
      std::vector<std::string> exp_faults;
      std::vector<ActiveHazardInfo> exp_bypassed;
      bool exp_dispatch_domains = false;
      {
        std::lock_guard<std::mutex> lk(state_mu);
        if (bypass.active && bypass_deadline != std::chrono::steady_clock::time_point{} &&
            std::chrono::steady_clock::now() >= bypass_deadline) {
          bypass = {};
          bypass_deadline = {};
          dispatch_preempt = true;
          exp_degraded = latest_obs.degraded_domains;
          exp_faults = latest_obs.fault_domains;
          exp_dispatch_domains = latest_obs.dispatch_domain_safety;
          post_expiry_hazards = FilterActiveHazardsLocked(latest_obs.hazards, exp_bypassed);
        }
      }
      if (dispatch_preempt) {
        NotifyLegacyEvent("muon.instrument.maintenance_bypass_expired", "warning",
                          "Maintenance bypass TTL expired; re-evaluating station safety");
        fsm.UpdateDegradedAndHazards(exp_degraded, exp_faults, exp_bypassed, BypassInfo{});
        if (!post_expiry_hazards.empty()) {
          bool any_hard = false;
          std::string combined;
          for (const auto& h : post_expiry_hazards) {
            if (h.hard_shutdown) any_hard = true;
            if (!combined.empty()) combined += "; ";
            combined += h.key + (h.detail.empty() ? "" : "(" + h.detail + ")");
          }
          muon::v1::TransitionRecord itr;
          if (fsm.RaiseSafetyInterlock(any_hard, false, combined, post_expiry_hazards, &itr)) {
            {
              std::lock_guard<std::mutex> lk(state_mu);
              ++safety_preemptions_executed;
              last_error = "Safety preemption: " + combined;
            }
            RecordTransitionAndNotify(itr, "Hazard interlock on bypass expiry: " + combined);
            NotifyLegacyEvent("muon.instrument.safety_preempted", "critical",
                              "SafetySupervisor preempted station (" + combined + ")");
            if (exp_dispatch_domains) {
              DispatchSafetyPreemptToDomains(
                  any_hard ? muon::v1::SAFETY_PREEMPTION_ABORT
                           : muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY,
                  "safety_supervisor", combined);
            }
          } else if (exp_dispatch_domains) {
            bool escalate_gas = false;
            {
              std::lock_guard<std::mutex> lk(state_mu);
              if (!any_hard && !ShouldPreemptGasOnSafeStandby(combined)) {
                gas_preempted_in_interlock_episode = false;
              } else if (!gas_preempted_in_interlock_episode) {
                ++safety_preemptions_executed;
                last_error = "Safety preemption: " + combined;
                escalate_gas = true;
              }
            }
            if (escalate_gas) {
              NotifyLegacyEvent(
                  "muon.instrument.safety_preempted", "critical",
                  "SafetySupervisor escalated active interlock on bypass expiry (" + combined +
                      ")");
              DispatchSafetyPreemptToDomains(
                  any_hard ? muon::v1::SAFETY_PREEMPTION_ABORT
                           : muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY,
                  "safety_supervisor", combined);
            }
          }
        }
        NotifyStatus();
      }

      // Closed-loop hardware reconciliation across active states (detect DAQ fault, unreachable DAQ, or external stop).
      if (ports.daq && !daq_switching.load(std::memory_order_acquire)) {
        const auto cur_snap = fsm.Snapshot();
        if (cur_snap.lifecycle != muon::v1::LIFECYCLE_STATE_IDLE &&
            cur_snap.lifecycle != muon::v1::LIFECYCLE_STATE_FAULT) {
          const auto ds = ports.daq->GetStatus();
          if (!ds.ok || ds.state.empty()) {
            ++consecutive_daq_failures;
            if (consecutive_daq_failures >= 3U) {
              ++recipe_run_gen;
              core_owns_active_daq_run.store(false, std::memory_order_release);
              acq_saw_daq_running.store(false, std::memory_order_release);
              {
                std::lock_guard<std::mutex> lk(state_mu);
                active_recipe = {};
              }
              const std::string msg =
                  "DAQ domain unreachable (" + std::to_string(consecutive_daq_failures) +
                  " consecutive failed status polls)";
              (void)journal.RaiseAlarm("daq_domain_unreachable", muon::v1::HEALTH_FAULT,
                                       "DAQ_DOMAIN_UNREACHABLE", "daq", msg, true);
              muon::v1::TransitionRecord ftr;
              if (fsm.LatchFault(muon::v1::FAULT_CAUSE_DOMAIN_FAULT, msg, false, &ftr)) {
                RecordTransitionAndNotify(ftr, "DAQ domain unreachable during active lifecycle");
                NotifyStatus();
              }
            }
          } else {
            consecutive_daq_failures = 0U;
            {
              std::lock_guard<std::mutex> lk(state_mu);
              std::string keep_rid = latest_daq.current_run_id;
              latest_daq = ds;
              if (ds.current_run_id.empty() && !keep_rid.empty() && ds.state == "running") {
                latest_daq.current_run_id = std::move(keep_rid);
              }
            }
            if (ds.state == "fault" || ds.state == "error" || ds.health == "fault") {
              ++recipe_run_gen;
              core_owns_active_daq_run.store(false, std::memory_order_release);
              acq_saw_daq_running.store(false, std::memory_order_release);
              {
                std::lock_guard<std::mutex> lk(state_mu);
                active_recipe = {};
              }
              const std::string msg = "DAQ domain reported fault state (" + ds.state + ")";
              (void)journal.RaiseAlarm("daq_domain_fault", muon::v1::HEALTH_FAULT,
                                       "DAQ_DOMAIN_FAULT", "daq", msg, true);
              muon::v1::TransitionRecord ftr;
              if (fsm.LatchFault(muon::v1::FAULT_CAUSE_DOMAIN_FAULT, msg, false, &ftr)) {
                RecordTransitionAndNotify(ftr, "DAQ fault detected during active lifecycle");
                NotifyStatus();
              }
            } else if (cur_snap.lifecycle == muon::v1::LIFECYCLE_STATE_ACQUIRING) {
              if (ds.state == "running") {
                acq_saw_daq_running.store(true, std::memory_order_release);
              } else if (acq_saw_daq_running.load(std::memory_order_acquire) &&
                         (ds.state == "idle" || ds.state == "configured" ||
                          ds.state == "disconnected" || ds.state == "connected")) {
                ++recipe_run_gen;
                core_owns_active_daq_run.store(false, std::memory_order_release);
                acq_saw_daq_running.store(false, std::memory_order_release);
                {
                  std::lock_guard<std::mutex> lk(state_mu);
                  active_recipe = {};
                }
                muon::v1::TransitionRecord itr;
                if (fsm.ReturnToIdle("DAQ acquisition stopped externally (" + ds.state + ")", &itr)) {
                  RecordTransitionAndNotify(itr, "Reconciled ACQUIRING -> IDLE after external DAQ stop");
                  NotifyStatus();
                }
              }
            }
          }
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
      PostWorker([this]() { EnsureAllDomainLeases(/*acquire_missing=*/true); });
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

  if (!impl_->opts.work_dir.empty()) {
    EnsureDir(impl_->opts.work_dir);
    impl_->cycle_seq = ScanMaxCycleSeqInDir(impl_->opts.work_dir);
  }
  if (impl_->ports.calib) {
    CalibThresholdEpochState restored{};
    bool found = false;
    std::string lerr;
    if (impl_->ports.calib->LoadLatestThresholdEpoch(impl_->opts.identity.campaign_id, restored,
                                                     found, lerr) &&
        found && restored.threshold_epoch_id > 0U && !restored.lkg_threshold_file.empty()) {
      std::lock_guard<std::mutex> lk(impl_->state_mu);
      impl_->threshold_epoch_id = restored.threshold_epoch_id;
      impl_->cycle_seq = std::max(impl_->cycle_seq, restored.threshold_epoch_id);
      impl_->lkg_threshold_file = restored.lkg_threshold_file;
      impl_->lkg_threshold_sha256 = restored.lkg_threshold_sha256;
      impl_->active_threshold_file = restored.active_threshold_file.empty()
                                         ? restored.lkg_threshold_file
                                         : restored.active_threshold_file;
      impl_->active_threshold_sha256 = restored.active_threshold_sha256.empty()
                                           ? restored.lkg_threshold_sha256
                                           : restored.active_threshold_sha256;
      impl_->last_baseline_run_id = restored.last_baseline_run_id;
      impl_->last_baseline_sha256 = restored.last_baseline_sha256;
      if (restored.has_baseline_stats) {
        impl_->prev_baseline_median_mean = restored.median_mean_adc;
        impl_->prev_baseline_median_sigma = restored.median_sigma_adc;
        impl_->has_prev_baseline_stats = true;
      }
    }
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

  impl_->BootRecoverRunSnapshots();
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

  if (impl_->strand) {
    asio::post(*impl_->strand, [p = impl_.get()]() {
      if (p->tick_timer) {
        try {
          p->tick_timer->cancel();
        } catch (...) {
        }
      }
      if (p->lease_timer) {
        try {
          p->lease_timer->cancel();
        } catch (...) {
        }
      }
    });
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

void InstrumentCore::SetAuthorityExpiryObserver(AuthorityExpiryObserver cb) {
  std::lock_guard<std::mutex> lk(impl_->state_mu);
  impl_->auth_expiry_obs = std::move(cb);
}

void InstrumentCore::OnStationObservation(const StationHealthObservation& obs) {
  std::vector<ActiveHazardInfo> effective_hazards;
  std::vector<ActiveHazardInfo> bypassed_hazards;
  BypassInfo bypass_copy{};
  std::set<std::string> newly_raised;
  std::vector<std::string> cleared_alarm_ids;

  std::string prev_dir_to_seal;
  std::string prev_id_to_seal;
  (void)impl_->CurrentDaqState();
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    impl_->latest_obs = obs;
    const bool daq_running_now = (impl_->latest_daq.state == "running");
    if (!impl_->last_observed_run_dir.empty() &&
        ((!impl_->latest_daq.current_run_dir.empty() &&
          impl_->latest_daq.current_run_dir != impl_->last_observed_run_dir) ||
         (impl_->last_observed_daq_running && !daq_running_now))) {
      prev_dir_to_seal = impl_->last_observed_run_dir;
      prev_id_to_seal = impl_->last_observed_run_id;
    }
    if (!impl_->latest_daq.current_run_dir.empty()) {
      impl_->last_observed_run_dir = impl_->latest_daq.current_run_dir;
      impl_->last_observed_run_id = impl_->latest_daq.current_run_id;
    }
    impl_->last_observed_daq_running = daq_running_now;
    impl_->latest_rate_1s_hz = obs.trigger_rate_1s_hz;
    impl_->latest_rate_10s_hz = obs.trigger_rate_10s_hz;
    if (obs.trigger_rate_1s_hz > 0.0) {
      muon::instrument::FeedbackObservation fobs{};
      fobs.mono_now = std::chrono::steady_clock::now();
      fobs.trigger_rate_hz = obs.trigger_rate_1s_hz;
      fobs.is_quiet_regime =
          (obs.context_noise_level == "quiet" && obs.context_regime_label != "dqm_coherent_burst");
      fobs.hv_ramping = obs.hv_ramping;
      impl_->latest_feedback = impl_->feedback.Observe(fobs);
    }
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
  if (!prev_dir_to_seal.empty()) {
    impl_->ExportRunSnapshotOnSeal(prev_dir_to_seal, prev_id_to_seal, true);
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

  const auto prev_safety = impl_->fsm.Snapshot().safety;
  impl_->fsm.UpdateDegradedAndHazards(obs.degraded_domains, obs.fault_domains,
                                      bypassed_hazards, bypass_copy);
  const auto after_safety = impl_->fsm.Snapshot().safety;
  if (after_safety == muon::v1::SAFETY_STATE_DEGRADED &&
      prev_safety != muon::v1::SAFETY_STATE_DEGRADED) {
    impl_->NotifyLegacyEvent("muon.instrument.safety_degraded", "warning",
                             "Optional domain(s) degraded/stale",
                             Json{{"degraded_domains", obs.degraded_domains}}.dump());
  }

  if (obs.break_glass_detected) {
    impl_->LatchBreakGlassFault("station", obs.break_glass_detail);
  }
  for (const auto& ds : obs.domain_snapshots) {
    const muon::v1::ControlLease* lease_ptr = nullptr;
    if (ds.has_daq() && ds.daq().has_lease()) lease_ptr = &ds.daq().lease();
    else if (ds.has_hv() && ds.hv().has_lease()) lease_ptr = &ds.hv().lease();
    else if (ds.has_lv() && ds.lv().has_lease()) lease_ptr = &ds.lv().lease();
    else if (ds.has_gas() && ds.gas().has_lease()) lease_ptr = &ds.gas().lease();
    else if (ds.has_env() && ds.env().has_lease()) lease_ptr = &ds.env().lease();
    else if (ds.has_vibration() && ds.vibration().has_lease()) lease_ptr = &ds.vibration().lease();
    else if (ds.has_pose() && ds.pose().has_lease()) lease_ptr = &ds.pose().lease();
    if (lease_ptr != nullptr && lease_ptr->holder().rfind("break_glass:", 0U) == 0U) {
      impl_->LatchBreakGlassFault(
          ds.instance_id().empty() ? ds.kind() : ds.instance_id(), lease_ptr->holder());
    }
  }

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
      {
        std::lock_guard<std::mutex> lk(impl_->state_mu);
        ++impl_->safety_preemptions_executed;
        impl_->last_error = "Safety preemption: " + combined;
      }
      impl_->acq_saw_daq_running.store(false, std::memory_order_release);
      impl_->RecordTransitionAndNotify(tr, "Hazard interlock: " + combined);
      impl_->NotifyLegacyEvent("muon.instrument.safety_preempted", "critical",
                               "SafetySupervisor preempted station (" + combined + ")");
      if (obs.dispatch_domain_safety) {
        impl_->DispatchSafetyPreemptToDomains(
            any_hard ? muon::v1::SAFETY_PREEMPTION_ABORT
                     : muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY,
            "safety_supervisor", combined);
      }
    } else if (obs.dispatch_domain_safety) {
      bool escalate_gas = false;
      {
        std::lock_guard<std::mutex> lk(impl_->state_mu);
        if (!any_hard && !ShouldPreemptGasOnSafeStandby(combined)) {
          impl_->gas_preempted_in_interlock_episode = false;
        } else if (!impl_->gas_preempted_in_interlock_episode) {
          ++impl_->safety_preemptions_executed;
          impl_->last_error = "Safety preemption: " + combined;
          escalate_gas = true;
        }
      }
      if (escalate_gas) {
        impl_->NotifyLegacyEvent(
            "muon.instrument.safety_preempted", "critical",
            "SafetySupervisor escalated active interlock (" + combined + ")");
        impl_->DispatchSafetyPreemptToDomains(
            any_hard ? muon::v1::SAFETY_PREEMPTION_ABORT
                     : muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY,
            "safety_supervisor", combined);
        impl_->NotifyStatus();
      }
    }
  } else {
    {
      std::lock_guard<std::mutex> lk(impl_->state_mu);
      impl_->gas_preempted_in_interlock_episode = false;
    }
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

  std::map<std::string, muon::v1::DomainBackendCapabilities> dom_bcaps;
  if (impl_->ports.domain_capabilities_provider) {
    dom_bcaps = impl_->ports.domain_capabilities_provider();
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
  for (const auto& [ek, _] : impl_->ports.extra_domains) {
    known.insert(ek);
  }
  for (const auto& [bk, _] : dom_bcaps) {
    known.insert(bk);
  }
  for (const auto& dn : known) {
    const bool en = impl_->IsDomainEnabledInProfileLocked(dn);
    if (en) {
      out.add_equipped_services(dn);
    } else {
      out.add_unequipped_services(dn);
    }
    auto* dc = out.add_domains();
    dc->set_instance_id(dn);
    const auto slash = dn.find('/');
    dc->set_kind(slash == std::string::npos ? dn : dn.substr(0, slash));
    dc->set_service(dn);
    dc->set_presence(en ? muon::v1::DOMAIN_PRESENCE_OPTIONAL : muon::v1::DOMAIN_PRESENCE_DISABLED);
    dc->set_equipped(en);
    dc->set_online(en);
    const auto bc_it = dom_bcaps.find(dn);
    if (bc_it != dom_bcaps.end()) {
      if (!bc_it->second.backend_id().empty()) {
        dc->set_driver(bc_it->second.backend_id());
      }
      *dc->mutable_backend_capabilities() = bc_it->second;
    }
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
  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  gctx.caller_role = caller_role;
  gctx.caller_principal = req.principal();
  gctx.authority_token = req.authority_token();
  gctx.requested_authority = req.kind();
  gctx.requested_scopes.assign(req.scopes().begin(), req.scopes().end());
  gctx.preempt_existing = req.preempt_existing();
  gctx.is_local_ipc = is_local_ipc;
  const auto gdec = impl_->guards.Evaluate("RequestAuthority", gctx);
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

  auto res = impl_->fsm.RequestAuthority(
      req.kind(), req.principal(), caller_role, req.ttl_seconds(),
      gctx.requested_scopes, req.preempt_existing(), req.reason(), req.authority_token());
  if (res.ok) {
    if (req.kind() == muon::v1::AUTHORITY_KIND_AUTONOMOUS) {
      impl_->AutoClearOperatorPauseOnAutonomousRevert(
          req.reason().empty() ? "request_authority_autonomous" : req.reason());
    } else {
      impl_->PostWorker(
          [impl = impl_.get()]() { impl->EnsureAllDomainLeases(/*acquire_missing=*/true); });
    }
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
    const std::string& principal,
    const std::string& caller_role) {
  const auto prev = impl_->fsm.Snapshot();
  GuardEvaluationContext gctx{};
  gctx.fsm = prev;
  gctx.authority_token = req.authority_token();
  gctx.caller_role = caller_role;
  const auto gdec = impl_->guards.Evaluate("ReleaseAuthority", gctx);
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

  auto res = impl_->fsm.ReleaseAuthority(req.authority_token(), req.reason(),
                                         prev.authority == muon::v1::AUTHORITY_KIND_BREAK_GLASS);
  if (res.ok) {
    if (prev.authority != muon::v1::AUTHORITY_KIND_BREAK_GLASS) {
      impl_->AutoClearOperatorPauseOnAutonomousRevert(
          req.reason().empty() ? "release_authority" : req.reason());
    }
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
    const std::string& principal,
    const std::string& caller_role) {
  RecipeDefinition chosen{};
  bool found = false;
  bool startup_bl = true;
  bool adopt_run = false;
  std::string rid = req.recipe_id();
  if (rid == "pedestal_calibration") {
    rid = "pedestal";
  }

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
  gctx.caller_role = caller_role;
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

  impl_->paused_owned_daq_run.store(false, std::memory_order_release);
  impl_->acq_saw_daq_running.store(false, std::memory_order_release);
  impl_->on_demand_calib_requested.store(false, std::memory_order_release);
  const std::uint64_t gen = ++impl_->recipe_run_gen;
  impl_->recipe_worker_active.store(true, std::memory_order_release);
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    impl_->last_error.clear();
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
  impl_->NotifyLegacyEvent("muon.instrument.campaign_started", "info",
                           "Started recipe '" + chosen.recipe_id + "'");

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
    const std::string& principal,
    const std::string& caller_role) {
  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  gctx.daq_state = impl_->CurrentDaqState();
  gctx.authority_token = req.authority_token();
  gctx.caller_role = caller_role;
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
  impl_->paused_owned_daq_run.store(false, std::memory_order_release);
  impl_->acq_saw_daq_running.store(false, std::memory_order_release);
  impl_->StopDaqOwnedRun(3000U);
  for (int w = 0; w < 100 && impl_->recipe_worker_active.load(std::memory_order_acquire); ++w) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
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
    const std::string& principal,
    const std::string& caller_role) {
  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  gctx.daq_state = impl_->CurrentDaqState();
  gctx.authority_token = req.authority_token();
  gctx.caller_role = caller_role;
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
    impl_->paused_owned_daq_run.store(true, std::memory_order_release);
    impl_->StopDaqOwnedRun(3000U);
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
    const std::string& principal,
    const std::string& caller_role) {
  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  gctx.daq_state = impl_->CurrentDaqState();
  gctx.authority_token = req.authority_token();
  gctx.caller_role = caller_role;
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

  if (after.lifecycle == muon::v1::LIFECYCLE_STATE_ACQUIRING &&
      impl_->paused_owned_daq_run.load(std::memory_order_acquire)) {
    std::string rerr;
    if (!impl_->RestartPausedOwnedDaqRun(rerr)) {
      impl_->NotifyStatus();
      ControlActionOutcome fail{};
      fail.ok = false;
      fail.status_code = 409;
      fail.code = muon::v1::ERROR_CODE_FAULT_LATCHED;
      fail.error_code = "DAQ_RESUME_FAILED";
      fail.message = rerr;
      fail.status = impl_->BuildStatus();
      return fail;
    }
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
    const std::string& actor,
    const std::string& caller_role) {
  {
    GuardEvaluationContext gctx{};
    gctx.fsm = impl_->fsm.Snapshot();
    gctx.caller_role = caller_role;
    const auto gdec = impl_->guards.Evaluate("SafetyPreempt", gctx);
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
  }
  ++impl_->recipe_run_gen;
  impl_->paused_owned_daq_run.store(false, std::memory_order_release);
  impl_->acq_saw_daq_running.store(false, std::memory_order_release);
  const bool hard = (req.verb() == muon::v1::SAFETY_PREEMPTION_ABORT);
  const std::string who = !actor.empty() ? actor : std::string("operator");
  const std::string reason = req.reason().empty()
                                 ? (hard ? "operator_abort" : "operator_safe_standby")
                                 : req.reason();

  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    ++impl_->safety_preemptions_executed;
    impl_->last_error = "Safety preemption: " + reason;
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
  impl_->NotifyLegacyEvent("muon.instrument.safety_preempted", "critical",
                           "SafetySupervisor preempted station (" + reason + ")");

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
    const std::string& actor,
    const std::string& caller_role) {
  std::vector<ActiveHazardInfo> effective_hazards;
  std::vector<ActiveHazardInfo> bypassed;
  bool any_bg = false;
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    effective_hazards = impl_->FilterActiveHazardsLocked(impl_->latest_obs.hazards, bypassed);
    any_bg = HasAnyActiveBreakGlassLease(impl_->latest_obs);
  }
  std::string haz_summary;
  if (!effective_hazards.empty()) {
    haz_summary = effective_hazards.front().key;
  }

  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  gctx.any_break_glass_lease =
      any_bg || (gctx.fsm.authority == muon::v1::AUTHORITY_KIND_BREAK_GLASS);
  gctx.caller_role = caller_role;
  gctx.hazards_clear = effective_hazards.empty();
  gctx.hazard_summary = haz_summary;
  const auto gdec = impl_->guards.Evaluate("SafetyAck", gctx);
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

  const std::string who = !actor.empty() ? actor : std::string("operator");
  auto res = impl_->fsm.AcknowledgeSafety(!effective_hazards.empty(), haz_summary, who,
                                          req.reason());
  if (res.ok) {
    {
      std::lock_guard<std::mutex> lk(impl_->state_mu);
      impl_->last_error.clear();
      impl_->gas_preempted_in_interlock_episode = false;
    }
    impl_->NotifyLegacyEvent("muon.instrument.safety_acknowledged", "info",
                             "Safety interlock acknowledged",
                             Json{{"reason", req.reason()}}.dump());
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
    const std::string& actor,
    const std::string& caller_role,
    bool is_break_glass_local) {
  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  if (is_break_glass_local && req.authority_token().empty()) {
    gctx.authority_token = gctx.fsm.authority_detail.authority_token;
  } else {
    gctx.authority_token = req.authority_token();
  }
  gctx.caller_role = caller_role;

  std::vector<ActiveHazardInfo> effective_hazards;
  std::vector<ActiveHazardInfo> bypassed;
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    effective_hazards = impl_->FilterActiveHazardsLocked(impl_->latest_obs.hazards, bypassed);
    gctx.any_break_glass_lease =
        HasAnyActiveBreakGlassLease(impl_->latest_obs) ||
        (gctx.fsm.authority == muon::v1::AUTHORITY_KIND_BREAK_GLASS);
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
    (void)impl_->journal.ClearAlarmCondition("break_glass_recovery",
                                             req.reason().empty() ? "FaultReset" : req.reason());
    {
      std::lock_guard<std::mutex> lk(impl_->state_mu);
      impl_->last_error.clear();
      impl_->gas_preempted_in_interlock_episode = false;
    }
    impl_->ForceReclaimAllDomainLeases();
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
    int* out_http_status,
    const std::string& caller_role) {
  muon::v1::SetBypassResponse rep;
  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  gctx.authority_token = req.lease_token();
  gctx.caller_role = caller_role;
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
    bi.issued_by = !actor.empty() ? actor : std::string("maintenance");
    bi.remaining_seconds = static_cast<double>(req.ttl_seconds());
    bi.scopes = gctx.bypass_scopes;
  }
  std::vector<std::string> prev_scopes;
  std::vector<std::string> obs_degraded;
  std::vector<std::string> obs_fault;
  std::vector<ActiveHazardInfo> bypassed_hazards;
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    prev_scopes = impl_->bypass.scopes;
    impl_->bypass = bi;
    impl_->bypass_deadline =
        bi.active ? (std::chrono::steady_clock::now() + std::chrono::seconds(req.ttl_seconds()))
                  : std::chrono::steady_clock::time_point{};
    obs_degraded = impl_->latest_obs.degraded_domains;
    obs_fault = impl_->latest_obs.fault_domains;
    (void)impl_->FilterActiveHazardsLocked(impl_->latest_obs.hazards, bypassed_hazards);
  }
  impl_->fsm.UpdateDegradedAndHazards(obs_degraded, obs_fault, bypassed_hazards, bi);

  // Forward bypass enable OR clear downward to all affected domain services.
  const auto& target_scopes =
      bi.active ? bi.scopes : (!gctx.bypass_scopes.empty() ? gctx.bypass_scopes : prev_scopes);
  std::set<std::string> domain_targets;
  for (const auto& sc : target_scopes) {
    if (sc == "maintenance_domain_ops") {
      domain_targets.insert("lv");
      domain_targets.insert("hv");
      domain_targets.insert("gas");
    } else if (sc.rfind("pose", 0) == 0) {
      domain_targets.insert("pose");
    } else if (sc == "gas:flow" || sc == "gas") {
      domain_targets.insert("gas");
    } else if (sc.rfind("vibration", 0) == 0) {
      domain_targets.insert("vibration/internal");
    } else if (sc.rfind("env", 0) == 0) {
      domain_targets.insert("env/internal");
    } else {
      domain_targets.insert(sc);
    }
  }
  for (const auto& dom : domain_targets) {
    if (IDomainPort* dp = impl_->ResolveDomainPort(dom)) {
      (void)dp->SetBypass(req, CurrentDomainLeaseToken(dom));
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
    const std::string& actor,
    const std::string& caller_role) {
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
  gctx.caller_role = caller_role;
  gctx.target_domain = target_domain;
  gctx.domain_equipped = equipped;
  gctx.domain_command_is_read_only = IsSafeRecoveryOrOffCommand(req);
  gctx.domain_command_has_lease_verb = HasLeaseManagementVerb(req);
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
    const auto cr = impl_->ports.daq->ExecuteDaqDomainCommand(req, lease_tok);
    dres.ok = cr.ok;
    dres.locked_by_other = cr.lease_locked;
    dres.status_code = cr.status_code;
    dres.error_code = cr.error_code;
    dres.message = cr.message;
    dres.state = cr.state;
    dres.previous_state = cr.previous_state;
    if (cr.ok) {
      if (req.command_case() == muon::v1::DomainCommandRequest::kDaqStartRun ||
          req.command_case() == muon::v1::DomainCommandRequest::kDaqStartBaseline ||
          (req.command_case() == muon::v1::DomainCommandRequest::kGeneric &&
           (req.generic().command() == "start" || req.generic().command() == "StartRun"))) {
        impl_->owned_daq_run_gen.store(impl_->recipe_run_gen.load(std::memory_order_acquire),
                                       std::memory_order_release);
        impl_->core_owns_active_daq_run.store(true, std::memory_order_release);
      } else if (req.command_case() == muon::v1::DomainCommandRequest::kDaqStopRun ||
                 (req.command_case() == muon::v1::DomainCommandRequest::kDaqLifecycle &&
                  (req.daq_lifecycle().reason() == "abort" ||
                   req.daq_lifecycle().reason() == "Abort")) ||
                 (req.command_case() == muon::v1::DomainCommandRequest::kGeneric &&
                  (req.generic().command() == "stop" || req.generic().command() == "StopRun" ||
                   req.generic().command() == "abort" || req.generic().command() == "Abort"))) {
        impl_->core_owns_active_daq_run.store(false, std::memory_order_release);
        impl_->acq_saw_daq_running.store(false, std::memory_order_release);
      }
      (void)impl_->CurrentDaqState();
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
  out.result_json = dres.result_json;
  out.status = impl_->BuildStatus();
  return out;
}

muon::v1::AckAlarmResponse InstrumentCore::AckAlarm(
    const muon::v1::AckAlarmRequest& req,
    const std::string& actor,
    const std::string& caller_role) {
  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  gctx.caller_role = caller_role;
  gctx.alarm_id = req.alarm_id();
  gctx.alarm_exists = true;
  const auto gdec = impl_->guards.Evaluate("AckAlarm", gctx);
  if (!gdec.allowed) {
    muon::v1::AckAlarmResponse rep;
    rep.set_ok(false);
    rep.set_code(gdec.error_code);
    rep.set_message(gdec.reason);
    return rep;
  }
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
    const std::string& actor,
    const std::string& caller_role) {
  GuardEvaluationContext gctx{};
  gctx.fsm = impl_->fsm.Snapshot();
  gctx.caller_role = caller_role;
  gctx.qc_decision = req.decision();
  const auto gdec = impl_->guards.Evaluate("SignOffQc", gctx);
  if (!gdec.allowed) {
    muon::v1::SignOffQcResponse rep;
    rep.set_ok(false);
    rep.set_code(gdec.error_code);
    rep.set_message(gdec.reason);
    return rep;
  }
  auto rep = impl_->journal.SignOffQc(req, actor, muon::v1::ROLE_KIND_ENGINEER);
  if (rep.ok() && req.promote_staged() &&
      (req.decision() == "APPROVE" || req.decision() == "PASS") &&
      impl_->ports.calib) {
    std::int64_t iov_id = 0;
    std::string sha;
    std::uint64_t geom_epoch = 0;
    std::string perr;
    if (!impl_->ports.calib->PromoteStagedCandidate(
            req.subsystem(), req.candidate_tag(), req.candidate_blob_sha256(),
            impl_->opts.identity.campaign_id, req.run_id(), iov_id, sha, geom_epoch, perr)) {
      rep.set_ok(false);
      rep.set_code(muon::v1::ERROR_CODE_INTERNAL);
      rep.set_message(perr.empty() ? "failed to promote staged candidate" : perr);
      return rep;
    }
    rep.set_promoted_iov_id(iov_id);
    rep.set_promoted_blob_sha256(sha);
    if (geom_epoch > 0) {
      SetGeometryEpoch(geom_epoch);
      rep.set_geometry_epoch_id(geom_epoch);
    }
    if (impl_->ports.dqm) {
      (void)impl_->ports.dqm->ReloadConditions("sign_off_qc_promote");
    }
  }
  return rep;
}

ControlActionOutcome InstrumentCore::AuthorizeAndAuditConditionsMutation(
    const ConditionsAuthContext& ctx) {
  ControlActionOutcome out{};
  if (!ctx.bypass_auth) {
    GuardEvaluationContext gctx{};
    gctx.fsm = impl_->fsm.Snapshot();
    gctx.caller_role = ctx.caller_role;
    // Genuine local kernel break_glass is allowed by RollbackConditionsEpoch
    // (AUTHORITY_KIND_BREAK_GLASS) to bypass authority_holder_check while still enforcing
    // ROLE_KIND_ENGINEER + allowed_authorities. ApplyConditionsBundle NEVER bypasses it.
    if (ctx.is_break_glass_local && ctx.method == "RollbackConditionsEpoch") {
      gctx.authority_token = gctx.fsm.authority_detail.authority_token;
    } else {
      gctx.authority_token = ctx.authority_token;
    }
    const auto gdec = impl_->guards.Evaluate(ctx.method, gctx);
    if (!gdec.allowed) {
      out.ok = false;
      out.status_code = gdec.http_status;
      out.code = gdec.error_code;
      out.error_code = muon::v1::ErrorCode_Name(gdec.error_code);
      out.message = gdec.reason;
      out.status = impl_->BuildStatus();
      return out;
    }
  }

  const auto snap = impl_->fsm.Snapshot();
  muon::v1::JournalEntry je;
  je.set_kind((ctx.is_break_glass_local && ctx.method == "RollbackConditionsEpoch")
                  ? muon::v1::JOURNAL_ENTRY_KIND_BREAK_GLASS
                  : muon::v1::JOURNAL_ENTRY_KIND_CONFIG_CHANGE);
  je.set_principal(!ctx.actor.empty()
                       ? ctx.actor
                       : (!snap.authority_detail.principal.empty()
                              ? snap.authority_detail.principal
                              : std::string("engineer")));
  je.set_role(muon::v1::ROLE_KIND_ENGINEER);
  je.set_verb(ctx.method == "ApplyConditionsBundle" ? "apply_conditions_bundle"
                                                    : "rollback_conditions_epoch");
  je.set_target(ctx.target.empty() ? std::string("conditions") : ctx.target);
  je.set_accepted(true);
  je.set_summary(ctx.reason);
  (void)impl_->journal.Append(std::move(je));

  out.ok = true;
  out.status_code = 200;
  out.code = muon::v1::ERROR_CODE_UNSPECIFIED;
  out.status = impl_->BuildStatus();
  return out;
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
  bool found = false;
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    const auto cit = impl_->custom_profiles.find(profile_id);
    if (cit != impl_->custom_profiles.end()) {
      prof = cit->second;
      found = true;
    }
  }
  if (!found && !FindBuiltinDeploymentProfile(profile_id, prof)) {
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

bool InstrumentCore::RegisterOrUpdateDeploymentProfile(
    const DeploymentProfileDefinition& profile,
    std::string& error_out) {
  if (profile.profile_id.empty()) {
    error_out = "profile_id must not be empty";
    return false;
  }
  std::lock_guard<std::mutex> lk(impl_->state_mu);
  impl_->custom_profiles[profile.profile_id] = profile;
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

ControlActionOutcome InstrumentCore::TriggerOnDemandCalibration(
    const std::string& kind,
    std::optional<double> k_sigma,
    std::optional<std::uint32_t> duration_s,
    const std::string& actor,
    const std::string& reason) {
  const auto st = impl_->fsm.Snapshot();
  ControlActionOutcome out{};
  if (st.safety == muon::v1::SAFETY_STATE_INTERLOCKED ||
      st.safety == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN) {
    out.ok = false;
    out.status_code = 409;
    out.error_code = "SAFETY_INTERLOCKED";
    out.code = muon::v1::ERROR_CODE_SAFETY_INTERLOCKED;
    out.message = "Cannot run calibration while SafetySupervisor is interlocked";
    out.status = impl_->BuildStatus();
    return out;
  }
  if (st.authority != muon::v1::AUTHORITY_KIND_AUTONOMOUS) {
    out.ok = false;
    out.status_code = 409;
    out.error_code = "INVALID_STATE_TRANSITION";
    out.code = muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE;
    out.message = "Cannot trigger calibration outside autonomous campaign mode";
    out.status = impl_->BuildStatus();
    return out;
  }
  if (st.lifecycle == muon::v1::LIFECYCLE_STATE_PREPARING ||
      st.lifecycle == muon::v1::LIFECYCLE_STATE_CALIBRATING) {
    impl_->NotifyLegacyEvent("muon.instrument.calibration_requested", "info",
                             "Calibration cycle already in progress (" + kind + ")");
    out.ok = true;
    out.status_code = 200;
    out.message = "Calibration cycle already in progress";
    out.status = impl_->BuildStatus();
    return out;
  }
  if (st.lifecycle != muon::v1::LIFECYCLE_STATE_ACQUIRING) {
    out.ok = false;
    out.status_code = 409;
    out.error_code = "INVALID_STATE_TRANSITION";
    out.code = muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE;
    out.message = "Cannot trigger calibration from lifecycle state " +
                  std::string(ControlStatechart::ToString(st.lifecycle));
    out.status = impl_->BuildStatus();
    return out;
  }

  impl_->on_demand_calib_ksigma.store(
      (k_sigma.has_value() && std::isfinite(*k_sigma) && *k_sigma > 0.0) ? *k_sigma : 0.0,
      std::memory_order_release);
  impl_->on_demand_calib_duration_s.store(
      (duration_s.has_value() && *duration_s > 0U) ? *duration_s : 0U,
      std::memory_order_release);
  impl_->on_demand_calib_requested.store(true, std::memory_order_release);

  muon::v1::JournalEntry je;
  je.set_kind(muon::v1::JOURNAL_ENTRY_KIND_COMMAND);
  je.set_principal(!actor.empty() ? actor : std::string("operator"));
  je.set_role(muon::v1::ROLE_KIND_OPERATOR);
  je.set_verb("trigger_calibration");
  je.set_target(kind);
  je.set_accepted(true);
  je.set_summary(reason.empty() ? ("Triggered on-demand calibration (" + kind + ")") : reason);
  (void)impl_->journal.Append(std::move(je));

  impl_->NotifyLegacyEvent("muon.instrument.calibration_requested", "info",
                           "Operator triggered on-demand calibration (" + kind + ")");
  out.ok = true;
  out.status_code = 200;
  out.message = "Calibration cycle queued";
  out.status = impl_->BuildStatus();
  return out;
}

void InstrumentCore::SetGeometryEpoch(std::uint64_t geometry_epoch_id) {
  std::lock_guard<std::mutex> lk(impl_->state_mu);
  impl_->geometry_epoch_id = std::max(impl_->geometry_epoch_id, geometry_epoch_id);
}

void InstrumentCore::SetDaqSwitching(bool switching) noexcept {
  impl_->daq_switching.store(switching, std::memory_order_release);
}

void InstrumentCore::UpdateActiveThresholdSnapshot(const std::string& file,
                                                   const std::string& sha256,
                                                   std::uint64_t epoch_id) {
  {
    std::lock_guard<std::mutex> lk(impl_->state_mu);
    if (!file.empty()) {
      impl_->active_threshold_file = file;
      impl_->lkg_threshold_file = file;
    }
    if (!sha256.empty()) {
      impl_->active_threshold_sha256 = sha256;
      impl_->lkg_threshold_sha256 = sha256;
    }
    if (epoch_id > 0U) {
      impl_->threshold_epoch_id = epoch_id;
    }
  }
  impl_->NotifyStatus();
}

CoreCalibrationTelemetry InstrumentCore::GetCalibrationTelemetry() const {
  std::lock_guard<std::mutex> lk(impl_->state_mu);
  CoreCalibrationTelemetry t{};
  t.threshold_epoch_id = impl_->threshold_epoch_id;
  t.hardware_threshold_policy = impl_->opts.hardware_threshold_policy;
  t.active_threshold_file = impl_->active_threshold_file;
  t.active_threshold_sha256 = impl_->active_threshold_sha256;
  t.lkg_threshold_file = impl_->lkg_threshold_file;
  t.lkg_threshold_sha256 = impl_->lkg_threshold_sha256;
  t.last_baseline_run_id = impl_->last_baseline_run_id;
  t.last_baseline_sha256 = impl_->last_baseline_sha256;
  t.last_error = impl_->last_error;
  t.baselines_completed = impl_->baselines_completed;
  t.baselines_deferred_excavating = impl_->baselines_deferred_excavating;
  t.canaries_passed = impl_->canaries_passed;
  t.canaries_failed = impl_->canaries_failed;
  t.rollbacks_executed = impl_->rollbacks_executed;
  t.safety_preemptions_executed = impl_->safety_preemptions_executed;
  t.hot_strips_masked_runtime = impl_->runtime_hot_mask.size();
  t.feedback_blanked = impl_->latest_feedback.blanking_active;
  t.feedback_ewma_rate_hz = impl_->latest_feedback.slow_ewma_rate_hz;
  t.feedback_cusum_pos = impl_->latest_feedback.cusum_pos;
  t.feedback_cusum_neg = impl_->latest_feedback.cusum_neg;
  t.feedback_slow_drift_flagged = impl_->latest_feedback.slow_drift_flagged;
  t.feedback_blank_epochs = impl_->feedback.blank_epochs_triggered();
  t.latest_trigger_rate_1s_hz = impl_->latest_rate_1s_hz;
  t.latest_trigger_rate_10s_hz = impl_->latest_rate_10s_hz;
  return t;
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

bool InstrumentCore::has_active_core_recipe() const noexcept {
  return impl_->recipe_worker_active.load(std::memory_order_acquire);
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
