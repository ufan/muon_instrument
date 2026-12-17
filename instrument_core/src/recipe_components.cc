#include "muon/instrument_core/recipe_components.hh"

#include <algorithm>
#include <cctype>
#include <mutex>
#include <set>
#include <sstream>
#include <unordered_set>
#include <utility>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <jsoncons/json.hpp>
#include <nlohmann/json.hpp>
#include <toml.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

#include "muon/component/param_validator.hh"
#include "muon/instrument_core/types.hh"

namespace muon::instrument_core {

namespace {

std::string TomlTableToJson(const toml::table& tbl);

std::string TomlNodeToJsonValue(const toml::node& node) {
  if (const auto* s = node.as_string()) {
    return jsoncons::json(s->get()).to_string();
  }
  if (const auto* b = node.as_boolean()) {
    return b->get() ? "true" : "false";
  }
  if (const auto* i = node.as_integer()) {
    return std::to_string(i->get());
  }
  if (const auto* f = node.as_floating_point()) {
    std::ostringstream oss;
    oss << f->get();
    return oss.str();
  }
  if (const auto* arr = node.as_array()) {
    std::string out = "[";
    bool first = true;
    for (const auto& el : *arr) {
      if (!first) out += ",";
      first = false;
      out += TomlNodeToJsonValue(el);
    }
    out += "]";
    return out;
  }
  if (const auto* t = node.as_table()) {
    return TomlTableToJson(*t);
  }
  return "null";
}

std::string TomlTableToJson(const toml::table& tbl) {
  std::string out = "{";
  bool first = true;
  for (const auto& [k, v] : tbl) {
    if (!first) out += ",";
    first = false;
    out += jsoncons::json(std::string(k.str())).to_string();
    out += ":";
    out += TomlNodeToJsonValue(v);
  }
  out += "}";
  return out;
}

void AddDiag(std::vector<muon::component::Diagnostic>& out,
             muon::component::DiagnosticSeverity sev,
             std::string code,
             std::string subject,
             std::string field,
             std::string msg,
             std::uint32_t line = 0) {
  muon::component::Diagnostic d{};
  d.severity = sev;
  d.code = std::move(code);
  d.subject_id = std::move(subject);
  d.field_path = std::move(field);
  d.message = std::move(msg);
  d.line = line;
  out.push_back(std::move(d));
}

using EvalFn = PolicyEvalDecision (*)(const PolicyEvalContext&);
using ExecFn = RecipeStepExecResult (*)(RecipeStepExecContext&);

PolicyEvalDecision EvalMicrophonicsBackoff(const PolicyEvalContext& ctx) {
  PolicyEvalDecision d{};
  if (ctx.snapshot.authority != muon::v1::AUTHORITY_KIND_AUTONOMOUS) return d;
  const bool pause_mode =
      (ctx.microphonics_policy == "standby_vibration_backoff");
  const bool has_station_obs = (ctx.observation.observed_utc_ns > 0);
  const bool noisy =
      (ctx.observation.context_noise_level == "extreme") ||
      (ctx.observation.context_regime_label == "dqm_coherent_burst") ||
      (pause_mode && (ctx.observation.context_noise_level == "elevated_coherent" ||
                      (!has_station_obs && ctx.dqm.regime_label == "excavating")));
  if (pause_mode && noisy) {
    d.request_pause_microphonics = true;
    d.reason = "microphonics_backoff";
  } else if (ctx.observation.context_noise_level == "quiet" &&
             (has_station_obs || ctx.dqm.regime_label != "excavating") &&
             ctx.observation.context_regime_label != "dqm_coherent_burst") {
    d.request_resume_microphonics = true;
    d.reason = "noise_quiet";
  }
  return d;
}

PolicyEvalDecision EvalMotionPause(const PolicyEvalContext& ctx) {
  PolicyEvalDecision d{};
  if (ctx.snapshot.authority != muon::v1::AUTHORITY_KIND_AUTONOMOUS) return d;
  const bool moving =
      (ctx.observation.context_motion_state == "moving" ||
       ctx.observation.context_motion_state == "vibration_moving");
  const bool pause_enabled =
      (ctx.motion_policy == "pause_runs_while_moving" ||
       ctx.motion_policy == "split_run_on_move");
  if (pause_enabled && moving) {
    d.request_pause_motion = true;
    d.reason = "motion_pause_policy";
  } else if (!moving) {
    d.request_resume_motion = true;
    d.reason = "motion_settled";
  }
  return d;
}

PolicyEvalDecision EvalEmiRunaway(const PolicyEvalContext& ctx) {
  PolicyEvalDecision d{};
  if (ctx.snapshot.authority != muon::v1::AUTHORITY_KIND_AUTONOMOUS) return d;
  const bool quiet = (ctx.observation.context_noise_level == "quiet" &&
                      ctx.dqm.regime_label != "excavating");
  if (quiet && ctx.fast_runaway_alert) {
    d.request_emi_backoff = true;
    d.reason = "emi_runaway_detected";
  }
  return d;
}

PolicyEvalDecision EvalBaselineCadence(const PolicyEvalContext& ctx) {
  PolicyEvalDecision d{};
  if (ctx.baseline_interval_seconds == 0U || !ctx.has_lkg_threshold) return d;
  if (ctx.time_since_last_baseline_s < static_cast<double>(ctx.baseline_interval_seconds)) {
    return d;
  }
  const bool quiet = (ctx.observation.context_noise_level == "quiet" &&
                      ctx.dqm.regime_label != "excavating");
  if (!quiet &&
      ctx.deferred_excavating_s < static_cast<double>(ctx.baseline_max_deferral_seconds)) {
    d.defer_recalibration = true;
    d.reason = "baseline_deferred_excavating";
    return d;
  }
  d.request_recalibration = true;
  d.reason = quiet ? "scheduled_baseline_due" : "baseline_max_deferral_reached";
  return d;
}

PolicyEvalDecision EvalDriftRecal(const PolicyEvalContext& ctx) {
  PolicyEvalDecision d{};
  const bool quiet = (ctx.observation.context_noise_level == "quiet" &&
                      ctx.dqm.regime_label != "excavating");
  if (!quiet || !ctx.slow_drift_flagged || !ctx.allow_slow_drift_recal) return d;
  if (ctx.time_since_slow_drift_recal_s >= static_cast<double>(ctx.baseline_cooldown_seconds)) {
    d.request_recalibration = true;
    d.reason = "slow_rate_drift_recalibration";
  }
  return d;
}

PolicyEvalDecision EvalHotStripOverlay(const PolicyEvalContext& ctx) {
  PolicyEvalDecision d{};
  const bool quiet = (ctx.observation.context_noise_level == "quiet" &&
                      ctx.dqm.regime_label != "excavating");
  const bool adaptive_hw =
      (ctx.hardware_threshold_policy == "adaptive_bounded" ||
       ctx.hardware_threshold_policy == "drift_trend" ||
       ctx.hardware_threshold_policy == "rate_stabilized");
  if (!quiet || ctx.hot_strip_policy != "bounded_mask_overlay" || !adaptive_hw) {
    return d;
  }
  for (const auto& hs : ctx.dqm.hot_strips) {
    const bool already = std::any_of(
        ctx.existing_hot_mask.begin(), ctx.existing_hot_mask.end(), [&](const DqmHotChannel& e) {
          return e.adm == hs.adm && e.chip == hs.chip && e.ch == hs.ch;
        });
    if (!already) d.new_hot_strips.push_back(hs);
  }
  if (!d.new_hot_strips.empty()) {
    d.request_recalibration = true;
    d.reason = "hot_strip_overlay_updated";
  }
  return d;
}

PolicyEvalDecision EvalAlignmentStaging(const PolicyEvalContext& ctx) {
  PolicyEvalDecision d{};
  const bool quiet = (ctx.observation.context_noise_level == "quiet" &&
                      ctx.dqm.regime_label != "excavating");
  if (ctx.canary_frames == 0U && ctx.canary_elapsed_s >= 0.5) {
    d.canary_no_frames = true;
  }
  const bool too_high = quiet && (ctx.canary_rate_1s_hz > ctx.rate_abs_max_hz);
  const bool too_low = (ctx.canary_rate_1s_hz < ctx.rate_abs_min_hz);
  if (too_high || too_low) {
    d.canary_rate_violation = true;
  }
  return d;
}

nlohmann::json ParseParamsJson(std::string_view s) {
  if (s.empty()) return nlohmann::json::object();
  try {
    auto j = nlohmann::json::parse(s);
    if (j.is_object()) return j;
  } catch (...) {
  }
  return nlohmann::json::object();
}

RecipeStepExecResult ExecConditionCheck(RecipeStepExecContext& ctx) {
  const auto p = ParseParamsJson(ctx.params_json);
  const auto s = ctx.host->Snapshot();
  if (p.value("require_safety_normal", true) &&
      (s.safety == muon::v1::SAFETY_STATE_INTERLOCKED ||
       s.safety == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN)) {
    (void)ctx.host->LatchFault(muon::v1::FAULT_CAUSE_RECIPE_FAILURE,
                               "Condition check failed: safety interlocked", true);
    return {false, true, false, "Safety interlocked"};
  }
  return {true, false, false, {}};
}

RecipeStepExecResult ExecDelayWait(RecipeStepExecContext& ctx) {
  const auto p = ParseParamsJson(ctx.params_json);
  const double d_s = p.value("duration_s", 1.0);
  if (!ctx.host->SleepInterruptible(d_s)) {
    return {false, false, true, "Interrupted"};
  }
  return {true, false, false, {}};
}

RecipeStepExecResult ExecPedestalCalib(RecipeStepExecContext& ctx) {
  const auto p = ParseParamsJson(ctx.params_json);
  const bool skip_if_off = p.value("skip_if_startup_disabled", true);
  if (skip_if_off && !ctx.startup_baseline) {
    return {true, false, false, {}};
  }
  if (ctx.adopt_if_running && !ctx.startup_baseline && ctx.host->DaqPort() != nullptr) {
    const auto st = ctx.host->DaqPort()->GetStatus();
    if (st.ok && st.state == "running") {
      return {true, false, false, {}};
    }
  }
  bool promoted_directly = false;
  std::string err;
  if (!ctx.host->RunPedestalCycle(ctx.step.step_id, ctx.params_json, promoted_directly, err)) {
    if (ctx.host->ShouldAbort()) return {false, false, true, err};
    (void)ctx.host->LatchFault(muon::v1::FAULT_CAUSE_RECIPE_FAILURE, err, false);
    return {false, true, false, err};
  }
  if (ctx.host->ShouldAbort()) return {false, false, true, "Aborted"};
  return {true, false, false, {}};
}

RecipeStepExecResult ExecCanaryVerify(RecipeStepExecContext& ctx) {
  const auto p = ParseParamsJson(ctx.params_json);
  const bool skip_if_off = p.value("skip_if_startup_disabled", true);
  if (skip_if_off && !ctx.startup_baseline) {
    return {true, false, false, {}};
  }
  bool rolled_back = false;
  std::string err;
  if (!ctx.host->RunCanaryAndPromoteOrRollback(ctx.step.step_id, ctx.params_json, rolled_back,
                                               err)) {
    if (ctx.host->ShouldAbort()) return {false, false, true, err};
    return {false, true, false, err};
  }
  return {true, false, false, {}};
}

RecipeStepExecResult ExecDaqStart(RecipeStepExecContext& ctx) {
  const auto p = ParseParamsJson(ctx.params_json);
  const bool eff_adopt = ctx.adopt_if_running || p.value("adopt_if_running", false);
  IDaqPort* daq = ctx.host->DaqPort();
  if (!daq) {
    (void)ctx.host->EnterAcquiring(ctx.step.step_id, "Acquisition active");
    return {true, false, false, {}};
  }
  ctx.host->SetDaqSwitching(true);
  struct SwitchingGuard {
    IRecipeRuntimeHost* h;
    ~SwitchingGuard() { h->SetDaqSwitching(false); }
  } sg{ctx.host};

  std::string settled;
  (void)ctx.host->WaitDaqSettled(
      static_cast<std::uint32_t>(p.value("settle_timeout_s", 15.0) * 1000.0), &settled);
  const auto cur = daq->GetStatus();
  if (eff_adopt && cur.ok && cur.state == "running") {
    ctx.host->SetCoreOwnsActiveDaqRun(false);
    (void)ctx.host->AdoptCurrentRunIdIfRunning();
    (void)ctx.host->EnterAcquiring(ctx.step.step_id, "Adopted active live DAQ cosmic run");
    return {true, false, false, {}};
  }
  // If canary_verify just started cosmic physics cleanly, enter Acquiring without restarting DAQ.
  if (ctx.host->CoreOwnsActiveDaqRun() && cur.ok && cur.state == "running") {
    (void)ctx.host->EnterAcquiring(ctx.step.step_id, "Acquisition active");
    return {true, false, false, {}};
  }
  std::string err;
  const std::string rt = p.value("run_type", std::string{"cosmic"});
  if (!ctx.host->StartPhysicsWithLkgOrCandidate(rt, err)) {
    (void)ctx.host->LatchFault(muon::v1::FAULT_CAUSE_RECIPE_FAILURE, err, false);
    return {false, true, false, err};
  }
  (void)ctx.host->EnterAcquiring(ctx.step.step_id, "Started DAQ acquisition");
  return {true, false, false, {}};
}

RecipeStepExecResult ExecDaqAcquire(RecipeStepExecContext& ctx) {
  (void)ctx.host->EnterAcquiring(ctx.step.step_id, "Supervising acquisition");
  const auto p = ParseParamsJson(ctx.params_json);
  const bool cont = p.value("continuous", ctx.recipe.continuous);
  if (!cont) {
    const double dur = p.value("duration_s", 10.0);
    if (!ctx.host->SleepInterruptible(dur)) {
      return {false, false, true, "Interrupted"};
    }
    return {true, false, false, {}};
  }

  ctx.host->SetStepProgressNote(1.0, "Continuous acquisition active");
  while (!ctx.host->ShouldAbort()) {
    const auto st = ctx.host->Snapshot();
    if (st.lifecycle == muon::v1::LIFECYCLE_STATE_IDLE ||
        st.lifecycle == muon::v1::LIFECYCLE_STATE_FAULT) {
      return {true, false, true, {}};
    }

    const auto pctx = ctx.host->BuildPolicyEvalContext();
    if (st.authority == muon::v1::AUTHORITY_KIND_AUTONOMOUS) {
      const auto mpol = ctx.host->EvaluatePolicy("motion_pause", pctx);
      const bool has_motion_pause =
          std::find(st.pause_reasons.begin(), st.pause_reasons.end(),
                    muon::v1::PAUSE_REASON_MOTION) != st.pause_reasons.end();
      if (mpol.request_pause_motion && !has_motion_pause) {
        ctx.host->SetDaqSwitching(true);
        if (ctx.host->CoreOwnsActiveDaqRun()) {
          ctx.host->SetPausedOwnedDaqRun(true);
          ctx.host->StopDaqOwnedRun(3000U);
        }
        (void)ctx.host->AddPauseReason(muon::v1::PAUSE_REASON_MOTION, "motion_pause_policy");
        ctx.host->SetDaqSwitching(false);
      } else if (mpol.request_resume_motion && has_motion_pause) {
        ctx.host->SetDaqSwitching(true);
        if (ctx.host->RemovePauseReason(muon::v1::PAUSE_REASON_MOTION, "motion_settled")) {
          std::string rerr;
          (void)ctx.host->RestartPausedOwnedDaqRun(rerr);
        }
        ctx.host->SetDaqSwitching(false);
      }

      const auto bpol = ctx.host->EvaluatePolicy("microphonics_backoff", pctx);
      const bool has_micro_pause =
          std::find(st.pause_reasons.begin(), st.pause_reasons.end(),
                    muon::v1::PAUSE_REASON_MICROPHONICS) != st.pause_reasons.end();
      if (bpol.request_pause_microphonics && !has_micro_pause) {
        ctx.host->SetDaqSwitching(true);
        if (ctx.host->CoreOwnsActiveDaqRun()) {
          ctx.host->SetPausedOwnedDaqRun(true);
          ctx.host->StopDaqOwnedRun(3000U);
        }
        if (ctx.host->AddPauseReason(muon::v1::PAUSE_REASON_MICROPHONICS,
                                     "microphonics_backoff_policy")) {
          ctx.host->EmitLegacyEvent("muon.instrument.excavating_backoff", "warning",
                                    "Paused DAQ during TBM EXCAVATING microphonics");
        }
        ctx.host->SetDaqSwitching(false);
      } else if (bpol.request_resume_microphonics && has_micro_pause) {
        ctx.host->SetDaqSwitching(true);
        if (ctx.host->RemovePauseReason(muon::v1::PAUSE_REASON_MICROPHONICS, "noise_quiet")) {
          std::string rerr;
          if (ctx.host->RestartPausedOwnedDaqRun(rerr)) {
            ctx.host->EmitLegacyEvent("muon.instrument.excavating_resumed", "info",
                                      "Regime returned to QUIET; resumed physics run");
          }
        }
        ctx.host->SetDaqSwitching(false);
      }

      // Run recalibration, drift/periodic/on-demand baseline & canary only while active in ACQUIRING.
      if (ctx.host->Snapshot().lifecycle == muon::v1::LIFECYCLE_STATE_ACQUIRING) {
        auto run_recalib = [&](const std::string& ped_step, const std::string& ped_params,
                               const std::string& canary_step, RecipeStepExecResult& out_res) -> bool {
          bool promoted_direct = false;
          bool rolled = false;
          std::string cerr;
          if (!ctx.host->RunPedestalCycle(ped_step, ped_params, promoted_direct, cerr)) {
            if (ctx.host->ShouldAbort()) {
              out_res = {false, false, true, {}};
              return false;
            }
            std::string rec_err;
            if (!ctx.host->StartPhysicsWithLkgOrCandidate("cosmic", rec_err) && rec_err.empty()) {
              rec_err = cerr;
            }
            out_res = {false, true, false, cerr.empty() ? rec_err : cerr};
            return false;
          }
          if (!promoted_direct &&
              !ctx.host->RunCanaryAndPromoteOrRollback(canary_step, "{}", rolled, cerr)) {
            if (ctx.host->ShouldAbort()) {
              out_res = {false, false, true, {}};
              return false;
            }
            out_res = {false, true, false, cerr};
            return false;
          }
          return true;
        };

        // Check on-demand calibration trigger first (operator/API RequestRunCalibration).
        double req_ksig = 0.0;
        std::uint32_t req_dur = 0U;
        if (ctx.host->ConsumeOnDemandCalibration(req_ksig, req_dur)) {
          std::string pjson = R"({"skip_if_startup_disabled":false)";
          if (req_dur > 0U) {
            pjson += ",\"duration_s\":" + std::to_string(req_dur);
          }
          pjson += "}";
          RecipeStepExecResult fail_res{};
          if (!run_recalib("on_demand_pedestal", pjson, "on_demand_canary", fail_res)) {
            return fail_res;
          }
          continue;
        }

        const auto ep = ctx.host->EvaluatePolicy("emi_runaway", pctx);
        if (ep.request_emi_backoff) {
          ctx.host->SetDaqSwitching(true);
          if (ctx.host->CoreOwnsActiveDaqRun()) {
            ctx.host->SetPausedOwnedDaqRun(true);
            ctx.host->StopDaqOwnedRun(3000U);
          }
          ctx.host->RecordEmiBackoffEntered();
          (void)ctx.host->AddPauseReason(muon::v1::PAUSE_REASON_EMI_RUNAWAY, ep.reason);
          ctx.host->EmitLegacyEvent("muon.instrument.emi_backoff_entered", "critical",
                                    "Sustained runaway trigger rate in QUIET; entering EMI backoff");
          ctx.host->SetDaqSwitching(false);
          (void)ctx.host->SleepInterruptible(ctx.host->EmiCooldownSeconds());
          if (ctx.host->ShouldAbort()) return {false, false, true, {}};
          (void)ctx.host->RemovePauseReason(muon::v1::PAUSE_REASON_EMI_RUNAWAY, "emi_backoff_elapsed");
          RecipeStepExecResult fail_res{};
          if (!run_recalib("emi_recal", R"({"skip_if_startup_disabled":false})", "emi_canary", fail_res)) {
            return fail_res;
          }
          continue;
        }

        const auto hsp = ctx.host->EvaluatePolicy("hot_strip_overlay", pctx);
        if (hsp.request_recalibration) {
          ctx.host->ApplyHotStripOverlay(hsp.new_hot_strips);
          RecipeStepExecResult fail_res{};
          if (!run_recalib("hot_strip_recal", R"({"skip_if_startup_disabled":false})", "hot_strip_canary", fail_res)) {
            return fail_res;
          }
          continue;
        }

        const auto dp = ctx.host->EvaluatePolicy("drift_recal", pctx);
        const auto bp = ctx.host->EvaluatePolicy("baseline_cadence", pctx);
        if (bp.defer_recalibration) {
          ctx.host->NoteBaselineDeferredExcavating();
        }
        if (dp.request_recalibration || bp.request_recalibration) {
          if (dp.request_recalibration) ctx.host->MarkSlowDriftRecalTriggered();
          RecipeStepExecResult fail_res{};
          if (!run_recalib("periodic_pedestal", R"({"skip_if_startup_disabled":false})", "periodic_canary", fail_res)) {
            return fail_res;
          }
          continue;
        }
      }
    }

    const double step_s =
        std::max(0.02, static_cast<double>(ctx.host->PollIntervalMs()) / 1000.0);
    (void)ctx.host->SleepInterruptible(step_s);
  }
  return {true, false, true, {}};
}

RecipeStepExecResult ExecDaqStop(RecipeStepExecContext& ctx) {
  const auto p = ParseParamsJson(ctx.params_json);
  ctx.host->SetDaqSwitching(true);
  ctx.host->StopDaqOwnedRun(
      static_cast<std::uint32_t>(p.value("settle_timeout_s", 15.0) * 1000.0));
  ctx.host->SetDaqSwitching(false);
  return {true, false, false, {}};
}

RecipeStepExecResult ExecHvRampTo(RecipeStepExecContext& ctx) {
  const auto p = ParseParamsJson(ctx.params_json);
  if (auto* hv = ctx.host->ResolveDomainPort("hv");
      hv != nullptr && ctx.host->IsDomainEnabled("hv")) {
    muon::v1::DomainCommandRequest dcmd;
    dcmd.set_instance_id("hv");
    dcmd.set_reason("recipe:" + ctx.step.step_id);
    auto* hc = dcmd.mutable_hv_set_channel();
    hc->set_channel_id("all");
    hc->set_enable(true);
    hc->set_setpoint_v(p.value("voltage_v", 850.0));
    const auto r = hv->ExecuteDomainCommand(dcmd, ctx.host->DomainLeaseToken("hv"));
    if (!r.ok) return {false, false, false, r.message};
  }
  return {true, false, false, {}};
}

RecipeStepExecResult ExecLvSet(RecipeStepExecContext& ctx) {
  const auto p = ParseParamsJson(ctx.params_json);
  if (auto* lv = ctx.host->ResolveDomainPort("lv");
      lv != nullptr && ctx.host->IsDomainEnabled("lv")) {
    muon::v1::DomainCommandRequest dcmd;
    dcmd.set_instance_id("lv");
    dcmd.set_reason("recipe:" + ctx.step.step_id);
    auto* lc = dcmd.mutable_lv_set_rail();
    lc->set_rail_id(p.value("rail", std::string{"all"}));
    lc->set_enable(p.value("enable", true));
    const auto r = lv->ExecuteDomainCommand(dcmd, ctx.host->DomainLeaseToken("lv"));
    if (!r.ok) return {false, false, false, r.message};
  }
  return {true, false, false, {}};
}

RecipeStepExecResult ExecGasFlow(RecipeStepExecContext& ctx) {
  const auto p = ParseParamsJson(ctx.params_json);
  if (auto* gas = ctx.host->ResolveDomainPort("gas");
      gas != nullptr && ctx.host->IsDomainEnabled("gas")) {
    muon::v1::DomainCommandRequest dcmd;
    dcmd.set_instance_id("gas");
    dcmd.set_reason("recipe:" + ctx.step.step_id);
    auto* gc = dcmd.mutable_gas_set_flow();
    gc->set_flow_set_sccm(p.value("flow_sccm", 40.0));
    const auto r = gas->ExecuteDomainCommand(dcmd, ctx.host->DomainLeaseToken("gas"));
    if (!r.ok) return {false, false, false, r.message};
  }
  return {true, false, false, {}};
}

class BuiltinPolicyPlugin final : public IPolicyPlugin {
 public:
  BuiltinPolicyPlugin(muon::component::ComponentMeta meta, EvalFn fn)
      : meta_(std::move(meta)), fn_(fn) {}
  muon::component::ComponentMeta Describe() const override { return meta_; }
  PolicyEvalDecision Evaluate(const PolicyEvalContext& ctx) const override {
    return fn_ ? fn_(ctx) : PolicyEvalDecision{};
  }

 private:
  muon::component::ComponentMeta meta_;
  EvalFn fn_{nullptr};
};

class BuiltinRecipeStep final : public IRecipeStep {
 public:
  BuiltinRecipeStep(muon::component::ComponentMeta meta, ExecFn fn)
      : meta_(std::move(meta)), fn_(fn) {}
  muon::component::ComponentMeta Describe() const override { return meta_; }
  RecipeStepExecResult Execute(RecipeStepExecContext& ctx) override {
    return fn_ ? fn_(ctx) : RecipeStepExecResult{};
  }

 private:
  muon::component::ComponentMeta meta_;
  ExecFn fn_{nullptr};
};

void RegisterPolicy(muon::component::ComponentRegistry<IPolicyPlugin>& reg,
                    const char* type_id,
                    const char* display_name,
                    const char* desc,
                    const char* schema_json,
                    const char* defaults_json,
                    EvalFn eval_fn) {
  muon::component::ComponentMeta m{};
  m.kind = muon::component::ComponentKind::kPolicyPlugin;
  m.type_id = type_id;
  m.display_name = display_name;
  m.version = "1.0.0";
  m.description = desc;
  m.abi_version = muon::component::kMuonPluginAbiVersion;
  m.param_schema.json_schema = schema_json;
  m.param_schema.defaults_json = defaults_json;
  reg.Register(m, [m, eval_fn]() { return std::make_unique<BuiltinPolicyPlugin>(m, eval_fn); });
}

void RegisterStep(muon::component::ComponentRegistry<IRecipeStep>& reg,
                  const char* type_id,
                  const char* display_name,
                  const char* desc,
                  const char* schema_json,
                  const char* defaults_json,
                  ExecFn exec_fn) {
  muon::component::ComponentMeta m{};
  m.kind = muon::component::ComponentKind::kRecipeStep;
  m.type_id = type_id;
  m.display_name = display_name;
  m.version = "1.0.0";
  m.description = desc;
  m.abi_version = muon::component::kMuonPluginAbiVersion;
  m.param_schema.json_schema = schema_json;
  m.param_schema.defaults_json = defaults_json;
  reg.Register(m, [m, exec_fn]() { return std::make_unique<BuiltinRecipeStep>(m, exec_fn); });
}

std::vector<muon::v1::ProductProfile> ParseProductList(const toml::array* arr) {
  std::vector<muon::v1::ProductProfile> out;
  if (!arr) return out;
  for (const auto& el : *arr) {
    if (const auto* s = el.as_string()) {
      const auto& v = s->get();
      if (v == "field" || v == "field_tbm" || v == "field_open_sky") {
        out.push_back(muon::v1::PRODUCT_PROFILE_FIELD);
      } else if (v == "lab") {
        out.push_back(muon::v1::PRODUCT_PROFILE_LAB);
      } else if (v == "qc_bench") {
        out.push_back(muon::v1::PRODUCT_PROFILE_QC_BENCH);
      } else if (v == "oem") {
        out.push_back(muon::v1::PRODUCT_PROFILE_OEM);
      } else if (v == "daq_only") {
        out.push_back(muon::v1::PRODUCT_PROFILE_DAQ_ONLY);
      }
    }
  }
  return out;
}

}  // namespace

muon::component::ComponentRegistry<IPolicyPlugin>& PolicyPluginRegistry() {
  static muon::component::ComponentRegistry<IPolicyPlugin> inst(
      muon::component::ComponentKind::kPolicyPlugin);
  return inst;
}

muon::component::ComponentRegistry<IRecipeStep>& RecipeStepRegistry() {
  static muon::component::ComponentRegistry<IRecipeStep> inst(
      muon::component::ComponentKind::kRecipeStep);
  return inst;
}

void RegisterBuiltinRecipeComponents() {
  static std::once_flag once;
  std::call_once(once, []() {
    auto& pol = PolicyPluginRegistry();
    // 7 Policy plug-ins (M3.8)
    RegisterPolicy(
        pol, "microphonics_backoff", "Microphonics Backoff",
        "Pause or attenuate acquisition during coherent acoustic microphonics bursts",
        R"({"type":"object","additionalProperties":false,"properties":{"enabled":{"type":"boolean"},"coherent_burst_threshold":{"type":"integer","minimum":1},"backoff_seconds":{"type":"number","minimum":1,"maximum":3600},"defer_baseline":{"type":"boolean"}}})",
        R"({"enabled":true,"coherent_burst_threshold":1,"backoff_seconds":30,"defer_baseline":true})",
        &EvalMicrophonicsBackoff);
    RegisterPolicy(
        pol, "motion_pause", "Motion Pause",
        "Pause DAQ while platform motion or vibration shock relocation is active",
        R"({"type":"object","additionalProperties":false,"properties":{"enabled":{"type":"boolean"},"pause_on_excavating":{"type":"boolean"},"pause_on_moving":{"type":"boolean"},"resume_dwell_seconds":{"type":"number","minimum":0,"maximum":600}}})",
        R"({"enabled":true,"pause_on_excavating":true,"pause_on_moving":true,"resume_dwell_seconds":2.0})",
        &EvalMotionPause);
    RegisterPolicy(
        pol, "emi_runaway", "EMI Runaway Mitigation",
        "Enter EMI backoff and recalibrate when sustained trigger runaway occurs in quiet conditions",
        R"({"type":"object","additionalProperties":false,"properties":{"enabled":{"type":"boolean"},"rate_high_hz":{"type":"number","minimum":1,"maximum":1000000},"runaway_sustain_seconds":{"type":"number","minimum":1,"maximum":600},"backoff_seconds":{"type":"number","minimum":1,"maximum":3600}}})",
        R"({"enabled":true,"rate_high_hz":2500.0,"runaway_sustain_seconds":10.0,"backoff_seconds":60.0})",
        &EvalEmiRunaway);
    RegisterPolicy(
        pol, "baseline_cadence", "Baseline Cadence",
        "Schedule periodic 0x0F pedestal baselines and canary validation cycles",
        R"({"type":"object","additionalProperties":false,"properties":{"enabled":{"type":"boolean"},"cadence_seconds":{"type":"number","minimum":10,"maximum":604800},"startup_baseline":{"type":"boolean"},"defer_during_excavating":{"type":"boolean"}}})",
        R"({"enabled":true,"cadence_seconds":14400,"startup_baseline":true,"defer_during_excavating":true})",
        &EvalBaselineCadence);
    RegisterPolicy(
        pol, "drift_recal", "Drift Recalibration",
        "Two-horizon EWMA/CUSUM slow trigger-rate drift monitor triggering baseline recalibration",
        R"({"type":"object","additionalProperties":false,"properties":{"enabled":{"type":"boolean"},"ewma_alpha":{"type":"number","minimum":0.001,"maximum":1.0},"cusum_h":{"type":"number","minimum":0.5,"maximum":100.0},"recal_on_drift":{"type":"boolean"}}})",
        R"({"enabled":true,"ewma_alpha":0.05,"cusum_h":6.0,"recal_on_drift":false})",
        &EvalDriftRecal);
    RegisterPolicy(
        pol, "hot_strip_overlay", "Hot Strip Overlay",
        "Detect sustained hot strips from DQM occupancy and stage threshold mask overlay",
        R"({"type":"object","additionalProperties":false,"properties":{"enabled":{"type":"boolean"},"max_occupancy":{"type":"number","minimum":0.0001,"maximum":1.0},"auto_recalib":{"type":"boolean"}}})",
        R"({"enabled":true,"max_occupancy":0.25,"auto_recalib":true})",
        &EvalHotStripOverlay);
    RegisterPolicy(
        pol, "alignment_staging", "Alignment Staging & Canary Rollback",
        "Stage alignment calibration and verify canary rate bands with LKG rollback",
        R"({"type":"object","additionalProperties":false,"properties":{"enabled":{"type":"boolean"},"canary_duration_seconds":{"type":"number","minimum":1,"maximum":3600},"auto_promote_lkg":{"type":"boolean"}}})",
        R"({"enabled":true,"canary_duration_seconds":10.0,"auto_promote_lkg":true})",
        &EvalAlignmentStaging);

    auto& step = RecipeStepRegistry();
    // 10 Recipe step types (M3.7)
    RegisterStep(
        step, "hv_ramp_to", "HV Ramp To Setpoint",
        "Ramp HV channels to nominal preset or voltage setpoint and verify settling",
        R"({"type":"object","additionalProperties":false,"properties":{"preset":{"type":"string"},"voltage_v":{"type":"number","minimum":0,"maximum":1200},"settle_timeout_s":{"type":"number","minimum":1,"maximum":600},"skip_if_at_target":{"type":"boolean"},"optional":{"type":"boolean"}}})",
        R"({"preset":"nominal","settle_timeout_s":60,"skip_if_at_target":true})",
        &ExecHvRampTo);
    RegisterStep(
        step, "lv_set", "LV Rail Control",
        "Enable or disable detector low-voltage power rails",
        R"({"type":"object","additionalProperties":false,"properties":{"rail":{"type":"string","minLength":1},"enable":{"type":"boolean"},"settle_s":{"type":"number","minimum":0,"maximum":120},"optional":{"type":"boolean"}},"required":["rail","enable"]})",
        R"({"rail":"all","enable":true,"settle_s":2.0})",
        &ExecLvSet);
    RegisterStep(
        step, "gas_flow", "Gas Flow Control",
        "Configure working gas MFC flow setpoint and mode with 3s lead/lag protection",
        R"({"type":"object","additionalProperties":false,"properties":{"mode":{"type":"string","enum":["closed","continuous","purge","auto_cycle"]},"flow_sccm":{"type":"number","minimum":0,"maximum":1000},"optional":{"type":"boolean"}},"required":["mode"]})",
        R"({"mode":"continuous","flow_sccm":40.0})",
        &ExecGasFlow);
    RegisterStep(
        step, "pedestal_calib", "Pedestal Calibration (0x0F)",
        "Execute 0x0F baseline run, extract pedestal fits, and synthesize trigger thresholds",
        R"({"type":"object","additionalProperties":false,"properties":{"duration_s":{"type":"number","minimum":1,"maximum":600},"skip_if_startup_disabled":{"type":"boolean"},"update_lkg":{"type":"boolean"},"resume_acquiring_if_unchanged":{"type":"boolean"}}})",
        R"({"duration_s":12,"skip_if_startup_disabled":true,"update_lkg":false,"resume_acquiring_if_unchanged":true})",
        &ExecPedestalCalib);
    RegisterStep(
        step, "daq_start", "Start DAQ Acquisition",
        "Configure and start DAQ (adopting compatible live cosmic run when adopt_if_running=true)",
        R"({"type":"object","additionalProperties":false,"properties":{"work_mode":{"type":"string","enum":["cosmic","baseline","0x0b","0x0f"]},"run_type":{"type":"string"},"adopt_if_running":{"type":"boolean"},"settle_timeout_s":{"type":"number","minimum":1,"maximum":120}}})",
        R"({"work_mode":"cosmic","run_type":"cosmic","adopt_if_running":false,"settle_timeout_s":15})",
        &ExecDaqStart);
    RegisterStep(
        step, "daq_acquire", "Acquire Physics / Campaign Data",
        "Supervise continuous or timed acquisition under active policies and hazards",
        R"({"type":"object","additionalProperties":false,"properties":{"continuous":{"type":"boolean"},"duration_s":{"type":"number","minimum":1,"maximum":864000}}})",
        R"({"continuous":true})",
        &ExecDaqAcquire);
    RegisterStep(
        step, "daq_stop", "Stop DAQ Run",
        "Stop active DAQ acquisition cleanly and wait for stopping->idle settling",
        R"({"type":"object","additionalProperties":false,"properties":{"settle_timeout_s":{"type":"number","minimum":1,"maximum":120}}})",
        R"({"settle_timeout_s":15})",
        &ExecDaqStop);
    RegisterStep(
        step, "canary_verify", "Canary Threshold Verification",
        "Verify candidate trigger thresholds in 0x0B physics mode with LKG rollback guard",
        R"({"type":"object","additionalProperties":false,"properties":{"duration_s":{"type":"number","minimum":1,"maximum":600},"min_rate_hz":{"type":"number","minimum":0,"maximum":1000000},"max_rate_hz":{"type":"number","minimum":0.1,"maximum":1000000},"rollback_on_fail":{"type":"boolean"}}})",
        R"({"duration_s":10,"min_rate_hz":5.0,"max_rate_hz":2500.0,"rollback_on_fail":true})",
        &ExecCanaryVerify);
    RegisterStep(
        step, "delay_wait", "Monotonic Settle Wait",
        "Wait a bounded monotonic duration cancellable on Stop/SafetyPreempt",
        R"({"type":"object","additionalProperties":false,"properties":{"duration_s":{"type":"number","minimum":0.1,"maximum":86400}},"required":["duration_s"]})",
        R"({"duration_s":5.0})",
        &ExecDelayWait);
    RegisterStep(
        step, "condition_check", "Precondition Check",
        "Verify station safety, domain readiness, and QC preconditions before advancing",
        R"({"type":"object","additionalProperties":false,"properties":{"require_safety_normal":{"type":"boolean"},"require_hv_on":{"type":"boolean"},"require_gas_flow":{"type":"boolean"}}})",
        R"({"require_safety_normal":true,"require_hv_on":false,"require_gas_flow":false})",
        &ExecConditionCheck);
  });
}

std::vector<DeploymentProfileDefinition> BuiltinDeploymentProfiles() {
  RegisterBuiltinRecipeComponents();
  std::vector<DeploymentProfileDefinition> out;

  {
    DeploymentProfileDefinition p{};
    p.profile_id = "field_tbm";
    p.label = "Field Tunnel (TBM)";
    p.description = "7x24 headless TBM muography field instrument with full slow-control, "
                    "excavation/motion pause, microphonics backoff, and canary rollback.";
    p.product = muon::v1::PRODUCT_PROFILE_FIELD;
    p.default_app = "operator";
    p.enabled_apps = {"monitor", "operator", "workbench", "lab"};
    p.default_recipe = "continuous_campaign";
    p.allowed_recipes = {"continuous_campaign", "cosmic_run", "pedestal", "hv_scan"};
    p.require_domain_leases = true;
    p.startup_baseline = true;
    p.adopt_if_running = false;
    p.enabled_domains = {"daq", "dqm", "regime", "lv", "hv", "gas",
                         "env/internal", "env/external",
                         "vibration/internal", "vibration/external", "pose"};
    p.enabled_policies = {"microphonics_backoff", "motion_pause", "emi_runaway",
                          "baseline_cadence", "drift_recal", "hot_strip_overlay",
                          "alignment_staging"};
    p.content_toml =
        "[deployment_profile]\n"
        "id = \"field_tbm\"\n"
        "product = \"field\"\n"
        "default_recipe = \"continuous_campaign\"\n"
        "require_domain_leases = true\n"
        "startup_baseline = true\n"
        "adopt_if_running = false\n";
    out.push_back(std::move(p));
  }

  {
    DeploymentProfileDefinition p{};
    p.profile_id = "field_open_sky";
    p.label = "Field Open-Sky";
    p.description = "Headless outdoor cosmic-ray reference station without TBM excavation pause.";
    p.product = muon::v1::PRODUCT_PROFILE_FIELD;
    p.default_app = "operator";
    p.enabled_apps = {"monitor", "operator", "workbench", "lab"};
    p.default_recipe = "cosmic_run";
    p.allowed_recipes = {"cosmic_run", "continuous_campaign", "pedestal", "hv_scan"};
    p.require_domain_leases = true;
    p.startup_baseline = true;
    p.adopt_if_running = false;
    p.enabled_domains = {"daq", "dqm", "lv", "hv", "gas", "env/internal", "env/external", "pose"};
    p.disabled_hazards = {"tbm_excavating"};
    p.enabled_policies = {"emi_runaway", "baseline_cadence", "drift_recal",
                          "hot_strip_overlay", "alignment_staging"};
    p.content_toml =
        "[deployment_profile]\n"
        "id = \"field_open_sky\"\n"
        "product = \"field\"\n"
        "default_recipe = \"cosmic_run\"\n"
        "require_domain_leases = true\n";
    out.push_back(std::move(p));
  }

  {
    DeploymentProfileDefinition p{};
    p.profile_id = "lab";
    p.label = "Desktop / Lab Station";
    p.description = "Interactive laboratory muon test stand supporting ad-hoc scans and workbench replay.";
    p.product = muon::v1::PRODUCT_PROFILE_LAB;
    p.default_app = "workbench";
    p.enabled_apps = {"monitor", "operator", "workbench", "lab"};
    p.default_recipe = "cosmic_run";
    p.allowed_recipes = {"cosmic_run", "continuous_campaign", "pedestal", "hv_scan",
                         "hv_plateau_scan"};
    p.require_domain_leases = true;
    p.startup_baseline = false;
    p.adopt_if_running = false;
    p.enabled_domains = {"daq", "dqm", "lv", "hv", "gas", "env/internal", "pose"};
    p.enabled_policies = {"emi_runaway", "baseline_cadence", "hot_strip_overlay",
                          "alignment_staging"};
    p.content_toml =
        "[deployment_profile]\n"
        "id = \"lab\"\n"
        "product = \"lab\"\n"
        "default_recipe = \"cosmic_run\"\n"
        "require_domain_leases = true\n";
    out.push_back(std::move(p));
  }

  {
    DeploymentProfileDefinition p{};
    p.profile_id = "qc_bench";
    p.label = "Production QC Test Bench";
    p.description = "Chamber acceptance QC test stand with automated HV plateau scan and QC sign-off.";
    p.product = muon::v1::PRODUCT_PROFILE_QC_BENCH;
    p.default_app = "workbench";
    p.enabled_apps = {"monitor", "operator", "workbench", "lab"};
    p.default_recipe = "hv_plateau_scan";
    p.allowed_recipes = {"hv_plateau_scan", "hv_scan", "pedestal", "cosmic_run"};
    p.require_domain_leases = true;
    p.startup_baseline = true;
    p.adopt_if_running = false;
    p.enabled_domains = {"daq", "dqm", "lv", "hv", "gas", "env/internal"};
    p.enabled_policies = {"hot_strip_overlay", "alignment_staging"};
    p.content_toml =
        "[deployment_profile]\n"
        "id = \"qc_bench\"\n"
        "product = \"qc_bench\"\n"
        "default_recipe = \"hv_plateau_scan\"\n"
        "require_domain_leases = true\n";
    out.push_back(std::move(p));
  }

  {
    DeploymentProfileDefinition p{};
    p.profile_id = "daq_only";
    p.label = "Minimal DAQ-Only Bench";
    p.description = "Single-board FX3 / replay bench running InstrumentCore without slow-control domains.";
    p.product = muon::v1::PRODUCT_PROFILE_DAQ_ONLY;
    p.default_app = "lab";
    p.enabled_apps = {"monitor", "workbench", "lab"};
    p.default_recipe = "cosmic_run";
    p.allowed_recipes = {"cosmic_run", "pedestal", "continuous_campaign"};
    p.require_domain_leases = false;
    p.startup_baseline = false;
    p.adopt_if_running = true;
    p.enabled_domains = {"daq", "dqm"};
    p.disabled_hazards = {"lv", "hv", "gas", "vibration", "pose"};
    p.enabled_policies = {"hot_strip_overlay"};
    p.content_toml =
        "[deployment_profile]\n"
        "id = \"daq_only\"\n"
        "product = \"daq_only\"\n"
        "default_recipe = \"cosmic_run\"\n"
        "require_domain_leases = false\n";
    out.push_back(std::move(p));
  }

  return out;
}

bool FindBuiltinDeploymentProfile(std::string_view profile_id,
                                  DeploymentProfileDefinition& out) {
  for (auto& p : BuiltinDeploymentProfiles()) {
    if (p.profile_id == profile_id) {
      out = std::move(p);
      return true;
    }
  }
  return false;
}

bool ValidateDeploymentProfileToml(std::string_view toml_str,
                                   DeploymentProfileDefinition& out_profile,
                                   std::vector<muon::component::Diagnostic>& out_diags) {
  out_diags.clear();
  try {
    const toml::table tbl = toml::parse(toml_str);
    const auto* sec = tbl["deployment_profile"].as_table();
    if (!sec) {
      AddDiag(out_diags, muon::component::DiagnosticSeverity::kError,
              "MISSING_SECTION", "deployment_profile", "deployment_profile",
              "Missing [deployment_profile] table");
      return false;
    }
    const std::string pid = sec->get_as<std::string>("id")
                                ? sec->get_as<std::string>("id")->get()
                                : std::string{};
    if (pid.empty()) {
      AddDiag(out_diags, muon::component::DiagnosticSeverity::kError,
              "MISSING_ID", "deployment_profile", "deployment_profile.id",
              "deployment_profile.id must be non-empty");
      return false;
    }
    DeploymentProfileDefinition base{};
    if (!FindBuiltinDeploymentProfile(pid, base)) {
      (void)FindBuiltinDeploymentProfile("field_tbm", base);
      base.profile_id = pid;
      base.label = pid;
    }
    if (const auto* lbl = (*sec)["label"].as_string()) base.label = lbl->get();
    if (const auto* dr = (*sec)["default_recipe"].as_string()) base.default_recipe = dr->get();
    if (const auto* req_l = (*sec)["require_domain_leases"].as_boolean()) {
      base.require_domain_leases = req_l->get();
    }
    if (const auto* sb = (*sec)["startup_baseline"].as_boolean()) {
      base.startup_baseline = sb->get();
    }
    if (const auto* ad = (*sec)["adopt_if_running"].as_boolean()) {
      base.adopt_if_running = ad->get();
    }
    if (const auto* prod = (*sec)["product"].as_string()) {
      const auto& v = prod->get();
      if (v == "field") base.product = muon::v1::PRODUCT_PROFILE_FIELD;
      else if (v == "lab") base.product = muon::v1::PRODUCT_PROFILE_LAB;
      else if (v == "qc_bench") base.product = muon::v1::PRODUCT_PROFILE_QC_BENCH;
      else if (v == "oem") base.product = muon::v1::PRODUCT_PROFILE_OEM;
      else if (v == "daq_only") base.product = muon::v1::PRODUCT_PROFILE_DAQ_ONLY;
      else {
        AddDiag(out_diags, muon::component::DiagnosticSeverity::kError,
                "UNKNOWN_PRODUCT_PROFILE", pid, "deployment_profile.product",
                "Unknown product profile '" + v + "'");
        return false;
      }
    }
    base.content_toml = std::string(toml_str);
    out_profile = std::move(base);
    return true;
  } catch (const std::exception& ex) {
    AddDiag(out_diags, muon::component::DiagnosticSeverity::kError,
            "TOML_SYNTAX_ERROR", "deployment_profile", "syntax", ex.what());
    return false;
  }
}

std::vector<RecipeDefinition> BuiltinRecipes() {
  RegisterBuiltinRecipeComponents();
  std::vector<RecipeDefinition> out;

  const std::vector<std::pair<std::string, std::string>> defs = {
      {"continuous_campaign",
       R"([recipe]
id = "continuous_campaign"
label = "7x24 Continuous Field Campaign"
description = "Calibrate 0x0F baseline, canary-verify thresholds, and sustain supervised 0x0B acquisition."
continuous = true
products = ["field", "lab", "daq_only"]

[policies.microphonics_backoff]
enabled = true
coherent_burst_threshold = 1
backoff_seconds = 30
defer_baseline = true

[policies.motion_pause]
enabled = true
pause_on_excavating = true
pause_on_moving = true

[policies.emi_runaway]
enabled = true
rate_high_hz = 2500.0
runaway_sustain_seconds = 10.0

[policies.baseline_cadence]
enabled = true
cadence_seconds = 14400

[[steps]]
id = "pedestal"
type = "pedestal_calib"
[steps.params]
skip_if_startup_disabled = true

[[steps]]
id = "canary"
type = "canary_verify"
on_failure = "rollback"
[steps.params]
rollback_on_fail = true

[[steps]]
id = "start_physics"
type = "daq_start"
[steps.params]
work_mode = "cosmic"
run_type = "cosmic"
adopt_if_running = false

[[steps]]
id = "acquire"
type = "daq_acquire"
[steps.params]
continuous = true
)"},
      {"cosmic_run",
       R"([recipe]
id = "cosmic_run"
label = "Cosmic Acquisition Run"
description = "Verify safety preconditions and sustain 0x0B cosmic acquisition."
continuous = true
products = ["field", "lab", "qc_bench", "daq_only"]

[[steps]]
id = "precheck"
type = "condition_check"
[steps.params]
require_safety_normal = true

[[steps]]
id = "start_daq"
type = "daq_start"
[steps.params]
work_mode = "cosmic"
run_type = "cosmic"
adopt_if_running = true

[[steps]]
id = "acquire"
type = "daq_acquire"
[steps.params]
continuous = true
)"},
      {"pedestal",
       R"([recipe]
id = "pedestal"
label = "Pedestal Baseline Calibration"
description = "Run 0x0F pedestal acquisition, extract baseline fits, and compute thresholds."
continuous = false
products = ["field", "lab", "qc_bench", "daq_only"]

[[steps]]
id = "precheck"
type = "condition_check"
[steps.params]
require_safety_normal = true

[[steps]]
id = "pedestal_fit"
type = "pedestal_calib"
[steps.params]
duration_s = 12
skip_if_startup_disabled = false
update_lkg = true
resume_acquiring_if_unchanged = false
)"},
      {"hv_scan",
       R"([recipe]
id = "hv_scan"
label = "HV Bias Scan"
description = "Step HV voltage and collect short cosmic rate runs."
continuous = false
products = ["field", "lab", "qc_bench"]

[[steps]]
id = "hv_step_1"
type = "hv_ramp_to"
[steps.params]
voltage_v = 850.0
settle_timeout_s = 30

[[steps]]
id = "acq_1"
type = "daq_start"
[steps.params]
work_mode = "cosmic"
run_type = "hv_scan"

[[steps]]
id = "dwell_1"
type = "daq_acquire"
[steps.params]
continuous = false
duration_s = 30

[[steps]]
id = "stop_1"
type = "daq_stop"
[steps.params]
settle_timeout_s = 15
)"},
      {"hv_plateau_scan",
       R"([recipe]
id = "hv_plateau_scan"
label = "HV Plateau QC Scan"
description = "Chamber QC HV plateau sweep followed by canary verification."
continuous = false
products = ["lab", "qc_bench"]

[[steps]]
id = "precheck"
type = "condition_check"
[steps.params]
require_safety_normal = true

[[steps]]
id = "hv_plateau"
type = "hv_ramp_to"
[steps.params]
voltage_v = 880.0
settle_timeout_s = 45

[[steps]]
id = "start_daq"
type = "daq_start"
[steps.params]
work_mode = "cosmic"
run_type = "qc_plateau"

[[steps]]
id = "canary"
type = "canary_verify"
[steps.params]
duration_s = 15
min_rate_hz = 5.0
max_rate_hz = 2500.0
rollback_on_fail = false

[[steps]]
id = "stop_daq"
type = "daq_stop"
[steps.params]
settle_timeout_s = 15
)"},
      {"device_commissioning",
       R"([recipe]
id = "device_commissioning"
label = "New Device Commissioning"
description = "Formal new-device bring-up: safety check, 0x0F pedestal & LKG threshold promotion, canary verification, and cosmic calibration dwell."
continuous = false
products = ["field", "lab", "qc_bench"]

[[steps]]
id = "precheck"
type = "condition_check"
[steps.params]
require_safety_normal = true

[[steps]]
id = "pedestal_fit"
type = "pedestal_calib"
[steps.params]
duration_s = 12
skip_if_startup_disabled = false
update_lkg = false
resume_acquiring_if_unchanged = false

[[steps]]
id = "canary"
type = "canary_verify"
[steps.params]
duration_s = 15
rollback_on_fail = false

[[steps]]
id = "cosmic_dwell"
type = "daq_acquire"
[steps.params]
continuous = false
duration_s = 300

[[steps]]
id = "stop_daq"
type = "daq_stop"
[steps.params]
settle_timeout_s = 15
)"},
  };

  for (const auto& [id, toml_text] : defs) {
    RecipeDefinition parsed{};
    muon::v1::ValidateRecipeResponse vr;
    if (ValidateRecipeToml(toml_text, muon::v1::PRODUCT_PROFILE_UNSPECIFIED, &parsed, vr)) {
      out.push_back(std::move(parsed));
    }
  }
  return out;
}

bool FindBuiltinRecipe(std::string_view recipe_id, RecipeDefinition& out) {
  for (auto& r : BuiltinRecipes()) {
    if (r.recipe_id == recipe_id) {
      out = std::move(r);
      return true;
    }
  }
  return false;
}

bool ValidateRecipeToml(std::string_view definition_toml,
                        muon::v1::ProductProfile target_product,
                        RecipeDefinition* out_parsed,
                        muon::v1::ValidateRecipeResponse& out_response) {
  RegisterBuiltinRecipeComponents();
  out_response.Clear();

  std::vector<muon::component::Diagnostic> diags;
  if (definition_toml.empty()) {
    AddDiag(diags, muon::component::DiagnosticSeverity::kError,
            "EMPTY_RECIPE", "recipe", "definition_toml", "Recipe TOML is empty");
    out_response.set_valid(false);
    *out_response.add_diagnostics() = ToProtoDiagnostic(diags.back());
    return false;
  }

  RecipeDefinition def{};
  def.definition_toml = std::string(definition_toml);

  try {
    const toml::table tbl = toml::parse(definition_toml);
    const auto* rsec = tbl["recipe"].as_table();
    if (!rsec) {
      AddDiag(diags, muon::component::DiagnosticSeverity::kError,
              "MISSING_RECIPE_HEADER", "recipe", "recipe", "Missing [recipe] table");
    } else {
      if (const auto* id = (*rsec)["id"].as_string()) {
        def.recipe_id = id->get();
      }
      if (def.recipe_id.empty()) {
        AddDiag(diags, muon::component::DiagnosticSeverity::kError,
                "MISSING_RECIPE_ID", "recipe", "recipe.id", "recipe.id must be non-empty");
      }
      if (const auto* lbl = (*rsec)["label"].as_string()) def.label = lbl->get();
      if (def.label.empty()) def.label = def.recipe_id;
      if (const auto* desc = (*rsec)["description"].as_string()) def.description = desc->get();
      if (const auto* rev = (*rsec)["revision_id"].as_string()) def.revision_id = rev->get();
      if (const auto* cont = (*rsec)["continuous"].as_boolean()) def.continuous = cont->get();
      def.supported_products = ParseProductList((*rsec)["products"].as_array());
      if (def.supported_products.empty()) {
        def.supported_products = {muon::v1::PRODUCT_PROFILE_FIELD, muon::v1::PRODUCT_PROFILE_LAB};
      }
      if (target_product != muon::v1::PRODUCT_PROFILE_UNSPECIFIED &&
          std::find(def.supported_products.begin(), def.supported_products.end(),
                    target_product) == def.supported_products.end()) {
        AddDiag(diags, muon::component::DiagnosticSeverity::kError,
                "PRODUCT_PROFILE_MISMATCH", def.recipe_id, "recipe.products",
                "Recipe does not support target deployment profile");
      }
    }

    // Validate [policies.*] against PolicyPluginRegistry schemas
    if (const auto* pols = tbl["policies"].as_table()) {
      auto& pol_reg = PolicyPluginRegistry();
      for (const auto& [k, node] : *pols) {
        const std::string pkey(k.str());
        const auto* ptbl = node.as_table();
        if (!ptbl) {
          AddDiag(diags, muon::component::DiagnosticSeverity::kError,
                  "INVALID_POLICY_TABLE", pkey, "policies." + pkey,
                  "Policy entry must be a TOML table");
          continue;
        }
        std::string ptype = pkey;
        if (const auto* t = (*ptbl)["type"].as_string()) ptype = t->get();
        if (!pol_reg.Has(ptype)) {
          AddDiag(diags, muon::component::DiagnosticSeverity::kError,
                  "UNKNOWN_POLICY_PLUGIN", pkey, "policies." + pkey + ".type",
                  "Unknown PolicyPlugin type '" + ptype + "'");
          continue;
        }
        PolicySpec pspec{};
        pspec.type_id = ptype;
        if (const auto* en = (*ptbl)["enabled"].as_boolean()) pspec.enabled = en->get();
        toml::table filtered = *ptbl;
        filtered.erase("type");
        pspec.params_json = TomlTableToJson(filtered);
        (void)pol_reg.ValidateJsonParams(ptype, pspec.params_json, pkey, diags);
        def.policies.push_back(std::move(pspec));
      }
    }

    // Validate [[steps]] against RecipeStepRegistry schemas
    const auto* steps_arr = tbl["steps"].as_array();
    if (!steps_arr || steps_arr->empty()) {
      AddDiag(diags, muon::component::DiagnosticSeverity::kError,
              "NO_RECIPE_STEPS", def.recipe_id, "steps",
              "Recipe must declare at least one [[steps]] entry");
    } else {
      auto& step_reg = RecipeStepRegistry();
      std::unordered_set<std::string> seen_ids;
      std::size_t idx = 0;
      for (const auto& el : *steps_arr) {
        const std::string prefix = "steps[" + std::to_string(idx++) + "]";
        const auto* stbl = el.as_table();
        if (!stbl) {
          AddDiag(diags, muon::component::DiagnosticSeverity::kError,
                  "INVALID_STEP_NODE", "recipe", prefix, "[[steps]] item must be a table");
          continue;
        }
        RecipeStepConfig sc{};
        if (const auto* sid = (*stbl)["id"].as_string()) sc.step_id = sid->get();
        if (const auto* stype = (*stbl)["type"].as_string()) sc.step_type = stype->get();
        if (const auto* onf = (*stbl)["on_failure"].as_string()) sc.on_failure = onf->get();
        if (const auto* opt = (*stbl)["optional"].as_boolean()) sc.optional = opt->get();

        if (sc.step_id.empty()) {
          AddDiag(diags, muon::component::DiagnosticSeverity::kError,
                  "MISSING_STEP_ID", "recipe", prefix + ".id", "Step id must be non-empty");
        } else if (!seen_ids.insert(sc.step_id).second) {
          AddDiag(diags, muon::component::DiagnosticSeverity::kError,
                  "DUPLICATE_STEP_ID", sc.step_id, prefix + ".id",
                  "Duplicate recipe step id '" + sc.step_id + "'");
        }

        if (sc.step_type.empty() || !step_reg.Has(sc.step_type)) {
          AddDiag(diags, muon::component::DiagnosticSeverity::kError,
                  "UNKNOWN_RECIPE_STEP", sc.step_id, prefix + ".type",
                  "Unknown recipe step type '" + sc.step_type + "'");
          continue;
        }

        // daq_only profile guard against slow-control hardware steps unless optional
        if (target_product == muon::v1::PRODUCT_PROFILE_DAQ_ONLY && !sc.optional &&
            (sc.step_type == "hv_ramp_to" || sc.step_type == "lv_set" ||
             sc.step_type == "gas_flow")) {
          AddDiag(diags, muon::component::DiagnosticSeverity::kError,
                  "PROFILE_DOMAIN_UNAVAILABLE", sc.step_id, prefix + ".type",
                  "Step type '" + sc.step_type + "' requires slow-control domains disabled in daq_only");
        }

        if (const auto* ptbl = (*stbl)["params"].as_table()) {
          sc.params_json = TomlTableToJson(*ptbl);
        }
        (void)step_reg.ValidateJsonParams(sc.step_type, sc.params_json, sc.step_id, diags);
        def.steps.push_back(std::move(sc));
      }
    }
  } catch (const std::exception& ex) {
    AddDiag(diags, muon::component::DiagnosticSeverity::kError,
            "TOML_SYNTAX_ERROR", "recipe", "syntax", ex.what());
  }

  bool has_err = false;
  for (const auto& d : diags) {
    *out_response.add_diagnostics() = ToProtoDiagnostic(d);
    if (d.severity == muon::component::DiagnosticSeverity::kError) {
      has_err = true;
    }
  }
  out_response.set_valid(!has_err);
  if (!has_err) {
    *out_response.mutable_parsed() = ToProtoRecipeDescriptor(def);
    if (out_parsed != nullptr) {
      *out_parsed = std::move(def);
    }
  }
  return !has_err;
}

muon::v1::RecipeDescriptor ToProtoRecipeDescriptor(const RecipeDefinition& def) {
  muon::v1::RecipeDescriptor out;
  out.set_recipe_id(def.recipe_id);
  out.set_revision_id(def.revision_id);
  out.set_label(def.label);
  out.set_description(def.description);
  for (const auto p : def.supported_products) {
    out.add_supported_products(p);
  }
  for (const auto& st : def.steps) {
    auto* ps = out.add_steps();
    ps->set_step_id(st.step_id);
    ps->set_step_type(st.step_type);
    ps->set_params_json(st.params_json);
    ps->set_on_failure(st.on_failure);
  }
  out.set_definition_toml(def.definition_toml);
  return out;
}

void CollectRegisteredControlComponents(
    std::vector<muon::v1::ComponentDescriptor>& out) {
  RegisterBuiltinRecipeComponents();
  for (const auto& m : PolicyPluginRegistry().ListMetadata()) {
    out.push_back(ToProtoComponentDescriptor(m, "policy_plugin"));
  }
  for (const auto& m : RecipeStepRegistry().ListMetadata()) {
    out.push_back(ToProtoComponentDescriptor(m, "recipe_step"));
  }
}

}  // namespace muon::instrument_core
