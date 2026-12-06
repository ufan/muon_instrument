#include "muon/instrument/feedback_controller.hh"

#include <algorithm>
#include <cmath>

namespace muon::instrument {

FeedbackController::FeedbackController(FeedbackControlPolicy policy, RateBandPolicy rate_bands)
    : policy_(policy), rate_bands_(rate_bands) {}

void FeedbackController::NoteEpochChange(const std::string& reason,
                                         std::chrono::steady_clock::time_point mono_now) {
  blank_armed_ = true;
  blank_until_ = mono_now + std::chrono::seconds(policy_.settling_blank_seconds);
  last_blank_reason_ = reason;
  cusum_pos_ = 0.0;
  cusum_neg_ = 0.0;
  slow_drift_latched_ = false;
  has_ewma_ = false;
  ++blank_epochs_triggered_;
}

void FeedbackController::ResetBaselineReference(double reference_rate_hz) {
  ref_rate_hz_ = reference_rate_hz;
  ewma_rate_hz_ = reference_rate_hz;
  has_ewma_ = (reference_rate_hz > 0.0);
  cusum_pos_ = 0.0;
  cusum_neg_ = 0.0;
  slow_drift_latched_ = false;
}

bool FeedbackController::is_blanked(std::chrono::steady_clock::time_point mono_now) const noexcept {
  return blank_armed_ && (mono_now < blank_until_);
}

FeedbackDecision FeedbackController::Observe(const FeedbackObservation& obs) {
  FeedbackDecision dec{};

  // Detect automatic settling-blank triggers on HV ramp or noise-regime transitions.
  if (obs.hv_ramping) {
    NoteEpochChange("hv_ramping", obs.mono_now);
  } else if (was_hv_ramping_ && !obs.hv_ramping) {
    NoteEpochChange("hv_settled", obs.mono_now);
  }
  was_hv_ramping_ = obs.hv_ramping;

  if (!obs.is_quiet_regime) {
    was_quiet_ = false;
  } else if (!was_quiet_ && obs.is_quiet_regime) {
    was_quiet_ = true;
    NoteEpochChange("quiet_recovery_settling", obs.mono_now);
  }

  // 1. Fast horizon (1-30s sliding window): ALWAYS active for acute runaway protection!
  fast_window_.push_back(TimedSample{obs.mono_now, obs.trigger_rate_hz});
  const auto horizon = std::chrono::seconds(std::max<std::uint32_t>(1U, policy_.fast_window_seconds));
  while (!fast_window_.empty() && (obs.mono_now - fast_window_.front().t) > horizon) {
    fast_window_.pop_front();
  }

  double sum = 0.0;
  double peak = 0.0;
  for (const auto& s : fast_window_) {
    sum += s.rate_hz;
    peak = std::max(peak, s.rate_hz);
  }
  dec.fast_mean_rate_hz =
      fast_window_.empty() ? 0.0 : (sum / static_cast<double>(fast_window_.size()));
  dec.fast_peak_rate_hz = peak;

  if (obs.is_quiet_regime && obs.trigger_rate_hz > rate_bands_.runaway_hz) {
    if (!fast_above_runaway_) {
      fast_above_runaway_ = true;
      fast_runaway_since_ = obs.mono_now;
    } else {
      const double held_s =
          std::chrono::duration<double>(obs.mono_now - fast_runaway_since_).count();
      if (held_s >= static_cast<double>(rate_bands_.runaway_hold_seconds)) {
        dec.fast_runaway_alert = true;
      }
    }
  } else {
    fast_above_runaway_ = false;
  }

  // 2. Slow horizon (EWMA + Two-Sided Tabular CUSUM + Hysteresis): blanked during settling & non-quiet!
  if (blank_armed_ && obs.mono_now < blank_until_) {
    dec.blanking_active = true;
    dec.blanking_remaining_s = std::chrono::duration<double>(blank_until_ - obs.mono_now).count();
    dec.slow_ewma_rate_hz = ewma_rate_hz_;
    return dec;
  }
  blank_armed_ = false;

  if (!obs.is_quiet_regime) {
    dec.blanking_active = true;
    dec.slow_ewma_rate_hz = ewma_rate_hz_;
    dec.cusum_pos = cusum_pos_;
    dec.cusum_neg = cusum_neg_;
    dec.slow_drift_flagged = slow_drift_latched_;
    return dec;
  }

  const double alpha = std::clamp(policy_.slow_ewma_alpha, 0.001, 1.0);
  if (!has_ewma_) {
    // Do not lock CUSUM reference to a 0 Hz startup sample before triggers arrive.
    if (ref_rate_hz_ <= 0.0 && obs.trigger_rate_hz <= 0.0) {
      dec.slow_ewma_rate_hz = 0.0;
      return dec;
    }
    has_ewma_ = true;
    ewma_rate_hz_ = obs.trigger_rate_hz;
    if (ref_rate_hz_ <= 0.0) {
      ref_rate_hz_ = obs.trigger_rate_hz;
    }
  } else {
    ewma_rate_hz_ = alpha * obs.trigger_rate_hz + (1.0 - alpha) * ewma_rate_hz_;
  }

  // ADR-018 P2-3: Derive Poisson rate std-dev over a 10 s integration window when caller does
  // not override baseline_sigma_scale_hz (> 0), with a 0.25 Hz floor so low-rate underground
  // stations remain sensitive without noise chatter.
  const double sigma =
      (obs.baseline_sigma_scale_hz > 0.0)
          ? std::max(0.25, obs.baseline_sigma_scale_hz)
          : std::max(0.25, std::sqrt(std::max(1.0, ref_rate_hz_) / 10.0));
  const double z = (ewma_rate_hz_ - ref_rate_hz_) / sigma;
  const double k = std::max(0.0, policy_.cusum_slack_k);
  const double h = std::max(0.5, policy_.cusum_threshold_h);

  cusum_pos_ = std::max(0.0, cusum_pos_ + z - k);
  cusum_neg_ = std::max(0.0, cusum_neg_ - z - k);

  if (!slow_drift_latched_) {
    if (cusum_pos_ >= h || cusum_neg_ >= h) {
      slow_drift_latched_ = true;
      ++slow_drift_triggers_;
    }
  } else {
    const double clear_h = h * std::clamp(policy_.hysteresis_clear_ratio, 0.05, 0.95);
    if (cusum_pos_ <= clear_h && cusum_neg_ <= clear_h) {
      slow_drift_latched_ = false;
    }
  }

  dec.slow_ewma_rate_hz = ewma_rate_hz_;
  dec.cusum_pos = cusum_pos_;
  dec.cusum_neg = cusum_neg_;
  dec.slow_drift_flagged = slow_drift_latched_;
  return dec;
}

}  // namespace muon::instrument
