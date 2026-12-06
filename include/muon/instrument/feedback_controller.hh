#pragma once

#include <chrono>
#include <cstdint>
#include <deque>
#include <string>

#include "muon/instrument/campaign_config.hh"

namespace muon::instrument {

struct FeedbackObservation {
  std::chrono::steady_clock::time_point mono_now{};
  double trigger_rate_hz{0.0};
  // Normalization sigma for CUSUM z-score. <= 0.0 derives a Poisson 10s-window scale
  // max(0.25, sqrt(max(1.0, ref_rate_hz) / 10.0)) automatically (ADR-018 P2-3).
  double baseline_sigma_scale_hz{0.0};
  bool is_quiet_regime{true};
  bool hv_ramping{false};
};

struct FeedbackDecision {
  bool blanking_active{false};
  double blanking_remaining_s{0.0};
  double fast_mean_rate_hz{0.0};
  double fast_peak_rate_hz{0.0};
  bool fast_runaway_alert{false};
  double slow_ewma_rate_hz{0.0};
  double cusum_pos{0.0};
  double cusum_neg{0.0};
  bool slow_drift_flagged{false};
};

// Two-horizon feedback controller (ADR-018 §D5):
//   - Fast horizon (1-30 s bounded ring buffer): immediate runaway / burst detection.
//   - Slow horizon (EWMA + Two-Sided Tabular CUSUM + Hysteresis): gradual pedestal/thermal/gain drift.
//   - Mandatory epoch blanking: blanks slow EWMA/CUSUM accumulation for settling_blank_seconds
//     whenever HV ramps, noise exits/re-enters quiet, or threshold_epoch_id changes!
class FeedbackController {
 public:
  FeedbackController(FeedbackControlPolicy policy, RateBandPolicy rate_bands);

  void NoteEpochChange(const std::string& reason,
                       std::chrono::steady_clock::time_point mono_now);
  void ResetBaselineReference(double reference_rate_hz);

  FeedbackDecision Observe(const FeedbackObservation& obs);

  [[nodiscard]] bool is_blanked(std::chrono::steady_clock::time_point mono_now) const noexcept;
  [[nodiscard]] std::uint64_t blank_epochs_triggered() const noexcept {
    return blank_epochs_triggered_;
  }
  [[nodiscard]] std::uint64_t slow_drift_triggers() const noexcept {
    return slow_drift_triggers_;
  }
  [[nodiscard]] const std::string& last_blank_reason() const noexcept {
    return last_blank_reason_;
  }

 private:
  struct TimedSample {
    std::chrono::steady_clock::time_point t{};
    double rate_hz{0.0};
  };

  FeedbackControlPolicy policy_;
  RateBandPolicy rate_bands_;

  std::deque<TimedSample> fast_window_{};
  bool fast_above_runaway_{false};
  std::chrono::steady_clock::time_point fast_runaway_since_{};

  bool has_ewma_{false};
  double ref_rate_hz_{0.0};
  double ewma_rate_hz_{0.0};
  double cusum_pos_{0.0};
  double cusum_neg_{0.0};
  bool slow_drift_latched_{false};

  bool was_quiet_{true};
  bool was_hv_ramping_{false};
  bool blank_armed_{false};
  std::chrono::steady_clock::time_point blank_until_{};
  std::string last_blank_reason_{};
  std::uint64_t blank_epochs_triggered_{0};
  std::uint64_t slow_drift_triggers_{0};
};

}  // namespace muon::instrument
