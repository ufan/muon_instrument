#ifndef MUON_REGIME_REGIME_ENGINE_HH_
#define MUON_REGIME_REGIME_ENGINE_HH_

#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <string>
#include <vector>

#include "muon/regime/regime_store.hh"
#include "muon/regime/regime_types.hh"

namespace muon::regime {

struct RegimeEngineConfig {
  std::string campaign_id{"default"};
  std::string instance_id{"muon-regime-01"};

  // Dual-timestamp live vs backfill horizon & tier TTL.
  std::uint64_t max_live_lag_ns{30ULL * 1000000000ULL};
  std::uint64_t holdover_ttl_ns{120ULL * 1000000000ULL};

  // Vibration thresholds calibrated for correctly scaled (0.01 mm/s per LSB) shentie device-3
  // rock/box telemetry (P1-5): quiet < 0.3 mm/s, sustained TBM excavation 0.8..8.0 mm/s with
  // dom_freq_hz >= 40 Hz, extreme acute shock >= 12.0 mm/s, guarded by STA/LTA + hysteresis.
  double vib_quiet_vel_max_mm_s{0.3};
  double vib_excavating_vel_min_mm_s{0.8};
  double vib_excavating_freq_min_hz{40.0};
  double vib_extreme_vel_min_mm_s{12.0};
  std::size_t vib_sta_window_samples{3};
  std::size_t vib_lta_window_samples{15};
  double vib_sta_lta_enter_ratio{2.0};
  double vib_sta_lta_exit_ratio{1.3};
  std::uint32_t vib_hysteresis_enter_samples{3};
  std::uint32_t vib_hysteresis_exit_samples{3};
  std::uint32_t vib_extreme_enter_samples{2};

  // DQM muon-intrinsic fallback thresholds.
  double coherent_burst_rate_hz{0.5};
  std::uint64_t coherent_burst_count_threshold{3};
  NoiseLevel muon_intrinsic_noise_level{NoiseLevel::kElevatedCoherent};

  // Maximum retained items in in-memory PendingBackfill cursor buffer.
  std::size_t max_pending_backfill_items{10000};

  // Observation retention & WAL truncation policy (0 disables automatic pruning).
  std::uint64_t observation_retention_ns{7ULL * 24ULL * 3600ULL * 1000000000ULL};
  std::size_t observation_prune_interval_rows{1000};
};

struct ExtractedTierEstimate {
  bool valid{false};
  OriginTier origin_tier{OriginTier::kHoldover};
  std::uint64_t event_time_utc_ns{0};
  NoiseLevel noise_level{NoiseLevel::kQuiet};
  MotionState motion_state{MotionState::kStationary};
  std::string regime_label{"quiet"};
  double confidence{1.0};
  bool has_ring_no{false};
  std::int64_t ring_no{0};
  bool has_chainage_m{false};
  double chainage_m{0.0};
  std::uint64_t explicit_end_utc_ns{0};
  std::uint32_t explicit_revision{0};
};

class OfficialLogExtractor {
 public:
  static bool ParsePayload(const SignalObservation& obs,
                           ExtractedTierEstimate& out,
                           std::string& error_out);

  bool UpdateLive(const SignalObservation& obs,
                  ExtractedTierEstimate& out,
                  std::string& error_out);

  const ExtractedTierEstimate& latest() const noexcept { return latest_; }

 private:
  ExtractedTierEstimate latest_{};
};

class VibrationRegimeExtractor {
 public:
  explicit VibrationRegimeExtractor(const RegimeEngineConfig& cfg = RegimeEngineConfig{});

  void Reconfigure(const RegimeEngineConfig& cfg) { cfg_ = cfg; }

  bool UpdateLive(const SignalObservation& obs,
                  std::uint64_t holdover_ttl_ns,
                  ExtractedTierEstimate& out,
                  std::string& error_out);

  static bool ParsePointStateless(const RegimeEngineConfig& cfg,
                                  const SignalObservation& obs,
                                  ExtractedTierEstimate& out,
                                  std::string& error_out);

  const ExtractedTierEstimate& latest() const noexcept { return fused_latest_; }

 private:
  struct ChannelTracker {
    bool initialized{false};
    std::uint64_t last_event_utc_ns{0};
    NoiseLevel current_noise{NoiseLevel::kQuiet};
    std::string current_label{"vib_quiet"};
    double last_sta_lta_ratio{1.0};
    std::deque<double> sta_samples;
    std::deque<double> lta_samples;
    std::uint32_t enter_count{0};
    std::uint32_t exit_count{0};
    std::uint32_t extreme_count{0};
  };

  void StepChannel(ChannelTracker& ch,
                   std::uint64_t event_time_utc_ns,
                   double vel_norm_mm_s,
                   double max_dom_freq_hz,
                   bool shock_detected);

  RegimeEngineConfig cfg_;
  ChannelTracker ext_channel_{};
  ChannelTracker int_channel_{};
  ExtractedTierEstimate fused_latest_{};
};

class DqmIntrinsicExtractor {
 public:
  explicit DqmIntrinsicExtractor(const RegimeEngineConfig& cfg = RegimeEngineConfig{});

  void Reconfigure(const RegimeEngineConfig& cfg) { cfg_ = cfg; }

  bool UpdateLive(const SignalObservation& obs,
                  ExtractedTierEstimate& out,
                  std::string& error_out);

  static bool ParsePointStateless(const RegimeEngineConfig& cfg,
                                  const SignalObservation& obs,
                                  ExtractedTierEstimate& out,
                                  std::string& error_out);

  const ExtractedTierEstimate& latest() const noexcept { return latest_; }

 private:
  RegimeEngineConfig cfg_;
  bool has_prev_burst_{false};
  std::uint64_t prev_burst_count_{0};
  std::uint64_t prev_event_utc_ns_{0};
  bool burst_active_{false};
  std::uint32_t burst_enter_streak_{0};
  std::uint32_t burst_exit_streak_{0};
  ExtractedTierEstimate latest_{};
};

class RegimeEngine {
 public:
  RegimeEngine(RegimeEngineConfig config, RegimeStore* store = nullptr);

  void AttachServer(IRegimeServer* server);

  IngestResult IngestObservation(const SignalObservation& obs);
  IngestResult IngestObservations(const std::vector<SignalObservation>& observations);
  IngestResult IngestObservations(const std::vector<SignalObservation>& observations,
                                  bool replay_mode,
                                  std::uint64_t reference_utc_ns);

  void ResetForReplay();

  // Evaluates tier TTL expiration -> holdover transitions on steady_timer ticks.
  void Tick(std::uint64_t now_utc_ns,
            std::uint64_t now_mono_ns = 0,
            bool replay_mode = false);

  ContextState CurrentState() const;
  RegimeStatusSnapshot SnapshotStatus() const;

  BackfillQueryResult DrainOrQueryBackfill(std::uint64_t since_id,
                                           std::size_t limit = 1000) const;

  BackfillWindowResult QueryBackfillWindow(std::uint64_t start_utc_ns,
                                           std::uint64_t end_utc_ns,
                                           std::size_t limit = 500) const;

  std::string RenderOpenMetrics() const;

  static std::uint64_t NowUtcNs() noexcept;
  static std::uint64_t NowMonoNs() noexcept;

 private:
  bool ProcessLiveObservationLocked(const SignalObservation& obs, std::string& error_out);
  bool ProcessBackfillBatchLocked(const std::vector<SignalObservation>& delayed_batch,
                                  std::size_t& reconciled_out,
                                  std::string& error_out);
  void RecomputeLiveFusionLocked(std::uint64_t ref_utc_ns, std::uint64_t ref_mono_ns);
  void RecordLiveIntervalsLocked(std::uint64_t transition_utc_ns,
                                 bool state_changed,
                                 bool ring_changed);
  void QueueBackfillContextLocked(const ContextInterval& ci, std::uint64_t ingested_at_utc_ns);
  void QueueBackfillRingLocked(const TbmRingInterval& ri, std::uint64_t ingested_at_utc_ns);
  void EmitCloudEventLocked(const std::string& type,
                            const std::string& severity,
                            const std::string& message,
                            const std::string& data_json);
  void HydrateExistingBackfillFromStoreLocked();

  RegimeEngineConfig cfg_;
  RegimeStore* store_{nullptr};
  IRegimeServer* server_{nullptr};
  std::string boot_id_;

  mutable std::mutex mu_;
  OfficialLogExtractor official_extractor_;
  VibrationRegimeExtractor vibration_extractor_;
  DqmIntrinsicExtractor dqm_extractor_;

  ContextState live_state_{};
  bool has_open_live_context_{false};
  ContextInterval open_live_context_{};
  bool has_open_live_ring_{false};
  TbmRingInterval open_live_ring_{};

  bool has_open_backfill_context_{false};
  ContextInterval open_backfill_context_{};
  bool has_open_backfill_ring_{false};
  TbmRingInterval open_backfill_ring_{};

  std::uint64_t next_backfill_id_{0};
  std::deque<PendingBackfillItem> pending_backfill_;

  RegimeCounters counters_{};
  std::uint64_t event_seq_{0};
  std::size_t observations_since_last_prune_{0};
};

}  // namespace muon::regime

#endif  // MUON_REGIME_REGIME_ENGINE_HH_
