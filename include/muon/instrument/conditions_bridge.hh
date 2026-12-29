#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "muon/instrument/conditions_path.hh"
#include "muon/instrument/extrinsics_synthesizer.hh"

namespace muon::instrument {

struct GasGainBridgeSample {
  std::int64_t observed_utc_ns{0};
  double box_temperature_c{25.0};
  double box_humidity_rh{40.0};
  double box_pressure_gauge_kpa{0.0};
  double ambient_baro_kpa{101.325};
  std::vector<double> mesh_voltages_v{};
  double drift_voltage_v{980.0};
};

struct ContextIntervalBridgeRecord {
  std::string campaign_id{};
  std::int32_t revision{1};
  std::string noise_level{"quiet"};
  std::string motion_state{"stationary"};
  std::string regime_label{"quiet"};
  double confidence{1.0};
  std::string origin_tier{"muon_intrinsic"};
  std::int64_t start_utc_ns{0};
  std::int64_t end_utc_ns{0};
};

struct ThresholdEpochRecord {
  std::string campaign_id{};
  std::uint64_t threshold_epoch_id{0};
  std::string hardware_threshold_policy{"frozen"};
  std::string active_threshold_file{};
  std::string active_threshold_sha256{};
  std::string lkg_threshold_file{};
  std::string lkg_threshold_sha256{};
  std::string last_baseline_run_id{};
  std::string last_baseline_sha256{};
  bool has_baseline_stats{false};
  double median_mean_adc{0.0};
  double median_sigma_adc{0.0};
  std::int64_t observed_utc_ns{0};
};

struct ConditionsBridgeDeadbands {
  double temperature_c{0.25};
  double pressure_kpa{0.05};
  double mesh_voltage_v{1.0};
  double attitude_deg{0.25};
  double position_m{0.05};
  double attitude_ema_alpha{0.2};
  double attitude_min_emit_interval_s{30.0};
  double attitude_step_bypass_deg{1.0};
  double attitude_heartbeat_s{3600.0};
};

struct Sync2ApplySummary {
  bool ok{false};
  bool needs_u2_quiesce{false};
  bool channel_map_changed{false};
  std::uint64_t previous_epoch{0};
  std::uint64_t active_epoch{0};
  std::uint64_t bundle_seq{0};
  std::string promotion_id{};
  std::string bundle_sha256{};
  std::string active_channel_map_sha256{};
  std::string active_geometry_sha256{};
  std::string active_pedestal_sha256{};
  std::string active_threshold_sha256{};
  std::string active_alignment_sha256{};
  std::string rollback_snapshot_zst_path{};
};

struct ConditionsSummaryDto {
  std::uint64_t active_epoch_id{0};
  std::uint64_t probation_epoch_id{0};
  bool probation_active{false};
  std::string active_channel_map_sha256{};
  std::string active_geometry_sha256{};
  std::string active_pedestal_sha256{};
  std::string active_threshold_sha256{};
  std::string active_alignment_sha256{};
  std::uint64_t online_window_count{0};
  std::uint64_t planar_online_window_count{0};
  std::uint64_t reconciled_window_count{0};
  std::uint64_t staged_window_count{0};
  std::string conditions_db_path{};
  std::string db_instance_uuid{};
  std::uint64_t boot_session_seq{0};
  std::int64_t last_promotion_utc_ns{0};
  std::string probation_state{"IDLE"};
  std::uint32_t probation_tracks_seen{0};
  std::uint32_t probation_tracks_required{200};
  double probation_elapsed_s{0.0};
  double probation_required_s{300.0};
};

// Single-writer Slow-Control & Operational-Context -> v3 conditions.db bridge (0x4D434E33).
// Wraps SqliteConditionsStoreV3 + ContinuousStreamGate with zero raw legacy v2 SQLite DDL.
class ConditionsBridge {
 public:
  explicit ConditionsBridge(ConditionsBridgeDeadbands deadbands = {});
  ~ConditionsBridge();

  ConditionsBridge(const ConditionsBridge&) = delete;
  ConditionsBridge& operator=(const ConditionsBridge&) = delete;

  [[nodiscard]] bool Open(const std::string& store_dir, std::string& error_out);
  [[nodiscard]] bool Open(const std::string& store_dir,
                          const std::string& station_id,
                          std::string& error_out);
  void Close();
  [[nodiscard]] bool IsOpen() const noexcept;

  [[nodiscard]] bool EnsureInitGenesis(const std::string& package_dir,
                                       const std::string& station_id,
                                       const std::string& author,
                                       std::string& error_out);

  [[nodiscard]] bool MaybeRecordGasGainEnv(const GasGainBridgeSample& sample,
                                           const std::string& campaign_id,
                                           const std::string& run_id,
                                           bool& emitted_out,
                                           std::string& sha256_out,
                                           std::string& error_out);

  [[nodiscard]] bool MaybeRecordDetectorAttitude(const AttitudeInput& attitude,
                                                 const std::string& campaign_id,
                                                 const std::string& run_id,
                                                 bool& emitted_out,
                                                 std::string& sha256_out,
                                                 std::string& error_out);

  [[nodiscard]] bool MaybeRecordStationExtrinsics(const SynthesizedExtrinsics& ext,
                                                  const std::string& campaign_id,
                                                  const std::string& run_id,
                                                  bool force_write,
                                                  bool& emitted_out,
                                                  std::string& sha256_out,
                                                  std::string& error_out);

  [[nodiscard]] bool RecordContextInterval(const ContextIntervalBridgeRecord& rec,
                                           const std::string& run_id,
                                           std::string& sha256_out,
                                           std::string& error_out);

  [[nodiscard]] bool RecordThresholdEpoch(const ThresholdEpochRecord& rec,
                                          const std::string& run_id,
                                          std::string& sha256_out,
                                          std::string& error_out);

  [[nodiscard]] bool LoadLatestThresholdEpoch(const std::string& campaign_id,
                                              std::optional<ThresholdEpochRecord>& out,
                                              std::string& error_out) const;

  [[nodiscard]] bool LoadLatestDetectorAlignmentEpoch(std::uint64_t& epoch_id_out,
                                                      std::string& error_out) const;

  [[nodiscard]] bool PromoteStagedCandidate(const std::string& subsystem,
                                            const std::string& candidate_tag,
                                            const std::string& candidate_blob_sha256,
                                            const std::string& campaign_id,
                                            const std::string& run_id,
                                            std::int64_t& promoted_iov_id_out,
                                            std::string& promoted_sha256_out,
                                            std::uint64_t& geometry_epoch_id_out,
                                            std::string& error_out);

  // Two-phase 0x04 canary atomic commit into `online`.
  [[nodiscard]] bool CommitCanaryPedestalAndThresholdOnline(
      std::uint64_t new_epoch_id,
      const std::string& campaign_id,
      const std::string& run_id,
      const std::string& pedestal_path,
      const std::string& threshold_path,
      const std::string& threshold_policy,
      const ThresholdEpochRecord& epoch_rec,
      std::string& pedestal_sha256_out,
      std::string& threshold_sha256_out,
      std::string& error_out);

  [[nodiscard]] bool RecordCanaryRollbackAudit(
      std::uint64_t lkg_epoch_id,
      const std::string& campaign_id,
      const std::string& run_id,
      const std::string& lkg_threshold_sha256,
      const std::string& reason,
      std::string& error_out);

  // Atomic run-end / boot-recovery `<run_dir>/conditions.cond.db.zst` export.
  [[nodiscard]] bool ExportRunSnapshotZstd(const std::string& dest_zst_path,
                                           const std::string& run_id,
                                           std::string& error_out);

  [[nodiscard]] bool ExportBundleZstdBytes(std::vector<std::uint8_t>& zstd_bytes_out,
                                           std::string& error_out) const;

  [[nodiscard]] bool ExportOnlineTypeToCondEcsv(std::string_view condition_type,
                                                const std::string& out_path,
                                                std::string& sha256_out,
                                                std::string& error_out) const;

  [[nodiscard]] bool InspectCandidateBundle(const std::string& staged_bundle_path,
                                            const std::vector<std::uint8_t>& inline_zstd_bytes,
                                            bool& channel_map_changed_out,
                                            std::string& incoming_channel_map_sha_out,
                                            std::string& incoming_geometry_sha_out,
                                            std::uint64_t& bundle_seq_out,
                                            std::string& error_out,
                                            bool* is_conflict_out = nullptr,
                                            bool force_downgrade = false) const;

  [[nodiscard]] bool ApplySync2Bundle(const std::string& staged_bundle_path,
                                      const std::vector<std::uint8_t>& inline_zstd_bytes,
                                      const std::string& author,
                                      const std::string& reason,
                                      bool force_downgrade,
                                      Sync2ApplySummary& out,
                                      std::string& error_out);

  [[nodiscard]] bool RollbackToLastKnownGood(const std::string& author,
                                             const std::string& reason,
                                             std::uint64_t target_epoch_id,
                                             Sync2ApplySummary& out,
                                             std::string& error_out);

  [[nodiscard]] bool QuerySummary(ConditionsSummaryDto& out, std::string& error_out) const;
  void QuerySummaryFast(ConditionsSummaryDto& out) const noexcept;
  void RefreshSummary();

  void SetAllowedStageRoots(std::vector<std::string> roots);
  [[nodiscard]] bool IsStagedBundlePathAllowed(const std::string& staged_bundle_path,
                                               std::string& error_out) const;
  [[nodiscard]] bool UpdateUncommissionedStationId(const std::string& station_id,
                                                   std::string& error_out);

  [[nodiscard]] std::uint64_t gas_gain_iovs_written() const noexcept;
  [[nodiscard]] std::uint64_t attitude_iovs_written() const noexcept;
  [[nodiscard]] std::uint64_t extrinsics_iovs_written() const noexcept;
  [[nodiscard]] std::uint64_t context_iovs_written() const noexcept;
  [[nodiscard]] std::string store_dir() const;
  [[nodiscard]] std::string store_path() const;

  [[nodiscard]] static std::string ComputeSha256Hex(std::string_view data);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::instrument
