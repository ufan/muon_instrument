#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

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

// Single-writer Slow-Control & Operational-Context -> conditions.db bridge (ADR-018 §D3, §D8).
// Writes content-addressed blobs (`blobs/<kind>/<sha256>`) and revisioned IOV rows into
// `conditions.db` using the exact SQLite WAL schema consumed read-only by `HitCalibrator` and recon.
class ConditionsBridge {
 public:
  explicit ConditionsBridge(ConditionsBridgeDeadbands deadbands = {});
  ~ConditionsBridge();

  ConditionsBridge(const ConditionsBridge&) = delete;
  ConditionsBridge& operator=(const ConditionsBridge&) = delete;

  [[nodiscard]] bool Open(const std::string& store_dir, std::string& error_out);
  void Close();
  [[nodiscard]] bool IsOpen() const noexcept;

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

  [[nodiscard]] std::uint64_t gas_gain_iovs_written() const noexcept;
  [[nodiscard]] std::uint64_t attitude_iovs_written() const noexcept;
  [[nodiscard]] std::uint64_t extrinsics_iovs_written() const noexcept;
  [[nodiscard]] std::uint64_t context_iovs_written() const noexcept;

  [[nodiscard]] static std::string ComputeSha256Hex(std::string_view data);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::instrument
