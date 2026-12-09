#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace muon::instrument {

enum class DeploymentProfile {
  kLabBench,
  kFieldTbm,
  kFieldOpenSky,
  kCustom,
};

enum class FirmwareConvention {
  kFieldRelative,
  kLabAbsolute,
};

enum class HardwareThresholdPolicy {
  kFrozen,
  kSafetyGuardOnly,
  kDriftTrend,
  kRateStabilized,
  // Backward-compatible aliases matching canonical schema enum values.
  kMonitorOnly = kSafetyGuardOnly,
  kAdaptiveBounded = kDriftTrend,
};

enum class RethresholdPolicy {
  kFrozen,
  kDriftDeadband,
  kMonitorOnly,
};

enum class HotStripPolicy {
  kAlertOnly,
  kBoundedMaskOverlay,
};

enum class MotionPolicy {
  kRecordWithPoseIov,
  kPauseRunsWhileMoving,
};

enum class AlignmentPolicy {
  kStageForApproval,
  kAutoShadowCanary,
  kManualOnly,
};

enum class ThresholdPreset {
  kLab3Sigma,
  kFieldTbm4Sigma,
  kCustom,
};

enum class MicrophonicsMode {
  kRecordAndTag,
  kDualProfile,
  kStandbyVibrationBackoff,
};

struct ChannelAddress {
  std::uint8_t adm{0};
  std::uint8_t chip{0};
  std::uint8_t ch{0};
};

struct TriggerPolicy {
  std::uint32_t fired_strips{2};
  std::uint32_t trigger_layers{2};
};

struct ThresholdPolicy {
  ThresholdPreset preset{ThresholdPreset::kLab3Sigma};
  double k_sigma{3.0};
  std::uint32_t min_delta_adc{128};
  std::uint32_t max_delta_adc{8192};
  std::uint32_t field_relative_mask_wire{16384};
  std::uint32_t lab_absolute_mask_wire{0};
  double drift_deadband_mean_adc{40.0};
  double drift_deadband_sigma_ratio{0.15};
  std::vector<ChannelAddress> manual_mask_channels{};
};

struct BaselineSchedulePolicy {
  bool startup_baseline{true};
  std::uint32_t interval_seconds{3600};
  std::uint32_t duration_seconds{10};
  std::uint32_t min_frames_per_adm{500};
  std::uint32_t cooldown_seconds{300};
  std::uint32_t max_deferral_seconds{3600};
  double max_deadtime_fraction{0.02};
};

struct HealthBudgetPolicy {
  double plane_warn_masked_frac{0.05};
  double plane_max_masked_frac{0.15};
  double chi2_ndf_max{10.0};
  double sigma_inflation_max_ratio{2.0};
};

struct RateBandPolicy {
  double abs_min_hz{0.5};
  double abs_max_hz{200.0};
  std::uint32_t canary_duration_seconds{20};
  double relative_warn_ratio{3.0};
  double runaway_hz{500.0};
  std::uint32_t runaway_hold_seconds{30};
};

struct MicrophonicsPolicy {
  MicrophonicsMode policy{MicrophonicsMode::kRecordAndTag};
  std::uint32_t coherent_strip_threshold{48};
  double excavating_burst_rate_hz{5.0};
  std::uint32_t excavating_enter_seconds{10};
  std::uint32_t quiet_exit_seconds{60};
  double excavating_k_sigma{5.0};
  double backoff_max_mb_per_s{2.0};
};

struct FeedbackControlPolicy {
  std::uint32_t fast_window_seconds{10};
  double slow_ewma_alpha{0.10};
  double cusum_slack_k{0.50};
  double cusum_threshold_h{4.00};
  double hysteresis_clear_ratio{0.50};
  std::uint32_t settling_blank_seconds{120};
};

struct ControlLeasePolicy {
  bool manual_auto_revert_enabled{false};
  std::uint32_t manual_auto_revert_seconds{0};
  std::uint32_t lease_ttl_seconds{300};
};

struct CampaignConfig {
  int schema_version{1};
  std::string campaign_name{"default-lab-3sigma"};
  DeploymentProfile deployment_profile{DeploymentProfile::kLabBench};
  FirmwareConvention firmware_convention{FirmwareConvention::kLabAbsolute};
  HardwareThresholdPolicy hardware_threshold_policy{HardwareThresholdPolicy::kFrozen};
  RethresholdPolicy rethreshold_policy{RethresholdPolicy::kFrozen};
  HotStripPolicy hot_strip_policy{HotStripPolicy::kBoundedMaskOverlay};
  MotionPolicy motion_policy{MotionPolicy::kRecordWithPoseIov};
  AlignmentPolicy alignment_policy{AlignmentPolicy::kStageForApproval};
  TriggerPolicy trigger{};
  ThresholdPolicy thresholds{};
  BaselineSchedulePolicy baseline_schedule{};
  HealthBudgetPolicy health_budgets{};
  RateBandPolicy rate_bands{};
  MicrophonicsPolicy microphonics{};
  FeedbackControlPolicy feedback_control{};
  ControlLeasePolicy control_lease{};
};

[[nodiscard]] const char* ToString(DeploymentProfile v) noexcept;
[[nodiscard]] const char* ToString(FirmwareConvention v) noexcept;
[[nodiscard]] const char* ToString(HardwareThresholdPolicy v) noexcept;
[[nodiscard]] const char* ToString(RethresholdPolicy v) noexcept;
[[nodiscard]] const char* ToString(HotStripPolicy v) noexcept;
[[nodiscard]] const char* ToString(MotionPolicy v) noexcept;
[[nodiscard]] const char* ToString(AlignmentPolicy v) noexcept;
[[nodiscard]] const char* ToString(ThresholdPreset v) noexcept;
[[nodiscard]] const char* ToString(MicrophonicsMode v) noexcept;

[[nodiscard]] CampaignConfig MakeDefaultLab3SigmaConfig();
[[nodiscard]] CampaignConfig MakeDefaultFieldTbm4SigmaConfig();

[[nodiscard]] bool ValidateCampaignConfig(const CampaignConfig& config, std::string& error_out);

[[nodiscard]] std::string SerializeCampaignConfigToJson(const CampaignConfig& config);

[[nodiscard]] bool LoadCampaignConfigFromJsonString(std::string_view json_text,
                                                    CampaignConfig& out,
                                                    std::string& error_out);

[[nodiscard]] bool LoadCampaignConfigFromTomlFile(const std::string& path,
                                                  CampaignConfig& out,
                                                  std::string& error_out);
[[nodiscard]] bool LoadCampaignConfigFromJsonFile(const std::string& path,
                                                  CampaignConfig& out,
                                                  std::string& error_out);
[[nodiscard]] bool LoadCampaignConfigAuto(const std::string& path,
                                          CampaignConfig& out,
                                          std::string& error_out);

}  // namespace muon::instrument
