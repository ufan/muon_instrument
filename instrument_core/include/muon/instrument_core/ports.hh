#pragma once

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <vector>

#include "muon/instrument_core/types.hh"
#include "muon/v1/instrument_control.pb.h"

namespace muon::instrument_core {

struct DaqPortStatus {
  bool configured{false};
  bool ok{false};
  bool fresh{false};
  std::string error{};
  std::string state{};  // idle | initializing | configured | configuring | starting | running | stopping | error
  std::string health{"unknown"};
  std::string link_state{};
  std::string storage_state{};
  std::uint64_t valid_frames{0};
  std::uint64_t dropped_frames{0};
  std::uint64_t crc_errors{0};
  std::string current_run_id{};
  std::string current_run_dir{};
  std::string current_run_type{};
  std::string current_target_id{};
  bool has_lease{false};
  std::string lease_holder{};
  std::uint64_t lease_expires_utc_ns{0};
  double lease_remaining_seconds{0.0};
  bool maintenance_bypass_active{false};
  std::string maintenance_bypass_reason{};
  std::string maintenance_bypass_issued_by{};
  double maintenance_bypass_remaining_seconds{0.0};
};

struct DaqPortCommandResult {
  bool ok{false};
  bool lease_locked{false};
  int status_code{200};
  std::string error_code{};
  std::string message{};
  std::string previous_state{};
  std::string state{};
};

struct DaqPortConfigureParams {
  std::string work_mode{"cosmic"};
  std::uint32_t fired_strips{2};
  std::uint32_t trigger_layers{2};
  std::string threshold_file{};
  std::string campaign_id{};
  std::string target_id{};
  std::string run_type{"cosmic"};
  std::string trigger_threshold_config_sha256{};
  std::uint64_t threshold_epoch_id{0};
  std::string threshold_convention{};
  std::vector<std::uint32_t> chips_per_adm_list{};
  std::optional<std::uint32_t> adm_enable_mask{};
  std::string detector_id{};
  std::string site_id{};
  std::string device_id{};
};

struct DaqPortRunManifest {
  bool ok{false};
  std::string error{};
  std::string run_id{};
  std::string run_dir{};
  std::string campaign_id{};
  std::string run_type{};
  std::uint64_t threshold_epoch_id{0};
};

class IDaqPort {
 public:
  virtual ~IDaqPort() = default;

  virtual DaqPortStatus GetStatus() = 0;
  virtual DaqPortRunManifest GetCurrentRun() {
    const auto st = GetStatus();
    DaqPortRunManifest m{};
    m.ok = st.ok && !st.current_run_id.empty();
    m.error = st.error;
    m.run_id = st.current_run_id;
    m.run_dir = st.current_run_dir;
    m.run_type = st.current_run_type;
    return m;
  }
  virtual DomainLeaseInfo AcquireLease(const std::string& holder,
                                       std::uint32_t ttl_seconds,
                                       const std::string& existing_token) = 0;
  virtual DomainLeaseInfo RenewLease(const std::string& token, std::uint32_t ttl_seconds) = 0;
  virtual DomainLeaseInfo ReleaseLease(const std::string& token) = 0;
  virtual DomainLeaseInfo GetLeaseStatus() { return {}; }
  virtual DomainLeaseInfo ForceReclaimLease(const std::string& holder,
                                            std::uint32_t ttl_seconds) {
    return AcquireLease(holder, ttl_seconds, {});
  }

  virtual DaqPortCommandResult Connect(const std::string& lease_token) = 0;
  virtual DaqPortCommandResult Configure(const DaqPortConfigureParams& params,
                                         const std::string& lease_token) = 0;
  virtual DaqPortCommandResult Start(const std::string& lease_token) = 0;
  virtual DaqPortCommandResult Stop(const std::string& lease_token) = 0;
  virtual DaqPortCommandResult Abort(const std::string& lease_token) = 0;
  virtual DaqPortCommandResult Reset(const std::string& lease_token) = 0;

  /// Forwards any typed `DomainCommandRequest` targeting DAQ without dropping fields.
  /// Unit-test mocks inherit this default fallback onto Connect/Configure/Start/Stop/Abort/Reset.
  virtual DaqPortCommandResult ExecuteDaqDomainCommand(
      const muon::v1::DomainCommandRequest& req,
      const std::string& lease_token) {
    switch (req.command_case()) {
      case muon::v1::DomainCommandRequest::kDaqPrepare:
        return Connect(lease_token);
      case muon::v1::DomainCommandRequest::kDaqConfigure: {
        const auto& dc = req.daq_configure();
        DaqPortConfigureParams cp{};
        cp.run_type = dc.has_run_type() ? dc.run_type() : std::string{"cosmic"};
        cp.work_mode =
            (cp.run_type == "baseline" || cp.run_type == "baseline_calib") ? "baseline" : "cosmic";
        if (dc.has_thresholds_file()) {
          cp.threshold_file = dc.thresholds_file();
        }
        if (dc.has_fired_strips()) {
          cp.fired_strips = dc.fired_strips();
        }
        if (dc.has_trigger_layers()) {
          cp.trigger_layers = dc.trigger_layers();
        }
        if (dc.has_threshold_convention()) {
          cp.threshold_convention = dc.threshold_convention();
        }
        for (const auto chips : dc.chips_per_adm_list()) {
          cp.chips_per_adm_list.push_back(chips);
        }
        if (dc.has_adm_enable_mask()) {
          cp.adm_enable_mask = dc.adm_enable_mask();
        }
        if (dc.has_detector_id()) {
          cp.detector_id = dc.detector_id();
        }
        if (dc.has_site_id()) {
          cp.site_id = dc.site_id();
        }
        if (const auto it = dc.extra_params().find("device_id"); it != dc.extra_params().end()) {
          cp.device_id = it->second;
        }
        return Configure(cp, lease_token);
      }
      case muon::v1::DomainCommandRequest::kDaqSetThresholds: {
        DaqPortConfigureParams cp{};
        cp.threshold_file = req.daq_set_thresholds().thresholds_file();
        return Configure(cp, lease_token);
      }
      case muon::v1::DomainCommandRequest::kDaqStartBaseline: {
        DaqPortConfigureParams cp{};
        cp.work_mode = "baseline";
        cp.run_type = "baseline_calib";
        const auto cfg = Configure(cp, lease_token);
        if (!cfg.ok) return cfg;
        return Start(lease_token);
      }
      case muon::v1::DomainCommandRequest::kDaqStartRun:
        return Start(lease_token);
      case muon::v1::DomainCommandRequest::kDaqStopRun:
        return Stop(lease_token);
      case muon::v1::DomainCommandRequest::kDaqLifecycle: {
        const std::string& r = req.daq_lifecycle().reason();
        if (r == "abort" || r == "Abort") return Abort(lease_token);
        return Reset(lease_token);
      }
      case muon::v1::DomainCommandRequest::kGeneric: {
        const std::string& act = req.generic().command();
        if (act == "start" || act == "StartRun") return Start(lease_token);
        if (act == "stop" || act == "StopRun") return Stop(lease_token);
        if (act == "abort" || act == "Abort") return Abort(lease_token);
        if (act == "reset" || act == "Reset" || act == "reset_counters" ||
            act == "ResetCounters" || act == "disconnect" || act == "Disconnect") {
          return Reset(lease_token);
        }
        return Connect(lease_token);
      }
      default:
        return {false, false, 400, "UNSUPPORTED_DAQ_COMMAND",
                "Unsupported DAQ DomainCommand payload", "", ""};
    }
  }
};

struct DomainPortCommandResult {
  bool ok{false};
  bool locked_by_other{false};
  int status_code{200};
  std::string error_code{};
  std::string message{};
  std::string previous_state{};
  std::string state{};
  std::string action_summary{};
  std::string result_json{};
};

/// Uniform proxy port for station domains (hv, lv, gas, env/*, vibration/*, pose, daq, regime).
class IDomainPort {
 public:
  virtual ~IDomainPort() = default;

  [[nodiscard]] virtual std::string domain_id() const = 0;

  virtual DomainLeaseInfo ManageLease(muon::v1::LeaseAction action,
                                      const std::string& holder,
                                      std::uint32_t ttl_seconds,
                                      const std::string& token,
                                      const std::string& reason = {}) = 0;

  virtual DomainPortCommandResult ExecuteDomainCommand(const muon::v1::DomainCommandRequest& req,
                                                       const std::string& lease_token) = 0;

  virtual DomainPortCommandResult SafetyPreempt(muon::v1::SafetyPreemptionVerb verb,
                                                const std::string& issued_by,
                                                const std::string& reason) = 0;

  virtual DomainPortCommandResult SetBypass(const muon::v1::SetBypassRequest& req,
                                            const std::string& lease_token) = 0;
};

struct StationHealthObservation {
  std::int64_t observed_utc_ns{0};
  std::uint64_t cycle{0};
  bool dispatch_domain_safety{true};

  std::vector<ActiveHazardInfo> hazards{};
  std::vector<std::string> degraded_domains{};
  std::vector<std::string> fault_domains{};

  std::string context_noise_level{"quiet"};
  std::string context_motion_state{"stationary"};
  std::string context_regime_label{"quiet"};
  std::string context_origin_tier{"muon_intrinsic"};
  bool regime_authoritative{false};
  bool context_disagreement{false};

  double trigger_rate_1s_hz{0.0};
  double trigger_rate_10s_hz{0.0};
  bool hv_ramping{false};
  bool hv_tripped{false};
  bool hv_energized{false};
  double max_hv_abs_v{0.0};
  bool gas_flowing{false};
  bool lv_enabled{false};
  bool alignment_recalib_needed{false};
  std::string alignment_recalib_reason{};
  bool break_glass_detected{false};
  std::string break_glass_detail{};
  bool any_active_break_glass_lease{false};

  std::vector<muon::v1::DomainSnapshot> domain_snapshots{};
  std::vector<muon::v1::DomainSummary> domain_summaries{};
};

struct DqmHotChannel {
  std::uint8_t adm{0};
  std::uint8_t chip{0};
  std::uint8_t ch{0};
  int layer{-1};
  char axis{'?'};
  int strip{-1};
  double occupancy{0.0};
  double hold_seconds{0.0};
};

struct DqmPortStatus {
  bool ok{false};
  std::string error{};
  std::string health{"unknown"};
  std::string regime_label{"quiet"};
  std::string muon_intrinsic_noise_level{"quiet"};
  std::string regime_source{"self"};
  std::uint64_t frames{0};
  std::uint64_t valid_frames{0};
  std::uint64_t triggers{0};
  std::uint64_t crc_errors{0};
  std::uint64_t dropped_chunks{0};
  double trigger_rate_1s_hz{0.0};
  double trigger_rate_10s_hz{0.0};
  std::uint64_t coherent_burst_count{0};
  std::string live_qc_usability_status{};
  std::vector<DqmHotChannel> hot_strips{};
};

class IDqmPort {
 public:
  virtual ~IDqmPort() = default;
  virtual DqmPortStatus GetStatus() = 0;
  virtual bool ReloadConditions(std::string_view /*reason*/) { return true; }
};

struct CalibBaselineRequest {
  std::string input_path{};
  std::string out_csv{};
  std::string out_meta{};
  std::string channel_map_path{};
  std::string conditions_db_dir{};
  std::string contracts_dir{};
  std::string regime_label{"quiet"};
  std::string campaign_id{};
  std::string source_run_id{};
  std::string snapshot_id{};
  std::int64_t valid_from_utc_ns{0};
};

struct CalibBaselineResult {
  bool ok{false};
  std::string error{};
  std::string out_csv{};
  std::string out_meta{};
  std::string sha256{};
  std::uint64_t frames_processed{0};
  std::uint32_t channels_fitted{0};
  double median_mean_adc{0.0};
  double median_sigma_adc{0.0};
  bool pedestal_iov_published{false};
};

struct CalibThresholdRequest {
  std::string pedestal_csv{};
  std::string pedestal_meta{};
  std::string campaign_config_path{};
  std::string out_csv{};
  std::string out_meta{};
  std::string daq_th_csv{};
  std::string channel_map_path{};
  std::string conditions_db_dir{};
  std::string contracts_dir{};
  std::string snapshot_id{};
  std::vector<DqmHotChannel> hot_mask_overlay{};
};

struct CalibThresholdResult {
  bool ok{false};
  std::string error{};
  std::string out_csv{};
  std::string out_meta{};
  std::string daq_th_csv{};
  std::string sha256{};
  std::uint32_t masked_total{0};
  bool plane_budget_ok{true};
};

struct CalibThresholdEpochState {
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

class ICalibrationPort {
 public:
  virtual ~ICalibrationPort() = default;
  virtual CalibBaselineResult ExtractBaseline(const CalibBaselineRequest& req) = 0;
  virtual CalibThresholdResult BuildThresholds(const CalibThresholdRequest& req) = 0;
  virtual bool RecordThresholdEpoch(const CalibThresholdEpochState& /*state*/,
                                    const std::string& /*run_id*/,
                                    std::string& /*error_out*/) {
    return true;
  }
  virtual bool LoadLatestThresholdEpoch(const std::string& /*campaign_id*/,
                                        CalibThresholdEpochState& /*out*/,
                                        bool& found_out,
                                        std::string& /*error_out*/) const {
    found_out = false;
    return true;
  }
  virtual bool PromoteStagedCandidate(const std::string& /*subsystem*/,
                                      const std::string& /*candidate_tag*/,
                                      const std::string& /*candidate_blob_sha256*/,
                                      const std::string& /*campaign_id*/,
                                      const std::string& /*run_id*/,
                                      std::int64_t& promoted_iov_id_out,
                                      std::string& promoted_sha256_out,
                                      std::uint64_t& geometry_epoch_id_out,
                                      std::string& error_out) {
    promoted_iov_id_out = 0;
    promoted_sha256_out.clear();
    geometry_epoch_id_out = 0;
    error_out = "staged candidate promotion not attached";
    return false;
  }
  virtual bool CommitCanaryPedestalAndThresholdOnline(
      std::uint64_t /*new_epoch_id*/,
      const std::string& /*campaign_id*/,
      const std::string& /*run_id*/,
      const std::string& /*pedestal_path*/,
      const std::string& /*threshold_path*/,
      const std::string& /*threshold_policy*/,
      const CalibThresholdEpochState& /*epoch_state*/,
      std::string& /*pedestal_sha256_out*/,
      std::string& /*threshold_sha256_out*/,
      std::string& /*error_out*/) {
    return true;
  }
  virtual bool RecordCanaryRollbackAudit(
      std::uint64_t /*lkg_epoch_id*/,
      const std::string& /*campaign_id*/,
      const std::string& /*run_id*/,
      const std::string& /*lkg_threshold_sha256*/,
      const std::string& /*reason*/,
      std::string& /*error_out*/) {
    return true;
  }
  virtual bool ExportRunSnapshotZstd(const std::string& /*dest_zst_path*/,
                                     const std::string& /*run_id*/,
                                     std::string& /*error_out*/) {
    return true;
  }
};

}  // namespace muon::instrument_core
