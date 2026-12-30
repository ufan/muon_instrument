#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "muon/instrument/campaign_config.hh"
#include "muon/instrument/conditions_bridge.hh"
#include "muon/instrument/instrument_types.hh"

namespace muon::backbone {
class BackboneContext;
class ControlClient;
}  // namespace muon::backbone

namespace muon::v1 {
class DomainCommandRequest;
}  // namespace muon::v1

namespace muon::instrument {

// Pure C++17 transport-agnostic DTO interfaces for domain services (ADR-015, ADR-017, ADR-018, ADR-019).

struct DaqStatusDto {
  bool ok{false};
  std::string error{};
  std::string state{};
  std::string health{};
  std::string link_state{};
  std::string storage_state{};
  std::uint64_t valid_frames{0};
  std::uint64_t dropped_frames{0};
  std::uint64_t crc_errors{0};
  std::string run_id{};
  std::string run_dir{};
  std::string run_type{};
  std::string active_threshold_sha256{};
  bool has_lease{false};
  std::string lease_holder{};
  std::uint64_t lease_expires_utc_ns{0};
  double lease_remaining_seconds{0.0};
  bool maintenance_bypass_active{false};
  std::string maintenance_bypass_reason{};
  std::string maintenance_bypass_issued_by{};
  double maintenance_bypass_remaining_seconds{0.0};
};

struct DaqRunManifestDto {
  bool ok{false};
  std::string error{};
  std::string run_id{};
  std::string run_dir{};
  std::string campaign_id{};
  std::string run_type{};
  std::uint64_t threshold_epoch_id{0};
  std::string raw_json{};
};

struct DaqLeaseDto {
  bool ok{false};
  bool locked_by_other{false};
  std::string error{};
  bool active{false};
  std::string owner{};
  std::string lease_id{};
  double remaining_seconds{0.0};
};

struct DaqCommandResultDto {
  bool ok{false};
  bool lease_locked{false};
  int status_code{0};
  std::string previous_state{};
  std::string state{};
  std::string error{};
};

struct DaqConfigureParams {
  std::string work_mode{"cosmic"};  // "cosmic" (0x0B) | "baseline" (0x0F)
  std::uint32_t fired_strips{2};
  std::uint32_t trigger_layers{2};
  std::string threshold_file{};
  std::string campaign_id{};
  std::string run_type{"cosmic"};   // "cosmic" | "baseline_calib" | "canary"
  std::string trigger_threshold_config_sha256{};
  std::uint64_t threshold_epoch_id{0};
  std::string threshold_convention{};
  std::vector<std::uint32_t> chips_per_adm_list{};
  std::optional<std::uint32_t> adm_enable_mask{};
  std::string detector_id{};
  std::string site_id{};
  std::string device_id{};
};

class IDaqServiceClient {
 public:
  virtual ~IDaqServiceClient() = default;

  virtual DaqStatusDto GetStatus() = 0;
  virtual DaqRunManifestDto GetCurrentRun() = 0;
  virtual DaqLeaseDto AcquireLease(const std::string& owner,
                                   double ttl_seconds,
                                   const std::string& existing_lease_id = {}) = 0;
  virtual DaqLeaseDto RenewLease(const std::string& lease_id, double ttl_seconds) = 0;
  virtual DaqLeaseDto ReleaseLease(const std::string& lease_id) = 0;
  virtual DaqLeaseDto GetLeaseStatus() { return {}; }
  virtual DaqLeaseDto ForceReclaimLease(const std::string& owner, double ttl_seconds) {
    return AcquireLease(owner, ttl_seconds, {});
  }

  virtual DaqCommandResultDto Connect(const std::string& lease_id) = 0;
  virtual DaqCommandResultDto Configure(const DaqConfigureParams& params,
                                        const std::string& lease_id) = 0;
  virtual DaqCommandResultDto Start(const std::string& lease_id) = 0;
  virtual DaqCommandResultDto Stop(const std::string& lease_id) = 0;
  virtual DaqCommandResultDto Abort(const std::string& lease_id) = 0;
  virtual DaqCommandResultDto Reset(const std::string& lease_id) = 0;
  virtual DaqCommandResultDto ExecuteDomainCommand(
      const muon::v1::DomainCommandRequest& /*req*/,
      const std::string& /*lease_id*/) {
    return {false, false, 501, "", "", "ExecuteDomainCommand not implemented"};
  }
};

struct DqmHotStripDto {
  std::uint8_t adm{0};
  std::uint8_t chip{0};
  std::uint8_t ch{0};
  int layer{-1};
  char axis{'?'};
  int strip{-1};
  double occupancy{0.0};
  double hold_seconds{0.0};
};

struct DqmStatusDto {
  bool ok{false};
  std::string error{};
  std::string health{"unknown"};
  AcousticRegime regime{AcousticRegime::kQuiet};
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
  std::vector<DqmHotStripDto> hot_strips{};
};

class IDqmServiceClient {
 public:
  virtual ~IDqmServiceClient() = default;
  virtual DqmStatusDto GetStatus() = 0;
  virtual bool ReloadConditions(std::string_view /*reason*/) { return true; }
};

// ---------------- Operational Context (`muon_regimed` or DQM fallback) ----------------

struct ContextStateDto {
  bool ok{false};
  std::string error{};
  std::int64_t observed_utc_ns{0};
  ContextNoiseLevel noise_level{ContextNoiseLevel::kQuiet};
  ContextMotionState motion_state{ContextMotionState::kStationary};
  std::string regime_label{"quiet"};
  double confidence{1.0};
  std::string origin_tier{"muon_intrinsic"};
  bool disagreement_active{false};
  bool has_ring_no{false};
  std::int64_t ring_no{0};
  bool has_chainage_m{false};
  double chainage_m{0.0};
  std::string health{"unknown"};
  std::uint64_t observed_mono_ns{0};
  std::string observed_boot_id{};
};

struct ContextBackfillBatchDto {
  bool ok{false};
  std::string error{};
  std::uint64_t next_cursor{0};
  std::vector<ContextIntervalBridgeRecord> context_intervals{};
  std::vector<RingPositionInput> ring_intervals{};
};

class IContextServiceClient {
 public:
  virtual ~IContextServiceClient() = default;
  virtual ContextStateDto GetContextState() = 0;
  virtual ContextBackfillBatchDto PollBackfill(std::uint64_t since_cursor) = 0;
  virtual DaqLeaseDto ManageLease(int /*action*/,
                                  const std::string& /*owner*/,
                                  double /*ttl_seconds*/,
                                  const std::string& /*token*/) {
    return {};
  }
};

// ---------------- Optional Station Domain Clients (ADR-018 §3.1) ----------------

struct DomainSafetyActionDto {
  bool ok{false};
  int status_code{0};
  std::string error{};
};

struct DomainCommandOutcomeDto {
  bool ok{false};
  bool lease_locked{false};
  int status_code{200};
  std::string error_code{};
  std::string message{};
  std::string previous_state{};
  std::string state{};
  std::string action_summary{};
  std::string result_json{};
};

struct LvRailDto {
  std::string rail_id{};
  bool protected_on{false};
  bool enabled{false};
  double voltage_v{0.0};
  double current_a{0.0};
};

struct LvStatusDto {
  bool ok{false};
  std::string error{};
  std::string health{"unknown"};
  std::int64_t observed_utc_ns{0};
  std::uint64_t observed_mono_ns{0};
  std::string observed_boot_id{};
  std::vector<LvRailDto> rails{};
};

class ILvDomainClient {
 public:
  virtual ~ILvDomainClient() = default;
  virtual LvStatusDto GetStatus() = 0;
  virtual DomainSafetyActionDto SafeStandby(const std::string& reason) = 0;
  virtual DomainSafetyActionDto Abort(const std::string& reason) = 0;
  virtual DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t ttl_seconds,
                                                     const std::string& reason) = 0;
  virtual DaqLeaseDto ManageLease(int /*action*/,
                                  const std::string& /*owner*/,
                                  double /*ttl_seconds*/,
                                  const std::string& /*token*/) {
    return {};
  }
  virtual DomainCommandOutcomeDto SetRail(const std::string& /*rail_id*/,
                                          bool /*enable*/,
                                          const std::string& /*lease_token*/,
                                          const std::string& /*issued_by*/) {
    return {false, false, 501, "NOT_IMPLEMENTED", "SetRail not implemented", "", "", ""};
  }
  virtual DomainCommandOutcomeDto AllOff(const std::string& /*reason*/,
                                         const std::string& /*lease_token*/,
                                         const std::string& /*issued_by*/) {
    return {false, false, 501, "NOT_IMPLEMENTED", "AllOff not implemented", "", "", ""};
  }
  virtual DomainCommandOutcomeDto GenericCommand(const std::string& /*command*/,
                                                 const std::string& /*json_params*/,
                                                 const std::string& /*lease_token*/,
                                                 const std::string& /*issued_by*/) {
    return {false, false, 501, "NOT_IMPLEMENTED", "GenericCommand not implemented", "", "", ""};
  }
};

struct HvChannelDto {
  std::string channel_id{};
  std::string role{"mesh"};
  std::string state{"off"};
  double setpoint_v{0.0};
  double voltage_v{0.0};
  double current_na{0.0};
  bool tripped{false};
};

struct HvStatusDto {
  bool ok{false};
  std::string error{};
  std::string health{"unknown"};
  std::int64_t observed_utc_ns{0};
  std::uint64_t observed_mono_ns{0};
  std::string observed_boot_id{};
  bool local_env_interlocked{false};
  std::string local_env_interlock_reason{};
  std::vector<HvChannelDto> channels{};
};

class IHvDomainClient {
 public:
  virtual ~IHvDomainClient() = default;
  virtual HvStatusDto GetStatus() = 0;
  virtual DomainSafetyActionDto SafeStandby(const std::string& reason) = 0;
  virtual DomainSafetyActionDto Abort(const std::string& reason) = 0;
  virtual DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t ttl_seconds,
                                                     const std::string& reason) = 0;
  virtual DaqLeaseDto ManageLease(int /*action*/,
                                  const std::string& /*owner*/,
                                  double /*ttl_seconds*/,
                                  const std::string& /*token*/) {
    return {};
  }
  virtual DomainCommandOutcomeDto SetChannel(const std::string& /*channel_id*/,
                                             bool /*has_enable*/,
                                             bool /*enable*/,
                                             bool /*has_setpoint_v*/,
                                             double /*setpoint_v*/,
                                             const std::string& /*lease_token*/,
                                             const std::string& /*issued_by*/) {
    return {false, false, 501, "NOT_IMPLEMENTED", "SetChannel not implemented", "", "", ""};
  }
  virtual DomainCommandOutcomeDto RampAllOff(const std::string& /*reason*/,
                                             const std::string& /*lease_token*/,
                                             const std::string& /*issued_by*/) {
    return {false, false, 501, "NOT_IMPLEMENTED", "RampAllOff not implemented", "", "", ""};
  }
  virtual DomainCommandOutcomeDto ClearTrip(const std::string& /*channel_id*/,
                                            const std::string& /*reason*/,
                                            const std::string& /*lease_token*/,
                                            const std::string& /*issued_by*/) {
    return {false, false, 501, "NOT_IMPLEMENTED", "ClearTrip not implemented", "", "", ""};
  }
  virtual DomainCommandOutcomeDto GenericCommand(const std::string& /*command*/,
                                                 const std::string& /*json_params*/,
                                                 const std::string& /*lease_token*/,
                                                 const std::string& /*issued_by*/) {
    return {false, false, 501, "NOT_IMPLEMENTED", "GenericCommand not implemented", "", "", ""};
  }
};

struct GasStatusDto {
  bool ok{false};
  std::string error{};
  std::string health{"unknown"};
  std::int64_t observed_utc_ns{0};
  std::uint64_t observed_mono_ns{0};
  std::string observed_boot_id{};
  std::string mode{"closed"};
  double flow_in_sccm{0.0};
  double flow_set_sccm{0.0};
  double flow_out_sccm{0.0};
  double box_pressure_kpa{0.0};
  bool mfc_open{false};
  bool outlet_valve_open{false};
  std::string pressure_protection_state{"normal"};
};

class IGasDomainClient {
 public:
  virtual ~IGasDomainClient() = default;
  virtual GasStatusDto GetStatus() = 0;
  virtual DomainSafetyActionDto SafeStandby(const std::string& reason) = 0;
  virtual DomainSafetyActionDto Abort(const std::string& reason) = 0;
  virtual DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t ttl_seconds,
                                                     const std::string& reason) = 0;
  virtual DaqLeaseDto ManageLease(int /*action*/,
                                  const std::string& /*owner*/,
                                  double /*ttl_seconds*/,
                                  const std::string& /*token*/) {
    return {};
  }
  virtual DomainCommandOutcomeDto SetFlow(double /*flow_sccm*/,
                                          bool /*purge*/,
                                          const std::string& /*lease_token*/,
                                          const std::string& /*issued_by*/) {
    return {false, false, 501, "NOT_IMPLEMENTED", "SetFlow not implemented", "", "", ""};
  }
  virtual DomainCommandOutcomeDto StopFlow(const std::string& /*reason*/,
                                           const std::string& /*lease_token*/,
                                           const std::string& /*issued_by*/) {
    return {false, false, 501, "NOT_IMPLEMENTED", "StopFlow not implemented", "", "", ""};
  }
  virtual DomainCommandOutcomeDto GasCommand(const std::string& /*mode*/,
                                             bool /*has_flow*/,
                                             double /*flow_sccm*/,
                                             bool /*has_cycle_on*/,
                                             double /*cycle_on_minutes*/,
                                             bool /*has_cycle_off*/,
                                             double /*cycle_off_minutes*/,
                                             bool /*purge*/,
                                             const std::string& /*lease_token*/,
                                             const std::string& /*issued_by*/) {
    return {false, false, 501, "NOT_IMPLEMENTED", "GasCommand not implemented", "", "", ""};
  }
  virtual DomainCommandOutcomeDto GenericCommand(const std::string& /*command*/,
                                                 const std::string& /*json_params*/,
                                                 const std::string& /*lease_token*/,
                                                 const std::string& /*issued_by*/) {
    return {false, false, 501, "NOT_IMPLEMENTED", "GenericCommand not implemented", "", "", ""};
  }
};

struct EnvStatusDto {
  bool ok{false};
  std::string error{};
  std::string health{"unknown"};
  std::int64_t observed_utc_ns{0};
  std::uint64_t observed_mono_ns{0};
  std::string observed_boot_id{};
  std::string zone{"internal"};
  double temperature_c{25.0};
  double humidity_rh{40.0};
  double dewpoint_c{10.0};
  bool has_pressure_kpa{false};
  double pressure_kpa{101.325};
};

class IEnvDomainClient {
 public:
  virtual ~IEnvDomainClient() = default;
  virtual EnvStatusDto GetStatus() = 0;
  virtual DaqLeaseDto ManageLease(int /*action*/,
                                  const std::string& /*owner*/,
                                  double /*ttl_seconds*/,
                                  const std::string& /*token*/) {
    return {};
  }
  virtual DomainCommandOutcomeDto GenericCommand(const std::string& /*command*/,
                                                 const std::string& /*json_params*/,
                                                 const std::string& /*lease_token*/,
                                                 const std::string& /*issued_by*/) {
    return {false, false, 501, "NOT_IMPLEMENTED", "GenericCommand not implemented", "", "", ""};
  }
};

struct VibrationStatusDto {
  bool ok{false};
  std::string error{};
  std::string health{"unknown"};
  std::int64_t observed_utc_ns{0};
  std::uint64_t observed_mono_ns{0};
  std::string observed_boot_id{};
  std::string zone{"internal"};
  double vel_norm_mm_s{0.0};
  double peak_g{0.0};
  double dom_freq_z_hz{0.0};
  bool shock_detected{false};
};

class IVibrationDomainClient {
 public:
  virtual ~IVibrationDomainClient() = default;
  virtual VibrationStatusDto GetStatus() = 0;
  virtual DomainSafetyActionDto AckShock(const std::string& reason) = 0;
  virtual DaqLeaseDto ManageLease(int /*action*/,
                                  const std::string& /*owner*/,
                                  double /*ttl_seconds*/,
                                  const std::string& /*token*/) {
    return {};
  }
  virtual DomainCommandOutcomeDto AckShockWithLease(const std::string& reason,
                                                    const std::string& /*lease_token*/,
                                                    const std::string& /*issued_by*/) {
    const auto r = AckShock(reason);
    return {r.ok, r.status_code == 423, r.status_code, r.ok ? "" : "ACK_SHOCK_FAILED", r.error, "",
            "", ""};
  }
  virtual DomainCommandOutcomeDto GenericCommand(const std::string& /*command*/,
                                                 const std::string& /*json_params*/,
                                                 const std::string& /*lease_token*/,
                                                 const std::string& /*issued_by*/) {
    return {false, false, 501, "NOT_IMPLEMENTED", "GenericCommand not implemented", "", "", ""};
  }
};

struct PoseStatusDto {
  bool ok{false};
  std::string error{};
  std::string health{"unknown"};
  std::int64_t observed_utc_ns{0};
  std::uint64_t observed_mono_ns{0};
  std::string observed_boot_id{};
  double roll_deg{0.0};
  double pitch_deg{0.0};
  double yaw_deg{0.0};
  bool tare_locked{true};
  bool tilt_shifted{false};
};

class IPoseDomainClient {
 public:
  virtual ~IPoseDomainClient() = default;
  virtual PoseStatusDto GetStatus() = 0;
  virtual DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t ttl_seconds,
                                                     const std::string& reason) = 0;
  virtual DaqLeaseDto ManageLease(int /*action*/,
                                  const std::string& /*owner*/,
                                  double /*ttl_seconds*/,
                                  const std::string& /*token*/) {
    return {};
  }
  virtual DomainCommandOutcomeDto Tare(bool /*has_refs*/,
                                       double /*ref_roll_deg*/,
                                       double /*ref_pitch_deg*/,
                                       double /*ref_yaw_deg*/,
                                       bool /*clear_tare*/,
                                       const std::string& /*lease_token*/,
                                       const std::string& /*issued_by*/) {
    return {false, false, 501, "NOT_IMPLEMENTED", "Tare not implemented", "", "", ""};
  }
  virtual DomainCommandOutcomeDto GenericCommand(const std::string& /*command*/,
                                                 const std::string& /*json_params*/,
                                                 const std::string& /*lease_token*/,
                                                 const std::string& /*issued_by*/) {
    return {false, false, 501, "NOT_IMPLEMENTED", "GenericCommand not implemented", "", "", ""};
  }
};

struct StationDomainClients {
  std::unique_ptr<IContextServiceClient> context{};
  std::unique_ptr<ILvDomainClient> lv{};
  std::unique_ptr<IHvDomainClient> hv{};
  std::unique_ptr<IGasDomainClient> gas{};
  std::unique_ptr<IEnvDomainClient> env_internal{};
  std::unique_ptr<IEnvDomainClient> env_external{};
  std::unique_ptr<IVibrationDomainClient> vibration_internal{};
  std::unique_ptr<IVibrationDomainClient> vibration_external{};
  std::unique_ptr<IPoseDomainClient> pose{};

  // Extra N-instance slow-control/sensor domain clients keyed by canonical domain_instance.
  std::map<std::string, std::unique_ptr<ILvDomainClient>> extra_lv{};
  std::map<std::string, std::unique_ptr<IHvDomainClient>> extra_hv{};
  std::map<std::string, std::unique_ptr<IGasDomainClient>> extra_gas{};
  std::map<std::string, std::unique_ptr<IEnvDomainClient>> extra_env{};
  std::map<std::string, std::unique_ptr<IVibrationDomainClient>> extra_vibration{};
  std::map<std::string, std::unique_ptr<IPoseDomainClient>> extra_pose{};
};

// ---------------- Calibration Runner ----------------

struct BaselineExtractRequest {
  std::string input_path{};
  std::string out_csv{};
  std::string out_meta{};
  std::string channel_map_path{};
  std::string conditions_db_dir{};
  std::string contracts_dir{};
  AcousticRegime regime{AcousticRegime::kQuiet};
  std::string campaign_id{};
  std::string snapshot_id{};
  std::string source_run_id{};
  // UTC start of the 0x0F capture; published as the pedestal IOV valid_from (0 = muon_calib default).
  std::int64_t valid_from_utc_ns{0};
};

struct BaselineExtractResult {
  bool ok{false};
  std::string error{};
  std::string out_csv{};
  std::string out_meta{};
  std::string sha256{};
  bool pedestal_iov_published{false};
  std::uint64_t frames_processed{0};
  std::uint32_t channels_fitted{0};
  double median_mean_adc{0.0};
  double median_sigma_adc{0.0};
};

struct BuildThresholdsRequest {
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
  std::vector<ChannelAddress> hot_mask_overlay{};
};

struct BuildThresholdsResult {
  bool ok{false};
  std::string error{};
  std::string out_csv{};
  std::string out_meta{};
  std::string daq_th_csv{};
  std::string sha256{};
  std::uint32_t masked_total{0};
  std::uint32_t masked_unconnected{0};
  std::uint32_t masked_emi{0};
  std::uint32_t masked_manual{0};
  bool plane_budget_ok{true};
};

struct AlignmentCalibRequest {
  std::string input_path{};
  std::string site_config_dir{};
  std::string conditions_db_dir{};
  std::string contracts_dir{};
  std::string trigger_reason{"manual_calibration"};
  bool publish_conditions{true};
};

struct AlignmentCalibResult {
  bool ok{false};
  bool shadow_canary_passed{false};
  bool published{false};
  std::uint64_t geometry_epoch_id{1U};
  std::string blob_sha256{};
  std::string error{};
};

class ICalibrationRunner {
 public:
  virtual ~ICalibrationRunner() = default;
  virtual BaselineExtractResult ExtractBaseline(const BaselineExtractRequest& req) = 0;
  virtual BuildThresholdsResult BuildThresholds(const BuildThresholdsRequest& req) = 0;
  virtual AlignmentCalibResult RunAlignment(const AlignmentCalibRequest& /*req*/) {
    AlignmentCalibResult res{};
    res.ok = true;
    res.shadow_canary_passed = true;
    res.published = false;
    res.geometry_epoch_id = 1U;
    return res;
  }
};

// Concrete Muon::Backbone RPC/StateBus + subprocess factory functions (implemented in backbone_domain_clients.cc).
std::unique_ptr<IDaqServiceClient> MakeBackboneDaqServiceClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms = 3000,
    std::string state_endpoint = {});
std::unique_ptr<IDqmServiceClient> MakeBackboneDqmServiceClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms = 2000,
    std::string state_endpoint = {});
std::unique_ptr<IContextServiceClient> MakeBackboneContextServiceClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms = 2000,
    std::string state_endpoint = {},
    std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client = nullptr);
std::unique_ptr<ILvDomainClient> MakeBackboneLvDomainClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms = 2000,
    std::string service_name = "lv",
    std::string state_endpoint = {},
    std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client = nullptr);
std::unique_ptr<IHvDomainClient> MakeBackboneHvDomainClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms = 2000,
    std::string service_name = "hv",
    std::string state_endpoint = {},
    std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client = nullptr);
std::unique_ptr<IGasDomainClient> MakeBackboneGasDomainClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms = 2000,
    std::string service_name = "gas",
    std::string state_endpoint = {},
    std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client = nullptr);
std::unique_ptr<IEnvDomainClient> MakeBackboneEnvDomainClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms = 2000,
    std::string service_name = "env/internal",
    std::string state_endpoint = {},
    std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client = nullptr);
std::unique_ptr<IVibrationDomainClient> MakeBackboneVibrationDomainClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms = 2000,
    std::string service_name = "vibration/internal",
    std::string state_endpoint = {},
    std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client = nullptr);
std::unique_ptr<IPoseDomainClient> MakeBackbonePoseDomainClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms = 2000,
    std::string service_name = "pose",
    std::string state_endpoint = {},
    std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client = nullptr);
std::unique_ptr<ICalibrationRunner> MakeSubprocessCalibrationRunner(std::string calib_binary_path);

}  // namespace muon::instrument
