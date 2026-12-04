#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "muon/instrument/campaign_config.hh"
#include "muon/instrument/campaign_state_machine.hh"

namespace muon::instrument {

// Pure C++17 transport-agnostic DTO interfaces for domain services (ADR-015, ADR-017).
// Zero HTTP, libhv, or gRPC types appear in this header.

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
};

struct DaqRunManifestDto {
  bool ok{false};
  std::string error{};
  std::string run_id{};
  std::string run_dir{};
  std::string campaign_id{};
  std::string run_type{};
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

  virtual DaqCommandResultDto Connect(const std::string& lease_id) = 0;
  virtual DaqCommandResultDto Configure(const DaqConfigureParams& params,
                                        const std::string& lease_id) = 0;
  virtual DaqCommandResultDto Start(const std::string& lease_id) = 0;
  virtual DaqCommandResultDto Stop(const std::string& lease_id) = 0;
  virtual DaqCommandResultDto Abort(const std::string& lease_id) = 0;
  virtual DaqCommandResultDto Reset(const std::string& lease_id) = 0;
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
  std::string regime_source{"self"};
  std::uint64_t frames{0};
  std::uint64_t valid_frames{0};
  std::uint64_t triggers{0};
  std::uint64_t crc_errors{0};
  std::uint64_t dropped_chunks{0};
  double trigger_rate_1s_hz{0.0};
  double trigger_rate_10s_hz{0.0};
  std::uint64_t coherent_burst_count{0};
  std::vector<DqmHotStripDto> hot_strips{};
};

class IDqmServiceClient {
 public:
  virtual ~IDqmServiceClient() = default;
  virtual DqmStatusDto GetStatus() = 0;
};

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
};

struct BaselineExtractResult {
  bool ok{false};
  std::string error{};
  std::string out_csv{};
  std::string out_meta{};
  std::string sha256{};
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

class ICalibrationRunner {
 public:
  virtual ~ICalibrationRunner() = default;
  virtual BaselineExtractResult ExtractBaseline(const BaselineExtractRequest& req) = 0;
  virtual BuildThresholdsResult BuildThresholds(const BuildThresholdsRequest& req) = 0;
};

// Concrete edge HTTP/1.1 + subprocess factory functions (implemented in http_domain_clients.cc).
std::unique_ptr<IDaqServiceClient> MakeHttpDaqServiceClient(std::string base_url,
                                                            int connect_timeout_ms = 3000,
                                                            int read_timeout_ms = 10000);
std::unique_ptr<IDqmServiceClient> MakeHttpDqmServiceClient(std::string base_url,
                                                            int connect_timeout_ms = 3000,
                                                            int read_timeout_ms = 5000);
std::unique_ptr<ICalibrationRunner> MakeSubprocessCalibrationRunner(std::string calib_binary_path);

}  // namespace muon::instrument
