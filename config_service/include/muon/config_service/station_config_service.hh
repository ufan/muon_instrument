#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/v1/instrument.pb.h"

namespace muon::config_service {

struct StationConfigServiceOptions {
  /// Primary station configuration directory managing `station_topology.toml`,
  /// `device_map.toml`, optional `gateway.toml`, `approved_profiles.json`, and `.revisions/`.
  std::string config_dir{};

  /// Optional explicit file overrides when individual files live outside `config_dir`.
  std::string topology_path{};
  std::string device_map_path{};
  std::string gateway_path{};

  /// Fallback station identifier when no TOML file defines `machine_id` yet.
  std::string default_station_id{"muon-station-01"};

  /// Live safety interlock callback (`daq_active || max_hv_abs_v > 50.0` blocks hardware/bus/recon
  /// mutations unless `force_safe_only` mutates strictly safe UI metadata).
  std::function<muon::v1::ConfigSafetyLock()> safety_lock_callback{};

  /// Optional custom pipeline TOML dry-run compiler hook (`kind == "pipeline"` in
  /// `PublishApprovedProfile`). When unset and built with `MuonCore`, uses `PipelineCompiler`.
  std::function<bool(std::string_view content_toml, std::string& error_out)>
      pipeline_validator_callback{};

  /// Conditions store directory containing v3 `conditions.db` (defaults to `<config_dir>/conditions`).
  std::string conditions_dir{};

  /// Optional callback returning live ConditionsStatusSummary from station runtime.
  std::function<muon::v1::ConditionsStatusSummary()> conditions_status_callback{};

  /// Optional callback invoked after StationConfigService mutates conditions.db (e.g. Day-0 genesis).
  std::function<void()> on_conditions_mutated_callback{};

  /// Invoked after atomic Apply/Rollback changes T2 deployment_profile or active_recipe
  /// (when safety lock is idle).
  std::function<void(const std::string& deployment_profile,
                     const std::string& active_recipe,
                     const std::string& author)>
      profile_applied_callback{};

  /// Invoked after PublishApprovedProfile persists an approved profile entry (`recipe`,
  /// `deployment_profile`, `pipeline`, `qc`, etc.).
  std::function<void(const muon::v1::ApprovedProfileEntry& entry)>
      profile_published_callback{};
};

/// Thread-safe, atomic, revisioned implementation of `muon.v1.ConfigService` (`ADR-022` §4).
class StationConfigService {
 public:
  explicit StationConfigService(StationConfigServiceOptions options = {});
  ~StationConfigService();

  StationConfigService(const StationConfigService&) = delete;
  StationConfigService& operator=(const StationConfigService&) = delete;

  [[nodiscard]] const std::string& config_dir() const noexcept;

  void SetSafetyLockCallback(std::function<muon::v1::ConfigSafetyLock()> cb);
  void SetProfileAppliedCallback(
      std::function<void(const std::string&, const std::string&, const std::string&)> cb);
  void SetProfilePublishedCallback(
      std::function<void(const muon::v1::ApprovedProfileEntry&)> cb);
  [[nodiscard]] std::vector<muon::v1::ApprovedProfileEntry> ListApprovedProfiles() const;

  void GetStationConfig(const muon::v1::GetStationConfigRequest& req,
                        muon::v1::StationConfigSnapshot& resp) const;

  void ValidateStationConfig(const muon::v1::ValidateStationConfigRequest& req,
                             muon::v1::ValidateStationConfigResponse& resp) const;

  void ApplyStationConfig(const muon::v1::ApplyStationConfigRequest& req,
                          muon::v1::ApplyStationConfigResponse& resp);

  void RollbackStationConfig(const muon::v1::RollbackStationConfigRequest& req,
                             muon::v1::ApplyStationConfigResponse& resp);

  void PublishApprovedProfile(const muon::v1::PublishApprovedProfileRequest& req,
                              muon::v1::PublishApprovedProfileResponse& resp);

  void InitConditionsGenesis(const muon::v1::InitConditionsGenesisRequest& req,
                             muon::v1::InitConditionsGenesisResponse& resp);

  void QueryConditionsSwimlanes(const muon::v1::QueryConditionsSwimlanesRequest& req,
                                muon::v1::QueryConditionsSwimlanesResponse& resp) const;

  void GetConditionPayload(const muon::v1::GetConditionPayloadRequest& req,
                           muon::v1::GetConditionPayloadResponse& resp) const;

  void DiffConditionPayloads(const muon::v1::DiffConditionPayloadsRequest& req,
                             muon::v1::DiffConditionPayloadsResponse& resp) const;

  void ExportConditionsBundle(const muon::v1::ExportConditionsBundleRequest& req,
                              muon::v1::ExportConditionsBundleResponse& resp) const;

  void SetConditionsDir(std::string dir);
  void SetConditionsStatusCallback(std::function<muon::v1::ConditionsStatusSummary()> cb);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

/// Registers `muon.v1.ConfigService` RPC handlers under both `"config"` and
/// `"muon.v1.ConfigService"` onto a `muon::backbone::ControlServer`.
void RegisterConfigServiceRpcHandlers(muon::backbone::ControlServer& endpoint,
                                      StationConfigService& service);

}  // namespace muon::config_service
