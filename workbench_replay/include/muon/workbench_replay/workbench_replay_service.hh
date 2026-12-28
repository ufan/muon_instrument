#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/v1/telemetry.pb.h"

namespace muon::workbench_replay {

struct WorkbenchReplayServiceConfig {
  /// Read-only fleet backup raw archive root (e.g. `/data/muon/shentie`). Never modified.
  std::string archive_root{"/data/muon/shentie"};

  /// Additional read-only dataset directories (e.g. `testdata`, local `.dat`/`.mcap` folders).
  std::vector<std::string> extra_dataset_dirs{};

  /// Optional detector site configuration directory (`legacy/config/shentie` or standalone).
  std::string site_config_dir{};

  /// Optional live or archive conditions.db path used read-only as base for replay overlays.
  std::string conditions_db_path{};

  /// Optional default pipeline topology `.toml` path when `primary_topology_toml` is omitted.
  std::string default_topology_path{};

  /// Optional writable scratch directory for temporary standalone site geometry (never inside archive_root!).
  std::string scratch_dir{};

  /// Optional external BackboneContext & StatePublisher for publishing live `pipeline/metrics`
  /// and `workbench_replay/session` updates during replay.
  muon::backbone::BackboneContext* shared_context{nullptr};
  muon::backbone::StatePublisher* shared_state_pub{nullptr};
};

/// Workstation/server analyst replay service (`muon.v1.WorkbenchReplayService`, `ADR-022` §3).
/// Distinct from `muon-sim` (`muon_plant_replayd` + `tools/replay_feeder/`) target-board HIL simulation.
class WorkbenchReplayService {
 public:
  explicit WorkbenchReplayService(WorkbenchReplayServiceConfig config = {});
  ~WorkbenchReplayService();

  WorkbenchReplayService(const WorkbenchReplayService&) = delete;
  WorkbenchReplayService& operator=(const WorkbenchReplayService&) = delete;

  void StopAll() noexcept;

  void ListArchiveCatalog(const muon::v1::ListArchiveCatalogRequest& req,
                          muon::v1::ListArchiveCatalogResponse& resp) const;

  void StartReplaySession(const muon::v1::StartReplaySessionRequest& req,
                          muon::v1::ReplaySessionSnapshot& resp);

  void ControlReplaySession(const muon::v1::ControlReplaySessionRequest& req,
                            muon::v1::ReplaySessionSnapshot& resp);

  void GetReplaySession(const muon::v1::GetReplaySessionRequest& req,
                        muon::v1::ReplaySessionSnapshot& resp) const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

/// Registers `muon.v1.WorkbenchReplayService` handlers under both `"workbench_replay"` and
/// `"muon.v1.WorkbenchReplayService"` onto `endpoint`.
void RegisterWorkbenchReplayRpcHandlers(muon::backbone::ControlServer& endpoint,
                                        WorkbenchReplayService& service);

}  // namespace muon::workbench_replay
