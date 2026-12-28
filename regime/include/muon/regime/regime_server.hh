#ifndef MUON_REGIME_REGIME_SERVER_HH_
#define MUON_REGIME_REGIME_SERVER_HH_

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/regime/regime_types.hh"
#include "muon/v1/regime.pb.h"

namespace muon::regime {

struct RegimeServerConfig {
  std::string rpc_endpoint{"ipc:///tmp/muon_regime_rpc.ipc"};
  std::string state_endpoint{"ipc:///tmp/muon_regime_state.ipc"};
  std::string instance_id{"muon-regime-01"};

  // Shared Backbone objects for consolidated in-process hosting (inproc:// / shared IPC).
  muon::backbone::BackboneContext* shared_context{nullptr};
  muon::backbone::ControlServer* shared_rpc_endpoint{nullptr};
  muon::backbone::StatePublisher* shared_state_pub{nullptr};
};

struct RegimeServerCallbacks {
  std::function<RegimeStatusSnapshot()> get_status;
  std::function<IngestResult(const std::vector<SignalObservation>&)> ingest_observations;
  std::function<IngestResult(
      const std::vector<SignalObservation>&, bool replay_mode, std::uint64_t reference_utc_ns)>
      ingest_observations_with_mode;
  std::function<BackfillQueryResult(std::uint64_t since_id, std::size_t limit)> get_backfill;
  std::function<BackfillWindowResult(
      std::uint64_t start_utc_ns, std::uint64_t end_utc_ns, std::size_t limit)>
      query_backfill;
  std::function<std::string()> get_openmetrics;
};

[[nodiscard]] muon::v1::RegimeStatus RegimeSnapshotToProto(const RegimeStatusSnapshot& snap);

std::unique_ptr<IRegimeServer> MakeBackboneRegimeServer(RegimeServerConfig config,
                                                        RegimeServerCallbacks callbacks);

}  // namespace muon::regime

#endif  // MUON_REGIME_REGIME_SERVER_HH_
