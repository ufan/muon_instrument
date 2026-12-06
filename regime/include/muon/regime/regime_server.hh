#ifndef MUON_REGIME_REGIME_SERVER_HH_
#define MUON_REGIME_REGIME_SERVER_HH_

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "muon/regime/regime_types.hh"

namespace muon::regime {

struct RegimeCloudEvent {
  std::uint64_t seq{0};
  std::string id;
  std::string source;
  std::string type;
  std::string severity{"ok"};
  std::string message;
  std::string data_json;
};

struct IngestResult {
  bool ok{true};
  int status_code{200};
  std::string error_code;
  std::string detail;
  std::size_t ingested_count{0};
  std::size_t live_count{0};
  std::size_t backfill_count{0};
  std::size_t reconciled_intervals{0};
  ContextState state{};
};

struct BackfillQueryResult {
  std::uint64_t since_id{0};
  std::uint64_t next_id{0};
  std::vector<PendingBackfillItem> items;
};

struct RegimeServerConfig {
  std::string bind_host{"127.0.0.1"};
  std::uint16_t bind_port{8083};
  std::string instance_id{"muon-regime-01"};
  // Optional Bearer / X-Muon-Auth-Token required for mutating POST routes (P1-8).
  std::string auth_token{};
};

struct RegimeServerCallbacks {
  std::function<RegimeStatusSnapshot()> get_status;
  std::function<IngestResult(const std::vector<SignalObservation>&)> ingest_observations;
  std::function<BackfillQueryResult(std::uint64_t since_id, std::size_t limit)> get_backfill;
  std::function<std::string()> get_openmetrics;
};

class IRegimeServer {
 public:
  virtual ~IRegimeServer() = default;

  virtual bool Start(std::string& error_out) = 0;
  virtual void Stop() = 0;
  virtual std::uint16_t bound_port() const noexcept = 0;
  virtual void PublishEvent(const RegimeCloudEvent& event) = 0;
};

std::unique_ptr<IRegimeServer> MakeLibhvRegimeServer(RegimeServerConfig config,
                                                     RegimeServerCallbacks callbacks);

}  // namespace muon::regime

#endif  // MUON_REGIME_REGIME_SERVER_HH_
