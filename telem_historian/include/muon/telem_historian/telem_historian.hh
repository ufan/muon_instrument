#ifndef MUON_TELEM_HISTORIAN_TELEM_HISTORIAN_HH_
#define MUON_TELEM_HISTORIAN_TELEM_HISTORIAN_HH_

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <variant>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/v1/telemetry.pb.h"

struct sqlite3;
struct sqlite3_stmt;

namespace muon::telem_historian {

enum class OutputFormat : std::uint8_t {
  kInfluxLineProtocol = 0,
  kJsonl = 1,
  kBoth = 2,
};

using FieldValue = std::variant<std::int64_t, double, bool, std::string>;

struct TelemetryPoint {
  std::string measurement{"muon_domain"};
  std::string station_id{"station-01"};
  std::string domain{"unknown"};
  std::string instance_id{"default"};
  std::uint64_t event_time_utc_ns{0};
  std::uint64_t ingested_at_utc_ns{0};
  bool has_source_event_time{false};
  std::map<std::string, std::string> tags;
  std::map<std::string, FieldValue> fields;
};

struct TelemHistorianConfig {
  std::string station_id{"station-01"};

  // Multiple Backbone XPUB StatePublisher endpoints (DAQ, pipeline, domains, regime, coordinator).
  std::vector<std::string> state_endpoints;
  // Topic prefixes to subscribe (empty = canonical ADR-033 default set: {"state/", "event/"}).
  std::vector<std::string> state_prefixes;
  int subscriber_rcvhwm{512};
  // Optional shared BackboneContext (for inproc:// embedding).
  muon::backbone::BackboneContext* shared_context{nullptr};

  // Non-blocking downstream sinks (rotating file spool, bounded SQLite WAL spool, AF_UNIX socket).
  OutputFormat format{OutputFormat::kJsonl};
  std::string spool_path;
  std::size_t max_spool_bytes{16ULL * 1024ULL * 1024ULL};
  std::string sqlite_spool_path;
  std::size_t max_sqlite_spool_rows{100000ULL};
  std::string unix_socket_path;
  int unix_sndbuf_bytes{0};

  // Optional Backbone ControlBus endpoint serving muon.v1.TelemetryHistoryService (QueryRollups).
  std::string history_rpc_endpoint;
  muon::backbone::ControlServer* shared_rpc_endpoint{nullptr};
};

struct TelemHistorianCounters {
  std::uint64_t records_emitted{0};
  std::uint64_t records_dropped_backpressure{0};
  std::uint64_t state_messages_received{0};
  std::uint64_t state_bytes_received{0};
  std::uint64_t proto_decode_errors{0};
  std::uint64_t sqlite_rows_written{0};
  std::uint64_t sqlite_rows_evicted{0};
  std::uint64_t spool_rotations{0};
};

// Pure projection helpers strictly preserving source event_time_utc_ns when present.
bool ProjectDomainStatusJson(const std::string& station_id,
                             const std::string& domain,
                             const std::string& instance_id,
                             const std::string& raw_json,
                             std::uint64_t ingested_at_utc_ns,
                             TelemetryPoint& out,
                             std::string& error_out);

bool ProjectStateBusMessage(const std::string& station_id,
                            std::string_view topic,
                            std::string_view payload,
                            std::uint64_t ingested_at_utc_ns,
                            std::vector<TelemetryPoint>& out_points,
                            std::string& error_out);

std::string FormatInfluxLineProtocol(const TelemetryPoint& pt);
std::string FormatJsonlRecord(const TelemetryPoint& pt);

class TelemHistorian {
 public:
  explicit TelemHistorian(TelemHistorianConfig config);
  ~TelemHistorian();

  TelemHistorian(const TelemHistorian&) = delete;
  TelemHistorian& operator=(const TelemHistorian&) = delete;

  bool Start(std::string& error_out);
  void Stop();

  // Periodic maintenance hook (optional WAL checkpoint / Unix socket reconnect).
  void PollOnce();

  // Directly projects and emits a single TelemetryPoint to configured non-blocking sinks.
  bool EmitPoint(const TelemetryPoint& pt);

  // Non-blocking StateBus message ingestion hook for embedded hosts sharing a StateSubscriber.
  void IngestStateMessage(std::string_view topic, std::string_view payload);

  // Thread-safe read-only SQLite rollup query for muon.v1.TelemetryHistoryService.
  bool QueryRollups(const muon::v1::QueryRollupsRequest& req,
                    muon::v1::QueryRollupsResponse& resp,
                    std::string* error_out = nullptr) const;

  TelemHistorianCounters SnapshotCounters() const noexcept;

  static std::uint64_t NowUtcNs() noexcept;
  static std::uint64_t NowMonoNs() noexcept;

 private:
  void OnStateMessage(std::string_view topic, std::string_view payload);
  void SqliteWorkerLoop();
  void DrainAsyncSqliteQueue() const;
  bool WriteRawLineNonBlocking(const std::string& line_with_nl);
  bool WriteToSpoolLocked(const std::string& line_with_nl);
  bool WriteSingleToSqliteLocked(const TelemetryPoint& pt, const std::string& json_line);
  bool FlushSqliteLocked(bool force_exact_cap = false);
  bool WriteToUnixSocketLocked(const std::string& line_with_nl);
  bool EnsureUnixSocketConnectedLocked();
  void CloseSinksLocked() noexcept;

  struct PendingSqliteRecord {
    TelemetryPoint pt;
    std::string json_line;
  };

  TelemHistorianConfig cfg_;
  std::unique_ptr<muon::backbone::BackboneContext> owned_ctx_;
  muon::backbone::BackboneContext* ctx_{nullptr};
  std::unique_ptr<muon::backbone::ControlNodeHost> rpc_host_;
  std::vector<std::unique_ptr<muon::backbone::StateSubscriber>> subs_;
  std::atomic<bool> running_{false};

  mutable std::mutex queue_mu_;
  mutable std::condition_variable queue_cv_;
  mutable std::condition_variable flushed_cv_;
  std::vector<PendingSqliteRecord> async_sqlite_queue_;
  std::size_t max_async_queue_rows_{8192U};
  std::uint64_t enqueued_seq_{0U};
  mutable std::uint64_t flush_requested_seq_{0U};
  std::uint64_t flushed_seq_{0U};
  bool stop_sqlite_worker_{false};
  std::atomic<bool> sqlite_worker_active_{false};
  std::thread::id sqlite_worker_tid_{};
  std::thread sqlite_worker_;
  std::map<std::string, std::pair<std::string, std::uint64_t>> last_topic_event_ns_by_instance_;

  mutable std::mutex sink_mu_;
  int spool_fd_{-1};
  std::size_t spool_bytes_written_{0};
  ::sqlite3* sqlite_db_{nullptr};
  ::sqlite3_stmt* stmt_insert_spool_{nullptr};
  ::sqlite3_stmt* stmt_rollup_10s_{nullptr};
  ::sqlite3_stmt* stmt_rollup_1m_{nullptr};
  ::sqlite3_stmt* stmt_rollup_10m_{nullptr};
  std::size_t sqlite_row_count_{0};
  std::vector<PendingSqliteRecord> pending_sqlite_;
  std::chrono::steady_clock::time_point last_sqlite_flush_tp_{std::chrono::steady_clock::now()};
  std::chrono::steady_clock::time_point last_wal_checkpoint_tp_{};
  int unix_fd_{-1};

  std::atomic<std::uint64_t> records_emitted_{0};
  std::atomic<std::uint64_t> records_dropped_backpressure_{0};
  std::atomic<std::uint64_t> state_messages_received_{0};
  std::atomic<std::uint64_t> state_bytes_received_{0};
  std::atomic<std::uint64_t> proto_decode_errors_{0};
  std::atomic<std::uint64_t> sqlite_rows_written_{0};
  std::atomic<std::uint64_t> sqlite_rows_evicted_{0};
  std::atomic<std::uint64_t> spool_rotations_{0};
};

// Registers muon.v1.TelemetryHistoryService (QueryRollups) handlers onto a Backbone ControlServer.
void RegisterTelemetryHistoryRpcHandlers(muon::backbone::ControlServer& endpoint,
                                         TelemHistorian& historian);

}  // namespace muon::telem_historian

#endif  // MUON_TELEM_HISTORIAN_TELEM_HISTORIAN_HH_
