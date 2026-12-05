#ifndef MUON_TELEM_TAP_TELEM_TAP_HH_
#define MUON_TELEM_TAP_TELEM_TAP_HH_

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <variant>
#include <vector>

namespace muon::telem_tap {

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

struct DomainPollTarget {
  std::string domain;
  std::string instance_id;
  std::string base_url;
  std::string status_path{"/api/v1/status"};
};

struct TelemTapConfig {
  std::string station_id{"station-01"};

  // Optional non-blocking ZMQ_SUB tap endpoint (e.g. ipc:///tmp/raw_tap.ipc).
  std::string zmq_sub_endpoint;
  std::string zmq_subscribe_prefix;
  int zmq_rcvhwm{256};
  std::size_t max_zmq_batch_per_tick{512};

  // Optional convenience HTTP endpoints + generic domain poll list.
  std::string instrumentd_url;
  std::string dqm_url;
  std::string regimed_url;
  std::vector<DomainPollTarget> domain_targets;
  int http_timeout_ms{150};

  // Non-blocking downstream sinks (spool file and/or AF_UNIX stream socket).
  OutputFormat format{OutputFormat::kJsonl};
  std::string spool_path;
  std::size_t max_spool_bytes{16ULL * 1024ULL * 1024ULL};
  std::string unix_socket_path;
  int unix_sndbuf_bytes{0};  // 0 = OS default; >0 sets SO_SNDBUF (useful for tight bounds/tests)
};

struct TelemTapCounters {
  std::uint64_t records_emitted{0};
  std::uint64_t records_dropped_backpressure{0};
  std::uint64_t http_polls_ok{0};
  std::uint64_t http_polls_failed{0};
  std::uint64_t zmq_frames_received{0};
  std::uint64_t zmq_bytes_received{0};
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

std::string FormatInfluxLineProtocol(const TelemetryPoint& pt);
std::string FormatJsonlRecord(const TelemetryPoint& pt);

class TelemTap {
 public:
  explicit TelemTap(TelemTapConfig config);
  ~TelemTap();

  TelemTap(const TelemTap&) = delete;
  TelemTap& operator=(const TelemTap&) = delete;

  bool Start(std::string& error_out);
  void Stop();

  // Executes one non-blocking ZMQ drain + HTTP status poll cycle and emits projected points.
  void PollOnce();

  // Directly projects and emits a single TelemetryPoint to configured non-blocking sinks.
  bool EmitPoint(const TelemetryPoint& pt);

  TelemTapCounters SnapshotCounters() const noexcept;

  static std::uint64_t NowUtcNs() noexcept;
  static std::uint64_t NowMonoNs() noexcept;

 private:
  void DrainZmqSubNonBlocking(std::uint64_t now_utc_ns, std::uint64_t now_mono_ns);
  void PollHttpTargets(std::uint64_t now_utc_ns);
  bool WriteRawLineNonBlocking(const std::string& line_with_nl);
  bool WriteToSpoolLocked(const std::string& line_with_nl);
  bool WriteToUnixSocketLocked(const std::string& line_with_nl);
  bool EnsureUnixSocketConnectedLocked();

  TelemTapConfig cfg_;
  std::vector<DomainPollTarget> resolved_targets_;

  void* zmq_ctx_{nullptr};
  void* zmq_sub_{nullptr};
  std::uint64_t last_zmq_rate_mono_ns_{0};
  std::uint64_t window_zmq_frames_{0};
  std::uint64_t window_zmq_bytes_{0};

  std::mutex sink_mu_;
  int spool_fd_{-1};
  std::size_t spool_bytes_written_{0};
  int unix_fd_{-1};

  std::atomic<std::uint64_t> records_emitted_{0};
  std::atomic<std::uint64_t> records_dropped_backpressure_{0};
  std::atomic<std::uint64_t> http_polls_ok_{0};
  std::atomic<std::uint64_t> http_polls_failed_{0};
  std::atomic<std::uint64_t> zmq_frames_received_{0};
  std::atomic<std::uint64_t> zmq_bytes_received_{0};
  std::atomic<std::uint64_t> spool_rotations_{0};
};

}  // namespace muon::telem_tap

#endif  // MUON_TELEM_TAP_TELEM_TAP_HH_
