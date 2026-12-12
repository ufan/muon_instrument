#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace muon::sdk {

/// Window-close / teardown safety interlock status (`ADR-022` §2, §8.1).
struct SafetyCloseCheck {
  bool can_close_safely{true};
  bool run_active{false};
  bool hv_energized{false};
  double max_hv_abs_v{0.0};
  std::string reason{};
};

/// Zero-JSON binary Protobuf StateBus push frame delivered through `IClientSession` (`ADR-022` §8.1).
struct RawTopicSample {
  std::string topic;
  std::string proto_type;
  std::vector<std::uint8_t> proto_bytes;
  std::uint64_t received_utc_ms{0};
};

using TopicCallback = std::function<void(const RawTopicSample&)>;

/// Edge-triggered wakeup callback fired from a background I/O thread whenever newly queued
/// `deliver_on_drain` push samples arrive, allowing a Qt6 `QObject` (`Qt::QueuedConnection` /
/// `QSocketNotifier`) or native GUI event loop to schedule `DrainPendingCallbacks()` on the
/// main UI thread with zero widget thread races.
using WakeupNotifier = std::function<void()>;

/// Transport-agnostic C++17 client session seam (`ADR-022` §8.1) unifying:
/// - Case-2 in-process `InstrumentRuntime::CreateClientSession()` (`inproc://`, zero ports),
/// - Case-1 / Multi-Station / `WorkbenchReplayService` `CreateBackboneClientSession()` (`ipc://` / `tcp://`),
/// - Future WAN HTTP/WS `Gateway` session adapters via `RegisterGatewayClientSessionFactory()`.
class IClientSession {
 public:
  virtual ~IClientSession() = default;

  virtual bool Start(std::string& error_out) = 0;
  virtual void Stop() noexcept = 0;

  virtual void SetWakeupNotifier(WakeupNotifier on_wakeup) = 0;
  virtual std::uint64_t Subscribe(std::string_view topic_prefix,
                                  TopicCallback cb,
                                  bool deliver_on_drain = true) = 0;
  virtual void Unsubscribe(std::uint64_t sub_id) = 0;
  virtual std::size_t DrainPendingCallbacks(std::size_t max_items = 256) = 0;

  virtual bool CallRpcProto(std::string_view service,
                            std::string_view method,
                            const void* req_bytes,
                            std::size_t req_size,
                            std::vector<std::uint8_t>& resp_bytes_out,
                            std::string* error_out = nullptr) = 0;
  virtual bool CallRpcJson(std::string_view service,
                           std::string_view method,
                           std::string_view req_json,
                           std::string& resp_json_out,
                           std::string* error_out = nullptr) = 0;
  virtual bool CanCloseSafely(SafetyCloseCheck* detail_out = nullptr) const = 0;
};

/// ZMQ Backbone (`ipc://` / `tcp://`) endpoint configuration for `CreateBackboneClientSession()`
/// targeting a live `muon_stationd` + `muon_online_pipe` + `muon_daqd` station or
/// workstation `muon_workbench_replayd`.
struct RemoteSessionEndpoints {
  std::string station_id{"remote-station"};

  /// Default / primary station Backbone RPC endpoint (`ipc://` or `tcp://`).
  std::string rpc_endpoint{};
  /// Optional separate DAQ Backbone RPC endpoint (falls back to `rpc_endpoint` when empty).
  std::string daq_rpc_endpoint{};
  /// Optional separate OnlinePipe (`PipelineService`) RPC endpoint (falls back to `rpc_endpoint`).
  std::string pipe_rpc_endpoint{};
  /// Optional separate `WorkbenchReplayService` RPC endpoint (falls back to `rpc_endpoint`).
  std::string replay_rpc_endpoint{};
  /// Optional separate `TelemetryHistoryService` RPC endpoint (falls back to `rpc_endpoint`).
  std::string history_rpc_endpoint{};
  /// Optional explicit per-service RPC endpoint overrides (`(service_name_or_alias, endpoint)`).
  std::vector<std::pair<std::string, std::string>> service_rpc_overrides{};

  /// Primary StateBus XPUB endpoint (`ipc://` or `tcp://`).
  std::string state_endpoint{};
  /// Optional separate OnlinePipe StateBus XPUB endpoint (`pipeline/*`, `tap/*`).
  std::string pipe_state_endpoint{};
  /// Optional additional StateBus XPUB endpoints (e.g. standalone `daq`, `regimed`, or replay).
  std::vector<std::string> extra_state_endpoints{};

  std::uint32_t rpc_timeout_ms{3000U};
  std::size_t max_pending_queue{4096U};
  /// When `false` (default), detaching a remote client GUI is always permitted (`can_close_safely = true`)
  /// while still reporting observed remote `run_active` / `max_hv_abs_v` in `SafetyCloseCheck`.
  /// Set `true` if a dedicated operator console should block window close while remote run/HV is active.
  bool enforce_remote_close_guard{false};
};

/// Creates a ZMQ Backbone (`ipc://` / `tcp://`) `IClientSession` connecting to any live station
/// or `muon_workbench_replayd`.
[[nodiscard]] std::unique_ptr<IClientSession> CreateBackboneClientSession(
    const RemoteSessionEndpoints& endpoints);

/// Configuration seam for an external HTTP/WS `Gateway` `IClientSession` adapter (`ADR-019`, `ADR-022`).
/// Kept 100% free of HTTP/WebSocket dependencies inside `Muon::InstrumentSdk`.
struct GatewaySessionConfig {
  std::string base_url{};
  std::string ws_stream_url{};
  std::string bearer_token{};
  std::uint32_t rpc_timeout_ms{3000U};
  std::size_t max_pending_queue{4096U};
};

using GatewaySessionFactory =
    std::function<std::unique_ptr<IClientSession>(const GatewaySessionConfig&)>;

/// Registers an optional external HTTP/WS Gateway `IClientSession` factory (e.g. backed by
/// `Qt6::Network` / `Qt6::WebSockets` in a future workstation GUI module).
void RegisterGatewayClientSessionFactory(GatewaySessionFactory factory);

/// Instantiates a Gateway-backed `IClientSession` via the registered `GatewaySessionFactory`,
/// or returns `nullptr` (populating `error_out` when non-null) if no HTTP/WS adapter is registered.
[[nodiscard]] std::unique_ptr<IClientSession> CreateGatewayClientSession(
    const GatewaySessionConfig& config,
    std::string* error_out = nullptr);

}  // namespace muon::sdk
