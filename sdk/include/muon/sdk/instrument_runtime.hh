#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "muon/sdk/client_session.hh"

namespace muon::backbone {
class BackboneContext;
}  // namespace muon::backbone

namespace muon::sdk {

struct InstrumentRuntimeConfig {
  std::string station_id{"lab-desktop-bench"};
  std::string config_dir{};
  std::string conditions_dir{};
  std::string daq_output_dir{};
  std::string deployment_profile{};
  std::string pipeline_config_path{};
  std::string topology_toml{};
  std::string site_config_dir{};
  std::string detector_model{"shentie"};

  /// Raw frame source mode: `"synthetic_cosmic"` | `"file_replay"` | `"external_push"` | `"fx3_usb"`.
  /// When `replay_file_path` is non-empty and `frame_source_mode` is default, `"file_replay"` is used.
  std::string frame_source_mode{"synthetic_cosmic"};
  std::string replay_file_path{};
  double synthetic_rate_hz{30.0};
  double replay_speedup{1.0};
  bool replay_loop{true};

  /// Optional in-process HvController (`Muon::Domains` over `SimModbusBus` or serial/TCP `hv_bus_uri`).
  bool enable_hv_controller{true};
  std::string hv_bus_uri{};
  std::uint8_t hv_unit_id{2U};
  double bench_hv_limit_v{1000.0};

  /// Chamber geometry parameters exposed to the Lab Desktop 1-page setup drawer.
  std::uint32_t plane_count{6U};
  std::vector<double> plane_z_mm{0.0, 18.0, 160.0, 180.0, 322.0, 340.0};
  double active_area_mm{409.6};
  double strip_pitch_mm{1.6};

  std::uint32_t pipeline_workers{1U};
  std::uint32_t telemetry_period_ms{100U};
};

/// Daemon-free, single-process `inproc://` Host Instrument Runtime SDK (`ADR-022` §2, §6, §8.1).
/// Powers `muon-desktop` Case 2 (direct-host loose testbench), strategic OEM hardware-integration
/// partners (`PushWireFx3`), native Qt6/C++ presenters (`CreateClientSession`), and developer bench
/// tools with zero open TCP/UDS ports.
class InstrumentRuntime {
 public:
  explicit InstrumentRuntime(InstrumentRuntimeConfig config = {});
  ~InstrumentRuntime();

  InstrumentRuntime(const InstrumentRuntime&) = delete;
  InstrumentRuntime& operator=(const InstrumentRuntime&) = delete;

  [[nodiscard]] bool Start(std::string& error_out);
  [[nodiscard]] bool Start();
  void Stop() noexcept;

  [[nodiscard]] bool is_running() const noexcept;
  [[nodiscard]] bool is_run_active() const noexcept;
  [[nodiscard]] const InstrumentRuntimeConfig& config() const noexcept;
  [[nodiscard]] std::string last_error() const;

  [[nodiscard]] bool StartRun(std::string_view run_id = {},
                              std::string_view mode = "cosmic",
                              std::string* error_out = nullptr);
  [[nodiscard]] bool StopRun(std::string* error_out = nullptr);
  [[nodiscard]] bool RunPedestal(std::uint32_t duration_ms = 400U,
                                 std::string* error_out = nullptr);

  [[nodiscard]] bool SetHv(std::string_view channel_id,
                           double setpoint_v,
                           bool enable,
                           std::string* error_out = nullptr);
  [[nodiscard]] bool RampAllHvOff(std::string* error_out = nullptr);

  /// Directly pushes raw `WireFx3` acquisition frame bytes into the `inproc://` DataPublisher
  /// feeding `OnlinePipeApp` (`MuonCore`). Usable by OEM USB3/PCIe/FPGA hardware integrations.
  [[nodiscard]] bool PushWireFx3(const void* data,
                                 std::size_t size_bytes,
                                 std::uint64_t timestamp_ns = 0ULL,
                                 std::string* error_out = nullptr);

  /// Synchronously notifies the embedded `OnlinePipeApp` of a new stream/replay epoch identifier
  /// so `TriggerEventBuilder` flushes open triggers and resets per-run trigger deduplication.
  void AdvanceOnlineRunEpoch(std::string_view wire_run_id);

  /// Window-close safety interlock: returns `false` while an acquisition run is active or any HV
  /// channel exceeds `50.0 V` magnitude.
  [[nodiscard]] bool CanCloseSafely(SafetyCloseCheck* detail_out = nullptr) const;

  /// Returns a consolidated JSON snapshot (runtime state, safety close guard, DAQ counters,
  /// HV channels, and `MuonCore` `PipelineMetricsSnapshot`).
  [[nodiscard]] std::string GetStatusJson() const;

  /// Invokes any hosted in-process Backbone RPC (`"station"`, `"daq"`, `"hv"`, `"pipeline"`,
  /// `"config"`, or full `muon.v1.*Service`) using dynamic Protobuf JSON transcoding.
  [[nodiscard]] bool CallRpcJson(std::string_view service,
                                 std::string_view method,
                                 std::string_view request_json,
                                 std::string& response_json_out,
                                 std::string* error_out = nullptr);

  /// Creates a transport-agnostic `IClientSession` attached directly over `inproc://` to this
  /// `InstrumentRuntime` for zero-JSON binary Protobuf push subscriptions, GUI event-loop wakeup
  /// marshaling (`SetWakeupNotifier` + `DrainPendingCallbacks`), and `CallRpcProto`/`CallRpcJson`.
  [[nodiscard]] std::unique_ptr<IClientSession> CreateClientSession();

  /// Direct `inproc://` Backbone handles for zero-overhead native C++ subscribers.
  [[nodiscard]] muon::backbone::BackboneContext* backbone_context() noexcept;
  [[nodiscard]] const std::string& rpc_endpoint() const noexcept;
  [[nodiscard]] const std::string& state_endpoint() const noexcept;
  [[nodiscard]] const std::string& pipe_rpc_endpoint() const noexcept;
  [[nodiscard]] const std::string& pipe_state_endpoint() const noexcept;
  [[nodiscard]] const std::string& slab_endpoint() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::sdk
