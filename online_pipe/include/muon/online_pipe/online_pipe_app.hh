#pragma once

#include <atomic>
#include <csignal>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/pipeline/pipeline_compiler.hh"
#include "muon/v1/telemetry.pb.h"

namespace muon::online_pipe {

struct OnlinePipeConfig {
  std::string config_path{};
  /// Optional inline pipeline topology TOML (used when non-empty instead of reading config_path).
  std::string topology_toml{};
  /// Optional base directory for resolving relative paths in topology_toml.
  std::string topology_base_dir{};
  std::vector<std::string> plugins{};
  std::string detector{};
  std::string site_config_dir{};
  std::string conditions_db_dir{};
  bool allow_replay_conditions_mode{false};
  std::string replay_condition_set{};
  std::string replay_eval_mode{};
  std::vector<std::string> replay_overlay_db_paths{};
  std::string qc_profile{"field_target"};
  std::string qc_configs_dir{};
  std::string pedestal_csv{};
  std::string gain_csv{};
  std::string aux_input_csv{};
  std::string run_id{};
  std::string metrics_mode{};
  std::uint32_t workers{0};
  std::uint32_t telemetry_period_ms{200};

  /// Optional external BackboneContext for single-process `inproc://` embedding (e.g. muon-desktop).
  /// When non-null, OnlinePipeApp attaches all endpoints/subscribers to `*shared_context` and
  /// never shuts it down on Stop().
  muon::backbone::BackboneContext* shared_context{nullptr};
  /// ZMQ I/O thread count used only when `shared_context == nullptr`.
  int backbone_io_threads{2};

  std::string slab_endpoint{"ipc:///tmp/muon-daq.data.ipc"};
  muon::backbone::DataTransportPattern pattern{muon::backbone::DataTransportPattern::PubSub};
  int rcvhwm{2048};
  std::size_t max_slab_queue_mb{64U};
  bool stop_on_eos{false};

  std::string state_pub_endpoint{"ipc:///tmp/muon-pipe.state.ipc"};
  std::string rpc_endpoint{"ipc:///tmp/muon-pipe.control.ipc"};
  std::string replay_rpc_endpoint{};
  std::string replay_state_endpoint{};
  std::string daq_state_endpoint{};

  std::string tracks_out_path{};
  std::vector<std::string> tracks_out_cols{};
  std::uint64_t tracks_max_segment_bytes{0ULL};
  std::uint32_t tracks_max_segment_seconds{0U};
  std::uint32_t tracks_max_retained_segments{0U};
  bool transform_spacepoints{false};
  std::string metrics_out_path{};
  double tap_default_max_hz{30.0};
  double tap_max_mbps{0.0};
  bool quiet{false};
  std::string log_file{};
  std::string log_level{"INFO"};
};

/// Registers all MuonCore built-in EDM columns and processing stages cleanly.
void RegisterOnlinePipeStages();

/// Populates stage catalog entries from StageRegistry (built-ins + loaded .so plugins).
void PopulateStageCatalog(
    google::protobuf::RepeatedPtrField<muon::v1::StageCatalogEntryProto>* out);

/// Extracts resolved TopologyNodeProto and TopologyEdgeProto lists from a CompiledPipeline.
void ExtractCompiledTopologyGraph(
    const muon::pipeline::CompiledPipeline& pipe,
    google::protobuf::RepeatedPtrField<muon::v1::TopologyNodeProto>* nodes_out,
    google::protobuf::RepeatedPtrField<muon::v1::TopologyEdgeProto>* edges_out);

/// Builds a complete PipelineTopologySnapshot (nodes, edges, catalog, raw TOML, active run state).
void BuildPipelineTopologySnapshot(const muon::pipeline::CompiledPipeline& pipe,
                                   std::string_view raw_topology_toml,
                                   bool active_run,
                                   std::string_view active_mode,
                                   muon::v1::PipelineTopologySnapshot& out);

/// Dry-run parses and validates a TOML topology via PipelineCompiler without mutating active state.
/// Optionally returns the compiled pipeline in `compiled_out` when `valid == true`.
bool ValidatePipelineTopologyToml(
    std::string_view topology_toml,
    const OnlinePipeConfig& app_cfg,
    const std::string& base_dir,
    muon::v1::ValidateTopologyResponse& out,
    std::unique_ptr<muon::pipeline::CompiledPipeline>* compiled_out = nullptr);

/// In-process RAII controller for the streaming Muon::Backbone + MuonCore online pipeline.
/// Supports standalone owned BackboneContext (`ipc://` / `tcp://`) as well as single-process
/// desktop/station embedding over `OnlinePipeConfig::shared_context` (`inproc://`).
class OnlinePipeApp {
 public:
  explicit OnlinePipeApp(OnlinePipeConfig config = {});
  ~OnlinePipeApp();

  OnlinePipeApp(const OnlinePipeApp&) = delete;
  OnlinePipeApp& operator=(const OnlinePipeApp&) = delete;

  /// Optional external signal flag polled by the background telemetry worker (for CLI SIGINT/SIGTERM).
  void SetExternalStopFlag(const std::atomic<std::sig_atomic_t>* external_stop_flag) noexcept;

  /// Compiles the initial pipeline generation, binds StatePublisher + PipelineService RPC endpoints,
  /// waits for BackboneSlabSource::Open() readiness, and runs the pipeline on a managed worker thread.
  [[nodiscard]] bool Start(std::string& error_out);
  [[nodiscard]] bool Start();

  /// Requests graceful pipeline drain/stop and joins internal worker threads.
  /// Never shuts down `OnlinePipeConfig::shared_context` when externally provided.
  void Stop() noexcept;

  /// Blocks until the pipeline terminates (e.g. on `--stop-on-eos`, `PipelineService/Stop`, or `Stop()`),
  /// tears down internal resources, and returns 0 on clean exit or 1 on error.
  [[nodiscard]] int Wait(std::string& error_out);
  [[nodiscard]] int Wait();

  [[nodiscard]] bool is_running() const noexcept;
  [[nodiscard]] const OnlinePipeConfig& config() const noexcept;
  [[nodiscard]] const std::string& rpc_endpoint() const noexcept;
  [[nodiscard]] const std::string& state_pub_endpoint() const noexcept;
  [[nodiscard]] const std::string& slab_endpoint() const noexcept;
  [[nodiscard]] std::string last_error() const;

  /// Direct in-process inspection & control helpers mirroring `muon.v1.PipelineService` RPCs.
  void NotifyActiveRunContext(std::string_view run_id, bool is_baseline_mode);
  [[nodiscard]] bool GetStatusSnapshot(muon::v1::PipelineMetricsSnapshot& out) const;
  [[nodiscard]] bool GetTopologySnapshot(muon::v1::PipelineTopologySnapshot& out) const;
  bool ReloadTopology(std::string_view topology_toml,
                      bool persist_to_active_path,
                      muon::v1::ReloadTopologyResponse& out);
  bool ConfigureTap(const muon::v1::ConfigureTapRequest& req,
                    muon::v1::CommandResponse& out);
  bool ResetQc(const muon::v1::ResetQcRequest& req,
               muon::v1::CommandResponse& out);
  [[nodiscard]] muon::v1::RecordStageStatus RecordStage(const muon::v1::RecordStageRequest& req);
  [[nodiscard]] muon::v1::GetRecordingsResponse GetRecordings() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

/// Executes the online pipeline until EOS (--stop-on-eos) or external stop callback/RPC.
[[nodiscard]] int RunOnlinePipeApp(const OnlinePipeConfig& cfg,
                                   const std::atomic<std::sig_atomic_t>* external_stop_flag,
                                   std::string& error_out);

}  // namespace muon::online_pipe
