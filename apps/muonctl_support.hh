#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <nlohmann/json.hpp>

#include "muon/backbone/backbone.hh"
#include "muon/instrument/station_topology.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/telemetry.pb.h"

namespace muon::instrument::cli {

/// Expands leading "ipc://%t" ("ipc://%t/..." or "ipc://%t") with $XDG_RUNTIME_DIR
/// or "/run/user/<geteuid()>". Leaves all other URIs untouched.
[[nodiscard]] std::string ExpandRuntimeDirUri(std::string uri);

/// Returns true if an ipc:// endpoint's underlying socket file exists on disk, or if
/// the endpoint uses a non-ipc transport (inproc://, tcp://).
[[nodiscard]] bool IsEndpointLikelyReachable(std::string_view uri);

struct MuonctlEndpointOverrides {
  std::string explicit_topology_path{};

  bool has_station_rpc{false};
  std::string station_rpc{};

  bool has_rpc_override{false};
  std::string rpc_override{};

  bool has_station_state{false};
  std::string station_state{};

  bool has_state_sub_override{false};
  std::string state_sub_override{};

  bool has_daq_rpc{false};
  std::string daq_rpc{};

  bool has_pipe_rpc{false};
  std::string pipe_rpc{};

  bool has_pipe_state{false};
  std::string pipe_state{};

  bool has_regime_rpc{false};
  std::string regime_rpc{};

  bool has_replay_rpc{false};
  std::string replay_rpc{};
};

struct MuonctlResolvedTopology {
  bool topology_loaded{false};
  std::string topology_path{};
  muon::instrument::StationTopology topology{};

  std::string station_rpc{"ipc:///tmp/muon-station.control.ipc"};
  std::string station_state{"ipc:///tmp/muon-station.state.ipc"};
  std::string daq_rpc{"ipc:///tmp/muon-daq.control.ipc"};
  std::string daq_state{"ipc:///tmp/muon-daq.state.ipc"};
  std::string pipe_rpc{"ipc:///tmp/muon-pipe.control.ipc"};
  std::string pipe_state{"ipc:///tmp/muon-pipe.state.ipc"};
  std::string regime_rpc{"ipc:///tmp/muon-station.control.ipc"};
  std::string replay_rpc{"ipc:///tmp/muon-daq-replay.control.ipc"};
  std::string replay_state{"ipc:///tmp/muon-daq-replay.state.ipc"};

  bool global_rpc_override_active{false};
  std::string global_rpc_override{};
  bool global_state_override_active{false};
  std::string global_state_override{};

  std::vector<std::string> all_state_endpoints{};
  std::unordered_map<std::string, std::string> service_rpc_map{};

  [[nodiscard]] std::string RpcForService(std::string_view service_name,
                                          std::string_view subcommand_override = {}) const;

  [[nodiscard]] std::vector<std::string> StateEndpointsForTap() const;
  [[nodiscard]] std::vector<std::string> StateEndpointsForWatch() const;
};

/// Discovers default station_topology.toml path:
/// MUON_STATION_TOPOLOGY -> ./station_topology.toml -> /etc/muon/station_topology.toml.
[[nodiscard]] std::string DiscoverDefaultTopologyPath();

/// Resolves Backbone RPC and StateBus endpoints from --topology / auto-discovery + CLI overrides.
[[nodiscard]] bool ResolveMuonctlEndpoints(const MuonctlEndpointOverrides& overrides,
                                           MuonctlResolvedTopology& out,
                                           std::string& error_out);

struct DiscoveredRpcMethod {
  std::string name{};
  std::string input_type{};
  std::string output_type{};
};

struct DiscoveredRpcService {
  std::string full_name{};
  std::string short_name{};
  std::vector<std::string> aliases{};
  std::vector<DiscoveredRpcMethod> methods{};
};

/// Dynamic schema-driven Backbone RPC catalog & invoker backed by DescriptorPool +
/// DynamicMessageFactory + JsonStringToMessage / MessageToJsonString.
class DynamicRpcCatalog {
 public:
  DynamicRpcCatalog();
  ~DynamicRpcCatalog();

  DynamicRpcCatalog(const DynamicRpcCatalog&) = delete;
  DynamicRpcCatalog& operator=(const DynamicRpcCatalog&) = delete;

  [[nodiscard]] bool LoadDefaultOrPath(const std::string& explicit_path, std::string& error_out);
  [[nodiscard]] bool LoadFromPath(const std::string& file_or_dir, std::string& error_out);

  [[nodiscard]] bool is_loaded() const noexcept;
  [[nodiscard]] const std::string& loaded_source() const noexcept;
  [[nodiscard]] const std::vector<DiscoveredRpcService>& services() const noexcept;

  [[nodiscard]] nlohmann::json ServicesToJson() const;
  [[nodiscard]] std::string FormatServicesTable() const;

  [[nodiscard]] bool InvokeRpc(muon::backbone::BackboneContext& ctx,
                               const MuonctlResolvedTopology& topo,
                               std::string_view service_name,
                               std::string_view method_name,
                               std::string_view json_request_body,
                               std::string_view rpc_endpoint_override,
                               int timeout_ms,
                               std::string& reply_json_out,
                               muon::backbone::ControlStatus& rpc_status_out) const;

  [[nodiscard]] bool DecodeStateTopicToJson(std::string_view topic,
                                            std::string_view payload,
                                            nlohmann::json& json_out) const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

struct ReflectedActionEntry {
  std::string service{};
  std::string short_service{};
  std::string method{};
  std::string verb{};
  std::string required_role{};
  std::vector<std::string> allowed_authorities{};
  std::vector<std::string> guard_ids{};
  std::string confirmation_level{};
  bool audit{false};
  bool safety_exempt{false};
  std::string summary{};
};

/// Reflects compiled `(muon.v1.action)` MethodOptions directly from
/// `google::protobuf::DescriptorPool::generated_pool()` across all `muon.v1.*` services.
[[nodiscard]] std::vector<ReflectedActionEntry> ReflectCompiledActionCatalog(
    std::string_view service_filter = {});

[[nodiscard]] nlohmann::json ActionCatalogToJson(
    const std::vector<ReflectedActionEntry>& entries);

[[nodiscard]] std::string FormatActionCatalogTable(
    const std::vector<ReflectedActionEntry>& entries);

/// Patches `<stage>.<key>=<val>` assignments into a pipeline topology TOML string using `toml++`,
/// supporting both `[[stages]]` array entries (`id`/`name` == `<stage>`) with `[params]` subtable,
/// `[stages.<stage>.params]` tables, and `tuning.<key>` (`[pipeline.tuning]`).
[[nodiscard]] bool PatchPipelineTopologyToml(std::string_view raw_topology_toml,
                                             const std::vector<std::string>& assignments,
                                             std::string& patched_toml_out,
                                             std::string& error_out);

/// Populates a QcReportSnapshot with the 9 canonical Muon::Qc telescope checks in
/// INCONCLUSIVE_LOW_STATS state when a fresh pipeline has not yet evaluated events.
[[nodiscard]] muon::v1::QcReportSnapshot SynthesizeDefaultNineCheckQcReport(
    std::string_view run_id = {});

/// Queries PipelineService/GetStatus over ControlBus, falling back to StateBus LVC
/// ("state/pipeline/metrics") when ControlBus is unavailable.
[[nodiscard]] bool QueryPipelineMetricsOrLvc(muon::backbone::BackboneContext& ctx,
                                             const MuonctlResolvedTopology& topo,
                                             int timeout_ms,
                                             muon::v1::PipelineMetricsSnapshot& snapshot_out,
                                             std::string& source_out,
                                             std::string& error_out);

[[nodiscard]] nlohmann::json QcReportToJson(const muon::v1::QcReportSnapshot& qc,
                                            std::string_view pipeline_name = {},
                                            std::string_view source = {});

[[nodiscard]] std::string FormatQcReportHuman(const muon::v1::QcReportSnapshot& qc,
                                              std::string_view pipeline_name = {},
                                              std::string_view source = {});

[[nodiscard]] nlohmann::json TapSampleToJson(const muon::v1::PipelineTapSample& sample);

[[nodiscard]] std::string FormatTapSampleHuman(const muon::v1::PipelineTapSample& sample,
                                               bool ascii_only = false);

/// Mutual-exclusion pre-check: returns false with conflict_reason_out if Live DAQ is currently
/// active (DAQ_STATE_RUNNING on muon_daqd) so Replay cannot contend with live hardware readout.
[[nodiscard]] bool CheckLiveDaqInactiveForReplay(muon::backbone::BackboneContext& ctx,
                                                 const MuonctlResolvedTopology& topo,
                                                 int timeout_ms,
                                                 std::string& conflict_reason_out);

/// Reverse mutual-exclusion check: returns false with conflict_reason_out if ReplayService or
/// ScenarioReplayService is currently playing/running.
[[nodiscard]] bool CheckReplayInactiveForLiveDaq(muon::backbone::BackboneContext& ctx,
                                                 const MuonctlResolvedTopology& topo,
                                                 int timeout_ms,
                                                 std::string& conflict_reason_out);

}  // namespace muon::instrument::cli
