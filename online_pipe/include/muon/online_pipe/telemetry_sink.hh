#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/online_pipe/slab_source.hh"
#include "muon/pipeline/node_metrics.hh"
#include "muon/pipeline/pipeline_compiler.hh"
#include "muon/qc/qc_engine.hh"
#include "muon/v1/telemetry.pb.h"

namespace muon::online_pipe {

/// Bridges MuonCore pipeline NodeMetrics & DepotStats into Backbone StatePublisher
/// ("pipeline/metrics" as muon::v1::PipelineMetricsSnapshot) and optional CSV/JSON export.
class BackboneTelemetrySink final : public muon::pipeline::ITelemetrySink {
 public:
  BackboneTelemetrySink(muon::backbone::StatePublisher* state_pub,
                        std::string pipeline_name,
                        std::string run_id,
                        std::string metrics_out_path = {});
  ~BackboneTelemetrySink() override;

  BackboneTelemetrySink(const BackboneTelemetrySink&) = delete;
  BackboneTelemetrySink& operator=(const BackboneTelemetrySink&) = delete;

  void OnStageMetrics(const muon::pipeline::StageMetricsSnapshot& snap) override;
  void OnTapFrame(std::string_view stage_id, const muon::edm::FrameLease& lease) override;

  [[nodiscard]] muon::v1::PipelineMetricsSnapshot BuildSnapshot(
      const muon::pipeline::CompiledPipeline& pipe) const;

  void PublishSnapshot(const muon::pipeline::CompiledPipeline& pipe);

  [[nodiscard]] bool Flush(const muon::pipeline::CompiledPipeline* pipe,
                           std::string& error_out);

  void SetRunId(std::string run_id);
  void SetGeometryEpochId(std::uint64_t geometry_epoch_id);
  void ResetQcAndWindows(const std::string& new_run_id = {});
  void SetLayerCount(std::size_t n_layers);
  void SetQcEngine(std::shared_ptr<muon::qc::QcEngine> qc_engine);
  void SetSlabStatsCallback(std::function<SlabSourceStats()> cb);
  void AddCleanTracks(std::uint64_t count) noexcept;
  void AddSixPlaneTracks(std::uint64_t count) noexcept;
  void AddWorkingPointTracks(std::uint64_t tier1_tight,
                             std::uint64_t tier2_mva,
                             std::uint64_t tier2_guarded) noexcept;
  void AddLayerClusters(std::uint64_t l0, std::uint64_t l1, std::uint64_t l2) noexcept;
  void AddLayerClustersVec(const std::vector<std::uint64_t>& counts);
  void SetActiveRecordings(std::uint32_t count) noexcept;
  void SetTapFrameHook(
      std::function<void(std::string_view stage_id, const muon::edm::FrameLease& lease)> cb);

  [[nodiscard]] std::uint64_t snapshots_published() const noexcept;
  [[nodiscard]] std::uint64_t clean_tracks_count() const noexcept;
  [[nodiscard]] std::uint32_t active_recordings() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::online_pipe
