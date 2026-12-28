#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/pipeline/data_endpoint.hh"
#include "muon/qc/qc_engine.hh"

namespace muon::online_pipe {

/// Instantiates a core file sink (.edm / .mcap / .jsonl) using explicit format or extension.
[[nodiscard]] std::shared_ptr<muon::pipeline::IDataSink> MakePipelineFileSink(
    const std::string& path,
    const std::string& format,
    const std::string& run_id,
    const std::vector<std::string>& keep_cols);

struct TrackRotationPolicy {
  std::uint64_t max_segment_bytes{0ULL};
  std::uint32_t max_segment_seconds{0U};
  std::uint32_t max_retained_segments{0U};
};

/// Terminal IDataSink publishing completed frames on Backbone StatePublisher ("pipeline/tracks")
/// and optionally delegating to a deterministic offline sink (.jsonl / .edm / .mcap) for parity.
class BackboneTrackSink final : public muon::pipeline::IDataSink {
 public:
  BackboneTrackSink(muon::backbone::StatePublisher* state_pub,
                    std::string stage_id,
                    std::string run_id,
                    std::string tracks_out_path = {},
                    std::vector<std::string> keep_cols = {},
                    std::string format_hint = {});
  ~BackboneTrackSink() override;

  BackboneTrackSink(const BackboneTrackSink&) = delete;
  BackboneTrackSink& operator=(const BackboneTrackSink&) = delete;

  void SetRunId(std::string run_id);
  void SetRotationPolicy(TrackRotationPolicy policy);
  void SetPublishMinIntervalMs(std::uint32_t interval_ms) noexcept;
  void SetDualCategoryPublishing(bool enable) noexcept;
  void SetExpectedLayers(std::size_t n_layers) noexcept;
  void SetQcEngine(std::shared_ptr<muon::qc::QcEngine> qc_engine);
  void SetCleanTrackCallback(std::function<void(std::uint64_t)> cb);
  void SetSixPlaneTrackCallback(std::function<void(std::uint64_t)> cb);
  void SetWorkingPointTrackCallback(
      std::function<void(std::uint64_t tier1_tight,
                         std::uint64_t tier2_mva,
                         std::uint64_t tier2_guarded)> cb);
  void SetLayerClusterCallback(
      std::function<void(std::uint64_t, std::uint64_t, std::uint64_t)> cb);
  void SetLayerClusterVecCallback(std::function<void(const std::vector<std::uint64_t>&)> cb);

  [[nodiscard]] std::string_view Name() const noexcept override { return "BackboneTrackSink"; }
  [[nodiscard]] bool Open(const muon::edm::BatchSchema& schema,
                          std::string& error_out) override;
  [[nodiscard]] bool Consume(const muon::edm::BatchFrame& frame,
                             std::string& error_out) override;
  [[nodiscard]] bool Close(std::string& error_out) override;

  [[nodiscard]] std::uint64_t frames_consumed() const noexcept;
  [[nodiscard]] std::uint64_t published_count() const noexcept;
  [[nodiscard]] std::uint64_t published_tight_count() const noexcept;
  [[nodiscard]] std::uint64_t published_mva_count() const noexcept;
  [[nodiscard]] std::uint64_t clean_tracks_count() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::online_pipe
