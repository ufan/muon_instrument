#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/pipeline/data_endpoint.hh"

namespace muon::online {

/// Terminal IDataSink publishing completed frames on Backbone StatePublisher ("pipeline/tracks")
/// and optionally delegating to a deterministic offline sink (.jsonl / .edm / .mcap) for parity.
class BackboneTrackSink final : public muon::pipeline::IDataSink {
 public:
  BackboneTrackSink(muon::bb::StatePublisher* state_pub,
                    std::string stage_id,
                    std::string run_id,
                    std::string tracks_out_path = {},
                    std::vector<std::string> keep_cols = {});
  ~BackboneTrackSink() override;

  BackboneTrackSink(const BackboneTrackSink&) = delete;
  BackboneTrackSink& operator=(const BackboneTrackSink&) = delete;

  [[nodiscard]] std::string_view Name() const noexcept override { return "BackboneTrackSink"; }
  [[nodiscard]] bool Open(const muon::edm::BatchSchema& schema,
                          std::string& error_out) override;
  [[nodiscard]] bool Consume(const muon::edm::BatchFrame& frame,
                             std::string& error_out) override;
  [[nodiscard]] bool Close(std::string& error_out) override;

  [[nodiscard]] std::uint64_t frames_consumed() const noexcept;
  [[nodiscard]] std::uint64_t published_count() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::online
