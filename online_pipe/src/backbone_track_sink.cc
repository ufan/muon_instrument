#include "muon/online_pipe/track_sink.hh"

#include <atomic>
#include <filesystem>

#include "muon/io/data_sinks.hh"
#include "muon/io/edm_io.hh"
#include "muon/io/mcap_io.hh"
#include "muon/online_pipe/frame_proto.hh"

namespace muon::online {

namespace {

std::shared_ptr<muon::pipeline::IDataSink> MakeFileSink(
    const std::string& path,
    const std::string& run_id,
    const std::vector<std::string>& keep_cols) {
  if (path.empty()) {
    return nullptr;
  }
  const std::string ext = std::filesystem::path(path).extension().string();
  if (ext == ".edm") {
    return std::make_shared<muon::io::EdmBinarySink>(path, keep_cols);
  }
  if (ext == ".mcap") {
    return std::make_shared<muon::io::McapFileSink>(path, run_id);
  }
  return std::make_shared<muon::io::JsonlSummarySink>(path, false);
}

}  // namespace

struct BackboneTrackSink::Impl {
  muon::bb::StatePublisher* state_pub{nullptr};
  std::string stage_id;
  std::string run_id;
  std::shared_ptr<muon::pipeline::IDataSink> file_sink;
  const muon::edm::BatchSchema* schema{nullptr};
  std::atomic<std::uint64_t> frames_consumed{0};
  std::atomic<std::uint64_t> published_count{0};

  Impl(muon::bb::StatePublisher* pub,
       std::string sid,
       std::string rid,
       std::string out_path,
       std::vector<std::string> keep_cols)
      : state_pub(pub),
        stage_id(sid.empty() ? std::string("site_transform") : std::move(sid)),
        run_id(std::move(rid)),
        file_sink(MakeFileSink(out_path, run_id, keep_cols)) {}
};

BackboneTrackSink::BackboneTrackSink(muon::bb::StatePublisher* state_pub,
                                     std::string stage_id,
                                     std::string run_id,
                                     std::string tracks_out_path,
                                     std::vector<std::string> keep_cols)
    : impl_(std::make_unique<Impl>(state_pub,
                                   std::move(stage_id),
                                   std::move(run_id),
                                   std::move(tracks_out_path),
                                   std::move(keep_cols))) {}

BackboneTrackSink::~BackboneTrackSink() = default;

bool BackboneTrackSink::Open(const muon::edm::BatchSchema& schema, std::string& error_out) {
  impl_->schema = &schema;
  if (impl_->file_sink && !impl_->file_sink->Open(schema, error_out)) {
    return false;
  }
  return true;
}

bool BackboneTrackSink::Consume(const muon::edm::BatchFrame& frame, std::string& error_out) {
  const std::uint64_t idx = impl_->frames_consumed.fetch_add(1U, std::memory_order_relaxed) + 1U;
  if (impl_->file_sink && !impl_->file_sink->Consume(frame, error_out)) {
    return false;
  }
  if (impl_->state_pub != nullptr && impl_->state_pub->is_running() && impl_->schema != nullptr) {
    muon::v1::PipelineTapSample msg;
    PopulateTapSampleFromFrame(
        frame, *impl_->schema, impl_->stage_id, impl_->run_id, idx, msg, 128U);
    if (impl_->state_pub->publish_proto(kTopicPipelineTracks, msg)) {
      impl_->published_count.fetch_add(1U, std::memory_order_relaxed);
    }
  }
  return true;
}

bool BackboneTrackSink::Close(std::string& error_out) {
  if (impl_->file_sink) {
    return impl_->file_sink->Close(error_out);
  }
  return true;
}

std::uint64_t BackboneTrackSink::frames_consumed() const noexcept {
  return impl_->frames_consumed.load(std::memory_order_relaxed);
}

std::uint64_t BackboneTrackSink::published_count() const noexcept {
  return impl_->published_count.load(std::memory_order_relaxed);
}

}  // namespace muon::online
