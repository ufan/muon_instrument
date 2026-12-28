#include "muon/online_pipe/track_sink.hh"

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <deque>
#include <filesystem>
#include <iomanip>
#include <mutex>
#include <sstream>

#include "muon/edm/canonical_tracks.hh"
#include "muon/edm/planar_edm.hh"
#include "muon/io/data_sinks.hh"
#include "muon/io/edm_io.hh"
#include "muon/io/mcap_io.hh"
#include "muon/online_pipe/frame_proto.hh"

namespace muon::online_pipe {

namespace {

inline constexpr double kCleanTrackRmseMm = 2.5;

std::string NormalizeFormat(std::string fmt, const std::string& path) {
  if (fmt.empty()) {
    fmt = std::filesystem::path(path).extension().string();
  }
  std::string out;
  out.reserve(fmt.size());
  for (const char ch : fmt) {
    if (ch != '.') {
      out.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
    }
  }
  return out;
}

std::string FormatTrackSegmentPath(const std::string& base_path, std::uint64_t seg_idx) {
  const std::filesystem::path p(base_path);
  std::ostringstream oss;
  oss << p.stem().string() << "_seg_" << std::setw(6) << std::setfill('0') << seg_idx
      << p.extension().string();
  return (p.parent_path() / oss.str()).string();
}

}  // namespace

std::shared_ptr<muon::pipeline::IDataSink> MakePipelineFileSink(
    const std::string& path,
    const std::string& format,
    const std::string& run_id,
    const std::vector<std::string>& keep_cols) {
  if (path.empty()) {
    return nullptr;
  }
  const std::string fmt = NormalizeFormat(format, path);
  if (fmt == "edm") {
    return std::make_shared<muon::io::EdmBinarySink>(path, keep_cols);
  }
  if (fmt == "mcap") {
    return std::make_shared<muon::io::McapFileSink>(path, run_id, keep_cols);
  }
  return std::make_shared<muon::io::JsonlSummarySink>(path, false, keep_cols);
}

struct BackboneTrackSink::Impl {
  muon::backbone::StatePublisher* state_pub{nullptr};
  std::string stage_id;
  mutable std::mutex run_mu;
  std::string run_id;
  std::string base_out_path;
  std::vector<std::string> keep_cols;
  std::string format_hint;
  TrackRotationPolicy rotation{};
  std::uint64_t next_segment_index{0ULL};
  bool existing_segments_scanned{false};
  std::string active_segment_path;
  std::chrono::steady_clock::time_point active_segment_opened_tp{};
  std::uint64_t frames_in_segment{0ULL};
  std::uint64_t approx_bytes_in_segment{0ULL};
  std::deque<std::string> closed_segments;
  std::shared_ptr<muon::pipeline::IDataSink> file_sink;
  const muon::edm::BatchSchema* schema{nullptr};
  muon::edm::SlotId clean_track_slot{muon::edm::kInvalidSlotId};
  muon::edm::SlotId cluster_slot{muon::edm::kInvalidSlotId};
  bool clean_slot_is_fused{false};
  std::size_t expected_layers{3U};
  std::shared_ptr<muon::qc::QcEngine> qc_engine{};
  std::function<void(std::uint64_t)> on_clean_tracks;
  std::function<void(std::uint64_t)> on_six_plane_tracks;
  std::function<void(std::uint64_t, std::uint64_t, std::uint64_t)> on_working_point_tracks;
  std::function<void(std::uint64_t, std::uint64_t, std::uint64_t)> on_layer_clusters;
  std::function<void(const std::vector<std::uint64_t>&)> on_layer_clusters_vec;
  std::atomic<std::uint64_t> frames_consumed{0};
  std::atomic<std::uint64_t> published_count{0};
  std::atomic<std::uint64_t> published_tight_count{0};
  std::atomic<std::uint64_t> published_mva_count{0};
  std::atomic<std::uint64_t> clean_tracks{0};
  std::atomic<std::uint32_t> min_publish_interval_ms{0};
  std::atomic<bool> publish_dual_categories{false};
  std::chrono::steady_clock::time_point last_pub_tp{
      std::chrono::steady_clock::time_point::min()};

  Impl(muon::backbone::StatePublisher* pub,
       std::string sid,
       std::string rid,
       std::string out_path,
       std::vector<std::string> kcols,
       std::string fmt_hint)
      : state_pub(pub),
        stage_id(sid.empty() ? std::string("site_transform") : std::move(sid)),
        run_id(std::move(rid)),
        base_out_path(std::move(out_path)),
        keep_cols(std::move(kcols)),
        format_hint(std::move(fmt_hint)) {}

  bool IsSegmented() const noexcept {
    return !base_out_path.empty() &&
           (rotation.max_segment_bytes > 0ULL || rotation.max_segment_seconds > 0U ||
            rotation.max_retained_segments > 0U);
  }

  void EvictClosedSegments() {
    if (rotation.max_retained_segments == 0U) {
      return;
    }
    while (closed_segments.size() > rotation.max_retained_segments) {
      const std::string oldest = std::move(closed_segments.front());
      closed_segments.pop_front();
      if (!oldest.empty() && oldest != active_segment_path) {
        std::error_code ec;
        (void)std::filesystem::remove(oldest, ec);
      }
    }
  }

  void DiscoverExistingSegmentsOnce() {
    if (existing_segments_scanned || !IsSegmented()) {
      return;
    }
    existing_segments_scanned = true;
    const std::filesystem::path p(base_out_path);
    const std::filesystem::path dir = p.has_parent_path() ? p.parent_path() : std::filesystem::path(".");
    const std::string prefix = p.stem().string() + "_seg_";
    const std::string suffix = p.extension().string();
    std::vector<std::pair<std::uint64_t, std::string>> found;
    std::error_code ec;
    if (!std::filesystem::is_directory(dir, ec)) {
      return;
    }
    for (const auto& entry : std::filesystem::directory_iterator(dir, ec)) {
      if (!entry.is_regular_file(ec)) continue;
      const std::string fname = entry.path().filename().string();
      if (fname.size() <= prefix.size() + suffix.size()) continue;
      if (fname.compare(0U, prefix.size(), prefix) != 0) continue;
      if (!suffix.empty() &&
          fname.compare(fname.size() - suffix.size(), suffix.size(), suffix) != 0) {
        continue;
      }
      const std::string digits =
          fname.substr(prefix.size(), fname.size() - prefix.size() - suffix.size());
      if (digits.empty() || !std::all_of(digits.begin(), digits.end(), [](unsigned char c) {
            return std::isdigit(c) != 0;
          })) {
        continue;
      }
      std::uint64_t idx = 0ULL;
      try {
        idx = std::stoull(digits);
      } catch (...) {
        continue;
      }
      found.emplace_back(idx, entry.path().string());
    }
    if (found.empty()) {
      return;
    }
    std::sort(found.begin(), found.end(),
              [](const auto& a, const auto& b) { return a.first < b.first; });
    for (auto& [idx, path] : found) {
      closed_segments.push_back(std::move(path));
      if (idx >= next_segment_index) {
        next_segment_index = idx + 1ULL;
      }
    }
    EvictClosedSegments();
  }

  bool OpenSegmentSink(const muon::edm::BatchSchema& sc, std::string& error_out) {
    if (base_out_path.empty()) {
      return true;
    }
    DiscoverExistingSegmentsOnce();
    std::string rid_copy;
    {
      std::lock_guard<std::mutex> lk(run_mu);
      rid_copy = run_id;
    }
    active_segment_path = IsSegmented() ? FormatTrackSegmentPath(base_out_path, next_segment_index++)
                                        : base_out_path;
    file_sink = MakePipelineFileSink(active_segment_path, format_hint, rid_copy, keep_cols);
    if (!file_sink) {
      return true;
    }
    if (!file_sink->Open(sc, error_out)) {
      file_sink.reset();
      return false;
    }
    active_segment_opened_tp = std::chrono::steady_clock::now();
    frames_in_segment = 0ULL;
    approx_bytes_in_segment = 0ULL;
    return true;
  }

  bool MaybeRotateSegment(std::string& error_out) {
    if (!IsSegmented() || !file_sink || schema == nullptr) {
      return true;
    }
    bool should_rotate = false;
    if (rotation.max_segment_seconds > 0U) {
      const auto elapsed_s = std::chrono::duration_cast<std::chrono::seconds>(
                                 std::chrono::steady_clock::now() - active_segment_opened_tp)
                                 .count();
      if (elapsed_s >= static_cast<long long>(rotation.max_segment_seconds)) {
        should_rotate = true;
      }
    }
    if (!should_rotate && rotation.max_segment_bytes > 0ULL) {
      std::uint64_t observed_bytes = approx_bytes_in_segment;
      const bool check_disk =
          (rotation.max_segment_bytes < 1024ULL * 1024ULL) || ((frames_in_segment % 8ULL) == 0ULL);
      if (check_disk) {
        std::error_code ec;
        const auto sz = std::filesystem::file_size(active_segment_path, ec);
        if (!ec && sz > observed_bytes) {
          observed_bytes = sz;
        }
      }
      if (observed_bytes >= rotation.max_segment_bytes) {
        should_rotate = true;
      }
    }
    if (!should_rotate) {
      return true;
    }
    if (!file_sink->Close(error_out)) {
      return false;
    }
    file_sink.reset();
    if (!active_segment_path.empty()) {
      closed_segments.push_back(active_segment_path);
      active_segment_path.clear();
    }
    EvictClosedSegments();
    return OpenSegmentSink(*schema, error_out);
  }
};

BackboneTrackSink::BackboneTrackSink(muon::backbone::StatePublisher* state_pub,
                                     std::string stage_id,
                                     std::string run_id,
                                     std::string tracks_out_path,
                                     std::vector<std::string> keep_cols,
                                     std::string format_hint)
    : impl_(std::make_unique<Impl>(state_pub,
                                   std::move(stage_id),
                                   std::move(run_id),
                                   std::move(tracks_out_path),
                                   std::move(keep_cols),
                                   std::move(format_hint))) {}

BackboneTrackSink::~BackboneTrackSink() = default;

void BackboneTrackSink::SetRunId(std::string run_id) {
  if (run_id.empty()) return;
  std::lock_guard<std::mutex> lk(impl_->run_mu);
  impl_->run_id = std::move(run_id);
}

void BackboneTrackSink::SetRotationPolicy(TrackRotationPolicy policy) {
  impl_->rotation = policy;
}

void BackboneTrackSink::SetPublishMinIntervalMs(std::uint32_t interval_ms) noexcept {
  impl_->min_publish_interval_ms.store(interval_ms, std::memory_order_relaxed);
}

void BackboneTrackSink::SetDualCategoryPublishing(bool enable) noexcept {
  impl_->publish_dual_categories.store(enable, std::memory_order_relaxed);
}

void BackboneTrackSink::SetCleanTrackCallback(std::function<void(std::uint64_t)> cb) {
  impl_->on_clean_tracks = std::move(cb);
}

void BackboneTrackSink::SetSixPlaneTrackCallback(std::function<void(std::uint64_t)> cb) {
  impl_->on_six_plane_tracks = std::move(cb);
}

void BackboneTrackSink::SetWorkingPointTrackCallback(
    std::function<void(std::uint64_t, std::uint64_t, std::uint64_t)> cb) {
  impl_->on_working_point_tracks = std::move(cb);
}

void BackboneTrackSink::SetExpectedLayers(std::size_t n_layers) noexcept {
  impl_->expected_layers = std::max<std::size_t>(1U, n_layers);
}

void BackboneTrackSink::SetQcEngine(std::shared_ptr<muon::qc::QcEngine> qc_engine) {
  impl_->qc_engine = std::move(qc_engine);
}

void BackboneTrackSink::SetLayerClusterCallback(
    std::function<void(std::uint64_t, std::uint64_t, std::uint64_t)> cb) {
  impl_->on_layer_clusters = std::move(cb);
}

void BackboneTrackSink::SetLayerClusterVecCallback(
    std::function<void(const std::vector<std::uint64_t>&)> cb) {
  impl_->on_layer_clusters_vec = std::move(cb);
}

bool BackboneTrackSink::Open(const muon::edm::BatchSchema& schema, std::string& error_out) {
  impl_->schema = &schema;
  impl_->clean_track_slot = muon::edm::kInvalidSlotId;
  impl_->cluster_slot = muon::edm::kInvalidSlotId;
  impl_->clean_slot_is_fused = false;
  for (const auto& sp : schema.specs()) {
    if (sp.type_name == muon::edm::Track::kTypeName) {
      if (sp.tag == "tracks" || impl_->clean_track_slot == muon::edm::kInvalidSlotId) {
        impl_->clean_track_slot = sp.slot;
        impl_->clean_slot_is_fused = false;
      }
    } else if (sp.type_name == muon::edm::Cluster1D::kTypeName) {
      if (sp.tag == "event.clusters" || sp.tag == "clusters" ||
          impl_->cluster_slot == muon::edm::kInvalidSlotId) {
        impl_->cluster_slot = sp.slot;
      }
    } else if (sp.type_name == muon::edm::FusedEvent::kTypeName &&
               impl_->clean_track_slot == muon::edm::kInvalidSlotId) {
      impl_->clean_track_slot = sp.slot;
      impl_->clean_slot_is_fused = true;
    }
  }
  if (!impl_->OpenSegmentSink(schema, error_out)) {
    return false;
  }
  return true;
}

bool BackboneTrackSink::Consume(const muon::edm::BatchFrame& frame, std::string& error_out) {
  const std::uint64_t idx = impl_->frames_consumed.fetch_add(1U, std::memory_order_relaxed) + 1U;
  if (impl_->file_sink) {
    if (!impl_->file_sink->Consume(frame, error_out)) {
      return false;
    }
    ++impl_->frames_in_segment;
    // Lower-bound serialized frame size so rotation triggers promptly even while
    // underlying std::ofstream / MCAP sinks buffer in userspace.
    impl_->approx_bytes_in_segment += 256ULL;
    if (!impl_->MaybeRotateSegment(error_out)) {
      return false;
    }
  }
  if (impl_->qc_engine) {
    impl_->qc_engine->Observe(frame);
  }
  if (impl_->cluster_slot != muon::edm::kInvalidSlotId &&
      frame.SlotWritten(impl_->cluster_slot) &&
      (impl_->on_layer_clusters_vec || impl_->on_layer_clusters)) {
    const auto& cl_col = frame.ConstColumn<muon::edm::Cluster1D>(impl_->cluster_slot);
    std::vector<std::uint64_t> lc(impl_->expected_layers, 0ULL);
    bool any = false;
    for (const auto& c : cl_col.rows()) {
      if (c.layer >= 0 && static_cast<std::size_t>(c.layer) < lc.size()) {
        ++lc[static_cast<std::size_t>(c.layer)];
        any = true;
      }
    }
    if (any) {
      if (impl_->on_layer_clusters_vec) {
        impl_->on_layer_clusters_vec(lc);
      } else if (impl_->on_layer_clusters) {
        impl_->on_layer_clusters(lc.size() > 0 ? lc[0] : 0ULL,
                                 lc.size() > 1 ? lc[1] : 0ULL,
                                 lc.size() > 2 ? lc[2] : 0ULL);
      }
    }
  }
  bool has_tracks_in_frame = false;
  if (impl_->clean_track_slot != muon::edm::kInvalidSlotId &&
      frame.SlotWritten(impl_->clean_track_slot)) {
    std::uint64_t clean = 0ULL;
    std::uint64_t six_p = 0ULL;
    std::uint64_t t1_tight = 0ULL;
    std::uint64_t t2_mva = 0ULL;
    std::uint64_t t2_guarded = 0ULL;
    if (!impl_->clean_slot_is_fused) {
      const auto& col = frame.ConstColumn<muon::edm::Track>(impl_->clean_track_slot);
      has_tracks_in_frame = !col.rows().empty();
      for (const auto& tr : col.rows()) {
        if (std::hypot(tr.rmse_x_mm, tr.rmse_y_mm) <= kCleanTrackRmseMm) {
          ++clean;
        }
        if (tr.n_layers_x >= impl_->expected_layers && tr.n_layers_y >= impl_->expected_layers) {
          ++six_p;
        }
        if (muon::edm::TrackPassesTier1Tight(tr.quality_flags)) {
          ++t1_tight;
        }
        if (muon::edm::TrackPassesTier2Mva(tr.quality_flags)) {
          ++t2_mva;
        }
        if (muon::edm::TrackPassesGuardedMva(tr.quality_flags)) {
          ++t2_guarded;
        }
      }
    } else {
      const auto& col = frame.ConstColumn<muon::edm::FusedEvent>(impl_->clean_track_slot);
      has_tracks_in_frame = !col.rows().empty();
      for (const auto& fe : col.rows()) {
        if (fe.rmse_mm <= kCleanTrackRmseMm) {
          ++clean;
        }
        ++t1_tight;
      }
    }
    if (clean > 0ULL) {
      impl_->clean_tracks.fetch_add(clean, std::memory_order_relaxed);
      if (impl_->on_clean_tracks) {
        impl_->on_clean_tracks(clean);
      }
    }
    if (six_p > 0ULL && impl_->on_six_plane_tracks) {
      impl_->on_six_plane_tracks(six_p);
    }
    if ((t1_tight > 0ULL || t2_mva > 0ULL || t2_guarded > 0ULL) &&
        impl_->on_working_point_tracks) {
      impl_->on_working_point_tracks(t1_tight, t2_mva, t2_guarded);
    }
  }
  if (impl_->state_pub != nullptr && impl_->state_pub->is_running() && impl_->schema != nullptr) {
    const std::uint32_t min_ivl =
        impl_->min_publish_interval_ms.load(std::memory_order_relaxed);
    const auto now = std::chrono::steady_clock::now();
    std::string rid_copy;
    bool should_publish = false;
    {
      std::lock_guard<std::mutex> lk(impl_->run_mu);
      if (min_ivl == 0U || impl_->last_pub_tp == std::chrono::steady_clock::time_point::min()) {
        should_publish = true;
      } else {
        const auto elapsed_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(now - impl_->last_pub_tp).count();
        const std::uint32_t track_gate_ms = std::min<std::uint32_t>(min_ivl, 100U);
        if (elapsed_ms >= static_cast<long long>(min_ivl) ||
            (has_tracks_in_frame && elapsed_ms >= static_cast<long long>(track_gate_ms))) {
          should_publish = true;
        }
      }
      if (should_publish) {
        impl_->last_pub_tp = now;
        rid_copy = impl_->run_id;
      }
    }
    if (should_publish) {
      muon::v1::PipelineTapSample msg;
      PopulateTapSampleFromFrame(
          frame, *impl_->schema, impl_->stage_id, rid_copy, idx, msg, 32U);
      if (impl_->state_pub->publish_proto(kTopicPipelineTracks, msg)) {
        impl_->published_count.fetch_add(1U, std::memory_order_relaxed);
      }
      if (impl_->publish_dual_categories.load(std::memory_order_relaxed)) {
        muon::v1::PipelineTapSample msg_tight;
        FilterTapSampleTracksByWorkingPoint(msg, /*tier2_mva_category=*/false, msg_tight);
        if (impl_->state_pub->publish_proto(kTopicPipelineTracksTight, msg_tight)) {
          impl_->published_tight_count.fetch_add(1U, std::memory_order_relaxed);
        }
        muon::v1::PipelineTapSample msg_mva;
        FilterTapSampleTracksByWorkingPoint(msg, /*tier2_mva_category=*/true, msg_mva);
        if (impl_->state_pub->publish_proto(kTopicPipelineTracksMva, msg_mva)) {
          impl_->published_mva_count.fetch_add(1U, std::memory_order_relaxed);
        }
      }
    }
  }
  return true;
}

bool BackboneTrackSink::Close(std::string& error_out) {
  if (impl_->file_sink) {
    const bool ok = impl_->file_sink->Close(error_out);
    impl_->file_sink.reset();
    if (impl_->IsSegmented() && !impl_->active_segment_path.empty()) {
      impl_->closed_segments.push_back(impl_->active_segment_path);
      impl_->active_segment_path.clear();
      impl_->EvictClosedSegments();
    }
    return ok;
  }
  return true;
}

std::uint64_t BackboneTrackSink::frames_consumed() const noexcept {
  return impl_->frames_consumed.load(std::memory_order_relaxed);
}

std::uint64_t BackboneTrackSink::clean_tracks_count() const noexcept {
  return impl_->clean_tracks.load(std::memory_order_relaxed);
}

std::uint64_t BackboneTrackSink::published_count() const noexcept {
  return impl_->published_count.load(std::memory_order_relaxed);
}

std::uint64_t BackboneTrackSink::published_tight_count() const noexcept {
  return impl_->published_tight_count.load(std::memory_order_relaxed);
}

std::uint64_t BackboneTrackSink::published_mva_count() const noexcept {
  return impl_->published_mva_count.load(std::memory_order_relaxed);
}

}  // namespace muon::online_pipe
