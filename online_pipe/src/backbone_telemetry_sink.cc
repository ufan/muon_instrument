#include "muon/online_pipe/telemetry_sink.hh"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <deque>
#include <fstream>
#include <mutex>
#include <unordered_map>
#include <utility>

#include <nlohmann/json.hpp>

#include "muon/edm/canonical_tracks.hh"
#include "muon/edm/planar_edm.hh"
#include "muon/io/data_sinks.hh"
#include "muon/online_pipe/frame_proto.hh"

namespace muon::online {

namespace {

double EstimateP99ExecUs(const muon::pipeline::StageMetricsSnapshot& snap) noexcept {
  return snap.PercentileExecUs(0.99);
}

}  // namespace

struct BackboneTelemetrySink::Impl {
  muon::bb::StatePublisher* state_pub{nullptr};
  std::string pipeline_name;
  std::string run_id;
  std::string metrics_out_path;
  std::chrono::steady_clock::time_point start_time{std::chrono::steady_clock::now()};

  mutable std::mutex mu;
  std::unordered_map<std::string, muon::pipeline::StageMetricsSnapshot> latest_stages;
  std::unique_ptr<muon::io::CsvMetricsSink> csv_sink;
  std::function<void(std::string_view, const muon::edm::FrameLease&)> tap_frame_hook;
  std::atomic<std::uint64_t> published_count{0};
  std::atomic<std::uint64_t> clean_tracks_count{0};
  std::atomic<std::uint64_t> six_plane_tracks_count{0};
  std::atomic<std::uint64_t> tier1_tight_tracks_count{0};
  std::atomic<std::uint64_t> tier2_mva_tracks_count{0};
  std::atomic<std::uint64_t> tier2_guarded_tracks_count{0};
  std::size_t layer_count{3U};
  std::vector<std::uint64_t> layer_clusters_count{0ULL, 0ULL, 0ULL};
  std::shared_ptr<muon::qc::QcEngine> qc_engine{};
  std::function<SlabSourceStats()> slab_stats_cb{};
  std::atomic<std::uint32_t> active_recordings{0};

  struct WindowSample {
    std::chrono::steady_clock::time_point tp;
    std::uint64_t events{0};
    std::uint64_t tracks{0};
    std::uint64_t tracks_6p{0};
    std::uint64_t bursts{0};
    std::vector<std::uint64_t> layer_clusters{};
  };
  mutable std::mutex win_mu;
  mutable std::deque<WindowSample> window_samples;

  Impl(muon::bb::StatePublisher* pub,
       std::string pname,
       std::string rid,
       std::string mout)
      : state_pub(pub),
        pipeline_name(std::move(pname)),
        run_id(std::move(rid)),
        metrics_out_path(std::move(mout)) {
    if (!metrics_out_path.empty()) {
      const std::string ext =
          metrics_out_path.size() >= 5U
              ? metrics_out_path.substr(metrics_out_path.size() - 5U)
              : std::string{};
      if (ext != ".json") {
        csv_sink = std::make_unique<muon::io::CsvMetricsSink>(metrics_out_path);
      }
    }
  }
};

BackboneTelemetrySink::BackboneTelemetrySink(muon::bb::StatePublisher* state_pub,
                                             std::string pipeline_name,
                                             std::string run_id,
                                             std::string metrics_out_path)
    : impl_(std::make_unique<Impl>(state_pub,
                                   std::move(pipeline_name),
                                   std::move(run_id),
                                   std::move(metrics_out_path))) {}

BackboneTelemetrySink::~BackboneTelemetrySink() = default;

void BackboneTelemetrySink::OnStageMetrics(const muon::pipeline::StageMetricsSnapshot& snap) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->latest_stages[snap.stage_id] = snap;
  if (impl_->csv_sink) {
    impl_->csv_sink->OnStageMetrics(snap);
  }
}

void BackboneTelemetrySink::OnTapFrame(std::string_view stage_id,
                                       const muon::edm::FrameLease& lease) {
  std::function<void(std::string_view, const muon::edm::FrameLease&)> hook;
  {
    std::lock_guard<std::mutex> lk(impl_->mu);
    if (impl_->csv_sink) {
      impl_->csv_sink->OnTapFrame(stage_id, lease);
    }
    hook = impl_->tap_frame_hook;
  }
  if (hook && lease.valid()) {
    hook(stage_id, lease);
  }
}

muon::v1::PipelineMetricsSnapshot BackboneTelemetrySink::BuildSnapshot(
    const muon::pipeline::CompiledPipeline& pipe) const {
  muon::v1::PipelineMetricsSnapshot out;
  out.set_pipeline_name(impl_->pipeline_name);
  {
    std::lock_guard<std::mutex> lk(impl_->mu);
    out.set_run_id(impl_->run_id);
  }
  FillHostTimestamp(*out.mutable_observed_at());

  const auto now = std::chrono::steady_clock::now();
  const double elapsed_s = std::max(
      1e-6, std::chrono::duration<double>(now - impl_->start_time).count());

  const auto depot = pipe.DepotStats();
  const auto stages = pipe.MetricsSnapshots();

  out.set_readout_pool_capacity(static_cast<std::uint32_t>(depot.readout_capacity));
  out.set_readout_pool_in_use(static_cast<std::uint32_t>(
      depot.readout_capacity > depot.readout_available
          ? (depot.readout_capacity - depot.readout_available)
          : depot.readout_active));
  out.set_event_pool_capacity(static_cast<std::uint32_t>(depot.event_capacity));
  out.set_event_pool_in_use(static_cast<std::uint32_t>(
      depot.event_capacity > depot.event_available
          ? (depot.event_capacity - depot.event_available)
          : depot.event_active));

  std::uint64_t fallback_frames = 0ULL;
  std::uint64_t fallback_events = 0ULL;
  std::uint64_t fallback_tracks = 0ULL;
  std::uint64_t total_coherent_bursts = 0ULL;
  std::unordered_map<std::string, std::uint64_t> frames_by_tag;
  std::unordered_map<std::string, std::uint64_t> events_by_tag;
  std::unordered_map<std::string, std::uint64_t> raw_digis_by_tag;
  std::unordered_map<std::string, std::uint64_t> tracks_by_tag;

  for (const auto& s : stages) {
    auto* ps = out.add_stages();
    ps->set_stage_id(s.stage_id);
    ps->set_stage_type(s.stage_type);
    ps->set_in_batches(s.frames_in);
    ps->set_in_rows(s.rows_in);
    ps->set_out_rows(s.rows_out);
    ps->set_avg_exec_us(
        s.frames_in > 0U
            ? (static_cast<double>(s.latency_ns_sum) / static_cast<double>(s.frames_in)) / 1000.0
            : 0.0);
    ps->set_p50_exec_us(s.p50_exec_us > 0.0 ? s.p50_exec_us : s.PercentileExecUs(0.50));
    ps->set_p95_exec_us(s.p95_exec_us > 0.0 ? s.p95_exec_us : s.PercentileExecUs(0.95));
    ps->set_p99_exec_us(EstimateP99ExecUs(s));
    ps->set_rate_hz(static_cast<double>(s.frames_in) / elapsed_s);

    auto* cg = ps->mutable_custom_gauges();
    const auto ts = pipe.TapStats(s.stage_id);
    (*cg)["errors"] = static_cast<double>(s.errors);
    (*cg)["tap_enabled"] = ts.enabled ? 1.0 : 0.0;
    (*cg)["tap_received"] = static_cast<double>(ts.received);
    (*cg)["tap_delivered"] = static_cast<double>(ts.delivered);
    (*cg)["tap_dropped"] = static_cast<double>(ts.dropped);
    for (const auto& g : s.custom_gauges) {
      (*cg)[g.name] = g.value;
      if (g.name == "coherent_burst_count" && g.value > 0.0) {
        total_coherent_bursts += static_cast<std::uint64_t>(g.value);
      }
    }
    for (const auto& hist : s.physics_hists) {
      (*cg)["hist." + hist.name + ".entries"] = static_cast<double>(hist.entries);
    }

    for (const auto& cm : s.output_columns) {
      auto* oc = ps->add_output_columns();
      oc->set_column_tag(cm.tag);
      oc->set_edm_type(cm.type_name);
      oc->set_rows(cm.rows);

      if (cm.type_name == muon::edm::Fx3FrameRef::kTypeName || cm.tag == "fx3.frames") {
        auto& cur = frames_by_tag[cm.tag];
        cur = std::max(cur, cm.rows);
      }
      if (cm.type_name == muon::edm::EventHeader::kTypeName || cm.tag == "events") {
        auto& cur = events_by_tag[cm.tag];
        cur = std::max(cur, cm.rows);
      }
      if (cm.type_name == muon::edm::RawDigi::kTypeName || cm.tag == "digis.raw") {
        auto& cur = raw_digis_by_tag[cm.tag];
        cur = std::max(cur, cm.rows);
      }
      if (cm.type_name == muon::edm::Track::kTypeName || cm.tag == "tracks") {
        auto& cur = tracks_by_tag[cm.tag];
        cur = std::max(cur, cm.rows);
      }
    }

    if (s.output_columns.empty()) {
      if (s.stage_id == "fx3_framer" || s.stage_type == "Fx3PacketFramer") {
        fallback_frames = std::max(fallback_frames, s.rows_out);
      }
      if (s.stage_id == "event_builder" || s.stage_type == "TriggerEventBuilder") {
        fallback_events = std::max(fallback_events, s.rows_out);
      }
      if (s.stage_id == "track_fitter" || s.stage_type == "LinearTrackFitter" ||
          s.stage_type == "RansacWeightedTrackFitter") {
        fallback_tracks = std::max(fallback_tracks, s.rows_out);
      }
    }
  }

  auto resolve_col_sum = [](const std::unordered_map<std::string, std::uint64_t>& by_tag,
                            const std::string& preferred_tag,
                            std::uint64_t fallback_val) -> std::uint64_t {
    if (!preferred_tag.empty()) {
      if (auto it = by_tag.find(preferred_tag); it != by_tag.end()) {
        return it->second;
      }
    }
    if (!by_tag.empty()) {
      std::uint64_t total = 0ULL;
      for (const auto& kv : by_tag) {
        total += kv.second;
      }
      return total;
    }
    return fallback_val;
  };

  const std::uint64_t total_frames = resolve_col_sum(frames_by_tag, "fx3.frames", fallback_frames);
  const std::uint64_t total_events = resolve_col_sum(events_by_tag, "events", fallback_events);
  const std::uint64_t total_raw_digis = resolve_col_sum(raw_digis_by_tag, "digis.raw", 0ULL);
  const std::uint64_t total_tracks = resolve_col_sum(tracks_by_tag, "tracks", fallback_tracks);
  const std::uint64_t clean_tracks =
      impl_->clean_tracks_count.load(std::memory_order_relaxed);
  const std::uint64_t six_p_tracks =
      impl_->six_plane_tracks_count.load(std::memory_order_relaxed);
  const std::uint64_t t1_tight_tracks =
      impl_->tier1_tight_tracks_count.load(std::memory_order_relaxed);
  const std::uint64_t t2_mva_tracks =
      impl_->tier2_mva_tracks_count.load(std::memory_order_relaxed);
  const std::uint64_t t2_guarded_tracks =
      impl_->tier2_guarded_tracks_count.load(std::memory_order_relaxed);
  std::vector<std::uint64_t> l_clusters;
  std::shared_ptr<muon::qc::QcEngine> qc_eng;
  std::function<SlabSourceStats()> slab_cb;
  {
    std::lock_guard<std::mutex> lk(impl_->mu);
    l_clusters = impl_->layer_clusters_count;
    qc_eng = impl_->qc_engine;
    slab_cb = impl_->slab_stats_cb;
  }
  if (slab_cb && out.stages_size() > 0) {
    const auto ss = slab_cb();
    auto* cg0 = out.mutable_stages(0)->mutable_custom_gauges();
    (*cg0)["slab_queue_bytes"] = static_cast<double>(ss.queued_slab_bytes);
    (*cg0)["slabs_dropped_overflow"] = static_cast<double>(ss.slabs_dropped_overflow);
    (*cg0)["bytes_dropped_overflow"] = static_cast<double>(ss.bytes_dropped_overflow);
  }

  double win_ev_hz = static_cast<double>(total_events) / elapsed_s;
  double win_tr_hz = static_cast<double>(total_tracks) / elapsed_s;
  double win_burst_hz = static_cast<double>(total_coherent_bursts) / elapsed_s;
  double win_6p_frac =
      (total_tracks > 0ULL) ? static_cast<double>(six_p_tracks) / static_cast<double>(total_tracks)
                            : 0.0;
  std::vector<double> win_layer_hz(l_clusters.size(), 0.0);
  for (std::size_t l = 0; l < l_clusters.size(); ++l) {
    win_layer_hz[l] = static_cast<double>(l_clusters[l]) / elapsed_s;
  }
  {
    std::lock_guard<std::mutex> wlk(impl_->win_mu);
    impl_->window_samples.push_back(Impl::WindowSample{
        now, total_events, total_tracks, six_p_tracks, total_coherent_bursts, l_clusters});
    while (impl_->window_samples.size() > 2U &&
           std::chrono::duration<double>(now - impl_->window_samples.front().tp).count() > 60.0) {
      impl_->window_samples.pop_front();
    }
    if (impl_->window_samples.size() >= 2U) {
      const auto& oldest = impl_->window_samples.front();
      const double dt_win = std::chrono::duration<double>(now - oldest.tp).count();
      if (dt_win >= 0.5) {
        const auto d_ev = (total_events >= oldest.events) ? (total_events - oldest.events) : 0ULL;
        const auto d_tr = (total_tracks >= oldest.tracks) ? (total_tracks - oldest.tracks) : 0ULL;
        const auto d_6p =
            (six_p_tracks >= oldest.tracks_6p) ? (six_p_tracks - oldest.tracks_6p) : 0ULL;
        const auto d_bu =
            (total_coherent_bursts >= oldest.bursts) ? (total_coherent_bursts - oldest.bursts)
                                                     : 0ULL;
        win_ev_hz = static_cast<double>(d_ev) / dt_win;
        win_tr_hz = static_cast<double>(d_tr) / dt_win;
        win_burst_hz = static_cast<double>(d_bu) / dt_win;
        if (d_tr >= 5ULL) {
          win_6p_frac = static_cast<double>(d_6p) / static_cast<double>(d_tr);
        }
        for (std::size_t l = 0; l < l_clusters.size(); ++l) {
          const std::uint64_t old_lc =
              (l < oldest.layer_clusters.size()) ? oldest.layer_clusters[l] : 0ULL;
          const auto d_lc = (l_clusters[l] >= old_lc) ? (l_clusters[l] - old_lc) : 0ULL;
          win_layer_hz[l] = static_cast<double>(d_lc) / dt_win;
        }
      }
    }
  }

  out.set_total_frames(total_frames);
  out.set_total_events(total_events);
  out.set_total_tracks(total_tracks);
  out.set_total_raw_digis(total_raw_digis);
  out.set_event_rate_hz(static_cast<double>(total_events) / elapsed_s);
  out.set_track_rate_hz(static_cast<double>(total_tracks) / elapsed_s);
  out.set_clean_track_rate_hz(static_cast<double>(clean_tracks) / elapsed_s);
  out.set_active_recordings(impl_->active_recordings.load(std::memory_order_relaxed));
  out.set_coherent_burst_rate_hz(win_burst_hz);
  out.set_window_event_rate_hz(win_ev_hz);
  out.set_window_track_rate_hz(win_tr_hz);
  out.set_six_plane_fraction(win_6p_frac);
  out.set_total_tracks_tier1_tight(t1_tight_tracks);
  out.set_total_tracks_tier2_mva(t2_mva_tracks);
  out.set_total_tracks_tier2_guarded(t2_guarded_tracks);
  out.set_tier1_tight_track_rate_hz(static_cast<double>(t1_tight_tracks) / elapsed_s);
  out.set_tier2_mva_track_rate_hz(static_cast<double>(t2_mva_tracks) / elapsed_s);
  for (double r : win_layer_hz) {
    out.add_layer_cluster_rate_hz(r);
  }

  if (qc_eng) {
    const auto rep = qc_eng->BuildReport();
    auto fill_axis = [](const muon::pipeline::HistogramAxisDto& src,
                        muon::v1::HistogramAxisSpec* dst) {
      dst->set_name(src.name);
      dst->set_unit(src.unit);
      dst->set_n_bins(src.n_bins);
      dst->set_min_val(src.min_val);
      dst->set_max_val(src.max_val);
      dst->set_circular(src.circular);
      dst->set_log_scale(src.log_scale);
    };
    for (const auto& h1 : rep.histograms_1d) {
      auto* ph = out.add_histograms_1d();
      ph->set_id(h1.id);
      fill_axis(h1.axis, ph->mutable_axis());
      ph->set_entries(h1.entries);
      ph->set_underflow(h1.underflow);
      ph->set_overflow(h1.overflow);
      for (double c : h1.counts) ph->add_counts(c);
      for (double m : h1.means) ph->add_means(m);
      for (double v : h1.variances) ph->add_variances(v);
    }
    for (const auto& h2 : rep.histograms_2d) {
      auto* ph = out.add_histograms_2d();
      ph->set_id(h2.id);
      fill_axis(h2.x_axis, ph->mutable_x_axis());
      fill_axis(h2.y_axis, ph->mutable_y_axis());
      ph->set_entries(h2.entries);
      for (double c : h2.counts) ph->add_counts(c);
      for (double m : h2.means) ph->add_means(m);
    }
    auto* lqc = out.mutable_live_qc();
    lqc->set_profile_id(rep.profile_id);
    lqc->set_run_id(out.run_id());
    lqc->set_usability_status(muon::qc::UsabilityStatusName(rep.usability_status));
    lqc->set_overall_pass(rep.overall_pass);
    lqc->set_events_evaluated(rep.events_evaluated);
    lqc->set_tracks_evaluated(rep.tracks_total);
    lqc->set_geometry_epoch_id(rep.geometry_epoch_id);
    for (const auto& f : rep.findings) {
      auto* pf = lqc->add_findings();
      pf->set_component_id(f.component_id);
      pf->set_check_id(f.check_id);
      pf->set_severity(muon::qc::QcSeverityName(f.severity));
      pf->set_observed_value(f.observed_value);
      pf->set_threshold_expr(f.threshold_expr);
      pf->set_message(f.message);
    }
  }
  return out;
}

void BackboneTelemetrySink::PublishSnapshot(const muon::pipeline::CompiledPipeline& pipe) {
  if (impl_->state_pub == nullptr || !impl_->state_pub->is_running()) {
    return;
  }
  const auto snap = BuildSnapshot(pipe);
  if (impl_->state_pub->publish_proto(kTopicPipelineMetrics, snap)) {
    impl_->published_count.fetch_add(1U, std::memory_order_relaxed);
  }
}

bool BackboneTelemetrySink::Flush(const muon::pipeline::CompiledPipeline* pipe,
                                  std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->csv_sink) {
    return impl_->csv_sink->Flush(error_out);
  }
  if (!impl_->metrics_out_path.empty() && pipe != nullptr) {
    const auto proto = BuildSnapshot(*pipe);
    nlohmann::json j = {
        {"pipeline_name", proto.pipeline_name()},
        {"run_id", proto.run_id()},
        {"total_frames", proto.total_frames()},
        {"total_events", proto.total_events()},
        {"total_raw_digis", proto.total_raw_digis()},
        {"total_tracks", proto.total_tracks()},
        {"total_tracks_tier1_tight", proto.total_tracks_tier1_tight()},
        {"total_tracks_tier2_mva", proto.total_tracks_tier2_mva()},
        {"total_tracks_tier2_guarded", proto.total_tracks_tier2_guarded()},
        {"event_rate_hz", proto.event_rate_hz()},
        {"track_rate_hz", proto.track_rate_hz()},
        {"tier1_tight_track_rate_hz", proto.tier1_tight_track_rate_hz()},
        {"tier2_mva_track_rate_hz", proto.tier2_mva_track_rate_hz()},
        {"clean_track_rate_hz", proto.clean_track_rate_hz()},
        {"active_recordings", proto.active_recordings()},
        {"stages", nlohmann::json::array()},
    };
    for (const auto& s : proto.stages()) {
      auto cols_j = nlohmann::json::array();
      for (const auto& oc : s.output_columns()) {
        cols_j.push_back({
            {"column_tag", oc.column_tag()},
            {"edm_type", oc.edm_type()},
            {"rows", oc.rows()},
        });
      }
      j["stages"].push_back({
          {"stage_id", s.stage_id()},
          {"stage_type", s.stage_type()},
          {"in_batches", s.in_batches()},
          {"in_rows", s.in_rows()},
          {"out_rows", s.out_rows()},
          {"avg_exec_us", s.avg_exec_us()},
          {"p99_exec_us", s.p99_exec_us()},
          {"rate_hz", s.rate_hz()},
          {"output_columns", std::move(cols_j)},
      });
    }
    std::ofstream ofs(impl_->metrics_out_path, std::ios::out | std::ios::trunc);
    if (!ofs.is_open()) {
      error_out = "failed to write metrics JSON '" + impl_->metrics_out_path + "'";
      return false;
    }
    ofs << j.dump(2) << "\n";
    return ofs.good();
  }
  return true;
}

void BackboneTelemetrySink::SetRunId(std::string run_id) {
  if (run_id.empty()) return;
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->run_id = std::move(run_id);
}

void BackboneTelemetrySink::AddCleanTracks(std::uint64_t count) noexcept {
  impl_->clean_tracks_count.fetch_add(count, std::memory_order_relaxed);
}

void BackboneTelemetrySink::AddSixPlaneTracks(std::uint64_t count) noexcept {
  impl_->six_plane_tracks_count.fetch_add(count, std::memory_order_relaxed);
}

void BackboneTelemetrySink::AddWorkingPointTracks(std::uint64_t tier1_tight,
                                                  std::uint64_t tier2_mva,
                                                  std::uint64_t tier2_guarded) noexcept {
  if (tier1_tight > 0ULL) {
    impl_->tier1_tight_tracks_count.fetch_add(tier1_tight, std::memory_order_relaxed);
  }
  if (tier2_mva > 0ULL) {
    impl_->tier2_mva_tracks_count.fetch_add(tier2_mva, std::memory_order_relaxed);
  }
  if (tier2_guarded > 0ULL) {
    impl_->tier2_guarded_tracks_count.fetch_add(tier2_guarded, std::memory_order_relaxed);
  }
}

void BackboneTelemetrySink::SetLayerCount(std::size_t n_layers) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->layer_count = std::max<std::size_t>(1U, n_layers);
  impl_->layer_clusters_count.assign(impl_->layer_count, 0ULL);
}

void BackboneTelemetrySink::SetQcEngine(std::shared_ptr<muon::qc::QcEngine> qc_engine) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->qc_engine = std::move(qc_engine);
}

void BackboneTelemetrySink::SetSlabStatsCallback(std::function<SlabSourceStats()> cb) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->slab_stats_cb = std::move(cb);
}

void BackboneTelemetrySink::AddLayerClusters(std::uint64_t l0,
                                             std::uint64_t l1,
                                             std::uint64_t l2) noexcept {
  AddLayerClustersVec({l0, l1, l2});
}

void BackboneTelemetrySink::AddLayerClustersVec(const std::vector<std::uint64_t>& counts) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->layer_clusters_count.size() < counts.size()) {
    impl_->layer_clusters_count.resize(counts.size(), 0ULL);
    impl_->layer_count = counts.size();
  }
  for (std::size_t i = 0; i < counts.size(); ++i) {
    impl_->layer_clusters_count[i] += counts[i];
  }
}

void BackboneTelemetrySink::SetActiveRecordings(std::uint32_t count) noexcept {
  impl_->active_recordings.store(count, std::memory_order_relaxed);
}

void BackboneTelemetrySink::SetTapFrameHook(
    std::function<void(std::string_view stage_id, const muon::edm::FrameLease& lease)> cb) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->tap_frame_hook = std::move(cb);
}

std::uint64_t BackboneTelemetrySink::snapshots_published() const noexcept {
  return impl_->published_count.load(std::memory_order_relaxed);
}

std::uint64_t BackboneTelemetrySink::clean_tracks_count() const noexcept {
  return impl_->clean_tracks_count.load(std::memory_order_relaxed);
}

std::uint32_t BackboneTelemetrySink::active_recordings() const noexcept {
  return impl_->active_recordings.load(std::memory_order_relaxed);
}

}  // namespace muon::online
