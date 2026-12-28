#include "muon/online_pipe/telemetry_sink.hh"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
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

namespace muon::online_pipe {

namespace {

double EstimateP99ExecUs(const muon::pipeline::StageMetricsSnapshot& snap) noexcept {
  return snap.PercentileExecUs(0.99);
}

std::int64_t NowUtcMs() noexcept {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

void FillPlaneEffProto(const muon::qc::PlaneEfficiencySummary& src,
                       muon::v1::QcPlaneEfficiencyProto* dst) {
  dst->set_layer(src.layer);
  dst->set_axis(std::string(1U, src.axis));
  dst->set_plane_name(src.plane_name);
  dst->set_tags_2d(src.tags_2d);
  dst->set_net_eff_2d(src.net_eff_2d);
  dst->set_stat_err_2d(src.stat_err_2d);
  dst->set_tags_single_axis(src.tags_single_axis);
  dst->set_net_eff_single_axis(src.net_eff_single_axis);
  dst->set_stat_err_single_axis(src.stat_err_single_axis);
  dst->set_raw_eff_2d(src.raw_eff_2d);
  dst->set_acc_prob_2d(src.acc_prob_2d);
  dst->set_raw_eff_single_axis(src.raw_eff_single_axis);
  dst->set_acc_prob_single_axis(src.acc_prob_single_axis);
}

void FillDeltaPlaneEffProto(const muon::qc::PlaneEfficiencySummary& cur,
                            const muon::qc::PlaneEfficiencySummary* old,
                            muon::v1::QcPlaneEfficiencyProto* dst) {
  if (old == nullptr) {
    FillPlaneEffProto(cur, dst);
    return;
  }
  dst->set_layer(cur.layer);
  dst->set_axis(std::string(1U, cur.axis));
  dst->set_plane_name(cur.plane_name);

  auto compute_delta = [](std::uint64_t cur_t, double cur_raw, double cur_acc,
                          std::uint64_t old_t, double old_raw, double old_acc,
                          std::uint64_t& d_t_out, double& raw_out, double& acc_out,
                          double& net_out, double& err_out) {
    d_t_out = (cur_t >= old_t) ? (cur_t - old_t) : cur_t;
    if (d_t_out == 0U) {
      raw_out = acc_out = net_out = err_out = 0.0;
      return;
    }
    const double cur_hits = cur_raw * static_cast<double>(cur_t);
    const double old_hits = old_raw * static_cast<double>(old_t);
    const double d_hits = std::clamp(cur_hits - old_hits, 0.0, static_cast<double>(d_t_out));
    raw_out = d_hits / static_cast<double>(d_t_out);

    const double cur_acc_n = cur_acc * static_cast<double>(cur_t);
    const double old_acc_n = old_acc * static_cast<double>(old_t);
    acc_out = std::clamp((cur_acc_n - old_acc_n) / static_cast<double>(d_t_out), 0.0, 0.99);
    net_out = std::clamp((raw_out - acc_out) / std::max(1e-6, 1.0 - acc_out), 0.0, 1.0);
    err_out = std::sqrt(std::max(0.0, raw_out * (1.0 - raw_out)) / static_cast<double>(d_t_out));
  };

  std::uint64_t dt2 = 0U, dt1 = 0U;
  double raw2 = 0.0, acc2 = 0.0, net2 = 0.0, err2 = 0.0;
  double raw1 = 0.0, acc1 = 0.0, net1 = 0.0, err1 = 0.0;
  compute_delta(cur.tags_2d, cur.raw_eff_2d, cur.acc_prob_2d,
                old->tags_2d, old->raw_eff_2d, old->acc_prob_2d,
                dt2, raw2, acc2, net2, err2);
  compute_delta(cur.tags_single_axis, cur.raw_eff_single_axis, cur.acc_prob_single_axis,
                old->tags_single_axis, old->raw_eff_single_axis, old->acc_prob_single_axis,
                dt1, raw1, acc1, net1, err1);

  dst->set_tags_2d(dt2);
  dst->set_raw_eff_2d(raw2);
  dst->set_acc_prob_2d(acc2);
  dst->set_net_eff_2d(net2);
  dst->set_stat_err_2d(err2);
  dst->set_tags_single_axis(dt1);
  dst->set_raw_eff_single_axis(raw1);
  dst->set_acc_prob_single_axis(acc1);
  dst->set_net_eff_single_axis(net1);
  dst->set_stat_err_single_axis(err1);
}

}  // namespace

struct BackboneTelemetrySink::Impl {
  muon::backbone::StatePublisher* state_pub{nullptr};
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
    std::uint64_t clean_tracks{0};
    std::uint64_t tracks_6p{0};
    std::uint64_t bursts{0};
    std::vector<std::uint64_t> layer_clusters{};
  };
  mutable std::mutex win_mu;
  mutable std::deque<WindowSample> window_samples;
  mutable bool window_reset_pending{false};
  std::atomic<std::uint64_t> geometry_epoch_id{1U};

  struct QcCheckpoint {
    std::chrono::steady_clock::time_point tp;
    std::int64_t utc_ms{0};
    std::uint64_t events_eval{0};
    std::uint64_t tracks_eval{0};
    std::uint64_t tracks_full{0};
    std::uint64_t ontrack_q_entries{0};
    std::uint64_t ontrack_clip_entries{0};
    std::vector<muon::qc::PlaneEfficiencySummary> plane_effs{};
    std::vector<muon::pipeline::ExportedHist1D> hists_1d{};
    std::vector<muon::pipeline::ExportedHist2D> hists_2d{};
  };
  mutable std::mutex qc_ring_mu;
  mutable std::deque<QcCheckpoint> qc_checkpoints;
  std::atomic<std::int64_t> last_reset_utc_ms{NowUtcMs()};

  Impl(muon::backbone::StatePublisher* pub,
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

BackboneTelemetrySink::BackboneTelemetrySink(muon::backbone::StatePublisher* state_pub,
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
  std::uint64_t event_coherent_bursts = 0ULL;
  std::uint64_t cm_coherent_bursts = 0ULL;
  bool saw_event_burst_gauge = false;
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
      if (g.name == "event_coherent_burst_count") {
        saw_event_burst_gauge = true;
        if (g.value > 0.0) {
          event_coherent_bursts += static_cast<std::uint64_t>(g.value);
        }
      } else if (g.name == "coherent_burst_count" && g.value > 0.0) {
        cm_coherent_bursts += static_cast<std::uint64_t>(g.value);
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

  const std::uint64_t total_coherent_bursts =
      saw_event_burst_gauge ? event_coherent_bursts : cm_coherent_bursts;
  const std::uint64_t eff_clean_tracks = (clean_tracks > 0ULL) ? clean_tracks : total_tracks;
  double win_ev_hz = static_cast<double>(total_events) / elapsed_s;
  double win_tr_hz = static_cast<double>(eff_clean_tracks) / elapsed_s;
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
        now, total_events, total_tracks, clean_tracks, six_p_tracks, total_coherent_bursts,
        l_clusters});
    // Use a responsive 15s sliding window so 10s/1m/10m telemetry rollups preserve crisp
    // instantaneous rate fluctuations and authentic [min, max] bands.
    while (impl_->window_samples.size() > 2U &&
           std::chrono::duration<double>(now - impl_->window_samples.front().tp).count() > 15.0) {
      impl_->window_samples.pop_front();
    }
    bool have_window_delta = false;
    if (impl_->window_samples.size() >= 2U) {
      const auto& oldest = impl_->window_samples.front();
      const double dt_win = std::chrono::duration<double>(now - oldest.tp).count();
      if (dt_win >= 0.5) {
        have_window_delta = true;
        impl_->window_reset_pending = false;
        const auto d_ev = (total_events >= oldest.events) ? (total_events - oldest.events) : 0ULL;
        const auto d_total_tr =
            (total_tracks >= oldest.tracks) ? (total_tracks - oldest.tracks) : 0ULL;
        const auto d_clean_tr =
            (clean_tracks > 0ULL)
                ? ((clean_tracks >= oldest.clean_tracks) ? (clean_tracks - oldest.clean_tracks)
                                                         : 0ULL)
                : d_total_tr;
        const auto d_6p =
            (six_p_tracks >= oldest.tracks_6p) ? (six_p_tracks - oldest.tracks_6p) : 0ULL;
        const auto d_bu =
            (total_coherent_bursts >= oldest.bursts) ? (total_coherent_bursts - oldest.bursts)
                                                     : 0ULL;
        win_ev_hz = static_cast<double>(d_ev) / dt_win;
        win_tr_hz = static_cast<double>(d_clean_tr) / dt_win;
        win_burst_hz = static_cast<double>(d_bu) / dt_win;
        if (d_total_tr >= 5ULL) {
          win_6p_frac = static_cast<double>(d_6p) / static_cast<double>(d_total_tr);
        }
        for (std::size_t l = 0; l < l_clusters.size(); ++l) {
          const std::uint64_t old_lc =
              (l < oldest.layer_clusters.size()) ? oldest.layer_clusters[l] : 0ULL;
          const auto d_lc = (l_clusters[l] >= old_lc) ? (l_clusters[l] - old_lc) : 0ULL;
          win_layer_hz[l] = static_cast<double>(d_lc) / dt_win;
        }
      }
    }
    if (!have_window_delta && impl_->window_reset_pending) {
      win_ev_hz = 0.0;
      win_tr_hz = 0.0;
      win_burst_hz = 0.0;
      std::fill(win_layer_hz.begin(), win_layer_hz.end(), 0.0);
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
    lqc->set_on_track_adc_clip_fraction(rep.on_track_adc_clip_fraction);
    lqc->set_last_reset_utc_ms(impl_->last_reset_utc_ms.load(std::memory_order_relaxed));
    for (const auto& f : rep.findings) {
      auto* pf = lqc->add_findings();
      pf->set_component_id(f.component_id);
      pf->set_check_id(f.check_id);
      pf->set_severity(muon::qc::QcSeverityName(f.severity));
      pf->set_observed_value(f.observed_value);
      pf->set_threshold_expr(f.threshold_expr);
      pf->set_message(f.message);
    }
    for (const auto& pe : rep.plane_efficiencies) {
      FillPlaneEffProto(pe, lqc->add_plane_efficiencies());
    }
    if (rep.detector_aperture_x_mm > 0.0 && rep.detector_aperture_y_mm > 0.0 &&
        rep.detector_lever_arm_z_mm > 0.0) {
      auto* dg = lqc->mutable_detector_geometry();
      dg->set_aperture_x_mm(rep.detector_aperture_x_mm);
      dg->set_aperture_y_mm(rep.detector_aperture_y_mm);
      dg->set_lever_arm_z_mm(rep.detector_lever_arm_z_mm);
      dg->set_pitch_tilt_deg(rep.detector_pitch_tilt_deg);
      dg->set_adc_clip_charge_fc(rep.adc_clip_charge_fc);
    }

    // Maintain a 10-second checkpoint ring (up to 2h + 60s) and emit pre-computed rolling windows
    // {5m, 15m, 30m, 2h} so browser refreshes immediately render the selected rolling window.
    const std::int64_t now_utc_ms = NowUtcMs();
    std::lock_guard<std::mutex> qlk(impl_->qc_ring_mu);
    if (impl_->qc_checkpoints.empty() ||
        std::chrono::duration<double>(now - impl_->qc_checkpoints.back().tp).count() >= 10.0) {
      Impl::QcCheckpoint cp{};
      cp.tp = now;
      cp.utc_ms = now_utc_ms;
      cp.events_eval = rep.events_evaluated;
      cp.tracks_eval = rep.tracks_total;
      cp.tracks_full = rep.tracks_full_planes;
      cp.ontrack_q_entries = rep.on_track_charge_entries;
      cp.ontrack_clip_entries = rep.on_track_adc_clip_entries;
      cp.plane_effs = rep.plane_efficiencies;
      cp.hists_1d = rep.histograms_1d;
      for (const auto& h2 : rep.histograms_2d) {
        if (h2.id == "sky" || cp.hists_2d.empty()) {
          cp.hists_2d.push_back(h2);
          break;
        }
      }
      impl_->qc_checkpoints.push_back(std::move(cp));
      while (impl_->qc_checkpoints.size() > 730U ||
             (impl_->qc_checkpoints.size() > 2U &&
              std::chrono::duration<double>(now - impl_->qc_checkpoints.front().tp).count() >
                  7260.0)) {
        impl_->qc_checkpoints.pop_front();
      }
    }

    static constexpr std::array<std::uint32_t, 4> kWindowsSec{300U, 900U, 1800U, 7200U};
    for (const std::uint32_t win_s : kWindowsSec) {
      const Impl::QcCheckpoint* ref_cp = nullptr;
      if (!impl_->qc_checkpoints.empty()) {
        const double total_ring_s =
            std::chrono::duration<double>(now - impl_->qc_checkpoints.front().tp).count();
        if (total_ring_s >= static_cast<double>(win_s)) {
          // Pick the oldest checkpoint whose age is <= win_s (closest to now - win_s).
          const Impl::QcCheckpoint* best = &impl_->qc_checkpoints.front();
          double best_diff = std::fabs(total_ring_s - static_cast<double>(win_s));
          for (const auto& c : impl_->qc_checkpoints) {
            const double age = std::chrono::duration<double>(now - c.tp).count();
            const double diff = std::fabs(age - static_cast<double>(win_s));
            if (diff <= best_diff) {
              best_diff = diff;
              best = &c;
            }
          }
          ref_cp = best;
        }
      }

      auto* qw = out.add_qc_windows();
      qw->set_window_seconds(win_s);
      if (ref_cp == nullptr) {
        // Elapsed time since reset is shorter than win_s -> window equals full run since reset.
        const std::int64_t reset_ms = impl_->last_reset_utc_ms.load(std::memory_order_relaxed);
        qw->set_window_span_ms(std::max<std::int64_t>(0, now_utc_ms - reset_ms));
        qw->set_events_in_window(rep.events_evaluated);
        qw->set_tracks_in_window(rep.tracks_total);
        qw->set_six_plane_fraction(rep.full_plane_fraction);
        qw->set_on_track_adc_clip_fraction(rep.on_track_adc_clip_fraction);
        for (const auto& h1 : rep.histograms_1d) {
          auto* ph = qw->add_histograms_1d();
          ph->set_id(h1.id);
          fill_axis(h1.axis, ph->mutable_axis());
          ph->set_entries(h1.entries);
          ph->set_underflow(h1.underflow);
          ph->set_overflow(h1.overflow);
          for (double c : h1.counts) ph->add_counts(c);
        }
        for (const auto& h2 : rep.histograms_2d) {
          if (h2.id != "sky" && qw->histograms_2d_size() > 0) continue;
          auto* ph = qw->add_histograms_2d();
          ph->set_id(h2.id);
          fill_axis(h2.x_axis, ph->mutable_x_axis());
          fill_axis(h2.y_axis, ph->mutable_y_axis());
          ph->set_entries(h2.entries);
          for (double c : h2.counts) ph->add_counts(c);
          break;
        }
        for (const auto& pe : rep.plane_efficiencies) {
          FillPlaneEffProto(pe, qw->add_plane_efficiencies());
        }
      } else {
        qw->set_window_span_ms(std::max<std::int64_t>(0, now_utc_ms - ref_cp->utc_ms));
        const std::uint64_t d_ev = (rep.events_evaluated >= ref_cp->events_eval)
                                       ? (rep.events_evaluated - ref_cp->events_eval)
                                       : rep.events_evaluated;
        const std::uint64_t d_tr = (rep.tracks_total >= ref_cp->tracks_eval)
                                       ? (rep.tracks_total - ref_cp->tracks_eval)
                                       : rep.tracks_total;
        const std::uint64_t d_6p = (rep.tracks_full_planes >= ref_cp->tracks_full)
                                       ? (rep.tracks_full_planes - ref_cp->tracks_full)
                                       : rep.tracks_full_planes;
        const std::uint64_t d_oq = (rep.on_track_charge_entries >= ref_cp->ontrack_q_entries)
                                       ? (rep.on_track_charge_entries - ref_cp->ontrack_q_entries)
                                       : rep.on_track_charge_entries;
        const std::uint64_t d_cl =
            (rep.on_track_adc_clip_entries >= ref_cp->ontrack_clip_entries)
                ? (rep.on_track_adc_clip_entries - ref_cp->ontrack_clip_entries)
                : rep.on_track_adc_clip_entries;
        qw->set_events_in_window(d_ev);
        qw->set_tracks_in_window(d_tr);
        qw->set_six_plane_fraction(
            d_tr > 0U ? std::clamp(static_cast<double>(d_6p) / static_cast<double>(d_tr), 0.0, 1.0)
                      : 0.0);
        qw->set_on_track_adc_clip_fraction(
            d_oq > 0U ? std::clamp(static_cast<double>(d_cl) / static_cast<double>(d_oq), 0.0, 1.0)
                      : 0.0);

        for (const auto& h1 : rep.histograms_1d) {
          const muon::pipeline::ExportedHist1D* old_h = nullptr;
          for (const auto& oh : ref_cp->hists_1d) {
            if (oh.id == h1.id && oh.counts.size() == h1.counts.size()) {
              old_h = &oh;
              break;
            }
          }
          auto* ph = qw->add_histograms_1d();
          ph->set_id(h1.id);
          fill_axis(h1.axis, ph->mutable_axis());
          if (old_h == nullptr) {
            ph->set_entries(h1.entries);
            ph->set_underflow(h1.underflow);
            ph->set_overflow(h1.overflow);
            for (double c : h1.counts) ph->add_counts(c);
          } else {
            ph->set_entries(h1.entries >= old_h->entries ? (h1.entries - old_h->entries)
                                                         : h1.entries);
            ph->set_underflow(h1.underflow >= old_h->underflow ? (h1.underflow - old_h->underflow)
                                                               : h1.underflow);
            ph->set_overflow(h1.overflow >= old_h->overflow ? (h1.overflow - old_h->overflow)
                                                            : h1.overflow);
            for (std::size_t bi = 0U; bi < h1.counts.size(); ++bi) {
              ph->add_counts(std::max(0.0, h1.counts[bi] - old_h->counts[bi]));
            }
          }
        }
        for (const auto& h2 : rep.histograms_2d) {
          if (h2.id != "sky" && qw->histograms_2d_size() > 0) continue;
          const muon::pipeline::ExportedHist2D* old_h = nullptr;
          for (const auto& oh : ref_cp->hists_2d) {
            if (oh.id == h2.id && oh.counts.size() == h2.counts.size()) {
              old_h = &oh;
              break;
            }
          }
          auto* ph = qw->add_histograms_2d();
          ph->set_id(h2.id);
          fill_axis(h2.x_axis, ph->mutable_x_axis());
          fill_axis(h2.y_axis, ph->mutable_y_axis());
          if (old_h == nullptr) {
            ph->set_entries(h2.entries);
            for (double c : h2.counts) ph->add_counts(c);
          } else {
            ph->set_entries(h2.entries >= old_h->entries ? (h2.entries - old_h->entries)
                                                         : h2.entries);
            for (std::size_t bi = 0U; bi < h2.counts.size(); ++bi) {
              ph->add_counts(std::max(0.0, h2.counts[bi] - old_h->counts[bi]));
            }
          }
          break;
        }
        for (const auto& pe : rep.plane_efficiencies) {
          const muon::qc::PlaneEfficiencySummary* old_pe = nullptr;
          for (const auto& ope : ref_cp->plane_effs) {
            if (ope.plane_name == pe.plane_name) {
              old_pe = &ope;
              break;
            }
          }
          FillDeltaPlaneEffProto(pe, old_pe, qw->add_plane_efficiencies());
        }
      }
    }
  }

  {
    auto* cs = out.mutable_conditions_status();
    const auto init_slice = pipe.initial_conditions_slice();
    cs->set_bootstrap_required(init_slice == nullptr);
    const auto& cond_set = pipe.resolved_conditions().binding.spec.defaults.condition_set;
    cs->set_active_condition_set(
        cond_set.empty() ? muon::conditions::v3::kConditionSetLiveOnline : cond_set);
    cs->set_probation_state("IDLE");
    const auto& receipt = init_slice ? init_slice->receipt : pipe.conditions_receipt();
    for (const auto& entry : receipt.entries) {
      auto* hd = cs->add_type_heads();
      hd->set_condition_type(entry.condition_type);
      if (entry.active_window.has_value()) {
        hd->set_epoch_id(entry.active_window->epoch_id);
        hd->set_payload_sha256_short(entry.active_window->payload_sha256.substr(0, 12));
        hd->set_quality_grade(entry.active_window->pedigree);
      } else if (!entry.payload_sha256s.empty()) {
        hd->set_epoch_id(1U);
        hd->set_payload_sha256_short(entry.payload_sha256s.front().substr(0, 12));
      }
      hd->set_stale(false);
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

void BackboneTelemetrySink::SetGeometryEpochId(std::uint64_t geometry_epoch_id) {
  impl_->geometry_epoch_id.store(std::max<std::uint64_t>(1U, geometry_epoch_id),
                                 std::memory_order_relaxed);
}

void BackboneTelemetrySink::ResetQcAndWindows(const std::string& new_run_id) {
  std::shared_ptr<muon::qc::QcEngine> qc_eng;
  std::string eff_run_id;
  {
    std::lock_guard<std::mutex> lk(impl_->mu);
    if (!new_run_id.empty()) {
      impl_->run_id = new_run_id;
    }
    eff_run_id = impl_->run_id;
    qc_eng = impl_->qc_engine;
  }
  if (qc_eng) {
    qc_eng->Reset();
    if (!eff_run_id.empty()) {
      qc_eng->SetRunMetadata(
          eff_run_id, "", 0U,
          impl_->geometry_epoch_id.load(std::memory_order_relaxed));
    }
  }
  {
    std::lock_guard<std::mutex> wlk(impl_->win_mu);
    impl_->window_samples.clear();
    impl_->window_reset_pending = true;
  }
  {
    std::lock_guard<std::mutex> qlk(impl_->qc_ring_mu);
    impl_->qc_checkpoints.clear();
  }
  impl_->last_reset_utc_ms.store(NowUtcMs(), std::memory_order_relaxed);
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

}  // namespace muon::online_pipe
