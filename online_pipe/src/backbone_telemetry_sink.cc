#include "muon/online_pipe/telemetry_sink.hh"

#include <algorithm>
#include <chrono>
#include <fstream>
#include <mutex>
#include <unordered_map>

#include <nlohmann/json.hpp>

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
  std::atomic<std::uint64_t> published_count{0};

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
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->csv_sink) {
    impl_->csv_sink->OnTapFrame(stage_id, lease);
  }
}

muon::v1::PipelineMetricsSnapshot BackboneTelemetrySink::BuildSnapshot(
    const muon::pipeline::CompiledPipeline& pipe) const {
  muon::v1::PipelineMetricsSnapshot out;
  out.set_pipeline_name(impl_->pipeline_name);
  out.set_run_id(impl_->run_id);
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

  std::uint64_t total_frames = 0ULL;
  std::uint64_t total_events = 0ULL;
  std::uint64_t total_tracks = 0ULL;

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
    ps->set_p99_exec_us(EstimateP99ExecUs(s));
    ps->set_rate_hz(static_cast<double>(s.frames_in) / elapsed_s);

    auto* cg = ps->mutable_custom_gauges();
    const auto ts = pipe.TapStats(s.stage_id);
    (*cg)["errors"] = static_cast<double>(s.errors);
    (*cg)["tap_enabled"] = ts.enabled ? 1.0 : 0.0;
    (*cg)["tap_received"] = static_cast<double>(ts.received);
    (*cg)["tap_delivered"] = static_cast<double>(ts.delivered);
    (*cg)["tap_dropped"] = static_cast<double>(ts.dropped);
    for (const auto& hist : s.physics_hists) {
      (*cg)["hist." + hist.name + ".entries"] = static_cast<double>(hist.entries);
    }

    if (s.stage_id == "fx3_framer" || s.stage_type == "Fx3PacketFramer") {
      total_frames = std::max(total_frames, s.rows_out);
    }
    if (s.stage_id == "event_builder" || s.stage_type == "TriggerEventBuilder") {
      total_events = std::max(total_events, s.rows_out);
    }
    if (s.stage_id == "track_fitter" || s.stage_type == "LinearTrackFitter") {
      total_tracks = std::max(total_tracks, s.rows_out);
    }
  }

  out.set_total_frames(total_frames);
  out.set_total_events(total_events);
  out.set_total_tracks(total_tracks);
  out.set_event_rate_hz(static_cast<double>(total_events) / elapsed_s);
  out.set_track_rate_hz(static_cast<double>(total_tracks) / elapsed_s);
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
        {"total_tracks", proto.total_tracks()},
        {"event_rate_hz", proto.event_rate_hz()},
        {"track_rate_hz", proto.track_rate_hz()},
        {"stages", nlohmann::json::array()},
    };
    for (const auto& s : proto.stages()) {
      j["stages"].push_back({
          {"stage_id", s.stage_id()},
          {"stage_type", s.stage_type()},
          {"in_batches", s.in_batches()},
          {"in_rows", s.in_rows()},
          {"out_rows", s.out_rows()},
          {"avg_exec_us", s.avg_exec_us()},
          {"p99_exec_us", s.p99_exec_us()},
          {"rate_hz", s.rate_hz()},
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

std::uint64_t BackboneTelemetrySink::snapshots_published() const noexcept {
  return impl_->published_count.load(std::memory_order_relaxed);
}

}  // namespace muon::online
