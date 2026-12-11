#include "muon/online_pipe/online_pipe_app.hh"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/backbone/logging.hh"
#include "muon/backbone/sd_notify.hh"
#include "muon/calibration/calibration_stages.hh"
#include "muon/edm/column_schema.hh"
#include "muon/io/data_sources.hh"
#include "muon/monitoring/monitoring_stages.hh"
#include "muon/online_pipe/frame_proto.hh"
#include "muon/online_pipe/slab_source.hh"
#include "muon/online_pipe/tap_bridge.hh"
#include "muon/online_pipe/telemetry_sink.hh"
#include "muon/online_pipe/track_sink.hh"
#include "muon/pipeline/pipeline_compiler.hh"
#include "muon/preprocess/preprocess_stages.hh"
#include "muon/recon/recon_stages.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/telemetry.pb.h"

namespace muon::online {

namespace {

std::string NormalizeRecFormat(std::string fmt, const std::string& path) {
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
  if (out.empty()) {
    out = "edm";
  }
  return out;
}

std::string ResolveCompiledStageId(const muon::pipeline::CompiledPipeline& pipe,
                                   std::string_view requested) {
  const auto& order = pipe.execution_order();
  for (const auto& id : order) {
    if (id == requested) {
      return id;
    }
  }
  if (requested == "cluster_finder" || requested == "cluster") {
    for (const auto& st : pipe.config().stages) {
      if (st.type == "StripClusterFinder" &&
          std::find(order.begin(), order.end(), st.id) != order.end()) {
        return st.id;
      }
    }
    for (const auto& id : order) {
      if (id == "strip_cluster") {
        return id;
      }
    }
  }
  return {};
}

std::uint64_t FileByteSizeOrZero(const std::string& path) {
  std::error_code ec;
  if (!path.empty() && std::filesystem::exists(path, ec)) {
    const auto sz = std::filesystem::file_size(path, ec);
    if (!ec) {
      return static_cast<std::uint64_t>(sz);
    }
  }
  return 0ULL;
}

struct StageRecordingSession {
  std::mutex mu;
  muon::v1::RecordStageStatus status;
  std::string compiled_stage_id;
  bool has_max_frames{false};
  std::uint64_t max_frames{0};
  std::shared_ptr<muon::pipeline::IDataSink> sink;
  bool opened{false};
};

class StageRecordingManager {
 public:
  StageRecordingManager(muon::pipeline::CompiledPipeline& pipe,
                        std::string run_id,
                        BackboneTapBridge* tap_bridge,
                        BackboneTelemetrySink* telemetry_sink,
                        muon::bb::StatePublisher* state_pub)
      : pipe_(pipe),
        run_id_(std::move(run_id)),
        tap_bridge_(tap_bridge),
        telemetry_sink_(telemetry_sink),
        state_pub_(state_pub) {}

  ~StageRecordingManager() { ShutdownAll(); }

  void OnTapFrame(std::string_view stage_id, const muon::edm::FrameLease& lease) {
    if (!lease.valid()) {
      return;
    }
    std::vector<std::shared_ptr<StageRecordingSession>> matched;
    {
      std::lock_guard<std::mutex> lk(mu_);
      for (const auto& id : session_order_) {
        auto it = sessions_.find(id);
        if (it != sessions_.end() && it->second &&
            it->second->compiled_stage_id == stage_id &&
            it->second->status.active()) {
          matched.push_back(it->second);
        }
      }
    }
    for (const auto& sess : matched) {
      bool became_inactive = false;
      {
        std::lock_guard<std::mutex> slk(sess->mu);
        if (!sess->status.active() || !sess->sink || !sess->opened) {
          continue;
        }
        std::string err;
        if (!sess->sink->Consume(*lease, err)) {
          sess->status.set_ok(false);
          sess->status.set_active(false);
          sess->status.set_message(err.empty() ? "Consume failed" : err);
          std::string cerr;
          (void)sess->sink->Close(cerr);
          sess->opened = false;
          sess->sink.reset();
          became_inactive = true;
        } else {
          const auto fw = sess->status.frames_written() + 1ULL;
          sess->status.set_frames_written(fw);
          sess->status.set_bytes_written(
              std::max(sess->status.bytes_written(),
                       FileByteSizeOrZero(sess->status.output_path())));
          if (sess->has_max_frames && fw >= sess->max_frames) {
            std::string cerr;
            if (!sess->sink->Close(cerr)) {
              sess->status.set_ok(false);
              sess->status.set_message(cerr);
            } else {
              sess->status.set_message("completed max_frames");
            }
            sess->opened = false;
            sess->sink.reset();
            sess->status.set_active(false);
            sess->status.set_bytes_written(
                std::max(sess->status.bytes_written(),
                         FileByteSizeOrZero(sess->status.output_path())));
            became_inactive = true;
          }
        }
      }
      if (became_inactive) {
        {
          std::lock_guard<std::mutex> lk(mu_);
          pending_unpins_.push_back(sess->compiled_stage_id);
        }
        SyncActiveGauge();
        status_dirty_.store(true, std::memory_order_release);
      }
    }
  }

  muon::v1::RecordStageStatus HandleRecordStage(const muon::v1::RecordStageRequest& req) {
    muon::v1::RecordStageStatus out;
    if (!req.enable()) {
      std::shared_ptr<StageRecordingSession> target;
      std::string unpin_stage;
      {
        std::lock_guard<std::mutex> lk(mu_);
        if (!req.recording_id().empty()) {
          auto it = sessions_.find(req.recording_id());
          if (it != sessions_.end()) {
            target = it->second;
          }
        } else if (!req.stage_id().empty()) {
          const std::string cid = ResolveCompiledStageId(pipe_, req.stage_id());
          for (const auto& id : session_order_) {
            auto it = sessions_.find(id);
            if (it != sessions_.end() && it->second &&
                it->second->status.active() &&
                (it->second->status.stage_id() == req.stage_id() ||
                 (!cid.empty() && it->second->compiled_stage_id == cid))) {
              target = it->second;
              break;
            }
          }
        }
      }
      if (!target) {
        out.set_ok(false);
        out.set_message("recording not found");
        out.set_recording_id(req.recording_id());
        out.set_stage_id(req.stage_id());
        out.set_active(false);
        return out;
      }
      {
        std::lock_guard<std::mutex> slk(target->mu);
        if (target->status.active()) {
          target->status.set_active(false);
          if (target->sink && target->opened) {
            std::string cerr;
            if (!target->sink->Close(cerr)) {
              target->status.set_ok(false);
              target->status.set_message(cerr);
            } else {
              target->status.set_message("stopped");
            }
          }
          target->opened = false;
          target->sink.reset();
          target->status.set_bytes_written(
              std::max(target->status.bytes_written(),
                       FileByteSizeOrZero(target->status.output_path())));
          unpin_stage = target->compiled_stage_id;
        }
        out = target->status;
      }
      if (!unpin_stage.empty()) {
        ReleasePin(unpin_stage);
        SyncActiveGauge();
        PublishRecordingsSnapshot();
      }
      return out;
    }

    const std::string compiled_stage = ResolveCompiledStageId(pipe_, req.stage_id());
    if (compiled_stage.empty()) {
      out.set_ok(false);
      out.set_message("unknown or pruned stage '" + req.stage_id() + "'");
      out.set_recording_id(req.recording_id());
      out.set_stage_id(req.stage_id());
      return out;
    }
    if (req.output_path().empty()) {
      out.set_ok(false);
      out.set_message("output_path is required when enable=true");
      out.set_recording_id(req.recording_id());
      out.set_stage_id(req.stage_id());
      return out;
    }
    const std::string fmt = NormalizeRecFormat(req.format(), req.output_path());
    if (fmt != "edm" && fmt != "mcap" && fmt != "jsonl") {
      out.set_ok(false);
      out.set_message("unsupported recording format '" + fmt + "' (expected edm|mcap|jsonl)");
      out.set_recording_id(req.recording_id());
      out.set_stage_id(req.stage_id());
      return out;
    }

    std::vector<std::string> cols(req.columns().begin(), req.columns().end());
    std::error_code fs_ec;
    const auto parent = std::filesystem::path(req.output_path()).parent_path();
    if (!parent.empty()) {
      std::filesystem::create_directories(parent, fs_ec);
    }
    auto sink = MakePipelineFileSink(req.output_path(), fmt, run_id_, cols);
    std::string open_err;
    if (!sink || !sink->Open(pipe_.schema(), open_err)) {
      out.set_ok(false);
      out.set_message(open_err.empty() ? "failed to open stage recording sink" : open_err);
      out.set_recording_id(req.recording_id());
      out.set_stage_id(compiled_stage);
      out.set_output_path(req.output_path());
      out.set_format(fmt);
      return out;
    }

    std::string rec_id = req.recording_id();
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (rec_id.empty()) {
        rec_id = "rec_" + compiled_stage + "_" + std::to_string(next_seq_++);
      } else {
        auto existing = sessions_.find(rec_id);
        if (existing != sessions_.end() && existing->second &&
            existing->second->status.active()) {
          std::string cerr;
          (void)sink->Close(cerr);
          out.set_ok(false);
          out.set_message("recording_id '" + rec_id + "' is already active");
          out.set_recording_id(rec_id);
          out.set_stage_id(compiled_stage);
          return out;
        }
      }
    }

    std::string pin_err;
    if (!AcquirePin(compiled_stage, pin_err)) {
      std::string cerr;
      (void)sink->Close(cerr);
      out.set_ok(false);
      out.set_message(pin_err.empty() ? "failed to pin pipeline stage tap" : pin_err);
      out.set_recording_id(rec_id);
      out.set_stage_id(compiled_stage);
      return out;
    }

    auto sess = std::make_shared<StageRecordingSession>();
    sess->compiled_stage_id = compiled_stage;
    sess->has_max_frames = req.has_max_frames() && req.max_frames() > 0U;
    sess->max_frames = req.has_max_frames() ? req.max_frames() : 0U;
    sess->sink = std::move(sink);
    sess->opened = true;
    sess->status.set_ok(true);
    sess->status.set_message("recording");
    sess->status.set_recording_id(rec_id);
    sess->status.set_stage_id(compiled_stage);
    sess->status.set_output_path(req.output_path());
    sess->status.set_format(fmt);
    sess->status.set_active(true);
    sess->status.set_frames_written(0ULL);
    sess->status.set_bytes_written(FileByteSizeOrZero(req.output_path()));

    {
      std::lock_guard<std::mutex> lk(mu_);
      if (sessions_.find(rec_id) == sessions_.end()) {
        session_order_.push_back(rec_id);
      }
      sessions_[rec_id] = sess;
      out = sess->status;
    }

    SyncActiveGauge();
    PublishRecordingsSnapshot();
    return out;
  }

  muon::v1::GetRecordingsResponse SnapshotRecordings() const {
    muon::v1::GetRecordingsResponse rep;
    std::vector<std::shared_ptr<StageRecordingSession>> ordered;
    {
      std::lock_guard<std::mutex> lk(mu_);
      ordered.reserve(session_order_.size());
      for (const auto& id : session_order_) {
        auto it = sessions_.find(id);
        if (it != sessions_.end() && it->second) {
          ordered.push_back(it->second);
        }
      }
    }
    for (const auto& sess : ordered) {
      std::lock_guard<std::mutex> slk(sess->mu);
      if (sess->status.active()) {
        sess->status.set_bytes_written(
            std::max(sess->status.bytes_written(),
                     FileByteSizeOrZero(sess->status.output_path())));
      }
      *rep.add_recordings() = sess->status;
    }
    return rep;
  }

  void ServicePeriodic() {
    std::vector<std::string> to_unpin;
    {
      std::lock_guard<std::mutex> lk(mu_);
      to_unpin.swap(pending_unpins_);
    }
    for (const auto& st : to_unpin) {
      ReleasePin(st);
    }
    if (!to_unpin.empty()) {
      SyncActiveGauge();
    }
    if (status_dirty_.exchange(false, std::memory_order_acq_rel)) {
      PublishRecordingsSnapshot();
    }
  }

  void ShutdownAll() {
    std::vector<std::shared_ptr<StageRecordingSession>> ordered;
    std::vector<std::string> unpins;
    {
      std::lock_guard<std::mutex> lk(mu_);
      for (const auto& id : session_order_) {
        auto it = sessions_.find(id);
        if (it != sessions_.end() && it->second) {
          ordered.push_back(it->second);
        }
      }
      unpins.swap(pending_unpins_);
    }
    bool changed = false;
    for (const auto& sess : ordered) {
      std::lock_guard<std::mutex> slk(sess->mu);
      if (sess->status.active()) {
        sess->status.set_active(false);
        if (sess->sink && sess->opened) {
          std::string cerr;
          if (!sess->sink->Close(cerr)) {
            sess->status.set_ok(false);
            sess->status.set_message(cerr);
          }
        }
        sess->opened = false;
        sess->sink.reset();
        sess->status.set_bytes_written(
            std::max(sess->status.bytes_written(),
                     FileByteSizeOrZero(sess->status.output_path())));
        unpins.push_back(sess->compiled_stage_id);
        changed = true;
      }
    }
    for (const auto& st : unpins) {
      ReleasePin(st);
    }
    if (telemetry_sink_ != nullptr) {
      telemetry_sink_->SetActiveRecordings(0U);
    }
    if (changed) {
      PublishRecordingsSnapshot();
    }
  }

 private:
  bool AcquirePin(const std::string& compiled_stage, std::string& error_out) {
    if (tap_bridge_ != nullptr) {
      std::string unused;
      return tap_bridge_->AcquireRecordingPin(compiled_stage, unused, error_out);
    }
    std::lock_guard<std::mutex> plk(pin_mu_);
    auto& cnt = fallback_pins_[compiled_stage];
    if (cnt == 0U) {
      if (!pipe_.EnableTap(
              compiled_stage, 1.0e7,
              [](std::string_view, const muon::edm::FrameLease&) {},
              error_out)) {
        return false;
      }
    }
    ++cnt;
    return true;
  }

  void ReleasePin(const std::string& compiled_stage) {
    if (tap_bridge_ != nullptr) {
      tap_bridge_->ReleaseRecordingPin(compiled_stage);
      return;
    }
    std::lock_guard<std::mutex> plk(pin_mu_);
    auto it = fallback_pins_.find(compiled_stage);
    if (it != fallback_pins_.end()) {
      if (it->second <= 1U) {
        fallback_pins_.erase(it);
        (void)pipe_.DisableTap(compiled_stage);
      } else {
        --it->second;
      }
    }
  }

  void SyncActiveGauge() {
    if (telemetry_sink_ == nullptr) {
      return;
    }
    std::uint32_t cnt = 0U;
    std::lock_guard<std::mutex> lk(mu_);
    for (const auto& kv : sessions_) {
      if (kv.second && kv.second->status.active()) {
        ++cnt;
      }
    }
    telemetry_sink_->SetActiveRecordings(cnt);
  }

  void PublishRecordingsSnapshot() {
    if (state_pub_ == nullptr || !state_pub_->is_running()) {
      return;
    }
    (void)state_pub_->publish_proto("pipeline/recordings", SnapshotRecordings());
  }

  muon::pipeline::CompiledPipeline& pipe_;
  std::string run_id_;
  BackboneTapBridge* tap_bridge_{nullptr};
  BackboneTelemetrySink* telemetry_sink_{nullptr};
  muon::bb::StatePublisher* state_pub_{nullptr};

  mutable std::mutex mu_;
  std::vector<std::string> session_order_;
  std::unordered_map<std::string, std::shared_ptr<StageRecordingSession>> sessions_;
  std::vector<std::string> pending_unpins_;
  std::uint64_t next_seq_{1};
  std::atomic<bool> status_dirty_{false};

  std::mutex pin_mu_;
  std::unordered_map<std::string, std::uint32_t> fallback_pins_;
};

}  // namespace

void RegisterOnlinePipeStages() {
  static const bool kRegistered = []() {
    muon::edm::RegisterBuiltinEdmColumns();
    muon::preprocess::RegisterPreprocessStages();
    muon::recon::RegisterReconStages();
    muon::calibration::RegisterCalibrationStages();
    muon::monitoring::RegisterMonitoringStages();
    return true;
  }();
  (void)kRegistered;
}

int RunOnlinePipeApp(const OnlinePipeConfig& cfg,
                     const volatile std::sig_atomic_t* external_stop_flag,
                     std::string& error_out) {
  RegisterOnlinePipeStages();

  muon::pipeline::PipelineConfig pcfg;
  if (!muon::pipeline::LoadPipelineConfigFromToml(cfg.config_path, pcfg, error_out)) {
    return 1;
  }
  if (pcfg.sources.empty()) {
    error_out = "pipeline TOML has zero [[sources]]";
    return 1;
  }

  if (!cfg.aux_input_csv.empty()) {
    bool updated = false;
    for (auto& s : pcfg.sources) {
      if (s.kind == "aux_csv" || s.id == "aux") {
        s.path = cfg.aux_input_csv;
        updated = true;
      }
    }
    if (!updated) {
      muon::pipeline::SourceSpec aux_sp;
      aux_sp.id = "aux";
      aux_sp.kind = "aux_csv";
      aux_sp.path = cfg.aux_input_csv;
      aux_sp.loop = true;
      pcfg.sources.push_back(std::move(aux_sp));
    }
  }

  muon::pipeline::CompileOptions opts;
  opts.extra_plugins = cfg.plugins;
  if (cfg.workers > 0U) {
    opts.override_workers = cfg.workers;
  }
  if (!cfg.metrics_mode.empty()) {
    muon::pipeline::MetricsMode mode{};
    if (!muon::pipeline::ParseMetricsMode(cfg.metrics_mode, mode)) {
      error_out = "invalid --metrics mode '" + cfg.metrics_mode + "'";
      return 1;
    }
    opts.override_metrics = mode;
  }

  const bool need_cond_override = !cfg.site_config_dir.empty() || !cfg.conditions_db_dir.empty() ||
                                  !cfg.detector.empty() || !cfg.pedestal_csv.empty() ||
                                  !cfg.gain_csv.empty() || !cfg.run_id.empty();
  if (need_cond_override) {
    auto cb = pcfg.conditions;
    if (!cfg.site_config_dir.empty()) {
      cb.site_config_dir = cfg.site_config_dir;
      cb.geometry.reset();
      cb.channel_map.reset();
    }
    if (!cfg.conditions_db_dir.empty()) {
      cb.conditions_db_path = cfg.conditions_db_dir;
    }
    if (!cfg.detector.empty()) {
      cb.detector_model = cfg.detector;
      if (cfg.site_config_dir.empty()) {
        cb.site_config_dir.clear();
        cb.geometry.reset();
        cb.channel_map.reset();
      }
    }
    if (!cfg.pedestal_csv.empty()) {
      cb.pedestal_csv_path = cfg.pedestal_csv;
    }
    if (!cfg.gain_csv.empty()) {
      cb.gain_csv_path = cfg.gain_csv;
    }
    if (!cfg.run_id.empty()) {
      cb.run_id = cfg.run_id;
    }
    opts.override_conditions = cb;
  }

  std::vector<std::string> effective_out0_cols;
  if (!cfg.tracks_out_cols.empty()) {
    if (!(cfg.tracks_out_cols.size() == 1U && cfg.tracks_out_cols[0] == "all")) {
      effective_out0_cols = cfg.tracks_out_cols;
    }
  } else if (!pcfg.outputs.empty() && !pcfg.outputs[0].columns.empty()) {
    effective_out0_cols = pcfg.outputs[0].columns;
  } else {
    effective_out0_cols = {"events", "tracks", "tracks.world"};
  }

  auto has_col = [](const std::vector<std::string>& cols, std::string_view target) {
    return std::find(cols.begin(), cols.end(), target) != cols.end();
  };
  bool need_sp_world = cfg.transform_spacepoints || effective_out0_cols.empty() ||
                       has_col(effective_out0_cols, "spacepoints.world");
  if (!need_sp_world) {
    for (std::size_t oi = 1U; oi < pcfg.outputs.size(); ++oi) {
      if (pcfg.outputs[oi].kind != "memory" && !pcfg.outputs[oi].path.empty() &&
          (pcfg.outputs[oi].columns.empty() ||
           has_col(pcfg.outputs[oi].columns, "spacepoints.world"))) {
        need_sp_world = true;
        break;
      }
    }
  }
  if (!need_sp_world) {
    for (auto& st : pcfg.stages) {
      if (st.type == "SiteFrameTransformer" && !st.params.Has("transform_spacepoints")) {
        st.params.Set("transform_spacepoints", "false");
      }
    }
  }

  std::unique_ptr<muon::pipeline::CompiledPipeline> pipe;
  if (!muon::pipeline::PipelineCompiler::Compile(pcfg, opts, pipe, error_out)) {
    return 1;
  }

  const std::string effective_run_id = pipe->resolved_conditions().run_id;

  muon::bb::BackboneContext bb_ctx(2);

  // Start StatePublisher + BackboneTapBridge BEFORE Run() so XPUB catches early subscribers.
  std::unique_ptr<muon::bb::StatePublisher> state_pub;
  std::shared_ptr<BackboneTapBridge> tap_bridge;
  std::unique_ptr<BackboneTelemetrySink> telemetry_sink;
  std::shared_ptr<BackboneTrackSink> track_sink;
  std::vector<std::shared_ptr<muon::pipeline::IDataSink>> extra_sinks;
  std::unique_ptr<StageRecordingManager> recording_mgr;
  std::unique_ptr<muon::bb::NodeHost> rpc_host;
  std::unique_ptr<muon::bb::StateSubscriber> replay_state_sub;
  std::unique_ptr<muon::bb::StateSubscriber> daq_state_sub;
  std::atomic<bool> stop_bg{false};
  std::atomic<bool> shutting_down{false};
  std::thread bg_thread;
  std::shared_ptr<BackboneSlabSource> slab_source;

  struct ShutdownGuard {
    std::atomic<bool>& stop_bg;
    std::atomic<bool>& shutting_down;
    std::thread& bg_thread;
    std::shared_ptr<BackboneSlabSource>& slab_source;
    std::unique_ptr<BackboneTelemetrySink>& telemetry_sink;
    std::unique_ptr<StageRecordingManager>& recording_mgr;
    std::unique_ptr<muon::bb::NodeHost>& rpc_host;
    std::shared_ptr<BackboneTapBridge>& tap_bridge;
    std::unique_ptr<muon::bb::StateSubscriber>& replay_state_sub;
    std::unique_ptr<muon::bb::StateSubscriber>& daq_state_sub;
    std::unique_ptr<muon::bb::StatePublisher>& state_pub;
    muon::bb::BackboneContext& bb_ctx;

    ~ShutdownGuard() {
      shutting_down.store(true, std::memory_order_release);
      stop_bg.store(true, std::memory_order_release);
      if (slab_source) {
        slab_source->RequestStop();
      }
      if (bg_thread.joinable()) {
        bg_thread.join();
      }
      if (rpc_host) {
        rpc_host->stop_all();
      }
      if (telemetry_sink) {
        telemetry_sink->SetTapFrameHook({});
      }
      if (recording_mgr) {
        recording_mgr->ShutdownAll();
      }
      if (tap_bridge) {
        tap_bridge->DetachPipeline();
      }
      if (replay_state_sub) {
        replay_state_sub->stop();
      }
      if (daq_state_sub) {
        daq_state_sub->stop();
      }
      if (state_pub) {
        state_pub->stop();
      }
      bb_ctx.shutdown();
    }
  } guard{stop_bg, shutting_down, bg_thread, slab_source, telemetry_sink, recording_mgr,
          rpc_host, tap_bridge, replay_state_sub, daq_state_sub, state_pub, bb_ctx};

  if (!cfg.state_pub_endpoint.empty() && cfg.state_pub_endpoint != "none") {
    state_pub = std::make_unique<muon::bb::StatePublisher>(bb_ctx, cfg.state_pub_endpoint);
    tap_bridge = std::make_shared<BackboneTapBridge>(
        *state_pub, effective_run_id, cfg.tap_default_max_hz, cfg.tap_max_mbps);
    tap_bridge->InstallSubscriptionHook();
    state_pub->start();
  }

  // Primary SlabSource replaces offline file source for source[0].
  SlabSourceConfig scfg{};
  scfg.endpoint = cfg.slab_endpoint;
  scfg.pattern = cfg.pattern;
  scfg.rcvhwm = cfg.rcvhwm;
  scfg.frames_per_batch = pipe->config().sources[0].batch_frames;
  scfg.stop_on_eos = cfg.stop_on_eos;
  scfg.max_queued_bytes = cfg.max_slab_queue_mb * 1024ULL * 1024ULL;
  scfg.drop_oldest_on_overflow = (cfg.pattern == muon::bb::SlabTransportPattern::PubSub);
  scfg.run_id = effective_run_id;
  if (!pipe->config().sources[0].column_tag.empty()) {
    scfg.column_tag = pipe->config().sources[0].column_tag;
  }

  slab_source = std::make_shared<BackboneSlabSource>(bb_ctx, scfg);
  if (!pipe->AttachSource(pipe->config().sources[0].id, slab_source, error_out)) {
    return 1;
  }

  // Optional auxiliary sources (e.g., T5 aux.csv).
  for (std::size_t i = 1; i < pipe->config().sources.size(); ++i) {
    const auto& s = pipe->config().sources[i];
    auto aux_src = muon::io::CreateDataSourceFromSpec(s, error_out);
    if (!aux_src) {
      error_out = "source error (" + s.id + "): " + error_out;
      return 1;
    }
    if (!pipe->AttachSource(s.id, aux_src, error_out)) {
      return 1;
    }
  }

  // Primary terminal output sink: StatePublisher ("pipeline/tracks") + optional file sink,
  // followed by any extra outputs[1..N] configured in pipeline.toml.
  const auto& poutputs = pipe->config().outputs;
  const std::string out_id =
      poutputs.empty() ? std::string("default") : poutputs[0].id;
  const std::string out_stage =
      poutputs.empty()
          ? (pipe->execution_order().empty() ? std::string("pipeline")
                                             : pipe->execution_order().back())
          : poutputs[0].from;
  std::string out0_path = cfg.tracks_out_path;
  std::string out0_fmt;
  if (!poutputs.empty()) {
    if (out0_path.empty() && poutputs[0].kind != "memory" && !poutputs[0].path.empty()) {
      out0_path = poutputs[0].path;
      out0_fmt = poutputs[0].kind;
    }
  }
  if (!out0_path.empty()) {
    std::error_code fs_ec;
    const auto parent = std::filesystem::path(out0_path).parent_path();
    if (!parent.empty()) {
      std::filesystem::create_directories(parent, fs_ec);
    }
  }
  track_sink = std::make_shared<BackboneTrackSink>(
      state_pub.get(), out_stage, effective_run_id, out0_path, effective_out0_cols, out0_fmt);
  if (cfg.tracks_max_segment_bytes > 0ULL || cfg.tracks_max_segment_seconds > 0U ||
      cfg.tracks_max_retained_segments > 0U) {
    TrackRotationPolicy rot{};
    rot.max_segment_bytes = cfg.tracks_max_segment_bytes;
    rot.max_segment_seconds = cfg.tracks_max_segment_seconds;
    rot.max_retained_segments = cfg.tracks_max_retained_segments;
    track_sink->SetRotationPolicy(rot);
  }
  track_sink->SetPublishMinIntervalMs(cfg.telemetry_period_ms);
  {
    bool dual_wp = false;
    if (pipe->resolved_conditions().layer_tuning) {
      const auto& sm = pipe->resolved_conditions().layer_tuning->scorer_mode;
      if (sm == "dual_working_points" || sm == "dual") {
        dual_wp = true;
      }
    }
    for (const auto& st : pipe->config().stages) {
      const std::string qs = st.params.GetString("quality_scorer", "");
      const std::string tp = st.params.GetString("tier2_policy", "");
      if (qs == "dual_working_points" || qs == "dual" ||
          tp == "dual_working_points" || tp == "dual") {
        dual_wp = true;
        break;
      }
      if (!qs.empty() && qs != "dual_working_points" && qs != "dual") {
        dual_wp = false;
      }
    }
    track_sink->SetDualCategoryPublishing(dual_wp);
  }
  if (!pipe->AttachSink(out_id, track_sink, error_out)) {
    return 1;
  }

  for (std::size_t oi = 1U; oi < poutputs.size(); ++oi) {
    const auto& os = poutputs[oi];
    if (os.kind == "memory" || os.path.empty()) {
      continue;
    }
    std::error_code fs_ec;
    const auto parent = std::filesystem::path(os.path).parent_path();
    if (!parent.empty()) {
      std::filesystem::create_directories(parent, fs_ec);
    }
    auto sink = MakePipelineFileSink(os.path, os.kind, effective_run_id, os.columns);
    if (!pipe->AttachSink(os.id, sink, error_out)) {
      return 1;
    }
    extra_sinks.push_back(std::move(sink));
  }

  const std::size_t n_layers =
      (pipe->resolved_conditions().geometry &&
       pipe->resolved_conditions().geometry->layer_count() > 0U)
          ? pipe->resolved_conditions().geometry->layer_count()
          : 3U;

  auto qc_engine = std::make_shared<muon::qc::QcEngine>();
  {
    muon::qc::QcProfile qprof{};
    std::string qerr;
    if (!muon::qc::LoadQcProfile(cfg.qc_profile, qprof, qerr, MUON_DEFAULT_QC_CONFIGS_DIR)) {
      qprof = muon::qc::QcProfile{};
    }
    if (qc_engine->Configure(qprof, pipe->resolved_conditions(), pipe->schema(), qerr)) {
      const std::uint64_t geom_epoch =
          pipe->resolved_conditions().layer_tuning
              ? std::max<std::uint64_t>(
                    1U, pipe->resolved_conditions().layer_tuning->tuning_epoch_id)
              : 1U;
      qc_engine->SetRunMetadata(effective_run_id, "", 0U, geom_epoch);
    } else {
      qc_engine.reset();
    }
  }

  telemetry_sink = std::make_unique<BackboneTelemetrySink>(
      state_pub.get(), pipe->config().name, effective_run_id, cfg.metrics_out_path);
  telemetry_sink->SetLayerCount(n_layers);
  telemetry_sink->SetQcEngine(qc_engine);
  telemetry_sink->SetSlabStatsCallback(
      [slab_source]() { return slab_source ? slab_source->Stats() : SlabSourceStats{}; });
  track_sink->SetExpectedLayers(n_layers);
  track_sink->SetQcEngine(qc_engine);
  track_sink->SetCleanTrackCallback(
      [&](std::uint64_t clean) { telemetry_sink->AddCleanTracks(clean); });
  track_sink->SetSixPlaneTrackCallback(
      [&](std::uint64_t six_p) { telemetry_sink->AddSixPlaneTracks(six_p); });
  track_sink->SetWorkingPointTrackCallback(
      [&](std::uint64_t t1, std::uint64_t t2, std::uint64_t t2_guard) {
        telemetry_sink->AddWorkingPointTracks(t1, t2, t2_guard);
      });
  track_sink->SetLayerClusterVecCallback(
      [&](const std::vector<std::uint64_t>& counts) {
        telemetry_sink->AddLayerClustersVec(counts);
      });
  recording_mgr = std::make_unique<StageRecordingManager>(
      *pipe, effective_run_id, tap_bridge.get(), telemetry_sink.get(), state_pub.get());
  telemetry_sink->SetTapFrameHook(
      [&](std::string_view stage_id, const muon::edm::FrameLease& lease) {
        if (recording_mgr) {
          recording_mgr->OnTapFrame(stage_id, lease);
        }
      });
  pipe->SetTelemetrySink(telemetry_sink.get());

  if (tap_bridge) {
    tap_bridge->AttachPipeline(*pipe);
  }

  if (!cfg.rpc_endpoint.empty() && cfg.rpc_endpoint != "none") {
    rpc_host = std::make_unique<muon::bb::NodeHost>(bb_ctx);
    auto& ep = rpc_host->add_endpoint("online_pipe_rpc", cfg.rpc_endpoint);
    ep.register_handler<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
        "pipeline", "GetStatus",
        [&](const muon::bb::RpcContext&,
            const muon::v1::GetStatusRequest&,
            muon::v1::PipelineMetricsSnapshot& rep) {
          if (shutting_down.load(std::memory_order_acquire) || !telemetry_sink) {
            return muon::bb::RpcStatus::Error(503, "SHUTTING_DOWN", "online_pipe shutting down");
          }
          rep = telemetry_sink->BuildSnapshot(*pipe);
          return muon::bb::RpcStatus::Ok();
        });
    ep.register_handler<muon::v1::ConfigureTapRequest, muon::v1::CommandResponse>(
        "pipeline", "ConfigureTap",
        [&](const muon::bb::RpcContext&,
            const muon::v1::ConfigureTapRequest& req,
            muon::v1::CommandResponse& rep) {
          if (shutting_down.load(std::memory_order_acquire) || !tap_bridge) {
            rep.set_accepted(false);
            rep.set_error_code("STATE_BUS_DISABLED");
            rep.set_message("state-pub is disabled or shutting down");
            return muon::bb::RpcStatus::Ok();
          }
          tap_bridge->ConfigureTap(req, rep);
          return muon::bb::RpcStatus::Ok();
        });
    ep.register_handler<muon::v1::RecordStageRequest, muon::v1::RecordStageStatus>(
        "pipeline", "RecordStage",
        [&](const muon::bb::RpcContext&,
            const muon::v1::RecordStageRequest& req,
            muon::v1::RecordStageStatus& rep) {
          if (shutting_down.load(std::memory_order_acquire) || !recording_mgr) {
            rep.set_ok(false);
            rep.set_message("online_pipe shutting down");
            return muon::bb::RpcStatus::Ok();
          }
          rep = recording_mgr->HandleRecordStage(req);
          return muon::bb::RpcStatus::Ok();
        });
    ep.register_handler<muon::v1::GetStatusRequest, muon::v1::GetRecordingsResponse>(
        "pipeline", "GetRecordings",
        [&](const muon::bb::RpcContext&,
            const muon::v1::GetStatusRequest&,
            muon::v1::GetRecordingsResponse& rep) {
          if (shutting_down.load(std::memory_order_acquire) || !recording_mgr) {
            return muon::bb::RpcStatus::Error(503, "SHUTTING_DOWN", "online_pipe shutting down");
          }
          rep = recording_mgr->SnapshotRecordings();
          return muon::bb::RpcStatus::Ok();
        });
    ep.register_handler<muon::v1::PipelineStopRequest, muon::v1::CommandResponse>(
        "pipeline", "Stop",
        [&](const muon::bb::RpcContext&,
            const muon::v1::PipelineStopRequest& req,
            muon::v1::CommandResponse& rep) {
          stop_bg.store(true, std::memory_order_release);
          slab_source->RequestStop();
          rep.set_accepted(true);
          rep.set_state("stopping");
          rep.set_action_summary(req.has_reason() ? req.reason() : std::string("stop requested"));
          rep.set_health(muon::v1::HEALTH_OK);
          return muon::bb::RpcStatus::Ok();
        });
    rpc_host->start_all();
  }

  // Optional replay handshake (for --pattern pubsub + muon_replay --wait-subscribers).
  if (!cfg.replay_state_endpoint.empty()) {
    replay_state_sub = std::make_unique<muon::bb::StateSubscriber>(bb_ctx, cfg.replay_state_endpoint);
    replay_state_sub->subscribe("daq/status");
    replay_state_sub->start();
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
  }
  std::string daq_state_ep = cfg.daq_state_endpoint;
  if (daq_state_ep.empty() && cfg.slab_endpoint == "ipc:///tmp/muon_daq_raw.ipc") {
    daq_state_ep = "ipc:///tmp/muon_daq_state.ipc";
  }
  if (!daq_state_ep.empty() && daq_state_ep != "none" && cfg.run_id.empty()) {
    daq_state_sub = std::make_unique<muon::bb::StateSubscriber>(bb_ctx, daq_state_ep);
    daq_state_sub->subscribe("daq/status");
    daq_state_sub->set_handler([&](std::string_view topic, std::string_view payload) {
      if (topic != "daq/status") return;
      muon::v1::DaqStatus ds;
      if (muon::bb::StateSubscriber::parse_proto(payload, ds) && !ds.run_id().empty()) {
        if (telemetry_sink) telemetry_sink->SetRunId(ds.run_id());
        if (track_sink) track_sink->SetRunId(ds.run_id());
      }
    });
    daq_state_sub->start();
  }
  if (!cfg.replay_rpc_endpoint.empty()) {
    muon::bb::RpcClient cli(bb_ctx, cfg.replay_rpc_endpoint);
    muon::v1::ReplaySimpleRequest req;
    req.set_reason("muon_online_pipe");
    muon::bb::RpcCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(1000);
    (void)cli.call<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
        "replay", "SubscribeReady", req, ropts);
  }

  muon::backbone::DaemonLogOptions log_opts{};
  log_opts.log_file = cfg.log_file;
  log_opts.level = cfg.log_level;
  log_opts.quiet = cfg.quiet;
  auto* logger = muon::backbone::InitDaemonLogging("muon_online_pipe", log_opts);
  LOG_INFO(logger, "muon_online_pipe running topology={} slab={} run_id={}",
           pipe->config().name, cfg.slab_endpoint, effective_run_id);
  (void)muon::backbone::SdNotifyReady("running");
  const long wd_ms = muon::backbone::SdWatchdogIntervalMs();
  const long ping_every_ms = (wd_ms > 0L) ? std::max(500L, wd_ms / 2L) : 0L;
  auto last_wd_ping = std::chrono::steady_clock::now();

  bg_thread = std::thread([&]() {
    auto next_pub = std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(std::max<std::uint32_t>(cfg.telemetry_period_ms, 50U));
    bool stop_dispatched = false;
    while (!stop_bg.load(std::memory_order_acquire)) {
      if (!stop_dispatched && external_stop_flag != nullptr && *external_stop_flag != 0) {
        slab_source->RequestStop();
        stop_dispatched = true;
      }
      if (!stop_dispatched && recording_mgr) {
        recording_mgr->ServicePeriodic();
      }
      const auto now = std::chrono::steady_clock::now();
      if (!stop_dispatched && now >= next_pub) {
        telemetry_sink->PublishSnapshot(*pipe);
        next_pub = now + std::chrono::milliseconds(
                             std::max<std::uint32_t>(cfg.telemetry_period_ms, 50U));
      }
      if (ping_every_ms > 0L &&
          std::chrono::duration_cast<std::chrono::milliseconds>(now - last_wd_ping).count() >=
              ping_every_ms) {
        (void)muon::backbone::SdNotifyWatchdog();
        last_wd_ping = now;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
  });

  if (!cfg.quiet) {
    std::cerr << "muon_online_pipe running topology=" << pipe->config().name
              << " slab=" << cfg.slab_endpoint
              << " batch_frames=" << scfg.frames_per_batch
              << " stop_on_eos=" << (cfg.stop_on_eos ? "true" : "false")
              << std::endl;
  }

  const bool run_ok = pipe->Run(error_out);
  LOG_INFO(logger, "muon_online_pipe stopping run_ok={}", run_ok);
  (void)muon::backbone::SdNotifyStopping("stopping");

  stop_bg.store(true, std::memory_order_release);
  if (bg_thread.joinable()) {
    bg_thread.join();
  }

  if (telemetry_sink) {
    telemetry_sink->SetTapFrameHook({});
  }
  if (recording_mgr) {
    recording_mgr->ShutdownAll();
  }
  telemetry_sink->PublishSnapshot(*pipe);
  if (state_pub && state_pub->is_running()) {
    // Allow Backbone actor thread to flush final LVC metrics/tracks over ZMQ before teardown.
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  std::string flush_err;
  if (!telemetry_sink->Flush(pipe.get(), flush_err) && run_ok) {
    error_out = flush_err;
    return 1;
  }

  return run_ok ? 0 : 1;
}

}  // namespace muon::online
