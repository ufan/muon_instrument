#include "muon/online_pipe/online_pipe_app.hh"

#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <utility>

#include "muon/backbone/backbone.hh"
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
#include "muon/v1/telemetry.pb.h"

namespace muon::online {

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

  const bool need_cond_override = !cfg.site_config_dir.empty() || !cfg.detector.empty() ||
                                  !cfg.pedestal_csv.empty() || !cfg.gain_csv.empty() ||
                                  !cfg.run_id.empty();
  if (need_cond_override) {
    auto cb = pcfg.conditions;
    if (!cfg.site_config_dir.empty()) {
      cb.site_config_dir = cfg.site_config_dir;
      cb.geometry.reset();
      cb.channel_map.reset();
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
  std::unique_ptr<muon::bb::NodeHost> rpc_host;
  std::unique_ptr<muon::bb::StateSubscriber> replay_state_sub;
  std::atomic<bool> stop_bg{false};
  std::atomic<bool> shutting_down{false};
  std::thread bg_thread;
  std::shared_ptr<BackboneSlabSource> slab_source;

  struct ShutdownGuard {
    std::atomic<bool>& stop_bg;
    std::atomic<bool>& shutting_down;
    std::thread& bg_thread;
    std::shared_ptr<BackboneSlabSource>& slab_source;
    std::shared_ptr<BackboneTapBridge>& tap_bridge;
    std::unique_ptr<muon::bb::StateSubscriber>& replay_state_sub;
    std::unique_ptr<muon::bb::NodeHost>& rpc_host;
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
      if (tap_bridge) {
        tap_bridge->DetachPipeline();
      }
      if (replay_state_sub) {
        replay_state_sub->stop();
      }
      if (state_pub) {
        state_pub->stop();
      }
      bb_ctx.shutdown();
    }
  } guard{stop_bg, shutting_down, bg_thread, slab_source, tap_bridge, replay_state_sub, rpc_host,
          state_pub, bb_ctx};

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

  // Primary terminal output sink: StatePublisher ("pipeline/tracks") + optional file sink.
  const std::string out_id =
      pipe->config().outputs.empty() ? std::string("default") : pipe->config().outputs[0].id;
  const std::string out_stage =
      pipe->config().outputs.empty()
          ? (pipe->execution_order().empty() ? std::string("pipeline")
                                             : pipe->execution_order().back())
          : pipe->config().outputs[0].from;
  track_sink = std::make_shared<BackboneTrackSink>(
      state_pub.get(), out_stage, effective_run_id, cfg.tracks_out_path);
  if (!pipe->AttachSink(out_id, track_sink, error_out)) {
    return 1;
  }

  telemetry_sink = std::make_unique<BackboneTelemetrySink>(
      state_pub.get(), pipe->config().name, effective_run_id, cfg.metrics_out_path);
  pipe->SetTelemetrySink(telemetry_sink.get());

  if (tap_bridge) {
    tap_bridge->AttachPipeline(*pipe);
  }

  if (!cfg.rpc_endpoint.empty() && cfg.rpc_endpoint != "none") {
    rpc_host = std::make_unique<muon::bb::NodeHost>(bb_ctx);
    auto& ep = rpc_host->add_endpoint("online_pipe_rpc", cfg.rpc_endpoint);
    ep.register_handler<muon::v1::CommandRequest, muon::v1::PipelineMetricsSnapshot>(
        "pipeline", "GetStatus",
        [&](const muon::bb::RpcContext&,
            const muon::v1::CommandRequest&,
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
    ep.register_handler<muon::v1::CommandRequest, muon::v1::CommandResponse>(
        "pipeline", "Stop",
        [&](const muon::bb::RpcContext&,
            const muon::v1::CommandRequest& req,
            muon::v1::CommandResponse& rep) {
          stop_bg.store(true, std::memory_order_release);
          slab_source->RequestStop();
          rep.set_request_id(req.request_id());
          rep.set_accepted(true);
          rep.set_state("stopping");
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
  if (!cfg.replay_rpc_endpoint.empty()) {
    muon::bb::RpcClient cli(bb_ctx, cfg.replay_rpc_endpoint);
    muon::v1::CommandRequest req;
    req.set_command("SubscribeReady");
    muon::bb::RpcCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(1000);
    (void)cli.call<muon::v1::CommandRequest, muon::v1::CommandResponse>(
        "replay", "SubscribeReady", req, ropts);
  }

  bg_thread = std::thread([&]() {
    auto next_pub = std::chrono::steady_clock::now() +
                    std::chrono::milliseconds(std::max<std::uint32_t>(cfg.telemetry_period_ms, 50U));
    while (!stop_bg.load(std::memory_order_acquire)) {
      if (external_stop_flag != nullptr && *external_stop_flag != 0) {
        slab_source->RequestStop();
        break;
      }
      const auto now = std::chrono::steady_clock::now();
      if (now >= next_pub) {
        telemetry_sink->PublishSnapshot(*pipe);
        next_pub = now + std::chrono::milliseconds(
                             std::max<std::uint32_t>(cfg.telemetry_period_ms, 50U));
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

  stop_bg.store(true, std::memory_order_release);
  if (bg_thread.joinable()) {
    bg_thread.join();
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
