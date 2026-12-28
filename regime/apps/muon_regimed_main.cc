#include <CLI/CLI.hpp>

#include <asio/io_context.hpp>
#include <asio/signal_set.hpp>
#include <asio/steady_timer.hpp>

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <nlohmann/json.hpp>

#include "muon/backbone/backbone.hh"
#include "muon/instrument/cli_config_env.hh"
#include "muon/regime/regime_engine.hh"
#include "muon/regime/regime_server.hh"
#include "muon/regime/regime_store.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/regime.pb.h"
#include "muon/v1/telemetry.pb.h"
#include "muon/v1/vibration.pb.h"

namespace {

using Json = nlohmann::json;

muon::regime::SignalObservation VibProtoToObservation(const muon::v1::VibrationStatus& vs,
                                                      std::string default_src,
                                                      std::uint64_t now_utc_ns) {
  muon::regime::SignalObservation obs{};
  const auto& s = vs.sample();
  obs.source_id = !s.instance_id().empty() ? s.instance_id()
                  : !vs.identity().instance_id().empty() ? vs.identity().instance_id()
                                                         : std::move(default_src);
  obs.origin_tier = muon::regime::OriginTier::kExternalSensor;
  obs.event_time_utc_ns =
      (s.observed_at().utc_ns() != 0ULL) ? s.observed_at().utc_ns() : now_utc_ns;
  obs.ingested_at_utc_ns = now_utc_ns;
  const Json payload = {
      {"zone", s.zone()},
      {"vel_norm_mm_s", s.vel_norm_mm_s()},
      {"peak_g", s.peak_g()},
      {"dynamic_rms_g", s.dynamic_rms_g()},
      {"shock_detected", s.shock_detected()},
      {"dom_freq_hz", {{"x", s.dom_freq_hz().x()}, {"y", s.dom_freq_hz().y()}, {"z", s.dom_freq_hz().z()}}},
  };
  obs.payload_json = payload.dump();
  return obs;
}

muon::regime::SignalObservation PipeProtoToObservation(const muon::v1::PipelineMetricsSnapshot& snap,
                                                       std::uint64_t now_utc_ns) {
  muon::regime::SignalObservation obs{};
  obs.source_id = snap.pipeline_name().empty() ? std::string{"muon-piped"}
                                               : snap.pipeline_name();
  obs.origin_tier = muon::regime::OriginTier::kMuonIntrinsic;
  obs.event_time_utc_ns =
      (snap.observed_at().utc_ns() != 0ULL) ? snap.observed_at().utc_ns() : now_utc_ns;
  obs.ingested_at_utc_ns = now_utc_ns;
  double coherent_rate_hz = 0.0;
  std::uint64_t coherent_count = 0U;
  for (const auto& st : snap.stages()) {
    auto it = st.custom_gauges().find("coherent_burst_rate_hz");
    if (it != st.custom_gauges().end()) {
      coherent_rate_hz = std::max(coherent_rate_hz, it->second);
    }
    auto cit = st.custom_gauges().find("coherent_burst_count");
    if (cit != st.custom_gauges().end() && cit->second > 0.0) {
      coherent_count = std::max<std::uint64_t>(
          coherent_count, static_cast<std::uint64_t>(cit->second));
    }
  }
  const Json payload = {
      {"run_id", snap.run_id()},
      {"total_frames", snap.total_frames()},
      {"event_rate_hz", snap.event_rate_hz()},
      {"track_rate_hz", snap.track_rate_hz()},
      {"coherent_burst_rate_hz", coherent_rate_hz},
      {"coherent_burst_count", coherent_count},
  };
  obs.payload_json = payload.dump();
  return obs;
}

}  // namespace

int main(int argc, char** argv) {
  std::string db_dir = "/tmp/muon-regimed";
  std::string rpc_ep = "ipc:///tmp/muon-regime.control.ipc";
  std::string state_ep = "ipc:///tmp/muon-regime.state.ipc";
  std::string pipe_rpc_ep;
  std::string vib_ext_rpc_ep;
  std::string vib_int_rpc_ep;
  std::vector<std::string> state_sub_eps;
  std::uint32_t poll_ms = 500U;

  muon::regime::RegimeEngineConfig eng_cfg{};
  muon::regime::RegimeServerConfig srv_cfg{};

  CLI::App app{"muon-regimed - Operational Context & TBM Ring Backfill Service (Backbone)"};
  muon::instrument::ConfigureCliConfigFile(
      app, "--config", "MUON_REGIMED_CONFIG", "Read CLI options from INI/TOML config file", argc,
      argv);
  app.add_option("--db-dir", db_dir, "SQLite WAL directory for regime.db")
      ->envname("MUON_REGIME_DB_DIR");
  auto* opt_control =
      app.add_option("--control-endpoint,--rpc-endpoint", rpc_ep,
                     "Backbone ControlBus bind endpoint")
          ->envname("MUON_REGIME_CONTROL");
  auto* opt_state =
      app.add_option("--state-endpoint", state_ep, "Backbone StateBus XPUB endpoint")
          ->envname("MUON_REGIME_STATE");
  app.add_option("--pipe-control,--pipe-rpc,--dqm-rpc", pipe_rpc_ep,
                 "Optional muon-piped ControlBus endpoint to poll")
      ->envname("MUON_PIPE_CONTROL");
  app.add_option("--vib-ext-control,--vib-ext-rpc", vib_ext_rpc_ep,
                 "Optional external vibration domain ControlBus endpoint")
      ->envname("MUON_VIB_EXT_CONTROL");
  app.add_option("--vib-int-control,--vib-int-rpc", vib_int_rpc_ep,
                 "Optional internal vibration domain ControlBus endpoint")
      ->envname("MUON_VIB_INT_CONTROL");
  app.add_option("--state-sub", state_sub_eps,
                 "Optional StateBus XPUB endpoint(s) to subscribe (repeatable)")
      ->envname("MUON_REGIME_STATE_SUB");
  app.add_option("--campaign-id", eng_cfg.campaign_id, "Active campaign ID")
      ->envname("MUON_CAMPAIGN_ID");
  app.add_option("--instance-id", eng_cfg.instance_id, "Service instance ID")
      ->envname("MUON_REGIME_INSTANCE_ID");
  app.add_option("--poll-ms", poll_ms, "Standalone Asio polling/holdover interval (ms)")
      ->envname("MUON_REGIME_POLL_MS");

  CLI11_PARSE(app, argc, argv);

  if (const char* env_ipc_dir = std::getenv("MUON_IPC_DIR");
      env_ipc_dir != nullptr && env_ipc_dir[0] != '\0') {
    std::string dir(env_ipc_dir);
    while (dir.size() > 1U && dir.back() == '/') {
      dir.pop_back();
    }
    if (opt_control->count() == 0U) {
      rpc_ep = "ipc://" + dir + "/muon-regime.control.ipc";
    }
    if (opt_state->count() == 0U) {
      state_ep = "ipc://" + dir + "/muon-regime.state.ipc";
    }
  }

  poll_ms = std::max<std::uint32_t>(50U, poll_ms);
  srv_cfg.rpc_endpoint = rpc_ep;
  srv_cfg.state_endpoint = state_ep;
  srv_cfg.instance_id = eng_cfg.instance_id;

  muon::regime::RegimeStore store;
  std::string db_err;
  if (!store.Open(db_dir, db_err)) {
    std::cerr << "failed to open RegimeStore at " << db_dir << ": " << db_err << "\n";
    return 1;
  }

  muon::regime::RegimeEngine engine(eng_cfg, &store);

  muon::regime::RegimeServerCallbacks cb{};
  cb.get_status = [&engine]() { return engine.SnapshotStatus(); };
  cb.ingest_observations = [&engine](const std::vector<muon::regime::SignalObservation>& batch) {
    return engine.IngestObservations(batch);
  };
  cb.ingest_observations_with_mode =
      [&engine](const std::vector<muon::regime::SignalObservation>& batch,
                bool replay_mode,
                std::uint64_t ref_utc_ns) {
        return engine.IngestObservations(batch, replay_mode, ref_utc_ns);
      };
  cb.get_backfill = [&engine](std::uint64_t since_id, std::size_t limit) {
    return engine.DrainOrQueryBackfill(since_id, limit);
  };
  cb.query_backfill =
      [&engine](std::uint64_t start_utc_ns, std::uint64_t end_utc_ns, std::size_t limit) {
        return engine.QueryBackfillWindow(start_utc_ns, end_utc_ns, limit);
      };
  cb.get_openmetrics = [&engine]() { return engine.RenderOpenMetrics(); };

  auto server = muon::regime::MakeBackboneRegimeServer(srv_cfg, std::move(cb));
  engine.AttachServer(server.get());

  std::string srv_err;
  if (!server->Start(srv_err)) {
    std::cerr << "failed to start regime server: " << srv_err << "\n";
    return 1;
  }

  muon::backbone::BackboneContext cli_ctx(1);
  std::unique_ptr<muon::backbone::ControlClient> vib_ext_cli;
  std::unique_ptr<muon::backbone::ControlClient> vib_int_cli;
  std::unique_ptr<muon::backbone::ControlClient> pipe_cli;
  if (!vib_ext_rpc_ep.empty()) {
    vib_ext_cli = std::make_unique<muon::backbone::ControlClient>(cli_ctx, vib_ext_rpc_ep);
  }
  if (!vib_int_rpc_ep.empty()) {
    vib_int_cli = std::make_unique<muon::backbone::ControlClient>(cli_ctx, vib_int_rpc_ep);
  }
  if (!pipe_rpc_ep.empty()) {
    pipe_cli = std::make_unique<muon::backbone::ControlClient>(cli_ctx, pipe_rpc_ep);
  }

  std::mutex sub_buf_mu;
  std::vector<muon::regime::SignalObservation> sub_buffer;
  std::vector<std::unique_ptr<muon::backbone::StateSubscriber>> subs;
  for (const auto& sep : state_sub_eps) {
    if (sep.empty()) continue;
    auto sub = std::make_unique<muon::backbone::StateSubscriber>(cli_ctx, sep);
    sub->subscribe("state/domain/vibration/");
    sub->subscribe("state/pipeline/metrics");
    sub->set_handler([&](std::string_view topic, std::string_view payload) {
      const std::uint64_t now_utc = muon::regime::RegimeEngine::NowUtcNs();
      if (topic.rfind("state/domain/vibration/", 0U) == 0U) {
        muon::v1::VibrationStatus vs;
        if (muon::backbone::StateSubscriber::parse_proto(payload, vs)) {
          auto obs = VibProtoToObservation(vs, std::string(topic), now_utc);
          std::lock_guard<std::mutex> lk(sub_buf_mu);
          sub_buffer.push_back(std::move(obs));
        }
      } else if (topic == "state/pipeline/metrics") {
        muon::v1::PipelineMetricsSnapshot snap;
        if (muon::backbone::StateSubscriber::parse_proto(payload, snap)) {
          auto obs = PipeProtoToObservation(snap, now_utc);
          std::lock_guard<std::mutex> lk(sub_buf_mu);
          sub_buffer.push_back(std::move(obs));
        }
      }
    });
    sub->start();
    subs.push_back(std::move(sub));
  }

  std::cout << "muon-regimed control=" << server->rpc_endpoint()
            << " state=" << server->state_endpoint()
            << " db=" << store.db_path()
            << " campaign=" << eng_cfg.campaign_id << std::endl;

  // Strictly Standalone Asio steady_timer (CLOCK_MONOTONIC) for upstream polling & holdover ticks!
  asio::io_context io_ctx;
  asio::steady_timer poll_timer(io_ctx);

  std::function<void()> schedule_poll;
  schedule_poll = [&]() {
    poll_timer.expires_after(std::chrono::milliseconds(poll_ms));
    poll_timer.async_wait([&](const asio::error_code& ec) {
      if (ec) return;
      const std::uint64_t now_utc = muon::regime::RegimeEngine::NowUtcNs();
      const std::uint64_t now_mono = muon::regime::RegimeEngine::NowMonoNs();

      std::vector<muon::regime::SignalObservation> polled;
      {
        std::lock_guard<std::mutex> lk(sub_buf_mu);
        polled.swap(sub_buffer);
      }

      muon::v1::GetStatusRequest req;
      req.set_request_id("regimed-poll");
      muon::backbone::ControlCallOptions ropts{};
      ropts.timeout = std::chrono::milliseconds(250);

      if (vib_ext_cli) {
        const auto res = vib_ext_cli->call<muon::v1::GetStatusRequest, muon::v1::VibrationStatus>(
            "vibration/external", "GetStatus", req, ropts);
        if (res.status.ok) {
          polled.push_back(VibProtoToObservation(res.reply, "vibration/external", now_utc));
        }
      }
      if (vib_int_cli) {
        const auto res = vib_int_cli->call<muon::v1::GetStatusRequest, muon::v1::VibrationStatus>(
            "vibration/internal", "GetStatus", req, ropts);
        if (res.status.ok) {
          polled.push_back(VibProtoToObservation(res.reply, "vibration/internal", now_utc));
        }
      }
      if (pipe_cli) {
        const auto res =
            pipe_cli->call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
                "pipeline", "GetStatus", req, ropts);
        if (res.status.ok) {
          polled.push_back(PipeProtoToObservation(res.reply, now_utc));
        }
      }

      if (!polled.empty()) {
        engine.IngestObservations(polled);
        server->PublishCurrentStatus();
      } else {
        engine.Tick(now_utc, now_mono);
      }
      schedule_poll();
    });
  };
  schedule_poll();

  asio::signal_set signals(io_ctx, SIGINT, SIGTERM);
  signals.async_wait([&](const asio::error_code&, int) {
    poll_timer.cancel();
    io_ctx.stop();
  });

  io_ctx.run();

  for (auto& s : subs) {
    if (s) s->stop();
  }
  if (vib_ext_cli) vib_ext_cli->stop();
  if (vib_int_cli) vib_int_cli->stop();
  if (pipe_cli) pipe_cli->stop();
  cli_ctx.shutdown();
  server->Stop();
  store.Close();
  return 0;
}
