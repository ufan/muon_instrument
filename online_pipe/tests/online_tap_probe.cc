#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include <CLI/CLI.hpp>

#include "muon/backbone/backbone.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/telemetry.pb.h"

int main(int argc, char** argv) {
  std::string state_ep = "ipc:///tmp/muon_pipe_state.ipc";
  std::string rpc_ep = "ipc:///tmp/muon_pipe_rpc.ipc";
  std::vector<std::string> tap_stages = {"cm_filter", "cluster_finder"};
  int min_samples_per_stage = 3;
  int timeout_ms = 15000;

  CLI::App app{"online_tap_probe - Dynamic StateSubscriber Intermediate NodeTap Verifier"};
  app.add_option("--state-ep", state_ep, "muon_online_pipe StatePublisher endpoint");
  app.add_option("--rpc-ep", rpc_ep, "muon_online_pipe RPC endpoint");
  app.add_option("--stage", tap_stages, "Stage(s) to subscribe dynamically via tap/pipeline/<stage>");
  app.add_option("--min-samples", min_samples_per_stage, "Min PipelineTapSample msgs per stage");
  app.add_option("--timeout-ms", timeout_ms, "Overall verification timeout ms");
  CLI11_PARSE(app, argc, argv);

  muon::bb::BackboneContext ctx(1);
  muon::bb::StateSubscriber sub(ctx, state_ep);
  sub.subscribe("pipeline/metrics");
  for (const auto& s : tap_stages) {
    sub.subscribe("tap/pipeline/" + s);
  }

  std::atomic<int> metrics_seen{0};
  std::atomic<int> cm_seen{0};
  std::atomic<int> cluster_seen{0};
  std::atomic<int> other_seen{0};
  std::atomic<int> post_unsub_tap_seen{0};
  std::atomic<bool> unsubscribed{false};
  std::atomic<bool> valid_cm_digis{false};
  std::atomic<bool> valid_clusters{false};

  sub.set_handler([&](std::string_view topic, std::string_view payload) {
    if (topic == "pipeline/metrics") {
      muon::v1::PipelineMetricsSnapshot m;
      if (muon::bb::StateSubscriber::parse_proto(payload, m)) {
        metrics_seen.fetch_add(1, std::memory_order_relaxed);
      }
      return;
    }
    if (topic.rfind("tap/pipeline/", 0) == 0) {
      muon::v1::PipelineTapSample sample;
      if (!muon::bb::StateSubscriber::parse_proto(payload, sample) ||
          sample.stage_id().empty() || sample.seq_id() == 0U ||
          sample.observed_at().utc_ns() == 0U) {
        return;
      }
      if (unsubscribed.load(std::memory_order_acquire)) {
        post_unsub_tap_seen.fetch_add(1, std::memory_order_relaxed);
      }
      if (topic == "tap/pipeline/cm_filter") {
        cm_seen.fetch_add(1, std::memory_order_relaxed);
        if (sample.digis_size() > 0) {
          valid_cm_digis.store(true, std::memory_order_relaxed);
        }
      } else if (topic == "tap/pipeline/cluster_finder" || topic == "tap/pipeline/strip_cluster") {
        cluster_seen.fetch_add(1, std::memory_order_relaxed);
        if (sample.clusters_size() > 0) {
          valid_clusters.store(true, std::memory_order_relaxed);
        }
      } else {
        other_seen.fetch_add(1, std::memory_order_relaxed);
      }
    }
  });
  sub.start();

  // Wait for both intermediate taps to deliver valid PipelineTapSample payloads while streaming
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    if (cm_seen.load(std::memory_order_relaxed) >= min_samples_per_stage &&
        cluster_seen.load(std::memory_order_relaxed) >= min_samples_per_stage) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }

  // Verify mid-stream RPC GetStatus sees both taps dynamically enabled
  bool saw_both_enabled_via_rpc = false;
  if (!rpc_ep.empty() && rpc_ep != "none") {
    muon::bb::RpcClient rpc(ctx, rpc_ep);
    muon::v1::CommandRequest req;
    req.set_command("GetStatus");
    muon::bb::RpcCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(1500);
    const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::PipelineMetricsSnapshot>(
        "pipeline", "GetStatus", req, ropts);
    if (res.status.ok) {
      bool cm_on = false;
      bool cl_on = false;
      for (const auto& st : res.reply.stages()) {
        auto it = st.custom_gauges().find("tap_enabled");
        if (it != st.custom_gauges().end() && it->second > 0.5) {
          if (st.stage_id() == "cm_filter") cm_on = true;
          if (st.stage_id() == "strip_cluster") cl_on = true;
        }
      }
      saw_both_enabled_via_rpc = cm_on && cl_on;
    }
  }

  const int cm_before_unsub = cm_seen.load();
  const int cl_before_unsub = cluster_seen.load();

  // Unsubscribe dynamically mid-stream and verify XPUB disables both taps cleanly!
  unsubscribed.store(true, std::memory_order_release);
  for (const auto& s : tap_stages) {
    sub.unsubscribe("tap/pipeline/" + s);
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(250));

  bool saw_both_disabled_via_rpc = false;
  if (!rpc_ep.empty() && rpc_ep != "none") {
    muon::bb::RpcClient rpc(ctx, rpc_ep);
    muon::v1::CommandRequest req;
    req.set_command("GetStatus");
    muon::bb::RpcCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(1500);
    const auto res = rpc.call<muon::v1::CommandRequest, muon::v1::PipelineMetricsSnapshot>(
        "pipeline", "GetStatus", req, ropts);
    if (res.status.ok) {
      bool any_on = false;
      for (const auto& st : res.reply.stages()) {
        auto it = st.custom_gauges().find("tap_enabled");
        if (it != st.custom_gauges().end() && it->second > 0.5) {
          any_on = true;
        }
      }
      saw_both_disabled_via_rpc = !any_on;
    }
  }

  sub.stop();
  ctx.shutdown();

  std::cout << "online_tap_probe summary:"
            << " metrics=" << metrics_seen.load()
            << " cm_samples=" << cm_before_unsub
            << " cluster_samples=" << cl_before_unsub
            << " valid_cm_digis=" << valid_cm_digis.load()
            << " valid_clusters=" << valid_clusters.load()
            << " rpc_enabled_midstream=" << saw_both_enabled_via_rpc
            << " rpc_disabled_after_unsub=" << saw_both_disabled_via_rpc
            << " post_unsub_leaked=" << post_unsub_tap_seen.load()
            << "\n";

  if (cm_before_unsub < min_samples_per_stage || cl_before_unsub < min_samples_per_stage ||
      !valid_cm_digis.load() || !valid_clusters.load() || !saw_both_enabled_via_rpc ||
      !saw_both_disabled_via_rpc) {
    return EXIT_FAILURE;
  }
  return EXIT_SUCCESS;
}
