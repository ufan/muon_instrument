#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <CLI/CLI.hpp>

#include "muon/backbone/backbone.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/telemetry.pb.h"

namespace {

bool MatchesStageTopic(std::string_view req_stage, std::string_view topic) noexcept {
  if (topic == std::string("tap/pipeline/") + std::string(req_stage)) return true;
  if (req_stage == "cluster_finder" && topic == "tap/pipeline/strip_cluster") return true;
  if (req_stage == "strip_cluster" && topic == "tap/pipeline/cluster_finder") return true;
  return false;
}

bool MatchesStageId(std::string_view req_stage, std::string_view actual_id) noexcept {
  if (req_stage == actual_id) return true;
  if ((req_stage == "cluster_finder" || req_stage == "strip_cluster") &&
      (actual_id == "cluster_finder" || actual_id == "strip_cluster")) {
    return true;
  }
  return false;
}

}  // namespace

int main(int argc, char** argv) {
  std::string state_ep = "ipc:///tmp/muon-pipe.state.ipc";
  std::string rpc_ep = "ipc:///tmp/muon-pipe.control.ipc";
  std::vector<std::string> tap_stages = {"cm_filter", "cluster_finder"};
  int min_samples_per_stage = 3;
  int timeout_ms = 15000;

  CLI::App app{"online_tap_probe - Dynamic StateSubscriber Intermediate NodeTap Verifier"};
  app.add_option("--state-ep", state_ep, "muon-piped StatePublisher endpoint");
  app.add_option("--rpc-ep", rpc_ep, "muon-piped ControlBus endpoint");
  app.add_option("--stage", tap_stages, "Stage(s) to subscribe dynamically via tap/pipeline/<stage>");
  app.add_option("--min-samples", min_samples_per_stage, "Min PipelineTapSample msgs per stage");
  app.add_option("--timeout-ms", timeout_ms, "Overall verification timeout ms");
  CLI11_PARSE(app, argc, argv);

  muon::backbone::BackboneContext ctx(1);
  muon::backbone::StateSubscriber sub(ctx, state_ep);
  sub.subscribe("state/pipeline/metrics");
  for (const auto& s : tap_stages) {
    sub.subscribe("tap/pipeline/" + s);
  }

  std::atomic<int> metrics_seen{0};
  std::mutex stats_mu;
  std::map<std::string, int> stage_samples;
  std::map<std::string, bool> stage_has_payload;
  for (const auto& s : tap_stages) {
    stage_samples[s] = 0;
    stage_has_payload[s] = false;
  }
  std::atomic<int> post_unsub_tap_seen{0};
  std::atomic<bool> unsubscribed{false};

  sub.set_handler([&](std::string_view topic, std::string_view payload) {
    if (topic == "state/pipeline/metrics") {
      muon::v1::PipelineMetricsSnapshot m;
      if (muon::backbone::StateSubscriber::parse_proto(payload, m)) {
        metrics_seen.fetch_add(1, std::memory_order_relaxed);
      }
      return;
    }
    if (topic.rfind("tap/pipeline/", 0) == 0) {
      muon::v1::PipelineTapSample sample;
      if (!muon::backbone::StateSubscriber::parse_proto(payload, sample) ||
          sample.stage_id().empty() || sample.seq_id() == 0U ||
          sample.observed_at().utc_ns() == 0U) {
        return;
      }
      if (unsubscribed.load(std::memory_order_acquire)) {
        post_unsub_tap_seen.fetch_add(1, std::memory_order_relaxed);
      }
      std::lock_guard<std::mutex> lk(stats_mu);
      for (const auto& req_s : tap_stages) {
        if (MatchesStageTopic(req_s, topic)) {
          stage_samples[req_s] += 1;
          const bool non_empty = sample.digis_size() > 0 || sample.hits_size() > 0 ||
                                 sample.clusters_size() > 0 || sample.spacepoints_size() > 0 ||
                                 sample.tracks_size() > 0 || sample.total_rows_in_batch() > 0U ||
                                 sample.column_payloads_size() > 0;
          if (non_empty) stage_has_payload[req_s] = true;
        }
      }
    }
  });
  sub.start();

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    bool all_met = !tap_stages.empty();
    {
      std::lock_guard<std::mutex> lk(stats_mu);
      for (const auto& req_s : tap_stages) {
        if (stage_samples[req_s] < min_samples_per_stage) {
          all_met = false;
          break;
        }
      }
    }
    if (all_met) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }

  bool saw_all_enabled_via_rpc = !tap_stages.empty();
  if (!rpc_ep.empty() && rpc_ep != "none") {
    muon::backbone::ControlClient rpc(ctx, rpc_ep);
    muon::v1::GetStatusRequest req;
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(1500);
    const auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
        "pipeline", "GetStatus", req, ropts);
    if (res.status.ok) {
      for (const auto& req_s : tap_stages) {
        bool found_on = false;
        for (const auto& st : res.reply.stages()) {
          auto it = st.custom_gauges().find("tap_enabled");
          if (it != st.custom_gauges().end() && it->second > 0.5 &&
              MatchesStageId(req_s, st.stage_id())) {
            found_on = true;
            break;
          }
        }
        if (!found_on) saw_all_enabled_via_rpc = false;
      }
    } else {
      saw_all_enabled_via_rpc = false;
    }
  }

  std::map<std::string, int> samples_before_unsub;
  std::map<std::string, bool> payload_ok;
  {
    std::lock_guard<std::mutex> lk(stats_mu);
    samples_before_unsub = stage_samples;
    payload_ok = stage_has_payload;
  }

  unsubscribed.store(true, std::memory_order_release);
  for (const auto& s : tap_stages) {
    sub.unsubscribe("tap/pipeline/" + s);
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(250));

  bool saw_all_disabled_via_rpc = false;
  if (!rpc_ep.empty() && rpc_ep != "none") {
    muon::backbone::ControlClient rpc(ctx, rpc_ep);
    muon::v1::GetStatusRequest req;
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(1500);
    const auto res = rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
        "pipeline", "GetStatus", req, ropts);
    if (res.status.ok) {
      bool any_on = false;
      for (const auto& st : res.reply.stages()) {
        auto it = st.custom_gauges().find("tap_enabled");
        if (it != st.custom_gauges().end() && it->second > 0.5) {
          any_on = true;
        }
      }
      saw_all_disabled_via_rpc = !any_on;
    }
  } else {
    saw_all_disabled_via_rpc = true;
  }

  sub.stop();
  ctx.shutdown();

  bool all_samples_ok = !tap_stages.empty();
  bool all_payloads_ok = !tap_stages.empty();
  std::cout << "online_tap_probe summary: metrics=" << metrics_seen.load();
  for (const auto& req_s : tap_stages) {
    const int n = samples_before_unsub[req_s];
    const bool p = payload_ok[req_s];
    std::cout << " " << req_s << "_samples=" << n << " " << req_s << "_valid=" << p;
    if (n < min_samples_per_stage) all_samples_ok = false;
    if (!p) all_payloads_ok = false;
  }
  std::cout << " rpc_enabled_midstream=" << saw_all_enabled_via_rpc
            << " rpc_disabled_after_unsub=" << saw_all_disabled_via_rpc
            << " post_unsub_leaked=" << post_unsub_tap_seen.load() << "\n";

  if (!all_samples_ok || !all_payloads_ok || !saw_all_enabled_via_rpc || !saw_all_disabled_via_rpc) {
    return EXIT_FAILURE;
  }
  return EXIT_SUCCESS;
}
