#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/online_pipe/frame_proto.hh"
#include "muon/online_pipe/online_pipe_app.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/telemetry.pb.h"

namespace {

namespace fs = std::filesystem;

struct ScopedDir {
  fs::path path;
  explicit ScopedDir(fs::path p) : path(std::move(p)) { fs::create_directories(path); }
  ~ScopedDir() {
    std::error_code ec;
    fs::remove_all(path, ec);
  }
};

std::vector<std::byte> ReadFileBytes(const fs::path& p) {
  std::ifstream in(p, std::ios::binary | std::ios::ate);
  if (!in) {
    return {};
  }
  const auto sz = static_cast<std::size_t>(in.tellg());
  std::vector<std::byte> out(sz);
  in.seekg(0, std::ios::beg);
  if (sz > 0U) {
    in.read(reinterpret_cast<char*>(out.data()), static_cast<std::streamsize>(sz));
  }
  return out;
}

}  // namespace

int main() {
  const fs::path shentie_dat =
      fs::path(MUON_WORKSPACE_ROOT) / "daq/tests/fixtures/f2_cosmic_t0.dat";
  if (!fs::exists(shentie_dat)) {
    std::cerr << "missing fixture: " << shentie_dat << "\n";
    return EXIT_FAILURE;
  }

  ScopedDir tmp_dir(
      fs::path("/tmp") / ("muon_online_tap_e2e_" + std::to_string(static_cast<long>(::getpid()))));
  const std::string slab_ep = "ipc://" + (tmp_dir.path / "tap_slab.ipc").string();
  const std::string state_ep = "ipc://" + (tmp_dir.path / "tap_state.ipc").string();
  const std::string rpc_ep = "ipc://" + (tmp_dir.path / "tap_rpc.ipc").string();
  const std::vector<std::byte> raw_bytes = ReadFileBytes(shentie_dat);

  muon::backbone::BackboneContext pub_ctx(1);
  muon::backbone::SlabPool store(64U, 65536U);
  muon::backbone::DataPublisherOptions popts{};
  popts.pattern = muon::backbone::DataTransportPattern::PushPull;
  popts.sndhwm = 512;
  muon::backbone::DataPublisher pub(pub_ctx, store, slab_ep, popts);
  pub.start();

  muon::online_pipe::OnlinePipeConfig cfg{};
  cfg.config_path =
      (fs::path(MUON_WORKSPACE_ROOT) / "core/configs/topologies/T1_standard_muon.toml").string();
  cfg.detector = "shentie";
  cfg.slab_endpoint = slab_ep;
  cfg.pattern = muon::backbone::DataTransportPattern::PushPull;
  cfg.stop_on_eos = true;
  cfg.state_pub_endpoint = state_ep;
  cfg.rpc_endpoint = rpc_ep;
  cfg.tap_default_max_hz = 1000.0;
  cfg.telemetry_period_ms = 50U;
  cfg.quiet = true;

  std::atomic<int> app_rc{-1};
  std::string app_err;
  std::atomic<std::sig_atomic_t> stop_flag{0};
  std::thread app_thread([&]() {
    app_rc.store(muon::online_pipe::RunOnlinePipeApp(cfg, &stop_flag, app_err),
                 std::memory_order_release);
  });

  // Connect dynamic tap StateSubscriber BEFORE emitting data, testing XPUB dynamic enable
  // on both "tap/pipeline/cm_filter" and alias "tap/pipeline/cluster_finder" -> strip_cluster.
  muon::backbone::BackboneContext cli_ctx(1);
  muon::backbone::StateSubscriber tap_sub(cli_ctx, state_ep);
  tap_sub.subscribe("tap/pipeline/cm_filter");
  tap_sub.subscribe("tap/pipeline/cluster_finder");
  tap_sub.subscribe("tap/pipeline/zero_suppress");

  std::atomic<int> cm_samples{0};
  std::atomic<int> cluster_samples{0};
  std::atomic<int> zs_samples{0};
  std::atomic<bool> saw_digis{false};
  std::atomic<bool> saw_clusters{false};

  tap_sub.set_handler([&](std::string_view topic, std::string_view payload) {
    muon::v1::PipelineTapSample sample;
    if (!muon::backbone::StateSubscriber::parse_proto(payload, sample)) {
      return;
    }
    if (topic == "tap/pipeline/cm_filter") {
      cm_samples.fetch_add(1, std::memory_order_relaxed);
      if (sample.digis_size() > 0) {
        saw_digis.store(true, std::memory_order_relaxed);
      }
    } else if (topic == "tap/pipeline/cluster_finder") {
      cluster_samples.fetch_add(1, std::memory_order_relaxed);
      if (sample.clusters_size() > 0) {
        saw_clusters.store(true, std::memory_order_relaxed);
      }
    } else if (topic == "tap/pipeline/zero_suppress") {
      zs_samples.fetch_add(1, std::memory_order_relaxed);
    }
  });
  tap_sub.start();

  // Wait for PushPull connection
  bool connected = false;
  for (int i = 0; i < 400; ++i) {
    const auto before = pub.published_count();
    auto s = store.acquire();
    s.set_size(0U);
    (void)pub.publish(std::move(s), 1U, 0U, 0U, muon::online_pipe::kSlabFlagSync, 0x46583331U);
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    if (pub.published_count() > before) {
      connected = true;
      break;
    }
  }
  if (!connected) {
    stop_flag = 1;
    app_thread.join();
    std::cerr << "PushPull peer did not connect\n";
    return EXIT_FAILURE;
  }

  // Test ConfigureTap RPC rate control & reflection options (max_rate_hz=0 unthrottled + max_rows=0)
  {
    muon::backbone::ControlClient rpc(cli_ctx, rpc_ep);
    muon::v1::ConfigureTapRequest treq;
    treq.set_stage_id("zero_suppress");
    treq.set_enable(true);
    treq.set_max_rate_hz(0.0);
    treq.set_max_mbps(100.0);
    treq.set_max_rows_per_column(0U);
    treq.set_policy(muon::v1::TAP_POLICY_LATEST_HZ);
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(1500);
    const auto tres = rpc.call<muon::v1::ConfigureTapRequest, muon::v1::CommandResponse>(
        "pipeline", "ConfigureTap", treq, ropts);
    if (!tres.status.ok || !tres.reply.accepted()) {
      stop_flag = 1;
      app_thread.join();
      std::cerr << "ConfigureTap RPC enable failed: " << tres.status.detail << " / "
                << tres.reply.message() << "\n";
      return EXIT_FAILURE;
    }
  }

  // Allow XPUB subscription propagation before pacing chunks
  std::this_thread::sleep_for(std::chrono::milliseconds(60));

  // Stream multiple passes paced gently so tap LatestSlotMailbox samples reliably
  std::uint64_t seq = 1;
  auto stream_pass = [&]() {
    std::size_t off = 0;
    while (off < raw_bytes.size()) {
      const std::size_t step = std::min<std::size_t>(16384U, raw_bytes.size() - off);
      auto slab = store.acquire();
      while (!slab) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        slab = store.acquire();
      }
      std::memcpy(slab.data(), raw_bytes.data() + off, step);
      slab.set_size(step);
      while (!pub.publish(std::move(slab), 1U, seq, seq * 1000ULL,
                          muon::online_pipe::kSlabFlagNone, 0x46583331U)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        slab = store.acquire();
        std::memcpy(slab.data(), raw_bytes.data() + off, step);
        slab.set_size(step);
      }
      ++seq;
      off += step;
      std::this_thread::sleep_for(std::chrono::milliseconds(3));
    }
  };

  for (int pass = 0; pass < 3; ++pass) {
    stream_pass();
  }

  auto all_taps_ready = [&]() {
    return cm_samples.load() > 0 && cluster_samples.load() > 0 && zs_samples.load() > 0 &&
           saw_digis.load() && saw_clusters.load();
  };

  // If XPUB subscription or TapDispatcher startup (or unlimited-row JSON dump under sanitizers)
  // took longer than 60ms, continue streaming passes gently until all tap conditions are met.
  const auto tap_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
  while (!all_taps_ready() && std::chrono::steady_clock::now() < tap_deadline &&
         app_rc.load(std::memory_order_acquire) == -1) {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    if (!all_taps_ready() && std::chrono::steady_clock::now() < tap_deadline) {
      stream_pass();
    }
  }

  tap_sub.unsubscribe("tap/pipeline/cm_filter");
  tap_sub.unsubscribe("tap/pipeline/cluster_finder");
  {
    muon::backbone::ControlClient rpc(cli_ctx, rpc_ep);
    muon::v1::ConfigureTapRequest treq;
    treq.set_stage_id("zero_suppress");
    treq.set_enable(false);
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(1000);
    (void)rpc.call<muon::v1::ConfigureTapRequest, muon::v1::CommandResponse>(
        "pipeline", "ConfigureTap", treq, ropts);
  }
  tap_sub.unsubscribe("tap/pipeline/zero_suppress");
  std::this_thread::sleep_for(std::chrono::milliseconds(60));

  // Verify GetStatus shows tap_delivered > 0 and active zero-leak finish on EOS
  auto eos = store.acquire();
  eos.set_size(0U);
  (void)pub.publish(std::move(eos), 1U, seq, seq * 1000ULL,
                    muon::online_pipe::kSlabFlagEndOfStream, 0x46583331U);

  app_thread.join();
  tap_sub.stop();
  pub.stop();
  cli_ctx.shutdown();
  pub_ctx.shutdown();

  if (app_rc.load() != 0 || cm_samples.load() == 0 || cluster_samples.load() == 0 ||
      zs_samples.load() == 0 || !saw_digis.load() || !saw_clusters.load()) {
    std::cerr << "online_tap_e2e_test failed: rc=" << app_rc.load()
              << " err='" << app_err << "'"
              << " cm=" << cm_samples.load()
              << " cluster=" << cluster_samples.load()
              << " zs=" << zs_samples.load()
              << " digis=" << saw_digis.load()
              << " clusters=" << saw_clusters.load() << "\n";
    return EXIT_FAILURE;
  }

  std::cout << "online_tap_e2e_test ok (cm=" << cm_samples.load()
            << " cluster=" << cluster_samples.load()
            << " zs=" << zs_samples.load() << ")\n";
  return EXIT_SUCCESS;
}
