#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/edm/column_schema.hh"
#include "muon/edm/planar_edm.hh"
#include "muon/io/data_sources.hh"
#include "muon/online_pipe/frame_proto.hh"
#include "muon/online_pipe/online_pipe_app.hh"
#include "muon/online_pipe/slab_source.hh"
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

bool TestSlabSourceFramingParity(const fs::path& tmp_dir, const fs::path& dat_path) {
  // 1. Offline RawDatFileSource reference batches (64 frames/batch)
  muon::edm::RegisterBuiltinEdmColumns();
  muon::edm::BatchSchema ref_schema;
  std::string err;
  muon::io::RawDatFileSource ref_src(dat_path.string(), 64U);
  if (!ref_src.DeclareOutputColumns(ref_schema, "primary", err) ||
      !ref_src.Open(ref_schema, err)) {
    std::cerr << "RawDatFileSource open failed: " << err << "\n";
    return false;
  }

  std::vector<std::vector<std::byte>> ref_batches;
  std::vector<std::uint32_t> ref_counts;
  while (true) {
    muon::edm::BatchFrame fr(ref_schema);
    std::uint64_t bid = 0, seq = 0, key = 0;
    bool eof = false;
    if (!ref_src.NextBatch(fr, bid, seq, key, eof, err)) {
      std::cerr << "RawDatFileSource NextBatch failed: " << err << "\n";
      return false;
    }
    if (eof) {
      break;
    }
    const auto slot = ref_schema.FindSlot("raw.bytes");
    const auto& col = fr.ConstColumn<muon::edm::RawBytesSlice>(slot);
    const auto& sl = col[0];
    const auto* bp = col.byte_pool().data() + sl.byte_offset;
    ref_batches.emplace_back(bp, bp + sl.byte_length);
    ref_counts.push_back(sl.frame_count);
  }
  ref_src.Close();

  if (ref_batches.empty()) {
    std::cerr << "no reference batches extracted\n";
    return false;
  }

  // 2. Publish file in odd-sized unaligned slabs over PushPull (plus SYNC slabs & EOS)
  const std::vector<std::byte> raw_bytes = ReadFileBytes(dat_path);
  const std::string ep = "ipc://" + (tmp_dir / "slab_parity.ipc").string();

  muon::bb::BackboneContext pub_ctx(1);
  muon::bb::SlabStore store(64U, 8192U);
  muon::bb::SlabPublisherOptions popts{};
  popts.pattern = muon::bb::SlabTransportPattern::PushPull;
  popts.sndhwm = 512;
  muon::bb::SlabPublisher pub(pub_ctx, store, ep, popts);
  pub.start();

  muon::bb::BackboneContext sub_ctx(1);
  muon::online::SlabSourceConfig scfg{};
  scfg.endpoint = ep;
  scfg.pattern = muon::bb::SlabTransportPattern::PushPull;
  scfg.frames_per_batch = 64U;
  scfg.stop_on_eos = true;
  muon::online::BackboneSlabSource live_src(sub_ctx, scfg);

  muon::edm::BatchSchema live_schema;
  if (!live_src.DeclareOutputColumns(live_schema, "primary", err) ||
      !live_src.Open(live_schema, err)) {
    std::cerr << "BackboneSlabSource Open failed: " << err << "\n";
    return false;
  }

  // Wait for PushPull handshake cleanly via SYNC probe
  bool connected = false;
  for (int i = 0; i < 200; ++i) {
    const auto before = pub.published_count();
    auto s = store.acquire();
    s.set_size(0U);
    (void)pub.publish(std::move(s), 1U, 0U, 0U, muon::online::kSlabFlagSync, 0x46583331U);
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    if (pub.published_count() > before) {
      connected = true;
      break;
    }
  }
  if (!connected) {
    std::cerr << "PushPull handshake timed out\n";
    return false;
  }

  std::thread pub_thread([&]() {
    std::size_t off = 0;
    std::uint64_t seq = 1;
    while (off < raw_bytes.size()) {
      const std::size_t step = std::min<std::size_t>(1777U, raw_bytes.size() - off);
      auto slab = store.acquire();
      while (!slab) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        slab = store.acquire();
      }
      std::memcpy(slab.data(), raw_bytes.data() + off, step);
      slab.set_size(step);
      while (!pub.publish(std::move(slab), 1U, seq, seq * 1000ULL,
                          muon::online::kSlabFlagNone, 0x46583331U)) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        slab = store.acquire();
        std::memcpy(slab.data(), raw_bytes.data() + off, step);
        slab.set_size(step);
      }
      ++seq;
      off += step;
    }
    auto eos = store.acquire();
    while (!eos) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
      eos = store.acquire();
    }
    eos.set_size(0U);
    (void)pub.publish(std::move(eos), 1U, seq, seq * 1000ULL,
                      muon::online::kSlabFlagEndOfStream, 0x46583331U);
  });

  std::vector<std::vector<std::byte>> live_batches;
  std::vector<std::uint32_t> live_counts;
  while (true) {
    muon::edm::BatchFrame fr(live_schema);
    std::uint64_t bid = 0, seq = 0, key = 0;
    bool eof = false;
    if (!live_src.NextBatch(fr, bid, seq, key, eof, err)) {
      std::cerr << "BackboneSlabSource NextBatch failed: " << err << "\n";
      pub_thread.join();
      return false;
    }
    if (eof) {
      break;
    }
    const auto slot = live_schema.FindSlot("raw.bytes");
    const auto& col = fr.ConstColumn<muon::edm::RawBytesSlice>(slot);
    const auto& sl = col[0];
    const auto* bp = col.byte_pool().data() + sl.byte_offset;
    live_batches.emplace_back(bp, bp + sl.byte_length);
    live_counts.push_back(sl.frame_count);
  }
  pub_thread.join();

  const auto stats = live_src.Stats();
  live_src.Close();
  pub.stop();
  sub_ctx.shutdown();
  pub_ctx.shutdown();

  if (live_batches != ref_batches || live_counts != ref_counts || !stats.eos_reached ||
      stats.sync_slabs_ignored == 0U || stats.sequence_gaps != 0U) {
    std::cerr << "BackboneSlabSource batch parity failed: ref=" << ref_batches.size()
              << " live=" << live_batches.size()
              << " sync_ignored=" << stats.sync_slabs_ignored
              << " gaps=" << stats.sequence_gaps << "\n";
    return false;
  }
  return true;
}

bool TestRunOnlinePipeAppEndToEnd(const fs::path& tmp_dir, const fs::path& dat_path) {
  const std::string slab_ep = "ipc://" + (tmp_dir / "app_slab.ipc").string();
  const std::string state_ep = "ipc://" + (tmp_dir / "app_state.ipc").string();
  const std::string rpc_ep = "ipc://" + (tmp_dir / "app_rpc.ipc").string();
  const fs::path tracks_jsonl = tmp_dir / "online_t1.jsonl";
  const fs::path metrics_csv = tmp_dir / "online_t1_metrics.csv";

  const std::vector<std::byte> raw_bytes = ReadFileBytes(dat_path);
  muon::bb::BackboneContext pub_ctx(1);
  muon::bb::SlabStore store(64U, 65536U);
  muon::bb::SlabPublisherOptions popts{};
  popts.pattern = muon::bb::SlabTransportPattern::PushPull;
  popts.sndhwm = 512;
  muon::bb::SlabPublisher pub(pub_ctx, store, slab_ep, popts);
  pub.start();

  muon::online::OnlinePipeConfig cfg{};
  cfg.config_path =
      (fs::path(MUON_WORKSPACE_ROOT) / "core/configs/topologies/T1_standard_muon.toml").string();
  cfg.detector = "shentie";
  cfg.slab_endpoint = slab_ep;
  cfg.pattern = muon::bb::SlabTransportPattern::PushPull;
  cfg.stop_on_eos = true;
  cfg.state_pub_endpoint = state_ep;
  cfg.rpc_endpoint = rpc_ep;
  cfg.tracks_out_path = tracks_jsonl.string();
  cfg.metrics_out_path = metrics_csv.string();
  cfg.telemetry_period_ms = 50U;
  cfg.quiet = true;

  std::atomic<int> app_rc{-1};
  std::string app_err;
  volatile std::sig_atomic_t stop_flag = 0;
  std::thread app_thread([&]() {
    app_rc.store(muon::online::RunOnlinePipeApp(cfg, &stop_flag, app_err),
                 std::memory_order_release);
  });

  // Handshake PushPull first (proves OnlinePipeApp bound all IPC endpoints including state_ep).
  bool connected = false;
  for (int i = 0; i < 400; ++i) {
    const auto before = pub.published_count();
    auto s = store.acquire();
    s.set_size(0U);
    (void)pub.publish(std::move(s), 1U, 0U, 0U, muon::online::kSlabFlagSync, 0x46583331U);
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    if (pub.published_count() > before) {
      connected = true;
      break;
    }
  }
  if (!connected) {
    stop_flag = 1;
    app_thread.join();
    std::cerr << "OnlinePipeApp failed to accept PushPull slabs\n";
    return false;
  }

  // Now connect metrics & tracks subscriber once state_ep is already bound.
  muon::bb::BackboneContext mon_ctx(1);
  muon::bb::StateSubscriber mon_sub(mon_ctx, state_ep);
  mon_sub.subscribe("pipeline/metrics");
  mon_sub.subscribe("pipeline/tracks");

  std::atomic<int> metrics_msgs{0};
  std::atomic<int> track_msgs{0};
  std::atomic<std::uint64_t> max_reported_frames{0};
  mon_sub.set_handler([&](std::string_view topic, std::string_view payload) {
    if (topic == "pipeline/metrics") {
      muon::v1::PipelineMetricsSnapshot snap;
      if (muon::bb::StateSubscriber::parse_proto(payload, snap) && snap.stages_size() > 0) {
        metrics_msgs.fetch_add(1, std::memory_order_relaxed);
        if (snap.total_frames() > max_reported_frames.load()) {
          max_reported_frames.store(snap.total_frames(), std::memory_order_relaxed);
        }
      }
    } else if (topic == "pipeline/tracks") {
      muon::v1::PipelineTapSample sample;
      if (muon::bb::StateSubscriber::parse_proto(payload, sample) &&
          !sample.stage_id().empty()) {
        track_msgs.fetch_add(1, std::memory_order_relaxed);
      }
    }
  });
  mon_sub.start();
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  // Probe GetStatus RPC while running
  {
    muon::bb::RpcClient rpc_cli(mon_ctx, rpc_ep);
    muon::v1::CommandRequest req;
    req.set_command("GetStatus");
    muon::bb::RpcCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(1500);
    const auto res =
        rpc_cli.call<muon::v1::CommandRequest, muon::v1::PipelineMetricsSnapshot>(
            "pipeline", "GetStatus", req, ropts);
    if (!res.status.ok) {
      stop_flag = 1;
      app_thread.join();
      std::cerr << "GetStatus RPC failed: " << res.status.detail << "\n";
      return false;
    }
  }

  std::size_t off = 0;
  std::uint64_t seq = 1;
  while (off < raw_bytes.size()) {
    const std::size_t step = std::min<std::size_t>(32768U, raw_bytes.size() - off);
    auto slab = store.acquire();
    while (!slab) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
      slab = store.acquire();
    }
    std::memcpy(slab.data(), raw_bytes.data() + off, step);
    slab.set_size(step);
    while (!pub.publish(std::move(slab), 1U, seq, seq * 1000ULL,
                        muon::online::kSlabFlagNone, 0x46583331U)) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
      slab = store.acquire();
      std::memcpy(slab.data(), raw_bytes.data() + off, step);
      slab.set_size(step);
    }
    ++seq;
    off += step;
  }
  auto eos = store.acquire();
  eos.set_size(0U);
  (void)pub.publish(std::move(eos), 1U, seq, seq * 1000ULL,
                    muon::online::kSlabFlagEndOfStream, 0x46583331U);

  app_thread.join();
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  mon_sub.stop();
  pub.stop();
  mon_ctx.shutdown();
  pub_ctx.shutdown();

  if (app_rc.load() != 0 || !fs::exists(tracks_jsonl) || !fs::exists(metrics_csv) ||
      metrics_msgs.load() == 0 || track_msgs.load() == 0 ||
      max_reported_frames.load() == 0U) {
    std::cerr << "RunOnlinePipeApp e2e failed: rc=" << app_rc.load()
              << " err='" << app_err << "'"
              << " metrics_msgs=" << metrics_msgs.load()
              << " track_msgs=" << track_msgs.load()
              << " max_frames=" << max_reported_frames.load() << "\n";
    return false;
  }

  return true;
}

}  // namespace

int main() {
  const fs::path shentie_dat =
      fs::path(MUON_WORKSPACE_ROOT) / "daq/tests/fixtures/f2_cosmic_t0.dat";
  if (!fs::exists(shentie_dat)) {
    std::cerr << "missing testdata fixture: " << shentie_dat << "\n";
    return EXIT_FAILURE;
  }

  ScopedDir tmp_dir(
      fs::path("/tmp") / ("muon_online_pipe_test_" + std::to_string(static_cast<long>(::getpid()))));

  if (!TestSlabSourceFramingParity(tmp_dir.path, shentie_dat)) {
    return EXIT_FAILURE;
  }
  if (!TestRunOnlinePipeAppEndToEnd(tmp_dir.path, shentie_dat)) {
    return EXIT_FAILURE;
  }

  std::cout << "online_pipe_test ok\n";
  return EXIT_SUCCESS;
}
