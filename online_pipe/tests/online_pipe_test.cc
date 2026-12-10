#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "muon/backbone/backbone.hh"
#include "muon/edm/canonical_tracks.hh"
#include "muon/edm/column_schema.hh"
#include "muon/edm/planar_edm.hh"
#include "muon/io/data_sources.hh"
#include "muon/online_pipe/frame_proto.hh"
#include "muon/online_pipe/online_pipe_app.hh"
#include "muon/online_pipe/slab_source.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/telemetry.pb.h"

#include <nlohmann/json.hpp>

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
  std::mutex snap_mu;
  muon::v1::PipelineMetricsSnapshot last_metrics_snap;
  mon_sub.set_handler([&](std::string_view topic, std::string_view payload) {
    if (topic == "pipeline/metrics") {
      muon::v1::PipelineMetricsSnapshot snap;
      if (muon::bb::StateSubscriber::parse_proto(payload, snap) && snap.stages_size() > 0) {
        metrics_msgs.fetch_add(1, std::memory_order_relaxed);
        if (snap.total_frames() > max_reported_frames.load()) {
          max_reported_frames.store(snap.total_frames(), std::memory_order_relaxed);
        }
        std::lock_guard<std::mutex> lk(snap_mu);
        last_metrics_snap = std::move(snap);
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

  // Probe GetStatus RPC, RecordStage, and GetRecordings while running
  const fs::path rec_edm_path = tmp_dir / "recorded_clusters.edm";
  std::uint64_t snapshot_total_events = 0U;
  std::uint64_t snapshot_event_col_rows = 0U;
  std::uint64_t snapshot_total_raw_digis = 0U;
  bool saw_stage_output_columns = false;
  bool rec_started = false;
  {
    muon::bb::RpcClient rpc_cli(mon_ctx, rpc_ep);
    muon::v1::GetStatusRequest req;
    muon::bb::RpcCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(1500);
    const auto res =
        rpc_cli.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
            "pipeline", "GetStatus", req, ropts);
    if (!res.status.ok) {
      stop_flag = 1;
      app_thread.join();
      std::cerr << "GetStatus RPC failed: " << res.status.detail << "\n";
      return false;
    }

    muon::v1::RecordStageRequest rreq;
    rreq.set_recording_id("rec_strip_01");
    rreq.set_stage_id("strip_cluster");
    rreq.set_enable(true);
    rreq.set_output_path(rec_edm_path.string());
    rreq.set_format("edm");
    rreq.add_columns("clusters.1d");
    const auto rres =
        rpc_cli.call<muon::v1::RecordStageRequest, muon::v1::RecordStageStatus>(
            "pipeline", "RecordStage", rreq, ropts);
    rec_started = rres.status.ok && rres.reply.ok() && rres.reply.active();
    if (!rec_started) {
      stop_flag = 1;
      app_thread.join();
      std::cerr << "RecordStage start failed: " << rres.status.detail
                << " / " << rres.reply.message() << "\n";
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
  // Verify typed GetStatus metrics parity (no 13.31x inflation!) & GetRecordings before EOS
  std::uint64_t rec_frames = 0ULL;
  {
    // Wait briefly so frames finish processing through strip_cluster & sinks.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1500);
    muon::bb::RpcClient rpc_cli(mon_ctx, rpc_ep);
    muon::bb::RpcCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(1500);
    while (std::chrono::steady_clock::now() < deadline) {
      muon::v1::GetStatusRequest greq;
      const auto mres =
          rpc_cli.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
              "pipeline", "GetStatus", greq, ropts);
      const auto rec_res =
          rpc_cli.call<muon::v1::GetStatusRequest, muon::v1::GetRecordingsResponse>(
              "pipeline", "GetRecordings", greq, ropts);
      if (mres.status.ok) {
        snapshot_total_events = mres.reply.total_events();
        snapshot_total_raw_digis = mres.reply.total_raw_digis();
        for (const auto& st : mres.reply.stages()) {
          if (!st.output_columns().empty()) {
            saw_stage_output_columns = true;
          }
          if (st.stage_id() == "event_builder") {
            for (const auto& oc : st.output_columns()) {
              if (oc.column_tag() == "events") {
                snapshot_event_col_rows = oc.rows();
              }
            }
          }
        }
      }
      if (rec_res.status.ok && rec_res.reply.recordings_size() == 1) {
        rec_frames = rec_res.reply.recordings(0).frames_written();
      }
      if (rec_frames > 0 && saw_stage_output_columns) {
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    muon::v1::RecordStageRequest stop_rec;
    stop_rec.set_recording_id("rec_strip_01");
    stop_rec.set_stage_id("strip_cluster");
    stop_rec.set_enable(false);
    const auto sres =
        rpc_cli.call<muon::v1::RecordStageRequest, muon::v1::RecordStageStatus>(
            "pipeline", "RecordStage", stop_rec, ropts);
    if (!sres.status.ok || !sres.reply.ok() || sres.reply.active()) {
      stop_flag = 1;
      app_thread.join();
      std::cerr << "RecordStage stop failed\n";
      return false;
    }
  }

  auto eos = store.acquire();
  eos.set_size(0U);
  (void)pub.publish(std::move(eos), 1U, seq, seq * 1000ULL,
                    muon::online::kSlabFlagEndOfStream, 0x46583331U);

  app_thread.join();
  const auto snap_deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
  while (std::chrono::steady_clock::now() < snap_deadline) {
    {
      std::lock_guard<std::mutex> lk(snap_mu);
      if (last_metrics_snap.total_events() > 0U) {
        break;
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
  }
  mon_sub.stop();
  pub.stop();
  mon_ctx.shutdown();
  pub_ctx.shutdown();

  {
    std::lock_guard<std::mutex> lk(snap_mu);
    snapshot_total_events = last_metrics_snap.total_events();
    snapshot_total_raw_digis = last_metrics_snap.total_raw_digis();
    snapshot_event_col_rows = 0U;
    for (const auto& st : last_metrics_snap.stages()) {
      if (!st.output_columns().empty()) {
        saw_stage_output_columns = true;
      }
      if (st.stage_id() == "event_builder") {
        for (const auto& oc : st.output_columns()) {
          if (oc.column_tag() == "events") {
            snapshot_event_col_rows = oc.rows();
          }
        }
      }
    }
  }

  std::error_code fs_ec;
  const std::uint64_t rec_bytes =
      fs::exists(rec_edm_path, fs_ec) ? fs::file_size(rec_edm_path, fs_ec) : 0ULL;

  if (app_rc.load() != 0 || !fs::exists(tracks_jsonl) || !fs::exists(metrics_csv) ||
      metrics_msgs.load() == 0 || track_msgs.load() == 0 ||
      max_reported_frames.load() == 0U || !saw_stage_output_columns ||
      snapshot_total_events != 110U || snapshot_total_events != snapshot_event_col_rows ||
      snapshot_total_raw_digis <= snapshot_total_events || !rec_started ||
      rec_frames == 0U || rec_bytes == 0U) {
    std::cerr << "RunOnlinePipeApp e2e failed: rc=" << app_rc.load()
              << " err='" << app_err << "'"
              << " metrics_msgs=" << metrics_msgs.load()
              << " track_msgs=" << track_msgs.load()
              << " max_frames=" << max_reported_frames.load()
              << " total_events=" << snapshot_total_events
              << " event_col_rows=" << snapshot_event_col_rows
              << " raw_digis=" << snapshot_total_raw_digis
              << " rec_frames=" << rec_frames
              << " rec_bytes=" << rec_bytes << "\n";
    return false;
  }

  return true;
}

bool TestTapReflectionNoClobberAndMultiOutput(const fs::path& tmp_dir) {
  muon::edm::RegisterBuiltinEdmColumns();
  muon::edm::BatchSchema schema;
  std::string err;
  const muon::edm::SlotId tr_a =
      schema.DeclareColumn("tracks", muon::edm::Track::kTypeName, "t1", &err);
  const muon::edm::SlotId tr_b =
      schema.DeclareColumn("tracks.ransac", muon::edm::Track::kTypeName, "t2", &err);
  const muon::edm::SlotId sp_s =
      schema.DeclareColumn("spacepoints", muon::edm::SpacePoint::kTypeName, "sp", &err);
  if (tr_a == muon::edm::kInvalidSlotId || tr_b == muon::edm::kInvalidSlotId ||
      sp_s == muon::edm::kInvalidSlotId) {
    std::cerr << "DeclareColumn failed: " << err << "\n";
    return false;
  }
  muon::edm::BatchFrame frame(schema);
  for (int i = 0; i < 4; ++i) {
    muon::edm::Track ta{};
    ta.event_key = static_cast<std::uint64_t>(100 + i);
    ta.t0_ns = static_cast<std::uint64_t>(5000 + i);
    ta.rmse_x_mm = 1.2;
    ta.rmse_y_mm = 0.9;
    frame.MutableColumn<muon::edm::Track>(tr_a).push_back(ta);

    muon::edm::Track tb{};
    tb.event_key = static_cast<std::uint64_t>(200 + i);
    tb.t0_ns = static_cast<std::uint64_t>(6000 + i);
    tb.rmse_x_mm = 0.4;
    tb.rmse_y_mm = 0.3;
    frame.MutableColumn<muon::edm::Track>(tr_b).push_back(tb);

    muon::edm::SpacePoint spt{};
    spt.event_key = ta.event_key;
    spt.layer = static_cast<std::int8_t>(i);
    spt.x_mm = 10.0 * i;
    spt.y_mm = -5.0 * i;
    spt.z_mm = 120.0 * i;
    spt.charge_fc = 42.0f;
    frame.MutableColumn<muon::edm::SpacePoint>(sp_s).push_back(spt);
  }
  frame.MarkSlotWritten(tr_a);
  frame.MarkSlotWritten(tr_b);
  frame.MarkSlotWritten(sp_s);

  muon::v1::PipelineTapSample sample;
  muon::online::PopulateTapSampleFromFrame(frame, schema, "track_mux", "run-test", 7U, sample, 0U);
  if (sample.column_payloads_size() != 3 || sample.spacepoints_size() != 4 ||
      sample.tracks_size() != 4) {
    std::cerr << "Tap reflection count mismatch: cols=" << sample.column_payloads_size()
              << " sp=" << sample.spacepoints_size()
              << " tracks=" << sample.tracks_size() << "\n";
    return false;
  }
  if (sample.tracks(0).event_key() != 100U || sample.tracks(0).timestamp_ns() != 5000U ||
      sample.tracks(0).rmse_mm() < 1.49 || sample.tracks(0).rmse_mm() > 1.51) {
    std::cerr << "Primary tracks column clobbered or missing rmse_mm/timestamp_ns\n";
    return false;
  }
  const auto j0 = nlohmann::json::parse(sample.column_payloads(0).rows_json());
  const auto j1 = nlohmann::json::parse(sample.column_payloads(1).rows_json());
  if (j0.size() != 4 || j1.size() != 4 || j1[0]["event_key"].get<int>() != 200) {
    std::cerr << "TapColumnPayload rows_json invalid\n";
    return false;
  }
  (void)tmp_dir;
  return true;
}

bool TestSlabSourceBoundedOverflowDropOldest(const fs::path& tmp_dir, const fs::path& dat_path) {
  muon::edm::RegisterBuiltinEdmColumns();
  const std::vector<std::byte> raw_bytes = ReadFileBytes(dat_path);
  if (raw_bytes.size() < 4096U) {
    std::cerr << "fixture too small for overflow test\n";
    return false;
  }

  const std::string ep = "ipc://" + (tmp_dir / "slab_overflow.ipc").string();
  muon::bb::BackboneContext pub_ctx(1);
  muon::bb::SlabStore store(64U, 16384U);
  muon::bb::SlabPublisherOptions popts{};
  popts.pattern = muon::bb::SlabTransportPattern::PubSub;
  popts.sndhwm = 512;
  muon::bb::SlabPublisher pub(pub_ctx, store, ep, popts);
  pub.start();

  muon::bb::BackboneContext sub_ctx(1);
  muon::online::SlabSourceConfig scfg{};
  scfg.endpoint = ep;
  scfg.pattern = muon::bb::SlabTransportPattern::PubSub;
  scfg.frames_per_batch = 64U;
  scfg.stop_on_eos = true;
  scfg.max_queued_bytes = 64U * 1024U;
  scfg.drop_oldest_on_overflow = true;
  muon::online::BackboneSlabSource src(sub_ctx, scfg);

  std::string err;
  muon::edm::BatchSchema schema;
  if (!src.DeclareOutputColumns(schema, "primary", err) || !src.Open(schema, err)) {
    std::cerr << "overflow test Open failed: " << err << "\n";
    return false;
  }

  // Wait for PubSub subscriber handshake before flooding slabs
  for (int i = 0; i < 200; ++i) {
    auto s = store.acquire();
    s.set_size(0U);
    if (pub.publish(std::move(s), 1U, 0U, 0U, muon::online::kSlabFlagSync, 0x46583331U)) {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      if (src.Stats().sync_slabs_ignored > 0U) {
        break;
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }

  // Publish > 512 KiB of 16 KiB slabs without draining NextBatch()
  std::uint64_t seq = 1U;
  const std::size_t chunk_sz = 16384U;
  for (int round = 0; round < 36; ++round) {
    auto slab = store.acquire();
    while (!slab) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
      slab = store.acquire();
    }
    std::memcpy(slab.data(), raw_bytes.data(), std::min(chunk_sz, raw_bytes.size()));
    slab.set_size(std::min(chunk_sz, raw_bytes.size()));
    (void)pub.publish(std::move(slab), 1U, seq, seq * 1000ULL,
                      muon::online::kSlabFlagNone, 0x46583331U);
    ++seq;
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }

  auto eos = store.acquire();
  while (!eos) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
    eos = store.acquire();
  }
  eos.set_size(0U);
  (void)pub.publish(std::move(eos), 1U, seq, seq * 1000ULL,
                    muon::online::kSlabFlagEndOfStream, 0x46583331U);

  for (int i = 0; i < 200 && !src.Stats().eos_reached; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  const auto mid_stats = src.Stats();

  std::size_t batches = 0U;
  while (true) {
    muon::edm::BatchFrame fr(schema);
    std::uint64_t bid = 0, s_no = 0, key = 0;
    bool eof = false;
    if (!src.NextBatch(fr, bid, s_no, key, eof, err)) {
      std::cerr << "overflow NextBatch failed: " << err << "\n";
      return false;
    }
    if (eof) {
      break;
    }
    ++batches;
  }

  src.Close();
  pub.stop();
  sub_ctx.shutdown();
  pub_ctx.shutdown();

  if (mid_stats.slabs_dropped_overflow == 0U ||
      mid_stats.queued_slab_bytes > 64U * 1024U ||
      !mid_stats.eos_reached) {
    std::cerr << "Bounded overflow check failed: dropped=" << mid_stats.slabs_dropped_overflow
              << " queued_bytes=" << mid_stats.queued_slab_bytes
              << " eos=" << mid_stats.eos_reached
              << " batches=" << batches << "\n";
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
  if (!TestSlabSourceBoundedOverflowDropOldest(tmp_dir.path, shentie_dat)) {
    return EXIT_FAILURE;
  }
  if (!TestRunOnlinePipeAppEndToEnd(tmp_dir.path, shentie_dat)) {
    return EXIT_FAILURE;
  }
  if (!TestTapReflectionNoClobberAndMultiOutput(tmp_dir.path)) {
    return EXIT_FAILURE;
  }

  std::cout << "online_pipe_test ok\n";
  return EXIT_SUCCESS;
}
