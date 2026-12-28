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
#include "muon/conditions/v3/builtin_types.hh"
#include "muon/conditions/v3/document.hh"
#include "muon/conditions/v3/inspector_editor.hh"
#include "muon/conditions/v3/store.hh"
#include "muon/edm/canonical_tracks.hh"
#include "muon/edm/column_schema.hh"
#include "muon/edm/planar_edm.hh"
#include "muon/io/data_sources.hh"
#include "muon/online_pipe/frame_proto.hh"
#include "muon/online_pipe/online_pipe_app.hh"
#include "muon/online_pipe/slab_source.hh"
#include "muon/online_pipe/telemetry_sink.hh"
#include "muon/online_pipe/track_sink.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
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

  muon::backbone::BackboneContext pub_ctx(1);
  muon::backbone::SlabPool store(64U, 8192U);
  muon::backbone::DataPublisherOptions popts{};
  popts.pattern = muon::backbone::DataTransportPattern::PushPull;
  popts.sndhwm = 512;
  muon::backbone::DataPublisher pub(pub_ctx, store, ep, popts);
  pub.start();

  muon::backbone::BackboneContext sub_ctx(1);
  muon::online_pipe::SlabSourceConfig scfg{};
  scfg.endpoint = ep;
  scfg.pattern = muon::backbone::DataTransportPattern::PushPull;
  scfg.frames_per_batch = 64U;
  scfg.stop_on_eos = true;
  muon::online_pipe::BackboneSlabSource live_src(sub_ctx, scfg);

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
    (void)pub.publish(std::move(s), 1U, 0U, 0U, muon::online_pipe::kSlabFlagSync, 0x46583331U);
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
                          muon::online_pipe::kSlabFlagNone, 0x46583331U)) {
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
                      muon::online_pipe::kSlabFlagEndOfStream, 0x46583331U);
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
  cfg.tracks_out_path = tracks_jsonl.string();
  cfg.metrics_out_path = metrics_csv.string();
  cfg.telemetry_period_ms = 50U;
  cfg.quiet = true;

  std::atomic<int> app_rc{-1};
  std::string app_err;
  std::atomic<std::sig_atomic_t> stop_flag{0};
  std::thread app_thread([&]() {
    app_rc.store(muon::online_pipe::RunOnlinePipeApp(cfg, &stop_flag, app_err),
                 std::memory_order_release);
  });

  // Handshake PushPull first (proves OnlinePipeApp bound all IPC endpoints including state_ep).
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
    std::cerr << "OnlinePipeApp failed to accept PushPull slabs\n";
    return false;
  }

  // Now connect metrics & tracks subscriber once state_ep is already bound.
  muon::backbone::BackboneContext mon_ctx(1);
  muon::backbone::StateSubscriber mon_sub(mon_ctx, state_ep);
  mon_sub.subscribe("state/pipeline/metrics");
  mon_sub.subscribe("state/pipeline/tracks");

  std::atomic<int> metrics_msgs{0};
  std::atomic<int> track_msgs{0};
  std::atomic<std::uint64_t> max_reported_frames{0};
  std::mutex snap_mu;
  muon::v1::PipelineMetricsSnapshot last_metrics_snap;
  mon_sub.set_handler([&](std::string_view topic, std::string_view payload) {
    if (topic == "state/pipeline/metrics") {
      muon::v1::PipelineMetricsSnapshot snap;
      if (muon::backbone::StateSubscriber::parse_proto(payload, snap) && snap.stages_size() > 0) {
        metrics_msgs.fetch_add(1, std::memory_order_relaxed);
        if (snap.total_frames() > max_reported_frames.load()) {
          max_reported_frames.store(snap.total_frames(), std::memory_order_relaxed);
        }
        std::lock_guard<std::mutex> lk(snap_mu);
        last_metrics_snap = std::move(snap);
      }
    } else if (topic == "state/pipeline/tracks") {
      muon::v1::PipelineTapSample sample;
      if (muon::backbone::StateSubscriber::parse_proto(payload, sample) &&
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
    muon::backbone::ControlClient rpc_cli(mon_ctx, rpc_ep);
    muon::v1::GetStatusRequest req;
    muon::backbone::ControlCallOptions ropts{};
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
                        muon::online_pipe::kSlabFlagNone, 0x46583331U)) {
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
    muon::backbone::ControlClient rpc_cli(mon_ctx, rpc_ep);
    muon::backbone::ControlCallOptions ropts{};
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
                    muon::online_pipe::kSlabFlagEndOfStream, 0x46583331U);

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
  muon::online_pipe::PopulateTapSampleFromFrame(frame, schema, "track_mux", "run-test", 7U, sample, 0U);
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
  muon::backbone::BackboneContext pub_ctx(1);
  muon::backbone::SlabPool store(64U, 16384U);
  muon::backbone::DataPublisherOptions popts{};
  popts.pattern = muon::backbone::DataTransportPattern::PubSub;
  popts.sndhwm = 512;
  muon::backbone::DataPublisher pub(pub_ctx, store, ep, popts);
  pub.start();

  muon::backbone::BackboneContext sub_ctx(1);
  muon::online_pipe::SlabSourceConfig scfg{};
  scfg.endpoint = ep;
  scfg.pattern = muon::backbone::DataTransportPattern::PubSub;
  scfg.frames_per_batch = 64U;
  scfg.stop_on_eos = true;
  scfg.max_queued_bytes = 64U * 1024U;
  scfg.drop_oldest_on_overflow = true;
  muon::online_pipe::BackboneSlabSource src(sub_ctx, scfg);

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
    if (pub.publish(std::move(s), 1U, 0U, 0U, muon::online_pipe::kSlabFlagSync, 0x46583331U)) {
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
                      muon::online_pipe::kSlabFlagNone, 0x46583331U);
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
                    muon::online_pipe::kSlabFlagEndOfStream, 0x46583331U);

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

bool TestSlabSourceFastStopUnderActiveStream(const fs::path& tmp_dir, const fs::path& shentie_dat) {
  std::ifstream in(shentie_dat, std::ios::binary);
  std::vector<std::byte> raw_bytes(fs::file_size(shentie_dat));
  in.read(reinterpret_cast<char*>(raw_bytes.data()), static_cast<std::streamsize>(raw_bytes.size()));

  const std::string ep = "ipc://" + (tmp_dir / "fast_stop_slab.ipc").string();
  muon::backbone::BackboneContext pub_ctx(1);
  muon::backbone::BackboneContext sub_ctx(1);
  muon::backbone::SlabPool store(64U, 16384U);
  muon::backbone::DataPublisherOptions popts{};
  popts.pattern = muon::backbone::DataTransportPattern::PubSub;
  popts.sndhwm = 128;
  muon::backbone::DataPublisher pub(pub_ctx, store, ep, popts);
  pub.start();

  muon::edm::BatchSchema schema;
  std::string err;
  muon::online_pipe::SlabSourceConfig scfg{};
  scfg.endpoint = ep;
  scfg.pattern = muon::backbone::DataTransportPattern::PubSub;
  scfg.frames_per_batch = 16U;
  scfg.stop_on_eos = false;
  muon::online_pipe::BackboneSlabSource src(sub_ctx, scfg);
  if (!src.DeclareOutputColumns(schema, "slab_src", err) || !src.Open(schema, err)) {
    std::cerr << "fast_stop Open failed: " << err << "\n";
    return false;
  }

  std::atomic<bool> keep_publishing{true};
  std::thread pub_thread([&]() {
    std::uint64_t seq = 1;
    const std::size_t step = std::min<std::size_t>(8192U, raw_bytes.size());
    while (keep_publishing.load(std::memory_order_acquire)) {
      auto slab = store.acquire();
      if (!slab) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        continue;
      }
      std::memcpy(slab.data(), raw_bytes.data(), step);
      slab.set_size(step);
      const std::uint64_t s = seq++;
      (void)pub.publish(std::move(slab), 1U, s, s * 1000ULL,
                        muon::online_pipe::kSlabFlagNone, 0x46583331U);
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  });

  // Wait until at least one slab arrives, then request stop while publisher keeps streaming!
  for (int i = 0; i < 200 && src.Stats().slabs_received == 0U; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  const auto stop_t0 = std::chrono::steady_clock::now();
  src.RequestStop();

  bool saw_eof = false;
  for (int i = 0; i < 2000; ++i) {
    muon::edm::BatchFrame fr(schema);
    std::uint64_t bid = 0, s_no = 0, key = 0;
    bool eof = false;
    if (!src.NextBatch(fr, bid, s_no, key, eof, err)) {
      keep_publishing.store(false, std::memory_order_release);
      pub_thread.join();
      std::cerr << "fast_stop NextBatch failed: " << err << "\n";
      return false;
    }
    if (eof) {
      saw_eof = true;
      break;
    }
  }
  const auto stop_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                           std::chrono::steady_clock::now() - stop_t0)
                           .count();

  keep_publishing.store(false, std::memory_order_release);
  pub_thread.join();
  src.Close();
  pub.stop();
  sub_ctx.shutdown();
  pub_ctx.shutdown();

  if (!saw_eof || stop_ms > 1000) {
    std::cerr << "BackboneSlabSource fast stop failed: saw_eof=" << saw_eof
              << " stop_ms=" << stop_ms << "\n";
    return false;
  }
  return true;
}

bool TestTrackSinkSegmentedBoundedRotation(const fs::path& tmp_dir) {
  const fs::path out_dir = tmp_dir / "track_ring";
  fs::create_directories(out_dir);
  const fs::path base_path = out_dir / "tracks.jsonl";

  muon::edm::BatchSchema schema;
  std::string err;
  const auto trk_slot =
      schema.DeclareColumn("tracks", muon::edm::Track::kTypeName, "fitter", &err);
  if (trk_slot == muon::edm::kInvalidSlotId) {
    std::cerr << "track_ring schema declare failed: " << err << "\n";
    return false;
  }

  muon::online_pipe::BackboneTrackSink sink(
      nullptr, "fitter", "run-ring", base_path.string(), {"tracks"}, "jsonl");
  muon::online_pipe::TrackRotationPolicy rot{};
  rot.max_segment_bytes = 64ULL;  // Rotate after every frame (~100+ B JSONL line)
  rot.max_retained_segments = 2U;
  sink.SetRotationPolicy(rot);

  if (!sink.Open(schema, err)) {
    std::cerr << "track_ring Open failed: " << err << "\n";
    return false;
  }
  for (int i = 0; i < 6; ++i) {
    muon::edm::BatchFrame fr(schema);
    auto& col = fr.MutableColumn<muon::edm::Track>(trk_slot);
    muon::edm::Track t{};
    t.event_key = static_cast<std::uint64_t>(i + 1);
    t.n_layers_x = 3;
    t.n_layers_y = 3;
    col.push_back(t);
    if (!sink.Consume(fr, err)) {
      std::cerr << "track_ring Consume failed: " << err << "\n";
      return false;
    }
  }
  if (!sink.Close(err)) {
    std::cerr << "track_ring Close failed: " << err << "\n";
    return false;
  }

  std::size_t seg_files = 0U;
  for (const auto& entry : fs::directory_iterator(out_dir)) {
    if (entry.is_regular_file() && entry.path().extension() == ".jsonl") {
      ++seg_files;
    }
  }
  if (seg_files == 0U || seg_files > 2U || fs::exists(out_dir / "tracks_seg_000000.jsonl")) {
    std::cerr << "track_ring bounded eviction failed: seg_files=" << seg_files << "\n";
    return false;
  }
  return true;
}

bool TestSlabSourcePerSlabHostMonoPreservation(const fs::path& tmp_dir,
                                               const fs::path& dat_path) {
  const auto raw = ReadFileBytes(dat_path);
  if (raw.size() < 2048U) {
    std::cerr << "per_slab_mono failed to read fixture\n";
    return false;
  }
  const std::string ep = "ipc://" + (tmp_dir / "slab_mono.ipc").string();
  muon::backbone::BackboneContext pub_ctx(1);
  muon::backbone::BackboneContext sub_ctx(1);
  muon::backbone::SlabPool store(16U, 64U * 1024U);
  muon::backbone::DataPublisherOptions popts{};
  popts.pattern = muon::backbone::DataTransportPattern::PubSub;
  muon::backbone::DataPublisher pub(pub_ctx, store, ep, popts);
  pub.start();

  muon::online_pipe::SlabSourceConfig scfg{};
  scfg.endpoint = ep;
  scfg.pattern = muon::backbone::DataTransportPattern::PubSub;
  scfg.frames_per_batch = 64U;
  scfg.stop_on_eos = true;
  muon::online_pipe::BackboneSlabSource src(sub_ctx, scfg);

  muon::edm::BatchSchema schema;
  std::string err;
  if (!src.DeclareOutputColumns(schema, "primary", err) || !src.Open(schema, err)) {
    std::cerr << "per_slab_mono open failed: " << err << "\n";
    return false;
  }
  const auto slot = schema.FindSlot("raw.bytes");
  for (int i = 0; i < 200; ++i) {
    auto s = store.acquire();
    s.set_size(0U);
    if (pub.publish(std::move(s), 1U, 0U, 0U, muon::online_pipe::kSlabFlagSync, 0x46583331U)) {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      if (src.Stats().sync_slabs_ignored > 0U) break;
    }
  }

  // Publish two chunks with host monotonic timestamps 20 s apart so both land in one 64-frame
  // BatchFrame; verify NextBatch emits distinct RawBytesSlice rows preserving both timestamps.
  const std::size_t half = std::min<std::size_t>(raw.size() / 2U, 4096U);
  const std::uint64_t t0 = 10'000'000'000ULL;
  const std::uint64_t t1 = 30'000'000'000ULL;
  auto pub_chunk = [&](const std::byte* ptr, std::size_t len, std::uint64_t seq, std::uint64_t ts,
                       std::uint32_t flags) {
    auto slab = store.acquire();
    while (!slab) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
      slab = store.acquire();
    }
    if (ptr != nullptr && len > 0U) {
      std::memcpy(slab.data(), ptr, len);
    }
    slab.set_size(len);
    (void)pub.publish(std::move(slab), 1U, seq, ts, flags, 0x46583331U);
  };
  pub_chunk(raw.data(), half, 1U, t0, muon::online_pipe::kSlabFlagNone);
  pub_chunk(raw.data() + half, half, 2U, t1, muon::online_pipe::kSlabFlagNone);
  pub_chunk(nullptr, 0U, 3U, t1 + 1'000'000'000ULL, muon::online_pipe::kSlabFlagEndOfStream);

  bool saw_t0 = false;
  bool saw_t1 = false;
  for (int i = 0; i < 64; ++i) {
    muon::edm::BatchFrame fr(schema);
    std::uint64_t bid = 0, sno = 0, key = 0;
    bool eof = false;
    if (!src.NextBatch(fr, bid, sno, key, eof, err)) {
      std::cerr << "per_slab_mono NextBatch failed: " << err << "\n";
      return false;
    }
    if (eof) break;
    const auto& col = fr.ConstColumn<muon::edm::RawBytesSlice>(slot);
    for (const auto& sl : col.rows()) {
      if (sl.host_mono_ns == t0) saw_t0 = true;
      if (sl.host_mono_ns == t1) saw_t1 = true;
    }
  }
  src.Close();
  pub.stop();
  sub_ctx.shutdown();
  pub_ctx.shutdown();
  if (!saw_t0 || !saw_t1) {
    std::cerr << "per_slab_mono failed: saw_t0=" << saw_t0 << " saw_t1=" << saw_t1 << "\n";
    return false;
  }
  return true;
}

bool TestDualWorkingPointOnlinePublishing(const fs::path& tmp_dir) {
  muon::edm::RegisterBuiltinEdmColumns();
  muon::edm::BatchSchema schema;
  std::string err;
  const auto tr_slot =
      schema.DeclareColumn("tracks", muon::edm::Track::kTypeName, "track_fitter", &err);
  if (tr_slot == muon::edm::kInvalidSlotId) {
    std::cerr << "dual_wp DeclareColumn failed: " << err << "\n";
    return false;
  }

  const std::string state_ep = "ipc://" + (tmp_dir / "dual_wp_state.ipc").string();
  muon::backbone::BackboneContext pub_ctx(1);
  muon::backbone::StatePublisher state_pub(pub_ctx, state_ep);
  state_pub.start();

  muon::backbone::BackboneContext sub_ctx(1);
  muon::backbone::StateSubscriber sub(sub_ctx, state_ep);
  sub.subscribe(muon::online_pipe::kTopicPipelineTracks);  // prefix matches tight & mva subtopics too!

  std::mutex rx_mu;
  muon::v1::PipelineTapSample got_all;
  muon::v1::PipelineTapSample got_tight;
  muon::v1::PipelineTapSample got_mva;
  bool has_all = false;
  bool has_tight = false;
  bool has_mva = false;
  sub.set_handler([&](std::string_view topic, std::string_view payload) {
    muon::v1::PipelineTapSample s;
    if (!muon::backbone::StateSubscriber::parse_proto(payload, s)) return;
    std::lock_guard<std::mutex> lk(rx_mu);
    if (topic == muon::online_pipe::kTopicPipelineTracks) {
      got_all = std::move(s);
      has_all = true;
    } else if (topic == muon::online_pipe::kTopicPipelineTracksTight) {
      got_tight = std::move(s);
      has_tight = true;
    } else if (topic == muon::online_pipe::kTopicPipelineTracksMva) {
      got_mva = std::move(s);
      has_mva = true;
    }
  });
  sub.start();
  std::this_thread::sleep_for(std::chrono::milliseconds(60));

  muon::online_pipe::BackboneTrackSink sink(&state_pub, "site_transform", "run-dual-wp");
  sink.SetDualCategoryPublishing(true);
  std::uint64_t cb_t1 = 0, cb_t2 = 0, cb_guard = 0;
  sink.SetWorkingPointTrackCallback(
      [&](std::uint64_t t1, std::uint64_t t2, std::uint64_t t2_g) {
        cb_t1 += t1;
        cb_t2 += t2;
        cb_guard += t2_g;
      });
  if (!sink.Open(schema, err)) {
    std::cerr << "dual_wp sink Open failed: " << err << "\n";
    return false;
  }

  muon::edm::BatchFrame frame(schema);
  auto& col = frame.MutableColumn<muon::edm::Track>(tr_slot);
  // Track 1: 6-of-6 passing both Tier-1 Tight and Tier-2 MVA + Guard
  muon::edm::Track t_both{};
  t_both.event_key = 1U;
  t_both.n_layers_x = 3U;
  t_both.n_layers_y = 3U;
  t_both.rmse_x_mm = 0.3;
  t_both.rmse_y_mm = 0.4;
  t_both.quality_flags = static_cast<std::uint8_t>(
      muon::edm::kTrackPassTier1Tight | muon::edm::kTrackPassTier2Mva |
      muon::edm::kTrackPassStabilityGuard);
  col.push_back(t_both);

  // Track 2: 5-of-6 passing ONLY Tier-2 MVA + Guard
  muon::edm::Track t_mva_only{};
  t_mva_only.event_key = 2U;
  t_mva_only.n_layers_x = 3U;
  t_mva_only.n_layers_y = 2U;
  t_mva_only.rmse_x_mm = 0.5;
  t_mva_only.rmse_y_mm = 0.6;
  t_mva_only.quality_flags = static_cast<std::uint8_t>(
      muon::edm::kTrackMissingPlane | muon::edm::kTrackPassTier2Mva |
      muon::edm::kTrackPassStabilityGuard);
  col.push_back(t_mva_only);

  // Track 3: 5-of-6 passing ONLY Tier-2 MVA (unguarded burst event)
  muon::edm::Track t_mva_unguarded{};
  t_mva_unguarded.event_key = 3U;
  t_mva_unguarded.n_layers_x = 2U;
  t_mva_unguarded.n_layers_y = 3U;
  t_mva_unguarded.rmse_x_mm = 0.7;
  t_mva_unguarded.rmse_y_mm = 0.8;
  t_mva_unguarded.quality_flags = static_cast<std::uint8_t>(
      muon::edm::kTrackMissingPlane | muon::edm::kTrackPassTier2Mva);
  col.push_back(t_mva_unguarded);
  frame.MarkSlotWritten(tr_slot);

  if (!sink.Consume(frame, err) || !sink.Close(err)) {
    std::cerr << "dual_wp sink Consume/Close failed: " << err << "\n";
    return false;
  }

  for (int i = 0; i < 100; ++i) {
    {
      std::lock_guard<std::mutex> lk(rx_mu);
      if (has_all && has_tight && has_mva) break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }

  sub.stop();
  state_pub.stop();
  sub_ctx.shutdown();
  pub_ctx.shutdown();

  if (!has_all || !has_tight || !has_mva) {
    std::cerr << "dual_wp missing topic(s): all=" << has_all << " tight=" << has_tight
              << " mva=" << has_mva << "\n";
    return false;
  }
  if (cb_t1 != 1U || cb_t2 != 3U || cb_guard != 2U) {
    std::cerr << "dual_wp callback counts mismatch: t1=" << cb_t1 << " t2=" << cb_t2
              << " guard=" << cb_guard << "\n";
    return false;
  }
  if (got_all.tracks_size() != 3 || got_tight.tracks_size() != 1 || got_mva.tracks_size() != 3) {
    std::cerr << "dual_wp track count mismatch: all=" << got_all.tracks_size()
              << " tight=" << got_tight.tracks_size() << " mva=" << got_mva.tracks_size() << "\n";
    return false;
  }
  if (got_tight.tracks(0).event_key() != 1U ||
      (got_tight.tracks(0).quality_flags() & muon::edm::kTrackPassTier1Tight) == 0U) {
    std::cerr << "dual_wp tight track mismatch\n";
    return false;
  }
  return true;
}

bool TestPipelineServiceTopologyValidateAndIdleGuardedReload(const fs::path& tmp_dir,
                                                             const fs::path& dat_path) {
  const fs::path src_t1 =
      fs::path(MUON_WORKSPACE_ROOT) / "core/configs/topologies/T1_standard_muon.toml";
  std::ifstream ifs(src_t1, std::ios::binary);
  if (!ifs.is_open()) {
    std::cerr << "failed to read T1_standard_muon.toml\n";
    return false;
  }
  std::ostringstream oss;
  oss << ifs.rdbuf();
  std::string base_toml = oss.str();
  const std::string abs_site_cfg =
      (fs::path(MUON_WORKSPACE_ROOT) / "legacy/config/shentie").string();
  const std::string needle = "site_config_dir = \"legacy/config/shentie\"";
  if (const auto pos = base_toml.find(needle); pos != std::string::npos) {
    base_toml.replace(pos, needle.size(), "site_config_dir = \"" + abs_site_cfg + "\"");
  }

  const fs::path active_toml_path = tmp_dir / "active_topology.toml";
  {
    std::ofstream ofs(active_toml_path, std::ios::binary | std::ios::trunc);
    ofs << base_toml;
  }

  const std::string slab_ep = "ipc://" + (tmp_dir / "topo_slab.ipc").string();
  const std::string state_ep = "ipc://" + (tmp_dir / "topo_state.ipc").string();
  const std::string rpc_ep = "ipc://" + (tmp_dir / "topo_rpc.ipc").string();
  const std::string daq_state_ep = "ipc://" + (tmp_dir / "topo_daq_state.ipc").string();

  muon::backbone::BackboneContext ext_ctx(1);
  muon::backbone::SlabPool store(64U, 65536U);
  muon::backbone::DataPublisherOptions popts{};
  popts.pattern = muon::backbone::DataTransportPattern::PubSub;
  popts.sndhwm = 512;
  muon::backbone::DataPublisher pub(ext_ctx, store, slab_ep, popts);
  pub.start();

  muon::backbone::StatePublisher daq_state_pub(ext_ctx, daq_state_ep);
  daq_state_pub.start();

  muon::online_pipe::OnlinePipeConfig cfg{};
  cfg.config_path = active_toml_path.string();
  cfg.detector = "shentie";
  cfg.slab_endpoint = slab_ep;
  cfg.pattern = muon::backbone::DataTransportPattern::PubSub;
  cfg.stop_on_eos = false;
  cfg.state_pub_endpoint = state_ep;
  cfg.rpc_endpoint = rpc_ep;
  cfg.daq_state_endpoint = daq_state_ep;
  cfg.telemetry_period_ms = 50U;
  cfg.quiet = true;

  std::atomic<int> app_rc{-1};
  std::string app_err;
  std::atomic<std::sig_atomic_t> stop_flag{0};
  std::thread app_thread([&]() {
    app_rc.store(muon::online_pipe::RunOnlinePipeApp(cfg, &stop_flag, app_err),
                 std::memory_order_release);
  });

  auto stop_and_join = [&]() {
    stop_flag.store(1, std::memory_order_release);
    if (app_thread.joinable()) {
      app_thread.join();
    }
    daq_state_pub.stop();
    pub.stop();
    ext_ctx.shutdown();
  };

  // Wait for GetTopology RPC readiness proving RunOnlinePipeApp is live & RPC bound.
  bool connected = false;
  for (int i = 0; i < 400; ++i) {
    if (app_rc.load(std::memory_order_acquire) != -1) {
      break;
    }
    muon::backbone::ControlClient probe_rpc(ext_ctx, rpc_ep);
    muon::backbone::ControlCallOptions popts_rpc{};
    popts_rpc.timeout = std::chrono::milliseconds(100);
    muon::v1::GetStatusRequest preq;
    const auto pres =
        probe_rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineTopologySnapshot>(
            "pipeline", "GetTopology", preq, popts_rpc);
    probe_rpc.stop();
    if (pres.status.ok) {
      connected = true;
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  if (!connected) {
    stop_and_join();
    std::cerr << "Topology RPC test failed to connect RPC endpoint (rc=" << app_rc.load()
              << " err='" << app_err << "')\n";
    return false;
  }

  muon::backbone::ControlClient rpc(ext_ctx, rpc_ep);
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(3000);

  // 1. GetTopology while idle: inspect nodes, edges, and StageRegistry catalog.
  {
    muon::v1::GetStatusRequest greq;
    const auto gres =
        rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineTopologySnapshot>(
            "muon.v1.PipelineService", "GetTopology", greq, ropts);
    if (!gres.status.ok) {
      stop_and_join();
      std::cerr << "GetTopology failed: " << gres.status.detail << "\n";
      return false;
    }
    const auto& snap = gres.reply;
    if (snap.pipeline_name() != "T1_standard_muon" || snap.active_run() ||
        snap.active_mode() != "idle" || snap.nodes_size() != 13 || snap.edges_size() < 12 ||
        snap.catalog_size() < 15 || snap.topology_toml().find("T1_standard_muon") == std::string::npos) {
      stop_and_join();
      std::cerr << "GetTopology snapshot mismatch: name=" << snap.pipeline_name()
                << " active=" << snap.active_run()
                << " mode=" << snap.active_mode()
                << " nodes=" << snap.nodes_size()
                << " edges=" << snap.edges_size()
                << " catalog=" << snap.catalog_size() << "\n";
      return false;
    }
    bool found_ev_builder = false;
    for (const auto& n : snap.nodes()) {
      if (n.stage_id() == "event_builder") {
        found_ev_builder = (n.stage_type() == "TriggerEventBuilder" &&
                            n.params_toml().find("window_triggers = 256") != std::string::npos &&
                            n.ports_size() > 0);
      }
    }
    bool found_typed_edge = false;
    for (const auto& e : snap.edges()) {
      if (!e.from_stage().empty() && !e.from_port().empty() && !e.to_stage().empty() &&
          !e.to_port().empty() && !e.column_tag().empty() && !e.edm_type().empty()) {
        found_typed_edge = true;
        break;
      }
    }
    bool found_cat_pre = false;
    bool found_cat_rec = false;
    for (const auto& c : snap.catalog()) {
      if (c.stage_type() == "PedestalSubtractor" && c.category() == "preprocess" &&
          !c.is_plugin() && c.ports_size() >= 2) {
        found_cat_pre = true;
      }
      if (c.stage_type() == "RansacWeightedTrackFitter" && c.category() == "recon" &&
          !c.is_plugin()) {
        found_cat_rec = true;
      }
    }
    if (!found_ev_builder || !found_typed_edge || !found_cat_pre || !found_cat_rec) {
      stop_and_join();
      std::cerr << "GetTopology detailed node/edge/catalog assertions failed\n";
      return false;
    }
  }

  // 2. ValidateTopology dry-run: valid TOML vs cycle TOML vs port/column mismatch TOML.
  {
    std::string valid_toml = base_toml;
    valid_toml.replace(valid_toml.find("T1_standard_muon"),
                       std::string("T1_standard_muon").size(),
                       "T1_dryrun_candidate");
    muon::v1::ValidateTopologyRequest vreq;
    vreq.set_topology_toml(valid_toml);
    const auto vres =
        rpc.call<muon::v1::ValidateTopologyRequest, muon::v1::ValidateTopologyResponse>(
            "pipeline", "ValidateTopology", vreq, ropts);
    if (!vres.status.ok || !vres.reply.valid() ||
        vres.reply.pipeline_name() != "T1_dryrun_candidate" ||
        vres.reply.resolved_nodes_size() != 13 || vres.reply.resolved_edges_size() < 12) {
      stop_and_join();
      std::cerr << "ValidateTopology valid TOML failed\n";
      return false;
    }

    // DAG cycle TOML
    const std::string cycle_toml = R"(
[pipeline]
name = "bad_cycle"
[[sources]]
id = "primary"
kind = "raw_dat"
[[stages]]
id = "st_a"
type = "Fx3PacketFramer"
from = ["st_b"]
[[stages]]
id = "st_b"
type = "Adas1128Decoder"
from = ["st_a"]
)";
    vreq.set_topology_toml(cycle_toml);
    const auto cres =
        rpc.call<muon::v1::ValidateTopologyRequest, muon::v1::ValidateTopologyResponse>(
            "muon.v1.PipelineService", "ValidateTopology", vreq, ropts);
    if (!cres.status.ok || cres.reply.valid() || cres.reply.diagnostics_size() == 0 ||
        cres.reply.diagnostics(0).severity() != "ERROR" ||
        cres.reply.diagnostics(0).stage_id().empty() ||
        cres.reply.diagnostics(0).message().find("cycle") == std::string::npos) {
      stop_and_join();
      std::cerr << "ValidateTopology cycle diagnostics failed\n";
      return false;
    }

    // Type/schema mismatch TOML (feeding RawDigi tag into SpacePoint port of track_fitter)
    const std::string mismatch_toml = R"(
[pipeline]
name = "bad_type_mismatch"
[[sources]]
id = "primary"
kind = "raw_dat"
[[stages]]
id = "fx3_framer"
type = "Fx3PacketFramer"
from = ["primary"]
[[stages]]
id = "decoder"
type = "Adas1128Decoder"
from = ["fx3_framer"]
[[stages]]
id = "bad_fitter"
type = "RansacWeightedTrackFitter"
from = ["decoder"]
ports = { spacepoints = "digis.raw" }
)";
    vreq.set_topology_toml(mismatch_toml);
    const auto mres =
        rpc.call<muon::v1::ValidateTopologyRequest, muon::v1::ValidateTopologyResponse>(
            "muon.v1.PipelineService", "ValidateTopology", vreq, ropts);
    if (!mres.status.ok || mres.reply.valid() || mres.reply.diagnostics_size() == 0 ||
        mres.reply.diagnostics(0).severity() != "ERROR" ||
        mres.reply.diagnostics(0).stage_id() != "bad_fitter") {
      stop_and_join();
      std::cerr << "ValidateTopology type mismatch diagnostics failed\n";
      return false;
    }
  }

  // 3. ReloadTopology MUST be rejected while DAQ run is active (active_run == true)!
  std::string reloaded_toml = base_toml;
  reloaded_toml.replace(reloaded_toml.find("T1_standard_muon"),
                        std::string("T1_standard_muon").size(),
                        "T1_reloaded_idle");
  reloaded_toml.replace(reloaded_toml.find("window_triggers = 256, events_per_frame = 16"),
                        std::string("window_triggers = 256, events_per_frame = 16").size(),
                        "window_triggers = 16, events_per_frame = 8");
  {
    muon::v1::DaqStatus ds_run;
    ds_run.mutable_identity()->set_domain("daq");
    ds_run.mutable_identity()->set_instance_id("daq-01");
    ds_run.set_state(muon::v1::DAQ_STATE_RUNNING);
    ds_run.set_run_id("run-busy-01");
    daq_state_pub.publish_proto("state/daq/status", ds_run);

    bool saw_active = false;
    for (int i = 0; i < 100; ++i) {
      muon::v1::GetStatusRequest greq;
      const auto gres =
          rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineTopologySnapshot>(
              "pipeline", "GetTopology", greq, ropts);
      if (gres.status.ok && gres.reply.active_run() && gres.reply.active_mode() == "live_daq") {
        saw_active = true;
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(15));
    }
    if (!saw_active) {
      stop_and_join();
      std::cerr << "Failed to observe active_run=true on GetTopology\n";
      return false;
    }

    muon::v1::ReloadTopologyRequest rreq;
    rreq.set_topology_toml(reloaded_toml);
    rreq.set_persist_to_active_path(true);
    const auto rres =
        rpc.call<muon::v1::ReloadTopologyRequest, muon::v1::ReloadTopologyResponse>(
            "muon.v1.PipelineService", "ReloadTopology", rreq, ropts);
    if (!rres.status.ok || rres.reply.ok()) {
      stop_and_join();
      std::cerr << "ReloadTopology MUST fail while active_run==true!\n";
      return false;
    }

    // Verify running pipeline and active TOML file were NOT touched!
    muon::v1::GetStatusRequest greq;
    const auto gres =
        rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineTopologySnapshot>(
            "pipeline", "GetTopology", greq, ropts);
    if (!gres.status.ok || gres.reply.pipeline_name() != "T1_standard_muon") {
      stop_and_join();
      std::cerr << "Active pipeline was mutated during rejected ReloadTopology!\n";
      return false;
    }
  }

  // 4. Transition DAQ back to IDLE -> ReloadTopology accepted, swaps atomically, persists TOML,
  //    and reconstructs real FX3 slabs under the reloaded pipeline!
  {
    muon::v1::DaqStatus ds_idle;
    ds_idle.mutable_identity()->set_domain("daq");
    ds_idle.mutable_identity()->set_instance_id("daq-01");
    ds_idle.set_state(muon::v1::DAQ_STATE_IDLE);
    daq_state_pub.publish_proto("state/daq/status", ds_idle);

    bool saw_idle = false;
    for (int i = 0; i < 100; ++i) {
      muon::v1::GetStatusRequest greq;
      const auto gres =
          rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineTopologySnapshot>(
              "pipeline", "GetTopology", greq, ropts);
      if (gres.status.ok && !gres.reply.active_run() && gres.reply.active_mode() == "idle") {
        saw_idle = true;
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(15));
    }
    if (!saw_idle) {
      stop_and_join();
      std::cerr << "Failed to observe active_run=false after DAQ_STATE_IDLE\n";
      return false;
    }

    muon::v1::ReloadTopologyRequest rreq;
    rreq.set_topology_toml(reloaded_toml);
    rreq.set_persist_to_active_path(true);
    const auto rres =
        rpc.call<muon::v1::ReloadTopologyRequest, muon::v1::ReloadTopologyResponse>(
            "muon.v1.PipelineService", "ReloadTopology", rreq, ropts);
    if (!rres.status.ok || !rres.reply.ok() || !rres.reply.validation().valid()) {
      stop_and_join();
      std::cerr << "Idle ReloadTopology failed: " << rres.status.detail << " / "
                << rres.reply.message() << "\n";
      return false;
    }

    // Verify GetTopology reflects new pipeline_name & updated stage params
    muon::v1::GetStatusRequest greq;
    const auto gres =
        rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineTopologySnapshot>(
            "muon.v1.PipelineService", "GetTopology", greq, ropts);
    if (!gres.status.ok || gres.reply.pipeline_name() != "T1_reloaded_idle") {
      stop_and_join();
      std::cerr << "GetTopology after ReloadTopology did not report T1_reloaded_idle\n";
      return false;
    }

    // Verify file persistence on disk
    std::ifstream persisted_ifs(active_toml_path, std::ios::binary);
    std::ostringstream persisted_oss;
    persisted_oss << persisted_ifs.rdbuf();
    if (persisted_oss.str().find("T1_reloaded_idle") == std::string::npos) {
      stop_and_join();
      std::cerr << "persist_to_active_path did not update active_topology.toml\n";
      return false;
    }

    // Allow PubSub ZMQ subscription to complete (~40 ms), then stream real FX3 slabs!
    std::this_thread::sleep_for(std::chrono::milliseconds(50));

    const std::vector<std::byte> raw_bytes = ReadFileBytes(dat_path);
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
                          muon::online_pipe::kSlabFlagNone, 0x46583331U)) {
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
                      muon::online_pipe::kSlabFlagEndOfStream, 0x46583331U);

    // Wait for the streamed EOS fixture (`f2_cosmic_t0.dat`) to completely drain through all
    // pipeline stages and QcEngine (event pool empty + counters unchanged across 4 consecutive
    // 30 ms polls) so no in-flight BatchFrame races with the subsequent ResetQc assertions.
    bool reconstructed_on_reloaded = false;
    std::uint64_t last_frames = 0U;
    std::uint64_t last_events = 0U;
    std::uint64_t last_qc_eval = 0U;
    int stable_polls = 0;
    for (int i = 0; i < 200; ++i) {
      const auto mres =
          rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
              "muon.v1.PipelineService", "GetStatus", greq, ropts);
      if (mres.status.ok && mres.reply.pipeline_name() == "T1_reloaded_idle" &&
          mres.reply.total_events() > 0U && mres.reply.has_live_qc() &&
          mres.reply.live_qc().events_evaluated() > 0U &&
          mres.reply.event_pool_in_use() == 0U) {
        if (mres.reply.total_frames() == last_frames &&
            mres.reply.total_events() == last_events &&
            mres.reply.live_qc().events_evaluated() == last_qc_eval) {
          if (++stable_polls >= 4) {
            reconstructed_on_reloaded = true;
            break;
          }
        } else {
          stable_polls = 0;
        }
        last_frames = mres.reply.total_frames();
        last_events = mres.reply.total_events();
        last_qc_eval = mres.reply.live_qc().events_evaluated();
      } else {
        stable_polls = 0;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(30));
    }
    if (!reconstructed_on_reloaded) {
      stop_and_join();
      std::cerr << "Reloaded pipeline did not reconstruct events from streamed slabs\n";
      return false;
    }

    // Verify qc_windows, detector_geometry, plane_efficiencies, and PipelineService/ResetQc RPC.
    const auto pre_reset =
        rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
            "muon.v1.PipelineService", "GetStatus", greq, ropts);
    if (!pre_reset.status.ok || pre_reset.reply.qc_windows_size() != 4 ||
        !pre_reset.reply.has_live_qc() || pre_reset.reply.live_qc().events_evaluated() == 0U ||
        !pre_reset.reply.live_qc().has_detector_geometry()) {
      stop_and_join();
      std::cerr << "Pre-ResetQc snapshot missing qc_windows/live_qc/detector_geometry\n";
      return false;
    }
    // Verify live QC profile hot-swap preserving accumulators (field_target -> open_sky_bench).
    const auto pre_events = pre_reset.reply.live_qc().events_evaluated();
    muon::v1::ResetQcRequest switch_req;
    switch_req.set_reason("unit_test_profile_switch");
    switch_req.set_issued_by("online_pipe_test");
    switch_req.set_qc_profile("open_sky_bench");
    switch_req.set_preserve_accumulators(true);
    const auto sw_res = rpc.call<muon::v1::ResetQcRequest, muon::v1::CommandResponse>(
        "muon.v1.PipelineService", "ResetQc", switch_req, ropts);
    if (!sw_res.status.ok || !sw_res.reply.accepted()) {
      stop_and_join();
      std::cerr << "PipelineService/ResetQc profile hot-swap failed\n";
      return false;
    }
    const auto post_switch =
        rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
            "muon.v1.PipelineService", "GetStatus", greq, ropts);
    if (!post_switch.status.ok || post_switch.reply.live_qc().profile_id() != "open_sky_bench" ||
        post_switch.reply.live_qc().events_evaluated() < pre_events) {
      stop_and_join();
      std::cerr << "Post-profile-switch snapshot lost accumulators or wrong profile_id\n";
      return false;
    }

    muon::v1::ResetQcRequest rq_req;
    rq_req.set_reason("unit_test_reset");
    rq_req.set_issued_by("online_pipe_test");
    const auto rq_res = rpc.call<muon::v1::ResetQcRequest, muon::v1::CommandResponse>(
        "muon.v1.PipelineService", "ResetQc", rq_req, ropts);
    if (!rq_res.status.ok || !rq_res.reply.accepted()) {
      stop_and_join();
      std::cerr << "PipelineService/ResetQc RPC failed\n";
      return false;
    }
    const auto post_reset =
        rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
            "muon.v1.PipelineService", "GetStatus", greq, ropts);
    if (!post_reset.status.ok || !post_reset.reply.has_live_qc() ||
        post_reset.reply.live_qc().events_evaluated() != 0U ||
        post_reset.reply.live_qc().last_reset_utc_ms() <= 0) {
      stop_and_join();
      std::cerr << "Post-ResetQc snapshot did not clear live_qc.events_evaluated\n";
      return false;
    }
  }

  // Cleanly stop via PipelineService/Stop RPC.
  {
    muon::v1::PipelineStopRequest sreq;
    sreq.set_reason("topology_test_done");
    const auto sres = rpc.call<muon::v1::PipelineStopRequest, muon::v1::CommandResponse>(
        "muon.v1.PipelineService", "Stop", sreq, ropts);
    if (!sres.status.ok || !sres.reply.accepted()) {
      stop_and_join();
      std::cerr << "PipelineService/Stop failed\n";
      return false;
    }
  }

  app_thread.join();
  rpc.stop();
  daq_state_pub.stop();
  pub.stop();
  ext_ctx.shutdown();
  if (app_rc.load() != 0) {
    std::cerr << "Reloaded RunOnlinePipeApp exited with rc=" << app_rc.load()
              << " err=" << app_err << "\n";
    return false;
  }
  return true;
}

bool TestConditionsLiveWalWatchAndReload(const fs::path& tmp_dir) {
  namespace v3 = muon::conditions::v3;
  v3::RegisterBuiltinConditionTypes();

  const fs::path pkg_dir = fs::path(MUON_WORKSPACE_ROOT) / "core/configs/conditions/shentie";
  const fs::path db_dir = tmp_dir / "wal_watch_cond";
  fs::create_directories(db_dir);
  const fs::path db_path = db_dir / "conditions.db";
  std::string err;
  if (!v3::ConditionsEditor::InitStore(db_path.string(), pkg_dir.string(), "wal-test-01",
                                       "wal_test", err, "standalone")) {
    std::cerr << "InitStore failed: " << err << "\n";
    return false;
  }

  const fs::path src_t1 =
      fs::path(MUON_WORKSPACE_ROOT) / "core/configs/topologies/T1_standard_muon.toml";
  const std::string slab_ep = "ipc://" + (tmp_dir / "wal_slab.ipc").string();
  const std::string state_ep = "ipc://" + (tmp_dir / "wal_state.ipc").string();
  const std::string rpc_ep = "ipc://" + (tmp_dir / "wal_rpc.ipc").string();

  muon::backbone::BackboneContext ext_ctx(1);
  muon::backbone::SlabPool store(64U, 65536U);
  muon::backbone::DataPublisher pub(ext_ctx, store, slab_ep,
                              muon::backbone::DataPublisherOptions{muon::backbone::DataTransportPattern::PubSub, 256});
  pub.start();

  muon::online_pipe::OnlinePipeConfig cfg{};
  cfg.config_path = src_t1.string();
  cfg.conditions_db_dir = db_dir.string();
  cfg.slab_endpoint = slab_ep;
  cfg.pattern = muon::backbone::DataTransportPattern::PubSub;
  cfg.stop_on_eos = false;
  cfg.state_pub_endpoint = state_ep;
  cfg.rpc_endpoint = rpc_ep;
  cfg.telemetry_period_ms = 50U;
  cfg.quiet = true;

  std::atomic<int> app_rc{-1};
  std::string app_err;
  std::atomic<std::sig_atomic_t> stop_flag{0};
  std::thread app_thread([&]() {
    app_rc.store(muon::online_pipe::RunOnlinePipeApp(cfg, &stop_flag, app_err),
                 std::memory_order_release);
  });

  auto stop_and_join = [&]() {
    stop_flag.store(1, std::memory_order_release);
    if (app_thread.joinable()) app_thread.join();
    pub.stop();
    ext_ctx.shutdown();
  };

  bool connected = false;
  {
    muon::backbone::ControlClient probe(ext_ctx, rpc_ep);
    for (int i = 0; i < 200; ++i) {
      if (app_rc.load(std::memory_order_acquire) != -1) break;
      if (!fs::exists(tmp_dir / "wal_rpc.ipc")) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        continue;
      }
      muon::backbone::ControlCallOptions ropts{};
      ropts.timeout = std::chrono::milliseconds(250);
      muon::v1::GetStatusRequest qreq;
      const auto res =
          probe.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
              "pipeline", "GetStatus", qreq, ropts);
      if (res.status.ok) {
        connected = true;
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    probe.stop();
  }
  if (!connected) {
    stop_and_join();
    std::cerr << "TestConditionsLiveWalWatchAndReload: pipe failed to start: " << app_err << "\n";
    return false;
  }

  // Commit a new epoch=5 planar.trigger_logic window into online while online_pipe runs in kLiveWalWatch!
  {
    std::unique_ptr<v3::SqliteConditionsStoreV3> wstore;
    if (!v3::SqliteConditionsStoreV3::OpenWriter(db_path.string(), wstore, err)) {
      stop_and_join();
      std::cerr << "OpenWriter failed: " << err << "\n";
      return false;
    }
    v3::ConditionMeta meta{};
    meta.author = "wal_test";
    meta.created_utc = "2026-12-22T00:05:00Z";
    meta.pedigree = "CALIBRATED";
    v3::ConditionDocument doc;
    if (!v3::ConditionDocument::FromJsonTreeString(
            v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1", meta, std::nullopt,
            R"({"trigger_chambers_min":3,"fired_strips_min":2,"window_ticks":24,"deadtime_ticks":0})",
            doc, err)) {
      stop_and_join();
      std::cerr << "FromJsonTreeString failed: " << err << "\n";
      return false;
    }
    std::string sha;
    const std::int64_t ts = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                std::chrono::system_clock::now().time_since_epoch())
                                .count();
    if (!wstore->PutPayload(doc, v3::PayloadFormat::kJsonZst, ts, sha, err)) {
      stop_and_join();
      std::cerr << "PutPayload failed: " << err << "\n";
      return false;
    }
    v3::WindowInsertSpec wi{};
    wi.condition_type = v3::PlanarTriggerLogic::kTypeId;
    wi.timeline = v3::kTimelineOnline;
    wi.valid_from_ns = ts;
    wi.is_epoch_promotion = true;
    wi.epoch_id = 5U;
    wi.payload_sha256 = sha;
    wi.committed_utc_ns = ts;
    wi.author = "wal_test";
    std::uint64_t oseq = 0, lseq = 0;
    if (!wstore->InsertWindow(wi, oseq, lseq, err) || !wstore->CheckpointWal(false, err)) {
      stop_and_join();
      std::cerr << "InsertWindow failed: " << err << "\n";
      return false;
    }
  }

  muon::backbone::ControlClient rpc(ext_ctx, rpc_ep);
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(1500);
  muon::v1::ReloadConditionsRequest rreq;
  rreq.set_reason("s3_w9_probe_now");
  const auto rrep =
      rpc.call<muon::v1::ReloadConditionsRequest, muon::v1::CommandResponse>(
          "pipeline", "ReloadConditions", rreq, ropts);
  if (!rrep.status.ok || !rrep.reply.accepted() || rrep.reply.state() != "conditions_reloaded") {
    rpc.stop();
    stop_and_join();
    std::cerr << "ReloadConditions failed: " << rrep.status.error_code << " " << rrep.reply.message() << "\n";
    return false;
  }

  muon::v1::GetStatusRequest greq;
  const auto grep =
      rpc.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
          "pipeline", "GetStatus", greq, ropts);
  rpc.stop();
  stop_and_join();
  if (!grep.status.ok) {
    std::cerr << "GetStatus after ReloadConditions failed\n";
    return false;
  }
  return true;
}

bool TestSlabSourcePreservesHistoricalEpochUtcTimestamp(const fs::path& tmp_dir,
                                                       const fs::path& dat_path) {
  muon::edm::RegisterBuiltinEdmColumns();
  const std::vector<std::byte> raw_bytes = ReadFileBytes(dat_path);
  constexpr std::uint64_t kHistoricalUtcNs = 1'700'000'123'456'000'000ULL;
  const std::string ep = "inproc://slab_hist_utc_" + std::to_string(static_cast<long>(::getpid()));

  muon::backbone::BackboneContext ctx(0);
  muon::backbone::SlabPool store(16U, 16384U);
  muon::backbone::DataPublisherOptions popts{};
  popts.pattern = muon::backbone::DataTransportPattern::PushPull;
  muon::backbone::DataPublisher pub(ctx, store, ep, popts);
  pub.start();

  muon::online_pipe::SlabSourceConfig scfg{};
  scfg.endpoint = ep;
  scfg.pattern = muon::backbone::DataTransportPattern::PushPull;
  scfg.frames_per_batch = 16U;
  scfg.stop_on_eos = true;
  muon::online_pipe::BackboneSlabSource src(ctx, scfg);
  muon::edm::BatchSchema schema;
  std::string err;
  if (!src.DeclareOutputColumns(schema, "primary", err) || !src.Open(schema, err)) {
    std::cerr << "hist_utc Open failed: " << err << "\n";
    return false;
  }
  for (int i = 0; i < 100; ++i) {
    const auto before = pub.published_count();
    auto s = store.acquire();
    s.set_size(0U);
    (void)pub.publish(std::move(s), 1U, 0U, 0U, muon::online_pipe::kSlabFlagSync, 0x46583331U);
    std::this_thread::sleep_for(std::chrono::milliseconds(3));
    if (pub.published_count() > before) break;
  }
  {
    auto s = store.acquire();
    const std::size_t n = std::min<std::size_t>(raw_bytes.size(), 16384U);
    std::memcpy(s.data(), raw_bytes.data(), n);
    s.set_size(n);
    (void)pub.publish(std::move(s), 1U, 1U, kHistoricalUtcNs,
                      muon::online_pipe::kSlabFlagNone, 0x46583331U);
  }
  {
    auto eos = store.acquire();
    eos.set_size(0U);
    (void)pub.publish(std::move(eos), 1U, 2U, kHistoricalUtcNs,
                      muon::online_pipe::kSlabFlagEndOfStream, 0x46583331U);
  }
  muon::edm::BatchFrame fr(schema);
  std::uint64_t bid = 0, sno = 0, ekey = 0;
  bool eof = false;
  const bool ok = src.NextBatch(fr, bid, sno, ekey, eof, err);
  const std::uint64_t got_ts = fr.timestamp_ns();
  src.Close();
  pub.stop();
  ctx.shutdown();
  (void)tmp_dir;
  if (!ok || eof || got_ts != kHistoricalUtcNs) {
    std::cerr << "historical UTC timestamp not preserved: ok=" << ok << " eof=" << eof
              << " got=" << got_ts << " expected=" << kHistoricalUtcNs << "\n";
    return false;
  }
  return true;
}

bool TestTrackSinkRecoversExistingSegmentsAcrossRestart(const fs::path& tmp_dir) {
  const fs::path out_dir = tmp_dir / "track_restart_ring";
  fs::create_directories(out_dir);
  const fs::path base_path = out_dir / "tracks.jsonl";
  for (const char* name : {"tracks_seg_000000.jsonl", "tracks_seg_000001.jsonl",
                           "tracks_seg_000002.jsonl"}) {
    std::ofstream(out_dir / name) << "{}\n";
  }

  muon::edm::BatchSchema schema;
  std::string err;
  const auto trk_slot =
      schema.DeclareColumn("tracks", muon::edm::Track::kTypeName, "fitter", &err);
  if (trk_slot == muon::edm::kInvalidSlotId) return false;

  muon::online_pipe::BackboneTrackSink sink(
      nullptr, "fitter", "run-restart", base_path.string(), {"tracks"}, "jsonl");
  muon::online_pipe::TrackRotationPolicy rot{};
  rot.max_segment_bytes = 4096ULL;
  rot.max_retained_segments = 2U;
  sink.SetRotationPolicy(rot);
  if (!sink.Open(schema, err)) {
    std::cerr << "track_restart Open failed: " << err << "\n";
    return false;
  }
  muon::edm::BatchFrame fr(schema);
  muon::edm::Track t{};
  t.event_key = 42U;
  fr.MutableColumn<muon::edm::Track>(trk_slot).push_back(t);
  if (!sink.Consume(fr, err) || !sink.Close(err)) {
    std::cerr << "track_restart Consume/Close failed: " << err << "\n";
    return false;
  }
  if (fs::exists(out_dir / "tracks_seg_000000.jsonl") ||
      fs::exists(out_dir / "tracks_seg_000001.jsonl") ||
      !fs::exists(out_dir / "tracks_seg_000002.jsonl") ||
      !fs::exists(out_dir / "tracks_seg_000003.jsonl")) {
    std::cerr << "track_restart segment recovery/eviction mismatch\n";
    return false;
  }
  return true;
}

bool TestRelocatedShareDiscoveryBareTopologyAndQc(const fs::path& tmp_dir) {
  // Verify OnlinePipeApp resolves bare topology ("T1_standard_muon.toml"), detector ("shentie"),
  // and QC profiles via runtime dladdr (<prefix>/share/muon_core/{topologies,conditions,qc})
  // from an isolated empty working directory with zero workspace source paths!
  const fs::path isolated_cwd = tmp_dir / "isolated_cwd";
  fs::create_directories(isolated_cwd);
  const fs::path saved_cwd = fs::current_path();
  fs::current_path(isolated_cwd);

  struct CwdRestore {
    fs::path prev;
    ~CwdRestore() {
      std::error_code ec;
      fs::current_path(prev, ec);
    }
  } restore{saved_cwd};

  muon::backbone::BackboneContext ctx(0);
  muon::backbone::SlabPool store(8U, 4096U);
  const std::string slab_ep = "inproc://reloc_share_slab";
  muon::backbone::DataPublisher pub(ctx, store, slab_ep);
  pub.start();

  muon::online_pipe::OnlinePipeConfig cfg{};
  cfg.shared_context = &ctx;
  cfg.config_path = "T1_standard_muon.toml";  // bare filename resolved via share/muon_core/topologies
  cfg.detector = "shentie";                   // resolved via share/muon_core/conditions/shentie
  cfg.qc_profile = "field_target";            // resolved via share/muon_core/qc
  cfg.slab_endpoint = slab_ep;
  cfg.state_pub_endpoint = "inproc://reloc_share_state";
  cfg.rpc_endpoint = "inproc://reloc_share_rpc";
  cfg.workers = 1U;
  cfg.quiet = true;

  muon::online_pipe::OnlinePipeApp app(cfg);
  std::string err;
  if (!app.Start(err)) {
    std::cerr << "Bare topology OnlinePipeApp::Start failed: " << err << "\n";
    pub.stop();
    ctx.shutdown();
    return false;
  }

  muon::v1::PipelineMetricsSnapshot snap;
  if (!app.GetStatusSnapshot(snap) || snap.pipeline_name() != "T1_standard_muon") {
    std::cerr << "Bare topology GetStatusSnapshot mismatch\n";
    app.Stop();
    pub.stop();
    ctx.shutdown();
    return false;
  }

  // Also test ResetQc loading another installed QC profile ("open_sky_bench") via runtime share/ discovery!
  muon::v1::ResetQcRequest rreq;
  rreq.set_qc_profile("open_sky_bench");
  rreq.set_reason("verify_relocated_qc_dir");
  muon::v1::CommandResponse rrep;
  if (!app.ResetQc(rreq, rrep) || !rrep.accepted()) {
    std::cerr << "ResetQc(open_sky_bench) failed: " << rrep.message() << "\n";
    app.Stop();
    pub.stop();
    ctx.shutdown();
    return false;
  }

  app.Stop();
  pub.stop();
  ctx.shutdown();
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
  if (!TestSlabSourcePreservesHistoricalEpochUtcTimestamp(tmp_dir.path, shentie_dat)) {
    return EXIT_FAILURE;
  }
  if (!TestTrackSinkRecoversExistingSegmentsAcrossRestart(tmp_dir.path)) {
    return EXIT_FAILURE;
  }
  if (!TestSlabSourcePerSlabHostMonoPreservation(tmp_dir.path, shentie_dat)) {
    return EXIT_FAILURE;
  }
  if (!TestSlabSourceBoundedOverflowDropOldest(tmp_dir.path, shentie_dat)) {
    return EXIT_FAILURE;
  }
  if (!TestSlabSourceFastStopUnderActiveStream(tmp_dir.path, shentie_dat)) {
    return EXIT_FAILURE;
  }
  if (!TestTrackSinkSegmentedBoundedRotation(tmp_dir.path)) {
    return EXIT_FAILURE;
  }
  if (!TestRunOnlinePipeAppEndToEnd(tmp_dir.path, shentie_dat)) {
    return EXIT_FAILURE;
  }
  if (!TestTapReflectionNoClobberAndMultiOutput(tmp_dir.path)) {
    return EXIT_FAILURE;
  }
  if (!TestDualWorkingPointOnlinePublishing(tmp_dir.path)) {
    return EXIT_FAILURE;
  }
  if (!TestPipelineServiceTopologyValidateAndIdleGuardedReload(tmp_dir.path, shentie_dat)) {
    return EXIT_FAILURE;
  }
  if (!TestConditionsLiveWalWatchAndReload(tmp_dir.path)) {
    return EXIT_FAILURE;
  }
  if (!TestRelocatedShareDiscoveryBareTopologyAndQc(tmp_dir.path)) {
    return EXIT_FAILURE;
  }

  std::cout << "online_pipe_test ok\n";
  return EXIT_SUCCESS;
}
