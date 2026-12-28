#include "muon/online_pipe/slab_source.hh"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstring>
#include <deque>
#include <mutex>
#include <utility>
#include <vector>

#include "muon/edm/planar_edm.hh"
#include "muon/online_pipe/frame_proto.hh"
#include "muon/wire/fx3/common.hh"
#include "muon/wire/fx3/stream_demuxer.hh"

namespace muon::online_pipe {

namespace {

struct PendingSlab {
  muon::backbone::SlabHandle inproc_slab{};
  std::vector<std::byte> copy_bytes{};
  std::size_t byte_len{0};
  std::uint64_t mono_ns{0};
  std::uint32_t flags{0};

  const std::byte* data() const noexcept {
    if (inproc_slab.valid()) {
      return inproc_slab.data();
    }
    return copy_bytes.data();
  }
};

struct FramedSubSlice {
  std::size_t byte_offset{0};
  std::size_t byte_length{0};
  std::uint32_t frame_count{0};
  std::uint16_t first_frame_index{0};
  std::uint64_t stream_offset_bytes{0};
  std::uint64_t host_mono_ns{0};
};

struct FramedBatch {
  std::vector<std::byte> bytes{};
  std::vector<FramedSubSlice> slices{};
  std::uint32_t frame_count{0};
  std::uint64_t first_recorded_utc_ns{0};
};

// 2000-01-01T00:00:00Z in nanoseconds; timestamps below this are treated as monotonic uptime.
inline constexpr std::uint64_t kMinAuthoritativeEpochUtcNs = 946'684'800'000'000'000ULL;

}  // namespace

struct BackboneSlabSource::Impl {
  muon::backbone::BackboneContext& ctx;
  SlabSourceConfig cfg;
  std::unique_ptr<muon::backbone::DataSubscriber> sub;

  std::mutex mu;
  std::condition_variable cv;
  std::condition_variable space_cv;
  std::deque<PendingSlab> slab_queue;
  std::size_t current_queued_bytes{0};
  std::atomic<bool> eos_reached_flag{false};
  std::atomic<bool> stop_requested_atomic{false};
  bool stop_requested{false};
  bool eos_reached{false};
  bool open{false};
  std::uint64_t last_seq{0};
  std::string active_run_id{};
  std::uint64_t eos_epoch{0};
  std::atomic<bool> skip_baseline_slabs{false};

  // Counters updated under mu or atomically
  std::atomic<std::uint64_t> slabs_received{0};
  std::atomic<std::uint64_t> sync_slabs_ignored{0};
  std::atomic<std::uint64_t> eos_slabs_received{0};
  std::atomic<std::uint64_t> sequence_gaps{0};
  std::atomic<std::uint64_t> bytes_received{0};
  std::atomic<std::uint64_t> fx3_frames_demuxed{0};
  std::atomic<std::uint64_t> status_frames_skipped{0};
  std::atomic<std::uint64_t> batches_emitted{0};
  std::atomic<std::uint64_t> slabs_dropped_overflow{0};
  std::atomic<std::uint64_t> bytes_dropped_overflow{0};
  std::atomic<std::uint64_t> queued_slab_bytes_atomic{0};
  std::atomic<std::uint64_t> last_data_slab_mono_ns{0};
  std::function<void()> on_open_cb{};

  // Single-consumer framing state used exclusively by NextBatch / Close
  muon::edm::SlotId slot{muon::edm::kInvalidSlotId};
  muon::wire::fx3::Fx3StreamDemuxer demuxer{};
  std::deque<FramedBatch> batch_queue;
  FramedBatch current_batch{};
  std::uint64_t byte_cursor{0};
  bool eos_flushed{false};

  Impl(muon::backbone::BackboneContext& c, SlabSourceConfig sc)
      : ctx(c), cfg(std::move(sc)) {
    if (cfg.frames_per_batch == 0U) {
      cfg.frames_per_batch = 64U;
    }
    if (cfg.column_tag.empty()) {
      cfg.column_tag = "raw.bytes";
    }
    active_run_id = cfg.run_id;
  }

  void OnSlab(const muon::backbone::DataChunkView& view) {
    if (stop_requested_atomic.load(std::memory_order_acquire)) {
      return;
    }
    const std::uint32_t flags = view.flags();
    if ((flags & kSlabFlagSync) != 0U) {
      sync_slabs_ignored.fetch_add(1U, std::memory_order_relaxed);
      return;
    }

    const bool is_eos = (flags & kSlabFlagEndOfStream) != 0U;
    slabs_received.fetch_add(1U, std::memory_order_relaxed);
    if (is_eos) {
      eos_slabs_received.fetch_add(1U, std::memory_order_relaxed);
    }

    if (skip_baseline_slabs.load(std::memory_order_acquire)) {
      const std::uint64_t seq = view.seq();
      if (seq > 0U) {
        std::lock_guard<std::mutex> lk(mu);
        if (seq > last_seq) {
          last_seq = seq;
        }
      }
      return;
    }
    PendingSlab item{};
    item.mono_ns = view.timestamp_ns();
    item.flags = flags;
    item.byte_len = view.size();
    if (view.size() > 0U && view.data() != nullptr) {
      bytes_received.fetch_add(view.size(), std::memory_order_relaxed);
      auto retained = view.try_retain_handle();
      if (retained.valid()) {
        item.inproc_slab = std::move(retained);
      } else {
        item.copy_bytes.assign(view.data(), view.data() + view.size());
      }
    }

    {
      std::unique_lock<std::mutex> lk(mu);
      if (!open || stop_requested) {
        return;
      }
      if (cfg.max_queued_bytes > 0U && item.byte_len > 0U) {
        if (cfg.drop_oldest_on_overflow) {
          while (!slab_queue.empty() && current_queued_bytes + item.byte_len > cfg.max_queued_bytes) {
            const auto& oldest = slab_queue.front();
            if ((oldest.flags & kSlabFlagEndOfStream) != 0U) {
              break;
            }
            current_queued_bytes -= oldest.byte_len;
            slabs_dropped_overflow.fetch_add(1U, std::memory_order_relaxed);
            bytes_dropped_overflow.fetch_add(oldest.byte_len, std::memory_order_relaxed);
            slab_queue.pop_front();
          }
        } else {
          space_cv.wait(lk, [&]() {
            return !open || stop_requested || slab_queue.empty() ||
                   current_queued_bytes + item.byte_len <= cfg.max_queued_bytes;
          });
          if (!open || stop_requested) {
            return;
          }
        }
      }
      const std::uint64_t seq = view.seq();
      if (seq > 0U) {
        if (last_seq > 0U && seq > last_seq + 1U) {
          sequence_gaps.fetch_add(seq - last_seq - 1U, std::memory_order_relaxed);
        }
        last_seq = seq;
      }
      current_queued_bytes += item.byte_len;
      queued_slab_bytes_atomic.store(current_queued_bytes, std::memory_order_relaxed);
      slab_queue.push_back(std::move(item));
      if (is_eos) {
        eos_reached = true;
        eos_reached_flag.store(true, std::memory_order_release);
        last_data_slab_mono_ns.store(0U, std::memory_order_release);
      } else if (item.byte_len > 0U) {
        eos_reached = false;
        eos_reached_flag.store(false, std::memory_order_release);
        const auto now_ns = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now().time_since_epoch())
                .count());
        last_data_slab_mono_ns.store(now_ns, std::memory_order_release);
      }
    }
    cv.notify_one();
  }
};

BackboneSlabSource::BackboneSlabSource(muon::backbone::BackboneContext& ctx, SlabSourceConfig config)
    : impl_(std::make_unique<Impl>(ctx, std::move(config))) {}

BackboneSlabSource::~BackboneSlabSource() { Close(); }

bool BackboneSlabSource::DeclareOutputColumns(muon::edm::BatchSchema& schema,
                                              std::string_view owner_name,
                                              std::string& error_out) const {
  return schema.DeclareColumn(impl_->cfg.column_tag,
                              muon::edm::RawBytesSlice::kTypeName,
                              owner_name,
                              &error_out) != muon::edm::kInvalidSlotId;
}

bool BackboneSlabSource::Open(const muon::edm::BatchSchema& schema, std::string& error_out) {
  Close();
  impl_->slot = schema.FindSlot(impl_->cfg.column_tag);
  if (impl_->slot == muon::edm::kInvalidSlotId) {
    error_out = "BackboneSlabSource: schema missing '" + impl_->cfg.column_tag + "'";
    return false;
  }
  if (impl_->cfg.endpoint.empty()) {
    error_out = "BackboneSlabSource: empty slab endpoint";
    return false;
  }

  muon::backbone::DataSubscriberOptions sopts{};
  sopts.pattern = impl_->cfg.pattern;
  sopts.rcvhwm = impl_->cfg.rcvhwm;
  sopts.reconnect_ivl_ms = impl_->cfg.reconnect_ivl_ms;
  sopts.reconnect_ivl_max_ms = impl_->cfg.reconnect_ivl_max_ms;

  impl_->sub = std::make_unique<muon::backbone::DataSubscriber>(
      impl_->ctx, impl_->cfg.endpoint, sopts);

  {
    std::lock_guard<std::mutex> lk(impl_->mu);
    impl_->slab_queue.clear();
    impl_->current_queued_bytes = 0U;
    impl_->queued_slab_bytes_atomic.store(0U, std::memory_order_relaxed);
    impl_->stop_requested = false;
    impl_->stop_requested_atomic.store(false, std::memory_order_release);
    impl_->eos_reached = false;
    impl_->last_seq = 0U;
    impl_->open = true;
  }
  impl_->space_cv.notify_all();
  impl_->demuxer.Reset();
  impl_->batch_queue.clear();
  impl_->current_batch = FramedBatch{};
  impl_->byte_cursor = 0U;
  impl_->eos_flushed = false;

  impl_->sub->set_handler([this](const muon::backbone::DataChunkView& view) { impl_->OnSlab(view); });
  impl_->sub->start();
  std::function<void()> open_cb;
  {
    std::lock_guard<std::mutex> lk(impl_->mu);
    open_cb = impl_->on_open_cb;
  }
  if (open_cb) {
    open_cb();
  }
  return true;
}

bool BackboneSlabSource::NextBatch(muon::edm::BatchFrame& frame_out,
                                   std::uint64_t& batch_id_out,
                                   std::uint64_t& seq_no_out,
                                   std::uint64_t& event_key_out,
                                   bool& eof_out,
                                   std::string& error_out) {
  if (!impl_->open) {
    error_out = "BackboneSlabSource::NextBatch called while closed";
    return false;
  }

  struct DemuxSink final : muon::wire::fx3::IDemuxSink {
    Impl& im;
    explicit DemuxSink(Impl& i) : im(i) {}

    void FlushCurrent() {
      if (im.current_batch.frame_count > 0U && !im.current_batch.bytes.empty()) {
        im.batch_queue.push_back(std::move(im.current_batch));
        im.current_batch = FramedBatch{};
      }
    }

    void OnControlStatusBytes(muon::wire::fx3::ByteSpan bytes, std::uint64_t) override {
      im.status_frames_skipped.fetch_add(1U, std::memory_order_relaxed);
      im.byte_cursor += bytes.size;
    }

    void OnAcquisitionFrame(muon::wire::fx3::ByteSpan bytes,
                            const muon::wire::fx3::DemuxFrameMeta& meta,
                            std::uint64_t obs_ns) override {
      const bool start_new_slice =
          im.current_batch.slices.empty() ||
          (obs_ns > 0U && im.current_batch.slices.back().host_mono_ns > 0U &&
           obs_ns > im.current_batch.slices.back().host_mono_ns &&
           (obs_ns - im.current_batch.slices.back().host_mono_ns) >= 1'000'000'000ULL);
      if (start_new_slice) {
        FramedSubSlice sub{};
        sub.byte_offset = im.current_batch.bytes.size();
        sub.byte_length = 0U;
        sub.frame_count = 0U;
        sub.first_frame_index = meta.frame_index;
        sub.stream_offset_bytes = im.byte_cursor;
        sub.host_mono_ns = obs_ns;
        im.current_batch.slices.push_back(sub);
      }
      if (im.current_batch.first_recorded_utc_ns == 0U && obs_ns >= kMinAuthoritativeEpochUtcNs) {
        im.current_batch.first_recorded_utc_ns = obs_ns;
      }
      auto& cur = im.current_batch.slices.back();
      im.current_batch.bytes.insert(im.current_batch.bytes.end(), bytes.data, bytes.data + bytes.size);
      cur.byte_length += bytes.size;
      ++cur.frame_count;
      ++im.current_batch.frame_count;
      im.fx3_frames_demuxed.fetch_add(1U, std::memory_order_relaxed);
      im.byte_cursor += bytes.size;
      if (im.current_batch.frame_count >= im.cfg.frames_per_batch) {
        FlushCurrent();
      }
    }
  } sink(*impl_);

  while (impl_->batch_queue.empty() && !impl_->eos_flushed) {
    PendingSlab slab{};
    bool has_slab = false;
    bool finish_now = false;

    {
      std::unique_lock<std::mutex> lk(impl_->mu);
      // Use system_clock wait_until (pthread_cond_timedwait) rather than steady_clock wait_for
      // (pthread_cond_clockwait), which GCC 11 libtsan does not intercept cleanly.
      const bool ready = impl_->cv.wait_until(
          lk, std::chrono::system_clock::now() + std::chrono::milliseconds(250), [&]() {
            return !impl_->slab_queue.empty() || impl_->stop_requested;
          });
      if (!impl_->slab_queue.empty()) {
        slab = std::move(impl_->slab_queue.front());
        impl_->slab_queue.pop_front();
        impl_->current_queued_bytes =
            (impl_->current_queued_bytes >= slab.byte_len)
                ? (impl_->current_queued_bytes - slab.byte_len)
                : 0U;
        impl_->queued_slab_bytes_atomic.store(impl_->current_queued_bytes,
                                              std::memory_order_relaxed);
        has_slab = true;
      } else if (impl_->stop_requested) {
        finish_now = true;
      } else if (!ready && impl_->current_batch.frame_count > 0U) {
        sink.FlushCurrent();
      }
    }
    if (has_slab) {
      impl_->space_cv.notify_one();
    }

    if (has_slab) {
      if (slab.byte_len > 0U && slab.data() != nullptr) {
        const std::uint64_t obs_ns = slab.mono_ns != 0U
                                         ? slab.mono_ns
                                         : static_cast<std::uint64_t>(
                                               std::chrono::duration_cast<std::chrono::nanoseconds>(
                                                   std::chrono::steady_clock::now().time_since_epoch())
                                                   .count());
        impl_->demuxer.IngestChunk(muon::wire::fx3::ByteSpan{slab.data(), slab.byte_len},
                                    obs_ns,
                                    sink);
      }
      if ((slab.flags & kSlabFlagEndOfStream) != 0U) {
        impl_->demuxer.FinishStream();
        sink.FlushCurrent();
        if (impl_->cfg.stop_on_eos) {
          impl_->eos_flushed = true;
        } else {
          impl_->demuxer.ResetStreamBoundary();
          std::lock_guard<std::mutex> lk(impl_->mu);
          ++impl_->eos_epoch;
        }
      }
    } else if (finish_now) {
      impl_->demuxer.FinishStream();
      sink.FlushCurrent();
      impl_->eos_flushed = true;
    }
  }

  if (impl_->batch_queue.empty()) {
    eof_out = true;
    return true;
  }

  FramedBatch batch = std::move(impl_->batch_queue.front());
  impl_->batch_queue.pop_front();

  auto& raw_col = frame_out.MutableColumn<muon::edm::RawBytesSlice>(impl_->slot);
  raw_col.clear_keep_capacity();
  const auto [base_off, total_len] = raw_col.append_bytes(batch.bytes.data(), batch.bytes.size());
  (void)total_len;

  for (const auto& sub : batch.slices) {
    if (sub.byte_length == 0U) continue;
    muon::edm::RawBytesSlice slice{};
    slice.byte_offset = base_off + static_cast<std::uint32_t>(sub.byte_offset);
    slice.byte_length = static_cast<std::uint32_t>(sub.byte_length);
    slice.source_index = 0U;
    slice.flags = 0U;
    slice.stream_offset_bytes = sub.stream_offset_bytes;
    slice.host_mono_ns = sub.host_mono_ns;
    slice.recorded_mono_ns = sub.host_mono_ns;
    slice.first_frame_index = sub.first_frame_index;
    slice.frame_count = sub.frame_count;
    raw_col.push_back(slice);
  }

  const std::uint64_t id = impl_->batches_emitted.fetch_add(1U, std::memory_order_relaxed);
  {
    std::lock_guard<std::mutex> lk(impl_->mu);
    std::string rid = impl_->active_run_id;
    if (impl_->eos_epoch > 0U && rid.empty()) {
      rid = "online-epoch-" + std::to_string(impl_->eos_epoch);
    }
    if (!rid.empty()) {
      frame_out.set_run_id(std::move(rid));
    }
  }
  const std::uint64_t wall_utc_ns = static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
  const std::uint64_t stamp_ns =
      (batch.first_recorded_utc_ns >= kMinAuthoritativeEpochUtcNs)
          ? batch.first_recorded_utc_ns
          : wall_utc_ns;
  frame_out.set_timestamp_ns(stamp_ns);
  batch_id_out = id;
  seq_no_out = id;
  event_key_out = id;
  eof_out = false;
  return true;
}

void BackboneSlabSource::SetActiveRunContext(std::string run_id, bool is_baseline_mode) {
  impl_->skip_baseline_slabs.store(is_baseline_mode, std::memory_order_release);
  if (!run_id.empty()) {
    std::lock_guard<std::mutex> lk(impl_->mu);
    impl_->active_run_id = std::move(run_id);
  }
}

void BackboneSlabSource::RequestStop() noexcept {
  impl_->stop_requested_atomic.store(true, std::memory_order_release);
  {
    std::lock_guard<std::mutex> lk(impl_->mu);
    impl_->stop_requested = true;
  }
  impl_->cv.notify_all();
  impl_->space_cv.notify_all();
}

void BackboneSlabSource::SetOnOpenCallback(std::function<void()> cb) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->on_open_cb = std::move(cb);
}

void BackboneSlabSource::Close() noexcept {
  RequestStop();
  if (impl_->sub) {
    impl_->sub->stop();
    impl_->sub.reset();
  }
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->open = false;
  impl_->slab_queue.clear();
  impl_->current_queued_bytes = 0U;
  impl_->queued_slab_bytes_atomic.store(0U, std::memory_order_relaxed);
}

std::uint64_t BackboneSlabSource::TotalBatchesRead() const noexcept {
  return impl_->batches_emitted.load(std::memory_order_relaxed);
}

SlabSourceStats BackboneSlabSource::Stats() const noexcept {
  SlabSourceStats s{};
  s.slabs_received = impl_->slabs_received.load(std::memory_order_relaxed);
  s.sync_slabs_ignored = impl_->sync_slabs_ignored.load(std::memory_order_relaxed);
  s.eos_slabs_received = impl_->eos_slabs_received.load(std::memory_order_relaxed);
  s.sequence_gaps = impl_->sequence_gaps.load(std::memory_order_relaxed);
  s.bytes_received = impl_->bytes_received.load(std::memory_order_relaxed);
  s.fx3_frames_demuxed = impl_->fx3_frames_demuxed.load(std::memory_order_relaxed);
  s.status_frames_skipped = impl_->status_frames_skipped.load(std::memory_order_relaxed);
  s.batches_emitted = impl_->batches_emitted.load(std::memory_order_relaxed);
  s.slabs_dropped_overflow = impl_->slabs_dropped_overflow.load(std::memory_order_relaxed);
  s.bytes_dropped_overflow = impl_->bytes_dropped_overflow.load(std::memory_order_relaxed);
  s.queued_slab_bytes = impl_->queued_slab_bytes_atomic.load(std::memory_order_relaxed);
  s.last_data_slab_mono_ns = impl_->last_data_slab_mono_ns.load(std::memory_order_acquire);
  s.eos_reached = impl_->eos_reached_flag.load(std::memory_order_acquire);
  return s;
}

}  // namespace muon::online_pipe
