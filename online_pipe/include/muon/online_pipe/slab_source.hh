#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include "muon/backbone/backbone.hh"
#include "muon/pipeline/data_endpoint.hh"

namespace muon::online_pipe {

struct SlabSourceConfig {
  std::string endpoint{"ipc:///tmp/muon_daq_raw.ipc"};
  muon::backbone::DataTransportPattern pattern{muon::backbone::DataTransportPattern::PubSub};
  int rcvhwm{2048};
  int reconnect_ivl_ms{25};
  int reconnect_ivl_max_ms{250};
  std::size_t frames_per_batch{64U};
  bool stop_on_eos{true};
  std::string run_id{"online-run"};
  std::string column_tag{"raw.bytes"};
  std::size_t max_queued_bytes{64ULL * 1024ULL * 1024ULL};
  bool drop_oldest_on_overflow{true};
};

struct SlabSourceStats {
  std::uint64_t slabs_received{0};
  std::uint64_t sync_slabs_ignored{0};
  std::uint64_t eos_slabs_received{0};
  std::uint64_t sequence_gaps{0};
  std::uint64_t bytes_received{0};
  std::uint64_t fx3_frames_demuxed{0};
  std::uint64_t status_frames_skipped{0};
  std::uint64_t batches_emitted{0};
  std::uint64_t slabs_dropped_overflow{0};
  std::uint64_t bytes_dropped_overflow{0};
  std::uint64_t queued_slab_bytes{0};
  std::uint64_t last_data_slab_mono_ns{0};
  bool eos_reached{false};
};

/// Live Backbone DataSubscriber data source feeding MuonCore ReadoutDepot BatchFrames ("raw.bytes").
/// Reconstructs exact FX3 packet-aligned batches via Muon::WireFx3::Fx3StreamDemuxer for
/// deterministic online-vs-offline parity with RawDatFileSource / McapFileSource.
class BackboneSlabSource final : public muon::pipeline::IDataSource {
 public:
  BackboneSlabSource(muon::backbone::BackboneContext& ctx, SlabSourceConfig config);
  ~BackboneSlabSource() override;

  BackboneSlabSource(const BackboneSlabSource&) = delete;
  BackboneSlabSource& operator=(const BackboneSlabSource&) = delete;

  [[nodiscard]] std::string_view Name() const noexcept override { return "BackboneSlabSource"; }

  [[nodiscard]] bool DeclareOutputColumns(muon::edm::BatchSchema& schema,
                                          std::string_view owner_name,
                                          std::string& error_out) const override;

  [[nodiscard]] bool Open(const muon::edm::BatchSchema& schema,
                          std::string& error_out) override;

  [[nodiscard]] bool NextBatch(muon::edm::BatchFrame& frame_out,
                               std::uint64_t& batch_id_out,
                               std::uint64_t& seq_no_out,
                               std::uint64_t& event_key_out,
                               bool& eof_out,
                               std::string& error_out) override;

  void Close() noexcept override;
  [[nodiscard]] std::uint64_t TotalBatchesRead() const noexcept override;

  /// Requests graceful drain and EOF termination of blocked NextBatch() calls.
  void RequestStop() noexcept;

  /// Updates the active DAQ run_id and baseline-mode filter dynamically from StateBus `daq/status`.
  void SetActiveRunContext(std::string run_id, bool is_baseline_mode);

  /// Optional notification fired once Open() has started the underlying DataSubscriber.
  void SetOnOpenCallback(std::function<void()> cb);

  [[nodiscard]] SlabSourceStats Stats() const noexcept;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::online_pipe
