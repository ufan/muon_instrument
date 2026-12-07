#ifndef MUON_REGIME_TBM_REPLAY_HH_
#define MUON_REGIME_TBM_REPLAY_HH_

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "muon/regime/regime_types.hh"

namespace muon::regime {

struct TbmReplayRecord {
  std::uint64_t recorded_utc_ns{0};
  std::uint64_t end_recorded_utc_ns{0};
  std::string source_id{"tbm-replay"};
  std::string payload_json{"{}"};
};

/// Synchronized timed loader & cursor for historical TBM context sources:
///   1) Exported CSV (`tbm_shield_state` / `shield_state`, `ring_number`, `chainage_m`),
///   2) MySQL `detector_api` labeled JSON array/JSONL (`timestamp`, `ring_number`, `state`, `shield_raw`),
///   3) MongoDB `shield_ring` JSON array/JSONL (`start_timestamp`, `stop_timestamp`, `ring_number`, `is_valid`).
class TbmReplaySource {
 public:
  TbmReplaySource() = default;

  [[nodiscard]] bool LoadFromFile(const std::string& path, std::string& error_out);
  void Clear();
  void AddRecord(TbmReplayRecord rec);
  void Sort();

  void SeekToRecordedUtcNs(std::uint64_t recorded_utc_ns);
  [[nodiscard]] std::vector<SignalObservation> CollectUpTo(std::uint64_t recorded_cursor_utc_ns,
                                                           bool rebased,
                                                           std::uint64_t recorded_origin_utc_ns,
                                                           std::uint64_t rebase_origin_utc_ns);

  [[nodiscard]] std::size_t size() const noexcept { return records_.size(); }
  [[nodiscard]] bool empty() const noexcept { return records_.empty(); }
  [[nodiscard]] std::size_t next_index() const noexcept { return next_index_; }
  [[nodiscard]] std::uint64_t first_recorded_utc_ns() const noexcept {
    return records_.empty() ? 0ULL : records_.front().recorded_utc_ns;
  }
  [[nodiscard]] std::uint64_t last_recorded_utc_ns() const noexcept {
    return records_.empty() ? 0ULL : records_.back().recorded_utc_ns;
  }

 private:
  std::vector<TbmReplayRecord> records_;
  std::size_t next_index_{0};
};

}  // namespace muon::regime

#endif  // MUON_REGIME_TBM_REPLAY_HH_
