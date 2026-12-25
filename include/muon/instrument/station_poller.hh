#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "muon/instrument/domain_clients.hh"
#include "muon/instrument/station_topology.hh"

namespace muon::instrument {

// Freshness-evaluated view of one polled domain (ADR-018 P0-3 staleness supervision).
template <typename Dto>
struct DomainView {
  bool configured{false};
  bool required{false};
  bool reachable{false};  // last poll returned ok
  bool fresh{false};      // reachable, recent, value advancing and (live) clock-consistent
  double age_s{0.0};      // since last ok poll (monotonic); large if never ok
  std::uint32_t consecutive_failures{0};
  std::string stale_reason{};
  Dto value{};
};

struct StationSnapshot {
  std::chrono::steady_clock::time_point taken_mono{};
  std::int64_t taken_utc_ns{0};
  std::uint64_t cycle{0};

  DomainView<DqmStatusDto> dqm{};
  DomainView<DaqStatusDto> daq{};
  DomainView<ContextStateDto> context{};
  DomainView<LvStatusDto> lv{};
  DomainView<HvStatusDto> hv{};
  DomainView<GasStatusDto> gas{};
  DomainView<EnvStatusDto> env_internal{};
  DomainView<EnvStatusDto> env_external{};
  DomainView<VibrationStatusDto> vibration_internal{};
  DomainView<VibrationStatusDto> vibration_external{};
  DomainView<PoseStatusDto> pose{};

  std::map<std::string, DomainView<LvStatusDto>> extra_lv{};
  std::map<std::string, DomainView<HvStatusDto>> extra_hv{};
  std::map<std::string, DomainView<GasStatusDto>> extra_gas{};
  std::map<std::string, DomainView<EnvStatusDto>> extra_env{};
  std::map<std::string, DomainView<VibrationStatusDto>> extra_vibration{};
  std::map<std::string, DomainView<PoseStatusDto>> extra_pose{};
};

// Polls every configured domain on its own thread so a hung or slow endpoint never blocks the
// coordinator strand, other domains, lease renewal or safety reaction (ADR-018 P0-2).
// The coordinator only reads immutable StationSnapshot copies.
class StationPoller {
 public:
  using CycleCallback = std::function<void(const StationSnapshot&)>;
  struct Slot;  // type-erased per-domain poll slot (implementation detail)

  // Clients are borrowed (owned by InstrumentCoordinator) and must outlive Stop().
  StationPoller(const StationTopology& topology,
                IDqmServiceClient* dqm,
                const StationDomainClients& domains,
                IDaqServiceClient* daq = nullptr);
  ~StationPoller();

  StationPoller(const StationPoller&) = delete;
  StationPoller& operator=(const StationPoller&) = delete;

  // `on_cycle` runs on the poller's aggregator thread once per poll_interval_ms.
  void Start(CycleCallback on_cycle);
  void Stop();

  // Optional predicate telling replay staleness checks that the replay cursor is intentionally
  // paused or at EOF so held historical timestamps do not raise false "frozen_value" alarms.
  void SetReplayClockFrozenFn(std::function<bool()> fn);

  [[nodiscard]] bool has_any_source() const noexcept;
  [[nodiscard]] StationSnapshot Snapshot() const;

  // Context backfill batches fetched off-strand (consumed by the aggregator callback).
  [[nodiscard]] std::vector<ContextBackfillBatchDto> DrainBackfill();

  // Fire-and-forget execution of (possibly blocking) downward commands such as lease-exempt
  // safe_standby / abort on a dedicated worker, keeping the strand non-blocking.
  void Dispatch(std::function<void()> fn);
  void WaitDispatchIdle(std::chrono::milliseconds timeout);

 private:
  void SpawnSlot(std::unique_ptr<Slot> slot);
  void PollLoop(Slot* slot);
  void AggregatorLoop();
  void CommandLoop();

  StationSafetyConfig safety_{};
  IDqmServiceClient* dqm_{nullptr};
  IDaqServiceClient* daq_{nullptr};
  IContextServiceClient* context_{nullptr};
  std::function<bool()> replay_frozen_fn_{};

  std::vector<std::unique_ptr<Slot>> slots_{};
  std::vector<std::thread> threads_{};
  std::thread aggregator_{};
  std::thread command_worker_{};
  CycleCallback on_cycle_{};

  mutable std::mutex mu_;
  std::condition_variable stop_cv_;
  bool stopping_{false};
  bool started_{false};
  std::uint64_t cycle_{0};
  std::uint64_t backfill_cursor_{0};
  std::vector<ContextBackfillBatchDto> backfill_queue_{};

  std::mutex cmd_mu_;
  std::condition_variable cmd_cv_;
  std::deque<std::function<void()>> cmd_queue_{};
  bool cmd_busy_{false};
};

}  // namespace muon::instrument
