#ifndef MUON_REGIME_REGIME_TYPES_HH_
#define MUON_REGIME_REGIME_TYPES_HH_

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace muon::regime {

enum class NoiseLevel : std::uint8_t {
  kQuiet = 0,
  kElevatedCoherent = 1,
  kExtreme = 2,
};

enum class MotionState : std::uint8_t {
  kStationary = 0,
  kMoving = 1,
};

enum class OriginTier : std::uint8_t {
  kOfficialLog = 0,
  kExternalSensor = 1,
  kMuonIntrinsic = 2,
  kHoldover = 3,
};

constexpr std::string_view ToString(NoiseLevel v) noexcept {
  switch (v) {
    case NoiseLevel::kQuiet:
      return "quiet";
    case NoiseLevel::kElevatedCoherent:
      return "elevated_coherent";
    case NoiseLevel::kExtreme:
      return "extreme";
  }
  return "quiet";
}

inline bool ParseNoiseLevel(std::string_view s, NoiseLevel& out) noexcept {
  if (s == "quiet") {
    out = NoiseLevel::kQuiet;
    return true;
  }
  if (s == "elevated_coherent") {
    out = NoiseLevel::kElevatedCoherent;
    return true;
  }
  if (s == "extreme") {
    out = NoiseLevel::kExtreme;
    return true;
  }
  return false;
}

constexpr NoiseLevel MaxNoiseLevel(NoiseLevel a, NoiseLevel b) noexcept {
  return (static_cast<std::uint8_t>(a) >= static_cast<std::uint8_t>(b)) ? a : b;
}

constexpr std::string_view ToString(MotionState v) noexcept {
  switch (v) {
    case MotionState::kStationary:
      return "stationary";
    case MotionState::kMoving:
      return "moving";
  }
  return "stationary";
}

inline bool ParseMotionState(std::string_view s, MotionState& out) noexcept {
  if (s == "stationary") {
    out = MotionState::kStationary;
    return true;
  }
  if (s == "moving") {
    out = MotionState::kMoving;
    return true;
  }
  return false;
}

constexpr std::string_view ToString(OriginTier v) noexcept {
  switch (v) {
    case OriginTier::kOfficialLog:
      return "official_log";
    case OriginTier::kExternalSensor:
      return "external_sensor";
    case OriginTier::kMuonIntrinsic:
      return "muon_intrinsic";
    case OriginTier::kHoldover:
      return "holdover";
  }
  return "holdover";
}

inline bool ParseOriginTier(std::string_view s, OriginTier& out) noexcept {
  if (s == "official_log") {
    out = OriginTier::kOfficialLog;
    return true;
  }
  if (s == "external_sensor") {
    out = OriginTier::kExternalSensor;
    return true;
  }
  if (s == "muon_intrinsic") {
    out = OriginTier::kMuonIntrinsic;
    return true;
  }
  if (s == "holdover") {
    out = OriginTier::kHoldover;
    return true;
  }
  return false;
}

struct SignalObservation {
  std::string source_id;
  OriginTier origin_tier{OriginTier::kExternalSensor};
  std::uint64_t event_time_utc_ns{0};
  std::uint64_t ingested_at_utc_ns{0};
  std::string payload_json{"{}"};
};

struct ContextState {
  std::uint64_t observed_utc_ns{0};
  std::uint64_t observed_mono_ns{0};
  NoiseLevel noise_level{NoiseLevel::kQuiet};
  MotionState motion_state{MotionState::kStationary};
  std::string regime_label{"quiet"};
  double confidence{1.0};
  OriginTier origin_tier{OriginTier::kHoldover};
  bool disagreement_active{false};
  bool has_ring_no{false};
  std::int64_t ring_no{0};
  bool has_chainage_m{false};
  double chainage_m{0.0};
};

struct ContextInterval {
  std::string campaign_id{"default"};
  std::uint32_t revision{1};
  NoiseLevel noise_level{NoiseLevel::kQuiet};
  MotionState motion_state{MotionState::kStationary};
  std::string regime_label{"quiet"};
  double confidence{1.0};
  OriginTier origin_tier{OriginTier::kHoldover};
  std::uint64_t start_utc_ns{0};
  std::uint64_t end_utc_ns{0};  // 0 = open interval
};

struct TbmRingInterval {
  std::int64_t ring_no{0};
  bool has_chainage_m{false};
  double chainage_m{0.0};
  std::uint64_t start_utc_ns{0};
  std::uint64_t end_utc_ns{0};  // 0 = open interval
  OriginTier origin_tier{OriginTier::kOfficialLog};
  std::uint32_t revision{1};
};

enum class BackfillKind : std::uint8_t {
  kContextInterval = 0,
  kTbmRingInterval = 1,
};

struct PendingBackfillItem {
  std::uint64_t id{0};
  BackfillKind kind{BackfillKind::kContextInterval};
  std::uint64_t ingested_at_utc_ns{0};
  ContextInterval context_interval{};
  TbmRingInterval ring_interval{};
};

struct RegimeCounters {
  std::uint64_t observations_ingested_total{0};
  std::uint64_t live_observations_total{0};
  std::uint64_t backfill_observations_total{0};
  std::uint64_t context_transitions_total{0};
  std::uint64_t ring_transitions_total{0};
  std::uint64_t disagreements_total{0};
  std::uint64_t pending_backfill_items{0};
};

struct RegimeStatusSnapshot {
  std::string instance_id{"muon-regime-01"};
  std::string campaign_id{"default"};
  std::string boot_id{"unknown-boot"};
  std::string sync_state{"synced_ntp"};
  std::uint64_t uncertainty_ns{10000000ULL};
  std::string health{"ok"};
  ContextState state{};
  RegimeCounters counters{};
};

struct RegimeCloudEvent {
  std::uint64_t seq{0};
  std::string id;
  std::string source;
  std::string type;
  std::string severity{"ok"};
  std::string message;
  std::string data_json;
};

struct IngestResult {
  bool ok{true};
  int status_code{200};
  std::string error_code;
  std::string detail;
  std::size_t ingested_count{0};
  std::size_t live_count{0};
  std::size_t backfill_count{0};
  std::size_t reconciled_intervals{0};
  ContextState state{};
};

struct BackfillQueryResult {
  std::uint64_t since_id{0};
  std::uint64_t next_id{0};
  std::vector<PendingBackfillItem> items;
};

struct BackfillWindowResult {
  std::vector<ContextInterval> intervals;
  std::vector<TbmRingInterval> ring_intervals;
};

class IRegimeServer {
 public:
  virtual ~IRegimeServer() = default;

  virtual bool Start(std::string& error_out) = 0;
  virtual void Stop() = 0;
  virtual const std::string& rpc_endpoint() const noexcept = 0;
  virtual const std::string& state_endpoint() const noexcept = 0;
  virtual void PublishEvent(const RegimeCloudEvent& event) = 0;
  virtual void PublishCurrentStatus() = 0;
};

}  // namespace muon::regime

#endif  // MUON_REGIME_REGIME_TYPES_HH_
