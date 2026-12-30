#pragma once

#include <chrono>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "muon/instrument/domain_clients.hh"
#include "muon/instrument/instrument_server.hh"
#include "muon/instrument_core/types.hh"

namespace muon::instrument {

using muon::instrument_core::ShouldPreemptGasOnSafeStandby;

/// Freshness-evaluated view of one polled domain (`ADR-018` P0-3 staleness supervision).
template <typename Dto>
struct DomainView {
  bool configured{false};
  bool required{false};
  bool reachable{false};  // last poll returned ok
  bool fresh{false};            // reachable, recent, value advancing and (live) clock-consistent
  bool stale_warn_only{false};  // Stage 1 grace window [stale_warn_s, stale_interlock_s]
  double age_s{0.0};            // since last ok poll (monotonic); large if never ok
  double sample_age_s{0.0};     // hardware sample age (monotonic; immune to host NTP jumps)
  double stale_warn_s{10.0};
  double stale_interlock_s{30.0};
  std::uint32_t consecutive_failures{0};
  std::string stale_reason{};
  Dto value{};
};

/// Immutable point-in-time snapshot across all configured station domains (`ADR-018`, `ADR-023`).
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

/// Pure, standalone (zero-Asio, zero-libhv) safety hazard, staleness, tilt-shift, and
/// scoped-bypass evaluation service (`ADR-018` P0-3, P0-4, P2-4, P2-6).
struct ActiveHazard {
  std::string key{};
  std::string detail{};
  bool hard_shutdown{false};
  bool bypassable{false};
};

struct HazardAssessment {
  std::vector<ActiveHazard> hazards{};
  // Optional domains currently stale/unreachable OR non-interlocking structural advisories
  // such as `pose:tilt_shifted` (P2-4).
  std::vector<std::string> degraded{};
};

struct BypassValidationResult {
  bool ok{true};
  std::string error_code{};
  std::string detail{};
};

class SafetySupervisorService {
 public:
  [[nodiscard]] static bool IsNonBypassableScopeToken(std::string_view tok) noexcept;
  [[nodiscard]] static bool IsRecognizedBypassScopeToken(std::string_view tok) noexcept;
  [[nodiscard]] static bool ScopeContains(const std::vector<std::string>& scope,
                                          std::string_view token) noexcept;
  [[nodiscard]] static bool ScopeCoversHazardKey(const std::vector<std::string>& scope,
                                                 std::string_view key) noexcept;

  [[nodiscard]] static BypassValidationResult ValidateBypassRequest(
      const SafetyBypassRequest& req);

  [[nodiscard]] static HazardAssessment AssessHazards(const StationSnapshot& snap);

  [[nodiscard]] static bool IsHazardBypassed(
      const ActiveHazard& h,
      bool maintenance_bypass_active,
      const std::vector<std::string>& maintenance_bypass_scope) noexcept;

  [[nodiscard]] static std::optional<ActiveHazard> SelectEffectiveHazard(
      const HazardAssessment& assessment,
      bool maintenance_bypass_active,
      const std::vector<std::string>& maintenance_bypass_scope);
};

}  // namespace muon::instrument
