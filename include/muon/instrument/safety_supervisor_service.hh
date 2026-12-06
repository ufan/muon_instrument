#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "muon/instrument/instrument_server.hh"
#include "muon/instrument/station_poller.hh"

namespace muon::instrument {

// Pure, standalone (zero-Asio, zero-libhv) safety hazard, staleness, tilt-shift, and
// scoped-bypass evaluation service (ADR-018 P0-3, P0-4, P2-4, P2-6).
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
