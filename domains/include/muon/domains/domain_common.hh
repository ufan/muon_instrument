#pragma once

#include <chrono>
#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

namespace muon::domains {

enum class DomainHealth {
  kOk,
  kDegraded,
  kFault,
};

[[nodiscard]] const char* ToString(DomainHealth h) noexcept;

struct HostTimestamp {
  std::uint64_t utc_ns{0};
  std::uint64_t mono_ns{0};
  std::string boot_id{"local-boot-0"};
  std::uint64_t uncertainty_ns{1000000ULL};
  std::string sync_state{"synced_ntp"};
};

[[nodiscard]] HostTimestamp MakeCurrentHostTimestamp(std::uint64_t override_utc_ns = 0);

#ifndef MUON_INSTRUMENT_GIT_SHA
#define MUON_INSTRUMENT_GIT_SHA "unknown"
#endif

struct ServiceIdentity {
  std::string domain;
  std::string instance_id;
  std::string target_id{"shentie-device-3"};
  std::string core_git_sha{MUON_INSTRUMENT_GIT_SHA};
  int contract_version{1};
  std::vector<std::string> capabilities;
};

struct AlarmRecord {
  std::string alarm_id;
  DomainHealth severity{DomainHealth::kDegraded};
  std::string code;
  std::string message;
  HostTimestamp raised_at{};
  bool latched{false};
  bool acknowledged{false};
};

struct LeaseSnapshot {
  bool active{false};
  std::string owner;
  std::string lease_id;
  double remaining_seconds{0.0};
};

struct LeaseResult {
  bool ok{false};
  bool locked_by_other{false};
  LeaseSnapshot snapshot{};
  std::string error_code;
  std::string message;
};

class LeaseManager {
 public:
  using Clock = std::chrono::steady_clock;

  LeaseManager() = default;

  LeaseResult Acquire(const std::string& owner,
                      double ttl_seconds,
                      const std::string& existing_lease_id = {},
                      Clock::time_point now = Clock::now());

  LeaseResult ForceReclaim(const std::string& owner,
                           double ttl_seconds,
                           Clock::time_point now = Clock::now());

  LeaseResult Renew(const std::string& lease_id,
                    double ttl_seconds,
                    Clock::time_point now = Clock::now());

  LeaseResult Release(const std::string& lease_id, Clock::time_point now = Clock::now());

  // Checks whether a command carrying `provided_lease_id` may execute.
  // If `require_active_lease` is true, an active matching lease is required;
  // if false, commands succeed when unlocked and only fail if locked by another holder.
  bool CheckCommandAccess(std::string_view provided_lease_id,
                          bool require_active_lease,
                          bool& locked_by_other_out,
                          std::string& error_code_out,
                          std::string& detail_out,
                          Clock::time_point now = Clock::now()) const;

  [[nodiscard]] LeaseSnapshot GetSnapshot(Clock::time_point now = Clock::now()) const;

 private:
  void ExpireIfNeededLocked(Clock::time_point now) const;
  LeaseSnapshot BuildSnapshotLocked(Clock::time_point now) const;

  mutable std::mutex mu_;
  mutable bool active_{false};
  mutable std::string owner_;
  mutable std::string lease_id_;
  mutable Clock::time_point expires_at_{};
  std::uint64_t next_seq_{0};
};

struct MaintenanceBypassSnapshot {
  bool active{false};
  std::string reason;
  std::string issued_by;
  double remaining_seconds{0.0};
};

class MaintenanceBypassState {
 public:
  using Clock = std::chrono::steady_clock;

  MaintenanceBypassState() = default;

  bool Activate(double ttl_seconds,
                std::string reason,
                std::string issued_by = "operator",
                Clock::time_point now = Clock::now());

  void Clear();

  [[nodiscard]] bool IsActive(Clock::time_point now = Clock::now()) const;
  [[nodiscard]] double RemainingSeconds(Clock::time_point now = Clock::now()) const;
  [[nodiscard]] MaintenanceBypassSnapshot GetSnapshot(Clock::time_point now = Clock::now()) const;

 private:
  mutable std::mutex mu_;
  bool armed_{false};
  std::string reason_;
  std::string issued_by_;
  Clock::time_point expires_at_{};
};

}  // namespace muon::domains
