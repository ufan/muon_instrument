#include "muon/domains/domain_common.hh"
#include "muon/backbone/control_bus.hh"

#include <algorithm>
#include <cmath>
#include <fstream>
#include <utility>

namespace muon::domains {

namespace {

std::string ReadLinuxBootIdOnce() {
  static const std::string cached = []() -> std::string {
    std::ifstream ifs("/proc/sys/kernel/random/boot_id");
    std::string id;
    if (ifs.is_open() && std::getline(ifs, id)) {
      while (!id.empty() && (id.back() == '\n' || id.back() == '\r' || id.back() == ' ')) {
        id.pop_back();
      }
      if (!id.empty()) {
        return id;
      }
    }
    return "local-boot-0";
  }();
  return cached;
}

}  // namespace

const char* ToString(DomainHealth h) noexcept {
  switch (h) {
    case DomainHealth::kOk:
      return "ok";
    case DomainHealth::kDegraded:
      return "degraded";
    case DomainHealth::kFault:
      return "fault";
  }
  return "fault";
}

HostTimestamp MakeCurrentHostTimestamp(std::uint64_t override_utc_ns) {
  HostTimestamp ts{};
  const auto mono_now = std::chrono::steady_clock::now().time_since_epoch();
  ts.mono_ns = static_cast<std::uint64_t>(
      std::max<std::int64_t>(0, std::chrono::duration_cast<std::chrono::nanoseconds>(mono_now).count()));

  if (override_utc_ns > 0U) {
    ts.utc_ns = override_utc_ns;
  } else {
    const auto sys_now = std::chrono::system_clock::now().time_since_epoch();
    ts.utc_ns = static_cast<std::uint64_t>(
        std::max<std::int64_t>(0, std::chrono::duration_cast<std::chrono::nanoseconds>(sys_now).count()));
  }
  ts.boot_id = ReadLinuxBootIdOnce();
  ts.uncertainty_ns = 1000000ULL;
  ts.sync_state = "synced_ntp";
  return ts;
}

// ============================================================================
// LeaseManager
// ============================================================================

void LeaseManager::ExpireIfNeededLocked(Clock::time_point now) const {
  if (active_ && now >= expires_at_) {
    active_ = false;
    owner_.clear();
    lease_id_.clear();
  }
}

LeaseSnapshot LeaseManager::BuildSnapshotLocked(Clock::time_point now) const {
  ExpireIfNeededLocked(now);
  LeaseSnapshot snap{};
  snap.active = active_;
  snap.owner = owner_;
  snap.lease_id = lease_id_;
  if (active_ && expires_at_ > now) {
    snap.remaining_seconds = std::chrono::duration<double>(expires_at_ - now).count();
  }
  return snap;
}

LeaseResult LeaseManager::Acquire(const std::string& owner,
                                  double ttl_seconds,
                                  const std::string& existing_lease_id,
                                  Clock::time_point now) {
  std::lock_guard<std::mutex> lk(mu_);
  LeaseResult res{};
  if (owner.empty()) {
    res.error_code = "INVALID_LEASE_OWNER";
    res.message = "owner must be non-empty";
    res.snapshot = BuildSnapshotLocked(now);
    return res;
  }
  if (!std::isfinite(ttl_seconds) || ttl_seconds <= 0.0) {
    res.error_code = "INVALID_LEASE_TTL";
    res.message = "ttl_seconds must be > 0";
    res.snapshot = BuildSnapshotLocked(now);
    return res;
  }

  ExpireIfNeededLocked(now);
  if (active_) {
    const bool same_lease =
        (!existing_lease_id.empty() && !lease_id_.empty() &&
         muon::backbone::ConstantTimeTokenEquals(existing_lease_id, lease_id_));
    if (!same_lease) {
      res.locked_by_other = true;
      res.error_code = "LEASE_LOCKED_BY_OTHER";
      res.message = "control lease currently held by '" + owner_ + "'";
      res.snapshot = BuildSnapshotLocked(now);
      return res;
    }
  } else {
    lease_id_ = muon::backbone::GenerateCsprngToken("lease-");
  }

  active_ = true;
  owner_ = owner;
  const auto ttl_ns = std::chrono::duration_cast<Clock::duration>(
      std::chrono::duration<double>(std::min(ttl_seconds, 86400.0)));
  expires_at_ = now + ttl_ns;

  res.ok = true;
  res.snapshot = BuildSnapshotLocked(now);
  return res;
}

LeaseResult LeaseManager::ForceReclaim(const std::string& owner,
                                       double ttl_seconds,
                                       Clock::time_point now) {
  std::lock_guard<std::mutex> lk(mu_);
  LeaseResult res{};
  const std::string eff_owner = owner.empty() ? std::string{"operator"} : owner;
  if (!std::isfinite(ttl_seconds) || ttl_seconds <= 0.0) {
    res.error_code = "INVALID_LEASE_TTL";
    res.message = "ttl_seconds must be > 0";
    res.snapshot = BuildSnapshotLocked(now);
    return res;
  }
  lease_id_ = muon::backbone::GenerateCsprngToken("lease-");
  active_ = true;
  owner_ = eff_owner;
  const auto ttl_ns = std::chrono::duration_cast<Clock::duration>(
      std::chrono::duration<double>(std::min(ttl_seconds, 86400.0)));
  expires_at_ = now + ttl_ns;
  res.ok = true;
  res.snapshot = BuildSnapshotLocked(now);
  return res;
}

LeaseResult LeaseManager::Renew(const std::string& lease_id,
                                double ttl_seconds,
                                Clock::time_point now) {
  std::lock_guard<std::mutex> lk(mu_);
  LeaseResult res{};
  if (!std::isfinite(ttl_seconds) || ttl_seconds <= 0.0) {
    res.error_code = "INVALID_LEASE_TTL";
    res.message = "ttl_seconds must be > 0";
    res.snapshot = BuildSnapshotLocked(now);
    return res;
  }

  ExpireIfNeededLocked(now);
  if (!active_) {
    res.error_code = "LEASE_NOT_ACTIVE";
    res.message = "no active control lease to renew";
    res.snapshot = BuildSnapshotLocked(now);
    return res;
  }
  if (lease_id.empty() || lease_id_.empty() ||
      !muon::backbone::ConstantTimeTokenEquals(lease_id, lease_id_)) {
    res.locked_by_other = true;
    res.error_code = "LEASE_LOCKED_BY_OTHER";
    res.message = "lease_id mismatch; held by '" + owner_ + "'";
    res.snapshot = BuildSnapshotLocked(now);
    return res;
  }

  const auto ttl_ns = std::chrono::duration_cast<Clock::duration>(
      std::chrono::duration<double>(std::min(ttl_seconds, 86400.0)));
  expires_at_ = now + ttl_ns;
  res.ok = true;
  res.snapshot = BuildSnapshotLocked(now);
  return res;
}

LeaseResult LeaseManager::Release(const std::string& lease_id, Clock::time_point now) {
  std::lock_guard<std::mutex> lk(mu_);
  LeaseResult res{};
  ExpireIfNeededLocked(now);
  if (!active_) {
    res.ok = true;
    res.snapshot = BuildSnapshotLocked(now);
    return res;
  }
  if (lease_id.empty() || lease_id_.empty() ||
      !muon::backbone::ConstantTimeTokenEquals(lease_id, lease_id_)) {
    res.locked_by_other = true;
    res.error_code = "LEASE_LOCKED_BY_OTHER";
    res.message = "cannot release lease held by '" + owner_ + "'";
    res.snapshot = BuildSnapshotLocked(now);
    return res;
  }

  active_ = false;
  owner_.clear();
  lease_id_.clear();
  res.ok = true;
  res.snapshot = BuildSnapshotLocked(now);
  return res;
}

bool LeaseManager::CheckCommandAccess(std::string_view provided_lease_id,
                                      bool require_active_lease,
                                      bool& locked_by_other_out,
                                      std::string& error_code_out,
                                      std::string& detail_out,
                                      Clock::time_point now) const {
  std::lock_guard<std::mutex> lk(mu_);
  locked_by_other_out = false;
  ExpireIfNeededLocked(now);

  if (active_) {
    if (provided_lease_id.empty() || lease_id_.empty() ||
        !muon::backbone::ConstantTimeTokenEquals(provided_lease_id, lease_id_)) {
      locked_by_other_out = true;
      error_code_out = "LEASE_LOCKED_BY_OTHER";
      detail_out = "domain control lease is held by '" + owner_ + "'";
      return false;
    }
    return true;
  }

  if (require_active_lease) {
    locked_by_other_out = true;
    error_code_out = "LEASE_REQUIRED";
    detail_out = "active control lease required before issuing mutating domain commands";
    return false;
  }
  return true;
}

LeaseSnapshot LeaseManager::GetSnapshot(Clock::time_point now) const {
  std::lock_guard<std::mutex> lk(mu_);
  return BuildSnapshotLocked(now);
}

// ============================================================================
// MaintenanceBypassState
// ============================================================================

bool MaintenanceBypassState::Activate(double ttl_seconds,
                                      std::string reason,
                                      std::string issued_by,
                                      Clock::time_point now) {
  std::lock_guard<std::mutex> lk(mu_);
  if (ttl_seconds <= 0.0 || !std::isfinite(ttl_seconds)) {
    armed_ = false;
    reason_.clear();
    issued_by_.clear();
    return true;
  }
  if (reason.empty()) {
    return false;
  }
  armed_ = true;
  reason_ = std::move(reason);
  issued_by_ = issued_by.empty() ? "operator" : std::move(issued_by);
  const auto ttl_dur = std::chrono::duration_cast<Clock::duration>(
      std::chrono::duration<double>(std::min(ttl_seconds, 86400.0)));
  expires_at_ = now + ttl_dur;
  return true;
}

void MaintenanceBypassState::Clear() {
  std::lock_guard<std::mutex> lk(mu_);
  armed_ = false;
  reason_.clear();
  issued_by_.clear();
}

bool MaintenanceBypassState::IsActive(Clock::time_point now) const {
  std::lock_guard<std::mutex> lk(mu_);
  return armed_ && now < expires_at_;
}

double MaintenanceBypassState::RemainingSeconds(Clock::time_point now) const {
  std::lock_guard<std::mutex> lk(mu_);
  if (!armed_ || now >= expires_at_) {
    return 0.0;
  }
  return std::chrono::duration<double>(expires_at_ - now).count();
}

MaintenanceBypassSnapshot MaintenanceBypassState::GetSnapshot(Clock::time_point now) const {
  std::lock_guard<std::mutex> lk(mu_);
  MaintenanceBypassSnapshot snap{};
  if (armed_ && now < expires_at_) {
    snap.active = true;
    snap.reason = reason_;
    snap.issued_by = issued_by_;
    snap.remaining_seconds = std::chrono::duration<double>(expires_at_ - now).count();
  } else {
    snap.active = false;
    snap.reason = "";
    snap.issued_by = "";
    snap.remaining_seconds = 0.0;
  }
  return snap;
}

}  // namespace muon::domains
