#include "muon/regime/regime_store.hh"

#include <sqlite3.h>
#include <sys/stat.h>

#include <cerrno>
#include <cstring>
#include <string>

namespace muon::regime {

namespace {

bool EnsureDirectories(const std::string& dir, std::string& err) {
  if (dir.empty()) {
    err = "empty db_dir";
    return false;
  }
  std::string accum;
  accum.reserve(dir.size());
  for (std::size_t i = 0; i < dir.size(); ++i) {
    accum.push_back(dir[i]);
    if (dir[i] == '/' && accum.size() > 1U) {
      if (::mkdir(accum.c_str(), 0755) != 0 && errno != EEXIST) {
        err = "mkdir failed for " + accum + ": " + std::strerror(errno);
        return false;
      }
    }
  }
  if (::mkdir(dir.c_str(), 0755) != 0 && errno != EEXIST) {
    struct stat st {};
    if (::stat(dir.c_str(), &st) != 0 || !S_ISDIR(st.st_mode)) {
      err = "mkdir failed for " + dir + ": " + std::strerror(errno);
      return false;
    }
  }
  return true;
}

constexpr const char* kSchemaSql = R"SQL(
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=5000;

CREATE TABLE IF NOT EXISTS signal_observations (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  source_id TEXT NOT NULL,
  origin_tier TEXT NOT NULL,
  event_time_utc_ns INTEGER NOT NULL,
  ingested_at_utc_ns INTEGER NOT NULL,
  payload_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_signal_obs_event_time
  ON signal_observations(event_time_utc_ns);
CREATE INDEX IF NOT EXISTS idx_signal_obs_ingested_at
  ON signal_observations(ingested_at_utc_ns);

CREATE TABLE IF NOT EXISTS context_intervals (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  campaign_id TEXT NOT NULL,
  revision INTEGER NOT NULL,
  noise_level TEXT NOT NULL,
  motion_state TEXT NOT NULL,
  regime_label TEXT NOT NULL,
  confidence REAL NOT NULL,
  origin_tier TEXT NOT NULL,
  start_utc_ns INTEGER NOT NULL,
  end_utc_ns INTEGER NOT NULL,
  UNIQUE(campaign_id, revision, start_utc_ns)
);

CREATE INDEX IF NOT EXISTS idx_context_intervals_rev_start
  ON context_intervals(revision, start_utc_ns);

CREATE TABLE IF NOT EXISTS tbm_ring_intervals (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ring_no INTEGER NOT NULL,
  has_chainage_m INTEGER NOT NULL,
  chainage_m REAL NOT NULL,
  start_utc_ns INTEGER NOT NULL,
  end_utc_ns INTEGER NOT NULL,
  origin_tier TEXT NOT NULL,
  revision INTEGER NOT NULL,
  UNIQUE(ring_no, revision, start_utc_ns)
);

CREATE INDEX IF NOT EXISTS idx_tbm_ring_intervals_rev_start
  ON tbm_ring_intervals(revision, start_utc_ns);
)SQL";

}  // namespace

RegimeStore::~RegimeStore() { Close(); }

bool RegimeStore::Open(const std::string& db_dir, std::string& error_out) {
  std::lock_guard<std::mutex> lk(mu_);
  if (db_ != nullptr) {
    sqlite3_close(db_);
    db_ = nullptr;
  }
  if (!EnsureDirectories(db_dir, error_out)) {
    return false;
  }
  db_path_ = db_dir;
  if (!db_path_.empty() && db_path_.back() != '/') {
    db_path_.push_back('/');
  }
  db_path_ += "regime.db";

  const int flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX;
  const int rc = sqlite3_open_v2(db_path_.c_str(), &db_, flags, nullptr);
  if (rc != SQLITE_OK || db_ == nullptr) {
    error_out = "sqlite3_open_v2(" + db_path_ + ") failed: " +
                (db_ ? std::string(sqlite3_errmsg(db_)) : std::to_string(rc));
    if (db_ != nullptr) {
      sqlite3_close(db_);
      db_ = nullptr;
    }
    return false;
  }
  if (!ExecSqlLocked(kSchemaSql, error_out)) {
    sqlite3_close(db_);
    db_ = nullptr;
    return false;
  }
  return true;
}

void RegimeStore::Close() {
  std::lock_guard<std::mutex> lk(mu_);
  if (db_ != nullptr) {
    sqlite3_close(db_);
    db_ = nullptr;
  }
}

bool RegimeStore::is_open() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return db_ != nullptr;
}

bool RegimeStore::ExecSqlLocked(const char* sql, std::string& error_out) {
  char* errmsg = nullptr;
  const int rc = sqlite3_exec(db_, sql, nullptr, nullptr, &errmsg);
  if (rc != SQLITE_OK) {
    error_out = errmsg != nullptr ? std::string(errmsg) : ("sqlite3_exec error " + std::to_string(rc));
    if (errmsg != nullptr) {
      sqlite3_free(errmsg);
    }
    return false;
  }
  return true;
}

bool RegimeStore::AppendObservation(const SignalObservation& obs, std::string& error_out) {
  std::lock_guard<std::mutex> lk(mu_);
  if (db_ == nullptr) {
    error_out = "RegimeStore is not open";
    return false;
  }
  static constexpr const char* kSql =
      "INSERT INTO signal_observations "
      "(source_id, origin_tier, event_time_utc_ns, ingested_at_utc_ns, payload_json) "
      "VALUES (?1, ?2, ?3, ?4, ?5);";

  sqlite3_stmt* stmt = nullptr;
  if (sqlite3_prepare_v2(db_, kSql, -1, &stmt, nullptr) != SQLITE_OK) {
    error_out = sqlite3_errmsg(db_);
    return false;
  }
  const std::string tier_str(ToString(obs.origin_tier));
  sqlite3_bind_text(stmt, 1, obs.source_id.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(stmt, 2, tier_str.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_int64(stmt, 3, static_cast<sqlite3_int64>(obs.event_time_utc_ns));
  sqlite3_bind_int64(stmt, 4, static_cast<sqlite3_int64>(obs.ingested_at_utc_ns));
  sqlite3_bind_text(stmt, 5, obs.payload_json.c_str(), -1, SQLITE_TRANSIENT);

  const int rc = sqlite3_step(stmt);
  if (rc != SQLITE_DONE) {
    error_out = sqlite3_errmsg(db_);
    sqlite3_finalize(stmt);
    return false;
  }
  sqlite3_finalize(stmt);
  return true;
}

bool RegimeStore::UpsertContextInterval(const ContextInterval& interval, std::string& error_out) {
  std::lock_guard<std::mutex> lk(mu_);
  if (db_ == nullptr) {
    error_out = "RegimeStore is not open";
    return false;
  }
  static constexpr const char* kSql =
      "INSERT INTO context_intervals "
      "(campaign_id, revision, noise_level, motion_state, regime_label, confidence, "
      " origin_tier, start_utc_ns, end_utc_ns) "
      "VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9) "
      "ON CONFLICT(campaign_id, revision, start_utc_ns) DO UPDATE SET "
      "  noise_level = excluded.noise_level, "
      "  motion_state = excluded.motion_state, "
      "  regime_label = excluded.regime_label, "
      "  confidence = excluded.confidence, "
      "  origin_tier = excluded.origin_tier, "
      "  end_utc_ns = excluded.end_utc_ns;";

  sqlite3_stmt* stmt = nullptr;
  if (sqlite3_prepare_v2(db_, kSql, -1, &stmt, nullptr) != SQLITE_OK) {
    error_out = sqlite3_errmsg(db_);
    return false;
  }
  const std::string noise_str(ToString(interval.noise_level));
  const std::string motion_str(ToString(interval.motion_state));
  const std::string tier_str(ToString(interval.origin_tier));

  sqlite3_bind_text(stmt, 1, interval.campaign_id.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_int64(stmt, 2, static_cast<sqlite3_int64>(interval.revision));
  sqlite3_bind_text(stmt, 3, noise_str.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(stmt, 4, motion_str.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_text(stmt, 5, interval.regime_label.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_double(stmt, 6, interval.confidence);
  sqlite3_bind_text(stmt, 7, tier_str.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_int64(stmt, 8, static_cast<sqlite3_int64>(interval.start_utc_ns));
  sqlite3_bind_int64(stmt, 9, static_cast<sqlite3_int64>(interval.end_utc_ns));

  const int rc = sqlite3_step(stmt);
  if (rc != SQLITE_DONE) {
    error_out = sqlite3_errmsg(db_);
    sqlite3_finalize(stmt);
    return false;
  }
  sqlite3_finalize(stmt);
  return true;
}

bool RegimeStore::UpsertTbmRingInterval(const TbmRingInterval& interval, std::string& error_out) {
  std::lock_guard<std::mutex> lk(mu_);
  if (db_ == nullptr) {
    error_out = "RegimeStore is not open";
    return false;
  }
  static constexpr const char* kSql =
      "INSERT INTO tbm_ring_intervals "
      "(ring_no, has_chainage_m, chainage_m, start_utc_ns, end_utc_ns, origin_tier, revision) "
      "VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) "
      "ON CONFLICT(ring_no, revision, start_utc_ns) DO UPDATE SET "
      "  has_chainage_m = excluded.has_chainage_m, "
      "  chainage_m = excluded.chainage_m, "
      "  end_utc_ns = excluded.end_utc_ns, "
      "  origin_tier = excluded.origin_tier;";

  sqlite3_stmt* stmt = nullptr;
  if (sqlite3_prepare_v2(db_, kSql, -1, &stmt, nullptr) != SQLITE_OK) {
    error_out = sqlite3_errmsg(db_);
    return false;
  }
  const std::string tier_str(ToString(interval.origin_tier));

  sqlite3_bind_int64(stmt, 1, static_cast<sqlite3_int64>(interval.ring_no));
  sqlite3_bind_int(stmt, 2, interval.has_chainage_m ? 1 : 0);
  sqlite3_bind_double(stmt, 3, interval.has_chainage_m ? interval.chainage_m : 0.0);
  sqlite3_bind_int64(stmt, 4, static_cast<sqlite3_int64>(interval.start_utc_ns));
  sqlite3_bind_int64(stmt, 5, static_cast<sqlite3_int64>(interval.end_utc_ns));
  sqlite3_bind_text(stmt, 6, tier_str.c_str(), -1, SQLITE_TRANSIENT);
  sqlite3_bind_int64(stmt, 7, static_cast<sqlite3_int64>(interval.revision));

  const int rc = sqlite3_step(stmt);
  if (rc != SQLITE_DONE) {
    error_out = sqlite3_errmsg(db_);
    sqlite3_finalize(stmt);
    return false;
  }
  sqlite3_finalize(stmt);
  return true;
}

bool RegimeStore::QueryContextIntervals(std::uint32_t since_revision,
                                        std::uint64_t since_utc_ns,
                                        std::vector<ContextInterval>& out,
                                        std::string& error_out) const {
  std::lock_guard<std::mutex> lk(mu_);
  out.clear();
  if (db_ == nullptr) {
    error_out = "RegimeStore is not open";
    return false;
  }
  static constexpr const char* kSql =
      "SELECT campaign_id, revision, noise_level, motion_state, regime_label, confidence, "
      "       origin_tier, start_utc_ns, end_utc_ns "
      "FROM context_intervals "
      "WHERE revision >= ?1 AND (start_utc_ns >= ?2 OR end_utc_ns = 0 OR end_utc_ns >= ?2) "
      "ORDER BY start_utc_ns ASC, revision ASC, id ASC;";

  sqlite3_stmt* stmt = nullptr;
  if (sqlite3_prepare_v2(db_, kSql, -1, &stmt, nullptr) != SQLITE_OK) {
    error_out = sqlite3_errmsg(db_);
    return false;
  }
  sqlite3_bind_int64(stmt, 1, static_cast<sqlite3_int64>(since_revision));
  sqlite3_bind_int64(stmt, 2, static_cast<sqlite3_int64>(since_utc_ns));

  int rc = SQLITE_OK;
  while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
    ContextInterval ci{};
    const auto* camp = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0));
    if (camp != nullptr) ci.campaign_id = camp;
    ci.revision = static_cast<std::uint32_t>(sqlite3_column_int64(stmt, 1));

    const auto* nl = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 2));
    if (nl != nullptr) ParseNoiseLevel(nl, ci.noise_level);

    const auto* ms = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 3));
    if (ms != nullptr) ParseMotionState(ms, ci.motion_state);

    const auto* lbl = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 4));
    if (lbl != nullptr) ci.regime_label = lbl;

    ci.confidence = sqlite3_column_double(stmt, 5);

    const auto* ot = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 6));
    if (ot != nullptr) ParseOriginTier(ot, ci.origin_tier);

    ci.start_utc_ns = static_cast<std::uint64_t>(sqlite3_column_int64(stmt, 7));
    ci.end_utc_ns = static_cast<std::uint64_t>(sqlite3_column_int64(stmt, 8));
    out.push_back(std::move(ci));
  }
  if (rc != SQLITE_DONE) {
    error_out = sqlite3_errmsg(db_);
    sqlite3_finalize(stmt);
    return false;
  }
  sqlite3_finalize(stmt);
  return true;
}

bool RegimeStore::QueryTbmRingIntervals(std::uint32_t since_revision,
                                        std::uint64_t since_utc_ns,
                                        std::vector<TbmRingInterval>& out,
                                        std::string& error_out) const {
  std::lock_guard<std::mutex> lk(mu_);
  out.clear();
  if (db_ == nullptr) {
    error_out = "RegimeStore is not open";
    return false;
  }
  static constexpr const char* kSql =
      "SELECT ring_no, has_chainage_m, chainage_m, start_utc_ns, end_utc_ns, origin_tier, revision "
      "FROM tbm_ring_intervals "
      "WHERE revision >= ?1 AND (start_utc_ns >= ?2 OR end_utc_ns = 0 OR end_utc_ns >= ?2) "
      "ORDER BY start_utc_ns ASC, revision ASC, id ASC;";

  sqlite3_stmt* stmt = nullptr;
  if (sqlite3_prepare_v2(db_, kSql, -1, &stmt, nullptr) != SQLITE_OK) {
    error_out = sqlite3_errmsg(db_);
    return false;
  }
  sqlite3_bind_int64(stmt, 1, static_cast<sqlite3_int64>(since_revision));
  sqlite3_bind_int64(stmt, 2, static_cast<sqlite3_int64>(since_utc_ns));

  int rc = SQLITE_OK;
  while ((rc = sqlite3_step(stmt)) == SQLITE_ROW) {
    TbmRingInterval ri{};
    ri.ring_no = static_cast<std::int64_t>(sqlite3_column_int64(stmt, 0));
    ri.has_chainage_m = (sqlite3_column_int(stmt, 1) != 0);
    ri.chainage_m = sqlite3_column_double(stmt, 2);
    ri.start_utc_ns = static_cast<std::uint64_t>(sqlite3_column_int64(stmt, 3));
    ri.end_utc_ns = static_cast<std::uint64_t>(sqlite3_column_int64(stmt, 4));

    const auto* ot = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 5));
    if (ot != nullptr) ParseOriginTier(ot, ri.origin_tier);

    ri.revision = static_cast<std::uint32_t>(sqlite3_column_int64(stmt, 6));
    out.push_back(ri);
  }
  if (rc != SQLITE_DONE) {
    error_out = sqlite3_errmsg(db_);
    sqlite3_finalize(stmt);
    return false;
  }
  sqlite3_finalize(stmt);
  return true;
}

bool RegimeStore::PruneObservationsOlderThan(std::uint64_t cutoff_utc_ns,
                                             std::uint64_t& deleted_rows_out,
                                             std::string& error_out) {
  std::lock_guard<std::mutex> lk(mu_);
  deleted_rows_out = 0;
  if (db_ == nullptr) {
    error_out = "RegimeStore is not open";
    return false;
  }
  static constexpr const char* kSql =
      "DELETE FROM signal_observations WHERE ingested_at_utc_ns < ?1;";

  sqlite3_stmt* stmt = nullptr;
  if (sqlite3_prepare_v2(db_, kSql, -1, &stmt, nullptr) != SQLITE_OK) {
    error_out = sqlite3_errmsg(db_);
    return false;
  }
  sqlite3_bind_int64(stmt, 1, static_cast<sqlite3_int64>(cutoff_utc_ns));
  const int rc = sqlite3_step(stmt);
  if (rc != SQLITE_DONE) {
    error_out = sqlite3_errmsg(db_);
    sqlite3_finalize(stmt);
    return false;
  }
  deleted_rows_out = static_cast<std::uint64_t>(sqlite3_changes(db_));
  sqlite3_finalize(stmt);
  if (deleted_rows_out > 0U) {
    // Best-effort WAL truncate so freed pages return cleanly on embedded eMMC.
    (void)sqlite3_exec(db_, "PRAGMA wal_checkpoint(TRUNCATE);", nullptr, nullptr, nullptr);
  }
  return true;
}

bool RegimeStore::PruneObservationsOlderThan(std::uint64_t cutoff_utc_ns, std::string& error_out) {
  std::uint64_t unused = 0;
  return PruneObservationsOlderThan(cutoff_utc_ns, unused, error_out);
}

}  // namespace muon::regime
