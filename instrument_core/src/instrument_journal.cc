#include "muon/instrument_core/instrument_journal.hh"

#include <sqlite3.h>

#include <algorithm>
#include <filesystem>
#include <mutex>
#include <sstream>
#include <unordered_map>
#include <utility>
#include <vector>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <SQLiteCpp/SQLiteCpp.h>
#include <nlohmann/json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

#include "muon/instrument_core/types.hh"

namespace muon::instrument_core {

namespace {

std::int64_t NowNs() noexcept { return NowUtcNs(); }

muon::v1::AlarmRecord ReadAlarmFromStmt(SQLite::Statement& st) {
  muon::v1::AlarmRecord rec;
  rec.set_alarm_id(st.getColumn(0).getString());
  rec.set_severity(static_cast<muon::v1::Health>(st.getColumn(1).getInt()));
  rec.set_code(st.getColumn(2).getString());
  rec.set_message(st.getColumn(3).getString());
  rec.set_domain_instance(st.getColumn(4).getString());
  rec.set_state(static_cast<muon::v1::AlarmState>(st.getColumn(5).getInt()));
  rec.set_latched(st.getColumn(6).getInt() != 0);
  rec.set_acknowledged(st.getColumn(7).getInt() != 0);
  const auto raised_ns = static_cast<std::uint64_t>(st.getColumn(8).getInt64());
  if (raised_ns > 0U) {
    rec.mutable_raised_at()->set_utc_ns(raised_ns);
  }
  rec.set_acked_by(st.getColumn(9).getString());
  const auto acked_ns = static_cast<std::uint64_t>(st.getColumn(10).getInt64());
  if (acked_ns > 0U) {
    rec.mutable_acked_at()->set_utc_ns(acked_ns);
  }
  const auto shelved_ns = static_cast<std::uint64_t>(st.getColumn(11).getInt64());
  if (shelved_ns > 0U) {
    rec.mutable_shelved_until()->set_utc_ns(shelved_ns);
  }
  const auto cleared_ns = static_cast<std::uint64_t>(st.getColumn(12).getInt64());
  if (cleared_ns > 0U) {
    rec.mutable_cleared_at()->set_utc_ns(cleared_ns);
  }
  rec.set_journal_seq(static_cast<std::uint64_t>(st.getColumn(13).getInt64()));
  return rec;
}

}  // namespace

struct SqliteInstrumentJournal::Impl {
  mutable std::mutex mu;
  std::unique_ptr<SQLite::Database> db;
  JournalOpenOptions opts{};
  EntryCallback on_entry{};
  std::uint64_t latest_seq{0};

  void InitSchemaLocked() {
    db->exec("PRAGMA busy_timeout=5000;");
    if (opts.db_path != ":memory:" && !opts.db_path.empty()) {
      db->exec("PRAGMA journal_mode=WAL;");
      db->exec("PRAGMA synchronous=NORMAL;");
    } else {
      db->exec("PRAGMA synchronous=NORMAL;");
    }
    db->exec(
        "CREATE TABLE IF NOT EXISTS journal_entries ("
        "  seq INTEGER PRIMARY KEY AUTOINCREMENT,"
        "  ts_utc_ns INTEGER NOT NULL,"
        "  kind INTEGER NOT NULL,"
        "  principal TEXT NOT NULL,"
        "  role INTEGER NOT NULL,"
        "  verb TEXT NOT NULL,"
        "  target TEXT NOT NULL,"
        "  accepted INTEGER NOT NULL,"
        "  error_code INTEGER NOT NULL,"
        "  summary TEXT NOT NULL,"
        "  details_json TEXT NOT NULL,"
        "  payload_blob BLOB NOT NULL"
        ");");
    db->exec(
        "CREATE INDEX IF NOT EXISTS idx_journal_ts ON journal_entries(ts_utc_ns);");
    db->exec(
        "CREATE INDEX IF NOT EXISTS idx_journal_kind ON journal_entries(kind);");
    db->exec(
        "CREATE TABLE IF NOT EXISTS alarms ("
        "  alarm_id TEXT PRIMARY KEY,"
        "  severity INTEGER NOT NULL,"
        "  code TEXT NOT NULL,"
        "  message TEXT NOT NULL,"
        "  domain_instance TEXT NOT NULL,"
        "  state INTEGER NOT NULL,"
        "  latched INTEGER NOT NULL,"
        "  acknowledged INTEGER NOT NULL,"
        "  raised_utc_ns INTEGER NOT NULL,"
        "  acked_by TEXT NOT NULL,"
        "  acked_utc_ns INTEGER NOT NULL,"
        "  shelved_until_utc_ns INTEGER NOT NULL,"
        "  cleared_utc_ns INTEGER NOT NULL,"
        "  journal_seq INTEGER NOT NULL"
        ");");

    SQLite::Statement q(*db, "SELECT COALESCE(MAX(seq), 0) FROM journal_entries;");
    if (q.executeStep()) {
      latest_seq = static_cast<std::uint64_t>(q.getColumn(0).getInt64());
    }
  }

  std::uint64_t AppendLocked(muon::v1::JournalEntry entry, EntryCallback* cb_out) {
    if (!db) {
      return 0;
    }
    if (!entry.has_occurred_at() || entry.occurred_at().utc_ns() == 0U) {
      *entry.mutable_occurred_at() = MakeTimestampProto();
    }
    const std::int64_t ts_ns = static_cast<std::int64_t>(entry.occurred_at().utc_ns());

    SQLite::Transaction txn(*db);
    {
      SQLite::Statement ins(
          *db,
          "INSERT INTO journal_entries "
          "(ts_utc_ns, kind, principal, role, verb, target, accepted, error_code, summary, "
          "details_json, payload_blob) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);");
      ins.bind(1, static_cast<std::int64_t>(ts_ns));
      ins.bind(2, static_cast<int>(entry.kind()));
      ins.bind(3, entry.principal());
      ins.bind(4, static_cast<int>(entry.role()));
      ins.bind(5, entry.verb());
      ins.bind(6, entry.target());
      ins.bind(7, entry.accepted() ? 1 : 0);
      ins.bind(8, static_cast<int>(entry.error_code()));
      ins.bind(9, entry.summary());
      ins.bind(10, entry.details_json());
      const std::string initial_blob = entry.SerializeAsString();
      ins.bind(11, initial_blob.data(), static_cast<int>(initial_blob.size()));
      ins.exec();
    }
    const std::uint64_t seq = static_cast<std::uint64_t>(db->getLastInsertRowid());
    entry.set_seq(seq);
    latest_seq = std::max(latest_seq, seq);

    // Store finalized protobuf payload including assigned seq so queries are 100% lossless.
    const std::string final_blob = entry.SerializeAsString();
    {
      SQLite::Statement upd(*db, "UPDATE journal_entries SET payload_blob = ? WHERE seq = ?;");
      upd.bind(1, final_blob.data(), static_cast<int>(final_blob.size()));
      upd.bind(2, static_cast<std::int64_t>(seq));
      upd.exec();
    }

    // Enforce bounded retention if configured.
    if (opts.max_rows > 0U && (seq % 128U == 0U || seq > opts.max_rows)) {
      SQLite::Statement cnt(*db, "SELECT COUNT(*) FROM journal_entries;");
      if (cnt.executeStep()) {
        const auto total = static_cast<std::size_t>(cnt.getColumn(0).getInt64());
        if (total > opts.max_rows) {
          const std::size_t to_delete = total - opts.max_rows;
          SQLite::Statement del(
              *db,
              "DELETE FROM journal_entries WHERE seq IN "
              "(SELECT seq FROM journal_entries ORDER BY seq ASC LIMIT ?);");
          del.bind(1, static_cast<std::int64_t>(to_delete));
          del.exec();
        }
      }
    }
    txn.commit();

    if (on_entry) {
      *cb_out = on_entry;
    }
    return seq;
  }

  void UpsertAlarmLocked(const muon::v1::AlarmRecord& rec) {
    if (!db) return;
    SQLite::Statement st(
        *db,
        "INSERT INTO alarms "
        "(alarm_id, severity, code, message, domain_instance, state, latched, acknowledged, "
        "raised_utc_ns, acked_by, acked_utc_ns, shelved_until_utc_ns, cleared_utc_ns, journal_seq) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
        "ON CONFLICT(alarm_id) DO UPDATE SET "
        "  severity=excluded.severity,"
        "  code=excluded.code,"
        "  message=excluded.message,"
        "  domain_instance=excluded.domain_instance,"
        "  state=excluded.state,"
        "  latched=excluded.latched,"
        "  acknowledged=excluded.acknowledged,"
        "  raised_utc_ns=excluded.raised_utc_ns,"
        "  acked_by=excluded.acked_by,"
        "  acked_utc_ns=excluded.acked_utc_ns,"
        "  shelved_until_utc_ns=excluded.shelved_until_utc_ns,"
        "  cleared_utc_ns=excluded.cleared_utc_ns,"
        "  journal_seq=excluded.journal_seq;");
    st.bind(1, rec.alarm_id());
    st.bind(2, static_cast<int>(rec.severity()));
    st.bind(3, rec.code());
    st.bind(4, rec.message());
    st.bind(5, rec.domain_instance());
    st.bind(6, static_cast<int>(rec.state()));
    st.bind(7, rec.latched() ? 1 : 0);
    st.bind(8, rec.acknowledged() ? 1 : 0);
    st.bind(9, static_cast<std::int64_t>(rec.raised_at().utc_ns()));
    st.bind(10, rec.acked_by());
    st.bind(11, static_cast<std::int64_t>(rec.acked_at().utc_ns()));
    st.bind(12, static_cast<std::int64_t>(rec.shelved_until().utc_ns()));
    st.bind(13, static_cast<std::int64_t>(rec.cleared_at().utc_ns()));
    st.bind(14, static_cast<std::int64_t>(rec.journal_seq()));
    st.exec();
  }

  bool FindAlarmLocked(const std::string& alarm_id, muon::v1::AlarmRecord& out) const {
    if (!db) return false;
    SQLite::Statement st(
        *db,
        "SELECT alarm_id, severity, code, message, domain_instance, state, latched, "
        "acknowledged, raised_utc_ns, acked_by, acked_utc_ns, shelved_until_utc_ns, "
        "cleared_utc_ns, journal_seq FROM alarms WHERE alarm_id = ?;");
    st.bind(1, alarm_id);
    if (st.executeStep()) {
      out = ReadAlarmFromStmt(st);
      return true;
    }
    return false;
  }
};

SqliteInstrumentJournal::SqliteInstrumentJournal() : impl_(std::make_unique<Impl>()) {}

SqliteInstrumentJournal::~SqliteInstrumentJournal() { Close(); }

bool SqliteInstrumentJournal::Open(const JournalOpenOptions& opts, std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->db.reset();
  impl_->opts = opts;
  if (impl_->opts.db_path.empty()) {
    impl_->opts.db_path = ":memory:";
  }
  try {
    if (impl_->opts.db_path != ":memory:") {
      const std::filesystem::path p(impl_->opts.db_path);
      if (p.has_parent_path()) {
        std::error_code ec;
        std::filesystem::create_directories(p.parent_path(), ec);
      }
    }
    impl_->db = std::make_unique<SQLite::Database>(
        impl_->opts.db_path, SQLite::OPEN_READWRITE | SQLite::OPEN_CREATE);
    impl_->InitSchemaLocked();
    return true;
  } catch (const std::exception& ex) {
    impl_->db.reset();
    error_out = ex.what();
    return false;
  }
}

void SqliteInstrumentJournal::Close() {
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->db) {
    try {
      if (impl_->opts.db_path != ":memory:") {
        impl_->db->exec("PRAGMA wal_checkpoint(TRUNCATE);");
      }
    } catch (...) {
    }
    impl_->db.reset();
  }
}

bool SqliteInstrumentJournal::IsOpen() const noexcept {
  std::lock_guard<std::mutex> lk(impl_->mu);
  return impl_->db != nullptr;
}

bool SqliteInstrumentJournal::CheckpointTruncate(std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (!impl_->db) {
    error_out = "journal database not open";
    return false;
  }
  try {
    if (impl_->opts.db_path != ":memory:") {
      impl_->db->exec("PRAGMA wal_checkpoint(TRUNCATE);");
    }
    return true;
  } catch (const std::exception& ex) {
    error_out = ex.what();
    return false;
  }
}

void SqliteInstrumentJournal::SetEntryCallback(EntryCallback cb) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->on_entry = std::move(cb);
}

std::uint64_t SqliteInstrumentJournal::Append(muon::v1::JournalEntry entry) {
  EntryCallback cb;
  std::uint64_t seq = 0;
  {
    std::lock_guard<std::mutex> lk(impl_->mu);
    seq = impl_->AppendLocked(entry, &cb);
  }
  if (seq > 0U && cb) {
    entry.set_seq(seq);
    if (!entry.has_occurred_at() || entry.occurred_at().utc_ns() == 0U) {
      *entry.mutable_occurred_at() = MakeTimestampProto();
    }
    cb(entry);
  }
  return seq;
}

muon::v1::AlarmRecord SqliteInstrumentJournal::RaiseAlarm(
    const std::string& alarm_id,
    muon::v1::Health severity,
    const std::string& code,
    const std::string& domain_instance,
    const std::string& message,
    bool latched) {
  muon::v1::AlarmRecord rec;
  muon::v1::JournalEntry entry;
  EntryCallback cb;
  bool emit = false;
  {
    std::lock_guard<std::mutex> lk(impl_->mu);
    if (!impl_->db) return rec;
    const bool existed = impl_->FindAlarmLocked(alarm_id, rec);
    if (existed && (rec.state() == muon::v1::ALARM_STATE_ACTIVE_UNACKED ||
                    rec.state() == muon::v1::ALARM_STATE_ACTIVE_ACKED ||
                    rec.state() == muon::v1::ALARM_STATE_SHELVED)) {
      rec.set_severity(severity);
      rec.set_message(message);
      impl_->UpsertAlarmLocked(rec);
      return rec;
    }

    rec.Clear();
    rec.set_alarm_id(alarm_id);
    rec.set_severity(severity);
    rec.set_code(code);
    rec.set_message(message);
    rec.set_domain_instance(domain_instance);
    rec.set_state(muon::v1::ALARM_STATE_ACTIVE_UNACKED);
    rec.set_latched(latched);
    rec.set_acknowledged(false);
    *rec.mutable_raised_at() = MakeTimestampProto();

    entry.set_kind(muon::v1::JOURNAL_ENTRY_KIND_ALARM_EVENT);
    entry.set_principal("safety_supervisor");
    entry.set_role(muon::v1::ROLE_KIND_SERVICE);
    entry.set_verb("alarm_raised");
    entry.set_target(alarm_id);
    entry.set_accepted(true);
    entry.set_summary(message);
    *entry.mutable_alarm() = rec;
    const std::uint64_t seq = impl_->AppendLocked(entry, &cb);
    rec.set_journal_seq(seq);
    entry.set_seq(seq);
    *entry.mutable_alarm() = rec;
    impl_->UpsertAlarmLocked(rec);
    emit = (seq > 0U && cb);
  }
  if (emit) {
    cb(entry);
  }
  return rec;
}

muon::v1::AlarmRecord SqliteInstrumentJournal::ClearAlarmCondition(
    const std::string& alarm_id,
    const std::string& reason) {
  muon::v1::AlarmRecord rec;
  muon::v1::JournalEntry entry;
  EntryCallback cb;
  bool emit = false;
  {
    std::lock_guard<std::mutex> lk(impl_->mu);
    if (!impl_->db || !impl_->FindAlarmLocked(alarm_id, rec)) {
      return rec;
    }
    if (rec.state() == muon::v1::ALARM_STATE_CLEARED) {
      return rec;
    }
    *rec.mutable_cleared_at() = MakeTimestampProto();
    const auto next_state =
        rec.acknowledged() ? muon::v1::ALARM_STATE_CLEARED : muon::v1::ALARM_STATE_CLEARED_UNACKED;
    if (rec.state() == next_state) {
      return rec;
    }
    rec.set_state(next_state);
    if (next_state == muon::v1::ALARM_STATE_CLEARED) {
      rec.set_latched(false);
    }

    entry.set_kind(muon::v1::JOURNAL_ENTRY_KIND_ALARM_EVENT);
    entry.set_principal("safety_supervisor");
    entry.set_role(muon::v1::ROLE_KIND_SERVICE);
    entry.set_verb(next_state == muon::v1::ALARM_STATE_CLEARED ? "alarm_cleared" : "alarm_rtn");
    entry.set_target(alarm_id);
    entry.set_accepted(true);
    entry.set_summary(reason.empty() ? "Alarm physical condition cleared" : reason);
    *entry.mutable_alarm() = rec;
    const std::uint64_t seq = impl_->AppendLocked(entry, &cb);
    rec.set_journal_seq(seq);
    entry.set_seq(seq);
    *entry.mutable_alarm() = rec;
    impl_->UpsertAlarmLocked(rec);
    emit = (seq > 0U && cb);
  }
  if (emit) {
    cb(entry);
  }
  return rec;
}

muon::v1::AckAlarmResponse SqliteInstrumentJournal::AckAlarm(
    const muon::v1::AckAlarmRequest& req,
    const std::string& actor,
    muon::v1::RoleKind role) {
  muon::v1::AckAlarmResponse rep;
  if (req.alarm_id().empty()) {
    rep.set_ok(false);
    rep.set_code(muon::v1::ERROR_CODE_INVALID_ARGUMENT);
    rep.set_message("alarm_id must not be empty");
    return rep;
  }

  muon::v1::JournalEntry entry;
  EntryCallback cb;
  bool emit = false;
  {
    std::lock_guard<std::mutex> lk(impl_->mu);
    muon::v1::AlarmRecord rec;
    if (!impl_->db || !impl_->FindAlarmLocked(req.alarm_id(), rec)) {
      rep.set_ok(false);
      rep.set_code(muon::v1::ERROR_CODE_NOT_FOUND);
      rep.set_message("Alarm not found: " + req.alarm_id());
      return rep;
    }

    const std::string who = actor.empty() ? "operator" : actor;
    rec.set_acknowledged(true);
    rec.set_acked_by(who);
    *rec.mutable_acked_at() = MakeTimestampProto();

    if (req.target_state() == muon::v1::ALARM_STATE_SHELVED) {
      rec.set_state(muon::v1::ALARM_STATE_SHELVED);
      const std::uint64_t shelve_s = req.shelve_seconds() > 0U ? req.shelve_seconds() : 300U;
      rec.mutable_shelved_until()->set_utc_ns(
          static_cast<std::uint64_t>(NowNs()) + shelve_s * 1000000000ULL);
    } else if (req.target_state() == muon::v1::ALARM_STATE_CLEARED ||
               rec.state() == muon::v1::ALARM_STATE_CLEARED_UNACKED ||
               rec.state() == muon::v1::ALARM_STATE_CLEARED) {
      rec.set_state(muon::v1::ALARM_STATE_CLEARED);
      rec.set_latched(false);
    } else {
      rec.set_state(muon::v1::ALARM_STATE_ACTIVE_ACKED);
    }

    entry.set_kind(muon::v1::JOURNAL_ENTRY_KIND_ALARM_EVENT);
    entry.set_principal(who);
    entry.set_role(role);
    entry.set_verb("ack_alarm");
    entry.set_target(req.alarm_id());
    entry.set_accepted(true);
    entry.set_summary(req.reason().empty() ? ("Acknowledged alarm " + req.alarm_id()) : req.reason());
    *entry.mutable_alarm() = rec;
    const std::uint64_t seq = impl_->AppendLocked(entry, &cb);
    rec.set_journal_seq(seq);
    entry.set_seq(seq);
    *entry.mutable_alarm() = rec;
    impl_->UpsertAlarmLocked(rec);

    rep.set_ok(true);
    rep.set_code(muon::v1::ERROR_CODE_UNSPECIFIED);
    rep.set_message("Alarm updated");
    *rep.mutable_alarm() = rec;
    emit = (seq > 0U && cb);
  }
  if (emit) {
    cb(entry);
  }
  return rep;
}

muon::v1::SignOffQcResponse SqliteInstrumentJournal::SignOffQc(
    const muon::v1::SignOffQcRequest& req,
    const std::string& actor,
    muon::v1::RoleKind role) {
  muon::v1::SignOffQcResponse rep;
  if (req.decision().empty()) {
    rep.set_ok(false);
    rep.set_code(muon::v1::ERROR_CODE_INVALID_ARGUMENT);
    rep.set_message("QC decision must not be empty (PASS | FAIL | CONDITIONAL)");
    return rep;
  }

  muon::v1::JournalEntry entry;
  entry.set_kind(muon::v1::JOURNAL_ENTRY_KIND_QC_SIGNOFF);
  entry.set_principal(actor.empty() ? "engineer" : actor);
  entry.set_role(role);
  entry.set_verb("sign_off_qc");
  entry.set_target(!req.run_id().empty() ? req.run_id() : req.profile_id());
  entry.set_accepted(true);
  entry.set_summary("QC sign-off (" + req.decision() + "): " + req.comment());
  nlohmann::json details = {
      {"profile_id", req.profile_id()},
      {"run_id", req.run_id()},
      {"decision", req.decision()},
      {"comment", req.comment()},
  };
  if (!req.subsystem().empty()) details["subsystem"] = req.subsystem();
  if (!req.candidate_tag().empty()) details["candidate_tag"] = req.candidate_tag();
  if (!req.candidate_blob_sha256().empty()) {
    details["candidate_blob_sha256"] = req.candidate_blob_sha256();
  }
  if (req.promote_staged()) details["promote_staged"] = true;
  entry.set_details_json(details.dump());

  const std::uint64_t seq = Append(std::move(entry));
  rep.set_ok(seq > 0U);
  rep.set_code(seq > 0U ? muon::v1::ERROR_CODE_UNSPECIFIED : muon::v1::ERROR_CODE_INTERNAL);
  rep.set_message(seq > 0U ? "QC sign-off recorded" : "Failed to append journal entry");
  rep.set_journal_seq(seq);
  return rep;
}

muon::v1::QueryJournalResponse SqliteInstrumentJournal::Query(
    const muon::v1::QueryJournalRequest& req) const {
  muon::v1::QueryJournalResponse rep;
  std::lock_guard<std::mutex> lk(impl_->mu);
  rep.set_latest_seq(impl_->latest_seq);
  if (!impl_->db) {
    return rep;
  }

  std::ostringstream sql;
  sql << "SELECT seq, payload_blob FROM journal_entries WHERE 1=1";
  if (req.since_seq() > 0U) {
    sql << " AND seq > " << req.since_seq();
  }
  if (req.since_utc_ms() > 0) {
    sql << " AND ts_utc_ns >= " << (req.since_utc_ms() * 1000000LL);
  }
  if (req.until_utc_ms() > 0) {
    sql << " AND ts_utc_ns <= " << (req.until_utc_ms() * 1000000LL);
  }
  if (req.kinds_size() > 0) {
    sql << " AND kind IN (";
    for (int i = 0; i < req.kinds_size(); ++i) {
      if (i > 0) sql << ",";
      sql << static_cast<int>(req.kinds(i));
    }
    sql << ")";
  }
  const std::uint32_t limit = req.limit() > 0U ? std::min<std::uint32_t>(req.limit(), 2000U) : 200U;
  if (req.since_seq() > 0U) {
    sql << " ORDER BY seq ASC LIMIT " << limit << ";";
  } else {
    sql << " ORDER BY seq DESC LIMIT " << limit << ";";
  }

  std::vector<muon::v1::JournalEntry> rows;
  SQLite::Statement st(*impl_->db, sql.str());
  while (st.executeStep()) {
    const auto col = st.getColumn(1);
    muon::v1::JournalEntry item;
    if (col.getBytes() > 0 && item.ParseFromArray(col.getBlob(), col.getBytes())) {
      item.set_seq(static_cast<std::uint64_t>(st.getColumn(0).getInt64()));
      rows.push_back(std::move(item));
    }
  }
  if (req.since_seq() == 0U) {
    std::reverse(rows.begin(), rows.end());
  }
  for (auto& r : rows) {
    *rep.add_entries() = std::move(r);
  }
  return rep;
}

std::vector<muon::v1::AlarmRecord> SqliteInstrumentJournal::ActiveAlarms() const {
  std::vector<muon::v1::AlarmRecord> out;
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (!impl_->db) return out;
  SQLite::Statement st(
      *impl_->db,
      "SELECT alarm_id, severity, code, message, domain_instance, state, latched, acknowledged, "
      "raised_utc_ns, acked_by, acked_utc_ns, shelved_until_utc_ns, cleared_utc_ns, journal_seq "
      "FROM alarms WHERE state != ? ORDER BY raised_utc_ns DESC;");
  st.bind(1, static_cast<int>(muon::v1::ALARM_STATE_CLEARED));
  while (st.executeStep()) {
    out.push_back(ReadAlarmFromStmt(st));
  }
  return out;
}

std::uint64_t SqliteInstrumentJournal::LatestSeq() const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  return impl_->latest_seq;
}

}  // namespace muon::instrument_core
