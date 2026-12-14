#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "muon/v1/common.pb.h"
#include "muon/v1/instrument_control.pb.h"

namespace muon::instrument_core {

struct JournalOpenOptions {
  /// Empty or ":memory:" opens an in-memory SQLite database; otherwise WAL file on disk.
  std::string db_path{":memory:"};
  /// Bounded retention ceiling for non-active-alarm entries (default 100,000 rows).
  std::size_t max_rows{100000U};
};

class IInstrumentJournal {
 public:
  using EntryCallback = std::function<void(const muon::v1::JournalEntry&)>;

  virtual ~IInstrumentJournal() = default;

  virtual void SetEntryCallback(EntryCallback cb) = 0;

  [[nodiscard]] virtual std::uint64_t Append(muon::v1::JournalEntry entry) = 0;

  [[nodiscard]] virtual muon::v1::AlarmRecord RaiseAlarm(
      const std::string& alarm_id,
      muon::v1::Health severity,
      const std::string& code,
      const std::string& domain_instance,
      const std::string& message,
      bool latched = true) = 0;

  [[nodiscard]] virtual muon::v1::AlarmRecord ClearAlarmCondition(
      const std::string& alarm_id,
      const std::string& reason = {}) = 0;

  [[nodiscard]] virtual muon::v1::AckAlarmResponse AckAlarm(
      const muon::v1::AckAlarmRequest& req,
      const std::string& actor,
      muon::v1::RoleKind role = muon::v1::ROLE_KIND_OPERATOR) = 0;

  [[nodiscard]] virtual muon::v1::SignOffQcResponse SignOffQc(
      const muon::v1::SignOffQcRequest& req,
      const std::string& actor,
      muon::v1::RoleKind role = muon::v1::ROLE_KIND_ENGINEER) = 0;

  [[nodiscard]] virtual muon::v1::QueryJournalResponse Query(
      const muon::v1::QueryJournalRequest& req) const = 0;

  [[nodiscard]] virtual std::vector<muon::v1::AlarmRecord> ActiveAlarms() const = 0;

  [[nodiscard]] virtual std::uint64_t LatestSeq() const = 0;
};

/// SQLite WAL-backed durable Instrument Journal implementing ISA-18.2 alarm lifecycle,
/// bounded retention, and WAL checkpoint(TRUNCATE).
/// pImpl keeps <SQLiteCpp/...> strictly private to the shared library.
class SqliteInstrumentJournal : public IInstrumentJournal {
 public:
  SqliteInstrumentJournal();
  ~SqliteInstrumentJournal() override;

  SqliteInstrumentJournal(const SqliteInstrumentJournal&) = delete;
  SqliteInstrumentJournal& operator=(const SqliteInstrumentJournal&) = delete;

  bool Open(const JournalOpenOptions& opts, std::string& error_out);
  void Close();
  [[nodiscard]] bool IsOpen() const noexcept;
  bool CheckpointTruncate(std::string& error_out);

  void SetEntryCallback(EntryCallback cb) override;
  [[nodiscard]] std::uint64_t Append(muon::v1::JournalEntry entry) override;
  [[nodiscard]] muon::v1::AlarmRecord RaiseAlarm(
      const std::string& alarm_id,
      muon::v1::Health severity,
      const std::string& code,
      const std::string& domain_instance,
      const std::string& message,
      bool latched = true) override;
  [[nodiscard]] muon::v1::AlarmRecord ClearAlarmCondition(
      const std::string& alarm_id,
      const std::string& reason = {}) override;
  [[nodiscard]] muon::v1::AckAlarmResponse AckAlarm(
      const muon::v1::AckAlarmRequest& req,
      const std::string& actor,
      muon::v1::RoleKind role = muon::v1::ROLE_KIND_OPERATOR) override;
  [[nodiscard]] muon::v1::SignOffQcResponse SignOffQc(
      const muon::v1::SignOffQcRequest& req,
      const std::string& actor,
      muon::v1::RoleKind role = muon::v1::ROLE_KIND_ENGINEER) override;
  [[nodiscard]] muon::v1::QueryJournalResponse Query(
      const muon::v1::QueryJournalRequest& req) const override;
  [[nodiscard]] std::vector<muon::v1::AlarmRecord> ActiveAlarms() const override;
  [[nodiscard]] std::uint64_t LatestSeq() const override;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace muon::instrument_core
