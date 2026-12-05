#ifndef MUON_REGIME_REGIME_STORE_HH_
#define MUON_REGIME_REGIME_STORE_HH_

#include <cstdint>
#include <mutex>
#include <string>
#include <vector>

#include "muon/regime/regime_types.hh"

struct sqlite3;

namespace muon::regime {

class RegimeStore {
 public:
  RegimeStore() = default;
  ~RegimeStore();

  RegimeStore(const RegimeStore&) = delete;
  RegimeStore& operator=(const RegimeStore&) = delete;

  bool Open(const std::string& db_dir, std::string& error_out);
  void Close();

  bool is_open() const noexcept;
  const std::string& db_path() const noexcept { return db_path_; }

  bool AppendObservation(const SignalObservation& obs, std::string& error_out);

  bool UpsertContextInterval(const ContextInterval& interval, std::string& error_out);

  bool UpsertTbmRingInterval(const TbmRingInterval& interval, std::string& error_out);

  bool QueryContextIntervals(std::uint32_t since_revision,
                             std::uint64_t since_utc_ns,
                             std::vector<ContextInterval>& out,
                             std::string& error_out) const;

  bool QueryTbmRingIntervals(std::uint32_t since_revision,
                             std::uint64_t since_utc_ns,
                             std::vector<TbmRingInterval>& out,
                             std::string& error_out) const;

  bool PruneObservationsOlderThan(std::uint64_t cutoff_utc_ns,
                                  std::uint64_t& deleted_rows_out,
                                  std::string& error_out);

  bool PruneObservationsOlderThan(std::uint64_t cutoff_utc_ns, std::string& error_out);

 private:
  bool ExecSqlLocked(const char* sql, std::string& error_out);

  mutable std::mutex mu_;
  sqlite3* db_{nullptr};
  std::string db_path_;
};

}  // namespace muon::regime

#endif  // MUON_REGIME_REGIME_STORE_HH_
