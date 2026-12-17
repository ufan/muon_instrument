#include "muon/instrument/conditions_bridge.hh"

#include <fcntl.h>
#include <sqlite3.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <mutex>
#include <sstream>
#include <string>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <nlohmann/json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::instrument {

namespace {

using Json = nlohmann::json;

std::atomic<std::uint64_t> g_tmp_seq{0};

std::int64_t NowUtcNs() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

// Compact FIPS 180-4 SHA-256 implementation so ConditionsBridge hashes blobs identically to core.
constexpr std::array<std::uint32_t, 64> kSha256K = {
    0x428a2f98U, 0x71374491U, 0xb5c0fbcfU, 0xe9b5dba5U, 0x3956c25bU, 0x59f111f1U, 0x923f82a4U,
    0xab1c5ed5U, 0xd807aa98U, 0x12835b01U, 0x243185beU, 0x550c7dc3U, 0x72be5d74U, 0x80deb1feU,
    0x9bdc06a7U, 0xc19bf174U, 0xe49b69c1U, 0xefbe4786U, 0x0fc19dc6U, 0x240ca1ccU, 0x2de92c6fU,
    0x4a7484aaU, 0x5cb0a9dcU, 0x76f988daU, 0x983e5152U, 0xa831c66dU, 0xb00327c8U, 0xbf597fc7U,
    0xc6e00bf3U, 0xd5a79147U, 0x06ca6351U, 0x14292967U, 0x27b70a85U, 0x2e1b2138U, 0x4d2c6dfcU,
    0x53380d13U, 0x650a7354U, 0x766a0abbU, 0x81c2c92eU, 0x92722c85U, 0xa2bfe8a1U, 0xa81a664bU,
    0xc24b8b70U, 0xc76c51a3U, 0xd192e819U, 0xd6990624U, 0xf40e3585U, 0x106aa070U, 0x19a4c116U,
    0x1e376c08U, 0x2748774cU, 0x34b0bcb5U, 0x391c0cb3U, 0x4ed8aa4aU, 0x5b9cca4fU, 0x682e6ff3U,
    0x748f82eeU, 0x78a5636fU, 0x84c87814U, 0x8cc70208U, 0x90befffaU, 0xa4506cebU, 0xbef9a3f7U,
    0xc67178f2U};

constexpr std::uint32_t Rotr32(std::uint32_t x, unsigned n) noexcept {
  return (x >> n) | (x << (32U - n));
}

void Sha256Block(std::array<std::uint32_t, 8>& h, const std::uint8_t block[64]) noexcept {
  std::uint32_t w[64];
  for (int i = 0; i < 16; ++i) {
    w[i] = (static_cast<std::uint32_t>(block[i * 4]) << 24U) |
           (static_cast<std::uint32_t>(block[i * 4 + 1]) << 16U) |
           (static_cast<std::uint32_t>(block[i * 4 + 2]) << 8U) |
           static_cast<std::uint32_t>(block[i * 4 + 3]);
  }
  for (int i = 16; i < 64; ++i) {
    const std::uint32_t s0 = Rotr32(w[i - 15], 7U) ^ Rotr32(w[i - 15], 18U) ^ (w[i - 15] >> 3U);
    const std::uint32_t s1 = Rotr32(w[i - 2], 17U) ^ Rotr32(w[i - 2], 19U) ^ (w[i - 2] >> 10U);
    w[i] = w[i - 16] + s0 + w[i - 7] + s1;
  }
  std::uint32_t a = h[0], b = h[1], c = h[2], d = h[3];
  std::uint32_t e = h[4], f = h[5], g = h[6], hh = h[7];
  for (int i = 0; i < 64; ++i) {
    const std::uint32_t s1 = Rotr32(e, 6U) ^ Rotr32(e, 11U) ^ Rotr32(e, 25U);
    const std::uint32_t ch = (e & f) ^ ((~e) & g);
    const std::uint32_t t1 = hh + s1 + ch + kSha256K[static_cast<std::size_t>(i)] + w[i];
    const std::uint32_t s0 = Rotr32(a, 2U) ^ Rotr32(a, 13U) ^ Rotr32(a, 22U);
    const std::uint32_t maj = (a & b) ^ (a & c) ^ (b & c);
    const std::uint32_t t2 = s0 + maj;
    hh = g;
    g = f;
    f = e;
    e = d + t1;
    d = c;
    c = b;
    b = a;
    a = t1 + t2;
  }
  h[0] += a;
  h[1] += b;
  h[2] += c;
  h[3] += d;
  h[4] += e;
  h[5] += f;
  h[6] += g;
  h[7] += hh;
}

bool EnsureDirRecursive(const std::string& dir, std::string& err) {
  if (dir.empty()) {
    err = "empty directory path";
    return false;
  }
  struct stat st {};
  if (::stat(dir.c_str(), &st) == 0 && S_ISDIR(st.st_mode)) {
    return true;
  }
  std::string cur;
  for (std::size_t i = 0; i < dir.size(); ++i) {
    cur.push_back(dir[i]);
    if ((dir[i] == '/' && i > 0U) || i + 1U == dir.size()) {
      if (::mkdir(cur.c_str(), 0755) != 0 && errno != EEXIST) {
        if (::stat(cur.c_str(), &st) != 0 || !S_ISDIR(st.st_mode)) {
          err = "mkdir(" + cur + ") failed: " + std::strerror(errno);
          return false;
        }
      }
    }
  }
  return true;
}

bool AtomicWriteBlob(const std::string& kind_dir,
                     const std::string& sha256,
                     std::string_view bytes,
                     std::string& err) {
  if (!EnsureDirRecursive(kind_dir, err)) {
    return false;
  }
  const std::string final_path = kind_dir + "/" + sha256;
  struct stat st {};
  if (::stat(final_path.c_str(), &st) == 0 && S_ISREG(st.st_mode)) {
    return true;
  }
  const std::uint64_t seq = g_tmp_seq.fetch_add(1U, std::memory_order_relaxed);
  const std::string tmp_path =
      final_path + ".tmp." + std::to_string(static_cast<long>(::getpid())) + "." +
      std::to_string(seq);
  const int fd = ::open(tmp_path.c_str(), O_WRONLY | O_CREAT | O_EXCL, 0644);
  if (fd < 0) {
    err = "open(" + tmp_path + ") failed: " + std::strerror(errno);
    return false;
  }
  std::size_t rem = bytes.size();
  const char* ptr = bytes.data();
  while (rem > 0U) {
    const ssize_t n = ::write(fd, ptr, rem);
    if (n < 0) {
      if (errno == EINTR) continue;
      err = "write(" + tmp_path + ") failed: " + std::strerror(errno);
      ::close(fd);
      ::unlink(tmp_path.c_str());
      return false;
    }
    ptr += n;
    rem -= static_cast<std::size_t>(n);
  }
  if (::fdatasync(fd) != 0) {
    err = "fdatasync(" + tmp_path + ") failed: " + std::strerror(errno);
    ::close(fd);
    ::unlink(tmp_path.c_str());
    return false;
  }
  if (::close(fd) != 0) {
    err = "close(" + tmp_path + ") failed: " + std::strerror(errno);
    ::unlink(tmp_path.c_str());
    return false;
  }
  if (::rename(tmp_path.c_str(), final_path.c_str()) != 0) {
    err = "rename(" + tmp_path + " -> " + final_path + ") failed: " + std::strerror(errno);
    ::unlink(tmp_path.c_str());
    return false;
  }
  const int dir_fd = ::open(kind_dir.c_str(), O_RDONLY | O_DIRECTORY);
  if (dir_fd >= 0) {
    (void)::fsync(dir_fd);
    ::close(dir_fd);
  }
  return true;
}

bool ExecSql(sqlite3* db, const char* sql, std::string& err) {
  char* errmsg = nullptr;
  const int rc = ::sqlite3_exec(db, sql, nullptr, nullptr, &errmsg);
  if (rc != SQLITE_OK) {
    err = errmsg ? std::string(errmsg) : std::string(::sqlite3_errmsg(db));
    if (errmsg) ::sqlite3_free(errmsg);
    return false;
  }
  return true;
}

double ComputeTownsendGain(double box_temp_c,
                           double box_p_gauge_kpa,
                           double ambient_baro_kpa,
                           double mean_mesh_v) noexcept {
  constexpr double kAlphaVoltagePerV = 0.022;
  constexpr double kAlphaDensity = 6.5;
  const double t_k = std::max(200.0, box_temp_c + 273.15);
  const double t_ref_k = 298.15;
  const double p_abs = std::max(50.0, ambient_baro_kpa + box_p_gauge_kpa);
  const double rho_ratio = (p_abs / 101.325) * (t_ref_k / t_k);
  const double ln_g = kAlphaVoltagePerV * (mean_mesh_v - 880.0) - kAlphaDensity * (rho_ratio - 1.0);
  return std::clamp(std::exp(std::clamp(ln_g, -3.0, 3.0)), 0.05, 20.0);
}

}  // namespace

std::string ConditionsBridge::ComputeSha256Hex(std::string_view data) {
  std::array<std::uint32_t, 8> h = {
      0x6a09e667U, 0xbb67ae85U, 0x3c6ef372U, 0xa54ff53aU,
      0x510e527fU, 0x9b05688cU, 0x1f83d9abU, 0x5be0cd19U};

  const auto* bytes = reinterpret_cast<const std::uint8_t*>(data.data());
  const std::size_t len = data.size();
  std::size_t offset = 0;
  while (offset + 64U <= len) {
    Sha256Block(h, bytes + offset);
    offset += 64U;
  }

  std::uint8_t tail[128]{};
  const std::size_t rem = len - offset;
  if (rem > 0U) {
    std::memcpy(tail, bytes + offset, rem);
  }
  tail[rem] = 0x80U;
  const std::size_t total_blocks = (rem >= 56U) ? 2U : 1U;
  const std::uint64_t bit_len = static_cast<std::uint64_t>(len) * 8ULL;
  for (int i = 0; i < 8; ++i) {
    tail[total_blocks * 64U - 1U - static_cast<std::size_t>(i)] =
        static_cast<std::uint8_t>((bit_len >> (i * 8)) & 0xFFU);
  }
  Sha256Block(h, tail);
  if (total_blocks == 2U) {
    Sha256Block(h, tail + 64U);
  }

  std::ostringstream oss;
  oss << std::hex << std::setfill('0');
  for (std::uint32_t word : h) {
    oss << std::setw(8) << word;
  }
  return oss.str();
}

struct ConditionsBridge::Impl {
  mutable std::mutex mu;
  ConditionsBridgeDeadbands deadbands;
  std::string store_dir{};
  std::string blobs_dir{};
  sqlite3* db{nullptr};

  bool has_last_gas_gain{false};
  GasGainBridgeSample last_gas_gain{};
  double last_mean_mesh_v{0.0};

  bool has_last_attitude{false};
  AttitudeInput last_attitude{};
  bool has_ema_attitude{false};
  double ema_roll_deg{0.0};
  double ema_pitch_deg{0.0};
  double ema_yaw_deg{0.0};
  std::int64_t last_attitude_emit_utc_ns{0};

  bool has_last_extrinsics{false};
  SynthesizedExtrinsics last_extrinsics{};

  std::uint64_t gas_gain_written{0};
  std::uint64_t attitude_written{0};
  std::uint64_t extrinsics_written{0};
  std::uint64_t context_written{0};

  explicit Impl(ConditionsBridgeDeadbands db_cfg) : deadbands(db_cfg) {}

  bool PutBlobAndIovLocked(const std::string& kind,
                           const std::string& payload_format,
                           const std::string& bytes,
                           const std::string& meta_json,
                           const std::string& subsystem,
                           const std::string& tag,
                           std::int64_t valid_from_ns,
                           std::optional<std::int64_t> valid_to_ns,
                           const std::string& run_id,
                           const std::string& campaign_id,
                           std::int32_t revision,
                           const std::string& origin_tier,
                           std::string& sha256_out,
                           std::string& err) {
    if (db == nullptr) {
      err = "ConditionsBridge is not open";
      return false;
    }
    sha256_out = ComputeSha256Hex(bytes);
    constexpr std::size_t kInlineBlobLimitBytes = 4U * 1024U * 1024U;
    const bool store_inline = (bytes.size() <= kInlineBlobLimitBytes);
    if (!store_inline) {
      if (!AtomicWriteBlob(blobs_dir + "/" + kind, sha256_out, bytes, err)) {
        return false;
      }
    }
    const std::int64_t now_ns = NowUtcNs();
    const std::int64_t vfrom = (valid_from_ns > 0) ? valid_from_ns : now_ns;

    if (!ExecSql(db, "BEGIN IMMEDIATE TRANSACTION;", err)) {
      return false;
    }

    sqlite3_stmt* bstmt = nullptr;
    const char* bsql =
        "INSERT OR IGNORE INTO conditions_blobs "
        "(sha256, kind, payload_format, byte_size, meta_json, created_utc_ns, payload_blob) "
        "VALUES (?, ?, ?, ?, ?, ?, ?);";
    if (::sqlite3_prepare_v2(db, bsql, -1, &bstmt, nullptr) != SQLITE_OK) {
      err = ::sqlite3_errmsg(db);
      std::string dummy;
      (void)ExecSql(db, "ROLLBACK;", dummy);
      return false;
    }
    ::sqlite3_bind_text(bstmt, 1, sha256_out.c_str(), -1, SQLITE_TRANSIENT);
    ::sqlite3_bind_text(bstmt, 2, kind.c_str(), -1, SQLITE_TRANSIENT);
    ::sqlite3_bind_text(bstmt, 3, payload_format.c_str(), -1, SQLITE_TRANSIENT);
    ::sqlite3_bind_int64(bstmt, 4, static_cast<sqlite3_int64>(bytes.size()));
    ::sqlite3_bind_text(bstmt, 5, meta_json.c_str(), -1, SQLITE_TRANSIENT);
    ::sqlite3_bind_int64(bstmt, 6, static_cast<sqlite3_int64>(now_ns));
    if (store_inline) {
      ::sqlite3_bind_blob(bstmt, 7, bytes.data(), static_cast<int>(bytes.size()), SQLITE_TRANSIENT);
    } else {
      ::sqlite3_bind_null(bstmt, 7);
    }
    const int brc = ::sqlite3_step(bstmt);
    ::sqlite3_finalize(bstmt);
    if (brc != SQLITE_DONE) {
      err = ::sqlite3_errmsg(db);
      std::string dummy;
      (void)ExecSql(db, "ROLLBACK;", dummy);
      return false;
    }

    // ADR-018 P1-2 / P1-3: conditions_iov is strictly append-only (no UPDATE on existing rows).
    // Open-ended causal IOVs must have monotonically non-decreasing valid_from_ns per
    // (subsystem, tag, revision); readers derive effective validity from the next row.
    if (!valid_to_ns.has_value()) {
      sqlite3_stmt* mstmt = nullptr;
      const char* msql =
          "SELECT MAX(valid_from_ns) FROM conditions_iov "
          "WHERE subsystem = ? AND tag = ? AND revision = ? AND valid_to_ns IS NULL;";
      if (::sqlite3_prepare_v2(db, msql, -1, &mstmt, nullptr) != SQLITE_OK) {
        err = ::sqlite3_errmsg(db);
        std::string dummy;
        (void)ExecSql(db, "ROLLBACK;", dummy);
        return false;
      }
      ::sqlite3_bind_text(mstmt, 1, subsystem.c_str(), -1, SQLITE_TRANSIENT);
      ::sqlite3_bind_text(mstmt, 2, tag.c_str(), -1, SQLITE_TRANSIENT);
      ::sqlite3_bind_int(mstmt, 3, revision);
      bool has_prev = false;
      std::int64_t prev_max = 0;
      if (::sqlite3_step(mstmt) == SQLITE_ROW && ::sqlite3_column_type(mstmt, 0) != SQLITE_NULL) {
        has_prev = true;
        prev_max = static_cast<std::int64_t>(::sqlite3_column_int64(mstmt, 0));
      }
      ::sqlite3_finalize(mstmt);
      if (has_prev && vfrom < prev_max) {
        err = "non-monotonic valid_from_ns for open-ended IOV (" + subsystem + "/" + tag +
              " rev=" + std::to_string(revision) + "): " + std::to_string(vfrom) + " < " +
              std::to_string(prev_max);
        std::string dummy;
        (void)ExecSql(db, "ROLLBACK;", dummy);
        return false;
      }
    }

    sqlite3_stmt* istmt = nullptr;
    const char* isql =
        "INSERT INTO conditions_iov "
        "(subsystem, tag, valid_from_ns, valid_to_ns, blob_sha256, run_id, campaign_id, "
        " revision, origin_tier) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);";
    if (::sqlite3_prepare_v2(db, isql, -1, &istmt, nullptr) != SQLITE_OK) {
      err = ::sqlite3_errmsg(db);
      std::string dummy;
      (void)ExecSql(db, "ROLLBACK;", dummy);
      return false;
    }
    ::sqlite3_bind_text(istmt, 1, subsystem.c_str(), -1, SQLITE_TRANSIENT);
    ::sqlite3_bind_text(istmt, 2, tag.c_str(), -1, SQLITE_TRANSIENT);
    ::sqlite3_bind_int64(istmt, 3, static_cast<sqlite3_int64>(vfrom));
    if (valid_to_ns.has_value() && *valid_to_ns > 0) {
      ::sqlite3_bind_int64(istmt, 4, static_cast<sqlite3_int64>(*valid_to_ns));
    } else {
      ::sqlite3_bind_null(istmt, 4);
    }
    ::sqlite3_bind_text(istmt, 5, sha256_out.c_str(), -1, SQLITE_TRANSIENT);
    ::sqlite3_bind_text(istmt, 6, run_id.c_str(), -1, SQLITE_TRANSIENT);
    ::sqlite3_bind_text(istmt, 7, campaign_id.c_str(), -1, SQLITE_TRANSIENT);
    ::sqlite3_bind_int(istmt, 8, revision);
    ::sqlite3_bind_text(istmt, 9, origin_tier.c_str(), -1, SQLITE_TRANSIENT);
    const int irc = ::sqlite3_step(istmt);
    ::sqlite3_finalize(istmt);
    if (irc != SQLITE_DONE) {
      err = ::sqlite3_errmsg(db);
      std::string dummy;
      (void)ExecSql(db, "ROLLBACK;", dummy);
      return false;
    }

    if (!ExecSql(db, "COMMIT;", err)) {
      std::string dummy;
      (void)ExecSql(db, "ROLLBACK;", dummy);
      return false;
    }
    return true;
  }
};

ConditionsBridge::ConditionsBridge(ConditionsBridgeDeadbands deadbands)
    : impl_(std::make_unique<Impl>(deadbands)) {}

ConditionsBridge::~ConditionsBridge() { Close(); }

bool ConditionsBridge::Open(const std::string& store_dir, std::string& error_out) {
  error_out.clear();
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->db != nullptr) {
    ::sqlite3_close(impl_->db);
    impl_->db = nullptr;
  }
  const std::string blobs = store_dir + "/blobs";
  if (!EnsureDirRecursive(blobs, error_out)) {
    return false;
  }
  const std::string db_path = store_dir + "/conditions.db";
  sqlite3* raw = nullptr;
  if (::sqlite3_open_v2(db_path.c_str(), &raw, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE,
                        nullptr) != SQLITE_OK) {
    error_out = raw ? std::string(::sqlite3_errmsg(raw)) : "sqlite3_open_v2 failed";
    if (raw) ::sqlite3_close(raw);
    return false;
  }
  ::sqlite3_busy_timeout(raw, 5000);
  if (!ExecSql(raw,
               "PRAGMA journal_mode=WAL;"
               "PRAGMA synchronous=FULL;"
               "PRAGMA foreign_keys=ON;"
               "PRAGMA wal_autocheckpoint=1000;",
               error_out)) {
    ::sqlite3_close(raw);
    return false;
  }
  const char* ddl = R"sql(
    CREATE TABLE IF NOT EXISTS conditions_blobs (
      sha256 TEXT PRIMARY KEY,
      kind TEXT NOT NULL,
      payload_format TEXT NOT NULL,
      byte_size INTEGER NOT NULL,
      meta_json TEXT NOT NULL,
      created_utc_ns INTEGER NOT NULL,
      payload_blob BLOB
    );
    CREATE TABLE IF NOT EXISTS conditions_iov (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      subsystem TEXT NOT NULL,
      tag TEXT NOT NULL,
      valid_from_ns INTEGER NOT NULL,
      valid_to_ns INTEGER,
      blob_sha256 TEXT NOT NULL REFERENCES conditions_blobs(sha256),
      run_id TEXT NOT NULL DEFAULT '',
      campaign_id TEXT NOT NULL DEFAULT '',
      revision INTEGER NOT NULL DEFAULT 1,
      origin_tier TEXT NOT NULL DEFAULT 'online_causal'
    );
    CREATE INDEX IF NOT EXISTS idx_conditions_iov_lookup_v2
      ON conditions_iov(subsystem, tag, revision DESC, valid_from_ns DESC, id DESC);
    CREATE TRIGGER IF NOT EXISTS trg_conditions_iov_no_update
      BEFORE UPDATE ON conditions_iov
      BEGIN
        SELECT RAISE(ABORT, 'conditions_iov is append-only');
      END;
    CREATE TRIGGER IF NOT EXISTS trg_conditions_iov_no_delete
      BEFORE DELETE ON conditions_iov
      BEGIN
        SELECT RAISE(ABORT, 'conditions_iov is append-only');
      END;
  )sql";
  if (!ExecSql(raw, ddl, error_out)) {
    ::sqlite3_close(raw);
    return false;
  }
  {
    sqlite3_stmt* cstmt = nullptr;
    bool has_payload_blob = false;
    if (::sqlite3_prepare_v2(raw, "PRAGMA table_info(conditions_blobs);", -1, &cstmt, nullptr) ==
        SQLITE_OK) {
      while (::sqlite3_step(cstmt) == SQLITE_ROW) {
        const auto* col_name = reinterpret_cast<const char*>(::sqlite3_column_text(cstmt, 1));
        if (col_name != nullptr && std::string_view(col_name) == "payload_blob") {
          has_payload_blob = true;
          break;
        }
      }
      ::sqlite3_finalize(cstmt);
    }
    if (!has_payload_blob) {
      (void)ExecSql(raw, "ALTER TABLE conditions_blobs ADD COLUMN payload_blob BLOB;", error_out);
    }
  }
  impl_->store_dir = store_dir;
  impl_->blobs_dir = blobs;
  impl_->db = raw;
  return true;
}

void ConditionsBridge::Close() {
  if (!impl_) return;
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->db != nullptr) {
    ::sqlite3_close(impl_->db);
    impl_->db = nullptr;
  }
}

bool ConditionsBridge::IsOpen() const noexcept {
  if (!impl_) return false;
  std::lock_guard<std::mutex> lk(impl_->mu);
  return impl_->db != nullptr;
}

bool ConditionsBridge::MaybeRecordGasGainEnv(const GasGainBridgeSample& sample,
                                             const std::string& campaign_id,
                                             const std::string& run_id,
                                             bool& emitted_out,
                                             std::string& sha256_out,
                                             std::string& error_out) {
  emitted_out = false;
  sha256_out.clear();
  error_out.clear();

  double mean_mesh_v = 880.0;
  if (!sample.mesh_voltages_v.empty()) {
    double s = 0.0;
    for (double v : sample.mesh_voltages_v) s += v;
    mean_mesh_v = s / static_cast<double>(sample.mesh_voltages_v.size());
  }

  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->has_last_gas_gain) {
    const double dt = std::fabs(sample.box_temperature_c - impl_->last_gas_gain.box_temperature_c);
    const double dp =
        std::fabs(sample.box_pressure_gauge_kpa - impl_->last_gas_gain.box_pressure_gauge_kpa);
    const double dv = std::fabs(mean_mesh_v - impl_->last_mean_mesh_v);
    if (dt < impl_->deadbands.temperature_c && dp < impl_->deadbands.pressure_kpa &&
        dv < impl_->deadbands.mesh_voltage_v) {
      return true;
    }
  }

  const double gain_scale = ComputeTownsendGain(
      sample.box_temperature_c, sample.box_pressure_gauge_kpa, sample.ambient_baro_kpa, mean_mesh_v);
  Json mesh_arr = Json::array();
  if (sample.mesh_voltages_v.empty()) {
    mesh_arr.push_back(mean_mesh_v);
  } else {
    for (double v : sample.mesh_voltages_v) mesh_arr.push_back(v);
  }
  const Json payload = {
      {"schema_version", 1},
      {"observed_utc_ns", sample.observed_utc_ns},
      {"box_temperature_c", sample.box_temperature_c},
      {"box_humidity_rh", sample.box_humidity_rh},
      {"box_pressure_gauge_kpa", sample.box_pressure_gauge_kpa},
      {"ambient_baro_kpa", sample.ambient_baro_kpa},
      {"mesh_voltages_v", std::move(mesh_arr)},
      {"drift_voltage_v", sample.drift_voltage_v},
      {"gain_scale_factor", gain_scale},
  };
  const std::string bytes = payload.dump();
  const std::string meta = Json{{"schema", "gas_gain_env.v1"}, {"campaign_id", campaign_id}}.dump();

  if (!impl_->PutBlobAndIovLocked("gas_gain_env", "json.v1", bytes, meta, "gas_gain_env", "default",
                                  sample.observed_utc_ns, std::nullopt, run_id, campaign_id, 1,
                                  "online_causal", sha256_out, error_out)) {
    return false;
  }
  impl_->has_last_gas_gain = true;
  impl_->last_gas_gain = sample;
  impl_->last_mean_mesh_v = mean_mesh_v;
  ++impl_->gas_gain_written;
  emitted_out = true;
  return true;
}

bool ConditionsBridge::MaybeRecordDetectorAttitude(const AttitudeInput& attitude,
                                                   const std::string& campaign_id,
                                                   const std::string& run_id,
                                                   bool& emitted_out,
                                                   std::string& sha256_out,
                                                   std::string& error_out) {
  emitted_out = false;
  sha256_out.clear();
  error_out.clear();

  std::lock_guard<std::mutex> lk(impl_->mu);
  const double alpha = std::clamp(impl_->deadbands.attitude_ema_alpha, 0.01, 1.0);
  if (!impl_->has_ema_attitude) {
    impl_->ema_roll_deg = attitude.roll_deg;
    impl_->ema_pitch_deg = attitude.pitch_deg;
    impl_->ema_yaw_deg = attitude.yaw_deg;
    impl_->has_ema_attitude = true;
  } else {
    impl_->ema_roll_deg = (1.0 - alpha) * impl_->ema_roll_deg + alpha * attitude.roll_deg;
    impl_->ema_pitch_deg = (1.0 - alpha) * impl_->ema_pitch_deg + alpha * attitude.pitch_deg;
    impl_->ema_yaw_deg = (1.0 - alpha) * impl_->ema_yaw_deg + alpha * attitude.yaw_deg;
  }

  if (impl_->has_last_attitude) {
    const double dr = std::fabs(impl_->ema_roll_deg - impl_->last_attitude.roll_deg);
    const double dp = std::fabs(impl_->ema_pitch_deg - impl_->last_attitude.pitch_deg);
    const double dy = std::fabs(impl_->ema_yaw_deg - impl_->last_attitude.yaw_deg);
    const double max_delta = std::max(dr, std::max(dp, dy));
    const double dt_s =
        (attitude.observed_utc_ns > impl_->last_attitude_emit_utc_ns)
            ? static_cast<double>(attitude.observed_utc_ns - impl_->last_attitude_emit_utc_ns) / 1e9
            : 0.0;
    const bool heartbeat_due =
        (impl_->deadbands.attitude_heartbeat_s > 0.0) &&
        (dt_s >= impl_->deadbands.attitude_heartbeat_s);
    const bool large_step = (max_delta >= impl_->deadbands.attitude_step_bypass_deg);
    const bool under_deadband = (max_delta < impl_->deadbands.attitude_deg);
    const bool in_cooldown = (dt_s < impl_->deadbands.attitude_min_emit_interval_s);
    if (attitude.tilt_shifted == impl_->last_attitude.tilt_shifted && !heartbeat_due &&
        !large_step && (under_deadband || in_cooldown)) {
      return true;
    }
  }

  AttitudeInput smoothed = attitude;
  smoothed.roll_deg = impl_->ema_roll_deg;
  smoothed.pitch_deg = impl_->ema_pitch_deg;
  smoothed.yaw_deg = impl_->ema_yaw_deg;

  const Json payload = {
      {"observed_utc_ns", smoothed.observed_utc_ns},
      {"roll_deg", smoothed.roll_deg},
      {"pitch_deg", smoothed.pitch_deg},
      {"yaw_deg", smoothed.yaw_deg},
      {"tare_locked", smoothed.tare_locked},
      {"tilt_shifted", smoothed.tilt_shifted},
  };
  const std::string bytes = payload.dump();
  const std::string meta =
      Json{{"schema", "detector_attitude.v1"}, {"campaign_id", campaign_id}}.dump();

  if (!impl_->PutBlobAndIovLocked("detector_attitude", "json.v1", bytes, meta, "detector_attitude",
                                  "default", smoothed.observed_utc_ns, std::nullopt, run_id,
                                  campaign_id, 1, "online_causal", sha256_out, error_out)) {
    return false;
  }
  impl_->has_last_attitude = true;
  impl_->last_attitude = smoothed;
  impl_->last_attitude_emit_utc_ns = smoothed.observed_utc_ns;
  ++impl_->attitude_written;
  emitted_out = true;
  return true;
}

bool ConditionsBridge::MaybeRecordStationExtrinsics(const SynthesizedExtrinsics& ext,
                                                    const std::string& campaign_id,
                                                    const std::string& run_id,
                                                    bool force_write,
                                                    bool& emitted_out,
                                                    std::string& sha256_out,
                                                    std::string& error_out) {
  emitted_out = false;
  sha256_out.clear();
  error_out.clear();

  std::lock_guard<std::mutex> lk(impl_->mu);
  if (!force_write && ext.revision == 1 && impl_->has_last_extrinsics) {
    const double dx = ext.x_m - impl_->last_extrinsics.x_m;
    const double dy = ext.y_m - impl_->last_extrinsics.y_m;
    const double dz = ext.z_m - impl_->last_extrinsics.z_m;
    const double dist = std::sqrt(dx * dx + dy * dy + dz * dz);
    const double droll = std::fabs(ext.roll_deg - impl_->last_extrinsics.roll_deg);
    const double dpitch = std::fabs(ext.pitch_deg - impl_->last_extrinsics.pitch_deg);
    const double dyaw = std::fabs(ext.yaw_deg - impl_->last_extrinsics.yaw_deg);
    const bool same_ring =
        (ext.has_ring_no == impl_->last_extrinsics.has_ring_no) &&
        (!ext.has_ring_no || ext.ring_no == impl_->last_extrinsics.ring_no);
    if (same_ring && dist < impl_->deadbands.position_m && droll < impl_->deadbands.attitude_deg &&
        dpitch < impl_->deadbands.attitude_deg && dyaw < impl_->deadbands.attitude_deg) {
      return true;
    }
  }

  const std::string bytes = ExtrinsicsSynthesizer::ToJson(ext);
  const std::string meta = Json{{"schema", "station_extrinsics.v1"},
                                {"revision", ext.revision},
                                {"position_source", ext.position_source}}
                               .dump();
  std::optional<std::int64_t> vto;
  if (ext.valid_to_utc_ns > 0) {
    vto = ext.valid_to_utc_ns;
  }
  const std::string tier = (ext.revision > 1) ? "official_log" : "online_causal";
  if (!impl_->PutBlobAndIovLocked("station_extrinsics", "json.v1", bytes, meta,
                                  "station_extrinsics", "default", ext.valid_from_utc_ns, vto,
                                  run_id, campaign_id, ext.revision, tier, sha256_out, error_out)) {
    return false;
  }
  if (ext.revision == 1) {
    impl_->has_last_extrinsics = true;
    impl_->last_extrinsics = ext;
  }
  ++impl_->extrinsics_written;
  emitted_out = true;
  return true;
}

bool ConditionsBridge::RecordContextInterval(const ContextIntervalBridgeRecord& rec,
                                             const std::string& run_id,
                                             std::string& sha256_out,
                                             std::string& error_out) {
  sha256_out.clear();
  error_out.clear();

  Json payload = {
      {"campaign_id", rec.campaign_id},
      {"revision", rec.revision},
      {"noise_level", rec.noise_level},
      {"motion_state", rec.motion_state},
      {"regime_label", rec.regime_label},
      {"confidence", rec.confidence},
      {"origin_tier", rec.origin_tier},
      {"start_utc_ns", rec.start_utc_ns},
  };
  std::optional<std::int64_t> vto;
  if (rec.end_utc_ns > 0) {
    payload["end_utc_ns"] = rec.end_utc_ns;
    vto = rec.end_utc_ns;
  }
  const std::string bytes = payload.dump();
  const std::string meta =
      Json{{"schema", "context_interval.v1"}, {"revision", rec.revision}}.dump();

  std::lock_guard<std::mutex> lk(impl_->mu);
  if (!impl_->PutBlobAndIovLocked("context_interval", "json.v1", bytes, meta, "context_interval",
                                  "default", rec.start_utc_ns, vto, run_id, rec.campaign_id,
                                  rec.revision, rec.origin_tier, sha256_out, error_out)) {
    return false;
  }
  ++impl_->context_written;
  return true;
}

bool ConditionsBridge::RecordThresholdEpoch(const ThresholdEpochRecord& rec,
                                            const std::string& run_id,
                                            std::string& sha256_out,
                                            std::string& error_out) {
  sha256_out.clear();
  error_out.clear();

  const std::int64_t ts_ns = (rec.observed_utc_ns > 0) ? rec.observed_utc_ns : NowUtcNs();
  const std::string tag = rec.campaign_id.empty() ? std::string("default") : rec.campaign_id;
  const Json payload = {
      {"schema_version", 1},
      {"campaign_id", rec.campaign_id},
      {"threshold_epoch_id", rec.threshold_epoch_id},
      {"hardware_threshold_policy", rec.hardware_threshold_policy},
      {"active_threshold_file", rec.active_threshold_file},
      {"active_threshold_sha256", rec.active_threshold_sha256},
      {"lkg_threshold_file", rec.lkg_threshold_file},
      {"lkg_threshold_sha256", rec.lkg_threshold_sha256},
      {"last_baseline_run_id", rec.last_baseline_run_id},
      {"last_baseline_sha256", rec.last_baseline_sha256},
      {"has_baseline_stats", rec.has_baseline_stats},
      {"median_mean_adc", rec.median_mean_adc},
      {"median_sigma_adc", rec.median_sigma_adc},
      {"observed_utc_ns", ts_ns},
  };
  const std::string bytes = payload.dump();
  const std::string meta = Json{{"schema", "trigger_threshold_epoch.v1"},
                                {"campaign_id", rec.campaign_id},
                                {"threshold_epoch_id", rec.threshold_epoch_id}}
                               .dump();

  std::lock_guard<std::mutex> lk(impl_->mu);
  return impl_->PutBlobAndIovLocked("trigger_threshold_epoch", "json.v1", bytes, meta,
                                    "trigger_threshold_epoch", tag, ts_ns, std::nullopt, run_id,
                                    rec.campaign_id, 1, "online_causal", sha256_out, error_out);
}

bool ConditionsBridge::LoadLatestThresholdEpoch(const std::string& campaign_id,
                                                std::optional<ThresholdEpochRecord>& out,
                                                std::string& error_out) const {
  out.reset();
  error_out.clear();

  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->db == nullptr) {
    error_out = "ConditionsBridge is not open";
    return false;
  }

  auto query_epoch_for_tag = [&](const std::string& qtag,
                                 std::string& sha_out,
                                 bool& inline_out,
                                 std::string& bytes_out) -> bool {
    sqlite3_stmt* stmt = nullptr;
    const char* sql =
        "SELECT i.blob_sha256, b.payload_blob "
        "FROM conditions_iov i "
        "JOIN conditions_blobs b ON b.sha256 = i.blob_sha256 "
        "WHERE i.subsystem = 'trigger_threshold_epoch' AND i.tag = ? "
        "ORDER BY i.revision DESC, i.valid_from_ns DESC, i.id DESC LIMIT 1;";
    if (::sqlite3_prepare_v2(impl_->db, sql, -1, &stmt, nullptr) != SQLITE_OK) {
      error_out = ::sqlite3_errmsg(impl_->db);
      return false;
    }
    ::sqlite3_bind_text(stmt, 1, qtag.c_str(), -1, SQLITE_TRANSIENT);
    if (::sqlite3_step(stmt) == SQLITE_ROW) {
      const unsigned char* txt = ::sqlite3_column_text(stmt, 0);
      if (txt != nullptr) {
        sha_out = reinterpret_cast<const char*>(txt);
      }
      if (::sqlite3_column_type(stmt, 1) != SQLITE_NULL) {
        const void* raw_blob = ::sqlite3_column_blob(stmt, 1);
        const int raw_bytes = ::sqlite3_column_bytes(stmt, 1);
        inline_out = true;
        if (raw_blob != nullptr && raw_bytes > 0) {
          bytes_out.assign(static_cast<const char*>(raw_blob), static_cast<std::size_t>(raw_bytes));
        }
      }
    }
    ::sqlite3_finalize(stmt);
    return true;
  };

  const std::string tag = campaign_id.empty() ? std::string("default") : campaign_id;
  std::string sha256;
  bool has_inline_blob = false;
  std::string bytes;
  if (!query_epoch_for_tag(tag, sha256, has_inline_blob, bytes)) {
    return false;
  }
  if (sha256.empty() && tag != "default-campaign") {
    if (!query_epoch_for_tag("default-campaign", sha256, has_inline_blob, bytes)) {
      return false;
    }
  }
  if (sha256.empty()) {
    return true;
  }

  if (!has_inline_blob) {
    const std::string blob_path = impl_->blobs_dir + "/trigger_threshold_epoch/" + sha256;
    std::ifstream ifs(blob_path, std::ios::binary);
    if (!ifs.is_open()) {
      error_out = "failed to open trigger_threshold_epoch blob: " + blob_path;
      return false;
    }
    std::ostringstream oss;
    oss << ifs.rdbuf();
    bytes = oss.str();
  }
  if (ComputeSha256Hex(bytes) != sha256) {
    error_out = "corrupt trigger_threshold_epoch blob SHA-256: " + sha256;
    return false;
  }

  try {
    const Json j = Json::parse(bytes);
    ThresholdEpochRecord rec{};
    rec.campaign_id = j.value("campaign_id", std::string{});
    rec.threshold_epoch_id = j.value("threshold_epoch_id", std::uint64_t{0});
    rec.hardware_threshold_policy = j.value("hardware_threshold_policy", std::string{"frozen"});
    rec.active_threshold_file = j.value("active_threshold_file", std::string{});
    rec.active_threshold_sha256 = j.value("active_threshold_sha256", std::string{});
    rec.lkg_threshold_file = j.value("lkg_threshold_file", std::string{});
    rec.lkg_threshold_sha256 = j.value("lkg_threshold_sha256", std::string{});
    rec.last_baseline_run_id = j.value("last_baseline_run_id", std::string{});
    rec.last_baseline_sha256 = j.value("last_baseline_sha256", std::string{});
    rec.has_baseline_stats = j.value("has_baseline_stats", false);
    rec.median_mean_adc = j.value("median_mean_adc", 0.0);
    rec.median_sigma_adc = j.value("median_sigma_adc", 0.0);
    rec.observed_utc_ns = j.value("observed_utc_ns", std::int64_t{0});
    out = std::move(rec);
    return true;
  } catch (const std::exception& e) {
    error_out = std::string("failed to parse trigger_threshold_epoch blob: ") + e.what();
    return false;
  }
}

bool ConditionsBridge::LoadLatestDetectorAlignmentEpoch(std::uint64_t& epoch_id_out,
                                                        std::string& error_out) const {
  epoch_id_out = 1U;
  error_out.clear();

  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->db == nullptr) {
    error_out = "ConditionsBridge is not open";
    return false;
  }

  sqlite3_stmt* stmt = nullptr;
  const char* sql =
      "SELECT i.blob_sha256, b.payload_blob "
      "FROM conditions_iov i "
      "JOIN conditions_blobs b ON b.sha256 = i.blob_sha256 "
      "WHERE i.subsystem = 'detector_alignment' "
      "ORDER BY i.revision DESC, i.valid_from_ns DESC, i.id DESC LIMIT 1;";
  if (::sqlite3_prepare_v2(impl_->db, sql, -1, &stmt, nullptr) != SQLITE_OK) {
    error_out = ::sqlite3_errmsg(impl_->db);
    return false;
  }
  std::string sha256;
  bool has_inline_blob = false;
  std::string bytes;
  if (::sqlite3_step(stmt) == SQLITE_ROW) {
    const unsigned char* txt = ::sqlite3_column_text(stmt, 0);
    if (txt != nullptr) sha256 = reinterpret_cast<const char*>(txt);
    if (::sqlite3_column_type(stmt, 1) != SQLITE_NULL) {
      const void* raw_blob = ::sqlite3_column_blob(stmt, 1);
      const int raw_bytes = ::sqlite3_column_bytes(stmt, 1);
      has_inline_blob = true;
      if (raw_blob != nullptr && raw_bytes > 0) {
        bytes.assign(static_cast<const char*>(raw_blob), static_cast<std::size_t>(raw_bytes));
      }
    }
  }
  ::sqlite3_finalize(stmt);
  if (sha256.empty()) {
    return true;
  }
  if (!has_inline_blob) {
    const std::string blob_path = impl_->blobs_dir + "/detector_alignment/" + sha256;
    std::ifstream ifs(blob_path, std::ios::binary);
    if (ifs.is_open()) {
      std::ostringstream oss;
      oss << ifs.rdbuf();
      bytes = oss.str();
    }
  }
  if (!bytes.empty()) {
    try {
      const Json j = Json::parse(bytes);
      epoch_id_out = std::max<std::uint64_t>(1U, j.value("geometry_epoch_id", std::uint64_t{1U}));
    } catch (...) {
    }
  }
  return true;
}

bool ConditionsBridge::PromoteStagedCandidate(const std::string& subsystem,
                                              const std::string& candidate_tag,
                                              const std::string& candidate_blob_sha256,
                                              const std::string& campaign_id,
                                              const std::string& run_id,
                                              std::int64_t& promoted_iov_id_out,
                                              std::string& promoted_sha256_out,
                                              std::uint64_t& geometry_epoch_id_out,
                                              std::string& error_out) {
  promoted_iov_id_out = 0;
  promoted_sha256_out.clear();
  geometry_epoch_id_out = 0;
  error_out.clear();

  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->db == nullptr) {
    error_out = "ConditionsBridge is not open";
    return false;
  }
  const std::string eff_sub = subsystem.empty() ? std::string("detector_alignment") : subsystem;
  const std::string eff_tag = candidate_tag.empty() ? std::string("staged") : candidate_tag;

  std::string sha = candidate_blob_sha256;
  if (sha.empty()) {
    sqlite3_stmt* qstmt = nullptr;
    const char* qsql =
        "SELECT blob_sha256 FROM conditions_iov "
        "WHERE subsystem = ? AND tag = ? "
        "ORDER BY revision DESC, valid_from_ns DESC, id DESC LIMIT 1;";
    if (::sqlite3_prepare_v2(impl_->db, qsql, -1, &qstmt, nullptr) != SQLITE_OK) {
      error_out = ::sqlite3_errmsg(impl_->db);
      return false;
    }
    ::sqlite3_bind_text(qstmt, 1, eff_sub.c_str(), -1, SQLITE_TRANSIENT);
    ::sqlite3_bind_text(qstmt, 2, eff_tag.c_str(), -1, SQLITE_TRANSIENT);
    if (::sqlite3_step(qstmt) == SQLITE_ROW) {
      const unsigned char* txt = ::sqlite3_column_text(qstmt, 0);
      if (txt != nullptr) sha = reinterpret_cast<const char*>(txt);
    }
    ::sqlite3_finalize(qstmt);
  }
  if (sha.empty()) {
    error_out = "no staged candidate blob found for " + eff_sub + "/" + eff_tag;
    return false;
  }

  // Verify blob exists in conditions_blobs.
  {
    sqlite3_stmt* bstmt = nullptr;
    const char* bsql = "SELECT payload_blob FROM conditions_blobs WHERE sha256 = ? LIMIT 1;";
    if (::sqlite3_prepare_v2(impl_->db, bsql, -1, &bstmt, nullptr) != SQLITE_OK) {
      error_out = ::sqlite3_errmsg(impl_->db);
      return false;
    }
    ::sqlite3_bind_text(bstmt, 1, sha.c_str(), -1, SQLITE_TRANSIENT);
    const int brc = ::sqlite3_step(bstmt);
    if (brc != SQLITE_ROW) {
      ::sqlite3_finalize(bstmt);
      error_out = "candidate blob sha256 not found in conditions_blobs: " + sha;
      return false;
    }
    if (eff_sub == "detector_alignment" && ::sqlite3_column_type(bstmt, 0) != SQLITE_NULL) {
      const void* raw_blob = ::sqlite3_column_blob(bstmt, 0);
      const int raw_bytes = ::sqlite3_column_bytes(bstmt, 0);
      if (raw_blob != nullptr && raw_bytes > 0) {
        try {
          const Json j = Json::parse(std::string_view(static_cast<const char*>(raw_blob),
                                                      static_cast<std::size_t>(raw_bytes)));
          geometry_epoch_id_out = j.value("geometry_epoch_id", std::uint64_t{0});
        } catch (...) {
        }
      }
    }
    ::sqlite3_finalize(bstmt);
  }

  if (!ExecSql(impl_->db, "BEGIN IMMEDIATE;", error_out)) {
    return false;
  }
  const std::string active_tag =
      (eff_sub == "detector_alignment") ? std::string("internal") : std::string("default");
  std::int64_t vfrom = NowUtcNs();
  {
    sqlite3_stmt* mstmt = nullptr;
    const char* msql =
        "SELECT MAX(valid_from_ns) FROM conditions_iov "
        "WHERE subsystem = ? AND tag = ? AND revision = 1 AND valid_to_ns IS NULL;";
    if (::sqlite3_prepare_v2(impl_->db, msql, -1, &mstmt, nullptr) != SQLITE_OK) {
      error_out = ::sqlite3_errmsg(impl_->db);
      std::string dummy;
      (void)ExecSql(impl_->db, "ROLLBACK;", dummy);
      return false;
    }
    ::sqlite3_bind_text(mstmt, 1, eff_sub.c_str(), -1, SQLITE_TRANSIENT);
    ::sqlite3_bind_text(mstmt, 2, active_tag.c_str(), -1, SQLITE_TRANSIENT);
    if (::sqlite3_step(mstmt) == SQLITE_ROW && ::sqlite3_column_type(mstmt, 0) != SQLITE_NULL) {
      const std::int64_t prev_max = static_cast<std::int64_t>(::sqlite3_column_int64(mstmt, 0));
      if (vfrom <= prev_max) vfrom = prev_max + 1;
    }
    ::sqlite3_finalize(mstmt);
  }
  {
    sqlite3_stmt* istmt = nullptr;
    const char* isql =
        "INSERT INTO conditions_iov "
        "(subsystem, tag, valid_from_ns, valid_to_ns, blob_sha256, run_id, campaign_id, "
        " revision, origin_tier) VALUES (?, ?, ?, NULL, ?, ?, ?, 1, 'qc_signoff_promote');";
    if (::sqlite3_prepare_v2(impl_->db, isql, -1, &istmt, nullptr) != SQLITE_OK) {
      error_out = ::sqlite3_errmsg(impl_->db);
      std::string dummy;
      (void)ExecSql(impl_->db, "ROLLBACK;", dummy);
      return false;
    }
    ::sqlite3_bind_text(istmt, 1, eff_sub.c_str(), -1, SQLITE_TRANSIENT);
    ::sqlite3_bind_text(istmt, 2, active_tag.c_str(), -1, SQLITE_TRANSIENT);
    ::sqlite3_bind_int64(istmt, 3, static_cast<sqlite3_int64>(vfrom));
    ::sqlite3_bind_text(istmt, 4, sha.c_str(), -1, SQLITE_TRANSIENT);
    ::sqlite3_bind_text(istmt, 5, run_id.c_str(), -1, SQLITE_TRANSIENT);
    ::sqlite3_bind_text(istmt, 6, campaign_id.c_str(), -1, SQLITE_TRANSIENT);
    const int irc = ::sqlite3_step(istmt);
    ::sqlite3_finalize(istmt);
    if (irc != SQLITE_DONE) {
      error_out = ::sqlite3_errmsg(impl_->db);
      std::string dummy;
      (void)ExecSql(impl_->db, "ROLLBACK;", dummy);
      return false;
    }
    promoted_iov_id_out = static_cast<std::int64_t>(::sqlite3_last_insert_rowid(impl_->db));
  }
  if (!ExecSql(impl_->db, "COMMIT;", error_out)) {
    std::string dummy;
    (void)ExecSql(impl_->db, "ROLLBACK;", dummy);
    return false;
  }
  promoted_sha256_out = sha;
  return true;
}

std::uint64_t ConditionsBridge::gas_gain_iovs_written() const noexcept {
  std::lock_guard<std::mutex> lk(impl_->mu);
  return impl_->gas_gain_written;
}

std::uint64_t ConditionsBridge::attitude_iovs_written() const noexcept {
  std::lock_guard<std::mutex> lk(impl_->mu);
  return impl_->attitude_written;
}

std::uint64_t ConditionsBridge::extrinsics_iovs_written() const noexcept {
  std::lock_guard<std::mutex> lk(impl_->mu);
  return impl_->extrinsics_written;
}

std::uint64_t ConditionsBridge::context_iovs_written() const noexcept {
  std::lock_guard<std::mutex> lk(impl_->mu);
  return impl_->context_written;
}

}  // namespace muon::instrument
