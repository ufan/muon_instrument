#include "muon/instrument/conditions_bridge.hh"

#include <sqlite3.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "muon/conditions/v3/builtin_types.hh"
#include "muon/conditions/v3/document.hh"
#include "muon/conditions/v3/inspector_editor.hh"
#include "muon/conditions/v3/registry.hh"
#include "muon/conditions/v3/store.hh"
#include "muon/conditions/v3/stream_gate.hh"
#include "muon/conditions/v3/types.hh"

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
namespace fs = std::filesystem;
namespace v3 = muon::conditions::v3;

constexpr const char* kThresholdEpochPluginType = "station.threshold_epoch";
constexpr const char* kThresholdEpochSchemaId = "station.threshold_epoch.v1";

std::atomic<std::uint64_t> g_promo_seq{0};

bool ValidateCandidateBundlePayloads(const v3::SqliteConditionsStoreV3& bundle,
                                     std::string& error_out) {
  std::vector<v3::ConditionTypeTraits> reg_types;
  if (!bundle.ListRegisteredTypes(reg_types, error_out)) {
    return false;
  }
  std::set<std::pair<std::string, std::string>> validated;
  for (const auto& t : reg_types) {
    std::vector<v3::TimelineRecord> timelines;
    if (!bundle.ListTimelines(t.condition_type, timelines, error_out)) {
      return false;
    }
    if (timelines.empty()) continue;
    const auto codec = v3::ConditionTypeRegistry::Instance().FindCodec(t.condition_type);
    for (const auto& tl : timelines) {
      std::vector<v3::EffectiveWindow> wins;
      if (!bundle.ListWindowsInRange(t.condition_type, tl.timeline,
                                     std::numeric_limits<std::int64_t>::min() / 2,
                                     v3::kOpenEndedValidToNs, nullptr, wins, error_out)) {
        return false;
      }
      for (const auto& w : wins) {
        if (w.payload_sha256.empty()) continue;  // tombstone
        if (codec == nullptr) {
          error_out = "unregistered condition_type in bundle: '" + t.condition_type + "'";
          return false;
        }
        const std::string cal =
            w.calibration_json.empty() ? std::string("{}") : w.calibration_json;
        if (!validated.emplace(w.payload_sha256, cal).second) {
          continue;
        }
        v3::ConditionDocument doc;
        if (!bundle.LoadDocument(w.payload_sha256, cal, doc, error_out)) {
          return false;
        }
        if (doc.condition_type() != t.condition_type) {
          error_out = "bundle payload condition_type mismatch: window '" + t.condition_type +
                      "' vs document '" + doc.condition_type() + "'";
          return false;
        }
        if (!v3::ValidateDocumentAgainstEmbeddedSchema(doc, error_out)) {
          return false;
        }
        if (!codec->Validate(doc, error_out)) {
          return false;
        }
        v3::CompiledPayloadPtr compiled;
        if (!codec->Compile(doc, compiled, error_out)) {
          return false;
        }
      }
    }
  }
  return true;
}

std::int64_t NowUtcNs() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

std::int64_t NowMonoNs() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::steady_clock::now().time_since_epoch())
      .count();
}

std::string FormatUtcRfc3339(std::int64_t utc_ns) {
  const auto secs = static_cast<std::time_t>(utc_ns / 1000000000LL);
  std::tm tm_utc{};
  ::gmtime_r(&secs, &tm_utc);
  char buf[32]{};
  if (std::strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%SZ", &tm_utc) == 0U) {
    return "1970-01-01T00:00:00Z";
  }
  return std::string(buf);
}

std::array<double, 4> EulerZyxDegToQuatXyzw(double roll_deg,
                                            double pitch_deg,
                                            double yaw_deg) noexcept {
  constexpr double kDegToRad = 3.14159265358979323846 / 180.0;
  const double hr = 0.5 * roll_deg * kDegToRad;
  const double hp = 0.5 * pitch_deg * kDegToRad;
  const double hy = 0.5 * yaw_deg * kDegToRad;

  const double cr = std::cos(hr), sr = std::sin(hr);
  const double cp = std::cos(hp), sp = std::sin(hp);
  const double cy = std::cos(hy), sy = std::sin(hy);

  // Intrinsic ZYX == extrinsic XYZ
  const double qw = cr * cp * cy + sr * sp * sy;
  const double qx = sr * cp * cy - cr * sp * sy;
  const double qy = cr * sp * cy + sr * cp * sy;
  const double qz = cr * cp * sy - sr * sp * cy;
  const double norm = std::sqrt(qw * qw + qx * qx + qy * qy + qz * qz);
  if (norm <= 1e-12) {
    return {{0.0, 0.0, 0.0, 1.0}};
  }
  return {{qx / norm, qy / norm, qz / norm, qw / norm}};
}

std::string MakeTempUuid(const std::string& station_id) {
  std::string raw = station_id + ":" + std::to_string(NowUtcNs()) + ":" +
                    std::to_string(NowMonoNs());
  std::string hex;
  if (!v3::Sha256Hex(raw, hex) || hex.size() < 32) {
    return "00000000-0000-4000-8000-000000000001";
  }
  return hex.substr(0, 8) + "-" + hex.substr(8, 4) + "-4" + hex.substr(13, 3) + "-8" +
         hex.substr(17, 3) + "-" + hex.substr(20, 12);
}

bool ReadFileBytes(const std::string& path, std::string& out, std::string& error_out) {
  std::ifstream ifs(path, std::ios::binary);
  if (!ifs.is_open()) {
    error_out = "failed to open file: " + path;
    return false;
  }
  std::ostringstream oss;
  oss << ifs.rdbuf();
  out = oss.str();
  return true;
}

bool LoadAndValidateCondEcsvDoc(const std::string& path,
                                 std::string_view expected_condition_type,
                                 v3::ConditionDocument& doc_out,
                                 std::string& error_out) {
  error_out.clear();
  if (path.empty()) {
    error_out = std::string(expected_condition_type) +
                " condition file path must not be empty";
    return false;
  }
  if (!fs::exists(path)) {
    error_out = std::string(expected_condition_type) +
                " condition file does not exist: " + path;
    return false;
  }
  if (!v3::ParseCondEcsvFile(path, doc_out, error_out)) {
    return false;
  }
  if (doc_out.condition_type() != expected_condition_type) {
    error_out = "Expected condition_type '" + std::string(expected_condition_type) +
                "', got '" + doc_out.condition_type() + "' from " + path;
    return false;
  }
  const auto codec = v3::ConditionTypeRegistry::Instance().FindCodec(expected_condition_type);
  if (!codec) {
    error_out = "No v3 condition codec registered for type '" +
                std::string(expected_condition_type) + "'";
    return false;
  }
  if (!codec->Validate(doc_out, error_out)) {
    return false;
  }
  v3::CompiledPayloadPtr compiled;
  if (!codec->Compile(doc_out, compiled, error_out)) {
    return false;
  }
  return true;
}

bool HasZstdSuffix(std::string_view p) noexcept {
  return p.size() >= 4U && p.compare(p.size() - 4U, 4U, ".zst") == 0;
}

bool OpenBundleFromStagedFile(const std::string& path,
                              std::string& zstd_storage_out,
                              std::unique_ptr<v3::SqliteConditionsStoreV3>& bundle_out,
                              std::string& error_out) {
  error_out.clear();
  std::ifstream ifs(path, std::ios::binary);
  if (!ifs.is_open()) {
    error_out = "failed to open staged bundle '" + path + "'";
    return false;
  }
  std::array<unsigned char, 16> hdr{};
  ifs.read(reinterpret_cast<char*>(hdr.data()), static_cast<std::streamsize>(hdr.size()));
  const std::streamsize n = ifs.gcount();
  ifs.close();

  bool is_zstd = false;
  if (n >= 4) {
    const std::uint32_t magic =
        static_cast<std::uint32_t>(hdr[0]) |
        (static_cast<std::uint32_t>(hdr[1]) << 8U) |
        (static_cast<std::uint32_t>(hdr[2]) << 16U) |
        (static_cast<std::uint32_t>(hdr[3]) << 24U);
    if (magic == 0xFD2FB528U || (magic & 0xFFFFFFF0U) == 0x184D2A50U) {
      is_zstd = true;
    }
  }
  const bool is_sqlite =
      (n >= 16 && std::memcmp(hdr.data(), "SQLite format 3\0", 16U) == 0);

  if (is_zstd || (!is_sqlite && HasZstdSuffix(path))) {
    if (!ReadFileBytes(path, zstd_storage_out, error_out)) {
      return false;
    }
    return v3::SqliteConditionsStoreV3::OpenInMemoryFromZstd(
        zstd_storage_out, bundle_out, error_out);
  }
  if (is_sqlite) {
    return v3::SqliteConditionsStoreV3::OpenReadOnly(path, bundle_out, error_out, true);
  }
  error_out = "staged bundle '" + path +
              "' is neither Zstd-compressed nor a valid SQLite v3 database";
  return false;
}

std::string NormalizeConditionTypeName(const std::string& subsystem) {
  if (subsystem == "detector_alignment" || subsystem == "alignment") {
    return v3::PlanarAlignment::kTypeId;
  }
  if (subsystem == "layer_tuning_profile" || subsystem == "chamber_response") {
    return v3::PlanarChamberResponse::kTypeId;
  }
  if (subsystem == "channel_map") return v3::PlanarChannelMap::kTypeId;
  if (subsystem == "detector_geometry" || subsystem == "geometry") {
    return v3::PlanarGeometry::kTypeId;
  }
  if (subsystem == "pedestal") return v3::PlanarPedestal::kTypeId;
  if (subsystem == "trigger_threshold") return v3::PlanarTriggerThreshold::kTypeId;
  if (subsystem == "trigger_logic") return v3::PlanarTriggerLogic::kTypeId;
  if (subsystem == "gas_gain_env") return v3::GasOperatingState::kTypeId;
  if (subsystem == "detector_attitude") return v3::StationAttitude::kTypeId;
  if (subsystem == "station_extrinsics") return v3::StationExtrinsics::kTypeId;
  if (subsystem == "operational_context") return v3::StationContext::kTypeId;
  return subsystem;
}

std::string NormalizeTimelineName(const std::string& tag) {
  if (tag == "staged" || tag == "candidate") return v3::kTimelineStaged;
  if (tag == "reconciled") return v3::kTimelineReconciled;
  if (tag == "online" || tag == "internal" || tag == "default" || tag == "live") {
    return v3::kTimelineOnline;
  }
  return tag.empty() ? std::string(v3::kTimelineStaged) : tag;
}

bool HasDotDotComponent(const fs::path& p) {
  for (const auto& part : p) {
    if (part == "..") {
      return true;
    }
  }
  return false;
}

bool IsSubpathOfCanonicalRoot(const fs::path& canon_root, const fs::path& canon_child) {
  if (canon_root.empty() || canon_child.empty()) {
    return false;
  }
  auto r_it = canon_root.begin();
  auto c_it = canon_child.begin();
  for (; r_it != canon_root.end(); ++r_it, ++c_it) {
    if (r_it->empty()) break;
    if (c_it == canon_child.end() || *r_it != *c_it) {
      return false;
    }
  }
  return c_it != canon_child.end();
}

bool ValidateStagedBundlePathUnlocked(const std::string& raw_path,
                                      const std::vector<std::string>& allowed_roots,
                                      std::string& error_out) {
  error_out.clear();
  if (raw_path.empty()) {
    error_out = "staged_bundle_path must not be empty";
    return false;
  }
  const fs::path cand(raw_path);
  if (HasDotDotComponent(cand)) {
    error_out = "staged_bundle_path must not contain '..': " + raw_path;
    return false;
  }
  std::error_code ec;
  const fs::path abs_lex = fs::absolute(cand, ec).lexically_normal();
  if (ec || abs_lex.empty() || HasDotDotComponent(abs_lex)) {
    error_out = "staged_bundle_path outside allowed staging directories: " + raw_path;
    return false;
  }
  auto is_under_any_allowed = [&](const fs::path& p, bool canonicalize_roots) -> bool {
    for (const auto& root_str : allowed_roots) {
      if (root_str.empty()) continue;
      std::error_code rec;
      const fs::path r = canonicalize_roots
                             ? fs::weakly_canonical(fs::path(root_str), rec)
                             : fs::absolute(fs::path(root_str), rec).lexically_normal();
      if (!rec && IsSubpathOfCanonicalRoot(r, p)) {
        return true;
      }
    }
    // Allow EdgeGateway's direct default temp staging uploads (`muon_cond_upload_*`).
    std::error_code tec;
    const fs::path tmp_dir =
        canonicalize_roots ? fs::weakly_canonical(fs::temp_directory_path(tec), tec)
                           : fs::absolute(fs::temp_directory_path(tec), tec).lexically_normal();
    if (!tec && !tmp_dir.empty() && p.parent_path() == tmp_dir) {
      const std::string fname = p.filename().string();
      if (fname.rfind("muon_cond_upload_", 0U) == 0U) {
        return true;
      }
    }
    return false;
  };
  if (!is_under_any_allowed(abs_lex, false)) {
    error_out = "staged_bundle_path outside allowed staging directories: " + raw_path;
    return false;
  }
  const fs::path canon_cand = fs::weakly_canonical(cand, ec);
  if (ec || canon_cand.empty() || !is_under_any_allowed(canon_cand, true)) {
    error_out = "staged_bundle_path outside allowed staging directories: " + raw_path;
    return false;
  }
  const fs::file_status st = fs::symlink_status(cand, ec);
  if (ec || fs::is_symlink(st) || !fs::is_regular_file(st)) {
    error_out = "staged_bundle_path must be an existing non-symlink regular file: " + raw_path;
    return false;
  }
  return true;
}

}  // namespace

struct ConditionsBridge::Impl {
  explicit Impl(ConditionsBridgeDeadbands db) : deadbands(std::move(db)) {}

  ConditionsBridgeDeadbands deadbands{};
  mutable std::mutex mu{};
  std::string store_dir{};
  std::string db_path{};
  std::string station_id{"station-default"};
  std::string detector_model{};
  std::vector<std::string> allowed_stage_roots{};
  std::unique_ptr<v3::SqliteConditionsStoreV3> store{};
  v3::BootSessionRecord boot_session{};

  std::optional<v3::ContinuousStreamGate> gas_gate{};
  std::optional<v3::ContinuousStreamGate> att_gate{};
  std::optional<v3::ContinuousStreamGate> ext_gate{};
  std::optional<v3::ContinuousStreamGate> ctx_gate{};

  bool has_gas_ts{false};
  std::int64_t first_gas_utc_ns{0};
  std::int64_t last_gas_utc_ns{0};

  bool has_att_ts{false};
  std::int64_t first_att_utc_ns{0};
  std::int64_t last_att_utc_ns{0};

  bool has_ext_ts{false};
  std::int64_t first_ext_utc_ns{0};
  std::int64_t last_ext_utc_ns{0};

  std::int64_t last_monotonic_window_ns{0};

  std::atomic<std::uint64_t> gas_gain_iovs_written{0};
  std::atomic<std::uint64_t> attitude_iovs_written{0};
  std::atomic<std::uint64_t> extrinsics_iovs_written{0};
  std::atomic<std::uint64_t> context_iovs_written{0};

  mutable std::mutex summary_cache_mu{};
  ConditionsSummaryDto cached_summary{};
  std::atomic<bool> is_open{false};

  std::string last_rollback_snapshot_zst_path{};

  bool EnsureOpenStorePluginsUnlocked(std::string& error_out) {
    v3::RegisterBuiltinConditionTypes();
    if (!store) {
      error_out = "conditions store is not open";
      return false;
    }
    const std::int64_t now_ns = NowUtcNs();
    const auto all_types = v3::ConditionTypeRegistry::Instance().ListTypes();
    for (const auto& t : all_types) {
      if (!store->EnsureTypeRegistered(t, t.schema_json.empty() ? "{}" : t.schema_json,
                                       now_ns, error_out)) {
        return false;
      }
      for (const char* tl :
           {v3::kTimelineOnline, v3::kTimelineReconciled, v3::kTimelineStaged}) {
        v3::TimelineRecord tr{};
        tr.condition_type = t.condition_type;
        tr.timeline = tl;
        if (std::string(tl) == v3::kTimelineOnline) {
          tr.timeline_policy = "since_stream";
        } else if (std::string(tl) == v3::kTimelineStaged) {
          tr.timeline_policy = "staged_candidate";
        } else {
          tr.parent_timeline = v3::kTimelineOnline;
          tr.timeline_policy = "overlay_bounded";
        }
        tr.created_utc_ns = now_ns;
        if (!store->EnsureTimeline(tr, error_out)) {
          return false;
        }
      }
    }

    v3::ConditionSetRecord live_cs{};
    live_cs.condition_set = v3::kConditionSetLiveOnline;
    live_cs.description = "Live station online timeline set";
    live_cs.created_utc_ns = now_ns;
    live_cs.author = "conditions_bridge";
    for (const auto& t : all_types) {
      live_cs.members[t.condition_type] = v3::kTimelineOnline;
    }
    if (!store->UpsertConditionSet(live_cs, false, error_out)) {
      return false;
    }

    v3::ConditionSetRecord rec_cs{};
    rec_cs.condition_set = v3::kConditionSetLatestReconciled;
    rec_cs.description = "Latest reconciled timeline set";
    rec_cs.created_utc_ns = now_ns;
    rec_cs.author = "conditions_bridge";
    for (const auto& t : all_types) {
      rec_cs.members[t.condition_type] = v3::kTimelineReconciled;
    }
    if (!store->UpsertConditionSet(rec_cs, false, error_out)) {
      return false;
    }
    return true;
  }

  std::int64_t NextMonotonicUtcNsUnlocked(std::int64_t candidate_utc_ns) {
    std::int64_t ts = (candidate_utc_ns > 0) ? candidate_utc_ns : NowUtcNs();
    if (ts <= last_monotonic_window_ns) {
      ts = last_monotonic_window_ns + 1LL;
    }
    last_monotonic_window_ns = ts;
    return ts;
  }

  std::uint64_t MaxOnlineEpochUnlocked() const {
    std::uint64_t best = 0U;
    std::string err;
    for (const char* ct : {v3::PlanarChannelMap::kTypeId, v3::PlanarGeometry::kTypeId,
                           v3::PlanarPedestal::kTypeId, v3::PlanarTriggerThreshold::kTypeId,
                           v3::PlanarAlignment::kTypeId}) {
      std::optional<v3::EffectiveWindow> win;
      if (store &&
          store->Resolve(ct, v3::kTimelineOnline, false, v3::kOpenEndedValidToNs - 1, win, err) &&
          win.has_value()) {
        best = std::max(best, win->epoch_id);
      }
    }
    return best;
  }

  std::string ResolveOnlineShaUnlocked(std::string_view condition_type) const {
    if (!store) return {};
    std::optional<v3::EffectiveWindow> win;
    std::string err;
    if (store->Resolve(condition_type, v3::kTimelineOnline, false, v3::kOpenEndedValidToNs - 1,
                       win, err) &&
        win.has_value()) {
      return win->payload_sha256;
    }
    return {};
  }

  void PopulateSummaryUnlocked(ConditionsSummaryDto& out) const {
    out = ConditionsSummaryDto{};
    out.conditions_db_path = db_path;
    out.boot_session_seq = boot_session.boot_session_seq;
    if (!store) return;

    v3::StationMetaRecord sm{};
    std::string err;
    if (store->ReadStationMeta(sm, err)) {
      out.db_instance_uuid = sm.db_instance_uuid;
    }
    out.active_epoch_id = MaxOnlineEpochUnlocked();
    out.active_channel_map_sha256 = ResolveOnlineShaUnlocked(v3::PlanarChannelMap::kTypeId);
    out.active_geometry_sha256 = ResolveOnlineShaUnlocked(v3::PlanarGeometry::kTypeId);
    out.active_pedestal_sha256 = ResolveOnlineShaUnlocked(v3::PlanarPedestal::kTypeId);
    out.active_threshold_sha256 = ResolveOnlineShaUnlocked(v3::PlanarTriggerThreshold::kTypeId);
    out.active_alignment_sha256 = ResolveOnlineShaUnlocked(v3::PlanarAlignment::kTypeId);

    const auto all_types = v3::ConditionTypeRegistry::Instance().ListTypes();
    auto is_planar_type = [](std::string_view ct) noexcept {
      return ct == v3::PlanarChannelMap::kTypeId ||
             ct == v3::PlanarGeometry::kTypeId ||
             ct == v3::PlanarPedestal::kTypeId ||
             ct == v3::PlanarTriggerThreshold::kTypeId ||
             ct == v3::PlanarAlignment::kTypeId ||
             ct == v3::PlanarTriggerLogic::kTypeId ||
             ct == v3::PlanarChamberResponse::kTypeId;
    };
    for (const auto& t : all_types) {
      std::vector<v3::EffectiveWindow> wins;
      if (store->ListWindowsInRange(t.condition_type, v3::kTimelineOnline, 0,
                                    v3::kOpenEndedValidToNs, nullptr, wins, err)) {
        out.online_window_count += wins.size();
        if (is_planar_type(t.condition_type)) {
          out.planar_online_window_count += wins.size();
        }
      }
      wins.clear();
      if (store->ListWindowsInRange(t.condition_type, v3::kTimelineReconciled, 0,
                                    v3::kOpenEndedValidToNs, nullptr, wins, err)) {
        out.reconciled_window_count += wins.size();
      }
      wins.clear();
      if (store->ListWindowsInRange(t.condition_type, v3::kTimelineStaged, 0,
                                    v3::kOpenEndedValidToNs, nullptr, wins, err)) {
        out.staged_window_count += wins.size();
      }
    }
    std::vector<v3::PromotionRecord> promos;
    if (store->ListPromotions(1U, promos, err) && !promos.empty()) {
      out.last_promotion_utc_ns = promos.front().committed_utc_ns;
    }
  }

  std::string DetectorModelUnlocked() const {
    if (!detector_model.empty()) {
      return detector_model;
    }
    if (store) {
      v3::StationMetaRecord sm{};
      std::string err;
      if (store->ReadStationMeta(sm, err) && !sm.detector_serial.empty()) {
        return sm.detector_serial;
      }
      for (const char* ct : {v3::PlanarGeometry::kTypeId, v3::PlanarChannelMap::kTypeId}) {
        std::optional<v3::EffectiveWindow> w;
        if (store->Resolve(ct, v3::kTimelineOnline, false, v3::kOpenEndedValidToNs - 1, w, err) &&
            w.has_value() && !w->payload_sha256.empty()) {
          v3::ConditionDocument doc;
          if (store->LoadDocument(w->payload_sha256, "{}", doc, err) &&
              !doc.meta().detector_model.empty()) {
            return doc.meta().detector_model;
          }
        }
      }
    }
    if (station_id.find("150") != std::string::npos) {
      return "muon_150test";
    }
    return "shentie";
  }

  void RefreshCachedSummaryUnlocked() {
    ConditionsSummaryDto next{};
    PopulateSummaryUnlocked(next);
    std::lock_guard<std::mutex> clk(summary_cache_mu);
    cached_summary = std::move(next);
  }
};

ConditionsBridge::ConditionsBridge(ConditionsBridgeDeadbands deadbands)
    : impl_(std::make_unique<Impl>(std::move(deadbands))) {}

ConditionsBridge::~ConditionsBridge() { Close(); }

bool ConditionsBridge::Open(const std::string& store_dir, std::string& error_out) {
  return Open(store_dir, "station-default", error_out);
}

bool ConditionsBridge::Open(const std::string& store_dir,
                            const std::string& station_id,
                            std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  error_out.clear();
  v3::RegisterBuiltinConditionTypes();

  const auto resolved = ResolveConditionsStoreDirAndDbFile(store_dir);
  if (resolved.store_dir.empty() || resolved.db_file.empty()) {
    error_out = "conditions store path must not be empty";
    return false;
  }

  std::error_code ec;
  fs::create_directories(resolved.store_dir, ec);
  if (ec) {
    error_out = "failed to create conditions dir '" + resolved.store_dir + "': " + ec.message();
    return false;
  }

  impl_->store_dir = resolved.store_dir;
  impl_->db_path = resolved.db_file;
  if (impl_->allowed_stage_roots.empty()) {
    impl_->allowed_stage_roots.push_back(resolved.store_dir);
  } else if (std::find(impl_->allowed_stage_roots.begin(), impl_->allowed_stage_roots.end(),
                       resolved.store_dir) == impl_->allowed_stage_roots.end()) {
    impl_->allowed_stage_roots.push_back(resolved.store_dir);
  }
  if (!station_id.empty()) {
    impl_->station_id = station_id;
  }

  if (fs::exists(impl_->db_path, ec)) {
    if (!v3::SqliteConditionsStoreV3::OpenWriter(impl_->db_path, impl_->store, error_out)) {
      return false;
    }
  } else {
    v3::StationMetaRecord sm{};
    sm.station_id = impl_->station_id;
    sm.db_instance_uuid = MakeTempUuid(impl_->station_id);
    sm.deployment_tier = "standalone";
    sm.created_utc_ns = NowUtcNs();
    if (!v3::SqliteConditionsStoreV3::CreateEmptyWriter(impl_->db_path, sm, impl_->store,
                                                        error_out)) {
      return false;
    }
  }

  if (!impl_->EnsureOpenStorePluginsUnlocked(error_out)) {
    impl_->store.reset();
    return false;
  }

  const std::int64_t utc_now = NowUtcNs();
  const std::int64_t mono_now = NowMonoNs();
  if (!impl_->store->OpenBootSession("instrument-stationd", "muon_stationd", utc_now, mono_now,
                                     v3::ClockQuality::kSyncedNtp, impl_->boot_session,
                                     error_out)) {
    impl_->store.reset();
    return false;
  }
  v3::ClockAnchorRecord anchor{};
  if (!impl_->store->RecordClockAnchor(impl_->boot_session.boot_session_seq, mono_now, utc_now,
                                       v3::ClockQuality::kSyncedNtp, mono_now, anchor,
                                       error_out)) {
    impl_->store.reset();
    return false;
  }

  impl_->gas_gate = v3::ContinuousStreamGate::CreateForType(v3::GasOperatingState::kTypeId);
  impl_->att_gate = v3::ContinuousStreamGate::CreateForType(v3::StationAttitude::kTypeId);
  impl_->ext_gate = v3::ContinuousStreamGate::CreateForType(v3::StationExtrinsics::kTypeId);
  impl_->ctx_gate = v3::ContinuousStreamGate::CreateForType(v3::StationContext::kTypeId);

  if (!impl_->gas_gate || !impl_->att_gate || !impl_->ext_gate || !impl_->ctx_gate) {
    error_out = "failed to instantiate built-in ContinuousStreamGate instances";
    impl_->store.reset();
    return false;
  }
  impl_->is_open.store(true, std::memory_order_release);
  impl_->RefreshCachedSummaryUnlocked();
  return true;
}

void ConditionsBridge::Close() {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->is_open.store(false, std::memory_order_release);
  if (impl_->store) {
    std::string ignored;
    (void)impl_->store->CheckpointWal(true, ignored);
    impl_->store->Close();
    impl_->store.reset();
  }
  impl_->gas_gate.reset();
  impl_->att_gate.reset();
  impl_->ext_gate.reset();
  impl_->ctx_gate.reset();
}

bool ConditionsBridge::IsOpen() const noexcept {
  return impl_->is_open.load(std::memory_order_acquire);
}

bool ConditionsBridge::EnsureInitGenesis(const std::string& package_dir,
                                         const std::string& station_id,
                                         const std::string& author,
                                         std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (!impl_->store) {
    error_out = "ConditionsBridge is not open";
    return false;
  }
  v3::RegisterBuiltinConditionTypes();
  std::vector<v3::ConditionDocument> docs;
  if (!v3::BaselineGenerator::ExpandPlanarPackage(package_dir, docs, error_out)) {
    return false;
  }
  const std::int64_t now_ns = impl_->NextMonotonicUtcNsUnlocked(NowUtcNs());
  const std::string eff_author = author.empty() ? "station_genesis" : author;
  if (!v3::ConditionsEditor::EnsureBuiltinTypesAndSets(*impl_->store, now_ns, eff_author,
                                                       error_out)) {
    return false;
  }
  if (!v3::ConditionsEditor::AppendMissingNominalSeedDocs(docs, station_id, eff_author, now_ns,
                                                          error_out)) {
    return false;
  }
  std::vector<v3::WindowInsertSpec> specs;
  for (const auto& doc : docs) {
    std::string sha;
    const auto fmt = (doc.repr_kind() == v3::ConditionReprKind::kArrowTable)
                         ? v3::PayloadFormat::kArrowZst
                         : v3::PayloadFormat::kJsonZst;
    if (!impl_->store->PutPayload(doc, fmt, now_ns, sha, error_out)) {
      return false;
    }
    std::string calib_json = "{}";
    if (!doc.ExportCalibrationJsonString(calib_json, error_out)) {
      calib_json = "{}";
    }
    v3::WindowInsertSpec w{};
    w.condition_type = doc.condition_type();
    w.timeline = v3::kTimelineOnline;
    w.valid_from_ns = 0;
    w.valid_to_ns = std::nullopt;
    w.is_epoch_promotion = true;
    w.epoch_id = 1U;
    w.payload_sha256 = sha;
    w.boot_session_seq = impl_->boot_session.boot_session_seq;
    w.observed_mono_ns = NowMonoNs();
    w.clock_quality = v3::ClockQuality::kSyncedNtp;
    w.committed_utc_ns = now_ns;
    w.author = eff_author;
    w.calibration_json = std::move(calib_json);
    specs.push_back(std::move(w));
  }
  v3::PromotionRecord promo{};
  promo.promotion_id = "promo-genesis-init-" + station_id + "-" + std::to_string(++g_promo_seq);
  promo.target_timeline = v3::kTimelineOnline;
  promo.source_kind = "commissioning_bootstrap";
  promo.quality_grade = "COMMISSIONING_BASELINE";
  promo.author = author.empty() ? "station_genesis" : author;
  promo.reason = "Initialize v3 conditions genesis";
  promo.committed_utc_ns = now_ns;
  if (!impl_->store->RecordPromotionAndWindows(promo, specs, error_out)) {
    return false;
  }
  const bool ok = impl_->store->CheckpointWal(false, error_out);
  impl_->RefreshCachedSummaryUnlocked();
  return ok;
}

bool ConditionsBridge::MaybeRecordGasGainEnv(const GasGainBridgeSample& sample,
                                             const std::string& campaign_id,
                                             const std::string& run_id,
                                             bool& emitted_out,
                                             std::string& sha256_out,
                                             std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  emitted_out = false;
  sha256_out.clear();
  error_out.clear();
  if (!impl_->store || !impl_->gas_gate) {
    error_out = "ConditionsBridge is not open";
    return false;
  }

  const std::int64_t utc_ns = (sample.observed_utc_ns > 0) ? sample.observed_utc_ns : NowUtcNs();
  if (impl_->has_gas_ts && utc_ns < impl_->last_gas_utc_ns) {
    error_out = "non-monotonic timestamp for gas.operating_state: " + std::to_string(utc_ns) +
                " < " + std::to_string(impl_->last_gas_utc_ns);
    return false;
  }
  if (!impl_->has_gas_ts) {
    impl_->has_gas_ts = true;
    impl_->first_gas_utc_ns = utc_ns;
  }
  impl_->last_gas_utc_ns = utc_ns;
  const std::int64_t mono_ns =
      1'000'000'000LL + std::max<std::int64_t>(0, utc_ns - impl_->first_gas_utc_ns);

  std::vector<double> mesh_hv_abs;
  mesh_hv_abs.reserve(sample.mesh_voltages_v.size());
  bool any_mesh_hv_on = false;
  for (double v : sample.mesh_voltages_v) {
    const double mag = std::abs(v);
    mesh_hv_abs.push_back(mag);
    if (mag > 10.0) {
      any_mesh_hv_on = true;
    }
  }
  Json p = {
      {"box_temp_c", sample.box_temperature_c},
      {"box_humidity_rh", sample.box_humidity_rh},
      {"ambient_baro_kpa", sample.ambient_baro_kpa},
      {"box_gauge_kpa", sample.box_pressure_gauge_kpa},
      {"gas_mode", "continuous"},
      {"effective_flow_in_sccm", 0.0},
      {"effective_flow_out_sccm", 0.0},
      {"gas_protection_state", "normal"},
      {"chamber_mesh_hv_v", std::move(mesh_hv_abs)},
      {"chamber_mesh_current_na", std::vector<double>(sample.mesh_voltages_v.size(), 0.0)},
      {"drift_hv_v", std::abs(sample.drift_voltage_v)},
      {"hv_state", any_mesh_hv_on ? "on" : "off"},
  };

  v3::ConditionMeta meta{};
  meta.author = "conditions_bridge";
  meta.created_utc = FormatUtcRfc3339(utc_ns);
  meta.detector_model = impl_->DetectorModelUnlocked();
  meta.pedigree = "LIVE_TELEMETRY";
  meta.label = campaign_id;

  v3::ConditionDocument doc;
  if (!v3::ConditionDocument::FromJsonTreeString(
          v3::GasOperatingState::kTypeId, "gas.operating_state.v1", meta, std::nullopt,
          p.dump(), doc, error_out)) {
    return false;
  }

  v3::StreamGateDecision decision{};
  if (!impl_->gas_gate->Evaluate(doc, mono_ns, utc_ns, decision, error_out)) {
    return false;
  }
  if (!decision.should_emit) {
    return true;
  }

  const v3::ConditionDocument& emit_doc = decision.gated_doc ? *decision.gated_doc : doc;
  std::uint64_t seq = 0;
  if (!impl_->store->AppendStreamWindow(v3::GasOperatingState::kTypeId, emit_doc, utc_ns,
                                        impl_->boot_session.boot_session_seq, mono_ns,
                                        v3::ClockQuality::kSyncedNtp, 1U, sha256_out, seq,
                                        error_out, run_id)) {
    return false;
  }
  impl_->last_monotonic_window_ns = std::max(impl_->last_monotonic_window_ns, utc_ns);
  ++impl_->gas_gain_iovs_written;
  emitted_out = true;
  return true;
}

bool ConditionsBridge::MaybeRecordDetectorAttitude(const AttitudeInput& attitude,
                                                   const std::string& campaign_id,
                                                   const std::string& run_id,
                                                   bool& emitted_out,
                                                   std::string& sha256_out,
                                                   std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  emitted_out = false;
  sha256_out.clear();
  error_out.clear();
  if (!impl_->store || !impl_->att_gate) {
    error_out = "ConditionsBridge is not open";
    return false;
  }

  const std::int64_t utc_ns =
      (attitude.observed_utc_ns > 0) ? attitude.observed_utc_ns : NowUtcNs();
  if (impl_->has_att_ts && utc_ns < impl_->last_att_utc_ns) {
    error_out = "non-monotonic timestamp for station.attitude: " + std::to_string(utc_ns) +
                " < " + std::to_string(impl_->last_att_utc_ns);
    return false;
  }
  if (!impl_->has_att_ts) {
    impl_->has_att_ts = true;
    impl_->first_att_utc_ns = utc_ns;
  }
  impl_->last_att_utc_ns = utc_ns;
  const std::int64_t mono_ns =
      1'000'000'000LL + std::max<std::int64_t>(0, utc_ns - impl_->first_att_utc_ns);

  const auto q = EulerZyxDegToQuatXyzw(attitude.roll_deg, attitude.pitch_deg, attitude.yaw_deg);
  Json p = {
      {"parent_frame_id", "local_level"},
      {"child_frame_id", "inclinometer_body"},
      {"q_xyzw", {q[0], q[1], q[2], q[3]}},
      {"cov_rp_rad2", {1e-6, 1e-6}},
      {"sensor_temp_c", 20.0},
      {"tilt_shifted", attitude.tilt_shifted},
  };

  v3::ConditionMeta meta{};
  meta.author = "conditions_bridge";
  meta.created_utc = FormatUtcRfc3339(utc_ns);
  meta.detector_model = impl_->DetectorModelUnlocked();
  meta.pedigree = "LIVE_TELEMETRY";
  meta.label = campaign_id;

  v3::ConditionDocument doc;
  if (!v3::ConditionDocument::FromJsonTreeString(
          v3::StationAttitude::kTypeId, "station.attitude.v1", meta, std::nullopt,
          p.dump(), doc, error_out)) {
    return false;
  }

  v3::StreamGateDecision decision{};
  if (!impl_->att_gate->Evaluate(doc, mono_ns, utc_ns, decision, error_out)) {
    return false;
  }
  if (!decision.should_emit) {
    return true;
  }

  const v3::ConditionDocument& emit_doc = decision.gated_doc ? *decision.gated_doc : doc;
  std::uint64_t seq = 0;
  if (!impl_->store->AppendStreamWindow(v3::StationAttitude::kTypeId, emit_doc, utc_ns,
                                        impl_->boot_session.boot_session_seq, mono_ns,
                                        v3::ClockQuality::kSyncedNtp, 1U, sha256_out, seq,
                                        error_out, run_id)) {
    return false;
  }
  impl_->last_monotonic_window_ns = std::max(impl_->last_monotonic_window_ns, utc_ns);
  ++impl_->attitude_iovs_written;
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
  std::lock_guard<std::mutex> lk(impl_->mu);
  emitted_out = false;
  sha256_out.clear();
  error_out.clear();
  if (!impl_->store || !impl_->ext_gate) {
    error_out = "ConditionsBridge is not open";
    return false;
  }

  const std::int64_t utc_ns = (ext.valid_from_utc_ns > 0) ? ext.valid_from_utc_ns : NowUtcNs();
  if (!force_write && impl_->has_ext_ts && utc_ns < impl_->last_ext_utc_ns) {
    error_out = "non-monotonic timestamp for station.extrinsics";
    return false;
  }
  if (!impl_->has_ext_ts) {
    impl_->has_ext_ts = true;
    impl_->first_ext_utc_ns = utc_ns;
  }
  if (utc_ns > impl_->last_ext_utc_ns) {
    impl_->last_ext_utc_ns = utc_ns;
  }
  const std::int64_t mono_ns =
      1'000'000'000LL + std::max<std::int64_t>(0, utc_ns - impl_->first_ext_utc_ns);

  const auto q = EulerZyxDegToQuatXyzw(ext.roll_deg, ext.pitch_deg, ext.yaw_deg);
  v3::StationExtrinsics v3_ext{};
  v3_ext.parent_frame_id = "site_metric";
  v3_ext.child_frame_id = "detector_local";
  v3_ext.site_origin_id = ext.site_origin_id.empty() ? "default-site" : ext.site_origin_id;
  v3_ext.position_source =
      ext.position_source.empty() ? "static_survey" : ext.position_source;
  v3_ext.t_m = {{ext.x_m, ext.y_m, ext.z_m}};
  v3_ext.q_xyzw = q;
  v3_ext.cov_6x6 = ext.cov_6x6;
  if (ext.has_ring_no) {
    v3_ext.ring_no = ext.ring_no;
  }
  if (ext.has_chainage_m) {
    v3_ext.chainage_m = ext.chainage_m;
  }

  Json p = {
      {"parent_frame_id", v3_ext.parent_frame_id},
      {"child_frame_id", v3_ext.child_frame_id},
      {"site_origin_id", v3_ext.site_origin_id},
      {"position_source", v3_ext.position_source},
      {"t_m", {v3_ext.t_m[0], v3_ext.t_m[1], v3_ext.t_m[2]}},
      {"q_xyzw", {v3_ext.q_xyzw[0], v3_ext.q_xyzw[1], v3_ext.q_xyzw[2], v3_ext.q_xyzw[3]}},
      {"cov_6x6", std::vector<double>(v3_ext.cov_6x6.begin(), v3_ext.cov_6x6.end())},
  };
  if (v3_ext.ring_no.has_value()) {
    p["ring_no"] = *v3_ext.ring_no;
  }
  if (v3_ext.chainage_m.has_value()) {
    p["chainage_m"] = *v3_ext.chainage_m;
  }

  v3::ConditionMeta meta{};
  meta.author = "extrinsics_synthesizer";
  meta.created_utc = FormatUtcRfc3339(utc_ns);
  meta.detector_model = impl_->DetectorModelUnlocked();
  meta.pedigree = (ext.revision > 1 || ext.valid_to_utc_ns > utc_ns) ? "SURVEY" : "LIVE_TELEMETRY";
  meta.label = campaign_id;

  v3::ConditionDocument doc;
  if (!v3::ConditionDocument::FromJsonTreeString(
          v3::StationExtrinsics::kTypeId, "station.extrinsics.v1", meta, std::nullopt,
          p.dump(), doc, error_out)) {
    return false;
  }

  // Bounded delayed TBM backfill -> SynthesizeExtrinsicsWithHistoricalAttitude or bounded window.
  if (ext.valid_to_utc_ns > utc_ns) {
    std::string promo_id;
    std::string synth_err;
    if (impl_->store->SynthesizeExtrinsicsWithHistoricalAttitude(
            utc_ns, ext.valid_to_utc_ns, v3_ext, v3::kTimelineReconciled,
            "extrinsics_synthesizer", "backfill_extrinsics", promo_id, synth_err)) {
      if (!doc.ComputeParamsCanonicalSha256(sha256_out, error_out)) {
        (void)v3::Sha256Hex(p.dump(), sha256_out);
      }
      ++impl_->extrinsics_iovs_written;
      emitted_out = true;
      return true;
    }
    if (!impl_->store->PutPayload(doc, v3::PayloadFormat::kJsonZst, NowUtcNs(), sha256_out,
                                  error_out)) {
      return false;
    }
    v3::WindowInsertSpec w{};
    w.condition_type = v3::StationExtrinsics::kTypeId;
    w.timeline = v3::kTimelineReconciled;
    w.valid_from_ns = utc_ns;
    w.valid_to_ns = ext.valid_to_utc_ns;
    w.epoch_id = std::max<std::uint64_t>(1U, ext.geometry_epoch_id);
    w.payload_sha256 = sha256_out;
    w.boot_session_seq = impl_->boot_session.boot_session_seq;
    w.observed_mono_ns = mono_ns;
    w.clock_quality = v3::ClockQuality::kSyncedNtp;
    w.committed_utc_ns = NowUtcNs();
    w.source_run_id = run_id;
    w.campaign_id = campaign_id;
    w.author = "extrinsics_synthesizer";
    std::uint64_t oseq = 0, lseq = 0;
    if (!impl_->store->InsertWindow(w, oseq, lseq, error_out)) {
      return false;
    }
    ++impl_->extrinsics_iovs_written;
    emitted_out = true;
    return true;
  }

  v3::StreamGateDecision decision{};
  if (!impl_->ext_gate->Evaluate(doc, mono_ns, utc_ns, decision, error_out)) {
    return false;
  }
  if (!force_write && !decision.should_emit) {
    return true;
  }

  const v3::ConditionDocument& emit_doc =
      (!force_write && decision.gated_doc) ? *decision.gated_doc : doc;
  const std::int64_t emit_ts = impl_->NextMonotonicUtcNsUnlocked(utc_ns);
  std::uint64_t seq = 0;
  if (!impl_->store->AppendStreamWindow(v3::StationExtrinsics::kTypeId, emit_doc, emit_ts,
                                        impl_->boot_session.boot_session_seq, mono_ns,
                                        v3::ClockQuality::kSyncedNtp,
                                        std::max<std::uint64_t>(1U, ext.geometry_epoch_id),
                                        sha256_out, seq, error_out, run_id)) {
    return false;
  }
  ++impl_->extrinsics_iovs_written;
  emitted_out = true;
  return true;
}

bool ConditionsBridge::RecordContextInterval(const ContextIntervalBridgeRecord& rec,
                                             const std::string& run_id,
                                             std::string& sha256_out,
                                             std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  sha256_out.clear();
  error_out.clear();
  if (!impl_->store) {
    error_out = "ConditionsBridge is not open";
    return false;
  }

  const std::int64_t from_ns = (rec.start_utc_ns > 0) ? rec.start_utc_ns : NowUtcNs();
  Json p = {
      {"noise_level", rec.noise_level.empty() ? "quiet" : rec.noise_level},
      {"motion_state", rec.motion_state.empty() ? "stationary" : rec.motion_state},
      {"regime_label", rec.regime_label.empty() ? "nominal" : rec.regime_label},
      {"origin_tier", rec.origin_tier.empty() ? "commissioned_default" : rec.origin_tier},
  };
  v3::ConditionMeta meta{};
  meta.author = "conditions_bridge";
  meta.created_utc = FormatUtcRfc3339(from_ns);
  meta.detector_model = impl_->DetectorModelUnlocked();
  meta.pedigree = "LIVE_TELEMETRY";
  meta.label = rec.campaign_id;

  v3::ConditionDocument doc;
  if (!v3::ConditionDocument::FromJsonTreeString(
          v3::StationContext::kTypeId, "station.context.v1", meta, std::nullopt,
          p.dump(), doc, error_out)) {
    return false;
  }

  if (rec.end_utc_ns > from_ns) {
    if (!impl_->store->PutPayload(doc, v3::PayloadFormat::kJsonZst, NowUtcNs(), sha256_out,
                                  error_out)) {
      return false;
    }
    v3::WindowInsertSpec w{};
    w.condition_type = v3::StationContext::kTypeId;
    w.timeline =
        (rec.revision > 1) ? std::string(v3::kTimelineReconciled) : std::string(v3::kTimelineOnline);
    w.valid_from_ns = from_ns;
    w.valid_to_ns = rec.end_utc_ns;
    w.epoch_id = static_cast<std::uint64_t>(std::max<std::int32_t>(1, rec.revision));
    w.payload_sha256 = sha256_out;
    w.boot_session_seq = impl_->boot_session.boot_session_seq;
    w.observed_mono_ns = NowMonoNs();
    w.clock_quality = v3::ClockQuality::kSyncedNtp;
    w.committed_utc_ns = NowUtcNs();
    w.source_run_id = run_id;
    w.campaign_id = rec.campaign_id;
    w.author = "conditions_bridge";
    std::uint64_t oseq = 0, lseq = 0;
    if (!impl_->store->InsertWindow(w, oseq, lseq, error_out)) {
      return false;
    }
  } else {
    const std::int64_t emit_ts = impl_->NextMonotonicUtcNsUnlocked(from_ns);
    std::uint64_t seq = 0;
    if (!impl_->store->AppendStreamWindow(
            v3::StationContext::kTypeId, doc, emit_ts, impl_->boot_session.boot_session_seq,
            NowMonoNs(), v3::ClockQuality::kSyncedNtp,
            static_cast<std::uint64_t>(std::max<std::int32_t>(1, rec.revision)),
            sha256_out, seq, error_out, run_id)) {
      return false;
    }
  }
  ++impl_->context_iovs_written;
  return true;
}

bool ConditionsBridge::RecordThresholdEpoch(const ThresholdEpochRecord& rec,
                                            const std::string& run_id,
                                            std::string& sha256_out,
                                            std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  sha256_out.clear();
  error_out.clear();
  if (impl_->store_dir.empty()) {
    error_out = "ConditionsBridge is not open";
    return false;
  }

  const std::int64_t ts = impl_->NextMonotonicUtcNsUnlocked(rec.observed_utc_ns);
  const fs::path ledger_path = fs::path(impl_->store_dir) / "threshold_epoch_ledger.json";
  Json root = Json::object();
  if (fs::exists(ledger_path)) {
    std::string existing, read_err;
    if (ReadFileBytes(ledger_path.string(), existing, read_err)) {
      try {
        root = Json::parse(existing);
      } catch (...) {
        root = Json::object();
      }
    }
  }
  if (!root.is_object()) root = Json::object();
  if (!root.contains("campaigns") || !root["campaigns"].is_object()) {
    root["campaigns"] = Json::object();
  }

  const std::string key = rec.campaign_id.empty() ? std::string("default") : rec.campaign_id;
  Json p = {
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
      {"last_run_id", run_id},
      {"observed_utc_ns", ts},
  };
  root["latest"] = p;
  root["campaigns"][key] = p;
  const std::string payload = root.dump(2) + "\n";
  if (!v3::Sha256Hex(p.dump(), sha256_out)) {
    sha256_out = std::to_string(ts);
  }
  const fs::path tmp_path = fs::path(impl_->store_dir) / "threshold_epoch_ledger.json.tmp";
  std::ofstream ofs(tmp_path, std::ios::binary | std::ios::trunc);
  if (!ofs.is_open()) {
    error_out = "failed to write threshold_epoch_ledger temp file";
    return false;
  }
  ofs.write(payload.data(), static_cast<std::streamsize>(payload.size()));
  ofs.close();
  std::error_code ec;
  fs::rename(tmp_path, ledger_path, ec);
  if (ec) {
    error_out = "failed to rename threshold_epoch_ledger: " + ec.message();
    return false;
  }
  return true;
}

bool ConditionsBridge::LoadLatestThresholdEpoch(const std::string& campaign_id,
                                                std::optional<ThresholdEpochRecord>& out,
                                                std::string& error_out) const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  out.reset();
  error_out.clear();
  if (impl_->store_dir.empty()) {
    error_out = "ConditionsBridge is not open";
    return false;
  }
  const fs::path ledger_path = fs::path(impl_->store_dir) / "threshold_epoch_ledger.json";
  std::error_code ec;
  if (!fs::exists(ledger_path, ec)) {
    return true;
  }
  std::string raw;
  if (!ReadFileBytes(ledger_path.string(), raw, error_out)) {
    return false;
  }
  try {
    const auto root = Json::parse(raw);
    const std::string key = campaign_id.empty() ? std::string("default") : campaign_id;
    const Json* target = nullptr;
    if (root.contains("campaigns") && root["campaigns"].is_object() &&
        root["campaigns"].contains(key) && root["campaigns"][key].is_object()) {
      target = &root["campaigns"][key];
    } else if (root.contains("latest") && root["latest"].is_object() &&
               (campaign_id.empty() || root["latest"].value("campaign_id", "") == campaign_id)) {
      target = &root["latest"];
    }
    if (target == nullptr) {
      return true;
    }
    const Json& j = *target;
    ThresholdEpochRecord rec{};
    rec.campaign_id = j.value("campaign_id", campaign_id);
    rec.threshold_epoch_id = j.value("threshold_epoch_id", 0ULL);
    rec.hardware_threshold_policy = j.value("hardware_threshold_policy", "frozen");
    rec.active_threshold_file = j.value("active_threshold_file", "");
    rec.active_threshold_sha256 = j.value("active_threshold_sha256", "");
    rec.lkg_threshold_file = j.value("lkg_threshold_file", "");
    rec.lkg_threshold_sha256 = j.value("lkg_threshold_sha256", "");
    rec.last_baseline_run_id = j.value("last_baseline_run_id", "");
    rec.last_baseline_sha256 = j.value("last_baseline_sha256", "");
    rec.has_baseline_stats = j.value("has_baseline_stats", false);
    rec.median_mean_adc = j.value("median_mean_adc", 0.0);
    rec.median_sigma_adc = j.value("median_sigma_adc", 0.0);
    rec.observed_utc_ns = j.value("observed_utc_ns", 0LL);
    out = std::move(rec);
    return true;
  } catch (const std::exception& e) {
    error_out = std::string("failed to parse threshold_epoch payload: ") + e.what();
    return false;
  }
}

bool ConditionsBridge::LoadLatestDetectorAlignmentEpoch(std::uint64_t& epoch_id_out,
                                                        std::string& error_out) const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  epoch_id_out = 0U;
  error_out.clear();
  if (!impl_->store) {
    error_out = "ConditionsBridge is not open";
    return false;
  }

  std::vector<v3::EffectiveWindow> wins;
  if (!impl_->store->ListWindowsInRange(v3::PlanarAlignment::kTypeId, v3::kTimelineOnline, 0,
                                        v3::kOpenEndedValidToNs, nullptr, wins, error_out)) {
    return false;
  }
  if (!wins.empty()) {
    epoch_id_out = wins.back().epoch_id;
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
  std::lock_guard<std::mutex> lk(impl_->mu);
  promoted_iov_id_out = 0;
  promoted_sha256_out.clear();
  geometry_epoch_id_out = 0;
  error_out.clear();
  if (!impl_->store) {
    error_out = "ConditionsBridge is not open";
    return false;
  }

  const std::string cond_type = NormalizeConditionTypeName(subsystem);
  const std::string src_timeline = NormalizeTimelineName(candidate_tag);

  std::vector<v3::EffectiveWindow> wins;
  if (!impl_->store->ListWindowsInRange(cond_type, src_timeline, 0, v3::kOpenEndedValidToNs,
                                        nullptr, wins, error_out)) {
    return false;
  }
  std::optional<v3::EffectiveWindow> matched;
  for (auto it = wins.rbegin(); it != wins.rend(); ++it) {
    if (candidate_blob_sha256.empty() || it->payload_sha256 == candidate_blob_sha256) {
      matched = *it;
      break;
    }
  }
  if (!matched.has_value()) {
    v3::StoredPayloadInfo pinfo{};
    if (!candidate_blob_sha256.empty() &&
        impl_->store->GetPayloadInfo(candidate_blob_sha256, pinfo, error_out)) {
      v3::EffectiveWindow synth{};
      synth.condition_type = cond_type;
      synth.payload_sha256 = pinfo.sha256;
      synth.epoch_id = 1U;
      matched = synth;
    } else {
      error_out = "no candidate window found for " + cond_type + " on timeline " + src_timeline;
      return false;
    }
  }

  const std::int64_t now_ns = impl_->NextMonotonicUtcNsUnlocked(NowUtcNs());
  const std::uint64_t next_epoch =
      std::max<std::uint64_t>(matched->epoch_id, impl_->MaxOnlineEpochUnlocked() + 1U);

  v3::WindowInsertSpec w{};
  w.condition_type = cond_type;
  w.timeline = v3::kTimelineOnline;
  w.valid_from_ns = now_ns;
  w.valid_to_ns = std::nullopt;
  w.is_epoch_promotion = true;
  w.epoch_id = (matched->epoch_id > 0U) ? matched->epoch_id : next_epoch;
  w.payload_sha256 = matched->payload_sha256;
  w.boot_session_seq = impl_->boot_session.boot_session_seq;
  w.observed_mono_ns = NowMonoNs();
  w.clock_quality = v3::ClockQuality::kSyncedNtp;
  w.committed_utc_ns = now_ns;
  w.source_run_id = run_id;
  w.campaign_id = campaign_id;
  w.author = "instrument_coordinator";
  w.calibration_json = matched->calibration_json.empty() ? "{}" : matched->calibration_json;

  v3::PromotionRecord promo{};
  promo.promotion_id = "promo-staged-signoff-" + cond_type + "-" + std::to_string(++g_promo_seq);
  promo.target_timeline = v3::kTimelineOnline;
  promo.source_kind = "online_staged_signoff";
  promo.source_bundle_sha256 = matched->payload_sha256;
  promo.author = "instrument_coordinator";
  promo.reason = "Promote staged candidate from " + src_timeline;
  promo.committed_utc_ns = now_ns;

  w.promotion_id = promo.promotion_id;
  if (!impl_->store->RecordPromotionAndWindows(promo, {w}, error_out)) {
    return false;
  }

  promoted_iov_id_out = static_cast<std::int64_t>(std::max<std::uint64_t>(1U, g_promo_seq.load()));
  promoted_sha256_out = matched->payload_sha256;
  geometry_epoch_id_out = w.epoch_id;
  return impl_->store->CheckpointWal(false, error_out);
}

bool ConditionsBridge::CommitCanaryPedestalAndThresholdOnline(
    std::uint64_t new_epoch_id,
    const std::string& campaign_id,
    const std::string& run_id,
    const std::string& pedestal_path,
    const std::string& threshold_path,
    const std::string& threshold_policy,
    const ThresholdEpochRecord& epoch_rec,
    std::string& pedestal_sha256_out,
    std::string& threshold_sha256_out,
    std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  pedestal_sha256_out.clear();
  threshold_sha256_out.clear();
  error_out.clear();
  if (!impl_->store) {
    error_out = "ConditionsBridge is not open";
    return false;
  }

  v3::ConditionDocument ped_doc;
  if (!LoadAndValidateCondEcsvDoc(pedestal_path, v3::PlanarPedestal::kTypeId, ped_doc,
                                  error_out)) {
    return false;
  }
  v3::ConditionDocument th_doc;
  if (!LoadAndValidateCondEcsvDoc(threshold_path, v3::PlanarTriggerThreshold::kTypeId, th_doc,
                                  error_out)) {
    return false;
  }

  const std::int64_t ts = impl_->NextMonotonicUtcNsUnlocked(epoch_rec.observed_utc_ns);
  if (!impl_->store->PutPayload(ped_doc, v3::PayloadFormat::kArrowZst, ts, pedestal_sha256_out,
                                error_out)) {
    return false;
  }
  if (!impl_->store->PutPayload(th_doc, v3::PayloadFormat::kArrowZst, ts, threshold_sha256_out,
                                error_out)) {
    return false;
  }

  const std::string ep_sha_unused = [&]() {
    Json p = {
        {"campaign_id", epoch_rec.campaign_id},
        {"threshold_epoch_id", new_epoch_id},
        {"hardware_threshold_policy", threshold_policy},
        {"active_threshold_file", epoch_rec.active_threshold_file},
        {"active_threshold_sha256",
         epoch_rec.active_threshold_sha256.empty() ? threshold_sha256_out
                                                   : epoch_rec.active_threshold_sha256},
        {"lkg_threshold_file", epoch_rec.lkg_threshold_file},
        {"lkg_threshold_sha256",
         epoch_rec.lkg_threshold_sha256.empty() ? threshold_sha256_out
                                                : epoch_rec.lkg_threshold_sha256},
        {"last_baseline_run_id", run_id},
        {"last_baseline_sha256",
         epoch_rec.last_baseline_sha256.empty() ? pedestal_sha256_out
                                                : epoch_rec.last_baseline_sha256},
        {"has_baseline_stats", epoch_rec.has_baseline_stats},
        {"median_mean_adc", epoch_rec.median_mean_adc},
        {"median_sigma_adc", epoch_rec.median_sigma_adc},
        {"observed_utc_ns", ts},
    };
    v3::ConditionMeta meta{};
    meta.author = "instrument_coordinator";
    meta.created_utc = FormatUtcRfc3339(ts);
    meta.detector_model = impl_->DetectorModelUnlocked();
    meta.pedigree = "CALIBRATED";
    meta.label = campaign_id;
    v3::ConditionDocument ep_doc;
    std::string sha, err;
    if (v3::ConditionDocument::FromJsonTreeString(kThresholdEpochPluginType,
                                                  kThresholdEpochSchemaId, meta, std::nullopt,
                                                  p.dump(), ep_doc, err) &&
        impl_->store->PutPayload(ep_doc, v3::PayloadFormat::kJsonZst, ts, sha, err)) {
      return sha;
    }
    return std::string{};
  }();

  v3::PromotionRecord promo{};
  promo.promotion_id = "promo-canary-0x04-" + (run_id.empty() ? std::string("run") : run_id) + "-" +
                       std::to_string(++g_promo_seq);
  promo.target_timeline = v3::kTimelineOnline;
  promo.source_kind = "automated_canary";
  promo.source_bundle_sha256 = threshold_sha256_out;
  promo.quality_grade = "QUALIFIED_PASS";
  promo.author = "instrument_coordinator";
  promo.reason = "0x04 canary passed; atomic commit of pedestal + threshold";
  promo.committed_utc_ns = ts;

  const std::int64_t mono_now = NowMonoNs();
  std::vector<v3::WindowInsertSpec> windows;
  auto make_win = [&](std::string_view ctype, const std::string& sha) {
    v3::WindowInsertSpec w{};
    w.condition_type = std::string(ctype);
    w.timeline = v3::kTimelineOnline;
    w.valid_from_ns = ts;
    w.valid_to_ns = std::nullopt;
    w.is_epoch_promotion = true;
    w.epoch_id = std::max<std::uint64_t>(1U, new_epoch_id);
    w.payload_sha256 = sha;
    w.promotion_id = promo.promotion_id;
    w.boot_session_seq = impl_->boot_session.boot_session_seq;
    w.observed_mono_ns = mono_now;
    w.clock_quality = v3::ClockQuality::kSyncedNtp;
    w.committed_utc_ns = ts;
    w.source_run_id = run_id;
    w.campaign_id = campaign_id;
    w.author = "instrument_coordinator";
    return w;
  };
  windows.push_back(make_win(v3::PlanarPedestal::kTypeId, pedestal_sha256_out));
  windows.push_back(make_win(v3::PlanarTriggerThreshold::kTypeId, threshold_sha256_out));

  if (!impl_->store->RecordPromotionAndWindows(promo, windows, error_out)) {
    return false;
  }
  if (!impl_->store->CheckpointWal(false, error_out)) {
    return false;
  }
  // Persist epoch ledger alongside atomic SQLite commit.
  const fs::path ledger_path = fs::path(impl_->store_dir) / "threshold_epoch_ledger.json";
  Json root = Json::object();
  if (fs::exists(ledger_path)) {
    std::string existing, read_err;
    if (ReadFileBytes(ledger_path.string(), existing, read_err)) {
      try {
        root = Json::parse(existing);
      } catch (...) {
        root = Json::object();
      }
    }
  }
  if (!root.is_object()) root = Json::object();
  if (!root.contains("campaigns") || !root["campaigns"].is_object()) root["campaigns"] = Json::object();
  const std::string key = campaign_id.empty() ? std::string("default") : campaign_id;
  Json p = {
      {"campaign_id", epoch_rec.campaign_id.empty() ? campaign_id : epoch_rec.campaign_id},
      {"threshold_epoch_id", new_epoch_id},
      {"hardware_threshold_policy", threshold_policy},
      {"active_threshold_file", epoch_rec.active_threshold_file},
      {"active_threshold_sha256",
       epoch_rec.active_threshold_sha256.empty() ? threshold_sha256_out
                                                 : epoch_rec.active_threshold_sha256},
      {"lkg_threshold_file", epoch_rec.lkg_threshold_file},
      {"lkg_threshold_sha256",
       epoch_rec.lkg_threshold_sha256.empty() ? threshold_sha256_out
                                              : epoch_rec.lkg_threshold_sha256},
      {"last_baseline_run_id", run_id},
      {"last_baseline_sha256",
       epoch_rec.last_baseline_sha256.empty() ? pedestal_sha256_out
                                              : epoch_rec.last_baseline_sha256},
      {"has_baseline_stats", epoch_rec.has_baseline_stats},
      {"median_mean_adc", epoch_rec.median_mean_adc},
      {"median_sigma_adc", epoch_rec.median_sigma_adc},
      {"last_run_id", run_id},
      {"observed_utc_ns", ts},
  };
  root["latest"] = p;
  root["campaigns"][key] = p;
  const fs::path tmp_path = fs::path(impl_->store_dir) / "threshold_epoch_ledger.json.tmp";
  std::ofstream ofs(tmp_path, std::ios::binary | std::ios::trunc);
  if (ofs.is_open()) {
    const std::string payload = root.dump(2) + "\n";
    ofs.write(payload.data(), static_cast<std::streamsize>(payload.size()));
    ofs.close();
    std::error_code ec;
    fs::rename(tmp_path, ledger_path, ec);
  }
  impl_->RefreshCachedSummaryUnlocked();
  return true;
}

bool ConditionsBridge::RecordCanaryRollbackAudit(std::uint64_t lkg_epoch_id,
                                                 const std::string& campaign_id,
                                                 const std::string& run_id,
                                                 const std::string& lkg_threshold_sha256,
                                                 const std::string& reason,
                                                 std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  error_out.clear();
  if (!impl_->store) {
    error_out = "ConditionsBridge is not open";
    return false;
  }
  const std::int64_t ts = impl_->NextMonotonicUtcNsUnlocked(NowUtcNs());
  v3::PromotionRecord promo{};
  promo.promotion_id = "promo-canary-rb-" + (run_id.empty() ? std::string("run") : run_id) + "-" +
                       std::to_string(lkg_epoch_id) + "-" + std::to_string(++g_promo_seq);
  promo.target_timeline = v3::kTimelineOnline;
  promo.source_kind = "hardware_rollback_lkg";
  promo.source_bundle_sha256 = lkg_threshold_sha256;
  promo.quality_grade = "AUTO_REVERT_LKG";
  promo.author = "instrument_coordinator";
  promo.reason =
      reason.empty() ? "0x04 canary failed; restored LKG TriggerThresholdConfig" : reason;
  if (!campaign_id.empty()) {
    promo.reason += " (campaign=" + campaign_id + ", lkg_epoch=" +
                    std::to_string(lkg_epoch_id) + ")";
  }
  promo.committed_utc_ns = ts;

  if (!impl_->store->RecordPromotionAndWindows(promo, {}, error_out)) {
    return false;
  }
  if (!impl_->store->CheckpointWal(false, error_out)) {
    return false;
  }
  impl_->RefreshCachedSummaryUnlocked();
  return true;
}

bool ConditionsBridge::ExportRunSnapshotZstd(const std::string& dest_zst_path,
                                             const std::string& run_id,
                                             std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  error_out.clear();
  if (!impl_->store) {
    error_out = "ConditionsBridge is not open";
    return false;
  }
  std::error_code ec;
  fs::create_directories(fs::path(dest_zst_path).parent_path(), ec);
  if (ec) {
    error_out = "failed to create run export dir: " + ec.message();
    return false;
  }
  if (!impl_->store->CheckpointWal(false, error_out)) {
    return false;
  }
  v3::BundleMetaRecord bmeta{};
  bmeta.target_station_id = impl_->station_id;
  bmeta.expected_channel_map_sha256 =
      impl_->ResolveOnlineShaUnlocked(v3::PlanarChannelMap::kTypeId);
  bmeta.expected_geometry_sha256 =
      impl_->ResolveOnlineShaUnlocked(v3::PlanarGeometry::kTypeId);
  bmeta.activation_policy = "offline_archive_only";
  bmeta.created_utc_ns = NowUtcNs();

  const std::string tmp_path = dest_zst_path + ".tmp." + std::to_string(++g_promo_seq);
  if (!impl_->store->ExportZstdBundleToFile(tmp_path, error_out, bmeta)) {
    fs::remove(tmp_path, ec);
    return false;
  }
  fs::rename(tmp_path, dest_zst_path, ec);
  if (ec) {
    fs::remove(tmp_path, ec);
    error_out = "failed atomic rename for run conditions snapshot (" + run_id + "): " +
                ec.message();
    return false;
  }
  return true;
}

bool ConditionsBridge::ExportBundleZstdBytes(std::vector<std::uint8_t>& zstd_bytes_out,
                                             std::string& error_out) const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  zstd_bytes_out.clear();
  error_out.clear();
  if (!impl_->store) {
    error_out = "ConditionsBridge is not open";
    return false;
  }
  v3::StationMetaRecord sm{};
  if (!impl_->store->ReadStationMeta(sm, error_out)) {
    return false;
  }
  v3::BundleMetaRecord bmeta{};
  bmeta.bundle_seq = std::max<std::uint64_t>(1U, sm.last_applied_bundle_seq + 1U);
  bmeta.target_station_id = sm.station_id.empty() ? impl_->station_id : sm.station_id;
  bmeta.expected_channel_map_sha256 =
      impl_->ResolveOnlineShaUnlocked(v3::PlanarChannelMap::kTypeId);
  bmeta.expected_geometry_sha256 =
      impl_->ResolveOnlineShaUnlocked(v3::PlanarGeometry::kTypeId);
  bmeta.activation_policy = "auto";
  bmeta.created_utc_ns = NowUtcNs();
  return impl_->store->ExportZstdBundle(zstd_bytes_out, error_out, bmeta);
}

bool ConditionsBridge::InspectCandidateBundle(
    const std::string& staged_bundle_path,
    const std::vector<std::uint8_t>& inline_zstd_bytes,
    bool& channel_map_changed_out,
    std::string& incoming_channel_map_sha_out,
    std::string& incoming_geometry_sha_out,
    std::uint64_t& bundle_seq_out,
    std::string& error_out,
    bool* is_conflict_out,
    bool force_downgrade) const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  channel_map_changed_out = false;
  incoming_channel_map_sha_out.clear();
  incoming_geometry_sha_out.clear();
  bundle_seq_out = 0U;
  error_out.clear();
  if (is_conflict_out != nullptr) {
    *is_conflict_out = false;
  }
  if (!impl_->store) {
    error_out = "ConditionsBridge is not open";
    return false;
  }

  std::unique_ptr<v3::SqliteConditionsStoreV3> bundle;
  if (!inline_zstd_bytes.empty()) {
    std::string_view sv(reinterpret_cast<const char*>(inline_zstd_bytes.data()),
                        inline_zstd_bytes.size());
    if (!v3::SqliteConditionsStoreV3::OpenInMemoryFromZstd(sv, bundle, error_out)) {
      return false;
    }
  } else if (!staged_bundle_path.empty()) {
    if (!ValidateStagedBundlePathUnlocked(staged_bundle_path, impl_->allowed_stage_roots, error_out)) {
      return false;
    }
    std::string zstd_storage;
    if (!OpenBundleFromStagedFile(staged_bundle_path, zstd_storage, bundle, error_out)) {
      return false;
    }
  } else {
    error_out = "neither staged_bundle_path nor inline_zstd_bytes supplied";
    return false;
  }

  if (!ValidateCandidateBundlePayloads(*bundle, error_out)) {
    return false;
  }

  v3::StationMetaRecord our_meta{};
  if (!impl_->store->ReadStationMeta(our_meta, error_out)) {
    if (error_out.empty()) error_out = "failed to read local cond_station_meta";
    return false;
  }
  std::optional<v3::BundleMetaRecord> bmeta;
  if (!bundle->ReadBundleMeta(bmeta, error_out) || !bmeta.has_value()) {
    if (is_conflict_out != nullptr) {
      *is_conflict_out = true;
    }
    if (error_out.empty()) {
      error_out = "bundle missing required cond_bundle_meta";
    }
    return false;
  }
  bundle_seq_out = bmeta->bundle_seq;
  if (bmeta->target_station_id.empty() || our_meta.station_id.empty() ||
      bmeta->target_station_id != our_meta.station_id) {
    if (is_conflict_out != nullptr) {
      *is_conflict_out = true;
    }
    error_out = "bundle target_station_id mismatch: expected '" + our_meta.station_id +
                "', got '" + bmeta->target_station_id + "'";
    return false;
  }
  if (!force_downgrade &&
      (bmeta->bundle_seq == 0U || bmeta->bundle_seq <= our_meta.last_applied_bundle_seq)) {
    if (is_conflict_out != nullptr) {
      *is_conflict_out = true;
    }
    error_out = "anti-rollback rejected bundle_seq=" + std::to_string(bmeta->bundle_seq) +
                " <= last_applied_bundle_seq=" +
                std::to_string(our_meta.last_applied_bundle_seq);
    return false;
  }
  if (bmeta->activation_policy == "controlled_quiesce_now") {
    channel_map_changed_out = true;
  }

  auto resolve_incoming = [&](std::string_view ct) -> std::string {
    for (const char* tl :
         {v3::kTimelineOnline, v3::kTimelineStaged, v3::kTimelineReconciled}) {
      std::optional<v3::EffectiveWindow> w;
      std::string err;
      if (bundle->Resolve(ct, tl, false, v3::kOpenEndedValidToNs - 1, w, err) && w.has_value()) {
        return w->payload_sha256;
      }
    }
    return {};
  };

  incoming_channel_map_sha_out = resolve_incoming(v3::PlanarChannelMap::kTypeId);
  incoming_geometry_sha_out = resolve_incoming(v3::PlanarGeometry::kTypeId);

  const std::string cur_ch_sha =
      impl_->ResolveOnlineShaUnlocked(v3::PlanarChannelMap::kTypeId);
  if (!incoming_channel_map_sha_out.empty() && incoming_channel_map_sha_out != cur_ch_sha) {
    channel_map_changed_out = true;
  }
  return true;
}

bool ConditionsBridge::ApplySync2Bundle(
    const std::string& staged_bundle_path,
    const std::vector<std::uint8_t>& inline_zstd_bytes,
    const std::string& author,
    const std::string& reason,
    bool force_downgrade,
    Sync2ApplySummary& out,
    std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  out = Sync2ApplySummary{};
  error_out.clear();
  if (!impl_->store) {
    error_out = "ConditionsBridge is not open";
    return false;
  }

  std::string zstd_storage;
  std::unique_ptr<v3::SqliteConditionsStoreV3> bundle;
  if (!inline_zstd_bytes.empty()) {
    zstd_storage.assign(reinterpret_cast<const char*>(inline_zstd_bytes.data()),
                        inline_zstd_bytes.size());
    if (!v3::SqliteConditionsStoreV3::OpenInMemoryFromZstd(zstd_storage, bundle, error_out)) {
      return false;
    }
  } else if (!staged_bundle_path.empty()) {
    if (!ValidateStagedBundlePathUnlocked(staged_bundle_path, impl_->allowed_stage_roots, error_out)) {
      return false;
    }
    if (!OpenBundleFromStagedFile(staged_bundle_path, zstd_storage, bundle, error_out)) {
      return false;
    }
  } else {
    error_out = "ApplySync2Bundle requires staged_bundle_path or inline_zstd_bytes";
    return false;
  }

  if (!ValidateCandidateBundlePayloads(*bundle, error_out)) {
    return false;
  }

  v3::StationMetaRecord our_meta{};
  if (!impl_->store->ReadStationMeta(our_meta, error_out)) {
    if (error_out.empty()) error_out = "failed to read local cond_station_meta";
    return false;
  }
  std::optional<v3::BundleMetaRecord> bmeta;
  if (!bundle->ReadBundleMeta(bmeta, error_out) || !bmeta.has_value()) {
    if (error_out.empty()) error_out = "bundle missing required cond_bundle_meta";
    return false;
  }
  out.bundle_seq = bmeta->bundle_seq;
  if (bmeta->target_station_id.empty() || our_meta.station_id.empty() ||
      bmeta->target_station_id != our_meta.station_id) {
    error_out = "bundle target_station_id mismatch: expected '" + our_meta.station_id +
                "', got '" + bmeta->target_station_id + "'";
    return false;
  }
  if (!force_downgrade &&
      (bmeta->bundle_seq == 0U || bmeta->bundle_seq <= our_meta.last_applied_bundle_seq)) {
    error_out = "anti-rollback rejected bundle_seq=" + std::to_string(bmeta->bundle_seq) +
                " <= last_applied_bundle_seq=" +
                std::to_string(our_meta.last_applied_bundle_seq);
    return false;
  }

  // Export exact LKG snapshot before mutation so probation auto-revert or rollback restores cleanly.
  const std::uint64_t prev_epoch = impl_->MaxOnlineEpochUnlocked();
  const std::string prev_ch_sha =
      impl_->ResolveOnlineShaUnlocked(v3::PlanarChannelMap::kTypeId);
  out.previous_epoch = prev_epoch;
  const std::string rollback_path =
      (fs::path(impl_->store_dir) /
       ("lkg_rollback_epoch_" + std::to_string(prev_epoch) + ".cond.db.zst"))
          .string();
  {
    v3::BundleMetaRecord lkg_meta{};
    lkg_meta.bundle_seq = std::max<std::uint64_t>(1U, our_meta.last_applied_bundle_seq);
    lkg_meta.target_station_id = our_meta.station_id;
    lkg_meta.activation_policy = "auto";
    lkg_meta.created_utc_ns = NowUtcNs();
    if (!impl_->store->ExportZstdBundleToFile(rollback_path, error_out, lkg_meta)) {
      return false;
    }
  }
  impl_->last_rollback_snapshot_zst_path = rollback_path;
  out.rollback_snapshot_zst_path = rollback_path;

  if (!zstd_storage.empty()) {
    (void)v3::Sha256Hex(zstd_storage, out.bundle_sha256);
    if (!impl_->store->AttachAndMergeBundleZstd(zstd_storage, error_out, force_downgrade)) {
      return false;
    }
  } else {
    std::string raw;
    if (ReadFileBytes(staged_bundle_path, raw, error_out)) {
      (void)v3::Sha256Hex(raw, out.bundle_sha256);
    }
    if (!impl_->store->AttachAndMergeBundle(staged_bundle_path, error_out, force_downgrade)) {
      return false;
    }
  }

  const std::int64_t ts = impl_->NextMonotonicUtcNsUnlocked(NowUtcNs());
  const std::uint64_t next_epoch = prev_epoch + 1U;
  std::vector<v3::WindowInsertSpec> new_online_windows;
  const std::string eff_author = author.empty() ? "sync2_worker" : author;
  const std::int64_t mono_now = NowMonoNs();

  const std::vector<std::string> candidate_types = {
      v3::PlanarChannelMap::kTypeId,
      v3::PlanarGeometry::kTypeId,
      v3::PlanarTriggerLogic::kTypeId,
      v3::PlanarPedestal::kTypeId,
      v3::PlanarTriggerThreshold::kTypeId,
      v3::PlanarAlignment::kTypeId,
      v3::PlanarChamberResponse::kTypeId,
      v3::StationImuMount::kTypeId,
      v3::StationExtrinsics::kTypeId,
  };

  for (const auto& ct : candidate_types) {
    std::optional<v3::EffectiveWindow> chosen;
    for (const char* tl :
         {v3::kTimelineOnline, v3::kTimelineStaged, v3::kTimelineReconciled}) {
      std::optional<v3::EffectiveWindow> w;
      std::string ignored;
      if (bundle->Resolve(ct, tl, false, v3::kOpenEndedValidToNs - 1, w, ignored) &&
          w.has_value()) {
        chosen = std::move(w);
        break;
      }
    }
    if (!chosen.has_value()) {
      continue;
    }
    if (ct == v3::PlanarChannelMap::kTypeId && chosen->payload_sha256 != prev_ch_sha) {
      out.channel_map_changed = true;
      out.needs_u2_quiesce = true;
    }
    v3::WindowInsertSpec w{};
    w.condition_type = ct;
    w.timeline = v3::kTimelineOnline;
    w.valid_from_ns = ts;
    w.valid_to_ns = std::nullopt;
    w.is_epoch_promotion = true;
    w.epoch_id = next_epoch;
    w.payload_sha256 = chosen->payload_sha256;
    w.boot_session_seq = impl_->boot_session.boot_session_seq;
    w.observed_mono_ns = mono_now;
    w.clock_quality = v3::ClockQuality::kSyncedNtp;
    w.committed_utc_ns = ts;
    w.author = eff_author;
    w.calibration_json =
        chosen->calibration_json.empty() ? "{}" : chosen->calibration_json;
    new_online_windows.push_back(std::move(w));
  }
  if (bmeta.has_value() && bmeta->activation_policy == "controlled_quiesce_now") {
    out.needs_u2_quiesce = true;
  }

  v3::PromotionRecord promo{};
  promo.promotion_id =
      "promo-sync2-bundle-" + std::to_string(next_epoch) + "-" + std::to_string(++g_promo_seq);
  promo.target_timeline = v3::kTimelineOnline;
  promo.source_kind = "remote_upgrade_bundle";
  promo.source_bundle_sha256 = out.bundle_sha256;
  promo.author = eff_author;
  promo.reason = reason.empty() ? "Apply Sync-2 conditions bundle" : reason;
  promo.committed_utc_ns = ts;
  for (auto& w : new_online_windows) {
    w.promotion_id = promo.promotion_id;
  }

  if (!new_online_windows.empty()) {
    if (!impl_->store->RecordPromotionAndWindows(promo, new_online_windows, error_out)) {
      return false;
    }
  }
  (void)impl_->store->CheckpointWal(false, error_out);

  out.ok = true;
  out.active_epoch = next_epoch;
  out.promotion_id = promo.promotion_id;
  out.active_channel_map_sha256 =
      impl_->ResolveOnlineShaUnlocked(v3::PlanarChannelMap::kTypeId);
  out.active_geometry_sha256 = impl_->ResolveOnlineShaUnlocked(v3::PlanarGeometry::kTypeId);
  out.active_pedestal_sha256 = impl_->ResolveOnlineShaUnlocked(v3::PlanarPedestal::kTypeId);
  out.active_threshold_sha256 =
      impl_->ResolveOnlineShaUnlocked(v3::PlanarTriggerThreshold::kTypeId);
  out.active_alignment_sha256 =
      impl_->ResolveOnlineShaUnlocked(v3::PlanarAlignment::kTypeId);
  impl_->RefreshCachedSummaryUnlocked();
  return true;
}

bool ConditionsBridge::RollbackToLastKnownGood(const std::string& author,
                                               const std::string& reason,
                                               std::uint64_t target_epoch_id,
                                               Sync2ApplySummary& out,
                                               std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  out = Sync2ApplySummary{};
  error_out.clear();
  if (!impl_->store) {
    error_out = "ConditionsBridge is not open";
    return false;
  }

  std::string snap_path = impl_->last_rollback_snapshot_zst_path;
  if (target_epoch_id > 0U) {
    const std::string cand =
        (fs::path(impl_->store_dir) /
         ("lkg_rollback_epoch_" + std::to_string(target_epoch_id) + ".cond.db.zst"))
            .string();
    if (fs::exists(cand)) {
      snap_path = cand;
    }
  }
  if (snap_path.empty() || !fs::exists(snap_path)) {
    // Scan directory for numerically latest lkg_rollback_epoch_<N>.cond.db.zst.
    std::error_code ec;
    std::string best_path;
    std::uint64_t best_epoch = 0U;
    bool has_best = false;
    constexpr std::string_view kPrefix = "lkg_rollback_epoch_";
    constexpr std::string_view kSuffix = ".cond.db.zst";
    for (const auto& entry : fs::directory_iterator(impl_->store_dir, ec)) {
      const std::string fname = entry.path().filename().string();
      if (fname.size() <= kPrefix.size() + kSuffix.size()) continue;
      if (fname.rfind(kPrefix, 0) != 0) continue;
      if (fname.compare(fname.size() - kSuffix.size(), kSuffix.size(), kSuffix) != 0) continue;
      const std::string digits =
          fname.substr(kPrefix.size(), fname.size() - kPrefix.size() - kSuffix.size());
      if (digits.empty() ||
          !std::all_of(digits.begin(), digits.end(),
                       [](unsigned char c) { return std::isdigit(c) != 0; })) {
        continue;
      }
      try {
        const std::uint64_t ep = std::stoull(digits);
        if (!has_best || ep > best_epoch) {
          has_best = true;
          best_epoch = ep;
          best_path = entry.path().string();
        }
      } catch (...) {
        continue;
      }
    }
    snap_path = best_path;
  }

  if (snap_path.empty() || !fs::exists(snap_path)) {
    // Fallback: try reverting latest online promotion.
    std::vector<v3::PromotionRecord> promos;
    if (impl_->store->ListPromotions(1U, promos, error_out) && !promos.empty()) {
      std::string rev_id;
      if (!v3::ConditionsEditor::RevertPromotion(*impl_->store, promos.front().promotion_id,
                                                author.empty() ? "watchdog" : author,
                                                reason.empty() ? "rollback_lkg" : reason,
                                                rev_id, error_out)) {
        return false;
      }
      out.ok = true;
      out.promotion_id = rev_id;
      out.active_epoch = impl_->MaxOnlineEpochUnlocked();
      out.active_channel_map_sha256 =
          impl_->ResolveOnlineShaUnlocked(v3::PlanarChannelMap::kTypeId);
      out.active_geometry_sha256 =
          impl_->ResolveOnlineShaUnlocked(v3::PlanarGeometry::kTypeId);
      out.active_pedestal_sha256 =
          impl_->ResolveOnlineShaUnlocked(v3::PlanarPedestal::kTypeId);
      out.active_threshold_sha256 =
          impl_->ResolveOnlineShaUnlocked(v3::PlanarTriggerThreshold::kTypeId);
      out.active_alignment_sha256 =
          impl_->ResolveOnlineShaUnlocked(v3::PlanarAlignment::kTypeId);
      return true;
    }
    error_out = "no LKG rollback snapshot or prior promotion available";
    return false;
  }

  std::string bytes;
  if (!ReadFileBytes(snap_path, bytes, error_out)) {
    return false;
  }
  std::unique_ptr<v3::SqliteConditionsStoreV3> lkg;
  if (!v3::SqliteConditionsStoreV3::OpenInMemoryFromZstd(bytes, lkg, error_out)) {
    return false;
  }

  const std::uint64_t prev_epoch = impl_->MaxOnlineEpochUnlocked();
  out.previous_epoch = prev_epoch;
  const std::uint64_t restored_epoch =
      (target_epoch_id > 0U) ? target_epoch_id : (prev_epoch > 1U ? prev_epoch - 1U : 1U);
  const std::int64_t ts = impl_->NextMonotonicUtcNsUnlocked(NowUtcNs());
  const std::int64_t mono_now = NowMonoNs();
  const std::string eff_author = author.empty() ? "sync2_rollback" : author;

  if (!impl_->store->AttachAndMergeBundleZstd(bytes, error_out, /*ignore_anti_rollback=*/true)) {
    return false;
  }

  std::vector<v3::WindowInsertSpec> restored_windows;
  for (const auto& ct : {std::string(v3::PlanarChannelMap::kTypeId),
                         std::string(v3::PlanarGeometry::kTypeId),
                         std::string(v3::PlanarTriggerLogic::kTypeId),
                         std::string(v3::PlanarPedestal::kTypeId),
                         std::string(v3::PlanarTriggerThreshold::kTypeId),
                         std::string(v3::PlanarAlignment::kTypeId),
                         std::string(v3::PlanarChamberResponse::kTypeId),
                         std::string(v3::StationImuMount::kTypeId),
                         std::string(v3::StationExtrinsics::kTypeId)}) {
    std::optional<v3::EffectiveWindow> w;
    std::string ignored;
    if (lkg->Resolve(ct, v3::kTimelineOnline, false, v3::kOpenEndedValidToNs - 1, w, ignored) &&
        w.has_value()) {
      v3::WindowInsertSpec ins{};
      ins.condition_type = ct;
      ins.timeline = v3::kTimelineOnline;
      ins.valid_from_ns = ts;
      ins.valid_to_ns = std::nullopt;
      ins.is_epoch_promotion = true;
      ins.epoch_id = (w->epoch_id > 0U) ? w->epoch_id : restored_epoch;
      ins.payload_sha256 = w->payload_sha256;
      ins.boot_session_seq = impl_->boot_session.boot_session_seq;
      ins.observed_mono_ns = mono_now;
      ins.clock_quality = v3::ClockQuality::kSyncedNtp;
      ins.committed_utc_ns = ts;
      ins.author = eff_author;
      ins.calibration_json = w->calibration_json.empty() ? "{}" : w->calibration_json;
      restored_windows.push_back(std::move(ins));
    }
  }

  v3::PromotionRecord promo{};
  promo.promotion_id = "promo-rollback-lkg-" + std::to_string(ts) + "-" + std::to_string(++g_promo_seq);
  promo.target_timeline = v3::kTimelineOnline;
  promo.source_kind =
      (reason.find("watchdog_auto_revert") != std::string::npos) ? "watchdog_auto_revert"
                                                                 : "hardware_rollback_lkg";
  promo.quality_grade = "AUTO_REVERT_LKG";
  promo.author = eff_author;
  promo.reason = reason.empty() ? "Rollback to LKG snapshot" : reason;
  promo.committed_utc_ns = ts;
  for (auto& w : restored_windows) {
    w.promotion_id = promo.promotion_id;
  }

  if (!restored_windows.empty()) {
    if (!impl_->store->RecordPromotionAndWindows(promo, restored_windows, error_out)) {
      return false;
    }
  }
  (void)impl_->store->CheckpointWal(false, error_out);

  out.ok = true;
  out.active_epoch = restored_epoch;
  out.promotion_id = promo.promotion_id;
  out.rollback_snapshot_zst_path = snap_path;
  out.active_channel_map_sha256 =
      impl_->ResolveOnlineShaUnlocked(v3::PlanarChannelMap::kTypeId);
  out.active_geometry_sha256 = impl_->ResolveOnlineShaUnlocked(v3::PlanarGeometry::kTypeId);
  out.active_pedestal_sha256 = impl_->ResolveOnlineShaUnlocked(v3::PlanarPedestal::kTypeId);
  out.active_threshold_sha256 =
      impl_->ResolveOnlineShaUnlocked(v3::PlanarTriggerThreshold::kTypeId);
  out.active_alignment_sha256 =
      impl_->ResolveOnlineShaUnlocked(v3::PlanarAlignment::kTypeId);
  impl_->RefreshCachedSummaryUnlocked();
  return true;
}

bool ConditionsBridge::ExportOnlineTypeToCondEcsv(std::string_view condition_type,
                                                  const std::string& out_path,
                                                  std::string& sha256_out,
                                                  std::string& error_out) const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  sha256_out.clear();
  error_out.clear();
  if (!impl_->store) {
    error_out = "ConditionsBridge is not open";
    return false;
  }
  if (out_path.empty()) {
    error_out = "ExportOnlineTypeToCondEcsv out_path must not be empty";
    return false;
  }
  std::optional<v3::EffectiveWindow> w;
  if (!impl_->store->Resolve(condition_type, v3::kTimelineOnline, false,
                             v3::kOpenEndedValidToNs - 1, w, error_out) ||
      !w.has_value()) {
    if (error_out.empty()) {
      error_out = "no active online window for condition_type '" +
                  std::string(condition_type) + "'";
    }
    return false;
  }
  v3::ConditionDocument doc;
  if (!impl_->store->LoadDocument(w->payload_sha256, w->calibration_json, doc, error_out)) {
    return false;
  }
  std::string ecsv_text;
  if (!v3::FormatCondEcsv(doc, ecsv_text, error_out)) {
    return false;
  }
  std::error_code ec;
  const fs::path dst(out_path);
  if (dst.has_parent_path()) {
    fs::create_directories(dst.parent_path(), ec);
    if (ec) {
      error_out = "failed to create parent directory for ECSV export: " + ec.message();
      return false;
    }
  }
  const fs::path tmp = dst.string() + ".tmp." + std::to_string(++g_promo_seq);
  {
    std::ofstream ofs(tmp, std::ios::binary | std::ios::trunc);
    if (!ofs.is_open()) {
      error_out = "failed to open ECSV export temp file: " + tmp.string();
      return false;
    }
    ofs.write(ecsv_text.data(), static_cast<std::streamsize>(ecsv_text.size()));
    ofs.flush();
    if (!ofs.good()) {
      error_out = "failed writing ECSV export temp file: " + tmp.string();
      return false;
    }
  }
  fs::rename(tmp, dst, ec);
  if (ec) {
    fs::remove(tmp, ec);
    error_out = "failed committing ECSV export file: " + ec.message();
    return false;
  }
  sha256_out = w->payload_sha256;
  return true;
}

bool ConditionsBridge::QuerySummary(ConditionsSummaryDto& out, std::string& error_out) const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  error_out.clear();
  if (!impl_->store) {
    error_out = "ConditionsBridge is not open";
    return false;
  }
  impl_->PopulateSummaryUnlocked(out);
  {
    std::lock_guard<std::mutex> clk(impl_->summary_cache_mu);
    impl_->cached_summary = out;
  }
  return true;
}

void ConditionsBridge::QuerySummaryFast(ConditionsSummaryDto& out) const noexcept {
  std::lock_guard<std::mutex> clk(impl_->summary_cache_mu);
  out = impl_->cached_summary;
}

void ConditionsBridge::RefreshSummary() {
  std::lock_guard<std::mutex> lk(impl_->mu);
  if (impl_->store) {
    impl_->RefreshCachedSummaryUnlocked();
  }
}

void ConditionsBridge::SetAllowedStageRoots(std::vector<std::string> roots) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  impl_->allowed_stage_roots.clear();
  for (auto& r : roots) {
    if (!r.empty() && std::find(impl_->allowed_stage_roots.begin(),
                                impl_->allowed_stage_roots.end(), r) ==
                          impl_->allowed_stage_roots.end()) {
      impl_->allowed_stage_roots.push_back(std::move(r));
    }
  }
  if (!impl_->store_dir.empty() &&
      std::find(impl_->allowed_stage_roots.begin(), impl_->allowed_stage_roots.end(),
                impl_->store_dir) == impl_->allowed_stage_roots.end()) {
    impl_->allowed_stage_roots.push_back(impl_->store_dir);
  }
}

bool ConditionsBridge::IsStagedBundlePathAllowed(const std::string& staged_bundle_path,
                                                 std::string& error_out) const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  return ValidateStagedBundlePathUnlocked(staged_bundle_path, impl_->allowed_stage_roots,
                                          error_out);
}

bool ConditionsBridge::UpdateUncommissionedStationId(const std::string& station_id,
                                                     std::string& error_out) {
  std::lock_guard<std::mutex> lk(impl_->mu);
  error_out.clear();
  if (!impl_->store || impl_->db_path.empty()) {
    error_out = "ConditionsBridge is not open";
    return false;
  }
  if (station_id.empty()) {
    error_out = "station_id must not be empty";
    return false;
  }
  ConditionsSummaryDto cur{};
  impl_->PopulateSummaryUnlocked(cur);
  v3::StationMetaRecord sm{};
  if (!impl_->store->ReadStationMeta(sm, error_out)) {
    return false;
  }
  if (cur.planar_online_window_count > 0U || sm.last_applied_bundle_seq > 0U) {
    if (sm.station_id == station_id) {
      impl_->station_id = station_id;
      return true;
    }
    error_out = "cannot update station_id on already-commissioned conditions store";
    return false;
  }
  if (sm.station_id == station_id) {
    impl_->station_id = station_id;
    return true;
  }
  sqlite3* raw_db = nullptr;
  if (sqlite3_open_v2(impl_->db_path.c_str(), &raw_db, SQLITE_OPEN_READWRITE, nullptr) !=
          SQLITE_OK ||
      raw_db == nullptr) {
    error_out = std::string("sqlite3_open_v2 failed: ") + (raw_db ? sqlite3_errmsg(raw_db) : "oom");
    if (raw_db) sqlite3_close(raw_db);
    return false;
  }
  sqlite3_busy_timeout(raw_db, 5000);
  sqlite3_stmt* stmt = nullptr;
  if (sqlite3_prepare_v2(raw_db, "UPDATE cond_station_meta SET station_id = ?1;", -1, &stmt,
                         nullptr) != SQLITE_OK) {
    error_out = std::string("sqlite3_prepare_v2 failed: ") + sqlite3_errmsg(raw_db);
    sqlite3_close(raw_db);
    return false;
  }
  sqlite3_bind_text(stmt, 1, station_id.c_str(), static_cast<int>(station_id.size()),
                    SQLITE_TRANSIENT);
  const int step_rc = sqlite3_step(stmt);
  sqlite3_finalize(stmt);
  if (step_rc != SQLITE_DONE) {
    error_out = std::string("sqlite3_step failed: ") + sqlite3_errmsg(raw_db);
    sqlite3_close(raw_db);
    return false;
  }
  sqlite3_close(raw_db);
  impl_->station_id = station_id;
  return true;
}

std::uint64_t ConditionsBridge::gas_gain_iovs_written() const noexcept {
  return impl_->gas_gain_iovs_written.load(std::memory_order_acquire);
}

std::uint64_t ConditionsBridge::attitude_iovs_written() const noexcept {
  return impl_->attitude_iovs_written.load(std::memory_order_acquire);
}

std::uint64_t ConditionsBridge::extrinsics_iovs_written() const noexcept {
  return impl_->extrinsics_iovs_written.load(std::memory_order_acquire);
}

std::uint64_t ConditionsBridge::context_iovs_written() const noexcept {
  return impl_->context_iovs_written.load(std::memory_order_acquire);
}

std::string ConditionsBridge::store_dir() const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  return impl_->store_dir;
}

std::string ConditionsBridge::store_path() const {
  std::lock_guard<std::mutex> lk(impl_->mu);
  return impl_->db_path;
}

std::string ConditionsBridge::ComputeSha256Hex(std::string_view data) {
  std::string hex;
  if (v3::Sha256Hex(data, hex)) {
    return hex;
  }
  return {};
}

}  // namespace muon::instrument
