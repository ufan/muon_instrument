#include "muon/regime/tbm_replay.hh"

#include <time.h>

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <optional>
#include <sstream>
#include <string_view>
#include <unordered_map>
#include <utility>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <nlohmann/json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::regime {

namespace {

using Json = nlohmann::json;

std::string_view TrimSv(std::string_view sv) noexcept {
  while (!sv.empty() && (sv.front() == ' ' || sv.front() == '\t' || sv.front() == '\r' ||
                         sv.front() == '\n')) {
    sv.remove_prefix(1U);
  }
  while (!sv.empty() && (sv.back() == ' ' || sv.back() == '\t' || sv.back() == '\r' ||
                         sv.back() == '\n')) {
    sv.remove_suffix(1U);
  }
  return sv;
}

std::string LowerCopy(std::string_view sv) {
  std::string out(sv);
  for (char& ch : out) {
    ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
  }
  return out;
}

std::optional<std::uint64_t> ParseUtcNsFromBjtOrIso(std::string_view text) {
  const std::string_view s = TrimSv(text);
  if (s.empty()) return std::nullopt;

  int y = 0;
  int mo = 0;
  int d = 0;
  int hh = 0;
  int mm = 0;
  int ss = 0;
  if (std::sscanf(std::string(s).c_str(), "%d-%d-%d %d:%d:%d", &y, &mo, &d, &hh, &mm, &ss) != 6 &&
      std::sscanf(std::string(s).c_str(), "%d-%d-%dT%d:%d:%d", &y, &mo, &d, &hh, &mm, &ss) != 6) {
    return std::nullopt;
  }
  std::uint64_t subsec_ns = 0ULL;
  const std::size_t dot = s.find('.');
  if (dot != std::string_view::npos) {
    std::size_t end_digits = dot + 1U;
    std::uint64_t scale = 100000000ULL;
    while (end_digits < s.size() && std::isdigit(static_cast<unsigned char>(s[end_digits]))) {
      if (scale >= 1ULL) {
        subsec_ns += static_cast<std::uint64_t>(s[end_digits] - '0') * scale;
        scale /= 10ULL;
      }
      ++end_digits;
    }
  }

  std::tm tm_val{};
  tm_val.tm_year = y - 1900;
  tm_val.tm_mon = mo - 1;
  tm_val.tm_mday = d;
  tm_val.tm_hour = hh;
  tm_val.tm_min = mm;
  tm_val.tm_sec = ss;
  tm_val.tm_isdst = 0;
  const std::int64_t epoch_sec = static_cast<std::int64_t>(::timegm(&tm_val));
  if (epoch_sec < 0) return std::nullopt;

  const std::size_t zpos = s.find('Z');
  const bool has_t = s.find('T') != std::string_view::npos;
  std::int64_t tz_offset_sec = has_t && zpos != std::string_view::npos ? 0LL : (8LL * 3600LL);
  if (has_t && zpos == std::string_view::npos) {
    const std::size_t tpos = s.find('T');
    const std::size_t plus = s.find('+', tpos);
    const std::size_t minus = s.find('-', tpos);
    const std::size_t off_pos = (plus != std::string_view::npos) ? plus : minus;
    if (off_pos != std::string_view::npos) {
      int oh = 0;
      int om = 0;
      if (std::sscanf(std::string(s.substr(off_pos + 1U)).c_str(), "%2d:%2d", &oh, &om) >= 1) {
        tz_offset_sec = static_cast<std::int64_t>(oh) * 3600LL +
                        static_cast<std::int64_t>(om) * 60LL;
        if (s[off_pos] == '-') tz_offset_sec = -tz_offset_sec;
      }
    } else {
      tz_offset_sec = 0LL;
    }
  }
  const std::int64_t utc_sec = epoch_sec - tz_offset_sec;
  if (utc_sec < 0) return std::nullopt;
  return static_cast<std::uint64_t>(utc_sec) * 1000000000ULL + subsec_ns;
}

std::optional<std::uint64_t> NormalizeEpochNumberToNs(double num) noexcept {
  if (!std::isfinite(num) || num <= 0.0) return std::nullopt;
  if (num < 1.0e11) {
    return static_cast<std::uint64_t>(std::llround(num * 1.0e9));
  }
  if (num < 1.0e14) {
    return static_cast<std::uint64_t>(std::llround(num * 1.0e6));
  }
  if (num < 1.0e17) {
    return static_cast<std::uint64_t>(std::llround(num * 1.0e3));
  }
  return static_cast<std::uint64_t>(std::llround(num));
}

std::optional<std::uint64_t> ExtractTimestampNsFromJsonValue(const Json& val) {
  if (val.is_number()) {
    return NormalizeEpochNumberToNs(val.get<double>());
  }
  if (val.is_string()) {
    const std::string s = std::string(TrimSv(val.get<std::string>()));
    if (s.empty()) return std::nullopt;
    if (auto dt = ParseUtcNsFromBjtOrIso(s)) {
      return dt;
    }
    try {
      const double d = std::stod(s);
      return NormalizeEpochNumberToNs(d);
    } catch (...) {
      return std::nullopt;
    }
  }
  return std::nullopt;
}

bool JsonObjectIsValidFlag(const Json& j) noexcept {
  if (j.contains("is_valid")) {
    const auto& v = j["is_valid"];
    if (v.is_boolean() && !v.get<bool>()) return false;
    if (v.is_number_integer() && v.get<std::int64_t>() == 0) return false;
  }
  if (j.contains("valid")) {
    const auto& v = j["valid"];
    if (v.is_boolean() && !v.get<bool>()) return false;
    if (v.is_number_integer() && v.get<std::int64_t>() == 0) return false;
  }
  return true;
}

std::vector<std::string> SplitCsvLineSimple(const std::string& line) {
  std::vector<std::string> cols;
  std::string cur;
  bool in_quotes = false;
  for (std::size_t i = 0; i < line.size(); ++i) {
    const char ch = line[i];
    if (ch == '"') {
      if (in_quotes && i + 1U < line.size() && line[i + 1U] == '"') {
        cur.push_back('"');
        ++i;
      } else {
        in_quotes = !in_quotes;
      }
    } else if (ch == ',' && !in_quotes) {
      cols.push_back(std::move(cur));
      cur.clear();
    } else {
      cur.push_back(ch);
    }
  }
  cols.push_back(std::move(cur));
  return cols;
}

std::optional<TbmReplayRecord> ParseJsonRecord(const Json& item) {
  if (!item.is_object() || !JsonObjectIsValidFlag(item)) {
    return std::nullopt;
  }
  std::optional<std::uint64_t> ts_ns;
  for (const char* k :
       {"start_timestamp", "timestamp", "event_time_utc_ns", "time", "bjt_time", "created_at"}) {
    if (item.contains(k)) {
      ts_ns = ExtractTimestampNsFromJsonValue(item[k]);
      if (ts_ns) break;
    }
  }
  if (!ts_ns && item.contains("shield_raw") && item["shield_raw"].is_string()) {
    auto raw_j = Json::parse(item["shield_raw"].get<std::string>(), nullptr, false);
    if (raw_j.is_object() && raw_j.contains("CURRENT_TIME")) {
      ts_ns = ExtractTimestampNsFromJsonValue(raw_j["CURRENT_TIME"]);
    }
  }
  if (!ts_ns) {
    return std::nullopt;
  }

  TbmReplayRecord rec{};
  rec.recorded_utc_ns = *ts_ns;
  if (item.contains("stop_timestamp")) {
    if (auto end_ns = ExtractTimestampNsFromJsonValue(item["stop_timestamp"])) {
      rec.end_recorded_utc_ns = *end_ns;
    }
  } else if (item.contains("end_utc_ns")) {
    if (auto end_ns = ExtractTimestampNsFromJsonValue(item["end_utc_ns"])) {
      rec.end_recorded_utc_ns = *end_ns;
    }
  }
  if (item.contains("device_id") && item["device_id"].is_number_integer()) {
    rec.source_id = "tbm-device-" + std::to_string(item["device_id"].get<std::int64_t>());
  }
  rec.payload_json = item.dump(-1, ' ', false, Json::error_handler_t::replace);
  return rec;
}

}  // namespace

void TbmReplaySource::Clear() {
  records_.clear();
  next_index_ = 0U;
}

void TbmReplaySource::AddRecord(TbmReplayRecord rec) { records_.push_back(std::move(rec)); }

void TbmReplaySource::Sort() {
  std::stable_sort(records_.begin(), records_.end(),
                   [](const TbmReplayRecord& a, const TbmReplayRecord& b) {
                     return a.recorded_utc_ns < b.recorded_utc_ns;
                   });
}

bool TbmReplaySource::LoadFromFile(const std::string& path, std::string& error_out) {
  std::ifstream ifs(path);
  if (!ifs.is_open()) {
    error_out = "failed to open TBM replay file: " + path;
    return false;
  }
  std::ostringstream ss;
  ss << ifs.rdbuf();
  std::string content = ss.str();
  if (content.size() >= 3U && static_cast<unsigned char>(content[0]) == 0xEFU &&
      static_cast<unsigned char>(content[1]) == 0xBBU &&
      static_cast<unsigned char>(content[2]) == 0xBFU) {
    content.erase(0, 3U);
  }
  const std::string_view trimmed = TrimSv(content);
  if (trimmed.empty()) {
    Clear();
    return true;
  }

  std::vector<TbmReplayRecord> loaded;
  const std::string ext = LowerCopy(std::filesystem::path(path).extension().string());
  if (trimmed.front() == '[' || (ext == ".json" && trimmed.front() == '{')) {
    Json root;
    try {
      root = Json::parse(trimmed);
    } catch (const std::exception& ex) {
      error_out = std::string("failed to parse TBM JSON: ") + ex.what();
      return false;
    }
    if (root.is_array()) {
      for (const auto& item : root) {
        if (auto rec = ParseJsonRecord(item)) {
          loaded.push_back(std::move(*rec));
        }
      }
    } else if (root.is_object()) {
      if (root.contains("records") && root["records"].is_array()) {
        for (const auto& item : root["records"]) {
          if (auto rec = ParseJsonRecord(item)) {
            loaded.push_back(std::move(*rec));
          }
        }
      } else if (auto rec = ParseJsonRecord(root)) {
        loaded.push_back(std::move(*rec));
      }
    }
  } else if (trimmed.front() == '{') {
    std::istringstream lines(content);
    std::string line;
    while (std::getline(lines, line)) {
      const std::string_view lv = TrimSv(line);
      if (lv.empty() || lv.front() == '#') continue;
      auto j = Json::parse(lv, nullptr, false);
      if (!j.is_discarded()) {
        if (auto rec = ParseJsonRecord(j)) {
          loaded.push_back(std::move(*rec));
        }
      }
    }
  } else {
    // CSV schema (export with time/timestamp + shield_state/ring_number/chainage_m).
    std::istringstream lines(content);
    std::string hdr_line;
    while (std::getline(lines, hdr_line)) {
      const std::string_view hv = TrimSv(hdr_line);
      if (!hv.empty() && hv.front() != '#') break;
    }
    const auto hdr_cols = SplitCsvLineSimple(hdr_line);
    std::unordered_map<std::string, int> hdr;
    for (std::size_t i = 0; i < hdr_cols.size(); ++i) {
      hdr.emplace(LowerCopy(TrimSv(hdr_cols[i])), static_cast<int>(i));
    }
    auto find_col = [&](std::initializer_list<const char*> names) -> int {
      for (const char* nm : names) {
        auto it = hdr.find(nm);
        if (it != hdr.end()) return it->second;
      }
      return -1;
    };
    const int c_ts =
        find_col({"utc_time", "event_time_utc", "iso_time", "time", "timestamp", "bjt_time",
                  "start_timestamp"});
    const int c_state = find_col({"tbm_shield_state", "shield_state", "state"});
    const int c_ring = find_col({"tbm_ring_no", "ring_number", "ring_no"});
    const int c_chain = find_col({"tbm_chainage_m", "chainage_m", "mileage", "real_mileage"});
    if (c_ts < 0) {
      error_out = "TBM CSV missing timestamp column in " + path;
      return false;
    }
    std::string row_line;
    while (std::getline(lines, row_line)) {
      const std::string_view rv = TrimSv(row_line);
      if (rv.empty() || rv.front() == '#') continue;
      const auto row = SplitCsvLineSimple(row_line);
      if (static_cast<std::size_t>(c_ts) >= row.size()) continue;
      const auto ts_ns = ParseUtcNsFromBjtOrIso(row[static_cast<std::size_t>(c_ts)]);
      if (!ts_ns) continue;

      Json payload = Json::object();
      bool has_any = false;
      if (c_state >= 0 && static_cast<std::size_t>(c_state) < row.size()) {
        const std::string st(TrimSv(row[static_cast<std::size_t>(c_state)]));
        if (!st.empty() && st != "null" && st != "NULL" && st != "None") {
          payload["shield_state"] = st;
          has_any = true;
        }
      }
      if (c_ring >= 0 && static_cast<std::size_t>(c_ring) < row.size()) {
        const std::string rs(TrimSv(row[static_cast<std::size_t>(c_ring)]));
        if (!rs.empty() && rs != "null" && rs != "NULL") {
          try {
            payload["ring_no"] = static_cast<std::int64_t>(std::llround(std::stod(rs)));
            has_any = true;
          } catch (...) {
          }
        }
      }
      if (c_chain >= 0 && static_cast<std::size_t>(c_chain) < row.size()) {
        const std::string cs(TrimSv(row[static_cast<std::size_t>(c_chain)]));
        if (!cs.empty() && cs != "null" && cs != "NULL") {
          try {
            payload["chainage_m"] = std::stod(cs);
            has_any = true;
          } catch (...) {
          }
        }
      }
      if (has_any) {
        TbmReplayRecord rec{};
        rec.recorded_utc_ns = *ts_ns;
        rec.source_id = "tbm-csv";
        rec.payload_json = payload.dump(-1, ' ', false, Json::error_handler_t::replace);
        loaded.push_back(std::move(rec));
      }
    }
  }

  records_ = std::move(loaded);
  Sort();
  next_index_ = 0U;
  return true;
}

void TbmReplaySource::SeekToRecordedUtcNs(std::uint64_t recorded_utc_ns) {
  if (records_.empty()) {
    next_index_ = 0U;
    return;
  }
  auto it = std::upper_bound(
      records_.begin(), records_.end(), recorded_utc_ns,
      [](std::uint64_t t, const TbmReplayRecord& r) { return t < r.recorded_utc_ns; });
  if (it == records_.begin()) {
    next_index_ = 0U;
  } else {
    // Include the active record covering recorded_utc_ns on next CollectUpTo call.
    next_index_ = static_cast<std::size_t>(std::distance(records_.begin(), it) - 1);
  }
}

std::vector<SignalObservation> TbmReplaySource::CollectUpTo(
    std::uint64_t recorded_cursor_utc_ns,
    bool rebased,
    std::uint64_t recorded_origin_utc_ns,
    std::uint64_t rebase_origin_utc_ns) {
  std::vector<SignalObservation> out;
  auto map_ts = [&](std::uint64_t rec_ns) noexcept -> std::uint64_t {
    if (!rebased || rebase_origin_utc_ns == 0ULL) {
      return rec_ns;
    }
    const std::uint64_t delta =
        (rec_ns >= recorded_origin_utc_ns) ? (rec_ns - recorded_origin_utc_ns) : 0ULL;
    return rebase_origin_utc_ns + delta;
  };

  while (next_index_ < records_.size() &&
         records_[next_index_].recorded_utc_ns <= recorded_cursor_utc_ns) {
    const auto& r = records_[next_index_];
    const std::uint64_t mapped_ts = map_ts(r.recorded_utc_ns);
    SignalObservation obs{};
    obs.source_id = r.source_id;
    obs.origin_tier = OriginTier::kOfficialLog;
    obs.event_time_utc_ns = mapped_ts;
    obs.ingested_at_utc_ns = mapped_ts;
    if (r.end_recorded_utc_ns > 0ULL && rebased && rebase_origin_utc_ns > 0ULL) {
      auto j = Json::parse(r.payload_json, nullptr, false);
      if (j.is_object()) {
        j["end_utc_ns"] = map_ts(r.end_recorded_utc_ns);
        obs.payload_json = j.dump(-1, ' ', false, Json::error_handler_t::replace);
      } else {
        obs.payload_json = r.payload_json;
      }
    } else if (r.end_recorded_utc_ns > 0ULL) {
      auto j = Json::parse(r.payload_json, nullptr, false);
      if (j.is_object() && !j.contains("end_utc_ns")) {
        j["end_utc_ns"] = r.end_recorded_utc_ns;
        obs.payload_json = j.dump(-1, ' ', false, Json::error_handler_t::replace);
      } else {
        obs.payload_json = r.payload_json;
      }
    } else {
      obs.payload_json = r.payload_json;
    }
    out.push_back(std::move(obs));
    ++next_index_;
  }
  return out;
}

}  // namespace muon::regime
