#include "muon/hal/trace_replay.hh"

#include <algorithm>
#include <cctype>
#include <cmath>
#include <ctime>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <unordered_map>
#include <utility>

namespace muon::hal {

namespace {

constexpr std::int64_t kNsPerSec = 1000000000LL;
constexpr std::int64_t kBjtOffsetSec = 8LL * 3600LL;

std::string_view TrimView(std::string_view sv) {
  while (!sv.empty() &&
         (sv.front() == ' ' || sv.front() == '\t' || sv.front() == '\r' || sv.front() == '\n')) {
    sv.remove_prefix(1);
  }
  while (!sv.empty() &&
         (sv.back() == ' ' || sv.back() == '\t' || sv.back() == '\r' || sv.back() == '\n')) {
    sv.remove_suffix(1);
  }
  if (sv.size() >= 2U &&
      ((sv.front() == '"' && sv.back() == '"') || (sv.front() == '\'' && sv.back() == '\''))) {
    sv.remove_prefix(1);
    sv.remove_suffix(1);
  }
  return sv;
}

std::string ToLowerCopy(std::string_view sv) {
  std::string out(sv);
  for (char& c : out) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  return out;
}

// Howard Hinnant's civil-to-days algorithm (days since 1970-01-01, pure integer math, TZ-immune).
std::int64_t DaysFromCivil(int y, unsigned m, unsigned d) noexcept {
  y -= (m <= 2U) ? 1 : 0;
  const std::int64_t era = (y >= 0 ? y : y - 399) / 400;
  const unsigned yoe = static_cast<unsigned>(y - era * 400);
  const unsigned doy = (153U * (m + (m > 2U ? -3 : 9)) + 2U) / 5U + d - 1U;
  const unsigned doe = yoe * 365U + yoe / 4U - yoe / 100U + doy;
  return era * 146097LL + static_cast<std::int64_t>(doe) - 719468LL;
}

bool ParseFixedUint(std::string_view sv, std::size_t pos, std::size_t len, int& out) noexcept {
  if (pos + len > sv.size()) return false;
  int v = 0;
  for (std::size_t i = 0; i < len; ++i) {
    const char c = sv[pos + i];
    if (c < '0' || c > '9') return false;
    v = v * 10 + (c - '0');
  }
  out = v;
  return true;
}

struct ParsedDateTimeParts {
  std::int64_t unix_seconds_unadjusted{0};
  std::uint64_t subsec_ns{0};
  std::size_t consumed{0};
};

bool ParseDateTimePrefix(std::string_view sv, ParsedDateTimeParts& out) noexcept {
  // Accepts "YYYY-MM-DD HH:MM:SS" or "YYYY-MM-DDTHH:MM:SS" or "YYYY/MM/DD HH:MM:SS"
  if (sv.size() < 19U) return false;
  if ((sv[4] != '-' && sv[4] != '/') || (sv[7] != '-' && sv[7] != '/')) return false;
  if (sv[10] != ' ' && sv[10] != 'T' && sv[10] != 't') return false;
  if (sv[13] != ':' || sv[16] != ':') return false;

  int year = 0;
  int mon = 0;
  int day = 0;
  int hour = 0;
  int min = 0;
  int sec = 0;
  if (!ParseFixedUint(sv, 0, 4, year) || !ParseFixedUint(sv, 5, 2, mon) ||
      !ParseFixedUint(sv, 8, 2, day) || !ParseFixedUint(sv, 11, 2, hour) ||
      !ParseFixedUint(sv, 14, 2, min) || !ParseFixedUint(sv, 17, 2, sec)) {
    return false;
  }
  if (mon < 1 || mon > 12 || day < 1 || day > 31 || hour < 0 || hour > 23 || min < 0 ||
      min > 59 || sec < 0 || sec > 60) {
    return false;
  }

  const std::int64_t days =
      DaysFromCivil(year, static_cast<unsigned>(mon), static_cast<unsigned>(day));
  out.unix_seconds_unadjusted =
      days * 86400LL + static_cast<std::int64_t>(hour) * 3600LL +
      static_cast<std::int64_t>(min) * 60LL + static_cast<std::int64_t>(sec);
  out.subsec_ns = 0U;
  std::size_t idx = 19U;

  if (idx < sv.size() && sv[idx] == '.') {
    ++idx;
    std::uint64_t frac = 0U;
    std::uint64_t scale = 100000000ULL;
    bool any_digit = false;
    while (idx < sv.size() && sv[idx] >= '0' && sv[idx] <= '9') {
      any_digit = true;
      if (scale > 0U) {
        frac += static_cast<std::uint64_t>(sv[idx] - '0') * scale;
        scale /= 10U;
      }
      ++idx;
    }
    if (!any_digit) return false;
    out.subsec_ns = frac;
  }

  out.consumed = idx;
  return true;
}

std::vector<std::string> SplitCsvLine(const std::string& line) {
  std::vector<std::string> fields;
  std::string cur;
  bool in_quotes = false;
  for (std::size_t i = 0; i < line.size(); ++i) {
    const char c = line[i];
    if (in_quotes) {
      if (c == '"') {
        if (i + 1U < line.size() && line[i + 1U] == '"') {
          cur.push_back('"');
          ++i;
        } else {
          in_quotes = false;
        }
      } else {
        cur.push_back(c);
      }
    } else {
      if (c == '"') {
        in_quotes = true;
      } else if (c == ',') {
        fields.push_back(std::move(cur));
        cur.clear();
      } else if (c != '\r') {
        cur.push_back(c);
      }
    }
  }
  fields.push_back(std::move(cur));
  return fields;
}

bool IsNullOrEmptyToken(std::string_view sv) {
  sv = TrimView(sv);
  return sv.empty() || sv == "NULL" || sv == "null" || sv == "NaN" || sv == "nan" || sv == "\\N";
}

bool ParseDoubleCell(const std::vector<std::string>& row, int col, double& out) {
  if (col < 0 || static_cast<std::size_t>(col) >= row.size()) return false;
  const std::string_view sv = TrimView(row[static_cast<std::size_t>(col)]);
  if (IsNullOrEmptyToken(sv)) return false;
  try {
    double v = std::stod(std::string(sv));
    if (std::isfinite(v)) {
      out = v;
      return true;
    }
  } catch (...) {
  }
  return false;
}

bool ParseBoolCell(const std::vector<std::string>& row, int col, bool& out) {
  if (col < 0 || static_cast<std::size_t>(col) >= row.size()) return false;
  const std::string lower = ToLowerCopy(TrimView(row[static_cast<std::size_t>(col)]));
  if (lower.empty() || lower == "null" || lower == "\\n") return false;
  if (lower == "1" || lower == "true" || lower == "on" || lower == "open") {
    out = true;
    return true;
  }
  if (lower == "0" || lower == "false" || lower == "off" || lower == "closed") {
    out = false;
    return true;
  }
  double v = 0.0;
  if (ParseDoubleCell(row, col, v)) {
    out = (std::abs(v) > 0.5);
    return true;
  }
  return false;
}

int FindCol(const std::unordered_map<std::string, int>& hdr,
            std::initializer_list<const char*> names) {
  for (const char* name : names) {
    const auto it = hdr.find(ToLowerCopy(name));
    if (it != hdr.end()) {
      return it->second;
    }
  }
  return -1;
}

}  // namespace

std::optional<std::uint64_t> ParseUtcNsFromBjtDatetime(std::string_view bjt_str) {
  bjt_str = TrimView(bjt_str);
  ParsedDateTimeParts parts{};
  if (!ParseDateTimePrefix(bjt_str, parts)) {
    return std::nullopt;
  }
  if (parts.consumed != bjt_str.size()) {
    // Allow trailing "+08:00" or "+0800" if explicitly included on a BJT string.
    const std::string_view tail = bjt_str.substr(parts.consumed);
    if (tail != "+08:00" && tail != "+0800" && tail != "+08") {
      return std::nullopt;
    }
  }
  const std::int64_t utc_sec = parts.unix_seconds_unadjusted - kBjtOffsetSec;
  if (utc_sec < 0) {
    return std::nullopt;
  }
  return static_cast<std::uint64_t>(utc_sec) * static_cast<std::uint64_t>(kNsPerSec) +
         parts.subsec_ns;
}

std::optional<std::uint64_t> ParseUtcNsFromIso8601(std::string_view iso_str) {
  iso_str = TrimView(iso_str);
  ParsedDateTimeParts parts{};
  if (!ParseDateTimePrefix(iso_str, parts)) {
    return std::nullopt;
  }
  std::int64_t offset_sec = 0;
  const std::string_view tail = iso_str.substr(parts.consumed);
  if (tail.empty() || tail == "Z" || tail == "z") {
    offset_sec = 0;
  } else if ((tail[0] == '+' || tail[0] == '-') && (tail.size() == 6U || tail.size() == 5U)) {
    int oh = 0;
    int om = 0;
    const std::size_t min_pos = (tail[3] == ':') ? 4U : 3U;
    if ((tail[3] == ':' && tail.size() != 6U) || (tail[3] != ':' && tail.size() != 5U)) {
      return std::nullopt;
    }
    if (!ParseFixedUint(tail, 1U, 2U, oh) || !ParseFixedUint(tail, min_pos, 2U, om)) {
      return std::nullopt;
    }
    offset_sec = static_cast<std::int64_t>(oh) * 3600LL + static_cast<std::int64_t>(om) * 60LL;
    if (tail[0] == '-') {
      offset_sec = -offset_sec;
    }
  } else {
    return std::nullopt;
  }

  const std::int64_t utc_sec = parts.unix_seconds_unadjusted - offset_sec;
  if (utc_sec < 0) {
    return std::nullopt;
  }
  return static_cast<std::uint64_t>(utc_sec) * static_cast<std::uint64_t>(kNsPerSec) +
         parts.subsec_ns;
}

std::string FormatUtcNsAsIso8601(std::uint64_t utc_ns) {
  const auto sec = static_cast<std::time_t>(utc_ns / 1000000000ULL);
  std::tm utc_tm{};
  ::gmtime_r(&sec, &utc_tm);
  std::ostringstream oss;
  oss << std::put_time(&utc_tm, "%Y-%m-%dT%H:%M:%SZ");
  return oss.str();
}

bool LoadShentieCsvTrace(const std::string& csv_path,
                         std::vector<HistoricalStationFrame>& out,
                         std::string& err,
                         const TraceLoadOptions& options) {
  std::ifstream ifs(csv_path);
  if (!ifs.is_open()) {
    err = "failed to open CSV trace file: " + csv_path;
    return false;
  }

  std::string header_line;
  while (std::getline(ifs, header_line)) {
    if (!TrimView(header_line).empty() && TrimView(header_line).front() != '#') {
      break;
    }
  }
  if (header_line.empty()) {
    err = "empty CSV trace file: " + csv_path;
    return false;
  }

  // Strip optional UTF-8 BOM.
  if (header_line.size() >= 3U && static_cast<unsigned char>(header_line[0]) == 0xEFU &&
      static_cast<unsigned char>(header_line[1]) == 0xBBU &&
      static_cast<unsigned char>(header_line[2]) == 0xBFU) {
    header_line.erase(0, 3U);
  }

  const auto header_cols = SplitCsvLine(header_line);
  std::unordered_map<std::string, int> hdr;
  for (std::size_t i = 0; i < header_cols.size(); ++i) {
    hdr.emplace(ToLowerCopy(TrimView(header_cols[i])), static_cast<int>(i));
  }

  const int c_time_bjt = FindCol(hdr, {"time", "timestamp", "bjt_time"});
  const int c_time_utc = FindCol(hdr, {"utc_time", "event_time_utc", "iso_time"});
  if (c_time_bjt < 0 && c_time_utc < 0) {
    err = "CSV header missing 'time' or 'timestamp' column in " + csv_path;
    return false;
  }

  const int c_hv_v[4] = {
      FindCol(hdr, {"hv_1_v_measure", "hv_1_voltage", "hv__1_voltage", "hv__1_v_measure"}),
      FindCol(hdr, {"hv_2_v_measure", "hv_2_voltage", "hv__2_voltage", "hv__2_v_measure"}),
      FindCol(hdr, {"hv_3_v_measure", "hv_3_voltage", "hv__3_voltage", "hv__3_v_measure"}),
      FindCol(hdr, {"hv_4_v_measure", "hv_4_voltage", "hv__4_voltage", "hv__4_v_measure"}),
  };
  const int c_hv_i[4] = {
      FindCol(hdr, {"hv_1_i_measure", "hv_1_current", "hv__1_current", "hv__1_i_measure"}),
      FindCol(hdr, {"hv_2_i_measure", "hv_2_current", "hv__2_current", "hv__2_i_measure"}),
      FindCol(hdr, {"hv_3_i_measure", "hv_3_current", "hv__3_current", "hv__3_i_measure"}),
      FindCol(hdr, {"hv_4_i_measure", "hv_4_current", "hv__4_current", "hv__4_i_measure"}),
  };

  const int c_ext_temp =
      FindCol(hdr, {"tempture", "out_tempture", "out_temp", "env_external_temp_c"});
  const int c_ext_rh = FindCol(hdr, {"humidity", "out_humidity", "env_external_rh"});
  const int c_box_temp =
      FindCol(hdr, {"box_tempture", "in_tempture", "box_temp", "env_internal_temp_c"});
  const int c_box_rh = FindCol(hdr, {"box_humidity", "in_humidity", "env_internal_rh"});
  const int c_air_run_status =
      FindCol(hdr, {"air_run_status", "air_status", "hvac_running"});
  const int c_air_inside_temp =
      FindCol(hdr, {"air_inside_temp", "air_tempture", "air_temp", "hvac_inside_temp_c"});
  const int c_air_outside_temp = FindCol(hdr, {"air_outside_temp", "hvac_outside_temp_c"});
  const int c_air_set_temp = FindCol(hdr, {"air_set_temp", "hvac_set_temp_c"});
  const int c_air_fault_code = FindCol(hdr, {"air_fault_code", "hvac_fault_code"});

  const int c_flow_in = FindCol(hdr, {"flow", "flow_in", "flow_in_sccm"});
  const int c_flow_set = FindCol(hdr, {"flow_set", "flow_set_sccm"});
  const int c_flow_out = FindCol(hdr, {"flow_2", "flow_out", "flow_out_sccm"});
  const int c_flow_sum = FindCol(hdr, {"flow_sum", "flow_sum_sccm"});
  const int c_pressure = FindCol(hdr, {"pressure", "flow_pressure", "box_pressure_kpa"});
  const int c_mfc_open = FindCol(hdr, {"flow_switch", "mfc_open"});
  const int c_valve_open = FindCol(hdr, {"flow_valve", "outlet_valve_open"});

  const int c_ang_x = FindCol(hdr, {"angle_x", "pose_roll_deg"});
  const int c_ang_y = FindCol(hdr, {"angle_y", "pose_pitch_deg"});
  const int c_ang_z = FindCol(hdr, {"angle_z", "pose_yaw_deg"});
  const int c_ang_t = FindCol(hdr, {"angle_temp", "pose_temp_c"});

  const int c_b_ax = FindCol(hdr, {"box_vibrate_ax"});
  const int c_b_ay = FindCol(hdr, {"box_vibrate_ay"});
  const int c_b_az = FindCol(hdr, {"box_vibrate_az"});
  const int c_b_vx = FindCol(hdr, {"box_vibrate_vx"});
  const int c_b_vy = FindCol(hdr, {"box_vibrate_vy"});
  const int c_b_vz = FindCol(hdr, {"box_vibrate_vz"});
  const int c_b_dx = FindCol(hdr, {"box_vibrate_dx"});
  const int c_b_dy = FindCol(hdr, {"box_vibrate_dy"});
  const int c_b_dz = FindCol(hdr, {"box_vibrate_dz"});
  const int c_b_hzx = FindCol(hdr, {"box_vibrate_hzx", "box_vibrate_fx", "box_vibrate_hz_x"});
  const int c_b_hzy = FindCol(hdr, {"box_vibrate_hzy", "box_vibrate_fy", "box_vibrate_hz_y"});
  const int c_b_hzz = FindCol(hdr, {"box_vibrate_hzz", "box_vibrate_fz", "box_vibrate_hz_z"});
  const int c_b_vt = FindCol(hdr, {"box_vibrate_temp"});

  const int c_e_ax = FindCol(hdr, {"vibrate_ax"});
  const int c_e_ay = FindCol(hdr, {"vibrate_ay"});
  const int c_e_az = FindCol(hdr, {"vibrate_az"});
  const int c_e_vx = FindCol(hdr, {"vibrate_vx"});
  const int c_e_vy = FindCol(hdr, {"vibrate_vy"});
  const int c_e_vz = FindCol(hdr, {"vibrate_vz"});
  const int c_e_dx = FindCol(hdr, {"vibrate_dx"});
  const int c_e_dy = FindCol(hdr, {"vibrate_dy"});
  const int c_e_dz = FindCol(hdr, {"vibrate_dz"});
  const int c_e_hzx = FindCol(hdr, {"vibrate_hzx", "vibrate_fx", "vibrate_hz_x"});
  const int c_e_hzy = FindCol(hdr, {"vibrate_hzy", "vibrate_fy", "vibrate_hz_y"});
  const int c_e_hzz = FindCol(hdr, {"vibrate_hzz", "vibrate_fz", "vibrate_hz_z"});
  const int c_e_vt = FindCol(hdr, {"vibrate_temp"});

  const int c_shield_state = FindCol(hdr, {"shield_state", "tbm_shield_state"});
  const int c_ring_no = FindCol(hdr, {"ring_number", "ring_no", "tbm_ring_no"});
  const int c_chainage = FindCol(hdr, {"chainage_m", "tbm_chainage_m", "mileage"});
  const int c_has_lv = FindCol(hdr, {"has_lv"});

  std::vector<HistoricalStationFrame> frames;
  std::string line;
  std::size_t line_no = 1U;
  while (std::getline(ifs, line)) {
    ++line_no;
    if (TrimView(line).empty() || TrimView(line).front() == '#') {
      continue;
    }
    const auto row = SplitCsvLine(line);
    HistoricalStationFrame f{};

    std::optional<std::uint64_t> ts_ns;
    if (c_time_utc >= 0 && static_cast<std::size_t>(c_time_utc) < row.size()) {
      ts_ns = ParseUtcNsFromIso8601(row[static_cast<std::size_t>(c_time_utc)]);
    }
    if (!ts_ns && c_time_bjt >= 0 && static_cast<std::size_t>(c_time_bjt) < row.size()) {
      const std::string_view raw_ts = TrimView(row[static_cast<std::size_t>(c_time_bjt)]);
      if (raw_ts.find('Z') != std::string_view::npos ||
          raw_ts.find('T') != std::string_view::npos) {
        ts_ns = ParseUtcNsFromIso8601(raw_ts);
      }
      if (!ts_ns) {
        ts_ns = ParseUtcNsFromBjtDatetime(raw_ts);
      }
    }
    if (!ts_ns) {
      err = "invalid timestamp at CSV line " + std::to_string(line_no);
      return false;
    }
    f.event_time_utc_ns = *ts_ns;

    (void)ParseBoolCell(row, c_has_lv, f.has_lv);
    for (std::size_t ch = 0; ch < 4U; ++ch) {
      (void)ParseDoubleCell(row, c_hv_v[ch], f.hv_v[ch]);
      (void)ParseDoubleCell(row, c_hv_i[ch], f.hv_i_na[ch]);
    }

    (void)ParseDoubleCell(row, c_ext_temp, f.env_external_temp_c);
    (void)ParseDoubleCell(row, c_ext_rh, f.env_external_rh);
    (void)ParseDoubleCell(row, c_box_temp, f.env_internal_temp_c);
    (void)ParseDoubleCell(row, c_box_rh, f.env_internal_rh);

    if (c_air_run_status >= 0) {
      bool bval = false;
      double dval = 0.0;
      if (ParseBoolCell(row, c_air_run_status, bval)) {
        f.hvac_running = bval;
      } else if (ParseDoubleCell(row, c_air_run_status, dval)) {
        f.hvac_running = (dval != 0.0);
      }
    }
    double hvac_val = 0.0;
    if (ParseDoubleCell(row, c_air_inside_temp, hvac_val)) {
      f.hvac_inside_temp_c = hvac_val;
    }
    if (ParseDoubleCell(row, c_air_outside_temp, hvac_val)) {
      f.hvac_outside_temp_c = hvac_val;
    }
    if (ParseDoubleCell(row, c_air_set_temp, hvac_val)) {
      f.hvac_set_temp_c = hvac_val;
    }
    if (ParseDoubleCell(row, c_air_fault_code, hvac_val)) {
      f.hvac_fault_code =
          static_cast<std::uint32_t>(std::max<long long>(0LL, std::llround(hvac_val)));
    }

    (void)ParseDoubleCell(row, c_flow_in, f.flow_in_sccm);
    (void)ParseDoubleCell(row, c_flow_set, f.flow_set_sccm);
    (void)ParseDoubleCell(row, c_flow_out, f.flow_out_sccm);
    (void)ParseDoubleCell(row, c_flow_sum, f.flow_sum_sccm);
    (void)ParseDoubleCell(row, c_pressure, f.box_pressure_kpa);

    if (!ParseBoolCell(row, c_mfc_open, f.mfc_open)) {
      f.mfc_open = (f.flow_in_sccm > 0.1 || f.flow_set_sccm > 0.1);
    }
    if (!ParseBoolCell(row, c_valve_open, f.outlet_valve_open)) {
      f.outlet_valve_open = (f.mfc_open || f.flow_out_sccm > 0.1);
    }

    double raw_ang[3] = {0.0, 0.0, 0.0};
    (void)ParseDoubleCell(row, c_ang_x, raw_ang[0]);
    (void)ParseDoubleCell(row, c_ang_y, raw_ang[1]);
    (void)ParseDoubleCell(row, c_ang_z, raw_ang[2]);
    auto map_axis = [&](std::size_t dst) -> double {
      const int src = options.pose_axis_map[dst];
      const int clamped = (src >= 0 && src <= 2) ? src : static_cast<int>(dst);
      return raw_ang[clamped] * options.pose_axis_sign[dst];
    };
    f.pose_roll_deg = map_axis(0U);
    f.pose_pitch_deg = map_axis(1U);
    f.pose_yaw_deg = map_axis(2U);
    if (!ParseDoubleCell(row, c_ang_t, f.pose_temp_c)) {
      f.pose_temp_c = f.env_internal_temp_c;
    }

    const double vscale =
        (std::isfinite(options.velocity_scale) && options.velocity_scale > 0.0)
            ? options.velocity_scale
            : 1.0;

    (void)ParseDoubleCell(row, c_b_ax, f.vib_internal.accel_g.x);
    (void)ParseDoubleCell(row, c_b_ay, f.vib_internal.accel_g.y);
    (void)ParseDoubleCell(row, c_b_az, f.vib_internal.accel_g.z);
    (void)ParseDoubleCell(row, c_b_vx, f.vib_internal.vel_mm_s.x);
    (void)ParseDoubleCell(row, c_b_vy, f.vib_internal.vel_mm_s.y);
    (void)ParseDoubleCell(row, c_b_vz, f.vib_internal.vel_mm_s.z);
    f.vib_internal.vel_mm_s.x *= vscale;
    f.vib_internal.vel_mm_s.y *= vscale;
    f.vib_internal.vel_mm_s.z *= vscale;
    (void)ParseDoubleCell(row, c_b_dx, f.vib_internal.disp_um.x);
    (void)ParseDoubleCell(row, c_b_dy, f.vib_internal.disp_um.y);
    (void)ParseDoubleCell(row, c_b_dz, f.vib_internal.disp_um.z);
    (void)ParseDoubleCell(row, c_b_hzx, f.vib_internal.dom_freq_hz.x);
    (void)ParseDoubleCell(row, c_b_hzy, f.vib_internal.dom_freq_hz.y);
    (void)ParseDoubleCell(row, c_b_hzz, f.vib_internal.dom_freq_hz.z);
    if (!ParseDoubleCell(row, c_b_vt, f.vib_internal.temp_c)) {
      f.vib_internal.temp_c = f.env_internal_temp_c;
    }

    (void)ParseDoubleCell(row, c_e_ax, f.vib_external.accel_g.x);
    (void)ParseDoubleCell(row, c_e_ay, f.vib_external.accel_g.y);
    (void)ParseDoubleCell(row, c_e_az, f.vib_external.accel_g.z);
    (void)ParseDoubleCell(row, c_e_vx, f.vib_external.vel_mm_s.x);
    (void)ParseDoubleCell(row, c_e_vy, f.vib_external.vel_mm_s.y);
    (void)ParseDoubleCell(row, c_e_vz, f.vib_external.vel_mm_s.z);
    f.vib_external.vel_mm_s.x *= vscale;
    f.vib_external.vel_mm_s.y *= vscale;
    f.vib_external.vel_mm_s.z *= vscale;
    (void)ParseDoubleCell(row, c_e_dx, f.vib_external.disp_um.x);
    (void)ParseDoubleCell(row, c_e_dy, f.vib_external.disp_um.y);
    (void)ParseDoubleCell(row, c_e_dz, f.vib_external.disp_um.z);
    (void)ParseDoubleCell(row, c_e_hzx, f.vib_external.dom_freq_hz.x);
    (void)ParseDoubleCell(row, c_e_hzy, f.vib_external.dom_freq_hz.y);
    (void)ParseDoubleCell(row, c_e_hzz, f.vib_external.dom_freq_hz.z);
    if (!ParseDoubleCell(row, c_e_vt, f.vib_external.temp_c)) {
      f.vib_external.temp_c = f.env_external_temp_c;
    }

    if (c_shield_state >= 0 && static_cast<std::size_t>(c_shield_state) < row.size()) {
      const std::string_view sv = TrimView(row[static_cast<std::size_t>(c_shield_state)]);
      if (!IsNullOrEmptyToken(sv)) {
        f.tbm_shield_state = std::string(sv);
      }
    }
    double ring_d = 0.0;
    if (ParseDoubleCell(row, c_ring_no, ring_d)) {
      f.tbm_ring_no = static_cast<int>(std::llround(ring_d));
    }
    double ch_d = 0.0;
    if (ParseDoubleCell(row, c_chainage, ch_d)) {
      f.tbm_chainage_m = ch_d;
    }

    frames.push_back(std::move(f));
  }

  std::stable_sort(frames.begin(), frames.end(),
                   [](const HistoricalStationFrame& a, const HistoricalStationFrame& b) {
                     return a.event_time_utc_ns < b.event_time_utc_ns;
                   });

  out = std::move(frames);
  return true;
}

// ============================================================================
// TraceReplayCursor
// ============================================================================

TraceReplayCursor::TraceReplayCursor(std::vector<HistoricalStationFrame> frames,
                                     double speedup_factor,
                                     ReplayClockMode clock_mode,
                                     std::uint64_t rebase_origin_utc_ns) {
  SetSpeedupFactor(speedup_factor);
  SetClockMode(clock_mode, rebase_origin_utc_ns);
  SetFrames(std::move(frames));
}

void TraceReplayCursor::SetFrames(std::vector<HistoricalStationFrame> frames) {
  std::stable_sort(frames.begin(), frames.end(),
                   [](const HistoricalStationFrame& a, const HistoricalStationFrame& b) {
                     return a.event_time_utc_ns < b.event_time_utc_ns;
                   });
  std::lock_guard<std::mutex> lk(mu_);
  frames_ = std::move(frames);
  current_index_ = 0U;
  cursor_utc_ns_ = frames_.empty() ? 0U : frames_.front().event_time_utc_ns;
  monotonic_active_ = false;
  at_eof_ = false;
  initial_frame_emitted_ = false;
  frames_emitted_ = 0U;
}

void TraceReplayCursor::SetSpeedupFactor(double speedup_factor) {
  SetSpeedup(speedup_factor);
}

void TraceReplayCursor::SetClockMode(ReplayClockMode clock_mode,
                                     std::uint64_t rebase_origin_utc_ns) {
  std::lock_guard<std::mutex> lk(mu_);
  clock_mode_ = clock_mode;
  rebase_origin_utc_ns_ = rebase_origin_utc_ns;
}

double TraceReplayCursor::speedup_factor() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return speedup_factor_;
}

ReplayClockMode TraceReplayCursor::clock_mode() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return clock_mode_;
}

std::uint64_t TraceReplayCursor::rebase_origin_utc_ns() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return rebase_origin_utc_ns_;
}

std::size_t TraceReplayCursor::size() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return frames_.size();
}

bool TraceReplayCursor::empty() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return frames_.empty();
}

std::size_t TraceReplayCursor::current_index() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return current_index_;
}

std::uint64_t TraceReplayCursor::EffectiveRebaseOriginLocked() const noexcept {
  if (rebase_origin_utc_ns_ > 0ULL) {
    return rebase_origin_utc_ns_;
  }
  return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                        std::chrono::system_clock::now().time_since_epoch())
                                        .count());
}

std::uint64_t TraceReplayCursor::MapTimestampLocked(std::uint64_t recorded_utc_ns) const noexcept {
  if (clock_mode_ != ReplayClockMode::kRebased || frames_.empty()) {
    return recorded_utc_ns;
  }
  const std::uint64_t base = frames_.front().event_time_utc_ns;
  const std::uint64_t delta = (recorded_utc_ns >= base) ? (recorded_utc_ns - base) : 0ULL;
  return EffectiveRebaseOriginLocked() + delta;
}

std::size_t TraceReplayCursor::IndexForRecordedUtcLocked(
    std::uint64_t recorded_utc_ns) const noexcept {
  if (frames_.empty()) {
    return 0U;
  }
  auto it = std::upper_bound(
      frames_.begin(), frames_.end(), recorded_utc_ns,
      [](std::uint64_t t, const HistoricalStationFrame& f) {
        return t < f.event_time_utc_ns;
      });
  if (it == frames_.begin()) {
    return 0U;
  }
  return static_cast<std::size_t>(std::distance(frames_.begin(), it) - 1);
}

void TraceReplayCursor::SeekRecordedUtcLocked(std::uint64_t recorded_utc_ns) {
  if (frames_.empty()) {
    return;
  }
  const std::uint64_t first = frames_.front().event_time_utc_ns;
  const std::uint64_t last = frames_.back().event_time_utc_ns;
  const std::uint64_t clamped = std::clamp(recorded_utc_ns, first, last);
  cursor_utc_ns_ = clamped;
  current_index_ = IndexForRecordedUtcLocked(clamped);
  anchor_utc_ns_ = clamped;
  anchor_mono_ = std::chrono::steady_clock::now();
  at_eof_ = false;
  if (!initial_frame_emitted_) {
    initial_frame_emitted_ = true;
  }
  ++frames_emitted_;
}

std::uint64_t TraceReplayCursor::cursor_utc_ns() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return MapTimestampLocked(cursor_utc_ns_);
}

std::uint64_t TraceReplayCursor::virtual_utc_ns() const noexcept {
  return cursor_utc_ns();
}

std::uint64_t TraceReplayCursor::recorded_cursor_utc_ns() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return cursor_utc_ns_;
}

std::uint64_t TraceReplayCursor::start_utc_ns() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  if (frames_.empty()) return 0ULL;
  return MapTimestampLocked(frames_.front().event_time_utc_ns);
}

std::uint64_t TraceReplayCursor::end_utc_ns() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  if (frames_.empty()) return 0ULL;
  return MapTimestampLocked(frames_.back().event_time_utc_ns);
}

std::uint64_t TraceReplayCursor::recorded_start_utc_ns() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return frames_.empty() ? 0ULL : frames_.front().event_time_utc_ns;
}

std::uint64_t TraceReplayCursor::recorded_end_utc_ns() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return frames_.empty() ? 0ULL : frames_.back().event_time_utc_ns;
}

double TraceReplayCursor::progress_ratio() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  if (frames_.empty()) return 0.0;
  const std::uint64_t start = frames_.front().event_time_utc_ns;
  const std::uint64_t end = frames_.back().event_time_utc_ns;
  if (end <= start) {
    return (frames_.size() <= 1U)
               ? (at_eof_ ? 1.0 : 0.0)
               : static_cast<double>(current_index_) / static_cast<double>(frames_.size() - 1U);
  }
  if (cursor_utc_ns_ <= start) return 0.0;
  if (cursor_utc_ns_ >= end) return 1.0;
  return static_cast<double>(cursor_utc_ns_ - start) / static_cast<double>(end - start);
}

std::uint64_t TraceReplayCursor::frames_emitted() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return frames_emitted_;
}

bool TraceReplayCursor::is_paused() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return paused_;
}

bool TraceReplayCursor::is_at_eof() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return at_eof_;
}

bool TraceReplayCursor::is_max_speed() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return max_speed_;
}

bool TraceReplayCursor::is_loop() const noexcept {
  std::lock_guard<std::mutex> lk(mu_);
  return loop_;
}

void TraceReplayCursor::Pause() {
  std::lock_guard<std::mutex> lk(mu_);
  if (!paused_ && monotonic_active_ && !frames_.empty() && !max_speed_ && !at_eof_) {
    const auto elapsed_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                std::chrono::steady_clock::now() - anchor_mono_)
                                .count();
    const auto scaled_delta_ns = static_cast<std::uint64_t>(
        std::max(0.0, static_cast<double>(elapsed_ns) * speedup_factor_));
    cursor_utc_ns_ = std::min(frames_.back().event_time_utc_ns,
                              anchor_utc_ns_ + scaled_delta_ns);
    current_index_ = IndexForRecordedUtcLocked(cursor_utc_ns_);
  }
  paused_ = true;
  anchor_utc_ns_ = cursor_utc_ns_;
  anchor_mono_ = std::chrono::steady_clock::now();
}

void TraceReplayCursor::Resume() {
  std::lock_guard<std::mutex> lk(mu_);
  paused_ = false;
  if (!frames_.empty() && at_eof_ && loop_) {
    current_index_ = 0U;
    cursor_utc_ns_ = frames_.front().event_time_utc_ns;
    at_eof_ = false;
  }
  anchor_utc_ns_ = cursor_utc_ns_;
  anchor_mono_ = std::chrono::steady_clock::now();
  monotonic_active_ = true;
}

bool TraceReplayCursor::SeekToUtcNs(std::uint64_t target_utc_ns) {
  std::lock_guard<std::mutex> lk(mu_);
  if (frames_.empty()) return false;
  std::uint64_t rec = target_utc_ns;
  if (clock_mode_ == ReplayClockMode::kRebased) {
    const std::uint64_t first = frames_.front().event_time_utc_ns;
    const std::uint64_t last = frames_.back().event_time_utc_ns;
    const std::uint64_t origin = EffectiveRebaseOriginLocked();
    const std::uint64_t span = (last >= first) ? (last - first) : 0ULL;
    if (target_utc_ns >= origin && target_utc_ns <= origin + span) {
      rec = first + (target_utc_ns - origin);
    } else if (target_utc_ns >= first && target_utc_ns <= last) {
      rec = target_utc_ns;
    } else {
      rec = (target_utc_ns < origin) ? first : last;
    }
  }
  SeekRecordedUtcLocked(rec);
  return true;
}

bool TraceReplayCursor::SeekToProgress(double progress_ratio_val) {
  std::lock_guard<std::mutex> lk(mu_);
  if (frames_.empty()) return false;
  const double r = std::clamp(
      std::isfinite(progress_ratio_val) ? progress_ratio_val : 0.0, 0.0, 1.0);
  const std::uint64_t first = frames_.front().event_time_utc_ns;
  const std::uint64_t last = frames_.back().event_time_utc_ns;
  if (last > first) {
    const double span = static_cast<double>(last - first);
    const auto rec = first + static_cast<std::uint64_t>(std::llround(span * r));
    SeekRecordedUtcLocked(rec);
  } else {
    const std::size_t idx =
        frames_.size() <= 1U
            ? 0U
            : static_cast<std::size_t>(
                  std::llround(r * static_cast<double>(frames_.size() - 1U)));
    current_index_ = std::min(idx, frames_.size() - 1U);
    cursor_utc_ns_ = frames_[current_index_].event_time_utc_ns;
    anchor_utc_ns_ = cursor_utc_ns_;
    anchor_mono_ = std::chrono::steady_clock::now();
    at_eof_ = false;
    initial_frame_emitted_ = true;
    ++frames_emitted_;
  }
  return true;
}

void TraceReplayCursor::SetSpeedup(double speedup_factor) {
  std::lock_guard<std::mutex> lk(mu_);
  const double next =
      (std::isfinite(speedup_factor) && speedup_factor > 0.0) ? speedup_factor : 1.0;
  if (monotonic_active_ && !paused_ && !max_speed_ && !frames_.empty() && !at_eof_) {
    const auto elapsed_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                std::chrono::steady_clock::now() - anchor_mono_)
                                .count();
    const auto scaled_delta_ns = static_cast<std::uint64_t>(
        std::max(0.0, static_cast<double>(elapsed_ns) * speedup_factor_));
    cursor_utc_ns_ = std::min(frames_.back().event_time_utc_ns,
                              anchor_utc_ns_ + scaled_delta_ns);
    current_index_ = IndexForRecordedUtcLocked(cursor_utc_ns_);
  }
  speedup_factor_ = next;
  anchor_utc_ns_ = cursor_utc_ns_;
  anchor_mono_ = std::chrono::steady_clock::now();
}

void TraceReplayCursor::SetMaxSpeed(bool max_speed) {
  std::lock_guard<std::mutex> lk(mu_);
  max_speed_ = max_speed;
  anchor_utc_ns_ = cursor_utc_ns_;
  anchor_mono_ = std::chrono::steady_clock::now();
}

void TraceReplayCursor::SetLoop(bool loop) {
  std::lock_guard<std::mutex> lk(mu_);
  loop_ = loop;
  if (loop_ && at_eof_ && !frames_.empty()) {
    at_eof_ = false;
  }
}

bool TraceReplayCursor::StepToIndex(std::size_t index) {
  std::lock_guard<std::mutex> lk(mu_);
  if (index >= frames_.size()) return false;
  current_index_ = index;
  cursor_utc_ns_ = frames_[index].event_time_utc_ns;
  at_eof_ = false;
  initial_frame_emitted_ = true;
  ++frames_emitted_;
  if (monotonic_active_) {
    anchor_mono_ = std::chrono::steady_clock::now();
    anchor_utc_ns_ = cursor_utc_ns_;
  }
  return true;
}

bool TraceReplayCursor::StepByNs(std::uint64_t dt_ns) {
  std::lock_guard<std::mutex> lk(mu_);
  if (frames_.empty()) return false;
  cursor_utc_ns_ += dt_ns;
  const std::size_t prev_idx = current_index_;
  current_index_ = IndexForRecordedUtcLocked(cursor_utc_ns_);
  if (frames_.size() > 1U && cursor_utc_ns_ >= frames_.back().event_time_utc_ns) {
    if (loop_ && frames_.back().event_time_utc_ns > frames_.front().event_time_utc_ns) {
      const auto first = frames_.front().event_time_utc_ns;
      const auto span = frames_.back().event_time_utc_ns - first;
      cursor_utc_ns_ = first + ((cursor_utc_ns_ - first) % span);
      current_index_ = IndexForRecordedUtcLocked(cursor_utc_ns_);
      at_eof_ = false;
      ++frames_emitted_;
    } else {
      cursor_utc_ns_ = frames_.back().event_time_utc_ns;
      current_index_ = frames_.size() - 1U;
      at_eof_ = true;
    }
  }
  if (!initial_frame_emitted_) {
    initial_frame_emitted_ = true;
    ++frames_emitted_;
  } else if (current_index_ > prev_idx) {
    frames_emitted_ += (current_index_ - prev_idx);
  }
  return true;
}

void TraceReplayCursor::StartMonotonicPlayback(double speedup_factor) {
  std::lock_guard<std::mutex> lk(mu_);
  speedup_factor_ = (std::isfinite(speedup_factor) && speedup_factor > 0.0) ? speedup_factor : 1.0;
  if (clock_mode_ == ReplayClockMode::kRebased && rebase_origin_utc_ns_ == 0ULL) {
    rebase_origin_utc_ns_ = static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
  }
  anchor_mono_ = std::chrono::steady_clock::now();
  anchor_utc_ns_ = cursor_utc_ns_;
  monotonic_active_ = true;
  at_eof_ = false;
  paused_ = false;
}

bool TraceReplayCursor::AdvanceFromMonotonic() {
  std::lock_guard<std::mutex> lk(mu_);
  if (frames_.empty()) return false;
  if (paused_) return false;
  if (at_eof_ && !loop_) return false;
  if (!monotonic_active_) {
    if (clock_mode_ == ReplayClockMode::kRebased && rebase_origin_utc_ns_ == 0ULL) {
      rebase_origin_utc_ns_ = static_cast<std::uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::system_clock::now().time_since_epoch())
              .count());
    }
    anchor_mono_ = std::chrono::steady_clock::now();
    anchor_utc_ns_ = cursor_utc_ns_;
    monotonic_active_ = true;
    if (!initial_frame_emitted_) {
      initial_frame_emitted_ = true;
      ++frames_emitted_;
    }
    if (frames_.size() == 1U && !loop_) {
      at_eof_ = true;
    }
    return true;
  }
  if (!initial_frame_emitted_) {
    initial_frame_emitted_ = true;
    ++frames_emitted_;
    anchor_mono_ = std::chrono::steady_clock::now();
    anchor_utc_ns_ = cursor_utc_ns_;
    if (frames_.size() == 1U && !loop_) {
      at_eof_ = true;
    }
    return true;
  }
  if (max_speed_) {
    if (current_index_ + 1U < frames_.size()) {
      ++current_index_;
      cursor_utc_ns_ = frames_[current_index_].event_time_utc_ns;
      anchor_utc_ns_ = cursor_utc_ns_;
      anchor_mono_ = std::chrono::steady_clock::now();
      ++frames_emitted_;
      return true;
    }
    if (loop_) {
      current_index_ = 0U;
      cursor_utc_ns_ = frames_.front().event_time_utc_ns;
      anchor_utc_ns_ = cursor_utc_ns_;
      anchor_mono_ = std::chrono::steady_clock::now();
      at_eof_ = false;
      ++frames_emitted_;
      return true;
    }
    at_eof_ = true;
    return false;
  }

  const auto now = std::chrono::steady_clock::now();
  const auto elapsed_ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(now - anchor_mono_).count();
  const auto scaled_delta_ns =
      static_cast<std::uint64_t>(std::max(0.0, static_cast<double>(elapsed_ns) * speedup_factor_));
  const std::uint64_t next_utc = anchor_utc_ns_ + scaled_delta_ns;
  const std::uint64_t first = frames_.front().event_time_utc_ns;
  const std::uint64_t last = frames_.back().event_time_utc_ns;
  if (frames_.size() == 1U || last <= first) {
    if (!loop_) {
      at_eof_ = true;
    } else {
      ++frames_emitted_;
    }
    return true;
  }
  if (next_utc >= last) {
    if (loop_) {
      const std::uint64_t span = last - first;
      cursor_utc_ns_ = first + ((next_utc - first) % span);
      current_index_ = IndexForRecordedUtcLocked(cursor_utc_ns_);
      anchor_utc_ns_ = cursor_utc_ns_;
      anchor_mono_ = now;
      at_eof_ = false;
      ++frames_emitted_;
    } else {
      const std::size_t prev_idx = current_index_;
      cursor_utc_ns_ = last;
      current_index_ = frames_.size() - 1U;
      if (current_index_ > prev_idx) {
        frames_emitted_ += (current_index_ - prev_idx);
      }
      at_eof_ = true;
    }
    return true;
  }

  const std::size_t prev_idx = current_index_;
  cursor_utc_ns_ = next_utc;
  current_index_ = IndexForRecordedUtcLocked(cursor_utc_ns_);
  if (current_index_ > prev_idx) {
    frames_emitted_ += (current_index_ - prev_idx);
  }
  return true;
}

std::optional<HistoricalStationFrame> TraceReplayCursor::CurrentFrame() const {
  std::lock_guard<std::mutex> lk(mu_);
  if (frames_.empty()) return std::nullopt;
  HistoricalStationFrame frame = frames_[current_index_];
  frame.event_time_utc_ns = MapTimestampLocked(frame.event_time_utc_ns);
  return frame;
}

}  // namespace muon::hal
