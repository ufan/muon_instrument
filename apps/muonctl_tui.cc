#include "muonctl_tui.hh"

#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <deque>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <ftxui/component/component.hpp>
#include <ftxui/component/component_options.hpp>
#include <ftxui/component/event.hpp>
#include <ftxui/component/screen_interactive.hpp>
#include <ftxui/dom/elements.hpp>
#include <ftxui/dom/node.hpp>
#include <ftxui/screen/color.hpp>
#include <ftxui/screen/screen.hpp>
#include <nlohmann/json.hpp>

#include "muon/instrument/overview_helpers.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/env.pb.h"
#include "muon/v1/gas.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/lv.pb.h"
#include "muon/v1/pose.pb.h"
#include "muon/v1/regime.pb.h"
#include "muon/v1/telemetry.pb.h"
#include "muon/v1/vibration.pb.h"

namespace muon::instrument::cli {

namespace {

using Json = nlohmann::json;

std::string ToLowerStr(std::string_view sv) {
  std::string out;
  out.reserve(sv.size());
  for (char ch : sv) {
    out.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
  }
  return out;
}

bool ContainsUtf8Tag(std::string_view loc) {
  const std::string low = ToLowerStr(loc);
  return low.find("utf-8") != std::string::npos || low.find("utf8") != std::string::npos;
}

std::uint32_t DecodeFirstCodepoint(std::string_view s) {
  if (s.empty()) return 0U;
  const auto b0 = static_cast<unsigned char>(s[0]);
  if (b0 < 0x80U) return b0;
  if ((b0 & 0xE0U) == 0xC0U && s.size() >= 2U) {
    const auto b1 = static_cast<unsigned char>(s[1]);
    return ((static_cast<std::uint32_t>(b0 & 0x1FU) << 6U) |
            static_cast<std::uint32_t>(b1 & 0x3FU));
  }
  if ((b0 & 0xF0U) == 0xE0U && s.size() >= 3U) {
    const auto b1 = static_cast<unsigned char>(s[1]);
    const auto b2 = static_cast<unsigned char>(s[2]);
    return ((static_cast<std::uint32_t>(b0 & 0x0FU) << 12U) |
            (static_cast<std::uint32_t>(b1 & 0x3FU) << 6U) |
            static_cast<std::uint32_t>(b2 & 0x3FU));
  }
  if ((b0 & 0xF8U) == 0xF0U && s.size() >= 4U) {
    const auto b1 = static_cast<unsigned char>(s[1]);
    const auto b2 = static_cast<unsigned char>(s[2]);
    const auto b3 = static_cast<unsigned char>(s[3]);
    return ((static_cast<std::uint32_t>(b0 & 0x07U) << 18U) |
            (static_cast<std::uint32_t>(b1 & 0x3FU) << 12U) |
            (static_cast<std::uint32_t>(b2 & 0x3FU) << 6U) |
            static_cast<std::uint32_t>(b3 & 0x3FU));
  }
  return 0xFFFD;
}

class AsciiScreenFilterNode final : public ftxui::Node {
 public:
  explicit AsciiScreenFilterNode(ftxui::Element child)
      : ftxui::Node({std::move(child)}) {}

  void ComputeRequirement() override {
    ftxui::Node::ComputeRequirement();
    if (!children_.empty()) {
      requirement_ = children_[0]->requirement();
    }
  }

  void SetBox(ftxui::Box box) override {
    ftxui::Node::SetBox(box);
    if (!children_.empty()) {
      children_[0]->SetBox(box);
    }
  }

  void Render(ftxui::Screen& screen) override {
    ftxui::Node::Render(screen);
    // Let FTXUI resolve adjacent box-drawing junctions first, then scrub every cell to 7-bit ASCII.
    screen.ApplyShader();
    for (int y = 0; y < screen.dimy(); ++y) {
      for (int x = 0; x < screen.dimx(); ++x) {
        auto& px = screen.PixelAt(x, y);
        px.automerge = false;
        px.character = SanitizePixelGlyphToAscii(px.character);
      }
    }
  }
};

ftxui::Element WrapWithAsciiFilter(ftxui::Element elem, bool ascii_mode) {
  if (!ascii_mode) {
    return elem;
  }
  return std::make_shared<AsciiScreenFilterNode>(std::move(elem));
}

std::string FmtFixed(double val, int prec = 1) {
  std::ostringstream oss;
  oss << std::fixed << std::setprecision(prec) << val;
  return oss.str();
}

std::string FmtSignedDelta(double delta, int prec = 1) {
  std::ostringstream oss;
  if (delta >= 0.0) oss << "+";
  oss << std::fixed << std::setprecision(prec) << delta;
  return oss.str();
}

std::string PadOrTrim(std::string s, std::size_t width, bool right_align = false) {
  if (s.size() > width) {
    return s.substr(0U, width);
  }
  if (s.size() < width) {
    if (right_align) {
      return std::string(width - s.size(), ' ') + s;
    }
    s.append(width - s.size(), ' ');
  }
  return s;
}

std::string MakeGaugeBar(double ratio, int width, bool ascii_mode) {
  const double clamped = std::clamp(std::isfinite(ratio) ? ratio : 0.0, 0.0, 1.0);
  const int inner = std::max(4, width - 2);
  const int filled = static_cast<int>(std::round(clamped * static_cast<double>(inner)));
  if (ascii_mode) {
    std::string out = "[";
    out.append(static_cast<std::size_t>(filled), '#');
    out.append(static_cast<std::size_t>(inner - filled), '.');
    out.push_back(']');
    return out;
  }
  std::string out = "[";
  for (int i = 0; i < inner; ++i) {
    out += (i < filled) ? "\xE2\x96\x88" /* █ */ : "\xC2\xB7" /* · */;
  }
  out.push_back(']');
  return out;
}

std::string MakeSparkline(const std::deque<double>& samples, std::size_t width, bool ascii_mode) {
  std::string out;
  if (samples.empty()) {
    return std::string(width, ascii_mode ? '.' : '-');
  }
  double hi = 0.0;
  for (double v : samples) {
    if (std::isfinite(v) && v > hi) hi = v;
  }
  static constexpr char kAsciiLevels[] = "._-=+*#%@";
  static constexpr const char* kUtf8Levels[8] = {
      "\xE2\x96\x81", "\xE2\x96\x82", "\xE2\x96\x83", "\xE2\x96\x84",
      "\xE2\x96\x85", "\xE2\x96\x86", "\xE2\x96\x87", "\xE2\x96\x88"};

  const std::size_t start = samples.size() > width ? (samples.size() - width) : 0U;
  const std::size_t pad = width > (samples.size() - start) ? (width - (samples.size() - start)) : 0U;
  for (std::size_t i = 0; i < pad; ++i) {
    out += ascii_mode ? "." : "\xC2\xB7";
  }
  for (std::size_t i = start; i < samples.size(); ++i) {
    const double v = (hi > 1e-9 && std::isfinite(samples[i])) ? std::clamp(samples[i] / hi, 0.0, 1.0)
                                                               : 0.0;
    if (ascii_mode) {
      const int idx = std::clamp(static_cast<int>(std::round(v * 8.0)), 0, 8);
      out.push_back(kAsciiLevels[idx]);
    } else {
      const int idx = std::clamp(static_cast<int>(std::round(v * 7.0)), 0, 7);
      out += kUtf8Levels[idx];
    }
  }
  return out;
}

std::string EncodeBrailleCellUtf8(std::uint8_t dot_mask) {
  const std::uint32_t cp = 0x2800U + static_cast<std::uint32_t>(dot_mask);
  std::string out(3U, '\0');
  out[0] = static_cast<char>(0xE0U | ((cp >> 12U) & 0x0FU));
  out[1] = static_cast<char>(0x80U | ((cp >> 6U) & 0x3FU));
  out[2] = static_cast<char>(0x80U | (cp & 0x3FU));
  return out;
}

void SetBrailleSubpixel(std::vector<std::vector<std::uint8_t>>& masks,
                        int px_x,
                        int px_y,
                        int cols,
                        int rows) {
  if (px_x < 0 || px_y < 0 || px_x >= cols * 2 || px_y >= rows * 4) {
    return;
  }
  static constexpr std::uint8_t kBrailleBit[2][4] = {
      {0x01U, 0x02U, 0x04U, 0x40U},
      {0x08U, 0x10U, 0x20U, 0x80U},
  };
  const int cx = px_x / 2;
  const int dx = px_x % 2;
  const int cy = px_y / 4;
  const int dy = px_y % 4;
  masks[static_cast<std::size_t>(cy)][static_cast<std::size_t>(cx)] |= kBrailleBit[dx][dy];
}

std::string RenderBrailleRowString(const std::vector<std::uint8_t>& row_masks) {
  std::string out;
  out.reserve(row_masks.size() * 3U);
  for (std::uint8_t m : row_masks) {
    out += EncodeBrailleCellUtf8(m);
  }
  return out;
}

/// Renders a 1-row (2x4 sub-cell) Unicode Braille waveform (`U+2800..U+28FF`) in Rich mode,
/// or a pure 7-bit ASCII sparkline in `--ascii` fallback mode.
std::string MakeBrailleTrace1Row(const std::deque<double>& samples,
                                 std::size_t width_cells,
                                 bool ascii_mode) {
  if (ascii_mode) {
    return MakeSparkline(samples, width_cells, true);
  }
  const int cols = static_cast<int>(std::max<std::size_t>(2U, width_cells));
  std::vector<std::vector<std::uint8_t>> masks(1U, std::vector<std::uint8_t>(static_cast<std::size_t>(cols), 0U));
  const int px_w = cols * 2;
  double hi = 0.0;
  for (double v : samples) {
    if (std::isfinite(v) && v > hi) hi = v;
  }
  for (int x = 0; x < px_w; ++x) {
    // Baseline reference dot at bottom sub-row (dy=3) so empty/idle trace renders crisp Braille baseline
    SetBrailleSubpixel(masks, x, 3, cols, 1);
    if (!samples.empty() && hi > 1e-9) {
      const std::size_t idx =
          (samples.size() * static_cast<std::size_t>(x)) / static_cast<std::size_t>(px_w);
      const double v = std::clamp(samples[std::min(idx, samples.size() - 1U)] / hi, 0.0, 1.0);
      const int py = std::clamp(3 - static_cast<int>(std::round(v * 3.0)), 0, 3);
      for (int fill_y = py; fill_y <= 3; ++fill_y) {
        SetBrailleSubpixel(masks, x, fill_y, cols, 1);
      }
    }
  }
  return RenderBrailleRowString(masks[0]);
}

bool IsSerialUartTtyPath(std::string_view tty_path) {
  if (tty_path.empty()) {
    return false;
  }
  std::string_view base = tty_path;
  const auto slash = base.rfind('/');
  if (slash != std::string_view::npos) {
    base = base.substr(slash + 1U);
  }
  return base.rfind("ttyS", 0U) == 0U || base.rfind("ttyAMA", 0U) == 0U ||
         base.rfind("ttyFIQ", 0U) == 0U || base.rfind("ttyUSB", 0U) == 0U ||
         base.rfind("ttyACM", 0U) == 0U;
}

enum class IsaSeverity {
  kNominal,  // Calm slate / default monochrome (ZERO GREEN per ISA-101!)
  kWarn,     // ISA-101 Amber (#f59e0b) / Yellow
  kFault,    // ISA-101 Crimson (#ef4444) / Red
  kMuted,    // Unequipped / Offline slate (#64748b) / GrayDark
};

ftxui::Decorator StyleForSeverity(IsaSeverity sev, bool ascii_mode = true) {
  if (!ascii_mode) {
    switch (sev) {
      case IsaSeverity::kWarn:
        return ftxui::color(ftxui::Color::RGB(245, 158, 11)) | ftxui::bold;
      case IsaSeverity::kFault:
        return ftxui::color(ftxui::Color::RGB(239, 68, 68)) | ftxui::bold;
      case IsaSeverity::kMuted:
        return ftxui::color(ftxui::Color::RGB(100, 116, 139));
      case IsaSeverity::kNominal:
      default:
        return ftxui::color(ftxui::Color::RGB(203, 213, 225));
    }
  }
  switch (sev) {
    case IsaSeverity::kWarn:
      return ftxui::color(ftxui::Color::YellowLight) | ftxui::bold;
    case IsaSeverity::kFault:
      return ftxui::color(ftxui::Color::RedLight) | ftxui::bold;
    case IsaSeverity::kMuted:
      return ftxui::color(ftxui::Color::GrayDark);
    case IsaSeverity::kNominal:
    default:
      return ftxui::color(ftxui::Color::Default);
  }
}

ftxui::Color PhysicsTraceColor(bool ascii_mode) {
  return ascii_mode ? ftxui::Color(ftxui::Color::CyanLight) : ftxui::Color::RGB(56, 189, 248);
}

IsaSeverity SeverityFromHealth(muon::v1::Health h, bool online) {
  if (!online) return IsaSeverity::kMuted;
  switch (h) {
    case muon::v1::HEALTH_FAULT: return IsaSeverity::kFault;
    case muon::v1::HEALTH_DEGRADED: return IsaSeverity::kWarn;
    case muon::v1::HEALTH_OK: return IsaSeverity::kNominal;
    default: return IsaSeverity::kNominal;
  }
}

std::string DaqStateLabel(muon::v1::DaqFsmState s) {
  switch (s) {
    case muon::v1::DAQ_STATE_OFFLINE: return "OFFLINE";
    case muon::v1::DAQ_STATE_INITIALIZING: return "INITIALIZING";
    case muon::v1::DAQ_STATE_IDLE: return "IDLE";
    case muon::v1::DAQ_STATE_CONFIGURING: return "CONFIGURING";
    case muon::v1::DAQ_STATE_CONFIGURED: return "CONFIGURED";
    case muon::v1::DAQ_STATE_STARTING: return "STARTING";
    case muon::v1::DAQ_STATE_RUNNING: return "RUNNING";
    case muon::v1::DAQ_STATE_STOPPING: return "STOPPING";
    case muon::v1::DAQ_STATE_FAULT: return "FAULT";
    default: return "UNSPECIFIED";
  }
}

struct LvcTopicRecord {
  std::string topic{};
  std::uint64_t msg_count{0};
  std::size_t last_bytes{0};
  std::string pretty_json{"{}"};
};

struct SlowCtrlRow {
  std::string domain_key{};     // "hv" | "gas" | "env" | "pose" | "lv" | "vib"
  std::string display_name{};
  std::string target_id{};      // channel_id or rail_id or "mfc"
  std::string presence{};       // "REQUIRED" | "OPTIONAL" | "UNEQUIPPED"
  bool equipped{false};
  bool editable{false};
  IsaSeverity severity{IsaSeverity::kMuted};
  std::string state_text{"OFFLINE"};
  std::string readback_text{"-"};
  std::string setpoint_text{"-"};
  double current_value{0.0};
  std::string unit{};
};

enum class ActiveModalKind {
  kNone = 0,
  kSafeStandby,
  kAbort,
  kDaqToggle,
  kReplayToggle,
  kSlowCtrlEdit,
};

struct TuiRuntimeState {
  mutable std::mutex mu;

  bool station_online{false};
  bool hv_online{false};
  bool gas_online{false};
  bool env_online{false};
  bool pose_online{false};
  bool lv_online{false};
  muon::v1::StationOverview overview{};
  muon::v1::InstrumentStatus instrument{};

  bool daq_online{false};
  muon::v1::DaqStatus daq{};

  bool replay_online{false};
  muon::v1::ReplayStatus replay{};

  bool scenario_replay_online{false};
  muon::v1::ScenarioReplayStatus scenario_replay{};

  bool pipe_online{false};
  muon::v1::PipelineMetricsSnapshot pipe{};

  std::deque<double> event_rate_hist{};
  std::deque<double> clean_track_hist{};

  std::string tapped_stage_id{};
  bool tap_active{false};
  bool has_tap_sample{false};
  muon::v1::PipelineTapSample latest_tap{};

  std::map<std::string, LvcTopicRecord> lvc_topics{};
  std::string status_banner{"Ready (zero-HTTP direct ZMQ Backbone)"};
};

inline std::string ShortLifecycleLabel(muon::v1::LifecycleState s) {
  switch (s) {
    case muon::v1::LIFECYCLE_STATE_IDLE: return "idle";
    case muon::v1::LIFECYCLE_STATE_PREPARING: return "preparing";
    case muon::v1::LIFECYCLE_STATE_CALIBRATING: return "calibrating";
    case muon::v1::LIFECYCLE_STATE_VERIFYING: return "verifying";
    case muon::v1::LIFECYCLE_STATE_ROLLING_BACK: return "rolling_back";
    case muon::v1::LIFECYCLE_STATE_ACQUIRING: return "acquiring";
    case muon::v1::LIFECYCLE_STATE_PAUSED: return "paused";
    case muon::v1::LIFECYCLE_STATE_FAULT: return "fault";
    default: return "offline_standby";
  }
}

inline std::string ShortSafetyLabel(muon::v1::SafetyState s) {
  switch (s) {
    case muon::v1::SAFETY_STATE_NORMAL: return "normal";
    case muon::v1::SAFETY_STATE_DEGRADED: return "degraded";
    case muon::v1::SAFETY_STATE_INTERLOCKED: return "interlocked";
    case muon::v1::SAFETY_STATE_SAFE_SHUTDOWN: return "safe_shutdown";
    case muon::v1::SAFETY_STATE_BYPASSED: return "bypass";
    default: return "unknown";
  }
}

std::string AcquisitionModeText(const TuiRuntimeState& st, bool ascii_mode, IsaSeverity& sev_out) {
  const bool replay_playing =
      (st.replay_online && st.replay.state() == muon::v1::DAQ_STATE_RUNNING &&
       !st.replay.paused()) ||
      (st.scenario_replay_online && st.scenario_replay.state() == "playing");
  if (replay_playing) {
    sev_out = IsaSeverity::kWarn;
    return ascii_mode ? "REPLAY * VIRTUAL" : "REPLAY \xC2\xB7 VIRTUAL";
  }
  const auto* ov_daq = muon::instrument::FindSnapshotDaq(st.overview);
  const bool live_daq =
      (st.daq_online &&
       (st.daq.state() == muon::v1::DAQ_STATE_RUNNING ||
        st.daq.state() == muon::v1::DAQ_STATE_STARTING)) ||
      (st.station_online && ov_daq != nullptr &&
       (ov_daq->state() == muon::v1::DAQ_STATE_RUNNING ||
        ov_daq->state() == muon::v1::DAQ_STATE_STARTING));
  if (live_daq) {
    sev_out = IsaSeverity::kNominal;
    return "LIVE DAQ";
  }
  sev_out = IsaSeverity::kNominal;
  return "IDLE";
}

std::vector<SlowCtrlRow> BuildSlowCtrlRows(const MuonctlResolvedTopology& topo,
                                           const TuiRuntimeState& st) {
  using muon::instrument::DomainPresence;
  auto pres_str = [&](DomainPresence p) -> std::string {
    if (!topo.topology_loaded) return "OPTIONAL";
    switch (p) {
      case DomainPresence::kRequired: return "REQUIRED";
      case DomainPresence::kOptional: return "OPTIONAL";
      case DomainPresence::kDisabled: return "UNEQUIPPED";
    }
    return "UNEQUIPPED";
  };
  auto is_eq = [&](DomainPresence p, bool has_data) -> bool {
    if (has_data) return true;
    if (!topo.topology_loaded) return true;
    return p != DomainPresence::kDisabled;
  };

  std::vector<SlowCtrlRow> rows;
  const auto& ov = st.overview;

  // 1. HV
  {
    const auto* hv_snap = muon::instrument::FindSnapshotHv(ov);
    const bool has_hv = (st.hv_online || st.station_online) && hv_snap != nullptr &&
                        hv_snap->channels_size() > 0;
    const bool eq = is_eq(topo.topology.hv.presence, has_hv);
    if (has_hv) {
      for (const auto& ch : hv_snap->channels()) {
        SlowCtrlRow r{};
        r.domain_key = "hv";
        r.display_name = "HV/" + ch.channel_id();
        r.target_id = ch.channel_id();
        r.presence = pres_str(topo.topology.hv.presence);
        r.equipped = true;
        r.editable = true;
        r.severity = ch.tripped() ? IsaSeverity::kFault
                                  : SeverityFromHealth(hv_snap->health(), true);
        const bool is_on = (ch.state() == muon::v1::HV_STATE_ON ||
                            ch.state() == muon::v1::HV_STATE_RAMPING_UP);
        r.state_text = ch.tripped() ? "TRIPPED" : (is_on ? "ON" : "OFF");
        r.readback_text = FmtFixed(ch.voltage_v(), 1) + " V / " +
                          FmtFixed(ch.current_na(), 1) + " nA";
        r.setpoint_text = FmtFixed(std::abs(ch.setpoint_v()), 1) + " V";
        r.current_value = std::abs(ch.setpoint_v());
        r.unit = "V";
        rows.push_back(std::move(r));
      }
    } else {
      SlowCtrlRow r{};
      r.domain_key = "hv";
      r.display_name = "HV/mesh_top";
      r.target_id = "mesh_top";
      r.presence = pres_str(topo.topology.hv.presence);
      r.equipped = eq;
      r.editable = eq;
      r.severity = IsaSeverity::kMuted;
      r.state_text = eq ? "OFFLINE" : "UNEQUIPPED";
      r.readback_text = eq ? "0.0 V / 0.0 nA" : "(not fitted)";
      r.setpoint_text = eq ? "880.0 V" : "-";
      r.current_value = 880.0;
      r.unit = "V";
      rows.push_back(std::move(r));
    }
  }

  // 2. Gas
  {
    const auto* gas_snap = muon::instrument::FindSnapshotGas(ov);
    const bool has_gas = st.gas_online || (st.station_online && gas_snap != nullptr);
    const bool eq = is_eq(topo.topology.gas.presence, has_gas);
    SlowCtrlRow r{};
    r.domain_key = "gas";
    r.display_name = "GAS/mfc";
    r.target_id = "mfc";
    r.presence = pres_str(topo.topology.gas.presence);
    r.equipped = eq;
    r.editable = eq;
    if (has_gas && eq && gas_snap != nullptr) {
      r.severity = SeverityFromHealth(gas_snap->health(), true);
      r.state_text = gas_snap->mfc_open() ? "FLOWING" : "CLOSED";
      r.readback_text = FmtFixed(gas_snap->flow_in_sccm(), 1) + " sccm / " +
                        FmtFixed(gas_snap->box_pressure_kpa(), 2) + " kPa";
      r.setpoint_text = FmtFixed(gas_snap->flow_set_sccm(), 1) + " sccm";
      r.current_value = gas_snap->flow_set_sccm();
    } else {
      r.severity = IsaSeverity::kMuted;
      r.state_text = eq ? "OFFLINE" : "UNEQUIPPED";
      r.readback_text = eq ? "0.0 sccm" : "(not fitted)";
      r.setpoint_text = eq ? "15.0 sccm" : "-";
      r.current_value = 15.0;
    }
    r.unit = "sccm";
    rows.push_back(std::move(r));
  }

  // 3. Env
  {
    const auto env_snaps = muon::instrument::CollectSnapshotEnvs(ov);
    const bool has_env = (st.env_online || st.station_online) && !env_snaps.empty();
    const bool eq = is_eq(topo.topology.env_internal.presence, has_env);
    SlowCtrlRow r{};
    r.domain_key = "env";
    r.display_name = "ENV/internal";
    r.target_id = "internal";
    r.presence = pres_str(topo.topology.env_internal.presence);
    r.equipped = eq;
    r.editable = false;
    if (has_env) {
      const auto& e0 = *env_snaps.front();
      const bool cond_risk =
          (e0.humidity_rh() >= 85.0) || ((e0.temperature_c() - e0.dewpoint_c()) <= 2.0 &&
                                         e0.humidity_rh() > 0.0);
      r.severity = cond_risk ? IsaSeverity::kFault
                             : SeverityFromHealth(e0.health(), true);
      r.state_text = cond_risk ? "COND_RISK" : "NOMINAL";
      r.readback_text = FmtFixed(e0.temperature_c(), 1) + " C / " +
                        FmtFixed(e0.humidity_rh(), 1) + "% RH";
      r.setpoint_text = "DewPt " + FmtFixed(e0.dewpoint_c(), 1) + " C";
    } else {
      r.severity = IsaSeverity::kMuted;
      r.state_text = eq ? "OFFLINE" : "UNEQUIPPED";
      r.readback_text = eq ? "- C / - % RH" : "(not fitted)";
      r.setpoint_text = "(read-only)";
    }
    rows.push_back(std::move(r));
  }

  // 4. Pose
  {
    const auto* pose_snap = muon::instrument::FindSnapshotPose(ov);
    const bool has_pose = st.pose_online || (st.station_online && pose_snap != nullptr);
    const bool eq = is_eq(topo.topology.pose.presence, has_pose);
    SlowCtrlRow r{};
    r.domain_key = "pose";
    r.display_name = "POSE/inclinometer";
    r.target_id = "pose";
    r.presence = pres_str(topo.topology.pose.presence);
    r.equipped = eq;
    r.editable = false;
    if (has_pose && eq && pose_snap != nullptr) {
      const auto& att = pose_snap->attitude();
      r.severity = SeverityFromHealth(pose_snap->health(), true);
      r.state_text = att.tare_locked() ? "TARED" : "NOMINAL";
      r.readback_text = "R=" + FmtFixed(att.roll_deg(), 2) + " P=" +
                        FmtFixed(att.pitch_deg(), 2) + " deg";
      r.setpoint_text = "Y=" + FmtFixed(att.yaw_deg(), 1) + " deg";
    } else {
      r.severity = IsaSeverity::kMuted;
      r.state_text = eq ? "OFFLINE" : "UNEQUIPPED";
      r.readback_text = eq ? "R=0.00 P=0.00 deg" : "(not fitted)";
      r.setpoint_text = "(tare only)";
    }
    rows.push_back(std::move(r));
  }

  // 5. LV
  {
    const auto* lv_snap = muon::instrument::FindSnapshotLv(ov);
    const bool has_lv = (st.lv_online || st.station_online) && lv_snap != nullptr &&
                        lv_snap->rails_size() > 0;
    const bool eq = is_eq(topo.topology.lv.presence, has_lv);
    SlowCtrlRow r{};
    r.domain_key = "lv";
    if (has_lv) {
      const auto& rail = lv_snap->rails(0);
      r.display_name = "LV/" + rail.rail_id();
      r.target_id = rail.rail_id();
      r.presence = pres_str(topo.topology.lv.presence);
      r.equipped = true;
      r.editable = true;
      r.severity = SeverityFromHealth(lv_snap->health(), true);
      r.state_text = rail.enabled() ? "ON" : "OFF";
      r.readback_text =
          FmtFixed(rail.voltage_v(), 2) + " V / " + FmtFixed(rail.current_a(), 2) + " A";
      r.setpoint_text = rail.enabled() ? "1 (ENABLED)" : "0 (DISABLED)";
      r.current_value = rail.enabled() ? 1.0 : 0.0;
    } else {
      r.display_name = "LV/fe_12v";
      r.target_id = "fe_12v";
      r.presence = pres_str(topo.topology.lv.presence);
      r.equipped = eq;
      r.editable = eq;
      r.severity = IsaSeverity::kMuted;
      r.state_text = eq ? "OFFLINE" : "UNEQUIPPED";
      r.readback_text = eq ? "0.00 V / 0.00 A" : "(not fitted)";
      r.setpoint_text = eq ? "1 (ENABLED)" : "-";
      r.current_value = 1.0;
    }
    r.unit = "bool(0/1)";
    rows.push_back(std::move(r));
  }

  return rows;
}

void PollSnapshotOnce(muon::backbone::BackboneContext& ctx,
                      const MuonctlResolvedTopology& topo,
                      const DynamicRpcCatalog& catalog,
                      int timeout_ms,
                      TuiRuntimeState& state) {
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(std::clamp(timeout_ms, 100, 1000));
  muon::v1::GetStatusRequest greq;
  greq.set_request_id("muonctl-tui-poll");

  auto cache_proto_topic = [&](const std::string& topic, const google::protobuf::Message& msg) {
    std::string bytes;
    if (!msg.SerializeToString(&bytes)) return;
    Json j;
    std::string pretty = "{}";
    if (catalog.DecodeStateTopicToJson(topic, bytes, j)) {
      pretty = j.dump(2);
    }
    std::lock_guard<std::mutex> lk(state.mu);
    auto& rec = state.lvc_topics[topic];
    rec.topic = topic;
    if (rec.msg_count == 0U) rec.msg_count = 1U;
    rec.last_bytes = bytes.size();
    rec.pretty_json = std::move(pretty);
  };

  bool got_station_overview = false;
  bool hv_populated = false;
  bool gas_populated = false;
  bool env_populated = false;
  bool pose_populated = false;
  bool lv_populated = false;

  if (IsEndpointLikelyReachable(topo.station_rpc)) {
    muon::backbone::ControlClient cli(ctx, topo.station_rpc);
    const auto ov = cli.call<muon::v1::GetStatusRequest, muon::v1::StationOverview>(
        "instrument", "GetOverview", greq, ropts);
    if (ov.status.ok) {
      const auto* hv_s = muon::instrument::FindSnapshotHv(ov.reply);
      const auto* gas_s = muon::instrument::FindSnapshotGas(ov.reply);
      const auto env_s = muon::instrument::CollectSnapshotEnvs(ov.reply);
      const auto* pose_s = muon::instrument::FindSnapshotPose(ov.reply);
      const auto* lv_s = muon::instrument::FindSnapshotLv(ov.reply);
      got_station_overview = true;
      hv_populated = (hv_s != nullptr &&
                      (hv_s->channels_size() > 0 ||
                       hv_s->health() != muon::v1::HEALTH_UNSPECIFIED));
      gas_populated =
          (gas_s != nullptr &&
           (gas_s->health() != muon::v1::HEALTH_UNSPECIFIED ||
            gas_s->mfc_open() || gas_s->flow_set_sccm() > 0.0 ||
            gas_s->flow_in_sccm() > 0.0));
      env_populated = !env_s.empty();
      pose_populated =
          (pose_s != nullptr &&
           (pose_s->health() != muon::v1::HEALTH_UNSPECIFIED ||
            pose_s->has_attitude()));
      lv_populated = (lv_s != nullptr &&
                      (lv_s->rails_size() > 0 ||
                       lv_s->health() != muon::v1::HEALTH_UNSPECIFIED));
      {
        std::lock_guard<std::mutex> lk(state.mu);
        state.station_online = true;
        state.hv_online = state.hv_online || hv_populated;
        state.gas_online = state.gas_online || gas_populated;
        state.env_online = state.env_online || env_populated;
        state.pose_online = state.pose_online || pose_populated;
        state.lv_online = state.lv_online || lv_populated;
        state.overview = ov.reply;
        state.instrument = ov.reply.instrument();
      }
      cache_proto_topic("state/instrument/overview", ov.reply);
      cache_proto_topic("state/instrument/status", ov.reply.instrument());
    }
    const auto sr = cli.call<muon::v1::GetStatusRequest, muon::v1::ScenarioReplayStatus>(
        "scenario_replay", "GetStatus", greq, ropts);
    if (sr.status.ok) {
      std::lock_guard<std::mutex> lk(state.mu);
      state.scenario_replay_online = true;
      state.scenario_replay = sr.reply;
    } else {
      std::lock_guard<std::mutex> lk(state.mu);
      state.scenario_replay_online = false;
    }
    cli.stop();
  } else {
    std::lock_guard<std::mutex> lk(state.mu);
    state.scenario_replay_online = false;
  }

  // Fallback / standalone slow-control domain RPC polling (e.g. per-domain muon_domaind topology
  // without muon_stationd, or domains hosted on separate endpoints not aggregated in GetOverview).
  if (!got_station_overview || !hv_populated || !gas_populated || !env_populated ||
      !pose_populated || !lv_populated) {
    std::map<std::string, std::unique_ptr<muon::backbone::ControlClient>> dom_clients;
    auto get_dom_cli = [&](const std::string& ep) -> muon::backbone::ControlClient* {
      if (!IsEndpointLikelyReachable(ep)) return nullptr;
      auto it = dom_clients.find(ep);
      if (it != dom_clients.end()) return it->second.get();
      auto created = std::make_unique<muon::backbone::ControlClient>(ctx, ep);
      auto* raw = created.get();
      dom_clients.emplace(ep, std::move(created));
      return raw;
    };

    using muon::instrument::DomainPresence;
    auto want_poll = [&](bool already_pop, DomainPresence pres) {
      if (already_pop) return false;
      if (topo.topology_loaded && pres == DomainPresence::kDisabled) return false;
      return true;
    };

    if (want_poll(hv_populated, topo.topology.hv.presence)) {
      if (auto* cli = get_dom_cli(topo.RpcForService("hv"))) {
        const auto r = cli->call<muon::v1::GetStatusRequest, muon::v1::HvStatus>(
            "hv", "GetStatus", greq, ropts);
        if (r.status.ok) {
          {
            std::lock_guard<std::mutex> lk(state.mu);
            state.hv_online = true;
            muon::instrument::UpsertSnapshotHv(state.overview, r.reply);
          }
          cache_proto_topic("state/domain/hv/status", r.reply);
        }
      }
    }

    if (want_poll(gas_populated, topo.topology.gas.presence)) {
      if (auto* cli = get_dom_cli(topo.RpcForService("gas"))) {
        const auto r = cli->call<muon::v1::GetStatusRequest, muon::v1::GasStatus>(
            "gas", "GetStatus", greq, ropts);
        if (r.status.ok) {
          {
            std::lock_guard<std::mutex> lk(state.mu);
            state.gas_online = true;
            muon::instrument::UpsertSnapshotGas(state.overview, r.reply);
          }
          cache_proto_topic("state/domain/gas/status", r.reply);
        }
      }
    }

    if (want_poll(env_populated, topo.topology.env_internal.presence)) {
      if (auto* cli = get_dom_cli(topo.RpcForService("env/internal"))) {
        auto r = cli->call<muon::v1::GetStatusRequest, muon::v1::EnvStatus>(
            "env/internal", "GetStatus", greq, ropts);
        if (!r.status.ok) {
          r = cli->call<muon::v1::GetStatusRequest, muon::v1::EnvStatus>(
              "env", "GetStatus", greq, ropts);
        }
        if (r.status.ok) {
          {
            std::lock_guard<std::mutex> lk(state.mu);
            state.env_online = true;
            muon::instrument::UpsertSnapshotEnv(state.overview, r.reply,
                                                "state/domain/env/internal/status", "env/internal");
          }
          cache_proto_topic("state/domain/env/internal/status", r.reply);
        }
      }
    }

    if (want_poll(pose_populated, topo.topology.pose.presence)) {
      if (auto* cli = get_dom_cli(topo.RpcForService("pose"))) {
        const auto r = cli->call<muon::v1::GetStatusRequest, muon::v1::PoseStatus>(
            "pose", "GetStatus", greq, ropts);
        if (r.status.ok) {
          {
            std::lock_guard<std::mutex> lk(state.mu);
            state.pose_online = true;
            muon::instrument::UpsertSnapshotPose(state.overview, r.reply);
          }
          cache_proto_topic("state/domain/pose/status", r.reply);
        }
      }
    }

    if (want_poll(lv_populated, topo.topology.lv.presence)) {
      if (auto* cli = get_dom_cli(topo.RpcForService("lv"))) {
        const auto r = cli->call<muon::v1::GetStatusRequest, muon::v1::LvStatus>(
            "lv", "GetStatus", greq, ropts);
        if (r.status.ok) {
          {
            std::lock_guard<std::mutex> lk(state.mu);
            state.lv_online = true;
            muon::instrument::UpsertSnapshotLv(state.overview, r.reply);
          }
          cache_proto_topic("state/domain/lv/status", r.reply);
        }
      }
    }

    for (auto& kv : dom_clients) {
      kv.second->stop();
    }
  }

  if (IsEndpointLikelyReachable(topo.daq_rpc)) {
    muon::backbone::ControlClient cli(ctx, topo.daq_rpc);
    const auto dr = cli.call<muon::v1::GetStatusRequest, muon::v1::DaqStatus>(
        "daq", "GetStatus", greq, ropts);
    cli.stop();
    if (dr.status.ok && dr.reply.identity().domain() != "replay" &&
        dr.reply.identity().instance_id().find("replay") == std::string::npos) {
      {
        std::lock_guard<std::mutex> lk(state.mu);
        state.daq_online = true;
        state.daq = dr.reply;
      }
      cache_proto_topic("state/daq/status", dr.reply);
    }
  }

  bool got_replay = false;
  if (!topo.replay_rpc.empty() && topo.replay_rpc != "none" &&
      IsEndpointLikelyReachable(topo.replay_rpc)) {
    muon::backbone::ControlClient cli(ctx, topo.replay_rpc);
    const auto rr = cli.call<muon::v1::GetStatusRequest, muon::v1::ReplayStatus>(
        "replay", "GetReplayStatus", greq, ropts);
    cli.stop();
    if (rr.status.ok) {
      got_replay = true;
      {
        std::lock_guard<std::mutex> lk(state.mu);
        state.replay_online = true;
        state.replay = rr.reply;
      }
      cache_proto_topic("state/daq_replay/status", rr.reply);
    }
  }
  if (!got_replay) {
    std::lock_guard<std::mutex> lk(state.mu);
    state.replay_online = false;
  }

  if (IsEndpointLikelyReachable(topo.pipe_rpc)) {
    muon::backbone::ControlClient cli(ctx, topo.pipe_rpc);
    const auto pr = cli.call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
        "pipeline", "GetStatus", greq, ropts);
    cli.stop();
    if (pr.status.ok) {
      {
        std::lock_guard<std::mutex> lk(state.mu);
        state.pipe_online = true;
        state.pipe = pr.reply;
        const double ev_hz = pr.reply.window_event_rate_hz() > 0.0
                                 ? pr.reply.window_event_rate_hz()
                                 : pr.reply.event_rate_hz();
        state.event_rate_hist.push_back(ev_hz);
        if (state.event_rate_hist.size() > 40U) state.event_rate_hist.pop_front();
        state.clean_track_hist.push_back(pr.reply.clean_track_rate_hz());
        if (state.clean_track_hist.size() > 40U) state.clean_track_hist.pop_front();
      }
      cache_proto_topic("state/pipeline/metrics", pr.reply);
    }
  }
}

ftxui::Element RenderProjectionGrid(const muon::v1::PipelineTapSample* tap,
                                    bool has_tap,
                                    bool is_xz,
                                    bool ascii_mode) {
  constexpr int kWidth = 25;
  constexpr double kHalfSpanMm = 200.0;
  std::array<std::string, 5> rows = {
      std::string(kWidth, '.'),
      std::string(kWidth, ' '),
      std::string(kWidth, '.'),
      std::string(kWidth, ' '),
      std::string(kWidth, '.'),
  };
  auto mm_to_col = [&](double mm) -> int {
    const double norm = (std::clamp(mm, -kHalfSpanMm, kHalfSpanMm) + kHalfSpanMm) /
                        (2.0 * kHalfSpanMm);
    return std::clamp(static_cast<int>(std::round(norm * static_cast<double>(kWidth - 1))),
                      0, kWidth - 1);
  };

  if (has_tap && tap != nullptr) {
    // 6-plane Micromegas Z geometry: L0..L2 increasing downward (0..322 mm X-Z, 18..340 mm Y-Z).
    const std::array<double, 5> kRowZMm =
        is_xz ? std::array<double, 5>{0.0, 80.0, 160.0, 241.0, 322.0}
              : std::array<double, 5>{18.0, 99.0, 180.0, 260.0, 340.0};
    for (const auto& tr : tap->tracks()) {
      for (std::size_t r = 0; r < 5U; ++r) {
        const double dz = kRowZMm[r] - tr.ref_z_mm();
        const double coord = is_xz ? (tr.x0_mm() + tr.kx() * dz) : (tr.y0_mm() + tr.ky() * dz);
        const double slope = is_xz ? tr.kx() : tr.ky();
        // Z increases downward: dx/dz > 0 leans right ('\\'), dx/dz < 0 leans left ('/').
        const char ch = (std::abs(slope) < 0.08) ? '|' : ((slope > 0.0) ? '\\' : '/');
        rows[r][static_cast<std::size_t>(mm_to_col(coord))] = ch;
      }
    }
    for (const auto& sp : tap->spacepoints()) {
      const int lyr = std::clamp(sp.layer(), 0, 2);
      const std::size_t r = static_cast<std::size_t>(lyr * 2);
      const double coord = is_xz ? sp.x_mm() : sp.y_mm();
      rows[r][static_cast<std::size_t>(mm_to_col(coord))] = '*';
    }
    for (const auto& cl : tap->clusters()) {
      if ((is_xz && cl.axis() == 0U) || (!is_xz && cl.axis() == 1U)) {
        const std::size_t r = static_cast<std::size_t>(std::min<std::uint32_t>(2U, cl.layer()) * 2U);
        rows[r][static_cast<std::size_t>(mm_to_col(cl.center_mm()))] = '*';
      }
    }
    for (const auto& h : tap->hits()) {
      if ((is_xz && h.axis() == 0U) || (!is_xz && h.axis() == 1U)) {
        const std::size_t r = static_cast<std::size_t>(std::min<std::uint32_t>(2U, h.layer()) * 2U);
        rows[r][static_cast<std::size_t>(mm_to_col(h.coord_mm()))] = '*';
      }
    }
  } else {
    // Clean idle centerline guide on 3-layer 6-plane telescope
    rows[0][kWidth / 2] = '+';
    rows[2][kWidth / 2] = '+';
    rows[4][kWidth / 2] = '+';
  }

  const std::string title = is_xz ? "6-Plane X-Z View (L0X/L1X/L2X)"
                                  : "6-Plane Y-Z View (L0Y/L1Y/L2Y)";
  if (!ascii_mode) {
    // Rich Terminal Mode: high-resolution 2x4 sub-cell Unicode Braille (`U+2800..U+28FF`) chamber canvas!
    constexpr int kBCols = 25;
    constexpr int kBRows = 5;
    std::vector<std::vector<std::uint8_t>> bmasks(
        static_cast<std::size_t>(kBRows),
        std::vector<std::uint8_t>(static_cast<std::size_t>(kBCols), 0U));
    // Chamber Micromegas plane guides (L0 at py=1, L1 at py=9, L2 at py=17) + centerline
    for (int px = 0; px < kBCols * 2; px += 2) {
      SetBrailleSubpixel(bmasks, px, 1, kBCols, kBRows);
      SetBrailleSubpixel(bmasks, px, 9, kBCols, kBRows);
      SetBrailleSubpixel(bmasks, px, 17, kBCols, kBRows);
    }
    for (int py = 0; py < kBRows * 4; py += 2) {
      SetBrailleSubpixel(bmasks, kBCols, py, kBCols, kBRows);
    }
    auto mm_to_bpx = [&](double mm) -> int {
      const double norm =
          (std::clamp(mm, -kHalfSpanMm, kHalfSpanMm) + kHalfSpanMm) / (2.0 * kHalfSpanMm);
      return std::clamp(static_cast<int>(std::round(norm * static_cast<double>(kBCols * 2 - 1))),
                        0, kBCols * 2 - 1);
    };
    if (has_tap && tap != nullptr) {
      const double z_top = is_xz ? 0.0 : 18.0;
      const double z_bot = is_xz ? 322.0 : 340.0;
      for (const auto& tr : tap->tracks()) {
        for (int py = 0; py < kBRows * 4; ++py) {
          const double frac = static_cast<double>(py) / static_cast<double>(kBRows * 4 - 1);
          const double z = z_top + frac * (z_bot - z_top);
          const double dz = z - tr.ref_z_mm();
          const double coord = is_xz ? (tr.x0_mm() + tr.kx() * dz) : (tr.y0_mm() + tr.ky() * dz);
          SetBrailleSubpixel(bmasks, mm_to_bpx(coord), py, kBCols, kBRows);
        }
      }
      for (const auto& sp : tap->spacepoints()) {
        const int py = std::clamp(sp.layer(), 0, 2) * 8 + 1;
        const double coord = is_xz ? sp.x_mm() : sp.y_mm();
        const int px = mm_to_bpx(coord);
        SetBrailleSubpixel(bmasks, px, py, kBCols, kBRows);
        SetBrailleSubpixel(bmasks, px, std::min(kBRows * 4 - 1, py + 1), kBCols, kBRows);
      }
    }
    return ftxui::vbox({
        ftxui::text(title) | ftxui::bold | ftxui::color(PhysicsTraceColor(false)),
        ftxui::text("L0 [" + RenderBrailleRowString(bmasks[0]) + "]") |
            ftxui::color(PhysicsTraceColor(false)),
        ftxui::text("   [" + RenderBrailleRowString(bmasks[1]) + "]") |
            ftxui::color(PhysicsTraceColor(false)),
        ftxui::text("L1 [" + RenderBrailleRowString(bmasks[2]) + "]") |
            ftxui::color(PhysicsTraceColor(false)),
        ftxui::text("   [" + RenderBrailleRowString(bmasks[3]) + "]") |
            ftxui::color(PhysicsTraceColor(false)),
        ftxui::text("L2 [" + RenderBrailleRowString(bmasks[4]) + "]") |
            ftxui::color(PhysicsTraceColor(false)),
        ftxui::text("   -200mm       0       +200mm") | StyleForSeverity(IsaSeverity::kMuted, false),
    });
  }
  return ftxui::vbox({
      ftxui::text(title) | ftxui::bold | ftxui::color(ftxui::Color::CyanLight),
      ftxui::text("L0 [" + rows[0] + "]"),
      ftxui::text("   [" + rows[1] + "]"),
      ftxui::text("L1 [" + rows[2] + "]"),
      ftxui::text("   [" + rows[3] + "]"),
      ftxui::text("L2 [" + rows[4] + "]"),
      ftxui::text("   -200mm       0       +200mm") | ftxui::color(ftxui::Color::GrayDark),
  });
}

}  // namespace

bool ShouldUseAsciiTui(bool force_ascii,
                       bool force_unicode,
                       const char* term_env,
                       const char* locale_env,
                       const char* tty_path_override) {
  if (force_ascii) {
    return true;
  }
  if (force_unicode) {
    return false;
  }

  // 1. Hardware serial UART console auto-detection (/dev/ttyS*, ttyAMA*, ttyFIQ*, ttyUSB*, ttyACM*).
  std::string tty_str;
  if (tty_path_override != nullptr) {
    tty_str = tty_path_override;
  } else if (::isatty(STDOUT_FILENO) == 1) {
    if (const char* tn = ::ttyname(STDOUT_FILENO); tn != nullptr) {
      tty_str = tn;
    }
  }
  if (IsSerialUartTtyPath(tty_str)) {
    return true;
  }

  // 2. Legacy 7-bit terminal types (note: UTF-8 TERM=linux, xterm-256color, tmux, screen stay Rich!).
  const char* term_c = (term_env != nullptr) ? term_env : std::getenv("TERM");
  const std::string term = (term_c != nullptr) ? ToLowerStr(term_c) : std::string{};
  if (term == "vt100" || term == "vt102" || term == "vt220" || term == "dumb") {
    return true;
  }

  // 3. Non-UTF-8 locale ("C", "POSIX", or missing UTF-8 tag).
  std::string loc;
  if (locale_env != nullptr) {
    loc = locale_env;
  } else if (const char* lc_all = std::getenv("LC_ALL"); lc_all != nullptr && lc_all[0] != '\0') {
    loc = lc_all;
  } else if (const char* lc_ct = std::getenv("LC_CTYPE"); lc_ct != nullptr && lc_ct[0] != '\0') {
    loc = lc_ct;
  } else if (const char* lang = std::getenv("LANG"); lang != nullptr && lang[0] != '\0') {
    loc = lang;
  }

  const std::string loc_low = ToLowerStr(loc);
  if (loc_low.empty() || loc_low == "c" || loc_low == "posix" || !ContainsUtf8Tag(loc_low)) {
    return true;
  }
  return false;
}

std::string SanitizePixelGlyphToAscii(std::string_view glyph) {
  if (glyph.empty()) {
    return " ";
  }
  if (glyph.size() == 1U) {
    const auto c = static_cast<unsigned char>(glyph[0]);
    if (c >= 0x20U && c < 0x7FU) {
      return std::string(glyph);
    }
    return " ";
  }

  const std::uint32_t cp = DecodeFirstCodepoint(glyph);
  // Box drawing block U+2500..U+257F
  if (cp >= 0x2500U && cp <= 0x257FU) {
    if (cp == 0x2500U || cp == 0x2501U || cp == 0x2504U || cp == 0x2505U ||
        cp == 0x2508U || cp == 0x2509U || cp == 0x254CU || cp == 0x254DU ||
        cp == 0x2550U || cp == 0x2574U || cp == 0x2576U || cp == 0x2578U ||
        cp == 0x257AU || cp == 0x257CU || cp == 0x257EU) {
      return "-";
    }
    if (cp == 0x2502U || cp == 0x2503U || cp == 0x2506U || cp == 0x2507U ||
        cp == 0x250AU || cp == 0x250BU || cp == 0x254EU || cp == 0x254FU ||
        cp == 0x2551U || cp == 0x2575U || cp == 0x2577U || cp == 0x2579U ||
        cp == 0x257BU || cp == 0x257DU || cp == 0x257FU) {
      return "|";
    }
    return "+";
  }

  // Block elements U+2580..U+259F
  if (cp >= 0x2580U && cp <= 0x259FU) {
    if (cp == 0x2591U) return ".";  // Light shade ░
    if (cp == 0x2581U || cp == 0x2582U) return "_";
    if (cp == 0x2583U || cp == 0x2584U) return "=";
    return "#";
  }

  // Geometric shapes U+25A0..U+25FF
  if (cp >= 0x25A0U && cp <= 0x25FFU) {
    if (cp == 0x25B2U || cp == 0x25B4U) return "^";
    if (cp == 0x25BCU || cp == 0x25BEU) return "v";
    if (cp == 0x25B6U || cp == 0x25B8U) return ">";
    if (cp == 0x25C0U || cp == 0x25C2U) return "<";
    return "*";
  }

  // Braille patterns U+2800..U+28FF
  if (cp >= 0x2800U && cp <= 0x28FFU) {
    return (cp == 0x2800U) ? " " : "*";
  }

  // Common scientific & UI symbols
  switch (cp) {
    case 0x00B0U: return "o";  // °
    case 0x00B7U: return "*";  // ·
    case 0x2022U: return "*";  // •
    case 0x03BCU: return "u";  // μ
    case 0x00B5U: return "u";  // µ
    case 0x0394U: return "d";  // Δ
    case 0x2192U: return ">";  // →
    case 0x2190U: return "<";  // ←
    case 0x2191U: return "^";  // ↑
    case 0x2193U: return "v";  // ↓
    case 0x2013U:
    case 0x2014U: return "-";  // – —
    default: break;
  }
  return "?";
}

std::string ScrubHighBytesToAscii(std::string_view s) {
  std::string out;
  out.reserve(s.size());
  std::size_t i = 0U;
  while (i < s.size()) {
    const auto b = static_cast<unsigned char>(s[i]);
    if (b < 0x80U) {
      out.push_back(s[i]);
      ++i;
      continue;
    }
    std::size_t seq_len = 1U;
    if ((b & 0xE0U) == 0xC0U && i + 1U < s.size()) seq_len = 2U;
    else if ((b & 0xF0U) == 0xE0U && i + 2U < s.size()) seq_len = 3U;
    else if ((b & 0xF8U) == 0xF0U && i + 3U < s.size()) seq_len = 4U;
    out += SanitizePixelGlyphToAscii(s.substr(i, seq_len));
    i += seq_len;
  }
  return out;
}

int RunMuonctlTui(muon::backbone::BackboneContext& ctx,
                  const MuonctlResolvedTopology& topo,
                  const MuonctlTuiOptions& opts) {
  const bool ascii_mode = ShouldUseAsciiTui(opts.force_ascii, opts.force_unicode);

  DynamicRpcCatalog catalog;
  std::string desc_err;
  (void)catalog.LoadDefaultOrPath(opts.descriptor_path, desc_err);

  TuiRuntimeState state{};
  // Seed canonical LVC topic directory so F6 is immediately browsable even before messages arrive.
  for (const char* seed_topic : {"state/instrument/overview", "state/instrument/status",
                                 "state/daq/status", "state/pipeline/metrics",
                                 "state/domain/hv/status", "state/domain/gas/status",
                                 "state/domain/env/internal/status", "state/domain/pose/status"}) {
    state.lvc_topics[seed_topic] = LvcTopicRecord{seed_topic, 0ULL, 0U, "{}"};
  }

  auto is_replay_pane_visible = [&](const TuiRuntimeState& s) -> bool {
    if (topo.replay_rpc.empty() || topo.replay_rpc == "none") {
      return false;
    }
    return s.replay_online || s.scenario_replay_online;
  };

  // Initial synchronous snapshot poll (fast non-blocking skip for absent ipc:// sockets).
  PollSnapshotOnce(ctx, topo, catalog, opts.dump_frame ? std::min(300, opts.timeout_ms) : opts.timeout_ms,
                   state);

  int active_tab = std::clamp(opts.initial_tab, 1, 6) - 1;  // 0..5
  int slowctrl_sel = 0;
  int pipeline_sel = 0;
  int lvc_sel = 0;

  ActiveModalKind modal_kind = ActiveModalKind::kNone;
  // CRITICAL SAFETY REQUIREMENT: Index 0 in every modal action container is [ Cancel ]!
  int confirm_modal_focus = 0;
  int edit_modal_focus = 0;
  int edit_cursor_pos = 0;
  bool edit_select_all = true;
  SlowCtrlRow editing_row{};
  std::string edit_target_str{};

  if (opts.initial_modal == "safe_standby") {
    modal_kind = ActiveModalKind::kSafeStandby;
    confirm_modal_focus = 0;
  } else if (opts.initial_modal == "abort") {
    modal_kind = ActiveModalKind::kAbort;
    confirm_modal_focus = 0;
  } else if (opts.initial_modal == "slowctrl_edit") {
    std::lock_guard<std::mutex> lk(state.mu);
    const auto rows = BuildSlowCtrlRows(topo, state);
    if (!rows.empty()) {
      editing_row = rows[0];
      edit_target_str = FmtFixed(editing_row.current_value + 20.0, 1);
      edit_cursor_pos = static_cast<int>(edit_target_str.size());
      edit_select_all = true;
      modal_kind = ActiveModalKind::kSlowCtrlEdit;
      edit_modal_focus = 0;
    }
  }

  std::unique_ptr<muon::backbone::StateSubscriber> tap_sub;
  auto disable_active_tap = [&]() {
    std::string prev_stage;
    {
      std::lock_guard<std::mutex> lk(state.mu);
      if (state.tap_active && !state.tapped_stage_id.empty()) {
        prev_stage = state.tapped_stage_id;
      }
      state.tap_active = false;
      state.tapped_stage_id.clear();
    }
    if (tap_sub) {
      tap_sub->stop();
      tap_sub.reset();
    }
    if (!prev_stage.empty() && IsEndpointLikelyReachable(topo.pipe_rpc)) {
      muon::backbone::ControlClient cli(ctx, topo.pipe_rpc);
      muon::backbone::ControlCallOptions ropts{};
      ropts.timeout = std::chrono::milliseconds(500);
      muon::v1::ConfigureTapRequest req;
      req.set_stage_id(prev_stage);
      req.set_enable(false);
      (void)cli.call<muon::v1::ConfigureTapRequest, muon::v1::CommandResponse>(
          "pipeline", "ConfigureTap", req, ropts);
      cli.stop();
    }
  };

  auto toggle_selected_stage_tap = [&]() {
    std::string target_stage;
    bool currently_tapped = false;
    {
      std::lock_guard<std::mutex> lk(state.mu);
      if (state.pipe.stages_size() > 0) {
        const int idx = std::clamp(pipeline_sel, 0, state.pipe.stages_size() - 1);
        target_stage = state.pipe.stages(idx).stage_id();
      } else {
        static constexpr std::array<const char*, 4> kDefaultStages = {
            "raw_unpack", "strip_cluster", "spacepoint_3zone", "track_fit_3d"};
        target_stage = kDefaultStages[static_cast<std::size_t>(std::clamp(pipeline_sel, 0, 3))];
      }
      currently_tapped = (state.tap_active && state.tapped_stage_id == target_stage);
    }

    disable_active_tap();
    if (currently_tapped) {
      std::lock_guard<std::mutex> lk(state.mu);
      state.status_banner = "Disabled NodeTap on stage '" + target_stage + "'";
      return;
    }

    if (!IsEndpointLikelyReachable(topo.pipe_rpc)) {
      std::lock_guard<std::mutex> lk(state.mu);
      state.status_banner = "Pipeline RPC unreachable (" + topo.pipe_rpc + ")";
      return;
    }

    muon::backbone::ControlClient cli(ctx, topo.pipe_rpc);
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(std::max(200, opts.timeout_ms));
    muon::v1::ConfigureTapRequest req;
    req.set_stage_id(target_stage);
    req.set_enable(true);
    req.set_policy(muon::v1::TAP_POLICY_LATEST_HZ);
    req.set_max_rate_hz(5.0);
    const auto res = cli.call<muon::v1::ConfigureTapRequest, muon::v1::CommandResponse>(
        "pipeline", "ConfigureTap", req, ropts);
    cli.stop();

    if (!res.status.ok || !res.reply.accepted()) {
      std::lock_guard<std::mutex> lk(state.mu);
      state.status_banner = "ConfigureTap(" + target_stage + ") rejected: " +
                            (!res.status.ok ? res.status.detail : res.reply.message());
      return;
    }

    const auto eps = topo.StateEndpointsForTap();
    for (const auto& ep : eps) {
      if (IsEndpointLikelyReachable(ep)) {
        tap_sub = std::make_unique<muon::backbone::StateSubscriber>(ctx, ep);
        tap_sub->subscribe("tap/pipeline/" + target_stage);
        tap_sub->set_handler([&](std::string_view topic, std::string_view payload) {
          muon::v1::PipelineTapSample sample;
          if (sample.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
            std::lock_guard<std::mutex> lk(state.mu);
            state.latest_tap = std::move(sample);
            state.has_tap_sample = true;
            auto& rec = state.lvc_topics[std::string(topic)];
            rec.topic = std::string(topic);
            rec.msg_count += 1U;
            rec.last_bytes = payload.size();
            rec.pretty_json = TapSampleToJson(state.latest_tap).dump(2);
          }
        });
        tap_sub->start();
        break;
      }
    }

    std::lock_guard<std::mutex> lk(state.mu);
    state.tapped_stage_id = target_stage;
    state.tap_active = true;
    state.status_banner = "Armed NodeTap on tap/pipeline/" + target_stage + " (5 Hz)";
  };

  auto execute_confirmed_modal_action = [&]() {
    const ActiveModalKind kind = modal_kind;
    modal_kind = ActiveModalKind::kNone;
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(std::max(250, opts.timeout_ms));

    if (kind == ActiveModalKind::kSafeStandby || kind == ActiveModalKind::kAbort) {
      if (!IsEndpointLikelyReachable(topo.station_rpc)) {
        std::lock_guard<std::mutex> lk(state.mu);
        state.status_banner = "SafetyPreempt failed: station RPC offline (" + topo.station_rpc + ")";
        return;
      }
      muon::backbone::ControlClient cli(ctx, topo.station_rpc);
      muon::v1::SafetyCommandRequest req;
      req.set_verb(kind == ActiveModalKind::kAbort ? muon::v1::SAFETY_PREEMPTION_ABORT
                                                   : muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
      req.set_issued_by("muonctl-tui");
      req.set_reason(kind == ActiveModalKind::kAbort ? "tui_operator_abort"
                                                     : "tui_operator_safe_standby");
      const auto res = cli.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
          "instrument", "SafetyPreempt", req, ropts);
      cli.stop();
      std::lock_guard<std::mutex> lk(state.mu);
      state.status_banner =
          res.status.ok
              ? ((res.reply.accepted() ? "ACCEPTED " : "REJECTED ") + res.reply.state())
              : ("RPC error: " + res.status.detail);
    } else if (kind == ActiveModalKind::kDaqToggle) {
      bool daq_running = false;
      {
        std::lock_guard<std::mutex> lk(state.mu);
        daq_running = state.daq_online && state.daq.state() == muon::v1::DAQ_STATE_RUNNING;
      }
      if (!daq_running) {
        std::string conflict;
        if (!CheckReplayInactiveForLiveDaq(ctx, topo, opts.timeout_ms, conflict)) {
          std::lock_guard<std::mutex> lk(state.mu);
          state.status_banner = conflict;
          return;
        }
      }
      if (!IsEndpointLikelyReachable(topo.daq_rpc)) {
        std::lock_guard<std::mutex> lk(state.mu);
        state.status_banner = "DAQ RPC unreachable (" + topo.daq_rpc + ")";
        return;
      }
      muon::backbone::ControlClient cli(ctx, topo.daq_rpc);
      if (daq_running) {
        muon::v1::DaqStopRunRequest req;
        req.set_reason("muonctl_tui_stop");
        const auto res = cli.call<muon::v1::DaqStopRunRequest, muon::v1::CommandResponse>(
            "daq", "StopRun", req, ropts);
        std::lock_guard<std::mutex> lk(state.mu);
        state.status_banner = res.status.ok ? ("DAQ StopRun: " + res.reply.state())
                                            : ("DAQ StopRun failed: " + res.status.detail);
      } else {
        muon::v1::DaqStartRunRequest req;
        req.set_mode(muon::v1::DAQ_MODE_COSMIC);
        const auto res = cli.call<muon::v1::DaqStartRunRequest, muon::v1::CommandResponse>(
            "daq", "StartRun", req, ropts);
        std::lock_guard<std::mutex> lk(state.mu);
        state.status_banner = res.status.ok ? ("DAQ StartRun: " + res.reply.state())
                                            : ("DAQ StartRun failed: " + res.status.detail);
      }
      cli.stop();
    } else if (kind == ActiveModalKind::kReplayToggle) {
      bool replay_running = false;
      {
        std::lock_guard<std::mutex> lk(state.mu);
        replay_running = state.replay_online &&
                         state.replay.state() == muon::v1::DAQ_STATE_RUNNING &&
                         !state.replay.paused();
      }
      if (!replay_running) {
        std::string conflict;
        if (!CheckLiveDaqInactiveForReplay(ctx, topo, opts.timeout_ms, conflict)) {
          std::lock_guard<std::mutex> lk(state.mu);
          state.status_banner = conflict;
          return;
        }
      }
      if (!IsEndpointLikelyReachable(topo.replay_rpc)) {
        std::lock_guard<std::mutex> lk(state.mu);
        state.status_banner = "Replay RPC unreachable (" + topo.replay_rpc + ")";
        return;
      }
      muon::backbone::ControlClient cli(ctx, topo.replay_rpc);
      if (replay_running) {
        muon::v1::ReplaySimpleRequest req;
        req.set_reason("muonctl_tui_stop_replay");
        const auto res = cli.call<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
            "replay", "Stop", req, ropts);
        std::lock_guard<std::mutex> lk(state.mu);
        state.status_banner = res.status.ok ? ("Replay Stop: " + res.reply.message())
                                            : ("Replay Stop failed: " + res.status.detail);
      } else {
        muon::v1::ReplayStartRequest req;
        const auto res = cli.call<muon::v1::ReplayStartRequest, muon::v1::CommandResponse>(
            "replay", "Start", req, ropts);
        std::lock_guard<std::mutex> lk(state.mu);
        state.status_banner = res.status.ok ? ("Replay Start: " + res.reply.message())
                                            : ("Replay Start failed: " + res.status.detail);
      }
      cli.stop();
    } else if (kind == ActiveModalKind::kSlowCtrlEdit) {
      double target_val = editing_row.current_value;
      try {
        target_val = std::stod(edit_target_str);
      } catch (...) {
        std::lock_guard<std::mutex> lk(state.mu);
        state.status_banner = "Invalid numeric setpoint: '" + edit_target_str + "'";
        return;
      }
      const std::string ep = topo.RpcForService(editing_row.domain_key);
      if (!IsEndpointLikelyReachable(ep)) {
        std::lock_guard<std::mutex> lk(state.mu);
        state.status_banner = "Domain RPC unreachable (" + ep + ")";
        return;
      }
      muon::backbone::ControlClient cli(ctx, ep);
      if (editing_row.domain_key == "hv") {
        muon::v1::HvSetChannelRequest req;
        req.set_channel_id(editing_row.target_id);
        const double mag_v = std::abs(target_val);
        req.set_setpoint_v(mag_v);
        req.set_enable(mag_v > 0.0);
        req.set_issued_by("muonctl-tui");
        const auto res = cli.call<muon::v1::HvSetChannelRequest, muon::v1::CommandResponse>(
            "hv", "SetChannel", req, ropts);
        std::lock_guard<std::mutex> lk(state.mu);
        state.status_banner = res.status.ok ? ("HV SetChannel: " + res.reply.message())
                                            : ("HV SetChannel failed: " + res.status.detail);
      } else if (editing_row.domain_key == "gas") {
        muon::v1::GasSetFlowRequest req;
        req.set_flow_set_sccm(target_val);
        req.set_issued_by("muonctl-tui");
        const auto res = cli.call<muon::v1::GasSetFlowRequest, muon::v1::CommandResponse>(
            "gas", "SetFlow", req, ropts);
        std::lock_guard<std::mutex> lk(state.mu);
        state.status_banner = res.status.ok ? ("Gas SetFlow: " + res.reply.message())
                                            : ("Gas SetFlow failed: " + res.status.detail);
      } else if (editing_row.domain_key == "lv") {
        muon::v1::LvSetRailRequest req;
        req.set_rail_id(editing_row.target_id);
        req.set_enable(target_val >= 0.5);
        req.set_issued_by("muonctl-tui");
        const auto res = cli.call<muon::v1::LvSetRailRequest, muon::v1::CommandResponse>(
            "lv", "SetRail", req, ropts);
        std::lock_guard<std::mutex> lk(state.mu);
        state.status_banner = res.status.ok ? ("LV SetRail: " + res.reply.message())
                                            : ("LV SetRail failed: " + res.status.detail);
      }
      cli.stop();
    }
    PollSnapshotOnce(ctx, topo, catalog, opts.timeout_ms, state);
  };

  // Modal interactive components: [ Cancel ] is ALWAYS child #0 (strictly default-focused)!
  ftxui::ButtonOption btn_opt = ftxui::ButtonOption::Ascii();
  auto confirm_cancel_btn =
      ftxui::Button("Cancel", [&] { modal_kind = ActiveModalKind::kNone; }, btn_opt);
  auto confirm_exec_btn =
      ftxui::Button("Confirm", [&] { execute_confirmed_modal_action(); }, btn_opt);
  auto confirm_btn_row =
      ftxui::Container::Horizontal({confirm_cancel_btn, confirm_exec_btn}, &confirm_modal_focus);

  auto edit_cancel_btn =
      ftxui::Button("Cancel", [&] { modal_kind = ActiveModalKind::kNone; }, btn_opt);
  ftxui::InputOption in_opt;
  in_opt.multiline = false;
  in_opt.cursor_position = &edit_cursor_pos;
  auto edit_input = ftxui::Input(&edit_target_str, "target", in_opt);
  auto edit_apply_btn =
      ftxui::Button("Apply", [&] { execute_confirmed_modal_action(); }, btn_opt);
  auto edit_modal_controls = ftxui::Container::Horizontal(
      {edit_cancel_btn, edit_input, edit_apply_btn}, &edit_modal_focus);

  auto render_confirm_modal = [&]() -> ftxui::Element {
    const bool is_abort = (modal_kind == ActiveModalKind::kAbort);
    std::string title = "SAFETY CONFIRMATION";
    std::string diff_line;
    std::string detail_line;
    const std::string arrow = ascii_mode ? "->" : "\xE2\x86\x92";
    if (modal_kind == ActiveModalKind::kSafeStandby) {
      title = "CONFIRM SAFE STANDBY PREEMPTION";
      diff_line = "Transition: ACTIVE CAMPAIGN " + arrow + " SAFE_STANDBY (HV ramp 0 V, Gas safe)";
      detail_line = "Lease-exempt downward safety command via InstrumentControlService/SafetyPreempt.";
    } else if (modal_kind == ActiveModalKind::kAbort) {
      title = "CONFIRM EMERGENCY ABORT PREEMPTION";
      diff_line = "Transition: ALL DOMAINS " + arrow + " IMMEDIATE ABORT / TRIP";
      detail_line = "WARNING: Lease-exempt hard safety abort across station & DAQ.";
    } else if (modal_kind == ActiveModalKind::kDaqToggle) {
      bool running = false;
      {
        std::lock_guard<std::mutex> lk(state.mu);
        running = state.daq_online && state.daq.state() == muon::v1::DAQ_STATE_RUNNING;
      }
      title = running ? "CONFIRM STOP LIVE DAQ" : "CONFIRM START LIVE DAQ";
      diff_line = std::string("DAQ State: ") + (running ? "RUNNING " : "READY ") + arrow +
                  (running ? " CONFIGURED/IDLE" : " RUNNING (COSMIC)");
      detail_line = "Enforces strict Live-DAQ vs. Virtual-Replay mutual exclusion.";
    } else if (modal_kind == ActiveModalKind::kReplayToggle) {
      bool running = false;
      {
        std::lock_guard<std::mutex> lk(state.mu);
        running = state.replay_online &&
                  state.replay.state() == muon::v1::DAQ_STATE_RUNNING &&
                  !state.replay.paused();
      }
      title = running ? "CONFIRM STOP VIRTUAL REPLAY" : "CONFIRM START VIRTUAL REPLAY";
      diff_line = std::string("Replay State: ") + (running ? "PLAYING " : "IDLE ") + arrow +
                  (running ? " STOPPED" : " PLAYING (VIRTUAL CLOCK)");
      detail_line = "Pre-checks DaqService/GetStatus to prevent live hardware contention.";
    }

    auto cancel_box = ftxui::text(confirm_modal_focus == 0 ? "[> Cancel <]" : "[  Cancel  ]");
    if (confirm_modal_focus == 0) {
      cancel_box = cancel_box | ftxui::inverted | ftxui::bold;
    } else {
      cancel_box = cancel_box | ftxui::color(ftxui::Color::Default);
    }
    auto exec_box =
        ftxui::text(confirm_modal_focus == 1 ? "[> Confirm <]" : "[  Confirm  ]") |
        ftxui::color(is_abort ? ftxui::Color::RedLight : ftxui::Color::YellowLight);
    if (confirm_modal_focus == 1) {
      exec_box = exec_box | ftxui::inverted | ftxui::bold;
    }

    return ftxui::vbox({
               ftxui::text(title) | ftxui::bold |
                   ftxui::color(is_abort ? ftxui::Color::RedLight : ftxui::Color::YellowLight),
               ftxui::separator(),
               ftxui::text(diff_line) | ftxui::bold,
               ftxui::text(detail_line),
               ftxui::text("Focus defaults strictly to [ Cancel ]. Left/Right or Tab to switch, Esc to cancel.") |
                   ftxui::color(ftxui::Color::GrayDark),
               ftxui::separator(),
               ftxui::hbox({cancel_box, ftxui::text("   "), exec_box}),
           }) |
           ftxui::border |
           ftxui::color(is_abort ? ftxui::Color::RedLight : ftxui::Color::YellowLight) |
           ftxui::clear_under | ftxui::center;
  };

  auto render_slowctrl_edit_modal = [&]() -> ftxui::Element {
    double parsed_target = editing_row.current_value;
    bool valid_num = true;
    try {
      parsed_target = std::stod(edit_target_str);
    } catch (...) {
      valid_num = false;
    }
    const double eff_cur =
        (editing_row.domain_key == "hv") ? std::abs(editing_row.current_value)
                                         : editing_row.current_value;
    const double eff_target =
        (editing_row.domain_key == "hv") ? std::abs(parsed_target) : parsed_target;
    const double delta = eff_target - eff_cur;
    const std::string arrow = ascii_mode ? "->" : "\xE2\x86\x92";
    const std::string d_sym = ascii_mode ? "d=" : "\xCE\x94=";
    const std::string diff_text =
        valid_num ? ("Diff: " + FmtFixed(eff_cur, 2) + " " + editing_row.unit + " " + arrow + " " +
                     FmtFixed(eff_target, 2) + " " + editing_row.unit + " (" + d_sym +
                     FmtSignedDelta(delta, 2) + " " + editing_row.unit + ")")
                  : "Diff: <invalid numeric target>";

    auto cancel_el = ftxui::text(edit_modal_focus == 0 ? "[> Cancel <]" : "[  Cancel  ]");
    if (edit_modal_focus == 0) {
      cancel_el = cancel_el | ftxui::inverted | ftxui::bold;
    } else {
      cancel_el = cancel_el | ftxui::color(ftxui::Color::Default);
    }
    auto input_el = ftxui::hbox({
        ftxui::text("Target (" + editing_row.unit + "): "),
        edit_input->Render() | ftxui::size(ftxui::WIDTH, ftxui::EQUAL, 14) |
            (edit_modal_focus == 1 ? ftxui::inverted : ftxui::underlined),
    });
    auto apply_el = ftxui::text(edit_modal_focus == 2 ? "[> Apply <]" : "[  Apply  ]") |
                    ftxui::color(ftxui::Color::YellowLight);
    if (edit_modal_focus == 2) {
      apply_el = apply_el | ftxui::inverted | ftxui::bold;
    }

    return ftxui::vbox({
               ftxui::text("INLINE SETPOINT EDIT: " + editing_row.display_name) | ftxui::bold |
                   ftxui::color(ftxui::Color::YellowLight),
               ftxui::separator(),
               ftxui::text("Readback: " + editing_row.readback_text +
                           " | Current Setpoint: " + editing_row.setpoint_text),
               ftxui::text(diff_text) | ftxui::bold,
               ftxui::hbox({ftxui::text("Edit: "), input_el}),
               ftxui::text("Focus defaults to [ Cancel ]. Tab moves focus; Up/Down nudges target; Esc cancels.") |
                   ftxui::color(ftxui::Color::GrayDark),
               ftxui::separator(),
               ftxui::hbox({cancel_el, ftxui::text("   "), apply_el}),
           }) |
           ftxui::border | ftxui::color(ftxui::Color::YellowLight) | ftxui::clear_under |
           ftxui::center;
  };

  auto render_f1_overview = [&](const TuiRuntimeState& snap) -> ftxui::Element {
    IsaSeverity acq_sev = IsaSeverity::kNominal;
    const std::string acq_mode = AcquisitionModeText(snap, ascii_mode, acq_sev);
    const std::string inst_id =
        snap.station_online && !snap.instrument.identity().instance_id().empty()
            ? snap.instrument.identity().instance_id()
            : topo.topology.machine_id;
    const std::string lifecycle =
        snap.station_online && snap.instrument.lifecycle() != muon::v1::LIFECYCLE_STATE_UNSPECIFIED
            ? ShortLifecycleLabel(snap.instrument.lifecycle())
            : "offline_standby";
    const std::string safety =
        snap.station_online && snap.instrument.safety() != muon::v1::SAFETY_STATE_UNSPECIFIED
            ? ShortSafetyLabel(snap.instrument.safety())
            : "unknown";
    const std::string run_id =
        !snap.instrument.current_run_id().empty()
            ? snap.instrument.current_run_id()
            : (!snap.pipe.run_id().empty() ? snap.pipe.run_id()
                                           : (!snap.daq.run_id().empty() ? snap.daq.run_id() : "-"));
    const std::string lease_txt =
        !snap.instrument.authority().principal().empty()
            ? (snap.instrument.authority().principal() +
               (snap.instrument.authority().kind() != muon::v1::AUTHORITY_KIND_AUTONOMOUS
                    ? " (manual)"
                    : " (auto)"))
            : "autonomous (unheld)";
    const auto* ov_reg_snap = muon::instrument::FindSnapshotRegime(snap.overview);
    const std::string regime_txt =
        snap.station_online && ov_reg_snap != nullptr &&
                !ov_reg_snap->state().regime_label().empty()
            ? (ov_reg_snap->state().regime_label() + " ring=" +
               std::to_string(ov_reg_snap->state().ring_no()))
            : "idle";

    const double ev_hz = snap.pipe.window_event_rate_hz() > 0.0 ? snap.pipe.window_event_rate_hz()
                                                                : snap.pipe.event_rate_hz();
    const double trk_hz = snap.pipe.clean_track_rate_hz() > 0.0 ? snap.pipe.clean_track_rate_hz()
                                                                : snap.pipe.track_rate_hz();

    auto summary_pane =
        ftxui::vbox({
            ftxui::text("STATION & CAMPAIGN SUMMARY") | ftxui::bold,
            ftxui::separator(),
            ftxui::hbox({
                ftxui::text("Station: " + PadOrTrim(inst_id, 22)),
                ftxui::text(" Lifecycle: " + PadOrTrim(lifecycle, 18)),
                ftxui::text(" Safety: "),
                ftxui::text(PadOrTrim(safety, 14)) |
                    StyleForSeverity(safety == "interlocked" || safety == "fault"
                                         ? IsaSeverity::kFault
                                         : (safety == "bypass" ? IsaSeverity::kWarn
                                                               : IsaSeverity::kNominal)),
                ftxui::text(" Mode: "),
                ftxui::text(acq_mode) | StyleForSeverity(acq_sev),
            }),
            ftxui::hbox({
                ftxui::text("Run ID : " + PadOrTrim(run_id, 22)),
                ftxui::text(" Lease    : " + PadOrTrim(lease_txt, 24)),
                ftxui::text(" Regime: " + PadOrTrim(regime_txt, 22)),
                ftxui::text(" Epoch: th=" + std::to_string(snap.instrument.threshold_epoch_id()) +
                            "/g=" + std::to_string(snap.instrument.geometry_epoch_id())),
            }),
            ftxui::separator(),
            ftxui::hbox({
                ftxui::text("Event Hz : " + PadOrTrim(FmtFixed(ev_hz, 2), 9, true) + " ["),
                ftxui::text(MakeBrailleTrace1Row(snap.event_rate_hist, 14U, ascii_mode) +
                            MakeSparkline(snap.event_rate_hist, 14U, ascii_mode)) |
                    ftxui::color(PhysicsTraceColor(ascii_mode)),
                ftxui::text("]   Clean Track Hz: " + PadOrTrim(FmtFixed(trk_hz, 2), 8, true) + " ["),
                ftxui::text(MakeBrailleTrace1Row(snap.clean_track_hist, 14U, ascii_mode) +
                            MakeSparkline(snap.clean_track_hist, 14U, ascii_mode)) |
                    ftxui::color(PhysicsTraceColor(ascii_mode)),
                ftxui::text("]"),
            }),
        }) |
        ftxui::border;

    // ISA-101 Operating-Envelope Bars (DAQ, HV, GAS, ENV, POSE, QC) - zero green!
    struct EnvRow {
      std::string name;
      std::string state;
      double ratio;
      IsaSeverity sev;
      std::string metric;
    };
    std::vector<EnvRow> env_rows;

    // DAQ envelope
    const auto* ov_daq_snap = muon::instrument::FindSnapshotDaq(snap.overview);
    const auto* ov_hv_snap = muon::instrument::FindSnapshotHv(snap.overview);
    const auto* ov_gas_snap = muon::instrument::FindSnapshotGas(snap.overview);
    const auto ov_env_snaps = muon::instrument::CollectSnapshotEnvs(snap.overview);
    const auto* ov_pose_snap = muon::instrument::FindSnapshotPose(snap.overview);
    {
      const auto& d = (snap.daq_online || ov_daq_snap == nullptr) ? snap.daq : *ov_daq_snap;
      const bool on = snap.daq_online || (snap.station_online && ov_daq_snap != nullptr);
      const double slab_ratio =
          d.slab_total() > 0U
              ? (static_cast<double>(d.slab_total() - std::min(d.slab_free(), d.slab_total())) /
                 static_cast<double>(d.slab_total()))
              : (d.state() == muon::v1::DAQ_STATE_RUNNING ? 0.35 : 0.0);
      IsaSeverity sev = !on ? IsaSeverity::kMuted
                            : (d.state() == muon::v1::DAQ_STATE_FAULT
                                   ? IsaSeverity::kFault
                                   : (d.dropped_frames() > 0U ? IsaSeverity::kWarn
                                                              : IsaSeverity::kNominal));
      env_rows.push_back({"DAQ", on ? DaqStateLabel(d.state()) : "OFFLINE", slab_ratio, sev,
                          "frames=" + std::to_string(d.valid_frames()) +
                              " drop=" + std::to_string(d.dropped_frames())});
    }
    // HV envelope (uses unsigned magnitude |voltage_v| scaled to 2000 V drift ceiling so signed
    // negative Micromegas mesh/drift HV readbacks never report Vmax=0.0 V).
    {
      const bool on =
          (snap.hv_online || snap.station_online) && ov_hv_snap != nullptr &&
          ov_hv_snap->channels_size() > 0;
      double vmax = 0.0;
      bool trip = false;
      if (ov_hv_snap != nullptr) {
        for (const auto& c : ov_hv_snap->channels()) {
          vmax = std::max(vmax, std::abs(c.voltage_v()));
          trip = trip || c.tripped();
        }
      }
      IsaSeverity sev =
          trip ? IsaSeverity::kFault
               : SeverityFromHealth(
                     ov_hv_snap ? ov_hv_snap->health() : muon::v1::HEALTH_UNSPECIFIED, on);
      env_rows.push_back(EnvRow{"HV", !on ? "OFFLINE" : (trip ? "TRIP" : "NOMINAL"),
                                std::clamp(vmax / 2000.0, 0.0, 1.0), sev,
                                on ? ("Vmax=" + FmtFixed(vmax, 1) + " V (" +
                                      std::to_string(ov_hv_snap->channels_size()) + " ch)")
                                   : std::string("awaiting HV readback")});
    }
    // GAS envelope
    {
      const bool on = snap.gas_online || (snap.station_online && ov_gas_snap != nullptr);
      const double flow = (ov_gas_snap != nullptr) ? ov_gas_snap->flow_in_sccm() : 0.0;
      IsaSeverity sev = SeverityFromHealth(
          ov_gas_snap ? ov_gas_snap->health() : muon::v1::HEALTH_UNSPECIFIED, on);
      env_rows.push_back(EnvRow{
          "GAS",
          !on ? "OFFLINE"
              : ((ov_gas_snap != nullptr && ov_gas_snap->mfc_open()) ? "NOMINAL" : "CLOSED"),
          std::clamp(flow / 50.0, 0.0, 1.0), sev,
          (on && ov_gas_snap != nullptr)
              ? (FmtFixed(flow, 1) + " sccm / " +
                 FmtFixed(ov_gas_snap->box_pressure_kpa(), 2) + " kPa")
              : std::string("awaiting Gas readback")});
    }
    // ENV envelope
    {
      const bool on = (snap.env_online || snap.station_online) && !ov_env_snaps.empty();
      const double rh = on ? ov_env_snaps.front()->humidity_rh() : 0.0;
      const double tc = on ? ov_env_snaps.front()->temperature_c() : 0.0;
      const double dp = on ? ov_env_snaps.front()->dewpoint_c() : -100.0;
      const bool cond = on && (rh >= 85.0 || ((tc - dp) <= 2.0 && rh > 0.0));
      IsaSeverity sev = cond ? IsaSeverity::kFault
                             : (rh > 75.0 ? IsaSeverity::kWarn
                                          : SeverityFromHealth(
                                                on ? ov_env_snaps.front()->health()
                                                   : muon::v1::HEALTH_UNSPECIFIED,
                                                on));
      env_rows.push_back(EnvRow{
          "ENV", !on ? "OFFLINE" : (cond ? "FAULT" : (rh > 75.0 ? "WARN" : "NOMINAL")),
          std::clamp(rh / 100.0, 0.0, 1.0), sev,
          on ? (FmtFixed(tc, 1) + " C / " + FmtFixed(rh, 1) + "% RH")
             : std::string("awaiting Env readback")});
    }
    // POSE envelope
    {
      const bool on = snap.pose_online || (snap.station_online && ov_pose_snap != nullptr);
      const double roll = on ? ov_pose_snap->attitude().roll_deg() : 0.0;
      const double pitch = on ? ov_pose_snap->attitude().pitch_deg() : 0.0;
      const double tilt = on ? std::hypot(roll, pitch) : 0.0;
      IsaSeverity sev = SeverityFromHealth(
          ov_pose_snap ? ov_pose_snap->health() : muon::v1::HEALTH_UNSPECIFIED, on);
      env_rows.push_back(EnvRow{
          "POSE", on ? "NOMINAL" : "OFFLINE", std::clamp(tilt / 90.0, 0.0, 1.0), sev,
          on ? ("R=" + FmtFixed(roll, 1) + " P=" + FmtFixed(pitch, 1) + " deg")
             : std::string("awaiting Pose readback")});
    }
    // QC envelope
    {
      const auto qc = snap.pipe.has_live_qc() ? snap.pipe.live_qc()
                                              : SynthesizeDefaultNineCheckQcReport(run_id);
      const std::string us = qc.usability_status();
      IsaSeverity sev = IsaSeverity::kMuted;
      double ratio = 0.0;
      if (us == "SCIENCE_READY") {
        sev = IsaSeverity::kNominal;
        ratio = 1.0;
      } else if (us == "DEGRADED_USABLE" || us == "RECALIBRATION_NEEDED") {
        sev = IsaSeverity::kWarn;
        ratio = 0.65;
      } else if (us == "REJECT_UNUSABLE") {
        sev = IsaSeverity::kFault;
        ratio = 0.25;
      } else if (snap.pipe_online) {
        sev = IsaSeverity::kNominal;
        ratio = 0.15;
      }
      env_rows.push_back({"QC", snap.pipe_online ? us.substr(0, 14) : "LOW_STATS", ratio, sev,
                          "ev=" + std::to_string(qc.events_evaluated()) +
                              " trk=" + std::to_string(qc.tracks_evaluated())});
    }

    ftxui::Elements bar_lines;
    bar_lines.push_back(
        ftxui::text("ISA-101 SUBSYSTEM OPERATING ENVELOPES (Monochrome Nominal | Amber WARN | Red FAULT)") |
        ftxui::bold);
    bar_lines.push_back(ftxui::separator());
    for (const auto& er : env_rows) {
      bar_lines.push_back(ftxui::hbox({
          ftxui::text(" " + PadOrTrim(er.name, 6)) | ftxui::bold,
          ftxui::text(PadOrTrim(er.state, 15)) | StyleForSeverity(er.sev, ascii_mode),
          ftxui::text(" " + MakeGaugeBar(er.ratio, 30, ascii_mode) + " ") |
              StyleForSeverity(er.sev, ascii_mode),
          ftxui::text(PadOrTrim(er.metric, 56)),
      }));
    }

    return ftxui::vbox({
        summary_pane,
        ftxui::vbox(std::move(bar_lines)) | ftxui::border | ftxui::flex,
    });
  };

  auto render_f2_daq_replay = [&](const TuiRuntimeState& snap) -> ftxui::Element {
    const auto* ov_daq_ptr = muon::instrument::FindSnapshotDaq(snap.overview);
    const auto& d = (snap.daq_online || ov_daq_ptr == nullptr) ? snap.daq : *ov_daq_ptr;
    const bool daq_on = snap.daq_online || (snap.station_online && ov_daq_ptr != nullptr);
    const std::uint64_t total_f = d.valid_frames() + d.dropped_frames();
    const double deadtime_pct =
        total_f > 0U ? (100.0 * static_cast<double>(d.dropped_frames()) / static_cast<double>(total_f))
                     : 0.0;
    const double slab_used_ratio =
        d.slab_total() > 0U
            ? (static_cast<double>(d.slab_total() - std::min(d.slab_free(), d.slab_total())) /
               static_cast<double>(d.slab_total()))
            : 0.0;
    const double rd_pool_ratio =
        snap.pipe.readout_pool_capacity() > 0U
            ? (static_cast<double>(snap.pipe.readout_pool_in_use()) /
               static_cast<double>(snap.pipe.readout_pool_capacity()))
            : 0.0;
    const double ev_pool_ratio =
        snap.pipe.event_pool_capacity() > 0U
            ? (static_cast<double>(snap.pipe.event_pool_in_use()) /
               static_cast<double>(snap.pipe.event_pool_capacity()))
            : 0.0;

    auto daq_pane =
        ftxui::vbox({
            ftxui::text("LIVE HARDWARE DAQ (FX3 / ADM READOUT)") | ftxui::bold,
            ftxui::separator(),
            ftxui::text("Endpoint     : " + topo.daq_rpc),
            ftxui::hbox({
                ftxui::text("FX3/ADM Lock : "),
                ftxui::text(daq_on ? (d.state() == muon::v1::DAQ_STATE_FAULT ? "FAULT" : "LOCKED/READY")
                                   : "OFFLINE") |
                    StyleForSeverity(!daq_on ? IsaSeverity::kMuted
                                             : (d.state() == muon::v1::DAQ_STATE_FAULT
                                                    ? IsaSeverity::kFault
                                                    : IsaSeverity::kNominal)),
                ftxui::text("  FSM: " + DaqStateLabel(d.state())),
            }),
            ftxui::text("Board/Run    : " +
                        (d.board_variant().empty() ? std::string("FX3-6P") : d.board_variant()) +
                        " / " + (d.run_id().empty() ? std::string("-") : d.run_id())),
            ftxui::text("Valid/Drop   : " + std::to_string(d.valid_frames()) + " / " +
                        std::to_string(d.dropped_frames()) + "  (Deadtime: " +
                        FmtFixed(deadtime_pct, 2) + "%)"),
            ftxui::text("Link Errors  : CRC=" + std::to_string(d.crc_errors()) +
                        " Frame=" + std::to_string(d.framing_errors()) +
                        " Sync=" + std::to_string(d.sync_mismatches())),
            ftxui::separator(),
            ftxui::text("POOL WATERMARKS & MCAP RECORDING") | ftxui::bold,
            ftxui::text("Slab Pool    : " + MakeGaugeBar(slab_used_ratio, 18, ascii_mode) + " " +
                        std::to_string(d.slab_total() - std::min(d.slab_free(), d.slab_total())) +
                        "/" + std::to_string(d.slab_total())),
            ftxui::text("Readout Pool : " + MakeGaugeBar(rd_pool_ratio, 18, ascii_mode) + " " +
                        std::to_string(snap.pipe.readout_pool_in_use()) + "/" +
                        std::to_string(snap.pipe.readout_pool_capacity())),
            ftxui::text("Event Pool   : " + MakeGaugeBar(ev_pool_ratio, 18, ascii_mode) + " " +
                        std::to_string(snap.pipe.event_pool_in_use()) + "/" +
                        std::to_string(snap.pipe.event_pool_capacity())),
            ftxui::text("MCAP Segment : " +
                        (d.active_segment_path().empty() ? std::string("(inactive)")
                                                         : d.active_segment_path())),
            ftxui::text("Bytes/StageRec: " + std::to_string(d.total_bytes()) + " B | stage_recs=" +
                        std::to_string(snap.pipe.active_recordings())),
            ftxui::separator(),
            ftxui::text("[d] Start/Stop Live DAQ (Confirmation Modal)") |
                ftxui::color(ftxui::Color::CyanLight),
        }) |
        ftxui::border | ftxui::flex;

    if (!is_replay_pane_visible(snap)) {
      return daq_pane;
    }

    const bool live_daq_active = (d.state() == muon::v1::DAQ_STATE_RUNNING);
    const bool rep_active =
        (snap.replay_online && snap.replay.state() == muon::v1::DAQ_STATE_RUNNING &&
         !snap.replay.paused()) ||
        (snap.scenario_replay_online && snap.scenario_replay.state() == "playing");
    std::string excl_msg = "CLEAR: Neither Live DAQ nor Replay holds acquisition lock";
    IsaSeverity excl_sev = IsaSeverity::kNominal;
    if (live_daq_active) {
      excl_msg = "INTERLOCK: LIVE DAQ RUNNING -> Virtual Replay start BLOCKED";
      excl_sev = IsaSeverity::kWarn;
    } else if (rep_active) {
      excl_msg = "INTERLOCK: REPLAY ACTIVE -> Live Hardware DAQ start BLOCKED";
      excl_sev = IsaSeverity::kWarn;
    }

    const double prog = snap.replay_online ? snap.replay.progress_ratio()
                                           : snap.scenario_replay.progress_ratio();
    auto replay_pane =
        ftxui::vbox({
            ftxui::text("VIRTUAL REPLAY & MUTUAL-EXCLUSION GUARD") | ftxui::bold,
            ftxui::separator(),
            ftxui::text(excl_msg) | StyleForSeverity(excl_sev),
            ftxui::separator(),
            ftxui::text("Replay Endpoint : " + topo.replay_rpc),
            ftxui::text("Replay State    : " +
                        (snap.replay_online
                             ? (DaqStateLabel(snap.replay.state()) +
                                (snap.replay.paused() ? " (PAUSED)" : ""))
                             : (snap.scenario_replay_online ? snap.scenario_replay.state()
                                                            : std::string("OFFLINE")))),
            ftxui::text("Source Path     : " +
                        (snap.replay.source_path().empty() ? std::string("-")
                                                           : snap.replay.source_path())),
            ftxui::text("Clock / Pacing  : " +
                        (snap.replay.clock_policy().empty() ? std::string("recorded")
                                                            : snap.replay.clock_policy()) +
                        " / " + FmtFixed(snap.replay_online ? snap.replay.speedup() : 1.0, 2) + "x"),
            ftxui::text("Progress        : " + MakeGaugeBar(prog, 22, ascii_mode) + " " +
                        FmtFixed(prog * 100.0, 1) + "%"),
            ftxui::text("Frames Published: " + std::to_string(snap.replay.frames_published())),
            ftxui::text("Scenario Replay : " +
                        (snap.scenario_replay_online
                             ? (snap.scenario_replay.state() + " tbm=" +
                                std::to_string(snap.scenario_replay.tbm_events()))
                             : std::string("idle"))),
            ftxui::separator(),
            ftxui::text("[p] Start/Stop Virtual Replay (Confirmation Modal)") |
                ftxui::color(ftxui::Color::CyanLight),
        }) |
        ftxui::border | ftxui::flex;

    return ftxui::hbox({daq_pane, replay_pane}) | ftxui::flex;
  };

  auto render_f3_slowctrl = [&](const TuiRuntimeState& snap) -> ftxui::Element {
    const auto rows = BuildSlowCtrlRows(topo, snap);
    const int sel = rows.empty() ? 0 : std::clamp(slowctrl_sel, 0, static_cast<int>(rows.size()) - 1);

    ftxui::Elements lines;
    lines.push_back(
        ftxui::text("SLOW-CONTROL DOMAINS (Equipped vs. Unequipped | Up/Down or j/k select | [e/Enter] Edit Setpoint)") |
        ftxui::bold);
    lines.push_back(ftxui::separator());
    lines.push_back(
        ftxui::text("  " + PadOrTrim("DOMAIN/CHANNEL", 20) + " " + PadOrTrim("PRESENCE", 12) +
                    " " + PadOrTrim("STATE", 12) + " " + PadOrTrim("READBACK", 28) + " " +
                    PadOrTrim("SETPOINT / TARGET", 20) + " CONTROL") |
        ftxui::bold);
    lines.push_back(ftxui::separator());

    for (int i = 0; i < static_cast<int>(rows.size()); ++i) {
      const auto& r = rows[static_cast<std::size_t>(i)];
      const bool is_sel = (i == sel);
      const std::string ctrl_hint =
          !r.equipped ? "unequipped" : (r.editable ? "[e] Edit" : "read-only");
      auto row_el = ftxui::hbox({
          ftxui::text(is_sel ? "> " : "  "),
          ftxui::text(PadOrTrim(r.display_name, 20) + " "),
          ftxui::text(PadOrTrim(r.presence, 12) + " ") |
              StyleForSeverity(r.equipped ? IsaSeverity::kNominal : IsaSeverity::kMuted),
          ftxui::text(PadOrTrim(r.state_text, 12) + " ") | StyleForSeverity(r.severity),
          ftxui::text(PadOrTrim(r.readback_text, 28) + " "),
          ftxui::text(PadOrTrim(r.setpoint_text, 20) + " "),
          ftxui::text(ctrl_hint) |
              ftxui::color(r.editable ? ftxui::Color::CyanLight : ftxui::Color::GrayDark),
      });
      if (is_sel) {
        row_el = row_el | ftxui::inverted;
      }
      lines.push_back(row_el);
    }

    lines.push_back(ftxui::separator());
    lines.push_back(
        ftxui::text("All setpoint edits open an inline SafetyDialog showing Current -> Target (delta) with [ Cancel ] default-focused.") |
        ftxui::color(ftxui::Color::GrayDark));
    return ftxui::vbox(std::move(lines)) | ftxui::border | ftxui::flex;
  };

  auto render_f4_pipeline_tap = [&](const TuiRuntimeState& snap) -> ftxui::Element {
    const std::string us_unit = ascii_mode ? "us" : "\xCE\xBCs";
    struct StageRowView {
      std::string id;
      std::string type;
      std::uint64_t in_rows;
      std::uint64_t out_rows;
      double p50_us;
      double p99_us;
      double hz;
    };
    std::vector<StageRowView> stages;
    if (snap.pipe.stages_size() > 0) {
      for (const auto& s : snap.pipe.stages()) {
        stages.push_back({s.stage_id(), s.stage_type(), s.in_rows(), s.out_rows(),
                          s.p50_exec_us() > 0.0 ? s.p50_exec_us() : s.avg_exec_us(),
                          s.p99_exec_us(), s.rate_hz()});
      }
    } else {
      stages = {
          {"raw_unpack", "Fx3RawUnpacker", 0ULL, 0ULL, 0.0, 0.0, 0.0},
          {"strip_cluster", "StripClusterFinder", 0ULL, 0ULL, 0.0, 0.0, 0.0},
          {"spacepoint_3zone", "SpacePointBuilder", 0ULL, 0ULL, 0.0, 0.0, 0.0},
          {"track_fit_3d", "LinearTrackFitter3D", 0ULL, 0ULL, 0.0, 0.0, 0.0},
      };
    }

    int bottleneck_idx = -1;
    double max_p99 = 0.0;
    for (int i = 0; i < static_cast<int>(stages.size()); ++i) {
      if (stages[static_cast<std::size_t>(i)].p99_us > max_p99) {
        max_p99 = stages[static_cast<std::size_t>(i)].p99_us;
        bottleneck_idx = i;
      }
    }
    const int sel =
        std::clamp(pipeline_sel, 0, std::max(0, static_cast<int>(stages.size()) - 1));

    ftxui::Elements tbl;
    tbl.push_back(ftxui::hbox({
        ftxui::text("DAG PIPELINE STAGES (" +
                    (snap.pipe.pipeline_name().empty() ? std::string("online_pipe")
                                                       : snap.pipe.pipeline_name()) +
                    ") | [t] Toggle Live NodeTap") |
            ftxui::bold,
        ftxui::filler(),
        ftxui::text(snap.tap_active ? ("TAP ACTIVE: " + snap.tapped_stage_id) : "TAP: OFF") |
            ftxui::color(snap.tap_active ? ftxui::Color::CyanLight : ftxui::Color::GrayDark),
    }));
    tbl.push_back(ftxui::separator());
    tbl.push_back(
        ftxui::text("  " + PadOrTrim("STAGE_ID", 20) + " " + PadOrTrim("STAGE_TYPE", 22) + " " +
                    PadOrTrim("IN_ROWS", 10, true) + " " + PadOrTrim("OUT_ROWS", 10, true) + " " +
                    PadOrTrim("P50 " + us_unit, 9, true) + " " +
                    PadOrTrim("P99 " + us_unit, 9, true) + " " + PadOrTrim("Hz", 8, true) +
                    "  MARKER") |
        ftxui::bold);

    for (int i = 0; i < static_cast<int>(stages.size()); ++i) {
      const auto& s = stages[static_cast<std::size_t>(i)];
      const bool is_bn = (i == bottleneck_idx && max_p99 > 0.0);
      const bool is_tap = (snap.tap_active && snap.tapped_stage_id == s.id);
      std::string marker = is_bn ? "[BOTTLENECK]" : "";
      if (is_tap) marker += (marker.empty() ? "[TAP]" : " [TAP]");
      auto line = ftxui::hbox({
          ftxui::text((i == sel ? "> " : "  ") + PadOrTrim(s.id, 20) + " " +
                      PadOrTrim(s.type, 22) + " " +
                      PadOrTrim(std::to_string(s.in_rows), 10, true) + " " +
                      PadOrTrim(std::to_string(s.out_rows), 10, true) + " " +
                      PadOrTrim(FmtFixed(s.p50_us, 1), 9, true) + " " +
                      PadOrTrim(FmtFixed(s.p99_us, 1), 9, true) + " " +
                      PadOrTrim(FmtFixed(s.hz, 1), 8, true) + "  "),
          ftxui::text(marker) |
              ftxui::color(is_bn ? ftxui::Color::YellowLight : ftxui::Color::CyanLight) |
              ftxui::bold,
      });
      if (i == sel) line = line | ftxui::inverted;
      tbl.push_back(line);
    }

    // Strip-ADC 8-bin horizontal bar chart from latest PipelineTapSample
    std::array<double, 8> adc_bins{};
    double adc_max = 0.0;
    if (snap.has_tap_sample) {
      for (const auto& d : snap.latest_tap.digis()) {
        const double v =
            std::abs(d.adc_calibrated() != 0.0 ? d.adc_calibrated()
                                               : static_cast<double>(d.adc_signed()));
        const std::size_t b = std::min<std::size_t>(7U, (d.channel() * 8U) / 128U);
        adc_bins[b] = std::max(adc_bins[b], v);
        adc_max = std::max(adc_max, v);
      }
      for (const auto& h : snap.latest_tap.hits()) {
        const double v = std::abs(h.charge());
        const std::size_t b = std::min<std::size_t>(7U, (h.strip() * 8U) / 256U);
        adc_bins[b] = std::max(adc_bins[b], v);
        adc_max = std::max(adc_max, v);
      }
    }

    ftxui::Elements adc_lines;
    adc_lines.push_back(ftxui::text("NODETAP ADAS1128 STRIP-ADC PROFILE") | ftxui::bold |
                        ftxui::color(ftxui::Color::CyanLight));
    for (std::size_t b = 0; b < 8U; ++b) {
      const std::string rng =
          PadOrTrim("S" + std::to_string(b * 16U) + ".." + std::to_string((b + 1U) * 16U - 1U), 9);
      const double ratio = adc_max > 0.0 ? (adc_bins[b] / adc_max) : 0.0;
      adc_lines.push_back(ftxui::hbox({
          ftxui::text(rng + " "),
          ftxui::text(MakeGaugeBar(ratio, 22, ascii_mode)) |
              ftxui::color(ftxui::Color::CyanLight),
          ftxui::text(" " + FmtFixed(adc_bins[b], 0)),
      }));
    }
    if (snap.has_tap_sample && snap.latest_tap.tracks_size() > 0) {
      const auto& t0 = snap.latest_tap.tracks(0);
      adc_lines.push_back(
          ftxui::text("Track0: th=" + FmtFixed(t0.theta_deg(), 1) + " ph=" +
                      FmtFixed(t0.phi_deg(), 1) + " rmse=" + FmtFixed(t0.rmse_mm(), 2) + "mm"));
    } else {
      adc_lines.push_back(ftxui::text("Press [t] to stream live stage tap") |
                          ftxui::color(ftxui::Color::GrayDark));
    }

    auto bottom_panes = ftxui::hbox({
        ftxui::vbox(std::move(adc_lines)) | ftxui::border | ftxui::flex,
        RenderProjectionGrid(&snap.latest_tap, snap.has_tap_sample, true, ascii_mode) |
            ftxui::border,
        RenderProjectionGrid(&snap.latest_tap, snap.has_tap_sample, false, ascii_mode) |
            ftxui::border,
    });

    return ftxui::vbox({
        ftxui::vbox(std::move(tbl)) | ftxui::border,
        bottom_panes | ftxui::flex,
    });
  };

  auto render_f5_physics_qc = [&](const TuiRuntimeState& snap) -> ftxui::Element {
    const std::string deg_sym = ascii_mode ? "deg" : "\xC2\xB0";
    // Extract 15 bins across 0..90 deg from "theta" 1D histogram when available
    std::array<double, 15> zenith_bins{};
    std::uint64_t total_entries = 0ULL;
    for (const auto& h1 : snap.pipe.histograms_1d()) {
      if (h1.id() == "theta" || h1.id() == "zenith" || h1.id() == "theta_deg") {
        total_entries = h1.entries();
        const int n = h1.counts_size();
        for (int i = 0; i < n; ++i) {
          const std::size_t dst =
              std::min<std::size_t>(14U, static_cast<std::size_t>((i * 15) / std::max(1, n)));
          zenith_bins[dst] += h1.counts(i);
        }
        break;
      }
    }
    double max_bin = 0.0;
    for (double c : zenith_bins) max_bin = std::max(max_bin, c);

    ftxui::Elements z_lines;
    std::deque<double> zenith_dq(zenith_bins.begin(), zenith_bins.end());
    z_lines.push_back(
        ftxui::text("ZENITH 0" + deg_sym + "-90" + deg_sym + " DISTRIBUTION (N=" +
                    std::to_string(total_entries) + ")") |
        ftxui::bold | ftxui::color(PhysicsTraceColor(ascii_mode)));
    if (!ascii_mode) {
      z_lines.push_back(
          ftxui::text("Curve [" + MakeBrailleTrace1Row(zenith_dq, 15U, false) + " " +
                      MakeSparkline(zenith_dq, 14U, false) + "]") |
          ftxui::color(PhysicsTraceColor(false)));
    }
    z_lines.push_back(ftxui::separator());
    for (std::size_t b = 0; b < 15U; ++b) {
      const int lo = static_cast<int>(b * 6U);
      const int hi = lo + 6;
      std::ostringstream lbl;
      lbl << std::setw(2) << lo << "-" << std::setw(2) << hi << deg_sym;
      const double ratio = max_bin > 0.0 ? (zenith_bins[b] / max_bin) : 0.0;
      z_lines.push_back(ftxui::hbox({
          ftxui::text(PadOrTrim(lbl.str(), 9) + " "),
          ftxui::text(MakeGaugeBar(ratio, 22, ascii_mode)) |
              ftxui::color(ftxui::Color::CyanLight),
          ftxui::text(" " + PadOrTrim(FmtFixed(zenith_bins[b], 0), 6, true)),
      }));
    }

    const auto qc = snap.pipe.has_live_qc()
                        ? snap.pipe.live_qc()
                        : SynthesizeDefaultNineCheckQcReport(snap.pipe.run_id());
    const std::string us =
        qc.usability_status().empty() ? "INCONCLUSIVE_LOW_STATS" : qc.usability_status();
    IsaSeverity banner_sev = IsaSeverity::kNominal;
    if (us == "DEGRADED_USABLE" || us == "RECALIBRATION_NEEDED") banner_sev = IsaSeverity::kWarn;
    else if (us == "REJECT_UNUSABLE") banner_sev = IsaSeverity::kFault;
    else if (us == "INCONCLUSIVE_LOW_STATS") banner_sev = IsaSeverity::kMuted;

    ftxui::Elements qc_lines;
    qc_lines.push_back(ftxui::hbox({
        ftxui::text("MUON::QC 9-CHECK SCORECARD | ") | ftxui::bold,
        ftxui::text(us) | StyleForSeverity(banner_sev),
    }));
    qc_lines.push_back(
        ftxui::text("Events=" + std::to_string(qc.events_evaluated()) +
                    " Tracks=" + std::to_string(qc.tracks_evaluated()) +
                    " Profile=" + (qc.profile_id().empty() ? "default" : qc.profile_id())));
    qc_lines.push_back(ftxui::separator());
    qc_lines.push_back(
        ftxui::text(PadOrTrim("CHECK_ID", 26) + " " + PadOrTrim("STATUS", 9) + " " +
                    PadOrTrim("OBSERVED", 10, true) + "  THRESHOLD") |
        ftxui::bold);

    int shown = 0;
    for (const auto& f : qc.findings()) {
      if (shown++ >= 14) break;
      std::string sev_txt = f.severity();
      IsaSeverity fsev = IsaSeverity::kNominal;
      if (sev_txt == "WARN") {
        fsev = IsaSeverity::kWarn;
      } else if (sev_txt == "FAIL") {
        fsev = IsaSeverity::kFault;
      } else if (sev_txt == "INCONCLUSIVE_LOW_STATS") {
        sev_txt = "LOW_STAT";
        fsev = IsaSeverity::kMuted;
      }
      qc_lines.push_back(ftxui::hbox({
          ftxui::text(PadOrTrim(f.check_id(), 26) + " "),
          ftxui::text(PadOrTrim(sev_txt, 9) + " ") | StyleForSeverity(fsev),
          ftxui::text(PadOrTrim(FmtFixed(f.observed_value(), 3), 10, true) + "  "),
          ftxui::text(PadOrTrim(f.threshold_expr(), 18)),
      }));
    }

    return ftxui::hbox({
               ftxui::vbox(std::move(z_lines)) | ftxui::border,
               ftxui::vbox(std::move(qc_lines)) | ftxui::border | ftxui::flex,
           }) |
           ftxui::flex;
  };

  auto render_f6_lvc_rpc = [&](const TuiRuntimeState& snap) -> ftxui::Element {
    std::vector<LvcTopicRecord> topics;
    topics.reserve(snap.lvc_topics.size());
    for (const auto& kv : snap.lvc_topics) {
      topics.push_back(kv.second);
    }
    const int sel =
        topics.empty() ? 0 : std::clamp(lvc_sel, 0, static_cast<int>(topics.size()) - 1);

    ftxui::Elements left_lines;
    left_lines.push_back(ftxui::text("STATEBUS LVC TOPICS (" + std::to_string(topics.size()) + ")") |
                         ftxui::bold);
    left_lines.push_back(ftxui::separator());
    for (int i = 0; i < static_cast<int>(topics.size()); ++i) {
      const auto& t = topics[static_cast<std::size_t>(i)];
      auto el = ftxui::text((i == sel ? "> " : "  ") + PadOrTrim(t.topic, 34) + " " +
                            PadOrTrim(std::to_string(t.msg_count), 5, true));
      if (i == sel) el = el | ftxui::inverted;
      left_lines.push_back(el);
    }
    left_lines.push_back(ftxui::filler());
    left_lines.push_back(ftxui::separator());
    left_lines.push_back(
        ftxui::text("RPC Schemas: " + std::to_string(catalog.services().size()) + " svcs") |
        ftxui::color(ftxui::Color::GrayDark));

    ftxui::Elements right_lines;
    const std::string active_topic =
        topics.empty() ? "-" : topics[static_cast<std::size_t>(sel)].topic;
    right_lines.push_back(ftxui::text("JSON PAYLOAD VIEWER: " + active_topic) | ftxui::bold |
                          ftxui::color(ftxui::Color::CyanLight));
    right_lines.push_back(ftxui::separator());
    if (!topics.empty()) {
      std::istringstream iss(topics[static_cast<std::size_t>(sel)].pretty_json);
      std::string line;
      int line_cnt = 0;
      while (std::getline(iss, line) && line_cnt < 22) {
        right_lines.push_back(ftxui::text(PadOrTrim(line, 68)));
        ++line_cnt;
      }
    }

    return ftxui::hbox({
               ftxui::vbox(std::move(left_lines)) | ftxui::border |
                   ftxui::size(ftxui::WIDTH, ftxui::EQUAL, 46),
               ftxui::vbox(std::move(right_lines)) | ftxui::border | ftxui::flex,
           }) |
           ftxui::flex;
  };

  auto base_container = ftxui::Container::Vertical({confirm_btn_row, edit_modal_controls});

  auto main_renderer = ftxui::Renderer(base_container, [&]() -> ftxui::Element {
    TuiRuntimeState snap;
    {
      std::lock_guard<std::mutex> lk(state.mu);
      snap.station_online = state.station_online;
      snap.hv_online = state.hv_online;
      snap.gas_online = state.gas_online;
      snap.env_online = state.env_online;
      snap.pose_online = state.pose_online;
      snap.lv_online = state.lv_online;
      snap.overview = state.overview;
      snap.instrument = state.instrument;
      snap.daq_online = state.daq_online;
      snap.daq = state.daq;
      snap.replay_online = state.replay_online;
      snap.replay = state.replay;
      snap.scenario_replay_online = state.scenario_replay_online;
      snap.scenario_replay = state.scenario_replay;
      snap.pipe_online = state.pipe_online;
      snap.pipe = state.pipe;
      snap.event_rate_hist = state.event_rate_hist;
      snap.clean_track_hist = state.clean_track_hist;
      snap.tapped_stage_id = state.tapped_stage_id;
      snap.tap_active = state.tap_active;
      snap.has_tap_sample = state.has_tap_sample;
      snap.latest_tap = state.latest_tap;
      snap.lvc_topics = state.lvc_topics;
      snap.status_banner = state.status_banner;
    }

    IsaSeverity acq_sev = IsaSeverity::kNominal;
    const std::string acq_mode = AcquisitionModeText(snap, ascii_mode, acq_sev);
    const std::string st_name =
        snap.station_online && !snap.instrument.identity().instance_id().empty()
            ? snap.instrument.identity().instance_id()
            : (!topo.topology.machine_id.empty() ? topo.topology.machine_id : "standalone-slice");

    auto top_bar = ftxui::hbox({
        ftxui::text(" MUONCTL TUNNEL TUI ") | ftxui::bold | ftxui::inverted,
        ftxui::text(" " + st_name + " | MODE: "),
        ftxui::text(acq_mode) | StyleForSeverity(acq_sev, ascii_mode),
        ftxui::filler(),
        ftxui::text("[s] SAFE STANDBY ") | StyleForSeverity(IsaSeverity::kWarn, ascii_mode),
        ftxui::text("[a] ABORT ") | StyleForSeverity(IsaSeverity::kFault, ascii_mode),
        ftxui::text(ascii_mode ? "[ASCII-16C] " : "[RICH-UTF8] ") |
            StyleForSeverity(IsaSeverity::kMuted, ascii_mode),
    });

    const bool show_replay_tab = is_replay_pane_visible(snap);
    const std::array<const char*, 6> tab_names = {
        "F1:Overview",    show_replay_tab ? "F2:DAQ/Replay" : "F2:DAQ", "F3:SlowCtrl",
        "F4:Pipeline/Tap", "F5:Physics/QC", "F6:LVC/RPC"};
    ftxui::Elements tab_els;
    for (int i = 0; i < 6; ++i) {
      auto t = ftxui::text(" " + std::string(tab_names[static_cast<std::size_t>(i)]) + " ");
      if (i == active_tab) {
        t = t | ftxui::bold | ftxui::inverted | ftxui::color(ftxui::Color::CyanLight);
      }
      tab_els.push_back(t);
      if (i < 5) tab_els.push_back(ftxui::text("|") | ftxui::color(ftxui::Color::GrayDark));
    }

    ftxui::Element body;
    switch (active_tab) {
      case 0: body = render_f1_overview(snap); break;
      case 1: body = render_f2_daq_replay(snap); break;
      case 2: body = render_f3_slowctrl(snap); break;
      case 3: body = render_f4_pipeline_tap(snap); break;
      case 4: body = render_f5_physics_qc(snap); break;
      case 5:
      default: body = render_f6_lvc_rpc(snap); break;
    }

    auto footer = ftxui::hbox({
        ftxui::text(" " + PadOrTrim(snap.status_banner, 58)),
        ftxui::filler(),
        ftxui::text("F1-F6/1-6/[/]:Tab j/k:Nav r:Refresh q/Esc:Quit ") |
            ftxui::color(ftxui::Color::GrayDark),
    });

    auto page = ftxui::vbox({
        top_bar,
        ftxui::hbox(std::move(tab_els)),
        body | ftxui::flex,
        footer,
    });

    if (modal_kind == ActiveModalKind::kSlowCtrlEdit) {
      page = ftxui::dbox({page, render_slowctrl_edit_modal()});
    } else if (modal_kind != ActiveModalKind::kNone) {
      page = ftxui::dbox({page, render_confirm_modal()});
    }

    return WrapWithAsciiFilter(std::move(page), ascii_mode);
  });

  // Off-screen deterministic 120x36 frame dump (zero PTY required).
  if (opts.dump_frame) {
    auto screen =
        ftxui::Screen::Create(ftxui::Dimension::Fixed(120), ftxui::Dimension::Fixed(36));
    ftxui::Render(screen, main_renderer->Render());
    std::string rendered = screen.ToString();
    if (ascii_mode) {
      rendered = ScrubHighBytesToAscii(rendered);
    }
    std::cout << rendered << "\n";
    disable_active_tap();
    return 0;
  }

  // Interactive full-screen mode with background StateBus LVC subscribers & periodic RPC refresh.
  auto screen = ftxui::ScreenInteractive::Fullscreen();
  screen.TrackMouse(false);

  std::vector<std::unique_ptr<muon::backbone::StateSubscriber>> lvc_subs;
  for (const auto& ep : topo.StateEndpointsForWatch()) {
    if (!IsEndpointLikelyReachable(ep)) continue;
    auto sub = std::make_unique<muon::backbone::StateSubscriber>(ctx, ep);
    for (const char* pfx : {"state/", "event/"}) {
      sub->subscribe(pfx);
    }
    sub->set_handler([&](std::string_view topic, std::string_view payload) {
      Json decoded;
      const bool has_json = catalog.DecodeStateTopicToJson(topic, payload, decoded);
      {
        std::lock_guard<std::mutex> lk(state.mu);
        auto& rec = state.lvc_topics[std::string(topic)];
        rec.topic = std::string(topic);
        rec.msg_count += 1U;
        rec.last_bytes = payload.size();
        if (has_json) {
          rec.pretty_json = decoded.dump(2);
        }
        if (topic == "state/instrument/overview") {
          muon::v1::StationOverview m;
          if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
            state.station_online = true;
            state.overview = m;
            state.instrument = m.instrument();
          }
        } else if (topic == "state/instrument/status") {
          muon::v1::InstrumentStatus m;
          if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
            state.station_online = true;
            state.instrument = std::move(m);
          }
        } else if (topic == "state/daq/status" ||
                   (topic.rfind("state/daq/", 0U) == 0U && topic.size() > 17U &&
                    topic.substr(topic.size() - 7U) == "/status")) {
          muon::v1::DaqStatus m;
          if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size())) &&
              m.identity().domain() != "replay" &&
              m.identity().instance_id().find("replay") == std::string::npos) {
            state.daq_online = true;
            state.daq = std::move(m);
          }
        } else if (topic == "state/daq_replay/status") {
          muon::v1::ReplayStatus m;
          if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
            state.replay_online = true;
            state.replay = std::move(m);
          }
        } else if (topic == "state/pipeline/metrics") {
          muon::v1::PipelineMetricsSnapshot m;
          if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
            state.pipe_online = true;
            state.pipe = std::move(m);
          }
        } else if (topic == "state/domain/hv/status") {
          muon::v1::HvStatus m;
          if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
            state.hv_online = true;
            muon::instrument::UpsertSnapshotHv(state.overview, m, topic);
          }
        } else if (topic == "state/domain/gas/status") {
          muon::v1::GasStatus m;
          if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
            state.gas_online = true;
            muon::instrument::UpsertSnapshotGas(state.overview, m, topic);
          }
        } else if (topic.rfind("state/domain/env/", 0U) == 0U) {
          muon::v1::EnvStatus m;
          if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
            state.env_online = true;
            muon::instrument::UpsertSnapshotEnv(state.overview, m, topic);
          }
        } else if (topic == "state/domain/pose/status") {
          muon::v1::PoseStatus m;
          if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
            state.pose_online = true;
            muon::instrument::UpsertSnapshotPose(state.overview, m, topic);
          }
        } else if (topic == "state/domain/lv/status") {
          muon::v1::LvStatus m;
          if (m.ParseFromArray(payload.data(), static_cast<int>(payload.size()))) {
            state.lv_online = true;
            muon::instrument::UpsertSnapshotLv(state.overview, m, topic);
          }
        }
      }
      screen.PostEvent(ftxui::Event::Custom);
    });
    sub->start();
    lvc_subs.push_back(std::move(sub));
  }

  std::atomic<bool> stop_poller{false};
  std::thread poller([&]() {
    const int ivl = std::max(200, opts.poll_interval_ms);
    while (!stop_poller.load(std::memory_order_acquire)) {
      std::this_thread::sleep_for(std::chrono::milliseconds(ivl));
      if (stop_poller.load(std::memory_order_acquire)) break;
      PollSnapshotOnce(ctx, topo, catalog, std::min(500, opts.timeout_ms), state);
      screen.PostEvent(ftxui::Event::Custom);
    }
  });

  auto interactive_root = ftxui::CatchEvent(main_renderer, [&](ftxui::Event ev) -> bool {
    if (ev == ftxui::Event::Custom) {
      return true;
    }

    // Modal keyboard handling (Cancel strictly default-focused on open).
    if (modal_kind != ActiveModalKind::kNone) {
      if (ev == ftxui::Event::Escape) {
        modal_kind = ActiveModalKind::kNone;
        return true;
      }
      if (modal_kind == ActiveModalKind::kSlowCtrlEdit) {
        if (ev == ftxui::Event::Tab ||
            (edit_modal_focus != 1 && ev == ftxui::Event::ArrowRight)) {
          edit_modal_focus = (edit_modal_focus + 1) % 3;
          return true;
        }
        if (ev == ftxui::Event::TabReverse ||
            (edit_modal_focus != 1 && ev == ftxui::Event::ArrowLeft)) {
          edit_modal_focus = (edit_modal_focus + 2) % 3;
          return true;
        }
        if (ev == ftxui::Event::ArrowUp) {
          try {
            const double cur = std::stod(edit_target_str);
            const double next = (editing_row.domain_key == "hv") ? std::abs(cur) + 1.0 : cur + 1.0;
            edit_target_str = FmtFixed(next, 1);
            edit_cursor_pos = static_cast<int>(edit_target_str.size());
            edit_select_all = false;
          } catch (...) {
          }
          return true;
        }
        if (ev == ftxui::Event::ArrowDown) {
          try {
            const double cur = std::stod(edit_target_str);
            const double base = (editing_row.domain_key == "hv") ? std::abs(cur) : cur;
            edit_target_str = FmtFixed(std::max(0.0, base - 1.0), 1);
            edit_cursor_pos = static_cast<int>(edit_target_str.size());
            edit_select_all = false;
          } catch (...) {
          }
          return true;
        }
        if (ev == ftxui::Event::Return) {
          if (edit_modal_focus == 0) {
            modal_kind = ActiveModalKind::kNone;
          } else if (edit_modal_focus == 1) {
            edit_modal_focus = 2;
          } else if (edit_modal_focus == 2) {
            execute_confirmed_modal_action();
          }
          return true;
        }
        if (edit_modal_focus == 1) {
          if (edit_select_all) {
            if (ev.is_character()) {
              edit_target_str.clear();
              edit_cursor_pos = 0;
              edit_select_all = false;
            } else if (ev == ftxui::Event::Backspace || ev == ftxui::Event::Delete) {
              edit_cursor_pos = static_cast<int>(edit_target_str.size());
              edit_select_all = false;
            } else if (ev == ftxui::Event::ArrowLeft || ev == ftxui::Event::ArrowRight ||
                       ev == ftxui::Event::Home || ev == ftxui::Event::End) {
              edit_select_all = false;
            }
          }
          return edit_input->OnEvent(ev);
        }
        return true;
      } else {
        if (ev == ftxui::Event::Tab || ev == ftxui::Event::TabReverse ||
            ev == ftxui::Event::ArrowLeft || ev == ftxui::Event::ArrowRight ||
            ev == ftxui::Event::Character('h') || ev == ftxui::Event::Character('l')) {
          confirm_modal_focus = 1 - confirm_modal_focus;
          return true;
        }
        if (ev == ftxui::Event::Return) {
          if (confirm_modal_focus == 0) {
            modal_kind = ActiveModalKind::kNone;
          } else {
            execute_confirmed_modal_action();
          }
          return true;
        }
        return true;
      }
    }

    // Global quit: q or Esc
    if (ev == ftxui::Event::Character('q') || ev == ftxui::Event::Escape) {
      screen.Exit();
      return true;
    }

    // Tab navigation: F1..F6, 1..6, [ and ]
    if (ev == ftxui::Event::F1 || ev == ftxui::Event::Character('1')) { active_tab = 0; return true; }
    if (ev == ftxui::Event::F2 || ev == ftxui::Event::Character('2')) { active_tab = 1; return true; }
    if (ev == ftxui::Event::F3 || ev == ftxui::Event::Character('3')) { active_tab = 2; return true; }
    if (ev == ftxui::Event::F4 || ev == ftxui::Event::Character('4')) { active_tab = 3; return true; }
    if (ev == ftxui::Event::F5 || ev == ftxui::Event::Character('5')) { active_tab = 4; return true; }
    if (ev == ftxui::Event::F6 || ev == ftxui::Event::Character('6')) { active_tab = 5; return true; }
    if (ev == ftxui::Event::Character('[')) { active_tab = (active_tab + 5) % 6; return true; }
    if (ev == ftxui::Event::Character(']')) { active_tab = (active_tab + 1) % 6; return true; }

    // Safety modals: s (Safe Standby), a (Abort) - [ Cancel ] strictly default-focused!
    if (ev == ftxui::Event::Character('s')) {
      confirm_modal_focus = 0;
      modal_kind = ActiveModalKind::kSafeStandby;
      return true;
    }
    if (ev == ftxui::Event::Character('a')) {
      confirm_modal_focus = 0;
      modal_kind = ActiveModalKind::kAbort;
      return true;
    }

    // Manual refresh: r
    if (ev == ftxui::Event::Character('r')) {
      PollSnapshotOnce(ctx, topo, catalog, opts.timeout_ms, state);
      std::lock_guard<std::mutex> lk(state.mu);
      state.status_banner = "Refreshed Backbone RPC & StateBus snapshots";
      return true;
    }

    // Up/Down / vim j/k selection inside tabs
    const bool move_down =
        (ev == ftxui::Event::ArrowDown || ev == ftxui::Event::Character('j'));
    const bool move_up =
        (ev == ftxui::Event::ArrowUp || ev == ftxui::Event::Character('k'));
    if (move_down || move_up) {
      const int delta = move_down ? 1 : -1;
      if (active_tab == 2) {
        std::lock_guard<std::mutex> lk(state.mu);
        const auto rows = BuildSlowCtrlRows(topo, state);
        if (!rows.empty()) {
          slowctrl_sel = std::clamp(slowctrl_sel + delta, 0, static_cast<int>(rows.size()) - 1);
        }
      } else if (active_tab == 3) {
        std::lock_guard<std::mutex> lk(state.mu);
        const int n = std::max(4, state.pipe.stages_size());
        pipeline_sel = std::clamp(pipeline_sel + delta, 0, n - 1);
      } else if (active_tab == 5) {
        std::lock_guard<std::mutex> lk(state.mu);
        const int n = std::max(1, static_cast<int>(state.lvc_topics.size()));
        lvc_sel = std::clamp(lvc_sel + delta, 0, n - 1);
      }
      return true;
    }

    // Tab-specific hotkeys
    if (active_tab == 1) {
      if (ev == ftxui::Event::Character('d')) {
        confirm_modal_focus = 0;
        modal_kind = ActiveModalKind::kDaqToggle;
        return true;
      }
      if (ev == ftxui::Event::Character('p')) {
        bool replay_visible = false;
        {
          std::lock_guard<std::mutex> lk(state.mu);
          replay_visible = is_replay_pane_visible(state);
        }
        if (replay_visible) {
          confirm_modal_focus = 0;
          modal_kind = ActiveModalKind::kReplayToggle;
          return true;
        }
        return false;
      }
    } else if (active_tab == 2) {
      if (ev == ftxui::Event::Character('e') || ev == ftxui::Event::Return) {
        std::lock_guard<std::mutex> lk(state.mu);
        const auto rows = BuildSlowCtrlRows(topo, state);
        if (!rows.empty()) {
          const int idx = std::clamp(slowctrl_sel, 0, static_cast<int>(rows.size()) - 1);
          const auto& r = rows[static_cast<std::size_t>(idx)];
          if (r.equipped && r.editable) {
            editing_row = r;
            edit_target_str = FmtFixed(r.current_value, 1);
            edit_cursor_pos = static_cast<int>(edit_target_str.size());
            edit_select_all = true;
            edit_modal_focus = 0;  // Strictly default-focus [ Cancel ]!
            modal_kind = ActiveModalKind::kSlowCtrlEdit;
          } else {
            state.status_banner = r.display_name + " is " +
                                  (!r.equipped ? "UNEQUIPPED" : "read-only");
          }
        }
        return true;
      }
    } else if (active_tab == 3) {
      if (ev == ftxui::Event::Character('t')) {
        toggle_selected_stage_tap();
        return true;
      }
    }

    return false;
  });

  screen.Loop(interactive_root);

  stop_poller.store(true, std::memory_order_release);
  if (poller.joinable()) {
    poller.join();
  }
  for (auto& s : lvc_subs) {
    s->stop();
  }
  disable_active_tap();
  return 0;
}

}  // namespace muon::instrument::cli
