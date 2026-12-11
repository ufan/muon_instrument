#pragma once

#include <string>
#include <string_view>

#include "muonctl_support.hh"

namespace muon::ctl {

struct MuonctlTuiOptions {
  bool force_ascii{false};
  bool force_unicode{false};
  bool dump_frame{false};
  int initial_tab{1};  // 1..6
  int timeout_ms{1500};
  int poll_interval_ms{500};
  std::string descriptor_path{};
  // Optional modal preview for deterministic --dump-frame testing:
  // "" | "safe_standby" | "abort" | "slowctrl_edit"
  std::string initial_modal{};
};

/// Returns true when pure 7-bit ASCII 16-color mode must be active:
/// - force_ascii == true
/// - TERM in {"", "linux", "vt100", "vt102", "vt220", "dumb"} (unless force_unicode)
/// - LC_ALL / LC_CTYPE / LANG empty or non-UTF-8 (unless force_unicode)
[[nodiscard]] bool ShouldUseAsciiTui(bool force_ascii,
                                     bool force_unicode = false,
                                     const char* term_env = nullptr,
                                     const char* locale_env = nullptr);

/// Maps a single FTXUI Pixel grapheme (UTF-8 box drawing, block, Braille, Greek, etc.)
/// to a single 7-bit printable ASCII character (0x20..0x7E).
[[nodiscard]] std::string SanitizePixelGlyphToAscii(std::string_view glyph);

/// Guarantees every byte in `s` is < 0x80 (preserving ANSI CSI escape sequences).
[[nodiscard]] std::string ScrubHighBytesToAscii(std::string_view s);

/// Runs the 6-tab FTXUI tunnel console (or renders one 120x36 off-screen frame to stdout
/// and returns 0 when opts.dump_frame == true).
[[nodiscard]] int RunMuonctlTui(muon::bb::BackboneContext& ctx,
                                const MuonctlResolvedTopology& topo,
                                const MuonctlTuiOptions& opts);

}  // namespace muon::ctl
