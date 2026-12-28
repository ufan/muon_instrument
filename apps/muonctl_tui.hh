#pragma once

#include <string>
#include <string_view>

#include "muonctl_support.hh"

namespace muon::instrument::cli {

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

/// Returns true when pure 7-bit Serial-ASCII Fallback mode (`--ascii`) must be active:
/// - force_ascii == true
/// - stdout TTY is a serial UART (/dev/ttyS*, /dev/ttyAMA*, /dev/ttyFIQ*, /dev/ttyUSB*, /dev/ttyACM*)
/// - TERM in {"vt100", "vt102", "vt220", "dumb"} (unless force_unicode / --rich)
/// - LC_ALL / LC_CTYPE / LANG is non-UTF-8 ("C", "POSIX", or empty) (unless force_unicode / --rich)
/// Note: UTF-8 `TERM=linux`, `xterm-256color`, `tmux`, and `screen` default to Rich Terminal Mode!
[[nodiscard]] bool ShouldUseAsciiTui(bool force_ascii,
                                     bool force_unicode = false,
                                     const char* term_env = nullptr,
                                     const char* locale_env = nullptr,
                                     const char* tty_path_override = nullptr);

/// Maps a single FTXUI Pixel grapheme (UTF-8 box drawing, block, Braille, Greek, etc.)
/// to a single 7-bit printable ASCII character (0x20..0x7E).
[[nodiscard]] std::string SanitizePixelGlyphToAscii(std::string_view glyph);

/// Guarantees every byte in `s` is < 0x80 (preserving ANSI CSI escape sequences).
[[nodiscard]] std::string ScrubHighBytesToAscii(std::string_view s);

/// Runs the 6-tab FTXUI tunnel console (or renders one 120x36 off-screen frame to stdout
/// and returns 0 when opts.dump_frame == true).
[[nodiscard]] int RunMuonctlTui(muon::backbone::BackboneContext& ctx,
                                const MuonctlResolvedTopology& topo,
                                const MuonctlTuiOptions& opts);

}  // namespace muon::instrument::cli
