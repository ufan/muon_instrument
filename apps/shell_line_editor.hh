#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace muon::instrument::cli {

enum class ReadStatus {
  Line,
  Interrupted,  // Ctrl-C pressed at prompt: cancel current line, keep shell alive
  Eof           // Ctrl-D on empty line or EOF on non-TTY stdin
};

struct ReadResult {
  ReadStatus status{ReadStatus::Eof};
  std::string line{};
};

enum class TokenColor {
  Default,
  Command,
  Domain,
  Flag,
  Value,
  Comment,
  Error
};

struct CompletionCandidate {
  std::string replacement{};  // replacement for the current token/suffix
  TokenColor color{TokenColor::Default};
};

struct CompletionResult {
  std::size_t replace_byte_offset{0};  // byte offset in `line_up_to_cursor` where replacement starts
  std::vector<CompletionCandidate> candidates{};
};

struct SyntaxSpan {
  std::size_t byte_offset{0};
  std::size_t byte_length{0};
  TokenColor color{TokenColor::Default};
};

/// Count Unicode codepoints in a valid UTF-8 substring `[0..s.size())`.
[[nodiscard]] inline int Utf8CodepointCount(std::string_view s) noexcept {
  int count = 0;
  for (unsigned char c : s) {
    if ((c & 0xC0U) != 0x80U) {
      ++count;
    }
  }
  return count;
}

class IShellLineEditor {
 public:
  using CompleterFn = std::function<CompletionResult(std::string_view line_up_to_cursor)>;
  using HinterFn = std::function<std::string(std::string_view line_up_to_cursor)>;
  using HighlighterFn = std::function<std::vector<SyntaxSpan>(std::string_view full_line)>;

  virtual ~IShellLineEditor() = default;

  virtual void set_completer(CompleterFn fn) = 0;
  virtual void set_hinter(HinterFn fn) = 0;
  virtual void set_highlighter(HighlighterFn fn) = 0;

  /// Blocking read of next command line (interactive TTY or piped batch stdin).
  virtual ReadResult read_line(const std::string& prompt) = 0;

  /// Thread-safe asynchronous notification print while `read_line()` may be blocked.
  virtual bool print_async(std::string_view message) = 0;

  /// Thread-safe prompt update while blocked in `read_line()` (e.g. state transition / lease loss).
  virtual bool set_prompt_async(const std::string& prompt) = 0;

  virtual void clear_screen() = 0;

  virtual void add_history(const std::string& line) = 0;
  virtual bool load_history(const std::string& path, std::size_t max_entries = 500) = 0;
  virtual bool save_history(const std::string& path) = 0;
  [[nodiscard]] virtual std::vector<std::string> history_entries() const = 0;
};

/// Factory creating the P1 `replxx`-backed `IShellLineEditor` without leaking `<replxx.hxx>`.
[[nodiscard]] std::unique_ptr<IShellLineEditor> MakeReplxxLineEditor();

}  // namespace muon::instrument::cli

namespace muon::instrument {

using cli::CompletionCandidate;
using cli::CompletionResult;
using cli::IShellLineEditor;
using cli::MakeReplxxLineEditor;
using cli::ReadResult;
using cli::ReadStatus;
using cli::SyntaxSpan;
using cli::TokenColor;

}  // namespace muon::instrument
