#include "shell_line_editor.hh"

#include <replxx.hxx>

#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace muon::instrument::cli {

namespace {

replxx::Replxx::Color ToReplxxColor(TokenColor c) noexcept {
  using C = replxx::Replxx::Color;
  switch (c) {
    case TokenColor::Command:
      return C::BRIGHTGREEN;
    case TokenColor::Domain:
      return C::BRIGHTCYAN;
    case TokenColor::Flag:
      return C::CYAN;
    case TokenColor::Value:
      return C::YELLOW;
    case TokenColor::Comment:
      return C::GRAY;
    case TokenColor::Error:
      return C::BRIGHTRED;
    case TokenColor::Default:
      return C::DEFAULT;
  }
  return C::DEFAULT;
}

struct UmaskGuard {
  mode_t old_mask;
  explicit UmaskGuard(mode_t mask) noexcept : old_mask(::umask(mask)) {}
  ~UmaskGuard() noexcept { (void)::umask(old_mask); }

  UmaskGuard(const UmaskGuard&) = delete;
  UmaskGuard& operator=(const UmaskGuard&) = delete;
};

class ReplxxLineEditor final : public IShellLineEditor {
 public:
  ReplxxLineEditor() {
    (void)rx_.install_window_change_handler();
    rx_.set_unique_history(true);
    // Guardrail 3: Custom word-break chars so slash topics (`tap/daq/raw_diag`), CLI flags
    // (`--max-hz`), and `key=value` assignments complete and navigate cleanly.
    rx_.set_word_break_characters(" \t=");
  }

  void set_completer(CompleterFn fn) override {
    completer_ = std::move(fn);
    rx_.set_completion_callback([this](const std::string& input, int& context_len) {
      replxx::Replxx::completions_t out;
      if (!completer_) {
        return out;
      }
      CompletionResult cr = completer_(input);
      // Guardrail 2: Convert UTF-8 byte offset strictly to Unicode codepoint count.
      if (cr.replace_byte_offset <= input.size()) {
        context_len =
            Utf8CodepointCount(std::string_view(input).substr(cr.replace_byte_offset));
      } else {
        context_len = 0;
      }
      out.reserve(cr.candidates.size());
      for (const auto& item : cr.candidates) {
        out.emplace_back(item.replacement, ToReplxxColor(item.color));
      }
      return out;
    });
  }

  void set_hinter(HinterFn fn) override {
    hinter_ = std::move(fn);
    rx_.set_hint_callback(
        [this](const std::string& input, int& context_len, replxx::Replxx::Color& color) {
          replxx::Replxx::hints_t out;
          if (!hinter_) {
            return out;
          }
          std::string h = hinter_(input);
          if (!h.empty()) {
            context_len = 0;
            color = replxx::Replxx::Color::GRAY;
            out.push_back(std::move(h));
          }
          return out;
        });
  }

  void set_highlighter(HighlighterFn fn) override {
    highlighter_ = std::move(fn);
    rx_.set_highlighter_callback(
        [this](const std::string& input, replxx::Replxx::colors_t& colors) {
          if (!highlighter_) {
            return;
          }
          const auto spans = highlighter_(input);
          for (const auto& sp : spans) {
            if (sp.byte_offset >= input.size()) {
              continue;
            }
            const std::size_t end_byte =
                std::min<std::size_t>(input.size(), sp.byte_offset + sp.byte_length);
            // Guardrail 2: Convert UTF-8 byte span [byte_offset, end_byte) to codepoint indices.
            const int start_cp =
                Utf8CodepointCount(std::string_view(input).substr(0U, sp.byte_offset));
            const int end_cp =
                Utf8CodepointCount(std::string_view(input).substr(0U, end_byte));
            const auto col = ToReplxxColor(sp.color);
            for (int i = std::max(0, start_cp);
                 i < end_cp && i < static_cast<int>(colors.size());
                 ++i) {
              colors[static_cast<std::size_t>(i)] = col;
            }
          }
        });
  }

  ReadResult read_line(const std::string& prompt) override {
    // Guardrail 1: Dynamic runtime ::isatty(STDIN_FILENO) check bypassing replxx static tty::in
    // cache and preventing premature EOF on blank lines in piped batch scripts.
    if (::isatty(STDIN_FILENO) == 0) {
      std::string line;
      if (!std::getline(std::cin, line)) {
        return {ReadStatus::Eof, {}};
      }
      if (!line.empty() && line.back() == '\r') {
        line.pop_back();
      }
      return {ReadStatus::Line, std::move(line)};
    }

    errno = 0;
    const char* raw = rx_.input(prompt);
    if (raw == nullptr) {
      // Guardrail 4: Replxx sets errno = EAGAIN on Ctrl-C abort-line vs 0 on Ctrl-D EOF.
      if (errno == EAGAIN) {
        return {ReadStatus::Interrupted, {}};
      }
      return {ReadStatus::Eof, {}};
    }
    return {ReadStatus::Line, std::string(raw)};
  }

  bool print_async(std::string_view message) override {
    if (message.empty()) {
      return true;
    }
    rx_.write(message.data(), static_cast<int>(message.size()));
    return true;
  }

  bool set_prompt_async(const std::string& prompt) override {
    rx_.set_prompt(prompt);
    return true;
  }

  void clear_screen() override {
    if (::isatty(STDOUT_FILENO) != 0) {
      rx_.clear_screen();
    }
  }

  void add_history(const std::string& line) override {
    if (!line.empty()) {
      rx_.history_add(line);
    }
  }

  bool load_history(const std::string& path, std::size_t max_entries) override {
    rx_.set_max_history_size(static_cast<int>(max_entries));
    if (path.empty()) {
      return false;
    }
    std::error_code ec;
    if (!std::filesystem::is_regular_file(path, ec)) {
      return false;
    }
    return rx_.history_load(path);
  }

  bool save_history(const std::string& path) override {
    if (path.empty()) {
      return false;
    }
    // Guardrail 5: Ensure parent directory exists with 0700 permissions and wrap history_save
    // inside RAII UmaskGuard(0177) + explicit chmod(0600) so umask is never leaked on failure.
    std::error_code ec;
    const std::filesystem::path p(path);
    const std::filesystem::path parent = p.parent_path();
    if (!parent.empty()) {
      const bool existed = std::filesystem::exists(parent, ec);
      {
        UmaskGuard dir_umask(0077);
        (void)std::filesystem::create_directories(parent, ec);
      }
      if (!existed && std::filesystem::is_directory(parent, ec)) {
        (void)::chmod(parent.c_str(), S_IRWXU);
      } else if (parent.filename() == "muon" && std::filesystem::is_directory(parent, ec)) {
        (void)::chmod(parent.c_str(), S_IRWXU);
      }
    }

    bool ok = false;
    {
      UmaskGuard file_umask(0177);
      ok = rx_.history_save(path);
    }
    if (ok) {
      (void)::chmod(path.c_str(), S_IRUSR | S_IWUSR);
    }
    return ok;
  }

  [[nodiscard]] std::vector<std::string> history_entries() const override {
    std::vector<std::string> out;
    const int n = rx_.history_size();
    if (n > 0) {
      out.reserve(static_cast<std::size_t>(n));
    }
    auto scan = rx_.history_scan();
    while (scan.next()) {
      out.push_back(scan.get().text());
    }
    return out;
  }

 private:
  replxx::Replxx rx_;
  CompleterFn completer_{};
  HinterFn hinter_{};
  HighlighterFn highlighter_{};
};

}  // namespace

std::unique_ptr<IShellLineEditor> MakeReplxxLineEditor() {
  return std::make_unique<ReplxxLineEditor>();
}

}  // namespace muon::instrument::cli
