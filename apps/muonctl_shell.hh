#pragma once

#include <functional>
#include <string>
#include <string_view>
#include <vector>

#include "muonctl_support.hh"
#include "shell_line_editor.hh"

namespace muon::instrument::cli {

struct MuonctlShellOptions {
  std::string focus{};  // empty = smart auto-focus
  std::string history_file{};
  bool no_history{false};
  bool no_async_events{false};
  std::string script_file{};

  // Inherited top-level muonctl CLI overrides
  MuonctlEndpointOverrides endpoint_overrides{};
  std::string gateway_url{};
  bool has_gateway_url{false};
  std::string gateway_token{};
  bool has_gateway_token{false};
  int timeout_ms{2000};
  bool has_timeout_ms{false};
  bool as_json{false};
};

/// Callback into re-entrant top-level `muonctl` command dispatcher.
/// `args` holds CLI tokens after `argv[0]` (`"muonctl"`), and `default_authority_token` carries any
/// active station authority / domain lease token held by the interactive session.
using MuonctlDispatchFn = std::function<int(const std::vector<std::string>& args,
                                            std::string_view default_authority_token)>;

/// Resolves default `0600` persistent REPL history file path:
/// `$MUON_SHELL_HISTORY` -> `$XDG_STATE_HOME/muon/muonctl_history` ->
/// `$HOME/.local/state/muon/muonctl_history`.
[[nodiscard]] std::string ResolveDefaultShellHistoryPath();

/// Normalizes a user-provided scope alias (`instrument` -> `station`, `pipeline` -> `pipe`, etc.),
/// returning empty string if `raw_scope` is not a recognized focus scope.
[[nodiscard]] std::string NormalizeShellFocusScope(std::string_view raw_scope);

/// Smart auto-focus when `--focus` is omitted: inspects `$MUON_IPC_DIR` (and explicit endpoint
/// overrides) to pick `daq`, `pipe`, a single active slow-control domain, or `station`.
[[nodiscard]] std::string DetectAutoFocusScope(const MuonctlEndpointOverrides& overrides,
                                               const MuonctlResolvedTopology& topo);

/// POSIX-style shell command-line tokenizer supporting `'...'`, `"..."`, `\` escapes, and `#`
/// full-line / trailing comments.
[[nodiscard]] bool TokenizeShellLine(std::string_view line,
                                     std::vector<std::string>& tokens_out,
                                     std::string& error_out);

/// Launches the `muonctl shell` interactive / batch REPL session.
[[nodiscard]] int RunMuonctlShell(const MuonctlShellOptions& options,
                                  MuonctlDispatchFn dispatch_fn,
                                  IShellLineEditor* custom_editor = nullptr);

}  // namespace muon::instrument::cli
