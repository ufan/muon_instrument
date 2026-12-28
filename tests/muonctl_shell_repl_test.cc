#include "muon/backbone/backbone.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/hv.pb.h"
#include "muonctl_shell.hh"
#include "muonctl_support.hh"
#include "shell_line_editor.hh"

#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <termios.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

#define EXPECT_TRUE(cond)                                                              \
  do {                                                                                 \
    if (!(cond)) {                                                                     \
      std::cerr << "FAIL [" << __FILE__ << ":" << __LINE__ << "]: " #cond << "\n";     \
      std::exit(1);                                                                    \
    }                                                                                  \
  } while (0)

namespace {

namespace fs = std::filesystem;
using Json = nlohmann::json;

std::vector<pid_t> g_cleanup_pids;

void CleanupChildrenAtExit() {
  for (pid_t p : g_cleanup_pids) {
    if (p > 0) {
      ::kill(p, SIGKILL);
      int st = 0;
      (void)::waitpid(p, &st, WNOHANG);
    }
  }
}

template <typename Pred>
bool WaitUntil(Pred&& pred, int timeout_ms, int poll_ms = 25) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(poll_ms));
  }
  return pred();
}

std::string StripAnsiEscapes(std::string_view raw) {
  std::string out;
  out.reserve(raw.size());
  std::size_t i = 0U;
  while (i < raw.size()) {
    if (raw[i] == '\x1b') {
      ++i;
      if (i < raw.size() && raw[i] == '[') {
        ++i;
        while (i < raw.size()) {
          const unsigned char c = static_cast<unsigned char>(raw[i]);
          ++i;
          if (c >= 0x40U && c <= 0x7EU) {
            break;
          }
        }
      } else if (i < raw.size() && raw[i] == ']') {
        ++i;
        while (i < raw.size()) {
          if (raw[i] == '\x07') {
            ++i;
            break;
          }
          if (raw[i] == '\x1b' && (i + 1U) < raw.size() && raw[i + 1U] == '\\') {
            i += 2U;
            break;
          }
          ++i;
        }
      } else if (i < raw.size()) {
        ++i;
      }
      continue;
    }
    out.push_back(raw[i]);
    ++i;
  }
  return out;
}

struct ScopedDaemonProc {
  pid_t pid{-1};

  explicit ScopedDaemonProc(const std::vector<std::string>& args,
                            const std::vector<std::pair<std::string, std::string>>& env = {}) {
    EXPECT_TRUE(!args.empty());
    pid = ::fork();
    EXPECT_TRUE(pid >= 0);
    if (pid == 0) {
      for (const auto& [k, v] : env) {
        if (v == "__UNSET__") {
          ::unsetenv(k.c_str());
        } else {
          ::setenv(k.c_str(), v.c_str(), 1);
        }
      }
      std::vector<std::string> copy = args;
      std::vector<char*> argv;
      argv.reserve(copy.size() + 1U);
      for (auto& s : copy) {
        argv.push_back(s.data());
      }
      argv.push_back(nullptr);
      ::execv(argv[0], argv.data());
      _exit(127);
    }
    g_cleanup_pids.push_back(pid);
  }

  ~ScopedDaemonProc() {
    Stop();
  }

  void Stop() {
    if (pid <= 0) {
      return;
    }
    ::kill(pid, SIGTERM);
    int st = 0;
    for (int i = 0; i < 60; ++i) {
      if (::waitpid(pid, &st, WNOHANG) == pid) {
        pid = -1;
        return;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    ::kill(pid, SIGKILL);
    (void)::waitpid(pid, &st, 0);
    pid = -1;
  }

  ScopedDaemonProc(const ScopedDaemonProc&) = delete;
  ScopedDaemonProc& operator=(const ScopedDaemonProc&) = delete;
};

struct PipedCmdResult {
  int exit_code{-1};
  std::string stdout_text{};
  std::string stderr_text{};
};

PipedCmdResult RunMuonctlWithPipedStdin(
    const std::vector<std::string>& args,
    std::string_view stdin_script,
    const std::vector<std::pair<std::string, std::string>>& env_overrides) {
  const std::string bin = MUON_CTL_BIN_HINT;
  int in_pipe[2]{-1, -1};
  int out_pipe[2]{-1, -1};
  int err_pipe[2]{-1, -1};
  EXPECT_TRUE(::pipe(in_pipe) == 0);
  EXPECT_TRUE(::pipe(out_pipe) == 0);
  EXPECT_TRUE(::pipe(err_pipe) == 0);

  const pid_t pid = ::fork();
  EXPECT_TRUE(pid >= 0);
  if (pid == 0) {
    ::close(in_pipe[1]);
    ::close(out_pipe[0]);
    ::close(err_pipe[0]);
    ::dup2(in_pipe[0], STDIN_FILENO);
    ::dup2(out_pipe[1], STDOUT_FILENO);
    ::dup2(err_pipe[1], STDERR_FILENO);
    ::close(in_pipe[0]);
    ::close(out_pipe[1]);
    ::close(err_pipe[1]);

    for (const auto& [k, v] : env_overrides) {
      if (v == "__UNSET__") {
        ::unsetenv(k.c_str());
      } else {
        ::setenv(k.c_str(), v.c_str(), 1);
      }
    }

    std::vector<std::string> full;
    full.push_back(bin);
    full.insert(full.end(), args.begin(), args.end());
    std::vector<char*> argv;
    for (auto& s : full) argv.push_back(s.data());
    argv.push_back(nullptr);
    ::execv(argv[0], argv.data());
    _exit(127);
  }

  ::close(in_pipe[0]);
  ::close(out_pipe[1]);
  ::close(err_pipe[1]);

  std::thread writer([&]() {
    std::size_t off = 0U;
    while (off < stdin_script.size()) {
      const ssize_t n = ::write(in_pipe[1], stdin_script.data() + off, stdin_script.size() - off);
      if (n <= 0) break;
      off += static_cast<std::size_t>(n);
    }
    ::close(in_pipe[1]);
  });

  std::string out_str;
  std::string err_str;
  std::thread err_reader([&]() {
    char buf[4096];
    for (;;) {
      const ssize_t n = ::read(err_pipe[0], buf, sizeof(buf));
      if (n <= 0) break;
      err_str.append(buf, static_cast<std::size_t>(n));
    }
  });
  {
    char buf[4096];
    for (;;) {
      const ssize_t n = ::read(out_pipe[0], buf, sizeof(buf));
      if (n <= 0) break;
      out_str.append(buf, static_cast<std::size_t>(n));
    }
  }

  writer.join();
  err_reader.join();
  ::close(out_pipe[0]);
  ::close(err_pipe[0]);

  int status = 0;
  EXPECT_TRUE(::waitpid(pid, &status, 0) == pid);
  PipedCmdResult res{};
  res.exit_code = WIFEXITED(status) ? WEXITSTATUS(status) : -1;
  res.stdout_text = std::move(out_str);
  res.stderr_text = std::move(err_str);
  return res;
}

std::string LocateDaqdBinary() {
  const std::string ws = MUON_WORKSPACE_ROOT;
  std::string daqd_bin;
#ifdef MUON_DAQD_BIN_HINT
  daqd_bin = MUON_DAQD_BIN_HINT;
#endif
  if (daqd_bin.empty() || ::access(daqd_bin.c_str(), X_OK) != 0) {
#ifdef MUON_ACTIVE_BUILD_PRESET_DIR
    const std::string p = ws + "/daq/build/" + MUON_ACTIVE_BUILD_PRESET_DIR + "/muon-daqd";
    if (::access(p.c_str(), X_OK) == 0) daqd_bin = p;
#endif
  }
  if (daqd_bin.empty() || ::access(daqd_bin.c_str(), X_OK) != 0) {
    const std::string stage_p = ws + "/build/stage/dev/bin/muon-daqd";
    if (::access(stage_p.c_str(), X_OK) == 0) {
      daqd_bin = stage_p;
    } else {
      daqd_bin = ws + "/daq/build/dev/muon-daqd";
    }
  }
  return daqd_bin;
}

void TestShellUnitGuardrails(const fs::path& base_dir) {
  using namespace muon::instrument::cli;

  // 1. UTF-8 codepoint counting vs byte offsets
  EXPECT_TRUE(Utf8CodepointCount("board-p") == 7);
  EXPECT_TRUE(Utf8CodepointCount("# 中文注释") == 6);  // '#', ' ', 4 CJK chars

  // 2. Shell tokenizer: quotes, backslash escapes, CJK comments, empty strings
  {
    std::vector<std::string> toks;
    std::string err;
    EXPECT_TRUE(TokenizeShellLine("   # 中文全行注释", toks, err));
    EXPECT_TRUE(toks.empty());

    EXPECT_TRUE(TokenizeShellLine(
        R"(start-run --comment "cosmic run \"#1\"" --tag '' --path a\ b # 尾部注释)",
        toks, err));
    EXPECT_TRUE(toks.size() == 7U);
    EXPECT_TRUE(toks[0] == "start-run");
    EXPECT_TRUE(toks[1] == "--comment");
    EXPECT_TRUE(toks[2] == "cosmic run \"#1\"");
    EXPECT_TRUE(toks[3] == "--tag");
    EXPECT_TRUE(toks[4].empty());
    EXPECT_TRUE(toks[5] == "--path");
    EXPECT_TRUE(toks[6] == "a b");

    EXPECT_TRUE(!TokenizeShellLine("configure --comment \"unterminated", toks, err));
    EXPECT_TRUE(!err.empty());
  }

  // 3. Smart auto-focus resolution under MUON_IPC_DIR
  {
    const fs::path auto_ipc = base_dir / "auto_focus_ipc";
    fs::create_directories(auto_ipc);
    ::setenv("MUON_IPC_DIR", auto_ipc.c_str(), 1);

    MuonctlEndpointOverrides ov{};
    MuonctlResolvedTopology topo{};
    std::string err;

    // Single slow-control domain socket -> focuses that domain
    {
      std::ofstream(auto_ipc / "muon-hv.control.ipc") << "";
      EXPECT_TRUE(ResolveMuonctlEndpoints(ov, topo, err));
      EXPECT_TRUE(DetectAutoFocusScope(ov, topo) == "hv");
      fs::remove(auto_ipc / "muon-hv.control.ipc");
    }
    // Pipe socket without station -> focuses pipe
    {
      std::ofstream(auto_ipc / "muon-pipe.control.ipc") << "";
      EXPECT_TRUE(ResolveMuonctlEndpoints(ov, topo, err));
      EXPECT_TRUE(DetectAutoFocusScope(ov, topo) == "pipe");
    }
    // DAQ socket without station -> focuses daq
    {
      std::ofstream(auto_ipc / "muon-daq.control.ipc") << "";
      EXPECT_TRUE(ResolveMuonctlEndpoints(ov, topo, err));
      EXPECT_TRUE(DetectAutoFocusScope(ov, topo) == "daq");
    }
    // Station coordinator socket present -> focuses station
    {
      std::ofstream(auto_ipc / "muon-station.control.ipc") << "";
      EXPECT_TRUE(ResolveMuonctlEndpoints(ov, topo, err));
      EXPECT_TRUE(DetectAutoFocusScope(ov, topo) == "station");
    }
    ::unsetenv("MUON_IPC_DIR");
  }

  // 4. ReplxxLineEditor 0700 parent dir + 0600 history file + unconditional umask restoration
  {
    auto editor = MakeReplxxLineEditor();
    const mode_t orig_umask = ::umask(0022);
    (void)::umask(0022);

    // Failure path must restore umask 0022 unconditionally!
    (void)editor->save_history("/proc/nonexistent_muon_dir/hist");
    const mode_t after_fail = ::umask(0022);
    EXPECT_TRUE(after_fail == 0022);

    const fs::path hist_parent = base_dir / "hist_guard" / "muon";
    const fs::path hist_file = hist_parent / "muonctl_history";
    editor->add_history("board-params --json");
    editor->add_history("# 中文历史记录");
    EXPECT_TRUE(editor->save_history(hist_file.string()));

    const mode_t after_ok = ::umask(orig_umask);
    EXPECT_TRUE(after_ok == 0022);

    struct stat dir_st{};
    struct stat file_st{};
    EXPECT_TRUE(::stat(hist_parent.c_str(), &dir_st) == 0);
    EXPECT_TRUE((dir_st.st_mode & 0777) == 0700);
    EXPECT_TRUE(::stat(hist_file.c_str(), &file_st) == 0);
    EXPECT_TRUE((file_st.st_mode & 0777) == 0600);
  }
  std::cout << "[PASS] Unit & guardrail checks (tokenizer, UTF-8, auto-focus, 0600/0700 umask)\n";
}

void TestNonTtyPipedBatchScript(const fs::path& ipc_dir) {
  const std::string batch_script =
      "\n"
      "# 中文注释：验证非 TTY 管道空白行不会触发提前 EOF\n"
      "\n"
      "use daq\n"
      "board-params --json\n"
      "\n"
      "lease acquire --ttl 30\n"
      "lease status --json\n"
      "prepare\n"
      "configure --work-mode cosmic --trigger-layers 3 --threshold-count 2\n"
      "\n"
      "start-run --run-id repl-run-1 --mode cosmic --no-record-mcap\n"
      "tap-raw --count 1 --timeout-ms 4000 --json\n"
      "stop-run\n"
      "\n"
      "lease release\n"
      "quit\n";

  const auto res = RunMuonctlWithPipedStdin(
      {"shell", "--no-history"},
      batch_script,
      {
          {"MUON_IPC_DIR", ipc_dir.string()},
          {"MUON_STATION_TOPOLOGY", "__UNSET__"},
          {"MUON_GATEWAY_URL", "__UNSET__"},
      });

  if (res.exit_code != 0) {
    std::cerr << "[BATCH FAIL] exit_code=" << res.exit_code << "\nSTDOUT:\n"
              << res.stdout_text << "\nSTDERR:\n"
              << res.stderr_text << "\n";
  }
  EXPECT_TRUE(res.exit_code == 0);
  EXPECT_TRUE(res.stdout_text.find("\"mock_fx3\"") != std::string::npos);
  EXPECT_TRUE(res.stdout_text.find("\"held_by_shell\": true") != std::string::npos);
  EXPECT_TRUE(res.stdout_text.find("state=running") != std::string::npos);
  EXPECT_TRUE(res.stdout_text.find("released target=daq") != std::string::npos);

  // Locate and parse the `tap-raw --count 1 --timeout-ms 4000 --json` payload to verify real
  // WireFx3 frames were decoded!
  const auto tap_key_pos = res.stdout_text.find("\"slabs_received\"");
  if (tap_key_pos == std::string::npos) {
    std::cerr << "[BATCH FAIL] missing tap-raw JSON in stdout:\n" << res.stdout_text << "\n";
  }
  EXPECT_TRUE(tap_key_pos != std::string::npos);
  const auto brace_start = res.stdout_text.rfind("\n{\n", tap_key_pos);
  EXPECT_TRUE(brace_start != std::string::npos);
  int depth = 0;
  std::size_t json_end = std::string::npos;
  for (std::size_t idx = brace_start + 1U; idx < res.stdout_text.size(); ++idx) {
    if (res.stdout_text[idx] == '{') {
      ++depth;
    } else if (res.stdout_text[idx] == '}') {
      --depth;
      if (depth == 0) {
        json_end = idx + 1U;
        break;
      }
    }
  }
  EXPECT_TRUE(json_end != std::string::npos);
  const auto tap_json =
      Json::parse(res.stdout_text.substr(brace_start + 1U, json_end - (brace_start + 1U)),
                  nullptr, false);
  EXPECT_TRUE(tap_json.is_object());
  EXPECT_TRUE(tap_json.value("slabs_received", 0) >= 1);
  EXPECT_TRUE(tap_json.value("valid_frames", 0) >= 1);
  EXPECT_TRUE(tap_json.value("crc_errors", 99) == 0);

  // Also verify `muonctl daq shell --script <file>` and `muonctl repl --focus daq --no-history`!
  const fs::path script_path = ipc_dir / "test_daq_repl.cmds";
  {
    std::ofstream sofs(script_path);
    sofs << "# script test\n\nendpoints --json\nactions --service daq --json\nquit\n";
  }
  const auto script_res = RunMuonctlWithPipedStdin(
      {"daq", "shell", "--script", script_path.string()},
      "",
      {{"MUON_IPC_DIR", ipc_dir.string()}});
  EXPECT_TRUE(script_res.exit_code == 0);
  EXPECT_TRUE(script_res.stdout_text.find("\"active_focus\": \"daq\"") != std::string::npos);
  EXPECT_TRUE(script_res.stdout_text.find("\"muon.v1.DaqService\"") != std::string::npos);

  const auto repl_alias_res = RunMuonctlWithPipedStdin(
      {"repl", "--focus", "daq", "--no-history"},
      "use\nstatus --json\nexit\n",
      {{"MUON_IPC_DIR", ipc_dir.string()}});
  EXPECT_TRUE(repl_alias_res.exit_code == 0);
  EXPECT_TRUE(repl_alias_res.stdout_text.find("Active focus: daq") != std::string::npos);
  EXPECT_TRUE(repl_alias_res.stdout_text.find("\"domain\": \"daq\"") != std::string::npos);

  std::cout << "[PASS] Non-TTY piped batch script (blank lines, CJK comments, auto-lease, WireFx3 tap-raw, daq shell --script & repl alias)\n";
}

class PtySession {
 public:
  PtySession(const std::string& bin,
             const std::vector<std::string>& args,
             const std::vector<std::pair<std::string, std::string>>& env_overrides) {
    master_fd_ = ::posix_openpt(O_RDWR | O_NOCTTY);
    EXPECT_TRUE(master_fd_ >= 0);
    EXPECT_TRUE(::grantpt(master_fd_) == 0);
    EXPECT_TRUE(::unlockpt(master_fd_) == 0);
    const char* slave_name = ::ptsname(master_fd_);
    EXPECT_TRUE(slave_name != nullptr);

    struct winsize ws{};
    ws.ws_row = 40;
    ws.ws_col = 140;
    (void)::ioctl(master_fd_, TIOCSWINSZ, &ws);

    const int slave_fd = ::open(slave_name, O_RDWR | O_NOCTTY);
    EXPECT_TRUE(slave_fd >= 0);

    child_pid_ = ::fork();
    EXPECT_TRUE(child_pid_ >= 0);
    if (child_pid_ == 0) {
      ::close(master_fd_);
      EXPECT_TRUE(::setsid() != static_cast<pid_t>(-1));
      (void)::ioctl(slave_fd, TIOCSCTTY, 0);
      ::dup2(slave_fd, STDIN_FILENO);
      ::dup2(slave_fd, STDOUT_FILENO);
      ::dup2(slave_fd, STDERR_FILENO);
      if (slave_fd > STDERR_FILENO) {
        ::close(slave_fd);
      }

      for (const auto& [k, v] : env_overrides) {
        if (v == "__UNSET__") {
          ::unsetenv(k.c_str());
        } else {
          ::setenv(k.c_str(), v.c_str(), 1);
        }
      }

      std::vector<std::string> full;
      full.push_back(bin);
      full.insert(full.end(), args.begin(), args.end());
      std::vector<char*> argv;
      for (auto& s : full) argv.push_back(s.data());
      argv.push_back(nullptr);
      ::execv(argv[0], argv.data());
      _exit(127);
    }

    g_cleanup_pids.push_back(child_pid_);
    ::close(slave_fd);
    const int flags = ::fcntl(master_fd_, F_GETFL, 0);
    if (flags >= 0) {
      (void)::fcntl(master_fd_, F_SETFL, flags | O_NONBLOCK);
    }
  }

  ~PtySession() {
    if (child_pid_ > 0) {
      ::kill(child_pid_, SIGKILL);
      int st = 0;
      (void)::waitpid(child_pid_, &st, 0);
      child_pid_ = -1;
    }
    if (master_fd_ >= 0) {
      ::close(master_fd_);
      master_fd_ = -1;
    }
  }

  PtySession(const PtySession&) = delete;
  PtySession& operator=(const PtySession&) = delete;

  void Send(std::string_view bytes) {
    std::size_t off = 0U;
    while (off < bytes.size()) {
      struct pollfd pfd{};
      pfd.fd = master_fd_;
      pfd.events = POLLOUT;
      (void)::poll(&pfd, 1, 2000);
      const ssize_t n = ::write(master_fd_, bytes.data() + off, bytes.size() - off);
      if (n > 0) {
        off += static_cast<std::size_t>(n);
      } else if (errno != EAGAIN && errno != EINTR) {
        break;
      }
    }
  }

  bool WaitForCleanText(std::string_view needle,
                        std::size_t from_clean_offset,
                        int timeout_ms,
                        std::size_t* matched_end_offset = nullptr) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    for (;;) {
      DrainAvailable();
      const std::string clean = StripAnsiEscapes(raw_transcript_);
      if (from_clean_offset <= clean.size()) {
        const auto pos = clean.find(needle, from_clean_offset);
        if (pos != std::string::npos) {
          if (matched_end_offset != nullptr) {
            *matched_end_offset = pos + needle.size();
          }
          return true;
        }
      }
      if (std::chrono::steady_clock::now() >= deadline) {
        return false;
      }
      struct pollfd pfd{};
      pfd.fd = master_fd_;
      pfd.events = POLLIN;
      (void)::poll(&pfd, 1, 25);
    }
  }

  [[nodiscard]] std::string CleanTranscript() {
    DrainAvailable();
    return StripAnsiEscapes(raw_transcript_);
  }

  [[nodiscard]] bool IsAlive() const {
    if (child_pid_ <= 0) return false;
    int st = 0;
    const pid_t r = ::waitpid(child_pid_, &st, WNOHANG);
    return r == 0;
  }

  int WaitExit(int timeout_ms) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
      DrainAvailable();
      int st = 0;
      const pid_t r = ::waitpid(child_pid_, &st, WNOHANG);
      if (r == child_pid_) {
        child_pid_ = -1;
        return WIFEXITED(st) ? WEXITSTATUS(st) : -1;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return -1;
  }

 private:
  void DrainAvailable() {
    if (master_fd_ < 0) return;
    char buf[4096];
    for (;;) {
      const ssize_t n = ::read(master_fd_, buf, sizeof(buf));
      if (n > 0) {
        raw_transcript_.append(buf, static_cast<std::size_t>(n));
      } else {
        break;
      }
    }
  }

  int master_fd_{-1};
  pid_t child_pid_{-1};
  std::string raw_transcript_{};
};

void TestInteractivePtyRepl(const fs::path& base_dir,
                            const fs::path& ipc_dir,
                            const std::string& daq_control_ep) {
  // Auxiliary StatePublisher on `muon-station.state.ipc` (with NO `muon-station.control.ipc` so
  // zero-subcommand `muonctl` still auto-focuses `daq`!) to inject deterministic mid-keystroke
  // StateBus fault/alarm events.
  muon::backbone::BackboneContext pub_ctx(1);
  const std::string aux_state_ep = "ipc://" + (ipc_dir / "muon-station.state.ipc").string();
  muon::backbone::StatePublisher aux_pub(pub_ctx, aux_state_ep);
  aux_pub.start();

  const fs::path hist_dir = base_dir / "pty_state" / "muon";
  const fs::path hist_path = hist_dir / "muonctl_history";

  // Launch `muonctl` with ZERO subcommands on the PTY to verify TTY auto-entry + smart `daq` focus!
  PtySession pty(
      MUON_CTL_BIN_HINT,
      {},
      {
          {"MUON_IPC_DIR", ipc_dir.string()},
          {"MUON_SHELL_HISTORY", hist_path.string()},
          {"MUON_STATION_TOPOLOGY", "__UNSET__"},
          {"MUON_GATEWAY_URL", "__UNSET__"},
          {"TERM", "xterm-256color"},
      });

  std::size_t cursor = 0U;

  // 1. Auto-focus prompt `muon[daq:...]> `
  if (!pty.WaitForCleanText("muon[daq:", cursor, 6000, &cursor) ||
      !pty.WaitForCleanText("]> ", cursor, 3000, &cursor)) {
    std::cerr << "[PTY FAIL] Initial auto-focus prompt missing:\n" << pty.CleanTranscript() << "\n";
    EXPECT_TRUE(false);
  }

  // 2. Tab completion: `board-p\t` -> `board-params`
  pty.Send("board-p\t");
  if (!pty.WaitForCleanText("board-params", cursor, 4000, &cursor)) {
    std::cerr << "[PTY FAIL] Tab completion board-p\\t failed:\n" << pty.CleanTranscript() << "\n";
    EXPECT_TRUE(false);
  }
  pty.Send(" --json\r");
  EXPECT_TRUE(pty.WaitForCleanText("\"mock_fx3\"", cursor, 5000, &cursor));
  EXPECT_TRUE(pty.WaitForCleanText("muon[daq:", cursor, 4000, &cursor));
  EXPECT_TRUE(pty.WaitForCleanText("]> ", cursor, 3000, &cursor));

  // 2b. Multi-token ADR-033 topic & ParamSchema Tab completion:
  //     `tap tap/daq/r\t` -> `tap tap/daq/raw_diag` (cancelled via Ctrl-C)
  //     `configure --work-mode cos\t` -> `configure --work-mode cosmic` (cancelled via Ctrl-C)
  pty.Send("tap tap/daq/r\t");
  EXPECT_TRUE(pty.WaitForCleanText("tap/daq/raw_diag", cursor, 4000, &cursor));
  pty.Send("\x03");
  EXPECT_TRUE(pty.WaitForCleanText("]> ", cursor, 4000, &cursor));

  pty.Send("configure --work-mode cos\t");
  EXPECT_TRUE(pty.WaitForCleanText("cosmic", cursor, 4000, &cursor));
  pty.Send("\x03");
  EXPECT_TRUE(pty.WaitForCleanText("]> ", cursor, 4000, &cursor));

  // 3. UTF-8 CJK comment & trailing CJK comment input
  pty.Send("# 中文交互注释测试\r");
  EXPECT_TRUE(pty.WaitForCleanText("muon[daq:", cursor, 4000, &cursor));
  EXPECT_TRUE(pty.WaitForCleanText("]> ", cursor, 3000, &cursor));

  // 4. Acquire lease & confirm prompt updates with `|lease:held`
  pty.Send("lease acquire --ttl 30\r");
  EXPECT_TRUE(pty.WaitForCleanText("ok target=daq", cursor, 5000, &cursor));
  if (!pty.WaitForCleanText("|lease:held]> ", cursor, 4000, &cursor)) {
    std::cerr << "[PTY FAIL] Missing |lease:held prompt badge:\n" << pty.CleanTranscript() << "\n";
    EXPECT_TRUE(false);
  }

  // 5. Mid-keystroke async [FAULT]/[ALARM] notification over StateBus preserving partial input
  pty.Send("stat");
  EXPECT_TRUE(pty.WaitForCleanText("stat", cursor, 3000, &cursor));

  {
    muon::v1::HvStatus fault_hv;
    fault_hv.mutable_identity()->set_domain("hv");
    fault_hv.mutable_identity()->set_instance_id("hv");
    fault_hv.set_health(muon::v1::HEALTH_FAULT);
    auto* alarm = fault_hv.add_alarms();
    alarm->set_alarm_id("hv.trip.mesh_top");
    alarm->set_severity(muon::v1::HEALTH_FAULT);
    alarm->set_code("HV_OVERCURRENT");
    alarm->set_message("mesh_top current limit tripped");
    alarm->set_latched(true);
    EXPECT_TRUE(aux_pub.publish_proto("state/domain/hv/status", fault_hv));
  }

  if (!pty.WaitForCleanText("[FAULT]", cursor, 5000, &cursor) ||
      !pty.WaitForCleanText("HV_OVERCURRENT", cursor, 3000, &cursor)) {
    std::cerr << "[PTY FAIL] Async mid-keystroke [FAULT] not delivered:\n"
              << pty.CleanTranscript() << "\n";
    EXPECT_TRUE(false);
  }

  // Complete the partially typed `"stat"` -> `"status --json"` and confirm intact execution!
  pty.Send("us --json\r");
  if (!pty.WaitForCleanText("\"domain\": \"daq\"", cursor, 5000, &cursor) ||
      !pty.WaitForCleanText("|lease:held]> ", cursor, 4000, &cursor)) {
    std::cerr << "[PTY FAIL] Partial input 'stat' + 'us --json' failed after async fault:\n"
              << pty.CleanTranscript() << "\n";
    EXPECT_TRUE(false);
  }

  // 6a. Ctrl-C (`\x03`) at prompt cancels partial line without killing shell or dropping lease
  pty.Send("aborted-partial-command --bad");
  EXPECT_TRUE(pty.WaitForCleanText("aborted-partial-command", cursor, 3000, &cursor));
  pty.Send("\x03");
  EXPECT_TRUE(pty.WaitForCleanText("|lease:held]> ", cursor, 4000, &cursor));
  EXPECT_TRUE(pty.IsAlive());

  // 6b. Ctrl-C (`\x03`) during foreground streaming `tail-state --count 0 --wait-ms 15000`
  // aborts ONLY the streaming command and returns to the prompt with held lease intact!
  const auto stream_t0 = std::chrono::steady_clock::now();
  pty.Send("tail-state --count 0 --wait-ms 15000\r");
  if (!pty.WaitForCleanText("[state/daq/status]", cursor, 5000, &cursor)) {
    std::cerr << "[PTY FAIL] tail-state did not start streaming:\n"
              << pty.CleanTranscript() << "\n";
    EXPECT_TRUE(false);
  }
  pty.Send("\x03");
  if (!pty.WaitForCleanText("|lease:held]> ", cursor, 4000, &cursor)) {
    std::cerr << "[PTY FAIL] Ctrl-C did not return from tail-state to prompt with lease held:\n"
              << pty.CleanTranscript() << "\n";
    EXPECT_TRUE(false);
  }
  const auto stream_elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                     std::chrono::steady_clock::now() - stream_t0)
                                     .count();
  EXPECT_TRUE(stream_elapsed_ms < 8000);
  EXPECT_TRUE(pty.IsAlive());

  // Verify the held lease STILL works on mutating commands after foreground Ctrl-C!
  pty.Send("prepare\r");
  EXPECT_TRUE(pty.WaitForCleanText("ok previous=", cursor, 5000, &cursor));
  EXPECT_TRUE(pty.WaitForCleanText("|lease:held]> ", cursor, 4000, &cursor));

  // 6c. Background lease heartbeat preemption detection: acquire a short 3s lease (renews every 1s),
  // force-reclaim it from an external peer while idle at the prompt, confirm `[LEASE]` prints
  // asynchronously and `|lease:held` badge drops, then re-acquire cleanly before `quit`!
  pty.Send("lease acquire --ttl 3\r");
  EXPECT_TRUE(pty.WaitForCleanText("auto-renew every 1s", cursor, 4000, &cursor));
  EXPECT_TRUE(pty.WaitForCleanText("|lease:held]> ", cursor, 4000, &cursor));
  {
    muon::backbone::ControlClient peer_cli(pub_ctx, daq_control_ep);
    muon::backbone::ControlCallOptions copts{};
    copts.timeout = std::chrono::milliseconds(3000);
    copts.auth_source = "local_break_glass";
    muon::v1::ManageLeaseRequest freq;
    freq.set_action(muon::v1::LEASE_ACTION_FORCE_RECLAIM);
    freq.set_holder("external-peer");
    freq.set_ttl_seconds(10U);
    const auto fres =
        peer_cli.call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
            "daq", "ManageLease", freq, copts);
    EXPECT_TRUE(fres.status.ok && fres.reply.ok());
    // Wait for REPL heartbeat thread to see preemption and emit `[LEASE]` asynchronously!
    if (!pty.WaitForCleanText("[LEASE]", cursor, 5000, &cursor)) {
      std::cerr << "[PTY FAIL] Async [LEASE] preemption notice missing:\n"
                << pty.CleanTranscript() << "\n";
      EXPECT_TRUE(false);
    }
    // Release external peer lease so REPL can re-acquire and test exit auto-release.
    muon::v1::ManageLeaseRequest rreq;
    rreq.set_action(muon::v1::LEASE_ACTION_RELEASE);
    rreq.set_holder("external-peer");
    rreq.set_token(fres.reply.lease().token());
    (void)peer_cli.call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
        "daq", "ManageLease", rreq, copts);
    peer_cli.stop();
  }
  pty.Send("lease acquire --ttl 30\r");
  EXPECT_TRUE(pty.WaitForCleanText("ok target=daq", cursor, 5000, &cursor));
  EXPECT_TRUE(pty.WaitForCleanText("|lease:held]> ", cursor, 4000, &cursor));

  // 7. Clean exit (`quit`): saves 0600 history file (with UTF-8 CJK) and releases held lease!
  pty.Send("quit\r");
  const int exit_code = pty.WaitExit(5000);
  EXPECT_TRUE(exit_code == 0);

  struct stat hist_dir_st{};
  struct stat hist_file_st{};
  EXPECT_TRUE(::stat(hist_dir.c_str(), &hist_dir_st) == 0);
  EXPECT_TRUE((hist_dir_st.st_mode & 0777) == 0700);
  EXPECT_TRUE(::stat(hist_path.c_str(), &hist_file_st) == 0);
  EXPECT_TRUE((hist_file_st.st_mode & 0777) == 0600);

  {
    std::ifstream hifs(hist_path);
    std::ostringstream hss;
    hss << hifs.rdbuf();
    const std::string hcontent = hss.str();
    EXPECT_TRUE(hcontent.find("board-params --json") != std::string::npos);
    EXPECT_TRUE(hcontent.find("中文交互注释测试") != std::string::npos);
  }

  // Confirm `muon-daqd` lease was automatically released upon shell exit!
  {
    muon::backbone::ControlClient daq_cli(pub_ctx, daq_control_ep);
    muon::backbone::ControlCallOptions copts{};
    copts.timeout = std::chrono::milliseconds(3000);
    muon::v1::ManageLeaseRequest lreq;
    lreq.set_action(muon::v1::LEASE_ACTION_GET);
    const auto lres =
        daq_cli.call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
            "daq", "ManageLease", lreq, copts);
    daq_cli.stop();
    EXPECT_TRUE(lres.status.ok);
    EXPECT_TRUE(lres.reply.lease().token().empty());
  }

  aux_pub.stop();
  pub_ctx.shutdown();
  std::cout << "[PASS] Interactive POSIX PTY REPL (auto-focus, Tab completion, CJK 0600 history, "
               "mid-keystroke async [FAULT], two-phase Ctrl-C & auto lease release)\n";
}

}  // namespace

int main() {
  (void)std::atexit(CleanupChildrenAtExit);
  const fs::path base =
      fs::path("/tmp") / ("muonctl_shell_repl_" + std::to_string(static_cast<long>(::getpid())));
  std::error_code ec;
  fs::remove_all(base, ec);
  fs::create_directories(base, ec);

  TestShellUnitGuardrails(base);

  const std::string daqd_bin = LocateDaqdBinary();
  const fs::path fixture_dat =
      fs::path(MUON_WORKSPACE_ROOT) / "daq/tests/fixtures/f2_cosmic_t0.dat";
  EXPECT_TRUE(::access(daqd_bin.c_str(), X_OK) == 0);
  EXPECT_TRUE(fs::is_regular_file(fixture_dat));

  const fs::path ipc_dir = base / "ipc";
  const fs::path daq_out = base / "daq_runs";
  fs::create_directories(ipc_dir, ec);
  fs::create_directories(daq_out, ec);

  const std::string daq_ctrl_ep = "ipc://" + (ipc_dir / "muon-daq.control.ipc").string();
  const std::string daq_state_ep = "ipc://" + (ipc_dir / "muon-daq.state.ipc").string();
  const std::string daq_data_ep = "ipc://" + (ipc_dir / "muon-daq.data.ipc").string();

  ScopedDaemonProc daqd({
      daqd_bin,
      "--mode",
      "mock",
      "--mock-fixture",
      fixture_dat.string(),
      "--mock-loop",
      "--mock-rate-hz",
      "100",
      "--require-lease",
      "--control-endpoint",
      daq_ctrl_ep,
      "--state-endpoint",
      daq_state_ep,
      "--data-endpoint",
      daq_data_ep,
      "--output-dir",
      daq_out.string(),
      "--quiet",
  });

  {
    muon::backbone::BackboneContext probe_ctx(1);
    muon::backbone::ControlClient cli(probe_ctx, daq_ctrl_ep);
    muon::backbone::ControlCallOptions copts{};
    copts.timeout = std::chrono::milliseconds(500);
    const bool ready = WaitUntil(
        [&]() {
          muon::v1::GetStatusRequest req;
          req.set_request_id("shell-test-probe");
          const auto rep =
              cli.call<muon::v1::GetStatusRequest, muon::v1::DaqStatus>("daq", "GetStatus", req,
                                                                        copts);
          return rep.status.ok;
        },
        8000);
    cli.stop();
    probe_ctx.shutdown();
    EXPECT_TRUE(ready);
  }

  TestNonTtyPipedBatchScript(ipc_dir);
  TestInteractivePtyRepl(base, ipc_dir, daq_ctrl_ep);

  daqd.Stop();
  fs::remove_all(base, ec);
  return 0;
}
