#include "muon/instrument/domain_clients.hh"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fstream>
#include <map>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::instrument {

namespace {

using Json = nlohmann::json;

struct ParsedUrl {
  std::string host;
  std::uint16_t port{80};
  std::string base_path;
};

bool ParseHttpUrl(const std::string& url, ParsedUrl& out, std::string& err) {
  const std::string prefix = "http://";
  if (url.rfind(prefix, 0) != 0) {
    err = "unsupported URL scheme (expected http://): " + url;
    return false;
  }
  const std::string rest = url.substr(prefix.size());
  const std::size_t slash = rest.find('/');
  const std::string hostport = (slash == std::string::npos) ? rest : rest.substr(0, slash);
  out.base_path = (slash == std::string::npos) ? "" : rest.substr(slash);
  while (!out.base_path.empty() && out.base_path.back() == '/') {
    out.base_path.pop_back();
  }
  const std::size_t colon = hostport.rfind(':');
  if (colon != std::string::npos) {
    out.host = hostport.substr(0, colon);
    try {
      const int p = std::stoi(hostport.substr(colon + 1));
      if (p <= 0 || p > 65535) {
        err = "port out of range in URL: " + url;
        return false;
      }
      out.port = static_cast<std::uint16_t>(p);
    } catch (...) {
      err = "invalid port in URL: " + url;
      return false;
    }
  } else {
    out.host = hostport;
    out.port = 80;
  }
  if (out.host.empty()) {
    err = "empty host in URL: " + url;
    return false;
  }
  return true;
}

std::string ToLowerAscii(std::string s) {
  for (char& c : s) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  return s;
}

std::string Trim(std::string s) {
  std::size_t a = 0;
  while (a < s.size() && (s[a] == ' ' || s[a] == '\t' || s[a] == '\r' || s[a] == '\n')) ++a;
  std::size_t b = s.size();
  while (b > a && (s[b - 1] == ' ' || s[b - 1] == '\t' || s[b - 1] == '\r' || s[b - 1] == '\n')) --b;
  return s.substr(a, b - a);
}

struct SimpleHttpResp {
  int status_code{0};
  std::map<std::string, std::string> headers;
  std::string body;
  std::string error;
};

int ConnectWithTimeout(const std::string& host,
                       std::uint16_t port,
                       int timeout_ms,
                       std::string& err) {
  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  addrinfo* res = nullptr;
  const std::string port_str = std::to_string(port);
  const int gai = ::getaddrinfo(host.c_str(), port_str.c_str(), &hints, &res);
  if (gai != 0 || res == nullptr) {
    err = std::string("getaddrinfo failed: ") + ::gai_strerror(gai);
    return -1;
  }
  int fd = -1;
  for (addrinfo* rp = res; rp != nullptr; rp = rp->ai_next) {
    fd = ::socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
    if (fd < 0) continue;
    const int flags = ::fcntl(fd, F_GETFL, 0);
    ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    const int rc = ::connect(fd, rp->ai_addr, rp->ai_addrlen);
    if (rc == 0) {
      ::fcntl(fd, F_SETFL, flags);
      break;
    }
    if (errno == EINPROGRESS) {
      pollfd pfd{};
      pfd.fd = fd;
      pfd.events = POLLOUT;
      const int pr = ::poll(&pfd, 1, timeout_ms);
      int so_err = 0;
      socklen_t slen = sizeof(so_err);
      if (pr > 0 && ::getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &slen) == 0 && so_err == 0) {
        ::fcntl(fd, F_SETFL, flags);
        break;
      }
    }
    ::close(fd);
    fd = -1;
  }
  ::freeaddrinfo(res);
  if (fd < 0) {
    err = "failed to connect to " + host + ":" + port_str;
  }
  return fd;
}

bool DecodeChunked(const std::string& raw, std::string& out) {
  out.clear();
  std::size_t pos = 0;
  while (pos < raw.size()) {
    const std::size_t crlf = raw.find("\r\n", pos);
    if (crlf == std::string::npos) return false;
    const std::string size_str = Trim(raw.substr(pos, crlf - pos));
    std::size_t chunk_sz = 0;
    try {
      chunk_sz = std::stoull(size_str, nullptr, 16);
    } catch (...) {
      return false;
    }
    pos = crlf + 2U;
    if (chunk_sz == 0U) return true;
    if (pos + chunk_sz + 2U > raw.size()) return false;
    out.append(raw, pos, chunk_sz);
    pos += chunk_sz + 2U;
  }
  return true;
}

SimpleHttpResp DoHttpRequest(const std::string& base_url,
                             const std::string& method,
                             const std::string& path,
                             const std::string& body,
                             const std::map<std::string, std::string>& extra_headers,
                             int connect_timeout_ms,
                             int read_timeout_ms) {
  SimpleHttpResp resp{};
  ParsedUrl u{};
  if (!ParseHttpUrl(base_url, u, resp.error)) {
    return resp;
  }
  const int fd = ConnectWithTimeout(u.host, u.port, connect_timeout_ms, resp.error);
  if (fd < 0) {
    return resp;
  }

  std::ostringstream req;
  req << method << " " << u.base_path << path << " HTTP/1.1\r\n"
      << "Host: " << u.host << ":" << u.port << "\r\n"
      << "Connection: close\r\n";
  if (!body.empty()) {
    req << "Content-Type: application/json\r\n"
        << "Content-Length: " << body.size() << "\r\n";
  }
  for (const auto& [k, v] : extra_headers) {
    req << k << ": " << v << "\r\n";
  }
  req << "\r\n" << body;
  const std::string wire = req.str();

  std::size_t sent = 0;
  while (sent < wire.size()) {
    pollfd pfd{};
    pfd.fd = fd;
    pfd.events = POLLOUT;
    if (::poll(&pfd, 1, read_timeout_ms) <= 0) {
      resp.error = "write timeout";
      ::close(fd);
      return resp;
    }
    const ssize_t n = ::send(fd, wire.data() + sent, wire.size() - sent, MSG_NOSIGNAL);
    if (n <= 0) {
      resp.error = "send failed";
      ::close(fd);
      return resp;
    }
    sent += static_cast<std::size_t>(n);
  }

  std::string raw;
  char buf[4096];
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(read_timeout_ms);
  while (true) {
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      resp.error = "read timeout";
      ::close(fd);
      return resp;
    }
    const int rem_ms =
        static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count());
    pollfd pfd{};
    pfd.fd = fd;
    pfd.events = POLLIN;
    const int pr = ::poll(&pfd, 1, std::max(1, rem_ms));
    if (pr <= 0) {
      resp.error = "read timeout";
      ::close(fd);
      return resp;
    }
    const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
    if (n < 0) {
      if (errno == EINTR) continue;
      resp.error = "recv failed";
      ::close(fd);
      return resp;
    }
    if (n == 0) break;
    raw.append(buf, static_cast<std::size_t>(n));
  }
  ::close(fd);

  const std::size_t hdr_end = raw.find("\r\n\r\n");
  if (hdr_end == std::string::npos) {
    resp.error = "malformed HTTP response";
    return resp;
  }
  const std::string hdr_block = raw.substr(0, hdr_end);
  std::string body_raw = raw.substr(hdr_end + 4U);

  std::istringstream hss(hdr_block);
  std::string status_line;
  if (!std::getline(hss, status_line)) {
    resp.error = "empty HTTP status line";
    return resp;
  }
  {
    std::istringstream sl(status_line);
    std::string http_ver;
    sl >> http_ver >> resp.status_code;
  }
  std::string line;
  while (std::getline(hss, line)) {
    const std::size_t c = line.find(':');
    if (c != std::string::npos) {
      resp.headers[ToLowerAscii(Trim(line.substr(0, c)))] = Trim(line.substr(c + 1U));
    }
  }

  auto te_it = resp.headers.find("transfer-encoding");
  if (te_it != resp.headers.end() && ToLowerAscii(te_it->second).find("chunked") != std::string::npos) {
    if (!DecodeChunked(body_raw, resp.body)) {
      resp.body = std::move(body_raw);
    }
  } else {
    resp.body = std::move(body_raw);
  }
  return resp;
}

class HttpDaqServiceClient final : public IDaqServiceClient {
 public:
  HttpDaqServiceClient(std::string base_url, int connect_ms, int read_ms)
      : base_url_(std::move(base_url)), connect_ms_(connect_ms), read_ms_(read_ms) {}

  DaqStatusDto GetStatus() override {
    DaqStatusDto out{};
    const auto r = DoHttpRequest(base_url_, "GET", "/api/v1/daq/status", "", {}, connect_ms_, read_ms_);
    if (!r.error.empty() || r.status_code < 200 || r.status_code >= 300) {
      out.error = !r.error.empty() ? r.error : ("HTTP " + std::to_string(r.status_code) + ": " + r.body);
      return out;
    }
    try {
      const Json j = Json::parse(r.body);
      out.ok = true;
      out.state = j.value("state", std::string{});
      out.health = j.value("health", std::string{});
      out.link_state = j.value("link_state", std::string{});
      out.storage_state = j.value("storage_state", std::string{});
      if (j.contains("continuity") && j["continuity"].is_object()) {
        const auto& c = j["continuity"];
        out.valid_frames = c.value("valid_frames", std::uint64_t{0});
        out.dropped_frames = c.value("dropped_frames", std::uint64_t{0});
        out.crc_errors = c.value("crc_errors", std::uint64_t{0});
      }
    } catch (const std::exception& e) {
      out.ok = false;
      out.error = e.what();
    }
    return out;
  }

  DaqRunManifestDto GetCurrentRun() override {
    DaqRunManifestDto out{};
    const auto r = DoHttpRequest(base_url_, "GET", "/api/v1/daq/runs/current", "", {}, connect_ms_, read_ms_);
    if (!r.error.empty() || r.status_code < 200 || r.status_code >= 300) {
      out.error = !r.error.empty() ? r.error : ("HTTP " + std::to_string(r.status_code) + ": " + r.body);
      return out;
    }
    try {
      const Json j = Json::parse(r.body);
      out.ok = true;
      out.run_id = j.value("run_id", std::string{});
      out.run_dir = j.value("run_dir", std::string{});
      if (j.contains("provenance") && j["provenance"].is_object()) {
        out.campaign_id = j["provenance"].value("campaign_id", std::string{});
        out.run_type = j["provenance"].value("run_type", std::string{});
      }
      out.raw_json = r.body;
    } catch (const std::exception& e) {
      out.ok = false;
      out.error = e.what();
    }
    return out;
  }

  DaqLeaseDto AcquireLease(const std::string& owner,
                           double ttl_seconds,
                           const std::string& existing_lease_id) override {
    Json payload = {
        {"action", "acquire"},
        {"owner", owner},
        {"ttl_seconds", ttl_seconds},
    };
    if (!existing_lease_id.empty()) {
      payload["lease_id"] = existing_lease_id;
    }
    return PostLease(payload, existing_lease_id);
  }

  DaqLeaseDto RenewLease(const std::string& lease_id, double ttl_seconds) override {
    const Json payload = {
        {"action", "renew"},
        {"lease_id", lease_id},
        {"ttl_seconds", ttl_seconds},
    };
    return PostLease(payload, lease_id);
  }

  DaqLeaseDto ReleaseLease(const std::string& lease_id) override {
    const Json payload = {
        {"action", "release"},
        {"lease_id", lease_id},
    };
    return PostLease(payload, lease_id);
  }

  DaqCommandResultDto Connect(const std::string& lease_id) override {
    return PostCommand("/api/v1/daq/commands/connect", Json::object(), lease_id);
  }

  DaqCommandResultDto Configure(const DaqConfigureParams& params,
                                const std::string& lease_id) override {
    Json p = {
        {"work_mode", params.work_mode},
        {"fired_strips", params.fired_strips},
        {"trigger_layers", params.trigger_layers},
    };
    if (!params.threshold_file.empty()) {
      p["threshold_file"] = params.threshold_file;
    }
    if (!params.campaign_id.empty()) {
      p["campaign_id"] = params.campaign_id;
    }
    if (!params.run_type.empty()) {
      p["run_type"] = params.run_type;
    }
    if (!params.trigger_threshold_config_sha256.empty()) {
      p["trigger_threshold_config_sha256"] = params.trigger_threshold_config_sha256;
    }
    return PostCommand("/api/v1/daq/commands/configure", p, lease_id);
  }

  DaqCommandResultDto Start(const std::string& lease_id) override {
    return PostCommand("/api/v1/daq/commands/start", Json::object(), lease_id);
  }

  DaqCommandResultDto Stop(const std::string& lease_id) override {
    return PostCommand("/api/v1/daq/commands/stop", Json::object(), lease_id);
  }

  DaqCommandResultDto Abort(const std::string& lease_id) override {
    return PostCommand("/api/v1/daq/commands/abort", Json::object(), lease_id);
  }

  DaqCommandResultDto Reset(const std::string& lease_id) override {
    return PostCommand("/api/v1/daq/commands/reset", Json::object(), lease_id);
  }

 private:
  DaqLeaseDto PostLease(const Json& payload, const std::string& lease_id) {
    DaqLeaseDto out{};
    std::map<std::string, std::string> hdrs;
    if (!lease_id.empty()) {
      hdrs["X-Muon-Lease-Id"] = lease_id;
    }
    const auto r = DoHttpRequest(
        base_url_, "POST", "/api/v1/daq/lease", payload.dump(), hdrs, connect_ms_, read_ms_);
    if (!r.error.empty()) {
      out.error = r.error;
      return out;
    }
    if (r.status_code == 423) {
      out.locked_by_other = true;
      out.error = r.body;
      return out;
    }
    if (r.status_code < 200 || r.status_code >= 300) {
      out.error = "HTTP " + std::to_string(r.status_code) + ": " + r.body;
      return out;
    }
    try {
      const Json j = Json::parse(r.body);
      out.ok = true;
      out.active = j.value("active", false);
      out.owner = j.value("owner", std::string{});
      out.lease_id = j.value("lease_id", std::string{});
      out.remaining_seconds = j.value("remaining_seconds", 0.0);
    } catch (const std::exception& e) {
      out.ok = false;
      out.error = e.what();
    }
    return out;
  }

  DaqCommandResultDto PostCommand(const std::string& path,
                                  const Json& parameters,
                                  const std::string& lease_id) {
    DaqCommandResultDto out{};
    Json req = {{"request_id", "inst-req-" + std::to_string(++req_seq_)}};
    if (!parameters.empty()) {
      req["parameters"] = parameters;
    }
    std::map<std::string, std::string> hdrs;
    if (!lease_id.empty()) {
      hdrs["X-Muon-Lease-Id"] = lease_id;
    }
    const auto r = DoHttpRequest(base_url_, "POST", path, req.dump(), hdrs, connect_ms_, read_ms_);
    out.status_code = r.status_code;
    if (!r.error.empty()) {
      out.error = r.error;
      return out;
    }
    if (r.status_code == 423) {
      out.lease_locked = true;
      out.error = r.body;
      return out;
    }
    if (r.status_code < 200 || r.status_code >= 300) {
      out.error = "HTTP " + std::to_string(r.status_code) + ": " + r.body;
      return out;
    }
    try {
      const Json j = Json::parse(r.body);
      out.ok = j.value("accepted", true);
      out.previous_state = j.value("previous_state", std::string{});
      out.state = j.value("state", std::string{});
    } catch (const std::exception& e) {
      out.ok = false;
      out.error = e.what();
    }
    return out;
  }

  std::string base_url_;
  int connect_ms_;
  int read_ms_;
  std::uint64_t req_seq_{0};
};

class HttpDqmServiceClient final : public IDqmServiceClient {
 public:
  HttpDqmServiceClient(std::string base_url, int connect_ms, int read_ms)
      : base_url_(std::move(base_url)), connect_ms_(connect_ms), read_ms_(read_ms) {}

  DqmStatusDto GetStatus() override {
    DqmStatusDto out{};
    const auto r = DoHttpRequest(base_url_, "GET", "/api/v1/dqm/status", "", {}, connect_ms_, read_ms_);
    if (!r.error.empty() || r.status_code < 200 || r.status_code >= 300) {
      out.error = !r.error.empty() ? r.error : ("HTTP " + std::to_string(r.status_code) + ": " + r.body);
      return out;
    }
    try {
      const Json j = Json::parse(r.body);
      out.ok = true;
      out.health = j.value("health", std::string{"ok"});
      const std::string reg = j.value("regime", std::string{"QUIET"});
      out.regime = (reg == "EXCAVATING") ? AcousticRegime::kExcavating : AcousticRegime::kQuiet;
      out.regime_source = j.value("regime_source", std::string{"self"});
      if (j.contains("daq") && j["daq"].is_object()) {
        const auto& d = j["daq"];
        out.frames = d.value("frames", std::uint64_t{0});
        out.valid_frames = d.value("valid_frames", std::uint64_t{0});
        out.crc_errors = d.value("crc_errors", std::uint64_t{0});
        out.dropped_chunks = d.value("dropped_chunks", std::uint64_t{0});
      }
      if (j.contains("event") && j["event"].is_object()) {
        const auto& e = j["event"];
        out.triggers = e.value("triggers", std::uint64_t{0});
        out.trigger_rate_1s_hz = e.value("trigger_rate_1s_hz", 0.0);
        out.trigger_rate_10s_hz = e.value("trigger_rate_10s_hz", 0.0);
        out.coherent_burst_count = e.value("coherent_burst_count", std::uint64_t{0});
      }
      if (j.contains("hot_strips") && j["hot_strips"].is_array()) {
        for (const auto& item : j["hot_strips"]) {
          DqmHotStripDto hs{};
          hs.adm = static_cast<std::uint8_t>(item.value("adm", 0));
          hs.chip = static_cast<std::uint8_t>(item.value("chip", 0));
          hs.ch = static_cast<std::uint8_t>(item.value("ch", 0));
          hs.layer = item.value("layer", -1);
          const std::string ax = item.value("axis", std::string{"?"});
          hs.axis = ax.empty() ? '?' : ax[0];
          hs.strip = item.value("strip", -1);
          hs.occupancy = item.value("occupancy", 0.0);
          hs.hold_seconds = item.value("hold_seconds", 0.0);
          out.hot_strips.push_back(hs);
        }
      }
    } catch (const std::exception& e) {
      out.ok = false;
      out.error = e.what();
    }
    return out;
  }

 private:
  std::string base_url_;
  int connect_ms_;
  int read_ms_;
};

bool RunSubprocessCaptureStdout(const std::vector<std::string>& args,
                                int& exit_code_out,
                                std::string& stdout_out,
                                std::string& error_out) {
  int pipefd[2];
  if (::pipe(pipefd) != 0) {
    error_out = "pipe() failed";
    return false;
  }

  const pid_t pid = ::fork();
  if (pid < 0) {
    ::close(pipefd[0]);
    ::close(pipefd[1]);
    error_out = "fork() failed";
    return false;
  }
  if (pid == 0) {
    ::close(pipefd[0]);
    ::dup2(pipefd[1], STDOUT_FILENO);
    ::close(pipefd[1]);
    std::vector<char*> argv;
    argv.reserve(args.size() + 1U);
    for (const auto& a : args) {
      argv.push_back(const_cast<char*>(a.c_str()));
    }
    argv.push_back(nullptr);
    ::execvp(argv[0], argv.data());
    _exit(127);
  }

  ::close(pipefd[1]);
  stdout_out.clear();
  char buf[4096];
  ssize_t n = 0;
  while ((n = ::read(pipefd[0], buf, sizeof(buf))) > 0) {
    stdout_out.append(buf, static_cast<std::size_t>(n));
  }
  ::close(pipefd[0]);

  int status = 0;
  while (::waitpid(pid, &status, 0) < 0 && errno == EINTR) {}
  if (WIFEXITED(status)) {
    exit_code_out = WEXITSTATUS(status);
  } else {
    exit_code_out = -1;
  }
  return true;
}

void ComputeCsvMedianMeanSigma(const std::string& csv_path, double& med_mean, double& med_sigma) {
  std::ifstream ifs(csv_path);
  if (!ifs.is_open()) return;
  std::string line;
  std::getline(ifs, line);  // header
  std::vector<double> means;
  std::vector<double> sigmas;
  while (std::getline(ifs, line)) {
    if (line.empty() || line[0] == '#') continue;
    std::istringstream ss(line);
    std::string tok;
    int col = 0;
    double m = 0.0;
    double s = 0.0;
    std::string flag;
    while (std::getline(ss, tok, ',')) {
      if (col == 3) {
        try { m = std::stod(tok); } catch (...) {}
      } else if (col == 4) {
        try { s = std::stod(tok); } catch (...) {}
      } else if (col == 11) {
        flag = tok;
      }
      ++col;
    }
    if (col >= 6 && flag != "UNCONNECTED" && s > 0.0) {
      means.push_back(m);
      sigmas.push_back(s);
    }
  }
  if (!means.empty()) {
    std::nth_element(means.begin(), means.begin() + means.size() / 2U, means.end());
    med_mean = means[means.size() / 2U];
  }
  if (!sigmas.empty()) {
    std::nth_element(sigmas.begin(), sigmas.begin() + sigmas.size() / 2U, sigmas.end());
    med_sigma = sigmas[sigmas.size() / 2U];
  }
}

class SubprocessCalibrationRunner final : public ICalibrationRunner {
 public:
  explicit SubprocessCalibrationRunner(std::string calib_bin)
      : calib_bin_(std::move(calib_bin)) {}

  BaselineExtractResult ExtractBaseline(const BaselineExtractRequest& req) override {
    BaselineExtractResult res{};
    std::vector<std::string> args = {
        calib_bin_,
        "extract",
        "--input",
        req.input_path,
        "--out-csv",
        req.out_csv,
        "--regime",
        std::string(CampaignStateMachine::ToString(req.regime)),
    };
    if (!req.out_meta.empty()) {
      args.push_back("--out-meta");
      args.push_back(req.out_meta);
    }
    if (!req.channel_map_path.empty()) {
      args.push_back("--channel-map");
      args.push_back(req.channel_map_path);
    }
    if (!req.conditions_db_dir.empty()) {
      args.push_back("--conditions-db");
      args.push_back(req.conditions_db_dir);
    }
    if (!req.contracts_dir.empty()) {
      args.push_back("--contracts-dir");
      args.push_back(req.contracts_dir);
    }
    if (!req.campaign_id.empty()) {
      args.push_back("--campaign-id");
      args.push_back(req.campaign_id);
    }
    if (!req.snapshot_id.empty()) {
      args.push_back("--snapshot-id");
      args.push_back(req.snapshot_id);
    }

    int rc = -1;
    std::string out_json;
    if (!RunSubprocessCaptureStdout(args, rc, out_json, res.error)) {
      return res;
    }
    try {
      const Json j = Json::parse(out_json);
      if (rc != 0 || !j.value("ok", false)) {
        res.error = j.value("error", "muon_calib extract exited " + std::to_string(rc));
        return res;
      }
      res.ok = true;
      res.out_csv = j.value("out_csv", req.out_csv);
      res.out_meta = j.value("out_meta", req.out_meta);
      res.sha256 = j.value("payload_sha256", std::string{});
      res.frames_processed = j.value("decoded_frames", std::uint64_t{0});
      res.channels_fitted = j.value("channel_count", std::uint32_t{0});
      ComputeCsvMedianMeanSigma(res.out_csv, res.median_mean_adc, res.median_sigma_adc);
    } catch (const std::exception& e) {
      res.ok = false;
      res.error = std::string("failed to parse muon_calib extract output: ") + e.what() +
                  " (rc=" + std::to_string(rc) + ")";
    }
    return res;
  }

  BuildThresholdsResult BuildThresholds(const BuildThresholdsRequest& req) override {
    BuildThresholdsResult res{};
    std::vector<std::string> args = {
        calib_bin_,
        "build-thresholds",
        "--pedestal-csv",
        req.pedestal_csv,
        "--campaign-config",
        req.campaign_config_path,
        "--out-csv",
        req.out_csv,
    };
    if (!req.pedestal_meta.empty()) {
      args.push_back("--pedestal-meta");
      args.push_back(req.pedestal_meta);
    }
    if (!req.out_meta.empty()) {
      args.push_back("--out-meta");
      args.push_back(req.out_meta);
    }
    if (!req.daq_th_csv.empty()) {
      args.push_back("--daq-th-csv");
      args.push_back(req.daq_th_csv);
    }
    if (!req.channel_map_path.empty()) {
      args.push_back("--channel-map");
      args.push_back(req.channel_map_path);
    }
    if (!req.conditions_db_dir.empty()) {
      args.push_back("--conditions-db");
      args.push_back(req.conditions_db_dir);
    }
    if (!req.contracts_dir.empty()) {
      args.push_back("--contracts-dir");
      args.push_back(req.contracts_dir);
    }
    if (!req.snapshot_id.empty()) {
      args.push_back("--snapshot-id");
      args.push_back(req.snapshot_id);
    }
    if (!req.hot_mask_overlay.empty()) {
      std::ostringstream oss;
      for (std::size_t i = 0; i < req.hot_mask_overlay.size(); ++i) {
        if (i > 0U) oss << ',';
        oss << static_cast<int>(req.hot_mask_overlay[i].adm) << ':'
            << static_cast<int>(req.hot_mask_overlay[i].chip) << ':'
            << static_cast<int>(req.hot_mask_overlay[i].ch);
      }
      args.push_back("--hot-mask");
      args.push_back(oss.str());
    }

    int rc = -1;
    std::string out_json;
    if (!RunSubprocessCaptureStdout(args, rc, out_json, res.error)) {
      return res;
    }
    try {
      const Json j = Json::parse(out_json);
      res.plane_budget_ok = j.value("budget_passed", false);
      if (rc != 0 || !j.value("ok", false)) {
        res.error = j.value("error", "muon_calib build-thresholds rejected (budget_passed=" +
                                         std::string(res.plane_budget_ok ? "true" : "false") + ")");
        return res;
      }
      res.ok = true;
      res.out_csv = j.value("out_csv", req.out_csv);
      res.out_meta = j.value("out_meta", req.out_meta);
      res.daq_th_csv = j.value("daq_th_csv", req.daq_th_csv);
      res.sha256 = j.value("payload_sha256", std::string{});
      res.masked_total = j.value("masked_total_count", std::uint32_t{0});
      res.masked_unconnected = j.value("masked_unconnected_count", std::uint32_t{0});
      res.masked_emi = j.value("masked_noisy_count", std::uint32_t{0});
      res.masked_manual = j.value("masked_hot_overlay_count", std::uint32_t{0});
    } catch (const std::exception& e) {
      res.ok = false;
      res.error = std::string("failed to parse muon_calib build-thresholds output: ") + e.what() +
                  " (rc=" + std::to_string(rc) + ")";
    }
    return res;
  }

 private:
  std::string calib_bin_;
};

}  // namespace

std::unique_ptr<IDaqServiceClient> MakeHttpDaqServiceClient(std::string base_url,
                                                            int connect_timeout_ms,
                                                            int read_timeout_ms) {
  return std::make_unique<HttpDaqServiceClient>(
      std::move(base_url), connect_timeout_ms, read_timeout_ms);
}

std::unique_ptr<IDqmServiceClient> MakeHttpDqmServiceClient(std::string base_url,
                                                            int connect_timeout_ms,
                                                            int read_timeout_ms) {
  return std::make_unique<HttpDqmServiceClient>(
      std::move(base_url), connect_timeout_ms, read_timeout_ms);
}

std::unique_ptr<ICalibrationRunner> MakeSubprocessCalibrationRunner(std::string calib_binary_path) {
  return std::make_unique<SubprocessCalibrationRunner>(std::move(calib_binary_path));
}

}  // namespace muon::instrument
