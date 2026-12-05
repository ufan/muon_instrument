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
#include <cmath>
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
        out.threshold_epoch_id = j["provenance"].value("threshold_epoch_id", std::uint64_t{0});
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
    if (params.threshold_epoch_id > 0U) {
      p["threshold_epoch_id"] = params.threshold_epoch_id;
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
      out.muon_intrinsic_noise_level =
          j.value("muon_intrinsic_noise_level",
                  out.regime == AcousticRegime::kExcavating ? std::string{"elevated_coherent"}
                                                            : std::string{"quiet"});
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
    if (req.valid_from_utc_ns > 0) {
      args.push_back("--valid-from-utc-ns");
      args.push_back(std::to_string(req.valid_from_utc_ns));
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
      res.pedestal_iov_published = j.contains("pedestal_iov");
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

std::int64_t ReadObservedUtcNs(const Json& j) {
  if (j.contains("observed_at") && j["observed_at"].is_object()) {
    return j["observed_at"].value("utc_ns", std::int64_t{0});
  }
  return j.value("observed_utc_ns", std::int64_t{0});
}

DomainSafetyActionDto PostDomainSimple(const std::string& base_url,
                                       const std::string& path,
                                       const Json& payload,
                                       int connect_ms,
                                       int read_ms) {
  DomainSafetyActionDto out{};
  const auto r = DoHttpRequest(base_url, "POST", path, payload.dump(), {}, connect_ms, read_ms);
  out.status_code = r.status_code;
  if (!r.error.empty() || r.status_code < 200 || r.status_code >= 300) {
    out.error = !r.error.empty() ? r.error
                                 : ("HTTP " + std::to_string(r.status_code) + ": " + r.body);
    return out;
  }
  out.ok = true;
  return out;
}

ContextNoiseLevel ParseNoiseLevel(const std::string& s) {
  if (s == "extreme") return ContextNoiseLevel::kExtreme;
  if (s == "elevated_coherent") return ContextNoiseLevel::kElevatedCoherent;
  return ContextNoiseLevel::kQuiet;
}

ContextMotionState ParseMotionState(const std::string& s) {
  if (s == "moving") return ContextMotionState::kMoving;
  return ContextMotionState::kStationary;
}

class HttpContextServiceClient final : public IContextServiceClient {
 public:
  HttpContextServiceClient(std::string base_url, int connect_ms, int read_ms)
      : base_url_(std::move(base_url)), connect_ms_(connect_ms), read_ms_(read_ms) {}

  ContextStateDto GetContextState() override {
    ContextStateDto out{};
    const auto r =
        DoHttpRequest(base_url_, "GET", "/api/v1/regime/status", "", {}, connect_ms_, read_ms_);
    if (!r.error.empty() || r.status_code < 200 || r.status_code >= 300) {
      out.error = !r.error.empty() ? r.error
                                   : ("HTTP " + std::to_string(r.status_code) + ": " + r.body);
      return out;
    }
    try {
      const Json root = Json::parse(r.body);
      const Json& s = (root.contains("state") && root["state"].is_object()) ? root["state"] : root;
      out.ok = true;
      out.observed_utc_ns = ReadObservedUtcNs(s);
      out.noise_level = ParseNoiseLevel(s.value("noise_level", std::string{"quiet"}));
      out.motion_state = ParseMotionState(s.value("motion_state", std::string{"stationary"}));
      out.regime_label = s.value("regime_label", std::string{"quiet"});
      out.confidence = s.value("confidence", 1.0);
      out.origin_tier = s.value("origin_tier", std::string{"muon_intrinsic"});
      out.disagreement_active = s.value("disagreement_active", false);
      if (s.contains("ring_no") && s["ring_no"].is_number_integer()) {
        out.has_ring_no = true;
        out.ring_no = s["ring_no"].get<std::int64_t>();
      }
      if (s.contains("chainage_m") && s["chainage_m"].is_number()) {
        out.has_chainage_m = true;
        out.chainage_m = s["chainage_m"].get<double>();
      }
    } catch (const std::exception& e) {
      out.ok = false;
      out.error = e.what();
    }
    return out;
  }

  ContextBackfillBatchDto PollBackfill(std::uint64_t since_cursor) override {
    ContextBackfillBatchDto out{};
    const std::string path = "/api/v1/regime/backfill?since_id=" + std::to_string(since_cursor);
    const auto r = DoHttpRequest(base_url_, "GET", path, "", {}, connect_ms_, read_ms_);
    if (!r.error.empty() || r.status_code < 200 || r.status_code >= 300) {
      out.error = !r.error.empty() ? r.error
                                   : ("HTTP " + std::to_string(r.status_code) + ": " + r.body);
      return out;
    }
    try {
      const Json j = Json::parse(r.body);
      out.ok = true;
      out.next_cursor = j.value("next_id", since_cursor);
      if (j.contains("context_intervals") && j["context_intervals"].is_array()) {
        for (const auto& item : j["context_intervals"]) {
          ContextIntervalBridgeRecord rec{};
          rec.campaign_id = item.value("campaign_id", std::string{"default"});
          rec.revision = item.value("revision", 2);
          rec.noise_level = item.value("noise_level", std::string{"quiet"});
          rec.motion_state = item.value("motion_state", std::string{"stationary"});
          rec.regime_label = item.value("regime_label", std::string{"quiet"});
          rec.confidence = item.value("confidence", 1.0);
          rec.origin_tier = item.value("origin_tier", std::string{"official_log"});
          rec.start_utc_ns = item.value("start_utc_ns", std::int64_t{0});
          rec.end_utc_ns = item.value("end_utc_ns", std::int64_t{0});
          out.context_intervals.push_back(std::move(rec));
        }
      }
      if (j.contains("tbm_ring_intervals") && j["tbm_ring_intervals"].is_array()) {
        for (const auto& item : j["tbm_ring_intervals"]) {
          RingPositionInput rp{};
          rp.valid = true;
          rp.ring_no = item.value("ring_no", std::int64_t{0});
          if (item.contains("chainage_m") && item["chainage_m"].is_number()) {
            rp.has_chainage_m = true;
            rp.chainage_m = item["chainage_m"].get<double>();
          }
          rp.position_source = "tbm_ring_log";
          rp.revision = item.value("revision", 2);
          rp.valid_from_utc_ns = item.value("start_utc_ns", std::int64_t{0});
          rp.valid_to_utc_ns = item.value("end_utc_ns", std::int64_t{0});
          out.ring_intervals.push_back(std::move(rp));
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

class HttpLvDomainClient final : public ILvDomainClient {
 public:
  HttpLvDomainClient(std::string base_url, int connect_ms, int read_ms)
      : base_url_(std::move(base_url)), connect_ms_(connect_ms), read_ms_(read_ms) {}

  LvStatusDto GetStatus() override {
    LvStatusDto out{};
    const auto r =
        DoHttpRequest(base_url_, "GET", "/api/v1/domain/status", "", {}, connect_ms_, read_ms_);
    if (!r.error.empty() || r.status_code < 200 || r.status_code >= 300) {
      out.error = !r.error.empty() ? r.error : ("HTTP " + std::to_string(r.status_code));
      return out;
    }
    try {
      const Json j = Json::parse(r.body);
      out.ok = true;
      out.health = j.value("health", std::string{"ok"});
      out.observed_utc_ns = ReadObservedUtcNs(j);
      if (j.contains("rails") && j["rails"].is_array()) {
        for (const auto& rl : j["rails"]) {
          LvRailDto d{};
          d.rail_id = rl.value("rail_id", std::string{});
          d.protected_on = rl.value("protected_on", false);
          d.enabled = rl.value("enabled", false);
          d.voltage_v = rl.value("voltage_v", 0.0);
          d.current_a = rl.value("current_a", 0.0);
          out.rails.push_back(std::move(d));
        }
      }
    } catch (const std::exception& e) {
      out.ok = false;
      out.error = e.what();
    }
    return out;
  }

  DomainSafetyActionDto SafeStandby(const std::string& reason) override {
    return PostDomainSimple(base_url_, "/api/v1/domain/safe_standby", Json{{"reason", reason}},
                            connect_ms_, read_ms_);
  }
  DomainSafetyActionDto Abort(const std::string& reason) override {
    return PostDomainSimple(base_url_, "/api/v1/domain/abort", Json{{"reason", reason}},
                            connect_ms_, read_ms_);
  }
  DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t ttl_seconds,
                                             const std::string& reason) override {
    return PostDomainSimple(base_url_, "/api/v1/domain/bypass",
                            Json{{"ttl_seconds", ttl_seconds}, {"reason", reason}}, connect_ms_,
                            read_ms_);
  }

 private:
  std::string base_url_;
  int connect_ms_;
  int read_ms_;
};

class HttpHvDomainClient final : public IHvDomainClient {
 public:
  HttpHvDomainClient(std::string base_url, int connect_ms, int read_ms)
      : base_url_(std::move(base_url)), connect_ms_(connect_ms), read_ms_(read_ms) {}

  HvStatusDto GetStatus() override {
    HvStatusDto out{};
    const auto r =
        DoHttpRequest(base_url_, "GET", "/api/v1/domain/status", "", {}, connect_ms_, read_ms_);
    if (!r.error.empty() || r.status_code < 200 || r.status_code >= 300) {
      out.error = !r.error.empty() ? r.error : ("HTTP " + std::to_string(r.status_code));
      return out;
    }
    try {
      const Json j = Json::parse(r.body);
      out.ok = true;
      out.health = j.value("health", std::string{"ok"});
      out.observed_utc_ns = ReadObservedUtcNs(j);
      out.local_env_interlocked = j.value("local_env_interlocked", false);
      out.local_env_interlock_reason = j.value("local_env_interlock_reason", std::string{});
      if (j.contains("channels") && j["channels"].is_array()) {
        for (const auto& ch : j["channels"]) {
          HvChannelDto d{};
          d.channel_id = ch.value("channel_id", std::string{});
          d.role = ch.value("role", std::string{"mesh"});
          d.state = ch.value("state", std::string{"off"});
          d.setpoint_v = ch.value("setpoint_v", 0.0);
          d.voltage_v = ch.value("voltage_v", 0.0);
          d.current_na = ch.value("current_na", 0.0);
          d.tripped = ch.value("tripped", false);
          out.channels.push_back(std::move(d));
        }
      }
    } catch (const std::exception& e) {
      out.ok = false;
      out.error = e.what();
    }
    return out;
  }

  DomainSafetyActionDto SafeStandby(const std::string& reason) override {
    return PostDomainSimple(base_url_, "/api/v1/domain/safe_standby", Json{{"reason", reason}},
                            connect_ms_, read_ms_);
  }
  DomainSafetyActionDto Abort(const std::string& reason) override {
    return PostDomainSimple(base_url_, "/api/v1/domain/abort", Json{{"reason", reason}},
                            connect_ms_, read_ms_);
  }
  DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t ttl_seconds,
                                             const std::string& reason) override {
    return PostDomainSimple(base_url_, "/api/v1/domain/bypass",
                            Json{{"ttl_seconds", ttl_seconds}, {"reason", reason}}, connect_ms_,
                            read_ms_);
  }

 private:
  std::string base_url_;
  int connect_ms_;
  int read_ms_;
};

class HttpGasDomainClient final : public IGasDomainClient {
 public:
  HttpGasDomainClient(std::string base_url, int connect_ms, int read_ms)
      : base_url_(std::move(base_url)), connect_ms_(connect_ms), read_ms_(read_ms) {}

  GasStatusDto GetStatus() override {
    GasStatusDto out{};
    const auto r =
        DoHttpRequest(base_url_, "GET", "/api/v1/domain/status", "", {}, connect_ms_, read_ms_);
    if (!r.error.empty() || r.status_code < 200 || r.status_code >= 300) {
      out.error = !r.error.empty() ? r.error : ("HTTP " + std::to_string(r.status_code));
      return out;
    }
    try {
      const Json j = Json::parse(r.body);
      out.ok = true;
      out.health = j.value("health", std::string{"ok"});
      out.observed_utc_ns = ReadObservedUtcNs(j);
      out.mode = j.value("mode", std::string{"closed"});
      out.flow_in_sccm = j.value("flow_in_sccm", 0.0);
      out.flow_set_sccm = j.value("flow_set_sccm", 0.0);
      out.flow_out_sccm = j.value("flow_out_sccm", 0.0);
      out.box_pressure_kpa = j.value("box_pressure_kpa", 0.0);
      out.mfc_open = j.value("mfc_open", false);
      out.outlet_valve_open = j.value("outlet_valve_open", false);
      out.pressure_protection_state =
          j.value("pressure_protection_state", std::string{"normal"});
    } catch (const std::exception& e) {
      out.ok = false;
      out.error = e.what();
    }
    return out;
  }

  DomainSafetyActionDto SafeStandby(const std::string& reason) override {
    return PostDomainSimple(base_url_, "/api/v1/domain/safe_standby", Json{{"reason", reason}},
                            connect_ms_, read_ms_);
  }
  DomainSafetyActionDto Abort(const std::string& reason) override {
    return PostDomainSimple(base_url_, "/api/v1/domain/abort", Json{{"reason", reason}},
                            connect_ms_, read_ms_);
  }
  DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t ttl_seconds,
                                             const std::string& reason) override {
    return PostDomainSimple(base_url_, "/api/v1/domain/bypass",
                            Json{{"ttl_seconds", ttl_seconds}, {"reason", reason}}, connect_ms_,
                            read_ms_);
  }

 private:
  std::string base_url_;
  int connect_ms_;
  int read_ms_;
};

class HttpEnvDomainClient final : public IEnvDomainClient {
 public:
  HttpEnvDomainClient(std::string base_url, int connect_ms, int read_ms)
      : base_url_(std::move(base_url)), connect_ms_(connect_ms), read_ms_(read_ms) {}

  EnvStatusDto GetStatus() override {
    EnvStatusDto out{};
    const auto r =
        DoHttpRequest(base_url_, "GET", "/api/v1/domain/status", "", {}, connect_ms_, read_ms_);
    if (!r.error.empty() || r.status_code < 200 || r.status_code >= 300) {
      out.error = !r.error.empty() ? r.error : ("HTTP " + std::to_string(r.status_code));
      return out;
    }
    try {
      const Json j = Json::parse(r.body);
      out.ok = true;
      out.health = j.value("health", std::string{"ok"});
      out.observed_utc_ns = ReadObservedUtcNs(j);
      out.zone = j.value("zone", std::string{"internal"});
      out.temperature_c = j.value("temperature_c", 25.0);
      out.humidity_rh = j.value("humidity_rh", 40.0);
      out.dewpoint_c = j.value("dewpoint_c", 10.0);
      if (j.contains("pressure_kpa") && j["pressure_kpa"].is_number()) {
        out.has_pressure_kpa = true;
        out.pressure_kpa = j["pressure_kpa"].get<double>();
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

class HttpVibrationDomainClient final : public IVibrationDomainClient {
 public:
  HttpVibrationDomainClient(std::string base_url, int connect_ms, int read_ms)
      : base_url_(std::move(base_url)), connect_ms_(connect_ms), read_ms_(read_ms) {}

  VibrationStatusDto GetStatus() override {
    VibrationStatusDto out{};
    const auto r =
        DoHttpRequest(base_url_, "GET", "/api/v1/domain/status", "", {}, connect_ms_, read_ms_);
    if (!r.error.empty() || r.status_code < 200 || r.status_code >= 300) {
      out.error = !r.error.empty() ? r.error : ("HTTP " + std::to_string(r.status_code));
      return out;
    }
    try {
      const Json j = Json::parse(r.body);
      out.ok = true;
      out.health = j.value("health", std::string{"ok"});
      const Json& s = (j.contains("sample") && j["sample"].is_object()) ? j["sample"] : j;
      out.observed_utc_ns = ReadObservedUtcNs(s);
      out.zone = s.value("zone", std::string{"internal"});
      out.shock_detected = s.value("shock_detected", false);
      out.peak_g = s.value("peak_g", 0.0);
      if (s.contains("vel_norm_mm_s") && s["vel_norm_mm_s"].is_number()) {
        out.vel_norm_mm_s = s["vel_norm_mm_s"].get<double>();
      } else if (s.contains("vel_mm_s") && s["vel_mm_s"].is_object()) {
        const double vx = s["vel_mm_s"].value("x", 0.0);
        const double vy = s["vel_mm_s"].value("y", 0.0);
        const double vz = s["vel_mm_s"].value("z", 0.0);
        out.vel_norm_mm_s = std::sqrt(vx * vx + vy * vy + vz * vz);
      }
      if (s.contains("dom_freq_hz") && s["dom_freq_hz"].is_object()) {
        out.dom_freq_z_hz = s["dom_freq_hz"].value("z", 0.0);
      }
    } catch (const std::exception& e) {
      out.ok = false;
      out.error = e.what();
    }
    return out;
  }

  DomainSafetyActionDto AckShock(const std::string& reason) override {
    return PostDomainSimple(base_url_, "/api/v1/domain/command",
                            Json{{"action", "ack_shock"}, {"reason", reason}}, connect_ms_,
                            read_ms_);
  }

 private:
  std::string base_url_;
  int connect_ms_;
  int read_ms_;
};

class HttpPoseDomainClient final : public IPoseDomainClient {
 public:
  HttpPoseDomainClient(std::string base_url, int connect_ms, int read_ms)
      : base_url_(std::move(base_url)), connect_ms_(connect_ms), read_ms_(read_ms) {}

  PoseStatusDto GetStatus() override {
    PoseStatusDto out{};
    const auto r =
        DoHttpRequest(base_url_, "GET", "/api/v1/domain/status", "", {}, connect_ms_, read_ms_);
    if (!r.error.empty() || r.status_code < 200 || r.status_code >= 300) {
      out.error = !r.error.empty() ? r.error : ("HTTP " + std::to_string(r.status_code));
      return out;
    }
    try {
      const Json j = Json::parse(r.body);
      out.ok = true;
      out.health = j.value("health", std::string{"ok"});
      const Json& a = (j.contains("attitude") && j["attitude"].is_object()) ? j["attitude"] : j;
      out.observed_utc_ns = ReadObservedUtcNs(a);
      out.roll_deg = a.value("roll_deg", 0.0);
      out.pitch_deg = a.value("pitch_deg", 0.0);
      out.yaw_deg = a.value("yaw_deg", 0.0);
      out.tare_locked = a.value("tare_locked", true);
      out.tilt_shifted = a.value("tilt_shifted", false);
    } catch (const std::exception& e) {
      out.ok = false;
      out.error = e.what();
    }
    return out;
  }

  DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t ttl_seconds,
                                             const std::string& reason) override {
    return PostDomainSimple(base_url_, "/api/v1/domain/bypass",
                            Json{{"ttl_seconds", ttl_seconds}, {"reason", reason}}, connect_ms_,
                            read_ms_);
  }

 private:
  std::string base_url_;
  int connect_ms_;
  int read_ms_;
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

std::unique_ptr<IContextServiceClient> MakeHttpContextServiceClient(std::string base_url,
                                                                    int connect_timeout_ms,
                                                                    int read_timeout_ms) {
  return std::make_unique<HttpContextServiceClient>(
      std::move(base_url), connect_timeout_ms, read_timeout_ms);
}

std::unique_ptr<ILvDomainClient> MakeHttpLvDomainClient(std::string base_url,
                                                        int connect_timeout_ms,
                                                        int read_timeout_ms) {
  return std::make_unique<HttpLvDomainClient>(
      std::move(base_url), connect_timeout_ms, read_timeout_ms);
}

std::unique_ptr<IHvDomainClient> MakeHttpHvDomainClient(std::string base_url,
                                                        int connect_timeout_ms,
                                                        int read_timeout_ms) {
  return std::make_unique<HttpHvDomainClient>(
      std::move(base_url), connect_timeout_ms, read_timeout_ms);
}

std::unique_ptr<IGasDomainClient> MakeHttpGasDomainClient(std::string base_url,
                                                          int connect_timeout_ms,
                                                          int read_timeout_ms) {
  return std::make_unique<HttpGasDomainClient>(
      std::move(base_url), connect_timeout_ms, read_timeout_ms);
}

std::unique_ptr<IEnvDomainClient> MakeHttpEnvDomainClient(std::string base_url,
                                                          int connect_timeout_ms,
                                                          int read_timeout_ms) {
  return std::make_unique<HttpEnvDomainClient>(
      std::move(base_url), connect_timeout_ms, read_timeout_ms);
}

std::unique_ptr<IVibrationDomainClient> MakeHttpVibrationDomainClient(std::string base_url,
                                                                      int connect_timeout_ms,
                                                                      int read_timeout_ms) {
  return std::make_unique<HttpVibrationDomainClient>(
      std::move(base_url), connect_timeout_ms, read_timeout_ms);
}

std::unique_ptr<IPoseDomainClient> MakeHttpPoseDomainClient(std::string base_url,
                                                            int connect_timeout_ms,
                                                            int read_timeout_ms) {
  return std::make_unique<HttpPoseDomainClient>(
      std::move(base_url), connect_timeout_ms, read_timeout_ms);
}

std::unique_ptr<ICalibrationRunner> MakeSubprocessCalibrationRunner(std::string calib_binary_path) {
  return std::make_unique<SubprocessCalibrationRunner>(std::move(calib_binary_path));
}

}  // namespace muon::instrument
