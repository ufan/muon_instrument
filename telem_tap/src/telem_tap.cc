#include "muon/telem_tap/telem_tap.hh"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>
#include <zmq.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <iomanip>
#include <sstream>
#include <utility>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::telem_tap {

namespace {

using Json = nlohmann::json;

std::string EscapeLpTagOrKey(const std::string& s) {
  std::string out;
  out.reserve(s.size());
  for (char c : s) {
    if (c == ',' || c == '=' || c == ' ') {
      out.push_back('\\');
      out.push_back(c);
    } else if (c == '\n' || c == '\r') {
      out.push_back('_');
    } else {
      out.push_back(c);
    }
  }
  return out.empty() ? std::string("unknown") : out;
}

std::string EscapeLpFieldString(const std::string& s) {
  std::string out;
  out.push_back('"');
  for (char c : s) {
    if (c == '"' || c == '\\') {
      out.push_back('\\');
      out.push_back(c);
    } else if (c == '\n') {
      out.append("\\n");
    } else if (c == '\r') {
      out.append("\\r");
    } else {
      out.push_back(c);
    }
  }
  out.push_back('"');
  return out;
}

bool TryReadPositiveUint64(const Json& obj, const char* key, std::uint64_t& out) {
  if (!obj.is_object() || !obj.contains(key)) return false;
  const auto& v = obj[key];
  if (!v.is_number_integer()) return false;
  const auto i = v.get<std::int64_t>();
  if (i <= 0) return false;
  out = static_cast<std::uint64_t>(i);
  return true;
}

bool ExtractSourceEventTimeUtcNs(const Json& root, std::uint64_t& utc_ns_out) {
  if (TryReadPositiveUint64(root, "event_time_utc_ns", utc_ns_out)) return true;
  if (TryReadPositiveUint64(root, "observed_utc_ns", utc_ns_out)) return true;
  if (root.contains("observed_at") &&
      TryReadPositiveUint64(root["observed_at"], "utc_ns", utc_ns_out)) {
    return true;
  }
  if (root.contains("state") && root["state"].is_object()) {
    const auto& st = root["state"];
    if (st.contains("observed_at") &&
        TryReadPositiveUint64(st["observed_at"], "utc_ns", utc_ns_out)) {
      return true;
    }
    if (TryReadPositiveUint64(st, "observed_utc_ns", utc_ns_out)) return true;
  }
  if (root.contains("sample") && root["sample"].is_object()) {
    const auto& smp = root["sample"];
    if (smp.contains("observed_at") &&
        TryReadPositiveUint64(smp["observed_at"], "utc_ns", utc_ns_out)) {
      return true;
    }
    if (TryReadPositiveUint64(smp, "observed_utc_ns", utc_ns_out)) return true;
  }
  if (root.contains("telemetry") && root["telemetry"].is_object()) {
    const auto& tel = root["telemetry"];
    if (tel.contains("observed_at") &&
        TryReadPositiveUint64(tel["observed_at"], "utc_ns", utc_ns_out)) {
      return true;
    }
  }
  return false;
}

void FlattenJsonObjectFields(const Json& obj,
                             const std::string& prefix,
                             int depth,
                             std::map<std::string, FieldValue>& fields_out) {
  if (!obj.is_object() || depth > 3) return;

  for (auto it = obj.begin(); it != obj.end(); ++it) {
    const std::string& k = it.key();
    // Skip timestamp/identity metadata objects already captured at envelope level.
    if (k == "observed_at" || k == "identity" || k == "service" || k == "boot_id") {
      continue;
    }
    const std::string full_key = prefix.empty() ? k : (prefix + "_" + k);
    const Json& v = it.value();

    if (v.is_boolean()) {
      fields_out[full_key] = v.get<bool>();
    } else if (v.is_number_integer()) {
      fields_out[full_key] = v.get<std::int64_t>();
    } else if (v.is_number_float()) {
      const double d = v.get<double>();
      if (std::isfinite(d)) {
        fields_out[full_key] = d;
      }
    } else if (v.is_string()) {
      // Preserve compact discrete status strings (health, noise_level, mode, lifecycle, etc.).
      const std::string s = v.get<std::string>();
      if (!s.empty() && s.size() <= 64U) {
        fields_out[full_key] = s;
      }
    } else if (v.is_object()) {
      FlattenJsonObjectFields(v, full_key, depth + 1, fields_out);
    }
  }
}

bool EnsureParentDirectory(const std::string& file_path, std::string& err) {
  const std::size_t slash = file_path.rfind('/');
  if (slash == std::string::npos || slash == 0U) return true;
  const std::string dir = file_path.substr(0, slash);
  std::string accum;
  for (std::size_t i = 0; i < dir.size(); ++i) {
    accum.push_back(dir[i]);
    if (dir[i] == '/' && accum.size() > 1U) {
      if (::mkdir(accum.c_str(), 0755) != 0 && errno != EEXIST) {
        err = "mkdir failed for " + accum + ": " + std::strerror(errno);
        return false;
      }
    }
  }
  if (::mkdir(dir.c_str(), 0755) != 0 && errno != EEXIST) {
    err = "mkdir failed for " + dir + ": " + std::strerror(errno);
    return false;
  }
  return true;
}

struct ParsedUrl {
  std::string host;
  std::uint16_t port{80};
  std::string base_path;
};

bool ParseHttpUrl(const std::string& url, ParsedUrl& out) {
  const std::string prefix = "http://";
  if (url.rfind(prefix, 0) != 0) return false;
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
      const int p = std::stoi(hostport.substr(colon + 1U));
      if (p <= 0 || p > 65535) return false;
      out.port = static_cast<std::uint16_t>(p);
    } catch (...) {
      return false;
    }
  } else {
    out.host = hostport;
    out.port = 80;
  }
  return !out.host.empty();
}

bool HttpGetBounded(const std::string& base_url,
                    const std::string& status_path,
                    int timeout_ms,
                    std::string& body_out) {
  ParsedUrl u{};
  if (!ParseHttpUrl(base_url, u)) return false;

  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  addrinfo* res = nullptr;
  const std::string port_str = std::to_string(u.port);
  if (::getaddrinfo(u.host.c_str(), port_str.c_str(), &hints, &res) != 0 || res == nullptr) {
    return false;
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
      pollfd pfd{fd, POLLOUT, 0};
      int so_err = 0;
      socklen_t slen = sizeof(so_err);
      if (::poll(&pfd, 1, timeout_ms) > 0 &&
          ::getsockopt(fd, SOL_SOCKET, SO_ERROR, &so_err, &slen) == 0 && so_err == 0) {
        ::fcntl(fd, F_SETFL, flags);
        break;
      }
    }
    ::close(fd);
    fd = -1;
  }
  ::freeaddrinfo(res);
  if (fd < 0) return false;

  const std::string req_path = u.base_path.empty() ? status_path : (u.base_path + status_path);
  std::ostringstream req;
  req << "GET " << req_path << " HTTP/1.1\r\n"
      << "Host: " << u.host << ":" << u.port << "\r\n"
      << "Connection: close\r\n\r\n";
  const std::string wire = req.str();

  std::size_t sent = 0;
  while (sent < wire.size()) {
    pollfd pfd{fd, POLLOUT, 0};
    if (::poll(&pfd, 1, timeout_ms) <= 0) {
      ::close(fd);
      return false;
    }
    const ssize_t n = ::send(fd, wire.data() + sent, wire.size() - sent, MSG_NOSIGNAL);
    if (n <= 0) {
      ::close(fd);
      return false;
    }
    sent += static_cast<std::size_t>(n);
  }

  std::string raw;
  char buf[4096];
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (true) {
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      ::close(fd);
      return false;
    }
    const int rem_ms = std::max(
        1, static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count()));
    pollfd pfd{fd, POLLIN, 0};
    if (::poll(&pfd, 1, rem_ms) <= 0) {
      ::close(fd);
      return false;
    }
    const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
    if (n < 0) {
      if (errno == EINTR) continue;
      ::close(fd);
      return false;
    }
    if (n == 0) break;
    raw.append(buf, static_cast<std::size_t>(n));
  }
  ::close(fd);

  const std::size_t sep = raw.find("\r\n\r\n");
  if (sep == std::string::npos) return false;
  std::istringstream hss(raw.substr(0, sep));
  std::string http_ver;
  int status = 0;
  hss >> http_ver >> status;
  if (status < 200 || status >= 300) return false;
  body_out = raw.substr(sep + 4U);
  return true;
}

}  // namespace

// ---------------------------------------------------------------------------
// Projection & Formatting Functions
// ---------------------------------------------------------------------------

bool ProjectDomainStatusJson(const std::string& station_id,
                             const std::string& domain,
                             const std::string& instance_id,
                             const std::string& raw_json,
                             std::uint64_t ingested_at_utc_ns,
                             TelemetryPoint& out,
                             std::string& error_out) {
  out = TelemetryPoint{};
  Json root;
  try {
    root = Json::parse(raw_json);
  } catch (const std::exception& e) {
    error_out = std::string("invalid telemetry JSON: ") + e.what();
    return false;
  }
  if (!root.is_object()) {
    error_out = "telemetry JSON root must be an object";
    return false;
  }

  out.measurement = "muon_" + domain;
  out.station_id = station_id.empty() ? "station-01" : station_id;
  out.domain = domain.empty() ? "unknown" : domain;
  out.instance_id = instance_id;

  if (out.instance_id.empty()) {
    if (root.contains("identity") && root["identity"].is_object()) {
      out.instance_id = root["identity"].value("instance_id", std::string{"default"});
    } else if (root.contains("service") && root["service"].is_object()) {
      out.instance_id = root["service"].value("instance_id", std::string{"default"});
    } else {
      out.instance_id = "default";
    }
  }

  const std::uint64_t fallback_ingested =
      ingested_at_utc_ns > 0ULL ? ingested_at_utc_ns : TelemTap::NowUtcNs();
  out.ingested_at_utc_ns = fallback_ingested;

  // Strictly preserve source event_time_utc_ns whenever present!
  std::uint64_t src_utc_ns = 0;
  if (ExtractSourceEventTimeUtcNs(root, src_utc_ns)) {
    out.event_time_utc_ns = src_utc_ns;
    out.has_source_event_time = true;
  } else {
    out.event_time_utc_ns = fallback_ingested;
    out.has_source_event_time = false;
  }

  if (root.contains("campaign_id") && root["campaign_id"].is_string()) {
    const std::string cid = root["campaign_id"].get<std::string>();
    if (!cid.empty()) {
      out.tags["campaign_id"] = cid;
    }
  }

  FlattenJsonObjectFields(root, "", 0, out.fields);
  if (out.fields.empty()) {
    out.fields["alive"] = std::int64_t{1};
  }
  return true;
}

std::string FormatInfluxLineProtocol(const TelemetryPoint& pt) {
  std::ostringstream oss;
  oss << EscapeLpTagOrKey(pt.measurement)
      << ",station=" << EscapeLpTagOrKey(pt.station_id)
      << ",domain=" << EscapeLpTagOrKey(pt.domain)
      << ",instance=" << EscapeLpTagOrKey(pt.instance_id);

  for (const auto& [tk, tv] : pt.tags) {
    if (!tk.empty() && !tv.empty()) {
      oss << ',' << EscapeLpTagOrKey(tk) << '=' << EscapeLpTagOrKey(tv);
    }
  }

  oss << ' ';
  bool first_field = true;
  if (pt.fields.empty()) {
    oss << "alive=1i";
  } else {
    for (const auto& [fk, fv] : pt.fields) {
      if (fk.empty()) continue;
      if (!first_field) oss << ',';
      first_field = false;
      oss << EscapeLpTagOrKey(fk) << '=';
      std::visit(
          [&oss](const auto& val) {
            using T = std::decay_t<decltype(val)>;
            if constexpr (std::is_same_v<T, std::int64_t>) {
              oss << val << 'i';
            } else if constexpr (std::is_same_v<T, double>) {
              if (std::isfinite(val)) {
                oss << std::setprecision(12) << val;
              } else {
                oss << "0.0";
              }
            } else if constexpr (std::is_same_v<T, bool>) {
              oss << (val ? "true" : "false");
            } else if constexpr (std::is_same_v<T, std::string>) {
              oss << EscapeLpFieldString(val);
            }
          },
          fv);
    }
  }

  oss << ' ' << pt.event_time_utc_ns;
  return oss.str();
}

std::string FormatJsonlRecord(const TelemetryPoint& pt) {
  Json tags_j = Json::object();
  for (const auto& [tk, tv] : pt.tags) {
    tags_j[tk] = tv;
  }

  Json fields_j = Json::object();
  for (const auto& [fk, fv] : pt.fields) {
    std::visit(
        [&fields_j, &fk](const auto& val) {
          using T = std::decay_t<decltype(val)>;
          if constexpr (std::is_same_v<T, double>) {
            if (std::isfinite(val)) {
              fields_j[fk] = val;
            }
          } else {
            fields_j[fk] = val;
          }
        },
        fv);
  }

  const Json rec = {
      {"measurement", pt.measurement},
      {"station", pt.station_id},
      {"domain", pt.domain},
      {"instance", pt.instance_id},
      {"event_time_utc_ns", pt.event_time_utc_ns},
      {"ingested_at_utc_ns", pt.ingested_at_utc_ns},
      {"time_source", pt.has_source_event_time ? "source_event_time" : "scrape_fallback"},
      {"tags", std::move(tags_j)},
      {"fields", std::move(fields_j)},
  };
  return rec.dump();
}

// ---------------------------------------------------------------------------
// TelemTap
// ---------------------------------------------------------------------------

std::uint64_t TelemTap::NowUtcNs() noexcept {
  timespec ts{};
  ::clock_gettime(CLOCK_REALTIME, &ts);
  if (ts.tv_sec < 0) return 0;
  return static_cast<std::uint64_t>(ts.tv_sec) * 1000000000ULL +
         static_cast<std::uint64_t>(ts.tv_nsec);
}

std::uint64_t TelemTap::NowMonoNs() noexcept {
  timespec ts{};
  ::clock_gettime(CLOCK_MONOTONIC, &ts);
  if (ts.tv_sec < 0) return 0;
  return static_cast<std::uint64_t>(ts.tv_sec) * 1000000000ULL +
         static_cast<std::uint64_t>(ts.tv_nsec);
}

TelemTap::TelemTap(TelemTapConfig config) : cfg_(std::move(config)) {
  if (!cfg_.instrumentd_url.empty()) {
    resolved_targets_.push_back(
        DomainPollTarget{"instrument", "muon-instrument", cfg_.instrumentd_url,
                         "/api/v1/instrument/status"});
  }
  if (!cfg_.dqm_url.empty()) {
    resolved_targets_.push_back(
        DomainPollTarget{"dqm", "muon-dqm", cfg_.dqm_url, "/api/v1/dqm/status"});
  }
  if (!cfg_.regimed_url.empty()) {
    resolved_targets_.push_back(
        DomainPollTarget{"regime", "muon-regime", cfg_.regimed_url, "/api/v1/regime/status"});
  }
  for (const auto& t : cfg_.domain_targets) {
    resolved_targets_.push_back(t);
  }
}

TelemTap::~TelemTap() { Stop(); }

bool TelemTap::Start(std::string& error_out) {
  Stop();

  if (!cfg_.zmq_sub_endpoint.empty()) {
    zmq_ctx_ = ::zmq_ctx_new();
    if (zmq_ctx_ == nullptr) {
      error_out = "zmq_ctx_new() failed";
      return false;
    }
    zmq_sub_ = ::zmq_socket(zmq_ctx_, ZMQ_SUB);
    if (zmq_sub_ == nullptr) {
      error_out = "zmq_socket(ZMQ_SUB) failed";
      ::zmq_ctx_term(zmq_ctx_);
      zmq_ctx_ = nullptr;
      return false;
    }
    const int linger = 0;
    const int rcvhwm = std::max(1, cfg_.zmq_rcvhwm);
    ::zmq_setsockopt(zmq_sub_, ZMQ_LINGER, &linger, sizeof(linger));
    ::zmq_setsockopt(zmq_sub_, ZMQ_RCVHWM, &rcvhwm, sizeof(rcvhwm));
    ::zmq_setsockopt(zmq_sub_,
                     ZMQ_SUBSCRIBE,
                     cfg_.zmq_subscribe_prefix.data(),
                     cfg_.zmq_subscribe_prefix.size());
    if (::zmq_connect(zmq_sub_, cfg_.zmq_sub_endpoint.c_str()) != 0) {
      error_out = "zmq_connect(" + cfg_.zmq_sub_endpoint + ") failed: " + ::zmq_strerror(errno);
      Stop();
      return false;
    }
    last_zmq_rate_mono_ns_ = NowMonoNs();
  }

  std::lock_guard<std::mutex> lk(sink_mu_);
  if (!cfg_.spool_path.empty()) {
    if (!EnsureParentDirectory(cfg_.spool_path, error_out)) {
      return false;
    }
    spool_fd_ = ::open(cfg_.spool_path.c_str(),
                       O_WRONLY | O_CREAT | O_APPEND | O_NONBLOCK | O_CLOEXEC,
                       0644);
    if (spool_fd_ < 0) {
      error_out = "failed to open spool file " + cfg_.spool_path + ": " + std::strerror(errno);
      return false;
    }
    struct stat st {};
    if (::fstat(spool_fd_, &st) == 0 && st.st_size > 0) {
      spool_bytes_written_ = static_cast<std::size_t>(st.st_size);
    } else {
      spool_bytes_written_ = 0;
    }
  }

  if (!cfg_.unix_socket_path.empty()) {
    // Non-blocking best-effort initial connect; if downstream Fluent Bit is down,
    // Start() still succeeds so telemetry tap never blocks startup!
    EnsureUnixSocketConnectedLocked();
  }

  return true;
}

void TelemTap::Stop() {
  {
    std::lock_guard<std::mutex> lk(sink_mu_);
    if (spool_fd_ >= 0) {
      ::close(spool_fd_);
      spool_fd_ = -1;
    }
    if (unix_fd_ >= 0) {
      ::close(unix_fd_);
      unix_fd_ = -1;
    }
  }
  if (zmq_sub_ != nullptr) {
    ::zmq_close(zmq_sub_);
    zmq_sub_ = nullptr;
  }
  if (zmq_ctx_ != nullptr) {
    ::zmq_ctx_term(zmq_ctx_);
    zmq_ctx_ = nullptr;
  }
}

void TelemTap::PollOnce() {
  const std::uint64_t now_utc = NowUtcNs();
  const std::uint64_t now_mono = NowMonoNs();
  if (zmq_sub_ != nullptr) {
    DrainZmqSubNonBlocking(now_utc, now_mono);
  }
  if (!resolved_targets_.empty()) {
    PollHttpTargets(now_utc);
  }
}

void TelemTap::DrainZmqSubNonBlocking(std::uint64_t now_utc_ns, std::uint64_t now_mono_ns) {
  const std::size_t max_msgs = std::max<std::size_t>(1U, cfg_.max_zmq_batch_per_tick);
  for (std::size_t i = 0; i < max_msgs; ++i) {
    zmq_pollitem_t item{};
    item.socket = zmq_sub_;
    item.events = ZMQ_POLLIN;
    if (::zmq_poll(&item, 1, 0) <= 0 || (item.revents & ZMQ_POLLIN) == 0) {
      break;
    }

    zmq_msg_t msg;
    ::zmq_msg_init(&msg);
    const int n = ::zmq_msg_recv(&msg, zmq_sub_, ZMQ_DONTWAIT);
    if (n < 0) {
      ::zmq_msg_close(&msg);
      break;
    }

    const std::size_t sz = ::zmq_msg_size(&msg);
    zmq_frames_received_.fetch_add(1U, std::memory_order_relaxed);
    zmq_bytes_received_.fetch_add(sz, std::memory_order_relaxed);
    ++window_zmq_frames_;
    window_zmq_bytes_ += sz;

    // If the ZMQ message is a JSON frame summary (e.g. preprocess telemetry), project it
    // preserving its exact event_time_utc_ns!
    const auto* raw_ptr = static_cast<const char*>(::zmq_msg_data(&msg));
    if (sz >= 2U && raw_ptr != nullptr && raw_ptr[0] == '{') {
      const std::string json_str(raw_ptr, sz);
      TelemetryPoint zpt{};
      std::string ignored_err;
      if (ProjectDomainStatusJson(
              cfg_.station_id, "zmq_stream", "zmq-sub", json_str, now_utc_ns, zpt, ignored_err)) {
        EmitPoint(zpt);
      }
    }
    ::zmq_msg_close(&msg);
  }

  if (last_zmq_rate_mono_ns_ == 0ULL) {
    last_zmq_rate_mono_ns_ = now_mono_ns;
    return;
  }
  const std::uint64_t dt_ns =
      (now_mono_ns > last_zmq_rate_mono_ns_) ? (now_mono_ns - last_zmq_rate_mono_ns_) : 0ULL;
  if (dt_ns > 0ULL && window_zmq_frames_ > 0ULL) {
    const double dt_s = static_cast<double>(dt_ns) * 1e-9;
    TelemetryPoint rate_pt{};
    rate_pt.measurement = "muon_zmq_tap";
    rate_pt.station_id = cfg_.station_id;
    rate_pt.domain = "daq_tap";
    rate_pt.instance_id = "zmq-sub";
    rate_pt.event_time_utc_ns = now_utc_ns;
    rate_pt.ingested_at_utc_ns = now_utc_ns;
    rate_pt.has_source_event_time = true;
    rate_pt.fields["frames_total"] =
        static_cast<std::int64_t>(zmq_frames_received_.load(std::memory_order_relaxed));
    rate_pt.fields["bytes_total"] =
        static_cast<std::int64_t>(zmq_bytes_received_.load(std::memory_order_relaxed));
    rate_pt.fields["frame_rate_hz"] = static_cast<double>(window_zmq_frames_) / dt_s;
    rate_pt.fields["throughput_bytes_per_s"] = static_cast<double>(window_zmq_bytes_) / dt_s;
    EmitPoint(rate_pt);

    window_zmq_frames_ = 0;
    window_zmq_bytes_ = 0;
    last_zmq_rate_mono_ns_ = now_mono_ns;
  }
}

void TelemTap::PollHttpTargets(std::uint64_t now_utc_ns) {
  const int timeout_ms = std::max(10, cfg_.http_timeout_ms);
  for (const auto& target : resolved_targets_) {
    std::string body;
    if (!HttpGetBounded(target.base_url, target.status_path, timeout_ms, body)) {
      http_polls_failed_.fetch_add(1U, std::memory_order_relaxed);
      continue;
    }
    http_polls_ok_.fetch_add(1U, std::memory_order_relaxed);

    TelemetryPoint pt{};
    std::string err;
    if (ProjectDomainStatusJson(
            cfg_.station_id, target.domain, target.instance_id, body, now_utc_ns, pt, err)) {
      EmitPoint(pt);
    }
  }
}

bool TelemTap::EmitPoint(const TelemetryPoint& pt) {
  bool all_ok = true;
  if (cfg_.format == OutputFormat::kInfluxLineProtocol || cfg_.format == OutputFormat::kBoth) {
    std::string lp = FormatInfluxLineProtocol(pt);
    lp.push_back('\n');
    if (!WriteRawLineNonBlocking(lp)) {
      all_ok = false;
    }
  }
  if (cfg_.format == OutputFormat::kJsonl || cfg_.format == OutputFormat::kBoth) {
    std::string jl = FormatJsonlRecord(pt);
    jl.push_back('\n');
    if (!WriteRawLineNonBlocking(jl)) {
      all_ok = false;
    }
  }
  return all_ok;
}

bool TelemTap::WriteRawLineNonBlocking(const std::string& line_with_nl) {
  std::lock_guard<std::mutex> lk(sink_mu_);
  const bool want_spool = !cfg_.spool_path.empty();
  const bool want_unix = !cfg_.unix_socket_path.empty();

  if (!want_spool && !want_unix) {
    records_emitted_.fetch_add(1U, std::memory_order_relaxed);
    return true;
  }

  bool spool_ok = true;
  if (want_spool) {
    spool_ok = WriteToSpoolLocked(line_with_nl);
  }

  bool unix_ok = true;
  if (want_unix) {
    unix_ok = WriteToUnixSocketLocked(line_with_nl);
  }

  if (spool_ok && unix_ok) {
    records_emitted_.fetch_add(1U, std::memory_order_relaxed);
    return true;
  }

  if ((want_spool && spool_ok) || (want_unix && unix_ok)) {
    // At least one sink accepted while another dropped under backpressure.
    records_emitted_.fetch_add(1U, std::memory_order_relaxed);
  }
  records_dropped_backpressure_.fetch_add(1U, std::memory_order_relaxed);
  return false;
}

bool TelemTap::WriteToSpoolLocked(const std::string& line_with_nl) {
  if (spool_fd_ < 0) return false;

  if (cfg_.max_spool_bytes > 0U &&
      spool_bytes_written_ + line_with_nl.size() > cfg_.max_spool_bytes) {
    ::close(spool_fd_);
    spool_fd_ = -1;
    const std::string rotated = cfg_.spool_path + ".1";
    std::rename(cfg_.spool_path.c_str(), rotated.c_str());
    spool_fd_ = ::open(cfg_.spool_path.c_str(),
                       O_WRONLY | O_CREAT | O_TRUNC | O_APPEND | O_NONBLOCK | O_CLOEXEC,
                       0644);
    spool_bytes_written_ = 0;
    spool_rotations_.fetch_add(1U, std::memory_order_relaxed);
    if (spool_fd_ < 0) return false;
  }

  const ssize_t n = ::write(spool_fd_, line_with_nl.data(), line_with_nl.size());
  if (n != static_cast<ssize_t>(line_with_nl.size())) {
    return false;
  }
  spool_bytes_written_ += line_with_nl.size();
  return true;
}

bool TelemTap::EnsureUnixSocketConnectedLocked() {
  if (unix_fd_ >= 0) return true;
  if (cfg_.unix_socket_path.empty() || cfg_.unix_socket_path.size() >= sizeof(sockaddr_un{}.sun_path)) {
    return false;
  }

  const int fd = ::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  if (fd < 0) return false;

  if (cfg_.unix_sndbuf_bytes > 0) {
    const int sndbuf = cfg_.unix_sndbuf_bytes;
    ::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf));
  }

  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  std::strncpy(addr.sun_path, cfg_.unix_socket_path.c_str(), sizeof(addr.sun_path) - 1U);

  if (::connect(fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    return false;
  }
  unix_fd_ = fd;
  return true;
}

bool TelemTap::WriteToUnixSocketLocked(const std::string& line_with_nl) {
  if (!EnsureUnixSocketConnectedLocked()) {
    return false;
  }

  const ssize_t n =
      ::send(unix_fd_, line_with_nl.data(), line_with_nl.size(), MSG_DONTWAIT | MSG_NOSIGNAL);
  if (n == static_cast<ssize_t>(line_with_nl.size())) {
    return true;
  }

  if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == ENOBUFS)) {
    // Kernel socket buffer is full because downstream peer stopped reading: drop immediately!
    return false;
  }

  // Peer closed or partial write occurred: close socket so stream framing never tears.
  ::close(unix_fd_);
  unix_fd_ = -1;
  return false;
}

TelemTapCounters TelemTap::SnapshotCounters() const noexcept {
  TelemTapCounters c{};
  c.records_emitted = records_emitted_.load(std::memory_order_relaxed);
  c.records_dropped_backpressure = records_dropped_backpressure_.load(std::memory_order_relaxed);
  c.http_polls_ok = http_polls_ok_.load(std::memory_order_relaxed);
  c.http_polls_failed = http_polls_failed_.load(std::memory_order_relaxed);
  c.zmq_frames_received = zmq_frames_received_.load(std::memory_order_relaxed);
  c.zmq_bytes_received = zmq_bytes_received_.load(std::memory_order_relaxed);
  c.spool_rotations = spool_rotations_.load(std::memory_order_relaxed);
  return c;
}

}  // namespace muon::telem_tap
