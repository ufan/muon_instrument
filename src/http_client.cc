#include "muon/instrument/http_client.hh"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#pragma GCC diagnostic ignored "-Wunused-parameter"
#endif
#include <Http1Parser.h>
#include <hv/HttpMessage.h>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::instrument {

namespace {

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

std::string EscapeJsonString(std::string_view sv) {
  std::string out;
  out.reserve(sv.size() + 4U);
  for (char c : sv) {
    if (c == '"' || c == '\\') {
      out.push_back('\\');
      out.push_back(c);
    } else if (c == '\n') {
      out += "\\n";
    } else if (c == '\r') {
      out += "\\r";
    } else if (static_cast<unsigned char>(c) >= 0x20U) {
      out.push_back(c);
    }
  }
  return out;
}

bool ContainsCrOrLf(std::string_view s) noexcept {
  return s.find('\r') != std::string_view::npos || s.find('\n') != std::string_view::npos;
}

bool HasBearerPrefixIgnoreCase(std::string_view hdr) noexcept {
  constexpr std::string_view kBearer = "bearer ";
  if (hdr.size() <= kBearer.size()) return false;
  for (std::size_t i = 0; i < kBearer.size(); ++i) {
    if (static_cast<char>(std::tolower(static_cast<unsigned char>(hdr[i]))) != kBearer[i]) {
      return false;
    }
  }
  return true;
}

int PollSingleFdWithRetry(pollfd& pfd, std::chrono::steady_clock::time_point deadline) noexcept {
  while (true) {
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) return 0;
    const int rem_ms = std::max(
        1, static_cast<int>(
               std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count()));
    const int pr = ::poll(&pfd, 1, rem_ms);
    if (pr < 0 && errno == EINTR) continue;
    return pr;
  }
}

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
  const auto connect_deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(std::max(1, timeout_ms));
  int fd = -1;
  for (addrinfo* rp = res; rp != nullptr; rp = rp->ai_next) {
    if (std::chrono::steady_clock::now() >= connect_deadline) break;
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
      const int pr = PollSingleFdWithRetry(pfd, connect_deadline);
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

bool ConstantTimeEquals(std::string_view a, std::string_view b) noexcept {
  if (a.size() != b.size()) return false;
  unsigned char diff = 0U;
  for (std::size_t i = 0; i < a.size(); ++i) {
    diff |= static_cast<unsigned char>(a[i]) ^ static_cast<unsigned char>(b[i]);
  }
  return diff == 0U;
}

}  // namespace

HttpClientResponse HttpRequestSync(const std::string& base_url,
                                   const std::string& method,
                                   const std::string& path,
                                   const std::string& body,
                                   const std::map<std::string, std::string>& extra_headers,
                                   int connect_timeout_ms,
                                   int read_timeout_ms,
                                   const std::string& auth_token,
                                   const std::string& caller_id) {
  HttpClientResponse resp{};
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

  const std::string effective_token =
      !auth_token.empty() ? auth_token : ReadDefaultAuthTokenFromEnv();
  if (!effective_token.empty() && extra_headers.find("Authorization") == extra_headers.end()) {
    req << "Authorization: Bearer " << effective_token << "\r\n";
  }
  if (!caller_id.empty() && extra_headers.find("X-Muon-Caller-Id") == extra_headers.end()) {
    req << "X-Muon-Caller-Id: " << caller_id << "\r\n";
  }
  if (!body.empty()) {
    if (extra_headers.find("Content-Type") == extra_headers.end()) {
      req << "Content-Type: application/json\r\n";
    }
    req << "Content-Length: " << body.size() << "\r\n";
  }
  for (const auto& [k, v] : extra_headers) {
    if (ContainsCrOrLf(k) || ContainsCrOrLf(v)) {
      resp.error = "illegal CR/LF in HTTP header";
      ::close(fd);
      return resp;
    }
    req << k << ": " << v << "\r\n";
  }
  req << "\r\n" << body;
  const std::string wire = req.str();

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(std::max(1, read_timeout_ms));

  std::size_t sent = 0;
  while (sent < wire.size()) {
    pollfd pfd{};
    pfd.fd = fd;
    pfd.events = POLLOUT;
    if (PollSingleFdWithRetry(pfd, deadline) <= 0) {
      resp.error = "write timeout";
      ::close(fd);
      return resp;
    }
    const ssize_t n = ::send(fd, wire.data() + sent, wire.size() - sent, MSG_NOSIGNAL);
    if (n <= 0) {
      if (n < 0 && errno == EINTR) continue;
      resp.error = "send failed";
      ::close(fd);
      return resp;
    }
    sent += static_cast<std::size_t>(n);
  }

  // Parse HTTP/1.1 response using libhv's standards-compliant Http1Parser (handles Content-Length
  // and chunked transfer encoding cleanly without waiting for peer FIN if message is complete).
  constexpr std::size_t kMaxResponseBytes = 16U * 1024U * 1024U;
  std::size_t total_received = 0U;
  HttpResponse hv_resp;
  Http1Parser parser(HTTP_CLIENT);
  parser.InitResponse(&hv_resp);

  char buf[4096];
  bool saw_eof = false;
  while (!parser.IsComplete()) {
    pollfd pfd{};
    pfd.fd = fd;
    pfd.events = POLLIN;
    const int pr = PollSingleFdWithRetry(pfd, deadline);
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
    if (n == 0) {
      saw_eof = true;
      (void)parser.IsEof();
      break;
    }
    total_received += static_cast<std::size_t>(n);
    if (total_received > kMaxResponseBytes) {
      resp.error = "HTTP response exceeded 16 MiB size cap";
      ::close(fd);
      return resp;
    }
    const int parsed = parser.FeedRecvData(buf, static_cast<std::size_t>(n));
    if (parsed < 0 || parser.GetError() != 0) {
      resp.error = std::string("malformed HTTP response: ") +
                   parser.StrError(parser.GetError());
      ::close(fd);
      return resp;
    }
  }
  ::close(fd);

  bool has_content_length = false;
  std::size_t declared_content_length = 0U;
  bool is_chunked = false;
  for (const auto& [k, v] : hv_resp.headers) {
    const std::string lk = ToLowerAscii(k);
    resp.headers[lk] = v;
    if (lk == "content-length") {
      try {
        declared_content_length = static_cast<std::size_t>(std::stoull(v));
        has_content_length = true;
      } catch (...) {
      }
    } else if (lk == "transfer-encoding" && ToLowerAscii(v).find("chunked") != std::string::npos) {
      is_chunked = true;
    }
  }

  if (!parser.IsComplete()) {
    const bool truncated_framed =
        hv_resp.status_code == 0 || is_chunked ||
        (has_content_length && hv_resp.body.size() < declared_content_length) || !saw_eof;
    if (truncated_framed) {
      resp.headers.clear();
      resp.error = "incomplete or truncated HTTP response";
      return resp;
    }
  }

  resp.status_code = static_cast<int>(hv_resp.status_code);
  resp.body = std::move(hv_resp.body);
  return resp;
}

bool IsLoopbackBindHost(std::string_view host) noexcept {
  // Never treat empty string as loopback: libhv maps "" to INADDR_ANY (0.0.0.0).
  return host == "127.0.0.1" || host == "::1" || host == "localhost";
}

bool ValidateBindHostAndAuth(std::string_view bind_host,
                             std::string_view auth_token,
                             std::string& error_out) {
  error_out.clear();
  if (!IsLoopbackBindHost(bind_host) && auth_token.empty()) {
    error_out = "refusing to bind control surface to non-loopback host '" +
                std::string(bind_host) +
                "' without an auth_token (--auth-token or MUON_AUTH_TOKEN)";
    return false;
  }
  return true;
}

bool VerifyBearerToken(std::string_view auth_header,
                       std::string_view alt_token_header,
                       std::string_view expected_token) noexcept {
  if (expected_token.empty()) {
    return true;
  }
  if (!alt_token_header.empty() && ConstantTimeEquals(alt_token_header, expected_token)) {
    return true;
  }
  constexpr std::size_t kBearerLen = 7U;
  if (HasBearerPrefixIgnoreCase(auth_header)) {
    return ConstantTimeEquals(auth_header.substr(kBearerLen), expected_token);
  }
  return false;
}

std::string ReadDefaultAuthTokenFromEnv() {
  const char* env = std::getenv("MUON_AUTH_TOKEN");
  return (env != nullptr) ? std::string(env) : std::string{};
}

void AuditSafetyControlAction(std::string_view service,
                              std::string_view endpoint,
                              std::string_view caller_id,
                              std::string_view client_ip,
                              std::string_view reason,
                              bool authorized) {
  const auto now = std::chrono::system_clock::now();
  const std::time_t tt = std::chrono::system_clock::to_time_t(now);
  std::tm utc_tm{};
  ::gmtime_r(&tt, &utc_tm);
  std::ostringstream ts;
  ts << std::put_time(&utc_tm, "%Y-%m-%dT%H:%M:%SZ");

  std::cerr << "[AUDIT] {\"time\":\"" << ts.str() << "\",\"service\":\""
            << EscapeJsonString(service) << "\",\"endpoint\":\"" << EscapeJsonString(endpoint)
            << "\",\"caller_id\":\""
            << EscapeJsonString(caller_id.empty() ? "anonymous" : caller_id)
            << "\",\"client_ip\":\"" << EscapeJsonString(client_ip.empty() ? "unknown" : client_ip)
            << "\",\"authorized\":" << (authorized ? "true" : "false") << ",\"reason\":\""
            << EscapeJsonString(reason) << "\"}\n";
}

}  // namespace muon::instrument
