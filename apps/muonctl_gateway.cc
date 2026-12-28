#include "muonctl_gateway.hh"

#include <CLI/CLI.hpp>
#include <asio.hpp>
#include <nlohmann/json.hpp>

#include <algorithm>
#include <array>
#include <cctype>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <map>
#include <random>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

namespace muon::instrument::cli {

namespace {

volatile std::sig_atomic_t g_gw_stop_requested = 0;

void HandleGatewaySignal(int /*sig*/) noexcept { g_gw_stop_requested = 1; }

struct ScopedGatewaySignalGuard {
  using SigFn = void (*)(int);
  SigFn prev_int{SIG_DFL};
  SigFn prev_term{SIG_DFL};

  ScopedGatewaySignalGuard() noexcept {
    g_gw_stop_requested = 0;
    prev_int = std::signal(SIGINT, HandleGatewaySignal);
    prev_term = std::signal(SIGTERM, HandleGatewaySignal);
    (void)std::signal(SIGPIPE, SIG_IGN);
  }

  ~ScopedGatewaySignalGuard() noexcept {
    if (prev_int != SIG_ERR) {
      (void)std::signal(SIGINT, prev_int);
    }
    if (prev_term != SIG_ERR) {
      (void)std::signal(SIGTERM, prev_term);
    }
  }
};

void SecureZeroString(std::string& s) noexcept {
  if (!s.empty()) {
    volatile char* p = s.data();
    for (std::size_t i = 0U; i < s.size(); ++i) {
      p[i] = '\0';
    }
  }
  s.clear();
}

std::string ToLower(std::string_view s) {
  std::string out;
  out.reserve(s.size());
  for (char ch : s) {
    out.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(ch))));
  }
  return out;
}

struct ParsedUrl {
  std::string scheme{"http"};
  std::string host{"127.0.0.1"};
  std::string port{"8080"};
  std::string base_path;
};

bool ParseBaseUrl(std::string_view raw, ParsedUrl& out, std::string& err) {
  std::string s(raw);
  const auto pos = s.find("://");
  if (pos != std::string::npos) {
    out.scheme = ToLower(s.substr(0U, pos));
    s = s.substr(pos + 3U);
  }
  if (out.scheme != "http" && out.scheme != "ws") {
    err = "unsupported scheme '" + out.scheme + "' (supported: http://, ws://)";
    return false;
  }
  const auto slash = s.find('/');
  const std::string hostport = (slash == std::string::npos) ? s : s.substr(0U, slash);
  out.base_path = (slash == std::string::npos) ? "" : s.substr(slash);
  while (!out.base_path.empty() && out.base_path.back() == '/') {
    out.base_path.pop_back();
  }

  if (!hostport.empty() && hostport.front() == '[') {
    const auto close_b = hostport.find(']');
    if (close_b == std::string::npos) {
      err = "malformed IPv6 host in URL";
      return false;
    }
    out.host = hostport.substr(1U, close_b - 1U);
    if (close_b + 1U < hostport.size() && hostport[close_b + 1U] == ':') {
      out.port = hostport.substr(close_b + 2U);
    } else {
      out.port = "80";
    }
  } else {
    const auto colon = hostport.rfind(':');
    if (colon != std::string::npos) {
      out.host = hostport.substr(0U, colon);
      out.port = hostport.substr(colon + 1U);
    } else {
      out.host = hostport;
      out.port = "80";
    }
  }
  if (out.host.empty() || out.port.empty()) {
    err = "invalid host or port in URL";
    return false;
  }
  return true;
}

std::string UrlEncodeComponent(std::string_view s) {
  static constexpr char kHex[] = "0123456789ABCDEF";
  std::string out;
  out.reserve(s.size());
  for (unsigned char c : s) {
    if (std::isalnum(c) != 0 || c == '-' || c == '_' || c == '.' || c == '~') {
      out.push_back(static_cast<char>(c));
    } else {
      out.push_back('%');
      out.push_back(kHex[(c >> 4U) & 0x0FU]);
      out.push_back(kHex[c & 0x0FU]);
    }
  }
  return out;
}

bool ConnectWithTimeout(asio::io_context& io,
                        asio::ip::tcp::socket& sock,
                        const std::string& host,
                        const std::string& port,
                        std::chrono::milliseconds timeout,
                        std::string& err) {
  asio::error_code ec;
  asio::ip::tcp::resolver resolver(io);
  auto endpoints = resolver.resolve(host, port, ec);
  if (ec) {
    err = "DNS resolve failed for " + host + ":" + port + ": " + ec.message();
    return false;
  }

  bool done = false;
  asio::error_code connect_ec;
  asio::steady_timer timer(io, timeout);
  timer.async_wait([&](const asio::error_code& tec) {
    if (!tec && !done) {
      asio::error_code ignored;
      sock.close(ignored);
    }
  });
  asio::async_connect(
      sock, endpoints, [&](const asio::error_code& cec, const asio::ip::tcp::endpoint&) {
        done = true;
        connect_ec = cec;
        timer.cancel();
      });
  io.restart();
  io.run();
  if (connect_ec) {
    err = "TCP connect failed to " + host + ":" + port + ": " + connect_ec.message();
    return false;
  }
  return true;
}

bool ReadLineTimeout(asio::io_context& io,
                     asio::ip::tcp::socket& sock,
                     asio::streambuf& buf,
                     std::chrono::milliseconds timeout,
                     std::string& line_out,
                     std::string& err) {
  bool done = false;
  bool timed_out = false;
  asio::error_code read_ec;
  std::size_t bytes = 0U;

  asio::steady_timer timer(io);
  if (timeout.count() > 0) {
    timer.expires_after(timeout);
    timer.async_wait([&](const asio::error_code& tec) {
      if (!tec && !done) {
        timed_out = true;
        asio::error_code ignored;
        sock.cancel(ignored);
      }
    });
  }

  asio::async_read_until(sock, buf, "\n", [&](const asio::error_code& rec, std::size_t n) {
    done = true;
    read_ec = rec;
    bytes = n;
    timer.cancel();
  });

  io.restart();
  io.run();
  if (timed_out) {
    err = "timed out reading from gateway";
    return false;
  }
  if (read_ec && read_ec != asio::error::eof) {
    err = read_ec.message();
    return false;
  }
  if (bytes == 0U && read_ec == asio::error::eof) {
    err = "eof";
    return false;
  }

  std::istream is(&buf);
  std::getline(is, line_out);
  if (!line_out.empty() && line_out.back() == '\r') {
    line_out.pop_back();
  }
  return true;
}

bool ReadExactTimeout(asio::io_context& io,
                      asio::ip::tcp::socket& sock,
                      asio::streambuf& buf,
                      std::size_t count,
                      std::chrono::milliseconds timeout,
                      std::string& data_out,
                      std::string& err) {
  data_out.resize(count);
  if (count == 0U) {
    return true;
  }
  const std::size_t already = std::min(count, buf.size());
  if (already > 0U) {
    std::istream is(&buf);
    is.read(&data_out[0], static_cast<std::streamsize>(already));
  }
  if (already == count) {
    return true;
  }

  bool done = false;
  bool timed_out = false;
  asio::error_code read_ec;
  asio::steady_timer timer(io);
  if (timeout.count() > 0) {
    timer.expires_after(timeout);
    timer.async_wait([&](const asio::error_code& tec) {
      if (!tec && !done) {
        timed_out = true;
        asio::error_code ignored;
        sock.cancel(ignored);
      }
    });
  }

  asio::async_read(sock, asio::buffer(&data_out[already], count - already),
                   [&](const asio::error_code& rec, std::size_t) {
                     done = true;
                     read_ec = rec;
                     timer.cancel();
                   });
  io.restart();
  io.run();
  if (timed_out) {
    err = "timed out reading HTTP payload";
    return false;
  }
  if (read_ec) {
    err = read_ec.message();
    return false;
  }
  return true;
}

struct HttpReply {
  int status_code{0};
  std::map<std::string, std::string> headers;
  std::string body;
};

bool DoHttpRequest(const ParsedUrl& url,
                   const std::string& method,
                   const std::string& path_with_query,
                   const std::string& body,
                   const std::string& token,
                   const std::map<std::string, std::string>& extra_headers,
                   std::chrono::milliseconds timeout,
                   HttpReply& reply_out,
                   std::string& err) {
  asio::io_context io;
  asio::ip::tcp::socket sock(io);
  if (!ConnectWithTimeout(io, sock, url.host, url.port, timeout, err)) {
    return false;
  }

  const std::string full_target = url.base_path + path_with_query;
  std::ostringstream req;
  req << method << " " << full_target << " HTTP/1.1\r\n"
      << "Host: " << url.host << ":" << url.port << "\r\n"
      << "User-Agent: muonctl/0.3\r\n"
      << "Accept: application/json, application/problem+json, text/plain, */*\r\n"
      << "Connection: close\r\n";
  if (!token.empty()) {
    req << "Authorization: Bearer " << token << "\r\n";
  }
  for (const auto& kv : extra_headers) {
    if (!kv.first.empty() && !kv.second.empty()) {
      req << kv.first << ": " << kv.second << "\r\n";
    }
  }
  if (!body.empty() || method == "POST" || method == "PUT") {
    req << "Content-Type: application/json\r\n"
        << "Content-Length: " << body.size() << "\r\n";
  }
  req << "\r\n" << body;

  const std::string req_str = req.str();
  asio::error_code ec;
  asio::write(sock, asio::buffer(req_str), ec);
  if (ec) {
    err = "write failed: " + ec.message();
    return false;
  }

  asio::streambuf rbuf;
  std::string status_line;
  if (!ReadLineTimeout(io, sock, rbuf, timeout, status_line, err)) {
    return false;
  }
  {
    std::istringstream sl(status_line);
    std::string http_ver;
    sl >> http_ver >> reply_out.status_code;
    if (reply_out.status_code <= 0) {
      err = "malformed HTTP status line: " + status_line;
      return false;
    }
  }

  while (true) {
    std::string hline;
    if (!ReadLineTimeout(io, sock, rbuf, timeout, hline, err)) {
      return false;
    }
    if (hline.empty()) {
      break;
    }
    const auto colon = hline.find(':');
    if (colon != std::string::npos) {
      std::string k = ToLower(hline.substr(0U, colon));
      std::string v = hline.substr(colon + 1U);
      while (!v.empty() && v.front() == ' ') {
        v.erase(v.begin());
      }
      reply_out.headers[k] = v;
    }
  }

  const auto te_it = reply_out.headers.find("transfer-encoding");
  const auto cl_it = reply_out.headers.find("content-length");
  if (te_it != reply_out.headers.end() &&
      ToLower(te_it->second).find("chunked") != std::string::npos) {
    while (true) {
      std::string sz_line;
      if (!ReadLineTimeout(io, sock, rbuf, timeout, sz_line, err)) {
        return false;
      }
      const auto semi = sz_line.find(';');
      if (semi != std::string::npos) {
        sz_line.resize(semi);
      }
      const std::size_t chunk_sz = std::stoull(sz_line, nullptr, 16);
      if (chunk_sz == 0U) {
        std::string tail;
        (void)ReadLineTimeout(io, sock, rbuf, timeout, tail, err);
        break;
      }
      std::string chunk;
      if (!ReadExactTimeout(io, sock, rbuf, chunk_sz, timeout, chunk, err)) {
        return false;
      }
      reply_out.body.append(chunk);
      std::string crlf;
      if (!ReadLineTimeout(io, sock, rbuf, timeout, crlf, err)) {
        return false;
      }
    }
  } else if (cl_it != reply_out.headers.end()) {
    const std::size_t content_len = std::stoull(cl_it->second);
    if (!ReadExactTimeout(io, sock, rbuf, content_len, timeout, reply_out.body, err)) {
      return false;
    }
  } else {
    if (rbuf.size() > 0U) {
      std::istream is(&rbuf);
      std::string rest((std::istreambuf_iterator<char>(is)), std::istreambuf_iterator<char>());
      reply_out.body.append(rest);
    }
    while (true) {
      std::array<char, 4096> tmp{};
      const std::size_t n = sock.read_some(asio::buffer(tmp), ec);
      if (n > 0U) {
        reply_out.body.append(tmp.data(), n);
      }
      if (ec == asio::error::eof) {
        break;
      }
      if (ec) {
        err = ec.message();
        return false;
      }
    }
  }

  return true;
}

int WatchSse(const ParsedUrl& url,
             const std::string& topic_filter,
             const std::string& token,
             const std::map<std::string, std::string>& extra_headers,
             std::size_t max_count,
             int wait_ms,
             std::chrono::milliseconds connect_timeout) {
  asio::io_context io;
  asio::ip::tcp::socket sock(io);
  std::string err;
  if (!ConnectWithTimeout(io, sock, url.host, url.port, connect_timeout, err)) {
    std::cerr << "error: " << err << "\n";
    return 2;
  }

  std::string path = url.base_path + "/api/v1/events";
  if (!topic_filter.empty()) {
    path += "?topic=" + UrlEncodeComponent(topic_filter);
  }

  std::ostringstream req;
  req << "GET " << path << " HTTP/1.1\r\n"
      << "Host: " << url.host << ":" << url.port << "\r\n"
      << "Accept: text/event-stream\r\n"
      << "Cache-Control: no-cache\r\n";
  if (!token.empty()) {
    req << "Authorization: Bearer " << token << "\r\n";
  }
  for (const auto& kv : extra_headers) {
    if (!kv.first.empty() && !kv.second.empty()) {
      req << kv.first << ": " << kv.second << "\r\n";
    }
  }
  req << "\r\n";

  asio::error_code ec;
  asio::write(sock, asio::buffer(req.str()), ec);
  if (ec) {
    std::cerr << "error: write SSE request failed: " << ec.message() << "\n";
    return 2;
  }

  asio::streambuf rbuf;
  std::string status_line;
  if (!ReadLineTimeout(io, sock, rbuf, connect_timeout, status_line, err)) {
    std::cerr << "error: " << err << "\n";
    return 2;
  }
  int status_code = 0;
  {
    std::istringstream sl(status_line);
    std::string ver;
    sl >> ver >> status_code;
  }
  while (true) {
    std::string hline;
    if (!ReadLineTimeout(io, sock, rbuf, connect_timeout, hline, err)) {
      std::cerr << "error: " << err << "\n";
      return 2;
    }
    if (hline.empty()) {
      break;
    }
  }
  if (status_code != 200) {
    std::cerr << "error: SSE server returned HTTP " << status_code << "\n";
    return 1;
  }

  const auto start_tp = std::chrono::steady_clock::now();
  std::size_t seen = 0U;
  std::string cur_event;
  std::string cur_data;

  while (g_gw_stop_requested == 0) {
    std::chrono::milliseconds step_timeout(200);
    if (wait_ms > 0) {
      const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - start_tp);
      if (elapsed.count() >= wait_ms) {
        break;
      }
      step_timeout = std::min<std::chrono::milliseconds>(
          step_timeout, std::chrono::milliseconds(wait_ms) - elapsed);
    }

    std::string line;
    if (!ReadLineTimeout(io, sock, rbuf, step_timeout, line, err)) {
      if (err == "timed out reading from gateway") {
        continue;
      }
      if (err == "eof") {
        break;
      }
      std::cerr << "error: " << err << "\n";
      return 2;
    }

    if (line.empty()) {
      if (!cur_data.empty()) {
        std::cout << cur_data << std::endl;
        ++seen;
        cur_event.clear();
        cur_data.clear();
        if (max_count > 0U && seen >= max_count) {
          break;
        }
      }
      continue;
    }
    if (line.rfind("event:", 0) == 0) {
      cur_event = line.substr(6U);
      while (!cur_event.empty() && cur_event.front() == ' ') cur_event.erase(cur_event.begin());
    } else if (line.rfind("data:", 0) == 0) {
      std::string d = line.substr(5U);
      while (!d.empty() && d.front() == ' ') d.erase(d.begin());
      if (!cur_data.empty()) cur_data.push_back('\n');
      cur_data += d;
    }
  }

  return (max_count > 0U && seen < max_count) ? 1 : 0;
}

std::string Base64Encode16(const std::array<std::uint8_t, 16>& raw) {
  static constexpr char kAlpha[] =
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string out;
  for (std::size_t i = 0U; i < raw.size(); i += 3U) {
    const std::uint32_t b0 = raw[i];
    const std::uint32_t b1 = (i + 1U < raw.size()) ? raw[i + 1U] : 0U;
    const std::uint32_t b2 = (i + 2U < raw.size()) ? raw[i + 2U] : 0U;
    const std::uint32_t v = (b0 << 16U) | (b1 << 8U) | b2;
    out.push_back(kAlpha[(v >> 18U) & 0x3FU]);
    out.push_back(kAlpha[(v >> 12U) & 0x3FU]);
    out.push_back((i + 1U < raw.size()) ? kAlpha[(v >> 6U) & 0x3FU] : '=');
    out.push_back((i + 2U < raw.size()) ? kAlpha[v & 0x3FU] : '=');
  }
  return out;
}

void SendMaskedWsFrame(asio::ip::tcp::socket& sock,
                       std::uint8_t opcode,
                       std::string_view payload) {
  std::vector<std::uint8_t> frame;
  frame.push_back(static_cast<std::uint8_t>(0x80U | (opcode & 0x0FU)));
  if (payload.size() < 126U) {
    frame.push_back(static_cast<std::uint8_t>(0x80U | payload.size()));
  } else if (payload.size() <= 0xFFFFU) {
    frame.push_back(0x80U | 126U);
    frame.push_back(static_cast<std::uint8_t>((payload.size() >> 8U) & 0xFFU));
    frame.push_back(static_cast<std::uint8_t>(payload.size() & 0xFFU));
  } else {
    frame.push_back(0x80U | 127U);
    for (int s = 56; s >= 0; s -= 8) {
      frame.push_back(static_cast<std::uint8_t>((payload.size() >> s) & 0xFFU));
    }
  }
  const std::array<std::uint8_t, 4> mask{0x12U, 0x34U, 0x56U, 0x78U};
  frame.insert(frame.end(), mask.begin(), mask.end());
  for (std::size_t i = 0U; i < payload.size(); ++i) {
    frame.push_back(static_cast<std::uint8_t>(payload[i]) ^ mask[i % 4U]);
  }
  asio::error_code ec;
  asio::write(sock, asio::buffer(frame), ec);
}

int WatchWebSocket(const ParsedUrl& url,
                   const std::string& ws_path,
                   const std::string& token,
                   const std::map<std::string, std::string>& extra_headers,
                   std::size_t max_count,
                   int wait_ms,
                   bool pretty_json,
                   std::chrono::milliseconds connect_timeout,
                   const std::string& record_jsonl_path = {}) {
  std::ofstream record_ofs;
  if (!record_jsonl_path.empty()) {
    record_ofs.open(record_jsonl_path, std::ios::out | std::ios::trunc);
    if (!record_ofs.is_open()) {
      std::cerr << "error: cannot open --record file '" << record_jsonl_path << "'\n";
      return 1;
    }
  }

  asio::io_context io;
  asio::ip::tcp::socket sock(io);
  std::string err;
  if (!ConnectWithTimeout(io, sock, url.host, url.port, connect_timeout, err)) {
    std::cerr << "error: " << err << "\n";
    return 2;
  }

  std::random_device rd;
  std::array<std::uint8_t, 16> nonce{};
  for (auto& b : nonce) {
    b = static_cast<std::uint8_t>(rd() & 0xFFU);
  }

  std::ostringstream req;
  req << "GET " << url.base_path << ws_path << " HTTP/1.1\r\n"
      << "Host: " << url.host << ":" << url.port << "\r\n"
      << "Upgrade: websocket\r\n"
      << "Connection: Upgrade\r\n"
      << "Sec-WebSocket-Key: " << Base64Encode16(nonce) << "\r\n"
      << "Sec-WebSocket-Version: 13\r\n";
  if (!token.empty()) {
    req << "Authorization: Bearer " << token << "\r\n";
  }
  for (const auto& kv : extra_headers) {
    if (!kv.first.empty() && !kv.second.empty()) {
      req << kv.first << ": " << kv.second << "\r\n";
    }
  }
  req << "\r\n";

  asio::error_code ec;
  asio::write(sock, asio::buffer(req.str()), ec);
  if (ec) {
    std::cerr << "error: WS handshake write failed: " << ec.message() << "\n";
    return 2;
  }

  asio::streambuf rbuf;
  std::string status_line;
  if (!ReadLineTimeout(io, sock, rbuf, connect_timeout, status_line, err)) {
    std::cerr << "error: " << err << "\n";
    return 2;
  }
  int status_code = 0;
  {
    std::istringstream sl(status_line);
    std::string ver;
    sl >> ver >> status_code;
  }
  while (true) {
    std::string hline;
    if (!ReadLineTimeout(io, sock, rbuf, connect_timeout, hline, err)) {
      std::cerr << "error: " << err << "\n";
      return 2;
    }
    if (hline.empty()) {
      break;
    }
  }
  if (status_code != 101) {
    std::cerr << "error: WebSocket upgrade rejected with HTTP " << status_code << "\n";
    return 1;
  }

  const auto start_tp = std::chrono::steady_clock::now();
  std::size_t seen = 0U;
  std::string frag_buf;

  while (g_gw_stop_requested == 0) {
    std::chrono::milliseconds step_timeout(200);
    if (wait_ms > 0) {
      const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now() - start_tp);
      if (elapsed.count() >= wait_ms) {
        break;
      }
      step_timeout = std::min<std::chrono::milliseconds>(
          step_timeout, std::chrono::milliseconds(wait_ms) - elapsed);
    }

    std::string hdr2;
    if (!ReadExactTimeout(io, sock, rbuf, 2U, step_timeout, hdr2, err)) {
      if (err == "timed out reading HTTP payload") {
        continue;
      }
      break;
    }
    const std::uint8_t b0 = static_cast<std::uint8_t>(hdr2[0]);
    const std::uint8_t b1 = static_cast<std::uint8_t>(hdr2[1]);
    const bool fin = (b0 & 0x80U) != 0U;
    const std::uint8_t opcode = b0 & 0x0FU;
    const bool masked = (b1 & 0x80U) != 0U;
    std::uint64_t len = b1 & 0x7FU;

    if (len == 126U) {
      std::string ext;
      if (!ReadExactTimeout(io, sock, rbuf, 2U, connect_timeout, ext, err)) break;
      len = (static_cast<std::uint64_t>(static_cast<std::uint8_t>(ext[0])) << 8U) |
            static_cast<std::uint64_t>(static_cast<std::uint8_t>(ext[1]));
    } else if (len == 127U) {
      std::string ext;
      if (!ReadExactTimeout(io, sock, rbuf, 8U, connect_timeout, ext, err)) break;
      len = 0U;
      for (int i = 0; i < 8; ++i) {
        len = (len << 8U) | static_cast<std::uint64_t>(static_cast<std::uint8_t>(ext[static_cast<std::size_t>(i)]));
      }
    }

    std::string mask_key;
    if (masked) {
      if (!ReadExactTimeout(io, sock, rbuf, 4U, connect_timeout, mask_key, err)) break;
    }
    std::string payload;
    if (!ReadExactTimeout(io, sock, rbuf, static_cast<std::size_t>(len), connect_timeout, payload,
                          err)) {
      break;
    }
    if (masked) {
      for (std::size_t i = 0U; i < payload.size(); ++i) {
        payload[i] = static_cast<char>(static_cast<std::uint8_t>(payload[i]) ^
                                       static_cast<std::uint8_t>(mask_key[i % 4U]));
      }
    }

    if (opcode == 0x8U) {  // CLOSE
      break;
    }
    if (opcode == 0x9U) {  // PING
      SendMaskedWsFrame(sock, 0xAU, payload);
      continue;
    }
    if (opcode == 0xAU) {  // PONG
      continue;
    }

    if (opcode == 0x1U || opcode == 0x2U) {
      frag_buf = std::move(payload);
    } else if (opcode == 0x0U) {
      frag_buf += payload;
    }
    if (fin) {
      auto parsed = nlohmann::json::parse(frag_buf, nullptr, false);
      if (record_ofs.is_open()) {
        record_ofs << (parsed.is_discarded() ? frag_buf : parsed.dump()) << '\n' << std::flush;
      }
      if (pretty_json) {
        std::cout << (parsed.is_discarded() ? frag_buf : parsed.dump(2)) << std::endl;
      } else {
        std::cout << frag_buf << std::endl;
      }
      frag_buf.clear();
      ++seen;
      if (max_count > 0U && seen >= max_count) {
        break;
      }
    }
  }

  SendMaskedWsFrame(sock, 0x8U, "");
  asio::error_code ignored;
  sock.close(ignored);
  return (max_count > 0U && seen < max_count) ? 1 : 0;
}

int EmitReply(const HttpReply& reply, bool pretty_json) {
  if (pretty_json) {
    auto parsed = nlohmann::json::parse(reply.body, nullptr, false);
    if (!parsed.is_discarded()) {
      std::cout << parsed.dump(2) << std::endl;
    } else {
      std::cout << reply.body << std::endl;
    }
  } else {
    std::cout << reply.body << std::endl;
  }
  if (reply.status_code >= 400) {
    std::cerr << "HTTP " << reply.status_code << " error" << std::endl;
    return 1;
  }
  return 0;
}

}  // namespace

bool InvokeGatewayRemoteRpcJson(std::string_view base_url,
                                std::string_view token,
                                std::string_view service,
                                std::string_view method,
                                std::string_view json_body,
                                int timeout_ms,
                                int& http_status_out,
                                std::string& response_body_out,
                                std::string& error_out) {
  ParsedUrl url;
  if (!ParseBaseUrl(base_url, url, error_out)) {
    return false;
  }
  std::string eff_tok(token);
  if (eff_tok.empty()) {
    if (const char* env_tok = std::getenv("MUON_CONTROL_TOKEN"); env_tok != nullptr) {
      eff_tok = env_tok;
    } else if (const char* legacy_tok = std::getenv("MUON_AUTH_TOKEN"); legacy_tok != nullptr) {
      eff_tok = legacy_tok;
    }
  }
  const std::string target_path =
      "/api/v1/rpc/" + std::string(service) + "/" + std::string(method);
  const std::string body = json_body.empty() ? std::string{"{}"} : std::string(json_body);
  HttpReply reply;
  const bool ok = DoHttpRequest(
      url, "POST", target_path, body, eff_tok, {},
      std::chrono::milliseconds(std::max(100, timeout_ms)), reply, error_out);
  SecureZeroString(eff_tok);
  if (!ok) {
    return false;
  }
  http_status_out = reply.status_code;
  response_body_out = std::move(reply.body);
  return true;
}

int RunGatewayCliArgs(const std::vector<std::string>& args,
                      std::string_view inherited_url,
                      std::string_view inherited_token,
                      int inherited_timeout_ms,
                      bool inherited_json) {
  ScopedGatewaySignalGuard sig_guard;

  std::string base_url =
      inherited_url.empty() ? std::string{"http://127.0.0.1:8080"} : std::string(inherited_url);
  std::string token(inherited_token);
  std::string cookie_hdr;
  std::string surface_hdr;
  int timeout_ms = (inherited_timeout_ms > 0) ? inherited_timeout_ms : 5000;
  bool pretty_json = inherited_json;

  CLI::App app{"muonctl gateway - CLI Client for Muon::Gateway (HTTP/REST/SSE/WebSocket)",
               "muonctl gateway"};
  app.set_config("--config", "", "Read options from INI/TOML config file", false);
  app.fallthrough();
  app.require_subcommand(1);
  app.add_option("--url,-u", base_url, "Gateway base URL (default: http://127.0.0.1:8080)")
      ->envname("MUON_GATEWAY_URL");
  app.add_option("--token,-t", token, "Control Bearer token (defaults to $MUON_CONTROL_TOKEN)")
      ->envname("MUON_CONTROL_TOKEN");
  app.add_option("--cookie", cookie_hdr,
                 "Session cookie value or header pair (e.g. muon_control_session=...)");
  app.add_option("--surface", surface_hdr,
                 "Optional X-Muon-Surface header (e.g. monitor, operator, workbench)");
  app.add_option("--timeout-ms", timeout_ms, "Request timeout (ms)");
  app.add_flag("--json", pretty_json, "Pretty-print JSON responses");

  auto* sub_health = app.add_subcommand("health", "GET /api/v1/health");
  auto* sub_overview = app.add_subcommand("overview", "GET /api/v1/overview");
  auto* sub_taps = app.add_subcommand("taps", "GET /api/v1/taps");
  auto* sub_metrics = app.add_subcommand("metrics", "GET /metrics (OpenMetrics)");

  std::string state_topic;
  auto* sub_state = app.add_subcommand("state", "GET /api/v1/state or /api/v1/state/<topic>");
  sub_state->add_option("topic", state_topic,
                        "Optional StateBus topic (e.g. state/daq/status)");

  std::string rpc_service;
  std::string rpc_method;
  std::string rpc_data = "{}";
  std::string rpc_file;
  auto* sub_rpc = app.add_subcommand("rpc", "POST /api/v1/rpc/<service>/<method>");
  sub_rpc
      ->add_option(
          "service", rpc_service,
          "Service name (instrument | config | pipeline | workbench_replay | history | daq)")
      ->required();
  sub_rpc->add_option("method", rpc_method, "Method name (GetStatus | ConfigureTap | ...)")
      ->required();
  sub_rpc->add_option("--data,-d", rpc_data, "JSON request payload (default: {})");
  sub_rpc->add_option("--file,-f", rpc_file, "Read JSON request payload from file");

  std::string sse_topic;
  std::size_t sse_count = 0U;
  int sse_wait_ms = 5000;
  auto* sub_sse = app.add_subcommand("sse", "Stream GET /api/v1/events (SSE)");
  sub_sse->alias("watch-sse");
  sub_sse->add_option("--topic", sse_topic, "Optional topic prefix filter");
  sub_sse->add_option("--count,-n", sse_count, "Stop after N events (0 = until wait/SIGINT)");
  sub_sse->add_option("--wait-ms", sse_wait_ms, "Maximum wait time in ms (0 = unlimited)");

  std::string ws_topic;
  std::size_t ws_count = 0U;
  int ws_wait_ms = 5000;
  auto* sub_ws = app.add_subcommand("ws", "Stream WS /ws/v1/state");
  sub_ws->alias("watch-ws");
  sub_ws->add_option("--topic", ws_topic, "Optional topic prefix filter");
  sub_ws->add_option("--count,-n", ws_count, "Stop after N messages (0 = until wait/SIGINT)");
  sub_ws->add_option("--wait-ms", ws_wait_ms, "Maximum wait time in ms (0 = unlimited)");

  std::string tap_stage = "cm_filter";
  double tap_max_hz = 0.0;
  std::size_t tap_count = 0U;
  int tap_wait_ms = 5000;
  std::string tap_record_path;
  auto* sub_tap = app.add_subcommand("tap-ws", "Stream dynamic WS /ws/v1/tap/<stage_id>");
  sub_tap->alias("tap");
  sub_tap->add_option("--stage,-s", tap_stage,
                      "Pipeline stage_id (e.g. cm_filter, strip_cluster)");
  sub_tap->add_option("--max-hz", tap_max_hz, "Optional max rate Hz throttle");
  sub_tap->add_option("--count,-n", tap_count, "Stop after N samples (0 = until wait/SIGINT)");
  sub_tap->add_option("--wait-ms", tap_wait_ms, "Maximum wait time in ms (0 = unlimited)");
  sub_tap->add_option("--record", tap_record_path,
                      "Save incoming PipelineTapSample JSON frames line-by-line to JSONL file");

  auto* sub_control = app.add_subcommand("control", "Manage optional control unlock session");
  sub_control->require_subcommand(1);

  std::string unlock_token;
  auto* sub_control_unlock = sub_control->add_subcommand(
      "unlock", "POST /api/v1/control/unlock with Bearer/control token");
  sub_control_unlock->add_option("--control-token", unlock_token,
                                 "Control token (defaults to --token / $MUON_CONTROL_TOKEN)");
  auto* sub_control_lock =
      sub_control->add_subcommand("lock", "POST /api/v1/control/lock to clear session cookie");
  auto* sub_control_status =
      sub_control->add_subcommand("status", "GET /api/v1/control/status");

  static constexpr const char* kProgName = "muonctl gateway";
  std::vector<const char*> argv_ptrs;
  argv_ptrs.reserve(args.size() + 2U);
  argv_ptrs.push_back(kProgName);
  for (const auto& a : args) {
    argv_ptrs.push_back(a.c_str());
  }
  argv_ptrs.push_back(nullptr);

  try {
    app.parse(static_cast<int>(argv_ptrs.size() - 1U), argv_ptrs.data());
  } catch (const CLI::ParseError& e) {
    return app.exit(e);
  }

  if (token.empty()) {
    if (const char* legacy_env = std::getenv("MUON_AUTH_TOKEN"); legacy_env != nullptr) {
      token = legacy_env;
    }
  }

  ParsedUrl url;
  std::string url_err;
  if (!ParseBaseUrl(base_url, url, url_err)) {
    SecureZeroString(token);
    SecureZeroString(unlock_token);
    std::cerr << "error: " << url_err << "\n";
    return 1;
  }

  const auto req_timeout = std::chrono::milliseconds(std::max(100, timeout_ms));
  std::map<std::string, std::string> extra_headers;
  if (!cookie_hdr.empty()) {
    extra_headers["Cookie"] = (cookie_hdr.find('=') != std::string::npos)
                                  ? cookie_hdr
                                  : ("muon_control_session=" + cookie_hdr);
  }
  if (!surface_hdr.empty()) {
    extra_headers["X-Muon-Surface"] = surface_hdr;
  }

  if (sub_control->parsed()) {
    HttpReply ctrl_reply;
    std::string ctrl_err;
    bool ctrl_ok = false;
    if (sub_control_unlock->parsed()) {
      std::string effective_tok = unlock_token.empty() ? token : unlock_token;
      std::string body = nlohmann::json({{"token", effective_tok}}).dump();
      SecureZeroString(effective_tok);
      SecureZeroString(unlock_token);
      ctrl_ok = DoHttpRequest(url, "POST", "/api/v1/control/unlock", body, "", extra_headers,
                              req_timeout, ctrl_reply, ctrl_err);
      SecureZeroString(body);
    } else if (sub_control_lock->parsed()) {
      ctrl_ok = DoHttpRequest(url, "POST", "/api/v1/control/lock", "{}", token, extra_headers,
                              req_timeout, ctrl_reply, ctrl_err);
    } else if (sub_control_status->parsed()) {
      ctrl_ok = DoHttpRequest(url, "GET", "/api/v1/control/status", "", token, extra_headers,
                              req_timeout, ctrl_reply, ctrl_err);
    }
    SecureZeroString(token);
    SecureZeroString(unlock_token);
    if (!ctrl_ok) {
      std::cerr << "error: " << ctrl_err << "\n";
      return 2;
    }
    return EmitReply(ctrl_reply, pretty_json);
  }

  if (sub_sse->parsed()) {
    const int rc =
        WatchSse(url, sse_topic, token, extra_headers, sse_count, sse_wait_ms, req_timeout);
    SecureZeroString(token);
    return rc;
  }
  if (sub_ws->parsed()) {
    std::string p = "/ws/v1/state";
    if (!ws_topic.empty()) {
      p += "?topic=" + UrlEncodeComponent(ws_topic);
    }
    const int rc = WatchWebSocket(url, p, token, extra_headers, ws_count, ws_wait_ms,
                                  pretty_json, req_timeout);
    SecureZeroString(token);
    return rc;
  }
  if (sub_tap->parsed()) {
    std::string p = "/ws/v1/tap/" + tap_stage;
    if (tap_max_hz > 0.0) {
      p += "?max_hz=" + std::to_string(tap_max_hz);
    }
    const int rc = WatchWebSocket(url, p, token, extra_headers, tap_count, tap_wait_ms,
                                  pretty_json, req_timeout, tap_record_path);
    SecureZeroString(token);
    return rc;
  }

  HttpReply reply;
  std::string err;
  bool ok = false;

  if (sub_health->parsed()) {
    ok = DoHttpRequest(url, "GET", "/api/v1/health", "", token, extra_headers, req_timeout, reply,
                       err);
  } else if (sub_overview->parsed()) {
    ok = DoHttpRequest(url, "GET", "/api/v1/overview", "", token, extra_headers, req_timeout,
                       reply, err);
  } else if (sub_taps->parsed()) {
    ok = DoHttpRequest(url, "GET", "/api/v1/taps", "", token, extra_headers, req_timeout, reply,
                       err);
  } else if (sub_metrics->parsed()) {
    ok = DoHttpRequest(url, "GET", "/metrics", "", token, extra_headers, req_timeout, reply, err);
    SecureZeroString(token);
    if (ok) {
      std::cout << reply.body;
      return (reply.status_code >= 400) ? 1 : 0;
    }
  } else if (sub_state->parsed()) {
    std::string p = "/api/v1/state";
    if (!state_topic.empty()) {
      if (state_topic.front() != '/') {
        p += "/";
      }
      p += state_topic;
    }
    ok = DoHttpRequest(url, "GET", p, "", token, extra_headers, req_timeout, reply, err);
  } else if (sub_rpc->parsed()) {
    std::string payload = rpc_data;
    if (!rpc_file.empty()) {
      std::ifstream ifs(rpc_file);
      if (!ifs.is_open()) {
        SecureZeroString(token);
        std::cerr << "error: cannot read --file '" << rpc_file << "'\n";
        return 1;
      }
      payload.assign((std::istreambuf_iterator<char>(ifs)), std::istreambuf_iterator<char>());
    }
    const std::string p = "/api/v1/rpc/" + rpc_service + "/" + rpc_method;
    ok = DoHttpRequest(url, "POST", p, payload, token, extra_headers, req_timeout, reply, err);
  }

  SecureZeroString(token);
  if (!ok) {
    std::cerr << "error: " << err << "\n";
    return 2;
  }
  return EmitReply(reply, pretty_json);
}

}  // namespace muon::instrument::cli
