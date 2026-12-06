#pragma once

#include <map>
#include <string>
#include <string_view>

namespace muon::instrument {

struct HttpClientResponse {
  int status_code{0};
  std::map<std::string, std::string> headers;
  std::string body;
  std::string error;
};

// Shared RFC 7230 HTTP/1.1 client backed by vendored libhv Http1Parser (ADR-018 P2-5).
// Supports Content-Length, Transfer-Encoding: chunked, bounded connect/read timeouts, and
// automatic Bearer auth + X-Muon-Caller-Id headers (P1-8).
[[nodiscard]] HttpClientResponse HttpRequestSync(
    const std::string& base_url,
    const std::string& method,
    const std::string& path,
    const std::string& body = "",
    const std::map<std::string, std::string>& extra_headers = {},
    int connect_timeout_ms = 2000,
    int read_timeout_ms = 4000,
    const std::string& auth_token = "",
    const std::string& caller_id = "");

// ---------------- Control-Surface Auth & Safety Audit Helpers (P1-8) ----------------

[[nodiscard]] bool IsLoopbackBindHost(std::string_view host) noexcept;

// Refuses non-loopback bind hosts when auth_token is empty.
[[nodiscard]] bool ValidateBindHostAndAuth(std::string_view bind_host,
                                           std::string_view auth_token,
                                           std::string& error_out);

// Constant-time Bearer / X-Muon-Auth-Token check. Always returns true when expected_token is empty.
[[nodiscard]] bool VerifyBearerToken(std::string_view auth_header,
                                     std::string_view alt_token_header,
                                     std::string_view expected_token) noexcept;

// Reads optional process-wide auth token from MUON_AUTH_TOKEN env var.
[[nodiscard]] std::string ReadDefaultAuthTokenFromEnv();

// Emits a structured single-line JSON audit record to stderr for safety/control verbs.
void AuditSafetyControlAction(std::string_view service,
                              std::string_view endpoint,
                              std::string_view caller_id,
                              std::string_view client_ip,
                              std::string_view reason,
                              bool authorized = true);

}  // namespace muon::instrument
