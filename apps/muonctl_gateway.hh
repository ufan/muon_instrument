#pragma once

#include <string>
#include <string_view>
#include <vector>

namespace muon::instrument::cli {

/// Runs `muonctl gateway {health,overview,taps,metrics,state,rpc,sse,ws,tap-ws,control}`
/// using a zero-libhv standalone Asio HTTP/SSE/RFC-6455 WebSocket client.
[[nodiscard]] int RunGatewayCliArgs(const std::vector<std::string>& args,
                                    std::string_view inherited_url = {},
                                    std::string_view inherited_token = {},
                                    int inherited_timeout_ms = 0,
                                    bool inherited_json = false);

/// Invokes `POST /api/v1/rpc/<service>/<method>` against a `muon-gatewayd` HTTP endpoint.
[[nodiscard]] bool InvokeGatewayRemoteRpcJson(std::string_view base_url,
                                              std::string_view token,
                                              std::string_view service,
                                              std::string_view method,
                                              std::string_view json_body,
                                              int timeout_ms,
                                              int& http_status_out,
                                              std::string& response_body_out,
                                              std::string& error_out);

}  // namespace muon::instrument::cli
