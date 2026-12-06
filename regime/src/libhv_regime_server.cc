#include "muon/regime/regime_server.hh"
#include "muon/instrument/http_client.hh"

#include <atomic>
#include <chrono>
#include <ctime>
#include <iomanip>
#include <mutex>
#include <sstream>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#endif
#include <hv/EventLoop.h>
#include <hv/HttpResponseWriter.h>
#include <hv/HttpServer.h>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::regime {

namespace {

using Json = hv::Json;

constexpr const char* kMediaJson = "application/json";
constexpr const char* kMediaProblemJson = "application/problem+json";
constexpr const char* kMediaOpenMetrics =
    "application/openmetrics-text; version=1.0.0; charset=utf-8";

std::string CurrentUtcIso8601() {
  const auto now = std::chrono::system_clock::now();
  const std::time_t tt = std::chrono::system_clock::to_time_t(now);
  std::tm utc_tm{};
  ::gmtime_r(&tt, &utc_tm);
  std::ostringstream oss;
  oss << std::put_time(&utc_tm, "%Y-%m-%dT%H:%M:%SZ");
  return oss.str();
}

int SetJsonResponse(HttpResponse* resp,
                    int status_code,
                    const char* media_type,
                    const Json& body) {
  // Mandatory libhv guardrail: ALWAYS use SetHeader("Content-Type", ...).
  resp->SetHeader("Content-Type", media_type);
  resp->SetBody(body.dump(-1, ' ', false, Json::error_handler_t::replace));
  return status_code;
}

int SetProblemResponse(HttpResponse* resp,
                       int status_code,
                       const std::string& type_uri,
                       const std::string& title,
                       const std::string& detail,
                       const std::string& instance,
                       const std::string& error_code) {
  const Json problem = {
      {"type", type_uri},
      {"title", title},
      {"status", status_code},
      {"detail", detail},
      {"instance", instance},
      {"error_code", error_code},
  };
  return SetJsonResponse(resp, status_code, kMediaProblemJson, problem);
}

Json ContextStateToJson(const ContextState& st,
                        const std::string& boot_id,
                        const std::string& sync_state,
                        std::uint64_t uncertainty_ns) {
  Json out = {
      {"observed_at",
       {
           {"utc_ns", st.observed_utc_ns},
           {"mono_ns", st.observed_mono_ns},
           {"boot_id", boot_id.empty() ? std::string("unknown-boot") : boot_id},
           {"uncertainty_ns", uncertainty_ns},
           {"sync_state", sync_state.empty() ? std::string("synced_ntp") : sync_state},
       }},
      {"noise_level", std::string(ToString(st.noise_level))},
      {"motion_state", std::string(ToString(st.motion_state))},
      {"regime_label", st.regime_label.empty() ? std::string("quiet") : st.regime_label},
      {"confidence", st.confidence},
      {"origin_tier", std::string(ToString(st.origin_tier))},
      {"disagreement_active", st.disagreement_active},
  };
  if (st.has_ring_no) {
    out["ring_no"] = st.ring_no;
  }
  if (st.has_chainage_m) {
    out["chainage_m"] = st.chainage_m;
  }
  return out;
}

Json StatusSnapshotToJson(const RegimeStatusSnapshot& snap, bool strict_schema_only) {
  Json state_json =
      ContextStateToJson(snap.state, snap.boot_id, snap.sync_state, snap.uncertainty_ns);
  if (strict_schema_only) {
    return Json{{"state", std::move(state_json)}};
  }
  return Json{
      {"service",
       {
           {"domain", "regime"},
           {"instance_id", snap.instance_id},
           {"contract_version", 1},
       }},
      {"campaign_id", snap.campaign_id},
      {"health", snap.health},
      {"state", std::move(state_json)},
      {"counters",
       {
           {"observations_ingested_total", snap.counters.observations_ingested_total},
           {"live_observations_total", snap.counters.live_observations_total},
           {"backfill_observations_total", snap.counters.backfill_observations_total},
           {"context_transitions_total", snap.counters.context_transitions_total},
           {"ring_transitions_total", snap.counters.ring_transitions_total},
           {"disagreements_total", snap.counters.disagreements_total},
           {"pending_backfill_items", snap.counters.pending_backfill_items},
       }},
  };
}

Json ContextIntervalToJson(const ContextInterval& ci) {
  Json j = {
      {"campaign_id", ci.campaign_id},
      {"revision", ci.revision},
      {"noise_level", std::string(ToString(ci.noise_level))},
      {"motion_state", std::string(ToString(ci.motion_state))},
      {"regime_label", ci.regime_label},
      {"confidence", ci.confidence},
      {"origin_tier", std::string(ToString(ci.origin_tier))},
      {"start_utc_ns", ci.start_utc_ns},
  };
  if (ci.end_utc_ns > 0ULL) {
    j["end_utc_ns"] = ci.end_utc_ns;
  } else {
    j["end_utc_ns"] = 0ULL;
  }
  return j;
}

Json RingIntervalToJson(const TbmRingInterval& ri) {
  Json j = {
      {"ring_no", ri.ring_no},
      {"start_utc_ns", ri.start_utc_ns},
      {"end_utc_ns", ri.end_utc_ns},
      {"origin_tier", std::string(ToString(ri.origin_tier))},
      {"revision", ri.revision},
  };
  if (ri.has_chainage_m) {
    j["chainage_m"] = ri.chainage_m;
  }
  return j;
}

bool ParseSingleObservationJson(const Json& item, SignalObservation& out, std::string& err) {
  if (!item.is_object()) {
    err = "observation entry must be a JSON object";
    return false;
  }
  out = SignalObservation{};
  out.source_id = item.value("source_id", std::string{});
  if (out.source_id.empty()) {
    err = "observation missing required non-empty 'source_id'";
    return false;
  }
  const std::string tier_str = item.value("origin_tier", std::string{});
  if (!ParseOriginTier(tier_str, out.origin_tier)) {
    err = "observation has invalid or missing 'origin_tier': " + tier_str;
    return false;
  }
  if (!item.contains("event_time_utc_ns") || !item["event_time_utc_ns"].is_number_integer()) {
    err = "observation missing integer 'event_time_utc_ns'";
    return false;
  }
  const auto ev_ns = item["event_time_utc_ns"].get<std::int64_t>();
  if (ev_ns < 0) {
    err = "event_time_utc_ns must be >= 0";
    return false;
  }
  out.event_time_utc_ns = static_cast<std::uint64_t>(ev_ns);

  if (item.contains("ingested_at_utc_ns") && item["ingested_at_utc_ns"].is_number_integer()) {
    const auto in_ns = item["ingested_at_utc_ns"].get<std::int64_t>();
    if (in_ns < 0) {
      err = "ingested_at_utc_ns must be >= 0";
      return false;
    }
    out.ingested_at_utc_ns = static_cast<std::uint64_t>(in_ns);
  } else {
    out.ingested_at_utc_ns = 0ULL;  // Filled by engine with NowUtcNs()
  }

  if (item.contains("payload") && item["payload"].is_object()) {
    out.payload_json = item["payload"].dump();
  } else if (item.contains("payload_json") && item["payload_json"].is_string()) {
    out.payload_json = item["payload_json"].get<std::string>();
  } else {
    err = "observation missing 'payload' object";
    return false;
  }
  return true;
}

class LibhvRegimeServer final : public IRegimeServer {
 public:
  LibhvRegimeServer(RegimeServerConfig config, RegimeServerCallbacks callbacks)
      : cfg_(std::move(config)), cb_(std::move(callbacks)) {
    router_.GET("/api/v1/regime/status", [this](HttpRequest* req, HttpResponse* resp) {
      const auto snap = cb_.get_status ? cb_.get_status() : RegimeStatusSnapshot{};
      const bool strict_only = (req != nullptr && req->GetParam("strict_schema") == "1");
      return SetJsonResponse(resp, 200, kMediaJson, StatusSnapshotToJson(snap, strict_only));
    });

    router_.POST("/api/v1/regime/observations", [this](HttpRequest* req, HttpResponse* resp) {
      if (!cfg_.auth_token.empty()) {
        const std::string auth_hdr = req ? req->GetHeader("Authorization") : "";
        const std::string alt_hdr = req ? req->GetHeader("X-Muon-Auth-Token") : "";
        if (!muon::instrument::VerifyBearerToken(auth_hdr, alt_hdr, cfg_.auth_token)) {
          muon::instrument::AuditSafetyControlAction(
              "muon_regimed", "/api/v1/regime/observations",
              req ? req->GetHeader("X-Muon-Caller-Id") : "",
              req ? req->client_addr.ip : "", "unauthorized", false);
          resp->SetHeader("WWW-Authenticate", "Bearer realm=\"muon-regime\"");
          return SetProblemResponse(resp, 401, "https://muon.local/problems/unauthorized",
                                    "Unauthorized",
                                    "Valid Bearer token required to ingest observations",
                                    "/api/v1/regime/observations", "UNAUTHORIZED");
        }
      }
      if (!cb_.ingest_observations) {
        return SetProblemResponse(resp,
                                  503,
                                  "https://muon.local/problems/unavailable",
                                  "Unavailable",
                                  "RegimeEngine ingest callback not bound",
                                  "/api/v1/regime/observations",
                                  "UNAVAILABLE");
      }

      std::vector<SignalObservation> batch;
      try {
        const Json body = Json::parse(req->body);
        std::string parse_err;
        if (body.is_array()) {
          batch.reserve(body.size());
          for (const auto& item : body) {
            SignalObservation obs{};
            if (!ParseSingleObservationJson(item, obs, parse_err)) {
              return SetProblemResponse(resp,
                                        400,
                                        "https://muon.local/problems/bad-request",
                                        "Invalid observation",
                                        parse_err,
                                        "/api/v1/regime/observations",
                                        "INVALID_OBSERVATION");
            }
            batch.push_back(std::move(obs));
          }
        } else if (body.is_object() && body.contains("observations") &&
                   body["observations"].is_array()) {
          const auto& arr = body["observations"];
          batch.reserve(arr.size());
          for (const auto& item : arr) {
            SignalObservation obs{};
            if (!ParseSingleObservationJson(item, obs, parse_err)) {
              return SetProblemResponse(resp,
                                        400,
                                        "https://muon.local/problems/bad-request",
                                        "Invalid observation in batch",
                                        parse_err,
                                        "/api/v1/regime/observations",
                                        "INVALID_OBSERVATION");
            }
            batch.push_back(std::move(obs));
          }
        } else if (body.is_object()) {
          SignalObservation obs{};
          if (!ParseSingleObservationJson(body, obs, parse_err)) {
            return SetProblemResponse(resp,
                                      400,
                                      "https://muon.local/problems/bad-request",
                                      "Invalid observation",
                                      parse_err,
                                      "/api/v1/regime/observations",
                                      "INVALID_OBSERVATION");
          }
          batch.push_back(std::move(obs));
        } else {
          return SetProblemResponse(resp,
                                    400,
                                    "https://muon.local/problems/bad-request",
                                    "Invalid request body",
                                    "Expected JSON object or array",
                                    "/api/v1/regime/observations",
                                    "INVALID_BODY");
        }
      } catch (const std::exception& e) {
        return SetProblemResponse(resp,
                                  400,
                                  "https://muon.local/problems/bad-request",
                                  "Malformed JSON",
                                  e.what(),
                                  "/api/v1/regime/observations",
                                  "MALFORMED_JSON");
      }

      const auto res = cb_.ingest_observations(batch);
      if (!res.ok) {
        return SetProblemResponse(resp,
                                  res.status_code >= 400 ? res.status_code : 400,
                                  "https://muon.local/problems/ingest-error",
                                  "Observation ingest rejected",
                                  res.detail,
                                  "/api/v1/regime/observations",
                                  res.error_code.empty() ? "INGEST_FAILED" : res.error_code);
      }

      const auto snap = cb_.get_status ? cb_.get_status() : RegimeStatusSnapshot{};
      const Json reply = {
          {"accepted", true},
          {"ingested_count", res.ingested_count},
          {"live_count", res.live_count},
          {"backfill_count", res.backfill_count},
          {"reconciled_intervals", res.reconciled_intervals},
          {"state",
           ContextStateToJson(res.state, snap.boot_id, snap.sync_state, snap.uncertainty_ns)},
      };
      return SetJsonResponse(resp, 200, kMediaJson, reply);
    });

    router_.GET("/api/v1/regime/backfill", [this](HttpRequest* req, HttpResponse* resp) {
      if (!cb_.get_backfill) {
        return SetProblemResponse(resp,
                                  503,
                                  "https://muon.local/problems/unavailable",
                                  "Unavailable",
                                  "RegimeEngine backfill callback not bound",
                                  "/api/v1/regime/backfill",
                                  "UNAVAILABLE");
      }
      std::uint64_t since_id = 0;
      std::size_t limit = 1000;
      if (req != nullptr) {
        const std::string s_param = req->GetParam("since_id");
        if (!s_param.empty()) {
          try {
            since_id = std::stoull(s_param);
          } catch (...) {
            return SetProblemResponse(resp,
                                      400,
                                      "https://muon.local/problems/bad-request",
                                      "Invalid since_id",
                                      "since_id must be a non-negative integer",
                                      "/api/v1/regime/backfill",
                                      "INVALID_QUERY_PARAM");
          }
        }
        const std::string l_param = req->GetParam("limit");
        if (!l_param.empty()) {
          try {
            limit = static_cast<std::size_t>(std::stoull(l_param));
          } catch (...) {
            return SetProblemResponse(resp,
                                      400,
                                      "https://muon.local/problems/bad-request",
                                      "Invalid limit",
                                      "limit must be a positive integer",
                                      "/api/v1/regime/backfill",
                                      "INVALID_QUERY_PARAM");
          }
        }
      }

      const auto res = cb_.get_backfill(since_id, limit);
      Json items_arr = Json::array();
      Json ctx_arr = Json::array();
      Json ring_arr = Json::array();

      for (const auto& item : res.items) {
        if (item.kind == BackfillKind::kContextInterval) {
          Json ci_j = ContextIntervalToJson(item.context_interval);
          ctx_arr.push_back(ci_j);
          items_arr.push_back(Json{
              {"id", item.id},
              {"kind", "context_interval"},
              {"ingested_at_utc_ns", item.ingested_at_utc_ns},
              {"context_interval", std::move(ci_j)},
          });
        } else {
          Json ri_j = RingIntervalToJson(item.ring_interval);
          ring_arr.push_back(ri_j);
          items_arr.push_back(Json{
              {"id", item.id},
              {"kind", "tbm_ring_interval"},
              {"ingested_at_utc_ns", item.ingested_at_utc_ns},
              {"tbm_ring_interval", std::move(ri_j)},
          });
        }
      }

      const Json reply = {
          {"since_id", res.since_id},
          {"next_id", res.next_id},
          {"items", std::move(items_arr)},
          {"context_intervals", std::move(ctx_arr)},
          {"tbm_ring_intervals", std::move(ring_arr)},
      };
      return SetJsonResponse(resp, 200, kMediaJson, reply);
    });

    router_.GET("/api/v1/regime/events",
                [this](const HttpRequestPtr&, const HttpResponseWriterPtr& writer) {
                  writer->Begin();
                  writer->WriteStatus(HTTP_STATUS_OK);
                  writer->WriteHeader("Content-Type", "text/event-stream");
                  writer->WriteHeader("Cache-Control", "no-cache");
                  writer->WriteHeader("Connection", "keep-alive");
                  writer->EndHeaders();

                  {
                    std::lock_guard<std::mutex> lk(sse_mu_);
                    sse_clients_.insert(writer);
                  }
                  writer->onclose =
                      [this, weak = std::weak_ptr<hv::HttpResponseWriter>(writer)]() {
                        if (auto locked = weak.lock()) {
                          std::lock_guard<std::mutex> lk(sse_mu_);
                          sse_clients_.erase(locked);
                        }
                      };

                  const auto snap = cb_.get_status ? cb_.get_status() : RegimeStatusSnapshot{};
                  const std::uint64_t seq = ++fallback_seq_;
                  const Json init = {
                      {"specversion", "1.0"},
                      {"id", "reg-init-" + std::to_string(seq)},
                      {"source", "/muon/regime/" + cfg_.instance_id},
                      {"type", "muon.regime.status"},
                      {"time", CurrentUtcIso8601()},
                      {"datacontenttype", "application/json"},
                      {"muonseqno", seq},
                      {"data", StatusSnapshotToJson(snap, false)},
                  };
                  writer->SSEvent(init.dump(), "status");
                });

    router_.GET("/metrics", [this](HttpRequest*, HttpResponse* resp) {
      resp->SetHeader("Content-Type", kMediaOpenMetrics);
      resp->SetBody(cb_.get_openmetrics ? cb_.get_openmetrics() : "# EOF\n");
      return 200;
    });
  }

  ~LibhvRegimeServer() override { Stop(); }

  bool Start(std::string& error_out) override {
    if (running_) return true;
    if (!muon::instrument::ValidateBindHostAndAuth(cfg_.bind_host, cfg_.auth_token, error_out)) {
      return false;
    }
    server_.registerHttpService(&router_);
    server_.setHost(cfg_.bind_host.c_str());
    server_.setPort(static_cast<int>(cfg_.bind_port));
    server_.setThreadNum(1);
    const int rc = server_.start();
    if (rc != 0) {
      error_out = "libhv regime server failed to bind " + cfg_.bind_host + ":" +
                  std::to_string(cfg_.bind_port);
      return false;
    }
    running_ = true;
    bound_port_ = static_cast<std::uint16_t>(server_.port);
    return true;
  }

  void Stop() override {
    if (!running_) return;
    running_ = false;
    {
      std::lock_guard<std::mutex> lk(sse_mu_);
      sse_clients_.clear();
    }
    server_.stop();
  }

  std::uint16_t bound_port() const noexcept override { return bound_port_; }

  void PublishEvent(const RegimeCloudEvent& ev) override {
    Json data_obj = Json::object();
    if (!ev.data_json.empty()) {
      try {
        data_obj = Json::parse(ev.data_json);
      } catch (...) {
        data_obj = Json{{"raw", ev.data_json}};
      }
    }
    data_obj["severity"] = ev.severity;
    data_obj["message"] = ev.message;

    const std::uint64_t seq = (ev.seq > 0U) ? ev.seq : ++fallback_seq_;
    const Json ce = {
        {"specversion", "1.0"},
        {"id", ev.id.empty() ? ("reg-evt-" + std::to_string(seq)) : ev.id},
        {"source", ev.source.empty() ? ("/muon/regime/" + cfg_.instance_id) : ev.source},
        {"type", ev.type.empty() ? "muon.regime.event" : ev.type},
        {"time", CurrentUtcIso8601()},
        {"datacontenttype", "application/json"},
        {"muonseqno", seq},
        {"data", std::move(data_obj)},
    };
    const std::string payload = ce.dump();

    std::lock_guard<std::mutex> lk(sse_mu_);
    for (auto it = sse_clients_.begin(); it != sse_clients_.end();) {
      const auto& w = *it;
      if (!w || !w->isConnected()) {
        it = sse_clients_.erase(it);
        continue;
      }
      w->SSEvent(payload, "regime");
      ++it;
    }
  }

 private:
  RegimeServerConfig cfg_;
  RegimeServerCallbacks cb_;
  hv::HttpService router_;
  hv::HttpServer server_;
  bool running_{false};
  std::uint16_t bound_port_{0};
  std::mutex sse_mu_;
  std::unordered_set<HttpResponseWriterPtr> sse_clients_;
  std::atomic<std::uint64_t> fallback_seq_{0};
};

}  // namespace

std::unique_ptr<IRegimeServer> MakeLibhvRegimeServer(RegimeServerConfig config,
                                                     RegimeServerCallbacks callbacks) {
  return std::make_unique<LibhvRegimeServer>(std::move(config), std::move(callbacks));
}

}  // namespace muon::regime
