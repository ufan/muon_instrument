#include "muon/instrument/instrument_server.hh"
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

namespace muon::instrument {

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
  // Mandatory Stage-2 libhv guardrail: ALWAYS use SetHeader("Content-Type", ...).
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

Json StatusToJson(const InstrumentStatusSnapshot& st) {
  return Json{
      {"service",
       {
           {"domain", "instrument"},
           {"instance_id", st.instance_id},
           {"machine_id", st.machine_id},
           {"contract_version", 2},
       }},
      {"campaign_id", st.campaign_id},
      {"mode", st.mode},
      {"safety",
       {
           {"state", std::string(CampaignStateMachine::ToString(st.safety))},
           {"reason", st.safety_reason},
           {"maintenance_bypass_active", st.maintenance_bypass_active},
           {"maintenance_bypass_remaining_s", st.maintenance_bypass_remaining_s},
           {"maintenance_bypass_reason", st.maintenance_bypass_reason},
           {"maintenance_bypass_operator_id", st.maintenance_bypass_operator_id},
           {"maintenance_bypass_scope", st.maintenance_bypass_scope},
       }},
      {"lifecycle", std::string(CampaignStateMachine::ToString(st.lifecycle))},
      {"regime", std::string(CampaignStateMachine::ToString(st.regime))},
      {"context",
       {
           {"noise_level", std::string(CampaignStateMachine::ToString(st.noise_level))},
           {"motion_state", std::string(CampaignStateMachine::ToString(st.motion_state))},
           {"regime_label", st.regime_label},
           {"origin_tier", st.context_origin_tier},
           {"disagreement_active", st.context_disagreement},
       }},
      {"health", st.health},
      {"lease",
       {
           {"held", st.lease_held},
           {"lease_id", st.lease_id},
       }},
      {"manual_auto_revert",
       {
           {"armed", st.manual_auto_revert_armed},
           {"remaining_seconds", st.manual_auto_revert_remaining_s},
       }},
      {"thresholds",
       {
           {"hardware_policy", ToString(st.hardware_threshold_policy)},
           {"threshold_epoch_id", st.threshold_epoch_id},
           {"active_sha256", st.active_threshold_sha256},
           {"active_file", st.active_threshold_file},
           {"lkg_sha256", st.lkg_threshold_sha256},
           {"lkg_file", st.lkg_threshold_file},
       }},
      {"feedback",
       {
           {"blanked", st.feedback_blanked},
           {"ewma_rate_hz", st.feedback_ewma_rate_hz},
           {"cusum_pos", st.feedback_cusum_pos},
           {"cusum_neg", st.feedback_cusum_neg},
           {"slow_drift_flagged", st.feedback_slow_drift_flagged},
           {"blank_epochs_total", st.feedback_blank_epochs},
       }},
      {"conditions_bridge",
       {
           {"gas_gain_iovs_written", st.gas_gain_iovs_written},
           {"attitude_iovs_written", st.attitude_iovs_written},
           {"extrinsics_iovs_written", st.extrinsics_iovs_written},
           {"context_iovs_written", st.context_iovs_written},
       }},
      {"domains",
       {
           {"degraded_detail", st.domains.degraded_detail},
           {"lv_online", st.domains.lv_online},
           {"hv_online", st.domains.hv_online},
           {"gas_online", st.domains.gas_online},
           {"env_internal_online", st.domains.env_internal_online},
           {"env_external_online", st.domains.env_external_online},
           {"vibration_internal_online", st.domains.vibration_internal_online},
           {"vibration_external_online", st.domains.vibration_external_online},
           {"pose_online", st.domains.pose_online},
           {"regimed_online", st.domains.regimed_online},
           {"box_temp_c", st.domains.box_temp_c},
           {"box_humidity_rh", st.domains.box_humidity_rh},
           {"ambient_temp_c", st.domains.ambient_temp_c},
           {"box_pressure_kpa", st.domains.box_pressure_kpa},
           {"gas_flow_in_sccm", st.domains.gas_flow_in_sccm},
           {"mean_mesh_voltage_v", st.domains.mean_mesh_voltage_v},
           {"vib_internal_vel_mm_s", st.domains.vib_internal_vel_mm_s},
           {"vib_external_vel_mm_s", st.domains.vib_external_vel_mm_s},
           {"vib_transmissibility", st.domains.vib_transmissibility},
           {"vib_shock_detected", st.domains.vib_shock_detected},
           {"pose_roll_deg", st.domains.pose_roll_deg},
           {"pose_pitch_deg", st.domains.pose_pitch_deg},
           {"pose_yaw_deg", st.domains.pose_yaw_deg},
           {"ring_no", st.domains.has_ring_no ? Json(st.domains.ring_no) : Json(nullptr)},
       }},
      {"last_baseline",
       {
           {"run_id", st.last_baseline_run_id},
           {"sha256", st.last_baseline_sha256},
       }},
      {"counters",
       {
           {"baselines_completed", st.baselines_completed},
           {"baselines_deferred_excavating", st.baselines_deferred_excavating},
           {"canaries_passed", st.canaries_passed},
           {"canaries_failed", st.canaries_failed},
           {"rollbacks_executed", st.rollbacks_executed},
           {"safety_preemptions_executed", st.safety_preemptions_executed},
           {"hot_strips_masked_runtime", st.hot_strips_masked_runtime},
           {"transitions_total", st.transitions_total},
       }},
      {"latest_trigger_rate_1s_hz", st.latest_trigger_rate_1s_hz},
      {"latest_trigger_rate_10s_hz", st.latest_trigger_rate_10s_hz},
      {"last_error", st.last_error},
  };
}

class LibhvInstrumentServer final : public IInstrumentServer {
 public:
  LibhvInstrumentServer(InstrumentServerConfig config, InstrumentServerCallbacks callbacks)
      : cfg_(std::move(config)), cb_(std::move(callbacks)) {
    router_.GET("/api/v1/instrument/status", [this](HttpRequest*, HttpResponse* resp) {
      const auto st = cb_.get_status ? cb_.get_status() : InstrumentStatusSnapshot{};
      return SetJsonResponse(resp, 200, kMediaJson, StatusToJson(st));
    });

    router_.POST("/api/v1/instrument/campaign/start", [this](HttpRequest* req, HttpResponse* resp) {
      if (!CheckMutatingAuth(req, resp, "/api/v1/instrument/campaign/start")) return 401;
      AuditSafetyControlAction("muon_instrumentd", "/api/v1/instrument/campaign/start",
                               ExtractCallerId(req), req ? req->client_addr.ip : "",
                               "start_campaign", true);
      if (!cb_.start_campaign) {
        return SetProblemResponse(resp, 503, "https://muon.local/problems/unavailable",
                                  "Unavailable", "Coordinator callback not bound",
                                  "/api/v1/instrument/campaign/start", "UNAVAILABLE");
      }
      const auto r = cb_.start_campaign();
      if (!r.ok) {
        return SetProblemResponse(resp, r.status_code, "https://muon.local/problems/state-error",
                                  "Start campaign rejected", r.detail,
                                  "/api/v1/instrument/campaign/start", r.error_code);
      }
      return SetJsonResponse(resp, 200, kMediaJson,
                             Json{{"accepted", true}, {"status", StatusToJson(r.snapshot)}});
    });

    router_.POST("/api/v1/instrument/campaign/stop", [this](HttpRequest* req, HttpResponse* resp) {
      if (!CheckMutatingAuth(req, resp, "/api/v1/instrument/campaign/stop")) return 401;
      AuditSafetyControlAction("muon_instrumentd", "/api/v1/instrument/campaign/stop",
                               ExtractCallerId(req), req ? req->client_addr.ip : "",
                               "stop_campaign", true);
      if (!cb_.stop_campaign) {
        return SetProblemResponse(resp, 503, "https://muon.local/problems/unavailable",
                                  "Unavailable", "Coordinator callback not bound",
                                  "/api/v1/instrument/campaign/stop", "UNAVAILABLE");
      }
      const auto r = cb_.stop_campaign();
      return SetJsonResponse(resp, 200, kMediaJson,
                             Json{{"accepted", r.ok}, {"status", StatusToJson(r.snapshot)}});
    });

    router_.POST("/api/v1/instrument/mode", [this](HttpRequest* req, HttpResponse* resp) {
      if (!CheckMutatingAuth(req, resp, "/api/v1/instrument/mode")) return 401;
      if (!cb_.set_mode) {
        return SetProblemResponse(resp, 503, "https://muon.local/problems/unavailable",
                                  "Unavailable", "Coordinator callback not bound",
                                  "/api/v1/instrument/mode", "UNAVAILABLE");
      }
      ModeChangeRequest mreq{};
      try {
        const Json body = Json::parse(req->body);
        mreq.mode = body.value("mode", std::string{});
        mreq.reason = body.value("reason", std::string{});
        if (body.contains("auto_revert_seconds") && body["auto_revert_seconds"].is_number_integer()) {
          mreq.has_auto_revert_override = true;
          const int v = body["auto_revert_seconds"].get<int>();
          mreq.auto_revert_seconds = (v > 0) ? static_cast<std::uint32_t>(v) : 0U;
        }
      } catch (const std::exception& e) {
        return SetProblemResponse(resp, 400, "https://muon.local/problems/bad-request",
                                  "Malformed JSON", e.what(), "/api/v1/instrument/mode",
                                  "MALFORMED_JSON");
      }
      AuditSafetyControlAction("muon_instrumentd", "/api/v1/instrument/mode",
                               ExtractCallerId(req), req ? req->client_addr.ip : "",
                               mreq.mode + ":" + mreq.reason, true);
      const auto r = cb_.set_mode(mreq);
      if (!r.ok) {
        return SetProblemResponse(resp, r.status_code, "https://muon.local/problems/mode-error",
                                  "Mode change rejected", r.detail, "/api/v1/instrument/mode",
                                  r.error_code);
      }
      return SetJsonResponse(resp, 200, kMediaJson,
                             Json{{"accepted", true}, {"status", StatusToJson(r.snapshot)}});
    });

    router_.POST("/api/v1/instrument/safety/ack", [this](HttpRequest* req, HttpResponse* resp) {
      if (!CheckMutatingAuth(req, resp, "/api/v1/instrument/safety/ack")) return 401;
      if (!cb_.safety_ack) {
        return SetProblemResponse(resp, 503, "https://muon.local/problems/unavailable",
                                  "Unavailable", "Safety ack callback not bound",
                                  "/api/v1/instrument/safety/ack", "UNAVAILABLE");
      }
      SafetyAckRequest areq{};
      if (!req->body.empty()) {
        try {
          const Json body = Json::parse(req->body);
          areq.reason = body.value("reason", std::string{});
        } catch (const std::exception& e) {
          return SetProblemResponse(resp, 400, "https://muon.local/problems/bad-request",
                                    "Malformed JSON", e.what(), "/api/v1/instrument/safety/ack",
                                    "MALFORMED_JSON");
        }
      }
      AuditSafetyControlAction("muon_instrumentd", "/api/v1/instrument/safety/ack",
                               ExtractCallerId(req), req ? req->client_addr.ip : "",
                               areq.reason, true);
      const auto r = cb_.safety_ack(areq);
      if (!r.ok) {
        return SetProblemResponse(resp, r.status_code, "https://muon.local/problems/safety-error",
                                  "Safety acknowledgment rejected", r.detail,
                                  "/api/v1/instrument/safety/ack", r.error_code);
      }
      return SetJsonResponse(resp, 200, kMediaJson,
                             Json{{"accepted", true}, {"status", StatusToJson(r.snapshot)}});
    });

    router_.POST("/api/v1/instrument/safety/bypass", [this](HttpRequest* req, HttpResponse* resp) {
      if (!CheckMutatingAuth(req, resp, "/api/v1/instrument/safety/bypass")) return 401;
      if (!cb_.safety_bypass) {
        return SetProblemResponse(resp, 503, "https://muon.local/problems/unavailable",
                                  "Unavailable", "Safety bypass callback not bound",
                                  "/api/v1/instrument/safety/bypass", "UNAVAILABLE");
      }
      SafetyBypassRequest breq{};
      try {
        const Json body = Json::parse(req->body);
        std::int64_t ttl64 = 0;
        if (body.contains("ttl_seconds")) {
          if (!body["ttl_seconds"].is_number_integer()) {
            return SetProblemResponse(resp, 400, "https://muon.local/problems/bad-request",
                                      "Invalid ttl_seconds",
                                      "ttl_seconds must be an integer in [0, 86400]",
                                      "/api/v1/instrument/safety/bypass", "INVALID_TTL");
          }
          ttl64 = body["ttl_seconds"].get<std::int64_t>();
          if (ttl64 > 86400) {
            return SetProblemResponse(resp, 400, "https://muon.local/problems/bad-request",
                                      "Invalid ttl_seconds",
                                      "maintenance_bypass ttl_seconds must be <= 86400.",
                                      "/api/v1/instrument/safety/bypass", "TTL_TOO_LARGE");
          }
        }
        breq.ttl_seconds = (ttl64 > 0) ? static_cast<std::uint32_t>(ttl64) : 0U;
        breq.reason = body.value("reason", std::string{});
        breq.operator_id = body.value("operator_id", std::string{});
        if (body.contains("scope")) {
          if (!body["scope"].is_array()) {
            return SetProblemResponse(resp, 400, "https://muon.local/problems/bad-request",
                                      "Invalid scope", "scope must be an array of strings",
                                      "/api/v1/instrument/safety/bypass", "INVALID_SCOPE");
          }
          for (const auto& item : body["scope"]) {
            if (!item.is_string()) {
              return SetProblemResponse(resp, 400, "https://muon.local/problems/bad-request",
                                        "Invalid scope", "scope entries must be strings",
                                        "/api/v1/instrument/safety/bypass", "INVALID_SCOPE");
            }
            breq.scope.push_back(item.get<std::string>());
          }
        }
      } catch (const std::exception& e) {
        return SetProblemResponse(resp, 400, "https://muon.local/problems/bad-request",
                                  "Malformed JSON", e.what(),
                                  "/api/v1/instrument/safety/bypass", "MALFORMED_JSON");
      }
      const std::string caller =
          !breq.operator_id.empty() ? breq.operator_id : ExtractCallerId(req);
      AuditSafetyControlAction("muon_instrumentd", "/api/v1/instrument/safety/bypass", caller,
                               req ? req->client_addr.ip : "",
                               "ttl=" + std::to_string(breq.ttl_seconds) + " " + breq.reason, true);
      const auto r = cb_.safety_bypass(breq);
      if (!r.ok) {
        return SetProblemResponse(resp, r.status_code, "https://muon.local/problems/safety-error",
                                  "Safety bypass rejected", r.detail,
                                  "/api/v1/instrument/safety/bypass", r.error_code);
      }
      return SetJsonResponse(resp, 200, kMediaJson,
                             Json{{"accepted", true}, {"status", StatusToJson(r.snapshot)}});
    });

    router_.GET("/api/v1/instrument/events",
                [this](const HttpRequestPtr&, const HttpResponseWriterPtr& writer) {
                  writer->Begin();
                  writer->WriteStatus(HTTP_STATUS_OK);
                  writer->WriteHeader("Content-Type", "text/event-stream");
                  writer->WriteHeader("Cache-Control", "no-cache");
                  writer->WriteHeader("Connection", "keep-alive");
                  writer->EndHeaders();

                  const auto st = cb_.get_status ? cb_.get_status() : InstrumentStatusSnapshot{};
                  const std::uint64_t seq = ++fallback_seq_;
                  const Json init = {
                      {"specversion", "1.0"},
                      {"id", "inst-init-" + std::to_string(seq)},
                      {"source", "/muon/instrument/" + cfg_.instance_id},
                      {"type", "muon.instrument.status"},
                      {"time", CurrentUtcIso8601()},
                      {"datacontenttype", "application/json"},
                      {"data", StatusToJson(st)},
                  };
                  writer->SSEvent(init.dump(), "status");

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
                });

    router_.GET("/metrics", [this](HttpRequest*, HttpResponse* resp) {
      resp->SetHeader("Content-Type", kMediaOpenMetrics);
      resp->SetBody(cb_.get_openmetrics ? cb_.get_openmetrics() : "# EOF\n");
      return 200;
    });
  }

  ~LibhvInstrumentServer() override { Stop(); }

  bool Start(std::string& error_out) override {
    if (running_) return true;
    if (!ValidateBindHostAndAuth(cfg_.bind_host, cfg_.auth_token, error_out)) {
      return false;
    }
    server_.registerHttpService(&router_);
    server_.setHost(cfg_.bind_host.c_str());
    server_.setPort(static_cast<int>(cfg_.bind_port));
    server_.setThreadNum(1);
    const int rc = server_.start();
    if (rc != 0) {
      error_out = "libhv instrument server failed to bind " + cfg_.bind_host + ":" +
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

  void PublishEvent(const InstrumentCloudEvent& ev) override {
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
        {"id", ev.id.empty() ? ("inst-evt-" + std::to_string(seq)) : ev.id},
        {"source", ev.source.empty() ? ("/muon/instrument/" + cfg_.instance_id) : ev.source},
        {"type", ev.type.empty() ? "muon.instrument.event" : ev.type},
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
      w->SSEvent(payload, "instrument");
      ++it;
    }
  }

 private:
  static std::string ExtractCallerId(HttpRequest* req) {
    if (req == nullptr) return "";
    const std::string cid = req->GetHeader("X-Muon-Caller-Id");
    return !cid.empty() ? cid : req->client_addr.ip;
  }

  bool CheckMutatingAuth(HttpRequest* req, HttpResponse* resp, const std::string& endpoint) {
    if (cfg_.auth_token.empty()) return true;
    const std::string auth_hdr = req ? req->GetHeader("Authorization") : "";
    const std::string alt_hdr = req ? req->GetHeader("X-Muon-Auth-Token") : "";
    if (VerifyBearerToken(auth_hdr, alt_hdr, cfg_.auth_token)) {
      return true;
    }
    AuditSafetyControlAction("muon_instrumentd", endpoint, ExtractCallerId(req),
                             req ? req->client_addr.ip : "", "unauthorized", false);
    resp->SetHeader("WWW-Authenticate", "Bearer realm=\"muon-instrument\"");
    (void)SetProblemResponse(resp, 401, "https://muon.local/problems/unauthorized",
                             "Unauthorized", "Valid Bearer token required for control surface",
                             endpoint, "UNAUTHORIZED");
    return false;
  }

  InstrumentServerConfig cfg_;
  InstrumentServerCallbacks cb_;
  hv::HttpService router_;
  hv::HttpServer server_;
  bool running_{false};
  std::uint16_t bound_port_{0};
  std::mutex sse_mu_;
  std::unordered_set<HttpResponseWriterPtr> sse_clients_;
  std::atomic<std::uint64_t> fallback_seq_{0};
};

}  // namespace

std::unique_ptr<IInstrumentServer> MakeLibhvInstrumentServer(InstrumentServerConfig config,
                                                             InstrumentServerCallbacks callbacks) {
  return std::make_unique<LibhvInstrumentServer>(std::move(config), std::move(callbacks));
}

}  // namespace muon::instrument
