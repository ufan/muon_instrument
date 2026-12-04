#include "muon/instrument/instrument_server.hh"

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
  resp->SetBody(body.dump());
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
           {"contract_version", 1},
       }},
      {"campaign_id", st.campaign_id},
      {"mode", st.mode},
      {"lifecycle", std::string(CampaignStateMachine::ToString(st.lifecycle))},
      {"regime", std::string(CampaignStateMachine::ToString(st.regime))},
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
           {"active_sha256", st.active_threshold_sha256},
           {"active_file", st.active_threshold_file},
           {"lkg_sha256", st.lkg_threshold_sha256},
           {"lkg_file", st.lkg_threshold_file},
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

    router_.POST("/api/v1/instrument/campaign/start", [this](HttpRequest*, HttpResponse* resp) {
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

    router_.POST("/api/v1/instrument/campaign/stop", [this](HttpRequest*, HttpResponse* resp) {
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
      const auto r = cb_.set_mode(mreq);
      if (!r.ok) {
        return SetProblemResponse(resp, r.status_code, "https://muon.local/problems/mode-error",
                                  "Mode change rejected", r.detail, "/api/v1/instrument/mode",
                                  r.error_code);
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
