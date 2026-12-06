#include "muon/regime/regime_server.hh"

#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <sstream>
#include <string_view>
#include <utility>

#include <nlohmann/json.hpp>

#include "muon/regime/regime_engine.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/instrument.pb.h"

namespace muon::regime {

namespace {

using Json = nlohmann::json;

#ifndef MUON_INSTRUMENT_GIT_SHA
#define MUON_INSTRUMENT_GIT_SHA "unknown"
#endif

bool IsInprocEndpoint(std::string_view ep) noexcept {
  return ep.rfind("inproc://", 0U) == 0U;
}

muon::v1::Health ToProtoHealth(std::string_view h) noexcept {
  if (h == "fault") return muon::v1::HEALTH_FAULT;
  if (h == "degraded") return muon::v1::HEALTH_DEGRADED;
  if (h == "ok") return muon::v1::HEALTH_OK;
  return muon::v1::HEALTH_UNSPECIFIED;
}

muon::v1::SyncState ToProtoSyncState(std::string_view s) noexcept {
  if (s == "synced_ptp") return muon::v1::SYNC_STATE_PTP;
  if (s == "synced_gnss") return muon::v1::SYNC_STATE_GNSS;
  if (s == "holdover") return muon::v1::SYNC_STATE_HOLDOVER;
  if (s == "unsynced") return muon::v1::SYNC_STATE_UNSYNCED;
  return muon::v1::SYNC_STATE_NTP;
}

muon::v1::NoiseLevel ToProtoNoiseLevel(NoiseLevel n) noexcept {
  switch (n) {
    case NoiseLevel::kQuiet:
      return muon::v1::NOISE_LEVEL_QUIET;
    case NoiseLevel::kElevatedCoherent:
      return muon::v1::NOISE_LEVEL_ELEVATED_COHERENT;
    case NoiseLevel::kExtreme:
      return muon::v1::NOISE_LEVEL_EXTREME;
  }
  return muon::v1::NOISE_LEVEL_UNSPECIFIED;
}

muon::v1::MotionState ToProtoMotionState(MotionState m) noexcept {
  switch (m) {
    case MotionState::kStationary:
      return muon::v1::MOTION_STATE_STATIONARY;
    case MotionState::kMoving:
      return muon::v1::MOTION_STATE_MOVING;
  }
  return muon::v1::MOTION_STATE_UNSPECIFIED;
}

muon::v1::OriginTier ToProtoOriginTier(OriginTier o) noexcept {
  switch (o) {
    case OriginTier::kOfficialLog:
      return muon::v1::ORIGIN_TIER_OFFICIAL_LOG;
    case OriginTier::kExternalSensor:
      return muon::v1::ORIGIN_TIER_EXTERNAL_SENSOR;
    case OriginTier::kMuonIntrinsic:
      return muon::v1::ORIGIN_TIER_MUON_INTRINSIC;
    case OriginTier::kHoldover:
      return muon::v1::ORIGIN_TIER_HOLDOVER;
  }
  return muon::v1::ORIGIN_TIER_UNSPECIFIED;
}

muon::bb::RpcStatus MakeRpcError(int status,
                                  const std::string& code,
                                  const std::string& detail,
                                  const std::string& req_id = {}) {
  muon::bb::RpcStatus st = muon::bb::RpcStatus::Error(status, code, detail, code);
  st.request_id = req_id;
  return st;
}

Json ContextStateToJson(const ContextState& s) {
  Json j = {
      {"observed_at",
       {{"utc_ns", s.observed_utc_ns}, {"mono_ns", s.observed_mono_ns}}},
      {"noise_level", std::string(ToString(s.noise_level))},
      {"motion_state", std::string(ToString(s.motion_state))},
      {"regime_label", s.regime_label},
      {"confidence", s.confidence},
      {"origin_tier", std::string(ToString(s.origin_tier))},
      {"disagreement_active", s.disagreement_active},
  };
  if (s.has_ring_no) j["ring_no"] = s.ring_no;
  if (s.has_chainage_m) j["chainage_m"] = s.chainage_m;
  return j;
}

Json BackfillToJson(const BackfillQueryResult& q) {
  Json items_arr = Json::array();
  Json ctx_arr = Json::array();
  Json ring_arr = Json::array();

  for (const auto& it : q.items) {
    if (it.kind == BackfillKind::kContextInterval) {
      Json cj = {
          {"id", it.id},
          {"campaign_id", it.context_interval.campaign_id},
          {"revision", it.context_interval.revision},
          {"noise_level", std::string(ToString(it.context_interval.noise_level))},
          {"motion_state", std::string(ToString(it.context_interval.motion_state))},
          {"regime_label", it.context_interval.regime_label},
          {"confidence", it.context_interval.confidence},
          {"origin_tier", std::string(ToString(it.context_interval.origin_tier))},
          {"start_utc_ns", it.context_interval.start_utc_ns},
          {"end_utc_ns", it.context_interval.end_utc_ns},
          {"ingested_at_utc_ns", it.ingested_at_utc_ns},
      };
      ctx_arr.push_back(cj);
      cj["kind"] = "context_interval";
      items_arr.push_back(std::move(cj));
    } else {
      Json rj = {
          {"id", it.id},
          {"revision", it.ring_interval.revision},
          {"origin_tier", std::string(ToString(it.ring_interval.origin_tier))},
          {"ring_no", it.ring_interval.ring_no},
          {"start_utc_ns", it.ring_interval.start_utc_ns},
          {"end_utc_ns", it.ring_interval.end_utc_ns},
          {"ingested_at_utc_ns", it.ingested_at_utc_ns},
      };
      if (it.ring_interval.has_chainage_m) {
        rj["chainage_m"] = it.ring_interval.chainage_m;
      }
      ring_arr.push_back(rj);
      rj["kind"] = "tbm_ring_interval";
      items_arr.push_back(std::move(rj));
    }
  }
  return Json{
      {"since_id", q.since_id},
      {"next_id", q.next_id},
      {"items", std::move(items_arr)},
      {"context_intervals", std::move(ctx_arr)},
      {"tbm_ring_intervals", std::move(ring_arr)},
  };
}

bool ParseObservationObject(const Json& obj,
                            SignalObservation& out,
                            std::string& err_out) {
  if (!obj.is_object()) {
    err_out = "observation entry must be a JSON object";
    return false;
  }
  out = SignalObservation{};
  out.source_id = obj.value("source_id", std::string{"unknown"});
  const std::string tier_s = obj.value("origin_tier", std::string{});
  if (!ParseOriginTier(tier_s, out.origin_tier)) {
    err_out = "invalid or missing origin_tier: '" + tier_s + "'";
    return false;
  }
  if (obj.contains("event_time_utc_ns")) {
    if (!obj["event_time_utc_ns"].is_number_unsigned() &&
        !obj["event_time_utc_ns"].is_number_integer()) {
      err_out = "event_time_utc_ns must be integer";
      return false;
    }
    out.event_time_utc_ns = obj["event_time_utc_ns"].get<std::uint64_t>();
  } else {
    out.event_time_utc_ns = RegimeEngine::NowUtcNs();
  }
  if (obj.contains("ingested_at_utc_ns")) {
    out.ingested_at_utc_ns = obj["ingested_at_utc_ns"].get<std::uint64_t>();
  } else {
    out.ingested_at_utc_ns = RegimeEngine::NowUtcNs();
  }
  if (obj.contains("payload")) {
    out.payload_json = obj["payload"].is_string() ? obj["payload"].get<std::string>()
                                                  : obj["payload"].dump();
  } else if (obj.contains("payload_json") && obj["payload_json"].is_string()) {
    out.payload_json = obj["payload_json"].get<std::string>();
  } else {
    out.payload_json = obj.dump();
  }
  return true;
}

}  // namespace

muon::v1::RegimeStatus RegimeSnapshotToProto(const RegimeStatusSnapshot& snap) {
  muon::v1::RegimeStatus out;
  auto* id = out.mutable_identity();
  id->set_domain("regime");
  id->set_instance_id(snap.instance_id);
  id->set_target_id(snap.campaign_id);
  id->set_git_sha(MUON_INSTRUMENT_GIT_SHA);
  id->set_contract_version(1U);

  out.set_health(ToProtoHealth(snap.health));

  auto* st = out.mutable_state();
  auto* ts = st->mutable_observed_at();
  ts->set_utc_ns(snap.state.observed_utc_ns);
  ts->set_mono_ns(snap.state.observed_mono_ns);
  ts->set_boot_id(snap.boot_id);
  const std::uint64_t unc = std::min<std::uint64_t>(
      snap.uncertainty_ns, std::numeric_limits<std::uint32_t>::max());
  ts->set_uncertainty_ns(static_cast<std::uint32_t>(unc));
  ts->set_sync_state(ToProtoSyncState(snap.sync_state));

  st->set_noise_level(ToProtoNoiseLevel(snap.state.noise_level));
  st->set_motion_state(ToProtoMotionState(snap.state.motion_state));
  st->set_regime_label(snap.state.regime_label);
  st->set_confidence(snap.state.confidence);
  st->set_origin_tier(ToProtoOriginTier(snap.state.origin_tier));
  st->set_disagreement_active(snap.state.disagreement_active);
  if (snap.state.has_ring_no) {
    st->set_ring_no(snap.state.ring_no);
  }
  if (snap.state.has_chainage_m) {
    st->set_chainage_m(snap.state.chainage_m);
  }
  return out;
}

class BackboneRegimeServer final : public IRegimeServer {
 public:
  BackboneRegimeServer(RegimeServerConfig config, RegimeServerCallbacks callbacks)
      : cfg_(std::move(config)), cb_(std::move(callbacks)) {}

  ~BackboneRegimeServer() override { Stop(); }

  bool Start(std::string& error_out) override {
    std::lock_guard<std::mutex> lk(life_mu_);
    if (running_.load(std::memory_order_acquire)) {
      return true;
    }
    try {
      if (cfg_.shared_context != nullptr) {
        ctx_ = cfg_.shared_context;
      } else {
        const bool inproc = IsInprocEndpoint(cfg_.rpc_endpoint) &&
                            (cfg_.state_endpoint.empty() || cfg_.state_endpoint == "none" ||
                             IsInprocEndpoint(cfg_.state_endpoint));
        owned_ctx_ = std::make_unique<muon::bb::BackboneContext>(inproc ? 0 : 1);
        ctx_ = owned_ctx_.get();
      }

      if (cfg_.shared_state_pub != nullptr) {
        state_pub_ = cfg_.shared_state_pub;
      } else if (!cfg_.state_endpoint.empty() && cfg_.state_endpoint != "none") {
        owned_state_pub_ =
            std::make_unique<muon::bb::StatePublisher>(*ctx_, cfg_.state_endpoint);
        state_pub_ = owned_state_pub_.get();
      }

      muon::bb::ServiceEndpoint* ep = cfg_.shared_rpc_endpoint;
      if (ep == nullptr) {
        owned_host_ = std::make_unique<muon::bb::NodeHost>(*ctx_);
        ep = &owned_host_->add_endpoint("regime", cfg_.rpc_endpoint);
      }

      RegisterHandlers(*ep);

      if (owned_state_pub_) {
        owned_state_pub_->start();
      }
      if (owned_host_) {
        owned_host_->start_all();
      }

      running_.store(true, std::memory_order_release);
      PublishCurrentStatus();
      return true;
    } catch (const std::exception& ex) {
      error_out = ex.what();
      StopLocked();
      return false;
    }
  }

  void Stop() override {
    std::lock_guard<std::mutex> lk(life_mu_);
    StopLocked();
  }

  const std::string& rpc_endpoint() const noexcept override { return cfg_.rpc_endpoint; }
  const std::string& state_endpoint() const noexcept override { return cfg_.state_endpoint; }

  void PublishEvent(const RegimeCloudEvent& event) override {
    if (!state_pub_ || !running_.load(std::memory_order_acquire)) {
      return;
    }
    Json ev = {
        {"specversion", "1.0"},
        {"id", event.id},
        {"source", event.source},
        {"type", event.type},
        {"severity", event.severity},
        {"message", event.message},
    };
    if (!event.data_json.empty()) {
      auto parsed = Json::parse(event.data_json, nullptr, false);
      ev["data"] = parsed.is_discarded() ? Json(event.data_json) : std::move(parsed);
    }
    state_pub_->publish("telemetry/regime_events", ev.dump());
  }

  void PublishCurrentStatus() override {
    if (!state_pub_ || !cb_.get_status) {
      return;
    }
    const auto snap = cb_.get_status();
    const auto proto = RegimeSnapshotToProto(snap);
    state_pub_->publish_proto("regime/status", proto);
    state_pub_->publish_proto("station/context", proto.state());
  }

 private:
  void StopLocked() {
    running_.store(false, std::memory_order_release);
    if (owned_host_) {
      owned_host_->stop_all();
      owned_host_.reset();
    }
    if (owned_state_pub_) {
      owned_state_pub_->stop();
      owned_state_pub_.reset();
    }
    if (owned_ctx_) {
      owned_ctx_->shutdown();
      owned_ctx_.reset();
    }
    state_pub_ = nullptr;
    ctx_ = nullptr;
  }

  void RegisterHandlers(muon::bb::ServiceEndpoint& ep) {
    for (const char* svc : {"regime", "muon.v1.RegimeService"}) {
      ep.register_handler<muon::v1::CommandRequest, muon::v1::RegimeStatus>(
          svc, "GetStatus",
          [this](const muon::bb::RpcContext&, const muon::v1::CommandRequest&,
                 muon::v1::RegimeStatus& rep) {
            if (!cb_.get_status) {
              return MakeRpcError(500, "NO_CALLBACK", "get_status callback missing");
            }
            rep = RegimeSnapshotToProto(cb_.get_status());
            return muon::bb::RpcStatus::Ok();
          });

      ep.register_handler<muon::v1::CommandRequest, muon::v1::CommandResponse>(
          svc, "IngestObservations",
          [this](const muon::bb::RpcContext& rctx, const muon::v1::CommandRequest& req,
                 muon::v1::CommandResponse& rep) {
            const std::string rid = !req.request_id().empty() ? req.request_id() : rctx.request_id;
            if (!cb_.ingest_observations) {
              return MakeRpcError(500, "NO_CALLBACK", "ingest_observations missing", rid);
            }
            Json body;
            try {
              body = Json::parse(req.json_params().empty() ? "{}" : req.json_params());
            } catch (const std::exception& ex) {
              return MakeRpcError(400, "INVALID_JSON", ex.what(), rid);
            }
            std::vector<SignalObservation> batch;
            std::string err;
            if (body.is_object() && body.contains("observations") &&
                body["observations"].is_array()) {
              for (const auto& item : body["observations"]) {
                SignalObservation obs{};
                if (!ParseObservationObject(item, obs, err)) {
                  return MakeRpcError(400, "INVALID_OBSERVATION", err, rid);
                }
                batch.push_back(std::move(obs));
              }
            } else if (body.is_array()) {
              for (const auto& item : body) {
                SignalObservation obs{};
                if (!ParseObservationObject(item, obs, err)) {
                  return MakeRpcError(400, "INVALID_OBSERVATION", err, rid);
                }
                batch.push_back(std::move(obs));
              }
            } else {
              SignalObservation obs{};
              if (!ParseObservationObject(body, obs, err)) {
                return MakeRpcError(400, "INVALID_OBSERVATION", err, rid);
              }
              batch.push_back(std::move(obs));
            }

            const auto res = cb_.ingest_observations(batch);
            PublishCurrentStatus();

            rep.set_request_id(rid);
            rep.set_accepted(res.ok);
            rep.set_state(res.state.regime_label);
            rep.set_health(res.ok ? muon::v1::HEALTH_OK : muon::v1::HEALTH_FAULT);
            rep.set_error_code(res.error_code);
            rep.set_message(res.detail);
            const Json summary = {
                {"accepted", res.ok},
                {"ingested_count", res.ingested_count},
                {"live_count", res.live_count},
                {"backfill_count", res.backfill_count},
                {"reconciled_intervals", res.reconciled_intervals},
                {"state", ContextStateToJson(res.state)},
            };
            rep.set_action_summary(summary.dump());
            if (!res.ok) {
              return MakeRpcError(res.status_code != 0 ? res.status_code : 400, res.error_code,
                                  res.detail, rid);
            }
            return muon::bb::RpcStatus::Ok();
          });

      ep.register_handler<muon::v1::CommandRequest, muon::v1::CommandResponse>(
          svc, "GetBackfill",
          [this](const muon::bb::RpcContext& rctx, const muon::v1::CommandRequest& req,
                 muon::v1::CommandResponse& rep) {
            const std::string rid = !req.request_id().empty() ? req.request_id() : rctx.request_id;
            if (!cb_.get_backfill) {
              return MakeRpcError(500, "NO_CALLBACK", "get_backfill missing", rid);
            }
            std::uint64_t since_id = 0U;
            std::size_t limit = 500U;
            if (!req.json_params().empty()) {
              try {
                const Json j = Json::parse(req.json_params());
                if (j.is_object()) {
                  since_id = j.value("since_id", std::uint64_t{0});
                  limit = j.value("limit", std::size_t{500});
                }
              } catch (const std::exception& ex) {
                return MakeRpcError(400, "INVALID_JSON", ex.what(), rid);
              }
            }
            const auto bf = cb_.get_backfill(since_id, limit);
            rep.set_request_id(rid);
            rep.set_accepted(true);
            rep.set_health(muon::v1::HEALTH_OK);
            rep.set_action_summary(BackfillToJson(bf).dump());
            return muon::bb::RpcStatus::Ok();
          });
    }
  }

  RegimeServerConfig cfg_;
  RegimeServerCallbacks cb_;
  std::mutex life_mu_;
  std::atomic<bool> running_{false};
  std::unique_ptr<muon::bb::BackboneContext> owned_ctx_;
  std::unique_ptr<muon::bb::NodeHost> owned_host_;
  std::unique_ptr<muon::bb::StatePublisher> owned_state_pub_;
  muon::bb::BackboneContext* ctx_{nullptr};
  muon::bb::StatePublisher* state_pub_{nullptr};
};

std::unique_ptr<IRegimeServer> MakeBackboneRegimeServer(RegimeServerConfig config,
                                                        RegimeServerCallbacks callbacks) {
  return std::make_unique<BackboneRegimeServer>(std::move(config), std::move(callbacks));
}

}  // namespace muon::regime
