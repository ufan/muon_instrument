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
#include "muon/v1/regime.pb.h"

namespace muon::regime {

namespace {

using Json = nlohmann::json;

#ifndef MUON_INSTRUMENT_GIT_SHA
#define MUON_INSTRUMENT_GIT_SHA "unknown"
#endif

bool IsInprocEndpoint(std::string_view ep) noexcept {
  return ep.rfind("inproc://", 0U) == 0U;
}

bool IsServiceOrCoreCaller(const muon::backbone::ControlContext& rctx) noexcept {
  if (rctx.auth_source.rfind("gateway", 0U) == 0U || rctx.auth_source == "tcp_unverified") {
    return false;
  }
  if (!muon::backbone::IsLocalKernelPeer(rctx)) {
    return false;
  }
  return rctx.role == "service" || rctx.caller == "muon_instrument_core" ||
         rctx.caller == "muon_stationd" || rctx.principal == "instrument_core" ||
         rctx.principal == "coordinator" || rctx.principal == "service";
}

bool IsLocalBreakGlassRequest(const muon::backbone::ControlContext& rctx) noexcept {
  return rctx.auth_source == "local_break_glass";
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

muon::backbone::ControlStatus MakeRpcError(int status,
                                  const std::string& code,
                                  const std::string& detail,
                                  const std::string& req_id = {}) {
  muon::backbone::ControlStatus st = muon::backbone::ControlStatus::Error(status, code, detail, code);
  st.request_id = req_id;
  return st;
}

void FillContextStateProto(const ContextState& s,
                           const std::string& boot_id,
                           std::uint64_t uncertainty_ns,
                           std::string_view sync_state,
                           muon::v1::ContextState* st) {
  if (!st) return;
  auto* ts = st->mutable_observed_at();
  ts->set_utc_ns(s.observed_utc_ns);
  ts->set_mono_ns(s.observed_mono_ns);
  ts->set_boot_id(boot_id);
  const std::uint64_t unc = std::min<std::uint64_t>(
      uncertainty_ns, std::numeric_limits<std::uint32_t>::max());
  ts->set_uncertainty_ns(static_cast<std::uint32_t>(unc));
  ts->set_sync_state(ToProtoSyncState(sync_state));
  st->set_noise_level(ToProtoNoiseLevel(s.noise_level));
  st->set_motion_state(ToProtoMotionState(s.motion_state));
  st->set_regime_label(s.regime_label);
  st->set_confidence(s.confidence);
  st->set_origin_tier(ToProtoOriginTier(s.origin_tier));
  st->set_disagreement_active(s.disagreement_active);
  if (s.has_ring_no) {
    st->set_ring_no(s.ring_no);
  }
  if (s.has_chainage_m) {
    st->set_chainage_m(s.chainage_m);
  }
}

bool ProtoObservationToNative(const muon::v1::SignalObservation& src,
                              SignalObservation& out,
                              std::string& err_out) {
  out = SignalObservation{};
  out.event_time_utc_ns = src.event_time_utc_ns();
  out.ingested_at_utc_ns = src.ingested_at_utc_ns();

  switch (src.source()) {
    case muon::v1::SIGNAL_SOURCE_OFFICIAL_LOG:
      out.origin_tier = OriginTier::kOfficialLog;
      out.source_id = "official_log";
      break;
    case muon::v1::SIGNAL_SOURCE_PLC_TELEMETRY:
      out.origin_tier = OriginTier::kOfficialLog;
      out.source_id = "plc_telemetry";
      break;
    case muon::v1::SIGNAL_SOURCE_SCHEDULE:
      out.origin_tier = OriginTier::kOfficialLog;
      out.source_id = "schedule";
      break;
    case muon::v1::SIGNAL_SOURCE_VIBRATION_EXTERNAL:
      out.origin_tier = OriginTier::kExternalSensor;
      out.source_id = "vibration/external";
      break;
    case muon::v1::SIGNAL_SOURCE_VIBRATION_INTERNAL:
      out.origin_tier = OriginTier::kExternalSensor;
      out.source_id = "vibration/internal";
      break;
    case muon::v1::SIGNAL_SOURCE_MUON_INTRINSIC:
      out.origin_tier = OriginTier::kMuonIntrinsic;
      out.source_id = "muon_online_pipe";
      break;
    default:
      err_out = "unsupported SignalSourceKind in SignalObservation";
      return false;
  }

  switch (src.detail_case()) {
    case muon::v1::SignalObservation::kVibration: {
      const auto& v = src.vibration();
      if (!v.instance_id().empty()) {
        out.source_id = v.instance_id();
      }
      const Json j = {
          {"instance_id", out.source_id},
          {"zone", (src.source() == muon::v1::SIGNAL_SOURCE_VIBRATION_EXTERNAL) ? "external"
                                                                                : "internal"},
          {"dynamic_rms_g", v.dynamic_rms_g()},
          {"vel_norm_mm_s", v.vel_norm_mm_s()},
          {"shock_detected", v.shock_detected()},
      };
      out.payload_json = j.dump();
      return true;
    }
    case muon::v1::SignalObservation::kTbm: {
      const auto& t = src.tbm();
      Json j = Json::object();
      if (!t.raw_json().empty()) {
        auto parsed = Json::parse(t.raw_json(), nullptr, false);
        if (parsed.is_object()) {
          j = std::move(parsed);
        }
      }
      if (t.has_ring_no()) j["ring_no"] = t.ring_no();
      if (t.has_chainage_m()) j["chainage_m"] = t.chainage_m();
      if (!t.shield_state().empty()) j["SHIELD_STATE"] = t.shield_state();
      if (t.has_advance_rate_mm_min()) j["advance_rate_mm_min"] = t.advance_rate_mm_min();
      if (t.has_cutterhead_rpm()) j["cutterhead_rpm"] = t.cutterhead_rpm();
      if (t.has_thrust_kn()) j["thrust_kn"] = t.thrust_kn();
      out.payload_json = j.dump();
      return true;
    }
    case muon::v1::SignalObservation::kSchedule: {
      const auto& s = src.schedule();
      Json j = {
          {"window_label", s.window_label()},
          {"SHIELD_STATE", s.expected_state()},
      };
      if (s.has_planned_ring_no()) j["ring_no"] = s.planned_ring_no();
      out.payload_json = j.dump();
      return true;
    }
    case muon::v1::SignalObservation::kMuonIntrinsic: {
      const auto& m = src.muon_intrinsic();
      const Json j = {
          {"raw_rate_hz", m.raw_rate_hz()},
          {"clean_rate_hz", m.clean_rate_hz()},
          {"trigger_rate_hz", m.trigger_rate_hz()},
          {"event_rate_hz", m.trigger_rate_hz()},
          {"splash_fraction", m.splash_fraction()},
      };
      out.payload_json = j.dump();
      return true;
    }
    default:
      err_out = "SignalObservation detail oneof is unset";
      return false;
  }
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
  FillContextStateProto(snap.state, snap.boot_id, snap.uncertainty_ns, snap.sync_state,
                        out.mutable_state());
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
        owned_ctx_ = std::make_unique<muon::backbone::BackboneContext>(inproc ? 0 : 1);
        ctx_ = owned_ctx_.get();
      }

      if (cfg_.shared_state_pub != nullptr) {
        state_pub_ = cfg_.shared_state_pub;
      } else if (!cfg_.state_endpoint.empty() && cfg_.state_endpoint != "none") {
        owned_state_pub_ =
            std::make_unique<muon::backbone::StatePublisher>(*ctx_, cfg_.state_endpoint);
        state_pub_ = owned_state_pub_.get();
      }

      muon::backbone::ControlServer* ep = cfg_.shared_rpc_endpoint;
      if (ep == nullptr) {
        owned_host_ = std::make_unique<muon::backbone::ControlNodeHost>(*ctx_);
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
    std::lock_guard<std::mutex> lk(pub_mu_);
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
    if (!running_.load(std::memory_order_acquire) || !cb_.get_status) {
      return;
    }
    const auto snap = cb_.get_status();
    const auto proto = RegimeSnapshotToProto(snap);
    std::lock_guard<std::mutex> lk(pub_mu_);
    if (!state_pub_ || !running_.load(std::memory_order_acquire)) {
      return;
    }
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
    {
      std::lock_guard<std::mutex> lk(pub_mu_);
      state_pub_ = nullptr;
    }
    if (owned_state_pub_) {
      owned_state_pub_->stop();
      owned_state_pub_.reset();
    }
    if (owned_ctx_) {
      owned_ctx_->shutdown();
      owned_ctx_.reset();
    }
    ctx_ = nullptr;
  }

  void RegisterHandlers(muon::backbone::ControlServer& ep) {
    for (const char* svc : {"regime", "muon.v1.RegimeService"}) {
      ep.register_handler<muon::v1::GetStatusRequest, muon::v1::RegimeStatus>(
          svc, "GetStatus",
          [this](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
                 muon::v1::RegimeStatus& rep) {
            if (!cb_.get_status) {
              return MakeRpcError(500, "NO_CALLBACK", "get_status callback missing");
            }
            rep = RegimeSnapshotToProto(cb_.get_status());
            return muon::backbone::ControlStatus::Ok();
          });

      ep.register_handler<muon::v1::IngestObservationsRequest,
                          muon::v1::IngestObservationsResponse>(
          svc, "IngestObservations",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::IngestObservationsRequest& req,
                 muon::v1::IngestObservationsResponse& rep) {
            const std::string rid = rctx.request_id;
            if (!cb_.ingest_observations_with_mode && !cb_.ingest_observations) {
              return MakeRpcError(500, "NO_CALLBACK", "ingest_observations missing", rid);
            }
            std::vector<SignalObservation> batch;
            batch.reserve(static_cast<std::size_t>(req.observations_size()));
            std::string err;
            for (const auto& item : req.observations()) {
              SignalObservation obs{};
              if (!ProtoObservationToNative(item, obs, err)) {
                return MakeRpcError(400, "INVALID_OBSERVATION", err, rid);
              }
              batch.push_back(std::move(obs));
            }

            const std::uint64_t ref_utc =
                req.has_reference_utc_ns() ? req.reference_utc_ns() : 0ULL;
            const IngestResult res =
                cb_.ingest_observations_with_mode
                    ? cb_.ingest_observations_with_mode(batch, req.replay_mode(), ref_utc)
                    : cb_.ingest_observations(batch);
            PublishCurrentStatus();

            rep.set_accepted(res.ok);
            rep.set_ingested_count(static_cast<std::uint32_t>(res.ingested_count));
            rep.set_live_count(static_cast<std::uint32_t>(res.live_count));
            rep.set_backfill_count(static_cast<std::uint32_t>(res.backfill_count));
            FillContextStateProto(res.state, "local-boot-0", 10000000ULL, "synced_ntp",
                                  rep.mutable_current_state());
            rep.set_message(res.detail);
            if (!res.ok) {
              return MakeRpcError(res.status_code != 0 ? res.status_code : 400, res.error_code,
                                  res.detail, rid);
            }
            return muon::backbone::ControlStatus::Ok();
          });

      ep.register_handler<muon::v1::GetBackfillRequest, muon::v1::GetBackfillResponse>(
          svc, "GetBackfill",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::GetBackfillRequest& req,
                 muon::v1::GetBackfillResponse& rep) {
            const std::string rid = rctx.request_id;
            const std::size_t limit =
                (req.limit() > 0U) ? static_cast<std::size_t>(req.limit()) : 500U;
            if (cb_.query_backfill) {
              const auto w = cb_.query_backfill(req.start_utc_ns(), req.end_utc_ns(), limit);
              for (const auto& ci : w.intervals) {
                auto* dst = rep.add_intervals();
                dst->set_valid_from_utc_ns(ci.start_utc_ns);
                dst->set_valid_to_utc_ns(ci.end_utc_ns);
                ContextState st{};
                st.observed_utc_ns = ci.start_utc_ns;
                st.noise_level = ci.noise_level;
                st.motion_state = ci.motion_state;
                st.regime_label = ci.regime_label;
                st.confidence = ci.confidence;
                st.origin_tier = ci.origin_tier;
                FillContextStateProto(st, "local-boot-0", 10000000ULL, "synced_ntp",
                                      dst->mutable_state());
              }
              for (const auto& ri : w.ring_intervals) {
                auto* dst = rep.add_ring_intervals();
                dst->set_ring_no(ri.ring_no);
                if (ri.has_chainage_m) {
                  dst->set_chainage_m(ri.chainage_m);
                }
                dst->set_start_utc_ns(ri.start_utc_ns);
                dst->set_stop_utc_ns(ri.end_utc_ns);
                dst->set_valid(true);
              }
              return muon::backbone::ControlStatus::Ok();
            }
            if (!cb_.get_backfill) {
              return MakeRpcError(500, "NO_CALLBACK", "get_backfill missing", rid);
            }
            const auto bf = cb_.get_backfill(0ULL, limit);
            for (const auto& it : bf.items) {
              if (it.kind == BackfillKind::kContextInterval) {
                const auto& ci = it.context_interval;
                if (req.start_utc_ns() > 0ULL && ci.start_utc_ns < req.start_utc_ns() &&
                    (ci.end_utc_ns == 0ULL || ci.end_utc_ns < req.start_utc_ns())) {
                  continue;
                }
                if (req.end_utc_ns() > 0ULL && ci.start_utc_ns > req.end_utc_ns()) {
                  continue;
                }
                auto* dst = rep.add_intervals();
                dst->set_valid_from_utc_ns(ci.start_utc_ns);
                dst->set_valid_to_utc_ns(ci.end_utc_ns);
                ContextState st{};
                st.observed_utc_ns = ci.start_utc_ns;
                st.noise_level = ci.noise_level;
                st.motion_state = ci.motion_state;
                st.regime_label = ci.regime_label;
                st.confidence = ci.confidence;
                st.origin_tier = ci.origin_tier;
                FillContextStateProto(st, "local-boot-0", 10000000ULL, "synced_ntp",
                                      dst->mutable_state());
              } else {
                const auto& ri = it.ring_interval;
                if (req.start_utc_ns() > 0ULL && ri.start_utc_ns < req.start_utc_ns() &&
                    (ri.end_utc_ns == 0ULL || ri.end_utc_ns < req.start_utc_ns())) {
                  continue;
                }
                if (req.end_utc_ns() > 0ULL && ri.start_utc_ns > req.end_utc_ns()) {
                  continue;
                }
                auto* dst = rep.add_ring_intervals();
                dst->set_ring_no(ri.ring_no);
                if (ri.has_chainage_m) dst->set_chainage_m(ri.chainage_m);
                dst->set_start_utc_ns(ri.start_utc_ns);
                dst->set_stop_utc_ns(ri.end_utc_ns);
                dst->set_valid(true);
              }
            }
            return muon::backbone::ControlStatus::Ok();
          });

      ep.register_handler<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(
          svc, "ManageLease",
          [this](const muon::backbone::ControlContext& rctx,
                 const muon::v1::ManageLeaseRequest& req,
                 muon::v1::ManageLeaseResponse& rep) {
            std::lock_guard<std::mutex> lk(lease_mu_);
            const auto now_mono = std::chrono::steady_clock::now();
            const std::uint64_t now_ns = static_cast<std::uint64_t>(std::max<std::int64_t>(
                0, std::chrono::duration_cast<std::chrono::nanoseconds>(now_mono.time_since_epoch())
                       .count()));
            if (lease_active_ && now_ns >= lease_.expires_mono_ns()) {
              lease_active_ = false;
              lease_.Clear();
            }
            const std::uint64_t ttl_ns =
                static_cast<std::uint64_t>(req.ttl_seconds() > 0U ? req.ttl_seconds() : 30U) *
                1000000000ULL;
            const std::string owner = !req.holder().empty() ? req.holder()
                                                            : std::string{"operator"};
            auto fill_ok = [&](std::string msg, bool include_token) {
              rep.set_ok(true);
              rep.set_message(std::move(msg));
              if (lease_active_) {
                *rep.mutable_lease() = lease_;
                if (!include_token) {
                  rep.mutable_lease()->clear_token();
                }
              }
              return muon::backbone::ControlStatus::Ok();
            };
            auto fail_with = [&](int code, std::string ec, std::string msg) {
              rep.set_ok(false);
              rep.set_error_code(ec);
              rep.set_message(msg);
              if (lease_active_) {
                *rep.mutable_lease() = lease_;
                rep.mutable_lease()->clear_token();
              }
              return MakeRpcError(code, ec, msg, rctx.request_id);
            };

            switch (req.action()) {
              case muon::v1::LEASE_ACTION_GET:
              case muon::v1::LEASE_ACTION_UNSPECIFIED:
                return fill_ok("lease status", false);
              case muon::v1::LEASE_ACTION_ACQUIRE: {
                const bool valid_existing =
                    lease_active_ && !req.token().empty() && !lease_.token().empty() &&
                    muon::backbone::ConstantTimeTokenEquals(req.token(), lease_.token());
                if (lease_active_ && !valid_existing) {
                  return fail_with(423, "LEASE_LOCKED_BY_OTHER",
                                   "regime lease held by '" + lease_.holder() + "'");
                }
                if (!lease_active_) {
                  lease_.set_token(muon::backbone::GenerateCsprngToken("regime-lease-"));
                }
                lease_.set_holder(owner);
                lease_.set_acquired_mono_ns(now_ns);
                lease_.set_expires_mono_ns(now_ns + ttl_ns);
                lease_.set_manual_override(req.manual_override());
                lease_active_ = true;
                return fill_ok("lease acquired", true);
              }
              case muon::v1::LEASE_ACTION_RENEW:
                if (!lease_active_) {
                  return fail_with(400, "LEASE_NOT_ACTIVE", "no active regime lease");
                }
                if (req.token().empty() || lease_.token().empty() ||
                    !muon::backbone::ConstantTimeTokenEquals(req.token(), lease_.token())) {
                  return fail_with(423, "LEASE_LOCKED_BY_OTHER",
                                   "regime lease token mismatch");
                }
                lease_.set_expires_mono_ns(now_ns + ttl_ns);
                return fill_ok("lease renewed", true);
              case muon::v1::LEASE_ACTION_RELEASE:
                if (!lease_active_) {
                  return fill_ok("no active lease", false);
                }
                if (req.token().empty() || lease_.token().empty() ||
                    !muon::backbone::ConstantTimeTokenEquals(req.token(), lease_.token())) {
                  return fail_with(423, "LEASE_LOCKED_BY_OTHER",
                                   "regime lease token mismatch");
                }
                lease_active_ = false;
                lease_.Clear();
                return fill_ok("lease released", false);
              case muon::v1::LEASE_ACTION_FORCE_RECLAIM: {
                std::string bg_deny;
                const bool is_bg = IsLocalBreakGlassRequest(rctx) &&
                                   muon::backbone::IsAuthorizedLocalBreakGlassPeer(rctx, &bg_deny);
                if (!IsServiceOrCoreCaller(rctx) && !is_bg) {
                  return fail_with(
                      403,
                      IsLocalBreakGlassRequest(rctx) ? "BREAK_GLASS_LOCAL_ONLY"
                                                     : "FORCE_RECLAIM_FORBIDDEN",
                      !bg_deny.empty()
                          ? bg_deny
                          : "FORCE_RECLAIM is restricted to InstrumentCore or local SO_PEERCRED break-glass");
                }
                const std::string eff_owner =
                    is_bg ? ("break_glass:" + muon::backbone::ResolvePeerUsername(rctx.peer_uid))
                          : owner;
                lease_.set_token(muon::backbone::GenerateCsprngToken("regime-lease-"));
                lease_.set_holder(eff_owner);
                lease_.set_acquired_mono_ns(now_ns);
                lease_.set_expires_mono_ns(now_ns + ttl_ns);
                lease_.set_manual_override(is_bg ? true : req.manual_override());
                lease_active_ = true;
                return fill_ok("lease reclaimed", true);
              }
              default:
                return fail_with(400, "INVALID_LEASE_ACTION", "unknown lease action");
            }
          });
    }
  }

  RegimeServerConfig cfg_;
  RegimeServerCallbacks cb_;
  std::mutex life_mu_;
  std::mutex pub_mu_;
  std::mutex lease_mu_;
  bool lease_active_{false};
  muon::v1::ControlLease lease_{};
  std::atomic<bool> running_{false};
  std::unique_ptr<muon::backbone::BackboneContext> owned_ctx_;
  std::unique_ptr<muon::backbone::ControlNodeHost> owned_host_;
  std::unique_ptr<muon::backbone::StatePublisher> owned_state_pub_;
  muon::backbone::BackboneContext* ctx_{nullptr};
  muon::backbone::StatePublisher* state_pub_{nullptr};
};

std::unique_ptr<IRegimeServer> MakeBackboneRegimeServer(RegimeServerConfig config,
                                                        RegimeServerCallbacks callbacks) {
  return std::make_unique<BackboneRegimeServer>(std::move(config), std::move(callbacks));
}

}  // namespace muon::regime
