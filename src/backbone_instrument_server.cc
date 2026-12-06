#include "muon/instrument/instrument_server.hh"

#include <atomic>
#include <chrono>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

#include "muon/backbone/backbone.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/instrument.pb.h"

namespace muon::instrument {

namespace {

using Json = nlohmann::json;

#ifndef MUON_INSTRUMENT_GIT_SHA
#define MUON_INSTRUMENT_GIT_SHA "unknown"
#endif

bool IsInprocEndpoint(std::string_view ep) noexcept {
  return ep.rfind("inproc://", 0U) == 0U;
}

std::uint64_t NowUtcNs() noexcept {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
}

std::uint64_t NowMonoNs() noexcept {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

muon::v1::Health ToProtoHealth(std::string_view h) noexcept {
  if (h == "fault") return muon::v1::HEALTH_FAULT;
  if (h == "degraded") return muon::v1::HEALTH_DEGRADED;
  if (h == "ok") return muon::v1::HEALTH_OK;
  return muon::v1::HEALTH_UNSPECIFIED;
}

muon::bb::RpcStatus MakeRpcError(int status,
                                  const std::string& code,
                                  const std::string& detail,
                                  const std::string& req_id = {}) {
  muon::bb::RpcStatus st = muon::bb::RpcStatus::Error(status, code, detail, code);
  st.request_id = req_id;
  return st;
}

void FillDomainSummary(muon::v1::StationOverview& ov,
                       const std::string& domain,
                       bool configured,
                       bool online,
                       const std::string& detail,
                       const std::string& state = {}) {
  if (!configured) return;
  auto* ds = ov.add_domains();
  ds->set_domain(domain);
  ds->set_instance_id(domain);
  ds->set_health(online ? muon::v1::HEALTH_OK : muon::v1::HEALTH_DEGRADED);
  ds->set_state(!state.empty() ? state : (online ? "online" : "stale"));
  ds->set_summary(detail);
  ds->set_observed_utc_ns(NowUtcNs());
}

muon::v1::CoordinatorStatus SnapshotToCoordinatorProto(const InstrumentStatusSnapshot& s) {
  muon::v1::CoordinatorStatus out;
  auto* id = out.mutable_identity();
  id->set_domain("coordinator");
  id->set_instance_id(s.instance_id);
  id->set_target_id(s.machine_id);
  id->set_git_sha(MUON_INSTRUMENT_GIT_SHA);
  id->set_contract_version(1U);

  out.set_health(ToProtoHealth(s.health));
  auto* ts = out.mutable_observed_at();
  ts->set_utc_ns(NowUtcNs());
  ts->set_mono_ns(NowMonoNs());
  ts->set_sync_state(muon::v1::SYNC_STATE_NTP);

  out.set_safety_state(std::string(CampaignStateMachine::ToString(s.safety)));
  out.set_lifecycle_state(std::string(CampaignStateMachine::ToString(s.lifecycle)));
  out.set_context_state(
      !s.regime_label.empty()
          ? s.regime_label
          : (std::string(CampaignStateMachine::ToString(s.noise_level)) + ":" +
             std::string(CampaignStateMachine::ToString(s.motion_state))));
  out.set_campaign_id(s.campaign_id);
  out.set_current_run_id(s.last_baseline_run_id);
  out.set_threshold_epoch_id(s.threshold_epoch_id);
  out.set_geometry_epoch_id(1U);

  auto* lease = out.mutable_lease();
  lease->set_holder(s.lease_held ? s.instance_id : std::string{"manual"});
  lease->set_token(s.lease_id);
  lease->set_manual_override(s.mode == "manual");

  auto* bp = out.mutable_maintenance_bypass();
  bp->set_active(s.maintenance_bypass_active);
  bp->set_reason(s.maintenance_bypass_reason);
  bp->set_issued_by(s.maintenance_bypass_operator_id);
  bp->set_remaining_seconds(s.maintenance_bypass_remaining_s);

  if (!s.domains.degraded_detail.empty()) {
    out.add_degraded_domains(s.domains.degraded_detail);
  }
  if (!s.safety_reason.empty()) {
    out.add_fault_domains(s.safety_reason);
  }
  return out;
}

muon::v1::StationOverview BuildDefaultOverview(const InstrumentStatusSnapshot& s) {
  muon::v1::StationOverview ov;
  *ov.mutable_coordinator() = SnapshotToCoordinatorProto(s);
  FillDomainSummary(ov, "lv", s.domains.lv_online, s.domains.lv_online, "");
  FillDomainSummary(ov, "hv", s.domains.hv_online, s.domains.hv_online,
                    "mean=" + std::to_string(static_cast<int>(s.domains.mean_mesh_voltage_v)) + "V");
  FillDomainSummary(ov, "gas", s.domains.gas_online, s.domains.gas_online,
                    "flow=" + std::to_string(s.domains.gas_flow_in_sccm) + "sccm P=" +
                        std::to_string(s.domains.box_pressure_kpa) + "kPa");
  FillDomainSummary(ov, "env/internal", s.domains.env_internal_online,
                    s.domains.env_internal_online,
                    "T=" + std::to_string(s.domains.box_temp_c) + "C");
  FillDomainSummary(ov, "env/external", s.domains.env_external_online,
                    s.domains.env_external_online,
                    "T=" + std::to_string(s.domains.ambient_temp_c) + "C");
  FillDomainSummary(ov, "vibration/internal", s.domains.vibration_internal_online,
                    s.domains.vibration_internal_online,
                    "vel=" + std::to_string(s.domains.vib_internal_vel_mm_s) + "mm/s");
  FillDomainSummary(ov, "vibration/external", s.domains.vibration_external_online,
                    s.domains.vibration_external_online,
                    "vel=" + std::to_string(s.domains.vib_external_vel_mm_s) + "mm/s");
  FillDomainSummary(ov, "pose", s.domains.pose_online, s.domains.pose_online, "");
  FillDomainSummary(ov, "regime", s.domains.regimed_online, s.domains.regimed_online,
                    s.regime_label);
  return ov;
}

void FillControlReply(const std::string& req_id,
                      const ControlActionResult& r,
                      muon::v1::CommandResponse& rep) {
  rep.set_request_id(req_id);
  rep.set_accepted(r.ok);
  rep.set_state(std::string(CampaignStateMachine::ToString(r.snapshot.lifecycle)));
  rep.set_health(ToProtoHealth(r.snapshot.health));
  rep.set_error_code(r.error_code);
  rep.set_message(r.detail);
  const Json summary = {
      {"mode", r.snapshot.mode},
      {"safety", CampaignStateMachine::ToString(r.snapshot.safety)},
      {"lifecycle", CampaignStateMachine::ToString(r.snapshot.lifecycle)},
      {"lease_held", r.snapshot.lease_held},
      {"lease_id", r.snapshot.lease_id},
      {"threshold_epoch_id", r.snapshot.threshold_epoch_id},
  };
  rep.set_action_summary(summary.dump());
}

muon::bb::RpcStatus StatusFromControlAction(const ControlActionResult& r,
                                           const std::string& req_id) {
  if (r.ok) {
    return muon::bb::RpcStatus::Ok();
  }
  const int st = (r.status_code >= 400 && r.status_code < 600) ? r.status_code : 409;
  return MakeRpcError(st, r.error_code.empty() ? "REJECTED" : r.error_code, r.detail, req_id);
}

}  // namespace

class BackboneInstrumentServer final : public IInstrumentServer {
 public:
  BackboneInstrumentServer(InstrumentServerConfig config, InstrumentServerCallbacks callbacks)
      : cfg_(std::move(config)), cb_(std::move(callbacks)) {}

  ~BackboneInstrumentServer() override { Stop(); }

  bool Start(std::string& error_out) override {
    std::lock_guard<std::mutex> lk(life_mu_);
    if (running_.load(std::memory_order_acquire)) {
      return true;
    }
    try {
      if (cfg_.shared_context != nullptr) {
        ctx_ = static_cast<muon::bb::BackboneContext*>(cfg_.shared_context);
      } else {
        const bool inproc = IsInprocEndpoint(cfg_.rpc_endpoint) &&
                            (cfg_.state_endpoint.empty() || cfg_.state_endpoint == "none" ||
                             IsInprocEndpoint(cfg_.state_endpoint));
        owned_ctx_ = std::make_unique<muon::bb::BackboneContext>(inproc ? 0 : 1);
        ctx_ = owned_ctx_.get();
      }

      if (cfg_.shared_state_pub != nullptr) {
        state_pub_ = static_cast<muon::bb::StatePublisher*>(cfg_.shared_state_pub);
      } else if (!cfg_.state_endpoint.empty() && cfg_.state_endpoint != "none") {
        owned_state_pub_ =
            std::make_unique<muon::bb::StatePublisher>(*ctx_, cfg_.state_endpoint);
        state_pub_ = owned_state_pub_.get();
      }

      muon::bb::ServiceEndpoint* ep =
          static_cast<muon::bb::ServiceEndpoint*>(cfg_.shared_rpc_endpoint);
      if (ep == nullptr) {
        owned_host_ = std::make_unique<muon::bb::NodeHost>(*ctx_);
        ep = &owned_host_->add_endpoint("station", cfg_.rpc_endpoint);
      }

      RegisterHandlers(*ep);

      if (owned_state_pub_) {
        owned_state_pub_->start();
      }
      if (owned_host_) {
        owned_host_->start_all();
      }

      running_.store(true, std::memory_order_release);
      PublishCurrentState();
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

  std::string rpc_endpoint() const override { return cfg_.rpc_endpoint; }
  std::string state_endpoint() const override { return cfg_.state_endpoint; }

  void PublishEvent(const InstrumentCloudEvent& ev) override {
    PublishCurrentState();
    if (!state_pub_ || !running_.load(std::memory_order_acquire)) {
      return;
    }
    Json ce = {
        {"specversion", "1.0"},
        {"id", ev.id},
        {"source", ev.source},
        {"type", ev.type},
        {"severity", ev.severity},
        {"message", ev.message},
    };
    if (!ev.data_json.empty()) {
      auto parsed = Json::parse(ev.data_json, nullptr, false);
      ce["data"] = parsed.is_discarded() ? Json(ev.data_json) : std::move(parsed);
    }
    state_pub_->publish("telemetry/coordinator_events", ce.dump());
  }

  void PublishCurrentState() override {
    if (!state_pub_ || !cb_.get_status) {
      return;
    }
    const auto snap = cb_.get_status();
    const auto proto = SnapshotToCoordinatorProto(snap);
    state_pub_->publish_proto("coordinator/status", proto);

    if (cb_.fill_overview_proto_bytes) {
      std::string bytes = cb_.fill_overview_proto_bytes();
      if (!bytes.empty()) {
        state_pub_->publish("station/overview", bytes);
        return;
      }
    }
    const auto ov = BuildDefaultOverview(snap);
    state_pub_->publish_proto("station/overview", ov);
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
    const std::vector<const char*> services = {
        "station",
        "coordinator",
        "instrument",
        "muon.v1.StationService",
        "muon.v1.CoordinatorService",
    };

    for (const char* svc : services) {
      ep.register_handler<muon::v1::CommandRequest, muon::v1::CoordinatorStatus>(
          svc, "GetStatus",
          [this](const muon::bb::RpcContext&, const muon::v1::CommandRequest&,
                 muon::v1::CoordinatorStatus& rep) {
            if (!cb_.get_status) {
              return MakeRpcError(500, "NO_CALLBACK", "get_status missing");
            }
            rep = SnapshotToCoordinatorProto(cb_.get_status());
            return muon::bb::RpcStatus::Ok();
          });

      ep.register_handler<muon::v1::CommandRequest, muon::v1::StationOverview>(
          svc, "GetOverview",
          [this](const muon::bb::RpcContext&, const muon::v1::CommandRequest&,
                 muon::v1::StationOverview& rep) {
            if (!cb_.get_status) {
              return MakeRpcError(500, "NO_CALLBACK", "get_status missing");
            }
            if (cb_.fill_overview_proto_bytes) {
              const std::string bytes = cb_.fill_overview_proto_bytes();
              if (!bytes.empty() && rep.ParseFromString(bytes)) {
                return muon::bb::RpcStatus::Ok();
              }
            }
            rep = BuildDefaultOverview(cb_.get_status());
            return muon::bb::RpcStatus::Ok();
          });

      ep.register_handler<muon::v1::CommandRequest, muon::v1::CommandResponse>(
          svc, "StartCampaign",
          [this](const muon::bb::RpcContext& rctx, const muon::v1::CommandRequest& req,
                 muon::v1::CommandResponse& rep) {
            const std::string rid = !req.request_id().empty() ? req.request_id() : rctx.request_id;
            if (!cb_.start_campaign) {
              return MakeRpcError(500, "NO_CALLBACK", "start_campaign missing", rid);
            }
            const auto r = cb_.start_campaign();
            PublishCurrentState();
            FillControlReply(rid, r, rep);
            return StatusFromControlAction(r, rid);
          });

      ep.register_handler<muon::v1::CommandRequest, muon::v1::CommandResponse>(
          svc, "StopCampaign",
          [this](const muon::bb::RpcContext& rctx, const muon::v1::CommandRequest& req,
                 muon::v1::CommandResponse& rep) {
            const std::string rid = !req.request_id().empty() ? req.request_id() : rctx.request_id;
            if (!cb_.stop_campaign) {
              return MakeRpcError(500, "NO_CALLBACK", "stop_campaign missing", rid);
            }
            const auto r = cb_.stop_campaign();
            PublishCurrentState();
            FillControlReply(rid, r, rep);
            return StatusFromControlAction(r, rid);
          });

      ep.register_handler<muon::v1::CommandRequest, muon::v1::CommandResponse>(
          svc, "SetMode",
          [this](const muon::bb::RpcContext& rctx, const muon::v1::CommandRequest& req,
                 muon::v1::CommandResponse& rep) {
            const std::string rid = !req.request_id().empty() ? req.request_id() : rctx.request_id;
            if (!cb_.set_mode) {
              return MakeRpcError(500, "NO_CALLBACK", "set_mode missing", rid);
            }
            ModeChangeRequest mreq{};
            try {
              const Json j = req.json_params().empty() ? Json::object()
                                                       : Json::parse(req.json_params());
              if (!j.is_object()) {
                return MakeRpcError(400, "INVALID_PARAMETERS", "json_params must be object", rid);
              }
              mreq.mode = j.value("mode", req.command());
              mreq.reason = j.value("reason", std::string{});
              if (j.contains("auto_revert_seconds") && j["auto_revert_seconds"].is_number()) {
                mreq.has_auto_revert_override = true;
                mreq.auto_revert_seconds = j["auto_revert_seconds"].get<std::uint32_t>();
              }
            } catch (const std::exception& ex) {
              return MakeRpcError(400, "INVALID_JSON", ex.what(), rid);
            }
            const auto r = cb_.set_mode(mreq);
            PublishCurrentState();
            FillControlReply(rid, r, rep);
            return StatusFromControlAction(r, rid);
          });

      ep.register_handler<muon::v1::CommandRequest, muon::v1::CommandResponse>(
          svc, "SafetyAck",
          [this](const muon::bb::RpcContext& rctx, const muon::v1::CommandRequest& req,
                 muon::v1::CommandResponse& rep) {
            const std::string rid = !req.request_id().empty() ? req.request_id() : rctx.request_id;
            if (!cb_.safety_ack) {
              return MakeRpcError(500, "NO_CALLBACK", "safety_ack missing", rid);
            }
            SafetyAckRequest sreq{};
            try {
              const Json j = req.json_params().empty() ? Json::object()
                                                       : Json::parse(req.json_params());
              if (j.is_object()) {
                sreq.reason = j.value("reason", std::string{"operator_ack"});
              }
            } catch (const std::exception& ex) {
              return MakeRpcError(400, "INVALID_JSON", ex.what(), rid);
            }
            const auto r = cb_.safety_ack(sreq);
            PublishCurrentState();
            FillControlReply(rid, r, rep);
            return StatusFromControlAction(r, rid);
          });

      ep.register_handler<muon::v1::CommandRequest, muon::v1::CommandResponse>(
          svc, "SafetyBypass",
          [this](const muon::bb::RpcContext& rctx, const muon::v1::CommandRequest& req,
                 muon::v1::CommandResponse& rep) {
            const std::string rid = !req.request_id().empty() ? req.request_id() : rctx.request_id;
            if (!cb_.safety_bypass) {
              return MakeRpcError(500, "NO_CALLBACK", "safety_bypass missing", rid);
            }
            SafetyBypassRequest breq{};
            try {
              const Json j = req.json_params().empty() ? Json::object()
                                                       : Json::parse(req.json_params());
              if (!j.is_object()) {
                return MakeRpcError(400, "INVALID_PARAMETERS", "json_params must be object", rid);
              }
              breq.ttl_seconds = j.value("ttl_seconds", std::uint32_t{0});
              breq.reason = j.value("reason", std::string{});
              breq.operator_id = j.value("operator_id", req.issued_by());
              if (j.contains("scope") && j["scope"].is_array()) {
                for (const auto& s : j["scope"]) {
                  if (s.is_string()) breq.scope.push_back(s.get<std::string>());
                }
              }
            } catch (const std::exception& ex) {
              return MakeRpcError(400, "INVALID_JSON", ex.what(), rid);
            }
            const auto r = cb_.safety_bypass(breq);
            PublishCurrentState();
            FillControlReply(rid, r, rep);
            return StatusFromControlAction(r, rid);
          });

      ep.register_handler<muon::v1::AcquireLeaseRequest, muon::v1::CommandResponse>(
          svc, "AcquireLease",
          [this](const muon::bb::RpcContext& rctx, const muon::v1::AcquireLeaseRequest& req,
                 muon::v1::CommandResponse& rep) {
            if (!cb_.set_mode) {
              return MakeRpcError(500, "NO_CALLBACK", "set_mode missing", rctx.request_id);
            }
            ModeChangeRequest mreq{};
            mreq.mode = req.manual_override() ? "manual" : "autonomous";
            mreq.reason = "AcquireLease by " + req.holder();
            if (req.ttl_seconds() > 0U && req.manual_override()) {
              mreq.has_auto_revert_override = true;
              mreq.auto_revert_seconds = req.ttl_seconds();
            }
            const auto r = cb_.set_mode(mreq);
            PublishCurrentState();
            FillControlReply(rctx.request_id, r, rep);
            return StatusFromControlAction(r, rctx.request_id);
          });

      ep.register_handler<muon::v1::CommandRequest, muon::v1::CommandResponse>(
          svc, "ManageLease",
          [this](const muon::bb::RpcContext& rctx, const muon::v1::CommandRequest& req,
                 muon::v1::CommandResponse& rep) {
            const std::string rid = !req.request_id().empty() ? req.request_id() : rctx.request_id;
            if (!cb_.get_status) {
              return MakeRpcError(500, "NO_CALLBACK", "get_status missing", rid);
            }
            std::string action = "status";
            std::uint32_t ttl = 0U;
            std::string reason = "lease_manage";
            if (!req.json_params().empty()) {
              try {
                const Json j = Json::parse(req.json_params());
                if (j.is_object()) {
                  action = j.value("action", action);
                  ttl = j.value("ttl_seconds", ttl);
                  reason = j.value("reason", reason);
                }
              } catch (const std::exception& ex) {
                return MakeRpcError(400, "INVALID_JSON", ex.what(), rid);
              }
            }
            if (action == "status") {
              const auto s = cb_.get_status();
              ControlActionResult ok{};
              ok.ok = true;
              ok.status_code = 200;
              ok.snapshot = s;
              FillControlReply(rid, ok, rep);
              return muon::bb::RpcStatus::Ok();
            }
            if (!cb_.set_mode) {
              return MakeRpcError(500, "NO_CALLBACK", "set_mode missing", rid);
            }
            ModeChangeRequest mreq{};
            mreq.mode = (action == "release") ? "manual" : "autonomous";
            mreq.reason = reason;
            if (ttl > 0U && mreq.mode == "manual") {
              mreq.has_auto_revert_override = true;
              mreq.auto_revert_seconds = ttl;
            }
            const auto r = cb_.set_mode(mreq);
            PublishCurrentState();
            FillControlReply(rid, r, rep);
            return StatusFromControlAction(r, rid);
          });

      auto handle_safety = [this](const muon::bb::RpcContext& rctx,
                                  const muon::v1::SafetyCommandRequest& req,
                                  muon::v1::CommandResponse& rep) {
        const std::string verb =
            (req.verb() == muon::v1::SAFETY_PREEMPTION_ABORT) ? "abort" : "safe_standby";
        ControlActionResult r{};
        if (cb_.safety_preempt) {
          r = cb_.safety_preempt(verb, req.issued_by(), req.reason());
        } else if (cb_.stop_campaign) {
          r = cb_.stop_campaign();
        } else {
          return MakeRpcError(500, "NO_CALLBACK", "safety_preempt callback missing", rctx.request_id);
        }
        PublishCurrentState();
        FillControlReply(rctx.request_id, r, rep);
        return StatusFromControlAction(r, rctx.request_id);
      };
      ep.register_handler<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
          svc, "SafetyPreempt", handle_safety);
      ep.register_handler<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
          svc, "SafetyCommand", handle_safety);
    }
  }

  InstrumentServerConfig cfg_;
  InstrumentServerCallbacks cb_;
  std::mutex life_mu_;
  std::atomic<bool> running_{false};
  std::unique_ptr<muon::bb::BackboneContext> owned_ctx_;
  std::unique_ptr<muon::bb::NodeHost> owned_host_;
  std::unique_ptr<muon::bb::StatePublisher> owned_state_pub_;
  muon::bb::BackboneContext* ctx_{nullptr};
  muon::bb::StatePublisher* state_pub_{nullptr};
};

std::unique_ptr<IInstrumentServer> MakeBackboneInstrumentServer(
    InstrumentServerConfig config,
    InstrumentServerCallbacks callbacks) {
  return std::make_unique<BackboneInstrumentServer>(std::move(config), std::move(callbacks));
}

}  // namespace muon::instrument
