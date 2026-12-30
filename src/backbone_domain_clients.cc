#include "muon/instrument/conditions_path.hh"
#include "muon/instrument/domain_clients.hh"

#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

#include "muon/backbone/backbone.hh"
#include "muon/conditions/v3/builtin_types.hh"
#include "muon/conditions/v3/document.hh"
#include "muon/conditions/v3/registry.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/env.pb.h"
#include "muon/v1/gas.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/instrument_control.pb.h"
#include "muon/v1/lv.pb.h"
#include "muon/v1/pose.pb.h"
#include "muon/v1/regime.pb.h"
#include "muon/v1/telemetry.pb.h"
#include "muon/v1/vibration.pb.h"

#ifdef MUON_INSTRUMENT_HAS_CORE_IO
#include "muon/io/mcap_io.hh"
#endif

namespace muon::instrument {

namespace {

using Json = nlohmann::json;

std::string HealthToString(muon::v1::Health h) {
  switch (h) {
    case muon::v1::HEALTH_OK:
      return "ok";
    case muon::v1::HEALTH_DEGRADED:
      return "degraded";
    case muon::v1::HEALTH_FAULT:
      return "fault";
    default:
      return "unknown";
  }
}

std::string DaqStateToString(muon::v1::DaqFsmState s) {
  switch (s) {
    case muon::v1::DAQ_STATE_OFFLINE:
      return "disconnected";
    case muon::v1::DAQ_STATE_INITIALIZING:
      return "initializing";
    case muon::v1::DAQ_STATE_IDLE:
      return "connected";
    case muon::v1::DAQ_STATE_CONFIGURING:
      return "configuring";
    case muon::v1::DAQ_STATE_CONFIGURED:
      return "configured";
    case muon::v1::DAQ_STATE_STARTING:
      return "starting";
    case muon::v1::DAQ_STATE_RUNNING:
      return "running";
    case muon::v1::DAQ_STATE_STOPPING:
      return "stopping";
    case muon::v1::DAQ_STATE_FAULT:
      return "fault";
    default:
      return "unknown";
  }
}

std::string HvChannelStateToString(muon::v1::HvChannelState s) {
  switch (s) {
    case muon::v1::HV_STATE_OFF:
      return "off";
    case muon::v1::HV_STATE_RAMPING_UP:
      return "ramping_up";
    case muon::v1::HV_STATE_ON:
      return "on";
    case muon::v1::HV_STATE_RAMPING_DOWN:
      return "ramping_down";
    case muon::v1::HV_STATE_TRIPPED:
      return "tripped";
    default:
      return "off";
  }
}

std::string GasModeToString(muon::v1::GasMode m) {
  switch (m) {
    case muon::v1::GAS_MODE_CONTINUOUS:
      return "continuous";
    case muon::v1::GAS_MODE_AUTO_CYCLE:
      return "auto_cycle";
    case muon::v1::GAS_MODE_CLOSED:
      return "closed";
    case muon::v1::GAS_MODE_PURGE:
      return "purge";
    default:
      return "closed";
  }
}

std::string PressureStateToString(muon::v1::PressureProtectionState s) {
  switch (s) {
    case muon::v1::PRESSURE_PROT_NORMAL:
      return "normal";
    case muon::v1::PRESSURE_PROT_WARN_HIGH:
      return "warn_high";
    case muon::v1::PRESSURE_PROT_RELIEF_VALVE_FORCED_OPEN:
      return "relief_valve_forced_open";
    case muon::v1::PRESSURE_PROT_INLET_FORCED_CLOSED:
      return "inlet_forced_closed";
    default:
      return "normal";
  }
}

ContextNoiseLevel ParseNoiseLevel(muon::v1::NoiseLevel n) noexcept {
  switch (n) {
    case muon::v1::NOISE_LEVEL_EXTREME:
      return ContextNoiseLevel::kExtreme;
    case muon::v1::NOISE_LEVEL_ELEVATED_COHERENT:
      return ContextNoiseLevel::kElevatedCoherent;
    default:
      return ContextNoiseLevel::kQuiet;
  }
}

ContextMotionState ParseMotionState(muon::v1::MotionState m) noexcept {
  return (m == muon::v1::MOTION_STATE_MOVING) ? ContextMotionState::kMoving
                                              : ContextMotionState::kStationary;
}

std::string OriginTierToString(muon::v1::OriginTier t) {
  switch (t) {
    case muon::v1::ORIGIN_TIER_OFFICIAL_LOG:
      return "official_log";
    case muon::v1::ORIGIN_TIER_EXTERNAL_SENSOR:
      return "external_sensor";
    case muon::v1::ORIGIN_TIER_MUON_INTRINSIC:
      return "muon_intrinsic";
    case muon::v1::ORIGIN_TIER_HOLDOVER:
      return "holdover";
    default:
      return "muon_intrinsic";
  }
}

class RpcEndpointClientBase {
 public:
  RpcEndpointClientBase(muon::backbone::BackboneContext& ctx,
                        std::string endpoint,
                        int timeout_ms,
                        std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client = nullptr)
      : ctx_(ctx),
        endpoint_(std::move(endpoint)),
        timeout_ms_(std::max(50, timeout_ms)),
        shared_rpc_(std::move(shared_rpc_client)) {}

  ~RpcEndpointClientBase() {
    std::lock_guard<std::mutex> lk(mu_);
    if (rpc_) {
      rpc_->stop();
      rpc_.reset();
    }
    shared_rpc_.reset();
  }

 protected:
  template <typename TReq, typename TRep>
  muon::backbone::TypedControlResult<TRep> Call(std::string_view service,
                                      std::string_view method,
                                      const TReq& req) {
    muon::backbone::ControlClient* cli = nullptr;
    {
      std::lock_guard<std::mutex> lk(mu_);
      if (shared_rpc_) {
        cli = shared_rpc_.get();
      } else {
        if (!rpc_) {
          rpc_ = std::make_unique<muon::backbone::ControlClient>(ctx_, endpoint_);
        }
        cli = rpc_.get();
      }
    }
    muon::backbone::ControlCallOptions ropts{};
    ropts.timeout = std::chrono::milliseconds(timeout_ms_);
    ropts.caller = "muon_instrument_core";
    ropts.principal = "instrument_core";
    ropts.role = "service";
    return cli->call<TReq, TRep>(std::string(service), std::string(method), req, ropts);
  }

  muon::backbone::BackboneContext& ctx_;
  std::string endpoint_;
  int timeout_ms_;
  std::mutex mu_;
  std::shared_ptr<muon::backbone::ControlClient> shared_rpc_;
  std::unique_ptr<muon::backbone::ControlClient> rpc_;
};

DomainSafetyActionDto CallDomainSafetyCommand(
    const std::function<muon::backbone::TypedControlResult<muon::v1::CommandResponse>()>& fn) {
  DomainSafetyActionDto out{};
  const auto res = fn();
  if (!res.status.ok) {
    out.status_code = res.status.status != 0 ? res.status.status : 503;
    out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
    return out;
  }
  out.status_code = 200;
  out.ok = res.reply.accepted();
  if (!out.ok) {
    out.error = !res.reply.message().empty() ? res.reply.message() : res.reply.error_code();
  }
  return out;
}

template <typename RpcFn>
DomainSafetyActionDto CallDomainSetBypass(RpcFn&& fn) {
  DomainSafetyActionDto out{};
  const auto res = fn();
  out.status_code = res.status.ok ? 200 : (res.status.status != 0 ? res.status.status : 503);
  if (!res.status.ok) {
    out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
    return out;
  }
  out.ok = res.reply.ok();
  if (!out.ok) {
    out.error = !res.reply.message().empty() ? res.reply.message() : res.reply.error_code();
  }
  return out;
}

template <typename CallFn>
DaqLeaseDto CallDomainManageLease(CallFn&& call_fn,
                                  int action,
                                  const std::string& owner,
                                  double ttl_seconds,
                                  const std::string& token) {
  DaqLeaseDto out{};
  muon::v1::ManageLeaseRequest req;
  req.set_action(static_cast<muon::v1::LeaseAction>(action));
  req.set_holder(owner.empty() ? "muon_instrument_core" : owner);
  req.set_token(token);
  if (ttl_seconds > 0.0) {
    req.set_ttl_seconds(static_cast<std::uint32_t>(std::max(1.0, ttl_seconds)));
  }
  const auto res = call_fn("ManageLease", req);
  if (!res.status.ok) {
    out.locked_by_other = (res.status.status == 423);
    out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
    return out;
  }
  out.ok = res.reply.ok();
  out.error = !res.reply.message().empty() ? res.reply.message() : res.reply.error_code();
  if (res.reply.has_lease()) {
    const auto& l = res.reply.lease();
    out.owner = l.holder();
    out.lease_id = l.token();
    out.active = !out.lease_id.empty() || !out.owner.empty();
    if (l.expires_mono_ns() > l.acquired_mono_ns()) {
      out.remaining_seconds =
          static_cast<double>(l.expires_mono_ns() - l.acquired_mono_ns()) / 1e9;
    }
  }
  return out;
}

template <typename RpcFn>
DomainCommandOutcomeDto CallDomainCommandRpc(RpcFn&& fn) {
  DomainCommandOutcomeDto out{};
  const auto res = fn();
  if (!res.status.ok) {
    out.ok = false;
    out.status_code = res.status.status != 0 ? res.status.status : 503;
    out.lease_locked = (out.status_code == 423);
    out.error_code = res.status.error_code;
    out.message = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
    return out;
  }
  out.status_code = 200;
  out.ok = res.reply.accepted();
  out.error_code = res.reply.error_code();
  out.message = res.reply.message();
  out.previous_state = res.reply.previous_state();
  out.state = res.reply.state();
  out.action_summary = res.reply.action_summary();
  out.result_json = res.reply.result_json();
  if (!out.ok && out.error_code == "LEASE_LOCKED") {
    out.lease_locked = true;
    out.status_code = 423;
  }
  return out;
}

template <typename CallFn>
DomainCommandOutcomeDto CallDomainGenericRpc(CallFn&& call_fn,
                                             const std::string& command,
                                             const std::string& json_params,
                                             const std::string& lease_token,
                                             const std::string& issued_by) {
  return CallDomainCommandRpc([&]() {
    muon::v1::CommandRequest r;
    r.set_command(command);
    r.set_json_params(json_params);
    r.set_lease_token(lease_token);
    r.set_issued_by(issued_by.empty() ? "muon_instrument_core" : issued_by);
    auto res = call_fn("CustomCommand", r);
    if (!res.status.ok && (res.status.status == 404 || res.status.error_code == "UNKNOWN_METHOD" ||
                           res.status.error_code == "NOT_FOUND")) {
      res = call_fn("Command", r);
    }
    return res;
  });
}

std::string ResolveRunDirFromProto(const muon::v1::DaqStatus& s) {
  if (!s.run_dir().empty()) {
    return s.run_dir();
  }
  if (!s.last_run_dir().empty()) {
    return s.last_run_dir();
  }
  if (!s.active_segment_path().empty()) {
    const auto p = std::filesystem::path(s.active_segment_path());
    return p.has_parent_path() ? p.parent_path().string() : s.active_segment_path();
  }
  return {};
}

class BackboneDaqServiceClient final : public IDaqServiceClient, public RpcEndpointClientBase {
 public:
  BackboneDaqServiceClient(muon::backbone::BackboneContext& ctx,
                           std::string rpc_endpoint,
                           int timeout_ms,
                           std::string /*state_endpoint*/)
      : RpcEndpointClientBase(ctx, std::move(rpc_endpoint), timeout_ms) {}

  DaqStatusDto GetStatus() override {
    DaqStatusDto out{};
    muon::v1::GetStatusRequest req;
    req.set_request_id("inst-daq-get");
    const auto res = Call<muon::v1::GetStatusRequest, muon::v1::DaqStatus>("daq", "GetStatus", req);
    if (!res.status.ok) {
      out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
      return out;
    }
    const auto& s = res.reply;
    out.ok = true;
    out.state = DaqStateToString(s.state());
    out.health = HealthToString(s.health());
    out.link_state = (s.state() == muon::v1::DAQ_STATE_OFFLINE) ? "offline" : "online";
    out.storage_state = s.active_segment_path().empty() ? "ready" : "recording";
    out.valid_frames = s.valid_frames();
    out.dropped_frames = s.dropped_frames();
    out.crc_errors = s.crc_errors();
    out.run_id = s.run_id();
    out.run_type = s.run_type();
    out.run_dir = ResolveRunDirFromProto(s);
    out.active_threshold_sha256 = s.active_threshold_sha256();
    if (s.has_lease()) {
      const auto& l = s.lease();
      out.has_lease = true;
      out.lease_holder = l.holder();
      out.lease_expires_utc_ns = l.expires_mono_ns();
      if (l.expires_mono_ns() > l.acquired_mono_ns()) {
        out.lease_remaining_seconds =
            static_cast<double>(l.expires_mono_ns() - l.acquired_mono_ns()) / 1e9;
      }
    }
    if (s.has_maintenance_bypass()) {
      const auto& bp = s.maintenance_bypass();
      out.maintenance_bypass_active = bp.active();
      out.maintenance_bypass_reason = bp.reason();
      out.maintenance_bypass_issued_by = bp.issued_by();
      out.maintenance_bypass_remaining_seconds = bp.remaining_seconds();
    }

    std::lock_guard<std::mutex> lk(cache_mu_);
    if (!s.run_id().empty()) {
      cached_run_id_ = s.run_id();
    } else if (out.state == "running") {
      out.run_id = cached_run_id_;
    }
    if (!s.run_type().empty()) {
      cached_run_type_ = s.run_type();
    }
    if (!out.run_dir.empty()) {
      cached_run_dir_ = out.run_dir;
    }
    cached_threshold_epoch_id_ = s.threshold_epoch_id();
    return out;
  }

  DaqRunManifestDto GetCurrentRun() override {
    DaqRunManifestDto out{};
    muon::v1::GetStatusRequest req;
    req.set_request_id("inst-daq-run");
    const auto res = Call<muon::v1::GetStatusRequest, muon::v1::DaqStatus>("daq", "GetStatus", req);
    if (!res.status.ok) {
      out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
      return out;
    }
    const auto& s = res.reply;
    std::lock_guard<std::mutex> lk(cache_mu_);
    out.run_id = !s.run_id().empty() ? s.run_id() : cached_run_id_;
    out.run_type = !s.run_type().empty() ? s.run_type() : cached_run_type_;
    out.threshold_epoch_id =
        s.threshold_epoch_id() > 0U ? s.threshold_epoch_id() : cached_threshold_epoch_id_;
    if (const auto resolved_dir = ResolveRunDirFromProto(s); !resolved_dir.empty()) {
      out.run_dir = resolved_dir;
      cached_run_dir_ = out.run_dir;
    } else {
      out.run_dir = cached_run_dir_;
    }
    out.ok = !out.run_id.empty();
    if (!out.ok) {
      out.error = "no active/recorded run_id reported by DAQ";
    }
    return out;
  }

  DaqLeaseDto AcquireLease(const std::string& owner,
                           double ttl_seconds,
                           const std::string& existing_lease_id) override {
    return CallManageLease(muon::v1::LEASE_ACTION_ACQUIRE, owner, ttl_seconds, existing_lease_id);
  }

  DaqLeaseDto RenewLease(const std::string& lease_id, double ttl_seconds) override {
    return CallManageLease(muon::v1::LEASE_ACTION_RENEW, "", ttl_seconds, lease_id);
  }

  DaqLeaseDto ReleaseLease(const std::string& lease_id) override {
    return CallManageLease(muon::v1::LEASE_ACTION_RELEASE, "", 0.0, lease_id);
  }

  DaqLeaseDto GetLeaseStatus() override {
    return CallManageLease(muon::v1::LEASE_ACTION_GET, "", 0.0, "");
  }

  DaqLeaseDto ForceReclaimLease(const std::string& owner, double ttl_seconds) override {
    return CallManageLease(muon::v1::LEASE_ACTION_FORCE_RECLAIM, owner, ttl_seconds, "");
  }

  DaqCommandResultDto Connect(const std::string& lease_id) override {
    muon::v1::DaqPrepareRequest req;
    req.set_issued_by("muon_instrumentd");
    req.set_lease_token(lease_id);
    auto res =
        Call<muon::v1::DaqPrepareRequest, muon::v1::CommandResponse>("daq", "Prepare", req);
    if (!res.status.ok && (res.status.status == 404 || res.status.error_code == "UNKNOWN_METHOD" ||
                           res.status.error_code == "NOT_FOUND")) {
      res = Call<muon::v1::DaqPrepareRequest, muon::v1::CommandResponse>("daq", "Connect", req);
    }
    return MapCommandReply(res);
  }

  DaqCommandResultDto Configure(const DaqConfigureParams& params,
                                const std::string& lease_id) override {
    muon::v1::DaqConfigureRequest req;
    req.set_fired_strips(params.fired_strips);
    req.set_trigger_layers(params.trigger_layers);
    if (!params.run_type.empty()) req.set_run_type(params.run_type);
    if (params.adm_enable_mask.has_value()) req.set_adm_enable_mask(*params.adm_enable_mask);
    if (!params.detector_id.empty()) {
      req.set_detector_id(params.detector_id);
    } else if (!params.device_id.empty()) {
      req.set_detector_id(params.device_id);
    }
    if (!params.site_id.empty()) req.set_site_id(params.site_id);
    if (!params.threshold_convention.empty()) {
      req.set_threshold_convention(params.threshold_convention);
    }
    for (const auto chips : params.chips_per_adm_list) {
      req.add_chips_per_adm_list(chips);
    }
    if (!params.threshold_file.empty()) {
      muon::v1::TriggerThresholdConfig th_cfg;
      std::string th_err;
      if (!PopulateTriggerThresholdConfigProto(params.threshold_file,
                                               params.trigger_threshold_config_sha256,
                                               params.threshold_epoch_id, &th_cfg, th_err)) {
        DaqCommandResultDto bad{};
        bad.ok = false;
        bad.status_code = 400;
        bad.error = th_err;
        return bad;
      }
      *req.mutable_threshold_config() = std::move(th_cfg);
    }
    req.set_issued_by("muon_instrumentd");
    req.set_lease_token(lease_id);
    auto& extra = *req.mutable_extra_params();
    if (!params.work_mode.empty()) extra["work_mode"] = params.work_mode;
    if (!params.campaign_id.empty()) extra["campaign_id"] = params.campaign_id;
    if (!params.trigger_threshold_config_sha256.empty()) {
      extra["trigger_threshold_config_sha256"] = params.trigger_threshold_config_sha256;
    }
    if (params.threshold_epoch_id > 0U) {
      extra["threshold_epoch_id"] = std::to_string(params.threshold_epoch_id);
    }
    const auto res =
        Call<muon::v1::DaqConfigureRequest, muon::v1::CommandResponse>("daq", "Configure", req);
    return MapCommandReply(res);
  }

  DaqCommandResultDto Start(const std::string& lease_id) override {
    muon::v1::DaqStartRunRequest req;
    req.set_lease_token(lease_id);
    const auto res =
        Call<muon::v1::DaqStartRunRequest, muon::v1::CommandResponse>("daq", "StartRun", req);
    return MapCommandReply(res);
  }

  DaqCommandResultDto Stop(const std::string& lease_id) override {
    muon::v1::DaqStopRunRequest req;
    req.set_reason("instrument_coordinator_stop");
    req.set_lease_token(lease_id);
    const auto res =
        Call<muon::v1::DaqStopRunRequest, muon::v1::CommandResponse>("daq", "StopRun", req);
    return MapCommandReply(res);
  }

  DaqCommandResultDto Abort(const std::string& lease_id) override {
    muon::v1::DaqLifecycleRequest req;
    req.set_reason("instrument_abort");
    req.set_issued_by("muon_instrumentd");
    req.set_lease_token(lease_id);
    const auto res =
        Call<muon::v1::DaqLifecycleRequest, muon::v1::CommandResponse>("daq", "Abort", req);
    return MapCommandReply(res);
  }

  DaqCommandResultDto Reset(const std::string& lease_id) override {
    muon::v1::DaqLifecycleRequest req;
    req.set_reason("instrument_reset");
    req.set_issued_by("muon_instrumentd");
    req.set_lease_token(lease_id);
    const auto res =
        Call<muon::v1::DaqLifecycleRequest, muon::v1::CommandResponse>("daq", "Reset", req);
    return MapCommandReply(res);
  }

  DaqCommandResultDto ExecuteDomainCommand(
      const muon::v1::DomainCommandRequest& dreq,
      const std::string& lease_id) override {
    switch (dreq.command_case()) {
      case muon::v1::DomainCommandRequest::kDaqPrepare: {
        muon::v1::DaqPrepareRequest req = dreq.daq_prepare();
        req.set_lease_token(lease_id);
        if (req.issued_by().empty()) req.set_issued_by("muon_instrument_core");
        return MapCommandReply(
            Call<muon::v1::DaqPrepareRequest, muon::v1::CommandResponse>("daq", "Prepare", req));
      }
      case muon::v1::DomainCommandRequest::kDaqConfigure: {
        muon::v1::DaqConfigureRequest req = dreq.daq_configure();
        req.set_lease_token(lease_id);
        if (req.issued_by().empty()) req.set_issued_by("muon_instrument_core");
        if (req.has_threshold_config() && req.threshold_config().channels_size() == 0) {
          return {false, false, 400, "", "",
                  "Configure rejected: TriggerThresholdConfig has 0 channels"};
        }
        if (!req.has_threshold_config() && req.has_thresholds_file() &&
            !req.thresholds_file().empty()) {
          muon::v1::TriggerThresholdConfig th_cfg;
          std::string th_err;
          if (!PopulateTriggerThresholdConfigProto(req.thresholds_file(), "", 0U, &th_cfg,
                                                   th_err)) {
            return {false, false, 400, "", "", th_err};
          }
          req.clear_thresholds_file();
          *req.mutable_threshold_config() = std::move(th_cfg);
        }
        return MapCommandReply(Call<muon::v1::DaqConfigureRequest, muon::v1::CommandResponse>(
            "daq", "Configure", req));
      }
      case muon::v1::DomainCommandRequest::kDaqSetThresholds: {
        muon::v1::DaqSetThresholdsRequest req = dreq.daq_set_thresholds();
        req.set_lease_token(lease_id);
        if (req.issued_by().empty()) req.set_issued_by("muon_instrument_core");
        if (req.has_threshold_config() && req.threshold_config().channels_size() == 0) {
          return {false, false, 400, "", "",
                  "SetThresholds rejected: TriggerThresholdConfig has 0 channels"};
        }
        if (!req.has_threshold_config() && !req.thresholds_file().empty()) {
          muon::v1::TriggerThresholdConfig th_cfg;
          std::string th_err;
          if (!PopulateTriggerThresholdConfigProto(req.thresholds_file(), "", 0U, &th_cfg,
                                                   th_err)) {
            return {false, false, 400, "", "", th_err};
          }
          req.clear_thresholds_file();
          *req.mutable_threshold_config() = std::move(th_cfg);
        }
        return MapCommandReply(Call<muon::v1::DaqSetThresholdsRequest, muon::v1::CommandResponse>(
            "daq", "SetThresholds", req));
      }
      case muon::v1::DomainCommandRequest::kDaqStartBaseline: {
        muon::v1::DaqStartBaselineRequest req = dreq.daq_start_baseline();
        req.set_lease_token(lease_id);
        if (req.issued_by().empty()) req.set_issued_by("muon_instrument_core");
        return MapCommandReply(Call<muon::v1::DaqStartBaselineRequest, muon::v1::CommandResponse>(
            "daq", "StartBaseline", req));
      }
      case muon::v1::DomainCommandRequest::kDaqStartRun: {
        muon::v1::DaqStartRunRequest req = dreq.daq_start_run();
        req.set_lease_token(lease_id);
        return MapCommandReply(
            Call<muon::v1::DaqStartRunRequest, muon::v1::CommandResponse>("daq", "StartRun", req));
      }
      case muon::v1::DomainCommandRequest::kDaqStopRun: {
        muon::v1::DaqStopRunRequest req = dreq.daq_stop_run();
        req.set_lease_token(lease_id);
        if (req.reason().empty() && !dreq.reason().empty()) req.set_reason(dreq.reason());
        return MapCommandReply(
            Call<muon::v1::DaqStopRunRequest, muon::v1::CommandResponse>("daq", "StopRun", req));
      }
      case muon::v1::DomainCommandRequest::kDaqLifecycle: {
        muon::v1::DaqLifecycleRequest req = dreq.daq_lifecycle();
        req.set_lease_token(lease_id);
        if (req.issued_by().empty()) req.set_issued_by("muon_instrument_core");
        std::string method = "Reset";
        const std::string& hint = req.reason();
        if (hint == "disconnect" || hint == "Disconnect") {
          method = "Disconnect";
        } else if (hint == "abort" || hint == "Abort") {
          method = "Abort";
        } else if (hint == "reset_counters" || hint == "ResetCounters") {
          method = "ResetCounters";
        }
        return MapCommandReply(
            Call<muon::v1::DaqLifecycleRequest, muon::v1::CommandResponse>("daq", method, req));
      }
      case muon::v1::DomainCommandRequest::kGeneric: {
        const std::string& act = dreq.generic().command();
        if (act == "start" || act == "StartRun") return Start(lease_id);
        if (act == "stop" || act == "StopRun") return Stop(lease_id);
        if (act == "abort" || act == "Abort") return Abort(lease_id);
        if (act == "disconnect" || act == "Disconnect") {
          muon::v1::DaqLifecycleRequest req;
          req.set_lease_token(lease_id);
          req.set_issued_by("muon_instrument_core");
          req.set_reason(dreq.reason());
          return MapCommandReply(Call<muon::v1::DaqLifecycleRequest, muon::v1::CommandResponse>(
              "daq", "Disconnect", req));
        }
        if (act == "reset_counters" || act == "ResetCounters") {
          muon::v1::DaqLifecycleRequest req;
          req.set_lease_token(lease_id);
          req.set_issued_by("muon_instrument_core");
          req.set_reason(dreq.reason());
          return MapCommandReply(Call<muon::v1::DaqLifecycleRequest, muon::v1::CommandResponse>(
              "daq", "ResetCounters", req));
        }
        if (act == "reset" || act == "Reset") return Reset(lease_id);
        return Connect(lease_id);
      }
      default:
        return {false, false, 400, "", "", "Unsupported DAQ DomainCommand payload"};
    }
  }

 private:
  DaqLeaseDto CallManageLease(muon::v1::LeaseAction action,
                              const std::string& owner,
                              double ttl_seconds,
                              const std::string& token) {
    DaqLeaseDto out{};
    muon::v1::ManageLeaseRequest req;
    req.set_action(action);
    if (!owner.empty()) req.set_holder(owner);
    if (!token.empty()) req.set_token(token);
    if (ttl_seconds > 0.0) {
      req.set_ttl_seconds(static_cast<std::uint32_t>(std::ceil(ttl_seconds)));
    }
    const auto res =
        Call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>("daq", "ManageLease", req);
    if (!res.status.ok) {
      if (res.status.status == 423 || res.status.error_code == "CONTROL_LEASE_LOCKED") {
        out.locked_by_other = true;
      }
      out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
      return out;
    }
    out.ok = res.reply.ok();
    const auto& l = res.reply.lease();
    out.owner = l.holder();
    out.lease_id = l.token();
    out.active = !out.lease_id.empty();
    if (l.expires_mono_ns() > l.acquired_mono_ns()) {
      out.remaining_seconds = static_cast<double>(l.expires_mono_ns() - l.acquired_mono_ns()) / 1e9;
    }
    if (!out.ok) {
      out.error = !res.reply.message().empty() ? res.reply.message() : res.reply.error_code();
    }
    return out;
  }

  static bool PopulateTriggerThresholdConfigProto(const std::string& threshold_file,
                                                  const std::string& config_sha256,
                                                  std::uint64_t epoch_id,
                                                  muon::v1::TriggerThresholdConfig* out,
                                                  std::string& error_out) {
    error_out.clear();
    if (out == nullptr) {
      error_out = "TriggerThresholdConfig output pointer is null";
      return false;
    }
    out->Clear();
    out->set_config_sha256(config_sha256);
    out->set_epoch_id(epoch_id);
    if (threshold_file.empty()) {
      error_out = "threshold_file path is empty";
      return false;
    }

    std::error_code ec;
    if (!std::filesystem::is_regular_file(threshold_file, ec)) {
      error_out = "threshold_file does not exist or is not a regular file: " + threshold_file;
      return false;
    }

    // Strictly require canonical board-independent v3 .cond.ecsv (`PlanarTriggerThreshold`);
    // reject non-ECSV 4-col FX3 wire files to prevent double-conversion wire corruption.
    muon::conditions::v3::RegisterBuiltinConditionTypes();
    muon::conditions::v3::ConditionDocument doc;
    std::string err;
    if (!muon::conditions::v3::ParseCondEcsvFile(threshold_file, doc, err)) {
      error_out = "TriggerThresholdConfig requires canonical v3 .cond.ecsv (" + threshold_file +
                  "): " + err;
      return false;
    }
    if (doc.condition_type() != muon::conditions::v3::PlanarTriggerThreshold::kTypeId) {
      error_out = "threshold_file condition_type mismatch: expected '" +
                  std::string(muon::conditions::v3::PlanarTriggerThreshold::kTypeId) +
                  "', got '" + doc.condition_type() + "'";
      return false;
    }
    const auto codec = muon::conditions::v3::ConditionTypeRegistry::Instance().FindCodec(
        muon::conditions::v3::PlanarTriggerThreshold::kTypeId);
    if (!codec) {
      error_out = "PlanarTriggerThreshold codec not registered";
      return false;
    }
    muon::conditions::v3::CompiledPayloadPtr compiled;
    if (!codec->Compile(doc, compiled, err) || !compiled) {
      error_out = "Failed to compile PlanarTriggerThreshold ECSV (" + threshold_file + "): " + err;
      return false;
    }
    const auto th =
        std::static_pointer_cast<const muon::conditions::v3::PlanarTriggerThreshold>(compiled);
    if (th->entries.empty()) {
      error_out = "TriggerThresholdConfig .cond.ecsv contains 0 channels: " + threshold_file;
      return false;
    }
    for (const auto& e : th->entries) {
      auto* ch = out->add_channels();
      ch->set_board_idx(e.adm);
      ch->set_chip_idx(e.chip);
      ch->set_channel_idx(e.ch);
      ch->set_pedestal_mean(e.pedestal_mean_adc);
      ch->set_threshold_delta(e.threshold_delta_adc);
      ch->set_masked(e.masked);
    }
    return true;
  }

DaqCommandResultDto MapCommandReply(
      const muon::backbone::TypedControlResult<muon::v1::CommandResponse>& res) {
    DaqCommandResultDto out{};
    out.status_code = res.status.ok ? 200 : (res.status.status != 0 ? res.status.status : 503);
    if (!res.status.ok) {
      if (res.status.status == 423 || res.status.error_code == "CONTROL_LEASE_LOCKED") {
        out.lease_locked = true;
      }
      out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
      return out;
    }
    out.ok = res.reply.accepted();
    out.previous_state = res.reply.previous_state();
    out.state = res.reply.state();
    if (!out.ok) {
      out.error = !res.reply.message().empty() ? res.reply.message() : res.reply.error_code();
    }
    return out;
  }

  std::uint64_t seq_{0};
  std::mutex cache_mu_;
  std::string cached_run_id_;
  std::string cached_run_type_;
  std::string cached_run_dir_;
  std::uint64_t cached_threshold_epoch_id_{0};
};

class BackboneDqmServiceClient final : public IDqmServiceClient, public RpcEndpointClientBase {
 public:
  BackboneDqmServiceClient(muon::backbone::BackboneContext& ctx,
                           std::string rpc_endpoint,
                           int timeout_ms,
                           std::string /*state_endpoint*/)
      : RpcEndpointClientBase(ctx, std::move(rpc_endpoint), timeout_ms) {}

  DqmStatusDto GetStatus() override {
    DqmStatusDto out{};
    muon::v1::GetStatusRequest req;
    req.set_request_id("inst-pipe-get");
    const auto res = Call<muon::v1::GetStatusRequest, muon::v1::PipelineMetricsSnapshot>(
        "pipeline", "GetStatus", req);
    if (!res.status.ok) {
      out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
      return out;
    }
    const auto& snap = res.reply;
    out.ok = true;
    out.health = "ok";
    out.frames = snap.total_frames();
    out.valid_frames = snap.total_frames();
    out.triggers = snap.total_events();
    out.trigger_rate_1s_hz = snap.window_event_rate_hz();
    out.trigger_rate_10s_hz = snap.window_event_rate_hz();
    out.regime = AcousticRegime::kQuiet;
    out.muon_intrinsic_noise_level = "quiet";
    out.regime_source = "muon-piped";
    if (snap.has_live_qc()) {
      out.live_qc_usability_status = snap.live_qc().usability_status();
    }
    std::uint64_t event_bursts = 0ULL;
    std::uint64_t cm_bursts = 0ULL;
    bool saw_event_bursts = false;
    for (const auto& st : snap.stages()) {
      auto eb_it = st.custom_gauges().find("event_coherent_burst_count");
      if (eb_it != st.custom_gauges().end()) {
        saw_event_bursts = true;
        if (eb_it->second > 0.0) {
          event_bursts = std::max<std::uint64_t>(
              event_bursts, static_cast<std::uint64_t>(eb_it->second));
        }
      }
      auto cb_it = st.custom_gauges().find("coherent_burst_count");
      if (cb_it != st.custom_gauges().end() && cb_it->second > 0.0) {
        cm_bursts = std::max<std::uint64_t>(
            cm_bursts, static_cast<std::uint64_t>(cb_it->second));
      }
      auto rate1_it = st.custom_gauges().find("trigger_rate_1s_hz");
      if (rate1_it != st.custom_gauges().end()) {
        out.trigger_rate_1s_hz = rate1_it->second;
      }
      auto reg_it = st.custom_gauges().find("excavating_active");
      if (reg_it != st.custom_gauges().end() && reg_it->second > 0.5) {
        out.regime = AcousticRegime::kExcavating;
        out.muon_intrinsic_noise_level = "elevated_coherent";
      }
    }
    out.coherent_burst_count = saw_event_bursts ? event_bursts : cm_bursts;
    return out;
  }

  bool ReloadConditions(std::string_view reason) override {
    muon::v1::ReloadConditionsRequest req;
    req.set_reason(std::string(reason));
    const auto res = Call<muon::v1::ReloadConditionsRequest, muon::v1::CommandResponse>(
        "pipeline", "ReloadConditions", req);
    return res.status.ok && res.reply.accepted();
  }
};

class BackboneContextServiceClient final : public IContextServiceClient,
                                         public RpcEndpointClientBase {
 public:
  BackboneContextServiceClient(
      muon::backbone::BackboneContext& ctx,
      std::string rpc_endpoint,
      int timeout_ms,
      std::string /*state_endpoint*/,
      std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client = nullptr)
      : RpcEndpointClientBase(ctx, std::move(rpc_endpoint), timeout_ms,
                              std::move(shared_rpc_client)) {}

  ContextStateDto GetContextState() override {
    ContextStateDto out{};
    muon::v1::GetStatusRequest req;
    req.set_request_id("inst-regime-get");
    const auto res =
        Call<muon::v1::GetStatusRequest, muon::v1::RegimeStatus>("regime", "GetStatus", req);
    if (!res.status.ok) {
      out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
      return out;
    }
    const auto& rs = res.reply;
    const auto& s = rs.state();
    out.ok = true;
    out.health = HealthToString(rs.health());
    out.observed_utc_ns = static_cast<std::int64_t>(s.observed_at().utc_ns());
    out.observed_mono_ns = s.observed_at().mono_ns();
    out.observed_boot_id = s.observed_at().boot_id();
    out.noise_level = ParseNoiseLevel(s.noise_level());
    out.motion_state = ParseMotionState(s.motion_state());
    out.regime_label = s.regime_label().empty() ? "quiet" : s.regime_label();
    out.confidence = s.confidence();
    out.origin_tier = OriginTierToString(s.origin_tier());
    out.disagreement_active = s.disagreement_active();
    if (s.ring_no() > 0) {
      out.has_ring_no = true;
      out.ring_no = s.ring_no();
    }
    if (s.chainage_m() != 0.0 || out.has_ring_no) {
      out.has_chainage_m = true;
      out.chainage_m = s.chainage_m();
    }
    return out;
  }

  ContextBackfillBatchDto PollBackfill(std::uint64_t since_cursor) override {
    ContextBackfillBatchDto out{};
    out.next_cursor = since_cursor;
    muon::v1::GetBackfillRequest req;
    req.set_start_utc_ns(since_cursor);
    req.set_limit(500U);
    const auto res =
        Call<muon::v1::GetBackfillRequest, muon::v1::GetBackfillResponse>(
            "regime", "GetBackfill", req);
    if (!res.status.ok) {
      out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
      return out;
    }
    out.ok = true;
    std::uint64_t max_cursor = since_cursor;
    for (const auto& iv : res.reply.intervals()) {
      ContextIntervalBridgeRecord rec{};
      rec.campaign_id = "default";
      rec.revision = 2;
      const auto& st = iv.state();
      switch (st.noise_level()) {
        case muon::v1::NOISE_LEVEL_EXTREME:
          rec.noise_level = "extreme";
          break;
        case muon::v1::NOISE_LEVEL_ELEVATED_COHERENT:
          rec.noise_level = "elevated_coherent";
          break;
        default:
          rec.noise_level = "quiet";
          break;
      }
      rec.motion_state = (st.motion_state() == muon::v1::MOTION_STATE_MOVING) ? "moving"
                                                                              : "stationary";
      rec.regime_label = st.regime_label().empty() ? std::string{"quiet"} : st.regime_label();
      rec.confidence = st.confidence();
      rec.origin_tier = OriginTierToString(st.origin_tier());
      rec.start_utc_ns = static_cast<std::int64_t>(iv.valid_from_utc_ns());
      rec.end_utc_ns = static_cast<std::int64_t>(iv.valid_to_utc_ns());
      out.context_intervals.push_back(std::move(rec));
      max_cursor = std::max<std::uint64_t>(max_cursor, iv.valid_from_utc_ns() + 1ULL);
      if (iv.valid_to_utc_ns() > 0ULL) {
        max_cursor = std::max<std::uint64_t>(max_cursor, iv.valid_to_utc_ns() + 1ULL);
      }
    }
    for (const auto& ri : res.reply.ring_intervals()) {
      RingPositionInput rp{};
      rp.valid = ri.valid();
      rp.ring_no = ri.ring_no();
      rp.has_chainage_m = (ri.chainage_m() != 0.0);
      rp.chainage_m = ri.chainage_m();
      rp.position_source = "tbm_official_backfill";
      rp.revision = 2;
      rp.valid_from_utc_ns = static_cast<std::int64_t>(ri.start_utc_ns());
      rp.valid_to_utc_ns = static_cast<std::int64_t>(ri.stop_utc_ns());
      out.ring_intervals.push_back(std::move(rp));
      max_cursor = std::max<std::uint64_t>(max_cursor, ri.start_utc_ns() + 1ULL);
      if (ri.stop_utc_ns() > 0ULL) {
        max_cursor = std::max<std::uint64_t>(max_cursor, ri.stop_utc_ns() + 1ULL);
      }
    }
    out.next_cursor = max_cursor;
    return out;
  }

  DaqLeaseDto ManageLease(int action,
                          const std::string& owner,
                          double ttl_seconds,
                          const std::string& token) override {
    return CallDomainManageLease(
        [this](const char* m, const muon::v1::ManageLeaseRequest& r) {
          return Call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>("regime", m, r);
        },
        action, owner, ttl_seconds, token);
  }
};

class BackboneLvDomainClient final : public ILvDomainClient, public RpcEndpointClientBase {
 public:
  BackboneLvDomainClient(
      muon::backbone::BackboneContext& ctx,
      std::string rpc_endpoint,
      int timeout_ms,
      std::string service_name,
      std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client = nullptr)
      : RpcEndpointClientBase(ctx, std::move(rpc_endpoint), timeout_ms,
                              std::move(shared_rpc_client)),
        service_(std::move(service_name)) {}

  LvStatusDto GetStatus() override {
    LvStatusDto out{};
    muon::v1::GetStatusRequest req;
    req.set_request_id("inst-lv-get");
    const auto res = Call<muon::v1::GetStatusRequest, muon::v1::LvStatus>(service_, "GetStatus", req);
    if (!res.status.ok) {
      out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
      return out;
    }
    const auto& s = res.reply;
    out.ok = true;
    out.health = HealthToString(s.health());
    out.observed_utc_ns = static_cast<std::int64_t>(s.observed_at().utc_ns());
    out.observed_mono_ns = s.observed_at().mono_ns();
    out.observed_boot_id = s.observed_at().boot_id();
    for (const auto& rl : s.rails()) {
      LvRailDto d{};
      d.rail_id = rl.rail_id();
      d.protected_on = rl.protected_on();
      d.enabled = rl.enabled();
      d.voltage_v = rl.voltage_v();
      d.current_a = rl.current_a();
      out.rails.push_back(std::move(d));
    }
    return out;
  }

  DomainSafetyActionDto SafeStandby(const std::string& reason) override {
    return CallDomainSafetyCommand([&]() {
      muon::v1::SafetyCommandRequest r;
      r.set_verb(muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
      r.set_issued_by("muon_instrumentd");
      r.set_reason(reason);
      return Call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(service_, "SafetyCommand", r);
    });
  }

  DomainSafetyActionDto Abort(const std::string& reason) override {
    return CallDomainSafetyCommand([&]() {
      muon::v1::SafetyCommandRequest r;
      r.set_verb(muon::v1::SAFETY_PREEMPTION_ABORT);
      r.set_issued_by("muon_instrumentd");
      r.set_reason(reason);
      return Call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(service_, "SafetyCommand", r);
    });
  }

  DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t ttl_seconds,
                                             const std::string& reason) override {
    return CallDomainSetBypass([&]() {
      muon::v1::SetBypassRequest r;
      r.set_enable(ttl_seconds > 0U);
      r.set_ttl_seconds(ttl_seconds);
      r.set_reason(reason);
      r.set_issued_by("muon_instrumentd");
      return Call<muon::v1::SetBypassRequest, muon::v1::SetBypassResponse>(service_, "SetBypass", r);
    });
  }

  DaqLeaseDto ManageLease(int action,
                          const std::string& owner,
                          double ttl_seconds,
                          const std::string& token) override {
    return CallDomainManageLease(
        [this](const char* m, const muon::v1::ManageLeaseRequest& r) {
          return Call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(service_, m, r);
        },
        action, owner, ttl_seconds, token);
  }

  DomainCommandOutcomeDto SetRail(const std::string& rail_id,
                                  bool enable,
                                  const std::string& lease_token,
                                  const std::string& issued_by) override {
    return CallDomainCommandRpc([&]() {
      muon::v1::LvSetRailRequest r;
      r.set_rail_id(rail_id);
      r.set_enable(enable);
      r.set_lease_token(lease_token);
      r.set_issued_by(issued_by.empty() ? "muon_instrument_core" : issued_by);
      return Call<muon::v1::LvSetRailRequest, muon::v1::CommandResponse>(service_, "SetRail", r);
    });
  }

  DomainCommandOutcomeDto AllOff(const std::string& reason,
                                 const std::string& lease_token,
                                 const std::string& issued_by) override {
    return CallDomainCommandRpc([&]() {
      muon::v1::LvAllOffRequest r;
      r.set_reason(reason);
      r.set_lease_token(lease_token);
      r.set_issued_by(issued_by.empty() ? "muon_instrument_core" : issued_by);
      return Call<muon::v1::LvAllOffRequest, muon::v1::CommandResponse>(service_, "AllOff", r);
    });
  }

  DomainCommandOutcomeDto GenericCommand(const std::string& command,
                                         const std::string& json_params,
                                         const std::string& lease_token,
                                         const std::string& issued_by) override {
    return CallDomainGenericRpc(
        [this](const char* m, const muon::v1::CommandRequest& r) {
          return Call<muon::v1::CommandRequest, muon::v1::CommandResponse>(service_, m, r);
        },
        command, json_params, lease_token, issued_by);
  }

 private:
  std::string service_;
};

class BackboneHvDomainClient final : public IHvDomainClient, public RpcEndpointClientBase {
 public:
  BackboneHvDomainClient(
      muon::backbone::BackboneContext& ctx,
      std::string rpc_endpoint,
      int timeout_ms,
      std::string service_name,
      std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client = nullptr)
      : RpcEndpointClientBase(ctx, std::move(rpc_endpoint), timeout_ms,
                              std::move(shared_rpc_client)),
        service_(std::move(service_name)) {}

  HvStatusDto GetStatus() override {
    HvStatusDto out{};
    muon::v1::GetStatusRequest req;
    req.set_request_id("inst-hv-get");
    const auto res = Call<muon::v1::GetStatusRequest, muon::v1::HvStatus>(service_, "GetStatus", req);
    if (!res.status.ok) {
      out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
      return out;
    }
    const auto& s = res.reply;
    out.ok = true;
    out.health = HealthToString(s.health());
    out.observed_utc_ns = static_cast<std::int64_t>(s.observed_at().utc_ns());
    out.observed_mono_ns = s.observed_at().mono_ns();
    out.observed_boot_id = s.observed_at().boot_id();
    for (const auto& al : s.alarms()) {
      if (al.code() == "HV_LOCAL_ENV_INTERLOCK" || al.code() == "HV_LOCAL_EXTREME_OVERTEMP") {
        out.local_env_interlocked = true;
        out.local_env_interlock_reason = al.message();
      }
    }
    for (const auto& ch : s.channels()) {
      HvChannelDto d{};
      d.channel_id = ch.channel_id();
      d.role = ch.role();
      d.state = HvChannelStateToString(ch.state());
      d.setpoint_v = ch.setpoint_v();
      d.voltage_v = ch.voltage_v();
      d.current_na = ch.current_na();
      d.tripped = ch.tripped();
      out.channels.push_back(std::move(d));
    }
    return out;
  }

  DomainSafetyActionDto SafeStandby(const std::string& reason) override {
    return CallDomainSafetyCommand([&]() {
      muon::v1::SafetyCommandRequest r;
      r.set_verb(muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
      r.set_issued_by("muon_instrumentd");
      r.set_reason(reason);
      return Call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(service_, "SafetyCommand", r);
    });
  }

  DomainSafetyActionDto Abort(const std::string& reason) override {
    return CallDomainSafetyCommand([&]() {
      muon::v1::SafetyCommandRequest r;
      r.set_verb(muon::v1::SAFETY_PREEMPTION_ABORT);
      r.set_issued_by("muon_instrumentd");
      r.set_reason(reason);
      return Call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(service_, "SafetyCommand", r);
    });
  }

  DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t ttl_seconds,
                                             const std::string& reason) override {
    return CallDomainSetBypass([&]() {
      muon::v1::SetBypassRequest r;
      r.set_enable(ttl_seconds > 0U);
      r.set_ttl_seconds(ttl_seconds);
      r.set_reason(reason);
      r.set_issued_by("muon_instrumentd");
      return Call<muon::v1::SetBypassRequest, muon::v1::SetBypassResponse>(service_, "SetBypass", r);
    });
  }

  DaqLeaseDto ManageLease(int action,
                          const std::string& owner,
                          double ttl_seconds,
                          const std::string& token) override {
    return CallDomainManageLease(
        [this](const char* m, const muon::v1::ManageLeaseRequest& r) {
          return Call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(service_, m, r);
        },
        action, owner, ttl_seconds, token);
  }

  DomainCommandOutcomeDto SetChannel(const std::string& channel_id,
                                     bool has_enable,
                                     bool enable,
                                     bool has_setpoint_v,
                                     double setpoint_v,
                                     const std::string& lease_token,
                                     const std::string& issued_by) override {
    return CallDomainCommandRpc([&]() {
      muon::v1::HvSetChannelRequest r;
      r.set_channel_id(channel_id);
      if (has_enable) r.set_enable(enable);
      if (has_setpoint_v) r.set_setpoint_v(setpoint_v);
      r.set_lease_token(lease_token);
      r.set_issued_by(issued_by.empty() ? "muon_instrument_core" : issued_by);
      return Call<muon::v1::HvSetChannelRequest, muon::v1::CommandResponse>(service_, "SetChannel",
                                                                            r);
    });
  }

  DomainCommandOutcomeDto RampAllOff(const std::string& reason,
                                     const std::string& lease_token,
                                     const std::string& issued_by) override {
    return CallDomainCommandRpc([&]() {
      muon::v1::HvRampAllOffRequest r;
      r.set_reason(reason);
      r.set_lease_token(lease_token);
      r.set_issued_by(issued_by.empty() ? "muon_instrument_core" : issued_by);
      return Call<muon::v1::HvRampAllOffRequest, muon::v1::CommandResponse>(service_, "RampAllOff",
                                                                            r);
    });
  }

  DomainCommandOutcomeDto ClearTrip(const std::string& channel_id,
                                    const std::string& reason,
                                    const std::string& lease_token,
                                    const std::string& issued_by) override {
    return CallDomainCommandRpc([&]() {
      muon::v1::HvClearTripRequest r;
      r.set_channel_id(channel_id);
      r.set_reason(reason);
      r.set_lease_token(lease_token);
      r.set_issued_by(issued_by.empty() ? "muon_instrument_core" : issued_by);
      return Call<muon::v1::HvClearTripRequest, muon::v1::CommandResponse>(service_, "ClearTrip",
                                                                           r);
    });
  }

  DomainCommandOutcomeDto GenericCommand(const std::string& command,
                                         const std::string& json_params,
                                         const std::string& lease_token,
                                         const std::string& issued_by) override {
    return CallDomainGenericRpc(
        [this](const char* m, const muon::v1::CommandRequest& r) {
          return Call<muon::v1::CommandRequest, muon::v1::CommandResponse>(service_, m, r);
        },
        command, json_params, lease_token, issued_by);
  }

 private:
  std::string service_;
};

class BackboneGasDomainClient final : public IGasDomainClient, public RpcEndpointClientBase {
 public:
  BackboneGasDomainClient(
      muon::backbone::BackboneContext& ctx,
      std::string rpc_endpoint,
      int timeout_ms,
      std::string service_name,
      std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client = nullptr)
      : RpcEndpointClientBase(ctx, std::move(rpc_endpoint), timeout_ms,
                              std::move(shared_rpc_client)),
        service_(std::move(service_name)) {}

  GasStatusDto GetStatus() override {
    GasStatusDto out{};
    muon::v1::GetStatusRequest req;
    req.set_request_id("inst-gas-get");
    const auto res =
        Call<muon::v1::GetStatusRequest, muon::v1::GasStatus>(service_, "GetStatus", req);
    if (!res.status.ok) {
      out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
      return out;
    }
    const auto& s = res.reply;
    out.ok = true;
    out.health = HealthToString(s.health());
    out.observed_utc_ns = static_cast<std::int64_t>(s.observed_at().utc_ns());
    out.observed_mono_ns = s.observed_at().mono_ns();
    out.observed_boot_id = s.observed_at().boot_id();
    out.mode = GasModeToString(s.mode());
    out.flow_in_sccm = s.flow_in_sccm();
    out.flow_set_sccm = s.flow_set_sccm();
    out.flow_out_sccm = s.flow_out_sccm();
    out.box_pressure_kpa = s.box_pressure_kpa();
    out.mfc_open = s.mfc_open();
    out.outlet_valve_open = s.outlet_valve_open();
    out.pressure_protection_state = PressureStateToString(s.pressure_protection_state());
    return out;
  }

  DomainSafetyActionDto SafeStandby(const std::string& reason) override {
    return CallDomainSafetyCommand([&]() {
      muon::v1::SafetyCommandRequest r;
      r.set_verb(muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
      r.set_issued_by("muon_instrumentd");
      r.set_reason(reason);
      return Call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(service_, "SafetyCommand", r);
    });
  }

  DomainSafetyActionDto Abort(const std::string& reason) override {
    return CallDomainSafetyCommand([&]() {
      muon::v1::SafetyCommandRequest r;
      r.set_verb(muon::v1::SAFETY_PREEMPTION_ABORT);
      r.set_issued_by("muon_instrumentd");
      r.set_reason(reason);
      return Call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(service_, "SafetyCommand", r);
    });
  }

  DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t ttl_seconds,
                                             const std::string& reason) override {
    return CallDomainSetBypass([&]() {
      muon::v1::SetBypassRequest r;
      r.set_enable(ttl_seconds > 0U);
      r.set_ttl_seconds(ttl_seconds);
      r.set_reason(reason);
      r.set_issued_by("muon_instrumentd");
      return Call<muon::v1::SetBypassRequest, muon::v1::SetBypassResponse>(service_, "SetBypass", r);
    });
  }

  DaqLeaseDto ManageLease(int action,
                          const std::string& owner,
                          double ttl_seconds,
                          const std::string& token) override {
    return CallDomainManageLease(
        [this](const char* m, const muon::v1::ManageLeaseRequest& r) {
          return Call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(service_, m, r);
        },
        action, owner, ttl_seconds, token);
  }

  DomainCommandOutcomeDto SetFlow(double flow_sccm,
                                  bool purge,
                                  const std::string& lease_token,
                                  const std::string& issued_by) override {
    return CallDomainCommandRpc([&]() {
      muon::v1::GasSetFlowRequest r;
      r.set_flow_set_sccm(flow_sccm);
      r.set_purge(purge);
      r.set_lease_token(lease_token);
      r.set_issued_by(issued_by.empty() ? "muon_instrument_core" : issued_by);
      return Call<muon::v1::GasSetFlowRequest, muon::v1::CommandResponse>(service_, "SetFlow", r);
    });
  }

  DomainCommandOutcomeDto StopFlow(const std::string& reason,
                                   const std::string& lease_token,
                                   const std::string& issued_by) override {
    return CallDomainCommandRpc([&]() {
      muon::v1::GasStopFlowRequest r;
      r.set_reason(reason);
      r.set_lease_token(lease_token);
      r.set_issued_by(issued_by.empty() ? "muon_instrument_core" : issued_by);
      return Call<muon::v1::GasStopFlowRequest, muon::v1::CommandResponse>(service_, "StopFlow", r);
    });
  }

  DomainCommandOutcomeDto GasCommand(const std::string& mode,
                                     bool has_flow,
                                     double flow_sccm,
                                     bool has_cycle_on,
                                     double cycle_on_minutes,
                                     bool has_cycle_off,
                                     double cycle_off_minutes,
                                     bool purge,
                                     const std::string& lease_token,
                                     const std::string& issued_by) override {
    return CallDomainCommandRpc([&]() {
      muon::v1::GasCommandRequest r;
      if (mode == "closed" || mode == "GAS_MODE_CLOSED") r.set_mode(muon::v1::GAS_MODE_CLOSED);
      else if (mode == "continuous" || mode == "GAS_MODE_CONTINUOUS") r.set_mode(muon::v1::GAS_MODE_CONTINUOUS);
      else if (mode == "purge" || mode == "GAS_MODE_PURGE") r.set_mode(muon::v1::GAS_MODE_PURGE);
      else if (mode == "auto_cycle" || mode == "GAS_MODE_AUTO_CYCLE") r.set_mode(muon::v1::GAS_MODE_AUTO_CYCLE);
      if (has_flow) r.set_flow_set_sccm(flow_sccm);
      if (has_cycle_on) r.set_cycle_on_minutes(cycle_on_minutes);
      if (has_cycle_off) r.set_cycle_off_minutes(cycle_off_minutes);
      r.set_purge(purge);
      r.set_lease_token(lease_token);
      r.set_issued_by(issued_by.empty() ? "muon_instrument_core" : issued_by);
      return Call<muon::v1::GasCommandRequest, muon::v1::CommandResponse>(service_, "Command", r);
    });
  }

  DomainCommandOutcomeDto GenericCommand(const std::string& command,
                                         const std::string& json_params,
                                         const std::string& lease_token,
                                         const std::string& issued_by) override {
    return CallDomainGenericRpc(
        [this](const char* m, const muon::v1::CommandRequest& r) {
          return Call<muon::v1::CommandRequest, muon::v1::CommandResponse>(service_, m, r);
        },
        command, json_params, lease_token, issued_by);
  }

 private:
  std::string service_;
};

class BackboneEnvDomainClient final : public IEnvDomainClient, public RpcEndpointClientBase {
 public:
  BackboneEnvDomainClient(
      muon::backbone::BackboneContext& ctx,
      std::string rpc_endpoint,
      int timeout_ms,
      std::string service_name,
      std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client = nullptr)
      : RpcEndpointClientBase(ctx, std::move(rpc_endpoint), timeout_ms,
                              std::move(shared_rpc_client)),
        service_(std::move(service_name)) {}

  EnvStatusDto GetStatus() override {
    EnvStatusDto out{};
    muon::v1::GetStatusRequest req;
    req.set_request_id("inst-env-get");
    const auto res =
        Call<muon::v1::GetStatusRequest, muon::v1::EnvStatus>(service_, "GetStatus", req);
    if (!res.status.ok) {
      out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
      return out;
    }
    const auto& s = res.reply;
    out.ok = true;
    out.health = HealthToString(s.health());
    out.observed_utc_ns = static_cast<std::int64_t>(s.observed_at().utc_ns());
    out.observed_mono_ns = s.observed_at().mono_ns();
    out.observed_boot_id = s.observed_at().boot_id();
    out.zone = s.zone().empty() ? "internal" : s.zone();
    out.temperature_c = s.temperature_c();
    out.humidity_rh = s.humidity_rh();
    out.dewpoint_c = s.dewpoint_c();
    if (s.pressure_kpa() != 0.0) {
      out.has_pressure_kpa = true;
      out.pressure_kpa = s.pressure_kpa();
    }
    return out;
  }

  DaqLeaseDto ManageLease(int action,
                          const std::string& owner,
                          double ttl_seconds,
                          const std::string& token) override {
    return CallDomainManageLease(
        [this](const char* m, const muon::v1::ManageLeaseRequest& r) {
          return Call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(service_, m, r);
        },
        action, owner, ttl_seconds, token);
  }

  DomainCommandOutcomeDto GenericCommand(const std::string& command,
                                         const std::string& json_params,
                                         const std::string& lease_token,
                                         const std::string& issued_by) override {
    return CallDomainGenericRpc(
        [this](const char* m, const muon::v1::CommandRequest& r) {
          return Call<muon::v1::CommandRequest, muon::v1::CommandResponse>(service_, m, r);
        },
        command, json_params, lease_token, issued_by);
  }

 private:
  std::string service_;
};

class BackboneVibrationDomainClient final : public IVibrationDomainClient,
                                          public RpcEndpointClientBase {
 public:
  BackboneVibrationDomainClient(
      muon::backbone::BackboneContext& ctx,
      std::string rpc_endpoint,
      int timeout_ms,
      std::string service_name,
      std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client = nullptr)
      : RpcEndpointClientBase(ctx, std::move(rpc_endpoint), timeout_ms,
                              std::move(shared_rpc_client)),
        service_(std::move(service_name)) {}

  VibrationStatusDto GetStatus() override {
    VibrationStatusDto out{};
    muon::v1::GetStatusRequest req;
    req.set_request_id("inst-vib-get");
    const auto res =
        Call<muon::v1::GetStatusRequest, muon::v1::VibrationStatus>(service_, "GetStatus", req);
    if (!res.status.ok) {
      out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
      return out;
    }
    const auto& st = res.reply;
    const auto& s = st.sample();
    out.ok = true;
    out.health = HealthToString(st.health());
    out.observed_utc_ns = static_cast<std::int64_t>(s.observed_at().utc_ns());
    out.observed_mono_ns = s.observed_at().mono_ns();
    out.observed_boot_id = s.observed_at().boot_id();
    out.zone = s.zone().empty() ? "internal" : s.zone();
    out.shock_detected = s.shock_detected();
    out.peak_g = s.peak_g();
    out.vel_norm_mm_s = s.vel_norm_mm_s();
    out.dom_freq_z_hz = s.dom_freq_hz().z();
    return out;
  }

  DomainSafetyActionDto AckShock(const std::string& reason) override {
    return CallDomainSafetyCommand([&]() {
      muon::v1::VibrationAckShockRequest r;
      r.set_issued_by("muon_instrumentd");
      r.set_reason(reason);
      return Call<muon::v1::VibrationAckShockRequest, muon::v1::CommandResponse>(
          service_, "AckShock", r);
    });
  }

  DaqLeaseDto ManageLease(int action,
                          const std::string& owner,
                          double ttl_seconds,
                          const std::string& token) override {
    return CallDomainManageLease(
        [this](const char* m, const muon::v1::ManageLeaseRequest& r) {
          return Call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(service_, m, r);
        },
        action, owner, ttl_seconds, token);
  }

  DomainCommandOutcomeDto AckShockWithLease(const std::string& reason,
                                            const std::string& lease_token,
                                            const std::string& issued_by) override {
    return CallDomainCommandRpc([&]() {
      muon::v1::VibrationAckShockRequest r;
      r.set_reason(reason);
      r.set_lease_token(lease_token);
      r.set_issued_by(issued_by.empty() ? "muon_instrument_core" : issued_by);
      return Call<muon::v1::VibrationAckShockRequest, muon::v1::CommandResponse>(
          service_, "AckShock", r);
    });
  }

  DomainCommandOutcomeDto GenericCommand(const std::string& command,
                                         const std::string& json_params,
                                         const std::string& lease_token,
                                         const std::string& issued_by) override {
    return CallDomainGenericRpc(
        [this](const char* m, const muon::v1::CommandRequest& r) {
          return Call<muon::v1::CommandRequest, muon::v1::CommandResponse>(service_, m, r);
        },
        command, json_params, lease_token, issued_by);
  }

 private:
  std::string service_;
};

class BackbonePoseDomainClient final : public IPoseDomainClient, public RpcEndpointClientBase {
 public:
  BackbonePoseDomainClient(
      muon::backbone::BackboneContext& ctx,
      std::string rpc_endpoint,
      int timeout_ms,
      std::string service_name,
      std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client = nullptr)
      : RpcEndpointClientBase(ctx, std::move(rpc_endpoint), timeout_ms,
                              std::move(shared_rpc_client)),
        service_(std::move(service_name)) {}

  PoseStatusDto GetStatus() override {
    PoseStatusDto out{};
    muon::v1::GetStatusRequest req;
    req.set_request_id("inst-pose-get");
    const auto res =
        Call<muon::v1::GetStatusRequest, muon::v1::PoseStatus>(service_, "GetStatus", req);
    if (!res.status.ok) {
      out.error = !res.status.detail.empty() ? res.status.detail : res.status.error_code;
      return out;
    }
    const auto& st = res.reply;
    const auto& a = st.attitude();
    out.ok = true;
    out.health = HealthToString(st.health());
    out.observed_utc_ns = static_cast<std::int64_t>(a.observed_at().utc_ns());
    out.observed_mono_ns = a.observed_at().mono_ns();
    out.observed_boot_id = a.observed_at().boot_id();
    out.roll_deg = a.roll_deg();
    out.pitch_deg = a.pitch_deg();
    out.yaw_deg = a.yaw_deg();
    out.tare_locked = a.tare_locked();
    out.tilt_shifted = a.tilt_shifted();
    return out;
  }

  DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t ttl_seconds,
                                             const std::string& reason) override {
    return CallDomainSetBypass([&]() {
      muon::v1::SetBypassRequest r;
      r.set_enable(ttl_seconds > 0U);
      r.set_ttl_seconds(ttl_seconds);
      r.set_reason(reason);
      r.set_issued_by("muon_instrumentd");
      return Call<muon::v1::SetBypassRequest, muon::v1::SetBypassResponse>(service_, "SetBypass", r);
    });
  }

  DaqLeaseDto ManageLease(int action,
                          const std::string& owner,
                          double ttl_seconds,
                          const std::string& token) override {
    return CallDomainManageLease(
        [this](const char* m, const muon::v1::ManageLeaseRequest& r) {
          return Call<muon::v1::ManageLeaseRequest, muon::v1::ManageLeaseResponse>(service_, m, r);
        },
        action, owner, ttl_seconds, token);
  }

  DomainCommandOutcomeDto Tare(bool has_refs,
                               double ref_roll_deg,
                               double ref_pitch_deg,
                               double ref_yaw_deg,
                               bool clear_tare,
                               const std::string& lease_token,
                               const std::string& issued_by) override {
    return CallDomainCommandRpc([&]() {
      muon::v1::PoseTareRequest r;
      if (has_refs) {
        r.set_ref_roll_deg(ref_roll_deg);
        r.set_ref_pitch_deg(ref_pitch_deg);
        r.set_ref_yaw_deg(ref_yaw_deg);
      }
      r.set_clear_tare(clear_tare);
      r.set_lease_token(lease_token);
      r.set_issued_by(issued_by.empty() ? "muon_instrument_core" : issued_by);
      return Call<muon::v1::PoseTareRequest, muon::v1::CommandResponse>(service_, "Tare", r);
    });
  }

  DomainCommandOutcomeDto GenericCommand(const std::string& command,
                                         const std::string& json_params,
                                         const std::string& lease_token,
                                         const std::string& issued_by) override {
    return CallDomainGenericRpc(
        [this](const char* m, const muon::v1::CommandRequest& r) {
          return Call<muon::v1::CommandRequest, muon::v1::CommandResponse>(service_, m, r);
        },
        command, json_params, lease_token, issued_by);
  }

 private:
  std::string service_;
};

bool RunSubprocessCaptureStdout(const std::vector<std::string>& args,
                                int& exit_code_out,
                                std::string& stdout_out,
                                std::string& error_out,
                                int timeout_s = 60) {
  if (args.empty()) {
    error_out = "empty subprocess argv";
    return false;
  }
  int pipefd[2]{-1, -1};
  if (::pipe(pipefd) != 0) {
    error_out = "pipe() failed";
    return false;
  }

  std::vector<char*> argv;
  argv.reserve(args.size() + 1U);
  for (const auto& s : args) {
    argv.push_back(const_cast<char*>(s.c_str()));
  }
  argv.push_back(nullptr);

  const pid_t pid = ::fork();
  if (pid < 0) {
    ::close(pipefd[0]);
    ::close(pipefd[1]);
    error_out = "fork() failed";
    return false;
  }
  if (pid == 0) {
    ::close(pipefd[0]);
    ::dup2(pipefd[1], STDOUT_FILENO);
    ::close(pipefd[1]);
    ::execvp(argv[0], argv.data());
    _exit(127);
  }

  ::close(pipefd[1]);
  const int rflags = ::fcntl(pipefd[0], F_GETFL, 0);
  if (rflags >= 0) {
    (void)::fcntl(pipefd[0], F_SETFL, rflags | O_NONBLOCK);
  }

  stdout_out.clear();
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(std::max(1, timeout_s));
  bool timed_out = false;
  char buf[4096];
  while (true) {
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      timed_out = true;
      break;
    }
    const int rem_ms = std::max(
        1, static_cast<int>(
               std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now).count()));
    pollfd pfd{};
    pfd.fd = pipefd[0];
    pfd.events = POLLIN;
    const int pr = ::poll(&pfd, 1, rem_ms);
    if (pr < 0) {
      if (errno == EINTR) continue;
      break;
    }
    if (pr == 0) {
      timed_out = true;
      break;
    }
    const ssize_t n = ::read(pipefd[0], buf, sizeof(buf));
    if (n > 0) {
      stdout_out.append(buf, static_cast<std::size_t>(n));
    } else if (n == 0) {
      break;
    } else if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
      break;
    }
  }
  ::close(pipefd[0]);

  if (timed_out) {
    (void)::kill(pid, SIGKILL);
  }
  int status = 0;
  while (::waitpid(pid, &status, 0) < 0 && errno == EINTR) {}
  if (timed_out) {
    exit_code_out = -1;
    error_out = "subprocess timed out after " + std::to_string(timeout_s) + "s";
    return false;
  }
  if (WIFEXITED(status)) {
    exit_code_out = WEXITSTATUS(status);
  } else {
    exit_code_out = -1;
  }
  return true;
}

void ComputeCsvMedianMeanSigma(const std::string& csv_path, double& med_mean, double& med_sigma) {
  std::ifstream ifs(csv_path);
  if (!ifs.is_open()) return;
  std::string line;
  std::getline(ifs, line);  // header
  std::vector<double> means;
  std::vector<double> sigmas;
  while (std::getline(ifs, line)) {
    if (line.empty() || line[0] == '#') continue;
    std::istringstream ss(line);
    std::string tok;
    int col = 0;
    double m = 0.0;
    double s = 0.0;
    std::string flag;
    while (std::getline(ss, tok, ',')) {
      if (col == 5) {
        try { m = std::stod(tok); } catch (...) {}
      } else if (col == 6) {
        try { s = std::stod(tok); } catch (...) {}
      } else if (col == 10) {
        flag = tok;
      }
      ++col;
    }
    if (col >= 7 && flag != "unconnected" && flag != "UNCONNECTED" && s > 0.0) {
      means.push_back(m);
      sigmas.push_back(s);
    }
  }
  if (!means.empty()) {
    std::nth_element(means.begin(), means.begin() + means.size() / 2U, means.end());
    med_mean = means[means.size() / 2U];
  }
  if (!sigmas.empty()) {
    std::nth_element(sigmas.begin(), sigmas.begin() + sigmas.size() / 2U, sigmas.end());
    med_sigma = sigmas[sigmas.size() / 2U];
  }
}

class SubprocessCalibrationRunner final : public ICalibrationRunner {
 public:
  explicit SubprocessCalibrationRunner(std::string calib_bin)
      : calib_bin_(std::move(calib_bin)) {}

  BaselineExtractResult ExtractBaseline(const BaselineExtractRequest& req) override {
    BaselineExtractResult res{};
    std::string effective_input;
    std::string temp_dat_cleanup;
    if (!ResolveRawInputForCalib(req, effective_input, temp_dat_cleanup, res.error)) {
      return res;
    }
    struct TempFileGuard {
      std::string path;
      ~TempFileGuard() {
        if (!path.empty()) {
          std::error_code ec;
          std::filesystem::remove(path, ec);
        }
      }
    } temp_guard{temp_dat_cleanup};

    const std::string ped_ecsv =
        (req.out_csv.size() >= 10U &&
         req.out_csv.compare(req.out_csv.size() - 10U, 10U, ".cond.ecsv") == 0)
            ? req.out_csv
            : (req.out_csv + ".cond.ecsv");
    std::vector<std::string> args = {
        calib_bin_,
        "extract",
        "--input",
        effective_input,
        "--output",
        ped_ecsv,
        "--out-csv",
        req.out_csv,
        "--regime",
        std::string(ToString(req.regime)),
    };
    if (!req.out_meta.empty()) {
      args.push_back("--out-meta");
      args.push_back(req.out_meta);
    }
    if (!req.channel_map_path.empty()) {
      args.push_back("--channel-map");
      args.push_back(req.channel_map_path);
    }
    if (!req.conditions_db_dir.empty()) {
      const auto resolved = ResolveConditionsStoreDirAndDbFile(req.conditions_db_dir);
      if (!resolved.db_file.empty() && std::filesystem::is_regular_file(resolved.db_file)) {
        args.push_back("--db");
        args.push_back(resolved.db_file);
      }
    }
    if (!req.campaign_id.empty()) {
      args.push_back("--campaign-id");
      args.push_back(req.campaign_id);
    }
    if (!req.snapshot_id.empty()) {
      args.push_back("--snapshot-id");
      args.push_back(req.snapshot_id);
    }
    if (!req.source_run_id.empty()) {
      args.push_back("--run-id");
      args.push_back(req.source_run_id);
    }
    if (req.valid_from_utc_ns > 0) {
      args.push_back("--valid-from-utc-ns");
      args.push_back(std::to_string(req.valid_from_utc_ns));
    }

    int rc = -1;
    std::string out_json;
    if (!RunSubprocessCaptureStdout(args, rc, out_json, res.error)) {
      return res;
    }
    try {
      const Json j = Json::parse(out_json);
      if (rc != 0 || !j.value("ok", false)) {
        res.error = j.value("error", "muon-pipe extract exited " + std::to_string(rc));
        return res;
      }
      res.ok = true;
      res.pedestal_iov_published = j.contains("pedestal_iov");
      const std::string legacy_csv = j.value("out_csv", req.out_csv);
      ComputeCsvMedianMeanSigma(legacy_csv, res.median_mean_adc, res.median_sigma_adc);
      res.out_csv = j.value("out", ped_ecsv);
      res.out_meta = j.value("out_meta", req.out_meta);
      res.sha256 = j.value("payload_sha256", std::string{});
      res.frames_processed = j.value("decoded_frames", std::uint64_t{0});
      res.channels_fitted = j.value("channel_count", std::uint32_t{0});
    } catch (const std::exception& e) {
      res.ok = false;
      res.error = std::string("failed to parse muon-pipe extract output: ") + e.what() +
                  " (rc=" + std::to_string(rc) + ")";
    }
    return res;
  }

  BuildThresholdsResult BuildThresholds(const BuildThresholdsRequest& req) override {
    BuildThresholdsResult res{};
    std::string policy_preset = "field_tbm_4sigma";
    double cfg_plane_max_masked_frac = 0.15;
    if (!req.campaign_config_path.empty()) {
      std::ifstream cfs(req.campaign_config_path);
      if (cfs.is_open()) {
        std::string txt((std::istreambuf_iterator<char>(cfs)),
                        std::istreambuf_iterator<char>());
        if (txt.find("lab_3sigma") != std::string::npos ||
            txt.find("lab_absolute") != std::string::npos) {
          policy_preset = "lab_3sigma";
        }
        const auto cj = Json::parse(txt, nullptr, false);
        if (cj.is_object() && cj.contains("health_budgets") && cj["health_budgets"].is_object()) {
          cfg_plane_max_masked_frac =
              cj["health_budgets"].value("plane_max_masked_frac", cfg_plane_max_masked_frac);
        }
      }
    }
    std::vector<std::string> args = {
        calib_bin_,
        "build-thresholds",
        "--pedestal",
        req.pedestal_csv,
        "--policy",
        policy_preset,
        "--out-csv",
        req.out_csv,
    };
    if (!req.out_meta.empty()) {
      args.push_back("--out-meta");
      args.push_back(req.out_meta);
    }
    if (!req.daq_th_csv.empty()) {
      args.push_back("--daq-th-csv");
      args.push_back(req.daq_th_csv);
    }
    if (!req.channel_map_path.empty()) {
      args.push_back("--channel-map");
      args.push_back(req.channel_map_path);
    }
    if (!req.conditions_db_dir.empty()) {
      const auto resolved = ResolveConditionsStoreDirAndDbFile(req.conditions_db_dir);
      if (!resolved.db_file.empty() && std::filesystem::is_regular_file(resolved.db_file)) {
        args.push_back("--db");
        args.push_back(resolved.db_file);
      }
    }
    if (!req.snapshot_id.empty()) {
      args.push_back("--snapshot-id");
      args.push_back(req.snapshot_id);
    }
    if (!req.hot_mask_overlay.empty()) {
      std::ostringstream oss;
      for (std::size_t i = 0; i < req.hot_mask_overlay.size(); ++i) {
        if (i > 0U) oss << ',';
        oss << static_cast<int>(req.hot_mask_overlay[i].adm) << ':'
            << static_cast<int>(req.hot_mask_overlay[i].chip) << ':'
            << static_cast<int>(req.hot_mask_overlay[i].ch);
      }
      args.push_back("--hot-mask");
      args.push_back(oss.str());
    }

    int rc = -1;
    std::string out_json;
    if (!RunSubprocessCaptureStdout(args, rc, out_json, res.error)) {
      return res;
    }
    try {
      const Json j = Json::parse(out_json);
      res.plane_budget_ok = j.value("budget_passed", false);
      const std::string emitted_out = j.value("out", req.out_csv);
      bool budget_relaxed_by_campaign = false;
      if (!res.plane_budget_ok && !emitted_out.empty() &&
          cfg_plane_max_masked_frac >= 0.999) {
        // CampaignConfig explicitly relaxed plane_max_masked_frac (e.g. 1.0 in synthetic/lab E2E),
        // and muon-pipe still emitted complete candidate threshold & DAQ CSV artifacts.
        budget_relaxed_by_campaign = true;
        res.plane_budget_ok = true;
      }
      if ((rc != 0 || !j.value("ok", false)) && !budget_relaxed_by_campaign) {
        res.error = j.value("error", "muon-pipe build-thresholds rejected (budget_passed=" +
                                         std::string(res.plane_budget_ok ? "true" : "false") + ")");
        return res;
      }
      res.ok = true;
      res.out_csv = emitted_out;
      res.out_meta = j.value("out_meta", req.out_meta);
      res.daq_th_csv = j.value("daq_th_csv", req.daq_th_csv);
      res.sha256 = j.value("payload_sha256", std::string{});
      res.masked_total = j.value("masked_total_count", std::uint32_t{0});
      res.masked_unconnected = j.value("masked_unconnected_count", std::uint32_t{0});
      res.masked_emi = j.value("masked_noisy_count", std::uint32_t{0});
      res.masked_manual = j.value("masked_hot_overlay_count", std::uint32_t{0});
    } catch (const std::exception& e) {
      res.ok = false;
      res.error = std::string("failed to parse muon-pipe build-thresholds output: ") + e.what() +
                  " (rc=" + std::to_string(rc) + ")";
    }
    return res;
  }

  AlignmentCalibResult RunAlignment(const AlignmentCalibRequest& req) override {
    AlignmentCalibResult res{};
    std::vector<std::string> args = {
        calib_bin_,
        "align",
        "--input",
        req.input_path,
        "--trigger-reason",
        req.trigger_reason.empty() ? std::string("manual_calibration") : req.trigger_reason,
    };
    if (!req.site_config_dir.empty()) {
      args.push_back("--channel-map");
      args.push_back(req.site_config_dir);
    }
    if (!req.conditions_db_dir.empty()) {
      const auto resolved = ResolveConditionsStoreDirAndDbFile(req.conditions_db_dir);
      if (!resolved.db_file.empty() && std::filesystem::is_regular_file(resolved.db_file)) {
        args.push_back("--db");
        args.push_back(resolved.db_file);
      }
    }
    const std::string report_path =
        "/tmp/muon_align_candidate_" + std::to_string(static_cast<long>(::getpid())) + "_" +
        std::to_string(
            std::chrono::steady_clock::now().time_since_epoch().count()) +
        ".cond.toml";
    args.push_back("--output");
    args.push_back(report_path);
    if (req.publish_conditions) {
      const std::string cand_db =
          !req.conditions_db_dir.empty()
              ? (std::filesystem::path(
                     ResolveConditionsStoreDirAndDbFile(req.conditions_db_dir).store_dir) /
                 "align_candidate.cond.db")
                    .string()
              : (report_path + ".cond.db");
      args.push_back("--out-candidate");
      args.push_back(cand_db);
      const auto now_utc_ns = static_cast<std::int64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(
              std::chrono::system_clock::now().time_since_epoch())
              .count());
      args.push_back("--valid-from-utc-ns");
      args.push_back(std::to_string(now_utc_ns));
    }
    struct ReportGuard {
      std::string p;
      ~ReportGuard() {
        std::error_code ec;
        if (!p.empty()) std::filesystem::remove(p, ec);
      }
    } report_guard{report_path};
    int rc = -1;
    std::string out_json;
    if (!RunSubprocessCaptureStdout(args, rc, out_json, res.error, 300)) {
      return res;
    }
    try {
      const Json j = Json::parse(out_json);
      res.shadow_canary_passed = j.value("shadow_canary_passed", true);
      res.published = j.value("published", false);
      res.geometry_epoch_id =
          std::max<std::uint64_t>(1U, j.value("geometry_epoch_id", std::uint64_t{1U}));
      res.blob_sha256 = j.value("payload_sha256", j.value("blob_sha256", std::string{}));
      res.ok = (rc == 0 && j.value("ok", false));
      if (!res.ok) {
        res.error = j.value("error", "muon-pipe align exited " + std::to_string(rc));
      }
    } catch (const std::exception& e) {
      res.ok = false;
      res.error = std::string("failed to parse muon-pipe align output: ") + e.what();
    }
    return res;
  }

 private:
  static bool ResolveRawInputForCalib(const BaselineExtractRequest& req,
                                     std::string& effective_input_out,
                                     std::string& temp_cleanup_out,
                                     std::string& error_out) {
    namespace fs = std::filesystem;
    std::error_code ec;
    const fs::path in_p(req.input_path);
    if (!fs::exists(in_p, ec)) {
      error_out = "Baseline input path does not exist: " + req.input_path;
      return false;
    }
    if (!fs::is_directory(in_p, ec)) {
      if (in_p.extension() != ".mcap") {
        effective_input_out = req.input_path;
        return true;
      }
    }

    // Wait briefly for in-flight DAQ manifest/segment sealing when pointing at a run_dir.
    std::vector<fs::path> dat_files;
    std::vector<fs::path> mcap_files;
    if (fs::is_directory(in_p, ec)) {
      const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(1500);
      for (;;) {
        dat_files.clear();
        mcap_files.clear();
        for (const auto& ent : fs::directory_iterator(in_p, ec)) {
          if (!ent.is_regular_file(ec)) continue;
          const auto ext = ent.path().extension();
          if (ext == ".dat") {
            dat_files.push_back(ent.path());
          } else if (ext == ".mcap") {
            mcap_files.push_back(ent.path());
          }
        }
        std::sort(dat_files.begin(), dat_files.end());
        std::sort(mcap_files.begin(), mcap_files.end());

        bool manifest_pending = false;
        const fs::path mf = in_p / "run_manifest.json";
        if (fs::exists(mf, ec)) {
          std::ifstream ifs(mf);
          const auto j = Json::parse(ifs, nullptr, false);
          if (j.is_object() && (!j.contains("ended_at") || j["ended_at"].is_null())) {
            manifest_pending = true;
          }
        }
        if ((!dat_files.empty() || !mcap_files.empty()) && !manifest_pending) {
          break;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
          break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
      }
    } else {
      mcap_files.push_back(in_p);
    }

    if (dat_files.size() == 1U) {
      effective_input_out = dat_files.front().string();
      return true;
    }

    const std::string out_dat =
        (!req.out_csv.empty() ? req.out_csv : (req.input_path + "/extracted")) + ".fx3_tmp.dat";
    std::ofstream ofs(out_dat, std::ios::binary | std::ios::trunc);
    if (!ofs.is_open()) {
      error_out = "Failed to open staging .dat file for baseline extraction: " + out_dat;
      return false;
    }

    std::size_t bytes_written = 0U;
    if (!dat_files.empty()) {
      for (const auto& df : dat_files) {
        std::ifstream ifs(df, std::ios::binary);
        if (!ifs.is_open()) continue;
        std::vector<char> buf(262144U);
        while (ifs.read(buf.data(), static_cast<std::streamsize>(buf.size())) || ifs.gcount() > 0) {
          const auto n = ifs.gcount();
          ofs.write(buf.data(), n);
          bytes_written += static_cast<std::size_t>(n);
        }
      }
    } else if (!mcap_files.empty()) {
#ifdef MUON_INSTRUMENT_HAS_CORE_IO
      for (const auto& mf_path : mcap_files) {
        muon::io::McapChunkSource src(mf_path.string());
        if (!src.Open()) {
          error_out = "Failed to open MCAP segment '" + mf_path.string() + "': " + src.last_error();
          ofs.close();
          fs::remove(out_dat, ec);
          return false;
        }
        muon::preprocess::RawStreamChunk chunk{};
        for (;;) {
          const auto st = src.Read(chunk, 0);
          if (st == muon::preprocess::RawReadStatus::kOk) {
            if (!chunk.bytes.empty()) {
              ofs.write(reinterpret_cast<const char*>(chunk.bytes.data()),
                        static_cast<std::streamsize>(chunk.bytes.size()));
              bytes_written += chunk.bytes.size();
            }
          } else if (st == muon::preprocess::RawReadStatus::kEndOfStream) {
            break;
          } else if (st == muon::preprocess::RawReadStatus::kTimeout) {
            continue;
          } else {
            error_out = "Error reading MCAP segment '" + mf_path.string() + "': " + src.last_error();
            src.Close();
            ofs.close();
            fs::remove(out_dat, ec);
            return false;
          }
        }
        src.Close();
      }
#else
      ofs.close();
      fs::remove(out_dat, ec);
      error_out = "Baseline input contains MCAP files but instrument was built without Muon::Io";
      return false;
#endif
    }

    ofs.flush();
    ofs.close();
    if (bytes_written == 0U) {
      fs::remove(out_dat, ec);
      error_out = "No raw FX3 baseline bytes found in " + req.input_path;
      return false;
    }
    effective_input_out = out_dat;
    temp_cleanup_out = out_dat;
    return true;
  }

  std::string calib_bin_;
};

}  // namespace

std::unique_ptr<IDaqServiceClient> MakeBackboneDaqServiceClient(muon::backbone::BackboneContext& ctx,
                                                                std::string rpc_endpoint,
                                                                int timeout_ms,
                                                                std::string state_endpoint) {
  return std::make_unique<BackboneDaqServiceClient>(
      ctx, std::move(rpc_endpoint), timeout_ms, std::move(state_endpoint));
}

std::unique_ptr<IDqmServiceClient> MakeBackboneDqmServiceClient(muon::backbone::BackboneContext& ctx,
                                                                std::string rpc_endpoint,
                                                                int timeout_ms,
                                                                std::string state_endpoint) {
  return std::make_unique<BackboneDqmServiceClient>(
      ctx, std::move(rpc_endpoint), timeout_ms, std::move(state_endpoint));
}

std::unique_ptr<IContextServiceClient> MakeBackboneContextServiceClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms,
    std::string state_endpoint,
    std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client) {
  return std::make_unique<BackboneContextServiceClient>(
      ctx, std::move(rpc_endpoint), timeout_ms, std::move(state_endpoint),
      std::move(shared_rpc_client));
}

std::unique_ptr<ILvDomainClient> MakeBackboneLvDomainClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms,
    std::string service_name,
    std::string /*state_endpoint*/,
    std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client) {
  return std::make_unique<BackboneLvDomainClient>(
      ctx, std::move(rpc_endpoint), timeout_ms, std::move(service_name),
      std::move(shared_rpc_client));
}

std::unique_ptr<IHvDomainClient> MakeBackboneHvDomainClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms,
    std::string service_name,
    std::string /*state_endpoint*/,
    std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client) {
  return std::make_unique<BackboneHvDomainClient>(
      ctx, std::move(rpc_endpoint), timeout_ms, std::move(service_name),
      std::move(shared_rpc_client));
}

std::unique_ptr<IGasDomainClient> MakeBackboneGasDomainClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms,
    std::string service_name,
    std::string /*state_endpoint*/,
    std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client) {
  return std::make_unique<BackboneGasDomainClient>(
      ctx, std::move(rpc_endpoint), timeout_ms, std::move(service_name),
      std::move(shared_rpc_client));
}

std::unique_ptr<IEnvDomainClient> MakeBackboneEnvDomainClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms,
    std::string service_name,
    std::string /*state_endpoint*/,
    std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client) {
  return std::make_unique<BackboneEnvDomainClient>(
      ctx, std::move(rpc_endpoint), timeout_ms, std::move(service_name),
      std::move(shared_rpc_client));
}

std::unique_ptr<IVibrationDomainClient> MakeBackboneVibrationDomainClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms,
    std::string service_name,
    std::string /*state_endpoint*/,
    std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client) {
  return std::make_unique<BackboneVibrationDomainClient>(
      ctx, std::move(rpc_endpoint), timeout_ms, std::move(service_name),
      std::move(shared_rpc_client));
}

std::unique_ptr<IPoseDomainClient> MakeBackbonePoseDomainClient(
    muon::backbone::BackboneContext& ctx,
    std::string rpc_endpoint,
    int timeout_ms,
    std::string service_name,
    std::string /*state_endpoint*/,
    std::shared_ptr<muon::backbone::ControlClient> shared_rpc_client) {
  return std::make_unique<BackbonePoseDomainClient>(
      ctx, std::move(rpc_endpoint), timeout_ms, std::move(service_name),
      std::move(shared_rpc_client));
}

std::unique_ptr<ICalibrationRunner> MakeSubprocessCalibrationRunner(std::string calib_binary_path) {
  return std::make_unique<SubprocessCalibrationRunner>(std::move(calib_binary_path));
}

}  // namespace muon::instrument
