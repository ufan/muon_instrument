#include "muon/instrument/station_core_host.hh"

#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <map>
#include <mutex>
#include <optional>
#include <sstream>
#include <thread>
#include <utility>
#include <vector>

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/steady_timer.hpp>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <nlohmann/json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

#include "muon/instrument/conditions_bridge.hh"
#include "muon/instrument/extrinsics_synthesizer.hh"

namespace muon::instrument {

namespace {

using Json = nlohmann::json;

std::int64_t NowUtcNs() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

std::int64_t ObservedUtc(const DqmStatusDto&) noexcept { return 0; }
std::int64_t ObservedUtc(const DaqStatusDto&) noexcept { return 0; }
std::int64_t ObservedUtc(const ContextStateDto& d) noexcept { return d.observed_utc_ns; }
std::int64_t ObservedUtc(const LvStatusDto& d) noexcept { return d.observed_utc_ns; }
std::int64_t ObservedUtc(const HvStatusDto& d) noexcept { return d.observed_utc_ns; }
std::int64_t ObservedUtc(const GasStatusDto& d) noexcept { return d.observed_utc_ns; }
std::int64_t ObservedUtc(const EnvStatusDto& d) noexcept { return d.observed_utc_ns; }
std::int64_t ObservedUtc(const VibrationStatusDto& d) noexcept { return d.observed_utc_ns; }
std::int64_t ObservedUtc(const PoseStatusDto& d) noexcept { return d.observed_utc_ns; }

std::uint64_t ObservedMono(const DqmStatusDto&) noexcept { return 0; }
std::uint64_t ObservedMono(const DaqStatusDto&) noexcept { return 0; }
std::uint64_t ObservedMono(const ContextStateDto& d) noexcept { return d.observed_mono_ns; }
std::uint64_t ObservedMono(const LvStatusDto& d) noexcept { return d.observed_mono_ns; }
std::uint64_t ObservedMono(const HvStatusDto& d) noexcept { return d.observed_mono_ns; }
std::uint64_t ObservedMono(const GasStatusDto& d) noexcept { return d.observed_mono_ns; }
std::uint64_t ObservedMono(const EnvStatusDto& d) noexcept { return d.observed_mono_ns; }
std::uint64_t ObservedMono(const VibrationStatusDto& d) noexcept { return d.observed_mono_ns; }
std::uint64_t ObservedMono(const PoseStatusDto& d) noexcept { return d.observed_mono_ns; }

const std::string& EmptyBootId() noexcept {
  static const std::string kEmpty{};
  return kEmpty;
}
const std::string& ObservedBootId(const DqmStatusDto&) noexcept { return EmptyBootId(); }
const std::string& ObservedBootId(const DaqStatusDto&) noexcept { return EmptyBootId(); }
const std::string& ObservedBootId(const ContextStateDto& d) noexcept { return d.observed_boot_id; }
const std::string& ObservedBootId(const LvStatusDto& d) noexcept { return d.observed_boot_id; }
const std::string& ObservedBootId(const HvStatusDto& d) noexcept { return d.observed_boot_id; }
const std::string& ObservedBootId(const GasStatusDto& d) noexcept { return d.observed_boot_id; }
const std::string& ObservedBootId(const EnvStatusDto& d) noexcept { return d.observed_boot_id; }
const std::string& ObservedBootId(const VibrationStatusDto& d) noexcept {
  return d.observed_boot_id;
}
const std::string& ObservedBootId(const PoseStatusDto& d) noexcept { return d.observed_boot_id; }

const std::string& LocalHostBootId() {
  static const std::string kBootId = []() {
    std::ifstream ifs("/proc/sys/kernel/random/boot_id");
    std::string id;
    if (std::getline(ifs, id)) {
      while (!id.empty() && (id.back() == '\n' || id.back() == '\r' || id.back() == ' ')) {
        id.pop_back();
      }
      if (!id.empty()) return id;
    }
    return std::string("local-boot-0");
  }();
  return kBootId;
}

bool EnsureDir(const std::string& dir) {
  if (dir.empty()) return false;
  struct stat st {};
  if (::stat(dir.c_str(), &st) == 0 && S_ISDIR(st.st_mode)) return true;
  std::string current;
  for (std::size_t i = 0; i < dir.size(); ++i) {
    current.push_back(dir[i]);
    if ((dir[i] == '/' && i > 0) || i + 1 == dir.size()) {
      ::mkdir(current.c_str(), 0755);
    }
  }
  return ::stat(dir.c_str(), &st) == 0 && S_ISDIR(st.st_mode);
}

std::string JoinStrings(const std::vector<std::string>& v, const char* sep) {
  std::string out;
  for (const auto& x : v) {
    if (!out.empty()) out += sep;
    out += x;
  }
  return out;
}

muon::instrument_core::DomainLeaseInfo ToCoreLease(std::string dom, const DaqLeaseDto& d) {
  muon::instrument_core::DomainLeaseInfo out{};
  out.ok = d.ok;
  out.domain = std::move(dom);
  out.holder = d.owner;
  out.token = d.lease_id;
  out.active = d.active;
  out.locked_by_other = d.locked_by_other;
  out.ttl_seconds =
      d.remaining_seconds > 0.0 ? static_cast<std::uint32_t>(d.remaining_seconds) : 30U;
  out.message = d.error;
  return out;
}

muon::instrument_core::DomainPortCommandResult ToCoreDomResult(const DomainCommandOutcomeDto& d) {
  muon::instrument_core::DomainPortCommandResult r{};
  r.ok = d.ok;
  r.locked_by_other = d.lease_locked;
  r.status_code = d.status_code;
  r.error_code = d.error_code;
  r.message = d.message;
  r.previous_state = d.previous_state;
  r.state = d.state;
  r.action_summary = d.action_summary;
  r.result_json = d.result_json;
  return r;
}

muon::v1::Health ParseProtoHealth(std::string_view h) noexcept {
  if (h == "ok" || h == "HEALTH_OK") return muon::v1::HEALTH_OK;
  if (h == "degraded" || h == "HEALTH_DEGRADED") return muon::v1::HEALTH_DEGRADED;
  if (h == "fault" || h == "HEALTH_FAULT") return muon::v1::HEALTH_FAULT;
  return muon::v1::HEALTH_UNSPECIFIED;
}

muon::v1::DaqFsmState ParseDaqFsmState(std::string_view s) noexcept {
  if (s == "offline" || s == "disconnected" || s == "DAQ_STATE_OFFLINE") {
    return muon::v1::DAQ_STATE_OFFLINE;
  }
  if (s == "initializing" || s == "DAQ_STATE_INITIALIZING") {
    return muon::v1::DAQ_STATE_INITIALIZING;
  }
  if (s == "idle" || s == "standby" || s == "DAQ_STATE_IDLE") {
    return muon::v1::DAQ_STATE_IDLE;
  }
  if (s == "configuring" || s == "DAQ_STATE_CONFIGURING") {
    return muon::v1::DAQ_STATE_CONFIGURING;
  }
  if (s == "configured" || s == "ready" || s == "DAQ_STATE_CONFIGURED") {
    return muon::v1::DAQ_STATE_CONFIGURED;
  }
  if (s == "starting" || s == "DAQ_STATE_STARTING") {
    return muon::v1::DAQ_STATE_STARTING;
  }
  if (s == "running" || s == "DAQ_STATE_RUNNING") {
    return muon::v1::DAQ_STATE_RUNNING;
  }
  if (s == "stopping" || s == "DAQ_STATE_STOPPING") {
    return muon::v1::DAQ_STATE_STOPPING;
  }
  if (s == "fault" || s == "DAQ_STATE_FAULT") {
    return muon::v1::DAQ_STATE_FAULT;
  }
  return muon::v1::DAQ_STATE_UNSPECIFIED;
}

muon::instrument_core::DomainPortCommandResult ToCoreSafetyResult(const DomainSafetyActionDto& s) {
  muon::instrument_core::DomainPortCommandResult r{};
  r.ok = s.ok;
  r.status_code = s.status_code != 0 ? s.status_code : (s.ok ? 200 : 409);
  r.locked_by_other = (r.status_code == 423);
  r.message = s.error;
  return r;
}

class DaqPortAdapter final : public muon::instrument_core::IDaqPort {
 public:
  explicit DaqPortAdapter(IDaqServiceClient* client) : client_(client) {}

  muon::instrument_core::DaqPortStatus GetStatus() override {
    muon::instrument_core::DaqPortStatus out{};
    if (!client_) return out;
    const auto st = client_->GetStatus();
    out.configured = true;
    out.ok = st.ok;
    out.fresh = st.ok;
    out.error = st.error;
    out.state = st.state;
    out.health = st.health;
    out.link_state = st.link_state;
    out.storage_state = st.storage_state;
    out.valid_frames = st.valid_frames;
    out.dropped_frames = st.dropped_frames;
    out.crc_errors = st.crc_errors;
    out.current_run_id = st.run_id;
    out.current_run_dir = st.run_dir;
    out.current_run_type = st.run_type;
    out.has_lease = st.has_lease;
    out.lease_holder = st.lease_holder;
    out.lease_expires_utc_ns = st.lease_expires_utc_ns;
    out.lease_remaining_seconds = st.lease_remaining_seconds;
    out.maintenance_bypass_active = st.maintenance_bypass_active;
    out.maintenance_bypass_reason = st.maintenance_bypass_reason;
    out.maintenance_bypass_issued_by = st.maintenance_bypass_issued_by;
    out.maintenance_bypass_remaining_seconds = st.maintenance_bypass_remaining_seconds;
    return out;
  }

  muon::instrument_core::DaqPortRunManifest GetCurrentRun() override {
    muon::instrument_core::DaqPortRunManifest out{};
    if (!client_) return out;
    const auto rm = client_->GetCurrentRun();
    out.ok = rm.ok;
    out.error = rm.error;
    out.run_id = rm.run_id;
    out.run_dir = rm.run_dir;
    out.campaign_id = rm.campaign_id;
    out.run_type = rm.run_type;
    out.threshold_epoch_id = rm.threshold_epoch_id;
    return out;
  }

  muon::instrument_core::DomainLeaseInfo AcquireLease(const std::string& holder,
                                                      std::uint32_t ttl_seconds,
                                                      const std::string& existing_token) override {
    if (!client_) return {};
    return ToCoreLease("daq", client_->AcquireLease(holder, static_cast<double>(ttl_seconds),
                                                    existing_token));
  }

  muon::instrument_core::DomainLeaseInfo RenewLease(const std::string& token,
                                                    std::uint32_t ttl_seconds) override {
    if (!client_) return {};
    return ToCoreLease("daq", client_->RenewLease(token, static_cast<double>(ttl_seconds)));
  }

  muon::instrument_core::DomainLeaseInfo ReleaseLease(const std::string& token) override {
    if (!client_) return {};
    return ToCoreLease("daq", client_->ReleaseLease(token));
  }

  muon::instrument_core::DomainLeaseInfo GetLeaseStatus() override {
    if (!client_) return {};
    return ToCoreLease("daq", client_->GetLeaseStatus());
  }

  muon::instrument_core::DomainLeaseInfo ForceReclaimLease(const std::string& holder,
                                                           std::uint32_t ttl_seconds) override {
    if (!client_) return {};
    return ToCoreLease("daq",
                       client_->ForceReclaimLease(holder, static_cast<double>(ttl_seconds)));
  }

  muon::instrument_core::DaqPortCommandResult Connect(const std::string& lease_token) override {
    if (!client_) return {};
    const auto r = client_->Connect(lease_token);
    return {r.ok, r.lease_locked, r.status_code, r.error, r.error, r.previous_state, r.state};
  }

  muon::instrument_core::DaqPortCommandResult Configure(
      const muon::instrument_core::DaqPortConfigureParams& params,
      const std::string& lease_token) override {
    if (!client_) return {};
    DaqConfigureParams p{};
    p.work_mode = params.work_mode;
    p.fired_strips = params.fired_strips;
    p.trigger_layers = params.trigger_layers;
    p.threshold_file = params.threshold_file;
    p.campaign_id = params.campaign_id;
    p.run_type = params.run_type;
    p.trigger_threshold_config_sha256 = params.trigger_threshold_config_sha256;
    p.threshold_epoch_id = params.threshold_epoch_id;
    p.threshold_convention = params.threshold_convention;
    p.chips_per_adm_list = params.chips_per_adm_list;
    p.adm_enable_mask = params.adm_enable_mask;
    p.detector_id = params.detector_id;
    p.site_id = params.site_id;
    p.device_id = params.device_id;
    const auto r = client_->Configure(p, lease_token);
    return {r.ok, r.lease_locked, r.status_code, r.error, r.error, r.previous_state, r.state};
  }

  muon::instrument_core::DaqPortCommandResult Start(const std::string& lease_token) override {
    if (!client_) return {};
    const auto r = client_->Start(lease_token);
    return {r.ok, r.lease_locked, r.status_code, r.error, r.error, r.previous_state, r.state};
  }

  muon::instrument_core::DaqPortCommandResult Stop(const std::string& lease_token) override {
    if (!client_) return {};
    const auto r = client_->Stop(lease_token);
    return {r.ok, r.lease_locked, r.status_code, r.error, r.error, r.previous_state, r.state};
  }

  muon::instrument_core::DaqPortCommandResult Abort(const std::string& lease_token) override {
    if (!client_) return {};
    const auto r = client_->Abort(lease_token);
    return {r.ok, r.lease_locked, r.status_code, r.error, r.error, r.previous_state, r.state};
  }

  muon::instrument_core::DaqPortCommandResult Reset(const std::string& lease_token) override {
    if (!client_) return {};
    const auto r = client_->Reset(lease_token);
    return {r.ok, r.lease_locked, r.status_code, r.error, r.error, r.previous_state, r.state};
  }

  muon::instrument_core::DaqPortCommandResult ExecuteDaqDomainCommand(
      const muon::v1::DomainCommandRequest& req,
      const std::string& lease_token) override {
    if (!client_) return {};
    const auto r = client_->ExecuteDomainCommand(req, lease_token);
    if (r.status_code == 501) {
      return muon::instrument_core::IDaqPort::ExecuteDaqDomainCommand(req, lease_token);
    }
    return {r.ok, r.lease_locked, r.status_code, r.error, r.error, r.previous_state, r.state};
  }

 private:
  IDaqServiceClient* client_;
};

class DqmPortAdapter final : public muon::instrument_core::IDqmPort {
 public:
  explicit DqmPortAdapter(IDqmServiceClient* client) : client_(client) {}

  muon::instrument_core::DqmPortStatus GetStatus() override {
    muon::instrument_core::DqmPortStatus out{};
    if (!client_) return out;
    const auto d = client_->GetStatus();
    out.ok = d.ok;
    out.error = d.error;
    out.health = d.health;
    out.regime_label = (d.regime == AcousticRegime::kExcavating) ? "excavating" : "quiet";
    out.muon_intrinsic_noise_level = d.muon_intrinsic_noise_level;
    out.regime_source = d.regime_source;
    out.frames = d.frames;
    out.valid_frames = d.valid_frames;
    out.triggers = d.triggers;
    out.crc_errors = d.crc_errors;
    out.dropped_chunks = d.dropped_chunks;
    out.trigger_rate_1s_hz = d.trigger_rate_1s_hz;
    out.trigger_rate_10s_hz = d.trigger_rate_10s_hz;
    out.coherent_burst_count = d.coherent_burst_count;
    out.live_qc_usability_status = d.live_qc_usability_status;
    out.hot_strips.reserve(d.hot_strips.size());
    for (const auto& h : d.hot_strips) {
      out.hot_strips.push_back(muon::instrument_core::DqmHotChannel{
          h.adm, h.chip, h.ch, h.layer, h.axis, h.strip, h.occupancy, h.hold_seconds});
    }
    return out;
  }

  bool ReloadConditions(std::string_view reason) override {
    if (!client_) return true;
    return client_->ReloadConditions(reason);
  }

 private:
  IDqmServiceClient* client_;
};

class GenericDomainPortAdapter final : public muon::instrument_core::IDomainPort {
 public:
  GenericDomainPortAdapter(std::string domain,
                           IHvDomainClient* hv,
                           ILvDomainClient* lv,
                           IGasDomainClient* gas,
                           IEnvDomainClient* env,
                           IVibrationDomainClient* vib,
                           IPoseDomainClient* pose,
                           IContextServiceClient* ctx)
      : dom_(std::move(domain)),
        hv_(hv),
        lv_(lv),
        gas_(gas),
        env_(env),
        vib_(vib),
        pose_(pose),
        ctx_(ctx) {}

  std::string domain_id() const override { return dom_; }

  muon::instrument_core::DomainLeaseInfo ManageLease(muon::v1::LeaseAction action,
                                                     const std::string& holder,
                                                     std::uint32_t ttl_seconds,
                                                     const std::string& token,
                                                     const std::string&) override {
    const int act = static_cast<int>(action);
    const double ttl = static_cast<double>(ttl_seconds);
    if (hv_) return ToCoreLease(dom_, hv_->ManageLease(act, holder, ttl, token));
    if (lv_) return ToCoreLease(dom_, lv_->ManageLease(act, holder, ttl, token));
    if (gas_) return ToCoreLease(dom_, gas_->ManageLease(act, holder, ttl, token));
    if (env_) return ToCoreLease(dom_, env_->ManageLease(act, holder, ttl, token));
    if (vib_) return ToCoreLease(dom_, vib_->ManageLease(act, holder, ttl, token));
    if (pose_) return ToCoreLease(dom_, pose_->ManageLease(act, holder, ttl, token));
    if (ctx_) return ToCoreLease(dom_, ctx_->ManageLease(act, holder, ttl, token));
    return {};
  }

  muon::instrument_core::DomainPortCommandResult ExecuteDomainCommand(
      const muon::v1::DomainCommandRequest& req,
      const std::string& lease_token) override {
    const std::string actor = "muon_instrument_core";
    if (hv_) {
      if (req.has_hv_set_channel()) {
        const auto& c = req.hv_set_channel();
        return ToCoreDomResult(hv_->SetChannel(
            c.channel_id(), c.has_enable(), c.enable(), c.has_setpoint_v(), c.setpoint_v(),
            lease_token, c.issued_by().empty() ? actor : c.issued_by()));
      }
      if (req.has_hv_ramp_all_off()) {
        const auto& c = req.hv_ramp_all_off();
        return ToCoreDomResult(hv_->RampAllOff(c.reason(), lease_token,
                                               c.issued_by().empty() ? actor : c.issued_by()));
      }
      if (req.has_hv_clear_trip()) {
        const auto& c = req.hv_clear_trip();
        return ToCoreDomResult(hv_->ClearTrip(c.channel_id(), c.reason(), lease_token,
                                              c.issued_by().empty() ? actor : c.issued_by()));
      }
      if (req.has_generic()) {
        return ToCoreDomResult(hv_->GenericCommand(req.generic().command(),
                                                   req.generic().json_params(), lease_token, actor));
      }
    } else if (lv_) {
      if (req.has_lv_set_rail()) {
        const auto& c = req.lv_set_rail();
        return ToCoreDomResult(lv_->SetRail(c.rail_id(), c.enable(), lease_token,
                                            c.issued_by().empty() ? actor : c.issued_by()));
      }
      if (req.has_lv_all_off()) {
        const auto& c = req.lv_all_off();
        return ToCoreDomResult(lv_->AllOff(c.reason(), lease_token,
                                           c.issued_by().empty() ? actor : c.issued_by()));
      }
      if (req.has_generic()) {
        return ToCoreDomResult(lv_->GenericCommand(req.generic().command(),
                                                   req.generic().json_params(), lease_token, actor));
      }
    } else if (gas_) {
      if (req.has_gas_set_flow()) {
        const auto& c = req.gas_set_flow();
        return ToCoreDomResult(gas_->SetFlow(c.flow_set_sccm(), c.has_purge() && c.purge(),
                                             lease_token,
                                             c.issued_by().empty() ? actor : c.issued_by()));
      }
      if (req.has_gas_stop_flow()) {
        const auto& c = req.gas_stop_flow();
        return ToCoreDomResult(gas_->StopFlow(c.reason(), lease_token,
                                              c.issued_by().empty() ? actor : c.issued_by()));
      }
      if (req.has_gas_command()) {
        const auto& c = req.gas_command();
        std::string mode;
        if (c.has_mode()) {
          switch (c.mode()) {
            case muon::v1::GAS_MODE_CLOSED: mode = "closed"; break;
            case muon::v1::GAS_MODE_CONTINUOUS: mode = "continuous"; break;
            case muon::v1::GAS_MODE_PURGE: mode = "purge"; break;
            case muon::v1::GAS_MODE_AUTO_CYCLE: mode = "auto_cycle"; break;
            default: break;
          }
        }
        return ToCoreDomResult(gas_->GasCommand(
            mode, c.has_flow_set_sccm(), c.flow_set_sccm(), c.has_cycle_on_minutes(),
            c.cycle_on_minutes(), c.has_cycle_off_minutes(), c.cycle_off_minutes(),
            c.has_purge() && c.purge(), lease_token,
            c.issued_by().empty() ? actor : c.issued_by()));
      }
      if (req.has_generic()) {
        return ToCoreDomResult(gas_->GenericCommand(req.generic().command(),
                                                    req.generic().json_params(), lease_token, actor));
      }
    } else if (pose_) {
      if (req.has_pose_tare()) {
        const auto& c = req.pose_tare();
        const bool has_refs = c.has_ref_roll_deg() || c.has_ref_pitch_deg() || c.has_ref_yaw_deg();
        return ToCoreDomResult(pose_->Tare(
            has_refs, c.ref_roll_deg(), c.ref_pitch_deg(), c.ref_yaw_deg(),
            c.has_clear_tare() && c.clear_tare(), lease_token,
            c.issued_by().empty() ? actor : c.issued_by()));
      }
      if (req.has_generic()) {
        return ToCoreDomResult(pose_->GenericCommand(req.generic().command(),
                                                     req.generic().json_params(), lease_token, actor));
      }
    } else if (vib_) {
      if (req.has_vibration_ack_shock()) {
        const auto& c = req.vibration_ack_shock();
        return ToCoreDomResult(vib_->AckShockWithLease(
            c.reason(), lease_token, c.issued_by().empty() ? actor : c.issued_by()));
      }
      if (req.has_generic()) {
        return ToCoreDomResult(vib_->GenericCommand(req.generic().command(),
                                                    req.generic().json_params(), lease_token, actor));
      }
    } else if (env_ && req.has_generic()) {
      return ToCoreDomResult(env_->GenericCommand(req.generic().command(),
                                                  req.generic().json_params(), lease_token, actor));
    }
    return {false, false, 400, "UNSUPPORTED_DOMAIN_COMMAND",
            "Domain command does not match domain '" + dom_ + "'", "", "", ""};
  }

  muon::instrument_core::DomainPortCommandResult SafetyPreempt(
      muon::v1::SafetyPreemptionVerb verb,
      const std::string&,
      const std::string& reason) override {
    const bool abort = (verb == muon::v1::SAFETY_PREEMPTION_ABORT);
    if (hv_) return ToCoreSafetyResult(abort ? hv_->Abort(reason) : hv_->SafeStandby(reason));
    if (lv_) {
      return abort ? ToCoreSafetyResult(lv_->SafeStandby(reason))
                   : muon::instrument_core::DomainPortCommandResult{
                         true, false, 200, "", "", "", "", ""};
    }
    if (gas_) {
      if (abort) return ToCoreSafetyResult(gas_->Abort(reason));
      if (muon::instrument_core::ShouldPreemptGasOnSafeStandby(reason)) {
        return ToCoreSafetyResult(gas_->SafeStandby(reason));
      }
      return {true, false, 200, "", "", "gas_flush_preserved_on_standby", "", ""};
    }
    return {true, false, 200, "", "", "", "", ""};
  }

  muon::instrument_core::DomainPortCommandResult SetBypass(const muon::v1::SetBypassRequest& req,
                                                           const std::string&) override {
    const std::uint32_t ttl = req.enable() ? req.ttl_seconds() : 0U;
    if (hv_) return ToCoreSafetyResult(hv_->SetMaintenanceBypass(ttl, req.reason()));
    if (lv_) return ToCoreSafetyResult(lv_->SetMaintenanceBypass(ttl, req.reason()));
    if (gas_) return ToCoreSafetyResult(gas_->SetMaintenanceBypass(ttl, req.reason()));
    if (pose_) return ToCoreSafetyResult(pose_->SetMaintenanceBypass(ttl, req.reason()));
    return {true, false, 200, "", "", "", "", ""};
  }

 private:
  std::string dom_;
  IHvDomainClient* hv_{nullptr};
  ILvDomainClient* lv_{nullptr};
  IGasDomainClient* gas_{nullptr};
  IEnvDomainClient* env_{nullptr};
  IVibrationDomainClient* vib_{nullptr};
  IPoseDomainClient* pose_{nullptr};
  IContextServiceClient* ctx_{nullptr};
};

class CalibPortAdapter final : public muon::instrument_core::ICalibrationPort {
 public:
  CalibPortAdapter(ICalibrationRunner* r, ConditionsBridge* bridge)
      : runner_(r), bridge_(bridge) {}

  muon::instrument_core::CalibBaselineResult ExtractBaseline(
      const muon::instrument_core::CalibBaselineRequest& req) override {
    muon::instrument_core::CalibBaselineResult out{};
    if (!runner_) return out;
    BaselineExtractRequest r{};
    r.input_path = req.input_path;
    r.out_csv = req.out_csv;
    r.out_meta = req.out_meta;
    r.channel_map_path = req.channel_map_path;
    r.conditions_db_dir = req.conditions_db_dir;
    r.contracts_dir = req.contracts_dir;
    r.regime = (req.regime_label == "excavating" || req.regime_label == "EXCAVATING" ||
                req.regime_label == "dqm_coherent_burst")
                   ? AcousticRegime::kExcavating
                   : AcousticRegime::kQuiet;
    r.campaign_id = req.campaign_id;
    r.source_run_id = req.source_run_id;
    r.snapshot_id = req.snapshot_id;
    r.valid_from_utc_ns = req.valid_from_utc_ns;
    const auto res = runner_->ExtractBaseline(r);
    out.ok = res.ok;
    out.error = res.error;
    out.out_csv = res.out_csv;
    out.out_meta = res.out_meta;
    out.sha256 = res.sha256;
    out.frames_processed = res.frames_processed;
    out.channels_fitted = res.channels_fitted;
    out.median_mean_adc = res.median_mean_adc;
    out.median_sigma_adc = res.median_sigma_adc;
    out.pedestal_iov_published = res.pedestal_iov_published;
    return out;
  }

  muon::instrument_core::CalibThresholdResult BuildThresholds(
      const muon::instrument_core::CalibThresholdRequest& req) override {
    muon::instrument_core::CalibThresholdResult out{};
    if (!runner_) return out;
    BuildThresholdsRequest r{};
    r.pedestal_csv = req.pedestal_csv;
    r.pedestal_meta = req.pedestal_meta;
    r.campaign_config_path = req.campaign_config_path;
    r.out_csv = req.out_csv;
    r.out_meta = req.out_meta;
    r.daq_th_csv = req.daq_th_csv;
    r.channel_map_path = req.channel_map_path;
    r.conditions_db_dir = req.conditions_db_dir;
    r.contracts_dir = req.contracts_dir;
    r.snapshot_id = req.snapshot_id;
    r.hot_mask_overlay.reserve(req.hot_mask_overlay.size());
    for (const auto& h : req.hot_mask_overlay) {
      r.hot_mask_overlay.push_back(ChannelAddress{h.adm, h.chip, h.ch});
    }
    const auto res = runner_->BuildThresholds(r);
    out.ok = res.ok;
    out.error = res.error;
    out.out_csv = res.out_csv;
    out.out_meta = res.out_meta;
    out.daq_th_csv = res.daq_th_csv;
    out.sha256 = res.sha256;
    out.masked_total = res.masked_total;
    out.plane_budget_ok = res.plane_budget_ok;
    return out;
  }

  bool RecordThresholdEpoch(const muon::instrument_core::CalibThresholdEpochState& state,
                            const std::string& run_id,
                            std::string& error_out) override {
    if (!bridge_ || !bridge_->IsOpen()) return true;
    ThresholdEpochRecord rec{};
    rec.campaign_id = state.campaign_id;
    rec.threshold_epoch_id = state.threshold_epoch_id;
    rec.hardware_threshold_policy = state.hardware_threshold_policy;
    rec.active_threshold_file = state.active_threshold_file;
    rec.active_threshold_sha256 = state.active_threshold_sha256;
    rec.lkg_threshold_file = state.lkg_threshold_file;
    rec.lkg_threshold_sha256 = state.lkg_threshold_sha256;
    rec.last_baseline_run_id = state.last_baseline_run_id;
    rec.last_baseline_sha256 = state.last_baseline_sha256;
    rec.has_baseline_stats = state.has_baseline_stats;
    rec.median_mean_adc = state.median_mean_adc;
    rec.median_sigma_adc = state.median_sigma_adc;
    rec.observed_utc_ns = state.observed_utc_ns;
    std::string sha;
    return bridge_->RecordThresholdEpoch(rec, run_id, sha, error_out);
  }

  bool LoadLatestThresholdEpoch(const std::string& campaign_id,
                                muon::instrument_core::CalibThresholdEpochState& out,
                                bool& found_out,
                                std::string& error_out) const override {
    found_out = false;
    if (!bridge_ || !bridge_->IsOpen()) return true;
    std::optional<ThresholdEpochRecord> opt;
    if (!bridge_->LoadLatestThresholdEpoch(campaign_id, opt, error_out)) {
      return false;
    }
    if (!opt.has_value()) return true;
    found_out = true;
    out.campaign_id = opt->campaign_id;
    out.threshold_epoch_id = opt->threshold_epoch_id;
    out.hardware_threshold_policy = opt->hardware_threshold_policy;
    out.active_threshold_file = opt->active_threshold_file;
    out.active_threshold_sha256 = opt->active_threshold_sha256;
    out.lkg_threshold_file = opt->lkg_threshold_file;
    out.lkg_threshold_sha256 = opt->lkg_threshold_sha256;
    out.last_baseline_run_id = opt->last_baseline_run_id;
    out.last_baseline_sha256 = opt->last_baseline_sha256;
    out.has_baseline_stats = opt->has_baseline_stats;
    out.median_mean_adc = opt->median_mean_adc;
    out.median_sigma_adc = opt->median_sigma_adc;
    out.observed_utc_ns = opt->observed_utc_ns;
    return true;
  }

  bool PromoteStagedCandidate(const std::string& subsystem,
                              const std::string& candidate_tag,
                              const std::string& candidate_blob_sha256,
                              const std::string& campaign_id,
                              const std::string& run_id,
                              std::int64_t& promoted_iov_id_out,
                              std::string& promoted_sha256_out,
                              std::uint64_t& geometry_epoch_id_out,
                              std::string& error_out) override {
    if (!bridge_ || !bridge_->IsOpen()) {
      error_out = "ConditionsBridge is not open";
      return false;
    }
    return bridge_->PromoteStagedCandidate(subsystem, candidate_tag, candidate_blob_sha256,
                                           campaign_id, run_id, promoted_iov_id_out,
                                           promoted_sha256_out, geometry_epoch_id_out, error_out);
  }

  bool CommitCanaryPedestalAndThresholdOnline(
      std::uint64_t new_epoch_id,
      const std::string& campaign_id,
      const std::string& run_id,
      const std::string& pedestal_path,
      const std::string& threshold_path,
      const std::string& threshold_policy,
      const muon::instrument_core::CalibThresholdEpochState& state,
      std::string& pedestal_sha256_out,
      std::string& threshold_sha256_out,
      std::string& error_out) override {
    if (!bridge_ || !bridge_->IsOpen()) return true;
    ThresholdEpochRecord rec{};
    rec.campaign_id = state.campaign_id;
    rec.threshold_epoch_id = new_epoch_id;
    rec.hardware_threshold_policy = state.hardware_threshold_policy;
    rec.active_threshold_file = state.active_threshold_file;
    rec.active_threshold_sha256 = state.active_threshold_sha256;
    rec.lkg_threshold_file = state.lkg_threshold_file;
    rec.lkg_threshold_sha256 = state.lkg_threshold_sha256;
    rec.last_baseline_run_id = state.last_baseline_run_id;
    rec.last_baseline_sha256 = state.last_baseline_sha256;
    rec.has_baseline_stats = state.has_baseline_stats;
    rec.median_mean_adc = state.median_mean_adc;
    rec.median_sigma_adc = state.median_sigma_adc;
    rec.observed_utc_ns = state.observed_utc_ns;
    return bridge_->CommitCanaryPedestalAndThresholdOnline(
        new_epoch_id, campaign_id, run_id, pedestal_path, threshold_path, threshold_policy, rec,
        pedestal_sha256_out, threshold_sha256_out, error_out);
  }

  bool RecordCanaryRollbackAudit(std::uint64_t lkg_epoch_id,
                                 const std::string& campaign_id,
                                 const std::string& run_id,
                                 const std::string& lkg_threshold_sha256,
                                 const std::string& reason,
                                 std::string& error_out) override {
    if (!bridge_ || !bridge_->IsOpen()) return true;
    return bridge_->RecordCanaryRollbackAudit(lkg_epoch_id, campaign_id, run_id,
                                              lkg_threshold_sha256, reason, error_out);
  }

  bool ExportRunSnapshotZstd(const std::string& dest_zst_path,
                             const std::string& run_id,
                             std::string& error_out) override {
    if (!bridge_ || !bridge_->IsOpen()) return true;
    return bridge_->ExportRunSnapshotZstd(dest_zst_path, run_id, error_out);
  }

 private:
  ICalibrationRunner* runner_;
  ConditionsBridge* bridge_;
};

SafetySupervisorState MapProtoSafety(muon::v1::SafetyState s) noexcept {
  switch (s) {
    case muon::v1::SAFETY_STATE_DEGRADED:
      return SafetySupervisorState::kDegraded;
    case muon::v1::SAFETY_STATE_INTERLOCKED:
      return SafetySupervisorState::kInterlocked;
    case muon::v1::SAFETY_STATE_SAFE_SHUTDOWN:
      return SafetySupervisorState::kSafeShutdown;
    default:
      return SafetySupervisorState::kNormal;
  }
}

CampaignLifecycleState MapProtoLifecycle(const muon::v1::InstrumentStatus& st) noexcept {
  switch (st.lifecycle()) {
    case muon::v1::LIFECYCLE_STATE_FAULT:
      return CampaignLifecycleState::kSafeFault;
    case muon::v1::LIFECYCLE_STATE_PREPARING:
      return CampaignLifecycleState::kBootstrap;
    case muon::v1::LIFECYCLE_STATE_CALIBRATING:
      return CampaignLifecycleState::kCalibrating;
    case muon::v1::LIFECYCLE_STATE_VERIFYING:
      return CampaignLifecycleState::kCanaryVerify;
    case muon::v1::LIFECYCLE_STATE_ROLLING_BACK:
      return CampaignLifecycleState::kRollbackPending;
    case muon::v1::LIFECYCLE_STATE_ACQUIRING:
      return CampaignLifecycleState::kRunningPhysics;
    case muon::v1::LIFECYCLE_STATE_PAUSED: {
      for (int i = 0; i < st.pause_reasons_size(); ++i) {
        const auto pr = st.pause_reasons(i);
        if (pr == muon::v1::PAUSE_REASON_EMI_RUNAWAY) {
          return CampaignLifecycleState::kEmiBackoff;
        }
        if (pr == muon::v1::PAUSE_REASON_MOTION) {
          return CampaignLifecycleState::kPausedMoving;
        }
        if (pr == muon::v1::PAUSE_REASON_MICROPHONICS) {
          return CampaignLifecycleState::kPausedExcavating;
        }
      }
      return CampaignLifecycleState::kManualHold;
    }
    case muon::v1::LIFECYCLE_STATE_IDLE:
    default:
      if (st.authority().kind() != muon::v1::AUTHORITY_KIND_AUTONOMOUS &&
          st.authority().kind() != muon::v1::AUTHORITY_KIND_UNSPECIFIED) {
        return CampaignLifecycleState::kManualHold;
      }
      return CampaignLifecycleState::kIdle;
  }
}

ContextNoiseLevel MapProtoNoise(muon::v1::NoiseLevel n) noexcept {
  switch (n) {
    case muon::v1::NOISE_LEVEL_ELEVATED_COHERENT:
      return ContextNoiseLevel::kElevatedCoherent;
    case muon::v1::NOISE_LEVEL_EXTREME:
      return ContextNoiseLevel::kExtreme;
    default:
      return ContextNoiseLevel::kQuiet;
  }
}

ContextMotionState MapProtoMotion(muon::v1::MotionState m) noexcept {
  return (m == muon::v1::MOTION_STATE_MOVING) ? ContextMotionState::kMoving
                                              : ContextMotionState::kStationary;
}

struct PollSlotBase {
  virtual ~PollSlotBase() = default;
  std::string name{};
  bool required{false};
  double stale_warn_s{10.0};
  double stale_interlock_s{30.0};
  std::chrono::steady_clock::time_point created_mono{std::chrono::steady_clock::now()};
  std::atomic<bool> in_flight{false};
  std::function<void()> post_poll{};

  bool ever_ok{false};
  bool last_ok{false};
  std::chrono::steady_clock::time_point last_ok_mono{};
  std::chrono::steady_clock::time_point last_advance_mono{};
  std::int64_t last_observed_utc_ns{0};
  std::uint64_t last_observed_mono_ns{0};
  std::string last_observed_boot_id{};
  std::uint32_t consecutive_failures{0};

  virtual std::function<void(bool replay_frozen)> PollOnce() = 0;
  virtual void ExportInto(StationSnapshot& snap,
                          std::chrono::steady_clock::time_point now_mono,
                          std::int64_t now_utc_ns,
                          const StationSafetyConfig& safety,
                          bool replay_frozen) const = 0;
};

template <typename Dto>
struct TypedPollSlot final : PollSlotBase {
  std::function<Dto()> fetch{};
  DomainView<Dto> StationSnapshot::*field{nullptr};
  std::map<std::string, DomainView<Dto>> StationSnapshot::*map_field{nullptr};
  Dto last_good{};
  Dto last_dto{};

  std::function<void(bool replay_frozen)> PollOnce() override {
    Dto dto = fetch();
    const auto now = std::chrono::steady_clock::now();
    return [this, dto = std::move(dto), now](bool replay_frozen) mutable {
      last_dto = dto;
      if (dto.ok) {
        const std::int64_t obs_utc = ObservedUtc(dto);
        const std::uint64_t obs_mono = ObservedMono(dto);
        const std::string obs_boot = ObservedBootId(dto);
        const bool mono_advanced = (obs_mono > 0U && obs_mono != last_observed_mono_ns);
        const bool utc_advanced = (obs_mono == 0U && (obs_utc != last_observed_utc_ns || obs_utc == 0));
        if (!ever_ok || replay_frozen || mono_advanced || utc_advanced) {
          last_advance_mono = now;
        }
        last_observed_utc_ns = obs_utc;
        last_observed_mono_ns = obs_mono;
        last_observed_boot_id = obs_boot;
        ever_ok = true;
        last_ok = true;
        last_ok_mono = now;
        consecutive_failures = 0;
        last_good = std::move(dto);
      } else {
        last_ok = false;
        ++consecutive_failures;
      }
    };
  }

  void ExportInto(StationSnapshot& snap,
                  std::chrono::steady_clock::time_point now_mono,
                  std::int64_t now_utc_ns,
                  const StationSafetyConfig& safety,
                  bool replay_frozen) const override {
    DomainView<Dto>& v = (map_field != nullptr) ? (snap.*map_field)[name] : (snap.*field);
    v.configured = true;
    v.required = required;
    v.reachable = last_ok;
    v.consecutive_failures = consecutive_failures;
    v.value = ever_ok ? last_good : last_dto;
    v.stale_warn_s = stale_warn_s;
    v.stale_interlock_s = stale_interlock_s;
    const double rpc_age_s =
        ever_ok ? std::chrono::duration<double>(now_mono - last_ok_mono).count()
                : std::chrono::duration<double>(now_mono - created_mono).count();
    v.age_s = ever_ok ? rpc_age_s : 1e9;

    if (!ever_ok) {
      v.fresh = false;
      v.sample_age_s = rpc_age_s;
      v.stale_reason = "rpc_unreachable";
      v.stale_warn_only = (rpc_age_s <= stale_interlock_s);
      return;
    }
    if (rpc_age_s > stale_warn_s) {
      v.fresh = false;
      v.sample_age_s = rpc_age_s;
      v.stale_reason = "rpc_unreachable";
      v.stale_warn_only = (rpc_age_s <= stale_interlock_s);
      return;
    }

    const bool has_mono = (last_observed_mono_ns > 0U);
    const bool same_boot =
        has_mono && (last_observed_boot_id.empty() || last_observed_boot_id == LocalHostBootId());
    if (same_boot) {
      const std::uint64_t now_mono_ns = static_cast<std::uint64_t>(
          std::chrono::duration_cast<std::chrono::nanoseconds>(now_mono.time_since_epoch())
              .count());
      const double hw_sample_age_s =
          (now_mono_ns >= last_observed_mono_ns)
              ? static_cast<double>(now_mono_ns - last_observed_mono_ns) * 1e-9
              : 0.0;
      v.sample_age_s = hw_sample_age_s;
      if (!replay_frozen && hw_sample_age_s > stale_warn_s) {
        v.fresh = false;
        v.stale_reason =
            "hardware_sample_stale_" + std::to_string(static_cast<int>(hw_sample_age_s)) + "s";
        v.stale_warn_only = (hw_sample_age_s <= stale_interlock_s);
        return;
      }
      // Same-boot CLOCK_MONOTONIC sample age is immune to local host NTP wall-clock jumps.
      v.fresh = true;
      v.stale_warn_only = false;
      v.stale_reason.clear();
      return;
    }

    if (last_observed_utc_ns > 0 || has_mono) {
      const double since_advance =
          std::chrono::duration<double>(now_mono - last_advance_mono).count();
      v.sample_age_s = since_advance;
      if (!replay_frozen && since_advance > stale_warn_s) {
        v.fresh = false;
        v.stale_reason =
            "hardware_sample_stale_" + std::to_string(static_cast<int>(since_advance)) + "s";
        v.stale_warn_only = (since_advance <= stale_interlock_s);
        return;
      }
      if (safety.time_source == StationTimeSource::kLive && last_observed_utc_ns > 0) {
        const double wall_delta_s =
            std::fabs(static_cast<double>(now_utc_ns - last_observed_utc_ns)) * 1e-9;
        if (wall_delta_s > stale_warn_s + safety.max_clock_skew_s) {
          v.fresh = false;
          v.stale_reason = "clock_skew_exceeded";
          v.stale_warn_only = (wall_delta_s <= stale_interlock_s + safety.max_clock_skew_s);
          return;
        }
      }
    } else {
      v.sample_age_s = rpc_age_s;
    }
    v.fresh = true;
    v.stale_warn_only = false;
    v.stale_reason.clear();
  }
};

void ResolveSlotThresholds(const DomainEndpointSlot& cfg,
                           const StationSafetyConfig& safety,
                           double& warn_out,
                           double& interlock_out) noexcept {
  warn_out = (cfg.stale_warn_s > 0.0)
                 ? cfg.stale_warn_s
                 : (cfg.max_age_s > 0.0 ? cfg.max_age_s : safety.effective_stale_warn_s());
  const double raw_interlock =
      (cfg.stale_interlock_s > 0.0)
          ? cfg.stale_interlock_s
          : (cfg.max_age_s > 0.0 ? cfg.max_age_s : safety.effective_stale_interlock_s());
  interlock_out = std::max(warn_out, raw_interlock);
}

template <typename Dto>
std::unique_ptr<PollSlotBase> MakePollSlot(const std::string& name,
                                           const DomainEndpointSlot& cfg,
                                           const StationSafetyConfig& safety,
                                           std::function<Dto()> fetch,
                                           DomainView<Dto> StationSnapshot::*field) {
  auto s = std::make_unique<TypedPollSlot<Dto>>();
  s->name = name;
  s->required = (cfg.presence == DomainPresence::kRequired);
  ResolveSlotThresholds(cfg, safety, s->stale_warn_s, s->stale_interlock_s);
  s->fetch = std::move(fetch);
  s->field = field;
  return s;
}

template <typename Dto>
std::unique_ptr<PollSlotBase> MakeMapPollSlot(
    const std::string& name,
    const DomainEndpointSlot& cfg,
    const StationSafetyConfig& safety,
    std::function<Dto()> fetch,
    std::map<std::string, DomainView<Dto>> StationSnapshot::*map_field) {
  auto s = std::make_unique<TypedPollSlot<Dto>>();
  s->name = name;
  s->required = (cfg.presence == DomainPresence::kRequired);
  ResolveSlotThresholds(cfg, safety, s->stale_warn_s, s->stale_interlock_s);
  s->fetch = std::move(fetch);
  s->map_field = map_field;
  return s;
}

}  // namespace

struct StationCoreHost::Impl {
  StationCoreHostOptions options_;
  CampaignConfig config_;

  std::unique_ptr<IDaqServiceClient> daq_client_;
  std::unique_ptr<IDqmServiceClient> dqm_client_;
  std::unique_ptr<ICalibrationRunner> calib_runner_;
  StationDomainClients domains_;
  std::atomic<IInstrumentServer*> server_{nullptr};

  ConditionsBridge conditions_bridge_;
  ExtrinsicsSynthesizer extrinsics_synth_;

  std::atomic<bool> shutting_down_{false};
  std::atomic<std::uint64_t> geometry_epoch_id_{1U};
  std::atomic<std::uint64_t> event_seq_{0U};

  // Bounded 2-worker poll/observation pool (replaces N+2 StationPoller + StationHost::io_thread).
  std::vector<std::unique_ptr<PollSlotBase>> slots_;
  mutable std::mutex poll_mu_;
  std::uint64_t poll_cycle_{0};
  std::uint64_t backfill_cursor_{0};
  std::vector<ContextBackfillBatchDto> backfill_queue_;
  std::atomic<bool> observe_in_flight_{false};
  std::mutex observe_serial_mu_;
  std::unique_ptr<asio::io_context> poll_io_;
  std::unique_ptr<asio::executor_work_guard<asio::io_context::executor_type>> poll_guard_;
  std::unique_ptr<asio::steady_timer> poll_timer_;
  std::vector<std::thread> poll_workers_;

  mutable std::mutex world_mu_;
  DomainSummarySnapshot world_domains_{};
  bool prev_vib_shock_detected_{false};
  bool prev_pose_tilt_shifted_{false};
  bool prev_dqm_recalib_needed_{false};
  bool alignment_recalib_needed_{false};
  std::string alignment_recalib_reason_{};
  ContextNoiseLevel last_noise_level_{ContextNoiseLevel::kQuiet};
  ContextMotionState last_motion_state_{ContextMotionState::kStationary};
  std::string regime_label_{"quiet"};
  std::string context_origin_tier_{"muon_intrinsic"};
  bool context_disagreement_{false};
  std::string degraded_detail_{};
  double latest_rate_1s_hz_{0.0};
  double latest_rate_10s_hz_{0.0};

  mutable std::mutex host_auth_mu_;
  std::string host_authority_token_{};

  mutable std::mutex bridge_mu_;
  std::string bridge_run_id_{};
  AttitudeInput latest_attitude_{};
  std::optional<RingPositionInput> latest_ring_pos_{};
  std::uint64_t bridge_write_errors_{0};

  struct Sync2Job {
    std::uint64_t job_id{0};
    std::string staged_bundle_path{};
    bool owns_staged_file{false};
    std::vector<std::uint8_t> inline_zstd_bytes{};
    std::string expected_sha256{};
    int upgrade_mode{0};
    std::string issued_by{};
    std::string authority_token{};
    std::shared_ptr<std::promise<ControlActionResult>> completion{};
  };

  struct ProbationState {
    std::string state{"IDLE"};
    std::uint64_t probation_epoch_id{0};
    std::uint64_t lkg_epoch_id{0};
    std::int64_t started_utc_ns{0};
    double required_duration_s{300.0};
    std::uint32_t required_tracks{200U};
    std::uint64_t tracks_at_start{0};
    std::uint64_t tracks_seen{0};
    double baseline_rate_hz{0.0};
    std::uint32_t consecutive_zero_rate_polls{0};
    std::uint32_t consecutive_dqm_missing_polls{0};
    bool pending_u2_upgrade{false};
    std::string u2_pending_bundle_path{};
    std::string u2_pending_reason{};
    std::string last_revert_reason{};
  };

  mutable std::mutex probation_mu_;
  ProbationState probation_{};
  std::mutex sync2_mu_;
  std::condition_variable sync2_cv_;
  std::deque<Sync2Job> sync2_queue_;
  std::atomic<std::uint64_t> sync2_job_seq_{1U};
  bool sync2_stop_{false};
  bool sync2_worker_started_{false};
  std::thread sync2_worker_;

  std::unique_ptr<muon::instrument_core::InstrumentCore> core_;

  Impl(StationCoreHostOptions options,
       CampaignConfig config,
       std::unique_ptr<IDaqServiceClient> daq_client,
       std::unique_ptr<IDqmServiceClient> dqm_client,
       std::unique_ptr<ICalibrationRunner> calib_runner,
       IInstrumentServer* server,
       StationDomainClients domain_clients)
      : options_(std::move(options)),
        config_(std::move(config)),
        daq_client_(std::move(daq_client)),
        dqm_client_(std::move(dqm_client)),
        calib_runner_(std::move(calib_runner)),
        domains_(std::move(domain_clients)),
        server_(server),
        extrinsics_synth_(options_.topology.site) {
    EnsureDir(options_.work_dir);
    if (!options_.conditions_db_dir.empty()) {
      const auto resolved_cond = ResolveConditionsStoreDirAndDbFile(options_.conditions_db_dir);
      std::vector<std::string> stage_roots;
      if (!resolved_cond.store_dir.empty()) {
        stage_roots.push_back(resolved_cond.store_dir);
      }
      if (!options_.work_dir.empty()) stage_roots.push_back(options_.work_dir);
      if (!options_.bundle_stage_dir.empty()) stage_roots.push_back(options_.bundle_stage_dir);
      if (const char* env_b = std::getenv("MUON_BUNDLE_STAGE_DIR");
          env_b != nullptr && env_b[0] != '\0') {
        stage_roots.emplace_back(env_b);
      }
      if (const char* env_s = std::getenv("MUON_SCRATCH_DIR");
          env_s != nullptr && env_s[0] != '\0') {
        stage_roots.emplace_back(env_s);
      }
      conditions_bridge_.SetAllowedStageRoots(std::move(stage_roots));
      std::string cb_err;
      if (conditions_bridge_.Open(options_.conditions_db_dir, options_.topology.machine_id,
                                  cb_err)) {
        std::uint64_t restored_geom_epoch = 1U;
        std::string load_err;
        if (conditions_bridge_.LoadLatestDetectorAlignmentEpoch(restored_geom_epoch, load_err)) {
          geometry_epoch_id_.store(std::max<std::uint64_t>(1U, restored_geom_epoch),
                                   std::memory_order_release);
        }
      }
    }
    {
      std::lock_guard<std::mutex> plk(probation_mu_);
      probation_.required_duration_s = options_.probation_duration_s;
      probation_.required_tracks = options_.probation_tracks_required;
      LoadProbationStateLocked();
    }

    InitPollSlots();

    muon::instrument_core::InstrumentCoreOptions copts{};
    copts.identity.instance_id = options_.instance_id;
    copts.identity.station_id = options_.topology.machine_id;
    copts.identity.campaign_id = options_.campaign_id;
    copts.work_dir = options_.work_dir;
    copts.journal_db_path = options_.journal_db_path;
    copts.daq_output_dir = options_.daq_output_dir;
    copts.channel_map_path = options_.channel_map_path;
    copts.conditions_db_dir = options_.conditions_db_dir;
    copts.contracts_dir = options_.contracts_dir;
    copts.campaign_config_resolved_json = SerializeCampaignConfigToJson(config_);
    copts.active_deployment_profile = options_.deployment_profile.empty()
                                          ? std::string{"field_tbm"}
                                          : options_.deployment_profile;
    copts.default_recipe_id = options_.active_recipe.empty()
                                  ? std::string{"continuous_campaign"}
                                  : options_.active_recipe;
    copts.require_lease_for_domains = options_.require_lease_for_domains;
    copts.startup_baseline_override = true;
    copts.startup_baseline_value = options_.has_startup_baseline_override
                                       ? options_.startup_baseline_override
                                       : config_.baseline_schedule.startup_baseline;
    copts.adopt_if_running_override = options_.adopt_if_running;
    copts.adopt_if_running_value = options_.adopt_if_running;
    copts.domain_lease_ttl_seconds = config_.control_lease.lease_ttl_seconds;
    copts.poll_interval_ms = options_.poll_interval_ms;
    copts.baseline_duration_s = config_.baseline_schedule.duration_seconds;
    copts.baseline_interval_seconds = config_.baseline_schedule.interval_seconds;
    copts.baseline_cooldown_seconds = config_.baseline_schedule.cooldown_seconds;
    copts.baseline_max_deferral_seconds = config_.baseline_schedule.max_deferral_seconds;
    copts.baseline_poll_step_ms = options_.baseline_poll_step_ms;
    copts.canary_duration_s = config_.rate_bands.canary_duration_seconds;
    copts.canary_poll_step_ms = options_.canary_poll_step_ms;
    copts.canary_min_rate_hz = config_.rate_bands.abs_min_hz;
    copts.canary_max_rate_hz = config_.rate_bands.abs_max_hz;
    copts.rate_runaway_hz = config_.rate_bands.runaway_hz;
    copts.rate_runaway_hold_seconds = config_.rate_bands.runaway_hold_seconds;
    copts.trigger_fired_strips = config_.trigger.fired_strips;
    copts.trigger_layers = config_.trigger.trigger_layers;
    copts.device_id = options_.topology.machine_id;
    copts.drift_deadband_mean_adc = config_.thresholds.drift_deadband_mean_adc;
    copts.drift_deadband_sigma_ratio = config_.thresholds.drift_deadband_sigma_ratio;
    copts.hardware_threshold_policy = ToString(config_.hardware_threshold_policy);
    copts.rethreshold_policy = ToString(config_.rethreshold_policy);
    copts.hot_strip_policy = ToString(config_.hot_strip_policy);
    copts.motion_policy = ToString(config_.motion_policy);
    copts.microphonics_policy = ToString(config_.microphonics.policy);
    copts.fast_feedback_window_seconds = config_.feedback_control.fast_window_seconds;
    copts.feedback_slow_ewma_alpha = config_.feedback_control.slow_ewma_alpha;
    copts.feedback_cusum_slack_k = config_.feedback_control.cusum_slack_k;
    copts.feedback_cusum_threshold_h = config_.feedback_control.cusum_threshold_h;
    copts.feedback_hysteresis_clear_ratio = config_.feedback_control.hysteresis_clear_ratio;
    copts.feedback_settling_blank_seconds = config_.feedback_control.settling_blank_seconds;

    muon::instrument_core::InstrumentCorePorts cports{};
    if (daq_client_) cports.daq = std::make_shared<DaqPortAdapter>(daq_client_.get());
    if (dqm_client_) cports.dqm = std::make_shared<DqmPortAdapter>(dqm_client_.get());
    if (domains_.hv) {
      cports.hv = std::make_shared<GenericDomainPortAdapter>(
          "hv", domains_.hv.get(), nullptr, nullptr, nullptr, nullptr, nullptr, nullptr);
    }
    if (domains_.lv) {
      cports.lv = std::make_shared<GenericDomainPortAdapter>(
          "lv", nullptr, domains_.lv.get(), nullptr, nullptr, nullptr, nullptr, nullptr);
    }
    if (domains_.gas) {
      cports.gas = std::make_shared<GenericDomainPortAdapter>(
          "gas", nullptr, nullptr, domains_.gas.get(), nullptr, nullptr, nullptr, nullptr);
    }
    if (domains_.env_internal) {
      cports.env_internal = std::make_shared<GenericDomainPortAdapter>(
          "env/internal", nullptr, nullptr, nullptr, domains_.env_internal.get(), nullptr, nullptr,
          nullptr);
    }
    if (domains_.env_external) {
      cports.env_external = std::make_shared<GenericDomainPortAdapter>(
          "env/external", nullptr, nullptr, nullptr, domains_.env_external.get(), nullptr, nullptr,
          nullptr);
    }
    if (domains_.vibration_internal) {
      cports.vibration_internal = std::make_shared<GenericDomainPortAdapter>(
          "vibration/internal", nullptr, nullptr, nullptr, nullptr,
          domains_.vibration_internal.get(), nullptr, nullptr);
    }
    if (domains_.vibration_external) {
      cports.vibration_external = std::make_shared<GenericDomainPortAdapter>(
          "vibration/external", nullptr, nullptr, nullptr, nullptr,
          domains_.vibration_external.get(), nullptr, nullptr);
    }
    if (domains_.pose) {
      cports.pose = std::make_shared<GenericDomainPortAdapter>(
          "pose", nullptr, nullptr, nullptr, nullptr, nullptr, domains_.pose.get(), nullptr);
    }
    for (const auto& [k, cli] : domains_.extra_hv) {
      if (cli) {
        cports.extra_domains[k] = std::make_shared<GenericDomainPortAdapter>(
            k, cli.get(), nullptr, nullptr, nullptr, nullptr, nullptr, nullptr);
      }
    }
    for (const auto& [k, cli] : domains_.extra_lv) {
      if (cli) {
        cports.extra_domains[k] = std::make_shared<GenericDomainPortAdapter>(
            k, nullptr, cli.get(), nullptr, nullptr, nullptr, nullptr, nullptr);
      }
    }
    for (const auto& [k, cli] : domains_.extra_gas) {
      if (cli) {
        cports.extra_domains[k] = std::make_shared<GenericDomainPortAdapter>(
            k, nullptr, nullptr, cli.get(), nullptr, nullptr, nullptr, nullptr);
      }
    }
    for (const auto& [k, cli] : domains_.extra_env) {
      if (cli) {
        cports.extra_domains[k] = std::make_shared<GenericDomainPortAdapter>(
            k, nullptr, nullptr, nullptr, cli.get(), nullptr, nullptr, nullptr);
      }
    }
    for (const auto& [k, cli] : domains_.extra_vibration) {
      if (cli) {
        cports.extra_domains[k] = std::make_shared<GenericDomainPortAdapter>(
            k, nullptr, nullptr, nullptr, nullptr, cli.get(), nullptr, nullptr);
      }
    }
    for (const auto& [k, cli] : domains_.extra_pose) {
      if (cli) {
        cports.extra_domains[k] = std::make_shared<GenericDomainPortAdapter>(
            k, nullptr, nullptr, nullptr, nullptr, nullptr, cli.get(), nullptr);
      }
    }
    if (domains_.context) {
      cports.regime = std::make_shared<GenericDomainPortAdapter>(
          "regime", nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, domains_.context.get());
    }
    if (calib_runner_ || conditions_bridge_.IsOpen()) {
      cports.calib = std::make_shared<CalibPortAdapter>(calib_runner_.get(), &conditions_bridge_);
    }
    cports.external_components_provider = options_.external_components_provider;
    cports.domain_capabilities_provider = options_.domain_capabilities_provider;

    core_ = std::make_unique<muon::instrument_core::InstrumentCore>(std::move(copts),
                                                                     std::move(cports));
    core_->SetLegacyEventObserver([this](const muon::instrument_core::CoreEventNotification& n) {
      if (!shutting_down_.load(std::memory_order_acquire)) {
        EmitEvent(n.legacy_event_type, n.severity, n.message, n.data_json);
      }
    });
    core_->SetStatusObserver([this](const muon::v1::InstrumentStatus&) {
      if (!shutting_down_.load(std::memory_order_acquire)) {
        PublishServerState();
      }
    });
    core_->SetAuthorityExpiryObserver([this]() {
      {
        std::lock_guard<std::mutex> lk(host_auth_mu_);
        host_authority_token_.clear();
      }
      if (!shutting_down_.load(std::memory_order_acquire)) {
        PublishServerState();
      }
    });

    std::string jerr;
    (void)core_->Start(jerr);
    const std::uint64_t geom_ep = geometry_epoch_id_.load(std::memory_order_acquire);
    if (geom_ep > 1U) {
      core_->SetGeometryEpoch(geom_ep);
    }
    if (auto* srv = server_.load(std::memory_order_acquire)) {
      srv->AttachCore(core_.get());
      srv->PublishCurrentState();
    }

    if (!slots_.empty()) {
      StartPollPool();
    }
  }

  void InitPollSlots() {
    const auto& topology = options_.topology;
    const auto& safety = topology.safety;
    if (dqm_client_) {
      slots_.push_back(MakePollSlot<DqmStatusDto>(
          "dqm", topology.dqm, safety, [c = dqm_client_.get()]() { return c->GetStatus(); },
          &StationSnapshot::dqm));
    }
    if (daq_client_) {
      DomainEndpointSlot daq_cfg = topology.daq;
      daq_cfg.presence = DomainPresence::kOptional;
      slots_.push_back(MakePollSlot<DaqStatusDto>(
          "daq", daq_cfg, safety, [c = daq_client_.get()]() { return c->GetStatus(); },
          &StationSnapshot::daq));
    }
    if (domains_.context) {
      auto s = MakePollSlot<ContextStateDto>(
          "regimed", topology.regimed, safety,
          [c = domains_.context.get()]() { return c->GetContextState(); },
          &StationSnapshot::context);
      s->post_poll = [this]() {
        std::uint64_t cursor = 0;
        {
          std::lock_guard<std::mutex> lk(poll_mu_);
          cursor = backfill_cursor_;
        }
        auto bf = domains_.context->PollBackfill(cursor);
        if (bf.ok && bf.next_cursor > cursor) {
          std::lock_guard<std::mutex> lk(poll_mu_);
          backfill_cursor_ = bf.next_cursor;
          backfill_queue_.push_back(std::move(bf));
        }
      };
      slots_.push_back(std::move(s));
    }
    if (domains_.lv) {
      slots_.push_back(MakePollSlot<LvStatusDto>(
          "lv", topology.lv, safety, [c = domains_.lv.get()]() { return c->GetStatus(); },
          &StationSnapshot::lv));
    }
    if (domains_.hv) {
      slots_.push_back(MakePollSlot<HvStatusDto>(
          "hv", topology.hv, safety, [c = domains_.hv.get()]() { return c->GetStatus(); },
          &StationSnapshot::hv));
    }
    if (domains_.gas) {
      slots_.push_back(MakePollSlot<GasStatusDto>(
          "gas", topology.gas, safety, [c = domains_.gas.get()]() { return c->GetStatus(); },
          &StationSnapshot::gas));
    }
    if (domains_.env_internal) {
      slots_.push_back(MakePollSlot<EnvStatusDto>(
          "env/internal", topology.env_internal, safety,
          [c = domains_.env_internal.get()]() { return c->GetStatus(); },
          &StationSnapshot::env_internal));
    }
    if (domains_.env_external) {
      slots_.push_back(MakePollSlot<EnvStatusDto>(
          "env/external", topology.env_external, safety,
          [c = domains_.env_external.get()]() { return c->GetStatus(); },
          &StationSnapshot::env_external));
    }
    if (domains_.vibration_internal) {
      slots_.push_back(MakePollSlot<VibrationStatusDto>(
          "vibration/internal", topology.vibration_internal, safety,
          [c = domains_.vibration_internal.get()]() { return c->GetStatus(); },
          &StationSnapshot::vibration_internal));
    }
    if (domains_.vibration_external) {
      slots_.push_back(MakePollSlot<VibrationStatusDto>(
          "vibration/external", topology.vibration_external, safety,
          [c = domains_.vibration_external.get()]() { return c->GetStatus(); },
          &StationSnapshot::vibration_external));
    }
    if (domains_.pose) {
      slots_.push_back(MakePollSlot<PoseStatusDto>(
          "pose", topology.pose, safety, [c = domains_.pose.get()]() { return c->GetStatus(); },
          &StationSnapshot::pose));
    }
    auto slot_cfg_for = [&topology](const std::string& key) {
      if (const auto* sc = topology.FindSlot(key)) {
        return *sc;
      }
      DomainEndpointSlot def{};
      def.presence = DomainPresence::kOptional;
      return def;
    };
    for (const auto& [k, cli] : domains_.extra_lv) {
      if (cli) {
        slots_.push_back(MakeMapPollSlot<LvStatusDto>(
            k, slot_cfg_for(k), safety, [c = cli.get()]() { return c->GetStatus(); },
            &StationSnapshot::extra_lv));
      }
    }
    for (const auto& [k, cli] : domains_.extra_hv) {
      if (cli) {
        slots_.push_back(MakeMapPollSlot<HvStatusDto>(
            k, slot_cfg_for(k), safety, [c = cli.get()]() { return c->GetStatus(); },
            &StationSnapshot::extra_hv));
      }
    }
    for (const auto& [k, cli] : domains_.extra_gas) {
      if (cli) {
        slots_.push_back(MakeMapPollSlot<GasStatusDto>(
            k, slot_cfg_for(k), safety, [c = cli.get()]() { return c->GetStatus(); },
            &StationSnapshot::extra_gas));
      }
    }
    for (const auto& [k, cli] : domains_.extra_env) {
      if (cli) {
        slots_.push_back(MakeMapPollSlot<EnvStatusDto>(
            k, slot_cfg_for(k), safety, [c = cli.get()]() { return c->GetStatus(); },
            &StationSnapshot::extra_env));
      }
    }
    for (const auto& [k, cli] : domains_.extra_vibration) {
      if (cli) {
        slots_.push_back(MakeMapPollSlot<VibrationStatusDto>(
            k, slot_cfg_for(k), safety, [c = cli.get()]() { return c->GetStatus(); },
            &StationSnapshot::extra_vibration));
      }
    }
    for (const auto& [k, cli] : domains_.extra_pose) {
      if (cli) {
        slots_.push_back(MakeMapPollSlot<PoseStatusDto>(
            k, slot_cfg_for(k), safety, [c = cli.get()]() { return c->GetStatus(); },
            &StationSnapshot::extra_pose));
      }
    }
  }

  bool IsReplayClockFrozen() const {
    return options_.topology.safety.time_source == StationTimeSource::kReplay &&
           options_.replay_clock_frozen_fn && options_.replay_clock_frozen_fn();
  }

  StationSnapshot CaptureStationSnapshot(bool bump_cycle) {
    StationSnapshot snap{};
    snap.taken_mono = std::chrono::steady_clock::now();
    snap.taken_utc_ns = NowUtcNs();
    const bool replay_frozen = IsReplayClockFrozen();
    std::lock_guard<std::mutex> lk(poll_mu_);
    if (bump_cycle) {
      ++poll_cycle_;
    }
    snap.cycle = poll_cycle_;
    for (const auto& s : slots_) {
      s->ExportInto(snap, snap.taken_mono, snap.taken_utc_ns, options_.topology.safety,
                    replay_frozen);
    }
    return snap;
  }

  std::vector<ContextBackfillBatchDto> DrainBackfill() {
    std::lock_guard<std::mutex> lk(poll_mu_);
    std::vector<ContextBackfillBatchDto> out;
    out.swap(backfill_queue_);
    return out;
  }

  void PollAvailableSlotsInline() {
    if (shutting_down_.load(std::memory_order_acquire)) return;
    for (auto& slot_uptr : slots_) {
      PollSlotBase* slot = slot_uptr.get();
      bool expected = false;
      if (!slot->in_flight.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
        continue;
      }
      struct InFlightGuard {
        std::atomic<bool>& flag;
        ~InFlightGuard() { flag.store(false, std::memory_order_release); }
      } guard{slot->in_flight};
      auto commit = slot->PollOnce();
      const bool replay_frozen = IsReplayClockFrozen();
      {
        std::lock_guard<std::mutex> lk(poll_mu_);
        commit(replay_frozen);
      }
      if (slot->post_poll) {
        slot->post_poll();
      }
    }
  }

  void DispatchSlotPolls() {
    if (!poll_io_ || shutting_down_.load(std::memory_order_acquire)) return;
    for (auto& slot_uptr : slots_) {
      PollSlotBase* slot = slot_uptr.get();
      bool expected = false;
      if (!slot->in_flight.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
        continue;
      }
      asio::post(*poll_io_, [this, slot]() {
        struct InFlightGuard {
          std::atomic<bool>& flag;
          ~InFlightGuard() { flag.store(false, std::memory_order_release); }
        } guard{slot->in_flight};
        if (shutting_down_.load(std::memory_order_acquire)) return;
        auto commit = slot->PollOnce();
        const bool replay_frozen = IsReplayClockFrozen();
        {
          std::lock_guard<std::mutex> lk(poll_mu_);
          commit(replay_frozen);
        }
        if (slot->post_poll) {
          slot->post_poll();
        }
      });
    }
  }

  void ScheduleNextPollTick() {
    if (!poll_timer_ || shutting_down_.load(std::memory_order_acquire)) return;
    const std::uint32_t eff_ms =
        std::max<std::uint32_t>(20U, std::min(options_.poll_interval_ms,
                                              options_.topology.safety.poll_interval_ms > 0U
                                                  ? options_.topology.safety.poll_interval_ms
                                                  : options_.poll_interval_ms));
    poll_timer_->expires_after(std::chrono::milliseconds(eff_ms));
    poll_timer_->async_wait([this](const asio::error_code& ec) {
      if (ec || shutting_down_.load(std::memory_order_acquire)) return;
      DispatchSlotPolls();
      bool obs_expected = false;
      if (observe_in_flight_.compare_exchange_strong(obs_expected, true,
                                                     std::memory_order_acq_rel)) {
        asio::post(*poll_io_, [this]() {
          struct ObsGuard {
            std::atomic<bool>& flag;
            ~ObsGuard() { flag.store(false, std::memory_order_release); }
          } guard{observe_in_flight_};
          if (shutting_down_.load(std::memory_order_acquire)) return;
          RunBridgeAndObserveNow(/*bump_cycle=*/true);
        });
      }
      ScheduleNextPollTick();
    });
  }

  void StartPollPool() {
    poll_io_ = std::make_unique<asio::io_context>();
    poll_guard_ = std::make_unique<asio::executor_work_guard<asio::io_context::executor_type>>(
        asio::make_work_guard(*poll_io_));
    poll_timer_ = std::make_unique<asio::steady_timer>(*poll_io_);
    // Kick off initial slot polls immediately before the first timer tick.
    DispatchSlotPolls();
    ScheduleNextPollTick();
    for (int i = 0; i < 2; ++i) {
      poll_workers_.emplace_back([this]() { poll_io_->run(); });
    }
  }

  void StopPollPool() {
    if (poll_io_) {
      asio::post(*poll_io_, [this]() {
        if (poll_timer_) {
          try {
            poll_timer_->cancel();
          } catch (...) {
          }
        }
      });
    }
    if (poll_guard_) {
      poll_guard_->reset();
    }
    if (poll_io_) {
      poll_io_->stop();
    }
    for (auto& t : poll_workers_) {
      if (t.joinable()) t.join();
    }
    poll_workers_.clear();
    poll_timer_.reset();
    poll_guard_.reset();
    poll_io_.reset();
  }

  void EnsureSync2WorkerStartedLocked() {
    if (!sync2_worker_started_ && !sync2_stop_) {
      sync2_worker_started_ = true;
      sync2_worker_ = std::thread([this]() { Sync2WorkerLoop(); });
    }
  }

  void PublishServerState() {
    if (auto* srv = server_.load(std::memory_order_acquire)) {
      srv->PublishCurrentState();
    }
  }

  void EmitEvent(const std::string& type,
                 const std::string& severity,
                 const std::string& message,
                 const std::string& data_json = "{}") {
    auto* srv = server_.load(std::memory_order_acquire);
    if (!srv) return;
    InstrumentCloudEvent ev{};
    ev.seq = event_seq_.fetch_add(1U, std::memory_order_relaxed) + 1U;
    ev.id = "inst-evt-" + std::to_string(ev.seq);
    ev.source = "/muon/instrument/" + options_.instance_id;
    ev.type = type;
    ev.severity = severity;
    ev.message = message;
    ev.data_json = data_json;
    srv->PublishEvent(ev);
  }

  void RunBridgeAndObserveNow(bool bump_cycle) {
    std::lock_guard<std::mutex> serial_lk(observe_serial_mu_);
    if (shutting_down_.load(std::memory_order_acquire)) return;
    const StationSnapshot snap = CaptureStationSnapshot(bump_cycle);
    RecordBridgeIovs(snap);
    ObserveSnapshot(snap);
    if (options_.post_poll_tick_hook) {
      options_.post_poll_tick_hook();
    }
  }

  void RecordBridgeIovs(const StationSnapshot& snap) {
    if (!conditions_bridge_.IsOpen()) return;
    const bool is_replay = (options_.topology.safety.time_source == StationTimeSource::kReplay);
    auto pick_ts = [is_replay, &snap](std::int64_t domain_utc_ns) noexcept -> std::int64_t {
      if (domain_utc_ns > 0) return domain_utc_ns;
      return is_replay ? 0 : snap.taken_utc_ns;
    };

    std::string run_id;
    AttitudeInput attitude{};
    std::optional<RingPositionInput> ring_pos{};
    {
      std::lock_guard<std::mutex> lk(bridge_mu_);
      run_id = bridge_run_id_;
      if (snap.pose.configured && snap.pose.fresh) {
        const auto& ps = snap.pose.value;
        latest_attitude_.observed_utc_ns = pick_ts(ps.observed_utc_ns);
        latest_attitude_.roll_deg = ps.roll_deg;
        latest_attitude_.pitch_deg = ps.pitch_deg;
        latest_attitude_.yaw_deg = ps.yaw_deg;
        latest_attitude_.tare_locked = ps.tare_locked;
        latest_attitude_.tilt_shifted = ps.tilt_shifted;
      }
      if (snap.context.configured && snap.context.fresh && snap.context.value.has_ring_no) {
        RingPositionInput rp{};
        rp.valid = true;
        rp.ring_no = snap.context.value.ring_no;
        rp.has_chainage_m = snap.context.value.has_chainage_m;
        rp.chainage_m = snap.context.value.chainage_m;
        rp.position_source = "tbm_ring_log";
        rp.revision = 1;
        rp.valid_from_utc_ns = pick_ts(snap.context.value.observed_utc_ns);
        latest_ring_pos_ = rp;
      }
      attitude = latest_attitude_;
      ring_pos = latest_ring_pos_;
    }

    std::uint64_t errors = 0;
    auto note = [&errors](bool ok) {
      if (!ok) ++errors;
    };

    const bool have_env = snap.env_internal.configured && snap.env_internal.fresh;
    const bool have_gas = snap.gas.configured && snap.gas.fresh;
    const bool have_hv = snap.hv.configured && snap.hv.fresh;
    if (have_env || have_gas || have_hv) {
      GasGainBridgeSample gg{};
      gg.observed_utc_ns = 0;
      if (have_env) {
        const auto& e = snap.env_internal.value;
        gg.box_temperature_c = e.temperature_c;
        gg.box_humidity_rh = e.humidity_rh;
        if (e.has_pressure_kpa) gg.ambient_baro_kpa = e.pressure_kpa;
        gg.observed_utc_ns = std::max(gg.observed_utc_ns, e.observed_utc_ns);
      } else if (snap.env_external.configured && snap.env_external.fresh &&
                 snap.env_external.value.has_pressure_kpa) {
        gg.ambient_baro_kpa = snap.env_external.value.pressure_kpa;
      }
      if (have_gas) {
        gg.box_pressure_gauge_kpa = snap.gas.value.box_pressure_kpa;
        gg.observed_utc_ns = std::max(gg.observed_utc_ns, snap.gas.value.observed_utc_ns);
      }
      if (have_hv) {
        for (const auto& ch : snap.hv.value.channels) {
          if (ch.role == "drift") {
            gg.drift_voltage_v = ch.voltage_v;
          } else {
            gg.mesh_voltages_v.push_back(ch.voltage_v);
          }
        }
        gg.observed_utc_ns = std::max(gg.observed_utc_ns, snap.hv.value.observed_utc_ns);
      }
      gg.observed_utc_ns = pick_ts(gg.observed_utc_ns);
      if (gg.observed_utc_ns > 0) {
        bool emitted = false;
        std::string sha, err;
        note(conditions_bridge_.MaybeRecordGasGainEnv(gg, options_.campaign_id, run_id, emitted,
                                                      sha, err));
      }
    }

    if (snap.pose.configured && snap.pose.fresh && attitude.observed_utc_ns > 0) {
      bool emitted = false;
      std::string sha, err;
      note(conditions_bridge_.MaybeRecordDetectorAttitude(attitude, options_.campaign_id, run_id,
                                                          emitted, sha, err));
    }
    if ((snap.pose.configured && snap.pose.fresh) || ring_pos.has_value()) {
      if (attitude.observed_utc_ns == 0) {
        attitude.observed_utc_ns =
            (ring_pos.has_value() && ring_pos->valid_from_utc_ns > 0)
                ? ring_pos->valid_from_utc_ns
                : pick_ts(0);
      }
      if (attitude.observed_utc_ns > 0) {
        const bool shock = snap.vibration_internal.configured && snap.vibration_internal.fresh &&
                           snap.vibration_internal.value.shock_detected;
        const auto ext = extrinsics_synth_.Synthesize(attitude, ring_pos);
        bool emitted = false;
        std::string sha, err;
        note(conditions_bridge_.MaybeRecordStationExtrinsics(ext, options_.campaign_id, run_id,
                                                             /*force_write=*/shock, emitted, sha,
                                                             err));
      }
    }

    for (const auto& bf : DrainBackfill()) {
      for (const auto& ci : bf.context_intervals) {
        std::string sha, err;
        note(conditions_bridge_.RecordContextInterval(ci, run_id, sha, err));
      }
      for (const auto& ri : bf.ring_intervals) {
        AttitudeInput att = attitude;
        if (att.observed_utc_ns == 0) att.observed_utc_ns = ri.valid_from_utc_ns;
        const auto ext = extrinsics_synth_.Synthesize(att, ri);
        bool emitted = false;
        std::string sha, err;
        note(conditions_bridge_.MaybeRecordStationExtrinsics(
            ext, options_.campaign_id, run_id, /*force_write=*/true, emitted, sha, err));
      }
    }
    if (errors > 0U) {
      std::lock_guard<std::mutex> lk(bridge_mu_);
      bridge_write_errors_ += errors;
    }
  }

  void ObserveSnapshot(const StationSnapshot& snap) {
    if (shutting_down_.load(std::memory_order_acquire)) return;

    muon::instrument_core::StationHealthObservation obs{};
    obs.observed_utc_ns = snap.taken_utc_ns;
    obs.cycle = snap.cycle;
    obs.dispatch_domain_safety = true;

    struct PendingEvent {
      std::string type;
      std::string severity;
      std::string message;
      std::string data_json;
    };
    std::vector<PendingEvent> pending_events;

    {
      std::lock_guard<std::mutex> wlk(world_mu_);
      world_domains_.lv_online = snap.lv.configured && snap.lv.fresh;
      world_domains_.hv_online = snap.hv.configured && snap.hv.fresh;
      world_domains_.gas_online = snap.gas.configured && snap.gas.fresh;
      world_domains_.env_internal_online = snap.env_internal.configured && snap.env_internal.fresh;
      world_domains_.env_external_online = snap.env_external.configured && snap.env_external.fresh;
      world_domains_.vibration_internal_online =
          snap.vibration_internal.configured && snap.vibration_internal.fresh;
      world_domains_.vibration_external_online =
          snap.vibration_external.configured && snap.vibration_external.fresh;
      world_domains_.pose_online = snap.pose.configured && snap.pose.fresh;
      world_domains_.regimed_online = snap.context.configured && snap.context.fresh;

      if (world_domains_.hv_online) {
        double mean_mesh = 0.0;
        int n_mesh = 0;
        bool ramping = false;
        bool tripped = false;
        for (const auto& ch : snap.hv.value.channels) {
          if (ch.role != "drift") {
            mean_mesh += ch.voltage_v;
            ++n_mesh;
          }
          ramping = ramping || ch.state == "ramping_up" || ch.state == "ramping_down";
          tripped = tripped || ch.tripped || ch.state == "tripped";
        }
        world_domains_.mean_mesh_voltage_v = (n_mesh > 0) ? mean_mesh / n_mesh : 0.0;
        world_domains_.hv_ramping = ramping;
        world_domains_.hv_tripped = tripped;
      } else {
        world_domains_.hv_ramping = false;
      }
      if (world_domains_.gas_online) {
        world_domains_.box_pressure_kpa = snap.gas.value.box_pressure_kpa;
        world_domains_.gas_flow_in_sccm = snap.gas.value.flow_in_sccm;
      }
      if (world_domains_.env_internal_online) {
        world_domains_.box_temp_c = snap.env_internal.value.temperature_c;
        world_domains_.box_humidity_rh = snap.env_internal.value.humidity_rh;
      }
      if (world_domains_.env_external_online) {
        world_domains_.ambient_temp_c = snap.env_external.value.temperature_c;
      }
      if (world_domains_.vibration_internal_online) {
        world_domains_.vib_internal_vel_mm_s = snap.vibration_internal.value.vel_norm_mm_s;
        world_domains_.vib_shock_detected = snap.vibration_internal.value.shock_detected;
        if (world_domains_.vib_shock_detected && !prev_vib_shock_detected_ &&
            config_.alignment_policy != AlignmentPolicy::kManualOnly) {
          alignment_recalib_needed_ = true;
          alignment_recalib_reason_ = "post_shock_settled";
          pending_events.push_back(
              {"muon.instrument.alignment_recalibration_needed", "warning",
               "Mechanical shock detected; alignment verification staged", {}});
        }
        prev_vib_shock_detected_ = world_domains_.vib_shock_detected;
      }
      if (world_domains_.vibration_external_online) {
        world_domains_.vib_external_vel_mm_s = snap.vibration_external.value.vel_norm_mm_s;
      }
      world_domains_.vib_transmissibility =
          (world_domains_.vibration_internal_online && world_domains_.vibration_external_online &&
           world_domains_.vib_external_vel_mm_s > 0.01)
              ? world_domains_.vib_internal_vel_mm_s / world_domains_.vib_external_vel_mm_s
              : 0.0;
      if (world_domains_.pose_online) {
        world_domains_.pose_roll_deg = snap.pose.value.roll_deg;
        world_domains_.pose_pitch_deg = snap.pose.value.pitch_deg;
        world_domains_.pose_yaw_deg = snap.pose.value.yaw_deg;
        world_domains_.pose_tilt_shifted = snap.pose.value.tilt_shifted;
        if (world_domains_.pose_tilt_shifted && !prev_pose_tilt_shifted_ &&
            config_.alignment_policy != AlignmentPolicy::kManualOnly) {
          alignment_recalib_needed_ = true;
          alignment_recalib_reason_ = "pose_shift_settled";
          pending_events.push_back(
              {"muon.instrument.alignment_recalibration_needed", "warning",
               "Pose tilt shift detected; alignment verification staged", {}});
        }
        prev_pose_tilt_shifted_ = world_domains_.pose_tilt_shifted;
      }
      if (snap.dqm.configured && snap.dqm.fresh) {
        latest_rate_1s_hz_ = snap.dqm.value.trigger_rate_1s_hz;
        latest_rate_10s_hz_ = snap.dqm.value.trigger_rate_10s_hz;
        const bool dqm_recalib =
            (snap.dqm.value.live_qc_usability_status == "RECALIBRATION_NEEDED");
        if (dqm_recalib && !prev_dqm_recalib_needed_ &&
            config_.alignment_policy != AlignmentPolicy::kManualOnly) {
          alignment_recalib_needed_ = true;
          if (alignment_recalib_reason_.empty()) alignment_recalib_reason_ = "periodic_qc_drift";
          pending_events.push_back(
              {"muon.instrument.alignment_recalibration_needed", "warning",
               "Live Muon::Qc reported RECALIBRATION_NEEDED; alignment verification staged", {}});
        }
        prev_dqm_recalib_needed_ = dqm_recalib;
      }

      if (world_domains_.regimed_online) {
        const auto& ctx = snap.context.value;
        regime_label_ = ctx.regime_label;
        context_origin_tier_ = ctx.origin_tier;
        context_disagreement_ = ctx.disagreement_active;
        if (ctx.has_ring_no) {
          world_domains_.has_ring_no = true;
          world_domains_.ring_no = ctx.ring_no;
        }
        if (ctx.noise_level != last_noise_level_) {
          last_noise_level_ = ctx.noise_level;
          pending_events.push_back(
              {"muon.instrument.regime_changed",
               ctx.noise_level == ContextNoiseLevel::kQuiet ? "info" : "warning",
               "Operational context noise switched to " + std::string(ToString(ctx.noise_level)),
               Json{{"noise_level", std::string(ToString(ctx.noise_level))},
                    {"regime_label", ctx.regime_label},
                    {"origin_tier", ctx.origin_tier}}
                   .dump()});
          if (conditions_bridge_.IsOpen()) {
            ContextIntervalBridgeRecord irec{};
            irec.campaign_id = options_.campaign_id;
            irec.revision = 1;
            irec.noise_level = std::string(ToString(ctx.noise_level));
            irec.motion_state = std::string(ToString(ctx.motion_state));
            irec.regime_label = ctx.regime_label;
            irec.confidence = ctx.confidence;
            irec.origin_tier = ctx.origin_tier;
            irec.start_utc_ns = (ctx.observed_utc_ns > 0) ? ctx.observed_utc_ns : snap.taken_utc_ns;
            std::string sha, err, run_id;
            {
              std::lock_guard<std::mutex> blk(bridge_mu_);
              run_id = bridge_run_id_;
            }
            (void)conditions_bridge_.RecordContextInterval(irec, run_id, sha, err);
          }
        }
        last_motion_state_ = ctx.motion_state;
      } else if (snap.dqm.configured && snap.dqm.fresh) {
        context_origin_tier_ = "muon_intrinsic";
        regime_label_ =
            (snap.dqm.value.regime == AcousticRegime::kExcavating) ? "dqm_coherent_burst" : "quiet";
        const auto derived_noise =
            (snap.dqm.value.regime == AcousticRegime::kExcavating) ? ContextNoiseLevel::kExtreme
                                                                   : ContextNoiseLevel::kQuiet;
        if (derived_noise != last_noise_level_) {
          last_noise_level_ = derived_noise;
          pending_events.push_back(
              {"muon.instrument.regime_changed",
               derived_noise == ContextNoiseLevel::kQuiet ? "info" : "warning",
               derived_noise == ContextNoiseLevel::kExtreme
                   ? "Acoustic regime switched to EXCAVATING (DQM intrinsic fallback)"
                   : "Acoustic regime returned to QUIET",
               {}});
        }
      }

      const auto a = SafetySupervisorService::AssessHazards(snap);
      degraded_detail_ = JoinStrings(a.degraded, ", ");
      for (const auto& h : a.hazards) {
        obs.hazards.push_back(muon::instrument_core::ActiveHazardInfo{
            h.key, h.detail, h.hard_shutdown, h.bypassable});
      }
      obs.degraded_domains = a.degraded;
      obs.context_noise_level = std::string(ToString(last_noise_level_));
      obs.context_motion_state = std::string(ToString(last_motion_state_));
      obs.context_regime_label = regime_label_;
      obs.context_origin_tier = context_origin_tier_;
      obs.regime_authoritative = world_domains_.regimed_online;
      obs.context_disagreement = context_disagreement_;
      obs.trigger_rate_1s_hz = latest_rate_1s_hz_;
      obs.trigger_rate_10s_hz = latest_rate_10s_hz_;
      obs.hv_ramping = world_domains_.hv_ramping;
      obs.hv_tripped = world_domains_.hv_tripped;
      obs.alignment_recalib_needed = alignment_recalib_needed_;
      obs.alignment_recalib_reason = alignment_recalib_reason_;
    }

    for (const auto& pe : pending_events) {
      EmitEvent(pe.type, pe.severity, pe.message, pe.data_json);
    }
    if (snap.daq.configured && snap.daq.value.ok) {
      muon::v1::DomainSnapshot ds;
      ds.set_kind("daq");
      ds.set_instance_id("daq");
      ds.set_state_topic("state/daq/status");
      auto* daq_st = ds.mutable_daq();
      daq_st->set_state(ParseDaqFsmState(snap.daq.value.state));
      daq_st->set_health(ParseProtoHealth(snap.daq.value.health));
      ds.set_health(daq_st->health());
      if (!snap.daq.value.active_threshold_sha256.empty()) {
        daq_st->set_active_threshold_sha256(snap.daq.value.active_threshold_sha256);
      }
      if (snap.daq.value.has_lease) {
        auto* lease = daq_st->mutable_lease();
        lease->set_holder(snap.daq.value.lease_holder);
        lease->set_expires_mono_ns(snap.daq.value.lease_expires_utc_ns);
      }
      if (snap.daq.value.maintenance_bypass_active ||
          !snap.daq.value.maintenance_bypass_reason.empty() ||
          !snap.daq.value.maintenance_bypass_issued_by.empty()) {
        auto* bp = daq_st->mutable_maintenance_bypass();
        bp->set_active(snap.daq.value.maintenance_bypass_active);
        bp->set_reason(snap.daq.value.maintenance_bypass_reason);
        bp->set_issued_by(snap.daq.value.maintenance_bypass_issued_by);
        bp->set_remaining_seconds(snap.daq.value.maintenance_bypass_remaining_seconds);
      }
      obs.domain_snapshots.push_back(std::move(ds));
    }
    if (core_) {
      core_->OnStationObservation(obs);
      const std::string cur_run = core_->GetStatus().current_run_id();
      if (!cur_run.empty()) {
        std::lock_guard<std::mutex> blk(bridge_mu_);
        bridge_run_id_ = cur_run;
      }
    }
    EvaluateProbationOnPoll(snap);
    PublishServerState();
  }

  InstrumentStatusSnapshot BuildSnapshotFromCore() const {
    InstrumentStatusSnapshot out{};
    out.instance_id = options_.instance_id;
    out.machine_id = options_.topology.machine_id;
    out.campaign_id = options_.campaign_id;

    if (!core_) return out;
    const auto st = core_->GetStatus();
    const auto tel = core_->GetCalibrationTelemetry();
    const auto fsm_snap = core_->SnapshotStatechart();

    out.safety = MapProtoSafety(st.safety());
    out.lifecycle = MapProtoLifecycle(st);
    out.noise_level = MapProtoNoise(st.context().noise_level());
    out.motion_state = MapProtoMotion(st.context().motion_state());
    out.regime = (out.noise_level == ContextNoiseLevel::kQuiet) ? AcousticRegime::kQuiet
                                                                : AcousticRegime::kExcavating;
    out.regime_label = st.context().regime_label();
    out.context_disagreement = st.context().disagreement_active();

    if (st.authority().kind() != muon::v1::AUTHORITY_KIND_AUTONOMOUS &&
        st.authority().kind() != muon::v1::AUTHORITY_KIND_UNSPECIFIED) {
      out.mode = "manual";
    } else if (st.lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT) {
      out.mode = "fault";
    } else {
      out.mode = "autonomous";
    }

    switch (st.health()) {
      case muon::v1::HEALTH_FAULT:
        out.health = "fault";
        break;
      case muon::v1::HEALTH_DEGRADED:
        out.health = "degraded";
        break;
      default:
        out.health = "ok";
        break;
    }

    const std::string daq_tok = core_->CurrentDomainLeaseToken("daq");
    out.lease_held = !daq_tok.empty() && fsm_snap.lifecycle != muon::v1::LIFECYCLE_STATE_FAULT;
    out.lease_id = daq_tok;
    out.manual_auto_revert_armed = st.authority().auto_revert_enabled();
    out.manual_auto_revert_remaining_s =
        static_cast<double>(st.authority().remaining_ttl_seconds());

    out.maintenance_bypass_active = st.maintenance_bypass().active();
    out.maintenance_bypass_remaining_s = st.maintenance_bypass().remaining_seconds();
    out.maintenance_bypass_reason = st.maintenance_bypass().reason();
    out.maintenance_bypass_operator_id = st.maintenance_bypass().issued_by();
    for (int i = 0; i < st.maintenance_bypass().scopes_size(); ++i) {
      out.maintenance_bypass_scope.push_back(st.maintenance_bypass().scopes(i));
    }
    out.safety_reason = !fsm_snap.active_hazards.empty()
                            ? fsm_snap.active_hazards.front().key
                            : (!fsm_snap.safety_reason.empty() ? fsm_snap.safety_reason
                                                               : st.fault().detail());

    out.hardware_threshold_policy = config_.hardware_threshold_policy;
    out.threshold_epoch_id = st.threshold_epoch_id();
    out.geometry_epoch_id = st.geometry_epoch_id();
    out.current_run_id = st.current_run_id();
    out.active_threshold_sha256 = tel.active_threshold_sha256;
    out.active_threshold_file = tel.active_threshold_file;
    out.lkg_threshold_sha256 = tel.lkg_threshold_sha256;
    out.lkg_threshold_file = tel.lkg_threshold_file;
    out.last_baseline_run_id = tel.last_baseline_run_id;
    out.last_baseline_sha256 = tel.last_baseline_sha256;
    out.last_error = tel.last_error;

    out.feedback_blanked = tel.feedback_blanked;
    out.feedback_ewma_rate_hz = tel.feedback_ewma_rate_hz;
    out.feedback_cusum_pos = tel.feedback_cusum_pos;
    out.feedback_cusum_neg = tel.feedback_cusum_neg;
    out.feedback_slow_drift_flagged = tel.feedback_slow_drift_flagged;
    out.feedback_blank_epochs = tel.feedback_blank_epochs;

    out.gas_gain_iovs_written = conditions_bridge_.gas_gain_iovs_written();
    out.attitude_iovs_written = conditions_bridge_.attitude_iovs_written();
    out.extrinsics_iovs_written = conditions_bridge_.extrinsics_iovs_written();
    out.context_iovs_written = conditions_bridge_.context_iovs_written();

    out.baselines_completed = tel.baselines_completed;
    out.baselines_deferred_excavating = tel.baselines_deferred_excavating;
    out.canaries_passed = tel.canaries_passed;
    out.canaries_failed = tel.canaries_failed;
    out.rollbacks_executed = tel.rollbacks_executed;
    out.safety_preemptions_executed = tel.safety_preemptions_executed;
    out.hot_strips_masked_runtime = tel.hot_strips_masked_runtime;
    out.transitions_total = fsm_snap.transition_count;
    out.latest_trigger_rate_1s_hz = tel.latest_trigger_rate_1s_hz;
    out.latest_trigger_rate_10s_hz = tel.latest_trigger_rate_10s_hz;

    {
      std::lock_guard<std::mutex> wlk(world_mu_);
      out.domains = world_domains_;
      out.domains.degraded_detail = degraded_detail_;
      out.context_origin_tier = context_origin_tier_;
      if (out.regime_label.empty()) out.regime_label = regime_label_;
      out.alignment_recalib_needed = alignment_recalib_needed_;
      out.alignment_recalib_reason = alignment_recalib_reason_;
    }
    if (conditions_bridge_.IsOpen()) {
      conditions_bridge_.QuerySummaryFast(out.conditions_summary);
      out.conditions_bootstrap_required = (out.conditions_summary.active_epoch_id == 0U &&
                                           out.conditions_summary.planar_online_window_count == 0U);
    } else {
      out.conditions_bootstrap_required = false;
    }
    out.conditions_active_set = "LIVE_ONLINE";
    {
      std::lock_guard<std::mutex> plk(probation_mu_);
      out.conditions_probation_state = probation_.state;
      out.conditions_pending_u2_upgrade = probation_.pending_u2_upgrade;
      if (probation_.state == "PROBATION" && probation_.started_utc_ns > 0) {
        const double elapsed_s =
            std::max(0.0, static_cast<double>(NowUtcNs() - probation_.started_utc_ns) / 1e9);
        const double rem_s = std::max(0.0, probation_.required_duration_s - elapsed_s);
        out.conditions_probation_remaining_s = static_cast<std::uint32_t>(std::ceil(rem_s));
      } else {
        out.conditions_probation_remaining_s = 0U;
      }
      out.conditions_summary.probation_state = probation_.state;
      out.conditions_summary.probation_active = (probation_.state == "PROBATION");
      out.conditions_summary.probation_epoch_id = probation_.probation_epoch_id;
      out.conditions_summary.probation_tracks_seen =
          static_cast<std::uint32_t>(probation_.tracks_seen);
      out.conditions_summary.probation_tracks_required = probation_.required_tracks;
      out.conditions_summary.probation_required_s = probation_.required_duration_s;
    }
    return out;
  }

  ControlActionResult RequestStopCampaignInternal(const std::string& authority_token_override) {
    ControlActionResult res{};
    if (!core_) return res;
    muon::v1::StopRecipeRequest sreq;
    sreq.set_reason("coordinator_stop");
    const auto st = core_->GetStatus();
    if (st.lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE) {
      res.ok = true;
      res.status_code = 200;
      res.snapshot = BuildSnapshotFromCore();
      return res;
    }
    std::string temp_tok;
    if (st.authority().kind() == muon::v1::AUTHORITY_KIND_AUTONOMOUS) {
      muon::v1::RequestAuthorityRequest areq;
      areq.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
      areq.set_principal("station_core_host");
      areq.set_reason("stop_campaign");
      const auto a = core_->RequestAuthority(areq, "operator", true);
      temp_tok = a.authority_token;
      sreq.set_authority_token(temp_tok);
    } else if (!authority_token_override.empty()) {
      sreq.set_authority_token(authority_token_override);
    } else {
      std::lock_guard<std::mutex> lk(host_auth_mu_);
      sreq.set_authority_token(host_authority_token_);
    }
    const auto o = core_->StopRecipe(sreq, "station_core_host", "operator");
    if (!temp_tok.empty()) {
      muon::v1::ReleaseAuthorityRequest rel;
      rel.set_authority_token(temp_tok);
      rel.set_reason("stop_campaign_complete");
      (void)core_->ReleaseAuthority(rel, "station_core_host", "operator");
    }
    PublishServerState();
    EmitEvent("muon.instrument.campaign_stopped", "info", o.message);
    res.ok = o.ok;
    res.status_code = o.status_code;
    res.error_code = o.error_code;
    res.detail = o.message;
    res.snapshot = BuildSnapshotFromCore();
    return res;
  }

  void LoadProbationStateLocked() {
    const std::filesystem::path base =
        !options_.conditions_db_dir.empty()
            ? std::filesystem::path(
                  ResolveConditionsStoreDirAndDbFile(options_.conditions_db_dir).store_dir)
            : std::filesystem::path(options_.work_dir);
    const std::filesystem::path pfile = base / "probation_state.json";
    std::error_code ec;
    if (!std::filesystem::is_regular_file(pfile, ec)) return;
    std::ifstream ifs(pfile);
    if (!ifs.is_open()) return;
    try {
      const Json j = Json::parse(ifs);
      probation_.state = j.value("state", std::string("IDLE"));
      probation_.probation_epoch_id = j.value("probation_epoch_id", std::uint64_t{0});
      probation_.lkg_epoch_id = j.value("lkg_epoch_id", std::uint64_t{0});
      probation_.started_utc_ns = j.value("started_utc_ns", std::int64_t{0});
      probation_.required_duration_s =
          j.value("required_duration_s", options_.probation_duration_s);
      probation_.required_tracks =
          j.value("required_tracks", options_.probation_tracks_required);
      probation_.tracks_at_start = j.value("tracks_at_start", std::uint64_t{0});
      probation_.tracks_seen = j.value("tracks_seen", std::uint64_t{0});
      probation_.baseline_rate_hz = j.value("baseline_rate_hz", 0.0);
      probation_.pending_u2_upgrade = j.value("pending_u2_upgrade", false);
      probation_.u2_pending_bundle_path = j.value("u2_pending_bundle_path", std::string{});
      probation_.u2_pending_reason = j.value("u2_pending_reason", std::string{});
      probation_.last_revert_reason = j.value("last_revert_reason", std::string{});
    } catch (...) {
    }
  }

  void SaveProbationStateLocked() const {
    const std::filesystem::path base =
        !options_.conditions_db_dir.empty()
            ? std::filesystem::path(
                  ResolveConditionsStoreDirAndDbFile(options_.conditions_db_dir).store_dir)
            : std::filesystem::path(options_.work_dir);
    std::error_code ec;
    std::filesystem::create_directories(base, ec);
    const std::filesystem::path pfile = base / "probation_state.json";
    const std::filesystem::path tmp = base / "probation_state.json.tmp";
    Json j = {
        {"state", probation_.state},
        {"probation_epoch_id", probation_.probation_epoch_id},
        {"lkg_epoch_id", probation_.lkg_epoch_id},
        {"started_utc_ns", probation_.started_utc_ns},
        {"required_duration_s", probation_.required_duration_s},
        {"required_tracks", probation_.required_tracks},
        {"tracks_at_start", probation_.tracks_at_start},
        {"tracks_seen", probation_.tracks_seen},
        {"baseline_rate_hz", probation_.baseline_rate_hz},
        {"pending_u2_upgrade", probation_.pending_u2_upgrade},
        {"u2_pending_bundle_path", probation_.u2_pending_bundle_path},
        {"u2_pending_reason", probation_.u2_pending_reason},
        {"last_revert_reason", probation_.last_revert_reason},
    };
    std::ofstream ofs(tmp, std::ios::binary | std::ios::trunc);
    ofs << j.dump(2) << "\n";
    ofs.close();
    std::filesystem::rename(tmp, pfile, ec);
  }

  void Sync2WorkerLoop() {
    while (true) {
      Sync2Job job;
      {
        std::unique_lock<std::mutex> lk(sync2_mu_);
        sync2_cv_.wait(lk, [this]() { return sync2_stop_ || !sync2_queue_.empty(); });
        if (sync2_stop_ && sync2_queue_.empty()) {
          return;
        }
        job = std::move(sync2_queue_.front());
        sync2_queue_.pop_front();
      }
      ControlActionResult res = ExecuteSync2Apply(job);
      if (job.owns_staged_file && !job.staged_bundle_path.empty() &&
          res.error_code != "AWAITING_OPERATOR") {
        std::error_code ec;
        std::filesystem::remove(job.staged_bundle_path, ec);
      }
      if (core_ && job.job_id > 0U) {
        muon::v1::JournalEntry je{};
        je.set_kind(muon::v1::JOURNAL_ENTRY_KIND_CONFIG_CHANGE);
        je.set_principal(job.issued_by.empty() ? "sync2" : job.issued_by);
        je.set_role(muon::v1::ROLE_KIND_OPERATOR);
        je.set_verb("apply_conditions_bundle");
        je.set_target("sync2_job:" + std::to_string(job.job_id));
        je.set_accepted(res.ok);
        if (res.ok) {
          je.set_error_code(muon::v1::ERROR_CODE_UNSPECIFIED);
        } else if (res.status_code == 409 ||
                   res.error_code == "ERROR_CODE_WRONG_LIFECYCLE_STATE") {
          je.set_error_code(muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE);
        } else {
          je.set_error_code(muon::v1::ERROR_CODE_INVALID_ARGUMENT);
        }
        je.set_summary("sync2_job:" + std::to_string(job.job_id) + " " +
                       (!res.error_code.empty()
                            ? res.error_code
                            : (res.ok ? std::string("APPLIED") : std::string("FAILED"))));
        const std::string state_str = !res.state_override.empty()
                                          ? res.state_override
                                          : (!res.error_code.empty()
                                                 ? res.error_code
                                                 : (res.ok ? std::string("APPLIED")
                                                           : std::string("FAILED")));
        const Json det = {
            {"ok", res.ok},
            {"status_code", res.status_code},
            {"error_code", res.error_code},
            {"detail", res.detail},
            {"state", state_str},
        };
        je.set_details_json(det.dump());
        (void)core_->journal().Append(std::move(je));
      }
      if (job.completion) {
        job.completion->set_value(std::move(res));
      }
    }
  }

  bool PushOnlineTriggerThresholdsToDaq(std::uint64_t epoch_id,
                                        bool allow_stop_restart,
                                        std::string& err_out) {
    err_out.clear();
    if (!conditions_bridge_.IsOpen()) {
      err_out = "ConditionsBridge is not open";
      return false;
    }
    static std::atomic<std::uint64_t> g_push_seq{0U};
    const std::filesystem::path base =
        !options_.work_dir.empty()
            ? std::filesystem::path(options_.work_dir)
            : (!options_.conditions_db_dir.empty()
                   ? std::filesystem::path(
                         ResolveConditionsStoreDirAndDbFile(options_.conditions_db_dir).store_dir)
                   : std::filesystem::temp_directory_path());
    const std::filesystem::path ecsv_path =
        base / "sync2_active" /
        ("online_trigger_threshold_ep" + std::to_string(epoch_id) + "_" +
         std::to_string(g_push_seq.fetch_add(1U, std::memory_order_relaxed)) + ".cond.ecsv");

    std::string doc_sha;
    if (!conditions_bridge_.ExportOnlineTypeToCondEcsv("planar.trigger_threshold",
                                                       ecsv_path.string(), doc_sha, err_out)) {
      if (err_out.find("no active online window") != std::string::npos) {
        err_out.clear();
        return true;
      }
      return false;
    }

    if (core_) {
      core_->UpdateActiveThresholdSnapshot(ecsv_path.string(), doc_sha, epoch_id);
    }
    if (!daq_client_) {
      return true;
    }

    const auto dst0 = daq_client_->GetStatus();
    if (!dst0.ok) {
      err_out = dst0.error.empty() ? "DAQ GetStatus unavailable" : dst0.error;
      return false;
    }
    const bool was_running =
        (dst0.state == "running" || dst0.state == "starting" || dst0.state == "stopping");

    std::string tok = core_ ? core_->CurrentDomainLeaseToken("daq") : std::string{};
    bool own_lease = false;
    if (tok.empty()) {
      auto l = daq_client_->AcquireLease("sync2_thresholds", 30.0, "");
      if (!l.ok && l.locked_by_other) {
        l = daq_client_->ForceReclaimLease("sync2_thresholds", 30.0);
      }
      if (l.ok) {
        tok = l.lease_id;
        own_lease = !tok.empty();
      }
    }

    struct CleanupGuard {
      muon::instrument_core::InstrumentCore* core;
      IDaqServiceClient* daq;
      std::string& tok;
      bool& own;
      ~CleanupGuard() {
        if (core) core->SetDaqSwitching(false);
        if (own && daq && !tok.empty()) {
          (void)daq->ReleaseLease(tok);
        }
      }
    } guard{core_.get(), daq_client_.get(), tok, own_lease};

    auto wait_daq_not_in = [&](std::initializer_list<const char*> busy_states) {
      const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
      while (std::chrono::steady_clock::now() < deadline) {
        const auto st = daq_client_->GetStatus();
        bool is_busy = false;
        for (const char* bs : busy_states) {
          if (st.state == bs) {
            is_busy = true;
            break;
          }
        }
        if (!is_busy) return st;
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
      }
      return daq_client_->GetStatus();
    };

    if (was_running) {
      if (!allow_stop_restart) {
        err_out = "DAQ is still running; stop before configuring thresholds";
        return false;
      }
      if (core_) core_->SetDaqSwitching(true);
      if (dst0.state == "running" || dst0.state == "starting") {
        const auto sr = daq_client_->Stop(tok);
        if (!sr.ok && sr.lease_locked) {
          const auto l = daq_client_->ForceReclaimLease("sync2_thresholds", 30.0);
          if (l.ok && !l.lease_id.empty()) {
            tok = l.lease_id;
            own_lease = true;
            (void)daq_client_->Stop(tok);
          }
        }
      }
      (void)wait_daq_not_in({"running", "starting", "stopping"});
    }

    auto dst = daq_client_->GetStatus();
    if (dst.state == "disconnected" || dst.state == "offline") {
      (void)daq_client_->Connect(tok);
      (void)wait_daq_not_in({"disconnected", "offline", "initializing"});
      dst = daq_client_->GetStatus();
    }

    DaqConfigureParams cp{};
    cp.work_mode = "cosmic";
    cp.run_type = dst.run_type.empty() ? std::string("cosmic") : dst.run_type;
    cp.fired_strips = config_.trigger.fired_strips;
    cp.trigger_layers = config_.trigger.trigger_layers;
    cp.threshold_file = ecsv_path.string();
    cp.campaign_id = options_.campaign_id;
    cp.trigger_threshold_config_sha256 = doc_sha;
    cp.threshold_epoch_id = epoch_id;
    cp.device_id = options_.topology.machine_id;
    auto cfg_res = daq_client_->Configure(cp, tok);
    if (!cfg_res.ok && cfg_res.lease_locked) {
      const auto l = daq_client_->ForceReclaimLease("sync2_thresholds", 30.0);
      if (l.ok && !l.lease_id.empty()) {
        tok = l.lease_id;
        own_lease = true;
        cfg_res = daq_client_->Configure(cp, tok);
      }
    }
    if (!cfg_res.ok) {
      err_out = "DAQ Configure(thresholds) failed: " + cfg_res.error;
      return false;
    }
    (void)wait_daq_not_in({"configuring", "initializing"});

    if (was_running && allow_stop_restart) {
      const auto start_res = daq_client_->Start(tok);
      if (!start_res.ok) {
        err_out = "DAQ Start after threshold update failed: " + start_res.error;
        return false;
      }
      (void)wait_daq_not_in({"starting", "configured", "configuring"});
    }
    return true;
  }

  ControlActionResult ExecuteSync2Apply(const Sync2Job& job) {
    ControlActionResult res{};
    if (!conditions_bridge_.IsOpen()) {
      res.ok = false;
      res.status_code = 500;
      res.error_code = "CONDITIONS_NOT_OPEN";
      res.detail = "ConditionsBridge is not open";
      return res;
    }

    auto normalize_hex_lower = [](std::string s) {
      for (char& ch : s) {
        ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
      }
      return s;
    };
    if (!job.expected_sha256.empty()) {
      const std::string want_sha = normalize_hex_lower(job.expected_sha256);
      std::string actual_sha;
      if (!job.inline_zstd_bytes.empty()) {
        actual_sha = ConditionsBridge::ComputeSha256Hex(std::string_view(
            reinterpret_cast<const char*>(job.inline_zstd_bytes.data()),
            job.inline_zstd_bytes.size()));
      } else if (!job.staged_bundle_path.empty()) {
        std::ifstream bfs(job.staged_bundle_path, std::ios::binary);
        if (!bfs.is_open()) {
          res.ok = false;
          res.status_code = 400;
          res.error_code = "INVALID_BUNDLE";
          res.detail = "Cannot open staged_bundle_path for SHA-256 verification: " +
                       job.staged_bundle_path;
          return res;
        }
        std::string raw((std::istreambuf_iterator<char>(bfs)), std::istreambuf_iterator<char>());
        actual_sha = ConditionsBridge::ComputeSha256Hex(raw);
      }
      if (!actual_sha.empty() && normalize_hex_lower(actual_sha) != want_sha) {
        res.ok = false;
        res.status_code = 400;
        res.error_code = "SHA256_MISMATCH";
        res.detail = "expected_sha256 mismatch: expected " + want_sha + ", got " + actual_sha;
        return res;
      }
    }

    if (job.upgrade_mode == static_cast<int>(muon::v1::CONDITIONS_UPGRADE_MODE_IDLE_ONLY)) {
      const bool core_idle =
          (!core_ || (core_->GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE &&
                      !core_->has_active_core_recipe()));
      bool daq_idle = true;
      if (daq_client_) {
        const auto dst = daq_client_->GetStatus();
        daq_idle = (dst.state != "running" && dst.state != "starting");
      }
      if (!core_idle || !daq_idle) {
        res.ok = false;
        res.status_code = 409;
        res.code = muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE;
        res.error_code = "ERROR_CODE_WRONG_LIFECYCLE_STATE";
        res.detail = "CONDITIONS_UPGRADE_MODE_IDLE_ONLY requires idle instrument & DAQ lifecycle";
        res.snapshot = BuildSnapshotFromCore();
        return res;
      }
    }

    bool chmap_changed = false;
    bool inspect_conflict = false;
    std::string in_cm_sha, in_geom_sha, err;
    std::uint64_t bseq = 0U;
    if (!conditions_bridge_.InspectCandidateBundle(
            job.staged_bundle_path, job.inline_zstd_bytes, chmap_changed, in_cm_sha, in_geom_sha,
            bseq, err, &inspect_conflict)) {
      res.ok = false;
      res.status_code = inspect_conflict ? 409 : 400;
      res.error_code = inspect_conflict ? "SYNC2_APPLY_FAILED" : "INVALID_BUNDLE";
      res.detail = err;
      res.snapshot = BuildSnapshotFromCore();
      return res;
    }

    const bool explicit_quiesce = (job.upgrade_mode == 3);
    const bool is_u2 = chmap_changed || explicit_quiesce;
    const bool human_auth =
        core_ &&
        core_->GetStatus().authority().kind() != muon::v1::AUTHORITY_KIND_AUTONOMOUS &&
        core_->GetStatus().authority().kind() != muon::v1::AUTHORITY_KIND_UNSPECIFIED;

    if (is_u2 && human_auth && !explicit_quiesce) {
      {
        std::lock_guard<std::mutex> plk(probation_mu_);
        probation_.pending_u2_upgrade = true;
        probation_.u2_pending_bundle_path = job.staged_bundle_path;
        probation_.u2_pending_reason =
            "U2 bundle modifies planar.channel_map under human authority";
        SaveProbationStateLocked();
      }
      PublishServerState();
      EmitEvent("muon.instrument.sync2_awaiting_operator", "warning",
                "U2 conditions bundle staged; awaiting operator quiesce confirmation");
      res.ok = true;
      res.status_code = 202;
      res.error_code = "AWAITING_OPERATOR";
      res.detail = "AWAITING_OPERATOR: U2 upgrade requires CONTROLLED_QUIESCE_NOW";
      res.snapshot = BuildSnapshotFromCore();
      return res;
    }

    ConditionsSummaryDto pre_summary{};
    {
      std::string ignored;
      if (conditions_bridge_.IsOpen()) {
        (void)conditions_bridge_.QuerySummary(pre_summary, ignored);
      }
    }
    const std::string pre_threshold_sha = pre_summary.active_threshold_sha256;
    bool was_daq_running = false;
    if (daq_client_) {
      const auto dst0 = daq_client_->GetStatus();
      was_daq_running = (dst0.ok && (dst0.state == "running" || dst0.state == "starting"));
    }

    const bool was_running_recipe = (core_ && core_->has_active_core_recipe());
    std::string prior_recipe_id = "continuous_campaign";
    if (was_running_recipe) {
      const auto st = core_->GetStatus();
      if (!st.active_recipe().recipe_id().empty()) {
        prior_recipe_id = st.active_recipe().recipe_id();
      }
    }
    if (is_u2) {
      std::string seal_dir;
      std::string seal_id;
      if (daq_client_) {
        const auto dst = daq_client_->GetStatus();
        seal_dir = dst.run_dir;
        seal_id = dst.run_id;
      }
      if (was_running_recipe && core_) {
        (void)RequestStopCampaignInternal(job.authority_token);
      }
      if (daq_client_) {
        const auto after = daq_client_->GetStatus();
        if (after.state == "running" || after.state == "starting") {
          const auto lease = daq_client_->AcquireLease("sync2_u2", 30U, "");
          (void)daq_client_->Stop(lease.lease_id);
          const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
          while (std::chrono::steady_clock::now() < deadline) {
            const auto st_now = daq_client_->GetStatus();
            if (st_now.state != "running" && st_now.state != "starting" &&
                st_now.state != "stopping") {
              break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(25));
          }
          if (!lease.lease_id.empty()) {
            (void)daq_client_->ReleaseLease(lease.lease_id);
          }
        }
        if (!seal_dir.empty()) {
          std::string ex_err;
          (void)conditions_bridge_.ExportRunSnapshotZstd(
              (std::filesystem::path(seal_dir) / "conditions.cond.db.zst").string(), seal_id,
              ex_err);
        }
      }
    }

    Sync2ApplySummary sum{};
    if (!conditions_bridge_.ApplySync2Bundle(
            job.staged_bundle_path, job.inline_zstd_bytes,
            job.issued_by.empty() ? "sync2" : job.issued_by,
            is_u2 ? "sync2_u2_quiesce_apply" : "sync2_u1_hot_apply", false, sum, err)) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "SYNC2_APPLY_FAILED";
      res.detail = err;
      res.snapshot = BuildSnapshotFromCore();
      return res;
    }

    if (dqm_client_) {
      (void)dqm_client_->ReloadConditions(is_u2 ? "sync2_u2_apply" : "sync2_u1_apply");
    }

    {
      std::lock_guard<std::mutex> plk(probation_mu_);
      probation_.state = "PROBATION";
      probation_.probation_epoch_id = sum.active_epoch;
      probation_.lkg_epoch_id = sum.previous_epoch;
      probation_.started_utc_ns = NowUtcNs();
      probation_.required_duration_s = options_.probation_duration_s;
      probation_.required_tracks = options_.probation_tracks_required;
      probation_.tracks_seen = 0U;
      probation_.consecutive_zero_rate_polls = 0U;
      probation_.consecutive_dqm_missing_polls = 0U;
      probation_.pending_u2_upgrade = false;
      probation_.u2_pending_bundle_path.clear();
      probation_.u2_pending_reason.clear();
      {
        std::lock_guard<std::mutex> wlk(world_mu_);
        probation_.baseline_rate_hz = latest_rate_1s_hz_;
      }
      if (dqm_client_) {
        const auto dst = dqm_client_->GetStatus();
        probation_.tracks_at_start = dst.triggers > 0U ? dst.triggers : dst.frames;
        if (dst.ok && dst.trigger_rate_1s_hz > 0.0) {
          probation_.baseline_rate_hz = dst.trigger_rate_1s_hz;
        }
      }
      SaveProbationStateLocked();
    }

    EmitEvent(is_u2 ? "muon.instrument.sync2_u2_applied" : "muon.instrument.sync2_u1_applied",
              "info",
              std::string(is_u2 ? "U2 bundle applied with quiesce; entering PROBATION"
                                : "U1 bundle hot-applied; entering PROBATION"),
              Json{{"previous_epoch", sum.previous_epoch},
                   {"active_epoch", sum.active_epoch},
                   {"channel_map_changed", sum.channel_map_changed},
                   {"promotion_id", sum.promotion_id}}
                  .dump());

    if (is_u2 && sum.channel_map_changed && core_) {
      const auto st = core_->GetStatus();
      if (st.lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE) {
        muon::v1::StartRecipeRequest preq;
        preq.set_recipe_id("pedestal");
        preq.set_reason("sync2_u2_0x0F_cascade");
        if (!job.authority_token.empty()) {
          preq.set_authority_token(job.authority_token);
        }
        const auto sres = core_->StartRecipe(preq, "sync2", "operator");
        if (!sres.ok) {
          std::cerr << "[Sync2] U2 0x0F StartRecipe('pedestal') failed: " << sres.error_code << " "
                    << sres.message << "\n";
        }
      } else {
        const auto od = core_->TriggerOnDemandCalibration("pedestal", std::nullopt, std::nullopt,
                                                          "sync2", "sync2_u2_0x0F_cascade");
        if (!od.ok) {
          std::cerr << "[Sync2] U2 0x0F TriggerOnDemandCalibration failed: " << od.error_code << " "
                    << od.message << "\n";
        }
      }
    } else if (!sum.channel_map_changed) {
      const bool thresh_changed =
          !sum.active_threshold_sha256.empty() &&
          (is_u2 || sum.active_threshold_sha256 != pre_threshold_sha);
      if (thresh_changed) {
        std::string push_err;
        if (!PushOnlineTriggerThresholdsToDaq(sum.active_epoch, /*allow_stop_restart=*/!is_u2,
                                              push_err) &&
            !push_err.empty()) {
          std::cerr << "[Sync2] threshold upload to DAQ failed: " << push_err << "\n";
        }
      }
      if (is_u2) {
        if (was_running_recipe && core_) {
          muon::v1::StartRecipeRequest rreq;
          rreq.set_recipe_id(prior_recipe_id);
          rreq.set_reason("sync2_u2_resume_after_quiesce");
          if (!job.authority_token.empty()) {
            rreq.set_authority_token(job.authority_token);
          }
          const auto rres = core_->StartRecipe(rreq, "sync2", "operator");
          if (!rres.ok) {
            std::cerr << "[Sync2] U2 resume StartRecipe('" << prior_recipe_id
                      << "') failed: " << rres.error_code << " " << rres.message << "\n";
          }
        } else if (was_daq_running && daq_client_) {
          const auto lease = daq_client_->AcquireLease("sync2_u2_resume", 30U, "");
          if (lease.ok) {
            (void)daq_client_->Start(lease.lease_id);
            (void)daq_client_->ReleaseLease(lease.lease_id);
          }
        }
      }
    }

    PublishServerState();
    res.ok = true;
    res.status_code = 200;
    res.error_code = is_u2 ? "APPLIED_U2" : "APPLIED_U1";
    res.detail = std::string(is_u2 ? "APPLIED_U2" : "APPLIED_U1") +
                 " epoch=" + std::to_string(sum.active_epoch) + " PROBATION";
    res.snapshot = BuildSnapshotFromCore();
    return res;
  }

  ControlActionResult RollbackConditionsInternal(const std::string& reason,
                                                 const std::string& issued_by,
                                                 const ConditionsRpcAuth& auth) {
    ControlActionResult res{};
    if (!auth.bypass_auth && core_) {
      muon::instrument_core::InstrumentCore::ConditionsAuthContext actx{};
      actx.method = "RollbackConditionsEpoch";
      actx.actor = issued_by;
      actx.caller_role = auth.caller_role;
      actx.authority_token = auth.lease_token;
      actx.reason = reason.empty() ? std::string("rollback_conditions_epoch") : reason;
      actx.target = "lkg_epoch";
      actx.is_break_glass_local = auth.is_break_glass_local;
      const auto ares = core_->AuthorizeAndAuditConditionsMutation(actx);
      if (!ares.ok) {
        res.ok = false;
        res.status_code = ares.status_code;
        res.code = ares.code;
        res.error_code = ares.error_code;
        res.detail = ares.message;
        res.snapshot = BuildSnapshotFromCore();
        return res;
      }
    }
    if (!conditions_bridge_.IsOpen()) {
      res.ok = false;
      res.status_code = 500;
      res.error_code = "CONDITIONS_NOT_OPEN";
      res.detail = "ConditionsBridge is not open";
      return res;
    }
    std::uint64_t target_ep = 0U;
    {
      std::lock_guard<std::mutex> plk(probation_mu_);
      target_ep = probation_.lkg_epoch_id;
    }
    Sync2ApplySummary sum{};
    std::string err;
    if (!conditions_bridge_.RollbackToLastKnownGood(
            issued_by.empty() ? "operator" : issued_by,
            reason.empty() ? "rollback_conditions_epoch" : reason, target_ep, sum, err)) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "ROLLBACK_FAILED";
      res.detail = err;
      res.snapshot = BuildSnapshotFromCore();
      return res;
    }
    if (dqm_client_) {
      (void)dqm_client_->ReloadConditions("rollback_conditions_epoch");
    }
    {
      std::string push_err;
      if (!PushOnlineTriggerThresholdsToDaq(sum.active_epoch, /*allow_stop_restart=*/true,
                                            push_err) &&
          !push_err.empty()) {
        EmitEvent("muon.instrument.rollback_daq_threshold_warning", "warning", push_err);
      }
    }
    {
      std::lock_guard<std::mutex> plk(probation_mu_);
      probation_.state = "REVERTED";
      probation_.probation_epoch_id = sum.active_epoch;
      probation_.last_revert_reason = reason;
      probation_.pending_u2_upgrade = false;
      probation_.consecutive_zero_rate_polls = 0U;
      probation_.consecutive_dqm_missing_polls = 0U;
      SaveProbationStateLocked();
    }
    PublishServerState();
    EmitEvent("muon.instrument.conditions_watchdog_revert", "critical",
              "Rolled back online conditions to LKG (" + reason + ")",
              Json{{"restored_epoch", sum.active_epoch},
                   {"promotion_id", sum.promotion_id},
                   {"issued_by", issued_by}}
                  .dump());
    res.ok = true;
    res.status_code = 200;
    res.error_code = "ROLLED_BACK_LKG";
    res.detail = "Rolled back online conditions to LKG epoch=" + std::to_string(sum.active_epoch);
    res.snapshot = BuildSnapshotFromCore();
    return res;
  }

  void EvaluateProbationOnPoll(const StationSnapshot& snap) {
    std::string fault_reason;
    bool clear_probation = false;
    DaqStatusDto daq_st{};
    if (daq_client_ && snap.dqm.configured && snap.dqm.fresh && snap.dqm.value.ok &&
        snap.dqm.value.trigger_rate_1s_hz <= 0.0) {
      daq_st = daq_client_->GetStatus();
    }
    {
      std::lock_guard<std::mutex> plk(probation_mu_);
      if (probation_.state != "PROBATION") {
        return;
      }
      const double elapsed_s =
          std::max(0.0, static_cast<double>(NowUtcNs() - probation_.started_utc_ns) / 1e9);

      if (snap.dqm.configured) {
        if (!snap.dqm.fresh || !snap.dqm.value.ok) {
          ++probation_.consecutive_dqm_missing_polls;
          if (probation_.consecutive_dqm_missing_polls >= 3U) {
            fault_reason = "watchdog_auto_revert: online_pipe crash-loop/unhealthy during probation";
          }
        } else {
          probation_.consecutive_dqm_missing_polls = 0U;
          const std::uint64_t cur_cnt =
              snap.dqm.value.triggers > 0U ? snap.dqm.value.triggers : snap.dqm.value.frames;
          if (cur_cnt >= probation_.tracks_at_start) {
            probation_.tracks_seen = cur_cnt - probation_.tracks_at_start;
          }
          if (daq_st.ok && daq_st.state == "running" &&
              elapsed_s >= options_.probation_stall_grace_s &&
              snap.dqm.value.trigger_rate_1s_hz <= 0.0) {
            ++probation_.consecutive_zero_rate_polls;
            if (probation_.consecutive_zero_rate_polls >= 2U) {
              fault_reason = "watchdog_auto_revert: 0 Hz readout stall during probation";
            }
          } else {
            probation_.consecutive_zero_rate_polls = 0U;
          }
          if (fault_reason.empty() && probation_.baseline_rate_hz > 0.5 &&
              snap.dqm.value.trigger_rate_1s_hz >
                  options_.probation_noise_storm_ratio * probation_.baseline_rate_hz) {
            fault_reason = "watchdog_auto_revert: >10x noise storm (" +
                           std::to_string(snap.dqm.value.trigger_rate_1s_hz) + " Hz)";
          }
        }
      }

      if (fault_reason.empty() && elapsed_s >= probation_.required_duration_s &&
          probation_.tracks_seen >= probation_.required_tracks) {
        probation_.state = "IDLE";
        SaveProbationStateLocked();
        clear_probation = true;
      }
    }

    if (clear_probation) {
      EmitEvent("muon.instrument.conditions_probation_cleared", "info",
                "Sync-2 probation cleared cleanly");
      return;
    }
    if (!fault_reason.empty()) {
      ConditionsRpcAuth wd_auth{};
      wd_auth.caller_role = "service";
      wd_auth.bypass_auth = true;
      (void)RollbackConditionsInternal(fault_reason, "watchdog_auto_revert", wd_auth);
    }
  }

  void Shutdown() {
    if (shutting_down_.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    {
      std::lock_guard<std::mutex> slk(sync2_mu_);
      sync2_stop_ = true;
    }
    sync2_cv_.notify_all();
    if (sync2_worker_.joinable()) {
      sync2_worker_.join();
    }
    if (auto* srv = server_.load(std::memory_order_acquire)) {
      srv->AttachCore(nullptr);
    }
    StopPollPool();
    conditions_bridge_.Close();
    if (core_) {
      core_->Shutdown();
    }
  }
};

StationCoreHost::StationCoreHost(StationCoreHostOptions options,
                                 CampaignConfig config,
                                 std::unique_ptr<IDaqServiceClient> daq_client,
                                 std::unique_ptr<IDqmServiceClient> dqm_client,
                                 std::unique_ptr<ICalibrationRunner> calib_runner,
                                 IInstrumentServer* server,
                                 StationDomainClients domain_clients)
    : impl_(std::make_unique<Impl>(std::move(options),
                                   std::move(config),
                                   std::move(daq_client),
                                   std::move(dqm_client),
                                   std::move(calib_runner),
                                   server,
                                   std::move(domain_clients))) {}

StationCoreHost::~StationCoreHost() { Shutdown(); }

void StationCoreHost::AttachServer(IInstrumentServer* server) noexcept {
  impl_->server_.store(server, std::memory_order_release);
  if (server != nullptr && impl_->core_) {
    server->AttachCore(impl_->core_.get());
  }
}

InstrumentStatusSnapshot StationCoreHost::SnapshotStatus() const {
  return impl_->BuildSnapshotFromCore();
}

std::string StationCoreHost::RenderOpenMetrics() const {
  const auto st = SnapshotStatus();
  std::ostringstream oss;
  oss << "# TYPE muon_instrument_state_info info\n"
      << "muon_instrument_state_info{instance_id=\"" << st.instance_id << "\",safety=\""
      << ToString(st.safety) << "\",lifecycle=\"" << ToString(st.lifecycle) << "\",regime=\""
      << ToString(st.regime) << "\",noise_level=\"" << ToString(st.noise_level)
      << "\",motion_state=\"" << ToString(st.motion_state) << "\",mode=\"" << st.mode
      << "\",health=\"" << st.health << "\"} 1\n"
      << "# TYPE muon_instrument_lease_held gauge\n"
      << "muon_instrument_lease_held " << (st.lease_held ? 1 : 0) << "\n"
      << "# TYPE muon_instrument_maintenance_bypass_active gauge\n"
      << "muon_instrument_maintenance_bypass_active " << (st.maintenance_bypass_active ? 1 : 0)
      << "\n"
      << "# TYPE muon_instrument_threshold_epoch_id gauge\n"
      << "muon_instrument_threshold_epoch_id " << st.threshold_epoch_id << "\n"
      << "# TYPE muon_instrument_baselines_completed_total counter\n"
      << "muon_instrument_baselines_completed_total " << st.baselines_completed << "\n"
      << "# TYPE muon_instrument_baselines_deferred_excavating_total counter\n"
      << "muon_instrument_baselines_deferred_excavating_total "
      << st.baselines_deferred_excavating << "\n"
      << "# TYPE muon_instrument_canaries_passed_total counter\n"
      << "muon_instrument_canaries_passed_total " << st.canaries_passed << "\n"
      << "# TYPE muon_instrument_canaries_failed_total counter\n"
      << "muon_instrument_canaries_failed_total " << st.canaries_failed << "\n"
      << "# TYPE muon_instrument_rollbacks_total counter\n"
      << "muon_instrument_rollbacks_total " << st.rollbacks_executed << "\n"
      << "# TYPE muon_instrument_safety_preemptions_total counter\n"
      << "muon_instrument_safety_preemptions_total " << st.safety_preemptions_executed << "\n"
      << "# TYPE muon_instrument_feedback_blank_epochs_total counter\n"
      << "muon_instrument_feedback_blank_epochs_total " << st.feedback_blank_epochs << "\n"
      << "# TYPE muon_instrument_hot_strips_masked gauge\n"
      << "muon_instrument_hot_strips_masked " << st.hot_strips_masked_runtime << "\n"
      << "# TYPE muon_instrument_transitions_total counter\n"
      << "muon_instrument_transitions_total " << st.transitions_total << "\n"
      << "# TYPE muon_instrument_trigger_rate_1s_hz gauge\n"
      << "muon_instrument_trigger_rate_1s_hz " << st.latest_trigger_rate_1s_hz << "\n"
      << "# TYPE muon_instrument_conditions_iovs_written_total counter\n"
      << "muon_instrument_conditions_iovs_written_total{subsystem=\"gas_gain_env\"} "
      << st.gas_gain_iovs_written << "\n"
      << "muon_instrument_conditions_iovs_written_total{subsystem=\"detector_attitude\"} "
      << st.attitude_iovs_written << "\n"
      << "muon_instrument_conditions_iovs_written_total{subsystem=\"station_extrinsics\"} "
      << st.extrinsics_iovs_written << "\n"
      << "muon_instrument_conditions_iovs_written_total{subsystem=\"context_interval\"} "
      << st.context_iovs_written << "\n"
      << "# EOF\n";
  return oss.str();
}

ControlActionResult StationCoreHost::RequestStartCampaign() {
  ControlActionResult res{};
  if (impl_->shutting_down_.load(std::memory_order_acquire) || !impl_->core_) {
    res.ok = false;
    res.status_code = 409;
    res.error_code = "SHUTTING_DOWN";
    res.detail = "StationCoreHost is shutting down.";
    res.snapshot = SnapshotStatus();
    return res;
  }
  const auto cur = impl_->core_->GetStatus();
  if (cur.lifecycle() != muon::v1::LIFECYCLE_STATE_IDLE &&
      cur.lifecycle() != muon::v1::LIFECYCLE_STATE_FAULT) {
    res.ok = true;
    res.status_code = 200;
    res.snapshot = SnapshotStatus();
    return res;
  }
  muon::v1::StartRecipeRequest sreq;
  sreq.set_recipe_id(impl_->options_.active_recipe.empty() ? std::string{"continuous_campaign"}
                                                           : impl_->options_.active_recipe);
  sreq.set_reason("coordinator_start");
  {
    std::lock_guard<std::mutex> lk(impl_->host_auth_mu_);
    if (!impl_->host_authority_token_.empty()) {
      sreq.set_authority_token(impl_->host_authority_token_);
    }
  }
  const auto o = impl_->core_->StartRecipe(sreq, "station_core_host", "operator");
  impl_->PublishServerState();
  res.ok = o.ok;
  res.status_code = o.status_code;
  res.error_code = o.error_code;
  res.detail = o.message;
  res.snapshot = SnapshotStatus();
  return res;
}

ControlActionResult StationCoreHost::RequestStopCampaign(
    const std::string& authority_token_override) {
  return impl_->RequestStopCampaignInternal(authority_token_override);
}

ControlActionResult StationCoreHost::RequestSetMode(const ModeChangeRequest& req) {
  ControlActionResult res{};
  if (!impl_->core_) return res;
  if (req.mode != "autonomous" && req.mode != "manual") {
    res.ok = false;
    res.status_code = 400;
    res.error_code = "INVALID_MODE";
    res.detail = "Mode must be 'autonomous' or 'manual'.";
    res.snapshot = SnapshotStatus();
    return res;
  }
  if (req.mode == "manual") {
    std::uint32_t revert_s = 0U;
    if (req.has_auto_revert_override) {
      revert_s = req.auto_revert_seconds;
    } else if (impl_->config_.control_lease.manual_auto_revert_enabled) {
      revert_s = impl_->config_.control_lease.manual_auto_revert_seconds;
    }
    muon::v1::RequestAuthorityRequest areq;
    areq.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
    areq.set_principal("operator");
    areq.set_ttl_seconds(revert_s);
    areq.set_reason(req.reason);
    {
      std::lock_guard<std::mutex> lk(impl_->host_auth_mu_);
      if (!impl_->host_authority_token_.empty()) {
        areq.set_authority_token(impl_->host_authority_token_);
      }
    }
    const auto o = impl_->core_->RequestAuthority(areq, "operator", true);
    if (o.ok) {
      {
        std::lock_guard<std::mutex> lk(impl_->host_auth_mu_);
        impl_->host_authority_token_ = o.authority_token;
      }
      const auto lc = impl_->core_->GetStatus().lifecycle();
      if (lc == muon::v1::LIFECYCLE_STATE_PREPARING ||
          lc == muon::v1::LIFECYCLE_STATE_CALIBRATING ||
          lc == muon::v1::LIFECYCLE_STATE_VERIFYING ||
          lc == muon::v1::LIFECYCLE_STATE_ROLLING_BACK ||
          lc == muon::v1::LIFECYCLE_STATE_ACQUIRING) {
        muon::v1::PauseRecipeRequest preq;
        preq.set_authority_token(o.authority_token);
        preq.set_reason(req.reason.empty() ? "manual_mode" : req.reason);
        (void)impl_->core_->PauseRecipe(preq, "operator", "operator");
      }
    }
    impl_->PublishServerState();
    impl_->EmitEvent("muon.instrument.mode_changed", "info",
                     "Switched to operator authority; DAQ/domain leases retained",
                     Json{{"mode", "manual"},
                          {"reason", req.reason},
                          {"auto_revert_seconds", revert_s}}
                         .dump());
    res.ok = o.ok;
    res.status_code = o.status_code;
    res.error_code = o.error_code;
    res.detail = o.message;
    res.snapshot = SnapshotStatus();
    return res;
  }

  const auto st = impl_->core_->GetStatus();
  if (st.safety() == muon::v1::SAFETY_STATE_INTERLOCKED ||
      st.safety() == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN) {
    res.ok = false;
    res.status_code = 409;
    res.error_code = "SAFETY_INTERLOCKED";
    res.detail = "Cannot resume autonomous mode while SafetySupervisor is interlocked.";
    res.snapshot = SnapshotStatus();
    return res;
  }
  if (st.authority().kind() != muon::v1::AUTHORITY_KIND_AUTONOMOUS) {
    muon::v1::ReleaseAuthorityRequest rel;
    {
      std::lock_guard<std::mutex> lk(impl_->host_auth_mu_);
      rel.set_authority_token(impl_->host_authority_token_);
    }
    rel.set_reason(req.reason);
    const auto o = impl_->core_->ReleaseAuthority(rel, "operator", "operator");
    if (o.ok) {
      std::lock_guard<std::mutex> lk(impl_->host_auth_mu_);
      impl_->host_authority_token_.clear();
    }
    impl_->PublishServerState();
    impl_->EmitEvent("muon.instrument.mode_changed", "info", "Resumed autonomous mode",
                     Json{{"mode", "autonomous"}, {"reason", req.reason}}.dump());
    res.ok = o.ok;
    res.status_code = o.status_code;
    res.error_code = o.error_code;
    res.detail = o.message;
    res.snapshot = SnapshotStatus();
    return res;
  }
  res.ok = true;
  res.status_code = 200;
  res.snapshot = SnapshotStatus();
  return res;
}

ControlActionResult StationCoreHost::RequestSafetyPreempt(const std::string& verb,
                                                          const std::string& issued_by,
                                                          const std::string& reason) {
  ControlActionResult res{};
  if (!impl_->core_) return res;
  muon::v1::SafetyCommandRequest scmd;
  if (verb == "abort" || verb == "SAFETY_PREEMPTION_ABORT") {
    scmd.set_verb(muon::v1::SAFETY_PREEMPTION_ABORT);
  } else if (verb.empty() || verb == "safe_standby" || verb == "SAFETY_PREEMPTION_SAFE_STANDBY") {
    scmd.set_verb(muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
  } else {
    res.ok = false;
    res.status_code = 400;
    res.error_code = "INVALID_SAFETY_VERB";
    res.detail = "Safety verb must be safe_standby or abort.";
    res.snapshot = SnapshotStatus();
    return res;
  }
  scmd.set_reason(reason);
  const auto o =
      impl_->core_->SafetyPreempt(scmd, issued_by.empty() ? "operator" : issued_by, "operator");
  impl_->PublishServerState();
  res.ok = o.ok;
  res.status_code = o.status_code;
  res.error_code = o.error_code;
  res.detail = o.message;
  res.snapshot = SnapshotStatus();
  return res;
}

ControlActionResult StationCoreHost::RequestSafetyAck(const SafetyAckRequest& req) {
  ControlActionResult res{};
  if (!impl_->core_) return res;
  if (!impl_->slots_.empty()) {
    impl_->PollAvailableSlotsInline();
    impl_->RunBridgeAndObserveNow(/*bump_cycle=*/false);
  }
  muon::v1::SafetyAckRequest sa;
  sa.set_reason(req.reason);
  const auto o = impl_->core_->SafetyAck(sa, "operator", "operator");
  if (!o.ok) {
    impl_->PublishServerState();
    res.ok = false;
    res.status_code = o.status_code;
    res.error_code = (o.code == muon::v1::ERROR_CODE_HAZARD_ACTIVE)
                         ? std::string("HAZARD_STILL_ACTIVE")
                         : o.error_code;
    res.detail = o.message;
    res.snapshot = SnapshotStatus();
    return res;
  }
  if (impl_->core_->GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT) {
    muon::v1::FaultResetRequest fr;
    {
      std::lock_guard<std::mutex> lk(impl_->host_auth_mu_);
      if (!impl_->host_authority_token_.empty()) {
        fr.set_authority_token(impl_->host_authority_token_);
      }
    }
    fr.set_reason(req.reason.empty() ? "safety_ack_reset" : req.reason);
    (void)impl_->core_->FaultReset(fr, "operator", "operator");
  }
  impl_->PublishServerState();
  res.ok = true;
  res.status_code = 200;
  res.detail = o.message;
  res.snapshot = SnapshotStatus();
  return res;
}

ControlActionResult StationCoreHost::RequestSafetyBypass(const SafetyBypassRequest& req) {
  ControlActionResult res{};
  if (!impl_->core_) return res;
  const auto val = SafetySupervisorService::ValidateBypassRequest(req);
  if (!val.ok) {
    res.ok = false;
    res.status_code = 400;
    res.error_code = val.error_code;
    res.detail = val.detail;
    res.snapshot = SnapshotStatus();
    return res;
  }

  const auto prev_auth = impl_->core_->SnapshotStatechart().authority_detail;
  std::string saved_tok;
  {
    std::lock_guard<std::mutex> lk(impl_->host_auth_mu_);
    saved_tok = impl_->host_authority_token_;
  }

  std::string maint_tok;
  bool acquired_maint = false;
  if (prev_auth.kind != muon::v1::AUTHORITY_KIND_MAINTENANCE) {
    muon::v1::RequestAuthorityRequest mreq;
    mreq.set_kind(muon::v1::AUTHORITY_KIND_MAINTENANCE);
    mreq.set_principal(req.operator_id);
    mreq.set_ttl_seconds(std::max<std::uint32_t>(30U, req.ttl_seconds));
    mreq.set_preempt_existing(true);
    mreq.set_reason("safety_bypass");
    for (const auto& sc : req.scope) mreq.add_scopes(sc);
    const auto a = impl_->core_->RequestAuthority(mreq, "engineer", true);
    if (!a.ok) {
      res.ok = false;
      res.status_code = a.status_code;
      res.error_code = a.error_code;
      res.detail = a.message;
      res.snapshot = SnapshotStatus();
      return res;
    }
    maint_tok = a.authority_token;
    acquired_maint = true;
  } else {
    maint_tok = saved_tok;
  }

  muon::v1::SetBypassRequest breq;
  breq.set_enable(req.ttl_seconds > 0U);
  breq.set_ttl_seconds(req.ttl_seconds);
  breq.set_reason(req.reason);
  breq.set_issued_by(req.operator_id);
  breq.set_lease_token(maint_tok);
  for (const auto& sc : req.scope) breq.add_scopes(sc);

  muon::v1::ErrorCode ec = muon::v1::ERROR_CODE_UNSPECIFIED;
  int http_st = 200;
  const auto rep = impl_->core_->SetBypass(breq, req.operator_id, &ec, &http_st, "engineer");

  if (acquired_maint && !maint_tok.empty()) {
    if (prev_auth.kind == muon::v1::AUTHORITY_KIND_OPERATOR) {
      muon::v1::ReleaseAuthorityRequest rel;
      rel.set_authority_token(maint_tok);
      rel.set_reason("restore_operator");
      (void)impl_->core_->ReleaseAuthority(rel, "engineer", "engineer");
      muon::v1::RequestAuthorityRequest oreq;
      oreq.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
      oreq.set_principal(prev_auth.principal.empty() ? "operator" : prev_auth.principal);
      oreq.set_ttl_seconds(prev_auth.ttl_seconds);
      oreq.set_reason("restore_operator_after_bypass");
      const auto ra = impl_->core_->RequestAuthority(oreq, "operator", true);
      if (ra.ok) {
        std::lock_guard<std::mutex> lk(impl_->host_auth_mu_);
        impl_->host_authority_token_ = ra.authority_token;
      }
    } else {
      muon::v1::ReleaseAuthorityRequest rel;
      rel.set_authority_token(maint_tok);
      rel.set_reason("bypass_complete");
      (void)impl_->core_->ReleaseAuthority(rel, "engineer", "engineer");
    }
  }

  if (req.ttl_seconds == 0U && !impl_->slots_.empty()) {
    impl_->PollAvailableSlotsInline();
    impl_->RunBridgeAndObserveNow(/*bump_cycle=*/false);
  }

  impl_->PublishServerState();
  res.ok = rep.ok();
  res.status_code = rep.ok() ? 200 : http_st;
  res.error_code = rep.error_code();
  res.detail = rep.message();
  res.snapshot = SnapshotStatus();
  return res;
}

ControlActionResult StationCoreHost::RequestRunCalibration(const CalibrationRunParams& req) {
  const std::string kind = req.kind.empty() ? std::string{"full"} : req.kind;
  if (kind == "alignment") {
    const auto st = impl_->core_ ? impl_->core_->GetStatus() : muon::v1::InstrumentStatus{};
    if (impl_->shutting_down_.load(std::memory_order_acquire) || !impl_->core_) {
      return {false, 409, "SHUTTING_DOWN", "StationCoreHost is shutting down.", SnapshotStatus()};
    }
    if (st.safety() == muon::v1::SAFETY_STATE_INTERLOCKED ||
        st.safety() == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN) {
      return {false, 409, "SAFETY_INTERLOCKED",
              "Cannot run calibration while SafetySupervisor is interlocked.", SnapshotStatus()};
    }
    if (st.authority().kind() != muon::v1::AUTHORITY_KIND_AUTONOMOUS) {
      return {false, 409, "INVALID_STATE_TRANSITION",
              "Cannot trigger calibration outside autonomous campaign mode.", SnapshotStatus()};
    }
    AlignmentCalibRequest areq{};
    areq.input_path = impl_->options_.daq_output_dir;
    areq.site_config_dir = impl_->options_.channel_map_path;
    areq.conditions_db_dir = impl_->options_.conditions_db_dir;
    areq.contracts_dir = impl_->options_.contracts_dir;
    areq.publish_conditions = true;
    {
      std::lock_guard<std::mutex> wlk(impl_->world_mu_);
      areq.trigger_reason =
          impl_->alignment_recalib_needed_ && !impl_->alignment_recalib_reason_.empty()
              ? impl_->alignment_recalib_reason_
              : std::string("manual_calibration");
    }
    const std::uint64_t base_geom_epoch =
        impl_->geometry_epoch_id_.load(std::memory_order_acquire);
    AlignmentCalibResult ares{};
    if (impl_->calib_runner_) {
      ares = impl_->calib_runner_->RunAlignment(areq);
    } else {
      ares.ok = true;
      ares.shadow_canary_passed = true;
      ares.geometry_epoch_id = base_geom_epoch + 1U;
    }
    if (!ares.ok) {
      return {false, 500, "ALIGNMENT_CALIBRATION_FAILED",
              ares.error.empty() ? "Alignment calibration failed" : ares.error, SnapshotStatus()};
    }
    if (ares.published && impl_->dqm_client_) {
      (void)impl_->dqm_client_->ReloadConditions("alignment_calibrated");
    }
    const std::uint64_t next_ep = std::max(base_geom_epoch, ares.geometry_epoch_id);
    impl_->geometry_epoch_id_.store(next_ep, std::memory_order_release);
    impl_->core_->SetGeometryEpoch(next_ep);
    {
      std::lock_guard<std::mutex> wlk(impl_->world_mu_);
      impl_->alignment_recalib_needed_ = false;
      impl_->alignment_recalib_reason_.clear();
    }
    impl_->PublishServerState();
    impl_->EmitEvent("muon.instrument.alignment_calibrated", "info",
                     "Detector alignment calibration completed (geometry_epoch_id=" +
                         std::to_string(next_ep) + ")",
                     Json{{"geometry_epoch_id", next_ep},
                          {"shadow_canary_passed", ares.shadow_canary_passed},
                          {"published", ares.published}}
                         .dump());
    return {true, 200, "", "", SnapshotStatus()};
  }

  ControlActionResult res{};
  if (!impl_->core_ || impl_->shutting_down_.load(std::memory_order_acquire)) {
    res.ok = false;
    res.status_code = 409;
    res.error_code = "SHUTTING_DOWN";
    res.detail = "StationCoreHost is shutting down.";
    res.snapshot = SnapshotStatus();
    return res;
  }
  const auto o = impl_->core_->TriggerOnDemandCalibration(
      kind,
      req.has_k_sigma ? std::optional<double>(req.k_sigma) : std::nullopt,
      req.has_duration_s ? std::optional<std::uint32_t>(req.duration_s) : std::nullopt,
      "operator");
  impl_->PublishServerState();
  res.ok = o.ok;
  res.status_code = o.status_code;
  res.error_code = o.error_code;
  res.detail = o.message;
  res.snapshot = SnapshotStatus();
  return res;
}

ControlActionResult StationCoreHost::RequestApplyConditionsBundle(
    const std::string& staged_bundle_path,
    const std::vector<std::uint8_t>& inline_zstd_bytes,
    const std::string& expected_sha256,
    int upgrade_mode,
    const std::string& issued_by,
    bool async_queue,
    const ConditionsRpcAuth& auth) {
  ControlActionResult res{};
  if (impl_->shutting_down_.load(std::memory_order_acquire)) {
    res.ok = false;
    res.status_code = 409;
    res.error_code = "SHUTTING_DOWN";
    res.detail = "StationCoreHost shutting down";
    return res;
  }
  if (!auth.bypass_auth && impl_->core_) {
    muon::instrument_core::InstrumentCore::ConditionsAuthContext actx{};
    actx.method = "ApplyConditionsBundle";
    actx.actor = issued_by;
    actx.caller_role = auth.caller_role;
    actx.authority_token = auth.lease_token;
    actx.reason = "ApplyConditionsBundle (mode=" + std::to_string(upgrade_mode) + ")";
    actx.target = !staged_bundle_path.empty() ? staged_bundle_path : std::string("inline_bundle");
    actx.is_break_glass_local = auth.is_break_glass_local;
    const auto ares = impl_->core_->AuthorizeAndAuditConditionsMutation(actx);
    if (!ares.ok) {
      res.ok = false;
      res.status_code = ares.status_code;
      res.code = ares.code;
      res.error_code = ares.error_code;
      res.detail = ares.message;
      res.snapshot = SnapshotStatus();
      return res;
    }
  }
  if (staged_bundle_path.empty() && inline_zstd_bytes.empty()) {
    res.ok = false;
    res.status_code = 400;
    res.error_code = "INVALID_ARGUMENT";
    res.detail = "ApplyConditionsBundle requires staged_bundle_path or inline_zstd_bytes";
    return res;
  }
  if (!staged_bundle_path.empty() && impl_->conditions_bridge_.IsOpen()) {
    std::string path_err;
    if (!impl_->conditions_bridge_.IsStagedBundlePathAllowed(staged_bundle_path, path_err)) {
      res.ok = false;
      res.status_code = 400;
      res.error_code = "INVALID_ARGUMENT";
      res.detail = path_err;
      return res;
    }
  }
  auto normalize_hex_lower = [](std::string s) {
    for (char& ch : s) {
      ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
    }
    return s;
  };
  if (!expected_sha256.empty() && !inline_zstd_bytes.empty()) {
    const std::string actual = ConditionsBridge::ComputeSha256Hex(std::string_view(
        reinterpret_cast<const char*>(inline_zstd_bytes.data()), inline_zstd_bytes.size()));
    if (normalize_hex_lower(actual) != normalize_hex_lower(expected_sha256)) {
      res.ok = false;
      res.status_code = 400;
      res.error_code = "SHA256_MISMATCH";
      res.detail = "expected_sha256 mismatch: got " + actual;
      return res;
    }
  }

  if (upgrade_mode == static_cast<int>(muon::v1::CONDITIONS_UPGRADE_MODE_IDLE_ONLY)) {
    const bool core_idle =
        (!impl_->core_ ||
         (impl_->core_->GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE &&
          !impl_->core_->has_active_core_recipe()));
    bool daq_idle = true;
    if (impl_->daq_client_) {
      const auto dst = impl_->daq_client_->GetStatus();
      daq_idle = (dst.state != "running" && dst.state != "starting");
    }
    if (!core_idle || !daq_idle) {
      res.ok = false;
      res.status_code = 409;
      res.code = muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE;
      res.error_code = "ERROR_CODE_WRONG_LIFECYCLE_STATE";
      res.detail = "CONDITIONS_UPGRADE_MODE_IDLE_ONLY requires idle instrument & DAQ lifecycle";
      res.snapshot = SnapshotStatus();
      return res;
    }
  }

  Impl::Sync2Job job{};
  job.job_id = impl_->sync2_job_seq_.fetch_add(1U, std::memory_order_relaxed);
  job.staged_bundle_path = staged_bundle_path;
  job.inline_zstd_bytes = inline_zstd_bytes;
  job.expected_sha256 = expected_sha256;
  job.upgrade_mode = upgrade_mode;
  job.issued_by = issued_by;
  job.authority_token = auth.lease_token;

  if (async_queue) {
    if (!staged_bundle_path.empty()) {
      const std::filesystem::path inbox_root =
          (!impl_->options_.conditions_db_dir.empty()
               ? std::filesystem::path(
                     ResolveConditionsStoreDirAndDbFile(impl_->options_.conditions_db_dir)
                         .store_dir)
               : (!impl_->options_.work_dir.empty()
                      ? std::filesystem::path(impl_->options_.work_dir)
                      : std::filesystem::temp_directory_path())) /
          "sync2_inbox";
      std::error_code ec;
      std::filesystem::create_directories(inbox_root, ec);
      const std::filesystem::path inbox_file =
          inbox_root / ("bundle_" + std::to_string(job.job_id) + ".cond.db.zst");
      if (::link(staged_bundle_path.c_str(), inbox_file.c_str()) == 0) {
        job.staged_bundle_path = inbox_file.string();
        job.owns_staged_file = true;
      } else if (std::filesystem::is_regular_file(staged_bundle_path, ec)) {
        std::filesystem::copy_file(staged_bundle_path, inbox_file,
                                   std::filesystem::copy_options::overwrite_existing, ec);
        if (!ec) {
          job.staged_bundle_path = inbox_file.string();
          job.owns_staged_file = true;
        }
      }
    }
    const std::uint64_t jid = job.job_id;
    {
      std::lock_guard<std::mutex> slk(impl_->sync2_mu_);
      if (impl_->sync2_stop_ || impl_->shutting_down_.load(std::memory_order_acquire)) {
        res.ok = false;
        res.status_code = 409;
        res.error_code = "SHUTTING_DOWN";
        res.detail = "StationCoreHost shutting down";
        return res;
      }
      impl_->EnsureSync2WorkerStartedLocked();
      impl_->sync2_queue_.push_back(std::move(job));
    }
    impl_->sync2_cv_.notify_one();
    res.ok = true;
    res.status_code = 202;
    res.error_code = "SYNC2_QUEUED";
    res.detail = "Bundle queued for Sync-2 worker import";
    res.sync2_job_id = jid;
    res.state_override = "SYNC2_QUEUED";
    res.action_summary_json = Json({{"sync2_job_id", jid}}).dump();
    res.snapshot = SnapshotStatus();
    return res;
  }

  job.completion = std::make_shared<std::promise<ControlActionResult>>();
  auto fut = job.completion->get_future();
  {
    std::lock_guard<std::mutex> slk(impl_->sync2_mu_);
    if (impl_->sync2_stop_ || impl_->shutting_down_.load(std::memory_order_acquire)) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "SHUTTING_DOWN";
      res.detail = "StationCoreHost shutting down";
      return res;
    }
    impl_->EnsureSync2WorkerStartedLocked();
    impl_->sync2_queue_.push_back(std::move(job));
  }
  impl_->sync2_cv_.notify_one();
  return fut.get();
}

ControlActionResult StationCoreHost::RequestRollbackConditionsEpoch(
    const std::string& reason,
    const std::string& issued_by,
    const ConditionsRpcAuth& auth) {
  return impl_->RollbackConditionsInternal(reason, issued_by, auth);
}

void StationCoreHost::RefreshConditionsSummary() {
  if (impl_->conditions_bridge_.IsOpen()) {
    impl_->conditions_bridge_.RefreshSummary();
    impl_->PublishServerState();
  }
}

ConditionsSummaryDto StationCoreHost::QueryConditionsSummary() const {
  ConditionsSummaryDto dto{};
  std::string ignored;
  if (impl_->conditions_bridge_.IsOpen()) {
    (void)impl_->conditions_bridge_.QuerySummary(dto, ignored);
  }
  std::lock_guard<std::mutex> plk(impl_->probation_mu_);
  dto.probation_state = impl_->probation_.state;
  dto.probation_active = (impl_->probation_.state == "PROBATION");
  dto.probation_epoch_id = impl_->probation_.probation_epoch_id;
  dto.probation_tracks_seen = static_cast<std::uint32_t>(impl_->probation_.tracks_seen);
  dto.probation_tracks_required = impl_->probation_.required_tracks;
  dto.probation_required_s = impl_->probation_.required_duration_s;
  return dto;
}

muon::instrument_core::InstrumentCore& StationCoreHost::core() noexcept {
  return *impl_->core_;
}

const muon::instrument_core::InstrumentCore& StationCoreHost::core() const noexcept {
  return *impl_->core_;
}

bool StationCoreHost::core_owns_active_daq_run() const noexcept {
  return impl_->core_ ? impl_->core_->core_owns_active_daq_run() : false;
}

void StationCoreHost::Shutdown() { impl_->Shutdown(); }

}  // namespace muon::instrument
