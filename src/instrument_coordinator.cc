#include "muon/instrument/instrument_coordinator.hh"

#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <future>
#include <sstream>
#include <utility>

#include <asio/post.hpp>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <nlohmann/json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::instrument {

namespace {

using Json = nlohmann::json;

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
  out.ttl_seconds = d.remaining_seconds > 0.0
                        ? static_cast<std::uint32_t>(d.remaining_seconds)
                        : 30U;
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
    if (gas_) return ToCoreSafetyResult(abort ? gas_->Abort(reason) : gas_->SafeStandby(reason));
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

}  // namespace

InstrumentCoordinator::InstrumentCoordinator(asio::io_context& io_ctx,
                                             CoordinatorOptions options,
                                             CampaignConfig config,
                                             std::unique_ptr<IDaqServiceClient> daq_client,
                                             std::unique_ptr<IDqmServiceClient> dqm_client,
                                             std::unique_ptr<ICalibrationRunner> calib_runner,
                                             IInstrumentServer* server,
                                             StationDomainClients domain_clients)
    : io_ctx_(io_ctx),
      strand_(asio::make_strand(io_ctx)),
      options_(std::move(options)),
      config_(std::move(config)),
      daq_client_(std::move(daq_client)),
      dqm_client_(std::move(dqm_client)),
      calib_runner_(std::move(calib_runner)),
      domains_(std::move(domain_clients)),
      server_(server),
      extrinsics_synth_(options_.topology.site) {
  EnsureDir(options_.work_dir);
  if (!options_.conditions_db_dir.empty()) {
    std::vector<std::string> stage_roots;
    stage_roots.push_back(options_.conditions_db_dir);
    if (!options_.work_dir.empty()) stage_roots.push_back(options_.work_dir);
    if (!options_.bundle_stage_dir.empty()) stage_roots.push_back(options_.bundle_stage_dir);
    if (const char* env_b = std::getenv("MUON_BUNDLE_STAGE_DIR"); env_b != nullptr && env_b[0] != '\0') {
      stage_roots.emplace_back(env_b);
    }
    if (const char* env_s = std::getenv("MUON_SCRATCH_DIR"); env_s != nullptr && env_s[0] != '\0') {
      stage_roots.emplace_back(env_s);
    }
    conditions_bridge_.SetAllowedStageRoots(std::move(stage_roots));
    std::string cb_err;
    if (conditions_bridge_.Open(options_.conditions_db_dir, options_.topology.machine_id, cb_err)) {
      std::uint64_t restored_geom_epoch = 1U;
      std::string load_err;
      if (conditions_bridge_.LoadLatestDetectorAlignmentEpoch(restored_geom_epoch, load_err)) {
        geometry_epoch_id_ = std::max<std::uint64_t>(1U, restored_geom_epoch);
      }
    }
  }
  {
    std::lock_guard<std::mutex> plk(probation_mu_);
    probation_.required_duration_s = options_.probation_duration_s;
    probation_.required_tracks = options_.probation_tracks_required;
    LoadProbationStateLocked();
  }
  sync2_worker_ = std::thread([this]() { Sync2WorkerLoop(); });

  poller_ =
      std::make_unique<StationPoller>(options_.topology, dqm_client_.get(), domains_, daq_client_.get());
  if (options_.replay_clock_frozen_fn) {
    poller_->SetReplayClockFrozenFn(options_.replay_clock_frozen_fn);
  }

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
  copts.active_deployment_profile =
      options_.deployment_profile.empty() ? std::string{"field_tbm"} : options_.deployment_profile;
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
        "vibration/internal", nullptr, nullptr, nullptr, nullptr, domains_.vibration_internal.get(),
        nullptr, nullptr);
  }
  if (domains_.vibration_external) {
    cports.vibration_external = std::make_shared<GenericDomainPortAdapter>(
        "vibration/external", nullptr, nullptr, nullptr, nullptr, domains_.vibration_external.get(),
        nullptr, nullptr);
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
      RefreshSnapshot();
    }
  });
  core_->SetAuthorityExpiryObserver([this]() {
    {
      std::lock_guard<std::mutex> lk(coord_auth_mu_);
      coord_authority_token_.clear();
    }
    if (!shutting_down_.load(std::memory_order_acquire)) {
      RefreshSnapshot();
    }
  });

  std::string jerr;
  (void)core_->Start(jerr);
  if (geometry_epoch_id_ > 1U) {
    core_->SetGeometryEpoch(geometry_epoch_id_);
  }
  RefreshSnapshot();

  if (poller_->has_any_source()) {
    poller_->Start([this](const StationSnapshot& snap) { BridgeCycle(snap); });
  }
}

InstrumentCoordinator::~InstrumentCoordinator() { Shutdown(); }

void InstrumentCoordinator::AttachServer(IInstrumentServer* server) noexcept {
  server_ = server;
  if (server_ != nullptr && core_) {
    server_->AttachCore(core_.get());
  }
}

InstrumentStatusSnapshot InstrumentCoordinator::BuildSnapshotFromCore() const {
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
  out.lease_held = !daq_tok.empty() &&
                   fsm_snap.lifecycle != muon::v1::LIFECYCLE_STATE_FAULT;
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

  struct PendingEvent {
    std::string type;
    std::string severity;
    std::string message;
    std::string data_json;
  };
  std::vector<PendingEvent> pending_events;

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
      const auto now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                              std::chrono::system_clock::now().time_since_epoch())
                              .count();
      const double elapsed_s = std::max(0.0, static_cast<double>(now_ns - probation_.started_utc_ns) / 1e9);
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

void InstrumentCoordinator::RefreshSnapshot() {
  auto snap = BuildSnapshotFromCore();
  {
    std::lock_guard<std::mutex> lk(snapshot_mu_);
    snapshot_ = std::move(snap);
  }
  if (server_ != nullptr) {
    server_->PublishCurrentState();
  }
}

InstrumentStatusSnapshot InstrumentCoordinator::SnapshotStatus() const {
  return BuildSnapshotFromCore();
}

std::string InstrumentCoordinator::RenderOpenMetrics() const {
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

ControlActionResult InstrumentCoordinator::RequestStartCampaign() {
  ControlActionResult res{};
  if (shutting_down_.load(std::memory_order_acquire) || !core_) {
    res.ok = false;
    res.status_code = 409;
    res.error_code = "SHUTTING_DOWN";
    res.detail = "Coordinator is shutting down.";
    res.snapshot = SnapshotStatus();
    return res;
  }
  const auto cur = core_->GetStatus();
  if (cur.lifecycle() != muon::v1::LIFECYCLE_STATE_IDLE &&
      cur.lifecycle() != muon::v1::LIFECYCLE_STATE_FAULT) {
    res.ok = true;
    res.status_code = 200;
    res.snapshot = SnapshotStatus();
    return res;
  }
  muon::v1::StartRecipeRequest sreq;
  sreq.set_recipe_id(options_.active_recipe.empty() ? std::string{"continuous_campaign"}
                                                    : options_.active_recipe);
  sreq.set_reason("coordinator_start");
  {
    std::lock_guard<std::mutex> lk(coord_auth_mu_);
    if (!coord_authority_token_.empty()) sreq.set_authority_token(coord_authority_token_);
  }
  const auto o = core_->StartRecipe(sreq, "coordinator", "operator");
  RefreshSnapshot();
  res.ok = o.ok;
  res.status_code = o.status_code;
  res.error_code = o.error_code;
  res.detail = o.message;
  res.snapshot = SnapshotStatus();
  return res;
}

ControlActionResult InstrumentCoordinator::RequestStopCampaign(
    const std::string& authority_token_override) {
  ControlActionResult res{};
  if (!core_) return res;
  muon::v1::StopRecipeRequest sreq;
  sreq.set_reason("coordinator_stop");
  const auto st = core_->GetStatus();
  if (st.lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE) {
    res.ok = true;
    res.status_code = 200;
    res.snapshot = SnapshotStatus();
    return res;
  }
  // Ensure explicit authority when stopping an AUTONOMOUS recipe cleanly via C++ API.
  std::string temp_tok;
  if (st.authority().kind() == muon::v1::AUTHORITY_KIND_AUTONOMOUS) {
    muon::v1::RequestAuthorityRequest areq;
    areq.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
    areq.set_principal("coordinator");
    areq.set_reason("stop_campaign");
    const auto a = core_->RequestAuthority(areq, "operator", true);
    temp_tok = a.authority_token;
    sreq.set_authority_token(temp_tok);
  } else if (!authority_token_override.empty()) {
    sreq.set_authority_token(authority_token_override);
  } else {
    std::lock_guard<std::mutex> lk(coord_auth_mu_);
    sreq.set_authority_token(coord_authority_token_);
  }
  const auto o = core_->StopRecipe(sreq, "coordinator", "operator");
  if (!temp_tok.empty()) {
    muon::v1::ReleaseAuthorityRequest rel;
    rel.set_authority_token(temp_tok);
    rel.set_reason("stop_campaign_complete");
    (void)core_->ReleaseAuthority(rel, "coordinator", "operator");
  }
  RefreshSnapshot();
  EmitEvent("muon.instrument.campaign_stopped", "info", o.message);
  res.ok = o.ok;
  res.status_code = o.status_code;
  res.error_code = o.error_code;
  res.detail = o.message;
  res.snapshot = SnapshotStatus();
  return res;
}

ControlActionResult InstrumentCoordinator::RequestSetMode(const ModeChangeRequest& req) {
  ControlActionResult res{};
  if (!core_) return res;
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
    } else if (config_.control_lease.manual_auto_revert_enabled) {
      revert_s = config_.control_lease.manual_auto_revert_seconds;
    }
    muon::v1::RequestAuthorityRequest areq;
    areq.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
    areq.set_principal("operator");
    areq.set_ttl_seconds(revert_s);
    areq.set_reason(req.reason);
    {
      std::lock_guard<std::mutex> lk(coord_auth_mu_);
      if (!coord_authority_token_.empty()) areq.set_authority_token(coord_authority_token_);
    }
    const auto o = core_->RequestAuthority(areq, "operator", true);
    if (o.ok) {
      {
        std::lock_guard<std::mutex> lk(coord_auth_mu_);
        coord_authority_token_ = o.authority_token;
      }
      const auto lc = core_->GetStatus().lifecycle();
      if (lc == muon::v1::LIFECYCLE_STATE_PREPARING ||
          lc == muon::v1::LIFECYCLE_STATE_CALIBRATING ||
          lc == muon::v1::LIFECYCLE_STATE_VERIFYING ||
          lc == muon::v1::LIFECYCLE_STATE_ROLLING_BACK ||
          lc == muon::v1::LIFECYCLE_STATE_ACQUIRING) {
        muon::v1::PauseRecipeRequest preq;
        preq.set_authority_token(o.authority_token);
        preq.set_reason(req.reason.empty() ? "manual_mode" : req.reason);
        (void)core_->PauseRecipe(preq, "operator", "operator");
      }
    }
    RefreshSnapshot();
    EmitEvent("muon.instrument.mode_changed", "info",
              "Switched to operator authority; DAQ/domain leases retained",
              Json{{"mode", "manual"}, {"reason", req.reason},
                   {"auto_revert_seconds", revert_s}}.dump());
    res.ok = o.ok;
    res.status_code = o.status_code;
    res.error_code = o.error_code;
    res.detail = o.message;
    res.snapshot = SnapshotStatus();
    return res;
  }

  const auto st = core_->GetStatus();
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
      std::lock_guard<std::mutex> lk(coord_auth_mu_);
      rel.set_authority_token(coord_authority_token_);
    }
    rel.set_reason(req.reason);
    const auto o = core_->ReleaseAuthority(rel, "operator", "operator");
    if (o.ok) {
      std::lock_guard<std::mutex> lk(coord_auth_mu_);
      coord_authority_token_.clear();
    }
    RefreshSnapshot();
    EmitEvent("muon.instrument.mode_changed", "info", "Resumed autonomous mode",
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

ControlActionResult InstrumentCoordinator::RequestSafetyPreempt(const std::string& verb,
                                                                const std::string& issued_by,
                                                                const std::string& reason) {
  ControlActionResult res{};
  if (!core_) return res;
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
      core_->SafetyPreempt(scmd, issued_by.empty() ? "operator" : issued_by, "operator");
  RefreshSnapshot();
  res.ok = o.ok;
  res.status_code = o.status_code;
  res.error_code = o.error_code;
  res.detail = o.message;
  res.snapshot = SnapshotStatus();
  return res;
}

ControlActionResult InstrumentCoordinator::RequestSafetyAck(const SafetyAckRequest& req) {
  ControlActionResult res{};
  if (!core_) return res;
  // Refresh core's hazard view immediately from the latest poller snapshot before SafetyAck.
  if (poller_) {
    std::promise<void> sync_prom;
    auto sync_fut = sync_prom.get_future();
    asio::post(strand_, [this, &sync_prom]() {
      OnStationSnapshot(poller_->Snapshot());
      sync_prom.set_value();
    });
    sync_fut.get();
  }
  muon::v1::SafetyAckRequest sa;
  sa.set_reason(req.reason);
  const auto o = core_->SafetyAck(sa, "operator", "operator");
  if (!o.ok) {
    RefreshSnapshot();
    res.ok = false;
    res.status_code = o.status_code;
    res.error_code = (o.code == muon::v1::ERROR_CODE_HAZARD_ACTIVE)
                         ? std::string("HAZARD_STILL_ACTIVE")
                         : o.error_code;
    res.detail = o.message;
    res.snapshot = SnapshotStatus();
    return res;
  }
  // C++ compat convenience: clear FAULT -> IDLE cleanly when acknowledged via RequestSafetyAck.
  if (core_->GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT) {
    muon::v1::FaultResetRequest fr;
    {
      std::lock_guard<std::mutex> lk(coord_auth_mu_);
      if (!coord_authority_token_.empty()) fr.set_authority_token(coord_authority_token_);
    }
    fr.set_reason(req.reason.empty() ? "safety_ack_reset" : req.reason);
    (void)core_->FaultReset(fr, "operator", "operator");
  }
  RefreshSnapshot();
  res.ok = true;
  res.status_code = 200;
  res.detail = o.message;
  res.snapshot = SnapshotStatus();
  return res;
}

ControlActionResult InstrumentCoordinator::RequestSafetyBypass(const SafetyBypassRequest& req) {
  ControlActionResult res{};
  if (!core_) return res;
  const auto val = SafetySupervisorService::ValidateBypassRequest(req);
  if (!val.ok) {
    res.ok = false;
    res.status_code = 400;
    res.error_code = val.error_code;
    res.detail = val.detail;
    res.snapshot = SnapshotStatus();
    return res;
  }

  // Acquire temporary MAINTENANCE authority (preserving prior authority after SetBypass).
  const auto prev_auth = core_->SnapshotStatechart().authority_detail;
  std::string saved_tok;
  {
    std::lock_guard<std::mutex> lk(coord_auth_mu_);
    saved_tok = coord_authority_token_;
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
    const auto a = core_->RequestAuthority(mreq, "engineer", true);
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
  const auto rep = core_->SetBypass(breq, req.operator_id, &ec, &http_st, "engineer");

  if (acquired_maint && !maint_tok.empty()) {
    if (prev_auth.kind == muon::v1::AUTHORITY_KIND_OPERATOR) {
      muon::v1::ReleaseAuthorityRequest rel;
      rel.set_authority_token(maint_tok);
      rel.set_reason("restore_operator");
      (void)core_->ReleaseAuthority(rel, "engineer", "engineer");
      muon::v1::RequestAuthorityRequest oreq;
      oreq.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
      oreq.set_principal(prev_auth.principal.empty() ? "operator" : prev_auth.principal);
      oreq.set_ttl_seconds(prev_auth.ttl_seconds);
      oreq.set_reason("restore_operator_after_bypass");
      const auto ra = core_->RequestAuthority(oreq, "operator", true);
      if (ra.ok) {
        std::lock_guard<std::mutex> lk(coord_auth_mu_);
        coord_authority_token_ = ra.authority_token;
      }
    } else {
      muon::v1::ReleaseAuthorityRequest rel;
      rel.set_authority_token(maint_tok);
      rel.set_reason("bypass_complete");
      (void)core_->ReleaseAuthority(rel, "engineer", "engineer");
    }
  }

  // If clearing bypass and hazards exist in poller snapshot, re-evaluate now.
  if (req.ttl_seconds == 0U && poller_) {
    std::promise<void> sync_prom;
    auto sync_fut = sync_prom.get_future();
    asio::post(strand_, [this, &sync_prom]() {
      OnStationSnapshot(poller_->Snapshot());
      sync_prom.set_value();
    });
    sync_fut.get();
  }

  RefreshSnapshot();
  res.ok = rep.ok();
  res.status_code = rep.ok() ? 200 : http_st;
  res.error_code = rep.error_code();
  res.detail = rep.message();
  res.snapshot = SnapshotStatus();
  return res;
}

ControlActionResult InstrumentCoordinator::RequestRunCalibration(const CalibrationRunParams& req) {
  const std::string kind = req.kind.empty() ? std::string{"full"} : req.kind;
  if (kind == "alignment") {
    struct PrepOutcome {
      bool proceed{false};
      ControlActionResult early{};
      AlignmentCalibRequest areq{};
      std::uint64_t base_geom_epoch{1};
    };
    PrepOutcome po{};
    const auto st = core_ ? core_->GetStatus() : muon::v1::InstrumentStatus{};
    if (shutting_down_.load(std::memory_order_acquire) || !core_) {
      po.early = {false, 409, "SHUTTING_DOWN", "Coordinator is shutting down.", SnapshotStatus()};
      return po.early;
    }
    if (st.safety() == muon::v1::SAFETY_STATE_INTERLOCKED ||
        st.safety() == muon::v1::SAFETY_STATE_SAFE_SHUTDOWN) {
      po.early = {false, 409, "SAFETY_INTERLOCKED",
                  "Cannot run calibration while SafetySupervisor is interlocked.",
                  SnapshotStatus()};
      return po.early;
    }
    if (st.authority().kind() != muon::v1::AUTHORITY_KIND_AUTONOMOUS) {
      po.early = {false, 409, "INVALID_STATE_TRANSITION",
                  "Cannot trigger calibration outside autonomous campaign mode.",
                  SnapshotStatus()};
      return po.early;
    }
    std::promise<PrepOutcome> prep_prom;
    auto prep_fut = prep_prom.get_future();
    asio::post(strand_, [this, &po, &prep_prom]() {
      po.proceed = true;
      po.base_geom_epoch = geometry_epoch_id_;
      po.areq.input_path = options_.daq_output_dir;
      po.areq.site_config_dir = options_.channel_map_path;
      po.areq.conditions_db_dir = options_.conditions_db_dir;
      po.areq.contracts_dir = options_.contracts_dir;
      {
        std::lock_guard<std::mutex> wlk(world_mu_);
        po.areq.trigger_reason = alignment_recalib_needed_ && !alignment_recalib_reason_.empty()
                                     ? alignment_recalib_reason_
                                     : std::string("manual_calibration");
      }
      po.areq.publish_conditions = true;
      prep_prom.set_value(std::move(po));
    });
    auto prep = prep_fut.get();

    AlignmentCalibResult ares{};
    if (calib_runner_) {
      ares = calib_runner_->RunAlignment(prep.areq);
    } else {
      ares.ok = true;
      ares.shadow_canary_passed = true;
      ares.geometry_epoch_id = prep.base_geom_epoch + 1U;
    }
    if (!ares.ok) {
      return {false, 500, "ALIGNMENT_CALIBRATION_FAILED",
              ares.error.empty() ? "Alignment calibration failed" : ares.error, SnapshotStatus()};
    }
    if (ares.published && dqm_client_) {
      (void)dqm_client_->ReloadConditions("alignment_calibrated");
    }

    std::promise<ControlActionResult> fin_prom;
    auto fin_fut = fin_prom.get_future();
    asio::post(strand_, [this, ares = std::move(ares), &fin_prom]() {
      geometry_epoch_id_ = std::max(geometry_epoch_id_, ares.geometry_epoch_id);
      if (core_) core_->SetGeometryEpoch(geometry_epoch_id_);
      {
        std::lock_guard<std::mutex> wlk(world_mu_);
        alignment_recalib_needed_ = false;
        alignment_recalib_reason_.clear();
      }
      RefreshSnapshot();
      EmitEvent("muon.instrument.alignment_calibrated", "info",
                "Detector alignment calibration completed (geometry_epoch_id=" +
                    std::to_string(geometry_epoch_id_) + ")",
                Json{{"geometry_epoch_id", geometry_epoch_id_},
                     {"shadow_canary_passed", ares.shadow_canary_passed},
                     {"published", ares.published}}
                    .dump());
      fin_prom.set_value({true, 200, "", "", SnapshotStatus()});
    });
    return fin_fut.get();
  }

  ControlActionResult res{};
  if (!core_ || shutting_down_.load(std::memory_order_acquire)) {
    res.ok = false;
    res.status_code = 409;
    res.error_code = "SHUTTING_DOWN";
    res.detail = "Coordinator is shutting down.";
    res.snapshot = SnapshotStatus();
    return res;
  }
  const auto o = core_->TriggerOnDemandCalibration(
      kind,
      req.has_k_sigma ? std::optional<double>(req.k_sigma) : std::nullopt,
      req.has_duration_s ? std::optional<std::uint32_t>(req.duration_s) : std::nullopt,
      "operator");
  RefreshSnapshot();
  res.ok = o.ok;
  res.status_code = o.status_code;
  res.error_code = o.error_code;
  res.detail = o.message;
  res.snapshot = SnapshotStatus();
  return res;
}

void InstrumentCoordinator::Shutdown() {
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
  if (server_ != nullptr) {
    server_->AttachCore(nullptr);
  }
  if (poller_) {
    poller_->WaitDispatchIdle(std::chrono::milliseconds(3000));
    poller_->Stop();
  }
  conditions_bridge_.Close();
  if (core_) {
    core_->Shutdown();
  }
}

void InstrumentCoordinator::DispatchDomainCommand(std::function<void()> fn) {
  if (poller_) {
    poller_->Dispatch(std::move(fn));
  } else {
    fn();
  }
}

HazardAssessment InstrumentCoordinator::AssessHazards(const StationSnapshot& snap) const {
  return SafetySupervisorService::AssessHazards(snap);
}

void InstrumentCoordinator::OnStationSnapshot(const StationSnapshot& snap) {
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
        pending_events.push_back({"muon.instrument.alignment_recalibration_needed", "warning",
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
        pending_events.push_back({"muon.instrument.alignment_recalibration_needed", "warning",
                                  "Pose tilt shift detected; alignment verification staged", {}});
      }
      prev_pose_tilt_shifted_ = world_domains_.pose_tilt_shifted;
    }
    if (snap.dqm.configured && snap.dqm.fresh) {
      latest_rate_1s_hz_ = snap.dqm.value.trigger_rate_1s_hz;
      latest_rate_10s_hz_ = snap.dqm.value.trigger_rate_10s_hz;
      const bool dqm_recalib = (snap.dqm.value.live_qc_usability_status == "RECALIBRATION_NEEDED");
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

    const auto a = AssessHazards(snap);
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
    ds.set_state_topic("daq/status");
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
  }
  EvaluateProbationOnPoll(snap);
  RefreshSnapshot();
}

void InstrumentCoordinator::Sync2WorkerLoop() {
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
                     (!res.error_code.empty() ? res.error_code
                                              : (res.ok ? std::string("APPLIED")
                                                        : std::string("FAILED"))));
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

void InstrumentCoordinator::LoadProbationStateLocked() {
  const std::filesystem::path base =
      !options_.conditions_db_dir.empty() ? std::filesystem::path(options_.conditions_db_dir)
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

void InstrumentCoordinator::SaveProbationStateLocked() const {
  const std::filesystem::path base =
      !options_.conditions_db_dir.empty() ? std::filesystem::path(options_.conditions_db_dir)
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

ControlActionResult InstrumentCoordinator::ExecuteSync2Apply(const Sync2Job& job) {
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

  // CONDITIONS_UPGRADE_MODE_IDLE_ONLY == 2: reject unless instrument & DAQ are idle.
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
      res.snapshot = SnapshotStatus();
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
    res.snapshot = SnapshotStatus();
    return res;
  }

  // CONDITIONS_UPGRADE_MODE_CONTROLLED_QUIESCE_NOW == 3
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
      probation_.u2_pending_reason = "U2 bundle modifies planar.channel_map under human authority";
      SaveProbationStateLocked();
    }
    RefreshSnapshot();
    EmitEvent("muon.instrument.sync2_awaiting_operator", "warning",
              "U2 conditions bundle staged; awaiting operator quiesce confirmation");
    res.ok = true;
    res.status_code = 202;
    res.error_code = "AWAITING_OPERATOR";
    res.detail = "AWAITING_OPERATOR: U2 upgrade requires CONTROLLED_QUIESCE_NOW";
    res.snapshot = SnapshotStatus();
    return res;
  }

  // Capture pre-apply threshold SHA & live DAQ state BEFORE quiesce/apply.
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

  // Class U2: CONTROLLED_QUIESCE_NOW -> stop DAQ + seal segment before applying.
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
    bool stopped = false;
    if (was_running_recipe && core_) {
      const auto sres = RequestStopCampaign(job.authority_token);
      stopped = sres.ok;
    }
    if (daq_client_) {
      const auto after = daq_client_->GetStatus();
      if (after.state == "running" || after.state == "starting") {
        (void)stopped;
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
            (std::filesystem::path(seal_dir) / "conditions.cond.db.zst").string(), seal_id, ex_err);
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
    res.snapshot = SnapshotStatus();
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
    probation_.started_utc_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                    std::chrono::system_clock::now().time_since_epoch())
                                    .count();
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

  // [SEC-S3-02] U2 channel_map change triggers mandatory 0x0F pedestal recalibration ("pedestal")
  // first regardless of prior_recipe_id (never bypass 0x0F by restarting cosmic_run)!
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
    // [SEC-S3-03] Non-channel_map U2 (CONTROLLED_QUIESCE_NOW) or U1 hot apply:
    // Push updated online `planar.trigger_threshold` .cond.ecsv to DAQ & resume acquisition!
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

  RefreshSnapshot();
  res.ok = true;
  res.status_code = 200;
  res.error_code = is_u2 ? "APPLIED_U2" : "APPLIED_U1";
  res.detail = std::string(is_u2 ? "APPLIED_U2" : "APPLIED_U1") +
               " epoch=" + std::to_string(sum.active_epoch) + " PROBATION";
  res.snapshot = SnapshotStatus();
  return res;
}

void InstrumentCoordinator::EvaluateProbationOnPoll(const StationSnapshot& snap) {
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
    const auto now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                            std::chrono::system_clock::now().time_since_epoch())
                            .count();
    const double elapsed_s =
        std::max(0.0, static_cast<double>(now_ns - probation_.started_utc_ns) / 1e9);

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
    (void)RequestRollbackConditionsEpoch(fault_reason, "watchdog_auto_revert", wd_auth);
  }
}

ControlActionResult InstrumentCoordinator::RequestApplyConditionsBundle(
    const std::string& staged_bundle_path,
    const std::vector<std::uint8_t>& inline_zstd_bytes,
    const std::string& expected_sha256,
    int upgrade_mode,
    const std::string& issued_by,
    bool async_queue,
    const ConditionsRpcAuth& auth) {
  ControlActionResult res{};
  if (shutting_down_.load(std::memory_order_acquire)) {
    res.ok = false;
    res.status_code = 409;
    res.error_code = "SHUTTING_DOWN";
    res.detail = "Coordinator shutting down";
    return res;
  }
  if (!auth.bypass_auth && core_) {
    muon::instrument_core::InstrumentCore::ConditionsAuthContext actx{};
    actx.method = "ApplyConditionsBundle";
    actx.actor = issued_by;
    actx.caller_role = auth.caller_role;
    actx.authority_token = auth.lease_token;
    actx.reason = "ApplyConditionsBundle (mode=" + std::to_string(upgrade_mode) + ")";
    actx.target = !staged_bundle_path.empty() ? staged_bundle_path : std::string("inline_bundle");
    actx.is_break_glass_local = auth.is_break_glass_local;
    const auto ares = core_->AuthorizeAndAuditConditionsMutation(actx);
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
  if (!staged_bundle_path.empty() && conditions_bridge_.IsOpen()) {
    std::string path_err;
    if (!conditions_bridge_.IsStagedBundlePathAllowed(staged_bundle_path, path_err)) {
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

  // Enforce CONDITIONS_UPGRADE_MODE_IDLE_ONLY (2) synchronously before queuing.
  if (upgrade_mode == static_cast<int>(muon::v1::CONDITIONS_UPGRADE_MODE_IDLE_ONLY)) {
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
      res.snapshot = SnapshotStatus();
      return res;
    }
  }

  Sync2Job job{};
  job.job_id = sync2_job_seq_.fetch_add(1U, std::memory_order_relaxed);
  job.staged_bundle_path = staged_bundle_path;
  job.inline_zstd_bytes = inline_zstd_bytes;
  job.expected_sha256 = expected_sha256;
  job.upgrade_mode = upgrade_mode;
  job.issued_by = issued_by;
  job.authority_token = auth.lease_token;

  if (async_queue) {
    if (!staged_bundle_path.empty()) {
      const std::filesystem::path inbox_root =
          (!options_.conditions_db_dir.empty()
               ? std::filesystem::path(options_.conditions_db_dir)
               : (!options_.work_dir.empty() ? std::filesystem::path(options_.work_dir)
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
      std::lock_guard<std::mutex> slk(sync2_mu_);
      if (sync2_stop_ || shutting_down_.load(std::memory_order_acquire)) {
        res.ok = false;
        res.status_code = 409;
        res.error_code = "SHUTTING_DOWN";
        res.detail = "Coordinator shutting down";
        return res;
      }
      sync2_queue_.push_back(std::move(job));
    }
    sync2_cv_.notify_one();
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
    std::lock_guard<std::mutex> slk(sync2_mu_);
    if (sync2_stop_ || shutting_down_.load(std::memory_order_acquire)) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "SHUTTING_DOWN";
      res.detail = "Coordinator shutting down";
      return res;
    }
    sync2_queue_.push_back(std::move(job));
  }
  sync2_cv_.notify_one();
  return fut.get();
}

bool InstrumentCoordinator::PushOnlineTriggerThresholdsToDaq(std::uint64_t epoch_id,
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
          : (!options_.conditions_db_dir.empty() ? std::filesystem::path(options_.conditions_db_dir)
                                                 : std::filesystem::temp_directory_path());
  const std::filesystem::path ecsv_path =
      base / "sync2_active" /
      ("online_trigger_threshold_ep" + std::to_string(epoch_id) + "_" +
       std::to_string(g_push_seq.fetch_add(1U, std::memory_order_relaxed)) + ".cond.ecsv");

  std::string doc_sha;
  if (!conditions_bridge_.ExportOnlineTypeToCondEcsv("planar.trigger_threshold",
                                                     ecsv_path.string(), doc_sha, err_out)) {
    // Store has no planar.trigger_threshold in online yet; nothing to push.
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

ControlActionResult InstrumentCoordinator::RequestRollbackConditionsEpoch(
    const std::string& reason,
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
      res.snapshot = SnapshotStatus();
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
    res.snapshot = SnapshotStatus();
    return res;
  }
  if (dqm_client_) {
    (void)dqm_client_->ReloadConditions("rollback_conditions_epoch");
  }
  // [SEC-S3-01] Re-push the restored LKG `planar.trigger_threshold` .cond.ecsv to DAQ so
  // muon_daqd hardware thresholds and `active_threshold_sha256` revert alongside `conditions.db`!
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
  RefreshSnapshot();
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
  res.snapshot = SnapshotStatus();
  return res;
}

ConditionsSummaryDto InstrumentCoordinator::QueryConditionsSummary() const {
  ConditionsSummaryDto dto{};
  std::string ignored;
  if (conditions_bridge_.IsOpen()) {
    (void)conditions_bridge_.QuerySummary(dto, ignored);
  }
  std::lock_guard<std::mutex> plk(probation_mu_);
  dto.probation_state = probation_.state;
  dto.probation_active = (probation_.state == "PROBATION");
  dto.probation_epoch_id = probation_.probation_epoch_id;
  dto.probation_tracks_seen = static_cast<std::uint32_t>(probation_.tracks_seen);
  dto.probation_tracks_required = probation_.required_tracks;
  dto.probation_required_s = probation_.required_duration_s;
  return dto;
}

void InstrumentCoordinator::RefreshConditionsSummary() {
  if (conditions_bridge_.IsOpen()) {
    conditions_bridge_.RefreshSummary();
    RefreshSnapshot();
  }
}

void InstrumentCoordinator::EmitEvent(const std::string& type,
                                      const std::string& severity,
                                      const std::string& message,
                                      const std::string& data_json) {
  if (!server_) return;
  InstrumentCloudEvent ev{};
  ev.seq = ++event_seq_;
  ev.id = "inst-evt-" + std::to_string(ev.seq);
  ev.source = "/muon/instrument/" + options_.instance_id;
  ev.type = type;
  ev.severity = severity;
  ev.message = message;
  ev.data_json = data_json;
  server_->PublishEvent(ev);
}

}  // namespace muon::instrument
