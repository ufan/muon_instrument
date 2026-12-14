#include "muon/instrument/instrument_coordinator.hh"

#include <dirent.h>
#include <sys/stat.h>

#include <algorithm>
#include <cstring>
#include <future>
#include <sstream>
#include <utility>

#include <asio/dispatch.hpp>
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
  if (dir.empty()) {
    return false;
  }
  struct stat st {};
  if (::stat(dir.c_str(), &st) == 0 && S_ISDIR(st.st_mode)) {
    return true;
  }
  std::string current;
  for (std::size_t i = 0; i < dir.size(); ++i) {
    current.push_back(dir[i]);
    if ((dir[i] == '/' && i > 0) || i + 1 == dir.size()) {
      ::mkdir(current.c_str(), 0755);
    }
  }
  return ::stat(dir.c_str(), &st) == 0 && S_ISDIR(st.st_mode);
}

std::uint64_t ScanMaxCycleSeqInDir(const std::string& work_dir) noexcept {
  std::uint64_t max_seq = 0U;
  DIR* d = ::opendir(work_dir.c_str());
  if (d == nullptr) return 0U;
  struct dirent* ent = nullptr;
  while ((ent = ::readdir(d)) != nullptr) {
    if (std::strncmp(ent->d_name, "cycle_", 6) != 0) continue;
    char* end = nullptr;
    const unsigned long long val = std::strtoull(ent->d_name + 6, &end, 10);
    if (end != ent->d_name + 6 && *end == '\0') {
      max_seq = std::max(max_seq, static_cast<std::uint64_t>(val));
    }
  }
  ::closedir(d);
  return max_seq;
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
  return r;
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
    if (lv_) return ToCoreSafetyResult(abort ? lv_->Abort(reason) : lv_->SafeStandby(reason));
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
  explicit CalibPortAdapter(ICalibrationRunner* r) : runner_(r) {}

  muon::instrument_core::CalibBaselineResult ExtractBaseline(
      const muon::instrument_core::CalibBaselineRequest& req) override {
    muon::instrument_core::CalibBaselineResult out{};
    if (!runner_) return out;
    BaselineExtractRequest r{};
    r.input_path = req.input_path;
    r.out_csv = req.out_csv;
    r.out_meta = req.out_meta;
    r.campaign_id = req.campaign_id;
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
    return out;
  }

  muon::instrument_core::CalibThresholdResult BuildThresholds(
      const muon::instrument_core::CalibThresholdRequest& req) override {
    muon::instrument_core::CalibThresholdResult out{};
    if (!runner_) return out;
    BuildThresholdsRequest r{};
    r.pedestal_csv = req.pedestal_csv;
    r.pedestal_meta = req.pedestal_meta;
    r.out_csv = req.out_csv;
    r.out_meta = req.out_meta;
    r.daq_th_csv = req.daq_th_csv;
    r.snapshot_id = req.snapshot_id;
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

 private:
  ICalibrationRunner* runner_;
};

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
      tick_timer_(strand_),
      lease_timer_(strand_),
      manual_revert_timer_(strand_),
      bypass_timer_(strand_),
      options_(std::move(options)),
      config_(std::move(config)),
      daq_client_(std::move(daq_client)),
      dqm_client_(std::move(dqm_client)),
      calib_runner_(std::move(calib_runner)),
      domains_(std::move(domain_clients)),
      server_(server),
      feedback_(config_.feedback_control, config_.rate_bands),
      extrinsics_synth_(options_.topology.site) {
  EnsureDir(options_.work_dir);
  cycle_seq_ = ScanMaxCycleSeqInDir(options_.work_dir);
  if (!options_.conditions_db_dir.empty()) {
    std::string cb_err;
    if (conditions_bridge_.Open(options_.conditions_db_dir, cb_err)) {
      // ADR-018 P1-9: restore persisted threshold_epoch_id & LKG across coordinator restarts.
      std::optional<ThresholdEpochRecord> restored;
      std::string load_err;
      std::uint64_t restored_geom_epoch = 1U;
      if (conditions_bridge_.LoadLatestDetectorAlignmentEpoch(restored_geom_epoch, load_err)) {
        geometry_epoch_id_ = std::max<std::uint64_t>(1U, restored_geom_epoch);
      }
      if (conditions_bridge_.LoadLatestThresholdEpoch(options_.campaign_id, restored, load_err) &&
          restored.has_value() && restored->threshold_epoch_id > 0U &&
          !restored->lkg_threshold_file.empty()) {
        threshold_epoch_id_ = restored->threshold_epoch_id;
        cycle_seq_ = std::max(cycle_seq_, threshold_epoch_id_);
        lkg_threshold_file_ = restored->lkg_threshold_file;
        lkg_threshold_sha256_ = restored->lkg_threshold_sha256;
        active_threshold_file_ = restored->active_threshold_file.empty()
                                     ? restored->lkg_threshold_file
                                     : restored->active_threshold_file;
        active_threshold_sha256_ = restored->active_threshold_sha256.empty()
                                       ? restored->lkg_threshold_sha256
                                       : restored->active_threshold_sha256;
        nominal_threshold_file_ = lkg_threshold_file_;
        nominal_threshold_sha256_ = lkg_threshold_sha256_;
        last_baseline_run_id_ = restored->last_baseline_run_id;
        last_baseline_sha256_ = restored->last_baseline_sha256;
        if (restored->has_baseline_stats) {
          prev_baseline_median_mean_ = restored->median_mean_adc;
          prev_baseline_median_sigma_ = restored->median_sigma_adc;
          has_prev_baseline_stats_ = true;
        }
      }
    }
  }
  RefreshSnapshot();
  // ADR-018 P0-2: every domain/DQM/context endpoint is polled on its own thread; the strand only
  // consumes freshness-evaluated StationSnapshot copies and never blocks on domain HTTP.
  poller_ = std::make_unique<StationPoller>(options_.topology, dqm_client_.get(), domains_);
  if (options_.replay_clock_frozen_fn) {
    poller_->SetReplayClockFrozenFn(options_.replay_clock_frozen_fn);
  }

  muon::instrument_core::InstrumentCoreOptions copts{};
  copts.identity.instance_id = options_.instance_id;
  copts.identity.station_id = options_.topology.machine_id;
  copts.identity.campaign_id = options_.campaign_id;
  copts.work_dir = options_.work_dir;
  copts.journal_db_path = options_.journal_db_path;
  copts.active_deployment_profile =
      options_.deployment_profile.empty() ? std::string{"field_tbm"} : options_.deployment_profile;
  copts.default_recipe_id = options_.active_recipe;
  copts.require_lease_for_domains = options_.require_lease_for_domains;
  copts.startup_baseline_override = options_.has_startup_baseline_override;
  copts.startup_baseline_value = options_.startup_baseline_override;
  copts.adopt_if_running_override = options_.adopt_if_running;
  copts.adopt_if_running_value = options_.adopt_if_running;
  copts.domain_lease_ttl_seconds = config_.control_lease.lease_ttl_seconds;
  copts.poll_interval_ms = options_.poll_interval_ms;

  muon::instrument_core::InstrumentCorePorts cports{};
  if (daq_client_) cports.daq = std::make_shared<DaqPortAdapter>(daq_client_.get());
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
  if (domains_.context) {
    cports.regime = std::make_shared<GenericDomainPortAdapter>(
        "regime", nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, domains_.context.get());
  }
  if (calib_runner_) cports.calib = std::make_shared<CalibPortAdapter>(calib_runner_.get());
  cports.external_components_provider = options_.external_components_provider;

  core_ = std::make_unique<muon::instrument_core::InstrumentCore>(std::move(copts),
                                                                    std::move(cports));
  core_->SetAuthorityExpiryObserver([this]() {
    asio::post(strand_, [this]() {
      if (shutting_down_) return;
      v2_manual_authority_ = false;
      CancelManualAutoRevert();
      if (fsm_.lifecycle() == CampaignLifecycleState::kManualHold && !fsm_.is_safety_tripped()) {
        const auto rec = fsm_.Handle(CampaignEvent::kResumeAutonomous);
        if (rec.accepted) {
          EmitEvent("muon.instrument.manual_auto_reverted", "warning",
                    "Manual hold auto-revert timer expired; resuming autonomous mode");
        }
      }
      if (operator_paused_) {
        operator_paused_ = false;
        if (paused_owned_coordinator_daq_ && !fsm_.is_safety_tripped()) {
          paused_owned_coordinator_daq_ = false;
          std::string err;
          const std::string th_file =
              !active_threshold_file_.empty() ? active_threshold_file_ : lkg_threshold_file_;
          const std::string th_sha =
              !active_threshold_sha256_.empty() ? active_threshold_sha256_ : lkg_threshold_sha256_;
          if (!StartPhysicsWithThreshold(th_file, th_sha, "cosmic", err)) {
            last_error_ = err;
          }
        }
      }
      if (fsm_.is_autonomous()) {
        ScheduleTick(std::chrono::milliseconds(10));
      }
      RefreshSnapshot();
    });
  });
  std::string jerr;
  (void)core_->Start(jerr);
  RefreshSnapshot();
  if (poller_->has_any_source()) {
    poller_->Start([this](const StationSnapshot& snap) { BridgeCycle(snap); });
  }
}

InstrumentCoordinator::~InstrumentCoordinator() {
  if (poller_) {
    poller_->Stop();
  }
  if (core_) {
    core_->Shutdown();
  }
  JoinCalibWorker();
  try {
    tick_timer_.cancel();
    lease_timer_.cancel();
    manual_revert_timer_.cancel();
    bypass_timer_.cancel();
  } catch (...) {
  }
}

void InstrumentCoordinator::JoinCalibWorker() {
  if (calib_worker_.joinable() && calib_worker_.get_id() != std::this_thread::get_id()) {
    calib_worker_.join();
  }
}

void InstrumentCoordinator::AttachServer(IInstrumentServer* server) noexcept {
  server_ = server;
}

InstrumentStatusSnapshot InstrumentCoordinator::SnapshotStatus() const {
  std::lock_guard<std::mutex> lk(snapshot_mu_);
  auto snap = snapshot_;
  const auto now = std::chrono::steady_clock::now();
  if (snap.manual_auto_revert_armed) {
    snap.manual_auto_revert_remaining_s =
        (snapshot_manual_revert_deadline_ > now)
            ? std::chrono::duration<double>(snapshot_manual_revert_deadline_ - now).count()
            : 0.0;
  }
  if (snap.maintenance_bypass_active) {
    snap.maintenance_bypass_remaining_s =
        (snapshot_bypass_deadline_ > now)
            ? std::chrono::duration<double>(snapshot_bypass_deadline_ - now).count()
            : 0.0;
  }
  return snap;
}

std::string InstrumentCoordinator::RenderOpenMetrics() const {
  const auto st = SnapshotStatus();
  std::ostringstream oss;
  oss << "# TYPE muon_instrument_state_info info\n"
      << "muon_instrument_state_info{instance_id=\"" << st.instance_id << "\",safety=\""
      << CampaignStateMachine::ToString(st.safety) << "\",lifecycle=\""
      << CampaignStateMachine::ToString(st.lifecycle) << "\",regime=\""
      << CampaignStateMachine::ToString(st.regime) << "\",noise_level=\""
      << CampaignStateMachine::ToString(st.noise_level) << "\",motion_state=\""
      << CampaignStateMachine::ToString(st.motion_state) << "\",mode=\"" << st.mode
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
  std::promise<ControlActionResult> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, &prom]() {
    ControlActionResult res{};
    if (shutting_down_) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "SHUTTING_DOWN";
      res.detail = "Coordinator is shutting down.";
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }
    if (fsm_.is_safety_tripped()) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "SAFETY_INTERLOCKED";
      res.detail = "Cannot start autonomous campaign while SafetySupervisor is interlocked (" +
                   safety_reason_ + "). Acknowledge safety after clearing hazard.";
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }
    CancelManualAutoRevert();
    if (fsm_.is_autonomous()) {
      res.ok = true;
      res.status_code = 200;
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }
    const auto rec = fsm_.Handle(CampaignEvent::kStartAutonomous);
    if (!rec.accepted) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "INVALID_STATE_TRANSITION";
      res.detail = "Cannot start autonomous campaign from current state.";
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }
    last_error_.clear();
    RefreshSnapshot();
    EmitEvent("muon.instrument.campaign_started", "info", rec.summary);
    ScheduleTick(std::chrono::milliseconds(10));
    res.ok = true;
    res.status_code = 200;
    res.snapshot = SnapshotStatus();
    prom.set_value(std::move(res));
  });
  return fut.get();
}

ControlActionResult InstrumentCoordinator::RequestStopCampaign() {
  std::promise<ControlActionResult> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, &prom]() {
    ControlActionResult res{};
    operator_paused_ = false;
    paused_owned_coordinator_daq_ = false;
    CancelManualAutoRevert();
    tick_timer_.cancel();
    lease_timer_.cancel();
    const auto rec = fsm_.Handle(CampaignEvent::kStopCampaign);
    HandleTeardownFromTransition(rec);
    StopDaqIfRunning();
    current_run_id_.clear();
    {
      std::lock_guard<std::mutex> blk(bridge_mu_);
      bridge_run_id_.clear();
    }
    ReleaseLeaseIfHeld();
    RefreshSnapshot();
    EmitEvent("muon.instrument.campaign_stopped", "info",
              rec.accepted ? rec.summary : "Campaign already idle");
    res.ok = true;
    res.status_code = 200;
    res.snapshot = SnapshotStatus();
    prom.set_value(std::move(res));
  });
  return fut.get();
}

ControlActionResult InstrumentCoordinator::RequestSetMode(const ModeChangeRequest& req) {
  std::promise<ControlActionResult> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, req, &prom]() {
    ControlActionResult res{};
    if (req.mode != "autonomous" && req.mode != "manual") {
      res.ok = false;
      res.status_code = 400;
      res.error_code = "INVALID_MODE";
      res.detail = "Mode must be 'autonomous' or 'manual'.";
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }

    if (req.mode == "manual") {
      tick_timer_.cancel();
      const auto rec = fsm_.Handle(CampaignEvent::kEnterManualHold);
      HandleTeardownFromTransition(rec);
      // v2 Operator authority retains held DAQ/domain leases rather than releasing them (ADR-025).

      std::uint32_t revert_s = 0;
      if (req.has_auto_revert_override) {
        revert_s = req.auto_revert_seconds;
      } else if (config_.control_lease.manual_auto_revert_enabled) {
        revert_s = config_.control_lease.manual_auto_revert_seconds;
      }
      if (core_) {
        CancelManualAutoRevert();
        muon::v1::RequestAuthorityRequest areq;
        areq.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
        areq.set_principal("operator");
        areq.set_ttl_seconds(revert_s);
        areq.set_preempt_existing(true);
        areq.set_reason(req.reason);
        (void)core_->RequestAuthority(areq, "operator", true);
        v2_manual_authority_ = true;
      } else if (revert_s > 0U) {
        ArmManualAutoRevert(revert_s);
      } else {
        CancelManualAutoRevert();
      }
      RefreshSnapshot();
      EmitEvent("muon.instrument.mode_changed",
                "info",
                "Switched to operator authority; DAQ/domain leases retained (SafetySupervisor remains active)",
                Json{{"mode", "manual"},
                     {"reason", req.reason},
                     {"auto_revert_seconds", revert_s}}
                    .dump());
      res.ok = true;
      res.status_code = 200;
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }

    // mode == "autonomous"
    if (fsm_.is_safety_tripped()) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "SAFETY_INTERLOCKED";
      res.detail = "Cannot resume autonomous mode while SafetySupervisor is interlocked (" +
                   safety_reason_ + ").";
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }
    CancelManualAutoRevert();
    if (!fsm_.is_autonomous()) {
      const auto rec = fsm_.Handle(CampaignEvent::kResumeAutonomous);
      if (!rec.accepted) {
        res.ok = false;
        res.status_code = 409;
        res.error_code = "INVALID_STATE_TRANSITION";
        res.detail = "Cannot resume autonomous mode from current state.";
        res.snapshot = SnapshotStatus();
        prom.set_value(std::move(res));
        return;
      }
      last_error_.clear();
      v2_manual_authority_ = false;
      if (core_) {
        muon::v1::ReleaseAuthorityRequest rel;
        rel.set_authority_token(core_->SnapshotStatechart().authority_detail.authority_token);
        rel.set_reason(req.reason);
        (void)core_->ReleaseAuthority(rel, "operator");
      }
      RefreshSnapshot();
      EmitEvent("muon.instrument.mode_changed",
                "info",
                "Resumed autonomous mode",
                Json{{"mode", "autonomous"}, {"reason", req.reason}}.dump());
      ScheduleTick(std::chrono::milliseconds(10));
    }
    res.ok = true;
    res.status_code = 200;
    res.snapshot = SnapshotStatus();
    prom.set_value(std::move(res));
  });
  return fut.get();
}

ControlActionResult InstrumentCoordinator::RequestSafetyPreempt(const std::string& verb,
                                                                const std::string& issued_by,
                                                                const std::string& reason) {
  std::promise<ControlActionResult> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, verb, issued_by, reason, &prom]() {
    ControlActionResult res{};
    bool hard_shutdown = false;
    if (verb == "abort" || verb == "SAFETY_PREEMPTION_ABORT") {
      hard_shutdown = true;
    } else if (verb.empty() || verb == "safe_standby" || verb == "SAFETY_PREEMPTION_SAFE_STANDBY") {
      hard_shutdown = false;
    } else {
      res.ok = false;
      res.status_code = 400;
      res.error_code = "INVALID_SAFETY_VERB";
      res.detail = "Safety verb must be safe_standby or abort.";
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }

    CancelManualAutoRevert();
    tick_timer_.cancel();
    lease_timer_.cancel();
    // Force explicit operator safety preemption to dispatch downward HV/LV/DAQ cutoffs
    // even if a previous interlock with the same reason was already latched.
    safety_reason_.clear();
    const std::string actor = issued_by.empty() ? std::string{"operator"} : issued_by;
    const std::string detail =
        reason.empty() ? ("issued_by=" + actor) : ("issued_by=" + actor + "; " + reason);
    TriggerSafetyPreemption(hard_shutdown ? "operator_abort" : "operator_safe_standby",
                            hard_shutdown, detail);
    ReleaseLeaseIfHeld();
    RefreshSnapshot();

    res.ok = true;
    res.status_code = 200;
    res.detail = hard_shutdown ? "Emergency abort preemption executed"
                               : "Safe standby preemption executed";
    res.snapshot = SnapshotStatus();
    prom.set_value(std::move(res));
  });
  return fut.get();
}

ControlActionResult InstrumentCoordinator::RequestSafetyAck(const SafetyAckRequest& req) {
  std::promise<ControlActionResult> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, req, &prom]() {
    ControlActionResult res{};
    // Non-blocking: reads the poller's latest freshness-evaluated snapshot (no domain HTTP here).
    const auto assessment = AssessHazards(poller_ ? poller_->Snapshot() : StationSnapshot{});
    const auto effective = SelectEffectiveHazard(assessment);
    if (effective.has_value()) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "HAZARD_STILL_ACTIVE";
      res.detail = "Cannot clear safety interlock; hazard still present: " + effective->key +
                   (effective->detail.empty() ? "" : " (" + effective->detail + ")");
      RefreshSnapshot();
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }

    if (domains_.vibration_internal) {
      auto* vi = domains_.vibration_internal.get();
      const std::string reason = req.reason.empty() ? "operator_ack" : req.reason;
      DispatchDomainCommand([vi, reason]() { (void)vi->AckShock(reason); });
    }
    const auto rec = fsm_.Handle(CampaignEvent::kSafetyAckReset);
    safety_reason_.clear();
    last_error_.clear();
    if (core_) {
      // 1-release v1 compat shim chains two-step SafetyAck -> FaultReset inside core.
      muon::v1::SafetyAckRequest sa;
      sa.set_reason(req.reason);
      (void)core_->SafetyAck(sa, "operator");
      muon::v1::FaultResetRequest fr;
      fr.set_reason(req.reason);
      (void)core_->FaultReset(fr, "operator");
    }
    RefreshSnapshot();
    EmitEvent("muon.instrument.safety_acknowledged",
              "info",
              rec.accepted ? rec.summary : "Safety already normal",
              Json{{"reason", req.reason}}.dump());
    res.ok = true;
    res.status_code = 200;
    res.snapshot = SnapshotStatus();
    prom.set_value(std::move(res));
  });
  return fut.get();
}

ControlActionResult InstrumentCoordinator::RequestSafetyBypass(const SafetyBypassRequest& req) {
  std::promise<ControlActionResult> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, req, &prom]() {
    ControlActionResult res{};
    const auto val = SafetySupervisorService::ValidateBypassRequest(req);
    if (!val.ok) {
      res.ok = false;
      res.status_code = 400;
      res.error_code = val.error_code;
      res.detail = val.detail;
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }

    if (req.ttl_seconds == 0U) {
      CancelMaintenanceBypass();
      if (poller_) {
        const auto a = AssessHazards(poller_->Snapshot());
        const auto eff = SelectEffectiveHazard(a);
        if (eff.has_value()) {
          TriggerSafetyPreemption(eff->key, eff->hard_shutdown, eff->detail);
        }
      }
    } else {
      ArmMaintenanceBypass(req.ttl_seconds, req.reason, req.operator_id, req.scope);
      const std::uint32_t ttl = req.ttl_seconds;
      const std::string audited_reason =
          req.operator_id + (req.reason.empty() ? "" : (": " + req.reason));
      const bool allow_pose_tare = SafetySupervisorService::ScopeContains(req.scope, "pose_tare");
      const bool allow_domain_ops =
          SafetySupervisorService::ScopeContains(req.scope, "maintenance_domain_ops");
      auto* lv = allow_domain_ops ? domains_.lv.get() : nullptr;
      auto* hv = allow_domain_ops ? domains_.hv.get() : nullptr;
      auto* gas = allow_domain_ops ? domains_.gas.get() : nullptr;
      auto* pose = allow_pose_tare ? domains_.pose.get() : nullptr;
      if (lv || hv || gas || pose) {
        DispatchDomainCommand([lv, hv, gas, pose, ttl, audited_reason]() {
          if (lv) (void)lv->SetMaintenanceBypass(ttl, audited_reason);
          if (hv) (void)hv->SetMaintenanceBypass(ttl, audited_reason);
          if (gas) (void)gas->SetMaintenanceBypass(ttl, audited_reason);
          if (pose) (void)pose->SetMaintenanceBypass(ttl, audited_reason);
        });
      }
    }

    RefreshSnapshot();
    res.ok = true;
    res.status_code = 200;
    res.snapshot = SnapshotStatus();
    prom.set_value(std::move(res));
  });
  return fut.get();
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
    std::promise<PrepOutcome> prep_prom;
    auto prep_fut = prep_prom.get_future();
    asio::post(strand_, [this, req, &prep_prom]() {
      PrepOutcome po{};
      if (shutting_down_) {
        po.early.ok = false;
        po.early.status_code = 409;
        po.early.error_code = "SHUTTING_DOWN";
        po.early.detail = "Coordinator is shutting down.";
        po.early.snapshot = SnapshotStatus();
        prep_prom.set_value(std::move(po));
        return;
      }
      if (fsm_.is_safety_tripped()) {
        po.early.ok = false;
        po.early.status_code = 409;
        po.early.error_code = "SAFETY_INTERLOCKED";
        po.early.detail = "Cannot run calibration while SafetySupervisor is interlocked (" +
                          safety_reason_ + ").";
        po.early.snapshot = SnapshotStatus();
        prep_prom.set_value(std::move(po));
        return;
      }
      if (!fsm_.is_autonomous()) {
        po.early.ok = false;
        po.early.status_code = 409;
        po.early.error_code = "INVALID_STATE_TRANSITION";
        po.early.detail = "Cannot trigger calibration outside autonomous campaign mode.";
        po.early.snapshot = SnapshotStatus();
        prep_prom.set_value(std::move(po));
        return;
      }
      po.proceed = true;
      po.base_geom_epoch = geometry_epoch_id_;
      po.areq.input_path = options_.daq_output_dir;
      po.areq.conditions_db_dir = options_.conditions_db_dir;
      po.areq.contracts_dir = options_.contracts_dir;
      po.areq.trigger_reason = alignment_recalib_needed_ && !alignment_recalib_reason_.empty()
                                   ? alignment_recalib_reason_
                                   : std::string("manual_calibration");
      po.areq.publish_conditions = true;
      prep_prom.set_value(std::move(po));
    });
    auto prep = prep_fut.get();
    if (!prep.proceed) {
      return prep.early;
    }

    // Execute alignment subprocess/runner OFF-STRAND so SafetySupervisor never blocks!
    AlignmentCalibResult ares{};
    if (calib_runner_) {
      ares = calib_runner_->RunAlignment(prep.areq);
    } else {
      ares.ok = true;
      ares.shadow_canary_passed = true;
      ares.geometry_epoch_id = prep.base_geom_epoch + 1U;
    }

    std::promise<ControlActionResult> fin_prom;
    auto fin_fut = fin_prom.get_future();
    asio::post(strand_, [this, ares = std::move(ares), &fin_prom]() {
      ControlActionResult res{};
      if (!ares.ok) {
        res.ok = false;
        res.status_code = 500;
        res.error_code = "ALIGNMENT_CALIBRATION_FAILED";
        res.detail = ares.error.empty() ? "Alignment calibration failed" : ares.error;
        res.snapshot = SnapshotStatus();
        fin_prom.set_value(std::move(res));
        return;
      }
      geometry_epoch_id_ = std::max(geometry_epoch_id_, ares.geometry_epoch_id);
      alignment_recalib_needed_ = false;
      alignment_recalib_reason_.clear();
      RefreshSnapshot();
      EmitEvent("muon.instrument.alignment_calibrated", "info",
                "Detector alignment calibration completed (geometry_epoch_id=" +
                    std::to_string(geometry_epoch_id_) + ")",
                Json{{"geometry_epoch_id", geometry_epoch_id_},
                     {"shadow_canary_passed", ares.shadow_canary_passed},
                     {"published", ares.published}}
                    .dump());
      res.ok = true;
      res.status_code = 200;
      res.snapshot = SnapshotStatus();
      fin_prom.set_value(std::move(res));
    });
    return fin_fut.get();
  }

  std::promise<ControlActionResult> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, req, kind, &prom]() {
    ControlActionResult res{};
    if (shutting_down_) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "SHUTTING_DOWN";
      res.detail = "Coordinator is shutting down.";
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }
    if (fsm_.is_safety_tripped()) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "SAFETY_INTERLOCKED";
      res.detail = "Cannot run calibration while SafetySupervisor is interlocked (" +
                   safety_reason_ + ").";
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }
    if (!fsm_.is_autonomous()) {
      res.ok = false;
      res.status_code = 409;
      res.error_code = "INVALID_STATE_TRANSITION";
      res.detail = "Cannot trigger calibration outside autonomous campaign mode.";
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }
    if (req.has_k_sigma && std::isfinite(req.k_sigma) && req.k_sigma > 0.0) {
      config_.thresholds.k_sigma = req.k_sigma;
    }
    if (req.has_duration_s && req.duration_s > 0U) {
      config_.baseline_schedule.duration_seconds = req.duration_s;
    }
    if (fsm_.lifecycle() == CampaignLifecycleState::kCalibrating ||
        fsm_.lifecycle() == CampaignLifecycleState::kBootstrap) {
      EmitEvent("muon.instrument.calibration_requested",
                "info",
                "Calibration cycle already in progress (" + kind + ")");
      res.ok = true;
      res.status_code = 200;
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }
    if (fsm_.lifecycle() == CampaignLifecycleState::kRunningPhysics) {
      StopDaqIfRunning();
      calib_capture_running_ = false;
      const auto rec = fsm_.Handle(CampaignEvent::kCalibrationDue);
      if (!rec.accepted) {
        res.ok = false;
        res.status_code = 409;
        res.error_code = "INVALID_STATE_TRANSITION";
        res.detail = "Failed to enter calibrating state";
        res.snapshot = SnapshotStatus();
        prom.set_value(std::move(res));
        return;
      }
      RefreshSnapshot();
      EmitEvent("muon.instrument.calibration_requested",
                "info",
                "Operator triggered on-demand calibration (" + kind + ")");
      ScheduleTick(std::chrono::milliseconds(10));
      res.ok = true;
      res.status_code = 200;
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }

    res.ok = false;
    res.status_code = 409;
    res.error_code = "INVALID_STATE_TRANSITION";
    res.detail = "Cannot trigger calibration from lifecycle state " +
                 std::string(CampaignStateMachine::ToString(fsm_.lifecycle()));
    res.snapshot = SnapshotStatus();
    prom.set_value(std::move(res));
  });
  return fut.get();
}

ControlActionResult InstrumentCoordinator::RequestPauseFromV2(
    muon::v1::PauseReason reason_kind,
    const std::string& reason) {
  std::promise<ControlActionResult> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, reason_kind, reason, &prom]() {
    ControlActionResult res{};
    if (fsm_.lifecycle() == CampaignLifecycleState::kIdle ||
        fsm_.lifecycle() == CampaignLifecycleState::kSafeFault) {
      res.ok = true;
      res.status_code = 200;
      res.snapshot = SnapshotStatus();
      prom.set_value(std::move(res));
      return;
    }
    if (reason_kind == muon::v1::PAUSE_REASON_MOTION) {
      (void)fsm_.Handle(CampaignEvent::kEnterMovingBackoff);
    } else if (reason_kind == muon::v1::PAUSE_REASON_EMI_RUNAWAY) {
      (void)fsm_.Handle(CampaignEvent::kEmiRunawayDetected);
    } else if (reason_kind == muon::v1::PAUSE_REASON_MICROPHONICS) {
      (void)fsm_.Handle(CampaignEvent::kEnterExcavatingBackoff);
    } else {
      operator_paused_ = true;
      tick_timer_.cancel();
    }
    if (core_owns_active_daq_run_) {
      paused_owned_coordinator_daq_ = true;
      StopDaqIfRunning();
    }
    RefreshSnapshot();
    res.ok = true;
    res.status_code = 200;
    res.detail = reason;
    res.snapshot = SnapshotStatus();
    prom.set_value(std::move(res));
  });
  return fut.get();
}

ControlActionResult InstrumentCoordinator::RequestResumeFromV2(const std::string& reason) {
  std::promise<ControlActionResult> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, reason, &prom]() {
    ControlActionResult res{};
    operator_paused_ = false;
    if (fsm_.lifecycle() == CampaignLifecycleState::kPausedMoving) {
      (void)fsm_.Handle(CampaignEvent::kExitMovingBackoff);
    } else if (fsm_.lifecycle() == CampaignLifecycleState::kPausedExcavating) {
      (void)fsm_.Handle(CampaignEvent::kExitExcavatingBackoff);
    }
    if (paused_owned_coordinator_daq_ && !fsm_.is_safety_tripped()) {
      paused_owned_coordinator_daq_ = false;
      std::string err;
      const std::string th_file =
          !active_threshold_file_.empty() ? active_threshold_file_ : lkg_threshold_file_;
      const std::string th_sha =
          !active_threshold_sha256_.empty() ? active_threshold_sha256_ : lkg_threshold_sha256_;
      if (!StartPhysicsWithThreshold(th_file, th_sha, "cosmic", err)) {
        last_error_ = err;
        (void)fsm_.Handle(CampaignEvent::kFatalFault);
        RefreshSnapshot();
        res.ok = false;
        res.status_code = 409;
        res.error_code = "DAQ_RESUME_FAILED";
        res.detail = err;
        res.snapshot = SnapshotStatus();
        prom.set_value(std::move(res));
        return;
      }
    }
    RefreshSnapshot();
    if (fsm_.is_autonomous()) {
      ScheduleTick(std::chrono::milliseconds(10));
    }
    res.ok = true;
    res.status_code = 200;
    res.detail = reason;
    res.snapshot = SnapshotStatus();
    prom.set_value(std::move(res));
  });
  return fut.get();
}

ControlActionResult InstrumentCoordinator::RequestFaultResetFromV2(const std::string& reason) {
  std::promise<ControlActionResult> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, reason, &prom]() {
    ControlActionResult res{};
    operator_paused_ = false;
    paused_owned_coordinator_daq_ = false;
    if (fsm_.lifecycle() == CampaignLifecycleState::kSafeFault) {
      (void)fsm_.Handle(CampaignEvent::kResetFromFault);
      safety_reason_.clear();
      last_error_.clear();
    }
    RefreshSnapshot();
    res.ok = true;
    res.status_code = 200;
    res.detail = reason;
    res.snapshot = SnapshotStatus();
    prom.set_value(std::move(res));
  });
  return fut.get();
}

void InstrumentCoordinator::SyncManualModeFromCore(bool manual,
                                                   std::uint32_t /*ttl_seconds*/,
                                                   const std::string&) {
  std::promise<void> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, manual, &prom]() {
    // Under v2 (ADR-023 / ADR-025), Authority is orthogonal to Lifecycle:
    // acquiring/releasing Operator or Maintenance authority NEVER transitions Idle -> Bootstrap
    // or tears down an active cosmic campaign; InstrumentCore::TickAuthorityTtl owns TTL expiry.
    CancelManualAutoRevert();
    v2_manual_authority_ = manual;
    if (!manual) {
      if (fsm_.lifecycle() == CampaignLifecycleState::kManualHold && !fsm_.is_safety_tripped()) {
        (void)fsm_.Handle(CampaignEvent::kStopCampaign);
      }
      if (operator_paused_) {
        operator_paused_ = false;
        if (paused_owned_coordinator_daq_ && !fsm_.is_safety_tripped()) {
          paused_owned_coordinator_daq_ = false;
          std::string err;
          const std::string th_file =
              !active_threshold_file_.empty() ? active_threshold_file_ : lkg_threshold_file_;
          const std::string th_sha =
              !active_threshold_sha256_.empty() ? active_threshold_sha256_ : lkg_threshold_sha256_;
          if (!StartPhysicsWithThreshold(th_file, th_sha, "cosmic", err)) {
            last_error_ = err;
          }
        }
      }
      if (fsm_.is_autonomous()) {
        ScheduleTick(std::chrono::milliseconds(10));
      }
    }
    RefreshSnapshot();
    prom.set_value();
  });
  fut.get();
}

void InstrumentCoordinator::SyncSafetyPreemptFromV2(const std::string& verb,
                                                    const std::string& issued_by,
                                                    const std::string& reason) {
  std::promise<void> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, verb, issued_by, reason, &prom]() {
    const bool hard_shutdown = (verb == "abort" || verb == "SAFETY_PREEMPTION_ABORT");
    operator_paused_ = false;
    paused_owned_coordinator_daq_ = false;
    core_owns_active_daq_run_ = false;
    CancelManualAutoRevert();
    tick_timer_.cancel();
    lease_timer_.cancel();
    ++safety_preemptions_executed_;
    safety_reason_ = hard_shutdown ? "operator_abort" : "operator_safe_standby";
    const std::string actor = issued_by.empty() ? std::string{"operator"} : issued_by;
    last_error_ = "Safety preemption: " + safety_reason_ + " (issued_by=" + actor +
                  (reason.empty() ? "" : "; " + reason) + ")";
    ++calib_job_gen_;
    calib_job_inflight_ = false;
    calib_capture_running_ = false;
    canary_running_ = false;
    (void)fsm_.Handle(hard_shutdown ? CampaignEvent::kSafetyShutdown
                                    : CampaignEvent::kSafetyInterlock);
    (void)fsm_.Handle(CampaignEvent::kFatalFault);
    std::lock_guard<std::mutex> lk(snapshot_mu_);
    RefreshSnapshotLocked();
    prom.set_value();
  });
  fut.get();
}

void InstrumentCoordinator::SyncSafetyAckOnlyFromV2(const std::string&) {
  std::promise<void> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, &prom]() {
    (void)fsm_.Handle(CampaignEvent::kSafetyClearOnly);
    safety_reason_.clear();
    std::lock_guard<std::mutex> lk(snapshot_mu_);
    RefreshSnapshotLocked();
    prom.set_value();
  });
  fut.get();
}

void InstrumentCoordinator::SyncSafetyBypassOnlyFromV2(const SafetyBypassRequest& req) {
  std::promise<void> prom;
  auto fut = prom.get_future();
  asio::post(strand_, [this, req, &prom]() {
    if (req.ttl_seconds == 0U) {
      CancelMaintenanceBypass();
    } else {
      ArmMaintenanceBypass(req.ttl_seconds, req.reason, req.operator_id, req.scope);
    }
    std::lock_guard<std::mutex> lk(snapshot_mu_);
    RefreshSnapshotLocked();
    prom.set_value();
  });
  fut.get();
}

void InstrumentCoordinator::Shutdown() {
  // Join poll/aggregator threads first (outside the strand) so no new snapshots are posted.
  if (poller_) {
    poller_->WaitDispatchIdle(std::chrono::milliseconds(3000));
    poller_->Stop();
  }
  auto do_teardown = [this]() {
    shutting_down_ = true;
    ++calib_job_gen_;
    calib_job_inflight_ = false;
    operator_paused_ = false;
    paused_owned_coordinator_daq_ = false;
    CancelManualAutoRevert();
    CancelMaintenanceBypass();
    tick_timer_.cancel();
    lease_timer_.cancel();
    if (core_owns_active_daq_run_) {
      const auto rec = fsm_.Handle(CampaignEvent::kStopCampaign);
      HandleTeardownFromTransition(rec);
      StopDaqIfRunning();
    }
    ReleaseLeaseIfHeld();
    conditions_bridge_.Close();
    RefreshSnapshot();
  };
  if (io_ctx_.stopped()) {
    do_teardown();
  } else {
    std::promise<void> prom;
    auto fut = prom.get_future();
    asio::post(strand_, [&do_teardown, &prom]() {
      do_teardown();
      prom.set_value();
    });
    fut.get();
  }
  // Join any in-flight off-strand calibration worker outside the strand (no deadlock).
  JoinCalibWorker();
  if (core_) {
    core_->Shutdown();
  }
}

void InstrumentCoordinator::ScheduleTick(std::chrono::milliseconds delay) {
  if (shutting_down_) {
    return;
  }
  tick_timer_.expires_after(delay);
  tick_timer_.async_wait([this](const asio::error_code& ec) {
    if (ec || shutting_down_) {
      return;
    }
    OnTick();
  });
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

bool InstrumentCoordinator::IsHazardBypassed(const ActiveHazard& h) const noexcept {
  return SafetySupervisorService::IsHazardBypassed(h, maintenance_bypass_active_,
                                                   maintenance_bypass_scope_);
}

std::optional<ActiveHazard> InstrumentCoordinator::SelectEffectiveHazard(
    const HazardAssessment& assessment) const {
  return SafetySupervisorService::SelectEffectiveHazard(assessment, maintenance_bypass_active_,
                                                        maintenance_bypass_scope_);
}

void InstrumentCoordinator::OnStationSnapshot(const StationSnapshot& snap) {
  if (shutting_down_) {
    return;
  }
  latest_snapshot_ = snap;

  // 1. World-state blackboard (online == fresh).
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
      EmitEvent("muon.instrument.alignment_recalibration_needed", "warning",
                "Mechanical shock detected; alignment verification staged (" +
                    std::string(ToString(config_.alignment_policy)) + ")",
                Json{{"trigger_reason", "post_shock_settled"},
                     {"alignment_policy", ToString(config_.alignment_policy)},
                     {"geometry_epoch_id", geometry_epoch_id_}}
                    .dump());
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
      EmitEvent("muon.instrument.alignment_recalibration_needed", "warning",
                "Pose tilt shift detected; alignment verification staged (" +
                    std::string(ToString(config_.alignment_policy)) + ")",
                Json{{"trigger_reason", "pose_shift_settled"},
                     {"alignment_policy", ToString(config_.alignment_policy)},
                     {"geometry_epoch_id", geometry_epoch_id_}}
                    .dump());
    }
    prev_pose_tilt_shifted_ = world_domains_.pose_tilt_shifted;
  }
  if (snap.dqm.configured && snap.dqm.fresh) {
    const bool dqm_recalib = (snap.dqm.value.live_qc_usability_status == "RECALIBRATION_NEEDED");
    if (dqm_recalib && !prev_dqm_recalib_needed_ &&
        config_.alignment_policy != AlignmentPolicy::kManualOnly) {
      alignment_recalib_needed_ = true;
      if (alignment_recalib_reason_.empty()) {
        alignment_recalib_reason_ = "qc_recalibration_needed";
      }
      EmitEvent("muon.instrument.alignment_recalibration_needed", "warning",
                "Live Muon::Qc reported RECALIBRATION_NEEDED; alignment verification staged (" +
                    std::string(ToString(config_.alignment_policy)) + ")",
                Json{{"trigger_reason", alignment_recalib_reason_},
                     {"usability_status", snap.dqm.value.live_qc_usability_status},
                     {"alignment_policy", ToString(config_.alignment_policy)},
                     {"geometry_epoch_id", geometry_epoch_id_}}
                    .dump());
    }
    prev_dqm_recalib_needed_ = dqm_recalib;
  }

  // 2. Orthogonal OperationalContext sync from fresh muon_regimed state.
  if (world_domains_.regimed_online) {
    const auto& ctx = snap.context.value;
    regime_label_ = ctx.regime_label;
    context_origin_tier_ = ctx.origin_tier;
    context_disagreement_ = ctx.disagreement_active;
    if (ctx.has_ring_no) {
      world_domains_.has_ring_no = true;
      world_domains_.ring_no = ctx.ring_no;
    }
    if (ctx.noise_level != fsm_.noise_level()) {
      CampaignEvent nev = CampaignEvent::kNoiseQuiet;
      if (ctx.noise_level == ContextNoiseLevel::kElevatedCoherent) {
        nev = CampaignEvent::kNoiseElevatedCoherent;
      } else if (ctx.noise_level == ContextNoiseLevel::kExtreme) {
        nev = CampaignEvent::kNoiseExtreme;
      }
      const auto rec = fsm_.Handle(nev);
      if (rec.accepted) {
        EmitEvent("muon.instrument.regime_changed",
                  ctx.noise_level == ContextNoiseLevel::kQuiet ? "info" : "warning",
                  "Operational context noise switched to " +
                      std::string(CampaignStateMachine::ToString(ctx.noise_level)),
                  Json{{"noise_level", std::string(CampaignStateMachine::ToString(ctx.noise_level))},
                       {"regime_label", ctx.regime_label},
                       {"origin_tier", ctx.origin_tier}}
                      .dump());
        if (conditions_bridge_.IsOpen()) {
          ContextIntervalBridgeRecord irec{};
          irec.campaign_id = options_.campaign_id;
          irec.revision = 1;
          irec.noise_level = std::string(CampaignStateMachine::ToString(ctx.noise_level));
          irec.motion_state = std::string(CampaignStateMachine::ToString(ctx.motion_state));
          irec.regime_label = ctx.regime_label;
          irec.confidence = ctx.confidence;
          irec.origin_tier = ctx.origin_tier;
          irec.start_utc_ns = (ctx.observed_utc_ns > 0) ? ctx.observed_utc_ns : snap.taken_utc_ns;
          std::string sha, err;
          std::string run_id;
          {
            std::lock_guard<std::mutex> lk(bridge_mu_);
            run_id = bridge_run_id_;
          }
          (void)conditions_bridge_.RecordContextInterval(irec, run_id, sha, err);
        }
      }
    }
    if (ctx.motion_state != fsm_.motion_state()) {
      (void)fsm_.Handle(ctx.motion_state == ContextMotionState::kMoving
                            ? CampaignEvent::kMotionMoving
                            : CampaignEvent::kMotionStationary);
    }
  }

  // 3. Hazard + staleness supervision (ADR-018 P0-4: non-bypassable hazards always preempt).
  const auto a = AssessHazards(snap);
  degraded_detail_ = JoinStrings(a.degraded, ", ");
  const auto eff = SelectEffectiveHazard(a);
  if (core_) {
    muon::instrument_core::StationHealthObservation obs{};
    obs.observed_utc_ns = snap.taken_utc_ns;
    obs.cycle = snap.cycle;
    obs.dispatch_domain_safety = false;
    for (const auto& h : a.hazards) {
      obs.hazards.push_back(muon::instrument_core::ActiveHazardInfo{
          h.key, h.detail, h.hard_shutdown, h.bypassable});
    }
    obs.degraded_domains = a.degraded;
    obs.context_noise_level = std::string(CampaignStateMachine::ToString(fsm_.noise_level()));
    obs.context_motion_state = std::string(CampaignStateMachine::ToString(fsm_.motion_state()));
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
    core_->OnStationObservation(obs);
  }
  if (eff.has_value()) {
    TriggerSafetyPreemption(eff->key, eff->hard_shutdown, eff->detail);
  } else if (!fsm_.is_safety_tripped()) {
    if (!a.degraded.empty() && fsm_.safety() == SafetySupervisorState::kNormal) {
      const auto rec = fsm_.Handle(CampaignEvent::kSafetyDegrade);
      if (rec.accepted) {
        EmitEvent("muon.instrument.safety_degraded", "warning",
                  "Optional station domain(s) stale or unreachable: " + degraded_detail_,
                  Json{{"degraded", a.degraded}}.dump());
      }
    } else if (a.degraded.empty() && fsm_.safety() == SafetySupervisorState::kDegraded) {
      const auto rec = fsm_.Handle(CampaignEvent::kSafetyNormal);
      if (rec.accepted) {
        EmitEvent("muon.instrument.safety_recovered", "info",
                  "All configured station domains fresh again");
      }
    }
  }
  RefreshSnapshot();
}

void InstrumentCoordinator::TriggerSafetyPreemption(const std::string& reason,
                                                    bool hard_shutdown,
                                                    const std::string& detail) {
  const bool already_tripped = fsm_.is_safety_tripped() && (safety_reason_ == reason);
  safety_reason_ = reason;
  last_error_ = "Safety preemption: " + reason + (detail.empty() ? "" : " (" + detail + ")");

  const auto rec =
      fsm_.Handle(hard_shutdown ? CampaignEvent::kSafetyShutdown : CampaignEvent::kSafetyInterlock);

  // ALWAYS dispatch downward HV/LV safety cutoffs FIRST (non-blocking via poller command queue)
  // before any DAQ HTTP teardown so a slow/hung muon_daqd can NEVER delay HV safing!
  if (!already_tripped) {
    ++safety_preemptions_executed_;
    auto* hv = domains_.hv.get();
    auto* lv = domains_.lv.get();
    DispatchDomainCommand([hv, lv, reason, hard_shutdown]() {
      if (hv) {
        if (hard_shutdown) {
          (void)hv->Abort(reason);
        } else {
          (void)hv->SafeStandby(reason);
        }
      }
      if (hard_shutdown && lv) {
        (void)lv->SafeStandby(reason);
      }
    });
  }

  HandleTeardownFromTransition(rec);

  if (!already_tripped) {
    if (rec.active_exits_triggered == 0U) {
      StopDaqIfRunning();
    }
    if (core_) {
      muon::v1::SafetyCommandRequest scmd;
      scmd.set_verb(hard_shutdown ? muon::v1::SAFETY_PREEMPTION_ABORT
                                  : muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
      scmd.set_issued_by("safety_supervisor");
      scmd.set_reason(detail.empty() ? reason : detail);
      // Update core statechart + journal without duplicate domain RPCs.
      muon::instrument_core::StationHealthObservation obs{};
      obs.dispatch_domain_safety = false;
      obs.hazards.push_back(muon::instrument_core::ActiveHazardInfo{reason, detail, hard_shutdown, false});
      core_->OnStationObservation(obs);
    }
    EmitEvent("muon.instrument.safety_preempted",
              "critical",
              "SafetySupervisor preempted station (" + reason + ")",
              Json{{"reason", reason},
                   {"detail", detail},
                   {"hard_shutdown", hard_shutdown},
                   {"safety_state", std::string(CampaignStateMachine::ToString(fsm_.safety()))},
                   {"lifecycle", std::string(CampaignStateMachine::ToString(fsm_.lifecycle()))}}
                  .dump());
  }
}

void InstrumentCoordinator::ScheduleLeaseRenew() {
  if (shutting_down_ || !lease_held_) {
    return;
  }
  const std::uint32_t ttl_s = std::max<std::uint32_t>(10U, config_.control_lease.lease_ttl_seconds);
  const auto renew_period = std::chrono::seconds(std::max<std::uint32_t>(3U, ttl_s / 3U));
  lease_timer_.expires_after(renew_period);
  lease_timer_.async_wait([this](const asio::error_code& ec) {
    if (ec || shutting_down_ || !lease_held_) {
      return;
    }
    OnLeaseRenew();
  });
}

void InstrumentCoordinator::OnLeaseRenew() {
  if (!daq_client_ || !lease_held_) {
    return;
  }
  const auto res = daq_client_->RenewLease(
      lease_id_, static_cast<double>(config_.control_lease.lease_ttl_seconds));
  if (!res.ok) {
    const auto acq = daq_client_->AcquireLease(
        options_.instance_id, static_cast<double>(config_.control_lease.lease_ttl_seconds),
        lease_id_);
    if (acq.ok) {
      lease_id_ = acq.lease_id;
      lease_held_ = true;
    } else if (acq.locked_by_other) {
      lease_held_ = false;
      lease_id_.clear();
      last_error_ = "DAQ control lease preempted: " + acq.error;
      EmitEvent("muon.instrument.lease_lost", "critical", last_error_);
      const auto rec = fsm_.Handle(CampaignEvent::kFatalFault);
      HandleTeardownFromTransition(rec);
      RefreshSnapshot();
      return;
    }
  }
  ScheduleLeaseRenew();
}

void InstrumentCoordinator::ArmManualAutoRevert(std::uint32_t seconds) {
  manual_auto_revert_armed_ = true;
  manual_revert_deadline_ = std::chrono::steady_clock::now() + std::chrono::seconds(seconds);
  manual_revert_timer_.expires_after(std::chrono::seconds(seconds));
  manual_revert_timer_.async_wait([this](const asio::error_code& ec) {
    if (ec || shutting_down_) {
      return;
    }
    manual_auto_revert_armed_ = false;
    if (fsm_.lifecycle() == CampaignLifecycleState::kManualHold && !fsm_.is_safety_tripped()) {
      const auto rec = fsm_.Handle(CampaignEvent::kResumeAutonomous);
      if (rec.accepted) {
        if (core_) {
          muon::v1::ReleaseAuthorityRequest rel;
          rel.set_authority_token(core_->SnapshotStatechart().authority_detail.authority_token);
          rel.set_reason("manual_auto_revert");
          (void)core_->ReleaseAuthority(rel, "auto_revert");
        }
        RefreshSnapshot();
        EmitEvent("muon.instrument.manual_auto_reverted",
                  "warning",
                  "Manual hold auto-revert timer expired; resuming autonomous mode");
        ScheduleTick(std::chrono::milliseconds(10));
      }
    }
  });
}

void InstrumentCoordinator::CancelManualAutoRevert() {
  manual_auto_revert_armed_ = false;
  manual_revert_timer_.cancel();
}

void InstrumentCoordinator::ArmMaintenanceBypass(std::uint32_t ttl_seconds,
                                                 const std::string& reason,
                                                 const std::string& operator_id,
                                                 const std::vector<std::string>& scope) {
  maintenance_bypass_active_ = true;
  maintenance_bypass_reason_ = reason;
  maintenance_bypass_operator_id_ = operator_id;
  maintenance_bypass_scope_ = scope;
  bypass_deadline_ = std::chrono::steady_clock::now() + std::chrono::seconds(ttl_seconds);
  bypass_timer_.expires_after(std::chrono::seconds(ttl_seconds));
  EmitEvent("muon.instrument.maintenance_bypass_armed",
            "warning",
            "Armed scoped TTL maintenance bypass by " + operator_id,
            Json{{"ttl_seconds", ttl_seconds},
                 {"reason", reason},
                 {"operator_id", operator_id},
                 {"scope", scope}}
                .dump());
  bypass_timer_.async_wait([this](const asio::error_code& ec) {
    if (ec || shutting_down_) {
      return;
    }
    maintenance_bypass_active_ = false;
    maintenance_bypass_reason_.clear();
    maintenance_bypass_operator_id_.clear();
    maintenance_bypass_scope_.clear();
    EmitEvent("muon.instrument.maintenance_bypass_expired",
              "warning",
              "Maintenance bypass TTL expired; re-evaluating station safety");
    if (poller_) {
      const auto a = AssessHazards(poller_->Snapshot());
      const auto eff = SelectEffectiveHazard(a);
      if (eff.has_value()) {
        TriggerSafetyPreemption(eff->key, eff->hard_shutdown, eff->detail);
      }
    }
    RefreshSnapshot();
  });
}

void InstrumentCoordinator::CancelMaintenanceBypass() {
  maintenance_bypass_active_ = false;
  maintenance_bypass_reason_.clear();
  maintenance_bypass_operator_id_.clear();
  maintenance_bypass_scope_.clear();
  bypass_timer_.cancel();
}

void InstrumentCoordinator::EmitEvent(const std::string& type,
                                      const std::string& severity,
                                      const std::string& message,
                                      const std::string& data_json) {
  if (!server_) {
    return;
  }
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

void InstrumentCoordinator::RefreshSnapshotLocked() {
  snapshot_.instance_id = options_.instance_id;
  snapshot_.machine_id = options_.topology.machine_id;
  snapshot_.campaign_id = options_.campaign_id;
  snapshot_.safety = fsm_.safety();
  snapshot_.lifecycle = fsm_.lifecycle();
  snapshot_.regime = fsm_.regime();
  snapshot_.noise_level = fsm_.noise_level();
  snapshot_.motion_state = fsm_.motion_state();
  snapshot_.regime_label = regime_label_;
  snapshot_.context_origin_tier = context_origin_tier_;
  snapshot_.context_disagreement = context_disagreement_;

  if (v2_manual_authority_ || fsm_.lifecycle() == CampaignLifecycleState::kManualHold) {
    snapshot_.mode = "manual";
  } else if (fsm_.is_autonomous()) {
    snapshot_.mode = "autonomous";
  } else if (fsm_.lifecycle() == CampaignLifecycleState::kSafeFault) {
    snapshot_.mode = "fault";
  } else {
    snapshot_.mode = "idle";
  }

  if (fsm_.is_safety_tripped() || fsm_.lifecycle() == CampaignLifecycleState::kSafeFault) {
    snapshot_.health = "fault";
  } else if (fsm_.safety() == SafetySupervisorState::kDegraded || operator_paused_ ||
             fsm_.lifecycle() == CampaignLifecycleState::kEmiBackoff ||
             fsm_.lifecycle() == CampaignLifecycleState::kRollbackPending ||
             fsm_.lifecycle() == CampaignLifecycleState::kPausedExcavating ||
             fsm_.lifecycle() == CampaignLifecycleState::kPausedMoving) {
    snapshot_.health = "degraded";
  } else {
    snapshot_.health = "ok";
  }

  snapshot_.lease_held = lease_held_;
  snapshot_.lease_id = lease_id_;
  snapshot_.manual_auto_revert_armed = manual_auto_revert_armed_;
  snapshot_manual_revert_deadline_ = manual_revert_deadline_;
  snapshot_.maintenance_bypass_active = maintenance_bypass_active_;
  snapshot_bypass_deadline_ = bypass_deadline_;
  snapshot_.maintenance_bypass_reason = maintenance_bypass_reason_;
  snapshot_.maintenance_bypass_operator_id = maintenance_bypass_operator_id_;
  snapshot_.maintenance_bypass_scope = maintenance_bypass_scope_;
  snapshot_.safety_reason = safety_reason_;

  snapshot_.hardware_threshold_policy = config_.hardware_threshold_policy;
  snapshot_.threshold_epoch_id = threshold_epoch_id_;
  snapshot_.geometry_epoch_id = geometry_epoch_id_;
  snapshot_.current_run_id = current_run_id_;
  snapshot_.alignment_recalib_needed = alignment_recalib_needed_;
  snapshot_.alignment_recalib_reason = alignment_recalib_reason_;
  snapshot_.active_threshold_sha256 = active_threshold_sha256_;
  snapshot_.active_threshold_file = active_threshold_file_;
  snapshot_.lkg_threshold_sha256 = lkg_threshold_sha256_;
  snapshot_.lkg_threshold_file = lkg_threshold_file_;
  snapshot_.last_baseline_run_id = last_baseline_run_id_;
  snapshot_.last_baseline_sha256 = last_baseline_sha256_;
  snapshot_.last_error = last_error_;

  snapshot_.feedback_blanked = latest_feedback_.blanking_active;
  snapshot_.feedback_ewma_rate_hz = latest_feedback_.slow_ewma_rate_hz;
  snapshot_.feedback_cusum_pos = latest_feedback_.cusum_pos;
  snapshot_.feedback_cusum_neg = latest_feedback_.cusum_neg;
  snapshot_.feedback_slow_drift_flagged = latest_feedback_.slow_drift_flagged;
  snapshot_.feedback_blank_epochs = feedback_.blank_epochs_triggered();

  snapshot_.gas_gain_iovs_written = conditions_bridge_.gas_gain_iovs_written();
  snapshot_.attitude_iovs_written = conditions_bridge_.attitude_iovs_written();
  snapshot_.extrinsics_iovs_written = conditions_bridge_.extrinsics_iovs_written();
  snapshot_.context_iovs_written = conditions_bridge_.context_iovs_written();

  snapshot_.baselines_completed = baselines_completed_;
  snapshot_.baselines_deferred_excavating = baselines_deferred_excavating_;
  snapshot_.canaries_passed = canaries_passed_;
  snapshot_.canaries_failed = canaries_failed_;
  snapshot_.rollbacks_executed = rollbacks_executed_;
  snapshot_.safety_preemptions_executed = safety_preemptions_executed_;
  snapshot_.hot_strips_masked_runtime = runtime_hot_mask_.size();
  snapshot_.transitions_total = fsm_.transition_count();
  snapshot_.latest_trigger_rate_1s_hz = latest_rate_1s_hz_;
  snapshot_.latest_trigger_rate_10s_hz = latest_rate_10s_hz_;
  snapshot_.domains = world_domains_;
  snapshot_.domains.degraded_detail = degraded_detail_;
}

void InstrumentCoordinator::RefreshSnapshot() {
  {
    std::lock_guard<std::mutex> lk(snapshot_mu_);
    RefreshSnapshotLocked();
  }
  if (core_) {
    core_->SyncEpochAndRunMetadata(threshold_epoch_id_, geometry_epoch_id_, current_run_id_);
    const bool skip_lc_sync =
        (fsm_.lifecycle() == CampaignLifecycleState::kManualHold) ||
        (fsm_.lifecycle() == CampaignLifecycleState::kIdle && core_->has_active_core_recipe());
    if (!skip_lc_sync) {
      muon::v1::LifecycleState v2_lc = muon::v1::LIFECYCLE_STATE_IDLE;
      std::vector<muon::v1::PauseReason> preasons;
      switch (fsm_.lifecycle()) {
        case CampaignLifecycleState::kIdle:
          v2_lc = muon::v1::LIFECYCLE_STATE_IDLE;
          break;
        case CampaignLifecycleState::kBootstrap:
          v2_lc = muon::v1::LIFECYCLE_STATE_PREPARING;
          break;
        case CampaignLifecycleState::kCalibrating:
          v2_lc = muon::v1::LIFECYCLE_STATE_CALIBRATING;
          break;
        case CampaignLifecycleState::kCanaryVerify:
          v2_lc = muon::v1::LIFECYCLE_STATE_VERIFYING;
          break;
        case CampaignLifecycleState::kRollbackPending:
          v2_lc = muon::v1::LIFECYCLE_STATE_ROLLING_BACK;
          break;
        case CampaignLifecycleState::kRunningPhysics:
          v2_lc = muon::v1::LIFECYCLE_STATE_ACQUIRING;
          break;
        case CampaignLifecycleState::kPausedExcavating:
          v2_lc = muon::v1::LIFECYCLE_STATE_PAUSED;
          preasons.push_back(muon::v1::PAUSE_REASON_MICROPHONICS);
          break;
        case CampaignLifecycleState::kPausedMoving:
          v2_lc = muon::v1::LIFECYCLE_STATE_PAUSED;
          preasons.push_back(muon::v1::PAUSE_REASON_MOTION);
          break;
        case CampaignLifecycleState::kEmiBackoff:
          v2_lc = muon::v1::LIFECYCLE_STATE_PAUSED;
          preasons.push_back(muon::v1::PAUSE_REASON_EMI_RUNAWAY);
          break;
        case CampaignLifecycleState::kManualHold:
          break;
        case CampaignLifecycleState::kSafeFault:
          v2_lc = muon::v1::LIFECYCLE_STATE_FAULT;
          break;
      }
      if (operator_paused_ && v2_lc != muon::v1::LIFECYCLE_STATE_IDLE &&
          v2_lc != muon::v1::LIFECYCLE_STATE_FAULT) {
        v2_lc = muon::v1::LIFECYCLE_STATE_PAUSED;
        preasons.push_back(muon::v1::PAUSE_REASON_OPERATOR);
      }
      core_->SyncObservedLifecycle(
          v2_lc,
          options_.active_recipe.empty() ? std::string{"continuous_campaign"}
                                         : options_.active_recipe,
          std::string(CampaignStateMachine::ToString(fsm_.lifecycle())),
          "coordinator_phase", current_run_id_, preasons, last_error_);
    }
  }
  if (server_ != nullptr) {
    server_->PublishCurrentState();
  }
}

}  // namespace muon::instrument
