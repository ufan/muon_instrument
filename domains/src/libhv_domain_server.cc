#include "muon/domains/domain_server.hh"
#include "muon/instrument/http_client.hh"

#include <atomic>
#include <chrono>
#include <ctime>
#include <iomanip>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wpedantic"
#pragma GCC diagnostic ignored "-Wshadow"
#endif
#include <hv/EventLoop.h>
#include <hv/HttpResponseWriter.h>
#include <hv/HttpServer.h>
#include <json.hpp>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC diagnostic pop
#endif

namespace muon::domains {

namespace {

using Json = nlohmann::json;

constexpr const char* kMediaJson = "application/json";
constexpr const char* kMediaProblemJson = "application/problem+json";
constexpr const char* kMediaOpenMetrics =
    "application/openmetrics-text; version=1.0.0; charset=utf-8";

enum class HostedDomainKind {
  kLv,
  kHv,
  kGas,
  kEnv,
  kVibration,
  kPose,
};

bool ParseDomainInstance(std::string_view inst,
                         HostedDomainKind& kind_out,
                         std::string& zone_out,
                         std::string& err) {
  zone_out.clear();
  if (inst == "lv") {
    kind_out = HostedDomainKind::kLv;
    return true;
  }
  if (inst == "hv") {
    kind_out = HostedDomainKind::kHv;
    return true;
  }
  if (inst == "gas") {
    kind_out = HostedDomainKind::kGas;
    return true;
  }
  if (inst == "env/internal") {
    kind_out = HostedDomainKind::kEnv;
    zone_out = "internal";
    return true;
  }
  if (inst == "env/external") {
    kind_out = HostedDomainKind::kEnv;
    zone_out = "external";
    return true;
  }
  if (inst == "vibration/internal") {
    kind_out = HostedDomainKind::kVibration;
    zone_out = "internal";
    return true;
  }
  if (inst == "vibration/external") {
    kind_out = HostedDomainKind::kVibration;
    zone_out = "external";
    return true;
  }
  if (inst == "pose") {
    kind_out = HostedDomainKind::kPose;
    return true;
  }
  err = "unsupported domain_instance: " + std::string(inst);
  return false;
}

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
                       const std::string& error_code,
                       const std::string& request_id = "") {
  Json problem = {
      {"type", type_uri},
      {"title", title},
      {"status", status_code},
      {"detail", detail},
      {"instance", instance},
      {"error_code", error_code},
  };
  if (!request_id.empty()) {
    problem["request_id"] = request_id;
  }
  return SetJsonResponse(resp, status_code, kMediaProblemJson, problem);
}

Json AlarmToJson(const AlarmRecord& a) {
  return Json{
      {"alarm_id", a.alarm_id},
      {"severity", ToString(a.severity)},
      {"code", a.code},
      {"message", a.message},
      {"raised_at",
       {
           {"utc_ns", a.raised_at.utc_ns},
           {"mono_ns", a.raised_at.mono_ns},
           {"boot_id", a.raised_at.boot_id},
           {"uncertainty_ns", a.raised_at.uncertainty_ns},
           {"sync_state", a.raised_at.sync_state},
       }},
      {"latched", a.latched},
      {"acknowledged", a.acknowledged},
  };
}

class LibhvDomainServer final : public IDomainServer {
 public:
  LibhvDomainServer(DomainServerConfig config, DomainAdaptersBinding adapters)
      : cfg_(std::move(config)), adapters_(std::move(adapters)) {
    std::string parse_err;
    if (!ParseDomainInstance(cfg_.domain_instance, kind_, zone_, parse_err)) {
      kind_ = HostedDomainKind::kLv;
    }

    switch (kind_) {
      case HostedDomainKind::kLv:
        lv_ = std::make_unique<LvController>(cfg_.domain_instance, cfg_.target_id);
        break;
      case HostedDomainKind::kHv:
        hv_ = std::make_unique<HvController>(cfg_.domain_instance, cfg_.target_id);
        break;
      case HostedDomainKind::kGas:
        gas_ = std::make_unique<GasController>(cfg_.domain_instance, cfg_.target_id);
        break;
      case HostedDomainKind::kEnv:
        env_ = std::make_unique<EnvController>(zone_, cfg_.domain_instance, cfg_.target_id);
        break;
      case HostedDomainKind::kVibration:
        vib_ = std::make_unique<VibrationController>(
            zone_, cfg_.domain_instance, cfg_.target_id,
            (zone_ == "external") ? 3.0 : 1.5, (zone_ == "external") ? 30.0 : 15.0);
        break;
      case HostedDomainKind::kPose:
        pose_ = std::make_unique<PoseController>(cfg_.domain_instance, cfg_.target_id,
                                                 cfg_.pose_tilt_warn_deg);
        if (cfg_.pose_ref_roll_deg.has_value() || cfg_.pose_ref_pitch_deg.has_value()) {
          pose_->SetReferenceAngles(cfg_.pose_ref_roll_deg.value_or(0.0),
                                    cfg_.pose_ref_pitch_deg.value_or(0.0));
        }
        break;
    }

    RegisterRoutes();
  }

  ~LibhvDomainServer() override { Stop(); }

  bool Start(std::string& error_out) override {
    if (running_.load()) return true;

    std::string dummy_err;
    if (!ParseDomainInstance(cfg_.domain_instance, kind_, zone_, dummy_err)) {
      error_out = dummy_err;
      return false;
    }
    if (!muon::instrument::ValidateBindHostAndAuth(cfg_.bind_host, cfg_.auth_token, error_out)) {
      return false;
    }

    server_.registerHttpService(&router_);
    server_.setHost(cfg_.bind_host.c_str());
    server_.setPort(static_cast<int>(cfg_.bind_port));
    server_.setThreadNum(1);
    const int rc = server_.start();
    if (rc != 0) {
      error_out = "libhv domain server failed to bind " + cfg_.bind_host + ":" +
                  std::to_string(cfg_.bind_port);
      return false;
    }

    bound_port_.store(static_cast<std::uint16_t>(server_.port));
    running_.store(true);

    if (cfg_.enable_background_loop) {
      bg_stop_.store(false);
      bg_thread_ = std::thread([this]() { BackgroundLoop(); });
    }
    return true;
  }

  void Stop() override {
    if (!running_.exchange(false)) return;

    bg_stop_.store(true);
    if (bg_thread_.joinable()) {
      bg_thread_.join();
    }

    {
      std::lock_guard<std::mutex> lk(sse_mu_);
      sse_clients_.clear();
    }
    server_.stop();
  }

  std::uint16_t bound_port() const noexcept override { return bound_port_.load(); }

  std::string base_url() const override {
    return "http://" + cfg_.bind_host + ":" + std::to_string(bound_port_.load());
  }

  const std::string& domain_instance() const noexcept override { return cfg_.domain_instance; }

  bool TickOnce(double dt_s, std::string& error_out) override {
    Json status_snapshot;
    {
      std::lock_guard<std::mutex> lk(ctrl_mu_);
      if (!StepControllerLocked(dt_s, error_out)) {
        return false;
      }
      status_snapshot = BuildStatusJsonLocked(false);
    }
    BroadcastSseEvent("muon.domain.status", "status", status_snapshot);
    return true;
  }

 private:
  void BackgroundLoop() {
    const int period_ms = std::max(20, cfg_.background_tick_ms);
    auto prev = std::chrono::steady_clock::now();
    while (!bg_stop_.load()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(period_ms));
      if (bg_stop_.load()) break;
      const auto now = std::chrono::steady_clock::now();
      const double dt_s = std::chrono::duration<double>(now - prev).count();
      prev = now;
      std::string ignored_err;
      (void)TickOnce(dt_s, ignored_err);
    }
  }

  bool StepControllerLocked(double dt_s, std::string& error_out) {
    const bool bypass_active = bypass_.IsActive();
    std::optional<hal::HistoricalStationFrame> trace_frame;
    if (adapters_.trace_cursor) {
      (void)adapters_.trace_cursor->AdvanceFromMonotonic();
      trace_frame = adapters_.trace_cursor->CurrentFrame();
    }

    switch (kind_) {
      case HostedDomainKind::kLv: {
        LvPlantInputs pin{};
        bool have_in = false;
        if (adapters_.lv_modbus) {
          if (!adapters_.lv_modbus->PollInputs(pin, error_out)) return false;
          if (!adopted_live_hw_) {
            lv_->AdoptHardwareState(pin);
            adopted_live_hw_ = true;
          }
          have_in = true;
        } else if (trace_frame.has_value()) {
          pin = MakeLvInputsFromTrace(*trace_frame, *lv_);
          have_in = true;
        }
        const LvPlantOutputs pout = lv_->Step(dt_s, have_in ? &pin : nullptr);
        if (!cfg_.read_only && adapters_.lv_modbus &&
            !adapters_.lv_modbus->ApplyOutputs(pout, error_out)) {
          return false;
        }
        return true;
      }

      case HostedDomainKind::kHv: {
        HvPlantInputs pin{};
        bool have_in = false;
        if (adapters_.hv_modbus) {
          if (!adopted_live_hw_) {
            HvPlantOutputs hw_cfg{};
            std::string cfg_err;
            if (adapters_.hv_modbus->PollInitialConfig(hw_cfg, cfg_err)) {
              hv_->AdoptHardwareConfig(hw_cfg);
              adopted_live_hw_ = true;
            }
          }
          if (!adapters_.hv_modbus->PollInputs(pin, error_out)) return false;
          have_in = true;
        } else if (trace_frame.has_value()) {
          pin = MakeHvInputsFromTrace(*trace_frame);
          have_in = true;
        }
        // Live HV autonomous local environmental interlock feed (Claude P0-2):
        // prefer direct local env Modbus read when bound from device_map, else optional HTTP URL.
        if (!pin.has_local_env && adapters_.hv_local_env_modbus) {
          EnvPlantInputs env_in{};
          std::string env_err;
          if (adapters_.hv_local_env_modbus->PollInputs(env_in, env_err)) {
            pin.has_local_env = true;
            pin.local_temp_c = env_in.temperature_c;
            pin.local_humidity_rh = env_in.humidity_rh;
            have_in = true;
          }
        } else if (!pin.has_local_env && !cfg_.local_env_url.empty()) {
          const auto er = muon::instrument::HttpRequestSync(
              cfg_.local_env_url, "GET", "/api/v1/domain/status", "", {}, 200, 300,
              cfg_.auth_token, "muon_domaind:hv");
          if (er.error.empty() && er.status_code >= 200 && er.status_code < 300) {
            try {
              const Json ej = Json::parse(er.body);
              if (ej.contains("temperature_c") && ej["temperature_c"].is_number() &&
                  ej.contains("humidity_rh") && ej["humidity_rh"].is_number()) {
                pin.has_local_env = true;
                pin.local_temp_c = ej["temperature_c"].get<double>();
                pin.local_humidity_rh = ej["humidity_rh"].get<double>();
                have_in = true;
              }
            } catch (...) {
            }
          }
        }
        const HvPlantOutputs pout = hv_->Step(dt_s, have_in ? &pin : nullptr);
        if (!cfg_.read_only && adapters_.hv_modbus &&
            !adapters_.hv_modbus->ApplyOutputs(pout, error_out)) {
          return false;
        }
        return true;
      }

      case HostedDomainKind::kGas: {
        GasPlantInputs pin{};
        bool have_in = false;
        if (adapters_.gas_modbus) {
          if (!adapters_.gas_modbus->PollInputs(pin, error_out)) return false;
          if (!adopted_live_hw_) {
            gas_->AdoptHardwareState(pin);
            adopted_live_hw_ = true;
          }
          have_in = true;
        } else if (trace_frame.has_value()) {
          pin = MakeGasInputsFromTrace(*trace_frame);
          have_in = true;
        }
        const GasPlantOutputs pout = gas_->Step(dt_s, have_in ? &pin : nullptr);
        if (!cfg_.read_only && adapters_.gas_modbus &&
            !adapters_.gas_modbus->ApplyOutputs(pout, error_out)) {
          return false;
        }
        return true;
      }

      case HostedDomainKind::kEnv: {
        EnvPlantInputs pin{};
        bool have_in = false;
        if (adapters_.env_modbus) {
          if (!adapters_.env_modbus->PollInputs(pin, error_out)) return false;
          have_in = true;
        } else if (trace_frame.has_value()) {
          pin = MakeEnvInputsFromTrace(*trace_frame, zone_);
          have_in = true;
        }
        env_->Step(dt_s, have_in ? &pin : nullptr);
        return true;
      }

      case HostedDomainKind::kVibration: {
        VibrationPlantInputs pin{};
        bool have_in = false;
        if (adapters_.vib_modbus) {
          if (!adapters_.vib_modbus->PollInputs(pin, error_out)) return false;
          have_in = true;
        } else if (trace_frame.has_value()) {
          pin = MakeVibrationInputsFromTrace(*trace_frame, zone_);
          have_in = true;
        }
        vib_->Step(dt_s, have_in ? &pin : nullptr);
        return true;
      }

      case HostedDomainKind::kPose: {
        PosePlantInputs pin{};
        bool have_in = false;
        if (adapters_.pose_modbus) {
          if (!adapters_.pose_modbus->PollInputs(pin, error_out)) return false;
          have_in = true;
        } else if (trace_frame.has_value()) {
          pin = MakePoseInputsFromTrace(*trace_frame);
          have_in = true;
        }
        const PosePlantOutputs pout =
            pose_->Step(dt_s, have_in ? &pin : nullptr, bypass_active);
        if (!cfg_.read_only && adapters_.pose_modbus &&
            !adapters_.pose_modbus->ApplyOutputs(pout, error_out)) {
          return false;
        }
        return true;
      }
    }
    return true;
  }

  void FlushOutputsLocked() {
    if (cfg_.read_only) return;
    std::string ignored_err;
    switch (kind_) {
      case HostedDomainKind::kLv: {
        LvPlantOutputs pout{};
        const auto& rails = lv_->rails();
        for (std::size_t i = 0; i < rails.size() && i < LvController::kRailCount; ++i) {
          pout.coil_enable[i] = rails[i].enabled;
        }
        if (adapters_.lv_modbus) {
          (void)adapters_.lv_modbus->ApplyOutputs(pout, ignored_err);
        }
        break;
      }
      case HostedDomainKind::kHv: {
        // Non-clobbering flush: never overwrite observed_at_ with wall-clock time on command.
        const HvPlantOutputs pout = hv_->CurrentPlantOutputs();
        if (adapters_.hv_modbus) {
          (void)adapters_.hv_modbus->ApplyOutputs(pout, ignored_err);
        }
        break;
      }
      case HostedDomainKind::kGas: {
        GasPlantOutputs pout{};
        pout.mfc_open = gas_->mfc_open();
        pout.outlet_valve_open = gas_->outlet_valve_open();
        pout.flow_set_sccm = gas_->flow_set_sccm();
        if (adapters_.gas_modbus) {
          (void)adapters_.gas_modbus->ApplyOutputs(pout, ignored_err);
        }
        break;
      }
      case HostedDomainKind::kPose: {
        pose_->RefreshBypassState(bypass_.IsActive());
        const PosePlantOutputs pout = pose_->ConsumePendingOutputs();
        if (adapters_.pose_modbus) {
          (void)adapters_.pose_modbus->ApplyOutputs(pout, ignored_err);
        }
        break;
      }
      case HostedDomainKind::kEnv:
      case HostedDomainKind::kVibration:
        break;
    }
  }

  std::string CurrentStateSummaryLocked() const {
    switch (kind_) {
      case HostedDomainKind::kLv:
        return lv_->state_summary();
      case HostedDomainKind::kHv:
        return hv_->state_summary();
      case HostedDomainKind::kGas:
        return gas_->state_summary();
      case HostedDomainKind::kEnv:
        return env_->state_summary();
      case HostedDomainKind::kVibration:
        return vib_->state_summary();
      case HostedDomainKind::kPose:
        return pose_->state_summary();
    }
    return "unknown";
  }

  DomainHealth CurrentHealthLocked() const {
    switch (kind_) {
      case HostedDomainKind::kLv:
        return lv_->health();
      case HostedDomainKind::kHv:
        return hv_->health();
      case HostedDomainKind::kGas:
        return gas_->health();
      case HostedDomainKind::kEnv:
        return env_->health();
      case HostedDomainKind::kVibration:
        return vib_->health();
      case HostedDomainKind::kPose:
        return pose_->health();
    }
    return DomainHealth::kOk;
  }

  const std::vector<AlarmRecord>& CurrentAlarmsLocked() const {
    switch (kind_) {
      case HostedDomainKind::kLv:
        return lv_->alarms();
      case HostedDomainKind::kHv:
        return hv_->alarms();
      case HostedDomainKind::kGas:
        return gas_->alarms();
      case HostedDomainKind::kEnv:
        return env_->alarms();
      case HostedDomainKind::kVibration:
        return vib_->alarms();
      case HostedDomainKind::kPose:
        return pose_->alarms();
    }
    return lv_->alarms();
  }

  std::string RawContractJsonLocked() {
    if (kind_ == HostedDomainKind::kPose) {
      // Refresh tare_locked against monotonic bypass TTL WITHOUT clobbering observed_at_ (P1-1).
      pose_->RefreshBypassState(bypass_.IsActive());
    }
    switch (kind_) {
      case HostedDomainKind::kLv:
        return lv_->ToContractJsonString();
      case HostedDomainKind::kHv:
        return hv_->ToContractJsonString();
      case HostedDomainKind::kGas:
        return gas_->ToContractJsonString();
      case HostedDomainKind::kEnv:
        return env_->ToContractJsonString();
      case HostedDomainKind::kVibration:
        return vib_->ToContractJsonString();
      case HostedDomainKind::kPose:
        return pose_->ToContractJsonString();
    }
    return "{}";
  }

  Json BuildStatusJsonLocked(bool strict_contract_only) {
    Json doc = Json::parse(RawContractJsonLocked());
    if (strict_contract_only) {
      return doc;
    }

    doc["capabilities"] = doc["identity"].value("capabilities", Json::array());

    const auto lease_snap = lease_mgr_.GetSnapshot();
    doc["lease"] = {
        {"active", lease_snap.active},
        {"owner", lease_snap.owner},
        {"lease_id", lease_snap.lease_id},
        {"remaining_seconds", lease_snap.remaining_seconds},
    };

    const auto bp_snap = bypass_.GetSnapshot();
    doc["maintenance_bypass"] = {
        {"active", bp_snap.active},
        {"reason", bp_snap.reason},
        {"issued_by", bp_snap.issued_by},
        {"remaining_seconds", bp_snap.remaining_seconds},
    };

    Json alarms_arr = Json::array();
    for (const auto& a : CurrentAlarmsLocked()) {
      alarms_arr.push_back(AlarmToJson(a));
    }
    doc["alarms"] = std::move(alarms_arr);
    return doc;
  }

  std::string BuildOpenMetricsLocked() {
    std::ostringstream oss;
    const DomainHealth h = CurrentHealthLocked();
    const int health_num = (h == DomainHealth::kOk) ? 0 : ((h == DomainHealth::kDegraded) ? 1 : 2);
    const auto lease_snap = lease_mgr_.GetSnapshot();
    const auto bp_snap = bypass_.GetSnapshot();

    oss << "# HELP muon_domain_health_state Domain health (0=ok, 1=degraded, 2=fault).\n"
        << "# TYPE muon_domain_health_state gauge\n"
        << "muon_domain_health_state{instance=\"" << cfg_.domain_instance << "\"} " << health_num
        << "\n";
    oss << "# HELP muon_domain_alarms_active Number of active domain alarms.\n"
        << "# TYPE muon_domain_alarms_active gauge\n"
        << "muon_domain_alarms_active{instance=\"" << cfg_.domain_instance << "\"} "
        << CurrentAlarmsLocked().size() << "\n";
    oss << "# HELP muon_domain_lease_active Control lease held (1=active, 0=free).\n"
        << "# TYPE muon_domain_lease_active gauge\n"
        << "muon_domain_lease_active{instance=\"" << cfg_.domain_instance << "\"} "
        << (lease_snap.active ? 1 : 0) << "\n";
    oss << "# HELP muon_domain_maintenance_bypass_active Maintenance bypass active.\n"
        << "# TYPE muon_domain_maintenance_bypass_active gauge\n"
        << "muon_domain_maintenance_bypass_active{instance=\"" << cfg_.domain_instance << "\"} "
        << (bp_snap.active ? 1 : 0) << "\n";

    switch (kind_) {
      case HostedDomainKind::kLv:
        oss << "# HELP muon_lv_rail_voltage_volts Rail measured voltage.\n"
            << "# TYPE muon_lv_rail_voltage_volts gauge\n";
        for (const auto& r : lv_->rails()) {
          oss << "muon_lv_rail_voltage_volts{rail=\"" << r.rail_id << "\"} " << r.voltage_v << "\n";
        }
        break;
      case HostedDomainKind::kHv:
        oss << "# HELP muon_hv_channel_voltage_volts HV channel output voltage.\n"
            << "# TYPE muon_hv_channel_voltage_volts gauge\n";
        for (const auto& ch : hv_->channels()) {
          oss << "muon_hv_channel_voltage_volts{channel=\"" << ch.channel_id << "\"} "
              << ch.voltage_v << "\n";
        }
        break;
      case HostedDomainKind::kGas:
        oss << "# HELP muon_gas_box_pressure_kpa Gas box gauge pressure in kPa.\n"
            << "# TYPE muon_gas_box_pressure_kpa gauge\n"
            << "muon_gas_box_pressure_kpa{instance=\"" << cfg_.domain_instance << "\"} "
            << gas_->box_pressure_kpa() << "\n"
            << "# HELP muon_gas_flow_in_sccm Inlet gas flow in SCCM.\n"
            << "# TYPE muon_gas_flow_in_sccm gauge\n"
            << "muon_gas_flow_in_sccm{instance=\"" << cfg_.domain_instance << "\"} "
            << gas_->flow_in_sccm() << "\n";
        break;
      case HostedDomainKind::kEnv:
        oss << "# HELP muon_env_temperature_celsius Zone temperature in Celsius.\n"
            << "# TYPE muon_env_temperature_celsius gauge\n"
            << "muon_env_temperature_celsius{instance=\"" << cfg_.domain_instance
            << "\",zone=\"" << env_->zone() << "\"} " << env_->temperature_c() << "\n"
            << "# HELP muon_env_humidity_rh Zone relative humidity percent.\n"
            << "# TYPE muon_env_humidity_rh gauge\n"
            << "muon_env_humidity_rh{instance=\"" << cfg_.domain_instance << "\",zone=\""
            << env_->zone() << "\"} " << env_->humidity_rh() << "\n"
            << "# HELP muon_env_dewpoint_celsius Computed Magnus dewpoint in Celsius.\n"
            << "# TYPE muon_env_dewpoint_celsius gauge\n"
            << "muon_env_dewpoint_celsius{instance=\"" << cfg_.domain_instance << "\",zone=\""
            << env_->zone() << "\"} " << env_->dewpoint_c() << "\n";
        break;
      case HostedDomainKind::kVibration:
        oss << "# HELP muon_vibration_peak_g 3-axis acceleration magnitude in g.\n"
            << "# TYPE muon_vibration_peak_g gauge\n"
            << "muon_vibration_peak_g{instance=\"" << cfg_.domain_instance << "\",zone=\""
            << vib_->zone() << "\"} " << vib_->peak_g() << "\n"
            << "# HELP muon_vibration_shock_detected Latched shock detector flag.\n"
            << "# TYPE muon_vibration_shock_detected gauge\n"
            << "muon_vibration_shock_detected{instance=\"" << cfg_.domain_instance
            << "\",zone=\"" << vib_->zone() << "\"} " << (vib_->shock_detected() ? 1 : 0) << "\n";
        break;
      case HostedDomainKind::kPose:
        oss << "# HELP muon_pose_roll_degrees Detector roll angle in degrees.\n"
            << "# TYPE muon_pose_roll_degrees gauge\n"
            << "muon_pose_roll_degrees{instance=\"" << cfg_.domain_instance << "\"} "
            << pose_->roll_deg() << "\n"
            << "# HELP muon_pose_pitch_degrees Detector pitch angle in degrees.\n"
            << "# TYPE muon_pose_pitch_degrees gauge\n"
            << "muon_pose_pitch_degrees{instance=\"" << cfg_.domain_instance << "\"} "
            << pose_->pitch_deg() << "\n";
        break;
    }

    oss << "# EOF\n";
    return oss.str();
  }

  void BroadcastSseEvent(const std::string& ce_type,
                         const std::string& sse_event_name,
                         const Json& data) {
    const std::uint64_t seq = ++event_seq_;
    const Json ce = {
        {"specversion", "1.0"},
        {"id", "dom-evt-" + std::to_string(seq)},
        {"source", "/muon/domain/" + cfg_.domain_instance},
        {"type", ce_type},
        {"time", CurrentUtcIso8601()},
        {"datacontenttype", "application/json"},
        {"muonseqno", seq},
        {"data", data},
    };
    const std::string wire = ce.dump();

    std::lock_guard<std::mutex> lk(sse_mu_);
    for (auto it = sse_clients_.begin(); it != sse_clients_.end();) {
      const auto& w = *it;
      if (!w || !w->isConnected()) {
        it = sse_clients_.erase(it);
        continue;
      }
      w->SSEvent(wire, sse_event_name.c_str());
      ++it;
    }
  }

  std::string ExtractRequestLeaseId(HttpRequest* req, const Json& body) const {
    std::string lid = req->GetHeader("X-Muon-Lease-Id");
    if (lid.empty() && body.is_object() && body.contains("lease_id") &&
        body["lease_id"].is_string()) {
      lid = body["lease_id"].get<std::string>();
    }
    return lid;
  }

  int HandleLeaseAction(HttpRequest* req,
                        HttpResponse* resp,
                        const std::string& action,
                        const std::string& instance_path) {
    Json body = Json::object();
    if (!req->body.empty()) {
      try {
        body = Json::parse(req->body);
      } catch (const std::exception& e) {
        return SetProblemResponse(resp, 400, "https://muon.local/problems/bad-request",
                                  "Malformed JSON", e.what(), instance_path, "MALFORMED_JSON");
      }
    }

    const std::string lid = ExtractRequestLeaseId(req, body);
    LeaseResult res{};
    try {
      if (action == "acquire") {
        const std::string owner = body.value("owner", std::string{"anonymous"});
        const double ttl_s = body.value("ttl_seconds", 60.0);
        res = lease_mgr_.Acquire(owner, ttl_s, lid);
      } else if (action == "renew") {
        const double ttl_s = body.value("ttl_seconds", 60.0);
        res = lease_mgr_.Renew(lid, ttl_s);
      } else if (action == "release") {
        res = lease_mgr_.Release(lid);
      } else {
        return SetProblemResponse(resp, 400, "https://muon.local/problems/bad-request",
                                  "Invalid lease action", "Unsupported action: " + action,
                                  instance_path, "INVALID_LEASE_ACTION");
      }
    } catch (const std::exception& e) {
      return SetProblemResponse(resp, 400, "https://muon.local/problems/bad-request",
                                "Invalid lease parameters", e.what(), instance_path,
                                "INVALID_PARAMETERS");
    }

    if (!res.ok) {
      const int code = res.locked_by_other ? 423 : 400;
      return SetProblemResponse(resp, code, "https://muon.local/problems/lease-conflict",
                                "Lease operation rejected", res.message, instance_path,
                                res.error_code);
    }

    return SetJsonResponse(resp, 200, kMediaJson,
                           Json{
                               {"ok", true},
                               {"active", res.snapshot.active},
                               {"owner", res.snapshot.owner},
                               {"lease_id", res.snapshot.lease_id},
                               {"remaining_seconds", res.snapshot.remaining_seconds},
                           });
  }

  int HandleSafetyPreemption(HttpRequest* req, HttpResponse* resp, bool is_abort) {
    const std::string endpoint = is_abort ? "/api/v1/domain/abort" : "/api/v1/domain/safe_standby";
    if (!CheckMutatingAuth(req, resp, endpoint)) return 401;
    if (cfg_.read_only) {
      return SetProblemResponse(resp, 409, "https://muon.local/problems/read-only",
                                "Domain server is in read-only mode",
                                "Actuator writes are disabled in --read-only commissioning mode",
                                endpoint, "READ_ONLY_MODE");
    }
    std::string req_id = "safety-" + std::to_string(++req_seq_);
    std::string reason;
    if (!req->body.empty()) {
      try {
        const Json b = Json::parse(req->body);
        if (b.is_object() && b.contains("request_id") && b["request_id"].is_string()) {
          req_id = b["request_id"].get<std::string>();
        }
        if (b.is_object() && b.contains("reason") && b["reason"].is_string()) {
          reason = b["reason"].get<std::string>();
        }
      } catch (...) {
      }
    }
    muon::instrument::AuditSafetyControlAction("muon_domaind:" + cfg_.domain_instance, endpoint,
                                               ExtractCallerId(req), req ? req->client_addr.ip : "",
                                               reason, true);

    Json cmd_resp;
    Json sse_payload;
    {
      std::lock_guard<std::mutex> lk(ctrl_mu_);
      const std::string prev_state = CurrentStateSummaryLocked();
      switch (kind_) {
        case HostedDomainKind::kLv:
          if (is_abort) lv_->Abort();
          else lv_->SafeStandby();
          break;
        case HostedDomainKind::kHv:
          if (is_abort) hv_->Abort();
          else hv_->SafeStandby();
          break;
        case HostedDomainKind::kGas:
          if (is_abort) gas_->Abort();
          else gas_->SafeStandby();
          break;
        case HostedDomainKind::kEnv:
        case HostedDomainKind::kVibration:
        case HostedDomainKind::kPose:
          break;
      }
      FlushOutputsLocked();
      const std::string new_state = CurrentStateSummaryLocked();
      const std::string verb = is_abort ? "abort" : "safe_standby";
      cmd_resp = {
          {"request_id", req_id},
          {"accepted", true},
          {"previous_state", prev_state},
          {"state", new_state},
          {"health", ToString(CurrentHealthLocked())},
          {"action_summary", verb},
      };
      sse_payload = BuildStatusJsonLocked(false);
    }

    BroadcastSseEvent(is_abort ? "muon.domain.abort" : "muon.domain.safe_standby", "lifecycle",
                      sse_payload);
    return SetJsonResponse(resp, 200, kMediaJson, cmd_resp);
  }

  void RegisterRoutes() {
    router_.GET("/api/v1/domain/status", [this](HttpRequest* req, HttpResponse* resp) {
      const std::string strict_param = req->GetParam("strict_contract");
      const bool strict_only = (strict_param == "1" || strict_param == "true");
      Json status;
      {
        std::lock_guard<std::mutex> lk(ctrl_mu_);
        status = BuildStatusJsonLocked(strict_only);
      }
      return SetJsonResponse(resp, 200, kMediaJson, status);
    });

    router_.GET("/api/v1/domain/contract", [this](HttpRequest*, HttpResponse* resp) {
      Json status;
      {
        std::lock_guard<std::mutex> lk(ctrl_mu_);
        status = BuildStatusJsonLocked(true);
      }
      return SetJsonResponse(resp, 200, kMediaJson, status);
    });

    router_.POST("/api/v1/domain/lease/acquire", [this](HttpRequest* req, HttpResponse* resp) {
      if (!CheckMutatingAuth(req, resp, "/api/v1/domain/lease/acquire")) return 401;
      return HandleLeaseAction(req, resp, "acquire", "/api/v1/domain/lease/acquire");
    });

    router_.POST("/api/v1/domain/lease/renew", [this](HttpRequest* req, HttpResponse* resp) {
      if (!CheckMutatingAuth(req, resp, "/api/v1/domain/lease/renew")) return 401;
      return HandleLeaseAction(req, resp, "renew", "/api/v1/domain/lease/renew");
    });

    router_.POST("/api/v1/domain/lease/release", [this](HttpRequest* req, HttpResponse* resp) {
      if (!CheckMutatingAuth(req, resp, "/api/v1/domain/lease/release")) return 401;
      return HandleLeaseAction(req, resp, "release", "/api/v1/domain/lease/release");
    });

    router_.POST("/api/v1/domain/lease", [this](HttpRequest* req, HttpResponse* resp) {
      if (!CheckMutatingAuth(req, resp, "/api/v1/domain/lease")) return 401;
      std::string action = "acquire";
      try {
        if (!req->body.empty()) {
          const Json b = Json::parse(req->body);
          action = b.value("action", std::string{"acquire"});
        }
      } catch (const std::exception& e) {
        return SetProblemResponse(resp, 400, "https://muon.local/problems/bad-request",
                                  "Malformed JSON", e.what(), "/api/v1/domain/lease",
                                  "MALFORMED_JSON");
      }
      return HandleLeaseAction(req, resp, action, "/api/v1/domain/lease");
    });

    // Lease-exempt downward safety preemption endpoints (ADR-018)!
    router_.POST("/api/v1/domain/safe_standby", [this](HttpRequest* req, HttpResponse* resp) {
      return HandleSafetyPreemption(req, resp, false);
    });

    router_.POST("/api/v1/domain/abort", [this](HttpRequest* req, HttpResponse* resp) {
      return HandleSafetyPreemption(req, resp, true);
    });

    router_.POST("/api/v1/domain/bypass", [this](HttpRequest* req, HttpResponse* resp) {
      if (!CheckMutatingAuth(req, resp, "/api/v1/domain/bypass")) return 401;
      Json body;
      try {
        body = Json::parse(req->body);
      } catch (const std::exception& e) {
        return SetProblemResponse(resp, 400, "https://muon.local/problems/bad-request",
                                  "Malformed JSON", e.what(), "/api/v1/domain/bypass",
                                  "MALFORMED_JSON");
      }

      const double ttl_s = body.value("ttl_seconds", 0.0);
      const std::string reason = body.value("reason", std::string{});
      const std::string issued_by = body.value("issued_by", std::string{"operator"});

      muon::instrument::AuditSafetyControlAction(
          "muon_domaind:" + cfg_.domain_instance, "/api/v1/domain/bypass",
          !issued_by.empty() ? issued_by : ExtractCallerId(req), req ? req->client_addr.ip : "",
          "ttl=" + std::to_string(ttl_s) + " " + reason, true);

      if (!bypass_.Activate(ttl_s, reason, issued_by)) {
        return SetProblemResponse(
            resp, 400, "https://muon.local/problems/bad-request",
            "Invalid maintenance bypass request",
            "non-empty reason is required when ttl_seconds > 0", "/api/v1/domain/bypass",
            "INVALID_BYPASS_REASON");
      }

      MaintenanceBypassSnapshot snap{};
      {
        std::lock_guard<std::mutex> lk(ctrl_mu_);
        snap = bypass_.GetSnapshot();
        if (kind_ == HostedDomainKind::kPose) {
          pose_->RefreshBypassState(snap.active);
        }
      }

      const Json bp_json = {
          {"active", snap.active},
          {"reason", snap.reason},
          {"issued_by", snap.issued_by},
          {"remaining_seconds", snap.remaining_seconds},
      };
      BroadcastSseEvent("muon.domain.bypass", "bypass", bp_json);
      return SetJsonResponse(resp, 200, kMediaJson, bp_json);
    });

    router_.POST("/api/v1/domain/command", [this](HttpRequest* req, HttpResponse* resp) {
      if (!CheckMutatingAuth(req, resp, "/api/v1/domain/command")) return 401;
      if (cfg_.read_only) {
        return SetProblemResponse(resp, 409, "https://muon.local/problems/read-only",
                                  "Domain server is in read-only mode",
                                  "Actuator commands are disabled in --read-only commissioning mode",
                                  "/api/v1/domain/command", "READ_ONLY_MODE");
      }
      Json body;
      try {
        body = Json::parse(req->body);
      } catch (const std::exception& e) {
        return SetProblemResponse(resp, 400, "https://muon.local/problems/bad-request",
                                  "Malformed JSON", e.what(), "/api/v1/domain/command",
                                  "MALFORMED_JSON");
      }

      const std::string req_id =
          body.value("request_id", "cmd-" + std::to_string(++req_seq_));
      std::string cmd = body.value("command", std::string{});
      if (cmd.empty()) {
        cmd = body.value("action", std::string{});
      }
      const Json params =
          (body.contains("parameters") && body["parameters"].is_object()) ? body["parameters"] : body;

      if (cmd.empty()) {
        return SetProblemResponse(resp, 400, "https://muon.local/problems/bad-request",
                                  "Missing command verb", "'command' field is required",
                                  "/api/v1/domain/command", "MISSING_COMMAND", req_id);
      }

      const std::string lid = ExtractRequestLeaseId(req, body);
      bool locked_by_other = false;
      std::string lease_err_code;
      std::string lease_detail;
      if (!lease_mgr_.CheckCommandAccess(lid, cfg_.require_lease_for_commands, locked_by_other,
                                         lease_err_code, lease_detail)) {
        return SetProblemResponse(resp, 423, "https://muon.local/problems/lease-locked",
                                  "Control lease required or held by another client",
                                  lease_detail, "/api/v1/domain/command", lease_err_code, req_id);
      }

      Json cmd_resp;
      Json sse_payload;
      {
        std::lock_guard<std::mutex> lk(ctrl_mu_);
        const std::string prev_state = CurrentStateSummaryLocked();
        bool ok = false;
        int reject_http_code = 409;
        std::string err_code;
        std::string err_msg;

        try {
          if (kind_ == HostedDomainKind::kLv && cmd == "set_rail") {
            const std::string rail_id = params.value("rail_id", std::string{});
            const bool enabled = params.value("enabled", true);
            ok = lv_->SetRail(rail_id, enabled, err_code, err_msg);
          } else if (kind_ == HostedDomainKind::kHv && cmd == "set_channel") {
            const std::string ch_id = params.value("channel_id", std::string{});
            HvChannelConfigUpdate upd{};
            if (params.contains("setpoint_v")) upd.setpoint_v = params["setpoint_v"].get<double>();
            if (params.contains("ramp_up_v_per_s")) {
              upd.ramp_up_v_per_s = params["ramp_up_v_per_s"].get<double>();
            }
            if (params.contains("ramp_down_v_per_s")) {
              upd.ramp_down_v_per_s = params["ramp_down_v_per_s"].get<double>();
            }
            if (params.contains("current_limit_na")) {
              upd.current_limit_na = params["current_limit_na"].get<double>();
            }
            if (params.contains("current_limit_enabled")) {
              upd.current_limit_enabled = params["current_limit_enabled"].get<bool>();
            }
            ok = hv_->SetChannel(ch_id, upd, err_code, err_msg);
          } else if (kind_ == HostedDomainKind::kHv && cmd == "clear_trip") {
            const std::string ch_id = params.value("channel_id", std::string{"all"});
            ok = hv_->ClearTrip(ch_id, err_code, err_msg);
          } else if (kind_ == HostedDomainKind::kGas && cmd == "set_mode") {
            const std::string mode = params.value("mode", std::string{});
            std::optional<double> on_m;
            std::optional<double> off_m;
            if (params.contains("cycle_on_minutes")) {
              on_m = params["cycle_on_minutes"].get<double>();
            }
            if (params.contains("cycle_off_minutes")) {
              off_m = params["cycle_off_minutes"].get<double>();
            }
            ok = gas_->SetMode(mode, on_m, off_m, err_code, err_msg);
          } else if (kind_ == HostedDomainKind::kGas && cmd == "set_flow") {
            const double flow = params.value("flow_set_sccm", -1.0);
            ok = gas_->SetFlow(flow, err_code, err_msg);
          } else if (kind_ == HostedDomainKind::kPose && cmd == "tare") {
            ok = pose_->Tare(bypass_.IsActive(), err_code, err_msg);
            if (!ok && err_code == "MAINTENANCE_BYPASS_REQUIRED") {
              reject_http_code = 409;
            }
          } else if (kind_ == HostedDomainKind::kVibration && cmd == "ack_shock") {
            vib_->AckShock();
            ok = true;
          } else {
            reject_http_code = 400;
            err_code = "UNSUPPORTED_COMMAND";
            err_msg = "command '" + cmd + "' not supported on domain '" + cfg_.domain_instance + "'";
          }
        } catch (const std::exception& e) {
          reject_http_code = 400;
          err_code = "INVALID_PARAMETERS";
          err_msg = e.what();
          ok = false;
        }

        if (!ok) {
          return SetProblemResponse(resp, reject_http_code,
                                    "https://muon.local/problems/command-rejected",
                                    "Domain command rejected", err_msg, "/api/v1/domain/command",
                                    err_code, req_id);
        }

        FlushOutputsLocked();
        const std::string new_state = CurrentStateSummaryLocked();
        cmd_resp = {
            {"request_id", req_id},
            {"accepted", true},
            {"previous_state", prev_state},
            {"state", new_state},
            {"health", ToString(CurrentHealthLocked())},
            {"action_summary", cmd},
        };
        sse_payload = BuildStatusJsonLocked(false);
      }

      BroadcastSseEvent("muon.domain.command", "command", sse_payload);
      return SetJsonResponse(resp, 200, kMediaJson, cmd_resp);
    });

    router_.GET("/api/v1/domain/events",
                [this](const HttpRequestPtr&, const HttpResponseWriterPtr& writer) {
                  writer->Begin();
                  writer->WriteStatus(HTTP_STATUS_OK);
                  writer->WriteHeader("Content-Type", "text/event-stream");
                  writer->WriteHeader("Cache-Control", "no-cache");
                  writer->WriteHeader("Connection", "keep-alive");
                  writer->EndHeaders();

                  Json init_status;
                  {
                    std::lock_guard<std::mutex> lk(ctrl_mu_);
                    init_status = BuildStatusJsonLocked(false);
                  }
                  const std::uint64_t seq = ++event_seq_;
                  const Json init_ce = {
                      {"specversion", "1.0"},
                      {"id", "dom-init-" + std::to_string(seq)},
                      {"source", "/muon/domain/" + cfg_.domain_instance},
                      {"type", "muon.domain.status"},
                      {"time", CurrentUtcIso8601()},
                      {"datacontenttype", "application/json"},
                      {"muonseqno", seq},
                      {"data", std::move(init_status)},
                  };
                  writer->SSEvent(init_ce.dump(), "status");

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
      std::string metrics_text;
      {
        std::lock_guard<std::mutex> lk(ctrl_mu_);
        metrics_text = BuildOpenMetricsLocked();
      }
      resp->SetHeader("Content-Type", kMediaOpenMetrics);
      resp->SetBody(metrics_text);
      return 200;
    });
  }

  static std::string ExtractCallerId(HttpRequest* req) {
    if (req == nullptr) return "";
    const std::string cid = req->GetHeader("X-Muon-Caller-Id");
    return !cid.empty() ? cid : req->client_addr.ip;
  }

  bool CheckMutatingAuth(HttpRequest* req, HttpResponse* resp, const std::string& endpoint) {
    if (cfg_.auth_token.empty()) return true;
    const std::string auth_hdr = req ? req->GetHeader("Authorization") : "";
    const std::string alt_hdr = req ? req->GetHeader("X-Muon-Auth-Token") : "";
    if (muon::instrument::VerifyBearerToken(auth_hdr, alt_hdr, cfg_.auth_token)) {
      return true;
    }
    muon::instrument::AuditSafetyControlAction("muon_domaind:" + cfg_.domain_instance, endpoint,
                                               ExtractCallerId(req), req ? req->client_addr.ip : "",
                                               "unauthorized", false);
    resp->SetHeader("WWW-Authenticate", "Bearer realm=\"muon-domain\"");
    (void)SetProblemResponse(resp, 401, "https://muon.local/problems/unauthorized",
                             "Unauthorized", "Valid Bearer token required for domain control",
                             endpoint, "UNAUTHORIZED");
    return false;
  }

  DomainServerConfig cfg_;
  DomainAdaptersBinding adapters_;
  HostedDomainKind kind_{HostedDomainKind::kLv};
  std::string zone_;

  std::mutex ctrl_mu_;
  LeaseManager lease_mgr_;
  MaintenanceBypassState bypass_;
  std::unique_ptr<LvController> lv_;
  std::unique_ptr<HvController> hv_;
  std::unique_ptr<GasController> gas_;
  std::unique_ptr<EnvController> env_;
  std::unique_ptr<VibrationController> vib_;
  std::unique_ptr<PoseController> pose_;

  hv::HttpService router_;
  hv::HttpServer server_;
  std::atomic<bool> running_{false};
  std::atomic<std::uint16_t> bound_port_{0};

  std::atomic<bool> bg_stop_{false};
  std::thread bg_thread_;

  std::mutex sse_mu_;
  std::unordered_set<HttpResponseWriterPtr> sse_clients_;
  std::atomic<std::uint64_t> event_seq_{0};
  std::atomic<std::uint64_t> req_seq_{0};
  bool adopted_live_hw_{false};
};

}  // namespace

DomainAdaptersBinding BuildModbusAdaptersFromDeviceMap(
    const hal::DeviceMap& map,
    std::string_view domain_instance,
    std::shared_ptr<hal::SimModbusBus> sim_bus) {
  DomainAdaptersBinding out{};
  const auto devs = map.DevicesForDomain(domain_instance);
  if (devs.empty()) {
    return out;
  }

  if (domain_instance == "lv") {
    auto cli = MakeClientForDeviceBinding(map, devs.front(), std::move(sim_bus));
    out.lv_modbus = std::make_shared<Gen1LvModbusAdapter>(std::move(cli), devs.front().unit_id);
  } else if (domain_instance == "hv") {
    auto cli = MakeClientForDeviceBinding(map, devs.front(), sim_bus);
    out.hv_modbus = std::make_shared<Gen1HvModbusAdapter>(std::move(cli), devs.front().unit_id);
    // Wire direct local env/internal Modbus read when configured so HV autonomous local
    // condensation/overtemperature interlock runs on live hardware (Claude P0-2).
    const auto env_devs = map.DevicesForDomain("env/internal");
    if (!env_devs.empty()) {
      auto env_cli = MakeClientForDeviceBinding(map, env_devs.front(), std::move(sim_bus));
      out.hv_local_env_modbus = std::make_shared<Gen1EnvModbusAdapter>(
          std::move(env_cli), env_devs.front().unit_id, env_devs.front().driver_model);
    }
  } else if (domain_instance == "gas") {
    const hal::DeviceBinding* mfc_b = nullptr;
    const hal::DeviceBinding* io_b = nullptr;
    for (const auto& d : devs) {
      if (d.component_id.find("mfc") != std::string::npos ||
          d.driver_model.find("mfc") != std::string::npos) {
        mfc_b = &d;
      } else if (d.component_id.find("usrio") != std::string::npos ||
                 d.driver_model.find("usrio") != std::string::npos) {
        io_b = &d;
      }
    }
    if (mfc_b != nullptr && io_b != nullptr) {
      auto mfc_cli = MakeClientForDeviceBinding(map, *mfc_b, sim_bus);
      auto io_cli = MakeClientForDeviceBinding(map, *io_b, sim_bus);
      out.gas_modbus = std::make_shared<Gen1GasModbusAdapter>(
          std::move(mfc_cli), mfc_b->unit_id, std::move(io_cli), io_b->unit_id,
          io_b->flow_out_gas_factor);
    }
  } else if (domain_instance == "env/internal" || domain_instance == "env/external") {
    auto cli = MakeClientForDeviceBinding(map, devs.front(), std::move(sim_bus));
    out.env_modbus = std::make_shared<Gen1EnvModbusAdapter>(
        std::move(cli), devs.front().unit_id, devs.front().driver_model);
  } else if (domain_instance == "vibration/internal" || domain_instance == "vibration/external") {
    auto cli = MakeClientForDeviceBinding(map, devs.front(), std::move(sim_bus));
    out.vib_modbus = std::make_shared<Gen1VibrationModbusAdapter>(
        std::move(cli), devs.front().unit_id, devs.front().velocity_scale);
  } else if (domain_instance == "pose") {
    auto cli = MakeClientForDeviceBinding(map, devs.front(), std::move(sim_bus));
    out.pose_modbus = std::make_shared<Gen1PoseModbusAdapter>(
        std::move(cli), devs.front().unit_id, devs.front().pose_axis_map,
        devs.front().pose_axis_sign);
  }
  return out;
}

std::unique_ptr<IDomainServer> MakeLibhvDomainServer(DomainServerConfig config,
                                                     DomainAdaptersBinding adapters) {
  return std::make_unique<LibhvDomainServer>(std::move(config), std::move(adapters));
}

// ============================================================================
// StationDomainBundle
// ============================================================================

StationDomainBundle::~StationDomainBundle() {
  StopAll();
}

bool StationDomainBundle::StartAll(const std::string& target_id,
                                   bool require_lease_for_commands,
                                   const hal::DeviceMap* device_map,
                                   std::shared_ptr<hal::SimModbusBus> sim_bus,
                                   std::shared_ptr<hal::TraceReplayCursor> trace_cursor,
                                   std::string* error_out) {
  StopAll();
  constexpr const char* kAllDomains[] = {
      "lv",
      "hv",
      "gas",
      "env/internal",
      "env/external",
      "vibration/internal",
      "vibration/external",
      "pose",
  };

  for (const char* dom : kAllDomains) {
    DomainServerConfig cfg{};
    cfg.domain_instance = dom;
    cfg.target_id = target_id;
    cfg.bind_host = "127.0.0.1";
    cfg.bind_port = 0U;
    cfg.require_lease_for_commands = require_lease_for_commands;
    cfg.enable_background_loop = false;

    DomainAdaptersBinding bind{};
    if (device_map != nullptr) {
      bind = BuildModbusAdaptersFromDeviceMap(*device_map, dom, sim_bus);
      if (std::string_view(dom) == "pose") {
        const auto pdevs = device_map->DevicesForDomain("pose");
        if (!pdevs.empty()) {
          cfg.pose_ref_roll_deg = pdevs.front().pose_ref_roll_deg;
          cfg.pose_ref_pitch_deg = pdevs.front().pose_ref_pitch_deg;
          cfg.pose_tilt_warn_deg = pdevs.front().pose_tilt_warn_deg;
        }
      }
    }
    bind.trace_cursor = trace_cursor;

    auto srv = MakeLibhvDomainServer(std::move(cfg), std::move(bind));
    std::string err;
    if (!srv->Start(err)) {
      if (error_out != nullptr) {
        *error_out = "failed starting domain '" + std::string(dom) + "': " + err;
      }
      StopAll();
      return false;
    }
    servers_.emplace(dom, std::move(srv));
  }
  return true;
}

void StationDomainBundle::StopAll() {
  for (auto& [name, srv] : servers_) {
    if (srv) {
      srv->Stop();
    }
  }
  servers_.clear();
}

void StationDomainBundle::TickAll(double dt_s) {
  for (auto& [name, srv] : servers_) {
    if (srv) {
      (void)srv->TickOnce(dt_s);
    }
  }
}

IDomainServer* StationDomainBundle::GetServer(std::string_view domain_instance) const {
  const auto it = servers_.find(std::string(domain_instance));
  return (it != servers_.end()) ? it->second.get() : nullptr;
}

std::string StationDomainBundle::BaseUrlFor(std::string_view domain_instance) const {
  const auto* srv = GetServer(domain_instance);
  return (srv != nullptr) ? srv->base_url() : std::string{};
}

std::vector<std::string> StationDomainBundle::DomainInstances() const {
  std::vector<std::string> names;
  names.reserve(servers_.size());
  for (const auto& [k, v] : servers_) {
    (void)v;
    names.push_back(k);
  }
  return names;
}

}  // namespace muon::domains
