#include "muon/instrument/station_host.hh"

#include <asio/io_context.hpp>
#include <asio/steady_timer.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <map>
#include <mutex>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

#include "muon/v1/common.pb.h"
#include "muon/v1/domains.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/telemetry.pb.h"

namespace muon::instrument {

namespace {

using Json = nlohmann::json;

bool IsInprocEndpoint(std::string_view ep) noexcept {
  return ep.empty() || ep == "none" || ep.rfind("inproc://", 0U) == 0U;
}

regime::SignalObservation VibProtoToObs(const muon::v1::VibrationStatus& vs,
                                        std::uint64_t now_utc_ns) {
  regime::SignalObservation obs{};
  const auto& s = vs.sample();
  obs.source_id = !s.instance_id().empty() ? s.instance_id() : vs.identity().instance_id();
  obs.origin_tier = regime::OriginTier::kExternalSensor;
  obs.event_time_utc_ns =
      (s.observed_at().utc_ns() != 0ULL) ? s.observed_at().utc_ns() : now_utc_ns;
  obs.ingested_at_utc_ns = now_utc_ns;
  obs.payload_json = Json{
      {"zone", s.zone()},
      {"vel_norm_mm_s", s.vel_norm_mm_s()},
      {"peak_g", s.peak_g()},
      {"dynamic_rms_g", s.dynamic_rms_g()},
      {"shock_detected", s.shock_detected()},
      {"dom_freq_hz", {{"x", s.dom_freq_hz().x()}, {"y", s.dom_freq_hz().y()}, {"z", s.dom_freq_hz().z()}}},
  }.dump();
  return obs;
}

}  // namespace

struct StationHost::Impl {
  StationHostConfig cfg;
  std::string rpc_ep;
  std::string state_ep;

  std::unique_ptr<muon::bb::BackboneContext> bb_ctx;
  std::unique_ptr<muon::bb::NodeHost> node_host;
  muon::bb::ServiceEndpoint* rpc_endpoint_ptr{nullptr};
  std::unique_ptr<muon::bb::StatePublisher> state_pub;

  hal::DeviceMap device_map;
  bool has_device_map{false};
  std::shared_ptr<hal::TraceReplayCursor> trace_cursor;

  std::map<std::string, std::unique_ptr<domains::IDomainServer>> domain_servers;
  regime::RegimeStore regime_store;
  std::unique_ptr<regime::RegimeEngine> regime_engine;
  std::unique_ptr<regime::IRegimeServer> regime_server;

  std::unique_ptr<asio::io_context> io_ctx;
  std::unique_ptr<asio::executor_work_guard<asio::io_context::executor_type>> work_guard;
  std::unique_ptr<asio::steady_timer> domain_tick_timer;

  std::unique_ptr<IInstrumentServer> inst_server;
  std::unique_ptr<InstrumentCoordinator> coordinator;
  std::atomic<InstrumentCoordinator*> coord_ptr{nullptr};

  std::vector<std::unique_ptr<muon::bb::StateSubscriber>> overview_subs;
  std::mutex cache_mu;
  std::map<std::string, std::string> cached_topic_bytes;

  std::thread io_thread;
  std::atomic<bool> running{false};
  std::atomic<bool> stopping{false};

  explicit Impl(StationHostConfig c) : cfg(std::move(c)) {}

  void CacheTopicBytes(std::string_view topic, std::string_view payload) {
    std::lock_guard<std::mutex> lk(cache_mu);
    cached_topic_bytes[std::string(topic)] = std::string(payload);
  }

  std::string BuildOverviewProtoBytes(InstrumentCoordinator* c) {
    if (!c) return {};
    const auto s = c->SnapshotStatus();
    muon::v1::StationOverview ov;
    {
      auto* cs = ov.mutable_coordinator();
      cs->mutable_identity()->set_domain("coordinator");
      cs->mutable_identity()->set_instance_id(s.instance_id);
      cs->mutable_identity()->set_target_id(s.machine_id);
      cs->set_health(s.health == "fault" ? muon::v1::HEALTH_FAULT
                                         : (s.health == "degraded" ? muon::v1::HEALTH_DEGRADED
                                                                   : muon::v1::HEALTH_OK));
      cs->set_safety_state(std::string(CampaignStateMachine::ToString(s.safety)));
      cs->set_lifecycle_state(std::string(CampaignStateMachine::ToString(s.lifecycle)));
      cs->set_context_state(s.regime_label);
      cs->set_campaign_id(s.campaign_id);
      cs->set_current_run_id(s.last_baseline_run_id);
      cs->set_threshold_epoch_id(s.threshold_epoch_id);
      cs->set_geometry_epoch_id(1U);
      cs->mutable_lease()->set_holder(s.lease_held ? s.instance_id : std::string{"manual"});
      cs->mutable_lease()->set_token(s.lease_id);
      cs->mutable_lease()->set_manual_override(s.mode == "manual");
      cs->mutable_maintenance_bypass()->set_active(s.maintenance_bypass_active);
      cs->mutable_maintenance_bypass()->set_reason(s.maintenance_bypass_reason);
      cs->mutable_maintenance_bypass()->set_issued_by(s.maintenance_bypass_operator_id);
      cs->mutable_maintenance_bypass()->set_remaining_seconds(s.maintenance_bypass_remaining_s);
      if (!s.domains.degraded_detail.empty()) cs->add_degraded_domains(s.domains.degraded_detail);
      if (!s.safety_reason.empty()) cs->add_fault_domains(s.safety_reason);
    }

    std::lock_guard<std::mutex> lk(cache_mu);
    auto parse_into = [&](const std::string& topic, auto* msg) {
      auto it = cached_topic_bytes.find(topic);
      if (it != cached_topic_bytes.end() && !it->second.empty()) {
        (void)msg->ParseFromString(it->second);
      }
    };
    if (cached_topic_bytes.count("daq/status") > 0U) {
      parse_into("daq/status", ov.mutable_daq());
    }
    if (cached_topic_bytes.count("domains/hv/status") > 0U) {
      parse_into("domains/hv/status", ov.mutable_hv());
    }
    if (cached_topic_bytes.count("domains/lv/status") > 0U) {
      parse_into("domains/lv/status", ov.mutable_lv());
    }
    if (cached_topic_bytes.count("domains/gas/status") > 0U) {
      parse_into("domains/gas/status", ov.mutable_gas());
    }
    if (cached_topic_bytes.count("regime/status") > 0U) {
      parse_into("regime/status", ov.mutable_regime());
    }
    if (cached_topic_bytes.count("domains/pose/status") > 0U) {
      parse_into("domains/pose/status", ov.mutable_pose());
    }
    for (const char* et : {"domains/env/internal/status", "domains/env/external/status"}) {
      auto it = cached_topic_bytes.find(et);
      if (it != cached_topic_bytes.end()) {
        (void)ov.add_envs()->ParseFromString(it->second);
      }
    }
    for (const char* vt :
         {"domains/vibration/internal/status", "domains/vibration/external/status"}) {
      auto it = cached_topic_bytes.find(vt);
      if (it != cached_topic_bytes.end()) {
        (void)ov.add_vibrations()->ParseFromString(it->second);
      }
    }

    std::string out;
    (void)ov.SerializeToString(&out);
    return out;
  }

  void FeedRegimeFromCachedVibrations() {
    if (!regime_engine) return;
    std::vector<std::string> payloads;
    {
      std::lock_guard<std::mutex> lk(cache_mu);
      for (const char* vt :
           {"domains/vibration/external/status", "domains/vibration/internal/status"}) {
        auto it = cached_topic_bytes.find(vt);
        if (it != cached_topic_bytes.end()) {
          payloads.push_back(it->second);
        }
      }
    }
    const std::uint64_t now_utc = regime::RegimeEngine::NowUtcNs();
    const std::uint64_t now_mono = regime::RegimeEngine::NowMonoNs();
    std::vector<regime::SignalObservation> batch;
    for (const auto& bytes : payloads) {
      muon::v1::VibrationStatus vs;
      if (vs.ParseFromString(bytes)) {
        batch.push_back(VibProtoToObs(vs, now_utc));
      }
    }
    if (!batch.empty()) {
      (void)regime_engine->IngestObservations(batch);
      if (regime_server) regime_server->PublishCurrentStatus();
    } else {
      regime_engine->Tick(now_utc, now_mono);
    }
  }

  void TickDomains(double dt_s) {
    for (auto& kv : domain_servers) {
      if (kv.second) {
        (void)kv.second->TickOnce(dt_s);
      }
    }
    FeedRegimeFromCachedVibrations();
  }

  void ScheduleDomainTick() {
    if (!domain_tick_timer || stopping.load(std::memory_order_acquire)) {
      return;
    }
    const std::uint32_t period_ms = std::max<std::uint32_t>(50U, cfg.domain_tick_ms);
    domain_tick_timer->expires_after(std::chrono::milliseconds(period_ms));
    domain_tick_timer->async_wait([this, period_ms](const asio::error_code& ec) {
      if (ec || stopping.load(std::memory_order_acquire)) return;
      TickDomains(static_cast<double>(period_ms) / 1000.0);
      ScheduleDomainTick();
    });
  }
};

StationHost::StationHost(StationHostConfig config)
    : impl_(std::make_unique<Impl>(std::move(config))) {}

StationHost::~StationHost() { Stop(); }

bool StationHost::Start(std::string& error_out) {
  if (impl_->running.load(std::memory_order_acquire)) {
    return true;
  }
  impl_->stopping.store(false, std::memory_order_release);

  try {
    auto& c = impl_->cfg;
    if (!c.rpc_endpoint.empty()) {
      impl_->rpc_ep = c.rpc_endpoint;
    } else if (!c.ipc_dir.empty()) {
      std::filesystem::create_directories(c.ipc_dir);
      impl_->rpc_ep = "ipc://" + c.ipc_dir + "/station_rpc.ipc";
    } else {
      impl_->rpc_ep = "inproc://muon/station/" + c.instance_id + "/rpc";
    }

    if (!c.state_endpoint.empty()) {
      impl_->state_ep = c.state_endpoint;
    } else if (!c.ipc_dir.empty()) {
      std::filesystem::create_directories(c.ipc_dir);
      impl_->state_ep = "ipc://" + c.ipc_dir + "/station_state.ipc";
    } else {
      impl_->state_ep = "inproc://muon/station/" + c.instance_id + "/state";
    }

    const bool all_inproc = c.ipc_dir.empty() && IsInprocEndpoint(impl_->rpc_ep) &&
                            IsInprocEndpoint(impl_->state_ep) &&
                            IsInprocEndpoint(c.daq_rpc_endpoint) &&
                            IsInprocEndpoint(c.daq_state_endpoint) &&
                            IsInprocEndpoint(c.pipe_rpc_endpoint) &&
                            IsInprocEndpoint(c.pipe_state_endpoint);

    // Prepare configs BEFORE starting Backbone endpoints.
    hal::TraceLoadOptions trace_opts{};
    if (!c.device_map_path.empty()) {
      if (!hal::LoadDeviceMapFromTomlFile(c.device_map_path, impl_->device_map, error_out)) {
        return false;
      }
      impl_->has_device_map = true;
    }

    if (c.mode == StationMode::kReplay && !c.replay_csv_path.empty()) {
      if (impl_->has_device_map) {
        const auto pdevs = impl_->device_map.DevicesForDomain("pose");
        if (!pdevs.empty()) {
          trace_opts.pose_axis_map = pdevs.front().pose_axis_map;
          trace_opts.pose_axis_sign = pdevs.front().pose_axis_sign;
        }
        const auto vdevs = impl_->device_map.DevicesForDomain("vibration/internal");
        if (!vdevs.empty()) {
          trace_opts.velocity_scale = vdevs.front().velocity_scale;
        }
      }
      std::vector<hal::HistoricalStationFrame> frames;
      if (!hal::LoadShentieCsvTrace(c.replay_csv_path, frames, error_out, trace_opts)) {
        return false;
      }
      impl_->trace_cursor =
          std::make_shared<hal::TraceReplayCursor>(std::move(frames), c.replay_speedup);
      impl_->trace_cursor->StartMonotonicPlayback(c.replay_speedup);
    }

    CoordinatorOptions coord_opts{};
    coord_opts.campaign_id = c.campaign_id;
    coord_opts.instance_id = c.instance_id;
    coord_opts.daq_output_dir = c.daq_output_dir;
    coord_opts.channel_map_path = c.channel_map_path;
    coord_opts.contracts_dir = c.contracts_dir;
    coord_opts.work_dir = c.work_dir.empty() ? (c.db_dir + "/work") : c.work_dir;
    coord_opts.conditions_db_dir = c.db_dir + "/conditions";

    if (!c.topology_path.empty()) {
      if (!LoadStationTopologyFromTomlFile(c.topology_path, coord_opts.topology, error_out)) {
        return false;
      }
    } else {
      // Consolidated sensible defaults when no external topology file is provided.
      coord_opts.topology.machine_id =
          impl_->has_device_map ? impl_->device_map.machine_id : "shentie-device-3";
      coord_opts.topology.lv.presence = DomainPresence::kOptional;
      coord_opts.topology.hv.presence = DomainPresence::kRequired;
      coord_opts.topology.gas.presence = DomainPresence::kRequired;
      coord_opts.topology.env_internal.presence = DomainPresence::kRequired;
      coord_opts.topology.env_external.presence = DomainPresence::kOptional;
      coord_opts.topology.vibration_internal.presence = DomainPresence::kOptional;
      coord_opts.topology.vibration_external.presence = DomainPresence::kOptional;
      coord_opts.topology.pose.presence = DomainPresence::kOptional;
      coord_opts.topology.regimed.presence = DomainPresence::kOptional;
    }

    if (c.mode == StationMode::kReplay) {
      coord_opts.topology.safety.time_source = StationTimeSource::kReplay;
    }
    if (!c.daq_rpc_endpoint.empty()) {
      if (c.daq_rpc_endpoint == "none") {
        coord_opts.topology.daq.presence = DomainPresence::kDisabled;
      } else {
        coord_opts.topology.daq.presence = DomainPresence::kRequired;
        coord_opts.topology.daq.rpc_endpoint = c.daq_rpc_endpoint;
        coord_opts.topology.daq.url = c.daq_rpc_endpoint;
        coord_opts.topology.daq.state_endpoint = c.daq_state_endpoint;
      }
    } else if (!c.daq_client_factory && c.topology_path.empty()) {
      coord_opts.topology.daq.presence = DomainPresence::kDisabled;
    }

    if (!c.pipe_rpc_endpoint.empty()) {
      if (c.pipe_rpc_endpoint == "none") {
        coord_opts.topology.dqm.presence = DomainPresence::kDisabled;
      } else {
        coord_opts.topology.dqm.presence = DomainPresence::kOptional;
        coord_opts.topology.dqm.rpc_endpoint = c.pipe_rpc_endpoint;
        coord_opts.topology.dqm.url = c.pipe_rpc_endpoint;
        coord_opts.topology.dqm.state_endpoint = c.pipe_state_endpoint;
      }
    } else if (!c.dqm_client_factory && c.topology_path.empty()) {
      coord_opts.topology.dqm.presence = DomainPresence::kDisabled;
    }

    CampaignConfig camp_cfg = MakeDefaultLab3SigmaConfig();
    if (!c.campaign_config_path.empty()) {
      if (!LoadCampaignConfigAuto(c.campaign_config_path, camp_cfg, error_out)) {
        return false;
      }
      coord_opts.campaign_config_path = c.campaign_config_path;
    }

    std::filesystem::create_directories(c.db_dir);
    if (!impl_->regime_store.Open(c.db_dir + "/regime", error_out)) {
      return false;
    }

    // 1. Create single shared BackboneContext + NodeHost + StatePublisher.
    impl_->bb_ctx = std::make_unique<muon::bb::BackboneContext>(all_inproc ? 0 : 1);
    impl_->node_host = std::make_unique<muon::bb::NodeHost>(*impl_->bb_ctx);
    impl_->rpc_endpoint_ptr = &impl_->node_host->add_endpoint("station", impl_->rpc_ep);
    impl_->state_pub = std::make_unique<muon::bb::StatePublisher>(*impl_->bb_ctx, impl_->state_ep);

    // 2. Register all consolidated domain servers onto shared endpoint + publisher.
    const std::vector<std::string> domains = {
        "lv",           "hv",           "gas",          "env/internal",
        "env/external", "vibration/internal", "vibration/external", "pose",
    };
    for (const auto& dom : domains) {
      domains::DomainServerConfig dcfg{};
      dcfg.domain_instance = dom;
      dcfg.target_id = coord_opts.topology.machine_id;
      dcfg.rpc_endpoint = impl_->rpc_ep;
      dcfg.state_endpoint = impl_->state_ep;
      dcfg.shared_context = impl_->bb_ctx.get();
      dcfg.shared_rpc_endpoint = impl_->rpc_endpoint_ptr;
      dcfg.shared_state_pub = impl_->state_pub.get();
      dcfg.require_lease_for_commands = c.require_lease_for_domains;
      dcfg.enable_background_loop = false;
      dcfg.read_only = c.read_only;
      dcfg.publish_base_topic_alias = (dom == "env/internal" || dom == "vibration/internal");
      if (dom == "hv") {
        dcfg.local_env_rpc_endpoint = impl_->rpc_ep;
        dcfg.local_env_rpc_service = "env/internal";
      }

      domains::DomainAdaptersBinding bind{};
      if (impl_->has_device_map &&
          (c.mode == StationMode::kGen1 || c.sim_modbus_bus || !c.sim_modbus_buses.empty())) {
        bind = domains::BuildModbusAdaptersFromDeviceMap(
            impl_->device_map, dom, c.sim_modbus_bus,
            c.sim_modbus_buses.empty() ? nullptr : &c.sim_modbus_buses);
      }
      if (impl_->has_device_map && dom == "pose") {
        const auto pdevs = impl_->device_map.DevicesForDomain("pose");
        if (!pdevs.empty()) {
          dcfg.pose_ref_roll_deg = pdevs.front().pose_ref_roll_deg;
          dcfg.pose_ref_pitch_deg = pdevs.front().pose_ref_pitch_deg;
          dcfg.pose_tilt_warn_deg = pdevs.front().pose_tilt_warn_deg;
        }
      }
      if (impl_->trace_cursor) {
        bind.trace_cursor = impl_->trace_cursor;
      }

      auto srv = domains::MakeBackboneDomainServer(dcfg, std::move(bind));
      if (!srv->Start(error_out)) {
        Stop();
        return false;
      }
      impl_->domain_servers.emplace(dom, std::move(srv));
    }

    // 3. Register consolidated RegimeEngine + BackboneRegimeServer onto shared endpoint + publisher.
    regime::RegimeEngineConfig reng_cfg{};
    reng_cfg.campaign_id = c.campaign_id;
    reng_cfg.instance_id = c.instance_id + "-regime";
    impl_->regime_engine = std::make_unique<regime::RegimeEngine>(reng_cfg, &impl_->regime_store);

    regime::RegimeServerConfig rsrv_cfg{};
    rsrv_cfg.rpc_endpoint = impl_->rpc_ep;
    rsrv_cfg.state_endpoint = impl_->state_ep;
    rsrv_cfg.instance_id = reng_cfg.instance_id;
    rsrv_cfg.shared_context = impl_->bb_ctx.get();
    rsrv_cfg.shared_rpc_endpoint = impl_->rpc_endpoint_ptr;
    rsrv_cfg.shared_state_pub = impl_->state_pub.get();

    regime::RegimeServerCallbacks rcb{};
    rcb.get_status = [this]() { return impl_->regime_engine->SnapshotStatus(); };
    rcb.ingest_observations = [this](const std::vector<regime::SignalObservation>& batch) {
      return impl_->regime_engine->IngestObservations(batch);
    };
    rcb.get_backfill = [this](std::uint64_t since_id, std::size_t limit) {
      return impl_->regime_engine->DrainOrQueryBackfill(since_id, limit);
    };
    rcb.get_openmetrics = [this]() { return impl_->regime_engine->RenderOpenMetrics(); };

    impl_->regime_server = regime::MakeBackboneRegimeServer(rsrv_cfg, std::move(rcb));
    impl_->regime_engine->AttachServer(impl_->regime_server.get());
    if (!impl_->regime_server->Start(error_out)) {
      Stop();
      return false;
    }

    // 4. Register BackboneInstrumentServer onto shared endpoint + publisher BEFORE bind!
    InstrumentServerConfig isrv_cfg{};
    isrv_cfg.rpc_endpoint = impl_->rpc_ep;
    isrv_cfg.state_endpoint = impl_->state_ep;
    isrv_cfg.instance_id = c.instance_id;
    isrv_cfg.shared_context = impl_->bb_ctx.get();
    isrv_cfg.shared_rpc_endpoint = impl_->rpc_endpoint_ptr;
    isrv_cfg.shared_state_pub = impl_->state_pub.get();

    auto safe_coord = [this]() -> InstrumentCoordinator* {
      return impl_->coord_ptr.load(std::memory_order_acquire);
    };
    InstrumentServerCallbacks icb{};
    icb.get_status = [safe_coord]() {
      auto* p = safe_coord();
      return p ? p->SnapshotStatus() : InstrumentStatusSnapshot{};
    };
    icb.start_campaign = [safe_coord]() {
      auto* p = safe_coord();
      return p ? p->RequestStartCampaign()
               : ControlActionResult{false, 503, "STARTING", "coordinator starting", {}};
    };
    icb.stop_campaign = [safe_coord]() {
      auto* p = safe_coord();
      return p ? p->RequestStopCampaign()
               : ControlActionResult{false, 503, "STARTING", "coordinator starting", {}};
    };
    icb.set_mode = [safe_coord](const ModeChangeRequest& r) {
      auto* p = safe_coord();
      return p ? p->RequestSetMode(r)
               : ControlActionResult{false, 503, "STARTING", "coordinator starting", {}};
    };
    icb.safety_ack = [safe_coord](const SafetyAckRequest& r) {
      auto* p = safe_coord();
      return p ? p->RequestSafetyAck(r)
               : ControlActionResult{false, 503, "STARTING", "coordinator starting", {}};
    };
    icb.safety_bypass = [safe_coord](const SafetyBypassRequest& r) {
      auto* p = safe_coord();
      return p ? p->RequestSafetyBypass(r)
               : ControlActionResult{false, 503, "STARTING", "coordinator starting", {}};
    };
    icb.get_openmetrics = [safe_coord]() {
      auto* p = safe_coord();
      return p ? p->RenderOpenMetrics() : std::string{};
    };
    icb.fill_overview_proto_bytes = [this, safe_coord]() {
      return impl_->BuildOverviewProtoBytes(safe_coord());
    };

    impl_->inst_server = MakeBackboneInstrumentServer(isrv_cfg, std::move(icb));
    if (!impl_->inst_server->Start(error_out)) {
      Stop();
      return false;
    }

    // 5. Bind ALL Backbone sockets BEFORE any StateSubscriber or RpcClient connects (ZMQ inproc:// rule!).
    impl_->state_pub->start();
    impl_->node_host->start_all();

    // 6. Attach overview cache subscriber(s).
    {
      auto sub = std::make_unique<muon::bb::StateSubscriber>(*impl_->bb_ctx, impl_->state_ep);
      sub->subscribe("domains/");
      sub->subscribe("regime/");
      sub->set_handler([this](std::string_view topic, std::string_view payload) {
        impl_->CacheTopicBytes(topic, payload);
      });
      sub->start();
      impl_->overview_subs.push_back(std::move(sub));
    }
    if (!c.daq_state_endpoint.empty() && c.daq_state_endpoint != "none") {
      auto sub =
          std::make_unique<muon::bb::StateSubscriber>(*impl_->bb_ctx, c.daq_state_endpoint);
      sub->subscribe("daq/");
      sub->set_handler([this](std::string_view topic, std::string_view payload) {
        impl_->CacheTopicBytes(topic, payload);
      });
      sub->start();
      impl_->overview_subs.push_back(std::move(sub));
    }

    // Populate initial LVC domain/regime states immediately.
    impl_->TickDomains(0.05);

    // 7. Wire InstrumentCoordinator clients pointing at shared rpc_ep + optional external DAQ/Pipe.
    coord_opts.topology.lv.rpc_endpoint = impl_->rpc_ep;
    coord_opts.topology.hv.rpc_endpoint = impl_->rpc_ep;
    coord_opts.topology.gas.rpc_endpoint = impl_->rpc_ep;
    coord_opts.topology.env_internal.rpc_endpoint = impl_->rpc_ep;
    coord_opts.topology.env_external.rpc_endpoint = impl_->rpc_ep;
    coord_opts.topology.vibration_internal.rpc_endpoint = impl_->rpc_ep;
    coord_opts.topology.vibration_external.rpc_endpoint = impl_->rpc_ep;
    coord_opts.topology.pose.rpc_endpoint = impl_->rpc_ep;
    coord_opts.topology.regimed.rpc_endpoint = impl_->rpc_ep;

    const int rto = static_cast<int>(coord_opts.topology.safety.domain_read_timeout_ms);
    StationDomainClients dom_clients{};
    if (coord_opts.topology.regimed.presence != DomainPresence::kDisabled) {
      dom_clients.context =
          MakeBackboneContextServiceClient(*impl_->bb_ctx, impl_->rpc_ep, rto);
    }
    if (coord_opts.topology.lv.presence != DomainPresence::kDisabled) {
      dom_clients.lv = MakeBackboneLvDomainClient(*impl_->bb_ctx, impl_->rpc_ep, rto, "lv");
    }
    if (coord_opts.topology.hv.presence != DomainPresence::kDisabled) {
      dom_clients.hv = MakeBackboneHvDomainClient(*impl_->bb_ctx, impl_->rpc_ep, rto, "hv");
    }
    if (coord_opts.topology.gas.presence != DomainPresence::kDisabled) {
      dom_clients.gas = MakeBackboneGasDomainClient(*impl_->bb_ctx, impl_->rpc_ep, rto, "gas");
    }
    if (coord_opts.topology.env_internal.presence != DomainPresence::kDisabled) {
      dom_clients.env_internal =
          MakeBackboneEnvDomainClient(*impl_->bb_ctx, impl_->rpc_ep, rto, "env/internal");
    }
    if (coord_opts.topology.env_external.presence != DomainPresence::kDisabled) {
      dom_clients.env_external =
          MakeBackboneEnvDomainClient(*impl_->bb_ctx, impl_->rpc_ep, rto, "env/external");
    }
    if (coord_opts.topology.vibration_internal.presence != DomainPresence::kDisabled) {
      dom_clients.vibration_internal = MakeBackboneVibrationDomainClient(
          *impl_->bb_ctx, impl_->rpc_ep, rto, "vibration/internal");
    }
    if (coord_opts.topology.vibration_external.presence != DomainPresence::kDisabled) {
      dom_clients.vibration_external = MakeBackboneVibrationDomainClient(
          *impl_->bb_ctx, impl_->rpc_ep, rto, "vibration/external");
    }
    if (coord_opts.topology.pose.presence != DomainPresence::kDisabled) {
      dom_clients.pose =
          MakeBackbonePoseDomainClient(*impl_->bb_ctx, impl_->rpc_ep, rto, "pose");
    }

    std::unique_ptr<IDaqServiceClient> daq_client;
    if (c.daq_client_factory) {
      daq_client = c.daq_client_factory();
    } else if (coord_opts.topology.daq.presence != DomainPresence::kDisabled &&
               !coord_opts.topology.daq.effective_rpc_endpoint().empty()) {
      daq_client = MakeBackboneDaqServiceClient(
          *impl_->bb_ctx, coord_opts.topology.daq.effective_rpc_endpoint(), 5000,
          coord_opts.topology.daq.state_endpoint);
    }

    std::unique_ptr<IDqmServiceClient> dqm_client;
    if (c.dqm_client_factory) {
      dqm_client = c.dqm_client_factory();
    } else if (coord_opts.topology.dqm.presence != DomainPresence::kDisabled &&
               !coord_opts.topology.dqm.effective_rpc_endpoint().empty()) {
      dqm_client = MakeBackboneDqmServiceClient(
          *impl_->bb_ctx, coord_opts.topology.dqm.effective_rpc_endpoint(), rto,
          coord_opts.topology.dqm.state_endpoint);
    }

    std::unique_ptr<ICalibrationRunner> calib_runner =
        c.calib_runner_factory ? c.calib_runner_factory()
                               : MakeSubprocessCalibrationRunner(c.calib_bin);

    impl_->io_ctx = std::make_unique<asio::io_context>();
    impl_->work_guard = std::make_unique<asio::executor_work_guard<asio::io_context::executor_type>>(
        asio::make_work_guard(*impl_->io_ctx));

    impl_->coordinator = std::make_unique<InstrumentCoordinator>(
        *impl_->io_ctx, coord_opts, camp_cfg, std::move(daq_client), std::move(dqm_client),
        std::move(calib_runner), nullptr, std::move(dom_clients));
    impl_->coord_ptr.store(impl_->coordinator.get(), std::memory_order_release);
    impl_->coordinator->AttachServer(impl_->inst_server.get());

    impl_->domain_tick_timer = std::make_unique<asio::steady_timer>(*impl_->io_ctx);
    impl_->ScheduleDomainTick();

    impl_->io_thread = std::thread([this]() { impl_->io_ctx->run(); });
    impl_->inst_server->PublishCurrentState();
    impl_->running.store(true, std::memory_order_release);

    if (c.auto_start) {
      (void)impl_->coordinator->RequestStartCampaign();
    }
    return true;
  } catch (const std::exception& ex) {
    error_out = ex.what();
    Stop();
    return false;
  }
}

void StationHost::Stop() {
  impl_->stopping.store(true, std::memory_order_release);
  impl_->running.store(false, std::memory_order_release);
  impl_->coord_ptr.store(nullptr, std::memory_order_release);

  if (impl_->domain_tick_timer) {
    try {
      impl_->domain_tick_timer->cancel();
    } catch (...) {
    }
  }
  if (impl_->coordinator) {
    impl_->coordinator->Shutdown();
  }
  if (impl_->work_guard) {
    impl_->work_guard->reset();
  }
  if (impl_->io_ctx) {
    impl_->io_ctx->stop();
  }
  if (impl_->io_thread.joinable()) {
    impl_->io_thread.join();
  }
  impl_->domain_tick_timer.reset();
  impl_->coordinator.reset();
  impl_->work_guard.reset();
  impl_->io_ctx.reset();

  for (auto& sub : impl_->overview_subs) {
    if (sub) sub->stop();
  }
  impl_->overview_subs.clear();

  if (impl_->inst_server) {
    impl_->inst_server->Stop();
    impl_->inst_server.reset();
  }
  if (impl_->regime_server) {
    impl_->regime_server->Stop();
    impl_->regime_server.reset();
  }
  for (auto& kv : impl_->domain_servers) {
    if (kv.second) kv.second->Stop();
  }
  impl_->domain_servers.clear();

  if (impl_->node_host) {
    impl_->node_host->stop_all();
    impl_->node_host.reset();
  }
  impl_->rpc_endpoint_ptr = nullptr;
  if (impl_->state_pub) {
    impl_->state_pub->stop();
    impl_->state_pub.reset();
  }
  impl_->regime_engine.reset();
  impl_->regime_store.Close();
  if (impl_->bb_ctx) {
    impl_->bb_ctx->shutdown();
    impl_->bb_ctx.reset();
  }
}

void StationHost::TickDomainsOnce(double dt_s) { impl_->TickDomains(dt_s); }

muon::bb::BackboneContext* StationHost::backbone_context() noexcept { return impl_->bb_ctx.get(); }

int StationHost::backbone_io_threads() const noexcept {
  return impl_->bb_ctx ? impl_->bb_ctx->io_threads() : -1;
}

const std::string& StationHost::rpc_endpoint() const noexcept { return impl_->rpc_ep; }

const std::string& StationHost::state_endpoint() const noexcept { return impl_->state_ep; }

InstrumentCoordinator* StationHost::coordinator() noexcept { return impl_->coordinator.get(); }

domains::IDomainServer* StationHost::domain_server(std::string_view domain) const {
  const auto it = impl_->domain_servers.find(std::string(domain));
  return (it != impl_->domain_servers.end()) ? it->second.get() : nullptr;
}

regime::RegimeEngine* StationHost::regime_engine() noexcept {
  return impl_->regime_engine.get();
}

}  // namespace muon::instrument
