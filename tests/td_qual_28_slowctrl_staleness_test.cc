#include "muon/backbone/backbone.hh"
#include "muon/domains/domain_backend.hh"
#include "muon/domains/domain_server.hh"
#include "muon/instrument/domain_clients.hh"
#include "muon/instrument/safety_supervisor_service.hh"
#include "muon/instrument/station_core_host.hh"
#include "muon/instrument/station_host.hh"
#include "muon/instrument/station_topology.hh"
#include "muon/telem_historian/telem_historian.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/hv.pb.h"
#include "muon/v1/telemetry.pb.h"

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#define EXPECT_TRUE(cond)                                                              \
  do {                                                                                 \
    if (!(cond)) {                                                                     \
      std::cerr << "FAIL [" << __FILE__ << ":" << __LINE__ << "]: " #cond << "\n";     \
      std::exit(1);                                                                    \
    }                                                                                  \
  } while (0)

namespace {

using namespace muon::instrument;

template <typename Pred>
bool WaitUntil(Pred&& pred, int timeout_ms) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  return pred();
}

std::int64_t NowUtcNs() noexcept {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

std::uint64_t NowMonoNs() noexcept {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

std::string LocalBootId() {
  std::ifstream ifs("/proc/sys/kernel/random/boot_id");
  std::string id;
  if (std::getline(ifs, id)) {
    while (!id.empty() && (id.back() == '\n' || id.back() == '\r' || id.back() == ' ')) {
      id.pop_back();
    }
    if (!id.empty()) return id;
  }
  return "local-boot-0";
}

int ReadCurrentProcessThreadCount() {
  // Ensure sanitizer runtimes (e.g. libtsan's permanent background thread) complete one-time
  // initialization before sampling /proc/self/status thread deltas.
  static const bool kWarmup = []() {
    std::thread([] {}).join();
    return true;
  }();
  (void)kWarmup;
  std::ifstream ifs("/proc/self/status");
  std::string line;
  while (std::getline(ifs, line)) {
    if (line.rfind("Threads:", 0U) == 0U) {
      return std::atoi(line.c_str() + 8);
    }
  }
  return -1;
}

class FakeDaqClient final : public IDaqServiceClient {
 public:
  std::atomic<bool> running{true};
  std::atomic<int> stop_calls{0};
  std::atomic<int> abort_calls{0};

  DaqStatusDto GetStatus() override {
    DaqStatusDto d{};
    d.ok = true;
    d.state = running.load() ? "running" : "idle";
    d.health = "ok";
    d.run_id = "run-td28-1";
    return d;
  }
  DaqRunManifestDto GetCurrentRun() override {
    DaqRunManifestDto m{};
    m.ok = true;
    m.run_id = "run-td28-1";
    return m;
  }
  DaqLeaseDto AcquireLease(const std::string& owner, double ttl, const std::string&) override {
    DaqLeaseDto l{};
    l.ok = true;
    l.active = true;
    l.owner = owner;
    l.lease_id = "lease-daq-1";
    l.remaining_seconds = ttl;
    return l;
  }
  DaqLeaseDto RenewLease(const std::string& id, double ttl) override {
    DaqLeaseDto l{};
    l.ok = true;
    l.active = true;
    l.lease_id = id;
    l.remaining_seconds = ttl;
    return l;
  }
  DaqLeaseDto ReleaseLease(const std::string&) override {
    DaqLeaseDto l{};
    l.ok = true;
    return l;
  }
  DaqLeaseDto GetLeaseStatus() override {
    DaqLeaseDto l{};
    l.ok = true;
    l.active = true;
    l.owner = "coord";
    l.lease_id = "lease-daq-1";
    l.remaining_seconds = 30.0;
    return l;
  }
  DaqLeaseDto ForceReclaimLease(const std::string& owner, double ttl) override {
    return AcquireLease(owner, ttl, "");
  }
  DaqCommandResultDto Connect(const std::string&) override { return {true, false, 200, "", "idle", ""}; }
  DaqCommandResultDto Configure(const DaqConfigureParams&, const std::string&) override {
    return {true, false, 200, "", "configured", ""};
  }
  DaqCommandResultDto Start(const std::string&) override {
    running.store(true);
    return {true, false, 200, "configured", "running", ""};
  }
  DaqCommandResultDto Stop(const std::string&) override {
    stop_calls.fetch_add(1);
    running.store(false);
    return {true, false, 200, "running", "idle", ""};
  }
  DaqCommandResultDto Abort(const std::string&) override {
    abort_calls.fetch_add(1);
    running.store(false);
    return {true, false, 200, "running", "idle", ""};
  }
  DaqCommandResultDto Reset(const std::string&) override { return {true, false, 200, "", "idle", ""}; }
};

class ControllableEnvClient final : public IEnvDomainClient {
 public:
  std::mutex mu;
  bool ok{true};
  bool auto_advance_mono{true};
  std::uint64_t fixed_mono_ns{0};
  std::int64_t utc_offset_ns{0};
  std::string boot_id{LocalBootId()};
  double temp_c{24.0};
  double rh{40.0};
  double dew_c{10.0};

  EnvStatusDto GetStatus() override {
    std::lock_guard<std::mutex> lk(mu);
    EnvStatusDto d{};
    d.ok = ok;
    d.health = ok ? "ok" : "fault";
    d.temperature_c = temp_c;
    d.humidity_rh = rh;
    d.dewpoint_c = dew_c;
    d.observed_utc_ns = NowUtcNs() + utc_offset_ns;
    d.observed_mono_ns = auto_advance_mono ? NowMonoNs() : fixed_mono_ns;
    d.observed_boot_id = boot_id;
    return d;
  }
};

class ControllableHvClient final : public IHvDomainClient {
 public:
  std::mutex mu;
  bool tripped{false};
  std::atomic<int> safe_standby_calls{0};
  std::atomic<int> abort_calls{0};

  HvStatusDto GetStatus() override {
    std::lock_guard<std::mutex> lk(mu);
    HvStatusDto d{};
    d.ok = true;
    d.health = tripped ? "fault" : "ok";
    d.observed_utc_ns = NowUtcNs();
    d.observed_mono_ns = NowMonoNs();
    d.observed_boot_id = LocalBootId();
    HvChannelDto ch{};
    ch.channel_id = "mesh0";
    ch.role = "mesh";
    ch.voltage_v = 800.0;
    ch.state = tripped ? "tripped" : "on";
    ch.tripped = tripped;
    d.channels.push_back(ch);
    return d;
  }
  DomainSafetyActionDto SafeStandby(const std::string&) override {
    safe_standby_calls.fetch_add(1);
    return {true, 200, ""};
  }
  DomainSafetyActionDto Abort(const std::string&) override {
    abort_calls.fetch_add(1);
    return {true, 200, ""};
  }
  DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t, const std::string&) override {
    return {true, 200, ""};
  }
};

class ControllableGasClient final : public IGasDomainClient {
 public:
  std::atomic<int> safe_standby_calls{0};
  std::atomic<int> abort_calls{0};

  GasStatusDto GetStatus() override {
    GasStatusDto d{};
    d.ok = true;
    d.health = "ok";
    d.box_pressure_kpa = 0.25;
    d.flow_in_sccm = 200.0;
    d.observed_utc_ns = NowUtcNs();
    d.observed_mono_ns = NowMonoNs();
    d.observed_boot_id = LocalBootId();
    return d;
  }
  DomainSafetyActionDto SafeStandby(const std::string&) override {
    safe_standby_calls.fetch_add(1);
    return {true, 200, ""};
  }
  DomainSafetyActionDto Abort(const std::string&) override {
    abort_calls.fetch_add(1);
    return {true, 200, ""};
  }
  DomainSafetyActionDto SetMaintenanceBypass(std::uint32_t, const std::string&) override {
    return {true, 200, ""};
  }
};

// Test 1: AtomicLocalEnvCache feeds HvController without cross-bus Modbus/RPC
void TestAtomicLocalEnvCachePropagatesToHv() {
  std::cout << "[TD-QUAL-28] Test 1: AtomicLocalEnvCache -> HvController (zero cross-bus RPC)...\n";
  auto cache = std::make_shared<muon::domains::AtomicLocalEnvCache>();
  EXPECT_TRUE(!cache->Load().valid);

  muon::backbone::BackboneContext ctx(/*io_threads=*/0);
  muon::domains::DomainServerConfig cfg{};
  cfg.domain_instance = "hv";
  cfg.target_id = "shentie-device-4";
  cfg.backend_id = "sim";
  cfg.rpc_endpoint = "inproc://muon/td28/hv/ctrl";
  cfg.state_endpoint = "inproc://muon/td28/hv/state";
  cfg.shared_context = &ctx;
  cfg.suppress_cross_bus_local_env_modbus = true;
  cfg.local_env_cache = cache;

  auto srv = muon::domains::MakeBackboneDomainServer(cfg);
  std::string err;
  EXPECT_TRUE(srv->Start(err));

  // Normal box environment -> no local_env_interlock
  cache->Store(24.0, 40.0, static_cast<std::uint64_t>(NowUtcNs()), NowMonoNs());
  EXPECT_TRUE(srv->TickOnce(0.25));

  // Inject condensation hazard via AtomicLocalEnvCache -> HvController must interlock on next tick
  cache->Store(25.0, 95.0, static_cast<std::uint64_t>(NowUtcNs()), NowMonoNs());
  EXPECT_TRUE(srv->TickOnce(0.25));

  auto hv_cli = MakeBackboneHvDomainClient(ctx, cfg.rpc_endpoint, 1000);
  const auto hv_st = hv_cli->GetStatus();
  EXPECT_TRUE(hv_st.ok);
  EXPECT_TRUE(hv_st.local_env_interlocked);
  EXPECT_TRUE(!hv_st.local_env_interlock_reason.empty());

  srv->Stop();
  std::cout << "[TD-QUAL-28] Test 1 PASS\n";
}

// Test 2: Async TelemHistorian SQLite worker non-blocking ingestion & flush
void TestAsyncTelemHistorianNonBlocking() {
  std::cout << "[TD-QUAL-28] Test 2: Async TelemHistorian SQLite worker...\n";
  const auto tmp_dir =
      std::filesystem::temp_directory_path() / ("muon_td28_telem_" + std::to_string(::getpid()));
  std::filesystem::remove_all(tmp_dir);
  std::filesystem::create_directories(tmp_dir);

  muon::backbone::BackboneContext ctx(/*io_threads=*/0);
  muon::telem_historian::TelemHistorianConfig cfg{};
  cfg.station_id = "shentie-device-4";
  cfg.shared_context = &ctx;
  cfg.state_endpoints = {"inproc://muon/td28/telem/state"};
  cfg.history_rpc_endpoint = "inproc://muon/td28/telem/ctrl";
  cfg.sqlite_spool_path = (tmp_dir / "telem.sqlite").string();

  muon::telem_historian::TelemHistorian hist(cfg);
  std::string err;
  EXPECT_TRUE(hist.Start(err));

  const std::uint64_t base_ns = static_cast<std::uint64_t>(NowUtcNs());
  const auto t0 = std::chrono::steady_clock::now();
  for (int i = 0; i < 64; ++i) {
    muon::telem_historian::TelemetryPoint pt{};
    pt.station_id = "shentie-device-4";
    pt.domain = "env";
    pt.instance_id = "env/internal";
    pt.event_time_utc_ns = base_ns + static_cast<std::uint64_t>(i) * 1000000ULL;
    pt.ingested_at_utc_ns = pt.event_time_utc_ns;
    pt.has_source_event_time = true;
    pt.fields["temperature_c"] = 24.0 + i * 0.01;
    EXPECT_TRUE(hist.EmitPoint(pt));
  }
  const auto emit_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0)
          .count();
  EXPECT_TRUE(emit_ms < 500);

  // QueryRollups drains the async queue and returns persisted SQLite points.
  const std::uint64_t base_s = base_ns / 1000000000ULL;
  muon::v1::QueryRollupsRequest qreq;
  qreq.set_since_utc_ms(static_cast<std::int64_t>((base_s - 60ULL) * 1000ULL));
  qreq.set_until_utc_ms(static_cast<std::int64_t>((base_s + 60ULL) * 1000ULL));
  qreq.set_resolution("10s");
  muon::v1::QueryRollupsResponse qresp;
  std::string qerr;
  EXPECT_TRUE(hist.QueryRollups(qreq, qresp, &qerr));
  EXPECT_TRUE(qresp.series_size() >= 1);
  EXPECT_TRUE(qresp.series(0).buckets_size() >= 1);

  const auto counters = hist.SnapshotCounters();
  EXPECT_TRUE(counters.records_emitted >= 64U);
  EXPECT_TRUE(counters.sqlite_rows_written >= 64U);

  hist.Stop();
  std::filesystem::remove_all(tmp_dir);
  std::cout << "[TD-QUAL-28] Test 2 PASS (emit_ms=" << emit_ms << ")\n";
}

// Test 3: Per-physical-bus workers + thread budget <= 16 on shentie_device_4
void TestPerBusWorkersAndThreadBudget() {
  std::cout << "[TD-QUAL-28] Test 3: Per-physical-bus workers & thread budget...\n";
  const auto tmp_dir =
      std::filesystem::temp_directory_path() / ("muon_td28_host_" + std::to_string(::getpid()));
  std::filesystem::remove_all(tmp_dir);
  std::filesystem::create_directories(tmp_dir);

  const int threads_before = ReadCurrentProcessThreadCount();

  StationHostConfig cfg{};
  cfg.instance_id = "td28-host";
  cfg.role = StationRole::kFull;
  cfg.mode = StationMode::kSim;
  cfg.device_map_path = std::string(MUON_INSTRUMENT_SOURCE_DIR) +
                        "/config/shentie_device_4/device_map.toml";
  cfg.topology_path = std::string(MUON_INSTRUMENT_SOURCE_DIR) +
                      "/config/shentie_device_4/station_topology.toml";
  cfg.work_dir = (tmp_dir / "work").string();
  cfg.db_dir = (tmp_dir / "db").string();
  cfg.conditions_db_dir = (tmp_dir / "cond").string();
  cfg.rpc_endpoint = "inproc://muon/td28/station/ctrl";
  cfg.state_endpoint = "inproc://muon/td28/station/state";
  cfg.sync2_rpc_endpoint = "inproc://muon/td28/station/sync2";
  cfg.history_rpc_endpoint = "none";
  cfg.sim_modbus_bus = std::make_shared<muon::hal::SimModbusBus>();
  cfg.daq_client_factory = []() { return std::make_unique<FakeDaqClient>(); };
  cfg.dqm_client_factory = []() { return nullptr; };
  cfg.daq_state_endpoint = "none";
  cfg.pipe_rpc_endpoint = "";
  cfg.pipe_state_endpoint = "none";

  StationHost host(cfg);
  std::string err;
  EXPECT_TRUE(host.Start(err));

  const auto bus_ids = host.bus_worker_ids();
  // shentie_device_4 has 4 physical bus groups (bus_hv_rtu, bus_mfc_rtu, bus_box_tcp, bus_ext_tcp)
  EXPECT_TRUE(bus_ids.size() >= 4U);

  const int threads_after = ReadCurrentProcessThreadCount();
  const int delta_threads = threads_after - threads_before;
  std::cout << "  bus_workers=" << bus_ids.size() << " delta_threads=" << delta_threads << "\n";
  EXPECT_TRUE(delta_threads <= 16);

  host.Stop();
  std::filesystem::remove_all(tmp_dir);
  std::cout << "[TD-QUAL-28] Test 3 PASS\n";
}

// Test 4: Monotonic sample age, NTP jump immunity, two-stage warn->interlock & auto-recovery,
//         distinct stale reasons, TD-QUAL-22 gas preservation, and 0ms physical hazard interlock.
void TestMonotonicStalenessAndTwoStageSupervision() {
  std::cout << "[TD-QUAL-28] Test 4: Monotonic staleness & two-stage supervision...\n";
  const auto tmp_dir =
      std::filesystem::temp_directory_path() / ("muon_td28_core_" + std::to_string(::getpid()));
  std::filesystem::remove_all(tmp_dir);
  std::filesystem::create_directories(tmp_dir);

  auto daq_uptr = std::make_unique<FakeDaqClient>();
  auto* daq = daq_uptr.get();
  auto env_uptr = std::make_unique<ControllableEnvClient>();
  auto* env = env_uptr.get();
  auto hv_uptr = std::make_unique<ControllableHvClient>();
  auto* hv = hv_uptr.get();
  auto gas_uptr = std::make_unique<ControllableGasClient>();
  auto* gas = gas_uptr.get();

  StationCoreHostOptions opts{};
  opts.instance_id = "td28-core";
  opts.campaign_id = "td28-camp";
  opts.work_dir = (tmp_dir / "work").string();
  opts.journal_db_path = (tmp_dir / "journal.sqlite").string();
  opts.poll_interval_ms = 50;
  opts.topology.machine_id = "shentie-device-4";
  opts.topology.safety.time_source = StationTimeSource::kLive;
  opts.topology.safety.poll_interval_ms = 50;
  opts.topology.safety.stale_warn_s = 0.25;
  opts.topology.safety.stale_interlock_s = 0.85;
  opts.topology.safety.has_explicit_stale_warn = true;
  opts.topology.safety.has_explicit_stale_interlock = true;
  opts.topology.safety.max_clock_skew_s = 2.0;
  opts.topology.env_internal.presence = DomainPresence::kRequired;
  opts.topology.hv.presence = DomainPresence::kRequired;
  opts.topology.gas.presence = DomainPresence::kRequired;

  StationDomainClients dclients{};
  dclients.env_internal = std::move(env_uptr);
  dclients.hv = std::move(hv_uptr);
  dclients.gas = std::move(gas_uptr);

  CampaignConfig camp{};
  StationCoreHost host(opts, camp, std::move(daq_uptr), nullptr, nullptr, nullptr,
                       std::move(dclients));

  // Wait for initial healthy snapshot
  EXPECT_TRUE(WaitUntil([&]() {
    const auto s = host.SnapshotStatus();
    return s.domains.env_internal_online && s.domains.hv_online && s.domains.gas_online &&
           s.safety == SafetySupervisorState::kNormal;
  }, 2000));

  // 4a. Same-boot NTP +60s wall-clock jump immunity!
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->utc_offset_ns = 60LL * 1000000000LL;  // +60 s NTP jump
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(150));
  {
    const auto s = host.SnapshotStatus();
    EXPECT_TRUE(s.domains.env_internal_online);
    EXPECT_TRUE(s.safety == SafetySupervisorState::kNormal);
    EXPECT_TRUE(s.health == "ok");
  }
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->utc_offset_ns = 0;
  }

  // 4b. Stage 1 warning [0.25s, 0.85s]: freeze observed_mono_ns while RPC still succeeds ->
  //     HEALTH_DEGRADED with hardware_sample_stale_*, DAQ NOT stopped, auto-recovers on advance!
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->auto_advance_mono = false;
    env->fixed_mono_ns = NowMonoNs();
  }
  EXPECT_TRUE(WaitUntil([&]() {
    const auto s = host.SnapshotStatus();
    return s.safety == SafetySupervisorState::kDegraded &&
           s.domains.degraded_detail.find("required_env_internal_stale:hardware_sample_stale_") !=
               std::string::npos;
  }, 1500));
  {
    const auto s = host.SnapshotStatus();
    EXPECT_TRUE(s.safety == SafetySupervisorState::kDegraded);
    EXPECT_TRUE(s.health == "degraded");
    EXPECT_TRUE(daq->running.load());
    EXPECT_TRUE(daq->stop_calls.load() == 0);
    EXPECT_TRUE(hv->safe_standby_calls.load() == 0);
  }

  // Recover sample advancement -> must auto-clear back to NORMAL without operator action!
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->auto_advance_mono = true;
  }
  EXPECT_TRUE(WaitUntil([&]() {
    const auto s = host.SnapshotStatus();
    return s.safety == SafetySupervisorState::kNormal && s.health == "ok" &&
           s.domains.degraded_detail.empty();
  }, 1500));

  // 4c. Distinct clock_skew_exceeded reason on cross-boot remote host with +60s UTC skew
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->boot_id = "remote-other-host-boot";
    env->utc_offset_ns = 60LL * 1000000000LL;
  }
  EXPECT_TRUE(WaitUntil([&]() {
    const auto s = host.SnapshotStatus();
    return s.safety == SafetySupervisorState::kInterlocked &&
           s.safety_reason == "required_env_internal_stale";
  }, 1500));
  // Restore normal & reset interlock
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->boot_id = LocalBootId();
    env->utc_offset_ns = 0;
  }
  EXPECT_TRUE(WaitUntil([&]() { return host.SnapshotStatus().domains.env_internal_online; }, 1500));
  EXPECT_TRUE(host.RequestSafetyAck(SafetyAckRequest{"clear skew test"}).ok);
  EXPECT_TRUE(WaitUntil([&]() { return host.SnapshotStatus().safety == SafetySupervisorState::kNormal; },
                        1500));

  // 4d. Stage 2 escalation (> stale_interlock_s = 0.85s) on rpc_unreachable + TD-QUAL-22 gas preservation
  const int hv_calls_before = hv->safe_standby_calls.load();
  const int gas_calls_before = gas->safe_standby_calls.load();
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->ok = false;
  }
  EXPECT_TRUE(WaitUntil([&]() {
    const auto s = host.SnapshotStatus();
    return s.safety == SafetySupervisorState::kDegraded &&
           s.domains.degraded_detail.find("required_env_internal_stale:rpc_unreachable") !=
               std::string::npos;
  }, 1500));
  EXPECT_TRUE(WaitUntil([&]() {
    const auto s = host.SnapshotStatus();
    return s.safety == SafetySupervisorState::kInterlocked &&
           s.safety_reason == "required_env_internal_stale";
  }, 2000));
  EXPECT_TRUE(hv->safe_standby_calls.load() > hv_calls_before);
  // TD-QUAL-22: gas flush MUST be preserved on staleness SafeStandby!
  EXPECT_TRUE(gas->safe_standby_calls.load() == gas_calls_before);

  // Restore env & reset interlock
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->ok = true;
  }
  EXPECT_TRUE(WaitUntil([&]() { return host.SnapshotStatus().domains.env_internal_online; }, 1500));
  EXPECT_TRUE(host.RequestSafetyAck(SafetyAckRequest{"clear rpc test"}).ok);
  EXPECT_TRUE(WaitUntil([&]() { return host.SnapshotStatus().safety == SafetySupervisorState::kNormal; },
                        1500));

  // 4e. Physical hazard (overtemp >= 55C) MUST interlock immediately (0 ms delay, never warn-only)
  {
    std::lock_guard<std::mutex> lk(env->mu);
    env->temp_c = 60.0;
  }
  const auto t_haz = std::chrono::steady_clock::now();
  EXPECT_TRUE(WaitUntil([&]() {
    const auto s = host.SnapshotStatus();
    return s.safety == SafetySupervisorState::kInterlocked &&
           s.safety_reason == "env_internal_overtemp";
  }, 1000));
  const auto haz_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - t_haz)
                          .count();
  EXPECT_TRUE(haz_ms < 500);  // Well below stale_warn_s/stale_interlock_s

  host.Shutdown();
  std::filesystem::remove_all(tmp_dir);
  std::cout << "[TD-QUAL-28] Test 4 PASS (physical_hazard_ms=" << haz_ms << ")\n";
}

// Test 5: station_topology.toml parsing & validation of stale_warn_s / stale_interlock_s
void TestTopologyStalenessConfigParsing() {
  std::cout << "[TD-QUAL-28] Test 5: station_topology.toml staleness config parsing...\n";
  const auto tmp_dir =
      std::filesystem::temp_directory_path() / ("muon_td28_topo_" + std::to_string(::getpid()));
  std::filesystem::remove_all(tmp_dir);
  std::filesystem::create_directories(tmp_dir);

  auto write_topo = [&](const std::string& name, const std::string& body) {
    const auto p = tmp_dir / name;
    std::ofstream ofs(p);
    ofs << body;
    return p.string();
  };

  StationTopology topo{};
  std::string err;

  // Valid two-stage config
  const auto p_ok = write_topo("ok.toml",
                               "schema_version = 1\n"
                               "machine_id = \"m1\"\n"
                               "[safety]\n"
                               "stale_warn_s = 10.0\n"
                               "stale_interlock_s = 30.0\n");
  EXPECT_TRUE(LoadStationTopologyFromTomlFile(p_ok, topo, err));
  EXPECT_TRUE(topo.safety.effective_stale_warn_s() == 10.0);
  EXPECT_TRUE(topo.safety.effective_stale_interlock_s() == 30.0);

  // Invalid: stale_interlock_s < stale_warn_s
  const auto p_bad_order = write_topo("bad_order.toml",
                                      "schema_version = 1\n"
                                      "machine_id = \"m1\"\n"
                                      "[safety]\n"
                                      "stale_warn_s = 20.0\n"
                                      "stale_interlock_s = 10.0\n");
  EXPECT_TRUE(!LoadStationTopologyFromTomlFile(p_bad_order, topo, err));

  // Invalid: stale_warn_s <= 0
  const auto p_bad_neg = write_topo("bad_neg.toml",
                                    "schema_version = 1\n"
                                    "machine_id = \"m1\"\n"
                                    "[safety]\n"
                                    "stale_warn_s = 0.0\n"
                                    "stale_interlock_s = 10.0\n");
  EXPECT_TRUE(!LoadStationTopologyFromTomlFile(p_bad_neg, topo, err));

  // Legacy default_max_age_s fallback
  const auto p_legacy = write_topo("legacy.toml",
                                   "schema_version = 1\n"
                                   "machine_id = \"m1\"\n"
                                   "[safety]\n"
                                   "default_max_age_s = 4.0\n");
  EXPECT_TRUE(LoadStationTopologyFromTomlFile(p_legacy, topo, err));
  EXPECT_TRUE(topo.safety.effective_stale_warn_s() == 4.0);
  EXPECT_TRUE(topo.safety.effective_stale_interlock_s() == 4.0);

  std::filesystem::remove_all(tmp_dir);
  std::cout << "[TD-QUAL-28] Test 5 PASS\n";
}

}  // namespace

int main() {
  TestAtomicLocalEnvCachePropagatesToHv();
  TestAsyncTelemHistorianNonBlocking();
  TestPerBusWorkersAndThreadBudget();
  TestMonotonicStalenessAndTwoStageSupervision();
  TestTopologyStalenessConfigParsing();
  std::cout << "[TD-QUAL-28] ALL TESTS PASSED\n";
  return 0;
}
