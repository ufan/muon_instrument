#include "muon/backbone/backbone.hh"
#include "muon/conditions/v3/builtin_types.hh"
#include "muon/conditions/v3/document.hh"
#include "muon/conditions/v3/inspector_editor.hh"
#include "muon/conditions/v3/registry.hh"
#include "muon/conditions/v3/store.hh"
#include "muon/instrument/campaign_config.hh"
#include "muon/instrument/conditions_bridge.hh"
#include "muon/instrument/domain_clients.hh"
#include "muon/instrument/station_core_host.hh"
#include "muon/instrument/station_host.hh"
#include "muon/instrument/station_topology.hh"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/instrument_control.pb.h"
#include "muon/wire/fx3/codec.hh"

#define MCAP_COMPRESSION_NO_LZ4
#define MCAP_IMPLEMENTATION
#include <mcap/mcap.hpp>

#include <signal.h>
#include <sqlite3.h>
#include <sys/wait.h>
#include <unistd.h>

#include <asio/io_context.hpp>
#include <asio/ip/tcp.hpp>
#include <asio/read.hpp>
#include <asio/write.hpp>
#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

#include <nlohmann/json.hpp>

#define EXPECT_TRUE(cond)                                                          \
  do {                                                                             \
    if (!(cond)) {                                                                 \
      std::cerr << "FAIL [" << __FILE__ << ":" << __LINE__ << "]: " #cond << "\n"; \
      std::exit(1);                                                                \
    }                                                                              \
  } while (0)

namespace {

namespace fs = std::filesystem;
namespace v3 = muon::conditions::v3;
using Json = nlohmann::json;
using namespace muon::instrument;

std::mutex g_child_pids_mu;
std::vector<pid_t> g_child_pids;

void RegisterChildPid(pid_t pid) {
  if (pid <= 0) return;
  std::lock_guard<std::mutex> lk(g_child_pids_mu);
  g_child_pids.push_back(pid);
}

void UnregisterChildPid(pid_t pid) {
  if (pid <= 0) return;
  std::lock_guard<std::mutex> lk(g_child_pids_mu);
  g_child_pids.erase(std::remove(g_child_pids.begin(), g_child_pids.end(), pid),
                     g_child_pids.end());
}

void KillProcessWait(pid_t pid);

void KillAllRegisteredChildPids() {
  std::vector<pid_t> pids;
  {
    std::lock_guard<std::mutex> lk(g_child_pids_mu);
    pids.swap(g_child_pids);
  }
  for (const pid_t pid : pids) {
    if (pid <= 0) continue;
    ::kill(pid, SIGTERM);
    int st = 0;
    for (int i = 0; i < 20; ++i) {
      if (::waitpid(pid, &st, WNOHANG) == pid) break;
      std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    ::kill(pid, SIGKILL);
    (void)::waitpid(pid, &st, WNOHANG);
  }
}

struct SharedFakeWorld {
  std::mutex mu;
  std::string daq_state{"disconnected"};
  std::string run_id{};
  std::string run_dir{};
  std::string last_sealed_run_dir{};
  std::uint64_t run_seq{0};
  std::uint64_t daq_stop_calls{0};
  std::uint64_t daq_start_calls{0};
  double rate_hz{45.0};
  bool dqm_ok{true};
  std::uint64_t frames{100};
  bool calib_first_pass{true};
  bool next_calib_writes_bad_mean{false};
  std::string daq_output_root{};
  std::string ped_dir{};
};

class S3W9FakeDaq final : public IDaqServiceClient {
 public:
  explicit S3W9FakeDaq(std::shared_ptr<SharedFakeWorld> w) : w_(std::move(w)) {}

  DaqStatusDto GetStatus() override {
    std::lock_guard<std::mutex> lk(w_->mu);
    DaqStatusDto d{};
    d.ok = true;
    d.state = w_->daq_state;
    d.health = "ok";
    d.link_state = (w_->daq_state == "disconnected") ? "offline" : "online";
    d.run_id = w_->run_id;
    d.run_dir = w_->run_dir;
    d.valid_frames = 500;
    return d;
  }
  DaqRunManifestDto GetCurrentRun() override {
    std::lock_guard<std::mutex> lk(w_->mu);
    DaqRunManifestDto m{};
    m.ok = !w_->run_id.empty();
    m.run_id = w_->run_id;
    m.run_dir = w_->run_dir;
    return m;
  }
  DaqLeaseDto AcquireLease(const std::string& owner, double ttl, const std::string&) override {
    return {true, false, "", true, owner, "s3w9-lease-1", ttl};
  }
  DaqLeaseDto RenewLease(const std::string& lid, double ttl) override {
    return {true, false, "", true, "coord", lid, ttl};
  }
  DaqLeaseDto ReleaseLease(const std::string&) override {
    return {true, false, "", false, "", "", 0.0};
  }
  DaqCommandResultDto Connect(const std::string&) override {
    std::lock_guard<std::mutex> lk(w_->mu);
    w_->daq_state = "connected";
    return {true, false, 200, "disconnected", "connected", ""};
  }
  DaqCommandResultDto Configure(const DaqConfigureParams&, const std::string&) override {
    std::lock_guard<std::mutex> lk(w_->mu);
    w_->daq_state = "configured";
    return {true, false, 200, "connected", "configured", ""};
  }
  DaqCommandResultDto Start(const std::string&) override {
    std::lock_guard<std::mutex> lk(w_->mu);
    w_->run_id = "run-s3w9-" + std::to_string(++w_->run_seq);
    w_->run_dir = w_->daq_output_root + "/" + w_->run_id;
    std::error_code ec;
    fs::create_directories(w_->run_dir, ec);
    w_->daq_state = "running";
    ++w_->daq_start_calls;
    return {true, false, 200, "configured", "running", ""};
  }
  DaqCommandResultDto Stop(const std::string&) override {
    std::lock_guard<std::mutex> lk(w_->mu);
    if (!w_->run_dir.empty()) {
      w_->last_sealed_run_dir = w_->run_dir;
    }
    w_->daq_state = "configured";
    ++w_->daq_stop_calls;
    return {true, false, 200, "running", "configured", ""};
  }
  DaqCommandResultDto Abort(const std::string&) override {
    std::lock_guard<std::mutex> lk(w_->mu);
    w_->daq_state = "fault";
    return {true, false, 200, "running", "fault", ""};
  }
  DaqCommandResultDto Reset(const std::string&) override {
    std::lock_guard<std::mutex> lk(w_->mu);
    w_->daq_state = "disconnected";
    return {true, false, 200, "fault", "disconnected", ""};
  }

 private:
  std::shared_ptr<SharedFakeWorld> w_;
};

class S3W9FakeDqm final : public IDqmServiceClient {
 public:
  explicit S3W9FakeDqm(std::shared_ptr<SharedFakeWorld> w) : w_(std::move(w)) {}

  DqmStatusDto GetStatus() override {
    std::lock_guard<std::mutex> lk(w_->mu);
    DqmStatusDto d{};
    d.ok = w_->dqm_ok;
    d.health = w_->dqm_ok ? "ok" : "fault";
    w_->frames += 50U;
    d.frames = w_->frames;
    d.valid_frames = w_->frames;
    d.triggers = w_->frames;
    d.trigger_rate_1s_hz = w_->rate_hz;
    d.trigger_rate_10s_hz = w_->rate_hz;
    return d;
  }

 private:
  std::shared_ptr<SharedFakeWorld> w_;
};

class S3W9FakeCalib final : public ICalibrationRunner {
 public:
  explicit S3W9FakeCalib(std::shared_ptr<SharedFakeWorld> w) : w_(std::move(w)) {}

  BaselineExtractResult ExtractBaseline(const BaselineExtractRequest& req) override {
    std::lock_guard<std::mutex> lk(w_->mu);
    const double mean_val = w_->next_calib_writes_bad_mean ? 9999.0 : 16384.0;
    const double sigma_val = w_->next_calib_writes_bad_mean ? 888.0 : 210.0;
    {
      std::error_code ec;
      fs::create_directories(fs::path(req.out_csv).parent_path(), ec);
      std::ofstream ofs(req.out_csv, std::ios::trunc);
      ofs << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
          << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
          << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
          << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
          << "{\"datatype\": \"float64\", \"name\": \"mean_adc\"},"
          << "{\"datatype\": \"float64\", \"name\": \"sigma_adc\"},"
          << "{\"datatype\": \"string\", \"name\": \"status\"}], "
          << "\"meta\": {\"condition_type\": \"planar.pedestal\", \"format\": \"muon.condition.v1\", "
          << "\"meta\": {\"author\": \"s3w9_fake\", \"created_utc\": \"2026-12-22T00:00:00Z\", "
          << "\"detector_model\": \"shentie\", \"pedigree\": \"CALIBRATED\"}, "
          << "\"params\": {\"polarity\": \"negative\"}, \"schema_id\": \"planar.pedestal.v1\"}}\n"
          << "adm,chip,ch,mean_adc,sigma_adc,status\n"
          << "0,0,0," << mean_val << "," << sigma_val << ",ok\n";
    }
    BaselineExtractResult r{};
    r.ok = true;
    r.out_csv = req.out_csv;
    r.out_meta = req.out_meta;
    r.sha256 = w_->next_calib_writes_bad_mean ? "bad-ped-sha" : "good-ped-sha";
    r.frames_processed = 400;
    r.channels_fitted = 2304;
    r.median_mean_adc = mean_val;
    r.median_sigma_adc = sigma_val;
    return r;
  }

  BuildThresholdsResult BuildThresholds(const BuildThresholdsRequest& req) override {
    std::lock_guard<std::mutex> lk(w_->mu);
    const double ped_val = w_->next_calib_writes_bad_mean ? 9999.0 : 16384.0;
    const double delta_val = w_->next_calib_writes_bad_mean ? 777.0 : 128.0;
    {
      std::error_code ec;
      fs::create_directories(fs::path(req.out_csv).parent_path(), ec);
      std::ofstream ofs(req.out_csv, std::ios::trunc);
      ofs << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
          << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
          << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
          << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
          << "{\"datatype\": \"float64\", \"name\": \"pedestal_mean_adc\"},"
          << "{\"datatype\": \"float64\", \"name\": \"threshold_delta_adc\"},"
          << "{\"datatype\": \"bool\", \"name\": \"masked\"},"
          << "{\"datatype\": \"string\", \"name\": \"mask_reason\"}], "
          << "\"meta\": {\"condition_type\": \"planar.trigger_threshold\", \"format\": \"muon.condition.v1\", "
          << "\"meta\": {\"author\": \"s3w9_fake\", \"created_utc\": \"2026-12-22T00:00:00Z\", "
          << "\"detector_model\": \"shentie\", \"pedigree\": \"CALIBRATED\"}, "
          << "\"params\": {}, \"schema_id\": \"planar.trigger_threshold.v1\"}}\n"
          << "adm,chip,ch,pedestal_mean_adc,threshold_delta_adc,masked,mask_reason\n"
          << "0,0,0," << ped_val << "," << delta_val << ",false,\n";
    }
    BuildThresholdsResult r{};
    r.ok = true;
    r.plane_budget_ok = true;
    r.out_csv = req.out_csv;
    r.out_meta = req.out_meta;
    r.daq_th_csv = req.daq_th_csv;
    r.sha256 = w_->next_calib_writes_bad_mean ? "bad-th-sha" : "good-th-sha";
    r.masked_total = 0U;
    return r;
  }

 private:
  std::shared_ptr<SharedFakeWorld> w_;
};

template <typename Fn>
bool WaitUntil(Fn&& fn, int timeout_ms) {
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (std::chrono::steady_clock::now() < deadline) {
    if (fn()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(25));
  }
  return fn();
}

std::string ResolveOnlineSha(const fs::path& db_path, std::string_view condition_type) {
  std::unique_ptr<v3::SqliteConditionsStoreV3> st;
  std::string err;
  if (!v3::SqliteConditionsStoreV3::OpenReadOnly(db_path.string(), st, err, true)) {
    return {};
  }
  std::optional<v3::EffectiveWindow> win;
  if (!st->Resolve(condition_type, v3::kTimelineOnline, false, v3::kOpenEndedValidToNs - 1, win, err) ||
      !win.has_value()) {
    return {};
  }
  return win->payload_sha256;
}

int CountOnlineWindows(const fs::path& db_path, std::string_view condition_type) {
  std::unique_ptr<v3::SqliteConditionsStoreV3> st;
  std::string err;
  if (!v3::SqliteConditionsStoreV3::OpenReadOnly(db_path.string(), st, err, true)) {
    return -1;
  }
  std::vector<v3::EffectiveWindow> wins;
  if (!st->ListWindowsInRange(condition_type, v3::kTimelineOnline, 0, v3::kOpenEndedValidToNs,
                              nullptr, wins, err)) {
    return -1;
  }
  return static_cast<int>(wins.size());
}

void WriteStationBundleConfigs(const fs::path& cfg_dir) {
  fs::create_directories(cfg_dir);
  {
    std::ofstream ofs(cfg_dir / "station_topology.toml", std::ios::trunc);
    ofs << "schema_version = 1\nmachine_id = \"shentie-s3w9-test\"\n"
        << "[domains.daq]\npresence = \"required\"\nrpc_endpoint = \"inproc://daq\"\n"
        << "[domains.dqm]\npresence = \"required\"\nrpc_endpoint = \"inproc://dqm\"\n";
  }
  {
    std::ofstream ofs(cfg_dir / "station.extrinsics.cond.toml", std::ios::trunc);
    ofs << "format = \"muon.condition.v1\"\ncondition_type = \"station.extrinsics\"\n"
        << "schema_id = \"station.extrinsics.v1\"\n"
        << "[meta]\nauthor = \"s3w9_test\"\ncreated_utc = \"2026-12-22T00:00:00Z\"\n"
        << "detector_model = \"shentie\"\npedigree = \"COMMISSIONED\"\n"
        << "[params]\nparent_frame_id = \"site_metric\"\nchild_frame_id = \"detector_local\"\n"
        << "site_origin_id = \"s3w9-bench\"\nposition_source = \"static_survey\"\n"
        << "t_m = [0.0, 0.0, 0.0]\nq_xyzw = [0.0, 0.0, 0.0, 1.0]\n"
        << "cov_6x6 = [0,0,0,0,0,0, 0,0,0,0,0,0, 0,0,0,0,0,0, 0,0,0,0,0,0, 0,0,0,0,0,0, 0,0,0,0,0,0]\n"
        << "[params.site_origin_wgs84]\nlat_deg = 22.543\nlon_deg = 114.057\nheight_m = 0.0\n";
  }
  {
    std::ofstream ofs(cfg_dir / "device_map.toml", std::ios::trunc);
    ofs << "schema_version = 1\nmachine_id = \"shentie-s3w9-test\"\n"
        << "[buses.b0]\nuri = \"tcp://127.0.0.1:1502\"\n";
  }
  {
    std::ofstream ofs(cfg_dir / "gateway.toml", std::ios::trunc);
    ofs << "schema_version = 1\n[http]\nbind_host = \"127.0.0.1\"\nbind_port = 8080\n";
  }
}

void RunS3W9CoordinatorTests() {
  v3::RegisterBuiltinConditionTypes();
  const fs::path base =
      fs::path("/tmp") / ("muon_s3w9_e2e_" + std::to_string(static_cast<long>(::getpid())));
  fs::remove_all(base);
  const fs::path cfg_dir = base / "cfg";
  const fs::path cond_dir = base / "cond";
  const fs::path work_dir = base / "work";
  const fs::path stage_dir = base / "stage";
  const fs::path daq_out = base / "daq_runs";
  const fs::path db_dir = base / "station_db";
  fs::create_directories(cond_dir);
  fs::create_directories(work_dir);
  fs::create_directories(stage_dir);
  fs::create_directories(daq_out);
  fs::create_directories(db_dir);
  WriteStationBundleConfigs(cfg_dir);

  // Boot recovery seed: unsealed run directory (with run_manifest.json) present BEFORE StationHost starts.
  const fs::path orphan_run = daq_out / "run_orphan_boot_001";
  fs::create_directories(orphan_run);
  {
    std::ofstream mofs(orphan_run / "run_manifest.json", std::ios::trunc);
    mofs << "{\"run_id\":\"run_orphan_boot_001\",\"state\":\"unsealed\"}\n";
  }

  // Initialize genesis conditions.db cleanly.
  const fs::path pkg_src = fs::path(MUON_WORKSPACE_ROOT) / "core/configs/conditions/shentie";
  const fs::path cond_db = cond_dir / "conditions.db";
  std::string err;
  EXPECT_TRUE(v3::ConditionsEditor::InitStore(cond_db.string(), pkg_src.string(),
                                              "shentie-s3w9-test", "s3w9_test", err, "standalone"));
  const fs::path genesis_cond_db = base / "genesis_conditions.db";
  fs::copy_file(cond_db, genesis_cond_db, fs::copy_options::overwrite_existing);
  fs::path active_bundle_base_db = cond_db;

  const std::string camp_path = (base / "campaign.json").string();
  {
    CampaignConfig cfg = MakeDefaultLab3SigmaConfig();
    cfg.hardware_threshold_policy = HardwareThresholdPolicy::kAdaptiveBounded;
    cfg.rethreshold_policy = RethresholdPolicy::kDriftDeadband;
    cfg.thresholds.drift_deadband_mean_adc = 20.0;
    cfg.baseline_schedule.duration_seconds = 3U;
    cfg.baseline_schedule.interval_seconds = 3600U;
    cfg.rate_bands.canary_duration_seconds = 5U;
    cfg.rate_bands.abs_min_hz = 1.0;
    cfg.rate_bands.abs_max_hz = 200.0;
    cfg.rate_bands.runaway_hz = 500.0;
    {
      std::ofstream ofs(camp_path, std::ios::trunc);
      ofs << SerializeCampaignConfigToJson(cfg);
    }
  }

  auto world = std::make_shared<SharedFakeWorld>();
  world->daq_output_root = daq_out.string();

  StationHostConfig hcfg{};
  hcfg.mode = StationMode::kSim;
  hcfg.role = StationRole::kCoordinator;
  hcfg.instance_id = "s3w9-coord-01";
  hcfg.campaign_id = "camp-s3w9";
  hcfg.ipc_dir = (base / "ipc").string();
  hcfg.config_dir = cfg_dir.string();
  hcfg.conditions_db_dir = cond_dir.string();
  hcfg.work_dir = work_dir.string();
  hcfg.bundle_stage_dir = stage_dir.string();
  hcfg.daq_output_dir = daq_out.string();
  hcfg.db_dir = db_dir.string();
  hcfg.campaign_config_path = camp_path;
  hcfg.require_lease_for_domains = true;
  hcfg.probation_duration_s = 30.0;
  hcfg.probation_tracks_required = 5000U;
  hcfg.probation_stall_grace_s = 0.05;
  hcfg.probation_noise_storm_ratio = 10.0;
  hcfg.daq_client_factory = [world]() { return std::make_unique<S3W9FakeDaq>(world); };
  hcfg.dqm_client_factory = [world]() { return std::make_unique<S3W9FakeDqm>(world); };
  hcfg.calib_runner_factory = [world]() { return std::make_unique<S3W9FakeCalib>(world); };

  StationHost host(hcfg);
  if (!host.Start(err)) {
    std::cerr << "host.Start failed: " << err << "\n";
    EXPECT_TRUE(false);
  }
  EXPECT_TRUE(!host.sync2_rpc_endpoint().empty());

  // 1. Verify boot recovery exported <orphan_run>/conditions.cond.db.zst cleanly.
  EXPECT_TRUE(WaitUntil(
      [&]() { return fs::is_regular_file(orphan_run / "conditions.cond.db.zst"); }, 4000));
  {
    std::ifstream ifs(orphan_run / "conditions.cond.db.zst", std::ios::binary);
    std::string zbytes((std::istreambuf_iterator<char>(ifs)), std::istreambuf_iterator<char>());
    std::unique_ptr<v3::SqliteConditionsStoreV3> mem;
    EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenInMemoryFromZstd(zbytes, mem, err));
  }
  std::cout << "  [PASS] Boot recovery <run_dir>/conditions.cond.db.zst validated via OpenInMemoryFromZstd\n";

  muon::backbone::BackboneContext cctx(1);
  muon::backbone::ControlClient inst_rpc(cctx, host.rpc_endpoint());
  muon::backbone::ControlClient sync2_rpc(cctx, host.sync2_rpc_endpoint());
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(15000);
  ropts.caller = "s3w9_test";
  ropts.principal = "s3w9_eng";
  ropts.role = "engineer";

  // 2. Start campaign -> two-phase 0x04 canary PASS -> pedestal & threshold committed to online!
  const int initial_ped_wins = CountOnlineWindows(cond_db, v3::PlanarPedestal::kTypeId);
  const int initial_th_wins = CountOnlineWindows(cond_db, v3::PlanarTriggerThreshold::kTypeId);
  {
    muon::v1::StartRecipeRequest sreq;
    sreq.set_recipe_id("continuous_campaign");
    sreq.set_reason("s3w9_canary_pass");
    const auto srep = inst_rpc.call<muon::v1::StartRecipeRequest, muon::v1::CommandResponse>(
        "instrument", "StartRecipe", sreq, ropts);
    EXPECT_TRUE(srep.status.ok && srep.reply.accepted());
  }
  EXPECT_TRUE(WaitUntil(
      [&]() {
        muon::v1::GetStatusRequest q;
        const auto gs = inst_rpc.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
            "instrument", "GetStatus", q, ropts);
        return gs.status.ok && gs.reply.lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING &&
               CountOnlineWindows(cond_db, v3::PlanarTriggerThreshold::kTypeId) > initial_th_wins;
      },
      20000));
  const std::string lkg_ped_sha = ResolveOnlineSha(cond_db, v3::PlanarPedestal::kTypeId);
  const std::string lkg_th_sha = ResolveOnlineSha(cond_db, v3::PlanarTriggerThreshold::kTypeId);
  const int lkg_ped_wins = CountOnlineWindows(cond_db, v3::PlanarPedestal::kTypeId);
  const int lkg_th_wins = CountOnlineWindows(cond_db, v3::PlanarTriggerThreshold::kTypeId);
  EXPECT_TRUE(lkg_ped_wins > initial_ped_wins);
  EXPECT_TRUE(lkg_th_wins > initial_th_wins);
  std::cout << "  [PASS] Two-phase 0x04 canary pass committed pedestal + threshold to online\n";

  // 3. Trigger second calibration where 0x04 canary FAILS -> ZERO bad rows committed to online!
  {
    std::lock_guard<std::mutex> lk(world->mu);
    world->next_calib_writes_bad_mean = true;
    world->rate_hz = 250.0;  // fails abs_max_hz=200.0 in canary without tripping runaway=500.0
  }
  {
    const auto cres = host.core_host()->RequestRunCalibration({"full"});
    EXPECT_TRUE(cres.ok);
  }
  const bool step3_ok = WaitUntil(
      [&]() {
        const auto ct = host.core_host()->core().GetCalibrationTelemetry();
        const auto st = host.core_host()->SnapshotStatus();
        return st.lifecycle == CampaignLifecycleState::kRunningPhysics &&
               ct.rollbacks_executed >= 1U;
      },
      18000);
  if (!step3_ok) {
    const auto ct = host.core_host()->core().GetCalibrationTelemetry();
    const auto st = host.core_host()->SnapshotStatus();
    std::cerr << "Step3 timeout: lifecycle=" << ToString(st.lifecycle)
              << " safety=" << ToString(st.safety) << " rollbacks=" << ct.rollbacks_executed
              << " canaries_failed=" << ct.canaries_failed << " last_err=" << st.last_error
              << " safety_reason=" << st.safety_reason << "\n";
  }
  EXPECT_TRUE(step3_ok);
  {
    std::lock_guard<std::mutex> lk(world->mu);
    world->next_calib_writes_bad_mean = false;
    world->rate_hz = 45.0;
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(600));
  EXPECT_TRUE(CountOnlineWindows(cond_db, v3::PlanarPedestal::kTypeId) == lkg_ped_wins);
  EXPECT_TRUE(CountOnlineWindows(cond_db, v3::PlanarTriggerThreshold::kTypeId) == lkg_th_wins);
  EXPECT_TRUE(ResolveOnlineSha(cond_db, v3::PlanarPedestal::kTypeId) == lkg_ped_sha);
  EXPECT_TRUE(ResolveOnlineSha(cond_db, v3::PlanarTriggerThreshold::kTypeId) == lkg_th_sha);
  {
    std::unique_ptr<v3::SqliteConditionsStoreV3> audit_st;
    std::string aerr;
    EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenReadOnly(cond_db.string(), audit_st, aerr, true));
    std::vector<v3::PromotionRecord> promos;
    EXPECT_TRUE(audit_st->ListPromotions(50U, promos, aerr));
    const bool has_rb_audit = std::any_of(promos.begin(), promos.end(), [](const auto& p) {
      return p.source_kind == "hardware_rollback_lkg" && p.quality_grade == "AUTO_REVERT_LKG";
    });
    EXPECT_TRUE(has_rb_audit);
  }
  std::cout << "  [PASS] Two-phase 0x04 canary failure left 0 bad rows in online, restored LKG, and recorded hardware_rollback_lkg audit\n";

  // Helper to build .cond.db.zst bundle cleanly off current store snapshot.
  auto make_bundle = [&](const fs::path& zst_out,
                         std::string_view cond_type,
                         std::string_view schema_id,
                         std::string_view json_or_ecsv,
                         bool is_json,
                         std::uint64_t ep,
                         const char* act_policy) {
    const fs::path tmp_db = zst_out.string() + ".tmp.db";
    fs::copy_file(active_bundle_base_db, tmp_db, fs::copy_options::overwrite_existing);
    std::unique_ptr<v3::SqliteConditionsStoreV3> bstore;
    std::string berr;
    EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenWriter(tmp_db.string(), bstore, berr));
    v3::ConditionMeta meta{};
    meta.author = "s3w9_bundle";
    meta.created_utc = "2026-12-22T01:00:00Z";
    meta.detector_model = "shentie";
    meta.pedigree = "CALIBRATED";
    v3::ConditionDocument doc;
    if (is_json) {
      EXPECT_TRUE(v3::ConditionDocument::FromJsonTreeString(
          cond_type, schema_id, meta, std::nullopt, std::string(json_or_ecsv), doc, berr));
    } else {
      EXPECT_TRUE(v3::ParseCondEcsv(json_or_ecsv, doc, berr));
    }
    const std::int64_t ts = 2000000000000000000LL + static_cast<std::int64_t>(ep) * 1000000LL;
    std::string sha;
    EXPECT_TRUE(bstore->PutPayload(
        doc, is_json ? v3::PayloadFormat::kJsonZst : v3::PayloadFormat::kArrowZst, ts, sha, berr));
    v3::WindowInsertSpec w{};
    w.condition_type = std::string(cond_type);
    w.timeline = v3::kTimelineOnline;
    w.valid_from_ns = ts;
    w.is_epoch_promotion = true;
    w.epoch_id = ep;
    w.payload_sha256 = sha;
    w.committed_utc_ns = ts;
    w.author = "s3w9_bundle";
    std::uint64_t oseq = 0, lseq = 0;
    EXPECT_TRUE(bstore->InsertWindow(w, oseq, lseq, berr));
    v3::BundleMetaRecord bm{};
    bm.bundle_seq = ep;
    bm.target_station_id = "shentie-s3w9-test";
    bm.activation_policy = act_policy;
    bm.created_utc_ns = ts;
    EXPECT_TRUE(bstore->ExportZstdBundleToFile(zst_out.string(), berr, bm));
    bstore.reset();
    fs::remove(tmp_db);
    return sha;
  };

  // Negative regression test for Defect 4 / [P1-2]: CommitCanaryPedestalAndThresholdOnline
  // MUST fail loudly (never fall back to synthesizing a 1-row doc) on empty paths,
  // missing/malformed ECSV, OR wrong condition_type (e.g. planar.pedestal passed as threshold)!
  {
    ConditionsBridge neg_bridge;
    const fs::path neg_dir = base / "neg_canary_commit";
    std::string berr;
    EXPECT_TRUE(neg_bridge.Open(neg_dir.string(), "shentie-neg", berr));
    EXPECT_TRUE(neg_bridge.EnsureInitGenesis(pkg_src.string(), "shentie-neg", "neg_test", berr));
    const std::string init_ped_sha =
        ResolveOnlineSha(neg_dir / "conditions.db", v3::PlanarPedestal::kTypeId);
    const std::string init_th_sha =
        ResolveOnlineSha(neg_dir / "conditions.db", v3::PlanarTriggerThreshold::kTypeId);

    const fs::path valid_ped_ecsv = base / "valid_ped_only.cond.ecsv";
    {
      std::ofstream pofs(valid_ped_ecsv, std::ios::trunc);
      pofs << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
           << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
           << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
           << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
           << "{\"datatype\": \"float64\", \"name\": \"mean_adc\"},"
           << "{\"datatype\": \"float64\", \"name\": \"sigma_adc\"},"
           << "{\"datatype\": \"string\", \"name\": \"status\"}], "
           << "\"meta\": {\"condition_type\": \"planar.pedestal\", \"format\": \"muon.condition.v1\", "
           << "\"meta\": {\"author\": \"neg\", \"created_utc\": \"2026-12-22T00:00:00Z\", "
           << "\"detector_model\": \"shentie\", \"pedigree\": \"CALIBRATED\"}, "
           << "\"params\": {\"polarity\": \"negative\"}, \"schema_id\": \"planar.pedestal.v1\"}}\n"
           << "adm,chip,ch,mean_adc,sigma_adc,status\n0,0,0,16384.0,250.0,ok\n";
    }
    const fs::path valid_th_ecsv = base / "valid_th_only.cond.ecsv";
    {
      std::ofstream tofs(valid_th_ecsv, std::ios::trunc);
      tofs << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
           << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
           << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
           << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
           << "{\"datatype\": \"float64\", \"name\": \"pedestal_mean_adc\"},"
           << "{\"datatype\": \"float64\", \"name\": \"threshold_delta_adc\"},"
           << "{\"datatype\": \"bool\", \"name\": \"masked\"},"
           << "{\"datatype\": \"string\", \"name\": \"mask_reason\"}], "
           << "\"meta\": {\"condition_type\": \"planar.trigger_threshold\", \"format\": \"muon.condition.v1\", "
           << "\"meta\": {\"author\": \"neg\", \"created_utc\": \"2026-12-22T00:00:00Z\", "
           << "\"detector_model\": \"shentie\", \"pedigree\": \"CALIBRATED\"}, "
           << "\"params\": {}, \"schema_id\": \"planar.trigger_threshold.v1\"}}\n"
           << "adm,chip,ch,pedestal_mean_adc,threshold_delta_adc,masked,mask_reason\n"
           << "0,0,0,16384.0,128.0,false,\n";
    }
    const fs::path bad_ecsv = base / "malformed_th.cond.ecsv";
    {
      std::ofstream bofs(bad_ecsv, std::ios::trunc);
      bofs << "adm,chip,ch,wire_threshold\n0,0,0,16500\n";
    }
    ThresholdEpochRecord dummy_ep{};
    dummy_ep.campaign_id = "camp-neg";
    dummy_ep.threshold_epoch_id = 99U;
    std::string psha, tsha, cerr;
    // Empty pedestal_path rejected
    EXPECT_TRUE(!neg_bridge.CommitCanaryPedestalAndThresholdOnline(
        99U, "camp-neg", "run-neg", "", valid_th_ecsv.string(), "adaptive_bounded", dummy_ep, psha,
        tsha, cerr));
    EXPECT_TRUE(!cerr.empty());
    // Empty threshold_path rejected
    cerr.clear();
    EXPECT_TRUE(!neg_bridge.CommitCanaryPedestalAndThresholdOnline(
        99U, "camp-neg", "run-neg", valid_ped_ecsv.string(), "", "adaptive_bounded", dummy_ep, psha,
        tsha, cerr));
    EXPECT_TRUE(!cerr.empty());
    // Wrong condition_type (`planar.pedestal` passed as threshold_path) rejected
    cerr.clear();
    EXPECT_TRUE(!neg_bridge.CommitCanaryPedestalAndThresholdOnline(
        99U, "camp-neg", "run-neg", valid_ped_ecsv.string(), valid_ped_ecsv.string(),
        "adaptive_bounded", dummy_ep, psha, tsha, cerr));
    EXPECT_TRUE(!cerr.empty());
    // Missing & malformed files rejected
    cerr.clear();
    EXPECT_TRUE(!neg_bridge.CommitCanaryPedestalAndThresholdOnline(
        99U, "camp-neg", "run-neg", (base / "no_such_pedestal.cond.ecsv").string(),
        valid_th_ecsv.string(), "adaptive_bounded", dummy_ep, psha, tsha, cerr));
    EXPECT_TRUE(!cerr.empty());
    cerr.clear();
    EXPECT_TRUE(!neg_bridge.CommitCanaryPedestalAndThresholdOnline(
        99U, "camp-neg", "run-neg", valid_ped_ecsv.string(), bad_ecsv.string(), "adaptive_bounded",
        dummy_ep, psha, tsha, cerr));
    EXPECT_TRUE(!cerr.empty());
    EXPECT_TRUE(ResolveOnlineSha(neg_dir / "conditions.db", v3::PlanarPedestal::kTypeId) ==
                init_ped_sha);
    EXPECT_TRUE(ResolveOnlineSha(neg_dir / "conditions.db", v3::PlanarTriggerThreshold::kTypeId) ==
                init_th_sha);
    // [P2-2] Uniform outside-allowed-roots error (no existence oracle across /etc/passwd vs nonexistent)!
    {
      std::string err_exist, err_missing;
      EXPECT_TRUE(!neg_bridge.IsStagedBundlePathAllowed("/etc/passwd", err_exist));
      EXPECT_TRUE(!neg_bridge.IsStagedBundlePathAllowed("/etc/nonexistent_audit_probe_xyz_999",
                                                        err_missing));
      EXPECT_TRUE(err_exist.find("outside allowed staging directories") != std::string::npos);
      EXPECT_TRUE(err_missing.find("outside allowed staging directories") != std::string::npos);
    }
    neg_bridge.Close();
    std::cout << "  [PASS] CommitCanaryPedestalAndThresholdOnline rejects empty/missing/malformed/wrong-type ECSV with 0 online mutations\n";
  }

  // [P1] Corrupt/schema-invalid condition payload in Sync-2 bundle MUST be rejected by BOTH
  // InspectCandidateBundle AND ApplySync2Bundle before touching `online`!
  const fs::path bad_align_bundle = stage_dir / "bad_align_schema.cond.db.zst";
  {
    const std::string bad_align_sha = make_bundle(
        bad_align_bundle, v3::PlanarAlignment::kTypeId, "planar.alignment.v1",
        R"({"bad_field": 123})", true, 99U, "hot_immediate");
    EXPECT_TRUE(!bad_align_sha.empty());
    ConditionsBridge v_bridge;
    v_bridge.SetAllowedStageRoots({stage_dir.string()});
    const fs::path v_dir = base / "validate_bundle_dir";
    std::string verr;
    EXPECT_TRUE(v_bridge.Open(v_dir.string(), "shentie-s3w9-test", verr));
    EXPECT_TRUE(v_bridge.EnsureInitGenesis(pkg_src.string(), "shentie-s3w9-test", "v_test", verr));
    const std::string pre_align_sha =
        ResolveOnlineSha(v_dir / "conditions.db", v3::PlanarAlignment::kTypeId);

    bool ch_changed = false;
    std::string in_ch, in_geo;
    std::uint64_t bseq = 0U;
    std::string ierr;
    EXPECT_TRUE(!v_bridge.InspectCandidateBundle(bad_align_bundle.string(), {}, ch_changed, in_ch,
                                                in_geo, bseq, ierr));
    EXPECT_TRUE(!ierr.empty());

    Sync2ApplySummary ssum{};
    std::string aerr;
    EXPECT_TRUE(!v_bridge.ApplySync2Bundle(bad_align_bundle.string(), {}, "auditor", "bad_schema",
                                           false, ssum, aerr));
    EXPECT_TRUE(!aerr.empty());
    EXPECT_TRUE(ResolveOnlineSha(v_dir / "conditions.db", v3::PlanarAlignment::kTypeId) ==
                pre_align_sha);
    v_bridge.Close();
    std::cout << "  [PASS] [P1] InspectCandidateBundle + ApplySync2Bundle reject schema-invalid planar.alignment with 0 online mutations\n";

    // [P2-1] ConditionsBridge::RecordContextInterval with empty origin_tier defaults to
    // schema-valid "commissioned_default" and passes Sync-2 candidate bundle validation.
    {
      const fs::path ctx_dir = base / "p2_1_ctx_origin_tier";
      ConditionsBridge ctx_bridge;
      ctx_bridge.SetAllowedStageRoots({stage_dir.string()});
      std::string cerr;
      EXPECT_TRUE(ctx_bridge.Open(ctx_dir.string(), "shentie-s3w9-test", cerr));
      EXPECT_TRUE(ctx_bridge.EnsureInitGenesis(pkg_src.string(), "shentie-s3w9-test", "ctx_test",
                                               cerr));
      ContextIntervalBridgeRecord crec{};
      crec.campaign_id = "camp-p2-1";
      crec.revision = 1;
      crec.noise_level = "quiet";
      crec.motion_state = "stationary";
      crec.regime_label = "nominal";
      crec.origin_tier = "";  // empty -> must default to "commissioned_default"
      crec.start_utc_ns = 1900000000000000000LL;
      crec.end_utc_ns = 0;
      std::string ctx_sha;
      EXPECT_TRUE(ctx_bridge.RecordContextInterval(crec, "run-p2-1", ctx_sha, cerr));
      EXPECT_TRUE(ctx_sha.size() == 64U);

      const fs::path ctx_bundle = stage_dir / "p2_1_default_ctx.cond.db.zst";
      {
        const fs::path tmp_db = ctx_bundle.string() + ".tmp.db";
        fs::copy_file(ctx_dir / "conditions.db", tmp_db, fs::copy_options::overwrite_existing);
        std::unique_ptr<v3::SqliteConditionsStoreV3> bstore;
        EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenWriter(tmp_db.string(), bstore, cerr));
        v3::BundleMetaRecord bm{};
        bm.bundle_seq = 1U;
        bm.target_station_id = "shentie-s3w9-test";
        bm.activation_policy = "auto";
        EXPECT_TRUE(bstore->ExportZstdBundleToFile(ctx_bundle.string(), cerr, bm));
        bstore.reset();
        fs::remove(tmp_db);
      }

      bool ch_changed = false;
      std::string in_ch, in_geo, ierr;
      std::uint64_t bseq = 0U;
      EXPECT_TRUE(ctx_bridge.InspectCandidateBundle(ctx_bundle.string(), {}, ch_changed, in_ch,
                                                    in_geo, bseq, ierr));
      Sync2ApplySummary csum{};
      EXPECT_TRUE(ctx_bridge.ApplySync2Bundle(ctx_bundle.string(), {}, "auditor", "p2_1_ctx_ok",
                                              false, csum, ierr));
      ctx_bridge.Close();
      std::cout << "  [PASS] [P2-1] RecordContextInterval empty origin_tier defaults to commissioned_default and passes Sync-2 validation\n";
    }
  }

  // [P1-1] Sync-2 anti-rollback & target_station_id bypass hardening (including "station-default"):
  // Reject missing cond_bundle_meta, bundle_seq == 0, empty target_station_id, and cross-station bundles!
  {
    const fs::path p1_dir = base / "p1_1_station_default_guard";
    std::string perr;
    ConditionsBridge def_bridge;
    def_bridge.SetAllowedStageRoots({stage_dir.string()});
    EXPECT_TRUE(def_bridge.Open(p1_dir.string(), "station-default", perr));
    EXPECT_TRUE(def_bridge.EnsureInitGenesis(pkg_src.string(), "station-default", "p1_1", perr));
    const std::string pre_tl_sha =
        ResolveOnlineSha(p1_dir / "conditions.db", v3::PlanarTriggerLogic::kTypeId);

    auto write_meta_case = [&](const fs::path& zst_out,
                               std::optional<v3::BundleMetaRecord> bm_opt) {
      const fs::path tmp_db = zst_out.string() + ".tmp.db";
      fs::copy_file(p1_dir / "conditions.db", tmp_db, fs::copy_options::overwrite_existing);
      std::unique_ptr<v3::SqliteConditionsStoreV3> bstore;
      std::string serr;
      EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenWriter(tmp_db.string(), bstore, serr));
      v3::ConditionMeta meta{};
      meta.author = "p1_1";
      meta.created_utc = "2026-12-23T00:00:00Z";
      meta.detector_model = "shentie";
      meta.pedigree = "CALIBRATED";
      v3::ConditionDocument doc;
      EXPECT_TRUE(v3::ConditionDocument::FromJsonTreeString(
          v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1", meta, std::nullopt,
          R"({"trigger_chambers_min":3,"fired_strips_min":2,"window_ticks":55,"deadtime_ticks":0})",
          doc, serr));
      const std::int64_t ts = 2300000000000000000LL;
      std::string sha;
      EXPECT_TRUE(bstore->PutPayload(doc, v3::PayloadFormat::kJsonZst, ts, sha, serr));
      v3::WindowInsertSpec w{};
      w.condition_type = v3::PlanarTriggerLogic::kTypeId;
      w.timeline = v3::kTimelineOnline;
      w.valid_from_ns = ts;
      w.is_epoch_promotion = true;
      w.epoch_id = 5U;
      w.payload_sha256 = sha;
      w.committed_utc_ns = ts;
      w.author = "p1_1";
      std::uint64_t oseq = 0, lseq = 0;
      EXPECT_TRUE(bstore->InsertWindow(w, oseq, lseq, serr));
      EXPECT_TRUE(bstore->ExportZstdBundleToFile(zst_out.string(), serr, bm_opt));
      bstore.reset();
      fs::remove(tmp_db);
    };

    const fs::path no_meta = stage_dir / "p1_1_no_meta.cond.db.zst";
    write_meta_case(no_meta, std::nullopt);
    const fs::path zero_seq = stage_dir / "p1_1_zero_seq.cond.db.zst";
    {
      v3::BundleMetaRecord bm{};
      bm.bundle_seq = 0U;
      bm.target_station_id = "station-default";
      bm.activation_policy = "auto";
      write_meta_case(zero_seq, bm);
    }
    const fs::path empty_station = stage_dir / "p1_1_empty_station.cond.db.zst";
    {
      v3::BundleMetaRecord bm{};
      bm.bundle_seq = 5U;
      bm.target_station_id = "";
      bm.activation_policy = "auto";
      write_meta_case(empty_station, bm);
    }
    const fs::path cross_station = stage_dir / "p1_1_cross_station.cond.db.zst";
    {
      v3::BundleMetaRecord bm{};
      bm.bundle_seq = 5U;
      bm.target_station_id = "other-station";
      bm.activation_policy = "auto";
      write_meta_case(cross_station, bm);
    }

    for (const fs::path& bad_p : {no_meta, zero_seq, empty_station, cross_station}) {
      bool ch_changed = false;
      std::string in_ch, in_geo, ierr;
      std::uint64_t bseq = 0U;
      EXPECT_TRUE(!def_bridge.InspectCandidateBundle(bad_p.string(), {}, ch_changed, in_ch, in_geo,
                                                    bseq, ierr));
      EXPECT_TRUE(!ierr.empty());
      Sync2ApplySummary ssum{};
      std::string aerr;
      EXPECT_TRUE(!def_bridge.ApplySync2Bundle(bad_p.string(), {}, "p1_1", "bypass_probe", false,
                                               ssum, aerr));
      EXPECT_TRUE(!aerr.empty());
      EXPECT_TRUE(ResolveOnlineSha(p1_dir / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
                  pre_tl_sha);
    }
    def_bridge.Close();
    std::cout << "  [PASS] [P1-1] Sync-2 rejects missing bundle_meta, bundle_seq==0, empty/cross target_station_id (incl. station-default)\n";
  }

  // [P2-1-R10] Non-planar continuous stream windows (gas.operating_state) on an uncommissioned
  // Day-0 store MUST NOT clear bootstrap_required, AND StationHost must expose machine_id +
  // bootstrap_required cleanly immediately on startup!
  {
    const fs::path day0_gas_dir = base / "day0_gas_not_commissioned";
    fs::create_directories(day0_gas_dir);
    std::string gerr;
    {
      ConditionsBridge gb;
      EXPECT_TRUE(gb.Open(day0_gas_dir.string(), "shentie-s3w9-test", gerr));
      GasGainBridgeSample g_in{};
      g_in.box_temperature_c = 22.0;
      g_in.ambient_baro_kpa = 101.3;
      g_in.drift_voltage_v = 980.0;
      g_in.mesh_voltages_v = {500.0, 500.0, 500.0};
      g_in.observed_utc_ns = 1790000000000000000LL;
      bool emitted = false;
      std::string sha_out;
      EXPECT_TRUE(gb.MaybeRecordGasGainEnv(g_in, "camp-day0", "run-day0", emitted, sha_out, gerr));
      EXPECT_TRUE(emitted);
      ConditionsSummaryDto sum{};
      EXPECT_TRUE(gb.QuerySummary(sum, gerr));
      EXPECT_TRUE(sum.online_window_count > 0U);
      EXPECT_TRUE(sum.active_epoch_id == 0U);
      gb.Close();
    }

    StationHostConfig dcfg{};
    dcfg.mode = StationMode::kSim;
    dcfg.role = StationRole::kCoordinator;
    dcfg.instance_id = "day0-gas-01";
    dcfg.campaign_id = "camp-day0";
    dcfg.ipc_dir = (base / "day0_ipc").string();
    dcfg.config_dir = cfg_dir.string();
    dcfg.topology_path = (cfg_dir / "station_topology.toml").string();
    dcfg.conditions_db_dir = day0_gas_dir.string();
    dcfg.work_dir = (base / "day0_work").string();
    dcfg.daq_output_dir = (base / "day0_daq").string();
    dcfg.db_dir = (base / "day0_db").string();
    dcfg.campaign_config_path = camp_path;
    dcfg.require_lease_for_domains = false;
    dcfg.daq_client_factory = [world]() { return std::make_unique<S3W9FakeDaq>(world); };
    dcfg.dqm_client_factory = [world]() { return std::make_unique<S3W9FakeDqm>(world); };
    dcfg.calib_runner_factory = [world]() { return std::make_unique<S3W9FakeCalib>(world); };
    StationHost day0_host(dcfg);
    EXPECT_TRUE(day0_host.Start(gerr));

    muon::backbone::BackboneContext dctx(1);
    muon::backbone::ControlClient dcli(dctx, day0_host.rpc_endpoint());
    muon::v1::GetStatusRequest q;
    const auto st = dcli.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
        "instrument", "GetStatus", q, ropts);
    EXPECT_TRUE(st.status.ok);
    EXPECT_TRUE(st.reply.conditions_status().bootstrap_required());
    const auto ov = dcli.call<muon::v1::GetStatusRequest, muon::v1::StationOverview>(
        "instrument", "GetOverview", q, ropts);
    EXPECT_TRUE(ov.status.ok);
    EXPECT_TRUE(ov.reply.instrument().identity().target_id() == "shentie-s3w9-test");
    EXPECT_TRUE(ov.reply.instrument().conditions_status().bootstrap_required());

    dcli.stop();
    dctx.shutdown();
    day0_host.Stop();
    std::cout << "  [PASS] [P2-1-R10] Non-planar gas.operating_state keeps bootstrap_required==true and StationHost initial snapshot exposes machine_id\n";
  }

  // [P2-1] Fallback LKG directory scan MUST sort numeric epoch IDs (epoch_10 > epoch_9), not strings!
  {
    const fs::path rb_dir = base / "rb_numeric_sort";
    std::string rerr;
    ConditionsBridge rb_setup;
    rb_setup.SetAllowedStageRoots({stage_dir.string()});
    EXPECT_TRUE(rb_setup.Open(rb_dir.string(), "shentie-s3w9-test", rerr));
    EXPECT_TRUE(rb_setup.EnsureInitGenesis(pkg_src.string(), "shentie-s3w9-test", "rb_test", rerr));

    auto write_tl_snap = [&](const fs::path& zst_path, int ch_min, std::uint64_t ep) -> std::string {
      std::string sha;
      const fs::path tmp_snap = base / ("snap_ep_" + std::to_string(ep) + ".db");
      fs::copy_file(rb_dir / "conditions.db", tmp_snap, fs::copy_options::overwrite_existing);
      std::unique_ptr<v3::SqliteConditionsStoreV3> st;
      std::string serr;
      EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenWriter(tmp_snap.string(), st, serr));
      v3::ConditionMeta meta{};
      meta.author = "rb_test";
      meta.created_utc = "2026-12-23T00:00:00Z";
      meta.detector_model = "shentie";
      meta.pedigree = "CALIBRATED";
      v3::ConditionDocument doc;
      EXPECT_TRUE(v3::ConditionDocument::FromJsonTreeString(
          v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1", meta, std::nullopt,
          std::string(R"({"trigger_chambers_min":)") + std::to_string(ch_min) +
              R"(,"fired_strips_min":2,"window_ticks":48,"deadtime_ticks":0})",
          doc, serr));
      const std::int64_t ts = 2100000000000000000LL + static_cast<std::int64_t>(ep) * 1000000LL;
      EXPECT_TRUE(st->PutPayload(doc, v3::PayloadFormat::kJsonZst, ts, sha, serr));
      v3::WindowInsertSpec w{};
      w.condition_type = v3::PlanarTriggerLogic::kTypeId;
      w.timeline = v3::kTimelineOnline;
      w.valid_from_ns = ts;
      w.is_epoch_promotion = true;
      w.epoch_id = ep;
      w.payload_sha256 = sha;
      w.committed_utc_ns = ts;
      w.author = "rb_test";
      std::uint64_t oseq = 0, lseq = 0;
      EXPECT_TRUE(st->InsertWindow(w, oseq, lseq, serr));
      v3::BundleMetaRecord bm{};
      bm.bundle_seq = ep;
      bm.target_station_id = "shentie-s3w9-test";
      bm.activation_policy = "auto";
      bm.created_utc_ns = ts;
      EXPECT_TRUE(st->ExportZstdBundleToFile(zst_path.string(), serr, bm));
      st.reset();
      fs::remove(tmp_snap);
      return sha;
    };

    (void)write_tl_snap(rb_dir / "lkg_rollback_epoch_9.cond.db.zst", 1, 9U);
    const std::string ep10_sha =
        write_tl_snap(rb_dir / "lkg_rollback_epoch_10.cond.db.zst", 3, 10U);
    const fs::path ep11_bundle = stage_dir / "ep11_override.cond.db.zst";
    const std::string ep11_sha =
        write_tl_snap(ep11_bundle, 4, 11U);
    Sync2ApplySummary s11{};
    EXPECT_TRUE(rb_setup.ApplySync2Bundle(ep11_bundle.string(), {}, "rb_test", "advance_ep11",
                                          false, s11, rerr));
    EXPECT_TRUE(ResolveOnlineSha(rb_dir / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
                ep11_sha);
    rb_setup.Close();

    ConditionsBridge rb_fresh;
    EXPECT_TRUE(rb_fresh.Open(rb_dir.string(), "shentie-s3w9-test", rerr));
    Sync2ApplySummary srb{};
    EXPECT_TRUE(rb_fresh.RollbackToLastKnownGood("op", "numeric_rb", 0U, srb, rerr));
    EXPECT_TRUE(ResolveOnlineSha(rb_dir / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
                ep10_sha);
    rb_fresh.Close();
    std::cout << "  [PASS] [P2-1] Fallback LKG directory scan picks numeric epoch_10 over epoch_9\n";
  }

  // [P2-3] StationTopology negative regression tests: non-table site, non-string site_origin_id, non-table domains
  {
    for (const auto& [name, content] : std::vector<std::pair<std::string, std::string>>{
             {"topo_site_str.toml", "schema_version = 1\nmachine_id = \"t\"\nsite = \"bad\"\n"},
             {"topo_origin_int.toml", "schema_version = 1\nmachine_id = \"t\"\nsite_origin_id = 123\n"},
             {"topo_domains_str.toml", "schema_version = 1\nmachine_id = \"t\"\ndomains = \"bad\"\n"},
             {"topo_domains_env_str.toml", "schema_version = 1\nmachine_id = \"t\"\n[domains]\nenv = \"bad\"\n"},
             {"topo_domains_vib_int.toml", "schema_version = 1\nmachine_id = \"t\"\n[domains]\nvibration = 123\n"},
         }) {
      const fs::path tp = base / name;
      std::ofstream tofs(tp, std::ios::trunc);
      tofs << content;
      tofs.close();
      StationTopology t_out{};
      std::string terr;
      EXPECT_TRUE(!LoadStationTopologyFromTomlFile(tp.string(), t_out, terr));
      EXPECT_TRUE(!terr.empty());
    }
    std::cout << "  [PASS] LoadStationTopologyFromTomlFile rejects non-table site/domains and non-string site_origin_id\n";
  }

  // 4. Sync-2 U1 hot apply + PROBATION persistence + watchdog_auto_revert + explicit Rollback!
  const std::string pre_u1_tl_sha = ResolveOnlineSha(cond_db, v3::PlanarTriggerLogic::kTypeId);
  const fs::path u1_bundle = stage_dir / "u1_hot.cond.db.zst";
  const std::string u1_tl_sha = make_bundle(
      u1_bundle, v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1",
      R"({"trigger_chambers_min":3,"fired_strips_min":2,"window_ticks":48,"deadtime_ticks":0})",
      true, 10U, "hot_immediate");
  EXPECT_TRUE(u1_tl_sha != pre_u1_tl_sha);

  // Regression tests for Defect 2:
  // (a) expected_sha256 mismatch on staged_bundle_path MUST be rejected with 0 state mutation!
  {
    muon::v1::ApplyConditionsBundleRequest bad_sha_req;
    bad_sha_req.set_staged_bundle_path(u1_bundle.string());
    bad_sha_req.set_expected_sha256(std::string(64, '0'));
    bad_sha_req.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
    bad_sha_req.set_issued_by("s3w9_eng");
    const auto brep = sync2_rpc.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
        "instrument", "ApplyConditionsBundle", bad_sha_req, ropts);
    EXPECT_TRUE(!brep.status.ok);
    EXPECT_TRUE(brep.status.error_code == "SHA256_MISMATCH");
    EXPECT_TRUE(ResolveOnlineSha(cond_db, v3::PlanarTriggerLogic::kTypeId) == pre_u1_tl_sha);
  }
  // (b) CONDITIONS_UPGRADE_MODE_IDLE_ONLY MUST be rejected while running physics/acquiring!
  {
    muon::v1::ApplyConditionsBundleRequest idle_req;
    idle_req.set_staged_bundle_path(u1_bundle.string());
    idle_req.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_IDLE_ONLY);
    idle_req.set_issued_by("s3w9_eng");
    const auto irep = sync2_rpc.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
        "instrument", "ApplyConditionsBundle", idle_req, ropts);
    EXPECT_TRUE(!irep.status.ok);
    EXPECT_TRUE(irep.status.status == 409);
    EXPECT_TRUE(irep.status.code == muon::v1::ERROR_CODE_WRONG_LIFECYCLE_STATE);
    EXPECT_TRUE(irep.status.error_code == "WRONG_LIFECYCLE_STATE");
    EXPECT_TRUE(ResolveOnlineSha(cond_db, v3::PlanarTriggerLogic::kTypeId) == pre_u1_tl_sha);
  }
  // (c) [P1-2] ApplyConditionsBundle MUST reject staged_bundle_path outside allowed staging roots!
  {
    const fs::path outside_bundle = base / "outside_evil_stage.cond.db.zst";
    fs::copy_file(u1_bundle, outside_bundle, fs::copy_options::overwrite_existing);
    for (const std::string& bad_path :
         {std::string("/etc/passwd"), outside_bundle.string(),
          (cond_dir / "sync2_inbox" / "../../etc/passwd").string()}) {
      muon::v1::ApplyConditionsBundleRequest bad_p_req;
      bad_p_req.set_staged_bundle_path(bad_path);
      bad_p_req.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
      bad_p_req.set_issued_by("s3w9_sec");
      const auto brep =
          sync2_rpc.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
              "instrument", "ApplyConditionsBundle", bad_p_req, ropts);
      EXPECT_TRUE(!brep.status.ok);
      EXPECT_TRUE(brep.status.status == 400);
      EXPECT_TRUE(ResolveOnlineSha(cond_db, v3::PlanarTriggerLogic::kTypeId) == pre_u1_tl_sha);
    }
  }
  std::cout << "  [PASS] Sync-2 rejected bad staged_bundle_path expected_sha256, unconfined staged paths, and active IDLE_ONLY\n";

  {
    muon::v1::ApplyConditionsBundleRequest areq;
    areq.set_staged_bundle_path(u1_bundle.string());
    areq.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
    areq.set_issued_by("s3w9_eng");
    const auto arep = sync2_rpc.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
        "instrument", "ApplyConditionsBundle", areq, ropts);
    EXPECT_TRUE(arep.status.ok && arep.reply.accepted());
    EXPECT_TRUE(arep.reply.error_code() == "APPLIED_U1");
  }
  EXPECT_TRUE(ResolveOnlineSha(cond_db, v3::PlanarTriggerLogic::kTypeId) == u1_tl_sha);
  const fs::path prob_file = cond_dir / "probation_state.json";
  EXPECT_TRUE(fs::is_regular_file(prob_file));
  {
    std::ifstream ifs(prob_file);
    const auto pj = Json::parse(ifs);
    EXPECT_TRUE(pj.value("state", "") == "PROBATION");
  }

  // Trigger >10x noise storm (45 Hz baseline -> 1200 Hz) during PROBATION -> watchdog_auto_revert!
  {
    std::lock_guard<std::mutex> lk(world->mu);
    world->rate_hz = 1200.0;
  }
  const bool prob_reverted = WaitUntil(
      [&]() {
        if (!fs::is_regular_file(prob_file)) return false;
        std::ifstream ifs(prob_file);
        const auto pj = Json::parse(ifs, nullptr, false);
        return pj.is_object() && pj.value("state", "") == "REVERTED";
      },
      5000);
  if (!prob_reverted) {
    std::ifstream ifs(prob_file);
    std::cerr << "Probation did not revert! file="
              << std::string((std::istreambuf_iterator<char>(ifs)),
                             std::istreambuf_iterator<char>())
              << "\n";
  }
  EXPECT_TRUE(prob_reverted);
  {
    std::lock_guard<std::mutex> lk(world->mu);
    world->rate_hz = 45.0;
  }
  EXPECT_TRUE(ResolveOnlineSha(cond_db, v3::PlanarTriggerLogic::kTypeId) == pre_u1_tl_sha);
  std::cout << "  [PASS] Sync-2 U1 hot apply + PROBATION watchdog_auto_revert restored LKG\n";

  // Test anti-rollback rejection + explicit RollbackConditionsEpoch after fresh U1 apply!
  {
    // Re-applying stale ep=10 bundle MUST be rejected by anti-rollback!
    muon::v1::ApplyConditionsBundleRequest stale_req;
    stale_req.set_staged_bundle_path(u1_bundle.string());
    stale_req.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
    stale_req.set_issued_by("s3w9_eng");
    const auto stale_rep =
        sync2_rpc.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
            "instrument", "ApplyConditionsBundle", stale_req, ropts);
    EXPECT_TRUE(!stale_rep.status.ok || !stale_rep.reply.accepted());

    const fs::path u1_bundle_2 = stage_dir / "u1_hot_2.cond.db.zst";
    const std::string u1_tl_sha_2 = make_bundle(
        u1_bundle_2, v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1",
        R"({"trigger_chambers_min":3,"fired_strips_min":2,"window_ticks":52,"deadtime_ticks":0})",
        true, 11U, "hot_immediate");
    muon::v1::ApplyConditionsBundleRequest areq;
    areq.set_staged_bundle_path(u1_bundle_2.string());
    areq.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
    areq.set_issued_by("s3w9_eng");
    const auto arep = sync2_rpc.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
        "instrument", "ApplyConditionsBundle", areq, ropts);
    EXPECT_TRUE(arep.status.ok && arep.reply.accepted());
    EXPECT_TRUE(ResolveOnlineSha(cond_db, v3::PlanarTriggerLogic::kTypeId) == u1_tl_sha_2);

    muon::v1::RollbackConditionsEpochRequest rreq;
    rreq.set_reason("explicit_s3w9_rollback");
    rreq.set_issued_by("s3w9_eng");
    const auto rrep = sync2_rpc.call<muon::v1::RollbackConditionsEpochRequest, muon::v1::CommandResponse>(
        "instrument", "RollbackConditionsEpoch", rreq, ropts);
    EXPECT_TRUE(rrep.status.ok && rrep.reply.accepted());
    EXPECT_TRUE(ResolveOnlineSha(cond_db, v3::PlanarTriggerLogic::kTypeId) == pre_u1_tl_sha);
  }
  std::cout << "  [PASS] Explicit RollbackConditionsEpoch restored LKG cleanly\n";

  // 5. Sync-2 U2 (channel_map change) -> CONTROLLED_QUIESCE_NOW + seal <run_dir>/conditions.cond.db.zst + 0x0F cascade!
  std::ostringstream cmap_ecsv;
  cmap_ecsv
      << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
      << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"mux_idx\"},"
      << "{\"datatype\": \"bool\", \"name\": \"connected\"},"
      << "{\"datatype\": \"int8\", \"name\": \"chamber\"},"
      << "{\"datatype\": \"string\", \"name\": \"view\"},"
      << "{\"datatype\": \"int16\", \"name\": \"channel_idx\"}], "
      << "\"meta\": {\"condition_type\": \"planar.channel_map\", \"format\": \"muon.condition.v1\", "
      << "\"meta\": {\"author\": \"s3w9_u2\", \"created_utc\": \"2026-12-22T02:00:00Z\", "
      << "\"detector_model\": \"shentie\", \"pedigree\": \"COMMISSIONED\"}, "
      << "\"params\": {\"adc_fc_per_lsb\": [0.0050, 0.0050, 0.0050], "
      << "\"adm_count\": 3, \"channels_per_chip\": 128, \"chips_per_adm_list\": [6, 6, 6]}, "
      << "\"schema_id\": \"planar.channel_map.v1\"}}\n"
      << "adm,chip,ch,mux_idx,connected,chamber,view,channel_idx\n";
  for (int adm = 0; adm < 3; ++adm) {
    for (int chip = 0; chip < 6; ++chip) {
      for (int ch = 0; ch < 128; ++ch) {
        const bool is_y = (chip == 0 || chip == 1);
        const bool is_x = (chip == 3 || chip == 4);
        const bool conn = (is_y || is_x);
        const int strip = is_y ? (chip * 128 + ch) : (is_x ? ((chip - 3) * 128 + ch) : -1);
        cmap_ecsv << adm << "," << chip << "," << ch << ",0," << (conn ? "true" : "false") << ","
                  << (conn ? adm : -1) << "," << (is_x ? "X" : (is_y ? "Y" : "")) << "," << strip << "\n";
      }
    }
  }
  const fs::path u2_bundle = stage_dir / "u2_cmap.cond.db.zst";
  const std::string u2_cmap_sha = make_bundle(
      u2_bundle, v3::PlanarChannelMap::kTypeId, "planar.channel_map.v1",
      cmap_ecsv.str(), false, 12U, "controlled_quiesce_now");
  std::uint64_t bl_before_u2 = 0U;
  std::uint64_t stops_before_u2 = 0U;
  {
    bl_before_u2 = host.core_host()->core().GetCalibrationTelemetry().baselines_completed;
    std::lock_guard<std::mutex> lk(world->mu);
    stops_before_u2 = world->daq_stop_calls;
  }
  {
    muon::v1::ApplyConditionsBundleRequest u2req;
    u2req.set_staged_bundle_path(u2_bundle.string());
    u2req.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_UNSPECIFIED);  // auto-detects U2!
    u2req.set_issued_by("s3w9_eng");
    const auto u2rep = sync2_rpc.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
        "instrument", "ApplyConditionsBundle", u2req, ropts);
    EXPECT_TRUE(u2rep.status.ok && u2rep.reply.accepted());
    EXPECT_TRUE(u2rep.reply.error_code() == "APPLIED_U2");
  }
  EXPECT_TRUE(ResolveOnlineSha(cond_db, v3::PlanarChannelMap::kTypeId) == u2_cmap_sha);
  {
    std::lock_guard<std::mutex> lk(world->mu);
    EXPECT_TRUE(world->daq_stop_calls > stops_before_u2);
    EXPECT_TRUE(!world->last_sealed_run_dir.empty());
    EXPECT_TRUE(fs::is_regular_file(fs::path(world->last_sealed_run_dir) / "conditions.cond.db.zst"));
  }
  const bool u2_ok = WaitUntil(
      [&]() {
        const auto ct = host.core_host()->core().GetCalibrationTelemetry();
        const auto st = host.core_host()->SnapshotStatus();
        return ct.baselines_completed > bl_before_u2 &&
               (st.lifecycle == CampaignLifecycleState::kRunningPhysics ||
                st.lifecycle == CampaignLifecycleState::kIdle);
      },
      20000);
  if (!u2_ok) {
    const auto ct = host.core_host()->core().GetCalibrationTelemetry();
    const auto st = host.core_host()->SnapshotStatus();
    std::cerr << "U2 cascade timeout: bl_before=" << bl_before_u2
              << " bl_now=" << ct.baselines_completed
              << " lifecycle=" << ToString(st.lifecycle)
              << " safety=" << ToString(st.safety)
              << " last_err=" << st.last_error
              << " safety_reason=" << st.safety_reason << "\n";
  }
  EXPECT_TRUE(u2_ok);
  if (host.core_host()->SnapshotStatus().lifecycle == CampaignLifecycleState::kIdle) {
    muon::v1::StartRecipeRequest rreq;
    rreq.set_recipe_id("continuous_campaign");
    rreq.set_reason("resume_after_u2_quiesce");
    const auto rrep = inst_rpc.call<muon::v1::StartRecipeRequest, muon::v1::CommandResponse>(
        "instrument", "StartRecipe", rreq, ropts);
    EXPECT_TRUE(rrep.status.ok && rrep.reply.accepted());
    EXPECT_TRUE(WaitUntil(
        [&]() {
          return host.core_host()->SnapshotStatus().lifecycle ==
                 CampaignLifecycleState::kRunningPhysics;
        },
        20000));
  }
  std::cout << "  [PASS] Sync-2 U2 channel_map change executed CONTROLLED_QUIESCE_NOW, run seal & mandatory 0x0F cascade\n";

  // 6. Verify muonctl conditions {status, history, diff-staged, export-delta, apply, rollback}!
  const std::string muonctl_bin = MUON_CTL_BIN_HINT;
  if (!muonctl_bin.empty() && ::access(muonctl_bin.c_str(), X_OK) == 0) {
    auto run_ctl = [&](const std::vector<std::string>& extra) -> int {
      const pid_t pid = ::fork();
      if (pid == 0) {
        std::vector<std::string> args = {muonctl_bin, "--station-rpc", host.rpc_endpoint(),
                                         "--timeout-ms", "20000", "--json"};
        args.insert(args.end(), extra.begin(), extra.end());
        std::vector<char*> argv;
        for (auto& s : args) argv.push_back(s.data());
        argv.push_back(nullptr);
        ::execv(muonctl_bin.c_str(), argv.data());
        ::_exit(127);
      }
      int st = 0;
      ::waitpid(pid, &st, 0);
      return WIFEXITED(st) ? WEXITSTATUS(st) : -1;
    };
    const fs::path u1_bundle_3 = base / "u1_hot_3.cond.db.zst";
    (void)make_bundle(
        u1_bundle_3, v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1",
        R"({"trigger_chambers_min":3,"fired_strips_min":2,"window_ticks":56,"deadtime_ticks":0})",
        true, 13U, "hot_immediate");
    const fs::path delta_out = base / "ctl_delta.cond.db.zst";
    EXPECT_TRUE(run_ctl({"conditions", "status"}) == 0);
    EXPECT_TRUE(run_ctl({"conditions", "--rpc", host.sync2_rpc_endpoint(), "history", "--type",
                         "planar.geometry"}) == 0);
    EXPECT_TRUE(run_ctl({"conditions", "--rpc", host.sync2_rpc_endpoint(), "diff-staged", "--type",
                         "planar.geometry", "--lhs-set", "LIVE_ONLINE", "--rhs-set",
                         "LATEST_RECONCILED"}) == 0);
    EXPECT_TRUE(run_ctl({"conditions", "--rpc", host.sync2_rpc_endpoint(), "export-delta",
                         "--output", delta_out.string(), "--inline"}) == 0);
    EXPECT_TRUE(fs::is_regular_file(delta_out));
    EXPECT_TRUE(run_ctl({"conditions", "--rpc", host.sync2_rpc_endpoint(), "apply",
                         u1_bundle_3.string(), "--mode", "hot_immediate"}) == 0);
    EXPECT_TRUE(run_ctl({"conditions", "--rpc", host.rpc_endpoint(), "rollback", "--reason",
                         "muonctl_s3w9_rb"}) == 0);
    std::cout << "  [PASS] muonctl conditions {status, history, diff-staged, export-delta, apply, rollback}\n";
  }

  // 7. SafetyPreempt < 25 ms while Sync-2 worker is importing a ~16 MiB bundle!
  {
    const fs::path big_bundle = stage_dir / "big_16mib.cond.db.zst";
    const std::string pad_reason(6500U, 'x');
    std::ostringstream big_th;
    big_th
        << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
        << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
        << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
        << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
        << "{\"datatype\": \"float64\", \"name\": \"pedestal_mean_adc\"},"
        << "{\"datatype\": \"float64\", \"name\": \"threshold_delta_adc\"},"
        << "{\"datatype\": \"bool\", \"name\": \"masked\"},"
        << "{\"datatype\": \"string\", \"name\": \"mask_reason\"}], "
        << "\"meta\": {\"condition_type\": \"planar.trigger_threshold\", \"format\": \"muon.condition.v1\", "
        << "\"meta\": {\"author\": \"s3w9_big\", \"created_utc\": \"2026-12-22T03:00:00Z\", "
        << "\"detector_model\": \"shentie\", \"pedigree\": \"CALIBRATED\"}, "
        << "\"params\": {}, \"schema_id\": \"planar.trigger_threshold.v1\"}}\n"
        << "adm,chip,ch,pedestal_mean_adc,threshold_delta_adc,masked,mask_reason\n";
    for (int adm = 0; adm < 3; ++adm) {
      for (int chip = 0; chip < 6; ++chip) {
        for (int ch = 0; ch < 128; ++ch) {
          big_th << adm << "," << chip << "," << ch << ",16384.0,128.0,false," << pad_reason
                 << "\n";
        }
      }
    }
    (void)make_bundle(big_bundle, v3::PlanarTriggerThreshold::kTypeId,
                      "planar.trigger_threshold.v1", big_th.str(), false, 99U, "hot_immediate");

    std::atomic<bool> big_done{false};
    std::thread big_loader([&]() {
      muon::backbone::ControlClient s2cli(cctx, host.sync2_rpc_endpoint());
      muon::backbone::ControlCallOptions bopts = ropts;
      bopts.timeout = std::chrono::milliseconds(15000);
      muon::v1::ApplyConditionsBundleRequest req;
      req.set_staged_bundle_path(big_bundle.string());
      req.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
      req.set_issued_by("big_loader");
      (void)s2cli.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
          "instrument", "ApplyConditionsBundle", req, bopts);
      s2cli.stop();
      big_done.store(true, std::memory_order_release);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(5));

    muon::v1::SafetyCommandRequest sp_req;
    sp_req.set_verb(muon::v1::SAFETY_PREEMPTION_SAFE_STANDBY);
    sp_req.set_issued_by("s3w9_safety_lat");
    sp_req.set_reason("safety_during_16mib_sync2_import");
    const auto t0 = std::chrono::steady_clock::now();
    const auto sp_rep = inst_rpc.call<muon::v1::SafetyCommandRequest, muon::v1::CommandResponse>(
        "instrument", "SafetyPreempt", sp_req, ropts);
    const double rtt_ms =
        std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
    big_loader.join();
#if defined(__has_feature)
#define MUON_S3W9_HAS_FEATURE(x) __has_feature(x)
#else
#define MUON_S3W9_HAS_FEATURE(x) 0
#endif
#if defined(__SANITIZE_THREAD__) || MUON_S3W9_HAS_FEATURE(thread_sanitizer)
    constexpr double kSafetyPreemptBudgetMs = 150.0;
#elif defined(__SANITIZE_ADDRESS__) || MUON_S3W9_HAS_FEATURE(address_sanitizer)
    constexpr double kSafetyPreemptBudgetMs = 75.0;
#else
    constexpr double kSafetyPreemptBudgetMs = 25.0;
#endif
#undef MUON_S3W9_HAS_FEATURE
    std::cout << "  [METRIC] SafetyPreempt RTT=" << rtt_ms << " ms (budget < "
              << kSafetyPreemptBudgetMs << " ms) during 16 MiB Sync-2 import\n";
    if (!(sp_rep.status.ok && sp_rep.reply.accepted()) || !(rtt_ms < kSafetyPreemptBudgetMs)) {
      inst_rpc.stop();
      sync2_rpc.stop();
      cctx.shutdown();
      host.Stop();
    }
    EXPECT_TRUE(sp_rep.status.ok && sp_rep.reply.accepted());
    EXPECT_TRUE(rtt_ms < kSafetyPreemptBudgetMs);
    std::cout << "  [PASS] SafetyPreempt RTT=" << rtt_ms << " ms (< " << kSafetyPreemptBudgetMs
              << " ms) during 16 MiB Sync-2 import\n";
  }

  inst_rpc.stop();
  sync2_rpc.stop();
  cctx.shutdown();
  host.Stop();

  // Regression test for Defect 2b: IDLE_ONLY SUCCEEDS cleanly when instrument/DAQ are IDLE
  // (plus verifying matching staged_bundle_path expected_sha256 passes)!
  {
    active_bundle_base_db = genesis_cond_db;
    const fs::path idle_cond = base / "idle_only_cond";
    fs::create_directories(idle_cond);
    EXPECT_TRUE(v3::ConditionsEditor::InitStore((idle_cond / "conditions.db").string(),
                                                pkg_src.string(), "shentie-s3w9-test",
                                                "s3w9_idle", err, "standalone"));
    const std::string idle_camp_path = (base / "idle_campaign.json").string();
    {
      CampaignConfig icamp = MakeDefaultLab3SigmaConfig();
      icamp.baseline_schedule.startup_baseline = false;
      std::ofstream ofs(idle_camp_path, std::ios::trunc);
      ofs << SerializeCampaignConfigToJson(icamp);
    }
    auto idle_world = std::make_shared<SharedFakeWorld>();
    idle_world->daq_output_root = (base / "idle_daq").string();
    idle_world->daq_state = "configured";

    StationHostConfig icfg{};
    icfg.mode = StationMode::kSim;
    icfg.role = StationRole::kCoordinator;
    icfg.instance_id = "s3w9-idle-01";
    icfg.campaign_id = "camp-idle";
    icfg.ipc_dir = (base / "idle_ipc").string();
    icfg.config_dir = cfg_dir.string();
    icfg.conditions_db_dir = idle_cond.string();
    icfg.work_dir = (base / "idle_work").string();
    icfg.bundle_stage_dir = stage_dir.string();
    icfg.daq_output_dir = (base / "idle_daq").string();
    icfg.db_dir = (base / "idle_db").string();
    icfg.campaign_config_path = idle_camp_path;
    icfg.has_startup_baseline_override = true;
    icfg.startup_baseline_override = false;
    icfg.auto_start = false;
    icfg.require_lease_for_domains = false;
    icfg.daq_client_factory = [idle_world]() { return std::make_unique<S3W9FakeDaq>(idle_world); };
    icfg.dqm_client_factory = [idle_world]() { return std::make_unique<S3W9FakeDqm>(idle_world); };
    icfg.calib_runner_factory = [idle_world]() {
      return std::make_unique<S3W9FakeCalib>(idle_world);
    };
    StationHost idle_host(icfg);
    EXPECT_TRUE(idle_host.Start(err));

    const fs::path idle_bundle = stage_dir / "idle_u1.cond.db.zst";
    const std::string idle_tl_sha = make_bundle(
        idle_bundle, v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1",
        R"({"trigger_chambers_min":2,"fired_strips_min":2,"window_ticks":60,"deadtime_ticks":2})",
        true, 21U, "hot_immediate");
    std::ifstream ifs(idle_bundle, std::ios::binary);
    const std::string raw((std::istreambuf_iterator<char>(ifs)), std::istreambuf_iterator<char>());
    const std::string bundle_sha = ConditionsBridge::ComputeSha256Hex(raw);

    muon::backbone::BackboneContext ictx(1);
    muon::backbone::ControlClient isync2(ictx, idle_host.sync2_rpc_endpoint());
    muon::backbone::ControlClient istation(ictx, idle_host.rpc_endpoint());
    EXPECT_TRUE(WaitUntil(
        [&]() {
          muon::v1::GetStatusRequest q;
          const auto st = istation.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
              "instrument", "GetStatus", q, ropts);
          return st.status.ok && st.reply.lifecycle() == muon::v1::LIFECYCLE_STATE_IDLE;
        },
        5000));
    muon::v1::ApplyConditionsBundleRequest areq;
    areq.set_staged_bundle_path(idle_bundle.string());
    areq.set_expected_sha256(bundle_sha);
    areq.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_IDLE_ONLY);
    areq.set_issued_by("s3w9_idle_eng");
    const auto arep = isync2.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
        "instrument", "ApplyConditionsBundle", areq, ropts);
    if (!arep.status.ok || !arep.reply.accepted()) {
      std::cerr << "IDLE_ONLY ApplyConditionsBundle failed: rpc_ok=" << arep.status.ok
                << " rpc_status=" << arep.status.status << " rpc_msg=" << arep.status.detail
                << " err=" << arep.reply.error_code() << " msg=" << arep.reply.message() << "\n";
    }
    EXPECT_TRUE(arep.status.ok && arep.reply.accepted());
    EXPECT_TRUE(ResolveOnlineSha(idle_cond / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
                idle_tl_sha);

    // [F-01] Suffix-less Zstd bundle (`muon_cond_upload_nosuffix`, staged inside stage_dir)
    // MUST be detected by Zstd magic bytes on sync2 (NOT rejected as non-SQLite due to missing `.zst` suffix)!
    {
      const fs::path nosuf_bundle = stage_dir / "muon_cond_upload_nosuffix";
      const std::string nosuf_sha = make_bundle(
          nosuf_bundle, v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1",
          R"({"trigger_chambers_min":2,"fired_strips_min":2,"window_ticks":61,"deadtime_ticks":2})",
          true, 22U, "hot_immediate");
      std::ifstream nifs(nosuf_bundle, std::ios::binary);
      const std::string nraw((std::istreambuf_iterator<char>(nifs)),
                             std::istreambuf_iterator<char>());
      const std::string nsha = ConditionsBridge::ComputeSha256Hex(nraw);
      muon::v1::ApplyConditionsBundleRequest nreq;
      nreq.set_staged_bundle_path(nosuf_bundle.string());
      nreq.set_expected_sha256(nsha);
      nreq.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
      nreq.set_issued_by("s3w9_nosuf_eng");
      const auto nrep = isync2.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
          "instrument", "ApplyConditionsBundle", nreq, ropts);
      EXPECT_TRUE(nrep.status.ok && nrep.reply.accepted());
      EXPECT_TRUE(ResolveOnlineSha(idle_cond / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
                  nosuf_sha);
    }

    // [P2-1] Uppercase hex expected_sha256 on inline_zstd_bytes MUST succeed!
    {
      const fs::path upper_bundle = base / "idle_upper_inline.cond.db.zst";
      const std::string upper_tl_sha = make_bundle(
          upper_bundle, v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1",
          R"({"trigger_chambers_min":2,"fired_strips_min":2,"window_ticks":62,"deadtime_ticks":2})",
          true, 23U, "hot_immediate");
      std::ifstream uifs(upper_bundle, std::ios::binary);
      const std::string uraw((std::istreambuf_iterator<char>(uifs)),
                             std::istreambuf_iterator<char>());
      std::string upper_sha = ConditionsBridge::ComputeSha256Hex(uraw);
      for (char& ch : upper_sha) {
        ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
      }
      muon::v1::ApplyConditionsBundleRequest ureq;
      ureq.set_inline_zstd_bytes(uraw);
      ureq.set_expected_sha256(upper_sha);
      ureq.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
      ureq.set_issued_by("s3w9_upper_eng");
      const auto urep = isync2.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
          "instrument", "ApplyConditionsBundle", ureq, ropts);
      EXPECT_TRUE(urep.status.ok && urep.reply.accepted());
      EXPECT_TRUE(ResolveOnlineSha(idle_cond / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
                  upper_tl_sha);
    }

    // [P0-1] Async station_rpc path (`async_queue=true`):
    // 1) Returns SYNC2_QUEUED + sync2_job_id in action_summary.
    // 2) Transfers staged_bundle_path into sync2_inbox/ so IMMEDIATE caller unlink still applies!
    // 3) Records completion (both 200 success and 400 SHA256_MISMATCH) in InstrumentJournal (`sync2_job:<N>`).
    auto poll_sync2_journal = [&](std::uint64_t jid, Json& details_out) -> bool {
      const std::string target = "sync2_job:" + std::to_string(jid);
      return WaitUntil(
          [&]() {
            muon::v1::QueryJournalRequest jq;
            jq.set_limit(30U);
            const auto jrep = istation.call<muon::v1::QueryJournalRequest, muon::v1::QueryJournalResponse>(
                "instrument", "QueryJournal", jq, ropts);
            if (!jrep.status.ok) return false;
            for (const auto& e : jrep.reply.entries()) {
              if (e.target() == target) {
                details_out = Json::parse(e.details_json(), nullptr, false);
                return details_out.is_object();
              }
            }
            return false;
          },
          6000);
    };

    {
      const fs::path async_bundle = stage_dir / "async_unlink_u1.cond.db.zst";
      const std::string async_tl_sha = make_bundle(
          async_bundle, v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1",
          R"({"trigger_chambers_min":2,"fired_strips_min":2,"window_ticks":64,"deadtime_ticks":2})",
          true, 24U, "hot_immediate");
      std::ifstream aifs(async_bundle, std::ios::binary);
      const std::string araw((std::istreambuf_iterator<char>(aifs)),
                             std::istreambuf_iterator<char>());
      const std::string asha = ConditionsBridge::ComputeSha256Hex(araw);

      muon::v1::ApplyConditionsBundleRequest qreq;
      qreq.set_staged_bundle_path(async_bundle.string());
      qreq.set_expected_sha256(asha);
      qreq.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
      qreq.set_issued_by("s3w9_async_eng");
      const auto qrep =
          istation.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
              "instrument", "ApplyConditionsBundle", qreq, ropts);
      EXPECT_TRUE(qrep.status.ok && qrep.reply.accepted());
      EXPECT_TRUE(qrep.reply.state() == "SYNC2_QUEUED");
      EXPECT_TRUE(qrep.reply.error_code() == "SYNC2_QUEUED");
      const Json sum = Json::parse(qrep.reply.action_summary());
      const std::uint64_t jid = sum.value("sync2_job_id", std::uint64_t{0});
      EXPECT_TRUE(jid > 0U);
      // Immediately unlink caller-owned staged_bundle_path!
      fs::remove(async_bundle);
      EXPECT_TRUE(!fs::exists(async_bundle));

      Json det;
      EXPECT_TRUE(poll_sync2_journal(jid, det));
      EXPECT_TRUE(det.value("ok", false));
      EXPECT_TRUE(det.value("status_code", 0) == 200);
      EXPECT_TRUE(det.value("error_code", "") == "APPLIED_U1");
      EXPECT_TRUE(ResolveOnlineSha(idle_cond / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
                  async_tl_sha);

      // Async failure: wrong staged_bundle_path SHA-256 records 400 SHA256_MISMATCH in Journal!
      const fs::path bad_async = stage_dir / "async_bad_sha.cond.db.zst";
      fs::copy_file(idle_bundle, bad_async, fs::copy_options::overwrite_existing);
      muon::v1::ApplyConditionsBundleRequest breq;
      breq.set_staged_bundle_path(bad_async.string());
      breq.set_expected_sha256(std::string(64, 'a'));
      breq.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
      breq.set_issued_by("s3w9_async_bad");
      const auto brep =
          istation.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
              "instrument", "ApplyConditionsBundle", breq, ropts);
      EXPECT_TRUE(brep.status.ok && brep.reply.accepted());
      EXPECT_TRUE(brep.reply.state() == "SYNC2_QUEUED");
      const Json bsum = Json::parse(brep.reply.action_summary());
      const std::uint64_t bjid = bsum.value("sync2_job_id", std::uint64_t{0});
      EXPECT_TRUE(bjid > jid);
      fs::remove(bad_async);

      Json bdet;
      EXPECT_TRUE(poll_sync2_journal(bjid, bdet));
      EXPECT_TRUE(!bdet.value("ok", true));
      EXPECT_TRUE(bdet.value("status_code", 0) == 400);
      EXPECT_TRUE(bdet.value("error_code", "") == "SHA256_MISMATCH");
    }

    // Real muon-gatewayd HTTP E2E verifying auto-derived muon-station-sync2.control.ipc (suffix-less upload)
    // + 400 + 409 + 200 + conditions.db mutation!
    fs::path gw_exe;
#ifdef MUON_GATEWAYD_BIN_HINT
    if (MUON_GATEWAYD_BIN_HINT[0] != '\0' && fs::is_regular_file(MUON_GATEWAYD_BIN_HINT)) {
      gw_exe = MUON_GATEWAYD_BIN_HINT;
    }
#endif
#ifdef MUON_ACTIVE_BUILD_PRESET_DIR
    if (gw_exe.empty()) {
      const fs::path preset_gw = fs::path(MUON_WORKSPACE_ROOT) / "gateway/build" /
                                 MUON_ACTIVE_BUILD_PRESET_DIR / "muon-gatewayd";
      if (fs::is_regular_file(preset_gw)) {
        gw_exe = preset_gw;
      }
    }
#endif
    if (gw_exe.empty()) {
      const fs::path stage_gw = fs::path(MUON_WORKSPACE_ROOT) / "build/stage/dev/bin/muon-gatewayd";
      if (fs::is_regular_file(stage_gw)) {
        gw_exe = stage_gw;
      } else {
        gw_exe = fs::path(MUON_WORKSPACE_ROOT) / "gateway/build/dev/muon-gatewayd";
      }
    }
    if (!fs::is_regular_file(gw_exe)) {
      std::error_code wc_ec;
      const fs::path ws_parent =
          fs::weakly_canonical(fs::path(MUON_WORKSPACE_ROOT), wc_ec).parent_path();
      if (fs::is_regular_file(ws_parent / "sysroot/usr/bin/muon-gatewayd")) {
        gw_exe = ws_parent / "sysroot/usr/bin/muon-gatewayd";
      } else if (fs::is_regular_file(ws_parent / "test-build/gateway/muon-gatewayd")) {
        gw_exe = ws_parent / "test-build/gateway/muon-gatewayd";
      }
    }
    EXPECT_TRUE(fs::is_regular_file(gw_exe));
    if (fs::is_regular_file(gw_exe)) {
      std::uint16_t gw_port = 0U;
      {
        asio::io_context pctx;
        asio::ip::tcp::acceptor acc(pctx, asio::ip::tcp::endpoint(asio::ip::make_address("127.0.0.1"), 0));
        gw_port = acc.local_endpoint().port();
        acc.close();
      }
      const pid_t gw_pid = [&]() {
        const pid_t pid = ::fork();
        if (pid == 0) {
          const std::string port_s = std::to_string(gw_port);
          const std::string rpc_arg = "instrument=" + idle_host.rpc_endpoint();
          std::vector<char*> argv = {
              const_cast<char*>(gw_exe.c_str()),
              const_cast<char*>("--host"),
              const_cast<char*>("127.0.0.1"),
              const_cast<char*>("--port"),
              const_cast<char*>(port_s.c_str()),
              const_cast<char*>("--control"),
              const_cast<char*>(rpc_arg.c_str()),
              const_cast<char*>("--insecure-dev"),
              const_cast<char*>("--quiet"),
              nullptr,
          };
          ::execv(gw_exe.c_str(), argv.data());
          ::_exit(127);
        }
        return pid;
      }();
      EXPECT_TRUE(gw_pid > 0);
      RegisterChildPid(gw_pid);
      struct GwGuard {
        pid_t pid{-1};
        ~GwGuard() { KillProcessWait(pid); }
      } gw_guard{gw_pid};
      auto http_req = [&](const std::string& method,
                          const std::string& target,
                          const std::string& body,
                          int& status_out,
                          std::string& resp_body_out) -> bool {
        try {
          asio::io_context hctx;
          asio::ip::tcp::socket sock(hctx);
          sock.connect(asio::ip::tcp::endpoint(asio::ip::make_address("127.0.0.1"), gw_port));
          std::ostringstream reqs;
          reqs << method << " " << target << " HTTP/1.1\r\n"
               << "Host: 127.0.0.1:" << gw_port << "\r\n"
               << "Content-Type: application/octet-stream\r\n"
               << "Content-Length: " << body.size() << "\r\n"
               << "Connection: close\r\n\r\n"
               << body;
          const std::string raw_req = reqs.str();
          asio::write(sock, asio::buffer(raw_req));
          std::string raw_resp;
          std::array<char, 4096> buf{};
          asio::error_code aec;
          std::size_t hdr_end = std::string::npos;
          std::size_t content_len = std::string::npos;
          for (;;) {
            const std::size_t n = sock.read_some(asio::buffer(buf), aec);
            if (n > 0U) {
              raw_resp.append(buf.data(), n);
              if (hdr_end == std::string::npos) {
                hdr_end = raw_resp.find("\r\n\r\n");
                if (hdr_end != std::string::npos) {
                  std::string hdr_lower = raw_resp.substr(0U, hdr_end);
                  for (char& ch : hdr_lower) {
                    ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
                  }
                  const auto cl_pos = hdr_lower.find("content-length:");
                  if (cl_pos != std::string::npos) {
                    const auto eol = hdr_lower.find("\r\n", cl_pos);
                    const std::string v = hdr_lower.substr(
                        cl_pos + 15U, eol == std::string::npos ? std::string::npos
                                                               : eol - (cl_pos + 15U));
                    content_len = static_cast<std::size_t>(std::stoul(v));
                  }
                }
              }
              if (hdr_end != std::string::npos && content_len != std::string::npos &&
                  raw_resp.size() >= hdr_end + 4U + content_len) {
                break;
              }
            }
            if (aec) break;
          }
          if (hdr_end == std::string::npos) return false;
          const auto sp1 = raw_resp.find(' ');
          if (sp1 == std::string::npos) return false;
          status_out = std::stoi(raw_resp.substr(sp1 + 1U, 3U));
          if (content_len != std::string::npos && raw_resp.size() >= hdr_end + 4U + content_len) {
            resp_body_out = raw_resp.substr(hdr_end + 4U, content_len);
          } else {
            resp_body_out = raw_resp.substr(hdr_end + 4U);
          }
          return true;
        } catch (...) {
          return false;
        }
      };
      EXPECT_TRUE(WaitUntil(
          [&]() {
            int st = 0;
            std::string rb;
            return http_req("GET", "/api/v1/health", "", st, rb) && st == 200;
          },
          5000));

      const fs::path gw_bundle = base / "gw_http_u1.cond.db.zst";
      const std::string gw_tl_sha = make_bundle(
          gw_bundle, v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1",
          R"({"trigger_chambers_min":2,"fired_strips_min":2,"window_ticks":66,"deadtime_ticks":2})",
          true, 25U, "hot_immediate");
      std::ifstream gifs(gw_bundle, std::ios::binary);
      const std::string graw((std::istreambuf_iterator<char>(gifs)),
                             std::istreambuf_iterator<char>());
      const std::string gsha = ConditionsBridge::ComputeSha256Hex(graw);

      // 400 SHA256_MISMATCH via real HTTP POST /api/v1/conditions/bundle
      int http_st = 0;
      std::string http_body;
      EXPECT_TRUE(http_req(
          "POST",
          "/api/v1/conditions/bundle?upgrade_mode=CONDITIONS_UPGRADE_MODE_HOT_U1&expected_sha256=" +
              std::string(64, '0'),
          graw, http_st, http_body));
      EXPECT_TRUE(http_st == 400);

      // 409 WRONG_LIFECYCLE_STATE via real HTTP POST /api/v1/conditions/bundle (IDLE_ONLY while DAQ running)
      {
        std::lock_guard<std::mutex> lk(idle_world->mu);
        idle_world->daq_state = "running";
      }
      http_st = 0;
      http_body.clear();
      EXPECT_TRUE(http_req(
          "POST",
          "/api/v1/conditions/bundle?upgrade_mode=CONDITIONS_UPGRADE_MODE_IDLE_ONLY&expected_sha256=" +
              gsha,
          graw, http_st, http_body));
      EXPECT_TRUE(http_st == 409);
      {
        std::lock_guard<std::mutex> lk(idle_world->mu);
        idle_world->daq_state = "configured";
      }

      // 200 OK via real HTTP POST /api/v1/conditions/bundle -> updates conditions.db!
      http_st = 0;
      http_body.clear();
      EXPECT_TRUE(http_req(
          "POST",
          "/api/v1/conditions/bundle?upgrade_mode=CONDITIONS_UPGRADE_MODE_HOT_U1&expected_sha256=" +
              gsha,
          graw, http_st, http_body));
      EXPECT_TRUE(http_st == 200);
      EXPECT_TRUE(ResolveOnlineSha(idle_cond / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
                  gw_tl_sha);

      // [P1] Gateway HTTP POST /api/v1/conditions/bundle MUST reject schema-corrupt planar.alignment (400)!
      {
        const std::string pre_align_sha =
            ResolveOnlineSha(idle_cond / "conditions.db", v3::PlanarAlignment::kTypeId);
        std::ifstream bifs(bad_align_bundle, std::ios::binary);
        const std::string braw((std::istreambuf_iterator<char>(bifs)),
                               std::istreambuf_iterator<char>());
        const std::string bsha = ConditionsBridge::ComputeSha256Hex(braw);
        http_st = 0;
        http_body.clear();
        EXPECT_TRUE(http_req(
            "POST",
            "/api/v1/conditions/bundle?upgrade_mode=CONDITIONS_UPGRADE_MODE_HOT_U1&expected_sha256=" +
                bsha,
            braw, http_st, http_body));
        EXPECT_TRUE(http_st == 400);
        EXPECT_TRUE(ResolveOnlineSha(idle_cond / "conditions.db", v3::PlanarAlignment::kTypeId) ==
                    pre_align_sha);
      }

      std::cout << "  [PASS] Real muon_gatewayd HTTP POST /api/v1/conditions/bundle E2E verified 400 (SHA256 + schema) + 409 + 200 + conditions.db mutation\n";
    }

    // [P1-1] Round 13 RBAC, AuthorityKind, authority_holder_check, break_glass, and Journal audit
    // across BOTH `station` (`istation`) and `sync2` (`isync2`) endpoints!
    {
      const fs::path rbac_bundle = stage_dir / "rbac_p1_1.cond.db.zst";
      const std::string rbac_tl_sha = make_bundle(
          rbac_bundle, v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1",
          R"({"trigger_chambers_min":2,"fired_strips_min":2,"window_ticks":68,"deadtime_ticks":2})",
          true, 27U, "hot_immediate");
      const fs::path rbac_bundle_2 = stage_dir / "rbac_p1_1_2.cond.db.zst";
      const std::string rbac_tl_sha_2 = make_bundle(
          rbac_bundle_2, v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1",
          R"({"trigger_chambers_min":2,"fired_strips_min":2,"window_ticks":69,"deadtime_ticks":2})",
          true, 28U, "hot_immediate");
      const std::string pre_rbac_sha =
          ResolveOnlineSha(idle_cond / "conditions.db", v3::PlanarTriggerLogic::kTypeId);

      // 1) Insufficient roles ("operator", "monitor_ro", or gateway with empty role) MUST fail 403.
      for (const char* bad_role : {"operator", "monitor_ro", ""}) {
        muon::backbone::ControlCallOptions bopts = ropts;
        bopts.role = bad_role;
        if (std::string_view(bad_role).empty()) {
          bopts.auth_source = "gateway";
        }
        for (muon::backbone::ControlClient* cli : {&istation, &isync2}) {
          muon::v1::ApplyConditionsBundleRequest areq;
          areq.set_staged_bundle_path(rbac_bundle.string());
          areq.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
          areq.set_issued_by("bad_role_probe");
          const auto ar =
              cli->call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
                  "instrument", "ApplyConditionsBundle", areq, bopts);
          EXPECT_TRUE(!ar.status.ok && ar.status.status == 403);

          muon::v1::RollbackConditionsEpochRequest rreq;
          rreq.set_reason("bad_role_rb");
          rreq.set_issued_by("bad_role_probe");
          const auto rr =
              cli->call<muon::v1::RollbackConditionsEpochRequest, muon::v1::CommandResponse>(
                  "instrument", "RollbackConditionsEpoch", rreq, bopts);
          EXPECT_TRUE(!rr.status.ok && rr.status.status == 403);
        }
      }

      // 2) Spoofed break_glass (gateway + break_glass role, or local_break_glass + operator role) -> 403.
      {
        muon::backbone::ControlCallOptions spoof_gw = ropts;
        spoof_gw.auth_source = "gateway";
        spoof_gw.role = "break_glass";
        muon::v1::RollbackConditionsEpochRequest rreq;
        rreq.set_reason("spoof_gw_bg");
        rreq.set_issued_by("attacker");
        const auto rr1 =
            isync2.call<muon::v1::RollbackConditionsEpochRequest, muon::v1::CommandResponse>(
                "instrument", "RollbackConditionsEpoch", rreq, spoof_gw);
        EXPECT_TRUE(!rr1.status.ok && rr1.status.status == 403);

        muon::backbone::ControlCallOptions bad_bg_role = ropts;
        bad_bg_role.auth_source = "local_break_glass";
        bad_bg_role.role = "operator";
        const auto rr2 =
            istation.call<muon::v1::RollbackConditionsEpochRequest, muon::v1::CommandResponse>(
                "instrument", "RollbackConditionsEpoch", rreq, bad_bg_role);
        EXPECT_TRUE(!rr2.status.ok && rr2.status.status == 403);
      }

      EXPECT_TRUE(ResolveOnlineSha(idle_cond / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
                  pre_rbac_sha);

      // 3) Acquire exclusive OPERATOR authority lease -> missing/wrong lease_token MUST fail 403!
      muon::v1::RequestAuthorityRequest areq_auth;
      areq_auth.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
      areq_auth.set_principal("op_holder");
      areq_auth.set_reason("p1_1_auth_holder_test");
      areq_auth.set_ttl_seconds(180U);
      const auto auth_rep =
          istation.call<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
              "instrument", "RequestAuthority", areq_auth, ropts);
      EXPECT_TRUE(auth_rep.status.ok && auth_rep.reply.granted());
      const std::string op_tok = auth_rep.reply.authority_token();
      EXPECT_TRUE(!op_tok.empty());

      const std::uint64_t stops_before = [&]() {
        std::lock_guard<std::mutex> lk(idle_world->mu);
        return idle_world->daq_stop_calls;
      }();

      for (muon::backbone::ControlClient* cli : {&istation, &isync2}) {
        // Without lease_token (including CONTROLLED_QUIESCE_NOW!) -> 403 AUTHORITY_REQUIRED
        muon::v1::ApplyConditionsBundleRequest u2_no_tok;
        u2_no_tok.set_staged_bundle_path(rbac_bundle.string());
        u2_no_tok.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_CONTROLLED_QUIESCE_NOW);
        u2_no_tok.set_issued_by("eng_no_tok");
        const auto ar_no =
            cli->call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
                "instrument", "ApplyConditionsBundle", u2_no_tok, ropts);
        EXPECT_TRUE(!ar_no.status.ok && ar_no.status.status == 403);
        EXPECT_TRUE(ar_no.status.code == muon::v1::ERROR_CODE_AUTHORITY_REQUIRED);

        // Wrong lease_token -> 403 AUTHORITY_REQUIRED
        muon::v1::ApplyConditionsBundleRequest u1_bad_tok;
        u1_bad_tok.set_staged_bundle_path(rbac_bundle.string());
        u1_bad_tok.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
        u1_bad_tok.set_lease_token("wrong-token-123");
        u1_bad_tok.set_issued_by("eng_bad_tok");
        const auto ar_bad =
            cli->call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
                "instrument", "ApplyConditionsBundle", u1_bad_tok, ropts);
        EXPECT_TRUE(!ar_bad.status.ok && ar_bad.status.status == 403);
        EXPECT_TRUE(ar_bad.status.code == muon::v1::ERROR_CODE_AUTHORITY_REQUIRED);

        // Mismatched req.lease_token() vs rctx.lease_token -> 403 AUTHORITY_REQUIRED
        muon::backbone::ControlCallOptions mis_opts = ropts;
        mis_opts.lease_token = op_tok;
        const auto ar_mis =
            cli->call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
                "instrument", "ApplyConditionsBundle", u1_bad_tok, mis_opts);
        EXPECT_TRUE(!ar_mis.status.ok && ar_mis.status.status == 403);
        EXPECT_TRUE(ar_mis.status.code == muon::v1::ERROR_CODE_AUTHORITY_REQUIRED);

        // Rollback without lease_token -> 403 AUTHORITY_REQUIRED
        muon::v1::RollbackConditionsEpochRequest rb_no_tok;
        rb_no_tok.set_reason("rb_no_tok");
        rb_no_tok.set_issued_by("eng_no_tok");
        const auto rr_no =
            cli->call<muon::v1::RollbackConditionsEpochRequest, muon::v1::CommandResponse>(
                "instrument", "RollbackConditionsEpoch", rb_no_tok, ropts);
        EXPECT_TRUE(!rr_no.status.ok && rr_no.status.status == 403);
        EXPECT_TRUE(rr_no.status.code == muon::v1::ERROR_CODE_AUTHORITY_REQUIRED);
      }

      // Confirm zero bundle/DAQ mutation happened during 403 rejections!
      EXPECT_TRUE(ResolveOnlineSha(idle_cond / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
                  pre_rbac_sha);
      {
        std::lock_guard<std::mutex> lk(idle_world->mu);
        EXPECT_TRUE(idle_world->daq_stop_calls == stops_before);
      }

      // 4) With matching lease_token + engineer role -> Apply & Rollback SUCCEED + Journal audited!
      {
        muon::v1::ApplyConditionsBundleRequest ok_apply;
        ok_apply.set_staged_bundle_path(rbac_bundle.string());
        ok_apply.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
        ok_apply.set_lease_token(op_tok);
        ok_apply.set_issued_by("eng_holder");
        const auto ar_ok =
            isync2.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
                "instrument", "ApplyConditionsBundle", ok_apply, ropts);
        EXPECT_TRUE(ar_ok.status.ok && ar_ok.reply.accepted());
        EXPECT_TRUE(ResolveOnlineSha(idle_cond / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
                    rbac_tl_sha);

        muon::v1::RollbackConditionsEpochRequest ok_rb;
        ok_rb.set_reason("eng_with_tok_rb");
        ok_rb.set_lease_token(op_tok);
        ok_rb.set_issued_by("eng_holder");
        const auto rr_ok =
            isync2.call<muon::v1::RollbackConditionsEpochRequest, muon::v1::CommandResponse>(
                "instrument", "RollbackConditionsEpoch", ok_rb, ropts);
        EXPECT_TRUE(rr_ok.status.ok && rr_ok.reply.accepted());
        EXPECT_TRUE(ResolveOnlineSha(idle_cond / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
                    pre_rbac_sha);
      }

      // 5) muonctl conditions apply/rollback --token <op_tok> works while OPERATOR lease is held!
      const std::string muonctl_bin_r13 = MUON_CTL_BIN_HINT;
      if (!muonctl_bin_r13.empty() && ::access(muonctl_bin_r13.c_str(), X_OK) == 0) {
        auto run_idle_ctl = [&](const std::vector<std::string>& extra) -> int {
          const pid_t pid = ::fork();
          if (pid == 0) {
            std::vector<std::string> args = {muonctl_bin_r13, "--station-rpc",
                                             idle_host.rpc_endpoint(), "--timeout-ms", "20000",
                                             "--json"};
            args.insert(args.end(), extra.begin(), extra.end());
            std::vector<char*> argv;
            for (auto& s : args) argv.push_back(s.data());
            argv.push_back(nullptr);
            ::execv(muonctl_bin_r13.c_str(), argv.data());
            ::_exit(127);
          }
          int st = 0;
          ::waitpid(pid, &st, 0);
          return WIFEXITED(st) ? WEXITSTATUS(st) : -1;
        };
        EXPECT_TRUE(run_idle_ctl({"conditions", "--rpc", idle_host.sync2_rpc_endpoint(), "apply",
                                  rbac_bundle_2.string(), "--mode", "hot_immediate", "--token",
                                  op_tok}) == 0);
        EXPECT_TRUE(ResolveOnlineSha(idle_cond / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
                    rbac_tl_sha_2);
        EXPECT_TRUE(run_idle_ctl({"conditions", "--rpc", idle_host.sync2_rpc_endpoint(),
                                  "rollback", "--reason", "muonctl_tok_rb", "--token",
                                  op_tok}) == 0);
        EXPECT_TRUE(ResolveOnlineSha(idle_cond / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
                    pre_rbac_sha);
      }

      // 6) Genuine local ipc:// local_break_glass RollbackConditionsEpoch SUCCEEDS without lease_token
      //    while OPERATOR lease is held AND logs JOURNAL_ENTRY_KIND_BREAK_GLASS!
      {
        const fs::path rbac_bundle_3 = stage_dir / "rbac_p1_1_3.cond.db.zst";
        (void)make_bundle(
            rbac_bundle_3, v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1",
            R"({"trigger_chambers_min":2,"fired_strips_min":2,"window_ticks":70,"deadtime_ticks":2})",
            true, 29U, "hot_immediate");
        muon::v1::ApplyConditionsBundleRequest ok_apply2;
        ok_apply2.set_staged_bundle_path(rbac_bundle_3.string());
        ok_apply2.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
        ok_apply2.set_lease_token(op_tok);
        ok_apply2.set_issued_by("eng_holder");
        const auto ar_ok2 =
            isync2.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
                "instrument", "ApplyConditionsBundle", ok_apply2, ropts);
        EXPECT_TRUE(ar_ok2.status.ok && ar_ok2.reply.accepted());

        muon::backbone::ControlCallOptions bg_opts = ropts;
        bg_opts.auth_source = "local_break_glass";
        bg_opts.role = "break_glass";
        muon::v1::RollbackConditionsEpochRequest bg_rb;
        bg_rb.set_reason("local_bg_emergency_rb");
        bg_rb.set_issued_by("local_bg_eng");
        const auto rr_bg =
            istation.call<muon::v1::RollbackConditionsEpochRequest, muon::v1::CommandResponse>(
                "instrument", "RollbackConditionsEpoch", bg_rb, bg_opts);
        EXPECT_TRUE(rr_bg.status.ok && rr_bg.reply.accepted());
        EXPECT_TRUE(ResolveOnlineSha(idle_cond / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
                    pre_rbac_sha);

        muon::v1::QueryJournalRequest jq;
        jq.set_limit(40U);
        const auto jrep = istation.call<muon::v1::QueryJournalRequest, muon::v1::QueryJournalResponse>(
            "instrument", "QueryJournal", jq, ropts);
        EXPECT_TRUE(jrep.status.ok);
        bool saw_apply_cfg = false;
        bool saw_rb_bg = false;
        for (const auto& e : jrep.reply.entries()) {
          if (e.verb() == "apply_conditions_bundle" &&
              e.kind() == muon::v1::JOURNAL_ENTRY_KIND_CONFIG_CHANGE && e.accepted()) {
            saw_apply_cfg = true;
          }
          if (e.verb() == "rollback_conditions_epoch" &&
              e.kind() == muon::v1::JOURNAL_ENTRY_KIND_BREAK_GLASS && e.accepted()) {
            saw_rb_bg = true;
          }
        }
        EXPECT_TRUE(saw_apply_cfg);
        EXPECT_TRUE(saw_rb_bg);
      }

      // Release OPERATOR lease, acquire BREAK_GLASS authority, verify ApplyConditionsBundle is rejected
      // (ApplyConditionsBundle proto excludes AUTHORITY_KIND_BREAK_GLASS).
      {
        muon::v1::ReleaseAuthorityRequest rel;
        rel.set_authority_token(op_tok);
        rel.set_reason("p1_1_done");
        const auto rrep =
            istation.call<muon::v1::ReleaseAuthorityRequest, muon::v1::ReleaseAuthorityResponse>(
                "instrument", "ReleaseAuthority", rel, ropts);
        EXPECT_TRUE(rrep.status.ok && rrep.reply.released());

        muon::backbone::ControlCallOptions bg_opts = ropts;
        bg_opts.auth_source = "local_break_glass";
        bg_opts.role = "break_glass";
        muon::v1::RequestAuthorityRequest bg_req;
        bg_req.set_kind(muon::v1::AUTHORITY_KIND_BREAK_GLASS);
        bg_req.set_principal("bg_test");
        bg_req.set_reason("bg_apply_forbidden_check");
        const auto bg_auth =
            istation.call<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
                "instrument", "RequestAuthority", bg_req, bg_opts);
        EXPECT_TRUE(bg_auth.status.ok && bg_auth.reply.granted());

        muon::v1::ApplyConditionsBundleRequest forbidden_apply;
        forbidden_apply.set_staged_bundle_path(rbac_bundle.string());
        forbidden_apply.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
        forbidden_apply.set_lease_token(bg_auth.reply.authority_token());
        forbidden_apply.set_issued_by("bg_test");
        const auto ar_bg =
            isync2.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
                "instrument", "ApplyConditionsBundle", forbidden_apply, bg_opts);
        EXPECT_TRUE(!ar_bg.status.ok && ar_bg.status.status == 403);
      }
      std::cout << "  [PASS] [P1-1] ApplyConditionsBundle + RollbackConditionsEpoch RBAC, authority_holder_check, break_glass & audit verified\n";
    }

    istation.stop();
    isync2.stop();
    ictx.shutdown();
    idle_host.Stop();
    std::cout << "  [PASS] Sync-2 IDLE_ONLY, uppercase expected_sha256, async SYNC2_QUEUED ownership + Journal verified\n";
  }

  fs::remove_all(base);
}

// Cross-module P0 regression test: real BackboneDaqServiceClient + real muon_daqd (MockFx3BoardAdapter)
// under BOTH field_relative and lab_absolute conventions, plus real InstrumentCoordinator 0x04 canary!
pid_t SpawnProcessArgs(const std::vector<std::string>& args) {
  const pid_t pid = ::fork();
  if (pid == 0) {
    std::vector<char*> argv;
    argv.reserve(args.size() + 1U);
    for (const auto& s : args) argv.push_back(const_cast<char*>(s.c_str()));
    argv.push_back(nullptr);
    ::execv(args[0].c_str(), argv.data());
    ::_exit(127);
  }
  return pid;
}

void KillProcessWait(pid_t pid) {
  if (pid <= 0) return;
  UnregisterChildPid(pid);
  ::kill(pid, SIGTERM);
  int st = 0;
  for (int i = 0; i < 40; ++i) {
    if (::waitpid(pid, &st, WNOHANG) == pid) return;
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  ::kill(pid, SIGKILL);
  (void)::waitpid(pid, &st, 0);
}

struct ScopedChildProc {
  pid_t pid{-1};
  explicit ScopedChildProc(pid_t p = -1) : pid(p) { RegisterChildPid(pid); }
  ScopedChildProc(const ScopedChildProc&) = delete;
  ScopedChildProc& operator=(const ScopedChildProc&) = delete;
  ~ScopedChildProc() { KillProcessWait(pid); }
};

std::string FindFirstMcapUnder(const fs::path& root) {
  std::error_code ec;
  if (!fs::exists(root, ec)) return {};
  for (const auto& ent : fs::recursive_directory_iterator(root, ec)) {
    if (ent.is_regular_file() && ent.path().extension() == ".mcap") {
      return ent.path().string();
    }
  }
  return {};
}

Json ReadMcapThresholdAttachment(const std::string& mcap_path) {
  mcap::McapReader reader;
  const auto st = reader.open(mcap_path);
  EXPECT_TRUE(st.ok());
  const auto summary_st = reader.readSummary(mcap::ReadSummaryMethod::AllowFallbackScan);
  EXPECT_TRUE(summary_st.ok());
  EXPECT_TRUE(reader.dataSource() != nullptr);
  Json parsed;
  const auto range = reader.attachmentIndexes().equal_range("muon.trigger_threshold_config");
  for (auto it = range.first; it != range.second; ++it) {
    mcap::Record rec;
    mcap::Attachment att;
    if (mcap::McapReader::ReadRecord(*reader.dataSource(), it->second.offset, &rec).ok() &&
        mcap::McapReader::ParseAttachment(rec, &att).ok()) {
      const std::string txt(reinterpret_cast<const char*>(att.data), att.dataSize);
      parsed = Json::parse(txt);
      break;
    }
  }
  reader.close();
  EXPECT_TRUE(parsed.is_object());
  return parsed;
}

void VerifyWireValuesMatchEcsv(const Json& att_doc,
                               muon::wire::fx3::ThresholdConvention conv,
                               double mean_adc,
                               double delta_adc,
                               std::size_t masked_adm,
                               std::size_t masked_chip,
                               std::size_t masked_ch) {
  const std::string expect_conv =
      (conv == muon::wire::fx3::ThresholdConvention::kFieldRelative) ? "field_relative"
                                                                     : "lab_absolute";
  EXPECT_TRUE(att_doc.value("firmware_convention", "") == expect_conv);
  EXPECT_TRUE(att_doc.contains("th_data") && att_doc["th_data"].is_array());

  std::uint32_t expected_unmasked = 0U;
  EXPECT_TRUE(muon::wire::fx3::ComputeThresholdWireValue(
      mean_adc, delta_adc, 1.0, conv, expected_unmasked));
  const std::uint32_t expected_masked =
      (conv == muon::wire::fx3::ThresholdConvention::kFieldRelative)
          ? muon::wire::fx3::kFieldRelativeChannelMask
          : muon::wire::fx3::kLabAbsoluteChannelMask;

  bool verified_unmasked = false;
  bool verified_masked = false;
  for (const auto& block : att_doc["th_data"]) {
    const std::size_t adm = block.value("adm", std::size_t{999});
    const std::size_t chip = block.value("chip", std::size_t{999});
    const auto& wvals = block["wire_values"];
    EXPECT_TRUE(wvals.is_array() && wvals.size() == 128U);
    if (adm == masked_adm && chip == masked_chip) {
      EXPECT_TRUE(wvals[masked_ch].get<std::uint32_t>() == expected_masked);
      verified_masked = true;
      const std::size_t check_ch = (masked_ch == 0U) ? 1U : 0U;
      EXPECT_TRUE(wvals[check_ch].get<std::uint32_t>() == expected_unmasked);
      verified_unmasked = true;
    } else if (adm == 0U && chip == 0U) {
      EXPECT_TRUE(wvals[0].get<std::uint32_t>() == expected_unmasked);
      verified_unmasked = true;
    }
  }
  EXPECT_TRUE(verified_unmasked && verified_masked);
}

void RunCrossModuleRealDaqWireThresholdTests() {
  const std::string ws = MUON_WORKSPACE_ROOT;
  std::string daqd_bin;
#ifdef MUON_DAQD_BIN_HINT
  daqd_bin = MUON_DAQD_BIN_HINT;
#endif
  if (daqd_bin.empty() || ::access(daqd_bin.c_str(), X_OK) != 0) {
#ifdef MUON_ACTIVE_BUILD_PRESET_DIR
    const std::string p = ws + "/daq/build/" + MUON_ACTIVE_BUILD_PRESET_DIR + "/muon-daqd";
    if (::access(p.c_str(), X_OK) == 0) daqd_bin = p;
#endif
  }
  if (daqd_bin.empty() || ::access(daqd_bin.c_str(), X_OK) != 0) {
    const std::string stage_p = ws + "/build/stage/dev/bin/muon-daqd";
    daqd_bin = (::access(stage_p.c_str(), X_OK) == 0) ? stage_p : (ws + "/daq/build/dev/muon-daqd");
  }
  if (::access(daqd_bin.c_str(), X_OK) != 0) {
    std::error_code wc_ec;
    const std::string sysroot_daqd =
        (fs::weakly_canonical(fs::path(ws), wc_ec).parent_path() / "sysroot/usr/bin/muon-daqd")
            .string();
    if (::access(sysroot_daqd.c_str(), X_OK) == 0) {
      daqd_bin = sysroot_daqd;
    }
  }
  std::string calib_bin;
#ifdef MUON_CALIB_BIN_HINT
  calib_bin = MUON_CALIB_BIN_HINT;
#endif
  if (calib_bin.empty() || ::access(calib_bin.c_str(), X_OK) != 0) {
#ifdef MUON_ACTIVE_BUILD_PRESET_DIR
    const std::string p = ws + "/core/build/" + MUON_ACTIVE_BUILD_PRESET_DIR + "/cli/muon-pipe";
    if (::access(p.c_str(), X_OK) == 0) calib_bin = p;
#endif
  }
  if (calib_bin.empty() || ::access(calib_bin.c_str(), X_OK) != 0) {
    calib_bin = ws + "/core/build/dev/cli/muon-pipe";
  }
  if (::access(calib_bin.c_str(), X_OK) != 0) {
    std::error_code wc_ec;
    const std::string sysroot_calib =
        (fs::weakly_canonical(fs::path(ws), wc_ec).parent_path() / "sysroot/usr/bin/muon-pipe")
            .string();
    if (::access(sysroot_calib.c_str(), X_OK) == 0) {
      calib_bin = sysroot_calib;
    }
  }
  std::string pipe_bin;
#ifdef MUON_ONLINE_PIPE_BIN_HINT
  pipe_bin = MUON_ONLINE_PIPE_BIN_HINT;
#endif
  const fs::path fixture_dat = fs::path(ws) / "daq/tests/fixtures/f1_baseline_t0.dat";
  EXPECT_TRUE(::access(daqd_bin.c_str(), X_OK) == 0);
  EXPECT_TRUE(fs::is_regular_file(fixture_dat));

  const fs::path base =
      fs::path("/tmp") / ("muon_p0_daq_wire_" + std::to_string(static_cast<long>(::getpid())));
  std::error_code ec;
  fs::remove_all(base, ec);
  fs::create_directories(base, ec);

  // Build a canonical v3 .cond.ecsv (`PlanarTriggerThreshold`) and a forbidden 4-col wire CSV.
  constexpr double kMeanAdc = 16384.0;
  constexpr double kDeltaAdc = 128.0;
  const fs::path th_ecsv = base / "canonical_th.cond.ecsv";
  {
    std::ostringstream oss;
    oss << "# %ECSV 1.0\n# ---\n# {\n"
        << "#   \"datatype\": [\n"
        << "#     {\"datatype\": \"uint8\", \"name\": \"adm\"},\n"
        << "#     {\"datatype\": \"uint8\", \"name\": \"chip\"},\n"
        << "#     {\"datatype\": \"uint8\", \"name\": \"ch\"},\n"
        << "#     {\"datatype\": \"float64\", \"name\": \"pedestal_mean_adc\"},\n"
        << "#     {\"datatype\": \"float64\", \"name\": \"threshold_delta_adc\"},\n"
        << "#     {\"datatype\": \"bool\", \"name\": \"masked\"},\n"
        << "#     {\"datatype\": \"string\", \"name\": \"mask_reason\"}\n"
        << "#   ],\n"
        << "#   \"meta\": {\n"
        << "#     \"condition_type\": \"planar.trigger_threshold\",\n"
        << "#     \"format\": \"muon.condition.v1\",\n"
        << "#     \"meta\": {\"author\": \"p0_test\", \"created_utc\": \"2026-12-22T00:00:00Z\", "
        << "\"detector_model\": \"shentie\", \"pedigree\": \"CALIBRATED\"},\n"
        << "#     \"params\": {}, \"schema_id\": \"planar.trigger_threshold.v1\"\n"
        << "#   }\n# }\n"
        << "adm,chip,ch,pedestal_mean_adc,threshold_delta_adc,masked,mask_reason\n";
    for (int adm = 0; adm < 3; ++adm) {
      for (int chip = 0; chip < 6; ++chip) {
        for (int ch = 0; ch < 128; ++ch) {
          const bool masked = (adm == 0 && chip == 0 && ch == 2);
          oss << adm << "," << chip << "," << ch << "," << kMeanAdc << "," << kDeltaAdc << ","
              << (masked ? "true" : "false") << "," << (masked ? "hot_test" : "") << "\n";
        }
      }
    }
    std::ofstream ofs(th_ecsv, std::ios::trunc);
    ofs << oss.str();
  }
  const fs::path wire4_csv = base / "bad_4col_wire.csv";
  {
    std::ofstream ofs(wire4_csv, std::ios::trunc);
    ofs << "adm,chip,ch,wire_threshold\n0,0,0,16500\n";
  }

  for (const auto conv : {muon::wire::fx3::ThresholdConvention::kFieldRelative,
                          muon::wire::fx3::ThresholdConvention::kLabAbsolute}) {
    const std::string conv_flag =
        (conv == muon::wire::fx3::ThresholdConvention::kFieldRelative) ? "field_relative"
                                                                       : "lab_absolute";
    const fs::path ddir = base / ("daq_" + conv_flag);
    const fs::path out_dir = ddir / "runs";
    fs::create_directories(out_dir, ec);
    const std::string rpc_ep = "ipc://" + ddir.string() + "/daq_rpc.ipc";
    const std::string state_ep = "ipc://" + ddir.string() + "/daq_state.ipc";
    const std::string slab_ep = "ipc://" + ddir.string() + "/daq_slab.ipc";

    ScopedChildProc daqd_guard{SpawnProcessArgs({
        daqd_bin,
        "--mode=mock",
        "--mock-fixture=" + fixture_dat.string(),
        "--threshold-convention=" + conv_flag,
        "--control-endpoint=" + rpc_ep,
        "--state-endpoint=" + state_ep,
        "--data-endpoint=" + slab_ep,
        "--pattern=pubsub",
        "--output-dir=" + out_dir.string(),
        "--no-require-lease",
        "--quiet",
    })};
    EXPECT_TRUE(daqd_guard.pid > 0);

    muon::backbone::BackboneContext bb_ctx(1);
    auto daq = MakeBackboneDaqServiceClient(bb_ctx, rpc_ep, 4000, state_ep);
    EXPECT_TRUE(WaitUntil([&]() { return daq->GetStatus().ok; }, 8000));
    if (daq->GetStatus().state == "disconnected") {
      EXPECT_TRUE(daq->Connect("").ok);
      EXPECT_TRUE(WaitUntil([&]() { return daq->GetStatus().state == "connected"; }, 4000));
    }

    // (a) 4-col wire CSV MUST be rejected by BackboneDaqServiceClient::Configure AND SetThresholds!
    {
      DaqConfigureParams bad_p{};
      bad_p.work_mode = "cosmic";
      bad_p.run_type = "cosmic";
      bad_p.fired_strips = 2U;
      bad_p.trigger_layers = 3U;
      bad_p.threshold_file = wire4_csv.string();
      const auto bad_r = daq->Configure(bad_p, "");
      EXPECT_TRUE(!bad_r.ok);

      muon::v1::DomainCommandRequest dreq;
      dreq.mutable_daq_set_thresholds()->set_thresholds_file(wire4_csv.string());
      const auto bad_st = daq->ExecuteDomainCommand(dreq, "");
      EXPECT_TRUE(!bad_st.ok);

      // [F-03] ExecuteDomainCommand(kDaqConfigure) MUST ALSO reject 4-col wire CSV!
      muon::v1::DomainCommandRequest creq_bad;
      auto* dcfg_bad = creq_bad.mutable_daq_configure();
      dcfg_bad->set_run_type("cosmic");
      dcfg_bad->set_fired_strips(2U);
      dcfg_bad->set_trigger_layers(3U);
      dcfg_bad->set_thresholds_file(wire4_csv.string());
      const auto bad_cfg_cmd = daq->ExecuteDomainCommand(creq_bad, "");
      EXPECT_TRUE(!bad_cfg_cmd.ok);
    }

    // (b) Empty threshold_file WITH threshold_epoch_id > 0 MUST NOT attach 0-channel TriggerThresholdConfig!
    {
      DaqConfigureParams empty_p{};
      empty_p.work_mode = "cosmic";
      empty_p.run_type = "cosmic";
      empty_p.fired_strips = 2U;
      empty_p.trigger_layers = 3U;
      empty_p.threshold_epoch_id = 7U;
      empty_p.trigger_threshold_config_sha256 = std::string(64, 'a');
      const auto ok_empty = daq->Configure(empty_p, "");
      EXPECT_TRUE(ok_empty.ok);

      // [F-03] ExecuteDomainCommand(kDaqConfigure) MUST normalize canonical .cond.ecsv cleanly!
      muon::v1::DomainCommandRequest creq_good;
      auto* dcfg_good = creq_good.mutable_daq_configure();
      dcfg_good->set_run_type("cosmic");
      dcfg_good->set_fired_strips(2U);
      dcfg_good->set_trigger_layers(3U);
      dcfg_good->set_thresholds_file(th_ecsv.string());
      const auto good_cfg_cmd = daq->ExecuteDomainCommand(creq_good, "");
      EXPECT_TRUE(good_cfg_cmd.ok);
    }

    // (c) Canonical .cond.ecsv via Configure AND SetThresholds produces 0 wire diff vs ComputeThresholdWireValue!
    {
      DaqConfigureParams good_p{};
      good_p.work_mode = "cosmic";
      good_p.run_type = "cosmic";
      good_p.fired_strips = 2U;
      good_p.trigger_layers = 3U;
      good_p.threshold_file = th_ecsv.string();
      good_p.threshold_epoch_id = 8U;
      EXPECT_TRUE(daq->Configure(good_p, "").ok);

      muon::v1::DomainCommandRequest dreq;
      dreq.mutable_daq_set_thresholds()->set_thresholds_file(th_ecsv.string());
      EXPECT_TRUE(daq->ExecuteDomainCommand(dreq, "").ok);

      EXPECT_TRUE(daq->Start("").ok);
      std::this_thread::sleep_for(std::chrono::milliseconds(300));
      EXPECT_TRUE(daq->Stop("").ok);
      EXPECT_TRUE(WaitUntil([&]() { return !FindFirstMcapUnder(out_dir).empty(); }, 5000));
      const std::string mcap_path = FindFirstMcapUnder(out_dir);
      EXPECT_TRUE(!mcap_path.empty());
      const Json att = ReadMcapThresholdAttachment(mcap_path);
      VerifyWireValuesMatchEcsv(att, conv, kMeanAdc, kDeltaAdc, 0U, 0U, 2U);
    }

    daq.reset();
    bb_ctx.shutdown();
    KillProcessWait(daqd_guard.pid);
    daqd_guard.pid = -1;
    std::cout << "  [PASS] Cross-module BackboneDaqServiceClient <-> muon_daqd (" << conv_flag
              << ") verified 0 wire diff & empty-channel/4-col guards\n";
  }

  // Real InstrumentCoordinator 0x04 canary against real muon_daqd + real muon-pipe (when present)!
  if (::access(calib_bin.c_str(), X_OK) == 0 && !pipe_bin.empty() &&
      ::access(pipe_bin.c_str(), X_OK) == 0) {
    const fs::path pipe_cfg = fs::path(ws) / "core/configs/topologies/T1_standard_muon.toml";
    const fs::path ch_dir = fs::path(ws) / "legacy/config/shentie";
    const fs::path cdir = base / "coord_real_daq";
    const fs::path daq_out = cdir / "daq_runs";
    const fs::path cond_dir = cdir / "cond";
    const fs::path work_dir = cdir / "work";
    fs::create_directories(daq_out, ec);
    fs::create_directories(cond_dir, ec);
    fs::create_directories(work_dir, ec);

    const std::string rpc_ep = "ipc://" + cdir.string() + "/daq_rpc.ipc";
    const std::string state_ep = "ipc://" + cdir.string() + "/daq_state.ipc";
    const std::string slab_ep = "ipc://" + cdir.string() + "/daq_slab.ipc";
    const std::string pipe_rpc = "ipc://" + cdir.string() + "/pipe_rpc.ipc";
    const std::string pipe_state = "ipc://" + cdir.string() + "/pipe_state.ipc";

    ScopedChildProc daqd_guard{SpawnProcessArgs({
        daqd_bin,
        "--mode=mock",
        "--mock-fixture=" + fixture_dat.string(),
        "--threshold-convention=field_relative",
        "--control-endpoint=" + rpc_ep,
        "--state-endpoint=" + state_ep,
        "--data-endpoint=" + slab_ep,
        "--pattern=pubsub",
        "--output-dir=" + daq_out.string(),
        "--quiet",
    })};
    ScopedChildProc pipe_guard{SpawnProcessArgs({
        pipe_bin,
        "--config=" + pipe_cfg.string(),
        "--detector=shentie",
        "--data-endpoint=" + slab_ep,
        "--pattern=pubsub",
        "--control-endpoint=" + pipe_rpc,
        "--state-endpoint=" + pipe_state,
        "--telemetry-period-ms=100",
        "--quiet",
    })};

    muon::backbone::BackboneContext bb_ctx(1);
    auto dprobe = MakeBackboneDaqServiceClient(bb_ctx, rpc_ep, 3000, state_ep);
    auto pprobe = MakeBackboneDqmServiceClient(bb_ctx, pipe_rpc, 2000, pipe_state);
    EXPECT_TRUE(
        WaitUntil([&]() { return dprobe->GetStatus().ok && pprobe->GetStatus().ok; }, 10000));
    dprobe.reset();
    pprobe.reset();

    CampaignConfig cfg = MakeDefaultLab3SigmaConfig();
    cfg.baseline_schedule.duration_seconds = 3U;
    cfg.baseline_schedule.interval_seconds = 3600U;
    cfg.rate_bands.canary_duration_seconds = 5U;
    cfg.rate_bands.abs_min_hz = 0.0;
    cfg.rate_bands.abs_max_hz = 50000.0;
    cfg.rate_bands.runaway_hz = 100000.0;
    cfg.health_budgets.plane_max_masked_frac = 1.0;

    StationCoreHostOptions opts{};
    opts.campaign_id = "camp-p0-cross-module";
    opts.work_dir = work_dir.string();
    opts.daq_output_dir = daq_out.string();
    opts.channel_map_path = ch_dir.string();
    opts.conditions_db_dir = cond_dir.string();
    opts.contracts_dir = (fs::path(ws) / "core/contracts").string();
    opts.poll_interval_ms = 100U;
    opts.baseline_poll_step_ms = 100U;
    opts.canary_poll_step_ms = 100U;
    opts.topology.safety.poll_interval_ms = 100U;

    StationCoreHost coord(
        opts, cfg,
        MakeBackboneDaqServiceClient(bb_ctx, rpc_ep, 5000, state_ep),
        MakeBackboneDqmServiceClient(bb_ctx, pipe_rpc, 3000, pipe_state),
        MakeSubprocessCalibrationRunner(calib_bin), nullptr);

    EXPECT_TRUE(coord.RequestStartCampaign().ok);
    EXPECT_TRUE(WaitUntil(
        [&]() {
          const auto st = coord.SnapshotStatus();
          return st.lifecycle == CampaignLifecycleState::kRunningPhysics &&
                 st.threshold_epoch_id >= 1U && st.canaries_passed >= 1U;
        },
        25000));
    const auto final_st = coord.SnapshotStatus();
    EXPECT_TRUE(final_st.lkg_threshold_file.find(".cond.ecsv") != std::string::npos);
    EXPECT_TRUE(final_st.lkg_threshold_file.find("daq_thresholds.csv") == std::string::npos);
    EXPECT_TRUE(final_st.active_threshold_file.find(".cond.ecsv") != std::string::npos);

    // Parse the committed LKG .cond.ecsv and compare against sealed cosmic MCAP wire values!
    v3::RegisterBuiltinConditionTypes();
    v3::ConditionDocument lkg_doc;
    std::string lerr;
    EXPECT_TRUE(v3::ParseCondEcsvFile(final_st.lkg_threshold_file, lkg_doc, lerr));
    const auto codec = v3::ConditionTypeRegistry::Instance().FindCodec(
        v3::PlanarTriggerThreshold::kTypeId);
    EXPECT_TRUE(codec != nullptr);
    v3::CompiledPayloadPtr compiled;
    EXPECT_TRUE(codec->Compile(lkg_doc, compiled, lerr) && compiled);
    const auto th = std::static_pointer_cast<const v3::PlanarTriggerThreshold>(compiled);
    std::map<std::tuple<int, int, int>, std::uint32_t> expected_wires;
    for (const auto& e : th->entries) {
      std::uint32_t wv = 0U;
      if (e.masked) {
        wv = muon::wire::fx3::kFieldRelativeChannelMask;
      } else {
        EXPECT_TRUE(muon::wire::fx3::ComputeThresholdWireValue(
            e.pedestal_mean_adc, e.threshold_delta_adc, 1.0,
            muon::wire::fx3::ThresholdConvention::kFieldRelative, wv));
      }
      expected_wires[{e.adm, e.chip, e.ch}] = wv;
    }

    (void)coord.RequestStopCampaign();
    EXPECT_TRUE(WaitUntil([&]() { return !FindFirstMcapUnder(daq_out).empty(); }, 5000));
    // Verify EVERY channel on the newest sealed MCAP matches expected_wires with 0 diff!
    std::vector<fs::path> mcaps;
    for (const auto& ent : fs::recursive_directory_iterator(daq_out, ec)) {
      if (ent.is_regular_file() && ent.path().extension() == ".mcap") {
        mcaps.push_back(ent.path());
      }
    }
    EXPECT_TRUE(!mcaps.empty());
    std::sort(mcaps.begin(), mcaps.end(), [](const fs::path& a, const fs::path& b) {
      return fs::last_write_time(a) < fs::last_write_time(b);
    });
    const Json att = ReadMcapThresholdAttachment(mcaps.back().string());
    EXPECT_TRUE(att.value("firmware_convention", "") == "field_relative");
    std::size_t compared = 0U;
    for (const auto& block : att["th_data"]) {
      const int adm = block.value("adm", -1);
      const int chip = block.value("chip", -1);
      const auto& wvals = block["wire_values"];
      for (int ch = 0; ch < 128; ++ch) {
        const auto it = expected_wires.find({adm, chip, ch});
        if (it != expected_wires.end()) {
          EXPECT_TRUE(wvals[static_cast<std::size_t>(ch)].get<std::uint32_t>() == it->second);
          ++compared;
        }
      }
    }
    EXPECT_TRUE(compared > 0U);

    coord.Shutdown();
    bb_ctx.shutdown();
    KillProcessWait(pipe_guard.pid);
    pipe_guard.pid = -1;
    KillProcessWait(daqd_guard.pid);
    daqd_guard.pid = -1;
    std::cout << "  [PASS] Cross-module InstrumentCoordinator 0x04 canary + real muon_daqd + muon-pipe verified 0 wire diff ("
              << compared << " channels)\n";
  }

  fs::remove_all(base, ec);
}

void RunSecS3Round3HardwareLifecycleTests() {
  const std::string ws = MUON_WORKSPACE_ROOT;
  std::string daqd_bin;
#ifdef MUON_DAQD_BIN_HINT
  daqd_bin = MUON_DAQD_BIN_HINT;
#endif
  if (daqd_bin.empty() || ::access(daqd_bin.c_str(), X_OK) != 0) {
#ifdef MUON_ACTIVE_BUILD_PRESET_DIR
    const std::string p = ws + "/daq/build/" + MUON_ACTIVE_BUILD_PRESET_DIR + "/muon-daqd";
    if (::access(p.c_str(), X_OK) == 0) daqd_bin = p;
#endif
  }
  if (daqd_bin.empty() || ::access(daqd_bin.c_str(), X_OK) != 0) {
    const std::string stage_p = ws + "/build/stage/dev/bin/muon-daqd";
    daqd_bin = (::access(stage_p.c_str(), X_OK) == 0) ? stage_p : (ws + "/daq/build/dev/muon-daqd");
  }
  if (::access(daqd_bin.c_str(), X_OK) != 0) {
    std::error_code wc_ec;
    const std::string sysroot_daqd =
        (fs::weakly_canonical(fs::path(ws), wc_ec).parent_path() / "sysroot/usr/bin/muon-daqd")
            .string();
    if (::access(sysroot_daqd.c_str(), X_OK) == 0) {
      daqd_bin = sysroot_daqd;
    }
  }
  const fs::path fixture_dat = fs::path(ws) / "daq/tests/fixtures/f2_cosmic_t0.dat";
  EXPECT_TRUE(::access(daqd_bin.c_str(), X_OK) == 0);
  EXPECT_TRUE(fs::is_regular_file(fixture_dat));

  v3::RegisterBuiltinConditionTypes();
  const fs::path base =
      fs::path("/tmp") / ("muon_sec_r3_" + std::to_string(static_cast<long>(::getpid())));
  std::error_code ec;
  fs::remove_all(base, ec);
  const fs::path daq_dir = base / "daq";
  const fs::path daq_out = base / "daq_runs";
  const fs::path cond_dir = base / "cond";
  const fs::path work_dir = base / "work";
  const fs::path db_dir = base / "db";
  const fs::path ipc_dir = base / "ipc";
  const fs::path cfg_dir = base / "cfg";
  const fs::path pkg_src = fs::path(ws) / "core/configs/conditions/shentie";
  fs::create_directories(daq_dir, ec);
  fs::create_directories(daq_out, ec);
  fs::create_directories(cond_dir, ec);
  fs::create_directories(work_dir, ec);
  fs::create_directories(db_dir, ec);
  fs::create_directories(ipc_dir, ec);
  fs::create_directories(cfg_dir, ec);

  const fs::path cond_db = cond_dir / "conditions.db";
  std::string err;
  EXPECT_TRUE(v3::ConditionsEditor::InitStore(cond_db.string(), pkg_src.string(),
                                              "shentie-sec-r3", "sec_r3", err, "standalone"));

  const std::string daq_rpc_ep = "ipc://" + daq_dir.string() + "/daq_rpc.ipc";
  const std::string daq_state_ep = "ipc://" + daq_dir.string() + "/daq_state.ipc";
  const std::string daq_slab_ep = "ipc://" + daq_dir.string() + "/daq_slab.ipc";

  ScopedChildProc daqd_guard{SpawnProcessArgs({
      daqd_bin,
      "--mode=mock",
      "--mock-fixture=" + fixture_dat.string(),
      "--threshold-convention=field_relative",
      "--control-endpoint=" + daq_rpc_ep,
      "--state-endpoint=" + daq_state_ep,
      "--data-endpoint=" + daq_slab_ep,
      "--pattern=pubsub",
      "--output-dir=" + daq_out.string(),
      "--quiet",
  })};
  EXPECT_TRUE(daqd_guard.pid > 0);

  muon::backbone::BackboneContext probe_ctx(1);
  auto daq_probe = MakeBackboneDaqServiceClient(probe_ctx, daq_rpc_ep, 3000, daq_state_ep);
  EXPECT_TRUE(WaitUntil([&]() { return daq_probe->GetStatus().ok; }, 8000));
  daq_probe.reset();

  muon::backbone::ControlClient raw_daq_cli(probe_ctx, daq_rpc_ep);
  auto query_daq_proto = [&]() -> muon::v1::DaqStatus {
    muon::v1::GetStatusRequest q;
    q.set_request_id("sec-r3-probe");
    muon::backbone::ControlCallOptions opts{};
    opts.timeout = std::chrono::milliseconds(10000);
    const auto rep =
        raw_daq_cli.call<muon::v1::GetStatusRequest, muon::v1::DaqStatus>("daq", "GetStatus", q,
                                                                          opts);
    EXPECT_TRUE(rep.status.ok);
    return rep.reply;
  };

  auto world = std::make_shared<SharedFakeWorld>();
  world->daq_output_root = daq_out.string();
  world->rate_hz = 45.0;
  auto extract_calls = std::make_shared<std::atomic<std::uint64_t>>(0U);

  struct CountingCalibRunner final : public ICalibrationRunner {
    std::shared_ptr<SharedFakeWorld> w;
    std::shared_ptr<std::atomic<std::uint64_t>> calls;
    S3W9FakeCalib inner;
    CountingCalibRunner(std::shared_ptr<SharedFakeWorld> world_in,
                        std::shared_ptr<std::atomic<std::uint64_t>> c)
        : w(std::move(world_in)), calls(std::move(c)), inner(w) {}
    BaselineExtractResult ExtractBaseline(const BaselineExtractRequest& req) override {
      calls->fetch_add(1U, std::memory_order_relaxed);
      auto r = inner.ExtractBaseline(req);
      r.sha256 = ConditionsBridge::ComputeSha256Hex(r.sha256 + "_" + std::to_string(calls->load()));
      return r;
    }
    BuildThresholdsResult BuildThresholds(const BuildThresholdsRequest& req) override {
      auto r = inner.BuildThresholds(req);
      v3::ConditionDocument doc;
      std::string perr;
      std::string sha;
      if (v3::ParseCondEcsvFile(r.out_csv, doc, perr) &&
          doc.ComputeParamsCanonicalSha256(sha, perr) && !sha.empty()) {
        r.sha256 = sha;
      } else {
        r.sha256 = ConditionsBridge::ComputeSha256Hex(r.sha256);
      }
      return r;
    }
  };

  WriteStationBundleConfigs(cfg_dir);
  const std::string camp_path = (cfg_dir / "campaign.toml").string();
  {
    std::ofstream ofs(camp_path, std::ios::trunc);
    ofs << "schema_version = 1\nfirmware_convention = \"field_relative\"\n"
        << "hardware_threshold_policy = \"adaptive_bounded\"\n"
        << "[baseline]\nduration_seconds = 1\ninterval_seconds = 3600\n"
        << "[rate_bands]\ncanary_duration_seconds = 5\nabs_min_hz = 5.0\n"
        << "abs_max_hz = 200.0\nrunaway_hz = 500.0\nrunaway_hold_seconds = 5\n"
        << "[trigger]\nfired_strips = 2\ntrigger_layers = 3\n";
  }

  StationHostConfig hcfg{};
  hcfg.mode = StationMode::kSim;
  hcfg.role = StationRole::kCoordinator;
  hcfg.instance_id = "sec-r3-station-01";
  hcfg.campaign_id = "camp-sec-r3";
  hcfg.ipc_dir = ipc_dir.string();
  hcfg.config_dir = cfg_dir.string();
  hcfg.conditions_db_dir = cond_dir.string();
  hcfg.work_dir = work_dir.string();
  hcfg.bundle_stage_dir = base.string();
  hcfg.daq_output_dir = daq_out.string();
  hcfg.channel_map_path = (fs::path(ws) / "legacy/config/shentie").string();
  hcfg.contracts_dir = (fs::path(ws) / "core/contracts").string();
  hcfg.db_dir = db_dir.string();
  hcfg.campaign_config_path = camp_path;
  hcfg.daq_rpc_endpoint = daq_rpc_ep;
  hcfg.daq_state_endpoint = daq_state_ep;
  hcfg.domain_tick_ms = 100U;
  hcfg.probation_duration_s = 25.0;
  hcfg.probation_tracks_required = 5000U;
  hcfg.probation_stall_grace_s = 0.2;
  hcfg.probation_noise_storm_ratio = 10.0;
  hcfg.require_lease_for_domains = true;
  hcfg.dqm_client_factory = [world]() { return std::make_unique<S3W9FakeDqm>(world); };
  hcfg.calib_runner_factory = [world, extract_calls]() {
    return std::make_unique<CountingCalibRunner>(world, extract_calls);
  };

  StationHost host(hcfg);
  if (!host.Start(err)) {
    std::cerr << "RunSecS3Round3HardwareLifecycleTests host.Start failed: " << err << "\n";
  }
  EXPECT_TRUE(host.Start(err));

  muon::backbone::BackboneContext cctx(1);
  muon::backbone::ControlClient inst_rpc(cctx, host.rpc_endpoint());
  muon::backbone::ControlClient sync2_rpc(cctx, host.sync2_rpc_endpoint());
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(15000);

  // Seed initial LKG thresholds cleanly via real muon_daqd Configure + cosmic_run!
  auto make_th_ecsv = [](double delta_adc) {
    std::ostringstream os;
    os << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
       << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
       << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
       << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
       << "{\"datatype\": \"float64\", \"name\": \"pedestal_mean_adc\"},"
       << "{\"datatype\": \"float64\", \"name\": \"threshold_delta_adc\"},"
       << "{\"datatype\": \"bool\", \"name\": \"masked\"},"
       << "{\"datatype\": \"string\", \"name\": \"mask_reason\"}], "
       << "\"meta\": {\"condition_type\": \"planar.trigger_threshold\", \"format\": \"muon.condition.v1\", "
       << "\"meta\": {\"author\": \"sec_r3\", \"created_utc\": \"2026-12-23T00:00:00Z\", "
       << "\"detector_model\": \"shentie\", \"pedigree\": \"CALIBRATED\"}, "
       << "\"params\": {}, \"schema_id\": \"planar.trigger_threshold.v1\"}}\n"
       << "adm,chip,ch,pedestal_mean_adc,threshold_delta_adc,masked,mask_reason\n";
    for (int adm = 0; adm < 3; ++adm) {
      for (int chip = 0; chip < 6; ++chip) {
        for (int ch = 0; ch < 128; ++ch) {
          os << adm << "," << chip << "," << ch << ",16384.0," << delta_adc << ",false,\n";
        }
      }
    }
    return os.str();
  };

  auto make_bundle = [&](const fs::path& zst_out,
                         std::string_view cond_type,
                         std::string_view payload,
                         std::uint64_t ep,
                         const char* act_policy) {
    const fs::path tmp_db = zst_out.string() + ".tmp.db";
    fs::copy_file(cond_db, tmp_db, fs::copy_options::overwrite_existing);
    std::unique_ptr<v3::SqliteConditionsStoreV3> bstore;
    std::string berr;
    EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenWriter(tmp_db.string(), bstore, berr));
    v3::ConditionDocument doc;
    EXPECT_TRUE(v3::ParseCondEcsv(payload, doc, berr));
    const std::int64_t ts = 2100000000000000000LL + static_cast<std::int64_t>(ep) * 1000000LL;
    std::string sha;
    EXPECT_TRUE(bstore->PutPayload(doc, v3::PayloadFormat::kArrowZst, ts, sha, berr));
    v3::WindowInsertSpec w{};
    w.condition_type = std::string(cond_type);
    w.timeline = v3::kTimelineOnline;
    w.valid_from_ns = ts;
    w.is_epoch_promotion = true;
    w.epoch_id = ep;
    w.payload_sha256 = sha;
    w.committed_utc_ns = ts;
    w.author = "sec_r3_bundle";
    std::uint64_t oseq = 0, lseq = 0;
    EXPECT_TRUE(bstore->InsertWindow(w, oseq, lseq, berr));
    v3::BundleMetaRecord bm{};
    bm.bundle_seq = ep;
    bm.target_station_id = "shentie-sec-r3";
    bm.activation_policy = act_policy;
    bm.created_utc_ns = ts;
    EXPECT_TRUE(bstore->ExportZstdBundleToFile(zst_out.string(), berr, bm));
    bstore.reset();
    fs::remove(tmp_db);
    return sha;
  };

  // Initial baseline via continuous_campaign so LKG threshold + active_threshold_sha256 on daqd are populated!
  {
    muon::v1::StartRecipeRequest sreq;
    sreq.set_recipe_id("continuous_campaign");
    sreq.set_reason("sec_r3_initial_lkg");
    const auto srep = inst_rpc.call<muon::v1::StartRecipeRequest, muon::v1::CommandResponse>(
        "instrument", "StartRecipe", sreq, ropts);
    EXPECT_TRUE(srep.status.ok && srep.reply.accepted());
  }
  const bool init_ok = WaitUntil(
      [&]() {
        const auto dst = query_daq_proto();
        return host.core_host()->SnapshotStatus().lifecycle == CampaignLifecycleState::kRunningPhysics &&
               dst.state() == muon::v1::DAQ_STATE_RUNNING &&
               !dst.active_threshold_sha256().empty();
      },
      20000);
  if (!init_ok) {
    const auto st = host.core_host()->SnapshotStatus();
    const auto dst = query_daq_proto();
    std::cerr << "[SEC-R3 INIT FAIL] lifecycle=" << ToString(st.lifecycle)
              << " safety=" << ToString(st.safety)
              << " last_err=" << st.last_error
              << " daq_state=" << muon::v1::DaqFsmState_Name(dst.state())
              << " sha=" << dst.active_threshold_sha256() << "\n";
  }
  EXPECT_TRUE(init_ok);
  const std::string lkg_cond_th_sha = ResolveOnlineSha(cond_db, v3::PlanarTriggerThreshold::kTypeId);
  const std::string lkg_daq_th_sha = query_daq_proto().active_threshold_sha256();
  EXPECT_TRUE(!lkg_cond_th_sha.empty() && !lkg_daq_th_sha.empty());

  // Stop continuous_campaign and start cosmic_run (which does NOT run baseline!) for SEC-S3-03 / SEC-S3-01 / SEC-S3-02!
  {
    const auto sr = host.core_host()->RequestStopCampaign();
    EXPECT_TRUE(sr.ok);
    EXPECT_TRUE(WaitUntil(
        [&]() { return host.core_host()->SnapshotStatus().lifecycle == CampaignLifecycleState::kIdle; },
        10000));
    muon::v1::StartRecipeRequest creq;
    creq.set_recipe_id("cosmic_run");
    creq.set_reason("sec_r3_cosmic_run");
    const auto cr = inst_rpc.call<muon::v1::StartRecipeRequest, muon::v1::CommandResponse>(
        "instrument", "StartRecipe", creq, ropts);
    if (!cr.status.ok || !cr.reply.accepted()) {
      std::cerr << "StartRecipe cosmic_run failed: status=" << cr.status.error_code
                << " msg=" << cr.reply.message() << "\n";
    }
    EXPECT_TRUE(cr.status.ok && cr.reply.accepted());
    EXPECT_TRUE(WaitUntil(
        [&]() {
          return host.core_host()->SnapshotStatus().lifecycle == CampaignLifecycleState::kRunningPhysics &&
                 query_daq_proto().state() == muon::v1::DAQ_STATE_RUNNING;
        },
        10000));
  }

  // [SEC-S3-03] Non-channel_map U2 (`CONTROLLED_QUIESCE_NOW`) updating `planar.trigger_threshold`:
  // MUST upload new thresholds to real muon_daqd AND resume running `cosmic_run` with new active_threshold_sha256!
  const fs::path u2_th_bundle = base / "sec_r3_u2_th.cond.db.zst";
  const std::string u2_th_sha = make_bundle(
      u2_th_bundle, v3::PlanarTriggerThreshold::kTypeId, make_th_ecsv(280.0), 30U,
      "controlled_quiesce_now");
  EXPECT_TRUE(u2_th_sha != lkg_cond_th_sha);
  {
    muon::v1::ApplyConditionsBundleRequest areq;
    areq.set_staged_bundle_path(u2_th_bundle.string());
    areq.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_CONTROLLED_QUIESCE_NOW);
    areq.set_issued_by("sec_r3_eng");
    const auto arep = sync2_rpc.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
        "instrument", "ApplyConditionsBundle", areq, ropts);
    EXPECT_TRUE(arep.status.ok && arep.reply.accepted());
    EXPECT_TRUE(arep.reply.error_code() == "APPLIED_U2");
  }
  EXPECT_TRUE(ResolveOnlineSha(cond_db, v3::PlanarTriggerThreshold::kTypeId) == u2_th_sha);
  const bool sec03_ok = WaitUntil(
      [&]() {
        const auto dst = query_daq_proto();
        return dst.state() == muon::v1::DAQ_STATE_RUNNING &&
               !dst.active_threshold_sha256().empty() &&
               dst.active_threshold_sha256() != lkg_daq_th_sha;
      },
      10000);
  if (!sec03_ok) {
    const auto dst = query_daq_proto();
    std::cerr << "[SEC-S3-03 FAIL] daqd state=" << muon::v1::DaqFsmState_Name(dst.state())
              << " active_threshold_sha256=" << dst.active_threshold_sha256()
              << " lkg_daq_th_sha=" << lkg_daq_th_sha << "\n";
  }
  EXPECT_TRUE(sec03_ok);
  std::cout << "  [PASS] [SEC-S3-03] Non-channel_map U2 quiesce uploaded new 0x04 thresholds & resumed running\n";

  // [SEC-S3-01] `watchdog_auto_revert` during PROBATION MUST restore LKG `active_threshold_sha256` on real muon_daqd!
  {
    std::lock_guard<std::mutex> lk(world->mu);
    world->rate_hz = 1200.0;
  }
  const fs::path prob_file = cond_dir / "probation_state.json";
  EXPECT_TRUE(WaitUntil(
      [&]() {
        if (!fs::is_regular_file(prob_file)) return false;
        std::ifstream ifs(prob_file);
        const auto pj = Json::parse(ifs, nullptr, false);
        return pj.is_object() && pj.value("state", "") == "REVERTED";
      },
      8000));
  {
    std::lock_guard<std::mutex> lk(world->mu);
    world->rate_hz = 45.0;
  }
  EXPECT_TRUE(ResolveOnlineSha(cond_db, v3::PlanarTriggerThreshold::kTypeId) == lkg_cond_th_sha);
  const bool sec01_ok = WaitUntil(
      [&]() {
        const auto dst = query_daq_proto();
        return dst.state() == muon::v1::DAQ_STATE_RUNNING &&
               dst.active_threshold_sha256() == lkg_daq_th_sha;
      },
      10000);
  if (!sec01_ok) {
    const auto dst = query_daq_proto();
    std::cerr << "[SEC-S3-01 FAIL] after watchdog_auto_revert: daqd state="
              << muon::v1::DaqFsmState_Name(dst.state())
              << " active_threshold_sha256=" << dst.active_threshold_sha256()
              << " expected lkg_daq_th_sha=" << lkg_daq_th_sha << "\n";
  }
  EXPECT_TRUE(sec01_ok);
  std::cout << "  [PASS] [SEC-S3-01] watchdog_auto_revert restored LKG 0x04 thresholds on real muon_daqd\n";

  // Also check explicit RequestRollbackConditionsEpoch after a U1 threshold change restores LKG on daqd!
  const fs::path u1_th_bundle = base / "sec_r3_u1_th.cond.db.zst";
  const std::string u1_th_sha = make_bundle(
      u1_th_bundle, v3::PlanarTriggerThreshold::kTypeId, make_th_ecsv(320.0), 31U,
      "hot_immediate");
  {
    muon::v1::ApplyConditionsBundleRequest u1req;
    u1req.set_staged_bundle_path(u1_th_bundle.string());
    u1req.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
    u1req.set_issued_by("sec_r3_u1");
    const auto u1rep = sync2_rpc.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
        "instrument", "ApplyConditionsBundle", u1req, ropts);
    EXPECT_TRUE(u1rep.status.ok && u1rep.reply.accepted());
  }
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto dst = query_daq_proto();
        return dst.state() == muon::v1::DAQ_STATE_RUNNING &&
               !dst.active_threshold_sha256().empty() &&
               dst.active_threshold_sha256() != lkg_daq_th_sha;
      },
      10000));
  {
    muon::v1::RollbackConditionsEpochRequest rreq;
    rreq.set_reason("sec_r3_explicit_rollback");
    rreq.set_issued_by("sec_r3_eng");
    const auto rrep = sync2_rpc.call<muon::v1::RollbackConditionsEpochRequest, muon::v1::CommandResponse>(
        "instrument", "RollbackConditionsEpoch", rreq, ropts);
    EXPECT_TRUE(rrep.status.ok && rrep.reply.accepted());
  }
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto dst = query_daq_proto();
        return dst.state() == muon::v1::DAQ_STATE_RUNNING &&
               dst.active_threshold_sha256() == lkg_daq_th_sha;
      },
      10000));
  std::cout << "  [PASS] [SEC-S3-01] Explicit RollbackConditionsEpoch restored LKG 0x04 thresholds on real muon_daqd\n";

  // [SEC-S3-02] Running non-pedestal recipe (`cosmic_run`): U2 `channel_map` change MUST run 0x0F `ExtractBaseline`!
  std::ostringstream cmap_ecsv;
  cmap_ecsv
      << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
      << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
      << "{\"datatype\": \"uint8\", \"name\": \"mux_idx\"},"
      << "{\"datatype\": \"bool\", \"name\": \"connected\"},"
      << "{\"datatype\": \"int8\", \"name\": \"chamber\"},"
      << "{\"datatype\": \"string\", \"name\": \"view\"},"
      << "{\"datatype\": \"int16\", \"name\": \"channel_idx\"}], "
      << "\"meta\": {\"condition_type\": \"planar.channel_map\", \"format\": \"muon.condition.v1\", "
      << "\"meta\": {\"author\": \"sec_r3_u2\", \"created_utc\": \"2026-12-23T00:00:00Z\", "
      << "\"detector_model\": \"shentie\", \"pedigree\": \"COMMISSIONED\"}, "
      << "\"params\": {\"adc_fc_per_lsb\": [0.0050, 0.0050, 0.0050], "
      << "\"adm_count\": 3, \"channels_per_chip\": 128, \"chips_per_adm_list\": [6, 6, 6]}, "
      << "\"schema_id\": \"planar.channel_map.v1\"}}\n"
      << "adm,chip,ch,mux_idx,connected,chamber,view,channel_idx\n";
  for (int adm = 0; adm < 3; ++adm) {
    for (int chip = 0; chip < 6; ++chip) {
      for (int ch = 0; ch < 128; ++ch) {
        const bool is_y = (chip == 0 || chip == 1);
        const bool is_x = (chip == 3 || chip == 4);
        const bool conn = (is_y || is_x);
        const int strip = is_y ? (chip * 128 + ch) : (is_x ? ((chip - 3) * 128 + ch) : -1);
        cmap_ecsv << adm << "," << chip << "," << ch << ",0," << (conn ? "true" : "false") << ","
                  << (conn ? adm : -1) << "," << (is_x ? "X" : (is_y ? "Y" : "")) << "," << strip
                  << "\n";
      }
    }
  }
  const fs::path u2_cmap_bundle = base / "sec_r3_u2_cmap.cond.db.zst";
  (void)make_bundle(u2_cmap_bundle, v3::PlanarChannelMap::kTypeId, cmap_ecsv.str(), 32U,
                    "controlled_quiesce_now");
  const std::uint64_t calls_before = extract_calls->load(std::memory_order_relaxed);
  const std::uint64_t bl_before =
      host.core_host()->core().GetCalibrationTelemetry().baselines_completed;
  {
    muon::v1::ApplyConditionsBundleRequest cbreq;
    cbreq.set_staged_bundle_path(u2_cmap_bundle.string());
    cbreq.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_CONTROLLED_QUIESCE_NOW);
    cbreq.set_issued_by("sec_r3_cmap");
    const auto cbrep =
        sync2_rpc.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
            "instrument", "ApplyConditionsBundle", cbreq, ropts);
    EXPECT_TRUE(cbrep.status.ok && cbrep.reply.accepted());
  }
  const bool sec02_ok = WaitUntil(
      [&]() {
        return extract_calls->load(std::memory_order_relaxed) > calls_before &&
               host.core_host()->core().GetCalibrationTelemetry().baselines_completed > bl_before;
      },
      15000);
  if (!sec02_ok) {
    std::cerr << "[SEC-S3-02 FAIL] extract_calls before=" << calls_before
              << " now=" << extract_calls->load(std::memory_order_relaxed)
              << " baselines_before=" << bl_before
              << " now=" << host.core_host()->core().GetCalibrationTelemetry().baselines_completed
              << "\n";
  }
  EXPECT_TRUE(sec02_ok);
  std::cout << "  [PASS] [SEC-S3-02] U2 channel_map change during cosmic_run executed mandatory 0x0F ExtractBaseline\n";

  // [P1-R5] U2 (CONTROLLED_QUIESCE_NOW) MUST validate target_station_id & anti-rollback
  // BEFORE stopping live campaign / muon_daqd!
  EXPECT_TRUE(WaitUntil(
      [&]() {
        return host.core_host()->SnapshotStatus().lifecycle == CampaignLifecycleState::kIdle;
      },
      15000));
  {
    muon::v1::StartRecipeRequest creq;
    creq.set_recipe_id("cosmic_run");
    creq.set_reason("sec_r5_u2_preflight_guard");
    const auto crep = inst_rpc.call<muon::v1::StartRecipeRequest, muon::v1::CommandResponse>(
        "instrument", "StartRecipe", creq, ropts);
    EXPECT_TRUE(crep.status.ok && crep.reply.accepted());
  }
  EXPECT_TRUE(WaitUntil(
      [&]() {
        return query_daq_proto().state() == muon::v1::DAQ_STATE_RUNNING &&
               host.core_host()->SnapshotStatus().lifecycle ==
                   CampaignLifecycleState::kRunningPhysics;
      },
      15000));
  auto make_u2_json_bundle = [&](const fs::path& zst_out,
                                  const std::string& target_station,
                                  std::uint64_t bseq) {
    const fs::path tmp_db = zst_out.string() + ".tmp.db";
    fs::copy_file(cond_db, tmp_db, fs::copy_options::overwrite_existing);
    std::unique_ptr<v3::SqliteConditionsStoreV3> bstore;
    std::string berr;
    EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenWriter(tmp_db.string(), bstore, berr));
    v3::ConditionMeta meta{};
    meta.author = "sec_r5_u2";
    meta.created_utc = "2026-12-23T00:00:00Z";
    meta.detector_model = "shentie";
    meta.pedigree = "CALIBRATED";
    v3::ConditionDocument doc;
    EXPECT_TRUE(v3::ConditionDocument::FromJsonTreeString(
        v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1", meta, std::nullopt,
        R"({"trigger_chambers_min":2,"fired_strips_min":2,"window_ticks":52,"deadtime_ticks":0})",
        doc, berr));
    const std::int64_t ts = 2200000000000000000LL + static_cast<std::int64_t>(bseq) * 1000000LL;
    std::string sha;
    EXPECT_TRUE(bstore->PutPayload(doc, v3::PayloadFormat::kJsonZst, ts, sha, berr));
    v3::WindowInsertSpec w{};
    w.condition_type = v3::PlanarTriggerLogic::kTypeId;
    w.timeline = v3::kTimelineOnline;
    w.valid_from_ns = ts;
    w.is_epoch_promotion = true;
    w.epoch_id = bseq;
    w.payload_sha256 = sha;
    w.committed_utc_ns = ts;
    w.author = "sec_r5_u2";
    std::uint64_t oseq = 0, lseq = 0;
    EXPECT_TRUE(bstore->InsertWindow(w, oseq, lseq, berr));
    v3::BundleMetaRecord bm{};
    bm.bundle_seq = bseq;
    bm.target_station_id = target_station;
    bm.activation_policy = "controlled_quiesce_now";
    bm.created_utc_ns = ts;
    EXPECT_TRUE(bstore->ExportZstdBundleToFile(zst_out.string(), berr, bm));
    bstore.reset();
    fs::remove(tmp_db);
  };
  const std::string cur_run_before_u2 = query_daq_proto().run_id();
  {
    const fs::path wrong_station_bundle = base / "sec_r5_wrong_station_u2.cond.db.zst";
    make_u2_json_bundle(wrong_station_bundle, "OTHER-STATION", 35U);
    muon::v1::ApplyConditionsBundleRequest u2req;
    u2req.set_staged_bundle_path(wrong_station_bundle.string());
    u2req.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_CONTROLLED_QUIESCE_NOW);
    u2req.set_issued_by("sec_r5_u2");
    const auto u2rep =
        sync2_rpc.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
            "instrument", "ApplyConditionsBundle", u2req, ropts);
    EXPECT_TRUE(!u2rep.status.ok && u2rep.status.status == 409);
    EXPECT_TRUE(query_daq_proto().state() == muon::v1::DAQ_STATE_RUNNING);
    EXPECT_TRUE(query_daq_proto().run_id() == cur_run_before_u2);
    EXPECT_TRUE(host.core_host()->SnapshotStatus().lifecycle ==
                CampaignLifecycleState::kRunningPhysics);
  }
  {
    const fs::path stale_seq_bundle = base / "sec_r5_stale_seq_u2.cond.db.zst";
    make_u2_json_bundle(stale_seq_bundle, "shentie-sec-r3", 1U);
    muon::v1::ApplyConditionsBundleRequest u2req;
    u2req.set_staged_bundle_path(stale_seq_bundle.string());
    u2req.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_CONTROLLED_QUIESCE_NOW);
    u2req.set_issued_by("sec_r5_u2");
    const auto u2rep =
        sync2_rpc.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
            "instrument", "ApplyConditionsBundle", u2req, ropts);
    EXPECT_TRUE(!u2rep.status.ok && u2rep.status.status == 409);
    EXPECT_TRUE(query_daq_proto().state() == muon::v1::DAQ_STATE_RUNNING);
    EXPECT_TRUE(query_daq_proto().run_id() == cur_run_before_u2);
    EXPECT_TRUE(host.core_host()->SnapshotStatus().lifecycle ==
                CampaignLifecycleState::kRunningPhysics);
  }
  std::cout << "  [PASS] [P1-R5] U2 CONTROLLED_QUIESCE_NOW rejects wrong target_station_id & stale bundle_seq (409) without stopping live DAQ/physics\n";

  inst_rpc.stop();
  sync2_rpc.stop();
  cctx.shutdown();
  raw_daq_cli.stop();
  probe_ctx.shutdown();
  host.Stop();
  KillProcessWait(daqd_guard.pid);
  daqd_guard.pid = -1;
  fs::remove_all(base, ec);
}

void RunSys03BundleStageDirCliTest() {
  std::cout << "  [TEST] [SYS-03] muon-stationd --bundle-stage-dir CLI parity...\n";
  const fs::path ctl_hint(MUON_CTL_BIN_HINT);
  const fs::path stationd_exe = ctl_hint.parent_path() / "muon-stationd";
  EXPECT_TRUE(fs::is_regular_file(stationd_exe));

  const fs::path base =
      fs::path("/tmp") / ("muon_sys03_cli_" + std::to_string(static_cast<long>(::getpid())));
  std::error_code ec;
  fs::remove_all(base, ec);
  const fs::path pkg_src = fs::path(MUON_WORKSPACE_ROOT) / "core/configs/conditions/shentie";
  const fs::path cfg_dir = base / "cfg";
  const fs::path cond_dir = base / "cond";
  const fs::path work_dir = base / "work";
  const fs::path db_dir = base / "db";
  const fs::path ipc_dir = base / "ipc";
  const fs::path daq_dir = base / "daq_out";
  const fs::path custom_stage_dir = base / "custom_bundle_stage_dir";
  fs::create_directories(cond_dir);
  fs::create_directories(work_dir);
  fs::create_directories(db_dir);
  fs::create_directories(ipc_dir);
  fs::create_directories(daq_dir);
  fs::create_directories(custom_stage_dir);
  WriteStationBundleConfigs(cfg_dir);
  {
    std::ofstream tofs(cfg_dir / "station_topology.toml", std::ios::trunc);
    tofs << "schema_version = 1\nmachine_id = \"shentie-sys03-cli\"\n"
         << "[domains.daq]\npresence = \"disabled\"\nrpc_endpoint = \"none\"\n"
         << "[domains.dqm]\npresence = \"disabled\"\nrpc_endpoint = \"none\"\n";
  }

  std::string err;
  EXPECT_TRUE(v3::ConditionsEditor::InitStore((cond_dir / "conditions.db").string(),
                                              pkg_src.string(), "shentie-sys03-cli",
                                              "sys03_init", err, "standalone"));

  const fs::path staged_bundle = custom_stage_dir / "sys03_custom_stage_u1.cond.db.zst";
  const fs::path tmp_db = base / "sys03_src.db";
  fs::copy_file(cond_dir / "conditions.db", tmp_db, fs::copy_options::overwrite_existing);
  std::string expected_tl_sha;
  {
    std::unique_ptr<v3::SqliteConditionsStoreV3> bstore;
    EXPECT_TRUE(v3::SqliteConditionsStoreV3::OpenWriter(tmp_db.string(), bstore, err));
    v3::ConditionMeta meta{};
    meta.author = "sys03_test";
    meta.created_utc = "2026-12-23T00:00:00Z";
    meta.detector_model = "shentie";
    meta.pedigree = "CALIBRATED";
    v3::ConditionDocument doc;
    EXPECT_TRUE(v3::ConditionDocument::FromJsonTreeString(
        v3::PlanarTriggerLogic::kTypeId, "planar.trigger_logic.v1", meta, std::nullopt,
        R"({"trigger_chambers_min":2,"fired_strips_min":2,"window_ticks":77,"deadtime_ticks":3})",
        doc, err));
    const std::int64_t ts = 2300000000000000000LL;
    EXPECT_TRUE(bstore->PutPayload(doc, v3::PayloadFormat::kJsonZst, ts, expected_tl_sha, err));
    v3::WindowInsertSpec w{};
    w.condition_type = v3::PlanarTriggerLogic::kTypeId;
    w.timeline = v3::kTimelineOnline;
    w.valid_from_ns = ts;
    w.is_epoch_promotion = true;
    w.epoch_id = 12U;
    w.payload_sha256 = expected_tl_sha;
    w.committed_utc_ns = ts;
    w.author = "sys03_test";
    std::uint64_t oseq = 0, lseq = 0;
    EXPECT_TRUE(bstore->InsertWindow(w, oseq, lseq, err));
    v3::BundleMetaRecord bm{};
    bm.bundle_seq = 12U;
    bm.target_station_id = "shentie-sys03-cli";
    bm.activation_policy = "auto";
    bm.created_utc_ns = ts;
    EXPECT_TRUE(bstore->ExportZstdBundleToFile(staged_bundle.string(), err, bm));
    bstore.reset();
    fs::remove(tmp_db, ec);
  }
  std::ifstream sifs(staged_bundle, std::ios::binary);
  const std::string sraw((std::istreambuf_iterator<char>(sifs)), std::istreambuf_iterator<char>());
  const std::string bundle_sha = ConditionsBridge::ComputeSha256Hex(sraw);

  const fs::path camp_path = base / "sys03_campaign.toml";
  {
    std::ofstream cofs(camp_path, std::ios::trunc);
    cofs << "schema_version = 1\nstartup_baseline_enabled = false\n";
  }

  const pid_t spid = SpawnProcessArgs({
      stationd_exe.string(),
      "--mode",
      "sim",
      "--role",
      "coordinator",
      "--ipc-dir",
      ipc_dir.string(),
      "--config-dir",
      cfg_dir.string(),
      "--topology",
      (cfg_dir / "station_topology.toml").string(),
      "--config",
      camp_path.string(),
      "--conditions-db",
      cond_dir.string(),
      "--work-dir",
      work_dir.string(),
      "--db-dir",
      db_dir.string(),
      "--daq-output-dir",
      daq_dir.string(),
      "--bundle-stage-dir",
      custom_stage_dir.string(),
      "--daq-control",
      "none",
      "--pipe-control",
      "none",
      "--no-require-lease",
      "--no-startup-baseline",
      "--quiet",
  });
  EXPECT_TRUE(spid > 0);
  ScopedChildProc sguard(spid);

  const std::string station_ep = "ipc://" + (ipc_dir / "muon-station.control.ipc").string();
  const std::string sync2_ep = "ipc://" + (ipc_dir / "muon-station-sync2.control.ipc").string();
  muon::backbone::BackboneContext cctx(1);
  muon::backbone::ControlClient station_cli(cctx, station_ep);
  muon::backbone::ControlClient sync2_cli(cctx, sync2_ep);
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(15000);

  EXPECT_TRUE(WaitUntil(
      [&]() {
        int st = 0;
        const pid_t w = ::waitpid(spid, &st, WNOHANG);
        if (w == spid) return false;
        if (!fs::exists(ipc_dir / "muon-station-sync2.control.ipc")) return false;
        muon::v1::GetStatusRequest q;
        const auto r = station_cli.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
            "instrument", "GetStatus", q, ropts);
        return r.status.ok;
      },
      15000));

  muon::v1::ApplyConditionsBundleRequest areq;
  areq.set_staged_bundle_path(staged_bundle.string());
  areq.set_expected_sha256(bundle_sha);
  areq.set_upgrade_mode(muon::v1::CONDITIONS_UPGRADE_MODE_HOT_U1);
  areq.set_issued_by("sys03_cli_test");
  const auto arep = sync2_cli.call<muon::v1::ApplyConditionsBundleRequest, muon::v1::CommandResponse>(
      "instrument", "ApplyConditionsBundle", areq, ropts);
  EXPECT_TRUE(arep.status.ok && arep.reply.accepted());
  EXPECT_TRUE(ResolveOnlineSha(cond_dir / "conditions.db", v3::PlanarTriggerLogic::kTypeId) ==
              expected_tl_sha);

  station_cli.stop();
  sync2_cli.stop();
  cctx.shutdown();
  KillProcessWait(sguard.pid);
  sguard.pid = -1;
  fs::remove_all(base, ec);
  std::cout << "  [PASS] [SYS-03] muon_stationd --bundle-stage-dir CLI parity verified\n";
}

}  // namespace

int main() {
  std::atexit(KillAllRegisteredChildPids);
  std::cout << "Running instrument.conditions_v3_s3_w9_test...\n";
  RunS3W9CoordinatorTests();
  RunCrossModuleRealDaqWireThresholdTests();
  RunSecS3Round3HardwareLifecycleTests();
  RunSys03BundleStageDirCliTest();
  std::cout << "instrument.conditions_v3_s3_w9_test PASS\n";
  return 0;
}
