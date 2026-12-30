#include "muon/backbone/backbone.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/instrument/overview_helpers.hh"
#include "muon/instrument/station_host.hh"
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

#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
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

void SeedFloat100Env(muon::hal::SimModbusBus& bus,
                     std::uint8_t unit_id,
                     double temperature_c,
                     double humidity_rh) {
  auto encode_abcd = [](float v, std::uint16_t& hi, std::uint16_t& lo) {
    std::uint32_t bits = 0U;
    std::memcpy(&bits, &v, sizeof(bits));
    hi = static_cast<std::uint16_t>((bits >> 16U) & 0xFFFFU);
    lo = static_cast<std::uint16_t>(bits & 0xFFFFU);
  };
  std::uint16_t t_hi = 0U, t_lo = 0U, h_hi = 0U, h_lo = 0U;
  encode_abcd(static_cast<float>(temperature_c), t_hi, t_lo);
  encode_abcd(static_cast<float>(humidity_rh), h_hi, h_lo);
  bus.SetHoldingRegisters(unit_id, 100U, {t_hi, t_lo, h_hi, h_lo});
}

class InprocFakeDaqClient final : public IDaqServiceClient {
 public:
  DaqStatusDto GetStatus() override {
    std::lock_guard<std::mutex> lk(mu_);
    if (state_ == "running") valid_frames_ += 25;
    DaqStatusDto d{};
    d.ok = true;
    d.state = state_;
    d.health = "ok";
    d.link_state = (state_ == "disconnected") ? "offline" : "online";
    d.valid_frames = valid_frames_;
    return d;
  }
  DaqRunManifestDto GetCurrentRun() override {
    std::lock_guard<std::mutex> lk(mu_);
    DaqRunManifestDto m{};
    m.ok = !run_id_.empty();
    m.run_id = run_id_;
    m.run_dir = "/tmp/inproc_daq/" + run_id_;
    return m;
  }
  DaqLeaseDto AcquireLease(const std::string& owner, double ttl_s, const std::string&) override {
    std::lock_guard<std::mutex> lk(mu_);
    lease_held_ = true;
    return {true, false, "", true, owner, "inproc-lease-1", ttl_s};
  }
  DaqLeaseDto RenewLease(const std::string& lid, double ttl_s) override {
    std::lock_guard<std::mutex> lk(mu_);
    return {lease_held_, false, "", lease_held_, "coord", lid, ttl_s};
  }
  DaqLeaseDto ReleaseLease(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu_);
    lease_held_ = false;
    return {true, false, "", false, "", "", 0.0};
  }
  DaqCommandResultDto Connect(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu_);
    state_ = "connected";
    return {true, false, 200, "disconnected", "connected", ""};
  }
  DaqCommandResultDto Configure(const DaqConfigureParams&, const std::string&) override {
    std::lock_guard<std::mutex> lk(mu_);
    state_ = "configured";
    return {true, false, 200, "connected", "configured", ""};
  }
  DaqCommandResultDto Start(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu_);
    run_id_ = "inproc-run-" + std::to_string(++run_seq_);
    state_ = "running";
    return {true, false, 200, "configured", "running", ""};
  }
  DaqCommandResultDto Stop(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu_);
    state_ = "configured";
    return {true, false, 200, "running", "configured", ""};
  }
  DaqCommandResultDto Abort(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu_);
    state_ = "fault";
    return {true, false, 200, "running", "fault", ""};
  }
  DaqCommandResultDto Reset(const std::string&) override {
    std::lock_guard<std::mutex> lk(mu_);
    state_ = "disconnected";
    return {true, false, 200, "fault", "disconnected", ""};
  }

 private:
  std::mutex mu_;
  std::string state_{"disconnected"};
  std::string run_id_{};
  std::uint64_t run_seq_{0};
  std::uint64_t valid_frames_{100};
  bool lease_held_{false};
};

class InprocFakeDqmClient final : public IDqmServiceClient {
 public:
  DqmStatusDto GetStatus() override {
    DqmStatusDto d{};
    d.ok = true;
    d.health = "ok";
    d.frames = 1000;
    d.valid_frames = 1000;
    d.trigger_rate_1s_hz = 55.0;
    d.trigger_rate_10s_hz = 55.0;
    return d;
  }
};

class InprocFakeCalibRunner final : public ICalibrationRunner {
 public:
  BaselineExtractResult ExtractBaseline(const BaselineExtractRequest& req) override {
    if (!req.out_csv.empty()) {
      std::error_code ec;
      std::filesystem::create_directories(std::filesystem::path(req.out_csv).parent_path(), ec);
      std::ofstream ofs(req.out_csv, std::ios::trunc);
      ofs << "# %ECSV 1.0\n# ---\n# {\"datatype\": ["
          << "{\"datatype\": \"uint8\", \"name\": \"adm\"},"
          << "{\"datatype\": \"uint8\", \"name\": \"chip\"},"
          << "{\"datatype\": \"uint8\", \"name\": \"ch\"},"
          << "{\"datatype\": \"float64\", \"name\": \"mean_adc\"},"
          << "{\"datatype\": \"float64\", \"name\": \"sigma_adc\"},"
          << "{\"datatype\": \"string\", \"name\": \"status\"}], "
          << "\"meta\": {\"condition_type\": \"planar.pedestal\", \"format\": \"muon.condition.v1\", "
          << "\"meta\": {\"author\": \"inproc_fake\", \"created_utc\": \"2026-12-23T00:00:00Z\", "
          << "\"detector_model\": \"shentie\", \"pedigree\": \"CALIBRATED\"}, "
          << "\"params\": {\"polarity\": \"negative\"}, \"schema_id\": \"planar.pedestal.v1\"}}\n"
          << "adm,chip,ch,mean_adc,sigma_adc,status\n"
          << "0,0,0,10000.0,500.0,ok\n";
    }
    BaselineExtractResult r{};
    r.ok = true;
    r.out_csv = req.out_csv;
    r.out_meta = req.out_meta;
    r.sha256 = "inproc-ped-sha";
    r.frames_processed = 500;
    r.channels_fitted = 2304;
    r.median_mean_adc = 10000.0;
    r.median_sigma_adc = 500.0;
    return r;
  }
  BuildThresholdsResult BuildThresholds(const BuildThresholdsRequest& req) override {
    if (!req.out_csv.empty()) {
      std::error_code ec;
      std::filesystem::create_directories(std::filesystem::path(req.out_csv).parent_path(), ec);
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
          << "\"meta\": {\"author\": \"inproc_fake\", \"created_utc\": \"2026-12-23T00:00:00Z\", "
          << "\"detector_model\": \"shentie\", \"pedigree\": \"CALIBRATED\"}, "
          << "\"params\": {}, \"schema_id\": \"planar.trigger_threshold.v1\"}}\n"
          << "adm,chip,ch,pedestal_mean_adc,threshold_delta_adc,masked,mask_reason\n"
          << "0,0,0,10000.0,1500.0,false,\n";
    }
    BuildThresholdsResult r{};
    r.ok = true;
    r.plane_budget_ok = true;
    r.out_csv = req.out_csv;
    r.out_meta = req.out_meta;
    r.daq_th_csv = req.daq_th_csv;
    r.sha256 = "inproc-th-sha";
    r.masked_total = 768U;
    return r;
  }
};

void TestZeroIoThreadInprocStationd() {
  const std::string base = "/tmp/muon_stationd_inproc_test_" + std::to_string(::getpid());
  std::filesystem::remove_all(base);
  std::filesystem::create_directories(base);

  const std::string cfg_path = base + "/campaign.json";
  {
    CampaignConfig cfg = MakeDefaultLab3SigmaConfig();
    cfg.baseline_schedule.duration_seconds = 3U;
    cfg.rate_bands.canary_duration_seconds = 5U;
    std::ofstream ofs(cfg_path);
    ofs << SerializeCampaignConfigToJson(cfg);
  }

  // Seed separate SimModbusBus instances matching shentie_device_3 physical buses so
  // bus_pwr_rtu (HV uid=8) and bus_box_tcp (vibration/internal uid=8) never alias!
  auto sim_pwr = std::make_shared<muon::hal::SimModbusBus>(1);
  auto sim_box = std::make_shared<muon::hal::SimModbusBus>(1);
  auto sim_other = std::make_shared<muon::hal::SimModbusBus>(1);
  muon::domains::LvController ref_lv;
  muon::domains::Gen1LvModbusAdapter::SeedSimRegisters(*sim_pwr, 1U, ref_lv);
  muon::domains::Gen1HvModbusAdapter::SeedSimInputRegisters(
      *sim_pwr, 8U, {880.0, 880.0, 880.0, 980.0}, {10.0, 10.0, 10.0, 5.0});
  sim_pwr->SetHoldingRegisters(
      8U, 40U, {1U, 1U, 8800U, 500U, 20U, 300U, 10U, 0U, 0U, 20000U, 4U, 0U, 30000U, 0U});
  sim_pwr->SetHoldingRegisters(
      8U, 80U, {1U, 1U, 8800U, 500U, 20U, 300U, 10U, 0U, 0U, 20000U, 4U, 0U, 30000U, 0U});
  sim_pwr->SetHoldingRegisters(
      8U, 120U, {1U, 1U, 8800U, 500U, 20U, 300U, 10U, 0U, 0U, 20000U, 4U, 0U, 30000U, 0U});
  sim_pwr->SetHoldingRegisters(
      8U, 160U, {1U, 1U, 9800U, 500U, 20U, 300U, 10U, 0U, 0U, 20000U, 4U, 0U, 30000U, 0U});
  SeedFloat100Env(*sim_box, 5U, 25.0, 42.0);
  SeedFloat100Env(*sim_other, 6U, 22.0, 50.0);
  muon::domains::Gen1GasModbusAdapter::SeedSimRegisters(
      *sim_other, 4U, *sim_other, 10U, 15.0, 15.0, 9.45, 100.0, 0.2, true, true);
  muon::domains::Gen1PoseModbusAdapter::SeedSimRegisters(*sim_box, 7U, 0.5, 32.0, 10.0, 25.0);
  {
    muon::hal::VibrationSnapshot vs{};
    vs.vel_mm_s = {0.05, 0.05, 0.05};
    muon::domains::Gen1VibrationModbusAdapter::SeedSimRegisters(*sim_box, 8U, vs, 0.01);
    muon::domains::Gen1VibrationModbusAdapter::SeedSimRegisters(*sim_other, 9U, vs, 0.01);
  }

  StationHostConfig hcfg{};
  hcfg.mode = StationMode::kGen1;
  hcfg.device_map_path =
      std::string(MUON_INSTRUMENT_SOURCE_DIR) + "/config/shentie_device_3/device_map.toml";
  hcfg.campaign_config_path = cfg_path;
  hcfg.db_dir = base + "/db";
  hcfg.campaign_id = "camp-inproc-0";
  hcfg.instance_id = "station-inproc-0";
  hcfg.domain_tick_ms = 50U;
  hcfg.sim_modbus_bus = sim_other;
  hcfg.sim_modbus_buses["bus_pwr_rtu"] = sim_pwr;
  hcfg.sim_modbus_buses["bus_box_tcp"] = sim_box;
  hcfg.daq_client_factory = []() { return std::make_unique<InprocFakeDaqClient>(); };
  hcfg.dqm_client_factory = []() { return std::make_unique<InprocFakeDqmClient>(); };
  hcfg.calib_runner_factory = []() { return std::make_unique<InprocFakeCalibRunner>(); };

  const int threads_before_start = ReadCurrentProcessThreadCount();
  StationHost host(hcfg);
  std::string err;
  const bool started = host.Start(err);
  if (!started) {
    std::cerr << "host.Start failed: " << err << "\n";
  }
  EXPECT_TRUE(started);
  const int threads_after_start = ReadCurrentProcessThreadCount();
  if (threads_before_start > 0 && threads_after_start > 0) {
    const int delta_threads = threads_after_start - threads_before_start;
    std::cout << "  [INFO] StationHost kFull inproc steady-state thread delta: "
              << delta_threads << " (total=" << threads_after_start << ")\n";
    // TD-ARCH-3A / SS-3 ratchet: consolidated kFull StationHost must stay <= 16 threads
    // (down from 45-55+ pre-unification) for 4-core OK3568-C SBC headroom.
    EXPECT_TRUE(delta_threads <= 16);
  }

  // CRITICAL INVARIANT: consolidated pure inproc:// mode uses ZERO ZMQ I/O threads!
  EXPECT_TRUE(host.backbone_io_threads() == 0);
  EXPECT_TRUE(host.rpc_endpoint().rfind("inproc://", 0U) == 0U);
  EXPECT_TRUE(host.state_endpoint().rfind("inproc://", 0U) == 0U);

  auto* ctx = host.backbone_context();
  EXPECT_TRUE(ctx != nullptr);

  // Subscribe on inproc:// StateBus for state/instrument/overview + state/domain/hv/status!
  std::atomic<int> overview_msgs{0};
  std::atomic<int> hv_msgs{0};
  muon::backbone::StateSubscriber sub(*ctx, host.state_endpoint());
  sub.subscribe("state/instrument/overview");
  sub.subscribe("state/domain/hv/status");
  sub.set_handler([&](std::string_view topic, std::string_view payload) {
    if (topic == "state/instrument/overview") {
      muon::v1::StationOverview ov;
      if (muon::backbone::StateSubscriber::parse_proto(payload, ov) &&
          ov.instrument().identity().instance_id() == "station-inproc-0") {
        overview_msgs.fetch_add(1, std::memory_order_relaxed);
      }
    } else if (topic == "state/domain/hv/status") {
      muon::v1::HvStatus hv;
      if (muon::backbone::StateSubscriber::parse_proto(payload, hv) && hv.channels_size() == 4) {
        hv_msgs.fetch_add(1, std::memory_order_relaxed);
      }
    }
  });
  sub.start();
  EXPECT_TRUE(WaitUntil([&]() { return overview_msgs.load() >= 1 && hv_msgs.load() >= 1; }, 3000));

  // Talk to inproc:// station via ControlClient!
  muon::backbone::ControlClient rpc(*ctx, host.rpc_endpoint());
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(1500);

  // Wait until poller marks required domains online (Safety == Normal).
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto s = host.core_host()->SnapshotStatus();
        return s.domains.hv_online && s.domains.gas_online && s.domains.env_internal_online &&
               s.safety == SafetySupervisorState::kNormal;
      },
      4000));

  // Start campaign over inproc:// RPC!
  {
    muon::v1::StartRecipeRequest req;
    req.set_recipe_id("continuous_campaign");
    req.set_reason("stationd_inproc_test");
    const auto res = rpc.call<muon::v1::StartRecipeRequest, muon::v1::CommandResponse>(
        "instrument", "StartRecipe", req, ropts);
    EXPECT_TRUE(res.status.ok && res.reply.accepted());
  }
  if (!WaitUntil(
          [&]() {
            const auto st = host.core_host()->SnapshotStatus();
            return st.lifecycle == CampaignLifecycleState::kRunningPhysics ||
                   st.lifecycle == CampaignLifecycleState::kSafeFault;
          },
          20000)) {
    const auto st = host.core_host()->SnapshotStatus();
    std::cerr << "Timed out waiting for kRunningPhysics (lifecycle="
              << ToString(st.lifecycle) << ", last_error=" << st.last_error
              << ")\n";
  }
  EXPECT_TRUE(host.core_host()->SnapshotStatus().lifecycle ==
              CampaignLifecycleState::kRunningPhysics);

  // Verify GetOverview & InstrumentControlService over inproc://!
  {
    muon::v1::GetStatusRequest qreq;
    qreq.set_request_id("stationd-test-overview");
    const auto ov = rpc.call<muon::v1::GetStatusRequest, muon::v1::StationOverview>(
        "instrument", "GetOverview", qreq, ropts);
    EXPECT_TRUE(ov.status.ok);
    const auto* hv_s = muon::instrument::FindSnapshotHv(ov.reply);
    const auto* gas_s = muon::instrument::FindSnapshotGas(ov.reply);
    const auto envs_s = muon::instrument::CollectSnapshotEnvs(ov.reply);
    EXPECT_TRUE(hv_s != nullptr && hv_s->channels_size() == 4);
    EXPECT_TRUE(gas_s != nullptr && gas_s->mfc_open());
    EXPECT_TRUE(!envs_s.empty());
    EXPECT_TRUE(ov.reply.instrument().lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING);

    const auto st2 = rpc.call<muon::v1::GetStatusRequest, muon::v1::InstrumentStatus>(
        "instrument", "GetStatus", qreq, ropts);
    EXPECT_TRUE(st2.status.ok);
    EXPECT_TRUE(st2.reply.lifecycle() == muon::v1::LIFECYCLE_STATE_ACQUIRING);
    EXPECT_TRUE(st2.reply.allowed_actions_size() == 22);

    muon::v1::ListActionsRequest areq;
    areq.set_request_id("stationd-list-actions");
    const auto acts = rpc.call<muon::v1::ListActionsRequest, muon::v1::ListActionsResponse>(
        "instrument", "ListActions", areq, ropts);
    EXPECT_TRUE(acts.status.ok);
    EXPECT_TRUE(acts.reply.actions_size() == 22);

    muon::v1::ListRecipesRequest lreq;
    const auto recs = rpc.call<muon::v1::ListRecipesRequest, muon::v1::ListRecipesResponse>(
        "instrument", "ListRecipes", lreq, ropts);
    EXPECT_TRUE(recs.status.ok);
    EXPECT_TRUE(recs.reply.recipes_size() >= 5);

    muon::v1::ValidateRecipeRequest vreq;
    vreq.set_definition_toml(recs.reply.recipes(0).definition_toml());
    const auto vres = rpc.call<muon::v1::ValidateRecipeRequest, muon::v1::ValidateRecipeResponse>(
        "instrument", "ValidateRecipe", vreq, ropts);
    EXPECT_TRUE(vres.status.ok && vres.reply.valid());

    muon::v1::RequestAuthorityRequest areq_op;
    areq_op.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
    areq_op.set_principal("stationd_inproc_test");
    areq_op.set_ttl_seconds(30U);
    areq_op.set_reason("m3_inproc_check");
    const auto ares_op =
        rpc.call<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
            "instrument", "RequestAuthority", areq_op, ropts);
    EXPECT_TRUE(ares_op.status.ok && ares_op.reply.granted());
    const std::string auth_tok = ares_op.reply.authority_token();

    muon::v1::PauseRecipeRequest preq;
    preq.set_authority_token(auth_tok);
    preq.set_reason_kind(muon::v1::PAUSE_REASON_OPERATOR);
    preq.set_reason("m3_pause_check");
    const auto p_res = rpc.call<muon::v1::PauseRecipeRequest, muon::v1::CommandResponse>(
        "instrument", "PauseRecipe", preq, ropts);
    EXPECT_TRUE(p_res.status.ok && p_res.reply.accepted());

    muon::v1::ResumeRecipeRequest rreq;
    rreq.set_authority_token(auth_tok);
    rreq.set_reason("m3_resume_check");
    const auto r_res = rpc.call<muon::v1::ResumeRecipeRequest, muon::v1::CommandResponse>(
        "instrument", "ResumeRecipe", rreq, ropts);
    EXPECT_TRUE(r_res.status.ok && r_res.reply.accepted());

    muon::v1::ReleaseAuthorityRequest rel_op;
    rel_op.set_authority_token(auth_tok);
    rel_op.set_reason("m3_inproc_done");
    const auto rel_res =
        rpc.call<muon::v1::ReleaseAuthorityRequest, muon::v1::ReleaseAuthorityResponse>(
            "instrument", "ReleaseAuthority", rel_op, ropts);
    EXPECT_TRUE(rel_res.status.ok && rel_res.reply.released());

    muon::v1::QueryJournalRequest jreq;
    jreq.set_limit(10U);
    const auto jres = rpc.call<muon::v1::QueryJournalRequest, muon::v1::QueryJournalResponse>(
        "instrument", "QueryJournal", jreq, ropts);
    EXPECT_TRUE(jres.status.ok && jres.reply.entries_size() >= 1);
  }

  // Trigger condensation risk on SimModbusBus uid=5 (env/internal -> 26 C, 95% RH) ->
  // SafetySupervisor preempts HV over inproc:// Backbone RPC and clears HV holding regs!
  SeedFloat100Env(*sim_box, 5U, 26.0, 95.0);
  EXPECT_TRUE(WaitUntil(
      [&]() {
        const auto s = host.core_host()->SnapshotStatus();
        return s.safety == SafetySupervisorState::kInterlocked &&
               sim_pwr->GetHoldingRegister(8U, 42U) == 0U;
      },
      4000));

  // Verify direct un-leased hv/ClearTrip is rejected (423 lease_locked), then acquire Operator
  // authority and clear latched HV local env interlock through core DomainCommand proxy -> SafetyAck!
  SeedFloat100Env(*sim_box, 5U, 25.0, 40.0);
  {
    muon::v1::HvClearTripRequest unleased_clr;
    unleased_clr.set_channel_id("all");
    unleased_clr.set_reason("unleased_probe");
    const auto ul = rpc.call<muon::v1::HvClearTripRequest, muon::v1::CommandResponse>(
        "hv", "ClearTrip", unleased_clr, ropts);
    EXPECT_TRUE(!ul.status.ok || !ul.reply.accepted());
    EXPECT_TRUE(ul.status.status == 423 || ul.reply.error_code() == "LEASE_REQUIRED");
  }
  {
    muon::v1::RequestAuthorityRequest areq_clr;
    areq_clr.set_kind(muon::v1::AUTHORITY_KIND_OPERATOR);
    areq_clr.set_principal("stationd_inproc_recovery");
    areq_clr.set_ttl_seconds(30U);
    areq_clr.set_preempt_existing(true);
    areq_clr.set_reason("clear_hv_trip");
    const auto ares_clr =
        rpc.call<muon::v1::RequestAuthorityRequest, muon::v1::RequestAuthorityResponse>(
            "instrument", "RequestAuthority", areq_clr, ropts);
    EXPECT_TRUE(ares_clr.status.ok && ares_clr.reply.granted());
    const std::string clr_tok = ares_clr.reply.authority_token();

    EXPECT_TRUE(WaitUntil(
        [&]() {
          muon::v1::DomainCommandRequest dcmd;
          dcmd.set_instance_id("hv");
          dcmd.set_authority_token(clr_tok);
          dcmd.set_reason("env_hazard_cleared");
          auto* clr = dcmd.mutable_hv_clear_trip();
          clr->set_channel_id("all");
          clr->set_reason("env_hazard_cleared");
          const auto cr = rpc.call<muon::v1::DomainCommandRequest, muon::v1::CommandResponse>(
              "instrument", "DomainCommand", dcmd, ropts);
          return cr.status.ok && cr.reply.accepted();
        },
        4000));

    muon::v1::ReleaseAuthorityRequest rel_clr;
    rel_clr.set_authority_token(clr_tok);
    rel_clr.set_reason("clear_done");
    (void)rpc.call<muon::v1::ReleaseAuthorityRequest, muon::v1::ReleaseAuthorityResponse>(
        "instrument", "ReleaseAuthority", rel_clr, ropts);
  }
  std::string last_ack_err;
  const bool ack_ok = WaitUntil(
      [&]() {
        muon::v1::SafetyAckRequest ack;
        ack.set_reason("inproc_cleared");
        ack.set_issued_by("stationd_inproc_test");
        const auto r = rpc.call<muon::v1::SafetyAckRequest, muon::v1::CommandResponse>(
            "instrument", "SafetyAck", ack, ropts);
        if (r.status.ok && r.reply.accepted()) {
          return true;
        }
        last_ack_err = "ok=" + std::to_string(r.status.ok) + " code=" + r.status.error_code +
                       " detail=" + r.status.detail + " msg=" + r.reply.message();
        return false;
      },
      4000);
  if (!ack_ok) {
    std::cerr << "SafetyAck failed: " << last_ack_err << "\n";
  }
  EXPECT_TRUE(ack_ok);
  EXPECT_TRUE(host.core_host()->SnapshotStatus().safety == SafetySupervisorState::kNormal);

  sub.stop();
  rpc.stop();
  host.Stop();
  std::filesystem::remove_all(base);
  std::cout << "  [PASS] BackboneContext(0) inproc:// consolidated StationHost E2E\n";
}

void TestIpcStationHostAndMuonctlCli() {
  const std::string muonctl_bin =
#ifdef MUON_CTL_BIN_HINT
      MUON_CTL_BIN_HINT;
#else
      "";
#endif
  if (muonctl_bin.empty() || ::access(muonctl_bin.c_str(), X_OK) != 0) {
    return;
  }

  const std::string base = "/tmp/muon_stationd_ipc_ctl_" + std::to_string(::getpid());
  std::filesystem::remove_all(base);
  std::filesystem::create_directories(base);

  StationHostConfig hcfg{};
  hcfg.mode = StationMode::kSim;
  hcfg.ipc_dir = base + "/ipc";
  hcfg.db_dir = base + "/db";
  hcfg.campaign_id = "camp-ctl-ipc";
  hcfg.instance_id = "station-ctl-ipc";
  hcfg.daq_client_factory = []() { return std::make_unique<InprocFakeDaqClient>(); };
  hcfg.dqm_client_factory = []() { return std::make_unique<InprocFakeDqmClient>(); };
  hcfg.calib_runner_factory = []() { return std::make_unique<InprocFakeCalibRunner>(); };

  const int threads_before_start = ReadCurrentProcessThreadCount();
  StationHost host(hcfg);
  std::string err;
  const bool started = host.Start(err);
  if (!started) {
    std::cerr << "host.Start failed: " << err << "\n";
  }
  EXPECT_TRUE(started);
  const int threads_after_start = ReadCurrentProcessThreadCount();
  if (threads_before_start > 0 && threads_after_start > 0) {
    const int delta_threads = threads_after_start - threads_before_start;
    std::cout << "  [INFO] StationHost kFull inproc steady-state thread delta: "
              << delta_threads << " (total=" << threads_after_start << ")\n";
    // TD-ARCH-3A / SS-3 ratchet: consolidated kFull StationHost must stay <= 16 threads
    // (down from 45-55+ pre-unification) for 4-core OK3568-C SBC headroom.
    EXPECT_TRUE(delta_threads <= 16);
  }
  EXPECT_TRUE(host.backbone_io_threads() == 1);

  auto run_ctl = [&](const std::vector<std::string>& extra_args) -> int {
    const pid_t pid = ::fork();
    if (pid == 0) {
      std::vector<std::string> full = {
          muonctl_bin,
          "--station-rpc=" + host.rpc_endpoint(),
          "--station-state=" + host.state_endpoint(),
          "--json",
      };
      full.insert(full.end(), extra_args.begin(), extra_args.end());
      std::vector<char*> argv;
      for (const auto& a : full) argv.push_back(const_cast<char*>(a.c_str()));
      argv.push_back(nullptr);
      ::execv(argv[0], argv.data());
      _exit(127);
    }
    int st = 0;
    ::waitpid(pid, &st, 0);
    return WIFEXITED(st) ? WEXITSTATUS(st) : -1;
  };

  EXPECT_TRUE(run_ctl({"status"}) == 0);
  EXPECT_TRUE(run_ctl({"overview"}) == 0);
  EXPECT_TRUE(run_ctl({"domains", "hv"}) == 0);
  EXPECT_TRUE(run_ctl({"watch", "--count=1", "--duration-ms=1500"}) == 0);
  // M4 Tier-4 local ipc:// break-glass via fallback proxy latches Fault(BREAK_GLASS) in core!
  const std::string bg_j = base + "/bg.jsonl";
  EXPECT_TRUE(run_ctl({"--break-glass", "--break-glass-reason=ipc_test",
                       "--break-glass-journal=" + bg_j, "hv", "ramp-all-off",
                       "--rpc=" + host.rpc_endpoint()}) == 0);
  EXPECT_TRUE(host.instrument_core()->GetStatus().lifecycle() == muon::v1::LIFECYCLE_STATE_FAULT);
  EXPECT_TRUE(host.instrument_core()->GetStatus().fault().cause() ==
              muon::v1::FAULT_CAUSE_BREAK_GLASS);

  host.Stop();
  std::filesystem::remove_all(base);
  std::cout << "  [PASS] IPC StationHost + unified muonctl CLI round-trip\n";
}

void TestStationHostEmbeddedTelemetryHistoryRpc() {
  const std::string base = "/tmp/muon_stationd_hist_rpc_" + std::to_string(::getpid());
  std::filesystem::remove_all(base);
  std::filesystem::create_directories(base);

  StationHostConfig hcfg{};
  hcfg.mode = StationMode::kSim;
  hcfg.db_dir = base + "/db";
  hcfg.campaign_id = "camp-hist-inproc";
  hcfg.instance_id = "station-hist-inproc";
  hcfg.history_rpc_endpoint = "shared";
  hcfg.domain_tick_ms = 50U;
  hcfg.daq_client_factory = []() { return std::make_unique<InprocFakeDaqClient>(); };
  hcfg.dqm_client_factory = []() { return std::make_unique<InprocFakeDqmClient>(); };
  hcfg.calib_runner_factory = []() { return std::make_unique<InprocFakeCalibRunner>(); };

  StationHost host(hcfg);
  std::string err;
  EXPECT_TRUE(host.Start(err));
  EXPECT_TRUE(host.backbone_io_threads() == 0);
  EXPECT_TRUE(host.telem_historian() != nullptr);

  // Wait for domain status LVC messages to flow into embedded TelemHistorian SQLite spool.
  EXPECT_TRUE(WaitUntil(
      [&]() {
        host.TickDomainsOnce(0.05);
        return host.telem_historian()->SnapshotCounters().sqlite_rows_written >= 3U;
      },
      3000));

  muon::backbone::ControlClient rpc(*host.backbone_context(), host.rpc_endpoint());
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(1500);

  muon::v1::QueryRollupsRequest qreq;
  qreq.set_resolution("1m");
  const auto qres = rpc.call<muon::v1::QueryRollupsRequest, muon::v1::QueryRollupsResponse>(
      "muon.v1.TelemetryHistoryService", "QueryRollups", qreq, ropts);
  EXPECT_TRUE(qres.status.ok);
  EXPECT_TRUE(qres.reply.source() == "telem_historian_sqlite");
  EXPECT_TRUE(qres.reply.series_size() >= 1);

  rpc.stop();
  host.Stop();
  std::filesystem::remove_all(base);
  std::cout << "  [PASS] Inproc StationHost embedded TelemetryHistoryService.QueryRollups\n";
}

}  // namespace

int main() {
  TestZeroIoThreadInprocStationd();
  TestIpcStationHostAndMuonctlCli();
  TestStationHostEmbeddedTelemetryHistoryRpc();
  std::cout << "instrument.stationd_inproc_test PASS\n";
  return 0;
}
