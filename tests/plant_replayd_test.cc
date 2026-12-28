#include <sys/socket.h>
#include <sys/types.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cstdio>
#include <cstdlib>

#ifndef MUON_TEST_ASSERT
#define MUON_TEST_ASSERT(cond)                                                  \
  do {                                                                          \
    if (!(cond)) {                                                              \
      std::fprintf(stderr, "ASSERT FAILED [%s:%d]: %s\n", __FILE__, __LINE__,   \
                   #cond);                                                      \
      std::abort();                                                             \
    }                                                                           \
  } while (false)
#endif
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <nlohmann/json.hpp>

#include "muon/backbone/backbone.hh"
#include "muon/domains/gen1_modbus_adapters.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/v1/common.pb.h"
#include "muon/v1/daq.pb.h"
#include "muon/v1/instrument.pb.h"
#include "muon/v1/regime.pb.h"

namespace {

namespace fs = std::filesystem;
using Json = nlohmann::json;

struct ScopedDir {
  fs::path path;
  explicit ScopedDir(fs::path p) : path(std::move(p)) { fs::create_directories(path); }
  ~ScopedDir() {
    std::error_code ec;
    fs::remove_all(path, ec);
  }
};

struct ChildGuard {
  pid_t pid{-1};
  ~ChildGuard() { Stop(); }
  void Stop() {
    if (pid > 0) {
      ::kill(pid, SIGTERM);
      int st = 0;
      for (int i = 0; i < 40; ++i) {
        if (::waitpid(pid, &st, WNOHANG) == pid) {
          pid = -1;
          return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
      }
      ::kill(pid, SIGKILL);
      (void)::waitpid(pid, &st, 0);
      pid = -1;
    }
  }
};

}  // namespace

int main() {
  const fs::path tmp_dir =
      fs::temp_directory_path() / ("muon_plant_replayd_test_" + std::to_string(::getpid()));
  ScopedDir cleanup_dir(tmp_dir);

  const fs::path unix_sock = tmp_dir / "stream.sock";
  const fs::path ready_json = tmp_dir / "ready.json";
  const std::string daq_ep_str = "ipc://" + (tmp_dir / "mock_daq.ipc").string();
  const std::string regime_ep_str = "ipc://" + (tmp_dir / "mock_regime.ipc").string();
  const std::string replay_rpc_ep = "ipc://" + (tmp_dir / "plant_replay.ipc").string();

  // Fork child daemon BEFORE creating BackboneContext / ZeroMQ threads in parent.
  ChildGuard child;
  const pid_t pid = ::fork();
  MUON_TEST_ASSERT(pid >= 0);
  if (pid == 0) {
    const std::string bin = MUON_PLANT_REPLAYD_BIN;
    const std::string sock_s = unix_sock.string();
    const std::string ready_s = ready_json.string();
    ::execl(bin.c_str(), bin.c_str(),
            "--listen-host", "127.0.0.1",
            "--port-pwr", "0",
            "--port-box", "0",
            "--port-mfc", "0",
            "--port-ext", "0",
            "--port-usrio", "0",
            "--control-endpoint", replay_rpc_ep.c_str(),
            "--daq-replay-control", daq_ep_str.c_str(),
            "--regime-control", regime_ep_str.c_str(),
            "--stream-socket", sock_s.c_str(),
            "--clock", "rebased",
            "--speedup", "10",
            "--tick-ms", "40",
            "--ready-file", ready_s.c_str(),
            "--quiet",
            static_cast<char*>(nullptr));
    _exit(127);
  }
  child.pid = pid;

  // Mock DAQ ReplayService & RegimeService endpoints to verify synchronized control & TBM push.
  muon::backbone::BackboneContext ctx(1);
  muon::backbone::ControlNodeHost host(ctx);
  auto& mock_daq_ep = host.add_endpoint("mock_daq", daq_ep_str);
  auto& mock_regime_ep = host.add_endpoint("mock_regime", regime_ep_str);

  std::atomic<int> daq_pause{0};
  std::atomic<int> daq_resume{0};
  std::atomic<int> daq_speedup{0};
  std::atomic<int> regime_ingests{0};
  std::mutex tbm_mu;
  std::string last_shield_state;
  std::int64_t last_ring_no = -1;

  mock_daq_ep.register_handler<muon::v1::GetStatusRequest, muon::v1::ReplayStatus>(
      "replay", "GetReplayStatus",
      [](const muon::backbone::ControlContext&, const muon::v1::GetStatusRequest&,
         muon::v1::ReplayStatus& rep) {
        rep.set_frames_published(77ULL);
        return muon::backbone::ControlStatus::Ok();
      });
  mock_daq_ep.register_handler<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
      "replay", "Pause",
      [&](const muon::backbone::ControlContext&, const muon::v1::ReplaySimpleRequest&,
          muon::v1::CommandResponse& rep) {
        daq_pause.fetch_add(1, std::memory_order_relaxed);
        rep.set_accepted(true);
        return muon::backbone::ControlStatus::Ok();
      });
  mock_daq_ep.register_handler<muon::v1::ReplaySimpleRequest, muon::v1::CommandResponse>(
      "replay", "Resume",
      [&](const muon::backbone::ControlContext&, const muon::v1::ReplaySimpleRequest&,
          muon::v1::CommandResponse& rep) {
        daq_resume.fetch_add(1, std::memory_order_relaxed);
        rep.set_accepted(true);
        return muon::backbone::ControlStatus::Ok();
      });
  mock_daq_ep.register_handler<muon::v1::ReplaySpeedupRequest, muon::v1::CommandResponse>(
      "replay", "SetSpeedup",
      [&](const muon::backbone::ControlContext&, const muon::v1::ReplaySpeedupRequest&,
          muon::v1::CommandResponse& rep) {
        daq_speedup.fetch_add(1, std::memory_order_relaxed);
        rep.set_accepted(true);
        return muon::backbone::ControlStatus::Ok();
      });

  mock_regime_ep.register_handler<muon::v1::IngestObservationsRequest,
                                  muon::v1::IngestObservationsResponse>(
      "regime", "IngestObservations",
      [&](const muon::backbone::ControlContext&, const muon::v1::IngestObservationsRequest& req,
          muon::v1::IngestObservationsResponse& rep) {
        std::lock_guard<std::mutex> lk(tbm_mu);
        for (const auto& o : req.observations()) {
          if (o.has_tbm()) {
            last_shield_state = o.tbm().shield_state();
            if (o.tbm().has_ring_no()) last_ring_no = o.tbm().ring_no();
            regime_ingests.fetch_add(1, std::memory_order_relaxed);
          }
        }
        rep.set_accepted(true);
        rep.set_ingested_count(static_cast<std::uint32_t>(req.observations_size()));
        return muon::backbone::ControlStatus::Ok();
      });

  host.start_all();

  Json ready;
  for (int i = 0; i < 100; ++i) {
    if (fs::exists(ready_json) && fs::exists(unix_sock)) {
      std::ifstream ifs(ready_json);
      ready = Json::parse(ifs, nullptr, false);
      if (ready.is_object() && ready.contains("port_pwr")) break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  MUON_TEST_ASSERT(ready.is_object() && ready.contains("port_pwr"));

  const int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
  MUON_TEST_ASSERT(fd >= 0);
  struct sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  std::strncpy(addr.sun_path, unix_sock.c_str(), sizeof(addr.sun_path) - 1U);
  int conn_rc = -1;
  for (int i = 0; i < 40; ++i) {
    conn_rc = ::connect(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr));
    if (conn_rc == 0) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(25));
  }
  MUON_TEST_ASSERT(conn_rc == 0);

  const std::uint64_t t0_ns = 1781400000ULL * 1000000000ULL;
  const std::uint64_t t1_ns = t0_ns + 500000000ULL;
  const std::string payload =
      Json({{"type", "window_meta"}, {"start_utc_ns", t0_ns}, {"end_utc_ns", t1_ns}}).dump() + "\n" +
      Json({{"type", "sensor"},
            {"event_time_utc_ns", t0_ns},
            {"hv_v", {515.5, 516.0, 517.5, 830.0}},
            {"hv_i_na", {11.0, 12.0, 13.0, 4.5}},
            {"flow_in_sccm", 24.5},
            {"flow_set_sccm", 25.0},
            {"flow_out_sccm", 24.0},
            {"flow_sum_sccm", 1234.5},
            {"box_pressure_kpa", 0.35},
            {"mfc_open", true},
            {"outlet_valve_open", true},
            {"env_internal_temp_c", 23.25},
            {"env_internal_rh", 41.5},
            {"env_external_temp_c", 31.75},
            {"env_external_rh", 78.25},
            {"pose_roll_deg", 0.68},
            {"pose_pitch_deg", 32.44},
            {"pose_yaw_deg", 12.5},
            {"vib_internal", {{"accel_g", {0.01, 0.02, 0.99}}, {"vel_mm_s", {0.25, 0.30, 0.45}}}},
            {"vib_external", {{"accel_g", {0.05, 0.06, 1.02}}, {"vel_mm_s", {1.50, 2.20, 3.10}}}}})
          .dump() + "\n" +
      Json({{"type", "tbm"},
            {"event_time_utc_ns", t0_ns},
            {"source_id", "detector_api"},
            {"payload", {{"SHIELD_STATE", "掘进"}, {"ring_no", 1367}, {"chainage_m", 618.2}}}})
          .dump() + "\n" +
      Json({{"type", "sensor"},
            {"event_time_utc_ns", t1_ns},
            {"hv_v", {525.0, 525.5, 526.0, 845.0}},
            {"hv_i_na", {14.0, 15.0, 16.0, 5.0}},
            {"flow_in_sccm", 30.0},
            {"flow_set_sccm", 30.0},
            {"flow_out_sccm", 29.0},
            {"flow_sum_sccm", 1250.0},
            {"box_pressure_kpa", 0.40},
            {"mfc_open", true},
            {"outlet_valve_open", true},
            {"env_internal_temp_c", 24.5},
            {"env_internal_rh", 42.0},
            {"env_external_temp_c", 32.5},
            {"env_external_rh", 79.0},
            {"pose_roll_deg", 0.72},
            {"pose_pitch_deg", 32.50},
            {"pose_yaw_deg", 12.6},
            {"vib_internal", {{"accel_g", {0.02, 0.03, 1.00}}, {"vel_mm_s", {0.35, 0.40, 0.55}}}},
            {"vib_external", {{"accel_g", {0.08, 0.09, 1.04}}, {"vel_mm_s", {1.85, 2.40, 3.30}}}}})
          .dump() + "\n";

  const ssize_t wn = ::write(fd, payload.data(), payload.size());
  MUON_TEST_ASSERT(wn == static_cast<ssize_t>(payload.size()));

  const std::string pwr_uri = "tcp://127.0.0.1:" + std::to_string(ready["port_pwr"].get<int>());
  const std::string box_uri = "tcp://127.0.0.1:" + std::to_string(ready["port_box"].get<int>());
  const std::string mfc_uri = "tcp://127.0.0.1:" + std::to_string(ready["port_mfc"].get<int>());
  const std::string ext_uri = "tcp://127.0.0.1:" + std::to_string(ready["port_ext"].get<int>());
  const std::string usrio_uri = "tcp://127.0.0.1:" + std::to_string(ready["port_usrio"].get<int>());
  const std::string replay_rpc_uri = ready["rpc_endpoint"].get<std::string>();

  muon::backbone::ControlClient rpc(ctx, replay_rpc_uri);
  muon::backbone::ControlCallOptions ropts{};
  ropts.timeout = std::chrono::milliseconds(1500);

  // Wait for both streamed frames and TBM forward to land.
  for (int i = 0; i < 60; ++i) {
    muon::v1::GetStatusRequest greq;
    const auto sr = rpc.call<muon::v1::GetStatusRequest, muon::v1::ScenarioReplayStatus>(
        "scenario_replay", "GetStatus", greq, ropts);
    if (sr.status.ok && sr.reply.sensor_frames() >= 2U && regime_ingests.load() >= 1) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  MUON_TEST_ASSERT(regime_ingests.load() >= 1);
  {
    std::lock_guard<std::mutex> lk(tbm_mu);
    MUON_TEST_ASSERT(last_shield_state == "掘进");
    MUON_TEST_ASSERT(last_ring_no == 1367);
  }

  std::string err;
  muon::domains::Gen1HvModbusAdapter hv_ad(
      std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(pwr_uri, 1000)), 8U);
  muon::domains::HvPlantInputs hvin{};
  MUON_TEST_ASSERT(hv_ad.PollInputs(hvin, err));
  MUON_TEST_ASSERT(std::abs(hvin.voltage_v[0] - 525.0) < 0.2);
  MUON_TEST_ASSERT(std::abs(hvin.voltage_v[3] - 845.0) < 0.2);

  muon::domains::Gen1EnvModbusAdapter env_box_ad(
      std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(box_uri, 1000)), 5U,
      "gen1_env_float100");
  muon::domains::EnvPlantInputs ebox{};
  MUON_TEST_ASSERT(env_box_ad.PollInputs(ebox, err));
  MUON_TEST_ASSERT(std::abs(ebox.temperature_c - 24.5) < 1e-3);
  MUON_TEST_ASSERT(std::abs(ebox.humidity_rh - 42.0) < 1e-3);

  muon::domains::Gen1EnvModbusAdapter env_ext_ad(
      std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(ext_uri, 1000)), 6U,
      "gen1_env_float100");
  muon::domains::EnvPlantInputs eext{};
  MUON_TEST_ASSERT(env_ext_ad.PollInputs(eext, err));
  MUON_TEST_ASSERT(std::abs(eext.temperature_c - 32.5) < 1e-3);

  muon::domains::Gen1GasModbusAdapter gas_ad(
      std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(mfc_uri, 1000)), 4U,
      std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(usrio_uri, 1000)), 10U,
      0.63);
  muon::domains::GasPlantInputs gpin{};
  MUON_TEST_ASSERT(gas_ad.PollInputs(gpin, err));
  MUON_TEST_ASSERT(std::abs(gpin.flow_in_sccm - 30.0) < 0.1);
  MUON_TEST_ASSERT(std::abs(gpin.flow_out_sccm - 29.0) < 0.2);

  muon::domains::Gen1PoseModbusAdapter pose_ad(
      std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(box_uri, 1000)), 7U);
  muon::domains::PosePlantInputs ppin{};
  MUON_TEST_ASSERT(pose_ad.PollInputs(ppin, err));
  MUON_TEST_ASSERT(std::abs(ppin.raw_pitch_deg - 32.50) < 0.05);

  muon::domains::Gen1VibrationModbusAdapter vib_ext_ad(
      std::shared_ptr<muon::hal::IModbusClient>(muon::hal::MakeModbusClient(ext_uri, 1000)), 9U,
      0.01);
  muon::domains::VibrationPlantInputs vpin{};
  MUON_TEST_ASSERT(vib_ext_ad.PollInputs(vpin, err));
  MUON_TEST_ASSERT(std::abs(vpin.vel_mm_s.x - 1.85) < 0.02);

  // Verify ScenarioReplayService pause / set_speedup / resume mirrored to daq mock
  {
    muon::v1::ScenarioReplayControlRequest creq;
    creq.set_action("pause");
    const auto r1 = rpc.call<muon::v1::ScenarioReplayControlRequest, muon::v1::ScenarioReplayStatus>(
        "scenario_replay", "Control", creq, ropts);
    MUON_TEST_ASSERT(r1.status.ok && r1.reply.paused() && r1.reply.daq_frames() == 77ULL);

    creq.set_action("set_speedup");
    creq.set_speedup(25.0);
    const auto r2 = rpc.call<muon::v1::ScenarioReplayControlRequest, muon::v1::ScenarioReplayStatus>(
        "scenario_replay", "Control", creq, ropts);
    MUON_TEST_ASSERT(r2.status.ok && std::abs(r2.reply.speedup() - 25.0) < 1e-6);

    creq.set_action("resume");
    const auto r3 = rpc.call<muon::v1::ScenarioReplayControlRequest, muon::v1::ScenarioReplayStatus>(
        "scenario_replay", "Control", creq, ropts);
    MUON_TEST_ASSERT(r3.status.ok && !r3.reply.paused());
  }
  MUON_TEST_ASSERT(daq_pause.load() == 1 && daq_speedup.load() == 1 && daq_resume.load() == 1);

  ::close(fd);
  child.Stop();
  host.stop_all();
  ctx.shutdown();
  std::cout << "muon_plant_replayd Modbus-TCP + JSONL + ScenarioReplay E2E test passed.\n";
  return 0;
}
