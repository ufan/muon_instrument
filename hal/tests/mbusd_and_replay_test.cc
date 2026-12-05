#include "muon/hal/device_map.hh"
#include "muon/hal/mbusd_server.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/hal/trace_replay.hh"

#include <arpa/inet.h>
#include <modbus.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace {

std::string FindShentieDeviceMapPath() {
#ifdef MUON_INSTRUMENT_SOURCE_DIR
  return std::string(MUON_INSTRUMENT_SOURCE_DIR) + "/config/shentie_device_3/device_map.toml";
#else
  const char* candidates[] = {
      "config/shentie_device_3/device_map.toml",
      "../config/shentie_device_3/device_map.toml",
      "../../config/shentie_device_3/device_map.toml",
      "instrument/config/shentie_device_3/device_map.toml",
  };
  for (const char* c : candidates) {
    std::ifstream ifs(c);
    if (ifs.good()) return c;
  }
  return "config/shentie_device_3/device_map.toml";
#endif
}

// Covers requirement: instrument:FR-HAL-001 (per-machine device_map.toml parsing & validation)
void TestFrHal001DeviceMapParsing() {
  muon::hal::DeviceMap dmap{};
  std::string err;
  const std::string path = FindShentieDeviceMapPath();
  const bool ok = muon::hal::LoadDeviceMapFromTomlFile(path, dmap, err);
  if (!ok) {
    std::cerr << "LoadDeviceMapFromTomlFile(" << path << ") failed: " << err << "\n";
  }
  assert(ok);
  assert(dmap.schema_version == 1);
  assert(dmap.machine_id == "shentie-device-3");
  assert(dmap.buses.size() == 5U);
  assert(dmap.devices.size() == 9U);

  const auto* pwr_bus = dmap.FindBus("bus_pwr_rtu");
  assert(pwr_bus != nullptr);
  assert(pwr_bus->shared);
  assert(pwr_bus->mux_listen_uri == "tcp://127.0.0.1:15505");
  assert(pwr_bus->EffectiveClientUri() == "tcp://127.0.0.1:15505");

  const auto* mfc_bus = dmap.FindBus("bus_mfc_rtu");
  assert(mfc_bus != nullptr);
  assert(!mfc_bus->shared);
  assert(mfc_bus->EffectiveClientUri() == "rtu:///dev/ttyS1?baud=9600&parity=N&data=8&stop=1");

  const auto hv_devs = dmap.DevicesForDomain("hv");
  assert(hv_devs.size() == 1U);
  assert(hv_devs[0].unit_id == 8U);
  assert(hv_devs[0].bus_id == "bus_pwr_rtu");

  const auto box_vib_devs = dmap.DevicesForDomain("vibration/internal");
  assert(box_vib_devs.size() == 1U);
  assert(box_vib_devs[0].unit_id == 8U);
  assert(box_vib_devs[0].bus_id == "bus_box_tcp");

  const auto gas_devs = dmap.DevicesForDomain("gas");
  assert(gas_devs.size() == 2U);

  // Ensure retired uid=3 AC is absent.
  for (const auto& d : dmap.devices) {
    assert(d.unit_id != 3U);
  }

  // Round-trip through JSON serialization.
  const std::string json_str = muon::hal::SerializeDeviceMapToJson(dmap);
  muon::hal::DeviceMap roundtrip{};
  assert(muon::hal::LoadDeviceMapFromJsonString(json_str, roundtrip, err));
  assert(roundtrip.machine_id == dmap.machine_id);
  assert(roundtrip.devices.size() == dmap.devices.size());
}

// Covers requirement: instrument:FR-HAL-002 (muon_mbusd 2-lane write-priority preemption)
void TestFrHal002MbusdWritePriorityPreemption() {
  auto sim_bus = std::make_shared<muon::hal::SimModbusBus>(5);  // 5 ms per transaction
  sim_bus->SetHoldingRegisters(1U, 0U, {100U, 200U, 300U, 400U, 500U, 600U, 700U, 800U});

  muon::hal::MbusdConfig mcfg{};
  mcfg.listen_host = "127.0.0.1";
  mcfg.listen_port = 0U;
  mcfg.upstream_uri = "sim://test_preempt";
  mcfg.command_delay_ms = 2;
  mcfg.timeout_ms = 500;
  mcfg.max_consecutive_writes = 4;

  muon::hal::MbusdServer server(mcfg, nullptr, sim_bus);
  std::string err;
  assert(server.Start(err));
  const int port = static_cast<int>(server.bound_port());
  assert(port > 0);

  std::atomic<bool> stop_readers{false};
  std::atomic<int> active_readers_started{0};
  std::atomic<int> reader_errors{0};

  std::vector<std::thread> readers;
  for (int r = 0; r < 3; ++r) {
    readers.emplace_back([&]() {
      modbus_t* ctx = modbus_new_tcp("127.0.0.1", port);
      assert(ctx != nullptr);
      modbus_set_response_timeout(ctx, 2U, 0U);
      modbus_set_slave(ctx, 1);
      assert(modbus_connect(ctx) == 0);

      active_readers_started.fetch_add(1);
      std::uint16_t regs[8]{};
      while (!stop_readers.load()) {
        if (modbus_read_registers(ctx, 0, 8, regs) != 8) {
          reader_errors.fetch_add(1);
        }
      }
      modbus_close(ctx);
      modbus_free(ctx);
    });
  }

  while (active_readers_started.load() < 3) {
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }
  // Allow readers to saturate normal_reads queue.
  std::this_thread::sleep_for(std::chrono::milliseconds(25));

  modbus_t* wctx = modbus_new_tcp("127.0.0.1", port);
  assert(wctx != nullptr);
  modbus_set_response_timeout(wctx, 2U, 0U);
  modbus_set_slave(wctx, 8);
  assert(modbus_connect(wctx) == 0);

  double max_write_ms = 0.0;
  for (int w = 0; w < 6; ++w) {
    const auto t0 = std::chrono::steady_clock::now();
    const int rc = modbus_write_register(wctx, 42, static_cast<std::uint16_t>(1000 + w));
    const auto t1 = std::chrono::steady_clock::now();
    assert(rc == 1);
    const double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    if (ms > max_write_ms) max_write_ms = ms;
    std::this_thread::sleep_for(std::chrono::milliseconds(8));
  }

  modbus_close(wctx);
  modbus_free(wctx);

  stop_readers.store(true);
  for (auto& t : readers) {
    t.join();
  }

  const auto stats = server.GetStats();
  assert(reader_errors.load() == 0);
  assert(stats.writes_completed == 6U);
  assert(stats.reads_completed >= 5U);
  assert(stats.writes_preempted_reads >= 1U);
  assert(stats.upstream_errors == 0U);
  assert(max_write_ms < 250.0);
  assert(sim_bus->GetHoldingRegister(8U, 42U) == 1005U);

  server.Stop();
}

// Covers requirement: instrument:FR-HAL-003 (client SIGKILL/abrupt close mid-burst resilience)
void TestFrHal003MbusdAbruptDisconnectResilience() {
  auto sim_bus = std::make_shared<muon::hal::SimModbusBus>(5);
  sim_bus->SetHoldingRegister(5U, 0U, 245U);

  muon::hal::MbusdConfig mcfg{};
  mcfg.listen_host = "127.0.0.1";
  mcfg.listen_port = 0U;
  mcfg.upstream_uri = "sim://test_disconnect";
  mcfg.command_delay_ms = 3;

  muon::hal::MbusdServer server(mcfg, nullptr, sim_bus);
  std::string err;
  assert(server.Start(err));
  const int port = static_cast<int>(server.bound_port());

  // Open a raw TCP client, pipeline 10 MBAP read frames, then abruptly RST/close socket!
  const int raw_fd = ::socket(AF_INET, SOCK_STREAM, 0);
  assert(raw_fd >= 0);
  sockaddr_in sin{};
  sin.sin_family = AF_INET;
  sin.sin_port = htons(static_cast<std::uint16_t>(port));
  ::inet_pton(AF_INET, "127.0.0.1", &sin.sin_addr);
  assert(::connect(raw_fd, reinterpret_cast<sockaddr*>(&sin), sizeof(sin)) == 0);

  std::vector<std::uint8_t> burst;
  for (std::uint16_t tid = 1; tid <= 10; ++tid) {
    const std::uint8_t req[12] = {
        static_cast<std::uint8_t>((tid >> 8U) & 0xFFU),
        static_cast<std::uint8_t>(tid & 0xFFU),
        0x00U,
        0x00U,
        0x00U,
        0x06U,
        0x05U,  // unit 5
        0x03U,  // FC 03
        0x00U,
        0x00U,
        0x00U,
        0x01U,
    };
    burst.insert(burst.end(), req, req + sizeof(req));
  }
  assert(::send(raw_fd, burst.data(), burst.size(), MSG_NOSIGNAL) ==
         static_cast<ssize_t>(burst.size()));

  // Simulate SIGKILL abrupt RST while burst is in flight on MbusdServer.
  linger lg{};
  lg.l_onoff = 1;
  lg.l_linger = 0;
  (void)::setsockopt(raw_fd, SOL_SOCKET, SO_LINGER, &lg, sizeof(lg));
  ::close(raw_fd);

  // Verify healthy libmodbus client immediately operates without bus stall or error.
  modbus_t* ctx = modbus_new_tcp("127.0.0.1", port);
  assert(ctx != nullptr);
  modbus_set_response_timeout(ctx, 2U, 0U);
  modbus_set_slave(ctx, 5);
  assert(modbus_connect(ctx) == 0);

  for (int i = 0; i < 5; ++i) {
    std::uint16_t reg = 0U;
    assert(modbus_read_registers(ctx, 0, 1, &reg) == 1);
    assert(reg == 245U);
  }
  assert(modbus_write_register(ctx, 1, 550U) == 1);
  std::uint16_t check_reg = 0U;
  assert(modbus_read_registers(ctx, 1, 1, &check_reg) == 1);
  assert(check_reg == 550U);

  modbus_close(ctx);
  modbus_free(ctx);

  const auto stats = server.GetStats();
  assert(stats.client_disconnects >= 1U);
  server.Stop();
}

// Covers requirement: instrument:FR-HAL-004 (BJT->UTC ns conversion & 55-col shentie CSV replay)
void TestFrHal004BjtTimestampAndShentieCsvReplay() {
  const auto bjt_ns = muon::hal::ParseUtcNsFromBjtDatetime("2026-06-14 12:00:00");
  assert(bjt_ns.has_value());
  assert(*bjt_ns == 1781409600000000000ULL);
  assert(muon::hal::FormatUtcNsAsIso8601(*bjt_ns) == "2026-06-14T04:00:00Z");

  const auto iso_ns = muon::hal::ParseUtcNsFromIso8601("2026-06-14T04:00:00Z");
  assert(iso_ns.has_value());
  assert(*iso_ns == 1781409600000000000ULL);

  const std::string csv_path =
      "/tmp/muon_shentie_trace_test_" + std::to_string(::getpid()) + ".csv";
  {
    std::ofstream ofs(csv_path);
    assert(ofs.is_open());
    ofs << "id,device_id,time,tempture,humidity,box_tempture,box_humidity,"
        << "flow,flow_set,flow_2,flow_sum,pressure,flow_switch,flow_valve,"
        << "angle_x,angle_y,angle_z,"
        << "vibrate_ax,vibrate_ay,vibrate_az,vibrate_vx,vibrate_vy,vibrate_vz,"
        << "vibrate_dx,vibrate_dy,vibrate_dz,vibrate_hzx,vibrate_hzy,vibrate_hzz,"
        << "box_vibrate_ax,box_vibrate_ay,box_vibrate_az,box_vibrate_vx,box_vibrate_vy,"
        << "box_vibrate_vz,box_vibrate_dx,box_vibrate_dy,box_vibrate_dz,"
        << "box_vibrate_hzx,box_vibrate_hzy,box_vibrate_hzz,"
        << "hv_1_v_measure,hv_1_i_measure,hv_2_v_measure,hv_2_i_measure,"
        << "hv_3_v_measure,hv_3_i_measure,hv_4_v_measure,hv_4_i_measure,"
        << "air_tempture,air_humidity,air_status,SHIELD_STATE,ring_number,chainage_m\n";

    ofs << "1,3,2026-06-14 12:00:00,28.5,82.0,34.2,41.5,"
        << "30.0,30.0,29.4,1200.5,0.22,1,1,"
        << "0.12,-0.08,15.3,"
        << "0.02,0.03,0.15,200,300,600,10,12,25,32.5,33.0,45.2,"
        << "0.01,0.01,0.04,50,50,120,2,2,5,18.0,19.0,22.4,"
        << "520.0,12.5,520.1,11.8,519.9,13.1,850.0,4.2,"
        << "NULL,NULL,NULL,停止,412,618.0\n";

    ofs << "2,3,2026-06-14 12:00:01,28.6,82.5,34.4,41.6,"
        << "30.1,30.0,29.5,1201.0,0.25,1,1,"
        << "0.14,-0.09,15.3,"
        << "0.08,0.09,0.45,800,900,1800,35,40,85,48.0,50.0,62.5,"
        << "0.02,0.03,0.11,150,180,350,6,7,14,24.0,25.0,31.0,"
        << "520.0,15.2,520.0,14.9,520.0,16.0,850.0,5.0,"
        << "NULL,NULL,NULL,掘进,413,619.5\n";
  }

  std::vector<muon::hal::HistoricalStationFrame> frames;
  std::string err;
  assert(muon::hal::LoadShentieCsvTrace(csv_path, frames, err));

  // Verify default 0.01 velocity_scale converts raw WTVB01 counts (200 -> 2.00 mm/s) (P1-5).
  assert(frames.size() == 2U);
  assert(std::abs(frames[0].vib_external.vel_mm_s.x - 2.0) < 1e-6);
  assert(std::abs(frames[0].vib_internal.vel_mm_s.z - 1.2) < 1e-6);

  // Verify custom pose_axis_map & sign remapping (P1-6).
  muon::hal::TraceLoadOptions remap_opts{};
  remap_opts.pose_axis_map = {1, 0, 2};
  remap_opts.pose_axis_sign = {-1.0, 1.0, 1.0};
  std::vector<muon::hal::HistoricalStationFrame> remapped;
  assert(muon::hal::LoadShentieCsvTrace(csv_path, remapped, err, remap_opts));
  assert(std::abs(remapped[0].pose_roll_deg - 0.08) < 1e-6);
  assert(std::abs(remapped[0].pose_pitch_deg - 0.12) < 1e-6);
  std::remove(csv_path.c_str());

  assert(frames[0].event_time_utc_ns == 1781409600000000000ULL);
  assert(std::abs(frames[0].env_internal_temp_c - 34.2) < 1e-6);
  assert(std::abs(frames[0].env_external_rh - 82.0) < 1e-6);
  assert(std::abs(frames[0].hv_v[0] - 520.0) < 1e-6);
  assert(std::abs(frames[0].hv_v[3] - 850.0) < 1e-6);
  assert(std::abs(frames[0].flow_out_sccm - 29.4) < 1e-6);
  assert(frames[0].tbm_shield_state.has_value() && *frames[0].tbm_shield_state == "停止");
  assert(frames[0].tbm_ring_no.has_value() && *frames[0].tbm_ring_no == 412);

  // Recorded clock mode (default)
  muon::hal::TraceReplayCursor cursor(frames, 60.0);
  assert(cursor.size() == 2U);
  assert(cursor.current_index() == 0U);
  assert(cursor.StepByNs(1000000000ULL));
  assert(cursor.current_index() == 1U);
  const auto cur = cursor.CurrentFrame();
  assert(cur.has_value());
  assert(cur->event_time_utc_ns == 1781409601000000000ULL);
  assert(cur->tbm_shield_state.has_value() && *cur->tbm_shield_state == "掘进");
  assert(cur->tbm_ring_no.has_value() && *cur->tbm_ring_no == 413);

  // Rebased clock mode (P1-1): rebases all frame timestamps onto a single station origin!
  constexpr std::uint64_t kOrigin = 1800000000000000000ULL;
  muon::hal::TraceReplayCursor rebased(frames, 1.0, muon::hal::ReplayClockMode::kRebased, kOrigin);
  assert(rebased.CurrentFrame()->event_time_utc_ns == kOrigin);
  assert(rebased.StepByNs(1000000000ULL));
  assert(rebased.CurrentFrame()->event_time_utc_ns == kOrigin + 1000000000ULL);
}

}  // namespace

int main() {
  TestFrHal001DeviceMapParsing();
  TestFrHal002MbusdWritePriorityPreemption();
  TestFrHal003MbusdAbruptDisconnectResilience();
  TestFrHal004BjtTimestampAndShentieCsvReplay();
  std::cout << "All hal mbusd & trace replay tests passed.\n";
  return 0;
}
