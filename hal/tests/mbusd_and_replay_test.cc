#include "muon/hal/device_map.hh"
#include "muon/hal/mbusd_server.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/hal/trace_replay.hh"

#include <arpa/inet.h>
#include <modbus.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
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
#include <cstdio>
#include <cstring>
#include <filesystem>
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
  MUON_TEST_ASSERT(ok);
  MUON_TEST_ASSERT(dmap.schema_version == 1);
  MUON_TEST_ASSERT(dmap.machine_id == "shentie-device-3");
  MUON_TEST_ASSERT(dmap.buses.size() == 5U);
  MUON_TEST_ASSERT(dmap.devices.size() == 9U);

  const auto* pwr_bus = dmap.FindBus("bus_pwr_rtu");
  MUON_TEST_ASSERT(pwr_bus != nullptr);
  MUON_TEST_ASSERT(pwr_bus->shared);
  MUON_TEST_ASSERT(pwr_bus->mux_listen_uri == "tcp://127.0.0.1:15505");
  MUON_TEST_ASSERT(pwr_bus->EffectiveClientUri() == "tcp://127.0.0.1:15505");

  const auto* mfc_bus = dmap.FindBus("bus_mfc_rtu");
  MUON_TEST_ASSERT(mfc_bus != nullptr);
  MUON_TEST_ASSERT(!mfc_bus->shared);
  MUON_TEST_ASSERT(mfc_bus->EffectiveClientUri() == "rtu:///dev/ttyS1?baud=9600&parity=N&data=8&stop=1");

  const auto hv_devs = dmap.DevicesForDomain("hv");
  MUON_TEST_ASSERT(hv_devs.size() == 1U);
  MUON_TEST_ASSERT(hv_devs[0].unit_id == 8U);
  MUON_TEST_ASSERT(hv_devs[0].bus_id == "bus_pwr_rtu");

  const auto box_vib_devs = dmap.DevicesForDomain("vibration/internal");
  MUON_TEST_ASSERT(box_vib_devs.size() == 1U);
  MUON_TEST_ASSERT(box_vib_devs[0].unit_id == 8U);
  MUON_TEST_ASSERT(box_vib_devs[0].bus_id == "bus_box_tcp");

  // Also validate jw-muon-150test device_map.toml (HV1 /dev/ttyS0 uid=12 + LV 192.168.0.7:1330 uid=1)
  {
    const std::string p150 =
        std::string(MUON_INSTRUMENT_SOURCE_DIR) + "/config/muon_150test/device_map.toml";
    muon::hal::DeviceMap d150{};
    std::string err150;
    const bool ok150 = muon::hal::LoadDeviceMapFromTomlFile(p150, d150, err150);
    if (!ok150) {
      std::cerr << "LoadDeviceMapFromTomlFile(" << p150 << ") failed: " << err150 << "\n";
    }
    MUON_TEST_ASSERT(ok150);
    MUON_TEST_ASSERT(d150.machine_id == "jw-muon-150test");
    const auto hv1 = d150.DevicesForDomain("hv");
    MUON_TEST_ASSERT(hv1.size() == 1U && hv1[0].unit_id == 12U && hv1[0].bus_id == "bus_hv1_rtu");
    const auto lv1 = d150.DevicesForDomain("lv");
    MUON_TEST_ASSERT(lv1.size() == 1U && lv1[0].unit_id == 1U && lv1[0].bus_id == "bus_lv_tcp");
  }

  const auto env_int_devs = dmap.DevicesForDomain("env/internal");
  MUON_TEST_ASSERT(env_int_devs.size() == 1U);
  MUON_TEST_ASSERT(env_int_devs[0].unit_id == 5U);
  MUON_TEST_ASSERT(env_int_devs[0].driver_model == "gen1_env_float100");

  const auto env_ext_devs = dmap.DevicesForDomain("env/external");
  MUON_TEST_ASSERT(env_ext_devs.size() == 1U);
  MUON_TEST_ASSERT(env_ext_devs[0].unit_id == 6U);
  MUON_TEST_ASSERT(env_ext_devs[0].driver_model == "gen1_env_float100");

  const auto gas_devs = dmap.DevicesForDomain("gas");
  MUON_TEST_ASSERT(gas_devs.size() == 2U);

  // Ensure retired uid=3 AC is absent.
  for (const auto& d : dmap.devices) {
    MUON_TEST_ASSERT(d.unit_id != 3U);
  }

  // Round-trip through JSON serialization.
  const std::string json_str = muon::hal::SerializeDeviceMapToJson(dmap);
  muon::hal::DeviceMap roundtrip{};
  MUON_TEST_ASSERT(muon::hal::LoadDeviceMapFromJsonString(json_str, roundtrip, err));
  MUON_TEST_ASSERT(roundtrip.machine_id == dmap.machine_id);
  MUON_TEST_ASSERT(roundtrip.devices.size() == dmap.devices.size());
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
  MUON_TEST_ASSERT(server.Start(err));
  const int port = static_cast<int>(server.bound_port());
  MUON_TEST_ASSERT(port > 0);

  std::atomic<bool> stop_readers{false};
  std::atomic<int> active_readers_started{0};
  std::atomic<int> reader_errors{0};

  std::vector<std::thread> readers;
  for (int r = 0; r < 3; ++r) {
    readers.emplace_back([&]() {
      modbus_t* ctx = modbus_new_tcp("127.0.0.1", port);
      MUON_TEST_ASSERT(ctx != nullptr);
      modbus_set_response_timeout(ctx, 2U, 0U);
      modbus_set_slave(ctx, 1);
      MUON_TEST_ASSERT(modbus_connect(ctx) == 0);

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
  MUON_TEST_ASSERT(wctx != nullptr);
  modbus_set_response_timeout(wctx, 2U, 0U);
  modbus_set_slave(wctx, 8);
  MUON_TEST_ASSERT(modbus_connect(wctx) == 0);

  double max_write_ms = 0.0;
  for (int w = 0; w < 6; ++w) {
    const auto t0 = std::chrono::steady_clock::now();
    const int rc = modbus_write_register(wctx, 42, static_cast<std::uint16_t>(1000 + w));
    const auto t1 = std::chrono::steady_clock::now();
    MUON_TEST_ASSERT(rc == 1);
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
  MUON_TEST_ASSERT(reader_errors.load() == 0);
  MUON_TEST_ASSERT(stats.writes_completed == 6U);
  MUON_TEST_ASSERT(stats.reads_completed >= 5U);
  MUON_TEST_ASSERT(stats.writes_preempted_reads >= 1U);
  MUON_TEST_ASSERT(stats.upstream_errors == 0U);
  MUON_TEST_ASSERT(max_write_ms < 250.0);
  MUON_TEST_ASSERT(sim_bus->GetHoldingRegister(8U, 42U) == 1005U);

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
  MUON_TEST_ASSERT(server.Start(err));
  const int port = static_cast<int>(server.bound_port());

  // Open a raw TCP client, pipeline 10 MBAP read frames, then abruptly RST/close socket!
  const int raw_fd = ::socket(AF_INET, SOCK_STREAM, 0);
  MUON_TEST_ASSERT(raw_fd >= 0);
  sockaddr_in sin{};
  sin.sin_family = AF_INET;
  sin.sin_port = htons(static_cast<std::uint16_t>(port));
  ::inet_pton(AF_INET, "127.0.0.1", &sin.sin_addr);
  MUON_TEST_ASSERT(::connect(raw_fd, reinterpret_cast<sockaddr*>(&sin), sizeof(sin)) == 0);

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
  MUON_TEST_ASSERT(::send(raw_fd, burst.data(), burst.size(), MSG_NOSIGNAL) ==
         static_cast<ssize_t>(burst.size()));

  // Simulate SIGKILL abrupt RST while burst is in flight on MbusdServer.
  linger lg{};
  lg.l_onoff = 1;
  lg.l_linger = 0;
  (void)::setsockopt(raw_fd, SOL_SOCKET, SO_LINGER, &lg, sizeof(lg));
  ::close(raw_fd);

  // Verify healthy libmodbus client immediately operates without bus stall or error.
  modbus_t* ctx = modbus_new_tcp("127.0.0.1", port);
  MUON_TEST_ASSERT(ctx != nullptr);
  modbus_set_response_timeout(ctx, 2U, 0U);
  modbus_set_slave(ctx, 5);
  MUON_TEST_ASSERT(modbus_connect(ctx) == 0);

  for (int i = 0; i < 5; ++i) {
    std::uint16_t reg = 0U;
    MUON_TEST_ASSERT(modbus_read_registers(ctx, 0, 1, &reg) == 1);
    MUON_TEST_ASSERT(reg == 245U);
  }
  MUON_TEST_ASSERT(modbus_write_register(ctx, 1, 550U) == 1);
  std::uint16_t check_reg = 0U;
  MUON_TEST_ASSERT(modbus_read_registers(ctx, 1, 1, &check_reg) == 1);
  MUON_TEST_ASSERT(check_reg == 550U);

  modbus_close(ctx);
  modbus_free(ctx);

  const auto stats = server.GetStats();
  MUON_TEST_ASSERT(stats.client_disconnects >= 1U);
  server.Stop();
}

// Covers requirement: instrument:FR-HAL-004 (BJT->UTC ns conversion & 55-col shentie CSV replay)
void TestFrHal004BjtTimestampAndShentieCsvReplay() {
  const auto bjt_ns = muon::hal::ParseUtcNsFromBjtDatetime("2026-06-14 12:00:00");
  MUON_TEST_ASSERT(bjt_ns.has_value());
  MUON_TEST_ASSERT(*bjt_ns == 1781409600000000000ULL);
  MUON_TEST_ASSERT(muon::hal::FormatUtcNsAsIso8601(*bjt_ns) == "2026-06-14T04:00:00Z");

  const auto iso_ns = muon::hal::ParseUtcNsFromIso8601("2026-06-14T04:00:00Z");
  MUON_TEST_ASSERT(iso_ns.has_value());
  MUON_TEST_ASSERT(*iso_ns == 1781409600000000000ULL);

  const std::string csv_path =
      "/tmp/muon_shentie_trace_test_" + std::to_string(::getpid()) + ".csv";
  {
    std::ofstream ofs(csv_path);
    MUON_TEST_ASSERT(ofs.is_open());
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
  MUON_TEST_ASSERT(muon::hal::LoadShentieCsvTrace(csv_path, frames, err));

  // Verify default 0.01 velocity_scale converts raw WTVB01 counts (200 -> 2.00 mm/s) (P1-5).
  MUON_TEST_ASSERT(frames.size() == 2U);
  MUON_TEST_ASSERT(std::abs(frames[0].vib_external.vel_mm_s.x - 2.0) < 1e-6);
  MUON_TEST_ASSERT(std::abs(frames[0].vib_internal.vel_mm_s.z - 1.2) < 1e-6);

  // Verify custom pose_axis_map & sign remapping (P1-6).
  muon::hal::TraceLoadOptions remap_opts{};
  remap_opts.pose_axis_map = {1, 0, 2};
  remap_opts.pose_axis_sign = {-1.0, 1.0, 1.0};
  std::vector<muon::hal::HistoricalStationFrame> remapped;
  MUON_TEST_ASSERT(muon::hal::LoadShentieCsvTrace(csv_path, remapped, err, remap_opts));
  MUON_TEST_ASSERT(std::abs(remapped[0].pose_roll_deg - 0.08) < 1e-6);
  MUON_TEST_ASSERT(std::abs(remapped[0].pose_pitch_deg - 0.12) < 1e-6);
  std::remove(csv_path.c_str());

  MUON_TEST_ASSERT(frames[0].event_time_utc_ns == 1781409600000000000ULL);
  MUON_TEST_ASSERT(std::abs(frames[0].env_internal_temp_c - 34.2) < 1e-6);
  MUON_TEST_ASSERT(std::abs(frames[0].env_external_rh - 82.0) < 1e-6);
  MUON_TEST_ASSERT(std::abs(frames[0].hv_v[0] - 520.0) < 1e-6);
  MUON_TEST_ASSERT(std::abs(frames[0].hv_v[3] - 850.0) < 1e-6);
  MUON_TEST_ASSERT(std::abs(frames[0].flow_out_sccm - 29.4) < 1e-6);
  MUON_TEST_ASSERT(frames[0].tbm_shield_state.has_value() && *frames[0].tbm_shield_state == "停止");
  MUON_TEST_ASSERT(frames[0].tbm_ring_no.has_value() && *frames[0].tbm_ring_no == 412);

  // Recorded clock mode (default)
  muon::hal::TraceReplayCursor cursor(frames, 60.0);
  MUON_TEST_ASSERT(cursor.size() == 2U);
  MUON_TEST_ASSERT(cursor.current_index() == 0U);
  MUON_TEST_ASSERT(cursor.StepByNs(1000000000ULL));
  MUON_TEST_ASSERT(cursor.current_index() == 1U);
  const auto cur = cursor.CurrentFrame();
  MUON_TEST_ASSERT(cur.has_value());
  MUON_TEST_ASSERT(cur->event_time_utc_ns == 1781409601000000000ULL);
  MUON_TEST_ASSERT(cur->tbm_shield_state.has_value() && *cur->tbm_shield_state == "掘进");
  MUON_TEST_ASSERT(cur->tbm_ring_no.has_value() && *cur->tbm_ring_no == 413);

  // Rebased clock mode (P1-1): rebases all frame timestamps onto a single station origin!
  constexpr std::uint64_t kOrigin = 1800000000000000000ULL;
  muon::hal::TraceReplayCursor rebased(frames, 1.0, muon::hal::ReplayClockMode::kRebased, kOrigin);
  MUON_TEST_ASSERT(rebased.CurrentFrame()->event_time_utc_ns == kOrigin);
  MUON_TEST_ASSERT(rebased.StepByNs(1000000000ULL));
  MUON_TEST_ASSERT(rebased.CurrentFrame()->event_time_utc_ns == kOrigin + 1000000000ULL);
}

// Covers P2-8: Node-RED local CSV export format (hv__1_voltage, out_tempture, out_humidity,
// flow_pressure, flow_out, and 53-cell data rows vs 51-col header).
void TestFrHal005NodeRedLocalCsvExport() {
  const std::string csv_path =
      "/tmp/muon_nodered_local_test_" + std::to_string(::getpid()) + ".csv";
  {
    std::ofstream ofs(csv_path);
    MUON_TEST_ASSERT(ofs.is_open());
    ofs << "time,out_tempture,out_humidity,box_tempture,box_humidity,"
        << "flow,flow_set,flow_out,flow_pressure,flow_switch,flow_valve,"
        << "hv__1_voltage,hv__1_current,hv__2_voltage,hv__2_current,"
        << "hv__3_voltage,hv__3_current,hv__4_voltage,hv__4_current,"
        << "angle_x,angle_y,angle_z,"
        << "vibrate_vx,vibrate_vy,vibrate_vz\n";
    // Row has 2 extra trailing null cells (matching Node-RED 53-cell array vs 51-col header).
    ofs << "2026-06-14 12:00:00,27.3,79.5,33.1,42.0,"
        << "28.5,30.0,27.9,0.24,1,1,"
        << "518.5,11.2,519.0,10.8,520.0,12.1,849.5,4.1,"
        << "0.68,32.44,-161.4,"
        << "350,400,500,null,null\n";
  }

  std::vector<muon::hal::HistoricalStationFrame> frames;
  std::string err;
  MUON_TEST_ASSERT(muon::hal::LoadShentieCsvTrace(csv_path, frames, err));
  std::remove(csv_path.c_str());

  MUON_TEST_ASSERT(frames.size() == 1U);
  MUON_TEST_ASSERT(frames[0].event_time_utc_ns == 1781409600000000000ULL);
  MUON_TEST_ASSERT(std::abs(frames[0].env_external_temp_c - 27.3) < 1e-6);
  MUON_TEST_ASSERT(std::abs(frames[0].env_external_rh - 79.5) < 1e-6);
  MUON_TEST_ASSERT(std::abs(frames[0].flow_out_sccm - 27.9) < 1e-6);
  MUON_TEST_ASSERT(std::abs(frames[0].box_pressure_kpa - 0.24) < 1e-6);
  MUON_TEST_ASSERT(std::abs(frames[0].hv_v[0] - 518.5) < 1e-6);
  MUON_TEST_ASSERT(std::abs(frames[0].hv_v[3] - 849.5) < 1e-6);
  MUON_TEST_ASSERT(std::abs(frames[0].vib_external.vel_mm_s.x - 3.5) < 1e-6);
}

// Covers P2-7: rtu-tcp:// CRC16-Modbus wire framing loopback test (valid frame + bad-CRC rejection).
void TestFrHal006RtuOverTcpWireFraming() {
  const int lfd = ::socket(AF_INET, SOCK_STREAM, 0);
  MUON_TEST_ASSERT(lfd >= 0);
  int opt = 1;
  (void)::setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
  sockaddr_in sin{};
  sin.sin_family = AF_INET;
  sin.sin_port = 0;
  ::inet_pton(AF_INET, "127.0.0.1", &sin.sin_addr);
  MUON_TEST_ASSERT(::bind(lfd, reinterpret_cast<sockaddr*>(&sin), sizeof(sin)) == 0);
  socklen_t slen = sizeof(sin);
  MUON_TEST_ASSERT(::getsockname(lfd, reinterpret_cast<sockaddr*>(&sin), &slen) == 0);
  const std::uint16_t port = ntohs(sin.sin_port);
  MUON_TEST_ASSERT(::listen(lfd, 2) == 0);

  std::atomic<bool> saw_valid_req_crc{false};
  std::thread srv([&]() {
    const int cfd = ::accept(lfd, nullptr, nullptr);
    if (cfd < 0) return;

    // Transaction 1: read holding registers (uid=5, addr=100, count=2) -> reply with valid CRC16.
    std::uint8_t req[8]{};
    std::size_t got = 0;
    while (got < 8U) {
      const ssize_t n = ::recv(cfd, req + got, 8U - got, 0);
      if (n <= 0) break;
      got += static_cast<std::size_t>(n);
    }
    if (got == 8U) {
      const std::uint16_t rx_crc = static_cast<std::uint16_t>(
          static_cast<std::uint16_t>(req[6]) | (static_cast<std::uint16_t>(req[7]) << 8U));
      const std::uint16_t calc_crc = muon::hal::ComputeModbusCrc16(req, 6U);
      if (rx_crc == calc_crc && req[0] == 5U && req[1] == 0x03U && req[3] == 100U &&
          req[5] == 2U) {
        saw_valid_req_crc.store(true);
      }
      // Build valid RTU response: uid=5, fc=0x03, bytes=4, regs={0x41D8, 0x0000} (27.0f ABCD).
      std::uint8_t resp[9] = {5U, 0x03U, 4U, 0x41U, 0xD8U, 0x00U, 0x00U, 0U, 0U};
      const std::uint16_t rcrc = muon::hal::ComputeModbusCrc16(resp, 7U);
      resp[7] = static_cast<std::uint8_t>(rcrc & 0xFFU);
      resp[8] = static_cast<std::uint8_t>((rcrc >> 8U) & 0xFFU);
      (void)::send(cfd, resp, sizeof(resp), MSG_NOSIGNAL);
    }

    // Transaction 2: reply with intentionally corrupted CRC -> client MUST reject!
    got = 0;
    while (got < 8U) {
      const ssize_t n = ::recv(cfd, req + got, 8U - got, 0);
      if (n <= 0) break;
      got += static_cast<std::size_t>(n);
    }
    if (got == 8U) {
      std::uint8_t bad_resp[9] = {5U, 0x03U, 4U, 0x41U, 0xD8U, 0x00U, 0x00U, 0xFFU, 0xFFU};
      (void)::send(cfd, bad_resp, sizeof(bad_resp), MSG_NOSIGNAL);
    }
    ::close(cfd);
  });

  auto cli = muon::hal::MakeModbusClient("rtu-tcp://127.0.0.1:" + std::to_string(port), 1000);
  std::string err;
  MUON_TEST_ASSERT(cli->Connect(err));
  std::vector<std::uint16_t> regs;
  MUON_TEST_ASSERT(cli->ReadHoldingRegisters(5U, 100U, 2U, regs, err));
  MUON_TEST_ASSERT(saw_valid_req_crc.load());
  MUON_TEST_ASSERT(regs.size() == 2U);
  MUON_TEST_ASSERT(regs[0] == 0x41D8U && regs[1] == 0x0000U);

  // Corrupted CRC must be rejected.
  MUON_TEST_ASSERT(!cli->ReadHoldingRegisters(5U, 100U, 2U, regs, err));
  MUON_TEST_ASSERT(err.find("CRC-16") != std::string::npos);

  cli->Close();
  srv.join();
  ::close(lfd);
}

void TestFrHal007HvacFieldsAndCursorReplayControls() {
  const std::string csv_path = "/tmp/muon_hal_hvac_cursor_test.csv";
  {
    std::ofstream ofs(csv_path, std::ios::out | std::ios::trunc);
    ofs << "time,out_tempture,box_tempture,air_run_status,air_inside_temp,air_outside_temp,"
           "air_set_temp,air_fault_code,shield_state,ring_number,chainage_m\n";
    ofs << "2026-06-14 10:00:00,26.5,24.0,1,23.2,27.1,22.0,0,掘进,1367,102.5\n";
    ofs << "2026-06-14 10:00:10,26.7,24.2,0,24.1,27.3,22.5,3,拼装,1367,103.0\n";
    ofs << "2026-06-14 10:00:20,26.9,24.5,1,23.5,27.4,22.0,0,停止,1368,103.5\n";
  }

  std::vector<muon::hal::HistoricalStationFrame> frames;
  std::string err;
  MUON_TEST_ASSERT(muon::hal::LoadShentieCsvTrace(csv_path, frames, err));
  std::filesystem::remove(csv_path);
  MUON_TEST_ASSERT(frames.size() == 3U);
  MUON_TEST_ASSERT(frames[0].hvac_running.has_value() && *frames[0].hvac_running == true);
  MUON_TEST_ASSERT(frames[0].hvac_inside_temp_c.has_value() &&
         std::abs(*frames[0].hvac_inside_temp_c - 23.2) < 1e-6);
  MUON_TEST_ASSERT(frames[0].hvac_outside_temp_c.has_value() &&
         std::abs(*frames[0].hvac_outside_temp_c - 27.1) < 1e-6);
  MUON_TEST_ASSERT(frames[0].hvac_set_temp_c.has_value() &&
         std::abs(*frames[0].hvac_set_temp_c - 22.0) < 1e-6);
  MUON_TEST_ASSERT(frames[1].hvac_running.has_value() && *frames[1].hvac_running == false);
  MUON_TEST_ASSERT(frames[1].hvac_fault_code.has_value() && *frames[1].hvac_fault_code == 3U);

  muon::hal::TraceReplayCursor cursor(frames, 1.0, muon::hal::ReplayClockMode::kRecorded);
  cursor.StartMonotonicPlayback(1.0);
  cursor.SetMaxSpeed(true);
  MUON_TEST_ASSERT(cursor.AdvanceFromMonotonic());
  MUON_TEST_ASSERT(cursor.current_index() == 0U);
  MUON_TEST_ASSERT(cursor.frames_emitted() == 1U);
  MUON_TEST_ASSERT(cursor.AdvanceFromMonotonic());
  MUON_TEST_ASSERT(cursor.current_index() == 1U);
  cursor.Pause();
  MUON_TEST_ASSERT(cursor.is_paused());
  MUON_TEST_ASSERT(!cursor.AdvanceFromMonotonic());
  MUON_TEST_ASSERT(cursor.current_index() == 1U);
  cursor.Resume();
  MUON_TEST_ASSERT(cursor.SeekToProgress(1.0));
  MUON_TEST_ASSERT(cursor.current_index() == 2U);
  MUON_TEST_ASSERT(cursor.AdvanceFromMonotonic() == false);
  MUON_TEST_ASSERT(cursor.is_at_eof());
  cursor.SetLoop(true);
  MUON_TEST_ASSERT(cursor.AdvanceFromMonotonic());
  MUON_TEST_ASSERT(cursor.current_index() == 0U);
  MUON_TEST_ASSERT(!cursor.is_at_eof());
  MUON_TEST_ASSERT(cursor.SeekToUtcNs(frames[1].event_time_utc_ns));
  MUON_TEST_ASSERT(cursor.current_index() == 1U);
  MUON_TEST_ASSERT(cursor.virtual_utc_ns() == frames[1].event_time_utc_ns);
}

}  // namespace

int main() {
  TestFrHal001DeviceMapParsing();
  TestFrHal002MbusdWritePriorityPreemption();
  TestFrHal003MbusdAbruptDisconnectResilience();
  TestFrHal004BjtTimestampAndShentieCsvReplay();
  TestFrHal005NodeRedLocalCsvExport();
  TestFrHal006RtuOverTcpWireFraming();
  TestFrHal007HvacFieldsAndCursorReplayControls();
  std::cout << "All hal mbusd & trace replay tests passed.\n";
  return 0;
}
