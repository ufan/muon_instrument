# WS-004: verify relocated DESTDIR install supports external find_package(MuonInstrument CONFIG REQUIRED)
# consumers linking Muon::Hal, Muon::Domains, Muon::TelemHistorian, and Muon::OnlinePipe over a shared
# in-process BackboneContext (`inproc://`) without leaking internal ZMQ/Asio/libmodbus/nlohmann_json/Quill
# headers or linking forbidden libhv / libusb libraries (ADR-019).
function(run)
  execute_process(COMMAND ${ARGV} RESULT_VARIABLE rc OUTPUT_VARIABLE out ERROR_VARIABLE err)
  if(NOT rc EQUAL 0)
    message(FATAL_ERROR "${ARGV} failed (${rc}):\n${out}\n${err}")
  endif()
endfunction()

set(area "${INSTRUMENT_BINARY_DIR}/package-test")
file(REMOVE_RECURSE "${area}")

set(ENV{DESTDIR} "${area}/stage")
if(DEFINED TEST_CONFIG AND NOT "${TEST_CONFIG}" STREQUAL "")
  run("${CMAKE_COMMAND}" --install "${INSTRUMENT_BINARY_DIR}" --prefix "/opt/muon" --config "${TEST_CONFIG}")
else()
  run("${CMAKE_COMMAND}" --install "${INSTRUMENT_BINARY_DIR}" --prefix "/opt/muon")
endif()
unset(ENV{DESTDIR})

file(RENAME "${area}/stage/opt/muon" "${area}/relocated")
file(MAKE_DIRECTORY "${area}/consumer")
file(MAKE_DIRECTORY "${area}/scratch")

if(NOT EXISTS "${area}/relocated/share/muon_instrument/configs")
  message(FATAL_ERROR "WS-004 violation: expected share/muon_instrument/configs under ${area}/relocated")
endif()

file(WRITE "${area}/consumer/main.cc" [=[
#define signals public
#define slots
#define emit
#include "muon/sdk/client_session.hh"
#include "muon/sdk/instrument_client.hh"
#include "muon/sdk/instrument_runtime.hh"
#include "muon/sdk/instrument_sdk.h"
#undef signals
#undef slots
#undef emit

#include "muon/config_service/station_config_service.hh"
#include "muon/domains/controllers.hh"
#include "muon/domains/domain_common.hh"
#include "muon/domains/domain_server.hh"
#include "muon/domains/gen1_modbus_adapters.hh"
#include "muon/hal/device_map.hh"
#include "muon/hal/mbusd_server.hh"
#include "muon/hal/modbus_client.hh"
#include "muon/hal/trace_replay.hh"
#include "muon/online_pipe/frame_proto.hh"
#include "muon/online_pipe/online_pipe_app.hh"
#include "muon/online_pipe/slab_source.hh"
#include "muon/online_pipe/tap_bridge.hh"
#include "muon/online_pipe/telemetry_sink.hh"
#include "muon/online_pipe/track_sink.hh"
#include "muon/instrument_core/control_statechart.hh"
#include "muon/instrument_core/guard_evaluator.hh"
#include "muon/instrument_core/instrument_core.hh"
#include "muon/instrument_core/instrument_journal.hh"
#include "muon/instrument_core/ports.hh"
#include "muon/instrument_core/recipe_components.hh"
#include "muon/instrument_core/types.hh"
#include "muon/telem_historian/telem_historian.hh"
#include "muon/workbench_replay/workbench_replay_service.hh"

#if defined(ZMQ_VERSION) || defined(ASIO_VERSION) || defined(LIBUSB_API_VERSION) || \
    defined(HV_VERSION_H_) || defined(NLOHMANN_JSON_VERSION_MAJOR) || \
    defined(HFSM2_ENABLE_ALL) || defined(HFSM2_VERSION_MAJOR) || \
    defined(SQLITECPP_VERSION) || defined(JSONCONS_JSON_HPP) || defined(TOML_HPP)
#error "Public MuonInstrument headers leaked internal ZMQ/Asio/libusb/libhv/nlohmann_json/HFSM2/SQLiteCpp/jsoncons/toml++ headers!"
#endif

#include <atomic>
#include <iostream>
#include <memory>
#include <string>

int main() {
  // Shared single-process BackboneContext (`inproc://`) modeling muon-desktop hosting.
  muon::backbone::BackboneContext shared_ctx(1);

  // 1. Muon::Hal + Muon::Domains in-process Bench HV domain server on shared_ctx.
  auto sim_bus = std::make_shared<muon::hal::SimModbusBus>(0);
  auto sim_cli = std::make_shared<muon::hal::SimModbusClient>(sim_bus);
  muon::domains::Gen1HvModbusAdapter::SeedSimInputRegisters(
      *sim_bus, 2U, {0.0, 0.0, 0.0, 0.0}, {0.5, 0.5, 0.5, 0.2});

  muon::domains::DomainServerConfig dcfg{};
  dcfg.domain_instance = "hv";
  dcfg.target_id = "desktop-bench";
  dcfg.require_lease_for_commands = false;
  dcfg.shared_context = &shared_ctx;
  dcfg.rpc_endpoint = "inproc://muon/consumer/hv/rpc";
  dcfg.state_endpoint = "inproc://muon/consumer/hv/state";
  muon::domains::DomainAdaptersBinding adapters{};
  adapters.hv_modbus = std::make_shared<muon::domains::Gen1HvModbusAdapter>(sim_cli, 2U);

  auto hv_srv = muon::domains::MakeBackboneDomainServer(dcfg, adapters);
  std::string err;
  if (!hv_srv || !hv_srv->Start(err)) {
    std::cerr << "HV DomainServer Start failed: " << err << "\n";
    return 1;
  }
  if (!hv_srv->TickOnce(0.1, err)) {
    std::cerr << "HV DomainServer TickOnce failed: " << err << "\n";
    return 2;
  }

  // 2. Muon::OnlinePipe in-process OnlinePipeApp on shared_ctx (`inproc://`) using 100% installed share/ resources!
  muon::online_pipe::OnlinePipeConfig pcfg{};
  pcfg.shared_context = &shared_ctx;
  pcfg.config_path = std::string(INSTALLED_SHARE_CORE_DIR) + "/topologies/T1_standard_muon.toml";
  pcfg.detector = "shentie";
  pcfg.slab_endpoint = "inproc://muon/consumer/daq/slab";
  pcfg.state_pub_endpoint = "inproc://muon/consumer/pipe/state";
  pcfg.rpc_endpoint = "inproc://muon/consumer/pipe/rpc";
  pcfg.workers = 1U;
  pcfg.quiet = true;

  // Start a dummy DataPublisher on shared_ctx so inproc:// slab endpoint is bound cleanly.
  muon::backbone::SlabPool slab_store(8U, 4096U);
  muon::backbone::DataPublisher slab_pub(shared_ctx, slab_store, pcfg.slab_endpoint);
  slab_pub.start();

  muon::online_pipe::OnlinePipeApp pipe_app(pcfg);
  if (!pipe_app.Start(err)) {
    std::cerr << "OnlinePipeApp Start failed: " << err << "\n";
    return 3;
  }
  if (!pipe_app.is_running()) {
    std::cerr << "OnlinePipeApp expected is_running() == true\n";
    return 4;
  }

  // Verify direct in-process snapshot + inproc:// PipelineService RPC over shared_ctx!
  muon::v1::PipelineMetricsSnapshot direct_snap;
  if (!pipe_app.GetStatusSnapshot(direct_snap) || direct_snap.pipeline_name() != "T1_standard_muon") {
    std::cerr << "Direct GetStatusSnapshot mismatch\n";
    return 5;
  }

  muon::backbone::ControlClient pipe_cli(shared_ctx, pcfg.rpc_endpoint);
  muon::v1::GetStatusRequest sreq;
  const auto rpc_rc =
      pipe_cli.call<muon::v1::GetStatusRequest, muon::v1::PipelineTopologySnapshot>(
          "pipeline", "GetTopology", sreq);
  if (!rpc_rc.status.ok || rpc_rc.reply.pipeline_name() != "T1_standard_muon" ||
      rpc_rc.reply.nodes_size() == 0) {
    std::cerr << "inproc PipelineService/GetTopology failed: " << rpc_rc.status.detail << "\n";
    return 6;
  }

  // 3. Muon::TelemHistorian subscribing to both HV and OnlinePipe state buses on shared_ctx.
  muon::telem_historian::TelemHistorianConfig tcfg{};
  tcfg.station_id = "desktop-bench";
  tcfg.shared_context = &shared_ctx;
  tcfg.state_endpoints = {dcfg.state_endpoint, pcfg.state_pub_endpoint};
  muon::telem_historian::TelemHistorian tap(tcfg);
  if (!tap.Start(err)) {
    std::cerr << "TelemHistorian Start failed: " << err << "\n";
    return 7;
  }

  // Stop OnlinePipeApp first and verify shared_ctx was NOT shut down (HV TickOnce still works!).
  pipe_app.Stop();
  if (pipe_app.is_running()) {
    std::cerr << "OnlinePipeApp expected is_running() == false after Stop()\n";
    return 8;
  }
  if (!hv_srv->TickOnce(0.1, err)) {
    std::cerr << "shared_ctx broken after OnlinePipeApp::Stop(): " << err << "\n";
    return 9;
  }

  tap.Stop();
  slab_pub.stop();
  hv_srv->Stop();
  shared_ctx.shutdown();

  // 4. Verify exported Muon::InstrumentSdk C++17 runtime + moc-clean IClientSession in relocated consumer!
  muon::sdk::InstrumentRuntimeConfig sdk_cfg{};
  sdk_cfg.station_id = "relocated-cpp-sdk";
  sdk_cfg.frame_source_mode = "external_push";
  muon::sdk::InstrumentRuntime sdk_rt(sdk_cfg);
  if (!sdk_rt.Start(err) || !sdk_rt.CanCloseSafely(nullptr)) {
    std::cerr << "Muon::InstrumentSdk C++ Start failed: " << err << "\n";
    return 10;
  }
  auto sdk_sess = sdk_rt.CreateClientSession();
  std::atomic<bool> woke{false};
  sdk_sess->SetWakeupNotifier([&woke]() { woke.store(true, std::memory_order_relaxed); });
  const auto sub_id = sdk_sess->Subscribe("state/", [](const muon::sdk::RawTopicSample&) {});
  if (!sdk_sess->Start(err) || sub_id == 0ULL || !sdk_sess->CanCloseSafely(nullptr)) {
    std::cerr << "Muon::InstrumentSdk IClientSession Start failed: " << err << "\n";
    return 11;
  }
  std::vector<std::uint8_t> proto_out;
  if (!sdk_sess->CallRpcProto("daq", "GetStatus", nullptr, 0U, proto_out, &err) || proto_out.empty()) {
    std::cerr << "IClientSession::CallRpcProto failed: " << err << "\n";
    return 12;
  }
  (void)sdk_sess->DrainPendingCallbacks(16U);
  (void)woke;
  sdk_sess->Unsubscribe(sub_id);

  // Verify InstrumentClient + DomainClient facades in relocated package consumer!
  std::shared_ptr<muon::sdk::IClientSession> shared_sess(sdk_rt.CreateClientSession());
  muon::sdk::InstrumentClient ic_cli(shared_sess);
  if (!ic_cli.Start(err)) {
    std::cerr << "InstrumentClient::Start failed: " << err << "\n";
    return 12;
  }
  std::string ic_json;
  if (!ic_cli.GetStatusJson(ic_json, &err) || ic_json.find("relocated-cpp-sdk") == std::string::npos) {
    std::cerr << "InstrumentClient::GetStatusJson failed: " << err << "\n";
    return 12;
  }
  ic_cli.Stop();

  sdk_sess->Stop();
  sdk_rt.Stop();

  // 5. Verify exported Muon::InstrumentCore public pImpl API without third-party leaks.
  {
    muon::instrument_core::ControlStatechart sc;
    const auto sc_snap = sc.Snapshot();
    if (sc_snap.authority != muon::v1::AUTHORITY_KIND_AUTONOMOUS ||
        sc_snap.lifecycle != muon::v1::LIFECYCLE_STATE_IDLE) {
      std::cerr << "ControlStatechart initial snapshot mismatch\n";
      return 13;
    }
    muon::instrument_core::InstrumentCoreOptions ic_opts{};
    ic_opts.identity.instance_id = "relocated-ic-consumer";
    ic_opts.identity.station_id = "desktop-bench";
    ic_opts.identity.campaign_id = "relocated-pkg";
    ic_opts.work_dir = std::string(CONSUMER_SCRATCH_DIR) + "/ic_work";
    ic_opts.active_deployment_profile = "daq_only";
    ic_opts.require_lease_for_domains = false;
    muon::instrument_core::InstrumentCore ic(ic_opts);
    if (!ic.Start(err)) {
      std::cerr << "InstrumentCore Start failed: " << err << "\n";
      return 14;
    }
    const auto st = ic.GetStatus();
    const auto caps = ic.GetCapabilities();
    const auto recipes = ic.ListRecipes(muon::v1::ListRecipesRequest{});
    ic.Shutdown();
    if (st.identity().instance_id() != "relocated-ic-consumer" ||
        st.allowed_actions_size() != 22 || caps.registered_components_size() < 17 ||
        recipes.recipes_size() < 5) {
      std::cerr << "InstrumentCore query API check failed\n";
      return 15;
    }
  }
  return 0;
}
]=])

file(WRITE "${area}/consumer/c_abi_consumer.c" [=[
#include "muon/sdk/instrument_sdk.h"
#include <stdatomic.h>
#include <stdio.h>
#include <string.h>

static void dummy_wakeup(void* ud) {
  atomic_fetch_add_explicit((atomic_int*)ud, 1, memory_order_relaxed);
}
static void dummy_push(const char* t, const char* pt, const uint8_t* b, size_t sz, uint64_t ms, void* ud) {
  (void)t; (void)pt; (void)b; (void)sz; (void)ms;
  *(int*)ud += 1;
}

int main(void) {
  muon_sdk_config_t cfg;
  muon_sdk_config_init(&cfg);
  cfg.station_id = "relocated-c11-oem";
  cfg.frame_source_mode = "external_push";
  muon_sdk_runtime_t* rt = muon_sdk_create(&cfg);
  atomic_int wakeup_cnt = 0;
  int push_cnt = 0;
  if (rt == NULL || muon_sdk_set_wakeup_hook(rt, dummy_wakeup, &wakeup_cnt) != 0) {
    muon_sdk_destroy(rt);
    return 1;
  }
  uint64_t sid = muon_sdk_subscribe_push(rt, "state/", dummy_push, &push_cnt);
  if (sid == 0ULL || muon_sdk_start(rt) != 0 || muon_sdk_can_close_safely(rt) != 1) {
    fprintf(stderr, "C11 ABI consumer failed: %s\n", muon_sdk_last_error(rt));
    muon_sdk_destroy(rt);
    return 1;
  }
  (void)muon_sdk_drain_callbacks(rt, 16U);
  (void)muon_sdk_unsubscribe_push(rt, sid);
  char* st = muon_sdk_get_status_json(rt);
  if (st == NULL || strstr(st, "relocated-c11-oem") == NULL) {
    muon_sdk_free_string(st);
    muon_sdk_destroy(rt);
    return 2;
  }
  muon_sdk_free_string(st);
  muon_sdk_stop(rt);
  muon_sdk_destroy(rt);
  return 0;
}
]=])

file(WRITE "${area}/consumer/CMakeLists.txt" [=[
cmake_minimum_required(VERSION 3.20)
project(instrument_desktop_consumer LANGUAGES C CXX)
set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(MuonInstrument CONFIG REQUIRED)
find_package(MuonInstrument CONFIG REQUIRED COMPONENTS
  InstrumentSdk InstrumentCore ConfigService WorkbenchReplay OnlinePipe Domains Hal TelemHistorian)

foreach(_tgt IN ITEMS
  Threads::Threads
  Muon::Backbone
  Muon::Core
  Muon::Hal
  Muon::Domains
  Muon::TelemHistorian
  Muon::InstrumentCore
  Muon::ConfigService
  Muon::OnlinePipe
  Muon::InstrumentSdk
  Muon::WorkbenchReplay)
  if(NOT TARGET "${_tgt}")
    message(FATAL_ERROR "WS-004 violation: missing imported target ${_tgt}")
  endif()
endforeach()

get_filename_component(_installed_share_core "${MuonCore_DIR}/../../../share/muon_core" REALPATH)
if(NOT EXISTS "${_installed_share_core}/topologies/T1_standard_muon.toml")
  message(FATAL_ERROR "WS-004 violation: installed T1_standard_muon.toml missing under ${_installed_share_core}")
endif()
if(NOT EXISTS "${_installed_share_core}/qc/field_target.toml")
  message(FATAL_ERROR "WS-004 violation: installed qc/field_target.toml missing under ${_installed_share_core}")
endif()

add_executable(instrument_consumer main.cc)
target_compile_definitions(instrument_consumer PRIVATE
  INSTALLED_SHARE_CORE_DIR="${_installed_share_core}"
  CONSUMER_SCRATCH_DIR="${CONSUMER_SCRATCH_DIR}"
)
target_link_libraries(instrument_consumer PRIVATE
  Muon::InstrumentSdk
  Muon::InstrumentCore
  Muon::ConfigService
  Muon::WorkbenchReplay
  Muon::OnlinePipe
  Muon::Domains
  Muon::Hal
  Muon::TelemHistorian
)

add_executable(instrument_c_abi_consumer c_abi_consumer.c)
target_link_libraries(instrument_c_abi_consumer PRIVATE Muon::InstrumentSdk)

enable_testing()
add_test(NAME smoke_cpp COMMAND instrument_consumer)
add_test(NAME smoke_c_abi COMMAND instrument_c_abi_consumer)
]=])

set(_prefix_list "${area}/relocated")
if(EXTRA_PREFIX_PATH)
  list(APPEND _prefix_list ${EXTRA_PREFIX_PATH})
endif()
if(UPSTREAM_BINARY_DIRS)
  string(REPLACE "|" ";" _upstream_bdir_list "${UPSTREAM_BINARY_DIRS}")
  foreach(_ubdir IN LISTS _upstream_bdir_list)
    if(_ubdir AND EXISTS "${_ubdir}")
      if(DEFINED TEST_CONFIG AND NOT "${TEST_CONFIG}" STREQUAL "")
        run("${CMAKE_COMMAND}" --install "${_ubdir}" --prefix "${area}/upstream" --config "${TEST_CONFIG}")
      else()
        run("${CMAKE_COMMAND}" --install "${_ubdir}" --prefix "${area}/upstream")
      endif()
    endif()
  endforeach()
  list(APPEND _prefix_list "${area}/upstream")
endif()
if(DEFINED ENV{CMAKE_PREFIX_PATH} AND NOT "$ENV{CMAKE_PREFIX_PATH}" STREQUAL "")
  string(REPLACE ":" ";" _env_prefixes "$ENV{CMAKE_PREFIX_PATH}")
  list(APPEND _prefix_list ${_env_prefixes})
endif()
list(REMOVE_DUPLICATES _prefix_list)
string(REPLACE ";" "\\;" _prefix_arg "${_prefix_list}")

if(DEFINED CONSUMER_C_FLAGS AND NOT "${CONSUMER_C_FLAGS}" STREQUAL "" AND
   DEFINED CONSUMER_CXX_FLAGS AND NOT "${CONSUMER_CXX_FLAGS}" STREQUAL "")
  run("${CMAKE_COMMAND}"
    -S "${area}/consumer"
    -B "${area}/build"
    "-DCMAKE_PREFIX_PATH=${_prefix_arg}"
    "-DCONSUMER_SCRATCH_DIR=${area}/scratch"
    "-DCMAKE_C_FLAGS=${CONSUMER_C_FLAGS}"
    "-DCMAKE_CXX_FLAGS=${CONSUMER_CXX_FLAGS}"
  )
elseif(DEFINED CONSUMER_CXX_FLAGS AND NOT "${CONSUMER_CXX_FLAGS}" STREQUAL "")
  run("${CMAKE_COMMAND}"
    -S "${area}/consumer"
    -B "${area}/build"
    "-DCMAKE_PREFIX_PATH=${_prefix_arg}"
    "-DCONSUMER_SCRATCH_DIR=${area}/scratch"
    "-DCMAKE_CXX_FLAGS=${CONSUMER_CXX_FLAGS}"
  )
elseif(DEFINED CONSUMER_C_FLAGS AND NOT "${CONSUMER_C_FLAGS}" STREQUAL "")
  run("${CMAKE_COMMAND}"
    -S "${area}/consumer"
    -B "${area}/build"
    "-DCMAKE_PREFIX_PATH=${_prefix_arg}"
    "-DCONSUMER_SCRATCH_DIR=${area}/scratch"
    "-DCMAKE_C_FLAGS=${CONSUMER_C_FLAGS}"
  )
else()
  run("${CMAKE_COMMAND}"
    -S "${area}/consumer"
    -B "${area}/build"
    "-DCMAKE_PREFIX_PATH=${_prefix_arg}"
    "-DCONSUMER_SCRATCH_DIR=${area}/scratch"
  )
endif()
run("${CMAKE_COMMAND}" --build "${area}/build" --parallel)

set(_saved_ld_path "$ENV{LD_LIBRARY_PATH}")
set(_ld_dirs "")
foreach(_pfx IN LISTS _prefix_list)
  if(EXISTS "${_pfx}/lib")
    list(APPEND _ld_dirs "${_pfx}/lib")
  endif()
  if(EXISTS "${_pfx}/lib64")
    list(APPEND _ld_dirs "${_pfx}/lib64")
  endif()
endforeach()
if(_ld_dirs)
  string(REPLACE ";" ":" _ld_str "${_ld_dirs}")
  if(_saved_ld_path)
    set(ENV{LD_LIBRARY_PATH} "${_ld_str}:${_saved_ld_path}")
  else()
    set(ENV{LD_LIBRARY_PATH} "${_ld_str}")
  endif()
endif()

run("${CMAKE_CTEST_COMMAND}" --test-dir "${area}/build" --output-on-failure --no-tests=error)

execute_process(COMMAND ldd "${area}/build/instrument_consumer" OUTPUT_VARIABLE ldd_out ERROR_QUIET)
set(ENV{LD_LIBRARY_PATH} "${_saved_ld_path}")
foreach(forbidden "libhv\\.so" "libusb")
  if(ldd_out MATCHES "${forbidden}")
    message(FATAL_ERROR "WS-004 / ADR-019 violation: '${forbidden}' linked into consumer:\n${ldd_out}")
  endif()
endforeach()

# Reject unknown component discovery cleanly.
file(WRITE "${area}/consumer_bad/CMakeLists.txt" [=[
cmake_minimum_required(VERSION 3.20)
project(bad_instrument_component LANGUAGES CXX)
find_package(MuonInstrument CONFIG REQUIRED COMPONENTS NonExistentComponent)
]=])
execute_process(
  COMMAND "${CMAKE_COMMAND}"
    -S "${area}/consumer_bad"
    -B "${area}/build_bad"
    "-DCMAKE_PREFIX_PATH=${_prefix_list}"
  RESULT_VARIABLE bad_rc OUTPUT_VARIABLE bad_out ERROR_VARIABLE bad_err
)
if(bad_rc EQUAL 0 OR NOT "${bad_out}${bad_err}" MATCHES "Unavailable MuonInstrument component: NonExistentComponent")
  message(FATAL_ERROR "Unknown MuonInstrument component was not rejected cleanly:\n${bad_out}\n${bad_err}")
endif()

# Verify zero build directory path leaked into installed MuonInstrumentTargets*.cmake files.
file(GLOB_RECURSE exports "${area}/relocated/lib*/cmake/MuonInstrument/*Targets*.cmake")
if(NOT exports)
  message(FATAL_ERROR "WS-004 violation: no MuonInstrumentTargets*.cmake installed under ${area}/relocated")
endif()
foreach(export IN LISTS exports)
  file(READ "${export}" content)
  string(FIND "${content}" "${INSTRUMENT_BINARY_DIR}" leak)
  if(NOT leak EQUAL -1)
    message(FATAL_ERROR "Build directory leaked into ${export}")
  endif()
endforeach()
