cmake_minimum_required(VERSION 3.16)
project(muon_instrument VERSION 0.2.0 LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

include(CTest)
find_package(Threads REQUIRED)
find_package(Python3 COMPONENTS Interpreter REQUIRED)
find_package(SQLite3 REQUIRED)
find_package(PkgConfig REQUIRED)
pkg_check_modules(MODBUS REQUIRED IMPORTED_TARGET libmodbus)
pkg_check_modules(ZMQ REQUIRED IMPORTED_TARGET libzmq)

# Build minimal static vendored libhv for replaceable outer HTTP/SSE/OpenMetrics adapters.
set(BUILD_SHARED OFF CACHE BOOL "" FORCE)
set(BUILD_STATIC ON CACHE BOOL "" FORCE)
set(BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
set(BUILD_UNITTEST OFF CACHE BOOL "" FORCE)
set(WITH_OPENSSL OFF CACHE BOOL "" FORCE)
set(WITH_GNUTLS OFF CACHE BOOL "" FORCE)
set(WITH_MBEDTLS OFF CACHE BOOL "" FORCE)
set(WITH_NGHTTP2 OFF CACHE BOOL "" FORCE)
set(WITH_MQTT OFF CACHE BOOL "" FORCE)
set(WITH_HTTP_CLIENT OFF CACHE BOOL "" FORCE)
set(WITH_HTTP_SERVER ON CACHE BOOL "" FORCE)
set(WITH_WEBSOCKET ON CACHE BOOL "" FORCE)
add_subdirectory(third_party/libhv EXCLUDE_FROM_ALL)

# Inject build-time git SHA for service identity / provenance (P2-9).
execute_process(
  COMMAND git rev-parse --short=12 HEAD
  WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
  OUTPUT_VARIABLE MUON_INSTRUMENT_GIT_SHA
  OUTPUT_STRIP_TRAILING_WHITESPACE
  ERROR_QUIET
)
if(NOT MUON_INSTRUMENT_GIT_SHA)
  set(MUON_INSTRUMENT_GIT_SHA "unknown")
endif()

# Shared RFC 7230 HTTP/1.1 client (libhv Http1Parser) + auth/audit helpers (P1-8, P2-5).
add_library(muon_http_client STATIC
  src/http_client.cc
)
target_include_directories(muon_http_client
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/include
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/http
)
target_link_libraries(muon_http_client
  PRIVATE
    muon_hv_static
    Threads::Threads
)
target_compile_options(muon_http_client PRIVATE -Wall -Wextra -Wpedantic)

# Vendored Standalone Asio v1.39.0 (separate compilation TU).
add_library(muon_instrument_asio STATIC
  src/asio_separate.cc
)
target_include_directories(muon_instrument_asio PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/third_party/asio/include
)
target_compile_definitions(muon_instrument_asio PUBLIC
  ASIO_STANDALONE
  ASIO_SEPARATE_COMPILATION
  ASIO_NO_DEPRECATED
)
target_link_libraries(muon_instrument_asio PUBLIC Threads::Threads)

# ---------------- 1. muon_hal + muon_mbusd ----------------
add_library(muon_hal STATIC
  hal/src/device_map.cc
  hal/src/modbus_client.cc
  hal/src/mbusd_server.cc
  hal/src/trace_replay.cc
)
target_include_directories(muon_hal
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/hal/include>
  PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/tomlplusplus
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/cpputil
)
target_link_libraries(muon_hal
  PUBLIC
    muon_instrument_asio
    Threads::Threads
  PRIVATE
    PkgConfig::MODBUS
)
target_compile_options(muon_hal PRIVATE -Wall -Wextra -Wpedantic)

add_executable(muon_mbusd
  hal/apps/muon_mbusd_main.cc
)
target_link_libraries(muon_mbusd PRIVATE muon_hal)
target_compile_options(muon_mbusd PRIVATE -Wall -Wextra -Wpedantic)

# ---------------- 2. muon_domains + muon_domaind ----------------
add_library(muon_domains STATIC
  domains/src/domain_common.cc
  domains/src/controllers.cc
  domains/src/gen1_modbus_adapters.cc
  domains/src/libhv_domain_server.cc
)
target_include_directories(muon_domains
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/domains/include>
  PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/include
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/cpputil
)
target_link_libraries(muon_domains
  PUBLIC
    muon_hal
    Threads::Threads
  PRIVATE
    muon_http_client
    muon_hv_static
)
target_compile_definitions(muon_domains PUBLIC
  MUON_INSTRUMENT_GIT_SHA="${MUON_INSTRUMENT_GIT_SHA}"
)
target_compile_options(muon_domains PRIVATE -Wall -Wextra -Wpedantic)

add_executable(muon_domaind
  domains/apps/muon_domaind_main.cc
)
target_link_libraries(muon_domaind PRIVATE muon_domains muon_http_client)
target_compile_options(muon_domaind PRIVATE -Wall -Wextra -Wpedantic)

# ---------------- 3. muon_regime + muon_regimed ----------------
add_library(muon_regime_core STATIC
  regime/src/regime_store.cc
  regime/src/regime_engine.cc
)
target_include_directories(muon_regime_core
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/regime/include>
  PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/cpputil
)
target_link_libraries(muon_regime_core
  PUBLIC
    SQLite3::SQLite3
    Threads::Threads
)
target_compile_options(muon_regime_core PRIVATE -Wall -Wextra -Wpedantic)

add_library(muon_regime_server STATIC
  regime/src/libhv_regime_server.cc
)
target_include_directories(muon_regime_server
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/regime/include>
  PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/include
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/cpputil
)
target_link_libraries(muon_regime_server
  PUBLIC
    muon_regime_core
    muon_hv_static
    Threads::Threads
  PRIVATE
    muon_http_client
)
target_compile_options(muon_regime_server PRIVATE -Wall -Wextra -Wpedantic)

add_executable(muon_regimed
  regime/apps/muon_regimed_main.cc
)
target_include_directories(muon_regimed PRIVATE
  ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/cpputil
)
target_link_libraries(muon_regimed PRIVATE
  muon_regime_server
  muon_http_client
  muon_instrument_asio
  Threads::Threads
)
target_compile_options(muon_regimed PRIVATE -Wall -Wextra -Wpedantic)

# ---------------- 4. muon_telem_tap ----------------
add_library(muon_telem_tap_lib STATIC
  telem_tap/src/telem_tap.cc
)
target_include_directories(muon_telem_tap_lib
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/telem_tap/include>
  PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/cpputil
)
target_link_libraries(muon_telem_tap_lib
  PUBLIC
    PkgConfig::ZMQ
    Threads::Threads
  PRIVATE
    muon_http_client
)
target_compile_options(muon_telem_tap_lib PRIVATE -Wall -Wextra -Wpedantic)

add_executable(muon_telem_tap
  telem_tap/apps/muon_telem_tap_main.cc
)
target_link_libraries(muon_telem_tap PRIVATE
  muon_telem_tap_lib
  muon_instrument_asio
  Threads::Threads
)
target_compile_options(muon_telem_tap PRIVATE -Wall -Wextra -Wpedantic)

# ---------------- 5. muon_instrument_core + muon_instrumentd ----------------
add_library(muon_instrument_core STATIC
  src/campaign_config.cc
  src/station_topology.cc
  src/station_poller.cc
  src/safety_supervisor_service.cc
  src/campaign_state_machine.cc
  src/feedback_controller.cc
  src/extrinsics_synthesizer.cc
  src/conditions_bridge.cc
  src/instrument_coordinator.cc
  src/instrument_coordinator_bridge.cc
  src/instrument_coordinator_calibration.cc
)
target_include_directories(muon_instrument_core
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/hfsm2/include
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/tomlplusplus
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/cpputil
)
target_link_libraries(muon_instrument_core
  PUBLIC
    muon_instrument_asio
    SQLite3::SQLite3
    Threads::Threads
)
target_compile_options(muon_instrument_core PRIVATE -Wall -Wextra -Wpedantic)

add_library(muon_instrument_adapters STATIC
  src/http_domain_clients.cc
  src/libhv_instrument_server.cc
)
target_include_directories(muon_instrument_adapters
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
  PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/include
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/cpputil
)
target_link_libraries(muon_instrument_adapters
  PUBLIC
    muon_instrument_core
    muon_http_client
    muon_hv_static
    Threads::Threads
)
target_compile_options(muon_instrument_adapters PRIVATE -Wall -Wextra -Wpedantic)

add_executable(muon_instrumentd
  apps/muon_instrumentd_main.cc
)
target_link_libraries(muon_instrumentd PRIVATE muon_instrument_adapters)
target_compile_options(muon_instrumentd PRIVATE -Wall -Wextra -Wpedantic)

# ---------------- CTest Suite ----------------
if(BUILD_TESTING)
  add_test(
    NAME instrument.contracts_check
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/scripts/check_contracts.py
  )

  add_executable(instrument_hfsm2_statechart_test
    tests/hfsm2_statechart_test.cc
  )
  target_link_libraries(instrument_hfsm2_statechart_test PRIVATE muon_instrument_core)
  target_compile_options(instrument_hfsm2_statechart_test PRIVATE -Wall -Wextra -Wpedantic)
  add_test(NAME instrument.hfsm2_statechart_test COMMAND instrument_hfsm2_statechart_test)

  add_executable(instrument_e2e_test
    tests/instrument_e2e_test.cc
  )
  target_link_libraries(instrument_e2e_test PRIVATE muon_instrument_adapters)
  target_compile_options(instrument_e2e_test PRIVATE -Wall -Wextra -Wpedantic)
  target_compile_definitions(instrument_e2e_test PRIVATE
    MUON_INSTRUMENT_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
    MUON_WORKSPACE_ROOT="${CMAKE_CURRENT_SOURCE_DIR}/.."
  )
  add_test(NAME instrument.e2e_test COMMAND instrument_e2e_test)

  add_executable(hal_mbusd_and_replay_test
    hal/tests/mbusd_and_replay_test.cc
  )
  target_link_libraries(hal_mbusd_and_replay_test PRIVATE muon_hal PkgConfig::MODBUS Threads::Threads)
  target_compile_options(hal_mbusd_and_replay_test PRIVATE -Wall -Wextra -Wpedantic)
  target_compile_definitions(hal_mbusd_and_replay_test PRIVATE
    MUON_INSTRUMENT_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
  )
  add_test(NAME instrument.hal_mbusd_and_replay_test COMMAND hal_mbusd_and_replay_test)

  add_executable(domains_controllers_test
    domains/tests/domain_controllers_test.cc
  )
  target_include_directories(domains_controllers_test PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/cpputil
  )
  target_link_libraries(domains_controllers_test PRIVATE muon_domains muon_hal muon_http_client Threads::Threads)
  target_compile_options(domains_controllers_test PRIVATE -Wall -Wextra -Wpedantic)
  target_compile_definitions(domains_controllers_test PRIVATE
    MUON_INSTRUMENT_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
  )
  add_test(NAME instrument.domains_controllers_test COMMAND domains_controllers_test)

  add_executable(instrument_regime_engine_test
    regime/tests/regime_engine_test.cc
  )
  target_include_directories(instrument_regime_engine_test PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/cpputil
  )
  target_link_libraries(instrument_regime_engine_test PRIVATE muon_regime_server muon_http_client Threads::Threads)
  target_compile_options(instrument_regime_engine_test PRIVATE -Wall -Wextra -Wpedantic)
  add_test(NAME instrument.regime_engine_test COMMAND instrument_regime_engine_test)

  add_executable(instrument_telem_tap_test
    telem_tap/tests/telem_tap_test.cc
  )
  target_include_directories(instrument_telem_tap_test PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/third_party/libhv/cpputil
  )
  target_link_libraries(instrument_telem_tap_test PRIVATE muon_telem_tap_lib PkgConfig::ZMQ Threads::Threads)
  target_compile_options(instrument_telem_tap_test PRIVATE -Wall -Wextra -Wpedantic)
  add_test(NAME instrument.telem_tap_test COMMAND instrument_telem_tap_test)
endif()
