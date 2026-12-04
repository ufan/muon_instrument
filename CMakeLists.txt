cmake_minimum_required(VERSION 3.16)
project(muon_instrument VERSION 0.1.0 LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

include(CTest)
find_package(Threads REQUIRED)
find_package(Python3 COMPONENTS Interpreter REQUIRED)

# Build minimal static vendored libhv for the replaceable outer HTTP/SSE/OpenMetrics adapter.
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

# Vendored Standalone Asio v1.39.0 (separate compilation TU) + HFSM2 v2.12.1 + tomlplusplus.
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

# Core transport-agnostic instrument coordinator library (ZERO libhv headers in public API or coordinator!).
add_library(muon_instrument_core STATIC
  src/campaign_config.cc
  src/campaign_state_machine.cc
  src/instrument_coordinator.cc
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
    Threads::Threads
)
target_compile_options(muon_instrument_core PRIVATE -Wall -Wextra -Wpedantic)

# Edge transport adapters: POSIX HTTP/1.1 domain clients, subprocess muon_calib runner,
# and replaceable LibhvInstrumentServer (ADR-016).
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
    muon_hv_static
    Threads::Threads
)
target_compile_options(muon_instrument_adapters PRIVATE -Wall -Wextra -Wpedantic)

# Standalone muon_instrumentd daemon.
add_executable(muon_instrumentd
  apps/muon_instrumentd_main.cc
)
target_link_libraries(muon_instrumentd PRIVATE muon_instrument_adapters)
target_compile_options(muon_instrumentd PRIVATE -Wall -Wextra -Wpedantic)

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
endif()
