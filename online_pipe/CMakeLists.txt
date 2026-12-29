cmake_minimum_required(VERSION 3.20)
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  project(muon_online_pipe VERSION 0.3.0 LANGUAGES CXX)

  set(CMAKE_CXX_STANDARD 17)
  set(CMAKE_CXX_STANDARD_REQUIRED ON)
  set(CMAKE_CXX_EXTENSIONS OFF)

  list(PREPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/../../platform/cmake")
  include(MuonCMake)
  include(CTest)
endif()

option(MUON_ONLINE_PIPE_BUILD_TESTS "Build online pipeline unit and integration tests" ${BUILD_TESTING})

if(NOT TARGET Muon::ContractsProto OR NOT TARGET Muon::WireFx3)
  find_package(MuonContracts CONFIG REQUIRED COMPONENTS WireFx3 ContractsProto)
endif()
if(NOT TARGET Muon::Backbone)
  find_package(MuonBackbone CONFIG REQUIRED)
endif()
if(NOT TARGET Muon::Core OR NOT TARGET Muon::Component)
  find_package(MuonCore CONFIG REQUIRED COMPONENTS Component Edm Conditions Pipeline Preprocess Recon Calibration Monitoring Qc Io Core)
endif()

muon_provide_threads()
muon_provide_nlohmann_json()
muon_provide_cli11()
muon_provide_quill()

include(GNUInstallDirs)

add_library(muon_online_pipe_lib SHARED
  src/frame_proto.cc
  src/backbone_slab_source.cc
  src/backbone_telemetry_sink.cc
  src/backbone_tap_bridge.cc
  src/backbone_track_sink.cc
  src/online_pipe_app.cc
)
add_library(Muon::OnlinePipe ALIAS muon_online_pipe_lib)
set_target_properties(muon_online_pipe_lib PROPERTIES
  OUTPUT_NAME muon_online_pipe
  EXPORT_NAME OnlinePipe
  VERSION "${PROJECT_VERSION}"
  SOVERSION 0
)
if(UNIX AND NOT APPLE)
  set_target_properties(muon_online_pipe_lib PROPERTIES
    INSTALL_RPATH "\$ORIGIN"
  )
endif()
muon_assert_targets_forbid_links(
  TARGETS muon_online_pipe_lib
  FORBIDDEN PkgConfig::LIBUSB usb-1.0 Muon::Libhv Muon::LibHv muon_hv_static hv_static hv
  MESSAGE "DAG purity violation: instrument/online_pipe must not link libhv or libusb"
)

target_include_directories(muon_online_pipe_lib
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/../include>
)
target_compile_definitions(muon_online_pipe_lib
  PRIVATE
    MUON_DEFAULT_QC_CONFIGS_DIR="${CMAKE_CURRENT_SOURCE_DIR}/../../core/configs/qc"
    MUON_DEFAULT_TOPOLOGIES_DIR="${CMAKE_CURRENT_SOURCE_DIR}/../../core/configs/topologies"
)

target_link_libraries(muon_online_pipe_lib
  PUBLIC
    Muon::Core
    Muon::Backbone
    Muon::ContractsProto
    Muon::WireFx3
    Threads::Threads
  PRIVATE
    ${CMAKE_DL_LIBS}
    $<BUILD_INTERFACE:nlohmann_json::nlohmann_json>
    $<BUILD_INTERFACE:Muon::Quill>
)

muon_apply_compile_options(muon_online_pipe_lib PEDANTIC)

install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
if(NOT CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  install(TARGETS muon_online_pipe_lib
    EXPORT MuonInstrumentTargets
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
  )
endif()

add_executable(muon-piped apps/muon_online_pipe_main.cc)
target_include_directories(muon-piped PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../include)
target_link_libraries(muon-piped
  PRIVATE
    Muon::OnlinePipe
    Muon::Quill
    CLI11::CLI11
)
muon_apply_compile_options(muon-piped PEDANTIC)
muon_assert_targets_forbid_links(
  TARGETS muon-piped
  FORBIDDEN PkgConfig::LIBUSB usb-1.0 Muon::Libhv Muon::LibHv muon_hv_static hv_static hv
  MESSAGE "DAG purity violation: muon-piped must not link libhv or libusb"
)

if(BUILD_TESTING AND MUON_ONLINE_PIPE_BUILD_TESTS)
  if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    enable_testing()
  endif()

  set(_online_tests
    online_pipe_test
    online_tap_e2e_test
  )
  foreach(_t IN LISTS _online_tests)
    add_executable(${_t} tests/${_t}.cc)
    target_link_libraries(${_t} PRIVATE
      Muon::OnlinePipe
      Muon::WireFx3
      nlohmann_json::nlohmann_json
    )
    target_compile_definitions(${_t} PRIVATE
      MUON_WORKSPACE_ROOT="${CMAKE_CURRENT_SOURCE_DIR}/../.."
      MUON_STAGE_ROOT="$<IF:$<BOOL:${MuonCore_DIR}>,${MuonCore_DIR}/../../..,${CMAKE_CURRENT_BINARY_DIR}>"
    )
    muon_apply_compile_options(${_t} PEDANTIC)
  endforeach()

  add_test(NAME online_pipe_test COMMAND online_pipe_test)
  add_test(NAME online_tap_e2e_test COMMAND online_tap_e2e_test)

  add_executable(online_tap_probe tests/online_tap_probe.cc)
  target_link_libraries(online_tap_probe PRIVATE
    Muon::Backbone
    Muon::ContractsProto
    CLI11::CLI11
    Threads::Threads
  )
  muon_apply_compile_options(online_tap_probe PEDANTIC)
endif()
