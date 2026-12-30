cmake_minimum_required(VERSION 3.20)
project(muon_instrument VERSION 0.3.0 LANGUAGES C CXX)

include(CTest)
include(GNUInstallDirs)

# Locate MuonCMake in superbuild, sibling platform/, or CMAKE_PREFIX_PATH.
if(NOT DEFINED MUON_CMAKE_DIR)
  if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../platform/cmake/MuonCMake.cmake")
    get_filename_component(MUON_CMAKE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../platform/cmake" REALPATH)
  endif()
endif()
if(DEFINED MUON_CMAKE_DIR)
  include("${MUON_CMAKE_DIR}/MuonCMake.cmake")
else()
  find_package(MuonCMake REQUIRED)
endif()

option(MUON_INSTRUMENT_BUILD_ONLINE_PIPE "Build integrated online_pipe targets when MuonCore is available" ON)
set(_muon_default_build_python OFF)
if(NOT CMAKE_CROSSCOMPILING AND CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64)$")
  set(_muon_default_build_python ON)
endif()
option(MUON_INSTRUMENT_BUILD_PYTHON "Build x86_64-only nanobind Python SDK (_muon_sdk) when Python3 Development.Module is available" ${_muon_default_build_python})
unset(_muon_default_build_python)
option(MUON_INSTRUMENT_BUILD_TESTS "Build instrument unit and integration tests" ${BUILD_TESTING})
muon_provide_quill()

set(_muon_stage_cfg "${CMAKE_BUILD_TYPE}")
if(NOT _muon_stage_cfg)
  set(_muon_stage_cfg "Debug")
endif()

if(UNIX AND NOT APPLE)
  list(PREPEND CMAKE_BUILD_RPATH
    "${CMAKE_CURRENT_BINARY_DIR}"
    "${CMAKE_CURRENT_BINARY_DIR}/online_pipe"
  )
  set(CMAKE_INSTALL_RPATH "$ORIGIN;$ORIGIN/../${CMAKE_INSTALL_LIBDIR}")
  set(CMAKE_INSTALL_RPATH_USE_LINK_PATH TRUE)
endif()

# ---------------- Locate Platform v3 Packages (ADR-031) ----------------
if(NOT TARGET Muon::ContractsProto OR NOT TARGET Muon::ContractsEnvelope OR NOT TARGET Muon::WireFx3)
  find_package(MuonContracts CONFIG REQUIRED COMPONENTS
    WireFx3 ContractsEnvelope ContractsProto)
endif()

if(NOT TARGET Muon::Backbone)
  find_package(MuonBackbone CONFIG REQUIRED)
endif()

if(NOT TARGET Muon::Component OR NOT TARGET Muon::Conditions OR
   (MUON_INSTRUMENT_BUILD_ONLINE_PIPE AND NOT TARGET Muon::Core))
  if(MUON_INSTRUMENT_BUILD_ONLINE_PIPE)
    set(_core_req_comps Component Edm Conditions Pipeline Preprocess Recon Calibration Monitoring Qc Io Core)
  else()
    set(_core_req_comps Component Conditions)
  endif()
  find_package(MuonCore CONFIG REQUIRED COMPONENTS ${_core_req_comps})
endif()

if(NOT TARGET Muon::DaqCore OR NOT TARGET Muon::DaqHmi)
  find_package(MuonDaq CONFIG REQUIRED COMPONENTS DaqCore DaqHmi OPTIONAL_COMPONENTS DaqFx3)
endif()

# ---------------- Vendored Third-Party Deps via MuonCMake ----------------
muon_provide_threads()
muon_provide_asio()
muon_provide_hfsm2()
muon_provide_jsoncons()
muon_provide_sqlitecpp()
muon_provide_tomlplusplus()
muon_provide_nlohmann_json()
muon_provide_cli11()
muon_provide_libmodbus()
muon_provide_sqlite3()
muon_provide_ftxui()
muon_provide_replxx()
muon_provide_psb_sdk()

# Inject build-time git SHA for service identity / provenance.
find_package(Git QUIET)
set(MUON_INSTRUMENT_GIT_SHA "unknown")
if(Git_FOUND)
  execute_process(
    COMMAND ${GIT_EXECUTABLE} rev-parse --short=12 HEAD
    WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
    OUTPUT_VARIABLE MUON_INSTRUMENT_GIT_SHA
    OUTPUT_STRIP_TRAILING_WHITESPACE
    ERROR_QUIET
  )
endif()
if(NOT MUON_INSTRUMENT_GIT_SHA)
  set(MUON_INSTRUMENT_GIT_SHA "unknown")
endif()

# ---------------- 1. muon_hal + muon_mbusd ----------------
add_library(muon_hal SHARED
  hal/src/device_map.cc
  hal/src/modbus_client.cc
  hal/src/mbusd_server.cc
  hal/src/trace_replay.cc
)
add_library(Muon::Hal ALIAS muon_hal)
set_target_properties(muon_hal PROPERTIES
  EXPORT_NAME Hal
  VERSION "${PROJECT_VERSION}"
  SOVERSION 0
)
target_include_directories(muon_hal
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/hal/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_link_libraries(muon_hal
  PUBLIC
    Threads::Threads
  PRIVATE
    $<BUILD_INTERFACE:Muon::Asio>
    $<BUILD_INTERFACE:Muon::TomlPlusPlus>
    $<BUILD_INTERFACE:nlohmann_json::nlohmann_json>
    PkgConfig::MODBUS
)
if(UNIX AND NOT APPLE AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  target_link_options(muon_hal PRIVATE -Wl,--exclude-libs,libmuon_dep_asio.a)
endif()
muon_apply_compile_options(muon_hal PEDANTIC)

add_executable(muon-mbusd
  hal/apps/muon_mbusd_main.cc
)
target_include_directories(muon-mbusd PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(muon-mbusd PRIVATE muon_hal CLI11::CLI11)
muon_apply_compile_options(muon-mbusd PEDANTIC)

# ---------------- 2. muon_domains + muon_domaind ----------------
add_library(muon_domains SHARED
  domains/src/domain_common.cc
  domains/src/controllers.cc
  domains/src/gen1_modbus_adapters.cc
  domains/src/board_session_registry.cc
  domains/src/domain_backend_registry.cc
  domains/src/psb_domain_backends.cc
  domains/src/backbone_domain_server.cc
)
add_library(Muon::Domains ALIAS muon_domains)
set_target_properties(muon_domains PROPERTIES
  EXPORT_NAME Domains
  VERSION "${PROJECT_VERSION}"
  SOVERSION 0
)
target_include_directories(muon_domains
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/domains/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  PRIVATE
    ${MUON_VENDOR_DIR}/psb_sdk/include
)
target_link_libraries(muon_domains
  PUBLIC
    muon_hal
    Muon::Component
    Muon::Backbone
    Muon::ContractsProto
    Threads::Threads
  PRIVATE
    $<BUILD_INTERFACE:Muon::PsbSdk>
    $<BUILD_INTERFACE:nlohmann_json::nlohmann_json>
)
if(UNIX AND NOT APPLE AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  target_link_options(muon_domains PRIVATE -Wl,--exclude-libs,libmuon_dep_psb_sdk.a)
endif()
target_compile_definitions(muon_domains PUBLIC
  MUON_INSTRUMENT_GIT_SHA="${MUON_INSTRUMENT_GIT_SHA}"
)
muon_apply_compile_options(muon_domains PEDANTIC)

add_executable(muon-domaind
  domains/apps/muon_domaind_main.cc
)
target_include_directories(muon-domaind PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(muon-domaind PRIVATE muon_domains CLI11::CLI11)
muon_apply_compile_options(muon-domaind PEDANTIC)

# ---------------- 3. muon_regime + muon_regimed ----------------
add_library(muon_regime_core STATIC
  regime/src/regime_store.cc
  regime/src/regime_engine.cc
  regime/src/tbm_replay.cc
)
target_include_directories(muon_regime_core
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/regime/include>
)
target_link_libraries(muon_regime_core
  PUBLIC
    SQLite3::SQLite3
    Threads::Threads
  PRIVATE
    nlohmann_json::nlohmann_json
)
muon_apply_compile_options(muon_regime_core PEDANTIC)

add_library(muon_regime_server STATIC
  regime/src/backbone_regime_server.cc
)
target_include_directories(muon_regime_server
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/regime/include>
)
target_link_libraries(muon_regime_server
  PUBLIC
    muon_regime_core
    Muon::Backbone
    Muon::ContractsProto
    Threads::Threads
  PRIVATE
    nlohmann_json::nlohmann_json
)
target_compile_definitions(muon_regime_server PRIVATE
  MUON_INSTRUMENT_GIT_SHA="${MUON_INSTRUMENT_GIT_SHA}"
)
muon_apply_compile_options(muon_regime_server PEDANTIC)

add_executable(muon-regimed
  regime/apps/muon_regimed_main.cc
)
target_include_directories(muon-regimed PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(muon-regimed PRIVATE
  muon_regime_server
  Muon::ContractsProto
  Muon::Asio
  CLI11::CLI11
  nlohmann_json::nlohmann_json
  Threads::Threads
)
muon_apply_compile_options(muon-regimed PEDANTIC)

# ---------------- 4. muon_telem_historian + muon-telemd ----------------
add_library(muon_telem_historian_lib SHARED
  telem_historian/src/telem_historian.cc
)
add_library(Muon::TelemHistorian ALIAS muon_telem_historian_lib)
set_target_properties(muon_telem_historian_lib PROPERTIES
  OUTPUT_NAME muon_telem_historian
  EXPORT_NAME TelemHistorian
  VERSION "${PROJECT_VERSION}"
  SOVERSION 0
)
target_include_directories(muon_telem_historian_lib
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/telem_historian/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_link_libraries(muon_telem_historian_lib
  PUBLIC
    Muon::Backbone
    Muon::ContractsProto
    Threads::Threads
  PRIVATE
    SQLite3::SQLite3
    $<BUILD_INTERFACE:nlohmann_json::nlohmann_json>
)
muon_apply_compile_options(muon_telem_historian_lib PEDANTIC)

add_executable(muon-telemd
  telem_historian/apps/muon_telemd_main.cc
)
target_include_directories(muon-telemd PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(muon-telemd PRIVATE
  muon_telem_historian_lib
  Muon::Asio
  Muon::Quill
  CLI11::CLI11
  Threads::Threads
)
muon_apply_compile_options(muon-telemd PEDANTIC)

# ---------------- 4a. muon_instrument_core (Muon::InstrumentCore shared pImpl control library) ----------------
add_library(muon_instrument_core SHARED
  instrument_core/src/control_statechart.cc
  instrument_core/src/guard_evaluator.cc
  instrument_core/src/instrument_journal.cc
  instrument_core/src/recipe_components.cc
  instrument_core/src/instrument_core.cc
  src/campaign_config.cc
  src/station_topology.cc
  src/safety_supervisor_service.cc
  src/feedback_controller.cc
  src/extrinsics_synthesizer.cc
  src/conditions_bridge.cc
  src/station_core_host.cc
)
add_library(Muon::InstrumentCore ALIAS muon_instrument_core)
set_target_properties(muon_instrument_core PROPERTIES
  OUTPUT_NAME muon_instrument_core
  EXPORT_NAME InstrumentCore
  VERSION "${PROJECT_VERSION}"
  SOVERSION 0
)
target_include_directories(muon_instrument_core
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/instrument_core/include>
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_link_libraries(muon_instrument_core
  PUBLIC
    Muon::Component
    Muon::Conditions
    Muon::ContractsProto
    Threads::Threads
  PRIVATE
    $<BUILD_INTERFACE:Muon::SQLiteCpp>
    $<BUILD_INTERFACE:Muon::Jsoncons>
    $<BUILD_INTERFACE:Muon::Hfsm2>
    $<BUILD_INTERFACE:Muon::Asio>
    $<BUILD_INTERFACE:Muon::TomlPlusPlus>
    $<BUILD_INTERFACE:nlohmann_json::nlohmann_json>
    SQLite3::SQLite3
)
if(UNIX AND NOT APPLE AND CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  target_link_options(muon_instrument_core PRIVATE
    -Wl,--exclude-libs,libmuon_dep_asio.a
    -Wl,--exclude-libs,libSQLiteCpp.a
  )
endif()
target_compile_definitions(muon_instrument_core PUBLIC
  MUON_INSTRUMENT_GIT_SHA="${MUON_INSTRUMENT_GIT_SHA}"
)
muon_apply_compile_options(muon_instrument_core PEDANTIC)

# ---------------- 4b. muon_config_service (muon.v1.ConfigService) ----------------
add_library(muon_config_service_lib SHARED
  config_service/src/station_config_service.cc
)
add_library(Muon::ConfigService ALIAS muon_config_service_lib)
set_target_properties(muon_config_service_lib PROPERTIES
  OUTPUT_NAME muon_config_service
  EXPORT_NAME ConfigService
  VERSION "${PROJECT_VERSION}"
  SOVERSION 0
)
target_include_directories(muon_config_service_lib
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/config_service/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_link_libraries(muon_config_service_lib
  PUBLIC
    Muon::Backbone
    Muon::ContractsProto
    Threads::Threads
  PRIVATE
    muon_instrument_core
    $<BUILD_INTERFACE:Muon::TomlPlusPlus>
    $<BUILD_INTERFACE:nlohmann_json::nlohmann_json>
)
if(TARGET Muon::Core)
  target_link_libraries(muon_config_service_lib PRIVATE Muon::Core)
  target_compile_definitions(muon_config_service_lib PRIVATE MUON_CONFIG_SERVICE_HAS_CORE=1)
endif()
muon_apply_compile_options(muon_config_service_lib PEDANTIC)

# ---------------- 5. adapters + station_host + muon_stationd + muonctl ----------------
add_library(muon_instrument_adapters STATIC
  src/backbone_domain_clients.cc
  src/backbone_instrument_server.cc
)
set_target_properties(muon_instrument_adapters PROPERTIES
  POSITION_INDEPENDENT_CODE ON
)
target_include_directories(muon_instrument_adapters
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
)
target_link_libraries(muon_instrument_adapters
  PUBLIC
    muon_instrument_core
    Muon::Backbone
    Muon::ContractsProto
    Threads::Threads
  PRIVATE
    $<BUILD_INTERFACE:Muon::Asio>
    nlohmann_json::nlohmann_json
)
if(TARGET Muon::Io)
  target_link_libraries(muon_instrument_adapters PRIVATE Muon::Io)
  target_compile_definitions(muon_instrument_adapters PRIVATE MUON_INSTRUMENT_HAS_CORE_IO=1)
endif()
muon_apply_compile_options(muon_instrument_adapters PEDANTIC)

add_library(muon_station_host STATIC
  src/station_host.cc
)
target_include_directories(muon_station_host
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
)
target_link_libraries(muon_station_host
  PUBLIC
    muon_instrument_adapters
    muon_domains
    muon_regime_server
    muon_telem_historian_lib
    muon_config_service_lib
    Threads::Threads
  PRIVATE
    $<BUILD_INTERFACE:Muon::Asio>
    nlohmann_json::nlohmann_json
)
if(TARGET Muon::Core)
  target_link_libraries(muon_station_host PRIVATE Muon::Core)
  target_compile_definitions(muon_station_host PRIVATE MUON_STATION_HOST_HAS_CORE=1)
endif()
muon_apply_compile_options(muon_station_host PEDANTIC)

add_executable(muon-stationd
  apps/muon_stationd_main.cc
)
target_link_libraries(muon-stationd PRIVATE
  muon_station_host
  $<BUILD_INTERFACE:Muon::Asio>
  SQLite3::SQLite3
  Muon::Quill
  CLI11::CLI11
)
muon_apply_compile_options(muon-stationd PEDANTIC)

add_executable(muon-hil-simd
  apps/muon_plant_replayd_main.cc
)
target_include_directories(muon-hil-simd PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(muon-hil-simd PRIVATE
  muon_domains
  muon_hal
  muon_regime_core
  Muon::Backbone
  Muon::ContractsProto
  Muon::Quill
  CLI11::CLI11
  nlohmann_json::nlohmann_json
  Threads::Threads
)
muon_apply_compile_options(muon-hil-simd PEDANTIC)

add_library(muonctl_lib STATIC
  apps/muonctl_gateway.cc
  apps/muonctl_hw.cc
  apps/muonctl_shell.cc
  apps/muonctl_support.cc
  apps/muonctl_tui.cc
  apps/replxx_line_editor.cc
)
target_include_directories(muonctl_lib PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/include
  ${CMAKE_CURRENT_SOURCE_DIR}/apps
)
target_link_libraries(muonctl_lib
  PUBLIC
    muon_instrument_core
    muon_hal
    Muon::DaqHmi
    SQLite3::SQLite3
    Muon::Backbone
    Muon::ContractsProto
    Muon::Ftxui
    nlohmann_json::nlohmann_json
    Threads::Threads
  PRIVATE
    $<BUILD_INTERFACE:Muon::Asio>
    Muon::Replxx
    Muon::TomlPlusPlus
    CLI11::CLI11
)
if(DEFINED MUON_CONTRACTS_DESCRIPTOR_DIR)
  target_compile_definitions(muonctl_lib PUBLIC
    MUON_CONTRACTS_DESCRIPTOR_DIR="${MUON_CONTRACTS_DESCRIPTOR_DIR}"
  )
elseif(TARGET muon_contracts_envelope AND NOT CMAKE_CROSSCOMPILING)
  get_target_property(_inst_desc_dir muon_contracts_envelope MUON_DESCRIPTOR_DIR)
  if(_inst_desc_dir)
    target_compile_definitions(muonctl_lib PUBLIC
      MUON_CONTRACTS_DESCRIPTOR_DIR="${_inst_desc_dir}"
    )
  endif()
endif()
if(DEFINED MUON_CONTRACTS_DESCRIPTOR_FILE)
  target_compile_definitions(muonctl_lib PUBLIC
    MUON_CONTRACTS_DESCRIPTOR_FILE="${MUON_CONTRACTS_DESCRIPTOR_FILE}"
  )
elseif(TARGET muon_contracts_envelope AND NOT CMAKE_CROSSCOMPILING)
  get_target_property(_inst_desc_file muon_contracts_envelope MUON_DESCRIPTOR_FILE)
  if(_inst_desc_file)
    target_compile_definitions(muonctl_lib PUBLIC
      MUON_CONTRACTS_DESCRIPTOR_FILE="${_inst_desc_file}"
    )
  endif()
endif()
muon_apply_compile_options(muonctl_lib PEDANTIC)

add_executable(muonctl
  apps/muonctl_main.cc
)
target_link_libraries(muonctl PRIVATE
  muonctl_lib
  CLI11::CLI11
)
muon_apply_compile_options(muonctl PEDANTIC)

# ---------------- 6. Integrated online_pipe, InstrumentSdk & WorkbenchReplay ----------------
if(MUON_INSTRUMENT_BUILD_ONLINE_PIPE AND TARGET Muon::Core)
  if(BUILD_TESTING AND MUON_INSTRUMENT_BUILD_TESTS)
    set(_online_pipe_tests ON)
  else()
    set(_online_pipe_tests OFF)
  endif()
  set(MUON_ONLINE_PIPE_BUILD_TESTS ${_online_pipe_tests} CACHE BOOL "" FORCE)
  unset(_online_pipe_tests)
  add_subdirectory(online_pipe)

  # 6b. Muon::InstrumentSdk — C++17 + C99/C11 ABI v1 Host Instrument Runtime SDK (libmuon_instrument_sdk.so.1)
  add_library(muon_instrument_sdk SHARED
    sdk/src/client_session.cc
    sdk/src/instrument_client.cc
    sdk/src/instrument_runtime.cc
  )
  add_library(Muon::InstrumentSdk ALIAS muon_instrument_sdk)
  set_target_properties(muon_instrument_sdk PROPERTIES
    OUTPUT_NAME muon_instrument_sdk
    EXPORT_NAME InstrumentSdk
    VERSION "${PROJECT_VERSION}"
    SOVERSION 1
  )
  target_include_directories(muon_instrument_sdk
    PUBLIC
      $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/sdk/include>
      $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  )
  target_link_libraries(muon_instrument_sdk
    PUBLIC
      Threads::Threads
    PRIVATE
      muon_instrument_core
      $<BUILD_INTERFACE:muon_instrument_adapters>
      muon_online_pipe_lib
      muon_domains
      muon_hal
      muon_config_service_lib
      Muon::DaqCore
      Muon::Backbone
      Muon::Core
      Muon::ContractsProto
      Muon::WireFx3
      $<BUILD_INTERFACE:nlohmann_json::nlohmann_json>
  )
  muon_apply_compile_options(muon_instrument_sdk PEDANTIC)

  # 6b-fx3. Optional separate Muon::InstrumentSdk::Fx3 (`libmuon_instrument_sdk_fx3.so.1`)
  # isolating libusb-1.0 / Muon::DaqFx3 linkage out of base libmuon_instrument_sdk.so.1 (ADR-019 §3, ADR-023 §3).
  if(TARGET Muon::DaqFx3)
    add_library(muon_instrument_sdk_fx3 SHARED
      sdk/src/instrument_sdk_fx3.cc
    )
    add_library(Muon::InstrumentSdkFx3 ALIAS muon_instrument_sdk_fx3)
    add_library(Muon::InstrumentSdk::Fx3 ALIAS muon_instrument_sdk_fx3)
    set_target_properties(muon_instrument_sdk_fx3 PROPERTIES
      OUTPUT_NAME muon_instrument_sdk_fx3
      EXPORT_NAME InstrumentSdkFx3
      VERSION "${PROJECT_VERSION}"
      SOVERSION 1
    )
    target_include_directories(muon_instrument_sdk_fx3
      PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/sdk/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    )
    target_link_libraries(muon_instrument_sdk_fx3
      PUBLIC
        muon_instrument_sdk
      PRIVATE
        Muon::DaqFx3
    )
    muon_apply_compile_options(muon_instrument_sdk_fx3 PEDANTIC)
  endif()

  # 6b-py. Optional x86_64-only nanobind Python 3.12+ abi3 bindings (`_muon_sdk` + `muon_sdk` package, ADR-023 §4, ADR-032 §4).
  set(_muon_has_nanobind FALSE)
  if(MUON_INSTRUMENT_BUILD_PYTHON AND NOT CMAKE_CROSSCOMPILING AND CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64)$")
    set(_muon_py_pkg_files
      "${CMAKE_CURRENT_SOURCE_DIR}/sdk/python/muon_sdk/__init__.py"
      "${CMAKE_CURRENT_SOURCE_DIR}/sdk/python/muon_sdk/__init__.pyi"
      "${CMAKE_CURRENT_SOURCE_DIR}/sdk/python/muon_sdk/gateway_client.py"
      "${CMAKE_CURRENT_SOURCE_DIR}/sdk/python/muon_sdk/py.typed"
    )
    foreach(_pyf IN LISTS _muon_py_pkg_files)
      get_filename_component(_pyf_name "${_pyf}" NAME)
      configure_file(
        "${_pyf}"
        "${CMAKE_CURRENT_BINARY_DIR}/python/muon_sdk/${_pyf_name}"
        COPYONLY
      )
    endforeach()
    install(FILES ${_muon_py_pkg_files}
      DESTINATION "${CMAKE_INSTALL_LIBDIR}/python/muon_sdk"
    )
    muon_provide_nanobind(_muon_has_nanobind)
  endif()
  if(_muon_has_nanobind)
    nanobind_add_module(_muon_sdk STABLE_ABI NB_STATIC
      sdk/python/nb_muon_sdk.cc
    )
    target_link_libraries(_muon_sdk PRIVATE muon_instrument_sdk)
    set_target_properties(_muon_sdk PROPERTIES
      LIBRARY_OUTPUT_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/python/muon_sdk"
    )
    if(UNIX AND NOT APPLE)
      set_target_properties(_muon_sdk PROPERTIES
        INSTALL_RPATH "$ORIGIN;$ORIGIN/../..;$ORIGIN/../../${CMAKE_INSTALL_LIBDIR}"
      )
    endif()
    install(TARGETS _muon_sdk
      LIBRARY DESTINATION "${CMAKE_INSTALL_LIBDIR}/python/muon_sdk"
    )
  endif()

  # 6c. Muon::WorkbenchReplay + muon_workbench_replayd (Workstation/Server Archive/DB/Portal Replay)
  add_library(muon_workbench_replay_lib SHARED
    workbench_replay/src/workbench_replay_service.cc
  )
  add_library(Muon::WorkbenchReplay ALIAS muon_workbench_replay_lib)
  set_target_properties(muon_workbench_replay_lib PROPERTIES
    OUTPUT_NAME muon_workbench_replay
    EXPORT_NAME WorkbenchReplay
    VERSION "${PROJECT_VERSION}"
    SOVERSION 0
  )
  target_include_directories(muon_workbench_replay_lib
    PUBLIC
      $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/workbench_replay/include>
      $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
  )
  target_link_libraries(muon_workbench_replay_lib
    PUBLIC
      Muon::Backbone
      Muon::ContractsProto
      Threads::Threads
    PRIVATE
      muon_online_pipe_lib
      Muon::Core
      Muon::WireFx3
      $<BUILD_INTERFACE:nlohmann_json::nlohmann_json>
  )
  muon_apply_compile_options(muon_workbench_replay_lib PEDANTIC)

  add_executable(muon-workbench-replayd
    workbench_replay/apps/muon_workbench_replayd_main.cc
  )
  target_include_directories(muon-workbench-replayd PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
  target_link_libraries(muon-workbench-replayd PRIVATE
    muon_workbench_replay_lib
    Muon::Quill
    CLI11::CLI11
    Threads::Threads
  )
  muon_apply_compile_options(muon-workbench-replayd PEDANTIC)
endif()

# ADR-019 DAG purity guard: zero libhv or libusb anywhere inside core instrument/ link graphs
# (only the optional opt-in addon muon_instrument_sdk_fx3 may link Muon::DaqFx3 / libusb-1.0).
set(_inst_base_forbid_targets
  muon_hal
  muon-mbusd
  muon_domains
  muon-domaind
  muon-regimed
  muon_telem_historian_lib
  muon-telemd
  muon_instrument_core
  muon_config_service_lib
  muon-stationd
  muon-hil-simd
  muonctl
)
if(TARGET muon_instrument_sdk)
  list(APPEND _inst_base_forbid_targets muon_instrument_sdk)
endif()
if(TARGET muon_workbench_replay_lib)
  list(APPEND _inst_base_forbid_targets muon_workbench_replay_lib muon-workbench-replayd)
endif()
muon_assert_targets_forbid_links(
  TARGETS ${_inst_base_forbid_targets}
  FORBIDDEN
    PkgConfig::LIBUSB
    usb-1.0
    Muon::DaqFx3
    muon_daq_fx3
    Muon::Libhv
    Muon::LibHv
    muon_hv_static
    hv_static
    hv
  MESSAGE "DAG purity violation: base instrument targets (including muon_instrument_sdk) must NEVER link libhv or libusb"
)
unset(_inst_base_forbid_targets)
if(TARGET muon_instrument_sdk_fx3)
  muon_assert_targets_forbid_links(
    TARGETS muon_instrument_sdk_fx3
    FORBIDDEN Muon::Libhv Muon::LibHv muon_hv_static hv_static hv
    MESSAGE "DAG purity violation: muon_instrument_sdk_fx3 must NEVER link libhv"
  )
endif()

install(DIRECTORY
  hal/include/
  domains/include/
  telem_historian/include/
  config_service/include/
  instrument_core/include/
  DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
)
if(TARGET muon_instrument_sdk)
  install(DIRECTORY sdk/include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
endif()
if(TARGET muon_workbench_replay_lib)
  install(DIRECTORY workbench_replay/include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
endif()
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/configs")
  install(DIRECTORY configs/ DESTINATION "${CMAKE_INSTALL_DATADIR}/muon_instrument/configs")
elseif(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/config")
  install(DIRECTORY config/ DESTINATION "${CMAKE_INSTALL_DATADIR}/muon_instrument/configs")
endif()

install(TARGETS
  muon-mbusd
  muon-domaind
  muon-regimed
  muon-telemd
  muon-stationd
  muon-hil-simd
  muonctl
  RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)
if(TARGET muon-piped)
  install(TARGETS muon-piped RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
endif()
if(TARGET muon-workbench-replayd)
  install(TARGETS muon-workbench-replayd RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
endif()

if(TARGET muon_online_pipe_lib)
  set(_muon_instrument_has_online_pipe "ON")
else()
  set(_muon_instrument_has_online_pipe "OFF")
endif()

set(_muon_instrument_export_targets
  muon_hal
  muon_domains
  muon_telem_historian_lib
  muon_instrument_core
  muon_config_service_lib
)
if(TARGET muon_instrument_sdk)
  list(APPEND _muon_instrument_export_targets muon_instrument_sdk)
endif()
if(TARGET muon_instrument_sdk_fx3)
  list(APPEND _muon_instrument_export_targets muon_instrument_sdk_fx3)
endif()
if(TARGET muon_workbench_replay_lib)
  list(APPEND _muon_instrument_export_targets muon_workbench_replay_lib)
endif()

muon_install_package_config(
  PACKAGE_NAME MuonInstrument
  VERSION "${PROJECT_VERSION}"
  CONFIG_IN "${CMAKE_CURRENT_SOURCE_DIR}/cmake/MuonInstrumentConfig.cmake.in"
  NAMESPACE Muon::
  TARGETS ${_muon_instrument_export_targets}
)

# ---------------- CTest Suite ----------------
if(BUILD_TESTING AND MUON_INSTRUMENT_BUILD_TESTS)
  find_package(Python3 COMPONENTS Interpreter REQUIRED)
  muon_provide_catch2()
  add_test(
    NAME instrument.contracts_check
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/scripts/check_contracts.py
  )

  add_executable(instrument_hfsm2_statechart_test
    tests/hfsm2_statechart_test.cc
  )
  target_link_libraries(instrument_hfsm2_statechart_test PRIVATE
    muon_instrument_core
    $<BUILD_INTERFACE:Muon::Asio>
    SQLite3::SQLite3
  )
  muon_apply_compile_options(instrument_hfsm2_statechart_test PEDANTIC)
  add_test(NAME instrument.hfsm2_statechart_test COMMAND instrument_hfsm2_statechart_test)

  add_executable(instrument_core_m3_test
    tests/instrument_core_m3_test.cc
  )
  target_link_libraries(instrument_core_m3_test PRIVATE
    muon_station_host
    muon_config_service_lib
    $<BUILD_INTERFACE:Muon::Asio>
    nlohmann_json::nlohmann_json
    Threads::Threads
  )
  muon_apply_compile_options(instrument_core_m3_test PEDANTIC)
  target_compile_definitions(instrument_core_m3_test PRIVATE
    MUON_INSTRUMENT_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
  )
  add_test(NAME instrument.instrument_core_m3_test COMMAND instrument_core_m3_test)

  add_executable(instrument_td_qual_28_test
    tests/td_qual_28_slowctrl_staleness_test.cc
  )
  target_link_libraries(instrument_td_qual_28_test PRIVATE
    muon_station_host
    muon_telem_historian_lib
    $<BUILD_INTERFACE:Muon::Asio>
    Threads::Threads
  )
  muon_apply_compile_options(instrument_td_qual_28_test PEDANTIC)
  target_compile_definitions(instrument_td_qual_28_test PRIVATE
    MUON_INSTRUMENT_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
  )
  add_test(NAME instrument.TD-QUAL-28 COMMAND instrument_td_qual_28_test)
  set_tests_properties(instrument.TD-QUAL-28 PROPERTIES LABELS "instrument:TD-QUAL-28;ADR-018")

  # Optional hints for sibling v3 binaries (muon-daqd, muon-pipe, muon-gatewayd) for live E2E.
  get_filename_component(_active_preset_name "${CMAKE_CURRENT_BINARY_DIR}" NAME)
  set(_muon_bin_hints "")
  foreach(_pfx IN LISTS CMAKE_PREFIX_PATH)
    list(APPEND _muon_bin_hints "${_pfx}/bin")
  endforeach()
  if(DEFINED MuonCore_DIR)
    list(APPEND _muon_bin_hints "${MuonCore_DIR}/../../../bin")
  endif()
  if(DEFINED MuonContracts_DIR)
    list(APPEND _muon_bin_hints "${MuonContracts_DIR}/../../../bin")
  endif()
  list(APPEND _muon_bin_hints
    "${CMAKE_CURRENT_SOURCE_DIR}/../daq/build/${_active_preset_name}"
    "${CMAKE_CURRENT_SOURCE_DIR}/../gateway/build/${_active_preset_name}"
    "${CMAKE_CURRENT_SOURCE_DIR}/../core/build/${_active_preset_name}/cli"
    "${CMAKE_CURRENT_SOURCE_DIR}/../daq/build/dev"
    "${CMAKE_CURRENT_SOURCE_DIR}/../daq/build/release"
    "${CMAKE_CURRENT_SOURCE_DIR}/../gateway/build/dev"
    "${CMAKE_CURRENT_SOURCE_DIR}/../gateway/build/release"
    "${CMAKE_CURRENT_SOURCE_DIR}/../core/build/dev/cli"
    "${CMAKE_CURRENT_SOURCE_DIR}/../core/build/release/cli"
  )
  if(TARGET muon-daqd)
    set(_muon_daqd_hint "$<TARGET_FILE:muon-daqd>")
  else()
    if(DEFINED MUON_DAQD_BIN_HINT AND NOT MUON_DAQD_BIN_HINT MATCHES "muon-daqd$")
      unset(MUON_DAQD_BIN_HINT CACHE)
    endif()
    if(DEFINED MUON_DAQD_BIN_HINT AND MUON_DAQD_BIN_HINT AND NOT EXISTS "${MUON_DAQD_BIN_HINT}")
      unset(MUON_DAQD_BIN_HINT CACHE)
    endif()
    find_program(MUON_DAQD_BIN_HINT NAMES muon-daqd PATHS ${_muon_bin_hints} NO_DEFAULT_PATH CMAKE_FIND_ROOT_PATH_BOTH)
    set(_muon_daqd_hint "$<IF:$<BOOL:${MUON_DAQD_BIN_HINT}>,${MUON_DAQD_BIN_HINT},>")
  endif()
  if(TARGET muon-pipe)
    set(_muon_calib_hint "$<TARGET_FILE:muon-pipe>")
  else()
    if(DEFINED MUON_CALIB_BIN_HINT AND NOT MUON_CALIB_BIN_HINT MATCHES "muon-pipe$")
      unset(MUON_CALIB_BIN_HINT CACHE)
    endif()
    if(DEFINED MUON_CALIB_BIN_HINT AND MUON_CALIB_BIN_HINT AND NOT EXISTS "${MUON_CALIB_BIN_HINT}")
      unset(MUON_CALIB_BIN_HINT CACHE)
    endif()
    find_program(MUON_CALIB_BIN_HINT NAMES muon-pipe PATHS ${_muon_bin_hints} NO_DEFAULT_PATH CMAKE_FIND_ROOT_PATH_BOTH)
    set(_muon_calib_hint "$<IF:$<BOOL:${MUON_CALIB_BIN_HINT}>,${MUON_CALIB_BIN_HINT},>")
  endif()
  if(TARGET muon-gatewayd)
    set(_muon_gatewayd_hint "$<TARGET_FILE:muon-gatewayd>")
  else()
    if(DEFINED MUON_GATEWAYD_BIN_HINT AND NOT MUON_GATEWAYD_BIN_HINT MATCHES "muon-gatewayd$")
      unset(MUON_GATEWAYD_BIN_HINT CACHE)
    endif()
    if(DEFINED MUON_GATEWAYD_BIN_HINT AND MUON_GATEWAYD_BIN_HINT AND NOT EXISTS "${MUON_GATEWAYD_BIN_HINT}")
      unset(MUON_GATEWAYD_BIN_HINT CACHE)
    endif()
    find_program(MUON_GATEWAYD_BIN_HINT NAMES muon-gatewayd PATHS ${_muon_bin_hints} NO_DEFAULT_PATH CMAKE_FIND_ROOT_PATH_BOTH)
    set(_muon_gatewayd_hint "$<IF:$<BOOL:${MUON_GATEWAYD_BIN_HINT}>,${MUON_GATEWAYD_BIN_HINT},>")
  endif()

  add_executable(instrument_e2e_test
    tests/instrument_e2e_test.cc
  )
  target_link_libraries(instrument_e2e_test PRIVATE
    muon_instrument_adapters
    $<BUILD_INTERFACE:Muon::Asio>
    SQLite3::SQLite3
  )
  muon_apply_compile_options(instrument_e2e_test PEDANTIC)
  target_compile_definitions(instrument_e2e_test PRIVATE
    MUON_INSTRUMENT_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
    MUON_WORKSPACE_ROOT="${CMAKE_CURRENT_SOURCE_DIR}/.."
    MUON_ACTIVE_BUILD_PRESET_DIR="${_active_preset_name}"
    MUON_DAQD_BIN_HINT="${_muon_daqd_hint}"
    MUON_CALIB_BIN_HINT="${_muon_calib_hint}"
    MUON_ONLINE_PIPE_BIN_HINT="$<IF:$<TARGET_EXISTS:muon-piped>,$<TARGET_FILE:muon-piped>,>"
  )
  foreach(_e2e_dep IN ITEMS muon-daqd muon-pipe muon-piped)
    if(TARGET ${_e2e_dep})
      add_dependencies(instrument_e2e_test ${_e2e_dep})
    endif()
  endforeach()
  add_test(NAME instrument.e2e_test COMMAND instrument_e2e_test)

  add_executable(instrument_stationd_inproc_test
    tests/stationd_inproc_test.cc
  )
  target_link_libraries(instrument_stationd_inproc_test PRIVATE
    muon_station_host
    $<BUILD_INTERFACE:Muon::Asio>
    SQLite3::SQLite3
  )
  muon_apply_compile_options(instrument_stationd_inproc_test PEDANTIC)
  target_compile_definitions(instrument_stationd_inproc_test PRIVATE
    MUON_INSTRUMENT_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
    MUON_CTL_BIN_HINT="$<TARGET_FILE:muonctl>"
  )
  add_test(NAME instrument.stationd_inproc_test COMMAND instrument_stationd_inproc_test)

  muon_provide_mcap()
  add_executable(instrument_conditions_v3_s3_w9_test
    tests/conditions_v3_s3_w9_test.cc
  )
  target_link_libraries(instrument_conditions_v3_s3_w9_test PRIVATE
    muon_station_host
    Muon::WireFx3
    Muon::Mcap
    $<BUILD_INTERFACE:Muon::Asio>
    SQLite3::SQLite3
  )
  muon_apply_compile_options(instrument_conditions_v3_s3_w9_test PEDANTIC)
  target_compile_definitions(instrument_conditions_v3_s3_w9_test PRIVATE
    MUON_WORKSPACE_ROOT="${CMAKE_CURRENT_SOURCE_DIR}/.."
    MUON_ACTIVE_BUILD_PRESET_DIR="${_active_preset_name}"
    MUON_CTL_BIN_HINT="$<TARGET_FILE:muonctl>"
    MUON_DAQD_BIN_HINT="${_muon_daqd_hint}"
    MUON_CALIB_BIN_HINT="${_muon_calib_hint}"
    MUON_GATEWAYD_BIN_HINT="${_muon_gatewayd_hint}"
    MUON_ONLINE_PIPE_BIN_HINT="$<IF:$<TARGET_EXISTS:muon-piped>,$<TARGET_FILE:muon-piped>,>"
  )
  foreach(_w9_dep IN ITEMS muonctl muon-daqd muon-pipe muon-gatewayd muon-piped)
    if(TARGET ${_w9_dep})
      add_dependencies(instrument_conditions_v3_s3_w9_test ${_w9_dep})
    endif()
  endforeach()
  add_test(NAME instrument.conditions_v3_s3_w9_test COMMAND instrument_conditions_v3_s3_w9_test)

  add_executable(scenario_replay_e2e_test
    tests/scenario_replay_e2e_test.cc
  )
  target_link_libraries(scenario_replay_e2e_test PRIVATE
    muon_station_host
    $<BUILD_INTERFACE:Muon::Asio>
    SQLite3::SQLite3
  )
  muon_apply_compile_options(scenario_replay_e2e_test PEDANTIC)
  target_compile_definitions(scenario_replay_e2e_test PRIVATE
    MUON_INSTRUMENT_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
    MUON_WORKSPACE_ROOT="${CMAKE_CURRENT_SOURCE_DIR}/.."
  )
  add_test(NAME instrument.scenario_replay_e2e_test COMMAND scenario_replay_e2e_test)

  add_executable(hal_mbusd_and_replay_test
    hal/tests/mbusd_and_replay_test.cc
  )
  target_link_libraries(hal_mbusd_and_replay_test PRIVATE muon_hal PkgConfig::MODBUS Threads::Threads)
  muon_apply_compile_options(hal_mbusd_and_replay_test PEDANTIC)
  target_compile_definitions(hal_mbusd_and_replay_test PRIVATE
    MUON_INSTRUMENT_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
  )
  add_test(NAME instrument.hal_mbusd_and_replay_test COMMAND hal_mbusd_and_replay_test)

  add_executable(domains_controllers_test
    domains/tests/domain_controllers_test.cc
  )
  target_link_libraries(domains_controllers_test PRIVATE
    muon_domains muon_hal nlohmann_json::nlohmann_json Threads::Threads
  )
  muon_apply_compile_options(domains_controllers_test PEDANTIC)
  target_compile_definitions(domains_controllers_test PRIVATE
    MUON_INSTRUMENT_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
  )
  add_test(NAME instrument.domains_controllers_test COMMAND domains_controllers_test)

  add_library(mock_cots_domain_plugin MODULE
    domains/tests/mock_cots_domain_plugin.cc
  )
  target_link_libraries(mock_cots_domain_plugin PRIVATE
    muon_domains
    nlohmann_json::nlohmann_json
  )
  muon_apply_compile_options(mock_cots_domain_plugin PEDANTIC)

  add_executable(instrument_domain_backends_test
    tests/domain_backends_test.cc
  )
  target_include_directories(instrument_domain_backends_test PRIVATE
    ${MUON_VENDOR_DIR}/psb_sdk/include
  )
  target_link_libraries(instrument_domain_backends_test PRIVATE
    muon_station_host
    muon_config_service_lib
    $<BUILD_INTERFACE:Muon::PsbSdk>
    $<BUILD_INTERFACE:Muon::Asio>
    SQLite3::SQLite3
    nlohmann_json::nlohmann_json
    Threads::Threads
  )
  muon_apply_compile_options(instrument_domain_backends_test PEDANTIC)
  target_compile_definitions(instrument_domain_backends_test PRIVATE
    MUON_INSTRUMENT_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
    MUON_MOCK_COTS_DOMAIN_PLUGIN_PATH="$<TARGET_FILE:mock_cots_domain_plugin>"
  )
  add_dependencies(instrument_domain_backends_test mock_cots_domain_plugin)
  add_test(NAME instrument.domain_backends_test COMMAND instrument_domain_backends_test)
  set_tests_properties(instrument.domain_backends_test PROPERTIES
    LABELS "instrument:FR-001;instrument:FR-004;instrument:FR-005;ADR-030"
  )

  add_executable(instrument_regime_engine_test
    regime/tests/regime_engine_test.cc
  )
  target_link_libraries(instrument_regime_engine_test PRIVATE
    muon_regime_server nlohmann_json::nlohmann_json Threads::Threads
  )
  muon_apply_compile_options(instrument_regime_engine_test PEDANTIC)
  add_test(NAME instrument.regime_engine_test COMMAND instrument_regime_engine_test)

  add_executable(instrument_telem_historian_test
    telem_historian/tests/telem_historian_test.cc
  )
  target_link_libraries(instrument_telem_historian_test PRIVATE
    muon_telem_historian_lib SQLite3::SQLite3 nlohmann_json::nlohmann_json Threads::Threads
  )
  muon_apply_compile_options(instrument_telem_historian_test PEDANTIC)
  add_test(NAME instrument.telem_historian_test COMMAND instrument_telem_historian_test)

  add_executable(plant_replayd_test
    tests/plant_replayd_test.cc
  )
  target_link_libraries(plant_replayd_test PRIVATE
    muon_domains
    muon_hal
    Muon::Backbone
    Muon::ContractsProto
    nlohmann_json::nlohmann_json
    Threads::Threads
  )
  muon_apply_compile_options(plant_replayd_test PEDANTIC)
  target_compile_definitions(plant_replayd_test PRIVATE
    MUON_PLANT_REPLAYD_BIN="$<TARGET_FILE:muon-hil-simd>"
  )
  add_dependencies(plant_replayd_test muon-hil-simd)
  add_test(NAME instrument.plant_replayd_test COMMAND plant_replayd_test)

  add_executable(muonctl_tunnel_tui_test
    tests/muonctl_tunnel_tui_test.cc
  )
  target_link_libraries(muonctl_tunnel_tui_test PRIVATE
    muonctl_lib
    muon_config_service_lib
  )
  if(TARGET muon_online_pipe_lib)
    target_link_libraries(muonctl_tunnel_tui_test PRIVATE muon_online_pipe_lib)
    target_compile_definitions(muonctl_tunnel_tui_test PRIVATE MUON_TEST_HAS_ONLINE_PIPE=1)
  endif()
  muon_apply_compile_options(muonctl_tunnel_tui_test PEDANTIC)
  target_compile_definitions(muonctl_tunnel_tui_test PRIVATE
    MUON_INSTRUMENT_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
    MUON_CTL_BIN_HINT="$<TARGET_FILE:muonctl>"
  )
  add_dependencies(muonctl_tunnel_tui_test muonctl)
  add_test(NAME instrument.muonctl_tunnel_tui_test COMMAND muonctl_tunnel_tui_test)
  set_tests_properties(instrument.muonctl_tunnel_tui_test PROPERTIES
    LABELS "instrument:FR-004;instrument:FR-005;instrument:FR-006;instrument:FR-007"
  )

  add_executable(muonctl_shell_repl_test
    tests/muonctl_shell_repl_test.cc
  )
  target_link_libraries(muonctl_shell_repl_test PRIVATE
    muonctl_lib
    Muon::WireFx3
    Threads::Threads
  )
  muon_apply_compile_options(muonctl_shell_repl_test PEDANTIC)
  target_compile_definitions(muonctl_shell_repl_test PRIVATE
    MUON_INSTRUMENT_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
    MUON_WORKSPACE_ROOT="${CMAKE_CURRENT_SOURCE_DIR}/.."
    MUON_ACTIVE_BUILD_PRESET_DIR="${_active_preset_name}"
    MUON_CTL_BIN_HINT="$<TARGET_FILE:muonctl>"
    MUON_DAQD_BIN_HINT="${_muon_daqd_hint}"
  )
  add_dependencies(muonctl_shell_repl_test muonctl)
  if(TARGET muon-daqd)
    add_dependencies(muonctl_shell_repl_test muon-daqd)
  endif()
  add_test(NAME instrument.muonctl_shell_repl_test COMMAND muonctl_shell_repl_test)
  set_tests_properties(instrument.muonctl_shell_repl_test PROPERTIES
    LABELS "instrument:FR-006;instrument:FR-007;ADR-032"
  )

  add_executable(instrument_wave2_qual_remediations_test
    tests/wave2_qual_remediations_test.cc
  )
  target_link_libraries(instrument_wave2_qual_remediations_test PRIVATE
    muon_station_host
    muon_config_service_lib
    Muon::Conditions
    $<BUILD_INTERFACE:Muon::Asio>
    nlohmann_json::nlohmann_json
    Threads::Threads
  )
  if(TARGET muon_online_pipe_lib)
    target_link_libraries(instrument_wave2_qual_remediations_test PRIVATE muon_online_pipe_lib)
    target_compile_definitions(instrument_wave2_qual_remediations_test PRIVATE
      MUON_TEST_HAS_ONLINE_PIPE=1
    )
  endif()
  muon_apply_compile_options(instrument_wave2_qual_remediations_test PEDANTIC)
  target_compile_definitions(instrument_wave2_qual_remediations_test PRIVATE
    MUON_INSTRUMENT_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
    MUON_WORKSPACE_ROOT="${CMAKE_CURRENT_SOURCE_DIR}/.."
    MUON_CTL_BIN_HINT="$<TARGET_FILE:muonctl>"
  )
  add_dependencies(instrument_wave2_qual_remediations_test muonctl)
  foreach(_tid TD-QUAL-23 TD-QUAL-22 TD-QUAL-21 TD-QUAL-18 TD-QUAL-17)
    add_test(NAME "instrument.${_tid}"
      COMMAND instrument_wave2_qual_remediations_test "[${_tid}]"
    )
    set_tests_properties("instrument.${_tid}" PROPERTIES
      LABELS "${_tid};instrument:FR-004;instrument:FR-005;instrument:FR-006;instrument:FR-007;instrument:wave2"
    )
  endforeach()

  add_executable(instrument_config_service_test
    config_service/tests/config_service_test.cc
  )
  target_link_libraries(instrument_config_service_test PRIVATE
    muon_station_host
    muon_config_service_lib
    $<BUILD_INTERFACE:Muon::Asio>
    $<BUILD_INTERFACE:nlohmann_json::nlohmann_json>
    SQLite3::SQLite3
  )
  target_compile_definitions(instrument_config_service_test PRIVATE
    MUON_INSTRUMENT_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}"
  )
  if(TARGET Muon::Core)
    target_compile_definitions(instrument_config_service_test PRIVATE MUON_CONFIG_SERVICE_HAS_CORE=1)
  endif()
  muon_apply_compile_options(instrument_config_service_test PEDANTIC)
  add_test(NAME instrument.config_service_test COMMAND instrument_config_service_test)
  set_tests_properties(instrument.config_service_test PROPERTIES LABELS "instrument:FR-008")

  if(TARGET muon_instrument_sdk)
    add_executable(instrument_sdk_cpp_test
      sdk/tests/instrument_sdk_cpp_test.cc
    )
    target_link_libraries(instrument_sdk_cpp_test PRIVATE
      muon_instrument_sdk
      muon_station_host
      $<BUILD_INTERFACE:Muon::Asio>
      Muon::Conditions
      Muon::WireFx3
      nlohmann_json::nlohmann_json
      Threads::Threads
    )
    muon_apply_compile_options(instrument_sdk_cpp_test PEDANTIC)
    add_test(NAME instrument.sdk_cpp_test COMMAND instrument_sdk_cpp_test)
    set_tests_properties(instrument.sdk_cpp_test PROPERTIES LABELS "instrument:FR-009;WS-004")

    if(TARGET muon_instrument_sdk_fx3)
      add_executable(instrument_sdk_fx3_test
        sdk/tests/instrument_sdk_fx3_test.cc
      )
      target_link_libraries(instrument_sdk_fx3_test PRIVATE
        Muon::InstrumentSdk::Fx3
        Muon::DaqCore
      )
      muon_apply_compile_options(instrument_sdk_fx3_test PEDANTIC)
      add_test(NAME instrument.sdk_fx3_test COMMAND instrument_sdk_fx3_test)
      set_tests_properties(instrument.sdk_fx3_test PROPERTIES LABELS "instrument:FR-009;ADR-023")
    endif()

    if(MUON_INSTRUMENT_BUILD_PYTHON AND NOT CMAKE_CROSSCOMPILING AND CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|AMD64)$")
      add_test(
        NAME instrument.sdk_python_test
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/sdk/tests/test_python_sdk.py
      )
      set_tests_properties(instrument.sdk_python_test PROPERTIES
        ENVIRONMENT "PYTHONPATH=${CMAKE_CURRENT_BINARY_DIR}/python"
        LABELS "instrument:FR-009;ADR-023"
      )
    endif()

    add_executable(instrument_sdk_c_abi_test
      sdk/tests/instrument_sdk_c_abi_test.c
    )
    set_target_properties(instrument_sdk_c_abi_test PROPERTIES
      C_STANDARD 11
      C_STANDARD_REQUIRED ON
      C_EXTENSIONS OFF
    )
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang")
      target_compile_options(instrument_sdk_c_abi_test PRIVATE -Wall -Wextra -Wpedantic)
    endif()
    target_link_libraries(instrument_sdk_c_abi_test PRIVATE muon_instrument_sdk)
    add_test(NAME instrument.sdk_c_abi_test COMMAND instrument_sdk_c_abi_test)
    set_tests_properties(instrument.sdk_c_abi_test PROPERTIES LABELS "instrument:FR-009;WS-004")

    add_executable(sdk_qt_compat_test
      sdk/tests/sdk_qt_compat_test.cc
    )
    target_link_libraries(sdk_qt_compat_test PRIVATE
      muon_instrument_sdk
      Muon::Backbone
      Muon::ContractsProto
      Threads::Threads
    )
    muon_apply_compile_options(sdk_qt_compat_test PEDANTIC)
    add_test(NAME instrument.sdk_qt_compat_test COMMAND sdk_qt_compat_test)
    set_tests_properties(instrument.sdk_qt_compat_test PROPERTIES LABELS "instrument:FR-009;WS-004")
  endif()

  if(TARGET muon_workbench_replay_lib)
    add_executable(instrument_workbench_replay_test
      workbench_replay/tests/workbench_replay_test.cc
    )
    target_link_libraries(instrument_workbench_replay_test PRIVATE
      muon_workbench_replay_lib
      Muon::Conditions
      Threads::Threads
    )
    target_compile_definitions(instrument_workbench_replay_test PRIVATE
      MUON_WORKSPACE_ROOT="${CMAKE_CURRENT_SOURCE_DIR}/.."
    )
    muon_apply_compile_options(instrument_workbench_replay_test PEDANTIC)
    add_test(NAME instrument.workbench_replay_test COMMAND instrument_workbench_replay_test)
    set_tests_properties(instrument.workbench_replay_test PROPERTIES LABELS "instrument:FR-010")
  endif()

  set(_inst_pkg_prefixes "${CMAKE_PREFIX_PATH}")
  if(DEFINED MuonContracts_DIR AND EXISTS "${MuonContracts_DIR}")
    get_filename_component(_muon_contracts_pfx "${MuonContracts_DIR}/../../.." REALPATH)
    list(APPEND _inst_pkg_prefixes "${_muon_contracts_pfx}")
  endif()
  if(DEFINED MuonBackbone_DIR AND EXISTS "${MuonBackbone_DIR}")
    get_filename_component(_muon_backbone_pfx "${MuonBackbone_DIR}/../../.." REALPATH)
    list(APPEND _inst_pkg_prefixes "${_muon_backbone_pfx}")
  endif()
  if(DEFINED MuonCore_DIR AND EXISTS "${MuonCore_DIR}")
    get_filename_component(_muon_core_pfx "${MuonCore_DIR}/../../.." REALPATH)
    list(APPEND _inst_pkg_prefixes "${_muon_core_pfx}")
  endif()
  if(DEFINED MuonDaq_DIR AND EXISTS "${MuonDaq_DIR}")
    get_filename_component(_muon_daq_pfx "${MuonDaq_DIR}/../../.." REALPATH)
    list(APPEND _inst_pkg_prefixes "${_muon_daq_pfx}")
  endif()
  list(REMOVE_DUPLICATES _inst_pkg_prefixes)
  string(REPLACE ";" "\\;" _inst_pkg_prefixes_escaped "${_inst_pkg_prefixes}")

  set(_inst_upstream_bdirs "")
  if(NOT MuonContracts_DIR AND TARGET muon_contracts_envelope)
    get_target_property(_inst_c_bdir muon_contracts_envelope BINARY_DIR)
    if(_inst_c_bdir)
      list(APPEND _inst_upstream_bdirs "${_inst_c_bdir}")
    endif()
  endif()
  if(NOT MuonBackbone_DIR AND TARGET muon_backbone)
    get_target_property(_inst_b_bdir muon_backbone BINARY_DIR)
    if(_inst_b_bdir)
      list(APPEND _inst_upstream_bdirs "${_inst_b_bdir}")
    endif()
  endif()
  if(NOT MuonCore_DIR AND TARGET muon_core_umbrella)
    get_target_property(_inst_core_bdir muon_core_umbrella BINARY_DIR)
    if(_inst_core_bdir)
      list(APPEND _inst_upstream_bdirs "${_inst_core_bdir}")
    endif()
  endif()
  if(NOT MuonDaq_DIR AND TARGET muon_daq_core)
    get_target_property(_inst_daq_bdir muon_daq_core BINARY_DIR)
    if(_inst_daq_bdir)
      list(APPEND _inst_upstream_bdirs "${_inst_daq_bdir}")
    endif()
  endif()
  string(JOIN "|" _inst_upstream_bdirs_joined ${_inst_upstream_bdirs})

  add_test(
    NAME instrument.package_consumer
    COMMAND "${CMAKE_COMMAND}"
      "-DINSTRUMENT_BINARY_DIR=${CMAKE_CURRENT_BINARY_DIR}"
      "-DEXTRA_PREFIX_PATH=${_inst_pkg_prefixes_escaped}"
      "-DUPSTREAM_BINARY_DIRS=${_inst_upstream_bdirs_joined}"
      "-DCONSUMER_C_FLAGS=${CMAKE_C_FLAGS}"
      "-DCONSUMER_CXX_FLAGS=${CMAKE_CXX_FLAGS}"
      "-DTEST_CONFIG=$<CONFIG>"
      -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/package_consumer.cmake"
  )
  set_tests_properties(instrument.package_consumer PROPERTIES LABELS "WS-004")
endif()
