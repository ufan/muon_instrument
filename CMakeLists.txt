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
option(MUON_INSTRUMENT_BUILD_TESTS "Build instrument unit and integration tests" ${BUILD_TESTING})
muon_provide_quill()

set(_muon_stage_cfg "${CMAKE_BUILD_TYPE}")
if(NOT _muon_stage_cfg)
  set(_muon_stage_cfg "Debug")
endif()

if(UNIX AND NOT APPLE)
  set(CMAKE_INSTALL_RPATH "$ORIGIN;$ORIGIN/../${CMAKE_INSTALL_LIBDIR}")
  set(CMAKE_INSTALL_RPATH_USE_LINK_PATH TRUE)
endif()

# ---------------- Locate / Auto-stage Platform v3 Packages ----------------
if(NOT TARGET Muon::ContractsInstrument OR NOT TARGET Muon::WireFx3)
  set(_contracts_stage_dir "${CMAKE_CURRENT_BINARY_DIR}/_deps/contracts_stage")
  set(_contracts_build_dir "${CMAKE_CURRENT_BINARY_DIR}/_deps/contracts_build")
  get_filename_component(_stage_contracts_real "${_contracts_stage_dir}" REALPATH)

  set(_stage_contracts_from_sibling FALSE)
  if(DEFINED MuonContracts_DIR AND MuonContracts_DIR)
    get_filename_component(_cached_contracts_real "${MuonContracts_DIR}" REALPATH)
    string(FIND "${_cached_contracts_real}" "${_stage_contracts_real}/" _contracts_stage_pos)
    if(_contracts_stage_pos EQUAL 0)
      set(_stage_contracts_from_sibling TRUE)
    endif()
  endif()

  if(NOT _stage_contracts_from_sibling)
    find_package(MuonContracts CONFIG QUIET COMPONENTS
      WireFx3 ContractsEnvelope ContractsCommon ContractsLv ContractsHv ContractsGas
      ContractsEnv ContractsVibration ContractsPose ContractsDaq ContractsRegime
      ContractsTelemetry ContractsInstrument)
    if(NOT MuonContracts_FOUND)
      set(_stage_contracts_from_sibling TRUE)
    endif()
  endif()

  if(_stage_contracts_from_sibling AND NOT CMAKE_CROSSCOMPILING AND EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../contracts/CMakeLists.txt")
    set(_contracts_stage_flags_val
      "${_muon_stage_cfg}|${CMAKE_C_FLAGS}|${CMAKE_CXX_FLAGS}|${CMAKE_EXE_LINKER_FLAGS}|${CMAKE_SHARED_LINKER_FLAGS}")
    set(_contracts_stage_stamp "${_contracts_build_dir}/.muon_stage_flags")
    set(_contracts_stage_reconfigure FALSE)
    if(NOT EXISTS "${_contracts_build_dir}/CMakeCache.txt" OR
       NOT EXISTS "${_contracts_stage_dir}/lib/cmake/MuonContracts/MuonContractsConfig.cmake" OR
       NOT EXISTS "${_contracts_stage_stamp}")
      set(_contracts_stage_reconfigure TRUE)
    else()
      file(READ "${_contracts_stage_stamp}" _prev_contracts_stage_flags)
      if(NOT "${_prev_contracts_stage_flags}" STREQUAL "${_contracts_stage_flags_val}")
        set(_contracts_stage_reconfigure TRUE)
      endif()
    endif()
    if(_contracts_stage_reconfigure)
      message(STATUS "muon_instrument: configuring sibling ../contracts into ${_contracts_stage_dir}")
      execute_process(
        COMMAND "${CMAKE_COMMAND}"
          -S "${CMAKE_CURRENT_SOURCE_DIR}/../contracts"
          -B "${_contracts_build_dir}"
          -G "${CMAKE_GENERATOR}"
          "-DCMAKE_BUILD_TYPE=${_muon_stage_cfg}"
          "-DCMAKE_C_FLAGS=${CMAKE_C_FLAGS}"
          "-DCMAKE_CXX_FLAGS=${CMAKE_CXX_FLAGS}"
          "-DCMAKE_EXE_LINKER_FLAGS=${CMAKE_EXE_LINKER_FLAGS}"
          "-DCMAKE_SHARED_LINKER_FLAGS=${CMAKE_SHARED_LINKER_FLAGS}"
          "-DCMAKE_INSTALL_RPATH=\$ORIGIN"
          -DCMAKE_INSTALL_RPATH_USE_LINK_PATH=TRUE
          -DMUON_CONTRACTS_BUILD_WIRE=ON
          -DMUON_CONTRACTS_BUILD_PROTO=ON
          -DBUILD_TESTING=OFF
          "-DCMAKE_INSTALL_PREFIX=${_contracts_stage_dir}"
        RESULT_VARIABLE _contracts_cfg_rc
      )
      if(NOT _contracts_cfg_rc EQUAL 0)
        message(FATAL_ERROR "muon_instrument: failed to configure sibling ../contracts (${_contracts_cfg_rc})")
      endif()
      file(WRITE "${_contracts_stage_stamp}" "${_contracts_stage_flags_val}")
    endif()
    message(STATUS "muon_instrument: incrementally building/installing sibling ../contracts into ${_contracts_stage_dir}")
    execute_process(
      COMMAND "${CMAKE_COMMAND}" --build "${_contracts_build_dir}" --parallel
      RESULT_VARIABLE _contracts_bld_rc
    )
    if(NOT _contracts_bld_rc EQUAL 0)
      message(FATAL_ERROR "muon_instrument: failed to build sibling ../contracts (${_contracts_bld_rc})")
    endif()
    execute_process(
      COMMAND "${CMAKE_COMMAND}" --install "${_contracts_build_dir}"
      RESULT_VARIABLE _contracts_inst_rc
    )
    if(NOT _contracts_inst_rc EQUAL 0)
      message(FATAL_ERROR "muon_instrument: failed to install sibling ../contracts (${_contracts_inst_rc})")
    endif()
    unset(MuonContracts_DIR CACHE)
    list(PREPEND CMAKE_PREFIX_PATH "${_contracts_stage_dir}")
    if(UNIX AND NOT APPLE)
      list(APPEND CMAKE_BUILD_RPATH "${_contracts_stage_dir}/lib")
    endif()
  endif()

  if(NOT TARGET Muon::ContractsInstrument OR NOT TARGET Muon::WireFx3)
    find_package(MuonContracts CONFIG REQUIRED COMPONENTS
      WireFx3 ContractsEnvelope ContractsCommon ContractsLv ContractsHv ContractsGas
      ContractsEnv ContractsVibration ContractsPose ContractsDaq ContractsRegime
      ContractsTelemetry ContractsInstrument)
  endif()
endif()

if(NOT TARGET Muon::Backbone)
  set(_backbone_stage_dir "${CMAKE_CURRENT_BINARY_DIR}/_deps/backbone_stage")
  set(_backbone_build_dir "${CMAKE_CURRENT_BINARY_DIR}/_deps/backbone_build")
  get_filename_component(_stage_backbone_real "${_backbone_stage_dir}" REALPATH)

  set(_stage_backbone_from_sibling FALSE)
  if(DEFINED MuonBackbone_DIR AND MuonBackbone_DIR)
    get_filename_component(_cached_bb_real "${MuonBackbone_DIR}" REALPATH)
    string(FIND "${_cached_bb_real}" "${_stage_backbone_real}/" _bb_stage_pos)
    if(_bb_stage_pos EQUAL 0)
      set(_stage_backbone_from_sibling TRUE)
    endif()
  endif()

  if(NOT _stage_backbone_from_sibling)
    find_package(MuonBackbone CONFIG QUIET)
    if(NOT MuonBackbone_FOUND)
      set(_stage_backbone_from_sibling TRUE)
    endif()
  endif()

  if(_stage_backbone_from_sibling AND NOT CMAKE_CROSSCOMPILING AND EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../backbone/CMakeLists.txt")
    set(_backbone_stage_flags_val
      "${_muon_stage_cfg}|${CMAKE_PREFIX_PATH}|${CMAKE_C_FLAGS}|${CMAKE_CXX_FLAGS}|${CMAKE_EXE_LINKER_FLAGS}|${CMAKE_SHARED_LINKER_FLAGS}")
    set(_backbone_stage_stamp "${_backbone_build_dir}/.muon_stage_flags")
    set(_backbone_stage_reconfigure FALSE)
    if(NOT EXISTS "${_backbone_build_dir}/CMakeCache.txt" OR
       NOT EXISTS "${_backbone_stage_dir}/lib/cmake/MuonBackbone/MuonBackboneConfig.cmake" OR
       NOT EXISTS "${_backbone_stage_stamp}")
      set(_backbone_stage_reconfigure TRUE)
    else()
      file(READ "${_backbone_stage_stamp}" _prev_backbone_stage_flags)
      if(NOT "${_prev_backbone_stage_flags}" STREQUAL "${_backbone_stage_flags_val}")
        set(_backbone_stage_reconfigure TRUE)
      endif()
    endif()
    if(_backbone_stage_reconfigure)
      message(STATUS "muon_instrument: configuring sibling ../backbone into ${_backbone_stage_dir}")
      execute_process(
        COMMAND "${CMAKE_COMMAND}"
          -S "${CMAKE_CURRENT_SOURCE_DIR}/../backbone"
          -B "${_backbone_build_dir}"
          -G "${CMAKE_GENERATOR}"
          "-DCMAKE_BUILD_TYPE=${_muon_stage_cfg}"
          "-DCMAKE_C_FLAGS=${CMAKE_C_FLAGS}"
          "-DCMAKE_CXX_FLAGS=${CMAKE_CXX_FLAGS}"
          "-DCMAKE_EXE_LINKER_FLAGS=${CMAKE_EXE_LINKER_FLAGS}"
          "-DCMAKE_SHARED_LINKER_FLAGS=${CMAKE_SHARED_LINKER_FLAGS}"
          "-DCMAKE_INSTALL_RPATH=\$ORIGIN"
          -DCMAKE_INSTALL_RPATH_USE_LINK_PATH=TRUE
          "-DCMAKE_PREFIX_PATH=${CMAKE_PREFIX_PATH}"
          -DBUILD_TESTING=OFF
          "-DCMAKE_INSTALL_PREFIX=${_backbone_stage_dir}"
        RESULT_VARIABLE _bb_cfg_rc
      )
      if(NOT _bb_cfg_rc EQUAL 0)
        message(FATAL_ERROR "muon_instrument: failed to configure sibling ../backbone (${_bb_cfg_rc})")
      endif()
      file(WRITE "${_backbone_stage_stamp}" "${_backbone_stage_flags_val}")
    endif()
    message(STATUS "muon_instrument: incrementally building/installing sibling ../backbone into ${_backbone_stage_dir}")
    execute_process(
      COMMAND "${CMAKE_COMMAND}" --build "${_backbone_build_dir}" --parallel
      RESULT_VARIABLE _bb_bld_rc
    )
    if(NOT _bb_bld_rc EQUAL 0)
      message(FATAL_ERROR "muon_instrument: failed to build sibling ../backbone (${_bb_bld_rc})")
    endif()
    execute_process(
      COMMAND "${CMAKE_COMMAND}" --install "${_backbone_build_dir}"
      RESULT_VARIABLE _bb_inst_rc
    )
    if(NOT _bb_inst_rc EQUAL 0)
      message(FATAL_ERROR "muon_instrument: failed to install sibling ../backbone (${_bb_inst_rc})")
    endif()
    unset(MuonBackbone_DIR CACHE)
    list(PREPEND CMAKE_PREFIX_PATH "${_backbone_stage_dir}")
    if(UNIX AND NOT APPLE)
      list(APPEND CMAKE_BUILD_RPATH "${_backbone_stage_dir}/lib")
    endif()
  endif()

  if(NOT TARGET Muon::Backbone)
    find_package(MuonBackbone CONFIG REQUIRED)
  endif()
endif()

if(NOT TARGET Muon::Component OR NOT TARGET Muon::Conditions OR
   (MUON_INSTRUMENT_BUILD_ONLINE_PIPE AND NOT TARGET Muon::Core))
  set(_core_stage_dir "${CMAKE_CURRENT_BINARY_DIR}/_deps/core_stage")
  set(_core_build_dir "${CMAKE_CURRENT_BINARY_DIR}/_deps/core_build")
  get_filename_component(_stage_core_real "${_core_stage_dir}" REALPATH)
  if(MUON_INSTRUMENT_BUILD_ONLINE_PIPE)
    set(_core_req_comps Component Edm Conditions Pipeline Preprocess Recon Calibration Monitoring Qc Io Core)
  else()
    set(_core_req_comps Component Conditions)
  endif()

  set(_stage_core_from_sibling FALSE)
  if(DEFINED MuonCore_DIR AND MuonCore_DIR)
    get_filename_component(_cached_core_real "${MuonCore_DIR}" REALPATH)
    string(FIND "${_cached_core_real}" "${_stage_core_real}/" _core_stage_pos)
    if(_core_stage_pos EQUAL 0)
      set(_stage_core_from_sibling TRUE)
    endif()
  endif()

  if(NOT _stage_core_from_sibling)
    find_package(MuonCore CONFIG QUIET COMPONENTS ${_core_req_comps})
    if(NOT MuonCore_FOUND)
      set(_stage_core_from_sibling TRUE)
    endif()
  endif()

  if(_stage_core_from_sibling AND NOT CMAKE_CROSSCOMPILING AND EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/../core/CMakeLists.txt")
    set(_core_stage_flags_val
      "${_muon_stage_cfg}|${CMAKE_PREFIX_PATH}|${CMAKE_C_FLAGS}|${CMAKE_CXX_FLAGS}|${CMAKE_EXE_LINKER_FLAGS}|${CMAKE_SHARED_LINKER_FLAGS}")
    set(_core_stage_stamp "${_core_build_dir}/.muon_stage_flags")
    set(_core_stage_reconfigure FALSE)
    if(NOT EXISTS "${_core_build_dir}/CMakeCache.txt" OR
       NOT EXISTS "${_core_stage_dir}/lib/cmake/MuonCore/MuonCoreConfig.cmake" OR
       NOT EXISTS "${_core_stage_dir}/lib/libmuon_core_component.so" OR
       NOT EXISTS "${_core_stage_dir}/lib/libmuon_core_qc.so" OR
       NOT EXISTS "${_core_stage_stamp}")
      set(_core_stage_reconfigure TRUE)
    else()
      file(READ "${_core_stage_stamp}" _prev_core_stage_flags)
      if(NOT "${_prev_core_stage_flags}" STREQUAL "${_core_stage_flags_val}")
        set(_core_stage_reconfigure TRUE)
      endif()
    endif()
    if(_core_stage_reconfigure)
      message(STATUS "muon_instrument: configuring sibling ../core into ${_core_stage_dir}")
      execute_process(
        COMMAND "${CMAKE_COMMAND}"
          -S "${CMAKE_CURRENT_SOURCE_DIR}/../core"
          -B "${_core_build_dir}"
          -G "${CMAKE_GENERATOR}"
          "-DCMAKE_BUILD_TYPE=${_muon_stage_cfg}"
          "-DCMAKE_C_FLAGS=${CMAKE_C_FLAGS}"
          "-DCMAKE_CXX_FLAGS=${CMAKE_CXX_FLAGS}"
          "-DCMAKE_EXE_LINKER_FLAGS=${CMAKE_EXE_LINKER_FLAGS}"
          "-DCMAKE_SHARED_LINKER_FLAGS=${CMAKE_SHARED_LINKER_FLAGS}"
          "-DCMAKE_INSTALL_RPATH=\$ORIGIN"
          -DCMAKE_INSTALL_RPATH_USE_LINK_PATH=TRUE
          "-DCMAKE_PREFIX_PATH=${CMAKE_PREFIX_PATH}"
          -DBUILD_TESTING=OFF
          "-DCMAKE_INSTALL_PREFIX=${_core_stage_dir}"
        RESULT_VARIABLE _core_cfg_rc
      )
      if(NOT _core_cfg_rc EQUAL 0)
        message(FATAL_ERROR "muon_instrument: failed to configure sibling ../core (${_core_cfg_rc})")
      endif()
      file(WRITE "${_core_stage_stamp}" "${_core_stage_flags_val}")
    endif()
    message(STATUS "muon_instrument: incrementally building/installing sibling ../core into ${_core_stage_dir}")
    execute_process(
      COMMAND "${CMAKE_COMMAND}" --build "${_core_build_dir}" --parallel
      RESULT_VARIABLE _core_bld_rc
    )
    if(NOT _core_bld_rc EQUAL 0)
      message(FATAL_ERROR "muon_instrument: failed to build sibling ../core (${_core_bld_rc})")
    endif()
    execute_process(
      COMMAND "${CMAKE_COMMAND}" --install "${_core_build_dir}"
      RESULT_VARIABLE _core_inst_rc
    )
    if(NOT _core_inst_rc EQUAL 0)
      message(FATAL_ERROR "muon_instrument: failed to install sibling ../core (${_core_inst_rc})")
    endif()
    unset(MuonCore_DIR CACHE)
    list(PREPEND CMAKE_PREFIX_PATH "${_core_stage_dir}")
    if(UNIX AND NOT APPLE)
      list(APPEND CMAKE_BUILD_RPATH "${_core_stage_dir}/lib")
    endif()
  endif()

  if(NOT TARGET Muon::Component OR NOT TARGET Muon::Conditions OR
     (MUON_INSTRUMENT_BUILD_ONLINE_PIPE AND NOT TARGET Muon::Core))
    find_package(MuonCore CONFIG REQUIRED COMPONENTS ${_core_req_comps})
  endif()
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

add_executable(muon_mbusd
  hal/apps/muon_mbusd_main.cc
)
target_include_directories(muon_mbusd PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(muon_mbusd PRIVATE muon_hal CLI11::CLI11)
muon_apply_compile_options(muon_mbusd PEDANTIC)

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
    Muon::ContractsLv
    Muon::ContractsHv
    Muon::ContractsGas
    Muon::ContractsEnv
    Muon::ContractsVibration
    Muon::ContractsPose
    Muon::ContractsCommon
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

add_executable(muon_domaind
  domains/apps/muon_domaind_main.cc
)
target_include_directories(muon_domaind PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(muon_domaind PRIVATE muon_domains CLI11::CLI11)
muon_apply_compile_options(muon_domaind PEDANTIC)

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
    Muon::ContractsRegime
    Muon::ContractsCommon
    Muon::ContractsTelemetry
    Threads::Threads
  PRIVATE
    nlohmann_json::nlohmann_json
)
target_compile_definitions(muon_regime_server PRIVATE
  MUON_INSTRUMENT_GIT_SHA="${MUON_INSTRUMENT_GIT_SHA}"
)
muon_apply_compile_options(muon_regime_server PEDANTIC)

add_executable(muon_regimed
  regime/apps/muon_regimed_main.cc
)
target_include_directories(muon_regimed PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(muon_regimed PRIVATE
  muon_regime_server
  Muon::ContractsVibration
  Muon::Asio
  CLI11::CLI11
  nlohmann_json::nlohmann_json
  Threads::Threads
)
muon_apply_compile_options(muon_regimed PEDANTIC)

# ---------------- 4. muon_telem_tap ----------------
add_library(muon_telem_tap_lib SHARED
  telem_tap/src/telem_tap.cc
)
add_library(Muon::TelemTap ALIAS muon_telem_tap_lib)
set_target_properties(muon_telem_tap_lib PROPERTIES
  OUTPUT_NAME muon_telem_tap
  EXPORT_NAME TelemTap
  VERSION "${PROJECT_VERSION}"
  SOVERSION 0
)
target_include_directories(muon_telem_tap_lib
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/telem_tap/include>
    $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)
target_link_libraries(muon_telem_tap_lib
  PUBLIC
    Muon::Backbone
    Muon::ContractsTelemetry
    Muon::ContractsInstrument
    Muon::ContractsCommon
    Threads::Threads
  PRIVATE
    SQLite3::SQLite3
    $<BUILD_INTERFACE:nlohmann_json::nlohmann_json>
)
muon_apply_compile_options(muon_telem_tap_lib PEDANTIC)

add_executable(muon_telem_tap
  telem_tap/apps/muon_telem_tap_main.cc
)
target_include_directories(muon_telem_tap PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(muon_telem_tap PRIVATE
  muon_telem_tap_lib
  Muon::Asio
  Muon::Quill
  CLI11::CLI11
  Threads::Threads
)
muon_apply_compile_options(muon_telem_tap PEDANTIC)

# ---------------- 4a. muon_instrument_core (Muon::InstrumentCore shared pImpl control library) ----------------
add_library(muon_instrument_core SHARED
  instrument_core/src/control_statechart.cc
  instrument_core/src/guard_evaluator.cc
  instrument_core/src/instrument_journal.cc
  instrument_core/src/recipe_components.cc
  instrument_core/src/instrument_core.cc
  src/campaign_config.cc
  src/station_topology.cc
  src/station_poller.cc
  src/safety_supervisor_service.cc
  src/feedback_controller.cc
  src/extrinsics_synthesizer.cc
  src/conditions_bridge.cc
  src/instrument_coordinator.cc
  src/instrument_coordinator_bridge.cc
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
    Muon::ContractsInstrument
    Muon::ContractsCommon
    Threads::Threads
  PRIVATE
    $<BUILD_INTERFACE:Muon::SQLiteCpp>
    $<BUILD_INTERFACE:Muon::Jsoncons>
    $<BUILD_INTERFACE:Muon::Hfsm2>
    $<BUILD_INTERFACE:Muon::Asio>
    $<BUILD_INTERFACE:Muon::TomlPlusPlus>
    $<BUILD_INTERFACE:nlohmann_json::nlohmann_json>
    SQLite3::SQLite3
    Muon::ContractsTelemetry
    Muon::ContractsDaq
    Muon::ContractsLv
    Muon::ContractsHv
    Muon::ContractsGas
    Muon::ContractsEnv
    Muon::ContractsVibration
    Muon::ContractsPose
    Muon::ContractsRegime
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
    Muon::ContractsInstrument
    Muon::ContractsCommon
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
target_include_directories(muon_instrument_adapters
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
)
target_link_libraries(muon_instrument_adapters
  PUBLIC
    muon_instrument_core
    Muon::Backbone
    Muon::ContractsInstrument
    Muon::ContractsTelemetry
    Muon::ContractsDaq
    Muon::ContractsLv
    Muon::ContractsHv
    Muon::ContractsGas
    Muon::ContractsEnv
    Muon::ContractsVibration
    Muon::ContractsPose
    Muon::ContractsRegime
    Muon::ContractsCommon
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
    muon_telem_tap_lib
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

add_executable(muon_stationd
  apps/muon_stationd_main.cc
)
target_link_libraries(muon_stationd PRIVATE
  muon_station_host
  $<BUILD_INTERFACE:Muon::Asio>
  SQLite3::SQLite3
  Muon::Quill
  CLI11::CLI11
)
muon_apply_compile_options(muon_stationd PEDANTIC)

add_executable(muon_plant_replayd
  apps/muon_plant_replayd_main.cc
)
target_include_directories(muon_plant_replayd PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(muon_plant_replayd PRIVATE
  muon_domains
  muon_hal
  muon_regime_core
  Muon::Backbone
  Muon::ContractsInstrument
  Muon::ContractsRegime
  Muon::ContractsDaq
  Muon::ContractsCommon
  Muon::Quill
  CLI11::CLI11
  nlohmann_json::nlohmann_json
  Threads::Threads
)
muon_apply_compile_options(muon_plant_replayd PEDANTIC)

add_library(muonctl_lib STATIC
  apps/muonctl_hw.cc
  apps/muonctl_support.cc
  apps/muonctl_tui.cc
)
target_include_directories(muonctl_lib PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/include
  ${CMAKE_CURRENT_SOURCE_DIR}/apps
)
target_link_libraries(muonctl_lib
  PUBLIC
    muon_instrument_core
    muon_hal
    SQLite3::SQLite3
    Muon::Backbone
    Muon::ContractsInstrument
    Muon::ContractsTelemetry
    Muon::ContractsDaq
    Muon::ContractsLv
    Muon::ContractsHv
    Muon::ContractsGas
    Muon::ContractsEnv
    Muon::ContractsVibration
    Muon::ContractsPose
    Muon::ContractsRegime
    Muon::ContractsCommon
    Muon::Ftxui
    nlohmann_json::nlohmann_json
    Threads::Threads
  PRIVATE
    $<BUILD_INTERFACE:Muon::Asio>
    Muon::TomlPlusPlus
)
if(DEFINED MUON_CONTRACTS_DESCRIPTOR_DIR)
  target_compile_definitions(muonctl_lib PUBLIC
    MUON_CONTRACTS_DESCRIPTOR_DIR="${MUON_CONTRACTS_DESCRIPTOR_DIR}"
  )
endif()
if(DEFINED MUON_CONTRACTS_DESCRIPTOR_FILE)
  target_compile_definitions(muonctl_lib PUBLIC
    MUON_CONTRACTS_DESCRIPTOR_FILE="${MUON_CONTRACTS_DESCRIPTOR_FILE}"
  )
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

  # 6b. Muon::InstrumentSdk — C++17 + C99/C11 ABI Host Instrument Runtime SDK (libmuon_instrument_sdk.so)
  add_library(muon_instrument_sdk SHARED
    sdk/src/client_session.cc
    sdk/src/instrument_runtime.cc
  )
  add_library(Muon::InstrumentSdk ALIAS muon_instrument_sdk)
  set_target_properties(muon_instrument_sdk PROPERTIES
    OUTPUT_NAME muon_instrument_sdk
    EXPORT_NAME InstrumentSdk
    VERSION "${PROJECT_VERSION}"
    SOVERSION 0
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
      muon_online_pipe_lib
      muon_domains
      muon_hal
      muon_config_service_lib
      Muon::Backbone
      Muon::Core
      Muon::ContractsInstrument
      Muon::ContractsTelemetry
      Muon::ContractsDaq
      Muon::ContractsHv
      Muon::ContractsRegime
      Muon::ContractsCommon
      Muon::WireFx3
      $<BUILD_INTERFACE:nlohmann_json::nlohmann_json>
  )
  muon_apply_compile_options(muon_instrument_sdk PEDANTIC)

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
      Muon::ContractsTelemetry
      Muon::ContractsCommon
      Threads::Threads
    PRIVATE
      muon_online_pipe_lib
      Muon::Core
      Muon::WireFx3
      $<BUILD_INTERFACE:nlohmann_json::nlohmann_json>
  )
  muon_apply_compile_options(muon_workbench_replay_lib PEDANTIC)

  add_executable(muon_workbench_replayd
    workbench_replay/apps/muon_workbench_replayd_main.cc
  )
  target_include_directories(muon_workbench_replayd PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/include)
  target_link_libraries(muon_workbench_replayd PRIVATE
    muon_workbench_replay_lib
    Muon::Quill
    CLI11::CLI11
    Threads::Threads
  )
  muon_apply_compile_options(muon_workbench_replayd PEDANTIC)
endif()

# ADR-019 DAG purity guard: zero libhv or libusb anywhere inside instrument/ link graphs!
muon_assert_targets_forbid_links(
  TARGETS
    muon_hal
    muon_domains
    muon_telem_tap_lib
    muon_instrument_core
    muon_config_service_lib
    muon_stationd
    muonctl
    muon_instrument_sdk
    muon_workbench_replay_lib
  FORBIDDEN
    PkgConfig::LIBUSB
    usb-1.0
    Muon::Libhv
    Muon::LibHv
    muon_hv_static
    hv_static
    hv
  MESSAGE "DAG purity violation: instrument must NEVER link libhv or libusb"
)

install(DIRECTORY
  hal/include/
  domains/include/
  telem_tap/include/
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

install(TARGETS
  muon_mbusd
  muon_domaind
  muon_regimed
  muon_telem_tap
  muon_stationd
  muon_plant_replayd
  muonctl
  RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)
if(TARGET muon_online_pipe)
  install(TARGETS muon_online_pipe RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
endif()
if(TARGET muon_workbench_replayd)
  install(TARGETS muon_workbench_replayd RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
endif()

if(TARGET muon_online_pipe_lib)
  set(_muon_instrument_has_online_pipe "ON")
else()
  set(_muon_instrument_has_online_pipe "OFF")
endif()

set(_muon_instrument_export_targets
  muon_hal
  muon_domains
  muon_telem_tap_lib
  muon_instrument_core
  muon_config_service_lib
)
if(TARGET muon_instrument_sdk)
  list(APPEND _muon_instrument_export_targets muon_instrument_sdk)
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

  # Optional hints for sibling v3 binaries (muon_daqd, muon-pipe, muon_gatewayd) for live E2E.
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
  if(DEFINED MUON_CALIB_BIN_HINT AND NOT MUON_CALIB_BIN_HINT MATCHES "muon-pipe$")
    unset(MUON_CALIB_BIN_HINT CACHE)
  endif()
  find_program(MUON_DAQD_BIN_HINT NAMES muon_daqd PATHS ${_muon_bin_hints} NO_DEFAULT_PATH CMAKE_FIND_ROOT_PATH_BOTH)
  find_program(MUON_CALIB_BIN_HINT NAMES muon-pipe PATHS ${_muon_bin_hints} NO_DEFAULT_PATH CMAKE_FIND_ROOT_PATH_BOTH)
  find_program(MUON_GATEWAYD_BIN_HINT NAMES muon_gatewayd PATHS ${_muon_bin_hints} NO_DEFAULT_PATH CMAKE_FIND_ROOT_PATH_BOTH)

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
    MUON_DAQD_BIN_HINT="$<IF:$<BOOL:${MUON_DAQD_BIN_HINT}>,${MUON_DAQD_BIN_HINT},>"
    MUON_CALIB_BIN_HINT="$<IF:$<BOOL:${MUON_CALIB_BIN_HINT}>,${MUON_CALIB_BIN_HINT},>"
    MUON_ONLINE_PIPE_BIN_HINT="$<IF:$<TARGET_EXISTS:muon_online_pipe>,$<TARGET_FILE:muon_online_pipe>,>"
  )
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
    MUON_DAQD_BIN_HINT="$<IF:$<BOOL:${MUON_DAQD_BIN_HINT}>,${MUON_DAQD_BIN_HINT},>"
    MUON_CALIB_BIN_HINT="$<IF:$<BOOL:${MUON_CALIB_BIN_HINT}>,${MUON_CALIB_BIN_HINT},>"
    MUON_GATEWAYD_BIN_HINT="$<IF:$<BOOL:${MUON_GATEWAYD_BIN_HINT}>,${MUON_GATEWAYD_BIN_HINT},>"
    MUON_ONLINE_PIPE_BIN_HINT="$<IF:$<TARGET_EXISTS:muon_online_pipe>,$<TARGET_FILE:muon_online_pipe>,>"
  )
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

  add_executable(instrument_telem_tap_test
    telem_tap/tests/telem_tap_test.cc
  )
  target_link_libraries(instrument_telem_tap_test PRIVATE
    muon_telem_tap_lib SQLite3::SQLite3 nlohmann_json::nlohmann_json Threads::Threads
  )
  muon_apply_compile_options(instrument_telem_tap_test PEDANTIC)
  add_test(NAME instrument.telem_tap_test COMMAND instrument_telem_tap_test)

  add_executable(plant_replayd_test
    tests/plant_replayd_test.cc
  )
  target_link_libraries(plant_replayd_test PRIVATE
    muon_domains
    muon_hal
    Muon::Backbone
    Muon::ContractsInstrument
    Muon::ContractsRegime
    Muon::ContractsDaq
    Muon::ContractsCommon
    nlohmann_json::nlohmann_json
    Threads::Threads
  )
  muon_apply_compile_options(plant_replayd_test PEDANTIC)
  target_compile_definitions(plant_replayd_test PRIVATE
    MUON_PLANT_REPLAYD_BIN="$<TARGET_FILE:muon_plant_replayd>"
  )
  add_dependencies(plant_replayd_test muon_plant_replayd)
  add_test(NAME instrument.plant_replayd_test COMMAND plant_replayd_test)

  add_executable(muonctl_tunnel_tui_test
    tests/muonctl_tunnel_tui_test.cc
  )
  target_link_libraries(muonctl_tunnel_tui_test PRIVATE
    muonctl_lib
    muon_config_service_lib
  )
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
      Muon::Conditions
      Muon::WireFx3
      nlohmann_json::nlohmann_json
      Threads::Threads
    )
    muon_apply_compile_options(instrument_sdk_cpp_test PEDANTIC)
    add_test(NAME instrument.sdk_cpp_test COMMAND instrument_sdk_cpp_test)
    set_tests_properties(instrument.sdk_cpp_test PROPERTIES LABELS "instrument:FR-009;WS-004")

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
      Muon::ContractsTelemetry
      Muon::ContractsDaq
      Muon::ContractsCommon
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
  list(REMOVE_DUPLICATES _inst_pkg_prefixes)
  string(REPLACE ";" "\\;" _inst_pkg_prefixes_escaped "${_inst_pkg_prefixes}")

  add_test(
    NAME instrument.package_consumer
    COMMAND "${CMAKE_COMMAND}"
      "-DINSTRUMENT_BINARY_DIR=${CMAKE_CURRENT_BINARY_DIR}"
      "-DMUON_WORKSPACE_ROOT=${CMAKE_CURRENT_SOURCE_DIR}/.."
      "-DEXTRA_PREFIX_PATH=${_inst_pkg_prefixes_escaped}"
      "-DCONSUMER_C_FLAGS=${CMAKE_C_FLAGS}"
      "-DCONSUMER_CXX_FLAGS=${CMAKE_CXX_FLAGS}"
      "-DTEST_CONFIG=$<CONFIG>"
      -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/package_consumer.cmake"
  )
  set_tests_properties(instrument.package_consumer PROPERTIES LABELS "WS-004")
endif()
