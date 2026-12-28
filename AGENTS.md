# instrument: agent rules

Consolidated station host, slow-control domains, online pipeline, telemetry historian, HIL/workbench replay, SDK & unified operator CLI (`muon-stationd`, `muon-domaind`, `muon-regimed`, `muon-mbusd`, `muon-piped`, `muon-telemd`, `muon-hil-simd`, `muon-workbench-replayd`, `muonctl`), maturity `active`.
Platform rules: `../platform/AGENTS.md` (workspace root).

## Read first (every AI tool)

Start by reading `../platform/AGENTS.md`, then follow `muon-session`:
- explicit assignments first; otherwise orient via `../platform/work/index.yml`;
- verify and commit scoped changes on the shared task branch (`muon branch`).

- Spec index: [SPEC.md](SPEC.md).
- Dependencies (`ADR-015`, `ADR-019`, `ADR-032`, `ADR-033`): `../platform/cmake/MuonCMake.cmake`, `Muon::ContractsProto`, `Muon::WireFx3`, `Muon::Backbone`, `Muon::DaqCore` / `Muon::DaqHmi`, and `Muon::Core` (`online_pipe/` & `workbench_replay/`). Zero `third_party/` inside `instrument/`; **never link `libhv` or `libusb`**.
- Legacy references (read-only): `../legacy/config`.
- Verify: `cmake --preset dev && cmake --build --preset dev -j && ctest --preset dev --output-on-failure` (`muon verify instrument` from workspace root).

## Local hard rules

- Strictly C++17, zero compiler warnings (`-Wall -Wextra -Wpedantic`), Linux `x86_64` & ARM64 Buildroot compatible (`MUON_INSTRUMENT_BUILD_PYTHON=OFF` on embedded `cross` / `cross-test` presets per `ADR-032`).
- Three-Bus IPC (`ADR-033`): `Muon::Backbone` (`ControlBus`, `StateBus`, `DataBus`; `inproc://`, `ipc://`, `tcp://`), canonical sockets `muon-<svc>.{control,state,data}.ipc`, and single-publish `state/*`, `event/*`, `tap/*` topics (zero legacy topic aliases).
- Zero HTTP servers inside `instrument/` (`gateway/` owns outer HTTP/WS/SSE; `muonctl gateway` is a zero-`libhv` standalone Asio client).
- `InstrumentCore` and `StationCoreHost` use `ASIO_STANDALONE`, `ASIO_SEPARATE_COMPILATION`, and `asio::steady_timer` ONLY (ban `asio::system_timer`).
- Enforce all three `HFSM2` guardrails: `ContextT<CampaignContext&>`, `static_assert`-checked `ChangeTo<S>()`, `HFSM2_ENABLE_TRANSITION_HISTORY` ON / `HFSM2_ENABLE_STRUCTURE_REPORT` OFF.
