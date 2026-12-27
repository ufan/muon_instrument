# instrument: agent rules

Instrument coordinator & consolidated station host (`muon_stationd`, `muon_instrumentd`, `muon_online_pipe`, `muonctl`), maturity `incubating`.
Platform rules: `../platform/AGENTS.md` (also generated at the workspace root).

## Read first (every AI tool)

Start by reading `../platform/AGENTS.md`, then follow `muon-session`:
- explicit assignments first; otherwise orient via `../platform/work/index.yml`;
- verify and commit scoped changes on the shared task branch (`muon branch`).

- Spec index: [SPEC.md](SPEC.md).
- Dependencies (`ADR-015`, `ADR-019`): `../platform/cmake/MuonCMake.cmake`, `Muon::ContractsProto`, `Muon::WireFx3`, `Muon::Backbone`, and `Muon::Core` (`online_pipe/` only). Zero `third_party/` inside `instrument/`; **never link `libhv` or `libusb`**.
- Legacy references (read-only): `../legacy/config`.
- Verify: `cmake --preset dev && cmake --build --preset dev -j && ctest --preset dev --output-on-failure` (`muon verify instrument` from workspace root).

## Local hard rules

- Strictly C++17, zero compiler warnings (`-Wall -Wextra -Wpedantic`), Linux x86_64 & ARM64 Buildroot compatible.
- All IPC uses `Muon::Backbone` (`Protobuf + ZeroMQ + Standalone Asio`, supporting `inproc://` `BackboneContext(0)`, `ipc://`, and `tcp://`). Zero HTTP servers/clients inside `instrument/` (`gateway/` owns HTTP/WS/SSE).
- `InstrumentCore` and `StationCoreHost` use `ASIO_STANDALONE`, `ASIO_SEPARATE_COMPILATION`, and `asio::steady_timer` ONLY (ban `asio::system_timer`).
- Enforce all three `HFSM2` guardrails: `ContextT<CampaignContext&>`, `static_assert`-checked `ChangeTo<S>()`, `HFSM2_ENABLE_TRANSITION_HISTORY` ON / `HFSM2_ENABLE_STRUCTURE_REPORT` OFF.
