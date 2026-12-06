# muon_instrument

Consolidated v3 instrument station host (`muon_stationd`), campaign coordinator (`muon_instrumentd`), slow-control domain services (`hal/`, `domains/`), context fusion (`regime/`), online reconstruction pipeline (`online_pipe/`), telemetry projector (`telem_tap/`), and operator CLI (`muonctl`), implementing `ADR-015`–`ADR-019`.

## Architecture (Platform v3)

- **Zero vendored `third_party/` & zero HTTP/`libhv`**: consumes shared dependencies via `platform/cmake/MuonCMake.cmake` and talks strictly over `Muon::Backbone` (`Protobuf + ZeroMQ + Standalone Asio` over `inproc://`, `ipc://`, or `tcp://`). Outer HTTP/WS/SSE lives exclusively in `gateway/`.
- **Consolidated `muon_stationd`**: hosts `lv`, `hv`, `gas`, `env/*`, `vibration/*`, `pose` + `RegimeEngine` + `InstrumentCoordinator` over one shared `BackboneContext` (`io_threads=0` in pure `inproc://` mode; `io_threads=1` when `--ipc-dir` is enabled), talking to external `muon_daqd` and `muon_online_pipe` over Backbone RPC/StateBus.
- **`online_pipe/` (`muon_online_pipe`)**: subscribes to `muon_daqd` `SlabStore` channels, executes `Muon::Core` `oneTBB` pipelines, and exposes dynamic `XPUB` `NodeTap` (`tap/pipeline/<stage>`) + `pipeline/metrics` + `ConfigureTap` RPC.
- **Safety & Determinism**: 3-region orthogonal `HFSM2` statechart (`SafetySupervisor` × `CampaignLifecycle` × `OperationalContext`), monotonic `asio::steady_timer` only, single-writer SQLite WAL `ConditionsBridge` + `ExtrinsicsSynthesizer`.

## Build & Verify

```bash
cmake --preset dev
cmake --build --preset dev -j
ctest --preset dev --output-on-failure
```
