# muon_instrument

Consolidated v3 instrument station host (`muon_stationd`), campaign coordinator (`muon_instrumentd`), slow-control domain services (`hal/`, `domains/`), context fusion (`regime/`), online reconstruction pipeline (`online_pipe/`), telemetry projector (`telem_tap/`), multi-domain live replay plant (`muon_plant_replayd`), and operator CLI (`muonctl`), implementing `ADR-015`–`ADR-021`.

## Architecture (Platform v3)

- **Zero vendored `third_party/` & zero HTTP/`libhv`**: consumes shared dependencies via `platform/cmake/MuonCMake.cmake` and talks strictly over `Muon::Backbone` (`Protobuf + ZeroMQ + Standalone Asio` over `inproc://`, `ipc://`, or `tcp://`). Outer HTTP/WS/SSE lives exclusively in `gateway/`.
- **Consolidated `muon_stationd`**: hosts `lv`, `hv`, `gas`, `env/*`, `vibration/*`, `pose` + `RegimeEngine` + `StationCoreHost` (`Muon::InstrumentCore`) over one shared `BackboneContext` (`io_threads=0` in pure `inproc://` mode; `io_threads=1` when `--ipc-dir` is enabled), talking to external `muon_daqd` and `muon_online_pipe` over Backbone RPC/StateBus.
- **`online_pipe/` (`muon_online_pipe`)**: subscribes to `muon_daqd` `SlabStore` channels via a bounded slab queue (`drop_oldest_on_overflow`, `slabs_dropped_overflow` telemetry, per-slab `host_mono_ns` preservation), executes `Muon::Core` `oneTBB` pipelines + `Muon::Qc` (feeding `RECALIBRATION_NEEDED` alerts back to `Muon::InstrumentCore`), writes bounded rotated track MCAP segments (`--tracks-max-segment-bytes`, `--tracks-max-segment-seconds`, `--tracks-max-retained-segments`), and exposes dynamic `XPUB` `NodeTap` (`tap/pipeline/<stage>`) + `pipeline/metrics` + `ConfigureTap` RPC with clean `SIGTERM` drain and `systemd` watchdog keepalive.
- **`telem_tap/` (`muon_telem_tap`)**: bounded SQLite WAL spool (`--max-sqlite-rows` with periodic `PRAGMA wal_checkpoint(TRUNCATE)`) + bounded JSONL spool (`--max-spool-bytes`).
- **Live Multi-Domain Replay Plant (`muon_plant_replayd` + `tools/replay_feeder/`)**: direct read-only MySQL + MongoDB chunked prefetcher (`db_stream_prefetcher.py`) driving 5 Gen-1 Modbus-TCP buses + TBM `RegimeService` + synchronized `muon_replay` for hardware-less `OK3568-C` validation.
- **Station Bundles (`config/{shentie_device_3,shentie_device_4,muon_150test,ok3568_replay_bench}/`)**: per-station `device_map.toml`, `station_topology.toml`, standalone `gateway.toml`, and campaign configs, preflight-checked via `muon station validate <config-dir> --strict`.
- **Safety & Determinism**: 3-region orthogonal `HFSM2` statechart (`SafetySupervisor` × `CampaignLifecycle` × `OperationalContext`), monotonic `asio::steady_timer` only, single-writer SQLite WAL `ConditionsBridge` + `ExtrinsicsSynthesizer`, and `systemd` `Type=notify` + `WatchdogSec=15s` supervision.

## Build & Verify

```bash
cmake --preset dev
cmake --build --preset dev -j
ctest --preset dev --output-on-failure
```
