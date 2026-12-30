# station-domains Specification

## Purpose
Defines optional transport-decoupled station slow-control/sensor domains, `muon_regimed` context fusion, single-writer `ConditionsBridge`, and bounded `muon_telem_tap` persistence (`FR-003`, `FR-005`, `ADR-018`, `ADR-019`).

## Requirements

### Requirement: Optional topology-driven domains and single-writer ConditionsBridge
`muon_stationd` SHALL instantiate only the slow-control and sensor domains enabled in `station_topology.toml` over `device_map.toml` transports (`muon_hal` / `muon_mbusd` / replay), commit `conditions.db` IOVs exclusively through single-writer `ConditionsBridge` + `ExtrinsicsSynthesizer`, and cap `muon_telem_tap` SQLite storage with clean WAL truncation on shutdown. Refines `FR-005` (`ADR-018`, `ADR-019`).

#### Scenario: Lab bench topology disables absent field sensors
- **WHEN** `station_topology.toml` disables absent gas, TBM, or external vibration domains
- **THEN** `muon_stationd` runs cleanly without polling disabled buses while active domains publish telemetry and conditions normally

### Requirement: Dual-timestamp operational context fusion and backfill isolation
`muon_regimed` (and intrinsic DQM fallback) SHALL fuse vibration, regime, and coherent-noise indicators preserving both `event_time_utc_ns` and `ingested_at_utc_ns` so delayed historical log imports generate revisioned backfill intervals without perturbing live acquisition control. Refines `FR-003` (`ADR-018`).

#### Scenario: Delayed TBM excavation ring log arrives hours after occurrence
- **WHEN** a historical ring record is ingested with past `event_time_utc_ns`
- **THEN** a revisioned historical operational-context IOV is recorded without triggering a live `PausedExcavating` transition

### Requirement: Read-only SQLite telemetry rollup history service
`muon_telem_tap` (standalone and embedded in `muon_stationd` when `history_rpc_endpoint` is configured) SHALL serve thread-safe read-only `1m` and `10m` SQLite rollups over `muon.v1.TelemetryHistoryService/QueryRollups` (`FR-005`, `ADR-022`).

#### Scenario: QueryRollups serves filtered 1m and auto-selected 10m series
- **WHEN** a Backbone RPC client calls `TelemetryHistoryService/QueryRollups` with `metric_keys` and a time range
- **THEN** `TelemTap` returns `source = "telem_tap_sqlite"` series with bucketed `count`, `min_val`, `max_val`, and `mean_val = sum / count`

### Requirement: Role-partitioned station configuration governance and live safety lock
`StationConfigService` (`muon.v1.ConfigService`) SHALL validate staged TOML and profile references without mutating disk, enforce live `daq_active || max_hv_abs_v > 50.0` safety locks on apply and rollback (`force_safe_only` permitting `[ui]` metadata only), write `.revisions/` snapshots atomically, and compile-check pipeline profiles (`FR-008`, `ADR-022`).

#### Scenario: Live HV above 50 V blocks hardware bus mutations even with force_safe_only
- **WHEN** `ApplyStationConfig` stages a `device_map.toml` or hardware topology change while `max_hv_abs_v > 50.0` or `daq_active` is `true`
- **THEN** `StationConfigService` rejects the mutation with `ok = false` and leaves on-disk configuration files untouched

### Requirement: Daemon-free inproc Host Instrument Runtime SDK and Qt-ready IClientSession seam
`Muon::InstrumentSdk` (`libmuon_instrument_sdk.so`) SHALL expose Qt `moc`-clean C++17 `InstrumentRuntime`, transport-agnostic `IClientSession` (`inproc://` and `ipc://`/`tcp://` Backbone), and C11 ABI `instrument_sdk.h` providing `WireFx3` frame injection, binary Protobuf push subscriptions with edge-triggered GUI-thread wakeup/drain hooks, and active-run/HV close safety guards (`FR-009`, `ADR-022`, `WS-004`).

#### Scenario: Window-close safety guard blocks close while run active or HV energized
- **WHEN** `CanCloseSafely` (`muon_sdk_can_close_safely`) is queried during an active acquisition run or while any HV channel exceeds `50.0 V`
- **THEN** the SDK reports `false` (`0`) until the run stops and HV ramps below `50.0 V`

#### Scenario: Edge-triggered wakeup marshals binary Protobuf push callbacks onto the GUI thread
- **WHEN** a native C++ or C client registers a wakeup notifier and subscribes to `"pipeline/"` on `IClientSession` or `muon_sdk_subscribe_push`
- **THEN** background StateBus arrivals trigger an edge wakeup without invoking widget callbacks on the I/O thread, and `DrainPendingCallbacks` (`muon_sdk_drain_callbacks`) delivers `RawTopicSample` binary Protobuf payloads (`muon.v1.PipelineMetricsSnapshot`) strictly on the calling GUI thread

### Requirement: Single-truth `station.extrinsics` topology and `ConditionsBridge` v3
`station_topology.toml` SHALL reject `[site]` sections (migrating surveying pose into `station.extrinsics` genesis), and `ConditionsBridge`, `StationHost`, `StationConfigService`, and `OnlinePipeApp` SHALL resolve file-or-directory `--conditions-db` paths seamlessly over `SqliteConditionsStoreV3` (`0x4D434E33`) + `ContinuousStreamGate`. Refines `FR-005`, `FR-006` (`ADR-026`, `OD-05`).

#### Scenario: Strict station validation rejects legacy `[site]` and ConditionsBridge uses v3 store
- **WHEN** `muon station validate --strict` inspects all 4 station configs and `ConditionsBridge` persists live telemetry
- **THEN** `[site]` is absent from every `station_topology.toml` and `conditions.db` uses `0x4D434E33` schema with `ContinuousStreamGate` filtering

### Requirement: Automatic `<run_dir>/conditions.cond.db.zst` export on seal and boot recovery
`muon_stationd` SHALL atomically export `<run_dir>/conditions.cond.db.zst` (`LIVE_ONLINE` single-file SQLite v3 snapshot) whenever an acquisition segment seals and during boot recovery. Refines `FR-005` (`ADR-026`, `COND-8`).

#### Scenario: Segment seal and boot recovery materialize conditions.cond.db.zst
- **WHEN** `muon_stationd` finishes sealing a capture segment or completes startup boot recovery
- **THEN** `<run_dir>/conditions.cond.db.zst` is written atomically and deserializes cleanly as a valid `0x4D434E33` store

### Requirement: Persistent `InstrumentSdk` `conditions_dir` and sensorless Case 2 seeding
`Muon::InstrumentSdk` (`InstrumentRuntime`) SHALL persist `conditions_dir` across stop/start restarts (never wiping `conditions.db` on `Stop()`) and seed nominal `t=0` baselines for sensorless Case 2 host setups. Refines `FR-009` (`ADR-026`, `ADR-027`).

#### Scenario: Case 2 SDK restart preserves persisted conditions_dir epochs
- **WHEN** `InstrumentRuntime` initializes in sensorless Case 2 mode, stops acquisition, and restarts against the same `conditions_dir`
- **THEN** `t=0` nominal epochs seed on first launch and previously persisted epochs reload intact after restart

### Requirement: Isolated `WorkbenchReplayService` overlays and `muonctl conditions` verbs
`WorkbenchReplayService/StartReplaySession` SHALL evaluate optional `conditions_overlay_patch_toml`, `condition_set`, and `eval_mode` in an isolated overlay without mutating live `conditions.db`, and `muonctl conditions` SHALL expose `{status, history, diff-staged, apply, rollback, export-delta}`. Refines `FR-007`, `FR-010` (`ADR-026`, `ADR-027`).

#### Scenario: Replay overlay isolation and muonctl break-glass rollback
- **WHEN** `StartReplaySession` supplies `conditions_overlay_patch_toml` or an operator runs `muonctl conditions rollback`
- **THEN** replay reflects the overlay without mutating live `conditions.db`, and `muonctl conditions` executes status/history/diff/apply/rollback/export-delta cleanly

### Requirement: Proxy-only mutating domain path, core-held leases, and local `SO_PEERCRED` break-glass
Domain daemons and `muon_daqd` SHALL require `InstrumentCore` lease ownership (`require_lease_for_commands = true`) outside `daq_only` loopback mode, restrict `FORCE_RECLAIM` to core or local break-glass principals, and allow `muonctl --break-glass` solely via `SO_PEERCRED` on local `ipc://` sockets while latching `Fault(break_glass)` upon core recovery. Refines `FR-004`, `FR-005`, `FR-007` (`ADR-023`, `ADR-025`).

#### Scenario: Remote or unleased mutating domain command rejected; local SO_PEERCRED break-glass succeeds and latches recovery fault
- **WHEN** an external client without the `InstrumentCore` lease sends a mutating HV command directly to a domain daemon, versus an operator invoking local `muonctl --break-glass` over UNIX IPC
- **THEN** the unleased direct call fails `Authorize() == false`, whereas local `SO_PEERCRED` `--break-glass` executes recovery, logs locally, and causes `InstrumentCore` to latch `Fault(break_glass)` upon reconnection

### Requirement: Commissioning-time `deployment_profile` and `recipe` governance in `ConfigService`
`StationConfigService` SHALL manage versioned T2 `deployment_profile` and `recipe` artifacts layered `base -> product -> site`, validate step/policy references against T0 compiled registries, allow hot-swap strictly in `Idle`, and expose full 9-state `DaqFsmState` (`Starting` / `Stopping`) across coordinator status and `muonctl`. Refines `FR-005` and `FR-008` (`ADR-023`).

#### Scenario: Hot-swapping deployment profile or recipe rejected outside Idle
- **WHEN** an engineer applies a modified T2 `recipe` or `deployment_profile` via `ConfigService` while `Lifecycle` is `Acquiring`
- **THEN** `StationConfigService` rejects the hot-swap with a guard error and preserves the active revision

### Requirement: Unified `InstrumentCore` host runtime, `Muon::InstrumentSdk::Fx3`, and Python bindings
`Muon::InstrumentSdk` (`InstrumentRuntime` + C ABI v1) SHALL embed `Muon::InstrumentCore` with `daq_only` support, export optional `Muon::InstrumentSdk::Fx3` (`libusb`) separately so base SDK stays `libusb`-free, and provide GIL-safe `nanobind` `abi3` Python bindings. Refines `FR-005`, `FR-009` (`ADR-019`, `ADR-023`).

#### Scenario: Identical Python client controls inproc desktop FX3 and remote `shentie-device-3` without core changes
- **WHEN** a user runs the same `nanobind` Python `InstrumentClient` script against local `InstrumentRuntime` (`Muon::InstrumentSdk::Fx3` + mock/USB driver plugin) and against remote `muon_stationd`
- **THEN** both targets report compatible `InstrumentStatus`, `allowed_actions[]`, and non-blocking `asyncio` callbacks while base `libmuon_instrument_sdk.so` retains zero `libusb` linkage

### Requirement: Pluggable backend-agnostic `IDomainBackend` registry, `BoardSessionRegistry`, and fail-closed hardware liveness
`Muon::Domains` SHALL load versioned `.so` and builtin `IDomainBackend` components (`MuonPluginInfo`, `COMPONENT_KIND_DOMAIN_BACKEND`) over N-instance topologies and `device_map.toml` v1/v2 (`[boards.*]`, `[[bindings]]`, `BoardSessionRegistry`), and SHALL latch `HEALTH_FAULT` without invoking simulation steps or advancing `observed_at` when hardware communication fails. Refines `FR-001`, `FR-004`, `FR-005` (`ADR-030`).

#### Scenario: Multi-board PSB aggregation, shared board session, and fail-closed hardware liveness
- **WHEN** `device_map.toml` v2 binds one `hv` domain across multiple 2-channel `jw_hvb` boards, shares board 1's `EXT_ENV` sensor with `env/internal`, and a board communication poll fails
- **THEN** `BoardSessionRegistry` serves both domains from one board poll while healthy, and upon communication loss `DomainServiceHost` latches `HEALTH_FAULT` without invoking simulated `Step(dt, nullptr)` or advancing `observed_at`

### Requirement: Zero-source SDK relocation, `muonctl actions` catalog reflection, and dual-mode `muon_sdk` wheel
`instrument/` SHALL verify relocated SDK installs without workspace source paths, expose `muonctl actions` directly from compiled `(muon.v1.action)` descriptors plus `MUON_IPC_DIR` standalone domain discovery, and package Python `muon_sdk` (`0.3.0a1` wheel + `.pyi`) with a zero-C++-dep HTTP/SSE/WS `GatewayClient` alongside lazy-loaded native `_muon_sdk` (`FR-007`, `FR-009`, `ADR-023`, `ADR-025`).

#### Scenario: Pure-Python GatewayClient runs without native C++ libraries while relocated C/C++ consumer runs without workspace paths
- **WHEN** `muon_sdk.GatewayClient` is imported in an isolated Python `venv` without native `.so` libraries and `instrument.package_consumer` runs without `CONSUMER_WORKSPACE_ROOT`
- **THEN** `GatewayClient` drives live Gateway RPC/stream calls cleanly, `muonctl actions --json` reflects `(muon.v1.action)` specs, and the relocated C11/C++17 SDK consumer passes using installed `share/` resources

### Requirement: `TelemHistorian` (`muon-telemd`) and Canonical `state/*` / `event/*` Topics
`instrument` SHALL package the SQLite time-series rollup archiver as `Muon::TelemHistorian` (`muon-telemd`, `backend = "telem_historian_sqlite"`), SHALL flush SQLite spool/rollup transactions asynchronously on a dedicated background writer thread without blocking `StateSubscriber` or slow-control domain loops, and SHALL publish single-source canonical `state/instrument/*`, `state/domain/*`, `state/regime/status`, `state/pipeline/*`, `state/hil_sim/status`, `state/workbench_replay/session`, and `event/*` topics without duplicate alias broadcasts.

#### Scenario: Multi-instance domain publishes canonical topic once
- **WHEN** `muon-domaind` or `muon-stationd` publishes status for `env/internal`
- **THEN** it publishes `state/domain/env/internal/status` without duplicate base-topic alias broadcasts

### Requirement: Per-Physical-Bus Worker Isolation and Atomic LVC Local Environmental Feed
`StationHost` SHALL isolate hardware slow-control domain polling onto one worker thread per physical bus group derived from `device_map.toml` (keeping steady-state thread count within the `<= 16` SBC budget) and SHALL feed `HvController` local cabinet temperature/RH via an atomic LVC cache (`AtomicLocalEnvCache`) rather than blocking RPCs or cross-bus Modbus reads inside `TickOnce` (`TD-QUAL-28`, `FR-004`, `FR-005`).

#### Scenario: Blocking external TCP bus does not stall dedicated HV RTU worker
- **WHEN** a TCP sensor bus (`bus_ext_tcp` or `bus_box_tcp`) stalls while `hv` runs on a dedicated RTU bus (`bus_hv_rtu`)
- **THEN** `hv` continues advancing `observed_at.mono_ns` at its configured tick cadence without blocking on the stalled bus or invoking remote `GetStatus` RPCs inside `TickOnce`
