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
`station_topology.toml` and `station_topology.cc` SHALL reject `[site]` sections (migrating surveying pose into `station.extrinsics` genesis), and `ConditionsBridge` SHALL use `SqliteConditionsStoreV3` (`0x4D434E33`) + `ContinuousStreamGate`, retiring raw v2 SQLite DDL while retaining `muon::instrument::CampaignConfig`. Refines `FR-005` (`ADR-026`, `OD-05`).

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
