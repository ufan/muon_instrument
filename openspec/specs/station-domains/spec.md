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

### Requirement: Daemon-free inproc Host Instrument Runtime SDK
`Muon::InstrumentSdk` (`libmuon_instrument_sdk.so`) SHALL expose C++17 `muon::sdk::InstrumentRuntime` and C11 ABI `muon/sdk/instrument_sdk.h` over a zero-port `inproc://` `BackboneContext` hosting `OnlinePipeApp`, optional `HvController`, `StationConfigService`, external `WireFx3` frame injection (`muon_sdk_push_wire_fx3`), and active-run/HV window-close safety guards (`FR-009`, `ADR-022`, `WS-004`).

#### Scenario: Window-close safety guard blocks close while run active or HV energized
- **WHEN** `CanCloseSafely` (`muon_sdk_can_close_safely`) is queried during an active acquisition run or while any HV channel exceeds `50.0 V`
- **THEN** the SDK reports `false` (`0`) until the run stops and HV ramps below `50.0 V`
