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
