# Spec Delta

## Purpose

Extends `station-domains` to remove `[site]` from `station_topology.toml`, move `ConditionsBridge` onto `SqliteConditionsStoreV3` (`0x4D434E33`) + `ContinuousStreamGate`, export `<run_dir>/conditions.cond.db.zst` on seal/boot recovery, persist SDK `conditions_dir`, isolate `WorkbenchReplayService` trial overlays, and add `muonctl conditions` verbs (`FR-005`, `FR-007`, `FR-009`, `FR-010`, `ADR-026`, `ADR-027`).

## ADDED Requirements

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
