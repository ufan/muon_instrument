# Design

## Context & Authority Comparison

| Source | Current Authority | Change Required in `2026-12-conditions-v3` |
|---|---|---|
| Current `instrument/` (`ConditionsBridge`, `station_topology.toml`, `pedestal_calib`, `online_pipe`, `sdk`, `workbench_replay`) | Raw SQLite v2 DDL inside `ConditionsBridge`, `[site]` duplicated in `station_topology.toml`, pre-canary `online` pedestal commit, v1/v2 `core/conditions` headers, ephemeral SDK conditions | Migrated onto `core/conditions/v3` (`SqliteConditionsStoreV3`, `ContinuousStreamGate`, `ConditionsProvider`), `[site]` removed from `station_topology.toml`, two-phase `0x04` canary, dedicated `Sync-2` worker, persistent `conditions_dir`, and overlay replay |
| `daq/` (`daq/2026-12-conditions-v3`) | Conditions-blind `DaqService` accepting `TriggerThresholdConfig` + `3600 s` default `.mcap` rotation | `muon_stationd` passes `TriggerThresholdConfig` over `DaqService` and exports `<run_dir>/conditions.cond.db.zst` externally on segment seal/boot recovery |
| Platform `ADR-026..029` & `platform/iterations/2026-12-conditions-iteration-1/{proposal,contracts,tasks}.md` | Accepted governing architecture (`COND-1..COND-12`) | Binding authority for schema `0x4D434E33`, `Sync-2` quiesce/probation, `ProbeNow()`, and `station_topology.toml` `[site]` removal |

## Goals / Non-Goals

**Goals:**
- Keep `SafetyPreempt` latency `< 25 ms` on `station_rpc` during `16 MiB` `Sync-2` bundle ingestion by executing bundle import, inspection, and diff handlers on a dedicated worker `ServiceEndpoint`.
- Guarantee zero `online` timeline pollution when `0x04` canary verification fails (`pedestal_calib`) or when post-activation `PROBATION` (`max(300 s, 200 tracks)`) detects readout/noise/crash regressions (`Sync-2` auto-revert to LKG).
- Preserve operational `muon::instrument::CampaignConfig` in `instrument/` (`COND-10` / `Q5A`) while migrating all scientific conditions access to `core/conditions/v3`.

**Non-Goals:**
- Embedding HTTP servers in `instrument/`, importing `.cond.db.zst` inside `muon_daqd`, or running physical hardware tests on `jw-muon-150test` / `ok3568-device-1` / `shentie-device-4` during this offline stage (`COND-12`).

## Decisions & Alternatives

1. **Dedicated Worker `ServiceEndpoint` (`Sync-2`) vs. Single-Reactor Dispatch:**
   - Executing `ApplyConditionsBundle` and `ConfigService` conditions inspection/diff RPCs on a dedicated worker `ServiceEndpoint` prevents SQLite decompression/validation of `16 MiB` `.cond.db.zst` bundles from starving `InstrumentControlService/SafetyPreempt`. An inline reactor dispatch alternative was rejected due to >100 ms preemption blocking risk (`ADR-027` §4).
2. **`CONTROLLED_QUIESCE_NOW` vs. Blocking Until Manual `Idle` for `Class U2`:**
   - Because 7×24 autonomous acquisition (`ExecDaqAcquire`) never idles on its own, `Sync-2` implements `CONDITIONS_UPGRADE_MODE_CONTROLLED_QUIESCE_NOW` when `Authority == AUTONOMOUS` (pause -> seal DAQ segment -> commit U2 -> upload `0x04`/trigger logic, or mandatory `0x0F` cascade when `planar.channel_map` changes -> resume) and queues `AWAITING_OPERATOR` when a human holds authority (`ADR-026` §5, `ADR-029`).
3. **Removing `[site]` from `station_topology.toml` (`OD-05`):**
   - Surveying site extrinsics live solely in `conditions.db` (`station.extrinsics`) rather than duplicating pose in `station_topology.toml` (`station_validate.py` and `station_topology.cc` reject `[site]`).

## Risks / Trade-offs

- **Cross-repo validator synchronization:** `station_topology.toml` removal of `[site]` must land atomically with `platform/tools/muon/src/muon_cli/station_validate.py` and `instrument/config/*` so `muon station validate --strict` stays green across all 4 station configs.
