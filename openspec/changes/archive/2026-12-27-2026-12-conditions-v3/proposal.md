# Proposal

## Why

Legacy v1/v2 `conditions` integration in `instrument/` duplicated a 950-line raw SQLite v2 writer in `ConditionsBridge`, committed candidate pedestals to `online` prior to `0x04` canary validation, kept surveying `[site]` pose inside `station_topology.toml`, lacked a non-blocking `Sync-2` bundle governance worker, left `OnlinePipeApp` decoupled from `ConditionsProvider` (`kLiveWalWatch`), and lacked persistent SDK `conditions_dir` or replay overlay isolation. This change serves `../platform/iterations/2026-12-conditions-iteration-1/tasks.md` (`S3-0`, `S3-W9`) alongside `ADR-026`, `ADR-027`, `ADR-028`, and `ADR-029`.

## What Changes

`Depends on: instrument/2026-12-instrument-control-v2, daq/2026-12-conditions-v3, gateway/2026-12-conditions-v3` (and `S0`–`S2` `core/conditions/v3` + `.proto` contracts):

- Remove `[site]` from `station_topology.toml` across `instrument/config/{shentie_device_3,shentie_device_4,muon_150test,ok3568_replay_bench}/station_topology.toml` (`OD-05`, migrating surveying pose into `station.extrinsics` genesis) and update `station_topology.cc` + `platform` `station_validate.py`.
- Migrate `ConditionsBridge`, `StationConfigService`, `InstrumentRuntime`, and `WorkbenchReplayService` onto `core/conditions/v3` (`SqliteConditionsStoreV3` `0x4D434E33` + `ContinuousStreamGate`), retiring raw v2 SQLite DDL while retaining operational `muon::instrument::CampaignConfig` (`COND-10` / `Q5A`).
- Export `<run_dir>/conditions.cond.db.zst` on segment seal and boot recovery (`COND-8`).
- Implement two-phase `pedestal_calib` (`work_dir` -> `TriggerThresholdConfig` `0x04` canary -> atomic `online` commit, or LKG restore with zero `online` pollution).
- Add dedicated worker `ServiceEndpoint` `Sync-2` for `ApplyConditionsBundle` and `ConfigService` (`InitConditionsGenesis`, `QueryConditionsSwimlanes`, `GetConditionPayload`, `DiffConditionPayloads`, `ExportConditionsBundle`) with `SafetyPreempt < 25 ms` during `16 MiB` imports, `U1` hot apply, `U2` `CONTROLLED_QUIESCE_NOW` + mandatory `0x0F` cascade when `planar.channel_map` changes, and `PROBATION` `max(300s, 200 tracks)` LKG auto-revert.
- Wire `OnlinePipeApp` to `ConditionsProvider` (`kLiveWalWatch`, `(LIVE_ONLINE, step_hold)`) and `PipelineService/ReloadConditions` to `ProbeNow()`, publishing `ConditionsStatusSummary`.
- Extend `WorkbenchReplayService` with trial `patch.toml` overlay + `condition_set` + `eval_mode` isolation, `InstrumentSdk` with persistent `conditions_dir` + sensorless Case 2 `t=0` seeding, and `muonctl` with `conditions {status,history,diff-staged,apply,rollback,export-delta}`.

## Capabilities

### New Capabilities

<!-- None: modifies station-domains, campaign-coordinator, and online-pipeline. -->

### Modified Capabilities

- `station-domains`: Removal of `[site]` from `station_topology.toml`, `ConditionsBridge` v3 (`SqliteConditionsStoreV3` + `ContinuousStreamGate`), `<run_dir>/conditions.cond.db.zst` export, persistent `InstrumentSdk` `conditions_dir`, `WorkbenchReplayService` overlays, and `muonctl conditions` (`FR-005`, `FR-007`, `FR-009`, `FR-010`, `ADR-026`, `ADR-027`).
- `campaign-coordinator`: Two-phase `0x04` canary `pedestal_calib` and worker-isolated `Sync-2` endpoint (`U1` hot / `U2` `CONTROLLED_QUIESCE_NOW` + `0x0F` cascade / `PROBATION` auto-revert / `SafetyPreempt < 25 ms`) (`FR-001`, `FR-002`, `FR-004`, `ADR-026`, `ADR-029`).
- `online-pipeline`: `OnlinePipeApp` `ConditionsProvider` (`kLiveWalWatch`, `(LIVE_ONLINE, step_hold)`) and `ReloadConditions -> ProbeNow()` (`FR-003`, `FR-006`, `ADR-026`).

## Impact

- Updates `instrument/{src,include,config_service,online_pipe,workbench_replay,sdk,muonctl,config,scripts,tests}/` and coordinated `platform/tools/muon/src/muon_cli/station_validate.py` (`S3-W9`).

## Approval

Status: approved
Approved by user on 2026-12-25: "use option A, then go ahead"
