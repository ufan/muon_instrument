# Tasks

Iteration: `../platform/iterations/2026-12-conditions-iteration-1/tasks.md` (`S3-W9`).

## 1. Station Config, `ConditionsBridge` v3, SDK, Replay & `muonctl` (`station-domains`)

- [x] 1.1 Remove `[site]` from `station_topology.toml` across `instrument/config/{shentie_device_3,shentie_device_4,muon_150test,ok3568_replay_bench}/`, migrate `[site]` poses into `station.extrinsics` genesis, and update `instrument/src/station_topology.cc` plus `platform/tools/muon/{src/muon_cli/station_validate.py,tests/test_station_validate.py}` (`FR-005`, `OD-05`).
- [x] 1.2 Rewrite `ConditionsBridge` onto `SqliteConditionsStoreV3` (`0x4D434E33`) + `ContinuousStreamGate`, retire raw v2 SQLite DDL (updating `instrument/scripts/check_contracts.py`), migrate `station_config_service.cc` / `instrument_runtime.cc` / `workbench_replay_service.cc` onto `v3/*`, keep `muon::instrument::CampaignConfig` operational, and export `<run_dir>/conditions.cond.db.zst` on segment seal and boot recovery (`FR-005`, `FR-008`, `Q5A`).
- [x] 1.3 Persist `InstrumentSdk` `conditions_dir` across restarts with sensorless Case 2 `t=0` seeding, add trial `patch.toml` overlay + `condition_set` + `eval_mode` isolation to `WorkbenchReplayService`, and add `muonctl conditions {status,history,diff-staged,apply,rollback,export-delta}` (`FR-007`, `FR-009`, `FR-010`).

## 2. Two-Phase Canary & Worker-Isolated `Sync-2` (`campaign-coordinator`)

- [x] 2.1 Implement two-phase `pedestal_calib` (`work_dir` -> `TriggerThresholdConfig` `0x04` canary -> atomic `online` commit on pass, or LKG restore on fail with `0` bad `online` rows) (`FR-002`, `ADR-026`, `ADR-029`).
- [x] 2.2 Add dedicated worker `ServiceEndpoint` `Sync-2` handling `ApplyConditionsBundle` and `ConfigService` conditions RPCs (`SafetyPreempt < 25 ms` during `16 MiB` import, `U1` hot apply, `U2` `CONTROLLED_QUIESCE_NOW` + mandatory `0x0F` cascade when `planar.channel_map` changes, `PROBATION` `probation_state.json` `max(300s, 200 tracks)` auto-revert to LKG) (`FR-001`, `FR-002`, `FR-004`, `ADR-026`, `ADR-029`).

## 3. Online Pipeline `ConditionsProvider` Wiring (`online-pipeline`)

- [x] 3.1 Wire `OnlinePipeApp` to `ConditionsProvider` (`kLiveWalWatch`, `(LIVE_ONLINE, step_hold)`), connect `PipelineService/ReloadConditions` to `ConditionsProvider::ProbeNow()`, and publish `ConditionsStatusSummary` (`FR-003`, `FR-006`, `ADR-026`).

## Verification

- [x] V.1 Run `openspec validate --all --strict` inside `instrument/`.
- [x] V.2 Run `PYTHONPATH=<lane>/platform/tools/muon/src python3 -m muon_cli.cli station validate --strict` across all 4 `instrument/config/*` directories and `muon verify platform` (`test_station_validate.py`, `FR-005`).
- [x] V.3 Run `muon verify instrument` including 4-daemon simulated HIL `mock_fx3` + `plant_replayd` tests: failed-canary `0`-row test (`FR-002`), `SafetyPreempt < 25 ms` during `16 MiB` `Sync-2` (`FR-001`, `FR-004`), `U2` `0x0F` cascade & `PROBATION` auto-revert (`FR-002`), `OnlinePipeApp` `ProbeNow()` reload (`FR-006`), `WorkbenchReplayService` overlay isolation (`FR-010`), SDK restart `conditions_dir` continuity (`FR-009`), and `muonctl conditions` (`FR-007`).
- [ ] V.4 Hardware tests not run in offline `S3-W9`: live physical bench runs on `jw-muon-150test`, `ok3568-device-1`, and off-limits `shentie-device-4` (`COND-12`).
