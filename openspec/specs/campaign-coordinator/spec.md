# campaign-coordinator Specification

## Purpose
Defines the three-region orthogonal `HFSM2` station coordinator, interleaved baseline/threshold orchestration, and control-lease/safety preemption (`FR-001`, `FR-002`, `FR-004`, `ADR-018`, `ADR-019`).

## Requirements

### Requirement: Three-region orthogonal HFSM2 supervision and safety preemption
`muon_stationd` SHALL execute orthogonal `SafetySupervisor`, `CampaignLifecycle`, and `OperationalContext` regions, release or reclaim domain `ControlLease`s across `autonomous ↔ manual` transitions, and issue lease-exempt `SafetyCommand` preemption whenever an un-bypassed safety threshold trips. Refines `FR-001` and `FR-004` (`ADR-018`, `ADR-019`).

#### Scenario: Safety interlock trips while operator holds ManualHold lease
- **WHEN** a monitored HV, gas, or environmental interlock breaches its critical limit during `ManualHold` without an active TTL `maintenance_bypass`
- **THEN** `SafetySupervisor` transitions to `Interlocked` and dispatches lease-exempt `SafetyCommand(SAFE_STANDBY)` to bring domains to a safe state

### Requirement: Autonomous baseline calibration and bounded threshold policy
In `Autonomous` mode, `muon_stationd` SHALL orchestrate `0x0F` baseline capture, `PedestalCalibration` extraction, canary verification, and configured `hardware_threshold_policy` (`frozen` or `adaptive_bounded` with automatic rollback to last-known-good). Refines `FR-002` (`ADR-018`).

#### Scenario: Canary verification fails after adaptive threshold update
- **WHEN** `adaptive_bounded` uploads a new threshold epoch whose canary rate violates configured bounds
- **THEN** `CampaignLifecycle` enters `RollbackPending` and restores the last-known-good threshold configuration

### Requirement: Two-phase canary pedestal calibration without pre-canary `online` pollution
`muon_stationd` SHALL run `pedestal_calib` by staging candidate pedestals/thresholds in `work_dir`, uploading `TriggerThresholdConfig` (`0x04`) to `DaqService`, and committing `(planar.pedestal, planar.trigger_threshold)` to `online` only after `canary_verify` passes (restoring LKG on failure). Refines `FR-002` (`ADR-026`, `ADR-029`).

#### Scenario: Failed `0x04` canary verification restores LKG with zero `online` rows committed
- **WHEN** a `pedestal_calib` run produces candidate thresholds whose `canary_verify` fails bounds
- **THEN** `muon_stationd` restores the LKG `TriggerThresholdConfig` on `DaqService` and `conditions.db` `online` timeline contains zero candidate rows from the failed run

### Requirement: Worker-isolated `Sync-2` bundle endpoint with `U1` hot apply and `U2` quiesce cascade
`muon_stationd` SHALL serve `ApplyConditionsBundle` and `ConfigService` conditions RPCs on a dedicated worker `ServiceEndpoint` (`Sync-2`, keeping `SafetyPreempt < 25 ms` during `16 MiB` imports), hot-apply `U1`, and run `U2` `CONTROLLED_QUIESCE_NOW` with `0x0F` cascade when `planar.channel_map` changes. Refines `FR-001`, `FR-002`, `FR-004` (`ADR-026`, `ADR-029`).

#### Scenario: SafetyPreempt stays under 25 ms during 16 MiB Sync-2 import and U2 triggers 0x0F cascade
- **WHEN** `SafetyPreempt` fires concurrently with a `16 MiB` `ApplyConditionsBundle` or a `U2` bundle alters `planar.channel_map` under `AUTONOMOUS` authority
- **THEN** `SafetyPreempt` completes in `< 25 ms`, while `U2` quiesces DAQ (`CONTROLLED_QUIESCE_NOW` or `AWAITING_OPERATOR` under human authority) and triggers mandatory `0x0F` recalibration

### Requirement: Post-activation `PROBATION` window with automatic LKG revert
Every live `Sync-2` bundle activation SHALL enter `PROBATION` (`probation_state.json`, `max(300 s, 200 tracks)`) and SHALL automatically revert `online` and hardware DACs to LKG (`watchdog_auto_revert`) upon `0 Hz` readout, `> 10x` noise storm, or `online_pipe` crash-loop. Refines `FR-001`, `FR-002` (`ADR-026`, `ADR-029`).

#### Scenario: Probation fault triggers automatic rollback to Last Known Good epoch
- **WHEN** readout stalls (`0 Hz`), noise exceeds `10x`, or `online_pipe` crash-loops before `max(300 s, 200 tracks)` clears
- **THEN** `muon_stationd` appends `[t_revert, +inf) -> prev_lkg_sha256` on `online`, restores LKG `0x04` thresholds, and records `watchdog_auto_revert`
