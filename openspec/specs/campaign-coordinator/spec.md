# campaign-coordinator Specification

## Purpose
Defines the three-region orthogonal `HFSM2` station coordinator, interleaved baseline/threshold orchestration, and control-lease/safety preemption (`FR-001`, `FR-002`, `FR-004`, `ADR-018`, `ADR-019`).

## Requirements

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

### Requirement: Four-region `Muon::InstrumentCore` statechart and ownership-safe shutdown
`muon_stationd --role=coordinator` and `Muon::InstrumentCore` SHALL run orthogonal `Authority`, `Lifecycle`, `Safety`, and `Context` regions under `CLOCK_MONOTONIC`, separate `SafetyAck` and `FaultReset` latches, run async domain jobs without blocking the strand, and stop DAQ on `Shutdown()` only when owning the active run. Refines `FR-001`, `FR-004` (`ADR-023`).

#### Scenario: Coordinator SIGTERM restart while idle without owned run
- **WHEN** `muon_stationd` receives `SIGTERM` while `Lifecycle == Idle` and `InstrumentCore` does not hold active run ownership
- **THEN** `InstrumentCore::Shutdown()` exits cleanly without issuing downward DAQ `Stop` against an externally started acquisition

#### Scenario: Safety interlock trips while Operator or Maintenance holds authority
- **WHEN** an un-bypassed HV, gas, or environmental interlock breaches its critical limit under `Operator` or `Maintenance` authority
- **THEN** `Safety` enters `Interlocked`, dispatches lease-exempt downward safety preemption (preserving continuous `gas` purge flow on non-gas `SAFE_STANDBY` while closing `gas` on active gas hazards or `ABORT`), transitions `Lifecycle` to `Fault(cause)`, and requires both `SafetyAck` and `FaultReset` before resuming recipes

### Requirement: Monotonic Sample-Age Tracking and Two-Stage Staleness Supervision
`StationCoreHost` and `SafetySupervisorService` SHALL measure hardware sample age using monotonic `observed_at.mono_ns` (immune to host NTP wall-clock jumps on the same kernel `boot_id`), SHALL report distinct `rpc_unreachable`, `hardware_sample_stale_<N>s`, and `clock_skew_exceeded` reasons, and SHALL split required-domain staleness into a non-disruptive `HEALTH_DEGRADED` warning stage (`stale_warn_s = 10.0 s`, auto-clearing on recovery) followed by sustained loss-of-visibility `SAFETY_STATE_INTERLOCKED` (`stale_interlock_s = 30.0 s`), while keeping physical hazards (`hv_channel_tripped`, `overtemp`, `condensation`, `overpressure`) at `0 ms` immediate interlock (`TD-QUAL-28`, `FR-001`, `FR-004`).

#### Scenario: Transient staleness between stale_warn_s and stale_interlock_s degrades and auto-recovers without halting DAQ
- **WHEN** a required slow-control domain's physical sample stalls past `stale_warn_s` but recovers before `stale_interlock_s`
- **THEN** `Safety` transitions to `SAFETY_STATE_DEGRADED` (`HEALTH_DEGRADED`) without preempting HV or stopping DAQ, and automatically returns to `SAFETY_STATE_NORMAL` (`HEALTH_OK`) upon receiving a fresh sample; stalling past `stale_interlock_s` escalates to `SAFETY_STATE_INTERLOCKED`

### Requirement: Action Catalog guard evaluation, principal propagation, and SQLite WAL journal
`Muon::InstrumentCore` SHALL guard every `InstrumentControlService` RPC via Action Catalog predicates (`allowed_actions[]`, `Authority`, `Safety`, `Lifecycle`), record caller-attributed transitions, commands, and ISA-18.2 alarms (`QueryJournal`, `AckAlarm`) in SQLite WAL, and return typed `ErrorCode` rejections on guard failure. Refines `FR-001`, `FR-004` (`ADR-023`, `ADR-025`).

#### Scenario: Guard blocks StartRecipe in Fault or without required Authority
- **WHEN** a client invokes `StartRecipe` while `Lifecycle == Fault` or without matching `Authority`
- **THEN** `InstrumentCore` rejects the RPC with an explicit guard/authority `ErrorCode` matching `allowed_actions[]` and appends a rejected-command entry to the Instrument Journal

### Requirement: Generic `Paused{reasons}`, policy plug-ins, and data-driven recipes
`Muon::InstrumentCore` SHALL replace hardcoded TBM/moving/EMI lifecycle states with `Paused{reasons}` driven by T2 policy plug-ins (`microphonics_backoff`, `motion_pause`, `emi_runaway`, `baseline_cadence`, `drift_recal`, `hot_strip_overlay`, `alignment_staging`) and SHALL execute data recipes (`continuous_campaign` with HIL trace parity via `RunCoordinatorV1GoldenTraceParityTest`). Refines `FR-002`, `FR-003` (`ADR-023`).

#### Scenario: Policy plug-in pauses and resumes acquisition around coherent excavation noise
- **WHEN** `field_tbm` enables `microphonics_backoff` and `Context` enters elevated excavation noise during `continuous_campaign`
- **THEN** the policy emits `PauseRequested`, `Lifecycle` enters `Paused{microphonics}` preserving the active recipe step cursor, and `ResumePermitted` resumes the recipe when `Context` returns quiet

### Requirement: Unified `muonctl` Runtime Control CLI and `replxx` Interactive REPL Shell
`muonctl` SHALL serve as the single runtime control CLI across station coordination (`safety-ack`, `fault-reset`, `safety`), DAQ (`muonctl daq` with top-level `--break-glass` forwarding), pipeline (`muonctl pipe`), domains, conditions, and gateway, and SHALL provide a `replxx` REPL (`muonctl shell`) with lease renewal, schema completion, and async alerts.

#### Scenario: Interactive REPL maintains session across commands and async alarm print
- **WHEN** an operator runs `muonctl shell` in a PTY, switches focus with `use daq`, and an asynchronous alarm arrives while typing a command
- **THEN** the alarm prints cleanly above the prompt without corrupting the partial input, Tab completion resolves schema-valid tokens, and `Ctrl-C` during a streaming `tap` command returns to the prompt without dropping the session

### Requirement: `x86_64`-Only Python SDK Build and Packaging Boundary
`instrument` SHALL build and install Python `muon_sdk` (`GatewayClient` and `nanobind` `_muon_sdk`) exclusively on native `x86_64` hosts and SHALL NOT compile or install Python artifacts on embedded ARM cross-compilation targets.

#### Scenario: Cross-compiling `instrument` for ARM64 embedded target
- **WHEN** `instrument` is configured under `cross` or `cross-test` (`CMAKE_CROSSCOMPILING=ON`)
- **THEN** `MUON_INSTRUMENT_BUILD_PYTHON` is disabled and zero files are installed under `lib/python/muon_sdk`
