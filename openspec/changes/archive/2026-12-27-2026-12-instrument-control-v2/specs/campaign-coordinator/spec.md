# Spec Delta

## Purpose

Transitions `campaign-coordinator` from the 3-region TBM-coupled FSM (`muon_instrumentd` + `ManualHold`) to `Muon::InstrumentCore` (`HFSM2` 4-region `Authority × Lifecycle × Safety × Context`, Action Catalog guards, `Paused{reasons}` + policy plug-ins, data-driven recipes, and SQLite WAL journal) (`FR-001`, `FR-002`, `FR-003`, `FR-004`, `ADR-023`, `ADR-025`).

## REMOVED Requirements

### Requirement: Three-region orthogonal HFSM2 supervision and safety preemption
**Reason**: Superseded by four-region `Muon::InstrumentCore` statechart (`Authority × Lifecycle × Safety × Context`) retiring `ManualHold` as a lifecycle state and unifying `muon_stationd --role=coordinator` with `InstrumentRuntime`.

### Requirement: Autonomous baseline calibration and bounded threshold policy
**Reason**: Replaced by data-driven recipes (`continuous_campaign`) and profile-selected policy plug-ins inside `Muon::InstrumentCore`.

## ADDED Requirements

### Requirement: Four-region `Muon::InstrumentCore` statechart and ownership-safe shutdown
`muon_stationd --role=coordinator` and `Muon::InstrumentCore` SHALL run orthogonal `Authority`, `Lifecycle`, `Safety`, and `Context` regions under `CLOCK_MONOTONIC`, separate `SafetyAck` and `FaultReset` latches, run async domain jobs without blocking the strand, and stop DAQ on `Shutdown()` only when owning the active run. Refines `FR-001`, `FR-004` (`ADR-023`).

#### Scenario: Coordinator SIGTERM restart while idle without owned run
- **WHEN** `muon_stationd` receives `SIGTERM` while `Lifecycle == Idle` and `InstrumentCore` does not hold active run ownership
- **THEN** `InstrumentCore::Shutdown()` exits cleanly without issuing downward DAQ `Stop` against an externally started acquisition

#### Scenario: Safety interlock trips while Operator or Maintenance holds authority
- **WHEN** an un-bypassed HV, gas, or environmental interlock breaches its critical limit under `Operator` or `Maintenance` authority
- **THEN** `Safety` enters `Interlocked`, dispatches lease-exempt downward safety preemption, transitions `Lifecycle` to `Fault(cause)`, and requires both `SafetyAck` and `FaultReset` before resuming recipes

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
