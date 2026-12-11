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
