# Spec Delta

## Purpose

Extends `online-pipeline` so `muon_online_pipe` resolves live conditions strictly through `ConditionsProvider` (`kLiveWalWatch`, `(LIVE_ONLINE, step_hold)`) and wakes immediately via `ProbeNow()` on `PipelineService/ReloadConditions` (`FR-003`, `FR-006`, `ADR-026`).

## ADDED Requirements

### Requirement: Live `ConditionsProvider` WAL watch and immediate `ProbeNow()` reload
`OnlinePipeApp` SHALL bind `ConditionsProvider` in `kLiveWalWatch` mode invariant-locked to `(LIVE_ONLINE, step_hold)`, publish `ConditionsStatusSummary` on `PipelineMetricsSnapshot`, and implement `PipelineService/ReloadConditions` by invoking `ConditionsProvider::ProbeNow()` (`0 ms` immediate WAL check poke). Refines `FR-003`, `FR-006` (`ADR-026`).

#### Scenario: ReloadConditions triggers immediate ProbeNow() without stopping active acquisition
- **WHEN** `muon_stationd` commits a `U1` or `pedestal_calib` promotion to `online` and calls `PipelineService/ReloadConditions`
- **THEN** `muon_online_pipe` calls `ConditionsProvider::ProbeNow()`, adopts the new `online` window on the next slice check without halting acquisition, and updates `PipelineMetricsSnapshot.conditions_status`
