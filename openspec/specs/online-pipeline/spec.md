# online-pipeline Specification

## Purpose
Defines `muon_online_pipe` live `SlabSubscriber` → `MuonCore` reconstruction, bounded queue/MCAP ring management, and dual working-point StateBus track publishing (`FR-003`, `FR-005`, `ADR-019`, `ADR-021`).

## Requirements

### Requirement: Bounded online reconstruction and dual working-point track publishing
`muon_online_pipe` SHALL consume raw frames via bounded `SlabSubscriber`, execute the configured `MuonCore` topology, rotate segmented `tracks.mcap` files under configured ring retention, and publish `pipeline/metrics`, `pipeline/tracks`, plus `pipeline/tracks/tight` and `pipeline/tracks/mva` (with `PipelineMetricsSnapshot` dual-tier counters) when `dual_working_points` is active. Refines `FR-003` and `FR-005` (`ADR-019`, `ADR-021`).

#### Scenario: Policy 1 dual_working_points publishes separated Tight and MVA streams
- **WHEN** `muon_online_pipe` runs a topology with `scoring_model = "dual_working_points"`
- **THEN** Tier-1 tight tracks publish on `pipeline/tracks/tight`, Tier-2 MVA tracks publish on `pipeline/tracks/mva`, all accepted tracks publish on `pipeline/tracks`, and `pipeline/metrics` reports both tier rates
