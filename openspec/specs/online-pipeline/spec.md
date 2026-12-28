# online-pipeline Specification

## Purpose
Defines `muon_online_pipe` live `SlabSubscriber` → `MuonCore` reconstruction, bounded queue/MCAP ring management, and dual working-point StateBus track publishing (`FR-003`, `FR-005`, `ADR-019`, `ADR-021`).

## Requirements

### Requirement: Bounded online reconstruction and dual working-point track publishing
`muon_online_pipe` SHALL consume raw frames via bounded `SlabSubscriber`, execute the configured `MuonCore` topology, rotate segmented `tracks.mcap` files under configured ring retention, and publish `pipeline/metrics`, `pipeline/tracks`, plus `pipeline/tracks/tight` and `pipeline/tracks/mva` (with `PipelineMetricsSnapshot` dual-tier counters) when `dual_working_points` is active. Refines `FR-003` and `FR-005` (`ADR-019`, `ADR-021`).

#### Scenario: Policy 1 dual_working_points publishes separated Tight and MVA streams
- **WHEN** `muon_online_pipe` runs a topology with `scoring_model = "dual_working_points"`
- **THEN** Tier-1 tight tracks publish on `pipeline/tracks/tight`, Tier-2 MVA tracks publish on `pipeline/tracks/mva`, all accepted tracks publish on `pipeline/tracks`, and `pipeline/metrics` reports both tier rates

### Requirement: PipelineService DAG introspection, dry-run validation, and idle-guarded reload
`muon_online_pipe` SHALL implement `GetTopology`, `ValidateTopology`, and strictly idle-guarded `ReloadTopology` on `muon.v1.PipelineService` (`FR-006`, `ADR-022`).

#### Scenario: ReloadTopology rejected during active acquisition or replay
- **WHEN** `ReloadTopology` is invoked while `active_run` is `true`
- **THEN** `muon_online_pipe` returns `ok = false` with an explicit diagnostic and leaves the running pipeline untouched

#### Scenario: ReloadTopology swaps topology cleanly when idle
- **WHEN** `ReloadTopology` is invoked with valid TOML while `active_run` is `false`
- **THEN** `muon_online_pipe` validates via `PipelineCompiler`, optionally persists to writable `config_path`, atomically swaps the active compiled generation, and returns `ok = true`

### Requirement: Workstation WorkbenchReplayService and side-by-side A/B parity
`muon_workbench_replayd` (`muon.v1.WorkbenchReplayService`) SHALL scan read-only raw archive and dataset directories without modifying files or exposing credential environment values, and SHALL execute workstation-native `MuonCore` replay sessions supporting optional side-by-side A/B `comparison_topology_toml` over identical raw frame batches (`FR-010`, `ADR-022`).

#### Scenario: Side-by-side A/B replay feeds identical raw frames to primary and comparison pipelines
- **WHEN** `StartReplaySession` is called with both `primary_topology_toml` and `comparison_topology_toml`
- **THEN** `WorkbenchReplayService` executes both `MuonCore` pipelines over the exact same raw frame batches and populates both `primary_metrics` and `comparison_metrics` without mutating the source dataset

### Requirement: Live `ConditionsProvider` WAL watch and immediate `ProbeNow()` reload
`OnlinePipeApp` SHALL bind `ConditionsProvider` in `kLiveWalWatch` mode invariant-locked to `(LIVE_ONLINE, step_hold)`, publish `ConditionsStatusSummary` on `PipelineMetricsSnapshot`, and implement `PipelineService/ReloadConditions` by invoking `ConditionsProvider::ProbeNow()` (`0 ms` immediate WAL check poke). Refines `FR-003`, `FR-006` (`ADR-026`).

#### Scenario: ReloadConditions triggers immediate ProbeNow() without stopping active acquisition
- **WHEN** `muon_stationd` commits a `U1` or `pedestal_calib` promotion to `online` and calls `PipelineService/ReloadConditions`
- **THEN** `muon_online_pipe` calls `ConditionsProvider::ProbeNow()`, adopts the new `online` window on the next slice check without halting acquisition, and updates `PipelineMetricsSnapshot.conditions_status`

### Requirement: Relocatable `qc` discovery and `muonctl pipe` live tuning and hot-reload CLI
`muon_online_pipe` SHALL resolve default `qc` profiles from `$ORIGIN/../share/muon_core/qc` when unconfigured, and `muonctl pipe` SHALL expose `status`, `topology`, `validate`, `reload`, `watch` (file-save hot-reload), `set <stage.key=val>`, `tap`, `record`, and `reset-qc` against `muon.v1.PipelineService` (`FR-006`, `ADR-019`, `ADR-022`).

#### Scenario: Live pipeline parameter patch and hot-reload without restarting muon_daqd
- **WHEN** `muon_online_pipe` is idle between runs or in a `daq-pipe` bench slice and an engineer runs `muonctl pipe set hit_extract.min_charge_adc=25` or edits a watched TOML under `muonctl pipe watch`
- **THEN** `muonctl pipe` validates and reloads the updated topology on `muon_online_pipe` and reports the new compiled generation without restarting `muon_daqd`
