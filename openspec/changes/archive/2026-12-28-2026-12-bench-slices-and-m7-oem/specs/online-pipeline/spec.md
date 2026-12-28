## ADDED Requirements

### Requirement: Relocatable `qc` discovery and `muonctl pipe` live tuning and hot-reload CLI
`muon_online_pipe` SHALL resolve default `qc` profiles from `$ORIGIN/../share/muon_core/qc` when unconfigured, and `muonctl pipe` SHALL expose `status`, `topology`, `validate`, `reload`, `watch` (file-save hot-reload), `set <stage.key=val>`, `tap`, `record`, and `reset-qc` against `muon.v1.PipelineService` (`FR-006`, `ADR-019`, `ADR-022`).

#### Scenario: Live pipeline parameter patch and hot-reload without restarting muon_daqd
- **WHEN** `muon_online_pipe` is idle between runs or in a `daq-pipe` bench slice and an engineer runs `muonctl pipe set hit_extract.min_charge_adc=25` or edits a watched TOML under `muonctl pipe watch`
- **THEN** `muonctl pipe` validates and reloads the updated topology on `muon_online_pipe` and reports the new compiled generation without restarting `muon_daqd`
