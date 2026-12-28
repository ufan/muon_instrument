## ADDED Requirements

### Requirement: `TelemHistorian` (`muon-telemd`) and Canonical `state/*` / `event/*` Topics
`instrument` SHALL package the SQLite time-series rollup archiver as `Muon::TelemHistorian` (`muon-telemd`, `backend = "telem_historian_sqlite"`) and SHALL publish single-source canonical `state/instrument/*`, `state/domain/*`, `state/regime/status`, `state/pipeline/*`, `state/hil_sim/status`, `state/workbench_replay/session`, and `event/*` topics without duplicate alias broadcasts.

#### Scenario: Multi-instance domain publishes canonical topic once
- **WHEN** `muon-domaind` or `muon-stationd` publishes status for `env/internal`
- **THEN** it publishes `state/domain/env/internal/status` without duplicate base-topic alias broadcasts
