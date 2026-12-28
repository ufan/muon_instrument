# Proposal

## Why

Completing `instrument-control-iteration-1` `M7` (`0.3.0-experimental` OEM dry-run) and modular bench slices (`daq-pipe`, `slowctrl`) requires eliminating remaining workspace source-tree paths (`CONSUMER_WORKSPACE_ROOT`, `MUON_DEFAULT_QC_CONFIGS_DIR`), exposing ergonomic `muonctl pipe` live pipeline tuning/hot-reload verbs, adding `.proto` `(muon.v1.action)` Action Catalog reflection in `muonctl`, and packaging `muon_sdk` as a dual-mode Python wheel (zero-C++-dep HTTP/SSE/WS Gateway client + optional lazy-loaded `_muon_sdk` `nanobind` `abi3` runtime). This change serves `../platform/iterations/2026-12-instrument-control-iteration-1/proposal.md` (`M7`).

## What Changes

- Install `instrument` configs/profiles/recipes into `share/muon_instrument/` and resolve default `qc/`, `topologies/`, and station templates relative to `$ORIGIN/../share/` (removing `CONSUMER_WORKSPACE_ROOT` from `instrument.package_consumer`).
- Add **`muonctl pipe`** (`status`, `topology`, `validate`, `reload`, `watch`, `set`, `tap`, `record`, `reset-qc`) driving `PipelineService` directly (with optional coordinated pause/reload or idle hot-swap), plus **`muonctl actions`** reflecting `(muon.v1.action)` `MethodOptions` from `Muon::ContractsProto` descriptors, and `MUON_IPC_DIR` standalone domain auto-discovery for `slowctrl` slices.
- Package **`muon_sdk`** (`instrument/sdk/python/pyproject.toml` + `.pyi` stubs) as a dual-mode `0.3.0a1` wheel: pure-Python `GatewayClient` (`.daq`, `.pipeline`, `.domain()`, `.station`, zero C++ deps) + lazy-loaded native `_muon_sdk`, with reference script `instrument/sdk/examples/bench_daq_and_qc_check.py`.

## Capabilities

### Modified Capabilities

- `online-pipeline`: Relocatable `$ORIGIN/../share/muon_core/qc` discovery and `muonctl pipe` live topology inspection, parameter patching, hot-reload watcher, and stage tap/record CLI (`FR-006`, `ADR-019`, `ADR-022`).
- `station-domains`: Self-contained `share/muon_instrument` packaging (zero `CONSUMER_WORKSPACE_ROOT`), `muonctl actions` Action Catalog reflection, standalone `slowctrl` socket auto-discovery, and dual-mode Python `muon_sdk` wheel (`FR-007`, `FR-009`, `ADR-023`, `ADR-025`).

## Impact

- Updates `instrument/online_pipe/`, `instrument/apps/muonctl*`, `instrument/sdk/python/`, `instrument/CMakeLists.txt`, and `instrument/tests/package_consumer.cmake`.

## Approval

Status: approved
By: owner (human, authority: owner; approved `m7_bench_slices_and_oem_dryrun_plan.md`)
Date: 2026-12-28
