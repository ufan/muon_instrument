# Proposal

## Why

Current `instrument/` orchestration couples TBM/moving/EMI lifecycle states into `CampaignStateMachine`, mixes lifecycle state `ManualHold` with control authority, duplicates a divergent stub FSM inside `sdk/` `InstrumentRuntime`, allows direct client domain bypasses, and lacks a structured Action Catalog, durable journal, or open slow-control HAL plugin registry. This change serves `instrument-control-iteration-1` (`../platform/iterations/2026-12-instrument-control-iteration-1/proposal.md`, M3/M4/M6) and proposed `ADR-023`, `ADR-025`, and `ADR-019` §3 amendment.

## What Changes

Contracts v2 (`M2`: `muon.v1.InstrumentControlService`, Action Catalog options, `CapabilityDescriptor`, `DomainBackendCapabilities`) landed directly in `contracts/proto/muon/v1/*.proto` (`contracts` is OpenSpec-exempt per `ADR-015` / `INV-GOV-02`):

- Extract **`Muon::InstrumentCore`** (`instrument/instrument_core/`) with 4-region `HFSM2` (`Authority × Lifecycle × Safety × Context`), Action Catalog guard evaluation (`allowed_actions[]`), generic `Paused{reasons}` + profile-selected policy plug-ins, `HFSM2 + C++17 IStep` data-driven recipes (`continuous_campaign` verified against `coordinator_v1_golden_trace.json`), SQLite WAL Instrument Journal & ISA-18.2 alarm lifecycle, non-blocking async executor, and run-ownership-guarded `Shutdown()`.
- Consolidate `muon_instrumentd` into `muon_stationd --role=coordinator` and embed identical `InstrumentCore` inside `muon::sdk::InstrumentRuntime` (`daq_only` profile for minimal benches), paired with optional **`Muon::InstrumentSdk::Fx3`**, evolvable C ABI v1, `nanobind` Python bindings, and open HAL driver interfaces with `MuonPluginInfo` ABI.
- Proxy all mutating domain commands through `InstrumentControlService` (`InstrumentCore` holding all domain leases with `require_lease_for_commands = true`), propagate `RpcEnvelope` principals, enforce 5-tier `muonctl` (including local `SO_PEERCRED` `--break-glass`), and extend `ConfigService` with T2 `deployment_profile` and `recipe` governance.

## Capabilities

### New Capabilities

<!-- Capabilities remain campaign-coordinator and station-domains. -->

### Modified Capabilities

- `campaign-coordinator`: Replaced 3-region FSM and hardcoded TBM lifecycle states with `Muon::InstrumentCore` 4-region `HFSM2`, Action Catalog guards, generic `Paused{reasons}` + policy plug-ins, data-driven recipes, SQLite WAL journal, and `muon_stationd --role=coordinator` (`FR-001`, `FR-002`, `FR-003`, `FR-004`, `ADR-023`).
- `station-domains`: Proxy-only domain command path with core-held leases, local `SO_PEERCRED` `muonctl --break-glass`, T2 `ConfigService` `deployment_profile`/`recipe` artifacts, unified `InstrumentRuntime` (`Muon::InstrumentCore`), optional `Muon::InstrumentSdk::Fx3`, C ABI v1, `nanobind` Python package, and open HAL plugin registry (`FR-004`, `FR-005`, `FR-007`, `FR-008`, `FR-009`, `ADR-019`, `ADR-023`, `ADR-025`).

## Impact

- Refactors `instrument/` (`instrument_core/`, `apps/`, `sdk/`, `hal/`, `domains/`, `config_service/`, `tests/`) in M3, M4, and M6 after M2 `contracts` v2 lands.
- Unlocks P1 7×24 field authority/audit robustness, P2 `muon-desktop` Case-2 parity, and P3 OEM Python/C/C++ bench integration.

## Approval

Status: approved
By: owner (human, authority: owner; approved at M1 gate: "yes, go ahead")
Date: 2026-12-14
