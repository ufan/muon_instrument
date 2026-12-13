# Spec Delta

## Purpose

Extends `station-domains` for core-held domain leases with `SO_PEERCRED` local break-glass, T2 `deployment_profile` / `recipe` governance in `ConfigService`, `InstrumentRuntime` embedding `Muon::InstrumentCore`, optional `Muon::InstrumentSdk::Fx3`, `nanobind` Python bindings, and open slow-control HAL driver plugins (`FR-004`, `FR-005`, `FR-007`, `FR-008`, `FR-009`, `ADR-019`, `ADR-023`, `ADR-025`).

## ADDED Requirements

### Requirement: Proxy-only mutating domain path, core-held leases, and local `SO_PEERCRED` break-glass
Domain daemons and `muon_daqd` SHALL require `InstrumentCore` lease ownership (`require_lease_for_commands = true`) outside `daq_only` loopback mode, restrict `FORCE_RECLAIM` to core or local break-glass principals, and allow `muonctl --break-glass` solely via `SO_PEERCRED` on local `ipc://` sockets while latching `Fault(break_glass)` upon core recovery. Refines `FR-004`, `FR-005`, `FR-007` (`ADR-023`, `ADR-025`).

#### Scenario: Remote or unleased mutating domain command rejected; local SO_PEERCRED break-glass succeeds and latches recovery fault
- **WHEN** an external client without the `InstrumentCore` lease sends a mutating HV command directly to a domain daemon, versus an operator invoking local `muonctl --break-glass` over UNIX IPC
- **THEN** the unleased direct call fails `Authorize() == false`, whereas local `SO_PEERCRED` `--break-glass` executes recovery, logs locally, and causes `InstrumentCore` to latch `Fault(break_glass)` upon reconnection

### Requirement: Commissioning-time `deployment_profile` and `recipe` governance in `ConfigService`
`StationConfigService` SHALL manage versioned T2 `deployment_profile` and `recipe` artifacts layered `base -> product -> site`, validate step/policy references against T0 compiled registries, allow hot-swap strictly in `Idle`, and expose full 9-state `DaqFsmState` (`Starting` / `Stopping`) across coordinator status and `muonctl`. Refines `FR-005` and `FR-008` (`ADR-023`).

#### Scenario: Hot-swapping deployment profile or recipe rejected outside Idle
- **WHEN** an engineer applies a modified T2 `recipe` or `deployment_profile` via `ConfigService` while `Lifecycle` is `Acquiring`
- **THEN** `StationConfigService` rejects the hot-swap with a guard error and preserves the active revision

### Requirement: Unified `InstrumentCore` host runtime, `Muon::InstrumentSdk::Fx3`, Python bindings, and HAL plugins
`Muon::InstrumentSdk` (`InstrumentRuntime` + C ABI v1) SHALL embed `Muon::InstrumentCore` with `daq_only` support, export optional `Muon::InstrumentSdk::Fx3` (`libusb`) separately so base SDK stays `libusb`-free, provide GIL-safe `nanobind` `abi3` Python bindings, and load versioned `.so` HAL drivers (`MuonPluginInfo`) over N-instance topologies. Refines `FR-005`, `FR-009` (`ADR-019`, `ADR-023`).

#### Scenario: Identical Python client controls inproc desktop FX3 and remote `shentie-device-3` without core changes
- **WHEN** a user runs the same `nanobind` Python `InstrumentClient` script against local `InstrumentRuntime` (`Muon::InstrumentSdk::Fx3` + mock/USB driver plugin) and against remote `muon_stationd`
- **THEN** both targets report compatible `InstrumentStatus`, `allowed_actions[]`, and non-blocking `asyncio` callbacks while base `libmuon_instrument_sdk.so` retains zero `libusb` linkage
