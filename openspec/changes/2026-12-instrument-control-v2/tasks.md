# Tasks

Iteration: `platform/iterations/2026-12-instrument-control-iteration-1/` (`M1` baseline + `M3`/`M4`/`M6`).

## 1. Pre-M3 Golden Trace & M3 `Muon::InstrumentCore` Extraction

- [x] 1.1 Capture and verify pre-M3 deterministic coordinator HIL trace (`instrument/tests/fixtures/coordinator_v1_golden_trace.json`, `RunCoordinatorV1GoldenTraceParityTest`, `FR-001`, `FR-002`, `FR-004`).
- [x] 1.2 Extract `Muon::InstrumentCore` (`instrument/instrument_core/`, zero HTTP/`libusb`) as the sole 4-region `HFSM2` (`Authority | Lifecycle | Safety | Context`) with strict per-state edges, hardware reality reconciliation, latched `Fault(cause)`, Action Catalog guard layer, CSPRNG session grant arbitration, and ownership-guarded `Shutdown()` (`FR-001`, `FR-004`, `ADR-023`).
- [x] 1.3 Port policy plug-ins (`microphonics_backoff`, `motion_pause`, `emi_runaway`, `baseline_cadence`, `drift_recal`, `hot_strip_overlay`, `alignment_staging`) and executable `IRecipeStep::Execute` / `IPolicyPlugin::Evaluate` dispatch + `continuous_campaign` natively inside `InstrumentCore`, retiring `CampaignStateMachine` and `StationService` (`FR-002`, `FR-003`).
- [x] 1.4 Implement async non-blocking executor, SQLite WAL Instrument Journal (`QueryJournal`, `AckAlarm` ISA-18.2), T2 `deployment_profile`/`recipe` support in `ConfigService`, `muon_stationd --role=coordinator` consolidation (retiring `muon_instrumentd`), and full 9-state DAQ `Starting`/`Stopping` coordination (`FR-001`, `FR-005`, `FR-008`).

## 2. M4 Authority, Principal Propagation & 5-Tier `muonctl`

- [x] 2.1 Consume `RpcEnvelope` caller principal/role, enforce core-held domain leases (`require_lease_for_commands = true`) & `FORCE_RECLAIM` restriction across domain servers (`FR-004`, `ADR-025`).
- [x] 2.2 Implement 5-tier `muonctl` (`Normal`, `maint` under `Maintenance` scope, lease-exempt direct `Safety`, local `ipc://` `SO_PEERCRED` `--break-glass` with fallback journal + `Fault(break_glass)` recovery, and Action Catalog-generated verb tables in M7) (`FR-007`, `ADR-025`).

## 3. M6 SDK, `nanobind` Python Bindings & Open HAL Drivers

- [ ] 3.1 Embed `Muon::InstrumentCore` inside `InstrumentRuntime` (retiring stub FSM, supporting `daq_only`), add optional `Muon::InstrumentSdk::Fx3` `.so`, evolvable C ABI v1 (`struct_size`, `SOVERSION 1`), and typed `InstrumentClient`/`DomainClient` facades (`FR-009`, `ADR-019`, `ADR-023`).
- [ ] 3.2 Vendor `platform/third_party/nanobind/` and build `P1` `nanobind` `abi3` Python bindings with GIL-release wrappers across all locking `IClientSession` calls + destructor (`x86_64` + `aarch64` wheel verification, `FR-009`).
- [ ] 3.3 Extract backend-agnostic `IDomainBackend` interfaces (`ILvBackend`..`IPoseBackend`, `COMPONENT_KIND_DOMAIN_BACKEND`) + versioned `.so` plugin registry (`MuonPluginInfo`), quarantine Gen-1 Node-RED logic in `gen1_modbus` with fail-closed comm-loss liveness, add `device_map.toml` v2 (`[boards.*]` + `[[bindings]]` lossless `params` round-trip) + `BoardSessionRegistry` + in-process `PsbDomainBackend` (`Psb::Sdk`), and enforce topology-driven spawning + N-instance safety preemption (`FR-001`, `FR-004`, `FR-005`, `ADR-030`).

## Verification

- [x] V.1 Run `openspec validate --all --strict` inside `instrument/` and verify 0 errors across `campaign-coordinator` and `station-domains`.
- [ ] V.2 Run `muon verify instrument` covering `RunCoordinatorV1GoldenTraceParityTest`, FSM/guard/safety/authority tests (`FR-001`..`FR-009`), `ldd` zero-`libusb` check on `libmuon_instrument_sdk.so`, and GIL-deadlock Python regression suite.
- [x] V.3 Deploy to `shentie-device-4` (`192.168.101.248:1880`, replacing disassembled `shentie-device-3`; `field_tbm` + `continuous_campaign` + `field_relative` `campaign.toml`) and verify `Station` status (`LIFECYCLE_STATE_ACQUIRING`, `SAFETY_STATE_NORMAL`, `HEALTH_OK`), Option C non-destructive authority handover (`AUTONOMOUS -> OPERATOR -> AUTONOMOUS`, CSPRNG token redacted on StateBus), gateway quarantine (`POST /api/v1/rpc/daq/GetStatus -> 403`), and live telemetry across all 8 slow-control domains + FX3 DAQ + `muon_online_pipe` (`2026-12-17`). *(Hardware tests skipped during automated runs: destructive live physical HV `SafetyPreempt(ABORT)` / over-voltage trips against energized Micromegas chambers `~870–973 V` run only in explicitly scheduled supervised hardware test windows.)*
