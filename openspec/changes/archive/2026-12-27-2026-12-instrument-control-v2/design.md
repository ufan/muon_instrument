# Design

## Context & Authority Comparison

| Source | Current Authority | Change Required in `2026-12-instrument-control-v2` |
|---|---|---|
| Current `instrument/include/muon/instrument/campaign_state_machine.hh` & `instrument_coordinator.cc` | 3-region FSM (`SafetySupervisor`, `CampaignLifecycle`, `OperationalContext`), `ManualHold` in lifecycle, TBM pause states (`PausedExcavating`/`PausedMoving`/`EmiBackoff`), unconditional `StopDaqIfRunning()` in `Shutdown()` | Superseded by `Muon::InstrumentCore` 4-region `HFSM2` (`Authority | Lifecycle | Safety | Context`), generic `Paused{reasons}` + policy plug-ins, recipes, and ownership-checked `Shutdown()` (`ADR-023`) |
| Current `instrument/sdk/src/instrument_runtime.cc` | Standalone stub coordinator FSM divergent from `muon_stationd` | Replaced cleanly by embedding `Muon::InstrumentCore` (`daq_only` / `lab` / `qc_bench` profiles) + optional `Muon::InstrumentSdk::Fx3` (`ADR-019` §3 amendment, `ADR-023`) |
| Current `instrument/tests/fixtures/coordinator_v1_golden_trace.json` | Pre-M3 HIL/coordinator baseline (15 ordered CloudEvents from `RunCoordinatorV1GoldenTraceParityTest`) | Binding differential oracle for M3.9 `continuous_campaign` recipe port |
| Platform `ADR-023`, `ADR-024`, `ADR-025` & Stage-3 Eval (`m1_tech_stack_evaluation.md`) | Proposed governing system architecture | Binding design rules once owner approves M1 gate |

## Goals / Non-Goals

**Goals:**
- Unify `muon_stationd --role=coordinator` and `muon::sdk::InstrumentRuntime` over one `Muon::InstrumentCore` library (`zero HTTP`, `zero libusb`, injected Backbone/HAL ports).
- Replace hardcoded campaign transitions with **`P1` (`HFSM2 v2.12.1 + C++17 IStep` sequencer)** executing approved data recipes and profile-selected policy plug-ins, behind an internal `IRecipeEngine` seam (`P2` fallback: `BehaviorTree.CPP v4.11.1` with `GROOT=OFF`/`SQLITE=OFF`).
- Persist structured transitions, authority handovers, commands, and ISA-18.2 alarms via **`P1` (`SQLite3 WAL` + `SQLiteCpp v4.0.0`)** behind `IInstrumentJournal` (`P2` fallback: `CRC32 NDJSON + .idx`).
- Ship **`P1` (`nanobind 3.1.0` `STABLE_ABI` `.abi3.so` + `scikit-build-core`)** Python bindings over `IClientSession` + `InstrumentRuntime` (`P2` fallback: `pybind11 3.1.0`) with mandatory `nb::gil_scoped_release` across blocking calls and destructor to prevent worker-wakeup deadlocks.
- Enforce Action Catalog guards, `InstrumentCore`-held domain leases (`require_lease_for_commands = true`), non-blocking async executor jobs, and local `SO_PEERCRED` break-glass recovery.

**Non-Goals:**
- Embedding HTTP servers in `instrument/` (`gateway/` retains HTTP/WS and `libsodium` user/token authentication per `ADR-019` / `ADR-025`).
- Changing offline raw MCAP/EDM formats (`ADR-002` / `daq`).

## Decisions & Alternatives

1. **Four-Region `HFSM2` & Ownership-Checked `Shutdown()` (`ADR-023`):** Separating `Authority` (`Autonomous | Operator | Maintenance | External | BreakGlass`) from `Lifecycle` (`Idle | Preparing | Calibrating | Verifying | RollingBack | Acquiring | Paused{reasons} | Fault(cause)`) and gating `Shutdown()` on active run/authority ownership fixes premature DAQ teardown during `SIGTERM` restarts and prevents `ManualHold` from masking safety/fault states. Alternative of extending flat enum flags was rejected after the audit documented state-coupling failures.
2. **Recipe Engine (`Layer A` `P1 > P2 > P3`):** Selected `HFSM2 v2.12.1 + C++17 IStep` (`53.2 ns/tick`, `0 B` heap, `47 KB` stripped) over `BehaviorTree.CPP v4.11.1` (`1.33 MB` minimal, `51.1 us/tick`, `high_resolution_clock` + `SequenceWithMemory::halt` caveats) and disqualified `SCXML` (`scxmlcc` AOT / `uscxml` dependencies).
3. **Instrument Journal (`Layer C` `P1 > P2 > P3`):** Selected `SQLite3 WAL` (`SQLiteCpp v4.0.0`, `12,531 rec/s`, `12.36 ms` `SIGKILL` recovery, zero new Buildroot deps) over `CRC32 NDJSON` (needs log compaction + `O(N)` crash scan) and `LMDB` (missing C/C++ Buildroot package, reader leaks on `SIGKILL`).
4. **Python Bindings (`Layer E` `P1 > P2 > P3`):** Selected `nanobind 3.1.0` (`STABLE_ABI` `abi3`, `137 KB` x86_64 / `121 KB` aarch64, `0.665 s` rebuild, `.pyi` stubgen, shutdown-safe `cleanup_guard`) vendored under `platform/third_party/nanobind/` over `pybind11` (`237 KB`, no released `STABLE_ABI`, `5×` slower rebuild) and `cffi`/`ctypes` (`instrument_sdk.h` omits `IClientSession`).
5. **Proxy-Only Mutating Domain Control + `SO_PEERCRED` Break-Glass (`ADR-025`):** Domains reject unleased commands outside `daq_only` loopback mode; only `InstrumentCore` holds leases; local shell `--break-glass` authenticates via kernel Unix `SO_PEERCRED`, writes a fallback journal, and triggers `Fault(break_glass)` upon core recovery.
6. **Backend-Agnostic `IDomainBackend` Seam + `BoardSessionRegistry` + In-Process `Psb::Sdk` (`ADR-030`):** Slow-control plugin boundary sits **above** host software controllers (`ILvBackend`..`IPoseBackend` on `Muon::Component`, `COMPONENT_KIND_DOMAIN_BACKEND`) so legacy Node-RED host state machines (`gen1_modbus`) coexist cleanly with on-board MCU controllers (`PsbDomainBackend` over vendored zero-dependency `Psb::Sdk` `P1 > psb-svc gRPC P2`) without split-brain ramp/trip loops or hardware-coupled `.proto` fields. `device_map.toml` `schema_version = 2` (`[boards.*]` + `[[bindings]]`) and `BoardSessionRegistry` (`Emergency P0 > Command P1 > Poll P2`) enable `N-to-1` multi-board HV channel aggregation and `1-to-M` single-poll `jw_hvb` HV + `BME280` `env/internal` sharing, while comm-loss fails closed (`HEALTH_FAULT` without advancing `observed_at`).

## Risks / Trade-offs

- **Shared component framework (IC-10, `ADR-023` §5):** Recipe step types and policy plug-ins register through `core`'s `Muon::Component` (`ComponentRegistry<Interface>`, `MuonPluginInfo` handshake, `jsoncons` param schemas) shared with pipeline stages; `ValidateRecipe` returns the shared `Diagnostic` contract. Execution engines stay separate (HFSM2 + `IStep` here, oneTBB in the pipeline).

- **GIL / Thread-Join Deadlock in Python SDK:** Mitigated by wrapping every blocking/locking `IClientSession` method and `~PyClientSession()` in `gil_scoped_release` and validating with 100-cycle rapid start/push/drain/GC and active-thread interpreter-exit tests.
- **Cross-Compiling `nanobind` `abi3` under `ok3568-aarch64.cmake`:** Mitigated by vendoring `nanobind` + `ext/robin_map`, `include()`-ing its CMake module directly (bypassing `CMAKE_FIND_ROOT_PATH_MODE_PACKAGE=ONLY`), and passing `Development.SABIModule` + target `Python_SOABI`.
