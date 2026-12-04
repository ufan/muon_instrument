# muon_instrument

Instrument-level campaign coordinator (`muon_instrumentd`) for portable Micromegas muography stations, implementing `ADR-015` and `ADR-017`.

## Responsibilities

- Orchestrates autonomous 7×24 and lab campaigns across domain services (`muon_daqd`, `muon_dqm`, `muon_calib`, and future HV/gas/IMU/TBM PLC services) strictly over contract interfaces (`IDaqServiceClient`, `IDqmServiceClient`, `ICalibrationRunner`).
- Executes a 2-region orthogonal `HFSM2 v2.12.1` statechart (`Lifecycle` × `Regime`) on a **Standalone `Asio v1.39.0`** monotonic event loop (`asio::io_context` + `asio::strand` + `asio::steady_timer`).
- Manages startup and periodic interleaved `0x0F` pedestal baselines (deferred to `QUIET` during TBM microphonics), `15–30 s` `0x0B` canary verification with automatic rollback to last-known-good `TriggerThresholdConfig`, bounded hot-strip mask overlays, and explicit `autonomous ↔ manual` DAQ control-lease handoff with configurable monotonic auto-revert.
- Keeps `libhv` strictly isolated behind the replaceable `IInstrumentServer` outer adapter (`ADR-016`), enabling drop-in `Protobuf/gRPC` transport on server deployments (`ADR-003`) without modifying coordinator logic.

## Build & Verify

```bash
cmake --preset dev
cmake --build --preset dev -j
ctest --preset dev --output-on-failure
```

Dependency rule (`ADR-015`): depends on `muon_contracts` (system contracts) only; communicates with `core` domain services strictly over runtime service contracts and CLI boundaries.
