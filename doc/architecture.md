# Instrument Coordinator Architecture

Implements `ADR-015`, `ADR-016`, and `ADR-017`:

1. **Event Loop & Concurrency (`Standalone Asio v1.39.0`)**:
   - `InstrumentCoordinator` owns an `asio::io_context` and a single serialized `asio::strand` so every statechart transition, `asio::steady_timer` expiry (lease renewal, 1 Hz DQM poll, scheduled `0x0F` baseline, canary deadline, EMI backoff cooldown, manual auto-revert), and external command from `IInstrumentServer` executes race-free without nested mutexes.
   - Only `asio::steady_timer` (`CLOCK_MONOTONIC`) is permitted; `asio::system_timer` is prohibited so NTP/RTC jumps never break campaign cadence or leases.
2. **Statechart (`HFSM2 v2.12.1`)**:
   - `M::OrthogonalPeerRoot<LifecycleRegion, RegimeRegion>` with `ContextT<CampaignContext&>`, `static_assert`-checked `ChangeTo<S>()`, `HFSM2_ENABLE_TRANSITION_HISTORY` ON, and `HFSM2_ENABLE_STRUCTURE_REPORT` OFF.
3. **Domain Client & Outer Server Boundaries**:
   - Outbound: `IDaqServiceClient` (`HttpDaqServiceClient`), `IDqmServiceClient` (`HttpDqmServiceClient`), `ICalibrationRunner` (`SubprocessCalibrationRunner` invoking `muon_calib`).
   - Inbound: `IInstrumentServer` (`LibhvInstrumentServer` exposing OpenAPI 3.1.0 + RFC 9457 + CloudEvents 1.0 SSE + OpenMetrics 1.0).
