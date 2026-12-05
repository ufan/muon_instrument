# Instrument Coordinator & Station Services Architecture

Implements `ADR-015`, `ADR-016`, `ADR-017`, and `ADR-018`:

1. **Sole System Coordinator (`muon_instrumentd`, `Standalone Asio v1.39.0`)**:
   - Owns an `asio::io_context` and a serialized `asio::strand` driving campaign ticks, 24/7 safety polling (`safety_timer_`), lease renewals, manual auto-revert, and TTL `maintenance_bypass` strictly via `asio::steady_timer` (`CLOCK_MONOTONIC` only; zero `libhv` includes).
2. **Three-Region Statechart (`HFSM2 v2.12.1`)**:
   - `M::OrthogonalPeerRoot<SafetyRegion, LifecycleRegion, OperationalContextRegion>` enforcing `ContextT<CampaignContext&>`, `static_assert`-checked `ChangeTo<S>()`, `HFSM2_ENABLE_TRANSITION_HISTORY` ON, and `HFSM2_ENABLE_STRUCTURE_REPORT` OFF.
3. **Two-Horizon Epoch-Blanked Feedback & Single-Writer `ConditionsBridge`**:
   - `FeedbackController` separates Fast (`1-30 s` runaway ring buffer) from Slow (`EWMA + CUSUM + Hysteresis` blanked for `settling_blank_seconds` across HV ramps, non-`quiet` noise transitions, and `threshold_epoch_id` updates).
   - `ConditionsBridge` + `ExtrinsicsSynthesizer` write deadband-compressed `gas_gain_env`, `detector_attitude`, `station_extrinsics` (`rev 1` online & `rev 2` ring backfill), and `context_interval` IOVs into `conditions.db` (`SQLite3` WAL).
4. **Staged Station Binaries & Libraries Inside `instrument/`**:
   - `hal/` (`muon_hal` + `muon_mbusd` two-lane write-priority `Modbus-TCP` multiplexer + `TraceReplayAdapter`).
   - `domains/` (`muon_domaind`: 3-layer MCU-simulating `lv`, `hv`, `gas`, `env`, `vibration`, `pose` controllers + Gen-1 Modbus / Sim / Replay adapters).
   - `regime/` (`muon_regimed`: dual-timestamp operational context & TBM ring fusion with `regime.db`).
   - `telem_tap/` (`muon_telem_tap`: pure-consumer Influx Line Protocol / JSONL tap preserving `event_time_utc_ns` for `Fluent Bit`).
