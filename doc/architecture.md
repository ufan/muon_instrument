# Instrument Coordinator & Station Services Architecture

Implements `ADR-015`, `ADR-016`, `ADR-017`, `ADR-018`, `ADR-019`, `ADR-020`, `ADR-021`, and `ADR-022` (Platform v3):

1. **Consolidated Station Host (`muon_stationd`) & Coordinator (`muon_instrumentd`)**:
   - Runs `asio::io_context` + serialized `asio::strand` driving campaign ticks, 24/7 safety polling, lease renewals, manual auto-revert, and TTL `maintenance_bypass` strictly via `asio::steady_timer` (`CLOCK_MONOTONIC` only), with `systemd` `Type=notify` + `WatchdogSec=15s` keepalive.
   - `muon_stationd` shares one `muon::bb::BackboneContext` (`io_threads=0` in pure `inproc://` mode or `io_threads=1` with `--ipc-dir`) across all domain controllers, `RegimeEngine`, and `InstrumentCoordinator`, zero `libhv` anywhere.
   - Consumes `Muon::Qc` `RECALIBRATION_NEEDED` status from `pipeline/metrics` into `InstrumentCoordinator` (`alignment_policy = "stage_for_approval"`).
2. **Three-Region Statechart (`HFSM2`)**:
   - `M::OrthogonalPeerRoot<SafetyRegion, LifecycleRegion, OperationalContextRegion>` enforcing `ContextT<CampaignContext&>`, `static_assert`-checked `ChangeTo<S>()`, `HFSM2_ENABLE_TRANSITION_HISTORY` ON, and `HFSM2_ENABLE_STRUCTURE_REPORT` OFF.
3. **Two-Horizon Epoch-Blanked Feedback & Single-Writer `ConditionsBridge`**:
   - Separates Fast (`1-30 s` runaway ring buffer) from Slow (`EWMA + CUSUM + Hysteresis`), writing deadband-compressed `gas_gain_env`, `detector_attitude`, `station_extrinsics`, and `context_interval` IOVs into `conditions.db` (`SQLite3` WAL).
4. **Station Processes, Bounded 7x24 Retention & Replay Tools**:
   - `hal/` (`muon_hal` + `muon_mbusd` `Modbus-TCP` multiplexer + `TraceReplayAdapter`).
   - `domains/` (`muon_domaind`: Gen-1 Modbus / Sim / Replay controllers over `BackboneDomainServer`).
   - `regime/` (`muon_regimed`: dual-timestamp context & TBM ring fusion over `BackboneRegimeServer`).
   - `online_pipe/` (`muon_online_pipe`: bounded `SlabSubscriber` queue with `drop_oldest_on_overflow` & per-slab `host_mono_ns` -> `MuonCore` `oneTBB` pipeline + `Muon::Qc` -> bounded rotated track MCAP segments + StateBus `pipeline/tracks` [plus dual working-point categories `pipeline/tracks/tight` and `pipeline/tracks/mva` when `quality_scorer = "dual_working_points"`] + `XPUB` `NodeTap` + `PipelineService` DAG Studio `GetTopology`/`ValidateTopology`/idle-guarded `ReloadTopology` generation swap + `SIGTERM` drain watchdog).
   - `telem_tap/` (`muon_telem_tap`: `StateSubscriber` -> bounded SQLite WAL spool with periodic `PRAGMA wal_checkpoint(TRUNCATE)`, `1m`/`10m` rollup tables served read-only via `TelemetryHistoryService/QueryRollups` when `history_rpc_endpoint` is configured in `telem_tap` or `stationd`, + bounded JSONL/InfluxLP + non-blocking `AF_UNIX`).
   - `muon_plant_replayd` + `tools/replay_feeder/` (direct read-only MySQL/MongoDB chunked replay server for `OK3568-C` bench verification).
   - `config/{shentie_device_3,muon_150test,ok3568_replay_bench}/` (per-station bundles including standalone `gateway.toml`, validated via `muon station validate`).
   - `apps/muonctl_main.cc` (`muonctl`: unified Backbone RPC & StateBus operator CLI).
