# instrument specification index

Entry point for the specification (platform engineering process §2). Index only; content lives in the linked documents.

| Layer | Document |
|---|---|
| Requirements (IDs `FR-NNN`; platform-qualified as `instrument:FR-NNN`) | `doc/requirements.md` |
| Architecture and decisions | `doc/architecture.md` (cross-references `platform/docs/adr/ADR-015`..`ADR-022`) |
| Behaviour specs (one per capability; changes in `openspec/changes/`) | `openspec/specs/` |
| Contracts | `contracts/station_backbone_services.yaml` and sibling `contracts/proto/muon/v1/*.proto` |
| Legacy references | see `AGENTS.md` and `platform/docs/legacy_inventory.md` |

## Surface Summary

- **Historical Telemetry Rollups (`muon.v1.TelemetryHistoryService` in `telem_tap/` & `stationd`)**:
  - `TelemTap::QueryRollups` serves thread-safe, read-only SQLite WAL `1m` (`telem_rollup_1m`) and `10m` (`telem_rollup_10m`) time-series rollups (`source = "telem_tap_sqlite"`, `mean_val = sum / count`, `metric_keys` filtering, `since_utc_ms`..`until_utc_ms` range, `"1m"`/`"10m"` auto-selection, and `max_buckets_per_series` default `2000`).
  - Exposed via `RegisterTelemetryHistoryRpcHandlers` over Backbone RPC when `history_rpc_endpoint` (`--history-rpc`) is configured on `muon_telem_tap` or `muon_stationd` (`StationHostConfig` / `station_topology.toml`), preserving 100% backward compatibility when omitted.
- **Role-Partitioned Station Configuration & Governance (`muon.v1.ConfigService` in `config_service/` & `stationd`, `ADR-022` §4, `FR-008`)**:
  - `StationConfigService` manages `station_topology.toml`, `device_map.toml`, optional `gateway.toml`, `approved_profiles.json`, and timestamped `.revisions/` snapshots with `GetStationConfig`, non-mutating `ValidateStationConfig` (`tomlplusplus` + cross-file bus/domain/profile diagnostics), atomic `ApplyStationConfig` & `RollbackStationConfig` (write-temp + rename guarded by live `daq_active || max_hv_abs_v > 50.0` safety lock unless `force_safe_only` mutates strictly safe `[ui]` metadata), and `PublishApprovedProfile` (dry-run `PipelineCompiler::Compile` validation for `kind == "pipeline"`).
  - Registered under `"config"` and `"muon.v1.ConfigService"` on `muon_stationd` (`--config-dir` / `--topology`) and `Muon::InstrumentSdk`.
- **Online Pipeline DAG Studio Introspection, Validation & Idle-Guarded Reload (`muon.v1.PipelineService` in `online_pipe/`)**:
  - `GetTopology`: returns `PipelineTopologySnapshot` (`pipeline_name`, raw `topology_toml`, live `active_run` & `active_mode`, compiled `nodes` with `params_toml` & typed `ports`, resolved `edges` with `column_tag` & `edm_type`, and `StageRegistry` `catalog` covering built-in stages and loaded `.so` plugins).
  - `ValidateTopology`: performs non-mutating dry-run TOML parse and `PipelineCompiler::Compile` check returning `valid`, `resolved_nodes`, `resolved_edges`, and structured `ERROR`/`WARN` `diagnostics` (`stage_id`, `message`).
  - `ReloadTopology`: strictly idle-guarded (`active_run == true` rejected immediately with `ok = false` without touching the running pipeline); when idle, validates via `PipelineCompiler`, optionally persists to writable `config_path` when `persist_to_active_path = true`, and atomically swaps the active pipeline generation.
- **Workstation Analyst Replay (`muon.v1.WorkbenchReplayService` / `muon_workbench_replayd`) vs. `Instrument HIL Simulator` (`muon-sim`, `ADR-022` §3, `FR-010`)**:
  - **`WorkbenchReplayService` (`workbench_replay/` + `muon_workbench_replayd`)**: released workstation/server analyst service scanning `--archive-root` (read-only `/data/muon/shentie/device_*/run/*`) + `--extra-dataset-dir` (`ListArchiveCatalog`, reporting boolean `mysql_configured`/`mongodb_configured`/`portal_configured` without reading or echoing env secrets) and running native `MuonCore` `StartReplaySession`/`ControlReplaySession`/`GetReplaySession` (`online_causal` vs. `offline_bracketed` conditions IOV markers, side-by-side A/B `comparison_topology_toml` feeding identical raw frame slabs into Pipeline A & Pipeline B, and optional `legacy_zenith_hist` parity).
  - **`Instrument HIL Simulator` (`muon-sim`)**: `muon_plant_replayd` + `tools/replay_feeder/` emulates FX3 slabs and Gen-1 Modbus-TCP slaves strictly for target-board (`OK3568-C`) Hardware-in-the-Loop and daemon FSM verification, distinct from analyst `muon_workbench_replayd`.
- **Dual-Plane Direct-ZMQ Operator CLI & 2-Mode `FTXUI` Console (`muonctl` in `apps/`, `ADR-022`, `FR-007`)**:
  - *Service Plane*: `--topology <station_topology.toml>` auto-discovery with `ipc://%t` expansion, `status`, `overview`, `domains`, `daq`, `pipeline`, `qc`, `tap <stage_id>` (RAII/`SIGINT` `ConfigureTap(enable: false)` teardown), `config <get|validate|apply|rollback>` (`ConfigService` RPC), dynamic `rpc [--list]`, and deprecated HIL `replay`.
  - *Hardware Ground-Truth Plane (`muonctl hw <status|usb|modbus|ipc|sqlite|clock> [--json]`)_*: Linux `/sys/bus/usb/devices` Cypress FX3 (`04b4:00f1`/`00f3`) speed negotiation (`5000 Mbps SuperSpeed Gen1` vs `480 Mbps USB2 DEGRADED`), collision-safe `device_map.toml` `muon_mbusd` TCP mux & read-only slave register probing (direct UART `/dev/ttyS*` skipped unless `--direct-maintenance`), UDS/ZMQ socket liveness, read-only `SQLITE_OPEN_READONLY` `PRAGMA quick_check` & WAL/table counts, and `adjtimex` clock synchronization.
  - *2-Mode `muonctl tui`*: **Rich Terminal Mode** (`--rich`, default on SSH/Ethernet/`xterm-256color`/`tmux`/`screen` and UTF-8 `TERM=linux`: UTF-8 box-drawing, Unicode Braille `U+2800..U+28FF` `2×4` sub-cell waveforms/projections, block `▁▂▃▄▅▆▇█` spectra, and TrueColor ISA-101 zero-green palette) and **7-Bit Serial-ASCII Fallback** (`--ascii`, auto-activated strictly on serial UART `/dev/ttyS*`/`ttyAMA*`/`ttyFIQ*`/`ttyUSB*`/`ttyACM*`, `TERM=vt100|vt102|vt220|dumb`, or `"C"`/`"POSIX"` non-UTF-8 locales: `0` bytes `>= 0x80` + 16-color ANSI).
- **Host Instrument Runtime SDK & Exported CMake Package (`Muon::InstrumentSdk` & `MuonInstrumentConfig.cmake`, `ADR-022`, `WS-004`, `FR-009`)**:
  - Exports `Muon::InstrumentSdk` (`libmuon_instrument_sdk.so`), `Muon::ConfigService`, `Muon::WorkbenchReplay`, `Muon::OnlinePipe`, `Muon::Domains`, `Muon::Hal`, and `Muon::TelemTap` via `MuonInstrumentConfig.cmake` with zero leaked internal headers and zero `libhv`/`libusb` linkage (`ADR-019`).
  - `muon::sdk::InstrumentRuntime` (`muon/sdk/instrument_runtime.hh`) and stable C99/C11 ABI (`muon/sdk/instrument_sdk.h`: `muon_sdk_create`, `muon_sdk_start`, `muon_sdk_stop`, `muon_sdk_start_run`, `muon_sdk_stop_run`, `muon_sdk_run_pedestal`, `muon_sdk_set_hv`, `muon_sdk_push_wire_fx3`, `muon_sdk_can_close_safely`, `muon_sdk_get_status_json`, `muon_sdk_call_rpc_json`, `muon_sdk_destroy`) run a daemon-free zero-port `inproc://` runtime for Case 2 `muon-desktop`, OEM hardware-integration partners, and bench tools.

Tests name the requirement IDs they cover.
