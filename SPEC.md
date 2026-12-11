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
- **Online Pipeline DAG Studio Introspection, Validation & Idle-Guarded Reload (`muon.v1.PipelineService` in `online_pipe/`)**:
  - `GetTopology`: returns `PipelineTopologySnapshot` (`pipeline_name`, raw `topology_toml`, live `active_run` & `active_mode`, compiled `nodes` with `params_toml` & typed `ports`, resolved `edges` with `column_tag` & `edm_type`, and `StageRegistry` `catalog` covering built-in stages and loaded `.so` plugins).
  - `ValidateTopology`: performs non-mutating dry-run TOML parse and `PipelineCompiler::Compile` check returning `valid`, `resolved_nodes`, `resolved_edges`, and structured `ERROR`/`WARN` `diagnostics` (`stage_id`, `message`).
  - `ReloadTopology`: strictly idle-guarded (`active_run == true` rejected immediately with `ok = false` without touching the running pipeline); when idle, validates via `PipelineCompiler`, optionally persists to writable `config_path` when `persist_to_active_path = true`, and atomically swaps the active pipeline generation.
- **Underground Tunnel Direct-ZMQ Operator CLI & 6-Tab `FTXUI` TUI (`muonctl` in `apps/`, `ADR-022`, `FR-007`)**:
  - `--topology <station_topology.toml>` auto-discovery (`MUON_STATION_TOPOLOGY` -> `./station_topology.toml` -> `/etc/muon/station_topology.toml`) with `ipc://%t` runtime-directory expansion (`$XDG_RUNTIME_DIR` / `/run/user/<uid>`), while honoring explicit `--rpc`, `--state-sub`, `--station-rpc`, `--station-state`, `--daq-rpc`, `--pipe-rpc`, `--regime-rpc`, and `--replay-rpc` overrides.
  - Direct-ZMQ subcommands: `muonctl qc [--json]` (`PipelineService/GetStatus` + `pipeline/metrics` LVC fallback rendering the `Muon::Qc` usability banner and 9-check table), `muonctl tap <stage_id> [--hz 5] [--count 10] [--json]` (streaming `tap/pipeline/<stage_id>` ADAS1128 strip-ADC, cluster, and 6-plane track summaries with guaranteed RAII/`SIGINT` `ConfigureTap(enable: false)` teardown), `muonctl replay <status|start|pause|resume|stop>` (with explicit Live-DAQ mutual-exclusion pre-check), and `muonctl rpc [--list] [<service> <method> ['{json_body}']]` (`DescriptorPool` + `DynamicMessageFactory` + `JsonStringToMessage` / `MessageToJsonString` loading `contracts.d/*.pb.bin` or `contracts.pb.bin`).
  - `muonctl tui [--ascii] [--dump-frame] [--tab 1..6]`: keyboard-driven 6-tab `FTXUI` underground console (`F1:Overview`, `F2:DAQ/Replay`, `F3:SlowCtrl`, `F4:Pipeline/Tap`, `F5:Physics/QC`, `F6:LVC/RPC`) enforcing ISA-101 zero-green nominal discipline, `[ Cancel ]`-default-focused confirmation & inline setpoint-diff modals (`Current -> Target (Δ)`), deterministic `120x36` headless `--dump-frame` rendering, and automatic 16-color pure 7-bit ASCII mode (`0` bytes `>= 0x80`) on `--ascii` or `TERM` in `{"linux", "vt100", "vt102", "vt220", "dumb", ""}` / non-UTF-8 locales.
- **Exported CMake SDK Package & Single-Process `inproc://` Embedding (`MuonInstrumentConfig.cmake`, `WS-004`)**:
  - Installs `MuonInstrumentConfig.cmake`, `MuonInstrumentConfigVersion.cmake`, and `MuonInstrumentTargets.cmake` under `${CMAKE_INSTALL_LIBDIR}/cmake/MuonInstrument`, exporting `Muon::Hal`, `Muon::Domains`, `Muon::TelemTap`, and `Muon::OnlinePipe` (`find_package(MuonInstrument CONFIG REQUIRED [COMPONENTS Hal Domains TelemTap OnlinePipe])`) with internal Asio/libmodbus/nlohmann_json/TomlPlusPlus/Quill dependencies quarantined behind private linkage and zero `libhv`/`libusb` linkage (`ADR-019`).
  - `muon::online::OnlinePipeApp` (`muon/online_pipe/online_pipe_app.hh`) provides non-blocking RAII `Start()` / `Stop()` / `Wait()` lifecycle and direct snapshot/control methods (`GetStatusSnapshot`, `GetTopologySnapshot`, `ReloadTopology`, `ConfigureTap`, `RecordStage`, `GetRecordings`) supporting inline `OnlinePipeConfig::topology_toml` and consolidated single-process `inproc://` hosting via `OnlinePipeConfig::shared_context` without shutting down the caller's `BackboneContext` on `Stop()`.

Tests name the requirement IDs they cover.
