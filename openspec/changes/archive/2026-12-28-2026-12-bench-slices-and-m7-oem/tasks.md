# Tasks

- [x] 1.1 Replace hardcoded `MUON_DEFAULT_QC_CONFIGS_DIR` and `CONSUMER_WORKSPACE_ROOT` with runtime `$ORIGIN/../share/muon_{core,instrument}` discovery and install default configs/recipes under `share/muon_instrument/`.
- [x] 1.2 Add `muonctl pipe {status,topology,validate,reload,watch,set,tap,record,reset-qc}`, `muonctl actions [--service <svc>] [--json]` reading compiled `(muon.v1.action)` proto options, and `MUON_IPC_DIR` standalone domain auto-discovery.
- [x] 1.3 Add PEP 517 `pyproject.toml`, `.pyi` stub, pure-Python zero-C++-dep `GatewayClient` (`.daq`, `.pipeline`, `.domain()`, `.station`) + lazy `_muon_sdk` loader in `muon_sdk`, and `instrument/sdk/examples/bench_daq_and_qc_check.py`.
- [x] 2.1 Verify with `muon verify instrument` covering zero-workspace-path `instrument.package_consumer`, `muonctl pipe` & `muonctl actions`, and dual-mode `muon_sdk` tests.
