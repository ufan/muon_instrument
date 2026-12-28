## ADDED Requirements

### Requirement: Zero-source SDK relocation, `muonctl actions` catalog reflection, and dual-mode `muon_sdk` wheel
`instrument/` SHALL verify relocated SDK installs without workspace source paths, expose `muonctl actions` directly from compiled `(muon.v1.action)` descriptors plus `MUON_IPC_DIR` standalone domain discovery, and package Python `muon_sdk` (`0.3.0a1` wheel + `.pyi`) with a zero-C++-dep HTTP/SSE/WS `GatewayClient` alongside lazy-loaded native `_muon_sdk` (`FR-007`, `FR-009`, `ADR-023`, `ADR-025`).

#### Scenario: Pure-Python GatewayClient runs without native C++ libraries while relocated C/C++ consumer runs without workspace paths
- **WHEN** `muon_sdk.GatewayClient` is imported in an isolated Python `venv` without native `.so` libraries and `instrument.package_consumer` runs without `CONSUMER_WORKSPACE_ROOT`
- **THEN** `GatewayClient` drives live Gateway RPC/stream calls cleanly, `muonctl actions --json` reflects `(muon.v1.action)` specs, and the relocated C11/C++17 SDK consumer passes using installed `share/` resources
