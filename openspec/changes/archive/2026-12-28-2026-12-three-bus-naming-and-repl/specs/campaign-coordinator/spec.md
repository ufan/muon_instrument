## ADDED Requirements

### Requirement: Unified `muonctl` Runtime Control CLI and `replxx` Interactive REPL Shell
`muonctl` SHALL serve as the single runtime control CLI across station coordination, DAQ (`muonctl daq`), pipeline (`muonctl pipe`), domains, conditions, and gateway (`muonctl gateway`), and SHALL provide an interactive REPL (`muonctl shell`) backed by `IShellLineEditor` (`P1` `replxx`) with persistent connections, lease renewal, schema completion, async alerts, and batch execution.

#### Scenario: Interactive REPL maintains session across commands and async alarm print
- **WHEN** an operator runs `muonctl shell` in a PTY, switches focus with `use daq`, and an asynchronous alarm arrives while typing a command
- **THEN** the alarm prints cleanly above the prompt without corrupting the partial input, Tab completion resolves schema-valid tokens, and `Ctrl-C` during a streaming `tap` command returns to the prompt without dropping the session

### Requirement: `x86_64`-Only Python SDK Build and Packaging Boundary
`instrument` SHALL build and install Python `muon_sdk` (`GatewayClient` and `nanobind` `_muon_sdk`) exclusively on native `x86_64` hosts and SHALL NOT compile or install Python artifacts on embedded ARM cross-compilation targets.

#### Scenario: Cross-compiling `instrument` for ARM64 embedded target
- **WHEN** `instrument` is configured under `cross` or `cross-test` (`CMAKE_CROSSCOMPILING=ON`)
- **THEN** `MUON_INSTRUMENT_BUILD_PYTHON` is disabled and zero files are installed under `lib/python/muon_sdk`
