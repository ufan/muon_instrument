# instrument: agent rules

Instrument coordinator repository (`muon_instrument` / `muon_instrumentd`), maturity `incubating`.
Platform rules: `../platform/AGENTS.md` (also generated at the workspace root).

## Read first (every AI tool)

In a muon workspace, start by reading `../platform/AGENTS.md`. It holds the workspace rules, which some
tools do not load automatically from outside this repository. Then follow the session protocol:
- follow the `muon-session` skill and `../platform/work/README.md`: explicit assignments first;
  otherwise use `../platform/work/index.yml` for orientation, without automatically taking work;
- verify and commit scoped changes; update only the relevant assigned handoff. Discussion alone
  requires no repository edits. Parallel workers report results to their integrator.

- Spec index: [SPEC.md](SPEC.md).
- Dependencies (platform ADR-015): system contracts (`../contracts`) only. Never link `core` internal libraries or other domains directly; talk to `muon_daqd`, `muon_dqm`, and `muon_calib` over their documented runtime contracts.
- Legacy references (read-only, never a dependency): `../legacy/config` (channel/link layout reference).
- Verify: `cmake --preset dev && cmake --build --preset dev -j && ctest --preset dev --output-on-failure` (from this directory; `muon verify instrument` in a workspace).

## Local hard rules

- Strictly C++17, zero compiler warnings (`-Wall -Wextra -Wpedantic`), Linux x86_64 and ARM64 Buildroot (GCC 9.3/10.3+) compatible.
- `InstrumentCoordinator` runs exclusively on Standalone `Asio` (`ASIO_STANDALONE`, `ASIO_SEPARATE_COMPILATION`, `asio::steady_timer` ONLY — ban `asio::system_timer`) with zero `libhv` includes.
- Enforce all three `HFSM2` guardrails: `ContextT<CampaignContext&>`, `static_assert`-checked `ChangeTo<S>()`, `HFSM2_ENABLE_TRANSITION_HISTORY` ON / `HFSM2_ENABLE_STRUCTURE_REPORT` OFF.
- Keep `libhv` strictly inside `libhv_instrument_server.cc`, always using `SetHeader("Content-Type", ...)`.
