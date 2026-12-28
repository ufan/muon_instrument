## Why

Implements `ADR-032` and `ADR-033` in `instrument/`: migrates to `muon::backbone` Three-Bus APIs and full-word C++ namespaces (`muon::telem_historian`, `muon::online_pipe`, `muon::instrument::cli`), renames `TelemTap` -> `TelemHistorian` (`muon-telemd`) and all daemons to `kebab-case` (`muon-stationd`, `muon-piped`, `muon-domaind`, `muon-mbusd`, `muon-regimed`, `muon-hil-simd`, `muon-workbench-replayd`), switches to the single canonical `state/*`/`event/*`/`tap/*` topic tree and `muon-<svc>.{control,state,data}.ipc` sockets, enforces `x86_64`-only Python SDK builds, unifies `muonctl daq` + `muonctl gateway`, and adds the `replxx`-backed `muonctl shell` interactive REPL.

## What Changes

- **BREAKING**: Rename `instrument/telem_tap` -> `instrument/telem_historian` (`Muon::TelemHistorian`, `muon-telemd`) and rename all instrument daemons to `muon-<role>d`.
- **BREAKING**: Publish/consume only canonical `state/*`, `event/*`, and `tap/*` topics (eliminating double-publishes) and `muon-<svc>.{control,state,data}.ipc` endpoints; disable Python SDK installation/builds outside native `x86_64`.
- Add `muonctl daq` (`Muon::DaqHmi`), `muonctl gateway` (zero-`libhv` Asio client), and `muonctl shell` (`IShellLineEditor` + `P1` `replxx` interactive REPL with persistent session, auto-renewed authority/lease, `use <scope>`, schema-driven completion/hints/highlighting, thread-safe async `[ALARM]`/`[LEASE]` notifications, two-phase `Ctrl-C`, and `< script` batch execution).

## Impact

- Affected specs: `campaign-coordinator`, `online-pipeline`, `station-domains`
- Affected code: `instrument/CMakeLists.txt`, `instrument/CMakePresets.json`, `instrument/**`.
