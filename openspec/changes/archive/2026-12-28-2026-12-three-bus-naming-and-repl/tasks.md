## 1. Implementation

- [x] 1.1 Migrate `instrument` to `muon::backbone` Three-Bus APIs, full-word namespaces (`muon::telem_historian`, `muon::online_pipe`, `muon::instrument::cli`), and `x86_64`-only Python SDK CMake guards.
- [x] 1.2 Rename `TelemTap` -> `TelemHistorian` (`muon-telemd`) and rename all daemons to `muon-<role>d`; switch to canonical `state/*`/`event/*`/`tap/*` topics and `muon-<svc>.{control,state,data}.ipc` sockets.
- [x] 1.3 Integrate `Muon::DaqHmi` (`muonctl daq`) and zero-`libhv` `muonctl gateway` into unified `muonctl`.
- [x] 1.4 Implement `muonctl shell` (`IShellLineEditor` + `ReplxxLineEditor`) with PTY + non-TTY pipe CTests.
