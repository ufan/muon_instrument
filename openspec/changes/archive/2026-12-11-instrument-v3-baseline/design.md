# Design

## Context

`instrument/` coordinates `daq/` (`muon_daqd` / `muon_replay`), `core/` (`MuonCore` inside `muon_online_pipe`), and slow-control/sensor buses (`muon_mbusd`) over `Muon::Backbone` (`ADR-018`, `ADR-019`, `ADR-021`), with `gateway/` serving as the sole outer HTTP/WS boundary.

## Goals / Non-Goals

**Goals:**
- Guarantee 24/7 safety supervision (`SafetySupervisor`) and lease-exempt downward `SafetyCommand` preemption even during `ManualHold` (`FR-001`, `FR-004`).
- Decouple station topology so lab benches (`jw-muon-150test`, `shentie-device-3`) and replay appliances (`ok3568-device-1`) enable only present domains while enforcing single-writer `conditions.db` updates via `ConditionsBridge` (`FR-005`).
- Keep `muon_online_pipe` bounded in memory and storage (`drop_oldest_on_overflow`, segmented `tracks.mcap` ring eviction) while supporting 3-policy working-point track publishing (`ADR-021`).

**Non-Goals:**
- Embedding HTTP servers inside `muon_stationd` or `muon_online_pipe` (`ADR-019`).

## Decisions

1. **Three-region orthogonal `HFSM2` coordinator (`FR-001`, `FR-002`, `FR-004`, `ADR-018`):** Separates safety interlocks, autonomous campaign lifecycle (including `frozen` vs `adaptive_bounded` threshold epochs), and operational regime/noise context instead of a flat enum FSM.
2. **Declarative `station_topology.toml` + `device_map.toml` + single-writer `ConditionsBridge` (`FR-003`, `FR-005`):** Optional domains run over `muon_hal`/`muon_mbusd` or `TraceReplayAdapter`; `ConditionsBridge` + `ExtrinsicsSynthesizer` exclusively write `conditions.db` IOVs while `muon_telem_tap` maintains a bounded WAL-checkpointed SQLite TSDB.
3. **Bounded `muon_online_pipe` + dual working-point StateBus topics (`ADR-021`):** Publishes `pipeline/tracks` plus `pipeline/tracks/tight` and `pipeline/tracks/mva` when Policy 1 (`dual_working_points`) is active.

## Risks / Trade-offs

- **Overload under extreme TBM shock bursts on ARM64:** Mitigated by `64 MiB` `drop_oldest_on_overflow` slab queue cap so live monitoring stays current while `muon_daqd` persists lossless raw MCAPs.
