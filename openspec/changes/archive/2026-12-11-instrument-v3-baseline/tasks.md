# Tasks

## 1. Instrument & Station Services Conformance

- [x] 1.1 Verify 3-region `HFSM2` coordinator, calibration/canary policies, and `autonomous ↔ manual` lease/safety preemption (`FR-001`, `FR-002`, `FR-004`).
- [x] 1.2 Verify optional domain controllers, `muon_mbusd`, `muon_regimed` dual-timestamp context fusion, `ConditionsBridge`, and bounded `muon_telem_tap` (`FR-003`, `FR-005`).
- [x] 1.3 Verify `muon_online_pipe` `SlabSubscriber` → `MuonCore` reconstruction, segmented `tracks.mcap` ring retention, and dual-category `pipeline/tracks/{tight,mva}` publishing (`TestDualWorkingPointOnlinePublishing`).

## 2. Verification

- [x] 2.1 Run `openspec validate --all --strict --archived --no-interactive` and `muon verify instrument` (12/12 CTests PASS; `ok3568-device-2` physical bench integration not run — deferred until bench assembly).
