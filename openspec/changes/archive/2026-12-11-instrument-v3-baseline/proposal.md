# Proposal

## Why

`instrument/` provides the 7x24 station coordinator (`muon_stationd`), optional hardware/sensor domain controllers, `ConditionsBridge`, `muon_online_pipe`, `muon_telem_tap`, and `muonctl` (`ADR-015`..`ADR-021`), verified across `x86_64`, native ARM64 (`ok3568-device-1` `systemd` replay), and live hardware benches (`shentie-device-3`, `jw-muon-150test` 3-hour cosmic run). Baselining its capabilities under OpenSpec transitions `instrument` from `incubating` to `active`.

## What Changes

Establishes the three controlled OpenSpec capabilities of `instrument/` (`Depends on: daq/2026-12-11-daq-v3-iteration-1-baseline`):

- Three-region orthogonal `HFSM2` station coordinator, interleaved baseline calibration, and `autonomous ↔ manual` lease/safety preemption (`campaign-coordinator`).
- Optional 3-layer slow-control/sensor domains (`muon_hal`/`muon_mbusd`), `muon_regimed` context fusion, single-writer `ConditionsBridge`, and bounded SQLite `muon_telem_tap` (`station-domains`).
- Live `muon_online_pipe` (`SlabSubscriber` → `MuonCore`), segmented `tracks.mcap` ring retention, and dual-category `pipeline/tracks/{tight,mva}` publishing (`online-pipeline`).

## Capabilities

### New Capabilities

- `campaign-coordinator`: Three-region `HFSM2` coordinator (`SafetySupervisor` × `CampaignLifecycle` × `OperationalContext`), baseline/threshold policies, and lease/safety preemption (`FR-001`, `FR-002`, `FR-004`).
- `station-domains`: Optional slow-control/sensor domains, `muon_regimed` operational context fusion, single-writer `ConditionsBridge`, and `muon_telem_tap` (`FR-003`, `FR-005`).
- `online-pipeline`: `muon_online_pipe` live `MuonCore` execution, segmented `tracks.mcap` retention, and dual working-point StateBus track publishing (`FR-003`, `FR-005`).

### Modified Capabilities

<!-- None: initial capability baseline. -->

## Impact

- Populates `openspec/specs/{campaign-coordinator,station-domains,online-pipeline}/spec.md` and promotes `instrument/.muon/repo.yml` to `maturity: active`.

## Approval

Status: approved
By: owner (human, authority: owner)
Date: 2026-12-11
