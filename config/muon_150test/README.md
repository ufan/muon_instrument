# `muon_150test` Standalone Lab Bench Configurations

First-class configurations for the `jw-muon-150test` standalone FX3 DAQ / DUT test bench
(`lab_absolute` firmware convention, 6 chips/ADM, negative-going ADAS1128 comparator, mask `0x000000`).

## Files

- `station_topology.toml`: Marks only `daq` as `required` and all slow-control domains
  (`hv`, `gas`, `lv`, `env/*`, `vibration/*`, `pose`, `regimed`, `dqm`) as `optional`, so
  `muon_stationd`, `muon_online_pipe`, and `muon_gatewayd` run cleanly without tripping
  `SafetySupervisor` when slow-control hardware is not attached.
- `150only_campaign.toml`: 3-layer `0.4 mm x 384` reference telescope (`links 0..2`, `z = [-70, 0, +70] mm`).
- `fullsys_campaign.toml`: 3-layer `0.4 mm x 384` reference telescope + `1.6 mm x 256` DUT
  (`link 3`, `z = -174.3 mm`, `trigger_layers = 3`).

## Typical Standalone Bench Launch

```bash
# 1. FX3 DAQ daemon (lab_absolute, 6 chips/ADM)
muon_daqd --board fx3 --threshold-convention lab_absolute --chips-per-adm 6

# 2. Station coordinator (standalone topology + campaign config)
muon_stationd \
  --topology instrument/config/muon_150test/station_topology.toml \
  --campaign-config instrument/config/muon_150test/fullsys_campaign.toml

# 3. Online reconstruction + Muon::Qc
muon_online_pipe \
  --config core/configs/topologies/T1_standard_muon.toml \
  --detector 150fullsys \
  --slab-endpoint ipc:///tmp/muon_daq_raw.ipc \
  --rpc-endpoint ipc:///tmp/muon_pipe_rpc.ipc \
  --state-pub ipc:///tmp/muon_pipe_state.ipc
```
