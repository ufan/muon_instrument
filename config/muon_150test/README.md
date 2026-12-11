# `muon_150test` Standalone Lab Bench Configurations

First-class configurations for the `jw-muon-150test` standalone FX3 DAQ / DUT test bench
(`lab_absolute` firmware convention, 6 chips/ADM, negative-going ADAS1128 comparator, mask `0x000000`).

## Files

- `station_topology.toml`: Marks only `daq` as `required` and all slow-control domains
  (`hv`, `gas`, `lv`, `env/*`, `vibration/*`, `pose`, `regimed`, `dqm`) as `optional`, so
  `muon_stationd`, `muon_online_pipe`, and `muon_gatewayd` run cleanly without tripping
  `SafetySupervisor` when slow-control hardware is not attached.
- `device_map.toml`: Hardware bus map derived from the bench Node-RED reference (`HV1` 4-ch Gen-1
  HV on `rtu:///dev/ttyS0?baud=19200` `unit_id=12`, `LV1` PDU on `tcp://192.168.0.7:1330`
  `unit_id=1`, and optional `HV2` external DUT on `rtu:///dev/ttyUSB0?baud=115200` `unit_id=1`).
- `gateway.toml`: Standalone `muon_gatewayd` configuration matching `station_topology.toml` IPC
  endpoints (`CLI/envvar > gateway.toml > default`).
- `150only_campaign.toml`: 3-layer `0.4 mm x 384` reference telescope (`links 0..2`,
  `z = [-70, 0, +70] mm`, `fired_strips = 2`).
- `fullsys_campaign.toml`: 3-layer `0.4 mm x 384` reference telescope + `1.6 mm x 256` DUT
  (`link 3`, `z = -174.3 mm`, `trigger_layers = 3`, `fired_strips = 2`).

## Preflight Validation & Typical Standalone Bench Launch

```bash
# 0. Preflight-validate the station config bundle
muon station validate instrument/config/muon_150test --strict

# 1. FX3 DAQ daemon (lab_absolute, 6 chips/ADM)
muon_daqd --board fx3 --threshold-convention lab_absolute --chips-per-adm 6

# 2. Station coordinator (standalone topology + campaign config)
muon_stationd \
  --mode gen1 \
  --device-map instrument/config/muon_150test/device_map.toml \
  --topology instrument/config/muon_150test/station_topology.toml \
  --config instrument/config/muon_150test/fullsys_campaign.toml

# 3. Online reconstruction + Muon::Qc (T9 Reference-Telescope + DUT calibration)
muon_online_pipe \
  --config core/configs/topologies/T9_dut_calibration_bench.toml \
  --qc-profile core/configs/qc/dut_calibration_bench.toml \
  --detector 150fullsys \
  --slab-endpoint ipc:///tmp/muon_daq_raw.ipc \
  --rpc-endpoint ipc:///tmp/muon_pipe_rpc.ipc \
  --state-pub ipc:///tmp/muon_pipe_state.ipc

# 4. Outer HTTP/WS/SSE/OpenMetrics edge gateway
muon_gatewayd --config instrument/config/muon_150test/gateway.toml
```
