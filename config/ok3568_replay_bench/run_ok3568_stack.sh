#!/usr/bin/env bash
set -euo pipefail

# Runs the full v3 Muon runtime stack on ok3568-device-1 against the Phase 3
# live direct-DB feeder on jw-srv-dev (192.168.101.200):
#   - muon_mbusd (3 shared bus multiplexers)
#   - muon_stationd --mode gen1 --read-only (:5570 RPC, :5571 StateBus)
#   - muon_online_pipe (oneTBB + Muon::Qc + Boost.Histogram)
#   - muon_telem_tap (SQLite WAL telemetry spool)
#   - muon_gatewayd (:18080 HTTP/REST/WS/SSE/OpenMetrics)

ROOT="${MUON_V3_REPLAY_ROOT:-/tmp/muon-v3-replay}"
SRV_IP="${MUON_REPLAY_FEEDER_IP:-192.168.101.200}"
GATEWAY_PORT="${MUON_GATEWAY_PORT:-18080}"
DURATION_S="${MUON_STACK_DURATION_S:-0}"

export LD_LIBRARY_PATH="${ROOT}/sysroot/usr/lib:${LD_LIBRARY_PATH:-}"
export PATH="${ROOT}/sysroot/usr/bin:${PATH}"

BIN="${ROOT}/sysroot/usr/bin"
SHARE="${ROOT}/sysroot/usr/share"
CONF="${ROOT}/conf"
IPC="${ROOT}/ipc"
DB="${ROOT}/db"
OUT="${ROOT}/out"
LOGS="${ROOT}/logs"

mkdir -p "${IPC}" "${DB}/conditions" "${DB}/regime" "${OUT}" "${LOGS}"

COND_SEED="${MUON_CONDITIONS_SEED_DIR:-${CONF}/conditions_seed}"
if [[ -f "${COND_SEED}/conditions.db" ]] && [[ ! -s "${DB}/conditions/conditions.db" ]]; then
  cp "${COND_SEED}/conditions.db" "${DB}/conditions/conditions.db"
elif [[ ! -s "${DB}/conditions/conditions.db" ]] && [[ -d "${SHARE}/muon_core/conditions/shentie" ]]; then
  "${BIN}/muon-pipe" conditions init \
    --conditions-package "${SHARE}/muon_core/conditions/shentie" \
    --station-id shentie-device-3 \
    --db "${DB}/conditions/conditions.db"
fi

DEV_MAP="${CONF}/device_map.toml"
TOPO="${CONF}/station_topology.toml"

PIDS=()
cleanup() {
  for p in "${PIDS[@]}"; do
    kill -TERM "${p}" 2>/dev/null || true
  done
  wait 2>/dev/null || true
}
trap cleanup EXIT INT TERM

for bus in bus_pwr_rtu bus_box_tcp bus_ext_tcp; do
  "${BIN}/muon_mbusd" --config "${DEV_MAP}" --bus "${bus}" \
    > "${LOGS}/mbusd_${bus}.log" 2>&1 &
  PIDS+=($!)
done
sleep 0.5

CONTRACTS_DIR="${SHARE}/muon_core/contracts"
if [[ ! -d "${CONTRACTS_DIR}" ]]; then
  CONTRACTS_DIR="${ROOT}/core_contracts"
fi

WEB_ROOT="${SHARE}/muon_gateway/web"
if [[ ! -d "${WEB_ROOT}" ]]; then
  WEB_ROOT="${ROOT}/gateway_web"
fi

"${BIN}/muon_stationd" \
  --mode gen1 \
  --read-only \
  --device-map "${DEV_MAP}" \
  --topology "${TOPO}" \
  --ipc-dir "${IPC}" \
  --rpc-endpoint tcp://0.0.0.0:5570 \
  --state-endpoint tcp://0.0.0.0:5571 \
  --daq-rpc "tcp://${SRV_IP}:5562" \
  --daq-state "tcp://${SRV_IP}:5561" \
  --pipe-rpc "ipc://${IPC}/pipe_rpc.ipc" \
  --pipe-state "ipc://${IPC}/pipe_state.ipc" \
  --db-dir "${DB}" \
  --work-dir "${ROOT}/work" \
  --daq-output-dir "${OUT}/daq" \
  --channel-map "${ROOT}/shentie_config" \
  --contracts-dir "${CONTRACTS_DIR}" \
  --domain-tick-ms 500 \
  > "${LOGS}/muon_stationd.log" 2>&1 &
PIDS+=($!)
sleep 0.8

"${BIN}/muon_online_pipe" \
  --config "${SHARE}/muon_core/topologies/T1_standard_muon.toml" \
  --detector shentie \
  --site-config "${ROOT}/shentie_config" \
  --conditions-db "${DB}/conditions" \
  --qc-profile "${SHARE}/muon_core/qc/tunnel_quiet.toml" \
  --metrics physics_hist \
  --workers 2 \
  --slab-endpoint "tcp://${SRV_IP}:5560" \
  --pattern pubsub \
  --rpc-endpoint "ipc://${IPC}/pipe_rpc.ipc" \
  --state-pub "ipc://${IPC}/pipe_state.ipc" \
  --daq-state "tcp://${SRV_IP}:5561" \
  --telemetry-period-ms 500 \
  --tracks-out "${OUT}/tracks.mcap" \
  > "${LOGS}/muon_online_pipe.log" 2>&1 &
PIDS+=($!)
sleep 0.5

"${BIN}/muon_telem_tap" \
  --station-id shentie-device-3 \
  --state "tcp://127.0.0.1:5571" \
  --state "ipc://${IPC}/pipe_state.ipc" \
  --state "tcp://${SRV_IP}:5561" \
  --sqlite-spool "${DB}/telem_tap.db" \
  --spool-path "${OUT}/telem_tap.jsonl" \
  --format jsonl \
  --poll-ms 500 \
  > "${LOGS}/muon_telem_tap.log" 2>&1 &
PIDS+=($!)

GW_ARGS=(
  --config "${CONF}/gateway.toml"
  --host 0.0.0.0
  --port "${GATEWAY_PORT}"
  --descriptor-file "${SHARE}/muon_contracts/contracts.pb.bin"
  --web-root "${WEB_ROOT}"
  --rpc "sync2=ipc://${IPC}/station_sync2_rpc.ipc"
)
if [[ "${ROOT}" != "/tmp/muon-v3-replay" || "${SRV_IP}" != "192.168.101.200" ]]; then
  GW_ARGS+=(
    --rpc "pipeline=ipc://${IPC}/pipe_rpc.ipc"
    --rpc "daq=tcp://${SRV_IP}:5562"
    --rpc "replay=tcp://${SRV_IP}:5562"
    --rpc "scenario_replay=tcp://${SRV_IP}:5563"
    --state "tcp://127.0.0.1:5571"
    --state "ipc://${IPC}/pipe_state.ipc"
    --state "tcp://${SRV_IP}:5561"
  )
fi

"${BIN}/muon_gatewayd" "${GW_ARGS[@]}" \
  > "${LOGS}/muon_gatewayd.log" 2>&1 &
PIDS+=($!)

echo "OK3568_STACK_RUNNING gateway=http://0.0.0.0:${GATEWAY_PORT} srv_ip=${SRV_IP}"
if [[ "${DURATION_S}" -gt 0 ]]; then
  sleep "${DURATION_S}"
else
  wait
fi
