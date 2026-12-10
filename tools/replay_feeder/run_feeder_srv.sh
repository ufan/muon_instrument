#!/usr/bin/env bash
set -euo pipefail

# Runs the Phase 3 direct-DB live replay feeder on jw-srv-dev:
#   1. muon_replay         (tcp://0.0.0.0:5560 slab, :5561 state, :5562 RPC)
#   2. muon_plant_replayd  (:15505/:15330/:15501/:15331/:15503 Modbus-TCP, :5563 RPC)
#   3. db_stream_prefetcher.py (.venv, read-only MySQL+MongoDB chunked read-ahead)

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
export LD_LIBRARY_PATH="${DIR}/lib:${LD_LIBRARY_PATH:-}"

DEVICE_ID=3
RUN_ID=3
SESSION="auto"
ARCHIVE_ROOT="/data/muon/shentie"
ENV_FILE="${HOME}/.muon/bench/credentials.env"
SPEEDUP=10
CLOCK="rebased"
BOARD_IP="192.168.101.251"
REGIME_PORT=5570
DAT_PATH=""
WAIT_SUBS=1
START_TIME=""
END_TIME=""
DURATION_S=0
LOOP_MODE=0
EXIT_ON_EOF=0
SUMMARY_FILE=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --device-id) DEVICE_ID="$2"; shift 2 ;;
    --run-id) RUN_ID="$2"; shift 2 ;;
    --session) SESSION="$2"; shift 2 ;;
    --archive-root) ARCHIVE_ROOT="$2"; shift 2 ;;
    --env-file) ENV_FILE="$2"; shift 2 ;;
    --speedup) SPEEDUP="$2"; shift 2 ;;
    --clock) CLOCK="$2"; shift 2 ;;
    --board-ip) BOARD_IP="$2"; shift 2 ;;
    --regime-port) REGIME_PORT="$2"; shift 2 ;;
    --dat-path) DAT_PATH="$2"; shift 2 ;;
    --wait-subscribers) WAIT_SUBS="$2"; shift 2 ;;
    --start) START_TIME="$2"; shift 2 ;;
    --end) END_TIME="$2"; shift 2 ;;
    --duration) DURATION_S="$2"; shift 2 ;;
    --loop) LOOP_MODE=1; shift ;;
    --no-loop) LOOP_MODE=0; shift ;;
    --exit-on-eof) EXIT_ON_EOF=1; shift ;;
    --summary-file) SUMMARY_FILE="$2"; shift 2 ;;
    *) echo "Unknown arg: $1" >&2; exit 2 ;;
  esac
done

if [[ ! -f "${ENV_FILE}" ]]; then
  echo "error: missing ${ENV_FILE} (copy credentials.env with chmod 600 first)" >&2
  exit 1
fi
PERM="$(stat -c '%a' "${ENV_FILE}")"
if [[ "${PERM}" != "600" && "${PERM}" != "400" ]]; then
  echo "error: ${ENV_FILE} must be chmod 600 (got ${PERM})" >&2
  exit 1
fi

if [[ -z "${DAT_PATH}" ]]; then
  RUN_DIR="${ARCHIVE_ROOT}/device_${DEVICE_ID}/run/${RUN_ID}"
  if [[ "${SESSION}" == "auto" ]]; then
    # Pick the session directory with the largest total .dat capture bytes so
    # muon_replay naturally sorts and streams all run-0.dat..run-N.dat chronologically.
    DAT_PATH="$(python3 - "${RUN_DIR}" <<'PY'
import pathlib, re, sys
run_dir = pathlib.Path(sys.argv[1])
best_dir = ""
best_sz = -1
for child in sorted(run_dir.iterdir()):
    if child.is_dir() and re.match(r"^\d{8}_\d{4}$", child.name):
        sz = sum(f.stat().st_size for f in child.glob("run-*.dat") if f.is_file())
        if sz > best_sz:
            best_sz = sz
            best_dir = str(child)
print(best_dir)
PY
)"
  elif [[ "${SESSION}" == "all" ]]; then
    DAT_PATH="${RUN_DIR}"
  else
    DAT_PATH="${RUN_DIR}/${SESSION}"
  fi
fi

if [[ -z "${DAT_PATH}" || ! -e "${DAT_PATH}" ]]; then
  echo "error: resolved DAQ capture path does not exist: '${DAT_PATH}'" >&2
  exit 1
fi

mkdir -p "${DIR}/logs"
SOCK="/tmp/muon_plant_stream_${USER}.sock"
READY_FILE="/tmp/muon_plant_replayd_ready_${USER}.json"
if [[ -z "${SUMMARY_FILE}" ]]; then
  SUMMARY_FILE="${DIR}/logs/plant_replayd_summary.json"
fi
rm -f "${SOCK}" "${READY_FILE}" "${SUMMARY_FILE}"

PIDS=()
cleanup() {
  for p in "${PIDS[@]}"; do
    kill -TERM "${p}" 2>/dev/null || true
  done
  wait 2>/dev/null || true
  rm -f "${SOCK}" "${READY_FILE}"
  if [[ -f "${SUMMARY_FILE}" ]]; then
    echo ">>> Drain/completeness summary (${SUMMARY_FILE}):"
    cat "${SUMMARY_FILE}"
  fi
}
trap cleanup EXIT INT TERM

DAQ_CLOCK="${CLOCK}"
if [[ "${CLOCK}" == "rebased" ]]; then
  DAQ_CLOCK="host"
fi

REPLAY_ARGS=(
  --input "${DAT_PATH}"
  --slab-endpoint tcp://0.0.0.0:5560
  --state-endpoint tcp://0.0.0.0:5561
  --rpc-endpoint tcp://0.0.0.0:5562
  --pattern pubsub
  --pacing scaled
  --speedup "${SPEEDUP}"
  --clock "${DAQ_CLOCK}"
  --wait-subscribers "${WAIT_SUBS}"
)
if [[ "${LOOP_MODE}" -eq 1 ]]; then
  REPLAY_ARGS+=(--loop)
fi

echo ">>> Starting muon_replay on :5560/:5561/:5562 (input=${DAT_PATH}, clock=${DAQ_CLOCK}, loop=${LOOP_MODE})"
"${DIR}/bin/muon_replay" "${REPLAY_ARGS[@]}" \
  > "${DIR}/logs/muon_replay.log" 2>&1 &
PIDS+=($!)

PLANT_ARGS=(
  --listen-host 0.0.0.0
  --port-pwr 15505
  --port-box 15330
  --port-mfc 15501
  --port-ext 15331
  --port-usrio 15503
  --rpc-endpoint tcp://0.0.0.0:5563
  --daq-replay-rpc tcp://127.0.0.1:5562
  --regime-rpc "tcp://${BOARD_IP}:${REGIME_PORT}"
  --stream-socket "${SOCK}"
  --clock "${CLOCK}"
  --speedup "${SPEEDUP}"
  --ready-file "${READY_FILE}"
  --summary-file "${SUMMARY_FILE}"
)
if [[ "${LOOP_MODE}" -eq 1 ]]; then
  PLANT_ARGS+=(--loop)
fi
if [[ "${EXIT_ON_EOF}" -eq 1 ]]; then
  PLANT_ARGS+=(--exit-on-eof)
fi

echo ">>> Starting muon_plant_replayd on :15501..15505 + :5563"
"${DIR}/bin/muon_plant_replayd" "${PLANT_ARGS[@]}" \
  > "${DIR}/logs/muon_plant_replayd.log" 2>&1 &
PIDS+=($!)

for _ in $(seq 1 50); do
  [[ -S "${SOCK}" && -f "${READY_FILE}" ]] && break
  sleep 0.1
done

PREFETCH_ARGS=(
  --socket "${SOCK}"
  --env-file "${ENV_FILE}"
  --archive-root "${ARCHIVE_ROOT}"
  --device-id "${DEVICE_ID}"
  --run-id "${RUN_ID}"
  --session "${SESSION}"
)
[[ -n "${START_TIME}" ]] && PREFETCH_ARGS+=(--start "${START_TIME}")
[[ -n "${END_TIME}" ]] && PREFETCH_ARGS+=(--end "${END_TIME}")

echo ">>> Starting direct read-only DB prefetcher (.venv)"
"${DIR}/.venv/bin/python" "${DIR}/db_stream_prefetcher.py" "${PREFETCH_ARGS[@]}" \
  > "${DIR}/logs/db_prefetcher.log" 2>&1 &
PIDS+=($!)

echo "FEEDER_RUNNING device=${DEVICE_ID} run=${RUN_ID} session=${SESSION} dat=${DAT_PATH}"
if [[ "${DURATION_S}" -gt 0 ]]; then
  sleep "${DURATION_S}"
else
  wait
fi
