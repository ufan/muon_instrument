#!/usr/bin/env bash
set -euo pipefail

# Packages x86_64 muon_replay + muon_plant_replayd + shared libs + db_stream_prefetcher.py
# from home-pc build trees onto jw-srv-dev:/home/yong/muon-replay-feeder/ (zero system apt edits).

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WS_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
TARGET_HOST="${1:-jw-srv-dev}"
REMOTE_DIR="${2:-/home/yong/muon-replay-feeder}"

REPLAY_BIN="${WS_ROOT}/daq/build/dev/muon_replay"
PLANT_BIN="${WS_ROOT}/instrument/build/dev/muon_plant_replayd"

if [[ ! -x "${REPLAY_BIN}" ]]; then
  echo "error: missing ${REPLAY_BIN} (build daq preset dev first)" >&2
  exit 2
fi
if [[ ! -x "${PLANT_BIN}" ]]; then
  echo "error: missing ${PLANT_BIN} (build instrument preset dev first)" >&2
  exit 2
fi

STAGE="$(mktemp -d)"
trap 'rm -rf "${STAGE}"' EXIT
mkdir -p "${STAGE}/bin" "${STAGE}/lib"

cp -L "${REPLAY_BIN}" "${STAGE}/bin/muon_replay"
cp -L "${PLANT_BIN}" "${STAGE}/bin/muon_plant_replayd"
cp "${SCRIPT_DIR}/db_stream_prefetcher.py" "${STAGE}/db_stream_prefetcher.py"
cp "${SCRIPT_DIR}/run_feeder_srv.sh" "${STAGE}/run_feeder_srv.sh"
chmod +x "${STAGE}/bin/muon_replay" "${STAGE}/bin/muon_plant_replayd" \
         "${STAGE}/db_stream_prefetcher.py" "${STAGE}/run_feeder_srv.sh"

# Copy workspace/protobuf/zmq/modbus shared libraries needed on jw-srv-dev
for bin in "${REPLAY_BIN}" "${PLANT_BIN}"; do
  ldd "${bin}" | awk '/=> \// {print $3}' | while IFS= read -r lib; do
    base="$(basename "${lib}")"
    case "${base}" in
      libc.so.*|libm.so.*|libpthread.so.*|libdl.so.*|librt.so.*|libresolv.so.*|ld-linux-*|libgcc_s.so.*|libstdc++.so.*)
        # Keep target host base libc/libstdc++ (jw-srv-dev is Ubuntu 24.04 >= home-pc 22.04)
        continue
        ;;
      *)
        [[ -e "${STAGE}/lib/${base}" ]] || cp -L "${lib}" "${STAGE}/lib/${base}" || true
        ;;
    esac
  done
done

echo ">>> Staging feeder bundle to ${TARGET_HOST}:${REMOTE_DIR}"
ssh "${TARGET_HOST}" "mkdir -p '${REMOTE_DIR}/bin' '${REMOTE_DIR}/lib' '${REMOTE_DIR}/logs'"
rsync -az --delete "${STAGE}/bin/" "${TARGET_HOST}:${REMOTE_DIR}/bin/"
rsync -az --delete "${STAGE}/lib/" "${TARGET_HOST}:${REMOTE_DIR}/lib/"
rsync -az "${STAGE}/db_stream_prefetcher.py" "${STAGE}/run_feeder_srv.sh" "${TARGET_HOST}:${REMOTE_DIR}/"

ssh "${TARGET_HOST}" "bash -s" <<EOF
set -euo pipefail
VENV='${REMOTE_DIR}/.venv'
if [[ ! -x "\${VENV}/bin/python" ]]; then
  python3 -m venv "\${VENV}"
fi
if ! "\${VENV}/bin/python" -c "import pymysql, pymongo" 2>/dev/null; then
  "\${VENV}/bin/pip" install --quiet --upgrade pip
  "\${VENV}/bin/pip" install --quiet pymysql pymongo
fi
if LD_LIBRARY_PATH='${REMOTE_DIR}/lib' ldd '${REMOTE_DIR}/bin/muon_replay' '${REMOTE_DIR}/bin/muon_plant_replayd' | grep -q 'not found'; then
  echo "ERROR: missing shared library in feeder bundle" >&2
  LD_LIBRARY_PATH='${REMOTE_DIR}/lib' ldd '${REMOTE_DIR}/bin/muon_replay' '${REMOTE_DIR}/bin/muon_plant_replayd' | grep 'not found' >&2
  exit 1
fi
echo "Feeder deployed cleanly to ${TARGET_HOST}:${REMOTE_DIR}"
EOF
