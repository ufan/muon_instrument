#!/usr/bin/env python3
"""Read-only MySQL + MongoDB sliding chunk prefetcher for muon_plant_replayd.

Aligns the time window of /data/muon/shentie/device_<N>/run/<R>/<YYYYMMDD_HHMM>/*.dat
with:
  - MySQL sensor telemetry (Beijing time UTC+8 -> UTC ns)
  - MySQL/MongoDB TBM detector_api & analysis_tmp.shield_ring (UTC -> UTC ns)
and streams chronological JSONL chunks in 30-minute read-ahead windows over a
local AF_UNIX socket to muon_plant_replayd.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import select
import socket
import stat
import sys
import time
from pathlib import Path
from typing import Any

import pymongo
import pymysql

BJT_OFFSET = dt.timedelta(hours=8)
EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
CHUNK_SECONDS = 1800
MAX_AHEAD_SECONDS = 3600


def load_strict_env(env_path: Path) -> dict[str, str]:
    p = env_path.expanduser().resolve()
    if not p.is_file():
        raise FileNotFoundError(f"Credentials file not found: {p}")
    mode = stat.S_IMODE(p.stat().st_mode)
    if mode & 0o077:
        raise PermissionError(f"{p} must have 0600 permissions (got {oct(mode)})")
    out: dict[str, str] = {}
    for raw in p.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        k, v = line.split("=", 1)
        out[k.strip()] = v.strip().strip("'\"")
    return out


def parse_dt_to_utc_ns(val: Any, assume_bjt: bool) -> int | None:
    if val is None:
        return None
    if isinstance(val, (int, float)):
        v = float(val)
        if v <= 0:
            return None
        if v < 1e11:
            return int(round(v * 1e9))
        if v < 1e14:
            return int(round(v * 1e6))
        if v < 1e17:
            return int(round(v * 1e3))
        return int(round(v))
    if isinstance(val, dt.datetime):
        d = val
        if d.tzinfo is None:
            if assume_bjt:
                d = (d - BJT_OFFSET).replace(tzinfo=dt.timezone.utc)
            else:
                d = d.replace(tzinfo=dt.timezone.utc)
        else:
            d = d.astimezone(dt.timezone.utc)
        delta = d - EPOCH
        return int(delta.total_seconds() * 1_000_000_000)
    if isinstance(val, str):
        s = val.strip()
        if not s:
            return None
        try:
            iso = s[:-1] + "+00:00" if s.endswith("Z") else s
            d = dt.datetime.fromisoformat(iso.replace("/", "-"))
            return parse_dt_to_utc_ns(d, assume_bjt=assume_bjt and d.tzinfo is None)
        except ValueError:
            return None
    return None


def natural_path_key(path: Path) -> tuple[Any, ...]:
    """Natural numeric + lexicographic sort key (run-2.dat < run-10.dat)."""
    parts = re.split(r"(\d+)", str(path))
    return tuple((0, int(tok)) if tok.isdigit() else (1, tok) for tok in parts)


def discover_archive_window(
    archive_root: Path, device_id: int, run_id: str, session: str | None
) -> tuple[int, int, Path]:
    run_dir = archive_root / f"device_{device_id}" / "run" / str(run_id)
    if not run_dir.is_dir():
        raise FileNotFoundError(f"Archive run dir not found: {run_dir}")

    pat = re.compile(r"^(\d{8})_(\d{4})$")
    sessions: list[tuple[int, Path]] = []
    for child in sorted(run_dir.iterdir(), key=natural_path_key):
        if not child.is_dir():
            continue
        m = pat.match(child.name)
        if not m:
            continue
        d = dt.datetime.strptime(child.name, "%Y%m%d_%H%M")
        utc_d = (d - BJT_OFFSET).replace(tzinfo=dt.timezone.utc)
        sessions.append((int((utc_d - EPOCH).total_seconds() * 1_000_000_000), child))

    if not sessions:
        raise FileNotFoundError(f"No YYYYMMDD_HHMM session dirs found under {run_dir}")
    sessions.sort(key=lambda x: x[0])

    if session and session != "auto" and session != "all":
        matches = [(ts, p) for ts, p in sessions if p.name == session]
        if not matches:
            raise FileNotFoundError(f"Session '{session}' not found under {run_dir}")
        idx = next(i for i, (_, p) in enumerate(sessions) if p.name == session)
        start_ns, target_dir = sessions[idx]
        dats = sorted(target_dir.glob("run-*.dat"), key=natural_path_key)
        max_mtime_ns = max(
            (int(d.stat().st_mtime * 1_000_000_000) for d in dats),
            default=start_ns + CHUNK_SECONDS * 1_000_000_000,
        )
        end_ns = max_mtime_ns + 60_000_000_000
        if idx + 1 < len(sessions):
            end_ns = min(end_ns, sessions[idx + 1][0])
        if end_ns <= start_ns:
            end_ns = start_ns + CHUNK_SECONDS * 1_000_000_000
        return start_ns, end_ns, target_dir

    if session == "all":
        start_ns = sessions[0][0]
        last_dir = sessions[-1][1]
        dats = sorted(last_dir.glob("run-*.dat"), key=natural_path_key)
        end_ns = max(
            (int(d.stat().st_mtime * 1_000_000_000) for d in dats),
            default=sessions[-1][0] + CHUNK_SECONDS * 1_000_000_000,
        )
        return start_ns, max(end_ns, start_ns + 60_000_000_000), run_dir

    # Default "auto": prefer session with largest total .dat capture bytes
    best_idx = 0
    best_size = -1
    for i, (_, p) in enumerate(sessions):
        sz = sum(d.stat().st_size for d in p.glob("run-*.dat") if d.is_file())
        if sz > best_size:
            best_size = sz
            best_idx = i
    start_ns, target_dir = sessions[best_idx]
    dats = sorted(target_dir.glob("run-*.dat"), key=natural_path_key)
    end_ns = max(
        (int(d.stat().st_mtime * 1_000_000_000) for d in dats),
        default=start_ns + CHUNK_SECONDS * 1_000_000_000,
    )
    if best_idx + 1 < len(sessions):
        end_ns = min(end_ns, sessions[best_idx + 1][0])
    if end_ns <= start_ns:
        end_ns = start_ns + CHUNK_SECONDS * 1_000_000_000
    return start_ns, end_ns, target_dir


def _float_or(row: dict[str, Any], *keys: str, default: float = 0.0) -> float:
    for k in keys:
        if k in row and row[k] is not None:
            try:
                return float(row[k])
            except (TypeError, ValueError):
                continue
    return default


def _bool_or(row: dict[str, Any], *keys: str, default: bool = False) -> bool:
    for k in keys:
        if k in row and row[k] is not None:
            v = row[k]
            if isinstance(v, bool):
                return v
            if isinstance(v, (int, float)):
                return abs(float(v)) > 0.5
            s = str(v).strip().lower()
            if s in ("1", "true", "on", "open"):
                return True
            if s in ("0", "false", "off", "closed"):
                return False
    return default


def mysql_row_to_sensor_msg(
    row: dict[str, Any], time_col: str, velocity_scale: float
) -> dict[str, Any] | None:
    ts_ns = parse_dt_to_utc_ns(row.get(time_col), assume_bjt=True)
    if ts_ns is None:
        return None
    flow_in = _float_or(row, "flow", "flow_in", "flow_in_sccm")
    flow_set = _float_or(row, "flow_set", "flow_set_sccm", default=flow_in)
    flow_out = _float_or(row, "flow_2", "flow_out", "flow_out_sccm")
    ext_t = _float_or(row, "tempture", "out_tempture", "out_temp", default=25.0)
    box_t = _float_or(row, "box_tempture", "in_tempture", "box_temp", default=25.0)
    return {
        "type": "sensor",
        "event_time_utc_ns": ts_ns,
        "has_lv": _bool_or(row, "has_lv", default=True),
        "hv_v": [
            _float_or(row, "hv_1_v_measure", "hv_1_voltage", "hv__1_voltage"),
            _float_or(row, "hv_2_v_measure", "hv_2_voltage", "hv__2_voltage"),
            _float_or(row, "hv_3_v_measure", "hv_3_voltage", "hv__3_voltage"),
            _float_or(row, "hv_4_v_measure", "hv_4_voltage", "hv__4_voltage"),
        ],
        "hv_i_na": [
            _float_or(row, "hv_1_i_measure", "hv_1_current", "hv__1_current"),
            _float_or(row, "hv_2_i_measure", "hv_2_current", "hv__2_current"),
            _float_or(row, "hv_3_i_measure", "hv_3_current", "hv__3_current"),
            _float_or(row, "hv_4_i_measure", "hv_4_current", "hv__4_current"),
        ],
        "flow_in_sccm": flow_in,
        "flow_set_sccm": flow_set,
        "flow_out_sccm": flow_out,
        "flow_sum_sccm": _float_or(row, "flow_sum", "flow_sum_sccm"),
        "box_pressure_kpa": _float_or(row, "pressure", "flow_pressure", "box_pressure_kpa"),
        "mfc_open": _bool_or(row, "flow_switch", "mfc_open", default=(flow_in > 0.1 or flow_set > 0.1)),
        "outlet_valve_open": _bool_or(
            row, "flow_valve", "outlet_valve_open", default=(flow_in > 0.1 or flow_out > 0.1)
        ),
        "env_internal_temp_c": box_t,
        "env_internal_rh": _float_or(row, "box_humidity", "in_humidity", default=45.0),
        "env_external_temp_c": ext_t,
        "env_external_rh": _float_or(row, "humidity", "out_humidity", default=60.0),
        "pose_roll_deg": _float_or(row, "angle_x", "pose_roll_deg"),
        "pose_pitch_deg": _float_or(row, "angle_y", "pose_pitch_deg"),
        "pose_yaw_deg": _float_or(row, "angle_z", "pose_yaw_deg"),
        "pose_temp_c": _float_or(row, "angle_temp", default=box_t),
        "vib_internal": {
            "accel_g": [
                _float_or(row, "box_vibrate_ax"),
                _float_or(row, "box_vibrate_ay"),
                _float_or(row, "box_vibrate_az", default=1.0),
            ],
            "vel_mm_s": [
                _float_or(row, "box_vibrate_vx") * velocity_scale,
                _float_or(row, "box_vibrate_vy") * velocity_scale,
                _float_or(row, "box_vibrate_vz") * velocity_scale,
            ],
            "disp_um": [
                _float_or(row, "box_vibrate_dx"),
                _float_or(row, "box_vibrate_dy"),
                _float_or(row, "box_vibrate_dz"),
            ],
            "dom_freq_hz": [
                _float_or(row, "box_vibrate_hzx", "box_vibrate_fx"),
                _float_or(row, "box_vibrate_hzy", "box_vibrate_fy"),
                _float_or(row, "box_vibrate_hzz", "box_vibrate_fz"),
            ],
            "temp_c": _float_or(row, "box_vibrate_temp", default=box_t),
        },
        "vib_external": {
            "accel_g": [
                _float_or(row, "vibrate_ax"),
                _float_or(row, "vibrate_ay"),
                _float_or(row, "vibrate_az", default=1.0),
            ],
            "vel_mm_s": [
                _float_or(row, "vibrate_vx") * velocity_scale,
                _float_or(row, "vibrate_vy") * velocity_scale,
                _float_or(row, "vibrate_vz") * velocity_scale,
            ],
            "disp_um": [
                _float_or(row, "vibrate_dx"),
                _float_or(row, "vibrate_dy"),
                _float_or(row, "vibrate_dz"),
            ],
            "dom_freq_hz": [
                _float_or(row, "vibrate_hzx", "vibrate_fx"),
                _float_or(row, "vibrate_hzy", "vibrate_fy"),
                _float_or(row, "vibrate_hzz", "vibrate_fz"),
            ],
            "temp_c": _float_or(row, "vibrate_temp", default=ext_t),
        },
    }


def _col_is_datetime_type(data_type: str) -> bool:
    dt_low = data_type.lower()
    return any(k in dt_low for k in ("date", "time", "char", "text"))


def discover_mysql_tables(
    conn: pymysql.connections.Connection,
    device_id: int,
    win_start_ns: int = 0,
    win_end_ns: int = 0,
) -> tuple[list[tuple[str, str, bool, bool]], str | None, str, bool, bool]:
    """Return (sensor_tables[(tbl, tcol, has_did, is_dt)], api_table, api_tcol, api_has_did, api_is_dt)."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = DATABASE()
            """
        )
        cols_by_table: dict[str, dict[str, str]] = {}
        for r in cur.fetchall():
            tbl = str(r.get("TABLE_NAME") or r.get("table_name") or "")
            col = str(r.get("COLUMN_NAME") or r.get("column_name") or "").lower()
            dtype = str(r.get("DATA_TYPE") or r.get("data_type") or "").lower()
            if tbl and col:
                cols_by_table.setdefault(tbl, {})[col] = dtype

    dev_pat = re.compile(rf"^device_{device_id}(?:_|$)")
    other_dev_pat = re.compile(r"^device_\d+(?:_|$)")
    sensor_candidates: list[tuple[str, str, bool, bool]] = []
    candidates = sorted(
        cols_by_table.keys(),
        key=lambda t: (
            0 if dev_pat.match(t) else 1,
            1 if ("detector_api" in t or "rate_cache" in t) else 0,
            t,
        ),
    )
    for tbl in candidates:
        if "detector_api" in tbl or "rate_cache" in tbl:
            continue
        if other_dev_pat.match(tbl) and not dev_pat.match(tbl):
            continue
        cols = cols_by_table[tbl]
        has_sensor_cols = any(
            c in cols for c in ("box_tempture", "hv_1_voltage", "hv_1_v_measure", "vibrate_vx")
        )
        tcol = next((c for c in ("timestamp", "time", "created_at") if c in cols), None)
        if has_sensor_cols and tcol:
            # Per-device tables (e.g. device_3_26_03_03) sometimes carry legacy device_id values;
            # only filter WHERE device_id = %s on shared multi-device tables.
            has_did = (not dev_pat.match(tbl)) and ("device_id" in cols)
            is_dt = _col_is_datetime_type(cols[tcol])
            sensor_candidates.append((tbl, tcol, has_did, is_dt))

    # When multiple per-device tables exist across months (device_1..device_5), keep tables
    # whose timestamp span overlaps [win_start_ns, win_end_ns).
    selected_sensors: list[tuple[str, str, bool, bool]] = []
    if len(sensor_candidates) > 1 and win_start_ns > 0 and win_end_ns > win_start_ns:
        with conn.cursor() as cur:
            for entry in sensor_candidates:
                tbl, tcol, has_did, is_dt = entry
                try:
                    q = f"SELECT MIN(`{tcol}`) AS mn, MAX(`{tcol}`) AS mx FROM `{tbl}`"
                    params: list[Any] = []
                    if has_did:
                        q += " WHERE `device_id` = %s"
                        params.append(device_id)
                    cur.execute(q, params)
                    row = cur.fetchone() or {}
                    mn_ns = parse_dt_to_utc_ns(row.get("mn"), assume_bjt=is_dt)
                    mx_ns = parse_dt_to_utc_ns(row.get("mx"), assume_bjt=is_dt)
                    if mn_ns is not None and mx_ns is not None:
                        if mx_ns >= win_start_ns and mn_ns <= win_end_ns:
                            selected_sensors.append(entry)
                except Exception:
                    continue
    if not selected_sensors and sensor_candidates:
        selected_sensors = [sensor_candidates[0]]

    api_table = None
    api_time_col = "timestamp"
    api_has_did = False
    api_is_dt = False
    for tbl in (f"device_{device_id}_detector_api", "detector_api"):
        if tbl in cols_by_table:
            cols = cols_by_table[tbl]
            if "shield_raw" in cols or "state" in cols:
                api_table = tbl
                api_time_col = next((c for c in ("timestamp", "time", "created_at") if c in cols), "timestamp")
                api_has_did = (not dev_pat.match(tbl)) and ("device_id" in cols)
                api_is_dt = _col_is_datetime_type(cols.get(api_time_col, "bigint"))
                break

    return selected_sensors, api_table, api_time_col, api_has_did, api_is_dt


def connect_mysql(env: dict[str, str], db_override: str | None) -> pymysql.connections.Connection:
    host = env.get("MUON_BENCH_MYSQL_HOST") or env.get("MYSQL_HOST") or "127.0.0.1"
    port = int(env.get("MUON_BENCH_MYSQL_PORT") or env.get("MYSQL_PORT") or "3306")
    user = env.get("MUON_BENCH_MYSQL_USER") or env.get("MYSQL_USER") or ""
    password = env.get("MUON_BENCH_MYSQL_PASSWORD") or env.get("MYSQL_PASSWORD") or ""
    database = db_override or env.get("MUON_BENCH_MYSQL_DATABASE") or env.get("MYSQL_DATABASE") or "shentie"
    conn = pymysql.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        database=database,
        cursorclass=pymysql.cursors.DictCursor,
        autocommit=True,
        connect_timeout=5,
        read_timeout=15,
    )
    with conn.cursor() as cur:
        cur.execute("SET SESSION TRANSACTION READ ONLY")
    return conn


def connect_mongo(env: dict[str, str]) -> pymongo.MongoClient | None:
    uri = env.get("MUON_BENCH_MONGO_URI")
    if not uri:
        host = env.get("MUON_BENCH_MONGO_HOST")
        if not host:
            return None
        port = env.get("MUON_BENCH_MONGO_PORT") or "27017"
        user = env.get("MUON_BENCH_MONGO_USER") or ""
        pw = env.get("MUON_BENCH_MONGO_PASSWORD") or ""
        auth_src = env.get("MUON_BENCH_MONGO_AUTH_SOURCE") or "admin"
        if user and pw:
            uri = f"mongodb://{user}:{pw}@{host}:{port}/?authSource={auth_src}"
        else:
            uri = f"mongodb://{host}:{port}/"
    return pymongo.MongoClient(
        uri,
        readPreference="secondaryPreferred",
        serverSelectionTimeoutMS=5000,
        connectTimeoutMS=5000,
    )


def fetch_chunk(
    mysql_conn: pymysql.connections.Connection | None,
    mongo_client: pymongo.MongoClient | None,
    sensor_meta: tuple[list[tuple[str, str, bool, bool]], str | None, str, bool, bool],
    device_id: int,
    chunk_start_ns: int,
    chunk_end_ns: int,
    velocity_scale: float,
) -> list[tuple[int, dict[str, Any]]]:
    records: list[tuple[int, dict[str, Any]]] = []
    start_utc = EPOCH + dt.timedelta(seconds=chunk_start_ns / 1e9)
    end_utc = EPOCH + dt.timedelta(seconds=chunk_end_ns / 1e9)
    start_bjt_str = (start_utc + BJT_OFFSET).strftime("%Y-%m-%d %H:%M:%S")
    end_bjt_str = (end_utc + BJT_OFFSET).strftime("%Y-%m-%d %H:%M:%S")
    start_sec = chunk_start_ns // 1_000_000_000
    end_sec = chunk_end_ns // 1_000_000_000

    sensor_tables, api_table, api_tcol, api_has_did, api_is_dt = sensor_meta

    if mysql_conn is not None and sensor_tables:
        for sensor_table, sensor_tcol, sensor_has_did, sensor_is_dt in sensor_tables:
            sql = f"SELECT * FROM `{sensor_table}` WHERE `{sensor_tcol}` >= %s AND `{sensor_tcol}` < %s"
            params: list[Any] = [start_bjt_str, end_bjt_str] if sensor_is_dt else [start_sec, end_sec]
            if sensor_has_did:
                sql += " AND `device_id` = %s"
                params.append(device_id)
            sql += f" ORDER BY `{sensor_tcol}` ASC"
            with mysql_conn.cursor() as cur:
                cur.execute(sql, params)
                for row in cur.fetchall():
                    msg = mysql_row_to_sensor_msg(row, sensor_tcol, velocity_scale)
                    if msg is not None:
                        records.append((int(msg["event_time_utc_ns"]), msg))

    if mysql_conn is not None and api_table:
        sql = f"SELECT * FROM `{api_table}` WHERE `{api_tcol}` >= %s AND `{api_tcol}` < %s"
        params = [start_bjt_str, end_bjt_str] if api_is_dt else [start_sec, end_sec]
        if api_has_did:
            sql += " AND `device_id` = %s"
            params.append(device_id)
        sql += f" ORDER BY `{api_tcol}` ASC"
        with mysql_conn.cursor() as cur:
            cur.execute(sql, params)
            for row in cur.fetchall():
                raw_ts = row.get(api_tcol)
                ts_ns = parse_dt_to_utc_ns(
                    raw_ts, assume_bjt=api_is_dt and isinstance(raw_ts, (dt.datetime, str))
                )
                if ts_ns is None:
                    continue
                payload = {
                    k: (v.isoformat() if isinstance(v, (dt.datetime, dt.date)) else v)
                    for k, v in row.items()
                }
                records.append(
                    (
                        ts_ns,
                        {
                            "type": "tbm",
                            "event_time_utc_ns": ts_ns,
                            "source_id": api_table,
                            "payload": payload,
                        },
                    )
                )

    if mongo_client is not None:
        try:
            col = mongo_client["analysis_tmp"]["shield_ring"]
            q = {"device_id": {"$in": [device_id, str(device_id), f"device_{device_id}"]}}
            for doc in col.find(q):
                # MongoDB timestamps are stored in UTC (assume_bjt=False).
                start_ring_ns = parse_dt_to_utc_ns(doc.get("start_timestamp"), assume_bjt=False)
                if start_ring_ns is None:
                    continue
                end_ring_ns = parse_dt_to_utc_ns(doc.get("stop_timestamp"), assume_bjt=False) or start_ring_ns
                in_chunk = (chunk_start_ns <= start_ring_ns < chunk_end_ns)
                spans_chunk_start = (start_ring_ns < chunk_start_ns <= end_ring_ns)
                if not in_chunk and not spans_chunk_start:
                    continue
                emit_ts = start_ring_ns if in_chunk else chunk_start_ns
                doc_clean = {}
                for k, v in doc.items():
                    if k == "_id":
                        continue
                    doc_clean[k] = v.isoformat() if isinstance(v, (dt.datetime, dt.date)) else v
                records.append(
                    (
                        emit_ts,
                        {
                            "type": "tbm",
                            "event_time_utc_ns": emit_ts,
                            "end_recorded_utc_ns": end_ring_ns,
                            "source_id": "shield_ring",
                            "payload": doc_clean,
                        },
                    )
                )
        except Exception as exc:  # pragma: no cover
            print(f"[prefetcher] warning: mongo shield_ring query error: {type(exc).__name__}", file=sys.stderr)

        try:
            shentie_db = mongo_client["shentie"]
            api_col_name = f"device_{device_id}_detector_api"
            if api_col_name in shentie_db.list_collection_names():
                for doc in shentie_db[api_col_name].find(
                    {"timestamp": {"$gte": int(start_sec), "$lt": int(end_sec)}}
                ):
                    ts_ns = parse_dt_to_utc_ns(doc.get("timestamp"), assume_bjt=False)
                    if ts_ns is None:
                        continue
                    doc_clean = {
                        k: (v.isoformat() if isinstance(v, (dt.datetime, dt.date)) else v)
                        for k, v in doc.items()
                        if k != "_id"
                    }
                    records.append(
                        (
                            ts_ns,
                            {
                                "type": "tbm",
                                "event_time_utc_ns": ts_ns,
                                "source_id": api_col_name,
                                "payload": doc_clean,
                            },
                        )
                    )
        except Exception as exc:  # pragma: no cover
            print(f"[prefetcher] warning: mongo detector_api query error: {type(exc).__name__}", file=sys.stderr)

    records.sort(key=lambda item: item[0])
    return records


def send_json_line(sock: socket.socket, obj: dict[str, Any]) -> None:
    data = (json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
    sock.sendall(data)


def poll_control_cmds(
    sock: socket.socket, rx_buf: bytearray
) -> list[dict[str, Any]]:
    cmds: list[dict[str, Any]] = []
    rlist, _, _ = select.select([sock], [], [], 0.0)
    if not rlist:
        return cmds
    try:
        chunk = sock.recv(4096)
    except BlockingIOError:
        return cmds
    if not chunk:
        raise EOFError("plant_replayd closed control socket")
    rx_buf.extend(chunk)
    while b"\n" in rx_buf:
        idx = rx_buf.index(b"\n")
        raw_line = bytes(rx_buf[:idx]).decode("utf-8", errors="replace").strip()
        del rx_buf[: idx + 1]
        if raw_line:
            try:
                obj = json.loads(raw_line)
                if isinstance(obj, dict):
                    cmds.append(obj)
            except json.JSONDecodeError:
                pass
    return cmds


def main() -> int:
    ap = argparse.ArgumentParser(description="Read-only MySQL+MongoDB chunk prefetcher")
    ap.add_argument("--socket", required=True, help="AF_UNIX stream socket served by muon_plant_replayd")
    ap.add_argument("--env-file", default="~/.muon/bench/credentials.env", help="0600 credentials file")
    ap.add_argument("--archive-root", default="/data/muon/shentie", help="Read-only shentie archive root")
    ap.add_argument("--device-id", type=int, default=3)
    ap.add_argument("--run-id", default="3")
    ap.add_argument("--session", default="auto", help="YYYYMMDD_HHMM session dir, 'auto', or 'all'")
    ap.add_argument("--start", default=None, help="Override start time (ISO-8601 UTC or BJT)")
    ap.add_argument("--end", default=None, help="Override end time (ISO-8601 UTC or BJT)")
    ap.add_argument("--mysql-db", default=None, help="Override MySQL schema name")
    ap.add_argument("--velocity-scale", type=float, default=0.01)
    ap.add_argument("--chunk-seconds", type=int, default=CHUNK_SECONDS)
    args = ap.parse_args()

    env = load_strict_env(Path(args.env_file))
    win_start_ns, win_end_ns, session_dir = discover_archive_window(
        Path(args.archive_root), args.device_id, args.run_id, args.session
    )
    if args.start:
        parsed = parse_dt_to_utc_ns(args.start, assume_bjt=True)
        if parsed is None:
            raise ValueError(f"Invalid --start timestamp: {args.start}")
        win_start_ns = parsed
    if args.end:
        parsed = parse_dt_to_utc_ns(args.end, assume_bjt=True)
        if parsed is None:
            raise ValueError(f"Invalid --end timestamp: {args.end}")
        win_end_ns = parsed

    print(
        f"[prefetcher] device={args.device_id} run={args.run_id} session={session_dir.name} "
        f"window=[{win_start_ns}, {win_end_ns})",
        file=sys.stderr,
        flush=True,
    )

    mysql_conn = connect_mysql(env, args.mysql_db)
    sensor_meta = discover_mysql_tables(mysql_conn, args.device_id, win_start_ns, win_end_ns)
    mongo_client = connect_mongo(env)
    sensor_tbl_desc = ",".join(f"{t}({c})" for t, c, _, _ in sensor_meta[0]) or "none"
    print(
        f"[prefetcher] MySQL tables=[{sensor_tbl_desc}] api={sensor_meta[1]} "
        f"mongo={'enabled' if mongo_client is not None else 'disabled'}",
        file=sys.stderr,
        flush=True,
    )

    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    for _ in range(100):
        try:
            sock.connect(args.socket)
            break
        except (FileNotFoundError, ConnectionRefusedError):
            time.sleep(0.05)
    else:
        raise TimeoutError(f"Timed out connecting to UNIX socket {args.socket}")

    chunk_ns = max(60, int(args.chunk_seconds)) * 1_000_000_000
    max_ahead_ns = max(chunk_ns * 2, MAX_AHEAD_SECONDS * 1_000_000_000)
    sensor_records_sent = 0
    tbm_records_sent = 0
    chunks_fetched = 0
    eof_sent = False

    try:
        send_json_line(
            sock,
            {"type": "window_meta", "start_utc_ns": win_start_ns, "end_utc_ns": win_end_ns},
        )
        cursor_ns = win_start_ns
        consumed_ns = win_start_ns
        rx_buf = bytearray()

        while True:
            for cmd in poll_control_cmds(sock, rx_buf):
                if cmd.get("cmd") == "ack":
                    consumed_ns = max(consumed_ns, int(cmd.get("recorded_utc_ns", consumed_ns)))
                elif cmd.get("cmd") == "seek":
                    target = int(cmd.get("utc_ns", win_start_ns))
                    cursor_ns = max(win_start_ns, min(target, win_end_ns))
                    consumed_ns = cursor_ns
                    eof_sent = False

            if cursor_ns >= win_end_ns:
                if not eof_sent:
                    send_json_line(
                        sock,
                        {
                            "type": "eof",
                            "sensor_records_sent": sensor_records_sent,
                            "tbm_records_sent": tbm_records_sent,
                            "chunks_fetched": chunks_fetched,
                        },
                    )
                    eof_sent = True
                    print(
                        "PREFETCHER_SUMMARY "
                        + json.dumps(
                            {
                                "device_id": args.device_id,
                                "run_id": args.run_id,
                                "session": session_dir.name,
                                "start_utc_ns": win_start_ns,
                                "end_utc_ns": win_end_ns,
                                "chunks_fetched": chunks_fetched,
                                "sensor_records_sent": sensor_records_sent,
                                "tbm_records_sent": tbm_records_sent,
                                "eof": True,
                            },
                            separators=(",", ":"),
                        ),
                        file=sys.stderr,
                        flush=True,
                    )
                time.sleep(0.5)
                continue

            if (cursor_ns - consumed_ns) > max_ahead_ns:
                time.sleep(0.1)
                continue

            c_end = min(cursor_ns + chunk_ns, win_end_ns)
            rows = fetch_chunk(
                mysql_conn,
                mongo_client,
                sensor_meta,
                args.device_id,
                cursor_ns,
                c_end,
                args.velocity_scale,
            )
            chunks_fetched += 1
            print(
                f"[prefetcher] fetched chunk [{cursor_ns}, {c_end}) records={len(rows)}",
                file=sys.stderr,
                flush=True,
            )
            seeked = False
            for _, obj in rows:
                send_json_line(sock, obj)
                if obj.get("type") == "tbm":
                    tbm_records_sent += 1
                else:
                    sensor_records_sent += 1
                for cmd in poll_control_cmds(sock, rx_buf):
                    if cmd.get("cmd") == "ack":
                        consumed_ns = max(consumed_ns, int(cmd.get("recorded_utc_ns", consumed_ns)))
                    elif cmd.get("cmd") == "seek":
                        target = int(cmd.get("utc_ns", win_start_ns))
                        cursor_ns = max(win_start_ns, min(target, win_end_ns))
                        consumed_ns = cursor_ns
                        eof_sent = False
                        seeked = True
                        break
                if seeked:
                    break
            if not seeked:
                cursor_ns = c_end
    except (BrokenPipeError, EOFError):
        return 0
    finally:
        try:
            sock.close()
        except Exception:
            pass
        if mysql_conn is not None:
            mysql_conn.close()
        if mongo_client is not None:
            mongo_client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
