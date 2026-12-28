#!/usr/bin/env python3
"""Verification for Dual-Mode muon_sdk Python package (ADR-023 §4, ADR-025, instrument:FR-009).

Covers:
1. Pure-Python mode (simulated isolated wheel without `_muon_sdk*.so` in subprocess):
   `has_native_runtime() == False`, `GatewayClient`, `GatewayRpcError`, and `patch_topology_toml`.
2. Live loopback HTTP / SSE (`/api/v1/events/state`) / RFC 6455 WebSocket (`/ws/v1/tap/<stage_id>`)
   verification exercising `rpc()`, `application/problem+json` error parsing, `iter_sse_events()`,
   `iter_ws_tap()` (including server PING -> client masked PONG + masked CLOSE), typed facades
   (`.daq`, `.pipeline`, `.domain()`, `.station`), and `examples/bench_daq_and_qc_check.py`.
3. Native `nanobind` `abi3` `_muon_sdk` GIL-safe runtime & stress verification when present.
"""

from __future__ import annotations

import base64
import gc
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.parse

import muon_sdk

_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
_SAMPLE_TOPOLOGY_TOML = """[pipeline]
name = "T1_standard_muon"
workers = 1

[pipeline.tuning]
min_signal_adc = 20.0

[[sources]]
id = "primary"
kind = "raw_dat"
batch_frames = 64

[[stages]]
id = "event_builder"
type = "TriggerEventBuilder"
from = ["primary"]
params = { window_triggers = 256, events_per_frame = 16 }

[[outputs]]
id = "default"
kind = "jsonl"
from = "event_builder"
"""


def _encode_server_ws_frame(opcode: int, payload: bytes) -> bytes:
    plen = len(payload)
    out = bytearray([0x80 | (opcode & 0x0F)])
    if plen < 126:
        out.append(plen)
    elif plen < 65536:
        out.append(126)
        out.extend(struct.pack("!H", plen))
    else:
        out.append(127)
        out.extend(struct.pack("!Q", plen))
    out.extend(payload)
    return bytes(out)


def _read_client_ws_frame(rfile: Any) -> tuple[int, bytes, bool]:
    hdr = rfile.read(2)
    if len(hdr) < 2:
        raise EOFError("client closed WS before frame")
    b0, b1 = hdr[0], hdr[1]
    opcode = b0 & 0x0F
    masked = bool(b1 & 0x80)
    plen = b1 & 0x7F
    if plen == 126:
        (plen,) = struct.unpack("!H", rfile.read(2))
    elif plen == 127:
        (plen,) = struct.unpack("!Q", rfile.read(8))
    mask_key = rfile.read(4) if masked else b""
    data = rfile.read(plen) if plen > 0 else b""
    if masked and data:
        data = bytes(b ^ mask_key[i & 3] for i, b in enumerate(data))
    return opcode, data, masked


from typing import Any  # noqa: E402


class _MockGatewayState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.topology_toml = _SAMPLE_TOPOLOGY_TOML
        self.rpc_calls: list[tuple[str, str, dict[str, Any]]] = []
        self.ws_client_pong_received = False
        self.ws_client_close_code: int | None = None
        self.ws_done_event = threading.Event()
        self.last_headers: dict[str, str] = {}


class _LoopbackGatewayHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:
        return

    @property
    def gw_state(self) -> _MockGatewayState:
        return self.server.gw_state  # type: ignore[attr-defined]

    def _send_json(self, status: int, body: dict[str, Any], content_type: str = "application/json") -> None:
        raw = json.dumps(body).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)
        self.wfile.flush()

    def do_GET(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlparse(self.path)
        q = urllib.parse.parse_qs(parsed.query)
        with self.gw_state.lock:
            self.gw_state.last_headers = {k.lower(): v for k, v in self.headers.items()}

        if parsed.path == "/api/v1/health":
            self._send_json(
                200,
                {
                    "status": "ok",
                    "service": "muon-gatewayd",
                    "rpc_targets": ["daq", "pipeline", "hv", "instrument"],
                },
            )
            return

        if parsed.path == "/api/v1/capabilities":
            self._send_json(
                200,
                {
                    "station_id": "bench-slice-01",
                    "product": "PRODUCT_PROFILE_QC_BENCH",
                    "bench_direct_domain_rpc": True,
                    "slice_profile": "daq-pipe",
                    "equipped_services": ["daq", "pipeline", "hv"],
                },
            )
            return

        if parsed.path == "/api/v1/state":
            topic_filter = q.get("topic", [""])[0]
            self._send_json(
                200,
                {
                    "topic_list": ["state/daq/status"],
                    "topics": {
                        "state/daq/status": {
                            "seq": 7,
                            "filter_echo": topic_filter,
                            "data": {"state": "DAQ_STATE_IDLE"},
                        }
                    },
                },
            )
            return

        if parsed.path == "/api/v1/taps":
            self._send_json(200, {"taps": [{"stage_id": "strip_cluster", "subscribers": 1}]})
            return

        if parsed.path == "/api/v1/events/state":
            topic_filter = q.get("topic", ["all"])[0]
            frames = [
                {"topic": "state/daq/status", "seq": 1, "filter": topic_filter, "data": {"valid_frames": 10}},
                {"topic": "state/pipeline/metrics", "seq": 2, "filter": topic_filter, "data": {"total_tracks": 4}},
            ]
            body_chunks = [b": heartbeat comment\r\n"]
            for idx, fr in enumerate(frames, start=1):
                chunk = f"id: {idx}\r\nevent: state\r\ndata: {json.dumps(fr)}\r\n\r\n".encode("utf-8")
                body_chunks.append(chunk)
            full_sse = b"".join(body_chunks)
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Content-Length", str(len(full_sse)))
            self.end_headers()
            self.wfile.write(full_sse)
            self.wfile.flush()
            return

        if parsed.path.startswith("/ws/v1/tap/"):
            stage_id = parsed.path[len("/ws/v1/tap/") :]
            ws_key = self.headers.get("Sec-WebSocket-Key", "")
            accept = base64.b64encode(
                hashlib.sha1((ws_key + _WS_GUID).encode("ascii")).digest()
            ).decode("ascii")
            self.send_response(101, "Switching Protocols")
            self.send_header("Upgrade", "websocket")
            self.send_header("Connection", "Upgrade")
            self.send_header("Sec-WebSocket-Accept", accept)
            self.end_headers()
            self.wfile.flush()

            self.gw_state.ws_done_event.clear()
            # 1. Send RFC 6455 PING first to test client's automatic masked PONG!
            self.wfile.write(_encode_server_ws_frame(0x9, b"muon-ping"))
            # 2. Send 2 text JSON tap frames.
            max_hz = float(q.get("max_hz", ["10.0"])[0])
            for seq_id in (101, 102):
                sample = json.dumps(
                    {"stage_id": stage_id, "seq_id": seq_id, "max_hz": max_hz}
                ).encode("utf-8")
                self.wfile.write(_encode_server_ws_frame(0x1, sample))
            self.wfile.flush()

            # Read client's PONG and CLOSE frames!
            try:
                for _ in range(2):
                    try:
                        op, payload, was_masked = _read_client_ws_frame(self.rfile)
                    except EOFError:
                        break
                    if op == 0xA and was_masked and payload == b"muon-ping":
                        with self.gw_state.lock:
                            self.gw_state.ws_client_pong_received = True
                    elif op == 0x8 and was_masked:
                        code = struct.unpack("!H", payload[:2])[0] if len(payload) >= 2 else 1000
                        with self.gw_state.lock:
                            self.gw_state.ws_client_close_code = code
                        break
            finally:
                self.gw_state.ws_done_event.set()
            self.close_connection = True
            return

        self._send_json(
            404,
            {"error_code": "NOT_FOUND", "title": "Not Found", "detail": parsed.path},
            content_type="application/problem+json",
        )

    def do_POST(self) -> None:  # noqa: N802
        parsed = urllib.parse.urlparse(self.path)
        clen = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(clen) if clen > 0 else b"{}"
        payload = json.loads(raw.decode("utf-8") or "{}")

        if not parsed.path.startswith("/api/v1/rpc/"):
            self._send_json(
                404,
                {"error_code": "NOT_FOUND", "title": "Not Found", "detail": parsed.path},
                content_type="application/problem+json",
            )
            return

        rest = parsed.path[len("/api/v1/rpc/") :]
        svc, method = rest.rsplit("/", 1)
        with self.gw_state.lock:
            self.gw_state.rpc_calls.append((svc, method, payload))
            cur_toml = self.gw_state.topology_toml

        if svc == "forbidden_svc":
            self._send_json(
                403,
                {
                    "error_code": "PERMISSION_DENIED",
                    "title": "Quarantined RPC Service",
                    "detail": f"Service '{svc}' is quarantined",
                },
                content_type="application/problem+json",
            )
            return

        if svc == "pipeline" and method == "GetStatus":
            self._send_json(
                200,
                {
                    "pipeline_name": "T1_standard_muon",
                    "total_frames": 640,
                    "total_events": 120,
                    "total_tracks": 88,
                    "live_qc": {"usability_status": "SCIENCE_READY"},
                },
            )
        elif svc == "pipeline" and method == "GetTopology":
            self._send_json(
                200,
                {
                    "pipeline_name": "T1_standard_muon",
                    "topology_toml": cur_toml,
                    "nodes": [{"stage_id": "event_builder", "stage_type": "TriggerEventBuilder"}],
                },
            )
        elif svc == "pipeline" and method == "ValidateTopology":
            self._send_json(200, {"valid": True, "pipeline_name": "T1_standard_muon"})
        elif svc == "pipeline" and method == "ReloadTopology":
            with self.gw_state.lock:
                self.gw_state.topology_toml = payload["topology_toml"]
            self._send_json(200, {"ok": True, "message": "reloaded"})
        elif svc == "daq" and method == "GetStatus":
            self._send_json(200, {"state": "DAQ_STATE_IDLE", "valid_frames": 640})
        elif svc == "hv" and method == "CustomCommand":
            self._send_json(
                200,
                {
                    "accepted": True,
                    "action_summary": f"{payload.get('command')}:{payload.get('json_params')}",
                },
            )
        elif svc == "instrument" and method == "RequestAuthority":
            self._send_json(200, {"granted": True, "authority_token": "tok-py-gw-1"})
        elif svc == "instrument" and method == "ReleaseAuthority":
            self._send_json(200, {"released": payload.get("authority_token") == "tok-py-gw-1"})
        else:
            self._send_json(200, {"accepted": True, "ok": True})


class TestMuonPythonSdk(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp_dir = tempfile.mkdtemp(prefix=f"muon_py_sdk_{os.getpid()}_")

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def test_pure_python_isolated_import_without_native_so(self) -> None:
        """Simulate a pure-Python wheel install with zero `_muon_sdk*.so` binaries."""
        pure_root = Path(self.tmp_dir) / "pure_site"
        pure_pkg = pure_root / "muon_sdk"
        pure_pkg.mkdir(parents=True)

        src_pkg = Path(muon_sdk.__file__).resolve().parent
        for fname in ("__init__.py", "gateway_client.py", "__init__.pyi", "py.typed"):
            shutil.copy2(src_pkg / fname, pure_pkg / fname)

        env = dict(os.environ)
        env["PYTHONPATH"] = str(pure_root)
        code = (
            "import json, muon_sdk; "
            "assert muon_sdk.has_native_runtime() is False; "
            "cli = muon_sdk.GatewayClient('http://127.0.0.1:18080', token='t1'); "
            "patched = muon_sdk.patch_topology_toml("
            "'[[stages]]\\nid = \"s1\"\\nparams = { a = 1 }\\n', {'s1.a': 42, 's1.b': True}); "
            "assert 'a = 42' in patched and 'b = true' in patched; "
            "print(json.dumps({'version': muon_sdk.__version__, 'native': muon_sdk.has_native_runtime()}))"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code],
            cwd=self.tmp_dir,
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        out = json.loads(proc.stdout.strip())
        self.assertEqual(out["version"], "0.3.0a1")
        self.assertFalse(out["native"])

    def test_gateway_client_http_problem_json_sse_ws_and_example_cli(self) -> None:
        srv = ThreadingHTTPServer(("127.0.0.1", 0), _LoopbackGatewayHandler)
        srv.gw_state = _MockGatewayState()  # type: ignore[attr-defined]
        port = srv.server_address[1]
        srv_thread = threading.Thread(target=srv.serve_forever, daemon=True)
        srv_thread.start()
        base_url = f"http://127.0.0.1:{port}"

        try:
            with muon_sdk.GatewayClient(
                base_url=base_url, token="secret-bench-tok", timeout_s=4.0, surface="workbench"
            ) as client:
                self.assertEqual(client.health()["status"], "ok")
                self.assertEqual(
                    srv.gw_state.last_headers.get("authorization"),  # type: ignore[attr-defined]
                    "Bearer secret-bench-tok",
                )
                self.assertEqual(
                    srv.gw_state.last_headers.get("x-muon-surface"),  # type: ignore[attr-defined]
                    "workbench",
                )
                caps = client.capabilities()
                self.assertEqual(caps["slice_profile"], "daq-pipe")

                snap = client.state_snapshot(topics=["state/daq/status"])
                self.assertEqual(snap["topics"]["state/daq/status"]["filter_echo"], "state/daq/status")
                self.assertEqual(len(client.taps()["taps"]), 1)

                # Verify RFC 7807 application/problem+json -> GatewayRpcError
                with self.assertRaises(muon_sdk.GatewayRpcError) as ctx_err:
                    client.rpc("forbidden_svc", "SecretOp", {"x": 1})
                self.assertEqual(ctx_err.exception.status, 403)
                self.assertEqual(ctx_err.exception.error_code, "PERMISSION_DENIED")
                self.assertIn("Quarantined", ctx_err.exception.title)

                # Verify SSE streaming (/api/v1/events/state)
                sse_items = list(
                    client.iter_sse_events(
                        topics=["state/daq/status", "state/pipeline/metrics"], max_events=2
                    )
                )
                self.assertEqual(len(sse_items), 2)
                self.assertEqual(sse_items[0]["topic"], "state/daq/status")
                self.assertEqual(sse_items[1]["data"]["total_tracks"], 4)

                # Verify stdlib RFC 6455 WebSocket tap (/ws/v1/tap/strip_cluster) + PING/PONG + CLOSE!
                tap_frames = client.pipeline.tap_samples("strip_cluster", count=2, max_hz=15.0)
                self.assertEqual(len(tap_frames), 2)
                self.assertEqual(tap_frames[0]["stage_id"], "strip_cluster")
                self.assertEqual(tap_frames[0]["seq_id"], 101)
                self.assertEqual(tap_frames[1]["seq_id"], 102)
                self.assertTrue(srv.gw_state.ws_done_event.wait(timeout=2.0))  # type: ignore[attr-defined]
                self.assertTrue(srv.gw_state.ws_client_pong_received)  # type: ignore[attr-defined]
                self.assertEqual(srv.gw_state.ws_client_close_code, 1000)  # type: ignore[attr-defined]

                # Verify PipelineFacade.set_params (GetTopology -> patch -> Validate -> Reload)
                reload_res = client.pipeline.set_params(
                    {"event_builder.window_triggers": 64, "tuning.min_signal_adc": 25.5}
                )
                self.assertTrue(reload_res["ok"])
                updated_toml = client.pipeline.topology()["topology_toml"]
                self.assertIn("window_triggers = 64", updated_toml)
                self.assertIn("min_signal_adc = 25.5", updated_toml)

                # Verify DaqFacade, DomainFacade, and StationFacade
                self.assertEqual(client.daq.status()["valid_frames"], 640)
                dom_res = client.domain("hv").custom_action("read_board_temp", {"slot": 2})
                self.assertTrue(dom_res["accepted"])

                auth = client.station.acquire_operator(principal="unit-test", ttl_s=60)
                self.assertTrue(auth["granted"])
                self.assertEqual(client.station.authority_token, "tok-py-gw-1")
                self.assertTrue(client.station.start_recipe("pedestal")["accepted"])
                self.assertTrue(client.station.stop_run()["accepted"])
                self.assertTrue(client.station.safety_preempt("ABORT")["accepted"])
                self.assertTrue(client.station.release_authority()["released"])
                self.assertEqual(client.station.authority_token, "")

            # Also verify reference script examples/bench_daq_and_qc_check.py against loopback Gateway!
            example_script = (
                Path(__file__).resolve().parents[1] / "examples" / "bench_daq_and_qc_check.py"
            )
            ex_proc = subprocess.run(
                [
                    sys.executable,
                    str(example_script),
                    "--url",
                    base_url,
                    "--tap-stage",
                    "strip_cluster",
                    "--tap-count",
                    "1",
                    "--json",
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            ex_rep = json.loads(ex_proc.stdout)
            self.assertTrue(ex_rep["ok"])
            self.assertEqual(ex_rep["resolved_mode"], "daq-pipe")
            self.assertEqual(ex_rep["pipeline_status"]["qc_status"], "SCIENCE_READY")
            self.assertEqual(len(ex_rep["tap_samples"]), 1)
        finally:
            srv.shutdown()
            srv.server_close()

    @unittest.skipUnless(
        muon_sdk.has_native_runtime(), "Native _muon_sdk extension not built in this environment"
    )
    def test_abi_and_inproc_instrument_and_domain_clients(self) -> None:
        self.assertTrue(muon_sdk.has_native_runtime())
        self.assertEqual(muon_sdk.abi_version(), muon_sdk.ABI_VERSION)

        cfg = muon_sdk.InstrumentRuntimeConfig()
        cfg.station_id = "py-sdk-lab-bench"
        cfg.deployment_profile = "lab"
        cfg.conditions_dir = os.path.join(self.tmp_dir, "cond")
        cfg.daq_output_dir = os.path.join(self.tmp_dir, "daq")
        cfg.synthetic_rate_hz = 120.0
        cfg.enable_hv_controller = True
        cfg.bench_hv_limit_v = 950.0

        with muon_sdk.InstrumentRuntime(cfg) as rt:
            self.assertTrue(rt.is_running)
            self.assertTrue(rt.rpc_endpoint.startswith("inproc://"))
            self.assertTrue(rt.can_close_safely().can_close_safely)

            sess = rt.create_client_session()
            ic = muon_sdk.InstrumentClient(sess)
            ic.start()

            st = json.loads(ic.get_status_json())
            self.assertEqual(st["identity"]["instance_id"], "py-sdk-lab-bench")
            self.assertEqual(len(json.loads(ic.list_actions_json())["actions"]), 22)

            recipes = ic.list_recipes()["recipes"]
            self.assertGreaterEqual(len(recipes), 4)
            first_recipe_id = recipes[0]["recipe_id"]

            auth = json.loads(
                ic.request_authority(
                    kind="AUTHORITY_KIND_OPERATOR",
                    principal="pytest-operator",
                    ttl_seconds=120,
                    reason="py_sdk_m6_test",
                )
            )
            self.assertTrue(auth.get("granted", False), auth)
            self.assertTrue(len(ic.authority_token) > 0)

            hv_cli = muon_sdk.DomainClient(sess, "hv")
            hv_cli.set_authority_token(ic.authority_token)
            hv_resp = json.loads(
                hv_cli.set_hv_channel("mesh_top", 780.0, True, reason="py_hv_energize")
            )
            self.assertTrue(hv_resp.get("accepted", False), hv_resp)
            chk = rt.can_close_safely()
            self.assertFalse(chk.can_close_safely)
            self.assertTrue(chk.hv_energized)

            off_resp = json.loads(hv_cli.ramp_all_hv_off(reason="py_hv_off"))
            self.assertTrue(off_resp.get("accepted", False), off_resp)
            self.assertTrue(rt.can_close_safely().can_close_safely)

            start_rec = json.loads(ic.start_recipe(first_recipe_id, reason="py_start_rec"))
            self.assertTrue(start_rec.get("accepted", False), start_rec)
            stop_rec = json.loads(ic.stop_recipe(reason="py_stop_rec"))
            self.assertTrue(stop_rec.get("accepted", False), stop_rec)

            preempt = json.loads(ic.safety_preempt(reason="py_emergency_test"))
            self.assertTrue(preempt.get("accepted", False), preempt)
            ack = json.loads(ic.safety_ack(reason="py_ack_safety"))
            self.assertTrue(ack.get("accepted", False), ack)

            journal = json.loads(ic.query_journal_json(limit=20))
            self.assertGreaterEqual(len(journal.get("entries", [])), 3)

            rel = json.loads(ic.release_authority(reason="py_done"))
            self.assertTrue(rel.get("released", False), rel)
            ic.stop()

    @unittest.skipUnless(
        muon_sdk.has_native_runtime(), "Native _muon_sdk extension not built in this environment"
    )
    def test_daq_only_profile_and_gil_deadlock_stress(self) -> None:
        cfg = muon_sdk.InstrumentRuntimeConfig()
        cfg.station_id = "py-daq-only-bench"
        cfg.deployment_profile = "daq_only"
        cfg.conditions_dir = os.path.join(self.tmp_dir, "cond_daq")
        cfg.daq_output_dir = os.path.join(self.tmp_dir, "daq_out")
        cfg.synthetic_rate_hz = 200.0
        cfg.enable_hv_controller = False

        with muon_sdk.InstrumentRuntime(cfg) as rt:
            rt.start_run("py-stress-run", "cosmic")
            wakeups = 0
            samples = 0
            lock = threading.Lock()
            errors: list[BaseException] = []

            def worker(tid: int) -> None:
                nonlocal wakeups, samples
                try:
                    for _ in range(12):
                        s = rt.create_client_session()
                        ev = threading.Event()

                        def on_wake() -> None:
                            nonlocal wakeups
                            with lock:
                                wakeups += 1
                            ev.set()

                        def on_topic(sample: muon_sdk.RawTopicSample) -> None:
                            nonlocal samples
                            if sample.topic and len(sample.proto_bytes) >= 0:
                                with lock:
                                    samples += 1

                        s.set_wakeup_notifier(on_wake)
                        sid1 = s.subscribe("state/daq/", on_topic, True)
                        sid2 = s.subscribe("state/instrument/", on_topic, False)
                        s.start()
                        ev.wait(timeout=0.05)
                        s.drain_pending_callbacks(32)
                        _ = s.call_rpc_json("instrument", "GetStatus", "{}")
                        if tid % 2 == 0:
                            s.unsubscribe(sid1)
                            s.unsubscribe(sid2)
                            s.stop()
                        del s
                    gc.collect()
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=15.0)
                self.assertFalse(t.is_alive(), "GIL deadlock detected in worker thread!")

            self.assertEqual(errors, [])
            self.assertGreater(wakeups + samples, 0)
            rt.stop_run()


if __name__ == "__main__":
    unittest.main()
