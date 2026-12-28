"""Pure-Python zero-dependency HTTP / SSE / RFC 6455 WebSocket client for Muon Edge Gateway."""

from __future__ import annotations

import base64
import hashlib
import http.client
import json
import os
import re
import socket
import ssl
import struct
from typing import Any, Iterator, Mapping, Sequence
import urllib.error
import urllib.parse
import urllib.request

_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


class GatewayRpcError(RuntimeError):
    """Structured RFC 7807 `application/problem+json` error returned by Muon Edge Gateway."""

    def __init__(
        self,
        status: int,
        error_code: str,
        title: str,
        detail: str,
        *,
        raw_body: str = "",
    ) -> None:
        self.status = int(status)
        self.error_code = str(error_code)
        self.title = str(title)
        self.detail = str(detail)
        self.raw_body = raw_body
        super().__init__(f"HTTP {self.status} [{self.error_code}] {self.title}: {self.detail}")


def _parse_problem_body(status: int, raw_bytes: bytes, fallback_reason: str = "") -> GatewayRpcError:
    text = raw_bytes.decode("utf-8", errors="replace").strip()
    if text:
        try:
            obj = json.loads(text)
            if isinstance(obj, dict):
                code = str(obj.get("error_code") or obj.get("code") or f"HTTP_{status}")
                title = str(obj.get("title") or fallback_reason or "Gateway Error")
                detail = str(obj.get("detail") or obj.get("message") or text)
                return GatewayRpcError(status, code, title, detail, raw_body=text)
        except json.JSONDecodeError:
            pass
    return GatewayRpcError(
        status,
        f"HTTP_{status}",
        fallback_reason or "HTTP Error",
        text or fallback_reason or f"HTTP status {status}",
        raw_body=text,
    )


def _format_toml_scalar(val: Any) -> str:
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, int):
        return str(val)
    if isinstance(val, float):
        return repr(val)
    if isinstance(val, (list, tuple)):
        return "[" + ", ".join(_format_toml_scalar(v) for v in val) + "]"
    return json.dumps(str(val))


def patch_topology_toml(raw_toml: str, overrides: Mapping[str, Any]) -> str:
    """Patches `<stage>.<key>` (or `{stage: {key: val}}`) parameters in a pipeline topology TOML."""
    flat_patches: dict[str, dict[str, Any]] = {}
    for k, v in overrides.items():
        if isinstance(v, Mapping):
            stage_map = flat_patches.setdefault(str(k), {})
            for sk, sv in v.items():
                stage_map[str(sk)] = sv
        else:
            key_str = str(k)
            if key_str.startswith("pipeline.tuning."):
                stage_name, param_key = "pipeline.tuning", key_str[len("pipeline.tuning.") :]
            else:
                if "." not in key_str:
                    raise ValueError(f"Expected '<stage>.<key>' override key, got {key_str!r}")
                stage_name, param_key = key_str.split(".", 1)
            if not stage_name or not param_key:
                raise ValueError(f"Invalid override key {key_str!r}")
            flat_patches.setdefault(stage_name, {})[param_key] = v

    if not flat_patches:
        return raw_toml

    lines = raw_toml.splitlines()
    # Map sections: track [[stages]] blocks (with id/name), [stages.<id>.params], and [pipeline.tuning].
    header_re = re.compile(r"^\s*(\[\[[^\]]+\]\]|\[[^\]]+\])\s*(?:#.*)?$")
    kv_re = re.compile(r"^(\s*)([A-Za-z0-9_.-]+)\s*=\s*(.+?)\s*$")

    sections: list[tuple[str, int, int]] = []
    cur_hdr = ""
    cur_start = 0
    for idx, line in enumerate(lines):
        m = header_re.match(line)
        if m:
            if idx > cur_start or cur_hdr:
                sections.append((cur_hdr, cur_start, idx))
            cur_hdr = m.group(1).strip()
            cur_start = idx
    sections.append((cur_hdr, cur_start, len(lines)))

    # Process from bottom to top so line insertions do not shift earlier indices.
    matched_stages: set[str] = set()
    for hdr, start, end in reversed(sections):
        if hdr == "[[stages]]":
            stage_id = None
            params_line_idx = None
            for i in range(start + 1, end):
                stripped = lines[i].split("#", 1)[0].strip()
                m = kv_re.match(stripped)
                if not m:
                    continue
                kname, kval = m.group(2), m.group(3)
                if kname in ("id", "name") and len(kval) >= 2 and kval[0] in ('"', "'"):
                    stage_id = kval[1:-1]
                elif kname == "params" and kval.startswith("{") and kval.endswith("}"):
                    params_line_idx = i
            if stage_id and stage_id in flat_patches:
                matched_stages.add(stage_id)
                patch_kv = flat_patches[stage_id]
                if params_line_idx is not None:
                    inner = lines[params_line_idx].split("=", 1)[1].strip()
                    comment = ""
                    if "#" in inner:
                        # Preserve inline table without trailing comment if outside quotes.
                        brace_end = inner.rfind("}")
                        if brace_end != -1:
                            comment = (" " + inner[brace_end + 1 :].strip()).rstrip()
                            inner = inner[: brace_end + 1]
                    body = inner[1:-1].strip()
                    existing_items: list[tuple[str, str]] = []
                    if body:
                        for part in body.split(","):
                            part_s = part.strip()
                            if "=" in part_s:
                                pk, pv = part_s.split("=", 1)
                                existing_items.append((pk.strip(), pv.strip()))
                    item_dict = dict(existing_items)
                    for pk, pv in patch_kv.items():
                        item_dict[pk] = _format_toml_scalar(pv)
                    rendered = ", ".join(f"{pk} = {pv}" for pk, pv in item_dict.items())
                    lines[params_line_idx] = f"params = {{ {rendered} }}{comment}"
                else:
                    rendered = ", ".join(
                        f"{pk} = {_format_toml_scalar(pv)}" for pk, pv in patch_kv.items()
                    )
                    insert_at = end
                    while insert_at > start + 1 and not lines[insert_at - 1].strip():
                        insert_at -= 1
                    lines.insert(insert_at, f"params = {{ {rendered} }}")
        elif hdr.startswith("[stages.") and hdr.endswith(".params]"):
            stage_id = hdr[len("[stages.") : -len(".params]")].strip().strip('"').strip("'")
            if stage_id in flat_patches:
                matched_stages.add(stage_id)
                _patch_table_block(lines, start + 1, end, flat_patches[stage_id], kv_re)
        elif hdr == "[pipeline.tuning]":
            for alias in ("tuning", "pipeline.tuning"):
                if alias in flat_patches:
                    matched_stages.add(alias)
                    _patch_table_block(lines, start + 1, end, flat_patches[alias], kv_re)

    missing = set(flat_patches.keys()) - matched_stages
    for alias in ("tuning", "pipeline.tuning"):
        if alias in missing:
            lines.append("")
            lines.append("[pipeline.tuning]")
            for pk, pv in flat_patches[alias].items():
                lines.append(f"{pk} = {_format_toml_scalar(pv)}")
            missing.remove(alias)

    if missing:
        missing_sorted = ", ".join(sorted(missing))
        raise KeyError(f"Stage(s) not found in pipeline topology TOML: {missing_sorted}")

    return "\n".join(lines) + "\n"


def _patch_table_block(
    lines: list[str],
    body_start: int,
    body_end: int,
    patch_kv: Mapping[str, Any],
    kv_re: re.Pattern[str],
) -> None:
    remaining = dict(patch_kv)
    for i in range(body_start, body_end):
        code_part = lines[i].split("#", 1)[0]
        m = kv_re.match(code_part)
        if m and m.group(2) in remaining:
            key = m.group(2)
            indent = m.group(1)
            val_str = _format_toml_scalar(remaining.pop(key))
            lines[i] = f"{indent}{key} = {val_str}"
    if remaining:
        insert_at = body_end
        while insert_at > body_start and not lines[insert_at - 1].strip():
            insert_at -= 1
        for pk, pv in remaining.items():
            lines.insert(insert_at, f"{pk} = {_format_toml_scalar(pv)}")
            insert_at += 1


class DaqFacade:
    """Typed helper facade for `DaqService` over `GatewayClient`."""

    def __init__(self, client: "GatewayClient") -> None:
        self._client = client

    def status(self) -> dict[str, Any]:
        return self._client.rpc("daq", "GetStatus", {})

    def prepare(self, **kw: Any) -> dict[str, Any]:
        return self._client.rpc("daq", "Prepare", kw)

    def configure(self, **kw: Any) -> dict[str, Any]:
        return self._client.rpc("daq", "Configure", kw)

    def set_thresholds(self, **kw: Any) -> dict[str, Any]:
        return self._client.rpc("daq", "SetThresholds", kw)

    def start_baseline(self, **kw: Any) -> dict[str, Any]:
        return self._client.rpc("daq", "StartBaseline", kw)

    def start_run(self, **kw: Any) -> dict[str, Any]:
        return self._client.rpc("daq", "StartRun", kw)

    def stop_run(self, reason: str = "script", **kw: Any) -> dict[str, Any]:
        return self._client.rpc("daq", "StopRun", {"reason": reason, **kw})

    def reset_counters(self, **kw: Any) -> dict[str, Any]:
        return self._client.rpc("daq", "ResetCounters", kw)

    def raw_diag_samples(
        self, count: int = 1, max_hz: float = 10.0, timeout_s: float = 5.0
    ) -> list[dict[str, Any]]:
        return list(
            self._client.iter_ws_tap(
                "daq_raw_diag", max_hz=max_hz, count=count, timeout_s=timeout_s
            )
        )


class PipelineFacade:
    """Typed helper facade for `PipelineService` over `GatewayClient`."""

    def __init__(self, client: "GatewayClient") -> None:
        self._client = client

    def status(self) -> dict[str, Any]:
        return self._client.rpc("pipeline", "GetStatus", {})

    def topology(self) -> dict[str, Any]:
        return self._client.rpc("pipeline", "GetTopology", {})

    def validate(self, topology_toml: str) -> dict[str, Any]:
        return self._client.rpc("pipeline", "ValidateTopology", {"topology_toml": topology_toml})

    def reload(self, topology_toml: str, persist: bool = False) -> dict[str, Any]:
        return self._client.rpc(
            "pipeline",
            "ReloadTopology",
            {"topology_toml": topology_toml, "persist_to_active_path": bool(persist)},
        )

    def set_params(self, overrides: Mapping[str, Any], persist: bool = False) -> dict[str, Any]:
        snap = self.topology()
        raw_toml = str(snap.get("topology_toml") or snap.get("raw_topology_toml") or "")
        if not raw_toml.strip():
            raise ValueError("Active PipelineTopologySnapshot did not return topology_toml")
        patched = patch_topology_toml(raw_toml, overrides)
        val = self.validate(patched)
        if not val.get("valid", True):
            return {"ok": False, "message": "Topology validation failed", "validation": val}
        return self.reload(patched, persist=persist)

    def tap_samples(
        self, stage_id: str, count: int = 1, max_hz: float = 10.0, timeout_s: float = 5.0
    ) -> list[dict[str, Any]]:
        return list(
            self._client.iter_ws_tap(stage_id, max_hz=max_hz, count=count, timeout_s=timeout_s)
        )

    def record_stage(self, stage_id: str, enable: bool = True, **kw: Any) -> dict[str, Any]:
        return self._client.rpc(
            "pipeline", "RecordStage", {"stage_id": stage_id, "enable": bool(enable), **kw}
        )

    def recordings(self) -> dict[str, Any]:
        return self._client.rpc("pipeline", "GetRecordings", {})

    def reset_qc(self, reason: str = "python-sdk", **kw: Any) -> dict[str, Any]:
        return self._client.rpc("pipeline", "ResetQc", {"reason": reason, **kw})


class DomainFacade:
    """Typed helper facade for slow-control domain instances (`hv`, `lv`, `gas`, `env`, `pose`, ...)."""

    def __init__(self, client: "GatewayClient", instance: str) -> None:
        self._client = client
        self._instance = instance

    @property
    def instance(self) -> str:
        return self._instance

    def status(self) -> dict[str, Any]:
        return self._client.rpc(self._instance, "GetStatus", {})

    def apply_command(
        self,
        command: str,
        json_params: Mapping[str, Any] | str | None = None,
        **kw: Any,
    ) -> dict[str, Any]:
        if json_params is None:
            params_str = "{}"
        elif isinstance(json_params, str):
            params_str = json_params
        else:
            params_str = json.dumps(dict(json_params))
        return self._client.rpc(
            self._instance,
            "CustomCommand",
            {"command": command, "json_params": params_str, **kw},
        )

    def custom_action(
        self, action_name: str, params: Mapping[str, Any] | None = None, **kw: Any
    ) -> dict[str, Any]:
        return self.apply_command(action_name, json_params=params or {}, **kw)


class StationFacade:
    """Typed helper facade for `InstrumentControlService` over `GatewayClient`."""

    def __init__(self, client: "GatewayClient") -> None:
        self._client = client
        self._authority_token: str = ""

    @property
    def authority_token(self) -> str:
        return self._authority_token

    @authority_token.setter
    def authority_token(self, token: str) -> None:
        self._authority_token = str(token)

    def status(self) -> dict[str, Any]:
        return self._client.rpc("instrument", "GetStatus", {})

    def overview(self) -> dict[str, Any]:
        return self._client.rpc("instrument", "GetOverview", {})

    def acquire_operator(
        self, principal: str = "python-sdk", ttl_s: int = 300, **kw: Any
    ) -> dict[str, Any]:
        res = self._client.rpc(
            "instrument",
            "RequestAuthority",
            {
                "kind": "AUTHORITY_KIND_OPERATOR",
                "principal": principal,
                "ttl_seconds": int(ttl_s),
                **kw,
            },
        )
        tok = res.get("authority_token")
        if isinstance(tok, str) and tok:
            self._authority_token = tok
        return res

    def release_authority(self, reason: str = "python-sdk", **kw: Any) -> dict[str, Any]:
        tok = str(kw.pop("authority_token", self._authority_token))
        res = self._client.rpc(
            "instrument",
            "ReleaseAuthority",
            {"authority_token": tok, "reason": reason, **kw},
        )
        if res.get("released"):
            self._authority_token = ""
        return res

    def start_recipe(self, recipe_id: str, **kw: Any) -> dict[str, Any]:
        payload: dict[str, Any] = {"recipe_id": recipe_id, **kw}
        if "authority_token" not in payload and self._authority_token:
            payload["authority_token"] = self._authority_token
        return self._client.rpc("instrument", "StartRecipe", payload)

    def stop_run(self, reason: str = "script", **kw: Any) -> dict[str, Any]:
        payload: dict[str, Any] = {"reason": reason, **kw}
        if "authority_token" not in payload and self._authority_token:
            payload["authority_token"] = self._authority_token
        return self._client.rpc("instrument", "StopRecipe", payload)

    def safety_preempt(
        self, level: str = "SAFE_STANDBY", reason: str = "script", **kw: Any
    ) -> dict[str, Any]:
        norm = level.strip().upper()
        if norm in ("ABORT", "SAFETY_PREEMPTION_ABORT"):
            verb = "SAFETY_PREEMPTION_ABORT"
        elif norm in ("SAFE_STANDBY", "STANDBY", "SAFETY_PREEMPTION_SAFE_STANDBY"):
            verb = "SAFETY_PREEMPTION_SAFE_STANDBY"
        else:
            verb = level
        return self._client.rpc(
            "instrument",
            "SafetyPreempt",
            {"verb": verb, "reason": reason, "issued_by": "python-sdk", **kw},
        )


class GatewayClient:
    """Zero-dependency pure-Python HTTP, SSE, and WebSocket client for Muon Edge Gateway."""

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:8080",
        token: str | None = None,
        timeout_s: float = 5.0,
        surface: str = "workbench",
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token if token is not None else os.environ.get("MUON_CONTROL_TOKEN")
        self.timeout_s = float(timeout_s)
        self.surface = surface
        self.daq = DaqFacade(self)
        self.pipeline = PipelineFacade(self)
        self.station = StationFacade(self)

    def __enter__(self) -> "GatewayClient":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        """No persistent connection pool to close (per-call stdlib transports)."""

    def domain(self, instance: str) -> DomainFacade:
        return DomainFacade(self, instance)

    def _headers(self, extra: Mapping[str, str] | None = None) -> dict[str, str]:
        hdrs: dict[str, str] = {"Accept": "application/json"}
        if self.surface:
            hdrs["X-Muon-Surface"] = self.surface
        if self.token:
            hdrs["Authorization"] = f"Bearer {self.token}"
        if extra:
            hdrs.update(extra)
        return hdrs

    def _request_json(
        self,
        method: str,
        path: str,
        *,
        query: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        url = f"{self.base_url}{path}"
        if query:
            clean_q = {k: v for k, v in query.items() if v is not None}
            if clean_q:
                url = f"{url}?{urllib.parse.urlencode(clean_q, doseq=True)}"

        data_bytes: bytes | None = None
        extra_hdrs: dict[str, str] = {}
        if body is not None or method.upper() == "POST":
            data_bytes = json.dumps(dict(body) if body is not None else {}).encode("utf-8")
            extra_hdrs["Content-Type"] = "application/json"

        req = urllib.request.Request(
            url,
            data=data_bytes,
            headers=self._headers(extra_hdrs),
            method=method.upper(),
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                raw = resp.read()
                if not raw:
                    return {}
                parsed = json.loads(raw.decode("utf-8"))
                return parsed if isinstance(parsed, dict) else {"result": parsed}
        except urllib.error.HTTPError as err:
            raw_err = err.read() if err.fp is not None else b""
            raise _parse_problem_body(err.code, raw_err, err.reason or "") from None

    def health(self) -> dict[str, Any]:
        return self._request_json("GET", "/api/v1/health")

    def capabilities(self) -> dict[str, Any]:
        return self._request_json("GET", "/api/v1/capabilities")

    def state_snapshot(
        self, topics: Sequence[str] | str | None = None, **query: Any
    ) -> dict[str, Any]:
        q = dict(query)
        if topics is not None:
            q["topic"] = topics if isinstance(topics, str) else ",".join(topics)
        return self._request_json("GET", "/api/v1/state", query=q)

    def taps(self) -> dict[str, Any]:
        return self._request_json("GET", "/api/v1/taps")

    def rpc(
        self,
        service: str,
        method: str,
        payload: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        clean_svc = service.strip("/")
        clean_meth = method.strip("/")
        return self._request_json(
            "POST",
            f"/api/v1/rpc/{clean_svc}/{clean_meth}",
            body=payload if payload is not None else {},
        )

    def iter_sse_events(
        self,
        topics: Sequence[str] | str | None = None,
        max_events: int | None = None,
        timeout_s: float | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Streams Server-Sent Events from `/api/v1/events/state` (falling back to `/api/v1/events`)."""
        eff_timeout = float(timeout_s if timeout_s is not None else self.timeout_s)
        parsed_url = urllib.parse.urlparse(self.base_url)
        is_tls = parsed_url.scheme in ("https", "wss")
        host = parsed_url.hostname or "127.0.0.1"
        port = parsed_url.port or (443 if is_tls else 80)
        base_path = parsed_url.path.rstrip("/")

        q_params: dict[str, str] = {}
        if topics is not None:
            q_params["topic"] = topics if isinstance(topics, str) else ",".join(topics)
        q_suffix = f"?{urllib.parse.urlencode(q_params)}" if q_params else ""

        hdrs = self._headers({"Accept": "text/event-stream", "Cache-Control": "no-cache"})

        def _open_conn(route_path: str) -> tuple[http.client.HTTPConnection, http.client.HTTPResponse]:
            conn: http.client.HTTPConnection
            if is_tls:
                conn = http.client.HTTPSConnection(
                    host, port, timeout=eff_timeout, context=ssl.create_default_context()
                )
            else:
                conn = http.client.HTTPConnection(host, port, timeout=eff_timeout)
            conn.request("GET", f"{base_path}{route_path}{q_suffix}", headers=hdrs)
            resp = conn.getresponse()
            return conn, resp

        conn, resp = _open_conn("/api/v1/events/state")
        if resp.status == 404:
            conn.close()
            conn, resp = _open_conn("/api/v1/events")

        try:
            if resp.status != 200:
                raw_err = resp.read()
                raise _parse_problem_body(resp.status, raw_err, resp.reason)

            yielded = 0
            event_type = "message"
            event_id: str | None = None
            data_lines: list[str] = []

            while True:
                if max_events is not None and yielded >= max_events:
                    break
                raw_line = resp.fp.readline()
                if not raw_line:
                    break
                line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                if not line:
                    if data_lines:
                        joined = "\n".join(data_lines)
                        data_lines.clear()
                        parsed_item = json.loads(joined)
                        if isinstance(parsed_item, dict):
                            if "event" not in parsed_item and event_type not in ("message", ""):
                                parsed_item.setdefault("_event", event_type)
                            if event_id is not None and "id" not in parsed_item:
                                parsed_item.setdefault("_id", event_id)
                            out_dict = parsed_item
                        else:
                            out_dict = {"event": event_type, "data": parsed_item}
                        event_type = "message"
                        event_id = None
                        yielded += 1
                        yield out_dict
                        if max_events is not None and yielded >= max_events:
                            break
                    continue
                if line.startswith(":"):
                    continue
                if ":" in line:
                    field, val = line.split(":", 1)
                    if val.startswith(" "):
                        val = val[1:]
                else:
                    field, val = line, ""
                if field == "data":
                    data_lines.append(val)
                elif field == "event":
                    event_type = val
                elif field == "id":
                    event_id = val
        finally:
            conn.close()

    def iter_ws_tap(
        self,
        stage_id: str,
        max_hz: float = 10.0,
        count: int | None = None,
        timeout_s: float = 5.0,
    ) -> Iterator[dict[str, Any]]:
        """Stdlib RFC 6455 WebSocket client streaming `/ws/v1/tap/<stage_id>?max_hz=...` frames."""
        if count is not None and count <= 0:
            return
        parsed_url = urllib.parse.urlparse(self.base_url)
        is_tls = parsed_url.scheme in ("https", "wss")
        host = parsed_url.hostname or "127.0.0.1"
        port = parsed_url.port or (443 if is_tls else 80)
        base_path = parsed_url.path.rstrip("/")
        q_str = urllib.parse.urlencode({"max_hz": max_hz})
        req_target = f"{base_path}/ws/v1/tap/{urllib.parse.quote(stage_id, safe='')}?{q_str}"

        raw_sock = socket.create_connection((host, port), timeout=float(timeout_s))
        sock: socket.socket = (
            ssl.create_default_context().wrap_socket(raw_sock, server_hostname=host)
            if is_tls
            else raw_sock
        )
        sock.settimeout(float(timeout_s))

        ws_key = base64.b64encode(os.urandom(16)).decode("ascii")
        expected_accept = base64.b64encode(
            hashlib.sha1((ws_key + _WS_GUID).encode("ascii")).digest()
        ).decode("ascii")

        req_lines = [
            f"GET {req_target} HTTP/1.1",
            f"Host: {host}:{port}",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {ws_key}",
            "Sec-WebSocket-Version: 13",
        ]
        if self.surface:
            req_lines.append(f"X-Muon-Surface: {self.surface}")
        if self.token:
            req_lines.append(f"Authorization: Bearer {self.token}")
        req_lines.append("\r\n")
        sock.sendall("\r\n".join(req_lines).encode("ascii"))

        buf = bytearray()
        while b"\r\n\r\n" not in buf:
            chunk = sock.recv(4096)
            if not chunk:
                sock.close()
                raise GatewayRpcError(502, "WS_HANDSHAKE_EOF", "WebSocket EOF", "Connection closed during handshake")
            buf.extend(chunk)

        hdr_end = buf.index(b"\r\n\r\n")
        hdr_block = bytes(buf[:hdr_end]).decode("iso-8859-1")
        del buf[: hdr_end + 4]

        hdr_lines = hdr_block.split("\r\n")
        status_parts = hdr_lines[0].split(" ", 2)
        status_code = int(status_parts[1]) if len(status_parts) >= 2 and status_parts[1].isdigit() else 502
        resp_hdrs: dict[str, str] = {}
        for hl in hdr_lines[1:]:
            if ":" in hl:
                hk, hv = hl.split(":", 1)
                resp_hdrs[hk.strip().lower()] = hv.strip()

        if status_code != 101:
            content_len = int(resp_hdrs.get("content-length", "0") or "0")
            while len(buf) < content_len:
                more = sock.recv(4096)
                if not more:
                    break
                buf.extend(more)
            sock.close()
            reason = status_parts[2] if len(status_parts) >= 3 else "WebSocket Upgrade Rejected"
            raise _parse_problem_body(status_code, bytes(buf[:content_len]), reason)

        if resp_hdrs.get("sec-websocket-accept") != expected_accept:
            sock.close()
            raise GatewayRpcError(502, "WS_BAD_ACCEPT", "Invalid Sec-WebSocket-Accept", "RFC 6455 accept mismatch")

        def _read_exact(n: int) -> bytes:
            while len(buf) < n:
                more = sock.recv(max(4096, n - len(buf)))
                if not more:
                    raise EOFError("WebSocket connection closed")
                buf.extend(more)
            out = bytes(buf[:n])
            del buf[:n]
            return out

        def _send_masked_frame(opcode: int, payload: bytes = b"") -> None:
            mask_key = os.urandom(4)
            plen = len(payload)
            header = bytearray([0x80 | (opcode & 0x0F)])
            if plen < 126:
                header.append(0x80 | plen)
            elif plen < 65536:
                header.append(0x80 | 126)
                header.extend(struct.pack("!H", plen))
            else:
                header.append(0x80 | 127)
                header.extend(struct.pack("!Q", plen))
            masked_payload = bytes(b ^ mask_key[i & 3] for i, b in enumerate(payload))
            sock.sendall(bytes(header) + mask_key + masked_payload)

        yielded = 0
        frag_chunks: list[bytes] = []
        ws_open = True
        try:
            while count is None or yielded < count:
                try:
                    b0, b1 = _read_exact(2)
                except EOFError:
                    ws_open = False
                    break
                fin = bool(b0 & 0x80)
                opcode = b0 & 0x0F
                is_masked = bool(b1 & 0x80)
                plen = b1 & 0x7F
                if plen == 126:
                    (plen,) = struct.unpack("!H", _read_exact(2))
                elif plen == 127:
                    (plen,) = struct.unpack("!Q", _read_exact(8))
                mask_bytes = _read_exact(4) if is_masked else b""
                payload = _read_exact(plen) if plen > 0 else b""
                if is_masked and payload:
                    payload = bytes(b ^ mask_bytes[i & 3] for i, b in enumerate(payload))

                if opcode == 0x8:  # CLOSE
                    ws_open = False
                    break
                if opcode == 0x9:  # PING -> PONG
                    _send_masked_frame(0xA, payload)
                    continue
                if opcode == 0xA:  # PONG
                    continue
                if opcode in (0x1, 0x0):  # TEXT or CONTINUATION
                    frag_chunks.append(payload)
                    if fin:
                        full_text = b"".join(frag_chunks).decode("utf-8")
                        frag_chunks.clear()
                        obj = json.loads(full_text)
                        yielded += 1
                        yield obj if isinstance(obj, dict) else {"data": obj}
        finally:
            try:
                if ws_open:
                    _send_masked_frame(0x8, struct.pack("!H", 1000))
            except OSError:
                pass
            finally:
                sock.close()
