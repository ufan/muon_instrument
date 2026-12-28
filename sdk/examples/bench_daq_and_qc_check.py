#!/usr/bin/env python3
"""Reference pure-Python bench slice & full-station diagnostic script using `muon_sdk.GatewayClient`.

Automatically detects active deployment slice (`daq`, `daq-pipe`, `slowctrl`, or `full`) from
`GET /api/v1/capabilities` and performs non-destructive status/topology/tap inspection or an
optional `--run-cycle` check without requiring any native C++ `.so` dependencies.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
from typing import Any

# Allow running directly from source tree without prior pip install.
_PYTHON_SDK_ROOT = Path(__file__).resolve().parents[1] / "python"
if str(_PYTHON_SDK_ROOT) not in sys.path:
    sys.path.insert(0, str(_PYTHON_SDK_ROOT))

from muon_sdk import GatewayClient, GatewayRpcError, has_native_runtime  # noqa: E402


def detect_slice_mode(caps: dict[str, Any], health: dict[str, Any]) -> str:
    """Infers active bench slice (`daq`, `daq-pipe`, `full`) from Gateway capabilities & routes."""
    explicit = str(caps.get("slice_profile") or "").strip().lower()
    if explicit in ("daq", "daq-pipe", "full"):
        return explicit

    equipped = {str(s).lower() for s in caps.get("equipped_services", [])}
    targets = {str(s).lower() for s in health.get("rpc_targets", [])}
    all_svcs = equipped | targets

    has_station = any(s in all_svcs for s in ("instrument", "instrumentcontrolservice"))
    has_pipe = any(s in all_svcs for s in ("pipeline", "pipelineservice"))
    if has_station and not caps.get("bench_direct_domain_rpc", False):
        return "full"
    if has_pipe:
        return "daq-pipe"
    return "daq"


def run_check(args: argparse.Namespace) -> dict[str, Any]:
    report: dict[str, Any] = {
        "base_url": args.url,
        "has_native_runtime": has_native_runtime(),
        "requested_mode": args.mode,
    }
    with GatewayClient(
        base_url=args.url,
        token=args.token,
        timeout_s=args.timeout_s,
        surface="workbench",
    ) as client:
        health = client.health()
        caps = client.capabilities()
        mode = detect_slice_mode(caps, health) if args.mode == "auto" else args.mode
        report["resolved_mode"] = mode
        report["health"] = health
        report["capabilities_summary"] = {
            "station_id": caps.get("station_id", ""),
            "product": caps.get("product", ""),
            "bench_direct_domain_rpc": caps.get("bench_direct_domain_rpc", False),
            "slice_profile": caps.get("slice_profile", ""),
        }

        if mode == "full":
            report["station_status"] = client.station.status()
            report["overview"] = client.station.overview()
        elif mode in ("daq", "daq-pipe"):
            try:
                report["daq_status"] = client.daq.status()
            except GatewayRpcError as exc:
                report["daq_status_error"] = {"status": exc.status, "code": exc.error_code}

        if mode in ("daq-pipe", "full"):
            try:
                pipe_st = client.pipeline.status()
                topo = client.pipeline.topology()
                report["pipeline_status"] = {
                    "pipeline_name": pipe_st.get("pipeline_name"),
                    "total_frames": pipe_st.get("total_frames"),
                    "total_events": pipe_st.get("total_events"),
                    "total_tracks": pipe_st.get("total_tracks"),
                    "qc_status": (pipe_st.get("live_qc") or {}).get("usability_status"),
                }
                report["topology_nodes"] = len(topo.get("nodes", []))
                if args.tap_stage:
                    report["tap_samples"] = client.pipeline.tap_samples(
                        args.tap_stage,
                        count=args.tap_count,
                        max_hz=10.0,
                        timeout_s=args.timeout_s,
                    )
            except GatewayRpcError as exc:
                report["pipeline_error"] = {"status": exc.status, "code": exc.error_code}

        if args.run_cycle:
            if mode == "full":
                auth = client.station.acquire_operator(principal="bench_daq_and_qc_check", ttl_s=120)
                try:
                    start_res = client.station.start_recipe(args.recipe_id)
                    stop_res = client.station.stop_run(reason="bench_daq_and_qc_check")
                    report["run_cycle"] = {"auth": auth, "start": start_res, "stop": stop_res}
                finally:
                    client.station.release_authority(reason="bench_daq_and_qc_check")
            else:
                prep = client.daq.prepare()
                cfg = client.daq.configure()
                start_res = client.daq.start_run(duration_s=args.duration_s)
                stop_res = client.daq.stop_run(reason="bench_daq_and_qc_check")
                report["run_cycle"] = {
                    "prepare": prep,
                    "configure": cfg,
                    "start": start_res,
                    "stop": stop_res,
                }

        report["ok"] = True
    return report


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--url",
        default=os.environ.get("MUON_GATEWAY_URL", "http://127.0.0.1:8080"),
        help="Muon Edge Gateway base URL",
    )
    p.add_argument(
        "--token",
        default=os.environ.get("MUON_CONTROL_TOKEN"),
        help="Optional control bearer token",
    )
    p.add_argument(
        "--mode",
        choices=("auto", "daq", "daq-pipe", "full"),
        default="auto",
        help="Target deployment slice mode (default: auto via capabilities)",
    )
    p.add_argument("--tap-stage", default="", help="Optional pipeline stage ID to tap via WS")
    p.add_argument("--tap-count", type=int, default=1, help="Number of WS tap frames to read")
    p.add_argument("--timeout-s", type=float, default=5.0, help="HTTP/WS timeout in seconds")
    p.add_argument(
        "--run-cycle",
        action="store_true",
        help="Opt-in active prepare/start/stop verification cycle (off by default)",
    )
    p.add_argument("--duration-s", type=int, default=2, help="Run duration for --run-cycle")
    p.add_argument("--recipe-id", default="pedestal", help="Recipe ID for full-mode --run-cycle")
    p.add_argument("--json", action="store_true", help="Emit machine-readable JSON output")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    try:
        rep = run_check(args)
    except GatewayRpcError as exc:
        if args.json:
            print(
                json.dumps(
                    {
                        "ok": False,
                        "status": exc.status,
                        "error_code": exc.error_code,
                        "title": exc.title,
                        "detail": exc.detail,
                    },
                    indent=2,
                )
            )
        else:
            print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(rep, indent=2))
    else:
        print(
            f"[OK] url={rep['base_url']} mode={rep['resolved_mode']} "
            f"native_runtime={rep['has_native_runtime']}"
        )
        if "pipeline_status" in rep:
            ps = rep["pipeline_status"]
            print(
                f"  pipeline={ps.get('pipeline_name')} frames={ps.get('total_frames')} "
                f"events={ps.get('total_events')} tracks={ps.get('total_tracks')} "
                f"qc={ps.get('qc_status')}"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
