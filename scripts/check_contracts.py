#!/usr/bin/env python3
"""Validate instrument/contracts/instrument_api.openapi.yaml."""

from __future__ import annotations

import pathlib
import sys

try:
    import yaml
except ImportError:
    print("FAIL: PyYAML is required to validate instrument contracts", file=sys.stderr)
    raise SystemExit(1)


def main() -> int:
    contract = pathlib.Path(__file__).resolve().parent.parent / "contracts/instrument_api.openapi.yaml"
    doc = yaml.safe_load(contract.read_text(encoding="utf-8"))
    if doc.get("openapi") != "3.1.0":
        print(f"FAIL: expected openapi 3.1.0, got {doc.get('openapi')}", file=sys.stderr)
        return 1
    expected_paths = {
        "/api/v1/instrument/status",
        "/api/v1/instrument/campaign/start",
        "/api/v1/instrument/campaign/stop",
        "/api/v1/instrument/mode",
        "/api/v1/instrument/safety/ack",
        "/api/v1/instrument/safety/bypass",
        "/api/v1/instrument/events",
        "/metrics",
    }
    actual_paths = set(doc.get("paths", {}).keys())
    if not expected_paths.issubset(actual_paths):
        print(f"FAIL: missing paths {expected_paths - actual_paths}", file=sys.stderr)
        return 1
    metrics_ct = (
        doc["paths"]["/metrics"]["get"]["responses"]["200"]["content"]
    )
    if "application/openmetrics-text; version=1.0.0; charset=utf-8" not in metrics_ct:
        print("FAIL: /metrics missing OpenMetrics 1.0 media type", file=sys.stderr)
        return 1
    print("instrument_contracts check ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
