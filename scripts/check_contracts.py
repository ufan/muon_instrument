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

    # P2-1: Cross-check ConditionsBridge DDL & CampaignConfig enums against sibling contracts/
    # when running inside the unified workspace.
    inst_root = pathlib.Path(__file__).resolve().parent.parent
    ws_contracts = inst_root.parent / "contracts/system/conditions"
    if ws_contracts.is_dir():
        bridge_src = (inst_root / "src/conditions_bridge.cc").read_text(encoding="utf-8")
        for token in (
            "CREATE TABLE IF NOT EXISTS conditions_blobs",
            "CREATE TABLE IF NOT EXISTS conditions_iov",
            "idx_conditions_iov_lookup_v2",
            "trg_conditions_iov_no_update",
            "trg_conditions_iov_no_delete",
        ):
            if token not in bridge_src:
                print(f"FAIL: conditions_bridge.cc missing canonical DDL token '{token}'", file=sys.stderr)
                return 1
        import json
        enums_doc = json.loads(
            (ws_contracts / "campaign_config_enums.schema.json").read_text(encoding="utf-8")
        )
        cfg_src = (inst_root / "src/campaign_config.cc").read_text(encoding="utf-8")
        for def_name in ("hardware_threshold_policy", "rethreshold_policy", "hot_strip_policy", "microphonics_policy"):
            for val in enums_doc["$defs"][def_name]["enum"]:
                if f'"{val}"' not in cfg_src:
                    print(
                        f"FAIL: instrument/src/campaign_config.cc missing canonical enum value '{val}' ({def_name})",
                        file=sys.stderr,
                    )
                    return 1

    print("instrument_contracts check ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
