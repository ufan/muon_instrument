#!/usr/bin/env python3
"""Validate instrument v3 Backbone contracts, ConditionsBridge DDL, and CampaignConfig enums."""

from __future__ import annotations

import json
import pathlib
import sys

try:
    import yaml
except ImportError:
    print("FAIL: PyYAML is required to validate instrument contracts", file=sys.stderr)
    raise SystemExit(1)


def main() -> int:
    inst_root = pathlib.Path(__file__).resolve().parent.parent
    contract = inst_root / "contracts/station_backbone_services.yaml"
    doc = yaml.safe_load(contract.read_text(encoding="utf-8"))
    if doc.get("contract_version") != 3:
        print(f"FAIL: expected contract_version 3, got {doc.get('contract_version')}", file=sys.stderr)
        return 1

    expected_services = {
        "instrument",
        "station",
        "regime",
        "hv",
        "lv",
        "gas",
        "pose",
        "env",
        "vibration",
        "config",
        "workbench_replay",
    }
    actual_services = set(doc.get("rpc_services", {}).keys())
    if not expected_services.issubset(actual_services):
        print(f"FAIL: missing Backbone RPC services {expected_services - actual_services}", file=sys.stderr)
        return 1

    expected_topics = {
        "instrument/status",
        "instrument/journal",
        "station/capabilities",
        "coordinator/status",
        "station/overview",
        "station/context",
        "regime/status",
        "domains/hv/status",
        "domains/lv/status",
        "domains/gas/status",
        "domains/env/status",
        "domains/vibration/status",
        "domains/pose/status",
    }
    actual_topics = set(doc.get("state_topics", {}).keys())
    if not expected_topics.issubset(actual_topics):
        print(f"FAIL: missing StateBus topics {expected_topics - actual_topics}", file=sys.stderr)
        return 1

    # Verify ConditionsBridge DDL & CampaignConfig enums against sibling contracts/
    ws_contracts = inst_root.parent / "contracts"
    cond_schemas = ws_contracts / "system/conditions"
    if cond_schemas.is_dir():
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

        enums_doc = json.loads(
            (cond_schemas / "campaign_config_enums.schema.json").read_text(encoding="utf-8")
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

    proto_dir = ws_contracts / "proto/muon/v1"
    if proto_dir.is_dir():
        proto_text = "\n".join(
            p.read_text(encoding="utf-8") for p in sorted(proto_dir.glob("*.proto"))
        )
        for msg in (
            "InstrumentStatus",
            "CapabilityDescriptor",
            "ActionCatalogSpec",
            "ListActionsResponse",
            "CoordinatorStatus",
            "StationOverview",
            "ScenarioReplayStatus",
            "RegimeStatus",
            "HvStatus",
            "LvStatus",
            "GasStatus",
            "EnvStatus",
            "VibrationStatus",
            "PoseStatus",
            "DaqStatus",
            "PipelineMetricsSnapshot",
            "PipelineTopologySnapshot",
            "QueryRollupsResponse",
            "StationConfigSnapshot",
            "ReplaySessionSnapshot",
        ):
            if f"message {msg}" not in proto_text:
                print(f"FAIL: sibling contracts proto missing message {msg}", file=sys.stderr)
                return 1

    print("instrument_contracts check ok (v3 Backbone/ContractsProto)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
