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
        "state/instrument/status",
        "state/instrument/capabilities",
        "state/instrument/overview",
        "state/regime/status",
        "state/domain/hv/status",
        "state/domain/lv/status",
        "state/domain/gas/status",
        "state/domain/env/status",
        "state/domain/vibration/status",
        "state/domain/pose/status",
        "event/instrument/journal",
    }
    actual_topics = set(doc.get("state_topics", {}).keys())
    if not expected_topics.issubset(actual_topics):
        print(f"FAIL: missing StateBus topics {expected_topics - actual_topics}", file=sys.stderr)
        return 1

    # Verify ConditionsBridge v3 integration & CampaignConfig enums against sibling contracts/
    ws_contracts = inst_root.parent / "contracts"
    cond_schemas = ws_contracts / "system/conditions"
    if cond_schemas.is_dir():
        v3_schema_path = cond_schemas / "conditions_db_v3_schema.sql"
        if not v3_schema_path.is_file():
            print("FAIL: contracts/system/conditions/conditions_db_v3_schema.sql missing", file=sys.stderr)
            return 1
        v3_schema = v3_schema_path.read_text(encoding="utf-8")
        for token in (
            "0x4D434E33",
            "cond_station_meta",
            "cond_validity_windows",
            "cond_promotions",
        ):
            if token not in v3_schema:
                print(f"FAIL: conditions_db_v3_schema.sql missing v3 token '{token}'", file=sys.stderr)
                return 1

        bridge_src = (inst_root / "src/conditions_bridge.cc").read_text(encoding="utf-8")
        for legacy_tok in ("CREATE TABLE IF NOT EXISTS conditions_blobs", "CREATE TABLE IF NOT EXISTS conditions_iov"):
            if legacy_tok in bridge_src:
                print(f"FAIL: conditions_bridge.cc still contains legacy v2 DDL '{legacy_tok}'", file=sys.stderr)
                return 1
        for v3_tok in ("SqliteConditionsStoreV3", "ContinuousStreamGate"):
            if v3_tok not in bridge_src:
                print(f"FAIL: conditions_bridge.cc missing v3 token '{v3_tok}'", file=sys.stderr)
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
