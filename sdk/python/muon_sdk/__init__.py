"""Muon::InstrumentSdk Python package (`ADR-023` §4, `nanobind` `abi3`)."""

from __future__ import annotations

import json
from typing import Any

from ._muon_sdk import (
    ABI_VERSION,
    ClientSession,
    DomainClient as _RawDomainClient,
    InstrumentClient as _RawInstrumentClient,
    InstrumentRuntime as _RawInstrumentRuntime,
    InstrumentRuntimeConfig,
    RawTopicSample,
    RemoteSessionEndpoints,
    SafetyCloseCheck,
    abi_version,
    create_backbone_client_session,
)


class InstrumentRuntime(_RawInstrumentRuntime):
    """Context-managed in-process Muon InstrumentRuntime (`with InstrumentRuntime(cfg) as rt:`)."""

    def __enter__(self) -> "InstrumentRuntime":
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.stop()


class InstrumentClient(_RawInstrumentClient):
    """High-level InstrumentControlService client returning parsed Python dicts alongside JSON."""

    def get_status(self) -> dict[str, Any]:
        return json.loads(self.get_status_json())

    def get_overview(self) -> dict[str, Any]:
        return json.loads(self.get_overview_json())

    def get_capabilities(self) -> dict[str, Any]:
        return json.loads(self.get_capabilities_json())

    def list_actions(self) -> dict[str, Any]:
        return json.loads(self.list_actions_json())

    def list_recipes(self) -> dict[str, Any]:
        return json.loads(self.list_recipes_json())

    def query_journal(self, limit: int = 50) -> dict[str, Any]:
        return json.loads(self.query_journal_json(limit))


class DomainClient(_RawDomainClient):
    """High-level proxy-only domain client returning parsed Python dicts alongside JSON."""

    def get_status(self) -> dict[str, Any]:
        return json.loads(self.get_status_json())

    def get_capabilities(self) -> dict[str, Any]:
        return json.loads(self.get_capabilities_json())


__all__ = [
    "ABI_VERSION",
    "ClientSession",
    "DomainClient",
    "InstrumentClient",
    "InstrumentRuntime",
    "InstrumentRuntimeConfig",
    "RawTopicSample",
    "RemoteSessionEndpoints",
    "SafetyCloseCheck",
    "abi_version",
    "create_backbone_client_session",
]
