# instrument specification index

Entry point for the specification (platform engineering process §2). Index only; content lives in the linked documents.

| Layer | Document |
|---|---|
| Requirements (IDs `FR-NNN`; platform-qualified as `instrument:FR-NNN`) | `doc/requirements.md` |
| Architecture and decisions | `doc/architecture.md` (cross-references `platform/docs/adr/ADR-015`, `ADR-016`, `ADR-017`, `ADR-018`) |
| Behaviour specs (one per capability; changes in `openspec/changes/`) | `openspec/specs/` |
| Contracts | `contracts/instrument_api.openapi.yaml` and system contracts (`muon_contracts`, `ADR-015`, `ADR-018`) |
| Legacy references | see `AGENTS.md` and `platform/docs/legacy_inventory.md` |

Tests name the requirement IDs they cover.
