"""DDK checks of RefSpec's shared definitions; RefSpec has no DDK dependency, so they run here."""

from __future__ import annotations

import json
from hashlib import sha256
from pathlib import Path

import pytest
from refspec.spicyentities.definitions import load_all_definitions, load_definition
from refspec.spicyentities.keys import CANONICAL_BILL_PATTERN, INVERTED_BILL_DEFINITION


def _codes(report: dict) -> set[str]:
    return {diag["code"] for check in report.get("checks", ()) for diag in check.get("diagnostics", ())}


def _write_json(path: Path, payload: dict) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return path


@pytest.mark.ddk_integration
def test_all_28_shared_definitions_validate_under_ddk_odcs() -> None:
    from ddk.documents import validate_document

    for name, payload in load_all_definitions().items():
        assert not validate_document(payload, "definition"), f"Invalid ODCS definition {name}"


@pytest.mark.ddk_integration
def test_ddk_catalog_flags_bill_key_format_conflict_offline(tmp_path: Path) -> None:
    exact_match = {"vendor": "ddk", "property": "exactMatch", "value": ["urn:example:wikidata:test-bill-match"]}
    canonical = load_definition("bill-id")
    canonical["customProperties"].append(exact_match)
    assert all(prop["property"] != "exactMatch" for prop in INVERTED_BILL_DEFINITION["customProperties"])
    inverted = {
        **INVERTED_BILL_DEFINITION,
        "customProperties": [*INVERTED_BILL_DEFINITION["customProperties"], exact_match],
    }
    _assert_ddk_bill_join_rejected(tmp_path, canonical, inverted, "CATALOG-KEY-FORMAT-CONFLICT")


@pytest.mark.ddk_integration
def test_ddk_catalog_rejects_bill_to_bioguide_join(tmp_path: Path) -> None:
    bioguide = load_definition("bioguide-id")
    # Keep the Bioguide concept and reach DDK's concept check past its pattern gate.
    bioguide.pop("logicalTypeOptions")
    _assert_ddk_bill_join_rejected(
        tmp_path, load_definition("bill-id"), bioguide, "CATALOG-RELATIONSHIP-CONCEPT",
    )


def _assert_ddk_bill_join_rejected(tmp_path: Path, canonical: dict, source_key: dict, expected_code: str) -> None:
    from ddk.catalog import assemble_catalog

    root_a = tmp_path / "catalog_a"
    root_b = tmp_path / "catalog_b"

    _write_json(root_a / "definitions" / "bill-id.json", canonical)
    _write_json(
        root_a / "datasets" / "bills.odcs.json",
        {
            "apiVersion": "v3.2.0",
            "kind": "DataContract",
            "id": "urn:test:bills:contract",
            "version": "1.0.0",
            "name": "Bills",
            "status": "active",
            "schema": [
                {
                    "id": "bills",
                    "name": "bills",
                    "logicalType": "object",
                    "physicalType": "table",
                    "properties": [
                        {
                            "name": "bill_id",
                            "logicalType": "string",
                            "primaryKey": True,
                            "primaryKeyPosition": 1,
                            "logicalTypeOptions": {"pattern": CANONICAL_BILL_PATTERN},
                            "authoritativeDefinitions": [{"type": "definition", "url": "../definitions/bill-id.json"}],
                        }
                    ],
                }
            ],
        },
    )
    _write_json(
        root_a / "catalog" / "product.odps.json",
        {
            "apiVersion": "v1.1.0",
            "kind": "DataProduct",
            "id": "urn:test:bills:product",
            "version": "1.0.0",
            "name": "Bills Product",
            "status": "active",
            "description": {"purpose": "Bills"},
            "outputPorts": [{"name": "bills", "contractId": "urn:test:bills:contract", "version": "1.0.0"}],
        },
    )
    _write_json(
        root_a / "project.ddk.json",
        {
            "specVersion": "0.1",
            "kind": "project",
            "id": "urn:test:bills:project",
            "version": "1.0.0",
            "artifacts": {
                "bills": {
                    "kind": "dataset",
                    "path": "datasets/bills.odcs.json",
                    "object": "bills",
                    "catalogId": "urn:test:bills:dataset:bills",
                    "role": "source_record",
                },
                "bill-id": {"kind": "definition", "path": "definitions/bill-id.json"},
                "prod": {"kind": "product", "path": "catalog/product.odps.json"},
            },
            "requiredChecks": ["core.documents", "core.references", "core.datasets", "core.policies"],
            "catalog": {
                "id": "urn:test:bills:catalog",
                "ports": [{"product": "prod", "direction": "output", "port": "bills", "version": "1.0.0", "dataset": "bills"}],
            },
        },
    )
    _write_json(
        root_a / "catalog" / "metadata.json",
        {"illustrative": True, "sources": [], "versions": [], "representations": [], "releases": [], "selections": []},
    )

    res_a = assemble_catalog(root_a / "project.ddk.json", metadata=root_a / "catalog" / "metadata.json", metadata_adapter="example")
    assert res_a.report["decision"] == "passed", res_a.report
    pin_a = sha256(res_a.artifacts["catalog.lock.json"]).hexdigest()
    out_a = tmp_path / "out_a"
    for rel, body in res_a.artifacts.items():
        (out_a / rel).parent.mkdir(parents=True, exist_ok=True)
        (out_a / rel).write_bytes(body)

    _write_json(root_b / "definitions" / "join-key.json", source_key)
    _write_json(
        root_b / "catalog" / "policy.ddk.json",
        {
            "specVersion": "0.1",
            "kind": "policy",
            "id": "urn:test:actions:policy",
            "version": "1.0.0",
            "rules": [{"id": "strict-concept-joins", "check": "concept-joins", "severity": "error"}],
        },
    )
    _write_json(
        root_b / "datasets" / "actions.odcs.json",
        {
            "apiVersion": "v3.2.0",
            "kind": "DataContract",
            "id": "urn:test:actions:contract",
            "version": "1.0.0",
            "name": "Actions",
            "status": "active",
            "schema": [
                {
                    "id": "actions",
                    "name": "actions",
                    "logicalType": "object",
                    "physicalType": "table",
                    "properties": [
                        {
                            "name": "join_key",
                            "logicalType": "string",
                            "logicalTypeOptions": source_key.get("logicalTypeOptions", {}),
                            "authoritativeDefinitions": [{"type": "definition", "url": "../definitions/join-key.json"}],
                        }
                    ],
                }
            ],
        },
    )
    _write_json(
        root_b / "catalog" / "product.odps.json",
        {
            "apiVersion": "v1.1.0",
            "kind": "DataProduct",
            "id": "urn:test:actions:product",
            "version": "1.0.0",
            "name": "Actions Product",
            "status": "active",
            "description": {"purpose": "Actions"},
            "outputPorts": [{"name": "actions", "contractId": "urn:test:actions:contract", "version": "1.0.0"}],
        },
    )
    _write_json(
        root_b / "project.ddk.json",
        {
            "specVersion": "0.1",
            "kind": "project",
            "id": "urn:test:actions:project",
            "version": "1.0.0",
            "artifacts": {
                "actions": {
                    "kind": "dataset",
                    "path": "datasets/actions.odcs.json",
                    "object": "actions",
                    "catalogId": "urn:test:actions:dataset:actions",
                    "role": "source_record",
                },
                "join-key": {"kind": "definition", "path": "definitions/join-key.json"},
                "policy": {"kind": "policy", "path": "catalog/policy.ddk.json"},
                "prod": {"kind": "product", "path": "catalog/product.odps.json"},
            },
            "requiredChecks": ["core.documents", "core.references", "core.datasets", "core.policies"],
            "catalog": {
                "id": "urn:test:actions:catalog",
                "imports": {"legislative": {"id": "urn:test:bills:catalog", "audience": "local", "lockSha256": pin_a}},
                "ports": [{"product": "prod", "direction": "output", "port": "actions", "version": "1.0.0", "dataset": "actions"}],
                "relationships": [
                    {
                        "id": "urn:test:rel:action-bill",
                        "source": {"dataset": "actions", "paths": [[{"field": "join_key"}]]},
                        "target": {"catalog": "legislative", "dataset": "bills", "paths": [[{"field": "bill_id"}]]},
                        "match": "equal",
                        "cardinality": "many_to_one",
                        "scope": "version_pair",
                        "resolution": "required",
                        "meaning": "Join action to peer bill.",
                        "nulls": "reject",
                    }
                ],
            },
        },
    )
    _write_json(
        root_b / "catalog" / "metadata.json",
        {"illustrative": True, "sources": [], "versions": [], "representations": [], "releases": [], "selections": []},
    )

    mismatched = assemble_catalog(
        root_b / "project.ddk.json",
        metadata=root_b / "catalog" / "metadata.json",
        metadata_adapter="example",
        peer_catalogs={"legislative": out_a},
    )
    assert mismatched.report["decision"] == "failed", mismatched.report
    assert expected_code in _codes(mismatched.report), mismatched.report

