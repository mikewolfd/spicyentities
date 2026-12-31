"""Tests for `spicyentities.publish_public`: public export, fail-closed privacy audit, and R2 publish."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import boto3
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from moto import mock_aws

from spicyentities import publish_public as pp, resolver_pack
from spicyentities.resolver import DATABASE, SEAL, Resolver
from spicyentities.guards import (
    DISPUTED_HEARING_UEIS,
    EPISODE_END_KINDS,
    RELATIONSHIP_AUDIENCE_RULES,
    REPRESENTATION_HOLDS,
    WITNESS_REVISION_HOLDS,
)


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_src_table(path: Path, table: pa.Table) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return _sha256_file(path)


def _build_synthetic_catalog(
    root: Path,
    *,
    release_id: str = "urn:spicyentities:release:seed-v30:abcdef123456",
    include_publishable_rel: bool = True,
    forbidden_publishable_predicate: str | None = None,
    include_retracted_pub_judgement: bool = False,
    use_canonical_rel_keys: bool = False,
) -> tuple[Path, Path]:
    """Create a realistic DDK-layout compiled catalog containing both publishable and internal rows."""
    cat_dir = root / "catalog"
    data_dir = root / "data"
    cat_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    # Deliberately UNSORTED rows to verify exporter sorts ascending on every table's sortKey.
    people = pa.table(
        {
            "person_id": [
                "person:0000000000000002",
                "person:0000000000000001",
                "person:9999999999999999",  # internal private person
                "person:8888888888888888",  # internal rekinded person (redirected to pub org)
            ],
            "canonical_name": ["Pelosi, Nancy", "Adams, John", "Private Citizen", "ACME Rekinded"],
            "normalized_name": ["nancy pelosi", "john adams", "private citizen", "acme rekinded"],
            "birth_year": pa.array([1940, 1955, 1980, None], type=pa.int32()),
            "primary_role": ["legislator", "lobbyist", "witness", "witness"],
            "status": ["active", "active", "active", "rekinded"],
            "audience": ["publishable", "publishable", "internal_evidence_only", "internal_evidence_only"],
        }
    )

    organizations = pa.table(
        {
            "org_id": [
                "org:0000000000000002",
                "org:0000000000000001",
                "org:9999999999999999",  # internal org
            ],
            "canonical_name": ["Beta Subsidiary LLC", "Alpha Holdings Corp", "Private Family Trust"],
            "org_kind": ["corporation", "corporation", "corporation"],
            "parent_org_id": ["org:0000000000000001", None, None],
            "state": ["CA", "DE", "NV"],
            "country": ["US", "US", "US"],
            "status": ["merged", "active", "active"],
            "audience": ["publishable", "publishable", "internal_evidence_only"],
        }
    )

    # Mirrors real seed-v29 edge case: rekinded person marked audience='publishable' in
    # entity-resolution because its redirect target is a publishable org, while people.parquet
    # still marks person:8888... as internal_evidence_only. Exporter MUST drop it.
    entity_resolution = pa.table(
        {
            "entity_id": [
                "org:0000000000000002",
                "person:0000000000000002",
                "person:0000000000000001",
                "org:0000000000000001",
                "person:8888888888888888",
                "person:9999999999999999",
            ],
            "entity_kind": ["organization", "person", "person", "organization", "person", "person"],
            "status": ["merged", "active", "active", "active", "rekinded", "active"],
            "resolution_status": ["redirected", "current", "current", "current", "rekinded", "current"],
            "current_entity_id": [
                "org:0000000000000001",
                "person:0000000000000002",
                "person:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000001",
                "person:9999999999999999",
            ],
            "successor_entity_ids": pa.array([None, None, None, None, None, None], type=pa.string()),
            "current_successor_entity_ids": pa.array([None, None, None, None, None, None], type=pa.string()),
            "audience": [
                "publishable",
                "publishable",
                "publishable",
                "publishable",
                "publishable",  # tricky rekinded leak if not filtered by pub_entities!
                "internal_evidence_only",
            ],
            "as_of": [date(2026, 12, 6)] * 6,
        }
    )

    person_crosswalk = pa.table(
        {
            "person_id": ["person:0000000000000002", "person:0000000000000001", "person:9999999999999999"],
            "canonical_name": ["Pelosi, Nancy", "Adams, John", "Private Citizen"],
            "status": ["active", "active", "active"],
            "bioguide_id": ["P000197", None, None],
            "lda_lobbyist_id": [None, "10001", None],
            "audience": ["publishable", "publishable", "internal_evidence_only"],
        }
    )

    organization_crosswalk = pa.table(
        {
            "org_id": ["org:0000000000000002", "org:0000000000000001", "org:9999999999999999"],
            "canonical_name": ["Beta Subsidiary LLC", "Alpha Holdings Corp", "Private Family Trust"],
            "org_kind": ["corporation", "corporation", "corporation"],
            "parent_org_id": ["org:0000000000000001", None, None],
            "status": ["merged", "active", "active"],
            "cik": [None, "0000123456", None],
            "lda_registrant_id": ["R-200", "R-100", "R-999"],
            "audience": ["publishable", "publishable", "internal_evidence_only"],
        }
    )

    entity_identifiers = pa.table(
        {
            "entity_kind": [
                "person",
                "person",
                "person",
                "person",
                "person",
                "organization",
                "organization",
                "organization",
                "organization",
            ],
            "source_system": [
                "bioguide",
                "wikidata",
                "lda_lobbyist",
                "ct_witness_appearance",
                "ct_witness_appearance",
                "sec_cik",
                "lda_registrant",
                "lda_registrant",
                "lda_registrant",
            ],
            "source_identifier": [
                "P000197",
                "Q170581",
                "10001",
                "ct:wit:pub-1",
                "ct:wit:priv-9",
                "0000123456",
                "R-100",
                "R-200",
                "R-999",
            ],
            "person_id": [
                "person:0000000000000002",
                "person:0000000000000002",
                "person:0000000000000001",
                "person:0000000000000001",
                "person:9999999999999999",
                None,
                None,
                None,
                None,
            ],
            "org_id": [
                None,
                None,
                None,
                None,
                None,
                "org:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000002",
                "org:9999999999999999",
            ],
            "is_primary": [True, False, True, False, True, True, False, True, True],
            "valid_from": pa.array([None] * 9, type=pa.date32()),
            "valid_through": pa.array([None] * 9, type=pa.date32()),
        }
    )

    entity_labels = pa.table(
        {
            "entity_id": [
                "person:0000000000000002",
                "org:0000000000000001",
                "person:9999999999999999",
            ],
            "label_kind": ["canonical", "canonical", "canonical"],
            "label": ["Pelosi, Nancy", "Alpha Holdings Corp", "Private Citizen"],
            "tenure": ["", "", ""],
            "entity_kind": ["person", "organization", "person"],
            "valid_from": pa.array([None, None, None], type=pa.date32()),
            "valid_through": pa.array([None, None, None], type=pa.date32()),
        }
    )

    entity_lifecycle_events = pa.table(
        {
            "event_id": ["ev:2", "ev:1", "ev:priv"],
            "entity_id": ["org:0000000000000002", "org:0000000000000001", "person:9999999999999999"],
            "entity_kind": ["organization", "organization", "person"],
            "event_kind": ["renamed", "created", "created"],
            "effective_on": [date(2025, 6, 1), date(2020, 1, 1), date(2024, 1, 1)],
            "related_entity_id": ["org:0000000000000001", None, None],
            "evidence": ["seed:test#2", "seed:test#1", "seed:test#priv"],
        }
    )

    entity_redirects = pa.table(
        {
            "superseded_id": ["org:0000000000000002", "person:8888888888888888"],
            "entity_kind": ["organization", "person"],
            "current_id": ["org:0000000000000001", "org:0000000000000001"],
            "reason": ["merged", "rekinded"],
            "since": [date(2026, 1, 1), date(2026, 1, 2)],
        }
    )

    now_ts = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
    judgement_rows: list[dict[str, Any]] = [
        {
            "judgement_id": "j:pub-pos",
            "entity_kind": "person",
            "left_source_system": "bioguide",
            "left_source_identifier": "P000197",
            "right_source_system": "wikidata",
            "right_source_identifier": "Q170581",
            "judgement": "positive",
            "evidence_grade": "official_crosswalk",
            "method_version": "v1",
            "actor": "pipeline",
            "created_at": now_ts,
            "retracted_at": None,
            "rationale": "matched",
            "audience": "publishable",
        },
        {
            "judgement_id": "j:pub-neg",
            "entity_kind": "organization",
            "left_source_system": "sec_cik",
            "left_source_identifier": "0000123456",
            "right_source_system": "lda_registrant",
            "right_source_identifier": "R-200",
            "judgement": "negative",
            "evidence_grade": "adjudicated",
            "method_version": "v1",
            "actor": "reviewer",
            "created_at": now_ts,
            "retracted_at": None,
            "rationale": "distinct",
            "audience": "internal_evidence_only",
        },
        {
            "judgement_id": "j:priv-pos",
            "entity_kind": "person",
            "left_source_system": "ct_witness_appearance",
            "left_source_identifier": "ct:wit:priv-9",
            "right_source_system": "lda_lobbyist",
            "right_source_identifier": "10001",
            "judgement": "positive",
            "evidence_grade": "heuristic",
            "method_version": "v1",
            "actor": "pipeline",
            "created_at": now_ts,
            "retracted_at": None,
            "rationale": "priv",
            "audience": "internal_evidence_only",
        },
    ]
    if include_retracted_pub_judgement:
        judgement_rows.append(
            {
                "judgement_id": "j:pub-pos-retracted",
                "entity_kind": "person",
                "left_source_system": "bioguide",
                "left_source_identifier": "P000197",
                "right_source_system": "wikidata",
                "right_source_identifier": "Q170581",
                "judgement": "positive",
                "evidence_grade": "official_crosswalk",
                "method_version": "v0",
                "actor": "pipeline",
                "created_at": datetime(2026, 12, 4, 12, 0, tzinfo=UTC),
                "retracted_at": now_ts,
                "rationale": "superseded",
                "audience": "publishable",
            }
        )
    ej_schema = pa.schema(
        [
            ("judgement_id", pa.string()),
            ("entity_kind", pa.string()),
            ("left_source_system", pa.string()),
            ("left_source_identifier", pa.string()),
            ("right_source_system", pa.string()),
            ("right_source_identifier", pa.string()),
            ("judgement", pa.string()),
            ("evidence_grade", pa.string()),
            ("method_version", pa.string()),
            ("actor", pa.string()),
            ("created_at", pa.timestamp("us", tz="UTC")),
            ("retracted_at", pa.timestamp("us", tz="UTC")),
            ("rationale", pa.string()),
            ("audience", pa.string()),
        ]
    )
    entity_judgements = pa.Table.from_pylist(judgement_rows, schema=ej_schema)

    rel_rows: list[dict[str, Any]] = []
    if include_publishable_rel:
        from spicyentities.guards import relationship_key as _canonical_rel_key

        rel_type_2 = forbidden_publishable_predicate or "ultimate_parent"
        rk_2 = (
            _canonical_rel_key("lda_registrant", "R-200", rel_type_2, "sec_cik", "0000123456")
            if use_canonical_rel_keys
            else "rk:2"
        )
        rk_1 = (
            _canonical_rel_key("lda_lobbyist", "10001", "lobbyist_at", "lda_registrant", "R-100")
            if use_canonical_rel_keys
            else "rk:1"
        )
        rel_rows.extend(
            [
                {
                    "relationship_key": rk_2,
                    "as_of": date(2026, 12, 6),
                    "relationship_type": rel_type_2,
                    "subject_kind": "organization",
                    "subject_system": "lda_registrant",
                    "subject_identifier": "R-200",
                    "subject_entity_id": "org:0000000000000002",
                    "object_kind": "organization",
                    "object_system": "sec_cik",
                    "object_identifier": "0000123456",
                    "object_entity_id": "org:0000000000000001",
                    "role_detail": "wholly_owned",
                    "valid_from": date(2022, 1, 1),
                    "valid_through": None,
                    "is_current": True,
                    "assumed_open": True,
                    "asserted_by": "sec:ex21",
                    "episode_count": 1,
                    "conflict": False,
                    "audience": "publishable",
                },
                {
                    "relationship_key": rk_1,
                    "as_of": date(2026, 12, 6),
                    "relationship_type": "lobbyist_at",
                    "subject_kind": "person",
                    "subject_system": "lda_lobbyist",
                    "subject_identifier": "10001",
                    "subject_entity_id": "person:0000000000000001",
                    "object_kind": "organization",
                    "object_system": "lda_registrant",
                    "object_identifier": "R-100",
                    "object_entity_id": "org:0000000000000001",
                    "role_detail": "registered_lobbyist",
                    "valid_from": date(2024, 1, 1),
                    "valid_through": None,
                    "is_current": True,
                    "assumed_open": True,
                    "asserted_by": "lda:filing",
                    "episode_count": 3,
                    "conflict": False,
                    "audience": "publishable",
                },
            ]
        )
    # Always include an internal_evidence_only relationship that MUST be dropped
    rel_rows.append(
        {
            "relationship_key": "rk:priv",
            "as_of": date(2026, 12, 6),
            "relationship_type": "employed_by",
            "subject_kind": "person",
            "subject_system": "ct_witness_appearance",
            "subject_identifier": "ct:wit:priv-9",
            "subject_entity_id": "person:9999999999999999",
            "object_kind": "organization",
            "object_system": "lda_registrant",
            "object_identifier": "R-999",
            "object_entity_id": "org:9999999999999999",
            "role_detail": "staff",
            "valid_from": date(2024, 1, 1),
            "valid_through": None,
            "is_current": True,
            "assumed_open": True,
            "asserted_by": "ct:witness_title",
            "episode_count": 1,
            "conflict": False,
            "audience": "internal_evidence_only",
        }
    )
    rel_schema = pa.schema(
        [
            ("relationship_key", pa.string()),
            ("as_of", pa.date32()),
            ("relationship_type", pa.string()),
            ("subject_kind", pa.string()),
            ("subject_system", pa.string()),
            ("subject_identifier", pa.string()),
            ("subject_entity_id", pa.string()),
            ("object_kind", pa.string()),
            ("object_system", pa.string()),
            ("object_identifier", pa.string()),
            ("object_entity_id", pa.string()),
            ("role_detail", pa.string()),
            ("valid_from", pa.date32()),
            ("valid_through", pa.date32()),
            ("is_current", pa.bool_()),
            ("assumed_open", pa.bool_()),
            ("asserted_by", pa.string()),
            ("episode_count", pa.int64()),
            ("conflict", pa.bool_()),
            ("audience", pa.string()),
        ]
    )
    projected_relationships = pa.Table.from_pylist(rel_rows, schema=rel_schema)

    witness_appearance_decisions = pa.table(
        {
            "decision_event_id": ["wd:1", "wd:2", "wd:3"],
            "as_of": [date(2026, 12, 6)] * 3,
            "decision": ["accepted", "rejected", "quarantined"],
            "rule": ["auto_v1", "manual_v1", "hold_v1"],
            "witness_key": ["ct:wit:pub-1", "ct:wit:priv-9", "ct:wit:pub-1"],
            "lda_lobbyist_id": ["10001", None, None],
            "audience": ["publishable", "internal_evidence_only", "internal_evidence_only"],
        }
    )

    # Also plant internal-only tables in the compiled catalog to verify exporter NEVER copies them
    identity_review_events = pa.table(
        {"review_id": ["rev:1"], "person_id": ["person:9999999999999999"], "notes": ["internal quarantine"]}
    )
    ct_witness_appearances = pa.table(
        {"witness_key": ["ct:wit:priv-9"], "raw_name": ["Private Citizen"]}
    )

    tables_to_write = [
        ("linked", "people.parquet", people),
        ("linked", "organizations.parquet", organizations),
        ("answers", "entity-resolution.parquet", entity_resolution),
        ("answers", "person-crosswalk.parquet", person_crosswalk),
        ("answers", "organization-crosswalk.parquet", organization_crosswalk),
        ("linked", "entity-identifiers.parquet", entity_identifiers),
        ("linked", "entity-labels.parquet", entity_labels),
        ("linked", "entity-lifecycle-events.parquet", entity_lifecycle_events),
        ("linked", "entity-redirects.parquet", entity_redirects),
        ("linked", "entity-judgements.parquet", entity_judgements),
        ("answers", "projected-relationships.parquet", projected_relationships),
        ("answers", "witness-appearance-decisions.parquet", witness_appearance_decisions),
        ("linked", "identity-review-events.parquet", identity_review_events),
        ("source", "ct-witness-appearances.parquet", ct_witness_appearances),
    ]

    ddk_versions = []
    for layer, fname, tbl in tables_to_write:
        dest = data_dir / "tables" / layer / fname
        digest = _write_src_table(dest, tbl)
        ddk_versions.append(
            {
                "dataset": f"{layer}/{fname.removesuffix('.parquet')}",
                "reference": {"value": {"sha256": digest}},
            }
        )

    ddk_doc = {
        "releases": [{"id": release_id}],
        "versions": ddk_versions,
    }
    ddk_path = cat_dir / "catalog.ddk.json"
    ddk_path.write_text(json.dumps(ddk_doc, indent=2), encoding="utf-8")
    ddk_sha = _sha256_file(ddk_path)

    lock_doc = {
        "schemaVersion": "1.0",
        "files": [],
        "extensions": {
            "urn:ddk:catalog:output-set": [
                {"path": "catalog.ddk.json", "sha256": ddk_sha},
            ]
        },
    }
    lock_path = cat_dir / "catalog.lock.json"
    lock_path.write_text(json.dumps(lock_doc, indent=2), encoding="utf-8")
    lock_sha = _sha256_file(lock_path)

    (data_dir / "release-summary.json").write_text(
        json.dumps({"releaseId": release_id, "lockSha256": lock_sha}, indent=2),
        encoding="utf-8",
    )
    return cat_dir, data_dir


def test_export_audit_verify_and_duckdb_query(tmp_path: Path) -> None:
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    out_dir = tmp_path / "public_export"

    manifest = pp.export_public_release(cat_dir, out_dir, emit_v2=False, emit_legacy_v1=True)
    assert manifest["schemaVersion"] == "spicyentities.publication.v1"
    assert manifest["releaseId"] == "urn:spicyentities:release:seed-v30:abcdef123456"
    assert manifest["baseUrl"] == "https://data.spicygov.ai/spicyentities"
    assert manifest["prefix"].startswith("releases/seed-v30-")
    assert manifest["privacyAudit"]["passed"] is True
    assert manifest["privacyAudit"]["publishablePeople"] == 2
    assert manifest["privacyAudit"]["publishableOrganizations"] == 2
    assert manifest["privacyAudit"]["publishableRelationships"] == 2
    assert manifest["privacyAudit"]["publishableSearchEntities"] == 4
    assert manifest["privacyAudit"]["searchEntitiesAudited"] is True
    assert manifest["privacyAudit"]["internalRowsDropped"] > 0
    assert "52 U.S.C. 30111(a)(4)" in manifest["statutoryNotice"]
    assert "5 U.S.C. 13107" in manifest["statutoryNotice"]
    assert len(manifest["duckdbExamples"]) >= 4

    # Verify additive Ring-1 entity-centric searchEntities pack metadata, ZSTD-3, sort order, and dataset.json
    se = manifest["searchEntities"]
    assert se["collection"] == "spicy_entities"
    assert se["audience"] == "publishable"
    assert se["compression"] == "zstd"
    assert se["compressionLevel"] == 3
    assert se["writePageIndex"] is True
    assert se["sortKey"] == ["source_id", "member_key"]
    assert se["keyEncoding"] == {
        "organizations": "raw",
        "people": "raw",
    }
    assert se["sources"] == [
        "organizations",
        "people",
    ]
    assert se["rows"] == 4
    assert se["rowsBySource"] == {
        "entity_identifiers": 0,
        "entity_labels": 0,
        "entity_redirects": 0,
        "organizations": 2,
        "people": 2,
    }
    assert se["buildStats"] == {"droppedOverlongKeys": 0, "droppedInvalidRows": 0, "dedupedRows": 0}
    se_pq_path = out_dir / se["path"]
    assert se_pq_path.is_file()
    assert se_pq_path.name == f"part-{se['sha256'][:12]}.parquet"
    assert se["sha256"] == _sha256_file(se_pq_path)
    assert se["bytes"] == se_pq_path.stat().st_size
    se_pf = pq.ParquetFile(se_pq_path)
    assert se_pf.metadata.num_row_groups == se["rowGroups"] >= 1
    se_rg0 = se_pf.metadata.row_group(0)
    for col_i in range(se_rg0.num_columns):
        c_meta = se_rg0.column(col_i)
        assert c_meta.compression == "ZSTD"
        assert c_meta.has_column_index is True
        assert c_meta.has_offset_index is True
    se_tbl = pq.read_table(se_pq_path)
    assert se_tbl.column_names == pp.SEARCH_ENTITIES_SCHEMA.names
    se_rows = se_tbl.to_pylist()
    by_source: dict[str, list[dict[str, Any]]] = {}
    for row in se_rows:
        by_source.setdefault(row["source_id"], []).append(row)
    assert set(by_source) == {"organizations", "people"}
    assert [r["member_key"] for r in by_source["organizations"]] == [
        "org:0000000000000001",
        "org:0000000000000002",
    ]
    assert [r["member_key"] for r in by_source["people"]] == [
        "person:0000000000000001",
        "person:0000000000000002",
    ]
    assert all(r["entity_id"] in r["identifiers"] for r in se_rows)

    # Canonical organizations & people carry enriched external identifiers and clean titles
    org1 = by_source["organizations"][0]
    assert org1["title"] == "Alpha Holdings Corp"
    assert org1["entity_kinds"] == ["organization"]
    assert org1["org_kinds"] == ["corporation"]
    assert org1["states"] == ["DE"]
    assert "sec_cik:0000123456" in org1["identifiers"]
    assert "0000123456" in org1["identifiers"]
    assert "sec_cik" in org1["identifier_schemes"]
    assert org1["label"] is None

    ppl2 = by_source["people"][1]
    assert ppl2["title"] == "Pelosi, Nancy"
    assert ppl2["entity_kinds"] == ["person"]
    assert ppl2["org_kinds"] == ["legislator"]
    assert ppl2["states"] == []
    assert "bioguide:P000197" in ppl2["identifiers"]
    assert "P000197" in ppl2["identifiers"]
    assert "bioguide" in ppl2["identifier_schemes"]
    assert "entity_labels" not in by_source
    assert "entity_identifiers" not in by_source
    assert "entity_redirects" not in by_source

    dm = se["datasetManifest"]
    dm_path = out_dir / dm["path"]
    assert dm_path.is_file()
    assert dm["sha256"] == _sha256_file(dm_path)
    assert dm["bytes"] == dm_path.stat().st_size
    dm_doc = json.loads(dm_path.read_text(encoding="utf-8"))
    assert dm_doc["text_storage"] == "source"
    assert dm_doc["input"]["parquet"] == se["url"]
    assert dm_doc["release_id"] == manifest["releaseId"]
    assert dm_doc["fields"]["title"] == "title"
    assert dm_doc["fields"]["text"] == ["summary", "body"]
    assert dm_doc["fields"]["identifiers"] == "identifiers"
    assert set(dm_doc["fields"]["labels"]) == {"entity_kinds", "org_kinds", "states", "identifier_schemes"}

    # Verify manifest tables, exact counts, ZSTD compression, stats, and ascending sort
    assert set(manifest["tables"]) == set(pp.ALLOWED_PUBLIC_TABLE_NAMES)
    expected_rows = {
        "people": 2,
        "organizations": 2,
        "entity_resolution": 4,  # 5th rekinded internal person & 6th internal person dropped!
        "person_crosswalk": 2,
        "organization_crosswalk": 2,
        "entity_identifiers": 7,
        "entity_labels": 2,
        "entity_lifecycle_events": 2,
        "entity_redirects": 1,  # rekinded internal->pub redirect dropped!
        "entity_judgements": 1,  # negative and internal judgements dropped!
        "projected_relationships": 2,
        "witness_appearance_decisions": 1,  # rejected and quarantined dropped!
    }
    for name, want_rows in expected_rows.items():
        entry = manifest["tables"][name]
        assert entry["rows"] == want_rows, f"{name}: got {entry['rows']}, want {want_rows}"
        assert entry["audience"] == "publishable"
        pq_path = out_dir / entry["path"]
        assert pq_path.is_file()
        assert entry["sha256"] == _sha256_file(pq_path)
        assert entry["bytes"] == pq_path.stat().st_size

        pf = pq.ParquetFile(pq_path)
        assert pf.metadata.num_row_groups == entry["rowGroups"] >= 1
        rg0 = pf.metadata.row_group(0)
        for col_i in range(rg0.num_columns):
            assert rg0.column(col_i).compression == "ZSTD"
        sort_col = entry["sortKey"][0]
        c_idx = pf.schema_arrow.names.index(sort_col)
        assert rg0.column(c_idx).is_stats_set
        assert rg0.column(c_idx).statistics.has_min_max

    # Forbidden internal tables must NOT be exported
    exported_stems = {p.stem for p in out_dir.rglob("*.parquet")}
    assert "identity_review_events" not in exported_stems
    assert "ct_witness_appearances" not in exported_stems

    # Check exact sorted order on people & projected_relationships
    people_ids = pq.read_table(out_dir / manifest["tables"]["people"]["path"])["person_id"].to_pylist()
    assert people_ids == ["person:0000000000000001", "person:0000000000000002"]

    rel_tbl = pq.read_table(out_dir / manifest["tables"]["projected_relationships"]["path"])
    assert rel_tbl["subject_entity_id"].to_pylist() == ["org:0000000000000002", "person:0000000000000001"]

    # verify_export_dir passes cleanly
    verified = pp.verify_export_dir(out_dir)
    assert verified["audit"]["passed"] is True

    # Run DuckDB SQL examples adapted to local exported files to ensure SQL validity
    local_root = (out_dir / manifest["prefix"]).as_posix()
    remote_root = f"{manifest['baseUrl']}/{manifest['prefix']}"
    con = duckdb.connect()
    try:
        for example in manifest["duckdbExamples"]:
            local_sql = example["sql"].replace(remote_root, local_root)
            con.execute(local_sql).fetchall()
        # Bioguide lookup example specifically resolves Pelosi, Nancy!
        bioguide_sql = manifest["duckdbExamples"][1]["sql"].replace(remote_root, local_root)
        rows = con.execute(bioguide_sql).fetchall()
        assert rows == [("P000197", "person:0000000000000002", "person:0000000000000002", "Pelosi, Nancy")]
    finally:
        con.close()


def test_zero_row_relationships_export_and_audit(tmp_path: Path) -> None:
    """Zero-row projected_relationships (as in seed-v29) must export and audit cleanly."""
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled", include_publishable_rel=False)
    out_dir = tmp_path / "public_export"
    manifest = pp.export_public_release(cat_dir, out_dir)
    assert manifest["tables"]["projected_relationships"]["rows"] == 0
    assert manifest["privacyAudit"]["publishableRelationships"] == 0
    assert pp.verify_export_dir(out_dir)["audit"]["passed"] is True


def test_row_group_size_32k_and_sorted_range_pruning(tmp_path: Path) -> None:
    """Tables with >32,768 rows produce multiple sorted 32,768-row groups with disjoint min/max stats."""
    n = 40_000
    # Reverse order input so we verify sorting before chunking into row groups
    ids = [f"org:{i:016d}" for i in reversed(range(n))]
    tbl = pa.table(
        {
            "org_id": ids,
            "canonical_name": [f"Org {i}" for i in reversed(range(n))],
            "audience": ["publishable"] * n,
        }
    )
    dest = tmp_path / "organizations.parquet"
    keys, rgs = pp._write_optimized_parquet(tbl, dest, ("org_id",))
    assert keys == ("org_id",)
    assert rgs == 2

    pf = pq.ParquetFile(dest)
    assert pf.metadata.row_group(0).num_rows == pp.PARQUET_ROW_GROUP_SIZE
    assert pf.metadata.row_group(1).num_rows == n - pp.PARQUET_ROW_GROUP_SIZE
    rg0_stats = pf.metadata.row_group(0).column(0).statistics
    rg1_stats = pf.metadata.row_group(1).column(0).statistics
    assert rg0_stats.max < rg1_stats.min  # strictly partitioned ranges for HTTP Range pruning!


def test_verify_compiled_catalog_rejects_tampered_digest(tmp_path: Path) -> None:
    cat_dir, data_dir = _build_synthetic_catalog(tmp_path / "compiled")

    # Wrong expected_lock_sha256 fails
    with pytest.raises(ValueError, match="catalog.lock.json SHA-256"):
        pp.verify_compiled_catalog(cat_dir, expected_lock_sha256="0" * 64)

    # Tampered source Parquet file fails SHA-256 verification against catalog.ddk.json
    p_path = data_dir / "tables" / "linked" / "people.parquet"
    p_path.write_bytes(p_path.read_bytes() + b"corrupt")
    with pytest.raises(ValueError, match="SHA-256"):
        pp.verify_compiled_catalog(cat_dir)


def test_export_fails_closed_if_catalog_marks_forbidden_predicate_publishable(tmp_path: Path) -> None:
    cat_dir, _ = _build_synthetic_catalog(
        tmp_path / "compiled",
        forbidden_publishable_predicate="contributed_to",
    )
    out_dir = tmp_path / "public_export"
    with pytest.raises(pp.PrivacyAuditError, match="contributed_to"):
        pp.export_public_release(cat_dir, out_dir)
    # Fail-closed: neither publication.v2.json nor publication.v1.json may be written when audit fails!
    assert not (out_dir / "publication.v1.json").exists()
    assert not (out_dir / "publication.v2.json").exists()
    assert not (out_dir / pp.COVERAGE_LEDGER_FILENAME).exists()


# ---------------------------------------------------------------------------
# Negative privacy & statutory leak tests (EVERY case MUST raise PrivacyAuditError)
# ---------------------------------------------------------------------------


def _fresh_release_dir(tmp_path: Path) -> tuple[Path, Path]:
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    out_dir = tmp_path / "public_export"
    manifest = pp.export_public_release(cat_dir, out_dir, emit_v2=False, emit_legacy_v1=True)
    return out_dir, out_dir / manifest["prefix"]


def test_audit_rejects_planted_internal_organization_row(tmp_path: Path) -> None:
    _, rel_dir = _fresh_release_dir(tmp_path)
    org_path = rel_dir / "organizations.parquet"
    tbl = pq.read_table(org_path)
    leak = pa.table(
        {
            "org_id": ["org:9999999999999999"],
            "canonical_name": ["Leaked Private Org"],
            "org_kind": ["corporation"],
            "parent_org_id": pa.array([None], type=pa.string()),
            "state": ["NV"],
            "country": ["US"],
            "status": ["active"],
            "audience": ["internal_evidence_only"],
        }
    )
    pp._write_optimized_parquet(pa.concat_tables([tbl, leak]), org_path, ("org_id",))
    with pytest.raises(pp.PrivacyAuditError, match="audience != 'publishable'"):
        pp.audit_export_dir(rel_dir)


def test_audit_rejects_entity_identifier_referencing_internal_entity(tmp_path: Path) -> None:
    _, rel_dir = _fresh_release_dir(tmp_path)
    id_path = rel_dir / "entity_identifiers.parquet"
    tbl = pq.read_table(id_path)
    leak = pa.table(
        {
            "entity_kind": ["person"],
            "source_system": ["ct_witness_appearance"],
            "source_identifier": ["ct:wit:priv-9"],
            "person_id": ["person:9999999999999999"],
            "org_id": pa.array([None], type=pa.string()),
            "is_primary": [True],
            "valid_from": pa.array([None], type=pa.date32()),
            "valid_through": pa.array([None], type=pa.date32()),
        }
    )
    pp._write_optimized_parquet(
        pa.concat_tables([tbl, leak]),
        id_path,
        pp.PUBLIC_TABLE_MAP["entity_identifiers"].sort_keys,
    )
    with pytest.raises(pp.PrivacyAuditError, match="outside publishable set"):
        pp.audit_export_dir(rel_dir)


@pytest.mark.parametrize(
    ("table_name", "expected_match"),
    [
        ("projected_relationships", "outside publishable set"),
        ("entity_relationships", "Forbidden internal/quarantine table"),
    ],
)
def test_audit_rejects_relationship_referencing_internal_entity(
    tmp_path: Path, table_name: str, expected_match: str
) -> None:
    _, rel_dir = _fresh_release_dir(tmp_path)
    rel_path = rel_dir / f"{table_name}.parquet"
    base = pq.read_table(rel_dir / "projected_relationships.parquet")
    row = base.slice(0, 1).to_pylist()[0]
    row["relationship_key"] = "rk:leaked"
    row["subject_entity_id"] = "person:9999999999999999"
    leaked_tbl = pa.concat_tables([base, pa.Table.from_pylist([row], schema=base.schema)])
    pp._write_optimized_parquet(
        leaked_tbl,
        rel_path,
        pp.PUBLIC_TABLE_MAP["projected_relationships"].sort_keys,
    )
    with pytest.raises(pp.PrivacyAuditError, match=expected_match):
        pp.audit_export_dir(rel_dir)


@pytest.mark.parametrize(
    ("bad_field", "bad_value", "match"),
    [
        ("relationship_type", "contributed_to", "contributed_to"),
        ("relationship_type", "financial_disclosure_asset", "financial_disclosure_asset"),
        ("relationship_type", "insider_other_role_of", "insider_other_role_of"),
        ("relationship_type", "former_insider_role_of", "former_insider_role_of"),
        ("asserted_by", "fec:itcont", "fec:itcont"),
        ("asserted_by", "dime:donor_2024", "dime:donor_2024"),
        ("asserted_by", "oge:financial_disclosure", "oge:financial_disclosure"),
    ],
)
def test_audit_rejects_statutorily_forbidden_relationship(
    tmp_path: Path, bad_field: str, bad_value: str, match: str
) -> None:
    assert pp.ALLOWED_RELATIONSHIP_TYPES == frozenset(RELATIONSHIP_AUDIENCE_RULES)
    assert {"committee_member", "appointed_to"} <= pp.ALLOWED_RELATIONSHIP_TYPES
    assert "insider_other_role_of" not in pp.ALLOWED_RELATIONSHIP_TYPES
    assert "former_insider_role_of" not in pp.ALLOWED_RELATIONSHIP_TYPES

    _, rel_dir = _fresh_release_dir(tmp_path)
    rel_path = rel_dir / "projected_relationships.parquet"
    base = pq.read_table(rel_path)
    row = base.slice(0, 1).to_pylist()[0]
    row["relationship_key"] = "rk:forbidden"
    row[bad_field] = bad_value
    leaked_tbl = pa.concat_tables([base, pa.Table.from_pylist([row], schema=base.schema)])
    pp._write_optimized_parquet(
        leaked_tbl,
        rel_path,
        pp.PUBLIC_TABLE_MAP["projected_relationships"].sort_keys,
    )
    with pytest.raises(pp.PrivacyAuditError, match=re.escape(match)):
        pp.audit_export_dir(rel_dir)


def test_audit_rejects_mixed_case_fec_person_mention_relationship(tmp_path: Path) -> None:
    _, rel_dir = _fresh_release_dir(tmp_path)
    rel_path = rel_dir / "projected_relationships.parquet"
    base = pq.read_table(rel_path)
    row = base.slice(0, 1).to_pylist()[0]
    row["relationship_key"] = "rk:fec-case"
    row["asserted_by"] = "FEC:candidate-master"
    row["subject_system"] = "person_mention"
    leaked_tbl = pa.concat_tables([base, pa.Table.from_pylist([row], schema=base.schema)])
    pp._write_optimized_parquet(
        leaked_tbl,
        rel_path,
        pp.PUBLIC_TABLE_MAP["projected_relationships"].sort_keys,
    )
    with pytest.raises(pp.PrivacyAuditError, match=re.escape("52 U.S.C. 30111(a)(4)")):
        pp.audit_export_dir(rel_dir)


def test_export_drops_and_audit_rejects_retracted_publishable_judgement(tmp_path: Path) -> None:
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled", include_retracted_pub_judgement=True)
    out_dir = tmp_path / "public_export"
    manifest = pp.export_public_release(cat_dir, out_dir)
    rel_dir = out_dir / manifest["prefix"]
    ej_path = rel_dir / "entity_judgements.parquet"
    exported = pq.read_table(ej_path)
    assert exported.num_rows == 1
    assert exported["judgement_id"].to_pylist() == ["j:pub-pos"]
    assert exported["retracted_at"].to_pylist() == [None]

    # Planting a retracted publishable positive judgement directly into the export fails audit_export_dir().
    retracted_row = exported.slice(0, 1).to_pylist()[0]
    retracted_row["judgement_id"] = "j:planted-retracted"
    retracted_row["retracted_at"] = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
    pp._write_optimized_parquet(
        pa.concat_tables([exported, pa.Table.from_pylist([retracted_row], schema=exported.schema)]),
        ej_path,
        pp.PUBLIC_TABLE_MAP["entity_judgements"].sort_keys,
    )
    with pytest.raises(pp.PrivacyAuditError, match="retracted judgement"):
        pp.audit_export_dir(rel_dir)


def test_verify_compiled_catalog_fails_closed_when_table_digest_pin_missing(tmp_path: Path) -> None:
    cat_dir, data_dir = _build_synthetic_catalog(tmp_path / "compiled")
    ddk_path = cat_dir / "catalog.ddk.json"
    ddk_doc = json.loads(ddk_path.read_text(encoding="utf-8"))
    ddk_doc["versions"] = [v for v in ddk_doc["versions"] if v["dataset"] != "linked/people"]
    ddk_path.write_text(json.dumps(ddk_doc, indent=2), encoding="utf-8")
    ddk_sha = _sha256_file(ddk_path)

    lock_path = cat_dir / "catalog.lock.json"
    lock_doc = json.loads(lock_path.read_text(encoding="utf-8"))
    lock_doc["extensions"]["urn:ddk:catalog:output-set"][0]["sha256"] = ddk_sha
    lock_path.write_text(json.dumps(lock_doc, indent=2), encoding="utf-8")
    lock_sha = _sha256_file(lock_path)

    summary_path = data_dir / "release-summary.json"
    summary_doc = json.loads(summary_path.read_text(encoding="utf-8"))
    summary_doc["lockSha256"] = lock_sha
    summary_path.write_text(json.dumps(summary_doc, indent=2), encoding="utf-8")

    with pytest.raises(ValueError, match="no pinned SHA-256 digest"):
        pp.verify_compiled_catalog(cat_dir)


def test_verify_export_dir_rejects_missing_required_table(tmp_path: Path) -> None:
    out_dir, rel_dir = _fresh_release_dir(tmp_path)
    manifest_path = out_dir / "publication.v1.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["tables"].pop("entity_judgements")
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    (rel_dir / "entity_judgements.parquet").unlink()

    with pytest.raises(ValueError, match="missing required public table.*entity_judgements"):
        pp.verify_export_dir(out_dir)


@pytest.mark.parametrize("bad_rel_segment", ["..", "."])
def test_publish_export_to_r2_rejects_dot_traversal_segments_in_entry_path(
    tmp_path: Path, bad_rel_segment: str
) -> None:
    out_dir, _ = _fresh_release_dir(tmp_path)
    manifest_path = out_dir / "publication.v1.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    prefix = manifest["prefix"]
    if bad_rel_segment == "..":
        manifest["tables"]["people"]["path"] = f"{prefix}/../{prefix}/people.parquet"
    else:
        manifest["tables"]["people"]["path"] = f"{prefix}/./people.parquet"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    with pytest.raises(ValueError, match="unsafe path"):
        pp.publish_export_to_r2(out_dir, client=None, bucket="b", prefix="spicyentities", dry_run=True)


def test_audit_rejects_negative_judgement_and_orphan_judgement(tmp_path: Path) -> None:
    _, rel_dir = _fresh_release_dir(tmp_path)
    ej_path = rel_dir / "entity_judgements.parquet"
    base = pq.read_table(ej_path)

    # Plant a negative judgement marked audience='publishable'
    neg_row = base.slice(0, 1).to_pylist()[0]
    neg_row["judgement_id"] = "j:leaked-neg"
    neg_row["judgement"] = "negative"
    pp._write_optimized_parquet(
        pa.concat_tables([base, pa.Table.from_pylist([neg_row], schema=base.schema)]),
        ej_path,
        pp.PUBLIC_TABLE_MAP["entity_judgements"].sort_keys,
    )
    with pytest.raises(pp.PrivacyAuditError, match="non-positive judgement"):
        pp.audit_export_dir(rel_dir)

    # Plant a positive judgement pointing to an internal identifier not in entity_identifiers
    orphan_row = base.slice(0, 1).to_pylist()[0]
    orphan_row["judgement_id"] = "j:orphan"
    orphan_row["right_source_identifier"] = "INTERNAL-ONLY-ID"
    pp._write_optimized_parquet(
        pa.concat_tables([base, pa.Table.from_pylist([orphan_row], schema=base.schema)]),
        ej_path,
        pp.PUBLIC_TABLE_MAP["entity_judgements"].sort_keys,
    )
    with pytest.raises(pp.PrivacyAuditError, match="not in exported publishable entity_identifiers"):
        pp.audit_export_dir(rel_dir)


@pytest.mark.parametrize(
    "forbidden_filename",
    [
        "identity_review_events.parquet",
        "ct_witness_appearances.parquet",
        "quarantine_witnesses.parquet",
    ],
)
def test_audit_and_verify_reject_forbidden_internal_tables(tmp_path: Path, forbidden_filename: str) -> None:
    out_dir, rel_dir = _fresh_release_dir(tmp_path)
    pq.write_table(pa.table({"x": [1]}), rel_dir / forbidden_filename)
    with pytest.raises(pp.PrivacyAuditError, match="Forbidden internal/quarantine table"):
        pp.audit_export_dir(rel_dir)
    with pytest.raises(pp.PrivacyAuditError, match="Forbidden internal/quarantine table"):
        pp.verify_export_dir(out_dir)


def test_audit_rejects_unsorted_and_non_zstd_parquet(tmp_path: Path) -> None:
    _, rel_dir = _fresh_release_dir(tmp_path)
    people_path = rel_dir / "people.parquet"
    tbl = pq.read_table(people_path)

    # Reverse row order -> fails sort check
    unsorted = tbl.take([1, 0])
    pq.write_table(unsorted, people_path, compression="zstd", compression_level=6, write_statistics=True)
    with pytest.raises(pp.PrivacyAuditError, match="not sorted ascending"):
        pp.audit_export_dir(rel_dir)

    # Write sorted but with snappy compression -> fails ZSTD check
    pq.write_table(tbl, people_path, compression="snappy", write_statistics=True)
    with pytest.raises(pp.PrivacyAuditError, match="expected ZSTD"):
        pp.audit_export_dir(rel_dir)


# ---------------------------------------------------------------------------
# R2 prefix safety, moto[s3] atomic publish, idempotency, dry-run, and CLI
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_prefix",
    [
        "",
        "   ",
        "/",
        ".",
        "generations",
        "generations/",
        "spicy-regs",
        "spicyentities/../generations",
        "/spicyentities/./staging",
    ],
)
def test_validate_r2_prefix_rejects_unsafe_prefixes(bad_prefix: str) -> None:
    with pytest.raises(ValueError):
        pp.validate_r2_prefix(bad_prefix)


def test_validate_r2_prefix_accepts_spicyentities_prefixes() -> None:
    assert pp.validate_r2_prefix("spicyentities") == "spicyentities"
    assert pp.validate_r2_prefix("/spicyentities/") == "spicyentities"
    assert pp.validate_r2_prefix("spicyentities/canary/") == "spicyentities/canary"


def test_publication_urls_must_point_to_the_uploaded_objects(tmp_path: Path) -> None:
    cat, _ = _build_synthetic_catalog(tmp_path / "compiled")
    out = tmp_path / "export"
    manifest = pp.export_public_release(cat, out, emit_v2=False, emit_legacy_v1=True)
    with pytest.raises(ValueError, match="public URL"):
        pp.publish_export_to_r2(out, client=None, bucket="b", prefix="spicyentities/alternate", dry_run=True)
    for entry in (manifest["tables"]["people"], manifest["searchEntities"], manifest["searchEntities"]["datasetManifest"]):
        expected = entry["url"]
        entry["url"] = expected.replace("/releases/", "/alternate/releases/")
        (out / "publication.v1.json").write_text(json.dumps(manifest))
        with pytest.raises(ValueError, match="public URL"):
            pp.publish_export_to_r2(out, client=None, bucket="b", dry_run=True)
        entry["url"] = expected


def test_make_r2_client_configures_s3v4_and_when_required_checksums() -> None:
    client = pp.make_r2_client(
        "https://example.r2.cloudflarestorage.com",
        access_key_id="test-key",
        secret_access_key="test-secret",
    )
    cfg = client._client_config
    assert cfg.signature_version == "s3v4"
    assert cfg.request_checksum_calculation == "when_required"
    assert cfg.response_checksum_validation == "when_required"


@mock_aws
def test_moto_r2_publish_ordering_idempotency_and_sibling_isolation(tmp_path: Path) -> None:
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    out_dir = tmp_path / "public_export"
    manifest = pp.export_public_release(cat_dir, out_dir, emit_v2=False, emit_legacy_v1=True)

    bucket = "spicygov-public-data"
    s3 = boto3.client(
        "s3",
        region_name="us-east-1",
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
    )
    s3.create_bucket(Bucket=bucket)

    # Plant sibling spicy-regs objects at bucket root / generations/ that MUST remain untouched
    s3.put_object(Bucket=bucket, Key="publication.v2.json", Body=b'{"product":"spicy-regs"}')
    s3.put_object(Bucket=bucket, Key="generations/spicy-regs/keep.parquet", Body=b"PAR1-keep")

    # Refuse unsafe prefixes even with valid export_dir
    with pytest.raises(ValueError, match="spicyentities"):
        pp.publish_export_to_r2(out_dir, client=s3, bucket=bucket, prefix="generations/")
    with pytest.raises(ValueError, match="empty"):
        pp.publish_export_to_r2(out_dir, client=s3, bucket=bucket, prefix="")

    # Dry-run makes ZERO S3 calls (works with client=None)
    dry = pp.publish_export_to_r2(out_dir, client=None, bucket=bucket, prefix="spicyentities", dry_run=True)
    assert dry["dryRun"] is True
    assert len(dry["plannedParquetKeys"]) == len(pp.PUBLIC_TABLES) + 1
    assert all(k.startswith(f"spicyentities/{manifest['prefix']}/") for k in dry["plannedParquetKeys"])
    assert any(f"/{pp.SEARCH_ENTITIES_DIR}/part-" in k for k in dry["plannedParquetKeys"])
    assert dry["plannedDatasetManifestKey"] == f"spicyentities/{manifest['searchEntities']['datasetManifest']['path']}"
    assert dry["plannedManifestKey"] == "spicyentities/publication.v1.json"
    pack = dry["resolver"]
    assert pack["publicationSha256"] == _sha256_file(out_dir / "publication.v1.json")
    assert pack["releaseId"] == manifest["releaseId"]
    assert pack["challenge"]["unlabeled"] > 0
    assert pack["prefix"] == f"spicyentities/{manifest['prefix']}/resolver/{pack['sealSha256']}"
    pack_keys = [f"{pack['prefix']}/{filename}" for filename in (DATABASE, SEAL)]

    with pytest.raises(ValueError, match="Publication changed"):
        pp.publish_export_to_r2(out_dir, client=None, bucket=bucket, dry_run=True, expected_manifest_sha256="0" * 64)

    # Spy on put_object call order
    put_order: list[str] = []
    orig_put = s3.put_object

    def spy_put_object(**kwargs: Any) -> Any:
        put_order.append(kwargs["Key"])
        return orig_put(**kwargs)

    s3.put_object = spy_put_object  # type: ignore[method-assign]

    res1 = pp.publish_export_to_r2(out_dir, client=s3, bucket=bucket, prefix="spicyentities")
    assert res1["dryRun"] is False
    assert res1["skipped"] == []
    assert res1["resolver"] == pack
    assert len(res1["uploaded"]) == len(pp.PUBLIC_TABLES) + 3 + len(pack_keys)

    # CRITICAL: EVERY immutable release file MUST be uploaded BEFORE publication.v1.json!
    assert put_order[-1] == "spicyentities/publication.v1.json"
    immutable_puts = put_order[:-1]
    assert len(immutable_puts) == len(pp.PUBLIC_TABLES) + 2 + len(pack_keys)
    assert immutable_puts[-2:] == pack_keys
    parquet_puts = [k for k in immutable_puts if k.endswith(".parquet")]
    dataset_json_puts = [k for k in immutable_puts if k.endswith("/dataset.json")]
    assert len(parquet_puts) == len(pp.PUBLIC_TABLES) + 1
    assert len(dataset_json_puts) == 1
    assert all(k.startswith("spicyentities/releases/") for k in immutable_puts)

    # Verify Cache-Control, Content-Type, and Metadata on uploaded objects
    for pq_key in parquet_puts:
        head = s3.head_object(Bucket=bucket, Key=pq_key)
        assert head["CacheControl"] == pp.CACHE_CONTROL_IMMUTABLE
        assert head["ContentType"] == "application/vnd.apache.parquet"
        assert head["Metadata"]["audience"] == "publishable"
        assert head["Metadata"]["release-id"] == manifest["releaseId"]

    dm_head = s3.head_object(Bucket=bucket, Key=dataset_json_puts[0])
    assert dm_head["CacheControl"] == pp.CACHE_CONTROL_IMMUTABLE
    assert dm_head["ContentType"] == "application/json"
    assert dm_head["Metadata"]["audience"] == "publishable"

    m_head = s3.head_object(Bucket=bucket, Key="spicyentities/publication.v1.json")
    assert pp.CACHE_CONTROL_MANIFEST == "no-store"
    assert m_head["CacheControl"] == pp.CACHE_CONTROL_MANIFEST
    assert m_head["ContentType"] == "application/json"
    uploaded_manifest = json.loads(
        s3.get_object(Bucket=bucket, Key="spicyentities/publication.v1.json")["Body"].read()
    )
    assert uploaded_manifest == manifest
    assert m_head["Metadata"]["resolver-seal-sha256"] == pack["sealSha256"]
    downloaded = tmp_path / "download"
    downloaded.mkdir()
    for key in pack_keys:
        obj = s3.get_object(Bucket=bucket, Key=key)
        assert obj["CacheControl"] == pp.CACHE_CONTROL_IMMUTABLE
        assert obj["Metadata"]["audience"] == "publishable"
        (downloaded / Path(key).name).write_bytes(obj["Body"].read())
    with Resolver(downloaded, seal_sha256=pack["sealSha256"]) as reader:
        assert reader.publication_sha256 == _sha256_file(out_dir / "publication.v1.json")
        assert reader.resolve(source_system="bioguide", source_identifier="P000197")["verdict"] == "MATCH"
        assert reader.resolve(source_system="entity_id", source_identifier="person:9999999999999999")["verdict"] == "ABSTAIN"

    # Second idempotent publish MUST skip all immutable release files and only refresh manifest
    put_order.clear()
    res2 = pp.publish_export_to_r2(out_dir, client=s3, bucket=bucket, prefix="spicyentities",
                                   expected_manifest_etag=m_head["ETag"])
    assert sorted(res2["skipped"]) == sorted(immutable_puts)
    assert res2["uploaded"] == ["spicyentities/publication.v1.json"]
    assert put_order == ["spicyentities/publication.v1.json"]

    # A competing publish since preflight must leave the manifest selected by the other writer intact.
    from botocore.exceptions import ClientError

    with pytest.raises(ClientError) as exc:
        pp.publish_export_to_r2(out_dir, client=s3, bucket=bucket, expected_manifest_etag='"stale"')
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412
    assert s3.head_object(Bucket=bucket, Key="spicyentities/publication.v1.json")["ETag"] == m_head["ETag"]

    # Sibling spicy-regs objects outside spicyentities/ are completely untouched
    assert s3.get_object(Bucket=bucket, Key="publication.v2.json")["Body"].read() == b'{"product":"spicy-regs"}'
    assert s3.get_object(Bucket=bucket, Key="generations/spicy-regs/keep.parquet")["Body"].read() == b"PAR1-keep"

    # Fail-closed before upload: tampering with an exported Parquet file aborts with ZERO put_object calls
    put_order.clear()
    rel_dir = out_dir / manifest["prefix"]
    pq.write_table(pa.table({"x": [1]}), rel_dir / "identity_review_events.parquet")
    with pytest.raises(pp.PrivacyAuditError):
        pp.publish_export_to_r2(out_dir, client=s3, bucket=bucket, prefix="spicyentities")
    assert put_order == []


@mock_aws
def test_file_changed_after_pack_check_is_refused_before_upload(tmp_path):
    s3 = boto3.client("s3", region_name="us-east-1")
    bucket = "spicygov-test"
    s3.create_bucket(Bucket=bucket)
    seal = tmp_path / "resolver.json"
    seal.write_bytes(b"approved")
    approved = _sha256_file(seal)
    seal.write_bytes(b"tampered")
    plan = [(seal.name, "test/" + seal.name, seal, seal.stat().st_size, approved, "application/json")]
    with pytest.raises(RuntimeError, match="changed"):
        pp._upload_immutable_objects(s3, bucket, "release", plan)
    assert s3.list_objects_v2(Bucket=bucket)["KeyCount"] == 0


@mock_aws
def test_upload_immutable_multipart_for_oversized_objects_verifies_etag_and_skips_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Immutable objects above the 4 GiB single-PUT threshold upload via S3 multipart with ETag + SHA-256 verification."""
    s3 = boto3.client("s3", region_name="us-east-1")
    bucket = "spicygov-test"
    s3.create_bucket(Bucket=bucket)

    # Use S3's real 5 MiB minimum part size with a 6 MiB payload (2 parts: 5 MiB + 1 MiB).
    part_size = 5 * 1024 * 1024
    monkeypatch.setattr(pp, "_IMMUTABLE_MULTIPART_THRESHOLD", part_size)
    monkeypatch.setattr(pp, "_IMMUTABLE_MULTIPART_PART_SIZE", part_size)

    payload = (b"SPICY-MULTIPART!" * (part_size // 16)) + (b"TAIL1234" * (128 * 1024))
    blob = tmp_path / "resolver.sqlite3"
    blob.write_bytes(payload)
    digest = _sha256_file(blob)
    key = "spicyentities/releases/test/resolver.sqlite3"
    plan = [(blob.name, key, blob, len(payload), digest, "application/vnd.sqlite3")]

    uploaded, skipped = pp._upload_immutable_objects(s3, bucket, "urn:test:v72", plan)
    assert uploaded == [key]
    assert skipped == []

    head = s3.head_object(Bucket=bucket, Key=key)
    assert head["ContentLength"] == len(payload)
    assert head["Metadata"]["sha256"] == digest
    assert head["ETag"].strip('"').endswith("-2")
    assert s3.get_object(Bucket=bucket, Key=key)["Body"].read() == payload

    # Re-running skips the already-verified immutable multipart object without re-uploading.
    uploaded2, skipped2 = pp._upload_immutable_objects(s3, bucket, "urn:test:v72", plan)
    assert uploaded2 == []
    assert skipped2 == [key]


@mock_aws
def test_upload_immutable_multipart_aborts_cleanly_on_tamper_or_part_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Multipart path fails closed before S3 calls on local tamper and aborts upload on part failure."""
    s3 = boto3.client("s3", region_name="us-east-1")
    bucket = "spicygov-test"
    s3.create_bucket(Bucket=bucket)

    part_size = 5 * 1024 * 1024
    monkeypatch.setattr(pp, "_IMMUTABLE_MULTIPART_THRESHOLD", part_size)
    monkeypatch.setattr(pp, "_IMMUTABLE_MULTIPART_PART_SIZE", part_size)

    payload = b"A" * (part_size + 1024)
    blob = tmp_path / "big.parquet"
    blob.write_bytes(payload)
    approved = _sha256_file(blob)

    # 1. Tamper after audit -> aborts BEFORE creating any multipart upload.
    blob.write_bytes(b"B" * len(payload))
    key = "spicyentities/releases/test/big.parquet"
    plan = [(blob.name, key, blob, len(payload), approved, "application/vnd.apache.parquet")]
    with pytest.raises(RuntimeError, match="changed"):
        pp._upload_immutable_objects(s3, bucket, "urn:test:v72", plan)
    assert s3.list_multipart_uploads(Bucket=bucket).get("Uploads", []) == []

    # 2. Restore valid bytes; inject failure on part 2 -> multipart upload is aborted cleanly.
    blob.write_bytes(payload)
    orig_upload_part = s3.upload_part
    aborted: list[str] = []
    orig_abort = s3.abort_multipart_upload

    def fail_part_two(**kwargs: Any) -> Any:
        if kwargs["PartNumber"] == 2:
            raise RuntimeError("injected part 2 transport failure")
        return orig_upload_part(**kwargs)

    def spy_abort(**kwargs: Any) -> Any:
        aborted.append(kwargs["UploadId"])
        return orig_abort(**kwargs)

    monkeypatch.setattr(s3, "upload_part", fail_part_two)
    monkeypatch.setattr(s3, "abort_multipart_upload", spy_abort)

    with pytest.raises(RuntimeError, match="injected part 2"):
        pp._upload_immutable_objects(s3, bucket, "urn:test:v72", plan)
    assert len(aborted) == 1
    assert s3.list_multipart_uploads(Bucket=bucket).get("Uploads", []) == []
    assert s3.list_objects_v2(Bucket=bucket)["KeyCount"] == 0


@mock_aws
def test_existing_corrupt_pack_cannot_be_selected_by_metadata_only(tmp_path):
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    export = tmp_path / "export"
    pp.export_public_release(cat_dir, export)
    s3 = boto3.client("s3", region_name="us-east-1")
    bucket = "spicygov-test"
    s3.create_bucket(Bucket=bucket)
    plan = pp.publish_export_to_r2(export, client=None, bucket=bucket, dry_run=True)
    pack = plan["resolver"]
    key = pack["prefix"] + "/resolver.sqlite3"
    s3.put_object(Bucket=bucket, Key=key, Body=bytes(pack["bytes"]), Metadata={"sha256": pack["sha256"]})
    prior = b"prior manifest"
    pointer_key = plan["plannedManifestV2Key"]
    s3.put_object(Bucket=bucket, Key=pointer_key, Body=prior)
    with pytest.raises(RuntimeError, match="immutable"):
        pp.publish_export_to_r2(export, client=s3, bucket=bucket)
    assert s3.get_object(Bucket=bucket, Key=pointer_key)["Body"].read() == prior


@mock_aws
@pytest.mark.parametrize("failure", ["challenge", "seal_upload"])
def test_failed_resolver_never_selects_release(tmp_path, monkeypatch, failure):
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    export = tmp_path / "export"
    pp.export_public_release(cat_dir, export)
    s3 = boto3.client("s3", region_name="us-east-1")
    bucket = "spicygov-test"
    s3.create_bucket(Bucket=bucket)
    pointer = "spicyentities/publication.v2.json"
    old = b'{"releaseId":"last-known-good"}'
    s3.put_object(Bucket=bucket, Key=pointer, Body=old)
    original = s3.put_object

    def fail_challenge(*args):
        raise ValueError("planted challenge")

    def fail_upload(**kwargs):
        if kwargs["Key"].endswith("/" + SEAL):
            raise ValueError("planted seal_upload")
        return original(**kwargs)

    if failure == "challenge":
        monkeypatch.setattr(resolver_pack, "challenge", fail_challenge)
    else:
        monkeypatch.setattr(s3, "put_object", fail_upload)
    with pytest.raises(ValueError, match="planted " + failure):
        pp.publish_export_to_r2(export, client=s3, bucket=bucket)
    assert s3.get_object(Bucket=bucket, Key=pointer)["Body"].read() == old
    if failure == "challenge":
        assert s3.list_objects_v2(Bucket=bucket)["KeyCount"] == 1


def test_cli_export_audit_verify_and_publish_dry_run(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    out_dir = tmp_path / "cli_out"

    # Default CLI emits sharded publication.v2.json only (no publication.v1.json).
    assert pp.main(["export", "--catalog-dir", str(cat_dir), "--output-dir", str(out_dir)]) == 0
    exported = json.loads(capsys.readouterr().out)
    assert exported["schemaVersion"] == "spicyentities.publication.v2"
    assert not (out_dir / "publication.v1.json").exists()
    assert (out_dir / "publication.v2.json").is_file()

    assert pp.main(["audit", "--export-dir", str(out_dir / exported["prefix"])]) == 0
    audited = json.loads(capsys.readouterr().out)
    assert audited["passed"] is True

    assert pp.main(["verify", "--export-dir", str(out_dir)]) == 0
    verified = json.loads(capsys.readouterr().out)
    assert verified["verified"] is True
    assert verified["publicationV2Sha256"] == verified["publicationSha256"]

    assert pp.main(["publish", "--catalog-dir", str(cat_dir), "--dry-run"]) == 0
    dry = json.loads(capsys.readouterr().out)
    assert dry["dryRun"] is True
    assert dry["prefix"] == "spicyentities"
    assert dry["plannedManifestKey"] is None
    assert dry["plannedManifestV2Key"] == "spicyentities/publication.v2.json"

    # Explicit opt-in legacy CLI (--emit-legacy-v1 --no-emit-v2) still produces publication.v1.json!
    out_v1 = tmp_path / "cli_out_v1"
    assert (
        pp.main(
            [
                "export",
                "--catalog-dir",
                str(cat_dir),
                "--output-dir",
                str(out_v1),
                "--emit-legacy-v1",
                "--no-emit-v2",
            ]
        )
        == 0
    )
    exported_v1 = json.loads(capsys.readouterr().out)
    assert exported_v1["schemaVersion"] == "spicyentities.publication.v1"
    assert (out_v1 / "publication.v1.json").is_file()
    assert not (out_v1 / "publication.v2.json").exists()

    # CLI audit fails closed when a forbidden internal table is planted
    pq.write_table(pa.table({"x": [1]}), out_dir / exported["prefix"] / "identity_review_events.parquet")
    with pytest.raises(pp.PrivacyAuditError):
        pp.main(["audit", "--export-dir", str(out_dir / exported["prefix"])])


def test_publish_public_has_no_hardcoded_developer_paths() -> None:
    source = Path(pp.__file__).read_text(encoding="utf-8")
    assert ("/Use" + "rs/") not in source
    assert "/home/" not in source
    assert "../artifacts/" not in source


def test_vectorized_first_unsorted_row_handles_multi_key_nulls_boundaries_and_dictionaries() -> None:
    """N4: vectorized `_first_unsorted_row` matches PyArrow ascending nulls-at-end order across all edge cases."""
    # Sorted multi-key table with NULLs at end (matches table.sort_by(..., "at_end"))
    raw = pa.table({
        "k1": pa.array(["b", "a", None, "a", "a", None, "b"], pa.string()),
        "k2": pa.array([1, None, 2, 1, 1, None, None], pa.int64()),
        "k3": pa.array(["z", "a", "x", "b", "a", "m", "q"], pa.string()),
    })
    sorted_tbl = raw.sort_by([(c, "ascending", "at_end") for c in ("k1", "k2", "k3")])
    assert pp._first_unsorted_row(sorted_tbl, ("k1", "k2", "k3")) is None
    assert pp._first_unsorted_row(sorted_tbl, ("k1", "k2", "k3"), batch_size=3) is None

    # NULL before non-NULL on primary key violates nulls-at-end at row 1
    null_first = pa.table({"k1": pa.array([None, "a"], pa.string())})
    assert pp._first_unsorted_row(null_first, ("k1",)) == 1

    # NULL before non-NULL on secondary key under tied primary key violates at row 1
    null_first_sec = pa.table({
        "k1": pa.array(["a", "a", "a"], pa.string()),
        "k2": pa.array([None, "x", "y"], pa.string()),
    })
    assert pp._first_unsorted_row(null_first_sec, ("k1", "k2")) == 1

    # All-NULL primary key falls through cleanly to secondary key
    all_null_k1 = pa.table({
        "k1": pa.array([None, None, None], pa.string()),
        "k2": pa.array([1, 3, 2], pa.int64()),
    })
    assert pp._first_unsorted_row(all_null_k1, ("k1", "k2")) == 2

    # Exact first violating row: row 1 violates k2 while row 2 violates k1 -> reports row 1 (not row 2)
    earliest = pa.table({
        "k1": pa.array(["b", "b", "a"], pa.string()),
        "k2": pa.array([2, 1, 9], pa.int64()),
    })
    assert pp._first_unsorted_row(earliest, ("k1", "k2")) == 1

    # Violation right across batch_size seam + multi-chunk ChunkedArray
    chunk1 = pa.table({"k1": pa.array(["a", "b", "c", "e"], pa.string())})
    chunk2 = pa.table({"k1": pa.array(["d", "f"], pa.string())})
    chunked = pa.concat_tables([chunk1, chunk2])
    assert pp._first_unsorted_row(chunked, ("k1",), batch_size=4) == 4

    # Dictionary-encoded sort column works identically
    dict_tbl = pa.table({"k1": pa.array(["a", "c", "b"], pa.string()).dictionary_encode()})
    assert pp._first_unsorted_row(dict_tbl, ("k1",)) == 2


def test_vectorized_audit_rejects_null_duplicate_ids_and_orphan_successors_and_witnesses(tmp_path: Path) -> None:
    """N4: vectorized audit_export_dir preserves strict fail-closed refusal across all ID/endpoint checks."""
    _, rel_dir = _fresh_release_dir(tmp_path / "case_dup")
    people_path = rel_dir / "people.parquet"
    ptbl = pq.read_table(people_path)
    dup_tbl = pa.concat_tables([ptbl, ptbl.slice(0, 1)])
    pp._write_optimized_parquet(dup_tbl, people_path, ("person_id",))
    with pytest.raises(pp.PrivacyAuditError, match="NULL or duplicate person_id"):
        pp.audit_export_dir(rel_dir)

    _, rel_dir2 = _fresh_release_dir(tmp_path / "case_succ")
    er_path = rel_dir2 / "entity_resolution.parquet"
    er = pq.read_table(er_path)
    rows = er.to_pylist()
    rows[0]["successor_entity_ids"] = "org:0000000000000001 org:9999999999999999"
    pp._write_optimized_parquet(pa.Table.from_pylist(rows, schema=er.schema), er_path, ("entity_id",))
    with pytest.raises(pp.PrivacyAuditError, match="successor_entity_ids.*non-publishable"):
        pp.audit_export_dir(rel_dir2)

    _, rel_dir3 = _fresh_release_dir(tmp_path / "case_wit")
    wd_path = rel_dir3 / "witness_appearance_decisions.parquet"
    wd = pq.read_table(wd_path)
    wrows = wd.to_pylist()
    wrows[0]["lda_lobbyist_id"] = "ORPHAN-LOBBYIST"
    pp._write_optimized_parquet(
        pa.Table.from_pylist(wrows, schema=wd.schema),
        wd_path,
        pp.PUBLIC_TABLE_MAP["witness_appearance_decisions"].sort_keys,
    )
    with pytest.raises(pp.PrivacyAuditError, match="lda_lobbyist_id.*outside publishable"):
        pp.audit_export_dir(rel_dir3)


@pytest.mark.parametrize(
    ("source", "column", "crossed"),
    [
        (0, "successor_entity_ids", "person:0000000000000001"),
        (0, "current_successor_entity_ids", "org:0000000000000001"),
        (3, "successor_entity_ids", "gov_unit:0000000000000002"),
        (3, "current_successor_entity_ids", "gov_unit:0000000000000002"),
        (3, "current_entity_id", "gov_unit:0000000000000002"),
        (3, "entity_id", "gov_unit:0000000000000002"),
    ],
)
def test_audit_keeps_government_resolution_separate(tmp_path: Path, source: int, column: str, crossed: str) -> None:
    """Even a published ID cannot cross between government and people/organizations."""
    person, org = "person:0000000000000001", "org:0000000000000001"
    old, first, second = units = [f"gov_unit:{n:016x}" for n in range(3)]

    def write(name, **cols):
        cols["audience"] = ["publishable"] * len(next(iter(cols.values())))
        _write_src_table(tmp_path / f"{name}.parquet", pa.table(cols))

    write("people", person_id=[person])
    write("organizations", org_id=[org])
    write("government_units", gov_unit_id=units)
    write("government_unit_codes", gov_unit_id=units)
    write("government_unit_events", gov_unit_id=[old, old], successor_id=[first, second])
    answers = {
        "entity_id": [*units, person, org],
        "entity_kind": ["gov_unit"] * 3 + ["person", "organization"],
        # A person rekinded to an organization remains legitimate.
        "current_entity_id": [None, first, second, org, org],
        "successor_entity_ids": [f"{first} {second}", None, None, None, None],
        "current_successor_entity_ids": [f"{first} {second}", None, None, org, None],
    }
    write("entity_resolution", **answers)
    assert pp.audit_export_dir(tmp_path, require_zstd_and_sort=False)["passed"]
    answers[column][source] = f"{first} {crossed}" if source == 0 else crossed
    write("entity_resolution", **answers)
    with pytest.raises(pp.PrivacyAuditError, match=rf"entity_resolution[.]parquet[.]{column} "):
        pp.audit_export_dir(tmp_path, require_zstd_and_sort=False)


def test_vectorized_audit_allows_empty_and_multispaced_successor_ids_and_validates_batch_size(tmp_path: Path) -> None:
    """W2 + N2: empty/multi-spaced successor_entity_ids pass without false positives; batch_size < 2 raises ValueError."""
    # N2: batch_size < 2 is refused fail-closed even on small tables
    tbl = pa.table({"k1": pa.array(["a", "b"], pa.string())})
    for bad_bs in (1, 0, -5):
        with pytest.raises(ValueError, match="batch_size must be >= 2"):
            pp._first_unsorted_row(tbl, ("k1",), batch_size=bad_bs)

    # W2: empty, whitespace-only, and multi-spaced valid successor_entity_ids do not emit false positives
    _, rel_dir = _fresh_release_dir(tmp_path / "case_ws_succ")
    er_path = rel_dir / "entity_resolution.parquet"
    er = pq.read_table(er_path)
    pub_orgs = pq.read_table(rel_dir / "organizations.parquet")["org_id"].to_pylist()
    assert len(pub_orgs) >= 1
    rows = er.to_pylist()
    rows[0]["successor_entity_ids"] = ""
    rows[0]["current_successor_entity_ids"] = "   "
    if len(rows) > 1:
        rows[1]["successor_entity_ids"] = f"  {pub_orgs[0]}   {pub_orgs[0]}  "
        rows[1]["current_successor_entity_ids"] = f"\t{pub_orgs[0]}  "
    pp._write_optimized_parquet(pa.Table.from_pylist(rows, schema=er.schema), er_path, ("entity_id",))
    report = pp.audit_export_dir(rel_dir)
    assert report["passed"] is True


# ---------------------------------------------------------------------------
# Unified search_entities pack (ss-dtum): encoding, bounds, privacy, & spicyengine contract
# ---------------------------------------------------------------------------


def _locate_sibling_spicyengine_src() -> Path | None:
    """Resolve sibling spicyengine/src without hardcoding developer paths."""
    env_override = os.environ.get("SPICYENGINE_SRC")
    if env_override:
        cand = Path(env_override).resolve()
        if (cand / "spicyengine" / "indexing" / "dataset.py").is_file():
            return cand
    repo_root = Path(__file__).resolve().parents[1]
    candidates: list[Path] = [
        repo_root.parent / "spicy-stack" / "spicyengine" / "src",
        repo_root.parent / "spicyengine" / "src",
    ]
    # Worktrees under temporary directories still point back to the main repo via git-common-dir.
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "rev-parse", "--git-common-dir"],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            common_git = Path(proc.stdout.strip())
            if not common_git.is_absolute():
                common_git = (repo_root / common_git).resolve()
            else:
                common_git = common_git.resolve()
            work_parent = common_git.parent.parent
            candidates.append(work_parent / "spicy-stack" / "spicyengine" / "src")
            candidates.append(work_parent / "spicyengine" / "src")
    except OSError:
        pass
    for cand in candidates:
        if (cand / "spicyengine" / "indexing" / "dataset.py").is_file():
            return cand.resolve()
    return None


def test_search_entities_at_encoding_overlong_guard_null_tenure_dedup_and_determinism(tmp_path: Path) -> None:
    """ss-dtum: '@' keyEncoding, >1000-char guard, deterministic NULL-tenure dedup, blank list suppression, determinism."""
    orgs = pa.table(
        {
            "org_id": ["org:0000000000000002", "org:0000000000000001"],
            "canonical_name": ["Beta Org", "Alpha Corp"],
            "org_kind": ["   ", "corporation"],
            "state": [None, "DC"],
            "audience": ["publishable", "publishable"],
        }
    )
    people = pa.table(
        {
            "person_id": ["person:0000000000000001"],
            "canonical_name": ["Doe, Jane"],
            "primary_role": [""],
            "audience": ["publishable"],
        }
    )
    # Mix int tenure (0, 1), NULL-tenure duplicate collision, and >1000-char label key
    overlong_label = "L" * 990
    labels = pa.table(
        {
            "entity_id": [
                "org:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000002",
                "org:0000000000000002",
                "org:0000000000000001",
                "person:0000000000000001",
            ],
            "label_kind": ["canonical", "canonical", "dba", "dba", "alias", "former"],
            "label": ["Alpha Corp", "Alpha Corp", "Beta Trading", "Beta Trading", overlong_label, "Smith, Jane"],
            "tenure": pa.array([0, 1, None, None, 0, None], type=pa.int64()),
        }
    )

    tbl, stats = pp.build_search_entities_table(orgs, labels, people)
    assert stats["droppedOverlongKeys"] == 1
    assert stats["droppedInvalidRows"] == 0
    assert stats["dedupedRows"] == 1
    assert stats["rowsBySource"] == {
        "entity_identifiers": 0,
        "entity_labels": 4,
        "entity_redirects": 0,
        "organizations": 2,
        "people": 1,
    }
    assert stats["rowsTotal"] == tbl.num_rows == 7

    # Also verify NULL vs "" string-typed tenure collision deduplicates cleanly to 1 row
    str_labels = pa.table(
        {
            "entity_id": ["org:0000000000000001", "org:0000000000000001"],
            "label_kind": ["alias", "alias"],
            "label": ["Alpha", "Alpha"],
            "tenure": pa.array([None, ""], type=pa.string()),
        }
    )
    tbl_str, stats_str = pp.build_search_entities_table(orgs, str_labels, people)
    assert stats_str["dedupedRows"] == 1
    assert stats_str["rowsBySource"]["entity_labels"] == 1
    assert tbl_str.num_rows == 4

    # Verify '@' delimiter (zero ':' collisions with org:*/person:*), blank-list suppression, and uniqueness
    rows = tbl.to_pylist()
    keys = [(r["source_id"], r["member_key"]) for r in rows]
    assert len(keys) == len(set(keys))
    assert all(1 <= len(r["member_key"]) <= 1000 for r in rows)
    label_rows = [r for r in rows if r["source_id"] == "entity_labels"]
    assert [r["member_key"] for r in label_rows] == [
        "org:0000000000000001@canonical@Alpha Corp@0",
        "org:0000000000000001@canonical@Alpha Corp@1",
        "org:0000000000000002@dba@Beta Trading@",
        "person:0000000000000001@former@Smith, Jane@",
    ]
    org_by_id = {r["entity_id"]: r for r in rows if r["source_id"] == "organizations"}
    assert org_by_id["org:0000000000000001"]["org_kinds"] == ["corporation"]
    assert org_by_id["org:0000000000000001"]["states"] == ["DC"]
    assert org_by_id["org:0000000000000002"]["org_kinds"] == []  # whitespace-only suppressed!
    assert org_by_id["org:0000000000000002"]["states"] == []
    ppl_row = next(r for r in rows if r["source_id"] == "people")
    assert ppl_row["org_kinds"] == []  # blank primary_role suppressed!
    assert ppl_row["states"] == []

    # Writing twice into fresh dirs produces byte-for-byte identical content-addressed Parquet files
    w1 = pp._write_search_entities_parquet(tbl, tmp_path / "run1")
    w2 = pp._write_search_entities_parquet(tbl, tmp_path / "run2")
    assert w1["filename"] == w2["filename"]
    assert w1["sha256"] == w2["sha256"]
    assert w1["path"].read_bytes() == w2["path"].read_bytes()


def test_search_entities_bounded_row_groups_rows_and_uncompressed_bytes(tmp_path: Path) -> None:
    """PyArrow writer enforces ZSTD-3, write_page_index=True, <=32,768 rows/RG, and <=max_bytes uncompressed/RG."""
    # 1. Row-count ceiling: 40,000 rows -> 2 row groups (32,768 + 7,232) with page index & disjoint sorted stats
    n = 40_000
    orgs = pa.table(
        {
            "org_id": [f"org:{i:016d}" for i in reversed(range(n))],
            "canonical_name": [f"Org {i}" for i in reversed(range(n))],
            "org_kind": ["corporation"] * n,
            "state": ["DE"] * n,
            "audience": ["publishable"] * n,
        }
    )
    empty_labels = pa.table(
        {
            "entity_id": pa.array([], type=pa.string()),
            "label_kind": pa.array([], type=pa.string()),
            "label": pa.array([], type=pa.string()),
            "tenure": pa.array([], type=pa.int64()),
        }
    )
    empty_people = pa.table(
        {
            "person_id": pa.array([], type=pa.string()),
            "canonical_name": pa.array([], type=pa.string()),
            "primary_role": pa.array([], type=pa.string()),
            "audience": pa.array([], type=pa.string()),
        }
    )
    tbl, _ = pp.build_search_entities_table(orgs, empty_labels, empty_people)
    written = pp._write_search_entities_parquet(tbl, tmp_path / "rows_cap")
    assert written["rowGroups"] == 2
    assert written["maxRowGroupRows"] == pp.SEARCH_PARQUET_ROW_GROUP_SIZE
    assert written["maxRowGroupUncompressedBytes"] <= pp.SEARCH_PARQUET_ROW_GROUP_MAX_BYTES

    pf = pq.ParquetFile(written["path"])
    assert pf.metadata.row_group(0).num_rows == pp.SEARCH_PARQUET_ROW_GROUP_SIZE
    assert pf.metadata.row_group(1).num_rows == n - pp.SEARCH_PARQUET_ROW_GROUP_SIZE
    for rg_i in range(pf.metadata.num_row_groups):
        rg = pf.metadata.row_group(rg_i)
        for col_i in range(rg.num_columns):
            c = rg.column(col_i)
            assert c.compression == "ZSTD"
            assert c.has_column_index is True
            assert c.has_offset_index is True
    # Disjoint member_key ranges across row groups (sorted ascending)
    mk_idx = pf.schema_arrow.names.index("member_key")
    assert pf.metadata.row_group(0).column(mk_idx).statistics.max < pf.metadata.row_group(1).column(mk_idx).statistics.min

    # 2. Uncompressed byte ceiling: force small max_row_group_bytes and confirm every RG stays <= ceiling
    wide_n = 400
    wide_orgs = pa.table(
        {
            "org_id": [f"org:{i:016d}" for i in range(wide_n)],
            "canonical_name": [f"Wide Entity Name {i:04d} " + ("X" * 300) for i in range(wide_n)],
            "org_kind": ["corporation"] * wide_n,
            "state": ["CA"] * wide_n,
            "audience": ["publishable"] * wide_n,
        }
    )
    wide_tbl, _ = pp.build_search_entities_table(wide_orgs, empty_labels, empty_people)
    byte_cap = 32 * 1024
    written_bytes = pp._write_search_entities_parquet(
        wide_tbl,
        tmp_path / "bytes_cap",
        max_row_group_rows=32_768,
        max_row_group_bytes=byte_cap,
    )
    assert written_bytes["rowGroups"] > 1
    assert written_bytes["maxRowGroupUncompressedBytes"] <= byte_cap


def test_search_entities_privacy_audit_fails_closed_on_every_violation(tmp_path: Path) -> None:
    """Every privacy leak, delimiter regression, duplicate key, hash mismatch, or missing page index fails closed."""
    # 1. Direct builder refuses internal_evidence_only rows and non-publishable label references
    pub_orgs = pa.table(
        {
            "org_id": ["org:0000000000000001"],
            "canonical_name": ["Alpha Corp"],
            "org_kind": ["corporation"],
            "state": ["DC"],
            "audience": ["publishable"],
        }
    )
    priv_orgs = pa.table(
        {
            "org_id": ["org:9999999999999999"],
            "canonical_name": ["Private Trust"],
            "org_kind": ["corporation"],
            "state": ["NV"],
            "audience": ["internal_evidence_only"],
        }
    )
    pub_people = pa.table(
        {
            "person_id": ["person:0000000000000001"],
            "canonical_name": ["Adams, John"],
            "primary_role": ["lobbyist"],
            "audience": ["publishable"],
        }
    )
    empty_labels = pa.table(
        {
            "entity_id": pa.array([], type=pa.string()),
            "label_kind": pa.array([], type=pa.string()),
            "label": pa.array([], type=pa.string()),
            "tenure": pa.array([], type=pa.int64()),
        }
    )
    with pytest.raises(pp.PrivacyAuditError, match="audience != 'publishable'"):
        pp.build_search_entities_table(priv_orgs, empty_labels, pub_people)

    leaked_labels = pa.table(
        {
            "entity_id": ["person:9999999999999999"],
            "label_kind": ["canonical"],
            "label": ["Private Citizen"],
            "tenure": pa.array([0], type=pa.int64()),
        }
    )
    with pytest.raises(pp.PrivacyAuditError, match="non-publishable entity_id"):
        pp.build_search_entities_table(pub_orgs, leaked_labels, pub_people)

    def _rewrite_search_pack(rel_dir: Path, table: pa.Table, *, keep_old_name: bool = False, write_page_index: bool = True, compression: str = "zstd") -> Path:
        sdir = rel_dir / pp.SEARCH_ENTITIES_DIR
        old = next(sdir.glob("part-*.parquet"))
        tmp = sdir / ".tamper.parquet"
        pq.write_table(
            table,
            tmp,
            compression=compression,
            compression_level=3 if compression == "zstd" else None,
            use_dictionary=True,
            write_statistics=True,
            write_page_index=write_page_index,
        )
        if keep_old_name:
            tmp.replace(old)
            return old
        new_name = f"part-{_sha256_file(tmp)[:12]}.parquet"
        old.unlink()
        dest = sdir / new_name
        tmp.replace(dest)
        return dest

    # 2. Planted private entity inside search_entities fails audit_export_dir even with matching sha12 filename
    _, rel_dir = _fresh_release_dir(tmp_path / "case_priv")
    orig_se = pq.read_table(next((rel_dir / pp.SEARCH_ENTITIES_DIR).glob("part-*.parquet")))
    leaked_row = pa.Table.from_pylist(
        [
            {
                "source_id": "entity_labels",
                "member_key": "person:9999999999999999@canonical@Private Citizen@0",
                "title": "Private Citizen (canonical label)",
                "summary": "canonical person label for person:9999999999999999",
                "body": "Private Citizen — canonical person label for person:9999999999999999",
                "entity_kinds": ["person"],
                "org_kinds": [],
                "states": [],
                "identifier_schemes": [],
                "identifiers": ["person:9999999999999999"],
                "entity_id": "person:9999999999999999",
                "entity_kind": "person",
                "label_kind": "canonical",
                "label": "Private Citizen",
                "tenure": 0,
            }
        ],
        schema=pp.SEARCH_ENTITIES_SCHEMA,
    )
    merged = pa.concat_tables([orig_se, leaked_row]).sort_by([("source_id", "ascending"), ("member_key", "ascending")])
    _rewrite_search_pack(rel_dir, merged)
    with pytest.raises(pp.PrivacyAuditError, match="non-publishable entity_id"):
        pp.audit_export_dir(rel_dir)

    # 2b. Hash mismatch does NOT short-circuit privacy/encoding checks (both violations reported together)
    _, rel_dir_both = _fresh_release_dir(tmp_path / "case_hash_and_leak")
    orig_both = pq.read_table(next((rel_dir_both / pp.SEARCH_ENTITIES_DIR).glob("part-*.parquet")))
    merged_both = pa.concat_tables([orig_both, leaked_row]).sort_by(
        [("source_id", "ascending"), ("member_key", "ascending")]
    )
    _rewrite_search_pack(rel_dir_both, merged_both, keep_old_name=True)
    with pytest.raises(pp.PrivacyAuditError) as exc_both:
        pp.audit_export_dir(rel_dir_both)
    both_msg = str(exc_both.value)
    assert "content-addressed hash prefix" in both_msg
    assert "non-publishable entity_id" in both_msg

    # 2c. Missing `audience` column on non-empty spine tables is refused fail-closed
    orgs_no_aud = pub_orgs.drop_columns(["audience"])
    people_no_aud = pub_people.drop_columns(["audience"])
    with pytest.raises(pp.PrivacyAuditError, match="required 'audience' column is missing"):
        pp.build_search_entities_table(orgs_no_aud, empty_labels, pub_people)
    with pytest.raises(pp.PrivacyAuditError, match="required 'audience' column is missing"):
        pp.build_search_entities_table(pub_orgs, empty_labels, people_no_aud)

    # 2d. Oversized row text (> 16 MiB across title/canonical_name/label) fails closed in builder
    huge_orgs = pa.table(
        {
            "org_id": ["org:0000000000000001"],
            "canonical_name": ["A" * (9 * 1024 * 1024)],  # 9 MiB title + 9 MiB canonical_name = 18 MiB > 16 MiB
            "org_kind": ["corporation"],
            "state": ["DC"],
            "audience": ["publishable"],
        }
    )
    with pytest.raises(pp.PrivacyAuditError, match="row text size exceeds"):
        pp.build_search_entities_table(huge_orgs, empty_labels, pub_people)

    # 3. Colon-delimited entity_labels member_key (regression from '@' to ':') fails audit_export_dir
    _, rel_dir_colon = _fresh_release_dir(tmp_path / "case_colon")
    full_5_tbl, _ = pp.build_search_entities_table(
        pq.read_table(rel_dir_colon / "organizations.parquet"),
        pq.read_table(rel_dir_colon / "entity_labels.parquet"),
        pq.read_table(rel_dir_colon / "people.parquet"),
        entity_identifiers=pq.read_table(rel_dir_colon / "entity_identifiers.parquet"),
        entity_redirects=pq.read_table(rel_dir_colon / "entity_redirects.parquet"),
    )
    se_rows = full_5_tbl.to_pylist()
    mutated = False
    for r in se_rows:
        if r["source_id"] == "entity_labels":
            r["member_key"] = r["member_key"].replace("@", ":")
            mutated = True
            break
    assert mutated is True
    colon_tbl = pa.Table.from_pylist(se_rows, schema=pp.SEARCH_ENTITIES_SCHEMA).sort_by(
        [("source_id", "ascending"), ("member_key", "ascending")]
    )
    _rewrite_search_pack(rel_dir_colon, colon_tbl)
    with pytest.raises(pp.PrivacyAuditError, match="keyEncoding='at'"):
        pp.audit_export_dir(rel_dir_colon)

    # 4. Duplicate (source_id, member_key) fails audit_export_dir
    _, rel_dir_dup = _fresh_release_dir(tmp_path / "case_dup_key")
    base_se = pq.read_table(next((rel_dir_dup / pp.SEARCH_ENTITIES_DIR).glob("part-*.parquet")))
    dup_se = pa.concat_tables([base_se, base_se.slice(0, 1)]).sort_by(
        [("source_id", "ascending"), ("member_key", "ascending")]
    )
    _rewrite_search_pack(rel_dir_dup, dup_se)
    with pytest.raises(pp.PrivacyAuditError, match="duplicate \\(source_id, member_key\\)"):
        pp.audit_export_dir(rel_dir_dup)

    # 5. Missing page index (e.g. bare DuckDB COPY or write_page_index=False) fails audit_export_dir
    _, rel_dir_nopi = _fresh_release_dir(tmp_path / "case_nopi")
    base_nopi = pq.read_table(next((rel_dir_nopi / pp.SEARCH_ENTITIES_DIR).glob("part-*.parquet")))
    _rewrite_search_pack(rel_dir_nopi, base_nopi, write_page_index=False)
    with pytest.raises(pp.PrivacyAuditError, match="missing Parquet page index"):
        pp.audit_export_dir(rel_dir_nopi)

    # 6. Snappy compression (DuckDB COPY default) fails audit_export_dir
    _, rel_dir_snappy = _fresh_release_dir(tmp_path / "case_snappy")
    base_snappy = pq.read_table(next((rel_dir_snappy / pp.SEARCH_ENTITIES_DIR).glob("part-*.parquet")))
    _rewrite_search_pack(rel_dir_snappy, base_snappy, compression="snappy")
    with pytest.raises(pp.PrivacyAuditError, match="expected ZSTD"):
        pp.audit_export_dir(rel_dir_snappy)

    # 7. Content-addressed filename hash mismatch fails audit_export_dir & verify_export_dir
    out_tamper, rel_tamper = _fresh_release_dir(tmp_path / "case_hash")
    base_tamper = pq.read_table(next((rel_tamper / pp.SEARCH_ENTITIES_DIR).glob("part-*.parquet")))
    _rewrite_search_pack(rel_tamper, base_tamper, keep_old_name=True, write_page_index=False)
    with pytest.raises(pp.PrivacyAuditError, match="content-addressed hash prefix"):
        pp.audit_export_dir(rel_tamper)
    with pytest.raises(ValueError, match="byte size|SHA-256"):
        pp.verify_export_dir(out_tamper)

    # 8. Tampering with search_entities/dataset.json fails verify_export_dir
    out_dm, rel_dm = _fresh_release_dir(tmp_path / "case_dm")
    dm_path = rel_dm / pp.SEARCH_ENTITIES_DIR / pp.SEARCH_ENTITIES_DATASET_FILENAME
    dm_path.write_text('{"tampered": true}\n', encoding="utf-8")
    with pytest.raises(ValueError, match="dataset\\.json"):
        pp.verify_export_dir(out_dm)


def test_search_entities_zero_row_export_and_legacy_manifest_compat(tmp_path: Path) -> None:
    """Zero-row search_entities exports cleanly, and legacy manifests without searchEntities still verify."""
    # 1. Zero-row build + write + schema preservation
    empty_orgs = pa.table(
        {
            "org_id": pa.array([], type=pa.string()),
            "canonical_name": pa.array([], type=pa.string()),
            "org_kind": pa.array([], type=pa.string()),
            "state": pa.array([], type=pa.string()),
            "audience": pa.array([], type=pa.string()),
        }
    )
    empty_labels = pa.table(
        {
            "entity_id": pa.array([], type=pa.string()),
            "label_kind": pa.array([], type=pa.string()),
            "label": pa.array([], type=pa.string()),
            "tenure": pa.array([], type=pa.int64()),
        }
    )
    empty_people = pa.table(
        {
            "person_id": pa.array([], type=pa.string()),
            "canonical_name": pa.array([], type=pa.string()),
            "primary_role": pa.array([], type=pa.string()),
            "audience": pa.array([], type=pa.string()),
        }
    )
    tbl, stats = pp.build_search_entities_table(empty_orgs, empty_labels, empty_people)
    assert tbl.num_rows == 0
    assert tbl.schema == pp.SEARCH_ENTITIES_SCHEMA
    assert stats["rowsTotal"] == 0
    written = pp._write_search_entities_parquet(tbl, tmp_path / "empty_search")
    assert written["rows"] == 0
    assert pq.read_table(written["path"]).schema.names == pp.SEARCH_ENTITIES_SCHEMA.names

    # 2. Legacy 12-table manifest without searchEntities still passes verify_export_dir & audit_export_dir
    out_dir, rel_dir = _fresh_release_dir(tmp_path / "legacy")
    se_dir = rel_dir / pp.SEARCH_ENTITIES_DIR
    for p in list(se_dir.iterdir()):
        p.unlink()
    se_dir.rmdir()
    m_path = out_dir / "publication.v1.json"
    m_doc = json.loads(m_path.read_text(encoding="utf-8"))
    m_doc.pop("searchEntities")
    m_path.write_text(json.dumps(m_doc, indent=2), encoding="utf-8")
    ver = pp.verify_export_dir(out_dir)
    assert ver["audit"]["passed"] is True
    assert ver["audit"]["searchEntitiesAudited"] is False


def test_search_entities_duckdb_standalone_row_validation(tmp_path: Path) -> None:
    """Standalone DuckDB validation mirrors spicyengine DESCRIBE + validate_rows (runs in CI without sibling repos)."""
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    out_dir = tmp_path / "public_export"
    manifest = pp.export_public_release(cat_dir, out_dir, emit_v2=False, emit_legacy_v1=True)
    pq_path = (out_dir / manifest["searchEntities"]["path"]).resolve()

    con = duckdb.connect()
    try:
        cols = {
            row[0]: row[1]
            for row in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{pq_path.as_posix()}')").fetchall()
        }
        assert cols == {
            "source_id": "VARCHAR",
            "member_key": "VARCHAR",
            "title": "VARCHAR",
            "summary": "VARCHAR",
            "body": "VARCHAR",
            "entity_kinds": "VARCHAR[]",
            "org_kinds": "VARCHAR[]",
            "states": "VARCHAR[]",
            "identifier_schemes": "VARCHAR[]",
            "identifiers": "VARCHAR[]",
            "entity_id": "VARCHAR",
            "org_id": "VARCHAR",
            "person_id": "VARCHAR",
            "canonical_name": "VARCHAR",
            "org_kind": "VARCHAR",
            "state": "VARCHAR",
            "primary_role": "VARCHAR",
            "status": "VARCHAR",
            "entity_kind": "VARCHAR",
            "label_kind": "VARCHAR",
            "label": "VARCHAR",
            "tenure": "BIGINT",
            "source_system": "VARCHAR",
            "source_identifier": "VARCHAR",
            "superseded_id": "VARCHAR",
            "current_id": "VARCHAR",
            "reason": "VARCHAR",
        }
        row = con.execute(
            f"""
            SELECT
              sum(duplicates) AS duplicates,
              sum(invalid) AS invalid,
              sum(cnt) AS total
            FROM (
              SELECT
                count(*) AS cnt,
                count(*) - count(DISTINCT member_key) AS duplicates,
                sum(CASE WHEN
                  source_id IS NULL OR NOT regexp_full_match(source_id, '[a-z][a-z0-9_-]{{0,63}}')
                  OR member_key IS NULL OR length(member_key) NOT BETWEEN 1 AND 1000
                  OR length(entity_id) > 1000
                  OR (coalesce(strlen(title), 0) + coalesce(strlen(summary), 0) + coalesce(strlen(body), 0)) > 16777216
                  OR array_length(entity_kinds) > 4096
                  OR EXISTS (SELECT 1 FROM unnest(entity_kinds) AS v(val) WHERE val IS NULL OR length(val) NOT BETWEEN 1 AND 1000)
                  OR array_length(org_kinds) > 4096
                  OR EXISTS (SELECT 1 FROM unnest(org_kinds) AS v(val) WHERE val IS NULL OR length(val) NOT BETWEEN 1 AND 1000)
                  OR array_length(states) > 4096
                  OR EXISTS (SELECT 1 FROM unnest(states) AS v(val) WHERE val IS NULL OR length(val) NOT BETWEEN 1 AND 1000)
                  OR array_length(identifier_schemes) > 4096
                  OR EXISTS (SELECT 1 FROM unnest(identifier_schemes) AS v(val) WHERE val IS NULL OR length(val) NOT BETWEEN 1 AND 1000)
                  OR array_length(identifiers) < 1 OR array_length(identifiers) > 4096
                  OR EXISTS (SELECT 1 FROM unnest(identifiers) AS v(val) WHERE val IS NULL OR length(val) NOT BETWEEN 1 AND 1000)
                THEN 1 ELSE 0 END) AS invalid
              FROM read_parquet('{pq_path.as_posix()}')
              GROUP BY source_id
            ) checked
            """
        ).fetchone()
        assert row is not None
        dups, invalid, total = row
        assert total == 4
        assert dups == 0
        assert invalid == 0
    finally:
        con.close()


def test_search_entities_spicyengine_contract_validation(tmp_path: Path) -> None:
    """Cross-repo contract validation directly against sibling spicyengine dataset.manifest, prepared_fields, and validate_rows."""
    se_src = _locate_sibling_spicyengine_src()
    if se_src is None:
        pytest.skip("sibling spicyengine/src not available; set SPICYENGINE_SRC to enable")

    added_to_path = False
    src_str = str(se_src)
    if src_str not in sys.path:
        sys.path.insert(0, src_str)
        added_to_path = True
    try:
        from spicyengine import prepared_fields  # type: ignore[import-not-found]
        from spicyengine.indexing import dataset as se_dataset  # type: ignore[import-not-found]

        cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
        out_dir = tmp_path / "public_export"
        manifest = pp.export_public_release(cat_dir, out_dir, emit_v2=False, emit_legacy_v1=True)
        se = manifest["searchEntities"]
        pq_path = (out_dir / se["path"]).resolve()
        dm_path = (out_dir / se["datasetManifest"]["path"]).resolve()
        dm_doc = json.loads(dm_path.read_text(encoding="utf-8"))

        # 1. Validate emitted HTTPS dataset.json directly with spicyengine.indexing.dataset.manifest()
        validated_manifest = se_dataset.manifest(dm_doc)
        assert validated_manifest["text_storage"] == "source"

        # 2. Also validate explicit r2:// URI override via search_input_uri
        r2_out = tmp_path / "public_export_r2"
        r2_manifest = pp.export_public_release(
            cat_dir,
            r2_out,
            search_input_uri="r2://spicy-regs/spicyentities/releases/seed-v30/search_entities/part-*.parquet",
            emit_v2=False,
            emit_legacy_v1=True,
        )
        r2_dm_doc = json.loads(
            (r2_out / r2_manifest["searchEntities"]["datasetManifest"]["path"]).read_text(encoding="utf-8")
        )
        assert se_dataset.manifest(r2_dm_doc)["input"]["parquet"].startswith("r2://spicy-regs/")

        # 3. Run real DuckDB DESCRIBE -> prepared_fields.from_schema() -> dataset.fields_from_columns() -> validate_rows()
        con = duckdb.connect()
        try:
            async def _run(sql: str) -> list[dict[str, Any]]:
                # SereneDB supports Postgres octet_length(VARCHAR); standalone DuckDB spells it strlen(VARCHAR).
                duck_sql = re.sub(r"\boctet_length\(", "strlen(", sql)
                cur = con.execute(duck_sql)
                col_names = [desc[0] for desc in cur.description]
                return [dict(zip(col_names, r, strict=True)) for r in cur.fetchall()]

            local_source = {"parquet": str(pq_path)}
            fields = asyncio.run(se_dataset.describe(_run, local_source, validated_manifest["fields"]))
            assert fields.key == "member_key"
            assert fields.title == "title"
            assert fields.text == ["summary", "body"]
            assert fields.identifiers == "identifiers"
            assert fields.identifier_alias is None  # native VARCHAR[] avoids scalar CASE WHEN alias!
            assert sorted(fields.filters) == ["entity_kinds", "identifier_schemes", "org_kinds", "states"]
            assert fields.columns["summary"] == "VARCHAR"
            assert fields.columns["body"] == "VARCHAR"
            assert fields.columns["entity_id"] == "VARCHAR"
            assert fields.columns["identifiers"] == "VARCHAR[]"

            # Direct prepared_fields.from_schema() parity check
            desc_rows = asyncio.run(_run(f"DESCRIBE SELECT * FROM {se_dataset.reader(local_source)}"))
            schema_cols = {r["column_name"]: r["column_type"] for r in desc_rows}
            pf_desc = prepared_fields.from_schema(schema_cols, validated_manifest["fields"])
            assert pf_desc["title"] == "title"
            assert pf_desc["text"] == ["summary", "body"]
            assert pf_desc["identifiers"] == "identifiers"

            # Verify generated view_sql executes cleanly in DuckDB
            view_query = se_dataset.view_sql(local_source, fields)
            view_rows = asyncio.run(_run(view_query))
            assert len(view_rows) == 4

            # Full native spicyengine.indexing.dataset.validate_rows() check
            asyncio.run(se_dataset.validate_rows(_run, se_dataset.reader(local_source), fields))
        finally:
            con.close()
    finally:
        if added_to_path and src_str in sys.path:
            sys.path.remove(src_str)


def test_search_entities_labels_with_at_colon_and_multibyte_utf8_boundary(tmp_path: Path) -> None:
    """Labels containing '@' or ':' and multi-byte UTF-8 right at the 1000-codepoint boundary behave cleanly."""
    orgs = pa.table(
        {
            "org_id": ["org:0000000000000001"],
            "canonical_name": ["Alpha Corp"],
            "org_kind": ["corporation"],
            "state": ["DC"],
            "audience": ["publishable"],
        }
    )
    people = pa.table(
        {
            "person_id": pa.array([], type=pa.string()),
            "canonical_name": pa.array([], type=pa.string()),
            "primary_role": pa.array([], type=pa.string()),
            "audience": pa.array([], type=pa.string()),
        }
    )
    # Prefix 'org:0000000000000001@alias@@0' has 20 + 1 + 5 + 1 + 1 + 1 = 29 chars -> 971 chars remain for 1000-char limit!
    prefix_overhead = len("org:0000000000000001@alias@@0")
    exact_1000_utf8_label = "é" * (1000 - prefix_overhead)  # 2 UTF-8 bytes/char, exact 1000 codepoints total
    over_1001_utf8_label = "é" * (1001 - prefix_overhead)  # 1001 codepoints -> MUST be dropped
    labels = pa.table(
        {
            "entity_id": ["org:0000000000000001"] * 4,
            "label_kind": ["dba", "alias", "alias", "alias"],
            "label": ["CAFE @ MAIN", "A:B", exact_1000_utf8_label, over_1001_utf8_label],
            "tenure": pa.array([0, 0, 0, 0], type=pa.int64()),
        }
    )
    tbl, stats = pp.build_search_entities_table(orgs, labels, people)
    assert stats["droppedOverlongKeys"] == 1
    assert stats["dedupedRows"] == 0
    assert stats["rowsBySource"]["entity_labels"] == 3
    lbl_keys = [r["member_key"] for r in tbl.to_pylist() if r["source_id"] == "entity_labels"]
    assert "org:0000000000000001@dba@CAFE @ MAIN@0" in lbl_keys
    assert "org:0000000000000001@alias@A:B@0" in lbl_keys
    exact_key = f"org:0000000000000001@alias@{exact_1000_utf8_label}@0"
    assert exact_key in lbl_keys
    assert len(exact_key) == 1000
    assert len(exact_key.encode("utf-8")) > 1000

    # Confirm DuckDB length(member_key) <= 1000 agrees with PyArrow utf8_length on multi-byte UTF-8
    written = pp._write_search_entities_parquet(tbl, tmp_path / "utf8_pack")
    con = duckdb.connect()
    try:
        max_len = con.execute(
            f"SELECT max(length(member_key)) FROM read_parquet('{written['path'].as_posix()}')"
        ).fetchone()
        assert max_len == (1000,)
    finally:
        con.close()


def test_search_entities_r2_refuses_local_dataset_json_and_publish_catalog_defaults_r2_uri(tmp_path: Path) -> None:
    """P1: publish_export_to_r2 refuses local-path dataset.json; publish_catalog emits r2://<bucket>/... by default."""
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")

    # 1. Local HTTP export produces a local-path input.parquet in dataset.json -> refused by publish_export_to_r2!
    local_out = tmp_path / "local_http_export"
    manifest_local = pp.export_public_release(
        cat_dir, local_out, base_url="http://127.0.0.1:9999/spicyentities", emit_v2=False, emit_legacy_v1=True
    )
    dm_local = json.loads((local_out / manifest_local["searchEntities"]["datasetManifest"]["path"]).read_text(encoding="utf-8"))
    assert Path(dm_local["input"]["parquet"]).is_absolute()
    with pytest.raises(ValueError, match="non-remote input\\.parquet"):
        pp.publish_export_to_r2(local_out, client=None, bucket="spicy-regs", prefix="spicyentities", dry_run=True)

    # 2. publish_catalog() with a bucket defaults dataset.json input.parquet to r2://<bucket>/<prefix>/releases/...
    stage_dir = tmp_path / "staged_r2"
    dry = pp.publish_catalog(
        cat_dir,
        staging_dir=stage_dir,
        client=None,
        bucket="spicy-regs",
        prefix="spicyentities",
        dry_run=True,
    )
    assert dry["dryRun"] is True
    staged_manifest = json.loads((stage_dir / "publication.v2.json").read_text(encoding="utf-8"))
    staged_dm = json.loads(
        (stage_dir / staged_manifest["searchEntities"]["datasetManifest"]["path"]).read_text(encoding="utf-8")
    )
    expected_r2_uri = (
        f"r2://spicy-regs/spicyentities/{staged_manifest['prefix']}/search_entities/"
        "source_id=*/shard_bucket=*/part-*.parquet"
    )
    assert staged_dm["input"]["parquet"] == expected_r2_uri

    # 3. _validate_search_dataset_manifest_doc rejects unknown top-level keys, non-string input, wrong identifiers/text
    bad_extra = {**staged_dm, "unexpected_extra_key": True}
    with pytest.raises(ValueError, match="unsupported top-level key"):
        pp._validate_search_dataset_manifest_doc(bad_extra)
    bad_non_str = {**staged_dm, "input": {"parquet": 12345}}
    with pytest.raises(ValueError, match="input\\.parquet must be a string"):
        pp._validate_search_dataset_manifest_doc(bad_non_str)
    bad_ident = {**staged_dm, "fields": {**staged_dm["fields"], "identifiers": "entity_id"}}
    with pytest.raises(ValueError, match="fields\\.identifiers must be 'identifiers'"):
        pp._validate_search_dataset_manifest_doc(bad_ident)
    bad_text = {**staged_dm, "fields": {**staged_dm["fields"], "text": ["canonical_name"]}}
    with pytest.raises(ValueError, match="fields\\.text must be"):
        pp._validate_search_dataset_manifest_doc(bad_text)

    # 4. Misplaced datasetManifest.path inside release_dir (outside search_entities/dataset.json) fails verify_export_dir
    misplaced_dir = tmp_path / "misplaced_dm"
    misplaced_manifest = pp.export_public_release(cat_dir, misplaced_dir, emit_v2=False, emit_legacy_v1=True)
    rel_dir = misplaced_dir / misplaced_manifest["prefix"]
    alt_dm = rel_dir / "alt-dataset.json"
    orig_dm_bytes = (rel_dir / pp.SEARCH_ENTITIES_DIR / pp.SEARCH_ENTITIES_DATASET_FILENAME).read_bytes()
    alt_dm.write_bytes(orig_dm_bytes)
    misplaced_manifest["searchEntities"]["datasetManifest"]["path"] = f"{misplaced_manifest['prefix']}/alt-dataset.json"
    (misplaced_dir / "publication.v1.json").write_text(json.dumps(misplaced_manifest, indent=2), encoding="utf-8")
    with pytest.raises(ValueError, match="must point to search_entities/dataset\\.json"):
        pp.verify_export_dir(misplaced_dir)




def _build_synthetic_v68_catalog(
    root: Path,
    *,
    release_id: str = "urn:spicyentities:release:seed-v68:abcdef123456",
    include_identifier_audience: bool = True,
    held_witness_audience: str = "internal_evidence_only",
    synthetic_seed_audience: str = "internal_evidence_only",
    episode_row_count: int = 2,
    include_mixed_audience_key: bool = False,
) -> tuple[Path, Path]:
    """Create a realistic seed-v68 compiled catalog (16 tables, array columns, entity_identifiers.audience)."""
    cat_dir = root / "catalog"
    data_dir = root / "data"
    cat_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    as_of_day = date(2026, 12, 22)
    now_ts = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)

    people = pa.table(
        {
            "person_id": [
                "person:0000000000000002",
                "person:0000000000000001",
                "person:9999999999999999",
            ],
            "canonical_name": ["Pelosi, Nancy", "Adams, John", "Private Citizen"],
            "normalized_name": ["nancy pelosi", "john adams", "private citizen"],
            "birth_year": pa.array([1940, 1955, 1980], type=pa.int64()),
            "primary_role": ["legislator", "lobbyist", "witness"],
            "status": ["active", "active", "active"],
            "audience": ["publishable", "publishable", "internal_evidence_only"],
        }
    )

    organizations = pa.table(
        {
            "org_id": [
                "org:0000000000000002",
                "org:0000000000000001",
                "org:9999999999999999",
                "org:9999999999999902",
            ],
            "canonical_name": [
                "Beta Subsidiary LLC",
                "Alpha Holdings Corp",
                "Private Family Trust",
                "Example Medical Association",
            ],
            "org_kind": ["corporation", "corporation", "corporation", "trade_association"],
            "parent_org_id": ["org:0000000000000001", None, None, None],
            "state": ["CA", "DE", "NV", "DC"],
            "country": ["US", "US", "US", "US"],
            "status": ["merged", "active", "active", "active"],
            "audience": ["publishable", "publishable", "internal_evidence_only", synthetic_seed_audience],
        }
    )

    gov_units = pa.table(
        {
            "gov_unit_id": pa.array(["gov_unit:0000000000000001"], type=pa.string()),
            "unit_kind": pa.array(["state"], type=pa.string()),
            "canonical_name": pa.array(["State of Delaware"], type=pa.string()),
            "parent_gov_unit_id": pa.array([None], type=pa.string()),
            "valid_from": pa.array([date(1787, 12, 7)], type=pa.date32()),
            "valid_through": pa.array([None], type=pa.date32()),
            "recorded_at": pa.array([now_ts], type=pa.timestamp("us", tz="UTC")),
            "source_sha256": pa.array(["a" * 64], type=pa.string()),
            "evidence_locator": pa.array(["census:state:10"], type=pa.string()),
            "audience": pa.array(["publishable"], type=pa.string()),
        }
    )
    gov_codes = pa.table(
        {
            "source_system": pa.array(["census_state_fips"], type=pa.string()),
            "source_identifier": pa.array(["10"], type=pa.string()),
            "gov_unit_id": pa.array(["gov_unit:0000000000000001"], type=pa.string()),
            "valid_from": pa.array([date(1787, 12, 7)], type=pa.date32()),
            "valid_through": pa.array([None], type=pa.date32()),
            "recorded_at": pa.array([now_ts], type=pa.timestamp("us", tz="UTC")),
            "source_sha256": pa.array(["a" * 64], type=pa.string()),
            "evidence_locator": pa.array(["census:state:10"], type=pa.string()),
            "audience": pa.array(["publishable"], type=pa.string()),
        }
    )
    gov_events = pa.table(
        {
            "gov_unit_id": pa.array(["gov_unit:0000000000000001"], type=pa.string()),
            "successor_id": pa.array(["gov_unit:0000000000000001"], type=pa.string()),
            "effective_on": pa.array([date(1787, 12, 7)], type=pa.date32()),
            "event_kind": pa.array(["created"], type=pa.string()),
            "recorded_at": pa.array([now_ts], type=pa.timestamp("us", tz="UTC")),
            "source_sha256": pa.array(["a" * 64], type=pa.string()),
            "evidence_locator": pa.array(["census:state:10"], type=pa.string()),
            "audience": pa.array(["publishable"], type=pa.string()),
        }
    )

    entity_resolution = pa.table(
        {
            "entity_id": [
                "org:0000000000000002",
                "person:0000000000000002",
                "person:0000000000000001",
                "org:0000000000000001",
                "gov_unit:0000000000000001",
                "person:9999999999999999",
            ],
            "entity_kind": ["organization", "person", "person", "organization", "gov_unit", "person"],
            "status": ["merged", "active", "active", "active", "active", "active"],
            "resolution_status": ["redirected", "current", "current", "current", "current", "current"],
            "current_entity_id": [
                "org:0000000000000001",
                "person:0000000000000002",
                "person:0000000000000001",
                "org:0000000000000001",
                "gov_unit:0000000000000001",
                "person:9999999999999999",
            ],
            "successor_entity_ids": pa.array([None] * 6, type=pa.string()),
            "current_successor_entity_ids": pa.array([None] * 6, type=pa.string()),
            "audience": [
                "publishable",
                "publishable",
                "publishable",
                "publishable",
                "publishable",
                "internal_evidence_only",
            ],
            "as_of": [as_of_day] * 6,
        }
    )

    # DocSpec SQL already computes identifier_count over publishable identifiers only:
    # person:0000000000000001 has 2 publishable identifiers (+ 1 internal held witness row excluded in SQL).
    person_crosswalk = pa.table(
        {
            "person_id": ["person:0000000000000002", "person:0000000000000001", "person:9999999999999999"],
            "as_of": pa.array([as_of_day] * 3, type=pa.date32()),
            "canonical_name": ["Pelosi, Nancy", "Adams, John", "Private Citizen"],
            "primary_role": ["legislator", "lobbyist", "witness"],
            "birth_year": pa.array([1940, 1955, 1980], type=pa.int64()),
            "status": ["active", "active", "active"],
            "audience": ["publishable", "publishable", "internal_evidence_only"],
            "bioguide_id": ["P000197", None, None],
            "fjc_nid": pa.array([None, None, None], type=pa.string()),
            "courtlistener_person_id": pa.array([None, None, None], type=pa.string()),
            "scdb_justice_id": pa.array([None, None, None], type=pa.string()),
            "fec_candidate_id": ["H8CA05035", None, None],
            "npi": pa.array([None, None, None], type=pa.string()),
            "identifier_count": pa.array([2, 2, 1], type=pa.int64()),
            "affiliation_count": pa.array([1, 0, 0], type=pa.int64()),
            "icpsr_id": ["15448", None, None],
            "fec_candidate_ids": pa.array([["H8CA05035", "H8CA12011"], None, None], type=pa.list_(pa.string())),
            "has_multiple_fec_candidates": pa.array([True, False, False], type=pa.bool_()),
            "icpsr_ids": pa.array([["15448"], None, None], type=pa.list_(pa.string())),
        }
    )

    organization_crosswalk = pa.table(
        {
            "org_id": [
                "org:0000000000000002",
                "org:0000000000000001",
                "org:9999999999999999",
                "org:9999999999999902",
            ],
            "as_of": pa.array([as_of_day] * 4, type=pa.date32()),
            "canonical_name": [
                "Beta Subsidiary LLC",
                "Alpha Holdings Corp",
                "Private Family Trust",
                "Example Medical Association",
            ],
            "org_kind": ["corporation", "corporation", "corporation", "trade_association"],
            "parent_org_id": ["org:0000000000000001", None, None, None],
            "status": ["merged", "active", "active", "active"],
            "audience": ["publishable", "publishable", "internal_evidence_only", synthetic_seed_audience],
            "agency_id": pa.array([None, None, None, None], type=pa.string()),
            "agency_code": pa.array([None, None, None, None], type=pa.string()),
            "uei": pa.array([None, None, None, None], type=pa.string()),
            "ein": pa.array([None, "410417775", "410417776", "999999902"], type=pa.string()),
            "sec_cik": pa.array([None, "0000123456", None, None], type=pa.string()),
            "fec_committee_id": pa.array([None, None, None, None], type=pa.string()),
            "lda_registrant_id": ["R-200", "R-100", "R-999", None],
            "lda_client_id": pa.array([None, None, None, None], type=pa.string()),
            "state": ["CA", "DE", "NV", "DC"],
            "country": ["US", "US", "US", "US"],
            "identifier_count": pa.array([1, 3, 2, 1], type=pa.int64()),
            "affiliated_person_count": pa.array([0, 1, 0, 0], type=pa.int64()),
            "regulations_gov_agency_codes": pa.array([None, ["ALPHA", "ALPHA-SUB"], None, None], type=pa.list_(pa.string())),
        }
    )

    id_cols: dict[str, Any] = {
        "entity_kind": [
            "person",
            "person",
            "person",
            "person",
            "person",
            "person",
            "organization",
            "organization",
            "organization",
            "organization",
            "organization",
            "organization",
            "organization",
        ],
        "source_system": [
            "bioguide",
            "wikidata",
            "lda_lobbyist",
            "ct_witness_appearance",
            "ct_witness_appearance",  # held revision key on publishable person
            "ct_witness_appearance",  # private person
            "sec_cik",
            "lda_registrant",
            "ein",  # real IRS roster publishable
            "lda_registrant",
            "lda_registrant",
            "ein",  # real IRS roster internal
            "ein",  # synthetic seed fixture ein=999999902
        ],
        "source_identifier": [
            "P000197",
            "Q170581",
            "10001",
            "ct:wit:pub-1",
            WITNESS_REVISION_HOLDS[0],
            "ct:wit:priv-9",
            "0000123456",
            "R-100",
            "410417775",
            "R-200",
            "R-999",
            "410417776",
            "999999902",
        ],
        "person_id": [
            "person:0000000000000002",
            "person:0000000000000002",
            "person:0000000000000001",
            "person:0000000000000001",
            "person:0000000000000001",
            "person:9999999999999999",
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        ],
        "org_id": [
            None,
            None,
            None,
            None,
            None,
            None,
            "org:0000000000000001",
            "org:0000000000000001",
            "org:0000000000000001",
            "org:0000000000000002",
            "org:9999999999999999",
            "org:9999999999999999",
            "org:9999999999999902",
        ],
        "is_primary": [True, False, True, False, False, True, True, False, False, True, True, False, True],
        "valid_from": pa.array([None] * 13, type=pa.date32()),
        "valid_through": pa.array([None] * 13, type=pa.date32()),
    }
    if include_identifier_audience:
        id_cols["audience"] = [
            "publishable",
            "publishable",
            "publishable",
            "publishable",
            held_witness_audience,
            "internal_evidence_only",
            "publishable",
            "publishable",
            "publishable",
            "publishable",
            "internal_evidence_only",
            "internal_evidence_only",
            synthetic_seed_audience,
        ]
    entity_identifiers = pa.table(id_cols)

    entity_labels = pa.table(
        {
            "entity_id": [
                "person:0000000000000002",
                "org:0000000000000001",
                "person:9999999999999999",
            ],
            "label_kind": ["canonical", "canonical", "canonical"],
            "label": ["Pelosi, Nancy", "Alpha Holdings Corp", "Private Citizen"],
            "tenure": pa.array([0, 0, 0], type=pa.int64()),
            "entity_kind": ["person", "organization", "person"],
            "valid_from": pa.array([None, None, None], type=pa.date32()),
            "valid_through": pa.array([None, None, None], type=pa.date32()),
        }
    )

    entity_lifecycle_events = pa.table(
        {
            "event_id": ["ev:2", "ev:1", "ev:priv"],
            "entity_id": ["org:0000000000000002", "org:0000000000000001", "person:9999999999999999"],
            "entity_kind": ["organization", "organization", "person"],
            "event_kind": ["renamed", "created", "created"],
            "effective_on": [date(2025, 6, 1), date(2020, 1, 1), date(2024, 1, 1)],
            "related_entity_id": ["org:0000000000000001", None, None],
            "evidence": ["seed:test#2", "seed:test#1", "seed:test#priv"],
        }
    )

    entity_redirects = pa.table(
        {
            "superseded_id": ["org:0000000000000002"],
            "entity_kind": ["organization"],
            "current_id": ["org:0000000000000001"],
            "reason": ["merged"],
            "since": [date(2026, 1, 1)],
        }
    )

    entity_judgements = pa.table(
        {
            "judgement_id": ["j:pub-pos", "j:priv-neg"],
            "entity_kind": ["person", "organization"],
            "left_source_system": ["bioguide", "sec_cik"],
            "left_source_identifier": ["P000197", "0000123456"],
            "right_source_system": ["wikidata", "lda_registrant"],
            "right_source_identifier": ["Q170581", "R-200"],
            "judgement": ["positive", "negative"],
            "evidence_grade": ["official_crosswalk", "adjudicated"],
            "method_version": ["v1", "v1"],
            "actor": ["pipeline", "reviewer"],
            "created_at": [now_ts, now_ts],
            "retracted_at": pa.array([None, None], type=pa.timestamp("us", tz="UTC")),
            "rationale": ["matched", "distinct"],
            "audience": ["publishable", "internal_evidence_only"],
        }
    )

    pr_rows: list[dict[str, Any]] = [
        {
            "relationship_key": "rk:pub-2",
            "as_of": as_of_day,
            "relationship_type": "ultimate_parent",
            "subject_kind": "organization",
            "subject_system": "lda_registrant",
            "subject_identifier": "R-200",
            "subject_entity_id": "org:0000000000000002",
            "object_kind": "organization",
            "object_system": "sec_cik",
            "object_identifier": "0000123456",
            "object_entity_id": "org:0000000000000001",
            "role_detail": "Subsidiary",
            "valid_from": date(2020, 1, 1),
            "valid_through": None,
            "is_current": True,
            "assumed_open": True,
            "asserted_by": "sec:exhibit21",
            "episode_count": 1,
            "date_precision": "year",
            "conflict": False,
            "audience": "publishable",
            "observation_span_mismatch": False,
        },
        {
            "relationship_key": "rk:priv-1",
            "as_of": as_of_day,
            "relationship_type": "employed_by",
            "subject_kind": "person",
            "subject_system": "ct_witness_appearance",
            "subject_identifier": "ct:wit:priv-9",
            "subject_entity_id": "person:9999999999999999",
            "object_kind": "organization",
            "object_system": "lda_registrant",
            "object_identifier": "R-999",
            "object_entity_id": "org:9999999999999999",
            "role_detail": "Employee",
            "valid_from": date(2024, 1, 1),
            "valid_through": None,
            "is_current": True,
            "assumed_open": True,
            "asserted_by": "internal:hr",
            "episode_count": 1,
            "date_precision": "exact_day",
            "conflict": False,
            "audience": "internal_evidence_only",
            "observation_span_mismatch": False,
        },
    ]

    ep_rows: list[dict[str, Any]] = [
        {
            "relationship_key": "rk:pub-2",
            "asserted_by": "sec:exhibit21",
            "episode_ordinal": 1,
            "as_of": as_of_day,
            "relationship_type": "ultimate_parent",
            "subject_kind": "organization",
            "subject_system": "lda_registrant",
            "subject_identifier": "R-200",
            "subject_entity_id": "org:0000000000000002",
            "object_kind": "organization",
            "object_system": "sec_cik",
            "object_identifier": "0000123456",
            "object_entity_id": "org:0000000000000001",
            "role_detail": "Subsidiary",
            "valid_from": date(2020, 1, 1),
            "valid_through": None,
            "end_kind": "open_as_of",
            "date_precision": "year",
            "date_basis": "publisher_stated",
            "observed_at": as_of_day,
            "evidence_locator": "sec_filings:ex21#1",
            "audience": "publishable",
        }
    ]
    # Deliberately unsorted order to verify exporter sorts by (relationship_key, asserted_by, episode_ordinal)
    if episode_row_count <= 2:
        pr_rows.append(
            {
                "relationship_key": "rk:pub-1",
                "as_of": as_of_day,
                "relationship_type": "committee_member",
                "subject_kind": "person",
                "subject_system": "bioguide",
                "subject_identifier": "P000197",
                "subject_entity_id": "person:0000000000000002",
                "object_kind": "organization",
                "object_system": "sec_cik",
                "object_identifier": "0000123456",
                "object_entity_id": "org:0000000000000001",
                "role_detail": "Chair",
                "valid_from": date(2023, 1, 3),
                "valid_through": None,
                "is_current": True,
                "assumed_open": False,
                "asserted_by": "congress:committees",
                "episode_count": episode_row_count,
                "date_precision": "exact_day",
                "conflict": False,
                "audience": "publishable",
                "observation_span_mismatch": False,
            }
        )
        for ordinal in range(episode_row_count, 0, -1):
            ep_rows.append(
                {
                    "relationship_key": "rk:pub-1",
                    "asserted_by": "congress:committees",
                    "episode_ordinal": ordinal,
                    "as_of": as_of_day,
                    "relationship_type": "committee_member",
                    "subject_kind": "person",
                    "subject_system": "bioguide",
                    "subject_identifier": "P000197",
                    "subject_entity_id": "person:0000000000000002",
                    "object_kind": "organization",
                    "object_system": "sec_cik",
                    "object_identifier": "0000123456",
                    "object_entity_id": "org:0000000000000001",
                    "role_detail": f"Committee Seat #{ordinal}",
                    "valid_from": date(2020 + (ordinal % 4), 1, 3),
                    "valid_through": date(2021 + (ordinal % 4), 1, 3) if ordinal % 2 == 1 else None,
                    "end_kind": "exact" if ordinal % 2 == 1 else "open_as_of",
                    "date_precision": "exact_day",
                    "date_basis": "publisher_stated",
                    "observed_at": as_of_day,
                    "evidence_locator": f"congress_committee_members:row-{ordinal:04d}",
                    "audience": "publishable",
                }
            )
    else:
        for ordinal in range(episode_row_count, 0, -1):
            rk = f"rk:pub-ep-{ordinal:03d}"
            pr_rows.append(
                {
                    "relationship_key": rk,
                    "as_of": as_of_day,
                    "relationship_type": "committee_member",
                    "subject_kind": "person",
                    "subject_system": "bioguide",
                    "subject_identifier": f"P000{ordinal:03d}",
                    "subject_entity_id": "person:0000000000000002",
                    "object_kind": "organization",
                    "object_system": "sec_cik",
                    "object_identifier": f"000012{ordinal:04d}",
                    "object_entity_id": "org:0000000000000001",
                    "role_detail": f"Committee Seat #{ordinal}",
                    "valid_from": date(2020 + (ordinal % 4), 1, 3),
                    "valid_through": date(2021 + (ordinal % 4), 1, 3) if ordinal % 2 == 1 else None,
                    "is_current": ordinal % 2 == 0,
                    "assumed_open": False,
                    "asserted_by": "congress:committees",
                    "episode_count": 1,
                    "date_precision": "exact_day",
                    "conflict": False,
                    "audience": "publishable",
                    "observation_span_mismatch": False,
                }
            )
            ep_rows.append(
                {
                    "relationship_key": rk,
                    "asserted_by": "congress:committees",
                    "episode_ordinal": 1,
                    "as_of": as_of_day,
                    "relationship_type": "committee_member",
                    "subject_kind": "person",
                    "subject_system": "bioguide",
                    "subject_identifier": f"P000{ordinal:03d}",
                    "subject_entity_id": "person:0000000000000002",
                    "object_kind": "organization",
                    "object_system": "sec_cik",
                    "object_identifier": f"000012{ordinal:04d}",
                    "object_entity_id": "org:0000000000000001",
                    "role_detail": f"Committee Seat #{ordinal}",
                    "valid_from": date(2020 + (ordinal % 4), 1, 3),
                    "valid_through": date(2021 + (ordinal % 4), 1, 3) if ordinal % 2 == 1 else None,
                    "end_kind": "exact" if ordinal % 2 == 1 else "open_as_of",
                    "date_precision": "exact_day",
                    "date_basis": "publisher_stated",
                    "observed_at": as_of_day,
                    "evidence_locator": f"congress_committee_members:row-{ordinal:04d}",
                    "audience": "publishable",
                }
            )

    if include_mixed_audience_key:
        # Mixed-audience relationship_key: projected_relationships is internal_evidence_only because one episode
        # is internal, while another episode on the same key is publishable (must NOT leak as an orphan!).
        pr_rows.append(
            {
                "relationship_key": "rk:mixed-1",
                "as_of": as_of_day,
                "relationship_type": "committee_member",
                "subject_kind": "person",
                "subject_system": "bioguide",
                "subject_identifier": "P000197",
                "subject_entity_id": "person:0000000000000002",
                "object_kind": "organization",
                "object_system": "sec_cik",
                "object_identifier": "0000123456",
                "object_entity_id": "org:0000000000000001",
                "role_detail": "Mixed Audience Role",
                "valid_from": date(2021, 1, 3),
                "valid_through": None,
                "is_current": True,
                "assumed_open": False,
                "asserted_by": "congress:committees",
                "episode_count": 2,
                "date_precision": "exact_day",
                "conflict": False,
                "audience": "internal_evidence_only",
                "observation_span_mismatch": False,
            }
        )
        ep_rows.extend(
            [
                {
                    "relationship_key": "rk:mixed-1",
                    "asserted_by": "congress:committees",
                    "episode_ordinal": 1,
                    "as_of": as_of_day,
                    "relationship_type": "committee_member",
                    "subject_kind": "person",
                    "subject_system": "bioguide",
                    "subject_identifier": "P000197",
                    "subject_entity_id": "person:0000000000000002",
                    "object_kind": "organization",
                    "object_system": "sec_cik",
                    "object_identifier": "0000123456",
                    "object_entity_id": "org:0000000000000001",
                    "role_detail": "Mixed Audience Public Episode",
                    "valid_from": date(2021, 1, 3),
                    "valid_through": date(2022, 1, 3),
                    "end_kind": "exact",
                    "date_precision": "exact_day",
                    "date_basis": "publisher_stated",
                    "observed_at": as_of_day,
                    "evidence_locator": "congress_committee_members:mixed-1",
                    "audience": "publishable",
                },
                {
                    "relationship_key": "rk:mixed-1",
                    "asserted_by": "congress:committees",
                    "episode_ordinal": 2,
                    "as_of": as_of_day,
                    "relationship_type": "committee_member",
                    "subject_kind": "person",
                    "subject_system": "bioguide",
                    "subject_identifier": "P000197",
                    "subject_entity_id": "person:0000000000000002",
                    "object_kind": "organization",
                    "object_system": "sec_cik",
                    "object_identifier": "0000123456",
                    "object_entity_id": "org:0000000000000001",
                    "role_detail": "Mixed Audience Internal Episode",
                    "valid_from": date(2023, 1, 3),
                    "valid_through": None,
                    "end_kind": "open_as_of",
                    "date_precision": "exact_day",
                    "date_basis": "publisher_stated",
                    "observed_at": as_of_day,
                    "evidence_locator": "congress_committee_members:mixed-2",
                    "audience": "internal_evidence_only",
                },
            ]
        )

    pr_schema = pa.schema(
        [
            pa.field("relationship_key", pa.string()),
            pa.field("as_of", pa.date32()),
            pa.field("relationship_type", pa.string()),
            pa.field("subject_kind", pa.string()),
            pa.field("subject_system", pa.string()),
            pa.field("subject_identifier", pa.string()),
            pa.field("subject_entity_id", pa.string()),
            pa.field("object_kind", pa.string()),
            pa.field("object_system", pa.string()),
            pa.field("object_identifier", pa.string()),
            pa.field("object_entity_id", pa.string()),
            pa.field("role_detail", pa.string()),
            pa.field("valid_from", pa.date32()),
            pa.field("valid_through", pa.date32()),
            pa.field("is_current", pa.bool_()),
            pa.field("assumed_open", pa.bool_()),
            pa.field("asserted_by", pa.string()),
            pa.field("episode_count", pa.int64()),
            pa.field("date_precision", pa.string()),
            pa.field("conflict", pa.bool_()),
            pa.field("audience", pa.string()),
            pa.field("observation_span_mismatch", pa.bool_()),
        ]
    )
    projected_relationships = pa.Table.from_pylist(pr_rows, schema=pr_schema)
    ep_rows.append(
        {
            "relationship_key": "rk:priv-1",
            "asserted_by": "internal:hr",
            "episode_ordinal": 1,
            "as_of": as_of_day,
            "relationship_type": "employed_by",
            "subject_kind": "person",
            "subject_system": "ct_witness_appearance",
            "subject_identifier": "ct:wit:priv-9",
            "subject_entity_id": "person:9999999999999999",
            "object_kind": "organization",
            "object_system": "lda_registrant",
            "object_identifier": "R-999",
            "object_entity_id": "org:9999999999999999",
            "role_detail": "Private Role",
            "valid_from": date(2024, 1, 1),
            "valid_through": None,
            "end_kind": "unknown",
            "date_precision": "exact_day",
            "date_basis": "publisher_stated",
            "observed_at": as_of_day,
            "evidence_locator": "internal_hr:row-1",
            "audience": "internal_evidence_only",
        }
    )
    ep_schema = pa.schema(
        [
            pa.field("relationship_key", pa.string()),
            pa.field("asserted_by", pa.string()),
            pa.field("episode_ordinal", pa.int64()),
            pa.field("as_of", pa.date32()),
            pa.field("relationship_type", pa.string()),
            pa.field("subject_kind", pa.string()),
            pa.field("subject_system", pa.string()),
            pa.field("subject_identifier", pa.string()),
            pa.field("subject_entity_id", pa.string()),
            pa.field("object_kind", pa.string()),
            pa.field("object_system", pa.string()),
            pa.field("object_identifier", pa.string()),
            pa.field("object_entity_id", pa.string()),
            pa.field("role_detail", pa.string()),
            pa.field("valid_from", pa.date32()),
            pa.field("valid_through", pa.date32()),
            pa.field("end_kind", pa.string()),
            pa.field("date_precision", pa.string()),
            pa.field("date_basis", pa.string()),
            pa.field("observed_at", pa.date32()),
            pa.field("evidence_locator", pa.string()),
            pa.field("audience", pa.string()),
        ]
    )
    relationship_episodes = pa.Table.from_pylist(ep_rows, schema=ep_schema)

    witness_appearance_decisions = pa.table(
        {
            "decision_event_id": ["wd:pub-1", "wd:priv-1"],
            "as_of": pa.array([as_of_day, as_of_day], type=pa.date32()),
            "decision": ["accepted", "rejected"],
            "rule": ["ratified@v1", "quarantined@v1"],
            "witness_key": ["ct:wit:pub-1", "ct:wit:priv-9"],
            "witness_key_status": ["live", "live"],
            "witness_key_current": ["ct:wit:pub-1", "ct:wit:priv-9"],
            "lda_lobbyist_id": ["10001", None],
            "occasion": ["119-senate-test", "119-house-priv"],
            "appearance_source": ["senate", "house"],
            "meeting_event_id": pa.array([1001, 1002], type=pa.int64()),
            "chamber": ["senate", "house"],
            "house_event_id": pa.array([None, 2002], type=pa.int64()),
            "ct_person_key_display": ["1111111111111111", "2222222222222222"],
            "queue_id": ["rq-0001", "rq-0002"],
            "disposition": ["closed", "closed"],
            "ruling": ["ratified", "quarantined"],
            "audience": ["publishable", "internal_evidence_only"],
        }
    )

    table_map = {
        "people": people,
        "organizations": organizations,
        "entity_resolution": entity_resolution,
        "person_crosswalk": person_crosswalk,
        "organization_crosswalk": organization_crosswalk,
        "entity_identifiers": entity_identifiers,
        "entity_labels": entity_labels,
        "entity_lifecycle_events": entity_lifecycle_events,
        "entity_redirects": entity_redirects,
        "entity_judgements": entity_judgements,
        "projected_relationships": projected_relationships,
        "witness_appearance_decisions": witness_appearance_decisions,
        "government_units": gov_units,
        "government_unit_codes": gov_codes,
        "government_unit_events": gov_events,
        "relationship_episodes": relationship_episodes,
    }

    versions = []
    for spec in pp.publication_tables(release_id):
        dest = data_dir / "tables" / spec.layer / spec.source_filename
        digest = _write_src_table(dest, table_map[spec.name])
        versions.append({"dataset": spec.dataset_key, "reference": {"value": {"sha256": digest}}})

    ddk_doc = {"releases": [{"id": release_id}], "versions": versions}
    ddk_path = cat_dir / "catalog.ddk.json"
    ddk_path.write_text(json.dumps(ddk_doc, indent=2), encoding="utf-8")
    lock_doc = {
        "releaseId": release_id,
        "extensions": {
            "urn:ddk:catalog:output-set": [
                {"path": "catalog.ddk.json", "sha256": _sha256_file(ddk_path), "role": "catalog"}
            ]
        },
    }
    (cat_dir / "catalog.lock.json").write_text(json.dumps(lock_doc, indent=2), encoding="utf-8")
    return cat_dir, data_dir


def test_v68_readonly_export_filters_entity_identifiers_audience_without_post_docspec_mutation(
    tmp_path: Path,
) -> None:
    """Wave 2B: post-DocSpec mutation helpers are deleted and rev >= 68 export is strictly read-only."""
    assert not hasattr(pp, "_hold_revised_witnesses")
    assert not hasattr(pp, "_public_identifier_counts")

    # 1. Read-only seed-v68 export filters entity_identifiers.audience == 'publishable' without mutating crosswalk counts.
    cat_dir, data_dir = _build_synthetic_v68_catalog(tmp_path / "ok")
    out_dir = tmp_path / "out_ok"
    manifest = pp.export_public_release(
        cat_dir, out_dir, data_dir=data_dir, published_at="2026-12-22T00:00:00Z", emit_v2=False, emit_legacy_v1=True
    )
    assert len(manifest["tables"]) == 16
    assert "relationship_episodes" in manifest["tables"]
    rel_dir = out_dir / manifest["prefix"]

    exported_ids = pq.read_table(rel_dir / "entity_identifiers.parquet")
    assert set(exported_ids["audience"].to_pylist()) == {"publishable"}
    assert WITNESS_REVISION_HOLDS[0] not in exported_ids["source_identifier"].to_pylist()
    assert "999999902" not in exported_ids["source_identifier"].to_pylist()

    # person_crosswalk.identifier_count MUST remain untouched (2, 2) — never decremented in publish_public!
    pcw = pq.read_table(rel_dir / "person_crosswalk.parquet")
    counts_by_person = dict(zip(pcw["person_id"].to_pylist(), pcw["identifier_count"].to_pylist(), strict=True))
    assert counts_by_person == {
        "person:0000000000000001": 2,
        "person:0000000000000002": 2,
    }
    ep = pq.read_table(rel_dir / "relationship_episodes.parquet")
    assert "episode_evidence" not in pq.read_table(rel_dir / "projected_relationships.parquet").column_names
    assert ep.num_rows == 3
    assert list(zip(ep["relationship_key"].to_pylist(), ep["episode_ordinal"].to_pylist(), strict=True)) == [
        ("rk:pub-1", 1),
        ("rk:pub-1", 2),
        ("rk:pub-2", 1),
    ]
    assert set(ep["audience"].to_pylist()) == {"publishable"}
    assert pp.verify_export_dir(out_dir)["audit"]["passed"] is True

    # 1b. Mixed-audience relationship_key: orphaned publishable episode on an internal projected key is withheld
    #     from relationship_episodes.parquet and counted as internal in coverage_ledger.json!
    cat_mixed, data_mixed = _build_synthetic_v68_catalog(tmp_path / "mixed", include_mixed_audience_key=True)
    out_mixed = tmp_path / "out_mixed"
    man_mixed = pp.export_public_release(
        cat_mixed, out_mixed, data_dir=data_mixed, published_at="2026-12-22T00:00:00Z", emit_v2=False, emit_legacy_v1=True
    )
    rel_mixed = out_mixed / man_mixed["prefix"]
    pr_mixed = pq.read_table(rel_mixed / "projected_relationships.parquet")
    ep_mixed = pq.read_table(rel_mixed / "relationship_episodes.parquet")
    assert "rk:mixed-1" not in pr_mixed["relationship_key"].to_pylist()
    assert "rk:mixed-1" not in ep_mixed["relationship_key"].to_pylist()
    assert set(ep_mixed["relationship_key"].to_pylist()) == set(pr_mixed["relationship_key"].to_pylist())
    mixed_ledger = json.loads((out_mixed / pp.COVERAGE_LEDGER_FILENAME).read_text(encoding="utf-8"))
    assert mixed_ledger["relationships"]["total"] == 4
    assert mixed_ledger["relationships"]["publishable"] == 2
    assert mixed_ledger["relationships"]["internal"] == 2
    assert mixed_ledger["relationships"]["episodes"] == {"total": 6, "publishable": 3, "internal": 3}
    assert pp.verify_export_dir(out_mixed)["audit"]["passed"] is True

    # 2. Fail closed with ValueError if entity_identifiers.audience is missing on rev >= 68.
    cat_no_aud, data_no_aud = _build_synthetic_v68_catalog(
        tmp_path / "missing_aud", include_identifier_audience=False
    )
    with pytest.raises(ValueError, match="missing required 'audience' column"):
        pp.export_public_release(cat_no_aud, tmp_path / "out_missing_aud", data_dir=data_no_aud)

    # 3. Fail closed with PrivacyAuditError if a held witness key is marked publishable on rev >= 68.
    cat_held_pub, data_held_pub = _build_synthetic_v68_catalog(
        tmp_path / "held_pub", held_witness_audience="publishable"
    )
    with pytest.raises(pp.PrivacyAuditError, match="Revised witness appearance"):
        pp.export_public_release(cat_held_pub, tmp_path / "out_held_pub", data_dir=data_held_pub)


@mock_aws
def test_v68_coverage_ledger_sidecar_and_r2_upload_order(tmp_path: Path) -> None:
    """Wave 2B: coverage_ledger.json sidecar has strictly aggregate zero-PII counts and uploads before resolver_pack."""
    # 1. Seed-v30 writes root coverage_ledger.json locally without changing publication.v1.json or R2 upload count.
    cat_v30, data_v30 = _build_synthetic_catalog(tmp_path / "v30")
    out_v30 = tmp_path / "out_v30"
    man_v30 = pp.export_public_release(cat_v30, out_v30, data_dir=data_v30, published_at="2026-12-22T00:00:00Z")
    assert "coverageLedger" not in man_v30
    assert (out_v30 / pp.COVERAGE_LEDGER_FILENAME).is_file()
    v30_ledger = json.loads((out_v30 / pp.COVERAGE_LEDGER_FILENAME).read_text(encoding="utf-8"))
    assert v30_ledger["schemaVersion"] == pp.COVERAGE_LEDGER_SCHEMA_VERSION
    assert v30_ledger["releaseId"] == man_v30["releaseId"]

    # 2. Seed-v68 writes root + release coverage_ledger.json and references it via manifest["coverageLedger"].
    cat_v68, data_v68 = _build_synthetic_v68_catalog(tmp_path / "v68")
    out_v68 = tmp_path / "out_v68"
    man_v68 = pp.export_public_release(
        cat_v68,
        out_v68,
        data_dir=data_v68,
        published_at="2026-12-22T00:00:00Z",
        r2_bucket="spicygov-v68-test",
        emit_v2=False,
        emit_legacy_v1=True,
    )
    cl_entry = man_v68["coverageLedger"]
    assert cl_entry["path"] == f"{man_v68['prefix']}/{pp.COVERAGE_LEDGER_FILENAME}"
    assert cl_entry["url"] == f"{man_v68['baseUrl']}/{cl_entry['path']}"

    root_cl = out_v68 / pp.COVERAGE_LEDGER_FILENAME
    rel_cl = out_v68 / cl_entry["path"]
    assert root_cl.read_bytes() == rel_cl.read_bytes()
    assert len(rel_cl.read_bytes()) == cl_entry["bytes"]
    assert _sha256_file(rel_cl) == cl_entry["sha256"]

    cl_text = rel_cl.read_text(encoding="utf-8")
    cl_doc = json.loads(cl_text)
    assert cl_doc["schemaVersion"] == "spicyentities.coverage_ledger.v1"
    assert cl_doc["releaseId"] == man_v68["releaseId"]
    assert cl_doc["lockSha256"] == man_v68["lockSha256"]
    assert cl_doc["asOf"] == "2026-12-22"
    assert cl_doc["generatedAt"] == "2026-12-22T00:00:00Z"
    assert cl_doc["entities"]["people"]["total"] == 3
    assert cl_doc["entities"]["people"]["publishable"] == 2
    assert cl_doc["entities"]["people"]["internal"] == 1
    assert cl_doc["entities"]["people"]["byPrimaryRole"]["witness"] == {
        "total": 1,
        "publishable": 0,
        "internal": 1,
    }
    assert cl_doc["entities"]["organizations"]["total"] == 4
    assert cl_doc["entities"]["organizations"]["publishable"] == 2
    assert cl_doc["entities"]["organizations"]["internal"] == 2
    assert cl_doc["identifiers"]["total"] == 13
    assert cl_doc["identifiers"]["publishable"] == 8
    assert cl_doc["identifiers"]["internal"] == 5
    assert cl_doc["identifiers"]["heldWitnessRevisionKeys"] == 1
    assert cl_doc["relationships"]["total"] == 3
    assert cl_doc["relationships"]["publishable"] == 2
    assert cl_doc["relationships"]["internal"] == 1
    assert cl_doc["relationships"]["episodes"] == {"total": 4, "publishable": 3, "internal": 1}
    synth = cl_doc["syntheticSeedNotes"]
    assert synth["publicRows"] == 0
    assert synth["constructedFixtures"][0]["identifierValue"] == "999999902"
    assert synth["constructedFixtures"][0]["label"] == "Example Medical Association"
    assert synth["constructedFixtures"][0]["internalRows"] == 1
    assert synth["constructedFixtures"][0]["publicRows"] == 0
    assert synth["irsRosterEinIdentifiers"] == {"sourceSystem": "ein", "total": 3, "publishable": 1, "internal": 2}

    # Strictly aggregate counts: zero private names, zero opaque entity IDs, zero held witness hex keys.
    for forbidden in ("Private Citizen", "Private Family Trust", "person:0000000000000001", "org:0000000000000001", WITNESS_REVISION_HOLDS[0]):
        assert forbidden not in cl_text

    # 3. Synthetic ein=999999902 leaking as publishable fails export fail-closed!
    cat_leak, data_leak = _build_synthetic_v68_catalog(
        tmp_path / "synth_leak", synthetic_seed_audience="publishable"
    )
    with pytest.raises(pp.PrivacyAuditError, match="999999902"):
        pp.export_public_release(cat_leak, tmp_path / "out_synth_leak", data_dir=data_leak)

    # 4. verify_export_dir fails closed on missing coverageLedger, root/release mismatch, or injected private path.
    bad_dir = tmp_path / "bad_cl"
    pp.export_public_release(
        cat_v68, bad_dir, data_dir=data_v68, published_at="2026-12-22T00:00:00Z", emit_v2=False, emit_legacy_v1=True
    )
    (bad_dir / pp.COVERAGE_LEDGER_FILENAME).write_text("{}\n", encoding="utf-8")
    with pytest.raises(ValueError, match="disagrees with release"):
        pp.verify_export_dir(bad_dir)

    poisoned_doc = dict(cl_doc)
    poisoned_doc["syntheticSeedNotes"] = {
        **cl_doc["syntheticSeedNotes"],
        "constructedFixtures": [
            {
                **cl_doc["syntheticSeedNotes"]["constructedFixtures"][0],
                "note": "leaked " + "/" + "Users/dev/private.parquet",
            }
        ],
    }
    poisoned_bytes = (json.dumps(poisoned_doc, indent=2, sort_keys=True) + "\n").encode("utf-8")
    (bad_dir / pp.COVERAGE_LEDGER_FILENAME).write_bytes(poisoned_bytes)
    (bad_dir / cl_entry["path"]).write_bytes(poisoned_bytes)
    bad_man = json.loads((bad_dir / "publication.v1.json").read_text(encoding="utf-8"))
    bad_man["coverageLedger"]["bytes"] = len(poisoned_bytes)
    bad_man["coverageLedger"]["sha256"] = hashlib.sha256(poisoned_bytes).hexdigest()
    (bad_dir / "publication.v1.json").write_text(json.dumps(bad_man, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    with pytest.raises(pp.PrivacyAuditError, match="forbidden private path"):
        pp.verify_export_dir(bad_dir)

    no_cl_man = dict(bad_man)
    no_cl_man.pop("coverageLedger")
    (bad_dir / "publication.v1.json").write_text(json.dumps(no_cl_man, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    with pytest.raises(ValueError, match="missing required coverageLedger"):
        pp.verify_export_dir(bad_dir)

    # 4b. Tightened _validate_coverage_ledger_doc checks: unexpected keys, uppercase held witness key,
    #     non-internal constructed fixture audience, and breakdown sum mismatch.
    extra_top = {**cl_doc, "privateNames": ["Alice"]}
    with pytest.raises(ValueError, match="unexpected key"):
        pp._validate_coverage_ledger_doc(extra_top, json.dumps(extra_top))

    extra_nested = {
        **cl_doc,
        "entities": {
            **cl_doc["entities"],
            "people": {**cl_doc["entities"]["people"], "secretField": 1},
        },
    }
    with pytest.raises(ValueError, match="unexpected key"):
        pp._validate_coverage_ledger_doc(extra_nested, json.dumps(extra_nested))

    upper_held = {
        **cl_doc,
        "syntheticSeedNotes": {
            **cl_doc["syntheticSeedNotes"],
            "constructedFixtures": [
                {
                    **cl_doc["syntheticSeedNotes"]["constructedFixtures"][0],
                    "note": f"leaked {WITNESS_REVISION_HOLDS[0].upper()}",
                }
            ],
        },
    }
    with pytest.raises(pp.PrivacyAuditError, match="held witness revision keys"):
        pp._validate_coverage_ledger_doc(upper_held, json.dumps(upper_held))

    bad_fixture_aud = {
        **cl_doc,
        "syntheticSeedNotes": {
            **cl_doc["syntheticSeedNotes"],
            "constructedFixtures": [
                {
                    **cl_doc["syntheticSeedNotes"]["constructedFixtures"][0],
                    "audience": "publishable",
                }
            ],
        },
    }
    with pytest.raises(pp.PrivacyAuditError, match="internal_evidence_only"):
        pp._validate_coverage_ledger_doc(bad_fixture_aud, json.dumps(bad_fixture_aud))

    bad_sum = {
        **cl_doc,
        "entities": {
            **cl_doc["entities"],
            "people": {
                **cl_doc["entities"]["people"],
                "byPrimaryRole": {
                    **cl_doc["entities"]["people"]["byPrimaryRole"],
                    "witness": {"total": 99, "publishable": 0, "internal": 99},
                },
            },
        },
    }
    with pytest.raises(ValueError, match="sums"):
        pp._validate_coverage_ledger_doc(bad_sum, json.dumps(bad_sum))

    # 5. R2 upload order on seed-v68: coverage_ledger uploaded BEFORE resolver_pack and publication.v1.json!
    bucket = "spicygov-v68-test"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)
    dry = pp.publish_export_to_r2(out_v68, client=s3, bucket=bucket, prefix="spicyentities", dry_run=True)
    expected_cl_key = f"spicyentities/{cl_entry['path']}"
    assert dry["plannedCoverageLedgerKey"] == expected_cl_key

    receipt = pp.publish_export_to_r2(out_v68, client=s3, bucket=bucket, prefix="spicyentities")
    assert receipt["selectionVerified"] is True
    assert receipt["uploaded"][-1] == "spicyentities/publication.v1.json"
    immutable_puts = receipt["uploaded"][:-1]
    pack_keys = [
        f"{receipt['resolver']['prefix']}/{DATABASE}",
        f"{receipt['resolver']['prefix']}/{SEAL}",
    ]
    assert immutable_puts[-2:] == pack_keys
    assert expected_cl_key in immutable_puts[:-2]
    cl_head = s3.head_object(Bucket=bucket, Key=expected_cl_key)
    assert cl_head["CacheControl"] == pp.CACHE_CONTROL_IMMUTABLE
    assert cl_head["ContentType"] == "application/json"

    # Re-publish is idempotent: coverage_ledger is skipped on repeat upload.
    receipt2 = pp.publish_export_to_r2(out_v68, client=s3, bucket=bucket, prefix="spicyentities")
    assert expected_cl_key in receipt2["skipped"]


def test_v68_relationship_episodes_audit_and_selective_dictionary_encoding(tmp_path: Path) -> None:
    """Wave 2B: verify selective dict encoding on v68 arrays/episodes and fail-closed episode/witness audits."""
    cat_dir, data_dir = _build_synthetic_v68_catalog(tmp_path / "cat", episode_row_count=20)
    out_dir = tmp_path / "out"
    manifest = pp.export_public_release(
        cat_dir, out_dir, data_dir=data_dir, published_at="2026-12-22T00:00:00Z", emit_v2=False, emit_legacy_v1=True
    )
    rel_dir = out_dir / manifest["prefix"]

    # 1. Verify selective dictionary encoding on array columns & relationship_episodes
    def _dict_flags(path: Path) -> dict[str, bool]:
        pf = pq.ParquetFile(path)
        rg = pf.metadata.row_group(0)
        return {rg.column(i).path_in_schema: rg.column(i).has_dictionary_page for i in range(rg.num_columns)}

    pcw_dict = _dict_flags(rel_dir / "person_crosswalk.parquet")
    assert pcw_dict["fec_candidate_ids.list.element"] is False
    assert pcw_dict["icpsr_ids.list.element"] is False

    ocw_dict = _dict_flags(rel_dir / "organization_crosswalk.parquet")
    assert ocw_dict["regulations_gov_agency_codes.list.element"] is False

    ep_path = rel_dir / "relationship_episodes.parquet"
    ep_dict = _dict_flags(ep_path)
    for no_dict_col in (
        "relationship_key",
        "evidence_locator",
        "subject_identifier",
        "object_identifier",
        "subject_entity_id",
        "object_entity_id",
        "role_detail",
    ):
        assert ep_dict[no_dict_col] is False, f"{no_dict_col} must NOT be dictionary-encoded"
    for low_card_col in (
        "end_kind",
        "date_precision",
        "date_basis",
        "relationship_type",
        "audience",
        "asserted_by",
    ):
        assert ep_dict[low_card_col] is True, f"{low_card_col} should be dictionary-encoded"
    ep_pf = pq.ParquetFile(ep_path)
    for i in range(ep_pf.metadata.row_group(0).num_columns):
        col_meta = ep_pf.metadata.row_group(0).column(i)
        if col_meta.has_dictionary_page and col_meta.dictionary_page_offset is not None:
            dict_bytes = col_meta.data_page_offset - col_meta.dictionary_page_offset
            assert dict_bytes < 48 * 1024

    # 2. Fail-closed audit mutations on relationship_episodes.parquet
    ep_orig_bytes = ep_path.read_bytes()
    ep_orig = pq.read_table(ep_path)

    def _mutate_episodes(rows_override: list[dict[str, Any]], *, drop_col: str | None = None, sort: bool = True) -> None:
        tbl = pa.Table.from_pylist(rows_override, schema=ep_orig.schema)
        if drop_col is not None:
            tbl = tbl.drop([drop_col])
        if sort:
            pp._write_optimized_parquet(tbl, ep_path, pp.PUBLIC_TABLE_MAP["relationship_episodes"].sort_keys)
        else:
            pq.write_table(tbl, ep_path, compression="zstd", write_page_index=True)

    base_rows = ep_orig.to_pylist()
    try:
        # Invalid end_kind
        bad_ek = [dict(r) for r in base_rows]
        bad_ek[0]["end_kind"] = "invented_kind"
        _mutate_episodes(bad_ek)
        with pytest.raises(pp.PrivacyAuditError, match="invalid end_kind"):
            pp.audit_export_dir(rel_dir)

        # Missing required column
        _mutate_episodes(base_rows, drop_col="evidence_locator")
        with pytest.raises(pp.PrivacyAuditError, match="missing required column"):
            pp.audit_export_dir(rel_dir)

        # Non-publishable audience
        bad_aud = [dict(r) for r in base_rows]
        bad_aud[0]["audience"] = "internal_evidence_only"
        _mutate_episodes(bad_aud)
        with pytest.raises(pp.PrivacyAuditError, match="audience != 'publishable'"):
            pp.audit_export_dir(rel_dir)

        # Non-publishable endpoint
        bad_ep_id = [dict(r) for r in base_rows]
        bad_ep_id[0]["subject_entity_id"] = "person:9999999999999999"
        _mutate_episodes(bad_ep_id)
        with pytest.raises(pp.PrivacyAuditError, match="outside publishable set"):
            pp.audit_export_dir(rel_dir)

        # Statutory violation (forbidden predicate AND contribution table locator)
        bad_stat = [dict(r) for r in base_rows]
        bad_stat[0]["relationship_type"] = "contributed_to"
        _mutate_episodes(bad_stat)
        with pytest.raises(pp.PrivacyAuditError, match="forbidden or unregistered relationship predicate"):
            pp.audit_export_dir(rel_dir)

        bad_loc = [dict(r) for r in base_rows]
        bad_loc[0]["evidence_locator"] = "spicy-regs:fec_receipts@2026#row-1"
        _mutate_episodes(bad_loc)
        with pytest.raises(pp.PrivacyAuditError, match="52 U\\.S\\.C\\. 30111"):
            pp.audit_export_dir(rel_dir)

        # Held witness revision key
        bad_wit = [dict(r) for r in base_rows]
        bad_wit[0]["subject_system"] = "ct_witness_appearance"
        bad_wit[0]["subject_identifier"] = WITNESS_REVISION_HOLDS[0]
        _mutate_episodes(bad_wit)
        with pytest.raises(pp.PrivacyAuditError, match="Revised witness appearance"):
            pp.audit_export_dir(rel_dir)

        # Held hearing representation
        bad_rep = [dict(r) for r in base_rows]
        bad_rep[0]["relationship_type"] = "testified_representing"
        bad_rep[0]["subject_system"] = "ct_witness_appearance"
        bad_rep[0]["subject_identifier"] = REPRESENTATION_HOLDS[0]
        _mutate_episodes(bad_rep)
        with pytest.raises(pp.PrivacyAuditError, match="Unsupported hearing representation"):
            pp.audit_export_dir(rel_dir)

        # Disputed hearing UEI
        bad_uei = [dict(r) for r in base_rows]
        bad_uei[0]["relationship_type"] = "testified_representing"
        bad_uei[0]["object_system"] = "sam"
        bad_uei[0]["object_identifier"] = DISPUTED_HEARING_UEIS[0]
        _mutate_episodes(bad_uei)
        with pytest.raises(pp.PrivacyAuditError, match="Disputed hearing target UEI"):
            pp.audit_export_dir(rel_dir)

        # Unsorted rows
        _mutate_episodes(list(reversed(base_rows)), sort=False)
        with pytest.raises(pp.PrivacyAuditError, match="not sorted"):
            pp.audit_export_dir(rel_dir)

        # Orphaned relationship_key in relationship_episodes (absent from projected_relationships)
        orphan_rows = [dict(r) for r in base_rows]
        orphan_rows[0]["relationship_key"] = "rk:orphan-not-in-projected"
        _mutate_episodes(orphan_rows)
        with pytest.raises(pp.PrivacyAuditError, match="absent from projected_relationships\\.parquet"):
            pp.audit_export_dir(rel_dir)

        # Missing episode rows for an exported projected_relationships key (broken required 1:N FK)
        dropped_key = base_rows[0]["relationship_key"]
        missing_key_rows = [dict(r) for r in base_rows if r["relationship_key"] != dropped_key]
        _mutate_episodes(missing_key_rows)
        with pytest.raises(pp.PrivacyAuditError, match="no matching row in relationship_episodes\\.parquet"):
            pp.audit_export_dir(rel_dir)

        # NULL relationship_key in relationship_episodes
        null_key_rows = [dict(r) for r in base_rows]
        null_key_rows[0]["relationship_key"] = None
        _mutate_episodes(null_key_rows)
        with pytest.raises(pp.PrivacyAuditError, match="NULL relationship_key"):
            pp.audit_export_dir(rel_dir)

        # Unlisted non-forbidden episode asserter absent from parent projected_relationships.asserted_by
        unlisted_ab_rows = [dict(r) for r in base_rows]
        unlisted_ab_rows[0]["asserted_by"] = "fjc:service"
        _mutate_episodes(unlisted_ab_rows)
        with pytest.raises(pp.PrivacyAuditError, match="unlisted episode asserter"):
            pp.audit_export_dir(rel_dir)

        # Per-key episode_count mismatch between projected_relationships and relationship_episodes
        pr_path = rel_dir / "projected_relationships.parquet"
        pr_orig_bytes = pr_path.read_bytes()
        try:
            ep_path.write_bytes(ep_orig_bytes)
            pr_rows_mut = pq.read_table(pr_path).to_pylist()
            pr_rows_mut[0]["episode_count"] = int(pr_rows_mut[0]["episode_count"]) + 5
            pp._write_optimized_parquet(
                pa.Table.from_pylist(pr_rows_mut, schema=pq.read_table(pr_path).schema),
                pr_path,
                pp.PUBLIC_TABLE_MAP["projected_relationships"].sort_keys,
            )
            with pytest.raises(pp.PrivacyAuditError, match="episode_count disagrees"):
                pp.audit_export_dir(rel_dir)
        finally:
            pr_path.write_bytes(pr_orig_bytes)
    finally:
        ep_path.write_bytes(ep_orig_bytes)

    # 3. Direct WITNESS_REVISION_HOLDS fail-closed check on witness_appearance_decisions.parquet
    wd_path = rel_dir / "witness_appearance_decisions.parquet"
    wd_orig = pq.read_table(wd_path)
    for col in ("witness_key", "witness_key_current"):
        wd_rows = wd_orig.to_pylist()
        wd_rows[0][col] = WITNESS_REVISION_HOLDS[0]
        pp._write_optimized_parquet(
            pa.Table.from_pylist(wd_rows, schema=wd_orig.schema),
            wd_path,
            pp.PUBLIC_TABLE_MAP["witness_appearance_decisions"].sort_keys,
        )
        with pytest.raises(pp.PrivacyAuditError, match="Revised witness appearance"):
            pp.audit_export_dir(rel_dir)
    assert set(EPISODE_END_KINDS) == {"exact", "open_as_of", "unknown", "point_event", "assumed_open_rule"}


def test_audit_refuses_reinstated_appearance_even_on_an_existing_public_person(tmp_path: Path) -> None:
    _, release = _fresh_release_dir(tmp_path)
    path = release / "entity_identifiers.parquet"
    ids = pq.read_table(path)
    values = ["eb2dc7ce67a4ab37" if value == "ct:wit:pub-1" else value
              for value in ids["source_identifier"].to_pylist()]
    idx = ids.schema.get_field_index("source_identifier")
    ids = ids.set_column(idx, ids.schema.field(idx), pa.array(values))
    pq.write_table(ids, path)
    with pytest.raises(pp.PrivacyAuditError, match="Revised witness appearance"):
        pp.audit_export_dir(release, require_zstd_and_sort=False)


@pytest.mark.parametrize("token", ["1ed341f9e80cea34", "ct_witness_appearance:1ed341f9e80cea34"])
def test_audit_rejects_stale_witness_token_on_public_person(tmp_path: Path, token: str) -> None:
    _, release = _fresh_release_dir(tmp_path)
    original = next((release / pp.SEARCH_ENTITIES_DIR).glob("part-*.parquet"))
    search = pq.read_table(original)
    values = search["identifiers"].to_pylist()
    values[search["source_id"].to_pylist().index("people")].append(token)
    field = search.schema.field("identifiers")
    edited = search.set_column(search.schema.get_field_index(field.name), field, pa.array(values, type=field.type))
    replacement = pp._write_search_entities_parquet(edited, tmp_path / "edited")["path"]
    original.unlink()
    replacement.rename(original.parent / replacement.name)
    with pytest.raises(pp.PrivacyAuditError, match="revised witness appearance"):
        pp.audit_export_dir(release)


@pytest.mark.parametrize("key", ["cef3918cca63ef34", "0b2f7030a643fa32", "0ebf9279333a24d5"])
def test_audit_rejects_reinstated_hearing_representation(tmp_path: Path, key: str) -> None:
    _, release = _fresh_release_dir(tmp_path)
    path = release / "projected_relationships.parquet"
    table = pq.read_table(path)
    row = table.slice(0, 1).to_pylist()[0]
    row.update(relationship_type="testified_representing", subject_system="ct_witness_appearance",
               subject_identifier=key, relationship_key="rk:held")
    inserted = pa.concat_tables([table, pa.Table.from_pylist([row], schema=table.schema)])
    pp._write_optimized_parquet(inserted, path, pp.PUBLIC_TABLE_MAP["projected_relationships"].sort_keys)
    with pytest.raises(pp.PrivacyAuditError, match="Unsupported hearing representation"):
        pp.audit_export_dir(release)


@pytest.mark.parametrize("uei", [*DISPUTED_HEARING_UEIS, f" {DISPUTED_HEARING_UEIS[0].lower()} "])
def test_audit_rejects_disputed_hearing_target_uei(tmp_path: Path, uei: str) -> None:
    _, release = _fresh_release_dir(tmp_path)
    path = release / "projected_relationships.parquet"
    table = pq.read_table(path)
    row = table.slice(0, 1).to_pylist()[0]
    row.update(
        relationship_type="testified_representing",
        object_system="sam",
        object_identifier=uei,
        relationship_key=f"rk:disputed-{uei.strip()}",
    )
    inserted = pa.concat_tables([table, pa.Table.from_pylist([row], schema=table.schema)])
    pp._write_optimized_parquet(inserted, path, pp.PUBLIC_TABLE_MAP["projected_relationships"].sort_keys)
    with pytest.raises(pp.PrivacyAuditError, match="Disputed hearing target UEI"):
        pp.audit_export_dir(release)


def test_selective_dictionary_page_index_and_byte_cap_on_public_tables(tmp_path: Path) -> None:
    """All public tables emit 100% page indexes, selective <64 KiB dicts, and <=32 MiB row-group caps."""
    out_dir, rel_dir = _fresh_release_dir(tmp_path)
    manifest = json.loads((out_dir / "publication.v1.json").read_text(encoding="utf-8"))

    # 1. Every exported public table has 100% column/offset page indexes
    for name, entry in manifest["tables"].items():
        pq_path = out_dir / entry["path"]
        pf = pq.ParquetFile(pq_path)
        for rg_i in range(pf.metadata.num_row_groups):
            rg = pf.metadata.row_group(rg_i)
            for col_i in range(rg.num_columns):
                cm = rg.column(col_i)
                assert cm.has_column_index and cm.has_offset_index, (
                    f"{name} rg {rg_i} col {cm.path_in_schema} missing page index"
                )

    # 2. High-cardinality columns are never dictionary-encoded; low-cardinality enums & list facets are (<64 KiB)
    n = 1_000
    tbl = pa.table(
        {
            "org_id": [f"org:{i:016d}" for i in range(n)],
            "canonical_name": [f"Organization Number {i} Incorporated" for i in range(n)],
            "evidence_locator": [f"seed:sam-entities#row={i}" for i in range(n)],
            "org_kind": [["corporation", "nonprofit", "federal_agency"][i % 3] for i in range(n)],
            "state": [["CA", "NY", "TX", "DC"][i % 4] for i in range(n)],
            "status": ["active"] * n,
            "audience": ["publishable"] * n,
        }
    )
    dest = tmp_path / "selective.parquet"
    pp._write_optimized_parquet(tbl, dest, ("org_id",))
    pf = pq.ParquetFile(dest)
    rg0 = pf.metadata.row_group(0)
    by_col = {rg0.column(i).path_in_schema: rg0.column(i) for i in range(rg0.num_columns)}
    for no_dict_col in ("org_id", "canonical_name", "evidence_locator"):
        assert not by_col[no_dict_col].has_dictionary_page, f"{no_dict_col} must not use dictionary encoding"
    for yes_dict_col in ("org_kind", "state", "status", "audience"):
        cm = by_col[yes_dict_col]
        assert cm.has_dictionary_page, f"{yes_dict_col} should use dictionary encoding"
        assert (cm.data_page_offset - cm.dictionary_page_offset) < 64 * 1024
    assert all(cm.has_column_index and cm.has_offset_index for cm in by_col.values())

    # 3. search_entities selective dictionary covers low-cardinality list facets while skipping `identifiers` & text
    se_tbl = pa.table(
        {
            "source_id": ["organizations"] * n,
            "member_key": [f"org:{i:016d}" for i in range(n)],
            "title": [f"Title {i}" for i in range(n)],
            "summary": [f"Summary text for entity {i}" for i in range(n)],
            "body": [f"Body text for entity {i} with details" for i in range(n)],
            "entity_kinds": [["organization"] for _ in range(n)],
            "org_kinds": [[["corporation", "nonprofit"][i % 2]] for i in range(n)],
            "states": [[["CA", "NY", "VA"][i % 3]] for i in range(n)],
            "identifier_schemes": [["sam", "ein"] for _ in range(n)],
            "identifiers": [[f"org:{i:016d}", f"sam:UEI{i:09d}"] for i in range(n)],
            "entity_id": [f"org:{i:016d}" for i in range(n)],
            "org_id": [f"org:{i:016d}" for i in range(n)],
            "person_id": pa.nulls(n, type=pa.string()),
            "canonical_name": [f"Org {i}" for i in range(n)],
            "org_kind": [["corporation", "nonprofit"][i % 2] for i in range(n)],
            "state": [["CA", "NY", "VA"][i % 3] for i in range(n)],
            "primary_role": pa.nulls(n, type=pa.string()),
            "status": ["active"] * n,
            "entity_kind": ["organization"] * n,
            "label_kind": pa.nulls(n, type=pa.string()),
            "label": pa.nulls(n, type=pa.string()),
            "tenure": pa.nulls(n, type=pa.int64()),
            "source_system": pa.nulls(n, type=pa.string()),
            "source_identifier": pa.nulls(n, type=pa.string()),
            "superseded_id": pa.nulls(n, type=pa.string()),
            "current_id": pa.nulls(n, type=pa.string()),
            "reason": pa.nulls(n, type=pa.string()),
        },
        schema=pp.SEARCH_ENTITIES_SCHEMA,
    )
    se_written = pp._write_search_entities_parquet(se_tbl, tmp_path / "se_selective")
    se_pf = pq.ParquetFile(se_written["path"])
    se_rg0 = se_pf.metadata.row_group(0)
    se_by_col = {se_rg0.column(i).path_in_schema: se_rg0.column(i) for i in range(se_rg0.num_columns)}
    for no_dict in ("member_key", "title", "summary", "body", "identifiers.list.element", "entity_id", "org_id", "canonical_name"):
        assert not se_by_col[no_dict].has_dictionary_page, f"search_entities.{no_dict} must not use dictionary"
    for yes_dict in ("source_id", "entity_kinds.list.element", "org_kinds.list.element", "states.list.element", "identifier_schemes.list.element", "status"):
        cm = se_by_col[yes_dict]
        assert cm.has_dictionary_page, f"search_entities.{yes_dict} should use dictionary"
        assert (cm.data_page_offset - cm.dictionary_page_offset) < 64 * 1024
    assert all(cm.has_column_index and cm.has_offset_index for cm in se_by_col.values())

    # 4. Uncompressed byte cap splits wide public tables into multiple bounded row groups,
    #    and >4096-byte strings (where PyArrow omits column_index min/max) pass _check_sorted_and_stats!
    wide_n = 200
    wide_tbl = pa.table(
        {
            "relationship_key": [f"rk:{i:06d}" for i in range(wide_n)],
            "evidence_locator": [f"ep-{i}-" + ("x" * 10_000) for i in range(wide_n)],
            "audience": ["publishable"] * wide_n,
        }
    )
    byte_cap = 256 * 1024
    wide_dest = tmp_path / "wide_rels.parquet"
    _, wide_rgs = pp._write_optimized_parquet(
        wide_tbl, wide_dest, ("relationship_key",), max_row_group_bytes=byte_cap
    )
    assert wide_rgs > 1
    wide_pf = pq.ParquetFile(wide_dest)
    ep_col = wide_pf.metadata.row_group(0).column(1)
    assert ep_col.has_offset_index is True
    assert ep_col.has_column_index is False  # PyArrow kDefaultMaxStatisticsSize = 4096
    for rg_i in range(wide_pf.metadata.num_row_groups):
        rg = wide_pf.metadata.row_group(rg_i)
        assert rg.total_byte_size <= byte_cap
    assert pp._check_sorted_and_stats(wide_dest, pq.read_table(wide_dest), ("relationship_key",), "wide_rels.parquet") == []

    # 4b. Full audit_export_dir passes when projected_relationships.role_detail & search_entities.body > 4096 bytes
    _, wide_rel_dir = _fresh_release_dir(tmp_path / "wide_audit")
    pr_path = wide_rel_dir / "projected_relationships.parquet"
    pr_tbl = pq.read_table(pr_path)
    long_role = "zzz-long-role-" + ("z" * 4_500)
    rd_idx = pr_tbl.schema.get_field_index("role_detail")
    rd_vals = [long_role if idx == 0 else val for idx, val in enumerate(pr_tbl["role_detail"].to_pylist())]
    pr_wide_tbl = pr_tbl.set_column(rd_idx, pr_tbl.schema.field(rd_idx), pa.array(rd_vals, type=pa.string()))
    pp._write_optimized_parquet(
        pr_wide_tbl,
        pr_path,
        pp.PUBLIC_TABLE_MAP["projected_relationships"].sort_keys,
    )
    se_orig = next((wide_rel_dir / pp.SEARCH_ENTITIES_DIR).glob("part-*.parquet"))
    se_orig_tbl = pq.read_table(se_orig)
    se_rows = se_orig_tbl.to_pylist()
    # Prefix with 'zzz-' so the >4096-byte value is the column max, triggering PyArrow's kDefaultMaxStatisticsSize drop.
    se_rows[0]["body"] = "zzz-long-bio-" + ("z" * 5_000)
    se_new = pp._write_search_entities_parquet(
        pa.Table.from_pylist(se_rows, schema=se_orig_tbl.schema), tmp_path / "se_wide_body"
    )
    se_orig.unlink()
    se_new["path"].rename(wide_rel_dir / pp.SEARCH_ENTITIES_DIR / se_new["filename"])
    pr_wide_pf = pq.ParquetFile(pr_path)
    rd_wide_cm = pr_wide_pf.metadata.row_group(0).column(pr_wide_pf.schema_arrow.names.index("role_detail"))
    assert rd_wide_cm.has_offset_index is True and rd_wide_cm.has_column_index is False
    se_wide_pf = pq.ParquetFile(wide_rel_dir / pp.SEARCH_ENTITIES_DIR / se_new["filename"])
    body_idx = se_wide_pf.schema_arrow.names.index("body")
    body_cm = se_wide_pf.metadata.row_group(0).column(body_idx)
    assert body_cm.has_offset_index is True and body_cm.has_column_index is False
    assert pp.audit_export_dir(wide_rel_dir, require_zstd_and_sort=True, require_search_entities=True)["passed"] is True

    # 4c. Nested Arrow types (struct, map, fixed_size_list) are safely skipped by _select_dictionary_columns
    nested_tbl = pa.table(
        {
            "status": ["active"] * 20,
            "meta_struct": pa.array([{"k": "v"}] * 20, type=pa.struct([("k", pa.string())])),
            "meta_map": pa.array([[("a", 1)]] * 20, type=pa.map_(pa.string(), pa.int64())),
            "fixed_vec": pa.array([["x", "y"]] * 20, type=pa.list_(pa.string(), 2)),
        }
    )
    assert pp._select_dictionary_columns(nested_tbl) == ["status"]

    # 5. Audit rejects a public table rewritten without page indexes
    people_path = rel_dir / "people.parquet"
    people_tbl = pq.read_table(people_path)
    pq.write_table(people_tbl, people_path, compression="zstd", compression_level=6, write_statistics=True, write_page_index=False)
    with pytest.raises(pp.PrivacyAuditError, match="missing Parquet page index"):
        pp.audit_export_dir(rel_dir)

    # 6. _write_bounded_parquet removes staged .tmp file on failure
    bad_staged = tmp_path / "fail.parquet.tmp"
    with pytest.raises((pa.ArrowException, OSError, ValueError)):
        pp._write_bounded_parquet(
            pa.table({"a": [1]}),
            bad_staged,
            compression="INVALID_CODEC_XYZ",
            compression_level=1,
            max_row_group_rows=10,
            max_row_group_bytes=1024,
        )
    assert not bad_staged.exists()


def test_audit_and_sha256_dedup_plus_include_resolver_pack_opt_out(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Export -> audit -> verify -> dry-run runs full audit once, reuses write hashes, and allows skipping resolver."""
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    out_dir = tmp_path / "public_export"

    audit_calls = 0
    orig_run_audit = pp._run_audit_export_dir

    def spy_run_audit(*args: Any, **kwargs: Any) -> dict[str, Any]:
        nonlocal audit_calls
        audit_calls += 1
        return orig_run_audit(*args, **kwargs)

    exported_hash_rereads: list[Path] = []
    orig_sha = pp._sha256_file

    def spy_sha(path: Path) -> str:
        resolved = path.resolve()
        if resolved.is_relative_to(out_dir.resolve()) and resolved.suffix == ".parquet":
            exported_hash_rereads.append(resolved)
        return orig_sha(path)

    monkeypatch.setattr(pp, "_run_audit_export_dir", spy_run_audit)
    monkeypatch.setattr(pp, "_sha256_file", spy_sha)

    manifest = pp.export_public_release(cat_dir, out_dir)
    rel_dir = out_dir / manifest["prefix"]
    assert audit_calls == 1
    assert exported_hash_rereads == []  # hash-on-write: zero post-write re-hashes during export!

    # Subsequent audit_export_dir, verify_export_dir, and dry-run publish verify full file SHA-256s
    # while reusing the verified audit result (0 extra PyArrow re-audits!).
    assert pp.audit_export_dir(rel_dir, require_zstd_and_sort=True)["passed"] is True
    assert pp.verify_export_dir(out_dir)["audit"]["passed"] is True

    def _forbid_resolver_build(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("resolver_pack.build must not run when include_resolver_pack=False")

    monkeypatch.setattr(resolver_pack, "build", _forbid_resolver_build)
    fast_dry = pp.publish_export_to_r2(
        out_dir,
        client=None,
        bucket="spicygov-public-data",
        prefix="spicyentities",
        dry_run=True,
        include_resolver_pack=False,
    )
    assert fast_dry["dryRun"] is True
    assert fast_dry["resolver"] is None
    assert audit_calls == 1

    # include_resolver_pack=False is refused fail-closed on live legacy v1 publishes (and fails fast in publish_catalog)
    out_v1 = tmp_path / "public_export_v1"
    pp.export_public_release(cat_dir, out_v1, emit_v2=False, emit_legacy_v1=True)
    with pytest.raises(ValueError, match="include_resolver_pack=False is only supported when dry_run=True"):
        pp.publish_export_to_r2(
            out_v1,
            client=object(),
            bucket="spicygov-public-data",
            prefix="spicyentities",
            dry_run=False,
            include_resolver_pack=False,
        )

    def _forbid_export(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("publish_catalog must fail fast before export_public_release")

    monkeypatch.setattr(pp, "export_public_release", _forbid_export)
    with pytest.raises(ValueError, match="include_resolver_pack=False is only supported when dry_run=True"):
        pp.publish_catalog(
            cat_dir,
            client=object(),
            bucket="spicygov-public-data",
            dry_run=False,
            include_resolver_pack=False,
            emit_legacy_v1=True,
        )
    monkeypatch.undo()
    monkeypatch.setattr(pp, "_run_audit_export_dir", spy_run_audit)
    assert audit_calls >= 1
    before_tamper_audits = audit_calls

    # Tampering with an exported Parquet file immediately invalidates audit cache and fails closed!
    people_path = rel_dir / "people.parquet"
    people_tbl = pq.read_table(people_path)
    leak = people_tbl.slice(0, 1).to_pylist()[0]
    leak["person_id"] = "person:7777777777777777"
    leak["audience"] = "internal_evidence_only"
    pp._write_optimized_parquet(
        pa.concat_tables([people_tbl, pa.Table.from_pylist([leak], schema=people_tbl.schema)]),
        people_path,
        ("person_id",),
    )
    with pytest.raises(pp.PrivacyAuditError, match="audience != 'publishable'"):
        pp.audit_export_dir(rel_dir)
    assert audit_calls == before_tamper_audits + 1


def test_midfile_single_byte_tamper_with_restored_mtime_fails_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Flipping 1 interior byte (offset 20,000) of a >64 KiB Parquet file with restored mtime fails closed."""
    out_dir, rel_dir = _fresh_release_dir(tmp_path)
    manifest_path = out_dir / "publication.v1.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    # Grow projected_relationships.parquet past 64 KiB with compressible ZSTD pages and re-pin manifest
    pr_path = rel_dir / "projected_relationships.parquet"
    base_pr = pq.read_table(pr_path)
    template = base_pr.slice(0, 1).to_pylist()[0]
    bulk_rows = []
    for i in range(6_000):
        r = dict(template)
        # Put the high-entropy payload inside `relationship_key` (column 0, part of sort_keys) so offset 20,000
        # lands inside a verified sort-key data page and the ZSTD Parquet file exceeds 64 KiB.
        h = hashlib.sha256(str(i).encode()).hexdigest()[:24]
        r["relationship_key"] = f"rk:bulk-{i:05d}-{h}"
        bulk_rows.append(r)
    big_pr = pa.Table.from_pylist(bulk_rows, schema=base_pr.schema)
    actual_keys, written = pp._write_optimized_parquet_with_meta(
        big_pr, pr_path, pp.PUBLIC_TABLE_MAP["projected_relationships"].sort_keys
    )
    assert written.bytes > 64 * 1024, f"expected >64 KiB parquet, got {written.bytes}"
    manifest["tables"]["projected_relationships"].update(
        {
            "sha256": written.sha256,
            "bytes": written.bytes,
            "rows": written.rows,
            "rowGroups": written.num_row_groups,
            "sortKey": list(actual_keys),
        }
    )
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    # Warm _AUDIT_CACHE on the intact >64 KiB export and track full audit runs
    audit_runs = 0
    orig_run = pp._run_audit_export_dir

    def spy_run(*args: Any, **kwargs: Any) -> dict[str, Any]:
        nonlocal audit_runs
        audit_runs += 1
        return orig_run(*args, **kwargs)

    monkeypatch.setattr(pp, "_run_audit_export_dir", spy_run)
    assert pp.verify_export_dir(out_dir)["audit"]["passed"] is True
    assert pp.audit_export_dir(rel_dir, require_zstd_and_sort=True, require_search_entities=True)["passed"] is True
    assert audit_runs == 1

    # Flip 1 byte in the interior (offset 20,000) and restore exact atime/mtime!
    orig_stat = pr_path.stat()
    raw = bytearray(pr_path.read_bytes())
    raw[20_000] ^= 0xFF
    pr_path.write_bytes(bytes(raw))
    os.utime(pr_path, ns=(orig_stat.st_atime_ns, orig_stat.st_mtime_ns))

    # verify_export_dir MUST detect the single interior byte flip via full SHA-256, and
    # audit_export_dir MUST miss _AUDIT_CACHE (re-running full _run_audit_export_dir)!
    with pytest.raises(ValueError, match="SHA-256"):
        pp.verify_export_dir(out_dir)
    try:
        pp.audit_export_dir(rel_dir, require_zstd_and_sort=True, require_search_entities=True)
    except (pp.PrivacyAuditError, pa.ArrowInvalid, OSError):
        pass
    assert audit_runs == 2

    # Also verify a semantic privacy leak in a >64 KiB file with restored atime/mtime fails closed!
    leak_rows = list(bulk_rows)
    leak_rows[3_000] = {**leak_rows[3_000], "audience": "internal_evidence_only"}
    pp._write_optimized_parquet(
        pa.Table.from_pylist(leak_rows, schema=base_pr.schema),
        pr_path,
        pp.PUBLIC_TABLE_MAP["projected_relationships"].sort_keys,
    )
    os.utime(pr_path, ns=(orig_stat.st_atime_ns, orig_stat.st_mtime_ns))
    with pytest.raises(pp.PrivacyAuditError, match="audience != 'publishable'"):
        pp.audit_export_dir(rel_dir, require_zstd_and_sort=True, require_search_entities=True)
    assert audit_runs == 3


@mock_aws
def test_origin_cas_if_match_concurrent_race_and_conditional_put_reconciliation(tmp_path: Path) -> None:
    """Manifest cutover uses origin IfMatch/IfNoneMatch CAS and reconciles committed writes without clobbering races."""
    from botocore.exceptions import ClientError

    cat1, _ = _build_synthetic_catalog(tmp_path / "compiled1", release_id="urn:spicyentities:release:seed-v30:aaaaaaaaaaaa")
    out1 = tmp_path / "export1"
    pp.export_public_release(cat1, out1, published_at="2026-12-20T00:00:00Z", emit_v2=False, emit_legacy_v1=True)

    cat2, _ = _build_synthetic_catalog(tmp_path / "compiled2", release_id="urn:spicyentities:release:seed-v30:bbbbbbbbbbbb")
    out2 = tmp_path / "export2"
    pp.export_public_release(cat2, out2, published_at="2026-12-21T00:00:00Z", emit_v2=False, emit_legacy_v1=True)

    bucket = "spicygov-cas-test"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)
    manifest_key = "spicyentities/publication.v1.json"

    # 1. First publish with no expected_manifest_etag sends IfNoneMatch='*' and CacheControl='no-store'
    manifest_puts: list[dict[str, Any]] = []
    orig_put = s3.put_object

    def record_put(**kwargs: Any) -> Any:
        if kwargs["Key"] == manifest_key:
            manifest_puts.append(dict(kwargs))
        return orig_put(**kwargs)

    s3.put_object = record_put  # type: ignore[method-assign]
    r1 = pp.publish_export_to_r2(out1, client=s3, bucket=bucket, prefix="spicyentities")
    assert r1["selectionVerified"] is True
    assert manifest_puts[-1].get("IfNoneMatch") == "*"
    assert "IfMatch" not in manifest_puts[-1]
    assert manifest_puts[-1]["CacheControl"] == "no-store"
    v1_etag = s3.head_object(Bucket=bucket, Key=manifest_key)["ETag"]

    # 2. Concurrent publish race: another writer advances manifest_key before our cutover PUT -> 412, newer pointer preserved!
    competitor_bytes = b'{"releaseId":"urn:spicyentities:release:seed-v30:cccccccccccc"}'

    def race_before_manifest_put(**kwargs: Any) -> Any:
        if kwargs["Key"] == manifest_key:
            assert kwargs.get("IfMatch") == v1_etag
            orig_put(Bucket=bucket, Key=manifest_key, Body=competitor_bytes, ContentType="application/json")
        return orig_put(**kwargs)

    s3.put_object = race_before_manifest_put  # type: ignore[method-assign]
    with pytest.raises(ClientError) as exc_race:
        pp.publish_export_to_r2(out2, client=s3, bucket=bucket, prefix="spicyentities")
    assert exc_race.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412
    assert s3.get_object(Bucket=bucket, Key=manifest_key)["Body"].read() == competitor_bytes

    # 3. Retried/dropped conditional PUT that actually committed on R2 reconciles via origin HEAD!
    comp_etag = s3.head_object(Bucket=bucket, Key=manifest_key)["ETag"]

    def commit_then_raise_412(**kwargs: Any) -> Any:
        if kwargs["Key"] == manifest_key:
            assert kwargs.get("IfMatch") == comp_etag
            # Simulate Attempt 1 committing on R2 and transparent retry seeing 412 PreconditionFailed.
            orig_put(**kwargs)
            raise ClientError(
                {"Error": {"Code": "PreconditionFailed", "Message": "Retry saw committed ETag"},
                 "ResponseMetadata": {"HTTPStatusCode": 412}},
                "PutObject",
            )
        return orig_put(**kwargs)

    s3.put_object = commit_then_raise_412  # type: ignore[method-assign]
    r2 = pp.publish_export_to_r2(out2, client=s3, bucket=bucket, prefix="spicyentities")
    assert r2["selectionVerified"] is True
    assert r2.get("reconciledAfterPutError") is True
    live_doc = json.loads(s3.get_object(Bucket=bucket, Key=manifest_key)["Body"].read())
    assert live_doc["releaseId"] == "urn:spicyentities:release:seed-v30:bbbbbbbbbbbb"

    # 4. Deterministic 403 AccessDenied is NEVER reconciled even if live object matches target!
    def raise_403_on_manifest(**kwargs: Any) -> Any:
        if kwargs["Key"] == manifest_key:
            raise ClientError(
                {"Error": {"Code": "AccessDenied", "Message": "Forbidden"},
                 "ResponseMetadata": {"HTTPStatusCode": 403}},
                "PutObject",
            )
        return orig_put(**kwargs)

    s3.put_object = raise_403_on_manifest  # type: ignore[method-assign]
    with pytest.raises(ClientError) as exc_403:
        pp.publish_export_to_r2(out1, client=s3, bucket=bucket, prefix="spicyentities")
    assert exc_403.value.response["ResponseMetadata"]["HTTPStatusCode"] == 403


def test_export_public_release_streams_search_entities_via_duckdb(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """export_public_release streams Parquet paths through write_search_entities_duckdb and passes full audit."""
    import pyarrow.compute as pc

    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    out_dir = tmp_path / "public_export"

    duckdb_calls: list[dict[str, Any]] = []
    orig_duckdb_writer = pp.write_search_entities_duckdb

    def spy_duckdb_writer(
        organizations: Any,
        entity_labels: Any,
        people: Any,
        search_dir: Any,
        *,
        entity_identifiers: Any = None,
        entity_redirects: Any = None,
        **kwargs: Any,
    ) -> dict[str, Any]:
        duckdb_calls.append(
            {
                "organizations": organizations,
                "entity_labels": entity_labels,
                "people": people,
                "search_dir": search_dir,
                "entity_identifiers": entity_identifiers,
                "entity_redirects": entity_redirects,
            }
        )
        return orig_duckdb_writer(
            organizations,
            entity_labels,
            people,
            search_dir,
            entity_identifiers=entity_identifiers,
            entity_redirects=entity_redirects,
            **kwargs,
        )

    def _forbid_legacy_builder(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("export_public_release must not call in-memory build_search_entities_table()")

    def _forbid_legacy_writer(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("export_public_release must not call legacy _write_search_entities_parquet()")

    monkeypatch.setattr(pp, "write_search_entities_duckdb", spy_duckdb_writer)
    monkeypatch.setattr(pp, "build_search_entities_table", _forbid_legacy_builder)
    monkeypatch.setattr(pp, "_write_search_entities_parquet", _forbid_legacy_writer)

    manifest = pp.export_public_release(cat_dir, out_dir, emit_v2=False, emit_legacy_v1=True)
    release_dir = (out_dir / manifest["prefix"]).resolve()

    assert len(duckdb_calls) == 1
    call = duckdb_calls[0]
    for key, filename in (
        ("organizations", "organizations.parquet"),
        ("entity_labels", "entity_labels.parquet"),
        ("people", "people.parquet"),
        ("entity_identifiers", "entity_identifiers.parquet"),
        ("entity_redirects", "entity_redirects.parquet"),
    ):
        assert isinstance(call[key], Path), f"{key} must be streamed from Parquet Path, not in-memory Table"
        assert call[key].resolve() == release_dir / filename
    assert Path(call["search_dir"]).resolve() == release_dir / pp.SEARCH_ENTITIES_DIR

    se = manifest["searchEntities"]
    se_path = out_dir / se["path"]
    assert se_path.is_file()
    assert se["sha256"] == _sha256_file(se_path)
    assert se["bytes"] == se_path.stat().st_size
    assert se["rows"] == 14
    assert se["rowGroups"] >= 1
    assert se["maxRowGroupRows"] == 14
    assert se["maxRowGroupUncompressedBytes"] > 0
    assert se["sortKey"] == ["source_id", "member_key"]

    # Direct fail-closed _audit_search_entities_parquet(..., require_zstd_and_sort=True) check
    orgs_tbl = pq.read_table(release_dir / "organizations.parquet")
    people_tbl = pq.read_table(release_dir / "people.parquet")
    labels_tbl = pq.read_table(release_dir / "entity_labels.parquet")
    id_tbl = pq.read_table(release_dir / "entity_identifiers.parquet")
    rd_tbl = pq.read_table(release_dir / "entity_redirects.parquet")
    pub_orgs = pc.unique(orgs_tbl["org_id"])
    pub_people = pc.unique(people_tbl["person_id"])
    pub_entities = pc.unique(pa.chunked_array([pub_orgs, pub_people]))
    n_aud, violations = pp._audit_search_entities_parquet(
        se_path,
        pub_orgs_arr=pub_orgs,
        pub_people_arr=pub_people,
        pub_entities_arr=pub_entities,
        orgs_rows=orgs_tbl.num_rows,
        people_rows=people_tbl.num_rows,
        labels_rows=labels_tbl.num_rows,
        identifiers_rows=id_tbl.num_rows,
        redirects_rows=rd_tbl.num_rows,
        require_zstd_and_sort=True,
    )
    assert violations == []
    assert n_aud == se["rows"] == 14

    # Confirm 100% row/column/stats parity with legacy build_search_entities_table on the same exported tables
    monkeypatch.undo()
    legacy_tbl, legacy_stats = pp.build_search_entities_table(
        orgs_tbl,
        labels_tbl,
        people_tbl,
        entity_identifiers=id_tbl,
        entity_redirects=rd_tbl,
    )
    assert pq.read_table(se_path).equals(legacy_tbl)
    assert se["rowsBySource"] == legacy_stats["rowsBySource"]
    assert se["buildStats"] == {
        "droppedOverlongKeys": legacy_stats["droppedOverlongKeys"],
        "droppedInvalidRows": legacy_stats["droppedInvalidRows"],
        "dedupedRows": legacy_stats["dedupedRows"],
    }
    assert pp.verify_export_dir(out_dir)["audit"]["passed"] is True


# ---------------------------------------------------------------------------
# R2-Pub-v2: Atomic publication.v2.json + v2 artifact upload, CAS, and CLI tests
# ---------------------------------------------------------------------------


def _export_v1_plus_v2_release(
    root: Path,
    *,
    release_id: str,
    published_at: str,
    prev_dir: Path | None = None,
    shard_max_bytes: int | None = 1,
    emit_graph_artifacts: bool = True,
    emit_derived_tables: bool = True,
    r2_bucket: str | None = None,
) -> tuple[Path, Path, dict[str, Any], dict[str, Any]]:
    cat_dir, _ = _build_synthetic_catalog(
        root / "compiled",
        release_id=release_id,
        use_canonical_rel_keys=True,
    )
    out_dir = root / "export"
    v1 = pp.export_public_release(
        cat_dir,
        out_dir,
        published_at=published_at,
        r2_bucket=r2_bucket,
        emit_v2=True,
        emit_legacy_v1=True,
        shard_max_bytes=shard_max_bytes,
        emit_graph_artifacts=emit_graph_artifacts,
        emit_derived_tables=emit_derived_tables,
        power_diff_prev_dir=prev_dir,
    )
    v2 = json.loads((out_dir / "publication.v2.json").read_text(encoding="utf-8"))
    return cat_dir, out_dir, v1, v2


@mock_aws
def test_r2_publish_v1_only_backward_compat_omits_v2_fields_and_keys(tmp_path: Path) -> None:
    """When publication.v2.json is absent, publish_export_to_r2 behaves 100% identically to v1-only."""
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    out_dir = tmp_path / "export_v1"
    pp.export_public_release(cat_dir, out_dir, emit_v2=False, emit_legacy_v1=True)
    assert not (out_dir / "publication.v2.json").exists()

    verified = pp.verify_export_dir(out_dir)
    assert "manifestV2" not in verified
    assert "publicationV2Sha256" not in verified

    bucket = "spicygov-v1-only"
    # Passing v2-only pins against a v1-only export must fail closed
    with pytest.raises(ValueError, match="no publication\\.v2\\.json"):
        pp.publish_export_to_r2(out_dir, client=None, bucket=bucket, dry_run=True, expected_manifest_v2_sha256="a" * 64)
    with pytest.raises(ValueError, match="no publication\\.v2\\.json"):
        pp.publish_export_to_r2(out_dir, client=None, bucket=bucket, dry_run=True, expected_manifest_v2_etag='"e"')

    dry = pp.publish_export_to_r2(out_dir, client=None, bucket=bucket, dry_run=True)
    assert "plannedV2Keys" not in dry
    assert "plannedManifestV2Key" not in dry

    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)
    res = pp.publish_export_to_r2(out_dir, client=s3, bucket=bucket)
    assert "manifestV2Key" not in res
    assert "selectionV2Verified" not in res
    keys = {obj["Key"] for obj in s3.list_objects_v2(Bucket=bucket).get("Contents", [])}
    assert "spicyentities/publication.v1.json" in keys
    assert "spicyentities/publication.v2.json" not in keys


@mock_aws
def test_r2_publish_v2_full_artifacts_dedup_ordering_cas_and_upgrade(tmp_path: Path) -> None:
    """Full v1+v2 R2 publish: shards, graphArtifacts/familyShards, derivedTables, powerDiff, dedup, 404->IfNoneMatch, and IfMatch."""
    from botocore.exceptions import ClientError

    # Release 1: v1-only (simulates existing live R2 state where publication.v2.json is initially 404!)
    prev_cat, _ = _build_synthetic_catalog(
        tmp_path / "prev" / "compiled",
        release_id="urn:spicyentities:release:seed-v30:111111111111",
    )
    prev_dir = tmp_path / "prev" / "export"
    pp.export_public_release(prev_cat, prev_dir, published_at="2026-12-20T00:00:00Z", emit_v2=False, emit_legacy_v1=True)

    # Release 2: full v1 + v2 with multi-part shards, CSR + familyShards, derivedTables, and powerDiff!
    _, curr_dir, v1_curr, v2_curr = _export_v1_plus_v2_release(
        tmp_path / "curr",
        release_id="urn:spicyentities:release:seed-v30:222222222222",
        published_at="2026-12-21T00:00:00Z",
        prev_dir=prev_dir,
        shard_max_bytes=1,
        emit_graph_artifacts=True,
        emit_derived_tables=True,
    )

    verified = pp.verify_export_dir(curr_dir)
    v1_sha = _sha256_file(curr_dir / "publication.v1.json")
    v2_sha = _sha256_file(curr_dir / "publication.v2.json")
    assert verified["manifestV2"] == v2_curr
    assert verified["publicationV2Sha256"] == v2_sha

    # Confirm fixture actually produced multi-part shards + graphArtifacts + familyShards + derivedTables + powerDiff
    assert len(v2_curr["tables"]["projected_relationships"]["parts"]) >= 2
    assert len(v2_curr["searchEntities"]["parts"]) >= 2
    assert "familyShards" in v2_curr["graphArtifacts"] and v2_curr["graphArtifacts"]["familyShards"]
    assert "ultimate_controllers" in v2_curr["derivedTables"]
    assert "latest" in v2_curr["powerDiff"] and "index" in v2_curr["powerDiff"] and v2_curr["powerDiff"]["history"]

    # Dry-run checks (both full and include_resolver_pack=False)
    for inc_pack in (False, True):
        dry = pp.publish_export_to_r2(
            curr_dir,
            client=None,
            bucket="spicygov-v2",
            prefix="spicyentities",
            dry_run=True,
            expected_manifest_sha256=v1_sha,
            expected_manifest_v2_sha256=v2_sha,
            include_resolver_pack=inc_pack,
        )
        assert dry["dryRun"] is True
        assert dry["plannedManifestKey"] == "spicyentities/publication.v1.json"
        assert dry["plannedManifestV2Key"] == "spicyentities/publication.v2.json"
        v2_keys = dry["plannedV2Keys"]
        assert len(v2_keys) == len(set(v2_keys)), "plannedV2Keys must be deduplicated"
        v1_keys = set(dry["plannedParquetKeys"])
        if dry["plannedDatasetManifestKey"]:
            v1_keys.add(dry["plannedDatasetManifestKey"])
        if dry["plannedCoverageLedgerKey"]:
            v1_keys.add(dry["plannedCoverageLedgerKey"])
        assert not (v1_keys & set(v2_keys)), "shared v1/v2 keys must be deduplicated against v1"
        # Every v2 artifact family must be represented
        assert any("projected_relationships/relationship_type=" in k for k in v2_keys)
        assert any("search_entities/source_id=" in k for k in v2_keys)
        assert any(k.endswith("/graph_topology.parquet") for k in v2_keys)
        assert any(k.endswith("/graph_nodes.parquet") for k in v2_keys)
        assert any("/graph/graph_topology_" in k and k.endswith(".parquet") for k in v2_keys)
        assert any(k.endswith("/derived_ultimate_controllers.parquet") for k in v2_keys)
        assert any("/power_diff/" in k and k.endswith(".v1.json") for k in v2_keys)
        assert any(k.endswith("/power_diff/index.json") for k in v2_keys)

    # Wrong expected_manifest_v2_sha256 fails closed
    with pytest.raises(ValueError, match="Publication v2 changed"):
        pp.publish_export_to_r2(
            curr_dir, client=None, bucket="spicygov-v2", dry_run=True, expected_manifest_v2_sha256="0" * 64
        )

    bucket = "spicygov-v2"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)
    # Plant sibling spicy-regs root publication.v2.json that MUST stay untouched
    s3.put_object(Bucket=bucket, Key="publication.v2.json", Body=b'{"product":"spicy-regs"}')

    # Publish Release 1 (v1-only) so spicyentities/publication.v1.json exists and v2 is 404
    r_prev = pp.publish_export_to_r2(prev_dir, client=s3, bucket=bucket, prefix="spicyentities")
    assert r_prev["selectionVerified"] is True
    prev_v1_etag = s3.head_object(Bucket=bucket, Key="spicyentities/publication.v1.json")["ETag"]

    # Spy on ALL put_object calls for Release 2 (v1 + v2 upgrade cutover!)
    put_calls: list[dict[str, Any]] = []
    orig_put = s3.put_object

    def spy_put(**kwargs: Any) -> Any:
        put_calls.append({k: v for k, v in kwargs.items() if k != "Body"})
        return orig_put(**kwargs)

    s3.put_object = spy_put  # type: ignore[method-assign]

    res_v2 = pp.publish_export_to_r2(curr_dir, client=s3, bucket=bucket, prefix="spicyentities")
    assert res_v2["dryRun"] is False
    assert res_v2["selectionVerified"] is True
    assert res_v2["selectionV2Verified"] is True
    assert res_v2["manifestKey"] == "spicyentities/publication.v1.json"
    assert res_v2["manifestV2Key"] == "spicyentities/publication.v2.json"
    assert res_v2["skipped"] == []

    put_keys = [c["Key"] for c in put_calls]
    assert len(put_keys) == len(set(put_keys)), "Every key must be uploaded at most once (no duplicate PUTs)"
    # Strict cutover order: ALL immutable v1 + v2 + resolver objects first, then v1, then v2!
    assert put_keys[-2] == "spicyentities/publication.v1.json"
    assert put_keys[-1] == "spicyentities/publication.v2.json"

    v1_put_call = put_calls[-2]
    v2_put_call = put_calls[-1]
    assert v1_put_call.get("IfMatch") == prev_v1_etag
    assert "IfNoneMatch" not in v1_put_call
    assert v2_put_call.get("IfNoneMatch") == "*"  # initial 404 -> IfNoneMatch='*'!
    assert "IfMatch" not in v2_put_call
    assert v2_put_call["CacheControl"] == pp.CACHE_CONTROL_MANIFEST
    assert v2_put_call["ContentType"] == "application/json"

    # Verify release-scoped power_diff/index.json and all other immutable v2 objects got IMMUTABLE + IfNoneMatch='*'
    immutable_calls = put_calls[:-2]
    for call in immutable_calls:
        assert call.get("IfNoneMatch") == "*"
        assert call["CacheControl"] == pp.CACHE_CONTROL_IMMUTABLE
        if call["Key"].endswith(".parquet"):
            assert call["ContentType"] == "application/vnd.apache.parquet"
        elif call["Key"].endswith(".json"):
            assert call["ContentType"] == "application/json"

    # Verify live publication.v2.json HEAD metadata & body
    v2_head = s3.head_object(Bucket=bucket, Key="spicyentities/publication.v2.json")
    assert v2_head["CacheControl"] == "no-store"
    assert v2_head["ContentType"] == "application/json"
    assert v2_head["Metadata"]["sha256"] == v2_sha
    assert v2_head["Metadata"]["release-id"] == v1_curr["releaseId"]
    assert v2_head["Metadata"]["lock-sha256"] == v1_curr["lockSha256"]
    assert v2_head["Metadata"]["resolver-seal-sha256"] == res_v2["resolver"]["sealSha256"]
    assert v2_head["Metadata"]["publication-v1-sha256"] == v1_sha
    assert json.loads(s3.get_object(Bucket=bucket, Key="spicyentities/publication.v2.json")["Body"].read()) == v2_curr

    # Sibling spicy-regs root publication.v2.json is completely untouched!
    assert s3.get_object(Bucket=bucket, Key="publication.v2.json")["Body"].read() == b'{"product":"spicy-regs"}'

    # Subsequent publish skips ALL immutable v1+v2+resolver objects and uses IfMatch on BOTH v1 and v2!
    v1_head = s3.head_object(Bucket=bucket, Key="spicyentities/publication.v1.json")
    put_calls.clear()
    res_again = pp.publish_export_to_r2(
        curr_dir,
        client=s3,
        bucket=bucket,
        prefix="spicyentities",
        expected_manifest_etag=v1_head["ETag"],
        expected_manifest_v2_etag=v2_head["ETag"],
    )
    assert res_again["selectionVerified"] is True
    assert res_again["selectionV2Verified"] is True
    assert sorted(res_again["skipped"]) == sorted(c["Key"] for c in immutable_calls)
    assert res_again["uploaded"] == ["spicyentities/publication.v1.json", "spicyentities/publication.v2.json"]
    assert [c["Key"] for c in put_calls] == ["spicyentities/publication.v1.json", "spicyentities/publication.v2.json"]
    assert put_calls[1].get("IfMatch") == v2_head["ETag"]
    assert "IfNoneMatch" not in put_calls[1]

    # Stale expected_manifest_v2_etag fails 412 and preserves live publication.v2.json!
    with pytest.raises(ClientError) as exc_stale:
        pp.publish_export_to_r2(
            curr_dir,
            client=s3,
            bucket=bucket,
            prefix="spicyentities",
            expected_manifest_v2_etag='"stale-v2"',
        )
    assert exc_stale.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412
    assert s3.head_object(Bucket=bucket, Key="spicyentities/publication.v2.json")["ETag"] == v2_head["ETag"]


@mock_aws
def test_r2_publish_v2_reconcilable_put_error_and_fail_closed_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reconcilable PUT errors on v2 reconcile cleanly; corrupt/failing v2 artifacts & conflicts refuse cutover."""
    from botocore.exceptions import ClientError

    _, dir1, _, _ = _export_v1_plus_v2_release(
        tmp_path / "r1",
        release_id="urn:spicyentities:release:seed-v30:aaaaaaaaaaaa",
        published_at="2026-12-20T00:00:00Z",
        shard_max_bytes=1,
        emit_graph_artifacts=True,
        emit_derived_tables=True,
    )
    _, dir2, _, v2_doc2 = _export_v1_plus_v2_release(
        tmp_path / "r2",
        release_id="urn:spicyentities:release:seed-v30:bbbbbbbbbbbb",
        published_at="2026-12-21T00:00:00Z",
        prev_dir=dir1,
        shard_max_bytes=1,
        emit_graph_artifacts=True,
        emit_derived_tables=True,
    )

    bucket = "spicygov-v2-guards"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)
    orig_put = s3.put_object
    orig_head = s3.head_object

    # Seed live Release 1 first
    r1 = pp.publish_export_to_r2(dir1, client=s3, bucket=bucket, prefix="spicyentities")
    assert r1["selectionVerified"] is True and r1["selectionV2Verified"] is True
    live_v1_r1 = s3.get_object(Bucket=bucket, Key="spicyentities/publication.v1.json")["Body"].read()
    live_v2_r1 = s3.get_object(Bucket=bucket, Key="spicyentities/publication.v2.json")["Body"].read()

    # 1. Failed upload of a v2 familyShard -> REFUSE cutover of both v1 and v2!
    def fail_on_family_shard(**kwargs: Any) -> Any:
        if "/graph/graph_topology_" in kwargs["Key"]:
            raise RuntimeError("planted familyShard upload failure")
        return orig_put(**kwargs)

    s3.put_object = fail_on_family_shard  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="planted familyShard"):
        pp.publish_export_to_r2(dir2, client=s3, bucket=bucket, prefix="spicyentities")
    assert s3.get_object(Bucket=bucket, Key="spicyentities/publication.v1.json")["Body"].read() == live_v1_r1
    assert s3.get_object(Bucket=bucket, Key="spicyentities/publication.v2.json")["Body"].read() == live_v2_r1
    s3.put_object = orig_put  # type: ignore[method-assign]

    # 2. Corrupt pre-existing immutable v2 artifact on R2 (derived_ultimate_controllers.parquet) -> REFUSE cutover!
    duc_entry = v2_doc2["derivedTables"]["ultimate_controllers"]
    duc_key = f"spicyentities/{duc_entry['path']}"
    orig_put(
        Bucket=bucket,
        Key=duc_key,
        Body=bytes(duc_entry["bytes"]),  # same size + matching metadata sha256, WRONG bytes/ETag!
        Metadata={"sha256": duc_entry["sha256"]},
    )
    with pytest.raises(RuntimeError, match="immutable"):
        pp.publish_export_to_r2(dir2, client=s3, bucket=bucket, prefix="spicyentities")
    # Neither v1 nor v2 pointer was modified!
    assert s3.get_object(Bucket=bucket, Key="spicyentities/publication.v1.json")["Body"].read() == live_v1_r1
    assert s3.get_object(Bucket=bucket, Key="spicyentities/publication.v2.json")["Body"].read() == live_v2_r1
    s3.delete_object(Bucket=bucket, Key=duc_key)

    # 3. Reconcilable 412 after committed PUT on publication.v2.json -> reconciles cleanly!
    def commit_v2_then_raise_412(**kwargs: Any) -> Any:
        if kwargs["Key"] == "spicyentities/publication.v2.json":
            orig_put(**kwargs)
            raise ClientError(
                {
                    "Error": {"Code": "PreconditionFailed", "Message": "Retry saw committed v2 ETag"},
                    "ResponseMetadata": {"HTTPStatusCode": 412},
                },
                "PutObject",
            )
        return orig_put(**kwargs)

    s3.put_object = commit_v2_then_raise_412  # type: ignore[method-assign]
    r2 = pp.publish_export_to_r2(dir2, client=s3, bucket=bucket, prefix="spicyentities")
    assert r2["selectionVerified"] is True
    assert r2["selectionV2Verified"] is True
    assert r2.get("reconciledV2AfterPutError") is True
    assert json.loads(s3.get_object(Bucket=bucket, Key="spicyentities/publication.v2.json")["Body"].read()) == v2_doc2

    # 4. Deterministic 403 on publication.v2.json is NEVER reconciled and preserves partial receipt via PublicationReadbackError!
    def raise_403_on_v2(**kwargs: Any) -> Any:
        if kwargs["Key"] == "spicyentities/publication.v2.json":
            raise ClientError(
                {"Error": {"Code": "AccessDenied", "Message": "Forbidden"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
                "PutObject",
            )
        return orig_put(**kwargs)

    s3.put_object = raise_403_on_v2  # type: ignore[method-assign]
    with pytest.raises(pp.PublicationReadbackError, match="publication\\.v2\\.json") as exc_403:
        pp.publish_export_to_r2(dir1, client=s3, bucket=bucket, prefix="spicyentities")
    assert isinstance(exc_403.value.__cause__, ClientError)
    assert exc_403.value.__cause__.response["ResponseMetadata"]["HTTPStatusCode"] == 403
    assert exc_403.value.receipt["selectionVerified"] is True
    assert exc_403.value.receipt["selectionV2Verified"] is False
    assert "spicyentities/publication.v1.json" in exc_403.value.receipt["uploaded"]
    assert "spicyentities/publication.v2.json" not in exc_403.value.receipt["uploaded"]

    # 5. Origin readback failure on publication.v2.json raises PublicationReadbackError with accurate receipt!
    s3.put_object = orig_put  # type: ignore[method-assign]
    v2_head_calls = 0

    def fail_v2_readback_head(**kwargs: Any) -> Any:
        nonlocal v2_head_calls
        if kwargs["Key"] == "spicyentities/publication.v2.json":
            v2_head_calls += 1
            if v2_head_calls == 2:  # 1st call is pre-cutover HEAD, 2nd call is post-PUT readback HEAD
                raise OSError("transient readback timeout")
        return orig_head(**kwargs)

    s3.head_object = fail_v2_readback_head  # type: ignore[method-assign]
    with pytest.raises(pp.PublicationReadbackError, match="publication\\.v2\\.json") as exc_rb:
        pp.publish_export_to_r2(dir2, client=s3, bucket=bucket, prefix="spicyentities")
    assert exc_rb.value.receipt["selectionVerified"] is True
    assert exc_rb.value.receipt["selectionV2Verified"] is False
    assert exc_rb.value.receipt["manifestV2Key"] == "spicyentities/publication.v2.json"
    s3.head_object = orig_head  # type: ignore[method-assign]

    # 6. Conflicting duplicate key (same R2 key, different sha256) fails closed before any upload!
    real_verify = pp.verify_export_dir

    def verify_with_conflict(path: Path) -> dict[str, Any]:
        res = real_verify(path)
        bad_v2 = json.loads(json.dumps(res["manifestV2"]))
        bad_v2["tables"]["people"]["parts"][0]["sha256"] = "f" * 64
        res["manifestV2"] = bad_v2
        return res

    monkeypatch.setattr(pp, "verify_export_dir", verify_with_conflict)
    with pytest.raises(ValueError, match="Conflicting manifest entries"):
        pp.publish_export_to_r2(dir2, client=None, bucket=bucket, dry_run=True)

    # 7. Mismatched v2 entry URL fails closed before any upload!
    def verify_with_bad_v2_url(path: Path) -> dict[str, Any]:
        res = real_verify(path)
        bad_v2 = json.loads(json.dumps(res["manifestV2"]))
        bad_v2["derivedTables"]["ultimate_controllers"]["url"] = (
            bad_v2["derivedTables"]["ultimate_controllers"]["url"].replace("/releases/", "/wrong/releases/")
        )
        res["manifestV2"] = bad_v2
        return res

    monkeypatch.setattr(pp, "verify_export_dir", verify_with_bad_v2_url)
    with pytest.raises(ValueError, match="public URL"):
        pp.publish_export_to_r2(dir2, client=None, bucket=bucket, dry_run=True)


@mock_aws
def test_r2_publish_v2_mutable_top_level_power_diff_index(tmp_path: Path) -> None:
    """Top-level mutable power_diff/index.json uses no-store + CAS updates cleanly across releases (never fails IfNoneMatch='*')."""
    _, dir1, _, _ = _export_v1_plus_v2_release(
        tmp_path / "r1",
        release_id="urn:spicyentities:release:seed-v30:aaaaaaaaaaaa",
        published_at="2026-12-20T00:00:00Z",
        shard_max_bytes=None,
        emit_graph_artifacts=False,
        emit_derived_tables=False,
    )
    _, dir2, _, v2_r2 = _export_v1_plus_v2_release(
        tmp_path / "r2",
        release_id="urn:spicyentities:release:seed-v30:bbbbbbbbbbbb",
        published_at="2026-12-21T00:00:00Z",
        prev_dir=dir1,
        shard_max_bytes=None,
        emit_graph_artifacts=False,
        emit_derived_tables=False,
    )
    _, dir3, _, v2_r3 = _export_v1_plus_v2_release(
        tmp_path / "r3",
        release_id="urn:spicyentities:release:seed-v30:cccccccccccc",
        published_at="2026-12-22T00:00:00Z",
        prev_dir=dir2,
        shard_max_bytes=None,
        emit_graph_artifacts=False,
        emit_derived_tables=False,
    )

    # Relocate powerDiff.index to mutable top-level power_diff/index.json in both dir2 and dir3
    def _repoint_mutable_index(export_dir: Path, v2_doc: dict[str, Any]) -> bytes:
        orig_idx = export_dir / v2_doc["powerDiff"]["index"]["path"]
        idx_bytes = orig_idx.read_bytes()
        top_idx = export_dir / "power_diff" / "index.json"
        top_idx.parent.mkdir(parents=True, exist_ok=True)
        top_idx.write_bytes(idx_bytes)
        v2_doc["powerDiff"]["index"] = {
            "path": "power_diff/index.json",
            "url": f"{v2_doc['baseUrl']}/power_diff/index.json",
            "sha256": hashlib.sha256(idx_bytes).hexdigest(),
            "bytes": len(idx_bytes),
        }
        (export_dir / "publication.v2.json").write_text(
            json.dumps(v2_doc, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        return idx_bytes

    idx_bytes_r2 = _repoint_mutable_index(dir2, v2_r2)
    idx_bytes_r3 = _repoint_mutable_index(dir3, v2_r3)
    assert idx_bytes_r2 != idx_bytes_r3

    bucket = "spicygov-mutable-idx"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)
    put_calls: list[dict[str, Any]] = []
    orig_put = s3.put_object

    def spy_put(**kwargs: Any) -> Any:
        put_calls.append({k: v for k, v in kwargs.items() if k != "Body"})
        return orig_put(**kwargs)

    s3.put_object = spy_put  # type: ignore[method-assign]

    # Publish Release 2 (initial creation of top-level spicyentities/power_diff/index.json)
    res2 = pp.publish_export_to_r2(dir2, client=s3, bucket=bucket, prefix="spicyentities")
    assert res2["selectionVerified"] is True and res2["selectionV2Verified"] is True
    idx_key = "spicyentities/power_diff/index.json"
    put_keys_r2 = [c["Key"] for c in put_calls]
    assert put_keys_r2.index(idx_key) < put_keys_r2.index("spicyentities/publication.v1.json")
    assert put_keys_r2[-2:] == ["spicyentities/publication.v1.json", "spicyentities/publication.v2.json"]
    idx_head_r2 = s3.head_object(Bucket=bucket, Key=idx_key)
    assert idx_head_r2["CacheControl"] == pp.CACHE_CONTROL_MANIFEST
    assert s3.get_object(Bucket=bucket, Key=idx_key)["Body"].read() == idx_bytes_r2

    # Publish Release 3 (updates existing spicyentities/power_diff/index.json via IfMatch + no-store!)
    put_calls.clear()
    res3 = pp.publish_export_to_r2(dir3, client=s3, bucket=bucket, prefix="spicyentities")
    assert res3["selectionVerified"] is True and res3["selectionV2Verified"] is True
    idx_put_r3 = next(c for c in put_calls if c["Key"] == idx_key)
    assert idx_put_r3.get("IfMatch") == idx_head_r2["ETag"]
    assert "IfNoneMatch" not in idx_put_r3
    assert idx_put_r3["CacheControl"] == pp.CACHE_CONTROL_MANIFEST
    assert s3.get_object(Bucket=bucket, Key=idx_key)["Body"].read() == idx_bytes_r3

    # Re-publish Release 3: top-level power_diff/index.json already matches -> skipped cleanly!
    put_calls.clear()
    res3_again = pp.publish_export_to_r2(dir3, client=s3, bucket=bucket, prefix="spicyentities")
    assert idx_key in res3_again["skipped"]
    assert [c["Key"] for c in put_calls] == ["spicyentities/publication.v1.json", "spicyentities/publication.v2.json"]


@mock_aws
def test_publish_catalog_v2_and_cli_publish_export_dry_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """publish_catalog() passes v2 flags end-to-end; CLI publish & publish-export work cleanly without rebuilding."""
    prev_cat, _ = _build_synthetic_catalog(
        tmp_path / "prev" / "compiled",
        release_id="urn:spicyentities:release:seed-v30:111111111111",
    )
    prev_dir = tmp_path / "prev" / "export"
    pp.export_public_release(prev_cat, prev_dir, published_at="2026-12-20T00:00:00Z", emit_v2=False, emit_legacy_v1=True)

    curr_cat, _ = _build_synthetic_catalog(
        tmp_path / "curr" / "compiled",
        release_id="urn:spicyentities:release:seed-v30:222222222222",
        use_canonical_rel_keys=True,
    )

    # 1. publish_catalog() live moto publish with ALL v2 flags enabled
    bucket = "spicygov-cat-v2"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)
    stage_dir = tmp_path / "staged_v2"
    live_res = pp.publish_catalog(
        curr_cat,
        staging_dir=stage_dir,
        client=s3,
        bucket=bucket,
        prefix="spicyentities",
        emit_v2=True,
        emit_legacy_v1=True,
        shard_max_bytes=1,
        emit_graph_artifacts=True,
        emit_derived_tables=True,
        power_diff_prev_dir=prev_dir,
    )
    assert live_res["selectionVerified"] is True
    assert live_res["selectionV2Verified"] is True
    assert live_res["manifestV2Key"] == "spicyentities/publication.v2.json"
    assert (stage_dir / "publication.v2.json").is_file()
    assert any(k.endswith("/derived_ultimate_controllers.parquet") for k in live_res["uploaded"])
    assert any(k.endswith("/graph_topology.parquet") for k in live_res["uploaded"])
    assert any("/power_diff/" in k for k in live_res["uploaded"])

    # 2. CLI `verify` outputs both publicationSha256 and publicationV2Sha256
    assert pp.main(["verify", "--export-dir", str(stage_dir)]) == 0
    ver_out = json.loads(capsys.readouterr().out)
    assert ver_out["verified"] is True
    assert ver_out["publicationSha256"] == _sha256_file(stage_dir / "publication.v1.json")
    assert ver_out["publicationV2Sha256"] == _sha256_file(stage_dir / "publication.v2.json")

    # 3. CLI `publish --emit-v2 ... --dry-run` works end-to-end
    assert (
        pp.main(
            [
                "publish",
                "--catalog-dir",
                str(curr_cat),
                "--emit-v2",
                "--shard-max-bytes",
                "1",
                "--emit-graph-artifacts",
                "--emit-derived-tables",
                "--power-diff-prev-dir",
                str(prev_dir),
                "--dry-run",
            ]
        )
        == 0
    )
    pub_dry = json.loads(capsys.readouterr().out)
    assert pub_dry["dryRun"] is True
    assert pub_dry["plannedManifestV2Key"] == "spicyentities/publication.v2.json"
    assert any(k.endswith("/derived_ultimate_controllers.parquet") for k in pub_dry["plannedV2Keys"])
    assert any("/power_diff/" in k for k in pub_dry["plannedV2Keys"])

    # 4. CLI `publish-export --export-dir ... --dry-run` reuses verified export WITHOUT rebuilding!
    def _forbid_export(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("publish-export must NOT invoke export_public_release()")

    monkeypatch.setattr(pp, "export_public_release", _forbid_export)
    assert (
        pp.main(
            [
                "publish-export",
                "--export-dir",
                str(stage_dir),
                "--expected-manifest-sha256",
                ver_out["publicationSha256"],
                "--expected-manifest-v2-sha256",
                ver_out["publicationV2Sha256"],
                "--dry-run",
                "--skip-resolver-pack",
            ]
        )
        == 0
    )
    pub_exp_dry = json.loads(capsys.readouterr().out)
    assert pub_exp_dry["dryRun"] is True
    assert pub_exp_dry["resolver"] is None
    assert pub_exp_dry["plannedManifestKey"] == "spicyentities/publication.v1.json"
    assert pub_exp_dry["plannedManifestV2Key"] == "spicyentities/publication.v2.json"
    assert any(k.endswith("/graph_topology.parquet") for k in pub_exp_dry["plannedV2Keys"])
    assert any(k.endswith("/derived_ultimate_controllers.parquet") for k in pub_exp_dry["plannedV2Keys"])
    assert any(k.endswith("/power_diff/index.json") for k in pub_exp_dry["plannedV2Keys"])


@mock_aws
def test_r2_pub_v2_round1_finding1_top_level_and_symlink_guards(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Finding 1: v2 top-level path/url/sha256 parity on tables & searchEntities + symlink blocking."""
    _, sharded_dir, _, v2_sharded = _export_v1_plus_v2_release(
        tmp_path / "sharded",
        release_id="urn:spicyentities:release:seed-v30:111111111111",
        published_at="2026-12-20T00:00:00Z",
        shard_max_bytes=1,
        emit_graph_artifacts=False,
        emit_derived_tables=False,
    )
    _, single_dir, _, v2_single = _export_v1_plus_v2_release(
        tmp_path / "single",
        release_id="urn:spicyentities:release:seed-v30:222222222222",
        published_at="2026-12-20T00:00:00Z",
        shard_max_bytes=None,
        emit_graph_artifacts=False,
        emit_derived_tables=False,
    )
    sharded_v2_path = sharded_dir / "publication.v2.json"
    orig_sharded_bytes = sharded_v2_path.read_bytes()
    single_v2_path = single_dir / "publication.v2.json"
    orig_single_bytes = single_v2_path.read_bytes()

    bucket = "spicygov-f1"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)
    put_calls: list[str] = []
    orig_put = s3.put_object

    def spy_put(**kwargs: Any) -> Any:
        put_calls.append(kwargs["Key"])
        return orig_put(**kwargs)

    s3.put_object = spy_put  # type: ignore[method-assign]

    # 1a. Multi-part searchEntities declaring symlinked top-level `path` MUST be rejected with ZERO R2 uploads!
    outside_secret = tmp_path / "secret.parquet"
    outside_secret.write_bytes(b"SECRET-DATA")
    rel_prefix = v2_sharded["prefix"]
    sym_target = sharded_dir / rel_prefix / "leaked_search.parquet"
    os.symlink(outside_secret, sym_target)
    try:
        bad_se = json.loads(orig_sharded_bytes)
        bad_se["searchEntities"]["path"] = f"{rel_prefix}/leaked_search.parquet"
        bad_se["searchEntities"]["url"] = f"{bad_se['baseUrl']}/{rel_prefix}/leaked_search.parquet"
        bad_se["searchEntities"]["sha256"] = _sha256_file(outside_secret)
        sharded_v2_path.write_text(json.dumps(bad_se), encoding="utf-8")
        with pytest.raises(ValueError, match="top-level path/url/sha256"):
            pp.verify_export_dir(sharded_dir)
        with pytest.raises(ValueError, match="top-level path/url/sha256"):
            pp.publish_export_to_r2(sharded_dir, client=s3, bucket=bucket, prefix="spicyentities")
        assert put_calls == []
    finally:
        sym_target.unlink(missing_ok=True)
        sharded_v2_path.write_bytes(orig_sharded_bytes)

    # 1b. Multi-part table declaring dangling top-level path/url/sha256 MUST fail closed
    assert len(v2_sharded["tables"]["projected_relationships"]["parts"]) >= 2
    for field, val in (
        ("path", v2_sharded["tables"]["projected_relationships"]["parts"][0]["path"]),
        ("url", v2_sharded["tables"]["projected_relationships"]["parts"][0]["url"]),
        ("sha256", v2_sharded["tables"]["projected_relationships"]["parts"][0]["sha256"]),
    ):
        mut = json.loads(orig_sharded_bytes)
        mut["tables"]["projected_relationships"][field] = val
        sharded_v2_path.write_text(json.dumps(mut), encoding="utf-8")
        with pytest.raises(ValueError, match="top-level path/url/sha256"):
            pp.verify_export_dir(sharded_dir)
    sharded_v2_path.write_bytes(orig_sharded_bytes)

    # 1c. Single-part v2 table & searchEntities: mismatched top-level path/url/sha256 or missing pair MUST fail closed
    assert len(v2_single["tables"]["people"]["parts"]) == 1
    assert len(v2_single["searchEntities"]["parts"]) == 1

    # Single-part table: url without path, path without url, wrong path, wrong url, wrong sha256
    for mutator, pattern in (
        (lambda m: m["tables"]["people"].pop("path"), "both be present"),
        (lambda m: m["tables"]["people"].pop("url"), "both be present"),
        (
            lambda m: m["tables"]["people"].update(
                {
                    "path": m["tables"]["organizations"]["path"],
                    "url": m["tables"]["organizations"]["url"],
                }
            ),
            "disagrees with parts\\[0\\]\\.path",
        ),
        (
            lambda m: m["tables"]["people"].__setitem__("sha256", "0" * 64),
            "disagrees with parts\\[0\\]\\.sha256",
        ),
        (
            lambda m: m["searchEntities"].update({"path": m["searchEntities"]["parts"][0]["path"]}),
            "both be present",
        ),
        (
            lambda m: m["searchEntities"].update(
                {
                    "path": m["tables"]["people"]["path"],
                    "url": m["tables"]["people"]["url"],
                }
            ),
            "disagrees with parts\\[0\\]\\.path",
        ),
        (
            lambda m: m["searchEntities"].update({"sha256": "0" * 64}),
            "disagrees with parts\\[0\\]\\.sha256",
        ),
    ):
        mut = json.loads(orig_single_bytes)
        mutator(mut)
        single_v2_path.write_text(json.dumps(mut), encoding="utf-8")
        with pytest.raises(ValueError, match=pattern):
            pp.verify_export_dir(single_dir)
    single_v2_path.write_bytes(orig_single_bytes)

    # 1d. Defense-in-depth inside _plan_v2_entry(): symlinked part refused even if verify_export_dir is bypassed!
    real_verify = pp.verify_export_dir
    part0_rel = v2_sharded["tables"]["projected_relationships"]["parts"][0]["path"]
    part0_path = sharded_dir / part0_rel
    orig_part_bytes = part0_path.read_bytes()
    decoy = tmp_path / "decoy.parquet"
    decoy.write_bytes(orig_part_bytes)
    cached_verified = real_verify(sharded_dir)
    part0_path.unlink()
    os.symlink(decoy, part0_path)
    try:
        monkeypatch.setattr(pp, "verify_export_dir", lambda _p: cached_verified)
        with pytest.raises(ValueError, match="symlink"):
            pp.publish_export_to_r2(sharded_dir, client=s3, bucket=bucket, prefix="spicyentities")
        assert put_calls == []
    finally:
        part0_path.unlink(missing_ok=True)
        part0_path.write_bytes(orig_part_bytes)


@mock_aws
def test_r2_pub_v2_round1_finding2_preflight_stale_cas_prevents_split_brain(tmp_path: Path) -> None:
    """Finding 2: Stale expected_manifest_v2_etag (or v1 etag) aborts BEFORE any put_object, preventing split-brain."""
    from botocore.exceptions import ClientError

    _, dir1, _, _ = _export_v1_plus_v2_release(
        tmp_path / "r1",
        release_id="urn:spicyentities:release:seed-v30:aaaaaaaaaaaa",
        published_at="2026-12-20T00:00:00Z",
        shard_max_bytes=1,
        emit_graph_artifacts=True,
        emit_derived_tables=True,
    )
    _, dir2, _, v2_r2 = _export_v1_plus_v2_release(
        tmp_path / "r2",
        release_id="urn:spicyentities:release:seed-v30:bbbbbbbbbbbb",
        published_at="2026-12-21T00:00:00Z",
        prev_dir=dir1,
        shard_max_bytes=1,
        emit_graph_artifacts=True,
        emit_derived_tables=True,
    )

    # Also test with a mutable top-level power_diff/index.json on dir2!
    orig_idx = dir2 / v2_r2["powerDiff"]["index"]["path"]
    idx_bytes_r2 = orig_idx.read_bytes()
    top_idx = dir2 / "power_diff" / "index.json"
    top_idx.parent.mkdir(parents=True, exist_ok=True)
    top_idx.write_bytes(idx_bytes_r2)
    v2_r2["powerDiff"]["index"] = {
        "path": "power_diff/index.json",
        "url": f"{v2_r2['baseUrl']}/power_diff/index.json",
        "sha256": hashlib.sha256(idx_bytes_r2).hexdigest(),
        "bytes": len(idx_bytes_r2),
    }
    (dir2 / "publication.v2.json").write_text(json.dumps(v2_r2, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    bucket = "spicygov-f2"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)

    # Publish Release 1 live
    r1 = pp.publish_export_to_r2(dir1, client=s3, bucket=bucket, prefix="spicyentities")
    assert r1["selectionVerified"] is True and r1["selectionV2Verified"] is True
    live_v1_r1 = s3.get_object(Bucket=bucket, Key="spicyentities/publication.v1.json")["Body"].read()
    live_v2_r1 = s3.get_object(Bucket=bucket, Key="spicyentities/publication.v2.json")["Body"].read()
    keys_before = {obj["Key"] for obj in s3.list_objects_v2(Bucket=bucket).get("Contents", [])}

    put_calls: list[str] = []
    orig_put = s3.put_object

    def spy_put(**kwargs: Any) -> Any:
        put_calls.append(kwargs["Key"])
        return orig_put(**kwargs)

    s3.put_object = spy_put  # type: ignore[method-assign]

    # 1. Publishing DIFFERENT release dir2 with stale expected_manifest_v2_etag -> ZERO put_object calls, ZERO split-brain!
    with pytest.raises(ClientError) as exc_v2:
        pp.publish_export_to_r2(
            dir2,
            client=s3,
            bucket=bucket,
            prefix="spicyentities",
            expected_manifest_v2_etag='"stale-v2"',
        )
    assert exc_v2.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412
    assert put_calls == [], f"Expected zero put_object calls on stale v2 ETag, got {put_calls}"
    assert s3.get_object(Bucket=bucket, Key="spicyentities/publication.v1.json")["Body"].read() == live_v1_r1
    assert s3.get_object(Bucket=bucket, Key="spicyentities/publication.v2.json")["Body"].read() == live_v2_r1
    assert {obj["Key"] for obj in s3.list_objects_v2(Bucket=bucket).get("Contents", [])} == keys_before

    # 2. Publishing DIFFERENT release dir2 with stale expected_manifest_etag -> ZERO put_object calls (mutable index untouched too!)
    with pytest.raises(ClientError) as exc_v1:
        pp.publish_export_to_r2(
            dir2,
            client=s3,
            bucket=bucket,
            prefix="spicyentities",
            expected_manifest_etag='"stale-v1"',
        )
    assert exc_v1.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412
    assert put_calls == [], f"Expected zero put_object calls on stale v1 ETag, got {put_calls}"
    assert s3.get_object(Bucket=bucket, Key="spicyentities/publication.v1.json")["Body"].read() == live_v1_r1
    assert s3.get_object(Bucket=bucket, Key="spicyentities/publication.v2.json")["Body"].read() == live_v2_r1
    assert {obj["Key"] for obj in s3.list_objects_v2(Bucket=bucket).get("Contents", [])} == keys_before


@mock_aws
def test_r2_pub_v2_round1_finding3_post_v1_v2_put_failure_preserves_receipt(tmp_path: Path) -> None:
    """Finding 3: Post-v1 publication.v2.json PUT failure raises PublicationReadbackError with partial receipt & __cause__."""
    from botocore.exceptions import ClientError

    _, dir1, _, _ = _export_v1_plus_v2_release(
        tmp_path / "r1",
        release_id="urn:spicyentities:release:seed-v30:aaaaaaaaaaaa",
        published_at="2026-12-20T00:00:00Z",
        shard_max_bytes=None,
        emit_graph_artifacts=False,
        emit_derived_tables=False,
    )
    _, dir2, _, _ = _export_v1_plus_v2_release(
        tmp_path / "r2",
        release_id="urn:spicyentities:release:seed-v30:bbbbbbbbbbbb",
        published_at="2026-12-21T00:00:00Z",
        shard_max_bytes=None,
        emit_graph_artifacts=False,
        emit_derived_tables=False,
    )

    bucket = "spicygov-f3"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)
    orig_put = s3.put_object

    # Seed Release 1
    pp.publish_export_to_r2(dir1, client=s3, bucket=bucket, prefix="spicyentities")

    # Simulate a genuine concurrent 412 race ONLY on publication.v2.json AFTER publication.v1.json committed!
    competitor_v2 = b'{"releaseId":"urn:spicyentities:release:seed-v30:cccccccccccc"}'

    def race_v2_only(**kwargs: Any) -> Any:
        if kwargs["Key"] == "spicyentities/publication.v2.json":
            orig_put(Bucket=bucket, Key="spicyentities/publication.v2.json", Body=competitor_v2, ContentType="application/json")
        return orig_put(**kwargs)

    s3.put_object = race_v2_only  # type: ignore[method-assign]
    with pytest.raises(pp.PublicationReadbackError, match="publication\\.v2\\.json") as exc_race:
        pp.publish_export_to_r2(dir2, client=s3, bucket=bucket, prefix="spicyentities")

    # Partial receipt preserves that v1 IS live while v2 did NOT commit, and exposes original ClientError 412!
    assert isinstance(exc_race.value.__cause__, ClientError)
    assert exc_race.value.__cause__.response["ResponseMetadata"]["HTTPStatusCode"] == 412
    receipt = exc_race.value.receipt
    assert receipt["selectionVerified"] is True
    assert receipt["selectionV2Verified"] is False
    assert receipt["manifestKey"] == "spicyentities/publication.v1.json"
    assert receipt["manifestV2Key"] == "spicyentities/publication.v2.json"
    assert "spicyentities/publication.v1.json" in receipt["uploaded"]
    assert "spicyentities/publication.v2.json" not in receipt["uploaded"]
    assert s3.get_object(Bucket=bucket, Key="spicyentities/publication.v2.json")["Body"].read() == competitor_v2


def test_r2_pub_v2_round1_finding4_non_bool_int_intradir_symlink_and_non_object_v2(tmp_path: Path) -> None:
    """Finding 4: bool rows=True on 1-row v2 table, intra-dir symlink in parts[], symlinked v2, and non-object JSON v2."""
    _, out_dir, _, v2 = _export_v1_plus_v2_release(
        tmp_path / "f4",
        release_id="urn:spicyentities:release:seed-v30:111111111111",
        published_at="2026-12-20T00:00:00Z",
        shard_max_bytes=1,
        emit_graph_artifacts=False,
        emit_derived_tables=False,
    )
    v2_path = out_dir / "publication.v2.json"
    orig_v2_bytes = v2_path.read_bytes()

    # 1. JSON bool `rows: true` on a 1-row table (`entity_redirects` has exactly 1 row, where `1 == True` in Python!)
    assert v2["tables"]["entity_redirects"]["rows"] == 1
    assert v2["tables"]["entity_redirects"]["parts"][0]["rows"] == 1
    for mutator in (
        lambda m: m["tables"]["entity_redirects"].__setitem__("rows", True),
        lambda m: m["tables"]["entity_redirects"]["parts"][0].__setitem__("rows", True),
        lambda m: m["tables"]["entity_redirects"].__setitem__("bytes", True),
        lambda m: m["tables"]["entity_redirects"]["parts"][0].__setitem__("bytes", True),
        lambda m: m["searchEntities"].__setitem__("rows", True),
        lambda m: m["searchEntities"]["parts"][0].__setitem__("rows", True),
        lambda m: m["searchEntities"]["parts"][0].__setitem__("bytes", True),
    ):
        mut = json.loads(orig_v2_bytes)
        mutator(mut)
        v2_path.write_text(json.dumps(mut), encoding="utf-8")
        with pytest.raises(ValueError, match="(?:positive integer|integer >= 0)"):
            pp.verify_export_dir(out_dir)
    v2_path.write_bytes(orig_v2_bytes)

    # 2. Intra-release_dir symlink in v2-only tables[*].parts[] and searchEntities.parts[] MUST be rejected!
    for rel_target in (
        v2["tables"]["projected_relationships"]["parts"][0]["path"],
        v2["searchEntities"]["parts"][0]["path"],
    ):
        target_path = out_dir / rel_target
        real_copy = target_path.with_name(target_path.name + ".real")
        orig_bytes = target_path.read_bytes()
        real_copy.write_bytes(orig_bytes)
        target_path.unlink()
        os.symlink(real_copy, target_path)  # symlink stays INSIDE release_dir!
        try:
            with pytest.raises(ValueError, match="symlink"):
                pp.verify_export_dir(out_dir)
        finally:
            target_path.unlink(missing_ok=True)
            real_copy.unlink(missing_ok=True)
            target_path.write_bytes(orig_bytes)

    # 3. Symlinked publication.v2.json MUST be rejected!
    v2_real = tmp_path / "real_v2.json"
    v2_real.write_bytes(orig_v2_bytes)
    v2_path.unlink()
    os.symlink(v2_real, v2_path)
    try:
        with pytest.raises(ValueError, match="symlink"):
            pp.verify_export_dir(out_dir)
        with pytest.raises(ValueError, match="symlink"):
            pp.publish_export_to_r2(out_dir, client=None, bucket="spicygov-f4", dry_run=True)
    finally:
        v2_path.unlink(missing_ok=True)
        v2_path.write_bytes(orig_v2_bytes)

    # 4. Non-object JSON publication.v2.json (list / string / int) MUST raise ValueError (not AttributeError)!
    for bad_json in ("[]", '"hello"', "42", "null"):
        v2_path.write_text(bad_json, encoding="utf-8")
        with pytest.raises(ValueError, match="JSON object"):
            pp.verify_export_dir(out_dir)
    v2_path.write_bytes(orig_v2_bytes)
    assert pp.verify_export_dir(out_dir)["audit"]["passed"] is True


@mock_aws
def test_r2_pub_v2_round1_finding5_dm_ledger_mutable_reconcile_collisions_and_cli_fail_fast(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Finding 5: v2 datasetManifest/coverageLedger errors, mutable reconcilable PUT, key collisions, and CLI fail-fast."""
    from botocore.exceptions import ClientError

    _, dir1, _, v2_doc1 = _export_v1_plus_v2_release(
        tmp_path / "r1",
        release_id="urn:spicyentities:release:seed-v30:aaaaaaaaaaaa",
        published_at="2026-12-20T00:00:00Z",
        shard_max_bytes=None,
        emit_graph_artifacts=False,
        emit_derived_tables=False,
    )
    _, dir2, _, v2_doc2 = _export_v1_plus_v2_release(
        tmp_path / "r2",
        release_id="urn:spicyentities:release:seed-v30:bbbbbbbbbbbb",
        published_at="2026-12-21T00:00:00Z",
        prev_dir=dir1,
        shard_max_bytes=None,
        emit_graph_artifacts=False,
        emit_derived_tables=False,
    )

    # Plant a valid release-scoped coverage_ledger.json into dir1/v2 so we test v2.coverageLedger failure paths too!
    cl_src = dir1 / pp.COVERAGE_LEDGER_FILENAME
    cl_bytes = cl_src.read_bytes()
    cl_rel = f"{v2_doc1['prefix']}/{pp.COVERAGE_LEDGER_FILENAME}"
    cl_dest = dir1 / cl_rel
    cl_dest.write_bytes(cl_bytes)
    v2_doc1["coverageLedger"] = {
        "path": cl_rel,
        "url": f"{v2_doc1['baseUrl']}/{cl_rel}",
        "sha256": hashlib.sha256(cl_bytes).hexdigest(),
        "bytes": len(cl_bytes),
    }
    v2_path1 = dir1 / "publication.v2.json"
    v2_path1.write_text(json.dumps(v2_doc1, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    orig_v2_1 = v2_path1.read_bytes()
    assert pp.verify_export_dir(dir1)["audit"]["passed"] is True

    # 1. v2.searchEntities.datasetManifest & v2.coverageLedger failure paths in verify_export_dir()
    for mutator, match in (
        (lambda m: m["searchEntities"].__setitem__("datasetManifest", "bad"), "must be an object"),
        (lambda m: m["searchEntities"]["datasetManifest"].__setitem__("url", "https://evil.example/x"), "url"),
        (lambda m: m["searchEntities"]["datasetManifest"].__setitem__("bytes", True), "positive integer"),
        (lambda m: m["searchEntities"]["datasetManifest"].__setitem__("sha256", "0" * 64), "sha256 mismatch"),
        (lambda m: m.__setitem__("coverageLedger", "bad"), "must be an object"),
        (lambda m: m["coverageLedger"].__setitem__("url", "https://evil.example/x"), "url"),
        (lambda m: m["coverageLedger"].__setitem__("bytes", True), "positive integer"),
        (lambda m: m["coverageLedger"].__setitem__("sha256", "0" * 64), "sha256 mismatch"),
    ):
        mut = json.loads(orig_v2_1)
        mutator(mut)
        v2_path1.write_text(json.dumps(mut), encoding="utf-8")
        with pytest.raises(ValueError, match=match):
            pp.verify_export_dir(dir1)
    v2_path1.write_bytes(orig_v2_1)

    # Symlinked v2 coverageLedger refused
    cl_real = tmp_path / "cl_real.json"
    cl_real.write_bytes(cl_bytes)
    cl_dest.unlink()
    os.symlink(cl_real, cl_dest)
    try:
        with pytest.raises(ValueError, match="symlink"):
            pp.verify_export_dir(dir1)
    finally:
        cl_dest.unlink(missing_ok=True)
        cl_dest.write_bytes(cl_bytes)

    # 2. _upload_mutable_objects() reconcilable 412 PUT recovery AND non-reconcilable 403 refusal!
    orig_idx = dir2 / v2_doc2["powerDiff"]["index"]["path"]
    idx_bytes = orig_idx.read_bytes()
    top_idx = dir2 / "power_diff" / "index.json"
    top_idx.parent.mkdir(parents=True, exist_ok=True)
    top_idx.write_bytes(idx_bytes)
    v2_doc2["powerDiff"]["index"] = {
        "path": "power_diff/index.json",
        "url": f"{v2_doc2['baseUrl']}/power_diff/index.json",
        "sha256": hashlib.sha256(idx_bytes).hexdigest(),
        "bytes": len(idx_bytes),
    }
    (dir2 / "publication.v2.json").write_text(json.dumps(v2_doc2, indent=2, sort_keys=True) + "\n", encoding="utf-8")

    bucket = "spicygov-f5"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)
    orig_put = s3.put_object
    idx_key = "spicyentities/power_diff/index.json"

    # 2a. Reconcilable 412 after committed PUT on mutable top-level power_diff/index.json -> succeeds cleanly!
    def commit_mutable_then_412(**kwargs: Any) -> Any:
        if kwargs["Key"] == idx_key:
            orig_put(**kwargs)
            raise ClientError(
                {
                    "Error": {"Code": "PreconditionFailed", "Message": "Retry saw committed mutable index"},
                    "ResponseMetadata": {"HTTPStatusCode": 412},
                },
                "PutObject",
            )
        return orig_put(**kwargs)

    s3.put_object = commit_mutable_then_412  # type: ignore[method-assign]
    r_rec = pp.publish_export_to_r2(dir2, client=s3, bucket=bucket, prefix="spicyentities")
    assert r_rec["selectionVerified"] is True and r_rec["selectionV2Verified"] is True
    assert idx_key in r_rec["uploaded"]

    # 2b. Non-reconcilable 403 on mutable object fails closed and does NOT touch publication pointers!
    s3.put_object = orig_put  # type: ignore[method-assign]
    s3.put_object(Bucket=bucket, Key=idx_key, Body=b'{"stale":true}', ContentType="application/json")
    prev_v2_body = s3.get_object(Bucket=bucket, Key="spicyentities/publication.v2.json")["Body"].read()

    def raise_403_on_mutable(**kwargs: Any) -> Any:
        if kwargs["Key"] == idx_key:
            raise ClientError(
                {"Error": {"Code": "AccessDenied", "Message": "Forbidden"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
                "PutObject",
            )
        return orig_put(**kwargs)

    s3.put_object = raise_403_on_mutable  # type: ignore[method-assign]
    with pytest.raises(ClientError) as exc_m403:
        pp.publish_export_to_r2(dir2, client=s3, bucket=bucket, prefix="spicyentities")
    assert exc_m403.value.response["ResponseMetadata"]["HTTPStatusCode"] == 403
    assert s3.get_object(Bucket=bucket, Key="spicyentities/publication.v2.json")["Body"].read() == prev_v2_body
    s3.put_object = orig_put  # type: ignore[method-assign]

    # 3. Mutable/immutable key collision AND manifest-pointer key collision refused fail-closed!
    real_verify = pp.verify_export_dir

    def verify_mutable_immutable_collision(path: Path) -> dict[str, Any]:
        res = real_verify(path)
        bad_v2 = json.loads(json.dumps(res["manifestV2"]))
        # Point powerDiff.latest (immutable) and powerDiff.index (mutable) at the exact same top-level key!
        bad_v2["powerDiff"]["latest"] = dict(bad_v2["powerDiff"]["index"])
        res["manifestV2"] = bad_v2
        return res

    monkeypatch.setattr(pp, "verify_export_dir", verify_mutable_immutable_collision)
    with pytest.raises(ValueError, match="Conflicting mutable/immutable"):
        pp.publish_export_to_r2(dir2, client=None, bucket=bucket, dry_run=True)

    def verify_manifest_pointer_collision(path: Path) -> dict[str, Any]:
        res = real_verify(path)
        bad_v2 = json.loads(json.dumps(res["manifestV2"]))
        bad_v2["powerDiff"]["index"]["path"] = "publication.v2.json"
        bad_v2["powerDiff"]["index"]["url"] = f"{bad_v2['baseUrl']}/publication.v2.json"
        res["manifestV2"] = bad_v2
        return res

    monkeypatch.setattr(pp, "verify_export_dir", verify_manifest_pointer_collision)
    with pytest.raises(ValueError, match="collides with manifest pointer key"):
        pp.publish_export_to_r2(dir2, client=None, bucket=bucket, dry_run=True)
    monkeypatch.setattr(pp, "verify_export_dir", real_verify)

    # 4. CLI `publish-export --skip-resolver-pack` WITHOUT `--dry-run` fails fast BEFORE checking bucket/endpoint/creds!
    for env_var in ("R2_BUCKET_NAME", "R2_ENDPOINT", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY"):
        monkeypatch.delenv(env_var, raising=False)

    def _forbid_client(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("make_r2_client must not be called when --skip-resolver-pack is missing --dry-run")

    monkeypatch.setattr(pp, "make_r2_client", _forbid_client)
    with pytest.raises(SystemExit) as exc_cli:
        pp.main(["publish-export", "--export-dir", str(dir2), "--skip-resolver-pack"])
    assert exc_cli.value.code == 2
    assert "--skip-resolver-pack requires --dry-run" in capsys.readouterr().err


def test_forbidden_internal_tables_synced_with_schema_contract(tmp_path: Path) -> None:
    """Cross-repo contract sync: FORBIDDEN_INTERNAL_TABLES matches canonical schema_contract (0 drift)."""
    from spicyentities import schema_contract

    contract = schema_contract.load_schema_contract()
    assert pp.FORBIDDEN_INTERNAL_TABLES == schema_contract.forbidden_internal_tables(contract)
    assert pp.FORBIDDEN_TABLE_PREFIXES == schema_contract.forbidden_table_prefixes(contract)
    for required_internal in (
        "acquisitions",
        "entity_relationships",
        "entity-relationships",
        "identifier_attributes",
        "identifier-attributes",
        "normalized_entity_names",
        "normalized-entity-names",
        "originals",
    ):
        assert required_internal in pp.FORBIDDEN_INTERNAL_TABLES

    # Plant a newly-synced internal table in a clean export -> audit_export_dir fails closed!
    _, rel_dir = _fresh_release_dir(tmp_path)
    pq.write_table(pa.table({"x": [1]}), rel_dir / "acquisitions.parquet")
    with pytest.raises(pp.PrivacyAuditError, match="Forbidden internal/quarantine table"):
        pp.audit_export_dir(rel_dir)


@mock_aws
def test_resolver_seal_pins_publication_v2_sha256_in_v2_only_and_dual_modes(tmp_path: Path) -> None:
    """Default v2-only mode seals publicationSha256 == publicationV2Sha256 == v2_sha (unblocking
    spicy-regs@cabd1961c immediately); opt-in dual mode records publicationV2Sha256 alongside
    publicationSha256 == v1_sha (v2-native spicy-regs clients reading dual-mode releases require
    accepting publicationV2Sha256 or setting SPICYENTITIES_PUBLICATION_URL=.../publication.v1.json)."""
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")

    # 1. Default v2-only export: publicationSha256 == publicationV2Sha256 == sha256(publication.v2.json)
    v2_dir = tmp_path / "export_v2_only"
    pp.export_public_release(cat_dir, v2_dir, published_at="2026-12-26T00:00:00Z")
    assert not (v2_dir / "publication.v1.json").exists()
    v2_sha = _sha256_file(v2_dir / "publication.v2.json")

    s3 = boto3.client("s3", region_name="us-east-1")
    bucket = "spicygov-seal-v2-test"
    s3.create_bucket(Bucket=bucket)
    res_v2 = pp.publish_export_to_r2(v2_dir, client=s3, bucket=bucket, dry_run=False)
    assert res_v2["resolver"]["publicationSha256"] == v2_sha
    assert res_v2["resolver"]["publicationV2Sha256"] == v2_sha
    seal_v2 = json.loads(
        s3.get_object(Bucket=bucket, Key=f"{res_v2['resolver']['prefix']}/{SEAL}")["Body"].read()
    )
    assert seal_v2["publicationSha256"] == v2_sha
    assert seal_v2["publicationV2Sha256"] == v2_sha

    # 2. Dual v1+v2 opt-in export: publicationSha256 == v1 sha AND publicationV2Sha256 == v2 sha!
    dual_dir = tmp_path / "export_dual"
    pp.export_public_release(
        cat_dir, dual_dir, published_at="2026-12-26T00:00:01Z", emit_v2=True, emit_legacy_v1=True
    )
    dual_v1_sha = _sha256_file(dual_dir / "publication.v1.json")
    dual_v2_sha = _sha256_file(dual_dir / "publication.v2.json")
    assert dual_v1_sha != dual_v2_sha

    bucket_dual = "spicygov-seal-dual-test"
    s3.create_bucket(Bucket=bucket_dual)
    res_dual = pp.publish_export_to_r2(dual_dir, client=s3, bucket=bucket_dual, dry_run=False)
    assert res_dual["resolver"]["publicationSha256"] == dual_v1_sha
    assert res_dual["resolver"]["publicationV2Sha256"] == dual_v2_sha
    seal_dual = json.loads(
        s3.get_object(Bucket=bucket_dual, Key=f"{res_dual['resolver']['prefix']}/{SEAL}")["Body"].read()
    )
    assert seal_dual["publicationSha256"] == dual_v1_sha
    assert seal_dual["publicationV2Sha256"] == dual_v2_sha


def test_v2_manifest_never_persists_when_final_audit_or_atomic_commit_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fail-closed invariant: no publication.v2.json or .tmp survives if final_audit or os.replace fails."""
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled", use_canonical_rel_keys=True)

    # 1. Default v2-only mode: final_audit raises -> NO publication.v2.json, NO .tmp, NO coverage_ledger.json!
    out_audit_fail = tmp_path / "out_v2_audit_fail"
    observed_v2_during_audit: list[bool] = []

    def _fail_audit_and_check_disk(rel_dir: Path, **kwargs: Any) -> dict[str, Any]:
        observed_v2_during_audit.append((out_audit_fail / "publication.v2.json").exists())
        raise pp.PrivacyAuditError("planted final_audit failure")

    monkeypatch.setattr(pp, "audit_export_dir", _fail_audit_and_check_disk)
    with pytest.raises(pp.PrivacyAuditError, match="planted final_audit failure"):
        pp.export_public_release(cat_dir, out_audit_fail, published_at="2026-12-26T00:00:00Z")
    assert observed_v2_during_audit == [False], "publication.v2.json must NEVER exist on disk before final_audit passes"
    assert not (out_audit_fail / "publication.v2.json").exists()
    assert not (out_audit_fail / "publication.v2.json.tmp").exists()
    assert not (out_audit_fail / pp.COVERAGE_LEDGER_FILENAME).exists()

    # 2. Default v2-only mode WITH emit_graph_artifacts=True: pre-CSR audit passes, final_audit fails ->
    #    publication.v2.json was removed before final_audit AND neither v2 nor .tmp survives on disk!
    monkeypatch.undo()
    out_csr_audit_fail = tmp_path / "out_v2_csr_audit_fail"
    orig_audit = pp.audit_export_dir
    csr_audit_calls = 0
    seen_v2_at_final: list[bool] = []

    def _pass_first_fail_final(rel_dir: Path, **kwargs: Any) -> dict[str, Any]:
        nonlocal csr_audit_calls
        csr_audit_calls += 1
        if csr_audit_calls == 1:
            assert not (out_csr_audit_fail / "publication.v2.json").exists()
            return orig_audit(rel_dir, **kwargs)
        seen_v2_at_final.append((out_csr_audit_fail / "publication.v2.json").exists())
        raise pp.PrivacyAuditError("planted post-CSR final_audit failure")

    monkeypatch.setattr(pp, "audit_export_dir", _pass_first_fail_final)
    with pytest.raises(pp.PrivacyAuditError, match="planted post-CSR final_audit failure"):
        pp.export_public_release(
            cat_dir,
            out_csr_audit_fail,
            published_at="2026-12-26T00:00:00Z",
            emit_graph_artifacts=True,
        )
    assert csr_audit_calls == 2
    assert seen_v2_at_final == [False]
    assert not (out_csr_audit_fail / "publication.v2.json").exists()
    assert not (out_csr_audit_fail / "publication.v2.json.tmp").exists()
    assert not (out_csr_audit_fail / pp.COVERAGE_LEDGER_FILENAME).exists()

    # 3. Default v2-only mode: os.replace onto publication.v2.json raises -> neither v2 nor .tmp remains!
    monkeypatch.undo()
    out_replace_fail = tmp_path / "out_v2_replace_fail"
    orig_replace = pp.os.replace

    def _fail_v2_replace(src: Any, dst: Any) -> None:
        if Path(dst).name == "publication.v2.json":
            raise OSError("simulated atomic commit failure")
        orig_replace(src, dst)

    monkeypatch.setattr(pp.os, "replace", _fail_v2_replace)
    with pytest.raises(OSError, match="simulated atomic commit failure"):
        pp.export_public_release(cat_dir, out_replace_fail, published_at="2026-12-26T00:00:00Z")
    assert not (out_replace_fail / "publication.v2.json").exists()
    assert not (out_replace_fail / "publication.v2.json.tmp").exists()
    assert not (out_replace_fail / pp.COVERAGE_LEDGER_FILENAME).exists()

    # 4. Dual mode (emit_legacy_v1=True, emit_v2=True): final_audit fails -> publication.v2.json & .tmp unlinked!
    monkeypatch.undo()
    out_dual_fail = tmp_path / "out_dual_fail"
    dual_calls = 0

    def _pass_v1_fail_v2(rel_dir: Path, **kwargs: Any) -> dict[str, Any]:
        nonlocal dual_calls
        dual_calls += 1
        if dual_calls == 1:
            return orig_audit(rel_dir, **kwargs)
        raise pp.PrivacyAuditError("planted dual v2 final_audit failure")

    monkeypatch.setattr(pp, "audit_export_dir", _pass_v1_fail_v2)
    with pytest.raises(pp.PrivacyAuditError, match="planted dual v2 final_audit failure"):
        pp.export_public_release(
            cat_dir,
            out_dual_fail,
            published_at="2026-12-26T00:00:00Z",
            emit_v2=True,
            emit_legacy_v1=True,
        )
    assert not (out_dual_fail / "publication.v2.json").exists()
    assert not (out_dual_fail / "publication.v2.json.tmp").exists()

    # 5. Bool rejection on shard_max_bytes (Python bool is an int subclass).
    monkeypatch.undo()
    for bad_cap in (True, False, 0, -1):
        with pytest.raises(ValueError, match="shard_max_bytes"):
            pp.export_public_release(cat_dir, tmp_path / f"bad_cap_{bad_cap}", shard_max_bytes=bad_cap)
        with pytest.raises(ValueError, match="shard_max_bytes"):
            pp.publish_catalog(cat_dir, client=None, bucket="b", dry_run=True, shard_max_bytes=bad_cap)
    with pytest.raises(ValueError, match="shard_max_bytes"):
        pp._write_sharded_public_table(
            pa.table({"org_kind": ["corporation"], "org_id": ["org:0000000000000001"]}),
            table_name="organizations",
            domain_col="org_kind",
            sort_keys=("org_id",),
            release_dir=tmp_path / "bad_direct_cap",
            rel_prefix="releases/x",
            clean_base="https://data.spicygov.ai/spicyentities",
            max_shard_bytes=True,
            written_hashes={},
        )


def test_r2_tick4_matching_alias_sentinels_search_audit_and_coalescing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bugs 2, 3, 5, 6:
    - matching_alias and export_public=False labels are stripped from public entity_labels and rejected by audit;
    - searchEntitiesAudited is True on v2 sharded exports, and False fails closed when search_entities exists;
    - temporal sentinels (1753-01-01, 1899-12-30, future observed_at) are scrubbed while keeping future valid_through;
    - small tables coalesce to 1 part while production-scale tiny partitions coalesce to sorted shard_bucket parts.
    """
    from spicyentities.connectors._io import SENTINEL_DATES as IO_SENTINELS
    from spicyentities.guards import SENTINEL_DATES as GUARD_SENTINELS

    assert IO_SENTINELS == GUARD_SENTINELS

    cat_dir, data_dir = _build_synthetic_catalog(tmp_path / "compiled")
    # Inject matching_alias + export_public=False labels and 1753-01-01 / 1899-12-30 / future valid_through into compiled tables.
    lbl_path = data_dir / "tables" / "linked" / "entity-labels.parquet"
    lbl_tbl = pq.read_table(lbl_path)
    pub_eid = lbl_tbl["entity_id"][0].as_py()
    lbl_with_exp = lbl_tbl.append_column("export_public", pa.array([True] * lbl_tbl.num_rows, type=pa.bool_()))
    extra_lbl = pa.table(
        {
            col: (
                pa.array([pub_eid, pub_eid], type=lbl_with_exp.schema.field(col).type)
                if col == "entity_id"
                else pa.array(["matching_alias", "alias"], type=lbl_with_exp.schema.field(col).type)
                if col == "label_kind"
                else pa.array(["SECRET_MATCH_TOKEN", "HIDDEN_EXPORT_FALSE"], type=lbl_with_exp.schema.field(col).type)
                if col == "label"
                else pa.array([False, False], type=pa.bool_())
                if col == "export_public"
                else pa.array(
                    [0, 0] if pa.types.is_integer(lbl_with_exp.schema.field(col).type) else ["0", "0"],
                    type=lbl_with_exp.schema.field(col).type,
                )
                if col == "tenure"
                else pa.array(["publishable", "publishable"], type=lbl_with_exp.schema.field(col).type)
                if col == "audience"
                else pa.nulls(2, type=lbl_with_exp.schema.field(col).type)
            )
            for col in lbl_with_exp.column_names
        }
    )
    pq.write_table(pa.concat_tables([lbl_with_exp, extra_lbl]), lbl_path)

    id_path = data_dir / "tables" / "linked" / "entity-identifiers.parquet"
    id_tbl = pq.read_table(id_path)
    id_rows = id_tbl.to_pylist()
    id_rows[0]["valid_from"] = date(1753, 1, 1)
    id_rows[0]["valid_through"] = date(2029, 1, 3)  # legitimate scheduled future term end -> preserved!
    if len(id_rows) > 1:
        id_rows[1]["valid_from"] = date(1899, 12, 30)
    pq.write_table(pa.Table.from_pylist(id_rows, schema=id_tbl.schema), id_path)

    # Refresh synthetic catalog digests after mutating entity-labels & entity-identifiers.
    ddk_path = cat_dir / "catalog.ddk.json"
    ddk_doc = json.loads(ddk_path.read_text(encoding="utf-8"))
    for ver in ddk_doc["versions"]:
        if ver["dataset"] == "linked/entity-labels":
            ver["reference"]["value"]["sha256"] = _sha256_file(lbl_path)
        elif ver["dataset"] == "linked/entity-identifiers":
            ver["reference"]["value"]["sha256"] = _sha256_file(id_path)
    ddk_path.write_text(json.dumps(ddk_doc, indent=2), encoding="utf-8")
    lock_path = cat_dir / "catalog.lock.json"
    lock_doc = json.loads(lock_path.read_text(encoding="utf-8"))
    lock_doc["extensions"]["urn:ddk:catalog:output-set"][0]["sha256"] = _sha256_file(ddk_path)
    lock_path.write_text(json.dumps(lock_doc, indent=2), encoding="utf-8")
    summary_path = data_dir / "release-summary.json"
    summary_doc = json.loads(summary_path.read_text(encoding="utf-8"))
    summary_doc["lockSha256"] = _sha256_file(lock_path)
    summary_path.write_text(json.dumps(summary_doc, indent=2), encoding="utf-8")

    out_dir = tmp_path / "export_v2_tick4"
    v2 = pp.export_public_release(cat_dir, out_dir, published_at="2026-12-30T00:00:00Z")
    assert v2["privacyAudit"]["passed"] is True
    assert v2["privacyAudit"]["searchEntitiesAudited"] is True
    for tname in pp.SHARDED_TABLE_PARTITION_COLUMNS:
        if tname in v2["tables"]:
            assert v2["tables"][tname]["partitionKeys"] == []
            assert len(v2["tables"][tname]["parts"]) == 1

    # Verify exported entity_labels has zero matching_alias and zero export_public=False rows.
    exp_lbl = pq.read_table(out_dir / v2["tables"]["entity_labels"]["path"])
    assert "matching_alias" not in {str(v).strip().lower() for v in exp_lbl["label_kind"].to_pylist() if v is not None}
    assert "SECRET_MATCH_TOKEN" not in exp_lbl["label"].to_pylist()
    assert "HIDDEN_EXPORT_FALSE" not in exp_lbl["label"].to_pylist()

    # Verify exported entity_identifiers scrubbed 1753-01-01 & 1899-12-30 while preserving 2029-01-03.
    exp_ids = pq.read_table(out_dir / v2["tables"]["entity_identifiers"]["path"])
    assert date(1753, 1, 1) not in exp_ids["valid_from"].to_pylist()
    assert date(1899, 12, 30) not in exp_ids["valid_from"].to_pylist()
    assert date(2029, 1, 3) in exp_ids["valid_through"].to_pylist()

    # Planted negative control: injecting matching_alias into exported entity_labels fails audit fail-closed!
    bad_lbl_dir = tmp_path / "bad_lbl_export"
    shutil.copytree(out_dir, bad_lbl_dir)
    bad_lbl_path = bad_lbl_dir / v2["tables"]["entity_labels"]["path"]
    good_l = pq.read_table(bad_lbl_path)
    planted_l = pa.concat_tables(
        [
            good_l,
            good_l.slice(0, 1).set_column(
                good_l.schema.get_field_index("label_kind"),
                "label_kind",
                pa.array(["matching_alias"], type=pa.string()),
            ),
        ]
    )
    pq.write_table(planted_l, bad_lbl_path)
    with pytest.raises(pp.PrivacyAuditError, match="matching_alias"):
        pp.audit_export_dir(bad_lbl_dir / v2["prefix"])

    # Planted negative control: injecting 1753-01-01 into exported entity_identifiers fails audit fail-closed!
    bad_date_dir = tmp_path / "bad_date_export"
    shutil.copytree(out_dir, bad_date_dir)
    bad_id_path = bad_date_dir / v2["tables"]["entity_identifiers"]["path"]
    good_id = pq.read_table(bad_id_path)
    planted_id = good_id.set_column(
        good_id.schema.get_field_index("valid_from"),
        "valid_from",
        pa.array([date(1753, 1, 1)] + good_id["valid_from"].to_pylist()[1:], type=pa.date32()),
    )
    pq.write_table(planted_id, bad_id_path)
    with pytest.raises(pp.PrivacyAuditError, match="sentinel date"):
        pp.audit_export_dir(bad_date_dir / v2["prefix"])

    # Planted negative control: relationship_episodes.observed_at > as_of (2099-12-31) scrubbed & rejected by audit!
    ep_tbl = pa.table(
        {
            "relationship_key": ["k1", "k2"],
            "as_of": pa.array([date(2026, 12, 30), date(2026, 12, 30)], type=pa.date32()),
            "observed_at": pa.array([date(2099, 12, 31), date(2026, 12, 1)], type=pa.date32()),
        }
    )
    scrubbed_ep = pp._scrub_public_temporal_sentinels(ep_tbl, table_name="relationship_episodes", release_as_of=date(2026, 12, 30))
    assert scrubbed_ep["observed_at"].to_pylist() == [None, date(2026, 12, 1)]
    assert pp._temporal_sentinel_violations(ep_tbl, table_name="relationship_episodes", label="ep", release_as_of=date(2026, 12, 30))

    # Planted negative control: leaked non-publishable row in v2 search_entities fails audit fail-closed!
    bad_se_dir = tmp_path / "bad_se_export"
    shutil.copytree(out_dir, bad_se_dir)
    se_part = bad_se_dir / v2["searchEntities"]["parts"][0]["path"]
    se_tbl = pq.read_table(se_part)
    se_bad = pa.concat_tables(
        [
            se_tbl,
            se_tbl.slice(0, 1).set_column(
                se_tbl.schema.get_field_index("entity_id"),
                se_tbl.schema.field("entity_id"),
                pa.array(["org:deadbeefdeadbeef"], type=pa.string()),
            ),
        ]
    )
    pq.write_table(se_bad, se_part)
    with pytest.raises(pp.PrivacyAuditError):
        pp.audit_export_dir(bad_se_dir / v2["prefix"])

    # Planted negative control: searchEntities present with searchEntitiesAudited=False fails closed in export_public_release and ddk_sidecar!
    from spicyentities import ddk_sidecar as ds

    bad_man = json.loads((out_dir / "publication.v2.json").read_text(encoding="utf-8"))
    bad_man["privacyAudit"]["searchEntitiesAudited"] = False
    bad_man_path = tmp_path / "bad_pub_v2.json"
    bad_man_path.write_text(json.dumps(bad_man), encoding="utf-8")
    with pytest.raises(ds.SidecarError, match="searchEntitiesAudited"):
        ds.load_publication_manifest(publication_manifest=bad_man_path)

    orig_audit = pp.audit_export_dir

    def _lie_unaudited(rel_dir: Path, **kwargs: Any) -> dict[str, Any]:
        rep = orig_audit(rel_dir, **kwargs)
        return {**rep, "searchEntitiesAudited": False}

    monkeypatch.setattr(pp, "audit_export_dir", _lie_unaudited)
    with pytest.raises(pp.PrivacyAuditError, match="searchEntitiesAudited"):
        pp.export_public_release(cat_dir, tmp_path / "lie_unaudited", published_at="2026-12-30T00:00:00Z")
    monkeypatch.undo()

    # Bug 6: production-scale shard cap with tiny domain partitions coalesces into sorted shard_bucket parts (0 tiny dom files!).
    n_big = 200
    big_rel = pa.table(
        {
            "relationship_type": pa.array([f"rare_{i % 20:02d}" for i in range(n_big)], type=pa.string()),
            "subject_entity_id": pa.array([f"person:{i:016x}" for i in range(n_big)], type=pa.string()),
            "object_entity_id": pa.array([f"org:{i:016x}" for i in range(n_big)], type=pa.string()),
            "relationship_key": pa.array([f"k:{i:08d}" for i in range(n_big)], type=pa.string()),
            "audience": pa.array(["publishable"] * n_big, type=pa.string()),
        }
    )
    shard_res = pp._write_sharded_public_table(
        big_rel,
        table_name="projected_relationships",
        domain_col="relationship_type",
        sort_keys=("relationship_type", "relationship_key"),
        release_dir=tmp_path / "coalesced_shards",
        rel_prefix="releases/coalesced",
        clean_base="https://data.spicygov.ai/spicyentities",
        max_shard_bytes=pp.DEFAULT_V2_SHARD_MAX_BYTES,
        written_hashes={},
    )
    assert shard_res["partitionKeys"] == ["shard_bucket"]
    assert len(shard_res["parts"]) == 1
    assert shard_res["rows"] == n_big
    assert shard_res["parts"][0]["partitionValues"] == {"shard_bucket": "00"}


def test_r2_tick4_review_regressions_p0_3_and_p1_1_3_4(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PR #24 review regressions:
    - P0-3: entity_identifiers future observed_at scrubbed using peeked as_of; timestamp[UTC] & ISO-string 1753-01-01 caught;
    - P1-1: mixed-size table (one >= 1 MiB domain + one tiny tail) preserves [domain_col, 'shard_bucket'];
    - P1-3: build_search_entities_table & search_export reject ' matching_alias ', export_public=False, and export_public='';
    - P1-4: verify_export_dir rejects tampered privacyAudit & dual v1+v2 fails closed on searchEntitiesAudited=False.
    """
    from spicyentities.search_export import write_search_entities_duckdb

    # P0-3: timestamp[us, tz=UTC] and ISO string 1753-01-01 + future observed_at scrubbed cleanly!
    id_mixed = pa.table(
        {
            "valid_from": pa.array(
                [datetime(1753, 1, 1, tzinfo=UTC), datetime(2020, 5, 1, tzinfo=UTC)],
                type=pa.timestamp("us", tz="UTC"),
            ),
            "valid_through": pa.array(["1753-01-01", "2029-01-03"], type=pa.string()),
            "observed_at": pa.array([date(2028, 5, 1), date(2026, 12, 1)], type=pa.date32()),
        }
    )
    scrubbed = pp._scrub_public_temporal_sentinels(
        id_mixed, table_name="entity_identifiers", release_as_of=date(2026, 12, 6)
    )
    assert scrubbed["valid_from"].to_pylist()[0] is None
    assert scrubbed["valid_from"].to_pylist()[1] == datetime(2020, 5, 1, tzinfo=UTC)
    assert scrubbed["valid_through"].to_pylist() == [None, "2029-01-03"]
    assert scrubbed["observed_at"].to_pylist() == [None, date(2026, 12, 1)]
    assert len(pp._temporal_sentinel_violations(id_mixed, table_name="entity_identifiers", label="ids", release_as_of=date(2026, 12, 6))) == 3

    # P0-3 end-to-end: export_public_release peeks person_crosswalk.as_of (2026-12-06) before scrubbing entity_identifiers.observed_at!
    cat_dir, data_dir = _build_synthetic_catalog(tmp_path / "compiled_p03")
    id_path = data_dir / "tables" / "linked" / "entity-identifiers.parquet"
    id_orig = pq.read_table(id_path)
    id_with_obs = id_orig.append_column(
        "observed_at", pa.array([date(2028, 5, 1)] + [date(2026, 12, 1)] * (id_orig.num_rows - 1), type=pa.date32())
    )
    pq.write_table(id_with_obs, id_path)
    ddk_path = cat_dir / "catalog.ddk.json"
    ddk_doc = json.loads(ddk_path.read_text(encoding="utf-8"))
    for ver in ddk_doc["versions"]:
        if ver["dataset"] == "linked/entity-identifiers":
            ver["reference"]["value"]["sha256"] = _sha256_file(id_path)
    ddk_path.write_text(json.dumps(ddk_doc, indent=2), encoding="utf-8")
    lock_path = cat_dir / "catalog.lock.json"
    lock_doc = json.loads(lock_path.read_text(encoding="utf-8"))
    lock_doc["extensions"]["urn:ddk:catalog:output-set"][0]["sha256"] = _sha256_file(ddk_path)
    lock_path.write_text(json.dumps(lock_doc, indent=2), encoding="utf-8")
    summary_path = data_dir / "release-summary.json"
    summary_doc = json.loads(summary_path.read_text(encoding="utf-8"))
    summary_doc["lockSha256"] = _sha256_file(lock_path)
    summary_path.write_text(json.dumps(summary_doc, indent=2), encoding="utf-8")
    out_p03 = tmp_path / "out_p03"
    v2_p03 = pp.export_public_release(cat_dir, out_p03, published_at="2026-12-30T00:00:00Z")
    out_ids_p03 = pq.read_table(out_p03 / v2_p03["tables"]["entity_identifiers"]["path"])
    assert date(2028, 5, 1) not in out_ids_p03["observed_at"].to_pylist()
    assert pp.verify_export_dir(out_p03)["audit"]["passed"] is True

    # P1-1: mixed-size table (one >= 1 MiB incompressible partition + one tiny 5-row tail) keeps [domain_col, 'shard_bucket']!
    n_big = 20_000
    payloads = [
        hashlib.sha256(f"a-{i}".encode()).hexdigest()
        + hashlib.sha256(f"b-{i}".encode()).hexdigest()
        + hashlib.sha256(f"c-{i}".encode()).hexdigest()
        for i in range(n_big)
    ] + ["tiny"] * 5
    doms = ["big_pred"] * n_big + ["rare_tail"] * 5
    mixed = pa.table(
        {
            "relationship_type": pa.array(doms, type=pa.string()),
            "relationship_key": pa.array([f"k:{i:08d}" for i in range(n_big + 5)], type=pa.string()),
            "role_detail": pa.array(payloads, type=pa.string()),
            "audience": pa.array(["publishable"] * (n_big + 5), type=pa.string()),
        }
    )
    mixed_res = pp._write_sharded_public_table(
        mixed,
        table_name="projected_relationships",
        domain_col="relationship_type",
        sort_keys=("relationship_type", "relationship_key"),
        release_dir=tmp_path / "mixed_shards",
        rel_prefix="releases/mixed",
        clean_base="https://data.spicygov.ai/spicyentities",
        max_shard_bytes=pp.DEFAULT_V2_SHARD_MAX_BYTES,
        written_hashes={},
    )
    assert mixed_res["partitionKeys"] == ["relationship_type", "shard_bucket"]
    assert {p["partitionValues"]["relationship_type"] for p in mixed_res["parts"]} == {"big_pred", "rare_tail"}

    # P1-3: ' matching_alias ', export_public='false', and export_public='' fail closed in BOTH builders!
    orgs_s = pa.table({"org_id": ["org:0000000000000001"], "canonical_name": ["Acme"], "audience": ["publishable"]})
    ppl_s = pa.table({"person_id": ["person:0000000000000001"], "canonical_name": ["Ada"], "audience": ["publishable"]})
    lbl_s = pa.table(
        {
            "entity_id": ["org:0000000000000001"] * 4,
            "label_kind": [" matching_alias ", "alias", "alias", "alias"],
            "label": ["PAD_MATCH", "EXP_FALSE", "EXP_EMPTY", "KEEP_ME"],
            "tenure": [0, 0, 0, 0],
            "export_public": ["true", "false", "", "true"],
        }
    )
    built_se, _ = pp.build_search_entities_table(orgs_s, lbl_s, ppl_s)
    lbl_rows_py = [r["label"] for r in built_se.to_pylist() if r["source_id"] == "entity_labels"]
    assert lbl_rows_py == ["KEEP_ME"]
    se_duck = write_search_entities_duckdb(orgs_s, lbl_s, ppl_s, tmp_path / "se_duck_p13")
    duck_lbls = [r["label"] for r in pq.read_table(se_duck["path"]).to_pylist() if r["source_id"] == "entity_labels"]
    assert duck_lbls == ["KEEP_ME"]

    # P1-4: verify_export_dir rejects tampered privacyAudit; dual v1+v2 rejects searchEntitiesAudited=False!
    tampered_v2_dir = tmp_path / "tampered_v2"
    shutil.copytree(out_p03, tampered_v2_dir)
    v2_doc = json.loads((tampered_v2_dir / "publication.v2.json").read_text(encoding="utf-8"))
    v2_doc["privacyAudit"] = {"passed": False, "searchEntitiesAudited": False}
    (tampered_v2_dir / "publication.v2.json").write_text(json.dumps(v2_doc), encoding="utf-8")
    with pytest.raises(pp.PrivacyAuditError, match="passed"):
        pp.verify_export_dir(tampered_v2_dir)

    v2_doc["privacyAudit"] = {"passed": True, "searchEntitiesAudited": False}
    (tampered_v2_dir / "publication.v2.json").write_text(json.dumps(v2_doc), encoding="utf-8")
    with pytest.raises(pp.PrivacyAuditError, match="searchEntitiesAudited"):
        pp.verify_export_dir(tampered_v2_dir)

    orig_audit = pp.audit_export_dir
    dual_calls = 0

    def _dual_lie_unaudited(rel_dir: Path, **kwargs: Any) -> dict[str, Any]:
        nonlocal dual_calls
        dual_calls += 1
        rep = orig_audit(rel_dir, **kwargs)
        return {**rep, "searchEntitiesAudited": False} if dual_calls == 2 else rep

    monkeypatch.setattr(pp, "audit_export_dir", _dual_lie_unaudited)
    with pytest.raises(pp.PrivacyAuditError, match="searchEntitiesAudited"):
        pp.export_public_release(
            cat_dir,
            tmp_path / "dual_lie",
            published_at="2026-12-30T00:00:00Z",
            emit_v2=True,
            emit_legacy_v1=True,
        )



