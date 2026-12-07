"""Tests for `spicyentities.publish_public`: public export, fail-closed privacy audit, and R2 publish."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import boto3
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from moto import mock_aws

from spicyentities import publish_public as pp
from spicyentities.guards import RELATIONSHIP_AUDIENCE_RULES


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
            "status": ["active", "active", "active"],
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
            "status": ["active", "active", "active", "active", "rekinded", "active"],
            "resolution_status": ["current", "current", "current", "current", "rekinded", "current"],
            "current_entity_id": [
                "org:0000000000000002",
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
            "status": ["active", "active", "active"],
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
        rel_rows.extend(
            [
                {
                    "relationship_key": "rk:2",
                    "as_of": date(2026, 12, 6),
                    "relationship_type": forbidden_publishable_predicate or "ultimate_parent",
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
                    "relationship_key": "rk:1",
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

    manifest = pp.export_public_release(cat_dir, out_dir)
    assert manifest["schemaVersion"] == "spicyentities.publication.v1"
    assert manifest["releaseId"] == "urn:spicyentities:release:seed-v30:abcdef123456"
    assert manifest["baseUrl"] == "https://data.spicygov.ai/spicyentities"
    assert manifest["prefix"].startswith("releases/seed-v30-")
    assert manifest["privacyAudit"]["passed"] is True
    assert manifest["privacyAudit"]["publishablePeople"] == 2
    assert manifest["privacyAudit"]["publishableOrganizations"] == 2
    assert manifest["privacyAudit"]["publishableRelationships"] == 2
    assert manifest["privacyAudit"]["internalRowsDropped"] > 0
    assert "52 U.S.C. 30111(a)(4)" in manifest["statutoryNotice"]
    assert "5 U.S.C. 13107" in manifest["statutoryNotice"]
    assert len(manifest["duckdbExamples"]) >= 3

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
    # Fail-closed: publication.v1.json MUST NOT be written when audit fails!
    assert not (out_dir / "publication.v1.json").exists()


# ---------------------------------------------------------------------------
# Negative privacy & statutory leak tests (EVERY case MUST raise PrivacyAuditError)
# ---------------------------------------------------------------------------


def _fresh_release_dir(tmp_path: Path) -> tuple[Path, Path]:
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    out_dir = tmp_path / "public_export"
    manifest = pp.export_public_release(cat_dir, out_dir)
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


@pytest.mark.parametrize("table_name", ["projected_relationships", "entity_relationships"])
def test_audit_rejects_relationship_referencing_internal_entity(tmp_path: Path, table_name: str) -> None:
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
    with pytest.raises(pp.PrivacyAuditError, match="outside publishable set"):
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
    assert len(pp.ALLOWED_RELATIONSHIP_TYPES) == 16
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
    manifest = pp.export_public_release(cat_dir, out_dir)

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
    assert len(dry["plannedParquetKeys"]) == len(pp.PUBLIC_TABLES)
    assert all(k.startswith(f"spicyentities/{manifest['prefix']}/") for k in dry["plannedParquetKeys"])
    assert dry["plannedManifestKey"] == "spicyentities/publication.v1.json"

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
    assert len(res1["uploaded"]) == len(pp.PUBLIC_TABLES) + 1

    # CRITICAL: EVERY Parquet file MUST be uploaded BEFORE publication.v1.json!
    assert put_order[-1] == "spicyentities/publication.v1.json"
    parquet_puts = put_order[:-1]
    assert len(parquet_puts) == len(pp.PUBLIC_TABLES)
    assert all(k.startswith("spicyentities/releases/") and k.endswith(".parquet") for k in parquet_puts)

    # Verify Cache-Control, Content-Type, and Metadata on uploaded objects
    for pq_key in parquet_puts:
        head = s3.head_object(Bucket=bucket, Key=pq_key)
        assert head["CacheControl"] == pp.CACHE_CONTROL_IMMUTABLE
        assert head["ContentType"] == "application/vnd.apache.parquet"
        assert head["Metadata"]["audience"] == "publishable"
        assert head["Metadata"]["release-id"] == manifest["releaseId"]

    m_head = s3.head_object(Bucket=bucket, Key="spicyentities/publication.v1.json")
    assert m_head["CacheControl"] == pp.CACHE_CONTROL_MANIFEST
    assert m_head["ContentType"] == "application/json"
    uploaded_manifest = json.loads(
        s3.get_object(Bucket=bucket, Key="spicyentities/publication.v1.json")["Body"].read()
    )
    assert uploaded_manifest == manifest

    # Second idempotent publish MUST skip all immutable Parquet files and only refresh manifest
    put_order.clear()
    res2 = pp.publish_export_to_r2(out_dir, client=s3, bucket=bucket, prefix="spicyentities")
    assert len(res2["skipped"]) == len(pp.PUBLIC_TABLES)
    assert res2["uploaded"] == ["spicyentities/publication.v1.json"]
    assert put_order == ["spicyentities/publication.v1.json"]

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


def test_cli_export_audit_verify_and_publish_dry_run(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    cat_dir, _ = _build_synthetic_catalog(tmp_path / "compiled")
    out_dir = tmp_path / "cli_out"

    assert pp.main(["export", "--catalog-dir", str(cat_dir), "--output-dir", str(out_dir)]) == 0
    exported = json.loads(capsys.readouterr().out)
    assert exported["schemaVersion"] == "spicyentities.publication.v1"

    assert pp.main(["audit", "--export-dir", str(out_dir / exported["prefix"])]) == 0
    audited = json.loads(capsys.readouterr().out)
    assert audited["passed"] is True

    assert pp.main(["verify", "--export-dir", str(out_dir)]) == 0
    verified = json.loads(capsys.readouterr().out)
    assert verified["verified"] is True

    assert pp.main(["publish", "--catalog-dir", str(cat_dir), "--dry-run"]) == 0
    dry = json.loads(capsys.readouterr().out)
    assert dry["dryRun"] is True
    assert dry["prefix"] == "spicyentities"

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
