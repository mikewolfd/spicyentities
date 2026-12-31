"""Tests for `spicyentities.ddk_sidecar`: zero-copy DDK remote catalog sidecar, Iceberg v2, and R2 safety guards."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import replace as dc_replace
from datetime import UTC, date, datetime
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
from typing import Any

import boto3
import ddk.publication as dp
import duckdb
from moto import mock_aws
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ddk.catalog_access import CatalogError
from spicyentities import ddk_sidecar as ds
from spicyentities import publish_public as pp


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_src_table(path: Path, table: pa.Table) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return _sha256_file(path)


def _build_realistic_12_table_export(
    root: Path,
    *,
    public_base_url: str = "https://data.spicygov.ai",
    release_id: str = "urn:spicyentities:release:seed-v30:abcdef123456",
    r2_bucket: str | None = None,
    emit_v2: bool = False,
    emit_legacy_v1: bool = True,
    shard_max_bytes: int | None = None,
) -> tuple[Path, dict[str, Any]]:
    """Create a realistic compiled catalog with exact ODCS types and export its 12 publishable tables."""
    cat_dir = root / "compiled-catalog"
    data_dir = root / "compiled-data"
    cat_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    people = pa.table(
        {
            "person_id": pa.array(["person:0000000000000001", "person:9999999999999999"], type=pa.string()),
            "canonical_name": pa.array(["Schumer, Charles E.", "Private Citizen"], type=pa.string()),
            "normalized_name": pa.array(["charles e schumer", "private citizen"], type=pa.string()),
            "birth_year": pa.array([1950, 1980], type=pa.int64()),
            "primary_role": pa.array(["legislator", "witness"], type=pa.string()),
            "status": pa.array(["active", "active"], type=pa.string()),
            "audience": pa.array(["publishable", "internal_evidence_only"], type=pa.string()),
        }
    )
    organizations = pa.table(
        {
            "org_id": pa.array(["org:0000000000000001", "org:0000000000000002", "org:9999999999999999"], type=pa.string()),
            "canonical_name": pa.array(["Environmental Protection Agency", "Acme Corp", "Private Trust"], type=pa.string()),
            "org_kind": pa.array(["federal_agency", "sec_registrant", "corporation"], type=pa.string()),
            "parent_org_id": pa.array([None, None, None], type=pa.string()),
            "state": pa.array(["DC", "DE", "NV"], type=pa.string()),
            "country": pa.array(["US", "US", "US"], type=pa.string()),
            "status": pa.array(["active", "merged", "active"], type=pa.string()),
            "audience": pa.array(["publishable", "publishable", "internal_evidence_only"], type=pa.string()),
        }
    )
    # Use large_string on successor columns to match real seed-v30 DataFusion output!
    entity_resolution = pa.table(
        {
            "entity_id": pa.array(["person:0000000000000001", "org:0000000000000001", "org:0000000000000002"], type=pa.string()),
            "entity_kind": pa.array(["person", "organization", "organization"], type=pa.string()),
            "status": pa.array(["active", "active", "merged"], type=pa.string()),
            "resolution_status": pa.array(["current", "current", "redirected"], type=pa.string()),
            "current_entity_id": pa.array(["person:0000000000000001", "org:0000000000000001", "org:0000000000000001"], type=pa.string()),
            "successor_entity_ids": pa.array([None, None, None], type=pa.large_string()),
            "current_successor_entity_ids": pa.array([None, None, None], type=pa.large_string()),
            "audience": pa.array(["publishable", "publishable", "publishable"], type=pa.string()),
            "as_of": pa.array([date(2026, 12, 7)] * 3, type=pa.date32()),
        }
    )
    person_crosswalk = pa.table(
        {
            "person_id": pa.array(["person:0000000000000001"], type=pa.string()),
            "as_of": pa.array([date(2026, 12, 7)], type=pa.date32()),
            "canonical_name": pa.array(["Schumer, Charles E."], type=pa.string()),
            "primary_role": pa.array(["legislator"], type=pa.string()),
            "birth_year": pa.array([1950], type=pa.int64()),
            "status": pa.array(["active"], type=pa.string()),
            "audience": pa.array(["publishable"], type=pa.string()),
            "bioguide_id": pa.array(["S000148"], type=pa.string()),
            "fjc_nid": pa.array([None], type=pa.string()),
            "courtlistener_person_id": pa.array([None], type=pa.string()),
            "scdb_justice_id": pa.array([None], type=pa.string()),
            "fec_candidate_id": pa.array(["S8NY00082"], type=pa.string()),
            "npi": pa.array([None], type=pa.string()),
            "identifier_count": pa.array([3], type=pa.int64()),
            "affiliation_count": pa.array([1], type=pa.int64()),
        }
    )
    organization_crosswalk = pa.table(
        {
            "org_id": pa.array(["org:0000000000000001", "org:0000000000000002"], type=pa.string()),
            "as_of": pa.array([date(2026, 12, 7)] * 2, type=pa.date32()),
            "canonical_name": pa.array(["Environmental Protection Agency", "Acme Corp"], type=pa.string()),
            "org_kind": pa.array(["federal_agency", "sec_registrant"], type=pa.string()),
            "parent_org_id": pa.array([None, None], type=pa.string()),
            "status": pa.array(["active", "merged"], type=pa.string()),
            "audience": pa.array(["publishable", "publishable"], type=pa.string()),
            "agency_id": pa.array(["environmental-protection-agency", None], type=pa.string()),
            "agency_code": pa.array(["EPA", None], type=pa.string()),
            "uei": pa.array([None, "V7K5K6LMN1P2"], type=pa.string()),
            "ein": pa.array([None, "410417775"], type=pa.string()),
            "sec_cik": pa.array([None, "0000066740"], type=pa.string()),
            "fec_committee_id": pa.array([None, None], type=pa.string()),
            "lda_registrant_id": pa.array([None, None], type=pa.string()),
            "lda_client_id": pa.array([None, None], type=pa.string()),
            "state": pa.array(["DC", "DE"], type=pa.string()),
            "country": pa.array(["US", "US"], type=pa.string()),
            "identifier_count": pa.array([1, 2], type=pa.int64()),
            "affiliated_person_count": pa.array([0, 0], type=pa.int64()),
        }
    )
    entity_identifiers = pa.table(
        {
            "entity_kind": pa.array(["person", "person", "person", "organization", "organization", "organization"], type=pa.string()),
            "source_system": pa.array(["bioguide", "ct_witness_appearance", "lda_lobbyist", "regulations_gov_agency", "sam", "sec"], type=pa.string()),
            "source_identifier": pa.array(["S000148", "df92b930964b5e43", "123456", "EPA", "V7K5K6LMN1P2", "0000066740"], type=pa.string()),
            "person_id": pa.array(["person:0000000000000001", "person:0000000000000001", "person:0000000000000001", None, None, None], type=pa.string()),
            "org_id": pa.array([None, None, None, "org:0000000000000001", "org:0000000000000002", "org:0000000000000002"], type=pa.string()),
            "is_primary": pa.array([True, False, False, True, True, False], type=pa.bool_()),
            "valid_from": pa.array([date(1999, 1, 3), None, None, None, None, None], type=pa.date32()),
            "valid_through": pa.array([None, None, None, None, None, None], type=pa.date32()),
        }
    )
    entity_labels = pa.table(
        {
            "entity_id": pa.array(["person:0000000000000001", "org:0000000000000001"], type=pa.string()),
            "label_kind": pa.array(["canonical", "canonical"], type=pa.string()),
            "label": pa.array(["Schumer, Charles E.", "Environmental Protection Agency"], type=pa.string()),
            "tenure": pa.array([0, 0], type=pa.int64()),
            "entity_kind": pa.array(["person", "organization"], type=pa.string()),
            "valid_from": pa.array([None, None], type=pa.date32()),
            "valid_through": pa.array([None, None], type=pa.date32()),
        }
    )
    entity_lifecycle_events = pa.table(
        {
            "event_id": pa.array(["org:0000000000000001/renamed/1970-12-02"], type=pa.string()),
            "entity_id": pa.array(["org:0000000000000001"], type=pa.string()),
            "entity_kind": pa.array(["organization"], type=pa.string()),
            "event_kind": pa.array(["renamed"], type=pa.string()),
            "effective_on": pa.array([date(1970, 12, 2)], type=pa.date32()),
            "related_entity_id": pa.array([None], type=pa.string()),
            "evidence": pa.array(["seed:test#epa"], type=pa.string()),
        }
    )
    entity_redirects = pa.table(
        {
            "superseded_id": pa.array(["org:0000000000000002"], type=pa.string()),
            "entity_kind": pa.array(["organization"], type=pa.string()),
            "current_id": pa.array(["org:0000000000000001"], type=pa.string()),
            "reason": pa.array(["merged"], type=pa.string()),
            "since": pa.array([date(2026, 1, 1)], type=pa.date32()),
        }
    )
    entity_judgements = pa.table(
        {
            "judgement_id": pa.array(["jdg-0000000000000001", "jdg-0000000000000002"], type=pa.string()),
            "entity_kind": pa.array(["organization", "person"], type=pa.string()),
            "left_source_system": pa.array(["sam", "bioguide"], type=pa.string()),
            "left_source_identifier": pa.array(["V7K5K6LMN1P2", "S000148"], type=pa.string()),
            "right_source_system": pa.array(["sec", "lda_lobbyist"], type=pa.string()),
            "right_source_identifier": pa.array(["0000066740", "123456"], type=pa.string()),
            "judgement": pa.array(["positive", "negative"], type=pa.string()),
            "evidence_grade": pa.array(["E1", "E5"], type=pa.string()),
            "method_version": pa.array(["sam-sec@1.0", "review@1.0"], type=pa.string()),
            "actor": pa.array(["owner:test", "owner:test"], type=pa.string()),
            "created_at": pa.array([datetime(2026, 12, 1, 0, 0, tzinfo=UTC)] * 2, type=pa.timestamp("us", tz="UTC")),
            "retracted_at": pa.array([None, None], type=pa.timestamp("us", tz="UTC")),
            "rationale": pa.array(["Exact SEC-SAM match", "Distinct individuals"], type=pa.string()),
            "audience": pa.array(["publishable", "internal_evidence_only"], type=pa.string()),
        }
    )
    projected_relationships = pa.table(
        {
            "relationship_key": pa.array(["bioguide:S000148|committee_member|regulations_gov_agency:EPA"], type=pa.string()),
            "as_of": pa.array([date(2026, 12, 7)], type=pa.date32()),
            "relationship_type": pa.array(["committee_member"], type=pa.string()),
            "subject_kind": pa.array(["person"], type=pa.string()),
            "subject_system": pa.array(["bioguide"], type=pa.string()),
            "subject_identifier": pa.array(["S000148"], type=pa.string()),
            "subject_entity_id": pa.array(["person:0000000000000001"], type=pa.string()),
            "object_kind": pa.array(["organization"], type=pa.string()),
            "object_system": pa.array(["regulations_gov_agency"], type=pa.string()),
            "object_identifier": pa.array(["EPA"], type=pa.string()),
            "object_entity_id": pa.array(["org:0000000000000001"], type=pa.string()),
            "role_detail": pa.array(["Member"], type=pa.string()),
            "valid_from": pa.array([date(2025, 1, 3)], type=pa.date32()),
            "valid_through": pa.array([None], type=pa.date32()),
            "is_current": pa.array([True], type=pa.bool_()),
            "assumed_open": pa.array([False], type=pa.bool_()),
            "asserted_by": pa.array(["congress:committee-assignments"], type=pa.string()),
            "episode_count": pa.array([1], type=pa.int64()),
            "conflict": pa.array([False], type=pa.bool_()),
            "audience": pa.array(["publishable"], type=pa.string()),
        }
    )
    witness_appearance_decisions = pa.table(
        {
            "decision_event_id": pa.array(["evt-0001"], type=pa.string()),
            "as_of": pa.array([date(2026, 12, 7)], type=pa.date32()),
            "decision": pa.array(["accepted"], type=pa.string()),
            "rule": pa.array(["owner-witness-publication@2026-12-06"], type=pa.string()),
            "witness_key": pa.array(["df92b930964b5e43"], type=pa.string()),
            "witness_key_status": pa.array(["live"], type=pa.string()),
            "witness_key_current": pa.array(["df92b930964b5e43"], type=pa.string()),
            "lda_lobbyist_id": pa.array(["123456"], type=pa.string()),
            "occasion": pa.array(["119-senate-test"], type=pa.string()),
            "appearance_source": pa.array(["senate"], type=pa.string()),
            "meeting_event_id": pa.array([1001], type=pa.int64()),
            "chamber": pa.array(["senate"], type=pa.string()),
            "house_event_id": pa.array([None], type=pa.int64()),
            "ct_person_key_display": pa.array(["aaaaaaaaaaaaaaaa"], type=pa.string()),
            "queue_id": pa.array(["rq-0000000000000001"], type=pa.string()),
            "disposition": pa.array(["closed"], type=pa.string()),
            "ruling": pa.array(["ratified"], type=pa.string()),
            "audience": pa.array(["publishable"], type=pa.string()),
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
    }

    versions = []
    for spec in pp.PUBLIC_TABLES:
        dest = data_dir / "tables" / spec.layer / spec.source_filename
        digest = _write_src_table(dest, table_map[spec.name])
        versions.append({"dataset": spec.dataset_key, "reference": {"value": {"sha256": digest}}})

    ddk_doc = {"releases": [{"id": release_id}], "versions": versions}
    ddk_path = cat_dir / "catalog.ddk.json"
    ddk_path.write_text(json.dumps(ddk_doc), encoding="utf-8")
    lock_doc = {
        "releaseId": release_id,
        "extensions": {
            "urn:ddk:catalog:output-set": [
                {"path": "catalog.ddk.json", "sha256": _sha256_file(ddk_path), "role": "catalog"}
            ]
        },
    }
    (cat_dir / "catalog.lock.json").write_text(json.dumps(lock_doc), encoding="utf-8")

    export_dir = root / "public-export"
    manifest = pp.export_public_release(
        cat_dir,
        export_dir,
        data_dir=data_dir,
        base_url=f"{public_base_url.rstrip('/')}/spicyentities",
        published_at="2026-12-07T07:22:14Z",
        r2_bucket=r2_bucket,
        emit_v2=emit_v2,
        emit_legacy_v1=emit_legacy_v1,
        shard_max_bytes=shard_max_bytes,
    )
    return export_dir, manifest


def _start_s3_http_server(s3_client: Any, bucket: str) -> tuple[ThreadingHTTPServer, str]:
    """Serve a moto S3 bucket over local loopback HTTP supporting GET, HEAD, and byte Range (206)."""

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _key(self) -> str:
            return self.path.lstrip("/")

        def do_HEAD(self) -> None:  # noqa: N802
            key = self._key()
            try:
                head = s3_client.head_object(Bucket=bucket, Key=key)
            except Exception:
                self.send_response(404)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Length", str(head["ContentLength"]))
            if head.get("ETag"):
                self.send_header("ETag", str(head["ETag"]))
            if head.get("ContentType"):
                self.send_header("Content-Type", str(head["ContentType"]))
            if head.get("CacheControl"):
                self.send_header("Cache-Control", str(head["CacheControl"]))
            self.end_headers()

        def do_GET(self) -> None:  # noqa: N802
            key = self._key()
            range_hdr = self.headers.get("Range")
            try:
                resp = s3_client.get_object(Bucket=bucket, Key=key)
                data = resp["Body"].read()
            except Exception:
                self.send_response(404)
                self.end_headers()
                return
            total = len(data)
            if range_hdr and range_hdr.startswith("bytes="):
                spec = range_hdr.removeprefix("bytes=")
                start_s, end_s = spec.split("-", 1)
                start = int(start_s)
                end = int(end_s) if end_s else total - 1
                chunk = data[start : end + 1]
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end}/{total}")
                self.send_header("Content-Length", str(len(chunk)))
                if resp.get("ETag"):
                    self.send_header("ETag", str(resp["ETag"]))
                self.end_headers()
                self.wfile.write(chunk)
                return
            self.send_response(200)
            self.send_header("Content-Length", str(total))
            if resp.get("ETag"):
                self.send_header("ETag", str(resp["ETag"]))
            if resp.get("ContentType"):
                self.send_header("Content-Type", str(resp["ContentType"]))
            self.end_headers()
            self.wfile.write(data)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address
    return server, f"http://{host}:{port}"


# ---------------------------------------------------------------------------
# 1. Wire parity: ddk-remote-pointer-v1 + Iceberg v2 + ODCS v3.2.0 + discovery
# ---------------------------------------------------------------------------


def test_build_sidecar_wire_parity_odcs_iceberg_and_discovery(tmp_path: Path) -> None:
    export_dir, manifest = _build_realistic_12_table_export(tmp_path)
    pub = ds.validate_publication_manifest(manifest, public_dir=export_dir)
    out_dir = tmp_path / "sidecar-bundle"

    sidecar = ds.build_sidecar_bundle(
        pub,
        output_dir=out_dir / "catalog",
        bundle_dir=out_dir,
        bucket="spicy-regs",
    )

    # 1. Verify current.json matches ddk-remote-pointer-v1 wire format
    pointer = json.loads((out_dir / "current.json").read_bytes())
    assert pointer["schema_version"] == "ddk-remote-pointer-v1"
    assert pointer["dataset"] == "spicyentities"
    assert pointer["release_id"] == sidecar.bundle.release_id
    rm_pin = pointer["release_manifest"]
    assert rm_pin["remote_key"].startswith("ddk-catalogs/spicyentities/releases/")
    manifest_bytes = (out_dir / "release.manifest.json").read_bytes()
    assert hashlib.sha256(manifest_bytes).hexdigest() == rm_pin["sha256"]
    assert len(pointer["iceberg_snapshots"]) == 12

    # 2. Verify catalog.ddk.json contents: 12 hosted public tables + 13 metadata-only L1 upstream registries = 25 datasets
    cat = json.loads((out_dir / "catalog" / "catalog.ddk.json").read_bytes())
    assert cat["audience"] == "public"
    assert cat["id"] == ds.DEFAULT_CATALOG_ID
    assert len(cat["datasets"]) == 25
    dataset_aliases = {d["alias"] for d in cat["datasets"]}
    hosted_aliases = {ds.PUBLIC_TABLE_META[t].alias for t in pp.ALLOWED_PUBLIC_TABLE_NAMES}
    upstream_l1_aliases = {m.alias for m in ds.PUBLIC_L1_SOURCE_META.values()}
    assert dataset_aliases == hosted_aliases | upstream_l1_aliases
    # Strictly only the 12 hosted tables carry Parquet versions/representations
    assert {v["dataset"] for v in cat["versions"]} == hosted_aliases
    assert len(cat["representations"]) == 12
    assert {p["name"] for p in cat["products"]} == {"SpicyEntities", "Upstream Federal Registries"}

    # Only the tables that join others are marked as linking tables
    assert ds.LINKING_TABLES <= ds.PUBLIC_TABLE_META.keys()
    assert {d["alias"] for d in cat["datasets"] if "kind:linking" in d["contract"]["tags"]} == {
        ds.PUBLIC_TABLE_META[t].alias for t in ds.LINKING_TABLES & pp.ALLOWED_PUBLIC_TABLE_NAMES
    }

    # Verify plain-English ODCS v3.2.0 purpose/usage/limitations and statutory boundaries
    for d in cat["datasets"]:
        desc = d["contract"]["description"]
        assert desc["purpose"]
        assert desc["usage"]
        assert "52 U.S.C. 30111(a)(4)" in desc["limitations"]
        assert "5 U.S.C. 13107" in desc["limitations"]
        assert "publishable" in desc["limitations"].lower()

    # Verify lookup keys cover all required entity & registry keys and do not misclassify PKs as partial
    lks = cat["extensions"][ds.LOOKUP_KEYS_EXT]
    lk_fields = {tuple(e["fields"]) for e in lks}
    for required_field in (("entity_id",), ("bioguide_id",), ("uei",), ("sec_cik",), ("fec_committee_id",), ("agency_code",), ("witness_key",)):
        assert required_field in lk_fields
    assert not any(
        e["dataset"] == "entity-resolution" and e["fields"] == ["entity_id"] and e["cardinality"] == "partial"
        for e in lks
    )

    # Verify urn:ddk:search:source-map covers all 5 sources with plural derivedFieldSources & title/summary/body snippets
    smap = cat["extensions"][ds.SEARCH_SOURCE_MAP_EXT]
    assert set(smap) == {
        "organizations",
        "people",
        "entity_labels",
        "entity_identifiers",
        "entity_redirects",
    }
    assert smap["organizations"] == {
        "dataset": "organizations",
        "keyFields": ["org_id"],
        "keyEncoding": "raw",
        "directTextFields": ["canonical_name"],
        "snippetSourceFields": {
            "title": ["canonical_name"],
            "summary": ["canonical_name", "org_kind", "state", "country", "status"],
            "body": ["canonical_name", "org_kind", "state", "country", "status", "org_id"],
        },
        "derivedFieldSources": {
            "entity_kinds": ["org_id"],
            "org_kinds": ["org_kind"],
            "states": ["state"],
            "identifier_schemes": ["org_id"],
            "identifiers": ["org_id"],
        },
    }
    assert smap["people"] == {
        "dataset": "people",
        "keyFields": ["person_id"],
        "keyEncoding": "raw",
        "directTextFields": ["canonical_name"],
        "snippetSourceFields": {
            "title": ["canonical_name"],
            "summary": ["canonical_name", "primary_role", "status"],
            "body": ["canonical_name", "primary_role", "status", "person_id"],
        },
        "derivedFieldSources": {
            "entity_kinds": ["person_id"],
            "org_kinds": ["primary_role"],
            "identifier_schemes": ["person_id"],
            "identifiers": ["person_id"],
        },
    }
    assert smap["entity_labels"] == {
        "dataset": "entity-labels",
        "keyFields": ["entity_id", "label_kind", "label", "tenure"],
        "keyEncoding": "at",
        "directTextFields": ["label"],
        "snippetSourceFields": {
            "title": ["label", "label_kind"],
            "summary": ["label_kind", "entity_kind", "entity_id"],
            "body": ["label", "label_kind", "entity_kind", "entity_id"],
        },
        "derivedFieldSources": {
            "entity_kinds": ["entity_kind"],
            "org_kinds": ["label_kind"],
            "identifiers": ["entity_id"],
        },
    }
    assert smap["entity_identifiers"] == {
        "dataset": "entity-identifiers",
        "keyFields": ["entity_kind", "source_system", "source_identifier"],
        "keyEncoding": "at",
        "directTextFields": ["source_identifier"],
        "snippetSourceFields": {
            "title": ["source_system", "source_identifier"],
            "summary": ["source_system", "source_identifier", "entity_kind", "person_id", "org_id"],
            "body": ["source_system", "source_identifier", "entity_kind", "person_id", "org_id"],
        },
        "derivedFieldSources": {
            "entity_kinds": ["entity_kind"],
            "identifier_schemes": ["source_system"],
            "identifiers": ["source_system", "source_identifier", "person_id", "org_id"],
        },
    }
    assert smap["entity_redirects"] == {
        "dataset": "entity-redirects",
        "keyFields": ["superseded_id"],
        "keyEncoding": "raw",
        "directTextFields": ["superseded_id"],
        "snippetSourceFields": {
            "title": ["superseded_id", "current_id"],
            "summary": ["superseded_id", "current_id", "entity_kind", "reason"],
            "body": ["superseded_id", "current_id", "entity_kind", "reason"],
        },
        "derivedFieldSources": {
            "entity_kinds": ["entity_kind"],
            "identifiers": ["superseded_id", "current_id"],
        },
    }

    # Verify origin corrections on public catalog datasets
    ds_by_alias = {d["alias"]: d for d in cat["datasets"]}
    assert ds_by_alias["entity-judgements"]["origin"] == "rule"
    assert ds_by_alias["bioguide-members-ref"]["origin"] == "third_party"
    assert ds_by_alias["federal-agencies"]["origin"] == "rule"

    # Verify complete bidirectional relationships (54 total = 31 child->parent + 23 parent->child)
    rels = cat["relationships"]
    assert len(rels) == 54
    rel_ids = {r["id"] for r in rels}
    for expected_rel in (
        "urn:spicyentities:relationship:entity-judgements-left",
        "urn:spicyentities:relationship:entity-judgements-right",
        "urn:spicyentities:relationship:entity-lifecycle-related-person",
        "urn:spicyentities:relationship:entity-lifecycle-related-org",
        "urn:spicyentities:relationship:witness-appearance-decisions-witness-key",
        "urn:spicyentities:relationship:witness-appearance-decisions-witness-key-current",
        "urn:spicyentities:relationship:witness-appearance-decisions-lda-lobbyist",
        "urn:spicyentities:relationship:federal-agencies-parent",
        "urn:spicyentities:relationship:fec-candidates-principal-committee",
        "urn:spicyentities:relationship:lda-clients-registrant",
        "urn:spicyentities:relationship:organizations-projected-relationships-subject",
        "urn:spicyentities:relationship:organizations-projected-relationships-object",
        "urn:spicyentities:relationship:organizations-entity-identifiers",
        "urn:spicyentities:relationship:organizations-entity-labels",
        "urn:spicyentities:relationship:organizations-organization-crosswalk",
        "urn:spicyentities:relationship:organizations-entity-redirects-current",
        "urn:spicyentities:relationship:people-projected-relationships-subject",
        "urn:spicyentities:relationship:people-projected-relationships-object",
        "urn:spicyentities:relationship:people-entity-identifiers",
        "urn:spicyentities:relationship:people-entity-labels",
        "urn:spicyentities:relationship:people-person-crosswalk",
        "urn:spicyentities:relationship:people-entity-redirects-current",
        "urn:spicyentities:relationship:entity-identifiers-witness-appearance-decisions-witness-key",
        "urn:spicyentities:relationship:entity-identifiers-witness-appearance-decisions-lda-lobbyist",
    ):
        assert expected_rel in rel_ids
    rel_connected = {r["source"]["dataset"] for r in rels} | {r["target"]["dataset"] for r in rels}
    assert hosted_aliases <= rel_connected

    # Verify all 11 public SQL recipes are disclosed and materialized under queries/
    recipes = cat["recipes"]
    assert {r["id"] for r in recipes} == set(ds.PUBLIC_RECIPE_IDS)
    assert len(recipes) == 11
    for rec in recipes:
        assert (out_dir / "catalog" / rec["sql"]).is_file()

    # Verify shared ontology concepts (including cross-catalog + L1 registry bindings)
    concepts = {c["concept"] for c in cat["concepts"]}
    assert len(concepts) >= 17
    assert "urn:ddk:legislative:concept:bioguide-id" in concepts
    assert "urn:ddk:entity:concept:uei" in concepts
    assert "urn:ddk:corporate:concept:sec-cik" in concepts
    assert "urn:ddk:regulatory:concept:agency-code" in concepts
    assert "urn:ddk:legislative:concept:witness-key" in concepts
    assert "urn:ddk:lobbying:concept:lda-lobbyist-id" in concepts
    assert "urn:ddk:legislative:concept:event-id" in concepts
    assert "urn:ddk:regulatory:concept:federal-register-agency" in concepts

    # Verify urn:ddk:publisher:discovery + read-presets + derivations in projectExtensions
    asm = cat["extensions"]["urn:ddk:catalog:assembly"]
    pe_exts = asm["projectExtensions"][0]["extensions"]
    assert ds.DISCOVERY_EXT in pe_exts
    assert ds.READ_PRESETS_EXT in pe_exts
    assert ds.DERIVATIONS_EXT in pe_exts
    derivs = pe_exts[ds.DERIVATIONS_EXT]
    assert len(derivs) == 39
    deriv_pairs = {(d["upstream"], d["downstream"]) for d in derivs}
    assert ("entity-redirects", "projected-relationships") in deriv_pairs
    assert ("entity-judgements", "witness-appearance-decisions") in deriv_pairs
    assert ("bioguide-members-ref", "people") in deriv_pairs
    assert ("federal-agencies", "organizations") in deriv_pairs
    # Zero orphaned datasets across the full 25-table L1->L3->L4 graph
    deriv_connected = {d["upstream"] for d in derivs} | {d["downstream"] for d in derivs}
    assert (rel_connected | deriv_connected) == dataset_aliases
    assert upstream_l1_aliases <= {d["upstream"] for d in derivs}
    disc = pe_exts[ds.DISCOVERY_EXT]
    assert disc["schemaVersion"] == 1
    assert len(disc["records"]) == 25
    assert len(disc["guides"]) == 2
    assert "workflows" not in disc

    # Verify dataset sourceSha256 and reuse terms in discovery match catalog.ddk.json definitions
    ds_sha_by_id = {d["id"]: d["definition"]["source"]["sha256"] for d in cat["datasets"]}
    rec_by_id = {r["target"]["datasetId"]: r for r in disc["records"]}
    for rec in disc["records"]:
        tgt = rec["target"]
        assert tgt["definition"]["sourceSha256"] == ds_sha_by_id[tgt["datasetId"]]
        assert rec.get("terms"), f"Missing terms on {tgt['datasetId']}"
        for term in rec["terms"]:
            assert term["scope"] in {"data", "portalText", "derivedView"}
            assert term["label"].strip()
    assert "30111" in rec_by_id["urn:spicyentities:dataset:fec-candidates-ref"]["terms"][0]["label"]
    assert "CC0 1.0" in rec_by_id["urn:spicyentities:dataset:bioguide-members-ref"]["terms"][0]["label"]
    assert rec_by_id["urn:spicyentities:dataset:people"]["terms"][0]["scope"] == "derivedView"
    assert rec_by_id["urn:spicyentities:dataset:people"]["citation"]["originalIdentifier"] == "urn:spicyentities:dataset:people"

    # 3. Verify Iceberg v2 .metadata.json AND Avro manifest + manifest_list for every table
    assert len(sidecar.iceberg_avro_artifacts) == 24
    for snap in pointer["iceberg_snapshots"]:
        tname = snap["table_name"]
        meta_bytes = (out_dir / "iceberg" / tname / "metadata" / f"{pointer['release_id'][:16]}.metadata.json").read_bytes()
        inspected = dp.inspect_iceberg_table_metadata(meta_bytes)
        assert inspected["current_snapshot_id"] == snap["snapshot_id"]
        assert inspected["manifest_list"] == snap["manifest_list"]
        man_bytes = (out_dir / "iceberg" / tname / "metadata" / f"manifest-{pointer['release_id'][:16]}.avro").read_bytes()
        ml_bytes = (out_dir / "iceberg" / tname / "metadata" / f"snap-{pointer['release_id'][:16]}.avro").read_bytes()
        ml_info = ds.inspect_avro_ocf_header(ml_bytes)
        assert ml_info["record_count"] == 1
        data_files = ds.decode_iceberg_manifest_data_files(man_bytes)
        assert len(data_files) == 1
        assert data_files[0]["file_path"] == manifest["tables"][tname]["url"]
        assert data_files[0]["file_size_in_bytes"] == manifest["tables"][tname]["bytes"]
        assert data_files[0]["record_count"] == manifest["tables"][tname]["rows"]

    # 4. Verify offline verifier passes cleanly
    ver = ds.verify_local_bundle(out_dir)
    assert ver["verified"] is True
    assert ver["tables"] == 12
    assert ver["catalog_datasets"] == 25
    assert ver["upstream_l1_sources"] == 13
    assert ver["iceberg_avro_checked"] == 24


# ---------------------------------------------------------------------------
# 2. Fail-closed privacy & zero-internal-table refusal tests
# ---------------------------------------------------------------------------


def test_refuses_manifest_when_privacy_audit_failed_or_missing(tmp_path: Path) -> None:
    _, manifest = _build_realistic_12_table_export(tmp_path)

    bad_false = deepcopy(manifest)
    bad_false["privacyAudit"]["passed"] = False
    with pytest.raises(ds.SidecarError, match="privacyAudit.passed"):
        ds.validate_publication_manifest(bad_false)

    bad_missing = deepcopy(manifest)
    del bad_missing["privacyAudit"]
    with pytest.raises(ds.SidecarError, match="privacyAudit.passed"):
        ds.validate_publication_manifest(bad_missing)


@pytest.mark.parametrize(
    "forbidden_table",
    [
        "identity_review_events",
        "ct_witness_appearances",
        "review_queue",
        "entity_relationships",
        "quarantine_witnesses",
    ],
)
def test_refuses_any_internal_or_quarantine_table(tmp_path: Path, forbidden_table: str) -> None:
    _, manifest = _build_realistic_12_table_export(tmp_path)
    tampered = deepcopy(manifest)
    tampered["tables"][forbidden_table] = deepcopy(manifest["tables"]["people"])
    tampered["tables"][forbidden_table]["url"] = (
        f"https://data.spicygov.ai/spicyentities/releases/seed-v30-deadbeef/{forbidden_table}.parquet"
    )
    with pytest.raises(ds.SidecarError, match="forbidden internal/quarantine table"):
        ds.validate_publication_manifest(tampered)


def test_refuses_upstream_l1_registry_in_publication_manifest(tmp_path: Path) -> None:
    _, manifest = _build_realistic_12_table_export(tmp_path)
    tampered = deepcopy(manifest)
    tampered["tables"]["bioguide_members_ref"] = deepcopy(manifest["tables"]["people"])
    tampered["tables"]["bioguide_members_ref"]["url"] = (
        "https://data.spicygov.ai/spicyentities/releases/seed-v30-deadbeef/bioguide_members_ref.parquet"
    )
    with pytest.raises(ds.SidecarError, match="non-allowlisted table"):
        ds.validate_publication_manifest(tampered)


def test_refuses_non_publishable_table_audience(tmp_path: Path) -> None:
    _, manifest = _build_realistic_12_table_export(tmp_path)
    tampered = deepcopy(manifest)
    tampered["tables"]["people"]["audience"] = "internal_evidence_only"
    with pytest.raises(ds.SidecarError, match="expected 'publishable'"):
        ds.validate_publication_manifest(tampered)


def test_refuses_parquet_url_outside_spicyentities_releases(tmp_path: Path) -> None:
    _, manifest = _build_realistic_12_table_export(tmp_path)
    tampered = deepcopy(manifest)
    tampered["tables"]["people"]["url"] = "https://data.spicygov.ai/generations/people/people.parquet"
    with pytest.raises(ds.SidecarError, match="must start with"):
        ds.validate_publication_manifest(tampered)


def test_refuses_missing_required_public_table(tmp_path: Path) -> None:
    _, manifest = _build_realistic_12_table_export(tmp_path)
    tampered = deepcopy(manifest)
    del tampered["tables"]["witness_appearance_decisions"]
    with pytest.raises(ds.SidecarError, match="missing required public table"):
        ds.validate_publication_manifest(tampered)


def test_sidecar_validates_search_entities_entry_and_accepts_legacy_manifest(tmp_path: Path) -> None:
    export_dir, manifest = _build_realistic_12_table_export(tmp_path)
    assert "searchEntities" in manifest
    assert ds.validate_publication_manifest(manifest, public_dir=export_dir).release_id == manifest["releaseId"]

    # Backward compatibility: pre-ss-dtum publication.v1.json without searchEntities still validates cleanly
    legacy = deepcopy(manifest)
    legacy.pop("searchEntities")
    assert ds.validate_publication_manifest(legacy, public_dir=export_dir).release_id == manifest["releaseId"]

    # Fail-closed refusals on tampered searchEntities metadata
    bad_aud = deepcopy(manifest)
    bad_aud["searchEntities"]["audience"] = "internal_evidence_only"
    with pytest.raises(ds.SidecarError, match="expected 'publishable'"):
        ds.validate_publication_manifest(bad_aud)

    bad_src = deepcopy(manifest)
    bad_src["searchEntities"]["sources"] = ["organizations", "review_queue"]
    with pytest.raises(ds.SidecarError, match="disallowed searchEntities source"):
        ds.validate_publication_manifest(bad_src)

    bad_enc = deepcopy(manifest)
    bad_enc["searchEntities"]["keyEncoding"]["entity_labels"] = "colon"
    with pytest.raises(ds.SidecarError, match="searchEntities\\.keyEncoding must be"):
        ds.validate_publication_manifest(bad_enc)

    bad_enc_type = deepcopy(manifest)
    bad_enc_type["searchEntities"]["keyEncoding"] = "at"
    with pytest.raises(ds.SidecarError, match="searchEntities\\.keyEncoding must be"):
        ds.validate_publication_manifest(bad_enc_type)

    bad_enc_org = deepcopy(manifest)
    bad_enc_org["searchEntities"]["keyEncoding"]["organizations"] = "colon"
    with pytest.raises(ds.SidecarError, match="searchEntities\\.keyEncoding must be"):
        ds.validate_publication_manifest(bad_enc_org)

    bad_empty_src = deepcopy(manifest)
    bad_empty_src["searchEntities"]["sources"] = []
    with pytest.raises(ds.SidecarError, match="non-empty list"):
        ds.validate_publication_manifest(bad_empty_src)

    bad_url = deepcopy(manifest)
    bad_url["searchEntities"]["url"] = "https://data.spicygov.ai/generations/search_entities/part-000000000000.parquet"
    with pytest.raises(ds.SidecarError, match="must start with"):
        ds.validate_publication_manifest(bad_url)

    se_sha12 = manifest["searchEntities"]["sha256"][:12]
    bad_traversal = deepcopy(manifest)
    bad_traversal["searchEntities"]["url"] = (
        f"https://data.spicygov.ai/spicyentities/releases/../generations/search_entities/part-{se_sha12}.parquet"
    )
    with pytest.raises(ds.SidecarError, match="Unsafe searchEntities\\.remote_key"):
        ds.validate_publication_manifest(bad_traversal)

    bad_dm_path = deepcopy(manifest)
    bad_dm_path["searchEntities"]["datasetManifest"]["path"] = "releases/../evil/search_entities/dataset.json"
    with pytest.raises(ds.SidecarError, match="Invalid searchEntities\\.datasetManifest\\.path"):
        ds.validate_publication_manifest(bad_dm_path)

    bad_dm_url = deepcopy(manifest)
    bad_dm_url["searchEntities"]["datasetManifest"]["url"] = (
        "https://data.spicygov.ai/spicyentities/releases/../evil/search_entities/dataset.json"
    )
    with pytest.raises(ds.SidecarError, match="Unsafe searchEntities\\.datasetManifest\\.remote_key"):
        ds.validate_publication_manifest(bad_dm_url)

    # audit_sidecar_bundle fails closed if organizations/people keyEncoding != 'raw'
    pub = ds.validate_publication_manifest(manifest, public_dir=export_dir)
    out_dir = tmp_path / "sidecar-bad-enc"
    sidecar = ds.build_sidecar_bundle(pub, output_dir=out_dir / "catalog", bundle_dir=out_dir, bucket="spicy-regs")
    cat_path = sidecar.bundle.catalog_dir / "catalog.ddk.json"
    tampered_cat = json.loads(cat_path.read_text(encoding="utf-8"))
    tampered_cat["extensions"][ds.SEARCH_SOURCE_MAP_EXT]["organizations"]["keyEncoding"] = "colon"
    cat_path.write_text(json.dumps(tampered_cat), encoding="utf-8")
    with pytest.raises(ds.SidecarError, match="organizations must declare keyEncoding='raw'"):
        ds.audit_sidecar_bundle(sidecar)


# ---------------------------------------------------------------------------
# 3. Hard R2 prefix isolation, zero-copy, and additive-only storage guards
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_prefix",
    [
        "",
        "/",
        "ddk-catalogs/spicy-regs",
        "ddk-catalogs/spicy-regs/sub",
        "spicyentities",
        "generations",
        "generations/foo",
        "ddk-catalogs/spicyentities/../spicy-regs",
        "ddk-catalogs/spicyentities/test.parquet",
    ],
)
def test_validate_sidecar_prefix_hard_refuses_outside_prefix(bad_prefix: str) -> None:
    with pytest.raises(ValueError):
        ds.validate_sidecar_prefix(bad_prefix)


@mock_aws
def test_storage_adapter_hard_refuses_outside_keys_parquet_and_deletes() -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="spicy-regs")
    storage = ds.SidecarStorageAdapter(s3, bucket="spicy-regs")

    # Outside prefix keys refused fail-closed
    for forbidden_key in (
        "ddk-catalogs/spicy-regs/current.json",
        "spicyentities/publication.v1.json",
        "publication.v2.json",
        "generations/bills/abc/bills.json",
        "ddk-catalogs/spicyentities/stray.json",
    ):
        with pytest.raises(CatalogError) as exc_info:
            storage.put_bytes(forbidden_key, b"{}", if_none_match=True)
        assert exc_info.value.code == "CATALOG-WRITE-OUTSIDE-PREFIX"

    # Zero-copy: Parquet uploads are ALWAYS refused even inside releases/
    with pytest.raises(CatalogError) as exc_info:
        storage.put_bytes(
            "ddk-catalogs/spicyentities/releases/abc/people.parquet",
            b"PAR1",
            if_none_match=True,
        )
    assert exc_info.value.code == "CATALOG-ZERO-COPY-VIOLATION"

    # Pointer requires CAS precondition
    with pytest.raises(CatalogError) as exc_info:
        storage.put_bytes("ddk-catalogs/spicyentities/current.json", b"{}")
    assert exc_info.value.code == "CATALOG-REMOTE-CONFLICT"

    # Deletes are ALWAYS refused
    with pytest.raises(CatalogError) as exc_info:
        storage.delete_object("ddk-catalogs/spicyentities/current.json")
    assert exc_info.value.code == "CATALOG-READONLY-DELETE"


# ---------------------------------------------------------------------------
# 4. End-to-end moto[s3] + HTTP publish order, sibling safety & idempotency
# ---------------------------------------------------------------------------


@mock_aws
def test_moto_publish_upload_order_sibling_isolation_and_idempotent_republish(tmp_path: Path) -> None:
    bucket = "spicy-regs"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)

    server, loopback = _start_s3_http_server(s3, bucket)
    base_url = "https://public.example.test"
    try:
        export_dir, manifest = _build_realistic_12_table_export(
            tmp_path,
            public_base_url=base_url,
            r2_bucket=bucket,
        )

        # Upload pre-existing live public Parquet files + sibling sentinels into moto S3
        pp.publish_export_to_r2(export_dir, client=s3, bucket=bucket, prefix="spicyentities")
        sentinels = {
            "ddk-catalogs/spicy-regs/current.json": b'{"sentinel":"spicy-regs"}\n',
            "publication.v2.json": b'{"sentinel":"pub-v2"}\n',
            "generations/bills/0000/artifact.json": b'{"sentinel":"gen"}\n',
        }
        for k, v in sentinels.items():
            s3.put_object(Bucket=bucket, Key=k, Body=v, ContentType="application/json")
        orig_pub_v1 = s3.get_object(Bucket=bucket, Key="spicyentities/publication.v1.json")["Body"].read()

        pub_url = f"{base_url}/spicyentities/publication.v1.json"
        # Publish the same HTTPS URLs a real consumer sees. Only the test
        # transport translates requests to the local Moto server.
        local = ds.AnonymousPublicFetcher(loopback, allow_insecure_http=True)

        class TestFetcher(ds.AnonymousPublicFetcher):
            def fetch_url(self, url, *, byte_range=None):
                assert url.startswith(base_url + "/")
                return local.fetch_url(loopback + url[len(base_url):], byte_range=byte_range)

            def head_url(self, url):
                assert url.startswith(base_url + "/")
                return local.head_url(loopback + url[len(base_url):])

        fetcher = TestFetcher(base_url)

        # 1. Dry run makes ZERO writes
        dry = ds.dry_run_sidecar(
            publication_url=pub_url,
            public_base_url=base_url,
            bucket=bucket,
            fetcher=fetcher,
        )
        assert dry["dry_run"] is True
        assert dry["parquet_upload_count"] == 0
        assert dry["tables"] == 12
        assert dry["schema_parity_passed"] == 12
        with pytest.raises(Exception):
            s3.head_object(Bucket=bucket, Key="ddk-catalogs/spicyentities/current.json")

        # 2. First live publish
        storage = ds.SidecarStorageAdapter(s3, bucket=bucket)
        receipt1 = ds.publish_sidecar(
            storage=storage,
            publication_url=pub_url,
            public_base_url=base_url,
            bucket=bucket,
            fetcher=fetcher,
        )
        assert receipt1["tables"] == 12
        assert receipt1["iceberg_snapshots"] == 12
        assert receipt1["iceberg_avro_verified"] == 24
        assert len(receipt1["iceberg_avro_uploaded"]) == 24
        assert receipt1["iceberg_avro_reused"] == []

        # Strict upload order: ALL immutable release objects uploaded BEFORE current.json!
        assert storage.put_keys[-1] == "ddk-catalogs/spicyentities/current.json"
        release_puts = storage.put_keys[:-1]
        assert len(release_puts) == 24 + 18 + 11  # 24 Avro + 12 metadata.json + 6 catalog files + 11 recipe SQL files
        assert all(k.startswith(f"ddk-catalogs/spicyentities/releases/{receipt1['release_id']}/") for k in release_puts)
        assert not any(k.endswith(".parquet") for k in storage.put_keys)

        # Verify Cache-Control headers
        ptr_head = s3.head_object(Bucket=bucket, Key="ddk-catalogs/spicyentities/current.json")
        assert ptr_head["CacheControl"] == "no-store"
        cat_key = f"ddk-catalogs/spicyentities/releases/{receipt1['release_id']}/catalog/catalog.ddk.json"
        cat_head = s3.head_object(Bucket=bucket, Key=cat_key)
        assert cat_head["CacheControl"] == "public, max-age=31536000, immutable"

        # Verify sibling bucket objects are completely untouched
        for k, v in sentinels.items():
            assert s3.get_object(Bucket=bucket, Key=k)["Body"].read() == v
        assert s3.get_object(Bucket=bucket, Key="spicyentities/publication.v1.json")["Body"].read() == orig_pub_v1

        # 3. Verify live readback over HTTP
        live_ver = ds.verify_live_sidecar(
            public_base_url=base_url,
            bucket=bucket,
            fetcher=fetcher,
            expected_release_id=receipt1["release_id"],
        )
        assert live_ver["verified"] is True
        assert live_ver["tables"] == 12
        assert live_ver["verified_iceberg_snapshots"] == 12
        assert live_ver["verified_manifest_lists"] == 12

        # 4. Idempotent re-publish: same release_id, ZERO new PUTs!
        storage2 = ds.SidecarStorageAdapter(s3, bucket=bucket)
        receipt2 = ds.publish_sidecar(
            storage=storage2,
            expected_prior_release_id=receipt1["release_id"],
            publication_url=pub_url,
            public_base_url=base_url,
            bucket=bucket,
            fetcher=fetcher,
        )
        assert receipt2["release_id"] == receipt1["release_id"]
        assert receipt2["pointer_sha256"] == receipt1["pointer_sha256"]
        assert receipt2["iceberg_avro_uploaded"] == []
        assert len(receipt2["iceberg_avro_reused"]) == 24
        assert receipt2["uploaded_keys"] == []
        # ddk 0.3.5 natively stages and reuses all 24 Avro artifacts alongside the 29 catalog/metadata/recipe files
        assert len(receipt2["reused_keys"]) == 24 + 18 + 11
        assert set(receipt2["iceberg_avro_reused"]) <= set(receipt2["reused_keys"])
        # Zero immutable release objects re-uploaded on idempotent re-publish
        assert all(k == "ddk-catalogs/spicyentities/current.json" for k in storage2.put_keys)
    finally:
        server.shutdown()
        server.server_close()


# ---------------------------------------------------------------------------
# 5. CLI subcommands (build / verify / publish --dry-run)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("prior", [None, "", "auto", " "])
def test_live_publish_requires_explicit_prior(prior, capsys):
    args = ["publish"]
    if prior is not None:
        args.extend(["--expect-prior-release-id", prior])
    with pytest.raises(SystemExit) as exc:
        ds.main(args)
    assert exc.value.code == 2
    assert "--expect-prior-release-id" in capsys.readouterr().err


def test_cli_build_and_verify_local(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    export_dir, _ = _build_realistic_12_table_export(tmp_path)
    out_dir = tmp_path / "cli-bundle"

    rc_build = ds.main(["build", "--public-dir", str(export_dir), "--output-dir", str(out_dir)])
    assert rc_build == 0
    built = json.loads(capsys.readouterr().out)
    assert built["status"] == "built"
    assert built["tables"] == 12
    assert built["schema_parity_passed"] == 12

    rc_verify = ds.main(["verify", "--bundle-dir", str(out_dir)])
    assert rc_verify == 0
    verified = json.loads(capsys.readouterr().out)
    assert verified["verified"] is True
    assert verified["tables"] == 12


def _people_key_index(manifest: dict[str, Any], **changes: Any) -> dict[str, Any]:
    rows = manifest["tables"]["people"]["rows"]
    return {"dataset": "people", "columns": ["person_id"], "sha256": "ab" * 32, "byteSize": 9, "rows": rows, "unique": True, **changes}


def test_key_indexes_are_declared_beside_the_catalog_and_change_the_release(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    export_dir, manifest = _build_realistic_12_table_export(tmp_path)
    entry = _people_key_index(manifest)
    (tmp_path / "lookups.json").write_text(json.dumps([entry]))

    def build(name: str, *extra: str) -> tuple[str, dict[str, Any]]:
        out = tmp_path / name
        assert ds.main(["build", "--public-dir", str(export_dir), "--output-dir", str(out), "--observed-at", "2026-12-28T00:00:00Z", *extra]) == 0
        catalog = json.loads((out / "catalog" / "catalog.ddk.json").read_bytes())
        return json.loads(capsys.readouterr().out)["release_id"], catalog["extensions"]

    plain_id, plain = build("plain")
    again_id, _ = build("again")
    indexed_id, indexed = build("indexed", "--key-indexes", str(tmp_path / "lookups.json"))

    assert ds.dp.KEY_INDEXES_EXT not in plain
    assert plain_id == again_id != indexed_id
    url = f"{ds.DEFAULT_PUBLIC_BASE_URL}/ddk-catalogs/spicyentities/key-indexes/v1/{entry['sha256']}.parquet"
    assert indexed[ds.dp.KEY_INDEXES_EXT] == {"schemaVersion": 1, "indexes": [{**entry, "url": url}]}


@pytest.mark.parametrize("changes", [{"dataset": "no-such-table"}, {"columns": ["no_such_column"]}, {"rows": 10**6}])
def test_refuses_key_index_that_does_not_fit_the_release(tmp_path: Path, changes: dict[str, Any]) -> None:
    export_dir, manifest = _build_realistic_12_table_export(tmp_path)
    pub = ds.validate_publication_manifest(manifest, public_dir=export_dir)
    with pytest.raises(ds.SidecarError, match="(?i)key index"):
        ds.build_sidecar_bundle(pub, output_dir=tmp_path / "catalog", key_indexes=[_people_key_index(manifest, **changes)])


def test_audit_refuses_key_index_outside_the_catalog_prefix(tmp_path: Path) -> None:
    export_dir, manifest = _build_realistic_12_table_export(tmp_path)
    pub = ds.validate_publication_manifest(manifest, public_dir=export_dir)
    sidecar = ds.build_sidecar_bundle(pub, output_dir=tmp_path / "catalog", key_indexes=[_people_key_index(manifest)])
    path = sidecar.bundle.catalog_dir / "catalog.ddk.json"
    path.write_bytes(path.read_bytes().replace(b"/key-indexes/v1/", b"/elsewhere/"))
    with pytest.raises(ds.SidecarError, match="Key index 'people'"):
        ds.audit_sidecar_bundle(sidecar)


@pytest.mark.parametrize("bad", [
    None, "people", {}, {"dataset": " ", "columns": ["person_id"]},
    {"dataset": 1, "columns": ["person_id"]}, {"dataset": "people"},
    {"dataset": "people", "columns": "person_id"}, {"dataset": "people", "columns": []},
    {"dataset": "people", "columns": [None]}, {"dataset": "people", "columns": {}},
])
def test_malformed_lookup_declarations_raise_sidecar_error(monkeypatch, bad):
    live = {"dataset": "people", "columns": ["person_id"]}
    extension = {"schemaVersion": 1, "indexes": [live]}
    catalog = {"extensions": {dp.KEY_INDEXES_EXT: extension}}
    monkeypatch.setattr(dp, "verify_http_consumer_readback", lambda *a, **kw: {"catalog": catalog})

    def check(entries):
        ds._require_live_lookups(
            None, ds.make_sidecar_destination(), "a" * 64, dp.ExpectedPointer.absent(),
            entries, allow_insecure_http=False,
        )

    with pytest.raises(ds.SidecarError, match="(?i)key.index"):
        check([bad])
    extension["indexes"] = [bad]
    with pytest.raises(ds.SidecarError, match="(?i)key.index"):
        check([live])


@mock_aws
def test_publish_and_live_verify_require_uploaded_key_index_files(tmp_path: Path) -> None:
    bucket, base_url = "spicy-regs", "https://public.example.test"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)
    server, loopback = _start_s3_http_server(s3, bucket)
    try:
        export_dir, manifest = _build_realistic_12_table_export(tmp_path, public_base_url=base_url, r2_bucket=bucket)
        pp.publish_export_to_r2(export_dir, client=s3, bucket=bucket, prefix="spicyentities")
        local = ds.AnonymousPublicFetcher(loopback, allow_insecure_http=True)

        class TestFetcher(ds.AnonymousPublicFetcher):
            def fetch_url(self, url, *, byte_range=None):
                return local.fetch_url(loopback + url.removeprefix(base_url), byte_range=byte_range)

            def head_url(self, url):
                return local.head_url(loopback + url.removeprefix(base_url))

        fetcher = TestFetcher(base_url)
        entry = _people_key_index(manifest)
        index_key = f"ddk-catalogs/spicyentities/key-indexes/v1/{entry['sha256']}.parquet"

        def publish() -> dict[str, Any]:
            return ds.publish_sidecar(
                storage=ds.SidecarStorageAdapter(s3, bucket=bucket), publication_url=f"{base_url}/spicyentities/publication.v1.json",
                public_base_url=base_url, bucket=bucket, fetcher=fetcher, key_indexes=[entry],
            )

        with pytest.raises(ds.CatalogError, match="missing"):
            publish()
        s3.put_object(Bucket=bucket, Key=index_key, Body=b"short")
        with pytest.raises(ds.SidecarError, match="has 5 bytes"):
            publish()
        assert "Contents" not in s3.list_objects_v2(Bucket=bucket, Prefix="ddk-catalogs/spicyentities/current.json")

        s3.put_object(Bucket=bucket, Key=index_key, Body=b"nine byte")
        prior = publish()["release_id"]
        storage = ds.SidecarStorageAdapter(s3, bucket=bucket)
        for replacement in ([], [{**entry, "columns": ["another_key"]}]):
            with pytest.raises(ds.SidecarError, match="drop live key indexes.*person_id"):
                ds.publish_sidecar(
                    storage=storage, public_base_url=base_url, bucket=bucket, fetcher=fetcher,
                    expected_prior_release_id=prior, key_indexes=replacement,
                )
            assert storage.put_keys == []
        # A rebuilt lookup can have different bytes, but must cover the same columns.
        rebuilt = {**entry, "sha256": "cd" * 32}
        s3.put_object(Bucket=bucket, Key=index_key.replace(entry["sha256"], rebuilt["sha256"]), Body=b"new bytes")
        result = ds.publish_sidecar(
            storage=storage, public_base_url=base_url, bucket=bucket, fetcher=fetcher,
            publication_url=f"{base_url}/spicyentities/publication.v1.json",
            expected_prior_release_id=prior, key_indexes=[rebuilt],
        )
        assert result["release_id"] != prior
        assert ds.verify_live_sidecar(public_base_url=base_url, bucket=bucket, fetcher=fetcher)["verified_key_indexes"] == 1
        s3.delete_object(Bucket=bucket, Key=index_key.replace(entry["sha256"], rebuilt["sha256"]))
        with pytest.raises(ds.CatalogError, match="missing"):
            ds.verify_live_sidecar(public_base_url=base_url, bucket=bucket, fetcher=fetcher)
    finally:
        server.shutdown()
        server.server_close()


def _locate_sibling_repo_src(env_var: str, rel_candidates: tuple[tuple[str, ...], ...], sentinel: tuple[str, ...]) -> Path | None:
    """Resolve a sibling repository src/ directory without hardcoding developer paths."""
    override = os.environ.get(env_var)
    if override:
        cand = Path(override).resolve()
        if cand.joinpath(*sentinel).is_file():
            return cand
    repo_root = Path(__file__).resolve().parents[1]
    roots = [repo_root.parent]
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
            roots.append(common_git.parent.parent)
    except OSError:
        pass
    for base in roots:
        for parts in rel_candidates:
            cand = base.joinpath(*parts)
            if cand.joinpath(*sentinel).is_file():
                return cand.resolve()
    return None


def test_search_entities_ddk_serenedb_policy_pk_disclosed_all_five_sources(tmp_path: Path) -> None:
    """P0 regression guard: DDK serenedb_policy discloses PK on all 5 indexed search sources."""
    from ddk import serenedb_policy as installed_policy

    export_dir, manifest = _build_realistic_12_table_export(tmp_path / "pub")
    pub = ds.validate_publication_manifest(manifest, public_dir=export_dir)
    sidecar_dir = tmp_path / "sidecar"
    ds.build_sidecar_bundle(pub, output_dir=sidecar_dir / "catalog", bundle_dir=sidecar_dir, bucket="spicy-regs")
    cat_doc = json.loads((sidecar_dir / "catalog" / "catalog.ddk.json").read_text(encoding="utf-8"))

    # Derive SereneDB /v1/catalogs metadata from our emitted search_entities/dataset.json + Parquet schema
    se = manifest["searchEntities"]
    pq_path = (export_dir / se["path"]).resolve()
    dm_doc = json.loads((export_dir / se["datasetManifest"]["path"]).read_text(encoding="utf-8"))
    con = duckdb.connect()
    try:
        schema_cols = {
            r[0]: r[1]
            for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{pq_path.as_posix()}')").fetchall()
        }
    finally:
        con.close()

    se_src = _locate_sibling_repo_src(
        "SPICYENGINE_SRC",
        (("spicy-stack", "spicyengine", "src"), ("spicyengine", "src")),
        ("spicyengine", "prepared_fields.py"),
    )
    if se_src is not None:
        src_str = str(se_src)
        added = False
        if src_str not in sys.path:
            sys.path.insert(0, src_str)
            added = True
        try:
            from spicyengine import prepared_fields as se_pf  # type: ignore[import-not-found]

            pf_desc = se_pf.from_schema(schema_cols, dm_doc["fields"])
        finally:
            if added and src_str in sys.path:
                sys.path.remove(src_str)
    else:
        pf_desc = {
            "key": "member_key",
            "title": dm_doc["fields"]["title"],
            "url": None,
            "text": list(dm_doc["fields"]["text"]),
            "identifiers": dm_doc["fields"]["identifiers"],
            "date_default": None,
            "filters": [
                {"name": c, "column": c}
                for c in ("entity_kinds", "org_kinds", "states", "identifier_schemes")
            ],
            "dates": [],
        }

    # Exact /v1/catalogs payload emitted by spicyengine (omits identifiersKind!)
    catalog_meta = {
        "configVersion": "a" * 64,
        "filterFields": pf_desc["filters"],
        "dateFields": pf_desc["dates"],
        "facetLabels": {},
        "preparedFields": {
            "key": pf_desc["key"],
            "title": pf_desc["title"],
            "url": pf_desc["url"],
            "text": pf_desc["text"],
            "identifiers": pf_desc["identifiers"],
            "date_default": pf_desc["date_default"],
        },
    }

    expected_sources = (
        "organizations",
        "people",
        "entity_labels",
        "entity_identifiers",
        "entity_redirects",
    )

    # 1. Verify against installed ddk.serenedb_policy (runs in CI and local)
    maps = installed_policy._build_catalog_maps(cat_doc, "public")
    assert set(maps["source_to_alias"]) == set(expected_sources)
    ring1_rows = pq.read_table(pq_path).to_pylist()
    assert {r["source_id"] for r in ring1_rows} == {"organizations", "people"}
    rel_dir = (export_dir / manifest["prefix"]).resolve()
    full_5_pack = pp.write_search_entities_duckdb(
        rel_dir / "organizations.parquet",
        rel_dir / "entity_labels.parquet",
        rel_dir / "people.parquet",
        tmp_path / "full5_policy_pack",
        entity_identifiers=rel_dir / "entity_identifiers.parquet",
        entity_redirects=rel_dir / "entity_redirects.parquet",
    )
    rows = pq.read_table(full_5_pack["path"]).to_pylist()
    for sid in expected_sources:
        alias = maps["source_to_alias"][sid]
        allowed = installed_policy._get_allowed(maps, alias, catalog_meta)
        target = maps["source_targets"][sid]
        evidence = maps["key_evidence"][alias]
        pk_disclosed, key_fields, withheld = installed_policy.resolve_key_disclosure(
            evidence, target, allowed, catalog_meta["preparedFields"]["key"]
        )
        assert pk_disclosed is True, f"{sid}: pk_disclosed=False (withheld={withheld}, allowed={allowed})"
        assert key_fields
        sample_mk = next(r["member_key"] for r in rows if r["source_id"] == sid)
        decoded = installed_policy.decode_member_key(sample_mk, key_fields, target.get("keyEncoding"))
        assert set(decoded) == {name for name, _ in key_fields}

    # Counterfactual proof: DDK >= 0.2.2 (post-cf85fe7) rejects undisclosed identifier fields and
    # fails closed on pk_disclosed whenever a required primary-key column is withheld from allowed.
    broken_meta = {
        **catalog_meta,
        "preparedFields": {**catalog_meta["preparedFields"], "identifiers": "undeclared_secret_id"},
    }
    broken_allowed = installed_policy._get_allowed(maps, "entity-labels", broken_meta)
    assert broken_allowed is not None and "undeclared_secret_id" not in broken_allowed
    broken_pk, _, _ = installed_policy.resolve_key_disclosure(
        maps["key_evidence"]["entity-labels"],
        maps["source_targets"]["entity_labels"],
        broken_allowed - {"entity_id"},
        "member_key",
    )
    assert broken_pk is False

    # 2. Also verify directly against sibling data-design-kit/src/ddk/serenedb_policy.py when present
    ddk_src = _locate_sibling_repo_src(
        "DDK_SRC",
        (("data-design-kit", "src"),),
        ("ddk", "serenedb_policy.py"),
    )
    if ddk_src is not None:
        probe_payload = json.dumps({"catalog": cat_doc, "meta": catalog_meta, "broken_meta": broken_meta})
        probe_code = """
import json, sys
from ddk import serenedb_policy as sp
payload = json.loads(sys.stdin.read())
cat = payload["catalog"]
meta = payload["meta"]
broken = payload["broken_meta"]
maps = sp._build_catalog_maps(cat, "public")
for sid in ("organizations", "people", "entity_labels", "entity_identifiers", "entity_redirects"):
    alias = maps["source_to_alias"][sid]
    allowed = sp._get_allowed(maps, alias, meta)
    pk_ok, _, withheld = sp.resolve_key_disclosure(
        maps["key_evidence"][alias], maps["source_targets"][sid], allowed, "member_key"
    )
    assert pk_ok is True, f"sibling DDK pk_disclosed=False for {sid}: withheld={withheld}"
b_allowed = sp._get_allowed(maps, "entity-labels", broken)
assert b_allowed is not None and "undeclared_secret_id" not in b_allowed
b_ok, _, _ = sp.resolve_key_disclosure(
    maps["key_evidence"]["entity-labels"], maps["source_targets"]["entity_labels"], b_allowed - {"entity_id"}, "member_key"
)
assert b_ok is False
print("SIBLING_DDK_POLICY_OK")
"""
        env = dict(os.environ)
        env["PYTHONPATH"] = str(ddk_src)
        proc = subprocess.run(
            [sys.executable, "-c", probe_code],
            input=probe_payload,
            capture_output=True,
            text=True,
            env=env,
            check=False,
        )
        assert proc.returncode == 0, f"sibling DDK policy check failed: {proc.stderr}\n{proc.stdout}"
        assert "SIBLING_DDK_POLICY_OK" in proc.stdout


def test_follow_relationship_parent_to_child_recipes_and_peer_imports(tmp_path: Path) -> None:
    """Verify parent->child follow_relationship hops (0 ACTION-STALE-CONTEXT) and all 11 SQL recipes."""
    export_dir, manifest = _build_realistic_12_table_export(tmp_path / "pub")
    pub = ds.validate_publication_manifest(manifest, public_dir=export_dir)
    sidecar_dir = tmp_path / "sidecar"
    ds.build_sidecar_bundle(pub, output_dir=sidecar_dir / "catalog", bundle_dir=sidecar_dir, bucket="spicy-regs")
    cat = json.loads((sidecar_dir / "catalog" / "catalog.ddk.json").read_text(encoding="utf-8"))

    rel_by_id = {r["id"]: r for r in cat["relationships"]}
    table_by_alias = {
        meta.alias: (export_dir / manifest["tables"][tname]["path"]).resolve()
        for tname, meta in ds.PUBLIC_TABLE_META.items() if tname in pp.ALLOWED_PUBLIC_TABLE_NAMES
    }

    def _when_clauses(when_obj: Any) -> list[tuple[str, Any]]:
        if not isinstance(when_obj, dict):
            return []
        if "all" in when_obj:
            return [(c["field"], c["equals"]) for c in when_obj["all"]]
        return [(when_obj["field"], when_obj["equals"])]

    def _simulate_follow(source_alias: str, rel_id: str, row: dict[str, Any]) -> list[dict[str, Any]]:
        rel = rel_by_id[rel_id]
        # Exact row-action-read.ts:105 check (no ACTION-STALE-CONTEXT!)
        assert rel["source"]["dataset"] == source_alias, (
            f"ACTION-STALE-CONTEXT: {rel_id} source is {rel['source']['dataset']!r}, expected {source_alias!r}"
        )
        for wf, wv in _when_clauses(rel["source"].get("when")):
            if row.get(wf) != wv:
                return []
        conds: list[str] = []
        params: list[Any] = []
        for spath, tpath in zip(rel["source"]["paths"], rel["target"]["paths"], strict=True):
            sfield = spath[0]["field"]
            tfield = tpath[0]["field"]
            conds.append(f'"{tfield}" = ?')
            params.append(row[sfield])
        for wf, wv in _when_clauses(rel["target"].get("when")):
            conds.append(f'"{wf}" = ?')
            params.append(wv)
        target_pq = table_by_alias[rel["target"]["dataset"]]
        con = duckdb.connect()
        try:
            sql = f"SELECT * FROM read_parquet('{target_pq.as_posix()}') WHERE " + " AND ".join(conds)
            cur = con.execute(sql, params)
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]
        finally:
            con.close()

    # 1. Verify parent->child hops FROM organizations & people succeed with real rows (6/6+!)
    epa_row = {"org_id": "org:0000000000000001"}
    acme_row = {"org_id": "org:0000000000000002"}
    schumer_row = {"person_id": "person:0000000000000001"}

    assert len(_simulate_follow("organizations", "urn:spicyentities:relationship:organizations-projected-relationships-object", epa_row)) == 1
    assert len(_simulate_follow("organizations", "urn:spicyentities:relationship:organizations-entity-identifiers", epa_row)) == 1
    assert len(_simulate_follow("organizations", "urn:spicyentities:relationship:organizations-entity-labels", epa_row)) == 1
    assert len(_simulate_follow("organizations", "urn:spicyentities:relationship:organizations-organization-crosswalk", epa_row)) == 1
    assert len(_simulate_follow("organizations", "urn:spicyentities:relationship:organizations-entity-redirects-current", epa_row)) == 1
    assert len(_simulate_follow("organizations", "urn:spicyentities:relationship:organizations-entity-redirects-superseded", acme_row)) == 1

    assert len(_simulate_follow("people", "urn:spicyentities:relationship:people-projected-relationships-subject", schumer_row)) == 1
    p_ids = _simulate_follow("people", "urn:spicyentities:relationship:people-entity-identifiers", schumer_row)
    assert len(p_ids) == 3
    assert len(_simulate_follow("people", "urn:spicyentities:relationship:people-entity-labels", schumer_row)) == 1
    assert len(_simulate_follow("people", "urn:spicyentities:relationship:people-person-crosswalk", schumer_row)) == 1
    # 2nd hop from entity-identifiers -> witness-appearance-decisions
    ct_id_row = next(r for r in p_ids if r["source_system"] == "ct_witness_appearance")
    w_rows = _simulate_follow(
        "entity-identifiers",
        "urn:spicyentities:relationship:entity-identifiers-witness-appearance-decisions-witness-key",
        ct_id_row,
    )
    assert len(w_rows) == 1
    assert w_rows[0]["decision_event_id"] == "evt-0001"

    # 2. Execute ALL 11 emitted SQL recipes in DuckDB against exported Parquet tables!
    con = duckdb.connect()
    try:
        for tname in pp.ALLOWED_PUBLIC_TABLE_NAMES:
            pq_p = (export_dir / manifest["tables"][tname]["path"]).resolve()
            con.execute(f"CREATE VIEW {tname} AS SELECT * FROM read_parquet('{pq_p.as_posix()}')")
        recipe_results: dict[str, int] = {}
        for rec in cat["recipes"]:
            sql_text = (sidecar_dir / "catalog" / rec["sql"]).read_text(encoding="utf-8")
            param_names = list(rec["parameters"]["properties"])
            assert param_names in (["org_id"], ["person_id"])
            if param_names == ["org_id"]:
                rows = con.execute(sql_text, {"org_id": "org:0000000000000001"}).fetchall()
            else:
                rows = con.execute(sql_text, {"person_id": "person:0000000000000001"}).fetchall()
            recipe_results[rec["id"]] = len(rows)
        assert recipe_results["urn:spicyentities:recipe:org-projected-relationships"] == 1
        assert recipe_results["urn:spicyentities:recipe:org-entity-identifiers"] == 1
        assert recipe_results["urn:spicyentities:recipe:org-entity-labels"] == 1
        assert recipe_results["urn:spicyentities:recipe:org-crosswalk"] == 1
        assert recipe_results["urn:spicyentities:recipe:org-entity-redirects"] == 1
        assert recipe_results["urn:spicyentities:recipe:person-projected-relationships"] == 1
        assert recipe_results["urn:spicyentities:recipe:person-entity-identifiers"] == 3
        assert recipe_results["urn:spicyentities:recipe:person-entity-labels"] == 1
        assert recipe_results["urn:spicyentities:recipe:person-crosswalk"] == 1
        assert recipe_results["urn:spicyentities:recipe:person-entity-redirects"] == 0
        # 2-hop recipe people -> entity_identifiers -> witness_appearance_decisions!
        assert recipe_results["urn:spicyentities:recipe:person-witness-appearances"] == 1
    finally:
        con.close()

    # 3. Validate legacy 3-source publication.v1.json compatibility and peer_imports fail-closed checks
    legacy_3 = deepcopy(manifest)
    legacy_3["searchEntities"]["sources"] = ["entity_labels", "organizations", "people"]
    legacy_3["searchEntities"]["keyEncoding"] = dict(pp.LEGACY_SEARCH_ENTITIES_KEY_ENCODING)
    assert ds.validate_publication_manifest(legacy_3, public_dir=export_dir).release_id == manifest["releaseId"]

    with pytest.raises(ds.SidecarError, match="audience='public'"):
        ds._validate_peer_imports({"spicygov": {"id": "urn:spicygov:catalog", "audience": "local", "lockSha256": "a" * 64}})
    with pytest.raises(ds.SidecarError, match="64-hex lockSha256"):
        ds._validate_peer_imports({"spicygov": {"id": "urn:spicygov:catalog", "audience": "public", "lockSha256": "short"}})


@mock_aws
def test_publish_sidecar_local_dir_uses_origin_cas_not_cdn_weak_or_stale_etag(tmp_path: Path) -> None:
    """Regression: when public_dir/local_path is populated, CDN weak/stale ETag must NEVER poison origin CAS."""
    bucket = "spicy-regs"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)

    server, loopback = _start_s3_http_server(s3, bucket)
    base_url = "https://public.example.test"
    pointer_key = "ddk-catalogs/spicyentities/current.json"
    try:
        export_dir, _ = _build_realistic_12_table_export(
            tmp_path,
            public_base_url=base_url,
            r2_bucket=bucket,
        )
        pp.publish_export_to_r2(export_dir, client=s3, bucket=bucket, prefix="spicyentities")

        local = ds.AnonymousPublicFetcher(loopback, allow_insecure_http=True)
        cdn_pointer_heads_before_put: list[str] = []
        cutover_done = {"done": False}

        class StaleWeakCdnFetcher(ds.AnonymousPublicFetcher):
            def fetch_url(self, url: str, *, byte_range: tuple[int, int] | None = None) -> tuple[bytes, str | None]:
                assert url.startswith(base_url + "/")
                if url.endswith("/" + pointer_key) and not cutover_done["done"]:
                    # Simulate Cloudflare CDN serving a stale body + weak ETag before cutover.
                    return b'{"release_id":"stale-cdn-release"}', 'W/"cdn-weak-stale-etag"'
                return local.fetch_url(loopback + url[len(base_url):], byte_range=byte_range)

            def head_url(self, url: str) -> dict[str, Any]:
                assert url.startswith(base_url + "/")
                if url.endswith("/" + pointer_key) and not cutover_done["done"]:
                    cdn_pointer_heads_before_put.append(url)
                    return {
                        "url": url,
                        "status": 200,
                        "etag": "cdn-weak-stale-etag",
                        "size": 34,
                        "contentType": "application/json",
                    }
                return local.head_url(loopback + url[len(base_url):])

        # 1. Seed live v1 sidecar directly via clean origin + loopback fetcher
        class CleanFetcher(ds.AnonymousPublicFetcher):
            def fetch_url(self, url: str, *, byte_range: tuple[int, int] | None = None) -> tuple[bytes, str | None]:
                return local.fetch_url(loopback + url[len(base_url):], byte_range=byte_range)

            def head_url(self, url: str) -> dict[str, Any]:
                return local.head_url(loopback + url[len(base_url):])

        storage1 = ds.SidecarStorageAdapter(s3, bucket=bucket)
        receipt1 = ds.publish_sidecar(
            storage=storage1,
            publication_manifest=export_dir / "publication.v1.json",
            public_dir=export_dir,
            public_base_url=base_url,
            bucket=bucket,
            fetcher=CleanFetcher(base_url),
            observed_at="2026-12-20T00:00:00Z",
        )
        origin_v1_etag = ds._clean_etag(s3.head_object(Bucket=bucket, Key=pointer_key)["ETag"])
        assert origin_v1_etag is not None

        # 2. Publish v2 with local public_dir populated while CDN serves a weak/stale ETag for current.json!
        storage2 = ds.SidecarStorageAdapter(s3, bucket=bucket)
        orig_put_bytes = storage2.put_bytes

        def mark_cutover_put(key: str, data: bytes, **kwargs: Any) -> dict[str, Any]:
            res = orig_put_bytes(key, data, **kwargs)
            if key == pointer_key:
                cutover_done["done"] = True
            return res

        storage2.put_bytes = mark_cutover_put  # type: ignore[method-assign]
        cdn_fetcher = StaleWeakCdnFetcher(base_url)

        receipt2 = ds.publish_sidecar(
            storage=storage2,
            expected_prior_release_id=receipt1["release_id"],
            publication_manifest=export_dir / "publication.v1.json",
            public_dir=export_dir,
            public_base_url=base_url,
            bucket=bucket,
            fetcher=cdn_fetcher,
            observed_at="2026-12-21T00:00:00Z",
        )
        assert receipt2["release_id"] != receipt1["release_id"]
        # Origin CAS precondition MUST come from R2 origin storage, NEVER from CDN!
        pointer_put = next(rec for rec in storage2.put_records if rec["key"] == pointer_key)
        assert pointer_put["if_match"] == origin_v1_etag
        assert pointer_put["if_match"] != "cdn-weak-stale-etag"
        assert cdn_pointer_heads_before_put == []

        # 3. Fail-fast explicit expected_prior_release_id mismatch: ZERO Avro or catalog PUTs!
        storage3 = ds.SidecarStorageAdapter(s3, bucket=bucket)
        with pytest.raises(CatalogError) as exc_mismatch:
            ds.publish_sidecar(
                storage=storage3,
                publication_manifest=export_dir / "publication.v1.json",
                public_dir=export_dir,
                public_base_url=base_url,
                bucket=bucket,
                fetcher=CleanFetcher(base_url),
                expected_prior_release_id="0" * 64,
                observed_at="2026-12-22T00:00:00Z",
            )
        assert exc_mismatch.value.code == "CATALOG-REMOTE-CONFLICT"
        assert storage3.put_keys == []

        storage4 = ds.SidecarStorageAdapter(s3, bucket=bucket)
        with pytest.raises(CatalogError) as exc_none:
            ds.publish_sidecar(
                storage=storage4,
                publication_manifest=export_dir / "publication.v1.json",
                public_dir=export_dir,
                public_base_url=base_url,
                bucket=bucket,
                fetcher=CleanFetcher(base_url),
                expected_prior_release_id="none",
                observed_at="2026-12-22T00:00:00Z",
            )
        assert exc_none.value.code == "CATALOG-REMOTE-CONFLICT"
        assert storage4.put_keys == []
    finally:
        server.shutdown()
        server.server_close()


# ---------------------------------------------------------------------------
# 6. Wave 2B (seed-v68): array ODCS, Iceberg leaf field IDs, relationship_episodes
# ---------------------------------------------------------------------------


def _build_realistic_v68_16_table_export(
    root: Path,
    *,
    public_base_url: str = "https://data.spicygov.ai",
    release_id: str = "urn:spicyentities:release:seed-v68:abcdef123456",
    r2_bucket: str | None = None,
    emit_v2: bool = False,
    emit_legacy_v1: bool = True,
    shard_max_bytes: int | None = None,
    emit_graph_artifacts: bool = False,
    multi_part_relationships: bool = False,
) -> tuple[Path, dict[str, Any]]:
    """Create a realistic seed-v68 compiled catalog with exact ODCS types and export all 16 public tables."""
    cat_dir = root / "compiled-catalog"
    data_dir = root / "compiled-data"
    cat_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    as_of_day = date(2026, 12, 22)
    now_ts = datetime(2026, 12, 22, 0, 0, tzinfo=UTC)

    people = pa.table(
        {
            "person_id": pa.array(["person:0000000000000001", "person:9999999999999999"], type=pa.string()),
            "canonical_name": pa.array(["Schumer, Charles E.", "Private Citizen"], type=pa.string()),
            "normalized_name": pa.array(["charles e schumer", "private citizen"], type=pa.string()),
            "birth_year": pa.array([1950, 1980], type=pa.int64()),
            "primary_role": pa.array(["legislator", "witness"], type=pa.string()),
            "status": pa.array(["active", "active"], type=pa.string()),
            "audience": pa.array(["publishable", "internal_evidence_only"], type=pa.string()),
        }
    )
    organizations = pa.table(
        {
            "org_id": pa.array(["org:0000000000000001", "org:0000000000000002", "org:9999999999999999"], type=pa.string()),
            "canonical_name": pa.array(["Environmental Protection Agency", "Acme Corp", "Private Trust"], type=pa.string()),
            "org_kind": pa.array(["federal_agency", "sec_registrant", "corporation"], type=pa.string()),
            "parent_org_id": pa.array([None, None, None], type=pa.string()),
            "state": pa.array(["DC", "DE", "NV"], type=pa.string()),
            "country": pa.array(["US", "US", "US"], type=pa.string()),
            "status": pa.array(["active", "merged", "active"], type=pa.string()),
            "audience": pa.array(["publishable", "publishable", "internal_evidence_only"], type=pa.string()),
        }
    )
    government_units = pa.table(
        {
            "gov_unit_id": pa.array(["gov_unit:0000000000000001"], type=pa.string()),
            "unit_kind": pa.array(["state"], type=pa.string()),
            "canonical_name": pa.array(["State of New York"], type=pa.string()),
            "parent_gov_unit_id": pa.array([None], type=pa.string()),
            "valid_from": pa.array([date(1788, 7, 26)], type=pa.date32()),
            "valid_through": pa.array([None], type=pa.date32()),
            "recorded_at": pa.array([now_ts], type=pa.timestamp("us", tz="UTC")),
            "source_sha256": pa.array(["a" * 64], type=pa.string()),
            "evidence_locator": pa.array(["census:state:36"], type=pa.string()),
            "audience": pa.array(["publishable"], type=pa.string()),
        }
    )
    government_unit_codes = pa.table(
        {
            "source_system": pa.array(["census_state_fips"], type=pa.string()),
            "source_identifier": pa.array(["36"], type=pa.string()),
            "gov_unit_id": pa.array(["gov_unit:0000000000000001"], type=pa.string()),
            "valid_from": pa.array([date(1788, 7, 26)], type=pa.date32()),
            "valid_through": pa.array([None], type=pa.date32()),
            "recorded_at": pa.array([now_ts], type=pa.timestamp("us", tz="UTC")),
            "source_sha256": pa.array(["a" * 64], type=pa.string()),
            "evidence_locator": pa.array(["census:state:36"], type=pa.string()),
            "audience": pa.array(["publishable"], type=pa.string()),
        }
    )
    government_unit_events = pa.table(
        {
            "gov_unit_id": pa.array(["gov_unit:0000000000000001"], type=pa.string()),
            "successor_id": pa.array(["gov_unit:0000000000000001"], type=pa.string()),
            "effective_on": pa.array([date(1788, 7, 26)], type=pa.date32()),
            "event_kind": pa.array(["created"], type=pa.string()),
            "recorded_at": pa.array([now_ts], type=pa.timestamp("us", tz="UTC")),
            "source_sha256": pa.array(["a" * 64], type=pa.string()),
            "evidence_locator": pa.array(["census:state:36"], type=pa.string()),
            "audience": pa.array(["publishable"], type=pa.string()),
        }
    )
    entity_resolution = pa.table(
        {
            "entity_id": pa.array(
                ["person:0000000000000001", "org:0000000000000001", "org:0000000000000002", "gov_unit:0000000000000001"],
                type=pa.string(),
            ),
            "entity_kind": pa.array(["person", "organization", "organization", "gov_unit"], type=pa.string()),
            "status": pa.array(["active", "active", "merged", "active"], type=pa.string()),
            "resolution_status": pa.array(["current", "current", "redirected", "current"], type=pa.string()),
            "current_entity_id": pa.array(
                ["person:0000000000000001", "org:0000000000000001", "org:0000000000000001", "gov_unit:0000000000000001"],
                type=pa.string(),
            ),
            "successor_entity_ids": pa.array([None, None, None, None], type=pa.large_string()),
            "current_successor_entity_ids": pa.array([None, None, None, None], type=pa.large_string()),
            "audience": pa.array(["publishable", "publishable", "publishable", "publishable"], type=pa.string()),
            "as_of": pa.array([as_of_day] * 4, type=pa.date32()),
        }
    )
    person_crosswalk = pa.table(
        {
            "person_id": pa.array(["person:0000000000000001"], type=pa.string()),
            "as_of": pa.array([as_of_day], type=pa.date32()),
            "canonical_name": pa.array(["Schumer, Charles E."], type=pa.string()),
            "primary_role": pa.array(["legislator"], type=pa.string()),
            "birth_year": pa.array([1950], type=pa.int64()),
            "status": pa.array(["active"], type=pa.string()),
            "audience": pa.array(["publishable"], type=pa.string()),
            "bioguide_id": pa.array(["S000148"], type=pa.string()),
            "fjc_nid": pa.array([None], type=pa.string()),
            "courtlistener_person_id": pa.array([None], type=pa.string()),
            "scdb_justice_id": pa.array([None], type=pa.string()),
            "fec_candidate_id": pa.array(["S8NY00082"], type=pa.string()),
            "npi": pa.array([None], type=pa.string()),
            "identifier_count": pa.array([3], type=pa.int64()),
            "affiliation_count": pa.array([1], type=pa.int64()),
            "icpsr_id": pa.array(["14858"], type=pa.string()),
            "fec_candidate_ids": pa.array([["H0NY16010", "S8NY00082"]], type=pa.list_(pa.string())),
            "has_multiple_fec_candidates": pa.array([True], type=pa.bool_()),
            "icpsr_ids": pa.array([["14858"]], type=pa.list_(pa.string())),
        }
    )
    organization_crosswalk = pa.table(
        {
            "org_id": pa.array(["org:0000000000000001", "org:0000000000000002"], type=pa.string()),
            "as_of": pa.array([as_of_day] * 2, type=pa.date32()),
            "canonical_name": pa.array(["Environmental Protection Agency", "Acme Corp"], type=pa.string()),
            "org_kind": pa.array(["federal_agency", "sec_registrant"], type=pa.string()),
            "parent_org_id": pa.array([None, None], type=pa.string()),
            "status": pa.array(["active", "merged"], type=pa.string()),
            "audience": pa.array(["publishable", "publishable"], type=pa.string()),
            "agency_id": pa.array(["environmental-protection-agency", None], type=pa.string()),
            "agency_code": pa.array(["EPA", None], type=pa.string()),
            "uei": pa.array([None, "V7K5K6LMN1P2"], type=pa.string()),
            "ein": pa.array([None, "410417775"], type=pa.string()),
            "sec_cik": pa.array([None, "0000066740"], type=pa.string()),
            "fec_committee_id": pa.array([None, None], type=pa.string()),
            "lda_registrant_id": pa.array([None, None], type=pa.string()),
            "lda_client_id": pa.array([None, None], type=pa.string()),
            "state": pa.array(["DC", "DE"], type=pa.string()),
            "country": pa.array(["US", "US"], type=pa.string()),
            "identifier_count": pa.array([1, 2], type=pa.int64()),
            "affiliated_person_count": pa.array([0, 0], type=pa.int64()),
            "regulations_gov_agency_codes": pa.array([["EPA", "EPA-HQ"], None], type=pa.list_(pa.string())),
        }
    )
    entity_identifiers = pa.table(
        {
            "entity_kind": pa.array(["person", "person", "person", "organization", "organization", "organization"], type=pa.string()),
            "source_system": pa.array(["bioguide", "ct_witness_appearance", "lda_lobbyist", "regulations_gov_agency", "sam", "sec"], type=pa.string()),
            "source_identifier": pa.array(["S000148", "df92b930964b5e43", "123456", "EPA", "V7K5K6LMN1P2", "0000066740"], type=pa.string()),
            "person_id": pa.array(["person:0000000000000001", "person:0000000000000001", "person:0000000000000001", None, None, None], type=pa.string()),
            "org_id": pa.array([None, None, None, "org:0000000000000001", "org:0000000000000002", "org:0000000000000002"], type=pa.string()),
            "is_primary": pa.array([True, False, False, True, True, False], type=pa.bool_()),
            "valid_from": pa.array([date(1999, 1, 3), None, None, None, None, None], type=pa.date32()),
            "valid_through": pa.array([None, None, None, None, None, None], type=pa.date32()),
            "audience": pa.array(["publishable"] * 6, type=pa.string()),
        }
    )
    entity_labels = pa.table(
        {
            "entity_id": pa.array(["person:0000000000000001", "org:0000000000000001"], type=pa.string()),
            "label_kind": pa.array(["canonical", "canonical"], type=pa.string()),
            "label": pa.array(["Schumer, Charles E.", "Environmental Protection Agency"], type=pa.string()),
            "tenure": pa.array([0, 0], type=pa.int64()),
            "entity_kind": pa.array(["person", "organization"], type=pa.string()),
            "valid_from": pa.array([None, None], type=pa.date32()),
            "valid_through": pa.array([None, None], type=pa.date32()),
        }
    )
    entity_lifecycle_events = pa.table(
        {
            "event_id": pa.array(["org:0000000000000001/renamed/1970-12-02"], type=pa.string()),
            "entity_id": pa.array(["org:0000000000000001"], type=pa.string()),
            "entity_kind": pa.array(["organization"], type=pa.string()),
            "event_kind": pa.array(["renamed"], type=pa.string()),
            "effective_on": pa.array([date(1970, 12, 2)], type=pa.date32()),
            "related_entity_id": pa.array([None], type=pa.string()),
            "evidence": pa.array(["seed:test#epa"], type=pa.string()),
        }
    )
    entity_redirects = pa.table(
        {
            "superseded_id": pa.array(["org:0000000000000002"], type=pa.string()),
            "entity_kind": pa.array(["organization"], type=pa.string()),
            "current_id": pa.array(["org:0000000000000001"], type=pa.string()),
            "reason": pa.array(["merged"], type=pa.string()),
            "since": pa.array([date(2026, 1, 1)], type=pa.date32()),
        }
    )
    entity_judgements = pa.table(
        {
            "judgement_id": pa.array(["jdg-0000000000000001", "jdg-0000000000000002"], type=pa.string()),
            "entity_kind": pa.array(["organization", "person"], type=pa.string()),
            "left_source_system": pa.array(["sam", "bioguide"], type=pa.string()),
            "left_source_identifier": pa.array(["V7K5K6LMN1P2", "S000148"], type=pa.string()),
            "right_source_system": pa.array(["sec", "lda_lobbyist"], type=pa.string()),
            "right_source_identifier": pa.array(["0000066740", "123456"], type=pa.string()),
            "judgement": pa.array(["positive", "negative"], type=pa.string()),
            "evidence_grade": pa.array(["E1", "E5"], type=pa.string()),
            "method_version": pa.array(["sam-sec@1.0", "review@1.0"], type=pa.string()),
            "actor": pa.array(["owner:test", "owner:test"], type=pa.string()),
            "created_at": pa.array([now_ts] * 2, type=pa.timestamp("us", tz="UTC")),
            "retracted_at": pa.array([None, None], type=pa.timestamp("us", tz="UTC")),
            "rationale": pa.array(["Exact SEC-SAM match", "Distinct individuals"], type=pa.string()),
            "audience": pa.array(["publishable", "internal_evidence_only"], type=pa.string()),
        }
    )
    rev = pp.seed_revision(release_id)
    if multi_part_relationships:
        # Three publishable edges across two relationship_type partitions (including two
        # committee_member rows with distinct objects so small shard_max_bytes splits into
        # shard_bucket=00 and shard_bucket=01 while keeping unique composite partition_values).
        rel_keys = [
            "bioguide:S000148|committee_member|regulations_gov_agency:EPA",
            "bioguide:S000148|committee_member|sam:V7K5K6LMN1P2",
            "sam:V7K5K6LMN1P2|ultimate_parent|regulations_gov_agency:EPA",
        ]
        rel_types = ["committee_member", "committee_member", "ultimate_parent"]
        subj_kinds = ["person", "person", "organization"]
        subj_sys = ["bioguide", "bioguide", "sam"]
        subj_ids = ["S000148", "S000148", "V7K5K6LMN1P2"]
        subj_eids = ["person:0000000000000001", "person:0000000000000001", "org:0000000000000002"]
        obj_kinds = ["organization", "organization", "organization"]
        obj_sys = ["regulations_gov_agency", "sam", "regulations_gov_agency"]
        obj_ids = ["EPA", "V7K5K6LMN1P2", "EPA"]
        obj_eids = ["org:0000000000000001", "org:0000000000000002", "org:0000000000000001"]
        role_details = ["Member", "Chair", "Wholly owned"]
        asserted_bys = ["congress:committee-assignments", "congress:committee-assignments", "sam:hierarchy"]
        locators = [
            "congress_committee_members:cmte#1",
            "congress_committee_members:cmte#2",
            "sam_entities:parent#1",
        ]
    else:
        rel_keys = ["bioguide:S000148|committee_member|regulations_gov_agency:EPA"]
        rel_types = ["committee_member"]
        subj_kinds = ["person"]
        subj_sys = ["bioguide"]
        subj_ids = ["S000148"]
        subj_eids = ["person:0000000000000001"]
        obj_kinds = ["organization"]
        obj_sys = ["regulations_gov_agency"]
        obj_ids = ["EPA"]
        obj_eids = ["org:0000000000000001"]
        role_details = ["Member"]
        asserted_bys = ["congress:committee-assignments"]
        locators = ["congress_committee_members:cmte#1"]

    n_rels = len(rel_keys)
    pr_cols: dict[str, pa.Array] = {
        "relationship_key": pa.array(rel_keys, type=pa.string()),
        "as_of": pa.array([as_of_day] * n_rels, type=pa.date32()),
        "relationship_type": pa.array(rel_types, type=pa.string()),
        "subject_kind": pa.array(subj_kinds, type=pa.string()),
        "subject_system": pa.array(subj_sys, type=pa.string()),
        "subject_identifier": pa.array(subj_ids, type=pa.string()),
        "subject_entity_id": pa.array(subj_eids, type=pa.string()),
        "object_kind": pa.array(obj_kinds, type=pa.string()),
        "object_system": pa.array(obj_sys, type=pa.string()),
        "object_identifier": pa.array(obj_ids, type=pa.string()),
        "object_entity_id": pa.array(obj_eids, type=pa.string()),
        "role_detail": pa.array(role_details, type=pa.string()),
        "valid_from": pa.array([date(2025, 1, 3)] * n_rels, type=pa.date32()),
        "valid_through": pa.array([None] * n_rels, type=pa.date32()),
        "is_current": pa.array([True] * n_rels, type=pa.bool_()),
        "assumed_open": pa.array([False] * n_rels, type=pa.bool_()),
        "asserted_by": pa.array(asserted_bys, type=pa.string()),
        "episode_count": pa.array([1] * n_rels, type=pa.int64()),
        "date_precision": pa.array(["exact_day"] * n_rels, type=pa.string()),
    }
    if rev is not None and 54 <= rev <= 68:
        pr_cols["episode_evidence"] = pa.array(
            [
                "\x1f".join(["2025-01-03", "", "exact_day", "publisher_stated", ab, loc])
                for ab, loc in zip(asserted_bys, locators, strict=True)
            ],
            type=pa.string(),
        )
    pr_cols["conflict"] = pa.array([False] * n_rels, type=pa.bool_())
    pr_cols["audience"] = pa.array(["publishable"] * n_rels, type=pa.string())
    pr_cols["observation_span_mismatch"] = pa.array([False] * n_rels, type=pa.bool_())
    projected_relationships = pa.table(pr_cols)
    relationship_episodes = pa.table(
        {
            "relationship_key": pa.array(rel_keys, type=pa.string()),
            "asserted_by": pa.array(asserted_bys, type=pa.string()),
            "episode_ordinal": pa.array([1] * n_rels, type=pa.int64()),
            "as_of": pa.array([as_of_day] * n_rels, type=pa.date32()),
            "relationship_type": pa.array(rel_types, type=pa.string()),
            "subject_kind": pa.array(subj_kinds, type=pa.string()),
            "subject_system": pa.array(subj_sys, type=pa.string()),
            "subject_identifier": pa.array(subj_ids, type=pa.string()),
            "subject_entity_id": pa.array(subj_eids, type=pa.string()),
            "object_kind": pa.array(obj_kinds, type=pa.string()),
            "object_system": pa.array(obj_sys, type=pa.string()),
            "object_identifier": pa.array(obj_ids, type=pa.string()),
            "object_entity_id": pa.array(obj_eids, type=pa.string()),
            "role_detail": pa.array(role_details, type=pa.string()),
            "valid_from": pa.array([date(2025, 1, 3)] * n_rels, type=pa.date32()),
            "valid_through": pa.array([None] * n_rels, type=pa.date32()),
            "end_kind": pa.array(["open_as_of"] * n_rels, type=pa.string()),
            "date_precision": pa.array(["exact_day"] * n_rels, type=pa.string()),
            "date_basis": pa.array(["publisher_stated"] * n_rels, type=pa.string()),
            "observed_at": pa.array([as_of_day] * n_rels, type=pa.date32()),
            "evidence_locator": pa.array(locators, type=pa.string()),
            "audience": pa.array(["publishable"] * n_rels, type=pa.string()),
        }
    )
    witness_appearance_decisions = pa.table(
        {
            "decision_event_id": pa.array(["evt-0001"], type=pa.string()),
            "as_of": pa.array([as_of_day], type=pa.date32()),
            "decision": pa.array(["accepted"], type=pa.string()),
            "rule": pa.array(["owner-witness-publication@2026-12-06"], type=pa.string()),
            "witness_key": pa.array(["df92b930964b5e43"], type=pa.string()),
            "witness_key_status": pa.array(["live"], type=pa.string()),
            "witness_key_current": pa.array(["df92b930964b5e43"], type=pa.string()),
            "lda_lobbyist_id": pa.array(["123456"], type=pa.string()),
            "occasion": pa.array(["119-senate-test"], type=pa.string()),
            "appearance_source": pa.array(["senate"], type=pa.string()),
            "meeting_event_id": pa.array([1001], type=pa.int64()),
            "chamber": pa.array(["senate"], type=pa.string()),
            "house_event_id": pa.array([None], type=pa.int64()),
            "ct_person_key_display": pa.array(["aaaaaaaaaaaaaaaa"], type=pa.string()),
            "queue_id": pa.array(["rq-0000000000000001"], type=pa.string()),
            "disposition": pa.array(["closed"], type=pa.string()),
            "ruling": pa.array(["ratified"], type=pa.string()),
            "audience": pa.array(["publishable"], type=pa.string()),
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
        "government_units": government_units,
        "government_unit_codes": government_unit_codes,
        "government_unit_events": government_unit_events,
        "relationship_episodes": relationship_episodes,
    }

    versions = []
    for spec in pp.publication_tables(release_id):
        dest = data_dir / "tables" / spec.layer / spec.source_filename
        digest = _write_src_table(dest, table_map[spec.name])
        versions.append({"dataset": spec.dataset_key, "reference": {"value": {"sha256": digest}}})

    ddk_doc = {"releases": [{"id": release_id}], "versions": versions}
    ddk_path = cat_dir / "catalog.ddk.json"
    ddk_path.write_text(json.dumps(ddk_doc), encoding="utf-8")
    lock_doc = {
        "releaseId": release_id,
        "extensions": {
            "urn:ddk:catalog:output-set": [
                {"path": "catalog.ddk.json", "sha256": _sha256_file(ddk_path), "role": "catalog"}
            ]
        },
    }
    (cat_dir / "catalog.lock.json").write_text(json.dumps(lock_doc), encoding="utf-8")

    export_dir = root / "public-export"
    manifest = pp.export_public_release(
        cat_dir,
        export_dir,
        data_dir=data_dir,
        base_url=f"{public_base_url.rstrip('/')}/spicyentities",
        published_at="2026-12-22T07:22:14Z",
        r2_bucket=r2_bucket,
        emit_v2=emit_v2,
        emit_legacy_v1=emit_legacy_v1,
        shard_max_bytes=shard_max_bytes,
        emit_graph_artifacts=emit_graph_artifacts,
    )
    return export_dir, manifest


def test_v68_sidecar_arrays_iceberg_leaf_field_ids_and_relationship_episodes(tmp_path: Path) -> None:
    """Wave 2B: v68 array ODCS conversion, Iceberg list element-id leaf mapping, and relationship_episodes gating."""
    export_dir, manifest = _build_realistic_v68_16_table_export(tmp_path)
    pub = ds.validate_publication_manifest(manifest, public_dir=export_dir)
    out_dir = tmp_path / "sidecar-v68"

    # 1. Verify ODCS array conversion sets physicalType='list<utf8>' and items.physicalType='utf8'
    contracts = ds.load_public_odcs_contracts(release_id=pub.release_id)
    pcw_props = {p["name"]: p for p in contracts["person_crosswalk"]["schema"][0]["properties"]}
    assert pcw_props["fec_candidate_ids"]["logicalType"] == "array"
    assert pcw_props["fec_candidate_ids"]["physicalType"] == "list<utf8>"
    assert pcw_props["fec_candidate_ids"]["items"]["physicalType"] == "utf8"
    assert pcw_props["icpsr_ids"]["physicalType"] == "list<utf8>"
    assert pcw_props["icpsr_ids"]["items"]["physicalType"] == "utf8"
    ocw_props = {p["name"]: p for p in contracts["organization_crosswalk"]["schema"][0]["properties"]}
    assert ocw_props["regulations_gov_agency_codes"]["logicalType"] == "array"
    assert ocw_props["regulations_gov_agency_codes"]["physicalType"] == "list<utf8>"
    assert ocw_props["regulations_gov_agency_codes"]["items"]["physicalType"] == "utf8"

    # 2. Build full 16-table sidecar bundle with schema parity check enabled
    sidecar = ds.build_sidecar_bundle(
        pub,
        output_dir=out_dir / "catalog",
        bundle_dir=out_dir,
        bucket="spicy-regs",
        verify_schema_parity=True,
    )
    pointer = json.loads((out_dir / "current.json").read_bytes())
    assert len(pointer["iceberg_snapshots"]) == 16
    assert len(sidecar.iceberg_avro_artifacts) == 32

    # 3. Verify catalog.ddk.json: 16 hosted + 13 L1 = 29 datasets, 67 relationships, 43 derivations, array items disclosed
    cat = json.loads((out_dir / "catalog" / "catalog.ddk.json").read_bytes())
    assert len(cat["datasets"]) == 29
    assert len(cat["representations"]) == 16
    assert len(cat["relationships"]) == 67
    ds_by_alias = {d["alias"]: d for d in cat["datasets"]}
    assert "relationship-episodes" in ds_by_alias
    ds_defs = cat["extensions"]["urn:ddk:catalog:assembly"]["datasetDefinitions"]
    cat_pcw_props = {p["name"]: p for p in ds_defs["person-crosswalk"]["properties"]}
    assert cat_pcw_props["fec_candidate_ids"]["items"]["physicalType"] == "utf8"
    assert cat_pcw_props["icpsr_ids"]["items"]["physicalType"] == "utf8"
    cat_ocw_props = {p["name"]: p for p in ds_defs["organization-crosswalk"]["properties"]}
    assert cat_ocw_props["regulations_gov_agency_codes"]["items"]["physicalType"] == "utf8"
    pe_exts = cat["extensions"]["urn:ddk:catalog:assembly"]["projectExtensions"][0]["extensions"]
    assert len(pe_exts[ds.DERIVATIONS_EXT]) == 43
    assert any(e["dataset"] == "relationship-episodes" for e in pe_exts[ds.LOOKUP_KEYS_EXT])

    # 4. Verify exact Iceberg v2 field IDs (17/18/19/20/21 on person_crosswalk, 20/21 on organization_crosswalk, etc.)
    #    AND verify Avro manifest column stats map strictly to leaf field IDs (NEVER container list IDs 17 or 20!).
    rel_prefix = pointer["release_id"][:16]

    def _inspect_table_iceberg(tname: str) -> tuple[dict[str, Any], dict[str, Any]]:
        meta_doc = json.loads((out_dir / "iceberg" / tname / "metadata" / f"{rel_prefix}.metadata.json").read_bytes())
        man_bytes = (out_dir / "iceberg" / tname / "metadata" / f"manifest-{rel_prefix}.avro").read_bytes()
        dfs = ds.decode_iceberg_manifest_data_files(man_bytes)
        assert len(dfs) == 1
        return meta_doc, dfs[0]

    pcw_meta, pcw_df = _inspect_table_iceberg("person_crosswalk")
    assert pcw_meta["last-column-id"] == 21
    pcw_fields = {f["name"]: f for f in pcw_meta["schemas"][0]["fields"]}
    assert pcw_fields["fec_candidate_ids"]["id"] == 17
    assert pcw_fields["fec_candidate_ids"]["type"]["element-id"] == 18
    assert pcw_fields["has_multiple_fec_candidates"]["id"] == 19
    assert pcw_fields["icpsr_ids"]["id"] == 20
    assert pcw_fields["icpsr_ids"]["type"]["element-id"] == 21
    expected_pcw_leaf_ids = set(range(1, 17)) | {18, 19, 21}
    assert set(pcw_df["column_sizes"]) == expected_pcw_leaf_ids
    assert set(pcw_df["value_counts"]) == expected_pcw_leaf_ids
    assert 17 not in pcw_df["column_sizes"] and 20 not in pcw_df["column_sizes"]

    ocw_meta, ocw_df = _inspect_table_iceberg("organization_crosswalk")
    assert ocw_meta["last-column-id"] == 21
    ocw_fields = {f["name"]: f for f in ocw_meta["schemas"][0]["fields"]}
    assert ocw_fields["regulations_gov_agency_codes"]["id"] == 20
    assert ocw_fields["regulations_gov_agency_codes"]["type"]["element-id"] == 21
    expected_ocw_leaf_ids = set(range(1, 20)) | {21}
    assert set(ocw_df["column_sizes"]) == expected_ocw_leaf_ids
    assert 20 not in ocw_df["column_sizes"]

    pr_meta, pr_df = _inspect_table_iceberg("projected_relationships")
    pr_field_ids = {f["name"]: f["id"] for f in pr_meta["schemas"][0]["fields"]}
    assert pr_field_ids["episode_evidence"] == 20
    assert pr_meta["last-column-id"] == 23
    assert pr_field_ids["observation_span_mismatch"] == 23
    assert set(pr_df["column_sizes"]) == set(range(1, 24))

    ei_meta, ei_df = _inspect_table_iceberg("entity_identifiers")
    assert ei_meta["last-column-id"] == 9
    assert {f["name"]: f["id"] for f in ei_meta["schemas"][0]["fields"]}["audience"] == 9
    assert set(ei_df["column_sizes"]) == set(range(1, 10))

    ep_meta, ep_df = _inspect_table_iceberg("relationship_episodes")
    assert ep_meta["last-column-id"] == 22
    assert set(ep_df["column_sizes"]) == set(range(1, 23))

    # 5. Offline bundle verifier passes cleanly on all 16 tables / 32 Avro files
    ver = ds.verify_local_bundle(out_dir)
    assert ver["verified"] is True
    assert ver["tables"] == 16
    assert ver["catalog_datasets"] == 29
    assert ver["iceberg_avro_checked"] == 32


def test_v69_sidecar_retires_episode_evidence_while_preserving_v54_to_v68_historical_parity(tmp_path: Path) -> None:
    """Immutable seed-v54..seed-v68 retain historical episode_evidence parity; seed-v69+ retires it (22 cols)."""
    # 1. Revision-scoped ODCS contract column check across historical and retired revisions
    c53 = [p["name"] for p in ds.load_public_odcs_contracts(release_id="urn:spicyentities:release:seed-v53:abcdef123456")["projected_relationships"]["schema"][0]["properties"]]
    c54 = [p["name"] for p in ds.load_public_odcs_contracts(release_id="urn:spicyentities:release:seed-v54:abcdef123456")["projected_relationships"]["schema"][0]["properties"]]
    c68 = [p["name"] for p in ds.load_public_odcs_contracts(release_id="urn:spicyentities:release:seed-v68:abcdef123456")["projected_relationships"]["schema"][0]["properties"]]
    c69 = [p["name"] for p in ds.load_public_odcs_contracts(release_id="urn:spicyentities:release:seed-v69:abcdef123456")["projected_relationships"]["schema"][0]["properties"]]
    c_unversioned = [p["name"] for p in ds.load_public_odcs_contracts(release_id="")["projected_relationships"]["schema"][0]["properties"]]

    assert len(c53) == 20 and "date_precision" not in c53 and "episode_evidence" not in c53
    assert len(c54) == 22 and c54[c54.index("date_precision") + 1] == "episode_evidence"
    assert len(c68) == 23 and c68[c68.index("date_precision") + 1] == "episode_evidence" and c68[-1] == "observation_span_mismatch"
    assert len(c69) == 22 and "episode_evidence" not in c69 and c69[-1] == "observation_span_mismatch"
    assert c_unversioned == c69

    # 2. Full seed-v69 16-table sidecar build passes strict schema parity with 22 cols (last-column-id == 22)
    export_dir, manifest = _build_realistic_v68_16_table_export(
        tmp_path / "v69",
        release_id="urn:spicyentities:release:seed-v69:abcdef123456",
    )
    pub = ds.validate_publication_manifest(manifest, public_dir=export_dir)
    out_dir = tmp_path / "sidecar-v69"
    sidecar = ds.build_sidecar_bundle(
        pub,
        output_dir=out_dir / "catalog",
        bundle_dir=out_dir,
        bucket="spicy-regs",
        verify_schema_parity=True,
    )
    pointer = json.loads((out_dir / "current.json").read_bytes())
    rel_prefix = pointer["release_id"][:16]
    pr_meta = json.loads((out_dir / "iceberg" / "projected_relationships" / "metadata" / f"{rel_prefix}.metadata.json").read_bytes())
    pr_man = (out_dir / "iceberg" / "projected_relationships" / "metadata" / f"manifest-{rel_prefix}.avro").read_bytes()
    pr_df = ds.decode_iceberg_manifest_data_files(pr_man)[0]
    pr_field_ids = {f["name"]: f["id"] for f in pr_meta["schemas"][0]["fields"]}
    assert "episode_evidence" not in pr_field_ids
    assert pr_meta["last-column-id"] == 22
    assert pr_field_ids["observation_span_mismatch"] == 22
    assert set(pr_df["column_sizes"]) == set(range(1, 23))
    assert ds.verify_local_bundle(out_dir)["verified"] is True
    assert ds.audit_sidecar_bundle(sidecar)["passed"] is True


def test_v68_sidecar_fails_closed_on_container_list_field_id_and_bad_coverage_ledger(tmp_path: Path) -> None:
    """Wave 2B fail-closed guards: non-leaf list container field IDs in Avro manifests and bad coverageLedger entries."""
    export_dir, manifest = _build_realistic_v68_16_table_export(tmp_path)

    # 1. Fail-closed validate_publication_manifest on tampered coverageLedger
    bad_sha = deepcopy(manifest)
    bad_sha["coverageLedger"]["sha256"] = "not-a-sha"
    with pytest.raises(ds.SidecarError, match="coverageLedger has invalid sha256"):
        ds.validate_publication_manifest(bad_sha)

    bad_path = deepcopy(manifest)
    bad_path["coverageLedger"]["path"] = "releases/../evil/coverage_ledger.json"
    with pytest.raises(ds.SidecarError, match="Invalid coverageLedger\\.path"):
        ds.validate_publication_manifest(bad_path)

    bad_url = deepcopy(manifest)
    bad_url["coverageLedger"]["url"] = "https://data.spicygov.ai/generations/coverage_ledger.json"
    with pytest.raises(ds.SidecarError, match="coverageLedger\\.url"):
        ds.validate_publication_manifest(bad_url)

    # 2. Fail-closed Avro manifest stats using container list field ID 17 instead of element-id 18
    pub = ds.validate_publication_manifest(manifest, public_dir=export_dir)
    out_dir = tmp_path / "sidecar-bad-fid"
    sidecar = ds.build_sidecar_bundle(pub, output_dir=out_dir / "catalog", bundle_dir=out_dir, bucket="spicy-regs")
    pointer = json.loads((out_dir / "current.json").read_bytes())
    rel_prefix = pointer["release_id"][:16]
    pcw_meta = json.loads((out_dir / "iceberg" / "person_crosswalk" / "metadata" / f"{rel_prefix}.metadata.json").read_bytes())
    snap_id = pcw_meta["current-snapshot-id"]
    bad_stats = ds.ParquetFooterStats(
        byte_size=manifest["tables"]["person_crosswalk"]["bytes"],
        footer_sha256="0" * 64,
        num_rows=manifest["tables"]["person_crosswalk"]["rows"],
        num_row_groups=1,
        split_offsets=(4,),
        column_sizes={1: 100, 17: 50},  # 17 is list container, NOT primitive leaf 18!
        value_counts={1: 1, 17: 2},
        null_value_counts={1: 0, 17: 0},
    )
    bad_man_bytes, _ = ds.build_iceberg_v2_manifest_and_list(
        iceberg_schema=pcw_meta["schemas"][0],
        snapshot_id=snap_id,
        data_file_url=manifest["tables"]["person_crosswalk"]["url"],
        file_size_in_bytes=manifest["tables"]["person_crosswalk"]["bytes"],
        record_count=manifest["tables"]["person_crosswalk"]["rows"],
        manifest_url=f"https://data.spicygov.ai/ddk-catalogs/spicyentities/releases/{pointer['release_id']}/iceberg/person_crosswalk/metadata/manifest-{rel_prefix}.avro",
        footer_stats=bad_stats,
    )
    bad_man_path = out_dir / "iceberg" / "person_crosswalk" / "metadata" / f"manifest-{rel_prefix}.avro"
    bad_man_path.write_bytes(bad_man_bytes)
    with pytest.raises(ds.SidecarError, match="non-leaf field ID"):
        ds.verify_local_bundle(out_dir)

    tampered_arts = tuple(
        dc_replace(a, data=bad_man_bytes, sha256=hashlib.sha256(bad_man_bytes).hexdigest())
        if (a.table_name == "person_crosswalk" and a.kind == "manifest")
        else a
        for a in sidecar.iceberg_avro_artifacts
    )
    tampered_sidecar = dc_replace(sidecar, iceberg_avro_artifacts=tampered_arts)
    with pytest.raises(ds.SidecarError, match="non-leaf/unknown field ID"):
        ds.audit_sidecar_bundle(tampered_sidecar)

    # 3. Fail-closed when Avro manifest OCF omits 'schema' metadata OR mismatches table metadata.json schema
    #    (even if container list field ID 17 is injected, audit_sidecar_bundle MUST NEVER silently bypass!)
    manifest_ocf_header = ds.inspect_avro_ocf_header(bad_man_bytes)
    manifest_avro_schema = json.loads(manifest_ocf_header["metadata"]["avro.schema"])
    # Extract raw data_file record bytes directly by re-encoding a manifest OCF without 'schema' metadata.
    bad_df_encoded = b"".join(
        [
            ds._avro_encode_long(1),  # status = ADDED
            ds._avro_encode_union(1, ds._avro_encode_long(snap_id)),
            ds._avro_encode_union(1, ds._avro_encode_long(1)),
            ds._avro_encode_union(1, ds._avro_encode_long(1)),
            ds._avro_encode_long(0),  # content = DATA
            ds._avro_encode_string(manifest["tables"]["person_crosswalk"]["url"]),
            ds._avro_encode_string("PARQUET"),
            ds._avro_encode_long(manifest["tables"]["person_crosswalk"]["rows"]),
            ds._avro_encode_long(manifest["tables"]["person_crosswalk"]["bytes"]),
            ds._encode_optional_int_long_map({1: 100, 17: 50}),  # container ID 17!
            ds._encode_optional_int_long_map({1: 1, 17: 2}),
            ds._encode_optional_int_long_map({1: 0, 17: 0}),
            ds._encode_optional_long_array((4,)),
        ]
    )
    missing_schema_man_bytes = ds._avro_encode_ocf(
        manifest_avro_schema,
        [bad_df_encoded],
        extra_meta={"schema-id": "0", "partition-spec": "[]", "partition-spec-id": "0", "format-version": "2", "content": "data"},
    )
    bad_man_path.write_bytes(missing_schema_man_bytes)
    with pytest.raises(ds.SidecarError, match="missing required OCF 'schema' metadata"):
        ds.verify_local_bundle(out_dir)

    missing_schema_arts = tuple(
        dc_replace(a, data=missing_schema_man_bytes, sha256=hashlib.sha256(missing_schema_man_bytes).hexdigest())
        if (a.table_name == "person_crosswalk" and a.kind == "manifest")
        else a
        for a in sidecar.iceberg_avro_artifacts
    )
    with pytest.raises(ds.SidecarError) as exc_missing_schema:
        ds.audit_sidecar_bundle(dc_replace(sidecar, iceberg_avro_artifacts=missing_schema_arts))
    msg_missing = str(exc_missing_schema.value)
    assert "missing required OCF 'schema' metadata" in msg_missing
    assert "non-leaf/unknown field ID(s): [17]" in msg_missing

    mismatched_schema = deepcopy(pcw_meta["schemas"][0])
    mismatched_schema["schema-id"] = 99
    mismatched_man_bytes, _ = ds.build_iceberg_v2_manifest_and_list(
        iceberg_schema=mismatched_schema,
        snapshot_id=snap_id,
        data_file_url=manifest["tables"]["person_crosswalk"]["url"],
        file_size_in_bytes=manifest["tables"]["person_crosswalk"]["bytes"],
        record_count=manifest["tables"]["person_crosswalk"]["rows"],
        manifest_url=f"https://data.spicygov.ai/ddk-catalogs/spicyentities/releases/{pointer['release_id']}/iceberg/person_crosswalk/metadata/manifest-{rel_prefix}.avro",
        footer_stats=None,
    )
    bad_man_path.write_bytes(mismatched_man_bytes)
    with pytest.raises(ds.SidecarError, match="disagrees with table metadata\\.json schema"):
        ds.verify_local_bundle(out_dir)

    mismatched_arts = tuple(
        dc_replace(a, data=mismatched_man_bytes, sha256=hashlib.sha256(mismatched_man_bytes).hexdigest())
        if (a.table_name == "person_crosswalk" and a.kind == "manifest")
        else a
        for a in sidecar.iceberg_avro_artifacts
    )
    with pytest.raises(ds.SidecarError, match="disagrees with table metadata\\.json schema"):
        ds.audit_sidecar_bundle(dc_replace(sidecar, iceberg_avro_artifacts=mismatched_arts))

    # 4. Fail-closed leaf column count mismatch in _read_parquet_footer_stats (default strict_column_count=True)
    #    and safe omission (never positional misassignment) when strict_column_count=False.
    pcw_local = export_dir / manifest["tables"]["person_crosswalk"]["path"]
    with pytest.raises(ds.SidecarError, match="leaf column\\(s\\), expected"):
        ds._read_parquet_footer_stats(
            local_path=pcw_local,
            storage=None,
            remote_key="spicyentities/releases/test/person_crosswalk.parquet",
            expected_size=pcw_local.stat().st_size,
            leaf_field_ids=(1, 2, 3),  # wrong count vs 19 leaf columns!
        )
    non_strict_stats = ds._read_parquet_footer_stats(
        local_path=pcw_local,
        storage=None,
        remote_key="spicyentities/releases/test/person_crosswalk.parquet",
        expected_size=pcw_local.stat().st_size,
        leaf_field_ids=(1, 2, 3),
        strict_column_count=False,
    )
    assert non_strict_stats.column_sizes == {}
    assert non_strict_stats.value_counts == {}
    assert non_strict_stats.null_value_counts == {}


@pytest.mark.ddk_integration("DDK_DOCSPEC_BINARY")
def test_v68_sidecar_real_docspec_recipe_gate(tmp_path: Path) -> None:
    """Real DocSpec integration: verify seed-v30, historical seed-v68, and seed-v69 sidecar bundles pass DocSpec SQL recipe gate."""
    docspec_bin = Path(os.environ["DDK_DOCSPEC_BINARY"])
    for label, builder, kwargs, expected_tables in (
        ("v30", _build_realistic_12_table_export, {}, 12),
        ("v68", _build_realistic_v68_16_table_export, {}, 16),
        ("v69", _build_realistic_v68_16_table_export, {"release_id": "urn:spicyentities:release:seed-v69:abcdef123456"}, 16),
    ):
        export_dir, manifest = builder(tmp_path / label, **kwargs)
        pub = ds.validate_publication_manifest(manifest, public_dir=export_dir)
        out_dir = tmp_path / f"sidecar-{label}"
        sidecar = ds.build_sidecar_bundle(
            pub,
            output_dir=out_dir / "catalog",
            bundle_dir=out_dir,
            bucket="spicy-regs",
            docspec=docspec_bin,
            require_docspec_recipe_gate=True,
            verify_schema_parity=True,
        )
        audit = ds.audit_sidecar_bundle(sidecar)
        assert audit["passed"] is True
        assert audit["tables"] == expected_tables
        assert len(sidecar.iceberg_avro_artifacts) == expected_tables * 2
        ver = ds.verify_local_bundle(out_dir)
        assert ver["verified"] is True
        assert ver["tables"] == expected_tables


def test_iceberg_v2_avro_schemas_and_name_mapping_guards(tmp_path: Path) -> None:
    """ss-olop: verify Iceberg v2 partitions (507/508), split_offsets (132/133), and name-mapping guards fail closed."""
    export_dir, manifest = _build_realistic_v68_16_table_export(tmp_path)
    pub = ds.validate_publication_manifest(manifest, public_dir=export_dir)
    out_dir = tmp_path / "sidecar-guards"
    sidecar = ds.build_sidecar_bundle(
        pub,
        output_dir=out_dir / "catalog",
        bundle_dir=out_dir,
        bucket="spicy-regs",
        verify_schema_parity=True,
    )
    pointer = json.loads((out_dir / "current.json").read_bytes())
    rel_prefix = pointer["release_id"][:16]

    # 1. Verify every table's manifest_list, manifest, and metadata.json carry the required Iceberg v2 constructs
    for snap in pointer["iceberg_snapshots"]:
        tname = snap["table_name"]
        meta_path = out_dir / "iceberg" / tname / "metadata" / f"{rel_prefix}.metadata.json"
        man_path = out_dir / "iceberg" / tname / "metadata" / f"manifest-{rel_prefix}.avro"
        ml_path = out_dir / "iceberg" / tname / "metadata" / f"snap-{rel_prefix}.avro"

        meta_doc = json.loads(meta_path.read_bytes())
        raw_nm = meta_doc["properties"]["schema.name-mapping.default"]
        parsed_nm = json.loads(raw_nm)
        assert parsed_nm == ds._build_iceberg_name_mapping(meta_doc["schemas"][0])

        ml_ocf = ds.inspect_avro_ocf_header(ml_path.read_bytes())
        ml_fields = {f["name"]: f for f in ml_ocf["schema"]["fields"]}
        assert ml_fields["partitions"]["field-id"] == 507
        assert ml_fields["partitions"]["default"] is None
        part_arr = [b for b in ml_fields["partitions"]["type"] if b != "null"][0]
        assert part_arr["type"] == "array"
        assert part_arr["element-id"] == 508
        r508_fields = {f["name"]: f["field-id"] for f in part_arr["items"]["fields"]}
        assert r508_fields == {"contains_null": 509, "contains_nan": 518, "lower_bound": 510, "upper_bound": 511}

        ml_entries = ds.decode_iceberg_manifest_list(ml_path.read_bytes())
        assert len(ml_entries) == 1
        assert ml_entries[0]["partitions"] == []
        assert ml_entries[0]["manifest_length"] == man_path.stat().st_size

        man_ocf = ds.inspect_avro_ocf_header(man_path.read_bytes())
        df_fields = {f["name"]: f for f in man_ocf["schema"]["fields"][-1]["type"]["fields"]}
        assert df_fields["split_offsets"]["field-id"] == 132
        split_arr = [b for b in df_fields["split_offsets"]["type"] if b != "null"][0]
        assert split_arr["element-id"] == 133

    # 2. Fail closed if manifest_list omits partitions (field-id 507)
    pcw_ml_art = next(a for a in sidecar.iceberg_avro_artifacts if a.table_name == "person_crosswalk" and a.kind == "manifest_list")
    pcw_ml_ocf = ds.inspect_avro_ocf_header(pcw_ml_art.data)
    ml_schema_no_507 = deepcopy(pcw_ml_ocf["schema"])
    ml_schema_no_507["fields"] = [f for f in ml_schema_no_507["fields"] if f.get("field-id") != 507]
    # Trim the 2-byte partitions empty-array suffix from the single manifest_list record block
    ml_rec_no_507 = pcw_ml_ocf["blocks"][0][:-2]
    bad_ml_bytes = ds._avro_encode_ocf(
        ml_schema_no_507,
        [ml_rec_no_507],
        extra_meta={k: v for k, v in pcw_ml_ocf["metadata"].items() if not k.startswith("avro.")},
    )
    bad_ml_arts = tuple(
        dc_replace(a, data=bad_ml_bytes, sha256=hashlib.sha256(bad_ml_bytes).hexdigest())
        if (a.table_name == "person_crosswalk" and a.kind == "manifest_list")
        else a
        for a in sidecar.iceberg_avro_artifacts
    )
    with pytest.raises(ds.SidecarError, match="missing optional partitions field \\(field-id 507\\)"):
        ds.audit_sidecar_bundle(dc_replace(sidecar, iceberg_avro_artifacts=bad_ml_arts))

    ml_disk = out_dir / "iceberg" / "person_crosswalk" / "metadata" / f"snap-{rel_prefix}.avro"
    orig_ml_disk = ml_disk.read_bytes()
    ml_disk.write_bytes(bad_ml_bytes)
    with pytest.raises(ds.SidecarError, match="missing optional partitions field \\(field-id 507\\)"):
        ds.verify_local_bundle(out_dir)
    ml_disk.write_bytes(orig_ml_disk)

    # 3. Fail closed if manifest omits split_offsets element-id 133
    pcw_man_art = next(a for a in sidecar.iceberg_avro_artifacts if a.table_name == "person_crosswalk" and a.kind == "manifest")
    pcw_man_ocf = ds.inspect_avro_ocf_header(pcw_man_art.data)
    man_schema_no_133 = deepcopy(pcw_man_ocf["schema"])
    for f in man_schema_no_133["fields"][-1]["type"]["fields"]:
        if f.get("field-id") == 132:
            del f["type"][1]["element-id"]
    bad_man_bytes = ds._avro_encode_ocf(
        man_schema_no_133,
        pcw_man_ocf["blocks"],
        extra_meta={k: v for k, v in pcw_man_ocf["metadata"].items() if not k.startswith("avro.")},
    )
    bad_man_arts = tuple(
        dc_replace(a, data=bad_man_bytes, sha256=hashlib.sha256(bad_man_bytes).hexdigest())
        if (a.table_name == "person_crosswalk" and a.kind == "manifest")
        else a
        for a in sidecar.iceberg_avro_artifacts
    )
    with pytest.raises(ds.SidecarError, match="element-id 133"):
        ds.audit_sidecar_bundle(dc_replace(sidecar, iceberg_avro_artifacts=bad_man_arts))

    man_disk = out_dir / "iceberg" / "person_crosswalk" / "metadata" / f"manifest-{rel_prefix}.avro"
    orig_man_disk = man_disk.read_bytes()
    man_disk.write_bytes(bad_man_bytes)
    with pytest.raises(ds.SidecarError, match="element-id 133"):
        ds.verify_local_bundle(out_dir)
    man_disk.write_bytes(orig_man_disk)

    # 4. Fail closed if metadata.json omits schema.name-mapping.default (audit_sidecar_bundle + verify_local_bundle)
    meta_disk = out_dir / "iceberg" / "person_crosswalk" / "metadata" / f"{rel_prefix}.metadata.json"
    orig_meta_disk = meta_disk.read_bytes()
    bad_meta_doc = json.loads(orig_meta_disk)
    bad_meta_doc.pop("properties", None)
    bad_meta_bytes = (json.dumps(bad_meta_doc, sort_keys=True) + "\n").encode("utf-8")
    bad_snaps = tuple(
        dp.IcebergTableSnapshotSpec.from_metadata(
            bad_meta_bytes,
            metadata_location=s.metadata_location,
            table_name=s.table_name,
            include_bytes=True,
            remote_rel_key=s.remote_rel_key,
        )
        if s.table_name == "person_crosswalk"
        else s
        for s in sidecar.bundle.iceberg_snapshots
    )
    with pytest.raises(ds.SidecarError, match="schema\\.name-mapping\\.default"):
        ds.audit_sidecar_bundle(dc_replace(sidecar, bundle=dc_replace(sidecar.bundle, iceberg_snapshots=bad_snaps)))

    # Re-pin metadata_sha256 in current.json so verify_local_bundle specifically trips _validate_iceberg_name_mapping
    ptr_disk = out_dir / "current.json"
    orig_ptr_disk = ptr_disk.read_bytes()
    bad_ptr_doc = json.loads(orig_ptr_disk)
    for snap in bad_ptr_doc["iceberg_snapshots"]:
        if snap["table_name"] == "person_crosswalk":
            snap["metadata_sha256"] = hashlib.sha256(bad_meta_bytes).hexdigest()
    meta_disk.write_bytes(bad_meta_bytes)
    ptr_disk.write_bytes(json.dumps(bad_ptr_doc, sort_keys=True).encode("utf-8"))
    with pytest.raises(ds.SidecarError, match="schema\\.name-mapping\\.default"):
        ds.verify_local_bundle(out_dir)
    meta_disk.write_bytes(orig_meta_disk)
    ptr_disk.write_bytes(orig_ptr_disk)

    # 5. Fail closed on reversed nullable unions and missing default:null on split_offsets (132) & r508 fields
    reversed_split_schema = deepcopy(pcw_man_ocf["schema"])
    for f in reversed_split_schema["fields"][-1]["type"]["fields"]:
        if f.get("field-id") == 132:
            f["type"] = [f["type"][1], "null"]
    assert any("element-id 133" in v for v in ds._validate_iceberg_manifest_avro_schema(reversed_split_schema, table_name="person_crosswalk"))

    no_default_split_schema = deepcopy(pcw_man_ocf["schema"])
    for f in no_default_split_schema["fields"][-1]["type"]["fields"]:
        if f.get("field-id") == 132:
            del f["default"]
    assert any("default null" in v for v in ds._validate_iceberg_manifest_avro_schema(no_default_split_schema, table_name="person_crosswalk"))

    for nullable_r508 in ("contains_nan", "lower_bound", "upper_bound"):
        bad_r508_default = deepcopy(pcw_ml_ocf["schema"])
        part_field = next(f for f in bad_r508_default["fields"] if f.get("field-id") == 507)
        for sf in part_field["type"][1]["items"]["fields"]:
            if sf["name"] == nullable_r508:
                del sf["default"]
        assert any(
            nullable_r508 in v and "default null" in v
            for v in ds._validate_iceberg_manifest_list_avro_schema(bad_r508_default, table_name="person_crosswalk")
        )
        bad_r508_union = deepcopy(pcw_ml_ocf["schema"])
        part_field_u = next(f for f in bad_r508_union["fields"] if f.get("field-id") == 507)
        for sf in part_field_u["type"][1]["items"]["fields"]:
            if sf["name"] == nullable_r508:
                sf["type"] = [sf["type"][1], "null"]
        assert any(
            nullable_r508 in v and "invalid type" in v
            for v in ds._validate_iceberg_manifest_list_avro_schema(bad_r508_union, table_name="person_crosswalk")
        )

    # 6. Fail closed on partitions=None (instead of []) and tampered manifest_path in manifest_list
    null_part_rec = pcw_ml_ocf["blocks"][0][:-2] + ds._avro_encode_union(0)
    null_part_ml_bytes = ds._avro_encode_ocf(
        pcw_ml_ocf["schema"],
        [null_part_rec],
        extra_meta={k: v for k, v in pcw_ml_ocf["metadata"].items() if not k.startswith("avro.")},
    )
    null_part_arts = tuple(
        dc_replace(a, data=null_part_ml_bytes, sha256=hashlib.sha256(null_part_ml_bytes).hexdigest())
        if (a.table_name == "person_crosswalk" and a.kind == "manifest_list")
        else a
        for a in sidecar.iceberg_avro_artifacts
    )
    with pytest.raises(ds.SidecarError, match="partition_spec_id=0 and partitions=\\[\\]"):
        ds.audit_sidecar_bundle(dc_replace(sidecar, iceberg_avro_artifacts=null_part_arts))
    ml_disk.write_bytes(null_part_ml_bytes)
    with pytest.raises(ds.SidecarError, match="partition_spec_id=0 and partitions=\\[\\]"):
        ds.verify_local_bundle(out_dir)

    wrong_path_rec = b"".join(
        [
            ds._avro_encode_string("https://evil.example/manifest.avro"),
            ds._avro_encode_long(len(pcw_man_art.data)),
            ds._avro_encode_long(0),
            ds._avro_encode_long(0),
            ds._avro_encode_long(1),
            ds._avro_encode_long(1),
            ds._avro_encode_long(1),
            ds._avro_encode_long(1),
            ds._avro_encode_long(0),
            ds._avro_encode_long(0),
            ds._avro_encode_long(1),
            ds._avro_encode_long(0),
            ds._avro_encode_long(0),
            ds._avro_encode_union(1, ds._avro_encode_array(())),
        ]
    )
    wrong_path_ml = ds._avro_encode_ocf(
        pcw_ml_ocf["schema"],
        [wrong_path_rec],
        extra_meta={k: v for k, v in pcw_ml_ocf["metadata"].items() if not k.startswith("avro.")},
    )
    ml_disk.write_bytes(wrong_path_ml)
    with pytest.raises(ds.SidecarError, match="manifest_path"):
        ds.verify_local_bundle(out_dir)
    ml_disk.write_bytes(orig_ml_disk)


def test_decode_iceberg_manifest_list_edge_cases() -> None:
    """ss-olop: Avro wire decoding edge cases for decode_iceberg_manifest_list() and _avro_read_long()."""
    _, sample_ml = ds.build_iceberg_v2_manifest_and_list(
        iceberg_schema={"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "a", "required": True, "type": "string"}]},
        snapshot_id=77,
        data_file_url="https://data.spicygov.ai/spicyentities/releases/test/a.parquet",
        file_size_in_bytes=128,
        record_count=3,
        manifest_url="https://data.spicygov.ai/ddk-catalogs/spicyentities/releases/abc/iceberg/a/metadata/manifest.avro",
    )
    ml_schema = ds.inspect_avro_ocf_header(sample_ml)["schema"]
    base_prefix = b"".join(
        [
            ds._avro_encode_string("https://data.spicygov.ai/ddk-catalogs/spicyentities/releases/abc/manifest.avro"),
            ds._avro_encode_long(256),
            ds._avro_encode_long(1),
            ds._avro_encode_long(0),
            ds._avro_encode_long(1),
            ds._avro_encode_long(1),
            ds._avro_encode_long(77),
            ds._avro_encode_long(1),
            ds._avro_encode_long(0),
            ds._avro_encode_long(0),
            ds._avro_encode_long(3),
            ds._avro_encode_long(0),
            ds._avro_encode_long(0),
        ]
    )
    # 1. partitions = None (union branch 0)
    ocf_null = ds._avro_encode_ocf(ml_schema, [base_prefix + ds._avro_encode_union(0)])
    decoded_null = ds.decode_iceberg_manifest_list(ocf_null)
    assert len(decoded_null) == 1
    assert decoded_null[0]["partitions"] is None

    # 2. Non-empty r508 partition summaries (both positive block count and negative block count with byte-size)
    item1 = b"".join(
        [
            b"\x01",  # contains_null = True
            ds._avro_encode_union(1, b"\x00"),  # contains_nan = False
            ds._avro_encode_union(1, ds._avro_encode_bytes(b"\x01\x02")),
            ds._avro_encode_union(1, ds._avro_encode_bytes(b"\x09\x0a")),
        ]
    )
    item2 = b"".join(
        [
            b"\x00",  # contains_null = False
            ds._avro_encode_union(0),  # contains_nan = None
            ds._avro_encode_union(0),  # lower_bound = None
            ds._avro_encode_union(0),  # upper_bound = None
        ]
    )
    expected_parts = [
        {"contains_null": True, "contains_nan": False, "lower_bound": b"\x01\x02", "upper_bound": b"\x09\x0a"},
        {"contains_null": False, "contains_nan": None, "lower_bound": None, "upper_bound": None},
    ]
    ocf_pos = ds._avro_encode_ocf(
        ml_schema, [base_prefix + ds._avro_encode_union(1, ds._avro_encode_array([item1, item2]))]
    )
    assert ds.decode_iceberg_manifest_list(ocf_pos)[0]["partitions"] == expected_parts

    # Negative array block count with exact block byte size
    items_blob = item1 + item2
    neg_array_valid = ds._avro_encode_long(-2) + ds._avro_encode_long(len(items_blob)) + items_blob + b"\x00"
    ocf_neg_ok = ds._avro_encode_ocf(ml_schema, [base_prefix + ds._avro_encode_union(1, neg_array_valid)])
    assert ds.decode_iceberg_manifest_list(ocf_neg_ok)[0]["partitions"] == expected_parts

    # Negative array block count with mismatched byte size or negative byte size fails closed
    neg_array_bad_sz = ds._avro_encode_long(-2) + ds._avro_encode_long(len(items_blob) - 1) + items_blob + b"\x00"
    with pytest.raises(ds.SidecarError, match="Avro array block consumed"):
        ds.decode_iceberg_manifest_list(
            ds._avro_encode_ocf(ml_schema, [base_prefix + ds._avro_encode_union(1, neg_array_bad_sz)])
        )
    neg_array_neg_sz = ds._avro_encode_long(-2) + ds._avro_encode_long(-5) + items_blob + b"\x00"
    with pytest.raises(ds.SidecarError, match="Malformed Avro array block byte size"):
        ds.decode_iceberg_manifest_list(
            ds._avro_encode_ocf(ml_schema, [base_prefix + ds._avro_encode_union(1, neg_array_neg_sz)])
        )

    # 3. Invalid inner union branches (u_nan, u_lo, u_hi)
    for label, bad_item in (
        ("contains_nan", b"\x00" + ds._avro_encode_union(2)),
        ("lower_bound", b"\x00" + ds._avro_encode_union(0) + ds._avro_encode_union(2)),
        ("upper_bound", b"\x00" + ds._avro_encode_union(0) + ds._avro_encode_union(0) + ds._avro_encode_union(2)),
    ):
        bad_ocf = ds._avro_encode_ocf(
            ml_schema, [base_prefix + ds._avro_encode_union(1, ds._avro_encode_array([bad_item]))]
        )
        with pytest.raises(ds.SidecarError, match=f"Invalid Avro union branch 2 for partitions\\.r508\\.{label}"):
            ds.decode_iceberg_manifest_list(bad_ocf)

    # 4. Invalid boolean wire bytes (not 0 or 1)
    bad_bool_null = b"\x02" + ds._avro_encode_union(0) + ds._avro_encode_union(0) + ds._avro_encode_union(0)
    with pytest.raises(ds.SidecarError, match="Invalid Avro boolean byte 2 for partitions\\.r508\\.contains_null"):
        ds.decode_iceberg_manifest_list(
            ds._avro_encode_ocf(ml_schema, [base_prefix + ds._avro_encode_union(1, ds._avro_encode_array([bad_bool_null]))])
        )
    bad_bool_nan = b"\x00" + ds._avro_encode_union(1, b"\x02") + ds._avro_encode_union(0) + ds._avro_encode_union(0)
    with pytest.raises(ds.SidecarError, match="Invalid Avro boolean byte 2 for partitions\\.r508\\.contains_nan"):
        ds.decode_iceberg_manifest_list(
            ds._avro_encode_ocf(ml_schema, [base_prefix + ds._avro_encode_union(1, ds._avro_encode_array([bad_bool_nan]))])
        )

    # 5. Truncated varint & overflowing varint raise SidecarError (never IndexError)
    with pytest.raises(ds.SidecarError, match="Truncated Avro varint"):
        ds._avro_read_long(memoryview(b"\x80"), 0)
    with pytest.raises(ds.SidecarError, match="Truncated Avro varint"):
        ds._avro_read_long(memoryview(b""), 0)
    with pytest.raises(ds.SidecarError, match="Avro varint overflow"):
        ds._avro_read_long(memoryview(b"\x80" * 10 + b"\x00"), 0)
    with pytest.raises(ds.SidecarError, match="Avro varint overflow"):
        ds._avro_read_long(memoryview(b"\x80" * 9 + b"\x02"), 0)

    # 6. OCF record_count mismatch fails closed
    valid_rec = base_prefix + ds._avro_encode_union(0)
    schema_bytes = ds.json_dumps(ml_schema, sort_keys=True).encode("utf-8")
    meta = {"avro.codec": b"null", "avro.schema": schema_bytes}
    sync = hashlib.sha256(schema_bytes + valid_rec).digest()[:16]
    # Header claims 2 records in block, but block payload holds only 1 record
    bad_count_ocf = (
        b"Obj\x01"
        + ds._avro_encode_map(meta)
        + sync
        + ds._avro_encode_long(2)
        + ds._avro_encode_long(len(valid_rec))
        + valid_rec
        + sync
    )
    with pytest.raises(ds.SidecarError, match="OCF header declared 2"):
        ds.decode_iceberg_manifest_list(bad_count_ocf)


def test_iceberg_name_mapping_build_and_validate_edge_cases() -> None:
    """ss-olop: strict _build_iceberg_name_mapping() and _validate_iceberg_name_mapping() edge cases."""
    complex_schema = {
        "type": "struct",
        "schema-id": 0,
        "fields": [
            {"id": 1, "name": "id", "required": True, "type": "string"},
            {
                "id": 2,
                "name": "meta",
                "required": False,
                "type": {
                    "type": "struct",
                    "fields": [{"id": 3, "name": "source", "required": False, "type": "string"}],
                },
            },
            {
                "id": 4,
                "name": "attrs",
                "required": False,
                "type": {"type": "map", "key-id": 5, "key": "string", "value-id": 6, "value": "long"},
            },
            {
                "id": 7,
                "name": "items",
                "required": False,
                "type": {
                    "type": "list",
                    "element-id": 8,
                    "element-required": False,
                    "element": {
                        "type": "struct",
                        "fields": [{"id": 9, "name": "code", "required": True, "type": "string"}],
                    },
                },
            },
        ],
    }
    nm = ds._build_iceberg_name_mapping(complex_schema)
    assert nm == [
        {"field-id": 1, "names": ["id"]},
        {"field-id": 2, "names": ["meta"], "fields": [{"field-id": 3, "names": ["source"]}]},
        {
            "field-id": 4,
            "names": ["attrs"],
            "fields": [
                {"field-id": 5, "names": ["key"]},
                {"field-id": 6, "names": ["value"]},
            ],
        },
        {
            "field-id": 7,
            "names": ["items"],
            "fields": [
                {
                    "field-id": 8,
                    "names": ["element"],
                    "fields": [{"field-id": 9, "names": ["code"]}],
                }
            ],
        },
    ]
    ok_meta = {"properties": {"schema.name-mapping.default": json.dumps(nm, sort_keys=True)}}
    assert ds._validate_iceberg_name_mapping(ok_meta, complex_schema, table_name="t") == []

    # Duplicate IDs (top-level and nested) fail closed
    dup_top = {
        "type": "struct",
        "fields": [
            {"id": 1, "name": "a", "type": "string"},
            {"id": 1, "name": "b", "type": "string"},
        ],
    }
    with pytest.raises(ds.SidecarError, match="Duplicate Iceberg field ID 1"):
        ds._build_iceberg_name_mapping(dup_top)

    dup_nested = {
        "type": "struct",
        "fields": [
            {"id": 1, "name": "a", "type": {"type": "list", "element-id": 1, "element": "string"}},
        ],
    }
    with pytest.raises(ds.SidecarError, match="Duplicate Iceberg field ID 1"):
        ds._build_iceberg_name_mapping(dup_nested)

    # Missing nested IDs, bool ID, non-positive ID, missing name, unknown complex type all fail closed
    for bad_schema, pattern in (
        ({"type": "struct", "fields": [{"id": True, "name": "a", "type": "string"}]}, "Invalid Iceberg field ID"),
        ({"type": "struct", "fields": [{"id": 0, "name": "a", "type": "string"}]}, "Invalid Iceberg field ID"),
        ({"type": "struct", "fields": [{"id": 1, "name": "", "type": "string"}]}, "Invalid Iceberg field name"),
        ({"type": "struct", "fields": [{"id": 1, "name": "a", "type": {"type": "list", "element": "string"}}]}, "element-id"),
        ({"type": "struct", "fields": [{"id": 1, "name": "a", "type": {"type": "map", "key-id": 2, "key": "string", "value": "long"}}]}, "value-id"),
        ({"type": "struct", "fields": [{"id": 1, "name": "a", "type": {"type": "struct", "fields": [{"name": "x", "type": "string"}]}}]}, "Invalid Iceberg field ID"),
        ({"type": "struct", "fields": [{"id": 1, "name": "a", "type": {"type": "struct", "fields": [{"id": 2, "type": "string"}]}}]}, "Invalid Iceberg field name"),
        ({"type": "struct", "fields": [{"id": 1, "name": "a", "type": {"type": "decimal_custom"}}]}, "Unsupported Iceberg complex type"),
    ):
        with pytest.raises(ds.SidecarError, match=pattern):
            ds._build_iceberg_name_mapping(bad_schema)

    # JSON `true` as field-id (Python True == 1) must be rejected by _validate_iceberg_name_mapping
    simple_schema = {"type": "struct", "fields": [{"id": 1, "name": "id", "type": "string"}]}
    bool_meta = {"properties": {"schema.name-mapping.default": '[{"field-id": true, "names": ["id"]}]'}}
    violations = ds._validate_iceberg_name_mapping(bool_meta, simple_schema, table_name="t")
    assert any("boolean" in v for v in violations)


@mock_aws
def test_verify_live_sidecar_iceberg_fail_closed_guards(tmp_path: Path) -> None:
    """ss-olop: verify_live_sidecar() fails closed on missing name mapping, bad split_offsets, or corrupt/missing manifest."""
    bucket = "spicy-regs"
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)
    server, loopback = _start_s3_http_server(s3, bucket)
    base_url = "https://public.example.test"
    try:
        export_dir, _ = _build_realistic_12_table_export(
            tmp_path,
            public_base_url=base_url,
            r2_bucket=bucket,
        )
        pp.publish_export_to_r2(export_dir, client=s3, bucket=bucket, prefix="spicyentities")
        local = ds.AnonymousPublicFetcher(loopback, allow_insecure_http=True)

        class TestFetcher(ds.AnonymousPublicFetcher):
            def fetch_url(self, url, *, byte_range=None):
                assert url.startswith(base_url + "/")
                return local.fetch_url(loopback + url[len(base_url) :], byte_range=byte_range)

            def head_url(self, url):
                assert url.startswith(base_url + "/")
                return local.head_url(loopback + url[len(base_url) :])

        fetcher = TestFetcher(base_url)
        storage = ds.SidecarStorageAdapter(s3, bucket=bucket)
        receipt = ds.publish_sidecar(
            storage=storage,
            publication_url=f"{base_url}/spicyentities/publication.v1.json",
            public_base_url=base_url,
            bucket=bucket,
            fetcher=fetcher,
        )
        rid = receipt["release_id"]
        rel16 = rid[:16]
        live_ok = ds.verify_live_sidecar(public_base_url=base_url, bucket=bucket, fetcher=fetcher, expected_release_id=rid)
        assert live_ok["verified_manifests"] == 12
        assert live_ok["verified_manifest_lists"] == 12

        ptr_key = "ddk-catalogs/spicyentities/current.json"
        ptr_raw = s3.get_object(Bucket=bucket, Key=ptr_key)["Body"].read()
        ptr_init = json.loads(ptr_raw)
        rm_key = ptr_init["release_manifest"]["remote_key"]
        rm_raw = s3.get_object(Bucket=bucket, Key=rm_key)["Body"].read()
        rm_init = json.loads(rm_raw)
        lock_key = next(a["remote_key"] for a in rm_init["catalog_artifacts"] if a["name"] == "catalog.lock.json")
        people_snap = next(s for s in rm_init["iceberg_snapshots"] if s["table_name"] == "people")
        meta_key = people_snap["remote_key"]
        ml_key = people_snap["manifest_list"].removeprefix(base_url + "/")
        man_key = f"ddk-catalogs/spicyentities/releases/{rid}/iceberg/people/metadata/manifest-{rel16}.avro"

        orig_objs = {k: s3.get_object(Bucket=bucket, Key=k)["Body"].read() for k in (man_key, ml_key, meta_key, lock_key, rm_key, ptr_key)}

        def _restore() -> None:
            for k, body in orig_objs.items():
                s3.put_object(Bucket=bucket, Key=k, Body=body)

        def _repin_catalog_artifacts(updates: dict[str, bytes]) -> None:
            rm_doc_u = json.loads(orig_objs[rm_key])
            for art in rm_doc_u["catalog_artifacts"]:
                rkey = art.get("remote_key")
                if rkey in updates:
                    body = updates[rkey]
                    art["sha256"] = hashlib.sha256(body).hexdigest()
                    art["size"] = len(body)
                    if "blake3" in art:
                        art["blake3"] = dp.blake3(body).hexdigest()
            new_rm_bytes = (ds.json_dumps(rm_doc_u) + "\n").encode("utf-8")
            ptr_doc_u = json.loads(orig_objs[ptr_key])
            ptr_doc_u["release_manifest"]["sha256"] = hashlib.sha256(new_rm_bytes).hexdigest()
            ptr_doc_u["release_manifest"]["size"] = len(new_rm_bytes)
            if "blake3" in ptr_doc_u["release_manifest"]:
                ptr_doc_u["release_manifest"]["blake3"] = dp.blake3(new_rm_bytes).hexdigest()
            for rkey, body in updates.items():
                s3.put_object(Bucket=bucket, Key=rkey, Body=body)
            s3.put_object(Bucket=bucket, Key=rm_key, Body=new_rm_bytes)
            s3.put_object(Bucket=bucket, Key=ptr_key, Body=(ds.json_dumps(ptr_doc_u) + "\n").encode("utf-8"))

        # 1. Missing split_offsets element-id 133 in live manifest-*.avro (unpinned fails integrity; re-pinned fails schema guard)
        man_ocf = ds.inspect_avro_ocf_header(orig_objs[man_key])
        bad_man_schema = deepcopy(man_ocf["schema"])
        for f in bad_man_schema["fields"][-1]["type"]["fields"]:
            if f.get("field-id") == 132:
                del f["type"][1]["element-id"]
        bad_man_bytes = ds._avro_encode_ocf(
            bad_man_schema,
            man_ocf["blocks"],
            extra_meta={k: v for k, v in man_ocf["metadata"].items() if not k.startswith("avro.")},
        )
        ml_ocf = ds.inspect_avro_ocf_header(orig_objs[ml_key])
        ml_entry = ds.decode_iceberg_manifest_list(orig_objs[ml_key])[0]
        updated_ml_rec = b"".join(
            [
                ds._avro_encode_string(ml_entry["manifest_path"]),
                ds._avro_encode_long(len(bad_man_bytes)),
                ds._avro_encode_long(0),
                ds._avro_encode_long(0),
                ds._avro_encode_long(1),
                ds._avro_encode_long(1),
                ds._avro_encode_long(ml_entry["added_snapshot_id"]),
                ds._avro_encode_long(1),
                ds._avro_encode_long(0),
                ds._avro_encode_long(0),
                ds._avro_encode_long(ml_entry["added_rows_count"]),
                ds._avro_encode_long(0),
                ds._avro_encode_long(0),
                ds._avro_encode_union(1, ds._avro_encode_array(())),
            ]
        )
        updated_ml_bytes = ds._avro_encode_ocf(
            ml_ocf["schema"],
            [updated_ml_rec],
            extra_meta={k: v for k, v in ml_ocf["metadata"].items() if not k.startswith("avro.")},
        )
        s3.put_object(Bucket=bucket, Key=man_key, Body=bad_man_bytes)
        s3.put_object(Bucket=bucket, Key=ml_key, Body=updated_ml_bytes)
        with pytest.raises(ds.SidecarError, match="failed integrity verification"):
            ds.verify_live_sidecar(public_base_url=base_url, bucket=bucket, fetcher=fetcher, expected_release_id=rid)
        _repin_catalog_artifacts({man_key: bad_man_bytes, ml_key: updated_ml_bytes})
        with pytest.raises(ds.SidecarError, match="element-id 133"):
            ds.verify_live_sidecar(public_base_url=base_url, bucket=bucket, fetcher=fetcher, expected_release_id=rid)
        _restore()

        # 2. Corrupt live manifest-*.avro (unpinned fails integrity; re-pinned fails manifest_length guard)
        s3.put_object(Bucket=bucket, Key=man_key, Body=b"corrupt")
        with pytest.raises(ds.SidecarError, match="failed integrity verification"):
            ds.verify_live_sidecar(public_base_url=base_url, bucket=bucket, fetcher=fetcher, expected_release_id=rid)
        _repin_catalog_artifacts({man_key: b"corrupt"})
        with pytest.raises(ds.SidecarError, match="manifest_length"):
            ds.verify_live_sidecar(public_base_url=base_url, bucket=bucket, fetcher=fetcher, expected_release_id=rid)
        _restore()

        # 3. Missing live manifest-*.avro (HTTP 404)
        s3.delete_object(Bucket=bucket, Key=man_key)
        with pytest.raises(CatalogError, match="HTTP 404"):
            ds.verify_live_sidecar(public_base_url=base_url, bucket=bucket, fetcher=fetcher, expected_release_id=rid)
        _restore()

        # 4. Live manifest_list with partitions=None fails closed (unpinned fails integrity; re-pinned fails partitions guard)
        null_ml_rec = ml_ocf["blocks"][0][:-2] + ds._avro_encode_union(0)
        null_ml_bytes = ds._avro_encode_ocf(
            ml_ocf["schema"],
            [null_ml_rec],
            extra_meta={k: v for k, v in ml_ocf["metadata"].items() if not k.startswith("avro.")},
        )
        s3.put_object(Bucket=bucket, Key=ml_key, Body=null_ml_bytes)
        with pytest.raises(ds.SidecarError, match="failed integrity verification"):
            ds.verify_live_sidecar(public_base_url=base_url, bucket=bucket, fetcher=fetcher, expected_release_id=rid)
        _repin_catalog_artifacts({ml_key: null_ml_bytes})
        with pytest.raises(ds.SidecarError, match="partition_spec_id=0 and partitions=\\[\\]"):
            ds.verify_live_sidecar(public_base_url=base_url, bucket=bucket, fetcher=fetcher, expected_release_id=rid)
        _restore()

        # 5. Live metadata.json missing schema.name-mapping.default (re-pinned so readback passes and name-mapping guard fires)
        cat_key = next(a["remote_key"] for a in rm_init["catalog_artifacts"] if a["name"] == "catalog.ddk.json")
        orig_cat = s3.get_object(Bucket=bucket, Key=cat_key)["Body"].read()

        bad_meta = json.loads(orig_objs[meta_key])
        bad_meta.pop("properties", None)
        bad_meta_bytes = (ds.json_dumps(bad_meta, sort_keys=True) + "\n").encode("utf-8")
        bad_meta_sha = hashlib.sha256(bad_meta_bytes).hexdigest()
        bad_meta_b3 = dp.blake3(bad_meta_bytes).hexdigest()

        cat_doc = json.loads(orig_cat)
        for rep in cat_doc.get("representations", ()):
            ice = rep.get("icebergSnapshot")
            if isinstance(ice, dict) and ice.get("metadataLocation") == people_snap["metadata_location"]:
                ice["metadataSha256"] = bad_meta_sha
        bad_cat_bytes = (ds.json_dumps(cat_doc) + "\n").encode("utf-8")
        bad_cat_sha = hashlib.sha256(bad_cat_bytes).hexdigest()
        bad_cat_b3 = dp.blake3(bad_cat_bytes).hexdigest()

        lock_doc = json.loads(orig_objs[lock_key])
        for entry in lock_doc.get("icebergSnapshots", ()):
            if entry.get("tableName") == "people":
                entry["metadataSha256"] = bad_meta_sha
        for out_entry in lock_doc.get("extensions", {}).get("urn:ddk:catalog:output-set", ()):
            if out_entry.get("path") == "catalog.ddk.json":
                out_entry["sha256"] = bad_cat_sha
                if "blake3" in out_entry:
                    out_entry["blake3"] = bad_cat_b3
        if isinstance(lock_doc.get("catalog"), dict) and "sha256" in lock_doc["catalog"]:
            lock_doc["catalog"]["sha256"] = bad_cat_sha
        bad_lock_bytes = (ds.json_dumps(lock_doc) + "\n").encode("utf-8")
        bad_lock_sha = hashlib.sha256(bad_lock_bytes).hexdigest()
        bad_lock_b3 = dp.blake3(bad_lock_bytes).hexdigest()

        rm_doc = json.loads(orig_objs[rm_key])
        for snap in rm_doc["iceberg_snapshots"]:
            if snap["table_name"] == "people":
                snap["metadata_sha256"] = bad_meta_sha
                if "metadata_blake3" in snap:
                    snap["metadata_blake3"] = bad_meta_b3
        for art in rm_doc["catalog_artifacts"]:
            if art.get("remote_key") == meta_key:
                art["sha256"] = bad_meta_sha
                art["size"] = len(bad_meta_bytes)
                if "blake3" in art:
                    art["blake3"] = bad_meta_b3
            elif art.get("remote_key") == cat_key:
                art["sha256"] = bad_cat_sha
                art["size"] = len(bad_cat_bytes)
                if "blake3" in art:
                    art["blake3"] = bad_cat_b3
            elif art.get("remote_key") == lock_key:
                art["sha256"] = bad_lock_sha
                art["size"] = len(bad_lock_bytes)
                if "blake3" in art:
                    art["blake3"] = bad_lock_b3
        if "lock_sha256" in rm_doc:
            rm_doc["lock_sha256"] = bad_lock_sha
        if "catalog_sha256" in rm_doc:
            rm_doc["catalog_sha256"] = bad_cat_sha
        if isinstance(rm_doc.get("catalog"), dict):
            if "lock_sha256" in rm_doc["catalog"]:
                rm_doc["catalog"]["lock_sha256"] = bad_lock_sha
            if "catalog_sha256" in rm_doc["catalog"]:
                rm_doc["catalog"]["catalog_sha256"] = bad_cat_sha
        bad_rm_bytes = (ds.json_dumps(rm_doc) + "\n").encode("utf-8")
        bad_rm_sha = hashlib.sha256(bad_rm_bytes).hexdigest()
        bad_rm_b3 = dp.blake3(bad_rm_bytes).hexdigest()

        ptr_doc = json.loads(orig_objs[ptr_key])
        if "lock_sha256" in ptr_doc:
            ptr_doc["lock_sha256"] = bad_lock_sha
        if "catalog_sha256" in ptr_doc:
            ptr_doc["catalog_sha256"] = bad_cat_sha
        ptr_doc["release_manifest"]["sha256"] = bad_rm_sha
        ptr_doc["release_manifest"]["size"] = len(bad_rm_bytes)
        if "blake3" in ptr_doc["release_manifest"]:
            ptr_doc["release_manifest"]["blake3"] = bad_rm_b3
        for snap in ptr_doc.get("iceberg_snapshots") or ():
            if snap["table_name"] == "people":
                snap["metadata_sha256"] = bad_meta_sha
                if "metadata_blake3" in snap:
                    snap["metadata_blake3"] = bad_meta_b3
        bad_ptr_bytes = (ds.json_dumps(ptr_doc) + "\n").encode("utf-8")

        s3.put_object(Bucket=bucket, Key=meta_key, Body=bad_meta_bytes)
        s3.put_object(Bucket=bucket, Key=cat_key, Body=bad_cat_bytes)
        s3.put_object(Bucket=bucket, Key=lock_key, Body=bad_lock_bytes)
        s3.put_object(Bucket=bucket, Key=rm_key, Body=bad_rm_bytes)
        s3.put_object(Bucket=bucket, Key=ptr_key, Body=bad_ptr_bytes)
        with pytest.raises(ds.SidecarError, match="schema\\.name-mapping\\.default"):
            ds.verify_live_sidecar(public_base_url=base_url, bucket=bucket, fetcher=fetcher, expected_release_id=rid)
    finally:
        server.shutdown()
        server.server_close()


def _connect_duckdb_with_iceberg(*, require_httpfs: bool = False) -> duckdb.DuckDBPyConnection:
    """Open an in-memory DuckDB connection with the local iceberg extension loaded, or skip if offline/unavailable."""
    con = duckdb.connect()
    try:
        con.execute("LOAD iceberg;")
        if require_httpfs:
            con.execute("LOAD httpfs;")
    except duckdb.Error as exc:
        con.close()
        pytest.skip(f"DuckDB iceberg/httpfs extension unavailable offline: {exc}")
    return con


def test_v68_sidecar_duckdb_iceberg_scan_and_metadata_all_16_tables(tmp_path: Path) -> None:
    """ss-olop: DuckDB iceberg_scan() and iceberg_metadata() succeed with exact rows & list values on all 16 v68 tables."""
    con = _connect_duckdb_with_iceberg(require_httpfs=False)
    try:
        export_dir, manifest = _build_realistic_v68_16_table_export(tmp_path / "local-file")
        pub = ds.validate_publication_manifest(manifest, public_dir=export_dir)
        out_dir = tmp_path / "local-file" / "sidecar"
        sidecar = ds.build_sidecar_bundle(
            pub,
            output_dir=out_dir / "catalog",
            bundle_dir=out_dir,
            bucket="spicy-regs",
            verify_schema_parity=True,
        )
        pointer = json.loads((out_dir / "current.json").read_bytes())
        rel_prefix = pointer["release_id"][:16]
        assert len(pointer["iceberg_snapshots"]) == 16

        # 1. Pure local file:// verification (requires only LOAD iceberg, no httpfs)
        file_mirror = tmp_path / "file-mirror"
        for snap in pointer["iceberg_snapshots"]:
            tname = snap["table_name"]
            ptbl = pub.tables[tname]
            assert ptbl.local_path is not None
            meta_doc = json.loads(
                (out_dir / "iceberg" / tname / "metadata" / f"{rel_prefix}.metadata.json").read_bytes()
            )
            tdir = file_mirror / tname / "metadata"
            tdir.mkdir(parents=True, exist_ok=True)
            man_path = tdir / f"manifest-{rel_prefix}.avro"
            ml_path = tdir / f"snap-{rel_prefix}.avro"
            meta_path = tdir / f"{rel_prefix}.metadata.json"

            man_bytes, ml_bytes = ds.build_iceberg_v2_manifest_and_list(
                iceberg_schema=meta_doc["schemas"][0],
                snapshot_id=meta_doc["current-snapshot-id"],
                data_file_url=ptbl.local_path.as_uri(),
                file_size_in_bytes=ptbl.size,
                record_count=ptbl.rows,
                manifest_url=man_path.as_uri(),
                footer_stats=sidecar.footer_stats_by_table.get(tname),
            )
            man_path.write_bytes(man_bytes)
            ml_path.write_bytes(ml_bytes)
            meta_doc["location"] = (file_mirror / tname).as_uri()
            meta_doc["snapshots"][0]["manifest-list"] = ml_path.as_uri()
            meta_path.write_text(json.dumps(meta_doc, sort_keys=True) + "\n", encoding="utf-8")

            md_rows = con.execute("SELECT * FROM iceberg_metadata(?)", [meta_path.as_uri()]).fetchall()
            assert len(md_rows) == 1
            scan_count = con.execute("SELECT count(*) FROM iceberg_scan(?)", [meta_path.as_uri()]).fetchone()[0]
            assert scan_count == ptbl.rows

            cols = [f["name"] for f in meta_doc["schemas"][0]["fields"]]
            quoted_cols = ", ".join(f'"{c}"' for c in cols)
            ice_hash = con.execute(f"SELECT bit_xor(hash({quoted_cols})) FROM iceberg_scan(?)", [meta_path.as_uri()]).fetchone()[0]
            pq_hash = con.execute(f"SELECT bit_xor(hash({quoted_cols})) FROM read_parquet(?)", [str(ptbl.local_path)]).fetchone()[0]
            assert ice_hash == pq_hash, f"Column value mismatch on {tname}"

            if tname == "person_crosswalk":
                pcw_lists = con.execute(
                    "SELECT fec_candidate_ids, icpsr_ids FROM iceberg_scan(?)", [meta_path.as_uri()]
                ).fetchall()
                assert pcw_lists == [(["H0NY16010", "S8NY00082"], ["14858"])]
            elif tname == "organization_crosswalk":
                ocw_lists = con.execute(
                    "SELECT org_id, regulations_gov_agency_codes FROM iceberg_scan(?) ORDER BY org_id",
                    [meta_path.as_uri()],
                ).fetchall()
                assert ocw_lists == [
                    ("org:0000000000000001", ["EPA", "EPA-HQ"]),
                    ("org:0000000000000002", None),
                ]
    finally:
        con.close()


@mock_aws
def test_v68_sidecar_duckdb_iceberg_scan_untouched_http_bundle_all_16_tables(tmp_path: Path) -> None:
    """ss-olop: DuckDB iceberg_scan() and iceberg_metadata() read untouched publish_sidecar() HTTP artifacts across all 16 tables."""
    con: duckdb.DuckDBPyConnection | None = None
    server: ThreadingHTTPServer | None = None
    try:
        con = _connect_duckdb_with_iceberg(require_httpfs=True)
        bucket = "spicy-regs"
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket=bucket)
        server, loopback = _start_s3_http_server(s3, bucket)

        export_dir, manifest = _build_realistic_v68_16_table_export(
            tmp_path / "http-live",
            public_base_url=loopback,
            r2_bucket=bucket,
        )
        # Stage exported public Parquet tables + publication.v1.json directly into loopback moto S3
        for entry in manifest["tables"].values():
            rel_path = entry["path"]
            s3.put_object(
                Bucket=bucket,
                Key=f"spicyentities/{rel_path}",
                Body=(export_dir / rel_path).read_bytes(),
                ContentType="application/vnd.apache.parquet",
            )
        s3.put_object(
            Bucket=bucket,
            Key="spicyentities/publication.v1.json",
            Body=(export_dir / "publication.v1.json").read_bytes(),
            ContentType="application/json",
        )
        fetcher = ds.AnonymousPublicFetcher(loopback, allow_insecure_http=True)
        storage = ds.SidecarStorageAdapter(s3, bucket=bucket)
        receipt = ds.publish_sidecar(
            storage=storage,
            publication_url=f"{loopback}/spicyentities/publication.v1.json",
            public_base_url=loopback,
            bucket=bucket,
            fetcher=fetcher,
            allow_insecure_http=True,
        )
        assert receipt["tables"] == 16
        assert receipt["iceberg_snapshots"] == 16

        ptr_bytes, _ = fetcher.fetch_url(f"{loopback}/ddk-catalogs/spicyentities/current.json")
        pointer = json.loads(ptr_bytes)
        assert len(pointer["iceberg_snapshots"]) == 16

        for snap in pointer["iceberg_snapshots"]:
            tname = snap["table_name"]
            meta_url = snap["metadata_location"]
            meta_bytes, _ = fetcher.fetch_url(meta_url)
            meta_doc = json.loads(meta_bytes)
            cols = [f["name"] for f in meta_doc["schemas"][0]["fields"]]
            quoted_cols = ", ".join(f'"{c}"' for c in cols)
            local_pq = export_dir / manifest["tables"][tname]["path"]

            md_rows = con.execute("SELECT * FROM iceberg_metadata(?)", [meta_url]).fetchall()
            assert len(md_rows) == 1
            cnt = con.execute("SELECT count(*) FROM iceberg_scan(?)", [meta_url]).fetchone()[0]
            assert cnt == manifest["tables"][tname]["rows"]

            ice_hash = con.execute(f"SELECT bit_xor(hash({quoted_cols})) FROM iceberg_scan(?)", [meta_url]).fetchone()[0]
            pq_hash = con.execute(f"SELECT bit_xor(hash({quoted_cols})) FROM read_parquet(?)", [str(local_pq)]).fetchone()[0]
            assert ice_hash == pq_hash, f"HTTP iceberg_scan column value mismatch on {tname}"

            if tname == "person_crosswalk":
                pcw_row = con.execute(
                    "SELECT person_id, fec_candidate_ids, has_multiple_fec_candidates, icpsr_ids FROM iceberg_scan(?)",
                    [meta_url],
                ).fetchall()
                assert pcw_row == [("person:0000000000000001", ["H0NY16010", "S8NY00082"], True, ["14858"])]
            elif tname == "organization_crosswalk":
                ocw_rows = con.execute(
                    "SELECT org_id, regulations_gov_agency_codes FROM iceberg_scan(?) ORDER BY org_id",
                    [meta_url],
                ).fetchall()
                assert ocw_rows == [
                    ("org:0000000000000001", ["EPA", "EPA-HQ"]),
                    ("org:0000000000000002", None),
                ]
    finally:
        if con is not None:
            con.close()
        if server is not None:
            server.shutdown()
            server.server_close()


@mock_aws
def test_v2_multipart_sharded_sidecar_csr_and_duckdb_iceberg_scan(tmp_path: Path) -> None:
    """Wave 1-INT E2E: export sharded publication.v2 + CSR graph artifacts, build/publish DDK sidecar with zero duplicate partition_values and zero .parquet PUTs, and scan partitioned Iceberg tables via live DuckDB 1.5.6."""
    con: duckdb.DuckDBPyConnection | None = None
    server: ThreadingHTTPServer | None = None
    try:
        con = _connect_duckdb_with_iceberg(require_httpfs=True)
        bucket = "spicy-regs"
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket=bucket)
        server, loopback = _start_s3_http_server(s3, bucket)

        export_dir, _ = _build_realistic_v68_16_table_export(
            tmp_path / "v2-e2e",
            public_base_url=loopback,
            r2_bucket=bucket,
            emit_v2=True,
            shard_max_bytes=1024,  # force multi-shard buckets (00, 01) inside committee_member
            emit_graph_artifacts=True,
            multi_part_relationships=True,
        )
        verified = pp.verify_export_dir(export_dir)
        assert verified["audit"]["passed"] is True
        v2 = verified["manifestV2"]
        assert v2["schemaVersion"] == "spicyentities.publication.v2"

        # 1. Verify composite sharding + physical domain columns + CSR graphArtifacts in publication.v2.json
        pr_v2 = v2["tables"]["projected_relationships"]
        assert pr_v2["partitionKeys"] == ["relationship_type", "shard_bucket"]
        assert len(pr_v2["parts"]) == 3  # committee_member/{00,01} + ultimate_parent/00
        pr_pvals = [tuple(sorted(p["partitionValues"].items())) for p in pr_v2["parts"]]
        assert len(pr_pvals) == len(set(pr_pvals))
        assert {p["partitionValues"]["shard_bucket"] for p in pr_v2["parts"] if p["partitionValues"]["relationship_type"] == "committee_member"} == {"00", "01"}
        for part in pr_v2["parts"]:
            pt = pq.read_table(export_dir / part["path"])
            assert "relationship_type" in pt.column_names
            assert set(pt["relationship_type"].to_pylist()) == {part["partitionValues"]["relationship_type"]}

        ocw_v2 = v2["tables"]["organization_crosswalk"]
        assert ocw_v2["partitionKeys"] == ["org_kind", "shard_bucket"]
        assert len(ocw_v2["parts"]) == 2

        se_v2 = v2["searchEntities"]
        assert se_v2["partitionKeys"] == ["source_id", "shard_bucket"]
        assert se_v2["sources"] == ["organizations", "people"]
        assert se_v2["keyEncoding"] == {"organizations": "raw", "people": "raw"}
        assert len(se_v2["parts"]) >= 2
        assert {p["partitionValues"]["source_id"] for p in se_v2["parts"]} == {"organizations", "people"}

        ga = v2["graphArtifacts"]
        assert ga["audience"] == "publishable"
        assert (export_dir / ga["topology"]["path"]).is_file()
        assert (export_dir / ga["nodes"]["path"]).is_file()
        assert ga["topology"]["rows"] == 3
        assert ga["nodes"]["rows"] == 3
        assert "active" in ga
        assert (export_dir / ga["active"]["topology"]["path"]).is_file()
        assert (export_dir / ga["active"]["nodes"]["path"]).is_file()
        assert "grants_payments" in ga["familyShards"]
        assert len(ga["familyShards"]) == 6

        # 2. Stage all v2 Parquet parts + publication.v2.json into loopback Moto S3
        for tentry in v2["tables"].values():
            for part in tentry["parts"]:
                rel = part["path"]
                s3.put_object(
                    Bucket=bucket,
                    Key=f"spicyentities/{rel}",
                    Body=(export_dir / rel).read_bytes(),
                    ContentType="application/vnd.apache.parquet",
                )
        s3.put_object(
            Bucket=bucket,
            Key="spicyentities/publication.v2.json",
            Body=(export_dir / "publication.v2.json").read_bytes(),
            ContentType="application/json",
        )

        # 3. Publish zero-copy DDK sidecar over publication.v2.json
        fetcher = ds.AnonymousPublicFetcher(loopback, allow_insecure_http=True)
        storage = ds.SidecarStorageAdapter(s3, bucket=bucket)
        receipt = ds.publish_sidecar(
            storage=storage,
            publication_url=f"{loopback}/spicyentities/publication.v2.json",
            public_base_url=loopback,
            bucket=bucket,
            fetcher=fetcher,
            allow_insecure_http=True,
        )
        assert receipt["tables"] == 16
        assert receipt["iceberg_snapshots"] == 16
        assert not any(k.endswith(".parquet") for k in storage.put_keys)
        assert storage.put_keys[-1] == "ddk-catalogs/spicyentities/current.json"

        live_ver = ds.verify_live_sidecar(
            public_base_url=loopback,
            bucket=bucket,
            fetcher=fetcher,
            expected_release_id=receipt["release_id"],
            allow_insecure_http=True,
        )
        assert live_ver["verified"] is True

        # 4. Verify DDK release manifest has zero duplicate partition_values and Iceberg uses ONLY real ODCS partition columns
        ptr_doc = json.loads(fetcher.fetch_url(f"{loopback}/ddk-catalogs/spicyentities/current.json")[0])
        rm_doc = json.loads(fetcher(ptr_doc["release_manifest"]["remote_key"])[0])
        for lt in rm_doc["logical_tables"]:
            seen = [tuple(sorted(m["partition_values"].items())) for m in lt["members"]]
            assert len(seen) == len(set(seen)), f"Duplicate partition_values in {lt['table_name']}"

        # 5. Live DuckDB 1.5.6 iceberg_scan() across partitioned + unpartitioned tables with 100% row/column parity!
        for snap in ptr_doc["iceberg_snapshots"]:
            tname = snap["table_name"]
            meta_url = snap["metadata_location"]
            meta_doc = json.loads(fetcher.fetch_url(meta_url)[0])
            if tname in {"projected_relationships", "relationship_episodes"}:
                assert [f["name"] for f in meta_doc["partition-specs"][0]["fields"]] == ["relationship_type"]
            elif tname == "organization_crosswalk":
                assert [f["name"] for f in meta_doc["partition-specs"][0]["fields"]] == ["org_kind"]
            cols = [f["name"] for f in meta_doc["schemas"][0]["fields"]]
            quoted_cols = ", ".join(f'"{c}"' for c in cols)
            part_paths = [str(export_dir / p["path"]) for p in v2["tables"][tname]["parts"]]

            cnt = con.execute("SELECT count(*) FROM iceberg_scan(?)", [meta_url]).fetchone()[0]
            assert cnt == v2["tables"][tname]["rows"]
            ice_hash = con.execute(f"SELECT bit_xor(hash({quoted_cols})) FROM iceberg_scan(?)", [meta_url]).fetchone()[0]
            pq_hash = con.execute(
                f"SELECT bit_xor(hash({quoted_cols})) FROM read_parquet(?, hive_partitioning=false)",
                [part_paths],
            ).fetchone()[0]
            assert ice_hash == pq_hash, f"Partitioned v2 HTTP iceberg_scan mismatch on {tname}"
    finally:
        if con is not None:
            con.close()
        if server is not None:
            server.shutdown()
            server.server_close()


def test_v2_fail_closed_audits_manifest_validation_and_bucket_cap(tmp_path: Path) -> None:
    """P1-3, P1-5, P2-7 regressions: tampered CSR nodes, v2 search shards, duplicate v2 table shards, bad v2 manifests, and >100 shard cap all fail closed."""
    from copy import deepcopy
    from hashlib import sha256
    import shutil

    base_url = "https://data.spicygov.ai"
    export_dir, _ = _build_realistic_v68_16_table_export(
        tmp_path / "clean-v2",
        public_base_url=base_url,
        emit_v2=True,
        shard_max_bytes=1024,
        emit_graph_artifacts=True,
        multi_part_relationships=True,
    )
    verified = pp.verify_export_dir(export_dir)
    v2_clean = verified["manifestV2"]
    rel_dir = export_dir / v2_clean["prefix"]

    # --- P1-3a: Tampered graph_nodes.parquet containing a private/internal entity ID fails audit_export_dir() ---
    bad_graph_dir = tmp_path / "bad-graph"
    shutil.copytree(rel_dir, bad_graph_dir)
    gn_path = bad_graph_dir / "graph_nodes.parquet"
    gn_tbl = pq.read_table(gn_path)
    gn_rows = gn_tbl.to_pylist()
    gn_rows[0]["entity_id"] = "person:deadbeefdeadbeef"
    pq.write_table(pa.Table.from_pylist(gn_rows, schema=gn_tbl.schema), gn_path, compression="zstd")
    with pytest.raises(pp.PrivacyAuditError, match="graph_nodes.parquet.entity_id"):
        pp.audit_export_dir(bad_graph_dir, require_search_entities=True)

    # --- P1-3b: Tampered v2 search shard containing a non-publishable entity_id fails audit_export_dir() ---
    bad_se_dir = tmp_path / "bad-v2-search"
    shutil.copytree(rel_dir, bad_se_dir)
    se_shard = next((bad_se_dir / "search_entities").glob("source_id=people/shard_bucket=00/part-*.parquet"))
    se_tbl = pq.read_table(se_shard)
    se_rows = se_tbl.to_pylist()
    se_rows[0]["entity_id"] = "person:deadbeefdeadbeef"
    se_rows[0]["member_key"] = "person:deadbeefdeadbeef"
    se_rows[0]["identifiers"] = ["person:deadbeefdeadbeef"]
    se_shard.unlink()
    tmp_se = se_shard.parent / "part-tmp.parquet"
    pq.write_table(pa.Table.from_pylist(se_rows, schema=se_tbl.schema), tmp_se, compression="zstd")
    new_sha12 = sha256(tmp_se.read_bytes()).hexdigest()[:12]
    tmp_se.rename(se_shard.parent / f"part-{new_sha12}.parquet")
    with pytest.raises(pp.PrivacyAuditError, match="non-publishable person_id"):
        pp.audit_export_dir(bad_se_dir, require_search_entities=True)

    # --- P1-3c: Duplicate (dom_val, shard_bucket) inside v2_table_shards fails audit_export_dir() ---
    dup_tbl_dir = tmp_path / "dup-v2-table"
    shutil.copytree(rel_dir, dup_tbl_dir)
    pr_shard = next((dup_tbl_dir / "projected_relationships").glob("relationship_type=committee_member/shard_bucket=00/part-*.parquet"))
    pr_tbl = pq.read_table(pr_shard)
    extra_tmp = pr_shard.parent / "extra.parquet"
    pq.write_table(pr_tbl.slice(0, 0), extra_tmp, compression="zstd")
    extra_sha12 = sha256(extra_tmp.read_bytes()).hexdigest()[:12]
    extra_tmp.rename(pr_shard.parent / f"part-{extra_sha12}.parquet")
    with pytest.raises(pp.PrivacyAuditError, match="duplicate"):
        pp.audit_export_dir(dup_tbl_dir, require_search_entities=True)

    # --- P1-5 (ddk_sidecar.validate_publication_manifest): strict v2 path/url, sha256, searchEntities, graphArtifacts ---
    m = deepcopy(v2_clean)
    m["tables"]["people"]["parts"][0].pop("path")
    with pytest.raises(ds.SidecarError, match="path"):
        ds.validate_publication_manifest(m, public_base_url=base_url)

    m = deepcopy(v2_clean)
    m["tables"]["people"]["parts"][0]["path"] = f"{v2_clean['prefix']}/organizations.parquet"
    with pytest.raises(ds.SidecarError, match="path|end with"):
        ds.validate_publication_manifest(m, public_base_url=base_url)

    m = deepcopy(v2_clean)
    m["tables"]["people"]["sha256"] = "0" * 64
    with pytest.raises(ds.SidecarError, match="top-level sha256"):
        ds.validate_publication_manifest(m, public_base_url=base_url)

    m = deepcopy(v2_clean)
    m["searchEntities"]["parts"][0]["partitionValues"] = "not-a-mapping"
    with pytest.raises(ds.SidecarError, match="partitionValues must be a JSON object"):
        ds.validate_publication_manifest(m, public_base_url=base_url)

    m = deepcopy(v2_clean)
    m["searchEntities"]["parts"][0]["partitionValues"] = {"source_id": "people"}
    with pytest.raises(ds.SidecarError, match="partitionValues keys"):
        ds.validate_publication_manifest(m, public_base_url=base_url)

    m = deepcopy(v2_clean)
    m["searchEntities"]["parts"][1]["partId"] = m["searchEntities"]["parts"][0]["partId"]
    with pytest.raises(ds.SidecarError, match="duplicate partId"):
        ds.validate_publication_manifest(m, public_base_url=base_url)

    m = deepcopy(v2_clean)
    m["graphArtifacts"]["nodes"].pop("url")
    with pytest.raises(ds.SidecarError, match="graphArtifacts.nodes"):
        ds.validate_publication_manifest(m, public_base_url=base_url)

    # --- P1-5 (publish_public.verify_export_dir): v2 audience, empty parts, misaligned URL ---
    bad_ver_dir = tmp_path / "bad-verify-v2"
    shutil.copytree(export_dir, bad_ver_dir)
    v2_file = bad_ver_dir / "publication.v2.json"

    m = deepcopy(v2_clean)
    m["searchEntities"]["audience"] = "internal_evidence_only"
    v2_file.write_text(json.dumps(m), encoding="utf-8")
    with pytest.raises(pp.PrivacyAuditError, match="searchEntities audience"):
        pp.verify_export_dir(bad_ver_dir)

    m = deepcopy(v2_clean)
    m["searchEntities"]["parts"] = []
    v2_file.write_text(json.dumps(m), encoding="utf-8")
    with pytest.raises(ValueError, match="non-empty parts"):
        pp.verify_export_dir(bad_ver_dir)

    m = deepcopy(v2_clean)
    m["tables"]["people"]["parts"][0]["url"] = f"{base_url}/spicyentities/wrong/people.parquet"
    v2_file.write_text(json.dumps(m), encoding="utf-8")
    with pytest.raises(ValueError, match=r"\.url"):
        pp.verify_export_dir(bad_ver_dir)

    # --- P2-7: >100 shards in a single partition fails closed before emitting 3-digit bucket "100" ---
    many_rows = pa.table({
        "org_kind": pa.array(["company"] * 105, type=pa.string()),
        "org_id": pa.array([f"org:{i:016x}" for i in range(105)], type=pa.string()),
    })
    with pytest.raises(ValueError, match="max 100"):
        pp._write_sharded_public_table(
            many_rows,
            table_name="organizations",
            domain_col="org_kind",
            sort_keys=("org_id",),
            release_dir=tmp_path / "shard-cap",
            rel_prefix="releases/cap",
            clean_base=f"{base_url}/spicyentities",
            max_shard_bytes=1,
            written_hashes={},
        )


def test_question_and_preset_titles_use_plain_words() -> None:
    """The site shows these titles as they are, so internal terms must stay out of them."""
    titles = [spec["title"] for spec in (*ds._PUBLIC_RECIPE_SPECS, *ds._PUBLIC_READ_PRESETS)]
    internal = ("hop", "ratified", "crosswalk", "superseded", "canonical", "spine", "publishable", "standing", "registry")
    assert not [title for title in titles if any(word in title.lower() for word in internal)]


def test_ddk_sidecar_defaults_to_v2_and_builds_from_v2_only_export(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """ss-f48a: ddk_sidecar defaults to publication.v2.json and builds/verifies cleanly from v2-only exports."""
    assert ds.DEFAULT_PUBLICATION_URL == f"{ds.DEFAULT_PUBLIC_BASE_URL}/spicyentities/publication.v2.json"

    export_dir, v2_manifest = _build_realistic_v68_16_table_export(
        tmp_path / "v2-only-src",
        emit_v2=True,
        emit_legacy_v1=False,
        shard_max_bytes=pp.DEFAULT_V2_SHARD_MAX_BYTES,
        emit_graph_artifacts=True,
    )
    assert not (export_dir / "publication.v1.json").exists()
    assert (export_dir / "publication.v2.json").is_file()
    assert v2_manifest["schemaVersion"] == pp.SCHEMA_VERSION_V2

    # 1. load_publication_manifest(public_dir=...) loads publication.v2.json with zero v1 files on disk
    pub = ds.load_publication_manifest(public_dir=export_dir)
    assert pub.schema_version == ds.PUBLICATION_V2_SCHEMA_VERSION
    assert len(pub.tables) == 16

    # 2. CLI build + verify from v2-only --public-dir succeeds cleanly
    out_dir = tmp_path / "v2-only-bundle"
    assert ds.main(["build", "--public-dir", str(export_dir), "--output-dir", str(out_dir)]) == 0
    built = json.loads(capsys.readouterr().out)
    assert built["status"] == "built"
    assert built["tables"] == 16
    assert built["schema_parity_passed"] >= 16

    assert ds.main(["verify", "--bundle-dir", str(out_dir)]) == 0
    verified = json.loads(capsys.readouterr().out)
    assert verified["verified"] is True
    assert verified["tables"] == 16

    # 3. CLI build from --catalog-dir invokes export_public_release() with NEW v2-only default!
    cat_dir = tmp_path / "v2-only-src" / "compiled-catalog"
    data_dir = tmp_path / "v2-only-src" / "compiled-data"
    cat_out = tmp_path / "v2-catalog-bundle"
    assert ds.main(
        ["build", "--catalog-dir", str(cat_dir), "--data-dir", str(data_dir), "--output-dir", str(cat_out)]
    ) == 0
    cat_built = json.loads(capsys.readouterr().out)
    assert cat_built["status"] == "built"
    assert cat_built["tables"] == 16
    assert cat_built["schema_parity_passed"] >= 16
