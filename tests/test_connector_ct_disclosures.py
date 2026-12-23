"""Unit tests for the Congressional Tech witness disclosures connector (`connectors/ct_disclosures.py`)."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
    validate_arrow_table_schema,
    validate_connector_registration,
)
from spicyentities.connectors.ct_disclosures import (
    CT_DISCLOSURES_ASSERTER,
    CT_DISCLOSURES_QUEUE_RULING,
    CtWitnessDisclosuresConnector,
    _connect_duckdb,
    reconcile_disclosures,
)
from spicyentities.guards import DISPUTED_HEARING_UEIS
from spicyentities.hearing_representation import HELD as HEARING_REPRESENTATION_HOLDS

STREAM_2D_FRAGMENT = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "spicyentities"
    / "connectors"
    / "fragments"
    / "stream_2d.json"
)


@dataclass(frozen=True)
class _StubMatch:
    org_id: str
    match_tier: str


def _pin_parquet(path: Path, table: pa.Table, *, system: str = "ct_witness_appearance") -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="derived_pinned",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-23T00:00:00Z",
        scope="Synthetic CT disclosures test input",
    )


def _write_sharded_v2_publication(
    pub_dir: Path,
    *,
    lock_sha: str,
    orgs_part1: pa.Table,
    orgs_part2: pa.Table,
    people_tbl: pa.Table,
    ids_tbl: pa.Table,
    labels_tbl: pa.Table,
    proj_rels_tbl: pa.Table,
) -> dict[str, Any]:
    """Write a real multi-part ``publication.v2.json`` with ``parts[]`` (NO single-file hardcoding!)."""
    pub_dir.mkdir(parents=True, exist_ok=True)
    tables_spec: dict[str, Any] = {}

    def _add_table(name: str, parts: list[tuple[str, pa.Table, dict[str, str]]]) -> None:
        part_entries = []
        pkeys = sorted(parts[0][2].keys())
        for part_id, tbl, pvals in parts:
            rel_path = f"v68/{name}/{part_id}.parquet"
            full_path = pub_dir / rel_path
            full_path.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(tbl, full_path)
            raw = full_path.read_bytes()
            part_entries.append({
                "partId": part_id,
                "path": rel_path,
                "sha256": sha256(raw).hexdigest(),
                "bytes": len(raw),
                "rows": tbl.num_rows,
                "partitionValues": pvals,
            })
        tables_spec[name] = {
            "audience": "publishable",
            "rows": sum(p["rows"] for p in part_entries),
            "bytes": sum(p["bytes"] for p in part_entries),
            "partitionKeys": pkeys,
            "parts": part_entries,
        }

    # Organizations intentionally split into 2 sharded parts[]!
    _add_table(
        "organizations",
        [
            ("part-000", orgs_part1, {"shard": "0"}),
            ("part-001", orgs_part2, {"shard": "1"}),
        ],
    )
    _add_table("people", [("part-000", people_tbl, {"shard": "0"})])
    _add_table("entity_identifiers", [("part-000", ids_tbl, {"shard": "0"})])
    _add_table("entity_labels", [("part-000", labels_tbl, {"shard": "0"})])
    _add_table("projected_relationships", [("part-000", proj_rels_tbl, {"shard": "0"})])

    manifest = {
        "schemaVersion": "spicyentities.publication.v2",
        "releaseId": "urn:spicyentities:release:seed-v68:test",
        "lockSha256": lock_sha,
        "publishedAt": "2026-12-23T00:00:00Z",
        "privacyAudit": {"passed": True},
        "tables": tables_spec,
    }
    pub_path = pub_dir / "publication.v2.json"
    pub_bytes = json.dumps(manifest, indent=2).encode("utf-8")
    pub_path.write_bytes(pub_bytes)
    return {"path": str(pub_path), "sha256": sha256(pub_bytes).hexdigest(), "lockSha256": lock_sha}


def test_ct_disclosures_fragment_and_duckdb_memory_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    connector = CtWitnessDisclosuresConnector()
    assert isinstance(connector, ConnectorSpec)

    # Verify stream_2d.json declares every new predicate & asserter needed for 2-INT registration.
    frag = json.loads(STREAM_2D_FRAGMENT.read_text(encoding="utf-8"))
    guards_frag = frag["guards_py"]
    for rel in connector.relationship_types:
        assert rel in guards_frag["RELATIONSHIP_TYPES"] or rel == "testified_representing"
    assert CT_DISCLOSURES_ASSERTER in guards_frag["RELATIONSHIP_ASSERTERS"]
    assert CT_DISCLOSURES_ASSERTER in guards_frag["LOCATOR_NAMESPACES"]
    assert CT_DISCLOSURES_QUEUE_RULING in frag["rulings_py"]["RULINGS"]

    # Simulate 2-INT merge of stream_2d.json into connector_spec vocabularies -> 0 violations!
    import spicyentities.connector_spec as cspec

    merged_rels = dict(cspec.RELATIONSHIP_TYPES)
    for k, (subjs, objs) in guards_frag["RELATIONSHIP_TYPES"].items():
        merged_rels[k] = (tuple(subjs), tuple(objs))
    merged_asserters = {**cspec.RELATIONSHIP_ASSERTERS, **guards_frag["RELATIONSHIP_ASSERTERS"]}
    monkeypatch.setattr(cspec, "RELATIONSHIP_TYPES", merged_rels)
    monkeypatch.setattr(cspec, "RELATIONSHIP_ASSERTERS", merged_asserters)
    assert validate_connector_registration(connector) == []

    con = _connect_duckdb()
    try:
        threads = con.execute("SELECT current_setting('threads')").fetchone()[0]
        assert int(threads) == 3
    finally:
        con.close()


def test_ct_disclosures_all_four_wave0t_fixes_and_kill7(tmp_path: Path) -> None:
    lock_sha = "1" * 64
    held_key = HEARING_REPRESENTATION_HOLDS[0]
    disputed_uei = DISPUTED_HEARING_UEIS[0]
    w_clean = "a1b2c3d4e5f60001"
    w_disputed = "a1b2c3d4e5f60002"
    w_proposal = "a1b2c3d4e5f60003"

    orgs_p1 = pa.table({
        "org_id": ["org-acme", "org-civic"],
        "org_kind": ["sam_registrant", "sam_registrant"],
        "status": ["active", "active"],
        "audience": ["publishable", "publishable"],
    })
    orgs_p2 = pa.table({
        "org_id": ["org-disputed"],
        "org_kind": ["sam_registrant"],
        "status": ["active"],
        "audience": ["publishable"],
    })
    people_tbl = pa.table({
        "person_id": ["per-1", "per-2", "per-3", "per-held"],
        "status": ["active"] * 4,
        "audience": ["publishable"] * 4,
    })
    ids_tbl = pa.table({
        "entity_kind": ["organization", "organization", "organization", "person", "person", "person", "person"],
        "org_id": ["org-acme", "org-civic", "org-disputed", None, None, None, None],
        "person_id": [None, None, None, "per-1", "per-2", "per-3", "per-held"],
        "source_system": [
            "sam",
            "sam",
            "sam",
            "ct_witness_appearance",
            "ct_witness_appearance",
            "ct_witness_appearance",
            "ct_witness_appearance",
        ],
        "source_identifier": [
            "ACME11111111",
            "CIVIC2222222",
            disputed_uei,
            w_clean,
            w_disputed,
            w_proposal,
            held_key,
        ],
        "is_primary": [True, True, True, False, False, False, False],
        "valid_through": pa.array([None] * 7, type=pa.date32()),
        "audience": ["publishable"] * 7,
    })
    labels_tbl = pa.table({
        "entity_kind": ["organization"],
        "entity_id": ["org-acme"],
        "label": ["Acme Corp"],
        "audience": ["publishable"],
    })
    proj_rels_tbl = pa.table({
        "subject_entity_id": pa.array([], type=pa.string()),
        "object_entity_id": pa.array([], type=pa.string()),
        "subject_kind": pa.array([], type=pa.string()),
        "object_kind": pa.array([], type=pa.string()),
        "subject_system": pa.array([], type=pa.string()),
        "subject_identifier": pa.array([], type=pa.string()),
        "relationship_type": pa.array([], type=pa.string()),
        "audience": pa.array([], type=pa.string()),
        "conflict": pa.array([], type=pa.bool_()),
    })

    # Wave 0T Fix #1: sharded publication.v2.json with multi-part parts[]!
    pub_pin = _write_sharded_v2_publication(
        tmp_path / "pub_v2[shard]",
        lock_sha=lock_sha,
        orgs_part1=orgs_p1,
        orgs_part2=orgs_p2,
        people_tbl=people_tbl,
        ids_tbl=ids_tbl,
        labels_tbl=labels_tbl,
        proj_rels_tbl=proj_rels_tbl,
    )

    # Wave 0T Fix #2: Multi-byte UTF-8 body (accented é, em-dash —, smart quotes “ ”) for BLOB byte-slicing!
    body_text = "Café résumé — Senior Director at “Acme Corp” (2019–2023) and Trustee of Civic Alliance."
    body_bytes = body_text.encode("utf-8")
    body_sha = "2" * 64
    text_sha = sha256(body_bytes).hexdigest()

    q_acme = "“Acme Corp”"
    q_acme_start = body_bytes.index(q_acme.encode("utf-8"))
    q_acme_end = q_acme_start + len(q_acme.encode("utf-8"))

    q_civic = "Civic Alliance"
    q_civic_start = body_bytes.index(q_civic.encode("utf-8"))
    q_civic_end = q_civic_start + len(q_civic.encode("utf-8"))

    bodies_pin = _pin_parquet(
        tmp_path / "inputs[1]" / "bodies.parquet",
        pa.table({
            "body_sha": [body_sha],
            "text": [body_text],
            "text_sha256": [text_sha],
            "parser_version": ["ct-pdf@2"],
        }),
    )

    appearances_pin = _pin_parquet(
        tmp_path / "inputs[1]" / "appearances.parquet",
        pa.table({
            "witness_key": [w_clean, w_disputed, w_proposal, held_key],
            "entity_id": ["per-1", "per-2", "per-3", "per-held"],
            "reason": ["verified", "verified", "verified", "verified"],
        }),
    )

    claims_tbl = pa.Table.from_pylist(
        [
            # A) Verified employment with role_exact + both years -> employed_by
            {
                "claim_id": "clm-1-emp-ok",
                "witness_key": w_clean,
                "body_sha": body_sha,
                "byte_start": q_acme_start,
                "byte_end": q_acme_end,
                "evidence_quote": q_acme,
                "claim_type": "employment",
                "role": "Senior Director",
                "organization": "Acme Corp",
                "normalized_organization": "acme corp",
                "start_year": 2019,
                "end_year": 2023,
                "date_scope": "role_exact",
                "as_of_date": date(2024, 5, 1),
                "spicyentities_org_id": "org-acme",
                "spicyentities_org_match_tier": "exact",
                "attachment_status": "accepted_at_appearance",
                "audience": "public",
            },
            # B) Verified represented_entity -> testified_representing (NEVER employed_by!)
            {
                "claim_id": "clm-2-rep-ok",
                "witness_key": w_clean,
                "body_sha": body_sha,
                "byte_start": q_acme_start,
                "byte_end": q_acme_end,
                "evidence_quote": q_acme,
                "claim_type": "represented_entity",
                "role": "Witness",
                "organization": "Acme Corp",
                "normalized_organization": "acme corp",
                "start_year": None,
                "end_year": None,
                "date_scope": "hearing_only",
                "as_of_date": date(2024, 5, 1),
                "spicyentities_org_id": "org-acme",
                "spicyentities_org_match_tier": "exact",
                "attachment_status": "accepted_at_appearance",
                "audience": "public",
            },
            # C) Verified listed_affiliation -> listed_affiliation_at_hearing (strictly separate!)
            {
                "claim_id": "clm-3-list-ok",
                "witness_key": w_clean,
                "body_sha": body_sha,
                "byte_start": q_civic_start,
                "byte_end": q_civic_end,
                "evidence_quote": q_civic,
                "claim_type": "listed_affiliation",
                "role": "Panelist",
                "organization": "Civic Alliance",
                "normalized_organization": "civic alliance",
                "start_year": None,
                "end_year": None,
                "date_scope": "hearing_only",
                "as_of_date": date(2024, 5, 1),
                "spicyentities_org_id": "org-civic",
                "spicyentities_org_match_tier": "exact",
                "attachment_status": "accepted_at_appearance",
                "audience": "public",
            },
            # D) Verified fiduciary -> fiduciary_of
            {
                "claim_id": "clm-4-fid-ok",
                "witness_key": w_clean,
                "body_sha": body_sha,
                "byte_start": q_civic_start,
                "byte_end": q_civic_end,
                "evidence_quote": q_civic,
                "claim_type": "fiduciary",
                "role": "Trustee",
                "organization": "Civic Alliance",
                "normalized_organization": "civic alliance",
                "start_year": 2021,
                "end_year": 2024,
                "date_scope": "role_exact",
                "as_of_date": date(2024, 5, 1),
                "spicyentities_org_id": "org-civic",
                "spicyentities_org_match_tier": "exact",
                "attachment_status": "accepted_at_appearance",
                "audience": "public",
            },
            # E) Kill-List #7: employment missing end_year -> HELD (dated_employment_gap)!
            {
                "claim_id": "clm-5-emp-nodates",
                "witness_key": w_clean,
                "body_sha": body_sha,
                "byte_start": q_civic_start,
                "byte_end": q_civic_end,
                "evidence_quote": q_civic,
                "claim_type": "employment",
                "role": "Advisor",
                "organization": "Civic Alliance",
                "normalized_organization": "civic alliance",
                "start_year": 2020,
                "end_year": None,
                "date_scope": "hearing_only",
                "as_of_date": date(2024, 5, 1),
                "spicyentities_org_id": "org-civic",
                "spicyentities_org_match_tier": "exact",
                "attachment_status": "accepted_at_appearance",
                "audience": "public",
            },
            # F) Wave 0T Fix #3: witness_key in hearing_representation_holds.json -> HELD!
            {
                "claim_id": "clm-6-held-key",
                "witness_key": held_key,
                "body_sha": body_sha,
                "byte_start": q_acme_start,
                "byte_end": q_acme_end,
                "evidence_quote": q_acme,
                "claim_type": "represented_entity",
                "role": "Director",
                "organization": "Acme Corp",
                "normalized_organization": "acme corp",
                "start_year": None,
                "end_year": None,
                "date_scope": "hearing_only",
                "as_of_date": date(2024, 5, 1),
                "spicyentities_org_id": "org-acme",
                "spicyentities_org_match_tier": "exact",
                "attachment_status": "accepted_at_appearance",
                "audience": "public",
            },
            # G) DISPUTED_HEARING_UEIS target -> HELD!
            {
                "claim_id": "clm-7-disputed-uei",
                "witness_key": w_disputed,
                "body_sha": body_sha,
                "byte_start": q_acme_start,
                "byte_end": q_acme_end,
                "evidence_quote": q_acme,
                "claim_type": "represented_entity",
                "role": "President",
                "organization": "Acme Corp",
                "normalized_organization": "acme corp",
                "start_year": None,
                "end_year": None,
                "date_scope": "hearing_only",
                "as_of_date": date(2024, 5, 1),
                "spicyentities_org_id": "org-disputed",
                "spicyentities_org_match_tier": "exact",
                "attachment_status": "accepted_at_appearance",
                "audience": "public",
            },
            # H) Corrupted UTF-8 byte offset -> passage_verified = False -> HELD!
            {
                "claim_id": "clm-8-bad-slice",
                "witness_key": w_clean,
                "body_sha": body_sha,
                "byte_start": 0,
                "byte_end": len(q_acme.encode("utf-8")),
                "evidence_quote": q_acme,
                "claim_type": "represented_entity",
                "role": "Director",
                "organization": "Acme Corp",
                "normalized_organization": "acme corp",
                "start_year": None,
                "end_year": None,
                "date_scope": "hearing_only",
                "as_of_date": date(2024, 5, 1),
                "spicyentities_org_id": "org-acme",
                "spicyentities_org_match_tier": "exact",
                "attachment_status": "accepted_at_appearance",
                "audience": "public",
            },
            # I) Unmatched org resolved by matcher_fn -> candidate proposal in review_queue!
            {
                "claim_id": "clm-9-proposal",
                "witness_key": w_proposal,
                "body_sha": body_sha,
                "byte_start": q_acme_start,
                "byte_end": q_acme_end,
                "evidence_quote": q_acme,
                "claim_type": "represented_entity",
                "role": "Counsel",
                "organization": "Acme Corp",
                "normalized_organization": "acme corp",
                "start_year": None,
                "end_year": None,
                "date_scope": "hearing_only",
                "as_of_date": date(2024, 5, 1),
                "spicyentities_org_id": None,
                "spicyentities_org_match_tier": None,
                "attachment_status": "accepted_at_appearance",
                "audience": "public",
            },
        ],
        schema=pa.schema([
            pa.field("claim_id", pa.string()),
            pa.field("witness_key", pa.string()),
            pa.field("body_sha", pa.string()),
            pa.field("byte_start", pa.int64()),
            pa.field("byte_end", pa.int64()),
            pa.field("evidence_quote", pa.string()),
            pa.field("claim_type", pa.string()),
            pa.field("role", pa.string()),
            pa.field("organization", pa.string()),
            pa.field("normalized_organization", pa.string()),
            pa.field("start_year", pa.int64()),
            pa.field("end_year", pa.int64()),
            pa.field("date_scope", pa.string()),
            pa.field("as_of_date", pa.date32()),
            pa.field("spicyentities_org_id", pa.string()),
            pa.field("spicyentities_org_match_tier", pa.string()),
            pa.field("attachment_status", pa.string()),
            pa.field("audience", pa.string()),
        ]),
    )
    claims_pin = _pin_parquet(tmp_path / "inputs[1]" / "witness_career_claims.parquet", claims_tbl)

    def _stub_matcher(raw: str | None, _norm: str | None) -> _StubMatch | None:
        if raw == "Acme Corp":
            return _StubMatch(org_id="org-acme", match_tier="exact")
        if raw == "Civic Alliance":
            return _StubMatch(org_id="org-civic", match_tier="exact")
        return None

    connector = CtWitnessDisclosuresConnector(
        claims_pin=claims_pin,
        bodies_pin=bodies_pin,
        appearances_pin=appearances_pin,
        publication_pin=pub_pin,
        matcher_fn=_stub_matcher,
        require_revision=True,
    )
    ctx = ConnectorContext(
        as_of=date(2026, 12, 23),
        base_tables={},
        scratch_dir=tmp_path / "scratch",
        base_lock_sha256=lock_sha,
    )
    output = connector.extract(ctx)

    validate_arrow_table_schema(output.entity_obs, ENTITY_OBS_SCHEMA, label="ct.entity_obs")
    validate_arrow_table_schema(output.id_claim, ID_CLAIM_SCHEMA, label="ct.id_claim")
    validate_arrow_table_schema(output.rel_claim, REL_CLAIM_SCHEMA, label="ct.rel_claim")
    validate_arrow_table_schema(output.label_claim, LABEL_CLAIM_SCHEMA, label="ct.label_claim")
    validate_arrow_table_schema(output.judgement_or_queue, JUDGEMENT_OR_QUEUE_SCHEMA, label="ct.jq")

    # Verify strict 4-predicate separation (only claims A, B, C, D emit!).
    rels = output.rel_claim.to_pylist()
    assert len(rels) == 4
    by_pred = {r["relationship_type"]: r for r in rels}
    assert set(by_pred) == {
        "employed_by",
        "testified_representing",
        "listed_affiliation_at_hearing",
        "fiduciary_of",
    }
    assert by_pred["employed_by"]["valid_from"] == date(2019, 1, 1)
    assert by_pred["employed_by"]["valid_through"] == date(2023, 12, 31)
    assert by_pred["listed_affiliation_at_hearing"]["object_identifier"] == "CIVIC2222222"
    assert by_pred["testified_representing"]["object_identifier"] == "ACME11111111"
    assert all(r["asserted_by"] == CT_DISCLOSURES_ASSERTER for r in rels)
    # Zero held witness keys or disputed UEIs ever appear in rel_claim!
    assert not any(r["subject_identifier"] == held_key or r["object_identifier"] == disputed_uei for r in rels)

    # Verify claims E, F, G, H, I all land in review_queue with exact categories!
    queues = output.judgement_or_queue.to_pylist()
    assert len(queues) == 5
    cats = {q["category"] for q in queues}
    assert cats == {
        "ct-disclosure-dated-employment-gap",
        "ct-disclosure-hearing-hold",
        "ct-disclosure-passage-unverified",
        "ct-disclosure-matcher-proposal",
    }
    assert all(q["disposition"] == "held" and q["ruling"] == CT_DISCLOSURES_QUEUE_RULING for q in queues)

    # Also verify salvaged reconcile_disclosures() works seamlessly over sharded publication.v2.json!
    pointer_path = tmp_path / "pointer.json"
    pointer_doc = {
        "schema_version": "witness-profiles-release@1",
        "release_id": "ct-rel-1",
        "dataset": "congressional-tech-witness-profiles",
        "audience": "public",
        "pii_audit": {"passed": True, "pii_leaks_total": 0},
        "join_key": {"spicyentities_scheme": "ct_witness_appearance", "spicyentities_seed": "seed-v68"},
        "files": {
            "witness_career_claims.parquet": {
                "sha256": claims_pin.sha256,
                "size": claims_pin.path.stat().st_size,
                "rows": claims_tbl.num_rows,
            }
        },
    }
    pointer_path.write_text(json.dumps(pointer_doc), encoding="utf-8")
    pointer_pin = {"path": str(pointer_path), "sha256": sha256(pointer_path.read_bytes()).hexdigest()}

    review = reconcile_disclosures(
        pointer=pointer_pin,
        claims=claims_pin.path,
        publication=pub_pin,
        lock=lock_sha,
        matcher_version="ct-matcher@1",
        matcher=lambda _dir: _stub_matcher,
        text_pin={
            "path": str(bodies_pin.path),
            "sha256": bodies_pin.sha256,
            "parser_version": "ct-pdf@2",
        },
    )
    assert review.rows.num_rows == claims_tbl.num_rows
    review_by_id = {r["claim_id"]: r for r in review.rows.to_pylist()}
    assert review_by_id["clm-1-emp-ok"]["passage_verified"] is True
    assert review_by_id["clm-8-bad-slice"]["passage_verified"] is False
    assert review_by_id["clm-6-held-key"]["hearing_hold_blocked"] is True
    assert review_by_id["clm-7-disputed-uei"]["hearing_hold_blocked"] is True
    assert review_by_id["clm-9-proposal"]["state"] == "candidate"


def test_ct_disclosures_p1_secondary_disputed_uei_inverted_dates_lei_anchor_and_dup_count(
    tmp_path: Path,
) -> None:
    """P1-3 & P2-4 regressions: secondary disputed UEI on active+replay, inverted fiduciary dates,
    non-signature lei anchor, duplicate observation_count increment, and exact v1/v2 pin bytes."""
    disputed_uei = DISPUTED_HEARING_UEIS[0]
    w_ok = "b1b2c3d4e5f60001"
    w_prop = "b1b2c3d4e5f60002"

    base_dir = tmp_path / "base"
    base_dir.mkdir()
    pq.write_table(
        pa.table({
            "org_id": ["org-clean", "org-sec-disputed", "org-lei-only"],
            "org_kind": ["sam_registrant", "sec_registrant", "gleif_org"],
            "status": ["active"] * 3,
            "audience": ["publishable"] * 3,
        }),
        base_dir / "orgs.parquet",
    )
    pq.write_table(
        pa.table({
            "person_id": ["per-1", "per-2"],
            "status": ["active", "active"],
            "audience": ["publishable", "publishable"],
        }),
        base_dir / "people.parquet",
    )
    # org-sec-disputed has primary SEC CIK + SECONDARY disputed SAM UEI!
    # org-lei-only has primary LEI (outside CT RELATIONSHIP_TYPES allowed systems!).
    pq.write_table(
        pa.table({
            "entity_kind": ["organization", "organization", "organization", "organization", "person", "person"],
            "org_id": ["org-clean", "org-sec-disputed", "org-sec-disputed", "org-lei-only", None, None],
            "person_id": [None, None, None, None, "per-1", "per-2"],
            "source_system": ["sam", "sec", "sam", "lei", "ct_witness_appearance", "ct_witness_appearance"],
            "source_identifier": [
                "ACME11111111",
                "0000320193",
                disputed_uei,
                "5493001KJTIIGC8Y1R12",
                w_ok,
                w_prop,
            ],
            "is_primary": [True, True, False, True, False, False],
            "valid_through": pa.array([None] * 6, type=pa.date32()),
        }),
        base_dir / "ids.parquet",
    )

    body_text = "Trustee at Acme Corp and Advisor to Secondary Disputed Corp and LEI Corp."
    bb = body_text.encode("utf-8")
    bsha = "3" * 64
    q_acme = "Acme Corp"
    qs = bb.index(q_acme.encode("utf-8"))
    qe = qs + len(q_acme.encode("utf-8"))

    bodies_pin = _pin_parquet(
        tmp_path / "bodies.parquet",
        pa.table({
            "body_sha": [bsha],
            "text": [body_text],
            "text_sha256": [sha256(bb).hexdigest()],
            "parser_version": ["ct-pdf@2"],
        }),
    )
    appearances_pin = _pin_parquet(
        tmp_path / "appearances.parquet",
        pa.table({
            "witness_key": [w_ok, w_prop],
            "entity_id": ["per-1", "per-2"],
            "reason": ["verified", "verified"],
        }),
    )
    claims_schema = pa.schema([
        pa.field("claim_id", pa.string()),
        pa.field("witness_key", pa.string()),
        pa.field("body_sha", pa.string()),
        pa.field("byte_start", pa.int64()),
        pa.field("byte_end", pa.int64()),
        pa.field("evidence_quote", pa.string()),
        pa.field("claim_type", pa.string()),
        pa.field("role", pa.string()),
        pa.field("organization", pa.string()),
        pa.field("normalized_organization", pa.string()),
        pa.field("start_year", pa.int64()),
        pa.field("end_year", pa.int64()),
        pa.field("date_scope", pa.string()),
        pa.field("as_of_date", pa.date32()),
        pa.field("spicyentities_org_id", pa.string()),
        pa.field("spicyentities_org_match_tier", pa.string()),
        pa.field("attachment_status", pa.string()),
        pa.field("audience", pa.string()),
    ])
    claims_pin = _pin_parquet(
        tmp_path / "claims.parquet",
        pa.Table.from_pylist(
            [
                # 1) Secondary disputed UEI on active_org_id -> BLOCKED!
                {
                    "claim_id": "c-sec-disputed-active",
                    "witness_key": w_ok,
                    "body_sha": bsha,
                    "byte_start": qs,
                    "byte_end": qe,
                    "evidence_quote": q_acme,
                    "claim_type": "represented_entity",
                    "role": "Director",
                    "organization": "Secondary Disputed Corp",
                    "normalized_organization": "secondary disputed corp",
                    "start_year": None,
                    "end_year": None,
                    "date_scope": "hearing_only",
                    "as_of_date": date(2024, 5, 1),
                    "spicyentities_org_id": "org-sec-disputed",
                    "spicyentities_org_match_tier": "exact",
                    "attachment_status": "accepted_at_appearance",
                    "audience": "public",
                },
                # 2) Secondary disputed UEI proposed via matcher (replay_org_id) -> hearing_hold_blocked!
                {
                    "claim_id": "c-sec-disputed-replay",
                    "witness_key": w_prop,
                    "body_sha": bsha,
                    "byte_start": qs,
                    "byte_end": qe,
                    "evidence_quote": q_acme,
                    "claim_type": "represented_entity",
                    "role": "Counsel",
                    "organization": "Secondary Disputed Corp",
                    "normalized_organization": "secondary disputed corp",
                    "start_year": None,
                    "end_year": None,
                    "date_scope": "hearing_only",
                    "as_of_date": date(2024, 5, 1),
                    "spicyentities_org_id": None,
                    "spicyentities_org_match_tier": None,
                    "attachment_status": "accepted_at_appearance",
                    "audience": "public",
                },
                # 3) Inverted fiduciary dates (start_year=2024 > end_year=2021) -> review_queue!
                {
                    "claim_id": "c-inv-fiduciary",
                    "witness_key": w_ok,
                    "body_sha": bsha,
                    "byte_start": qs,
                    "byte_end": qe,
                    "evidence_quote": q_acme,
                    "claim_type": "fiduciary",
                    "role": "Trustee",
                    "organization": "Acme Corp",
                    "normalized_organization": "acme corp",
                    "start_year": 2024,
                    "end_year": 2021,
                    "date_scope": "role_exact",
                    "as_of_date": date(2024, 5, 1),
                    "spicyentities_org_id": "org-clean",
                    "spicyentities_org_match_tier": "exact",
                    "attachment_status": "accepted_at_appearance",
                    "audience": "public",
                },
                # 4) Non-signature LEI anchor -> routed to review_queue (NEVER emitted on rel_claim!)
                {
                    "claim_id": "c-lei-anchor",
                    "witness_key": w_ok,
                    "body_sha": bsha,
                    "byte_start": qs,
                    "byte_end": qe,
                    "evidence_quote": q_acme,
                    "claim_type": "fiduciary",
                    "role": "Board Member",
                    "organization": "LEI Corp",
                    "normalized_organization": "lei corp",
                    "start_year": 2020,
                    "end_year": 2023,
                    "date_scope": "role_exact",
                    "as_of_date": date(2024, 5, 1),
                    "spicyentities_org_id": "org-lei-only",
                    "spicyentities_org_match_tier": "exact",
                    "attachment_status": "accepted_at_appearance",
                    "audience": "public",
                },
                # 5 & 6) Two verified claims for same episode -> observation_count == 2!
                {
                    "claim_id": "c-dup-1",
                    "witness_key": w_ok,
                    "body_sha": bsha,
                    "byte_start": qs,
                    "byte_end": qe,
                    "evidence_quote": q_acme,
                    "claim_type": "fiduciary",
                    "role": "Trustee",
                    "organization": "Acme Corp",
                    "normalized_organization": "acme corp",
                    "start_year": 2020,
                    "end_year": 2022,
                    "date_scope": "role_exact",
                    "as_of_date": date(2024, 5, 1),
                    "spicyentities_org_id": "org-clean",
                    "spicyentities_org_match_tier": "exact",
                    "attachment_status": "accepted_at_appearance",
                    "audience": "public",
                },
                {
                    "claim_id": "c-dup-2",
                    "witness_key": w_ok,
                    "body_sha": bsha,
                    "byte_start": qs,
                    "byte_end": qe,
                    "evidence_quote": q_acme,
                    "claim_type": "fiduciary",
                    "role": "Trustee",
                    "organization": "Acme Corp",
                    "normalized_organization": "acme corp",
                    "start_year": 2020,
                    "end_year": 2023,
                    "date_scope": "role_exact",
                    "as_of_date": date(2024, 5, 1),
                    "spicyentities_org_id": "org-clean",
                    "spicyentities_org_match_tier": "exact",
                    "attachment_status": "accepted_at_appearance",
                    "audience": "public",
                },
            ],
            schema=claims_schema,
        ),
    )

    def _matcher(raw: str | None, _norm: str | None) -> _StubMatch | None:
        if raw == "Secondary Disputed Corp":
            return _StubMatch(org_id="org-sec-disputed", match_tier="exact")
        if raw == "Acme Corp":
            return _StubMatch(org_id="org-clean", match_tier="exact")
        if raw == "LEI Corp":
            return _StubMatch(org_id="org-lei-only", match_tier="exact")
        return None

    connector = CtWitnessDisclosuresConnector(
        claims_pin=claims_pin,
        bodies_pin=bodies_pin,
        appearances_pin=appearances_pin,
        expected_parser_version="ct-pdf@2",
        matcher_fn=_matcher,
    )
    out = connector.extract(
        ConnectorContext(
            as_of=date(2026, 12, 23),
            base_tables={
                "linked/organizations": base_dir / "orgs.parquet",
                "linked/people": base_dir / "people.parquet",
                "linked/entity-identifiers": base_dir / "ids.parquet",
            },
            scratch_dir=tmp_path / "scratch",
        )
    )

    rels = out.rel_claim.to_pylist()
    assert len(rels) == 1
    assert rels[0]["relationship_type"] == "fiduciary_of"
    assert rels[0]["object_identifier"] == "ACME11111111"
    assert rels[0]["observation_count"] == 2
    assert rels[0]["valid_through"] == date(2023, 12, 31)

    queues = out.judgement_or_queue.to_pylist()
    assert len(queues) == 4
    by_claim = {json.loads(q["locator"].split("#", 1)[1])["claim_id"]: q for q in queues}
    assert by_claim["c-sec-disputed-active"]["category"] == "ct-disclosure-hearing-hold"
    assert by_claim["c-sec-disputed-replay"]["category"] == "ct-disclosure-hearing-hold"
    assert by_claim["c-inv-fiduciary"]["category"] == "ct-disclosure-invalid-dates"
    assert by_claim["c-lei-anchor"]["category"] == "ct-disclosure-unverified-held"

    # P2-4: mismatched expected_parser_version MUST fail closed!
    with pytest.raises(ValueError, match="Stale parser_version"):
        CtWitnessDisclosuresConnector(
            claims_pin=claims_pin,
            bodies_pin=bodies_pin,
            appearances_pin=appearances_pin,
            expected_parser_version="ct-pdf@999",
        ).extract(
            ConnectorContext(
                as_of=date(2026, 12, 23),
                base_tables={
                    "linked/organizations": base_dir / "orgs.parquet",
                    "linked/people": base_dir / "people.parquet",
                    "linked/entity-identifiers": base_dir / "ids.parquet",
                },
                scratch_dir=tmp_path / "scratch2",
            )
        )


def test_ct_disclosures_p1_exact_v1_manifest_pin_ignores_sibling_v2_decoy(tmp_path: Path) -> None:
    """P1-3 regression: pinning publication.v1.json parses exact SHA-verified bytes even when a
    decoy publication.v2.json sits in the same directory."""
    from spicyentities.connectors.ct_disclosures import (
        _connect_duckdb,
        _register_public_release_v2_or_v1,
    )

    pub_dir = tmp_path / "pub_mix"
    (pub_dir / "tables").mkdir(parents=True)

    orgs_p = pub_dir / "tables" / "organizations.parquet"
    ppl_p = pub_dir / "tables" / "people.parquet"
    ids_p = pub_dir / "tables" / "entity-identifiers.parquet"
    lbls_p = pub_dir / "tables" / "entity-labels.parquet"
    rels_p = pub_dir / "tables" / "projected-relationships.parquet"
    pq.write_table(
        pa.table({
            "org_id": ["org-v1-only"],
            "org_kind": ["sam_registrant"],
            "status": ["active"],
            "audience": ["publishable"],
        }),
        orgs_p,
    )
    pq.write_table(
        pa.table({
            "person_id": ["per-v1"],
            "status": ["active"],
            "audience": ["publishable"],
        }),
        ppl_p,
    )
    pq.write_table(
        pa.table({
            "entity_kind": ["organization"],
            "org_id": ["org-v1-only"],
            "person_id": [None],
            "source_system": ["sam"],
            "source_identifier": ["V1ONLY111111"],
            "is_primary": [True],
            "valid_through": pa.array([None], type=pa.date32()),
            "audience": ["publishable"],
        }),
        ids_p,
    )
    pq.write_table(
        pa.table({
            "entity_kind": ["organization"],
            "entity_id": ["org-v1-only"],
            "label_kind": ["alias"],
            "label": ["V1 Only Org"],
            "audience": ["publishable"],
        }),
        lbls_p,
    )
    pq.write_table(
        pa.table({
            "relationship_type": pa.array([], type=pa.string()),
            "subject_id": pa.array([], type=pa.string()),
            "object_id": pa.array([], type=pa.string()),
            "audience": pa.array([], type=pa.string()),
        }),
        rels_p,
    )

    lock_sha = "7" * 64
    v1_doc = {
        "schemaVersion": "spicyentities.publication.v1",
        "releaseId": "rel-v1-exact",
        "lockSha256": lock_sha,
        "publishedAt": "2026-12-23T00:00:00Z",
        "privacyAudit": {"passed": True},
        "tables": {
            "organizations": {
                "path": "tables/organizations.parquet",
                "audience": "publishable",
                "sha256": sha256(orgs_p.read_bytes()).hexdigest(),
                "bytes": orgs_p.stat().st_size,
                "rows": 1,
            },
            "people": {
                "path": "tables/people.parquet",
                "audience": "publishable",
                "sha256": sha256(ppl_p.read_bytes()).hexdigest(),
                "bytes": ppl_p.stat().st_size,
                "rows": 1,
            },
            "entity_identifiers": {
                "path": "tables/entity-identifiers.parquet",
                "audience": "publishable",
                "sha256": sha256(ids_p.read_bytes()).hexdigest(),
                "bytes": ids_p.stat().st_size,
                "rows": 1,
            },
            "entity_labels": {
                "path": "tables/entity-labels.parquet",
                "audience": "publishable",
                "sha256": sha256(lbls_p.read_bytes()).hexdigest(),
                "bytes": lbls_p.stat().st_size,
                "rows": 1,
            },
            "projected_relationships": {
                "path": "tables/projected-relationships.parquet",
                "audience": "publishable",
                "sha256": sha256(rels_p.read_bytes()).hexdigest(),
                "bytes": rels_p.stat().st_size,
                "rows": 0,
            },
        },
    }
    v1_path = pub_dir / "publication.v1.json"
    v1_bytes = json.dumps(v1_doc).encode("utf-8")
    v1_path.write_bytes(v1_bytes)

    # Plant a corrupt decoy publication.v2.json right next to publication.v1.json!
    (pub_dir / "publication.v2.json").write_text('{"schemaVersion": 2, "broken": true}', encoding="utf-8")

    con = _connect_duckdb(tmp_path / "duckdb-tmp")
    try:
        rel_id, got_lock = _register_public_release_v2_or_v1(
            con,
            publication_pin={"path": str(v1_path), "sha256": sha256(v1_bytes).hexdigest()},
            expected_lock=lock_sha,
        )
        assert rel_id == "rel-v1-exact"
        assert got_lock == lock_sha
        rows = con.execute("SELECT org_id FROM organizations").fetchall()
        assert rows == [("org-v1-only",)]
    finally:
        con.close()
