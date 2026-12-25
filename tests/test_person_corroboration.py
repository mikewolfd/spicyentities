"""Comprehensive unit & negative-control tests for `spicyentities.person_corroboration`."""

from __future__ import annotations

import ast
import gzip
import json
import os
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from spicyentities import guards, person_corroboration as pc
from spicyentities.paths import REPO_ROOT
from spicyentities.precision import make_json_audit_validator

# --- Minimal In-Memory Catalog Builder for Deterministic Unit Tests -------------------------------

_PEOPLE_SCHEMA = pa.schema(
    [
        ("person_id", pa.string()),
        ("canonical_name", pa.string()),
        ("normalized_name", pa.string()),
        ("birth_year", pa.int64()),
        ("primary_role", pa.string()),
        ("status", pa.string()),
        ("audience", pa.string()),
    ]
)

_IDENT_SCHEMA = pa.schema(
    [
        ("entity_kind", pa.string()),
        ("source_system", pa.string()),
        ("source_identifier", pa.string()),
        ("person_id", pa.string()),
        ("org_id", pa.string()),
        ("is_primary", pa.bool_()),
        ("valid_from", pa.date32()),
        ("valid_through", pa.date32()),
        ("audience", pa.string()),
    ]
)

_LABEL_SCHEMA = pa.schema(
    [
        ("entity_id", pa.string()),
        ("label_kind", pa.string()),
        ("label", pa.string()),
        ("tenure", pa.int64()),
        ("entity_kind", pa.string()),
        ("valid_from", pa.date32()),
        ("valid_through", pa.date32()),
    ]
)

_ORG_SCHEMA = pa.schema(
    [
        ("org_id", pa.string()),
        ("canonical_name", pa.string()),
        ("org_kind", pa.string()),
        ("parent_org_id", pa.string()),
        ("state", pa.string()),
        ("country", pa.string()),
        ("status", pa.string()),
        ("audience", pa.string()),
    ]
)

_PROJ_REL_SCHEMA = pa.schema(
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
        ("date_precision", pa.string()),
        ("conflict", pa.bool_()),
        ("audience", pa.string()),
        ("observation_span_mismatch", pa.bool_()),
    ]
)

_REDIR_SCHEMA = pa.schema(
    [
        ("superseded_id", pa.string()),
        ("entity_kind", pa.string()),
        ("current_id", pa.string()),
        ("reason", pa.string()),
        ("since", pa.date32()),
    ]
)

_ER_SCHEMA = pa.schema(
    [
        ("entity_id", pa.string()),
        ("entity_kind", pa.string()),
        ("status", pa.string()),
        ("resolution_status", pa.string()),
        ("current_entity_id", pa.string()),
        ("successor_entity_ids", pa.large_string()),
        ("current_successor_entity_ids", pa.string()),
        ("audience", pa.string()),
        ("as_of", pa.date32()),
    ]
)


def _person(
    pid: str,
    name: str,
    *,
    birth_year: int | None = None,
    primary_role: str = "hearing_witness",
    status: str = "active",
    audience: str = "publishable",
) -> dict[str, Any]:
    return {
        "person_id": pid,
        "canonical_name": name,
        "normalized_name": name.lower(),
        "birth_year": birth_year,
        "primary_role": primary_role,
        "status": status,
        "audience": audience,
    }


def _ident(
    system: str,
    ident: str,
    *,
    person_id: str | None = None,
    org_id: str | None = None,
    entity_kind: str | None = None,
    is_primary: bool = True,
    valid_from: date | None = None,
    valid_through: date | None = None,
    audience: str = "publishable",
) -> dict[str, Any]:
    kind = entity_kind or ("person" if person_id is not None else "organization")
    return {
        "entity_kind": kind,
        "source_system": system,
        "source_identifier": ident,
        "person_id": person_id,
        "org_id": org_id,
        "is_primary": is_primary,
        "valid_from": valid_from,
        "valid_through": valid_through,
        "audience": audience,
    }


def _org(
    oid: str,
    name: str,
    *,
    org_kind: str = "federal_agency",
    status: str = "active",
    audience: str = "publishable",
) -> dict[str, Any]:
    return {
        "org_id": oid,
        "canonical_name": name,
        "org_kind": org_kind,
        "parent_org_id": None,
        "state": None,
        "country": "US",
        "status": status,
        "audience": audience,
    }


def _rel(
    subj_sys: str,
    subj_id: str,
    subj_pid: str,
    rel_type: str,
    obj_sys: str,
    obj_id: str,
    obj_oid: str,
    *,
    valid_from: date | None = date(2024, 5, 1),
    valid_through: date | None = date(2024, 5, 1),
    is_current: bool = False,
    date_precision: str = "exact_day",
    conflict: bool = False,
    audience: str = "publishable",
) -> dict[str, Any]:
    return {
        "relationship_key": f"{subj_sys}:{subj_id}|{rel_type}|{obj_sys}:{obj_id}",
        "as_of": date(2026, 12, 24),
        "relationship_type": rel_type,
        "subject_kind": "person",
        "subject_system": subj_sys,
        "subject_identifier": subj_id,
        "subject_entity_id": subj_pid,
        "object_kind": "organization",
        "object_system": obj_sys,
        "object_identifier": obj_id,
        "object_entity_id": obj_oid,
        "role_detail": "Director",
        "valid_from": valid_from,
        "valid_through": valid_through,
        "is_current": is_current,
        "assumed_open": False,
        "asserted_by": "test:fixture",
        "episode_count": 1,
        "date_precision": date_precision,
        "conflict": conflict,
        "audience": audience,
        "observation_span_mismatch": False,
    }


def _judgement(
    left: tuple[str, str],
    right: tuple[str, str],
    *,
    verdict: str = "negative",
    method_version: str = "test-prior@v1",
    actor: str = "owner:test",
    retracted_at: datetime | None = None,
    audience: str = "internal_evidence_only",
) -> dict[str, Any]:
    (ls, li), (rs, ri) = sorted((left, right))
    ts = datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    return {
        "judgement_id": guards.judgement_id("person", (ls, li), (rs, ri), ts),
        "entity_kind": "person",
        "left_source_system": ls,
        "left_source_identifier": li,
        "right_source_system": rs,
        "right_source_identifier": ri,
        "judgement": verdict,
        "evidence_grade": "E4",
        "method_version": method_version,
        "actor": actor,
        "created_at": ts,
        "retracted_at": retracted_at,
        "rationale": "fixture judgement",
        "audience": audience,
    }


def _queue_row(
    category: str,
    left: tuple[str, str],
    right: tuple[str, str] | None = None,
    *,
    disposition: str = "held",
    ruling: str = "owner-witness-quarantine-held",
) -> dict[str, Any]:
    return {
        "queue_id": f"rq-{left[1][:12]}",
        "category": category,
        "reason": "fixture hold",
        "entity_kind": "person",
        "left_source_system": left[0],
        "left_source_identifier": left[1],
        "right_source_system": right[0] if right else None,
        "right_source_identifier": right[1] if right else None,
        "proposed": "hold",
        "evidence_grade": None,
        "method_version": "fixture@v1",
        "locator": "fixture:1",
        "detail": "fixture",
        "source_sha256": "0" * 64,
        "disposition": disposition,
        "ruling": ruling,
    }


def _catalog(
    *,
    people: list[dict[str, Any]],
    identifiers: list[dict[str, Any]],
    projected_relationships: list[dict[str, Any]],
    organizations: list[dict[str, Any]],
    labels: list[dict[str, Any]] | None = None,
    judgements: list[dict[str, Any]] | None = None,
    review_queue: list[dict[str, Any]] | None = None,
    redirects: list[dict[str, Any]] | None = None,
    entity_resolution: list[dict[str, Any]] | None = None,
) -> pc.CatalogTables:
    return pc.CatalogTables(
        people=pa.Table.from_pylist(people, schema=_PEOPLE_SCHEMA),
        entity_identifiers=pa.Table.from_pylist(identifiers, schema=_IDENT_SCHEMA),
        entity_labels=pa.Table.from_pylist(labels or [], schema=_LABEL_SCHEMA),
        entity_judgements=pa.Table.from_pylist(judgements or [], schema=pc.ENTITY_JUDGEMENTS_SCHEMA),
        projected_relationships=pa.Table.from_pylist(projected_relationships, schema=_PROJ_REL_SCHEMA),
        review_queue=pa.Table.from_pylist(review_queue or [], schema=pc.REVIEW_QUEUE_SCHEMA),
        organizations=pa.Table.from_pylist(organizations, schema=_ORG_SCHEMA),
        entity_redirects=pa.Table.from_pylist(redirects or [], schema=_REDIR_SCHEMA) if redirects else None,
        entity_resolution=(
            pa.Table.from_pylist(entity_resolution, schema=_ER_SCHEMA) if entity_resolution else None
        ),
    )


# --- 1. Structural, Privacy & Fail-Closed Guardrail Tests -----------------------------------------


def test_zero_ledger_imports_and_no_corpfam_reads() -> None:
    """Verify person_corroboration.py NEVER imports Ledger or references ledger writes."""
    src_path = Path(pc.__file__).resolve()
    tree = ast.parse(src_path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert "ledger" not in alias.name.lower(), f"Forbidden ledger import: {alias.name}"
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            assert "ledger" not in mod.lower(), f"Forbidden ledger import: from {mod}"
            for alias in node.names:
                assert alias.name.lower() != "ledger", f"Forbidden Ledger import from {mod}"


def test_config_refuses_publishable_audience_and_invalid_emit_mode() -> None:
    with pytest.raises(ValueError, match="internal_evidence_only"):
        pc.CorroborationConfig(audience="publishable")
    with pytest.raises(ValueError, match="emit_mode"):
        pc.CorroborationConfig(emit_mode="auto_publish")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="temporal bounds"):
        pc.CorroborationConfig(tight_gap_years=10.0, max_temporal_gap_years=5.0)


def test_write_outputs_refuses_repo_root() -> None:
    cat = _catalog(people=[], identifiers=[], projected_relationships=[], organizations=[])
    res = pc.run_person_corroboration(cat)
    with pytest.raises(ValueError, match="repository root"):
        res.write_outputs(REPO_ROOT / "tmp_forbidden_out")


def test_default_review_queue_mode_vs_internal_judgements_schema(tmp_path: Path) -> None:
    org_id = "org:0000000000000001"
    cat = _catalog(
        people=[
            _person("person:w1", "Bill Smith"),
            _person("person:t1", "WILLIAM SMITH", primary_role="executive_official"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "1111111111111111", person_id="person:w1"),
            _ident("opm_plum_appointee", "plum:2024:aaaaaaaaaaaaaaaa", person_id="person:t1"),
        ],
        organizations=[_org(org_id, "Appalachian Regional Commission")],
        projected_relationships=[
            _rel(
                "ct_witness_appearance",
                "1111111111111111",
                "person:w1",
                "testified_representing",
                "federal_agencies",
                "arc",
                org_id,
                valid_from=date(2024, 6, 1),
                valid_through=date(2024, 6, 1),
            ),
            _rel(
                "opm_plum_appointee",
                "plum:2024:aaaaaaaaaaaaaaaa",
                "person:t1",
                "appointed_to",
                "federal_agencies",
                "arc",
                org_id,
                valid_from=date(2023, 1, 15),
                valid_through=None,
                is_current=True,
            ),
        ],
    )

    # Default mode: emit_mode == "review_queue" keeps judgements empty!
    res_rq = pc.run_person_corroboration(cat)
    assert res_rq.config.audience == "internal_evidence_only"
    assert res_rq.config.emit_mode == "review_queue"
    assert len(res_rq.proposals) == 1
    assert res_rq.proposed_judgements.num_rows == 1
    assert res_rq.judgements.num_rows == 0
    assert res_rq.review_queue.num_rows == 1
    rq_row = res_rq.review_queue.to_pylist()[0]
    assert rq_row["category"] == pc.CATEGORY_PROPOSED
    assert rq_row["disposition"] == "open"
    assert rq_row["ruling"] == "pending-review"

    # Explicit internal_judgements mode: emits exact 14-col schema, still strictly internal_evidence_only!
    res_ij = pc.run_person_corroboration(cat, pc.CorroborationConfig(emit_mode="internal_judgements"))
    assert res_ij.judgements.schema == pc.ENTITY_JUDGEMENTS_SCHEMA
    assert tuple(res_ij.judgements.column_names) == guards.JUDGEMENT_COLUMNS
    assert res_ij.judgements.num_rows == 1
    jrow = res_ij.judgements.to_pylist()[0]
    assert jrow["entity_kind"] == "person"
    assert jrow["left_source_system"] == "ct_witness_appearance"
    assert jrow["right_source_system"] == "opm_plum_appointee"
    assert (jrow["left_source_system"], jrow["left_source_identifier"]) < (
        jrow["right_source_system"],
        jrow["right_source_identifier"],
    )
    assert jrow["judgement"] == "positive"
    assert jrow["evidence_grade"] == "E4"
    assert jrow["actor"] == "person-corroboration@v1"
    assert jrow["method_version"] == "person-corrob-opm_plum-overlap_or_gap_le_5y@v1"
    assert jrow["retracted_at"] is None
    assert jrow["audience"] == "internal_evidence_only"
    rat = json.loads(jrow["rationale"])
    assert rat["shared_org_id"] == org_id
    assert rat["name_match_kind"] == "nickname_given_surname"
    assert rat["temporal_gap_years"] == 0.0
    assert rat["witness_evidence_locator"]
    assert rat["target_evidence_locator"]

    written = res_rq.write_outputs(tmp_path / "out_dryrun")
    assert Path(written["proposed_judgements"]).is_file()
    assert Path(written["entity_judgements"]).is_file()
    assert Path(written["review_queue"]).is_file()
    assert Path(written["summary"]).is_file()


# --- 2. Positive Org+Time, EDGAR SEC S16, Window Separation & Pluggable Seed-v73 Pools ------------


def test_sec_s16_edgar_surname_first_and_multi_role_deduplication() -> None:
    org_id = "org:0000000000000002"
    cat = _catalog(
        people=[
            _person("person:w1", "Jeff Bezos"),
            _person("person:s1", "BEZOS JEFFREY P", primary_role="sec_insider"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "2222222222222222", person_id="person:w1"),
            _ident("sec_person", "0001043298", person_id="person:s1"),
        ],
        organizations=[_org(org_id, "AMAZON COM INC", org_kind="sec_registrant")],
        projected_relationships=[
            _rel(
                "ct_witness_appearance",
                "2222222222222222",
                "person:w1",
                "testified_representing",
                "sec",
                "0001018724",
                org_id,
                valid_from=date(2020, 7, 29),
                valid_through=date(2020, 7, 29),
            ),
            _rel(
                "sec_person",
                "0001043298",
                "person:s1",
                "director_of",
                "sec",
                "0001018724",
                org_id,
                valid_from=date(2024, 1, 1),
                valid_through=None,
                is_current=True,
            ),
            _rel(
                "sec_person",
                "0001043298",
                "person:s1",
                "officer_of",
                "sec",
                "0001018724",
                org_id,
                valid_from=date(2024, 1, 1),
                valid_through=None,
                is_current=True,
            ),
        ],
    )
    res = pc.run_person_corroboration(cat)
    assert len(res.proposals) == 1
    p = res.proposals[0]
    assert p.pool_slug == "sec_s16"
    assert p.window_tier == pc.WINDOW_TIER_TIGHT
    assert p.target_relationship_types == ("director_of", "officer_of")
    assert p.left_source_system == "ct_witness_appearance"
    assert p.right_source_system == "sec_person"


def test_temporal_window_tiers_and_undated_separation() -> None:
    org_id = "org:0000000000000003"
    cat = _catalog(
        people=[
            _person("person:w_tight", "Alice Mercer"),
            _person("person:t_tight", "ALICE MERCER", primary_role="executive_official"),
            _person("person:w_mid", "Brenda Holloway"),
            _person("person:t_mid", "BRENDA HOLLOWAY", primary_role="executive_official"),
            _person("person:w_old", "Charles Whitaker"),
            _person("person:t_old", "CHARLES WHITAKER", primary_role="executive_official"),
            _person("person:w_unk", "Diana Prescott"),
            _person("person:t_unk", "DIANA PRESCOTT", primary_role="executive_official"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "3000000000000001", person_id="person:w_tight"),
            _ident("opm_plum_appointee", "plum:2024:3000000000000001", person_id="person:t_tight"),
            _ident("ct_witness_appearance", "3000000000000002", person_id="person:w_mid"),
            _ident("opm_plum_appointee", "plum:2024:3000000000000002", person_id="person:t_mid"),
            _ident("ct_witness_appearance", "3000000000000003", person_id="person:w_old"),
            _ident("opm_plum_appointee", "plum:2024:3000000000000003", person_id="person:t_old"),
            _ident("ct_witness_appearance", "3000000000000004", person_id="person:w_unk"),
            _ident("opm_plum_appointee", "plum:2024:3000000000000004", person_id="person:t_unk"),
        ],
        organizations=[_org(org_id, "Energy Department")],
        projected_relationships=[
            # Tight: 2 years apart
            _rel("ct_witness_appearance", "3000000000000001", "person:w_tight", "testified_representing", "federal_agencies", "doe", org_id, valid_from=date(2022, 1, 10), valid_through=date(2022, 1, 10)),
            _rel("opm_plum_appointee", "plum:2024:3000000000000001", "person:t_tight", "appointed_to", "federal_agencies", "doe", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
            # Bounded 6-20y: 10 years apart
            _rel("ct_witness_appearance", "3000000000000002", "person:w_mid", "testified_representing", "federal_agencies", "doe", org_id, valid_from=date(2014, 5, 1), valid_through=date(2014, 5, 1)),
            _rel("opm_plum_appointee", "plum:2024:3000000000000002", "person:t_mid", "appointed_to", "federal_agencies", "doe", org_id, valid_from=date(2024, 5, 1), valid_through=date(2024, 5, 1)),
            # Exceeds 20y: 26 years apart -> held
            _rel("ct_witness_appearance", "3000000000000003", "person:w_old", "testified_representing", "federal_agencies", "doe", org_id, valid_from=date(1998, 5, 1), valid_through=date(1998, 5, 1)),
            _rel("opm_plum_appointee", "plum:2024:3000000000000003", "person:t_old", "appointed_to", "federal_agencies", "doe", org_id, valid_from=date(2024, 5, 1), valid_through=date(2024, 5, 1)),
            # Undated endpoint (date_precision="unknown" with placeholder 2024-01-01!) -> MUST NOT enter proposals!
            _rel("ct_witness_appearance", "3000000000000004", "person:w_unk", "testified_representing", "federal_agencies", "doe", org_id, valid_from=date(2024, 1, 1), valid_through=date(2024, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:3000000000000004", "person:t_unk", "appointed_to", "federal_agencies", "doe", org_id, valid_from=date(2024, 5, 1), valid_through=date(2024, 5, 1)),
        ],
    )
    res = pc.run_person_corroboration(cat)
    by_w = {p.witness_person_id: p for p in res.proposals}
    assert set(by_w.keys()) == {"person:w_tight", "person:w_mid"}
    assert by_w["person:w_tight"].window_tier == pc.WINDOW_TIER_TIGHT
    assert by_w["person:w_mid"].window_tier == pc.WINDOW_TIER_BOUNDED

    rq_by_cat = {r["category"]: r for r in res.review_queue.to_pylist()}
    assert pc.CATEGORY_TEMPORAL_GAP in rq_by_cat
    assert pc.CATEGORY_UNDATED in rq_by_cat
    assert res.summary["undated_review_by_pool"]["opm_plum"] == 1


def test_pluggable_seed_v73_extra_pools_and_org_redirects() -> None:
    old_org = "org:0000000000000098"
    canon_org = "org:0000000000000099"
    cat = _catalog(
        people=[_person("person:w_faca", "Evelyn Caldwell")],
        identifiers=[_ident("ct_witness_appearance", "4444444444444444", person_id="person:w_faca")],
        organizations=[
            _org(old_org, "Old Advisory Board", status="merged"),
            _org(canon_org, "Federal Advisory Committee X"),
        ],
        redirects=[
            {
                "superseded_id": old_org,
                "entity_kind": "organization",
                "current_id": canon_org,
                "reason": "merged",
                "since": date(2024, 1, 1),
            }
        ],
        projected_relationships=[
            _rel(
                "ct_witness_appearance",
                "4444444444444444",
                "person:w_faca",
                "testified_representing",
                "federal_agencies",
                "faca-x",
                old_org,  # superseded org redirects to canon_org!
                valid_from=date(2024, 3, 1),
                valid_through=date(2024, 3, 1),
            )
        ],
    )
    faca_pool = pc.PersonOrgPool(
        pool_slug="gsa_faca",
        source_systems=("person_mention",),
        relationship_types=("faca_committee_member_of",),
        affiliations=[
            pc.PersonOrgAffiliation(
                person_id="person:faca_1",
                source_system="person_mention",
                source_identifier="gsa-faca:abcdef0123456789",
                org_id=canon_org,
                relationship_type="faca_committee_member_of",
                valid_from=date(2023, 1, 1),
                valid_through=date(2025, 1, 1),
                canonical_name="Evelyn R. Caldwell",
                evidence_locator="gsa-faca:members#row-42",
            )
        ],
    )
    res = pc.run_person_corroboration(cat, pc.CorroborationConfig(extra_pools=(faca_pool,)))
    assert len(res.proposals) == 1
    assert res.proposals[0].pool_slug == "gsa_faca"
    assert res.proposals[0].shared_org_id == canon_org
    assert res.proposals[0].target_evidence_locator == "gsa-faca:members#row-42"


# --- 3. Planted Negative Controls (All Must Emit Zero False Positives!) ---------------------------


@pytest.mark.parametrize(
    ("witness_name", "target_name"),
    [
        ("John A. Smith Jr.", "John A. Smith Sr."),
        ("Robert Vance II", "Robert Vance III"),
        ("J. Smith", "John Smith"),
        ("J. A. Smith", "John A. Smith"),
        ("John Smith", "J. Smith"),
        ("Smith", "John Smith"),
        ("Committee Staff", "Committee Staff"),
        ("John A. Smith", "John B. Smith"),
        ("John Alan Smith", "John Brian Smith"),
        ("A. Michael Smith", "B. Michael Smith"),
        # P1-2: ambiguous sibling nicknames must never merge!
        ("Ted Smith", "Ned Smith"),
        ("Ted Smith", "Ed Smith"),
        ("Hank Smith", "Harry Smith"),
        ("Kate Smith", "Kathy Smith"),
    ],
)
def test_planted_negative_name_and_suffix_controls(witness_name: str, target_name: str) -> None:
    org_id = "org:0000000000000010"
    cat = _catalog(
        people=[
            _person("person:w1", witness_name),
            _person("person:t1", target_name, primary_role="executive_official"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "5000000000000001", person_id="person:w1"),
            _ident("opm_plum_appointee", "plum:2024:5000000000000001", person_id="person:t1"),
        ],
        organizations=[_org(org_id, "Commerce Department")],
        projected_relationships=[
            _rel("ct_witness_appearance", "5000000000000001", "person:w1", "testified_representing", "federal_agencies", "doc", org_id),
            _rel("opm_plum_appointee", "plum:2024:5000000000000001", "person:t1", "appointed_to", "federal_agencies", "doc", org_id),
        ],
    )
    res = pc.run_person_corroboration(cat)
    assert res.proposals == [], f"Planted negative ({witness_name!r} vs {target_name!r}) must NOT match"


def test_planted_negative_hidden_label_middle_and_suffix_conflict() -> None:
    """Even when canonical names omit middle/suffix, conflicting entity-labels MUST block match."""
    org_id = "org:0000000000000011"
    cat = _catalog(
        people=[
            _person("person:w1", "Thomas Anderson"),
            _person("person:t1", "Thomas Anderson", primary_role="executive_official"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "5100000000000001", person_id="person:w1"),
            _ident("opm_plum_appointee", "plum:2024:5100000000000001", person_id="person:t1"),
        ],
        labels=[
            {"entity_id": "person:w1", "label_kind": "alias", "label": "Thomas A. Anderson Jr.", "tenure": None, "entity_kind": "person", "valid_from": None, "valid_through": None},
            {"entity_id": "person:t1", "label_kind": "alias", "label": "Thomas B. Anderson Sr.", "tenure": None, "entity_kind": "person", "valid_from": None, "valid_through": None},
        ],
        organizations=[_org(org_id, "Treasury Department")],
        projected_relationships=[
            _rel("ct_witness_appearance", "5100000000000001", "person:w1", "testified_representing", "federal_agencies", "treas", org_id),
            _rel("opm_plum_appointee", "plum:2024:5100000000000001", "person:t1", "appointed_to", "federal_agencies", "treas", org_id),
        ],
    )
    res = pc.run_person_corroboration(cat)
    assert res.proposals == []


def test_planted_negative_mher_homonym_tie_same_org() -> None:
    """Two distinct witnesses named Jane Doe at same org -> AMBIGUOUS -> review_queue, 0 proposals."""
    org_id = "org:0000000000000012"
    cat = _catalog(
        people=[
            _person("person:w1", "Jane Doe"),
            _person("person:w2", "Jane Doe"),
            _person("person:t1", "JANE DOE", primary_role="executive_official"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "5200000000000001", person_id="person:w1"),
            _ident("ct_witness_appearance", "5200000000000002", person_id="person:w2"),
            _ident("opm_plum_appointee", "plum:2024:5200000000000001", person_id="person:t1"),
        ],
        organizations=[_org(org_id, "Interior Department")],
        projected_relationships=[
            _rel("ct_witness_appearance", "5200000000000001", "person:w1", "testified_representing", "federal_agencies", "doi", org_id, valid_from=date(2023, 5, 1), valid_through=date(2023, 5, 1)),
            _rel("ct_witness_appearance", "5200000000000002", "person:w2", "testified_representing", "federal_agencies", "doi", org_id, valid_from=date(2024, 5, 1), valid_through=date(2024, 5, 1)),
            _rel("opm_plum_appointee", "plum:2024:5200000000000001", "person:t1", "appointed_to", "federal_agencies", "doi", org_id, valid_from=date(2024, 1, 1), valid_through=None, is_current=True),
        ],
    )
    res = pc.run_person_corroboration(cat)
    assert res.proposals == []
    cats = [r["category"] for r in res.review_queue.to_pylist()]
    assert cats == [pc.CATEGORY_AMBIGUOUS, pc.CATEGORY_AMBIGUOUS]


def test_planted_negative_conflicting_bioguide_and_sec_person_cik() -> None:
    """Conflicting once_per_entity anchors (two bioguides or two sec_person CIKs) MUST fail closed."""
    org_id = "org:0000000000000013"
    cat = _catalog(
        people=[
            _person("person:w_bio", "Samuel Adams"),
            _person("person:t_bio", "SAMUEL ADAMS", primary_role="executive_official"),
            _person("person:w_sec", "Rachel Green"),
            _person("person:t_sec", "GREEN RACHEL", primary_role="sec_insider"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "5300000000000001", person_id="person:w_bio"),
            _ident("bioguide", "A000001", person_id="person:w_bio", valid_from=date(2015, 1, 3)),
            _ident("opm_plum_appointee", "plum:2024:5300000000000001", person_id="person:t_bio"),
            _ident("bioguide", "A000002", person_id="person:t_bio", valid_from=date(2017, 1, 3)),
            _ident("ct_witness_appearance", "5300000000000002", person_id="person:w_sec"),
            _ident("sec_person", "0000111111", person_id="person:w_sec"),
            _ident("sec_person", "0000222222", person_id="person:t_sec"),
        ],
        organizations=[_org(org_id, "Acme Federal Corp", org_kind="sec_registrant")],
        projected_relationships=[
            _rel("ct_witness_appearance", "5300000000000001", "person:w_bio", "testified_representing", "federal_agencies", "acme", org_id),
            _rel("opm_plum_appointee", "plum:2024:5300000000000001", "person:t_bio", "appointed_to", "federal_agencies", "acme", org_id),
            _rel("ct_witness_appearance", "5300000000000002", "person:w_sec", "testified_representing", "sec", "0000999999", org_id),
            _rel("sec_person", "0000222222", "person:t_sec", "director_of", "sec", "0000999999", org_id),
        ],
    )
    res = pc.run_person_corroboration(cat)
    assert res.proposals == []
    rq_rows = res.review_queue.to_pylist()
    assert len(rq_rows) == 2
    assert all(r["category"] == pc.CATEGORY_COMPONENT_CONFLICT for r in rq_rows)


def test_planted_negative_witness_revision_holds_rep_holds_and_quarantine() -> None:
    """100% of WITNESS_REVISION_HOLDS, REPRESENTATION_HOLDS, and open quarantine holds excluded."""
    org_id = "org:0000000000000014"
    rev_hold_wk = guards.WITNESS_REVISION_HOLDS[0]
    rep_hold_wk = guards.REPRESENTATION_HOLDS[0]
    quar_wk = "5400000000000099"
    cat = _catalog(
        people=[
            _person("person:w_rev", "Martha Stewart"),
            _person("person:t_rev", "MARTHA STEWART", primary_role="executive_official"),
            _person("person:w_rep", "Peter Parker"),
            _person("person:t_rep", "PETER PARKER", primary_role="executive_official"),
            _person("person:w_quar", "Bruce Wayne"),
            _person("person:t_quar", "BRUCE WAYNE", primary_role="executive_official"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", rev_hold_wk, person_id="person:w_rev"),
            _ident("opm_plum_appointee", "plum:2024:5400000000000001", person_id="person:t_rev"),
            _ident("ct_witness_appearance", rep_hold_wk, person_id="person:w_rep"),
            _ident("opm_plum_appointee", "plum:2024:5400000000000002", person_id="person:t_rep"),
            _ident("ct_witness_appearance", quar_wk, person_id="person:w_quar"),
            _ident("opm_plum_appointee", "plum:2024:5400000000000003", person_id="person:t_quar"),
        ],
        organizations=[_org(org_id, "Small Business Administration")],
        review_queue=[
            _queue_row(
                "identity-review-quarantine",
                ("ct_witness_appearance", quar_wk),
                ("lda_lobbyist", "999999"),
                disposition="held",
                ruling="owner-witness-quarantine-held",
            )
        ],
        projected_relationships=[
            _rel("ct_witness_appearance", rev_hold_wk, "person:w_rev", "testified_representing", "federal_agencies", "sba", org_id),
            _rel("opm_plum_appointee", "plum:2024:5400000000000001", "person:t_rev", "appointed_to", "federal_agencies", "sba", org_id),
            _rel("ct_witness_appearance", rep_hold_wk, "person:w_rep", "testified_representing", "federal_agencies", "sba", org_id),
            _rel("opm_plum_appointee", "plum:2024:5400000000000002", "person:t_rep", "appointed_to", "federal_agencies", "sba", org_id),
            _rel("ct_witness_appearance", quar_wk, "person:w_quar", "testified_representing", "federal_agencies", "sba", org_id),
            _rel("opm_plum_appointee", "plum:2024:5400000000000003", "person:t_quar", "appointed_to", "federal_agencies", "sba", org_id),
        ],
    )
    res = pc.run_person_corroboration(cat)
    assert res.proposals == []
    assert res.summary["diagnostics"]["excluded_witness_revision_or_rep_hold_edges"] == 2
    assert res.summary["diagnostics"]["excluded_quarantined_witness_edges"] == 1


def test_planted_negative_prior_negative_contradiction_routes_to_contradicts_negative() -> None:
    org_id = "org:0000000000000015"
    cat = _catalog(
        people=[
            _person("person:w1", "Walter Jones"),
            _person("person:t1", "WALTER JONES", primary_role="executive_official"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "5500000000000001", person_id="person:w1"),
            _ident("opm_plum_appointee", "plum:2024:5500000000000001", person_id="person:t1"),
        ],
        judgements=[
            _judgement(
                ("ct_witness_appearance", "5500000000000001"),
                ("opm_plum_appointee", "plum:2024:5500000000000001"),
                verdict="negative",
            )
        ],
        organizations=[_org(org_id, "Labor Department")],
        projected_relationships=[
            _rel("ct_witness_appearance", "5500000000000001", "person:w1", "testified_representing", "federal_agencies", "dol", org_id),
            _rel("opm_plum_appointee", "plum:2024:5500000000000001", "person:t1", "appointed_to", "federal_agencies", "dol", org_id),
        ],
    )
    res = pc.run_person_corroboration(cat)
    assert res.proposals == []
    rq_rows = res.review_queue.to_pylist()
    assert len(rq_rows) == 1
    assert rq_rows[0]["category"] == pc.CATEGORY_CONTRADICTS_NEGATIVE


def test_planted_negative_internal_evidence_only_witness_non_elevation() -> None:
    """Private-citizen / internal_evidence_only witness stays internal_evidence_only and flagged."""
    org_id = "org:0000000000000016"
    cat = _catalog(
        people=[
            _person("person:w_priv", "Hannah Abbott", audience="internal_evidence_only"),
            _person("person:t_pub", "HANNAH ABBOTT", primary_role="executive_official", audience="publishable"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "5600000000000001", person_id="person:w_priv", audience="internal_evidence_only"),
            _ident("opm_plum_appointee", "plum:2024:5600000000000001", person_id="person:t_pub", audience="publishable"),
        ],
        organizations=[_org(org_id, "Education Department")],
        projected_relationships=[
            _rel("ct_witness_appearance", "5600000000000001", "person:w_priv", "testified_representing", "federal_agencies", "ed", org_id, audience="internal_evidence_only"),
            _rel("opm_plum_appointee", "plum:2024:5600000000000001", "person:t_pub", "appointed_to", "federal_agencies", "ed", org_id, audience="publishable"),
        ],
    )
    res = pc.run_person_corroboration(cat, pc.CorroborationConfig(emit_mode="internal_judgements"))
    assert len(res.proposals) == 1
    assert res.proposals[0].private_witness_guard is True
    assert res.proposals[0].witness_audience == "internal_evidence_only"
    assert res.proposals[0].effective_audience == "internal_evidence_only"
    jrow = res.judgements.to_pylist()[0]
    assert jrow["audience"] == "internal_evidence_only"
    assert json.loads(jrow["rationale"])["private_witness_guard"] is True


def test_planted_negative_no_name_only_mega_chamber_sec_trust_or_judicial_nonprofit() -> None:
    """Verify 4 structural blockers: no-shared-org, mega-chamber, SEC trust/10% owner, Daniel Anderl judge."""
    org_a = "org:0000000000000021"
    org_b = "org:0000000000000022"
    org_senate = "org:0000000000000023"
    org_house = "org:0000000000000024"
    org_trust = "org:0000000000000025"
    org_nonprofit = "org:0000000000000026"
    cat = _catalog(
        people=[
            # Different orgs (name-only)
            _person("person:w_noorg", "Laura Palmer"),
            _person("person:t_noorg", "LAURA PALMER", primary_role="executive_official"),
            # Mega-chambers (Senate & House)
            _person("person:w_sen", "Dale Cooper"),
            _person("person:t_sen", "DALE COOPER", primary_role="lobbyist"),
            _person("person:w_hou", "Gordon Cole"),
            _person("person:t_hou", "GORDON COLE", primary_role="lobbyist"),
            # SEC 10% owner + SEC reporting trust
            _person("person:w_sec10", "Audrey Horne"),
            _person("person:t_sec10", "HORNE AUDREY", primary_role="sec_insider"),
            _person("person:w_trust", "Benjamin Horne"),
            _person("person:t_trust", "HORNE BENJAMIN", primary_role="sec_insider"),
            # Daniel Anderl judge -> nonprofit_officer_or_director_of
            _person("person:w_judge", "Harry Truman", primary_role="judge"),
            _person("person:t_judge", "Harry Truman", primary_role="lobbyist"),
            # Birth year conflict
            _person("person:w_by", "Leo Johnson", birth_year=1950),
            _person("person:t_by", "LEO JOHNSON", birth_year=1979, primary_role="executive_official"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "6000000000000001", person_id="person:w_noorg"),
            _ident("opm_plum_appointee", "plum:2024:6000000000000001", person_id="person:t_noorg"),
            _ident("ct_witness_appearance", "6000000000000002", person_id="person:w_sen"),
            _ident("lda_lobbyist", "600001", person_id="person:t_sen"),
            _ident("ct_witness_appearance", "6000000000000003", person_id="person:w_hou"),
            _ident("lda_lobbyist", "600002", person_id="person:t_hou"),
            _ident("ct_witness_appearance", "6000000000000004", person_id="person:w_sec10"),
            _ident("sec_person", "0006000004", person_id="person:t_sec10"),
            _ident("ct_witness_appearance", "6000000000000005", person_id="person:w_trust"),
            _ident("sec_person", "0006000005", person_id="person:t_trust"),
            _ident("ct_witness_appearance", "6000000000000006", person_id="person:w_judge"),
            _ident("fjc", "1388001", person_id="person:w_judge"),
            _ident("lda_lobbyist", "600006", person_id="person:t_judge"),
            _ident("ct_witness_appearance", "6000000000000007", person_id="person:w_by"),
            _ident("opm_plum_appointee", "plum:2024:6000000000000007", person_id="person:t_by"),
        ],
        organizations=[
            _org(org_a, "Agency Alpha"),
            _org(org_b, "Agency Beta"),
            _org(org_senate, "United States Senate", org_kind="legislative_body"),
            _org(org_house, "U.S. House of Representatives", org_kind="federal_agency"),
            _org(org_trust, "Horne Family Trust", org_kind="sec_reporting_trust"),
            _org(org_nonprofit, "Civic Nonprofit Foundation", org_kind="irs_exempt_organization"),
        ],
        projected_relationships=[
            _rel("ct_witness_appearance", "6000000000000001", "person:w_noorg", "testified_representing", "federal_agencies", "a", org_a),
            _rel("opm_plum_appointee", "plum:2024:6000000000000001", "person:t_noorg", "appointed_to", "federal_agencies", "b", org_b),
            _rel("ct_witness_appearance", "6000000000000002", "person:w_sen", "testified_representing", "federal_agencies", "senate", org_senate),
            _rel("lda_lobbyist", "600001", "person:t_sen", "former_official_of", "federal_agencies", "senate", org_senate),
            _rel("ct_witness_appearance", "6000000000000003", "person:w_hou", "testified_representing", "federal_agencies", "house", org_house),
            _rel("lda_lobbyist", "600002", "person:t_hou", "former_official_of", "federal_agencies", "house", org_house),
            _rel("ct_witness_appearance", "6000000000000004", "person:w_sec10", "testified_representing", "sec", "0000000021", org_a),
            _rel("sec_person", "0006000004", "person:t_sec10", "ten_percent_owner_of", "sec", "0000000021", org_a),
            _rel("ct_witness_appearance", "6000000000000005", "person:w_trust", "testified_representing", "sec", "0000000025", org_trust),
            _rel("sec_person", "0006000005", "person:t_trust", "director_of", "sec", "0000000025", org_trust),
            _rel("ct_witness_appearance", "6000000000000006", "person:w_judge", "testified_representing", "irs_eo_bmf", "123456789", org_nonprofit),
            _rel("lda_lobbyist", "600006", "person:t_judge", "nonprofit_officer_or_director_of", "irs_eo_bmf", "123456789", org_nonprofit),
            _rel("ct_witness_appearance", "6000000000000007", "person:w_by", "testified_representing", "federal_agencies", "a", org_a),
            _rel("opm_plum_appointee", "plum:2024:6000000000000007", "person:t_by", "appointed_to", "federal_agencies", "a", org_a),
        ],
    )
    res = pc.run_person_corroboration(cat)
    assert res.proposals == []


# --- 4. Offline Benchmark Harness Tests (challenge.jsonl + LittleSis + Zero CorpFam) --------------


def test_evaluator_refuses_corpfam_path(tmp_path: Path) -> None:
    cat = _catalog(people=[], identifiers=[], projected_relationships=[], organizations=[])
    with pytest.raises(ValueError, match="CorpFam"):
        pc.evaluate_against_littlesis(pc._empty_judgements_table(), cat, tmp_path / "corpfam-benchmark")


def test_evaluate_against_challenge_hard_fails_merged_different_pair(tmp_path: Path) -> None:
    org_id = "org:0000000000000030"
    cat = _catalog(
        people=[
            _person("person:w1", "Marcus Aurelius"),
            _person("person:t1", "MARCUS AURELIUS", primary_role="executive_official"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "7000000000000001", person_id="person:w1"),
            _ident("opm_plum_appointee", "plum:2024:7000000000000001", person_id="person:t1"),
        ],
        organizations=[_org(org_id, "Interior Department")],
        projected_relationships=[
            _rel("ct_witness_appearance", "7000000000000001", "person:w1", "testified_representing", "federal_agencies", "doi", org_id),
            _rel("opm_plum_appointee", "plum:2024:7000000000000001", "person:t1", "appointed_to", "federal_agencies", "doi", org_id),
        ],
    )
    res = pc.run_person_corroboration(cat)
    assert res.proposed_judgements.num_rows == 1

    ch_path = tmp_path / "challenge.jsonl"
    ch_path.write_text(
        json.dumps(
            {
                "item_id": "ch-planted-diff",
                "category": "planted-different",
                "entity_kind": "person",
                "expected": "different",
                "left": {"system": "ct_witness_appearance", "id": "7000000000000001"},
                "right": {"system": "opm_plum_appointee", "id": "plum:2024:7000000000000001"},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    bench = pc.evaluate_against_benchmarks(res.proposed_judgements, cat, challenge_path=ch_path)
    assert bench["all_challenge_passed"] is False
    assert bench["challenge"]["violations_count"] == 1
    assert bench["challenge"]["violations"][0]["violation"] == "merged"
    assert bench["eligible_strata"] == []
    assert len(bench["held_strata"]) == 1


def test_evaluate_against_littlesis_wilson_cp_bounds_and_audit_validator(tmp_path: Path) -> None:
    """Verify exact Wilson 95% LB + Clopper-Pearson 95% LB stratification & audit packet compatibility."""
    org_id = "org:0000000000000040"
    org_sec = "0001234567"
    people_rows: list[dict[str, Any]] = []
    ident_rows: list[dict[str, Any]] = [
        _ident("sec", org_sec, org_id=org_id, entity_kind="organization"),
    ]
    rel_rows: list[dict[str, Any]] = []
    ls_entities: list[dict[str, Any]] = [
        {
            "type": "entities",
            "id": 1,
            "attributes": {
                "id": 1,
                "name": "Example Corp",
                "primary_ext": "Org",
                "aliases": ["Example Corporation"],
                "extensions": {"PublicCompany": {"sec_cik": "1234567"}},
            },
        }
    ]
    ls_rels: list[dict[str, Any]] = []

    # Stratum A (opm_plum tight, N=310): 310/310 confirmed -> Wilson LB >= 0.99 & CP LB >= 0.99 -> ELIGIBLE!
    for idx in range(310):
        surname = f"Alpha{idx:03d}"
        wpid = f"person:wa{idx:03d}"
        tpid = f"person:ta{idx:03d}"
        wk = f"8{idx:015d}"
        tid = f"plum:2024:8{idx:015d}"
        people_rows.append(_person(wpid, f"Claire {surname}"))
        people_rows.append(_person(tpid, f"CLAIRE {surname.upper()}", primary_role="executive_official"))
        ident_rows.append(_ident("ct_witness_appearance", wk, person_id=wpid))
        ident_rows.append(_ident("opm_plum_appointee", tid, person_id=tpid))
        rel_rows.append(_rel("ct_witness_appearance", wk, wpid, "testified_representing", "sec", org_sec, org_id))
        rel_rows.append(_rel("opm_plum_appointee", tid, tpid, "appointed_to", "sec", org_sec, org_id))
        ls_pid = 1000 + idx
        ls_entities.append(
            {
                "type": "entities",
                "id": ls_pid,
                "attributes": {
                    "id": ls_pid,
                    "name": f"Claire {surname}",
                    "primary_ext": "Person",
                    "extensions": {"Person": {"name_first": "Claire", "name_last": surname}},
                },
            }
        )
        ls_rels.append(
            {
                "type": "relationships",
                "id": 10000 + idx,
                "attributes": {"id": 10000 + idx, "entity1_id": ls_pid, "entity2_id": 1, "category_id": 1},
            }
        )

    # Stratum B (sec_s16 tight, N=5): 5/5 confirmed, but n=5 has Wilson LB < 0.99 -> HOLD_IN_REVIEW_QUEUE!
    for idx in range(5):
        surname = f"Beta{idx:03d}"
        wpid = f"person:wb{idx:03d}"
        tpid = f"person:tb{idx:03d}"
        wk = f"9{idx:015d}"
        tid = f"{9000000000 + idx:010d}"
        people_rows.append(_person(wpid, f"David {surname}"))
        people_rows.append(_person(tpid, f"{surname.upper()} DAVID", primary_role="sec_insider"))
        ident_rows.append(_ident("ct_witness_appearance", wk, person_id=wpid))
        ident_rows.append(_ident("sec_person", tid, person_id=tpid))
        rel_rows.append(_rel("ct_witness_appearance", wk, wpid, "testified_representing", "sec", org_sec, org_id))
        rel_rows.append(_rel("sec_person", tid, tpid, "director_of", "sec", org_sec, org_id))
        ls_pid = 5000 + idx
        ls_entities.append(
            {
                "type": "entities",
                "id": ls_pid,
                "attributes": {
                    "id": ls_pid,
                    "name": f"David {surname}",
                    "primary_ext": "Person",
                    "extensions": {"Person": {"name_first": "David", "name_last": surname}},
                },
            }
        )
        ls_rels.append(
            {
                "type": "relationships",
                "id": 20000 + idx,
                "attributes": {"id": 20000 + idx, "entity1_id": ls_pid, "entity2_id": 1, "category_id": 1},
            }
        )

    cat = _catalog(
        people=people_rows,
        identifiers=ident_rows,
        projected_relationships=rel_rows,
        organizations=[_org(org_id, "Example Corp", org_kind="sec_registrant")],
    )
    res = pc.run_person_corroboration(cat)
    assert res.proposed_judgements.num_rows == 315

    ls_dir = tmp_path / "littlesis"
    ls_dir.mkdir()
    with gzip.open(ls_dir / "entities.json.gz", "wt", encoding="utf-8") as fh:
        json.dump(ls_entities, fh)
    with gzip.open(ls_dir / "relationships.json.gz", "wt", encoding="utf-8") as fh:
        json.dump(ls_rels, fh)

    ch_path = tmp_path / "challenge.jsonl"
    ch_path.write_text("", encoding="utf-8")

    bench = pc.evaluate_against_benchmarks(
        res.proposed_judgements,
        cat,
        challenge_path=ch_path,
        littlesis_dir=ls_dir,
    )
    assert bench["all_challenge_passed"] is True
    stratum_a = "person:ct_witness_appearance~opm_plum_appointee@person-corrob-opm_plum-overlap_or_gap_le_5y@v1"
    stratum_b = "person:ct_witness_appearance~sec_person@person-corrob-sec_s16-overlap_or_gap_le_5y@v1"

    assert bench["strata"][stratum_a]["littlesis_confirmed_same"] == 310
    assert bench["strata"][stratum_a]["wilson_lb_95"] >= 0.99
    assert bench["strata"][stratum_a]["clopper_pearson_lb_95"] >= 0.99
    assert bench["strata"][stratum_a]["status"] == pc.VERDICT_ELIGIBLE

    assert bench["strata"][stratum_b]["littlesis_confirmed_same"] == 5
    assert bench["strata"][stratum_b]["wilson_lb_95"] < 0.99
    assert bench["strata"][stratum_b]["status"] == pc.VERDICT_HOLD

    # Verify emitted blind-audit review packet validates against precision.make_json_audit_validator!
    pkt_b = bench["littlesis"]["audit_packets"][stratum_b]
    validator = make_json_audit_validator(
        stratum=stratum_b,
        N_h=pkt_b["N_h"],
        n=pkt_b["n"],
        successes=pkt_b["successes"],
        census=pkt_b["census"],
    )
    validator(json.dumps(pkt_b).encode("utf-8"))


def test_evaluate_against_littlesis_detects_biographical_conflict(tmp_path: Path) -> None:
    """When LittleSis has a biographical conflict at the shared org, mark conflict and HOLD."""
    org_id = "org:0000000000000045"
    org_sec = "0007654321"
    cat = _catalog(
        people=[
            _person("person:w1", "Arthur Pendelton", birth_year=None),
            _person("person:t1", "ARTHUR PENDELTON", birth_year=1982, primary_role="executive_official"),
        ],
        identifiers=[
            _ident("sec", org_sec, org_id=org_id, entity_kind="organization"),
            _ident("ct_witness_appearance", "9100000000000001", person_id="person:w1"),
            _ident("opm_plum_appointee", "plum:2024:9100000000000001", person_id="person:t1"),
        ],
        organizations=[_org(org_id, "Pendelton Holdings Corp", org_kind="sec_registrant")],
        projected_relationships=[
            _rel("ct_witness_appearance", "9100000000000001", "person:w1", "testified_representing", "sec", org_sec, org_id),
            _rel("opm_plum_appointee", "plum:2024:9100000000000001", "person:t1", "appointed_to", "sec", org_sec, org_id),
        ],
    )
    res = pc.run_person_corroboration(cat)
    assert res.proposed_judgements.num_rows == 1

    ls_dir = tmp_path / "littlesis_conflict"
    ls_dir.mkdir()
    with gzip.open(ls_dir / "entities.json.gz", "wt", encoding="utf-8") as fh:
        json.dump(
            [
                {
                    "type": "entities",
                    "id": 10,
                    "attributes": {
                        "id": 10,
                        "name": "Pendelton Holdings Corp",
                        "primary_ext": "Org",
                        "extensions": {"PublicCompany": {"sec_cik": "7654321"}},
                    },
                },
                {
                    "type": "entities",
                    "id": 20,
                    "attributes": {
                        "id": 20,
                        "name": "Arthur Pendelton",
                        "primary_ext": "Person",
                        "start_date": "1950-01-01",  # conflicts with target birth_year=1982!
                        "extensions": {"Person": {"name_first": "Arthur", "name_last": "Pendelton"}},
                    },
                },
            ],
            fh,
        )
    with gzip.open(ls_dir / "relationships.json.gz", "wt", encoding="utf-8") as fh:
        json.dump(
            [{"type": "relationships", "id": 30, "attributes": {"id": 30, "entity1_id": 20, "entity2_id": 10, "category_id": 1}}],
            fh,
        )

    ls_rep = pc.evaluate_against_littlesis(res.proposed_judgements, cat, ls_dir)
    assert ls_rep["conflicts_total"] == 1
    assert ls_rep["confirmed_same_total"] == 0
    sk = next(iter(ls_rep["strata"].keys()))
    assert ls_rep["strata"][sk]["point_precision"] == 0.0
    assert ls_rep["strata"][sk]["status"] == pc.VERDICT_HOLD


def test_cli_run_end_to_end(tmp_path: Path) -> None:
    """Verify CLI `run` subcommand reads a Parquet tables dir and writes verified artifacts."""
    import pyarrow.parquet as pq

    tables_dir = tmp_path / "cat" / "tables"
    (tables_dir / "linked").mkdir(parents=True)
    (tables_dir / "answers").mkdir(parents=True)

    org_id = "org:0000000000000050"
    cat = _catalog(
        people=[
            _person("person:w1", "Nora Vance"),
            _person("person:t1", "NORA VANCE", primary_role="executive_official"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "9200000000000001", person_id="person:w1"),
            _ident("opm_plum_appointee", "plum:2024:9200000000000001", person_id="person:t1"),
        ],
        organizations=[_org(org_id, "Federal Trade Commission")],
        projected_relationships=[
            _rel("ct_witness_appearance", "9200000000000001", "person:w1", "testified_representing", "federal_agencies", "ftc", org_id),
            _rel("opm_plum_appointee", "plum:2024:9200000000000001", "person:t1", "appointed_to", "federal_agencies", "ftc", org_id),
        ],
    )
    pq.write_table(cat.people, tables_dir / "linked/people.parquet")
    pq.write_table(cat.entity_identifiers, tables_dir / "linked/entity-identifiers.parquet")
    pq.write_table(cat.entity_labels, tables_dir / "linked/entity-labels.parquet")
    pq.write_table(cat.entity_judgements, tables_dir / "linked/entity-judgements.parquet")
    pq.write_table(cat.review_queue, tables_dir / "linked/review-queue.parquet")
    pq.write_table(cat.organizations, tables_dir / "linked/organizations.parquet")
    pq.write_table(cat.projected_relationships, tables_dir / "answers/projected-relationships.parquet")

    ch_path = tmp_path / "challenge.jsonl"
    ch_path.write_text("", encoding="utf-8")
    out_dir = tmp_path / "cli_out"

    rc = pc.main(
        [
            "run",
            "--catalog-tables",
            str(tables_dir),
            "--output-dir",
            str(out_dir),
            "--challenge",
            str(ch_path),
        ]
    )
    assert rc == 0
    assert (out_dir / "proposed-judgements.parquet").is_file()
    assert (out_dir / "entity-judgements.parquet").is_file()
    assert (out_dir / "review-queue.parquet").is_file()
    assert (out_dir / "corroboration-summary.json").is_file()
    assert (out_dir / "benchmark-report.json").is_file()
    assert pq.read_table(out_dir / "entity-judgements.parquet").num_rows == 0
    assert pq.read_table(out_dir / "proposed-judgements.parquet").num_rows == 1


# --- 5. Blind-Review Regression Tests (P1-1..P1-4, P2-1..P2-3) ------------------------------------


@pytest.mark.parametrize(
    "corp_raw",
    [
        "ACME CAPITAL LLC",
        "GOLDMAN SACHS GROUP INC",
        "VANGUARD GROUP INC /ADV/",
    ],
)
def test_p1_1_edgar_corporate_strings_remain_non_person(corp_raw: str) -> None:
    parsed = pc.parse_person_name(corp_raw, edgar_surname_first=True)
    assert parsed.is_non_person is True
    assert pc.is_valid_corroboration_name(parsed) is False


def test_p1_1_edgar_last_suffix_first_and_first_last_swap_guard() -> None:
    """Verify LAST JR/III FIRST parses cleanly while mixed-case FIRST LAST does not false-swap."""
    p_jr = pc.parse_person_name("PHILLIPS JR CHARLES E", edgar_surname_first=True)
    assert (p_jr.first, p_jr.middle, p_jr.last, p_jr.suffix) == ("charles", "e", "phillips", "jr")
    assert pc.is_valid_corroboration_name(p_jr) is True

    p_iii = pc.parse_person_name("Ford III Henry", edgar_surname_first=True)
    assert (p_iii.first, p_iii.last, p_iii.suffix) == ("henry", "ford", "iii")
    assert pc.is_valid_corroboration_name(p_iii) is True

    # Mixed-case 2-token unambiguous given name must NOT invert into surname-first!
    p_swap = pc.parse_person_name("Thomas James", edgar_surname_first=True)
    assert (p_swap.first, p_swap.last) == ("thomas", "james")

    # Leading title/honorific must NOT invert into surname-first!
    p_dr = pc.parse_person_name("Dr. James Thomas", edgar_surname_first=True)
    assert (p_dr.first, p_dr.last) == ("james", "thomas")

    org_id = "org:0000000000000060"
    cat = _catalog(
        people=[
            _person("person:w_jr", "Charles E. Phillips Jr."),
            _person("person:s_jr", "PHILLIPS JR CHARLES E", primary_role="sec_insider"),
            _person("person:w_swap", "James Thomas"),
            _person("person:s_swap", "Thomas James", primary_role="sec_insider"),
            # Non-sec-only profile (holds bioguide + sec_person) must never apply EDGAR inversion!
            _person("person:w_multi", "Carter Owen"),
            _person("person:s_multi", "Owen Carter", primary_role="legislator"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "9300000000000001", person_id="person:w_jr"),
            _ident("sec_person", "0009300001", person_id="person:s_jr"),
            _ident("ct_witness_appearance", "9300000000000002", person_id="person:w_swap"),
            _ident("sec_person", "0009300002", person_id="person:s_swap"),
            _ident("ct_witness_appearance", "9300000000000003", person_id="person:w_multi"),
            _ident("sec_person", "0009300003", person_id="person:s_multi"),
            _ident("bioguide", "C009999", person_id="person:s_multi"),
        ],
        organizations=[_org(org_id, "Infor Corp", org_kind="sec_registrant")],
        projected_relationships=[
            _rel("ct_witness_appearance", "9300000000000001", "person:w_jr", "testified_representing", "sec", "0009300099", org_id),
            _rel("sec_person", "0009300001", "person:s_jr", "director_of", "sec", "0009300099", org_id),
            _rel("ct_witness_appearance", "9300000000000002", "person:w_swap", "testified_representing", "sec", "0009300099", org_id),
            _rel("sec_person", "0009300002", "person:s_swap", "director_of", "sec", "0009300099", org_id),
            _rel("ct_witness_appearance", "9300000000000003", "person:w_multi", "testified_representing", "sec", "0009300099", org_id),
            _rel("sec_person", "0009300003", "person:s_multi", "director_of", "sec", "0009300099", org_id),
        ],
    )
    res = pc.run_person_corroboration(cat)
    assert [(p.witness_person_id, p.target_person_id) for p in res.proposals] == [("person:w_jr", "person:s_jr")]


def test_p1_3_challenge_transitive_existing_positive_and_uf_reparenting(tmp_path: Path) -> None:
    """Verify challenge replay catches transitive existing-positive chains AND UF reparenting strata."""
    ts = datetime(2026, 12, 25, 0, 0, tzinfo=UTC)
    cat = _catalog(
        people=[
            _person("person:a1", "Alpha One"),
            _person("person:b1", "Beta One"),
            _person("person:z1", "Zeta One"),
            _person("person:z2", "Zeta Two"),
        ],
        identifiers=[
            _ident("bioguide", "A000001", person_id="person:a1"),
            _ident("lda_lobbyist", "1001", person_id="person:b1"),
            _ident("ct_witness_appearance", "9400000000000001", person_id="person:z1"),
            _ident("opm_plum_appointee", "plum:2024:9400000000000002", person_id="person:z2"),
        ],
        # Existing positive bridges a1 <-> b1 (note: b1 is NOT directly named in challenge.jsonl!)
        judgements=[
            _judgement(("bioguide", "A000001"), ("lda_lobbyist", "1001"), verdict="positive"),
        ],
        organizations=[],
        projected_relationships=[],
    )

    # Proposal 1 (stratum_1) unions z1 <-> z2 (root = person:z1).
    # Proposal 2 (stratum_2) unions b1 <-> z1 (reparents root from person:z1 -> person:a1!).
    # Together with existing positive (a1 <-> b1), this transitively merges challenge pair (a1, z2)!
    # Also include unlanded transitive chain (u1 <-> u_mid <-> u2).
    proposals = pa.Table.from_pylist(
        [
            {
                "judgement_id": guards.judgement_id(
                    "person", ("ct_witness_appearance", "9400000000000001"), ("opm_plum_appointee", "plum:2024:9400000000000002"), ts
                ),
                "entity_kind": "person",
                "left_source_system": "ct_witness_appearance",
                "left_source_identifier": "9400000000000001",
                "right_source_system": "opm_plum_appointee",
                "right_source_identifier": "plum:2024:9400000000000002",
                "judgement": "positive",
                "evidence_grade": "E4",
                "method_version": "person-corrob-opm_plum-overlap_or_gap_le_5y@v1",
                "actor": pc.ACTOR,
                "created_at": ts,
                "retracted_at": None,
                "rationale": "{}",
                "audience": pc.DEFAULT_AUDIENCE,
            },
            {
                "judgement_id": guards.judgement_id(
                    "person", ("ct_witness_appearance", "9400000000000001"), ("lda_lobbyist", "1001"), ts
                ),
                "entity_kind": "person",
                "left_source_system": "ct_witness_appearance",
                "left_source_identifier": "9400000000000001",
                "right_source_system": "lda_lobbyist",
                "right_source_identifier": "1001",
                "judgement": "positive",
                "evidence_grade": "E4",
                "method_version": "person-corrob-lda_lobbyist-overlap_or_gap_le_5y@v1",
                "actor": pc.ACTOR,
                "created_at": ts,
                "retracted_at": None,
                "rationale": "{}",
                "audience": pc.DEFAULT_AUDIENCE,
            },
            {
                "judgement_id": guards.judgement_id(
                    "person", ("ct_witness_appearance", "9400000000000010"), ("lda_lobbyist", "999001"), ts
                ),
                "entity_kind": "person",
                "left_source_system": "ct_witness_appearance",
                "left_source_identifier": "9400000000000010",
                "right_source_system": "lda_lobbyist",
                "right_source_identifier": "999001",
                "judgement": "positive",
                "evidence_grade": "E4",
                "method_version": "person-corrob-unlanded-overlap_or_gap_le_5y@v1",
                "actor": pc.ACTOR,
                "created_at": ts,
                "retracted_at": None,
                "rationale": "{}",
                "audience": pc.DEFAULT_AUDIENCE,
            },
            {
                "judgement_id": guards.judgement_id(
                    "person", ("lda_lobbyist", "999001"), ("opm_plum_appointee", "plum:2024:9400000000000011"), ts
                ),
                "entity_kind": "person",
                "left_source_system": "lda_lobbyist",
                "left_source_identifier": "999001",
                "right_source_system": "opm_plum_appointee",
                "right_source_identifier": "plum:2024:9400000000000011",
                "judgement": "positive",
                "evidence_grade": "E4",
                "method_version": "person-corrob-unlanded-overlap_or_gap_le_5y@v1",
                "actor": pc.ACTOR,
                "created_at": ts,
                "retracted_at": None,
                "rationale": "{}",
                "audience": pc.DEFAULT_AUDIENCE,
            },
        ],
        schema=pc.ENTITY_JUDGEMENTS_SCHEMA,
    )

    ch_path = tmp_path / "challenge_transitive.jsonl"
    ch_path.write_text(
        "\n".join(
            [
                json.dumps(
                    {
                        "item_id": "ch-transitive-landed",
                        "category": "planted-transitive",
                        "entity_kind": "person",
                        "expected": "different",
                        "left": {"system": "bioguide", "id": "A000001"},
                        "right": {"system": "opm_plum_appointee", "id": "plum:2024:9400000000000002"},
                    }
                ),
                json.dumps(
                    {
                        "item_id": "ch-transitive-unlanded",
                        "category": "planted-unlanded-transitive",
                        "entity_kind": "person",
                        "expected": "different",
                        "left": {"system": "ct_witness_appearance", "id": "9400000000000010"},
                        "right": {"system": "opm_plum_appointee", "id": "plum:2024:9400000000000011"},
                    }
                ),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    rep = pc.evaluate_against_challenge(proposals, cat, challenge_path=ch_path)
    assert rep["passed"] is False
    assert rep["violations_count"] == 2
    assert {v["item_id"] for v in rep["violations"]} == {"ch-transitive-landed", "ch-transitive-unlanded"}
    assert "person:ct_witness_appearance~opm_plum_appointee@person-corrob-opm_plum-overlap_or_gap_le_5y@v1" in rep["violating_strata"]
    assert "person:ct_witness_appearance~lda_lobbyist@person-corrob-lda_lobbyist-overlap_or_gap_le_5y@v1" in rep["violating_strata"]
    assert "person:ct_witness_appearance~lda_lobbyist@person-corrob-unlanded-overlap_or_gap_le_5y@v1" in rep["violating_strata"]


def test_p1_4_littlesis_simultaneous_match_and_conflict_fails_closed(tmp_path: Path) -> None:
    """When LittleSis has BOTH same_org_both AND only_left_org conflict, verdict MUST be 'conflict'."""
    org_id = "org:0000000000000065"
    org_sec = "0008887776"
    cat = _catalog(
        people=[
            _person("person:w1", "Robert Jenkins", birth_year=None),
            _person("person:t1", "ROBERT JENKINS", birth_year=1980, primary_role="executive_official"),
        ],
        identifiers=[
            _ident("sec", org_sec, org_id=org_id, entity_kind="organization"),
            _ident("ct_witness_appearance", "9500000000000001", person_id="person:w1"),
            _ident("opm_plum_appointee", "plum:2024:9500000000000001", person_id="person:t1"),
        ],
        organizations=[_org(org_id, "Jenkins Industrial Corp", org_kind="sec_registrant")],
        projected_relationships=[
            _rel("ct_witness_appearance", "9500000000000001", "person:w1", "testified_representing", "sec", org_sec, org_id),
            _rel("opm_plum_appointee", "plum:2024:9500000000000001", "person:t1", "appointed_to", "sec", org_sec, org_id),
        ],
    )
    res = pc.run_person_corroboration(cat)
    assert res.proposed_judgements.num_rows == 1

    ls_dir = tmp_path / "ls_ambig_conflict"
    ls_dir.mkdir()
    with gzip.open(ls_dir / "entities.json.gz", "wt", encoding="utf-8") as fh:
        json.dump(
            [
                {
                    "type": "entities",
                    "id": 100,
                    "attributes": {
                        "id": 100,
                        "name": "Jenkins Industrial Corp",
                        "primary_ext": "Org",
                        "extensions": {"PublicCompany": {"sec_cik": "8887776"}},
                    },
                },
                # LittleSis Person 201 matches both sides (same_org_both)
                {
                    "type": "entities",
                    "id": 201,
                    "attributes": {
                        "id": 201,
                        "name": "Robert Jenkins",
                        "primary_ext": "Person",
                        "start_date": "1980-03-01",
                        "extensions": {"Person": {"name_first": "Robert", "name_last": "Jenkins"}},
                    },
                },
                # LittleSis Person 202 at the SAME org conflicts with target's birth_year=1980 (only_left_org)
                {
                    "type": "entities",
                    "id": 202,
                    "attributes": {
                        "id": 202,
                        "name": "Robert Jenkins",
                        "primary_ext": "Person",
                        "start_date": "1948-05-01",
                        "extensions": {"Person": {"name_first": "Robert", "name_last": "Jenkins"}},
                    },
                },
            ],
            fh,
        )
    with gzip.open(ls_dir / "relationships.json.gz", "wt", encoding="utf-8") as fh:
        json.dump(
            [
                {"type": "relationships", "id": 301, "attributes": {"id": 301, "entity1_id": 201, "entity2_id": 100, "category_id": 1}},
                {"type": "relationships", "id": 302, "attributes": {"id": 302, "entity1_id": 202, "entity2_id": 100, "category_id": 1}},
            ],
            fh,
        )

    rep = pc.evaluate_against_littlesis(res.proposed_judgements, cat, ls_dir)
    assert rep["conflicts_total"] == 1
    assert rep["confirmed_same_total"] == 0


def test_p2_1_corpfam_symlink_refused(tmp_path: Path) -> None:
    """Symlinks pointing into a CorpFam path (dir-level OR file-level) MUST be refused."""
    corpfam_real = tmp_path / "secret_corpfam_enclave"
    corpfam_real.mkdir()
    with gzip.open(corpfam_real / "entities.json.gz", "wt", encoding="utf-8") as fh:
        json.dump([], fh)
    with gzip.open(corpfam_real / "relationships.json.gz", "wt", encoding="utf-8") as fh:
        json.dump([], fh)

    # 1. Directory symlink with benign name pointing to corpfam dir
    benign_dir_link = tmp_path / "benign_dir"
    benign_dir_link.symlink_to(corpfam_real)
    cat = _catalog(people=[], identifiers=[], projected_relationships=[], organizations=[])
    with pytest.raises(ValueError, match="CorpFam"):
        pc.evaluate_against_littlesis(pc._empty_judgements_table(), cat, benign_dir_link)

    # 2. Benign dir with symlinked entities.json.gz pointing to corpfam file
    benign_host = tmp_path / "benign_host"
    benign_host.mkdir()
    (benign_host / "entities.json.gz").symlink_to(corpfam_real / "entities.json.gz")
    (benign_host / "relationships.json.gz").symlink_to(corpfam_real / "relationships.json.gz")
    with pytest.raises(ValueError, match="CorpFam"):
        pc._load_littlesis_index(benign_host, target_surnames=frozenset())


def test_p2_2_symmetric_hold_exclusion_on_targets_and_extra_pools() -> None:
    """Target people touching revision/rep/quarantine holds are excluded in built-in AND extra pools."""
    org_id = "org:0000000000000070"
    rev_wk = guards.WITNESS_REVISION_HOLDS[1]
    cat = _catalog(
        people=[
            _person("person:w1", "Oliver Queen"),
            _person("person:t_builtin", "OLIVER QUEEN", primary_role="executive_official"),
            _person("person:w2", "Felicity Smoak"),
            _person("person:t_extra", "FELICITY SMOAK", primary_role="executive_official"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "9600000000000001", person_id="person:w1"),
            _ident("opm_plum_appointee", "plum:2024:9600000000000001", person_id="person:t_builtin"),
            # Built-in target person also holds a WITNESS_REVISION_HOLDS witness_key!
            _ident("ct_witness_appearance", rev_wk, person_id="person:t_builtin"),
            _ident("ct_witness_appearance", "9600000000000002", person_id="person:w2"),
            _ident("person_mention", "gsa-faca:9600000000000002", person_id="person:t_extra"),
            # Extra-pool target person touches an open quarantine hold!
            _ident("lda_lobbyist", "960002", person_id="person:t_extra"),
        ],
        review_queue=[
            _queue_row(
                "identity-review-quarantine",
                ("ct_witness_appearance", "9600000000000099"),
                ("lda_lobbyist", "960002"),
                disposition="held",
                ruling="owner-witness-quarantine-held",
            )
        ],
        organizations=[_org(org_id, "Commerce Department")],
        projected_relationships=[
            _rel("ct_witness_appearance", "9600000000000001", "person:w1", "testified_representing", "federal_agencies", "doc", org_id),
            _rel("opm_plum_appointee", "plum:2024:9600000000000001", "person:t_builtin", "appointed_to", "federal_agencies", "doc", org_id),
            _rel("ct_witness_appearance", "9600000000000002", "person:w2", "testified_representing", "federal_agencies", "doc", org_id),
        ],
    )
    extra_pool = pc.PersonOrgPool(
        pool_slug="gsa_faca",
        source_systems=("person_mention",),
        relationship_types=("faca_committee_member_of",),
        affiliations=[
            pc.PersonOrgAffiliation(
                person_id="person:t_extra",
                source_system="person_mention",
                source_identifier="gsa-faca:9600000000000002",
                org_id=org_id,
                relationship_type="faca_committee_member_of",
                valid_from=date(2024, 5, 1),
                valid_through=date(2024, 5, 1),
                canonical_name="FELICITY SMOAK",
            )
        ],
    )
    res = pc.run_person_corroboration(cat, pc.CorroborationConfig(extra_pools=(extra_pool,)))
    assert res.proposals == []
    assert res.summary["diagnostics"]["excluded_target_person_touching_hold"] == 2


def test_p2_3_unprojected_observed_span_null_end_is_point_in_time() -> None:
    """Unprojected observed_span with valid_through=None must NOT be treated as is_current=True."""
    org_id = "org:0000000000000075"
    raw_rel_schema = pa.schema(
        [
            ("relationship_id", pa.string()),
            ("relationship_key", pa.string()),
            ("relationship_type", pa.string()),
            ("subject_kind", pa.string()),
            ("subject_system", pa.string()),
            ("subject_identifier", pa.string()),
            ("object_kind", pa.string()),
            ("object_system", pa.string()),
            ("object_identifier", pa.string()),
            ("valid_from", pa.date32()),
            ("valid_through", pa.date32()),
            ("validity_basis", pa.string()),
            ("evidence_locator", pa.string()),
        ]
    )
    raw_rels = pa.Table.from_pylist(
        [
            # observed_span with vt=None in 1998 vs 2024 witness -> 26y gap -> MUST BE HELD!
            {
                "relationship_id": "rel-1",
                "relationship_key": "opm_plum_appointee:plum:1998:9700000000000001|appointed_to|federal_agencies:doe",
                "relationship_type": "appointed_to",
                "subject_kind": "person",
                "subject_system": "opm_plum_appointee",
                "subject_identifier": "plum:1998:9700000000000001",
                "object_kind": "organization",
                "object_system": "federal_agencies",
                "object_identifier": "doe",
                "valid_from": date(1998, 1, 15),
                "valid_through": None,
                "validity_basis": "observed_span",
                "evidence_locator": "opm-plum:1998#1",
            },
            # stated open-ended tenure with vt=None in 1998 vs 2024 witness -> is_current=True -> gap=0!
            {
                "relationship_id": "rel-2",
                "relationship_key": "opm_plum_appointee:plum:1998:9700000000000002|appointed_to|federal_agencies:doe",
                "relationship_type": "appointed_to",
                "subject_kind": "person",
                "subject_system": "opm_plum_appointee",
                "subject_identifier": "plum:1998:9700000000000002",
                "object_kind": "organization",
                "object_system": "federal_agencies",
                "object_identifier": "doe",
                "valid_from": date(1998, 1, 15),
                "valid_through": None,
                "validity_basis": "stated",
                "evidence_locator": "opm-plum:1998#2",
            },
        ],
        schema=raw_rel_schema,
    )
    base_cat = _catalog(
        people=[
            _person("person:w_obs", "Victor Stone"),
            _person("person:t_obs", "VICTOR STONE", primary_role="executive_official"),
            _person("person:w_st", "Arthur Curry"),
            _person("person:t_st", "ARTHUR CURRY", primary_role="executive_official"),
        ],
        identifiers=[
            _ident("federal_agencies", "doe", org_id=org_id, entity_kind="organization"),
            _ident("ct_witness_appearance", "9700000000000001", person_id="person:w_obs"),
            _ident("opm_plum_appointee", "plum:1998:9700000000000001", person_id="person:t_obs"),
            _ident("ct_witness_appearance", "9700000000000002", person_id="person:w_st"),
            _ident("opm_plum_appointee", "plum:1998:9700000000000002", person_id="person:t_st"),
        ],
        organizations=[_org(org_id, "Energy Department")],
        projected_relationships=[
            _rel("ct_witness_appearance", "9700000000000001", "person:w_obs", "testified_representing", "federal_agencies", "doe", org_id, valid_from=date(2024, 5, 1), valid_through=date(2024, 5, 1)),
            _rel("ct_witness_appearance", "9700000000000002", "person:w_st", "testified_representing", "federal_agencies", "doe", org_id, valid_from=date(2024, 5, 1), valid_through=date(2024, 5, 1)),
        ],
    )
    cat = pc.CatalogTables(
        people=base_cat.people,
        entity_identifiers=base_cat.entity_identifiers,
        entity_labels=base_cat.entity_labels,
        entity_judgements=base_cat.entity_judgements,
        projected_relationships=base_cat.projected_relationships,
        review_queue=base_cat.review_queue,
        entity_relationships=raw_rels,
        organizations=base_cat.organizations,
    )
    res = pc.run_person_corroboration(cat)
    assert [(p.witness_person_id, p.target_person_id) for p in res.proposals] == [("person:w_st", "person:t_st")]
    gap_holds = [r for r in res.review_queue.to_pylist() if r["category"] == pc.CATEGORY_TEMPORAL_GAP]
    assert len(gap_holds) == 1


# --- 6. KILL-6 Finite-Population Hypergeometric Gate & ct-meetings.parquet Fallback Tests ---------


def test_hypergeometric_lower_bound_exact_values_and_large_n_convergence() -> None:
    """Verify exact finite-pop hypergeometric 95% LB math, census edge cases, and CP convergence."""
    # 100% census exact values
    assert pc.hypergeometric_lower_bound(183, 183, 183) == pytest.approx(1.0)
    assert pc.hypergeometric_lower_bound(183, 183, 182) == pytest.approx(182 / 183)
    assert pc.hypergeometric_lower_bound(183, 183, 182) >= 0.99
    assert pc.hypergeometric_lower_bound(100, 100, 98) == pytest.approx(0.98)
    assert pc.hypergeometric_lower_bound(100, 100, 98) < 0.99
    assert pc.hypergeometric_lower_bound(1, 1, 1) == pytest.approx(1.0)
    assert pc.hypergeometric_lower_bound(1, 1, 0) == pytest.approx(0.0)
    assert pc.hypergeometric_lower_bound(50, 10, 0) == pytest.approx(0.0)

    # Partial without-replacement sample thresholds
    assert pc.hypergeometric_lower_bound(1000, 50, 50) == pytest.approx(944 / 1000)
    assert pc.hypergeometric_lower_bound(1000, 50, 50) < 0.99
    # Exact KILL-6 boundary on N=183: n=142 passes (>=0.99), n=141 fails (<0.99)
    assert pc.hypergeometric_lower_bound(183, 142, 142) == pytest.approx(182 / 183)
    assert pc.hypergeometric_lower_bound(183, 142, 142) >= 0.99
    assert pc.hypergeometric_lower_bound(183, 141, 141) == pytest.approx(181 / 183)
    assert pc.hypergeometric_lower_bound(183, 141, 141) < 0.99

    # Large-N convergence toward one-sided Clopper-Pearson lower bound
    cp_300_300 = pc._clopper_pearson_one_sided_lower(300, 300)
    hg_big_0err = pc.hypergeometric_lower_bound(100_000, 300, 300)
    assert hg_big_0err >= cp_300_300
    assert abs(hg_big_0err - cp_300_300) < 0.001

    cp_300_298 = pc._clopper_pearson_one_sided_lower(298, 300)
    hg_big_2err = pc.hypergeometric_lower_bound(100_000, 300, 298)
    assert hg_big_2err >= cp_300_298
    assert abs(hg_big_2err - cp_300_298) < 0.001

    # Exercise log-gamma path (N > 5000 and min(n, N-n) > 500) and confirm CP convergence
    cp_600_599 = pc._clopper_pearson_one_sided_lower(599, 600)
    hg_loggamma = pc.hypergeometric_lower_bound(200_000, 600, 599)
    assert hg_loggamma >= cp_600_599
    assert abs(hg_loggamma - cp_600_599) < 0.001

    # Input validation
    with pytest.raises(ValueError, match="N must be"):
        pc.hypergeometric_lower_bound(0, 1, 0)
    with pytest.raises(ValueError, match="N must be"):
        pc.hypergeometric_lower_bound(True, 1, 1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="n must be"):
        pc.hypergeometric_lower_bound(10, 11, 10)
    with pytest.raises(ValueError, match="k must be"):
        pc.hypergeometric_lower_bound(10, 5, 6)
    with pytest.raises(ValueError, match="alpha"):
        pc.hypergeometric_lower_bound(10, 5, 5, alpha=1.0)


def test_non_random_littlesis_cannot_promote_without_blind_audit_covering_unmatched(tmp_path: Path) -> None:
    """Non-random LittleSis precheck alone CANNOT promote a stratum while unmatched rows remain unaudited."""
    org_id = "org:0000000000000080"
    org_sec = "0005551234"
    people_rows: list[dict[str, Any]] = []
    ident_rows: list[dict[str, Any]] = [_ident("sec", org_sec, org_id=org_id, entity_kind="organization")]
    rel_rows: list[dict[str, Any]] = []
    ls_entities: list[dict[str, Any]] = [
        {
            "type": "entities",
            "id": 1,
            "attributes": {
                "id": 1,
                "name": "Partial Coverage Corp",
                "primary_ext": "Org",
                "extensions": {"PublicCompany": {"sec_cik": "5551234"}},
            },
        }
    ]
    ls_rels: list[dict[str, Any]] = []

    # Stratum N=320: 310 matched in LittleSis (0 conflicts -> naive Wilson/CP >= 0.99!), 10 unmatched in LittleSis!
    for idx in range(320):
        surname = f"Gamma{idx:03d}"
        wpid = f"person:wg{idx:03d}"
        tpid = f"person:tg{idx:03d}"
        wk = f"7{idx:015d}"
        tid = f"plum:2024:7{idx:015d}"
        people_rows.append(_person(wpid, f"Helen {surname}"))
        people_rows.append(_person(tpid, f"HELEN {surname.upper()}", primary_role="executive_official"))
        ident_rows.append(_ident("ct_witness_appearance", wk, person_id=wpid))
        ident_rows.append(_ident("opm_plum_appointee", tid, person_id=tpid))
        rel_rows.append(_rel("ct_witness_appearance", wk, wpid, "testified_representing", "sec", org_sec, org_id))
        rel_rows.append(_rel("opm_plum_appointee", tid, tpid, "appointed_to", "sec", org_sec, org_id))
        if idx < 310:
            ls_pid = 2000 + idx
            ls_entities.append(
                {
                    "type": "entities",
                    "id": ls_pid,
                    "attributes": {
                        "id": ls_pid,
                        "name": f"Helen {surname}",
                        "primary_ext": "Person",
                        "extensions": {"Person": {"name_first": "Helen", "name_last": surname}},
                    },
                }
            )
            ls_rels.append(
                {
                    "type": "relationships",
                    "id": 30000 + idx,
                    "attributes": {"id": 30000 + idx, "entity1_id": ls_pid, "entity2_id": 1, "category_id": 1},
                }
            )

    cat = _catalog(
        people=people_rows,
        identifiers=ident_rows,
        projected_relationships=rel_rows,
        organizations=[_org(org_id, "Partial Coverage Corp", org_kind="sec_registrant")],
    )
    res = pc.run_person_corroboration(cat)
    assert res.proposed_judgements.num_rows == 320

    ls_dir = tmp_path / "ls_partial"
    ls_dir.mkdir()
    with gzip.open(ls_dir / "entities.json.gz", "wt", encoding="utf-8") as fh:
        json.dump(ls_entities, fh)
    with gzip.open(ls_dir / "relationships.json.gz", "wt", encoding="utf-8") as fh:
        json.dump(ls_rels, fh)
    ch_path = tmp_path / "challenge.jsonl"
    ch_path.write_text("", encoding="utf-8")

    stratum = "person:ct_witness_appearance~opm_plum_appointee@person-corrob-opm_plum-overlap_or_gap_le_5y@v1"

    # 1. LittleSis precheck alone: 310/310 confirmed (naive Wilson >= 0.99!), BUT 10 unmatched -> MUST HOLD!
    bench_no_audit = pc.evaluate_against_benchmarks(
        res.proposed_judgements, cat, challenge_path=ch_path, littlesis_dir=ls_dir
    )
    s_info = bench_no_audit["strata"][stratum]
    assert s_info["N_h"] == 320
    assert s_info["littlesis_confirmed_same"] == 310
    assert s_info["littlesis_unmatched"] == 10
    assert s_info["littlesis_is_iid_sample"] is False
    assert s_info["precheck_sampling_model"] == "non_random_external_prescreen"
    assert s_info["wilson_lb_95"] >= 0.99
    assert s_info["eligible_for_ratification"] is False
    assert s_info["status"] == pc.VERDICT_HOLD
    assert s_info["hold_reason"] == "non_random_littlesis_prescreen_unmatched_unaudited"

    unmatched_jids = bench_no_audit["littlesis"]["strata"][stratum]["unmatched_judgement_ids"]
    assert len(unmatched_jids) == 10

    # 2. Incomplete blind census receipt (only 9 of 10 unmatched rows) -> MUST STILL HOLD!
    incomplete_receipt = {
        "strata": {
            stratum: {
                "mode": "census_unmatched_plus_littlesis",
                "items": [{"judgement_id": jid, "verdict": "TRUE"} for jid in unmatched_jids[:9]],
            }
        }
    }
    bench_incomp = pc.evaluate_against_benchmarks(
        res.proposed_judgements,
        cat,
        challenge_path=ch_path,
        littlesis_dir=ls_dir,
        blind_audit=incomplete_receipt,
    )
    assert bench_incomp["strata"][stratum]["status"] == pc.VERDICT_HOLD
    assert bench_incomp["strata"][stratum]["blind_audit"]["valid"] is False

    # 3. Non-random sampling_frame rejected fail-closed!
    biased_sample_receipt = {
        "strata": {
            stratum: {
                "mode": "blind_random_sample",
                "sampling_frame": "littlesis_matched_only",
                "items": [{"judgement_id": jid, "verdict": "TRUE"} for jid in unmatched_jids],
            }
        }
    }
    bench_biased = pc.evaluate_against_benchmarks(
        res.proposed_judgements,
        cat,
        challenge_path=ch_path,
        littlesis_dir=ls_dir,
        blind_audit=biased_sample_receipt,
    )
    assert bench_biased["strata"][stratum]["status"] == pc.VERDICT_HOLD
    assert bench_biased["strata"][stratum]["blind_audit"]["valid"] is False

    # 4. Complete blind census of all 10 unmatched rows (+ 310 verified LittleSis, 0 conflicts) -> ELIGIBLE (LB = 1.0)!
    complete_receipt = {
        "strata": {
            stratum: {
                "mode": "census_unmatched_plus_littlesis",
                "items": [{"judgement_id": jid, "verdict": "TRUE"} for jid in unmatched_jids],
            }
        }
    }
    bench_pass = pc.evaluate_against_benchmarks(
        res.proposed_judgements,
        cat,
        challenge_path=ch_path,
        littlesis_dir=ls_dir,
        blind_audit=complete_receipt,
    )
    assert bench_pass["strata"][stratum]["status"] == pc.VERDICT_ELIGIBLE
    assert bench_pass["strata"][stratum]["hypergeometric_lb_95"] == pytest.approx(1.0)
    assert bench_pass["pooled_blind_audit"]["hypergeometric_lb_95"] == pytest.approx(1.0)

    # 5. Conservative UNCERTAIN handling: if 4 of 10 unmatched are UNCERTAIN -> 316/320 = 0.9875 < 0.99 -> HOLD!
    uncertain_receipt = {
        "strata": {
            stratum: {
                "mode": "census_unmatched_plus_littlesis",
                "items": [
                    {"judgement_id": jid, "verdict": "UNCERTAIN" if i < 4 else "TRUE"}
                    for i, jid in enumerate(unmatched_jids)
                ],
            }
        }
    }
    bench_unc = pc.evaluate_against_benchmarks(
        res.proposed_judgements,
        cat,
        challenge_path=ch_path,
        littlesis_dir=ls_dir,
        blind_audit=uncertain_receipt,
    )
    assert bench_unc["strata"][stratum]["hypergeometric_lb_95"] == pytest.approx(316 / 320)
    assert bench_unc["strata"][stratum]["status"] == pc.VERDICT_HOLD


def test_ct_meetings_hearing_date_recovery_and_undated_negative_controls() -> None:
    """Verify native ct-meetings.parquet hearing-date fallback + genuinely undated / not_held / missing-col controls."""
    org_id = "org:0000000000000085"
    base_cat = _catalog(
        people=[
            _person("person:w_ev", "Grace Hopper"),
            _person("person:t_ev", "GRACE HOPPER", primary_role="executive_official"),
            _person("person:w_occ", "Alan Turing"),
            _person("person:t_occ", "ALAN TURING", primary_role="executive_official"),
            _person("person:w_null", "Ada Lovelace"),
            _person("person:t_null", "ADA LOVELACE", primary_role="executive_official"),
            _person("person:w_cancel", "Charles Babbage"),
            _person("person:t_cancel", "CHARLES BABBAGE", primary_role="executive_official"),
            _person("person:w_det_ok", "Katherine Johnson"),
            _person("person:t_det_ok", "KATHERINE JOHNSON", primary_role="executive_official"),
            _person("person:w_det_bad", "Dorothy Vaughan"),
            _person("person:t_det_bad", "DOROTHY VAUGHAN", primary_role="executive_official"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "a000000000000001", person_id="person:w_ev"),
            _ident("opm_plum_appointee", "plum:2024:a000000000000001", person_id="person:t_ev"),
            _ident("ct_witness_appearance", "a000000000000002", person_id="person:w_occ"),
            _ident("opm_plum_appointee", "plum:2024:a000000000000002", person_id="person:t_occ"),
            _ident("ct_witness_appearance", "a000000000000003", person_id="person:w_null"),
            _ident("opm_plum_appointee", "plum:2024:a000000000000003", person_id="person:t_null"),
            _ident("ct_witness_appearance", "a000000000000004", person_id="person:w_cancel"),
            _ident("opm_plum_appointee", "plum:2024:a000000000000004", person_id="person:t_cancel"),
            _ident("ct_witness_appearance", "a000000000000005", person_id="person:w_det_ok"),
            _ident("opm_plum_appointee", "plum:2024:a000000000000005", person_id="person:t_det_ok"),
            _ident("ct_witness_appearance", "a000000000000006", person_id="person:w_det_bad"),
            _ident("opm_plum_appointee", "plum:2024:a000000000000006", person_id="person:t_det_bad"),
        ],
        organizations=[_org(org_id, "National Aeronautics and Space Administration")],
        projected_relationships=[
            # All 6 witness edges start undated (`date_precision="unknown"` with placeholder Jan 1 date)
            _rel("ct_witness_appearance", "a000000000000001", "person:w_ev", "testified_representing", "federal_agencies", "nasa", org_id, valid_from=date(2023, 1, 1), valid_through=date(2023, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:a000000000000001", "person:t_ev", "appointed_to", "federal_agencies", "nasa", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
            _rel("ct_witness_appearance", "a000000000000002", "person:w_occ", "testified_representing", "federal_agencies", "nasa", org_id, valid_from=date(2023, 1, 1), valid_through=date(2023, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:a000000000000002", "person:t_occ", "appointed_to", "federal_agencies", "nasa", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
            _rel("ct_witness_appearance", "a000000000000003", "person:w_null", "testified_representing", "federal_agencies", "nasa", org_id, valid_from=date(2023, 1, 1), valid_through=date(2023, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:a000000000000003", "person:t_null", "appointed_to", "federal_agencies", "nasa", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
            _rel("ct_witness_appearance", "a000000000000004", "person:w_cancel", "testified_representing", "federal_agencies", "nasa", org_id, valid_from=date(2023, 1, 1), valid_through=date(2023, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:a000000000000004", "person:t_cancel", "appointed_to", "federal_agencies", "nasa", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
            _rel("ct_witness_appearance", "a000000000000005", "person:w_det_ok", "testified_representing", "federal_agencies", "nasa", org_id, valid_from=date(2019, 1, 1), valid_through=date(2019, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:a000000000000005", "person:t_det_ok", "appointed_to", "federal_agencies", "nasa", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
            _rel("ct_witness_appearance", "a000000000000006", "person:w_det_bad", "testified_representing", "federal_agencies", "nasa", org_id, valid_from=date(2019, 1, 1), valid_through=date(2019, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:a000000000000006", "person:t_det_bad", "appointed_to", "federal_agencies", "nasa", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
        ],
    )

    ct_wapp = pa.Table.from_pylist(
        [
            {"witness_key": "a000000000000001", "event_id": 1001, "occasion": "meeting:1001", "package_id": None},
            {"witness_key": "a000000000000002", "event_id": None, "occasion": "meeting:1002", "package_id": None},
            {"witness_key": "a000000000000003", "event_id": 1003, "occasion": "meeting:1003", "package_id": None},
            {"witness_key": "a000000000000004", "event_id": 1004, "occasion": "meeting:1004", "package_id": None},
            {"witness_key": "a000000000000005", "event_id": None, "occasion": "package:CHRG-116shrg10001", "package_id": "CHRG-116shrg10001"},
            {"witness_key": "a000000000000006", "event_id": None, "occasion": "package:CHRG-116shrg10002", "package_id": "CHRG-116shrg10002"},
        ],
        schema=pa.schema(
            [
                ("witness_key", pa.string()),
                ("event_id", pa.int64()),
                ("occasion", pa.string()),
                ("package_id", pa.string()),
            ]
        ),
    )
    ct_meetings_dated = pa.Table.from_pylist(
        [
            {"event_id": 1001, "chamber": "house", "meeting_date": date(2023, 6, 15), "not_held": False},
            {"event_id": 1002, "chamber": "senate", "meeting_date": date(2023, 7, 20), "not_held": False},
            {"event_id": 1003, "chamber": "house", "meeting_date": None, "not_held": False},  # genuinely undated!
            {"event_id": 1004, "chamber": "house", "meeting_date": date(2023, 8, 1), "not_held": True},  # cancelled!
        ],
        schema=pa.schema(
            [
                ("event_id", pa.int64()),
                ("chamber", pa.string()),
                ("meeting_date", pa.date32()),
                ("not_held", pa.bool_()),
            ]
        ),
    )
    ct_detail = pa.Table.from_pylist(
        [
            {"package_id": "CHRG-116shrg10001", "document_date": date(2020, 3, 10), "document_date_status": "accepted"},
            {"package_id": "CHRG-116shrg10002", "document_date": date(2020, 3, 10), "document_date_status": "unverified"},
        ],
        schema=pa.schema(
            [
                ("package_id", pa.string()),
                ("document_date", pa.date32()),
                ("document_date_status", pa.string()),
            ]
        ),
    )

    # Case 1: With dated ct_meetings + ct_detail -> exactly 3 recovered, 3 genuinely undated/cancelled/unverified stay held!
    cat_with_meetings = pc.CatalogTables(
        people=base_cat.people,
        entity_identifiers=base_cat.entity_identifiers,
        entity_labels=base_cat.entity_labels,
        entity_judgements=base_cat.entity_judgements,
        projected_relationships=base_cat.projected_relationships,
        review_queue=base_cat.review_queue,
        organizations=base_cat.organizations,
        ct_meetings=ct_meetings_dated,
        ct_witness_appearances=ct_wapp,
        ct_detail=ct_detail,
    )
    res = pc.run_person_corroboration(cat_with_meetings)
    recovered_pids = sorted(p.witness_person_id for p in res.proposals)
    assert recovered_pids == ["person:w_det_ok", "person:w_ev", "person:w_occ"]
    by_w = {p.witness_person_id: json.loads(p.rationale_json) for p in res.proposals}
    assert by_w["person:w_ev"]["witness_date_fallback"] == "ct-meetings:event_id=1001"
    assert by_w["person:w_occ"]["witness_date_fallback"] == "ct-meetings:event_id=1002"
    assert by_w["person:w_det_ok"]["witness_date_fallback"] == "ct-detail:package_id=CHRG-116shrg10001"
    assert res.summary["diagnostics"]["recovered_witness_edges_from_ct_meetings"] == 2
    assert res.summary["diagnostics"]["recovered_witness_edges_from_ct_detail"] == 1
    assert res.summary["diagnostics"]["held_undated_endpoint"] == 3

    # Case 2: Negative control — ct_meetings schema lacking a date column (as in seed-v72 source/ct-meetings.parquet)
    ct_meetings_nodate = pa.Table.from_pylist(
        [{"event_id": 1001, "chamber": "house", "source_sha256": "0" * 64}],
        schema=pa.schema([("event_id", pa.int64()), ("chamber", pa.string()), ("source_sha256", pa.string())]),
    )
    cat_nodate = pc.CatalogTables(
        people=base_cat.people,
        entity_identifiers=base_cat.entity_identifiers,
        entity_labels=base_cat.entity_labels,
        entity_judgements=base_cat.entity_judgements,
        projected_relationships=base_cat.projected_relationships,
        review_queue=base_cat.review_queue,
        organizations=base_cat.organizations,
        ct_meetings=ct_meetings_nodate,
        ct_witness_appearances=ct_wapp,
    )
    res_nodate = pc.run_person_corroboration(cat_nodate)
    assert res_nodate.proposals == []
    assert res_nodate.summary["diagnostics"]["ct_meetings_missing_date_column"] == 1
    assert res_nodate.summary["diagnostics"]["held_undated_endpoint"] == 6


def test_blind_audit_full_census_random_sample_and_conflict_overrides(tmp_path: Path) -> None:
    """Verify full_census, blind_random_sample boundary (142/183 vs 141/183), and challenge/conflict overrides."""
    org_id = "org:0000000000000088"
    org_sec = "0004441234"
    people_rows: list[dict[str, Any]] = []
    ident_rows: list[dict[str, Any]] = [_ident("sec", org_sec, org_id=org_id, entity_kind="organization")]
    rel_rows: list[dict[str, Any]] = []

    for idx in range(183):
        surname = f"Delta{idx:03d}"
        wpid = f"person:wd{idx:03d}"
        tpid = f"person:td{idx:03d}"
        wk = f"6{idx:015d}"
        tid = f"plum:2024:6{idx:015d}"
        people_rows.append(_person(wpid, f"Owen {surname}"))
        people_rows.append(_person(tpid, f"OWEN {surname.upper()}", primary_role="executive_official"))
        ident_rows.append(_ident("ct_witness_appearance", wk, person_id=wpid))
        ident_rows.append(_ident("opm_plum_appointee", tid, person_id=tpid))
        rel_rows.append(_rel("ct_witness_appearance", wk, wpid, "testified_representing", "sec", org_sec, org_id))
        rel_rows.append(_rel("opm_plum_appointee", tid, tpid, "appointed_to", "sec", org_sec, org_id))

    cat = _catalog(
        people=people_rows,
        identifiers=ident_rows,
        projected_relationships=rel_rows,
        organizations=[_org(org_id, "Delta Agency", org_kind="sec_registrant")],
    )
    res = pc.run_person_corroboration(cat)
    assert res.proposed_judgements.num_rows == 183
    jids = sorted(res.proposed_judgements["judgement_id"].to_pylist())
    stratum = "person:ct_witness_appearance~opm_plum_appointee@person-corrob-opm_plum-overlap_or_gap_le_5y@v1"

    ch_ok = tmp_path / "challenge_ok.jsonl"
    ch_ok.write_text("", encoding="utf-8")

    # 1. blind_random_sample with n=141, k=141 -> 181/183 = 0.989071 < 0.99 -> HOLD!
    rec_141 = {
        "strata": {
            stratum: {
                "mode": "blind_random_sample",
                "sampling_frame": "full_stratum",
                "items": [{"judgement_id": jid, "verdict": "TRUE"} for jid in jids[:141]],
            }
        }
    }
    b_141 = pc.evaluate_against_benchmarks(res.proposed_judgements, cat, challenge_path=ch_ok, blind_audit=rec_141)
    assert b_141["strata"][stratum]["hypergeometric_lb_95"] == pytest.approx(round(181 / 183, 6))
    assert b_141["strata"][stratum]["status"] == pc.VERDICT_HOLD

    # 2. blind_random_sample with n=142, k=142 -> 182/183 = 0.994536 >= 0.99 -> ELIGIBLE!
    rec_142 = {
        "strata": {
            stratum: {
                "mode": "blind_random_sample",
                "sampling_frame": "full_stratum",
                "items": [{"judgement_id": jid, "verdict": "TRUE"} for jid in jids[:142]],
            }
        }
    }
    b_142 = pc.evaluate_against_benchmarks(res.proposed_judgements, cat, challenge_path=ch_ok, blind_audit=rec_142)
    assert b_142["strata"][stratum]["hypergeometric_lb_95"] == pytest.approx(round(182 / 183, 6))
    assert b_142["strata"][stratum]["status"] == pc.VERDICT_ELIGIBLE

    # 3. full_census with 183/183 -> exact LB=1.0 -> ELIGIBLE (and fails closed if challenge.jsonl fails!)
    rec_full = {
        "strata": {
            stratum: {
                "mode": "full_census",
                "items": [{"judgement_id": jid, "verdict": "TRUE"} for jid in jids],
            }
        }
    }
    b_full = pc.evaluate_against_benchmarks(res.proposed_judgements, cat, challenge_path=ch_ok, blind_audit=rec_full)
    assert b_full["strata"][stratum]["hypergeometric_lb_95"] == pytest.approx(1.0)
    assert b_full["strata"][stratum]["status"] == pc.VERDICT_ELIGIBLE

    # Challenge violation MUST override even a 100% TRUE full_census receipt!
    ch_fail = tmp_path / "challenge_fail.jsonl"
    ch_fail.write_text(
        json.dumps(
            {
                "item_id": "ch-override-diff",
                "category": "planted-different",
                "entity_kind": "person",
                "expected": "different",
                "left": {"system": "ct_witness_appearance", "id": f"6{0:015d}"},
                "right": {"system": "opm_plum_appointee", "id": f"plum:2024:6{0:015d}"},
            }
        )
        + "\n",
        encoding="utf-8",
    )
    b_ch_fail = pc.evaluate_against_benchmarks(
        res.proposed_judgements, cat, challenge_path=ch_fail, blind_audit=rec_full
    )
    assert b_ch_fail["all_challenge_passed"] is False
    assert b_ch_fail["strata"][stratum]["status"] == pc.VERDICT_HOLD
    assert b_ch_fail["strata"][stratum]["hold_reason"] == "challenge_violation"
    assert b_ch_fail["pooled_blind_audit"]["all_challenge_passed"] is False
    assert b_ch_fail["pooled_blind_audit"]["all_strata_eligible"] is False


# --- 7. KILL-6 Round-1 Blind-Review Hardening & Adversarial Negative Controls ---------------------


def test_hypergeometric_input_validation_types_and_5000_5001_boundary_continuity() -> None:
    """Verify ValueError on bad alpha/bool types and exact continuity across N=5000/5001 switchover."""
    with pytest.raises(ValueError, match="alpha"):
        pc.hypergeometric_lower_bound(100, 50, 50, alpha=float("nan"))
    with pytest.raises(ValueError, match="alpha"):
        pc.hypergeometric_lower_bound(100, 50, 50, alpha=float("inf"))
    with pytest.raises(ValueError, match="alpha"):
        pc.hypergeometric_lower_bound(100, 50, 50, alpha="0.05")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="alpha"):
        pc.hypergeometric_lower_bound(100, 50, 50, alpha=True)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="n must be"):
        pc.hypergeometric_lower_bound(10, True, 1)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="k must be"):
        pc.hypergeometric_lower_bound(10, 5, True)  # type: ignore[arg-type]

    # Boundary continuity AND exact agreement across exact math.comb/Fraction (N=5000) vs log-gamma (N=5001, n=501 -> min=501>500).
    import math
    from fractions import Fraction

    alpha_frac = Fraction("0.05")
    for k in (501, 500, 495, 480):
        lb_exact_5000 = pc.hypergeometric_lower_bound(5000, 501, k)
        lb_loggamma_5001 = pc.hypergeometric_lower_bound(5001, 501, k)
        # Verify exact match of log-gamma branch against independent exact integer math.comb oracle at N=5001!
        m_loggamma = round(lb_loggamma_5001 * 5001)
        denom = math.comb(5001, 501)
        tail_at_m = sum(math.comb(m_loggamma, x) * math.comb(5001 - m_loggamma, 501 - x) for x in range(k, min(501, m_loggamma) + 1))
        tail_at_m_minus_1 = sum(
            math.comb(m_loggamma - 1, x) * math.comb(5001 - (m_loggamma - 1), 501 - x)
            for x in range(k, min(501, m_loggamma - 1) + 1)
        )
        assert tail_at_m * alpha_frac.denominator > alpha_frac.numerator * denom
        assert tail_at_m_minus_1 * alpha_frac.denominator <= alpha_frac.numerator * denom
        assert abs(lb_exact_5000 - lb_loggamma_5001) <= 1 / 5000


def test_blind_audit_receipt_security_hardening_and_schema_rejections(tmp_path: Path) -> None:
    """Reject symlinks, FIFOs/dirs, remote URIs, malformed JSON, non-Mapping, bool verdicts, dup/unknown jids."""
    org_id = "org:0000000000000090"
    cat = _catalog(
        people=[
            _person("person:w1", "Diana Prince"),
            _person("person:t1", "DIANA PRINCE", primary_role="executive_official"),
            _person("person:w2", "Bruce Wayne"),
            _person("person:t2", "BRUCE WAYNE", primary_role="executive_official"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "8100000000000001", person_id="person:w1"),
            _ident("opm_plum_appointee", "plum:2024:8100000000000001", person_id="person:t1"),
            _ident("ct_witness_appearance", "8100000000000002", person_id="person:w2"),
            _ident("opm_plum_appointee", "plum:2024:8100000000000002", person_id="person:t2"),
        ],
        organizations=[_org(org_id, "Justice Bureau")],
        projected_relationships=[
            _rel("ct_witness_appearance", "8100000000000001", "person:w1", "testified_representing", "federal_agencies", "jb", org_id),
            _rel("opm_plum_appointee", "plum:2024:8100000000000001", "person:t1", "appointed_to", "federal_agencies", "jb", org_id),
            _rel("ct_witness_appearance", "8100000000000002", "person:w2", "testified_representing", "federal_agencies", "jb", org_id),
            _rel("opm_plum_appointee", "plum:2024:8100000000000002", "person:t2", "appointed_to", "federal_agencies", "jb", org_id),
        ],
    )
    res = pc.run_person_corroboration(cat)
    assert res.proposed_judgements.num_rows == 2
    jids = sorted(res.proposed_judgements["judgement_id"].to_pylist())
    stratum = "person:ct_witness_appearance~opm_plum_appointee@person-corrob-opm_plum-overlap_or_gap_le_5y@v1"

    ch_path = tmp_path / "ch.jsonl"
    ch_path.write_text("", encoding="utf-8")

    # 1. Remote URIs (str and Path-collapsed) -> ValueError
    for uri in (
        "s3://bucket/receipt.json",
        "https://example.com/receipt.json",
        "http://example.com/receipt.json",
        "file:///etc/passwd",
        "md:mydb",
        "motherduck:mydb",
        Path("s3://bucket/receipt.json"),
        Path("https://example.com/receipt.json"),
    ):
        with pytest.raises(ValueError, match="Refusing remote URI"):
            pc._load_blind_audit_receipt(uri)

    # 2. Symlink, directory, and FIFO receipt paths -> ValueError
    real_receipt = tmp_path / "real_receipt.json"
    real_receipt.write_text(
        json.dumps({"strata": {stratum: {"mode": "full_census", "items": [{"judgement_id": j, "verdict": "TRUE"} for j in jids]}}}),
        encoding="utf-8",
    )
    sym_receipt = tmp_path / "sym_receipt.json"
    sym_receipt.symlink_to(real_receipt)
    with pytest.raises(ValueError, match="Refusing symlink"):
        pc._load_blind_audit_receipt(sym_receipt)

    with pytest.raises(ValueError, match="non-regular"):
        pc._load_blind_audit_receipt(tmp_path)

    if hasattr(os, "mkfifo"):
        fifo_path = tmp_path / "receipt.fifo"
        os.mkfifo(fifo_path)
        with pytest.raises(ValueError, match="non-regular"):
            pc._load_blind_audit_receipt(fifo_path)

    # 3. Malformed JSON, non-UTF-8 bytes, JSON list, and non-Mapping in-memory inputs -> ValueError
    bad_json = tmp_path / "bad.json"
    bad_json.write_text("{not valid json", encoding="utf-8")
    with pytest.raises(ValueError, match="Invalid blind audit receipt JSON"):
        pc._load_blind_audit_receipt(bad_json)

    bad_utf8 = tmp_path / "bad_utf8.json"
    bad_utf8.write_bytes(b"\xff\xfe\xfd")
    with pytest.raises(ValueError, match="Invalid blind audit receipt JSON"):
        pc._load_blind_audit_receipt(bad_utf8)

    list_json = tmp_path / "list.json"
    list_json.write_text("[]", encoding="utf-8")
    with pytest.raises(ValueError, match="JSON object"):
        pc._load_blind_audit_receipt(list_json)

    for bad_mem in ([], 123, True):
        with pytest.raises(ValueError, match="Mapping"):
            pc._load_blind_audit_receipt(bad_mem)  # type: ignore[arg-type]

    # 4. Duplicate judgement_id -> fail closed
    dup_rec = {
        "strata": {
            stratum: {
                "mode": "full_census",
                "items": [
                    {"judgement_id": jids[0], "verdict": "TRUE"},
                    {"judgement_id": jids[0], "verdict": "TRUE"},
                ],
            }
        }
    }
    b_dup = pc.evaluate_against_benchmarks(res.proposed_judgements, cat, challenge_path=ch_path, blind_audit=dup_rec)
    assert b_dup["strata"][stratum]["blind_audit"]["valid"] is False
    assert "Duplicate" in b_dup["strata"][stratum]["blind_audit"]["error"]
    assert b_dup["strata"][stratum]["status"] == pc.VERDICT_HOLD

    # 5. Unknown / fabricated judgement_id -> fail closed
    unk_rec = {
        "strata": {
            stratum: {
                "mode": "full_census",
                "items": [
                    {"judgement_id": jids[0], "verdict": "TRUE"},
                    {"judgement_id": "j-fabricated-does-not-exist", "verdict": "TRUE"},
                ],
            }
        }
    }
    b_unk = pc.evaluate_against_benchmarks(res.proposed_judgements, cat, challenge_path=ch_path, blind_audit=unk_rec)
    assert b_unk["strata"][stratum]["blind_audit"]["valid"] is False
    assert "does not belong" in b_unk["strata"][stratum]["blind_audit"]["error"]
    assert b_unk["strata"][stratum]["status"] == pc.VERDICT_HOLD

    # 6. Non-string verdict (JSON boolean True / False) and non-string judgement_id -> fail closed
    bool_v_rec = {
        "strata": {
            stratum: {
                "mode": "full_census",
                "items": [
                    {"judgement_id": jids[0], "verdict": True},
                    {"judgement_id": jids[1], "verdict": "TRUE"},
                ],
            }
        }
    }
    b_bool_v = pc.evaluate_against_benchmarks(res.proposed_judgements, cat, challenge_path=ch_path, blind_audit=bool_v_rec)
    assert b_bool_v["strata"][stratum]["blind_audit"]["valid"] is False
    assert "must be a str" in b_bool_v["strata"][stratum]["blind_audit"]["error"]
    assert b_bool_v["strata"][stratum]["status"] == pc.VERDICT_HOLD

    int_jid_rec = {
        "strata": {
            stratum: {
                "mode": "full_census",
                "items": [
                    {"judgement_id": 12345, "verdict": "TRUE"},
                    {"judgement_id": jids[1], "verdict": "TRUE"},
                ],
            }
        }
    }
    b_int_jid = pc.evaluate_against_benchmarks(res.proposed_judgements, cat, challenge_path=ch_path, blind_audit=int_jid_rec)
    assert b_int_jid["strata"][stratum]["blind_audit"]["valid"] is False
    assert "must be a non-empty str" in b_int_jid["strata"][stratum]["blind_audit"]["error"]
    assert b_int_jid["strata"][stratum]["status"] == pc.VERDICT_HOLD

    # 7. Real regular file receipt still passes end-to-end!
    b_ok = pc.evaluate_against_benchmarks(res.proposed_judgements, cat, challenge_path=ch_path, blind_audit=real_receipt)
    assert b_ok["strata"][stratum]["status"] == pc.VERDICT_ELIGIBLE
    assert b_ok["pooled_blind_audit"]["all_strata_eligible"] is True
    assert b_ok["pooled_blind_audit"]["littlesis_conflicts_total"] == 0
    assert b_ok["pooled_blind_audit"]["all_challenge_passed"] is True


def test_littlesis_conflict_blocks_100pct_full_census_and_reflected_in_pooled(tmp_path: Path) -> None:
    """Even a 100% TRUE full_census blind audit MUST HOLD when littlesis_conflicts > 0, and pooled reports it."""
    org_id = "org:0000000000000091"
    org_sec = "0006665544"
    cat = _catalog(
        people=[
            _person("person:w1", "Arthur Pendelton", birth_year=None),
            _person("person:t1", "ARTHUR PENDELTON", birth_year=1982, primary_role="executive_official"),
        ],
        identifiers=[
            _ident("sec", org_sec, org_id=org_id, entity_kind="organization"),
            _ident("ct_witness_appearance", "8200000000000001", person_id="person:w1"),
            _ident("opm_plum_appointee", "plum:2024:8200000000000001", person_id="person:t1"),
        ],
        organizations=[_org(org_id, "Pendelton Holdings", org_kind="sec_registrant")],
        projected_relationships=[
            _rel("ct_witness_appearance", "8200000000000001", "person:w1", "testified_representing", "sec", org_sec, org_id),
            _rel("opm_plum_appointee", "plum:2024:8200000000000001", "person:t1", "appointed_to", "sec", org_sec, org_id),
        ],
    )
    res = pc.run_person_corroboration(cat)
    assert res.proposed_judgements.num_rows == 1
    jid = res.proposed_judgements["judgement_id"].to_pylist()[0]
    stratum = "person:ct_witness_appearance~opm_plum_appointee@person-corrob-opm_plum-overlap_or_gap_le_5y@v1"

    ls_dir = tmp_path / "ls_conf"
    ls_dir.mkdir()
    with gzip.open(ls_dir / "entities.json.gz", "wt", encoding="utf-8") as fh:
        json.dump(
            [
                {
                    "type": "entities",
                    "id": 10,
                    "attributes": {
                        "id": 10,
                        "name": "Pendelton Holdings",
                        "primary_ext": "Org",
                        "extensions": {"PublicCompany": {"sec_cik": "6665544"}},
                    },
                },
                {
                    "type": "entities",
                    "id": 20,
                    "attributes": {
                        "id": 20,
                        "name": "Arthur Pendelton",
                        "primary_ext": "Person",
                        "start_date": "1950-01-01",  # conflicts with target birth_year=1982!
                        "extensions": {"Person": {"name_first": "Arthur", "name_last": "Pendelton"}},
                    },
                },
            ],
            fh,
        )
    with gzip.open(ls_dir / "relationships.json.gz", "wt", encoding="utf-8") as fh:
        json.dump(
            [{"type": "relationships", "id": 30, "attributes": {"id": 30, "entity1_id": 20, "entity2_id": 10, "category_id": 1}}],
            fh,
        )
    ch_path = tmp_path / "ch.jsonl"
    ch_path.write_text("", encoding="utf-8")

    rec_full = {"strata": {stratum: {"mode": "full_census", "items": [{"judgement_id": jid, "verdict": "TRUE"}]}}}
    bench = pc.evaluate_against_benchmarks(
        res.proposed_judgements, cat, challenge_path=ch_path, littlesis_dir=ls_dir, blind_audit=rec_full
    )
    assert bench["strata"][stratum]["status"] == pc.VERDICT_HOLD
    assert bench["strata"][stratum]["hold_reason"] == "littlesis_biographical_conflict"
    assert bench["strata"][stratum]["eligible_for_ratification"] is False
    assert bench["eligible_strata"] == []
    assert bench["pooled_blind_audit"]["all_strata_eligible"] is False
    assert bench["pooled_blind_audit"]["littlesis_conflicts_total"] == 1
    assert bench["pooled_blind_audit"]["all_challenge_passed"] is True


def test_unrounded_threshold_comparison_20099_19898_fails_closed(tmp_path: Path) -> None:
    """N=20099, n=20099, k=19898 gives 0.9899995... which rounds to 0.990000 but MUST fail closed (< 0.99)."""
    N = 20_099
    k = 19_898
    exact_lb = pc.hypergeometric_lower_bound(N, N, k)
    assert exact_lb < pc.THRESHOLD
    assert round(exact_lb, 6) == 0.99

    stratum = "person:ct_witness_appearance~opm_plum_appointee@person-corrob-opm_plum-overlap_or_gap_le_5y@v1"
    ts = datetime(2026, 12, 25, 0, 0, tzinfo=UTC)
    jids = [f"j-unrounded-{i:05d}" for i in range(N)]
    prop_tbl = pa.Table.from_pydict(
        {
            "judgement_id": jids,
            "entity_kind": ["person"] * N,
            "left_source_system": ["ct_witness_appearance"] * N,
            "left_source_identifier": [f"w{i:05d}" for i in range(N)],
            "right_source_system": ["opm_plum_appointee"] * N,
            "right_source_identifier": [f"p{i:05d}" for i in range(N)],
            "judgement": ["positive"] * N,
            "evidence_grade": ["E4"] * N,
            "method_version": ["person-corrob-opm_plum-overlap_or_gap_le_5y@v1"] * N,
            "actor": [pc.ACTOR] * N,
            "created_at": [ts] * N,
            "retracted_at": [None] * N,
            "rationale": ["{}"] * N,
            "audience": [pc.DEFAULT_AUDIENCE] * N,
        },
        schema=pc.ENTITY_JUDGEMENTS_SCHEMA,
    )
    receipt = {
        "strata": {
            stratum: {
                "mode": "full_census",
                "items": [{"judgement_id": jid, "verdict": "TRUE" if i < k else "FALSE"} for i, jid in enumerate(jids)],
            }
        }
    }
    ch_path = tmp_path / "ch_empty.jsonl"
    ch_path.write_text("", encoding="utf-8")
    empty_cat = _catalog(people=[], identifiers=[], organizations=[], projected_relationships=[])

    bench = pc.evaluate_against_benchmarks(prop_tbl, empty_cat, challenge_path=ch_path, blind_audit=receipt)
    s_out = bench["strata"][stratum]
    assert s_out["hypergeometric_lb_95"] == 0.99  # Display rounds to 0.990000...
    assert s_out["meets_threshold"] is False  # ...but exact unrounded comparison is strictly < 0.99!
    assert s_out["eligible_for_ratification"] is False
    assert s_out["status"] == pc.VERDICT_HOLD
    assert s_out["hold_reason"] == "hypergeometric_lb_below_threshold"
    assert bench["pooled_blind_audit"]["meets_threshold"] is False
    assert bench["pooled_blind_audit"]["all_strata_eligible"] is False


def test_ct_meetings_io_hardening_glob_isolation_and_ambiguity_branches(tmp_path: Path) -> None:
    """Verify symlink/URI/glob-char isolation on ct-meetings, multi-date ambiguity rejection, 2b/2c branches & w_date_fb."""
    import pyarrow.parquet as pq

    org_id = "org:0000000000000092"
    base_cat = _catalog(
        people=[
            _person("person:w_glob", "Marie Curie"),
            _person("person:t_glob", "MARIE CURIE", primary_role="executive_official"),
            _person("person:w_decoy", "Pierre Curie"),
            _person("person:t_decoy", "PIERRE CURIE", primary_role="executive_official"),
            _person("person:w_amb_ev", "Niels Bohr"),
            _person("person:t_amb_ev", "NIELS BOHR", primary_role="executive_official"),
            _person("person:w_amb_pkg", "Max Planck"),
            _person("person:t_amb_pkg", "MAX PLANCK", primary_role="executive_official"),
            _person("person:w_amb_det", "Erwin Schrodinger"),
            _person("person:t_amb_det", "ERWIN SCHRODINGER", primary_role="executive_official"),
            _person("person:w_2b", "Lise Meitner"),
            _person("person:t_2b", "LISE MEITNER", primary_role="executive_official"),
            _person("person:w_2c", "Rosalind Franklin"),
            _person("person:t_2c", "ROSALIND FRANKLIN", primary_role="executive_official"),
            _person("person:w_mixed", "Richard Feynman"),
            _person("person:t_mixed", "RICHARD FEYNMAN", primary_role="executive_official"),
            _person("person:w_native_wins", "Enrico Fermi"),
            _person("person:t_native_wins", "ENRICO FERMI", primary_role="executive_official"),
        ],
        identifiers=[
            _ident("ct_witness_appearance", "b000000000000001", person_id="person:w_glob"),
            _ident("opm_plum_appointee", "plum:2024:b000000000000001", person_id="person:t_glob"),
            _ident("ct_witness_appearance", "b000000000000002", person_id="person:w_decoy"),
            _ident("opm_plum_appointee", "plum:2024:b000000000000002", person_id="person:t_decoy"),
            _ident("ct_witness_appearance", "b000000000000003", person_id="person:w_amb_ev"),
            _ident("opm_plum_appointee", "plum:2024:b000000000000003", person_id="person:t_amb_ev"),
            _ident("ct_witness_appearance", "b000000000000004", person_id="person:w_amb_pkg"),
            _ident("opm_plum_appointee", "plum:2024:b000000000000004", person_id="person:t_amb_pkg"),
            _ident("ct_witness_appearance", "b000000000000005", person_id="person:w_amb_det"),
            _ident("opm_plum_appointee", "plum:2024:b000000000000005", person_id="person:t_amb_det"),
            _ident("ct_witness_appearance", "b000000000000006", person_id="person:w_2b"),
            _ident("opm_plum_appointee", "plum:2024:b000000000000006", person_id="person:t_2b"),
            _ident("ct_witness_appearance", "b000000000000007", person_id="person:w_2c"),
            _ident("opm_plum_appointee", "plum:2024:b000000000000007", person_id="person:t_2c"),
            _ident("ct_witness_appearance", "b000000000000008", person_id="person:w_mixed"),
            _ident("ct_witness_appearance", "b000000000000009", person_id="person:w_mixed"),
            _ident("opm_plum_appointee", "plum:2024:b000000000000008", person_id="person:t_mixed"),
            _ident("ct_witness_appearance", "b000000000000010", person_id="person:w_native_wins"),
            _ident("ct_witness_appearance", "b000000000000011", person_id="person:w_native_wins"),
            _ident("opm_plum_appointee", "plum:2024:b000000000000010", person_id="person:t_native_wins"),
        ],
        organizations=[_org(org_id, "National Science Foundation")],
        projected_relationships=[
            _rel("ct_witness_appearance", "b000000000000001", "person:w_glob", "testified_representing", "federal_agencies", "nsf", org_id, valid_from=date(2023, 1, 1), valid_through=date(2023, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:b000000000000001", "person:t_glob", "appointed_to", "federal_agencies", "nsf", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
            _rel("ct_witness_appearance", "b000000000000002", "person:w_decoy", "testified_representing", "federal_agencies", "nsf", org_id, valid_from=date(2023, 1, 1), valid_through=date(2023, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:b000000000000002", "person:t_decoy", "appointed_to", "federal_agencies", "nsf", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
            _rel("ct_witness_appearance", "b000000000000003", "person:w_amb_ev", "testified_representing", "federal_agencies", "nsf", org_id, valid_from=date(2023, 1, 1), valid_through=date(2023, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:b000000000000003", "person:t_amb_ev", "appointed_to", "federal_agencies", "nsf", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
            _rel("ct_witness_appearance", "b000000000000004", "person:w_amb_pkg", "testified_representing", "federal_agencies", "nsf", org_id, valid_from=date(2023, 1, 1), valid_through=date(2023, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:b000000000000004", "person:t_amb_pkg", "appointed_to", "federal_agencies", "nsf", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
            _rel("ct_witness_appearance", "b000000000000005", "person:w_amb_det", "testified_representing", "federal_agencies", "nsf", org_id, valid_from=date(2023, 1, 1), valid_through=date(2023, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:b000000000000005", "person:t_amb_det", "appointed_to", "federal_agencies", "nsf", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
            _rel("ct_witness_appearance", "b000000000000006", "person:w_2b", "testified_representing", "federal_agencies", "nsf", org_id, valid_from=date(2023, 1, 1), valid_through=date(2023, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:b000000000000006", "person:t_2b", "appointed_to", "federal_agencies", "nsf", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
            _rel("ct_witness_appearance", "b000000000000007", "person:w_2c", "testified_representing", "federal_agencies", "nsf", org_id, valid_from=date(2023, 1, 1), valid_through=date(2023, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:b000000000000007", "person:t_2c", "appointed_to", "federal_agencies", "nsf", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
            # w_mixed has BOTH a stale native edge (1995, >20y away) AND a closer fallback edge (2023-06-15) -> fallback wins!
            _rel("ct_witness_appearance", "b000000000000008", "person:w_mixed", "testified_representing", "federal_agencies", "nsf", org_id, valid_from=date(1995, 1, 1), valid_through=date(1995, 1, 1), date_precision="exact_day"),
            _rel("ct_witness_appearance", "b000000000000009", "person:w_mixed", "testified_representing", "federal_agencies", "nsf", org_id, valid_from=date(2023, 1, 1), valid_through=date(2023, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:b000000000000008", "person:t_mixed", "appointed_to", "federal_agencies", "nsf", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
            # w_native_wins has a close native edge (2024-01-10) AND an older fallback edge (2015-01-01) -> native wins (no fallback attr)!
            _rel("ct_witness_appearance", "b000000000000010", "person:w_native_wins", "testified_representing", "federal_agencies", "nsf", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10), date_precision="exact_day"),
            _rel("ct_witness_appearance", "b000000000000011", "person:w_native_wins", "testified_representing", "federal_agencies", "nsf", org_id, valid_from=date(2015, 1, 1), valid_through=date(2015, 1, 1), date_precision="unknown"),
            _rel("opm_plum_appointee", "plum:2024:b000000000000010", "person:t_native_wins", "appointed_to", "federal_agencies", "nsf", org_id, valid_from=date(2024, 1, 10), valid_through=date(2024, 1, 10)),
        ],
    )

    # Literal glob-metacharacter filename `m[12].parquet` + decoy `m1.parquet`!
    # Also uses reserved-keyword column name `"date"` and a non-integer `event_id` string ("EV-BAD")!
    m_schema = pa.schema([("event_id", pa.string()), ("date", pa.date32()), ("not_held", pa.bool_())])
    m_literal = tmp_path / "m[12].parquet"
    m_decoy = tmp_path / "m1.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"event_id": "2001", "date": date(2023, 6, 15), "not_held": False},
                {"event_id": "2003", "date": date(2023, 5, 1), "not_held": False},
                {"event_id": "2004", "date": date(2023, 9, 1), "not_held": False},
                {"event_id": "2011", "date": date(2015, 1, 1), "not_held": False},
                {"event_id": "EV-BAD", "date": date(2023, 6, 1), "not_held": False},
            ],
            schema=m_schema,
        ),
        m_literal,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [{"event_id": "2002", "date": date(2023, 6, 20), "not_held": False}],
            schema=m_schema,
        ),
        m_decoy,
    )

    # 1. Symlink and remote URI rejections on ct_meetings
    m_sym = tmp_path / "m_sym.parquet"
    m_sym.symlink_to(m_literal)
    with pytest.raises(ValueError, match="Refusing symlink"):
        pc.run_person_corroboration(
            pc.CatalogTables(
                people=base_cat.people,
                entity_identifiers=base_cat.entity_identifiers,
                entity_labels=base_cat.entity_labels,
                entity_judgements=base_cat.entity_judgements,
                projected_relationships=base_cat.projected_relationships,
                organizations=base_cat.organizations,
                ct_meetings=m_sym,
            )
        )
    for bad_uri in ("s3://bucket/m.parquet", "https://example.com/m.parquet", "file:///tmp/m.parquet", "md:db", Path("s3://bucket/m.parquet")):
        with pytest.raises(ValueError, match="Refusing remote URI"):
            pc.run_person_corroboration(
                pc.CatalogTables(
                    people=base_cat.people,
                    entity_identifiers=base_cat.entity_identifiers,
                    entity_labels=base_cat.entity_labels,
                    entity_judgements=base_cat.entity_judgements,
                    projected_relationships=base_cat.projected_relationships,
                    organizations=base_cat.organizations,
                    ct_meetings=bad_uri,
                )
            )
    with pytest.raises(ValueError, match="non-regular"):
        pc.run_person_corroboration(
            pc.CatalogTables(
                people=base_cat.people,
                entity_identifiers=base_cat.entity_identifiers,
                entity_labels=base_cat.entity_labels,
                entity_judgements=base_cat.entity_judgements,
                projected_relationships=base_cat.projected_relationships,
                organizations=base_cat.organizations,
                ct_meetings=tmp_path,
            )
        )

    # 2. Full run with literal `m[12].parquet` + multi-row ambiguity + branches 2b & 2c + w_date_fb attribution
    ct_wapp = pa.Table.from_pylist(
        [
            # Non-integer event_id falls through safely to occasion='meeting:2001'
            {"witness_key": "b000000000000001", "event_id": "NOT_AN_INT", "occasion": "meeting:2001", "package_id": None, "page_url": None},
            # Points to decoy m1.parquet event 2002 -> MUST NOT resolve when reading literal m[12].parquet!
            {"witness_key": "b000000000000002", "event_id": "2002", "occasion": None, "package_id": None, "page_url": None},
            # Conflicting event_id rows for SAME witness_key (2003 -> May 1 vs 2004 -> Sep 1) -> MUST REJECT (and NOT fall back to ct_detail)!
            {"witness_key": "b000000000000003", "event_id": "2003", "occasion": None, "package_id": "PKG-OK-FALLBACK", "page_url": None},
            {"witness_key": "b000000000000003", "event_id": "2004", "occasion": None, "package_id": "PKG-OK-FALLBACK", "page_url": None},
            # Conflicting package_id rows for SAME witness_key -> MUST REJECT!
            {"witness_key": "b000000000000004", "event_id": None, "occasion": None, "package_id": "PKG-A", "page_url": None},
            {"witness_key": "b000000000000004", "event_id": None, "occasion": None, "package_id": "PKG-B", "page_url": None},
            # Single package_id with COUNT(DISTINCT document_date) > 1 in ct_detail -> MUST REJECT!
            {"witness_key": "b000000000000005", "event_id": None, "occasion": None, "package_id": "PKG-MULTI-DATE", "page_url": None},
            # Branch 2c (page_url -> ct_sources -> ct_links -> ct_detail)
            {"witness_key": "b000000000000007", "event_id": None, "occasion": None, "package_id": None, "page_url": "https://senate.example/hearing-7"},
            # w_mixed fallback edge (2023-06-15) beats stale native 1995 edge!
            {"witness_key": "b000000000000009", "event_id": "2001", "occasion": None, "package_id": None, "page_url": None},
            # w_native_wins fallback edge (2015-01-01) loses to close native 2024-01-10 edge!
            {"witness_key": "b000000000000011", "event_id": "2011", "occasion": None, "package_id": None, "page_url": None},
        ],
        schema=pa.schema(
            [
                ("witness_key", pa.string()),
                ("event_id", pa.string()),
                ("occasion", pa.string()),
                ("package_id", pa.string()),
                ("page_url", pa.string()),
            ]
        ),
    )
    ct_detail = pa.Table.from_pylist(
        [
            {"package_id": "PKG-OK-FALLBACK", "witness_keys": [], "link_key": None, "document_date": date(2023, 5, 1), "document_date_status": "accepted"},
            {"package_id": "PKG-A", "witness_keys": [], "link_key": None, "document_date": date(2023, 2, 1), "document_date_status": "accepted"},
            {"package_id": "PKG-B", "witness_keys": [], "link_key": None, "document_date": date(2023, 8, 1), "document_date_status": "accepted"},
            {"package_id": "PKG-MULTI-DATE", "witness_keys": [], "link_key": None, "document_date": date(2023, 3, 1), "document_date_status": "accepted"},
            {"package_id": "PKG-MULTI-DATE", "witness_keys": [], "link_key": None, "document_date": date(2023, 4, 1), "document_date_status": "accepted"},
            # Branch 2b (detail.witness_keys array)
            {"package_id": None, "witness_keys": ["b000000000000006"], "link_key": None, "document_date": date(2023, 10, 5), "document_date_status": "accepted"},
            # Branch 2c (link_key)
            {"package_id": None, "witness_keys": [], "link_key": "lk-senate-7", "document_date": date(2023, 11, 12), "document_date_status": "accepted"},
        ],
        schema=pa.schema(
            [
                ("package_id", pa.string()),
                ("witness_keys", pa.list_(pa.string())),
                ("link_key", pa.string()),
                ("document_date", pa.date32()),
                ("document_date_status", pa.string()),
            ]
        ),
    )
    ct_sources = pa.Table.from_pylist(
        [{"url": "https://senate.example/hearing-7", "list_row": "row-7"}],
        schema=pa.schema([("url", pa.string()), ("list_row", pa.string())]),
    )
    ct_links = pa.Table.from_pylist(
        [{"list_row": "row-7", "link_key": "lk-senate-7"}],
        schema=pa.schema([("list_row", pa.string()), ("link_key", pa.string())]),
    )

    cat_full = pc.CatalogTables(
        people=base_cat.people,
        entity_identifiers=base_cat.entity_identifiers,
        entity_labels=base_cat.entity_labels,
        entity_judgements=base_cat.entity_judgements,
        projected_relationships=base_cat.projected_relationships,
        organizations=base_cat.organizations,
        ct_meetings=m_literal,
        ct_witness_appearances=ct_wapp,
        ct_detail=ct_detail,
        ct_sources=ct_sources,
        ct_links=ct_links,
    )
    res = pc.run_person_corroboration(cat_full)
    by_w = {p.witness_person_id: json.loads(p.rationale_json) for p in res.proposals}
    assert sorted(by_w.keys()) == [
        "person:w_2b",
        "person:w_2c",
        "person:w_glob",
        "person:w_mixed",
        "person:w_native_wins",
    ]
    assert by_w["person:w_glob"]["witness_date_fallback"] == "ct-meetings:event_id=2001"
    assert by_w["person:w_2b"]["witness_date_fallback"] == "ct-detail:witness_keys"
    assert by_w["person:w_2c"]["witness_date_fallback"] == "ct-detail:page_url"
    # w_mixed winning interval came from fallback edge (beats stale 1995 native edge) -> attributed!
    assert by_w["person:w_mixed"]["witness_date_fallback"] == "ct-meetings:event_id=2001"
    # w_native_wins winning interval came from native 2024 edge -> NOT attributed to fallback!
    assert "witness_date_fallback" not in by_w["person:w_native_wins"]
    # Decoy (m1.parquet) + all 3 ambiguous witnesses MUST remain held undated!
    assert res.summary["diagnostics"]["ct_meetings_ambiguous_witness_key_rejected"] == 1
    assert res.summary["diagnostics"]["ct_detail_ambiguous_witness_key_rejected"] == 2
    assert res.summary["diagnostics"]["held_undated_endpoint"] == 4

    # 3. Missing required columns on ct_sources / ct_links degrades cleanly without crashing DuckDB
    bad_sources = pa.Table.from_pylist([{"wrong_col": "x"}], schema=pa.schema([("wrong_col", pa.string())]))
    cat_bad_src = pc.CatalogTables(
        people=base_cat.people,
        entity_identifiers=base_cat.entity_identifiers,
        entity_labels=base_cat.entity_labels,
        entity_judgements=base_cat.entity_judgements,
        projected_relationships=base_cat.projected_relationships,
        organizations=base_cat.organizations,
        ct_meetings=m_literal,
        ct_witness_appearances=ct_wapp,
        ct_detail=ct_detail,
        ct_sources=bad_sources,
        ct_links=ct_links,
    )
    res_bad_src = pc.run_person_corroboration(cat_bad_src)
    assert res_bad_src.summary["diagnostics"]["ct_detail_sources_or_links_missing_columns"] == 1
    assert "person:w_2c" not in {p.witness_person_id for p in res_bad_src.proposals}


# --- 8. Wave 2C Owner-Ratified Publishable Promotion & Wave 3 Witness Org-Affiliation Matching ----


def test_publishable_ratified_emit_mode_and_ratify_helper_fail_closed() -> None:
    """emit_mode='publishable_ratified' promotes ONLY the 10 owner-ratified Wave 2C strata with
    publishable endpoints; unratified strata, private witnesses, and holds stay out."""
    import duckdb

    org_id = "org:0000000000000101"
    org_sec = "0009090901"

    # Config validation: publishable_ratified refuses bad actor, bad grade, disabled hold exclusions, or non-bool flags.
    with pytest.raises(ValueError, match="actor"):
        pc.CorroborationConfig(emit_mode="publishable_ratified", actor="rogue@v1")
    with pytest.raises(ValueError, match="evidence_grade"):
        pc.CorroborationConfig(emit_mode="publishable_ratified", evidence_grade="E3")
    with pytest.raises(ValueError, match="exclude_people_touching_holds"):
        pc.CorroborationConfig(emit_mode="publishable_ratified", exclude_people_touching_holds=False)
    with pytest.raises(ValueError, match="internal_evidence_only"):
        pc.CorroborationConfig(emit_mode="internal_judgements", audience="publishable")
    with pytest.raises(ValueError, match="exclude_people_touching_holds must be bool"):
        pc.CorroborationConfig(exclude_people_touching_holds="false")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="include_entity_relationships must be bool"):
        pc.CorroborationConfig(include_entity_relationships="false")  # type: ignore[arg-type]

    # Build a catalog with:
    # 1. Clean ratified Wave 2C pair (opm_plum @ tight, both publishable) -> PROMOTED to publishable!
    # 2. Private-witness ratified Wave 2C pair (witness audience='internal_evidence_only') -> HELD!
    # 3. Unratified pool pair (irs990_part7, both publishable) -> HELD!
    cat = _catalog(
        people=[
            _person("person:w_ok", "Elena Rostova", audience="publishable"),
            _person("person:t_ok", "ELENA ROSTOVA", primary_role="executive_official", audience="publishable"),
            _person("person:w_priv", "Marcus Vance", audience="internal_evidence_only"),
            _person("person:t_priv", "MARCUS VANCE", primary_role="executive_official", audience="publishable"),
            _person("person:w_990", "Clara Oswald", audience="publishable"),
            _person("person:t_990", "CLARA OSWALD", primary_role="nonprofit_officer", audience="publishable"),
        ],
        identifiers=[
            _ident("federal_agencies", "doe", org_id=org_id, entity_kind="organization"),
            _ident("sec", org_sec, org_id=org_id, entity_kind="organization"),
            _ident("ct_witness_appearance", "c100000000000001", person_id="person:w_ok", audience="publishable"),
            _ident("opm_plum_appointee", "plum:2024:c100000000000001", person_id="person:t_ok", audience="publishable"),
            _ident("ct_witness_appearance", "c100000000000002", person_id="person:w_priv", audience="internal_evidence_only"),
            _ident("opm_plum_appointee", "plum:2024:c100000000000002", person_id="person:t_priv", audience="publishable"),
            _ident("ct_witness_appearance", "c100000000000003", person_id="person:w_990", audience="publishable"),
            _ident("person_mention", "irs990-part7:c100000000000003", person_id="person:t_990", audience="publishable"),
        ],
        organizations=[_org(org_id, "Energy Department")],
        projected_relationships=[
            _rel("ct_witness_appearance", "c100000000000001", "person:w_ok", "testified_representing", "federal_agencies", "doe", org_id),
            _rel("opm_plum_appointee", "plum:2024:c100000000000001", "person:t_ok", "appointed_to", "federal_agencies", "doe", org_id),
            _rel("ct_witness_appearance", "c100000000000002", "person:w_priv", "testified_representing", "federal_agencies", "doe", org_id, audience="internal_evidence_only"),
            _rel("opm_plum_appointee", "plum:2024:c100000000000002", "person:t_priv", "appointed_to", "federal_agencies", "doe", org_id),
            _rel("ct_witness_appearance", "c100000000000003", "person:w_990", "testified_representing", "federal_agencies", "doe", org_id),
            _rel("person_mention", "irs990-part7:c100000000000003", "person:t_990", "nonprofit_officer_or_director_of", "federal_agencies", "doe", org_id),
        ],
    )

    # Default mode still keeps judgements empty and internal_evidence_only.
    res_default = pc.run_person_corroboration(cat)
    assert res_default.judgements.num_rows == 0
    assert res_default.proposed_judgements.num_rows == 3

    # Explicit opt-in publishable_ratified promotes ONLY the 1 ratified publishable pair!
    res_rat = pc.run_person_corroboration(cat, pc.CorroborationConfig(emit_mode="publishable_ratified"))
    assert res_rat.judgements.num_rows == 1
    assert res_rat.summary["emitted_publishable_ratified_total"] == 1
    assert res_rat.summary["held_from_ratified_publication_total"] == 2
    assert res_rat.summary["ratification_ruling"] == guards.WAVE2C_CORROB_RATIFICATION_RULING
    jrow = res_rat.judgements.to_pylist()[0]
    assert jrow["left_source_identifier"] == "c100000000000001"
    assert jrow["audience"] == "publishable"
    assert res_rat.review_queue.num_rows == 2

    # Direct SQL verification of the emitted publishable judgement against all 3 witness guards!
    rules = {r["name"]: r["query"] for r in guards.witness_guards(0, 0)}
    con = duckdb.connect(":memory:")
    con.register("people", cat.people)
    con.register("entity_identifiers", cat.entity_identifiers)
    con.register("entity_judgements", res_rat.judgements)
    con.register("review_queue", res_rat.review_queue)
    con.register(
        "witness_public_mint_admissions",
        pa.table(
            {
                "anchor_witness_key": pa.array([], pa.string()),
                "audience": pa.array([], pa.string()),
                "ruling": pa.array([], pa.string()),
                "primary_role": pa.array([], pa.string()),
                "method_version": pa.array([], pa.string()),
                "actor": pa.array([], pa.string()),
                "admission_tier": pa.array([], pa.string()),
            }
        ),
    )
    con.register(
        "identity_review_events",
        pa.table(
            {
                "decision": pa.array([], pa.string()),
                "witness_key": pa.array([], pa.string()),
                "external_native_id": pa.array([], pa.string()),
                "audience": pa.array([], pa.string()),
            }
        ),
    )
    con.register("ct_witness_appearances", pa.table({"audience": pa.array([], pa.string())}))
    con.register(
        "witness_appearance_decisions",
        pa.table(
            {
                "audience": pa.array([], pa.string()),
                "witness_key": pa.array([], pa.string()),
                "lda_lobbyist_id": pa.array([], pa.string()),
            }
        ),
    )
    # Exclude the 2 un-promoted witness keys from entity_identifiers to check only the promoted pair's entity.
    con.register(
        "entity_identifiers",
        pa.Table.from_pylist(
            [
                _ident("ct_witness_appearance", "c100000000000001", person_id="person:w_ok", audience="publishable"),
                _ident("opm_plum_appointee", "plum:2024:c100000000000001", person_id="person:t_ok", audience="publishable"),
            ],
            schema=_IDENT_SCHEMA,
        ),
    )
    for gname in (
        "guard:witness-positive-owner-only",
        "guard:witness-positive-is-ratified",
        "guard:witness-publication-ratified-only",
    ):
        sql = rules[gname].replace("${object}", "witness_appearance_decisions")
        assert int(con.execute(sql).fetchone()[0]) == 0, gname
    con.close()

    # ratify_publishable_strata refuses smuggling an unratified stratum, and refuses WITNESS_REVISION_HOLDS / quarantine / negative!
    with pytest.raises(ValueError, match="unratified witness strata"):
        pc.ratify_publishable_strata(
            res_default,
            ratified_strata=frozenset({"person:ct_witness_appearance~opm_plum_appointee@person-corrob-opm_plum-gap_exceeds_max@v1"}),
        )

    # Plant WITNESS_REVISION_HOLDS, quarantine, and negative pairs into a synthetic proposals table.
    ts = datetime(2026, 12, 25, 0, 0, tzinfo=UTC)
    pub_rat = json.dumps({"private_witness_guard": False, "witness_audience": "publishable", "target_audience": "publishable"})
    planted = pa.Table.from_pylist(
        [
            {
                "judgement_id": "jdg-rev-1",
                "entity_kind": "person",
                "left_source_system": "ct_witness_appearance",
                "left_source_identifier": guards.WITNESS_REVISION_HOLDS[0],
                "right_source_system": "opm_plum_appointee",
                "right_source_identifier": "plum:2024:1",
                "judgement": "positive",
                "evidence_grade": "E4",
                "method_version": "person-corrob-opm_plum-overlap_or_gap_le_5y@v1",
                "actor": pc.ACTOR,
                "created_at": ts,
                "retracted_at": None,
                "rationale": pub_rat,
                "audience": pc.DEFAULT_AUDIENCE,
            },
            {
                "judgement_id": "jdg-quar-1",
                "entity_kind": "person",
                "left_source_system": "ct_witness_appearance",
                "left_source_identifier": "c100000000000091",
                "right_source_system": "lda_lobbyist",
                "right_source_identifier": "777001",
                "judgement": "positive",
                "evidence_grade": "E4",
                "method_version": "person-corrob-lda_lobbyist-overlap_or_gap_le_5y@v1",
                "actor": pc.ACTOR,
                "created_at": ts,
                "retracted_at": None,
                "rationale": pub_rat,
                "audience": pc.DEFAULT_AUDIENCE,
            },
            {
                "judgement_id": "jdg-neg-1",
                "entity_kind": "person",
                "left_source_system": "ct_witness_appearance",
                "left_source_identifier": "c100000000000092",
                "right_source_system": "sec_person",
                "right_source_identifier": "0001234567",
                "judgement": "positive",
                "evidence_grade": "E4",
                "method_version": "person-corrob-sec_s16-overlap_or_gap_le_5y@v1",
                "actor": pc.ACTOR,
                "created_at": ts,
                "retracted_at": None,
                "rationale": pub_rat,
                "audience": pc.DEFAULT_AUDIENCE,
            },
        ],
        schema=pc.ENTITY_JUDGEMENTS_SCHEMA,
    )
    prom, held = pc.ratify_publishable_strata(
        planted,
        quarantined_keys=frozenset({("ct_witness_appearance", "c100000000000091")}),
        negative_pairs=frozenset({(("ct_witness_appearance", "c100000000000092"), ("sec_person", "0001234567"))}),
        allow_non_ratified_hold=True,
    )
    assert prom.num_rows == 0
    assert held.num_rows == 3
    with pytest.raises(ValueError, match="WITNESS_REVISION_HOLDS"):
        pc.ratify_publishable_strata(planted, allow_non_ratified_hold=False)


def test_match_witness_org_affiliations_strict_comma_ties_noise_and_holds(tmp_path: Path) -> None:
    """Wave 3 upstream witness org-affiliation matching: strict + non-geo comma segments,
    pure geo/noise/partnership filtering, 1-to-1 homonym tie holds, DISPUTED_HEARING_UEIS &
    WITNESS_REVISION_HOLDS blocking, and fail-closed internal_evidence_only / review_queue default."""
    # Config fail-closed checks
    with pytest.raises(ValueError, match="internal_evidence_only"):
        pc.WitnessOrgMatchConfig(audience="publishable")
    with pytest.raises(ValueError, match="emit_mode"):
        pc.WitnessOrgMatchConfig(emit_mode="publishable")  # type: ignore[arg-type]

    disputed_uei = guards.DISPUTED_HEARING_UEIS[0]
    rev_hold_wk = guards.WITNESS_REVISION_HOLDS[0]
    quar_wk = "d000000000000099"

    orgs = [
        _org("org:aei", "American Enterprise Institute", org_kind="nonprofit"),
        _org("org:treasury", "Treasury Department", org_kind="federal_agency"),
        _org("org:mit", "Massachusetts Institute of Technology (MIT)", org_kind="institution"),
        _org("org:citibank", "CITIBANK, N.A.", org_kind="bank"),
        _org("org:aarp", "AARP", org_kind="nonprofit"),
        _org("org:wcc_org", "Brookings Institution", org_kind="nonprofit"),
        # Ambiguous multi-Ring-1 homonym pair (two distinct active Ring-1 orgs sharing "Cato Institute" / "National Association")
        _org("org:cato_1", "Cato Institute", org_kind="nonprofit"),
        _org("org:cato_2", "Cato Institute Inc.", org_kind="nonprofit"),
        _org("org:nahb_1", "The National Association of Home Builders", org_kind="nonprofit"),
        _org("org:nahb_2", "National Association of Home Builders", org_kind="nonprofit"),
        # Disputed hearing UEI org (must NEVER emit candidate link -> routed to disputed-uei hold!)
        _org("org:disputed", "Disputed Hearing Org LLC", org_kind="sam_registrant"),
        # Decoy orgs that must NEVER be false-matched by geo/noise/partnership single-surname segments!
        _org("org:lobel_llc", "LOBEL, LLC", org_kind="sam_registrant"),
        _org("org:salt_lake", "Salt Lake City, Utah", org_kind="sam_registrant"),
        _org("org:toronto", "toronto", org_kind="sam_registrant"),
        _org("org:senate", "United States Senate", org_kind="legislative_body"),
    ]
    identifiers = [
        _ident("sam", "AEI000000001", org_id="org:aei", entity_kind="organization"),
        _ident("federal_agencies", "treasury-department", org_id="org:treasury", entity_kind="organization"),
        _ident("ipeds_unitid", "166683", org_id="org:mit", entity_kind="organization"),
        _ident("fdic_cert", "7213", org_id="org:citibank", entity_kind="organization"),
        _ident("sam", "AARP00000001", org_id="org:aarp", entity_kind="organization"),
        _ident("sam", "BRK000000001", org_id="org:wcc_org", entity_kind="organization"),
        _ident("sam", "CATO00000001", org_id="org:cato_1", entity_kind="organization"),
        _ident("sam", "CATO00000002", org_id="org:cato_2", entity_kind="organization"),
        _ident("sam", "NAHB00000001", org_id="org:nahb_1", entity_kind="organization"),
        _ident("sam", "NAHB00000002", org_id="org:nahb_2", entity_kind="organization"),
        _ident("sam", disputed_uei, org_id="org:disputed", entity_kind="organization"),
        _ident("sam", "LOBEL0000001", org_id="org:lobel_llc", entity_kind="organization"),
        _ident("sam", "SLC000000001", org_id="org:salt_lake", entity_kind="organization"),
        _ident("sam", "TOR000000001", org_id="org:toronto", entity_kind="organization"),
    ]
    people = []
    # Witness people covering every case!
    witness_cases = [
        ("person:w_exact", "d000000000000001", "Alice Exact", "American Enterprise Institute", None),
        ("person:w_the", "d000000000000002", "Bob LeadingThe", "The American Enterprise Institute", None),
        ("person:w_dept", "d000000000000003", "Carol Dept", "U.S. Department of the Treasury", None),
        ("person:w_obh", "d000000000000004", "Dan Behalf", None, "American Enterprise Institute"),
        ("person:w_comma_geo", "d000000000000005", "Eve CommaGeo", "American Enterprise Institute, Washington, DC", None),
        ("person:w_comma_acr", "d000000000000006", "Frank Acronym", "Board of Directors, AARP", None),
        ("person:w_comma_citi", "d000000000000007", "Grace Citi", "Citibank, N.A., New York, New York", None),
        ("person:w_tie_cato", "d000000000000008", "Henry TieCato", "Cato Institute", None),
        ("person:w_tie_the", "d000000000000009", "Irene TieThe", "the National Association of Home Builders", None),
        ("person:w_tie_multi_seg", "d000000000000010", "Jack MultiSeg", "American Enterprise Institute, AARP", None),
        ("person:w_disputed", "d000000000000011", "Karen Disputed", "Disputed Hearing Org LLC", None),
        ("person:w_geo_slc", "d000000000000012", "Leo SaltLake", "Salt Lake City, Utah", None),
        ("person:w_geo_tor", "d000000000000013", "Mona Toronto", "Jacques Little Barristers and Solicitors, Toronto, Ontario, Canada", None),
        ("person:w_partner", "d000000000000014", "Nate Partner", "Lobel, Novins and Lamont, Washington, DC", None),
        ("person:w_noise", "d000000000000015", "Olga Noise", "Office of the Inspector General", None),
        ("person:w_personal", "d000000000000016", "Paul Personal", "American Enterprise Institute (Appearing in a Personal Capacity)", None),
        ("person:w_blank", "d000000000000017", "Quinn Blank", None, None),
        ("person:w_wcc", "d000000000000018", "Rita CareerClaim", None, None),
        ("person:w_reached", "d000000000000019", "Sam AlreadyReached", "American Enterprise Institute", None),
        ("person:w_rev_hold", rev_hold_wk, "Tina RevHold", "American Enterprise Institute", None),
        ("person:w_quar", quar_wk, "Uma Quarantined", "American Enterprise Institute", None),
    ]
    ct_wit_rows = []
    for pid, wk, name, org_s, obh_s in witness_cases:
        people.append(_person(pid, name))
        identifiers.append(_ident("ct_witness_appearance", wk, person_id=pid))
        ct_wit_rows.append(
            {
                "witness_key": wk,
                "organization": org_s,
                "on_behalf_of": obh_s,
                "source_locator": f"hearing:{wk}",
                "testified": True,
                "superseded_by": None,
            }
        )

    ct_wit_tbl = pa.Table.from_pylist(
        ct_wit_rows,
        schema=pa.schema(
            [
                ("witness_key", pa.string()),
                ("organization", pa.string()),
                ("on_behalf_of", pa.string()),
                ("source_locator", pa.string()),
                ("testified", pa.bool_()),
                ("superseded_by", pa.string()),
            ]
        ),
    )
    wcc_tbl = pa.Table.from_pylist(
        [
            {
                "claim_id": "wcc-1",
                "witness_key": "d000000000000018",
                "organization": "Brookings Institution",
                "spicyentities_org_id": "org:wcc_org",
            }
        ],
        schema=pa.schema(
            [
                ("claim_id", pa.string()),
                ("witness_key", pa.string()),
                ("organization", pa.string()),
                ("spicyentities_org_id", pa.string()),
            ]
        ),
    )

    cat = _catalog(
        people=people,
        identifiers=identifiers,
        organizations=orgs,
        projected_relationships=[
            # Mark person:w_reached as already having a witness-org edge in L4
            _rel("ct_witness_appearance", "d000000000000019", "person:w_reached", "testified_representing", "sam", "AEI000000001", "org:aei"),
        ],
        review_queue=[
            _queue_row(
                "identity-review-quarantine",
                ("ct_witness_appearance", quar_wk),
                ("lda_lobbyist", "888888"),
                disposition="held",
                ruling="owner-witness-quarantine-held",
            )
        ],
    )

    # 1. Strict mode (include_comma_segments=False)
    res_strict = pc.match_witness_org_affiliations(
        cat,
        ct_witnesses=ct_wit_tbl,
        witness_career_claims=wcc_tbl,
        config=pc.WitnessOrgMatchConfig(include_comma_segments=False),
    )
    assert res_strict.config.audience == "internal_evidence_only"
    assert res_strict.config.emit_mode == "review_queue"
    assert res_strict.emitted_links.num_rows == 0
    assert set(res_strict.candidate_links["audience"].to_pylist()) == {"internal_evidence_only"}
    strict_by_pid = {c.witness_person_id: c for c in res_strict.candidates}
    assert set(strict_by_pid.keys()) == {
        "person:w_exact",
        "person:w_the",
        "person:w_dept",
        "person:w_obh",
        "person:w_wcc",
    }
    assert strict_by_pid["person:w_exact"].match_tier == "exact_or_norm_org"
    assert strict_by_pid["person:w_exact"].relationship_type == "listed_affiliation_at_hearing"
    assert strict_by_pid["person:w_the"].match_tier == "strip_leading_the_or_us_dept"
    assert strict_by_pid["person:w_dept"].matched_org_id == "org:treasury"
    assert strict_by_pid["person:w_obh"].relationship_type == "testified_representing"
    assert strict_by_pid["person:w_wcc"].match_tier == "wcc_prelinked_dark_value"

    # 2. Comma-segment mode (include_comma_segments=True, default!)
    res_comma = pc.match_witness_org_affiliations(
        cat,
        ct_witnesses=ct_wit_tbl,
        witness_career_claims=wcc_tbl,
        config=pc.WitnessOrgMatchConfig(include_comma_segments=True),
    )
    assert res_comma.emitted_links.num_rows == 0
    assert sum(res_comma.summary["review_queue_by_category"].values()) == res_comma.summary["review_queue_total"]
    comma_by_pid = {c.witness_person_id: c for c in res_comma.candidates}
    assert set(comma_by_pid.keys()) == {
        "person:w_exact",
        "person:w_the",
        "person:w_dept",
        "person:w_obh",
        "person:w_wcc",
        "person:w_comma_geo",
        "person:w_comma_acr",
        "person:w_comma_citi",
    }
    assert comma_by_pid["person:w_comma_geo"].matched_org_id == "org:aei"
    assert comma_by_pid["person:w_comma_geo"].match_tier == "comma_segment_unique_org"
    assert comma_by_pid["person:w_comma_acr"].matched_org_id == "org:aarp"
    assert comma_by_pid["person:w_comma_citi"].matched_org_id == "org:citibank"

    # Verify geo / noise / partnership / personal-capacity / blank / holds / reached NEVER emitted!
    for forbidden_pid in (
        "person:w_tie_cato",
        "person:w_tie_the",
        "person:w_tie_multi_seg",
        "person:w_disputed",
        "person:w_geo_slc",
        "person:w_geo_tor",
        "person:w_partner",
        "person:w_noise",
        "person:w_personal",
        "person:w_blank",
        "person:w_reached",
        "person:w_rev_hold",
        "person:w_quar",
    ):
        assert forbidden_pid not in comma_by_pid, f"Unexpected match emitted for {forbidden_pid}"

    # Verify all 3 ambiguous tie cases routed to review_queue with ambiguous_org_tie!
    rq_rows = res_comma.review_queue.to_pylist()
    ambig_wks = {
        r["left_source_identifier"]
        for r in rq_rows
        if r["category"] == pc.CATEGORY_WITNESS_ORG_AMBIGUOUS and "ambiguous_org_tie" in r["reason"]
    }
    assert ambig_wks == {"d000000000000008", "d000000000000009", "d000000000000010"}

    # Verify DISPUTED_HEARING_UEIS match routed to disputed-uei hold in review_queue!
    disputed_wks = {
        r["left_source_identifier"]
        for r in rq_rows
        if r["category"] == pc.CATEGORY_WITNESS_ORG_DISPUTED_UEI
    }
    assert disputed_wks == {"d000000000000011"}

    # Verify WITNESS_REVISION_HOLDS and quarantine keys were hard-excluded!
    assert res_comma.summary["diagnostics"]["excluded_witness_revision_or_rep_hold_keys"] == 1
    assert res_comma.summary["diagnostics"]["excluded_quarantined_witness_keys"] == 1

    # 3. internal_candidates mode emits internal_evidence_only links and write_outputs refuses REPO_ROOT.
    res_ic = pc.match_witness_org_affiliations(
        cat,
        ct_witnesses=ct_wit_tbl,
        witness_career_claims=wcc_tbl,
        config=pc.WitnessOrgMatchConfig(emit_mode="internal_candidates"),
    )
    assert res_ic.emitted_links.num_rows == 8
    assert set(res_ic.emitted_links["audience"].to_pylist()) == {"internal_evidence_only"}
    with pytest.raises(ValueError, match="repository root"):
        res_ic.write_outputs(REPO_ROOT / "forbidden_org_out")
    written = res_ic.write_outputs(tmp_path / "org_match_out")
    assert Path(written["candidate_links"]).is_file()
    assert Path(written["emitted_links"]).is_file()
    assert Path(written["review_queue"]).is_file()
    assert Path(written["summary"]).is_file()


def test_round2_blocker4_and_nit8_fail_closed_private_guard_bools_audiences_and_frame_caps() -> None:
    """BLOCKER 4 & NIT 8: fail-closed private_witness_guard (None/0/''/missing/'false'), strict bool
    config & helper validation, unexpected non-publishable audience strings, and RATIFIED_WAVE2C_FRAME_CAPS."""
    ts = datetime(2026, 12, 25, 0, 0, tzinfo=UTC)

    # 1. Strict bool checks on ratify_publishable_strata and WitnessOrgMatchConfig
    empty_tbl = pc._empty_judgements_table()
    with pytest.raises(ValueError, match="allow_non_ratified_hold must be bool"):
        pc.ratify_publishable_strata(empty_tbl, allow_non_ratified_hold="false")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="enforce_frame_caps must be bool"):
        pc.ratify_publishable_strata(empty_tbl, enforce_frame_caps="false")  # type: ignore[arg-type]
    for flag in (
        "include_comma_segments",
        "include_wcc_prelinked",
        "unreached_only",
        "exclude_people_touching_holds",
    ):
        with pytest.raises(ValueError, match=f"{flag} must be bool"):
            pc.WitnessOrgMatchConfig(**{flag: "false"})  # type: ignore[arg-type]

    # 2. private_witness_guard in {None, 0, "", "false"} or missing key MUST fail closed!
    bad_guard_rationales = [
        json.dumps({"private_witness_guard": None, "witness_audience": "publishable", "target_audience": "publishable"}),
        json.dumps({"private_witness_guard": 0, "witness_audience": "publishable", "target_audience": "publishable"}),
        json.dumps({"private_witness_guard": "", "witness_audience": "publishable", "target_audience": "publishable"}),
        json.dumps({"private_witness_guard": "false", "witness_audience": "publishable", "target_audience": "publishable"}),
        json.dumps({"witness_audience": "publishable", "target_audience": "publishable"}),
    ]
    rows = [
        {
            "judgement_id": f"jdg-bad-guard-{idx}",
            "entity_kind": "person",
            "left_source_system": "ct_witness_appearance",
            "left_source_identifier": f"e00000000000000{idx}",
            "right_source_system": "opm_plum_appointee",
            "right_source_identifier": f"plum:2024:bad-guard-{idx}",
            "judgement": "positive",
            "evidence_grade": "E4",
            "method_version": "person-corrob-opm_plum-overlap_or_gap_le_5y@v1",
            "actor": pc.ACTOR,
            "created_at": ts,
            "retracted_at": None,
            "rationale": rat_s,
            "audience": pc.DEFAULT_AUDIENCE,
        }
        for idx, rat_s in enumerate(bad_guard_rationales)
    ]
    tbl_bad_guard = pa.Table.from_pylist(rows, schema=pc.ENTITY_JUDGEMENTS_SCHEMA)
    prom, held = pc.ratify_publishable_strata(tbl_bad_guard, allow_non_ratified_hold=True)
    assert prom.num_rows == 0
    assert held.num_rows == len(bad_guard_rationales)
    for row in rows:
        one_tbl = pa.Table.from_pylist([row], schema=pc.ENTITY_JUDGEMENTS_SCHEMA)
        with pytest.raises(ValueError, match="private_witness_guard must be explicit False"):
            pc.ratify_publishable_strata(one_tbl, allow_non_ratified_hold=False)

    # 3. Unexpected non-publishable audience strings ("restricted", "") on witness or identifier fail closed!
    org_id = "org:0000000000000110"
    cat = _catalog(
        people=[
            _person("person:w_rest", "Victor Hugo", audience="restricted"),
            _person("person:t_rest", "VICTOR HUGO", primary_role="executive_official", audience="publishable"),
            _person("person:w_empty_id", "Jules Verne", audience="publishable"),
            _person("person:t_empty_id", "JULES VERNE", primary_role="executive_official", audience="publishable"),
        ],
        identifiers=[
            _ident("federal_agencies", "dot", org_id=org_id, entity_kind="organization"),
            _ident("ct_witness_appearance", "e100000000000001", person_id="person:w_rest", audience="publishable"),
            _ident("opm_plum_appointee", "plum:2024:e100000000000001", person_id="person:t_rest", audience="publishable"),
            _ident("ct_witness_appearance", "e100000000000002", person_id="person:w_empty_id", audience=""),
            _ident("opm_plum_appointee", "plum:2024:e100000000000002", person_id="person:t_empty_id", audience="publishable"),
        ],
        organizations=[_org(org_id, "Transportation Department")],
        projected_relationships=[
            _rel("ct_witness_appearance", "e100000000000001", "person:w_rest", "testified_representing", "federal_agencies", "dot", org_id),
            _rel("opm_plum_appointee", "plum:2024:e100000000000001", "person:t_rest", "appointed_to", "federal_agencies", "dot", org_id),
            _rel("ct_witness_appearance", "e100000000000002", "person:w_empty_id", "testified_representing", "federal_agencies", "dot", org_id),
            _rel("opm_plum_appointee", "plum:2024:e100000000000002", "person:t_empty_id", "appointed_to", "federal_agencies", "dot", org_id),
        ],
    )
    res_aud = pc.run_person_corroboration(cat, pc.CorroborationConfig(emit_mode="publishable_ratified"))
    assert res_aud.proposed_judgements.num_rows == 2
    assert res_aud.judgements.num_rows == 0
    for p in res_aud.proposals:
        rat = json.loads(p.rationale_json)
        assert rat["private_witness_guard"] is True
        assert rat["witness_audience"] == "internal_evidence_only"

    # 4. NIT 8: RATIFIED_WAVE2C_FRAME_CAPS enforced in ratify_publishable_strata (cap=1 for senate_nom @ gap_6_to_20y)
    ok_rat = json.dumps({"private_witness_guard": False, "witness_audience": "publishable", "target_audience": "publishable"})
    over_cap_tbl = pa.Table.from_pylist(
        [
            {
                "judgement_id": f"jdg-overcap-{i}",
                "entity_kind": "person",
                "left_source_system": "ct_witness_appearance",
                "left_source_identifier": f"e20000000000000{i}",
                "right_source_system": "senate_nomination",
                "right_source_identifier": f"nom:cap-{i}",
                "judgement": "positive",
                "evidence_grade": "E4",
                "method_version": "person-corrob-senate_nom-gap_6_to_20y@v1",
                "actor": pc.ACTOR,
                "created_at": ts,
                "retracted_at": None,
                "rationale": ok_rat,
                "audience": pc.DEFAULT_AUDIENCE,
            }
            for i in range(2)
        ],
        schema=pc.ENTITY_JUDGEMENTS_SCHEMA,
    )
    with pytest.raises(ValueError, match="exceeded audited census frame caps"):
        pc.ratify_publishable_strata(over_cap_tbl)


def test_round2_blockers1_2_3_warning6_and_nit8_witness_org_match_regressions() -> None:
    """Regression suite for Round-2 blind review findings on match_witness_org_affiliations:
    - BLOCKER 1: status='merged' orgs excluded from _ring1_orgs; merged orgs with DISPUTED_HEARING_UEIS
      redirect to survivor and hit CATEGORY_WITNESS_ORG_DISPUTED_UEI; merged org sharing canonical name
      with its active survivor resolves cleanly to single survivor (NOT false tie or superseded org_id).
    - BLOCKER 2: bare 2-part international & 3-part geo strings ("Toronto, Ontario, Canada",
      "Vancouver, British Columbia, Canada", "Salt Lake City, Utah, USA", "Vancouver, Canada",
      "London, England, United Kingdom") rejected cleanly while "AARP, Washington, DC" and
      "Citibank, N.A., New York, New York" still match.
    - BLOCKER 3: 4+ partner, Oxford-comma, LLP-trailing, & AMBIGUOUS_LABELS law-firm surnames
      ("Skadden, Arps, Slate, Meagher & Flom", "Williams, Novins, and Lamont", "Emerson, Smith, & Jones",
      "Skadden, Arps, Slate, Meagher LLP") NEVER false-match single-surname decoy orgs.
    - WARNING 6: witness person holding a non-witness quarantined key (e.g. lda_lobbyist) is excluded.
    - NIT 8: NULL/internal org identifiers are NOT selected as object anchors; "U.S. House" / "US House"
      are excluded as mega-chambers."""
    disputed_uei = guards.DISPUTED_HEARING_UEIS[0]

    orgs = [
        # BLOCKER 1a: active survivor + status='merged' org holding DISPUTED_HEARING_UEIS
        _org("org:surv_disp", "Apex Disputed Survivor Corp", org_kind="sam_registrant", status="active"),
        _org("org:merged_disp", "Legacy Disputed Org Corp", org_kind="sam_registrant", status="merged"),
        # BLOCKER 1b: active survivor + status='merged' org with SAME canonical name (and another with former name)
        _org("org:surv_same", "Heritage Policy Institute", org_kind="nonprofit", status="active"),
        _org("org:merged_same", "Heritage Policy Institute", org_kind="nonprofit", status="merged"),
        _org("org:merged_former", "Old Heritage Policy Foundation", org_kind="nonprofit", status="merged"),
        # BLOCKER 1c: status='merged' org with NO redirect -> must NEVER be admitted to _ring1_orgs!
        _org("org:orphan_merged", "Orphan Merged Entity Corp", org_kind="sam_registrant", status="merged"),
        # BLOCKER 2 decoys + valid positives
        _org("org:decoy_tor", "Toronto", org_kind="sam_registrant"),
        _org("org:decoy_van", "Vancouver", org_kind="sam_registrant"),
        _org("org:decoy_slc", "Salt Lake City", org_kind="sam_registrant"),
        _org("org:decoy_lon", "London", org_kind="sam_registrant"),
        _org("org:aarp", "AARP", org_kind="nonprofit"),
        _org("org:citibank", "CITIBANK, N.A.", org_kind="bank"),
        # BLOCKER 3 single-surname law-firm decoys
        _org("org:decoy_skadden", "Skadden", org_kind="sam_registrant"),
        _org("org:decoy_williams", "Williams", org_kind="sam_registrant"),
        _org("org:decoy_emerson", "Emerson", org_kind="sam_registrant"),
        # NIT 8: org with ONLY NULL/internal identifier -> object_system/object_identifier must be None;
        # plus "U.S. House" / "US House" mega-chambers -> must be excluded from _ring1_orgs!
        _org("org:no_pub_id", "Quiet Research Institute", org_kind="nonprofit"),
        _org("org:us_house_1", "U.S. House", org_kind="nonprofit"),
        _org("org:us_house_2", "US House", org_kind="nonprofit"),
    ]
    redirects = pa.Table.from_pylist(
        [
            {"superseded_id": "org:merged_disp", "entity_kind": "organization", "current_id": "org:surv_disp"},
            {"superseded_id": "org:merged_same", "entity_kind": "organization", "current_id": "org:surv_same"},
            {"superseded_id": "org:merged_former", "entity_kind": "organization", "current_id": "org:surv_same"},
        ],
        schema=pa.schema(
            [
                ("superseded_id", pa.string()),
                ("entity_kind", pa.string()),
                ("current_id", pa.string()),
            ]
        ),
    )
    identifiers = [
        _ident("sam", "SURVDISP0001", org_id="org:surv_disp", entity_kind="organization"),
        _ident("sam", disputed_uei, org_id="org:merged_disp", entity_kind="organization"),
        _ident("sam", "HERITAGE0001", org_id="org:surv_same", entity_kind="organization"),
        _ident("sam", "ORPHANM00001", org_id="org:orphan_merged", entity_kind="organization"),
        _ident("sam", "TORDECOY0001", org_id="org:decoy_tor", entity_kind="organization"),
        _ident("sam", "VANDECOY0001", org_id="org:decoy_van", entity_kind="organization"),
        _ident("sam", "SLCDECOY0001", org_id="org:decoy_slc", entity_kind="organization"),
        _ident("sam", "LONDECOY0001", org_id="org:decoy_lon", entity_kind="organization"),
        _ident("sam", "AARP00000001", org_id="org:aarp", entity_kind="organization"),
        _ident("fdic_cert", "7213", org_id="org:citibank", entity_kind="organization"),
        _ident("sam", "SKAD00000001", org_id="org:decoy_skadden", entity_kind="organization"),
        _ident("sam", "WILL00000001", org_id="org:decoy_williams", entity_kind="organization"),
        _ident("sam", "EMER00000001", org_id="org:decoy_emerson", entity_kind="organization"),
        # NIT 8: NULL and internal_evidence_only org identifiers must NOT be chosen as publishable anchors
        _ident("sam", "QUIETNULL001", org_id="org:no_pub_id", entity_kind="organization", audience=None),
        _ident("sam", "QUIETINT0001", org_id="org:no_pub_id", entity_kind="organization", audience="internal_evidence_only"),
        _ident("sam", "USHOUSE00001", org_id="org:us_house_1", entity_kind="organization"),
        _ident("sam", "USHOUSE00002", org_id="org:us_house_2", entity_kind="organization"),
        # WARNING 6: witness person:w_lda_quar ALSO holds a quarantined lda_lobbyist identifier!
        _ident("lda_lobbyist", "555777999", person_id="person:w_lda_quar"),
    ]

    witness_cases = [
        # BLOCKER 1
        ("person:w_disp_merged_name", "f000000000000001", "Legacy Disputed Org Corp"),
        ("person:w_disp_surv_name", "f000000000000002", "Apex Disputed Survivor Corp"),
        ("person:w_same_name", "f000000000000003", "Heritage Policy Institute"),
        ("person:w_former_name", "f000000000000004", "Old Heritage Policy Foundation"),
        ("person:w_orphan_merged", "f000000000000005", "Orphan Merged Entity Corp"),
        # BLOCKER 2
        ("person:w_geo_tor", "f000000000000006", "Toronto, Ontario, Canada"),
        ("person:w_geo_van_bc", "f000000000000007", "Vancouver, British Columbia, Canada"),
        ("person:w_geo_slc_usa", "f000000000000008", "Salt Lake City, Utah, USA"),
        ("person:w_geo_van_ca", "f000000000000009", "Vancouver, Canada"),
        ("person:w_geo_lon_uk", "f000000000000010", "London, England, United Kingdom"),
        ("person:w_aarp_dc", "f000000000000011", "AARP, Washington, DC"),
        ("person:w_citi_ny", "f000000000000012", "Citibank, N.A., New York, New York"),
        # BLOCKER 3
        ("person:w_skadden", "f000000000000013", "Skadden, Arps, Slate, Meagher & Flom"),
        ("person:w_williams", "f000000000000014", "Williams, Novins, and Lamont"),
        ("person:w_emerson", "f000000000000015", "Emerson, Smith, & Jones"),
        ("person:w_skadden_llp", "f000000000000016", "Skadden, Arps, Slate, Meagher LLP"),
        # WARNING 6 (non-witness lda_lobbyist quarantine key on same person)
        ("person:w_lda_quar", "f000000000000017", "Heritage Policy Institute"),
        # NIT 8
        ("person:w_no_pub_anchor", "f000000000000018", "Quiet Research Institute"),
        ("person:w_us_house_1", "f000000000000019", "U.S. House"),
        ("person:w_us_house_2", "f000000000000020", "US House"),
    ]
    people = []
    ct_wit_rows = []
    for pid, wk, org_s in witness_cases:
        people.append(_person(pid, f"Witness {wk[-2:]}"))
        identifiers.append(_ident("ct_witness_appearance", wk, person_id=pid))
        ct_wit_rows.append(
            {
                "witness_key": wk,
                "organization": org_s,
                "on_behalf_of": None,
                "source_locator": f"hearing:{wk}",
                "testified": True,
                "superseded_by": None,
            }
        )

    ct_wit_tbl = pa.Table.from_pylist(
        ct_wit_rows,
        schema=pa.schema(
            [
                ("witness_key", pa.string()),
                ("organization", pa.string()),
                ("on_behalf_of", pa.string()),
                ("source_locator", pa.string()),
                ("testified", pa.bool_()),
                ("superseded_by", pa.string()),
            ]
        ),
    )

    cat_base = _catalog(
        people=people,
        identifiers=identifiers,
        organizations=orgs,
        projected_relationships=[],
        review_queue=[
            _queue_row(
                "identity-review-quarantine",
                ("lda_lobbyist", "555777999"),
                ("opm_plum_appointee", "plum:2024:quar-other"),
                disposition="held",
                ruling="owner-witness-quarantine-held",
            )
        ],
    )
    cat = pc.CatalogTables(
        people=cat_base.people,
        entity_identifiers=cat_base.entity_identifiers,
        entity_labels=cat_base.entity_labels,
        entity_judgements=cat_base.entity_judgements,
        projected_relationships=cat_base.projected_relationships,
        organizations=cat_base.organizations,
        review_queue=cat_base.review_queue,
        entity_redirects=redirects,
    )

    res = pc.match_witness_org_affiliations(cat, ct_witnesses=ct_wit_tbl)
    by_pid = {c.witness_person_id: c for c in res.candidates}

    # ONLY the 5 clean valid cases emit candidates!
    assert set(by_pid.keys()) == {
        "person:w_same_name",
        "person:w_former_name",
        "person:w_aarp_dc",
        "person:w_citi_ny",
        "person:w_no_pub_anchor",
    }
    # BLOCKER 1: merged org with same name AND merged org with former name BOTH resolve cleanly to active survivor!
    assert by_pid["person:w_same_name"].matched_org_id == "org:surv_same"
    assert by_pid["person:w_former_name"].matched_org_id == "org:surv_same"
    assert by_pid["person:w_aarp_dc"].matched_org_id == "org:aarp"
    assert by_pid["person:w_citi_ny"].matched_org_id == "org:citibank"
    # NIT 8: NULL/internal org identifiers are NOT emitted as publishable anchors
    assert by_pid["person:w_no_pub_anchor"].matched_org_id == "org:no_pub_id"
    assert by_pid["person:w_no_pub_anchor"].object_system is None
    assert by_pid["person:w_no_pub_anchor"].object_identifier is None

    # BLOCKER 1: BOTH disputed-UEI cases (via merged org name AND via survivor name) hit CATEGORY_WITNESS_ORG_DISPUTED_UEI!
    rq_rows = res.review_queue.to_pylist()
    disputed_wks = {
        r["left_source_identifier"]
        for r in rq_rows
        if r["category"] == pc.CATEGORY_WITNESS_ORG_DISPUTED_UEI
    }
    assert disputed_wks == {"f000000000000001", "f000000000000002"}
    # Zero false ambiguous_org_tie rows!
    assert not any(r["category"] == pc.CATEGORY_WITNESS_ORG_AMBIGUOUS for r in rq_rows)
    # WARNING 6: witness person touching quarantined lda_lobbyist key was hard-excluded!
    assert res.summary["diagnostics"]["excluded_witness_person_touching_hold_keys"] == 1
