"""Unit and DuckDB SQL guard tests for linked/entity-matches judgement references (ss-4sa2)."""

from __future__ import annotations

from datetime import UTC, datetime
from hashlib import sha256
from typing import Any

import duckdb
import pyarrow as pa
import pytest
from refspec.registry.uei_cage_identifiers import SAM_ENTITY_3M_PUBLIC_PIN, parse_sam_entity_public_response

from spicyentities._seed_data import (
    _build_entity_matches,
    _judgement,
    _layer_definitions,
    _seed_source_payloads,
)
from spicyentities.agencies import load_agency_view, seed_agencies
from spicyentities.fixtures import (
    FIXTURE_AGENCY_IDS,
    FIXTURE_SOURCE_SYSTEM,
    build_fixture_ledger,
    fixture_seed_rows,
    fixture_source_bytes,
)
from spicyentities.guards import (
    DIRECT_ANCHOR_EVIDENCE_GRADE,
    DIRECT_ANCHOR_METHOD_VERSION,
    EVIDENCE_GRADES,
    EVIDENCE_GRADE_CONFIDENCE,
    EVIDENCE_GRADE_RECOVERABILITY,
    EVIDENCE_GRADE_STANDING,
    confidence_for_grade,
    entity_resolution_guards,
    evidence_axes_for_grade,
)
from spicyentities.paths import FIXTURES_DIR

MATCH_ARROW_SCHEMA = pa.schema([
    ("match_id", pa.string()),
    ("entity_id", pa.string()),
    ("entity_kind", pa.string()),
    ("source_system", pa.string()),
    ("source_key", pa.string()),
    ("match_method", pa.string()),
    ("confidence", pa.float64()),
    ("override_id", pa.string()),
    ("judgement_id", pa.string()),
    ("evidence_grade", pa.string()),
    ("method_version", pa.string()),
])

JUDGEMENT_ARROW_SCHEMA = pa.schema([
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
])


def _guard_sql() -> str:
    rule, = (r for r in entity_resolution_guards() if r["name"] == "guard:match-judgement-references-valid")
    return rule["query"]


def _violations(match_rows: list[dict[str, Any]], judgement_rows: list[dict[str, Any]]) -> int:
    con = duckdb.connect()
    con.register("entity_matches", pa.Table.from_pylist(match_rows, schema=MATCH_ARROW_SCHEMA))
    con.register("entity_judgements", pa.Table.from_pylist(judgement_rows, schema=JUDGEMENT_ARROW_SCHEMA))
    return int(con.execute(_guard_sql()).fetchone()[0])


def _direct_match(**overrides: Any) -> dict[str, Any]:
    row = {
        "match_id": "m-bio-X999991",
        "entity_id": "person:0000000000000001",
        "entity_kind": "person",
        "source_system": "bioguide",
        "source_key": "X999991",
        "match_method": "exact_authority_key",
        "confidence": confidence_for_grade(DIRECT_ANCHOR_EVIDENCE_GRADE),
        "override_id": None,
        "judgement_id": None,
        "evidence_grade": DIRECT_ANCHOR_EVIDENCE_GRADE,
        "method_version": DIRECT_ANCHOR_METHOD_VERSION,
    }
    row.update(overrides)
    return row


def _sample_judgement(**overrides: Any) -> dict[str, Any]:
    row = _judgement(
        "person",
        ("bioguide", "X999991"),
        ("fec_candidate", "H8CA99991"),
        "positive",
        "E4",
        created_at=datetime(2026, 11, 15, tzinfo=UTC),
        actor="seed:constructed",
        method="seed-fixture@4",
        rationale="Bioguide and FEC records name the same member.",
        audience="internal_evidence_only",
    )
    row.update(overrides)
    return row


def _judgement_backed_match(judgement: dict[str, Any], **overrides: Any) -> dict[str, Any]:
    grade = judgement["evidence_grade"]
    row = {
        "match_id": "m-fec-H8CA99991",
        "entity_id": "person:0000000000000001",
        "entity_kind": judgement["entity_kind"],
        "source_system": "fec_candidate",
        "source_key": "H8CA99991",
        "match_method": "judgement_reference",
        "confidence": confidence_for_grade(grade),
        "override_id": None,
        "judgement_id": judgement["judgement_id"],
        "evidence_grade": grade,
        "method_version": judgement["method_version"],
    }
    row.update(overrides)
    return row


# --- Schema, constants, and DDK contract tests ----------------------------------------


def test_confidence_mapping_is_deterministic_over_ref035_grades() -> None:
    expected = {"E1": 1.0, "E2": 0.95, "E3": 0.85, "E4": 0.75, "E5": 0.60}
    assert dict(EVIDENCE_GRADE_CONFIDENCE) == expected
    assert tuple(EVIDENCE_GRADE_CONFIDENCE) == EVIDENCE_GRADES
    for grade, conf in expected.items():
        assert confidence_for_grade(grade) == conf
    with pytest.raises(ValueError, match="Unknown REF-035 evidence_grade"):
        confidence_for_grade("0.99")


def test_ref035_two_axis_evidence_mapping_covers_every_grade() -> None:
    """BLOCKER-1 Phase 1: explicit REF-035 two-axis mapping (standing x recoverability)."""
    assert tuple(EVIDENCE_GRADE_STANDING) == EVIDENCE_GRADES
    assert tuple(EVIDENCE_GRADE_RECOVERABILITY) == EVIDENCE_GRADES
    assert evidence_axes_for_grade("E1") == ("both_endpoints", "publisher_authoritative")
    assert evidence_axes_for_grade("E2") == ("one_endpoint", "publisher_unilateral")
    assert evidence_axes_for_grade("E3") == ("none", "third_party_pinned")
    assert evidence_axes_for_grade("E4") == ("operator_adjudication", "operator_record_only")
    assert evidence_axes_for_grade("E5") == ("derived_closure", "derived_graph_only")
    with pytest.raises(ValueError, match="Unknown REF-035 evidence_grade"):
        evidence_axes_for_grade("0.99")


def test_entity_matches_schema_preserves_consumer_columns_and_adds_judgement_fk() -> None:
    linked = _layer_definitions()["linked"]
    table, = (t for t in linked["tables"] if t["alias"] == "entity-matches")
    props = {p["name"]: p for p in table["odcs"]["properties"]}
    # Existing consumer-facing columns remain intact
    for col in ("match_id", "entity_id", "entity_kind", "source_system", "source_key", "match_method", "confidence", "override_id"):
        assert col in props
    # New REF-035 judgement reference columns
    assert props["judgement_id"]["logicalType"] == "string"
    assert props["judgement_id"].get("required", False) is False
    assert props["evidence_grade"]["logicalType"] == "string"
    assert props["evidence_grade"]["required"] is True
    assert props["method_version"]["logicalType"] == "string"
    assert props["method_version"]["required"] is True

    # Nullable FK relationship to linked/entity-judgements
    rel, = (r for r in linked["relationships"] if r["id"] == "urn:spicyentities:relationship:entity-matches-judgements")
    assert rel["source"] == {"dataset": "entity-matches", "paths": [[{"field": "judgement_id"}]]}
    assert rel["target"] == {"dataset": "entity-judgements", "paths": [[{"field": "judgement_id"}]]}
    assert rel["nulls"] == "skip"
    assert rel["resolution"] == "required"
    assert rel["cardinality"] == "many_to_one"

    # Both guards present on answers/entity-resolution
    guard_names = {r["name"] for r in entity_resolution_guards()}
    assert "guard:match-agrees-with-index" in guard_names
    assert "guard:match-judgement-references-valid" in guard_names


def test_fixture_entity_matches_populate_judgement_references_and_pass_guard(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SPICYENTITIES_BUNDLES_ROOT", "/nonexistent")
    monkeypatch.setenv("SPICYENTITIES_LEDGER_STORE", "/nonexistent")

    view = load_agency_view()
    agencies = seed_agencies(view, FIXTURE_AGENCY_IDS)
    sam_raw = (FIXTURES_DIR / "sam-entity-3m-public.json").read_bytes()
    sam = parse_sam_entity_public_response(sam_raw, pin=SAM_ENTITY_3M_PUBLIC_PIN)
    uei, = sam.ueis
    cage, = sam.cages

    sha_by_system = {
        "federal_agencies": view.organizations_sha256,
        "sam": sha256(sam_raw).hexdigest(),
        FIXTURE_SOURCE_SYSTEM: sha256(fixture_source_bytes()).hexdigest(),
        **{system: sha256(system.encode()).hexdigest() for system in _seed_source_payloads()},
    }
    sam_row = {
        "uei": uei.identifier.value,
        "legal_business_name": uei.legal_business_name,
        "cage_code": cage.identifier.value,
        "ein": None,
        "registration_status": uei.registration_status,
        "source_sha256": sha_by_system["sam"],
    }
    rows = fixture_seed_rows(sha_by_system, agencies, sam_row, build_fixture_ledger())
    matches = rows["linked/entity-matches"]
    judgements = rows["linked/entity-judgements"]
    judgements_by_id = {j["judgement_id"]: j for j in judgements}

    assert len(matches) == 11
    direct = [m for m in matches if m["judgement_id"] is None]
    backed = [m for m in matches if m["judgement_id"] is not None]
    assert len(direct) == 9
    assert len(backed) == 2

    for m in direct:
        assert m["evidence_grade"] == DIRECT_ANCHOR_EVIDENCE_GRADE
        assert m["method_version"] == DIRECT_ANCHOR_METHOD_VERSION
        assert m["confidence"] == 1.0
        assert m["match_method"] == "exact_authority_key"

    assert {m["source_key"] for m in backed} == {"H8CA99991", "S8NY99992"}
    for m in backed:
        j = judgements_by_id[m["judgement_id"]]
        assert j["retracted_at"] is None
        assert j["judgement"] == "positive"
        assert m["evidence_grade"] == j["evidence_grade"] == "E4"
        assert m["method_version"] == j["method_version"] == "seed-fixture@4"
        assert m["confidence"] == 0.75
        assert m["match_method"] == "judgement_reference"

    # Full fixture tables pass guard:match-judgement-references-valid with zero violations
    assert _violations(matches, judgements) == 0


def test_build_entity_matches_refuses_non_primary_match_without_positive_judgement() -> None:
    identifiers = [
        {
            "entity_kind": "person",
            "source_system": "bioguide",
            "source_identifier": "X999991",
            "person_id": "person:0000000000000001",
            "org_id": None,
            "is_primary": True,
        },
        {
            "entity_kind": "person",
            "source_system": "fec_candidate",
            "source_identifier": "H8CA99991",
            "person_id": "person:0000000000000001",
            "org_id": None,
            "is_primary": False,
        },
    ]
    with pytest.raises(ValueError, match="has no current positive judgement"):
        _build_entity_matches(
            {("fec_candidate", "H8CA99991"): ("person", "person:0000000000000001")},
            {"fec_candidate": "fec"},
            identifiers,
            [],
        )


# --- DuckDB SQL guard tests: valid cases PASS -----------------------------------------


def test_guard_passes_for_direct_anchor_and_judgement_backed_matches() -> None:
    j = _sample_judgement()
    # Both left-side (bioguide) and right-side (fec_candidate) references pass
    m_direct = _direct_match()
    m_right = _judgement_backed_match(j)
    m_left = _judgement_backed_match(
        j,
        match_id="m-bio-X999991-via-j",
        source_system="bioguide",
        source_key="X999991",
    )
    assert _violations([m_direct, m_right, m_left], [j]) == 0


@pytest.mark.parametrize("grade", EVIDENCE_GRADES)
def test_guard_passes_for_every_ref035_grade_with_deterministic_confidence(grade: str) -> None:
    j = _sample_judgement(evidence_grade=grade)
    m = _judgement_backed_match(j)
    assert _violations([m], [j]) == 0


def test_guard_maps_irs_eo_registry_name_to_ein_identifier_system() -> None:
    j = _judgement(
        "organization",
        ("ein", "999999902"),
        ("lda_registrant", "999999901"),
        "positive",
        "E3",
        created_at=datetime(2026, 11, 15, tzinfo=UTC),
        method="seed-fixture@4",
    )
    m = {
        "match_id": "m-irs-999999902",
        "entity_id": "org:0000000000000001",
        "entity_kind": "organization",
        "source_system": "irs_eo",
        "source_key": "999999902",
        "match_method": "judgement_reference",
        "confidence": confidence_for_grade("E3"),
        "override_id": None,
        "judgement_id": j["judgement_id"],
        "evidence_grade": "E3",
        "method_version": "seed-fixture@4",
    }
    assert _violations([m], [j]) == 0


# --- DuckDB SQL guard tests: invalid cases REFUSED ------------------------------------


@pytest.mark.parametrize("bad_grade", [None, "", "E0", "E6", "0.95", "high"])
def test_guard_refuses_invalid_or_missing_evidence_grade(bad_grade: str | None) -> None:
    assert _violations([_direct_match(evidence_grade=bad_grade)], []) == 1


@pytest.mark.parametrize("bad_method", [None, "", "   ", "bare-method", "@v1", "method@", "a@b@c", "anchor:direct @v1", " anchor:direct@v1"])
def test_guard_refuses_blank_or_malformed_method_version(bad_method: str | None) -> None:
    assert _violations([_direct_match(method_version=bad_method)], []) == 1


@pytest.mark.parametrize(("grade", "bad_conf"), [("E1", 0.99), ("E4", 1.0), ("E5", 0.50)])
def test_guard_refuses_confidence_disagreeing_with_evidence_grade(grade: str, bad_conf: float) -> None:
    j = _sample_judgement(evidence_grade=grade)
    m = _judgement_backed_match(j, confidence=bad_conf)
    assert _violations([m], [j]) == 1


@pytest.mark.parametrize("grade", EVIDENCE_GRADES)
def test_guard_allows_null_confidence_while_requiring_evidence_grade(grade: str) -> None:
    """BLOCKER-1 Phase 1: guard:match-judgement-references-valid allows legacy confidence IS NULL
    so long as REF-035 evidence_grade and method_version remain valid."""
    j = _sample_judgement(evidence_grade=grade)
    m_judged = _judgement_backed_match(j, confidence=None)
    m_direct = _direct_match(confidence=None)
    assert _violations([m_direct, m_judged], [j]) == 0
    assert _violations([_direct_match(evidence_grade=None, confidence=None)], []) == 1


def test_guard_refuses_dangling_judgement_id() -> None:
    j = _sample_judgement()
    m = _judgement_backed_match(j, judgement_id="jdg-0000000000000000")
    assert _violations([m], [j]) == 1


def test_guard_refuses_retracted_judgement() -> None:
    j = _sample_judgement(retracted_at=datetime(2026, 11, 20, tzinfo=UTC))
    m = _judgement_backed_match(j)
    assert _violations([m], [j]) == 1


@pytest.mark.parametrize("bad_verdict", ["negative", "unsure"])
def test_guard_refuses_non_positive_judgement(bad_verdict: str) -> None:
    j = _sample_judgement(judgement=bad_verdict)
    m = _judgement_backed_match(j)
    assert _violations([m], [j]) == 1


def test_guard_refuses_mismatched_entity_kind() -> None:
    j = _sample_judgement(entity_kind="person")
    m = _judgement_backed_match(j, entity_kind="organization", entity_id="org:0000000000000001")
    assert _violations([m], [j]) == 1


def test_guard_refuses_mismatched_evidence_grade() -> None:
    j = _sample_judgement(evidence_grade="E4")
    m = _judgement_backed_match(j, evidence_grade="E2", confidence=confidence_for_grade("E2"))
    assert _violations([m], [j]) == 1


def test_guard_refuses_mismatched_method_version() -> None:
    j = _sample_judgement(method_version="seed-fixture@4")
    m = _judgement_backed_match(j, method_version="seed-fixture@5")
    assert _violations([m], [j]) == 1


def test_guard_refuses_judgement_not_referencing_match_source_key() -> None:
    j = _judgement(
        "person",
        ("bioguide", "X999992"),
        ("fec_candidate", "S8NY99992"),
        "positive",
        "E4",
        created_at=datetime(2026, 11, 15, tzinfo=UTC),
        method="seed-fixture@4",
    )
    # Match is for H8CA99991, but cites Morgan's judgement (X999992 ~ S8NY99992)
    m = _judgement_backed_match(j, source_system="fec_candidate", source_key="H8CA99991")
    assert _violations([m], [j]) == 1


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("source_key", None),
        ("entity_kind", None),
        ("source_system", None),
    ],
)
def test_guard_refuses_null_key_or_kind_3vl_bypasses(field: str, value: Any) -> None:
    j = _sample_judgement()
    m_judged = _judgement_backed_match(j, **{field: value})
    assert _violations([m_judged], [j]) == 1
    m_direct = _direct_match(**{field: value})
    assert _violations([m_direct], []) == 1


def test_guard_refuses_judgement_reference_match_with_null_judgement_id() -> None:
    m = _direct_match(match_method="judgement_reference", judgement_id=None)
    assert _violations([m], []) == 1


@pytest.mark.parametrize("bad_float", [float("nan"), float("inf"), float("-inf")])
def test_guard_refuses_nan_and_infinite_confidence(bad_float: float) -> None:
    j = _sample_judgement(evidence_grade="E4")
    m = _judgement_backed_match(j, confidence=bad_float)
    assert _violations([m], [j]) == 1
    m_direct = _direct_match(confidence=bad_float)
    assert _violations([m_direct], []) == 1
