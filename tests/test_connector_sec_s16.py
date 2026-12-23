"""Unit tests for Wave 2B SEC Section 16 (15 U.S.C. § 78p) connector (`connectors/sec_s16.py`)."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.connector_engine import StatutoryWallViolationError
from spicyentities.connector_spec import (
    CONNECTOR_SCHEMAS,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
    validate_arrow_table_schema,
    validate_connector_registration,
)
from spicyentities.connectors.sec_s16 import (
    SEC_S16_BIO_PIN_KEY,
    SEC_S16_CROSSLINK_CATEGORY,
    SEC_S16_CROSSLINK_METHOD,
    SEC_S16_CROSSLINK_RULING,
    SEC_SECTION16_OFFICERS_DIRECTORS,
    SecSection16Connector,
    classify_sec_s16_owner,
    strip_sec_state_suffix,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import RL4_ASSERTER, RL4_EDGES, RL4_ISSUERS
from spicyentities.sec_owner_kind import INTERNAL, KIND_CORP, KIND_TRUST, PORTUGUESE_SA_TRAP_CIKS, PUBLISHABLE

AS_OF = date(2026, 12, 23)


def _pin_parquet(tmp_dir: Path, rel_path: str, table: pa.Table, *, system: str) -> ConnectorInputPin:
    path = tmp_dir / rel_path
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    digest = sha256(path.read_bytes()).hexdigest()
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=digest,
        observed_at="2026-12-23T00:00:00Z",
        scope=f"Synthetic test pin for {system}",
    )


def _write_base_tables(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)

    orgs = pa.table(
        {
            "org_id": ["org:issuer_a", "org:issuer_b", "org:issuer_priv"],
            "canonical_name": ["Acme Public Corp", "Beta Public Inc", "Private Holding Co"],
            "org_kind": ["sec_registrant", "sec_registrant", "sec_reporting_trust"],
            "parent_org_id": [None, None, None],
            "state": ["DE", "NY", "DE"],
            "country": ["US", "US", "US"],
            "status": ["active", "active", "active"],
            "audience": ["publishable", "publishable", "internal_evidence_only"],
        },
        schema=pa.schema([
            ("org_id", pa.string()),
            ("canonical_name", pa.string()),
            ("org_kind", pa.string()),
            ("parent_org_id", pa.string()),
            ("state", pa.string()),
            ("country", pa.string()),
            ("status", pa.string()),
            ("audience", pa.string()),
        ]),
    )

    people = pa.table(
        {
            "person_id": [
                "person:leg_rare",      # Rare surname + exact full middle + org tie -> Rule (i) positive!
                "person:wit_bio",       # Rule (ii) bio/Wikidata corroborated -> positive!
                "person:lob_bare",      # 1:1 exact name WITHOUT corroboration -> held review_queue!
                "person:ambig_1",       # Multi-target tie #1 ("Alex Morgan")
                "person:ambig_2",       # Multi-target tie #2 ("Alex Morgan")
                "person:judge_fjc",     # Daniel Anderl judge -> NEVER cross-linked!
                "person:suffix_sr",     # Suffix mismatch test ("Robert Vance Sr")
                "person:mid_clash",     # Middle name mismatch ("Clara Marie Kent")
            ],
            "canonical_name": [
                "Elena Victoria Vanceford",
                "Marcus Sterling Hale",
                "Nora Evelyn Brooks",
                "Alex Morgan",
                "Alex Morgan",
                "Arthur Pendelton",
                "Robert Vance Sr",
                "Clara Marie Kent",
            ],
            "normalized_name": [
                normalize_name(n)
                for n in (
                    "Elena Victoria Vanceford",
                    "Marcus Sterling Hale",
                    "Nora Evelyn Brooks",
                    "Alex Morgan",
                    "Alex Morgan",
                    "Arthur Pendelton",
                    "Robert Vance Sr",
                    "Clara Marie Kent",
                )
            ],
            "birth_year": [1968, 1972, 1975, 1970, 1981, 1960, 1955, 1978],
            "primary_role": [
                "legislator",
                "hearing_witness",
                "lobbyist",
                "legislator",
                "lobbyist",
                "judge",
                "executive_official",
                "legislator",
            ],
            "status": ["active"] * 8,
            "audience": ["publishable"] * 8,
        },
        schema=pa.schema([
            ("person_id", pa.string()),
            ("canonical_name", pa.string()),
            ("normalized_name", pa.string()),
            ("birth_year", pa.int64()),
            ("primary_role", pa.string()),
            ("status", pa.string()),
            ("audience", pa.string()),
        ]),
    )

    ids = pa.table(
        {
            "entity_kind": [
                "organization", "organization", "organization",
                "person", "person", "person", "person", "person", "person", "person", "person",
            ],
            "source_system": [
                "sec", "sec", "sec",
                "bioguide", "ct_witness_appearance", "lda_lobbyist", "bioguide",
                "lda_lobbyist", "fjc", "senate_nomination", "bioguide",
            ],
            "source_identifier": [
                "0000100001", "0000100002", "0000100003",
                "V000101", "aaaaaaaaaaaaaaaa", "900001", "M000101",
                "900002", "1388881", "PN118-0001", "K000101",
            ],
            "person_id": [
                None, None, None,
                "person:leg_rare", "person:wit_bio", "person:lob_bare", "person:ambig_1",
                "person:ambig_2", "person:judge_fjc", "person:suffix_sr", "person:mid_clash",
            ],
            "org_id": [
                "org:issuer_a", "org:issuer_b", "org:issuer_priv",
                None, None, None, None, None, None, None, None,
            ],
            "is_primary": [True] * 11,
            "valid_from": [None] * 11,
            "valid_through": [None] * 11,
            "audience": [
                "publishable", "publishable", "internal_evidence_only",
                "publishable", "publishable", "publishable", "publishable",
                "publishable", "publishable", "publishable", "publishable",
            ],
        },
        schema=pa.schema([
            ("entity_kind", pa.string()),
            ("source_system", pa.string()),
            ("source_identifier", pa.string()),
            ("person_id", pa.string()),
            ("org_id", pa.string()),
            ("is_primary", pa.bool_()),
            ("valid_from", pa.date32()),
            ("valid_through", pa.date32()),
            ("audience", pa.string()),
        ]),
    )

    rels = pa.table(
        {
            "relationship_type": ["testified_representing"],
            "subject_system": ["bioguide"],
            "subject_identifier": ["V000101"],
            "object_system": ["sec"],
            "object_identifier": ["0000100001"],
        }
    )

    rq = pa.table(
        {
            "entity_kind": ["person"],
            "left_source_system": ["sec_person"],
            "left_source_identifier": ["0009000099"],  # Quarantined sec_person!
            "right_source_system": [None],
            "right_source_identifier": [None],
            "disposition": ["held"],
        },
        schema=pa.schema([
            ("entity_kind", pa.string()),
            ("left_source_system", pa.string()),
            ("left_source_identifier", pa.string()),
            ("right_source_system", pa.string()),
            ("right_source_identifier", pa.string()),
            ("disposition", pa.string()),
        ]),
    )

    jdg = pa.table(
        {
            "entity_kind": pa.array([], type=pa.string()),
            "left_source_system": pa.array([], type=pa.string()),
            "left_source_identifier": pa.array([], type=pa.string()),
            "right_source_system": pa.array([], type=pa.string()),
            "right_source_identifier": pa.array([], type=pa.string()),
            "judgement": pa.array([], type=pa.string()),
            "retracted_at": pa.array([], type=pa.timestamp("us", tz="UTC")),
        }
    )

    paths: dict[str, Path] = {}
    for alias, tbl in (
        ("linked/organizations", orgs),
        ("linked/people", people),
        ("linked/entity-identifiers", ids),
        ("linked/entity-relationships", rels),
        ("linked/review-queue", rq),
        ("linked/entity-judgements", jdg),
    ):
        p = base_dir / f"{alias}.parquet"
        p.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(tbl, p)
        paths[alias] = p
    return paths


def _rl4_edges_table(rows: list[dict[str, Any]]) -> pa.Table:
    schema = pa.schema([
        ("subject_system", pa.string()),
        ("subject_identifier", pa.string()),
        ("relationship_type", pa.string()),
        ("object_system", pa.string()),
        ("object_identifier", pa.string()),
        ("owner_name", pa.string()),
        ("issuer_name", pa.string()),
        ("role_details", pa.list_(pa.string())),
        ("first_seen", pa.date32()),
        ("last_seen", pa.date32()),
        ("first_filed", pa.date32()),
        ("last_filed", pa.date32()),
        ("form3_stated_start", pa.date32()),
        ("validity_basis", pa.string()),
        ("observation_count", pa.int64()),
        ("evidence_accessions", pa.list_(pa.string())),
        ("asserted_by_quarters", pa.list_(pa.string())),
        ("self_edge", pa.bool_()),
        ("no_usable_period", pa.bool_()),
    ])
    full_rows = []
    for r in rows:
        full_rows.append({
            "subject_system": "sec_insider_cik",
            "subject_identifier": r["cik"],
            "relationship_type": r["rel"],
            "object_system": "sec",
            "object_identifier": r.get("issuer", "0000100001"),
            "owner_name": r["name"],
            "issuer_name": r.get("issuer_name", "Acme Public Corp"),
            "role_details": r.get("role_details", []),
            "first_seen": r.get("first_seen", date(2025, 10, 1)),
            "last_seen": r.get("last_seen", date(2026, 9, 15)),
            "first_filed": r.get("first_filed", date(2025, 10, 5)),
            "last_filed": r.get("last_filed", date(2026, 9, 16)),
            "form3_stated_start": r.get("form3_stated_start"),
            "validity_basis": r.get("validity_basis", "observed_span"),
            "observation_count": r.get("obs", 2),
            "evidence_accessions": r.get("accessions", ["0001-25-000001", "0001-26-000002"]),
            "asserted_by_quarters": r.get("quarters", ["2025q4", "2026q3"]),
            "self_edge": r.get("self_edge", False),
            "no_usable_period": r.get("no_usable_period", False),
        })
    return pa.Table.from_pylist(full_rows, schema=schema)


def test_sec_s16_connector_registration_and_stream_2b_manifest() -> None:
    conn = SecSection16Connector()
    assert isinstance(conn, ConnectorSpec)
    assert validate_connector_registration(conn) == []

    frag_path = (
        Path(__file__).resolve().parents[1]
        / "src/spicyentities/connectors/fragments/stream_2b.json"
    )
    frag = json.loads(frag_path.read_text(encoding="utf-8"))
    assert frag["stream"] == "2B"
    assert (
        frag["rulings_py"]["audience_rulings_add"]["SEC_SECTION16_OFFICERS_DIRECTORS"]["id"]
        == SEC_SECTION16_OFFICERS_DIRECTORS
    )
    assert SEC_S16_CROSSLINK_RULING in frag["rulings_py"]["rulings_add"]
    guard_names = {g["name"] for g in frag["guards_py"]["sql_guards_add"]}
    assert "guard:sec-section16-private-10pct-internal" in guard_names


def test_four_tier_owner_classifier_and_slash_state_stripping() -> None:
    assert strip_sec_state_suffix("JONES DAVID A /CA/") == ("JONES DAVID A", "JONES DAVID A /CA/")
    assert strip_sec_state_suffix("DOE JANE /WI") == ("DOE JANE", "DOE JANE /WI")
    assert strip_sec_state_suffix("SMITH BOB /ZZ/") == ("SMITH BOB /ZZ/", None)

    # Trust / GRAT / Family vehicle ALWAYS tier="trust", internal_evidence_only.
    trust_dec = classify_sec_s16_owner(
        "0005000001",
        ["E.J. Elliott Family Limited Partnership"],
        ["director_of", "ten_percent_owner_of"],
        known_issuer_ciks=frozenset(),
        known_sec_org_ciks=frozenset(),
    )
    assert trust_dec.tier == "trust"
    assert trust_dec.org_kind == KIND_TRUST
    assert trust_dec.base_audience == INTERNAL

    # Institutional corporation -> tier="entity", publishable.
    corp_dec = classify_sec_s16_owner(
        "0005000002",
        ["BLACKROCK HOLDINGS LLC"],
        ["ten_percent_owner_of"],
        known_issuer_ciks=frozenset(),
        known_sec_org_ciks=frozenset(),
    )
    assert corp_dec.tier == "entity"
    assert corp_dec.org_kind == KIND_CORP
    assert corp_dec.base_audience == PUBLISHABLE

    # Natural person with /CA/ suffix -> tier="person", stripped display name + raw alias.
    slash_dec = classify_sec_s16_owner(
        "0005000003",
        ["DAVID CO /CA/"],
        ["officer_of"],
        known_issuer_ciks=frozenset(),
        known_sec_org_ciks=frozenset(),
    )
    assert slash_dec.tier == "person"
    assert slash_dec.source_system == "sec_person"
    assert slash_dec.canonical_name == "DAVID CO"
    assert slash_dec.raw_alias == "DAVID CO /CA/"

    # Portuguese (SA) trap CIK -> tier="unknown", NEVER promoted to publishable!
    for trap_cik, trap_name in PORTUGUESE_SA_TRAP_CIKS.items():
        trap_dec = classify_sec_s16_owner(
            trap_cik,
            [trap_name],
            ["director_of"],
            known_issuer_ciks=frozenset(),
            known_sec_org_ciks=frozenset(),
        )
        assert trap_dec.tier == "unknown", f"Portuguese SA trap {trap_cik} must stay unknown"
        assert trap_dec.base_audience == INTERNAL


def test_sec_s16_officer_director_publishable_vs_10pct_and_trust_internal(tmp_path: Path) -> None:
    base_tables = _write_base_tables(tmp_path / "base")
    edges = _rl4_edges_table([
        # 1. Officer with /CA/ suffix at publishable issuer -> publishable + alias label!
        {"cik": "0009000001", "rel": "officer_of", "name": "HARRIS STAYCE D /CA/", "role_details": ["Chief Operating Officer"]},
        # 2. Dual-role natural person: director_of at Issuer A (publishable!) AND ten_percent_owner_of at Issuer B (STRICTLY internal!)
        {"cik": "0009000002", "rel": "director_of", "issuer": "0000100001", "name": "THOMSEN LAURIE J"},
        {"cik": "0009000002", "rel": "ten_percent_owner_of", "issuer": "0000100002", "name": "THOMSEN LAURIE J"},
        # 3. Private natural-person 10%-owner-only -> STRICTLY internal_evidence_only!
        {"cik": "0009000003", "rel": "ten_percent_owner_of", "issuer": "0000100001", "name": "PRIVATE SHAREHOLDER JANE"},
        # 4. Family trust / GRAT (even with director_of + ten_percent_owner_of!) -> STRICTLY internal_evidence_only!
        {"cik": "0009000004", "rel": "ten_percent_owner_of", "issuer": "0000100001", "name": "SMITH FAMILY REVOCABLE TRUST"},
        {"cik": "0009000004", "rel": "director_of", "issuer": "0000100001", "name": "SMITH FAMILY REVOCABLE TRUST"},
        # 5. Institutional corporate 10% owner -> stays publishable!
        {"cik": "0009000005", "rel": "ten_percent_owner_of", "issuer": "0000100001", "name": "VANGUARD CAPITAL HOLDINGS LLC"},
        # 6. Quarantined sec_person (held in base review_queue) -> stays internal_evidence_only!
        {"cik": "0009000099", "rel": "director_of", "issuer": "0000100001", "name": "QUARANTINED ALICE"},
        # 7. Free-text 'other' roles (Bucket A self-describing + Bucket C former + Bucket B pointer skipped)
        {"cik": "0009000001", "rel": "other", "issuer": "0000100001", "name": "HARRIS STAYCE D /CA/", "role_details": ["Member of Advisory Board"]},
        {"cik": "0009000002", "rel": "other", "issuer": "0000100002", "name": "THOMSEN LAURIE J", "role_details": ["Former VP"]},
        {"cik": "0009000002", "rel": "other", "issuer": "0000100001", "name": "THOMSEN LAURIE J", "role_details": ["See Remarks"]},
        # 8. Director at private (non-publishable) issuer only -> stays internal_evidence_only!
        {"cik": "0009000006", "rel": "director_of", "issuer": "0000100003", "name": "PRIVATE ISSUER BOB"},
        # 9. Self-edge -> dropped!
        {"cik": "0000100001", "rel": "officer_of", "issuer": "0000100001", "name": "ACME PUBLIC CORP", "self_edge": True},
    ])
    edges_pin = _pin_parquet(tmp_path / "pins", "rl4_standing_role_edges.parquet", edges, system=RL4_EDGES)

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={RL4_EDGES: edges_pin},
    )
    out = SecSection16Connector().extract(ctx)

    # Validate exact Arrow schemas on all 5 output tables.
    for attr, schema in CONNECTOR_SCHEMAS.items():
        validate_arrow_table_schema(getattr(out, attr), schema, label=f"sec_s16.{attr}")

    obs_by_cik = {r["anchor_identifier"]: r for r in out.entity_obs.to_pylist()}
    assert obs_by_cik["0009000001"]["audience"] == PUBLISHABLE
    assert obs_by_cik["0009000001"]["canonical_name"] == "HARRIS STAYCE D"
    assert obs_by_cik["0009000002"]["audience"] == PUBLISHABLE
    assert obs_by_cik["0009000003"]["audience"] == INTERNAL
    assert obs_by_cik["0009000004"]["audience"] == INTERNAL
    assert obs_by_cik["0009000004"]["role_or_kind"] == KIND_TRUST
    assert obs_by_cik["0009000005"]["audience"] == PUBLISHABLE
    assert obs_by_cik["0009000005"]["role_or_kind"] == KIND_CORP
    assert obs_by_cik["0009000099"]["audience"] == INTERNAL
    assert obs_by_cik["0009000006"]["audience"] == INTERNAL

    # Raw /CA/ alias preserved in label_claim!
    lbls = out.label_claim.to_pylist()
    assert any(
        r["anchor_identifier"] == "0009000001"
        and r["label_kind"] == "alias"
        and r["label"] == "HARRIS STAYCE D /CA/"
        for r in lbls
    )

    # Verify exact relationship audience matrix!
    rels = {(r["subject_identifier"], r["relationship_type"], r["object_identifier"]): r for r in out.rel_claim.to_pylist()}
    assert rels[("0009000001", "officer_of", "0000100001")]["audience"] == PUBLISHABLE
    assert rels[("0009000002", "director_of", "0000100001")]["audience"] == PUBLISHABLE
    # CRITICAL PRIVACY WALL: dual-role person's 10%-owner edge MUST stay internal_evidence_only!
    assert rels[("0009000002", "ten_percent_owner_of", "0000100002")]["audience"] == INTERNAL
    assert rels[("0009000003", "ten_percent_owner_of", "0000100001")]["audience"] == INTERNAL
    # CRITICAL PRIVACY WALL: family trust edges MUST stay internal_evidence_only!
    assert rels[("0009000004", "ten_percent_owner_of", "0000100001")]["audience"] == INTERNAL
    assert rels[("0009000004", "director_of", "0000100001")]["audience"] == INTERNAL
    # Corporate sec -> sec 10%-owner edge stays publishable!
    assert rels[("0009000005", "ten_percent_owner_of", "0000100001")]["audience"] == PUBLISHABLE
    # Quarantined person & private issuer stay internal!
    assert rels[("0009000099", "director_of", "0000100001")]["audience"] == INTERNAL
    assert rels[("0009000006", "director_of", "0000100003")]["audience"] == INTERNAL
    # Other / former roles stay internal; pointer ("See Remarks") omitted!
    assert rels[("0009000001", "insider_other_role_of", "0000100001")]["audience"] == INTERNAL
    assert rels[("0009000002", "former_insider_role_of", "0000100002")]["audience"] == INTERNAL
    assert ("0009000002", "insider_other_role_of", "0000100001") not in rels
    assert all(r["asserted_by"] == RL4_ASSERTER for r in rels.values())


def test_sec_s16_revolving_door_crosslinks_and_multi_target_refusal(tmp_path: Path) -> None:
    base_tables = _write_base_tables(tmp_path / "base")
    edges = _rl4_edges_table([
        # Rule (i): exact full middle + rare surname + shared org tie (org:issuer_a) -> E4 positive judgement!
        {"cik": "0008000001", "rel": "director_of", "issuer": "0000100001", "name": "VANCEFORD ELENA VICTORIA"},
        # Rule (ii): bio/Wikidata corroboration pin -> E4 positive judgement!
        {"cik": "0008000002", "rel": "officer_of", "issuer": "0000100002", "name": "HALE MARCUS STERLING"},
        # 1:1 exact match WITHOUT corroboration -> held in review_queue, ZERO positive judgement!
        {"cik": "0008000003", "rel": "director_of", "issuer": "0000100002", "name": "BROOKS NORA EVELYN"},
        # Multi-target tie ("Alex Morgan" matches 2 publishable people!) -> refused & held in review_queue!
        {"cik": "0008000004", "rel": "director_of", "issuer": "0000100001", "name": "MORGAN ALEX"},
        # Daniel Anderl judge ("Arthur Pendelton") -> NEVER cross-linked!
        {"cik": "0008000005", "rel": "director_of", "issuer": "0000100001", "name": "PENDELTON ARTHUR"},
        # Suffix mismatch ("VANCE ROBERT JR" vs "Robert Vance Sr") -> rejected completely!
        {"cik": "0008000006", "rel": "director_of", "issuer": "0000100001", "name": "VANCE ROBERT JR"},
        # Incompatible middle name ("KENT CLARA ELIZABETH" vs "Clara Marie Kent") -> rejected completely!
        {"cik": "0008000007", "rel": "director_of", "issuer": "0000100001", "name": "KENT CLARA ELIZABETH"},
    ])
    bio_tbl = pa.table({
        "sec_person_cik": ["0008000002"],
        "target_system": ["ct_witness_appearance"],
        "target_identifier": ["aaaaaaaaaaaaaaaa"],
        "corroboration_source": ["wikidata:P19+issuer_bio"],
    })
    edges_pin = _pin_parquet(tmp_path / "pins", "rl4_standing_role_edges.parquet", edges, system=RL4_EDGES)
    bio_pin = _pin_parquet(tmp_path / "pins", "sec_s16_bio.parquet", bio_tbl, system=SEC_S16_BIO_PIN_KEY)

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={RL4_EDGES: edges_pin, SEC_S16_BIO_PIN_KEY: bio_pin},
    )
    out = SecSection16Connector().extract(ctx)
    jq = out.judgement_or_queue.to_pylist()

    positives = [r for r in jq if r["record_kind"] == "judgement"]
    held_q = [r for r in jq if r["record_kind"] == "review_queue"]

    assert {(r["left_source_identifier"], r["right_source_system"], r["right_source_identifier"]) for r in positives} == {
        ("0008000001", "bioguide", "V000101"),
        ("0008000002", "ct_witness_appearance", "aaaaaaaaaaaaaaaa"),
    }
    for pos in positives:
        assert pos["verdict_or_proposed"] == "positive"
        assert pos["evidence_grade"] == "E4"
        assert pos["method_version"] == SEC_S16_CROSSLINK_METHOD

    held_by_cik = {r["left_source_identifier"]: r for r in held_q}
    assert set(held_by_cik) == {"0008000003", "0008000004"}
    assert held_by_cik["0008000003"]["category"] == SEC_S16_CROSSLINK_CATEGORY
    assert held_by_cik["0008000003"]["disposition"] == "held"
    assert held_by_cik["0008000004"]["disposition"] == "held"
    assert "multi-target" in held_by_cik["0008000004"]["reason"]

    # Judge, suffix mismatch, and middle mismatch emitted neither judgements nor review rows.
    all_jq_ciks = {r["left_source_identifier"] for r in jq}
    assert "0008000005" not in all_jq_ciks
    assert "0008000006" not in all_jq_ciks
    assert "0008000007" not in all_jq_ciks


def test_sec_s16_glob_safe_parquet_and_forbidden_pii_refusal(tmp_path: Path) -> None:
    base_tables = _write_base_tables(tmp_path / "base[glob?]")
    edges = _rl4_edges_table([
        {"cik": "0007000001", "rel": "director_of", "issuer": "0000100001", "name": "DOE ALICE"},
    ])
    edges_pin = _pin_parquet(tmp_path / "dir[1]", "rl4_edges?v1.parquet", edges, system=RL4_EDGES)
    issuers_tbl = pa.table({"source_identifier": ["0000100001"]})
    issuers_pin = _pin_parquet(tmp_path / "dir[1]", "rl4_issuers?v1.parquet", issuers_tbl, system=RL4_ISSUERS)

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={RL4_EDGES: edges_pin, RL4_ISSUERS: issuers_pin},
    )
    out = SecSection16Connector().extract(ctx)
    assert out.rel_claim.num_rows == 1

    # Forbidden residential street / trade value columns MUST raise StatutoryWallViolationError!
    bad_edges = edges.append_column("rptowner_street1", pa.array(["123 Private Ln"]))
    bad_pin = _pin_parquet(tmp_path / "bad", "rl4_with_pii.parquet", bad_edges, system=RL4_EDGES)
    bad_ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={RL4_EDGES: bad_pin},
    )
    with pytest.raises(StatutoryWallViolationError, match="forbidden PII/holdings/trade columns"):
        SecSection16Connector().extract(bad_ctx)


def test_sec_s16_duckdb_engine_validation_and_negative_judgement_block(tmp_path: Path) -> None:
    """Verify SecSection16Connector output passes connector_engine DuckDB contract validation
    and respects active negative judgements & reverse multi-CIK collisions."""
    from spicyentities.connector_engine import _validate_connector_output_duckdb

    base_tables = _write_base_tables(tmp_path / "base")
    # Inject an active negative judgement blocking 0008000001 <-> bioguide:V000101!
    neg_jdg = pa.table(
        {
            "entity_kind": ["person"],
            "left_source_system": ["sec_person"],
            "left_source_identifier": ["0008000001"],
            "right_source_system": ["bioguide"],
            "right_source_identifier": ["V000101"],
            "judgement": ["negative"],
            "retracted_at": pa.array([None], type=pa.timestamp("us", tz="UTC")),
        }
    )
    pq.write_table(neg_jdg, base_tables["linked/entity-judgements"])

    edges = _rl4_edges_table([
        # Blocked by active negative judgement -> zero positive emitted!
        {"cik": "0008000001", "rel": "director_of", "issuer": "0000100001", "name": "VANCEFORD ELENA VICTORIA"},
        # Clean officer/director with /CA/ suffix -> passes full DuckDB contract validator!
        {"cik": "0009000001", "rel": "officer_of", "issuer": "0000100001", "name": "HARRIS STAYCE D /CA/"},
    ])
    edges_pin = _pin_parquet(tmp_path / "pins", "rl4_standing_role_edges.parquet", edges, system=RL4_EDGES)
    conn = SecSection16Connector()
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={RL4_EDGES: edges_pin},
    )
    out = conn.extract(ctx)
    assert out.judgement_or_queue.num_rows == 0
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset({edges_pin.sha256}),
        allow_tier2_mint=True,
    )
