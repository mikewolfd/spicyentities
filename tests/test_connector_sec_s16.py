"""Unit and Stage 4 connector_engine integration tests for Wave 2B SEC Section 16 (`connectors/sec_s16.py`)."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from ddk.catalog import build_catalog as ddk_build_catalog

from spicyentities import connector_engine, rulings
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import (
    EngineOptions,
    StatutoryWallViolationError,
    _validate_connector_output_duckdb,
    run_connectors,
)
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
    SEC_S16_EXISTING_MERGE_CATEGORY,
    SEC_S16_EXISTING_MERGE_RULING,
    SEC_SECTION16_OFFICERS_DIRECTORS,
    SecSection16Connector,
    classify_sec_s16_owner,
    strip_sec_state_suffix,
)
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.ledger import copy_ledger, issue
from spicyentities.names import normalize_name
from spicyentities.relationships import RL4_ASSERTER, RL4_EDGES, RL4_ISSUERS
from spicyentities.rulings import Ruling
from spicyentities.sec_owner_kind import INTERNAL, KIND_CORP, KIND_TRUST, PORTUGUESE_SA_TRAP_CIKS, PUBLISHABLE

AS_OF = date(2026, 12, 23)


class _OfflineDdkBackend(DdkSeedCatalogBackend):
    def compile_quality_counters(self, schema: Any, table_name: str) -> dict[str, Any]:
        return {"queries": [], "rules": []}

    def execute_job(
        self,
        docspec_bin: str,
        limits: Any,
        *,
        evidence_dir: Path,
        timeout: int,
        job_spec: Any,
        input_digests: Any,
        spec_path: Path,
    ) -> dict[str, Any]:
        for out in job_spec["outputs"]:
            cols = out["settings"]["columns"]
            out_path = Path(out["path"])
            out_path.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.table({c: pa.array([], type=pa.string()) for c in cols}), out_path)
        return {"status": "succeeded", "queries": []}

    def build_catalog(
        self,
        project_path: Path,
        *,
        metadata: Path,
        metadata_adapter: str,
        required_groups: tuple[str, ...],
        exports: tuple[str, ...],
        output: Path,
        current_selection: tuple[str, str],
        permitted_roots: tuple[Path, ...],
        docspec: str,
        docspec_limits: Any,
        docspec_evidence_dir: Path,
    ) -> Any:
        return ddk_build_catalog(
            project_path,
            metadata=metadata,
            metadata_adapter=metadata_adapter,
            required_groups=(),
            exports=exports,
            output=output,
            current_selection=current_selection,
            permitted_roots=permitted_roots,
        )


def _load_stream_2b_fragment() -> dict[str, Any]:
    frag_path = (
        Path(__file__).resolve().parents[1]
        / "src/spicyentities/connectors/fragments/stream_2b.json"
    )
    return json.loads(frag_path.read_text(encoding="utf-8"))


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
                "person:leg_rare",       # Rule (i) positive -> new sec_person attaches via id_claim!
                "person:wit_bio",        # Rule (ii) positive -> new sec_person attaches via id_claim!
                "person:lob_bare",       # 1:1 uncorroborated -> held on person_mention handle!
                "person:ambig_1",        # Multi-target tie #1 ("Alex Morgan")
                "person:ambig_2",        # Multi-target tie #2 ("Alex Morgan")
                "person:judge_fjc",      # Daniel Anderl judge -> NEVER cross-linked!
                "person:suffix_sr",      # Suffix mismatch ("Robert Vance Sr")
                "person:mid_clash",      # Middle mismatch ("Clara Marie Kent")
                "person:existing_secp",  # Existing base seed-v68 sec_person entity (P0-2!)
                "person:existing_leg",   # Publishable legislator matching existing_secp (P0-2!)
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
                "VICTOR QUENTIN STERLING",
                "Victor Quentin Sterling",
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
                    "VICTOR QUENTIN STERLING",
                    "Victor Quentin Sterling",
                )
            ],
            "birth_year": [1968, 1972, 1975, 1970, 1981, 1960, 1955, 1978, None, 1966],
            "primary_role": [
                "legislator",
                "hearing_witness",
                "lobbyist",
                "legislator",
                "lobbyist",
                "judge",
                "executive_official",
                "legislator",
                "sec_insider",
                "legislator",
            ],
            "status": ["active"] * 10,
            "audience": [
                "publishable", "publishable", "publishable", "publishable",
                "publishable", "publishable", "publishable", "publishable",
                "internal_evidence_only", "publishable",
            ],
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
                "person", "person", "person", "person", "person",
                "person", "person", "person", "person", "person",
            ],
            "source_system": [
                "sec", "sec", "sec",
                "bioguide", "ct_witness_appearance", "lda_lobbyist", "bioguide",
                "lda_lobbyist", "fjc", "senate_nomination", "bioguide",
                "sec_person", "bioguide",
            ],
            "source_identifier": [
                "0000100001", "0000100002", "0000100003",
                "V000101", "aaaaaaaaaaaaaaaa", "900001", "M000101",
                "900002", "1388881", "PN118-0001", "K000101",
                "0008000010", "S000901",
            ],
            "person_id": [
                None, None, None,
                "person:leg_rare", "person:wit_bio", "person:lob_bare", "person:ambig_1",
                "person:ambig_2", "person:judge_fjc", "person:suffix_sr", "person:mid_clash",
                "person:existing_secp", "person:existing_leg",
            ],
            "org_id": [
                "org:issuer_a", "org:issuer_b", "org:issuer_priv",
                None, None, None, None, None, None, None, None, None, None,
            ],
            "is_primary": [True] * 13,
            "valid_from": [None] * 13,
            "valid_through": [None] * 13,
            "audience": [
                "publishable", "publishable", "internal_evidence_only",
                "publishable", "publishable", "publishable", "publishable",
                "publishable", "publishable", "publishable", "publishable",
                "internal_evidence_only", "publishable",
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
            "relationship_type": ["testified_representing", "testified_representing"],
            "subject_system": ["bioguide", "bioguide"],
            "subject_identifier": ["V000101", "S000901"],
            "object_system": ["sec", "sec"],
            "object_identifier": ["0000100001", "0000100001"],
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

    frag = _load_stream_2b_fragment()
    assert frag["stream"] == "2B"
    assert (
        frag["rulings_py"]["audience_rulings_add"]["SEC_SECTION16_OFFICERS_DIRECTORS"]["id"]
        == SEC_SECTION16_OFFICERS_DIRECTORS
    )
    assert SEC_S16_CROSSLINK_RULING in frag["rulings_py"]["rulings_add"]
    assert SEC_S16_EXISTING_MERGE_RULING in frag["rulings_py"]["rulings_add"]
    guards_by_name = {g["name"]: g for g in frag["guards_py"]["sql_guards_add"]}
    assert "guard:sec-section16-private-10pct-internal" in guards_by_name
    # P2: Redirect-aware trust guard check!
    assert "entity_redirects" in guards_by_name["guard:sec-section16-private-10pct-internal"]["query"]


def test_four_tier_owner_classifier_s8_confirmed_persons_and_base_trust_wall() -> None:
    assert strip_sec_state_suffix("JONES DAVID A /CA/") == ("JONES DAVID A", "JONES DAVID A /CA/")
    assert strip_sec_state_suffix("DOE JANE /WI") == ("DOE JANE", "DOE JANE /WI")
    assert strip_sec_state_suffix("SMITH BOB /ZZ/") == ("SMITH BOB /ZZ/", None)

    # P0-1: Base sec_reporting_trust without literal "Trust"/"Family" words ("Private Holding Co")
    # MUST classify as tier="trust", internal_evidence_only BEFORE ORG_TOKENS / classify_sec_owner!
    base_trust_dec = classify_sec_s16_owner(
        "0000100003",
        ["Private Holding Co"],
        ["ten_percent_owner_of", "director_of"],
        known_issuer_ciks=frozenset(),
        known_sec_org_ciks=frozenset(),
        known_trust_org_ciks=frozenset({"0000100003"}),
    )
    assert base_trust_dec.tier == "trust"
    assert base_trust_dec.org_kind == KIND_TRUST
    assert base_trust_dec.base_audience == INTERNAL

    # P1-3: Owner-confirmed natural person in S8_CONFIRMED_PERSONS (`0001065416` HOLDING FRANK B JR)
    # MUST classify as tier="person" (`sec_person`), NOT tier="unknown"!
    s8_person_dec = classify_sec_s16_owner(
        "0001065416",
        ["HOLDING FRANK B JR"],
        ["director_of"],
        known_issuer_ciks=frozenset(),
        known_sec_org_ciks=frozenset(),
    )
    assert s8_person_dec.tier == "person"
    assert s8_person_dec.source_system == "sec_person"
    assert s8_person_dec.canonical_name == "HOLDING FRANK B JR"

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


def test_sec_s16_officer_director_publishable_vs_10pct_trust_and_base_private_holding_co(tmp_path: Path) -> None:
    base_tables = _write_base_tables(tmp_path / "base")
    edges = _rl4_edges_table([
        # 1. Officer with /CA/ suffix at publishable issuer -> publishable + alias label!
        {"cik": "0009000001", "rel": "officer_of", "name": "HARRIS STAYCE D /CA/", "role_details": ["Chief Operating Officer"]},
        # 2. Dual-role natural person: director_of at Issuer A (publishable!) AND ten_percent_owner_of at Issuer B (STRICTLY internal!)
        {"cik": "0009000002", "rel": "director_of", "issuer": "0000100001", "name": "THOMSEN LAURIE J"},
        {"cik": "0009000002", "rel": "ten_percent_owner_of", "issuer": "0000100002", "name": "THOMSEN LAURIE J"},
        # 3. Private natural-person 10%-owner-only -> STRICTLY internal_evidence_only!
        {"cik": "0009000003", "rel": "ten_percent_owner_of", "issuer": "0000100001", "name": "PRIVATE SHAREHOLDER JANE"},
        # 4. Family trust / GRAT -> STRICTLY internal_evidence_only!
        {"cik": "0009000004", "rel": "ten_percent_owner_of", "issuer": "0000100001", "name": "SMITH FAMILY REVOCABLE TRUST"},
        {"cik": "0009000004", "rel": "director_of", "issuer": "0000100001", "name": "SMITH FAMILY REVOCABLE TRUST"},
        # 5. P0-1 Regression: Base sec_reporting_trust `0000100003` ("Private Holding Co" — NO "Trust"/"Family" word!)
        #    MUST stay tier="trust", sec_reporting_trust, internal_evidence_only on BOTH entity_obs AND ten_percent_owner_of/director_of!
        {"cik": "0000100003", "rel": "ten_percent_owner_of", "issuer": "0000100001", "name": "Private Holding Co"},
        {"cik": "0000100003", "rel": "director_of", "issuer": "0000100001", "name": "Private Holding Co"},
        # 6. P1-3 Regression: S8_CONFIRMED_PERSONS `0001065416` ("HOLDING FRANK B JR") as director -> publishable sec_person;
        #    his ten_percent_owner_of edge MUST STILL stay internal_evidence_only!
        {"cik": "0001065416", "rel": "director_of", "issuer": "0000100001", "name": "HOLDING FRANK B JR"},
        {"cik": "0001065416", "rel": "ten_percent_owner_of", "issuer": "0000100002", "name": "HOLDING FRANK B JR"},
        # 7. Institutional corporate 10% owner -> stays publishable!
        {"cik": "0009000005", "rel": "ten_percent_owner_of", "issuer": "0000100001", "name": "VANGUARD CAPITAL HOLDINGS LLC"},
        # 8. Quarantined sec_person -> stays internal_evidence_only!
        {"cik": "0009000099", "rel": "director_of", "issuer": "0000100001", "name": "QUARANTINED ALICE"},
        # 9. Free-text 'other' roles (Bucket A + Bucket C internal; Bucket B pointer skipped)
        {"cik": "0009000001", "rel": "other", "issuer": "0000100001", "name": "HARRIS STAYCE D /CA/", "role_details": ["Member of Advisory Board"]},
        {"cik": "0009000002", "rel": "other", "issuer": "0000100002", "name": "THOMSEN LAURIE J", "role_details": ["Former VP"]},
        {"cik": "0009000002", "rel": "other", "issuer": "0000100001", "name": "THOMSEN LAURIE J", "role_details": ["See Remarks"]},
        # 10. Director at private (non-publishable) issuer only -> stays internal_evidence_only!
        {"cik": "0009000006", "rel": "director_of", "issuer": "0000100003", "name": "PRIVATE ISSUER BOB"},
        # 11. Self-edge -> dropped!
        {"cik": "0000100001", "rel": "officer_of", "issuer": "0000100001", "name": "ACME PUBLIC CORP", "self_edge": True},
    ])
    edges_pin = _pin_parquet(tmp_path / "pins", "rl4_standing_role_edges.parquet", edges, system=RL4_EDGES)

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={RL4_EDGES: edges_pin},
    )
    conn = SecSection16Connector()
    out = conn.extract(ctx)

    for attr, schema in CONNECTOR_SCHEMAS.items():
        validate_arrow_table_schema(getattr(out, attr), schema, label=f"sec_s16.{attr}")

    # Full DuckDB contract & statutory Layer 1/2 check!
    _validate_connector_output_duckdb(
        conn, out, allowed_source_shas=frozenset({edges_pin.sha256}), allow_tier2_mint=True
    )

    obs_by_cik = {r["anchor_identifier"]: r for r in out.entity_obs.to_pylist()}
    assert obs_by_cik["0009000001"]["audience"] == PUBLISHABLE
    assert obs_by_cik["0009000001"]["canonical_name"] == "HARRIS STAYCE D"
    assert obs_by_cik["0009000002"]["audience"] == PUBLISHABLE
    assert obs_by_cik["0009000003"]["audience"] == INTERNAL
    assert obs_by_cik["0009000004"]["audience"] == INTERNAL
    assert obs_by_cik["0009000004"]["role_or_kind"] == KIND_TRUST
    # P0-1 regression assertions on `0000100003` ("Private Holding Co"):
    assert obs_by_cik["0000100003"]["audience"] == INTERNAL
    assert obs_by_cik["0000100003"]["role_or_kind"] == KIND_TRUST
    # P1-3 regression assertions on `0001065416` (S8_CONFIRMED_PERSONS):
    assert obs_by_cik["0001065416"]["anchor_system"] == "sec_person"
    assert obs_by_cik["0001065416"]["audience"] == PUBLISHABLE
    assert obs_by_cik["0009000005"]["audience"] == PUBLISHABLE
    assert obs_by_cik["0009000005"]["role_or_kind"] == KIND_CORP
    assert obs_by_cik["0009000099"]["audience"] == INTERNAL
    assert obs_by_cik["0009000006"]["audience"] == INTERNAL

    rels = {(r["subject_identifier"], r["relationship_type"], r["object_identifier"]): r for r in out.rel_claim.to_pylist()}
    assert rels[("0009000001", "officer_of", "0000100001")]["audience"] == PUBLISHABLE
    assert rels[("0009000002", "director_of", "0000100001")]["audience"] == PUBLISHABLE
    assert rels[("0009000002", "ten_percent_owner_of", "0000100002")]["audience"] == INTERNAL
    assert rels[("0009000003", "ten_percent_owner_of", "0000100001")]["audience"] == INTERNAL
    assert rels[("0009000004", "ten_percent_owner_of", "0000100001")]["audience"] == INTERNAL
    assert rels[("0009000004", "director_of", "0000100001")]["audience"] == INTERNAL
    # P0-1 edge assertions on `0000100003`:
    assert rels[("0000100003", "ten_percent_owner_of", "0000100001")]["audience"] == INTERNAL
    assert rels[("0000100003", "director_of", "0000100001")]["audience"] == INTERNAL
    # P1-3 edge assertions on `0001065416`:
    assert rels[("0001065416", "director_of", "0000100001")]["audience"] == PUBLISHABLE
    assert rels[("0001065416", "ten_percent_owner_of", "0000100002")]["audience"] == INTERNAL
    # Corporate sec -> sec 10% owner stays publishable:
    assert rels[("0009000005", "ten_percent_owner_of", "0000100001")]["audience"] == PUBLISHABLE
    assert all(r["asserted_by"] == RL4_ASSERTER for r in rels.values())


def test_sec_s16_crosslinks_id_claim_existing_merge_and_mention_handles(tmp_path: Path) -> None:
    base_tables = _write_base_tables(tmp_path / "base")
    edges = _rl4_edges_table([
        # Rule (i) NEW sec_person -> id_claim attaches to bioguide:V000101 + positive judgement + NO standalone entity_obs!
        {"cik": "0008000001", "rel": "director_of", "issuer": "0000100001", "name": "VANCEFORD ELENA VICTORIA"},
        # Rule (ii) NEW sec_person -> id_claim attaches to ct_witness_appearance + positive judgement + NO standalone entity_obs!
        {"cik": "0008000002", "rel": "officer_of", "issuer": "0000100002", "name": "HALE MARCUS STERLING"},
        # P0-2 EXISTING base sec_person `0008000010` matching legislator `S000901` -> queued in sec-s16-existing-merge-2int!
        {"cik": "0008000010", "rel": "director_of", "issuer": "0000100001", "name": "STERLING VICTOR QUENTIN"},
        # P0-3: 1:1 uncorroborated with /CA/ suffix -> held on person_mention handle (NOT sec_person:0008000003!),
        #       leaving sec_person:0008000003 free to mint in entity_obs + attach /CA/ alias!
        {"cik": "0008000003", "rel": "director_of", "issuer": "0000100002", "name": "BROOKS NORA EVELYN /CA/"},
        # P1-2: Multi-target tie ("Alex Morgan" matches 2 publishable people!) -> held on person_mention with right=None!
        {"cik": "0008000004", "rel": "director_of", "issuer": "0000100001", "name": "MORGAN ALEX"},
        # Daniel Anderl judge -> NEVER cross-linked!
        {"cik": "0008000005", "rel": "director_of", "issuer": "0000100001", "name": "PENDELTON ARTHUR"},
        # Suffix mismatch & middle mismatch -> rejected!
        {"cik": "0008000006", "rel": "director_of", "issuer": "0000100001", "name": "VANCE ROBERT JR"},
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

    # P0-2: New cross-linked sec_person CIKs emit id_claim onto civic anchor and omit standalone entity_obs!
    id_claims = out.id_claim.to_pylist()
    assert {(r["source_identifier"], r["anchor_system"], r["anchor_identifier"]) for r in id_claims} == {
        ("0008000001", "bioguide", "V000101"),
        ("0008000002", "ct_witness_appearance", "aaaaaaaaaaaaaaaa"),
    }
    obs_ciks = {r["anchor_identifier"] for r in out.entity_obs.to_pylist()}
    assert "0008000001" not in obs_ciks
    assert "0008000002" not in obs_ciks
    # P0-3: Held uncorroborated `0008000003` STILL emits in entity_obs with its /CA/ alias!
    assert "0008000003" in obs_ciks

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

    # P0-3 & P1-2: ALL held review_queue rows use person_mention handles AND right=None!
    assert len(held_q) == 3
    for qrow in held_q:
        assert qrow["left_source_system"] == "person_mention"
        assert qrow["left_source_identifier"].startswith("sec-s16-crosslink:")
        assert qrow["right_source_system"] is None
        assert qrow["right_source_identifier"] is None
        assert qrow["disposition"] == "held"

    existing_merge_rows = [r for r in held_q if r["category"] == SEC_S16_EXISTING_MERGE_CATEGORY]
    assert len(existing_merge_rows) == 1
    assert "0008000010" in existing_merge_rows[0]["rationale_or_detail"]
    assert existing_merge_rows[0]["ruling"] == SEC_S16_EXISTING_MERGE_RULING

    review_rows = [r for r in held_q if r["category"] == SEC_S16_CROSSLINK_CATEGORY]
    assert len(review_rows) == 2
    assert any("0008000003" in r["rationale_or_detail"] for r in review_rows)
    assert any("0008000004" in r["rationale_or_detail"] and "multi-target" in r["reason"] for r in review_rows)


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


def test_sec_s16_full_stage4_connector_engine_integration(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End-to-end Stage 1-4 connector_engine.run_connectors() verification against a real frozen
    DDK fixture base snapshot + read-only ledger, proving P0-2 (id_claim + admitted positive
    judgement) and P0-3 (held cross-link on person_mention handle + /CA/ label_claim minting)."""
    root = tmp_path.resolve()
    project = write_catalog_declarations(root / "datamap")
    ledger_tail = write_fixture_ledger(root / "ledger")
    fake_docspec = root / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    res = build_seed_release(
        root / "catalog",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = root / "base-snapshot"
    manifest = freeze_base_snapshot(
        catalog_dir=res.catalog_dir,
        data_dir=res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    # Apply Stream 2B rulings from stream_2b.json into rulings.RULINGS (simulating serialized 2-INT).
    frag = _load_stream_2b_fragment()
    patched_rulings = dict(rulings.RULINGS)
    for rid, spec in frag["rulings_py"]["rulings_add"].items():
        patched_rulings[rid] = Ruling(spec["section"], spec["disposition"], spec["text"])
    monkeypatch.setattr(rulings, "RULINGS", patched_rulings)
    monkeypatch.setattr(connector_engine, "RULINGS", patched_rulings)

    # Real publishable fixture SEC issuers: 0000999901, 0000999902.
    # Real publishable fixture civic people:
    # - Jordan Fixture Witness (`lda_lobbyist:99000001`) -> Rule (ii) bio-corroborated id_claim + positive!
    # - Jerry Carl (`bioguide:C001054`) -> 1:1 uncorroborated with /CA/ suffix -> held on person_mention handle!
    edges = _rl4_edges_table([
        {"cik": "0008111111", "rel": "director_of", "issuer": "0000999901", "name": "WITNESS JORDAN FIXTURE"},
        {"cik": "0008222222", "rel": "officer_of", "issuer": "0000999901", "name": "CARL JERRY /CA/"},
        {"cik": "0008222222", "rel": "ten_percent_owner_of", "issuer": "0000999902", "name": "CARL JERRY /CA/"},
    ])
    bio_tbl = pa.table({
        "sec_person_cik": ["0008111111"],
        "target_system": ["lda_lobbyist"],
        "target_identifier": ["99000001"],
        "corroboration_source": ["wikidata:P19+issuer_bio"],
    })
    edges_pin = _pin_parquet(root / "pins", "rl4_standing_role_edges.parquet", edges, system=RL4_EDGES)
    bio_pin = _pin_parquet(root / "pins", "sec_s16_bio.parquet", bio_tbl, system=SEC_S16_BIO_PIN_KEY)

    # Pre-issue ONLY standalone new Tier-1 anchor `sec_person:0008222222` (note `0008111111` attaches
    # directly via id_claim onto Jordan Fixture Witness and needs ZERO new Tier-1 ledger issuance!).
    run_ledger = copy_ledger(root / "run-ledger", ledger_tail)
    issue([("person", "sec_person", "0008222222")], path=run_ledger)

    conn = SecSection16Connector(
        input_pins={RL4_EDGES: edges_pin, SEC_S16_BIO_PIN_KEY: bio_pin}
    )
    out_dir = root / "engine-out"
    build_res = run_connectors(
        base,
        [conn],
        output_dir=out_dir,
        ledger=run_ledger,
        options=EngineOptions(as_of=AS_OF, run_precision_gate=False),
    )

    con = duckdb.connect(":memory:")
    try:
        con.register("ids", con.read_parquet(str(build_res.tables_dir / "linked/entity-identifiers.parquet")))
        con.register("jdg", con.read_parquet(str(build_res.tables_dir / "linked/entity-judgements.parquet")))
        con.register("lbl", con.read_parquet(str(build_res.tables_dir / "linked/entity-labels.parquet")))
        con.register("rel", con.read_parquet(str(build_res.tables_dir / "linked/entity-relationships.parquet")))
        con.register("rq", con.read_parquet(str(build_res.tables_dir / "linked/review-queue.parquet")))

        # P0-2: 0008111111 attached onto Jordan Fixture Witness (`person:ae886020a28b2f45`) AND positive admitted!
        attached = con.execute(
            "SELECT person_id, audience FROM ids WHERE source_system = 'sec_person' AND source_identifier = '0008111111'"
        ).fetchall()
        assert attached == [("person:ae886020a28b2f45", "publishable")]
        admitted_pos = con.execute(
            "SELECT judgement, audience FROM jdg WHERE method_version = ? AND judgement = 'positive'",
            [SEC_S16_CROSSLINK_METHOD],
        ).fetchall()
        assert admitted_pos == [("positive", "publishable")]

        # P0-3: 0008222222 minted cleanly AND its /CA/ alias landed in entity_labels WITHOUT crashing!
        minted = con.execute(
            "SELECT person_id, audience FROM ids WHERE source_system = 'sec_person' AND source_identifier = '0008222222'"
        ).fetchall()
        assert len(minted) == 1 and minted[0][1] == "publishable"
        aliases = con.execute(
            "SELECT label FROM lbl WHERE entity_id = ? AND label_kind = 'alias'",
            [minted[0][0]],
        ).fetchall()
        assert ("CARL JERRY /CA/",) in aliases

        # Dual-role privacy wall verified end-to-end in merged entity_relationships!
        edge_auds = dict(
            con.execute(
                "SELECT relationship_type, audience FROM rel WHERE subject_identifier = '0008222222'"
            ).fetchall()
        )
        assert edge_auds == {
            "officer_of": "publishable",
            "ten_percent_owner_of": "internal_evidence_only",
        }
        # Held cross-link queue row landed cleanly without poisoning sec_person:0008222222 or bioguide:C001054!
        held_rows = con.execute(
            "SELECT left_source_system, right_source_system, disposition FROM rq WHERE category = ?",
            [SEC_S16_CROSSLINK_CATEGORY],
        ).fetchall()
        assert held_rows == [("person_mention", None, "held")]
    finally:
        con.close()
