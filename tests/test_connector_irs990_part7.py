"""Unit tests for Wave 2B IRS Form 990 Part VII connector (`connectors/irs990_part7.py`)."""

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
)
from spicyentities.connectors.irs990_part7 import (
    IRS990_PART7_ASSERTER,
    IRS990_PART7_NAMESAKE_CATEGORY,
    IRS990_PART7_NAMESAKE_RULING,
    IRS990_PART7_REL_TYPE,
    MAX_IRS990_PART7_EPISODES,
    Irs990EpisodeBudgetExceededError,
    Irs990Part7Connector,
    classify_part7_title,
)
from spicyentities.names import normalize_name

AS_OF = date(2026, 12, 23)


def _pin_parquet(tmp_dir: Path, rel_path: str, table: pa.Table, *, system: str) -> ConnectorInputPin:
    path = tmp_dir / rel_path
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-23T00:00:00Z",
        scope=f"Synthetic Form 990 test pin ({system})",
    )


def _write_base_tables(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)

    orgs = pa.table(
        {
            "org_id": [
                "org:civic_inst",   # Unique EIN 123456789 -> corroborated!
                "org:shared_a",     # Shared EIN 999999999 -> MUST NOT match!
                "org:shared_b",     # Shared EIN 999999999 -> MUST NOT match!
                "org:state_npo",    # Unique EIN 222222222 (state=NY) -> state-corroborated!
                "org:priv_npo",     # Internal-only org -> MUST NOT match!
            ],
            "canonical_name": [
                "Civic Policy Institute Inc",
                "Shared Alpha Foundation",
                "Shared Beta Foundation",
                "Empire Civic Center Corp",
                "Internal Charity Inc",
            ],
            "org_kind": ["nonprofit"] * 5,
            "parent_org_id": [None] * 5,
            "state": ["DC", "CA", "CA", "NY", "TX"],
            "country": ["US"] * 5,
            "status": ["active"] * 5,
            "audience": [
                "publishable",
                "publishable",
                "publishable",
                "publishable",
                "internal_evidence_only",
            ],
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
                "person:leg_1",      # Unique exact full middle name -> corroborated!
                "person:lob_state",  # Middle initial + NY state tie -> corroborated!
                "person:wit_org",    # Org-tie corroborated (no middle name needed)!
                "person:bare_only",  # Bare name only (no middle, no org tie) -> dropped!
                "person:ambig_1",    # Ambiguous namesake #1 ("John Q Public")
                "person:ambig_2",    # Ambiguous namesake #2 ("John Q Public")
                "person:judge_fjc",  # Daniel Anderl FJC judge -> STRICTLY EXCLUDED!
                "person:dual_judge", # Dual legislator+FJC judge -> STRICTLY EXCLUDED!
                "person:clinician",  # Clinician -> STRICTLY EXCLUDED!
                "person:internal_p", # internal_evidence_only -> STRICTLY EXCLUDED!
            ],
            "canonical_name": [
                "Diana Michelle Mercer",
                "Samuel R. Ortiz",
                "Grace Chen",
                "Kevin Patel",
                "John Q Public",
                "John Q Public",
                "Thomas Edward Harlan",
                "Miriam Anne Caldwell",
                "Rachel Marie Gomez",
                "Owen Patrick Hayes",
            ],
            "normalized_name": [
                normalize_name(n)
                for n in (
                    "Diana Michelle Mercer",
                    "Samuel R. Ortiz",
                    "Grace Chen",
                    "Kevin Patel",
                    "John Q Public",
                    "John Q Public",
                    "Thomas Edward Harlan",
                    "Miriam Anne Caldwell",
                    "Rachel Marie Gomez",
                    "Owen Patrick Hayes",
                )
            ],
            "birth_year": [1970, 1974, 1980, 1978, 1965, 1979, 1958, 1962, 1976, 1971],
            "primary_role": [
                "legislator",
                "lobbyist",
                "hearing_witness",
                "federal_candidate",
                "legislator",
                "lobbyist",
                "judge",
                "legislator",  # holds secondary fjc identifier -> still excluded!
                "clinician",
                "hearing_witness",
            ],
            "status": ["active"] * 10,
            "audience": [
                "publishable", "publishable", "publishable", "publishable",
                "publishable", "publishable", "publishable", "publishable",
                "publishable", "internal_evidence_only",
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
                # Orgs primary anchors + EINs
                "organization", "organization", "organization", "organization", "organization",
                "organization", "organization", "organization", "organization", "organization",
                # People primary anchors + dual FJC secondary
                "person", "person", "person", "person", "person",
                "person", "person", "person", "person", "person", "person",
            ],
            "source_system": [
                "sam", "ein", "sam", "ein", "sam",
                "ein", "sam", "ein", "sam", "ein",
                "bioguide", "lda_lobbyist", "ct_witness_appearance", "fec_candidate", "bioguide",
                "lda_lobbyist", "fjc", "bioguide", "fjc", "nppes", "ct_witness_appearance",
            ],
            "source_identifier": [
                "AAA111111111", "123456789", "BBB222222222", "999999999", "CCC333333333",
                "999999999", "DDD444444444", "222222222", "EEE555555555", "333333333",
                "M000201", "800001", "1111111111111111", "H0CA01001", "P000301",
                "800002", "1390001", "C000401", "1390002", "1234567893", "2222222222222222",
            ],
            "person_id": [
                None, None, None, None, None, None, None, None, None, None,
                "person:leg_1", "person:lob_state", "person:wit_org", "person:bare_only", "person:ambig_1",
                "person:ambig_2", "person:judge_fjc", "person:dual_judge", "person:dual_judge",
                "person:clinician", "person:internal_p",
            ],
            "org_id": [
                "org:civic_inst", "org:civic_inst", "org:shared_a", "org:shared_a", "org:shared_b",
                "org:shared_b", "org:state_npo", "org:state_npo", "org:priv_npo", "org:priv_npo",
                None, None, None, None, None, None, None, None, None, None, None,
            ],
            "is_primary": [
                True, False, True, False, True, False, True, False, True, False,
                True, True, True, True, True, True, True, True, False, True, True,
            ],
            "valid_from": [None] * 21,
            "valid_through": [None] * 21,
            "audience": [
                "publishable", "publishable", "publishable", "publishable", "publishable",
                "publishable", "publishable", "publishable", "internal_evidence_only", "internal_evidence_only",
                "publishable", "publishable", "publishable", "publishable", "publishable",
                "publishable", "publishable", "publishable", "publishable", "publishable", "internal_evidence_only",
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
            "relationship_type": ["testified_representing", "lobbied_for"],
            "subject_system": ["ct_witness_appearance", "lda_lobbyist"],
            "subject_identifier": ["1111111111111111", "800001"],
            "object_system": ["sam", "sam"],
            "object_identifier": ["AAA111111111", "DDD444444444"],
        }
    )

    paths: dict[str, Path] = {}
    for alias, tbl in (
        ("linked/organizations", orgs),
        ("linked/people", people),
        ("linked/entity-identifiers", ids),
        ("linked/entity-relationships", rels),
    ):
        p = base_dir / f"{alias}.parquet"
        p.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(tbl, p)
        paths[alias] = p
    return paths


def _make_990_tables(
    filings_rows: list[dict[str, Any]],
    officers_rows: list[dict[str, Any]],
) -> tuple[pa.Table, pa.Table]:
    filings_tbl = pa.Table.from_pylist(
        [
            {
                "filing_id": r["filing_id"],
                "ein": r["ein"],
                "organization_name": r["org_name"],
                "tax_year": str(r["tax_year"]),
                "tax_period_begin": r.get("begin", f"{r['tax_year']}-01-01"),
                "tax_period_end": r.get("end", f"{r['tax_year']}-12-31"),
                "return_type": r.get("return_type", "990"),
                "revenue_usd": 1_000_000,  # MUST NEVER be read/emitted!
            }
            for r in filings_rows
        ],
        schema=pa.schema([
            ("filing_id", pa.string()),
            ("ein", pa.string()),
            ("organization_name", pa.string()),
            ("tax_year", pa.string()),
            ("tax_period_begin", pa.string()),
            ("tax_period_end", pa.string()),
            ("return_type", pa.string()),
            ("revenue_usd", pa.int64()),
        ]),
    )
    officers_tbl = pa.Table.from_pylist(
        [
            {
                "filing_id": r["filing_id"],
                "ein": r["ein"],
                "source_xpath": r.get("xpath", "/Return/ReturnData/IRS990/Form990PartVIISectionAGrp[1]"),
                "person_name": r.get("person_name"),
                "business_name": r.get("business_name"),
                "title": r.get("title", "Director"),
                "entry_ordinal": r.get("ordinal", 1),
                "compensation_usd": r.get("comp", 250_000),  # MUST NEVER be read/emitted!
            }
            for r in officers_rows
        ],
        schema=pa.schema([
            ("filing_id", pa.string()),
            ("ein", pa.string()),
            ("source_xpath", pa.string()),
            ("person_name", pa.string()),
            ("business_name", pa.string()),
            ("title", pa.string()),
            ("entry_ordinal", pa.int64()),
            ("compensation_usd", pa.int64()),
        ]),
    )
    return filings_tbl, officers_tbl


def test_irs990_part7_spec_and_stream_2b_manifest() -> None:
    conn = Irs990Part7Connector()
    assert isinstance(conn, ConnectorSpec)
    assert conn.max_episodes == MAX_IRS990_PART7_EPISODES == 350_000
    assert classify_part7_title("President & CEO") == "officer: President & CEO"
    assert classify_part7_title("Board Chair") == "director: Board Chair"
    assert classify_part7_title("Trustee") == "trustee: Trustee"

    frag_path = (
        Path(__file__).resolve().parents[1]
        / "src/spicyentities/connectors/fragments/stream_2b.json"
    )
    frag = json.loads(frag_path.read_text(encoding="utf-8"))
    assert IRS990_PART7_REL_TYPE in frag["guards_py"]["relationship_types_add"]
    assert "fjc" not in frag["guards_py"]["relationship_types_add"][IRS990_PART7_REL_TYPE]["subjects"]
    assert frag["guards_py"]["relationship_asserters_add"][IRS990_PART7_ASSERTER] == "irs990_officers"
    assert IRS990_PART7_NAMESAKE_RULING in frag["rulings_py"]["rulings_add"]


def test_irs990_part7_gaps_and_islands_collapse_and_privacy_walls(tmp_path: Path) -> None:
    base_tables = _write_base_tables(tmp_path / "base")

    filings, officers = _make_990_tables(
        filings_rows=[
            # Contiguous 2019, 2020, 2021 + gap 2022 + contiguous 2023, 2024 on Civic Policy Institute Incorporated (registered_key match!)
            {"filing_id": "20200001", "ein": "123456789", "org_name": "Civic Policy Institute Incorporated", "tax_year": 2019},
            {"filing_id": "20210001", "ein": "123456789", "org_name": "Civic Policy Institute Inc", "tax_year": 2020},
            {"filing_id": "20220001", "ein": "123456789", "org_name": "Civic Policy Institute Inc", "tax_year": 2021},
            {"filing_id": "20240001", "ein": "123456789", "org_name": "Civic Policy Institute Inc", "tax_year": 2023},
            {"filing_id": "20250001", "ein": "123456789", "org_name": "Civic Policy Institute Inc", "tax_year": 2024},
            # Bare EIN with WRONG org name -> MUST be rejected (zero bare-EIN merge)!
            {"filing_id": "20250002", "ein": "123456789", "org_name": "Completely Unrelated Charity LLC", "tax_year": 2025},
            # Shared EIN across 2 orgs -> MUST be rejected!
            {"filing_id": "20250003", "ein": "999999999", "org_name": "Shared Alpha Foundation", "tax_year": 2024},
            # State-corroborated NY org
            {"filing_id": "20240004", "ein": "222222222", "org_name": "Empire Civic Center Corporation", "tax_year": 2023},
            # Internal-only org -> rejected!
            {"filing_id": "20240005", "ein": "333333333", "org_name": "Internal Charity Inc", "tax_year": 2023},
        ],
        officers_rows=[
            # 1. Corroborated full-middle legislator: 2019..2021 (island 1) + 2023..2024 (island 2)
            {"filing_id": "20200001", "ein": "123456789", "person_name": "Diana Michelle Mercer, Ph.D.", "title": "Board Chair", "xpath": "/Return/IRS990/PartVII[1]"},
            {"filing_id": "20210001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "Board Chair", "xpath": "/Return/IRS990/PartVII[2]"},
            {"filing_id": "20220001", "ein": "123456789", "person_name": "Mercer, Diana Michelle", "title": "Trustee", "xpath": "/Return/IRS990/PartVII[3]"},
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "President", "xpath": "/Return/IRS990/PartVII[4]"},
            {"filing_id": "20250001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "President", "xpath": "/Return/IRS990/PartVII[5]"},
            # Bare-EIN mismatched org name -> MUST NOT merge into 2025!
            {"filing_id": "20250002", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "Director"},
            # Shared EIN org -> MUST NOT emit!
            {"filing_id": "20250003", "ein": "999999999", "person_name": "Diana Michelle Mercer", "title": "Director"},
            # 2. Middle-initial + NY state tie lobbyist -> emits!
            {"filing_id": "20240004", "ein": "222222222", "person_name": "Samuel R Ortiz", "title": "Treasurer"},
            # 3. Org-tie corroborated hearing witness -> emits!
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Grace Chen", "title": "Director"},
            # 4. Private local-nonprofit volunteer (not in base) -> ZERO mint, ZERO edge!
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Local Volunteer Bob", "title": "Volunteer Secretary"},
            # 5. Corporate management company (`business_name` set) -> excluded!
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "business_name": "Civic Mgmt LLC", "title": "Manager"},
            # 6. Bare name-only federal_candidate (no middle, no org tie) -> dropped silently!
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Kevin Patel", "title": "Director"},
            # 7. Ambiguous multi-person namesake ("John Q Public") -> HELD in review_queue, NEVER auto-linked!
            {"filing_id": "20240001", "ein": "123456789", "person_name": "John Q Public", "title": "Director", "xpath": "/Return/IRS990/PartVII[9]"},
            # 8. Daniel Anderl FJC judge AND dual legislator/FJC judge -> STRICTLY EXCLUDED!
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Thomas Edward Harlan", "title": "Trustee"},
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Miriam Anne Caldwell", "title": "Trustee"},
            # 9. Clinician and internal_evidence_only person -> STRICTLY EXCLUDED!
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Rachel Marie Gomez", "title": "Director"},
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Owen Patrick Hayes", "title": "Director"},
            # 10. Internal-only org -> STRICTLY EXCLUDED!
            {"filing_id": "20240005", "ein": "333333333", "person_name": "Diana Michelle Mercer", "title": "Director"},
        ],
    )

    officers_pin = _pin_parquet(tmp_path / "pins", "irs990_officers.parquet", officers, system="irs990_officers")
    filings_pin = _pin_parquet(tmp_path / "pins", "irs990_filings.parquet", filings, system="irs990_filings")

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"irs990-officers": officers_pin, "irs990-filings": filings_pin},
    )
    out = Irs990Part7Connector().extract(ctx)

    # Validate exact Arrow schemas on ALL 5 output tables.
    for attr, schema in CONNECTOR_SCHEMAS.items():
        validate_arrow_table_schema(getattr(out, attr), schema, label=f"irs990_part7.{attr}")

    # ZERO local-volunteer person mints!
    assert out.entity_obs.num_rows == 0
    assert out.id_claim.num_rows == 0
    assert out.label_claim.num_rows == 0

    rels = out.rel_claim.to_pylist()
    # Expected 4 episodes: 2 islands for Diana Mercer (2019..2021, 2023..2024) + 1 for Samuel Ortiz + 1 for Grace Chen.
    assert len(rels) == 4
    mercer_eps = sorted(
        [r for r in rels if r["subject_identifier"] == "M000201"],
        key=lambda r: r["valid_from"],
    )
    assert len(mercer_eps) == 2
    assert mercer_eps[0]["valid_from"] == date(2019, 1, 1)
    assert mercer_eps[0]["valid_through"] == date(2021, 12, 31)
    assert mercer_eps[0]["observation_count"] == 3
    assert mercer_eps[0]["validity_basis"] == "tax_year"
    assert "director: Board Chair" in mercer_eps[0]["role_detail"]
    assert "trustee: Trustee" in mercer_eps[0]["role_detail"]
    loc0 = json.loads(mercer_eps[0]["evidence_locator"].split("#", 1)[1])
    assert loc0["filing_id"] == "20220001"
    assert loc0["source_xpath"] == "/Return/IRS990/PartVII[3]"
    assert loc0["years"] == [2019, 2021]

    assert mercer_eps[1]["valid_from"] == date(2023, 1, 1)
    assert mercer_eps[1]["valid_through"] == date(2024, 12, 31)
    assert mercer_eps[1]["observation_count"] == 2
    assert mercer_eps[1]["role_detail"] == "officer: President"
    loc1 = json.loads(mercer_eps[1]["evidence_locator"].split("#", 1)[1])
    assert loc1["filing_id"] == "20250001"
    assert loc1["source_xpath"] == "/Return/IRS990/PartVII[5]"
    assert loc1["years"] == [2023, 2024]

    # Verify Samuel Ortiz and Grace Chen landed, and NO judge/clinician/bare/ambiguous/volunteer landed.
    subj_ids = {r["subject_identifier"] for r in rels}
    assert subj_ids == {"M000201", "800001", "1111111111111111"}
    assert all(r["relationship_type"] == IRS990_PART7_REL_TYPE for r in rels)
    assert all(r["asserted_by"] == IRS990_PART7_ASSERTER for r in rels)
    assert all("250000" not in str(r) and "1000000" not in str(r) for r in rels)

    # Ambiguous multi-person namesake MUST route to review_queue (disposition="held")!
    jq = out.judgement_or_queue.to_pylist()
    assert len(jq) == 1
    assert jq[0]["record_kind"] == "review_queue"
    assert jq[0]["category"] == IRS990_PART7_NAMESAKE_CATEGORY
    assert jq[0]["ruling"] == IRS990_PART7_NAMESAKE_RULING
    assert jq[0]["disposition"] == "held"
    assert "John Q Public" in jq[0]["rationale_or_detail"]


def test_irs990_part7_hard_episode_safety_cap(tmp_path: Path) -> None:
    base_tables = _write_base_tables(tmp_path / "base")
    filings, officers = _make_990_tables(
        filings_rows=[
            {"filing_id": "20200001", "ein": "123456789", "org_name": "Civic Policy Institute Inc", "tax_year": 2019},
            {"filing_id": "20220001", "ein": "123456789", "org_name": "Civic Policy Institute Inc", "tax_year": 2021},
            {"filing_id": "20240001", "ein": "123456789", "org_name": "Civic Policy Institute Inc", "tax_year": 2023},
        ],
        officers_rows=[
            {"filing_id": "20200001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "Director"},
            {"filing_id": "20220001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "Director"},
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "Director"},
        ],
    )
    officers_pin = _pin_parquet(tmp_path / "pins", "irs990_officers.parquet", officers, system="irs990_officers")
    filings_pin = _pin_parquet(tmp_path / "pins", "irs990_filings.parquet", filings, system="irs990_filings")
    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"irs990-officers": officers_pin, "irs990-filings": filings_pin},
    )
    # 3 non-contiguous tax years -> 3 episodes -> exceeds max_episodes=2!
    with pytest.raises(Irs990EpisodeBudgetExceededError, match="exceeds hard safety cap"):
        Irs990Part7Connector(max_episodes=2).extract(ctx)


def test_irs990_part7_glob_safe_and_hive_partitioned_directory(tmp_path: Path) -> None:
    base_tables = _write_base_tables(tmp_path / "base[glob?]")
    filings, officers = _make_990_tables(
        filings_rows=[
            {"filing_id": "20240001", "ein": "123456789", "org_name": "Civic Policy Institute Inc", "tax_year": 2023},
        ],
        officers_rows=[
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "Director"},
        ],
    )
    # Write Hive-partitioned directory inside a path with glob metacharacters!
    off_dir = tmp_path / "part[1]" / "irs990_officers" / "submission_year=2024"
    off_dir.mkdir(parents=True)
    pq.write_table(officers, off_dir / "part-0.parquet")
    off_pin = ConnectorInputPin(
        system="irs990_officers",
        provenance="catalog",
        path=off_dir.parent,
        sha256="b" * 64,
        observed_at="2026-12-23T00:00:00Z",
        scope="Hive-partitioned officers dir",
    )
    filings_pin = _pin_parquet(tmp_path / "part[1]", "irs990_filings?v1.parquet", filings, system="irs990_filings")

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"irs990-officers": off_pin, "irs990-filings": filings_pin},
    )
    out = Irs990Part7Connector().extract(ctx)
    assert out.rel_claim.num_rows == 1

    # Statutory wall rejects contribution table pin!
    bad_pin = _pin_parquet(tmp_path / "bad", "fec_receipts_2024.parquet", officers, system="fec_receipts")
    bad_ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"irs990-officers": bad_pin, "irs990-filings": filings_pin},
    )
    with pytest.raises(StatutoryWallViolationError):
        Irs990Part7Connector().extract(bad_ctx)
