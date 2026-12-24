"""Unit and Stage 4 connector_engine integration tests for Wave 2B IRS Form 990 Part VII (`connectors/irs990_part7.py`)."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from ddk.catalog import build_catalog as ddk_build_catalog

from spicyentities import connector_engine, connector_spec, guards, rulings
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
    parse_part7_person_name,
)
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.names import normalize_name
from spicyentities.rulings import PUBLIC_FEDERAL_RECORDS, Ruling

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


def _apply_stream_2b_registry_patch(monkeypatch: pytest.MonkeyPatch) -> None:
    """Apply stream_2b.json's declarative guards + rulings additions for pre-2-INT engine tests."""
    frag = _load_stream_2b_fragment()
    patched_rel_types = dict(guards.RELATIONSHIP_TYPES)
    for rtype, spec in frag["guards_py"]["relationship_types_add"].items():
        patched_rel_types[rtype] = (tuple(spec["subjects"]), tuple(spec["objects"]))
    patched_asserters = {
        **guards.RELATIONSHIP_ASSERTERS,
        **frag["guards_py"]["relationship_asserters_add"],
    }
    patched_aud = {
        **guards.RELATIONSHIP_AUDIENCE_RULES,
        **{
            k: PUBLIC_FEDERAL_RECORDS
            for k in frag["guards_py"]["relationship_audience_rules_add"]
        },
    }
    patched_rulings = dict(rulings.RULINGS)
    for rid, spec in frag["rulings_py"]["rulings_add"].items():
        patched_rulings[rid] = Ruling(spec["section"], spec["disposition"], spec["text"])

    for mod in (guards, connector_spec, connector_engine):
        monkeypatch.setattr(mod, "RELATIONSHIP_TYPES", patched_rel_types)
        monkeypatch.setattr(mod, "RELATIONSHIP_ASSERTERS", patched_asserters)
    monkeypatch.setattr(guards, "RELATIONSHIP_AUDIENCE_RULES", patched_aud)
    monkeypatch.setattr(connector_engine, "RELATIONSHIP_AUDIENCE_RULES", patched_aud)
    monkeypatch.setattr(rulings, "RULINGS", patched_rulings)
    monkeypatch.setattr(connector_engine, "RULINGS", patched_rulings)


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
                "org:civic_inst",   # Multi-EIN org (unique EINs 123456789 AND 123456788 -> P1-1 test!)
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
                "legislator",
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
                # Orgs primary anchors + EINs (civic_inst holds TWO unique EINs for P1-1 test!)
                "organization", "organization", "organization",
                "organization", "organization", "organization", "organization",
                "organization", "organization", "organization", "organization",
                # People primary anchors + dual FJC secondary
                "person", "person", "person", "person", "person",
                "person", "person", "person", "person", "person", "person",
            ],
            "source_system": [
                "sam", "ein", "ein",
                "sam", "ein", "sam", "ein",
                "sam", "ein", "sam", "ein",
                "bioguide", "lda_lobbyist", "ct_witness_appearance", "fec_candidate", "bioguide",
                "lda_lobbyist", "fjc", "bioguide", "fjc", "nppes", "ct_witness_appearance",
            ],
            "source_identifier": [
                "AAA111111111", "123456789", "123456788",
                "BBB222222222", "999999999", "CCC333333333", "999999999",
                "DDD444444444", "222222222", "EEE555555555", "333333333",
                "M000201", "800001", "1111111111111111", "H0CA01001", "P000301",
                "800002", "1390001", "C000401", "1390002", "1234567893", "2222222222222222",
            ],
            "person_id": [
                None, None, None, None, None, None, None, None, None, None, None,
                "person:leg_1", "person:lob_state", "person:wit_org", "person:bare_only", "person:ambig_1",
                "person:ambig_2", "person:judge_fjc", "person:dual_judge", "person:dual_judge",
                "person:clinician", "person:internal_p",
            ],
            "org_id": [
                "org:civic_inst", "org:civic_inst", "org:civic_inst",
                "org:shared_a", "org:shared_a", "org:shared_b", "org:shared_b",
                "org:state_npo", "org:state_npo", "org:priv_npo", "org:priv_npo",
                None, None, None, None, None, None, None, None, None, None, None,
            ],
            "is_primary": [
                True, False, False,
                True, False, True, False,
                True, False, True, False,
                True, True, True, True, True, True, True, True, False, True, True,
            ],
            "valid_from": [None] * 22,
            "valid_through": [None] * 22,
            "audience": [
                "publishable", "publishable", "publishable",
                "publishable", "publishable", "publishable", "publishable",
                "publishable", "publishable", "internal_evidence_only", "internal_evidence_only",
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
                "revenue_usd": 1_000_000,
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
                "compensation_usd": r.get("comp", 250_000),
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


def test_irs990_part7_spec_credentials_and_stream_2b_manifest() -> None:
    conn = Irs990Part7Connector()
    assert isinstance(conn, ConnectorSpec)
    assert conn.max_episodes == MAX_IRS990_PART7_EPISODES == 350_000
    assert classify_part7_title("President & CEO") == "officer: President & CEO"
    assert classify_part7_title("Board Chair") == "director: Board Chair"
    assert classify_part7_title("Trustee") == "trustee: Trustee"

    # P2: Trailing credential suffixes (MBA, CFA, CPA, DO, Ph.D.) parsed cleanly without dropping middle initial 'D'!
    for raw in ("Diana Michelle Mercer, MBA", "Diana Michelle Mercer, CFA", "Diana Michelle Mercer, DO"):
        p = parse_part7_person_name(raw)
        assert p is not None and (p.first, p.middle, p.last) == ("diana", "michelle", "mercer")
    p_mid_d = parse_part7_person_name("Samuel D. Ortiz")
    assert p_mid_d is not None and p_mid_d.middle == "d"

    frag = _load_stream_2b_fragment()
    assert IRS990_PART7_REL_TYPE in frag["guards_py"]["relationship_types_add"]
    assert "fjc" not in frag["guards_py"]["relationship_types_add"][IRS990_PART7_REL_TYPE]["subjects"]
    assert frag["guards_py"]["relationship_asserters_add"][IRS990_PART7_ASSERTER] == "irs990_officers"
    assert IRS990_PART7_NAMESAKE_RULING in frag["rulings_py"]["rulings_add"]


def test_irs990_part7_gaps_and_islands_multi_ein_hyphen_ein_and_privacy_walls(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _apply_stream_2b_registry_patch(monkeypatch)
    base_tables = _write_base_tables(tmp_path / "base")

    filings, officers = _make_990_tables(
        filings_rows=[
            # P1-4: Hyphenated EIN `12-3456789` matches normalized `123456789`!
            {"filing_id": "20200001", "ein": "12-3456789", "org_name": "Civic Policy Institute Incorporated", "tax_year": 2019},
            {"filing_id": "20210001", "ein": "123456789", "org_name": "Civic Policy Institute Inc", "tax_year": 2020},
            # P1-1: Multi-EIN org (`123456788` AND `123456789` BOTH belong to org:civic_inst in tax_year=2020!)
            # MUST collapse into ONE row per tax_year (zero duplicate relationship_id!) and preserve BOTH roles!
            {"filing_id": "20210002", "ein": "123456788", "org_name": "Civic Policy Institute Inc", "tax_year": 2020},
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
            # 1. Corroborated full-middle legislator: 2019..2021 (island 1, incl. multi-EIN 2020) + 2023..2024 (island 2)
            {"filing_id": "20200001", "ein": "12-3456789", "person_name": "Diana Michelle Mercer, Ph.D.", "title": "Board Chair", "xpath": "/Return/IRS990/PartVII[1]"},
            {"filing_id": "20210001", "ein": "123456789", "person_name": "Diana Michelle Mercer, MBA", "title": "Board Chair", "xpath": "/Return/IRS990/PartVII[2]"},
            {"filing_id": "20210002", "ein": "123456788", "person_name": "Diana Michelle Mercer", "title": "Treasurer", "xpath": "/Return/IRS990/PartVII[2b]", "ordinal": 2},
            {"filing_id": "20220001", "ein": "123456789", "person_name": "Mercer, Diana Michelle", "title": "Trustee", "xpath": "/Return/IRS990/PartVII[3]"},
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "President", "xpath": "/Return/IRS990/PartVII[4]"},
            {"filing_id": "20250001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "President", "xpath": "/Return/IRS990/PartVII[5]"},
            {"filing_id": "20250002", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "Director"},
            {"filing_id": "20250003", "ein": "999999999", "person_name": "Diana Michelle Mercer", "title": "Director"},
            # 2. Middle-initial + NY state tie lobbyist
            {"filing_id": "20240004", "ein": "222222222", "person_name": "Samuel R Ortiz", "title": "Treasurer"},
            # 3. Org-tie corroborated hearing witness
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Grace Chen", "title": "Director"},
            # 4. Private local-nonprofit volunteer -> ZERO mint, ZERO edge!
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Local Volunteer Bob", "title": "Volunteer Secretary"},
            # 5. Corporate management company (`business_name` set) -> excluded!
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "business_name": "Civic Mgmt LLC", "title": "Manager"},
            # 6. Bare name-only federal_candidate -> dropped silently!
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Kevin Patel", "title": "Director"},
            # 7. Ambiguous multi-person namesake -> HELD with right=None (P1-2)!
            {"filing_id": "20240001", "ein": "123456789", "person_name": "John Q Public", "title": "Director", "xpath": "/Return/IRS990/PartVII[9]"},
            # 8. Daniel Anderl FJC judge AND dual legislator/FJC judge -> STRICTLY EXCLUDED!
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Thomas Edward Harlan", "title": "Trustee"},
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Miriam Anne Caldwell", "title": "Trustee"},
            # 9. Clinician and internal_evidence_only person -> STRICTLY EXCLUDED!
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Rachel Marie Gomez", "title": "Director"},
            {"filing_id": "20240001", "ein": "123456789", "person_name": "Owen Patrick Hayes", "title": "Director"},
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
    conn = Irs990Part7Connector()
    out = conn.extract(ctx)

    for attr, schema in CONNECTOR_SCHEMAS.items():
        validate_arrow_table_schema(getattr(out, attr), schema, label=f"irs990_part7.{attr}")

    # Full DuckDB contract & statutory Layer 1/2 check!
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset({officers_pin.sha256, filings_pin.sha256}),
        allow_tier2_mint=True,
    )

    assert out.entity_obs.num_rows == 0
    assert out.id_claim.num_rows == 0
    assert out.label_claim.num_rows == 0

    rels = out.rel_claim.to_pylist()
    assert len(rels) == 4
    mercer_eps = sorted(
        [r for r in rels if r["subject_identifier"] == "M000201"],
        key=lambda r: r["valid_from"],
    )
    # P1-1: Multi-EIN 2020 collapsed cleanly into the SAME 2019..2021 island with observation_count=4
    # and ALL distinct roles preserved (Board Chair + Treasurer + Trustee)!
    assert len(mercer_eps) == 2
    assert mercer_eps[0]["valid_from"] == date(2019, 1, 1)
    assert mercer_eps[0]["valid_through"] == date(2021, 12, 31)
    assert mercer_eps[0]["observation_count"] == 4
    assert mercer_eps[0]["validity_basis"] == "tax_year"
    assert "director: Board Chair" in mercer_eps[0]["role_detail"]
    assert "officer: Treasurer" in mercer_eps[0]["role_detail"]
    assert "trustee: Trustee" in mercer_eps[0]["role_detail"]
    loc0 = json.loads(mercer_eps[0]["evidence_locator"].split("#", 1)[1])
    assert loc0["filing_id"] == "20220001"
    assert loc0["source_xpath"] == "/Return/IRS990/PartVII[3]"
    assert loc0["years"] == [2019, 2021]

    assert mercer_eps[1]["valid_from"] == date(2023, 1, 1)
    assert mercer_eps[1]["valid_through"] == date(2024, 12, 31)
    assert mercer_eps[1]["observation_count"] == 2
    assert mercer_eps[1]["role_detail"] == "officer: President"

    subj_ids = {r["subject_identifier"] for r in rels}
    assert subj_ids == {"M000201", "800001", "1111111111111111"}
    assert all("250000" not in str(r) and "1000000" not in str(r) for r in rels)

    # P1-2: Ambiguous namesake MUST have right_source_system=None, right_source_identifier=None!
    jq = out.judgement_or_queue.to_pylist()
    assert len(jq) == 1
    assert jq[0]["record_kind"] == "review_queue"
    assert jq[0]["left_source_system"] == "person_mention"
    assert jq[0]["right_source_system"] is None
    assert jq[0]["right_source_identifier"] is None
    assert jq[0]["category"] == IRS990_PART7_NAMESAKE_CATEGORY
    assert jq[0]["ruling"] == IRS990_PART7_NAMESAKE_RULING
    assert jq[0]["disposition"] == "held"
    assert "John Q Public" in jq[0]["rationale_or_detail"]


def test_irs990_part7_dynamic_tax_year_bound_and_hard_episode_safety_cap(tmp_path: Path) -> None:
    base_tables = _write_base_tables(tmp_path / "base")
    filings, officers = _make_990_tables(
        filings_rows=[
            {"filing_id": "20200001", "ein": "123456789", "org_name": "Civic Policy Institute Inc", "tax_year": 2019},
            {"filing_id": "20220001", "ein": "123456789", "org_name": "Civic Policy Institute Inc", "tax_year": 2021},
            {"filing_id": "20280001", "ein": "123456789", "org_name": "Civic Policy Institute Inc", "tax_year": 2027},
            {"filing_id": "20350001", "ein": "123456789", "org_name": "Civic Policy Institute Inc", "tax_year": 2035},
        ],
        officers_rows=[
            {"filing_id": "20200001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "Director"},
            {"filing_id": "20220001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "Director"},
            {"filing_id": "20280001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "Director"},
            {"filing_id": "20350001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "Director"},
        ],
    )
    officers_pin = _pin_parquet(tmp_path / "pins", "irs990_officers.parquet", officers, system="irs990_officers")
    filings_pin = _pin_parquet(tmp_path / "pins", "irs990_filings.parquet", filings, system="irs990_filings")

    # P1-4: With as_of=2028-06-01, dynamic upper bound is 2029 -> accepts 2027, drops 2035 (3 episodes total)!
    ctx_2028 = ConnectorContext(
        as_of=date(2028, 6, 1),
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={"irs990-officers": officers_pin, "irs990-filings": filings_pin},
    )
    out = Irs990Part7Connector().extract(ctx_2028)
    assert out.rel_claim.num_rows == 3
    with pytest.raises(Irs990EpisodeBudgetExceededError, match="exceeds hard safety cap"):
        Irs990Part7Connector(max_episodes=2).extract(ctx_2028)


def test_irs990_part7_concrete_partition_file_pins_refuses_directory_pin(tmp_path: Path) -> None:
    """P0-4: Multi-partition runs use real digest-verified concrete file pins; raw directory pins FAIL CLOSED!"""
    base_tables = _write_base_tables(tmp_path / "base[glob?]")
    f2023, o2023 = _make_990_tables(
        filings_rows=[{"filing_id": "20240001", "ein": "123456789", "org_name": "Civic Policy Institute Inc", "tax_year": 2023}],
        officers_rows=[{"filing_id": "20240001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "Director"}],
    )
    f2024, o2024 = _make_990_tables(
        filings_rows=[{"filing_id": "20250001", "ein": "123456789", "org_name": "Civic Policy Institute Inc", "tax_year": 2024}],
        officers_rows=[{"filing_id": "20250001", "ein": "123456789", "person_name": "Diana Michelle Mercer", "title": "President"}],
    )
    o_pin_23 = _pin_parquet(tmp_path / "part[1]/submission_year=2024", "part-0?a.parquet", o2023, system="irs990_officers")
    o_pin_24 = _pin_parquet(tmp_path / "part[1]/submission_year=2025", "part-0?b.parquet", o2024, system="irs990_officers")
    f_pin_23 = _pin_parquet(tmp_path / "part[1]/filings_2024", "filings?23.parquet", f2023, system="irs990_filings")
    f_pin_24 = _pin_parquet(tmp_path / "part[1]/filings_2025", "filings?24.parquet", f2024, system="irs990_filings")

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables=base_tables,
        scratch_dir=tmp_path / "scratch",
        input_pins={
            "irs990-officers:2024": o_pin_23,
            "irs990-officers:2025": o_pin_24,
            "irs990-filings:2024": f_pin_23,
            "irs990-filings:2025": f_pin_24,
        },
    )
    out = Irs990Part7Connector().extract(ctx)
    # Contiguous 2023 + 2024 across two concrete partition file pins collapse into ONE episode!
    assert out.rel_claim.num_rows == 1
    assert out.rel_claim.to_pylist()[0]["observation_count"] == 2
    assert len(out.source_pins) == 4
    assert all(Path(p.path).is_file() for p in out.source_pins)

    # Raw directory pin MUST fail closed via verify_input_pin()!
    dir_pin = ConnectorInputPin(
        system="irs990_officers",
        provenance="catalog",
        path=o_pin_23.path.parent,
        sha256="b" * 64,
        observed_at="2026-12-23T00:00:00Z",
        scope="Unverified dir pin must fail",
    )
    with pytest.raises(ValueError, match="pinned file missing"):
        Irs990Part7Connector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables=base_tables,
                scratch_dir=tmp_path / "scratch",
                input_pins={"irs990-officers": dir_pin, "irs990-filings": f_pin_23},
            )
        )

    # Statutory wall rejects contribution table pin!
    bad_pin = _pin_parquet(tmp_path / "bad", "fec_receipts_2024.parquet", o2023, system="fec_receipts")
    with pytest.raises(StatutoryWallViolationError):
        Irs990Part7Connector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables=base_tables,
                scratch_dir=tmp_path / "scratch",
                input_pins={"irs990-officers": bad_pin, "irs990-filings": f_pin_23},
            )
        )


def test_irs990_part7_full_stage4_connector_engine_integration(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """End-to-end Stage 1-4 connector_engine.run_connectors() verification for Irs990Part7Connector."""
    _apply_stream_2b_registry_patch(monkeypatch)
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

    # Attach a unique EIN `555123456` onto publishable fixture org `org:14ceee2032e782b8`
    # ("Example Public Holdings Inc.", `sec:0000999901`) in a test-local copy of entity-identifiers.
    orig_ids = pq.read_table(base.tables["linked/entity-identifiers"])
    extra_id = pa.Table.from_pylist(
        [{
            "entity_kind": "organization",
            "source_system": "ein",
            "source_identifier": "555123456",
            "person_id": None,
            "org_id": "org:14ceee2032e782b8",
            "is_primary": False,
            "valid_from": None,
            "valid_through": None,
            "audience": "publishable",
        }],
        schema=orig_ids.schema,
    )
    enriched_ids_path = root / "enriched_entity_identifiers.parquet"
    pq.write_table(pa.concat_tables([orig_ids, extra_id]), enriched_ids_path)
    test_base = replace(base, tables={**base.tables, "linked/entity-identifiers": enriched_ids_path})

    # Target real publishable fixture person: Jordan Fixture Witness (`lda_lobbyist:99000001`).
    filings, officers = _make_990_tables(
        filings_rows=[
            {"filing_id": "20240010", "ein": "555123456", "org_name": "Example Public Holdings Inc.", "tax_year": 2023},
            {"filing_id": "20250010", "ein": "555123456", "org_name": "Example Public Holdings Inc.", "tax_year": 2024},
        ],
        officers_rows=[
            {"filing_id": "20240010", "ein": "555123456", "person_name": "Jordan Fixture Witness", "title": "Board Chair"},
            {"filing_id": "20250010", "ein": "555123456", "person_name": "Jordan Fixture Witness", "title": "President"},
        ],
    )
    o_pin = _pin_parquet(root / "pins", "irs990_officers.parquet", officers, system="irs990_officers")
    f_pin = _pin_parquet(root / "pins", "irs990_filings.parquet", filings, system="irs990_filings")

    conn = Irs990Part7Connector(input_pins={"irs990-officers": o_pin, "irs990-filings": f_pin})
    build_res = run_connectors(
        test_base,
        [conn],
        output_dir=root / "engine-out",
        ledger=ledger_tail,
        options=EngineOptions(as_of=AS_OF, run_precision_gate=False),
    )

    con = duckdb.connect(":memory:")
    try:
        con.register("rel", con.read_parquet(str(build_res.tables_dir / "linked/entity-relationships.parquet")))
        rows = con.execute(
            "SELECT subject_system, subject_identifier, object_system, object_identifier, "
            "observation_count, validity_basis, audience FROM rel WHERE relationship_type = ?",
            [IRS990_PART7_REL_TYPE],
        ).fetchall()
        assert rows == [("lda_lobbyist", "99000001", "sec", "0000999901", 2, "tax_year", "publishable")]
    finally:
        con.close()


def test_j0_2_irs990_part7_bmf_tier2_unlock_and_negative_controls(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """J0-2: Unlock Part VII nonprofit_officer_or_director_of across IRS EO BMF nonprofits while
    preserving ZERO person minting, Daniel Anderl judicial exclusion, and namesake/bare-EIN guards."""
    _apply_stream_2b_registry_patch(monkeypatch)
    ext_sys = {**guards.SYSTEM_DEFINITIONS, "irs_eo_bmf": None}
    ext_kinds = {**guards.SYSTEM_KINDS, "irs_eo_bmf": "organization"}
    ext_grammars = {**guards.LOCAL_GRAMMARS, "irs_eo_bmf": r"^[0-9]{9}$"}
    ext_rels = dict(guards.RELATIONSHIP_TYPES)
    subjs, objs = ext_rels[IRS990_PART7_REL_TYPE]
    ext_rels[IRS990_PART7_REL_TYPE] = (subjs, (*objs, "irs_eo_bmf"))
    for mod in (guards, connector_spec, connector_engine):
        if hasattr(mod, "SYSTEM_DEFINITIONS"):
            monkeypatch.setattr(mod, "SYSTEM_DEFINITIONS", ext_sys)
        if hasattr(mod, "SYSTEM_KINDS"):
            monkeypatch.setattr(mod, "SYSTEM_KINDS", ext_kinds)
        if hasattr(mod, "LOCAL_GRAMMARS"):
            monkeypatch.setattr(mod, "LOCAL_GRAMMARS", ext_grammars)
        if hasattr(mod, "RELATIONSHIP_TYPES"):
            monkeypatch.setattr(mod, "RELATIONSHIP_TYPES", ext_rels)

    base_tables = _write_base_tables(tmp_path / "base")
    bmf_path = tmp_path / "base/irs-exempt-organizations-ref.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "ein": "412345678",
                    "organization_name": "EMPIRE PUBLIC ARTS FOUNDATION",
                    "state": "NY",
                },
                {
                    # Planted negative: synthetic fixture EIN -> MUST NOT mint or link!
                    "ein": "999999902",
                    "organization_name": "EXAMPLE MEDICAL ASSOCIATION",
                    "state": "NY",
                },
                {
                    # Planted negative: unused BMF org -> NEVER minted!
                    "ein": "419999999",
                    "organization_name": "UNUSED BMF CHARITY",
                    "state": "CA",
                },
            ]
        ),
        bmf_path,
    )
    base_tables["source/irs-exempt-organizations-ref"] = bmf_path

    filings, officers = _make_990_tables(
        filings_rows=[
            {"filing_id": "BMF-2023", "ein": "412345678", "org_name": "Empire Public Arts Foundation", "tax_year": 2023},
            {"filing_id": "BMF-2024", "ein": "412345678", "org_name": "Empire Public Arts Foundation", "tax_year": 2024},
            # Planted negative: bare EIN with completely wrong org name -> MUST reject!
            {"filing_id": "BMF-WRONG", "ein": "412345678", "org_name": "Unrelated Bogus Shell LLC", "tax_year": 2024},
            # Planted negative: synthetic fixture EIN -> MUST reject!
            {"filing_id": "BMF-SYNTH", "ein": "999999902", "org_name": "Example Medical Association", "tax_year": 2024},
        ],
        officers_rows=[
            # 1) Full-middle legislator corroborated across 2 contiguous years -> 1 episode!
            {"filing_id": "BMF-2023", "ein": "412345678", "person_name": "Diana Michelle Mercer", "title": "Board Chair"},
            {"filing_id": "BMF-2024", "ein": "412345678", "person_name": "Diana Michelle Mercer", "title": "Trustee"},
            # 2) Middle-initial + BMF NY state tie lobbyist -> unlocked via BMF state!
            {"filing_id": "BMF-2024", "ein": "412345678", "person_name": "Samuel R Ortiz", "title": "Treasurer"},
            # 3) Planted negative: private local volunteer -> ZERO person mint, ZERO edge!
            {"filing_id": "BMF-2024", "ein": "412345678", "person_name": "Private Local Volunteer", "title": "Secretary"},
            # 4) Planted negative: Daniel Anderl judicial profiles -> STRICTLY EXCLUDED!
            {"filing_id": "BMF-2024", "ein": "412345678", "person_name": "Thomas Edward Harlan", "title": "Director"},
            {"filing_id": "BMF-2024", "ein": "412345678", "person_name": "Miriam Anne Caldwell", "title": "Director"},
            # 5) Planted negative: bare first+last name without corroboration -> DROPPED!
            {"filing_id": "BMF-2024", "ein": "412345678", "person_name": "Kevin Patel", "title": "Director"},
            # 6) Planted negative: ambiguous namesake -> HELD in review_queue (right=None)!
            {"filing_id": "BMF-2024", "ein": "412345678", "person_name": "John Q Public", "title": "Director"},
            # 7) Planted negatives on wrong-name & synthetic-EIN filings -> REJECTED!
            {"filing_id": "BMF-WRONG", "ein": "412345678", "person_name": "Diana Michelle Mercer", "title": "President"},
            {"filing_id": "BMF-SYNTH", "ein": "999999902", "person_name": "Diana Michelle Mercer", "title": "President"},
        ],
    )
    o_pin = _pin_parquet(tmp_path / "pins_bmf", "officers.parquet", officers, system="irs990_officers")
    f_pin = _pin_parquet(tmp_path / "pins_bmf", "filings.parquet", filings, system="irs990_filings")

    conn = Irs990Part7Connector()
    assert "irs_eo_bmf" in conn.identifier_systems
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch_bmf",
            allow_tier2_mint=True,
            input_pins={"irs990-officers": o_pin, "irs990-filings": f_pin},
        )
    )
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset({o_pin.sha256, f_pin.sha256}),
        allow_tier2_mint=True,
    )

    # ZERO person minting! ONLY the 1 participating BMF organization minted as Tier-2 irs_eo_bmf!
    obs = out.entity_obs.to_pylist()
    assert len(obs) == 1
    assert obs[0]["entity_kind"] == "organization"
    assert obs[0]["anchor_system"] == "irs_eo_bmf"
    assert obs[0]["anchor_identifier"] == "412345678"
    assert obs[0]["role_or_kind"] == "irs_exempt_organization"
    assert obs[0]["mint_tier"] == "tier2_ref"
    assert obs[0]["source_sha256"] == o_pin.sha256

    claims = out.id_claim.to_pylist()
    assert len(claims) == 1
    assert claims[0]["source_system"] == "ein" and claims[0]["is_primary"] is False

    rels = out.rel_claim.to_pylist()
    assert {(r["subject_identifier"], r["object_system"], r["object_identifier"], r["observation_count"]) for r in rels} == {
        ("M000201", "irs_eo_bmf", "412345678", 2),
        ("800001", "irs_eo_bmf", "412345678", 1),
    }
    # Namesake held cleanly with right=None!
    jq = out.judgement_or_queue.to_pylist()
    assert len(jq) == 1 and jq[0]["right_source_system"] is None and "John Q Public" in jq[0]["rationale_or_detail"]
