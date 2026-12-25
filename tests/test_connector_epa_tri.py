"""Unit & engine validation tests for Wave 3D EPA TRI connector (connectors/epa_tri.py)."""

from __future__ import annotations

from datetime import date
from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
)
from spicyentities.connectors.epa_tri import EpaTriConnector
from tests.test_connector_cisa_gov import (
    _assert_no_open_held_collision,
    _patch_stream_3d_registries,
)

AS_OF = date(2026, 12, 23)


def _write_pin(
    path: Path, table: pa.Table, system: str, *, source_url: str | None = None
) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)
    return ConnectorInputPin(
        system=system,
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-23T12:00:00Z",
        scope=f"test:{system}",
        source_url=source_url,
    )


def _write_base_parents(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "org_id": "org:sec0000000000001",
                    "canonical_name": "Acme Chemical Corporation",
                    "org_kind": "sec_registrant",
                    "parent_org_id": None,
                    "state": "TX",
                    "country": "US",
                    "status": "active",
                    "audience": "publishable",
                },
                {
                    "org_id": "org:sam0000000000002",
                    "canonical_name": "Midland Holdings Inc",
                    "org_kind": "sam_entity",
                    "parent_org_id": None,
                    "state": "DE",
                    "country": "US",
                    "status": "active",
                    "audience": "publishable",
                },
            ]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "entity_kind": "organization",
                    "source_system": "sec",
                    "source_identifier": "0000012345",
                    "person_id": None,
                    "org_id": "org:sec0000000000001",
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
                {
                    "entity_kind": "organization",
                    "source_system": "sam",
                    "source_identifier": "YLQMY5SGNE55",
                    "person_id": None,
                    "org_id": "org:sam0000000000002",
                    "is_primary": True,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": "publishable",
                },
            ]
        ),
        ids_p,
    )
    sam_ref_p = base_dir / "sam-entities-ref.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"uei": "YLQMY5SGNE55", "duns": "001316561"},
            ]
        ),
        sam_ref_p,
    )
    return {
        "linked/organizations": orgs_p,
        "linked/entity-identifiers": ids_p,
        "source/sam-entities-ref": sam_ref_p,
    }


def test_epa_tri_connector_corroborated_parents_tier2_only_and_duckdb_validator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _patch_stream_3d_registries(monkeypatch)
    conn = EpaTriConnector()
    assert isinstance(conn, ConnectorSpec)

    data_dir = tmp_path / "epa[tri]?2024"
    fac_pin = _write_pin(
        data_dir / "epa_tri_facilities.parquet",
        pa.Table.from_pylist(
            [
                # State-corroborated SEC parent spanning 2023-2024 -> collapses into 1 edge!
                {
                    "facility_year_id": "2023:77536DXNLL2401S",
                    "reporting_year": 2023,
                    "tri_facility_id": "77536DXNLL2401S",
                    "frs_id": "110000350174",
                    "frs_status": "valid",
                    "facility_name": "DEER PARK CHEMICAL PLANT",
                    "city": "DEER PARK",
                    "county": "HARRIS",
                    "state": "TX",
                    "zip5": "77536",
                    "naics_primary": "325199",
                    "industry_sector": "Chemicals",
                    "parent_company_name": "ACME CHEMICAL CORP",
                    "standardized_parent_company_name": "ACME CHEMICAL CORPORATION",
                    "parent_company_db_num": None,
                    "source_locator_json": "{}",
                },
                {
                    "facility_year_id": "2024:77536DXNLL2401S",
                    "reporting_year": 2024,
                    "tri_facility_id": "77536DXNLL2401S",
                    "frs_id": "110000350174",
                    "frs_status": "valid",
                    "facility_name": "DEER PARK CHEMICAL PLANT",
                    "city": "DEER PARK",
                    "county": "HARRIS",
                    "state": "TX",
                    "zip5": "77536",
                    "naics_primary": "325199",
                    "industry_sector": "Chemicals",
                    "parent_company_name": "ACME CHEMICAL CORP",
                    "standardized_parent_company_name": "ACME CHEMICAL CORPORATION",
                    "parent_company_db_num": None,
                    "source_locator_json": "{}",
                },
                # DUNS-corroborated SAM parent (facility in MI, parent HQ in DE, valid 9-digit DUNS present!)
                {
                    "facility_year_id": "2024:48640THDWCEASTH",
                    "reporting_year": 2024,
                    "tri_facility_id": "48640THDWCEASTH",
                    "frs_id": "110070492183",
                    "frs_status": "valid",
                    "facility_name": "MIDLAND OPERATIONS",
                    "city": "MIDLAND",
                    "county": "MIDLAND",
                    "state": "MI",
                    "zip5": "48640",
                    "naics_primary": "325199",
                    "industry_sector": "Chemicals",
                    "parent_company_name": "MIDLAND HOLDINGS INC",
                    "standardized_parent_company_name": "MIDLAND HOLDINGS INC",
                    "parent_company_db_num": "001316561",
                    "source_locator_json": "{}",
                },
                # Finding 6 reproducer: cross-state parent with UNVERIFIED 9-digit DUNS (not in SAM DUNS crosswalk!) -> MUST hold, ZERO edge!
                {
                    "facility_year_id": "2024:43215UNCORRFAC1",
                    "reporting_year": 2024,
                    "tri_facility_id": "43215UNCORRFAC1",
                    "frs_id": "110099999999",
                    "frs_status": "valid",
                    "facility_name": "COLUMBUS UNCORROBORATED SITE",
                    "city": "COLUMBUS",
                    "county": "FRANKLIN",
                    "state": "OH",
                    "zip5": "43215",
                    "naics_primary": "325199",
                    "industry_sector": "Chemicals",
                    "parent_company_name": "MIDLAND HOLDINGS INC",
                    "standardized_parent_company_name": "MIDLAND HOLDINGS INC",
                    "parent_company_db_num": "999888777",
                    "source_locator_json": "{}",
                },
            ]
        ),
        "epa_tri_facility",
        source_url="https://www.epa.gov/system/files/other-files/2025-10/tri_2024_us.zip",
    )

    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=_write_base_parents(tmp_path / "base"),
            scratch_dir=tmp_path / "scratch",
            input_pins={"epa_tri_facilities": fac_pin},
        )
    )

    # Strictly Tier-2 ref_org ONLY (zero Tier-1 factory minting!), anchored on epa_tri_org (never NON_MERGE_KEY_SYSTEMS!).
    obs = out.entity_obs.to_pylist()
    assert len(obs) == 2
    assert all(r["mint_tier"] == "tier2_ref" for r in obs)
    assert all(r["anchor_system"] == "epa_tri_org" for r in obs)
    assert {r["anchor_identifier"] for r in obs} == {
        "tri-fac:77536DXNLL2401S",
        "tri-fac:48640THDWCEASTH",
    }

    # epa_tri_facility and epa_frs attached strictly as secondary is_primary=False id_claims.
    claims = out.id_claim.to_pylist()
    assert all(r["is_primary"] is False for r in claims)
    assert {(r["source_system"], r["source_identifier"]) for r in claims} == {
        ("epa_tri_facility", "77536DXNLL2401S"),
        ("epa_frs", "110000350174"),
        ("epa_tri_facility", "48640THDWCEASTH"),
        ("epa_frs", "110070492183"),
    }

    # Verify collapsed 2023-2024 span on SEC parent + DUNS-corroborated SAM parent!
    rels = {r["subject_identifier"]: r for r in out.rel_claim.to_pylist()}
    assert set(rels) == {"tri-fac:77536DXNLL2401S", "tri-fac:48640THDWCEASTH"}
    assert rels["tri-fac:77536DXNLL2401S"]["object_system"] == "sec"
    assert rels["tri-fac:77536DXNLL2401S"]["valid_from"] == date(2023, 1, 1)
    assert rels["tri-fac:77536DXNLL2401S"]["valid_through"] == date(2024, 12, 31)
    assert rels["tri-fac:77536DXNLL2401S"]["observation_count"] == 2
    assert rels["tri-fac:48640THDWCEASTH"]["object_system"] == "sam"

    # Uncorroborated facility held in review_queue without poisoning open_held_keys!
    q_rows = out.judgement_or_queue.to_pylist()
    assert len(q_rows) == 1
    assert q_rows[0]["ruling"] == "epa-tri-parent-uncorroborated-held"

    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_collision(out)


def test_epa_tri_refuses_mv_tri_basic_download_and_chemical_poundage(
    tmp_path: Path,
) -> None:
    bad_url_pin = _write_pin(
        tmp_path / "fac.parquet",
        pa.Table.from_pylist(
            [
                {
                    "reporting_year": 2024,
                    "tri_facility_id": "77536DXNLL2401S",
                    "facility_name": "Plant",
                    "state": "TX",
                }
            ]
        ),
        "epa_tri_facility",
        source_url="https://data.epa.gov/efservice/mv_tri_basic_download/year/2024/CSV",
    )
    with pytest.raises(ValueError, match="mv_tri_basic_download"):
        EpaTriConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path,
                input_pins={"epa_tri_facilities": bad_url_pin},
            )
        )

    chem_pin = _write_pin(
        tmp_path / "fac_chem.parquet",
        pa.Table.from_pylist(
            [
                {
                    "reporting_year": 2024,
                    "tri_facility_id": "77536DXNLL2401S",
                    "facility_name": "Plant",
                    "state": "TX",
                    "total_releases": "9999.0",
                }
            ]
        ),
        "epa_tri_facility",
    )
    with pytest.raises(ValueError, match="chemical release column"):
        EpaTriConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path,
                input_pins={"epa_tri_facilities": chem_pin},
            )
        )

    rel_pin = _write_pin(
        tmp_path / "rel.parquet",
        pa.Table.from_pylist([{"release_record_id": "1"}]),
        "epa_tri_facility",
    )
    with pytest.raises(ValueError, match="epa_tri_releases"):
        EpaTriConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path,
                input_pins={
                    "epa_tri_facilities": bad_url_pin,
                    "epa_tri_releases": rel_pin,
                },
            )
        )


def test_epa_tri_accepts_post2009_w_pos5_trifds_end_to_end(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P0 regression: post-2009 EPA TRI-MEweb 'W'-at-position-5 TRIFDs (e.g. 0096WMLNSDCALLE) pass connector + DuckDB guards."""
    _patch_stream_3d_registries(monkeypatch)
    conn = EpaTriConnector()

    fac_pin = _write_pin(
        tmp_path / "epa_tri_w_pos5.parquet",
        pa.Table.from_pylist(
            [
                {
                    "facility_year_id": "2025:0096WMLNSDCALLE",
                    "reporting_year": 2025,
                    "tri_facility_id": "0096WMLNSDCALLE",
                    "frs_id": "110010415915",
                    "frs_status": "valid",
                    "facility_name": "MOLINOS DE PUERTO RICO",
                    "city": "SAN JUAN",
                    "county": "SAN JUAN",
                    "state": "TX",
                    "zip5": "00968",
                    "naics_primary": "311211",
                    "industry_sector": "Food",
                    "parent_company_name": "ACME CHEMICAL CORP",
                    "standardized_parent_company_name": "ACME CHEMICAL CORPORATION",
                    "parent_company_db_num": None,
                    "source_locator_json": "{}",
                },
                {
                    "facility_year_id": "2025:3131WLDCST881HD",
                    "reporting_year": 2025,
                    "tri_facility_id": "3131WLDCST881HD",
                    "frs_id": "110071955635",
                    "frs_status": "valid",
                    "facility_name": "OLDCASTLE SAVANNAH",
                    "city": "SAVANNAH",
                    "county": "CHATHAM",
                    "state": "GA",
                    "zip5": "31313",
                    "naics_primary": "327390",
                    "industry_sector": "Nonmetallic Mineral Product",
                    "parent_company_name": "MIDLAND HOLDINGS INC",
                    "standardized_parent_company_name": "MIDLAND HOLDINGS INC",
                    "parent_company_db_num": "001316561",
                    "source_locator_json": "{}",
                },
            ]
        ),
        "epa_tri_facility",
        source_url="https://www.epa.gov/system/files/other-files/2026-11/us_2025.zip",
    )

    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=_write_base_parents(tmp_path / "base"),
            scratch_dir=tmp_path / "scratch",
            input_pins={"epa_tri_facilities": fac_pin},
        )
    )

    assert {r["anchor_identifier"] for r in out.entity_obs.to_pylist()} == {
        "tri-fac:0096WMLNSDCALLE",
        "tri-fac:3131WLDCST881HD",
    }
    assert {
        (r["source_system"], r["source_identifier"])
        for r in out.id_claim.to_pylist()
        if r["source_system"] == "epa_tri_facility"
    } == {
        ("epa_tri_facility", "0096WMLNSDCALLE"),
        ("epa_tri_facility", "3131WLDCST881HD"),
    }
    assert {r["subject_identifier"] for r in out.rel_claim.to_pylist()} == {
        "tri-fac:0096WMLNSDCALLE",
        "tri-fac:3131WLDCST881HD",
    }

    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_collision(out)


def test_j0_5_epa_tri_cross_state_fortune500_dod_and_negative_controls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """J0-5: Unlock cross-state Fortune 500 + US DoD parents across SEC/SAM/LEI/federal_agencies
    while blocking null parents, generic tokens, family offices, ambiguous collisions, and DUNS conflicts."""
    from spicyentities import connector_spec, guards

    _patch_stream_3d_registries(monkeypatch)
    ext_rels = dict(guards.RELATIONSHIP_TYPES)
    ext_rels["epa_tri_parent_of"] = (
        ("epa_tri_org",),
        ("sam", "sec", "lei", "pudl_ex21_sub", "federal_agencies"),
    )
    for mod in (guards, connector_spec, connector_engine):
        monkeypatch.setattr(mod, "RELATIONSHIP_TYPES", ext_rels)

    base_dir = tmp_path / "base_j05"
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    fa_p = base_dir / "federal-agencies.parquet"
    sam_ref_p = base_dir / "sam-entities-ref.parquet"

    pq.write_table(
        pa.Table.from_pylist(
            [
                # Fortune 500 SEC parent with NULL state (cross-state match!) + duplicate SAM row (tiered -> SEC wins!)
                {"org_id": "org:sec_brk000000001", "canonical_name": "BERKSHIRE HATHAWAY INC", "org_kind": "sec_registrant", "parent_org_id": None, "state": None, "country": "US", "status": "active", "audience": "publishable"},
                {"org_id": "org:sam_brk000000002", "canonical_name": "BERKSHIRE HATHAWAY INC", "org_kind": "sam_entity", "parent_org_id": None, "state": "NE", "country": "US", "status": "active", "audience": "publishable"},
                # Federal agency DoD
                {"org_id": "org:dod0000000000001", "canonical_name": "Department of Defense", "org_kind": "federal_agency", "parent_org_id": None, "state": "VA", "country": "US", "status": "active", "audience": "publishable"},
                # GLEIF LEI parent (cross-state!)
                {"org_id": "ref_org:crh0000000000001", "canonical_name": "CRH AMERICAS INC", "org_kind": "gleif_legal_entity", "parent_org_id": None, "state": "GA", "country": "US", "status": "active", "audience": "publishable"},
                # Planted negative: generic token org -> MUST NEVER cross-state match!
                {"org_id": "org:sec_gen000000001", "canonical_name": "National Holdings Inc", "org_kind": "sec_registrant", "parent_org_id": None, "state": "DE", "country": "US", "status": "active", "audience": "publishable"},
                # Planted negative: ambiguous 2 distinct SEC issuers with same name -> MUST HOLD (never fall through to SAM)!
                {"org_id": "org:sec_amb000000001", "canonical_name": "Vanguard Apex Industrial Corp", "org_kind": "sec_registrant", "parent_org_id": None, "state": "DE", "country": "US", "status": "active", "audience": "publishable"},
                {"org_id": "org:sec_amb000000002", "canonical_name": "Vanguard Apex Industrial Corp", "org_kind": "sec_registrant", "parent_org_id": None, "state": "NY", "country": "US", "status": "active", "audience": "publishable"},
                {"org_id": "org:sam_amb000000003", "canonical_name": "Vanguard Apex Industrial Corp", "org_kind": "sam_entity", "parent_org_id": None, "state": "CA", "country": "US", "status": "active", "audience": "publishable"},
                # Planted negative: SAM org with verified DUNS 001316561 -> conflicting TRI DUNS 999888777 MUST HOLD!
                {"org_id": "org:sam_duns00000001", "canonical_name": "Midland Specialty Chemicals Inc", "org_kind": "sam_entity", "parent_org_id": None, "state": "DE", "country": "US", "status": "active", "audience": "publishable"},
            ]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0001067983", "person_id": None, "org_id": "org:sec_brk000000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "BRK111111111", "person_id": None, "org_id": "org:sam_brk000000002", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "federal_agencies", "source_identifier": "defense-department", "person_id": None, "org_id": "org:dod0000000000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "lei", "source_identifier": "5493001KJTIIGC8Y1R12", "person_id": None, "org_id": "ref_org:crh0000000000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000099001", "person_id": None, "org_id": "org:sec_gen000000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000099002", "person_id": None, "org_id": "org:sec_amb000000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000099003", "person_id": None, "org_id": "org:sec_amb000000002", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "AMB333333333", "person_id": None, "org_id": "org:sam_amb000000003", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "MID444444444", "person_id": None, "org_id": "org:sam_duns00000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            ]
        ),
        ids_p,
    )
    pq.write_table(
        pa.Table.from_pylist([{"agency_id": "defense-department", "canonical_name": "Department of Defense", "short_name": "DOD", "status": None}]),
        fa_p,
    )
    pq.write_table(pa.Table.from_pylist([{"uei": "MID444444444", "duns": "001316561"}]), sam_ref_p)

    fac_pin = _write_pin(
        tmp_path / "tri_j05.parquet",
        pa.Table.from_pylist(
            [
                # 1) Cross-state Berkshire Hathaway (TX facility vs NULL-state SEC parent) -> SEC!
                {"reporting_year": 2024, "tri_facility_id": "77536BRKSH00001", "frs_id": "110000350101", "facility_name": "BRK TEXAS PLANT", "city": "HOUSTON", "state": "TX", "naics_primary": "325199", "standardized_parent_company_name": "BERKSHIRE HATHAWAY INC", "parent_company_db_num": None},
                # 2) US Department of Defense (CA base) -> federal_agencies:defense-department!
                {"reporting_year": 2024, "tri_facility_id": "92135USDOD00002", "frs_id": "110000350102", "facility_name": "NAVAL AIR STATION", "city": "SAN DIEGO", "state": "CA", "naics_primary": "928110", "standardized_parent_company_name": "US DEPARTMENT OF DEFENSE", "parent_company_db_num": None},
                # 3) Cross-state GLEIF LEI parent CRH Americas Inc (OH quarry vs GA HQ) -> LEI!
                {"reporting_year": 2024, "tri_facility_id": "43215CRHAM00003", "frs_id": "110000350103", "facility_name": "CRH OHIO AGGREGATES", "city": "COLUMBUS", "state": "OH", "naics_primary": "327320", "standardized_parent_company_name": "CRH AMERICAS INC", "parent_company_db_num": None},
                # 4) Planted negative: NULL parent (RIND independent facility) -> excluded completely!
                {"reporting_year": 2024, "tri_facility_id": "43215RINDF00004", "frs_id": "110000350104", "facility_name": "INDEPENDENT FOUNDRY", "city": "COLUMBUS", "state": "OH", "naics_primary": "331511", "standardized_parent_company_name": None, "parent_company_db_num": None},
                # 5) Planted negative: generic token parent -> HELD!
                {"reporting_year": 2024, "tri_facility_id": "43215GENER00005", "frs_id": "110000350105", "facility_name": "GENERIC SITE", "city": "COLUMBUS", "state": "OH", "naics_primary": "325199", "standardized_parent_company_name": "NATIONAL HOLDINGS INC", "parent_company_db_num": None},
                # 6) Planted negative: ambiguous 2-SEC collision -> HELD (never falls through to SAM)!
                {"reporting_year": 2024, "tri_facility_id": "43215AMBIG00006", "frs_id": "110000350106", "facility_name": "AMBIGUOUS SITE", "city": "COLUMBUS", "state": "OH", "naics_primary": "325199", "standardized_parent_company_name": "VANGUARD APEX INDUSTRIAL CORP", "parent_company_db_num": None},
                # 7) Planted negative: conflicting DUNS vs verified SAM DUNS -> HELD!
                {"reporting_year": 2024, "tri_facility_id": "43215DUNSC00007", "frs_id": "110000350107", "facility_name": "CONFLICTING DUNS SITE", "city": "COLUMBUS", "state": "OH", "naics_primary": "325199", "standardized_parent_company_name": "MIDLAND SPECIALTY CHEMICALS INC", "parent_company_db_num": "999888777"},
            ]
        ),
        "epa_tri_facility",
    )

    conn = EpaTriConnector()
    assert {"lei", "federal_agencies"} <= set(conn.identifier_systems)
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={
                "linked/organizations": orgs_p,
                "linked/entity-identifiers": ids_p,
                "source/federal-agencies": fa_p,
                "source/sam-entities-ref": sam_ref_p,
            },
            scratch_dir=tmp_path / "scratch_j05",
            input_pins={"epa_tri_facilities": fac_pin},
        )
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_collision(out)

    rels = {r["subject_identifier"]: (r["object_system"], r["object_identifier"]) for r in out.rel_claim.to_pylist()}
    assert rels == {
        "tri-fac:77536BRKSH00001": ("sec", "0001067983"),
        "tri-fac:92135USDOD00002": ("federal_agencies", "defense-department"),
        "tri-fac:43215CRHAM00003": ("lei", "5493001KJTIIGC8Y1R12"),
    }
    # 3 planted non-null negative controls held; NULL-parent RIND excluded completely (not minted, not queued)!
    q_details = [r["rationale_or_detail"] for r in out.judgement_or_queue.to_pylist()]
    assert len(q_details) == 3
    assert any("43215GENER00005" in d for d in q_details)
    assert any("43215AMBIG00006" in d for d in q_details)
    assert any("43215DUNSC00007" in d for d in q_details)
    assert not any("43215RINDF00004" in d for d in q_details)

    # P1-2 & P2-3 regression:
    # - Tier 1 same-state match with conflicting DUNS (via secondary SAM UEI on SEC org) MUST HOLD!
    # - `former` / `short` labels NEVER cross-state match!
    # - Tier-1 SAM + Tier-2 ref_org SAM ambiguity MUST HOLD (no Tier-1 shadowing)!
    # - Non-SEC stem mismatch (LEI suffix difference) MUST HOLD!
    p12_dir = tmp_path / "base_p12"
    p12_dir.mkdir(parents=True, exist_ok=True)
    p12_orgs = p12_dir / "organizations.parquet"
    p12_ids = p12_dir / "entity-identifiers.parquet"
    p12_lbls = p12_dir / "entity-labels.parquet"
    p12_sam = p12_dir / "sam-entities-ref.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"org_id": "org:sec_duns000001", "canonical_name": "Cobalt Alloy Works Inc", "org_kind": "sec_registrant", "parent_org_id": None, "state": "TX", "country": "US", "status": "active", "audience": "publishable"},
                {"org_id": "org:sec_frm0000001", "canonical_name": "Modernized Metals Corp", "org_kind": "sec_registrant", "parent_org_id": None, "state": "OH", "country": "US", "status": "active", "audience": "publishable"},
                {"org_id": "org:sam_t1_0000001", "canonical_name": "Summit Aggregates LLC", "org_kind": "sam_entity", "parent_org_id": None, "state": "CO", "country": "US", "status": "active", "audience": "publishable"},
                {"org_id": "ref_org:sam_t2_00001", "canonical_name": "Summit Aggregates LLC", "org_kind": "sam_entity", "parent_org_id": None, "state": "UT", "country": "US", "status": "active", "audience": "publishable"},
                {"org_id": "ref_org:lei_suf00001", "canonical_name": "Boreal Paper Mills LLC", "org_kind": "gleif_legal_entity", "parent_org_id": None, "state": "ME", "country": "US", "status": "active", "audience": "publishable"},
            ]
        ),
        p12_orgs,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000881001", "person_id": None, "org_id": "org:sec_duns000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                # Secondary SAM UEI on SEC-anchored org carrying verified DUNS!
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "COB111111111", "person_id": None, "org_id": "org:sec_duns000001", "is_primary": False, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000881002", "person_id": None, "org_id": "org:sec_frm0000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "SUM111111111", "person_id": None, "org_id": "org:sam_t1_0000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "SUM222222222", "person_id": None, "org_id": "ref_org:sam_t2_00001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "lei", "source_identifier": "5493001KJTIIGC8Y1R12", "person_id": None, "org_id": "ref_org:lei_suf00001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            ]
        ),
        p12_ids,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"entity_kind": "organization", "entity_id": "org:sec_frm0000001", "label_kind": "former", "label": "Legacy Smelting Works Inc"},
                {"entity_kind": "organization", "entity_id": "org:sec_frm0000001", "label_kind": "short", "label": "MODMET"},
            ]
        ),
        p12_lbls,
    )
    pq.write_table(pa.Table.from_pylist([{"uei": "COB111111111", "duns": "123456789"}]), p12_sam)
    p12_pin = _write_pin(
        tmp_path / "tri_p12.parquet",
        pa.Table.from_pylist(
            [
                # Same-state TX match but conflicting DUNS 987654321 vs secondary SAM DUNS 123456789 -> MUST HOLD!
                {"reporting_year": 2024, "tri_facility_id": "77536COBAL00001", "frs_id": None, "facility_name": "COBALT TX", "city": "HOUSTON", "state": "TX", "naics_primary": "331110", "standardized_parent_company_name": "COBALT ALLOY WORKS INC", "parent_company_db_num": "987654321"},
                # Former label -> MUST HOLD!
                {"reporting_year": 2024, "tri_facility_id": "77536FORME00002", "frs_id": None, "facility_name": "LEGACY SITE", "city": "HOUSTON", "state": "TX", "naics_primary": "331110", "standardized_parent_company_name": "LEGACY SMELTING WORKS INC", "parent_company_db_num": None},
                # Tier-1 + Tier-2 SAM ambiguity -> MUST HOLD!
                {"reporting_year": 2024, "tri_facility_id": "77536SAMAM00003", "frs_id": None, "facility_name": "SUMMIT SITE", "city": "HOUSTON", "state": "TX", "naics_primary": "327320", "standardized_parent_company_name": "SUMMIT AGGREGATES LLC", "parent_company_db_num": None},
                # Non-SEC LEI suffix mismatch (Corp vs LLC) -> MUST HOLD!
                {"reporting_year": 2024, "tri_facility_id": "77536LEISU00004", "frs_id": None, "facility_name": "BOREAL SITE", "city": "HOUSTON", "state": "TX", "naics_primary": "322121", "standardized_parent_company_name": "BOREAL PAPER MILLS CORP", "parent_company_db_num": None},
            ]
        ),
        "epa_tri_facility",
    )
    out_p12 = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={
                "linked/organizations": p12_orgs,
                "linked/entity-identifiers": p12_ids,
                "linked/entity-labels": p12_lbls,
                "source/sam-entities-ref": p12_sam,
            },
            scratch_dir=tmp_path / "scratch_p12",
            input_pins={"epa_tri_facilities": p12_pin},
        )
    )
    assert out_p12.rel_claim.num_rows == 0
    assert out_p12.judgement_or_queue.num_rows == 4


def _build_minimal_ghgp_xlsb(xlsb_path: Path, sheet_name: str, rows: list[list[object]]) -> Path:
    """Build a valid minimal BIFF12 ``.xlsb`` workbook for offline testing of EPA GHGRP parsing."""
    import struct
    import zipfile

    def _rec(rec_id: int, payload: bytes) -> bytes:
        hdr = bytearray()
        if rec_id < 0x80:
            hdr.append(rec_id)
        else:
            hdr.append((rec_id & 0x7F) | 0x80)
            hdr.append((rec_id >> 7) & 0x7F)
        n = len(payload)
        while True:
            b = n & 0x7F
            n >>= 7
            if n:
                hdr.append(b | 0x80)
            else:
                hdr.append(b)
                break
        return bytes(hdr) + payload

    def _xlws(s: str) -> bytes:
        raw = s.encode("utf-16-le")
        return struct.pack("<I", len(s)) + raw

    sst: list[str] = []
    sst_idx: dict[str, int] = {}

    def _intern(s: str) -> int:
        if s not in sst_idx:
            sst_idx[s] = len(sst)
            sst.append(s)
        return sst_idx[s]

    sheet_buf = bytearray()
    for r_idx, r_vals in enumerate(rows):
        sheet_buf += _rec(0x0000, struct.pack("<I", r_idx))
        for c_idx, val in enumerate(r_vals):
            if val is None:
                continue
            if isinstance(val, (int, float)):
                sheet_buf += _rec(0x0005, struct.pack("<IId", c_idx, 0, float(val)))
            else:
                isst = _intern(str(val))
                sheet_buf += _rec(0x0007, struct.pack("<III", c_idx, 0, isst))

    wb_buf = _rec(0x009C, struct.pack("<II", 0, 1) + _xlws("rId1") + _xlws(sheet_name))
    sst_buf = bytearray()
    for s in sst:
        sst_buf += _rec(0x0013, b"\x00" + _xlws(s))

    rels_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.bin"/>'
        "</Relationships>"
    )

    xlsb_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(xlsb_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("xl/workbook.bin", wb_buf)
        zf.writestr("xl/_rels/workbook.bin.rels", rels_xml.encode("utf-8"))
        zf.writestr("xl/sharedStrings.bin", bytes(sst_buf))
        zf.writestr("xl/worksheets/sheet1.bin", bytes(sheet_buf))
    return xlsb_path


def test_epa_tri_ghgp_xlsb_parent_hq_and_zenodo_recovery_with_negative_controls(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ss-8ap4 KILL-5: GHGRP .xlsb parent HQ state/ZIP + Zenodo CIK<->LEI recover links without bare name-only merges."""
    from spicyentities import connector_spec, guards

    _patch_stream_3d_registries(monkeypatch)
    ext_rels = dict(guards.RELATIONSHIP_TYPES)
    ext_rels["epa_tri_parent_of"] = (
        ("epa_tri_org",),
        ("sam", "sec", "lei", "pudl_ex21_sub", "federal_agencies"),
    )
    for mod in (guards, connector_spec, connector_engine):
        monkeypatch.setattr(mod, "RELATIONSHIP_TYPES", ext_rels)

    base_dir = tmp_path / "base_ghgp"
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                # Two distinct SAM entities named "MCWANE INC" in AL and CA -> cross-state is AMBIGUOUS,
                # so TRI NJ facility ONLY resolves once GHGRP supplies parent HQ state = AL!
                {"org_id": "org:sam_mcw_al0001", "canonical_name": "MCWANE INC", "org_kind": "sam_entity", "parent_org_id": None, "state": "AL", "country": "US", "status": "active", "audience": "publishable"},
                {"org_id": "org:sam_mcw_ca0002", "canonical_name": "MCWANE INC", "org_kind": "sam_entity", "parent_org_id": None, "state": "CA", "country": "US", "status": "active", "audience": "publishable"},
                # Clean SEC parent "GENERAL ELECTRIC CO" in MA (TRI had "(GE CO)" suffix; GHGRP gives clean name + MA HQ!)
                {"org_id": "org:sec_ge00000001", "canonical_name": "GENERAL ELECTRIC CO", "org_kind": "sec_registrant", "parent_org_id": None, "state": "MA", "country": "US", "status": "active", "audience": "publishable"},
                # LEI-anchored org for NULL-parent TRI facility recovered via recent majority GHGRP + HQ state WA!
                {"org_id": "ref_org:puget0000001", "canonical_name": "PUGET HOLDINGS LLC", "org_kind": "gleif_legal_entity", "parent_org_id": None, "state": "WA", "country": "US", "status": "active", "audience": "publishable"},
                # Zenodo CIK<->LEI target whose canonical name in base differs slightly from GHGRP, matched via exact Zenodo LEI!
                {"org_id": "org:sec_zen0000001", "canonical_name": "ARDAGH GROUP SA LUXEMBOURG", "org_kind": "sec_registrant", "parent_org_id": None, "state": "IN", "country": "US", "status": "active", "audience": "publishable"},
            ]
        ),
        orgs_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "MCWAL1111111", "person_id": None, "org_id": "org:sam_mcw_al0001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sam", "source_identifier": "MCWCA2222222", "person_id": None, "org_id": "org:sam_mcw_ca0002", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000040545", "person_id": None, "org_id": "org:sec_ge00000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "lei", "source_identifier": "549300PUGET123456789", "person_id": None, "org_id": "ref_org:puget0000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
                {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0001685501", "person_id": None, "org_id": "org:sec_zen0000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            ]
        ),
        ids_p,
    )

    ghgp_xlsb = _build_minimal_ghgp_xlsb(
        tmp_path / "epa_ghgp_data_parent_company.xlsb",
        "2023",
        [
            ["GHGRP FACILITY ID", "FRS ID (FACILITY)", "REPORTING YEAR", "PARENT COMPANY NAME", "PARENT CO. STATE", "PARENT CO. ZIP", "PARENT CO. PERCENT OWNERSHIP"],
            [1000001, "110070921944", 2023, "MCWANE INC", "AL", "35223", 100.0],
            [1000002, "110000310191", 2023, "GENERAL ELECTRIC CO", "MA", "02210", 100.0],
            [1000003, "110000490166", 2023, "PUGET HOLDINGS LLC", "WA", "98009", 100.0],
            [1000004, "110041175000", 2023, "ARDAGH GLASS INC", "IN", "46256", 100.0],
            # Stale 2012 GHGRP owner -> MUST NOT override 2024 TRI facility with different parent!
            [1000005, "110000582352", 2012, "PUGET HOLDINGS LLC", "WA", "98009", 100.0],
        ],
    )

    zen_pq = tmp_path / "01_firm_directory.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "firm_id": "F00100",
                    "edgar_cik_10": "0001685501",
                    "edgar_official_name": "ARDAGH GLASS INC",
                    "edgar_match_tier": "company_name_exact_edgar",
                    "gleif_lei": "549300ARDAGH12345678",
                    "gleif_legal_name": "ARDAGH GLASS INC",
                    "gleif_match_tier": "edgar_name_exact_gleif",
                }
            ]
        ),
        zen_pq,
    )

    fac_pin = _write_pin(
        tmp_path / "tri_ghgp.parquet",
        pa.Table.from_pylist(
            [
                # 1) NJ plant owned by ambiguous-cross-state MCWANE INC -> GHGRP HQ state AL disambiguates to MCWAL1111111!
                {"reporting_year": 2024, "tri_facility_id": "08865TLNTC183SI", "frs_id": "110070921944", "facility_name": "ATLANTIC STATES CAST IRON", "city": "PHILLIPSBURG", "state": "NJ", "naics_primary": "331511", "standardized_parent_company_name": "MCWANE INC", "parent_company_db_num": None},
                # 2) TRI parenthetical "(GE CO)" -> GHGRP clean name + HQ MA recovers SEC 0000040545!
                {"reporting_year": 2024, "tri_facility_id": "01910GNRLL1000W", "frs_id": "110000310191", "facility_name": "GE LYNN PLANT", "city": "LYNN", "state": "MA", "naics_primary": "336412", "standardized_parent_company_name": "GENERAL ELECTRIC CO (GE CO)", "parent_company_db_num": None},
                # 3) NULL TRI parent -> recovered via recent 2023 majority GHGRP owner + HQ WA!
                {"reporting_year": 2024, "tri_facility_id": "98248PSEFR00001", "frs_id": "110000490166", "facility_name": "PSE FERNDALE", "city": "FERNDALE", "state": "WA", "naics_primary": "221112", "standardized_parent_company_name": None, "parent_company_db_num": None},
                # 4) Zenodo exact CIK bridge corroborated by GHGRP HQ state IN!
                {"reporting_year": 2024, "tri_facility_id": "47336ARDGH00001", "frs_id": "110041175000", "facility_name": "ARDAGH DUNKIRK", "city": "DUNKIRK", "state": "IN", "naics_primary": "327213", "standardized_parent_company_name": "ARDAGH GLASS PACKAGING", "parent_company_db_num": None},
                # 5) Negative control: stale 2012 GHGRP owner MUST NOT attach to 2024 TRI facility with different parent!
                {"reporting_year": 2024, "tri_facility_id": "10993BWLNP00001", "frs_id": "110000582352", "facility_name": "BOWLINE PLANT", "city": "HAVERSTRAW", "state": "NY", "naics_primary": "221112", "standardized_parent_company_name": "UNRELATED NEWCO LLC", "parent_company_db_num": None},
            ]
        ),
        "epa_tri_facility",
    )

    ctx = ConnectorContext(
        as_of=AS_OF,
        base_tables={"linked/organizations": orgs_p, "linked/entity-identifiers": ids_p},
        scratch_dir=tmp_path / "scratch_ghgp",
        input_pins={"epa_tri_facilities": fac_pin},
    )

    # Baseline (ghgp_parent_path=None): 0 of the 5 match!
    out_baseline = EpaTriConnector().extract(ctx)
    assert out_baseline.rel_claim.num_rows == 0

    # Upgraded (ghgp_parent_path + zenodo_crosswalk_path): recovers exact 4 corroborated parents, holds stale #5!
    conn = EpaTriConnector(ghgp_parent_path=ghgp_xlsb, zenodo_crosswalk_path=zen_pq)
    out = conn.extract(ctx)
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    _assert_no_open_held_collision(out)

    rels = {r["subject_identifier"]: (r["object_system"], r["object_identifier"], r["role_detail"]) for r in out.rel_claim.to_pylist()}
    assert set(rels) == {
        "tri-fac:08865TLNTC183SI",
        "tri-fac:01910GNRLL1000W",
        "tri-fac:98248PSEFR00001",
        "tri-fac:47336ARDGH00001",
    }
    assert rels["tri-fac:08865TLNTC183SI"][:2] == ("sam", "MCWAL1111111")
    assert "ghgp_hq_state=AL" in rels["tri-fac:08865TLNTC183SI"][2]
    assert rels["tri-fac:01910GNRLL1000W"][:2] == ("sec", "0000040545")
    assert rels["tri-fac:98248PSEFR00001"][:2] == ("lei", "549300PUGET123456789")
    assert rels["tri-fac:47336ARDGH00001"][:2] == ("sec", "0001685501")
    assert "zenodo" in rels["tri-fac:47336ARDGH00001"][2]

    # Negative control #5 stayed held!
    assert out.judgement_or_queue.num_rows == 1
    assert "10993BWLNP00001" in out.judgement_or_queue.to_pylist()[0]["rationale_or_detail"]

    # Symlink refusal on ghgp_parent_path!
    sym_ghgp = tmp_path / "sym.xlsb"
    sym_ghgp.symlink_to(ghgp_xlsb)
    with pytest.raises(ValueError, match="symlink"):
        EpaTriConnector(ghgp_parent_path=sym_ghgp).extract(ctx)

