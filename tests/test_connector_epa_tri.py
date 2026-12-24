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
