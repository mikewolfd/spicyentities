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
