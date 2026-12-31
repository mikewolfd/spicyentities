"""Tests for Juice Tier-0 Batch 2: J0-4 sec_edgar_spine + pudl_ex21 subsidiary_cik & J0-7 gleif_rr expansion."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicyentities import connector_engine
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorSpec,
    validate_connector_registration,
)
from spicyentities.connectors.gleif_rr import (
    RULING_PARENT_CYCLE_HELD,
    RULING_UNCORROBORATED_HELD,
    GleifRrConnector,
    format_gleif_ra_entity,
)
from spicyentities.connectors.pudl_ex21 import PudlEx21Connector
from spicyentities.connectors.sec_edgar_spine import SecEdgarSpineConnector

AS_OF = date(2026, 12, 24)


def _pin_parquet(
    path: Path, rows: list[dict[str, Any]], *, system: str = "sec"
) -> ConnectorInputPin:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)
    return ConnectorInputPin(
        system=system,
        provenance="catalog",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-24T00:00:00Z",
        scope=f"test:{path.stem}",
    )


def test_sec_edgar_spine_minting_former_names_ein_and_privacy_negative_controls(
    tmp_path: Path,
) -> None:
    conn = SecEdgarSpineConnector()
    assert isinstance(conn, ConnectorSpec)
    assert validate_connector_registration(conn, allow_tier2_mint=True) == []

    # Base tables: existing active publishable SEC issuer + protected sec_person + already-used EIN
    base_dir = tmp_path / "base"
    base_dir.mkdir(parents=True, exist_ok=True)
    ei_p = base_dir / "ei.parquet"
    orgs_p = base_dir / "orgs.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"entity_kind": "organization", "org_id": "org:base1", "source_system": "sec", "source_identifier": "0000019617", "audience": "publishable", "valid_from": None, "valid_through": None},
                {"entity_kind": "person", "org_id": None, "source_system": "sec_person", "source_identifier": "0001999001", "audience": "internal_evidence_only", "valid_from": None, "valid_through": None},
                {"entity_kind": "organization", "org_id": "org:other", "source_system": "ein", "source_identifier": "551112222", "audience": "publishable", "valid_from": None, "valid_through": None},
            ]
        ),
        ei_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"org_id": "org:base1", "status": "active", "audience": "publishable"},
                {"org_id": "org:other", "status": "active", "audience": "publishable"},
            ]
        ),
        orgs_p,
    )
    base_tables = {"linked/entity-identifiers": ei_p, "linked/organizations": orgs_p}

    pin = _pin_parquet(
        tmp_path / "sec_edgar_entities.parquet",
        [
            # 1. Existing base SEC issuer: NOT re-minted, gets former name + unique non-merge EIN!
            {
                "cik": "0000019617",
                "entity_name": "JPMORGAN CHASE & CO",
                "entity_type": "operating",
                "sic": "6021",
                "ein": "132624428",
                "state_of_incorporation": "DE",
                "former_names_json": json.dumps(
                    [{"name": "CHEMICAL BANKING CORP", "from": "1990-01-01", "to": "1996-03-31"}]
                ),
                "latest_filing_date": "2026-02-20",
                "has_10k": True,
                "has_13f": True,
                "has_form_d": False,
                "source_locator": "CIK0000019617.json",
            },
            # 2. Missing 10-K issuer with foreign EDGAR state code 'E9' -> state MUST be None, minted publishable!
            {
                "cik": "0007000001",
                "entity_name": "BOREALIS SEMICONDUCTOR CORP /DE/",
                "entity_type": "operating",
                "sic": "3674",
                "ein": "881234567",
                "state_of_incorporation": "E9",
                "former_names_json": json.dumps(["BOREALIS MICRO INC."]),
                "latest_filing_date": "2026-03-01",
                "has_10k": True,
                "has_13f": False,
                "has_form_d": False,
                "source_locator": "CIK0007000001.json",
            },
            # 3. Missing Form-D trust/family vehicle -> MUST land strictly as internal_evidence_only sec_reporting_trust!
            {
                "cik": "0007000002",
                "entity_name": "E.J. ELLIOTT FAMILY LIMITED PARTNERSHIP",
                "entity_type": "other",
                "sic": None,
                "ein": "000000000",  # Placeholder EIN -> dropped!
                "state_of_incorporation": "TX",
                "former_names_json": "[]",
                "latest_filing_date": "2025-11-01",
                "has_10k": False,
                "has_13f": False,
                "has_form_d": True,
                "source_locator": "CIK0007000002.json",
            },
            # 4. Shared EIN across 2 CIKs -> NEITHER may emit that EIN!
            {
                "cik": "0007000003",
                "entity_name": "SHARED EIN FUND I LP",
                "entity_type": "other",
                "sic": None,
                "ein": "445556666",
                "state_of_incorporation": "DE",
                "former_names_json": "[]",
                "latest_filing_date": "2026-01-01",
                "has_10k": False,
                "has_13f": True,
                "has_form_d": False,
                "source_locator": "CIK0007000003.json",
            },
            {
                "cik": "0007000004",
                "entity_name": "SHARED EIN FUND II LP",
                "entity_type": "other",
                "sic": None,
                "ein": "445556666",
                "state_of_incorporation": "DE",
                "former_names_json": "[]",
                "latest_filing_date": "2026-01-01",
                "has_10k": False,
                "has_13f": True,
                "has_form_d": False,
                "source_locator": "CIK0007000004.json",
            },
            # Negative controls (MUST NOT mint):
            # 5. Existing sec_person CIK
            {
                "cik": "0001999001",
                "entity_name": "EXISTING INSIDER PERSON",
                "entity_type": "other",
                "sic": None,
                "ein": None,
                "state_of_incorporation": None,
                "former_names_json": "[]",
                "latest_filing_date": "2026-01-01",
                "has_10k": False,
                "has_13f": False,
                "has_form_d": True,
                "source_locator": "CIK0001999001.json",
            },
            # 6. Portuguese SA trap CIK (natural person)
            {
                "cik": "0001033605",
                "entity_name": "SA THOMAS A",
                "entity_type": "other",
                "sic": None,
                "ein": None,
                "state_of_incorporation": None,
                "former_names_json": "[]",
                "latest_filing_date": "2026-01-01",
                "has_10k": False,
                "has_13f": False,
                "has_form_d": True,
                "source_locator": "CIK0001033605.json",
            },
            # 7. Natural person Form-D with /CA/ suffix
            {
                "cik": "0007000005",
                "entity_name": "JONES DAVID A /CA/",
                "entity_type": "other",
                "sic": None,
                "ein": None,
                "state_of_incorporation": "CA",
                "former_names_json": "[]",
                "latest_filing_date": "2026-01-01",
                "has_10k": False,
                "has_13f": False,
                "has_form_d": True,
                "source_locator": "CIK0007000005.json",
            },
            # 8. Individual entity_type
            {
                "cik": "0007000006",
                "entity_name": "ALEXANDER INDIVIDUAL FILER",
                "entity_type": "individual",
                "sic": None,
                "ein": None,
                "state_of_incorporation": "NY",
                "former_names_json": "[]",
                "latest_filing_date": "2026-01-01",
                "has_10k": False,
                "has_13f": False,
                "has_form_d": True,
                "source_locator": "CIK0007000006.json",
            },
            # 9. Non-10K/13F/FormD shell filer -> skipped by default
            {
                "cik": "0007000007",
                "entity_name": "UNSCOPED FILER LLC",
                "entity_type": "other",
                "sic": None,
                "ein": "551112222",
                "state_of_incorporation": "DE",
                "former_names_json": "[]",
                "latest_filing_date": "2020-01-01",
                "has_10k": False,
                "has_13f": False,
                "has_form_d": False,
                "source_locator": "CIK0007000007.json",
            },
            # 10. P0-1 regression: un-suffixed natural-person 13F filer with entity_type="" -> MUST NOT mint!
            {
                "cik": "0007000008",
                "entity_name": "ICAHN CARL C",
                "entity_type": "",
                "sic": None,
                "ein": None,
                "state_of_incorporation": "NY",
                "former_names_json": "[]",
                "latest_filing_date": "2026-01-01",
                "has_10k": False,
                "has_13f": True,
                "has_form_d": False,
                "source_locator": "CIK0007000008.json",
            },
            # 11. P0-1 regression: un-suffixed natural-person Form-D filer with entity_type="other" -> MUST NOT mint!
            {
                "cik": "0007000009",
                "entity_name": "SMITH JOHN A",
                "entity_type": "other",
                "sic": None,
                "ein": None,
                "state_of_incorporation": "CA",
                "former_names_json": "[]",
                "latest_filing_date": "2026-01-01",
                "has_10k": False,
                "has_13f": False,
                "has_form_d": True,
                "source_locator": "CIK0007000009.json",
            },
            # A repeated placeholder supplies no evidence that a Form D filer is a corporation.
            {
                "cik": "0007000013",
                "entity_name": "UNKNOWN UNKNOWN",
                "entity_type": "other",
                "has_10k": False,
                "has_13f": False,
                "has_form_d": True,
                "source_locator": "CIK0007000013.json",
            },
            # 12. P0-1 regression: corporate Form-D /DE/ filer -> MUST mint publishable!
            {
                "cik": "0007000010",
                "entity_name": "ACME CAPITAL PARTNERS LP /DE/",
                "entity_type": "",
                "sic": None,
                "ein": None,
                "state_of_incorporation": "DE",
                "former_names_json": "[]",
                "latest_filing_date": "2026-01-01",
                "has_10k": False,
                "has_13f": False,
                "has_form_d": True,
                "source_locator": "CIK0007000010.json",
            },
            # 13. P0-1 regression: non-target corporate operating filer -> mints ONLY when include_all_corporate_filers=True!
            {
                "cik": "0007000011",
                "entity_name": "ACME CORP",
                "entity_type": "operating",
                "sic": "3571",
                "ein": None,
                "state_of_incorporation": "DE",
                "former_names_json": "[]",
                "latest_filing_date": "2025-01-01",
                "has_10k": False,
                "has_13f": False,
                "has_form_d": False,
                "source_locator": "CIK0007000011.json",
            },
            # 14. P0-1 regression: bare person name with entity_type="operating" -> MUST NOT mint even with include_all_corporate_filers=True!
            {
                "cik": "0007000012",
                "entity_name": "JANE DOE",
                "entity_type": "operating",
                "sic": None,
                "ein": None,
                "state_of_incorporation": "NY",
                "former_names_json": "[]",
                "latest_filing_date": "2025-01-01",
                "has_10k": False,
                "has_13f": False,
                "has_form_d": False,
                "source_locator": "CIK0007000012.json",
            },
        ],
    )

    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            allow_tier2_mint=True,
            input_pins={"sec_edgar_entities": pin},
        )
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset({pin.sha256}),
        allow_tier2_mint=True,
    )

    obs_by_cik = {r["anchor_identifier"]: r for r in out.entity_obs.to_pylist()}
    assert set(obs_by_cik) == {
        "0007000001",
        "0007000002",
        "0007000003",
        "0007000004",
        "0007000010",
    }
    assert obs_by_cik["0007000010"]["role_or_kind"] == "sec_registrant"
    assert obs_by_cik["0007000010"]["audience"] == "publishable"
    assert "0007000008" not in obs_by_cik  # ICAHN CARL C excluded!
    assert "0007000009" not in obs_by_cik  # SMITH JOHN A excluded!
    assert "0007000011" not in obs_by_cik  # ACME CORP excluded when include_all_corporate_filers=False

    # P0-1 regression: include_all_corporate_filers=True mints ACME CORP (operating) while keeping JANE DOE out!
    conn_all = SecEdgarSpineConnector(include_all_corporate_filers=True)
    out_all = conn_all.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch_all",
            allow_tier2_mint=True,
            input_pins={"sec_edgar_entities": pin},
        )
    )
    obs_all_ciks = {r["anchor_identifier"] for r in out_all.entity_obs.to_pylist()}
    assert "0007000011" in obs_all_ciks
    assert "0007000012" not in obs_all_ciks
    assert "0007000013" not in obs_all_ciks
    assert "0007000008" not in obs_all_ciks
    assert "0007000009" not in obs_all_ciks
    assert obs_by_cik["0007000001"]["audience"] == "publishable"
    assert obs_by_cik["0007000001"]["state"] is None  # Foreign E9 ignored!
    assert obs_by_cik["0007000002"]["role_or_kind"] == "sec_reporting_trust"
    assert obs_by_cik["0007000002"]["audience"] == "internal_evidence_only"
    assert obs_by_cik["0007000003"]["state"] == "DE"

    # Former names emitted for both base CIK (0000019617) and minted CIK (0007000001)
    former_lbls = {
        (r["anchor_identifier"], r["label"])
        for r in out.label_claim.to_pylist()
        if r["label_kind"] == "former"
    }
    assert ("0000019617", "CHEMICAL BANKING CORP") in former_lbls
    assert ("0007000001", "BOREALIS MICRO INC.") in former_lbls

    # Unique non-merge EINs ONLY (shared 445556666, placeholder 000000000, and base 551112222 excluded!)
    ein_claims = {
        (r["anchor_identifier"], r["source_identifier"])
        for r in out.id_claim.to_pylist()
        if r["source_system"] == "ein"
    }
    assert ein_claims == {
        ("0000019617", "132624428"),
        ("0007000001", "881234567"),
    }
    assert all(not r["is_primary"] for r in out.id_claim.to_pylist())


def test_pudl_ex21_subsidiary_cik_id_claims_and_once_per_entity_negative_controls(
    tmp_path: Path,
) -> None:
    """Verify Case A1/A2 subsidiary_cik id_claims + 1:1 once_per_entity & sec_person guards (Parquet & CSV)."""
    base_dir = tmp_path / "base"
    base_dir.mkdir(parents=True, exist_ok=True)
    ei_p = base_dir / "ei.parquet"
    orgs_p = base_dir / "orgs.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"entity_kind": "organization", "org_id": "org:p1", "source_system": "sec", "source_identifier": "0001000001", "audience": "publishable", "valid_from": None, "valid_through": None},
                {"entity_kind": "organization", "org_id": "org:s1", "source_system": "sec", "source_identifier": "0002000001", "audience": "publishable", "valid_from": None, "valid_through": None},
                {"entity_kind": "person", "org_id": None, "source_system": "sec_person", "source_identifier": "0003000001", "audience": "internal_evidence_only", "valid_from": None, "valid_through": None},
            ]
        ),
        ei_p,
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"org_id": "org:p1", "status": "active", "audience": "publishable"},
                {"org_id": "org:s1", "status": "active", "audience": "publishable"},
            ]
        ),
        orgs_p,
    )
    base_tables = {"linked/entity-identifiers": ei_p, "linked/organizations": orgs_p}

    rows = [
        # Case A1: sub_cik in active base -> sec->sec rel + sec->pudl_ex21_sub id_claim
        {
            "filename_sec10k": "f1.txt",
            "report_date": date(2023, 12, 31),
            "parent_company_cik": "1000001",
            "parent_company_name": "Parent Corp",
            "subsidiary_company_name": "Active Base Sub Inc",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": "2000001",
        },
        # Case A2: unique non-base sub_cik -> Tier-2 pudl_ex21_sub + id_claim(pudl_ex21_sub -> sec)
        {
            "filename_sec10k": "f1.txt",
            "report_date": date(2023, 12, 31),
            "parent_company_cik": "1000001",
            "parent_company_name": "Parent Corp",
            "subsidiary_company_name": "Unminted Sub Corp",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": "4000001",
        },
        # Negative 1: duplicate sub_cik 4000002 claimed by TWO distinct sub_keys -> BLOCKED (once_per_entity!)
        {
            "filename_sec10k": "f1.txt",
            "report_date": date(2023, 12, 31),
            "parent_company_cik": "1000001",
            "parent_company_name": "Parent Corp",
            "subsidiary_company_name": "Colliding Sub Alpha LLC",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": "4000002",
        },
        {
            "filename_sec10k": "f1.txt",
            "report_date": date(2023, 12, 31),
            "parent_company_cik": "1000001",
            "parent_company_name": "Parent Corp",
            "subsidiary_company_name": "Colliding Sub Beta LLC",
            "subsidiary_company_location": "Nevada",
            "fraction_owned": 1.0,
            "subsidiary_cik": "4000002",
        },
        # Negative 2: sub_cik matching base sec_person 0003000001 -> BLOCKED!
        {
            "filename_sec10k": "f1.txt",
            "report_date": date(2023, 12, 31),
            "parent_company_cik": "1000001",
            "parent_company_name": "Parent Corp",
            "subsidiary_company_name": "Person Trap Sub LLC",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": "3000001",
        },
        # Negative 3 (P2-1): sub_cik matching PORTUGUESE_SA_TRAP_CIKS 0001033605 -> BLOCKED!
        {
            "filename_sec10k": "f1.txt",
            "report_date": date(2023, 12, 31),
            "parent_company_cik": "1000001",
            "parent_company_name": "Parent Corp",
            "subsidiary_company_name": "Portuguese SA Trap Sub LLC",
            "subsidiary_company_location": "Delaware",
            "fraction_owned": 1.0,
            "subsidiary_cik": "1033605",
        },
    ]

    pin_pq = _pin_parquet(tmp_path / "pudl.parquet", rows)
    conn = PudlEx21Connector()
    out_pq = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tables,
            scratch_dir=tmp_path / "sc_pq",
            allow_tier2_mint=True,
            input_pins={"pudl_ex21": pin_pq},
        )
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out_pq,
        allowed_source_shas=frozenset({pin_pq.sha256}),
        allow_tier2_mint=True,
    )
    claims_pq = out_pq.id_claim.to_pylist()
    assert len(claims_pq) == 2
    assert any(
        c["anchor_system"] == "sec"
        and c["anchor_identifier"] == "0002000001"
        and c["source_system"] == "pudl_ex21_sub"
        for c in claims_pq
    )
    assert any(
        c["anchor_system"] == "pudl_ex21_sub"
        and c["source_system"] == "sec"
        and c["source_identifier"] == "0004000001"
        for c in claims_pq
    )
    assert not any(c["source_identifier"] in {"0004000002", "0003000001"} for c in claims_pq)


def test_gleif_rr_j0_7_funds_lapsed_official_docs_gem_oc_isin_and_bidi(
    tmp_path: Path,
) -> None:
    """Verify J0-7 fund edges, FC/LAPSED & official docs, GEM/OC/ISIN crosswalks, bidi stripping, and negative walls."""
    assert (
        format_gleif_ra_entity("RA000637", "US-TX", "\u202d000803713083\u202c")
        == "RA000637|US-TX|000803713083"
    )

    lei_sub1 = "549300FUND0000000001"
    lei_sub2 = "549300FUND0000000002"
    lei_umb = "549300UMBR0000000003"
    lei_mgr = "549300MGR00000000004"
    lei_c1 = "549300CORP0000000005"
    lei_p1 = "549300CORP0000000006"
    lei_c2 = "549300CORP0000000007"
    lei_cyc1 = "549300FCYC0000000008"
    lei_cyc2 = "549300FCYC0000000009"

    lei2_rows = [
        {"lei": lei_sub1, "legal_name": "Alpha Index Subfund A", "legal_jurisdiction": "US-DE", "hq_country": "US", "hq_region": "US-DE", "entity_category": "FUND", "entity_status": "ACTIVE", "registration_status": "ISSUED", "registration_authority_id": None, "registration_authority_entity_id": None, "gleif_ra_entity": None, "last_update_date": "2026-11-01T00:00:00Z"},
        {"lei": lei_sub2, "legal_name": "Alpha Index Subfund B", "legal_jurisdiction": "US-DE", "hq_country": "US", "hq_region": "US-DE", "entity_category": "FUND", "entity_status": "ACTIVE", "registration_status": "ISSUED", "registration_authority_id": None, "registration_authority_entity_id": None, "gleif_ra_entity": None, "last_update_date": "2026-11-01T00:00:00Z"},
        {"lei": lei_umb, "legal_name": "Alpha Index Umbrella Trust", "legal_jurisdiction": "US-DE", "hq_country": "US", "hq_region": "US-DE", "entity_category": "FUND", "entity_status": "ACTIVE", "registration_status": "ISSUED", "registration_authority_id": None, "registration_authority_entity_id": None, "gleif_ra_entity": None, "last_update_date": "2026-11-01T00:00:00Z"},
        {"lei": lei_mgr, "legal_name": "Alpha Asset Management LLC", "legal_jurisdiction": "US-NY", "hq_country": "US", "hq_region": "US-NY", "entity_category": "GENERAL", "entity_status": "ACTIVE", "registration_status": "ISSUED", "registration_authority_id": "RA000628", "registration_authority_entity_id": "5551234", "gleif_ra_entity": "RA000628|US-NY|5551234", "last_update_date": "2026-11-01T00:00:00Z"},
        {"lei": lei_c1, "legal_name": "Vanguard Steel Subsidiary Inc", "legal_jurisdiction": "US-PA", "hq_country": "US", "hq_region": "US-PA", "entity_category": "GENERAL", "entity_status": "ACTIVE", "registration_status": "ISSUED", "registration_authority_id": "RA000632", "registration_authority_entity_id": "123456", "gleif_ra_entity": "RA000632|US-PA|123456", "last_update_date": "2026-11-01T00:00:00Z"},
        {"lei": lei_p1, "legal_name": "Vanguard Steel Parent Corp", "legal_jurisdiction": "US-DE", "hq_country": "US", "hq_region": "US-DE", "entity_category": "GENERAL", "entity_status": "ACTIVE", "registration_status": "ISSUED", "registration_authority_id": "RA000602", "registration_authority_entity_id": "987654", "gleif_ra_entity": "RA000602|US-DE|987654", "last_update_date": "2026-11-01T00:00:00Z"},
        {"lei": lei_c2, "legal_name": "Vanguard Steel West LLC", "legal_jurisdiction": "US-VA", "hq_country": "US", "hq_region": "US-VA", "entity_category": "GENERAL", "entity_status": "ACTIVE", "registration_status": "ISSUED", "registration_authority_id": "RA000639", "registration_authority_entity_id": "777888", "gleif_ra_entity": "RA000639|US-VA|777888", "last_update_date": "2026-11-01T00:00:00Z"},
        {"lei": lei_cyc1, "legal_name": "Cyclic Fund One", "legal_jurisdiction": "LU", "hq_country": "LU", "hq_region": None, "entity_category": "FUND", "entity_status": "ACTIVE", "registration_status": "ISSUED", "registration_authority_id": None, "registration_authority_entity_id": None, "gleif_ra_entity": None, "last_update_date": "2026-11-01T00:00:00Z"},
        {"lei": lei_cyc2, "legal_name": "Cyclic Fund Two", "legal_jurisdiction": "LU", "hq_country": "LU", "hq_region": None, "entity_category": "FUND", "entity_status": "ACTIVE", "registration_status": "ISSUED", "registration_authority_id": None, "registration_authority_entity_id": None, "gleif_ra_entity": None, "last_update_date": "2026-11-01T00:00:00Z"},
    ]
    rr_rows = [
        # 1. Corroborated IS_FUND-MANAGED_BY -> publishable gleif_fund_managed_by!
        {"child_lei": lei_sub1, "child_node_type": "LEI", "parent_lei": lei_mgr, "parent_node_type": "LEI", "relationship_type": "IS_FUND-MANAGED_BY", "relationship_status": "ACTIVE", "registration_status": "PUBLISHED", "validation_sources": "FULLY_CORROBORATED", "validation_documents": "REGULATORY_FILING", "validation_reference": "https://sec.gov/n-cen", "relationship_period_start": "2022-01-01T00:00:00Z", "relationship_period_end": None, "accounting_period_start": None, "accounting_period_end": None, "document_filing_period_start": None, "document_filing_period_end": None, "last_update_date": "2026-11-01T00:00:00Z"},
        # 2. Corroborated IS_SUBFUND_OF -> publishable gleif_subfund_of!
        {"child_lei": lei_sub1, "child_node_type": "LEI", "parent_lei": lei_umb, "parent_node_type": "LEI", "relationship_type": "IS_SUBFUND_OF", "relationship_status": "ACTIVE", "registration_status": "PUBLISHED", "validation_sources": "FULLY_CORROBORATED", "validation_documents": "SUPPORTING_DOCUMENTS", "validation_reference": "https://sec.gov/prospectus", "relationship_period_start": "2022-01-01T00:00:00Z", "relationship_period_end": None, "accounting_period_start": None, "accounting_period_end": None, "document_filing_period_start": None, "document_filing_period_end": None, "last_update_date": "2026-11-01T00:00:00Z"},
        # 3. Subfund 2-cycle -> quarantined via Tarjan SCC!
        {"child_lei": lei_cyc1, "child_node_type": "LEI", "parent_lei": lei_cyc2, "parent_node_type": "LEI", "relationship_type": "IS_SUBFUND_OF", "relationship_status": "ACTIVE", "registration_status": "PUBLISHED", "validation_sources": "FULLY_CORROBORATED", "validation_documents": "SUPPORTING_DOCUMENTS", "validation_reference": None, "relationship_period_start": "2022-01-01T00:00:00Z", "relationship_period_end": None, "accounting_period_start": None, "accounting_period_end": None, "document_filing_period_start": None, "document_filing_period_end": None, "last_update_date": "2026-11-01T00:00:00Z"},
        {"child_lei": lei_cyc2, "child_node_type": "LEI", "parent_lei": lei_cyc1, "parent_node_type": "LEI", "relationship_type": "IS_SUBFUND_OF", "relationship_status": "ACTIVE", "registration_status": "PUBLISHED", "validation_sources": "FULLY_CORROBORATED", "validation_documents": "SUPPORTING_DOCUMENTS", "validation_reference": None, "relationship_period_start": "2022-01-01T00:00:00Z", "relationship_period_end": None, "accounting_period_start": None, "accounting_period_end": None, "document_filing_period_start": None, "document_filing_period_end": None, "last_update_date": "2026-11-01T00:00:00Z"},
        # 4. FULLY_CORROBORATED ACCOUNTS_FILING + relationship-level LAPSED -> publishable & date-bounded!
        {"child_lei": lei_c1, "child_node_type": "LEI", "parent_lei": lei_p1, "parent_node_type": "LEI", "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY", "relationship_status": "ACTIVE", "registration_status": "LAPSED", "validation_sources": "FULLY_CORROBORATED", "validation_documents": "ACCOUNTS_FILING", "validation_reference": "https://sec.gov/10k", "relationship_period_start": "2021-01-01T00:00:00Z", "relationship_period_end": None, "accounting_period_start": None, "accounting_period_end": None, "document_filing_period_start": None, "document_filing_period_end": None, "last_update_date": "2025-09-15T00:00:00Z"},
        # 5. FULLY_CORROBORATED PUBLISHED REGULATORY_FILING -> publishable!
        {"child_lei": lei_c2, "child_node_type": "LEI", "parent_lei": lei_p1, "parent_node_type": "LEI", "relationship_type": "IS_ULTIMATELY_CONSOLIDATED_BY", "relationship_status": "ACTIVE", "registration_status": "PUBLISHED", "validation_sources": "FULLY_CORROBORATED", "validation_documents": "REGULATORY_FILING", "validation_reference": "https://sec.gov/reg", "relationship_period_start": "2023-01-01T00:00:00Z", "relationship_period_end": None, "accounting_period_start": None, "accounting_period_end": None, "document_filing_period_start": None, "document_filing_period_end": None, "last_update_date": "2026-10-01T00:00:00Z"},
        # 6. Negative control: ENTITY_SUPPLIED_ONLY + PUBLISHED + REGULATORY_FILING -> MUST stay internal + held!
        {"child_lei": lei_c2, "child_node_type": "LEI", "parent_lei": lei_c1, "parent_node_type": "LEI", "relationship_type": "IS_DIRECTLY_CONSOLIDATED_BY", "relationship_status": "ACTIVE", "registration_status": "PUBLISHED", "validation_sources": "ENTITY_SUPPLIED_ONLY", "validation_documents": "REGULATORY_FILING", "validation_reference": None, "relationship_period_start": "2024-01-01T00:00:00Z", "relationship_period_end": None, "accounting_period_start": None, "accounting_period_end": None, "document_filing_period_start": None, "document_filing_period_end": None, "last_update_date": "2026-10-01T00:00:00Z"},
        # 7. Negative control: ENTITY_SUPPLIED_ONLY fund edge -> MUST stay internal, NEVER publishable!
        {"child_lei": lei_sub2, "child_node_type": "LEI", "parent_lei": lei_mgr, "parent_node_type": "LEI", "relationship_type": "IS_FUND-MANAGED_BY", "relationship_status": "ACTIVE", "registration_status": "PUBLISHED", "validation_sources": "ENTITY_SUPPLIED_ONLY", "validation_documents": "SUPPORTING_DOCUMENTS", "validation_reference": None, "relationship_period_start": "2024-01-01T00:00:00Z", "relationship_period_end": None, "accounting_period_start": None, "accounting_period_end": None, "document_filing_period_start": None, "document_filing_period_end": None, "last_update_date": "2026-10-01T00:00:00Z"},
    ]

    pins = {
        "gleif_lei2": _pin_parquet(tmp_path / "lei2.parquet", lei2_rows, system="lei"),
        "gleif_rr": _pin_parquet(tmp_path / "rr.parquet", rr_rows, system="lei"),
        "gleif_gem": _pin_parquet(
            tmp_path / "gem.parquet",
            [{"gem_id": "E100000123456", "lei": lei_p1}],
            system="gem_entity_id",
        ),
        "gleif_oc": _pin_parquet(
            tmp_path / "oc.parquet",
            [{"oc_id": "us_pa/123456", "lei": lei_c1}],
            system="opencorporates_id",
        ),
        "gleif_isin": _pin_parquet(
            tmp_path / "isin.parquet",
            [
                {"isin": "US1234567890", "lei": lei_p1},
                {"isin": "US1234567891", "lei": lei_p1},
            ],
            system="isin",
        ),
    }

    conn = GleifRrConnector()
    assert validate_connector_registration(conn, allow_tier2_mint=True) == []
    scratch = tmp_path / "gleif_scratch"
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=scratch,
            allow_tier2_mint=True,
            input_pins=pins,
        )
    )
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )

    rels = out.rel_claim.to_pylist()
    pub_rels = [r for r in rels if r["audience"] == "publishable"]
    int_rels = [r for r in rels if r["audience"] == "internal_evidence_only"]

    assert {
        (r["relationship_type"], r["subject_identifier"], r["object_identifier"])
        for r in pub_rels
    } == {
        ("gleif_fund_managed_by", lei_sub1, lei_mgr),
        ("gleif_subfund_of", lei_sub1, lei_umb),
        ("gleif_direct_parent", lei_c1, lei_p1),
        ("gleif_ultimate_parent", lei_c2, lei_p1),
    }
    # Relationship-level LAPSED accounts filing is strictly date-bounded with explicit registration_status!
    lapsed_rel = next(
        r for r in pub_rels if r["subject_identifier"] == lei_c1 and r["object_identifier"] == lei_p1
    )
    assert lapsed_rel["valid_through"] == date(2025, 9, 15)
    assert json.loads(lapsed_rel["role_detail"])["registration_status"] == "LAPSED"

    # ENTITY_SUPPLIED_ONLY consolidation stayed internal_evidence_only + held!
    assert any(
        r["subject_identifier"] == lei_c2 and r["object_identifier"] == lei_c1
        for r in int_rels
    )
    q_rows = out.judgement_or_queue.to_pylist()
    assert any(q["ruling"] == RULING_UNCORROBORATED_HELD for q in q_rows)
    assert sum(1 for q in q_rows if q["ruling"] == RULING_PARENT_CYCLE_HELD) == 2

    # GEM publishable; OC strictly internal_evidence_only; ISIN summary written & 0 ISIN claims by default!
    id_claims = out.id_claim.to_pylist()
    gem_claims = [c for c in id_claims if c["source_system"] == "gem_entity_id"]
    oc_claims = [c for c in id_claims if c["source_system"] == "opencorporates_id"]
    assert len(gem_claims) == 1 and gem_claims[0]["audience"] == "publishable"
    assert len(oc_claims) == 1 and oc_claims[0]["audience"] == "internal_evidence_only"
    assert not any(c["source_system"] == "isin" for c in id_claims)

    isin_summary = json.loads((scratch / "gleif_isin_summary.json").read_text(encoding="utf-8"))
    assert isin_summary["matched_isin_rows"] == 2
    assert isin_summary["emitted_isin_claims"] == 0
