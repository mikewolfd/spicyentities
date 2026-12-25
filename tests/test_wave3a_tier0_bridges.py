"""Comprehensive unit, planted-PII negative-control, security, and schema tests for Wave 3A Tier-0 bridge connectors."""

from __future__ import annotations

import csv
import gzip
import io
import os
import zipfile
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine, guards, schema_contract as sc
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    ConnectorSpec,
    validate_connector_registration,
)
from spicyentities.connectors.dol_form5500 import (
    DOL_F5500_STRIPPED_PII_COLUMNS,
    DolForm5500Connector,
)
from spicyentities.connectors.fac_sam_sbir import (
    CMS_PECOS_STRIPPED_PII_COLUMNS,
    FAC_STRIPPED_PII_COLUMNS,
    SBIR_STRIPPED_PII_COLUMNS,
    FacSamSbirConnector,
)
from spicyentities.connectors.fcc_bdc_ipeds import FccBdcIpedsConnector
from spicyentities.connectors.fed_nic import FedNicConnector
from spicyentities.connectors.gleif_crosswalk import GleifCrosswalkConnector
from spicyentities.connectors.nccs_dark_money import (
    NCCS_FORBIDDEN_PII_COLUMNS,
    NccsDarkMoneyConnector,
)
from spicyentities.connectors.pcaob_form_ap import (
    PCAOB_STRIPPED_PII_COLUMNS,
    PcaobFormApConnector,
)

AS_OF = date(2026, 12, 25)


def _pin(path: Path, system: str, *, scope: str = "test", source_url: str | None = None) -> ConnectorInputPin:
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=sha256(path.read_bytes()).hexdigest(),
        observed_at="2026-12-25T12:00:00Z",
        scope=scope,
        source_url=source_url,
    )


def _write_zip_text(zip_path: Path, member: str, text: str) -> Path:
    zip_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(member, text.encode("utf-8"))
    return zip_path


def _write_csv_gz(gz_path: Path, headers: list[str], rows: list[list[str]]) -> Path:
    gz_path.parent.mkdir(parents=True, exist_ok=True)
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(headers)
    writer.writerows(rows)
    with gzip.open(gz_path, "wt", encoding="utf-8") as fh:
        fh.write(buf.getvalue())
    return gz_path


def _serialize_output_text(out: ConnectorOutput) -> str:
    """Flatten every string cell across all 5 output Arrow tables for zero-leak PII assertions."""
    chunks: list[str] = []
    for tbl in (out.entity_obs, out.id_claim, out.rel_claim, out.label_claim, out.judgement_or_queue):
        for row in tbl.to_pylist():
            for val in row.values():
                if val is not None:
                    chunks.append(str(val))
    return "\n".join(chunks)


def _assert_wave3a_contract_clean(conn: ConnectorSpec, out: ConnectorOutput) -> None:
    """Verify registration, DuckDB validation, canonical predicates, and NON_MERGE_KEY invariants."""
    assert isinstance(conn, ConnectorSpec)
    assert validate_connector_registration(conn) == []
    connector_engine._validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in out.source_pins),
        allow_tier2_mint=True,
    )
    contract = sc.load_schema_contract()
    canonical_preds = set(contract["predicates"].keys())
    retired = {"bank_holding_parent_of", "telecom_holding_parent_of"}
    non_merge = set(guards.NON_MERGE_KEY_SYSTEMS)

    for row in out.entity_obs.to_pylist():
        assert row["anchor_system"] in guards.SYSTEM_DEFINITIONS
        assert row["anchor_system"] not in non_merge

    for row in out.id_claim.to_pylist():
        assert row["anchor_system"] in guards.SYSTEM_DEFINITIONS
        assert row["source_system"] in guards.SYSTEM_DEFINITIONS
        assert row["anchor_system"] not in non_merge
        if row["source_system"] in non_merge:
            assert row["is_primary"] is False

    for row in out.rel_claim.to_pylist():
        rtype = row["relationship_type"]
        assert rtype not in retired
        assert rtype in canonical_preds
        assert rtype in guards.RELATIONSHIP_TYPES

    for row in out.judgement_or_queue.to_pylist():
        if row["record_kind"] == "judgement" and row["verdict_or_proposed"] == "positive":
            assert row["left_source_system"] not in non_merge
            assert row["right_source_system"] not in non_merge


def _write_base_tables(
    base_dir: Path,
    *,
    orgs: list[dict[str, Any]],
    ids: list[dict[str, Any]],
) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    orgs_p = base_dir / "organizations.parquet"
    ids_p = base_dir / "entity-identifiers.parquet"
    pq.write_table(pa.Table.from_pylist(orgs), orgs_p)
    pq.write_table(pa.Table.from_pylist(ids), ids_p)
    return {
        "linked/organizations": orgs_p,
        "linked/entity-identifiers": ids_p,
    }


# ---------------------------------------------------------------------------
# 1. FedNicConnector tests
# ---------------------------------------------------------------------------


def test_fed_nic_connector_traps_orientation_transformations_and_fdic_refusal(tmp_path: Path) -> None:
    active_csv = "\n".join(
        [
            "#ID_RSSD,D_DT_START,D_DT_END,BHC_IND,ENTITY_TYPE,NM_LGL,NM_SHORT,STATE_ABBR_NM,CNTRY_NM,ID_FDIC_CERT,ID_NCUA,ID_TAX,ID_LEI,DT_START,DT_END",
            '1001,"01/01/2010 00:00:00","12/31/9999 00:00:00",1,BHC,"ALPHA FINANCIAL HOLDINGS INC   ","ALPHA FINL   ",NY,"UNITED STATES",0,0,7504407,54930067OMWEWTHVDO95,20100101,99991231',
            '2002,"01/01/2012 00:00:00","12/31/9999 00:00:00",0,NMB,"ALPHA NATIONAL BANK   ","ALPHA NATL BK",NY,"UNITED STATES",10057,0,0,0,20120101,99991231',
            '3003,"01/01/2015 00:00:00","12/31/9999 00:00:00",0,FCU,"COMMUNITY CREDIT UNION   ","CMNTY CU",WA,"UNITED STATES",0,1851,000000000,0,20150101,99991231',
            # Cycle nodes 4004 <-> 5005 to prove Tarjan SCC quarantine!
            '4004,"01/01/2015 00:00:00","12/31/9999 00:00:00",1,BHC,"CYCLE BANK A   ","CYCLE A",TX,"UNITED STATES",0,0,0,0,20150101,99991231',
            '5005,"01/01/2015 00:00:00","12/31/9999 00:00:00",1,BHC,"CYCLE BANK B   ","CYCLE B",TX,"UNITED STATES",0,0,0,0,20150101,99991231',
        ]
    )
    closed_csv = "\n".join(
        [
            "#ID_RSSD,D_DT_START,D_DT_END,BHC_IND,ENTITY_TYPE,NM_LGL,NM_SHORT,STATE_ABBR_NM,CNTRY_NM,ID_FDIC_CERT,ID_NCUA,ID_TAX,ID_LEI,DT_START,DT_END",
            '9009,"01/01/1990 00:00:00","06/30/2020 00:00:00",0,NMB,"OLD MERGED BANK   ","OLD BK",NY,"UNITED STATES",99881,0,370274860,0,19900101,20200630',
        ]
    )
    rels_csv = "\n".join(
        [
            "#ID_RSSD_PARENT,ID_RSSD_OFFSPRING,D_DT_START,RELN_LVL,CTRL_IND,PCT_EQUITY,D_DT_END,DT_START,DT_END",
            '1001,2002,"01/01/2012 00:00:00",1,1,100.00,"12/31/9999 00:00:00",20120101,99991231',
            '4004,5005,"01/01/2018 00:00:00",1,1,100.00,"12/31/9999 00:00:00",20180101,99991231',
            '5005,4004,"01/01/2018 00:00:00",1,1,100.00,"12/31/9999 00:00:00",20180101,99991231',
        ]
    )
    trans_csv = "\n".join(
        [
            "#ID_RSSD_PREDECESSOR,ID_RSSD_SUCCESSOR,D_DT_TRANS,TRNSFM_CD,ACCT_METHOD,DT_TRANS",
            '9009,2002,"06/30/2020 00:00:00",1,0,20200630',
        ]
    )

    p_act = _write_zip_text(tmp_path / "CSV_ATTRIBUTES_ACTIVE.zip", "CSV_ATTRIBUTES_ACTIVE.CSV", active_csv)
    p_cls = _write_zip_text(tmp_path / "CSV_ATTRIBUTES_CLOSED.zip", "CSV_ATTRIBUTES_CLOSED.CSV", closed_csv)
    p_rel = _write_zip_text(tmp_path / "CSV_RELATIONSHIPS.zip", "CSV_RELATIONSHIPS.CSV", rels_csv)
    p_trn = _write_zip_text(tmp_path / "CSV_TRANSFORMATIONS.zip", "CSV_TRANSFORMATIONS.CSV", trans_csv)

    # Base already has Alpha National Bank by fdic_cert=10057 -> should attach fed_rssd=2002 onto base anchor (no EIN merge!).
    base = _write_base_tables(
        tmp_path / "base",
        orgs=[
            {
                "org_id": "org:fdic000000000001",
                "canonical_name": "ALPHA NATIONAL BANK",
                "org_kind": "fdic_institution",
                "parent_org_id": None,
                "state": "NY",
                "country": "US",
                "status": "active",
                "audience": "publishable",
            }
        ],
        ids=[
            {
                "entity_kind": "organization",
                "source_system": "fdic_cert",
                "source_identifier": "10057",
                "person_id": None,
                "org_id": "org:fdic000000000001",
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            }
        ],
    )

    conn = FedNicConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base,
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "fed_nic_attributes_active": _pin(p_act, "fed_rssd"),
                "fed_nic_attributes_closed": _pin(p_cls, "fed_rssd"),
                "fed_nic_relationships": _pin(p_rel, "fed_rssd"),
                "fed_nic_transformations": _pin(p_trn, "fed_rssd"),
            },
        )
    )
    _assert_wave3a_contract_clean(conn, out)

    # Verify trailing spaces stripped, ID_TAX zero-padded to 9 digits ('007504407'), '0'/'000000000' dropped.
    obs_by_rssd = {r["anchor_identifier"]: r for r in out.entity_obs.to_pylist()}
    assert obs_by_rssd["1001"]["canonical_name"] == "ALPHA FINANCIAL HOLDINGS INC"
    assert obs_by_rssd["9009"]["status"] == "inactive"
    assert "2002" not in obs_by_rssd  # Attached onto existing base fdic_cert:10057 instead of duplicate mint!

    claims = {(r["anchor_system"], r["anchor_identifier"], r["source_system"], r["source_identifier"], r["is_primary"]) for r in out.id_claim.to_pylist()}
    assert ("fdic_cert", "10057", "fed_rssd", "2002", False) in claims
    assert ("fed_rssd", "1001", "ein", "007504407", False) in claims  # zero-padded to 9 digits!
    assert ("fed_rssd", "1001", "lei", "54930067OMWEWTHVDO95", False) in claims
    assert ("fed_rssd", "3003", "ncua_charter", "1851", False) in claims
    assert not any(c[2] == "ein" and c[3] in {"0", "000000000"} for c in claims)

    # Verify bank_holding_subsidiary_of strictly child -> parent (2002 -> 1001), M&A lineage (9009 -> 2002), and SCC cycle quarantined!
    rels = {(r["subject_identifier"], r["object_identifier"]): r for r in out.rel_claim.to_pylist()}
    assert ("2002", "1001") in rels  # child -> parent!
    assert ("1001", "2002") not in rels
    assert rels[("2002", "1001")]["relationship_type"] == "bank_holding_subsidiary_of"
    assert ("9009", "2002") in rels
    assert "ma_transformation" in rels[("9009", "2002")]["role_detail"]
    assert ("4004", "5005") not in rels
    assert ("5005", "4004") not in rels
    assert out.judgement_or_queue.num_rows == 2  # both cycle edges held!

    # Hard fail-closed refusal of scrambled fdic_bankfind_*.csv.gz!
    bad_fdic = _write_csv_gz(tmp_path / "fdic_bankfind_institutions.csv.gz", ["CERT", "NAME"], [["10057", "BAD"]])
    with pytest.raises(ValueError, match="fdic_bankfind"):
        conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "scratch2",
                input_pins={"fed_nic_attributes_active": _pin(bad_fdic, "fed_rssd")},
            )
        )


# ---------------------------------------------------------------------------
# 2. GleifCrosswalkConnector tests
# ---------------------------------------------------------------------------


def test_gleif_crosswalk_8_of_8_and_zenodo_cik_lei_bridge(tmp_path: Path) -> None:
    lei_a = "54930067OMWEWTHVDO95"
    lei_b = "549300T61O0X0RJMQ375"
    cik_a = "0001093557"
    cik_b = "0001582636"

    base = _write_base_tables(
        tmp_path / "base",
        orgs=[
            {"org_id": "org:lei_a00000000001", "canonical_name": "ALPHA CORP", "org_kind": "gleif_legal_entity", "parent_org_id": None, "state": "DE", "country": "US", "status": "active", "audience": "publishable"},
            {"org_id": "org:sec_a00000000002", "canonical_name": "ALPHA CORP", "org_kind": "sec_registrant", "parent_org_id": None, "state": "DE", "country": "US", "status": "active", "audience": "publishable"},
            {"org_id": "org:sec_b00000000003", "canonical_name": "BETA INC", "org_kind": "sec_registrant", "parent_org_id": None, "state": "CA", "country": "US", "status": "active", "audience": "publishable"},
        ],
        ids=[
            {"entity_kind": "organization", "source_system": "lei", "source_identifier": lei_a, "person_id": None, "org_id": "org:lei_a00000000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            {"entity_kind": "organization", "source_system": "sec", "source_identifier": cik_a, "person_id": None, "org_id": "org:sec_a00000000002", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            {"entity_kind": "organization", "source_system": "sec", "source_identifier": cik_b, "person_id": None, "org_id": "org:sec_b00000000003", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
        ],
    )

    p_permid = _write_zip_text(tmp_path / "gleif_permid.zip", "lei-permid.csv", f"LEI,PermID\n{lei_a},5000685881\n")
    p_qcc = _write_zip_text(tmp_path / "gleif_qcc.zip", "lei-qcc.csv", f"LEI,QCC\n{lei_a},QKYS4PT7M2\n")
    p_bic = _write_zip_text(tmp_path / "gleif_bic.zip", "lei-bic.csv", f"LEI,BIC\n{lei_a},LBTCUS44XXX\n")
    p_osid = _write_zip_text(tmp_path / "gleif_osid.zip", "lei-osid.csv", f"LEI,OpenSupplyHubID,OpenSupplyHubEntityLevel\n{lei_a},NG20243271RKM4D,Site\n")

    # Zenodo 25470584 parquet inside ZIP:
    # - (cik_a, lei_a): both exist on separate base orgs -> emits E3 positive judgement!
    # - (cik_b, lei_b): sec exists in base, lei does not -> attaches lei_b as id_claim on sec:cik_b!
    zen_pq_path = tmp_path / "01_firm_directory.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"firm_id": "F00001", "edgar_cik_10": cik_a, "edgar_official_name": "ALPHA CORP", "edgar_match_tier": "company_name_exact_edgar", "gleif_lei": lei_a, "gleif_legal_name": "ALPHA CORP", "gleif_match_tier": "edgar_name_exact_gleif"},
                {"firm_id": "F00002", "edgar_cik_10": cik_b, "edgar_official_name": "BETA INC", "edgar_match_tier": "uspto_own_assignee_exact", "gleif_lei": lei_b, "gleif_legal_name": "BETA INC", "gleif_match_tier": "edgar_name_exact_gleif"},
                # Fuzzy core tier should be excluded by exact_zenodo_only=True!
                {"firm_id": "F00003", "edgar_cik_10": "0009999999", "edgar_official_name": "FUZZY", "edgar_match_tier": "company_name_core_edgar", "gleif_lei": "529900NHYED469G7XK29", "gleif_legal_name": "FUZZY", "gleif_match_tier": "edgar_name_core_gleif"},
            ]
        ),
        zen_pq_path,
    )
    zen_zip = tmp_path / "zenodo_25470584.zip"
    with zipfile.ZipFile(zen_zip, "w") as zf:
        zf.write(zen_pq_path, "data/01_firm_directory.parquet")

    conn = GleifCrosswalkConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base,
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "gleif_permid": _pin(p_permid, "permid"),
                "gleif_qcc": _pin(p_qcc, "qcc"),
                "gleif_bic": _pin(p_bic, "bic"),
                "gleif_osid": _pin(p_osid, "lei"),
                "zenodo_25470584": _pin(zen_zip, "lei"),
            },
        )
    )
    _assert_wave3a_contract_clean(conn, out)

    claims = {(r["anchor_system"], r["anchor_identifier"], r["source_system"], r["source_identifier"], r["is_primary"]) for r in out.id_claim.to_pylist()}
    assert ("lei", lei_a, "permid", "5000685881", False) in claims
    assert ("lei", lei_a, "qcc", "QKYS4PT7M2", False) in claims
    assert ("lei", lei_a, "bic", "LBTCUS44XXX", False) in claims
    assert ("sec", cik_b, "lei", lei_b, False) in claims
    assert not any(c[2] == "osid" for c in claims)  # Unregistered scheme skipped cleanly!

    jdgs = out.judgement_or_queue.to_pylist()
    assert len(jdgs) == 1
    assert jdgs[0]["record_kind"] == "judgement"
    assert jdgs[0]["left_source_system"] == "lei"
    assert jdgs[0]["right_source_system"] == "sec"
    assert jdgs[0]["evidence_grade"] == "E3"

    # Hard refusal of repex!
    repex_f = tmp_path / "gleif_repex.csv"
    repex_f.write_text("LEI,Exception\n", encoding="utf-8")
    with pytest.raises(ValueError, match="repex"):
        conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables=base,
                scratch_dir=tmp_path / "scratch2",
                input_pins={"gleif_bic": _pin(repex_f, "bic", scope="gleif:repex")},
            )
        )


# ---------------------------------------------------------------------------
# 3. NccsDarkMoneyConnector tests (Planted PII + 2025 29-col drift!)
# ---------------------------------------------------------------------------


def test_nccs_dark_money_planted_pii_zero_leak_and_2025_29col_drift(tmp_path: Path) -> None:
    # 2024 PF-P15-T01 (30 cols including PF_15_G_PAID_RECIP_STAT) with planted PII traps:
    # - ORG_NAME_L2 = "C/O SENTINEL_L2_PERSON"
    # - PF_15_G_PAID_RECIP_NAME_ORG_L2 = "ATTN: SENTINEL_RECIP_L2"
    # - PF_15_G_PAID_RECIP_NAME_PERS = "SENTINEL_PRIVATE_SCHOLAR"
    # - Placeholder grantee "SEE STATEMENT"
    pf24_path = tmp_path / "PF-P15-T01-2024.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "ORG_EIN": "131684331",
                    "ORG_NAME_L1": "FORD FOUNDATION",
                    "ORG_NAME_L2": "C/O SENTINEL_L2_PERSON",
                    "TAX_YEAR": "2024",
                    "PF_15_G_PAID_RECIP_NAME_ORG_L1": "CIVIC RESEARCH INSTITUTE INC",
                    "PF_15_G_PAID_RECIP_NAME_ORG_L2": "ATTN: SENTINEL_RECIP_L2",
                    "PF_15_G_PAID_RECIP_ADDR_STATE": "DC",
                    "PF_15_G_PAID_RECIP_NAME_PERS": None,
                    "PF_15_G_PAID_RECIP_STAT": "PC",
                },
                # Planted individual recipient row -> MUST DROP 100%!
                {
                    "ORG_EIN": "131684331",
                    "ORG_NAME_L1": "FORD FOUNDATION",
                    "ORG_NAME_L2": "C/O SENTINEL_L2_PERSON",
                    "TAX_YEAR": "2024",
                    "PF_15_G_PAID_RECIP_NAME_ORG_L1": "STRAY ORG TEXT",
                    "PF_15_G_PAID_RECIP_NAME_ORG_L2": None,
                    "PF_15_G_PAID_RECIP_ADDR_STATE": "NY",
                    "PF_15_G_PAID_RECIP_NAME_PERS": "SENTINEL_PRIVATE_SCHOLAR",
                    "PF_15_G_PAID_RECIP_STAT": "I",
                },
                # Planted placeholder row -> MUST DROP!
                {
                    "ORG_EIN": "131684331",
                    "ORG_NAME_L1": "FORD FOUNDATION",
                    "ORG_NAME_L2": None,
                    "TAX_YEAR": "2024",
                    "PF_15_G_PAID_RECIP_NAME_ORG_L1": "SEE STATEMENT",
                    "PF_15_G_PAID_RECIP_NAME_ORG_L2": None,
                    "PF_15_G_PAID_RECIP_ADDR_STATE": "NY",
                    "PF_15_G_PAID_RECIP_NAME_PERS": "",
                    "PF_15_G_PAID_RECIP_STAT": "PC",
                },
            ]
        ),
        pf24_path,
    )

    # 2025 PF-P15-T01 (29-column drift: PF_15_G_PAID_RECIP_STAT omitted!)
    pf25_path = tmp_path / "PF-P15-T01-2025.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "ORG_EIN": "131684331",
                    "ORG_NAME_L1": "FORD FOUNDATION",
                    "ORG_NAME_L2": "C/O SENTINEL_2025_L2",
                    "TAX_YEAR": "2025",
                    "PF_15_G_PAID_RECIP_NAME_ORG_L1": "CIVIC RESEARCH INSTITUTE INC",
                    "PF_15_G_PAID_RECIP_NAME_ORG_L2": None,
                    "PF_15_G_PAID_RECIP_ADDR_STATE": "DC",
                    "PF_15_G_PAID_RECIP_NAME_PERS": "",
                }
            ]
        ),
        pf25_path,
    )

    # Schedule R Part II with controlled_512=1 and anomalous same-as-filer EIN!
    sr2_path = tmp_path / "SR-P02-T01-2024.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "ORG_EIN": "131684331",
                    "ORG_NAME_L1": "FORD FOUNDATION",
                    "ORG_NAME_L2": "C/O SENTINEL_SR_L2",
                    "TAX_YEAR": "2024",
                    "SR_02_RLTD_ORG_EIN": "521234567",
                    "SR_02_RLTD_ORG_NAME_L1": "FORD ACTION FUND INC",
                    "SR_02_RLTD_ORG_NAME_L2": "C/O SENTINEL_RLTD_L2",
                    "SR_02_RLTD_ORG_ADDR_STATE": "NY",
                    "SR_02_RLTD_ORG_CTRL_512_X": "1",
                },
                {
                    "ORG_EIN": "131684331",
                    "ORG_NAME_L1": "FORD FOUNDATION",
                    "ORG_NAME_L2": None,
                    "TAX_YEAR": "2024",
                    "SR_02_RLTD_ORG_EIN": "131684331",  # same_as_filer anomaly!
                    "SR_02_RLTD_ORG_NAME_L1": "FORD AFFILIATE CENTER",
                    "SR_02_RLTD_ORG_NAME_L2": None,
                    "SR_02_RLTD_ORG_ADDR_STATE": "NY",
                    "SR_02_RLTD_ORG_CTRL_512_X": "0",
                },
            ]
        ),
        sr2_path,
    )

    conn = NccsDarkMoneyConnector()
    assert "ORG_NAME_L2" in NCCS_FORBIDDEN_PII_COLUMNS
    assert "PF_15_G_PAID_RECIP_NAME_PERS" in NCCS_FORBIDDEN_PII_COLUMNS
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "nccs_pf_p15:2024": _pin(pf24_path, "irs990_grant_org"),
                "nccs_pf_p15:2025": _pin(pf25_path, "irs990_grant_org"),
                "nccs_sr_p02:2024": _pin(sr2_path, "irs_eo_bmf"),
            },
        )
    )
    _assert_wave3a_contract_clean(conn, out)

    blob = _serialize_output_text(out)
    for forbidden in (
        "SENTINEL_L2_PERSON",
        "SENTINEL_RECIP_L2",
        "SENTINEL_PRIVATE_SCHOLAR",
        "SENTINEL_2025_L2",
        "SENTINEL_SR_L2",
        "SENTINEL_RLTD_L2",
        "SEE STATEMENT",
        "STRAY ORG TEXT",
    ):
        assert forbidden not in blob, f"Leaked forbidden PII/placeholder: {forbidden}"

    rels = out.rel_claim.to_pylist()
    pf_grants = [r for r in rels if r["relationship_type"] == "granted_to"]
    assert len(pf_grants) == 1
    assert pf_grants[0]["valid_from"] == date(2024, 1, 1)
    assert pf_grants[0]["valid_through"] == date(2025, 12, 31)
    assert pf_grants[0]["observation_count"] == 2

    ctrl = [r for r in rels if r["relationship_type"] == "controlled_by_exempt_org"]
    assert len(ctrl) == 1
    assert ctrl[0]["subject_identifier"] == "521234567"  # controlled -> controlling!
    assert ctrl[0]["object_identifier"] == "131684331"

    # Same-as-filer EIN anomaly queued cleanly.
    assert any(r["ruling"] == "schedule-r-ein-hygiene-held" for r in out.judgement_or_queue.to_pylist())


# ---------------------------------------------------------------------------
# 4. FacSamSbirConnector tests (Planted PII: 12 FAC + 66 SAM POCs + 2J + 10 SBIR + CMS 'I' & SNF TRUST!)
# ---------------------------------------------------------------------------


def test_fac_sam_sbir_cms_planted_pii_zero_leaks_and_pipe_split(tmp_path: Path) -> None:
    assert len(FAC_STRIPPED_PII_COLUMNS) == 12
    assert len(SBIR_STRIPPED_PII_COLUMNS) == 10
    assert len(CMS_PECOS_STRIPPED_PII_COLUMNS) == 4

    # 1. FAC CSV.GZ with all 12 PII cols planted
    fac_headers = [
        "report_id", "auditee_uei", "audit_year", "auditee_name", "auditee_state",
        "auditee_ein", "auditor_ein", "is_public", "resubmission_status",
        "is_multiple_eins", "is_additional_ueis",
        *sorted(FAC_STRIPPED_PII_COLUMNS),
    ]
    fac_row = [
        "2025-12-GSAFAC-000001", "C111ATT311C8", "2025", "K & K CONSTRUCTION SUPPLY INC", "CA",
        "680433481", "991112223", "t", "most_recent", "f", "f",
        *[f"FAC_PII_{i}_{col}" for i, col in enumerate(sorted(FAC_STRIPPED_PII_COLUMNS))],
    ]
    p_fac = _write_csv_gz(tmp_path / "fac_2025_ay_general.csv.gz", fac_headers, [fac_row])

    # 2. SAM V2 pipe-delimited .dat with unescaped quote in legal name, ALL 66 POC cols 46..111 planted, AND a 2J Sole Proprietor!
    def _sam_row(uei: str, cage: str, name: str, dba: str, struct_code: str, poc_tag: str) -> str:
        cols = [""] * 142
        cols[0] = uei
        cols[3] = cage
        cols[5] = "A"
        cols[11] = name
        cols[12] = dba
        cols[18] = "CA"
        cols[21] = "USA"
        cols[27] = struct_code
        cols[31] = "2X~XS"
        for i in range(46, 112):
            cols[i] = f"SAM_POC_{poc_tag}_{i}"
        cols[141] = "!end"
        return "|".join(cols)

    sam_text = "\n".join(
        [
            "BOF PUBLIC V2 00000000 20261206 0000002 0000001",
            _sam_row("C111ATT311C8", "53YC5", 'K & K "QUOTED" CONSTRUCTION INC', "K&K SUPPLY", "2L", "CORP"),
            _sam_row("S222SOLE2222", "9Z9Z9", "SENTINEL_SOLE_PROPRIETOR_JANE", "", "2J", "SOLE"),
            "EOF PUBLIC V2 00000000 20261206 0000002 0000001",
        ]
    )
    p_sam = _write_zip_text(tmp_path / "sam_public_utf8_monthly_v2_20261206.zip", "SAM_PUBLIC_UTF-8_MONTHLY_V2_20261206.dat", sam_text)

    # 3. SBIR CSV.GZ with UTF-8 BOM + ALL 10 PI/contact PII cols planted
    sbir_headers = ["\ufeffCompany", "UEI", "Duns", "State", *sorted(SBIR_STRIPPED_PII_COLUMNS)]
    sbir_row = [
        "DOTTIR LABS INC", "DOTT12345678", "00-131-6561", "MA",
        *[f"SBIR_PII_{i}_{col}" for i, col in enumerate(sorted(SBIR_STRIPPED_PII_COLUMNS))],
    ]
    p_sbir = _write_csv_gz(tmp_path / "sbir_sttr_award_data_no_abstract.csv.gz", sbir_headers, [sbir_row])

    # 4. CMS PECOS SNF owners with:
    #    - TYPE - OWNER == 'I' (MUST DROP 100%, zero FIRST/MIDDLE/LAST/TITLE leak!)
    #    - TYPE - OWNER == 'O' with TRUST OR TRUSTEE - OWNER == 'Y' (MUST stay internal_evidence_only!)
    #    - TYPE - OWNER == 'O' corporate owner (publishable!)
    cms_headers = [
        "ASSOCIATE ID", "ORGANIZATION NAME", "ASSOCIATE ID - OWNER", "TYPE - OWNER",
        "ROLE CODE - OWNER", "ROLE TEXT - OWNER", "ASSOCIATION DATE - OWNER",
        "FIRST NAME - OWNER", "MIDDLE NAME - OWNER", "LAST NAME - OWNER", "TITLE - OWNER",
        "ORGANIZATION NAME - OWNER", "STATE - OWNER", "PERCENTAGE OWNERSHIP", "TRUST OR TRUSTEE - OWNER",
    ]
    cms_rows = [
        ["6103733167", "WINDSOR POINT INC", "3173798428", "I", "34", "5% OR GREATER DIRECT OWNERSHIP INTEREST", "07/01/2022", "SENTINEL_CMS_FIRST", "Q", "SENTINEL_CMS_LAST", "SENTINEL_CMS_TITLE", "", "CA", "50", "N"],
        ["6103733167", "WINDSOR POINT INC", "0143493197", "O", "34", "5% OR GREATER DIRECT OWNERSHIP INTEREST", "03/28/2021", "", "", "", "", "SMITH REVOCABLE SNF TRUST", "FL", "60", "Y"],
        ["6103733167", "WINDSOR POINT INC", "0998877665", "O", "35", "5% OR GREATER INDIRECT OWNERSHIP INTEREST", "05/01/2023", "", "", "", "", "APEX HEALTHCARE HOLDINGS LLC", "DE", "40", "N"],
    ]
    p_cms = _write_csv_gz(tmp_path / "cms_pecos_skilled_nursing_facility_all_owners.csv.gz", cms_headers, cms_rows)

    conn = FacSamSbirConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "fac_general": _pin(p_fac, "sam"),
                "sam_public_v2": _pin(p_sam, "sam"),
                "sbir_awards": _pin(p_sbir, "sam"),
                "cms_pecos_owners:snf": _pin(p_cms, "cms_pac_id"),
            },
        )
    )
    _assert_wave3a_contract_clean(conn, out)

    blob = _serialize_output_text(out)
    assert "FAC_PII_" not in blob
    assert "SAM_POC_" not in blob
    assert "SENTINEL_SOLE_PROPRIETOR_JANE" not in blob
    assert "S222SOLE2222" not in blob
    assert "SBIR_PII_" not in blob
    assert "SENTINEL_CMS_FIRST" not in blob
    assert "SENTINEL_CMS_LAST" not in blob
    assert "SENTINEL_CMS_TITLE" not in blob
    assert "3173798428" not in blob

    # Verify pipe-split handled unescaped quotes, emitted cage & duns & ein strictly non-primary!
    obs_by_anchor = {(r["anchor_system"], r["anchor_identifier"]): r for r in out.entity_obs.to_pylist()}
    assert obs_by_anchor[("sam", "C111ATT311C8")]["canonical_name"] == 'K & K "QUOTED" CONSTRUCTION INC'
    assert obs_by_anchor[("cms_pac_id", "0143493197")]["audience"] == "internal_evidence_only"
    assert obs_by_anchor[("cms_pac_id", "0998877665")]["audience"] == "publishable"

    claims = {(r["anchor_system"], r["anchor_identifier"], r["source_system"], r["source_identifier"], r["is_primary"]) for r in out.id_claim.to_pylist()}
    assert ("sam", "C111ATT311C8", "cage", "53YC5", False) in claims
    assert ("sam", "C111ATT311C8", "ein", "680433481", False) in claims
    assert ("sam", "DOTT12345678", "duns", "001316561", False) in claims

    # Verify SNF trust edge stays internal_evidence_only while corporate indirect owner is publishable!
    rels_by_subj = {r["subject_identifier"]: r for r in out.rel_claim.to_pylist()}
    assert rels_by_subj["0143493197"]["audience"] == "internal_evidence_only"
    assert rels_by_subj["0998877665"]["audience"] == "publishable"


# ---------------------------------------------------------------------------
# 5. DolForm5500Connector tests
# ---------------------------------------------------------------------------


def test_dol_form5500_connector_non_merge_plan_keys_and_pii_strip(tmp_path: Path) -> None:
    assert len(DOL_F5500_STRIPPED_PII_COLUMNS) == 15
    f5500_headers = [
        "ACK_ID", "FORM_PLAN_YEAR_BEGIN_DATE", "FORM_TAX_PRD", "PLAN_NAME",
        "SPONS_DFE_EIN", "SPONS_DFE_PN", "SPONSOR_DFE_NAME", "SPONS_DFE_LOC_US_STATE",
        *sorted(DOL_F5500_STRIPPED_PII_COLUMNS),
    ]
    f5500_row = [
        "20260225ACK001", "2025-01-01", "2025-12-31", "ACME CORP 401K PLAN",
        "261640968", "1", "ACME CORP", "CA",
        *[f"DOL_PII_{i}" for i in range(len(DOL_F5500_STRIPPED_PII_COLUMNS))],
    ]
    buf1 = io.StringIO()
    csv.writer(buf1).writerows([f5500_headers, f5500_row])
    p_5500 = _write_zip_text(tmp_path / "dol_ebsa_f_5500_2025_latest.zip", "f_5500_2025_latest.csv", buf1.getvalue())

    sch_c_csv = "\n".join(
        [
            "ACK_ID,ROW_ORDER,PROVIDER_OTHER_NAME,PROVIDER_OTHER_EIN,PROVIDER_OTHER_US_STATE,PROVIDER_OTHER_SRVC_CODES",
            "20260225ACK001,1,FIDELITY INVESTMENTS INSTITUTIONAL,042647786,MA,15 64",
        ]
    )
    p_schc = _write_zip_text(tmp_path / "dol_ebsa_f_sch_c_part1_item2_2025_latest.zip", "F_SCH_C_PART1_ITEM2_2025_latest.csv", sch_c_csv)

    base = _write_base_tables(
        tmp_path / "base",
        orgs=[
            {"org_id": "org:sec_acme00000001", "canonical_name": "ACME CORP", "org_kind": "sec_registrant", "parent_org_id": None, "state": "CA", "country": "US", "status": "active", "audience": "publishable"},
            {"org_id": "org:crd_fid000000002", "canonical_name": "FIDELITY INVESTMENTS INSTITUTIONAL", "org_kind": "sec_adviser", "parent_org_id": None, "state": "MA", "country": "US", "status": "active", "audience": "publishable"},
        ],
        ids=[
            {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000012345", "person_id": None, "org_id": "org:sec_acme00000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            {"entity_kind": "organization", "source_system": "ein", "source_identifier": "261640968", "person_id": None, "org_id": "org:sec_acme00000001", "is_primary": False, "valid_from": None, "valid_through": None, "audience": "publishable"},
            {"entity_kind": "organization", "source_system": "sec_crd", "source_identifier": "104590", "person_id": None, "org_id": "org:crd_fid000000002", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            {"entity_kind": "organization", "source_system": "ein", "source_identifier": "042647786", "person_id": None, "org_id": "org:crd_fid000000002", "is_primary": False, "valid_from": None, "valid_through": None, "audience": "publishable"},
        ],
    )

    conn = DolForm5500Connector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base,
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "dol_f5500": _pin(p_5500, "dol_ebsa_ein_pn"),
                "dol_sch_c_item2": _pin(p_schc, "dol_ebsa_ein_pn"),
            },
        )
    )
    _assert_wave3a_contract_clean(conn, out)

    blob = _serialize_output_text(out)
    assert "DOL_PII_" not in blob

    claims = out.id_claim.to_pylist()
    assert len(claims) == 1
    assert claims[0]["source_system"] == "dol_ebsa_ein_pn"
    assert claims[0]["source_identifier"] == "261640968-001"
    assert claims[0]["is_primary"] is False

    rels = out.rel_claim.to_pylist()
    assert len(rels) == 1
    assert rels[0]["relationship_type"] == "plan_service_provider_for"
    assert rels[0]["subject_system"] == "sec_crd"
    assert rels[0]["object_system"] == "dol_ebsa_ein_pn"
    assert rels[0]["object_identifier"] == "261640968-001"
    assert rels[0]["audience"] == "publishable"


# ---------------------------------------------------------------------------
# 6. PcaobFormApConnector tests
# ---------------------------------------------------------------------------


def test_pcaob_form_ap_multiline_csv_and_zero_partner_signer_pii_leak(tmp_path: Path) -> None:
    assert "Signed Phone Number" in PCAOB_STRIPPED_PII_COLUMNS
    assert "Engagement Partner Last Name" in PCAOB_STRIPPED_PII_COLUMNS

    # Real PCAOB col 20 has an embedded newline inside quotes!
    pcaob_csv = (
        'Form Filing ID,Latest Form AP Filing,Firm ID,Firm Name,Firm Other Name,Firm Country,'
        'Audit Report Type,Issuer CIK,"Issuer Ticker \n(Not Available)",Issuer CIK None,'
        'Audit Report Date,Engagement Partner Last Name,Engagement Partner First Name,'
        'Firm Issuing State,Signed Last Name,Signed First Name,Signed Phone Number,Signed Email Address\n'
        '1,1,248,"Grant Thornton LLP","GT US","United States","Issuer",0001633408,"",false,'
        '"1/31/2024 12:00:00 AM","SENTINEL_PARTNER_LAST","SENTINEL_PARTNER_FIRST","New York",'
        '"SENTINEL_SIGNER_LAST","SENTINEL_SIGNER_FIRST","13128560200","SENTINEL@gt.com"\n'
        '2,0,248,"Grant Thornton LLP","","United States","Issuer",0009999999,"",false,'
        '"1/31/2023 12:00:00 AM","SUPERSEDED","ROW","New York","X","Y","000","sup@gt.com"\n'
    )
    p_pcaob = _write_zip_text(tmp_path / "FirmFilings.zip", "FirmFilings.csv", pcaob_csv)

    base = _write_base_tables(
        tmp_path / "base",
        orgs=[
            {"org_id": "org:sec_inv000000001", "canonical_name": "INVESCO TRUST", "org_kind": "sec_registrant", "parent_org_id": None, "state": "NY", "country": "US", "status": "active", "audience": "publishable"},
        ],
        ids=[
            {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0001633408", "person_id": None, "org_id": "org:sec_inv000000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
        ],
    )

    conn = PcaobFormApConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base,
            scratch_dir=tmp_path / "scratch",
            input_pins={"pcaob_form_ap": _pin(p_pcaob, "pcaob_firm_id")},
        )
    )
    _assert_wave3a_contract_clean(conn, out)

    blob = _serialize_output_text(out)
    for forbidden in (
        "SENTINEL_PARTNER_LAST",
        "SENTINEL_PARTNER_FIRST",
        "SENTINEL_SIGNER_LAST",
        "SENTINEL_SIGNER_FIRST",
        "13128560200",
        "SENTINEL@gt.com",
        "0009999999",  # superseded amendment skipped!
    ):
        assert forbidden not in blob

    assert out.entity_obs.num_rows == 1
    assert out.entity_obs.to_pylist()[0]["anchor_identifier"] == "248"
    assert out.entity_obs.to_pylist()[0]["state"] == "NY"
    rels = out.rel_claim.to_pylist()
    assert len(rels) == 1
    assert rels[0]["relationship_type"] == "audited_by"
    assert rels[0]["subject_system"] == "sec"
    assert rels[0]["subject_identifier"] == "0001633408"
    assert rels[0]["object_system"] == "pcaob_firm_id"
    assert rels[0]["object_identifier"] == "248"
    assert rels[0]["audience"] == "publishable"


# ---------------------------------------------------------------------------
# 7. FccBdcIpedsConnector tests
# ---------------------------------------------------------------------------


def test_fcc_bdc_telecom_child_to_parent_and_ipeds_university_president(tmp_path: Path) -> None:
    # Build official-style Excel workbook for FCC BDC
    xlsx_path = tmp_path / "fcc_official_box_bdc_provider_id_table.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "provideridtable"
    ws.append(["Provider Name", "Holding Company", "Operation Type", "FRN", "Provider ID"])
    ws.append(["AtLink Subsidiary LLC", "Comcast Corporation", "Non-ILEC", "0016085920", 290004])
    ws.append(["Comcast Corporation", "Comcast Corporation", "ILEC", "0003768165", 100001])  # self-holding -> skipped
    ws.append(["Bad Zero Telecom", "Comcast Corporation", "Non-ILEC", "0000000000", 999999])  # all-zero FRN -> held!
    # Cycle A <-> B
    ws.append(["Cycle Telco Alpha LLC", "Cycle Telco Beta LLC", "Non-ILEC", "0011111111", 500001])
    ws.append(["Cycle Telco Beta LLC", "Cycle Telco Alpha LLC", "Non-ILEC", "0022222222", 500002])
    wb.save(xlsx_path)

    # IPEDS HD2024 ZIP
    hd_csv = "\n".join(
        [
            "UNITID,INSTNM,IALIAS,STABBR,CHFNM,CHFTITLE,EIN,OPEID",
            '100654,"Alabama A & M University","AAMU",AL,"Dr. Daniel K. Wims","President","636001097 ","00100200  "',
            '100663,"Vacant Admin College","-2",AL,"Vacant","President","636005396 ","00105200  "',
        ]
    )
    p_ipeds = _write_zip_text(tmp_path / "HD2024.zip", "HD2024.csv", hd_csv)

    conn = FccBdcIpedsConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "fcc_bdc_providers": _pin(xlsx_path, "fcc_frn"),
                "ipeds_hd:2024": _pin(p_ipeds, "ipeds_unitid"),
            },
        )
    )
    _assert_wave3a_contract_clean(conn, out)

    rels = out.rel_claim.to_pylist()
    tel = [r for r in rels if r["relationship_type"] == "telecom_holding_subsidiary_of"]
    assert len(tel) == 1
    assert tel[0]["subject_system"] == "fcc_frn"
    assert tel[0]["subject_identifier"] == "0016085920"  # child (leading zero preserved!)
    assert tel[0]["object_system"] == "fcc_frn"
    assert tel[0]["object_identifier"] == "0003768165"  # parent!
    assert tel[0]["audience"] == "publishable"

    pres = [r for r in rels if r["relationship_type"] == "university_president_of"]
    assert len(pres) == 1  # Vacant skipped!
    assert pres[0]["subject_system"] == "person_mention"
    assert pres[0]["subject_mention_text"] == "Dr. Daniel K. Wims"
    assert pres[0]["object_system"] == "ipeds_unitid"
    assert pres[0]["object_identifier"] == "100654"
    assert pres[0]["audience"] == "internal_evidence_only"

    # Bad FRN + 2 SCC cycle edges held!
    rulings_emitted = {r["ruling"] for r in out.judgement_or_queue.to_pylist()}
    assert "usac-frn-invalid-held" in rulings_emitted
    assert "usac-frn-corroboration-review" in rulings_emitted


# ---------------------------------------------------------------------------
# 8. Cross-connector Symlink & Remote-URI Fail-Closed Refusal
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("conn_cls", "pin_key", "system"),
    [
        (FedNicConnector, "fed_nic_attributes_active", "fed_rssd"),
        (GleifCrosswalkConnector, "gleif_bic", "bic"),
        (NccsDarkMoneyConnector, "nccs_pf_p15", "irs990_grant_org"),
        (FacSamSbirConnector, "sam_public_v2", "sam"),
        (DolForm5500Connector, "dol_f5500", "dol_ebsa_ein_pn"),
        (PcaobFormApConnector, "pcaob_form_ap", "pcaob_firm_id"),
        (FccBdcIpedsConnector, "fcc_bdc_providers", "fcc_frn"),
    ],
)
def test_all_wave3a_connectors_refuse_symlinks_and_remote_uris(
    tmp_path: Path,
    conn_cls: type[Any],
    pin_key: str,
    system: str,
) -> None:
    target = tmp_path / "real.dat"
    target.write_text("dummy", encoding="utf-8")
    sym = tmp_path / "sym.dat"
    sym.symlink_to(target)

    conn = conn_cls()
    with pytest.raises(ValueError, match="symlink"):
        conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s1",
                input_pins={pin_key: _pin(sym, system)},
            )
        )

    remote_pin = ConnectorInputPin(
        system=system,
        provenance="retained",
        path=Path("https://example.invalid/data.zip"),
        sha256="a" * 64,
        observed_at="2026-12-25T12:00:00Z",
        scope="test:remote",
    )
    with pytest.raises(ValueError, match="remote URI"):
        conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s2",
                input_pins={pin_key: remote_pin},
            )
        )


# ---------------------------------------------------------------------------
# 9. Optional Bounded Real-File Smoke Test (skips cleanly in CI if artifacts absent)
# ---------------------------------------------------------------------------


def test_optional_bounded_real_file_smoke(tmp_path: Path) -> None:
    """Smoke-test real FCC BDC Excel & IPEDS HD2024 ZIP when staged locally via env var or relative artifacts/."""
    env_dir = os.environ.get("SPICYENTITIES_GREEDY_GOAL_DIR")
    if env_dir:
        stage = Path(env_dir)
    else:
        # Resolve cleanly relative to repo / worktree parent without hardcoding any private host path.
        parents = Path(__file__).resolve().parents
        stage = next(
            (
                parents[idx] / "artifacts" / "spicyentities-greedy-goal-20261225"
                for idx in (2, 3)
                if idx < len(parents) and (parents[idx] / "artifacts" / "spicyentities-greedy-goal-20261225").is_dir()
            ),
            parents[2] / "artifacts" / "spicyentities-greedy-goal-20261225",
        )

    fcc_xlsx = stage / "lane_g7_wave3_deep" / "data" / "public_release" / "fcc_telecom" / "fcc_official_box_bdc_provider_id_table.xlsx"
    ipeds_zip = stage / "lane_g3_revolving_door" / "ipeds" / "HD2024.zip"
    if not (fcc_xlsx.is_file() and ipeds_zip.is_file()):
        pytest.skip("Local staged Tier-0 artifacts not present in this environment")

    conn = FccBdcIpedsConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "smoke",
            input_pins={
                "fcc_bdc_providers": _pin(fcc_xlsx, "fcc_frn"),
                "ipeds_hd:2024": _pin(ipeds_zip, "ipeds_unitid"),
            },
        )
    )
    _assert_wave3a_contract_clean(conn, out)
    assert out.entity_obs.num_rows > 10_000
    assert out.rel_claim.num_rows > 7_500
