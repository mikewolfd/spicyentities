"""Comprehensive unit, planted-PII negative-control, security, and schema tests for Wave 3A Tier-0 bridge connectors."""

from __future__ import annotations

import csv
import gzip
import io
import os
import re
import struct
import zipfile
from datetime import date
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import connector_engine, guards, schema_contract as sc
from spicyentities.connector_engine import (
    EngineOptions,
    UnissuedAnchorError,
    run_connectors,
)
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    ConnectorSpec,
    validate_connector_registration,
)
from spicyentities.connectors import _wave3a_zip
from spicyentities.connectors.dol_form5500 import (
    DOL_F5500_STRIPPED_PII_COLUMNS,
    DolForm5500Connector,
)
from spicyentities.connectors.epa_tri import EpaTriConnector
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
from spicyentities.ledger import Anchor, issue, load_ledger
from tests.test_connector_cms_owners import _build_frozen_base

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
            # Two disjoint SCC cycles (4004 <-> 5005) and (6006 <-> 7007) connected by bridge 5005 -> 6006!
            # Plus inverted attribute dates (20220101..20200101) & non-US ISO-3/name country mapping!
            '4004,"01/01/2022 00:00:00","01/01/2020 00:00:00",1,BHC,"CYCLE BANK A   ","CYCLE A",,"AUSTRIA",0,0,0,0,20220101,20200101',
            '5005,"01/01/2015 00:00:00","12/31/9999 00:00:00",1,BHC,"CYCLE BANK B   ","CYCLE B",,"IRELAND",0,0,0,0,20150101,99991231',
            '6006,"01/01/2015 00:00:00","12/31/9999 00:00:00",1,BHC,"CYCLE BANK C   ","CYCLE C",,"UNKNOWN_LAND",0,0,0,0,20150101,99991231',
            '7007,"01/01/2015 00:00:00","12/31/9999 00:00:00",1,BHC,"CYCLE BANK D   ","CYCLE D",TX,"UNITED STATES",0,0,0,0,20150101,99991231',
            # Base conflict RSSD 8008: matches fdic_cert=10057 but clashes with base fed_rssd/lei -> must quarantine & continue!
            '8008,"01/01/2018 00:00:00","12/31/9999 00:00:00",0,NMB,"CONFLICT BANK   ","CONF BK",NY,"UNITED STATES",10057,0,888777666,549300CONFLICT123456,20180101,99991231',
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
            # Non-overlapping historical reversal (1001->3003 in 2005..2010, 3003->1001 in 2015..2020) -> MUST NOT quarantine!
            '3003,1001,"01/01/2005 00:00:00",1,1,100.00,"12/31/2010 00:00:00",20050101,20101231',
            '1001,3003,"01/01/2015 00:00:00",1,1,100.00,"12/31/2020 00:00:00",20150101,20201231',
            # Two disjoint cycles connected by bridge edge 5005 -> 6006 (parent=6006, child=5005)!
            '4004,5005,"01/01/2018 00:00:00",1,1,100.00,"12/31/9999 00:00:00",20180101,99991231',
            '5005,4004,"01/01/2018 00:00:00",1,1,100.00,"12/31/9999 00:00:00",20180101,99991231',
            '6006,5005,"01/01/2018 00:00:00",1,1,100.00,"12/31/9999 00:00:00",20180101,99991231',
            '6006,7007,"01/01/2018 00:00:00",1,1,100.00,"12/31/9999 00:00:00",20180101,99991231',
            '7007,6006,"01/01/2018 00:00:00",1,1,100.00,"12/31/9999 00:00:00",20180101,99991231',
            # Edge touching quarantined RSSD 8008 -> MUST be skipped!
            '1001,8008,"01/01/2019 00:00:00",1,1,100.00,"12/31/9999 00:00:00",20190101,99991231',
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

    # Base already has Alpha National Bank by fdic_cert=10057 + lei=549300ALPHA000000012 (so 8008 conflicts on LEI!),
    # plus another base org already holding ein=370274860 (so 9009's shared EIN is skipped cleanly!).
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
            },
            {
                "org_id": "org:other00000000002",
                "canonical_name": "EXISTING EIN HOLDER CORP",
                "org_kind": "sec_registrant",
                "parent_org_id": None,
                "state": "DE",
                "country": "US",
                "status": "active",
                "audience": "publishable",
            },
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
            },
            {
                "entity_kind": "organization",
                "source_system": "lei",
                "source_identifier": "549300ALPHA000000012",
                "person_id": None,
                "org_id": "org:fdic000000000001",
                "is_primary": False,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "organization",
                "source_system": "sec",
                "source_identifier": "0000012345",
                "person_id": None,
                "org_id": "org:other00000000002",
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "organization",
                "source_system": "ein",
                "source_identifier": "370274860",
                "person_id": None,
                "org_id": "org:other00000000002",
                "is_primary": False,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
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

    # Verify trailing spaces stripped, ISO country lookup (AT/IE/None — never naive [:2]!), inverted dates normalized!
    obs_by_rssd = {r["anchor_identifier"]: r for r in out.entity_obs.to_pylist()}
    assert obs_by_rssd["1001"]["canonical_name"] == "ALPHA FINANCIAL HOLDINGS INC"
    assert obs_by_rssd["9009"]["status"] == "inactive"
    assert obs_by_rssd["4004"]["country"] == "AT"  # Austria -> AT (not AU!)
    assert obs_by_rssd["5005"]["country"] == "IE"  # Ireland -> IE (not IR!)
    assert obs_by_rssd["6006"]["country"] is None  # Unmapped -> None!
    assert "2002" not in obs_by_rssd  # Attached onto existing base fdic_cert:10057 instead of duplicate mint!
    assert "8008" not in obs_by_rssd  # Quarantined conflict MUST NOT fall through to mint!

    claims = {(r["anchor_system"], r["anchor_identifier"], r["source_system"], r["source_identifier"], r["is_primary"]) for r in out.id_claim.to_pylist()}
    assert ("fdic_cert", "10057", "fed_rssd", "2002", False) in claims
    assert ("fed_rssd", "1001", "ein", "007504407", False) in claims  # zero-padded to 9 digits!
    assert ("fed_rssd", "1001", "lei", "54930067OMWEWTHVDO95", False) in claims
    assert ("fed_rssd", "3003", "ncua_charter", "1851", False) in claims
    assert not any(c[2] == "ein" and c[3] in {"0", "000000000", "370274860", "888777666"} for c in claims)

    # Verify bank_holding_subsidiary_of strictly child -> parent, M&A transformations kept OUT,
    # bridge edge 5005 -> 6006 & non-overlapping historical reversal preserved, cycles & quarantined 8008 excluded!
    rels = {(r["subject_identifier"], r["object_identifier"]): r for r in out.rel_claim.to_pylist()}
    assert ("2002", "1001") in rels  # child -> parent!
    assert ("1001", "2002") not in rels
    assert rels[("2002", "1001")]["relationship_type"] == "bank_holding_subsidiary_of"
    assert ("9009", "2002") not in rels  # M&A transformation MUST NOT enter bank_holding_subsidiary_of!
    assert ("5005", "6006") in rels  # Bridge between disjoint SCCs preserved!
    assert ("1001", "3003") in rels and ("3003", "1001") in rels  # Non-overlapping historical reversal preserved!
    assert ("4004", "5005") not in rels and ("5005", "4004") not in rels
    assert ("6006", "7007") not in rels and ("7007", "6006") not in rels
    assert ("8008", "1001") not in rels
    assert out.judgement_or_queue.num_rows == 5  # 4 cycle edges + 1 base-conflict RSSD 8008!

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
    lei_c = "549300SHAREDQCC00099"
    cik_a = "0001093557"
    cik_b = "0001582636"

    base = _write_base_tables(
        tmp_path / "base",
        orgs=[
            {"org_id": "org:lei_a00000000001", "canonical_name": "ALPHA CORP", "org_kind": "gleif_legal_entity", "parent_org_id": None, "state": "DE", "country": "US", "status": "active", "audience": "publishable"},
            {"org_id": "org:sec_a00000000002", "canonical_name": "ALPHA CORP", "org_kind": "sec_registrant", "parent_org_id": None, "state": "DE", "country": "US", "status": "active", "audience": "publishable"},
            {"org_id": "org:sec_b00000000003", "canonical_name": "BETA INC", "org_kind": "sec_registrant", "parent_org_id": None, "state": "CA", "country": "US", "status": "active", "audience": "publishable"},
            {"org_id": "org:lei_c00000000004", "canonical_name": "GAMMA LLC", "org_kind": "gleif_legal_entity", "parent_org_id": None, "state": "NY", "country": "US", "status": "active", "audience": "publishable"},
        ],
        ids=[
            {"entity_kind": "organization", "source_system": "lei", "source_identifier": lei_a, "person_id": None, "org_id": "org:lei_a00000000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            {"entity_kind": "organization", "source_system": "sec", "source_identifier": cik_a, "person_id": None, "org_id": "org:sec_a00000000002", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            {"entity_kind": "organization", "source_system": "sec", "source_identifier": cik_b, "person_id": None, "org_id": "org:sec_b00000000003", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            {"entity_kind": "organization", "source_system": "lei", "source_identifier": lei_c, "person_id": None, "org_id": "org:lei_c00000000004", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
        ],
    )

    p_permid = _write_zip_text(tmp_path / "gleif_permid.zip", "lei-permid.csv", f"LEI,PermID\n{lei_a},5000685881\n")
    # Shared QCC across two base LEIs (QKYS999999) MUST be skipped cleanly so Stage 4A never poisons open_held_keys!
    p_qcc = _write_zip_text(
        tmp_path / "gleif_qcc.zip",
        "lei-qcc.csv",
        f"LEI,QCC\n{lei_a},QKYS4PT7M2\n{lei_a},QKYS999999\n{lei_c},QKYS999999\n",
    )
    p_bic = _write_zip_text(tmp_path / "gleif_bic.zip", "lei-bic.csv", f"LEI,BIC\n{lei_a},LBTCUS44XXX\n")
    p_osid = _write_zip_text(tmp_path / "gleif_osid.zip", "lei-osid.csv", f"LEI,OpenSupplyHubID,OpenSupplyHubEntityLevel\n{lei_a},NG20243271RKM4D,Site\n")

    # Zenodo 25470584 parquet inside ZIP:
    # - (cik_a, lei_a): both exist on separate base orgs -> routes to non-poisoning org_mention review_queue proposal!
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
    assert not any(c[3] == "QKYS999999" for c in claims)  # Shared multi-holder QCC skipped!
    assert ("lei", lei_a, "bic", "LBTCUS44XXX", False) in claims
    assert ("sec", cik_b, "lei", lei_b, False) in claims
    assert not any(c[2] == "osid" for c in claims)  # Unregistered scheme skipped cleanly!

    # Cross-entity CIK <-> LEI routes to non-poisoning org_mention review_queue proposal (ZERO Stage 4C quarantine!)
    jdgs = out.judgement_or_queue.to_pylist()
    assert len(jdgs) == 1
    assert jdgs[0]["record_kind"] == "review_queue"
    assert jdgs[0]["left_source_system"] == "org_mention"
    assert jdgs[0]["right_source_system"] is None
    assert jdgs[0]["verdict_or_proposed"] == "positive"
    assert jdgs[0]["category"] == "zenodo-cik-lei-merge-proposal"
    assert lei_a in jdgs[0]["rationale_or_detail"]
    assert cik_a in jdgs[0]["rationale_or_detail"]
    assert "org:lei_a00000000001" in jdgs[0]["rationale_or_detail"]
    assert "org:sec_a00000000002" in jdgs[0]["rationale_or_detail"]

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
    assert conn.raw_visual_review_ref.disposition == "corrected"
    assert "ipeds_system" in conn.identifier_systems

    # BLOCKER 6 & NIT 17: MATCHDB (missing optional cols + nccs_matchdb_entity + zero synthetic "Exempt Organization EIN ..." names),
    # SI-P02 grants & self-grant, SR-P01 disregarded entity, "Multiple NonProfits" placeholder, and SR-P05 refusal via scope/URL!
    si_path = tmp_path / "SI-P02-T01-2024.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "ORG_EIN": "131684331",
                    "ORG_NAME_L1": "FORD FOUNDATION",
                    "TAX_YEAR": "2024",
                    "SI_02_GRANT_US_ORG_EIN": "529998881",
                    "SI_02_GRANT_US_ORG_NAME_L1": "URBAN POLICY CENTER INC",
                    "SI_02_GRANT_US_ORG_ADDR_STATE": "DC",
                },
                {
                    "ORG_EIN": "131684331",
                    "ORG_NAME_L1": "FORD FOUNDATION",
                    "TAX_YEAR": "2024",
                    "SI_02_GRANT_US_ORG_EIN": "131684331",  # Self-grant -> held!
                    "SI_02_GRANT_US_ORG_NAME_L1": "FORD FOUNDATION",
                    "SI_02_GRANT_US_ORG_ADDR_STATE": "NY",
                },
                {
                    "ORG_EIN": "131684331",
                    "ORG_NAME_L1": "FORD FOUNDATION",
                    "TAX_YEAR": "2024",
                    "SI_02_GRANT_US_ORG_EIN": "529998882",
                    "SI_02_GRANT_US_ORG_NAME_L1": "Multiple NonProfits",  # Placeholder -> dropped!
                    "SI_02_GRANT_US_ORG_ADDR_STATE": "NY",
                },
            ]
        ),
        si_path,
    )
    sr1_path = tmp_path / "SR-P01-T01-2024.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "ORG_EIN": "131684331",
                    "ORG_NAME_L1": "FORD FOUNDATION",
                    "TAX_YEAR": "2024",
                    "SR_01_DISREG_ENTITY_EIN": "527776661",
                    "SR_01_DISREG_ENTITY_NAME_L1": "FORD PROPERTIES LLC",
                    "SR_01_DISREG_ENTITY_ADDR_STATE": "NY",
                }
            ]
        ),
        sr1_path,
    )
    # MATCHDB minimal schema omitting EVIDENCE, LAST_YEAR, and CONTROLLED_512 (must NOT raise KeyError!)
    mdb_rel_path = tmp_path / "ein_relation.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "ein_a": "EIN-44-1112223",  # Resolved via nccs_matchdb_entity!
                    "ein_b": "EIN-44-3334445",
                    "related_name": "MIDWEST HOUSING AFFILIATE INC",
                    "relation": "related_entity",
                    "first_year": 2023,
                },
                {
                    "ein_a": "EIN-88-7776665",  # Unresolvable EIN -> MUST NOT mint "Exempt Organization EIN 887776665"!
                    "ein_b": "EIN-88-5554443",
                    "related_name": "ORPHAN PARTNER INC",
                    "relation": "related_entity",
                    "first_year": 2023,
                },
            ]
        ),
        mdb_rel_path,
    )
    mdb_ent_path = tmp_path / "entity.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"ein": "EIN-44-1112223", "org_name_l1": "MIDWEST HOUSING COALITION INC", "state": "OH", "active": True},
            ]
        ),
        mdb_ent_path,
    )
    out2 = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables={},
            scratch_dir=tmp_path / "scratch_mdb",
            input_pins={
                "nccs_si_p02:2024": _pin(si_path, "irs990_grant_org"),
                "nccs_sr_p01:2024": _pin(sr1_path, "irs_eo_bmf"),
                "nccs_matchdb_entity": _pin(mdb_ent_path, "irs_eo_bmf"),
                "nccs_matchdb_ein_relation": _pin(mdb_rel_path, "irs_eo_bmf"),
            },
        )
    )
    _assert_wave3a_contract_clean(conn, out2)
    blob2 = _serialize_output_text(out2)
    assert "Exempt Organization EIN" not in blob2
    assert "Multiple NonProfits" not in blob2
    obs_names = {r["canonical_name"] for r in out2.entity_obs.to_pylist()}
    assert "MIDWEST HOUSING COALITION INC" in obs_names
    assert any(r["ruling"] == "irs990-self-grant-held" for r in out2.judgement_or_queue.to_pylist())
    assert any(
        r["relationship_type"] == "controlled_by_exempt_org" and r["object_identifier"] == "131684331"
        for r in out2.rel_claim.to_pylist()
    )
    assert any(
        r["relationship_type"] == "affiliated_exempt_org"
        and r["subject_identifier"] == "441112223"
        and r["object_identifier"] == "443334445"
        for r in out2.rel_claim.to_pylist()
    )
    assert any("mdb-unnamed" in r["rationale_or_detail"] or "887776665" in r["rationale_or_detail"] for r in out2.judgement_or_queue.to_pylist())

    # SR-P05 refusal via scope AND source_url (even when filename is neutral)!
    neutral_pq = tmp_path / "neutral_table.parquet"
    pq.write_table(pa.Table.from_pylist([{"ORG_EIN": "131684331"}]), neutral_pq)
    with pytest.raises(ValueError, match="Schedule R Part V"):
        conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "scratch_sr5",
                input_pins={"nccs_sr_p02": _pin(neutral_pq, "irs_eo_bmf", scope="nccs:sr-p05")},
            )
        )
    with pytest.raises(ValueError, match="Schedule R Part V"):
        conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "scratch_sr5_url",
                input_pins={
                    "nccs_sr_p02": _pin(
                        neutral_pq,
                        "irs_eo_bmf",
                        source_url="https://example.invalid/SR-P05-T01-TRANSACTIONS-RLTD-ORGS-2024.parquet",
                    )
                },
            )
        )


def test_nccs_dark_money_schedule_c_mentions_and_malformed_base_anchor_grammar(tmp_path: Path) -> None:
    """Adversarial regression test mirroring live seed-v73 canary failures on SC-P01 / SC-P02 & dirty base IDs.

    Verifies:
    1. Schedule C Part I (``nccs_sc_p01``) with empty, ``same_as_filer``, ``000000000``, ``999999999``, and
       placeholder (``123456789``) EINs emits valid hyphenated ``nccs-sched-c-p1:<sha16>`` ``org_mention``
       endpoints (NEVER invalid underscore ``nccs-sched_c_p1:<sha16>``) without dropping any links.
    2. Schedule C Part II (``nccs_sc_p02``) with ``same_as_filer`` EIN emits valid ``nccs-sched-c-p2:<sha16>``
       ``org_mention`` endpoints and queues the stripped EIN cleanly.
    3. Schedule R Parts III/IV (``nccs_sr_p03``/``nccs_sr_p04``) keep valid ``nccs-part3``/``nccs-part4`` mentions.
    4. Planted ``SC_01_POLI_ORG_NAME_L2`` and ``SC_02_AFFIL_NAME_L2`` PII columns never leak.
    5. Malformed base spine anchor IDs (e.g. invalid ``sam`` UEI) are ignored fail-closed so ``rel_claim`` never
       inherits grammar-violating base endpoints.
    """
    sc1_path = tmp_path / "SC-P01-T01-2025.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                # Valid EIN -> irs_eo_bmf
                {
                    "ORG_EIN": "020172481",
                    "ORG_NAME_L1": "CIVIC POLICY COALITION",
                    "ORG_NAME_L2": "C/O SENTINEL_SC1_FILER_L2",
                    "TAX_YEAR": "2025",
                    "SC_01_POLI_ORG_EIN": "851222533",
                    "SC_01_POLI_ORG_NAME_L1": "STATE SENATE VICTORY PAC",
                    "SC_01_POLI_ORG_NAME_L2": "ATTN: SENTINEL_SC1_ORG_L2",
                    "SC_01_POLI_ORG_ADDR_STATE": "NH",
                },
                # Empty EIN -> org_mention (nccs-sched-c-p1:<sha16>)
                {
                    "ORG_EIN": "020172481",
                    "ORG_NAME_L1": "CIVIC POLICY COALITION",
                    "ORG_NAME_L2": None,
                    "TAX_YEAR": "2025",
                    "SC_01_POLI_ORG_EIN": None,
                    "SC_01_POLI_ORG_NAME_L1": "COMMITTEE TO ELECT REGIONAL COALITION",
                    "SC_01_POLI_ORG_NAME_L2": None,
                    "SC_01_POLI_ORG_ADDR_STATE": "NH",
                },
                # same_as_filer EIN -> stripped + hygiene-queued + org_mention (nccs-sched-c-p1:<sha16>)
                {
                    "ORG_EIN": "020172481",
                    "ORG_NAME_L1": "CIVIC POLICY COALITION",
                    "ORG_NAME_L2": None,
                    "TAX_YEAR": "2025",
                    "SC_01_POLI_ORG_EIN": "020172481",
                    "SC_01_POLI_ORG_NAME_L1": "CIVIC POLICY ACTION PAC",
                    "SC_01_POLI_ORG_NAME_L2": None,
                    "SC_01_POLI_ORG_ADDR_STATE": "NH",
                },
                # all_zero EIN -> stripped + hygiene-queued + org_mention
                {
                    "ORG_EIN": "020172481",
                    "ORG_NAME_L1": "CIVIC POLICY COALITION",
                    "ORG_NAME_L2": None,
                    "TAX_YEAR": "2025",
                    "SC_01_POLI_ORG_EIN": "000000000",
                    "SC_01_POLI_ORG_NAME_L1": "COUNTY DEMOCRATIC ACTION COMMITTEE",
                    "SC_01_POLI_ORG_NAME_L2": None,
                    "SC_01_POLI_ORG_ADDR_STATE": "MN",
                },
                # all_nines EIN -> stripped + hygiene-queued + org_mention
                {
                    "ORG_EIN": "020172481",
                    "ORG_NAME_L1": "CIVIC POLICY COALITION",
                    "ORG_NAME_L2": None,
                    "TAX_YEAR": "2025",
                    "SC_01_POLI_ORG_EIN": "999999999",
                    "SC_01_POLI_ORG_NAME_L1": "RIVER TOWNSHIP CIVIC LEAGUE",
                    "SC_01_POLI_ORG_NAME_L2": None,
                    "SC_01_POLI_ORG_ADDR_STATE": "IL",
                },
                # placeholder EIN (123456789) -> org_mention
                {
                    "ORG_EIN": "020172481",
                    "ORG_NAME_L1": "CIVIC POLICY COALITION",
                    "ORG_NAME_L2": None,
                    "TAX_YEAR": "2025",
                    "SC_01_POLI_ORG_EIN": "123456789",
                    "SC_01_POLI_ORG_NAME_L1": "METRO CONTRACTORS LEGISLATIVE FUND",
                    "SC_01_POLI_ORG_NAME_L2": None,
                    "SC_01_POLI_ORG_ADDR_STATE": "IL",
                },
            ]
        ),
        sc1_path,
    )

    sc2_path = tmp_path / "SC-P02-T01-2025.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                # same_as_filer EIN -> stripped + hygiene-queued + org_mention (nccs-sched-c-p2:<sha16>)
                {
                    "ORG_EIN": "230341990",
                    "ORG_NAME_L1": "ANIMAL WELFARE SOCIETY INC",
                    "ORG_NAME_L2": "C/O SENTINEL_SC2_FILER_L2",
                    "TAX_YEAR": "2025",
                    "SC_02_AFFIL_EIN": "230341990",
                    "SC_02_AFFIL_NAME_L1": "ANIMAL WELFARE ADVOCACY AFFILIATE",
                    "SC_02_AFFIL_NAME_L2": "ATTN: SENTINEL_SC2_AFFIL_L2",
                    "SC_02_AFFIL_ADDR_STATE": "PA",
                },
                # Valid EIN -> irs_eo_bmf
                {
                    "ORG_EIN": "230341990",
                    "ORG_NAME_L1": "ANIMAL WELFARE SOCIETY INC",
                    "ORG_NAME_L2": None,
                    "TAX_YEAR": "2025",
                    "SC_02_AFFIL_EIN": "480979842",
                    "SC_02_AFFIL_NAME_L1": "HUMANE RESEARCH FOUNDATION",
                    "SC_02_AFFIL_NAME_L2": None,
                    "SC_02_AFFIL_ADDR_STATE": "PA",
                },
            ]
        ),
        sc2_path,
    )

    sr3_path = tmp_path / "SR-P03-T01-2025.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "ORG_EIN": "230341990",
                    "ORG_NAME_L1": "ANIMAL WELFARE SOCIETY INC",
                    "TAX_YEAR": "2025",
                    "SR_03_RLTD_ORG_PTR_EIN": None,
                    "SR_03_RLTD_ORG_PTR_NAME_L1": "SOCIETY VENTURES LP",
                    "SR_03_RLTD_ORG_PTR_ADDR_STATE": "PA",
                }
            ]
        ),
        sr3_path,
    )

    # Plant a dirty base spine anchor (corrupt SAM UEI with whitespace/punctuation) for CIVIC POLICY COALITION!
    dirty_base = _write_base_tables(
        tmp_path / "dirty_base",
        orgs=[
            {
                "org_id": "org:badbase000000001",
                "canonical_name": "CIVIC POLICY COALITION",
                "org_kind": "sam_entity",
                "parent_org_id": None,
                "state": "NH",
                "country": "US",
                "status": "active",
                "audience": "publishable",
            }
        ],
        ids=[
            {
                "entity_kind": "organization",
                "source_system": "sam",
                "source_identifier": "BAD UEI!",  # Violates RefSpec uei grammar!
                "person_id": None,
                "org_id": "org:badbase000000001",
                "is_primary": True,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
            {
                "entity_kind": "organization",
                "source_system": "ein",
                "source_identifier": "020172481",
                "person_id": None,
                "org_id": "org:badbase000000001",
                "is_primary": False,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
            },
        ],
    )

    conn = NccsDarkMoneyConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=dirty_base,
            scratch_dir=tmp_path / "scratch_sc",
            input_pins={
                "nccs_sc_p01:2025": _pin(sc1_path, "irs_eo_bmf"),
                "nccs_sc_p02:2025": _pin(sc2_path, "irs_eo_bmf"),
                "nccs_sr_p03:2025": _pin(sr3_path, "irs_eo_bmf"),
            },
        )
    )
    # Full DuckDB grammar, vocabulary, statutory wall, and schema contract validation MUST pass!
    _assert_wave3a_contract_clean(conn, out)

    blob = _serialize_output_text(out)
    for forbidden in (
        "SENTINEL_SC1_FILER_L2",
        "SENTINEL_SC1_ORG_L2",
        "SENTINEL_SC2_FILER_L2",
        "SENTINEL_SC2_AFFIL_L2",
        "BAD UEI!",
    ):
        assert forbidden not in blob

    rels = out.rel_claim.to_pylist()
    # All 9 edges preserved (6 SC-P01 + 2 SC-P02 + 1 SR-P03); zero dropped!
    assert len(rels) == 9
    mention_rx = re.compile(guards.MENTION_IDENTIFIER_PATTERN)
    sc1_mentions = [
        r for r in rels if r["role_detail"] == "source=nccs_sched_c_p1" and r["object_system"] == "org_mention"
    ]
    sc2_mentions = [
        r for r in rels if r["role_detail"] == "source=nccs_sched_c_p2" and r["object_system"] == "org_mention"
    ]
    sr3_mentions = [
        r for r in rels if r["role_detail"] == "source=nccs_part3" and r["object_system"] == "org_mention"
    ]
    assert len(sc1_mentions) == 5
    assert len(sc2_mentions) == 1
    assert len(sr3_mentions) == 1
    for r in sc1_mentions:
        assert r["object_identifier"].startswith("nccs-sched-c-p1:")
        assert mention_rx.fullmatch(r["object_identifier"])
        assert r["audience"] == "internal_evidence_only"
        assert r["assertion_basis"] == "publisher_stated_name_endpoint"
    assert sc2_mentions[0]["object_identifier"].startswith("nccs-sched-c-p2:")
    assert mention_rx.fullmatch(sc2_mentions[0]["object_identifier"])
    assert sr3_mentions[0]["object_identifier"].startswith("nccs-part3:")
    assert mention_rx.fullmatch(sr3_mentions[0]["object_identifier"])

    # Every org_mention across rel_claim AND judgement_or_queue satisfies MENTION_IDENTIFIER_PATTERN!
    for q in out.judgement_or_queue.to_pylist():
        assert q["left_source_system"] == "org_mention"
        assert mention_rx.fullmatch(q["left_source_identifier"])
    # 3 SC-P01 hygiene holds (same_as_filer, all_zero, all_nines) + 1 SC-P02 hygiene hold (same_as_filer) = 4
    assert out.judgement_or_queue.num_rows == 4
    # Dirty base anchor ignored fail-closed -> filer fell back cleanly to Tier-2 irs_eo_bmf:020172481!
    assert all(
        r["subject_system"] == "irs_eo_bmf" and r["subject_identifier"] == "020172481"
        for r in rels
        if r["role_detail"] == "source=nccs_sched_c_p1"
    )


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

    # 3. SBIR CSV.GZ with UTF-8 BOM + full US state name ("Massachusetts" -> "MA") + ALL 10 PI/contact PII cols planted!
    sbir_headers = ["\ufeffCompany", "UEI", "Duns", "State", *sorted(SBIR_STRIPPED_PII_COLUMNS)]
    sbir_row = [
        "DOTTIR LABS INC", "DOTT12345678", "00-131-6561", "Massachusetts",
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

    # Verify pipe-split handled unescaped quotes, SBIR full state name mapped ("Massachusetts" -> "MA"),
    # and cage/duns/ein emitted strictly non-primary!
    assert conn.raw_visual_review_ref.disposition == "corrected"
    obs_by_anchor = {(r["anchor_system"], r["anchor_identifier"]): r for r in out.entity_obs.to_pylist()}
    assert obs_by_anchor[("sam", "C111ATT311C8")]["canonical_name"] == 'K & K "QUOTED" CONSTRUCTION INC'
    assert obs_by_anchor[("sam", "DOTT12345678")]["state"] == "MA"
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

    # WARNING 12: Base-known PAC flagged SNF TRUST=='Y' MUST still downgrade edge to internal_evidence_only,
    # and unimplemented ahrq_systems pin key MUST be refused!
    base_cms = _write_base_tables(
        tmp_path / "base_cms",
        orgs=[
            {"org_id": "org:pac_trust00001", "canonical_name": "SMITH REVOCABLE SNF TRUST", "org_kind": "cms_provider", "parent_org_id": None, "state": "FL", "country": "US", "status": "active", "audience": "publishable"},
        ],
        ids=[
            {"entity_kind": "organization", "source_system": "cms_pac_id", "source_identifier": "0143493197", "person_id": None, "org_id": "org:pac_trust00001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
        ],
    )
    out_base_trust = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_cms,
            scratch_dir=tmp_path / "scratch_base_trust",
            input_pins={"cms_pecos_owners:snf": _pin(p_cms, "cms_pac_id")},
        )
    )
    rels_bt = {r["subject_identifier"]: r for r in out_base_trust.rel_claim.to_pylist()}
    assert rels_bt["0143493197"]["audience"] == "internal_evidence_only"

    with pytest.raises(ValueError, match="unexpected pin key"):
        conn.extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "scratch_ahrq_bad",
                input_pins={"ahrq_systems": _pin(p_cms, "cms_pac_id")},
            )
        )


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
    # BLOCKER 2: id_claim MUST stay timeless (valid_from=None, valid_through=None) so Stage 4D/4F admit 2025 filings at as_of=2026-12-25!
    assert claims[0]["valid_from"] is None
    assert claims[0]["valid_through"] is None

    rels = out.rel_claim.to_pylist()
    assert len(rels) == 1
    assert rels[0]["relationship_type"] == "plan_service_provider_for"
    assert rels[0]["subject_system"] == "sec_crd"
    assert rels[0]["object_system"] == "dol_ebsa_ein_pn"
    assert rels[0]["object_identifier"] == "261640968-001"
    assert rels[0]["valid_from"] == date(2025, 1, 1)
    assert rels[0]["valid_through"] == date(2025, 12, 31)
    assert rels[0]["audience"] == "publishable"


def test_dol_form5500_selfloop_precision_and_non_selfloop_preservation(tmp_path: Path) -> None:
    """Verify exact self-loop suppression (base/expired/withdrawn/claimed EINs) without over-dropping
    valid cross-org edges when an EIN or plan_key claim was rejected due to base/batch conflict."""
    f5500_csv = "\n".join(
        [
            "ACK_ID,FORM_PLAN_YEAR_BEGIN_DATE,FORM_TAX_PRD,PLAN_NAME,SPONS_DFE_EIN,SPONS_DFE_PN,SPONSOR_DFE_NAME,SPONS_DFE_LOC_US_STATE",
            # Filing 1: Org A sponsors plan 262000202-001 (admitted to org:A)
            "ACK_A2,2025-01-01,2025-12-31,ORG A MAIN PLAN,262000202,1,ALPHA CORP,NY",
            # Filing 2: Org A cites EIN 261000101 (already base-owned by org:C -> EIN claim rejected!)
            "ACK_A1,2025-01-01,2025-12-31,ORG A ALT PLAN,261000101,1,ALPHA CORP,NY",
            # Filing 3 & 4: Org A and Org B share unowned EIN 263000303 -> shared EIN claim rejected!
            "ACK_SH1,2025-01-01,2025-12-31,SHARED PLAN A,263000303,1,ALPHA CORP,NY",
            "ACK_SH2,2025-01-01,2025-12-31,SHARED PLAN B,263000303,2,BETA CORP,CA",
            # Filing 5: Plan 264000404-001 already base-owned by org:B; Filing 5 matches ALPHA CORP (plan claim rejected!)
            "ACK_CONFLICT,2025-01-01,2025-12-31,LEGACY BETA PLAN,264000404,1,ALPHA CORP,NY",
            # Filing 6: Withdrawn org:W holds BOTH historical expired EIN 265000505 and plan 266000606-001
            "ACK_WITHDRAWN,2025-01-01,2025-12-31,WITHDRAWN PLAN,266000606,1,UNMATCHED SPONSOR,TX",
        ]
    )
    p_5500 = _write_zip_text(tmp_path / "f5500_sl.zip", "f_5500_2025_latest.csv", f5500_csv)

    sch_c_csv = "\n".join(
        [
            "ACK_ID,ROW_ORDER,PROVIDER_OTHER_NAME,PROVIDER_OTHER_EIN,PROVIDER_OTHER_US_STATE,PROVIDER_OTHER_SRVC_CODES",
            # Case 1 (TRUE SELF-LOOP via expired base EIN 267000707 owned by org:A -> plan 262000202-001 owned by org:A): DROP!
            "ACK_A2,1,UNMATCHED ALPHA SUB,267000707,TX,15",
            # Case 2 (VALID org:C -> org:A; EIN 261000101 base-owned by org:C, org:A's Filing 2 claim rejected): KEEP!
            "ACK_A2,2,UNMATCHED CHARLIE,261000101,FL,15",
            # Case 3 (VALID unattached shared EIN 263000303 -> org:A plan 262000202-001): KEEP!
            "ACK_A2,3,UNMATCHED SHARED SVC,263000303,FL,15",
            # Case 4 (VALID org:A -> org:B via base-owned plan 264000404-001; org:A owns EIN 262000202): KEEP!
            "ACK_CONFLICT,1,UNMATCHED ALPHA SVC,262000202,FL,15",
            # Case 5 (TRUE SELF-LOOP on withdrawn org:W holding expired EIN 265000505 + plan 266000606-001): DROP!
            "ACK_WITHDRAWN,1,UNMATCHED W SVC,265000505,TX,15",
        ]
    )
    p_schc = _write_zip_text(tmp_path / "schc_sl.zip", "F_SCH_C_PART1_ITEM2_2025_latest.csv", sch_c_csv)

    base = _write_base_tables(
        tmp_path / "base_sl",
        orgs=[
            {"org_id": "org:alpha00000000001", "canonical_name": "ALPHA CORP", "org_kind": "sec_registrant", "parent_org_id": None, "state": "NY", "country": "US", "status": "active", "audience": "publishable"},
            {"org_id": "org:beta000000000002", "canonical_name": "BETA CORP", "org_kind": "sec_registrant", "parent_org_id": None, "state": "CA", "country": "US", "status": "active", "audience": "publishable"},
            {"org_id": "org:charlie000000003", "canonical_name": "CHARLIE LLC", "org_kind": "sec_registrant", "parent_org_id": None, "state": "WA", "country": "US", "status": "active", "audience": "publishable"},
            {"org_id": "org:withdrawn0000004", "canonical_name": "OLD WITHDRAWN CO", "org_kind": "sec_registrant", "parent_org_id": None, "state": "TX", "country": "US", "status": "withdrawn", "audience": "internal_evidence_only"},
        ],
        ids=[
            {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000000001", "person_id": None, "org_id": "org:alpha00000000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            {"entity_kind": "organization", "source_system": "ein", "source_identifier": "267000707", "person_id": None, "org_id": "org:alpha00000000001", "is_primary": False, "valid_from": date(2015, 1, 1), "valid_through": date(2020, 12, 31), "audience": "publishable"},
            {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000000002", "person_id": None, "org_id": "org:beta000000000002", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            {"entity_kind": "organization", "source_system": "dol_ebsa_ein_pn", "source_identifier": "264000404-001", "person_id": None, "org_id": "org:beta000000000002", "is_primary": False, "valid_from": None, "valid_through": None, "audience": "publishable"},
            {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000000003", "person_id": None, "org_id": "org:charlie000000003", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            {"entity_kind": "organization", "source_system": "ein", "source_identifier": "261000101", "person_id": None, "org_id": "org:charlie000000003", "is_primary": False, "valid_from": None, "valid_through": None, "audience": "publishable"},
            {"entity_kind": "organization", "source_system": "ein", "source_identifier": "265000505", "person_id": None, "org_id": "org:withdrawn0000004", "is_primary": False, "valid_from": date(2010, 1, 1), "valid_through": date(2019, 12, 31), "audience": "internal_evidence_only"},
            {"entity_kind": "organization", "source_system": "dol_ebsa_ein_pn", "source_identifier": "266000606-001", "person_id": None, "org_id": "org:withdrawn0000004", "is_primary": False, "valid_from": date(2010, 1, 1), "valid_through": date(2019, 12, 31), "audience": "internal_evidence_only"},
        ],
    )

    conn = DolForm5500Connector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base,
            scratch_dir=tmp_path / "scratch_sl",
            input_pins={
                "dol_f5500": _pin(p_5500, "dol_ebsa_ein_pn"),
                "dol_sch_c_item2": _pin(p_schc, "dol_ebsa_ein_pn"),
            },
        )
    )
    _assert_wave3a_contract_clean(conn, out)

    rel_pairs = {
        (r["subject_system"], r["subject_identifier"], r["object_identifier"])
        for r in out.rel_claim.to_pylist()
    }
    assert rel_pairs == {
        ("ein", "261000101", "262000202-001"),
        ("ein", "263000303", "262000202-001"),
        ("ein", "262000202", "264000404-001"),
    }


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
        '3,1,999,"Dublin Audit LLP","","Ireland","Issuer",0001633408,"",false,'
        '"2/15/2024 12:00:00 AM","P","Q","","A","B","111","a@b.ie"\n'
        '4,1,998,"Atlantis Audit LLP","","Atlantis","Issuer",0001633408,"",false,'
        '"2/15/2024 12:00:00 AM","P","Q","","A","B","111","a@b.zz"\n'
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

    obs_by_firm = {r["anchor_identifier"]: r for r in out.entity_obs.to_pylist()}
    assert set(obs_by_firm) == {"248", "999", "998"}
    assert obs_by_firm["248"]["state"] == "NY"
    assert obs_by_firm["248"]["country"] == "US"
    assert obs_by_firm["999"]["country"] == "IE"  # Ireland -> IE (not IR!)
    assert obs_by_firm["998"]["country"] is None  # Unmapped -> None (not AT!)
    rels_by_firm = {r["object_identifier"]: r for r in out.rel_claim.to_pylist()}
    assert rels_by_firm["248"]["relationship_type"] == "audited_by"
    assert rels_by_firm["248"]["subject_system"] == "sec"
    assert rels_by_firm["248"]["subject_identifier"] == "0001633408"
    assert rels_by_firm["248"]["object_system"] == "pcaob_firm_id"
    assert rels_by_firm["248"]["audience"] == "publishable"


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
    # Two disjoint cycles connected by bridge edge (0022222222 -> 0033333333)!
    ws.append(["Cycle Telco Alpha LLC", "Cycle Telco Beta LLC", "Non-ILEC", "0011111111", 500001])
    ws.append(["Cycle Telco Beta LLC", "Cycle Telco Alpha LLC", "Non-ILEC", "0022222222", 500002])
    ws.append(["Cycle Telco Beta LLC", "Cycle Telco Gamma LLC", "Non-ILEC", "0022222222", 500002])
    ws.append(["Cycle Telco Gamma LLC", "Cycle Telco Delta LLC", "Non-ILEC", "0033333333", 500003])
    ws.append(["Cycle Telco Delta LLC", "Cycle Telco Gamma LLC", "Non-ILEC", "0044444444", 500004])
    # Projected self-loop: provider FRN 0055555555 resolves in base to the same org_id as SEC holding "BASE SELF TELECOM INC"!
    ws.append(["Base Self DBA Wireless", "BASE SELF TELECOM INC", "Non-ILEC", "0055555555", 600001])
    wb.save(xlsx_path)

    base_tel = _write_base_tables(
        tmp_path / "base_tel",
        orgs=[
            {"org_id": "org:sec_self000001", "canonical_name": "BASE SELF TELECOM INC", "org_kind": "sec_registrant", "parent_org_id": None, "state": "DE", "country": "US", "status": "active", "audience": "publishable"},
        ],
        ids=[
            {"entity_kind": "organization", "source_system": "sec", "source_identifier": "0000777777", "person_id": None, "org_id": "org:sec_self000001", "is_primary": True, "valid_from": None, "valid_through": None, "audience": "publishable"},
            {"entity_kind": "organization", "source_system": "fcc_frn", "source_identifier": "0055555555", "person_id": None, "org_id": "org:sec_self000001", "is_primary": False, "valid_from": None, "valid_through": None, "audience": "publishable"},
        ],
    )

    # IPEDS HD2024 ZIP (includes shared OPEID 00999900 across two campuses -> MUST NOT emit colliding opeid id_claim!)
    hd_csv = "\n".join(
        [
            "UNITID,INSTNM,IALIAS,STABBR,CHFNM,CHFTITLE,EIN,OPEID",
            '100654,"Alabama A & M University","AAMU",AL,"Dr. Daniel K. Wims","President","636001097 ","00100200  "',
            '100663,"Vacant Admin College","-2",AL,"Vacant","President","636005396 ","00999900  "',
            '100690,"Branch Campus College","-2",AL,"Vacant","President","636005399 ","00999900  "',
        ]
    )
    p_ipeds = _write_zip_text(tmp_path / "HD2024.zip", "HD2024.csv", hd_csv)

    conn = FccBdcIpedsConnector()
    out = conn.extract(
        ConnectorContext(
            as_of=AS_OF,
            base_tables=base_tel,
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "fcc_bdc_providers": _pin(xlsx_path, "fcc_frn"),
                "ipeds_hd:2024": _pin(p_ipeds, "ipeds_unitid"),
            },
        )
    )
    _assert_wave3a_contract_clean(conn, out)

    rels = out.rel_claim.to_pylist()
    tel = {(r["subject_identifier"], r["object_identifier"]): r for r in rels if r["relationship_type"] == "telecom_holding_subsidiary_of"}
    assert set(tel) == {("0016085920", "0003768165"), ("0022222222", "0033333333")}
    assert tel[("0016085920", "0003768165")]["subject_system"] == "fcc_frn"
    assert tel[("0016085920", "0003768165")]["object_system"] == "fcc_frn"
    assert tel[("0016085920", "0003768165")]["audience"] == "publishable"
    assert ("0055555555", "0000777777") not in tel  # Projected entity self-loop skipped!

    # Shared OPEID 00999900 skipped while unique 00100200 emitted!
    opeids = {r["source_identifier"] for r in out.id_claim.to_pylist() if r["source_system"] == "opeid"}
    assert opeids == {"00100200"}

    pres = [r for r in rels if r["relationship_type"] == "university_president_of"]
    assert len(pres) == 1  # Vacant skipped!
    assert pres[0]["subject_system"] == "person_mention"
    assert pres[0]["subject_mention_text"] == "Dr. Daniel K. Wims"
    assert pres[0]["object_system"] == "ipeds_unitid"
    assert pres[0]["object_identifier"] == "100654"
    assert pres[0]["audience"] == "internal_evidence_only"

    # Bad FRN + 4 SCC cycle edges held!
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


# ---------------------------------------------------------------------------
# 10. Adversarial Safe-ZIP Traversal, Corrupt Archive, & Byte-Cap Refusal
# ---------------------------------------------------------------------------


def test_wave3a_safe_zip_refuses_traversal_symlinks_corrupt_and_oversized(tmp_path: Path) -> None:
    # 1. Path traversal ('../escape.csv') inside ZIP -> ValueError across connectors!
    trav_zip = _write_zip_text(tmp_path / "trav.zip", "../escape.csv", "a,b\n1,2\n")
    with pytest.raises(ValueError, match="traversal"):
        FedNicConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s_trav",
                input_pins={"fed_nic_attributes_active": _pin(trav_zip, "fed_rssd")},
            )
        )

    # 2. Absolute path ('/etc/passwd.csv') and backslash path ('a\\b.csv') -> ValueError!
    abs_zip = _write_zip_text(tmp_path / "abs.zip", "/abs.csv", "a,b\n1,2\n")
    with pytest.raises(ValueError, match="absolute"):
        with _wave3a_zip.open_safe_zip(abs_zip):
            pass

    bs_zip = _write_zip_text(tmp_path / "bs.zip", "dir\\evil.csv", "a,b\n1,2\n")
    with pytest.raises(ValueError, match="backslash"):
        with _wave3a_zip.open_safe_zip(bs_zip):
            pass

    # 3. ZIP symlink member -> ValueError!
    sym_zip = tmp_path / "sym_member.zip"
    with zipfile.ZipFile(sym_zip, "w") as zf:
        zi = zipfile.ZipInfo("link.csv")
        zi.external_attr = (0o120777 << 16)
        zf.writestr(zi, "/etc/passwd")
    with pytest.raises(ValueError, match="symlink"):
        with _wave3a_zip.open_safe_zip(sym_zip):
            pass

    # 4. Corrupt / non-ZIP file -> ValueError (NOT zipfile.BadZipFile)!
    corrupt_zip = tmp_path / "corrupt.zip"
    corrupt_zip.write_bytes(b"NOT A REAL ZIP FILE")
    with pytest.raises(ValueError, match="Corrupt or invalid ZIP"):
        PcaobFormApConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s_corrupt",
                input_pins={"pcaob_form_ap": _pin(corrupt_zip, "pcaob_firm_id")},
            )
        )
    corrupt_xlsx = tmp_path / "corrupt.xlsx"
    corrupt_xlsx.write_bytes(b"NOT AN XLSX")
    with pytest.raises(ValueError, match="Corrupt or invalid ZIP"):
        FccBdcIpedsConnector().extract(
            ConnectorContext(
                as_of=AS_OF,
                base_tables={},
                scratch_dir=tmp_path / "s_corrupt_xlsx",
                input_pins={"fcc_bdc_providers": _pin(corrupt_xlsx, "fcc_frn")},
            )
        )

    # 5. Streaming byte-cap enforcement catches zip bombs even under tiny cap!
    big_zip = _write_zip_text(tmp_path / "big.zip", "data.csv", "X" * 2048)
    with pytest.raises(ValueError, match="byte limit"):
        with _wave3a_zip.open_safe_zip(big_zip, max_member_bytes=1024):
            pass
    with _wave3a_zip.open_safe_zip(big_zip, max_member_bytes=4096) as zf:
        with pytest.raises(ValueError, match="actual uncompressed byte limit"):
            _wave3a_zip.read_zip_member_bytes(zf, "data.csv", max_bytes=512)


# ---------------------------------------------------------------------------
# 11. Full End-to-End Stage 1-4 run_connectors() + phase_cache_dir Across All 8 Connectors!
# ---------------------------------------------------------------------------


def _build_minimal_xlsb_for_e2e(path: Path, rows: list[list[object]]) -> Path:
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
            hdr.append(b | 0x80 if n else b)
            if not n:
                break
        return bytes(hdr) + payload

    def _xlws(s: str) -> bytes:
        return struct.pack("<I", len(s)) + s.encode("utf-16-le")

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
                sheet_buf += _rec(0x0007, struct.pack("<III", c_idx, 0, _intern(str(val))))

    wb_buf = _rec(0x009C, struct.pack("<II", 0, 1) + _xlws("rId1") + _xlws("2023"))
    sst_buf = b"".join(_rec(0x0013, b"\x00" + _xlws(s)) for s in sst)
    rels_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.bin"/>'
        "</Relationships>"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("xl/workbook.bin", wb_buf)
        zf.writestr("xl/_rels/workbook.bin.rels", rels_xml.encode("utf-8"))
        zf.writestr("xl/sharedStrings.bin", sst_buf)
        zf.writestr("xl/worksheets/sheet1.bin", bytes(sheet_buf))
    return path


def test_wave3a_all_8_connectors_end_to_end_run_connectors_and_phase_cache(tmp_path: Path) -> None:
    """WARNING 15: End-to-end Stage 1-4 run_connectors() + phase_cache_dir across all 8 Wave 3A connectors!

    Verifies:
    (a) 0 identifier-conflict quarantines on shared opeid/qcc/cage/duns/ein & cross-entity Zenodo CIK<->LEI!
    (b) DolForm5500Connector emits publishable plan_service_provider_for & entity-matches for 2025 filings at as_of=2026-12-25!
    (c) EpaTriConnector(ghgp_parent_path=...) hits phase_cache_dir on repeat AND invalidates when same-basename content changes!
    """
    base_snap, ledger_path = _build_frozen_base(tmp_path / "frozen")
    data = tmp_path / "inputs"
    data.mkdir(parents=True, exist_ok=True)

    # 1. Fed NIC (2 banks + 1 standing child -> parent BHC edge, plus 1 shared EIN already in base '999999901')
    p_nic_act = _write_zip_text(
        data / "CSV_ATTRIBUTES_ACTIVE.zip",
        "CSV_ATTRIBUTES_ACTIVE.CSV",
        "\n".join(
            [
                "#ID_RSSD,D_DT_START,D_DT_END,BHC_IND,ENTITY_TYPE,NM_LGL,NM_SHORT,STATE_ABBR_NM,CNTRY_NM,ID_FDIC_CERT,ID_NCUA,ID_TAX,ID_LEI,DT_START,DT_END",
                '10010,"01/01/2010 00:00:00","12/31/9999 00:00:00",1,BHC,"E2E BANK HOLDINGS INC","E2E BHC",NY,"UNITED STATES",0,0,999999901,549300E2EBHC00000011,20100101,99991231',
                '20020,"01/01/2012 00:00:00","12/31/9999 00:00:00",0,NMB,"E2E NATIONAL BANK","E2E NATL",NY,"UNITED STATES",22334,0,411223344,549300E2EBNK00000022,20120101,99991231',
            ]
        ),
    )
    p_nic_rel = _write_zip_text(
        data / "CSV_RELATIONSHIPS.zip",
        "CSV_RELATIONSHIPS.CSV",
        "\n".join(
            [
                "#ID_RSSD_PARENT,ID_RSSD_OFFSPRING,D_DT_START,RELN_LVL,CTRL_IND,PCT_EQUITY,D_DT_END,DT_START,DT_END",
                '10010,20020,"01/01/2012 00:00:00",1,1,100.00,"12/31/9999 00:00:00",20120101,99991231',
            ]
        ),
    )

    # 2. GLEIF + Zenodo:
    #    - Attaches unique QCC on 549300E2EBHC00000011 and skips shared QCC across both LEIs (0 Stage 4A collisions!).
    #    - Cross-entity Zenodo CIK<->LEI linking base SEC 0000999901 & newly minted LEI 549300E2EBHC00000011 -> non-poisoning proposal!
    p_qcc = _write_zip_text(
        data / "gleif_qcc.zip",
        "lei-qcc.csv",
        "LEI,QCC\n549300E2EBHC00000011,QKYS4PT7M2\n549300E2EBHC00000011,QKYSSHARED\n549300E2EBNK00000022,QKYSSHARED\n",
    )
    zen_pq = data / "01_firm_directory.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "firm_id": "F0001",
                    "edgar_cik_10": "0000999901",
                    "edgar_official_name": "Example Public Holdings Inc.",
                    "edgar_match_tier": "company_name_exact_edgar",
                    "gleif_lei": "549300E2EBHC00000011",
                    "gleif_legal_name": "E2E BANK HOLDINGS INC",
                    "gleif_match_tier": "edgar_name_exact_gleif",
                },
                {
                    "firm_id": "F0002",
                    "edgar_cik_10": "0000999902",
                    "edgar_official_name": "Example Public Issuer Corp.",
                    "edgar_match_tier": "company_name_exact_edgar",
                    "gleif_lei": "549300ISSUER00000033",
                    "gleif_legal_name": "Example Public Issuer Corp.",
                    "gleif_match_tier": "edgar_name_exact_gleif",
                },
            ]
        ),
        zen_pq,
    )

    # 3. NCCS PF-P15-T01
    p_pf = data / "PF-P15-T01-2025.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "ORG_EIN": "131684331",
                    "ORG_NAME_L1": "E2E CIVIC FOUNDATION",
                    "TAX_YEAR": "2025",
                    "PF_15_G_PAID_RECIP_NAME_ORG_L1": "E2E RESEARCH INSTITUTE INC",
                    "PF_15_G_PAID_RECIP_ADDR_STATE": "DC",
                    "PF_15_G_PAID_RECIP_NAME_PERS": "",
                }
            ]
        ),
        p_pf,
    )

    # 4. FAC + SAM V2 + SBIR (planted shared CAGE & DUNS across two UEIs -> must NOT trigger Stage 4A quarantine!)
    def _mk_sam(uei: str, cage: str, name: str) -> str:
        cols = [""] * 142
        cols[0], cols[3], cols[5], cols[11], cols[18], cols[21], cols[27], cols[31], cols[141] = (
            uei, cage, "A", name, "VA", "USA", "2L", "2X", "!end"
        )
        return "|".join(cols)

    p_sam = _write_zip_text(
        data / "sam_v2.zip",
        "SAM.dat",
        "\n".join(
            [
                "BOF PUBLIC V2",
                _mk_sam("E2ESAM000001", "SHRD1", "E2E FEDERAL CONTRACTOR ONE INC"),
                _mk_sam("E2ESAM000002", "SHRD1", "E2E FEDERAL CONTRACTOR TWO INC"),
                _mk_sam("E2ESAM000003", "UNIQ3", "E2E FEDERAL CONTRACTOR THREE INC"),
                "EOF PUBLIC V2",
            ]
        ),
    )
    p_sbir = _write_csv_gz(
        data / "sbir.csv.gz",
        ["Company", "UEI", "Duns", "State"],
        [
            ["E2E FEDERAL CONTRACTOR ONE INC", "E2ESAM000001", "112233445", "Virginia"],
            ["E2E FEDERAL CONTRACTOR TWO INC", "E2ESAM000002", "112233445", "Virginia"],  # shared DUNS -> skipped!
            ["E2E FEDERAL CONTRACTOR THREE INC", "E2ESAM000003", "556677889", "Massachusetts"],
        ],
    )

    # 5. DOL Form 5500 (2025 filing at as_of=2026-12-25: sponsor=Example Public Holdings Inc. (DE), provider=Example Public Issuer Corp. (DE))
    p_5500 = _write_zip_text(
        data / "dol_5500.zip",
        "f_5500_2025.csv",
        "\n".join(
            [
                "ACK_ID,FORM_PLAN_YEAR_BEGIN_DATE,FORM_TAX_PRD,PLAN_NAME,SPONS_DFE_EIN,SPONS_DFE_PN,SPONSOR_DFE_NAME,SPONS_DFE_LOC_US_STATE",
                "ACK2025E2E,2025-01-01,2025-12-31,EXAMPLE PUBLIC 401K,551234567,001,Example Public Holdings Inc.,DE",
            ]
        ),
    )
    p_schc = _write_zip_text(
        data / "dol_sch_c.zip",
        "sch_c_2025.csv",
        "\n".join(
            [
                "ACK_ID,ROW_ORDER,PROVIDER_OTHER_NAME,PROVIDER_OTHER_EIN,PROVIDER_OTHER_US_STATE,PROVIDER_OTHER_SRVC_CODES",
                "ACK2025E2E,1,Example Public Issuer Corp.,559876543,DE,15",
            ]
        ),
    )

    # 6. PCAOB Form AP (audits base SEC 0000999902!)
    p_pcaob = _write_zip_text(
        data / "FirmFilings.zip",
        "FirmFilings.csv",
        "\n".join(
            [
                "Form Filing ID,Latest Form AP Filing,Firm ID,Firm Name,Firm Country,Audit Report Type,Issuer CIK,Issuer CIK None,Audit Report Date,Firm Issuing State",
                '1,1,248,"Grant Thornton LLP","United States","Issuer",0000999902,false,"03/01/2025","New York"',
            ]
        ),
    )

    # 7. FCC BDC + IPEDS (shared OPEID across 2 schools -> 0 Stage 4A conflicts!)
    p_fcc = data / "fcc_bdc.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["Provider Name", "Holding Company", "Operation Type", "FRN", "Provider ID"])
    ws.append(["E2E Local Fiber LLC", "Example Public Holdings Inc.", "Non-ILEC", "0016085920", 101])
    wb.save(p_fcc)
    p_ipeds = _write_zip_text(
        data / "HD2024.zip",
        "HD2024.csv",
        "\n".join(
            [
                "UNITID,INSTNM,IALIAS,STABBR,CHFNM,CHFTITLE,EIN,OPEID",
                '100654,"E2E College North","ECN",VA,"Dr. Pat Leader","President","636001097","00888800"',
                '100663,"E2E College South","ECS",VA,"Vacant","President","636001098","00888800"',
            ]
        ),
    )

    # 8. EPA TRI + GHGRP .xlsb (same-basename file mutated later to verify phase_cache_dir invalidation!)
    p_tri = data / "epa_tri_facilities.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "reporting_year": 2024,
                    "tri_facility_id": "19801EXMPL00001",
                    "frs_id": "110070921944",
                    "facility_name": "E2E DELAWARE WORKS",
                    "city": "WILMINGTON",
                    "state": "NJ",  # Facility in NJ while HQ is DE -> resolved via GHGRP HQ state!
                    "naics_primary": "325199",
                    "standardized_parent_company_name": "UNMATCHED ALIAS CO",
                    "parent_company_db_num": None,
                }
            ]
        ),
        p_tri,
    )
    ghgp_path = data / "epa_ghgp_data_parent_company.xlsb"
    _build_minimal_xlsb_for_e2e(
        ghgp_path,
        [
            ["GHGRP FACILITY ID", "FRS ID (FACILITY)", "REPORTING YEAR", "PARENT COMPANY NAME", "PARENT CO. STATE", "PARENT CO. ZIP", "PARENT CO. PERCENT OWNERSHIP"],
            [1001, "110070921944", 2023, "Example Public Holdings Inc.", "DE", "19801", 100.0],
        ],
    )

    def _run_phase1(out_dir: Path, cache_dir: Path, epa_conn: EpaTriConnector) -> Any:
        connectors = [
            FedNicConnector(),
            NccsDarkMoneyConnector(),
            FacSamSbirConnector(),
            DolForm5500Connector(),
            PcaobFormApConnector(),
            FccBdcIpedsConnector(),
            epa_conn,
        ]
        per_conn_pins = {
            "fed_nic": {
                "fed_nic_attributes_active": _pin(p_nic_act, "fed_rssd"),
                "fed_nic_relationships": _pin(p_nic_rel, "fed_rssd"),
            },
            "nccs_dark_money": {"nccs_pf_p15:2025": _pin(p_pf, "irs990_grant_org")},
            "fac_sam_sbir": {
                "sam_public_v2": _pin(p_sam, "sam"),
                "sbir_awards": _pin(p_sbir, "sam"),
            },
            "dol_form5500": {
                "dol_f5500": _pin(p_5500, "dol_ebsa_ein_pn"),
                "dol_sch_c_item2": _pin(p_schc, "dol_ebsa_ein_pn"),
            },
            "pcaob_form_ap": {"pcaob_form_ap": _pin(p_pcaob, "pcaob_firm_id")},
            "fcc_bdc_ipeds": {
                "fcc_bdc_providers": _pin(p_fcc, "fcc_frn"),
                "ipeds_hd:2024": _pin(p_ipeds, "ipeds_unitid"),
            },
            "epa_tri": {"epa_tri_facilities": _pin(p_tri, "epa_tri_facility")},
        }
        opts = EngineOptions(
            as_of=AS_OF,
            allow_tier2_mint=True,
            run_precision_gate=False,
            phase_cache_dir=cache_dir,
        )
        try:
            return run_connectors(
                base_snap,
                connectors,
                output_dir=out_dir,
                ledger=load_ledger(ledger_path),
                options=opts,
                connector_input_pins=per_conn_pins,
            )
        except UnissuedAnchorError as exc:
            unissued: tuple[Anchor, ...] = exc.unissued_anchors
            issue(unissued, ledger_path)
            return run_connectors(
                base_snap,
                connectors,
                output_dir=out_dir,
                ledger=load_ledger(ledger_path),
                options=opts,
                connector_input_pins=per_conn_pins,
            )

    cache_dir = tmp_path / "phase_cache"
    res1 = _run_phase1(tmp_path / "out_run1", cache_dir, EpaTriConnector(ghgp_parent_path=ghgp_path))
    assert res1.phase_cache_events and all(ev["status"] == "miss" for ev in res1.phase_cache_events)

    # Phase 2: Run GleifCrosswalkConnector against Phase 1's materialized snapshot so BOTH
    # Fed NIC LEIs (549300E2EBHC00000011, 549300E2EBNK00000022) AND base SEC CIKs (0000999901, 0000999902)
    # are live in entity-identifiers for real Stage 4A (shared QCC) & Stage 4C (cross-entity CIK<->LEI) checks!
    snap_after_p1 = connector_engine._make_intermediate_base_snapshot(
        base_snap, tmp_path / "out_run1", res1
    )
    res_gleif = run_connectors(
        snap_after_p1,
        [GleifCrosswalkConnector()],
        output_dir=tmp_path / "out_run_gleif",
        ledger=load_ledger(ledger_path),
        options=EngineOptions(
            as_of=AS_OF,
            allow_tier2_mint=True,
            run_precision_gate=False,
        ),
        connector_input_pins={
            "gleif_crosswalk": {
                "gleif_qcc": _pin(p_qcc, "qcc"),
                "zenodo_25470584": _pin(zen_pq, "lei"),
            }
        },
    )

    con = duckdb.connect(":memory:")
    try:
        rq_p = str(res_gleif.tables_dir / "linked/review-queue.parquet")
        rel_p = str(res_gleif.tables_dir / "linked/entity-relationships.parquet")
        m_p = str(res_gleif.tables_dir / "linked/entity-matches.parquet")
        id_p = str(res_gleif.tables_dir / "linked/entity-identifiers.parquet")

        # (a) ZERO identifier-conflict quarantines across all 8 connectors (shared opeid/qcc/cage/duns/ein + Zenodo CIK<->LEI)!
        conflicts = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{rq_p}') WHERE category = 'identifier-conflict'"
        ).fetchone()[0]
        assert conflicts == 0

        # Cross-entity Zenodo CIK<->LEI landed cleanly as non-poisoning org_mention proposal (0 open_held_keys on lei/sec)!
        zen_props = con.execute(
            f"""
            SELECT left_source_system, right_source_system
            FROM read_parquet('{rq_p}')
            WHERE category = 'zenodo-cik-lei-merge-proposal'
            """
        ).fetchall()
        assert zen_props == [("org_mention", None)]

        # Unique QCC admitted, shared QCC skipped, Zenodo 1-sided LEI attached to SEC 0000999902!
        qcc_ids = {
            r[0]
            for r in con.execute(
                f"SELECT source_identifier FROM read_parquet('{id_p}') WHERE source_system = 'qcc'"
            ).fetchall()
        }
        assert qcc_ids == {"QKYS4PT7M2"}
        sec_lei = con.execute(
            f"""
            SELECT i2.source_identifier
            FROM read_parquet('{id_p}') AS i1
            JOIN read_parquet('{id_p}') AS i2 ON i2.org_id = i1.org_id
            WHERE i1.source_system = 'sec' AND i1.source_identifier = '0000999902'
              AND i2.source_system = 'lei'
            """
        ).fetchall()
        assert sec_lei == [("549300ISSUER00000033",)]

        # (b) DOL Form 5500 2025 filing at as_of=2026-12-25 emits publishable plan_service_provider_for AND entity-matches!
        dol_pub_rels = con.execute(
            f"""
            SELECT COUNT(*) FROM read_parquet('{rel_p}')
            WHERE relationship_type = 'plan_service_provider_for'
              AND object_identifier = '551234567-001'
              AND audience = 'publishable'
            """
        ).fetchone()[0]
        assert dol_pub_rels == 1

        dol_matches = con.execute(
            f"""
            SELECT COUNT(*) FROM read_parquet('{m_p}')
            WHERE source_key = '551234567-001'
            """
        ).fetchone()[0]
        assert dol_matches == 1

        # Verify EPA TRI GHGRP resolved to Example Public Holdings Inc. (0000999901) on Run 1!
        epa_parent_1 = con.execute(
            f"""
            SELECT object_identifier FROM read_parquet('{rel_p}')
            WHERE relationship_type = 'epa_tri_parent_of'
              AND subject_identifier = 'tri-fac:19801EXMPL00001'
            """
        ).fetchall()
        assert epa_parent_1 == [("0000999901",)]
    finally:
        con.close()

    # (c) Repeat run with identical same-basename GHGRP file -> phase_cache_dir HIT;
    #     then overwrite same-basename GHGRP .xlsb with Example Public Issuer Corp. (0000999902) -> MUST invalidate cache!
    res1_hit = _run_phase1(tmp_path / "out_run1_hit", cache_dir, EpaTriConnector(ghgp_parent_path=ghgp_path))
    assert res1_hit.phase_cache_events and all(ev["status"] == "hit" for ev in res1_hit.phase_cache_events)

    _build_minimal_xlsb_for_e2e(
        ghgp_path,
        [
            ["GHGRP FACILITY ID", "FRS ID (FACILITY)", "REPORTING YEAR", "PARENT COMPANY NAME", "PARENT CO. STATE", "PARENT CO. ZIP", "PARENT CO. PERCENT OWNERSHIP"],
            [1001, "110070921944", 2023, "Example Public Issuer Corp.", "DE", "19801", 100.0],
        ],
    )
    res2 = _run_phase1(tmp_path / "out_run2", cache_dir, EpaTriConnector(ghgp_parent_path=ghgp_path))
    assert res2.phase_cache_events and any(ev["status"] == "miss" for ev in res2.phase_cache_events)
    con2 = duckdb.connect(":memory:")
    try:
        epa_parent_2 = con2.execute(
            f"""
            SELECT object_identifier FROM read_parquet('{res2.tables_dir / "linked/entity-relationships.parquet"}')
            WHERE relationship_type = 'epa_tri_parent_of'
              AND subject_identifier = 'tri-fac:19801EXMPL00001'
            """
        ).fetchall()
        assert epa_parent_2 == [("0000999902",)]
    finally:
        con2.close()
