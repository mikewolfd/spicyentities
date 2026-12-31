"""Unit, planted-PII negative-control, and cross-connector schema-contract tests for
Canada OCL/CAL Federal Lobbying and all 7 Wave 3B connectors.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import zipfile
from collections import Counter
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from ddk.catalog import build_catalog as ddk_build_catalog

from spicyentities import guards, schema_contract
from spicyentities.base_snapshot import freeze_base_snapshot, load_base_snapshot
from spicyentities.build import build_seed_release, write_catalog_declarations
from spicyentities.connector_engine import (
    EngineOptions,
    _validate_connector_output_duckdb,
    run_connectors,
)
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    validate_connector_registration,
)
from spicyentities.connectors.canada_lobbying import (
    BENEFICIARY_NON_CORPORATE_STRIPPED_COLUMNS,
    PRIMARY_STRIPPED_PII_COLUMNS,
    CanadaLobbyingConnector,
    clean_ocl_text,
    is_non_corporate_beneficiary,
    scrub_ocl_contact_pii,
    retype_base_canada_lobbying,
    strip_canada_beneficiary_row,
    strip_canada_primary_row,
)
from spicyentities.connectors.dol_olms_persuaders import DolOlmsPersuadersConnector
from spicyentities.connectors.faa_aircraft import FaaAircraftConnector
from spicyentities.connectors.fcc_broadcast_323 import FccBroadcast323Connector
from spicyentities.connectors.ferc_561_fed_boards import Ferc561FedBoardsConnector
from spicyentities.connectors.gsa_faca import GsaFacaConnector
from spicyentities.connectors.nrc_reactors import NrcReactorsConnector
from spicyentities.ddk_backend import DdkSeedCatalogBackend
from spicyentities.fixtures import write_fixture_ledger
from spicyentities.guards import relationship_id, relationship_key


def _pin_file(path: Path, system: str) -> ConnectorInputPin:
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    return ConnectorInputPin(
        system=system,
        provenance="retained",
        path=path,
        sha256=digest,
        observed_at="2026-12-25T00:00:00Z",
        scope="unit-test",
    )


def _output_contains_text(out: ConnectorOutput, needle: str) -> bool:
    needle_l = needle.lower()
    for tbl in (
        out.entity_obs,
        out.id_claim,
        out.rel_claim,
        out.label_claim,
        out.judgement_or_queue,
    ):
        for row in tbl.to_pylist():
            for val in row.values():
                if val is not None and needle_l in str(val).lower():
                    return True
    return False


def test_canada_ocl_row_sanitizers_strip_all_mandatory_pii_columns() -> None:
    assert PRIMARY_STRIPPED_PII_COLUMNS == frozenset(
        {
            "RGSTRNT_ADDRESS_ADRESSE_DCLRNT",
            "RGSTRNT_TEL_DCLRNT",
            "RGSTRNT_FAX_DCLRNT",
            "FIRM_TEL_FIRME",
            "FIRM_FAX_FIRME",
            "CLIENT_ORG_CORP_TEL",
            "CLIENT_ORG_CORP_FAX",
        }
    )
    assert BENEFICIARY_NON_CORPORATE_STRIPPED_COLUMNS == frozenset(
        {"STREET_RUE_1", "STREET_RUE_2", "POST_CODE_POSTAL"}
    )

    assert clean_ocl_text("null") == ""
    assert clean_ocl_text("d\x92autorit\u00e9s\xa0") == "d\u2019autorit\u00e9s"

    sanitized_primary = strip_canada_primary_row(
        {
            "REG_ID_ENR": "503582",
            "EN_FIRM_NM_FIRME_AN": "Devon Group",
            "FR_FIRM_NM_FIRME": "null",
            "RGSTRNT_ADDRESS_ADRESSE_DCLRNT": "900 SECRET HOME BAY ST",
            "RGSTRNT_TEL_DCLRNT": "416-555-0101",
            "RGSTRNT_FAX_DCLRNT": "416-555-0102",
            "FIRM_TEL_FIRME": "416-555-0103",
            "FIRM_FAX_FIRME": "416-555-0104",
            "CLIENT_ORG_CORP_TEL": "416-555-0105",
            "CLIENT_ORG_CORP_FAX": "416-555-0106",
            "FIRM_ADDRESS_ADRESSE_FIRME": "100 FIRM SECRET AVE",
            "CLIENT_ORG_CORP_ADDRESS_ADRESSE_CLIENT_ORG_CORP": "200 CLIENT SECRET BLVD",
        }
    )
    for col in PRIMARY_STRIPPED_PII_COLUMNS:
        assert col not in sanitized_primary
    assert "FIRM_ADDRESS_ADRESSE_FIRME" not in sanitized_primary
    assert "CLIENT_ORG_CORP_ADDRESS_ADRESSE_CLIENT_ORG_CORP" not in sanitized_primary
    assert sanitized_primary["FR_FIRM_NM_FIRME"] == ""
    assert sanitized_primary["EN_FIRM_NM_FIRME_AN"] == "Devon Group"

    # Non-corporate beneficiary (BNF_TYPE=4 natural person) -> strips STREET_RUE_1, STREET_RUE_2, POST_CODE_POSTAL!
    indiv_ben = {
        "REG_ID_ENR": "503582",
        "BNF_TYPE": "4",
        "EN_BNF_NM_AN": "DOUG HOLTBY",
        "FR_BNF_NM": "null",
        "STREET_RUE_1": "7230 ARBUTUS ROAD",
        "STREET_RUE_2": "UNIT 2B",
        "CITY_VILLE": "WEST VANCOUVER",
        "POST_CODE_POSTAL": "V7W 2L5",
        "PROV_STATE_PROV_ETAT": "BC",
        "COUNTRY_PAYS": "CAN",
    }
    assert is_non_corporate_beneficiary(indiv_ben) is True
    clean_indiv = strip_canada_beneficiary_row(indiv_ben)
    assert clean_indiv["_is_non_corporate"] is True
    for col in BENEFICIARY_NON_CORPORATE_STRIPPED_COLUMNS:
        assert col not in clean_indiv

    # Corporate beneficiary (BNF_TYPE=3 Subsidiary) -> retained as corporate!
    corp_ben = {
        "REG_ID_ENR": "503582",
        "BNF_TYPE": "3",
        "EN_BNF_NM_AN": "SYNENCO ENERGY INC",
        "FR_BNF_NM": "null",
        "STREET_RUE_1": "801-6TH AVE SW SUITE 2850",
        "STREET_RUE_2": "null",
        "CITY_VILLE": "CALGARY",
        "POST_CODE_POSTAL": "T2P 4A3",
        "PROV_STATE_PROV_ETAT": "AB",
        "COUNTRY_PAYS": "CAN",
    }
    assert is_non_corporate_beneficiary(corp_ben) is False
    clean_corp = strip_canada_beneficiary_row(corp_ben)
    assert clean_corp["_is_non_corporate"] is False
    assert clean_corp["EN_BNF_NM_AN"] == "SYNENCO ENERGY INC"

    # BLOCKER 2: BNF_TYPE='4' titled natural persons (containing corporate suffixes!) MUST be classified
    # non-corporate, stripped of street/postal, and NEVER minted as public organization entities!
    for titled_name in (
        "ROBERT H. LEE, CHAIRMAN, PROSPERO INTERNATIONAL REALTY INC.",
        "JOSEPH SEGAL, PRESIDENT, KINGSWOOD CAPITAL CORPORATION",
        "GROUPE PROCYCLE INC.C/O RAYMOND DUTIL, PRESIDENT",
        "INTUIT INC. (BEANIE MCKAY, V.P.)",
    ):
        titled_row = {
            "REG_ID_ENR": "503582",
            "BNF_TYPE": "4",
            "EN_BNF_NM_AN": titled_name,
            "FR_BNF_NM": "null",
            "STREET_RUE_1": "999 TITLED PRIVATE HOME ST",
            "STREET_RUE_2": "SUITE 12",
            "CITY_VILLE": "VANCOUVER",
            "POST_CODE_POSTAL": "V6C 1G8",
            "PROV_STATE_PROV_ETAT": "BC",
            "COUNTRY_PAYS": "CAN",
        }
        assert is_non_corporate_beneficiary(titled_row) is True, titled_name
        stripped = strip_canada_beneficiary_row(titled_row)
        assert stripped["_is_non_corporate"] is True
        for col in BENEFICIARY_NON_CORPORATE_STRIPPED_COLUMNS:
            assert col not in stripped

    # BLOCKER 2 fail-closed: EVEN a corporate BNF_TYPE='4' row unconditionally strips street/postal!
    corp_t4 = {
        "REG_ID_ENR": "503582",
        "BNF_TYPE": "4",
        "EN_BNF_NM_AN": "ROTHMANS, BENSON & HEDGES INC.",
        "FR_BNF_NM": "null",
        "STREET_RUE_1": "1500 DON MILLS RD",
        "STREET_RUE_2": "FLOOR 4",
        "CITY_VILLE": "NORTH YORK",
        "POST_CODE_POSTAL": "M3B 3L1",
        "PROV_STATE_PROV_ETAT": "ON",
        "COUNTRY_PAYS": "CAN",
    }
    assert is_non_corporate_beneficiary(corp_t4) is False
    stripped_t4 = strip_canada_beneficiary_row(corp_t4)
    for col in BENEFICIARY_NON_CORPORATE_STRIPPED_COLUMNS:
        assert col not in stripped_t4

    # WARNING 6: scrub embedded phone numbers and emails from DPOH/POH free-text fields!
    assert scrub_ocl_contact_pii("Mary Coyle - 613-943-1338") == "Mary Coyle"
    assert scrub_ocl_contact_pii("zeina.ayoub.415@parl.gc.ca") == ""


def test_canada_lobbying_end_to_end_and_planted_pii_negative_control(tmp_path: Path) -> None:
    conn = CanadaLobbyingConnector()
    assert validate_connector_registration(conn) == []

    reg_zip = tmp_path / "registrations_enregistrements_ocl_cal.zip"
    with zipfile.ZipFile(reg_zip, "w") as zf:
        zf.writestr(
            "Registration_PrimaryExport.csv",
            "REG_ID_ENR,REG_TYPE_ENR,REG_NUM_ENR,VERSION_CODE,EN_FIRM_NM_FIRME_AN,FR_FIRM_NM_FIRME,"
            "FIRM_ADDRESS_ADRESSE_FIRME,FIRM_TEL_FIRME,FIRM_FAX_FIRME,RGSTRNT_NUM_DECLARANT,"
            "RGSTRNT_LAST_NM_DCLRNT,RGSTRNT_1ST_NM_PRENOM_DCLRNT,RGSTRNT_ADDRESS_ADRESSE_DCLRNT,"
            "RGSTRNT_TEL_DCLRNT,RGSTRNT_FAX_DCLRNT,CLIENT_ORG_CORP_PROFIL_ID_PROFIL_CLIENT_ORG_CORP,"
            "CLIENT_ORG_CORP_NUM,EN_CLIENT_ORG_CORP_NM_AN,FR_CLIENT_ORG_CORP_NM,"
            "CLIENT_ORG_CORP_ADDRESS_ADRESSE_CLIENT_ORG_CORP,CLIENT_ORG_CORP_TEL,CLIENT_ORG_CORP_FAX,"
            "EFFECTIVE_DATE_VIGUEUR,END_DATE_FIN,POSTED_DATE_PUBLICATION\n"
            "503582,1,777409-14075-1,V5,Devon Group,Groupe Devon,100 FIRM SECRET RD,416-555-7001,416-555-7002,"
            "777409,MacKay,Cameron,\"900 SECRET REGISTRANT BAY ST, TORONTO\",416-555-7003,416-555-7004,"
            "211779,14075,Schneider Power Inc.,Energie Schneider Inc.,200 CLIENT SECRET BLVD,416-555-7005,416-555-7006,"
            "2024-01-15,2024-12-31,2024-01-16\n"
            "611057,2,777408-4993-11,V5,null,null,null,null,null,777408,Sleeman,John,null,519-555-8001,null,"
            "455370,4993,Sleeman Breweries Ltd.,null,300 BREWERY SECRET WAY,519-555-8002,519-555-8003,"
            "2024-02-01,null,2024-02-02\n",
        )
        zf.writestr(
            "Registration_ConsultantLobbyistsExport.csv",
            "RGSTRNT_NUM_DECLARANT,CLIENT_ORG_CORP_PROFIL_ID_PROFIL_CLIENT_ORG_CORP,LBBYST_ID_LBBYST,"
            "LBBYST_LAST_NM_LBBYST,LBBYST_1ST_NM_PRENOM_LBBYST,DPOH_IND_TCPD,POH_IND_TCP\n"
            "777409,211779,593111,Kramchynsky,Roberta,Y,Y\n",
        )
        zf.writestr(
            "Registration_InHouseLobbyistsExport.csv",
            "CLIENT_ORG_CORP_PROFIL_ID_PROFIL_CLIENT_ORG_CORP,LBBYST_ID_LBBYST,LBBYST_POSITION_POSTE_LBBYST,"
            "LBBYST_LAST_NM_LBBYST,LBBYST_FIRST_NM_PRENOM_LBBYST,DPOH_IND_TCPD,POH_IND_TCP\n"
            "455370,758964,VP Government Affairs,Salloum,Nuha Nancy,N,N\n",
        )
        zf.writestr(
            "Registration_PublicOfficeExport.csv",
            "LOBBYIST_ID_LOBBYISTE,POH_NUM_TCP,DPOH_IND_TCPD,TITLE_TITRE,BRANCH_DIRECTION,INSTITUTION\n"
            "593111,124685,Y,Senior Policy Advisor,Minister Office,Natural Resources Canada\n",
        )
        zf.writestr(
            "Registration_BeneficiariesExport.csv",
            "REG_ID_ENR,BNF_TYPE,EN_BNF_NM_AN,FR_BNF_NM,STREET_RUE_1,STREET_RUE_2,CITY_VILLE,POST_CODE_POSTAL,PROV_STATE_PROV_ETAT,COUNTRY_PAYS\n"
            "503582,3,SYNENCO ENERGY INC,null,801-6TH AVE SW SUITE 2850,null,CALGARY,T2P 4A3,AB,CAN\n"
            "503582,4,DOUG HOLTBY,null,7230 PLANTED ARBUTUS HOME RD,APT 7 SECRET,WEST VANCOUVER,V7W 2L5,BC,CAN\n"
            "503582,4,\"ROBERT H. LEE, CHAIRMAN, PROSPERO INTERNATIONAL REALTY INC.\",null,111 PROSPERO HOME RD,PENTHOUSE,VANCOUVER,V6C 1G8,BC,CAN\n"
            "503582,4,\"JOSEPH SEGAL, PRESIDENT, KINGSWOOD CAPITAL CORPORATION\",null,222 KINGSWOOD HOME AVE,UNIT 1,VANCOUVER,V6E 2E9,BC,CAN\n",
        )
        zf.writestr(
            "Registration_GovernmentInstExport.csv",
            "REG_ID_ENR,INSTITUTION\n"
            "503582,Natural Resources Canada (NRCan)\n",
        )

    comm_zip = tmp_path / "communications_ocl_cal.zip"
    with zipfile.ZipFile(comm_zip, "w") as zf:
        zf.writestr(
            "Communication_PrimaryExport.csv",
            "COMLOG_ID,CLIENT_ORG_CORP_NUM,EN_CLIENT_ORG_CORP_NM_AN,FR_CLIENT_ORG_CORP_NM,"
            "REGISTRANT_NUM_DECLARANT,RGSTRNT_LAST_NM_DCLRNT,RGSTRNT_1ST_NM_PRENOM_DCLRNT,"
            "COMM_DATE,REG_TYPE_ENR,SUBMISSION_DATE_SOUMISSION,POSTED_DATE_PUBLICATION,PREV_COMLOG_ID_PRECEDNT\n"
            "100535,14075,Schneider Power Inc.,null,777409,MacKay,Cameron,2024-06-15,1,2024-07-01,2024-07-02,null\n",
        )
        zf.writestr(
            "Communication_DpohExport.csv",
            "COMLOG_ID,DPOH_LAST_NM_TCPD,DPOH_FIRST_NM_PRENOM_TCPD,DPOH_TITLE_TITRE_TCPD,"
            "BRANCH_UNIT_DIRECTION_SERVICE,OTHER_INSTITUTION_AUTRE,INSTITUTION\n"
            "100535,Hincke,Joseph,Assistant Deputy Minister,Energy Policy,null,Natural Resources Canada (NRCan)\n"
            "100535,Coyle,Mary,613-943-1338,Senate,null,Senate of Canada\n"
            "100535,Ayoub,Zeina,zeina.ayoub.415@parl.gc.ca,House,null,House of Commons\n",
        )

    pin_reg = _pin_file(reg_zip, "canada_ocl_registrations")
    pin_comm = _pin_file(comm_zip, "canada_ocl_communications")
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 25),
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "canada_ocl_registrations": pin_reg,
                "canada_ocl_communications": pin_comm,
            },
        )
    )
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset({pin_reg.sha256, pin_comm.sha256}),
        allow_tier2_mint=True,
    )

    # Entities: 1 firm (Devon Group), 2 clients (Schneider Power, Sleeman), 1 corp beneficiary (SYNENCO), 3 lobbyists (Cameron MacKay, Roberta Kramchynsky, Nuha Nancy Salloum) = 7!
    obs = out.entity_obs.to_pylist()
    assert len(obs) == 7
    assert not any(r["canonical_name"] == "DOUG HOLTBY" for r in obs)
    assert not any("ROBERT H. LEE" in r["canonical_name"] for r in obs)
    assert not any("JOSEPH SEGAL" in r["canonical_name"] for r in obs)
    assert any(r["canonical_name"] == "SYNENCO ENERGY INC" for r in obs)

    # Bilingual aliases (Groupe Devon & Energie Schneider Inc.) captured in label_claim!
    lbls = {r["label"] for r in out.label_claim.to_pylist()}
    assert {"Groupe Devon", "Energie Schneider Inc."} == lbls

    # Relationships: canada_lobbies_for (2: firm->client + firm->corp beneficiary), canada_lobbyist_at (3),
    # canada_lobbied_institution (4: reg target + 3 DPOH comm logs across 3 institutions) = 9!
    rels = out.rel_claim.to_pylist()
    assert Counter(r["relationship_type"] for r in rels) == {
        "canada_lobbies_for": 2, "canada_lobbyist_at": 3, "canada_lobbied_institution": 4,
    }
    assert any("former_dpoh:Senior Policy Advisor / Natural Resources Canada" in (r["role_detail"] or "") for r in rels)
    assert any("channel=dpoh_communication" in (r["role_detail"] or "") and "Joseph Hincke" in (r["role_detail"] or "") for r in rels)
    assert any("dpoh=Mary Coyle" in (r["role_detail"] or "") for r in rels)

    # Planted-PII negative control: ZERO leaks of ALL 7 primary tel/fax/address columns,
    # non-corporate/titled BNF_TYPE=4 street/postal/names, OR embedded DPOH phone/email strings!
    for forbidden in (
        "900 SECRET REGISTRANT BAY ST",
        "100 FIRM SECRET RD",
        "200 CLIENT SECRET BLVD",
        "300 BREWERY SECRET WAY",
        "416-555-7001",
        "416-555-7002",
        "416-555-7003",
        "416-555-7004",
        "416-555-7005",
        "416-555-7006",
        "519-555-8001",
        "519-555-8002",
        "519-555-8003",
        "7230 PLANTED ARBUTUS HOME RD",
        "APT 7 SECRET",
        "V7W 2L5",
        "DOUG HOLTBY",
        "ROBERT H. LEE",
        "JOSEPH SEGAL",
        "111 PROSPERO HOME RD",
        "222 KINGSWOOD HOME AVE",
        "613-943-1338",
        "zeina.ayoub.415@parl.gc.ca",
    ):
        assert not _output_contains_text(out, forbidden), f"Canada OCL PII leaked: {forbidden!r}"

    # WARNING 1: backslash traversal in Canada OCL ZIP refused fail-closed!
    bad_ocl = tmp_path / "bad_ocl.zip"
    with zipfile.ZipFile(bad_ocl, "w") as zf:
        zf.writestr("Registration_PrimaryExport.csv", "REG_ID_ENR\n1\n")
        zf.writestr("sub\\..\\evil.csv", "x\n1\n")
    with pytest.raises(ValueError, match="backslash"):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 25),
                base_tables={},
                scratch_dir=tmp_path / "scratch_bad",
                input_pins={"canada_ocl_registrations": _pin_file(bad_ocl, "canada_ocl_registrations")},
            )
        )

    # Symlink & remote URI refusal
    sym = tmp_path / "sym_reg.zip"
    sym.symlink_to(reg_zip)
    with pytest.raises(ValueError, match="symlink"):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 25),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={"canada_ocl_registrations": _pin_file(sym, "canada_ocl_registrations")},
            )
        )
    with pytest.raises(ValueError, match="remote URI"):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 25),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={
                    "canada_ocl_registrations": ConnectorInputPin(
                        system="canada_ocl_registrations",
                        provenance="retained",
                        path=Path("https://lobbycanada.gc.ca/registrations.zip"),
                        sha256="c" * 64,
                        observed_at="2026-12-25T00:00:00Z",
                        scope="test",
                    )
                },
            )
        )


def test_all_seven_wave3b_connectors_satisfy_guards_and_schema_contract() -> None:
    """Verify every Wave 3B connector passes registration, guards, and schema_contract.v1.json parity."""
    contract = schema_contract.load_schema_contract()
    contract_preds = set(contract["predicates"].keys())

    connectors = (
        FaaAircraftConnector(),
        FccBroadcast323Connector(),
        NrcReactorsConnector(),
        GsaFacaConnector(),
        DolOlmsPersuadersConnector(),
        Ferc561FedBoardsConnector(),
        CanadaLobbyingConnector(),
    )
    assert len({c.name for c in connectors}) == 7

    for conn in connectors:
        violations = validate_connector_registration(conn)
        assert violations == [], f"{conn.name} failed registration: {violations}"
        for sys_name in conn.identifier_systems:
            assert sys_name in guards.SYSTEM_DEFINITIONS, f"{conn.name}: unregistered system {sys_name}"
        for rel_type in conn.relationship_types:
            assert rel_type in guards.RELATIONSHIP_TYPES, f"{conn.name}: unregistered rel {rel_type}"
            assert rel_type in contract_preds, f"{conn.name}: {rel_type} missing from schema_contract.v1.json"
        for asserter in conn.asserters:
            assert asserter in guards.RELATIONSHIP_ASSERTERS, f"{conn.name}: unregistered asserter {asserter}"
        # Zero private host paths in connector metadata!
        private_prefix = "/" + "Users/"
        assert private_prefix not in conn.raw_visual_review_ref.review_doc_path
        assert private_prefix not in conn.raw_visual_review_ref.original_path
        assert private_prefix not in conn.raw_visual_review_ref.viewed_image_path


class _OfflineDdkBackend(DdkSeedCatalogBackend):
    """Minimal offline DDK backend for E2E fixture base snapshot generation."""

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
            pq.write_table(
                pa.table({c: pa.array([], type=pa.string()) for c in cols}),
                out_path,
            )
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


def test_wave3b_all_seven_connectors_e2e_run_connectors_and_phase_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """BLOCKER 3 E2E: run ALL 7 Wave 3B connectors through connector_engine.run_connectors()
    with phase_cache_dir against a frozen fixture base snapshot containing bioguide:J000013
    (Henry M. Jackson), proving:
    1. Cold run -> cache MISS; warm re-run -> cache HIT (0 re-extracts on retry),
    2. 0 spurious identifier-conflict quarantines on emitted GAO FVRA opm_plum_appointee obs,
    3. 0 open_held_keys poisoning of base people (bioguide:J000013),
    4. Valid Stage 4 tables with 0 dangling appointed_to subjects!
    """
    as_of = date(2026, 12, 25)
    project = write_catalog_declarations(tmp_path / "datamap")
    ledger_tail = write_fixture_ledger(tmp_path / "ledger")
    fake_docspec = tmp_path / "mock-docspec"
    fake_docspec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    fake_docspec.chmod(0o700)
    seed_res = build_seed_release(
        tmp_path / "catalog",
        backend=_OfflineDdkBackend(),
        docspec=fake_docspec,
        project_path=project,
        first_release=True,
        fixture_only=True,
    )
    snap_dir = tmp_path / "base_snapshot"
    manifest = freeze_base_snapshot(
        catalog_dir=seed_res.catalog_dir,
        data_dir=seed_res.data_dir,
        output_dir=snap_dir,
        ledger_path=ledger_tail,
    )
    base = load_base_snapshot(snap_dir, expected_lock_sha256=manifest.lock_sha256)

    inputs = tmp_path / "inputs"
    inputs.mkdir()

    # 1. FAA fixture (government aircraft corroborated to Environmental Protection Agency in fixture base)
    faa_zip = inputs / "ReleasableAircraft.zip"
    faa_headers = [
        "N-NUMBER", "SERIAL NUMBER", "MFR MDL CODE", "ENG MFR MDL", "YEAR MFR",
        "TYPE REGISTRANT", "NAME", "STREET", "STREET2", "CITY", "STATE", "ZIP CODE",
        "REGION", "COUNTY", "COUNTRY", "LAST ACTION DATE", "CERT ISSUE DATE",
        "CERTIFICATION", "TYPE AIRCRAFT", "TYPE ENGINE", "STATUS CODE", "MODE S CODE",
        "FRACT OWNER", "AIR WORTH DATE", "OTHER NAMES(1)", "OTHER NAMES(2)",
        "OTHER NAMES(3)", "OTHER NAMES(4)", "OTHER NAMES(5)", "EXPIRATION DATE",
        "UNIQUE ID", "KIT MFR", "KIT MODEL", "MODE S CODE HEX", "",
    ]
    faa_row = [""] * len(faa_headers)
    faa_row[0], faa_row[5], faa_row[6], faa_row[10], faa_row[14], faa_row[16], faa_row[29], faa_row[30] = (
        "1006G", "5", "Environmental Protection Agency", "DC", "US", "20200115", "20290131", "U1"
    )
    with zipfile.ZipFile(faa_zip, "w") as zf:
        zf.writestr("MASTER.txt", "\ufeff" + ",".join(faa_headers) + "\n" + ",".join(faa_row) + "\n")

    # 2. FCC 323 fixture
    fcc_zip = inputs / "323-spreadsheets.zip"
    wb_fcc = openpyxl.Workbook()
    ws_fcc = wb_fcc.active
    ws_fcc.title = "Tables 1 and 2"
    ws_fcc.append([None] * 10)
    ws_fcc.append([
        "Call Sign (as of December 2024)", "10/1/2023 Call Sign (if different)", "FCC ID",
        "City", "State", "Metro 1-100", "Metro 101+", "Outside Metro",
        "Licensee (as of December 2024)", "10/1/2023 Licensee",
    ])
    ws_fcc.append(["KFMZ", "", 2, "BROOKFIELD", "MO", 0, 0, 1, "CASCADE RADIO LLC", "CASCADE RADIO LLC"])
    fcc_bio = io.BytesIO()
    wb_fcc.save(fcc_bio)
    with zipfile.ZipFile(fcc_zip, "w") as zf:
        zf.writestr("AM Commercial.xlsx", fcc_bio.getvalue())

    # 3. NRC fixture
    nrc_xlsx = inputs / "reactors-operating.xlsx"
    wb_nrc = openpyxl.Workbook()
    ws_nrc = wb_nrc.active
    ws_nrc.append([
        "Year of Update", "Plant Name, Unit Number", "Docket Number", "License Number",
        "Location", "Parent Company Utility Name", "Licensee",
        "Operating License Issued", "Operating License Expires",
    ])
    ws_nrc.append([
        "2024", "Palo Verde Unit 2", "0'5000529", "NPF-51", "Wintersburg, AZ",
        "Arizona Public Service Company", "Arizona Public Service Company",
        date(1986, 4, 24), date(2046, 4, 24),
    ])
    wb_nrc.save(nrc_xlsx)

    # 4. GSA FACA fixture (includes Henry M. Jackson matching fixture bioguide:J000013!)
    faca_zip = inputs / "FACAData2025.zip"
    with zipfile.ZipFile(faca_zip, "w") as zf:
        zf.writestr(
            "FACAData2025/Committee History_2025.csv",
            "Committee: Committee System ID,Agency Abbr,Agency Name,Committee Name,Committee Number,Fiscal Year\n"
            "COM-042706,DOI,Interior Department,National Parks Advisory Board,1294,2025\n",
        )
        zf.writestr(
            "FACAData2025/Committee Member Report-2025.csv",
            "Committee: Committee System ID,Fiscal Year,First Name,Middle Name,Last Name,Chairperson,Occupation Or Affiliation\n"
            "COM-042706,2025,Henry,M.,Jackson,Yes,Civic Leader\n",
        )

    # 5. DOL OLMS fixture
    olms_gz = inputs / "olms_lm2021_engagements.jsonl.gz"
    with gzip.open(olms_gz, "wt", encoding="utf-8") as f:
        f.write(
            json.dumps({
                "formFiled": "LM-20",
                "rptId": 514492,
                "srNum": 214,
                "yrCovered": 2024,
                "empLabOrg": "BENNETT LABOR ADVISORS",
                "subLabOrg": "NORTHWOODS LOGISTICS INC",
                "state": "ME",
            }) + "\n"
        )

    # 6. FERC 561 + Fed Reserve + GAO FVRA fixture (Henry M. Jackson as Acting EPA Official -> triggers
    # name match against base bioguide:J000013 without agency corroboration!)
    ferc_gz = inputs / "ferc_form_561.csv.gz"
    with gzip.open(ferc_gz, "wt", encoding="utf-8") as f:
        f.write(
            "acesssionNumber,dockets,filed_date,director_name_parsed,calendar_year_parsed,description,ferc_cid\n"
            "20240123-5125,ID-7723,01/23/2024,Interlocking Positions for Henry M. Jackson,2024,"
            "\"EXELON CORPORATION submits Form 561 Annual Report\",C000191\n"
        )
    fed_csv = inputs / "fed_reserve_directors.csv"
    fed_csv.write_text(
        "report_year,district,board_name,director_class,director_name,title_and_affiliation\n"
        "2024,District 1-Boston,District 1-Boston,Class A,Bruce Van Saun,CEO Citizens Bank\n",
        encoding="utf-8",
    )
    fvra_zip = inputs / "Obama_Vacancies.zip"
    with zipfile.ZipFile(fvra_zip, "w") as zf:
        zf.writestr(
            "Vacancy.csv",
            "Administration,Control Number,Agency,Sub-Agency,Position Title,Date Vacancy Began\n"
            "Obama,5001,Environmental Protection Agency,,Acting Administrator,01/20/2021\n",
        )
        zf.writestr(
            "Acting.csv",
            "Control Number,Name,Start Date,End Date\n"
            "5001,Henry M. Jackson,01/20/2021,03/15/2021\n",
        )

    # 7. Canada OCL fixture
    ocl_reg = inputs / "registrations_enregistrements_ocl_cal.zip"
    with zipfile.ZipFile(ocl_reg, "w") as zf:
        zf.writestr(
            "Registration_PrimaryExport.csv",
            "REG_ID_ENR,REG_TYPE_ENR,REG_NUM_ENR,EN_FIRM_NM_FIRME_AN,FR_FIRM_NM_FIRME,"
            "RGSTRNT_NUM_DECLARANT,RGSTRNT_LAST_NM_DCLRNT,RGSTRNT_1ST_NM_PRENOM_DCLRNT,"
            "CLIENT_ORG_CORP_PROFIL_ID_PROFIL_CLIENT_ORG_CORP,CLIENT_ORG_CORP_NUM,"
            "EN_CLIENT_ORG_CORP_NM_AN,FR_CLIENT_ORG_CORP_NM,EFFECTIVE_DATE_VIGUEUR,END_DATE_FIN\n"
            "503582,1,777409-1,Devon Group,Groupe Devon,777409,MacKay,Cameron,211779,14075,"
            "Schneider Power Inc.,Energie Schneider Inc.,2024-01-15,2024-12-31\n",
        )

    connectors = (
        FaaAircraftConnector(),
        FccBroadcast323Connector(),
        NrcReactorsConnector(),
        GsaFacaConnector(),
        DolOlmsPersuadersConnector(),
        Ferc561FedBoardsConnector(),
        CanadaLobbyingConnector(),
    )
    per_pins = {
        "faa_aircraft": {"faa_releasable_aircraft": _pin_file(faa_zip, "faa_releasable_aircraft")},
        "fcc_broadcast_323": {"fcc_323_commercial": _pin_file(fcc_zip, "fcc_323_commercial")},
        "nrc_reactors": {"nrc_operating_reactors": _pin_file(nrc_xlsx, "nrc_operating_reactors")},
        "gsa_faca": {"gsa_faca_data_2025": _pin_file(faca_zip, "gsa_faca_data_2025")},
        "dol_olms_persuaders": {"olms_lm2021_engagements": _pin_file(olms_gz, "olms_lm2021_engagements")},
        "ferc_561_fed_boards": {
            "ferc_561": _pin_file(ferc_gz, "ferc_561"),
            "fed_reserve_directors": _pin_file(fed_csv, "fed_reserve_directors"),
            "gao_fvra_obama": _pin_file(fvra_zip, "gao_fvra_obama"),
        },
        "canada_lobbying": {"canada_ocl_registrations": _pin_file(ocl_reg, "canada_ocl_registrations")},
    }

    extract_counts: dict[str, int] = {c.name: 0 for c in connectors}
    for conn in connectors:
        cls = type(conn)
        orig_extract = cls.extract

        def _make_wrapper(orig_fn: Any, cname: str) -> Any:
            def _wrapped(self: Any, ctx: ConnectorContext) -> ConnectorOutput:
                extract_counts[cname] += 1
                return orig_fn(self, ctx)

            return _wrapped

        monkeypatch.setattr(cls, "extract", _make_wrapper(orig_extract, conn.name))

    cache_dir = tmp_path / "phase_cache"
    opts = EngineOptions(as_of=as_of, two_phase=True, run_precision_gate=False)

    # Cold run: cache MISS, every connector extracts once!
    res1 = run_connectors(
        base,
        connectors,
        output_dir=tmp_path / "out_cold",
        ledger=ledger_tail,
        options=opts,
        connector_input_pins=per_pins,
        phase_cache_dir=cache_dir,
    )
    assert all(e["status"] == "miss" for e in res1.phase_cache_events)
    assert all(cnt == 1 for cnt in extract_counts.values()), extract_counts

    # Warm run: 100% cache HIT, ZERO re-extracts!
    res2 = run_connectors(
        base,
        connectors,
        output_dir=tmp_path / "out_warm",
        ledger=ledger_tail,
        options=opts,
        connector_input_pins=per_pins,
        phase_cache_dir=cache_dir,
    )
    assert all(e["status"] == "hit" for e in res2.phase_cache_events)
    assert all(cnt == 1 for cnt in extract_counts.values()), extract_counts

    # Verify Stage 4 outputs: ZERO identifier-conflict quarantine on GAO FVRA opm_plum_appointee,
    # ZERO open_held_keys poisoning of bioguide:J000013, and ZERO dangling appointed_to subjects!
    con = duckdb.connect(":memory:")
    try:
        people_p = res1.tables_dir / "linked/people.parquet"
        ids_p = res1.tables_dir / "linked/entity-identifiers.parquet"
        rels_p = res1.tables_dir / "linked/entity-relationships.parquet"
        rq_p = res1.tables_dir / "linked/review-queue.parquet"

        # 1. GAO FVRA opm_plum_appointee entity_obs landed cleanly (NOT quarantined as identifier-conflict!)
        plum_ids = con.execute(
            f"""
            SELECT i.source_identifier, p.canonical_name
            FROM read_parquet('{ids_p}') AS i
            JOIN read_parquet('{people_p}') AS p ON p.person_id = i.person_id
            WHERE i.source_system = 'opm_plum_appointee'
            """
        ).fetchall()
        assert len(plum_ids) >= 1, "GAO FVRA opm_plum_appointee was unexpectedly quarantined!"
        assert any(name == "Henry M. Jackson" for _, name in plum_ids)

        # 2. ZERO identifier-conflict quarantines AND ZERO open_held_keys poisoning of bioguide:J000013
        #    or opm_plum_appointee in linked/review-queue.parquet!
        rq_rows = pq.read_table(rq_p).to_pylist()
        for r in rq_rows:
            assert r.get("category") != "identifier-conflict", f"Spurious quarantine: {r}"
            assert not (
                r.get("left_source_system") == "bioguide" and r.get("left_source_identifier") == "J000013"
            ), f"Base person bioguide:J000013 poisoned on left: {r}"
            assert not (
                r.get("right_source_system") == "bioguide" and r.get("right_source_identifier") == "J000013"
            ), f"Base person bioguide:J000013 poisoned on right: {r}"
            assert r.get("left_source_system") != "opm_plum_appointee", f"opm_plum_appointee self-quarantined: {r}"
            assert r.get("right_source_system") != "opm_plum_appointee", f"opm_plum_appointee poisoned: {r}"

        # Confirm our ER hints WERE emitted safely as person_mention with right=None!
        er_hints = [
            r
            for r in rq_rows
            if r.get("category")
            in (
                "gao-fvra-revolving-door-candidate",
                "gsa-faca-witness-er-candidate",
                "ferc-561-director-er-candidate",
            )
        ]
        assert len(er_hints) == 3
        assert all(
            h["left_source_system"] == "person_mention"
            and h["right_source_system"] is None
            and h["right_source_identifier"] is None
            for h in er_hints
        )

        # 3. ZERO dangling appointed_to subjects (every opm_plum_appointee subject resolves in entity-identifiers!)
        dangling_appointed = con.execute(
            f"""
            SELECT r.subject_system, r.subject_identifier
            FROM read_parquet('{rels_p}') AS r
            LEFT JOIN read_parquet('{ids_p}') AS i
              ON i.source_system = r.subject_system AND i.source_identifier = r.subject_identifier
            WHERE r.relationship_type = 'appointed_to'
              AND r.subject_system = 'opm_plum_appointee'
              AND i.person_id IS NULL
            """
        ).fetchall()
        assert dangling_appointed == [], f"Dangling appointed_to subjects: {dangling_appointed}"
    finally:
        con.close()


def test_canadian_rows_of_an_older_release_get_their_own_types(tmp_path: Path) -> None:
    """A row that a rerun has already landed is not doubled, and California's rows stay as they are."""
    def row(firm: str, kind: str, method: str, detail: str) -> dict[str, str | date]:
        key = relationship_key("state_lobbying_firm", firm, kind, "state_lobbying_client", "slob-client:ca:x")
        return {
            "relationship_id": relationship_id(key, "state-lobbying:filings", "2020-01-02"), "relationship_key": key,
            "relationship_type": kind, "valid_from": date(2020, 1, 2), "asserted_by": "state-lobbying:filings",
            "method_version": method, "role_detail": detail,
        }

    old, new = "canada-ocl-lobbying-connector@1.0", "canada-ocl-lobbying-connector@1.1"
    california = row("slob-firm:ca:acme", "state_lobbies_for", "state-lobbying-travel-connector@1.0", "state=CA")
    path = tmp_path / "relationships.parquet"
    pq.write_table(pa.Table.from_pylist([
        california,
        row("slob-firm:ca:ocl-carried", "state_lobbies_for", old, "carried"),
        row("slob-firm:ca:ocl-rerun", "state_lobbies_for", old, "carried"),
        row("slob-firm:ca:ocl-rerun", "canada_lobbies_for", new, "rerun"),
    ]), path, row_group_size=2)

    assert retype_base_canada_lobbying(path) == {"canada_lobbies_for": 1, "replaced": 1}
    expected = [
        california,
        row("slob-firm:ca:ocl-carried", "canada_lobbies_for", new, "carried"),
        row("slob-firm:ca:ocl-rerun", "canada_lobbies_for", new, "rerun"),
    ]
    assert pq.read_table(path).to_pylist() == expected
    assert retype_base_canada_lobbying(path) == {}
    assert pq.read_table(path).to_pylist() == expected


def test_canada_ocl_preserves_open_ended_null_valid_through_and_scratch_symlink_guard(
    tmp_path: Path,
) -> None:
    """Round-2 BLOCKER 1 & NITs 1/3 regression:
    - Collapsing a closed 2020 registration (END_DATE_FIN='2020-12-31') with an active open-ended
      2024 registration (END_DATE_FIN='null') for the same client & government institution MUST
      preserve valid_through=None (not overwrite NULL with 2020-12-31!).
    - Merging an open-ended reg_inst span sharing valid_from with a 1-day dpoh_communication row
      MUST also preserve valid_through=None in rel_agg_keys!
    - Symlinked SQLite scratch DBs and oversized XLSX files are refused fail-closed.
    """
    from spicyentities.connectors._wave3b_zip import open_bounded_xlsx

    reg_zip = tmp_path / "ocl_reg_open_span.zip"
    with zipfile.ZipFile(reg_zip, "w") as zf:
        zf.writestr(
            "Registration_PrimaryExport.csv",
            "REG_ID_ENR,REG_TYPE_ENR,REG_NUM_ENR,EN_FIRM_NM_FIRME_AN,FR_FIRM_NM_FIRME,"
            "RGSTRNT_NUM_DECLARANT,RGSTRNT_LAST_NM_DCLRNT,RGSTRNT_1ST_NM_PRENOM_DCLRNT,"
            "CLIENT_ORG_CORP_PROFIL_ID_PROFIL_CLIENT_ORG_CORP,CLIENT_ORG_CORP_NUM,"
            "EN_CLIENT_ORG_CORP_NM_AN,FR_CLIENT_ORG_CORP_NM,EFFECTIVE_DATE_VIGUEUR,END_DATE_FIN\n"
            "1001,2,100-1,null,null,100,Smith,Pat,500,9001,Northern Grid Corp.,null,2020-01-01,2020-12-31\n"
            "1002,2,100-2,null,null,100,Smith,Pat,500,9001,Northern Grid Corp.,null,2024-03-01,null\n",
        )
        zf.writestr(
            "Registration_GovernmentInstExport.csv",
            "REG_ID_ENR,INSTITUTION\n"
            "1001,Natural Resources Canada (NRCan)\n"
            "1002,Natural Resources Canada (NRCan)\n",
        )

    # Case A: registrations only -> closed 2020 + active 2024 -> valid_from=2020-01-01, valid_through=None, obs=2!
    pin_reg = _pin_file(reg_zip, "canada_ocl_registrations")
    conn = CanadaLobbyingConnector()
    out_reg = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 25),
            base_tables={},
            scratch_dir=tmp_path / "scratch_a",
            input_pins={"canada_ocl_registrations": pin_reg},
        )
    )
    _validate_connector_output_duckdb(
        conn, out_reg, allowed_source_shas=frozenset({pin_reg.sha256}), allow_tier2_mint=True
    )
    rels_a = out_reg.rel_claim.to_pylist()
    assert len(rels_a) == 1
    assert rels_a[0]["valid_from"] == date(2020, 1, 1)
    assert rels_a[0]["valid_through"] is None
    assert rels_a[0]["last_observed_on"] == date(2024, 3, 1)
    assert rels_a[0]["observation_count"] == 2

    # Case B: add a 1-day dpoh_communication on the exact same valid_from (2020-01-01) -> rel_agg_keys
    # MUST STILL preserve valid_through=None with observation_count=3!
    comm_zip = tmp_path / "ocl_comm_same_date.zip"
    with zipfile.ZipFile(comm_zip, "w") as zf:
        zf.writestr(
            "Communication_PrimaryExport.csv",
            "COMLOG_ID,CLIENT_ORG_CORP_NUM,EN_CLIENT_ORG_CORP_NM_AN,FR_CLIENT_ORG_CORP_NM,"
            "COMM_DATE,POSTED_DATE_PUBLICATION\n"
            "7001,9001,Northern Grid Corp.,null,2020-01-01,2020-01-15\n",
        )
        zf.writestr(
            "Communication_DpohExport.csv",
            "COMLOG_ID,DPOH_LAST_NM_TCPD,DPOH_FIRST_NM_PRENOM_TCPD,DPOH_TITLE_TITRE_TCPD,INSTITUTION\n"
            "7001,Hincke,Joseph,Assistant Deputy Minister,Natural Resources Canada (NRCan)\n",
        )
    pin_comm = _pin_file(comm_zip, "canada_ocl_communications")
    out_both = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 25),
            base_tables={},
            scratch_dir=tmp_path / "scratch_b",
            input_pins={
                "canada_ocl_registrations": pin_reg,
                "canada_ocl_communications": pin_comm,
            },
        )
    )
    _validate_connector_output_duckdb(
        conn,
        out_both,
        allowed_source_shas=frozenset({pin_reg.sha256, pin_comm.sha256}),
        allow_tier2_mint=True,
    )
    rels_b = out_both.rel_claim.to_pylist()
    assert len(rels_b) == 1
    assert rels_b[0]["valid_from"] == date(2020, 1, 1)
    assert rels_b[0]["valid_through"] is None
    assert rels_b[0]["last_observed_on"] == date(2024, 3, 1)
    assert rels_b[0]["observation_count"] == 3

    # NIT 3: symlinked SQLite scratch DBs refused fail-closed in canada_lobbying and gsa_faca!
    sym_scratch = tmp_path / "scratch_sym"
    sym_scratch.mkdir()
    decoy = tmp_path / "decoy.sqlite"
    decoy.write_bytes(b"decoy")
    (sym_scratch / "canada_ocl_rel_stage.sqlite").symlink_to(decoy)
    with pytest.raises(ValueError, match="symlink"):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 25),
                base_tables={},
                scratch_dir=sym_scratch,
                input_pins={"canada_ocl_registrations": pin_reg},
            )
        )

    faca_csv = tmp_path / "faca_min.csv"
    faca_csv.write_text(
        "Agency Abbr,Agency Name,Committee Number,Fiscal Year,First Name,Last Name\n"
        "USDA,Department of Agriculture,1294,2025,Jane,Doe\n",
        encoding="utf-8",
    )
    (sym_scratch / "gsa_faca_rel_stage.sqlite").symlink_to(decoy)
    with pytest.raises(ValueError, match="symlink"):
        GsaFacaConnector().extract(
            ConnectorContext(
                as_of=date(2026, 12, 25),
                base_tables={},
                scratch_dir=sym_scratch,
                input_pins={"gsa_faca_min": _pin_file(faca_csv, "gsa_faca_min")},
            )
        )

    # NIT 1: open_bounded_xlsx(Path) rejects oversized XLSX file by stat().st_size before read_bytes()!
    big_xlsx = tmp_path / "too_large.xlsx"
    big_xlsx.write_bytes(b"X" * 2_048)
    with pytest.raises(ValueError, match="XLSX file byte size exceeds cap"):
        open_bounded_xlsx(big_xlsx, label="test_size_cap", max_total_bytes=1_024)


def test_canada_lobbying_decodes_utf8_cp1252_and_latin1_french_names_without_replacement_char(
    tmp_path: Path,
) -> None:
    """Bug 1 & Bug 5: French accented names in UTF-8, cp1252, and mixed rows emit zero U+FFFD,
    and future sentinel end dates never leak into last_observed_on."""
    conn = CanadaLobbyingConnector()
    reg_zip = tmp_path / "ca_french_mixed.zip"
    primary_header = (
        "REG_ID_ENR,REG_TYPE_ENR,REG_NUM_ENR,VERSION_CODE,EN_FIRM_NM_FIRME_AN,FR_FIRM_NM_FIRME,"
        "FIRM_ADDRESS_ADRESSE_FIRME,FIRM_TEL_FIRME,FIRM_FAX_FIRME,RGSTRNT_NUM_DECLARANT,"
        "RGSTRNT_LAST_NM_DCLRNT,RGSTRNT_1ST_NM_PRENOM_DCLRNT,RGSTRNT_ADDRESS_ADRESSE_DCLRNT,"
        "RGSTRNT_TEL_DCLRNT,RGSTRNT_FAX_DCLRNT,CLIENT_ORG_CORP_PROFIL_ID_PROFIL_CLIENT_ORG_CORP,"
        "CLIENT_ORG_CORP_NUM,EN_CLIENT_ORG_CORP_NM_AN,FR_CLIENT_ORG_CORP_NM,"
        "CLIENT_ORG_CORP_ADDRESS_ADRESSE_CLIENT_ORG_CORP,CLIENT_ORG_CORP_TEL,CLIENT_ORG_CORP_FAX,"
        "EFFECTIVE_DATE_VIGUEUR,END_DATE_FIN,POSTED_DATE_PUBLICATION\n"
    )
    row_cp1252 = (
        "900001,1,800001-1,V1,Bélanger & Côté Consulting,Cabinet Bélanger,123 RUE SECRET,"
        "514-555-0101,514-555-0102,800001,Généreux,François,456 SECRET,514-555-0103,514-555-0104,"
        "300001,40001,Montréal Santé Inc.,null,789 SECRET,514-555-0105,514-555-0106,"
        "2024-01-01,2099-12-31,2024-01-02\n"
    )
    row_utf8 = (
        "900002,1,800002-1,V1,Groupe Éric d’Orléans,null,123 RUE SECRET,"
        "514-555-0201,514-555-0202,800002,Côté,Éric,456 SECRET,514-555-0203,514-555-0204,"
        "300002,40002,Société Québécoise Inc.,null,789 SECRET,514-555-0205,514-555-0206,"
        "2024-03-01,null,2024-03-02\n"
    )
    # Mix a Windows-1252 row (with single-byte accents) and a UTF-8 row (with multi-byte accents + smart quote).
    primary_bytes = primary_header.encode("utf-8") + row_cp1252.encode("cp1252") + row_utf8.encode("utf-8")
    consult_header = (
        "RGSTRNT_NUM_DECLARANT,CLIENT_ORG_CORP_PROFIL_ID_PROFIL_CLIENT_ORG_CORP,LBBYST_ID_LBBYST,"
        "LBBYST_LAST_NM_LBBYST,LBBYST_1ST_NM_PRENOM_LBBYST,DPOH_IND_TCPD,POH_IND_TCP\n"
    )
    consult_row = "800001,300001,990001,Bélanger,François,N,N\n"
    with zipfile.ZipFile(reg_zip, "w") as zf:
        zf.writestr("Registration_PrimaryExport.csv", primary_bytes)
        zf.writestr("Registration_ConsultantLobbyistsExport.csv", consult_header.encode("utf-8") + consult_row.encode("latin-1"))

    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 25),
            base_tables={},
            scratch_dir=tmp_path / "scratch_fr",
            input_pins={"canada_ocl_registrations": _pin_file(reg_zip, "canada_ocl_registrations")},
        )
    )
    # Zero U+FFFD anywhere across every emitted table!
    assert not _output_contains_text(out, "\ufffd")
    names = {r["canonical_name"] for r in out.entity_obs.to_pylist()}
    assert "François Généreux" in names
    assert "François Bélanger" in names
    assert "Éric Côté" in names
    assert "Bélanger & Côté Consulting" in names
    assert "Montréal Santé Inc." in names
    assert "Groupe Éric d\u2019Orléans" in names
    assert "Société Québécoise Inc." in names
    # Future sentinel END_DATE_FIN=2099-12-31 must NOT leak into last_observed_on!
    for r in out.rel_claim.to_pylist():
        assert r["last_observed_on"] <= date(2026, 12, 25)


def test_wave3b_bare_cr_universal_newlines_and_canada_future_comm_clamping(tmp_path: Path) -> None:
    """P1-2 & P2-1: bare \\r cp1252 CSVs parse cleanly and future eff_dt/comm_dt clamp observed dates."""
    import csv
    from spicyentities.connectors._wave3b_zip import open_zip_member_bounded_text

    cr_zip = tmp_path / "bare_cr.zip"
    with zipfile.ZipFile(cr_zip, "w") as zf:
        zf.writestr("bare.csv", b"a,b\r1,Montr\xe9al\r2,Qu\xe9bec\r")
    with zipfile.ZipFile(cr_zip, "r") as zf:
        with open_zip_member_bounded_text(
            zf, "bare.csv", label="bare_cr", fallback_encodings=("cp1252", "latin-1")
        ) as txt:
            rows = list(csv.reader(txt))
    assert rows == [["a", "b"], ["1", "Montréal"], ["2", "Québec"]]

    # P2-1 + P0-R2 + P1-R2: future eff_dt/comm_dt (2099-12-31) clamp first/last_observed_on <= as_of,
    # and beneficiary after a 2099-12-31 primary row uses its own registration eff_dt (2015-01-01), NOT stale first_obs!
    reg_zip = tmp_path / "future_reg.zip"
    with zipfile.ZipFile(reg_zip, "w") as zf:
        zf.writestr(
            "Registration_PrimaryExport.csv",
            "REG_ID_ENR,REG_TYPE_ENR,REG_NUM_ENR,VERSION_CODE,EN_FIRM_NM_FIRME_AN,FR_FIRM_NM_FIRME,"
            "FIRM_ADDRESS_ADRESSE_FIRME,FIRM_TEL_FIRME,FIRM_FAX_FIRME,RGSTRNT_NUM_DECLARANT,"
            "RGSTRNT_LAST_NM_DCLRNT,RGSTRNT_1ST_NM_PRENOM_DCLRNT,RGSTRNT_ADDRESS_ADRESSE_DCLRNT,"
            "RGSTRNT_TEL_DCLRNT,RGSTRNT_FAX_DCLRNT,CLIENT_ORG_CORP_PROFIL_ID_PROFIL_CLIENT_ORG_CORP,"
            "CLIENT_ORG_CORP_NUM,EN_CLIENT_ORG_CORP_NM_AN,FR_CLIENT_ORG_CORP_NM,"
            "CLIENT_ORG_CORP_ADDRESS_ADRESSE_CLIENT_ORG_CORP,CLIENT_ORG_CORP_TEL,CLIENT_ORG_CORP_FAX,"
            "EFFECTIVE_DATE_VIGUEUR,END_DATE_FIN,POSTED_DATE_PUBLICATION\n"
            "910000,1,910000-1,V1,Hist Firm Inc.,null,null,null,null,910000,Hist,Ada,null,null,null,"
            "410000,51000,Hist Client Inc.,null,null,null,null,2015-01-01,2016-01-01,2015-01-02\n"
            "910001,1,910001-1,V1,Future Firm Inc.,null,null,null,null,910001,Test,Ada,null,null,null,"
            "410001,51001,Future Client Inc.,null,null,null,null,2099-12-31,2099-12-31,2099-12-31\n",
        )
        zf.writestr(
            "Registration_BeneficiariesExport.csv",
            "REG_ID_ENR,BNF_TYPE,EN_BNF_NM_AN,FR_BNF_NM,STREET_RUE_1,STREET_RUE_2,CITY_VILLE,POST_CODE_POSTAL,PROV_STATE_PROV_ETAT,COUNTRY_PAYS\n"
            "910000,3,Hist Parent Corp.,null,null,null,Toronto,null,ON,CAN\n",
        )
        zf.writestr(
            "Registration_GovernmentInstExport.csv",
            "REG_ID_ENR,INSTITUTION\n"
            "910001,Health Canada\n",
        )
    comm_zip = tmp_path / "future_comm.zip"
    with zipfile.ZipFile(comm_zip, "w") as zf:
        zf.writestr(
            "Communication_PrimaryExport.csv",
            "COMLOG_ID,CLIENT_ORG_CORP_NUM,EN_CLIENT_ORG_CORP_NM_AN,FR_CLIENT_ORG_CORP_NM,COMM_DATE,POSTED_DATE_PUBLICATION\n"
            "88001,51001,Future Client Inc.,null,2099-12-31,2099-12-31\n",
        )
        zf.writestr(
            "Communication_DpohExport.csv",
            "COMLOG_ID,DPOH_LAST_NM_TCPD,DPOH_FIRST_NM_PRENOM_TCPD,DPOH_TITLE_TITRE_TCPD,INSTITUTION\n"
            "88001,Smith,Jordan,ADM,Health Canada\n",
        )
    as_of = date(2026, 12, 25)
    out = CanadaLobbyingConnector().extract(
        ConnectorContext(
            as_of=as_of,
            base_tables={},
            scratch_dir=tmp_path / "scratch_fut",
            input_pins={
                "canada_ocl_registrations": _pin_file(reg_zip, "canada_ocl_registrations"),
                "canada_ocl_communications": _pin_file(comm_zip, "canada_ocl_communications"),
            },
        )
    )
    rels = out.rel_claim.to_pylist()
    assert len(rels) >= 4
    for r in rels:
        assert r["first_observed_on"] <= as_of
        assert r["last_observed_on"] <= as_of
        assert r["first_observed_on"] <= r["last_observed_on"]
    bnf_rels = [r for r in rels if "beneficiary_type=3" in (r["role_detail"] or "")]
    assert len(bnf_rels) == 1
    assert bnf_rels[0]["first_observed_on"] == date(2015, 1, 1)
    assert bnf_rels[0]["last_observed_on"] == date(2016, 1, 1)
    reg_inst_rels = [r for r in rels if "channel=registration_target_institution" in (r["role_detail"] or "")]
    assert len(reg_inst_rels) == 1
    assert reg_inst_rels[0]["first_observed_on"] == as_of
    assert reg_inst_rels[0]["last_observed_on"] == as_of
