"""Unit, planted-PII negative-control, and cross-connector schema-contract tests for
Canada OCL/CAL Federal Lobbying and all 7 Wave 3B connectors.
"""

from __future__ import annotations

import hashlib
import zipfile
from datetime import date
from pathlib import Path

import pytest

from spicyentities import guards, schema_contract
from spicyentities.connector_engine import _validate_connector_output_duckdb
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
    strip_canada_beneficiary_row,
    strip_canada_primary_row,
)
from spicyentities.connectors.dol_olms_persuaders import DolOlmsPersuadersConnector
from spicyentities.connectors.faa_aircraft import FaaAircraftConnector
from spicyentities.connectors.fcc_broadcast_323 import FccBroadcast323Connector
from spicyentities.connectors.ferc_561_fed_boards import Ferc561FedBoardsConnector
from spicyentities.connectors.gsa_faca import GsaFacaConnector
from spicyentities.connectors.nrc_reactors import NrcReactorsConnector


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
            "503582,4,DOUG HOLTBY,null,7230 PLANTED ARBUTUS HOME RD,APT 7 SECRET,WEST VANCOUVER,V7W 2L5,BC,CAN\n",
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
            "100535,Hincke,Joseph,Assistant Deputy Minister,Energy Policy,null,Natural Resources Canada (NRCan)\n",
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
    assert any(r["canonical_name"] == "SYNENCO ENERGY INC" for r in obs)

    # Bilingual aliases (Groupe Devon & Energie Schneider Inc.) captured in label_claim!
    lbls = {r["label"] for r in out.label_claim.to_pylist()}
    assert {"Groupe Devon", "Energie Schneider Inc."} == lbls

    # Relationships: state_lobbies_for (2: firm->client + firm->corp beneficiary), state_lobbyist_at (3), state_lobbied_bill (2: reg target + DPOH comm log) = 7!
    rels = out.rel_claim.to_pylist()
    assert len(rels) == 7
    assert any("former_dpoh:Senior Policy Advisor / Natural Resources Canada" in (r["role_detail"] or "") for r in rels)
    assert any("channel=dpoh_communication" in (r["role_detail"] or "") and "Joseph Hincke" in (r["role_detail"] or "") for r in rels)

    # Planted-PII negative control: ZERO leaks of ALL 7 primary tel/fax/address columns OR non-corporate beneficiary street/postal!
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
    ):
        assert not _output_contains_text(out, forbidden), f"Canada OCL PII leaked: {forbidden!r}"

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
