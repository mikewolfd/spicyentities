"""Unit and planted-PII negative-control tests for Wave 3B Tier-1 Revolving Door connectors:
GSA FACA, DOL OLMS Labor Persuaders, and FERC Form 561 / Federal Reserve Directors / GAO FVRA.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import zipfile
from datetime import date
from pathlib import Path

import openpyxl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import guards, schema_contract
from spicyentities.connector_engine import _validate_connector_output_duckdb
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    validate_connector_registration,
)
from spicyentities.connectors.dol_olms_persuaders import (
    DolOlmsPersuadersConnector,
    normalize_olms_file_num,
)
from spicyentities.connectors.ferc_561_fed_boards import (
    Ferc561FedBoardsConnector,
    extract_ferc_561_directors,
    normalize_fed_rssd,
    normalize_ferc_cid,
    parse_fvra_date,
)
from spicyentities.connectors.gsa_faca import (
    GsaFacaConnector,
    normalize_faca_committee_id,
)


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


def _write_base_with_judge_and_official(base_dir: Path) -> dict[str, Path]:
    base_dir.mkdir(parents=True, exist_ok=True)
    people_path = base_dir / "people.parquet"
    orgs_path = base_dir / "organizations.parquet"
    ids_path = base_dir / "entity-identifiers.parquet"
    rels_path = base_dir / "entity-relationships.parquet"

    pq.write_table(
        pa.table(
            {
                "person_id": ["person:jud001", "person:sen001", "person:wit001"],
                "canonical_name": ["Elena Judge", "Jane Corroborated", "Alice Witness"],
                "normalized_name": ["elena judge", "jane corroborated", "alice witness"],
                "primary_role": ["judge", "executive_official", "hearing_witness"],
                "status": ["active", "active", "active"],
                "audience": ["publishable", "publishable", "publishable"],
            }
        ),
        people_path,
    )
    pq.write_table(
        pa.table(
            {
                "org_id": ["org:usda", "org:cisa", "org:ppg", "org:exelon"],
                "canonical_name": [
                    "Department of Agriculture",
                    "Cybersecurity and Infrastructure Security Agency",
                    "PPG INDUSTRIES, INC.",
                    "EXELON CORPORATION",
                ],
                "state": ["DC", "DC", "PA", "IL"],
                "status": ["active", "active", "active", "active"],
                "audience": ["publishable", "publishable", "publishable", "publishable"],
            }
        ),
        orgs_path,
    )
    pq.write_table(
        pa.table(
            {
                "entity_kind": [
                    "person",
                    "person",
                    "person",
                    "organization",
                    "organization",
                    "organization",
                    "organization",
                ],
                "person_id": ["person:jud001", "person:sen001", "person:wit001", None, None, None, None],
                "org_id": [None, None, None, "org:usda", "org:cisa", "org:ppg", "org:exelon"],
                "source_system": [
                    "fjc",
                    "bioguide",
                    "ct_witness_appearance",
                    "federal_agencies",
                    "federal_hierarchy_org",
                    "sec",
                    "ferc_cid",
                ],
                "source_identifier": [
                    "1380001",
                    "C000123",
                    "abcdef0123456789",
                    "agriculture-department",
                    "500044551",
                    "0000079879",
                    "C000191",
                ],
                "is_primary": [True] * 7,
                "audience": ["publishable"] * 7,
                "valid_from": pa.array([None] * 7, type=pa.date32()),
                "valid_through": pa.array([None] * 7, type=pa.date32()),
            }
        ),
        ids_path,
    )
    pq.write_table(
        pa.table(
            {
                "subject_kind": ["person"],
                "subject_system": ["bioguide"],
                "subject_identifier": ["C000123"],
                "relationship_type": ["appointed_to"],
                "object_kind": ["organization"],
                "object_system": ["federal_agencies"],
                "object_identifier": ["agriculture-department"],
            }
        ),
        rels_path,
    )
    return {
        "linked/people": people_path,
        "linked/organizations": orgs_path,
        "linked/entity-identifiers": ids_path,
        "linked/entity-relationships": rels_path,
    }


# ---------------------------------------------------------------------------
# 1. GSA FACA Connector Tests
# ---------------------------------------------------------------------------


def test_gsa_faca_cross_year_formats_pii_strip_and_judicial_exclusion(tmp_path: Path) -> None:
    conn = GsaFacaConnector()
    assert validate_connector_registration(conn) == []
    assert "faca_committee_id" in guards.SYSTEM_DEFINITIONS
    assert "faca_committee_member_of" in guards.RELATIONSHIP_TYPES
    assert "faca_committee_member_of" in schema_contract.load_schema_contract()["predicates"]
    assert normalize_faca_committee_id(1294.0) == "1294"
    assert normalize_faca_committee_id("0") is None

    base_tables = _write_base_with_judge_and_official(tmp_path / "base")

    # 1. FACAData2025.zip with Committee History containing planted DFO phone/fax/email PII
    faca_zip = tmp_path / "FACAData2025.zip"
    with zipfile.ZipFile(faca_zip, "w") as zf:
        zf.writestr(
            "FACAData2025/Committee History_2025.csv",
            "Committee: Committee System ID,Agency Abbr,Agency Name,Committee Name,Committee Number,Fiscal Year,"
            "Designated Federal Officer Phone,Designated Federal Officer Email,Original Establishment Date,Actual Termination Date\n"
            "COM-042706,USDA,Department of Agriculture,National Agricultural Research Board,1294,2025,"
            "(202) 555-9876,dfo.secret@usda.gov,1/15/1995,\n",
        )

    # 2. FY2019 CSV.GZ with planted Member Zip Code PII + Daniel Anderl judge namesake + corroborated official
    csv19 = tmp_path / "FACAMembersList2019.csv.gz"
    with gzip.open(csv19, "wt", encoding="utf-8") as f:
        f.write(
            "Agency Abbr,Agency Name,Committee Number,Subcommittee Name,Fiscal Year,Prefix,First Name,Middle Name,Last Name,Suffix,"
            "Chairperson,Occupation Or Affiliation,Appointment Start Date,Appointment End Date,Appointment Type,Appointment Term,"
            "Represented Group,Member Zip Code,Pay Plan,Pay Source,Member Designation\n"
            "USDA,Department of Agriculture,1294,,2019,Dr.,Jane,,Corroborated,PhD,Yes,\"University Policy Dean, secret@example.com\",2/1/2019,1/31/2021,Agency,2 Years,Academia,59717-2420,None,None,SGE\n"
            "USDA,Department of Agriculture,1294,,2019,,Elena,,Judge,,No,Law Professor,2/1/2019,1/31/2021,Agency,2 Years,Legal,90210-1111,None,None,SGE\n"
            "USDA,Department of Agriculture,1294,,2019,,Alice,,Witness,,No,Civic Researcher,2/1/2019,1/31/2021,Agency,2 Years,Civic,20001-9999,None,None,SGE\n"
        )

    # 3. FY2024 pipe-delimited CSV.GZ with unescaped '|' inside Occupation Or Affiliation!
    csv24 = tmp_path / "FACAMemberList2024.csv.gz"
    with gzip.open(csv24, "wt", encoding="utf-8") as f:
        f.write(
            "Agency Abbr|Agency Name|Committee Number|Subcommittee Name|Fiscal Year|Prefix|First Name|Middle Name|Last Name|Suffix|"
            "Chairperson|Occupation Or Affiliation|Appointment Start Date|Appointment End Date|Appointment Type|Appointment Term|"
            "Represented Group|Pay Plan|Pay Source|Member Designation|Include In Annual Report\n"
            "HHS|Department of Health and Human Services|894||2024|Dr.|Blair|Grant|Darney|PhD|No|Associate Professor | Clinical Lead|6/13/2024|6/14/2024|Agency|1 Year|Medicine|None|None|Peer Review|Yes\n"
        )

    # 4. FY2025 true XLSX (disguised with .csv extension!) carrying float Committee No=1294.0 & subcommittee-only row
    xlsx25 = tmp_path / "FACAMemberList2025.csv"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append([
        "Member id",
        "Agency Abbr",
        "Agency Name",
        "Committee No",
        "Subcommittee Name",
        "Fiscal Year",
        "Prefix",
        "First Name",
        "Middle Name",
        "Last Name",
        "Suffix",
        "Chairperson",
        "Occupation Or Affiliation",
        "Appointment Start Date",
        "Appointment End Date",
        "Member Zip Code",
    ])
    ws.append([
        "a0z001",
        "USDA",
        "Department of Agriculture",
        1294.0,
        None,
        2025.0,
        None,
        "Bledar",
        None,
        "Bisha",
        None,
        "No",
        "University of Wyoming (307) 555-4321",
        date(2023, 9, 29),
        date(2025, 2, 20),
        "82071-0001",
    ])
    ws.append([
        "a0z002",
        "USDA",
        "Department of Agriculture",
        None,
        "Research Subcommittee",
        2025.0,
        "Ms.",
        "Sarah",
        None,
        "Mineiro",
        None,
        "No",
        "Tanagra Enterprises",
        date(2024, 1, 10),
        date(2025, 1, 10),
        "22201-0002",
    ])
    wb.save(xlsx25)

    pins = {
        "gsa_faca_data_2025": _pin_file(faca_zip, "gsa_faca_data_2025"),
        "gsa_faca_2019": _pin_file(csv19, "gsa_faca_2019"),
        "gsa_faca_2024": _pin_file(csv24, "gsa_faca_2024"),
        "gsa_faca_2025": _pin_file(xlsx25, "gsa_faca_2025"),
    }
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 25),
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins=pins,
        )
    )
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in pins.values()),
        allow_tier2_mint=True,
    )

    # Committees 1294 (with canonical name from Committee History) and 894 minted on faca_committee_id!
    obs = {r["anchor_identifier"]: r for r in out.entity_obs.to_pylist()}
    assert set(obs) == {"1294", "894"}
    assert obs["1294"]["canonical_name"] == "National Agricultural Research Board"
    assert obs["1294"]["parent_anchor_system"] == "federal_agencies"
    assert obs["1294"]["parent_anchor_identifier"] == "agriculture-department"

    rels = out.rel_claim.to_pylist()
    assert len(rels) == 6
    assert all(r["relationship_type"] == "faca_committee_member_of" for r in rels)

    # Corroborated Jane Corroborated resolves to bioguide C000123; Elena Judge NEVER links to fjc!
    assert any(r["subject_system"] == "bioguide" and r["subject_identifier"] == "C000123" for r in rels)
    assert not any(r["subject_system"] == "fjc" for r in rels)

    # Witness ER candidate hint emitted for Alice Witness (non-judicial), ZERO hint for Elena Judge!
    # BLOCKER 1: dedicated person_mention handle with right_source_system=None (never poisons base open_held_keys!).
    jq = out.judgement_or_queue.to_pylist()
    assert len(jq) == 1
    assert jq[0]["left_source_system"] == "person_mention"
    assert jq[0]["right_source_system"] is None
    assert jq[0]["right_source_identifier"] is None
    assert "ct_witness_appearance:abcdef0123456789" in (jq[0]["rationale_or_detail"] or "")

    # Zero residential/contact PII leaks across all 5 tables!
    for forbidden in (
        "59717-2420",
        "90210-1111",
        "20001-9999",
        "82071-0001",
        "22201-0002",
        "dfo.secret@usda.gov",
        "secret@example.com",
        "555-9876",
        "555-4321",
    ):
        assert not _output_contains_text(out, forbidden), f"FACA PII leaked: {forbidden!r}"

    # Symlink refusal
    sym = tmp_path / "sym_faca.csv.gz"
    sym.symlink_to(csv19)
    with pytest.raises(ValueError, match="symlink"):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 25),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={"gsa_faca_sym": _pin_file(sym, "gsa_faca_sym")},
            )
        )


# ---------------------------------------------------------------------------
# 2. DOL OLMS Persuaders Tests
# ---------------------------------------------------------------------------


def test_dol_olms_lm20_lm21_lm10_series_prefix_and_pii_strip(tmp_path: Path) -> None:
    conn = DolOlmsPersuadersConnector()
    assert validate_connector_registration(conn) == []
    assert "olms_file_num" in guards.NON_MERGE_KEY_SYSTEMS
    assert "union_persuader_for" in guards.RELATIONSHIP_TYPES
    assert "union_persuader_for" in schema_contract.load_schema_contract()["predicates"]

    # Cross-series collision guard: same bare integer 42 becomes disjoint C-00042 vs E-00042,
    # and cross-series prefix mismatches are rejected fail-closed!
    assert normalize_olms_file_num(42, prefix="C") == "C-00042"
    assert normalize_olms_file_num(42, prefix="E") == "E-00042"
    assert normalize_olms_file_num("C-00042", prefix="E") is None
    assert normalize_olms_file_num("E-00042", prefix="C") is None
    assert normalize_olms_file_num(0, prefix="C") is None
    assert normalize_olms_file_num("E-00000", prefix="E") is None

    base_tables = _write_base_with_judge_and_official(tmp_path / "base")

    lm20_path = tmp_path / "olms_lm2021_all_engagement_details.jsonl.gz"
    with gzip.open(lm20_path, "wt", encoding="utf-8") as f:
        f.write(
            json.dumps(
                {
                    "formFiled": "LM-20",
                    "rptId": 514492,
                    "srNum": 214,
                    "yrCovered": 2023,
                    "beginDate": 1672549200000,
                    "endDate": 1703998800000,
                    "empLabOrg": "THE BENNETT LAW FIRM, P.A.",
                    "subLabOrg": "DEAD RIVER COMPANY",
                    "city": "PORTLAND",
                    "state": "ME",
                    "address1": "75 SECRET STREET SUITE 201",
                    "address2": "APT 404 PRIVATE",
                    "zip": "041015031",
                }
            )
            + "\n"
        )
        # Self-loop row (should be suppressed)
        f.write(
            json.dumps(
                {
                    "formFiled": "LM-21",
                    "rptId": 999999,
                    "srNum": 214,
                    "yrCovered": 2023,
                    "empLabOrg": "THE BENNETT LAW FIRM, P.A.",
                    "subLabOrg": "THE BENNETT LAW FIRM, P.A.",
                    "state": "ME",
                }
            )
            + "\n"
        )

    addl_path = tmp_path / "olms_lm2021_additional_employers.jsonl.gz"
    with gzip.open(addl_path, "wt", encoding="utf-8") as f:
        f.write(
            json.dumps(
                {
                    "_rptId": 514492,
                    "additionalEmployerList": [
                        {"empLabOrg": "AUGUSTANA HEALTH CARE", "city": "COCOA", "state": "FL"},
                        {"empLabOrg": "Not Available", "city": "", "state": ""},
                    ],
                }
            )
            + "\n"
        )

    lm10_path = tmp_path / "olms_lm10_efiled_employer_details.jsonl"
    lm10_path.write_text(
        json.dumps(
            {
                "formFiled": "LM-10",
                "rptId": 886182,
                "srNum": 1817,
                "yrCovered": 2023,
                "beginDate": 1672549200000,
                "endDate": 1703998800000,
                "empLabOrg": "PPG INDUSTRIES, INC.",
                "subLabOrg1": "LRI CONSULTING SERVICES, INC.",
                "subLabOrg2": "LRI CONSULTING SERVICES, INC. + 3 RECORDS",
                "state": "PA",
                "address1": "ONE PPG SECRET ADDRESS",
                "zip": "15272",
            }
        )
        + "\n",
        encoding="utf-8",
    )

    pins = {
        "olms_lm2021_engagements": _pin_file(lm20_path, "olms_lm2021_engagements"),
        "olms_lm2021_additional_employers": _pin_file(addl_path, "olms_lm2021_additional_employers"),
        "olms_lm10_details": _pin_file(lm10_path, "olms_lm10_details"),
    }
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 25),
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins=pins,
        )
    )
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in pins.values()),
        allow_tier2_mint=True,
    )

    assert out.entity_obs.num_rows == 0  # olms_file_num is NON_MERGE_KEY_SYSTEMS!
    rels = out.rel_claim.to_pylist()
    # 2 LM-20 edges (C-00214 -> DEAD RIVER + C-00214 -> AUGUSTANA) + 1 LM-10 edge (LRI -> sec:0000079879 PPG)!
    assert len(rels) == 3
    assert all(r["relationship_type"] == "union_persuader_for" for r in rels)
    assert any(
        r["subject_system"] == "olms_file_num" and r["subject_identifier"] == "C-00214"
        for r in rels
    )
    assert any(
        r["object_system"] == "sec"
        and r["object_identifier"] == "0000079879"
        and r["subject_mention_text"] == "LRI CONSULTING SERVICES, INC."
        for r in rels
    )

    # Corroborated PPG INDUSTRIES gets E-01817 attached strictly as is_primary=False!
    assert out.id_claim.num_rows == 1
    idc = out.id_claim.to_pylist()[0]
    assert idc["anchor_system"] == "sec"
    assert idc["source_system"] == "olms_file_num"
    assert idc["source_identifier"] == "E-01817"
    assert idc["is_primary"] is False

    # Zero street/zip PII leaks!
    for forbidden in ("75 SECRET STREET SUITE 201", "APT 404 PRIVATE", "ONE PPG SECRET ADDRESS", "041015031"):
        assert not _output_contains_text(out, forbidden), f"OLMS PII leaked: {forbidden!r}"


# ---------------------------------------------------------------------------
# 3. FERC Form 561, Federal Reserve Directors & GAO FVRA Tests
# ---------------------------------------------------------------------------


def test_ferc561_fed_boards_and_gao_fvra_full_contract(tmp_path: Path) -> None:
    conn = Ferc561FedBoardsConnector()
    assert validate_connector_registration(conn) == []
    contract_preds = schema_contract.load_schema_contract()["predicates"]
    for pred in ("utility_interlock_director_of", "fed_reserve_director_of", "appointed_to"):
        assert pred in guards.RELATIONSHIP_TYPES
        assert pred in contract_preds

    assert normalize_ferc_cid("C000191") == "C000191"
    assert normalize_ferc_cid("C000000") is None
    assert normalize_fed_rssd("1039502") == "1039502"
    assert normalize_fed_rssd("0") is None
    assert parse_fvra_date("01/03/09") == date(2009, 1, 3)
    assert parse_fvra_date("11/20/1998 0:00") == date(1998, 11, 20)
    assert extract_ferc_561_directors(
        "Interlocking Positions for Tim Gray and Mark Mesler, et al.", ""
    ) == ["Tim Gray", "Mark Mesler"]

    base_tables = _write_base_with_judge_and_official(tmp_path / "base")

    # 1. FERC Form 561 CSV.GZ (Form 566 dropped, acesssionNumber typo, multi-director, structured ferc_cid)
    ferc_csv = tmp_path / "ferc_form_561_2020_2026_parsed.csv.gz"
    with gzip.open(ferc_csv, "wt", encoding="utf-8") as f:
        f.write(
            "acesssionNumber,dockets,filed_date,director_name_parsed,calendar_year_parsed,description,ferc_cid\n"
            "20200113-5191,,01/13/2020,Kentucky Utilities Company,,\"Form 566 - Report of Utility's 20 Largest Purchasers\",C000000\n"
            "20200123-5125,ID-7723,01/23/2020,Interlocking Positions for Tim Gray and Mark Mesler,2019,"
            "\"EXELON CORPORATION submits Form 561 Annual Report of Interlocking Positions for Tim Gray and Mark Mesler for calendar year 2019 under ID-7723.\",C000191\n"
        )

    # 2. Fed Reserve panel CSV (clean 2019 row + corrupted shifted 2026_current row dropped fail-closed!)
    fed_csv = tmp_path / "fed_regional_and_branch_directors_2019_2026_panel.csv"
    fed_csv.write_text(
        "report_year,district,board_name,director_class,director_name,title_and_affiliation,term_expires,source_url\n"
        "2019,District 1–Boston,District 1–Boston,Class A,Bruce Van Saun,\", 2019 | Chairman and CEO, Citizens Financial Group\",,https://federalreserve.gov\n"
        "2026_current,District 01 - Federal Reserve Bank of Boston,Federal Reserve Bank of Boston,Class A,"
        "\"President and Chief Executive Officer | Ledyard Financial Group, Inc. | Hanover, New Hampshire\",2026,,https://federalreserve.gov\n",
        encoding="utf-8",
    )

    # 3. Fed Advisory Council CSV
    fac_csv = tmp_path / "fed_advisory_council_bank_ceos_2019_2024.csv"
    fac_csv.write_text(
        "report_year,council,district,member_name,title_and_bank,source_url\n"
        "2019,Federal Advisory Council,District 1,John R. Ciulla,\"President and CEO, Webster Bank\",https://federalreserve.gov\n",
        encoding="utf-8",
    )

    # 4. GAO FVRA ZIP (Clinton typo 'Vacancy Indentification Number' + CISA ss-dr3d isolation + Confirmed Nominee + Judge namesake!)
    fvra_zip = tmp_path / "Clinton_Administration_Vacancies.zip"
    with zipfile.ZipFile(fvra_zip, "w") as zf:
        zf.writestr(
            "Clinton Vacancy.csv",
            "Administration,Vacancy Identification Number,Date Reported to GAO,Agency,Sub-Agency,Position Title,Date Vacancy Began\n"
            "Clinton,10001,3/19/1999 0:00,Department of Homeland Security,Cybersecurity and Infrastructure Security Agency,Acting Director,11/20/1998 0:00\n"
            "Clinton,10002,3/19/1999 0:00,Department of Agriculture,,Assistant Secretary,1/15/1999 0:00\n",
        )
        zf.writestr(
            "Clinton Acting.csv",
            "Vacancy Indentification Number,Name,Start Date,End Date\n"
            "10001,Cheryl Tate-Macias,11/20/1998 0:00,8/31/1999 0:00\n"
            "10002,Elena Judge,1/15/1999 0:00,6/30/1999 0:00\n"
            "10002,Alice Witness,2/01/1999 0:00,5/30/1999 0:00\n",
        )
        zf.writestr(
            "Clinton Nominee.csv",
            "Vacancy Identification Number,Nominee Name,Nomination Date,Nomination Status\n"
            "10002,Jane Corroborated (recess appt 8/03/99),7/19/1999 0:00,Confirmed\n"
            "10002,Rejected Nominee,2/01/1999 0:00,RWR (Rejected Withdrawn Returned)\n",
        )

    pins = {
        "ferc_561": _pin_file(ferc_csv, "ferc_561"),
        "fed_reserve_directors": _pin_file(fed_csv, "fed_reserve_directors"),
        "fed_advisory_council": _pin_file(fac_csv, "fed_advisory_council"),
        "gao_fvra_clinton": _pin_file(fvra_zip, "gao_fvra_clinton"),
    }
    out = conn.extract(
        ConnectorContext(
            as_of=date(2026, 12, 25),
            base_tables=base_tables,
            scratch_dir=tmp_path / "scratch",
            input_pins=pins,
        )
    )
    _validate_connector_output_duckdb(
        conn,
        out,
        allowed_source_shas=frozenset(p.sha256 for p in pins.values()),
        allow_tier2_mint=True,
    )

    rels = out.rel_claim.to_pylist()
    # 2 FERC 561 (Tim Gray, Mark Mesler -> ferc_cid C000191; Form 566 dropped!)
    ferc_rels = [r for r in rels if r["relationship_type"] == "utility_interlock_director_of"]
    assert len(ferc_rels) == 2
    assert {r["subject_mention_text"] for r in ferc_rels} == {"Tim Gray", "Mark Mesler"}
    assert all(r["object_system"] == "ferc_cid" and r["object_identifier"] == "C000191" for r in ferc_rels)
    assert not _output_contains_text(out, "Kentucky Utilities")

    # 2 Fed Reserve (Bruce Van Saun + John R. Ciulla; shifted 2026_current Ledyard row dropped!)
    fed_rels = [r for r in rels if r["relationship_type"] == "fed_reserve_director_of"]
    assert len(fed_rels) == 2
    assert {r["subject_mention_text"] for r in fed_rels} == {"Bruce Van Saun", "John R. Ciulla"}
    assert not _output_contains_text(out, "Ledyard Financial")

    # 4 GAO FVRA appointed_to (Cheryl -> CISA FH 500044551 NEVER DHS!, Elena Judge minted separate NEVER fjc,
    # Alice Witness minted separate with person_mention ER hint, Jane Corroborated -> bioguide C000123; Rejected Nominee dropped!)
    fvra_rels = [r for r in rels if r["relationship_type"] == "appointed_to"]
    assert len(fvra_rels) == 4
    assert any(
        r["object_system"] == "federal_hierarchy_org" and r["object_identifier"] == "500044551"
        for r in fvra_rels
    )
    assert any(
        r["subject_system"] == "bioguide"
        and r["subject_identifier"] == "C000123"
        and r["asserted_by"] == "congress:nominations"
        for r in fvra_rels
    )
    assert not any(r["subject_system"] == "fjc" for r in fvra_rels)
    assert not _output_contains_text(out, "Rejected Nominee")

    # BLOCKER 1: GAO FVRA review_queue hint for Alice Witness MUST use left=person_mention & right=None
    # so newly minted opm_plum_appointee is NEVER self-quarantined and base people are NEVER poisoned!
    jq_rows = out.judgement_or_queue.to_pylist()
    assert len(jq_rows) == 1
    assert jq_rows[0]["left_source_system"] == "person_mention"
    assert jq_rows[0]["right_source_system"] is None
    assert jq_rows[0]["right_source_identifier"] is None
    assert "newly_minted=opm_plum_appointee:" in (jq_rows[0]["rationale_or_detail"] or "")
    assert "candidate_base_anchor=ct_witness_appearance:abcdef0123456789" in (
        jq_rows[0]["rationale_or_detail"] or ""
    )

    # Remote URI refusal
    with pytest.raises(ValueError, match="remote URI"):
        conn.extract(
            ConnectorContext(
                as_of=date(2026, 12, 25),
                base_tables={},
                scratch_dir=tmp_path / "scratch",
                input_pins={
                    "ferc_561": ConnectorInputPin(
                        system="ferc_561",
                        provenance="retained",
                        path=Path("https://elibrary.ferc.gov/form561.csv"),
                        sha256="b" * 64,
                        observed_at="2026-12-25T00:00:00Z",
                        scope="test",
                    )
                },
            )
        )


# ---------------------------------------------------------------------------
# 4. Round-2 Regressions: FACA Subcommittee/agency_abbr/SHA, OLMS LM-10/subLabOrg2, Year/ZIP Guards
# ---------------------------------------------------------------------------


def test_gsa_faca_subcommittee_history_agency_abbr_and_later_fy_sha(tmp_path: Path) -> None:
    # FY2024 ZIP defines parent committee 1294 (COM-042706) using underscore header `agency_abbr`.
    z24 = tmp_path / "FACAData2024.zip"
    with zipfile.ZipFile(z24, "w") as zf:
        zf.writestr(
            "FACAData2024/Committee History_2024.csv",
            "Committee: Committee System ID,agency_abbr,agency_name,Committee Name,Committee Number,Fiscal Year\n"
            "COM-042706,USDA,Department of Agriculture,Old Committee Name 2024,1294,2024\n",
        )
        zf.writestr(
            "FACAData2024/Sub-Committee History-2024.csv",
            "Committee: Committee System ID,Parent Committee,Fiscal Year,Subcommittee Name\n"
            "COM-099001,COM-042706,2024,Climate Science Subcommittee\n",
        )

    # FY2025 ZIP overwrites committee 1294 name AND has a Sub-Committee Member Report referencing ONLY COM-099001!
    z25 = tmp_path / "FACAData2025.zip"
    with zipfile.ZipFile(z25, "w") as zf:
        zf.writestr(
            "FACAData2025/Committee History_2025.csv",
            "Committee: Committee System ID,agency_abbr,agency_name,Committee Name,Committee Number,Fiscal Year\n"
            "COM-042706,USDA,Department of Agriculture,Updated Committee Name 2025,1294,2025\n",
        )
        zf.writestr(
            "FACAData2025/Sub-Committee Member Report-2025.csv",
            "Committee Details: Committee Detail No,Committee: Committee System ID,Fiscal Year,First Name,Middle Name,Last Name,Chairperson,Occupation Or Affiliation\n"
            "CD-9901,COM-099001,2025,George,,Lin,No,Caterpillar Engineering\n",
        )

    pin24 = _pin_file(z24, "gsa_faca_data_2024")
    pin25 = _pin_file(z25, "gsa_faca_data_2025")
    out = GsaFacaConnector().extract(
        ConnectorContext(
            as_of=date(2026, 12, 25),
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            input_pins={"gsa_faca_data_2024": pin24, "gsa_faca_data_2025": pin25},
        )
    )
    obs = {r["anchor_identifier"]: r for r in out.entity_obs.to_pylist()}
    assert obs["1294"]["canonical_name"] == "Updated Committee Name 2025"
    # NIT 5: committee_pin_sha MUST reflect FY2025 pin SHA when FY2025 overwrote FY2024!
    assert obs["1294"]["source_sha256"] == pin25.sha256

    rels = out.rel_claim.to_pylist()
    assert len(rels) == 1
    assert rels[0]["object_system"] == "faca_committee_id"
    assert rels[0]["object_identifier"] == "1294"
    assert "subcommittee=Climate Science Subcommittee" in (rels[0]["role_detail"] or "")

    # WARNING 1: backslash traversal in FACAData ZIP refused!
    bad_zip = tmp_path / "FACAData_bad.zip"
    with zipfile.ZipFile(bad_zip, "w") as zf:
        zf.writestr("FACAData\\..\\evil.csv", "a,b\n1,2\n")
    with pytest.raises(ValueError, match="backslash"):
        GsaFacaConnector().extract(
            ConnectorContext(
                as_of=date(2026, 12, 25),
                base_tables={},
                scratch_dir=tmp_path / "scratch_bad",
                input_pins={"gsa_faca_bad": _pin_file(bad_zip, "gsa_faca_bad")},
            )
        )


def test_dol_olms_lm10_filename_routing_formfiled_guard_and_sublaborg2_fallback(
    tmp_path: Path,
) -> None:
    # WARNING 4: generic pin key ("olms_records") with "lm10" in filename, AND subLabOrg1="Not Available"
    # falling back to subLabOrg2 cleanly!
    lm10_file = tmp_path / "custom_lm10_export.jsonl"
    lm10_file.write_text(
        json.dumps(
            {
                "formFiled": "LM-10",
                "rptId": 777001,
                "srNum": 321,
                "yrCovered": 2024,
                "empLabOrg": "ACME MANUFACTURING CORP",
                "subLabOrg1": "Not Available",
                "subLabOrg2": "FALLBACK PERSUADER GROUP LLC + 2 RECORDS",
                "state": "OH",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    pin = _pin_file(lm10_file, "olms_records")
    out = DolOlmsPersuadersConnector().extract(
        ConnectorContext(
            as_of=date(2026, 12, 25),
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            input_pins={"olms_records": pin},
        )
    )
    rels = out.rel_claim.to_pylist()
    assert len(rels) == 1
    assert rels[0]["subject_mention_text"] == "FALLBACK PERSUADER GROUP LLC"
    assert rels[0]["object_system"] == "olms_file_num"
    assert rels[0]["object_identifier"] == "E-00321"

    # Fail-closed rejection on unknown formFiled value!
    bad_form = tmp_path / "olms_lm20_bad.jsonl"
    bad_form.write_text(
        json.dumps({"formFiled": "LM-99", "rptId": 1, "srNum": 1, "empLabOrg": "A", "subLabOrg": "B"}) + "\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="unknown OLMS formFiled"):
        DolOlmsPersuadersConnector().extract(
            ConnectorContext(
                as_of=date(2026, 12, 25),
                base_tables={},
                scratch_dir=tmp_path / "scratch_bad",
                input_pins={"olms_lm20_bad": _pin_file(bad_form, "olms_lm20_bad")},
            )
        )


def test_ferc_fed_4digit_year_guard_and_fvra_zip_backslash_refusal(tmp_path: Path) -> None:
    as_of = date(2026, 12, 25)
    ferc_csv = tmp_path / "ferc_bad_yr.csv"
    ferc_csv.write_text(
        "accession_number,dockets,filed_date,director_name_parsed,calendar_year_parsed,description,ferc_cid\n"
        "20240101-0001,ID-8888,,Interlocking Positions for Jane Doe,202299,\"Form 561 filing\",C000191\n",
        encoding="utf-8",
    )
    fed_csv = tmp_path / "fed_bad_yr.csv"
    fed_csv.write_text(
        "report_year,district,board_name,director_class,director_name,title_and_affiliation\n"
        "999,District 1-Boston,District 1-Boston,Class A,Sam Banker,CEO Bank\n",
        encoding="utf-8",
    )
    out = Ferc561FedBoardsConnector().extract(
        ConnectorContext(
            as_of=as_of,
            base_tables={},
            scratch_dir=tmp_path / "scratch",
            input_pins={
                "ferc_561": _pin_file(ferc_csv, "ferc_561"),
                "fed_reserve_directors": _pin_file(fed_csv, "fed_reserve_directors"),
            },
        )
    )
    assert out.rel_claim.num_rows == 2
    assert all(r["valid_from"] == as_of for r in out.rel_claim.to_pylist())

    # Backslash traversal in GAO FVRA ZIP refused fail-closed!
    bad_fvra = tmp_path / "Bad_Vacancies.zip"
    with zipfile.ZipFile(bad_fvra, "w") as zf:
        zf.writestr("fvra\\..\\evil.csv", "Control Number,Name\n1,Jane Doe\n")
    with pytest.raises(ValueError, match="backslash"):
        Ferc561FedBoardsConnector().extract(
            ConnectorContext(
                as_of=as_of,
                base_tables={},
                scratch_dir=tmp_path / "scratch_bad",
                input_pins={"gao_fvra_bad": _pin_file(bad_fvra, "gao_fvra_bad")},
            )
        )
