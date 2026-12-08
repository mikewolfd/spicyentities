"""Unit and live pinned-bundle verification tests for CourtListener + SCDB judicial acquisition (ss-szz0)."""

from __future__ import annotations

import json
import os
import urllib.request
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from refspec.spicyentities import CourtListenerPersonIdKey, ScdbJusticeIdKey

from spicyentities.acquisitions import courtlistener_scdb as mod
from spicyentities.acquisitions.manifest import USER_AGENT, sha256_bytes, sha256_file
from spicyentities.bundles import BundleFile, Pins
from spicyentities.guards import METHOD_VERSION_PATTERN, PERSON_PRIMARY_ROLES
from spicyentities.landing_people import (
    ENTITY_NAMES_SCHEMA,
    IDENTIFIERS_SCHEMA,
    LABELS_SCHEMA,
    PEOPLE_SCHEMA,
    materialize_people_bulk,
)
from spicyentities.paths import REPO_ROOT


def _write_parquet(path: Path, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
    cols = {f.name: pa.array([r.get(f.name) for r in rows], type=f.type) for f in schema}
    pq.write_table(pa.table(cols, schema=schema), path, compression="zstd")


def _build_synthetic_raw_dir(raw_dir: Path) -> None:
    """Create a rich synthetic 7-table raw fixture exercising every bridge, filter, trap, and guard."""
    raw_dir.mkdir(parents=True, exist_ok=True)

    # 1. fjc_judges.parquet
    fjc_judges_schema = pa.schema([
        ("nid", pa.string()),
        ("jid_raw", pa.string()),
        ("first_name", pa.string()),
        ("middle_name_raw", pa.string()),
        ("last_name", pa.string()),
        ("suffix_raw", pa.string()),
        ("birth_year_raw", pa.string()),
        ("death_year_raw", pa.string()),
    ])
    _write_parquet(
        raw_dir / "fjc_judges.parquet",
        [
            # Charles Evans Hughes (SCOTUS dual tenure: 63 + 75)
            {
                "nid": "1382496",
                "jid_raw": "1113",
                "first_name": "Charles",
                "middle_name_raw": "Evans",
                "last_name": "Hughes",
                "suffix_raw": "",
                "birth_year_raw": "1862",
                "death_year_raw": "1948",
            },
            # John Jay (SCOTUS 1:1)
            {
                "nid": "1382771",
                "jid_raw": "1172",
                "first_name": "John",
                "middle_name_raw": "",
                "last_name": "Jay",
                "suffix_raw": "",
                "birth_year_raw": "1745",
                "death_year_raw": "1829",
            },
            # Edward Douglass White (SCDB spells EDEWhite)
            {
                "nid": "1389696",
                "jid_raw": "2567",
                "first_name": "Edward",
                "middle_name_raw": "Douglass",
                "last_name": "White",
                "suffix_raw": "",
                "birth_year_raw": "1845",
                "death_year_raw": "1921",
            },
            # Modern elevated judges in FJC (no fjc_id on their CL non-A3 records)
            {
                "nid": "12281596",
                "jid_raw": "",
                "first_name": "Nina",
                "middle_name_raw": "Nin-Yuen",
                "last_name": "Wang",
                "suffix_raw": "",
                "birth_year_raw": "1972",
                "death_year_raw": "",
            },
            {
                "nid": "11662361",
                "jid_raw": "",
                "first_name": "Jacqueline",
                "middle_name_raw": "Scott",
                "last_name": "Corley",
                "suffix_raw": "",
                "birth_year_raw": "1966",
                "death_year_raw": "",
            },
            {
                "nid": "13761441",
                "jid_raw": "",
                "first_name": "S.",
                "middle_name_raw": "Kato",
                "last_name": "Crews",
                "suffix_raw": "",
                "birth_year_raw": "1975",
                "death_year_raw": "",
            },
            {
                "nid": "8905371",
                "jid_raw": "",
                "first_name": "Iain",
                "middle_name_raw": "David",
                "last_name": "Johnston",
                "suffix_raw": "",
                "birth_year_raw": "1965",
                "death_year_raw": "",
            },
            # 18th/19th-century historical judges (namesakes of modern non-A3 judges; MUST NOT suppress!)
            {
                "nid": "1386186",
                "jid_raw": "1857",
                "first_name": "James",
                "middle_name_raw": "Hawkins",
                "last_name": "Peck",
                "suffix_raw": "",
                "birth_year_raw": "1790",
                "death_year_raw": "1836",
            },
            {
                "nid": "1378116",
                "jid_raw": "234",
                "first_name": "John",
                "middle_name_raw": "",
                "last_name": "Boyle",
                "suffix_raw": "",
                "birth_year_raw": "1774",
                "death_year_raw": "1834",
            },
            # Post-2016 judge matched via fallback nid (jid_raw empty)
            {
                "nid": "1399001",
                "jid_raw": "",
                "first_name": "Elena",
                "middle_name_raw": "R.",
                "last_name": "Vance",
                "suffix_raw": "",
                "birth_year_raw": "1978",
                "death_year_raw": "",
            },
            # Territorial Supreme Court decoy (must NOT match Supreme Court of the United States)
            {
                "nid": "1399999",
                "jid_raw": "9999",
                "first_name": "John",
                "middle_name_raw": "",
                "last_name": "Jay",
                "suffix_raw": "",
                "birth_year_raw": "1745",
                "death_year_raw": "1829",
            },
        ],
        fjc_judges_schema,
    )

    # 2. fjc_courts.parquet
    fjc_courts_schema = pa.schema([
        ("court_label_id", pa.string()),
        ("court_name_raw", pa.string()),
    ])
    _write_parquet(
        raw_dir / "fjc_courts.parquet",
        [
            {"court_label_id": "cl-scotus", "court_name_raw": "Supreme Court of the United States"},
            {"court_label_id": "cl-decoy", "court_name_raw": "Territorial Supreme Court of Example"},
            {"court_label_id": "cl-dc", "court_name_raw": "U.S. District Court for the District of Colorado"},
        ],
        fjc_courts_schema,
    )

    # 3. fjc_appointments.parquet
    fjc_appts_schema = pa.schema([
        ("nid", pa.string()),
        ("service_ordinal", pa.int32()),
        ("court_label_id", pa.string()),
        ("appointment_title_raw", pa.string()),
        ("recess_appointment_date", pa.date32()),
        ("commission_date", pa.date32()),
    ])
    _write_parquet(
        raw_dir / "fjc_appointments.parquet",
        [
            {
                "nid": "1382496",
                "service_ordinal": 1,
                "court_label_id": "cl-scotus",
                "appointment_title_raw": "Associate Justice",
                "recess_appointment_date": None,
                "commission_date": date(1910, 5, 2),
            },
            {
                "nid": "1382496",
                "service_ordinal": 2,
                "court_label_id": "cl-scotus",
                "appointment_title_raw": "Chief Justice",
                "recess_appointment_date": None,
                "commission_date": date(1930, 2, 13),
            },
            {
                "nid": "1382771",
                "service_ordinal": 1,
                "court_label_id": "cl-scotus",
                "appointment_title_raw": "Chief Justice",
                "recess_appointment_date": None,
                "commission_date": date(1789, 9, 26),
            },
            {
                "nid": "1389696",
                "service_ordinal": 1,
                "court_label_id": "cl-scotus",
                "appointment_title_raw": "Associate Justice",
                "recess_appointment_date": None,
                "commission_date": date(1894, 2, 19),
            },
            {
                "nid": "1399999",
                "service_ordinal": 1,
                "court_label_id": "cl-decoy",
                "appointment_title_raw": "Chief Justice",
                "recess_appointment_date": None,
                "commission_date": date(1789, 9, 26),
            },
            {
                "nid": "12281596",
                "service_ordinal": 1,
                "court_label_id": "cl-dc",
                "appointment_title_raw": "Judge",
                "recess_appointment_date": None,
                "commission_date": date(2022, 7, 22),
            },
            {
                "nid": "11662361",
                "service_ordinal": 1,
                "court_label_id": "cl-dc",
                "appointment_title_raw": "Judge",
                "recess_appointment_date": None,
                "commission_date": date(2022, 3, 21),
            },
            {
                "nid": "13761441",
                "service_ordinal": 1,
                "court_label_id": "cl-dc",
                "appointment_title_raw": "Judge",
                "recess_appointment_date": None,
                "commission_date": date(2024, 1, 12),
            },
            {
                "nid": "8905371",
                "service_ordinal": 1,
                "court_label_id": "cl-dc",
                "appointment_title_raw": "Judge",
                "recess_appointment_date": None,
                "commission_date": date(2020, 9, 23),
            },
        ],
        fjc_appts_schema,
    )

    # 4. court_people.parquet (deliberately includes Daniel Anderl canary fields to verify they are NEVER emitted)
    cp_schema = pa.schema([
        ("person_id", pa.string()),
        ("fjc_id", pa.string()),
        ("name_first", pa.string()),
        ("name_middle", pa.string()),
        ("name_last", pa.string()),
        ("name_suffix", pa.string()),
        ("date_dob", pa.string()),
        ("is_alias_of_id", pa.string()),
        ("dump_date", pa.string()),
        ("dob_city", pa.string()),
        ("religion", pa.string()),
        ("ftm_total_received", pa.float64()),
    ])
    _write_parquet(
        raw_dir / "court_people.parquet",
        [
            # FJC bridged via jid_raw
            {
                "person_id": "1548",
                "fjc_id": "1113",
                "name_first": "Charles",
                "name_middle": "Evans",
                "name_last": "Hughes",
                "name_suffix": "",
                "date_dob": "1862-04-11",
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": "SENSITIVE_CITY",
                "religion": "SENSITIVE_RELIGION",
                "ftm_total_received": 9999.0,
            },
            {
                "person_id": "1626",
                "fjc_id": "1172",
                "name_first": "John",
                "name_middle": "",
                "name_last": "Jay",
                "name_suffix": "",
                "date_dob": "1745-12-12",
                "is_alias_of_id": "",
                "dump_date": "2026-09-30",
                "dob_city": "SENSITIVE",
                "religion": "SENSITIVE",
                "ftm_total_received": 0.0,
            },
            # FJC bridged via fallback nid
            {
                "person_id": "2000",
                "fjc_id": "1399001",
                "name_first": "Elena",
                "name_middle": "R.",
                "name_last": "Vance",
                "name_suffix": "",
                "date_dob": "1978-05-01",
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": "SENSITIVE",
                "religion": "SENSITIVE",
                "ftm_total_received": 0.0,
            },
            # Alias row (MUST BE EXCLUDED even though it has fjc_id & magistrate position)
            {
                "person_id": "99999",
                "fjc_id": "1113",
                "name_first": "Charles",
                "name_middle": "",
                "name_last": "Hughes",
                "name_suffix": "",
                "date_dob": None,
                "is_alias_of_id": "1548",
                "dump_date": "2026-09-30",
                "dob_city": "SENSITIVE",
                "religion": "SENSITIVE",
                "ftm_total_received": 0.0,
            },
            # Unmatched FJC row (Page Kelley pattern -> upstream-hold)
            {
                "person_id": "9692",
                "fjc_id": "9288",
                "name_first": "Page",
                "name_middle": "",
                "name_last": "Kelley",
                "name_suffix": "",
                "date_dob": None,
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": None,
                "religion": None,
                "ftm_total_received": None,
            },
            # Invalid CourtListener person_id -> grammar-misfit
            {
                "person_id": "0123",
                "fjc_id": "1172",
                "name_first": "Bad",
                "name_middle": "",
                "name_last": "Grammar",
                "name_suffix": "",
                "date_dob": None,
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": None,
                "religion": None,
                "ftm_total_received": None,
            },
            # Clean non-A3 Magistrate with numeric suffix '3' -> 'III'
            {
                "person_id": "8528",
                "fjc_id": None,
                "name_first": "John",
                "name_middle": "H.",
                "name_last": "England",
                "name_suffix": "3",
                "date_dob": "1974-03-15",
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": "DO_NOT_LEAK",
                "religion": "DO_NOT_LEAK",
                "ftm_total_received": 12345.0,
            },
            # Clean non-A3 Bankruptcy with historical 1790 namesake (MUST NOT BE SUPPRESSED!)
            {
                "person_id": "10029",
                "fjc_id": None,
                "name_first": "James",
                "name_middle": "M",
                "name_last": "Peck",
                "name_suffix": "",
                "date_dob": None,
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": None,
                "religion": None,
                "ftm_total_received": None,
            },
            # Clean non-A3 Magistrate with historical 1774 namesake (MUST NOT BE SUPPRESSED!)
            {
                "person_id": "10066",
                "fjc_id": None,
                "name_first": "John",
                "name_middle": "Z",
                "name_last": "Boyle",
                "name_suffix": "",
                "date_dob": None,
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": None,
                "religion": None,
                "ftm_total_received": None,
            },
            # Clean non-A3 Federal Special (Tax Court) + numeric suffix '2' -> 'II'
            {
                "person_id": "9701",
                "fjc_id": None,
                "name_first": "Albert",
                "name_middle": "G.",
                "name_last": "Lauber",
                "name_suffix": "2",
                "date_dob": "1950-01-01",
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": None,
                "religion": None,
                "ftm_total_received": None,
            },
            # Clean non-A3 Military Appeals (MA)
            {
                "person_id": "15346",
                "fjc_id": None,
                "name_first": "Liam",
                "name_middle": "Patrick",
                "name_last": "Hardy",
                "name_suffix": "",
                "date_dob": None,
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": None,
                "religion": None,
                "ftm_total_received": None,
            },
            # Clean Federal ALJ (SSA) with lowercase suffix 'jr' -> 'Jr.'
            {
                "person_id": "15356",
                "fjc_id": None,
                "name_first": "Peter",
                "name_middle": "B.",
                "name_last": "Silvain",
                "name_suffix": "jr",
                "date_dob": None,
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": None,
                "religion": None,
                "ftm_total_received": None,
            },
            # State/municipal ALJ (MUST BE EXCLUDED!)
            {
                "person_id": "16100",
                "fjc_id": None,
                "name_first": "State",
                "name_middle": "",
                "name_last": "Examiner",
                "name_suffix": "",
                "date_dob": None,
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": None,
                "religion": None,
                "ftm_total_received": None,
            },
            # Un-FJC-tagged Article III district judge (MUST BE EXCLUDED!)
            {
                "person_id": "7240",
                "fjc_id": None,
                "name_first": "Stephen",
                "name_middle": "",
                "name_last": "McGlynn",
                "name_suffix": "",
                "date_dob": None,
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": None,
                "religion": None,
                "ftm_total_received": None,
            },
            # SCOTUS clerk (MUST BE EXCLUDED!)
            {
                "person_id": "5001",
                "fjc_id": None,
                "name_first": "Clarence",
                "name_middle": "",
                "name_last": "Lawclerk",
                "name_suffix": "",
                "date_dob": None,
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": None,
                "religion": None,
                "ftm_total_received": None,
            },
            # State judge / practitioner / president (MUST BE EXCLUDED!)
            {
                "person_id": "5002",
                "fjc_id": None,
                "name_first": "Pat",
                "name_middle": "",
                "name_last": "Statejudge",
                "name_suffix": "",
                "date_dob": None,
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": None,
                "religion": None,
                "ftm_total_received": None,
            },
            # 4 Modern elevated magistrates -> MUST BE HELD under owner-cl-elevated-judge-held!
            {
                "person_id": "9123",
                "fjc_id": None,
                "name_first": "Nina",
                "name_middle": "Y.",
                "name_last": "Wang",
                "name_suffix": "",
                "date_dob": None,
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": None,
                "religion": None,
                "ftm_total_received": None,
            },
            {
                "person_id": "9086",
                "fjc_id": None,
                "name_first": "Jacquelyn",
                "name_middle": "Scott",
                "name_last": "Corley",
                "name_suffix": "",
                "date_dob": None,
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": None,
                "religion": None,
                "ftm_total_received": None,
            },
            {
                "person_id": "9116",
                "fjc_id": None,
                "name_first": "Shane",
                "name_middle": "Kato",
                "name_last": "Crews",
                "name_suffix": "",
                "date_dob": None,
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": None,
                "religion": None,
                "ftm_total_received": None,
            },
            {
                "person_id": "9232",
                "fjc_id": None,
                "name_first": "Iain",
                "name_middle": "D.",
                "name_last": "Johnston",
                "name_suffix": "",
                "date_dob": None,
                "is_alias_of_id": None,
                "dump_date": "2026-09-30",
                "dob_city": None,
                "religion": None,
                "ftm_total_received": None,
            },
        ],
        cp_schema,
    )

    # 5. court_people_positions.parquet (deliberately OMITS `appointer_id` to prove it is never read!)
    pos_schema = pa.schema([
        ("position_id", pa.string()),
        ("person_id", pa.string()),
        ("court_id", pa.string()),
        ("position_type", pa.string()),
        ("organization_name", pa.string()),
        ("date_start", pa.string()),
        ("date_termination", pa.string()),
    ])
    _write_parquet(
        raw_dir / "court_people_positions.parquet",
        [
            {"position_id": "p1", "person_id": "1548", "court_id": "scotus", "position_type": "jud", "organization_name": None, "date_start": "1910-05-02", "date_termination": "1916-06-10"},
            {"position_id": "p2", "person_id": "1626", "court_id": "scotus", "position_type": "c-jus", "organization_name": None, "date_start": "1789-09-26", "date_termination": "1795-06-29"},
            {"position_id": "p3", "person_id": "5001", "court_id": "scotus", "position_type": "clerk", "organization_name": None, "date_start": "2010-01-01", "date_termination": "2011-01-01"},
            {"position_id": "p4", "person_id": "5001", "court_id": "scotus", "position_type": None, "organization_name": None, "date_start": "2011-01-01", "date_termination": None},
            {"position_id": "p5", "person_id": "99999", "court_id": "alnd", "position_type": "mag", "organization_name": None, "date_start": "2015-01-01", "date_termination": None},
            {"position_id": "p6", "person_id": "8528", "court_id": "alnd", "position_type": "mag", "organization_name": None, "date_start": "2013-01-01", "date_termination": None},
            {"position_id": "p7", "person_id": "10029", "court_id": "nysb", "position_type": "jud", "organization_name": None, "date_start": "2006-04-01", "date_termination": None},
            {"position_id": "p8", "person_id": "10066", "court_id": "azd", "position_type": "mag", "organization_name": None, "date_start": "2014-01-01", "date_termination": None},
            {"position_id": "p9", "person_id": "9701", "court_id": "tax", "position_type": "jud", "organization_name": None, "date_start": "2013-01-31", "date_termination": None},
            {"position_id": "p10", "person_id": "15346", "court_id": "armfor", "position_type": "jud", "organization_name": None, "date_start": "2020-12-08", "date_termination": None},
            {"position_id": "p11", "person_id": "15356", "court_id": None, "position_type": "ad-law-jud", "organization_name": "Social Security Administration", "date_start": "2009-01-01", "date_termination": "2011-01-01"},
            {"position_id": "p12", "person_id": "16100", "court_id": None, "position_type": "ad-law-jud", "organization_name": "Texas District Courts - Hunt County", "date_start": "2012-01-01", "date_termination": None},
            {"position_id": "p13", "person_id": "7240", "court_id": "alnd", "position_type": "jud", "organization_name": None, "date_start": "2020-01-01", "date_termination": None},
            {"position_id": "p14", "person_id": "7240", "court_id": "alnd", "position_type": "mag", "organization_name": None, "date_start": "2015-01-01", "date_termination": "2020-01-01"},
            {"position_id": "p15", "person_id": "5002", "court_id": "nysupct", "position_type": "jud", "organization_name": None, "date_start": "2018-01-01", "date_termination": None},
            {"position_id": "p16", "person_id": "5002", "court_id": None, "position_type": "prac", "organization_name": "Private Firm", "date_start": "2005-01-01", "date_termination": "2018-01-01"},
            {"position_id": "p17", "person_id": "5002", "court_id": None, "position_type": "pres", "organization_name": "United States", "date_start": "2000-01-01", "date_termination": "2004-01-01"},
            {"position_id": "p18", "person_id": "9123", "court_id": "cod", "position_type": "mag", "organization_name": None, "date_start": "2015-02-01", "date_termination": None},
            {"position_id": "p19", "person_id": "9086", "court_id": "cand", "position_type": "mag", "organization_name": None, "date_start": "2011-05-01", "date_termination": None},
            {"position_id": "p20", "person_id": "9116", "court_id": "cod", "position_type": "mag", "organization_name": None, "date_start": "2018-08-03", "date_termination": None},
            {"position_id": "p21", "person_id": "9232", "court_id": "ilnd", "position_type": "mag", "organization_name": None, "date_start": "2013-05-01", "date_termination": None},
        ],
        pos_schema,
    )

    # 6. court_courts.parquet
    cc_schema = pa.schema([
        ("court_id", pa.string()),
        ("jurisdiction", pa.string()),
        ("full_name", pa.string()),
    ])
    _write_parquet(
        raw_dir / "court_courts.parquet",
        [
            {"court_id": "scotus", "jurisdiction": "F", "full_name": "Supreme Court of the United States"},
            {"court_id": "alnd", "jurisdiction": "FD", "full_name": "District Court, N.D. Alabama"},
            {"court_id": "cod", "jurisdiction": "FD", "full_name": "District Court, D. Colorado"},
            {"court_id": "cand", "jurisdiction": "FD", "full_name": "District Court, N.D. California"},
            {"court_id": "ilnd", "jurisdiction": "FD", "full_name": "District Court, N.D. Illinois"},
            {"court_id": "azd", "jurisdiction": "FD", "full_name": "District Court, D. Arizona"},
            {"court_id": "nysb", "jurisdiction": "FB", "full_name": "Bankruptcy Court, S.D. New York"},
            {"court_id": "tax", "jurisdiction": "FS", "full_name": "United States Tax Court"},
            {"court_id": "armfor", "jurisdiction": "MA", "full_name": "Court of Appeals for the Armed Forces"},
            {"court_id": "nysupct", "jurisdiction": "ST", "full_name": "New York Supreme Court"},
        ],
        cc_schema,
    )

    # 7. scdb_justice_votes.parquet (includes -99 sentinel + Hughes dual IDs + EDEWhite)
    scdb_schema = pa.schema([
        ("justice", pa.int64()),
        ("justice_name", pa.string()),
        ("term", pa.int64()),
        ("date_decision", pa.date32()),
    ])
    _write_parquet(
        raw_dir / "scdb_justice_votes.parquet",
        [
            {"justice": -99, "justice_name": "-99", "term": 1791, "date_decision": date(1791, 8, 3)},
            {"justice": 0, "justice_name": "0", "term": 1791, "date_decision": date(1791, 8, 3)},
            {"justice": 1, "justice_name": "JJay", "term": 1791, "date_decision": date(1791, 8, 3)},
            {"justice": 56, "justice_name": "EDEWhite", "term": 1894, "date_decision": date(1894, 3, 12)},
            {"justice": 63, "justice_name": "CEHughes1", "term": 1910, "date_decision": date(1910, 10, 17)},
            {"justice": 63, "justice_name": "CEHughes1", "term": 1915, "date_decision": date(1916, 6, 5)},
            {"justice": 75, "justice_name": "CEHughes2", "term": 1929, "date_decision": date(1930, 2, 24)},
            {"justice": 75, "justice_name": "CEHughes2", "term": 1940, "date_decision": date(1941, 6, 2)},
        ],
        scdb_schema,
    )


def _check_once_per_entity_sql(identifiers: list[dict[str, Any]], as_of: str = "2026-12-08") -> int:
    """Run the exact SQL predicate of ``guard:merge-gives-two-once-per-entity-values`` from ``guards.py``."""
    con = duckdb.connect(":memory:")
    try:
        rows = [
            {
                "entity_kind": r["entity_kind"],
                "source_system": r["source_system"],
                "source_identifier": r["source_identifier"],
                "entity_id": f"person:{r['anchor_system']}:{r['anchor_identifier']}",
                "valid_from": r["valid_from"],
                "valid_through": r["valid_through"],
            }
            for r in identifiers
        ]
        con.register(
            "idx",
            pa.Table.from_pylist(
                rows,
                schema=pa.schema([
                    ("entity_kind", pa.string()),
                    ("source_system", pa.string()),
                    ("source_identifier", pa.string()),
                    ("entity_id", pa.string()),
                    ("valid_from", pa.date32()),
                    ("valid_through", pa.date32()),
                ]),
            ),
        )
        return int(
            con.execute(f"""
SELECT COUNT(*) FROM (
  SELECT entity_id, entity_kind, source_system
  FROM idx
  WHERE source_system IN ('courtlistener_person', 'scdb_justice')
    AND (valid_from IS NULL OR valid_from <= DATE '{as_of}')
    AND (valid_through IS NULL OR valid_through >= DATE '{as_of}')
  GROUP BY entity_id, entity_kind, source_system
  HAVING MIN(source_identifier) <> MAX(source_identifier)
)
""").fetchone()[0]
        )
    finally:
        con.close()


def _live_bundle_dir() -> Path | None:
    env_root = os.environ.get("SPICYENTITIES_BUNDLES_ROOT")
    if env_root:
        candidate = Path(env_root).expanduser().resolve() / "CL-SCDB"
        return candidate if (candidate / "RECEIPTS.json").is_file() else None
    candidate = (REPO_ROOT.parent / "artifacts/spicyentities-phase2-20261204/acquisitions/CL-SCDB").resolve()
    return candidate if (candidate / "RECEIPTS.json").is_file() else None


# --- Synthetic unit tests -------------------------------------------------------------------------


def test_format_judicial_canonical_name_normalizes_suffixes() -> None:
    assert mod.format_judicial_canonical_name(first_name="John", middle_name="H.", last_name="England", suffix="3") == (
        "John H. England III",
        "john england",
    )
    assert mod.format_judicial_canonical_name(first_name="John", middle_name="", last_name="Antoon", suffix="2") == (
        "John Antoon II",
        "john antoon",
    )
    assert mod.format_judicial_canonical_name(first_name="F.", middle_name="Dennis", last_name="Saylor", suffix="4") == (
        "F. Dennis Saylor IV",
        "f dennis saylor",
    )
    assert mod.format_judicial_canonical_name(first_name="Peter", middle_name="B.", last_name="Silvain", suffix="jr") == (
        "Peter B. Silvain Jr.",
        "peter silvain",
    )
    assert mod.format_judicial_canonical_name(first_name="Redfield", middle_name="T.", last_name="Baum", suffix="sr") == (
        "Redfield T. Baum Sr.",
        "redfield baum",
    )


def test_synthetic_end_to_end_bridges_non_a3_guards_and_integrator_api(tmp_path: Path) -> None:
    bundle_dir = tmp_path / "CL-SCDB"
    raw_dir = bundle_dir / "raw"
    out_dir = bundle_dir / "out"
    receipts_path = bundle_dir / "RECEIPTS.json"
    _build_synthetic_raw_dir(raw_dir)

    summary = mod.build_courtlistener_scdb_bundle(
        raw_dir,
        out_dir,
        receipts_path=receipts_path,
        verify_pins=False,
    )
    counts = summary["counts"]

    # 1. CL -> FJC bridge checks
    assert counts["cl_alias_rows_excluded"] == 1
    assert counts["cl_fjc_bridge_matched"] == 3  # 1548 (jid), 1626 (jid), 2000 (fallback nid)
    assert counts["cl_fjc_unmatched_holds"] == 1  # 9692 Page Kelley
    assert counts["cl_fjc_grammar_misfits"] == 1  # 0123 leading zero

    # 2. SCDB -> FJC SCOTUS bridge checks
    assert counts["scdb_non_positive_vote_rows_excluded"] == 2  # -99 and 0
    assert counts["scdb_positive_justices"] == 4  # 1, 56, 63, 75
    assert counts["scdb_scotus_bridge_rows"] == 4
    assert counts["scdb_scotus_distinct_fjc_justices"] == 3  # Jay, White, Hughes
    assert counts["fjc_scotus_justices"] == 3  # Territorial Supreme Court decoy excluded!
    assert counts["cl_scotus_non_clerk_justices"] == 2  # Hughes + Jay (clerk 5001 excluded!)

    # 3. Non-A3 federal judges & FJC-elevation anti-duplication guard checks
    assert counts["cl_untagged_a3_excluded"] == 1  # 7240 Stephen McGlynn
    assert counts["cl_non_a3_elevated_held"] == 4  # 9123, 9086, 9116, 9232
    assert counts["cl_non_a3_admitted"] == 6  # 8528, 10029, 10066, 9701, 15346, 15356
    assert counts["cl_non_a3_bucket:federal_alj"] == 1  # ONLY SSA 15356; Texas ALJ 16100 excluded!

    # 4. Load bundle via Path with receipt verification
    bundle = mod.load_courtlistener_scdb_bundle(bundle_dir, verify_receipts=True)
    assert bundle is not None

    # Daniel Anderl Judicial Security Wall: NO sensitive columns in non_a3_people
    non_a3_cols = set(bundle.non_a3_people.column_names)
    assert non_a3_cols == set(mod.NON_A3_PEOPLE_SCHEMA.names)
    for forbidden_col in ("dob_city", "dob_state", "religion", "ftm_total_received", "gender", "appointer_id"):
        assert forbidden_col not in non_a3_cols

    # Verify non-A3 admitted IDs, suffix formatting, and 18th/19th-c namesakes NOT suppressed
    non_a3_map = {r["anchor_identifier"]: r for r in bundle.non_a3_people.to_pylist()}
    assert set(non_a3_map) == {"8528", "9701", "10029", "10066", "15346", "15356"}
    assert non_a3_map["8528"]["canonical_name"] == "John H. England III"
    assert non_a3_map["8528"]["birth_year"] == 1974
    assert non_a3_map["8528"]["primary_role"] == "non_article_iii_judge"
    assert non_a3_map["8528"]["audience"] == "publishable"
    assert non_a3_map["8528"]["audience_ruling"] == mod.JUDICIAL_AUDIENCE_RULING
    assert non_a3_map["9701"]["canonical_name"] == "Albert G. Lauber II"
    assert non_a3_map["15356"]["canonical_name"] == "Peter B. Silvain Jr."
    assert "16100" not in non_a3_map  # state ALJ excluded
    assert "7240" not in non_a3_map  # untagged A3 excluded
    assert "5001" not in non_a3_map  # SCOTUS clerk excluded
    assert "5002" not in non_a3_map  # state judge / prac / pres excluded
    assert "99999" not in non_a3_map  # alias excluded

    # Verify SCDB Hughes dual-ID validity bounds & once_per_entity guard
    scdb_rows = {r["scdb_justice_id"]: r for r in bundle.scdb_scotus_bridge.to_pylist()}
    assert set(scdb_rows) == {"1", "56", "63", "75"}
    assert "-99" not in scdb_rows and "0" not in scdb_rows
    assert scdb_rows["63"]["fjc_nid"] == "1382496"
    assert scdb_rows["63"]["valid_from"] == date(1910, 10, 10)
    assert scdb_rows["63"]["valid_through"] == date(1916, 6, 10)
    assert scdb_rows["75"]["fjc_nid"] == "1382496"
    assert scdb_rows["75"]["valid_from"] == date(1930, 2, 24)
    assert scdb_rows["75"]["valid_through"] is None
    assert scdb_rows["56"]["fjc_nid"] == "1389696"
    assert scdb_rows["1"]["valid_from"] is None and scdb_rows["1"]["valid_through"] is None

    # 5. Integrator landing API + once_per_entity SQL guard + BulkRows materialization
    landing = mod.build_courtlistener_scdb_landing(bundle)
    assert len(landing.fjc_cl_identifiers) == 3
    assert len(landing.fjc_cl_judgements) == 3
    assert len(landing.fjc_scdb_identifiers) == 4
    assert len(landing.fjc_scdb_judgements) == 4
    assert _check_once_per_entity_sql(landing.fjc_cl_identifiers + landing.fjc_scdb_identifiers) == 0

    # Verify held queue & rulings
    held_by_left = {q["left_source_identifier"]: q for q in landing.held_queue}
    assert held_by_left["9692"]["category"] == "upstream-hold"
    assert held_by_left["0123"]["category"] == "grammar-misfit"
    for elev_pid, fjc_nid in (("9123", "12281596"), ("9086", "11662361"), ("9116", "13761441"), ("9232", "8905371")):
        qrow = held_by_left[elev_pid]
        assert qrow["category"] == mod.ELEVATED_HOLD_CATEGORY
        assert qrow["right_source_system"] == "fjc"
        assert qrow["right_source_identifier"] == fjc_nid
        assert landing.held_decided[qrow["queue_id"]] == mod.ELEVATED_HOLD_RULING

    # Materialize BulkRows via landing_people.materialize_people_bulk
    assert landing.non_a3_people_landing.entities.num_rows == 6
    assert landing.non_a3_claims.schema == mod.BUNDLE_CLAIMS_SCHEMA
    assert landing.non_a3_claims.num_rows == 6
    id_by_anchor = {
        ("courtlistener_person", pid): f"person:{idx:016x}"
        for idx, pid in enumerate(sorted(non_a3_map), start=1)
    }
    mat = materialize_people_bulk(landing.non_a3_people_landing, id_by_anchor)
    assert mat.people.schema == PEOPLE_SCHEMA
    assert mat.entity_identifiers.schema == IDENTIFIERS_SCHEMA
    assert mat.entity_names.schema == ENTITY_NAMES_SCHEMA
    assert mat.entity_labels.schema == LABELS_SCHEMA
    assert mat.people.num_rows == 6


def test_load_bundle_via_pins_and_tamper_refusal(tmp_path: Path) -> None:
    bundle_dir = tmp_path / "CL-SCDB"
    _build_synthetic_raw_dir(bundle_dir / "raw")
    mod.build_courtlistener_scdb_bundle(
        bundle_dir / "raw",
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pins=False,
    )

    # Empty Pins -> returns None cleanly
    empty_pins = Pins({}, (str(tmp_path), "0" * 64))
    assert mod.load_courtlistener_scdb_bundle(empty_pins) is None

    # Full valid Pins snapshot
    files: dict[str, BundleFile] = {}
    pin_paths = {
        mod.CL_SCDB_PIN_KEYS["receipts"]: bundle_dir / "RECEIPTS.json",
        mod.CL_SCDB_PIN_KEYS["cl_fjc_bridge"]: bundle_dir / "out" / "cl_fjc_bridge.parquet",
        mod.CL_SCDB_PIN_KEYS["scdb_scotus_bridge"]: bundle_dir / "out" / "scdb_scotus_bridge.parquet",
        mod.CL_SCDB_PIN_KEYS["non_a3_people"]: bundle_dir / "out" / "non_a3_people.parquet",
        mod.CL_SCDB_PIN_KEYS["held_candidates"]: bundle_dir / "out" / "held_candidates.parquet",
    }
    for name, path in pin_paths.items():
        body = path.read_bytes()
        files[name] = BundleFile(
            name=name,
            bundle="CL-SCDB",
            path=path,
            sha256=sha256_bytes(body),
            byte_size=len(body),
            source_url=mod.DATA_BASE_URL,
            fetched_at="2026-12-08T07:00:00Z",
        )
    full_pins = Pins(files, (str(tmp_path), "1" * 64))
    loaded = mod.load_courtlistener_scdb_bundle(full_pins)
    assert loaded is not None
    assert loaded.cl_fjc_bridge.num_rows == 3
    assert loaded.scdb_scotus_bridge.num_rows == 4
    assert loaded.non_a3_people.num_rows == 6

    # Partial Pins -> refuses fail-closed
    partial_pins = Pins({k: v for k, v in files.items() if k != mod.CL_SCDB_PIN_KEYS["held_candidates"]}, (str(tmp_path), "2" * 64))
    with pytest.raises(ValueError, match="CL-SCDB pins incomplete"):
        mod.load_courtlistener_scdb_bundle(partial_pins)

    # Tampered RECEIPTS.json -> refuses fail-closed
    bad_receipts = tmp_path / "BAD_RECEIPTS.json"
    bad_doc = json.loads((bundle_dir / "RECEIPTS.json").read_text(encoding="utf-8"))
    bad_doc["outputs"][0]["sha256"] = "0" * 64
    bad_bytes = json.dumps(bad_doc).encode("utf-8")
    bad_receipts.write_bytes(bad_bytes)
    tampered_files = dict(files)
    tampered_files[mod.CL_SCDB_PIN_KEYS["receipts"]] = BundleFile(
        name=mod.CL_SCDB_PIN_KEYS["receipts"],
        bundle="CL-SCDB",
        path=bad_receipts,
        sha256=sha256_bytes(bad_bytes),
        byte_size=len(bad_bytes),
        source_url=mod.DATA_BASE_URL,
        fetched_at="2026-12-08T07:00:00Z",
    )
    with pytest.raises(ValueError, match="RECEIPTS.json output entry"):
        mod.load_courtlistener_scdb_bundle(Pins(tampered_files, (str(tmp_path), "3" * 64)))


def test_fetch_pinned_parquets_enforces_user_agent_and_sha256(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    payload = b"synthetic-parquet-bytes"
    pin = mod.UpstreamPin(
        filename="sample.parquet",
        family="test",
        rel_url="generations/test/sample.parquet",
        sha256=sha256_bytes(payload),
        byte_size=len(payload),
        expected_rows=1,
    )
    seen_ua: list[str] = []

    def fake_get(url: str, *, user_agent: str = USER_AGENT, timeout: int = 120) -> tuple[int, dict[str, str], bytes]:
        seen_ua.append(user_agent)
        return 200, {}, payload

    monkeypatch.setattr(mod, "http_get_bytes", fake_get)
    receipts = mod.fetch_pinned_parquets(tmp_path / "raw", pins=(pin,))
    assert seen_ua == [USER_AGENT]
    assert len(receipts) == 1 and receipts[0]["cache_hit"] is False
    assert (tmp_path / "raw/sample.parquet").read_bytes() == payload

    # Second call reuses verified cache without HTTP
    def boom(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("Should have reused verified local cache")

    monkeypatch.setattr(mod, "http_get_bytes", boom)
    cached = mod.fetch_pinned_parquets(tmp_path / "raw", pins=(pin,))
    assert cached[0]["cache_hit"] is True

    # Mismatched digest refuses fail-closed
    bad_pin = mod.UpstreamPin(
        filename="bad.parquet",
        family="test",
        rel_url="generations/test/bad.parquet",
        sha256="f" * 64,
        byte_size=len(payload),
        expected_rows=1,
    )
    monkeypatch.setattr(mod, "http_get_bytes", lambda *_a, **_kw: (200, {}, payload))
    with pytest.raises(ValueError, match="Pinned upstream mismatch"):
        mod.fetch_pinned_parquets(tmp_path / "raw", pins=(bad_pin,))


def test_existing_fjc_nids_and_reserved_identifiers_filtering(tmp_path: Path) -> None:
    bundle_dir = tmp_path / "CL-SCDB"
    _build_synthetic_raw_dir(bundle_dir / "raw")
    mod.build_courtlistener_scdb_bundle(
        bundle_dir / "raw",
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pins=False,
    )
    bundle = mod.load_courtlistener_scdb_bundle(bundle_dir, verify_receipts=True)
    assert bundle is not None

    # Restrict spine to Hughes only, and reserve non-A3 candidate 8528
    landing = mod.build_courtlistener_scdb_landing(
        bundle,
        existing_fjc_nids={"1382496"},
        reserved_identifiers={("courtlistener_person", "8528")},
    )
    assert len(landing.fjc_cl_identifiers) == 1
    assert landing.fjc_cl_identifiers[0]["anchor_identifier"] == "1382496"
    assert len(landing.fjc_scdb_identifiers) == 2  # Hughes 63 + 75
    assert landing.stats["cl_fjc_bridge:fjc_not_in_spine"] == 2
    assert landing.stats["scdb_scotus_bridge:fjc_not_in_spine"] == 2
    assert landing.non_a3_people_landing.entities.num_rows == 5
    assert "8528" not in set(landing.non_a3_people_landing.entities["anchor_identifier"].to_pylist())


def test_module_imports_without_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("Unexpected network call")

    monkeypatch.setattr(urllib.request, "urlopen", boom)
    assert hasattr(mod, "run_cli")
    assert mod.NON_A3_PRIMARY_ROLE in PERSON_PRIMARY_ROLES
    import re

    for method in (mod.CL_FJC_METHOD, mod.SCDB_SCOTUS_METHOD, mod.CL_NON_A3_METHOD):
        assert re.fullmatch(METHOD_VERSION_PATTERN, method), method


# --- Live pinned-bundle verification tests --------------------------------------------------------


def test_live_pinned_cl_scdb_bundle_counts_invariants_and_determinism(tmp_path: Path) -> None:
    cl_dir = _live_bundle_dir()
    if cl_dir is None:
        pytest.skip("requires live CL-SCDB acquisition bundle under SPICYENTITIES_BUNDLES_ROOT")

    # 1. Verify all 7 raw pins & RECEIPTS.json digests
    mod.verify_raw_pins(cl_dir / "raw")
    bundle = mod.load_courtlistener_scdb_bundle(cl_dir, verify_receipts=True)
    assert bundle is not None

    # 2. Byte-for-byte determinism check against freshly rebuilt Parquets
    rebuild_out = tmp_path / "out"
    rebuild_summary = mod.build_courtlistener_scdb_bundle(cl_dir / "raw", rebuild_out, verify_pins=True)
    for fname in mod.OUTPUT_FILENAMES.values():
        assert sha256_file(cl_dir / "out" / fname) == sha256_file(rebuild_out / fname), fname

    counts = rebuild_summary["counts"]
    assert counts["cl_alias_rows_excluded"] == 394
    assert counts["cl_non_alias_with_fjc_id"] == 3711
    assert counts["cl_fjc_bridge_matched"] == 3710
    assert counts["cl_fjc_unmatched_holds"] == 1
    assert counts["scdb_non_positive_vote_rows_excluded"] == 25
    assert counts["scdb_positive_justices"] == 117
    assert counts["scdb_scotus_bridge_rows"] == 117
    assert counts["scdb_scotus_distinct_fjc_justices"] == 116
    assert counts["fjc_scotus_justices"] == 116
    assert counts["cl_scotus_non_clerk_justices"] == 116
    assert counts["cl_untagged_a3_excluded"] == 70
    assert counts["cl_non_a3_bucket:federal_alj"] == 3
    assert counts["cl_non_a3_elevated_held"] == 68
    assert counts["cl_non_a3_admitted"] == 1613
    assert counts["held_candidates_total"] == 69

    # 3. Validate EVERY RefSpec key in live outputs
    for row in bundle.cl_fjc_bridge.to_pylist():
        assert CourtListenerPersonIdKey.parse(row["courtlistener_person_id"]).canonical_id == row["courtlistener_person_id"]
    for row in bundle.scdb_scotus_bridge.to_pylist():
        assert ScdbJusticeIdKey.parse(row["scdb_justice_id"]).canonical_id == row["scdb_justice_id"]
        assert int(row["scdb_justice_id"]) > 0
        if row["courtlistener_person_id"] is not None:
            CourtListenerPersonIdKey.parse(row["courtlistener_person_id"])
    for row in bundle.non_a3_people.to_pylist():
        assert CourtListenerPersonIdKey.parse(row["anchor_identifier"]).canonical_id == row["anchor_identifier"]
        assert row["primary_role"] == "non_article_iii_judge"
        assert row["audience"] == "publishable"
        assert row["audience_ruling"] == mod.JUDICIAL_AUDIENCE_RULING
        assert not row["canonical_name"].endswith((" 2", " 3", " 4", " jr", " sr"))

    # 4. Verify Hughes dual SCDB tenure & once_per_entity SQL guard == 0 violations
    landing = mod.build_courtlistener_scdb_landing(bundle)
    assert _check_once_per_entity_sql(landing.fjc_cl_identifiers + landing.fjc_scdb_identifiers) == 0

    hughes_scdb = sorted(
        (r for r in landing.fjc_scdb_identifiers if r["anchor_identifier"] == "1382496"),
        key=lambda r: int(r["source_identifier"]),
    )
    assert [(r["source_identifier"], r["valid_from"], r["valid_through"]) for r in hughes_scdb] == [
        ("63", date(1910, 10, 10), date(1916, 6, 10)),
        ("75", date(1930, 2, 24), None),
    ]
    hughes_cl = [r for r in landing.fjc_cl_identifiers if r["anchor_identifier"] == "1382496"]
    assert len(hughes_cl) == 1 and hughes_cl[0]["source_identifier"] == "1548"

    # 5. Verify zero overlap between bridged CL IDs and non-A3 minted CL IDs
    bridged_cl = {r["source_identifier"] for r in landing.fjc_cl_identifiers}
    non_a3_cl = set(landing.non_a3_people_landing.entities["anchor_identifier"].to_pylist())
    assert bridged_cl.isdisjoint(non_a3_cl)
    assert len(non_a3_cl) == 1613
    assert len(landing.non_a3_people_landing.queue) == 0

    # 6. Verify specific real-world boundary cases on live data
    # 18th/19th-c namesakes NOT suppressed:
    assert "10029" in non_a3_cl  # James M Peck (2006 bankr., vs 1790 FJC James Hawkins Peck)
    assert "10066" in non_a3_cl  # John Z Boyle (2014 mag., vs 1774 FJC John Boyle)
    # 3 federal ALJs exact set:
    alj_ids = {
        r["anchor_identifier"]
        for r in bundle.non_a3_people.to_pylist()
        if "federal_alj" in r["judicial_bucket"].split(",")
    }
    assert alj_ids == {"15356", "15389", "16179"}
    # Unmatched FJC hold + elevated judge holds:
    held_by_left = {q["left_source_identifier"]: q for q in landing.held_queue}
    assert held_by_left["9692"]["category"] == "upstream-hold"
    for elevated_id in ("9123", "9086", "9116", "15320", "9148", "14439", "14441"):
        assert elevated_id not in non_a3_cl
        assert held_by_left[elevated_id]["category"] == mod.ELEVATED_HOLD_CATEGORY
        assert landing.held_decided[held_by_left[elevated_id]["queue_id"]] == mod.ELEVATED_HOLD_RULING

    # 7. Independent SQL audit against raw Parquets: ZERO aliases, ZERO state-only judges, ZERO prac/pres/clerk leaks
    con = duckdb.connect(":memory:")
    try:
        con.register("admitted_non_a3", bundle.non_a3_people)
        con.execute(f"CREATE VIEW cp AS SELECT person_id, fjc_id, is_alias_of_id FROM read_parquet('{cl_dir / 'raw/court_people.parquet'}')")
        con.execute(f"CREATE VIEW pos AS SELECT person_id, court_id, position_type, organization_name FROM read_parquet('{cl_dir / 'raw/court_people_positions.parquet'}')")
        con.execute(f"CREATE VIEW cc AS SELECT court_id, jurisdiction FROM read_parquet('{cl_dir / 'raw/court_courts.parquet'}')")

        alias_leaks = con.execute("""
SELECT COUNT(*) FROM admitted_non_a3 a
JOIN cp ON a.anchor_identifier = trim(cp.person_id)
WHERE cp.is_alias_of_id IS NOT NULL AND trim(cp.is_alias_of_id) <> ''
""").fetchone()[0]
        assert alias_leaks == 0

        fjc_id_leaks = con.execute("""
SELECT COUNT(*) FROM admitted_non_a3 a
JOIN cp ON a.anchor_identifier = trim(cp.person_id)
WHERE cp.fjc_id IS NOT NULL AND trim(cp.fjc_id) <> ''
""").fetchone()[0]
        assert fjc_id_leaks == 0

        a3_leaks = con.execute("""
SELECT COUNT(DISTINCT a.anchor_identifier) FROM admitted_non_a3 a
JOIN pos ON a.anchor_identifier = trim(pos.person_id)
JOIN cc ON trim(pos.court_id) = trim(cc.court_id)
WHERE trim(COALESCE(cc.jurisdiction, '')) IN ('F', 'FD')
  AND trim(COALESCE(pos.position_type, '')) IN ('jud', 'c-jud', 'ret-senior-jud', 'jus', 'ret-jus')
""").fetchone()[0]
        assert a3_leaks == 0

        unqualified_leaks = con.execute("""
SELECT COUNT(*) FROM admitted_non_a3 a
WHERE NOT EXISTS (
  SELECT 1 FROM pos
  LEFT JOIN cc ON trim(pos.court_id) = trim(cc.court_id)
  WHERE trim(pos.person_id) = a.anchor_identifier
    AND (
      (trim(COALESCE(cc.jurisdiction, '')) IN ('FD', 'F') AND trim(COALESCE(pos.position_type, '')) IN ('mag', 'c-mag'))
      OR (trim(COALESCE(cc.jurisdiction, '')) IN ('FB', 'FBP') AND trim(COALESCE(pos.position_type, '')) IN ('jud', 'c-jud', 'ret-senior-jud', 'act-jud'))
      OR (trim(COALESCE(cc.jurisdiction, '')) = 'FS' AND trim(COALESCE(pos.position_type, '')) IN ('jud', 'c-jud', 'ret-senior-jud', 'spec-tr-jud', 'c-spec-tr-jud'))
      OR (trim(COALESCE(cc.jurisdiction, '')) = 'MA' AND trim(COALESCE(pos.position_type, '')) IN ('jud', 'c-jud', 'ret-senior-jud'))
      OR (trim(COALESCE(pos.position_type, '')) = 'ad-law-jud'
          AND (pos.court_id IS NULL OR trim(pos.court_id) = '')
          AND trim(COALESCE(pos.organization_name, '')) IN (
            'Social Security Administration',
            'Office of the Solicitor, United States Department of Labor',
            'U.S. Equal Employment Opportunity Commission'
          ))
    )
)
""").fetchone()[0]
        assert unqualified_leaks == 0
    finally:
        con.close()
