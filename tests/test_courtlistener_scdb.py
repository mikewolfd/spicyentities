"""Unit and live pinned-bundle verification tests for CourtListener + SCDB judicial acquisition (ss-szz0)."""

from __future__ import annotations

import json
import os
import re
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
from spicyentities.bundles import BundleFile, Pins, load_pins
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

    def _cp(
        pid: str,
        fn: str,
        ln: str,
        *,
        mn: str = "",
        suf: str = "",
        fjc_id: str | None = None,
        dob: str | None = None,
        alias: str | None = None,
        dob_city: str | None = None,
        religion: str | None = None,
        ftm: float | None = None,
    ) -> dict[str, Any]:
        return {
            "person_id": pid,
            "fjc_id": fjc_id,
            "name_first": fn,
            "name_middle": mn,
            "name_last": ln,
            "name_suffix": suf,
            "date_dob": dob,
            "is_alias_of_id": alias,
            "dump_date": "2026-09-30",
            "dob_city": dob_city,
            "religion": religion,
            "ftm_total_received": ftm,
        }

    _write_parquet(
        raw_dir / "court_people.parquet",
        [
            # FJC bridged via jid_raw
            _cp("1548", "Charles", "Hughes", mn="Evans", fjc_id="1113", dob="1862-04-11", dob_city="SENSITIVE", religion="SENSITIVE", ftm=9999.0),
            _cp("1626", "John", "Jay", fjc_id="1172", dob="1745-12-12", alias=""),
            # FJC bridged for historical John Boyle (1774) so spine-guard tests undated bridged FJC skip
            _cp("349", "John", "Boyle", fjc_id="234", dob="1774-10-28"),
            # FJC bridged via fallback nid
            _cp("2000", "Elena", "Vance", mn="R.", fjc_id="1399001", dob="1978-05-01"),
            # Alias row (MUST BE EXCLUDED even though it has fjc_id & magistrate position)
            _cp("99999", "Charles", "Hughes", fjc_id="1113", alias="1548"),
            # Unmatched FJC row (Page Kelley pattern -> upstream-hold)
            _cp("9692", "Page", "Kelley", fjc_id="9288"),
            # Invalid & blank CourtListener person_ids -> grammar-misfit (blank -> "<null>")
            _cp("0123", "Bad", "Grammar", fjc_id="1172"),
            _cp("", "Blank", "Identifier", fjc_id="1172"),
            # Clean non-A3 Magistrate with numeric suffix '3' -> 'III'
            _cp("8528", "John", "England", mn="H.", suf="3", dob="1974-03-15", dob_city="DO_NOT_LEAK", religion="DO_NOT_LEAK", ftm=12345.0),
            # Clean non-A3 Bankruptcy with historical 1790 namesake (MUST NOT BE SUPPRESSED!)
            _cp("10029", "James", "Peck", mn="M"),
            # Clean non-A3 Magistrate with historical 1774 namesake (MUST NOT BE SUPPRESSED!)
            _cp("10066", "John", "Boyle", mn="Z"),
            # Clean non-A3 Federal Special (Tax Court) + numeric suffix '2' -> 'II'
            _cp("9701", "Albert", "Lauber", mn="G.", suf="2", dob="1950-01-01"),
            # Clean non-A3 Military Appeals (MA)
            _cp("15346", "Liam", "Hardy", mn="Patrick"),
            # Clean Federal ALJ (SSA) with lowercase suffix 'jr' -> 'Jr.'
            _cp("15356", "Peter", "Silvain", mn="B.", suf="jr"),
            # Distinct same-court same-surname judges (MUST BOTH BE ADMITTED!)
            _cp("8846", "John", "Gregg", mn="T."),
            _cp("10016", "James", "Gregg", mn="D"),
            # Intra-CL same-court duplicate pairs (P0-2: ALL 6 MUST BE HELD!)
            _cp("9227", "Gabriel", "Fuentes", mn="A."),
            _cp("14435", "Gabriel", "Fuentes", mn="A."),
            _cp("9342", "Roy", "Percy", mn="D."),
            _cp("10106", "LeRoy", "Percy", mn="D"),
            _cp("9693", "William", "Altenberger", mn="J.", dob="1935-07-10"),
            _cp("10123", "William", "Altenberger", mn="V"),
            # Candidates that exist in seed-v31 spine via Wikidata-only FJC or Bioguide (tested in P0-1!)
            _cp("15355", "Matthew", "Solomonson", mn="Hillel", dob="1974-01-01"),
            _cp("9669", "Phillip", "Miller", mn="R.", dob="1918-03-02"),
            _cp("9134", "Robin", "Meriweather", mn="M."),
            _cp("9964", "Edward", "Bryant", mn="G"),
            # State/municipal ALJ (MUST BE EXCLUDED!)
            _cp("16100", "State", "Examiner"),
            # Un-FJC-tagged Article III district judge & c-jus / ass-jus (P1-6: MUST BE EXCLUDED!)
            _cp("7240", "Stephen", "McGlynn"),
            _cp("7241", "Chief", "Unfjc"),
            _cp("7242", "Assoc", "Unfjc"),
            # FS excluded courts `olc` and `fisc` (P1-6: MUST BE EXCLUDED!)
            _cp("7250", "Olc", "Counsel"),
            _cp("7251", "Fisc", "Member"),
            # SCOTUS clerk (MUST BE EXCLUDED!)
            _cp("5001", "Clarence", "Lawclerk"),
            # State judge / practitioner / president (MUST BE EXCLUDED!)
            _cp("5002", "Pat", "Statejudge"),
            # 4 Modern elevated magistrates in raw fjc_judges -> MUST BE HELD under owner-cl-elevated-judge-held!
            _cp("9123", "Nina", "Wang", mn="Y."),
            _cp("9086", "Jacquelyn", "Corley", mn="Scott"),
            _cp("9116", "Shane", "Crews", mn="Kato"),
            _cp("9232", "Iain", "Johnston", mn="D."),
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

    def _pos(
        pos_id: str,
        pid: str,
        cid: str | None,
        ptype: str | None,
        start: str | None = None,
        org: str | None = None,
    ) -> dict[str, Any]:
        return {
            "position_id": pos_id,
            "person_id": pid,
            "court_id": cid,
            "position_type": ptype,
            "organization_name": org,
            "date_start": start,
            "date_termination": None,
        }

    _write_parquet(
        raw_dir / "court_people_positions.parquet",
        [
            _pos("p1", "1548", "scotus", "jud", "1910-05-02"),
            _pos("p2", "1626", "scotus", "c-jus", "1789-09-26"),
            _pos("p3", "5001", "scotus", "clerk", "2010-01-01"),
            _pos("p4", "5001", "scotus", None, "2011-01-01"),
            _pos("p5", "99999", "alnd", "mag", "2015-01-01"),
            _pos("p6", "8528", "alnd", "mag", "2013-01-01"),
            _pos("p7", "10029", "nysb", "jud", "2006-04-01"),
            _pos("p8", "10066", "azd", "mag", "2014-01-01"),
            _pos("p9", "9701", "tax", "jud", "2013-01-31"),
            _pos("p10", "15346", "armfor", "jud", "2020-12-08"),
            _pos("p11", "15356", None, "ad-law-jud", "2009-01-01", "Social Security Administration"),
            _pos("p12", "16100", None, "ad-law-jud", "2012-01-01", "Texas District Courts - Hunt County"),
            _pos("p13", "7240", "alnd", "jud", "2020-01-01"),
            _pos("p14", "7240", "alnd", "mag", "2015-01-01"),
            _pos("p14b", "7241", "alnd", "c-jus", "2021-01-01"),
            _pos("p14c", "7241", "alnd", "mag", "2016-01-01"),
            _pos("p14d", "7242", "alnd", "ass-jus", "2021-01-01"),
            _pos("p14e", "7242", "alnd", "mag", "2016-01-01"),
            _pos("p14f", "7250", "olc", "jud", "2018-01-01"),
            _pos("p14g", "7251", "fisc", "jud", "2018-01-01"),
            _pos("p15", "5002", "nysupct", "jud", "2018-01-01"),
            _pos("p16", "5002", None, "prac", "2005-01-01", "Private Firm"),
            _pos("p17", "5002", None, "pres", "2000-01-01", "United States"),
            _pos("p18", "9123", "cod", "mag", "2015-02-01"),
            _pos("p19", "9086", "cand", "mag", "2011-05-01"),
            _pos("p20", "9116", "cod", "mag", "2018-08-03"),
            _pos("p21", "9232", "ilnd", "mag", "2013-05-01"),
            # Distinct Gregg judges on miwb
            _pos("p22", "8846", "miwb", "jud", "2014-07-17"),
            _pos("p23", "10016", "miwb", "jud", "1987-01-01"),
            # Intra-CL same-court duplicate pairs
            _pos("p24", "9227", "ilnd", "mag", "2019-05-31"),
            _pos("p25", "14435", "ilnd", "mag", "2019-05-31"),
            _pos("p26", "9342", "msnd", "mag", "2016-01-01"),
            _pos("p27", "10106", "msnd", "mag", "2016-01-01"),
            _pos("p28", "9693", "wiwb", "jud", None),
            _pos("p29", "10123", "wiwb", "jud", "2000-01-01"),
            # Spine-overlap candidates (tested via existing_spine_people in landing)
            _pos("p30", "15355", "uscfc", "jud", "2020-02-20"),
            _pos("p31", "9669", "uscfc", "jud", "1972-01-01"),
            _pos("p32", "9134", "dcd", "mag", "2017-01-13"),
            _pos("p33", "9964", "tnwd", "mag", "2008-01-01"),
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
            {"court_id": "msnd", "jurisdiction": "FD", "full_name": "District Court, N.D. Mississippi"},
            {"court_id": "dcd", "jurisdiction": "FD", "full_name": "District Court, District of Columbia"},
            {"court_id": "tnwd", "jurisdiction": "FD", "full_name": "District Court, W.D. Tennessee"},
            {"court_id": "azd", "jurisdiction": "FD", "full_name": "District Court, D. Arizona"},
            {"court_id": "nysb", "jurisdiction": "FB", "full_name": "Bankruptcy Court, S.D. New York"},
            {"court_id": "miwb", "jurisdiction": "FB", "full_name": "Bankruptcy Court, W.D. Michigan"},
            {"court_id": "wiwb", "jurisdiction": "FB", "full_name": "Bankruptcy Court, W.D. Wisconsin"},
            {"court_id": "tax", "jurisdiction": "FS", "full_name": "United States Tax Court"},
            {"court_id": "uscfc", "jurisdiction": "FS", "full_name": "United States Court of Federal Claims"},
            {"court_id": "olc", "jurisdiction": "FS", "full_name": "Department of Justice Office of Legal Counsel"},
            {"court_id": "fisc", "jurisdiction": "FS", "full_name": "Foreign Intelligence Surveillance Court"},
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
                "entity_id": f"person:{r['target_system']}:{r['target_identifier']}",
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


def test_format_judicial_canonical_name_normalizes_and_dedupes_suffixes() -> None:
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
    # P1-6: embedded suffix in last_name must NEVER be duplicated
    assert mod.format_judicial_canonical_name(first_name="John", middle_name="", last_name="Smith Jr.", suffix="jr") == (
        "John Smith Jr.",
        "john smith",
    )
    assert mod.format_judicial_canonical_name(first_name="John", middle_name="", last_name="Smith III", suffix="3") == (
        "John Smith III",
        "john smith",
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
    assert counts["cl_fjc_bridge_matched"] == 4  # 349, 1548, 1626 (jid_raw), 2000 (fallback nid)
    assert counts["cl_fjc_unmatched_holds"] == 1  # 9692 Page Kelley
    assert counts["cl_fjc_grammar_misfits"] == 2  # 0123 + blank ""

    # 2. SCDB -> FJC SCOTUS bridge checks
    assert counts["scdb_non_positive_vote_rows_excluded"] == 2  # -99 and 0
    assert counts["scdb_positive_justices"] == 4  # 1, 56, 63, 75
    assert counts["scdb_scotus_bridge_rows"] == 4
    assert counts["scdb_scotus_distinct_fjc_justices"] == 3  # Jay, White, Hughes
    assert counts["fjc_scotus_justices"] == 3  # Territorial Supreme Court decoy excluded!
    assert counts["cl_scotus_non_clerk_justices"] == 2  # Hughes + Jay (clerk 5001 excluded!)

    # 3. Non-A3 federal judges, P1-6 exclusions, FJC-elevation guard, and P0-2 intra-CL duplicate guard
    assert counts["cl_untagged_a3_excluded"] == 3  # 7240 (jud), 7241 (c-jus), 7242 (ass-jus)
    assert counts["cl_non_a3_elevated_held"] == 4  # 9123, 9086, 9116, 9232
    assert counts["cl_non_a3_intra_cl_dup_pairs"] == 3  # Fuentes, Percy, Altenberger
    assert counts["cl_non_a3_intra_cl_dup_held"] == 6  # all 6 members of those 3 pairs
    # Remaining admitted in bundle (before spine-wide landing guard):
    # 8528, 10029, 10066, 9701, 15346, 15356, 8846, 10016 + 4 spine-overlap candidates (15355, 9669, 9134, 9964) = 12
    assert counts["cl_non_a3_admitted"] == 12
    assert counts["cl_non_a3_bucket:federal_alj"] == 1  # ONLY SSA 15356; Texas ALJ 16100 excluded!

    # 4. Load bundle via Path with receipt verification
    bundle = mod.load_courtlistener_scdb_bundle(bundle_dir, verify_receipts=True)
    assert bundle is not None

    # Daniel Anderl Judicial Security Wall: NO sensitive columns in non_a3_people
    non_a3_cols = set(bundle.non_a3_people.column_names)
    assert non_a3_cols == set(mod.NON_A3_PEOPLE_SCHEMA.names)
    for forbidden_col in ("dob_city", "dob_state", "religion", "ftm_total_received", "gender", "appointer_id"):
        assert forbidden_col not in non_a3_cols

    non_a3_map = {r["anchor_identifier"]: r for r in bundle.non_a3_people.to_pylist()}
    # P1-6: olc (7250), fisc (7251), c-jus (7241), ass-jus (7242) excluded
    for excluded_id in ("7240", "7241", "7242", "7250", "7251", "16100", "5001", "5002", "99999"):
        assert excluded_id not in non_a3_map
    # P0-2: all 6 intra-CL duplicate members excluded, while distinct Gregg judges (8846, 10016) ARE admitted!
    for dup_id in ("9227", "14435", "9342", "10106", "9693", "10123"):
        assert dup_id not in non_a3_map
    assert "8846" in non_a3_map and "10016" in non_a3_map

    # P2: blank person_id hold emits "<null>", not ""
    held_raw = bundle.held_candidates.to_pylist()
    assert any(r["left_source_identifier"] == "<null>" and r["category"] == "grammar-misfit" for r in held_raw)

    # 5. Integrator landing API with P0-1 existing_spine_people + P1-4 target_system/target_identifier + P1-5 audience!
    synthetic_spine = [
        ("fjc", "7644071", "Matthew H. Solomson", None),  # USCFC fuzzy surname match -> 15355
        ("fjc", "7021", "Philip R. Miller", None),  # USCFC Phillip/Philip fuzzy first -> 9669
        ("fjc", "13761791", "Robin M. Meriweather", None),  # Elevated mag -> 9134
        ("fjc", "1378116", "John Boyle", None),  # Already bridged 1774 judge -> MUST NOT suppress 10066!
        ("bioguide", "B000996", "Ed Bryant", 1948),  # Former Rep -> 9964
        ("bioguide", "S000095", "William Sawyer", 1803),  # Historical Rep -> MUST NOT suppress anything
        ("bioguide", "P000001", "James Peck", 1790),  # Historical Rep -> MUST NOT suppress 10029!
    ]
    landing = mod.build_courtlistener_scdb_landing(
        bundle,
        existing_spine_people=synthetic_spine,
        fjc_audience_by_nid={
            "1382496": ("publishable", mod.JUDICIAL_AUDIENCE_RULING),
            "1382771": ("publishable", mod.JUDICIAL_AUDIENCE_RULING),
            "1389696": ("internal_evidence_only", mod.JUDICIAL_AUDIENCE_RULING),
            "1378116": ("publishable", mod.JUDICIAL_AUDIENCE_RULING),
            "1399001": ("internal_evidence_only", mod.JUDICIAL_AUDIENCE_RULING),
        },
    )

    # P1-4: target_system / target_identifier (NOT anchor_system / anchor_identifier)
    for row in landing.fjc_cl_identifiers + landing.fjc_scdb_identifiers:
        assert "target_system" in row and "target_identifier" in row
        assert "anchor_system" not in row and "anchor_identifier" not in row
        assert row["target_system"] == "fjc"

    # P1-5: bridge judgements inherit live target FJC entity audience!
    cl_judg_by_fjc = {j["right"][1]: j for j in landing.fjc_cl_judgements}
    assert cl_judg_by_fjc["1382496"]["audience"] == "publishable"
    assert cl_judg_by_fjc["1399001"]["audience"] == "internal_evidence_only"
    scdb_judg_by_scdb = {j["right"][1]: j for j in landing.fjc_scdb_judgements}
    assert scdb_judg_by_scdb["56"]["audience"] == "internal_evidence_only"
    assert scdb_judg_by_scdb["63"]["audience"] == "publishable"
    assert scdb_judg_by_scdb["75"]["audience"] == "publishable"

    # once_per_entity SQL guard == 0 violations
    assert _check_once_per_entity_sql(landing.fjc_cl_identifiers + landing.fjc_scdb_identifiers) == 0

    # P0-1: All 4 spine-overlap candidates held out of minting, while 10029 and 10066 survive!
    admitted_ids = set(landing.non_a3_people_landing.entities["anchor_identifier"].to_pylist())
    assert admitted_ids == {"8528", "8846", "9701", "10016", "10029", "10066", "15346", "15356"}
    assert landing.stats["non_a3_people:spine_overlap_held:fjc"] == 3
    assert landing.stats["non_a3_people:spine_overlap_held:bioguide"] == 1

    # Verify held_queue contains every spine-overlap hold + intra-CL dup hold + elevated hold under owner-cl-elevated-judge-held
    held_pairs = {
        (q["left_source_system"], q["left_source_identifier"], q["right_source_system"], q["right_source_identifier"]): q
        for q in landing.held_queue
    }
    for expected_pair in (
        ("courtlistener_person", "15355", "fjc", "7644071"),
        ("courtlistener_person", "9669", "fjc", "7021"),
        ("courtlistener_person", "9134", "fjc", "13761791"),
        ("bioguide", "B000996", "courtlistener_person", "9964"),
        ("courtlistener_person", "14435", "courtlistener_person", "9227"),
        ("courtlistener_person", "10106", "courtlistener_person", "9342"),
        ("courtlistener_person", "10123", "courtlistener_person", "9693"),
        ("courtlistener_person", "9123", "fjc", "12281596"),
    ):
        qrow = held_pairs[expected_pair]
        assert qrow["category"] == mod.ELEVATED_HOLD_CATEGORY
        assert landing.held_decided[qrow["queue_id"]] == mod.ELEVATED_HOLD_RULING

    # Materialize BulkRows via landing_people.materialize_people_bulk
    assert landing.non_a3_claims.schema == mod.BUNDLE_CLAIMS_SCHEMA
    assert landing.non_a3_claims.num_rows == len(admitted_ids)
    id_by_anchor = {
        ("courtlistener_person", pid): f"person:{idx:016x}"
        for idx, pid in enumerate(sorted(admitted_ids), start=1)
    }
    mat = materialize_people_bulk(landing.non_a3_people_landing, id_by_anchor)
    assert mat.people.schema == PEOPLE_SCHEMA
    assert mat.entity_identifiers.schema == IDENTIFIERS_SCHEMA
    assert mat.entity_names.schema == ENTITY_NAMES_SCHEMA
    assert mat.entity_labels.schema == LABELS_SCHEMA
    assert mat.people.num_rows == len(admitted_ids)


def test_held_queue_does_not_duplicate_bulk_people_landing_queue(tmp_path: Path) -> None:
    """P1-5: ``result.held_queue`` must NOT duplicate ``non_a3_people_landing.queue``."""
    bundle_dir = tmp_path / "CL-SCDB"
    _build_synthetic_raw_dir(bundle_dir / "raw")
    mod.build_courtlistener_scdb_bundle(
        bundle_dir / "raw",
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pins=False,
    )
    loaded = mod.load_courtlistener_scdb_bundle(bundle_dir, verify_receipts=True)
    assert loaded is not None

    # Inject a synthetic row into non_a3_people that fails land_people_bulk (blank canonical_name)
    bad_row = {
        "anchor_system": "courtlistener_person",
        "anchor_identifier": "777777",
        "source_identifier_raw": "777777",
        "canonical_name": "   ",
        "normalized_person_key": "",
        "birth_year": None,
        "min_start_year": 2020,
        "qualifying_courts": "alnd",
        "primary_role": "non_article_iii_judge",
        "status": "active",
        "audience": "publishable",
        "audience_ruling": mod.JUDICIAL_AUDIENCE_RULING,
        "judicial_bucket": "magistrate",
        "method_version": mod.CL_NON_A3_METHOD,
        "locator": "court_people.parquet#person_id=777777",
    }
    mutated = mod.CourtListenerScdbBundle(
        cl_fjc_bridge=loaded.cl_fjc_bridge,
        scdb_scotus_bridge=loaded.scdb_scotus_bridge,
        non_a3_people=pa.concat_tables([loaded.non_a3_people, mod._table_from_rows([bad_row], mod.NON_A3_PEOPLE_SCHEMA)]),
        held_candidates=loaded.held_candidates,
        sources=loaded.sources,
        source_sha_by_table=loaded.source_sha_by_table,
        source_name_by_table=loaded.source_name_by_table,
        fetched_at=loaded.fetched_at,
    )
    landing = mod.build_courtlistener_scdb_landing(mutated)
    bulk_qids = {q["queue_id"] for q in landing.non_a3_people_landing.queue}
    held_qids = {q["queue_id"] for q in landing.held_queue}
    assert len(bulk_qids) == 1
    assert bulk_qids.isdisjoint(held_qids)


def test_load_bundle_via_pins_and_tamper_refusal(tmp_path: Path) -> None:
    bundle_dir = tmp_path / "CL-SCDB"
    _build_synthetic_raw_dir(bundle_dir / "raw")
    mod.build_courtlistener_scdb_bundle(
        bundle_dir / "raw",
        bundle_dir / "out",
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pins=False,
    )

    empty_pins = Pins({}, (str(tmp_path), "0" * 64))
    assert mod.load_courtlistener_scdb_bundle(empty_pins) is None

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
    assert loaded.cl_fjc_bridge.num_rows == 4
    assert loaded.scdb_scotus_bridge.num_rows == 4
    assert loaded.non_a3_people.num_rows == 12

    partial_pins = Pins(
        {k: v for k, v in files.items() if k != mod.CL_SCDB_PIN_KEYS["held_candidates"]},
        (str(tmp_path), "2" * 64),
    )
    with pytest.raises(ValueError, match="CL-SCDB pins incomplete"):
        mod.load_courtlistener_scdb_bundle(partial_pins)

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

    def boom(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("Should have reused verified local cache")

    monkeypatch.setattr(mod, "http_get_bytes", boom)
    cached = mod.fetch_pinned_parquets(tmp_path / "raw", pins=(pin,))
    assert cached[0]["cache_hit"] is True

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

    landing = mod.build_courtlistener_scdb_landing(
        bundle,
        existing_fjc_nids={"1382496"},
        reserved_identifiers={("courtlistener_person", "8528")},
    )
    assert len(landing.fjc_cl_identifiers) == 1
    assert landing.fjc_cl_identifiers[0]["target_identifier"] == "1382496"
    assert len(landing.fjc_scdb_identifiers) == 2  # Hughes 63 + 75
    assert landing.stats["cl_fjc_bridge:fjc_not_in_spine"] == 3
    assert landing.stats["scdb_scotus_bridge:fjc_not_in_spine"] == 2
    assert landing.non_a3_people_landing.entities.num_rows == 11
    assert "8528" not in set(landing.non_a3_people_landing.entities["anchor_identifier"].to_pylist())


def test_module_imports_without_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("Unexpected network call")

    monkeypatch.setattr(urllib.request, "urlopen", boom)
    assert hasattr(mod, "run_cli")
    assert mod.NON_A3_PRIMARY_ROLE in PERSON_PRIMARY_ROLES
    assert {"c-jus", "ass-jus"} <= set(mod.ARTICLE_III_POSITION_TYPES)
    assert {"olc", "fisc"} <= set(mod.NON_A3_SPECIAL_EXCLUDED_COURTS)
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
    assert counts["cl_non_a3_intra_cl_dup_pairs"] == 9
    assert counts["cl_non_a3_intra_cl_dup_held"] == 18
    assert counts["cl_non_a3_admitted"] == 1595
    assert counts["held_candidates_total"] == 78  # 1 upstream-hold + 68 FJC elevated + 9 intra-CL dup pairs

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

    # 4. Verify live spine-wide anti-duplication guard (P0-1 + P1-3) using pinned seed-v31 P1 + P3 spine!
    pins = load_pins()
    spine_people: list[tuple[str, str, str, int | None]] = []
    seen_bio: set[str] = set()
    for row in pins.rows("p1-people"):
        name = row["name_official_full"] or " ".join(
            filter(None, (row["name_first"], row["name_middle"], row["name_last"], row["name_suffix"]))
        )
        birth = int(row["birth_date"][:4]) if row["birth_date"] else None
        seen_bio.add(row["source_identifier"])
        spine_people.append(("bioguide", row["source_identifier"], name, birth))
    for row in pins.rows("p3-identifiers"):
        if row["source_system"] == "bioguide" and row["source_identifier"] not in seen_bio:
            seen_bio.add(row["source_identifier"])
            spine_people.append(("bioguide", row["source_identifier"], row["label_en"] or row["source_identifier"], None))
        if row["source_system"] == "fjc" and re.fullmatch(r"^[0-9]{4,10}$", row["source_identifier"]):
            spine_people.append(
                ("fjc", row["source_identifier"], row["label_en"] or f"FJC judge {row['source_identifier']}", None)
            )

    landing = mod.build_courtlistener_scdb_landing(bundle, existing_spine_people=spine_people)
    assert _check_once_per_entity_sql(landing.fjc_cl_identifiers + landing.fjc_scdb_identifiers) == 0

    # Verify Hughes dual SCDB tenure & target_identifier
    hughes_scdb = sorted(
        (r for r in landing.fjc_scdb_identifiers if r["target_identifier"] == "1382496"),
        key=lambda r: int(r["source_identifier"]),
    )
    assert [(r["source_identifier"], r["valid_from"], r["valid_through"]) for r in hughes_scdb] == [
        ("63", date(1910, 10, 10), date(1916, 6, 10)),
        ("75", date(1930, 2, 24), None),
    ]
    hughes_cl = [r for r in landing.fjc_cl_identifiers if r["target_identifier"] == "1382496"]
    assert len(hughes_cl) == 1 and hughes_cl[0]["source_identifier"] == "1548"

    # Verify zero overlap between bridged CL IDs and non-A3 minted CL IDs
    bridged_cl = {r["source_identifier"] for r in landing.fjc_cl_identifiers}
    non_a3_cl = set(landing.non_a3_people_landing.entities["anchor_identifier"].to_pylist())
    assert bridged_cl.isdisjoint(non_a3_cl)
    assert landing.stats["non_a3_people:spine_overlap_held:fjc"] == 29
    assert landing.stats["non_a3_people:spine_overlap_held:bioguide"] == 11
    assert len(non_a3_cl) == 1555
    assert len(landing.non_a3_people_landing.queue) == 0

    # P0-2: ALL 9 intra-CL same-court duplicate pairs (18 IDs) excluded from minting!
    intra_dup_ids = {
        "9683", "9743", "9686", "9917", "9945", "10288",
        "9227", "14435", "9734", "14408", "9674", "9737",
        "9680", "9741", "9342", "10106", "9693", "10123",
    }
    assert intra_dup_ids.isdisjoint(non_a3_cl)

    # P0-1: ALL 29 existing seed-v31 FJC judges (27 USCFC incl. Solomonson + 2 elevated mags) held!
    seed_v31_fjc_29 = {
        "9134", "9668", "9669", "9689", "9690", "9894", "9910", "9912",
        "9946", "9965", "9967", "9977", "10022", "10094", "10102", "10104",
        "10121", "10136", "10144", "10217", "10229", "10283", "14406", "14407",
        "14452", "14455", "14456", "15086", "15355",
    }
    assert seed_v31_fjc_29.isdisjoint(non_a3_cl)

    # P0-1: ALL 8 existing seed-v31 bioguide former Members of Congress held!
    seed_v31_bio_8 = {"9749", "9751", "9758", "9764", "9804", "9809", "9964", "10077"}
    assert seed_v31_bio_8.isdisjoint(non_a3_cl)

    # Historical 18th/19th-c namesakes & father/son NOT falsely suppressed:
    for keep_id in ("10029", "10066", "9823", "9761"):
        assert keep_id in non_a3_cl

    # 3 federal ALJs exact set:
    alj_ids = {
        r["anchor_identifier"]
        for r in bundle.non_a3_people.to_pylist()
        if "federal_alj" in r["judicial_bucket"].split(",")
    }
    assert alj_ids == {"15356", "15389", "16179"}

    # Unmatched FJC hold + elevated judge holds:
    held_by_pair = {
        (q["left_source_system"], q["left_source_identifier"], q["right_source_system"], q["right_source_identifier"]): q
        for q in landing.held_queue
    }
    assert held_by_pair[("courtlistener_person", "9692", None, None)]["category"] == "upstream-hold"
    assert held_by_pair[("courtlistener_person", "15355", "fjc", "7644071")]["category"] == mod.ELEVATED_HOLD_CATEGORY
    assert held_by_pair[("courtlistener_person", "9134", "fjc", "13761791")]["category"] == mod.ELEVATED_HOLD_CATEGORY
    assert held_by_pair[("courtlistener_person", "10102", "fjc", "7001")]["category"] == mod.ELEVATED_HOLD_CATEGORY
    assert held_by_pair[("bioguide", "B000996", "courtlistener_person", "9964")]["category"] == mod.ELEVATED_HOLD_CATEGORY
    assert held_by_pair[("courtlistener_person", "10106", "courtlistener_person", "9342")]["category"] == mod.ELEVATED_HOLD_CATEGORY

    # 5. Independent SQL audit against raw Parquets: ZERO aliases, ZERO state-only judges, ZERO prac/pres/clerk leaks
    con = duckdb.connect(":memory:")
    try:
        con.register("admitted_non_a3", bundle.non_a3_people)
        con.execute(f"CREATE VIEW cp AS SELECT person_id, fjc_id, is_alias_of_id FROM read_parquet('{cl_dir / 'raw/court_people.parquet'}')")
        con.execute(f"CREATE VIEW pos AS SELECT person_id, court_id, position_type, organization_name FROM read_parquet('{cl_dir / 'raw/court_people_positions.parquet'}')")
        con.execute(f"CREATE VIEW cc AS SELECT court_id, jurisdiction FROM read_parquet('{cl_dir / 'raw/court_courts.parquet'}')")

        assert con.execute("""
SELECT COUNT(*) FROM admitted_non_a3 a
JOIN cp ON a.anchor_identifier = trim(cp.person_id)
WHERE cp.is_alias_of_id IS NOT NULL AND trim(cp.is_alias_of_id) <> ''
""").fetchone()[0] == 0

        assert con.execute("""
SELECT COUNT(*) FROM admitted_non_a3 a
JOIN cp ON a.anchor_identifier = trim(cp.person_id)
WHERE cp.fjc_id IS NOT NULL AND trim(cp.fjc_id) <> ''
""").fetchone()[0] == 0

        assert con.execute("""
SELECT COUNT(DISTINCT a.anchor_identifier) FROM admitted_non_a3 a
JOIN pos ON a.anchor_identifier = trim(pos.person_id)
JOIN cc ON trim(pos.court_id) = trim(cc.court_id)
WHERE trim(COALESCE(cc.jurisdiction, '')) IN ('F', 'FD')
  AND trim(COALESCE(pos.position_type, '')) IN ('jud', 'c-jud', 'ret-senior-jud', 'jus', 'ret-jus', 'c-jus', 'ass-jus')
""").fetchone()[0] == 0

        assert con.execute("""
SELECT COUNT(*) FROM admitted_non_a3 a
WHERE NOT EXISTS (
  SELECT 1 FROM pos
  LEFT JOIN cc ON trim(pos.court_id) = trim(cc.court_id)
  WHERE trim(pos.person_id) = a.anchor_identifier
    AND (
      (trim(COALESCE(cc.jurisdiction, '')) IN ('FD', 'F') AND trim(COALESCE(pos.position_type, '')) IN ('mag', 'c-mag'))
      OR (trim(COALESCE(cc.jurisdiction, '')) IN ('FB', 'FBP') AND trim(COALESCE(pos.position_type, '')) IN ('jud', 'c-jud', 'ret-senior-jud', 'act-jud'))
      OR (trim(COALESCE(cc.jurisdiction, '')) = 'FS'
          AND trim(COALESCE(pos.court_id, '')) NOT IN ('olc', 'fisc')
          AND trim(COALESCE(pos.position_type, '')) IN ('jud', 'c-jud', 'ret-senior-jud', 'spec-tr-jud', 'c-spec-tr-jud'))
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
""").fetchone()[0] == 0
    finally:
        con.close()
