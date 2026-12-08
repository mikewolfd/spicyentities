"""Unit and live pinned-bundle verification tests for Civilian Senate Nominations (Wave 3, ss-uwj0)."""

from __future__ import annotations

import importlib
import json
import os
import re
import urllib.request
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from refspec.spicyentities import SenateNominationIdKey

from spicyentities import precision
from spicyentities.acquisitions import nominations as mod
from spicyentities.acquisitions.manifest import USER_AGENT, sha256_bytes, sha256_file
from spicyentities.bundles import BundleFile, Pins, load_pins
from spicyentities.guards import (
    METHOD_VERSION_PATTERN,
    PERSON_PRIMARY_ROLES,
    relationship_id,
    relationship_key,
)
from spicyentities.landing_people import (
    ENTITY_NAMES_SCHEMA,
    IDENTIFIERS_SCHEMA,
    LABELS_SCHEMA,
    PEOPLE_SCHEMA,
    materialize_people_bulk,
)
from spicyentities.paths import REPO_ROOT
from spicyentities.rulings import PUBLIC_FEDERAL_RECORDS


def _write_parquet(path: Path, rows: list[dict[str, Any]], schema: pa.Schema) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    cols = {f.name: pa.array([r.get(f.name) for r in rows], type=f.type) for f in schema}
    pq.write_table(pa.table(cols, schema=schema), path, compression="zstd")


RAW_NOMINATIONS_SCHEMA = pa.schema([
    ("nomination_id", pa.string()),
    ("citation", pa.string()),
    ("congress", pa.int64()),
    ("number", pa.int64()),
    ("part_number", pa.int64()),
    ("description", pa.string()),
    ("organization", pa.string()),
    ("received_date", pa.date32()),
    ("is_civilian", pa.bool_()),
    ("is_military", pa.bool_()),
    ("latest_action_date", pa.date32()),
    ("latest_action_text", pa.string()),
    ("update_date", pa.string()),
    ("committees_json", pa.string()),
    ("hearings_json", pa.string()),
    ("source_revision_sha256", pa.string()),
    ("list_update_date", pa.string()),
    ("detail_update_date", pa.string()),
    ("detail_read", pa.bool_()),
])


def _nom_row(
    nomination_id: str,
    *,
    congress: int,
    number: int,
    part_number: int | None = None,
    description: str | None = "",
    organization: str | None = "Department of State",
    received_date: date | None = date(2023, 5, 1),
    is_civilian: bool | None = True,
    is_military: bool | None = False,
    latest_action_date: date | None = date(2023, 9, 15),
    latest_action_text: str | None = "Confirmed by the Senate by Voice Vote.",
    update_date: str | None = "2023-09-16T00:00:00Z",
    source_revision_sha256: str | None = "aaa",
    list_update_date: str | None = "2023-09-16T00:00:00Z",
    detail_update_date: str | None = "2023-09-16T00:00:00Z",
) -> dict[str, Any]:
    return {
        "nomination_id": nomination_id,
        "citation": f"PN{number}",
        "congress": congress,
        "number": number,
        "part_number": part_number,
        "description": description,
        "organization": organization,
        "received_date": received_date,
        "is_civilian": is_civilian,
        "is_military": is_military,
        "latest_action_date": latest_action_date,
        "latest_action_text": latest_action_text,
        "update_date": update_date,
        "committees_json": "[]",
        "hearings_json": "[]",
        "source_revision_sha256": source_revision_sha256,
        "list_update_date": list_update_date,
        "detail_update_date": detail_update_date,
        "detail_read": True,
    }


def _build_synthetic_workspace(root: Path) -> tuple[Path, Path]:
    """Build a synthetic acquisitions root with NOMINATIONS/raw + sibling CL-SCDB, P1, P3, GOV-B, WIT-S1."""
    bundles_root = root / "acquisitions"
    nom_raw = bundles_root / "NOMINATIONS" / "raw"

    # 1. Synthetic sibling P3/bundle/entity_identifiers.parquet (live FJC spine filter)
    _write_parquet(
        bundles_root / "P3" / "bundle" / "entity_identifiers.parquet",
        [
            {"source_system": "fjc", "source_identifier": "1390001", "label_en": "Elena Vance"},
            {"source_system": "fjc", "source_identifier": "1390002", "label_en": "Ricardo H. Hinojosa"},
            {"source_system": "fjc", "source_identifier": "6986", "label_en": "Elaine D. Kaplan"},
            {"source_system": "fjc", "source_identifier": "1399999", "label_en": "Daniel Anderl Judge"},
        ],
        pa.schema([
            ("source_system", pa.string()),
            ("source_identifier", pa.string()),
            ("label_en", pa.string()),
        ]),
    )

    # 2. Synthetic sibling CL-SCDB/raw/fjc_judges.parquet + fjc_appointments.parquet + out/non_a3_people.parquet
    _write_parquet(
        bundles_root / "CL-SCDB" / "raw" / "fjc_judges.parquet",
        [
            {
                "nid": "1390001",
                "first_name": "Elena",
                "middle_name_raw": "M.",
                "last_name": "Vance",
                "suffix_raw": "",
                "birth_year_raw": "1972",
                "death_year_raw": "",
            },
            {
                "nid": "1390002",
                "first_name": "Ricardo",
                "middle_name_raw": "H.",
                "last_name": "Hinojosa",
                "suffix_raw": "",
                "birth_year_raw": "1950",
                "death_year_raw": "",
            },
            {
                "nid": "1399999",
                "first_name": "Daniel",
                "middle_name_raw": "A.",
                "last_name": "Judge",
                "suffix_raw": "",
                "birth_year_raw": "1968",
                "death_year_raw": "",
            },
            # Post-2023 judge NOT in P3: must NOT be linked into spine!
            {
                "nid": "99999999",
                "first_name": "Future",
                "middle_name_raw": "Q.",
                "last_name": "Nominee",
                "suffix_raw": "",
                "birth_year_raw": "1980",
                "death_year_raw": "",
            },
        ],
        pa.schema([
            ("nid", pa.string()),
            ("first_name", pa.string()),
            ("middle_name_raw", pa.string()),
            ("last_name", pa.string()),
            ("suffix_raw", pa.string()),
            ("birth_year_raw", pa.string()),
            ("death_year_raw", pa.string()),
        ]),
    )
    _write_parquet(
        bundles_root / "CL-SCDB" / "raw" / "fjc_courts.parquet",
        [
            {"court_label_id": "c_dc", "court_name_raw": "U.S. District Court for the District of Columbia"},
            {"court_label_id": "c_tx", "court_name_raw": "U.S. District Court for the Southern District of Texas"},
            {"court_label_id": "c_nj", "court_name_raw": "U.S. District Court for the District of New Jersey"},
            {"court_label_id": "c_de", "court_name_raw": "U.S. District Court for the District of Delaware"},
        ],
        pa.schema([
            ("court_label_id", pa.string()),
            ("court_name_raw", pa.string()),
        ]),
    )
    _write_parquet(
        bundles_root / "CL-SCDB" / "raw" / "fjc_appointments.parquet",
        [
            {
                "nid": "1390001",
                "court_label_id": "c_dc",
                "nomination_date": date(2022, 4, 10),
                "confirmation_date": date(2022, 9, 12),
                "recess_appointment_date": None,
                "commission_date": date(2022, 9, 14),
            },
            {
                "nid": "1390002",
                "court_label_id": "c_tx",
                "nomination_date": date(1983, 4, 6),
                "confirmation_date": date(1983, 5, 4),
                "recess_appointment_date": None,
                "commission_date": date(1983, 5, 5),
            },
            {
                "nid": "1399999",
                "court_label_id": "c_nj",
                "nomination_date": date(2021, 3, 1),
                "confirmation_date": date(2021, 6, 15),
                "recess_appointment_date": None,
                "commission_date": date(2021, 6, 16),
            },
            {
                "nid": "99999999",
                "court_label_id": "c_de",
                "nomination_date": date(2024, 6, 1),
                "confirmation_date": date(2024, 11, 15),
                "recess_appointment_date": None,
                "commission_date": date(2024, 11, 18),
            },
        ],
        pa.schema([
            ("nid", pa.string()),
            ("court_label_id", pa.string()),
            ("nomination_date", pa.date32()),
            ("confirmation_date", pa.date32()),
            ("recess_appointment_date", pa.date32()),
            ("commission_date", pa.date32()),
        ]),
    )
    _write_parquet(
        bundles_root / "CL-SCDB" / "out" / "non_a3_people.parquet",
        [
            {
                "anchor_identifier": "9717",
                "canonical_name": "Maurice B. Foley",
                "birth_year": 1960,
                "min_start_year": 1995,
                "qualifying_courts": "tax",
                "judicial_bucket": "tax_court",
            },
            {
                "anchor_identifier": "9053",
                "canonical_name": "Steve Kim",
                "birth_year": 1969,
                "min_start_year": 2015,
                "qualifying_courts": "cacd",
                "judicial_bucket": "magistrate_judge",
            },
        ],
        pa.schema([
            ("anchor_identifier", pa.string()),
            ("canonical_name", pa.string()),
            ("birth_year", pa.int64()),
            ("min_start_year", pa.int64()),
            ("qualifying_courts", pa.string()),
            ("judicial_bucket", pa.string()),
        ]),
    )

    # 3. Synthetic sibling P1/bundle/people.parquet (Bioguide legislators)
    _write_parquet(
        bundles_root / "P1" / "bundle" / "people.parquet",
        [
            {
                "source_identifier": "B001268",
                "name_first": "Scott",
                "name_middle": None,
                "name_last": "Brown",
                "name_suffix": None,
                "name_nickname": None,
                "name_official_full": "Scott P. Brown",
                "birth_date": "1959-09-12",
                "first_term_start": "2010-02-04",
                "latest_term_end": "2013-01-03",
                "latest_term_state": "MA",
            },
            {
                "source_identifier": "D000607",
                "name_first": "Joe",
                "name_middle": None,
                "name_last": "Donnelly",
                "name_suffix": None,
                "name_nickname": "Joe",
                "name_official_full": "Joe Donnelly",
                "birth_date": "1955-09-29",
                "first_term_start": "2007-01-03",
                "latest_term_end": "2019-01-03",
                "latest_term_state": "IN",
            },
            {
                "source_identifier": "L000551",
                "name_first": "Barbara",
                "name_middle": None,
                "name_last": "Lee",
                "name_suffix": None,
                "name_nickname": None,
                "name_official_full": "Barbara Lee",
                "birth_date": "1946-07-16",
                "first_term_start": "1998-04-07",
                "latest_term_end": "2025-01-03",
                "latest_term_state": "CA",
            },
        ],
        pa.schema([
            ("source_identifier", pa.string()),
            ("name_first", pa.string()),
            ("name_middle", pa.string()),
            ("name_last", pa.string()),
            ("name_suffix", pa.string()),
            ("name_nickname", pa.string()),
            ("name_official_full", pa.string()),
            ("birth_date", pa.string()),
            ("first_term_start", pa.string()),
            ("latest_term_end", pa.string()),
            ("latest_term_state", pa.string()),
        ]),
    )

    # 4. Synthetic sibling GOV-B/bundle/courts/court_entities.parquet
    _write_parquet(
        bundles_root / "GOV-B" / "bundle" / "courts" / "court_entities.parquet",
        [
            {"source_identifier": "dcd", "canonical_name": "District Court, District of Columbia", "court_type": "district"},
            {"source_identifier": "txsd", "canonical_name": "District Court, S.D. Texas", "court_type": "district"},
            {"source_identifier": "njd", "canonical_name": "District Court, D. New Jersey", "court_type": "district"},
            {"source_identifier": "ded", "canonical_name": "District Court, D. Delaware", "court_type": "district"},
            {"source_identifier": "cacd", "canonical_name": "District Court, C.D. California", "court_type": "district"},
            {"source_identifier": "tax", "canonical_name": "United States Tax Court", "court_type": "special"},
            {"source_identifier": "uscfc", "canonical_name": "United States Court of Federal Claims", "court_type": "special"},
            {"source_identifier": "scotus", "canonical_name": "Supreme Court of the United States", "court_type": "supreme"},
        ],
        pa.schema([
            ("source_identifier", pa.string()),
            ("canonical_name", pa.string()),
            ("court_type", pa.string()),
        ]),
    )

    # 5. Synthetic sibling WIT-S1/raw/person_identity_decisions.parquet (lda_lobbyist witness overlap)
    _write_parquet(
        bundles_root / "WIT-S1" / "raw" / "person_identity_decisions.parquet",
        [
            {
                "decision": "accepted",
                "external_native_id": "lda_lobbyist:10042",
                "stated_name": "Alex Morgan",
            },
        ],
        pa.schema([
            ("decision", pa.string()),
            ("external_native_id", pa.string()),
            ("stated_name", pa.string()),
        ]),
    )

    # 6. Synthetic NOMINATIONS/raw/nominations.parquet covering every branch, filter, guard, and edge case
    rows = [
        # Duplicate nomination_id: stale older revision vs newer revision (must keep newer confirmed row)
        _nom_row(
            "118-pn-483",
            congress=118,
            number=483,
            description="Nisha Desai Biswal, of Virginia, to be Deputy Chief Executive Officer of the United States International Development Finance Corporation. (New Position)",
            organization="United States International Development Finance Corporation",
            received_date=date(2023, 3, 21),
            is_civilian=None,
            is_military=None,
            latest_action_date=date(2023, 3, 21),
            latest_action_text="Received in the Senate and referred to the Committee on Foreign Relations.",
            update_date="2023-03-22T00:00:00Z",
            source_revision_sha256="old",
        ),
        _nom_row(
            "118-pn-483",
            congress=118,
            number=483,
            description="Nisha Desai Biswal, of Virginia, to be Deputy Chief Executive Officer of the United States International Development Finance Corporation. (New Position)",
            organization="United States International Development Finance Corporation",
            received_date=date(2023, 3, 21),
            is_civilian=None,  # Both flags NULL -> must be KEPT by exact single-named filter!
            is_military=None,
            latest_action_date=date(2023, 7, 27),
            latest_action_text="Confirmed by the Senate by Voice Vote.",
            update_date="2023-07-28T00:00:00Z",
            source_revision_sha256="new",
        ),
        # Earlier nomination for Nisha Desai Biswal -> clusters with 118-pn-483, anchored on 113-pn-697!
        _nom_row(
            "113-pn-697",
            congress=113,
            number=697,
            description="Nisha Desai Biswal, of the District of Columbia, to be Assistant Secretary of State for South Asian Affairs, vice Robert O. Blake, Jr.",
            organization="Department of State",
            received_date=date(2013, 7, 19),
            latest_action_date=date(2013, 10, 16),
            latest_action_text="Confirmed by the Senate by Voice Vote.",
        ),
        # Dropped: military bulk
        _nom_row(
            "118-pn-900",
            congress=118,
            number=900,
            description="The following named officers for appointment in the United States Army.",
            organization="Army",
            is_civilian=False,
            is_military=True,
        ),
        # Dropped: civilian empty description
        _nom_row(
            "118-pn-901",
            congress=118,
            number=901,
            description="   ",
            organization="Foreign Service",
            is_civilian=True,
            is_military=False,
        ),
        # Dropped: civilian bulk header
        _nom_row(
            "108-pn-270",
            congress=108,
            number=270,
            description="The following-named Career Members of the Foreign Service of the Department of State to be Consular Officers.",
            organization="Foreign Service",
            is_civilian=True,
            is_military=False,
        ),
        # Grammar misfit: invalid nomination_id (should be held cleanly in held_candidates)
        _nom_row(
            "BAD-ID-99",
            congress=118,
            number=99,
            description="Jane Doe, of Virginia, to be an Assistant Secretary of Energy.",
            organization="Department of Energy",
        ),
        # FJC exact date match -> courtlistener_court:dcd + confirmed
        _nom_row(
            "117-pn-1900",
            congress=117,
            number=1900,
            description="Elena M. Vance, of the District of Columbia, to be United States District Judge for the District of Columbia, vice Ketanji Brown Jackson, elevated.",
            organization="The Judiciary",
            received_date=date(2022, 4, 10),
            latest_action_date=date(2022, 9, 12),
            latest_action_text="Confirmed by the Senate by Yea-Nay Vote. 55 - 42.",
        ),
        # FJC USSC nonjudicial seat match -> Department/Agency USSC
        _nom_row(
            "110-pn-1113",
            congress=110,
            number=1113,
            description="Ricardo H. Hinojosa, of Texas, to be a Member of the United States Sentencing Commission for a term expiring October 31, 2013. (Reappointment)",
            organization="United States Sentencing Commission",
            received_date=date(2007, 12, 6),
            latest_action_date=date(2008, 11, 20),
            latest_action_text="Confirmed by the Senate by Voice Vote.",
        ),
        # FJC P3-only USCFC judge match (6986 Elaine D. Kaplan)
        _nom_row(
            "113-pn-202",
            congress=113,
            number=202,
            description="Elaine D. Kaplan, of the District of Columbia, to be a Judge of the United States Court of Federal Claims for a term of fifteen years, vice Christine Odell Cook Miller, retired.",
            organization="The Judiciary",
            received_date=date(2013, 3, 19),
            latest_action_date=date(2013, 9, 17),
            latest_action_text="Confirmed by the Senate by Yea-Nay Vote. 64 - 35.",
        ),
        # FJC Daniel Anderl protected judge (tested with person_audience_by_key='internal_evidence_only')
        _nom_row(
            "117-pn-200",
            congress=117,
            number=200,
            description="Daniel A. Judge, of New Jersey, to be United States District Judge for the District of New Jersey.",
            organization="The Judiciary",
            received_date=date(2021, 3, 1),
            latest_action_date=date(2021, 6, 15),
            latest_action_text="Confirmed by the Senate by Voice Vote.",
        ),
        # Non-P3 FJC judge (99999999): must NOT link to FJC, becomes executive_official instead of dangling!
        _nom_row(
            "118-pn-1700",
            congress=118,
            number=1700,
            description="Future Q. Nominee, of Delaware, to be United States District Judge for the District of Delaware.",
            organization="The Judiciary",
            received_date=date(2024, 6, 1),
            latest_action_date=date(2024, 11, 15),
            latest_action_text="Confirmed by the Senate by Voice Vote.",
        ),
        # Non-A3 Tax Court judge match (9717 Maurice B. Foley)
        _nom_row(
            "111-pn-2379",
            congress=111,
            number=2379,
            description="Maurice B. Foley, of Maryland, to be a Judge of the United States Tax Court for a term of fifteen years. (Reappointment)",
            organization="United States Tax Court",
            received_date=date(2010, 12, 6),
            latest_action_date=date(2010, 12, 22),
            latest_action_text="Returned to the President due to sine die adjournment.",  # NOT confirmed -> 0 edges!
        ),
        _nom_row(
            "112-pn-58",
            congress=112,
            number=58,
            description="Maurice B. Foley, of Maryland, to be a Judge of the United States Tax Court for a term of fifteen years. (Reappointment)",
            organization="United States Tax Court",
            received_date=date(2011, 1, 5),
            latest_action_date=date(2011, 10, 13),
            latest_action_text="Confirmed by the Senate by Voice Vote.",
        ),
        # Non-A3 Magistrate judge nominated to same district court (9053 Steve Kim, cacd)
        _nom_row(
            "116-pn-1300",
            congress=116,
            number=1300,
            description="Steve Kim, of California, to be United States District Judge for the Central District of California.",
            organization="The Judiciary",
            received_date=date(2019, 11, 21),
            latest_action_date=date(2020, 1, 3),
            latest_action_text="Returned to the President.",
        ),
        # Bioguide cross-state middle match (Scott P. Brown MA -> NH)
        _nom_row(
            "115-pn-349",
            congress=115,
            number=349,
            description="Scott P. Brown, of New Hampshire, to be Ambassador Extraordinary and Plenipotentiary of the United States of America to New Zealand, and to serve concurrently and without additional compensation as Ambassador Extraordinary and Plenipotentiary of the United States of America to the Independent State of Samoa.",
            organization="Department of State",
            received_date=date(2017, 4, 25),
            latest_action_date=date(2017, 6, 8),
            latest_action_text="Confirmed by the Senate by Yea-Nay Vote. 94 - 4.",
        ),
        # Bioguide same-state variant match (Joseph Donnelly -> Joe Donnelly, IN)
        _nom_row(
            "117-pn-1252",
            congress=117,
            number=1252,
            description="Joseph Donnelly, of Indiana, to be Ambassador Extraordinary and Plenipotentiary of the United States of America to the Holy See.",
            organization="Department of State",
            received_date=date(2021, 10, 19),
            latest_action_date=date(2022, 1, 20),
            latest_action_text="Confirmed by the Senate by Voice Vote.",
        ),
        # Bioguide same-state exact match (Barbara Lee, CA) + Tillerson-style motion-tabled confirmation
        _nom_row(
            "114-pn-828",
            congress=114,
            number=828,
            description="Barbara Lee, of California, to be a Representative of the United States of America to the Seventieth Session of the General Assembly of the United Nations.",
            organization="United Nations",
            received_date=date(2015, 9, 10),
            latest_action_date=date(2015, 9, 17),
            latest_action_text="Upon reconsideration, confirmed by the Senate by Voice Vote.",
        ),
        # Father / son cross-org suffix-asymmetry trap: MUST STAY SEPARATE!
        _nom_row(
            "109-pn-100",
            congress=109,
            number=100,
            description="Robert M. Duncan, of Kentucky, to be a Member of the Board of Directors of the Tennessee Valley Authority.",
            organization="Tennessee Valley Authority",
            received_date=date(2005, 6, 1),
            latest_action_date=date(2005, 11, 10),
            latest_action_text="Confirmed by the Senate by Voice Vote.",
        ),
        _nom_row(
            "115-pn-863",
            congress=115,
            number=863,
            description="Robert M. Duncan, Jr., of Kentucky, to be United States Attorney for the Eastern District of Kentucky for the term of four years.",
            organization="Department of Justice",
            received_date=date(2017, 8, 3),
            latest_action_date=date(2017, 11, 9),
            latest_action_text="Confirmed by the Senate by Voice Vote.",
        ),
        # Mega-department concurrent-confirmed trap: MUST STAY SEPARATE!
        _nom_row(
            "119-pn-12-20",
            congress=119,
            number=12,
            part_number=20,
            description="Ronald Douglas Johnson, of Florida, to be Ambassador Extraordinary and Plenipotentiary of the United States of America to the United Mexican States.",
            organization="Department of State",
            received_date=date(2025, 1, 20),
            latest_action_date=date(2025, 4, 9),
            latest_action_text="Confirmed by the Senate by Yea-Nay Vote. 49 - 46.",
        ),
        _nom_row(
            "119-pn-200",
            congress=119,
            number=200,
            description="Ronald Johnson, of Massachusetts, to be Ambassador Extraordinary and Plenipotentiary of the United States of America to Bosnia and Herzegovina.",
            organization="Department of State",
            received_date=date(2025, 5, 1),
            latest_action_date=date(2025, 6, 1),
            latest_action_text="Received in the Senate and referred to the Committee on Foreign Relations.",
        ),
        # Transitive anti-chaining trap: A (middle=A) ~ B (no middle) ~ C (middle=Z) in same state & org -> MUST NOT chain A+C!
        _nom_row(
            "112-pn-501",
            congress=112,
            number=501,
            description="Chris A. Carter, of Virginia, to be an Assistant Secretary of Commerce.",
            organization="Department of Commerce",
            received_date=date(2011, 5, 1),
            latest_action_date=date(2011, 9, 1),
            latest_action_text="Confirmed by the Senate by Voice Vote.",
        ),
        _nom_row(
            "112-pn-502",
            congress=112,
            number=502,
            description="Chris Carter, of Virginia, to be an Assistant Secretary of Commerce.",
            organization="Department of Commerce",
            received_date=date(2011, 6, 1),
            latest_action_date=date(2011, 10, 1),
            latest_action_text="Withdrawn by the President.",
        ),
        _nom_row(
            "112-pn-503",
            congress=112,
            number=503,
            description="Chris Z. Carter, of Virginia, to be an Assistant Secretary of Commerce.",
            organization="Department of Commerce",
            received_date=date(2011, 7, 1),
            latest_action_date=date(2011, 11, 1),
            latest_action_text="Confirmed by the Senate by Voice Vote.",
        ),
        # Uncorroborated same (first, last): different state, different org, no full middle -> MUST STAY SEPARATE!
        _nom_row(
            "114-pn-300",
            congress=114,
            number=300,
            description="Jordan Smith, of Oregon, to be a Member of the Postal Rate Commission.",
            organization="Postal Rate Commission",  # 1:1 renamed -> postal-regulatory-commission!
            received_date=date(2015, 2, 1),
            latest_action_date=date(2015, 6, 1),
            latest_action_text="Confirmed by the Senate by Voice Vote.",
        ),
        _nom_row(
            "114-pn-301",
            congress=114,
            number=301,
            description="Jordan Smith, of Maine, to be a Member of the Board of Directors of the Corporation for Public Broadcasting.",
            organization="Corporation for Public Broadcasting",  # Unresolved -> org_mention!
            received_date=date(2015, 3, 1),
            latest_action_date=date(2015, 7, 1),
            latest_action_text="Confirmed by the Senate by Voice Vote.",
        ),
        # Witness overlap (Alex Morgan == lda_lobbyist:10042): held in held_candidates AND minted as executive_official!
        _nom_row(
            "118-pn-555",
            congress=118,
            number=555,
            description="Alex Morgan, of Colorado, to be an Assistant Secretary of Transportation.",
            organization="Department of Transportation",
            received_date=date(2023, 4, 1),
            latest_action_date=date(2023, 8, 1),
            latest_action_text="Confirmed by the Senate by Voice Vote.",
        ),
    ]
    _write_parquet(nom_raw / "nominations.parquet", rows, RAW_NOMINATIONS_SCHEMA)
    return bundles_root, bundles_root / "NOMINATIONS"


# --- 1. Static hygiene, import safety, and constants ----------------------------------------------


def test_zero_hardcoded_developer_paths_and_zero_import_io(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("Unexpected network call during module import")

    monkeypatch.setattr(urllib.request, "urlopen", boom)
    reloaded = importlib.reload(mod)
    assert reloaded.USER_AGENT == "spicyentities-acquire/1.0"
    assert USER_AGENT == "spicyentities-acquire/1.0"

    src_path = REPO_ROOT / "src" / "spicyentities" / "acquisitions" / "nominations.py"
    text = src_path.read_text(encoding="utf-8")
    for pat in (r"/Use" + r"rs/", r"/home/", r"/private/tmp/", r"\.\./artifacts/"):
        assert re.search(pat, text) is None, f"Forbidden hardcoded path pattern {pat!r} found in nominations.py"


def test_method_versions_and_role_contracts() -> None:
    assert mod.EXEC_OFFICIAL_ROLE in PERSON_PRIMARY_ROLES
    for method in (
        mod.NOM_INTRA_METHOD,
        mod.NOM_FJC_METHOD,
        mod.NOM_BIO_METHOD,
        mod.NOM_NON_A3_METHOD,
        mod.NOM_PEOPLE_METHOD,
        mod.NOM_APPOINTED_METHOD,
    ):
        assert re.match(METHOD_VERSION_PATTERN, method), f"Invalid method_version: {method!r}"


# --- 2. Grammar, NOM_RE parsing, confirmation detection, and office resolution --------------------


@pytest.mark.parametrize(
    ("raw_id", "expected"),
    [
        ("118-pn-483", "118-pn-483"),
        ("119-pn-12-44", "119-pn-12-44"),
        (" 108-pn-1 ", None),
        ("0-pn-1", None),
        ("118-pn-0", None),
        ("118-PN-483", None),
        ("118-pn-12-0", None),
        ("not-a-nomination", None),
        ("", None),
    ],
)
def test_validate_senate_nomination_id(raw_id: str, expected: str | None) -> None:
    val, err = mod.validate_senate_nomination_id(raw_id)
    assert val == expected
    if expected is None:
        assert err is not None
    else:
        assert err is None
        assert SenateNominationIdKey.parse(val) is not None


def test_nom_re_parses_all_congress_gov_variants() -> None:
    cases = [
        (
            "John G. Roberts, Jr., of Maryland, to be Chief Justice of the United States, vice William H. Rehnquist, deceased.",
            "John G. Roberts, Jr.",
            "MD",
            "Chief Justice of the United States",
            "William H. Rehnquist, deceased",
        ),
        (
            "  Jane Q. Public, of California a Career Member of the Senior Foreign Service, Class of Minister-Counselor, to be Ambassador to Spain. ",
            "Jane Q. Public",
            "CA",
            "Ambassador to Spain",
            None,
        ),
        (
            "Samuel W. Bodman, of Massachusetts, for the personal rank of Ambassador during his tenure of service as Special Envoy.",
            "Samuel W. Bodman",
            "MA",
            "for the personal rank of Ambassador during his tenure of service as Special Envoy",
            None,
        ),
        (
            "Admiral Harold W. Gehman, Jr., United States Navy, Retired, to be a Member of the Defense Base Closure and Realignment Commission.",
            "Admiral Harold W. Gehman, Jr.",
            "",
            "a Member of the Defense Base Closure and Realignment Commission",
            None,
        ),
        (
            "Scott P. Brown, of New Hampshire, to serve concurrently and without additional compensation as Ambassador to Samoa, vice Mark Gilbert.",
            "Scott P. Brown",
            "NH",
            "Ambassador to Samoa",
            "Mark Gilbert",
        ),
        (
            "Captian Samuel T. DeBow, Jr., NOAA, for appointment to the grade of Rear Admiral (lower half).",
            "Captian Samuel T. DeBow, Jr.",
            "",
            "for appointment to the grade of Rear Admiral (lower half)",
            None,
        ),
        (
            "Barbara Lee, of California, as an Alternate Representative of the United States to the UN,vice Jane Smith.",
            "Barbara Lee",
            "CA",
            "an Alternate Representative of the United States to the UN",
            "Jane Smith",
        ),
    ]
    for desc, exp_name, exp_state, exp_role_prefix, exp_vice in cases:
        parsed = mod.parse_nomination_description(desc)
        assert parsed is not None, f"Failed to parse: {desc!r}"
        assert parsed.nominee_name_raw == exp_name
        assert parsed.state_abbr == exp_state
        assert parsed.role_text.startswith(exp_role_prefix)
        assert parsed.vice_predecessor_raw == exp_vice


@pytest.mark.parametrize(
    ("action_text", "expected"),
    [
        ("Confirmed by the Senate by Voice Vote.", True),
        ("Confirmed by the Senate by Yea-Nay Vote. 55 - 42. Record Vote Number: 210.", True),
        ("Upon reconsideration, confirmed by the Senate by Yea-Nay Vote. 50 - 49.", True),
        (
            "Motion by Senator McConnell to reconsider the vote by which Rex. W. Tillerson, of Texas, was confirmed as Secretary of State (Record Vote No. 36) tabled in Senate by Unanimous Consent.",
            True,
        ),
        ("Received in the Senate and referred to the Committee on Foreign Relations.", False),
        ("Senate received message of withdrawal of nomination from President.", False),
        ("Returned to the President under the provisions of Senate Rule XXXI, paragraph 6 of the Standing Rules of the Senate.", False),
        ("Cloture on the nomination invoked in Senate by Yea-Nay Vote. 52 - 47.", False),
        ("Committee on the Judiciary. Ordered to be reported favorably.", False),
        (None, False),
        ("", False),
    ],
)
def test_is_confirmed_action(action_text: str | None, expected: bool) -> None:
    assert mod.is_confirmed_nomination(action_text) is expected


def test_office_resolver_courts_renames_and_fallback(tmp_path: Path) -> None:
    bundles_root, _ = _build_synthetic_workspace(tmp_path)
    resolver = mod.build_office_resolver(courts_path=bundles_root / "GOV-B" / "bundle" / "courts" / "court_entities.parquet")

    # District of Columbia federal district judge -> courtlistener_court:dcd
    sys_dcd, id_dcd, _ = resolver.resolve("The Judiciary", "United States District Judge for the District of Columbia")
    assert (sys_dcd, id_dcd) == ("courtlistener_court", "dcd")

    # United States Tax Court -> courtlistener_court:tax
    sys_tax, id_tax, _ = resolver.resolve("United States Tax Court", "a Judge of the United States Tax Court")
    assert (sys_tax, id_tax) == ("courtlistener_court", "tax")

    # 1:1 renamed agency (Postal Rate Commission -> postal-regulatory-commission)
    sys_prc, id_prc, _ = resolver.resolve("Postal Rate Commission", "a Member of the Postal Rate Commission")
    assert (sys_prc, id_prc) == ("federal_agencies", "postal-regulatory-commission")

    # Unresolved board -> org_mention fallback
    sys_cpb, id_cpb, mention_text = resolver.resolve(
        "Corporation for Public Broadcasting",
        "a Member of the Board of Directors of the Corporation for Public Broadcasting",
    )
    assert sys_cpb == "org_mention"
    assert id_cpb.startswith(f"{mod.APPOINTED_TO_MENTION_FAMILY}:")
    assert mention_text == "Corporation for Public Broadcasting"


# --- 3. Full synthetic end-to-end build, landing, BulkRows, guards, and determinism ---------------


def test_synthetic_end_to_end_pipeline_and_determinism(tmp_path: Path) -> None:
    bundles_root, nom_dir = _build_synthetic_workspace(tmp_path)
    out_a = nom_dir / "out"
    receipts_a = nom_dir / "RECEIPTS.json"

    summary_a = mod.build_nominations_bundle(
        nom_dir / "raw",
        out_a,
        bundles_root=bundles_root,
        receipts_path=receipts_a,
        verify_pin=False,
        generated_at="2026-12-08T10:50:00Z",
    )

    counts = summary_a["counts"]
    assert counts["raw_rows"] == 28
    assert counts["dedup_rows"] == 27
    assert counts["military_dropped"] == 1
    assert counts["civilian_empty_desc_dropped"] == 1
    assert counts["civilian_bulk_header_dropped"] == 1
    assert counts["grammar_misfits"] == 1
    assert counts["civilian_single_named_parsed"] == 23

    # Determinism across fresh rebuild with identical timestamp & layout
    rebuild_dir = tmp_path / "rebuild_nom"
    out_b = rebuild_dir / "out"
    receipts_b = rebuild_dir / "RECEIPTS.json"
    (rebuild_dir / "raw").mkdir(parents=True, exist_ok=True)
    (rebuild_dir / "raw" / "nominations.parquet").write_bytes((nom_dir / "raw" / "nominations.parquet").read_bytes())
    mod.build_nominations_bundle(
        rebuild_dir / "raw",
        out_b,
        bundles_root=bundles_root,
        receipts_path=receipts_b,
        verify_pin=False,
        generated_at="2026-12-08T10:50:00Z",
    )
    for fname in mod.OUTPUT_FILENAMES.values():
        assert sha256_file(out_a / fname) == sha256_file(out_b / fname), f"Non-deterministic {fname}"
    assert sha256_file(receipts_a) == sha256_file(receipts_b)

    bundle = mod.load_nominations_bundle(nom_dir, verify_receipts=True)

    # Check Nisha Desai Biswal (is_civilian=NULL, is_military=NULL) survived AND clustered under 113-pn-697
    parsed_by_id = {r["nomination_id"]: r for r in bundle.parsed_nominations.to_pylist()}
    assert "118-pn-483" in parsed_by_id
    assert parsed_by_id["118-pn-483"]["is_confirmed"] is True
    assert parsed_by_id["118-pn-483"]["cluster_anchor_nomination_id"] == "113-pn-697"
    assert parsed_by_id["113-pn-697"]["vice_predecessor_raw"] == "Robert O. Blake, Jr"

    # Check father/son Robert M. Duncan vs Jr. stayed separate
    assert parsed_by_id["109-pn-100"]["cluster_anchor_nomination_id"] == "109-pn-100"
    assert parsed_by_id["115-pn-863"]["cluster_anchor_nomination_id"] == "115-pn-863"

    # Check mega-department concurrent-confirmed Ronald Douglas Johnson (FL) vs Ronald Johnson (MA) stayed separate
    assert parsed_by_id["119-pn-12-20"]["cluster_anchor_nomination_id"] == "119-pn-12-20"
    assert parsed_by_id["119-pn-200"]["cluster_anchor_nomination_id"] == "119-pn-200"

    # Check transitive anti-chaining guard prevented Chris A. Carter + Chris Z. Carter from merging!
    assert parsed_by_id["112-pn-501"]["cluster_anchor_nomination_id"] != parsed_by_id["112-pn-503"]["cluster_anchor_nomination_id"]

    # Check uncorroborated Jordan Smith (OR vs ME) stayed separate
    assert parsed_by_id["114-pn-300"]["cluster_anchor_nomination_id"] != parsed_by_id["114-pn-301"]["cluster_anchor_nomination_id"]

    # Check FJC links: Elena Vance (exact date), Ricardo Hinojosa (USSC), Elaine Kaplan (P3 USCFC), Daniel Judge (exact date),
    # and NOT Future Q. Nominee (99999999 absent from P3)!
    fjc_targets = {r["nomination_id"]: r["target_identifier"] for r in bundle.nom_fjc_links.to_pylist()}
    assert fjc_targets == {
        "117-pn-1900": "1390001",
        "110-pn-1113": "1390002",
        "113-pn-202": "6986",
        "117-pn-200": "1399999",
    }
    assert "118-pn-1700" not in fjc_targets

    # Check non-A3 links: Maurice Foley (2 noms -> 9717) & Steve Kim (116-pn-1300 -> 9053)
    nona3_targets = {r["nomination_id"]: r["target_identifier"] for r in bundle.nom_non_a3_links.to_pylist()}
    assert nona3_targets == {
        "111-pn-2379": "9717",
        "112-pn-58": "9717",
        "116-pn-1300": "9053",
    }

    # Check Bioguide links: Scott Brown (cross-state mid), Joe Donnelly (variant), Barbara Lee (exact)
    bio_targets = {r["nomination_id"]: (r["target_identifier"], r["match_tier"]) for r in bundle.nom_bio_links.to_pylist()}
    assert bio_targets == {
        "115-pn-349": ("B001268", "bioguide_cross_state_mid"),
        "117-pn-1252": ("D000607", "bioguide_same_state_variant"),
        "114-pn-828": ("L000551", "bioguide_same_state_exact"),
    }

    # Check Witness overlap (Alex Morgan): held in held_candidates AND still minted as executive_official
    held_rows = bundle.held_candidates.to_pylist()
    assert any(
        r["left_source_system"] == "lda_lobbyist"
        and r["left_source_identifier"] == "10042"
        and r["right_source_identifier"] == "118-pn-555"
        and r["category"] == mod.IDENTIFIER_CONFLICT_CATEGORY
        and r["ruling"] == mod.IDENTIFIER_CONFLICT_RULING
        for r in held_rows
    )
    assert any(r["category"] == mod.GRAMMAR_MISFIT_CATEGORY for r in held_rows)
    exec_anchors = set(bundle.executive_officials["anchor_identifier"].to_pylist())
    assert "118-pn-555" in exec_anchors
    assert "113-pn-697" in exec_anchors

    # Check confirmed-only edges: withdrawn/returned rows (111-pn-2379, 116-pn-1300, 112-pn-502, 119-pn-200) emit ZERO edges
    edge_subjs = set(bundle.appointed_to_edges["subject_identifier"].to_pylist())
    for unconfirmed in ("111-pn-2379", "116-pn-1300", "112-pn-502", "119-pn-200"):
        assert unconfirmed not in edge_subjs
    for confirmed in ("118-pn-483", "113-pn-697", "117-pn-1900", "112-pn-58", "114-pn-828", "114-pn-300", "114-pn-301"):
        assert confirmed in edge_subjs

    # Test build_nominations_landing with Daniel Anderl protected audience on fjc:1399999
    landing = mod.build_nominations_landing(
        bundle,
        existing_fjc_nids={"1390001", "1390002", "6986", "1399999"},
        existing_bioguide_ids={"B001268", "D000607", "L000551"},
        existing_non_a3_ids={"9717", "9053"},
        person_audience_by_key={
            ("fjc", "1390001"): (mod.PUBLIC_AUDIENCE, PUBLIC_FEDERAL_RECORDS),
            ("fjc", "1390002"): (mod.PUBLIC_AUDIENCE, PUBLIC_FEDERAL_RECORDS),
            ("fjc", "6986"): (mod.PUBLIC_AUDIENCE, PUBLIC_FEDERAL_RECORDS),
            ("fjc", "1399999"): (mod.INTERNAL_AUDIENCE, "daniel-anderl-judicial-privacy"),
            ("bioguide", "B001268"): (mod.PUBLIC_AUDIENCE, PUBLIC_FEDERAL_RECORDS),
            ("bioguide", "D000607"): (mod.PUBLIC_AUDIENCE, PUBLIC_FEDERAL_RECORDS),
            ("bioguide", "L000551"): (mod.PUBLIC_AUDIENCE, PUBLIC_FEDERAL_RECORDS),
            ("courtlistener_person", "9717"): (mod.PUBLIC_AUDIENCE, PUBLIC_FEDERAL_RECORDS),
            ("courtlistener_person", "9053"): (mod.PUBLIC_AUDIENCE, PUBLIC_FEDERAL_RECORDS),
        },
    )

    # Verify Daniel Anderl audience inheritance on both judgement AND appointed_to edge!
    anderl_j = [j for j in landing.fjc_judgements if ("fjc", "1399999") in (j["left"], j["right"])]
    assert len(anderl_j) == 1
    assert anderl_j[0]["audience"] == mod.INTERNAL_AUDIENCE
    assert anderl_j[0]["audience_ruling"] == "daniel-anderl-judicial-privacy"

    edges_by_subj = {r["subject_identifier"]: r for r in landing.appointed_to_edges.to_pylist()}
    assert edges_by_subj["117-pn-200"]["audience"] == mod.INTERNAL_AUDIENCE
    assert edges_by_subj["117-pn-1900"]["audience"] == mod.PUBLIC_AUDIENCE
    assert edges_by_subj["114-pn-300"]["object_identifier"] == "postal-regulatory-commission"
    assert edges_by_subj["114-pn-300"]["audience"] == mod.PUBLIC_AUDIENCE
    assert edges_by_subj["114-pn-301"]["object_system"] == "org_mention"
    assert edges_by_subj["114-pn-301"]["audience"] == mod.INTERNAL_AUDIENCE

    # Verify guards.py relationship_id / relationship_key / evidence_locator / role_detail verbatim
    e_biswal = edges_by_subj["113-pn-697"]
    assert e_biswal["asserted_by"] == mod.APPOINTED_TO_ASSERTER
    assert e_biswal["validity_basis"] == mod.APPOINTED_TO_VALIDITY_BASIS
    assert e_biswal["valid_from"] == date(2013, 10, 16)
    assert "vice Robert O. Blake, Jr" in e_biswal["role_detail"]
    assert e_biswal["evidence_locator"].startswith("spicy-regs:nominations@sha256:")
    assert e_biswal["evidence_locator"].endswith("#113-pn-697")
    exp_key = relationship_key(
        "senate_nomination",
        "113-pn-697",
        "appointed_to",
        e_biswal["object_system"],
        e_biswal["object_identifier"],
    )
    assert e_biswal["relationship_key"] == exp_key
    assert e_biswal["relationship_id"] == relationship_id(exp_key, mod.APPOINTED_TO_ASSERTER, "2013-10-16")

    # Verify BulkRows materialization & 100% L1 exec_claims coverage
    id_by_anchor = {
        (s, i): f"per_{idx:05d}"
        for idx, (s, i) in enumerate(
            zip(
                landing.exec_people_landing.entities["anchor_system"].to_pylist(),
                landing.exec_people_landing.entities["anchor_identifier"].to_pylist(),
                strict=True,
            )
        )
    }
    mat = materialize_people_bulk(landing.exec_people_landing, id_by_anchor)
    assert mat.people.schema == PEOPLE_SCHEMA
    assert mat.entity_identifiers.schema == IDENTIFIERS_SCHEMA
    assert mat.entity_names.schema == ENTITY_NAMES_SCHEMA
    assert mat.entity_labels.schema == LABELS_SCHEMA
    assert set(mat.people["primary_role"].to_pylist()) == {mod.EXEC_OFFICIAL_ROLE}
    assert set(mat.people["audience"].to_pylist()) == {mod.PUBLIC_AUDIENCE}
    assert set(mat.entity_identifiers["source_identifier"].to_pylist()) == set(
        landing.exec_claims["source_identifier"].to_pylist()
    )
    # Both 113-pn-697 (primary) and 118-pn-483 (secondary) must be admitted on the same person_id!
    pid_by_nom = dict(
        zip(
            mat.entity_identifiers["source_identifier"].to_pylist(),
            mat.entity_identifiers["person_id"].to_pylist(),
            strict=True,
        )
    )
    assert pid_by_nom["113-pn-697"] == pid_by_nom["118-pn-483"]

    # Check draw_audit_samples determinism
    s1 = mod.draw_audit_samples(bundle, seed="test-seed", n_intra=2, n_fjc=2, n_bio=2)
    s2 = mod.draw_audit_samples(bundle, seed="test-seed", n_intra=2, n_fjc=2, n_bio=2)
    assert s1 == s2


def test_pins_loader_and_tamper_refusal(tmp_path: Path) -> None:
    bundles_root, nom_dir = _build_synthetic_workspace(tmp_path)
    mod.build_nominations_bundle(
        nom_dir / "raw",
        nom_dir / "out",
        bundles_root=bundles_root,
        receipts_path=nom_dir / "RECEIPTS.json",
        verify_pin=False,
        generated_at="2026-12-08T10:50:00Z",
    )

    # Full Pins manifest loads cleanly
    pin_entries: dict[str, BundleFile] = {
        mod.NOMINATIONS_PIN_KEYS["receipts"]: BundleFile(
            name=mod.NOMINATIONS_PIN_KEYS["receipts"],
            bundle=mod.BUNDLE_NAME,
            path=nom_dir / "RECEIPTS.json",
            sha256=sha256_file(nom_dir / "RECEIPTS.json"),
            byte_size=(nom_dir / "RECEIPTS.json").stat().st_size,
            source_url=mod.NOMINATIONS_UPSTREAM_PIN.url,
            fetched_at="2026-12-08T10:50:00Z",
        )
    }
    for k, fname in mod.OUTPUT_FILENAMES.items():
        p = nom_dir / "out" / fname
        pin_entries[mod.NOMINATIONS_PIN_KEYS[k]] = BundleFile(
            name=mod.NOMINATIONS_PIN_KEYS[k],
            bundle=mod.BUNDLE_NAME,
            path=p,
            sha256=sha256_file(p),
            byte_size=p.stat().st_size,
            source_url=mod.NOMINATIONS_UPSTREAM_PIN.url,
            fetched_at="2026-12-08T10:50:00Z",
        )
    full_pins = Pins(pin_entries, ("test", "full"))
    loaded = mod.load_nominations_bundle(full_pins)
    assert loaded.parsed_nominations.num_rows == 23

    # Partial Pins refuses loudly
    partial_entries = dict(pin_entries)
    partial_entries.pop(mod.NOMINATIONS_PIN_KEYS["appointed_to_edges"])
    with pytest.raises(ValueError, match="incomplete"):
        mod.load_nominations_bundle(Pins(partial_entries, ("test", "partial")))

    # Empty Pins (none of the NOMINATIONS keys) returns None cleanly
    assert mod.load_nominations_bundle(Pins({}, ("test", "empty"))) is None

    # Local tamper refuses when verify_receipts=True
    (nom_dir / "out" / "held_candidates.parquet").write_bytes(b"tampered")
    with pytest.raises(ValueError):
        mod.load_nominations_bundle(nom_dir, verify_receipts=True)


def test_fetch_pinned_parquet_checks_user_agent_and_sha256(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    payload = b"synthetic-parquet-bytes"
    expected_sha = sha256_bytes(payload)
    pin = mod.UpstreamPin(
        filename="nominations.parquet",
        family="nominations",
        rel_url="generations/nominations/test/nominations.parquet",
        sha256=expected_sha,
        byte_size=len(payload),
        expected_rows=1,
    )
    seen_user_agents: list[str] = []

    def fake_http_get_bytes(url: str, *, user_agent: str = "", **_kwargs: Any) -> tuple[int, dict[str, str], bytes]:
        seen_user_agents.append(user_agent)
        assert url == pin.url
        return 200, {"etag": '"abc"'}, payload

    monkeypatch.setattr(mod, "http_get_bytes", fake_http_get_bytes)
    receipt = mod.fetch_pinned_parquet(tmp_path / "raw", pin=pin)
    assert receipt["sha256"] == expected_sha
    assert seen_user_agents[0] == USER_AGENT

    # Cached hit does NOT re-fetch
    mod.fetch_pinned_parquet(tmp_path / "raw", pin=pin)
    assert len(seen_user_agents) == 1

    # Digest mismatch refuses
    bad_pin = mod.UpstreamPin(
        filename="nominations.parquet",
        family="nominations",
        rel_url="generations/nominations/test/nominations.parquet",
        sha256="0" * 64,
        byte_size=len(payload),
        expected_rows=1,
    )
    with pytest.raises(ValueError, match="Pinned upstream mismatch"):
        mod.fetch_pinned_parquet(tmp_path / "raw2", pin=bad_pin)


def test_run_cli_smoke(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    bundles_root, nom_dir = _build_synthetic_workspace(tmp_path)
    rc = mod.run_cli([
        "--bundle-dir",
        str(nom_dir),
        "--bundles-root",
        str(bundles_root),
        "--no-verify-pin",
        "--generated-at",
        "2026-12-08T10:50:00Z",
    ])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["counts"]["civilian_single_named_parsed"] == 23
    assert (nom_dir / "RECEIPTS.json").is_file()


# --- 4. Live pinned NOMINATIONS bundle verification -----------------------------------------------


def _live_nominations_dir() -> Path | None:
    env_root = os.environ.get("SPICYENTITIES_BUNDLES_ROOT")
    if not env_root:
        return None
    candidate = Path(env_root) / "NOMINATIONS"
    if (candidate / "RECEIPTS.json").is_file():
        return candidate
    return None


@pytest.mark.skipif(_live_nominations_dir() is None, reason="Live NOMINATIONS bundle not available via SPICYENTITIES_BUNDLES_ROOT")
def test_live_nominations_bundle_counts_audits_and_precision_gate() -> None:
    live_dir = _live_nominations_dir()
    assert live_dir is not None

    bundle = mod.load_nominations_bundle(live_dir, verify_receipts=True)

    # Exact live counts from pinned 28,340-row nominations.parquet
    assert bundle.parsed_nominations.num_rows == 11_072
    assert bundle.nom_intra_links.num_rows == 3_129
    assert bundle.nom_fjc_links.num_rows == 1_453
    assert bundle.nom_bio_links.num_rows == 220
    assert bundle.nom_non_a3_links.num_rows == 78
    assert bundle.executive_officials.num_rows == 6_192
    assert bundle.appointed_to_edges.num_rows == 7_381
    assert bundle.appointed_to_mentions.num_rows == 37
    assert bundle.held_candidates.num_rows == 63

    # Verify 118-pn-483 (is_civilian IS NULL AND is_military IS NULL) is recovered
    parsed_ids = set(bundle.parsed_nominations["nomination_id"].to_pylist())
    assert "118-pn-483" in parsed_ids
    for nid in parsed_ids:
        assert SenateNominationIdKey.parse(nid) is not None

    # Verify all 4 audit_registry_entries() match live audit/*.json digests and validators verbatim
    entries = mod.audit_registry_entries()
    assert len(entries) == 4
    pin_to_file = {mod.AUDIT_PIN_KEYS[k]: mod.AUDIT_FILENAMES[k] for k in mod.AUDIT_PIN_KEYS}
    for entry in entries:
        audit_path = live_dir / "audit" / pin_to_file[entry.evidence_pin]
        assert audit_path.is_file(), f"Missing audit artifact {audit_path}"
        assert sha256_file(audit_path) == entry.expected_sha256
        assert entry.validator is not None
        entry.validator(audit_path.read_bytes())

    # Verify landing + precision stratum counts + pooled precision_gate >= 0.99
    landing = mod.build_nominations_landing(bundle)
    all_j = [
        {
            "entity_kind": j["kind"],
            "judgement": j["judgement"],
            "retracted_at": None,
            "method_version": j["method"],
            "actor": j["actor"],
            "left_source_system": j["left"][0],
            "right_source_system": j["right"][0],
        }
        for j in (*landing.fjc_judgements, *landing.bio_judgements, *landing.non_a3_judgements, *landing.intra_judgements)
    ]
    assert precision.person_merge_bearing_counts(all_j) == {
        mod.STRATUM_NOM_BIO: 220,
        mod.STRATUM_NOM_NON_A3: 78,
        mod.STRATUM_NOM_FJC: 1453,
        mod.STRATUM_NOM_INTRA: 3129,
    }

    base_pins = load_pins()
    extra_pins = dict(base_pins)
    for k, pin_name in mod.AUDIT_PIN_KEYS.items():
        p = live_dir / "audit" / mod.AUDIT_FILENAMES[k]
        extra_pins[pin_name] = BundleFile(
            name=pin_name,
            bundle=mod.BUNDLE_NAME,
            path=p,
            sha256=sha256_file(p),
            byte_size=p.stat().st_size,
            source_url=mod.NOMINATIONS_UPSTREAM_PIN.url,
            fetched_at="2026-12-08T10:50:00Z",
        )
    aug_pins = Pins(extra_pins, (base_pins.key, "test-nominations-audits"))
    aug_registry = (*precision.POST_ESTIMATE_AUDIT_REGISTRY, *entries)
    gate_res = precision.precision_gate(aug_pins, post_estimate_registry=aug_registry)
    assert gate_res["one_sided_lower"] >= precision.THRESHOLD
