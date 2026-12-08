"""Link-only CT Witness Expansion acquisition & landing bundle builder (Wave 2A, WITNESS-LINKS-V2).

Attaches verified congressional-tech hearing witness appearances (``ct_witness_appearance``,
ALWAYS CT ``witness_key``, NEVER ``person_key``) onto EXISTING active ``publishable`` civic person
entities in SpicyEntities across six strict-priority waterfall strata — emitting strictly
**+0 net-new ledger IDs**, **0 name-only links**, **0 ``person_key`` sweeps**, **0 held-quarantine
collisions**, and **0 privacy-wall violations**:

1. **Stratum 2A-1 — Bioguide Recovery** (``wl2_bioguide_recovery.parquet``, ``E2``,
   ``witness-links-bioguide-recovery@v2``): sitting Members carrying verified CT ``bioguide_id`` /
   ``matched_bioguide_id`` previously dropped by ``ct_official_witnesses.py:1431`` check ordering.
2. **Stratum 2A-2 — Untagged Former/Current MoC** (``wl2_former_moc_links.parquet``, ``E4``,
   ``witness-links-former-moc@v2``): explicit federal MoC cues (excluding staffers/state legislators)
   matching active ``publishable`` ``bioguide`` entities with ``P1`` nickname/birth/term/state guards.
3. **Stratum 2A-3 — Position/Text-Derived Senate Nominees** (``wl2_nominee_position_links.parquet``,
   ``E4``, ``witness-links-nominee-position@v2``): high-profile Cabinet/agency nominees whose federal
   office appeared in ``position`` or unbridged ``organization``, with explicit state-office exclusions,
   org-lineage corroboration, ``[-4, +20]y`` window, OIG/UNGA isolation, and ``pk_middles`` guards.
4. **Stratum 2A-4 — Federal Judicial / CourtListener Witnesses** (``wl2_courtlistener_links.parquet``,
   ``E4``, ``witness-links-courtlistener@v2``): non-Article-III and missed Article III federal judges
   matching active ``publishable`` ``courtlistener_person`` entities (Daniel Anderl compliant — official
   judicial fields only).
5. **Stratum 2A-5 — Corroborated LDA Lobbyists** (``wl2_lda_links.parquet``, ``E4``,
   ``witness-links-lda@v2``): corroborated ``lda_lobbyist`` links via ``lobbying_filings`` registrant/
   client org overlap (with hard US-state/city/generic-pair anti-collision blocklists and ``>=2``
   non-geo core-token containment) or ``former_official_edges`` covered-agency lineage, ``±20y`` window,
   and ``pk_middles`` / suffix guards.
6. **Stratum 2A-6 — Corroborated FEC Federal Candidates** (``wl2_fec_candidate_links.parquet``, ``E4``,
   ``witness-links-fec-candidate@v2``): corroborated ``fec_candidate`` links via state + political-office
   or full-middle corroboration, ``P1`` sitting-legislator term guard, ``pk_middles`` / ``spine_fl_middles``
   homonym guards, and ``±20y`` cycle window (reading ``fec_candidate_history.parquet`` strictly through
   the 11-column ``FEC_SAFE_COLUMNS`` non-PII allowlist).

Nothing in this module performs network or filesystem I/O at import time.
"""

from __future__ import annotations

import argparse
import io
import json
import random
import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import spicy_docs_persons as sdp
from refspec.spicyentities import (
    CourtListenerPersonIdKey,
    KeyErrorDiagnostic,
    LdaLobbyistIdKey,
)

from spicyentities.acquisitions.ct_official_witnesses import (
    _OIG_ROLE_RE,
    _UN_WITNESS_CUE_RE,
    _UNGA_SESSION_NOM_RE,
    CatalogReference,
    NominationRecord,
    build_catalog_reference,
    dedupe_and_cluster_nominations,
    extract_hearing_year,
    has_military_rank,
    validate_bioguide_id,
    validate_senate_nomination_id,
    validate_witness_key,
    _clean_str,
    _extract_year,
    _middle_initial_set,
    _parse_iso_timestamp,
    _position_matches_nominated_office,
    _table_from_rows,
)
from spicyentities.acquisitions.fec_candidates import (
    BUNDLE_CLAIMS_SCHEMA,
    pre_normalize_fec_name,
    read_fec_safe_table,
    validate_fec_candidate_id,
)
from spicyentities.acquisitions.manifest import (
    atomic_write_bytes,
    atomic_write_json,
    relative_posix,
    sha256_bytes,
    sha256_file,
    utc_now_iso,
    verify_receipt_digests,
)
from spicyentities.bundles import Pins
from spicyentities.landing import _sha16
from spicyentities.precision import PostEstimateAuditEntry, make_json_audit_validator

# --- Bundle identity, methods, strata, and pin constants ------------------------------------------

BUNDLE_NAME = "WITNESS-LINKS-V2"
ACTOR = "witness-links-v2@v2"
CT_RELEASE = "679a31123e4dee717043efe5090834c111364b6fd81655c89ee2f1bb916f06bf"
LINK_ONLY = True
DEFAULT_CREATED_AT = datetime(2026, 12, 8, 16, 0, tzinfo=UTC)

SYSTEM_WITNESS = "ct_witness_appearance"
SYSTEM_BIOGUIDE = "bioguide"
SYSTEM_NOMINATION = "senate_nomination"
SYSTEM_COURTLISTENER = "courtlistener_person"
SYSTEM_LDA = "lda_lobbyist"
SYSTEM_FEC = "fec_candidate"

PUBLIC_AUDIENCE = "publishable"
INTERNAL_AUDIENCE = "internal_evidence_only"

FORBIDDEN_TARGET_ROLES: frozenset[str] = frozenset({
    "sec_insider",
    "clinician",
})
FORBIDDEN_TARGET_SYSTEMS: frozenset[str] = frozenset({
    "sec_person",
    "sec_reporting_trust",
    "npi",
})

NON_TESTIFYING_WITNESS_TYPES: frozenset[str] = frozenset({
    "record_material",
    "statement_for_record",
    "member_statement",
})

# Six waterfall strata (exact Wave 2A spec names).
METHOD_BIOGUIDE_RECOVERY = "witness-links-bioguide-recovery@v2"
METHOD_FORMER_MOC = "witness-links-former-moc@v2"
METHOD_NOMINEE_POSITION = "witness-links-nominee-position@v2"
METHOD_COURTLISTENER = "witness-links-courtlistener@v2"
METHOD_LDA = "witness-links-lda@v2"
METHOD_FEC_CANDIDATE = "witness-links-fec-candidate@v2"

GRADE_BIOGUIDE_RECOVERY = "E2"
GRADE_FORMER_MOC = "E4"
GRADE_NOMINEE_POSITION = "E4"
GRADE_COURTLISTENER = "E4"
GRADE_LDA = "E4"
GRADE_FEC_CANDIDATE = "E4"

STRATUM_BIOGUIDE_RECOVERY = f"person:{SYSTEM_BIOGUIDE}~{SYSTEM_WITNESS}@{METHOD_BIOGUIDE_RECOVERY}"
STRATUM_FORMER_MOC = f"person:{SYSTEM_BIOGUIDE}~{SYSTEM_WITNESS}@{METHOD_FORMER_MOC}"
STRATUM_NOMINEE_POSITION = f"person:{SYSTEM_WITNESS}~{SYSTEM_NOMINATION}@{METHOD_NOMINEE_POSITION}"
STRATUM_COURTLISTENER = f"person:{SYSTEM_COURTLISTENER}~{SYSTEM_WITNESS}@{METHOD_COURTLISTENER}"
STRATUM_LDA = f"person:{SYSTEM_WITNESS}~{SYSTEM_LDA}@{METHOD_LDA}"
STRATUM_FEC_CANDIDATE = f"person:{SYSTEM_WITNESS}~{SYSTEM_FEC}@{METHOD_FEC_CANDIDATE}"

STRATUM_ORDER: tuple[str, ...] = (
    "bioguide_recovery",
    "former_moc",
    "nominee_position",
    "courtlistener",
    "lda",
    "fec_candidate",
)

OUTPUT_FILENAMES: Mapping[str, str] = {
    "bioguide_recovery": "wl2_bioguide_recovery.parquet",
    "former_moc": "wl2_former_moc_links.parquet",
    "nominee_position": "wl2_nominee_position_links.parquet",
    "courtlistener": "wl2_courtlistener_links.parquet",
    "lda": "wl2_lda_links.parquet",
    "fec_candidate": "wl2_fec_candidate_links.parquet",
}

AUDIT_FILENAMES: Mapping[str, str] = {
    "bioguide_recovery_audit": "wl2_bioguide_recovery_audit.json",
    "former_moc_audit": "wl2_former_moc_audit.json",
    "nominee_position_audit": "wl2_nominee_position_audit.json",
    "courtlistener_audit": "wl2_courtlistener_audit.json",
    "lda_audit": "wl2_lda_audit.json",
    "fec_candidate_audit": "wl2_fec_candidate_audit.json",
}

WL2_PIN_KEYS: Mapping[str, str] = {
    "receipts": "wl2-receipts",
    "bioguide_recovery": "wl2-bioguide-recovery",
    "former_moc": "wl2-former-moc-links",
    "nominee_position": "wl2-nominee-position-links",
    "courtlistener": "wl2-courtlistener-links",
    "lda": "wl2-lda-links",
    "fec_candidate": "wl2-fec-candidate-links",
}

WL2_AUDIT_PIN_KEYS: Mapping[str, str] = {
    "bioguide_recovery_audit": "wl2-bioguide-recovery-audit",
    "former_moc_audit": "wl2-former-moc-audit",
    "nominee_position_audit": "wl2-nominee-position-audit",
    "courtlistener_audit": "wl2-courtlistener-audit",
    "lda_audit": "wl2-lda-audit",
    "fec_candidate_audit": "wl2-fec-candidate-audit",
}

STRATUM_TABLE_META: Mapping[str, tuple[str, str, str, str, str]] = {
    # key -> (target_system, method_version, evidence_grade, stratum_id, audit_key)
    "bioguide_recovery": (
        SYSTEM_BIOGUIDE,
        METHOD_BIOGUIDE_RECOVERY,
        GRADE_BIOGUIDE_RECOVERY,
        STRATUM_BIOGUIDE_RECOVERY,
        "bioguide_recovery_audit",
    ),
    "former_moc": (
        SYSTEM_BIOGUIDE,
        METHOD_FORMER_MOC,
        GRADE_FORMER_MOC,
        STRATUM_FORMER_MOC,
        "former_moc_audit",
    ),
    "nominee_position": (
        SYSTEM_NOMINATION,
        METHOD_NOMINEE_POSITION,
        GRADE_NOMINEE_POSITION,
        STRATUM_NOMINEE_POSITION,
        "nominee_position_audit",
    ),
    "courtlistener": (
        SYSTEM_COURTLISTENER,
        METHOD_COURTLISTENER,
        GRADE_COURTLISTENER,
        STRATUM_COURTLISTENER,
        "courtlistener_audit",
    ),
    "lda": (
        SYSTEM_LDA,
        METHOD_LDA,
        GRADE_LDA,
        STRATUM_LDA,
        "lda_audit",
    ),
    "fec_candidate": (
        SYSTEM_FEC,
        METHOD_FEC_CANDIDATE,
        GRADE_FEC_CANDIDATE,
        STRATUM_FEC_CANDIDATE,
        "fec_candidate_audit",
    ),
}

AUDIT_SAMPLE_SEED = "wave2a-witness-links-v2-audit-2026-12-08-v3"
AUDIT_SAMPLE_QUOTAS: Mapping[str, int | None] = {
    "bioguide_recovery": None,  # 100% census
    "former_moc": 50,
    "nominee_position": 30,
    "courtlistener": None,  # 100% census
    "lda": 60,
    "fec_candidate": 30,
}

# Digest-pinned blind-audit results from the live WITNESS-LINKS-V2 build (313/313 SAME, 0 errors).
AUDIT_PINNED_META: dict[str, dict[str, Any]] = {
    "bioguide_recovery_audit": {
        "stratum": STRATUM_BIOGUIDE_RECOVERY,
        "evidence_pin": WL2_AUDIT_PIN_KEYS["bioguide_recovery_audit"],
        "N_h": 91,
        "n": 91,
        "successes": 91,
        "census": True,
        "expected_sha256": "4c5a56c759c60a13e69a313723dbf9a80e8baa0b3d6034fe70d65347d29c1e24",
    },
    "former_moc_audit": {
        "stratum": STRATUM_FORMER_MOC,
        "evidence_pin": WL2_AUDIT_PIN_KEYS["former_moc_audit"],
        "N_h": 257,
        "n": 50,
        "successes": 50,
        "census": False,
        "expected_sha256": "054498e7fdbf2a3ebedf59e4d7d28d3ec71e2b1bb2b761c34f64dc810f5417d3",
    },
    "nominee_position_audit": {
        "stratum": STRATUM_NOMINEE_POSITION,
        "evidence_pin": WL2_AUDIT_PIN_KEYS["nominee_position_audit"],
        "N_h": 1744,
        "n": 30,
        "successes": 30,
        "census": False,
        "expected_sha256": "b160b4b0b42f4306d1f487da2adc5218c85cde900be04c684f37dc50c591b7a1",
    },
    "courtlistener_audit": {
        "stratum": STRATUM_COURTLISTENER,
        "evidence_pin": WL2_AUDIT_PIN_KEYS["courtlistener_audit"],
        "N_h": 52,
        "n": 52,
        "successes": 52,
        "census": True,
        "expected_sha256": "8a715a979b671a76df82bfbaf952459c60e47a148b4f69c7a45525feb150d9d2",
    },
    "lda_audit": {
        "stratum": STRATUM_LDA,
        "evidence_pin": WL2_AUDIT_PIN_KEYS["lda_audit"],
        "N_h": 4494,
        "n": 60,
        "successes": 60,
        "census": False,
        "expected_sha256": "05907473609dfe0515dad815b60932c6d8ae6cb7b02d4a4591714761ca06cfbd",
    },
    "fec_candidate_audit": {
        "stratum": STRATUM_FEC_CANDIDATE,
        "evidence_pin": WL2_AUDIT_PIN_KEYS["fec_candidate_audit"],
        "N_h": 493,
        "n": 30,
        "successes": 30,
        "census": False,
        "expected_sha256": "b100fce6a27e297616eff0db84262a0fa0257afd6ebda36a7adc8e9db5850976",
    },
}

# Temporal bounds across strata.
MOC_MIN_AGE = 25
MOC_MAX_AGE = 105
NOM_MIN_YEAR_GAP = -4
NOM_MAX_YEAR_GAP = 20
CL_MIN_AGE = 25
CL_MAX_AGE = 95
CL_MIN_START_GAP = -25
CL_MAX_START_GAP = 50
LDA_MAX_YEAR_GAP = 20
FEC_MAX_YEAR_GAP = 20
FEC_MIN_AGE = 20
FEC_MAX_AGE = 98

# --- Unified Arrow output schema ------------------------------------------------------------------

WITNESS_LINKS_V2_SCHEMA: pa.Schema = pa.schema([
    pa.field("witness_key", pa.string(), nullable=False),
    pa.field("person_key", pa.string(), nullable=True),
    pa.field("target_system", pa.string(), nullable=False),
    pa.field("target_identifier", pa.string(), nullable=False),
    pa.field("target_person_id", pa.string(), nullable=False),
    pa.field("target_primary_role", pa.string(), nullable=False),
    pa.field("target_canonical_name", pa.string(), nullable=False),
    pa.field("witness_name", pa.string(), nullable=False),
    pa.field("witness_position", pa.string(), nullable=True),
    pa.field("witness_organization", pa.string(), nullable=True),
    pa.field("ct_org_kind", pa.string(), nullable=True),
    pa.field("hearing_year", pa.int64(), nullable=True),
    pa.field("corroboration_basis", pa.string(), nullable=False),
    pa.field("corroboration_detail", pa.string(), nullable=False),
    pa.field("year_gap", pa.int64(), nullable=True),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("actor", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("rationale", pa.string(), nullable=False),
])

# --- State tables, name cleaners, and stratum regexes ---------------------------------------------

US_STATE_NAME_TO_CODE: Mapping[str, str] = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR",
    "california": "CA", "colorado": "CO", "connecticut": "CT", "delaware": "DE",
    "florida": "FL", "georgia": "GA", "hawaii": "HI", "idaho": "ID",
    "illinois": "IL", "indiana": "IN", "iowa": "IA", "kansas": "KS",
    "kentucky": "KY", "louisiana": "LA", "maine": "ME", "maryland": "MD",
    "massachusetts": "MA", "michigan": "MI", "minnesota": "MN", "mississippi": "MS",
    "missouri": "MO", "montana": "MT", "nebraska": "NE", "nevada": "NV",
    "new hampshire": "NH", "new jersey": "NJ", "new mexico": "NM", "new york": "NY",
    "north carolina": "NC", "north dakota": "ND", "ohio": "OH", "oklahoma": "OK",
    "oregon": "OR", "pennsylvania": "PA", "rhode island": "RI", "south carolina": "SC",
    "south dakota": "SD", "tennessee": "TN", "texas": "TX", "utah": "UT",
    "vermont": "VT", "virginia": "VA", "washington": "WA", "west virginia": "WV",
    "wisconsin": "WI", "wyoming": "WY",
    "district of columbia": "DC", "puerto rico": "PR", "guam": "GU",
    "american samoa": "AS", "u.s. virgin islands": "VI", "virgin islands": "VI",
    "northern mariana islands": "MP",
}
US_STATE_CODES: frozenset[str] = frozenset(US_STATE_NAME_TO_CODE.values())
# Sorted longest-first so "west virginia" matches before "virginia", "new mexico" before "mexico", etc.
_STATE_NAMES_SORTED: tuple[str, ...] = tuple(
    sorted(US_STATE_NAME_TO_CODE, key=len, reverse=True)
)
_STATE_FULL_RE = re.compile(
    r"\b(" + "|".join(re.escape(name) for name in _STATE_NAMES_SORTED) + r")\b",
    re.IGNORECASE,
)
_STATE_DC_WASH_SCRUB_RE = re.compile(
    r"(?i)(?:"
    r"\bwashington,?\s*d\.?\s*c\.?\b"
    r"|\bgeorge\s+washington\b"
    r"|\bbooker\s+t\.?\s+washington\b"
    r"|\bwashington\s+(?:post|times|examiner|monthly|institute|center|legal|office|bureau|university|college|academy|policy|group|partners|advisors|strategies|hospital|metro|metropolitan|dc|d\.c\.|square|heights|park|street|ave|avenue|blvd|road)\b"
    r"|\bkansas\s+city(?=,?\s*(?:mo|missouri)\b)"
    r"|\bwest\s+virginia\b"
    r"|\bnew\s+mexico\b"
    r"|\bnew\s+york\b"
    r"|\bnew\s+jersey\b"
    r"|\bnew\s+hampshire\b"
    r"|\bnorth\s+carolina\b"
    r"|\bsouth\s+carolina\b"
    r"|\bnorth\s+dakota\b"
    r"|\bsouth\s+dakota\b"
    r"|\brhode\s+island\b"
    r"|\bindiana\s+university\s+of\s+pennsylvania\b"
    r"|\bvirginia\s+tech\b"
    r")",
)
# Explicit district / party-state / comma-state / paren-state patterns.
_STATE_PARTY_DISTRICT_RE = re.compile(
    r"(?:"
    r"\(\s*[RDI]\s*[-–—]\s*([A-Z]{2})(?:\s*[-–—]\s*\d{1,2}|-AL)?\s*\)"
    r"|\b([A-Z]{2})-(?:\d{1,2}|AL)\b"
    r"|,\s*([A-Z]{2})(?:\s+\d{5}(?:-\d{4})?)?(?:\s*$|\s*[;)])"
    r")"
)
_STATE_ONLY_ABBR_RE = re.compile(r"^\s*([A-Z]{2})\s*$")

# Trailing professional / academic / military credentials stripped before sdp.normalize_person_name.
_TRAILING_CREDENTIAL_RE = re.compile(
    r"(?:,\s*|\s+)(?:"
    r"Ph\.?\s*D\.?|Ed\.?\s*D\.?|M\.?\s*D\.?|J\.?\s*D\.?|D\.?\s*D\.?\s*S\.?|D\.?\s*V\.?\s*M\.?|"
    r"M\.?\s*P\.?\s*H\.?|M\.?\s*B\.?\s*A\.?|M\.?\s*S\.?\s*W\.?|M\.?\s*S\.?\s*N\.?|"
    r"R\.?\s*N\.?|C\.?\s*P\.?\s*A\.?|P\.?\s*E\.?|Esq\.?|LL\.?\s*M\.?|Dr\.?\s*P\.?\s*H\.?|"
    r"F\.?\s*A\.?\s*C\.?\s*S\.?|F\.?\s*A\.?\s*A\.?\s*P\.?|"
    r"USAF|USN|USA|USMC|USCG|USSF|NOAA|"
    r"\(Ret\.?\)|Ret\.?"
    r")\s*$",
    re.IGNORECASE,
)

# --- Stratum 2A-2: Former/Current MoC regexes ---

_FORMER_MOC_CUE_RE = re.compile(
    r"\b(?:former\s+)?(?:u\.?s\.?\s+|united\s+states\s+)?"
    r"(?:congressman|congresswoman|member\s+of\s+congress"
    r"|representative\s+(?:in\s+congress|from\s+the\s+state\s+of)"
    r"|(?:u\.?s\.?|united\s+states)\s+senator|(?:u\.?s\.?|united\s+states)\s+representative)\b"
    r"|\bformer\s+(?:rep\.?|sen\.?|senator|representative)\b",
    re.IGNORECASE,
)
_MOC_EXCLUSION_RE = re.compile(
    r"\b(?:"
    r"chief\s+of\s+staff|deputy\s+chief\s+of\s+staff|staff\s+director|deputy\s+staff\s+director"
    r"|general\s+counsel|chief\s+counsel|senior\s+counsel|legislative\s+counsel|counsel\s+to"
    r"|aide\s+to|assistant\s+to|advisor\s+to|adviser\s+to|director\s+to|liaison\s+to"
    r"|office\s+of\s+(?:the\s+)?(?:sen\.?|senator|rep\.?|representative|congressman|congresswoman|the\s+speaker|majority|minority)"
    r"|on\s+behalf\s+of\s+(?:sen\.?|senator|rep\.?|representative|congressman|congresswoman)"
    r"|state\s+(?:senator|representative|house|senate|assembly|legislature|delegate)"
    r"|general\s+assembly|house\s+of\s+delegates|house\s+of\s+burgesses|legislative\s+assembly"
    r"|legislative\s+director|legislative\s+assistant|press\s+secretary|communications\s+director"
    r"|district\s+director|state\s+director|field\s+representative|caseworker|scheduler|intern|fellow"
    r"|spouse\s+of|widow\s+of|wife\s+of|husband\s+of|son\s+of|daughter\s+of|brother\s+of|sister\s+of"
    r"|former\s+(?:staff|aide|chief\s+of\s+staff|counsel|legislative|press|district|senior\s+advisor|policy)"
    r"|representing\s+(?:sen\.?|senator|rep\.?|representative|congressman|congresswoman)"
    r"|for\s+(?:sen\.?|senator|rep\.?|representative|congressman|congresswoman)"
    r")\b",
    re.IGNORECASE,
)
_FORMER_WORD_RE = re.compile(r"\b(?:former|retired|ex-)\b", re.IGNORECASE)
_MOC_SENATE_TITLE_RE = re.compile(r"\b(?:senator|sen\.)\b", re.IGNORECASE)
_MOC_HOUSE_TITLE_RE = re.compile(r"\b(?:representative|congressman|congresswoman|rep\.)\b", re.IGNORECASE)
CT_CORPUS_MIN_YEAR = 1995

# --- Stratum 2A-3: Position/Text-Derived Senate Nominee agency inference ---

_STATE_OFFICE_GUARD_RE = re.compile(
    r"(?i)(?:"
    r"\bstate\s+(?:attorney\s+general|secretary\s+of\s+state|treasurer|comptroller|auditor"
    r"|secretary\s+of\s+(?:agriculture|commerce|education|energy|health|labor|transportation|veterans|interior|homeland)"
    r"|commissioner\s+of|department\s+of|office\s+of|superintendent|governor|lieutenant\s+governor|senator|representative)\b"
    r"|\b(?:attorney\s+general|secretary\s+of\s+state|treasurer|secretary\s+of\s+(?:agriculture|commerce|education|energy|health|labor|transportation))\s+"
    r"(?:(?:of|for)\s+)?(?:the\s+)?(?:state|commonwealth)\s+of\b"
    r"|\b(?:attorney\s+general|secretary\s+of\s+state)\s+(?:of|for)\s+(?!the\s+united\s+states\b|u\.?s\.?\b)"
    r"(?:" + "|".join(re.escape(s) for s in _STATE_NAMES_SORTED) + r")\b"
    r"|\b(?:" + "|".join(re.escape(s) for s in _STATE_NAMES_SORTED) + r")\s+"
    r"(?:attorney\s+general|secretary\s+of\s+state|department\s+of|state\s+treasurer|commissioner\s+of|office\s+of\s+the\s+attorney\s+general)\b"
    r"|\b(?:county|city|municipal|district|local|tribal|territorial)\s+(?:attorney|secretary|treasurer|commissioner|director)\b"
    r"|\b(?:city|county|municipal|metro(?:politan)?|borough|town|village)\s+department\s+of\b"
    r"|\b(?:city|county)\s+of\s+[a-z][a-z\s.'-]{1,30}\s+department\s+of\b"
    r"|\bassociation\s+of\s+(?:state|attorneys\s+general|secretaries\s+of\s+state)\b"
    r")",
)

# Explicit high-confidence federal Cabinet/agency office -> RefSpec federal_agencies slug mapping.
# Ordered most-specific first; every target slug verified against seed-v34 organizations.parquet.
OFFICE_TO_SLUG: tuple[tuple[re.Pattern[str], str], ...] = (
    # Service branches & DoD
    (re.compile(r"(?i)\b(?:secretary|under\s+secretary|assistant\s+secretary|general\s+counsel)\s+of\s+the\s+army\b|\bdepartment\s+of\s+the\s+army\b"), "army-department"),
    (re.compile(r"(?i)\b(?:secretary|under\s+secretary|assistant\s+secretary|general\s+counsel)\s+of\s+the\s+navy\b|\bdepartment\s+of\s+the\s+navy\b"), "navy-department"),
    (re.compile(r"(?i)\b(?:secretary|under\s+secretary|assistant\s+secretary|general\s+counsel)\s+of\s+the\s+air\s+force\b|\bdepartment\s+of\s+the\s+air\s+force\b"), "air-force-department"),
    (re.compile(r"(?i)\b(?:secretary|deputy\s+secretary|under\s+secretary|assistant\s+secretary)\s+of\s+defense\b|\bdepartment\s+of\s+defense\b|\bdefense\s+department\b"), "defense-department"),
    # Cabinet departments
    (re.compile(r"(?i)\b(?:u\.?s\.?\s+|united\s+states\s+)?(?:(?:\d+(?:st|nd|rd|th)\s+)|former\s+|acting\s+|deputy\s+|under\s+|assistant\s+)?secretary\s+of\s+state\b|\bdepartment\s+of\s+state\b|\bstate\s+department\b|\bu\.?s\.?\s+ambassador\b|\bambassador\s+(?:of\s+the\s+united\s+states|to\s+)\b"), "state-department"),
    (re.compile(r"(?i)\b(?:secretary|deputy\s+secretary|under\s+secretary|assistant\s+secretary)\s+of\s+(?:the\s+)?treasury\b|\bdepartment\s+of\s+(?:the\s+)?treasury\b|\btreasury\s+department\b"), "treasury-department"),
    (re.compile(r"(?i)\b(?:u\.?s\.?\s+|united\s+states\s+)?(?:(?:\d+(?:st|nd|rd|th)\s+(?:and\s+\d+(?:st|nd|rd|th)\s+)?)|former\s+|acting\s+|deputy\s+|associate\s+|assistant\s+)?attorney\s+general\b|\bsolicitor\s+general\s+of\s+the\s+united\s+states\b|\bdepartment\s+of\s+justice\b|\bjustice\s+department\b|\bu\.?s\.?\s+attorney\s+for\s+the\b"), "justice-department"),
    (re.compile(r"(?i)\b(?:secretary|deputy\s+secretary|under\s+secretary|assistant\s+secretary)\s+of\s+(?:the\s+)?interior\b|\bdepartment\s+of\s+(?:the\s+)?interior\b|\binterior\s+department\b"), "interior-department"),
    (re.compile(r"(?i)\b(?:secretary|deputy\s+secretary|under\s+secretary|assistant\s+secretary)\s+of\s+agriculture\b|\bdepartment\s+of\s+agriculture\b|\bagriculture\s+department\b|\busda\b"), "agriculture-department"),
    (re.compile(r"(?i)\b(?:secretary|deputy\s+secretary|under\s+secretary|assistant\s+secretary)\s+of\s+commerce\b|\bdepartment\s+of\s+commerce\b|\bcommerce\s+department\b"), "commerce-department"),
    (re.compile(r"(?i)\b(?:secretary|deputy\s+secretary|under\s+secretary|assistant\s+secretary)\s+of\s+labor\b|\bdepartment\s+of\s+labor\b|\blabor\s+department\b"), "labor-department"),
    (re.compile(r"(?i)\b(?:secretary|deputy\s+secretary|under\s+secretary|assistant\s+secretary)\s+of\s+health\s+and\s+human\s+services\b|\bdepartment\s+of\s+health\s+and\s+human\s+services\b|\bsurgeon\s+general\s+of\s+the\s+united\s+states\b"), "health-and-human-services-department"),
    (re.compile(r"(?i)\b(?:secretary|deputy\s+secretary|under\s+secretary|assistant\s+secretary)\s+of\s+housing\s+and\s+urban\s+development\b|\bdepartment\s+of\s+housing\s+and\s+urban\s+development\b"), "housing-and-urban-development-department"),
    (re.compile(r"(?i)\b(?:secretary|deputy\s+secretary|under\s+secretary|assistant\s+secretary)\s+of\s+transportation\b|\bdepartment\s+of\s+transportation\b"), "transportation-department"),
    (re.compile(r"(?i)\b(?:secretary|deputy\s+secretary|under\s+secretary|assistant\s+secretary)\s+of\s+energy\b|\bdepartment\s+of\s+energy\b"), "energy-department"),
    (re.compile(r"(?i)\b(?:secretary|deputy\s+secretary|under\s+secretary|assistant\s+secretary)\s+of\s+education\b|\bdepartment\s+of\s+education\b"), "education-department"),
    (re.compile(r"(?i)\b(?:secretary|deputy\s+secretary|under\s+secretary|assistant\s+secretary)\s+of\s+veterans\s+affairs\b|\bdepartment\s+of\s+veterans\s+affairs\b"), "veterans-affairs-department"),
    (re.compile(r"(?i)\b(?:secretary|deputy\s+secretary|under\s+secretary|assistant\s+secretary)\s+of\s+homeland\s+security\b|\bdepartment\s+of\s+homeland\s+security\b"), "homeland-security-department"),
    # Major independent agencies, EOP & sub-agencies
    (re.compile(r"(?i)\bdirector\s+of\s+national\s+intelligence\b|\boffice\s+of\s+the\s+director\s+of\s+national\s+intelligence\b"), "national-intelligence-office-of-the-national-director"),
    (re.compile(r"(?i)\bcentral\s+intelligence\s+agency\b|\bdirector\s+of\s+(?:the\s+)?cia\b|\bdirector\s+of\s+central\s+intelligence\b"), "central-intelligence-agency"),
    (re.compile(r"(?i)\bfederal\s+bureau\s+of\s+investigation\b|\bdirector\s+of\s+(?:the\s+)?fbi\b"), "federal-bureau-of-investigation"),
    (re.compile(r"(?i)\benvironmental\s+protection\s+agency\b|\badministrator\s+of\s+(?:the\s+)?epa\b"), "environmental-protection-agency"),
    (re.compile(r"(?i)\boffice\s+of\s+management\s+and\s+budget\b|\bdirector\s+of\s+(?:the\s+)?omb\b"), "management-and-budget-office"),
    (re.compile(r"(?i)\b(?:united\s+states|u\.?s\.?)\s+trade\s+representative\b"), "trade-representative-office-of-united-states"),
    (re.compile(r"(?i)\bsmall\s+business\s+administration\b"), "small-business-administration"),
    (re.compile(r"(?i)\bsocial\s+security\s+administration\b|\bcommissioner\s+of\s+social\s+security\b"), "social-security-administration"),
    (re.compile(r"(?i)\bsecurities\s+and\s+exchange\s+commission\b"), "securities-and-exchange-commission"),
    (re.compile(r"(?i)\bfederal\s+trade\s+commission\b"), "federal-trade-commission"),
    (re.compile(r"(?i)\bfederal\s+communications\s+commission\b"), "federal-communications-commission"),
    (re.compile(r"(?i)\bfederal\s+reserve\s+(?:board|system)\b|\bchair(?:man|woman|person)?\s+of\s+the\s+(?:board\s+of\s+governors\s+of\s+the\s+)?federal\s+reserve\b"), "federal-reserve-system"),
    (re.compile(r"(?i)\bfederal\s+deposit\s+insurance\s+corporation\b"), "federal-deposit-insurance-corporation"),
    (re.compile(r"(?i)\bcommodity\s+futures\s+trading\s+commission\b"), "commodity-futures-trading-commission"),
    (re.compile(r"(?i)\bnuclear\s+regulatory\s+commission\b"), "nuclear-regulatory-commission"),
    (re.compile(r"(?i)\bgeneral\s+services\s+administration\b"), "general-services-administration"),
    (re.compile(r"(?i)\boffice\s+of\s+personnel\s+management\b"), "personnel-management-office"),
    (re.compile(r"(?i)\bnational\s+aeronautics\s+and\s+space\s+administration\b|\bnasa\s+administrator\b"), "national-aeronautics-and-space-administration"),
    (re.compile(r"(?i)\bnational\s+science\s+foundation\b"), "national-science-foundation"),
    (re.compile(r"(?i)\bconsumer\s+financial\s+protection\s+bureau\b"), "consumer-financial-protection-bureau"),
    (re.compile(r"(?i)\bequal\s+employment\s+opportunity\s+commission\b"), "equal-employment-opportunity-commission"),
    (re.compile(r"(?i)\bfederal\s+energy\s+regulatory\s+commission\b"), "federal-energy-regulatory-commission"),
    (re.compile(r"(?i)\bnational\s+labor\s+relations\s+board\b"), "national-labor-relations-board"),
    (re.compile(r"(?i)\bagency\s+for\s+international\s+development\b|\busaid\s+administrator\b"), "agency-for-international-development"),
    (re.compile(r"(?i)\bfood\s+and\s+drug\s+administration\b|\bfda\s+commissioner\b"), "food-and-drug-administration"),
    (re.compile(r"(?i)\binternal\s+revenue\s+service\b|\bcommissioner\s+of\s+internal\s+revenue\b"), "internal-revenue-service"),
    (re.compile(r"(?i)\bcomptroller\s+of\s+the\s+currency\b"), "comptroller-of-the-currency"),
    (re.compile(r"(?i)\bfederal\s+aviation\s+administration\b"), "federal-aviation-administration"),
    (re.compile(r"(?i)\bfederal\s+emergency\s+management\s+agency\b"), "federal-emergency-management-agency"),
    (re.compile(r"(?i)\bcustoms\s+and\s+border\s+protection\b"), "u-s-customs-and-border-protection"),
    (re.compile(r"(?i)\bimmigration\s+and\s+customs\s+enforcement\b"), "u-s-immigration-and-customs-enforcement"),
    (re.compile(r"(?i)\btransportation\s+security\s+administration\b"), "transportation-security-administration"),
    (re.compile(r"(?i)\bdrug\s+enforcement\s+administration\b"), "drug-enforcement-administration"),
    (re.compile(r"(?i)\bcenters\s+for\s+medicare\s+(?:and|&)\s+medicaid\s+services\b"), "centers-for-medicare-medicaid-services"),
    (re.compile(r"(?i)\bnational\s+institutes\s+of\s+health\b"), "national-institutes-of-health"),
    (re.compile(r"(?i)\bnational\s+oceanic\s+and\s+atmospheric\s+administration\b"), "national-oceanic-and-atmospheric-administration"),
    (re.compile(r"(?i)\bnational\s+nuclear\s+security\s+administration\b"), "national-nuclear-security-administration"),
    (re.compile(r"(?i)\bpatent\s+and\s+trademark\s+office\b"), "patent-and-trademark-office"),
    (re.compile(r"(?i)\bcensus\s+bureau\b|\bbureau\s+of\s+the\s+census\b"), "census-bureau"),
    (re.compile(r"(?i)\bfederal\s+housing\s+finance\s+agency\b"), "federal-housing-finance-agency"),
    (re.compile(r"(?i)\bnational\s+transportation\s+safety\s+board\b"), "national-transportation-safety-board"),
    (re.compile(r"(?i)\boffice\s+of\s+national\s+drug\s+control\s+policy\b"), "office-of-national-drug-control-policy"),
    (re.compile(r"(?i)\boffice\s+of\s+science\s+and\s+technology\s+policy\b"), "science-and-technology-policy-office"),
    (re.compile(r"(?i)\bcouncil\s+on\s+environmental\s+quality\b"), "council-on-environmental-quality"),
    (re.compile(r"(?i)\bexport[- ]import\s+bank\b"), "export-import-bank"),
    (re.compile(r"(?i)\bpeace\s+corps\b"), "peace-corps"),
    (re.compile(r"(?i)\bmerit\s+systems\s+protection\s+board\b"), "merit-systems-protection-board"),
    (re.compile(r"(?i)\bfederal\s+maritime\s+commission\b"), "federal-maritime-commission"),
    (re.compile(r"(?i)\bsurface\s+transportation\s+board\b"), "surface-transportation-board"),
    (re.compile(r"(?i)\binternational\s+trade\s+commission\b"), "international-trade-commission"),
    (re.compile(r"(?i)\bfederal\s+election\s+commission\b"), "federal-election-commission"),
    (re.compile(r"(?i)\bconsumer\s+product\s+safety\s+commission\b"), "consumer-product-safety-commission"),
    (re.compile(r"(?i)\bnational\s+credit\s+union\s+administration\b"), "national-credit-union-administration"),
    (re.compile(r"(?i)\boffice\s+of\s+government\s+ethics\b"), "government-ethics-office"),
    (re.compile(r"(?i)\boffice\s+of\s+special\s+counsel\b"), "special-counsel-office"),
    (re.compile(r"(?i)\bnational\s+archives\s+and\s+records\s+administration\b|\barchivist\s+of\s+the\s+united\s+states\b"), "national-archives-and-records-administration"),
    (re.compile(r"(?i)\bu\.?s\.?\s+sentencing\s+commission\b|\bunited\s+states\s+sentencing\s+commission\b"), "united-states-sentencing-commission"),
    (re.compile(r"(?i)\bmillennium\s+challenge\s+corporation\b"), "millennium-challenge-corporation"),
    (re.compile(r"(?i)\bdevelopment\s+finance\s+corporation\b"), "u-s-international-development-finance-corporation"),
    (re.compile(r"(?i)\boverseas\s+private\s+investment\s+corporation\b"), "overseas-private-investment-corporation"),
    (re.compile(r"(?i)\bpostal\s+service\b"), "postal-service"),
    (re.compile(r"(?i)\bfederal\s+labor\s+relations\s+authority\b"), "federal-labor-relations-authority"),
    (re.compile(r"(?i)\bfish\s+and\s+wildlife\s+service\b"), "fish-and-wildlife-service"),
    (re.compile(r"(?i)\bnational\s+park\s+service\b"), "national-park-service"),
    (re.compile(r"(?i)\bbureau\s+of\s+land\s+management\b"), "land-management-bureau"),
    (re.compile(r"(?i)\bbureau\s+of\s+indian\s+affairs\b"), "indian-affairs-bureau"),
    (re.compile(r"(?i)\boccupational\s+safety\s+and\s+health\s+review\s+commission\b"), "occupational-safety-and-health-review-commission"),
    (re.compile(r"(?i)\boccupational\s+safety\s+and\s+health\s+administration\b"), "occupational-safety-and-health-administration"),
    (re.compile(r"(?i)\bchemical\s+safety\s+(?:and\s+hazard\s+investigation\s+)?board\b"), "chemical-safety-and-hazard-investigation-board"),
    (re.compile(r"(?i)\bdefense\s+nuclear\s+facilities\s+safety\s+board\b"), "defense-nuclear-facilities-safety-board"),
    (re.compile(r"(?i)\btennessee\s+valley\s+authority\b"), "tennessee-valley-authority"),
    (re.compile(r"(?i)\bpension\s+benefit\s+guaranty\s+corporation\b"), "pension-benefit-guaranty-corporation"),
    (re.compile(r"(?i)\bnational\s+endowment\s+for\s+the\s+arts\b"), "national-endowment-for-the-arts"),
    (re.compile(r"(?i)\bnational\s+endowment\s+for\s+the\s+humanities\b"), "national-endowment-for-the-humanities"),
)

# Civilian Senate-confirmed Cabinet/agency head titles that may carry a retired military rank prefix.
_CIVILIAN_CABINET_RANK_OVERRIDE_RE = re.compile(
    r"(?i)\b(?:"
    r"(?:secretary|deputy\s+secretary|under\s+secretary)\s+of\s+(?:defense|state|homeland\s+security|veterans\s+affairs|the\s+(?:army|navy|air\s+force))"
    r"|director\s+of\s+national\s+intelligence"
    r"|director\s+of\s+(?:the\s+)?(?:central\s+intelligence\s+agency|cia)"
    r"|administrator\s+of\s+(?:the\s+)?(?:national\s+aeronautics|nasa|federal\s+aviation|fema)"
    r")\b",
)

# --- Stratum 2A-4: Federal Judicial / CourtListener regexes ---

_ACCOMPANIED_BY_RE = re.compile(r"(?i)(?:[;,]\s*|\s+)accompanied\s+by\b.*$")

_WL2_FEDERAL_JUDICIAL_CUE_RE = re.compile(
    r"\b(?:chief\s+|former\s+|retired\s+|senior\s+)?(?:u\.?s\.?\s+|united\s+states\s+)?"
    r"(?:circuit|district|bankruptcy|magistrate|senior|federal|appellate|tax|claims|trial|veterans|administrative\s+law)\s+judge\b"
    r"|\b(?:chief|associate|former|retired)\s+justice\b"
    r"|\bjudicial\s+conference\b"
    r"|\badministrative\s+office\s+of\s+(?:the\s+)?(?:u\.?s\.?|united\s+states)\s+courts\b"
    r"|\b(?:u\.?s\.?|united\s+states)\s+sentencing\s+commission\b"
    r"|\bboard\s+of\s+(?:veterans['’]?\s+appeals|immigration\s+appeals)\b"
    r"|\b(?:u\.?s\.?|united\s+states)\s+"
    r"(?:court\s+of\s+appeals(?:\s+for\s+(?:veterans['’]?\s+claims|the\s+armed\s+forces|the\s+federal\s+circuit))?"
    r"|district\s+court|supreme\s+court|court\s+of\s+federal\s+claims"
    r"|tax\s+court|court\s+of\s+international\s+trade|bankruptcy\s+court"
    r"|court\s+of\s+military\s+appeals)\b"
    r"|\bcourt\s+of\s+(?:federal\s+claims|international\s+trade|appeals\s+for\s+(?:veterans['’]?\s+claims|the\s+armed\s+forces))\b"
    r"|\bfederal\s+(?:judicial\s+center|circuit\s+judge|district\s+judge|bankruptcy\s+judge|magistrate\s+judge)\b",
    re.IGNORECASE,
)
_WL2_EXPLICIT_FEDERAL_COURT_RE = re.compile(
    r"\b(?:united\s+states|u\.?s\.?)\s+"
    r"(?:circuit|district|supreme|bankruptcy|tax|magistrate|senior|federal|claims|veterans|military)?\s*"
    r"(?:court|judge|justice)"
    r"|\bjudicial\s+conference\s+of\s+the\s+united\s+states\b"
    r"|\badministrative\s+office\s+of\s+(?:the\s+)?(?:u\.?s\.?|united\s+states)\s+courts\b"
    r"|\bsupreme\s+court\s+of\s+the\s+united\s+states\b"
    r"|\b(?:u\.?s\.?|united\s+states)\s+sentencing\s+commission\b"
    r"|\bfederal\s+judicial\s+center\b"
    r"|\bcourt\s+of\s+(?:federal\s+claims|international\s+trade|appeals\s+for\s+(?:veterans['’]?\s+claims|the\s+armed\s+forces))\b"
    r"|\bboard\s+of\s+(?:veterans['’]?\s+appeals|immigration\s+appeals)\b",
    re.IGNORECASE,
)
_WL2_STATE_LOCAL_COURT_RE = re.compile(
    r"\bsupreme\s+court\s+of\s+(?!the\s+united\s+states\b)[a-z]+"
    r"|\b(?!united\s+states\b|u\.?s\.?\b|the\b)[a-z]+\s+supreme\s+court\b"
    r"|\bstate\s+(?:supreme|appellate|district|circuit|superior|municipal|county)\s+court\b"
    r"|\b(?:county|municipal|probate|family|juvenile|chancery|surrogate)\s+court\b"
    r"|\bcourt\s+of\s+common\s+pleas\b"
    r"|\bsuperior\s+court\b(?!\s+of\s+the\s+district\s+of\s+columbia\b)"
    r"|\btribal\s+judge\b",
    re.IGNORECASE,
)

# --- Stratum 2A-5: LDA Lobbyist org normalization & hard anti-collision blocklists ----------------

_TOP_US_CITIES: frozenset[str] = frozenset({
    "new york", "new york city", "los angeles", "chicago", "houston", "phoenix",
    "philadelphia", "san antonio", "san diego", "dallas", "san jose", "austin",
    "jacksonville", "fort worth", "columbus", "charlotte", "san francisco",
    "indianapolis", "seattle", "denver", "washington", "washington dc", "boston",
    "el paso", "nashville", "detroit", "oklahoma city", "portland", "las vegas",
    "memphis", "louisville", "baltimore", "milwaukee", "albuquerque", "tucson",
    "fresno", "mesa", "sacramento", "atlanta", "kansas city", "colorado springs",
    "omaha", "raleigh", "miami", "long beach", "virginia beach", "oakland",
    "minneapolis", "tulsa", "tampa", "arlington", "new orleans", "cleveland",
    "pittsburgh", "st louis", "saint louis", "cincinnati", "orlando", "honolulu",
    "anchorage", "salt lake city", "richmond", "alexandria", "bethesda", "mclean",
})

_CABINET_BARE_ORGS: frozenset[str] = frozenset({
    "department of defense", "defense department", "united states department of defense",
    "department of justice", "justice department", "united states department of justice",
    "department of state", "state department", "united states department of state",
    "department of the treasury", "department of treasury", "treasury department",
    "department of agriculture", "agriculture department", "united states department of agriculture",
    "department of commerce", "commerce department", "united states department of commerce",
    "department of education", "education department", "united states department of education",
    "department of energy", "energy department", "united states department of energy",
    "department of health and human services", "health and human services department",
    "department of homeland security", "homeland security department",
    "department of housing and urban development", "housing and urban development department",
    "department of the interior", "department of interior", "interior department",
    "department of labor", "labor department", "united states department of labor",
    "department of transportation", "transportation department",
    "department of veterans affairs", "veterans affairs department",
    "department of the army", "army department", "army", "united states army",
    "department of the navy", "navy department", "navy", "united states navy",
    "department of the air force", "air force department", "air force", "united states air force",
    "marine corps", "united states marine corps", "marines", "coast guard", "united states coast guard",
    "national guard", "space force", "united states space force",
})

GENERIC_ORGS: frozenset[str] = frozenset(
    set(US_STATE_NAME_TO_CODE.keys())
    | {f"state of {s}" for s in US_STATE_NAME_TO_CODE}
    | {f"commonwealth of {s}" for s in US_STATE_NAME_TO_CODE}
    | {f"city of {c}" for c in _TOP_US_CITIES}
    | set(_TOP_US_CITIES)
    | set(_CABINET_BARE_ORGS)
    | {
        "dc", "d c", "us", "usa", "united states", "united states of america", "america",
        "self", "none", "retired", "citizen", "private citizen", "individual", "independent",
        "consultant", "consulting", "attorney", "lawyer", "counsel", "professor", "author",
        "congress", "united states congress", "senate", "united states senate",
        "house", "house of representatives", "united states house of representatives",
        "white house", "executive office of the president", "federal government",
        "united states government", "government", "state government", "local government",
        "public", "private", "national", "american", "federal", "state", "local",
        "committee", "subcommittee", "association", "foundation", "institute", "council",
        "coalition", "alliance", "federation", "board", "commission", "office", "bureau",
        "agency", "administration", "university", "college", "school", "hospital", "bank",
        "group", "partners", "advisors", "law", "legal", "defense", "justice", "treasury",
        "agriculture", "commerce", "education", "energy", "labor", "transportation", "interior",
        "health", "veterans affairs", "homeland security", "security",
    }
)

GEO_TOKENS: frozenset[str] = frozenset(
    {tok for s in US_STATE_NAME_TO_CODE for tok in s.split()}
    | {tok for c in _TOP_US_CITIES for tok in c.split()}
    | {
        "united", "states", "american", "america", "national", "federal", "state",
        "city", "county", "metro", "metropolitan", "regional", "local", "municipal",
        "international", "global", "world", "north", "south", "east", "west",
        "northern", "southern", "eastern", "western", "central", "midwest", "pacific",
        "atlantic", "greater", "district", "commonwealth", "territory", "dc", "us", "usa",
    }
)

ORG_STOP_TOKENS: frozenset[str] = frozenset({
    "the", "of", "and", "for", "in", "on", "at", "to", "by", "from", "with", "a", "an", "as", "or",
    "inc", "incorporated", "llc", "llp", "pllc", "lp", "corp", "corporation", "co", "company",
    "pc", "pa", "ltd", "limited", "plc", "na", "assoc", "assn",
})

# High-collision 2-token generic org phrases that MUST NEVER corroborate a match on their own.
GENERIC_TOKEN_PAIRS: frozenset[frozenset[str]] = frozenset({
    frozenset({"air", "force"}),
    frozenset({"credit", "union"}),
    frozenset({"credit", "unions"}),
    frozenset({"school", "law"}),
    frozenset({"law", "school"}),
    frozenset({"medical", "center"}),
    frozenset({"health", "system"}),
    frozenset({"health", "systems"}),
    frozenset({"health", "care"}),
    frozenset({"real", "estate"}),
    frozenset({"human", "rights"}),
    frozenset({"civil", "rights"}),
    frozenset({"public", "health"}),
    frozenset({"mental", "health"}),
    frozenset({"higher", "education"}),
    frozenset({"small", "business"}),
    frozenset({"law", "enforcement"}),
    frozenset({"police", "department"}),
    frozenset({"fire", "department"}),
    frozenset({"school", "district"}),
    frozenset({"state", "university"}),
    frozenset({"community", "college"}),
    frozenset({"public", "policy"}),
    frozenset({"public", "schools"}),
    frozenset({"public", "works"}),
    frozenset({"social", "services"}),
    frozenset({"human", "services"}),
    frozenset({"child", "welfare"}),
    frozenset({"economic", "development"}),
    frozenset({"community", "development"}),
    frozenset({"housing", "authority"}),
    frozenset({"transit", "authority"}),
    frozenset({"port", "authority"}),
    frozenset({"water", "district"}),
    frozenset({"bar", "association"}),
    frozenset({"medical", "society"}),
    frozenset({"chamber", "commerce"}),
    frozenset({"farm", "bureau"}),
    frozenset({"home", "builders"}),
    frozenset({"general", "contractors"}),
    frozenset({"auto", "dealers"}),
    frozenset({"oil", "gas"}),
    frozenset({"energy", "policy"}),
    frozenset({"law", "firm"}),
    frozenset({"law", "office"}),
    frozenset({"law", "offices"}),
    frozenset({"consulting", "group"}),
    frozenset({"advisory", "group"}),
    frozenset({"policy", "group"}),
    frozenset({"public", "affairs"}),
    frozenset({"government", "affairs"}),
    frozenset({"government", "relations"}),
    frozenset({"legal", "services"}),
    frozenset({"legal", "aid"}),
    frozenset({"veterans", "affairs"}),
    frozenset({"homeland", "security"}),
    frozenset({"national", "security"}),
    frozenset({"foreign", "policy"}),
    frozenset({"environmental", "protection"}),
    frozenset({"natural", "resources"}),
    frozenset({"wildlife", "federation"}),
    frozenset({"medical", "association"}),
    frozenset({"hospital", "association"}),
    frozenset({"dental", "association"}),
    frozenset({"bankers", "association"}),
    frozenset({"nurses", "association"}),
    frozenset({"teachers", "association"}),
    frozenset({"retail", "association"}),
    frozenset({"manufacturers", "association"}),
    frozenset({"trucking", "association"}),
    frozenset({"afl", "cio"}),
})

_NATIONAL_ORG_RE = re.compile(r"\b(?:american|national|united\s+states)\b")
_NORM_STATE_NAME_PATTERNS: tuple[tuple[str, str], ...] = tuple(
    (f" {re.sub(r'[^a-z0-9]+', ' ', s).strip()} ", code)
    for s, code in sorted(US_STATE_NAME_TO_CODE.items(), key=lambda kv: len(kv[0]), reverse=True)
)

_CONSUMER_EMAIL_DOMAINS: frozenset[str] = frozenset({
    "gmail.com", "googlemail.com", "yahoo.com", "ymail.com", "hotmail.com", "outlook.com",
    "live.com", "msn.com", "aol.com", "icloud.com", "me.com", "mac.com", "protonmail.com",
    "proton.me", "comcast.net", "verizon.net", "att.net", "sbcglobal.net", "cox.net",
    "charter.net", "earthlink.net", "bellsouth.net", "mindspring.com", "juno.com", "mail.com",
})

_TRAIL_CITY_ST_RE = re.compile(
    r",\s*(?:[A-Za-z .'-]+,\s*)?(?:D\.?C\.?|" + "|".join(sorted(US_STATE_CODES)) + r")(?:\s+\d{5}(?:-\d{4})?)?\s*$"
)
_PAREN_ACRONYM_RE = re.compile(r"\s*\([^)]{1,24}\)")
_ORG_LEGAL_SUFFIX_RE = re.compile(
    r"(?:\s*,?\s*\b(?:inc|incorporated|llc|llp|pllc|lp|corp|corporation|co|company|pc|pa|ltd|limited|plc|n\.?a\.?)\b\.?)+\s*$",
    re.IGNORECASE,
)

# --- Stratum 2A-6: FEC Federal Candidate political office cue & common-surname guard ---

_FEC_POLITICAL_OFFICE_RE = re.compile(
    r"(?i)\b(?:"
    r"governor|lieutenant\s+governor|lt\.?\s*governor"
    r"|attorney\s+general|secretary\s+of\s+state"
    r"|(?:state|city|county)\s+(?:treasurer|auditor|comptroller)"
    r"|(?:treasurer|comptroller)\b(?=[^.;]{0,50}\b(?:state|city|county|commonwealth)\b)"
    r"|mayor|vice\s+mayor|county\s+executive|county\s+commissioner|county\s+supervisor|board\s+of\s+supervisors|board\s+of\s+freeholders|freeholder|select(?:man|woman)"
    r"|(?:first|second|third|fourth|fifth|district)?\s*commissioner\b(?=[^.;]{0,60}\b(?:county|district|insurance|tax|railroad|agriculture|public\s+service)\b)"
    r"|commissioner\s+of\s+(?:insurance|agriculture|labor|revenue|tax|elections)"
    r"|supervisor\b(?=[^.;]{0,50}\bcounty\b)"
    r"|city\s+council(?:man|woman|member)?|council(?:man|woman|member)|alderman|borough\s+president"
    r"|state\s+senator|state\s+senate|state\s+representative|state\s+house|state\s+assembly(?:man|woman|member)?|assembly(?:member|man|woman)"
    r"|state\s+delegate|delegate\s+to\s+the|house\s+of\s+delegates|general\s+assembly|state\s+legislat(?:or|ure)"
    r"|minority\s+leader|majority\s+leader|speaker\s+of\s+the\s+(?:house|assembly)"
    r"|county\s+judge|judge/executive|adjutant\s+general|board\s+of\s+elections"
    r"|u\.?s\.?\s+senator|united\s+states\s+senator|u\.?s\.?\s+representative|united\s+states\s+representative"
    r"|senator|congressman|congresswoman|member\s+of\s+congress|resident\s+representative|candidate\s+for"
    r"|representative\b(?=[^.;]{0,60}\b(?:house\s+of\s+representatives|congressional\s+district|state\s+legislature|general\s+assembly|house\s+district)\b)"
    r"|republican\s+(?:party|national\s+committee|state\s+committee|central\s+committee)"
    r"|democratic\s+(?:party|national\s+committee|state\s+committee|central\s+committee)"
    r"|libertarian\s+party|green\s+party|party\s+chair(?:man|woman|person)?"
    r"|district\s+attorney|prosecuting\s+attorney|county\s+attorney|sheriff|superintendent\s+of\s+public\s+instruction"
    r"|public\s+service\s+commissioner|railroad\s+commissioner|railroad\s+commission|insurance\s+commissioner|agriculture\s+commissioner|tax\s+commissioner"
    r"|u\.?s\.?\s+attorney|ambassador|secretary\s+of\s+(?:defense|state|treasury|interior|agriculture|commerce|labor|energy|education|transportation|veterans\s+affairs|homeland\s+security|health\s+and\s+human\s+services|housing\s+and\s+urban\s+development)"
    r")\b",
)

_FEC_NON_POLITICAL_CIVIL_SERVICE_RE = re.compile(
    r"(?i)\b(?:detective|police\s+officer|patrolman|trooper|sergeant|corporal|firefighter|paramedic|school\s+teacher|principal|registered\s+nurse)\b"
)
_ON_BEHALF_OF_CLAUSE_RE = re.compile(r"(?i)(?:[;,]\s*|\s+)on\s+behalf\s+of\b.*$")
_FEC_STAFFER_EXCLUSION_RE = re.compile(
    r"(?i)\b(?:"
    r"(?:special|executive|deputy|senior|legislative|press|administrative)\s+assistant\s+to\b"
    r"|chief\s+of\s+staff\s+(?:to|for)\b"
    r"|office\s+of\s+the\s+(?:governor|mayor|attorney\s+general|lieutenant\s+governor|secretary\s+of\s+state)\b"
    r"|first\s+lady\b|second\s+lady\b|spouse\s+of\b|aide\s+to\b|advisor\s+to\b|adviser\s+to\b|counsel\s+to\b"
    r"|director\s+of\s+(?:communications|policy|legislative|intergovernmental)\s+(?:for|to)\s+(?:the\s+)?(?:governor|mayor)\b"
    r"|representing\s+(?:the\s+)?(?:governor|mayor|senator|representative|hon\.)"
    r")"
)
_FEC_STATEWIDE_OR_MAYOR_RE = re.compile(
    r"(?i)\b(?:"
    r"governor|lieutenant\s+governor|lt\.?\s*governor"
    r"|attorney\s+general|secretary\s+of\s+state"
    r"|state\s+(?:treasurer|auditor|comptroller)"
    r"|mayor|vice\s+mayor"
    r"|u\.?s\.?\s+senator|united\s+states\s+senator|u\.?s\.?\s+representative|united\s+states\s+representative"
    r")\b"
)
_FEC_FORMER_GOV_RE = re.compile(r"(?i)\bformer\s+governor\b")
_QUOTED_NICKNAME_RE = re.compile(
    r'(?:``|")([A-Za-z][A-Za-z.\s-]{1,20}?)(?:\'\'|")'
    r"|``([A-Za-z]{2,18})(?=\s|$)"
    r"|(?:^|\s)'([A-Za-z]{2,18})'(?=\s|$)"
)
_GENERATIONAL_SUFFIXES: frozenset[str] = frozenset({"jr", "sr", "ii", "iii", "iv"})
_FEC_ALIAS_STOP_TOKENS: frozenset[str] = frozenset({
    "mr", "mrs", "ms", "miss", "dr", "hon", "honorable", "rev", "reverend",
    "rep", "sen", "gov", "governor", "senator", "representative", "congressman",
    "congresswoman", "judge", "mayor", "jr", "sr", "ii", "iii", "iv", "md", "phd", "esq",
})

# Top-100 US Census surnames requiring tighter anti-homonym corroboration in Stratum 2A-6 (FEC)
# whenever witness & candidate do not share a middle initial.
_COMMON_US_SURNAMES: frozenset[str] = frozenset({
    "smith", "johnson", "williams", "brown", "jones", "garcia", "miller", "davis", "rodriguez",
    "martinez", "hernandez", "lopez", "gonzalez", "wilson", "anderson", "thomas", "taylor", "moore",
    "jackson", "martin", "lee", "perez", "thompson", "white", "harris", "sanchez", "clark", "ramirez",
    "lewis", "robinson", "walker", "young", "allen", "king", "wright", "scott", "torres", "nguyen",
    "hill", "flores", "green", "adams", "nelson", "baker", "hall", "rivera", "campbell", "mitchell",
    "carter", "roberts", "gomez", "phillips", "evans", "turner", "diaz", "parker", "cruz", "edwards",
    "collins", "reyes", "stewart", "morris", "morales", "murphy", "cook", "rogers", "gutierrez",
    "ortiz", "morgan", "cooper", "peterson", "bailey", "reed", "kelly", "howard", "ramos", "kim",
    "cox", "ward", "richardson", "watson", "brooks", "chavez", "wood", "james", "bennett", "gray",
    "mendoza", "ruiz", "hughes", "price", "alvarez", "castillo", "sanders", "patel", "myers", "long",
    "ross", "foster", "jimenez", "bell",
})
_MAJOR_FEC_PARTIES: frozenset[str] = frozenset({"DEM", "REP"})
FEC_COMMON_SURNAME_MAX_YEAR_GAP = 12


# --- Data structures ------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SpinePersonTarget:
    """One active ``publishable`` non-quarantined ``seed-v34`` target entity."""

    person_id: str
    primary_role: str
    canonical_name: str
    birth_year: int | None
    target_system: str
    target_identifier: str


@dataclass(slots=True)
class BioguideTarget:
    """Active publishable ``bioguide`` target enriched with ``P1`` biographical/term metadata."""

    person_id: str
    bioguide_id: str
    primary_role: str
    canonical_name: str
    normalized: sdp.NormalizedPersonName
    nickname: str | None
    birth_year: int | None
    death_year: int | None
    first_term_start: int | None
    latest_term_end: int | None
    states: frozenset[str]
    chambers: frozenset[str] = field(default_factory=frozenset)


@dataclass(slots=True)
class NomineeTarget:
    """Active publishable ``senate_nomination`` target entity grouping all its parsed nominations."""

    person_id: str
    anchor_nomination_id: str
    primary_role: str
    canonical_name: str
    records: list[NominationRecord]
    middle_initials: set[str]
    all_norms: list[sdp.NormalizedPersonName]


@dataclass(slots=True)
class CourtListenerTarget:
    """Active publishable ``courtlistener_person`` target enriched with ``CL-SCDB`` & ``FJC`` metadata."""

    person_id: str
    cl_person_id: str
    primary_role: str
    canonical_name: str
    normalized: sdp.NormalizedPersonName
    birth_year: int | None
    death_year: int | None
    min_start_year: int | None
    judicial_bucket: str | None
    qualifying_courts: str | None


@dataclass(slots=True)
class LdaPersonTarget:
    """Active publishable ``lda_lobbyist`` target grouping ALL its LDA IDs, orgs, and covered agencies."""

    person_id: str
    anchor_lda_id: str
    primary_role: str
    canonical_name: str
    last_names: set[str]
    given_names: set[str]
    nicknames: set[str]
    middles: set[str]
    middle_initials: set[str]
    suffixes: set[str]
    registrant_orgs: set[str]
    client_orgs: set[str]
    covered_se_orgs: set[str]
    min_filing_year: int | None
    max_filing_year: int | None
    reg_org_toks: list[tuple[str, frozenset[str]]] | None = None
    reg_tok_index: dict[str, list[int]] | None = None
    cli_org_toks: list[tuple[str, frozenset[str]]] | None = None
    cli_tok_index: dict[str, list[int]] | None = None

    def ensure_org_indexes(self) -> None:
        if self.reg_org_toks is None:
            r_toks: list[tuple[str, frozenset[str]]] = []
            r_idx: dict[str, list[int]] = defaultdict(list)
            for org in sorted(self.registrant_orgs):
                if len(org) < 4 or org in GENERIC_ORGS:
                    continue
                toks = extract_non_geo_core_tokens(org)
                if len(toks) >= 2 and toks not in GENERIC_TOKEN_PAIRS:
                    pos = len(r_toks)
                    r_toks.append((org, toks))
                    for t in toks:
                        r_idx[t].append(pos)
            self.reg_org_toks = r_toks
            self.reg_tok_index = dict(r_idx)
        if self.cli_org_toks is None:
            c_toks: list[tuple[str, frozenset[str]]] = []
            c_idx: dict[str, list[int]] = defaultdict(list)
            for org in sorted(self.client_orgs):
                if len(org) < 4 or org in GENERIC_ORGS:
                    continue
                toks = extract_non_geo_core_tokens(org)
                if len(toks) >= 2 and toks not in GENERIC_TOKEN_PAIRS:
                    pos = len(c_toks)
                    c_toks.append((org, toks))
                    for t in toks:
                        c_idx[t].append(pos)
            self.cli_org_toks = c_toks
            self.cli_tok_index = dict(c_idx)


@dataclass(slots=True)
class FecPersonTarget:
    """Active publishable ``fec_candidate`` target grouping ALL its FEC IDs, states, cycles & P1 guard."""

    person_id: str
    anchor_fec_id: str
    primary_role: str
    canonical_name: str
    bioguide_id: str | None
    birth_year: int | None
    death_year: int | None
    p1_first_term_start: int | None
    p1_latest_term_end: int | None
    given_names: set[str]
    last_names: set[str]
    middles: set[str]
    full_middles: set[str]
    middle_initials: set[str]
    suffixes: set[str]
    states: set[str]
    parties: set[str]
    cycles: set[int]
    min_cycle: int | None
    max_cycle: int | None
    nicknames: set[str] = field(default_factory=set)


@dataclass(frozen=True, slots=True)
class WitnessLinksV2Bundle:
    """Verified ``WITNESS-LINKS-V2`` bundle loaded from ``Pins`` or a local directory."""

    bioguide_recovery: pa.Table
    former_moc: pa.Table
    nominee_position: pa.Table
    courtlistener: pa.Table
    lda: pa.Table
    fec_candidate: pa.Table
    sources: frozenset[str]
    source_sha_by_table: Mapping[str, str]
    source_name_by_table: Mapping[str, str]
    audit_sha_by_name: Mapping[str, str]
    fetched_at: datetime

    def table_by_key(self, key: str) -> pa.Table:
        return getattr(self, key)


@dataclass(slots=True)
class WitnessLinksV2Landing:
    """Integrator-3-ready link-only landing structures (strictly ``+0`` new ledger IDs)."""

    ct_identifiers: list[dict[str, Any]] = field(default_factory=list)
    ct_judgements: list[dict[str, Any]] = field(default_factory=list)
    claims: pa.Table = field(default_factory=lambda: _empty_table(BUNDLE_CLAIMS_SCHEMA))
    new_person_specs: tuple[dict[str, Any], ...] = ()
    sources: frozenset[str] = field(default_factory=frozenset)
    stats: Counter[str] = field(default_factory=Counter)


# --- Validation & normalization helpers -----------------------------------------------------------


def _empty_table(schema: pa.Schema) -> pa.Table:
    return pa.table([pa.array([], type=f.type) for f in schema], schema=schema)


def validate_courtlistener_person_id(raw: str) -> str:
    """Validate and return a canonical ``courtlistener_person`` ID via RefSpec."""
    return CourtListenerPersonIdKey.parse(str(raw).strip()).canonical_id


def validate_lda_lobbyist_id(raw: str) -> str:
    """Validate and return a canonical ``lda_lobbyist`` ID via RefSpec."""
    return LdaLobbyistIdKey.parse(str(raw).strip()).canonical_id


def validate_target_identifier(system: str, raw: str) -> str:
    """Dispatch RefSpec validation for any Wave 2A target identifier system."""
    if system == SYSTEM_BIOGUIDE:
        return validate_bioguide_id(raw)
    if system == SYSTEM_NOMINATION:
        return validate_senate_nomination_id(raw)
    if system == SYSTEM_COURTLISTENER:
        return validate_courtlistener_person_id(raw)
    if system == SYSTEM_LDA:
        return validate_lda_lobbyist_id(raw)
    if system == SYSTEM_FEC:
        val, err = validate_fec_candidate_id(raw)
        if val is None:
            raise ValueError(f"Invalid fec_candidate identifier {raw!r}: {err}")
        return val
    raise ValueError(f"Unsupported Wave 2A target system: {system!r}")


def strip_trailing_credentials(name: str) -> str:
    """Strip trailing academic/professional/military credentials before person-name normalization."""
    s = _clean_str(name)
    while s:
        nxt = _TRAILING_CREDENTIAL_RE.sub("", s).strip(" ,;")
        if nxt == s:
            break
        s = nxt
    return s


def normalize_witness_name(raw: str) -> sdp.NormalizedPersonName:
    """Strip trailing credentials and normalize one CT witness name."""
    cleaned = strip_trailing_credentials(raw)
    return sdp.normalize_person_name(cleaned or raw)


def extract_quoted_nicknames(raw_name: str | None) -> set[str]:
    """Extract lowercase alpha quoted nicknames (e.g. ``"Beau"``, `` ``Bob'' ``, `` ``Butch ``) from a raw name."""
    if not raw_name:
        return set()
    out: set[str] = set()
    for m in _QUOTED_NICKNAME_RE.finditer(raw_name):
        frag = m.group(1) or m.group(2) or m.group(3) or ""
        for tok in re.findall(r"[A-Za-z]+", frag.lower()):
            if len(tok) >= 2 and tok not in _FEC_ALIAS_STOP_TOKENS:
                out.add(tok)
    return out


def _extract_fec_alias_tokens(raw_name: str | None, last_names: set[str]) -> set[str]:
    """Extract lowercase given/nickname alias tokens from a raw FEC candidate name or alias."""
    if not raw_name:
        return set()
    out = extract_quoted_nicknames(raw_name)
    for tok in re.findall(r"[A-Za-z]+", raw_name.lower()):
        if len(tok) >= 2 and tok not in _FEC_ALIAS_STOP_TOKENS and tok not in last_names:
            out.add(tok)
    return out


def _norm_org_states(norm_org: str) -> set[str]:
    """Extract US state codes named in an already-normalized LDA org string."""
    if not norm_org:
        return set()
    padded = f" {norm_org} "
    found: set[str] = set()
    for pat, code in _NORM_STATE_NAME_PATTERNS:
        if pat in padded:
            found.add(code)
            padded = padded.replace(pat, " ")
    return found


def extract_states_from_text(*texts: str | None) -> set[str]:
    """Extract canonical 2-letter US state codes from witness metadata with strict Washington/DC guards."""
    out: set[str] = set()
    for raw in texts:
        if not raw or not raw.strip():
            continue
        txt = raw.strip()
        # 1. Explicit district / party-state / trailing `, ST` abbreviations (case-sensitive on uppercase!).
        m_only = _STATE_ONLY_ABBR_RE.match(txt)
        if m_only and m_only.group(1) in US_STATE_CODES:
            out.add(m_only.group(1))
            continue
        for m in _STATE_PARTY_DISTRICT_RE.finditer(txt):
            code = m.group(1) or m.group(2) or m.group(3)
            if code and code in US_STATE_CODES:
                out.add(code)
        # 2. Multi-word states first (before scrubbing Washington/Kansas City).
        low = txt.lower()
        for multi in (
            "west virginia", "new mexico", "new york", "new jersey", "new hampshire",
            "north carolina", "south carolina", "north dakota", "south dakota",
            "rhode island", "district of columbia", "puerto rico", "american samoa",
            "u.s. virgin islands", "virgin islands", "northern mariana islands",
        ):
            if re.search(rf"\b{re.escape(multi)}\b", low):
                out.add(US_STATE_NAME_TO_CODE[multi])
        # 3. Single-word state names on scrubbed text (prevents "Washington, DC" -> WA, "George Washington" -> WA,
        #    "Kansas City, MO" -> KS, "West Virginia" -> VA, "New York" -> etc.).
        scrubbed = _STATE_DC_WASH_SCRUB_RE.sub(" ", txt)
        for m in _STATE_FULL_RE.finditer(scrubbed):
            code = US_STATE_NAME_TO_CODE.get(m.group(1).lower())
            if code:
                out.add(code)
    return out


def is_former_moc_cue(position: str | None, organization: str | None, on_behalf_of: str | None = None) -> bool:
    """Return True when witness metadata explicitly indicates a former/current federal Member of Congress."""
    text = f"{position or ''} {organization or ''} {on_behalf_of or ''}".strip()
    if not text:
        return False
    if _MOC_EXCLUSION_RE.search(text):
        return False
    return bool(_FORMER_MOC_CUE_RE.search(text))


def infer_federal_office_se_org(
    position: str | None,
    organization: str | None,
    on_behalf_of: str | None,
    *,
    catalog_ref: CatalogReference,
    allow_org_resolve: bool = True,
) -> tuple[str | None, str]:
    """Infer a federal agency ``se_org_id`` from witness ``position`` / ``organization`` with state-office guards."""
    pos_txt = _ACCOMPANIED_BY_RE.sub("", _clean_str(position)).strip()
    org_txt = _ACCOMPANIED_BY_RE.sub("", _clean_str(organization)).strip()
    obo_txt = _ACCOMPANIED_BY_RE.sub("", _clean_str(on_behalf_of)).strip()
    combined = f"{pos_txt} {org_txt} {obo_txt}".strip()
    if not combined:
        return None, ""
    if _STATE_OFFICE_GUARD_RE.search(combined):
        return None, ""

    # 1. Direct unambiguous federal agency resolution on organization text (when not private/state).
    if allow_org_resolve and org_txt:
        resolved = catalog_ref.resolve_nomination_org(org_txt)
        if resolved is not None and catalog_ref.se_org_kind.get(resolved) == "federal_agency":
            return resolved, "org_text_resolved"

    # 2. Explicit federal Cabinet / agency office regex table on position first, then position + organization.
    for scope_name, text in (("position_office_regex", pos_txt), ("org_office_regex", org_txt)):
        if not text:
            continue
        if _STATE_OFFICE_GUARD_RE.search(text):
            continue
        for rx, slug in OFFICE_TO_SLUG:
            if rx.search(text):
                se_oid = catalog_ref.se_org_slug_to_id.get(slug)
                if se_oid is not None:
                    return se_oid, f"{scope_name}:{slug}"
    return None, ""


def is_wl2_federal_judicial_cue(
    org_kind: str | None,
    position: str | None,
    organization: str | None,
) -> tuple[bool, str]:
    """Return ``(matched, cue_source)`` for federal Article III and non-Article-III judicial witnesses."""
    text = f"{position or ''} {organization or ''}".strip()
    has_explicit_fed = bool(_WL2_EXPLICIT_FEDERAL_COURT_RE.search(text))
    if _WL2_STATE_LOCAL_COURT_RE.search(text) and not has_explicit_fed:
        return False, ""
    if org_kind == "judicial":
        return True, "org_kind:judicial"
    if _WL2_FEDERAL_JUDICIAL_CUE_RE.search(text):
        return True, "federal_judicial_cue"
    return False, ""


def normalize_org_for_lda(raw: str | None) -> str:
    """Normalize an organization string for high-precision LDA registrant/client corroboration."""
    if not raw:
        return ""
    s = str(raw).strip()
    if not s:
        return ""
    s = _PAREN_ACRONYM_RE.sub(" ", s)
    s = _TRAIL_CITY_ST_RE.sub("", s)
    s = s.lower()
    s = s.replace("&", " and ")
    s = re.sub(r"\bu\.?\s*s\.?\b", "united states", s)
    s = _ORG_LEGAL_SUFFIX_RE.sub("", s)
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    if s.startswith("the "):
        s = s[4:].strip()
    s = _ORG_LEGAL_SUFFIX_RE.sub("", s).strip()
    return s


def extract_non_geo_core_tokens(norm_org: str) -> frozenset[str]:
    """Return non-stop, non-geographic core tokens (len >= 2) from a normalized org string."""
    if not norm_org:
        return frozenset()
    return frozenset(
        tok
        for tok in norm_org.split()
        if len(tok) >= 2 and tok not in ORG_STOP_TOKENS and tok not in GEO_TOKENS
    )


def witness_org_candidates_for_lda(
    organization: str | None,
    ct_org_name: str | None,
    on_behalf_of: str | None,
) -> list[str]:
    """Extract distinct non-generic normalized org strings (and valid comma clauses) from a CT witness row."""
    seen: set[str] = set()
    out: list[str] = []

    def _add(val: str | None) -> None:
        norm = normalize_org_for_lda(val)
        if len(norm) >= 4 and norm not in GENERIC_ORGS and norm not in seen:
            seen.add(norm)
            out.append(norm)

    for field_val in (organization, ct_org_name, on_behalf_of):
        if not field_val:
            continue
        _add(field_val)
        # Also test semicolon/comma sub-clauses (e.g. "Vice President, Acme Bio, Washington, DC")
        # strictly filtering out cities, states, and generic phrases.
        for sep in (";", ","):
            if sep in field_val:
                for clause in field_val.split(sep):
                    _add(clause)
    return out


def _given_blocking_keys(given: str) -> set[str]:
    """Return exact O(1) blocking keys for a given name matching ``sdp.given_names_compatible``."""
    if not given:
        return set()
    keys: set[str] = {given}
    if " " not in given:
        keys |= sdp.nicknames_for(given)
        formals = sdp.formal_names_for(given)
        keys |= formals
        if len(formals) == 1:
            keys |= sdp.nicknames_for(next(iter(formals)))
    return keys


def match_lda_org_strings(
    witness_orgs: Sequence[str],
    lda_orgs: set[str],
    *,
    role_tag: str,
    lda_org_toks: Sequence[tuple[str, frozenset[str]]] | None = None,
    lda_tok_index: Mapping[str, Sequence[int]] | None = None,
) -> tuple[str, str] | None:
    """Evaluate strict anti-collision org corroboration between witness orgs and LDA registrant/client orgs.

    Returns ``(corroboration_basis, detail)`` or ``None``.
    """
    if not witness_orgs or not lda_orgs:
        return None

    # 1. Exact normalized match (already excluded GENERIC_ORGS on witness_orgs; also check lda_orgs).
    for w_org in witness_orgs:
        if w_org in lda_orgs and w_org not in GENERIC_ORGS:
            return f"exact_{role_tag}", f"{w_org} == {w_org}"

    # Pre-compute witness non-geo core tokens once (re-enforcing GENERIC_ORGS for standalone callers).
    w_parsed = [
        (w_org, f" {w_org} ", extract_non_geo_core_tokens(w_org))
        for w_org in witness_orgs
        if len(w_org) >= 4 and w_org not in GENERIC_ORGS
    ]
    w_parsed = [(w_org, w_pad, toks) for w_org, w_pad, toks in w_parsed if len(toks) >= 2 and toks not in GENERIC_TOKEN_PAIRS]
    if not w_parsed:
        return None

    if lda_org_toks is None:
        org_toks_list: list[tuple[str, frozenset[str]]] = []
        for l_org in lda_orgs:
            if len(l_org) < 4 or l_org in GENERIC_ORGS:
                continue
            l_toks = extract_non_geo_core_tokens(l_org)
            if len(l_toks) >= 2 and l_toks not in GENERIC_TOKEN_PAIRS:
                org_toks_list.append((l_org, l_toks))
        lda_org_toks = org_toks_list

    if not lda_org_toks:
        return None

    best_contain: tuple[str, str] | None = None
    best_tok: tuple[float, int, str, str] | None = None

    for w_org, w_pad, w_toks in w_parsed:
        if lda_tok_index is not None:
            # Count how many witness core tokens hit each candidate LDA org; only >= 2 can ever match!
            hit_counts: Counter[int] = Counter()
            for tok in w_toks:
                for idx in lda_tok_index.get(tok, ()):
                    hit_counts[idx] += 1
            cand_indices = (idx for idx, cnt in hit_counts.items() if cnt >= 2)
        else:
            cand_indices = range(len(lda_org_toks))

        for idx in cand_indices:
            l_org, l_toks = lda_org_toks[idx]
            shared = w_toks & l_toks
            if len(shared) < 2 or shared in GENERIC_TOKEN_PAIRS:
                continue

            # 2. Word-boundary containment (strings are normalized [a-z0-9 ] so padded substring is exact word-boundary!).
            l_pad = f" {l_org} "
            if (len(w_org) <= len(l_org) and w_pad in l_pad) or (len(l_org) < len(w_org) and l_pad in w_pad):
                if best_contain is None:
                    best_contain = (f"contain_{role_tag}", f"{w_org} ~ {l_org}")
                continue

            # 3. Core token overlap (Jaccard >= 0.67 on >= 2 non-geo core tokens, OR >= 3 exact subset).
            union_n = len(w_toks | l_toks)
            jacc = len(shared) / union_n if union_n else 0.0
            is_subset_3 = len(shared) >= 3 and (w_toks <= l_toks or l_toks <= w_toks)
            if jacc >= 0.67 or is_subset_3:
                if len(shared) == 2:
                    w_st = _norm_org_states(w_org)
                    l_st = _norm_org_states(l_org)
                    if w_st and l_st and not (w_st & l_st):
                        continue
                    if (w_st and not l_st and _NATIONAL_ORG_RE.search(l_org)) or (
                        l_st and not w_st and _NATIONAL_ORG_RE.search(w_org)
                    ):
                        continue
                cand = (jacc, len(shared), f"tok_{role_tag}", f"{w_org} ~ {l_org} (shared={sorted(shared)})")
                if best_tok is None or (cand[0], cand[1]) > (best_tok[0], best_tok[1]):
                    best_tok = cand

    if best_contain is not None:
        return best_contain
    if best_tok is not None:
        return best_tok[2], best_tok[3]
    return None


def _domain_brand_tokens(domain: str) -> str:
    """Extract clean root brand label from a work email domain (excluding consumer and .gov domains)."""
    dom = domain.strip().lower()
    if not dom or dom in _CONSUMER_EMAIL_DOMAINS or dom.endswith(".gov") or dom.endswith(".mil"):
        return ""
    parts = dom.split(".")
    if len(parts) < 2:
        return ""
    root = parts[-2]
    if len(root) < 4 or root in {"mail", "email", "info", "news", "home", "work", "corp", "group", "assoc"}:
        return ""
    return root


def _temporal_gap(year: int | None, lo: int | None, hi: int | None) -> int | None:
    """Compute signed distance from ``year`` to closed interval ``[lo, hi]`` (0 when inside)."""
    if year is None or lo is None or hi is None:
        return None
    if lo <= year <= hi:
        return 0
    return year - lo if year < lo else year - hi


def _given_compatible_with_nicknames(
    w_given: str,
    target_givens: Iterable[str],
    target_nicknames: Iterable[str] = (),
) -> tuple[bool, bool]:
    """Return ``(compatible, is_exact)`` using ``spicy_docs_persons`` nicknames + explicit nickname list."""
    if not w_given:
        return False, False
    for tg in target_givens:
        if tg and w_given == tg:
            return True, True
    for tn in target_nicknames:
        if tn and w_given == tn:
            return True, False
    for tg in target_givens:
        if tg and sdp.given_names_compatible(w_given, tg, allow_nicknames=True, allow_initial=False):
            return True, False
    for tn in target_nicknames:
        if tn and sdp.given_names_compatible(w_given, tn, allow_nicknames=True, allow_initial=False):
            return True, False
    return False, False


def _middles_compatible_with_set(w_middle: str, target_middles: Iterable[str]) -> bool:
    if not w_middle:
        return True
    for tm in target_middles:
        if tm and sdp.middle_names_conflict(w_middle, tm):
            return False
    return True


def _suffixes_compatible_with_set(w_suffix: str, target_suffixes: Iterable[str]) -> bool:
    if not w_suffix:
        return True
    for ts in target_suffixes:
        if ts and sdp.suffixes_conflict(w_suffix, ts):
            return False
    return True


# --- Live Catalog + Upstream Reference Loader -----------------------------------------------------


@dataclass(slots=True)
class WitnessLinksV2Context:
    """All read-only live spine targets, exclusions, and upstream reference tables for Wave 2A."""

    catalog_ref: CatalogReference
    quarantined_person_ids: frozenset[str]
    bioguide_targets: dict[str, BioguideTarget]  # bioguide_id -> BioguideTarget
    bioguide_by_last: dict[str, list[BioguideTarget]]
    nominee_targets_by_last: dict[str, list[NomineeTarget]]
    cl_targets_by_fl: dict[tuple[str, str], list[CourtListenerTarget]]
    lda_targets_by_gl: dict[tuple[str, str], list[LdaPersonTarget]]
    fec_targets_by_gl: dict[tuple[str, str], list[FecPersonTarget]]
    spine_fl_middles: dict[tuple[str, str], set[str]]  # (given_canon, last) -> observed middle initials on civic spine
    canary_work_domains_by_wk: dict[str, tuple[str, ...]]
    input_receipts: list[dict[str, Any]]


def _record_input_receipt(path: Path, role: str) -> dict[str, Any]:
    return {
        "name": role,
        "path": path.name,
        "sha256": sha256_file(path),
        "bytes": path.stat().st_size,
    }


def _canonical_given_key(given: str) -> str:
    """Canonical given-name key for ``spine_fl_middles`` homonym checks (maps Mike->michael, Bob->robert, etc.)."""
    if not given:
        return ""
    formals = sdp.formal_names_for(given)
    if formals:
        return min(formals)
    return given


def load_witness_links_v2_context(
    *,
    catalog_linked_dir: Path,
    ct_raw_dir: Path,
    p1_people_path: Path | None = None,
    p2_voteview_path: Path | None = None,
    cl_non_a3_path: Path | None = None,
    cl_court_people_path: Path | None = None,
    cl_fjc_bridge_path: Path | None = None,
    lda_filings_path: Path | None = None,
    lda_act_lob_path: Path | None = None,
    lda_former_edges_path: Path | None = None,
    fec_people_path: Path | None = None,
    fec_raw_history_path: Path | None = None,
    dedupe_signals_path: Path | None = None,
) -> WitnessLinksV2Context:
    """Load live ``seed-v34`` targets and all read-only upstream tables for Wave 2A."""
    linked_dir = (
        catalog_linked_dir / "tables" / "linked"
        if (catalog_linked_dir / "tables" / "linked").is_dir()
        else catalog_linked_dir
    )
    fjc_judges_path = ct_raw_dir / "fjc_judges.parquet"
    catalog_ref = build_catalog_reference(
        linked_dir,
        fjc_judges_path=fjc_judges_path if fjc_judges_path.is_file() else None,
    )

    input_receipts: list[dict[str, Any]] = []
    for fname in (
        "witnesses.parquet",
        "people.parquet",
        "meetings.parquet",
        "witness_organizations.parquet",
        "organizations.parquet",
        "organization_ids.parquet",
        "nominations.parquet",
        "fjc_judges.parquet",
    ):
        fpath = ct_raw_dir / fname
        if fpath.is_file():
            input_receipts.append(_record_input_receipt(fpath, f"ct_raw:{fname}"))
    for label, opt_path in (
        ("p1_people", p1_people_path),
        ("p2_voteview", p2_voteview_path),
        ("cl_non_a3", cl_non_a3_path),
        ("cl_court_people", cl_court_people_path),
        ("cl_fjc_bridge", cl_fjc_bridge_path),
        ("lda_filings", lda_filings_path),
        ("lda_act_lob", lda_act_lob_path),
        ("lda_former_edges", lda_former_edges_path),
        ("fec_people", fec_people_path),
        ("fec_raw_history", fec_raw_history_path),
    ):
        if opt_path is not None and opt_path.is_file():
            input_receipts.append(_record_input_receipt(opt_path, label))

    people_p = (linked_dir / "people.parquet").as_posix()
    ids_p = (linked_dir / "entity-identifiers.parquet").as_posix()
    labels_p = (linked_dir / "entity-labels.parquet").as_posix()
    queue_p = (linked_dir / "review-queue.parquet").as_posix()

    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '2GB'")

        # 1. Identify EVERY person_id holding ANY held-quarantined identifier OR forbidden system/role!
        quarantined_person_ids = frozenset(
            str(r[0])
            for r in con.execute(f"""
                WITH held_ids AS (
                    SELECT left_source_system AS s, left_source_identifier AS v
                    FROM read_parquet('{queue_p}')
                    WHERE category = 'identity-review-quarantine'
                      AND (disposition IS DISTINCT FROM 'closed'
                           OR ruling IS DISTINCT FROM 'owner-witness-v2-ratified-minted')
                      AND left_source_system IS NOT NULL AND left_source_identifier IS NOT NULL
                    UNION
                    SELECT right_source_system AS s, right_source_identifier AS v
                    FROM read_parquet('{queue_p}')
                    WHERE category = 'identity-review-quarantine'
                      AND (disposition IS DISTINCT FROM 'closed'
                           OR ruling IS DISTINCT FROM 'owner-witness-v2-ratified-minted')
                      AND right_source_system IS NOT NULL AND right_source_identifier IS NOT NULL
                )
                SELECT DISTINCT ei.person_id
                FROM read_parquet('{ids_p}') ei
                JOIN held_ids h ON h.s = ei.source_system AND h.v = ei.source_identifier
                WHERE ei.person_id IS NOT NULL
                UNION
                SELECT DISTINCT ei.person_id
                FROM read_parquet('{ids_p}') ei
                WHERE ei.source_system IN ('sec_person', 'sec_reporting_trust', 'npi')
                  AND ei.person_id IS NOT NULL
            """).fetchall()
        )

        # Load active publishable non-quarantined people metadata once.
        pub_people: dict[str, tuple[str, str, int | None]] = {}
        for pid, cname, role, byear in con.execute(f"""
            SELECT person_id, canonical_name, primary_role, birth_year
            FROM read_parquet('{people_p}')
            WHERE status = 'active'
              AND audience = 'publishable'
              AND primary_role NOT IN ('sec_insider', 'clinician')
        """).fetchall():
            spid = str(pid)
            if spid in quarantined_person_ids:
                continue
            pub_people[spid] = (str(cname), str(role), int(byear) if byear is not None else None)

        # Load active publishable identifiers for our 5 target systems (plus fjc for death-year enrichment).
        idents_by_sys_pid: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
        pid_to_bioguide: dict[str, str] = {}
        for ssys, sid, pid in con.execute(f"""
            SELECT source_system, source_identifier, person_id
            FROM read_parquet('{ids_p}')
            WHERE source_system IN ('bioguide', 'senate_nomination', 'courtlistener_person', 'lda_lobbyist', 'fec_candidate', 'fjc')
              AND valid_through IS NULL
              AND person_id IS NOT NULL
        """).fetchall():
            spid = str(pid)
            if spid not in pub_people:
                continue
            ss = str(ssys)
            sv = str(sid)
            idents_by_sys_pid[ss][spid].append(sv)
            if ss == SYSTEM_BIOGUIDE:
                pid_to_bioguide[spid] = sv

        # Build spine_fl_middles across active publishable civic spine people (legislator/executive/judge)
        # using both canonical_name and entity-labels so FEC homonyms like Mike [O.] Leavitt are caught!
        spine_fl_middles: dict[tuple[str, str], set[str]] = defaultdict(set)
        civic_pids = {
            pid for pid, (_cn, role, _by) in pub_people.items()
            if role in {"legislator", "executive_official", "judge", "non_article_iii_judge"}
        }
        for pid in civic_pids:
            cname = pub_people[pid][0]
            norm = sdp.normalize_person_name(cname)
            mis = _middle_initial_set(norm)
            if mis and norm.effective_given and norm.last:
                spine_fl_middles[(_canonical_given_key(norm.effective_given), norm.last)] |= mis
                spine_fl_middles[(norm.effective_given, norm.last)] |= mis
        for eid, lbl in con.execute(f"""
            SELECT entity_id, label FROM read_parquet('{labels_p}')
            WHERE entity_kind = 'person' AND label IS NOT NULL
        """).fetchall():
            seid = str(eid)
            if seid not in civic_pids:
                continue
            norm = sdp.normalize_person_name(str(lbl))
            mis = _middle_initial_set(norm)
            if mis and norm.effective_given and norm.last:
                spine_fl_middles[(_canonical_given_key(norm.effective_given), norm.last)] |= mis
                spine_fl_middles[(norm.effective_given, norm.last)] |= mis

        # --- Enrich Bioguide targets (Strata 1, 2, and 6 P1 guard) ---
        p1_meta: dict[str, dict[str, Any]] = {}
        if p1_people_path is not None and p1_people_path.is_file():
            for row in con.execute(f"""
                SELECT source_identifier, name_first, name_middle, name_last, name_suffix,
                       name_nickname, birth_date, death_date, first_term_start, latest_term_end,
                       latest_term_state, latest_term_type
                FROM read_parquet('{p1_people_path.as_posix()}')
                WHERE source_system = 'bioguide' AND source_identifier IS NOT NULL
            """).fetchall():
                bid = str(row[0]).strip()
                p1_meta[bid] = {
                    "first": _clean_str(row[1]),
                    "middle": _clean_str(row[2]),
                    "last": _clean_str(row[3]),
                    "suffix": _clean_str(row[4]),
                    "nickname": _clean_str(row[5]).lower() or None,
                    "birth_year": _extract_year(row[6]),
                    "death_year": _extract_year(row[7]),
                    "first_term_start": _extract_year(row[8]),
                    "latest_term_end": _extract_year(row[9]),
                    "latest_term_state": _clean_str(row[10]).upper() or None,
                    "latest_term_type": _clean_str(row[11]).lower() or None,
                }

        p2_states_by_bio: dict[str, set[str]] = defaultdict(set)
        p2_chambers_by_bio: dict[str, set[str]] = defaultdict(set)
        if p2_voteview_path is not None and p2_voteview_path.is_file():
            for bid, states_str, chambers_str in con.execute(f"""
                SELECT bioguide_id, states, chambers FROM read_parquet('{p2_voteview_path.as_posix()}')
                WHERE bioguide_id IS NOT NULL
            """).fetchall():
                sbid = str(bid).strip()
                if states_str:
                    for st in re.findall(r"[A-Z]{2}", str(states_str).upper()):
                        if st in US_STATE_CODES:
                            p2_states_by_bio[sbid].add(st)
                if chambers_str:
                    ch_low = str(chambers_str).lower()
                    if "senate" in ch_low:
                        p2_chambers_by_bio[sbid].add("sen")
                    if "house" in ch_low:
                        p2_chambers_by_bio[sbid].add("rep")

        bioguide_targets: dict[str, BioguideTarget] = {}
        bioguide_by_last: dict[str, list[BioguideTarget]] = defaultdict(list)
        for pid, bids in idents_by_sys_pid[SYSTEM_BIOGUIDE].items():
            cname, role, byear = pub_people[pid]
            for bid in sorted(bids):
                pm = p1_meta.get(bid, {})
                norm = sdp.normalize_person_name(cname)
                # Enrich middle/suffix from P1 if canonical_name omitted either.
                if (not norm.middle and pm.get("middle")) or (not norm.suffix and pm.get("suffix")):
                    full_p1 = " ".join(x for x in (pm.get("first"), pm.get("middle"), pm.get("last"), pm.get("suffix")) if x)
                    if full_p1:
                        norm = sdp.normalize_person_name(full_p1)
                states: set[str] = set(p2_states_by_bio.get(bid, ()))
                if pm.get("latest_term_state"):
                    states.add(pm["latest_term_state"])
                chambers: set[str] = set(p2_chambers_by_bio.get(bid, ()))
                if pm.get("latest_term_type") in {"sen", "rep"}:
                    chambers.add(pm["latest_term_type"])
                bt = BioguideTarget(
                    person_id=pid,
                    bioguide_id=bid,
                    primary_role=role,
                    canonical_name=cname,
                    normalized=norm,
                    nickname=pm.get("nickname"),
                    birth_year=pm.get("birth_year") or byear,
                    death_year=pm.get("death_year"),
                    first_term_start=pm.get("first_term_start"),
                    latest_term_end=pm.get("latest_term_end"),
                    states=frozenset(states),
                    chambers=frozenset(chambers),
                )
                bioguide_targets[bid] = bt
                if norm.last:
                    bioguide_by_last[norm.last].append(bt)

        # Also update spine_fl_middles with P1 legislator middles!
        for bt in bioguide_targets.values():
            mis = _middle_initial_set(bt.normalized)
            if mis and bt.normalized.effective_given and bt.normalized.last:
                spine_fl_middles[(_canonical_given_key(bt.normalized.effective_given), bt.normalized.last)] |= mis
                spine_fl_middles[(bt.normalized.effective_given, bt.normalized.last)] |= mis
                if bt.nickname:
                    spine_fl_middles[(bt.nickname, bt.normalized.last)] |= mis

        # --- Enrich Senate Nomination targets (Stratum 3) ---
        sn_to_pid: dict[str, str] = {}
        for pid, nids in idents_by_sys_pid[SYSTEM_NOMINATION].items():
            for nid in nids:
                sn_to_pid[nid] = pid

        nominee_targets_by_last: dict[str, list[NomineeTarget]] = defaultdict(list)
        nom_path = ct_raw_dir / "nominations.parquet"
        if nom_path.is_file() and sn_to_pid:
            nom_tbl = pq.read_table(nom_path)
            clusters, _ = dedupe_and_cluster_nominations(nom_tbl, org_resolver=catalog_ref.resolve_nomination_org)
            recs_by_pid: dict[str, list[NominationRecord]] = defaultdict(list)
            for cl in clusters:
                for nr in cl.records:
                    pid = sn_to_pid.get(nr.nomination_id)
                    if pid is not None:
                        recs_by_pid[pid].append(nr)
            for pid, recs in recs_by_pid.items():
                recs.sort(key=lambda r: (r.sort_key, r.nomination_id))
                cname, role, _by = pub_people[pid]
                # Earliest senate_nomination ID on this live seed-v34 person_id.
                anchor_nid = recs[0].nomination_id
                mis: set[str] = set()
                all_norms: list[sdp.NormalizedPersonName] = []
                lasts: set[str] = set()
                for nr in recs:
                    mis |= _middle_initial_set(nr.normalized)
                    all_norms.append(nr.normalized)
                    if nr.normalized.last:
                        lasts.add(nr.normalized.last)
                cn_norm = sdp.normalize_person_name(cname)
                mis |= _middle_initial_set(cn_norm)
                all_norms.append(cn_norm)
                if cn_norm.last:
                    lasts.add(cn_norm.last)
                nt = NomineeTarget(
                    person_id=pid,
                    anchor_nomination_id=anchor_nid,
                    primary_role=role,
                    canonical_name=cname,
                    records=recs,
                    middle_initials=mis,
                    all_norms=all_norms,
                )
                for last in lasts:
                    nominee_targets_by_last[last].append(nt)

        # --- Enrich CourtListener judicial targets (Stratum 4, Daniel Anderl official fields only!) ---
        non_a3_meta: dict[str, tuple[int | None, int | None, str | None, str | None]] = {}
        if cl_non_a3_path is not None and cl_non_a3_path.is_file():
            for aid, by, msy, bucket, courts in con.execute(f"""
                SELECT anchor_identifier, birth_year, min_start_year, judicial_bucket, qualifying_courts
                FROM read_parquet('{cl_non_a3_path.as_posix()}')
            """).fetchall():
                non_a3_meta[str(aid)] = (
                    int(by) if by is not None else None,
                    int(msy) if msy is not None else None,
                    _clean_str(bucket) or None,
                    _clean_str(courts) or None,
                )

        cl_dob_dod: dict[str, tuple[int | None, int | None]] = {}
        if cl_court_people_path is not None and cl_court_people_path.is_file():
            for clid, dob, dod in con.execute(f"""
                SELECT CAST(person_id AS VARCHAR), date_dob, date_dod
                FROM read_parquet('{cl_court_people_path.as_posix()}')
                WHERE person_id IS NOT NULL
            """).fetchall():
                cl_dob_dod[str(clid)] = (_extract_year(dob), _extract_year(dod))

        fjc_birth_death: dict[str, tuple[int | None, int | None]] = {}
        if fjc_judges_path.is_file():
            for nid, by_raw, dy_raw in con.execute(f"""
                SELECT CAST(nid AS VARCHAR), birth_year_raw, death_year_raw
                FROM read_parquet('{fjc_judges_path.as_posix()}')
            """).fetchall():
                fjc_birth_death[str(nid)] = (_extract_year(by_raw), _extract_year(dy_raw))

        cl_to_fjc: dict[str, str] = {}
        if cl_fjc_bridge_path is not None and cl_fjc_bridge_path.is_file():
            for clid, fnid in con.execute(f"""
                SELECT courtlistener_person_id, fjc_nid
                FROM read_parquet('{cl_fjc_bridge_path.as_posix()}')
            """).fetchall():
                cl_to_fjc[str(clid)] = str(fnid)

        cl_targets_by_fl: dict[tuple[str, str], list[CourtListenerTarget]] = defaultdict(list)
        for pid, clids in idents_by_sys_pid[SYSTEM_COURTLISTENER].items():
            cname, role, byear = pub_people[pid]
            clid = sorted(clids, key=lambda x: (int(x) if x.isdigit() else 0, x))[0]
            norm = sdp.normalize_person_name(cname)
            if not (norm.effective_given and norm.last):
                continue
            na_by, na_msy, na_bucket, na_courts = non_a3_meta.get(clid, (None, None, None, None))
            cp_by, cp_dy = cl_dob_dod.get(clid, (None, None))
            fnid = cl_to_fjc.get(clid)
            fjc_by, fjc_dy = fjc_birth_death.get(fnid, (None, None)) if fnid else (None, None)
            best_by = na_by or fjc_by or cp_by or byear
            best_dy = fjc_dy or cp_dy
            clt = CourtListenerTarget(
                person_id=pid,
                cl_person_id=clid,
                primary_role=role,
                canonical_name=cname,
                normalized=norm,
                birth_year=best_by,
                death_year=best_dy,
                min_start_year=na_msy,
                judicial_bucket=na_bucket or ("article_iii" if role == "judge" else role),
                qualifying_courts=na_courts,
            )
            cl_targets_by_fl[(norm.effective_given, norm.last)].append(clt)
            if norm.first and norm.first != norm.effective_given and len(norm.first) >= 2:
                cl_targets_by_fl[(norm.first, norm.last)].append(clt)

        # --- Enrich LDA Lobbyist targets (Stratum 5) ---
        lda_targets_by_gl: dict[tuple[str, str], list[LdaPersonTarget]] = defaultdict(list)
        lda_id_to_pid: dict[str, str] = {}
        lda_targets_by_pid: dict[str, LdaPersonTarget] = {}
        for pid, lids in idents_by_sys_pid[SYSTEM_LDA].items():
            cname, role, _by = pub_people[pid]
            anchor_lid = min(lids, key=lambda x: (int(x) if x.isdigit() else 0, x))
            norm = sdp.normalize_person_name(cname)
            lt = LdaPersonTarget(
                person_id=pid,
                anchor_lda_id=anchor_lid,
                primary_role=role,
                canonical_name=cname,
                last_names={norm.last} if norm.last else set(),
                given_names={norm.effective_given} if norm.effective_given else set(),
                nicknames=set(),
                middles={norm.middle} if norm.middle else set(),
                middle_initials=set(_middle_initial_set(norm)),
                suffixes={norm.suffix} if norm.suffix else set(),
                registrant_orgs=set(),
                client_orgs=set(),
                covered_se_orgs=set(),
                min_filing_year=None,
                max_filing_year=None,
            )
            lda_targets_by_pid[pid] = lt
            for lid in lids:
                lda_id_to_pid[lid] = pid

        if (
            lda_id_to_pid
            and lda_filings_path is not None
            and lda_filings_path.is_file()
            and lda_act_lob_path is not None
            and lda_act_lob_path.is_file()
        ):
            # Register lid -> pid mapping in DuckDB for fast vectorized join over 10.5M activity rows!
            lid_map_tbl = pa.table({
                "lobbyist_id": pa.array(list(lda_id_to_pid.keys()), type=pa.string()),
                "person_id": pa.array(list(lda_id_to_pid.values()), type=pa.string()),
            })
            con.register("lda_lid_map", lid_map_tbl)

            # A. Aggregate observed lobbyist name parts (first, nickname, middle, last, suffix) per person_id.
            for pid, fname, nick, mname, lname, suf in con.execute(f"""
                SELECT DISTINCT
                    m.person_id,
                    trim(a.first_name),
                    trim(a.nickname),
                    trim(a.middle_name),
                    trim(a.last_name),
                    trim(a.suffix)
                FROM read_parquet('{lda_act_lob_path.as_posix()}') a
                JOIN lda_lid_map m ON m.lobbyist_id = CAST(a.lobbyist_id AS VARCHAR)
            """).fetchall():
                lt = lda_targets_by_pid[str(pid)]
                full = " ".join(x for x in (fname, mname, lname, suf) if x)
                if full:
                    n = sdp.normalize_person_name(full)
                    if n.last:
                        lt.last_names.add(n.last)
                    if n.effective_given and not n.is_initial_only_given:
                        lt.given_names.add(n.effective_given)
                    if n.middle:
                        lt.middles.add(n.middle)
                        lt.middle_initials |= _middle_initial_set(n)
                    if n.suffix:
                        lt.suffixes.add(n.suffix)
                if nick:
                    nk = sdp.fold_text(str(nick)).strip()
                    nk = re.sub(r"[^a-z]+", "", nk)
                    if len(nk) >= 2:
                        lt.nicknames.add(nk)

            # B. Aggregate distinct registrant/client orgs & min/max filing years per person_id.
            for pid, reg_name, cli_name, min_fy, max_fy in con.execute(f"""
                SELECT
                    m.person_id,
                    f.registrant_name,
                    f.client_name,
                    MIN(f.filing_year) AS min_fy,
                    MAX(f.filing_year) AS max_fy
                FROM (
                    SELECT DISTINCT filing_uuid, CAST(lobbyist_id AS VARCHAR) AS lobbyist_id
                    FROM read_parquet('{lda_act_lob_path.as_posix()}')
                    WHERE lobbyist_id IS NOT NULL
                ) a
                JOIN lda_lid_map m ON m.lobbyist_id = a.lobbyist_id
                JOIN read_parquet('{lda_filings_path.as_posix()}') f ON f.filing_uuid = a.filing_uuid
                GROUP BY 1, 2, 3
            """).fetchall():
                lt = lda_targets_by_pid[str(pid)]
                r_norm = normalize_org_for_lda(reg_name)
                if len(r_norm) >= 4 and r_norm not in GENERIC_ORGS:
                    lt.registrant_orgs.add(r_norm)
                c_norm = normalize_org_for_lda(cli_name)
                if len(c_norm) >= 4 and c_norm not in GENERIC_ORGS:
                    lt.client_orgs.add(c_norm)
                if min_fy is not None:
                    imi = int(min_fy)
                    lt.min_filing_year = imi if lt.min_filing_year is None else min(lt.min_filing_year, imi)
                if max_fy is not None:
                    ima = int(max_fy)
                    lt.max_filing_year = ima if lt.max_filing_year is None else max(lt.max_filing_year, ima)

        # C. Aggregate covered federal agencies from former_official_edges.parquet.
        if lda_id_to_pid and lda_former_edges_path is not None and lda_former_edges_path.is_file():
            for lid, slug in con.execute(f"""
                SELECT DISTINCT CAST(subject_identifier AS VARCHAR), object_identifier
                FROM read_parquet('{lda_former_edges_path.as_posix()}')
                WHERE subject_system = 'lda_lobbyist'
                  AND object_system = 'federal_agencies'
                  AND subject_identifier IS NOT NULL
                  AND object_identifier IS NOT NULL
            """).fetchall():
                pid = lda_id_to_pid.get(str(lid))
                if pid is None:
                    continue
                se_oid = catalog_ref.se_org_slug_to_id.get(str(slug))
                if se_oid is not None:
                    lda_targets_by_pid[pid].covered_se_orgs.add(se_oid)

        for lt in lda_targets_by_pid.values():
            # Index ONLY targets with at least one corroborating org or covered agency.
            if not (lt.registrant_orgs or lt.client_orgs or lt.covered_se_orgs):
                continue
            gkeys: set[str] = set()
            for g in lt.given_names:
                gkeys |= _given_blocking_keys(g)
            for nk in lt.nicknames:
                gkeys |= _given_blocking_keys(nk)
            for last in lt.last_names:
                for gk in gkeys:
                    lda_targets_by_gl[(gk, last)].append(lt)

        # --- Enrich FEC Federal Candidate targets (Stratum 6, STRICT 11-column non-PII safe read!) ---
        fec_targets_by_gl: dict[tuple[str, str], list[FecPersonTarget]] = defaultdict(list)
        fec_id_to_pid: dict[str, str] = {}
        fec_targets_by_pid: dict[str, FecPersonTarget] = {}
        for pid, cids in idents_by_sys_pid[SYSTEM_FEC].items():
            cname, role, byear = pub_people[pid]
            anchor_cid = min(cids)
            bio_id = pid_to_bioguide.get(pid)
            bt = bioguide_targets.get(bio_id) if bio_id else None
            norm = sdp.normalize_person_name(cname)
            ft_given = {norm.effective_given} if norm.effective_given and not norm.is_initial_only_given else set()
            ft_last = {norm.last} if norm.last else set()
            ft_mid = {norm.middle} if norm.middle else set()
            ft_fmid = {norm.middle} if norm.middle and len(norm.middle) >= 2 else set()
            ft_mi = set(_middle_initial_set(norm))
            ft_suf = {norm.suffix} if norm.suffix else set()
            ft_nicks: set[str] = _extract_fec_alias_tokens(cname, ft_last)
            if bt is not None:
                if bt.normalized.effective_given and not bt.normalized.is_initial_only_given:
                    ft_given.add(bt.normalized.effective_given)
                if bt.normalized.last:
                    ft_last.add(bt.normalized.last)
                if bt.normalized.middle:
                    ft_mid.add(bt.normalized.middle)
                    ft_mi |= _middle_initial_set(bt.normalized)
                    if len(bt.normalized.middle) >= 2:
                        ft_fmid.add(bt.normalized.middle)
                if bt.normalized.suffix:
                    ft_suf.add(bt.normalized.suffix)
                if bt.nickname:
                    ft_nicks.add(bt.nickname)
            ft = FecPersonTarget(
                person_id=pid,
                anchor_fec_id=anchor_cid,
                primary_role=role,
                canonical_name=cname,
                bioguide_id=bio_id,
                birth_year=(bt.birth_year if bt else None) or byear,
                death_year=(bt.death_year if bt else None),
                p1_first_term_start=(bt.first_term_start if bt else None),
                p1_latest_term_end=(bt.latest_term_end if bt else None),
                given_names=ft_given,
                last_names=ft_last,
                middles=ft_mid,
                full_middles=ft_fmid,
                middle_initials=ft_mi,
                suffixes=ft_suf,
                states=set(bt.states) if bt else set(),
                parties=set(),
                cycles=set(),
                min_cycle=None,
                max_cycle=None,
                nicknames=ft_nicks,
            )
            fec_targets_by_pid[pid] = ft
            for cid in cids:
                fec_id_to_pid[cid] = pid

        if fec_targets_by_pid and fec_people_path is not None and fec_people_path.is_file():
            for aid, aliases, min_c, max_c, states_s, parties_s in con.execute(f"""
                SELECT anchor_identifier, aliases, min_cycle, max_cycle, states, parties
                FROM read_parquet('{fec_people_path.as_posix()}')
            """).fetchall():
                pid = fec_id_to_pid.get(str(aid))
                if pid is None:
                    continue
                ft = fec_targets_by_pid[pid]
                if states_s:
                    for st in re.findall(r"[A-Z]{2}", str(states_s).upper()):
                        if st in US_STATE_CODES:
                            ft.states.add(st)
                if parties_s:
                    for pt in re.findall(r"[A-Z0-9]+", str(parties_s).upper()):
                        if pt:
                            ft.parties.add(pt)
                if min_c is not None:
                    imc = int(min_c)
                    ft.cycles.add(imc)
                    ft.min_cycle = imc if ft.min_cycle is None else min(ft.min_cycle, imc)
                if max_c is not None:
                    imxc = int(max_c)
                    ft.cycles.add(imxc)
                    ft.max_cycle = imxc if ft.max_cycle is None else max(ft.max_cycle, imxc)
                for al in aliases or ():
                    if al:
                        an = sdp.normalize_person_name(str(al))
                        if an.effective_given and not an.is_initial_only_given:
                            ft.given_names.add(an.effective_given)
                        if an.last:
                            ft.last_names.add(an.last)
                        if an.middle:
                            ft.middles.add(an.middle)
                            ft.middle_initials |= _middle_initial_set(an)
                            if len(an.middle) >= 2:
                                ft.full_middles.add(an.middle)
                        if an.suffix:
                            ft.suffixes.add(an.suffix)
                        ft.nicknames |= _extract_fec_alias_tokens(str(al), ft.last_names)

        if fec_targets_by_pid and fec_raw_history_path is not None and fec_raw_history_path.is_file():
            # HARD PRIVACY WALL: read ONLY the 11 safe columns via `read_fec_safe_table`!
            fec_safe_tbl = read_fec_safe_table(fec_raw_history_path)
            cid_map_tbl = pa.table({
                "candidate_id": pa.array(list(fec_id_to_pid.keys()), type=pa.string()),
                "person_id": pa.array(list(fec_id_to_pid.values()), type=pa.string()),
            })
            con.register("fec_safe_tbl", fec_safe_tbl)
            con.register("fec_cid_map", cid_map_tbl)
            for pid, raw_name, ost, party, min_c, max_c, cyc_cnt in con.execute("""
                SELECT m.person_id, f.name, f.office_state, f.party, MIN(f.cycle), MAX(f.cycle), COUNT(DISTINCT f.cycle)
                FROM fec_safe_tbl f
                JOIN fec_cid_map m ON m.candidate_id = f.candidate_id
                GROUP BY 1, 2, 3, 4
            """).fetchall():
                ft = fec_targets_by_pid[str(pid)]
                if ost:
                    sost = str(ost).strip().upper()
                    if sost in US_STATE_CODES:
                        ft.states.add(sost)
                if party:
                    sp = str(party).strip().upper()
                    if sp:
                        ft.parties.add(sp)
                if min_c is not None:
                    imc = int(min_c)
                    ft.cycles.add(imc)
                    ft.min_cycle = imc if ft.min_cycle is None else min(ft.min_cycle, imc)
                if max_c is not None:
                    imxc = int(max_c)
                    ft.cycles.add(imxc)
                    ft.max_cycle = imxc if ft.max_cycle is None else max(ft.max_cycle, imxc)
                if cyc_cnt and int(cyc_cnt) > 1 and min_c is not None and max_c is not None:
                    ft.cycles.add(int(min_c) + 2)
                if raw_name:
                    scrubbed = pre_normalize_fec_name(str(raw_name))
                    if scrubbed.normalized is not None:
                        sn = scrubbed.normalized
                        if sn.effective_given and not sn.is_initial_only_given:
                            ft.given_names.add(sn.effective_given)
                        if sn.last:
                            ft.last_names.add(sn.last)
                        if sn.middle:
                            ft.middles.add(sn.middle)
                            ft.middle_initials |= _middle_initial_set(sn)
                            if len(sn.middle) >= 2:
                                ft.full_middles.add(sn.middle)
                        if sn.suffix:
                            ft.suffixes.add(sn.suffix)
                    ft.nicknames |= _extract_fec_alias_tokens(str(raw_name), ft.last_names)

        for ft in fec_targets_by_pid.values():
            if not ft.last_names or not ft.given_names:
                continue
            gkeys: set[str] = set()
            for g in ft.given_names:
                gkeys |= _given_blocking_keys(g)
            for last in ft.last_names:
                for gk in gkeys:
                    fec_targets_by_gl[(gk, last)].append(ft)

        # --- Optional internal_dedupe_signals.parquet (work_email_domains tie-breaker ONLY; NEVER leaked!) ---
        canary_work_domains_by_wk: dict[str, tuple[str, ...]] = {}
        if dedupe_signals_path is not None and dedupe_signals_path.is_file():
            for wk, doms in con.execute(f"""
                SELECT witness_key, work_email_domains
                FROM read_parquet('{dedupe_signals_path.as_posix()}')
                WHERE witness_key IS NOT NULL AND work_email_domains IS NOT NULL
            """).fetchall():
                brands = tuple(sorted({b for d in (doms or ()) if (b := _domain_brand_tokens(str(d)))}))
                if brands:
                    canary_work_domains_by_wk[str(wk)] = brands

    finally:
        con.close()

    return WitnessLinksV2Context(
        catalog_ref=catalog_ref,
        quarantined_person_ids=quarantined_person_ids,
        bioguide_targets=bioguide_targets,
        bioguide_by_last=dict(bioguide_by_last),
        nominee_targets_by_last=dict(nominee_targets_by_last),
        cl_targets_by_fl=dict(cl_targets_by_fl),
        lda_targets_by_gl=dict(lda_targets_by_gl),
        fec_targets_by_gl=dict(fec_targets_by_gl),
        spine_fl_middles=dict(spine_fl_middles),
        canary_work_domains_by_wk=canary_work_domains_by_wk,
        input_receipts=input_receipts,
    )


# --- Waterfall Bundle Builder ---------------------------------------------------------------------


def _make_link_row(
    *,
    wk: str,
    pk: str | None,
    target_system: str,
    target_identifier: str,
    target_person_id: str,
    target_primary_role: str,
    target_canonical_name: str,
    witness_name: str,
    witness_position: str | None,
    witness_organization: str | None,
    ct_org_kind: str | None,
    hearing_year: int | None,
    corroboration_basis: str,
    corroboration_detail: str,
    year_gap: int | None,
    evidence_grade: str,
    method_version: str,
    locator: str,
    rationale: str,
) -> dict[str, Any]:
    return {
        "witness_key": wk,
        "person_key": pk,
        "target_system": target_system,
        "target_identifier": validate_target_identifier(target_system, target_identifier),
        "target_person_id": target_person_id,
        "target_primary_role": target_primary_role,
        "target_canonical_name": target_canonical_name,
        "witness_name": witness_name,
        "witness_position": witness_position,
        "witness_organization": witness_organization,
        "ct_org_kind": ct_org_kind,
        "hearing_year": hearing_year,
        "corroboration_basis": corroboration_basis,
        "corroboration_detail": corroboration_detail,
        "year_gap": year_gap,
        "evidence_grade": evidence_grade,
        "method_version": method_version,
        "actor": ACTOR,
        "locator": locator,
        "rationale": rationale,
    }


def build_witness_links_v2_bundle(
    ct_raw_dir: Path,
    output_dir: Path,
    *,
    context: WitnessLinksV2Context | None = None,
    catalog_linked_dir: Path | None = None,
    p1_people_path: Path | None = None,
    p2_voteview_path: Path | None = None,
    cl_non_a3_path: Path | None = None,
    cl_court_people_path: Path | None = None,
    cl_fjc_bridge_path: Path | None = None,
    lda_filings_path: Path | None = None,
    lda_act_lob_path: Path | None = None,
    lda_former_edges_path: Path | None = None,
    fec_people_path: Path | None = None,
    fec_raw_history_path: Path | None = None,
    dedupe_signals_path: Path | None = None,
    receipts_path: Path | None = None,
    generated_at: str | None = None,
) -> dict[str, Any]:
    """Build all six strict-waterfall link-only ``WITNESS-LINKS-V2`` Parquets and ``RECEIPTS.json``."""
    ct_raw_dir = Path(ct_raw_dir).expanduser().resolve()
    output_dir = Path(output_dir).expanduser().resolve()

    if context is None:
        if catalog_linked_dir is None:
            raise ValueError("Either context or catalog_linked_dir must be supplied")
        context = load_witness_links_v2_context(
            catalog_linked_dir=Path(catalog_linked_dir).expanduser().resolve(),
            ct_raw_dir=ct_raw_dir,
            p1_people_path=p1_people_path,
            p2_voteview_path=p2_voteview_path,
            cl_non_a3_path=cl_non_a3_path,
            cl_court_people_path=cl_court_people_path,
            cl_fjc_bridge_path=cl_fjc_bridge_path,
            lda_filings_path=lda_filings_path,
            lda_act_lob_path=lda_act_lob_path,
            lda_former_edges_path=lda_former_edges_path,
            fec_people_path=fec_people_path,
            fec_raw_history_path=fec_raw_history_path,
            dedupe_signals_path=dedupe_signals_path,
        )

    catalog_ref = context.catalog_ref
    stats: Counter[str] = Counter()

    wit_p = (ct_raw_dir / "witnesses.parquet").as_posix()
    ppl_p = (ct_raw_dir / "people.parquet").as_posix()
    mtg_p = (ct_raw_dir / "meetings.parquet").as_posix()
    worg_p = (ct_raw_dir / "witness_organizations.parquet").as_posix()
    org_p = (ct_raw_dir / "organizations.parquet").as_posix()
    oid_p = (ct_raw_dir / "organization_ids.parquet").as_posix()

    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '2GB'")

        all_ct_person_keys: frozenset[str] = frozenset(
            str(r[0])
            for r in con.execute(
                f"SELECT person_key FROM read_parquet('{ppl_p}') WHERE person_key IS NOT NULL"
            ).fetchall()
        )

        # Bridge CT org_id -> live seed-v34 org_id via fr_agency and wikidata.
        ct_org_to_se_org: dict[str, str] = {}
        for ct_oid, scheme, val in con.execute(
            f"SELECT org_id, scheme, value FROM read_parquet('{oid_p}') WHERE scheme IN ('fr_agency', 'wikidata')"
        ).fetchall():
            sct = str(ct_oid)
            sval = str(val)
            if scheme == "fr_agency" and sval in catalog_ref.fr_agency_to_se_org:
                ct_org_to_se_org[sct] = catalog_ref.fr_agency_to_se_org[sval]
            elif scheme == "wikidata" and sct not in ct_org_to_se_org and sval in catalog_ref.wikidata_to_se_org:
                ct_org_to_se_org[sct] = catalog_ref.wikidata_to_se_org[sval]

        total_rows, superseded_rows = con.execute(
            f"SELECT COUNT(*), COUNT(*) FILTER (WHERE superseded_by IS NOT NULL) FROM read_parquet('{wit_p}')"
        ).fetchone()
        stats["witnesses:total"] = int(total_rows)
        stats["witnesses:excluded_superseded"] = int(superseded_rows)

        wit_cols = {c[0] for c in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{wit_p}')").fetchall()}
        obo_expr = "w.on_behalf_of" if "on_behalf_of" in wit_cols else "CAST(NULL AS VARCHAR)"
        loc_expr = "w.location" if "location" in wit_cols else "CAST(NULL AS VARCHAR)"

        wit_rows = con.execute(f"""
            SELECT
                w.witness_key,
                w.person_key,
                w.name,
                w.rank,
                w.position,
                w.organization,
                {obo_expr} AS on_behalf_of,
                {loc_expr} AS location,
                w.witness_type,
                w.bioguide_id,
                w.matched_bioguide_id,
                w.match_basis,
                w.occasion,
                w.package_id,
                m.meeting_date,
                m.congress,
                p.first_seen_date,
                p.last_seen_date,
                w.last_listed_on,
                wo.org_id AS ct_org_id,
                o.kind AS ct_org_kind,
                o.display_name AS ct_org_name
            FROM read_parquet('{wit_p}') w
            LEFT JOIN read_parquet('{mtg_p}') m ON m.event_id = w.event_id
            LEFT JOIN read_parquet('{ppl_p}') p ON p.person_key = w.person_key
            LEFT JOIN read_parquet('{worg_p}') wo ON wo.witness_key = w.witness_key AND wo.field = 'organization'
            LEFT JOIN read_parquet('{org_p}') o ON o.org_id = wo.org_id
            WHERE w.superseded_by IS NULL
            ORDER BY w.witness_key, wo.org_id NULLS LAST
        """).fetchall()

        # Pre-index observed middle initials per CT person_key & per (first, last, anc_se_org).
        pk_middles: dict[str, set[str]] = defaultdict(set)
        org_fl_middles: dict[tuple[str, str, str], set[str]] = defaultdict(set)
        ppl_cols = {c[0] for c in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{ppl_p}')").fetchall()}
        if "name_variants" in ppl_cols:
            for pk_val, p_name_val, variants in con.execute(
                f"SELECT person_key, name, name_variants FROM read_parquet('{ppl_p}') WHERE person_key IS NOT NULL"
            ).fetchall():
                spk = str(pk_val)
                for nm in (p_name_val, *(variants or ())):
                    if nm:
                        pk_middles[spk] |= _middle_initial_set(normalize_witness_name(str(nm)))
    finally:
        con.close()

    for row in wit_rows:
        w_pk = _clean_str(row[1]) or None
        w_nm = _clean_str(row[2])
        w_ct_oid = _clean_str(row[19]) or None
        if not w_nm:
            continue
        w_norm = normalize_witness_name(w_nm)
        w_mis = _middle_initial_set(w_norm)
        if not w_mis:
            continue
        if w_pk:
            pk_middles[w_pk] |= w_mis
        if w_ct_oid and w_ct_oid in ct_org_to_se_org and w_norm.effective_given and w_norm.last:
            se_oid = ct_org_to_se_org[w_ct_oid]
            for anc_oid in catalog_ref.ancestors(se_oid):
                org_fl_middles[(w_norm.effective_given, w_norm.last, anc_oid)] |= w_mis

    excluded_wks = catalog_ref.excluded_witness_keys
    seen_output_wks: set[str] = set()
    rows_by_stratum: dict[str, list[dict[str, Any]]] = {k: [] for k in STRATUM_ORDER}

    for row in wit_rows:
        (
            wk_raw,
            pk_raw,
            name_raw,
            rank_raw,
            pos_raw,
            org_raw,
            obo_raw,
            loc_raw,
            wtype_raw,
            bio_direct,
            bio_matched,
            match_basis_raw,
            occasion_raw,
            pkg_raw,
            meeting_date,
            congress,
            p_first_seen,
            p_last_seen,
            last_listed_on,
            ct_oid_raw,
            ct_okind_raw,
            ct_oname_raw,
        ) = row

        wk = _clean_str(wk_raw)
        pk = _clean_str(pk_raw) or None
        name = _clean_str(name_raw)
        pos = _clean_str(pos_raw) or None
        org_txt = _clean_str(org_raw) or None
        obo = _clean_str(obo_raw) or None
        loc = _clean_str(loc_raw) or None
        wtype = _clean_str(wtype_raw) or None
        ct_oid = _clean_str(ct_oid_raw) or None
        ct_okind = _clean_str(ct_okind_raw) or None
        ct_oname = _clean_str(ct_oname_raw) or None
        match_basis = _clean_str(match_basis_raw) or None

        # --- Hard Global Exclusions ---
        if wk in excluded_wks:
            if wk in catalog_ref.held_quarantine_witness_keys:
                stats["witnesses:excluded_quarantine_held"] += 1
            else:
                stats["witnesses:excluded_existing_v34"] += 1
            continue

        if wtype in NON_TESTIFYING_WITNESS_TYPES:
            stats["witnesses:excluded_non_testifying"] += 1
            continue

        if not name:
            stats["witnesses:excluded_blank_name"] += 1
            continue

        try:
            wk_valid = validate_witness_key(wk)
        except KeyErrorDiagnostic:
            stats["witnesses:excluded_invalid_witness_key"] += 1
            continue

        if wk_valid == pk or wk_valid in all_ct_person_keys:
            raise ValueError(
                f"guard:no-person-key-as-witness-key violation: witness_key={wk_valid!r} collides with CT person_key"
            )

        if wk_valid in seen_output_wks:
            stats["witnesses:excluded_duplicate_witness_key"] += 1
            continue

        stats["witnesses:eligible_pool"] += 1
        hyear = extract_hearing_year(
            meeting_date=meeting_date,
            congress=congress,
            package_id=pkg_raw,
            occasion=occasion_raw,
            person_first_seen=p_first_seen,
            person_last_seen=p_last_seen,
            last_listed_on=last_listed_on,
        )
        locator = f"ct-release-{CT_RELEASE[:8]}/witnesses.parquet#witness_key={wk_valid}"

        # ======================================================================================
        # STRATUM 2A-1: Bioguide Recovery (`witness-links-bioguide-recovery@v2`, E2)
        # ======================================================================================
        bio_direct_s = _clean_str(bio_direct)
        bio_matched_s = _clean_str(bio_matched)
        if bio_direct_s or bio_matched_s:
            bt: BioguideTarget | None = None
            basis = ""
            if bio_direct_s and bio_direct_s in context.bioguide_targets:
                bt = context.bioguide_targets[bio_direct_s]
                basis = "direct_bioguide_recovery"
            elif bio_matched_s and bio_matched_s in context.bioguide_targets:
                bt = context.bioguide_targets[bio_matched_s]
                basis = "matched_bioguide_recovery"
            if bt is not None:
                seen_output_wks.add(wk_valid)
                reason_tag = (
                    f"org_kind={ct_okind}" if ct_okind not in {None, "government", "federal_agency", "judicial", "congressional"}
                    else "mods_prefix_name" if sdp.is_non_person_or_error_name(name)
                    else "direct_bioguide_delta"
                )
                rows_by_stratum["bioguide_recovery"].append(
                    _make_link_row(
                        wk=wk_valid,
                        pk=pk,
                        target_system=SYSTEM_BIOGUIDE,
                        target_identifier=bt.bioguide_id,
                        target_person_id=bt.person_id,
                        target_primary_role=bt.primary_role,
                        target_canonical_name=bt.canonical_name,
                        witness_name=name,
                        witness_position=pos,
                        witness_organization=org_txt,
                        ct_org_kind=ct_okind,
                        hearing_year=hyear,
                        corroboration_basis=basis,
                        corroboration_detail=f"match_basis={match_basis or 'direct'}; recovery={reason_tag}",
                        year_gap=_temporal_gap(hyear, bt.first_term_start, bt.latest_term_end),
                        evidence_grade=GRADE_BIOGUIDE_RECOVERY,
                        method_version=METHOD_BIOGUIDE_RECOVERY,
                        locator=locator,
                        rationale=(
                            f"CT witness {wk_valid} ({name!r}, org_kind={ct_okind!r}) carries verified "
                            f"bioguide {bt.bioguide_id} ({bt.canonical_name!r}, basis={match_basis or 'direct'}, "
                            f"recovered from Wave 3C {reason_tag} filter)"
                        ),
                    )
                )
                stats["2A-1:bioguide_recovery:matched"] += 1
                continue
            stats["2A-1:bioguide_recovery:unresolved_or_non_publishable"] += 1
            continue

        # Remaining strata (2-6) require a clean normalized person name.
        cleaned_name = strip_trailing_credentials(name)
        if not cleaned_name or sdp.is_non_person_or_error_name(cleaned_name):
            stats["witnesses:excluded_non_person_name"] += 1
            continue
        wn = sdp.normalize_person_name(cleaned_name)
        if wn.is_initial_only_given or not (wn.effective_given and wn.last):
            stats["witnesses:excluded_initial_only_or_incomplete_name"] += 1
            continue

        w_mis = _middle_initial_set(wn)
        obs_pk_mis = pk_middles.get(pk, set()) if pk else set()
        w_states = extract_states_from_text(loc, org_txt, pos, obo)

        # ======================================================================================
        # STRATUM 2A-2: Untagged Former/Current MoC (`witness-links-former-moc@v2`, E4)
        # ======================================================================================
        if is_former_moc_cue(pos, org_txt, obo):
            moc_pool = context.bioguide_by_last.get(wn.last, ())
            if moc_pool:
                moc_text = f"{pos or ''} {org_txt or ''} {obo or ''}"
                is_former = bool(_FORMER_WORD_RE.search(moc_text))
                wants_sen = bool(_MOC_SENATE_TITLE_RE.search(moc_text)) and not bool(_MOC_HOUSE_TITLE_RE.search(moc_text))
                wants_rep = bool(_MOC_HOUSE_TITLE_RE.search(moc_text)) and not bool(_MOC_SENATE_TITLE_RE.search(moc_text))
                moc_cands: dict[str, tuple[BioguideTarget, bool, int | None]] = {}
                for cand in moc_pool:
                    compat, is_exact_g = _given_compatible_with_nicknames(
                        wn.effective_given,
                        (cand.normalized.effective_given, cand.normalized.first),
                        (cand.nickname,) if cand.nickname else (),
                    )
                    if not compat:
                        continue
                    if sdp.middle_names_conflict(wn.middle, cand.normalized.middle):
                        continue
                    if sdp.suffixes_conflict(wn.suffix, cand.normalized.suffix):
                        continue
                    cand_mis = _middle_initial_set(cand.normalized)
                    if not wn.middle and obs_pk_mis and cand_mis and not (obs_pk_mis & cand_mis):
                        continue
                    # Chamber guard: never match a "U.S. Senator" witness onto a House-only Member (blocks father/son John Henry Kyl vs Sen. Jon Kyl!).
                    if cand.chambers:
                        if wants_sen and "sen" not in cand.chambers:
                            stats["2A-2:former_moc:blocked_chamber_mismatch"] += 1
                            continue
                        if wants_rep and "rep" not in cand.chambers:
                            stats["2A-2:former_moc:blocked_chamber_mismatch"] += 1
                            continue
                    if hyear is not None and cand.birth_year is not None:
                        age = hyear - cand.birth_year
                        if not (MOC_MIN_AGE <= age <= MOC_MAX_AGE):
                            continue
                    if hyear is not None and cand.death_year is not None and hyear > cand.death_year + 1:
                        continue
                    if is_former and hyear is not None and cand.first_term_start is not None:
                        if hyear < cand.first_term_start - 2:
                            continue
                    # Undated CT corpus lower-bound guard (CT hearings begin in 1995 / 104th Congress).
                    if hyear is None and cand.latest_term_end is not None:
                        min_end = CT_CORPUS_MIN_YEAR if not is_former else 1980
                        if cand.latest_term_end < min_end:
                            stats["2A-2:former_moc:blocked_undated_pre_ct"] += 1
                            continue
                    # Guard against matching long-deceased 19th-century Members when birth_year is null.
                    if hyear is not None and cand.birth_year is None and cand.latest_term_end is not None:
                        if hyear - cand.latest_term_end > 55 or hyear < cand.latest_term_start_or_first(cand) - 35:
                            continue
                    if w_states and cand.states and not (w_states & cand.states):
                        continue
                    moc_cands[cand.person_id] = (
                        cand,
                        is_exact_g,
                        _temporal_gap(hyear, cand.first_term_start, cand.latest_term_end),
                    )
                if len(moc_cands) == 1:
                    cand, is_exact_g, ygap = next(iter(moc_cands.values()))
                    seen_output_wks.add(wk_valid)
                    basis = "former_moc_exact_given" if is_exact_g else "former_moc_nickname"
                    state_note = f"states={sorted(w_states & cand.states)}" if (w_states and cand.states) else f"p1_states={sorted(cand.states)}"
                    rows_by_stratum["former_moc"].append(
                        _make_link_row(
                            wk=wk_valid,
                            pk=pk,
                            target_system=SYSTEM_BIOGUIDE,
                            target_identifier=cand.bioguide_id,
                            target_person_id=cand.person_id,
                            target_primary_role=cand.primary_role,
                            target_canonical_name=cand.canonical_name,
                            witness_name=name,
                            witness_position=pos,
                            witness_organization=org_txt,
                            ct_org_kind=ct_okind,
                            hearing_year=hyear,
                            corroboration_basis=basis,
                            corroboration_detail=f"moc_cue; terms={cand.first_term_start}-{cand.latest_term_end}; {state_note}",
                            year_gap=ygap,
                            evidence_grade=GRADE_FORMER_MOC,
                            method_version=METHOD_FORMER_MOC,
                            locator=locator,
                            rationale=(
                                f"CT witness {wk_valid} ({name!r}, pos={pos!r}, year={hyear}) carries federal MoC "
                                f"cue uniquely matching active bioguide:{cand.bioguide_id} ({cand.canonical_name!r}, "
                                f"terms={cand.first_term_start}-{cand.latest_term_end})"
                            ),
                        )
                    )
                    stats["2A-2:former_moc:matched"] += 1
                    continue
                if len(moc_cands) > 1:
                    stats["2A-2:former_moc:abstained_ambiguous"] += 1

        # ======================================================================================
        # STRATUM 2A-3: Position/Text-Derived Senate Nominees (`witness-links-nominee-position@v2`, E4)
        # ======================================================================================
        nom_pool = context.nominee_targets_by_last.get(wn.last, ())
        if nom_pool and hyear is not None:
            w_pos_org = f"{pos or ''} {org_txt or ''} {obo or ''}".strip()
            has_mil = has_military_rank(rank_raw, name)
            allow_mil_override = has_mil and bool(_CIVILIAN_CABINET_RANK_OVERRIDE_RE.search(w_pos_org))
            if not has_mil or allow_mil_override:
                bridged_se_org = ct_org_to_se_org.get(ct_oid) if ct_oid else None
                inferred_se_org: str | None = None
                infer_basis = ""
                if bridged_se_org is not None:
                    inferred_se_org = bridged_se_org
                    infer_basis = "bridged_ct_org"
                else:
                    # Allow org text resolution when org kind is federal/gov/null; allow position regex
                    # even when former Cabinet officials testify from Non-Governmental / null org!
                    allow_org = ct_okind in {None, "government", "federal_agency", "judicial", "congressional"}
                    inferred_se_org, infer_basis = infer_federal_office_se_org(
                        pos,
                        org_txt,
                        obo,
                        catalog_ref=catalog_ref,
                        allow_org_resolve=allow_org,
                    )
                if inferred_se_org is not None:
                    w_is_oig = bool(_OIG_ROLE_RE.search(w_pos_org))
                    w_has_un_cue = bool(_UN_WITNESS_CUE_RE.search(w_pos_org))
                    obs_org_mis = org_fl_middles.get((wn.effective_given, wn.last, inferred_se_org), set())

                    nom_matches: list[tuple[NomineeTarget, NominationRecord, str, int, bool]] = []
                    for nt in nom_pool:
                        # Check given-name compatibility against cluster's normalized names.
                        t_givens = {n.effective_given for n in nt.all_norms if n.effective_given}
                        t_firsts = {n.first for n in nt.all_norms if n.first and len(n.first) >= 2}
                        compat, is_exact_g = _given_compatible_with_nicknames(
                            wn.effective_given,
                            t_givens | t_firsts,
                        )
                        if not compat:
                            continue
                        # Zero middle/suffix conflict against EVERY nomination/name on this person_id.
                        if any(
                            sdp.middle_names_conflict(wn.middle, n.middle)
                            or sdp.suffixes_conflict(wn.suffix, n.suffix)
                            for n in nt.all_norms
                        ):
                            continue
                        has_conflicting_ct_mi = (
                            not wn.middle
                            and bool(nt.middle_initials)
                            and (
                                any(mi not in nt.middle_initials for mi in obs_pk_mis)
                                or any(mi not in nt.middle_initials for mi in obs_org_mis)
                            )
                        )

                        org_hits: list[tuple[NominationRecord, str, int]] = []
                        for nr in nt.records:
                            rel = catalog_ref.org_lineage_relation(inferred_se_org, nr.se_org_id)
                            if rel is None:
                                continue
                            gap = hyear - nr.nom_year
                            if not (NOM_MIN_YEAR_GAP <= gap <= NOM_MAX_YEAR_GAP):
                                continue
                            if _UNGA_SESSION_NOM_RE.search(nr.description):
                                shared_mid = bool(w_mis and nt.middle_initials and (w_mis & nt.middle_initials))
                                if not shared_mid and not w_has_un_cue:
                                    continue
                            if w_is_oig and not _OIG_ROLE_RE.search(nr.description):
                                continue
                            if has_conflicting_ct_mi and not _position_matches_nominated_office(pos, nr.description):
                                continue
                            # For nickname-only (non-exact given) matches, require either matching middle initial
                            # OR explicit nominated-office title match so common-name nicknames never collide!
                            if not is_exact_g:
                                shared_mid = bool(w_mis and nt.middle_initials and (w_mis & nt.middle_initials))
                                if not shared_mid and not _position_matches_nominated_office(pos, nr.description):
                                    continue
                            org_hits.append((nr, rel, gap))

                        if org_hits:
                            org_hits.sort(key=lambda it: (0 if it[1] == "exact" else 1, abs(it[2]), it[0].sort_key))
                            best_nr, best_rel, best_gap = org_hits[0]
                            nom_matches.append((nt, best_nr, best_rel, best_gap, is_exact_g))

                    if len(nom_matches) == 1:
                        nt, best_nr, best_rel, best_gap, is_exact_g = nom_matches[0]
                        seen_output_wks.add(wk_valid)
                        basis = (
                            f"nominee_{infer_basis.split(':')[0]}_{best_rel}"
                            + ("" if is_exact_g else "_nickname")
                        )
                        rows_by_stratum["nominee_position"].append(
                            _make_link_row(
                                wk=wk_valid,
                                pk=pk,
                                target_system=SYSTEM_NOMINATION,
                                target_identifier=nt.anchor_nomination_id,
                                target_person_id=nt.person_id,
                                target_primary_role=nt.primary_role,
                                target_canonical_name=nt.canonical_name,
                                witness_name=name,
                                witness_position=pos,
                                witness_organization=org_txt,
                                ct_org_kind=ct_okind,
                                hearing_year=hyear,
                                corroboration_basis=basis,
                                corroboration_detail=(
                                    f"infer={infer_basis}; nom={best_nr.nomination_id}; "
                                    f"org={catalog_ref.se_org_name.get(inferred_se_org)}; rel={best_rel}; gap={best_gap:+d}y"
                                ),
                                year_gap=best_gap,
                                evidence_grade=GRADE_NOMINEE_POSITION,
                                method_version=METHOD_NOMINEE_POSITION,
                                locator=locator,
                                rationale=(
                                    f"CT witness {wk_valid} ({name!r}, pos={pos!r}, year={hyear}) inferred agency "
                                    f"{catalog_ref.se_org_name.get(inferred_se_org)!r} ({infer_basis}) uniquely matches "
                                    f"active senate_nomination:{nt.anchor_nomination_id} ({nt.canonical_name!r}, "
                                    f"nom={best_nr.nomination_id}, rel={best_rel}, gap={best_gap:+d}y)"
                                ),
                            )
                        )
                        stats["2A-3:nominee_position:matched"] += 1
                        continue
                    if len(nom_matches) > 1:
                        stats["2A-3:nominee_position:abstained_ambiguous"] += 1

        # ======================================================================================
        # STRATUM 2A-4: Federal Judicial / CourtListener (`witness-links-courtlistener@v2`, E4)
        # ======================================================================================
        is_jud, jud_cue = is_wl2_federal_judicial_cue(ct_okind, pos, org_txt)
        if is_jud:
            cl_pool = context.cl_targets_by_fl.get((wn.effective_given, wn.last), ())
            if cl_pool:
                cl_cands: dict[str, tuple[CourtListenerTarget, int | None]] = {}
                for clt in cl_pool:
                    if sdp.middle_names_conflict(wn.middle, clt.normalized.middle):
                        continue
                    if sdp.suffixes_conflict(wn.suffix, clt.normalized.suffix):
                        continue
                    cl_mis = _middle_initial_set(clt.normalized)
                    if not wn.middle and obs_pk_mis and cl_mis and not (obs_pk_mis & cl_mis):
                        continue
                    if hyear is not None and clt.birth_year is not None:
                        age = hyear - clt.birth_year
                        if not (CL_MIN_AGE <= age <= CL_MAX_AGE):
                            continue
                    if hyear is not None and clt.death_year is not None and hyear > clt.death_year + 1:
                        continue
                    sgap: int | None = None
                    if hyear is not None and clt.min_start_year is not None:
                        sgap = hyear - clt.min_start_year
                        if not (CL_MIN_START_GAP <= sgap <= CL_MAX_START_GAP):
                            continue
                    cl_cands[clt.person_id] = (clt, sgap)
                if len(cl_cands) == 1:
                    clt, sgap = next(iter(cl_cands.values()))
                    seen_output_wks.add(wk_valid)
                    rows_by_stratum["courtlistener"].append(
                        _make_link_row(
                            wk=wk_valid,
                            pk=pk,
                            target_system=SYSTEM_COURTLISTENER,
                            target_identifier=clt.cl_person_id,
                            target_person_id=clt.person_id,
                            target_primary_role=clt.primary_role,
                            target_canonical_name=clt.canonical_name,
                            witness_name=name,
                            witness_position=pos,
                            witness_organization=org_txt,
                            ct_org_kind=ct_okind,
                            hearing_year=hyear,
                            corroboration_basis=f"judicial_{jud_cue}",
                            corroboration_detail=(
                                f"bucket={clt.judicial_bucket}; start={clt.min_start_year}; "
                                f"birth={clt.birth_year}; courts={clt.qualifying_courts or 'article_iii'}"
                            ),
                            year_gap=sgap,
                            evidence_grade=GRADE_COURTLISTENER,
                            method_version=METHOD_COURTLISTENER,
                            locator=locator,
                            rationale=(
                                f"CT federal judicial witness {wk_valid} ({name!r}, cue={jud_cue}, year={hyear}) "
                                f"uniquely matches active courtlistener_person:{clt.cl_person_id} "
                                f"({clt.canonical_name!r}, role={clt.primary_role}, start={clt.min_start_year})"
                            ),
                        )
                    )
                    stats["2A-4:courtlistener:matched"] += 1
                    continue
                if len(cl_cands) > 1:
                    stats["2A-4:courtlistener:abstained_ambiguous"] += 1

        # ======================================================================================
        # STRATUM 2A-5: Corroborated LDA Lobbyists (`witness-links-lda@v2`, E4)
        # ======================================================================================
        lda_pool = context.lda_targets_by_gl.get((wn.effective_given, wn.last), ())
        if lda_pool:
            w_orgs = witness_org_candidates_for_lda(org_txt, ct_oname, obo)
            w_se_org = ct_org_to_se_org.get(ct_oid) if ct_oid else None
            w_domain_brands = context.canary_work_domains_by_wk.get(wk_valid, ())

            if w_orgs or w_se_org or w_domain_brands:
                lda_cands: dict[str, tuple[LdaPersonTarget, str, str, int | None]] = {}
                for lt in lda_pool:
                    if lt.person_id in lda_cands:
                        continue
                    compat, _is_ex = _given_compatible_with_nicknames(
                        wn.effective_given,
                        lt.given_names,
                        lt.nicknames,
                    )
                    if not compat:
                        continue
                    if not _middles_compatible_with_set(wn.middle, lt.middles):
                        continue
                    if not _suffixes_compatible_with_set(wn.suffix, lt.suffixes):
                        continue
                    # pk_middles homonym guard when witness omits middle.
                    if not wn.middle and obs_pk_mis and lt.middle_initials and not (obs_pk_mis & lt.middle_initials):
                        continue
                    ygap = _temporal_gap(hyear, lt.min_filing_year, lt.max_filing_year)
                    if ygap is not None and abs(ygap) > LDA_MAX_YEAR_GAP:
                        continue

                    # Evaluate corroboration in strict priority order: registrant -> client -> covered_agency -> auxiliary domain.
                    corrob: tuple[str, str] | None = None
                    if w_orgs:
                        lt.ensure_org_indexes()
                        corrob = match_lda_org_strings(
                            w_orgs,
                            lt.registrant_orgs,
                            role_tag="registrant",
                            lda_org_toks=lt.reg_org_toks,
                            lda_tok_index=lt.reg_tok_index,
                        )
                        if corrob is None:
                            corrob = match_lda_org_strings(
                                w_orgs,
                                lt.client_orgs,
                                role_tag="client",
                                lda_org_toks=lt.cli_org_toks,
                                lda_tok_index=lt.cli_tok_index,
                            )
                    if corrob is None and w_se_org and lt.covered_se_orgs:
                        best_rel: str | None = None
                        best_agency_id: str | None = None
                        for c_se_oid in sorted(lt.covered_se_orgs):
                            rel = catalog_ref.org_lineage_relation(w_se_org, c_se_oid)
                            if rel == "exact":
                                best_rel = "exact"
                                best_agency_id = c_se_oid
                                break
                            if rel == "parent_child" and best_rel is None:
                                best_rel = "parent_child"
                                best_agency_id = c_se_oid
                        if best_rel is not None and best_agency_id is not None:
                            corrob = (
                                f"covered_agency_{best_rel}",
                                f"ct={catalog_ref.se_org_name.get(w_se_org)} ~ lda_covered={catalog_ref.se_org_name.get(best_agency_id)}",
                            )
                    if corrob is None and w_domain_brands:
                        # Internal auxiliary domain brand match (NEVER emit domain string into public columns!).
                        for brand in w_domain_brands:
                            if any(brand in ro.replace(" ", "") for ro in lt.registrant_orgs):
                                corrob = ("bio_org_corroborated", "registrant_org_alignment")
                                break
                            if any(brand in co.replace(" ", "") for co in lt.client_orgs):
                                corrob = ("bio_org_corroborated", "client_org_alignment")
                                break

                    if corrob is not None:
                        lda_cands[lt.person_id] = (lt, corrob[0], corrob[1], ygap)

                if len(lda_cands) == 1:
                    lt, c_basis, c_detail, ygap = next(iter(lda_cands.values()))
                    seen_output_wks.add(wk_valid)
                    rows_by_stratum["lda"].append(
                        _make_link_row(
                            wk=wk_valid,
                            pk=pk,
                            target_system=SYSTEM_LDA,
                            target_identifier=lt.anchor_lda_id,
                            target_person_id=lt.person_id,
                            target_primary_role=lt.primary_role,
                            target_canonical_name=lt.canonical_name,
                            witness_name=name,
                            witness_position=pos,
                            witness_organization=org_txt,
                            ct_org_kind=ct_okind,
                            hearing_year=hyear,
                            corroboration_basis=c_basis,
                            corroboration_detail=c_detail,
                            year_gap=ygap,
                            evidence_grade=GRADE_LDA,
                            method_version=METHOD_LDA,
                            locator=locator,
                            rationale=(
                                f"CT witness {wk_valid} ({name!r}, org={org_txt!r}, year={hyear}) uniquely matches "
                                f"active lda_lobbyist:{lt.anchor_lda_id} ({lt.canonical_name!r}, "
                                f"basis={c_basis}, filings={lt.min_filing_year}-{lt.max_filing_year})"
                            ),
                        )
                    )
                    stats["2A-5:lda:matched"] += 1
                    stats[f"2A-5:lda:basis:{c_basis}"] += 1
                    continue
                if len(lda_cands) > 1:
                    stats["2A-5:lda:abstained_ambiguous"] += 1

        # ======================================================================================
        # STRATUM 2A-6: Corroborated FEC Federal Candidates (`witness-links-fec-candidate@v2`, E4)
        # ======================================================================================
        fec_pool = context.fec_targets_by_gl.get((wn.effective_given, wn.last), ())
        if fec_pool:
            pos_fec_clean = _ON_BEHALF_OF_CLAUSE_RE.sub("", _ACCOMPANIED_BY_RE.sub("", pos or "")).strip()
            org_fec_clean = _ON_BEHALF_OF_CLAUSE_RE.sub("", _ACCOMPANIED_BY_RE.sub("", org_txt or "")).strip()
            w_text_fec_clean = f"{pos_fec_clean} {org_fec_clean}".strip()
            has_pol_cue = (
                bool(_FEC_POLITICAL_OFFICE_RE.search(w_text_fec_clean))
                and not bool(_FEC_NON_POLITICAL_CIVIL_SERVICE_RE.search(pos_fec_clean))
                and not bool(_FEC_STAFFER_EXCLUSION_RE.search(w_text_fec_clean))
            )
            w_is_statewide_or_mayor = bool(_FEC_STATEWIDE_OR_MAYOR_RE.search(w_text_fec_clean))
            w_is_former_gov = bool(_FEC_FORMER_GOV_RE.search(w_text_fec_clean))
            w_quoted_nicks = extract_quoted_nicknames(name)
            w_gen_suf = wn.suffix if wn.suffix in _GENERATIONAL_SUFFIXES else None
            w_full_mid = wn.middle if (wn.middle and len(wn.middle) >= 2) else ""
            w_given_canon = _canonical_given_key(wn.effective_given)
            spine_mis_here = (
                context.spine_fl_middles.get((w_given_canon, wn.last), set())
                | context.spine_fl_middles.get((wn.effective_given, wn.last), set())
            )
            is_common_surname = wn.last in _COMMON_US_SURNAMES

            if w_states or (w_full_mid and has_pol_cue):
                fec_cands: dict[str, tuple[FecPersonTarget, str, str, int | None]] = {}
                for ft in fec_pool:
                    if ft.person_id in fec_cands:
                        continue
                    compat, is_exact_g = _given_compatible_with_nicknames(wn.effective_given, ft.given_names)
                    if not compat:
                        continue
                    if not _middles_compatible_with_set(wn.middle, ft.middles):
                        continue
                    if not _suffixes_compatible_with_set(wn.suffix, ft.suffixes):
                        continue

                    t_gen_sufs = {s for s in ft.suffixes if s in _GENERATIONAL_SUFFIXES}
                    one_sided_gen_suffix = bool(w_gen_suf) != bool(t_gen_sufs)

                    # Guard 0a: Quoted-nickname anti-homonym guard (e.g. "Beau" Biden vs Joe Biden Jr.).
                    if w_quoted_nicks and (bool(w_gen_suf) or bool(t_gen_sufs) or ft.bioguide_id is not None):
                        t_alias_pool = ft.given_names | ft.nicknames | ft.middles
                        if not any(
                            qn in t_alias_pool or _given_compatible_with_nicknames(qn, ft.given_names | ft.nicknames)[0]
                            for qn in w_quoted_nicks
                        ):
                            stats["2A-6:fec:blocked_quoted_nickname_mismatch"] += 1
                            continue

                    # Guard 1: P1 sitting-legislator term guard + age/death/undated-deceased bounds!
                    if ft.bioguide_id is not None and hyear is not None:
                        if (
                            ft.p1_first_term_start is not None
                            and ft.p1_latest_term_end is not None
                            and ft.p1_first_term_start <= hyear <= ft.p1_latest_term_end
                            and wtype != "member_appearance"
                        ):
                            stats["2A-6:fec:blocked_sitting_legislator"] += 1
                            continue
                    if hyear is not None and ft.birth_year is not None:
                        age = hyear - ft.birth_year
                        if not (FEC_MIN_AGE <= age <= FEC_MAX_AGE):
                            continue
                    if hyear is not None and ft.death_year is not None and hyear > ft.death_year + 1:
                        continue
                    if hyear is None and ft.death_year is not None:
                        stats["2A-6:fec:blocked_undated_deceased"] += 1
                        continue

                    # Guard 2: pk_middles & spine_fl_middles homonym guard when witness omits middle!
                    if not wn.middle and ft.middle_initials:
                        if obs_pk_mis and not (obs_pk_mis & ft.middle_initials):
                            stats["2A-6:fec:blocked_pk_middle_homonym"] += 1
                            continue
                        if spine_mis_here and any(mi not in ft.middle_initials for mi in spine_mis_here):
                            stats["2A-6:fec:blocked_spine_middle_homonym"] += 1
                            continue

                    # Guard 3: Temporal cycle gap <= 20y + one-sided generational suffix + blank-middle local + common-surname guards.
                    ygap = _temporal_gap(hyear, ft.min_cycle, ft.max_cycle)
                    if ygap is not None and abs(ygap) > FEC_MAX_YEAR_GAP:
                        continue

                    if one_sided_gen_suffix:
                        if ygap is not None and abs(ygap) > 10:
                            stats["2A-6:fec:blocked_one_sided_gen_suffix"] += 1
                            continue
                        if t_gen_sufs and not w_gen_suf and not wn.middle:
                            stats["2A-6:fec:blocked_one_sided_gen_suffix"] += 1
                            continue
                        if w_is_former_gov and hyear is not None and ft.birth_year is not None and (hyear - ft.birth_year) < 40:
                            stats["2A-6:fec:blocked_one_sided_gen_suffix"] += 1
                            continue

                    if (
                        not wn.middle
                        and ft.middle_initials
                        and ft.bioguide_id is None
                        and not w_is_statewide_or_mayor
                        and ygap is not None
                        and abs(ygap) > 10
                    ):
                        stats["2A-6:fec:blocked_local_blank_middle_gap"] += 1
                        continue

                    shared_mi = bool(w_mis and ft.middle_initials and (w_mis & ft.middle_initials))
                    if is_common_surname and not shared_mi:
                        if not is_exact_g:
                            stats["2A-6:fec:blocked_common_surname_nickname"] += 1
                            continue
                        if ygap is not None and abs(ygap) > FEC_COMMON_SURNAME_MAX_YEAR_GAP:
                            stats["2A-6:fec:blocked_common_surname_gap"] += 1
                            continue
                        if len(ft.cycles) <= 1 and ft.parties and not (ft.parties & _MAJOR_FEC_PARTIES):
                            stats["2A-6:fec:blocked_common_surname_minor_party"] += 1
                            continue

                    # Strictly ONE of 3 high-precision corroboration bases (NEVER name-only!).
                    shared_states = sorted(w_states & ft.states) if (w_states and ft.states) else []
                    has_full_mid_match = bool(is_exact_g and w_full_mid and w_full_mid in ft.full_middles)

                    c_basis = ""
                    c_detail = ""
                    if shared_states and has_pol_cue:
                        c_basis = "state_and_political_office"
                        c_detail = f"states={shared_states}; cycles={ft.min_cycle}-{ft.max_cycle}; pol_cue=True"
                    elif shared_states and has_full_mid_match:
                        if one_sided_gen_suffix:
                            stats["2A-6:fec:blocked_one_sided_gen_suffix"] += 1
                            continue
                        if hyear is None and ft.max_cycle is not None and ft.max_cycle <= 2004:
                            stats["2A-6:fec:blocked_undated_stale_cycle"] += 1
                            continue
                        c_basis = "state_and_full_middle"
                        c_detail = f"states={shared_states}; full_middle={w_full_mid}; cycles={ft.min_cycle}-{ft.max_cycle}"
                    elif has_full_mid_match and has_pol_cue:
                        c_basis = "full_middle_and_political_office"
                        c_detail = f"full_middle={w_full_mid}; cycles={ft.min_cycle}-{ft.max_cycle}; pol_cue=True"
                    else:
                        continue

                    fec_cands[ft.person_id] = (ft, c_basis, c_detail, ygap)

                if len(fec_cands) == 1:
                    ft, c_basis, c_detail, ygap = next(iter(fec_cands.values()))
                    seen_output_wks.add(wk_valid)
                    rows_by_stratum["fec_candidate"].append(
                        _make_link_row(
                            wk=wk_valid,
                            pk=pk,
                            target_system=SYSTEM_FEC,
                            target_identifier=ft.anchor_fec_id,
                            target_person_id=ft.person_id,
                            target_primary_role=ft.primary_role,
                            target_canonical_name=ft.canonical_name,
                            witness_name=name,
                            witness_position=pos,
                            witness_organization=org_txt,
                            ct_org_kind=ct_okind,
                            hearing_year=hyear,
                            corroboration_basis=c_basis,
                            corroboration_detail=c_detail,
                            year_gap=ygap,
                            evidence_grade=GRADE_FEC_CANDIDATE,
                            method_version=METHOD_FEC_CANDIDATE,
                            locator=locator,
                            rationale=(
                                f"CT witness {wk_valid} ({name!r}, pos={pos!r}, year={hyear}) uniquely matches "
                                f"active fec_candidate:{ft.anchor_fec_id} ({ft.canonical_name!r}, "
                                f"basis={c_basis}, cycles={ft.min_cycle}-{ft.max_cycle})"
                            ),
                        )
                    )
                    stats["2A-6:fec_candidate:matched"] += 1
                    stats[f"2A-6:fec_candidate:basis:{c_basis}"] += 1
                    continue
                if len(fec_cands) > 1:
                    stats["2A-6:fec_candidate:abstained_ambiguous"] += 1

    # Summary stats (purely informational; never emit person_key as an identifier).
    total_links = 0
    all_pks: set[str] = set()
    for key in STRATUM_ORDER:
        rows = rows_by_stratum[key]
        rows.sort(key=lambda r: r["witness_key"])
        total_links += len(rows)
        pks_here = {r["person_key"] for r in rows if r["person_key"]}
        all_pks |= pks_here
        stats[f"stratum:{key}:rows"] = len(rows)
        stats[f"stratum:{key}:distinct_ct_people"] = len(pks_here)
        stats[f"stratum:{key}:distinct_targets"] = len({r["target_person_id"] for r in rows})
    stats["total:links"] = total_links
    stats["total:distinct_ct_people"] = len(all_pks)
    stats["total:new_ledger_ids"] = 0

    output_dir.mkdir(parents=True, exist_ok=True)
    bundle_root = receipts_path.parent if receipts_path is not None else output_dir.parent
    output_receipts: list[dict[str, Any]] = []
    outputs_summary: dict[str, dict[str, Any]] = {}

    for key in STRATUM_ORDER:
        table = _table_from_rows(rows_by_stratum[key], WITNESS_LINKS_V2_SCHEMA)
        filename = OUTPUT_FILENAMES[key]
        out_path = output_dir / filename
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="zstd")
        payload = buf.getvalue()
        atomic_write_bytes(out_path, payload)
        digest = sha256_bytes(payload)
        rel_path = relative_posix(out_path, bundle_root)
        entry = {
            "name": key,
            "path": rel_path,
            "sha256": digest,
            "bytes": len(payload),
            "rows": table.num_rows,
        }
        output_receipts.append(entry)
        outputs_summary[key] = entry

    if receipts_path is not None:
        audit_receipts = _collect_audit_receipts(bundle_root)
        receipts_doc = {
            "bundle": BUNDLE_NAME,
            "ct_release": CT_RELEASE,
            "actor": ACTOR,
            "link_only": LINK_ONLY,
            "new_ledger_ids": 0,
            "generated_at": generated_at or utc_now_iso(),
            "methods": {k: STRATUM_TABLE_META[k][1] for k in STRATUM_ORDER},
            "strata": {k: STRATUM_TABLE_META[k][3] for k in STRATUM_ORDER},
            "inputs": context.input_receipts,
            "outputs": output_receipts,
            "audits": audit_receipts,
            "counts": dict(sorted(stats.items())),
        }
        atomic_write_json(receipts_path, receipts_doc)

    return {
        "counts": dict(sorted(stats.items())),
        "outputs": outputs_summary,
    }


# Helper method on BioguideTarget for cleaner term fallback.
def _bioguide_start_fallback(bt: BioguideTarget) -> int:
    if bt.first_term_start is not None:
        return bt.first_term_start
    if bt.latest_term_end is not None:
        return bt.latest_term_end - 2
    return 1900


BioguideTarget.latest_term_start_or_first = staticmethod(_bioguide_start_fallback)  # type: ignore[attr-defined]


# --- Audit receipt helpers & Strict Fail-Closed Loader --------------------------------------------


def _collect_audit_receipts(bundle_root: Path) -> list[dict[str, Any]]:
    audit_dir = bundle_root / "audit"
    entries: list[dict[str, Any]] = []
    for audit_key, audit_filename in AUDIT_FILENAMES.items():
        apath = audit_dir / audit_filename
        if not apath.is_file():
            continue
        raw = apath.read_bytes()
        doc = json.loads(raw)
        entries.append({
            "name": audit_key,
            "path": relative_posix(apath, bundle_root),
            "sha256": sha256_bytes(raw),
            "bytes": len(raw),
            "stratum": doc.get("stratum"),
            "N_h": doc.get("N_h"),
            "n": doc.get("n"),
            "successes": doc.get("successes"),
            "errors": doc.get("errors"),
            "census": doc.get("census"),
        })
    return entries


def refresh_receipts_with_audits(bundle_dir: Path) -> dict[str, Any]:
    """Update ``RECEIPTS.json``'s ``audits`` section after writing audit JSONs and re-verify all digests."""
    bundle_root = bundle_dir.expanduser().resolve()
    receipts_file = bundle_root / "RECEIPTS.json"
    if not receipts_file.is_file():
        raise FileNotFoundError(f"WITNESS-LINKS-V2 RECEIPTS.json missing: {receipts_file}")
    payload = json.loads(receipts_file.read_text(encoding="utf-8"))
    payload["audits"] = _collect_audit_receipts(bundle_root)
    atomic_write_json(receipts_file, payload)
    errs = verify_receipt_digests(
        bundle_root,
        [*payload.get("outputs", ()), *payload.get("audits", ())],
    )
    if errs:
        raise ValueError(f"WITNESS-LINKS-V2 receipt verification failed after audit refresh: {errs}")
    return payload


def _receipt_bytes_match(exp: Mapping[str, Any], actual_len: int) -> bool:
    """Strictly verify receipt ``bytes`` field is an int matching ``actual_len`` (rejects None/bool)."""
    raw_bytes = exp.get("bytes")
    return isinstance(raw_bytes, int) and not isinstance(raw_bytes, bool) and raw_bytes == actual_len


def load_witness_links_v2_bundle(
    source: Pins | Path,
    *,
    verify_receipts: bool = True,
) -> WitnessLinksV2Bundle | None:
    """Load and strictly verify the ``WITNESS-LINKS-V2`` bundle from ``Pins`` or a local directory.

    Fail-closed contract:
    - On empty/absent ``Pins``: returns ``None``.
    - On partial ``Pins`` (missing any data, audit, or receipts pin): raises ``ValueError``.
    - On BOTH ``Pins`` and ``Path`` when ``verify_receipts=True``: EVERY required data output key
      (and every pinned/present audit key) must exist in ``RECEIPTS.json`` with exact SHA-256 and
      strict integer ``bytes`` match (rejecting ``None``/``bool``/tampering).
    """
    loaded: dict[str, pa.Table] = {}
    sha_map: dict[str, str] = {}
    name_map: dict[str, str] = {}
    audit_sha_map: dict[str, str] = {}
    fetched_at = DEFAULT_CREATED_AT

    if isinstance(source, Pins):
        all_required_pins = (*WL2_PIN_KEYS.values(), *WL2_AUDIT_PIN_KEYS.values())
        present = [key for key in all_required_pins if key in source]
        if not present:
            return None
        if len(present) != len(all_required_pins):
            missing = sorted(set(all_required_pins) - set(present))
            raise ValueError(
                f"WITNESS-LINKS-V2 pins incomplete (receipts + data + audit pins must be paired); missing {missing}"
            )

        receipts_payload = json.loads(source.bytes(WL2_PIN_KEYS["receipts"]))
        if ts := receipts_payload.get("generated_at"):
            fetched_at = _parse_iso_timestamp(str(ts))

        by_out_name = {
            entry["name"]: entry
            for entry in receipts_payload.get("outputs", ())
            if isinstance(entry, Mapping) and "name" in entry
        }
        for key in STRATUM_ORDER:
            pin_key = WL2_PIN_KEYS[key]
            body = source.bytes(pin_key)
            actual_sha = sha256_bytes(body)
            if verify_receipts:
                if key not in by_out_name:
                    raise ValueError(
                        f"WITNESS-LINKS-V2 RECEIPTS.json missing required output key {key!r}"
                    )
                exp = by_out_name[key]
                if actual_sha != exp.get("sha256") or not _receipt_bytes_match(exp, len(body)):
                    raise ValueError(
                        f"WITNESS-LINKS-V2 pin {pin_key!r} disagrees with RECEIPTS.json for {key!r}"
                    )
            loaded[key] = pq.read_table(io.BytesIO(body))
            sha_map[key] = actual_sha
            name_map[key] = pin_key

        by_audit_name = {
            entry["name"]: entry
            for entry in receipts_payload.get("audits", ())
            if isinstance(entry, Mapping) and "name" in entry
        }
        for akey, apin_key in WL2_AUDIT_PIN_KEYS.items():
            abody = source.bytes(apin_key)
            asha = sha256_bytes(abody)
            if verify_receipts:
                if akey not in by_audit_name:
                    raise ValueError(
                        f"WITNESS-LINKS-V2 RECEIPTS.json missing required audit key {akey!r}"
                    )
                exp = by_audit_name[akey]
                if asha != exp.get("sha256") or not _receipt_bytes_match(exp, len(abody)):
                    raise ValueError(
                        f"WITNESS-LINKS-V2 audit pin {apin_key!r} disagrees with RECEIPTS.json for {akey!r}"
                    )
            audit_sha_map[akey] = asha
    else:
        bundle_dir = Path(source).expanduser().resolve()
        receipts_file = bundle_dir / "RECEIPTS.json"
        if not receipts_file.is_file():
            raise FileNotFoundError(f"WITNESS-LINKS-V2 RECEIPTS.json missing: {receipts_file}")
        receipts_payload = json.loads(receipts_file.read_text(encoding="utf-8"))
        if ts := receipts_payload.get("generated_at"):
            fetched_at = _parse_iso_timestamp(str(ts))

        by_out_name = {
            entry["name"]: entry
            for entry in receipts_payload.get("outputs", ())
            if isinstance(entry, Mapping) and "name" in entry
        }
        if verify_receipts:
            for key in STRATUM_ORDER:
                if key not in by_out_name:
                    raise ValueError(
                        f"WITNESS-LINKS-V2 RECEIPTS.json missing required output key {key!r}"
                    )
            errs = verify_receipt_digests(
                bundle_dir,
                [*receipts_payload.get("outputs", ()), *receipts_payload.get("audits", ())],
            )
            if errs:
                raise ValueError(f"WITNESS-LINKS-V2 bundle digest verification failed: {errs}")

        out_dir = bundle_dir / "out"
        for key in STRATUM_ORDER:
            fname = OUTPUT_FILENAMES[key]
            body = (out_dir / fname).read_bytes()
            actual_sha = sha256_bytes(body)
            if verify_receipts:
                exp = by_out_name[key]
                if actual_sha != exp.get("sha256") or not _receipt_bytes_match(exp, len(body)):
                    raise ValueError(
                        f"WITNESS-LINKS-V2 file out/{fname} disagrees with RECEIPTS.json for {key!r}"
                    )
            loaded[key] = pq.read_table(io.BytesIO(body))
            sha_map[key] = actual_sha
            name_map[key] = WL2_PIN_KEYS[key]

        audit_dir = bundle_dir / "audit"
        by_audit_name = {
            entry["name"]: entry
            for entry in receipts_payload.get("audits", ())
            if isinstance(entry, Mapping) and "name" in entry
        }
        for akey, afname in AUDIT_FILENAMES.items():
            apath = audit_dir / afname
            if apath.is_file():
                abody = apath.read_bytes()
                asha = sha256_bytes(abody)
                if verify_receipts:
                    if akey not in by_audit_name:
                        raise ValueError(
                            f"WITNESS-LINKS-V2 RECEIPTS.json missing audit entry for existing audit/{afname}"
                        )
                    exp = by_audit_name[akey]
                    if asha != exp.get("sha256") or not _receipt_bytes_match(exp, len(abody)):
                        raise ValueError(
                            f"WITNESS-LINKS-V2 audit/{afname} disagrees with RECEIPTS.json for {akey!r}"
                        )
                audit_sha_map[akey] = asha

    return WitnessLinksV2Bundle(
        bioguide_recovery=loaded["bioguide_recovery"],
        former_moc=loaded["former_moc"],
        nominee_position=loaded["nominee_position"],
        courtlistener=loaded["courtlistener"],
        lda=loaded["lda"],
        fec_candidate=loaded["fec_candidate"],
        sources=frozenset(sha_map.values()),
        source_sha_by_table=sha_map,
        source_name_by_table=name_map,
        audit_sha_by_name=audit_sha_map,
        fetched_at=fetched_at,
    )


# --- Link-Only Integrator 3 Landing API (< 50 MiB tracemalloc peak, +0 Ledger IDs) ----------------


def build_witness_links_v2_landing(
    bundle: WitnessLinksV2Bundle,
    *,
    existing_spine_entities: Sequence[Mapping[str, Any]] | None = None,
    existing_targets: Iterable[tuple[str, str]] | None = None,
    target_audience_by_key: Mapping[tuple[str, str], str | tuple[str, str]] | None = None,
    reserved_witness_keys: Iterable[str] = (),
    quarantined_identifiers: Iterable[tuple[str, str]] = (),
    actor: str = ACTOR,
) -> WitnessLinksV2Landing:
    """Transform a verified ``WitnessLinksV2Bundle`` into Integrator-3-ready link-only structures.

    Invariants:
    - Strictly **link-only**: ``result.new_person_specs == ()`` (``+0`` new ledger IDs).
    - Scans ``existing_spine_entities`` indexing ONLY target identifiers referenced by ``bundle`` so
      210k+ spine scans allocate ``< 2 MiB`` RAM (``tracemalloc`` peak ``< 50 MiB``).
    - Fails closed on any non-publishable, inactive, missing, forbidden-role/system, or
      quarantined target entity, and on any reserved ``witness_key``.
    - Binds every emitted identifier, judgement, and columnar Arrow L1 claim cleanly to the pinned
      bundle Parquet ``source_sha256`` with ``0`` duplicate ``claim_id`` or ``judgement_id`` rows.
    """
    result = WitnessLinksV2Landing(sources=bundle.sources)
    reserved_wks: set[str] = {str(w).strip() for w in reserved_witness_keys if w and str(w).strip()}
    quarantined_id_set: frozenset[tuple[str, str]] = frozenset(
        (str(s), str(v)) for s, v in quarantined_identifiers
    )

    # Pre-collect ONLY the target (system, id) pairs referenced by the 6 bundle tables.
    needed_targets: set[tuple[str, str]] = set()
    for key in STRATUM_ORDER:
        tbl = bundle.table_by_key(key)
        if tbl.num_rows > 0:
            for ts, tid in zip(
                tbl["target_system"].to_pylist(),
                tbl["target_identifier"].to_pylist(),
                strict=True,
            ):
                needed_targets.add((str(ts), str(tid)))

    has_live_spine = existing_spine_entities is not None
    live_by_ident: dict[tuple[str, str], dict[str, Any]] = {}
    if existing_spine_entities is not None:
        for ent in existing_spine_entities:
            anchor = tuple(ent["anchor"])
            raw_idents = ent.get("identifiers", ())
            ent_pairs: list[tuple[str, str]] = [anchor]
            for item in raw_idents:
                pair = (str(item[0]), str(item[1]))
                ent_pairs.append(pair)
                if pair[0] == SYSTEM_WITNESS:
                    reserved_wks.add(pair[1])
            if anchor[0] == SYSTEM_WITNESS:
                reserved_wks.add(anchor[1])
            matched_keys = [p for p in ent_pairs if p in needed_targets]
            if not matched_keys:
                continue
            systems = {p[0] for p in ent_pairs}
            has_quar = bool(ent.get("has_quarantined_identifier", False)) or any(
                p in quarantined_id_set for p in ent_pairs
            )
            rec = {
                "anchor": anchor,
                "status": ent.get("status", "active"),
                "primary_role": ent.get("primary_role", ""),
                "audience": ent.get("audience", INTERNAL_AUDIENCE),
                "audience_ruling": ent.get("audience_ruling"),
                "systems": systems,
                "has_quarantined_identifier": has_quar,
            }
            for mk in matched_keys:
                live_by_ident[mk] = rec

    live_target_set = frozenset(existing_targets) if existing_targets is not None else None
    seen_wks: set[str] = set()
    seen_claim_ids: set[str] = set()
    seen_judgement_keys: set[tuple[tuple[str, str], tuple[str, str], str]] = set()

    # Columnar buffers for L1 Arrow `claims` table (`BUNDLE_CLAIMS_SCHEMA`).
    clm_ids: list[str] = []
    clm_src_sys: list[str] = []
    clm_src_id: list[str] = []
    clm_raw_val: list[str] = []
    clm_ekind: list[str] = []
    clm_h_sys: list[str] = []
    clm_h_id: list[str] = []
    clm_source: list[str] = []
    clm_status: list[str | None] = []
    clm_vf: list[Any] = []
    clm_vt: list[Any] = []
    clm_loc: list[str] = []
    clm_sha: list[str] = []

    for table_key in STRATUM_ORDER:
        expected_sys, expected_method, expected_grade, _stratum, _akey = STRATUM_TABLE_META[table_key]
        table = bundle.table_by_key(table_key)
        if table.num_rows == 0:
            continue
        source_name = bundle.source_name_by_table[table_key]
        source_sha = bundle.source_sha_by_table[table_key]

        for row in table.to_pylist():
            wk = validate_witness_key(row["witness_key"])
            if wk in reserved_wks:
                result.stats[f"{table_key}:skipped_reserved_witness_key"] += 1
                continue
            if wk in seen_wks:
                raise ValueError(f"Duplicate witness_key {wk!r} across WITNESS-LINKS-V2 tables")

            target_sys = str(row["target_system"])
            if target_sys != expected_sys:
                raise ValueError(
                    f"Unexpected target_system {target_sys!r} in {table_key} (expected {expected_sys!r})"
                )
            method = str(row["method_version"])
            if method != expected_method:
                raise ValueError(
                    f"Unexpected method_version {method!r} in {table_key} (expected {expected_method!r})"
                )
            grade = str(row["evidence_grade"])
            if grade != expected_grade:
                raise ValueError(
                    f"Unexpected evidence_grade {grade!r} in {table_key} (expected {expected_grade!r})"
                )

            target_id = validate_target_identifier(target_sys, str(row["target_identifier"]))
            target_key = (target_sys, target_id)

            if target_key in quarantined_id_set or (SYSTEM_WITNESS, wk) in quarantined_id_set:
                result.stats[f"{table_key}:blocked_quarantined"] += 1
                continue

            target_anchor = target_key
            judgement_aud = INTERNAL_AUDIENCE
            judgement_ruling: str | None = None

            if has_live_spine:
                target_rec = live_by_ident.get(target_key)
                if target_rec is None:
                    result.stats[f"{table_key}:target_missing_in_spine"] += 1
                    continue
                if (
                    target_rec["status"] != "active"
                    or target_rec["audience"] != PUBLIC_AUDIENCE
                    or target_rec["primary_role"] in FORBIDDEN_TARGET_ROLES
                    or bool(target_rec["systems"] & FORBIDDEN_TARGET_SYSTEMS)
                    or target_rec["has_quarantined_identifier"]
                ):
                    result.stats[f"{table_key}:blocked_non_publishable_or_privacy_wall"] += 1
                    continue
                target_anchor = target_rec["anchor"]
                judgement_aud = PUBLIC_AUDIENCE
                judgement_ruling = target_rec.get("audience_ruling")
            else:
                if live_target_set is not None and target_key not in live_target_set:
                    result.stats[f"{table_key}:target_missing_in_spine"] += 1
                    continue
                if target_audience_by_key is not None:
                    entry = target_audience_by_key.get(target_key)
                    if entry is None:
                        result.stats[f"{table_key}:blocked_non_publishable_or_privacy_wall"] += 1
                        continue
                    if isinstance(entry, tuple):
                        judgement_aud, judgement_ruling = entry[0], entry[1]
                    else:
                        judgement_aud, judgement_ruling = str(entry), None
                    if judgement_aud != PUBLIC_AUDIENCE:
                        result.stats[f"{table_key}:blocked_non_publishable_or_privacy_wall"] += 1
                        continue

            seen_wks.add(wk)
            reserved_wks.add(wk)

            locator = str(row["locator"])
            claim_id = f"clm-{_sha16(source_name, locator, SYSTEM_WITNESS, wk, *target_anchor, None)}"
            if claim_id in seen_claim_ids:
                raise ValueError(f"Duplicate claim_id {claim_id!r} in WITNESS-LINKS-V2 landing")
            seen_claim_ids.add(claim_id)

            clm_ids.append(claim_id)
            clm_src_sys.append(SYSTEM_WITNESS)
            clm_src_id.append(wk)
            clm_raw_val.append(wk)
            clm_ekind.append("person")
            clm_h_sys.append(target_anchor[0])
            clm_h_id.append(target_anchor[1])
            clm_source.append(method)
            clm_status.append(None)
            clm_vf.append(None)
            clm_vt.append(None)
            clm_loc.append(locator)
            clm_sha.append(source_sha)

            result.ct_identifiers.append({
                "entity_kind": "person",
                "target_anchor": target_anchor,
                "target_system": target_key[0],
                "target_identifier": target_key[1],
                "source_system": SYSTEM_WITNESS,
                "source_identifier": wk,
                "valid_from": None,
                "valid_through": None,
                "method_version": method,
                "locator": locator,
                "source_name": source_name,
                "source_sha256": source_sha,
            })

            left, right = sorted(((SYSTEM_WITNESS, wk), target_key))
            jkey = (left, right, method)
            if jkey in seen_judgement_keys:
                raise ValueError(f"Duplicate judgement pair {jkey!r} in WITNESS-LINKS-V2 landing")
            seen_judgement_keys.add(jkey)

            judgement_row: dict[str, Any] = {
                "kind": "person",
                "left": left,
                "right": right,
                "judgement": "positive",
                "grade": grade,
                "method": method,
                "actor": actor,
                "created_at": bundle.fetched_at,
                "rationale": str(row["rationale"]),
                "locator": locator,
                "source": source_name,
                "source_sha256": source_sha,
                "audience": judgement_aud,
            }
            if judgement_ruling is not None:
                judgement_row["audience_ruling"] = judgement_ruling
            result.ct_judgements.append(judgement_row)
            result.stats[f"{table_key}:ready"] += 1

    if clm_ids:
        order = sorted(range(len(clm_ids)), key=lambda i: clm_ids[i])
        result.claims = pa.table(
            {
                "claim_id": pa.array([clm_ids[i] for i in order], type=pa.string()),
                "source_system": pa.array([clm_src_sys[i] for i in order], type=pa.string()),
                "source_identifier": pa.array([clm_src_id[i] for i in order], type=pa.string()),
                "raw_value": pa.array([clm_raw_val[i] for i in order], type=pa.string()),
                "entity_kind": pa.array([clm_ekind[i] for i in order], type=pa.string()),
                "holder_system": pa.array([clm_h_sys[i] for i in order], type=pa.string()),
                "holder_identifier": pa.array([clm_h_id[i] for i in order], type=pa.string()),
                "claim_source": pa.array([clm_source[i] for i in order], type=pa.string()),
                "upstream_status": pa.array([clm_status[i] for i in order], type=pa.string()),
                "valid_from": pa.array([clm_vf[i] for i in order], type=pa.date32()),
                "valid_through": pa.array([clm_vt[i] for i in order], type=pa.date32()),
                "locator": pa.array([clm_loc[i] for i in order], type=pa.string()),
                "source_sha256": pa.array([clm_sha[i] for i in order], type=pa.string()),
            },
            schema=BUNDLE_CLAIMS_SCHEMA,
        )
    else:
        result.claims = _empty_table(BUNDLE_CLAIMS_SCHEMA)

    result.stats["total:ready"] = len(result.ct_identifiers)
    result.stats["total:claims"] = result.claims.num_rows
    result.stats["total:new_ledger_ids"] = 0
    return result


# --- Blind-Audit Sampler & Precision Gate Registry Entries ----------------------------------------


def draw_blind_audit_samples(
    bundle: WitnessLinksV2Bundle,
    *,
    quotas: Mapping[str, int | None] = AUDIT_SAMPLE_QUOTAS,
    seed: str = AUDIT_SAMPLE_SEED,
) -> dict[str, list[dict[str, Any]]]:
    """Draw deterministic seeded census/SRS blind-audit samples across all 6 Wave 2A strata."""
    out: dict[str, list[dict[str, Any]]] = {}
    for key in STRATUM_ORDER:
        rows = sorted(bundle.table_by_key(key).to_pylist(), key=lambda r: r["witness_key"])
        quota = quotas[key]
        if quota is None:
            out[key] = rows
            continue
        if quota > len(rows):
            raise ValueError(f"Audit quota {quota} for {key!r} exceeds frame size {len(rows)}")
        rng = random.Random(f"{seed}:{key}")
        out[key] = sorted(rng.sample(rows, quota), key=lambda r: r["witness_key"])
    return out


def audit_registry_entries(
    *,
    optional: bool = True,
    overrides: Mapping[str, Mapping[str, Any]] | None = None,
) -> tuple[PostEstimateAuditEntry, ...]:
    """Return all 6 digest-pinned ``PostEstimateAuditEntry`` objects matching ``precision.py``."""
    entries: list[PostEstimateAuditEntry] = []
    for key in STRATUM_ORDER:
        audit_key = STRATUM_TABLE_META[key][4]
        meta = dict(AUDIT_PINNED_META[audit_key])
        if overrides and audit_key in overrides:
            meta.update(overrides[audit_key])
        n_h = int(meta["N_h"])
        n = int(meta["n"])
        if n_h < 1 or n < 1:
            continue
        stratum = str(meta["stratum"])
        successes = int(meta["successes"])
        census = bool(meta.get("census", False))
        expected_sha = meta.get("expected_sha256")
        entries.append(
            PostEstimateAuditEntry(
                stratum=stratum,
                evidence_pin=str(meta["evidence_pin"]),
                N_h=n_h,
                n=n,
                successes=successes,
                census=census,
                optional=optional,
                expected_sha256=str(expected_sha) if expected_sha else None,
                validator=make_json_audit_validator(
                    stratum=stratum,
                    N_h=n_h,
                    n=n,
                    successes=successes,
                    census=census,
                ),
            )
        )
    return tuple(entries)


# --- CLI Entrypoint -------------------------------------------------------------------------------


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for building the link-only ``WITNESS-LINKS-V2`` acquisition bundle."""
    parser = argparse.ArgumentParser(
        description="Build the link-only WITNESS-LINKS-V2 acquisition bundle (Wave 2A, +0 ledger IDs)."
    )
    parser.add_argument("--bundle-dir", type=Path, required=True, help="Target WITNESS-LINKS-V2 bundle directory.")
    parser.add_argument("--catalog-dir", type=Path, required=True, help="Live seed-v34 catalog or linked/ directory.")
    parser.add_argument("--ct-raw-dir", type=Path, required=True, help="Pinned CT-OFFICIALS/raw directory.")
    parser.add_argument("--p1-people", type=Path, default=None, help="P1/bundle/people.parquet path.")
    parser.add_argument("--p2-voteview", type=Path, default=None, help="P2/out/voteview_members.parquet path.")
    parser.add_argument("--cl-non-a3", type=Path, default=None, help="CL-SCDB/out/non_a3_people.parquet path.")
    parser.add_argument("--cl-court-people", type=Path, default=None, help="CL-SCDB/raw/court_people.parquet path.")
    parser.add_argument("--cl-fjc-bridge", type=Path, default=None, help="CL-SCDB/out/cl_fjc_bridge.parquet path.")
    parser.add_argument("--lda-filings", type=Path, default=None, help="LDA-LOBBYISTS/raw/lobbying_filings.parquet path.")
    parser.add_argument("--lda-act-lob", type=Path, default=None, help="LDA-LOBBYISTS/raw/lobbying_activity_lobbyists.parquet path.")
    parser.add_argument("--lda-former-edges", type=Path, default=None, help="LDA-LOBBYISTS/out/former_official_edges.parquet path.")
    parser.add_argument("--fec-people", type=Path, default=None, help="FEC-CANDIDATES/out/fec_candidate_people.parquet path.")
    parser.add_argument("--fec-raw-history", type=Path, default=None, help="FEC-CANDIDATES/raw/fec_candidate_history.parquet path (11-col safe read only).")
    parser.add_argument("--dedupe-signals-path", type=Path, default=None, help="Optional internal_dedupe_signals.parquet path.")
    parser.add_argument("--generated-at", type=str, default=None, help="Optional deterministic ISO-8601 UTC timestamp.")
    args = parser.parse_args(argv)

    bundle_dir = args.bundle_dir.expanduser().resolve()
    summary = build_witness_links_v2_bundle(
        args.ct_raw_dir,
        bundle_dir / "out",
        catalog_linked_dir=args.catalog_dir,
        p1_people_path=args.p1_people,
        p2_voteview_path=args.p2_voteview,
        cl_non_a3_path=args.cl_non_a3,
        cl_court_people_path=args.cl_court_people,
        cl_fjc_bridge_path=args.cl_fjc_bridge,
        lda_filings_path=args.lda_filings,
        lda_act_lob_path=args.lda_act_lob,
        lda_former_edges_path=args.lda_former_edges,
        fec_people_path=args.fec_people,
        fec_raw_history_path=args.fec_raw_history,
        dedupe_signals_path=args.dedupe_signals_path,
        receipts_path=bundle_dir / "RECEIPTS.json",
        generated_at=args.generated_at,
    )
    print(json.dumps(summary["counts"], indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
