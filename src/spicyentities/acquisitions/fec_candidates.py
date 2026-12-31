"""Public Federal Election Commission (FEC) Candidates acquisition & landing bundle builder (Wave 4A-1, ss-si6u).

Acquires and verifies the digest-pinned upstream ``fec_candidate_history.parquet`` from
``https://data.spicygov.ai/`` under strict privacy and precision walls, and produces deterministic,
audit-verified federal candidate entity, cross-campaign deduplication, ``seed-v33`` spine alignment,
and review-queue tables:

1. **Hard 11-Column PII Allowlist (``FEC_SAFE_COLUMNS``)**:
   - Reads ``fec_candidate_history.parquet`` strictly via explicit PyArrow column projection
     ``columns=list(FEC_SAFE_COLUMNS)`` so residential address columns (``street_1``, ``street_2``,
     ``city``, ``state``, ``zip``) are NEVER read into memory, NEVER staged in DuckDB, and NEVER
     written to any output, label, claim, locator, audit, or queue artifact.
   - Enforces statutory privacy walls: NEVER emits individual contributor edges
     (``52 U.S.C. 30111(a)(4)``) or financial disclosure links (``5 U.S.C. 13107``), and NEVER links
     to ``sec_insider``, ``sec_reporting_trust``, ``sec_person``, or quarantined witnesses.

2. **Hard Embedded-PII Scrubber, 2-Comma Pre-Normalizer & Quarantine Classifier**:
   - Scrubs embedded PII inside raw FEC ``name`` strings BEFORE emitting ``canonical_name``,
     ``aliases``/``entity_labels``, or ``held_candidates``: 10-digit/formatted phone numbers,
     15-digit/long numeric IDs, SSNs, 5-/9-digit ZIPs, emails/``@`` handles, URLs, PO Boxes,
     embedded street addresses, unit/apt numbers, DOBs/calendar dates, 4-digit birth years,
     embedded FEC IDs, and bracketed/alphanumeric codes.
   - Pre-normalizes FEC 2-comma forms (``"BIDEN, JR., JOSEPH R."`` -> ``"BIDEN, JOSEPH R. JR."``),
     double commas (``"BRINK,, BRIDGET"`` -> ``"BRINK, BRIDGET"``), dot-glued/leading suffixes
     (``"SAIDE.JR., AHMAD"``, ``"GARCIA, JR. JOE S"``), leading credentials/titles after commas,
     joint presidential tickets (``"OBAMA, BARACK / JOSEPH R. BIDEN"`` -> primary candidate), and
     middle/first initial ``"V."`` vs Roman numeral ``"V"`` before calling
     ``spicy_docs_persons.normalize_person_name``.
   - Quarantines blank names, ``(NOT A CANDIDATE)`` disavowals, committee/organization/placeholder/
     joke strings, address-overwritten surnames (e.g. ``"375 ROB ROY DR, DAVID J SR SR"``), and
     re-issued mixed-person ``candidate_id``s (e.g. ``S2WY00018``, ``H0NY09056``, ``H0MI01039``) into
     ``held_candidates.parquet`` with PII tokens redacted.

3. **Splink 5.x (DuckDB) + Anti-Chaining Graph Gate (``spicyentities.matcher``) & ``seed-v33`` Alignment**:
   - Runs Splink DuckDB Fellegi-Sunter scoring with term-frequency adjustments and disjunctive
     multi-pass blocking: ``(norm_last, norm_first_prefix3, office_state)``,
     ``(norm_last, principal_committee_id)`` (plus hyphenated/maiden shared-PCC corroboration), and
     ``(norm_last, norm_first, party)``.
   - Treats shared ``principal_committee_id`` strictly as a corroborated signal — NEVER merging
     incompatible surnames (blocking running-mate/ticket committees such as Biden/Harris ``C00703975``).
   - Enforces hard cannot-link gates inside ``spicyentities.matcher.apply_anti_chaining_gate``:
     distinct ``seed-v33`` spine entities (``once_per_entity``), ``evaluation/challenge.jsonl`` +
     ledger negatives, generational suffix conflicts and uncorroborated father/son suffix asymmetry,
     middle-name/initial conflicts (enriched across all identifiers of each ``seed-v33`` entity),
     ``F. Middle Last`` first-initial mismatches, same-race opponent collisions, ``P1`` biographical
     birth/death-year bounds, competing same-name ``bioguide`` ambiguity, and iterative Tarjan
     bridge / transitive conflict cuts.
   - Emits verified ``fec-candidate-spine-link@v1`` links attaching unlinked ``fec_candidate`` IDs
     onto existing active ``publishable`` ``seed-v33`` spine entities instead of minting duplicates,
     and lands net-new ``federal_candidate`` clusters (anchored on lexicographically smallest
     ``candidate_id``, ``audience="publishable"``, ``PUBLIC_FEDERAL_CANDIDATES``) column-wise via
     ``landing_people.land_people_bulk`` with full L1 ``claims`` and scrubbed ``entity_labels``.

Nothing in this module performs network or filesystem I/O at import time.
"""

from __future__ import annotations

import argparse
import io
import json
import math
import random
import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import spicy_docs_persons as sdp
import splink.comparison_level_library as cll
import splink.comparison_library as cl
from refspec.spicyentities import FecCandidateKey, FecCommitteeKey, KeyErrorDiagnostic
from splink import DuckDBAPI, Linker, SettingsCreator, block_on

from spicyentities.acquisitions.manifest import (
    USER_AGENT,
    atomic_write_bytes,
    atomic_write_json,
    http_get_bytes,
    relative_posix,
    sha256_bytes,
    sha256_file,
    utc_now_iso,
    verify_receipt_digests,
)
from spicyentities.bundles import Pins
from spicyentities.guards import PERSON_PRIMARY_ROLES, system_pattern
from spicyentities.landing import _sha16
from spicyentities.landing_people import PeopleLanding, empty_people_landing, land_people_bulk
from spicyentities.matcher import (
    MatcherConfig,
    PersonMatchInput,
    ProjectedPersonRecord,
    ScoredCandidatePair,
    _given_names_compatible,
    _jaro_winkler,
    apply_anti_chaining_gate,
    project_person_record,
)
from spicyentities.precision import PostEstimateAuditEntry, make_json_audit_validator

# --- Bundle constants, PII allowlist, rulings, strata, and pinned upstream URL --------------------

DATA_BASE_URL = "https://data.spicygov.ai/"
BUNDLE_NAME = "FEC-CANDIDATES"
TICKET_ID = "ss-si6u"
ACTOR = "reconciler:ss-si6u"
DEFAULT_CREATED_AT = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)

FEC_GENERATION = "9b46012b2f206ec5c2ea46a2765c9eca866fa58eee38a22de68c013ffdf341ec"
FEC_HISTORY_SHA256 = "042dc8c63f0bde8b3e7afa435b0e4b9a0dcf7dc5e5d948181c54a19e0817944c"
FEC_HISTORY_BYTES = 4_547_268
FEC_HISTORY_ROWS = 130_986

# HARD 11-column PII allowlist — NEVER read `street_1`, `street_2`, `city`, `state`, `zip`.
FEC_SAFE_COLUMNS: tuple[str, ...] = (
    "candidate_id",
    "cycle",
    "name",
    "party",
    "election_year",
    "office_state",
    "office",
    "office_district",
    "incumbent_challenger_status",
    "status",
    "principal_committee_id",
)
FEC_FORBIDDEN_PII_COLUMNS: frozenset[str] = frozenset({
    "street_1",
    "street_2",
    "city",
    "state",
    "zip",
})

FEDERAL_CANDIDATE_PRIMARY_ROLE = "federal_candidate"
PUBLIC_AUDIENCE = "publishable"
INTERNAL_AUDIENCE = "internal_evidence_only"
PUBLIC_FEDERAL_CANDIDATES = "owner-public-federal-candidates@2026-12-08"

METHOD_CANDIDATE_LANDING = "fec-candidates@v1"
METHOD_DEDUPE = "fec-candidate-dedupe@v1"
METHOD_SPINE_LINK = "fec-candidate-spine-link@v1"

STRATUM_DEDUPE = f"person:fec_candidate~fec_candidate@{METHOD_DEDUPE}"
STRATUM_SPINE_LINK = f"person:fec_candidate~fec_candidate@{METHOD_SPINE_LINK}"

# Review-queue categories & rulings (Integrator 4 wires these into `rulings.py`).
CATEGORY_NON_CANDIDATE = "fec-non-candidate-or-junk"
RULING_NON_CANDIDATE = "owner-fec-non-candidate-closed"
CATEGORY_PII_HELD = "fec-embedded-pii-held"
RULING_PII_HELD = "owner-fec-embedded-pii-held"
CATEGORY_REISSUED_MIXED = "fec-reissued-mixed-id"
RULING_REISSUED_MIXED = "owner-fec-reissued-mixed-held"
CATEGORY_DEDUPE_CUT = "fec-dedupe-anti-chain-cut"
RULING_DEDUPE_CUT = "owner-fec-dedupe-cut-held"

FEC_RULING_SPECS: Mapping[str, tuple[str, str]] = {
    RULING_NON_CANDIDATE: (
        "closed",
        "FEC candidate row is blank, explicitly marked (NOT A CANDIDATE), or a non-person/committee/joke string (ss-si6u): excluded without minting",
    ),
    RULING_PII_HELD: (
        "held",
        "FEC candidate name field has its surname overwritten by embedded PII (street address) leaving no recoverable legal name (ss-si6u): held without publishing PII",
    ),
    RULING_REISSUED_MIXED: (
        "held",
        "FEC candidate_id carries incompatible multi-person names across cycles indicating an upstream re-issued or overwritten ID (ss-si6u): held without conflating people",
    ),
    RULING_DEDUPE_CUT: (
        "held",
        "FEC candidate merge pair cut by anti-chaining, bridge, or competing same-name legislator ambiguity gate (ss-si6u): held split",
    ),
}

FEC_CATEGORY_RULINGS: Mapping[str, str] = {
    CATEGORY_NON_CANDIDATE: RULING_NON_CANDIDATE,
    CATEGORY_PII_HELD: RULING_PII_HELD,
    CATEGORY_REISSUED_MIXED: RULING_REISSUED_MIXED,
    CATEGORY_DEDUPE_CUT: RULING_DEDUPE_CUT,
}

# Forbidden roles / systems for cross-spine alignment (privacy & statutory walls).
FORBIDDEN_SPINE_ROLES: frozenset[str] = frozenset({
    "sec_insider",
    "clinician",
})
FORBIDDEN_SPINE_SYSTEMS: frozenset[str] = frozenset({
    "sec_person",
    "sec_reporting_trust",
})

FEC_PIN_KEYS: Mapping[str, str] = {
    "receipts": "fec-candidates-receipts",
    "people": "fec-candidates-people",
    "memberships": "fec-candidates-memberships",
    "dedupe_links": "fec-candidates-dedupe-links",
    "spine_links": "fec-candidates-spine-links",
    "held_candidates": "fec-candidates-held",
}

OUTPUT_FILENAMES: Mapping[str, str] = {
    "people": "fec_candidate_people.parquet",
    "memberships": "fec_candidate_memberships.parquet",
    "dedupe_links": "fec_candidate_dedupe_links.parquet",
    "spine_links": "fec_candidate_spine_links.parquet",
    "held_candidates": "held_candidates.parquet",
}

FEC_AUDIT_PIN_KEYS: Mapping[str, str] = {
    "dedupe_audit": "fec-candidates-dedupe-audit",
    "spine_link_audit": "fec-candidates-spine-link-audit",
}

AUDIT_FILENAMES: Mapping[str, str] = {
    "dedupe_audit": "fec-dedupe-audit.json",
    "spine_link_audit": "fec-spine-link-audit.json",
}

DEDUPE_AUDIT_QUOTAS: Mapping[str, int] = {
    "shared_pcc": 30,
    "same_state": 40,
    "cross_office_splink": 30,
}

AUDIT_SAMPLE_SEED = "ss-si6u-fec-candidates-audit-2026-12-08-v2"
AUDIT_SCHEMA_VERSION = "fec-candidates-precision-audit@1"

# Populated from live bundle build + genuine Round 2 blind audit completion (2026-12-08).
DEDUPE_AUDIT_SHA256 = "e848a27148138df3ba8a9a95e5046d369ecea7c703bb1c309a232e48b1070b73"
SPINE_LINK_AUDIT_SHA256 = "90a122ff095e721ec024466e7f06cedc274d96d8622808931a9a7a173d7e2936"

AUDIT_PINNED_META: dict[str, dict[str, Any]] = {
    "dedupe_audit": {
        "stratum": STRATUM_DEDUPE,
        "evidence_pin": FEC_AUDIT_PIN_KEYS["dedupe_audit"],
        "N_h": 2730,
        "n": 100,
        "successes": 100,
        "census": False,
        "expected_sha256": DEDUPE_AUDIT_SHA256,
    },
    "spine_link_audit": {
        "stratum": STRATUM_SPINE_LINK,
        "evidence_pin": FEC_AUDIT_PIN_KEYS["spine_link_audit"],
        "N_h": 37,
        "n": 37,
        "successes": 37,
        "census": True,
        "expected_sha256": SPINE_LINK_AUDIT_SHA256,
    },
}


@dataclass(frozen=True, slots=True)
class UpstreamPin:
    """Digest-pinned upstream Parquet table from ``https://data.spicygov.ai/``."""

    filename: str
    family: str
    rel_url: str
    sha256: str
    byte_size: int
    expected_rows: int

    @property
    def url(self) -> str:
        return f"{DATA_BASE_URL}{self.rel_url}"


FEC_HISTORY_UPSTREAM_PIN = UpstreamPin(
    filename="fec_candidate_history.parquet",
    family="fec-candidate-history",
    rel_url=f"generations/fec-candidate-history/{FEC_GENERATION}/fec_candidate_history.parquet",
    sha256=FEC_HISTORY_SHA256,
    byte_size=FEC_HISTORY_BYTES,
    expected_rows=FEC_HISTORY_ROWS,
)

# --- Explicit Arrow output schemas ----------------------------------------------------------------

FEC_PEOPLE_SCHEMA: pa.Schema = pa.schema([
    pa.field("anchor_system", pa.string(), nullable=False),
    pa.field("anchor_identifier", pa.string(), nullable=False),
    pa.field("source_identifier_raw", pa.string(), nullable=False),
    pa.field("canonical_name", pa.string(), nullable=False),
    pa.field("birth_year", pa.int64(), nullable=True),
    pa.field("primary_role", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
    pa.field("audience_ruling", pa.string(), nullable=False),
    pa.field("aliases", pa.list_(pa.string()), nullable=False),
    pa.field("cluster_size", pa.int64(), nullable=False),
    pa.field("min_cycle", pa.int64(), nullable=False),
    pa.field("max_cycle", pa.int64(), nullable=False),
    pa.field("offices", pa.string(), nullable=False),
    pa.field("states", pa.string(), nullable=False),
    pa.field("parties", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
])

FEC_MEMBERSHIPS_SCHEMA: pa.Schema = pa.schema([
    pa.field("anchor_system", pa.string(), nullable=False),
    pa.field("anchor_identifier", pa.string(), nullable=False),
    pa.field("source_system", pa.string(), nullable=False),
    pa.field("source_identifier", pa.string(), nullable=False),
    pa.field("is_primary", pa.bool_(), nullable=False),
    pa.field("valid_from", pa.date32(), nullable=True),
    pa.field("valid_through", pa.date32(), nullable=True),
    pa.field("scrubbed_name", pa.string(), nullable=False),
    pa.field("min_cycle", pa.int64(), nullable=False),
    pa.field("max_cycle", pa.int64(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
])

FEC_DEDUPE_LINKS_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("left_source_system", pa.string(), nullable=False),
    pa.field("left_source_identifier", pa.string(), nullable=False),
    pa.field("right_source_system", pa.string(), nullable=False),
    pa.field("right_source_identifier", pa.string(), nullable=False),
    pa.field("judgement", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("match_tier", pa.string(), nullable=False),
    pa.field("audit_stratum", pa.string(), nullable=False),
    pa.field("match_weight", pa.float64(), nullable=False),
    pa.field("match_probability", pa.float64(), nullable=False),
    pa.field("left_name", pa.string(), nullable=False),
    pa.field("right_name", pa.string(), nullable=False),
    pa.field("left_cycles", pa.string(), nullable=False),
    pa.field("right_cycles", pa.string(), nullable=False),
    pa.field("left_offices", pa.string(), nullable=False),
    pa.field("right_offices", pa.string(), nullable=False),
    pa.field("left_states", pa.string(), nullable=False),
    pa.field("right_states", pa.string(), nullable=False),
    pa.field("left_parties", pa.string(), nullable=False),
    pa.field("right_parties", pa.string(), nullable=False),
    pa.field("shared_pccs", pa.string(), nullable=False),
    pa.field("rationale", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
])

FEC_SPINE_LINKS_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("target_anchor_system", pa.string(), nullable=False),
    pa.field("target_anchor_identifier", pa.string(), nullable=False),
    pa.field("target_person_id", pa.string(), nullable=False),
    pa.field("existing_fec_candidate_id", pa.string(), nullable=False),
    pa.field("new_fec_candidate_id", pa.string(), nullable=False),
    pa.field("left_source_system", pa.string(), nullable=False),
    pa.field("left_source_identifier", pa.string(), nullable=False),
    pa.field("right_source_system", pa.string(), nullable=False),
    pa.field("right_source_identifier", pa.string(), nullable=False),
    pa.field("judgement", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("match_tier", pa.string(), nullable=False),
    pa.field("match_weight", pa.float64(), nullable=False),
    pa.field("match_probability", pa.float64(), nullable=False),
    pa.field("existing_name", pa.string(), nullable=False),
    pa.field("new_name", pa.string(), nullable=False),
    pa.field("existing_cycles", pa.string(), nullable=False),
    pa.field("new_cycles", pa.string(), nullable=False),
    pa.field("existing_states", pa.string(), nullable=False),
    pa.field("new_states", pa.string(), nullable=False),
    pa.field("existing_parties", pa.string(), nullable=False),
    pa.field("new_parties", pa.string(), nullable=False),
    pa.field("shared_pccs", pa.string(), nullable=False),
    pa.field("rationale", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
    pa.field("audience_ruling", pa.string(), nullable=False),
])

HELD_CANDIDATES_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("category", pa.string(), nullable=False),
    pa.field("ruling", pa.string(), nullable=False),
    pa.field("reason", pa.string(), nullable=False),
    pa.field("left_source_system", pa.string(), nullable=False),
    pa.field("left_source_identifier", pa.string(), nullable=False),
    pa.field("right_source_system", pa.string(), nullable=True),
    pa.field("right_source_identifier", pa.string(), nullable=True),
    pa.field("proposed", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=True),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("detail", pa.string(), nullable=False),
])

BUNDLE_CLAIMS_SCHEMA: pa.Schema = pa.schema([
    pa.field("claim_id", pa.string(), nullable=False),
    pa.field("source_system", pa.string(), nullable=False),
    pa.field("source_identifier", pa.string(), nullable=False),
    pa.field("raw_value", pa.string(), nullable=False),
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("holder_system", pa.string(), nullable=True),
    pa.field("holder_identifier", pa.string(), nullable=True),
    pa.field("claim_source", pa.string(), nullable=False),
    pa.field("upstream_status", pa.string(), nullable=True),
    pa.field("valid_from", pa.date32(), nullable=True),
    pa.field("valid_through", pa.date32(), nullable=True),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("source_sha256", pa.string(), nullable=False),
])

# --- Embedded PII Scrubber & FEC Pre-Normalizer Regexes -------------------------------------------

_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
_AT_HANDLE_RE = re.compile(r"@\S*")
_URL_RE = re.compile(r"(?i)(?:https?://\S+|www\.\S+|\b[a-z0-9-]+\s*\.\s*(?:com|org|net|gov|edu|io)\b)")
_HTML_ENTITY_RE = re.compile(r"&#?\w+;")
_PO_BOX_RE = re.compile(r"(?i)\bP\.?\s*O\.?\s*BOX\s+[A-Z0-9-]+\b")
_LEADING_ADDR_SURNAME_RE = re.compile(
    r"^\s*\d{1,6}\s+[A-Z0-9.\s'-]+?\b"
    r"(?:DR|DRIVE|ST|STREET|AVE|AVENUE|RD|ROAD|LN|LANE|BLVD|BOULEVARD|CT|COURT|WAY|PKWY|HWY|PL|CIR|HALF)"
    r"\b[^,]*,",
    re.IGNORECASE,
)
_STREET_ADDR_RE = re.compile(
    r"(?i)\b\d{1,6}\s+(?:[NSEW]\.?\s+)?(?:[A-Za-z0-9.'-]+\s+){0,3}"
    r"(?:STREET|ST\.?|AVENUE|AVE\.?|BOULEVARD|BLVD\.?|ROAD|RD\.?|DRIVE|DR\.?|LANE|LN\.?|"
    r"COURT|CT\.?|PLACE|PL\.?|WAY|PARKWAY|PKWY\.?|HIGHWAY|HWY\.?|CIRCLE|CIR\.?|TERRACE|TER\.?|"
    r"TRAIL|TRL\.?|LOOP|ALLEY|ALY\.?)"
    r"(?:\s+(?:APT|STE|SUITE|UNIT|#)\.?\s*[A-Za-z0-9-]+)?\b"
)
_TRAIL_ADDR_AFTER_TITLE_RE = re.compile(r"(?i)\b(?:MR|MRS|MS|DR)\.?\s+\d{2,5}\s+[A-Z]{2,}\b")
_UNIT_APT_RE = re.compile(r"(?i)\b(?:UNIT|APT|SUITE|STE)\s*#?\s*\d+[A-Z0-9-]*\b|#\d+\b")
_PHONE_RE = re.compile(r"(?:\+?1[-.\s]?)?(?:\(\d{3}\)|\d{3})[-.\s]?\d{3}[-.\s]?\d{4}\b|\b\d{10}\b")
_SSN_RE = re.compile(r"\b\d{3}-\d{2}-\d{4}\b")
_ZIP9_RE = re.compile(r"\b\d{5}-\d{4}\b")
_LONG_NUM_RE = re.compile(r"\b\d{5,}\b")
_DATE_RE = re.compile(r"\b\d{1,2}[/-]\d{1,2}(?:[/-]\d{2,4})?\b")
_BIRTH_YEAR_RE = re.compile(r"(?i)\b(?:19\d{2}|20\d{2})\b(?:\s+(?:MALE|FEMALE)\b)?")
_TRUNC_YEAR_RE = re.compile(r"\s+\b19\d\b\s*$")
_EMBED_FEC_ID_RE = re.compile(r"\b(?:[HSP][0-9][A-Z0-9]{7}|C\d{8})\b")
_BRACKET_RE = re.compile(r"\[[^\]]*\]")
_PAREN_WITH_DIGIT_RE = re.compile(r"\([^)]*\d[^)]*\)")
_QUOTE_WITH_DIGIT_RE = re.compile(r'"[^"]*\d[^"]*"')
_VP_PAREN_RE = re.compile(r"(?i)\(\s*(?:V\.?P\.?|V-P|VICE[- ]?PRES(?:IDENT)?)(?:\s*[-–—]\s*[^)]*)?\s*\)")
_NOT_A_CAND_RE = re.compile(r"(?i)\(\s*NOT\s+A\s+CANDIDATE\s*\)")

_ORDINAL_SUBS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)\b2(?:ND|D)\b"), "II"),
    (re.compile(r"(?i)\b3(?:RD|D)\b"), "III"),
    (re.compile(r"(?i)\b4TH\b"), "IV"),
    (re.compile(r"(?i)\b5TH\b"), "V"),
    (re.compile(r"(?i)\b1ST\b"), ""),
    (re.compile(r"(?i)(\b(?:MR|MRS|MS|DR)\.\s+)3\b"), r"\1III"),
    (re.compile(r"(?i)([A-Z]\s+)111\b"), r"\1III"),
)
_ALNUM_CODE_RE = re.compile(r"(?i)\b(?:[A-Z]+\d+[A-Z0-9-]*|\d+[A-Z]+[A-Z0-9-]*)\b")
_STRAY_DIGITS_RE = re.compile(r"\b\d+\b")
_OCR_ZERO_IN_WORD_RE = re.compile(r"(?<=[A-Za-z])0(?=[A-Za-z])|(?<=[A-Za-z]{4})0\b")
_TRAILING_DIGIT_ON_NAME_RE = re.compile(r"(?<=[A-Za-z]{3})1\b")

_JUNK_CAND_RE = re.compile(
    r"(?i)(?:"
    r"\bCMTE\s+TO\s+ELECT\b|\bCOMMITTEE\s+TO\s+ELECT\b|\bFOR\s+(?:CONGRESS|SENATE|PRESIDENT|PREZ|HOUSE)\b|"
    r"\bJEWISH\s+FOUNDATION\b|\bREPUBLICAN\s+PARTY\b|\bOF\s+THE\s+UNITED\s+STATES\s+OF\b|"
    r"\bPRESIDENT\s+QUINCI\b|\bQUINCI\s+PRYCE\b|\bPRYCE,\s*[^\n]*\bQUINCI\b|"
    r"\bCANDIDATE\s+PAGE\b|\bNONE\s+OF\s+THE\b|\bLITERALLY\s+ANYBODY\b|"
    r"\bTHIS\s+IS\s+FAKE\b|\bXXX+\b|\bDEEZ\s*NUT|\bCEEDEEZ\s+NUTS\b|\bNUTS,\s*KAREN\s+DEEZ\b|"
    r"\bSUCK\s+MY\s+NUTS\b|\bBITCH\s+PLEASE\b|\bPONZI\s+SCHEMES?\s+SUCK\b|\bFUCK\b|\bSHIT\b|\bASSHOLE\b|"
    r"\bCUTEST\s+DOG\s+EVER\b|\bNOTBRUCEWAYNE\b|\bTHE\s+COCKROACH\b|\bTHE\s+PUPPET\b|"
    r"\bDOG,\s*(?:MOOSE|SEVEN)\s+THE\b|\bDOG\s+EA\b|\bHAMSTER,\s*LUCILLE\b|\bCLAUS,\s*SANTA\b|"
    r"\bCHRIST,\s*JESUS\b|\bJESUS\s+CHRIST\b|\bANTICHRIST\b|\bSKELETAL,\s*MR,\s*THANK\b|"
    r"\bGOD\s+100%|\bL'EFFETPAP\b|\bRACEBAITER\b|\bHEY\s+HE\s+STOLE\b|\bULTRA-MC\b|\bIRON\s+MAN\b|"
    r"\bBARSIK\s*\(CAT\)|\bMAX\s+CAT\b|\bLILYBEE\s+CAT\b|\bGO\s+VEGAN\b|\bPRO-LIFE\b|\bVOTE\s+FOR\b|"
    r"\bDOCTOR\s+FN\b|\bBODDIE,\s*PRESIDENT\b|\bR19\s+BODDIE\b|\bREALITY,\s*CANDIDATE\b|\bFIEND,\s*THE\b|"
    r"\bLOLMYNAMEISJON\b|\bBUSHDID\b|\bROBOT,\s*RALLY\b|\bWIZARD,\s*HARVEY\b|\bPOTATO,\s*PAUL\b|"
    r"\bTHE\s+SAVAGE,\s*WALT\b|\bMATTFLORES,\s*THE\b|\bWMC,\s*REECE\s+WMC\b|\bANNA,\s*SANTA\b|"
    r"\bREP\s+PARTY\s+REP\b|\bFOGGYBOTTOM,\s*MRS\b|\bJEKYLL,\s*DR\.|\bCAESAR,\s*PRESIDENT\s+EMPEROR\b|"
    r"\bMESSIAH,\s*\(|\bPOTUS,\s*FUTURE\s+MADAM\b|\bFRIENDS\s+OF\b|\bPOLITICAL\s+ACTION\b|"
    r"\bVICTORY\s+FUND\b|\bLEADERSHIP\s+FUND\b|\bCITIZENS\s+FOR\b|\bAMERICANS\s+FOR\b|"
    r"\bYODA\b|\bSTARWARS\b|\bGRYFFINDOR\b|\bPIKACHU\b|\bKERMIT\s+FROG\b|\bFROG,\s*KERMIT\b|"
    r"\bNO\s+MIDDLE\s+NAME\b|\bAKA\s+BATMAN\b|\bTHE\s+PRINCE\s+OF\s+LOVE\b|\bSCHOOL\s+SCHOOL\b|"
    r"\bHIP-?HOP\s+FOR\s+PRESIDENT\b|\bBARACK\s+OBAMA\s+MANDELA\b|\bMANDELA,\s*BARACK\s+OBAMA\b|"
    r"\bKURT\s+(?:DONALD\s+)?COBAIN\b|\bCOBAIN,\s*KURT\b|\bBEYONC[EÉ\?]?\s+GISELLE\s+KNOWLES\b|"
    r"\bKNOWLES,\s*BEYONC|\bMALCOLM\s+X\b|\bX,\s*MALCOLM\b|"
    r"\b(?:KARDASHIAN|ZEN|WOODMEN|AFRICACANA|FRANCO|TEDASTAIN|SUAVE|TORSANNNNANNA|BRAZIL|CANADA|DOT|MORMAN|ANDERSON),\s*QUINCI\b"
    r")"
)
_NORMALIZED_JUNK_RE = re.compile(
    r"(?i)(?:"
    r"\bTHIS\s+IS\s+FAKE\b|\bHIP-?HOP\s+FOR\s+PRESIDENT\b|\bFOR\s+(?:PREZ|PRESIDENT|CONGRESS|SENATE|HOUSE)\b|"
    r"\bQUINCI\s+PRYCE\b|\bQUINCI\s+(?:PRESTON\s+KARDASHIAN|ZEN|WOODMEN|AFRICACANA|FRANCO|TEDASTAIN|SUAVE|TORSANNNNANNA|BRAZIL|CANADA|DOT|MORMAN|ANDERSON)\b|"
    r"\bSUCK\s+MY\s+NUTS\b|\bCEEDEEZ\s+NUTS\b|\bBITCH\s+PLEASE\b|\bPONZI\s+SCHEMES?\s+SUCK\b|"
    r"\bYODA\b|\bSTARWARS\b|\bGRYFFINDOR\b|\bPIKACHU\b|\bKERMIT\s+FROG\b|"
    r"\bBEYONC[EÉ]?\s+GISELLE\s+KNOWLES\b|\bBARACK\s+OBAMA\s+MANDELA\b|\bKURT\s+(?:DONALD\s+)?COBAIN\b|"
    r"\bMALCOLM\s+X\.?\b|\bNO\s+MIDDLE\s+NAME\b|\bAKA\s+BATMAN\b|\bTHE\s+PRINCE\s+OF\s+LOVE\b|"
    r"\bKURIOS\s+(?:INSPECTOR\s+)?I\.?\b|\bJOE\s+NOBODY\s+MAGEE\b|\bHORACE\s+GODZILLA\s+ASHLEY\b"
    r")"
)

_PLACEHOLDER_TAIL_RE = re.compile(r"(?i)(?:\s*-\s*NONE\s*-|\bN\s*/\s*A\b|\bNONE\b|\bPOTUS\b|\bSUFFIX\b)")
_TWO_COMMA_SUF_RE = re.compile(r"^([^,]+),\s*(JR|SR|II|III|IV|V)\.?\s*,\s*(.+)$", re.IGNORECASE)
_TWO_COMMA_CRED_RE = re.compile(
    r"^([^,]+),\s*((?:ESQ|MD|PHD|JD|DDS|DVM|DO|CPA|RN|MSPH|MPH|MBA|DPM)\.?(?:\s+(?:ESQ|MD|PHD|JD|DDS|DVM|DO|CPA|RN|MSPH|MPH|MBA|DPM)\.?)*)\s*,\s*(.+)$",
    re.IGNORECASE,
)
_ONE_COMMA_LEAD_SUF_RE = re.compile(r"^([^,]+),\s*(JR|SR|II|III|IV)(?:\.\s*|\s+)([A-Za-z].+)$", re.IGNORECASE)
_BEFORE_COMMA_CRED_RE = re.compile(r"(?i)\s+(?:D\.?V\.?M\.?|M\.?D\.?|PH\.?D\.?|ESQ\.?|J\.?D\.?|D\.?D\.?S\.?|M\.?S\.?P\.?H\.?|M\.?P\.?H\.?|D\.?P\.?M\.?)\s*$")
_DOT_SUF_BEFORE_COMMA_RE = re.compile(r"(?i)\.(JR|SR|II|III|IV)\.?\s*$")
_COMPOUND_MIL_RANK_RE = re.compile(
    r"(?i)\b(?:LT\.?\s*COL\.?|LTCOL\.?|BRIG\.?\s*GEN\.?|MAJ\.?\s*GEN\.?|LT\.?\s*GEN\.?|"
    r"REAR\s+ADM\.?|VICE\s+ADM\.?|SGT\.?\s*MAJ\.?|M\.?SGT\.?|T\.?SGT\.?|S\.?SGT\.?)\b\.?"
)
_INLINE_HON_CRED_RE = re.compile(
    r"(?i)\b(?:MR\.?|MRS\.?|MS\.?|MISS|DR\.?|MISTER|REV\.?|REVEREND|HON\.?|HONORABLE|SIR|"
    r"CONGRESSMAN|CONGRESSWOMAN|SEN\.?|SENATOR|REP\.?|PROF\.?|ESQ\.?|ESQUIRE|"
    r"M\.?D\.?|PH\.?D\.?|D\.?D\.?S\.?|D\.?V\.?M\.?|F\.?A\.?C\.?S\.?|L\.?T\.?C\.?|"
    r"M\.?S\.?P\.?H\.?|M\.?P\.?H\.?|M\.?B\.?A\.?|D\.?P\.?M\.?|PHARMD|PSYD|C\.?P\.?A\.?|"
    r"USN|USAF|USA|USMC|USCG|COMMANDER|CMDR\.?|CDR\.?|RET\.?|RETIRED|LLC|DRMIL|ADMM|UNREG)\b\.?"
)
# Single-word military ranks & medical/professional suffixes stripped ONLY in the given/middle
# portion when at least one non-rank alphabetic given token remains (protects surnames like
# "Captain" and real first names like "Major R. Owens" or "Gen Olson", and protects "O'D" via negative lookbehind).
_AFTER_ONLY_RANK_CRED_RE = re.compile(
    r"(?i)(?<!')\b(?:COL\.?|CAPT\.?|SGT\.?|MAJ\.?|ADM\.?|GEN\.?|FR\.?|D\.?C\.?|O\.?D\.?|R\.?N\.?)\b\.?(?!')"
)
_LEAD_AFTER_COMMA_TITLE_RE = re.compile(
    r"(?i)^(?:MR\.?|MRS\.?|MS\.?|MISS|DR\.?|MD|M\.D\.|ESQ\.?|BISHOP|CHIEF|REV\.?|REVEREND|"
    r"COLONEL|PRESIDENT|PASTOR|FATHER|LT\.?\s*COL\.?|LTCOL\.?|BRIG\.?\s*GEN\.?|"
    r"COL\.?|CAPT\.?|SGT\.?|CDR\.?|CMDR\.?|ADM\.?|PROF\.?)\s+(?=[A-Za-z])"
)
_LEAD_V_INITIAL_RE = re.compile(r"^(V\.?)\s+([A-Za-z].*)$", re.IGNORECASE)
_PAREN_NICK_RE = re.compile(r"\([^)]*\)")
_QUOTE_NICK_RE = re.compile(r'"[^"]*"|\'[^\']*\'')

# Final zero-PII output assertion regex (checked against EVERY emitted canonical_name & alias).
_EMITTED_PII_FORBIDDEN_RE = re.compile(
    r"(?i)(?:"
    r"@|"
    r"\b\d{5,}\b|"
    r"\b\d{3}[-.\s]\d{3}[-.\s]\d{4}\b|"
    r"\b\d{3}-\d{2}-\d{4}\b|"
    r"\b\d{1,2}[/-]\d{1,2}[/-]\d{2,4}\b|"
    r"\b(?:19\d{2}|20\d{2})\b|"
    r"\bP\.?\s*O\.?\s*BOX\b|"
    r"\b\d+\s+[A-Z]+\s+(?:ST|STREET|AVE|AVENUE|RD|ROAD|DR|DRIVE|LN|LANE|BLVD|CT|WAY|PKWY|HWY)\b|"
    r"\d"
    r")"
)

_REAL_GIVEN_TITLE_COLLISIONS: frozenset[str] = frozenset({
    "edd",
    "major",
    "justice",
    "general",
    "rabbi",
    "gen",
})

_SUFFIX_DISPLAY: Mapping[str, str] = {
    "jr": "Jr.",
    "sr": "Sr.",
    "ii": "II",
    "iii": "III",
    "iv": "IV",
    "v": "V",
    "vi": "VI",
    "vii": "VII",
    "viii": "VIII",
}

_LOWER_SURNAME_PARTICLES: frozenset[str] = frozenset({
    "de", "del", "della", "der", "den", "da", "di", "du", "la", "le", "van", "von", "dos", "das", "los", "las",
})

# Explicit Scottish/Irish Mac* surnames taking internal CamelCase (prevents mangling non-Scottish names
# like Maciejewski, Macareno, Maclovio, Maciel, Machek, Macklin, Machado, Macias).
_SCOTTISH_MAC_SURNAMES: frozenset[str] = frozenset({
    "macallister", "macarthur", "macaulay", "macauley", "macbain", "macbride", "maccabe",
    "maccallum", "maccartney", "maccormack", "maccormick", "macculloch", "maccutcheon",
    "macdermaid", "macdermott", "macdonald", "macdonnell", "macdougall", "macduff",
    "macewen", "macfarlane", "macgillivray", "macglaflin", "macgovern", "macgowan",
    "macgregor", "macguffie", "macinnes", "macintyre", "macivor", "mackell", "mackintosh",
    "maclachlan", "maclaren", "maclean", "macleay", "maclellan", "macleod", "macmillan",
    "macmullen", "macnair", "macnaughton", "macnaul", "macneal", "macnealy", "macneil",
    "macneill", "macnicol", "macphee", "macpherson", "macqueen", "macrae", "macruari",
    "mactaggart", "mactavish", "macvicar",
})

_NON_INFORMATIVE_PARTIES: frozenset[str] = frozenset({"", "UNK", "UN", "NNE", "OTH", "NONE", "NPA"})


# --- Data structures ------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ScrubbedFecName:
    """Result of scrubbing embedded PII and normalizing one raw FEC candidate ``name``."""

    raw_name: str
    scrubbed_prepped: str | None
    display_name: str | None
    normalized: sdp.NormalizedPersonName | None
    pii_tags: tuple[str, ...]
    has_vp_marker: bool
    is_joint_ticket: bool
    quarantine_category: str | None = None
    quarantine_reason: str | None = None


@dataclass(frozen=True, slots=True)
class SpineEntityInfo:
    """Active ``seed-v33`` person entity metadata used for cross-campaign alignment and guards."""

    person_id: str
    anchor: tuple[str, str]
    canonical_name: str
    birth_year: int | None
    death_year: int | None
    primary_role: str
    audience: str
    fec_candidate_ids: frozenset[str]
    known_middles: frozenset[str]
    known_suffixes: frozenset[str]
    all_systems: frozenset[str]


@dataclass(slots=True)
class CandidateProfile:
    """Aggregated safe profile of one FEC ``candidate_id`` across all filing cycles (11-col safe only)."""

    candidate_id: str
    canonical_name: str
    aliases: tuple[str, ...]
    normalized: sdp.NormalizedPersonName
    last_compact: str
    first: str
    effective_given: str
    given_canon: str
    middle: str
    suffix: str
    min_cycle: int
    max_cycle: int
    max_internal_cycle_gap: int
    cycles: frozenset[int]
    offices: frozenset[str]
    states: frozenset[str]
    districts: frozenset[tuple[str, str]]
    parties: frozenset[str]
    pccs: frozenset[str]
    race_keys: frozenset[tuple[int, str, str, str, str, str]]
    has_vp_marker: bool
    pii_tags: tuple[str, ...]
    locator: str
    spine_entity: SpineEntityInfo | None = None


@dataclass(frozen=True, slots=True)
class FecCandidatesBundle:
    """Verified ``FEC-CANDIDATES`` acquisition bundle loaded from ``Pins`` or a local directory."""

    people: pa.Table
    memberships: pa.Table
    dedupe_links: pa.Table
    spine_links: pa.Table
    held_candidates: pa.Table
    sources: frozenset[str]
    source_sha_by_table: Mapping[str, str]
    source_name_by_table: Mapping[str, str]
    audit_sha_by_name: Mapping[str, str]
    fetched_at: datetime


@dataclass(slots=True)
class FecCandidatesLanding:
    """Integrator-ready records for ``_seed_data.py`` (``BulkRows`` + spine attachments + L1 claims)."""

    people_landing: PeopleLanding = field(default_factory=empty_people_landing)
    spine_attachments: list[dict[str, Any]] = field(default_factory=list)
    spine_claims: list[dict[str, Any]] = field(default_factory=list)
    claims_bulk: pa.Table = field(default_factory=lambda: _empty_table(BUNDLE_CLAIMS_SCHEMA))
    judgements: list[dict[str, Any]] = field(default_factory=list)
    held_queue: list[dict[str, Any]] = field(default_factory=list)
    held_decided: dict[str, str] = field(default_factory=dict)
    sources: frozenset[str] = field(default_factory=frozenset)
    stats: Counter[str] = field(default_factory=Counter)


# --- Schema & validation helpers ------------------------------------------------------------------


def _empty_table(schema: pa.Schema) -> pa.Table:
    return pa.table([pa.array([], type=f.type) for f in schema], schema=schema)


def _table_from_rows(rows: Sequence[Mapping[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return _empty_table(schema)
    arrays = [pa.array([row[f.name] for row in rows], type=f.type) for f in schema]
    return pa.table(arrays, schema=schema)


def validate_fec_candidate_id(raw: str | None) -> tuple[str | None, str | None]:
    """Validate one ``fec_candidate`` ID against RefSpec ``FecCandidateKey``."""
    if raw is None:
        return None, "null candidate_id"
    val = str(raw).strip().upper()
    if not val:
        return None, "blank candidate_id"
    try:
        FecCandidateKey(val)
    except (KeyErrorDiagnostic, ValueError) as exc:
        return None, str(exc)
    return val, None


def validate_fec_committee_id(raw: str | None) -> str | None:
    """Return canonical ``C00...`` FEC committee ID if valid against ``FecCommitteeKey``, else ``None``."""
    if raw is None:
        return None
    val = str(raw).strip().upper()
    if not val:
        return None
    try:
        FecCommitteeKey(val)
    except (KeyErrorDiagnostic, ValueError):
        return None
    return val


def read_fec_safe_table(raw_parquet: Path) -> pa.Table:
    """Read ONLY the 11 non-PII ``FEC_SAFE_COLUMNS`` from ``fec_candidate_history.parquet``.

    Hard privacy boundary: ``street_1``, ``street_2``, ``city``, ``state``, and ``zip`` are NEVER
    projected or loaded into Python/Arrow/DuckDB memory.
    """
    file_schema = pq.read_schema(raw_parquet)
    missing = [col for col in FEC_SAFE_COLUMNS if col not in file_schema.names]
    if missing:
        raise ValueError(f"FEC parquet {raw_parquet} missing required safe columns: {missing}")
    tbl = pq.read_table(raw_parquet, columns=list(FEC_SAFE_COLUMNS))
    if set(tbl.column_names) != set(FEC_SAFE_COLUMNS):
        raise ValueError(f"Projected FEC table columns mismatch: {tbl.column_names}")
    if leaked := (set(tbl.column_names) & FEC_FORBIDDEN_PII_COLUMNS):
        raise ValueError(f"CRITICAL PII VIOLATION: forbidden columns present: {sorted(leaked)}")
    return tbl


def redact_pii_for_detail(raw: str | None) -> str:
    """Redact any embedded PII tokens from a raw string before placing it in ``held_candidates`` detail."""
    if raw is None:
        return "<null>"
    s = str(raw).strip()
    if _LEADING_ADDR_SURNAME_RE.match(s):
        s = _LEADING_ADDR_SURNAME_RE.sub("[REDACTED:street_address], ", s)
    for label, rx in (
        ("email", _EMAIL_RE),
        ("at_handle", _AT_HANDLE_RE),
        ("url", _URL_RE),
        ("po_box", _PO_BOX_RE),
        ("street_address", _STREET_ADDR_RE),
        ("street_address", _TRAIL_ADDR_AFTER_TITLE_RE),
        ("address_unit", _UNIT_APT_RE),
        ("phone", _PHONE_RE),
        ("ssn", _SSN_RE),
        ("zip9", _ZIP9_RE),
        ("numeric_id", _LONG_NUM_RE),
        ("date", _DATE_RE),
        ("birth_year", _BIRTH_YEAR_RE),
    ):
        s = rx.sub(f"[REDACTED:{label}]", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def assert_no_emitted_pii(text: str, *, context: str = "") -> None:
    """Fail-closed invariant: assert zero phone/email/address/DOB/ZIP/digit leaks in emitted names."""
    if _EMITTED_PII_FORBIDDEN_RE.search(text):
        raise ValueError(f"PII/digit leak detected in emitted text ({context}): {text!r}")


# --- Name Title-Casing, PII Scrubbing & Pre-Normalization -----------------------------------------


def _title_case_token(tok: str, *, is_surname_part: bool = False, is_first_surname_tok: bool = False) -> str:
    if not tok:
        return ""
    if "-" in tok:
        return "-".join(
            _title_case_token(sub, is_surname_part=is_surname_part, is_first_surname_tok=(is_first_surname_tok and i == 0))
            for i, sub in enumerate(tok.split("-"))
        )
    low = tok.lower()
    if is_surname_part and not is_first_surname_tok and low in _LOWER_SURNAME_PARTICLES:
        return low
    if len(low) == 1:
        return f"{low.upper()}."
    if "'" in low:
        head, tail = low.split("'", 1)
        if head in ("o", "d", "l") and tail:
            return f"{head.upper()}'{tail[:1].upper()}{tail[1:]}"
        return f"{head[:1].upper()}{head[1:]}'{tail[:1].upper()}{tail[1:]}"
    if low.startswith("mc") and len(low) >= 4:
        return f"Mc{low[2:3].upper()}{low[3:]}"
    if low in _SCOTTISH_MAC_SURNAMES:
        return f"Mac{low[3:4].upper()}{low[4:]}"
    return f"{low[:1].upper()}{low[1:]}"


def _dedupe_consecutive_tokens(parts: list[str]) -> list[str]:
    """Collapse consecutive duplicate tokens (e.g. ``Paul F. F. Welday`` -> ``Paul F. Welday``),
    preserving genuine 2-word reduplicated names (``Tuika Tuika``) when ``len(parts) == 2``.
    """
    if len(parts) < 3:
        return parts
    out: list[str] = []
    prev_key = ""
    for tok in parts:
        key = re.sub(r"[^a-z]", "", tok.lower())
        if key and key == prev_key:
            continue
        out.append(tok)
        prev_key = key
    return out


def _format_display_name(
    before_surname: str | None,
    after_given: str | None,
    norm: sdp.NormalizedPersonName,
) -> str:
    """Format a clean Title-Cased ``First [Middle] Last [Suffix]`` display name from scrubbed text."""
    # Prefer preserving hyphens/apostrophes from the scrubbed source tokens while staying 100% digit-free.
    given_parts: list[str] = []
    if norm.first:
        given_parts.append(_title_case_token(norm.first))
    if norm.middle:
        for mt in norm.middle.split():
            given_parts.append(_title_case_token(mt))

    surname_parts: list[str] = []
    if before_surname:
        raw_s_clean = re.sub(r"[^A-Za-z'\-\s]", " ", before_surname)
        raw_s_clean = re.sub(r"\s+", " ", raw_s_clean).strip()
        # Strip trailing generational suffix from raw surname if already captured in norm.suffix
        if raw_s_clean:
            raw_toks = [t.strip("-") for t in raw_s_clean.split() if t.strip("-")]
            while len(raw_toks) >= 2 and raw_toks[-1].lower() in ("jr", "sr", "ii", "iii", "iv", "v"):
                raw_toks.pop()
            # Verify cleaned raw_toks align with norm.last so we never leak extra junk into display name
            raw_joined = re.sub(r"[^a-z]", "", "".join(raw_toks).lower())
            norm_joined = re.sub(r"[^a-z]", "", norm.last.lower())
            if raw_joined == norm_joined and raw_toks:
                for i, st in enumerate(raw_toks):
                    surname_parts.append(_title_case_token(st, is_surname_part=True, is_first_surname_tok=(i == 0)))
    if not surname_parts and norm.last:
        for i, st in enumerate(norm.last.split()):
            surname_parts.append(_title_case_token(st, is_surname_part=True, is_first_surname_tok=(i == 0)))

    out_parts = _dedupe_consecutive_tokens([*given_parts, *surname_parts])
    if norm.suffix:
        out_parts.append(_SUFFIX_DISPLAY.get(norm.suffix.lower(), norm.suffix.upper()))
    display = re.sub(r"\s+", " ", " ".join(p for p in out_parts if p)).strip()
    return display


def _canonical_given_via_sdp(token: str) -> str:
    if not token:
        return ""
    cands = sdp.canonical_given_names(token)
    if len(cands) == 1:
        return next(iter(cands))
    return token


def pre_normalize_fec_name(raw_name: str | None) -> ScrubbedFecName:
    """Scrub embedded PII, pre-normalize FEC 2-comma/double-comma syntax, and parse via ``spicy_docs_persons``.

    Guarantees:
    - Any embedded phone, 15-digit/long numeric ID, SSN, email/``@`` handle, URL, PO Box, street
      address, DOB, birth year, or ZIP is scrubbed BEFORE emitting ``display_name`` or ``normalized``.
    - Address-corrupted surnames, blank names, ``(NOT A CANDIDATE)`` disavowals, and committee/joke
      names return ``normalized=None`` with an explicit ``quarantine_category`` and ``quarantine_reason``.
    - 2-comma ``"LAST, SUFFIX, FIRST"`` (e.g. ``"BIDEN, JR., JOSEPH R."``) and double-comma
      ``"LAST,, FIRST"`` (e.g. ``"BRINK,, BRIDGET"``) pre-normalize cleanly while preserving middle
      initial ``"V."`` and leading first initial ``"V"`` (e.g. ``"SCHWEIZER, V GENE"``).
    """
    if raw_name is None or not str(raw_name).strip():
        return ScrubbedFecName(
            raw_name="" if raw_name is None else str(raw_name),
            scrubbed_prepped=None,
            display_name=None,
            normalized=None,
            pii_tags=(),
            has_vp_marker=False,
            is_joint_ticket=False,
            quarantine_category=CATEGORY_NON_CANDIDATE,
            quarantine_reason="blank_name",
        )

    raw_str = str(raw_name)
    s = raw_str.strip()
    pii_tags: list[str] = []
    is_joint_ticket = False

    if _NOT_A_CAND_RE.search(s):
        return ScrubbedFecName(
            raw_name=raw_str,
            scrubbed_prepped=None,
            display_name=None,
            normalized=None,
            pii_tags=("not_a_candidate",),
            has_vp_marker=False,
            is_joint_ticket=False,
            quarantine_category=CATEGORY_NON_CANDIDATE,
            quarantine_reason="explicit_not_a_candidate",
        )
    if _HTML_ENTITY_RE.search(s):
        return ScrubbedFecName(
            raw_name=raw_str,
            scrubbed_prepped=None,
            display_name=None,
            normalized=None,
            pii_tags=("html_entity",),
            has_vp_marker=False,
            is_joint_ticket=False,
            quarantine_category=CATEGORY_NON_CANDIDATE,
            quarantine_reason="html_entity_junk",
        )
    if _JUNK_CAND_RE.search(s):
        return ScrubbedFecName(
            raw_name=raw_str,
            scrubbed_prepped=None,
            display_name=None,
            normalized=None,
            pii_tags=(),
            has_vp_marker=False,
            is_joint_ticket=False,
            quarantine_category=CATEGORY_NON_CANDIDATE,
            quarantine_reason="non_person_or_committee_or_joke",
        )
    if _LEADING_ADDR_SURNAME_RE.match(s):
        return ScrubbedFecName(
            raw_name=raw_str,
            scrubbed_prepped=None,
            display_name=None,
            normalized=None,
            pii_tags=("street_address",),
            has_vp_marker=False,
            is_joint_ticket=False,
            quarantine_category=CATEGORY_PII_HELD,
            quarantine_reason="embedded_pii_corrupted_surname",
        )

    # Joint presidential ticket ("OBAMA, BARACK / JOSEPH R. BIDEN") -> retain primary candidate only.
    if re.search(r"\s+/\s+", s):
        left = re.split(r"\s+/\s+", s, maxsplit=1)[0].strip()
        if "," in left:
            s = left
            is_joint_ticket = True
    if s.upper().endswith(", SHANAHAN, NICOLE"):
        s = s[: -len(", SHANAHAN, NICOLE")].strip()
        is_joint_ticket = True

    has_vp_marker = bool(_VP_PAREN_RE.search(s))
    if has_vp_marker:
        s = _VP_PAREN_RE.sub(" ", s)

    # Hard embedded-PII scrubbing pass.
    for tag, rx in (
        ("email", _EMAIL_RE),
        ("at_handle", _AT_HANDLE_RE),
        ("url_domain", _URL_RE),
        ("po_box", _PO_BOX_RE),
        ("street_address", _STREET_ADDR_RE),
        ("street_address", _TRAIL_ADDR_AFTER_TITLE_RE),
        ("address_unit", _UNIT_APT_RE),
        ("phone", _PHONE_RE),
        ("ssn", _SSN_RE),
        ("zip9", _ZIP9_RE),
        ("long_numeric_id", _LONG_NUM_RE),
        ("dob_or_date", _DATE_RE),
        ("birth_year", _BIRTH_YEAR_RE),
        ("birth_year", _TRUNC_YEAR_RE),
        ("embedded_fec_id", _EMBED_FEC_ID_RE),
        ("bracket_tag", _BRACKET_RE),
        ("paren_digit", _PAREN_WITH_DIGIT_RE),
        ("quote_digit", _QUOTE_WITH_DIGIT_RE),
    ):
        if rx.search(s):
            s = rx.sub(" ", s)
            pii_tags.append(tag)

    # OCR 0-for-O inside alpha names ("H0WARD" -> "HOWARD") and trailing stray "1" ("ANDREW1" -> "ANDREW").
    if _OCR_ZERO_IN_WORD_RE.search(s):
        s = _OCR_ZERO_IN_WORD_RE.sub("O", s)
        pii_tags.append("ocr_zero_fix")
    if _TRAILING_DIGIT_ON_NAME_RE.search(s):
        s = _TRAILING_DIGIT_ON_NAME_RE.sub("", s)
        pii_tags.append("trailing_digit_fix")

    # Normalize ordinal suffixes ("2ND"/"3RD"/"4TH") to Roman numerals before stripping stray digits.
    for rx, rep in _ORDINAL_SUBS:
        if rx.search(s):
            s = rx.sub(rep, s)
    if _ALNUM_CODE_RE.search(s):
        s = _ALNUM_CODE_RE.sub(" ", s)
        pii_tags.append("alnum_code")
    if _STRAY_DIGITS_RE.search(s):
        s = _STRAY_DIGITS_RE.sub(" ", s)
        pii_tags.append("stray_digits")
    if _PLACEHOLDER_TAIL_RE.search(s):
        s = _PLACEHOLDER_TAIL_RE.sub(" ", s)

    s = re.sub(r"[*]+", " ", s)
    s = re.sub(r"(?i)\bMS\.?/MR\.?", " ", s)
    s = re.sub(r"(?i)\bMR/", " ", s)
    # FEC Latin-1->ASCII replacement '?' inside alphabetic names:
    # - D?AMICO / O?CONNOR -> apostrophe ("D'AMICO", "O'CONNOR")
    # - MU?OZ / BOLA?OS / TREVI?O -> Spanish 'ñ' ASCII transliteration ("MUNOZ", "BOLANOS", "TREVINO")
    # - V?RONIQUE / CARR?T -> acute/circumflex vowel 'E' ("VERONIQUE", "CARRET")
    # - remaining '?' -> stripped cleanly without inventing arbitrary letters.
    s_for_parse = re.sub(r"(?i)\b([DLO])\?(?=[AEIOU])", r"\1'", s)
    s_for_parse = re.sub(r"(?i)(?<=[AEIOU])\?(?=O(?:\b|S\b|Z\b|R\b))", "N", s_for_parse)
    s_for_parse = re.sub(r"(?i)(?<=[BCDFGHJKLMNPQRSTVWXYZ])\?(?=[BCDFGHJKLMNPQRSTVWXYZ])", "E", s_for_parse)
    s_for_parse = re.sub(r"\?", "", s_for_parse)
    s_for_parse = re.sub(r"\s+", " ", s_for_parse).strip()
    s_for_parse = re.sub(r",\s*,+", ", ", s_for_parse)
    s_for_parse = re.sub(r"(?:,\s*)+$", "", s_for_parse).strip()

    if not s_for_parse or not any(ch.isalpha() for ch in s_for_parse):
        qcat = CATEGORY_PII_HELD if pii_tags else CATEGORY_NON_CANDIDATE
        return ScrubbedFecName(
            raw_name=raw_str,
            scrubbed_prepped=None,
            display_name=None,
            normalized=None,
            pii_tags=tuple(dict.fromkeys(pii_tags)),
            has_vp_marker=has_vp_marker,
            is_joint_ticket=is_joint_ticket,
            quarantine_category=qcat,
            quarantine_reason="empty_after_pii_scrub",
        )

    # Pre-normalize FEC 2-comma ("BIDEN, JR., JOSEPH R.") and leading-suffix/credential forms.
    if m := _TWO_COMMA_SUF_RE.match(s_for_parse):
        s_for_parse = f"{m.group(1).strip()}, {m.group(3).strip()} {m.group(2).strip()}"
    elif m := _TWO_COMMA_CRED_RE.match(s_for_parse):
        s_for_parse = f"{m.group(1).strip()}, {m.group(3).strip()}"
    elif m := _ONE_COMMA_LEAD_SUF_RE.match(s_for_parse):
        s_for_parse = f"{m.group(1).strip()}, {m.group(3).strip()} {m.group(2).strip()}"

    before_for_display: str | None = None
    after_for_display: str | None = None

    if "," in s_for_parse:
        parts = [p.strip() for p in s_for_parse.split(",") if p.strip()]
        if len(parts) < 2:
            qcat = CATEGORY_PII_HELD if pii_tags else CATEGORY_NON_CANDIDATE
            return ScrubbedFecName(
                raw_name=raw_str,
                scrubbed_prepped=None,
                display_name=None,
                normalized=None,
                pii_tags=tuple(dict.fromkeys(pii_tags)),
                has_vp_marker=has_vp_marker,
                is_joint_ticket=is_joint_ticket,
                quarantine_category=qcat,
                quarantine_reason="missing_given_or_surname",
            )
        before = parts[0]
        extra_suf = ""
        if m := _DOT_SUF_BEFORE_COMMA_RE.search(before):
            extra_suf = m.group(1)
            before = _DOT_SUF_BEFORE_COMMA_RE.sub("", before).strip()
        before = _BEFORE_COMMA_CRED_RE.sub("", before).strip()
        after = " ".join(parts[1:])
        if extra_suf:
            after = f"{after} {extra_suf}"
        if re.fullmatch(r"\([^)]+\)", after):
            after = after[1:-1].strip()
        while _LEAD_AFTER_COMMA_TITLE_RE.match(after):
            cand_after = _LEAD_AFTER_COMMA_TITLE_RE.sub("", after).strip()
            if cand_after:
                after = cand_after
            else:
                break
        cleaned_after = _COMPOUND_MIL_RANK_RE.sub(" ", after)
        cleaned_after = _INLINE_HON_CRED_RE.sub(" ", cleaned_after)
        # Strip inline single-word military ranks & credentials ONLY when another non-rank token remains
        # (protects real given names like "Major R. Owens" and "Gen Olson").
        rank_stripped = re.sub(r"\s+", " ", _AFTER_ONLY_RANK_CRED_RE.sub(" ", cleaned_after)).strip()
        if rank_stripped and any(len(t) >= 2 for t in re.findall(r"[A-Za-z]+", rank_stripped)):
            cleaned_after = rank_stripped
        cleaned_after = re.sub(r"\s+", " ", cleaned_after).strip()
        if cleaned_after:
            after = cleaned_after
        # Protect two-letter given initials ("HAYWORTH, JD", "CARY, CJ L") before sdp credential collapse.
        after = re.sub(r"(?i)^(JD|CJ)\b(?=$|\s)", lambda m: f"{m.group(1)[0]}.{m.group(1)[1]}.", after)

        before_for_display = before
        after_for_display = after

        if _LEAD_V_INITIAL_RE.match(after):
            prepped = f"{after} {before}"
            parsed = sdp.normalize_person_name(prepped, surname_first=False)
        else:
            prepped = f"{before}, {after}"
            parsed = sdp.normalize_person_name(prepped, surname_first=True)
            # A title can be the given name when stripping it leaves only initials.
            # Keep the parser's suffix and initials separate, and respect a full given name.
            if parsed.last and not parsed.is_non_person and (not parsed.first or parsed.is_initial_only_given):
                a_no_paren = _PAREN_NICK_RE.sub(" ", after)
                a_toks = re.findall(r"[A-Za-z]+", a_no_paren.lower())
                first_ov = a_toks[0] if a_toks else ""
                title_before_initials = parsed.is_initial_only_given and parsed.detected_titles == (first_ov,)
                if first_ov in _REAL_GIVEN_TITLE_COLLISIONS and (not parsed.first or title_before_initials):
                    suf_ov = parsed.suffix
                    if title_before_initials:
                        rem_toks = list(parsed.given_tokens)
                    else:
                        rem_toks = a_toks[1:]
                        if rem_toks and rem_toks[-1] in ("jr", "sr", "ii", "iii", "iv", "v"):
                            popped = rem_toks.pop()
                            suf_ov = suf_ov or popped
                    mid_ov = " ".join(rem_toks)
                    mid_init = "".join(t[0] for t in rem_toks if t)
                    parsed = sdp.NormalizedPersonName(
                        raw=prepped,
                        name_key=f"{first_ov} {parsed.last}",
                        first_last_key=f"{first_ov} {parsed.last}",
                        first=first_ov,
                        middle=mid_ov,
                        middle_initial=mid_init,
                        last=parsed.last,
                        suffix=suf_ov,
                        effective_given=first_ov,
                        is_initial_only_given=False,
                        surname_first=True,
                        tokens=(first_ov, *parsed.family_tokens),
                        given_tokens=(first_ov, *rem_toks),
                        family_tokens=parsed.family_tokens,
                    )
    else:
        prepped = _COMPOUND_MIL_RANK_RE.sub(" ", s_for_parse)
        prepped = re.sub(r"\s+", " ", _INLINE_HON_CRED_RE.sub(" ", prepped)).strip() or s_for_parse
        parsed = sdp.normalize_person_name(prepped, surname_first=False)

    if parsed.is_non_person or not parsed.first or not parsed.last:
        qcat = CATEGORY_PII_HELD if ("address_unit" in pii_tags or "street_address" in pii_tags) else CATEGORY_NON_CANDIDATE
        reason = f"sdp_non_person:{parsed.non_person_reason}" if parsed.is_non_person else "missing_first_or_last"
        return ScrubbedFecName(
            raw_name=raw_str,
            scrubbed_prepped=prepped,
            display_name=None,
            normalized=None,
            pii_tags=tuple(dict.fromkeys(pii_tags)),
            has_vp_marker=has_vp_marker,
            is_joint_ticket=is_joint_ticket,
            quarantine_category=qcat,
            quarantine_reason=reason,
        )

    # Quarantine single-letter surnames ("B. B. B.", "Don J. T.", "Tom T.", "Malcolm X.").
    if len(re.sub(r"[^a-z]", "", parsed.last)) <= 1:
        return ScrubbedFecName(
            raw_name=raw_str,
            scrubbed_prepped=prepped,
            display_name=None,
            normalized=None,
            pii_tags=tuple(dict.fromkeys(pii_tags)),
            has_vp_marker=has_vp_marker,
            is_joint_ticket=is_joint_ticket,
            quarantine_category=CATEGORY_NON_CANDIDATE,
            quarantine_reason="single_letter_surname",
        )

    display = _format_display_name(before_for_display, after_for_display, parsed)
    # Run junk/spam/profanity/fictional filter on normalized display name too (catches comma-inverted fakes).
    if _NORMALIZED_JUNK_RE.search(display):
        return ScrubbedFecName(
            raw_name=raw_str,
            scrubbed_prepped=prepped,
            display_name=None,
            normalized=None,
            pii_tags=tuple(dict.fromkeys(pii_tags)),
            has_vp_marker=has_vp_marker,
            is_joint_ticket=is_joint_ticket,
            quarantine_category=CATEGORY_NON_CANDIDATE,
            quarantine_reason="non_person_or_committee_or_joke",
        )
    assert_no_emitted_pii(display, context=f"pre_normalize_fec_name({raw_str[:40]!r})")

    return ScrubbedFecName(
        raw_name=raw_str,
        scrubbed_prepped=prepped,
        display_name=display,
        normalized=parsed,
        pii_tags=tuple(dict.fromkeys(pii_tags)),
        has_vp_marker=has_vp_marker,
        is_joint_ticket=is_joint_ticket,
    )


# --- Live seed-v33 spine, P1 biography, & challenge.jsonl readers ---------------------------------


def load_challenge_negatives(challenge_path: Path | None) -> tuple[
    frozenset[tuple[tuple[str, str], tuple[str, str]]],
    frozenset[str],
    frozenset[str],
]:
    """Read ``evaluation/challenge.jsonl`` and return ``(negative_pairs, same_name_bioguides, dime_shared_fec_ids)``."""
    if challenge_path is None or not challenge_path.is_file():
        return frozenset(), frozenset(), frozenset()
    neg_pairs: set[tuple[tuple[str, str], tuple[str, str]]] = set()
    same_name_bios: set[str] = set()
    dime_shared_fecs: set[str] = set()
    for line in challenge_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        item = json.loads(line)
        if item.get("entity_kind") != "person":
            continue
        cat = item.get("category", "")
        if item.get("expected") == "different":
            left = (str(item["left"]["system"]).lower(), str(item["left"]["id"]))
            right = (str(item["right"]["system"]).lower(), str(item["right"]["id"]))
            pair = (left, right) if left <= right else (right, left)
            neg_pairs.add(pair)
        if cat == "same-name-legislators":
            if item["left"]["system"] == "bioguide":
                same_name_bios.add(str(item["left"]["id"]))
            if item["right"]["system"] == "bioguide":
                same_name_bios.add(str(item["right"]["id"]))
        elif cat == "dime-shared-fec-different-people":
            if m := re.search(r"FEC\s+([HSP][0-9][A-Z0-9]{7})", str(item.get("basis", ""))):
                dime_shared_fecs.add(m.group(1))
    return frozenset(neg_pairs), frozenset(same_name_bios), frozenset(dime_shared_fecs)


def load_spine_reference_from_dir(
    spine_dir: Path,
    *,
    p1_people_parquet: Path | None = None,
) -> tuple[
    dict[str, SpineEntityInfo],
    dict[tuple[str, str], set[str]],
    frozenset[tuple[tuple[str, str], tuple[str, str]]],
]:
    """Load read-only ``seed-v33`` spine reference tables.

    Accepts either a compiled catalog directory (containing ``../spicyentities-cat-data/tables/linked``
    or ``tables/linked``) or the ``linked/`` Parquet directory directly.

    Returns
    -------
    fec_to_spine:
        Mapping ``fec_candidate_id -> SpineEntityInfo`` for ALL active spine entities holding a
        ``fec_candidate`` identifier.
    bioguide_name_index:
        Mapping ``(last_compact, given_canon) -> set[bioguide_id]`` across ALL active ``bioguide``
        legislators in ``seed-v33`` (used to detect father/son ambiguity when one legislator lacks
        an ``fec_candidate`` ID, e.g. Walter B. Jones Sr. ``J000256`` vs Jr. ``J000255``).
    known_negatives:
        Active negative person judgements in ``linked/entity-judgements.parquet``.
    """
    cand_dirs = (
        spine_dir,
        spine_dir / "linked",
        spine_dir / "tables" / "linked",
        spine_dir.parent / "spicyentities-cat-data" / "tables" / "linked",
    )
    linked_dir = next((d for d in cand_dirs if (d / "entity-identifiers.parquet").is_file()), None)
    if linked_dir is None:
        raise FileNotFoundError(f"Could not locate linked/entity-identifiers.parquet near {spine_dir}")

    # Optional P1 death_year lookup (read-only) to block post-mortem committee inheritance merges.
    death_year_by_bio: dict[str, int] = {}
    if p1_people_parquet is not None and p1_people_parquet.is_file():
        p1_tbl = pq.read_table(p1_people_parquet, columns=["source_identifier", "death_date"])
        for bio, ddate in zip(p1_tbl["source_identifier"].to_pylist(), p1_tbl["death_date"].to_pylist(), strict=True):
            if bio and ddate and len(str(ddate)) >= 4 and str(ddate)[:4].isdigit():
                death_year_by_bio[str(bio)] = int(str(ddate)[:4])

    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '2GB'")
        ids_path = str((linked_dir / "entity-identifiers.parquet").resolve()).replace("'", "''")
        ppl_path = str((linked_dir / "people.parquet").resolve()).replace("'", "''")
        jdg_path = str((linked_dir / "entity-judgements.parquet").resolve()).replace("'", "''")

        fec_rows = con.execute(
            f"""
WITH fec_pids AS (
  SELECT DISTINCT person_id
  FROM read_parquet('{ids_path}')
  WHERE entity_kind = 'person' AND source_system = 'fec_candidate' AND person_id IS NOT NULL
),
all_sys AS (
  SELECT i.person_id,
         ARRAY_AGG(DISTINCT i.source_system) AS systems,
         ARRAY_AGG(DISTINCT i.source_identifier) FILTER (WHERE i.source_system = 'fec_candidate') AS fids,
         ARG_MAX(i.source_system, CASE WHEN i.is_primary THEN 1 ELSE 0 END) AS anc_sys,
         ARG_MAX(i.source_identifier, CASE WHEN i.is_primary THEN 1 ELSE 0 END) AS anc_id
  FROM read_parquet('{ids_path}') AS i
  JOIN fec_pids USING (person_id)
  WHERE i.entity_kind = 'person'
  GROUP BY i.person_id
)
SELECT p.person_id, a.anc_sys, a.anc_id, p.canonical_name, p.birth_year,
       p.primary_role, p.audience, a.fids, a.systems
FROM read_parquet('{ppl_path}') AS p
JOIN all_sys AS a USING (person_id)
WHERE p.status = 'active'
"""
        ).fetchall()

        fec_to_spine: dict[str, SpineEntityInfo] = {}
        for pid, asys, aid, cname, byear, role, aud, fids, systems in fec_rows:
            np = sdp.normalize_person_name(cname or "", surname_first=False)
            mids = frozenset({np.middle} if np.middle else ())
            sufs = frozenset({np.suffix} if np.suffix else ())
            dyear = death_year_by_bio.get(str(aid)) if asys == "bioguide" else None
            info = SpineEntityInfo(
                person_id=str(pid),
                anchor=(str(asys), str(aid)),
                canonical_name=str(cname or ""),
                birth_year=int(byear) if byear is not None else None,
                death_year=dyear,
                primary_role=str(role),
                audience=str(aud),
                fec_candidate_ids=frozenset(str(x) for x in (fids or ())),
                known_middles=mids,
                known_suffixes=sufs,
                all_systems=frozenset(str(x) for x in (systems or ())),
            )
            for fid in info.fec_candidate_ids:
                fec_to_spine[fid] = info

        # Index ALL active bioguide legislators by (last_compact, given_canon) for competing-legislator ambiguity guard.
        bio_rows = con.execute(
            f"""
SELECT i.source_identifier, p.canonical_name, p.birth_year
FROM read_parquet('{ids_path}') AS i
JOIN read_parquet('{ppl_path}') AS p USING (person_id)
WHERE i.entity_kind = 'person' AND i.source_system = 'bioguide' AND i.is_primary
  AND p.status = 'active'
"""
        ).fetchall()
        bioguide_name_index: dict[tuple[str, str], set[str]] = defaultdict(set)
        for bio_id, cname, byear in bio_rows:
            # Only consider legislators plausibly alive during FEC era (1980+) or unknown birth_year.
            if byear is not None and int(byear) < 1885:
                continue
            np = sdp.normalize_person_name(cname or "", surname_first=False)
            if np.last and np.effective_given:
                lc = re.sub(r"\s+", "", np.last)
                gc = _canonical_given_via_sdp(np.effective_given)
                bioguide_name_index[(lc, gc)].add(str(bio_id))

        neg_rows = con.execute(
            f"""
SELECT left_source_system, left_source_identifier, right_source_system, right_source_identifier
FROM read_parquet('{jdg_path}')
WHERE entity_kind = 'person' AND judgement = 'negative' AND retracted_at IS NULL
"""
        ).fetchall()
        known_negatives: set[tuple[tuple[str, str], tuple[str, str]]] = set()
        for ls, li, rs, ri in neg_rows:
            left = (str(ls).lower(), str(li))
            right = (str(rs).lower(), str(ri))
            known_negatives.add((left, right) if left <= right else (right, left))

        return fec_to_spine, dict(bioguide_name_index), frozenset(known_negatives)
    finally:
        con.close()


# --- Upstream Fetcher -----------------------------------------------------------------------------


def fetch_pinned_fec_parquet(
    raw_dir: Path,
    *,
    force: bool = False,
    pin: UpstreamPin = FEC_HISTORY_UPSTREAM_PIN,
) -> dict[str, Any]:
    """Fetch ``fec_candidate_history.parquet`` with explicit ``User-Agent`` and verify exact SHA-256."""
    raw_dir.mkdir(parents=True, exist_ok=True)
    target = raw_dir / pin.filename
    if target.is_file() and not force:
        actual_sha = sha256_file(target)
        actual_bytes = target.stat().st_size
        if actual_sha == pin.sha256 and actual_bytes == pin.byte_size:
            return {
                "path": f"raw/{pin.filename}",
                "family": pin.family,
                "url": pin.url,
                "sha256": actual_sha,
                "bytes": actual_bytes,
                "fetched_at": utc_now_iso(),
                "user_agent": USER_AGENT,
            }
    status, _headers, body = http_get_bytes(pin.url, timeout=120, user_agent=USER_AGENT)
    if status != 200:
        raise RuntimeError(f"GET {pin.url} returned HTTP {status}")
    actual_sha = sha256_bytes(body)
    if actual_sha != pin.sha256:
        raise ValueError(
            f"Upstream digest mismatch for {pin.filename}: got {actual_sha}, expected {pin.sha256}"
        )
    if len(body) != pin.byte_size:
        raise ValueError(
            f"Upstream size mismatch for {pin.filename}: got {len(body)}, expected {pin.byte_size}"
        )
    atomic_write_bytes(target, body)
    return {
        "path": f"raw/{pin.filename}",
        "family": pin.family,
        "url": pin.url,
        "sha256": actual_sha,
        "bytes": len(body),
        "fetched_at": utc_now_iso(),
        "user_agent": USER_AGENT,
    }


# --- Profile Aggregation, Splink Scoring, & Anti-Chaining Deduplication ---------------------------


def _is_disjoint_multi_person_history(
    parsed_rows: Sequence[tuple[Mapping[str, Any], ScrubbedFecName]],
) -> bool:
    """Detect a single ``candidate_id`` re-issued/overwritten across cycles to different people.

    Uses structured per-row name compatibility (rather than bag-of-tokens or 3-char prefix overlap)
    so genuine married-name shifts, nicknames, and middle-name-as-given filings are preserved while
    re-issued multi-person IDs (e.g. ``H6NC05117``, ``H2CA46073``, ``H2WA03019``, ``H4FL16088``,
    ``H6LA07081``, ``H6VA08104``, ``H0TX10042``, ``H2WV01037``, ``H2IN07047``) are quarantined.
    """
    if len(parsed_rows) < 2:
        return False

    # Aggregate unique parsed name variants with their active cycles, parties, PCCs, and parenthetical/quoted nicknames.
    variants: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    for h, sc in parsed_rows:
        np = sc.normalized
        if np is None:
            continue
        key = (np.last, np.effective_given, np.middle, np.suffix)
        rec = variants.get(key)
        if rec is None:
            rec = {
                "norm": np,
                "last_compact": re.sub(r"\s+", "", np.last),
                "cycles": set(),
                "parties": set(),
                "pccs": set(),
                "districts": set(),
                "nick_toks": set(),
            }
            variants[key] = rec
        if h.get("cycle") is not None:
            rec["cycles"].add(int(h["cycle"]))
        pty = str(h.get("party") or "").strip().upper()
        if pty and pty not in _NON_INFORMATIVE_PARTIES:
            rec["parties"].add(pty)
        if (vpcc := validate_fec_committee_id(h.get("pcc"))) is not None:
            rec["pccs"].add(vpcc)
        dist = str(h.get("office_district") or "").strip().zfill(2)
        if dist and dist != "00":
            rec["districts"].add(dist)
        for m_nick in (*_PAREN_NICK_RE.findall(sc.raw_name), *_QUOTE_NICK_RE.findall(sc.raw_name)):
            for nt in re.findall(r"[A-Za-z]{2,}", m_nick):
                rec["nick_toks"].add(nt.lower())

    uniq = list(variants.values())
    if len(uniq) < 2:
        return False

    def _given_variants_compatible(
        n1: sdp.NormalizedPersonName,
        n2: sdp.NormalizedPersonName,
        nicks1: set[str],
        nicks2: set[str],
        *,
        shared_pcc: bool,
    ) -> bool:
        g1_set = (
            {n1.first, n1.effective_given}
            | nicks1
            | sdp.canonical_given_names(n1.first)
            | sdp.canonical_given_names(n1.effective_given)
            | {c for nt in nicks1 for c in sdp.canonical_given_names(nt)}
        )
        g2_set = (
            {n2.first, n2.effective_given}
            | nicks2
            | sdp.canonical_given_names(n2.first)
            | sdp.canonical_given_names(n2.effective_given)
            | {c for nt in nicks2 for c in sdp.canonical_given_names(nt)}
        )
        g1_set.discard("")
        g2_set.discard("")
        if g1_set & g2_set:
            return True
        m1_toks = [t for t in n1.middle.split() if len(t) >= 2]
        m2_toks = [t for t in n2.middle.split() if len(t) >= 2]
        m1_set = {c for t in m1_toks for c in ({t} | sdp.canonical_given_names(t))}
        m2_set = {c for t in m2_toks for c in ({t} | sdp.canonical_given_names(t))}
        if (g1_set & m2_set) or (g2_set & m1_set):
            return True
        # Shared-PCC corroboration when one row uses middle initial as given (e.g. "James M. Harman" <-> "Mike Harman" on C00317156)
        # or shares an unambiguous full middle name (e.g. "Vicente Tomas Garrido Blaz" <-> "Ben Garrido Blaz" on C00186825).
        if shared_pcc:
            if (m1_set & m2_set):
                return True
            if (n1.middle and n2.effective_given.startswith(n1.middle[0])) or (
                n2.middle and n1.effective_given.startswith(n2.middle[0])
            ):
                return True
        # Initial-to-name match (e.g. "W. G. Hefner" <-> "Bill Hefner" via initial / "E. G. Bud Shuster")
        inits1 = {t[0] for t in (n1.first, *n1.middle.split()) if t}
        inits2 = {t[0] for t in (n2.first, *n2.middle.split()) if t}
        if (len(n1.first) == 1 and n1.first in inits2) or (len(n2.first) == 1 and n2.first in inits1):
            return True
        if n1.is_initial_only_given or n2.is_initial_only_given:
            if inits1 & inits2:
                return True
        # Substring nickname or close spelling typo across given/middle tokens (e.g. Gus/Augustus, Yomi/Oluyomi, Vangie/Lavangelene, Willeam/William)
        all1 = {t for t in (n1.first, n1.effective_given, *m1_toks) if len(t) >= 3}
        all2 = {t for t in (n2.first, n2.effective_given, *m2_toks) if len(t) >= 3}
        for a in all1:
            for b in all2:
                if a in b or b in a or _jaro_winkler(a, b) >= 0.84:
                    return True
        if _jaro_winkler(n1.effective_given, n2.effective_given) >= 0.80:
            return True
        return False

    for i in range(len(uniq)):
        u = uniq[i]
        n1: sdp.NormalizedPersonName = u["norm"]
        l1: str = u["last_compact"]
        for j in range(i + 1, len(uniq)):
            v = uniq[j]
            n2: sdp.NormalizedPersonName = v["norm"]
            l2: str = v["last_compact"]

            # 1. Generational suffix conflict within the same candidate_id (e.g. Jr. vs III, Sr. vs Jr.).
            if sdp.suffixes_conflict(n1.suffix, n2.suffix):
                return True

            # Skip exact name-order permutations / >=2-token shared multi-word re-orderings (e.g. "Johnson Sam" <-> "Sam Johnson",
            # "Lenard Brenda Shivon" <-> "Brenda Shivon Lenard", "Soli Aumoeualogo Salanoa", "Padraig Lynch", "Caesar Augustine").
            toks1 = {t for t in (n1.first, *n1.middle.split(), *n1.last.split()) if len(t) >= 2}
            toks2 = {t for t in (n2.first, *n2.middle.split(), *n2.last.split()) if len(t) >= 2}
            if toks1 and toks2 and (toks1 <= toks2 or toks2 <= toks1):
                continue
            if len({t for t in toks1 & toks2 if len(t) >= 3}) >= 2 and not sdp.middle_names_conflict(
                n1.middle, n2.middle, allow_nicknames=True
            ):
                continue
            if (l1 == n2.effective_given and l2 == n1.effective_given) or (l1 == n2.first and l2 == n1.first):
                continue

            shared_pcc = bool(u["pccs"] & v["pccs"])
            lt1 = {t for t in n1.last.split() if len(t) >= 3}
            lt2 = {t for t in n2.last.split() if len(t) >= 3}
            surn_ok = (
                l1 == l2
                or bool(lt1 & lt2)
                or (len(l1) >= 4 and len(l2) >= 4 and _jaro_winkler(l1, l2) >= 0.82)
                or l1 in n2.middle.split()
                or l2 in n1.middle.split()
            )
            giv_ok = _given_variants_compatible(n1, n2, u["nick_toks"], v["nick_toks"], shared_pcc=shared_pcc)
            party_conflict = bool(u["parties"] and v["parties"] and not (u["parties"] & v["parties"]))
            mid_conflict = sdp.middle_names_conflict(n1.middle, n2.middle, allow_nicknames=True)
            gap = (
                max(min(u["cycles"]), min(v["cycles"])) - min(max(u["cycles"]), max(v["cycles"]))
                if u["cycles"] and v["cycles"]
                else 0
            )

            # 2. Both surname AND given incompatible -> definite re-issued mixed ID!
            if not surn_ok and not giv_ok:
                return True

            # 3. Surname incompatible with compatible given -> allow ONLY corroborated married/legal name change
            #    (shared PCC or shared full middle token without middle conflict).
            if not surn_ok:
                m1_full = {t for t in n1.middle.split() if len(t) >= 3}
                m2_full = {t for t in n2.middle.split() if len(t) >= 3}
                full_mid_same = bool(m1_full & m2_full)
                if mid_conflict or (not shared_pcc and not full_mid_same):
                    return True

            # 4. Given incompatible on same surname -> quarantine if corroborated by middle conflict,
            #    party switch, or long multi-cycle gap (>= 10y), OR different non-empty PCCs with gap >= 6y.
            if not giv_ok:
                if mid_conflict or party_conflict or gap >= 10:
                    return True
                if u["pccs"] and v["pccs"] and not shared_pcc and gap >= 6:
                    return True

    return False


def _strict_surnames_compatible(
    a: CandidateProfile,
    b: CandidateProfile,
    *,
    has_shared_pcc: bool,
    given_compatible: bool,
) -> bool:
    """Strict surname-only compatibility check (NEVER matches one person's middle name against another's surname)."""
    if a.last_compact == b.last_compact:
        return True
    if len(a.last_compact) >= 4 and len(b.last_compact) >= 4 and _jaro_winkler(a.last_compact, b.last_compact) >= 0.88:
        return True
    # Exact reversed (first, last) swap (e.g. "Nnabu Eze" <-> "Eze Nnabu", "Jenkins Doug" <-> "Doug Jenkins").
    if (a.last_compact == b.first and b.last_compact == a.first) or (
        a.last_compact == b.effective_given and b.last_compact == a.effective_given
    ):
        return True
    if has_shared_pcc and given_compatible:
        # True multi-word / hyphenated surname token overlap ONLY (e.g. Johnson <-> Lemons-Johnson,
        # Bush <-> Bush-Boyd, Ekpete Kama <-> Ekpete), requiring a shared >=3-char surname token.
        atoks = {t for t in a.normalized.last.split() if len(t) >= 3}
        btoks = {t for t in b.normalized.last.split() if len(t) >= 3}
        if atoks & btoks:
            return True
    return False


def _same_race_opponent(a: CandidateProfile, b: CandidateProfile) -> bool:
    """True if ``a`` and ``b`` ran in the exact same ``(cycle, office, state, district)`` as opponents."""
    amap: dict[tuple[int, str, str, str], list[tuple[str, str]]] = defaultdict(list)
    for cyc, off, st, dist, pty, ics in a.race_keys:
        amap[(cyc, off, st, dist)].append((pty, ics))
    for cyc, off, st, dist, pty, ics in b.race_keys:
        for apty, aics in amap.get((cyc, off, st, dist), ()):
            if apty in ("DEM", "REP") and pty in ("DEM", "REP") and apty != pty:
                return True
            if {aics, ics} == {"I", "C"}:
                return True
    return False


def _first_initial_mismatch(a: CandidateProfile, b: CandidateProfile) -> bool:
    """Block ``F. Middle Last`` (``G. Michael Lee``) from merging into bare ``Middle Last`` (``Mike Lee``)."""
    a_init_first = len(a.first) == 1 and len(a.effective_given) >= 2
    b_init_first = len(b.first) == 1 and len(b.effective_given) >= 2
    if a_init_first and not b_init_first:
        # Other side must carry that leading initial or match a non-given middle token.
        b_all_inits = {t[0] for t in (b.first, *b.middle.split()) if t}
        if a.first not in b_all_inits:
            return True
    if b_init_first and not a_init_first:
        a_all_inits = {t[0] for t in (a.first, *a.middle.split()) if t}
        if b.first not in a_all_inits:
            return True
    return False


def _score_fec_pairs_splink(
    profiles: Mapping[str, CandidateProfile],
    *,
    extra_pcc_pairs: Sequence[tuple[str, str]] = (),
) -> tuple[dict[tuple[str, str], tuple[float, float]], dict[str, Any]]:
    """Run Splink 5.x (DuckDB backend, TF-adjusted Fellegi-Sunter) with 3 disjunctive blocking passes."""
    if len(profiles) < 2:
        return {}, {}

    sorted_cids = sorted(profiles)
    uids: list[str] = []
    lasts: list[str | None] = []
    givens: list[str | None] = []
    g3s: list[str | None] = []
    mids: list[str | None] = []
    mid_fulls: list[str | None] = []
    fks: list[str | None] = []
    states: list[str | None] = []
    dists: list[str | None] = []
    ptys: list[str | None] = []
    pccs: list[str | None] = []
    mincs: list[int] = []
    maxcs: list[int] = []

    for cid in sorted_cids:
        pr = profiles[cid]
        uids.append(cid)
        lasts.append(pr.last_compact or None)
        givens.append(pr.given_canon or None)
        g3s.append(pr.given_canon[:3] if pr.given_canon else None)
        mids.append(pr.middle[0] if pr.middle else None)
        mid_fulls.append(pr.middle if len(pr.middle) >= 2 else None)
        fk = " ".join(x for x in (pr.given_canon, pr.last_compact, pr.suffix) if x)
        fks.append(fk or None)
        st = sorted(pr.states)[0] if pr.states else None
        states.append(st)
        d_str = f"{sorted(pr.districts)[0][0]}-{sorted(pr.districts)[0][1]}" if pr.districts else None
        dists.append(d_str)
        ptys.append(sorted(pr.parties)[0] if pr.parties else None)
        pccs.append(sorted(pr.pccs)[0] if pr.pccs else None)
        mincs.append(pr.min_cycle)
        maxcs.append(pr.max_cycle)

    sp_tbl = pa.table({
        "unique_id": pa.array(uids, type=pa.string()),
        "last_compact": pa.array(lasts, type=pa.string()),
        "given_canon": pa.array(givens, type=pa.string()),
        "given_prefix3": pa.array(g3s, type=pa.string()),
        "middle_initial": pa.array(mids, type=pa.string()),
        "middle_full": pa.array(mid_fulls, type=pa.string()),
        "full_name_key": pa.array(fks, type=pa.string()),
        "office_state": pa.array(states, type=pa.string()),
        "office_district": pa.array(dists, type=pa.string()),
        "party": pa.array(ptys, type=pa.string()),
        "principal_committee_id": pa.array(pccs, type=pa.string()),
        "min_cycle": pa.array(mincs, type=pa.int64()),
        "max_cycle": pa.array(maxcs, type=pa.int64()),
    })

    settings = SettingsCreator(
        link_type="dedupe_only",
        unique_id_column_name="unique_id",
        probability_two_random_records_match=0.0005,
        blocking_rules_to_generate_predictions=[
            block_on("last_compact", "given_prefix3", "office_state"),
            block_on("last_compact", "principal_committee_id"),
            block_on("last_compact", "given_canon", "party"),
        ],
        comparisons=[
            cl.CustomComparison(
                output_column_name="name_composite",
                comparison_levels=[
                    cll.NullLevel("last_compact"),
                    cll.ExactMatchLevel("full_name_key").configure(
                        m_probability=0.72,
                        u_probability=0.00004,
                        tf_adjustment_column="full_name_key",
                        tf_adjustment_weight=0.60,
                    ),
                    cll.And(cll.ExactMatchLevel("given_canon"), cll.ExactMatchLevel("last_compact")).configure(
                        m_probability=0.16,
                        u_probability=0.00018,
                    ),
                    cll.And(
                        cll.JaroWinklerLevel("given_canon", 0.85),
                        cll.JaroWinklerLevel("last_compact", 0.88),
                    ).configure(
                        m_probability=0.08,
                        u_probability=0.0008,
                    ),
                    cll.ExactMatchLevel("last_compact").configure(
                        m_probability=0.03,
                        u_probability=0.006,
                        tf_adjustment_column="last_compact",
                        tf_adjustment_weight=0.55,
                    ),
                    cll.ElseLevel().configure(m_probability=0.01, u_probability=0.99298),
                ],
            ),
            cl.CustomComparison(
                output_column_name="context_composite",
                comparison_levels=[
                    cll.CustomLevel(
                        "(principal_committee_id_l IS NULL OR principal_committee_id_r IS NULL) "
                        "AND (office_state_l IS NULL OR office_state_r IS NULL) "
                        "AND (party_l IS NULL OR party_r IS NULL)",
                        label_for_charts="Context null",
                    ).configure(is_null_level=True),
                    cll.ExactMatchLevel("principal_committee_id").configure(
                        m_probability=0.22,
                        u_probability=0.00002,
                    ),
                    cll.And(cll.ExactMatchLevel("office_district"), cll.ExactMatchLevel("party")).configure(
                        m_probability=0.24,
                        u_probability=0.0008,
                    ),
                    cll.And(cll.ExactMatchLevel("office_state"), cll.ExactMatchLevel("party")).configure(
                        m_probability=0.28,
                        u_probability=0.006,
                    ),
                    cll.CustomLevel(
                        "(office_state_l IS NULL OR office_state_r IS NULL) "
                        "AND party_l IS NOT NULL AND party_r IS NOT NULL AND party_l = party_r",
                        label_for_charts="Cross-office presidential + same party",
                    ).configure(m_probability=0.14, u_probability=0.05),
                    cll.ExactMatchLevel("office_state").configure(m_probability=0.06, u_probability=0.03),
                    cll.CustomLevel(
                        "office_state_l IS NOT NULL AND office_state_r IS NOT NULL "
                        "AND office_state_l <> office_state_r AND party_l = party_r",
                        label_for_charts="Different states + same party",
                    ).configure(m_probability=0.03, u_probability=0.35),
                    cll.ElseLevel().configure(m_probability=0.03, u_probability=0.56318),
                ],
            ),
            cl.CustomComparison(
                output_column_name="middle_composite",
                comparison_levels=[
                    cll.NullLevel("middle_initial"),
                    cll.ExactMatchLevel("middle_full").configure(m_probability=0.60, u_probability=0.002),
                    cll.ExactMatchLevel("middle_initial").configure(m_probability=0.30, u_probability=0.07),
                    cll.ElseLevel().configure(m_probability=0.10, u_probability=0.928),
                ],
            ),
            cl.CustomComparison(
                output_column_name="temporal_composite",
                comparison_levels=[
                    cll.CustomLevel("min_cycle_l IS NULL OR min_cycle_r IS NULL", label_for_charts="Null").configure(
                        is_null_level=True
                    ),
                    cll.CustomLevel(
                        "GREATEST(min_cycle_l, min_cycle_r) <= LEAST(max_cycle_l, max_cycle_r) + 4",
                        label_for_charts="Overlap or <=4y gap",
                    ).configure(m_probability=0.68, u_probability=0.18),
                    cll.CustomLevel(
                        "GREATEST(min_cycle_l, min_cycle_r) <= LEAST(max_cycle_l, max_cycle_r) + 12",
                        label_for_charts="Gap <=12y",
                    ).configure(m_probability=0.22, u_probability=0.28),
                    cll.ElseLevel().configure(m_probability=0.10, u_probability=0.54),
                ],
            ),
        ],
        retain_matching_columns=False,
        retain_intermediate_calculation_columns=False,
    )

    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '2GB'")
        db_api = DuckDBAPI(connection=con)
        s_in = db_api.register(sp_tbl, table_name="fec_in")
        linker = Linker(s_in, settings, log_level="ERROR")
        preds = linker.inference.predict(threshold_match_weight=0.0).as_pyarrow_table()
        model_dict = linker.misc.save_model_to_json()
    finally:
        con.close()

    scores: dict[tuple[str, str], tuple[float, float]] = {}
    if preds.num_rows > 0:
        for ul, ur, mw, mp in zip(
            preds["unique_id_l"].to_pylist(),
            preds["unique_id_r"].to_pylist(),
            preds["match_weight"].to_pylist(),
            preds["match_probability"].to_pylist(),
            strict=True,
        ):
            if ul == ur:
                continue
            ek = (ul, ur) if ul < ur else (ur, ul)
            scores[ek] = (float(mw), float(mp))

    # Ensure multi-cycle or maiden/hyphenated shared-PCC pairs not blocked by primary PCC/surname still receive scores.
    for u, v in extra_pcc_pairs:
        ek = (u, v) if u < v else (v, u)
        if ek not in scores:
            # Conservative Splink-equivalent PCC-corroborated weight (verified downstream by surname/cannot-link gate).
            mw = 16.5
            mp = 1.0 / (1.0 + math.pow(2.0, -mw))
            scores[ek] = (mw, mp)

    return scores, {k: v for k, v in model_dict.items() if k != "linker_uid"}


def _max_weight_spanning_forest(
    nodes: Sequence[str],
    edges: Mapping[tuple[str, str], tuple[float, Any]],
) -> list[tuple[tuple[str, str], Any]]:
    """Deterministic Kruskal maximum-weight spanning forest emitting exactly ``k - 1`` edges per component."""
    parent = {n: n for n in nodes}

    def find(x: str) -> str:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    chosen: list[tuple[tuple[str, str], Any]] = []
    # Sort descending by weight, then deterministically by (u, v).
    for ek, (w, payload) in sorted(edges.items(), key=lambda kv: (-kv[1][0], kv[0][0], kv[0][1])):
        ru, rv = find(ek[0]), find(ek[1])
        if ru != rv:
            if ru < rv:
                parent[rv] = ru
            else:
                parent[ru] = rv
            chosen.append((ek, payload))
    return chosen


def build_fec_candidates_bundle(
    raw_parquet: Path,
    output_dir: Path,
    *,
    receipts_path: Path | None = None,
    raw_receipt: Mapping[str, Any] | None = None,
    spine_dir: Path | None = None,
    p1_people_parquet: Path | None = None,
    challenge_path: Path | None = None,
    verify_pin: bool = True,
    generated_at: str | None = None,
) -> dict[str, Any]:
    """Build the complete PII-stripped ``FEC-CANDIDATES`` acquisition bundle from ``fec_candidate_history.parquet``."""
    raw_parquet = raw_parquet.expanduser().resolve()
    raw_sha = sha256_file(raw_parquet)
    raw_bytes = raw_parquet.stat().st_size
    if verify_pin and raw_sha != FEC_HISTORY_SHA256:
        raise ValueError(
            f"Upstream fec_candidate_history.parquet SHA-256 mismatch: got {raw_sha}, expected {FEC_HISTORY_SHA256}"
        )

    # 1. HARD 11-column PII allowlist read.
    safe_tbl = read_fec_safe_table(raw_parquet)

    # 2. Load optional live seed-v33 spine, P1 death years, and evaluation/challenge.jsonl negatives.
    fec_to_spine: dict[str, SpineEntityInfo] = {}
    bioguide_name_index: dict[tuple[str, str], set[str]] = {}
    spine_negatives: frozenset[tuple[tuple[str, str], tuple[str, str]]] = frozenset()
    if spine_dir is not None:
        fec_to_spine, bioguide_name_index, spine_negatives = load_spine_reference_from_dir(
            spine_dir,
            p1_people_parquet=p1_people_parquet,
        )
    ch_negatives, same_name_bios, _dime_shared_fecs = load_challenge_negatives(challenge_path)
    known_negatives = spine_negatives | ch_negatives

    # Aggregate raw safe rows per candidate_id in DuckDB.
    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '2GB'")
        con.register("fec", safe_tbl)
        grouped = con.execute(
            """
SELECT candidate_id,
       LIST({
         'cycle': cycle,
         'name': name,
         'party': party,
         'office': office,
         'office_state': office_state,
         'office_district': office_district,
         'ics': incumbent_challenger_status,
         'status': status,
         'pcc': principal_committee_id
       } ORDER BY cycle) AS hist
FROM fec
GROUP BY candidate_id
ORDER BY candidate_id
"""
        ).fetchall()
    finally:
        con.close()

    # 3. Scrub embedded PII, pre-normalize names, detect mixed/re-issued IDs, and build safe profiles.
    stats: Counter[str] = Counter()
    pii_tag_counts: Counter[str] = Counter()
    profiles: dict[str, CandidateProfile] = {}
    held_rows: list[dict[str, Any]] = []
    source_locator_prefix = f"spicy-regs:fec_candidate_history@sha256:{raw_sha}"

    # First pass: parse all rows per candidate_id so spine entities can aggregate known middle/suffix across all their IDs.
    raw_parsed_by_cid: dict[str, tuple[list[dict[str, Any]], list[tuple[dict[str, Any], ScrubbedFecName]]]] = {}
    spine_extra_mids: dict[str, set[str]] = defaultdict(set)
    spine_extra_sufs: dict[str, set[str]] = defaultdict(set)

    for raw_cid, hist in grouped:
        stats["raw_distinct_candidate_ids"] += 1
        cid, cid_err = validate_fec_candidate_id(raw_cid)
        if cid is None:
            stats["invalid_grammar_ids"] += 1
            held_rows.append({
                "entity_kind": "person",
                "category": "grammar-misfit",
                "ruling": "e3-s13-malformed-rejected",
                "reason": f"invalid fec_candidate grammar: {cid_err}",
                "left_source_system": "fec_candidate",
                "left_source_identifier": str(raw_cid or "<null>"),
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "identifier",
                "evidence_grade": None,
                "method_version": METHOD_CANDIDATE_LANDING,
                "locator": f"{source_locator_prefix}#{raw_cid or 'null'}",
                "detail": "candidate_id failed RefSpec FecCandidateKey grammar",
            })
            continue

        parsed_ok: list[tuple[dict[str, Any], ScrubbedFecName]] = []
        failed_parses: list[ScrubbedFecName] = []
        for h in hist:
            sc = pre_normalize_fec_name(h["name"])
            for t in sc.pii_tags:
                pii_tag_counts[t] += 1
            if sc.normalized is not None and sc.display_name is not None:
                parsed_ok.append((h, sc))
            else:
                failed_parses.append(sc)

        if not parsed_ok:
            last_fail = failed_parses[-1]
            qcat = last_fail.quarantine_category or CATEGORY_NON_CANDIDATE
            qrul = FEC_CATEGORY_RULINGS[qcat]
            qrea = last_fail.quarantine_reason or "unparseable_name"
            stats[f"quarantined:{qrea}"] += 1
            # Strictly redact PII before placing any name context into `detail`.
            safe_detail = f"reason={qrea}; redacted_name={redact_pii_for_detail(last_fail.raw_name)!r}"
            held_rows.append({
                "entity_kind": "person",
                "category": qcat,
                "ruling": qrul,
                "reason": f"FEC candidate quarantined ({qrea})",
                "left_source_system": "fec_candidate",
                "left_source_identifier": cid,
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "identifier",
                "evidence_grade": None,
                "method_version": METHOD_CANDIDATE_LANDING,
                "locator": f"{source_locator_prefix}#{cid}",
                "detail": safe_detail,
            })
            continue

        # Detect re-issued / overwritten candidate_ids carrying completely unrelated people across cycles.
        if cid not in fec_to_spine and _is_disjoint_multi_person_history(parsed_ok):
            stats["quarantined:reissued_mixed_id"] += 1
            uniq_disp = sorted({sc.display_name for _, sc in parsed_ok if sc.display_name})
            held_rows.append({
                "entity_kind": "person",
                "category": CATEGORY_REISSUED_MIXED,
                "ruling": RULING_REISSUED_MIXED,
                "reason": "FEC candidate_id carries incompatible multi-person names across cycles (re-issued/mixed upstream record)",
                "left_source_system": "fec_candidate",
                "left_source_identifier": cid,
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "identifier",
                "evidence_grade": None,
                "method_version": METHOD_CANDIDATE_LANDING,
                "locator": f"{source_locator_prefix}#{cid}",
                "detail": f"distinct_names={uniq_disp[:4]}",
            })
            continue

        raw_parsed_by_cid[cid] = (hist, parsed_ok)
        if cid in fec_to_spine:
            pid = fec_to_spine[cid].person_id
            for _, sc in parsed_ok:
                assert sc.normalized is not None
                if sc.normalized.middle:
                    spine_extra_mids[pid].add(sc.normalized.middle)
                if sc.normalized.suffix:
                    spine_extra_sufs[pid].add(sc.normalized.suffix)

    # Enrich SpineEntityInfo with middle/suffix seen on any of its FEC candidate IDs.
    enriched_spine_by_cid: dict[str, SpineEntityInfo] = {}
    for cid, info in fec_to_spine.items():
        pid = info.person_id
        enriched_spine_by_cid[cid] = SpineEntityInfo(
            person_id=info.person_id,
            anchor=info.anchor,
            canonical_name=info.canonical_name,
            birth_year=info.birth_year,
            death_year=info.death_year,
            primary_role=info.primary_role,
            audience=info.audience,
            fec_candidate_ids=info.fec_candidate_ids,
            known_middles=info.known_middles | frozenset(spine_extra_mids.get(pid, ())),
            known_suffixes=info.known_suffixes | frozenset(spine_extra_sufs.get(pid, ())),
            all_systems=info.all_systems,
        )

    # Build final CandidateProfile for every clean candidate_id.
    for cid, (hist, parsed_ok) in sorted(raw_parsed_by_cid.items()):
        # Choose richest scrubbed parse (full middle > initial > suffix > latest cycle, non-joint-ticket preferred).
        best_h, best_sc = max(
            parsed_ok,
            key=lambda item: (
                0 if item[1].is_joint_ticket else 1,
                1 if (item[1].normalized and len(item[1].normalized.middle) >= 2) else 0,
                1 if (item[1].normalized and item[1].normalized.middle) else 0,
                1 if (item[1].normalized and item[1].normalized.suffix) else 0,
                int(item[0]["cycle"]),
            ),
        )
        assert best_sc.normalized is not None and best_sc.display_name is not None
        best_norm = best_sc.normalized
        spine_info = enriched_spine_by_cid.get(cid)

        all_mids = {sc.normalized.middle for _, sc in parsed_ok if sc.normalized and sc.normalized.middle}
        all_sufs = {sc.normalized.suffix for _, sc in parsed_ok if sc.normalized and sc.normalized.suffix}
        if spine_info is not None:
            all_mids |= set(spine_info.known_middles)
            all_sufs |= set(spine_info.known_suffixes)
        best_mid = max(all_mids, key=lambda m: (len(m), m)) if all_mids else ""
        # Keep unambiguous suffix; if a spine entity carries multiple conflicting suffixes, keep candidate's own.
        best_suf = next(iter(sorted(all_sufs))) if len(all_sufs) == 1 else best_norm.suffix

        canonical_name = best_sc.display_name
        assert_no_emitted_pii(canonical_name, context=f"candidate_canonical:{cid}")
        alias_set = sorted({
            sc.display_name
            for _, sc in parsed_ok
            if sc.display_name and sc.display_name != canonical_name
        })
        for al in alias_set:
            assert_no_emitted_pii(al, context=f"candidate_alias:{cid}")

        cycles = frozenset(int(h["cycle"]) for h in hist if h["cycle"] is not None)
        sorted_cycs = sorted(cycles)
        max_internal_gap = (
            max((sorted_cycs[i + 1] - sorted_cycs[i] for i in range(len(sorted_cycs) - 1)), default=0)
            if len(sorted_cycs) >= 2
            else 0
        )
        offices = frozenset(str(h["office"]).strip().upper() for h in hist if h["office"] and str(h["office"]).strip())
        states = frozenset(
            str(h["office_state"]).strip().upper()
            for h in hist
            if h["office_state"] and str(h["office_state"]).strip().upper() not in ("", "US", "00")
        )
        districts = frozenset(
            (str(h["office_state"]).strip().upper(), str(h["office_district"]).strip().zfill(2))
            for h in hist
            if str(h["office"] or "").strip().upper() == "H"
            and str(h["office_state"] or "").strip().upper() not in ("", "US", "00")
            and str(h["office_district"] or "").strip() not in ("", "00")
        )
        parties = frozenset(
            str(h["party"]).strip().upper()
            for h in hist
            if h["party"] and str(h["party"]).strip().upper() not in _NON_INFORMATIVE_PARTIES
        )
        pccs = frozenset(
            valid_pcc
            for h in hist
            if (valid_pcc := validate_fec_committee_id(h["pcc"])) is not None
        )
        race_keys = frozenset(
            (
                int(h["cycle"]),
                str(h["office"] or "").strip().upper(),
                str(h["office_state"] or "").strip().upper(),
                str(h["office_district"] or "00").strip().zfill(2),
                str(h["party"] or "").strip().upper(),
                str(h["ics"] or "").strip().upper(),
            )
            for h in hist
            if h["cycle"] is not None
        )
        all_pii = tuple(sorted({t for _, sc in parsed_ok for t in sc.pii_tags}))

        profiles[cid] = CandidateProfile(
            candidate_id=cid,
            canonical_name=canonical_name,
            aliases=tuple(alias_set),
            normalized=best_norm,
            last_compact=re.sub(r"\s+", "", best_norm.last),
            first=best_norm.first,
            effective_given=best_norm.effective_given,
            given_canon=_canonical_given_via_sdp(best_norm.effective_given),
            middle=best_mid,
            suffix=best_suf,
            min_cycle=min(cycles),
            max_cycle=max(cycles),
            max_internal_cycle_gap=max_internal_gap,
            cycles=cycles,
            offices=offices,
            states=states,
            districts=districts,
            parties=parties,
            pccs=pccs,
            race_keys=race_keys,
            has_vp_marker=any(sc.has_vp_marker for _, sc in parsed_ok),
            pii_tags=all_pii,
            locator=f"{source_locator_prefix}#{cid}",
            spine_entity=spine_info,
        )

    stats["clean_candidate_ids"] = len(profiles)
    stats["already_in_spine_ids"] = sum(1 for pr in profiles.values() if pr.spine_entity is not None)
    stats["unlinked_clean_ids"] = sum(1 for pr in profiles.values() if pr.spine_entity is None)

    # 4. Collect multi-cycle shared-PCC pairs (including maiden/hyphenated surname shifts) & run Splink 5.x.
    pcc_index: dict[str, list[str]] = defaultdict(list)
    for cid, pr in profiles.items():
        for pcc in pr.pccs:
            pcc_index[pcc].append(cid)
    extra_pcc_pairs: list[tuple[str, str]] = []
    for pcc, cids in pcc_index.items():
        if 2 <= len(cids) <= 50:
            cids_s = sorted(cids)
            for i in range(len(cids_s)):
                for j in range(i + 1, len(cids_s)):
                    extra_pcc_pairs.append((cids_s[i], cids_s[j]))

    splink_scores, splink_model = _score_fec_pairs_splink(profiles, extra_pcc_pairs=extra_pcc_pairs)
    stats["splink_scored_pairs"] = len(splink_scores)

    # Pre-project every CandidateProfile once for `spicyentities.matcher.apply_anti_chaining_gate`.
    projected_by_id: dict[str, ProjectedPersonRecord] = {}
    once_systems = frozenset({"seed_spine_entity", "bioguide", "fjc", "courtlistener_person", "scdb_justice"})
    for cid, pr in profiles.items():
        ext: dict[str, str] = {}
        byear: int | None = None
        if pr.spine_entity is not None:
            ext["seed_spine_entity"] = pr.spine_entity.person_id
            if pr.spine_entity.anchor[0] in once_systems:
                ext[pr.spine_entity.anchor[0]] = pr.spine_entity.anchor[1]
            byear = pr.spine_entity.birth_year
        # Build clean matcher input string preserving effective given + aggregated middle + last + suffix.
        match_name = " ".join(x for x in (pr.effective_given, pr.middle, pr.normalized.last, pr.suffix) if x)
        projected_by_id[cid] = project_person_record(
            PersonMatchInput(
                record_id=cid,
                system="fec_candidate",
                source_id=cid,
                name=match_name,
                org=sorted(pr.pccs)[0] if pr.pccs else (sorted(pr.parties)[0] if pr.parties else None),
                state=sorted(pr.states)[0] if pr.states else None,
                active_start_year=pr.min_cycle,
                active_end_year=pr.max_cycle,
                birth_year=byear,
                external_ids=ext,
                once_per_entity_systems=once_systems,
                is_shared_ticket=pr.has_vp_marker,
            ),
            once_per_entity_systems=once_systems,
        )

    # Corpus frequencies for TF-aware precision gating.
    surname_freq = Counter(pr.last_compact for pr in profiles.values())
    name_freq = Counter((pr.last_compact, pr.given_canon) for pr in profiles.values())

    # 5. Evaluate high-precision tier gates on all Splink-scored candidate pairs -> feed into anti-chaining gate!
    pair_tiers: dict[tuple[str, str], str] = {}
    pair_shared_pccs: dict[tuple[str, str], tuple[str, ...]] = {}
    gated_inputs: list[ScoredCandidatePair] = []

    for (u, v), (mw, mp) in sorted(splink_scores.items()):
        a, b = profiles[u], profiles[v]
        # Skip pairs already unified on the SAME existing seed-v33 entity.
        if a.spine_entity is not None and b.spine_entity is not None and a.spine_entity.person_id == b.spine_entity.person_id:
            stats["pairs_already_unified_in_spine"] += 1
            continue
        # Hard cannot-link: distinct existing seed-v33 entities can NEVER merge.
        if a.spine_entity is not None and b.spine_entity is not None and a.spine_entity.person_id != b.spine_entity.person_id:
            stats["rejected:distinct_spine_entity"] += 1
            continue
        # Hard privacy wall: NEVER link to internal / sec_insider / sec_person / sec_reporting_trust / quarantined witness.
        for sp in (a.spine_entity, b.spine_entity):
            if sp is not None and (
                sp.audience != PUBLIC_AUDIENCE
                or sp.primary_role in FORBIDDEN_SPINE_ROLES
                or bool(sp.all_systems & FORBIDDEN_SPINE_SYSTEMS)
            ):
                stats["rejected:forbidden_spine_privacy_wall"] += 1
                break
        else:
            pass
        if any(
            sp is not None
            and (
                sp.audience != PUBLIC_AUDIENCE
                or sp.primary_role in FORBIDDEN_SPINE_ROLES
                or bool(sp.all_systems & FORBIDDEN_SPINE_SYSTEMS)
            )
            for sp in (a.spine_entity, b.spine_entity)
        ):
            continue

        shared_pccs = tuple(sorted(a.pccs & b.pccs))
        has_shared_pcc = bool(shared_pccs)

        # Shared-ticket VP vs President guard.
        if (a.has_vp_marker or b.has_vp_marker) and a.last_compact != b.last_compact:
            stats["rejected:shared_ticket_vp_diff_surname"] += 1
            continue

        ua, vb = projected_by_id[u], projected_by_id[v]
        giv_ok = _given_names_compatible(ua, vb)
        # Strict surname-only compatibility (ALWAYS required — even on shared PCC; NEVER matches
        # one person's middle name against another person's surname!).
        if not _strict_surnames_compatible(a, b, has_shared_pcc=has_shared_pcc, given_compatible=giv_ok):
            stats["rejected:incompatible_surname"] += 1
            continue
        if not giv_ok:
            stats["rejected:incompatible_given"] += 1
            continue

        # F. Middle Last first-initial guard (blocks "G. Michael Lee" <-> "Mike Lee").
        if not has_shared_pcc and _first_initial_mismatch(a, b):
            stats["rejected:first_initial_mismatch"] += 1
            continue

        # Generational suffix conflict & strict father/son suffix asymmetry guard.
        if sdp.suffixes_conflict(a.suffix, b.suffix):
            stats["rejected:suffix_conflict"] += 1
            continue
        if bool(a.suffix) != bool(b.suffix):
            # Without a shared PCC, NEVER merge blank suffix with Jr./Sr./II/III/IV/V (prevents father/son collisions
            # such as Walter B. Jones Sr. vs Jr. and William S. Moorhead Jr. vs III).
            if not has_shared_pcc:
                stats["rejected:suffix_asymmetry_no_pcc"] += 1
                continue
            # Even WITH a shared PCC, block Jr./"" asymmetry when linking onto an existing spine entity (blocks
            # deceased/retired father committee inheritance such as Ralph Metcalfe Sr. -> Ralph Metcalfe Jr.).
            if (a.spine_entity is not None or b.spine_entity is not None) and {a.suffix, b.suffix} <= {"", "jr", "sr"}:
                stats["rejected:suffix_asymmetry_spine_pcc"] += 1
                continue

        # Middle-name / middle-initial conflict (including aggregated spine middle names).
        if sdp.middle_names_conflict(a.middle, b.middle, allow_nicknames=True):
            stats["rejected:middle_conflict"] += 1
            continue

        # Same-race opponent guard (same cycle+office+state+district with opposing party or I vs C).
        if not has_shared_pcc and _same_race_opponent(a, b):
            stats["rejected:same_race_opponent"] += 1
            continue

        # Biographical birth/death-year & competing-bioguide ambiguity guards for spine links.
        is_spine_pair = (a.spine_entity is not None) != (b.spine_entity is not None)
        if is_spine_pair:
            sp_ent = a.spine_entity if a.spine_entity is not None else b.spine_entity
            other = b if a.spine_entity is not None else a
            assert sp_ent is not None
            if sp_ent.birth_year is not None:
                if other.min_cycle < sp_ent.birth_year + 21 or other.max_cycle > sp_ent.birth_year + 92:
                    stats["rejected:spine_age_implausible"] += 1
                    continue
            if sp_ent.death_year is not None and other.min_cycle > sp_ent.death_year + 1:
                stats["rejected:spine_post_mortem_filing"] += 1
                continue
            if not has_shared_pcc and sp_ent.anchor[0] == "bioguide":
                bio_id = sp_ent.anchor[1]
                # Block uncorroborated auto-link if bioguide is in challenge.jsonl same-name-legislators
                # OR if multiple distinct active bioguide legislators share (last_compact, given_canon).
                competing_bios = bioguide_name_index.get((other.last_compact, other.given_canon), set())
                if bio_id in same_name_bios or len(competing_bios - {bio_id}) > 0:
                    stats["rejected:competing_bioguide_ambiguity"] += 1
                    continue

        # Temporal span & gap guards.
        gap = max(a.min_cycle, b.min_cycle) - min(a.max_cycle, b.max_cycle)
        span = max(a.max_cycle, b.max_cycle) - min(a.min_cycle, b.min_cycle)
        if span > (56 if has_shared_pcc else 42):
            stats["rejected:career_span_too_long"] += 1
            continue

        same_state = bool(a.states & b.states)
        same_dist = bool(a.districts & b.districts)
        same_party = bool(a.parties & b.parties)
        party_conflict = bool(a.parties and b.parties and not same_party)
        exact_last = a.last_compact == b.last_compact
        exact_first = a.effective_given == b.effective_given
        exact_canon = a.given_canon == b.given_canon
        init_only = a.normalized.is_initial_only_given or b.normalized.is_initial_only_given
        full_mid_match = bool(
            a.middle
            and b.middle
            and len(a.middle) >= 2
            and len(b.middle) >= 2
            and a.middle == b.middle
        )
        mid_init_match = bool(a.middle and b.middle and a.middle[0] == b.middle[0])
        sfreq = surname_freq[a.last_compact]
        nfreq = name_freq[(a.last_compact, a.given_canon)]

        tier: str | None = None
        if has_shared_pcc:
            # Guard against 26+y dormant-ID PCC hijacks (e.g. 1980 ID reassigned to another candidate's PCC in 2022).
            if (gap >= 26 or a.max_internal_cycle_gap >= 26 or b.max_internal_cycle_gap >= 26) and not (
                exact_last and exact_canon and (full_mid_match or mid_init_match or (not a.middle and not b.middle and sfreq <= 80))
            ):
                stats["rejected:dormant_pcc_hijack"] += 1
                continue
            tier = "shared_pcc"
        elif same_state:
            if init_only:
                stats["rejected:initial_only_no_pcc"] += 1
                continue
            if not exact_last or not exact_canon:
                stats["rejected:fuzzy_name_no_pcc"] += 1
                continue
            if party_conflict:
                if not (full_mid_match and gap <= 8 and sfreq <= 120):
                    stats["rejected:same_state_party_conflict"] += 1
                    continue
            if gap > (18 if full_mid_match else 12):
                stats["rejected:same_state_gap_too_large"] += 1
                continue
            both_house = a.offices == {"H"} and b.offices == {"H"}
            if both_house and not same_dist:
                if not same_party:
                    stats["rejected:diff_dist_no_party"] += 1
                    continue
                if not (
                    full_mid_match
                    or (mid_init_match and sfreq <= 100 and gap <= 8)
                    or (sfreq <= 35 and nfreq <= 6 and gap <= 8)
                ):
                    stats["rejected:diff_dist_common_name"] += 1
                    continue
            else:
                if not same_party and not (full_mid_match and gap <= 6):
                    stats["rejected:same_state_no_party"] += 1
                    continue
                if not same_dist:
                    if not mid_init_match:
                        # Cross-office / Senate same-state without middle-initial confirmation:
                        # block common surnames (> 50) and > 8y gaps (except rare <= 10 exact-name surnames up to 12y).
                        if not (
                            (gap <= 8 and sfreq <= 50 and (gap <= 4 or (exact_first and nfreq <= 6)))
                            or (gap <= 12 and sfreq <= 10 and exact_first and nfreq <= 4)
                        ):
                            stats["rejected:same_state_cross_office_no_mid"] += 1
                            continue
                    elif not full_mid_match:
                        if sfreq > 200 or (sfreq > 80 and gap > 10):
                            stats["rejected:same_state_top_surname_no_full_mid"] += 1
                            continue
            if mw < 7.5:
                stats["rejected:splink_weight_below_threshold"] += 1
                continue
            tier = "same_state"
        else:
            if init_only or not exact_last or not exact_first:
                stats["rejected:cross_non_exact_name"] += 1
                continue
            both_pres = a.offices == {"P"} and b.offices == {"P"}
            one_pres = ("P" in a.offices) != ("P" in b.offices)
            if both_pres or one_pres:
                if not same_party:
                    stats["rejected:cross_pres_no_party"] += 1
                    continue
                if gap > (16 if full_mid_match else 10):
                    stats["rejected:cross_pres_gap"] += 1
                    continue
                if full_mid_match and sfreq <= 250 and mw >= 9.0:
                    tier = "cross_office_splink"
                elif mid_init_match and sfreq <= 50 and gap <= 8 and mw >= 9.5:
                    tier = "cross_office_splink"
                elif sfreq <= 12 and gap <= 6 and mw >= 10.0:
                    tier = "cross_office_splink"
                else:
                    stats["rejected:cross_pres_insufficient_corrob"] += 1
                    continue
            else:
                # Cross-state H/S <-> H/S without PCC: strictly require rare full middle + same party + <= 8y gap.
                if not same_party or not full_mid_match or gap > 8 or sfreq > 60 or mw < 10.0:
                    stats["rejected:cross_state_strict_reject"] += 1
                    continue
                tier = "cross_office_splink"

        ek = (u, v) if u < v else (v, u)
        pair_tiers[ek] = tier
        pair_shared_pccs[ek] = shared_pccs
        # Boost Splink weight slightly for shared_pcc so bridge/MST prioritization always prefers PCC > same_state > cross.
        eff_weight = max(mw, 18.0 if tier == "shared_pcc" else (12.0 if tier == "same_state" else mw))
        gated_inputs.append(
            ScoredCandidatePair(
                left_id=ek[0],
                right_id=ek[1],
                match_weight=eff_weight,
                match_probability=mp,
                left_system="fec_candidate",
                left_source_id=ek[0],
                right_system="fec_candidate",
                right_source_id=ek[1],
                has_corroboration=True,
            )
        )

    # 6. Run `spicyentities.matcher.apply_anti_chaining_gate` (hard cannot-link + transitive + Tarjan bridge/cycle cuts)!
    gate_cfg = MatcherConfig(
        mode="dedupe_only",
        accept_weight_threshold=7.5,
        review_weight_threshold=2.5,
        high_weight_threshold=12.0,
        bridge_min_margin=2.5,
        max_career_span_years=56,
        max_career_gap_years=24,
        once_per_entity_systems=once_systems,
        require_corroboration_for_auto_accept=True,
    )
    accepted_matches, gate_review, gate_cl, final_clusters = apply_anti_chaining_gate(
        projected_by_id,
        gated_inputs,
        known_negatives=known_negatives,
        config=gate_cfg,
    )
    stats["anti_chain_accepted_pairs"] = len(accepted_matches)
    stats["anti_chain_review_cuts"] = len(gate_review)
    stats["anti_chain_cannot_link_rejected"] = len(gate_cl)

    # Record anti-chaining cuts in held_candidates (strictly scrubbed names, zero PII).
    for item in gate_review:
        if item.status not in ("CUT_BRIDGE", "CUT_TRANSITIVE_CONFLICT", "AMBIGUOUS"):
            continue
        pa_rec = profiles[item.left_id]
        pb_rec = profiles[item.right_id]
        held_rows.append({
            "entity_kind": "person",
            "category": CATEGORY_DEDUPE_CUT,
            "ruling": RULING_DEDUPE_CUT,
            "reason": f"anti-chaining gate ({item.status}): {item.reason}",
            "left_source_system": "fec_candidate",
            "left_source_identifier": item.left_id,
            "right_source_system": "fec_candidate",
            "right_source_identifier": item.right_id,
            "proposed": "positive",
            "evidence_grade": "E4",
            "method_version": METHOD_DEDUPE,
            "locator": f"{source_locator_prefix}#{item.left_id}<->{item.right_id}",
            "detail": f"{pa_rec.canonical_name} vs {pb_rec.canonical_name}: {item.detail}",
        })

    # 7. Partition surviving clusters into:
    #    (a) clusters containing an existing seed-v33 spine entity -> emit `fec_candidate_spine_links` (ZERO duplicate minting!)
    #    (b) net-new clusters (ZERO spine entities) -> emit ONE `federal_candidate` + memberships + MST `fec_candidate_dedupe_links`!
    accepted_by_ek: dict[tuple[str, str], Any] = {
        ((m.left_id, m.right_id) if m.left_id < m.right_id else (m.right_id, m.left_id)): m
        for m in accepted_matches
    }

    people_rows: list[dict[str, Any]] = []
    membership_rows: list[dict[str, Any]] = []
    dedupe_link_rows: list[dict[str, Any]] = []
    spine_link_rows: list[dict[str, Any]] = []

    for comp in sorted(final_clusters, key=lambda c: c[0]):
        comp_list = sorted(comp)
        spine_members = [cid for cid in comp_list if profiles[cid].spine_entity is not None]
        spine_pids = {profiles[cid].spine_entity.person_id for cid in spine_members if profiles[cid].spine_entity}
        if len(spine_pids) > 1:
            raise AssertionError(
                f"Anti-chaining invariant broken: component {comp_list} contains multiple distinct spine entities {spine_pids}"
            )

        if spine_members:
            # Existing seed-v33 entity cluster: attach any unlinked members cleanly via `spine_links`!
            unlinked_members = [cid for cid in comp_list if profiles[cid].spine_entity is None]
            if not unlinked_members:
                continue
            sp_info = profiles[spine_members[0]].spine_entity
            assert sp_info is not None
            # For each unlinked member, connect it to the strongest accepted edge (or closest spine member in component).
            for new_cid in unlinked_members:
                # Find direct accepted edge to a spine member if present, else best accepted edge in component.
                best_spine_cid: str | None = None
                best_edge_obj: Any = None
                for sm in spine_members:
                    ek = (sm, new_cid) if sm < new_cid else (new_cid, sm)
                    if ek in accepted_by_ek:
                        if best_edge_obj is None or accepted_by_ek[ek].match_weight > best_edge_obj.match_weight:
                            best_edge_obj = accepted_by_ek[ek]
                            best_spine_cid = sm
                if best_spine_cid is None:
                    # Multi-hop within same clean cluster: anchor to lexicographically smallest spine member in cluster,
                    # carrying the strongest incident accepted edge's weight/tier.
                    best_spine_cid = spine_members[0]
                    inc_edges = [
                        m for ek, m in accepted_by_ek.items()
                        if (ek[0] == new_cid and ek[1] in comp_list) or (ek[1] == new_cid and ek[0] in comp_list)
                    ]
                    best_edge_obj = max(inc_edges, key=lambda m: m.match_weight)
                ek_key = (
                    (best_edge_obj.left_id, best_edge_obj.right_id)
                    if best_edge_obj.left_id < best_edge_obj.right_id
                    else (best_edge_obj.right_id, best_edge_obj.left_id)
                )
                tier = pair_tiers[ek_key]
                spccs = pair_shared_pccs.get(ek_key, ())
                ex_pr = profiles[best_spine_cid]
                nw_pr = profiles[new_cid]
                left_id, right_id = sorted((best_spine_cid, new_cid))
                grade = "E3" if tier == "shared_pcc" else "E4"
                rat = (
                    f"FEC candidate {new_cid} ({nw_pr.canonical_name}, {nw_pr.min_cycle}-{nw_pr.max_cycle}) "
                    f"matches existing {sp_info.anchor[0]}:{sp_info.anchor[1]} ({sp_info.canonical_name}) "
                    f"via {best_spine_cid} [{tier}, weight={best_edge_obj.match_weight:.2f}"
                    + (f", shared_pcc={','.join(spccs)}" if spccs else "")
                    + "]."
                )
                spine_link_rows.append({
                    "entity_kind": "person",
                    "target_anchor_system": sp_info.anchor[0],
                    "target_anchor_identifier": sp_info.anchor[1],
                    "target_person_id": sp_info.person_id,
                    "existing_fec_candidate_id": best_spine_cid,
                    "new_fec_candidate_id": new_cid,
                    "left_source_system": "fec_candidate",
                    "left_source_identifier": left_id,
                    "right_source_system": "fec_candidate",
                    "right_source_identifier": right_id,
                    "judgement": "positive",
                    "evidence_grade": grade,
                    "method_version": METHOD_SPINE_LINK,
                    "match_tier": tier,
                    "match_weight": float(best_edge_obj.match_weight),
                    "match_probability": float(best_edge_obj.match_probability),
                    "existing_name": ex_pr.canonical_name,
                    "new_name": nw_pr.canonical_name,
                    "existing_cycles": f"{ex_pr.min_cycle}-{ex_pr.max_cycle}",
                    "new_cycles": f"{nw_pr.min_cycle}-{nw_pr.max_cycle}",
                    "existing_states": ",".join(sorted(ex_pr.states)) or "US",
                    "new_states": ",".join(sorted(nw_pr.states)) or "US",
                    "existing_parties": ",".join(sorted(ex_pr.parties)) or "UNK",
                    "new_parties": ",".join(sorted(nw_pr.parties)) or "UNK",
                    "shared_pccs": ",".join(spccs),
                    "rationale": rat,
                    "locator": f"{source_locator_prefix}#{left_id}<->{right_id}",
                    "audience": PUBLIC_AUDIENCE,
                    "audience_ruling": PUBLIC_FEDERAL_CANDIDATES,
                })
                stats[f"spine_links:{tier}"] += 1
            continue

        # Net-new `federal_candidate` cluster anchored on lexicographically smallest `candidate_id`!
        anchor_cid = comp_list[0]
        # Pick richest scrubbed canonical name across the cluster (preferring full middle + suffix + latest cycle).
        best_pr = max(
            (profiles[c] for c in comp_list),
            key=lambda pr: (
                1 if len(pr.middle) >= 2 else 0,
                1 if pr.middle else 0,
                1 if pr.suffix else 0,
                pr.max_cycle,
                pr.candidate_id,
            ),
        )
        canonical_name = best_pr.canonical_name
        cluster_aliases = sorted({
            nm
            for c in comp_list
            for nm in (profiles[c].canonical_name, *profiles[c].aliases)
            if nm and nm != canonical_name
        })
        min_cyc = min(profiles[c].min_cycle for c in comp_list)
        max_cyc = max(profiles[c].max_cycle for c in comp_list)
        all_offs = sorted({o for c in comp_list for o in profiles[c].offices})
        all_sts = sorted({st for c in comp_list for st in profiles[c].states})
        all_ptys = sorted({p for c in comp_list for p in profiles[c].parties})

        people_rows.append({
            "anchor_system": "fec_candidate",
            "anchor_identifier": anchor_cid,
            "source_identifier_raw": anchor_cid,
            "canonical_name": canonical_name,
            "birth_year": None,
            "primary_role": FEDERAL_CANDIDATE_PRIMARY_ROLE,
            "status": "active",
            "audience": PUBLIC_AUDIENCE,
            "audience_ruling": PUBLIC_FEDERAL_CANDIDATES,
            "aliases": cluster_aliases,
            "cluster_size": len(comp_list),
            "min_cycle": min_cyc,
            "max_cycle": max_cyc,
            "offices": ",".join(all_offs),
            "states": ",".join(all_sts) or "US",
            "parties": ",".join(all_ptys) or "UNK",
            "locator": profiles[anchor_cid].locator,
        })

        for c in comp_list:
            pr = profiles[c]
            membership_rows.append({
                "anchor_system": "fec_candidate",
                "anchor_identifier": anchor_cid,
                "source_system": "fec_candidate",
                "source_identifier": c,
                "is_primary": c == anchor_cid,
                "valid_from": date(max(1970, pr.min_cycle - 1), 1, 1),
                "valid_through": None,
                "scrubbed_name": pr.canonical_name,
                "min_cycle": pr.min_cycle,
                "max_cycle": pr.max_cycle,
                "locator": pr.locator,
            })

        if len(comp_list) >= 2:
            # Emit deterministic maximum-weight spanning forest (k - 1 directly corroborated edges).
            comp_set = set(comp_list)
            comp_edges: dict[tuple[str, str], tuple[float, Any]] = {}
            for ek, m in accepted_by_ek.items():
                if ek[0] in comp_set and ek[1] in comp_set:
                    comp_edges[ek] = (m.match_weight, m)
            mst = _max_weight_spanning_forest(comp_list, comp_edges)
            if len(mst) != len(comp_list) - 1:
                raise AssertionError(f"Spanning tree invariant failed for component {comp_list}: {len(mst)} edges")
            for (u, v), m in mst:
                tier = pair_tiers[(u, v)]
                spccs = pair_shared_pccs.get((u, v), ())
                pu, pv = profiles[u], profiles[v]
                grade = "E3" if tier == "shared_pcc" else "E4"
                rat = (
                    f"FEC candidates {u} ({pu.canonical_name}, {pu.min_cycle}-{pu.max_cycle}) and "
                    f"{v} ({pv.canonical_name}, {pv.min_cycle}-{pv.max_cycle}) represent one federal candidate "
                    f"[{tier}, weight={m.match_weight:.2f}"
                    + (f", shared_pcc={','.join(spccs)}" if spccs else "")
                    + "]."
                )
                dedupe_link_rows.append({
                    "entity_kind": "person",
                    "left_source_system": "fec_candidate",
                    "left_source_identifier": u,
                    "right_source_system": "fec_candidate",
                    "right_source_identifier": v,
                    "judgement": "positive",
                    "evidence_grade": grade,
                    "method_version": METHOD_DEDUPE,
                    "match_tier": tier,
                    "audit_stratum": m.audit_stratum,
                    "match_weight": float(m.match_weight),
                    "match_probability": float(m.match_probability),
                    "left_name": pu.canonical_name,
                    "right_name": pv.canonical_name,
                    "left_cycles": f"{pu.min_cycle}-{pu.max_cycle}",
                    "right_cycles": f"{pv.min_cycle}-{pv.max_cycle}",
                    "left_offices": ",".join(sorted(pu.offices)),
                    "right_offices": ",".join(sorted(pv.offices)),
                    "left_states": ",".join(sorted(pu.states)) or "US",
                    "right_states": ",".join(sorted(pv.states)) or "US",
                    "left_parties": ",".join(sorted(pu.parties)) or "UNK",
                    "right_parties": ",".join(sorted(pv.parties)) or "UNK",
                    "shared_pccs": ",".join(spccs),
                    "rationale": rat,
                    "locator": f"{source_locator_prefix}#{u}<->{v}",
                })
                stats[f"dedupe_links:{tier}"] += 1

    # Deterministic sorting on every table.
    people_rows.sort(key=lambda r: r["anchor_identifier"])
    membership_rows.sort(key=lambda r: (r["anchor_identifier"], r["source_identifier"]))
    dedupe_link_rows.sort(key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]))
    spine_link_rows.sort(key=lambda r: (r["target_anchor_identifier"], r["new_fec_candidate_id"]))
    held_rows.sort(
        key=lambda r: (
            r["category"],
            r["left_source_identifier"],
            r["right_source_identifier"] or "",
            r["locator"],
        )
    )

    stats["net_new_federal_candidates"] = len(people_rows)
    stats["net_new_multi_id_clusters"] = sum(1 for r in people_rows if r["cluster_size"] > 1)
    stats["net_new_memberships_total"] = len(membership_rows)
    stats["dedupe_links_total"] = len(dedupe_link_rows)
    stats["spine_links_total"] = len(spine_link_rows)
    stats["held_candidates_total"] = len(held_rows)

    tables: Mapping[str, tuple[pa.Table, str]] = {
        "people": (_table_from_rows(people_rows, FEC_PEOPLE_SCHEMA), OUTPUT_FILENAMES["people"]),
        "memberships": (_table_from_rows(membership_rows, FEC_MEMBERSHIPS_SCHEMA), OUTPUT_FILENAMES["memberships"]),
        "dedupe_links": (_table_from_rows(dedupe_link_rows, FEC_DEDUPE_LINKS_SCHEMA), OUTPUT_FILENAMES["dedupe_links"]),
        "spine_links": (_table_from_rows(spine_link_rows, FEC_SPINE_LINKS_SCHEMA), OUTPUT_FILENAMES["spine_links"]),
        "held_candidates": (_table_from_rows(held_rows, HELD_CANDIDATES_SCHEMA), OUTPUT_FILENAMES["held_candidates"]),
    }

    output_dir.mkdir(parents=True, exist_ok=True)
    bundle_root = receipts_path.parent if receipts_path is not None else output_dir.parent
    output_receipts: list[dict[str, Any]] = []
    outputs_summary: dict[str, dict[str, Any]] = {}

    for key, (table, filename) in tables.items():
        out_path = output_dir / filename
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="zstd")
        payload = buf.getvalue()
        atomic_write_bytes(out_path, payload)
        digest = sha256_bytes(payload)
        entry = {
            "name": key,
            "path": relative_posix(out_path, bundle_root),
            "sha256": digest,
            "bytes": len(payload),
            "rows": table.num_rows,
        }
        output_receipts.append(entry)
        outputs_summary[key] = entry

    ts = generated_at or utc_now_iso()
    manifest_payload: dict[str, Any] = {
        "bundle": BUNDLE_NAME,
        "ticket": TICKET_ID,
        "audience_ruling": PUBLIC_FEDERAL_CANDIDATES,
        "primary_role": FEDERAL_CANDIDATE_PRIMARY_ROLE,
        "safe_columns": list(FEC_SAFE_COLUMNS),
        "excluded_pii_columns": sorted(FEC_FORBIDDEN_PII_COLUMNS),
        "generated_at": ts,
        "methods": {
            "candidate_landing": METHOD_CANDIDATE_LANDING,
            "dedupe": METHOD_DEDUPE,
            "spine_link": METHOD_SPINE_LINK,
        },
        "strata": {
            "dedupe": STRATUM_DEDUPE,
            "spine_link": STRATUM_SPINE_LINK,
        },
        "counts": dict(sorted(stats.items())),
        "pii_scrub_summary": dict(sorted(pii_tag_counts.items())),
        "splink_blocking_rules": [
            "(last_compact, given_prefix3, office_state)",
            "(last_compact, principal_committee_id)",
            "(last_compact, given_canon, party)",
        ],
        "splink_model_digest": sha256_bytes(
            json.dumps(splink_model, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ),
        "files": [
            dict(raw_receipt)
            if raw_receipt is not None
            else {
                "path": relative_posix(raw_parquet, bundle_root),
                "family": FEC_HISTORY_UPSTREAM_PIN.family,
                "url": FEC_HISTORY_UPSTREAM_PIN.url,
                "sha256": raw_sha,
                "bytes": raw_bytes,
                "fetched_at": ts,
                "user_agent": USER_AGENT,
            }
        ],
        "outputs": output_receipts,
        "audits": _collect_audit_receipts(bundle_root),
    }

    if receipts_path is not None:
        atomic_write_json(receipts_path, manifest_payload)
        errs = verify_receipt_digests(
            bundle_root,
            [*manifest_payload["files"], *manifest_payload["outputs"], *manifest_payload["audits"]],
        )
        if errs:
            raise ValueError(f"FEC-CANDIDATES receipt verification failed: {errs}")

    return manifest_payload


def _collect_audit_receipts(bundle_root: Path) -> list[dict[str, Any]]:
    """Collect digest receipts for any materialized audit JSON files under ``bundle_root / 'audit'``."""
    audit_dir = bundle_root / "audit"
    if not audit_dir.is_dir():
        return []
    entries: list[dict[str, Any]] = []
    for audit_key, filename in sorted(AUDIT_FILENAMES.items()):
        apath = audit_dir / filename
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
        })
    return entries


def refresh_receipts_with_audits(bundle_dir: Path) -> dict[str, Any]:
    """Update ``RECEIPTS.json``'s ``audits`` section after writing audit JSONs and re-verify all digests."""
    bundle_root = bundle_dir.expanduser().resolve()
    receipts_file = bundle_root / "RECEIPTS.json"
    if not receipts_file.is_file():
        raise FileNotFoundError(f"FEC-CANDIDATES RECEIPTS.json missing: {receipts_file}")
    payload = json.loads(receipts_file.read_text(encoding="utf-8"))
    payload["audits"] = _collect_audit_receipts(bundle_root)
    atomic_write_json(receipts_file, payload)
    errs = verify_receipt_digests(
        bundle_root,
        [*payload.get("files", ()), *payload.get("outputs", ()), *payload.get("audits", ())],
    )
    if errs:
        raise ValueError(f"FEC-CANDIDATES receipt verification failed after audit refresh: {errs}")
    return payload


# --- Receipt-Strict Fail-Closed Bundle Loader -----------------------------------------------------


def _receipt_bytes_match(exp: Mapping[str, Any], actual_len: int) -> bool:
    """Strictly verify receipt ``bytes`` field is an int matching ``actual_len`` (never ``TypeError`` on ``None``)."""
    raw_bytes = exp.get("bytes")
    return isinstance(raw_bytes, int) and not isinstance(raw_bytes, bool) and raw_bytes == actual_len


def load_fec_candidates_bundle(
    source: Pins | Path,
    *,
    verify_receipts: bool = True,
) -> FecCandidatesBundle | None:
    """Load and strictly verify the ``FEC-CANDIDATES`` bundle from ``Pins`` or a local directory.

    Fail-closed contract:
    - On ``Pins``: requires paired data AND audit pins together (partial pins raise ``ValueError``;
      absent pins return ``None``).
    - On BOTH ``Pins`` and ``Path`` when ``verify_receipts=True``: EVERY required output table key
      must appear in ``RECEIPTS.json['outputs']`` (missing key -> ``ValueError``) with exact matching
      ``sha256`` and ``bytes``; audit entries must likewise match when present/pinned.
    """
    loaded: dict[str, pa.Table] = {}
    sha_map: dict[str, str] = {}
    name_map: dict[str, str] = {}
    audit_sha_map: dict[str, str] = {}
    fetched_at = DEFAULT_CREATED_AT

    if isinstance(source, Pins):
        all_required_pins = (*FEC_PIN_KEYS.values(), *FEC_AUDIT_PIN_KEYS.values())
        present = [key for key in all_required_pins if key in source]
        if not present:
            return None
        if len(present) != len(all_required_pins):
            missing = sorted(set(all_required_pins) - set(present))
            raise ValueError(
                f"FEC-CANDIDATES pins incomplete (data + audit pins must be paired); missing {missing}"
            )

        receipts_payload = json.loads(source.bytes(FEC_PIN_KEYS["receipts"]))
        if ts := receipts_payload.get("generated_at"):
            fetched_at = datetime.fromisoformat(str(ts).replace("Z", "+00:00")).astimezone(UTC)

        by_out_name = {
            entry["name"]: entry
            for entry in receipts_payload.get("outputs", ())
            if isinstance(entry, Mapping) and "name" in entry
        }
        for key in OUTPUT_FILENAMES:
            pin_key = FEC_PIN_KEYS[key]
            body = source.bytes(pin_key)
            actual_sha = sha256_bytes(body)
            if verify_receipts:
                if key not in by_out_name:
                    raise ValueError(
                        f"FEC-CANDIDATES RECEIPTS.json missing required output key {key!r}"
                    )
                exp = by_out_name[key]
                if actual_sha != exp.get("sha256") or not _receipt_bytes_match(exp, len(body)):
                    raise ValueError(
                        f"FEC-CANDIDATES pin {pin_key!r} disagrees with RECEIPTS.json for {key!r}"
                    )
            loaded[key] = pq.read_table(io.BytesIO(body))
            sha_map[key] = actual_sha
            name_map[key] = pin_key

        by_audit_name = {
            entry["name"]: entry
            for entry in receipts_payload.get("audits", ())
            if isinstance(entry, Mapping) and "name" in entry
        }
        for akey, apin_key in FEC_AUDIT_PIN_KEYS.items():
            abody = source.bytes(apin_key)
            asha = sha256_bytes(abody)
            if verify_receipts:
                if akey not in by_audit_name:
                    raise ValueError(
                        f"FEC-CANDIDATES RECEIPTS.json missing required audit key {akey!r}"
                    )
                exp = by_audit_name[akey]
                if asha != exp.get("sha256") or not _receipt_bytes_match(exp, len(abody)):
                    raise ValueError(
                        f"FEC-CANDIDATES audit pin {apin_key!r} disagrees with RECEIPTS.json for {akey!r}"
                    )
            audit_sha_map[akey] = asha
    else:
        bundle_dir = Path(source).expanduser().resolve()
        receipts_file = bundle_dir / "RECEIPTS.json"
        if not receipts_file.is_file():
            raise FileNotFoundError(f"FEC-CANDIDATES RECEIPTS.json missing: {receipts_file}")
        receipts_payload = json.loads(receipts_file.read_text(encoding="utf-8"))
        if ts := receipts_payload.get("generated_at"):
            fetched_at = datetime.fromisoformat(str(ts).replace("Z", "+00:00")).astimezone(UTC)

        by_out_name = {
            entry["name"]: entry
            for entry in receipts_payload.get("outputs", ())
            if isinstance(entry, Mapping) and "name" in entry
        }
        if verify_receipts:
            for key in OUTPUT_FILENAMES:
                if key not in by_out_name:
                    raise ValueError(
                        f"FEC-CANDIDATES RECEIPTS.json missing required output key {key!r}"
                    )
            errs = verify_receipt_digests(
                bundle_dir,
                [*receipts_payload.get("outputs", ()), *receipts_payload.get("audits", ())],
            )
            if errs:
                raise ValueError(f"FEC-CANDIDATES bundle digest verification failed: {errs}")

        out_dir = bundle_dir / "out"
        for key, fname in OUTPUT_FILENAMES.items():
            body = (out_dir / fname).read_bytes()
            actual_sha = sha256_bytes(body)
            if verify_receipts:
                exp = by_out_name[key]
                if actual_sha != exp.get("sha256") or not _receipt_bytes_match(exp, len(body)):
                    raise ValueError(
                        f"FEC-CANDIDATES file out/{fname} disagrees with RECEIPTS.json for {key!r}"
                    )
            loaded[key] = pq.read_table(io.BytesIO(body))
            sha_map[key] = actual_sha
            name_map[key] = FEC_PIN_KEYS[key]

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
                            f"FEC-CANDIDATES RECEIPTS.json missing audit entry for existing audit/{afname}"
                        )
                    exp = by_audit_name[akey]
                    if asha != exp.get("sha256") or not _receipt_bytes_match(exp, len(abody)):
                        raise ValueError(
                            f"FEC-CANDIDATES audit/{afname} disagrees with RECEIPTS.json for {akey!r}"
                        )
                audit_sha_map[akey] = asha

    return FecCandidatesBundle(
        people=loaded["people"],
        memberships=loaded["memberships"],
        dedupe_links=loaded["dedupe_links"],
        spine_links=loaded["spine_links"],
        held_candidates=loaded["held_candidates"],
        sources=frozenset(sha_map.values()),
        source_sha_by_table=sha_map,
        source_name_by_table=name_map,
        audit_sha_by_name=audit_sha_map,
        fetched_at=fetched_at,
    )


# --- Columnar BulkRows Landing & L1 Claims --------------------------------------------------------


def _build_claims_bulk_arrow(
    memberships: pa.Table,
    *,
    source_name: str,
    source_sha256: str,
    claim_source: str = METHOD_CANDIDATE_LANDING,
) -> pa.Table:
    """Build L1 ``source/bundle-identifier-claims`` column-wise in DuckDB/PyArrow with minimal Python heap."""
    if memberships.num_rows == 0:
        return _empty_table(BUNDLE_CLAIMS_SCHEMA)
    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '2GB'")
        con.register(
            "m",
            memberships.select(["anchor_system", "anchor_identifier", "source_system", "source_identifier", "is_primary", "valid_from", "locator"]),
        )
        src_name_sql = source_name.replace("'", "''")
        src_sha_sql = source_sha256.replace("'", "''")
        cs_sql = claim_source.replace("'", "''")
        tbl = con.execute(
            f"""
SELECT
  'clm-' || substr(
    sha256(
      '{src_name_sql}' || '|' || locator || '|' || source_system || '|' || source_identifier
      || '|' || CASE WHEN is_primary THEN '' ELSE anchor_system END
      || '|' || CASE WHEN is_primary THEN '' ELSE anchor_identifier END
      || '|' || COALESCE(CAST(valid_from AS VARCHAR), '')
    ), 1, 16
  ) AS claim_id,
  source_system,
  source_identifier,
  source_identifier AS raw_value,
  'person' AS entity_kind,
  CASE WHEN is_primary THEN CAST(NULL AS VARCHAR) ELSE anchor_system END AS holder_system,
  CASE WHEN is_primary THEN CAST(NULL AS VARCHAR) ELSE anchor_identifier END AS holder_identifier,
  '{cs_sql}' AS claim_source,
  CAST(NULL AS VARCHAR) AS upstream_status,
  CAST(valid_from AS DATE) AS valid_from,
  CAST(NULL AS DATE) AS valid_through,
  locator,
  '{src_sha_sql}' AS source_sha256
FROM m
ORDER BY claim_id
"""
        ).to_arrow_table()
        arrays = [tbl[f.name].cast(f.type) for f in BUNDLE_CLAIMS_SCHEMA]
        return pa.table(arrays, schema=BUNDLE_CLAIMS_SCHEMA)
    finally:
        con.close()


def build_fec_candidates_landing(
    bundle: FecCandidatesBundle,
    *,
    existing_spine_entities: Sequence[Mapping[str, Any]] = (),
    reserved_fec_ids: Iterable[str] = (),
    actor: str = ACTOR,
) -> FecCandidatesLanding:
    """Transform a verified ``FecCandidatesBundle`` into Integrator-ready ``BulkRows``, spine links,
    judgements, and cleanly ``source_sha256``-bound L1 claims (< 100 MiB ``tracemalloc`` peak).
    """
    result = FecCandidatesLanding(sources=bundle.sources)

    # Pre-collect ONLY the target anchors and fec_candidate IDs referenced by `bundle.spine_links`,
    # so scanning a 160k+ entity seed spine allocates < 2 MiB instead of duplicating all non-FEC entities.
    needed_anchors: set[tuple[str, str]] = set()
    needed_ex_fecs: set[str] = set()
    if bundle.spine_links.num_rows > 0:
        for sys_t, id_t, ex_c in zip(
            bundle.spine_links["target_anchor_system"].to_pylist(),
            bundle.spine_links["target_anchor_identifier"].to_pylist(),
            bundle.spine_links["existing_fec_candidate_id"].to_pylist(),
            strict=True,
        ):
            needed_anchors.add((sys_t, id_t))
            needed_ex_fecs.add(ex_c)

    existing_by_anchor: dict[tuple[str, str], dict[str, Any]] = {}
    existing_fec_owner: dict[str, tuple[str, str]] = {}
    reserved_fec: set[str] = {str(x).strip().upper() for x in reserved_fec_ids if x and str(x).strip()}
    has_live_spine = False

    for ent in existing_spine_entities:
        has_live_spine = True
        anchor = tuple(ent["anchor"])
        raw_idents = ent.get("identifiers", ())
        fec_ids_here: list[str] = []
        for x in raw_idents:
            if x[0] == "fec_candidate":
                sid = x[1]
                reserved_fec.add(sid)
                fec_ids_here.append(sid)
        if anchor[0] == "fec_candidate":
            reserved_fec.add(anchor[1])
            fec_ids_here.append(anchor[1])
        if anchor not in needed_anchors and not any(fid in needed_ex_fecs for fid in fec_ids_here):
            continue
        systems = {x[0] for x in raw_idents}
        systems.add(anchor[0])
        rec = {
            "anchor": anchor,
            "primary_role": ent.get("primary_role", ""),
            "audience": ent.get("audience", INTERNAL_AUDIENCE),
            "systems": systems,
        }
        existing_by_anchor[anchor] = rec
        for fid in fec_ids_here:
            existing_fec_owner[fid] = anchor

    # 1. Spine alignment links (`fec-candidate-spine-link@v1`): attach unlinked FEC IDs onto existing publishable spine entities.
    spine_src_name = bundle.source_name_by_table["spine_links"]
    spine_src_sha = bundle.source_sha_by_table["spine_links"]
    attached_new_cids: set[str] = set()
    seen_spine_claims: set[str] = set()

    if bundle.spine_links.num_rows > 0:
        for row in bundle.spine_links.to_pylist():
            ex_cid = row["existing_fec_candidate_id"]
            new_cid = row["new_fec_candidate_id"]
            target_anchor = (row["target_anchor_system"], row["target_anchor_identifier"])

            # If live spine entities were supplied, resolve target anchor live and enforce privacy walls.
            if has_live_spine:
                live_anchor = existing_fec_owner.get(ex_cid) or (target_anchor if target_anchor in existing_by_anchor else None)
                if live_anchor is None:
                    result.stats["spine_links:target_missing_in_spine"] += 1
                    continue
                target_rec = existing_by_anchor[live_anchor]
                if (
                    target_rec["audience"] != PUBLIC_AUDIENCE
                    or target_rec["primary_role"] in FORBIDDEN_SPINE_ROLES
                    or bool(target_rec["systems"] & FORBIDDEN_SPINE_SYSTEMS)
                ):
                    result.stats["spine_links:blocked_privacy_wall"] += 1
                    continue
                if new_cid in reserved_fec:
                    result.stats["spine_links:already_owned"] += 1
                    continue
                target_anchor = live_anchor
            elif new_cid in reserved_fec:
                result.stats["spine_links:already_owned"] += 1
                continue

            attached_new_cids.add(new_cid)
            reserved_fec.add(new_cid)
            result.spine_attachments.append({
                "entity_kind": "person",
                "target_anchor": target_anchor,
                "existing_fec_candidate_id": ex_cid,
                "source_system": "fec_candidate",
                "source_identifier": new_cid,
                "valid_from": None,
                "valid_through": None,
                "method_version": row["method_version"],
                "locator": row["locator"],
                "source_name": spine_src_name,
                "source_sha256": spine_src_sha,
            })
            cid_hash = f"clm-{_sha16(spine_src_name, row['locator'], 'fec_candidate', new_cid, *target_anchor, None)}"
            if cid_hash not in seen_spine_claims:
                seen_spine_claims.add(cid_hash)
                result.spine_claims.append({
                    "claim_id": cid_hash,
                    "source_system": "fec_candidate",
                    "source_identifier": new_cid,
                    "raw_value": new_cid,
                    "entity_kind": "person",
                    "holder_system": target_anchor[0],
                    "holder_identifier": target_anchor[1],
                    "claim_source": row["method_version"],
                    "upstream_status": None,
                    "valid_from": None,
                    "valid_through": None,
                    "locator": row["locator"],
                    "source_sha256": spine_src_sha,
                })
            left, right = sorted(((row["left_source_system"], row["left_source_identifier"]), (row["right_source_system"], row["right_source_identifier"])))
            result.judgements.append({
                "kind": "person",
                "left": left,
                "right": right,
                "judgement": row["judgement"],
                "grade": row["evidence_grade"],
                "method": row["method_version"],
                "actor": actor,
                "created_at": bundle.fetched_at,
                "rationale": row["rationale"],
                "locator": row["locator"],
                "source": spine_src_name,
                "source_sha256": spine_src_sha,
                "audience": PUBLIC_AUDIENCE,
                "audience_ruling": PUBLIC_FEDERAL_CANDIDATES,
            })
            result.stats["spine_links:ready"] += 1

    # 2. Re-anchor / MST-partition any net-new cluster colliding with `reserved_fec_ids` so NO unreserved
    #    member is silently dropped and NO multi-ID entity is ever emitted with 0 positive judgements!
    work_people = bundle.people
    work_memberships = bundle.memberships
    if reserved_fec and work_memberships.num_rows > 0:
        res_arr = pa.array(sorted(reserved_fec), type=pa.string())
        res_mask = pc.is_in(work_memberships["source_identifier"], value_set=res_arr)
        overlap_count = int(pc.sum(res_mask).as_py() or 0)
    else:
        overlap_count = 0

    if overlap_count > 0:
        affected_anchors = sorted(set(work_memberships.filter(res_mask)["anchor_identifier"].to_pylist()))
        aff_arr = pa.array(affected_anchors, type=pa.string())
        keep_ppl_mask = pc.invert(pc.is_in(work_people["anchor_identifier"], value_set=aff_arr))
        keep_mem_mask = pc.invert(pc.is_in(work_memberships["anchor_identifier"], value_set=aff_arr))

        unaffected_people = work_people.filter(keep_ppl_mask)
        unaffected_memberships = work_memberships.filter(keep_mem_mask)
        aff_people_by_anc = {
            r["anchor_identifier"]: r
            for r in work_people.filter(pc.invert(keep_ppl_mask)).to_pylist()
        }
        aff_mems_by_anc: dict[str, list[dict[str, Any]]] = defaultdict(list)
        aff_member_ids: set[str] = set()
        for mr in work_memberships.filter(pc.invert(keep_mem_mask)).to_pylist():
            aff_mems_by_anc[mr["anchor_identifier"]].append(mr)
            aff_member_ids.add(mr["source_identifier"])

        # Build surviving undirected adjacency over unreserved members of affected clusters from dedupe_links.
        surv_adj: dict[str, set[str]] = defaultdict(set)
        if bundle.dedupe_links.num_rows > 0:
            for li, ri in zip(
                bundle.dedupe_links["left_source_identifier"].to_pylist(),
                bundle.dedupe_links["right_source_identifier"].to_pylist(),
                strict=True,
            ):
                if li in aff_member_ids and ri in aff_member_ids and li not in reserved_fec and ri not in reserved_fec:
                    surv_adj[li].add(ri)
                    surv_adj[ri].add(li)

        rebuilt_people_rows: list[dict[str, Any]] = []
        rebuilt_mem_rows: list[dict[str, Any]] = []
        for orig_anc in affected_anchors:
            orig_ppl = aff_people_by_anc.get(orig_anc)
            orig_mems = aff_mems_by_anc.get(orig_anc, [])
            surv_by_id = {m["source_identifier"]: m for m in orig_mems if m["source_identifier"] not in reserved_fec}
            result.stats["net_new_people:reserved_member_skipped"] += len(orig_mems) - len(surv_by_id)
            if not surv_by_id:
                continue

            # Partition surviving unreserved members into connected components under surviving dedupe edges.
            visited: set[str] = set()
            for start_cid in sorted(surv_by_id):
                if start_cid in visited:
                    continue
                comp: list[str] = []
                stack = [start_cid]
                visited.add(start_cid)
                while stack:
                    cur = stack.pop()
                    comp.append(cur)
                    for nb in sorted(surv_adj.get(cur, ())):
                        if nb in surv_by_id and nb not in visited:
                            visited.add(nb)
                            stack.append(nb)
                comp.sort()
                new_anc = comp[0]
                # Select cleanest scrubbed canonical name among surviving component members.
                best_mem = max(
                    (surv_by_id[c] for c in comp),
                    key=lambda m: (len(m["scrubbed_name"] or ""), int(m["max_cycle"] or 0), m["source_identifier"]),
                )
                canon_name = best_mem["scrubbed_name"]
                comp_aliases = sorted({
                    surv_by_id[c]["scrubbed_name"]
                    for c in comp
                    if surv_by_id[c]["scrubbed_name"] and surv_by_id[c]["scrubbed_name"] != canon_name
                })
                rebuilt_people_rows.append({
                    "anchor_system": "fec_candidate",
                    "anchor_identifier": new_anc,
                    "source_identifier_raw": new_anc,
                    "canonical_name": canon_name,
                    "birth_year": orig_ppl["birth_year"] if orig_ppl else None,
                    "primary_role": orig_ppl["primary_role"] if orig_ppl else FEDERAL_CANDIDATE_PRIMARY_ROLE,
                    "status": orig_ppl["status"] if orig_ppl else "active",
                    "audience": orig_ppl["audience"] if orig_ppl else PUBLIC_AUDIENCE,
                    "audience_ruling": orig_ppl["audience_ruling"] if orig_ppl else PUBLIC_FEDERAL_CANDIDATES,
                    "aliases": comp_aliases,
                    "cluster_size": len(comp),
                    "min_cycle": min(int(surv_by_id[c]["min_cycle"]) for c in comp),
                    "max_cycle": max(int(surv_by_id[c]["max_cycle"]) for c in comp),
                    "offices": orig_ppl["offices"] if orig_ppl else "",
                    "states": orig_ppl["states"] if orig_ppl else "US",
                    "parties": orig_ppl["parties"] if orig_ppl else "UNK",
                    "locator": surv_by_id[new_anc]["locator"],
                })
                for c in comp:
                    m = surv_by_id[c]
                    rebuilt_mem_rows.append({
                        "anchor_system": "fec_candidate",
                        "anchor_identifier": new_anc,
                        "source_system": m["source_system"],
                        "source_identifier": c,
                        "is_primary": c == new_anc,
                        "valid_from": m["valid_from"],
                        "valid_through": m["valid_through"],
                        "scrubbed_name": m["scrubbed_name"],
                        "min_cycle": m["min_cycle"],
                        "max_cycle": m["max_cycle"],
                        "locator": m["locator"],
                    })
                result.stats["net_new_people:reanchored_subclusters"] += 1

        if rebuilt_people_rows:
            rebuilt_ppl_tbl = pa.table(
                {f.name: [r[f.name] for r in rebuilt_people_rows] for f in work_people.schema},
                schema=work_people.schema,
            )
            rebuilt_mem_tbl = pa.table(
                {f.name: [r[f.name] for r in rebuilt_mem_rows] for f in work_memberships.schema},
                schema=work_memberships.schema,
            )
            work_people = pa.concat_tables([unaffected_people, rebuilt_ppl_tbl])
            work_memberships = pa.concat_tables([unaffected_memberships, rebuilt_mem_tbl])
        else:
            work_people = unaffected_people
            work_memberships = unaffected_memberships

    # 3. Columnar `land_people_bulk` for all net-new `federal_candidate` clusters (with primary `valid_from`
    #    projected onto `candidates_tbl` so primary `identifiers.valid_from` matches `claims_bulk`)!
    cand_cols = [
        "anchor_system",
        "anchor_identifier",
        "source_identifier_raw",
        "canonical_name",
        "birth_year",
        "primary_role",
        "status",
        "audience",
        "aliases",
        "locator",
    ]
    candidates_tbl = work_people.select(cand_cols)
    if work_people.num_rows > 0 and work_memberships.num_rows > 0:
        primary_mem = work_memberships.filter(work_memberships["is_primary"])
        pm_idx = pc.index_in(work_people["anchor_identifier"], value_set=primary_mem["anchor_identifier"])
        candidates_tbl = candidates_tbl.append_column("valid_from", pc.take(primary_mem["valid_from"], pm_idx))
        candidates_tbl = candidates_tbl.append_column("valid_through", pc.take(primary_mem["valid_through"], pm_idx))
    secondary_mem = work_memberships.filter(pc.invert(work_memberships["is_primary"]))
    extra_ids_tbl = secondary_mem.select([
        "anchor_system",
        "anchor_identifier",
        "source_system",
        "source_identifier",
        "valid_from",
        "valid_through",
    ])
    fec_pattern = system_pattern("fec_candidate") or r"^[HSP][0-9][A-Z0-9]{7}$"
    reserved_tuples = {("fec_candidate", cid) for cid in reserved_fec}

    people_landing = land_people_bulk(
        candidates_tbl,
        patterns={"fec_candidate": fec_pattern},
        reserved=reserved_tuples,
        extra_identifiers=extra_ids_tbl if extra_ids_tbl.num_rows > 0 else None,
        allowed_roles=PERSON_PRIMARY_ROLES,
        default_audience=INTERNAL_AUDIENCE,
        source_sha256=bundle.source_sha_by_table["people"],
        method_version=METHOD_CANDIDATE_LANDING,
    )
    result.people_landing = people_landing
    result.stats["net_new_people:admitted"] = people_landing.entities.num_rows
    result.stats["net_new_people:identifiers"] = people_landing.identifiers.num_rows
    result.stats["net_new_people:labels"] = people_landing.labels.num_rows
    result.stats["net_new_people:bulk_queue"] = len(people_landing.queue)

    # Filter memberships strictly to admitted net-new identifiers before emitting columnar L1 claims.
    admitted_ids_arr = people_landing.identifiers["source_identifier"]
    admitted_mem = work_memberships.filter(
        pc.is_in(work_memberships["source_identifier"], value_set=admitted_ids_arr)
    )
    result.claims_bulk = _build_claims_bulk_arrow(
        admitted_mem,
        source_name=bundle.source_name_by_table["memberships"],
        source_sha256=bundle.source_sha_by_table["memberships"],
        claim_source=METHOD_CANDIDATE_LANDING,
    )
    result.stats["claims_bulk:total"] = result.claims_bulk.num_rows

    # 3. Emit positive judgements for admitted net-new multi-ID clusters (`fec-candidate-dedupe@v1`).
    admitted_id_set = set(admitted_ids_arr.to_pylist())
    dedupe_src_name = bundle.source_name_by_table["dedupe_links"]
    dedupe_src_sha = bundle.source_sha_by_table["dedupe_links"]
    if bundle.dedupe_links.num_rows > 0:
        for ls, li, rs, ri, jdg, grd, mth, rat, loc in zip(
            bundle.dedupe_links["left_source_system"].to_pylist(),
            bundle.dedupe_links["left_source_identifier"].to_pylist(),
            bundle.dedupe_links["right_source_system"].to_pylist(),
            bundle.dedupe_links["right_source_identifier"].to_pylist(),
            bundle.dedupe_links["judgement"].to_pylist(),
            bundle.dedupe_links["evidence_grade"].to_pylist(),
            bundle.dedupe_links["method_version"].to_pylist(),
            bundle.dedupe_links["rationale"].to_pylist(),
            bundle.dedupe_links["locator"].to_pylist(),
            strict=True,
        ):
            if li not in admitted_id_set or ri not in admitted_id_set:
                result.stats["dedupe_links:skipped_unadmitted"] += 1
                continue
            left, right = sorted(((ls, li), (rs, ri)))
            result.judgements.append({
                "kind": "person",
                "left": left,
                "right": right,
                "judgement": jdg,
                "grade": grd,
                "method": mth,
                "actor": actor,
                "created_at": bundle.fetched_at,
                "rationale": rat,
                "locator": loc,
                "source": dedupe_src_name,
                "source_sha256": dedupe_src_sha,
                "audience": PUBLIC_AUDIENCE,
                "audience_ruling": PUBLIC_FEDERAL_CANDIDATES,
            })
            result.stats["dedupe_links:ready"] += 1

    # 4. Emit held/quarantined review-queue rows cleanly bound with `source_sha256`.
    held_sha = bundle.source_sha_by_table["held_candidates"]
    seen_qids: set[str] = set()
    for row in bundle.held_candidates.to_pylist():
        left = (row["left_source_system"], row["left_source_identifier"])
        right = (
            (row["right_source_system"], row["right_source_identifier"])
            if row["right_source_system"] is not None and row["right_source_identifier"] is not None
            else None
        )
        if right is not None:
            left, right = sorted((left, right))
        qid = f"rq-{_sha16(row['category'], row['entity_kind'], *left, *(right or (None, None)), row['method_version'], row['locator'])}"
        if qid in seen_qids:
            continue
        seen_qids.add(qid)
        result.held_queue.append({
            "queue_id": qid,
            "category": row["category"],
            "reason": row["reason"],
            "entity_kind": row["entity_kind"],
            "left_source_system": left[0],
            "left_source_identifier": left[1],
            "right_source_system": right[0] if right else None,
            "right_source_identifier": right[1] if right else None,
            "proposed": row["proposed"],
            "evidence_grade": row["evidence_grade"],
            "method_version": row["method_version"],
            "locator": row["locator"],
            "detail": row["detail"],
            "source_sha256": held_sha,
        })
        result.held_decided[qid] = row["ruling"]
        result.stats[f"queue:{row['category']}"] += 1

    result.held_queue.sort(key=lambda r: r["queue_id"])
    result.spine_claims.sort(key=lambda r: r["claim_id"])
    return result


# --- Ambiguity-Stratified Blind-Audit Sampler & Precision Registry Entries ------------------------


def draw_blind_audit_samples(
    bundle: FecCandidatesBundle,
    *,
    quotas: Mapping[str, int] = DEDUPE_AUDIT_QUOTAS,
    seed: str = AUDIT_SAMPLE_SEED,
    spine_sample_cap: int = 100,
) -> dict[str, list[dict[str, Any]]]:
    """Draw deterministic seeded stratified blind-audit samples for ``fec-dedupe`` (30/40/30) and ``fec-spine-link``."""
    dedupe_rows = sorted(
        bundle.dedupe_links.to_pylist(),
        key=lambda r: (r["match_tier"], r["left_source_identifier"], r["right_source_identifier"]),
    )
    by_tier: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in dedupe_rows:
        by_tier[row["match_tier"]].append(row)

    picked_dedupe: list[dict[str, Any]] = []
    for tier in ("shared_pcc", "same_state", "cross_office_splink"):
        pool = by_tier.get(tier, [])
        n_req = int(quotas[tier])
        if n_req > len(pool):
            raise ValueError(f"Audit quota {n_req} exceeds pool size {len(pool)} for tier {tier!r}")
        rng = random.Random(f"{seed}:{tier}")
        picked = sorted(
            rng.sample(pool, n_req),
            key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]),
        )
        picked_dedupe.extend(picked)

    spine_rows = sorted(
        bundle.spine_links.to_pylist(),
        key=lambda r: (r["target_anchor_identifier"], r["new_fec_candidate_id"]),
    )
    if len(spine_rows) <= spine_sample_cap:
        picked_spine = spine_rows
    else:
        rng_sp = random.Random(f"{seed}:spine_link")
        picked_spine = sorted(
            rng_sp.sample(spine_rows, spine_sample_cap),
            key=lambda r: (r["target_anchor_identifier"], r["new_fec_candidate_id"]),
        )

    return {
        "dedupe_audit": picked_dedupe,
        "spine_link_audit": picked_spine,
    }


def audit_registry_entries(
    *,
    optional: bool = True,
    overrides: Mapping[str, Mapping[str, Any]] | None = None,
) -> tuple[PostEstimateAuditEntry, ...]:
    """Return digest-pinned ``PostEstimateAuditEntry`` objects for Wave 4A-1 precision gating."""
    entries: list[PostEstimateAuditEntry] = []
    for key in ("dedupe_audit", "spine_link_audit"):
        meta = dict(AUDIT_PINNED_META[key])
        if overrides and key in overrides:
            meta.update(overrides[key])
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
    """CLI entrypoint for fetching ``fec_candidate_history.parquet`` and building ``FEC-CANDIDATES``."""
    parser = argparse.ArgumentParser(
        description="Fetch pinned fec_candidate_history.parquet and build the PII-stripped FEC-CANDIDATES bundle."
    )
    parser.add_argument(
        "--bundle-dir",
        type=Path,
        required=True,
        help="Target FEC-CANDIDATES acquisition directory (creates raw/, out/, and RECEIPTS.json).",
    )
    parser.add_argument(
        "--spine-dir",
        type=Path,
        default=None,
        help="Optional read-only seed-v33 catalog or linked/ directory for existing fec_candidate alignment.",
    )
    parser.add_argument(
        "--p1-people",
        type=Path,
        default=None,
        help="Optional P1/bundle/people.parquet path for legislator death_date post-mortem guard.",
    )
    parser.add_argument(
        "--challenge-jsonl",
        type=Path,
        default=None,
        help="Optional evaluation/challenge.jsonl path for negative & same-name legislator guards.",
    )
    parser.add_argument(
        "--fetch",
        action="store_true",
        help="Download missing or unverified fec_candidate_history.parquet with explicit User-Agent.",
    )
    parser.add_argument(
        "--force-fetch",
        action="store_true",
        help="Re-download fec_candidate_history.parquet even if already cached with matching SHA-256.",
    )
    parser.add_argument(
        "--no-verify-pin",
        action="store_true",
        help="Skip upstream SHA-256 pin verification (synthetic test fixtures only).",
    )
    parser.add_argument(
        "--generated-at",
        type=str,
        default=None,
        help="Optional deterministic ISO-8601 UTC timestamp for RECEIPTS.json.",
    )
    args = parser.parse_args(argv)

    bundle_dir = args.bundle_dir.expanduser().resolve()
    raw_dir = bundle_dir / "raw"
    output_dir = bundle_dir / "out"
    receipts_path = bundle_dir / "RECEIPTS.json"

    raw_receipt: dict[str, Any] | None = None
    if args.fetch or args.force_fetch:
        raw_receipt = fetch_pinned_fec_parquet(raw_dir, force=args.force_fetch)

    raw_parquet = raw_dir / FEC_HISTORY_UPSTREAM_PIN.filename
    manifest = build_fec_candidates_bundle(
        raw_parquet,
        output_dir,
        receipts_path=receipts_path,
        raw_receipt=raw_receipt,
        spine_dir=args.spine_dir,
        p1_people_parquet=args.p1_people,
        challenge_path=args.challenge_jsonl,
        verify_pin=not args.no_verify_pin,
        generated_at=args.generated_at,
    )
    print(json.dumps(manifest["counts"], indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
