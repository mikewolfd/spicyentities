"""Civilian U.S. Senate Presidential Nominations acquisition & landing bundle builder (Wave 3, ss-uwj0).

Acquires and verifies the digest-pinned upstream ``nominations.parquet`` from
``https://data.spicygov.ai/`` and produces deterministic, audit-verified nominee identity,
spine-overlap, executive-official entity, and confirmed ``appointed_to`` relationship tables:

1. **Deduplication & Single-Named Civilian Filter**:
   - Deduplicates ``nominations.parquet`` by ``nomination_id`` keeping the latest
     ``(update_date DESC NULLS LAST, detail_update_date DESC NULLS LAST,
     list_update_date DESC NULLS LAST, source_revision_sha256 DESC NULLS LAST)``.
   - Validates every ``nomination_id`` via ``refspec.spicyentities.SenateNominationIdKey``.
   - Filters strictly to single-named civilian nominations:
     ``NOT COALESCE(is_military, FALSE) AND description IS NOT NULL AND TRIM(description) <> ''
     AND NOT regexp_matches(TRIM(description), '(?i)^The following[- ]named\\b')``,
     preserving civilian nominations whose flags are NULL (e.g. ``118-pn-483``) while dropping
     all military bulk, civilian bulk-empty, and bulk header rows.

2. **Full Description Parsing (`100.00%` yield)**:
   - Normalizes internal whitespace to single spaces and parses nominee name, state/territory
     (handling missing comma typos like ``of California a Career Member``), career/office/military
     qualifiers, appointment verb (``to be``, ``to serve concurrently ... as``,
     ``for the [personal ]rank of``, ``as an Alternate Representative``, ``for appointment to``),
     parsed role text, and structured ``vice_predecessor_raw`` without uncorroborated auto-minting.
   - Normalizes nominee names via ``spicy_docs_persons.normalize_person_name`` (asserting zero
     non-person hits and zero missing first/last names).

3. **Intra-Nomination Clustering & Spine Overlap Linking (Zero Duplicate Minting)**:
   - Clusters nominations by exact normalized ``(first, last)`` + compatible middle/suffix +
     corroboration by ``state | organization | full middle name``, protected by:
     * a mega-department concurrent-confirmed guard (preventing different-state nominees in the
       same Congress from merging on bare ``Department of State``/``DOJ``/``DOD``/``The Judiciary``),
     * a cross-organization suffix-asymmetry guard (preventing father/son collisions such as
       ``Robert M. Duncan`` vs ``Robert M. Duncan, Jr.``), and
     * ``spicyentities.matcher.apply_anti_chaining_gate`` (blocking transitive middle/suffix,
       career-span, and 2-edge-connected chaining conflicts).
   - Links nominee clusters 1:1 against the live civic spine (``fjc`` Article III judges,
     ``courtlistener_person`` non-Article-III federal judges, and ``bioguide`` legislators) with
     middle/suffix compatibility, ``[25, 95]``-year age window, and date/court/state corroboration,
     carrying ``target_system``/``target_identifier`` so ``bioguide``-anchored judges resolve cleanly
     at landing time via ``idx.entity_of("person", (target_system, target_identifier))``.
   - Never auto-merges name-only overlaps against existing ``lda_lobbyist`` hearing witnesses;
     records uncorroborated witness overlaps in ``held_candidates`` while minting net-new
     ``executive_official`` entities (``audience='publishable'``,
     ``audience_ruling=PUBLIC_FEDERAL_RECORDS``) via ``BulkRows`` (``land_people_bulk``) anchored
     on earliest ``(congress, number, part_number or 0)`` ``senate_nomination`` ID with all
     secondary ``senate_nomination`` IDs and L1 ``bundle-identifier-claims`` attached.

4. **Confirmed-Only ``appointed_to`` Relationships**:
   - Emits ``appointed_to`` strictly for Senate-confirmed nominations (never withdrawn, returned,
     committee-referred, cloture-only, or pending rows).
   - Resolves agencies and courts against active ``federal_agencies`` (following 1:1 renames such
     as ``postal-rate-commission`` -> ``postal-regulatory-commission``) and ``courtlistener_court``
     entities, falling back cleanly to ``org_mention`` (``mention_family='senate-nomination-office'``)
     with exact ``source/relationship-mentions`` rows.
   - Follows ``guards.py`` and ``relationships.py`` verbatim: ``asserted_by='congress:nominations'``,
     ``evidence_locator='spicy-regs:nominations@sha256:<sha256>#<nomination_id>'``,
     ``validity_basis='stated'``, ``valid_from=latest_action_date``, ``role_detail`` carrying the
     parsed role and optional ``vice <Predecessor>`` context, and policy-compliant ``audience``.

Nothing in this module performs network or filesystem I/O at import time.
"""

from __future__ import annotations

import argparse
import io
import json
import random
import re
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import spicy_docs_persons as sdp
from refspec.spicyentities import KeyErrorDiagnostic, SenateNominationIdKey

from spicyentities import matcher
from spicyentities.acquisitions.manifest import (
    USER_AGENT,
    atomic_write_bytes,
    atomic_write_json,
    default_bundles_root,
    http_get_bytes,
    relative_posix,
    sha256_bytes,
    sha256_file,
    utc_now_iso,
    verify_receipt_digests,
)
from spicyentities.acquisitions.succession import (
    SUCCESSION_METHOD,
    AppointmentEnd,
    appointment_ends,
    judge_service_ends,
)
from spicyentities.agencies import load_agency_view
from spicyentities.bundles import Pins
from spicyentities.guards import (
    PERSON_PRIMARY_ROLES,
    relationship_id,
    relationship_key,
    system_pattern,
)
from spicyentities.landing import _sha16
from spicyentities.landing_people import PeopleLanding, empty_people_landing, land_people_bulk
from spicyentities.names import NAME_RULE, normalize_name
from spicyentities.precision import PostEstimateAuditEntry, make_json_audit_validator
from spicyentities.relationships import mention_identifier
from spicyentities.rulings import PUBLIC_FEDERAL_RECORDS

DATA_BASE_URL = "https://data.spicygov.ai/"
BUNDLE_NAME = "NOMINATIONS"
TICKET_ID = "ss-uwj0"
ACTOR = "reconciler:ss-uwj0"

NOM_INTRA_METHOD = "nominations-intra-cluster@2026-12-08"
NOM_FJC_METHOD = "nominations-fjc-link@2026-12-08"
NOM_BIO_METHOD = "nominations-bioguide-link@2026-12-08"
NOM_NON_A3_METHOD = "nominations-non-a3-link@2026-12-08"
NOM_PEOPLE_METHOD = "nominations-exec-official@2026-12-08"
NOM_APPOINTED_METHOD = "nominations-appointed-to@2026-12-08"

STRATUM_NOM_INTRA = f"person:senate_nomination~senate_nomination@{NOM_INTRA_METHOD}"
STRATUM_NOM_FJC = f"person:fjc~senate_nomination@{NOM_FJC_METHOD}"
STRATUM_NOM_BIO = f"person:bioguide~senate_nomination@{NOM_BIO_METHOD}"
STRATUM_NOM_NON_A3 = f"person:courtlistener_person~senate_nomination@{NOM_NON_A3_METHOD}"

EXEC_OFFICIAL_ROLE = "executive_official"
PUBLIC_AUDIENCE = "publishable"
INTERNAL_AUDIENCE = "internal_evidence_only"
NOM_AUDIENCE_RULING = PUBLIC_FEDERAL_RECORDS

APPOINTED_TO_TYPE = "appointed_to"
# A nomination lapses when its Congress ends, and is rarely confirmed more than a year after it is made.
CONFIRMATION_WINDOW = timedelta(days=400)
APPOINTED_TO_ASSERTER = "congress:nominations"
APPOINTED_TO_VALIDITY_BASIS = "stated"
APPOINTED_TO_MENTION_FAMILY = "senate-nomination-office"

# Valid existing review-queue categories/rulings in `rulings.py`.
UPSTREAM_HOLD_CATEGORY = "upstream-hold"
GRAMMAR_MISFIT_CATEGORY = "grammar-misfit"
IDENTIFIER_CONFLICT_CATEGORY = "identifier-conflict"
IDENTIFIER_CONFLICT_RULING = "e3-s13-held"

# Deterministic audit sampler seed & stratum quotas (populated with pinned SHA-256s after blind audit).
AUDIT_SAMPLE_SEED = "ss-uwj0-nominations-audit-2026-12-08-v1"
AUDIT_SCHEMA_VERSION = "nominations-precision-audit@1"

NOMINATIONS_PIN_KEYS: Mapping[str, str] = {
    "receipts": "nom-receipts",
    "parsed_nominations": "nom-parsed",
    "nom_intra_links": "nom-intra-links",
    "nom_fjc_links": "nom-fjc-links",
    "nom_bio_links": "nom-bio-links",
    "nom_non_a3_links": "nom-non-a3-links",
    "executive_officials": "nom-executive-officials",
    "appointed_to_edges": "nom-appointed-to-edges",
    "appointed_to_mentions": "nom-appointed-to-mentions",
    "held_candidates": "nom-held-candidates",
}

OUTPUT_FILENAMES: Mapping[str, str] = {
    "parsed_nominations": "parsed_nominations.parquet",
    "nom_intra_links": "nom_intra_links.parquet",
    "nom_fjc_links": "nom_fjc_links.parquet",
    "nom_bio_links": "nom_bio_links.parquet",
    "nom_non_a3_links": "nom_non_a3_links.parquet",
    "executive_officials": "executive_officials.parquet",
    "appointed_to_edges": "appointed_to_edges.parquet",
    "appointed_to_mentions": "appointed_to_mentions.parquet",
    "held_candidates": "held_candidates.parquet",
}

AUDIT_PIN_KEYS: Mapping[str, str] = {
    "nom_intra": "nom-audit-intra",
    "nom_fjc": "nom-audit-fjc",
    "nom_bio": "nom-audit-bio",
    "nom_nona3": "nom-audit-nona3",
}

AUDIT_FILENAMES: Mapping[str, str] = {
    "nom_intra": "nom_intra_audit.json",
    "nom_fjc": "nom_fjc_audit.json",
    "nom_bio": "nom_bio_audit.json",
    "nom_nona3": "nom_nona3_audit.json",
}

# Pinned blind-audit metadata verified against the live NOMINATIONS bundle (`audit/*.json`).
PINNED_AUDIT_SPECS: Mapping[str, Mapping[str, Any]] = {
    "nom_intra": {
        "stratum": STRATUM_NOM_INTRA,
        "evidence_pin": AUDIT_PIN_KEYS["nom_intra"],
        "N_h": 3126,
        "n": 30,
        "successes": 30,
        "census": False,
        "expected_sha256": "a786b0d026a51ed9a586f190472e3399a7f0c002a07f2aa6bf7a458c340f17d2",
    },
    "nom_fjc": {
        "stratum": STRATUM_NOM_FJC,
        "evidence_pin": AUDIT_PIN_KEYS["nom_fjc"],
        "N_h": 1453,
        "n": 15,
        "successes": 15,
        "census": False,
        "expected_sha256": "291a50a6abd82b7ba544ea55f5b3365c65a00b6373056847bf64a79f84e043a9",
    },
    "nom_bio": {
        "stratum": STRATUM_NOM_BIO,
        "evidence_pin": AUDIT_PIN_KEYS["nom_bio"],
        "N_h": 219,
        "n": 15,
        "successes": 15,
        "census": False,
        "expected_sha256": "d3fa9a677b906d0b31c853a6679b599847d3b5177c87d1b81ff6eadd715a9476",
    },
    "nom_nona3": {
        "stratum": STRATUM_NOM_NON_A3,
        "evidence_pin": AUDIT_PIN_KEYS["nom_nona3"],
        "N_h": 78,
        "n": 78,
        "successes": 78,
        "census": True,
        "expected_sha256": "ee1e29c29e90e07bd689053299a0c7b03e8454c5f14ee930fd5a1bf321022560",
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


NOMINATIONS_UPSTREAM_PIN = UpstreamPin(
    filename="nominations.parquet",
    family="nominations",
    rel_url=(
        "generations/nominations/"
        "c443fc29f755711ab3c0f25383aa1c6e6914ec669abf1237a5703798de214096/"
        "nominations.parquet"
    ),
    sha256="14df36d56580f8be7184853d1f2f03b0fdff03d0558829f6b4e52453f5a2f04d",
    byte_size=1_766_447,
    expected_rows=28_340,
)

# --- Grammar & Regex Definitions ------------------------------------------------------------------

US_STATES_AND_TERRITORIES: tuple[str, ...] = (
    "Commonwealth of the Northern Mariana Islands",
    "Commonwealth of Puerto Rico",
    "United States Virgin Islands",
    "Northern Mariana Islands",
    "District of Columbia",
    "North Carolina",
    "North Dakota",
    "South Carolina",
    "South Dakota",
    "New Hampshire",
    "New Jersey",
    "New Mexico",
    "New York",
    "Rhode Island",
    "West Virginia",
    "Puerto Rico",
    "Virgin Islands",
    "American Samoa",
    "Alabama",
    "Alaska",
    "Arizona",
    "Arkansas",
    "California",
    "Colorado",
    "Connecticut",
    "Delaware",
    "Florida",
    "Georgia",
    "Hawaii",
    "Idaho",
    "Illinois",
    "Indiana",
    "Iowa",
    "Kansas",
    "Kentucky",
    "Louisiana",
    "Maine",
    "Maryland",
    "Massachusetts",
    "Michigan",
    "Minnesota",
    "Mississippi",
    "Missouri",
    "Montana",
    "Nebraska",
    "Nevada",
    "Ohio",
    "Oklahoma",
    "Oregon",
    "Pennsylvania",
    "Tennessee",
    "Texas",
    "Utah",
    "Vermont",
    "Virginia",
    "Washington",
    "Wisconsin",
    "Wyoming",
    "Guam",
)

STATE_ABBR: Mapping[str, str] = {
    "alabama": "AL",
    "alaska": "AK",
    "arizona": "AZ",
    "arkansas": "AR",
    "california": "CA",
    "colorado": "CO",
    "connecticut": "CT",
    "delaware": "DE",
    "district of columbia": "DC",
    "florida": "FL",
    "georgia": "GA",
    "hawaii": "HI",
    "idaho": "ID",
    "illinois": "IL",
    "indiana": "IN",
    "iowa": "IA",
    "kansas": "KS",
    "kentucky": "KY",
    "louisiana": "LA",
    "maine": "ME",
    "maryland": "MD",
    "massachusetts": "MA",
    "michigan": "MI",
    "minnesota": "MN",
    "mississippi": "MS",
    "missouri": "MO",
    "montana": "MT",
    "nebraska": "NE",
    "nevada": "NV",
    "new hampshire": "NH",
    "new jersey": "NJ",
    "new mexico": "NM",
    "new york": "NY",
    "north carolina": "NC",
    "north dakota": "ND",
    "ohio": "OH",
    "oklahoma": "OK",
    "oregon": "OR",
    "pennsylvania": "PA",
    "rhode island": "RI",
    "south carolina": "SC",
    "south dakota": "SD",
    "tennessee": "TN",
    "texas": "TX",
    "utah": "UT",
    "vermont": "VT",
    "virginia": "VA",
    "washington": "WA",
    "west virginia": "WV",
    "wisconsin": "WI",
    "wyoming": "WY",
    "puerto rico": "PR",
    "guam": "GU",
    "virgin islands": "VI",
    "american samoa": "AS",
    "northern mariana islands": "MP",
}

ABBR_TO_STATE_NAME: Mapping[str, str] = {abbr: name for name, abbr in STATE_ABBR.items()}

_STATE_ALT = "|".join(re.escape(s) for s in US_STATES_AND_TERRITORIES)
_VERB_ALT = (
    r"to\s+be"
    r"|to\s+serve\s+concurrently(?:\s+and\s+without\s+additional\s+compensation)?\s+as"
    r"|for\s+the\s+(?:personal\s+)?rank\s+of"
    r"|as\s+(?:an?\s+)?(?:Alternate\s+)?Representative"
    r"|for\s+appointment\s+(?:to|as)"
)

BULK_HEADER_RE = re.compile(r"^The\s+following[- ]named\b", re.IGNORECASE)

# Branch 1 (ordered first): preserves generational suffixes like ", Jr." / ", Sr." inside <name>.
# Uses non-greedy optional qualifier `??` so the FIRST appointment verb after <state> always wins
# (preserving primary offices on multi-clause concurrent nominations such as 115-pn-349 and 117-pn-79-11).
NOM_WITH_STATE_RE = re.compile(
    rf"^(?P<name>.+?),\s+of\s+(?:the\s+)?(?P<state>{_STATE_ALT})"
    rf"(?:,\s+|\s+(?=a\s+Career\s+Member\b))"
    rf"(?:(?P<qualifier>.+?)(?:,\s+|\s+))??"
    rf"(?P<verb>{_VERB_ALT})\s+(?P<rest>.+?)\.?\s*$",
    re.IGNORECASE,
)

# Branch 2: no-state form (military/NOAA/current-office qualifier or bare "for the rank of").
NOM_NO_STATE_RE = re.compile(
    rf"^(?P<name>[^,]+?(?:,\s*(?:Jr\.?|Sr\.?|II|III|IV|V|VI))?),\s+"
    rf"(?:(?P<qualifier>.+?)(?:,\s+|\s+))??"
    rf"(?P<verb>{_VERB_ALT})\s+(?P<rest>.+?)\.?\s*$",
    re.IGNORECASE,
)

# Combined regex derived directly from NOM_WITH_STATE_RE and NOM_NO_STATE_RE so the two branches
# can never drift out of sync (100.00% yield on all 11,072 single-named civilian nominations).
_NOM_NO_STATE_RENAMED_PATTERN = re.sub(r"\(\?P<(\w+)>", r"(?P<\1_ns>", NOM_NO_STATE_RE.pattern)
NOM_RE = re.compile(
    rf"(?:{NOM_WITH_STATE_RE.pattern})|(?:{_NOM_NO_STATE_RENAMED_PATTERN})",
    re.IGNORECASE,
)

# Military rank prefixes (includes exact Congress.gov typo "Captian" in 108-pn-1644; omits bare "Major").
MIL_RANK_PREFIX_RE = re.compile(
    r"^(?:(?:Rear\s+Adm\.?|Rear\s+Admiral|Vice\s+Admiral|Admiral|"
    r"Brigadier\s+General|Major\s+General|Lieutenant\s+General|General|"
    r"Colonel|Lieutenant\s+Colonel|Captian|Captain|Commander)\s+)+",
    re.IGNORECASE,
)

MIL_BRANCH_SUFFIX_RE = re.compile(
    r",?\s*(?:United\s+States\s+(?:Army|Navy|Air\s+Force|Marine\s+Corps|Coast\s+Guard|Space\s+Force)"
    r"|U\.?S\.?\s*(?:Army|Navy|Air\s+Force|Marine\s+Corps|Coast\s+Guard)"
    r"|USAF|USN|USA|USMC|USCG|NOAA)"
    r"(?:,?\s*(?:\(?\s*Ret\.?\s*\)?|\(?\s*Retired\s*\)?))?\s*$",
    re.IGNORECASE,
)

VICE_RE = re.compile(
    r"(?:,\s*|\.\s+|\s+)vice\s+"
    r"(?!(?:chair|chairman|chairperson|chairwoman|president|admiral|chief|governor|director|chancellor|counsel)\b)"
    r"(?P<vice>.+?)\s*$",
    re.IGNORECASE,
)

# Conservative stated-confirmation matcher: requires explicit confirmation wording in
# `latest_action_text` ("Confirmed by the Senate...", "Upon reconsideration, confirmed by the Senate...",
# or a tabled reconsideration motion that explicitly states "... was confirmed ... tabled in Senate",
# as in 115-pn-25 Rex W. Tillerson). Bare procedural texts such as "Motion to reconsider ... tabled"
# that omit any confirmation statement (e.g. 115-pn-37 DeVos, 119-pn-11-22 Vought) are conservatively
# excluded so `appointed_to` never infers confirmation absent explicit stated evidence in the source row.
CONFIRM_RE = re.compile(
    r"^(?:"
    r"(?:Upon\s+reconsideration,\s+)?Confirmed\s+by\s+the\s+Senate\b"
    r"|Motion\s+by\s+Senator\s+.+?\s+to\s+reconsider\s+the\s+vote\s+by\s+which\s+.+?\s+was\s+confirmed\b.+?tabled\s+in\s+Senate"
    r")",
    re.IGNORECASE,
)

CABINET_AND_DIPLOMATIC_ORGS: frozenset[str] = frozenset({
    "department of agriculture",
    "department of commerce",
    "department of defense",
    "department of education",
    "department of energy",
    "department of health and human services",
    "department of homeland security",
    "department of housing and urban development",
    "department of justice",
    "department of labor",
    "department of state",
    "department of the interior",
    "department of the treasury",
    "department of transportation",
    "department of veterans affairs",
    "environmental protection agency",
    "executive office of the president",
    "office of management and budget",
    "office of the director of national intelligence",
    "office of the united states trade representative",
    "central intelligence agency",
    "small business administration",
    "united nations",
    "united states agency for international development",
})

JUDICIAL_ORG_NAMES: frozenset[str] = frozenset({
    "The Judiciary",
    "Supreme Court of the United States",
    "The Supreme Court of the United States",
    "United States Tax Court",
    "Superior Court of the District of Columbia",
})

ARTICLE_III_ORG_NAMES: frozenset[str] = frozenset({
    "The Judiciary",
    "Supreme Court of the United States",
    "The Supreme Court of the United States",
})

# High-volume departments where bare org-only matching across different states in the same Congress
# risks merging distinct nominees (e.g. concurrent ambassadors from different states).
MEGA_DEPARTMENTS: frozenset[str] = frozenset({
    "department of state",
    "department of justice",
    "the judiciary",
    "department of defense",
})

# Curated 1:1 verified alias mappings from Congress.gov nomination organization strings to live
# RefSpec `federal_agencies` slugs (checked against the loaded active slug set at runtime).
AGENCY_EXACT_ALIASES: Mapping[str, str] = {
    "export import bank of the united states": "export-import-bank",
    "office of the director of national intelligence": "national-intelligence-office-of-the-national-director",
    "amtrak board of directors": "national-railroad-passenger-corporation",
    "amtrak": "national-railroad-passenger-corporation",
    "reform board amtrak": "national-railroad-passenger-corporation",
    "barry goldwater scholarship and excellence in education foundation": (
        "barry-m-goldwater-scholarship-and-excellence-in-education-foundation"
    ),
    "morris k udall scholarship and excellence in national environmental policy foundation": (
        "morris-k-udall-and-stewart-l-udall-foundation"
    ),
    "morris k udall scholorship and excellence in national environmental policy foundation": (
        "morris-k-udall-and-stewart-l-udall-foundation"
    ),
    "central intelligence": "central-intelligence-agency",
    "federal mediation and conciliation services": "federal-mediation-and-conciliation-service",
    "bureau of consumer financial protection": "consumer-financial-protection-bureau",
    "federal mine safety and health administration": "mine-safety-and-health-administration",
    "government printing office": "government-publishing-office",
    "veterans affair": "veterans-affairs-department",
    "district of columbia offender supervision defender and courts services agency": (
        "court-services-and-offender-supervision-agency-for-the-district-of-columbia"
    ),
}

_CIRCUIT_COURT_MAP: Mapping[str, str] = {
    "first": "ca1",
    "second": "ca2",
    "third": "ca3",
    "fourth": "ca4",
    "fifth": "ca5",
    "sixth": "ca6",
    "seventh": "ca7",
    "eighth": "ca8",
    "ninth": "ca9",
    "tenth": "ca10",
    "eleventh": "ca11",
    "district of columbia": "cadc",
    "d c": "cadc",
    "federal": "cafc",
}

_SPECIAL_COURT_MAP: Mapping[str, str] = {
    "supreme court of the united states": "scotus",
    "united states court of federal claims": "uscfc",
    "united states court of international trade": "cit",
    "united states court of appeals for veterans claims": "cavc",
    "united states court of appeals for the armed forces": "armfor",
    "united states tax court": "tax",
}

_DISTRICT_DIR_MAP: Mapping[str, str] = {
    "n d": "northern",
    "s d": "southern",
    "e d": "eastern",
    "w d": "western",
    "m d": "middle",
    "c d": "central",
    "d": "",
}

_COURT_STATE_PREFIXES: Mapping[str, str] = {
    "al": "AL", "ak": "AK", "az": "AZ", "ar": "AR", "ca": "CA", "co": "CO", "ct": "CT",
    "de": "DE", "dc": "DC", "fl": "FL", "ga": "GA", "hi": "HI", "id": "ID", "il": "IL",
    "in": "IN", "ia": "IA", "ks": "KS", "ky": "KY", "la": "LA", "me": "ME", "md": "MD",
    "ma": "MA", "mi": "MI", "mn": "MN", "ms": "MS", "mo": "MO", "mt": "MT", "ne": "NE",
    "nv": "NV", "nh": "NH", "nj": "NJ", "nm": "NM", "ny": "NY", "nc": "NC", "nd": "ND",
    "oh": "OH", "ok": "OK", "or": "OR", "pa": "PA", "ri": "RI", "sc": "SC", "sd": "SD",
    "tn": "TN", "tx": "TX", "ut": "UT", "vt": "VT", "va": "VA", "wa": "WA", "wv": "WV",
    "wi": "WI", "wy": "WY", "pr": "PR", "gu": "GU", "vi": "VI", "mp": "MP",
}

# --- Explicit Arrow Output Schemas ----------------------------------------------------------------

PARSED_NOMINATIONS_SCHEMA: pa.Schema = pa.schema([
    pa.field("nomination_id", pa.string(), nullable=False),
    pa.field("congress", pa.int64(), nullable=False),
    pa.field("number", pa.int64(), nullable=False),
    pa.field("part_number", pa.int64(), nullable=True),
    pa.field("received_date", pa.date32(), nullable=True),
    pa.field("latest_action_date", pa.date32(), nullable=True),
    pa.field("is_confirmed", pa.bool_(), nullable=False),
    pa.field("latest_action_text", pa.string(), nullable=True),
    pa.field("organization", pa.string(), nullable=False),
    pa.field("nominee_name_raw", pa.string(), nullable=False),
    pa.field("nominee_name_clean", pa.string(), nullable=False),
    pa.field("normalized_first", pa.string(), nullable=False),
    pa.field("normalized_middle", pa.string(), nullable=False),
    pa.field("normalized_last", pa.string(), nullable=False),
    pa.field("normalized_suffix", pa.string(), nullable=False),
    pa.field("state", pa.string(), nullable=False),
    pa.field("state_abbr", pa.string(), nullable=False),
    pa.field("qualifier", pa.string(), nullable=True),
    pa.field("verb", pa.string(), nullable=False),
    pa.field("role_text", pa.string(), nullable=False),
    pa.field("vice_predecessor_raw", pa.string(), nullable=True),
    pa.field("cluster_anchor_nomination_id", pa.string(), nullable=False),
    pa.field("resolved_target_system", pa.string(), nullable=False),
    pa.field("resolved_target_identifier", pa.string(), nullable=False),
    pa.field("office_object_system", pa.string(), nullable=False),
    pa.field("office_object_identifier", pa.string(), nullable=False),
    pa.field("office_mention_text", pa.string(), nullable=True),
])

NOM_LINK_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("target_system", pa.string(), nullable=False),
    pa.field("target_identifier", pa.string(), nullable=False),
    pa.field("nomination_id", pa.string(), nullable=False),
    pa.field("left_source_system", pa.string(), nullable=False),
    pa.field("left_source_identifier", pa.string(), nullable=False),
    pa.field("right_source_system", pa.string(), nullable=False),
    pa.field("right_source_identifier", pa.string(), nullable=False),
    pa.field("judgement", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("match_tier", pa.string(), nullable=False),
    pa.field("nominee_name", pa.string(), nullable=False),
    pa.field("target_name", pa.string(), nullable=False),
    pa.field("nomination_state", pa.string(), nullable=False),
    pa.field("nomination_org", pa.string(), nullable=False),
    pa.field("nomination_year", pa.int64(), nullable=False),
    pa.field("rationale", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
    pa.field("audience_ruling", pa.string(), nullable=False),
])

EXECUTIVE_OFFICIALS_SCHEMA: pa.Schema = pa.schema([
    pa.field("anchor_system", pa.string(), nullable=False),
    pa.field("anchor_identifier", pa.string(), nullable=False),
    pa.field("source_identifier_raw", pa.string(), nullable=False),
    pa.field("canonical_name", pa.string(), nullable=False),
    pa.field("normalized_person_key", pa.string(), nullable=False),
    pa.field("aliases", pa.list_(pa.string()), nullable=True),
    pa.field("birth_year", pa.int64(), nullable=True),
    pa.field("primary_role", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
    pa.field("audience_ruling", pa.string(), nullable=False),
    pa.field("nomination_count", pa.int64(), nullable=False),
    pa.field("confirmed_count", pa.int64(), nullable=False),
    pa.field("min_congress", pa.int64(), nullable=False),
    pa.field("max_congress", pa.int64(), nullable=False),
    pa.field("states", pa.string(), nullable=False),
    pa.field("organizations", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
])

APPOINTED_TO_EDGES_SCHEMA: pa.Schema = pa.schema([
    pa.field("relationship_id", pa.string(), nullable=False),
    pa.field("relationship_key", pa.string(), nullable=False),
    pa.field("relationship_type", pa.string(), nullable=False),
    pa.field("subject_kind", pa.string(), nullable=False),
    pa.field("subject_system", pa.string(), nullable=False),
    pa.field("subject_identifier", pa.string(), nullable=False),
    pa.field("object_kind", pa.string(), nullable=False),
    pa.field("object_system", pa.string(), nullable=False),
    pa.field("object_identifier", pa.string(), nullable=False),
    pa.field("valid_from", pa.date32(), nullable=False),
    pa.field("valid_through", pa.date32(), nullable=True),
    pa.field("validity_basis", pa.string(), nullable=False),
    pa.field("first_observed_on", pa.date32(), nullable=True),
    pa.field("last_observed_on", pa.date32(), nullable=True),
    pa.field("observation_count", pa.int64(), nullable=False),
    pa.field("role_detail", pa.string(), nullable=True),
    pa.field("asserted_by", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("evidence_locator", pa.string(), nullable=False),
    pa.field("assertion_basis", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
])

APPOINTED_TO_EDGES_WITH_SHA_SCHEMA: pa.Schema = APPOINTED_TO_EDGES_SCHEMA.append(
    pa.field("source_sha256", pa.string(), nullable=False)
)

APPOINTED_TO_MENTIONS_SCHEMA: pa.Schema = pa.schema([
    pa.field("mention_system", pa.string(), nullable=False),
    pa.field("mention_identifier", pa.string(), nullable=False),
    pa.field("mention_family", pa.string(), nullable=False),
    pa.field("mention_text", pa.string(), nullable=False),
    pa.field("normalized_text", pa.string(), nullable=False),
    pa.field("rule_version", pa.string(), nullable=False),
    pa.field("edge_count", pa.int64(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
])

APPOINTED_TO_MENTIONS_WITH_SHA_SCHEMA: pa.Schema = APPOINTED_TO_MENTIONS_SCHEMA.append(
    pa.field("source_sha256", pa.string(), nullable=False)
)

HELD_CANDIDATES_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("category", pa.string(), nullable=False),
    pa.field("ruling", pa.string(), nullable=True),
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

EXTRA_IDENTIFIERS_SCHEMA: pa.Schema = pa.schema([
    pa.field("anchor_system", pa.string(), nullable=False),
    pa.field("anchor_identifier", pa.string(), nullable=False),
    pa.field("source_system", pa.string(), nullable=False),
    pa.field("source_identifier", pa.string(), nullable=False),
])


# --- Data Structures ------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ParsedNominationDescription:
    """Structured parse of one single-named civilian Senate nomination description."""

    nominee_name_raw: str
    nominee_name_clean: str
    state: str
    state_abbr: str
    qualifier: str | None
    verb: str
    role_text: str
    role_core: str
    vice_predecessor_raw: str | None
    normalized: sdp.NormalizedPersonName


@dataclass(frozen=True, slots=True)
class NominationsBundle:
    """Verified NOMINATIONS acquisition bundle loaded from ``Pins`` or a local bundle directory."""

    parsed_nominations: pa.Table
    nom_intra_links: pa.Table
    nom_fjc_links: pa.Table
    nom_bio_links: pa.Table
    nom_non_a3_links: pa.Table
    executive_officials: pa.Table
    appointed_to_edges: pa.Table
    appointed_to_mentions: pa.Table
    held_candidates: pa.Table
    sources: frozenset[str]
    source_sha_by_table: Mapping[str, str]
    source_name_by_table: Mapping[str, str]
    fetched_at: datetime


@dataclass(slots=True)
class NominationsLanding:
    """Integrator-ready records for ``landing.py`` and ``_seed_data.py`` (``BulkRows``).

    - ``fjc_identifiers`` / ``fjc_judgements``: attach ``senate_nomination`` onto existing ``fjc``
      entities (resolve live anchor via ``idx.entity_of("person", (row["target_system"], row["target_identifier"]))``
      because former Members of Congress who became judges are anchored on ``bioguide``).
    - ``bio_identifiers`` / ``bio_judgements``: attach ``senate_nomination`` onto existing ``bioguide`` entities.
    - ``non_a3_identifiers`` / ``non_a3_judgements``: attach ``senate_nomination`` onto existing
      ``courtlistener_person`` non-Article-III federal judges.
    - ``exec_candidates`` / ``exec_extra_identifiers`` / ``exec_people_landing``: net-new
      ``executive_official`` entities (``publishable``, anchored on earliest ``senate_nomination``)
      with ALL secondary ``senate_nomination`` IDs attached via ``land_people_bulk``.
    - ``intra_judgements``: ``senate_nomination ~ senate_nomination`` positive judgements for
      multi-nomination newly minted ``executive_official`` clusters.
    - ``bridge_claims`` & ``exec_claims``: L1 ``source/bundle-identifier-claims`` covering EVERY
      attached and minted ``senate_nomination`` identifier.
    - ``appointed_to_edges`` & ``appointed_to_mentions``: confirmed-only ``appointed_to``
      relationships and ``org_mention`` rows ready to concatenate into ``BulkRows``.
    - ``held_queue`` & ``held_decided``: ``linked/review-queue`` rows strictly for
      ``bundle.held_candidates`` plus landing-time witness/spine holds.
    """

    fjc_identifiers: list[dict[str, Any]] = field(default_factory=list)
    fjc_judgements: list[dict[str, Any]] = field(default_factory=list)
    bio_identifiers: list[dict[str, Any]] = field(default_factory=list)
    bio_judgements: list[dict[str, Any]] = field(default_factory=list)
    non_a3_identifiers: list[dict[str, Any]] = field(default_factory=list)
    non_a3_judgements: list[dict[str, Any]] = field(default_factory=list)
    exec_candidates: pa.Table = field(default_factory=lambda: _empty_table(EXECUTIVE_OFFICIALS_SCHEMA))
    exec_extra_identifiers: pa.Table = field(default_factory=lambda: _empty_table(EXTRA_IDENTIFIERS_SCHEMA))
    exec_people_landing: PeopleLanding = field(default_factory=empty_people_landing)
    intra_judgements: list[dict[str, Any]] = field(default_factory=list)
    bridge_claims: list[dict[str, Any]] = field(default_factory=list)
    exec_claims: pa.Table = field(default_factory=lambda: _empty_table(BUNDLE_CLAIMS_SCHEMA))
    appointed_to_edges: pa.Table = field(default_factory=lambda: _empty_table(APPOINTED_TO_EDGES_WITH_SHA_SCHEMA))
    appointed_to_mentions: pa.Table = field(default_factory=lambda: _empty_table(APPOINTED_TO_MENTIONS_WITH_SHA_SCHEMA))
    held_queue: list[dict[str, Any]] = field(default_factory=list)
    held_decided: dict[str, str] = field(default_factory=dict)
    sources: frozenset[str] = frozenset()
    stats: Counter[str] = field(default_factory=Counter)


# --- Low-Level Helpers ----------------------------------------------------------------------------


def _empty_table(schema: pa.Schema) -> pa.Table:
    return pa.table([pa.array([], type=f.type) for f in schema], schema=schema)


def _table_from_rows(rows: Sequence[Mapping[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return _empty_table(schema)
    columns = {
        field_spec.name: pa.array([row.get(field_spec.name) for row in rows], type=field_spec.type)
        for field_spec in schema
    }
    for field_spec in schema:
        if not field_spec.nullable and columns[field_spec.name].null_count > 0:
            raise ValueError(
                f"Non-nullable column {field_spec.name!r} has {columns[field_spec.name].null_count} nulls"
            )
    return pa.table(columns, schema=schema)


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _clean_str(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _parse_iso_date(raw: Any) -> date | None:
    if isinstance(raw, date) and not isinstance(raw, datetime):
        return raw
    if isinstance(raw, datetime):
        return raw.date()
    text = _clean_str(raw)
    if not text:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _parse_iso_timestamp(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(UTC)


def _norm_alnum(text: str | None) -> str:
    s = (text or "").lower().strip().replace("&", " and ")
    return re.sub(r"[^a-z0-9]+", " ", s).strip()


def _norm_state_name(state: str | None) -> str:
    n = _norm_alnum(state)
    return re.sub(r"^(?:commonwealth of |united states )", "", n).strip()


def _middle_compatible(m1: str, m2: str) -> bool:
    """Return True when two normalized middle-name strings are compatible.

    Uses ``spicy_docs_persons.middle_names_conflict`` and allows a single-letter initial to match
    any hyphen- or space-separated component of a compound middle name.
    """
    if not sdp.middle_names_conflict(m1, m2):
        return True
    p1 = [p for p in re.split(r"[\s-]+", m1) if p]
    p2 = [p for p in re.split(r"[\s-]+", m2) if p]
    if len(p1) == 1 and len(p1[0]) == 1 and any(x.startswith(p1[0]) for x in p2):
        return True
    if len(p2) == 1 and len(p2[0]) == 1 and any(x.startswith(p2[0]) for x in p1):
        return True
    return False


def _edit_distance_le_1(a: str, b: str) -> bool:
    """Return True when Levenshtein edit distance between ``a`` and ``b`` is at most 1."""
    if a == b:
        return True
    if abs(len(a) - len(b)) > 1:
        return False
    if len(a) == len(b):
        return sum(1 for x, y in zip(a, b, strict=True) if x != y) <= 1
    short, long = (a, b) if len(a) < len(b) else (b, a)
    i = j = diffs = 0
    while i < len(short) and j < len(long):
        if short[i] == long[j]:
            i += 1
            j += 1
        else:
            diffs += 1
            if diffs > 1:
                return False
            j += 1
    return True


# --- Public Pure Parsing & Validation Helpers -----------------------------------------------------


def validate_senate_nomination_id(raw: str) -> tuple[str | None, str | None]:
    """Validate a ``senate_nomination`` ID via ``refspec.spicyentities.SenateNominationIdKey``."""
    try:
        return SenateNominationIdKey.parse(raw).canonical_id, None
    except KeyErrorDiagnostic as exc:
        return None, str(exc)


def nomination_sort_key(nomination_id: str) -> tuple[int, int, int]:
    """Deterministic chronological anchor sort key ``(congress, number, part_number or 0)``."""
    key = SenateNominationIdKey.parse(nomination_id)
    return (key.congress, key.number, key.part_number or 0)


def is_confirmed_nomination(latest_action_text: str | None) -> bool:
    """Return True strictly when ``latest_action_text`` states explicit Senate confirmation."""
    text = _clean_str(latest_action_text)
    if not text:
        return False
    return CONFIRM_RE.match(text) is not None


def _extract_role_core(role_text: str) -> str:
    core = re.sub(
        r"\s+for\s+(?:a|the)\s+(?:remainder\s+of\s+the\s+|unexpired\s+)?term\b.*$",
        "",
        role_text,
        flags=re.IGNORECASE,
    ).strip()
    core = re.sub(r"\s*\((?:New Position|Reappointment)\)\s*$", "", core, flags=re.IGNORECASE).strip()
    return _norm_alnum(core)


def parse_nomination_description(description: str) -> ParsedNominationDescription | None:
    """Parse one single-named civilian Senate nomination description into structured fields.

    Returns ``None`` for empty strings, bulk-header descriptions (``The following-named ...``), or
    unparseable text. Raises ``ValueError`` if a matched nominee fails person-name invariants.
    """
    desc = " ".join((description or "").split())
    if not desc or BULK_HEADER_RE.match(desc):
        return None

    match = NOM_WITH_STATE_RE.match(desc)
    if match is not None:
        state_raw = match.group("state").strip()
        state_norm = _norm_state_name(state_raw)
        state_abbr = STATE_ABBR.get(state_norm, "")
    else:
        match = NOM_NO_STATE_RE.match(desc)
        if match is None:
            return None
        state_raw = ""
        state_abbr = ""

    name_raw = match.group("name").strip()
    qualifier = (match.group("qualifier") or "").strip() or None
    verb = " ".join(match.group("verb").split())
    rest = match.group("rest").strip().rstrip(".")

    # Strip military rank prefixes and trailing military-branch / retired tags without losing suffixes.
    name_clean = MIL_BRANCH_SUFFIX_RE.sub("", MIL_RANK_PREFIX_RE.sub("", name_raw)).strip().rstrip(",").strip()
    norm = sdp.normalize_person_name(name_clean)

    vice_match = VICE_RE.search(rest)
    if vice_match is not None:
        vice_raw = vice_match.group("vice").strip().rstrip(".")
        role_body = rest[: vice_match.start()].strip().rstrip(",.;").strip()
    else:
        vice_raw = None
        role_body = rest

    if verb.lower().startswith("as "):
        role_text = f"{verb[3:].strip()} {role_body}".strip()
    elif verb.lower().startswith("for the "):
        role_text = f"{verb} {role_body}".strip()
    elif verb.lower().startswith("for appointment"):
        role_text = f"{verb} {role_body}".strip()
    else:
        role_text = role_body

    return ParsedNominationDescription(
        nominee_name_raw=name_raw,
        nominee_name_clean=name_clean,
        state=state_raw,
        state_abbr=state_abbr,
        qualifier=qualifier,
        verb=verb,
        role_text=role_text,
        role_core=_extract_role_core(role_text),
        vice_predecessor_raw=vice_raw,
        normalized=norm,
    )


# --- Office / Agency / Court Resolution -----------------------------------------------------------


def _org_key_variants(name: str) -> list[str]:
    n = _norm_alnum(name)
    out = [n]
    m = re.match(r"^department of (?:the )?(.+)$", n)
    if m:
        out.append(f"{m.group(1)} department")
    m2 = re.match(r"^(.+) department$", n)
    if m2:
        out.append(f"department of {m2.group(1)}")
        out.append(f"department of the {m2.group(1)}")
    for pref in ("united states ", "u s ", "the "):
        if n.startswith(pref):
            out.append(n[len(pref) :])
    m3 = re.match(r"^office of (?:the )?(.+)$", n)
    if m3:
        out.append(f"{m3.group(1)} office")
    m4 = re.match(r"^(.+) office$", n)
    if m4:
        out.append(f"office of {m4.group(1)}")
        out.append(f"office of the {m4.group(1)}")
    return list(dict.fromkeys(k for k in out if k))


@dataclass(frozen=True, slots=True)
class OfficeResolver:
    """Deterministic resolver mapping nomination ``(organization, role_text)`` to federal agencies/courts."""

    valid_agencies: frozenset[str]
    agency_index: Mapping[str, frozenset[str]]
    valid_courts: frozenset[str]
    district_court_map: Mapping[tuple[str, str], str]
    court_state_map: Mapping[str, str]

    def resolve_court(self, organization: str, role_text: str) -> str | None:
        org_n = _norm_alnum(organization)
        role_n = _norm_alnum(role_text)
        for phrase, cid in _SPECIAL_COURT_MAP.items():
            if (phrase in org_n or phrase in role_n) and cid in self.valid_courts:
                return cid

        mc = re.search(
            r"(?:circuit judge|court of appeals)\s+(?:for\s+the\s+|of\s+the\s+)?"
            r"(first|second|third|fourth|fifth|sixth|seventh|eighth|ninth|tenth|eleventh|"
            r"district of columbia|federal)\s+circuit",
            role_n,
        )
        if mc:
            cid = _CIRCUIT_COURT_MAP.get(mc.group(1))
            if cid and cid in self.valid_courts:
                return cid

        # Multi-district judgeships span multiple courts -> leave as org_mention rather than picking one.
        if re.search(
            r"\b(?:northern|southern|eastern|western|middle|central)\b.+\band\b.+\bdistricts\s+of\b",
            role_n,
        ):
            return None

        # District of Columbia has only one "district of" phrase ("United States District Judge for the District of Columbia").
        if re.search(r"district\s+judge\s+(?:for|of)\s+(?:the\s+)?district\s+of\s+columbia\b", role_n):
            if "dcd" in self.valid_courts:
                return "dcd"

        md = re.search(
            r"(?:district\s+judge|district\s+court)\s+(?:for|of)\s+(?:the\s+)?"
            r"(?:(northern|southern|eastern|western|middle|central)\s+)?district\s+of\s+(?:the\s+)?"
            r"([a-z ]+?)(?:\s+(?:vice|for|to|during)\b|$)",
            role_n,
        )
        if md:
            d_word = md.group(1) or ""
            tail = md.group(2).strip()
            for st_name in sorted(STATE_ABBR, key=len, reverse=True):
                if tail == st_name or tail.startswith(st_name + " "):
                    cid = self.district_court_map.get((d_word, st_name))
                    if cid and cid in self.valid_courts:
                        return cid

        mt = re.search(
            r"district\s+court\s+(?:of|for)\s+(?:the\s+)?(guam|virgin islands|northern mariana islands)",
            role_n,
        )
        if mt:
            cid = self.district_court_map.get(("", mt.group(1)))
            if cid and cid in self.valid_courts:
                return cid
        return None

    def resolve(self, organization: str, role_text: str) -> tuple[str, str, str | None]:
        """Resolve ``(organization, role_text)`` to ``(object_system, object_identifier, mention_text_or_None)``."""
        cid = self.resolve_court(organization, role_text)
        if cid is not None:
            return "courtlistener_court", cid, None

        if organization == "The Judiciary":
            mention_text = _extract_judicial_mention_label(role_text) or organization
            norm_m = normalize_name(mention_text) or _norm_alnum(mention_text)
            return "org_mention", mention_identifier(APPOINTED_TO_MENTION_FAMILY, norm_m), mention_text

        org_n = _norm_alnum(organization)
        if org_n in AGENCY_EXACT_ALIASES:
            target = AGENCY_EXACT_ALIASES[org_n]
            if target in self.valid_agencies:
                return "federal_agencies", target, None

        hits: set[str] = set()
        for key in _org_key_variants(organization):
            hits |= self.agency_index.get(key, frozenset())
        if len(hits) == 1:
            return "federal_agencies", next(iter(hits)), None

        mention_text = organization or _extract_judicial_mention_label(role_text) or "Unknown Federal Office"
        norm_m = normalize_name(mention_text) or _norm_alnum(mention_text)
        return "org_mention", mention_identifier(APPOINTED_TO_MENTION_FAMILY, norm_m), mention_text


def _extract_judicial_mention_label(role_text: str) -> str:
    """Extract the specific court name for an unresolved judicial nomination ``org_mention``."""
    text = role_text.strip()
    m = re.search(
        r"\b(?:Associate\s+Judge|Chief\s+Judge|Judge)\s+(?:of|for)\s+(?:the\s+)?(.+?)"
        r"(?:\s+for\s+(?:a|the)\s+(?:remainder\s+of\s+the\s+)?term\b|\s*\(|$)",
        text,
        re.IGNORECASE,
    )
    if m:
        return m.group(1).strip().rstrip(",.")
    m2 = re.search(
        r"\bUnited\s+States\s+(?:District|Circuit)\s+Judge\s+for\s+(?:the\s+)?(.+?)"
        r"(?:\s+for\s+(?:a|the)\s+term\b|\s*\(|$)",
        text,
        re.IGNORECASE,
    )
    if m2:
        return f"United States District Court for the {m2.group(1).strip().rstrip(',.')}"
    return text


def build_office_resolver(
    *,
    agency_rows: Sequence[Mapping[str, Any]] | None = None,
    courts_rows: Sequence[Mapping[str, Any]] | None = None,
    courts_path: Path | None = None,
) -> OfficeResolver:
    """Build a deterministic ``OfficeResolver`` from RefSpec ``AgencyView`` and ``GOV-B`` court entities."""
    if agency_rows is None:
        view = load_agency_view()
        raw_agencies = view.rows
        events = view.events
    else:
        raw_agencies = agency_rows
        events = ()

    # Identify end-dated/renamed agency slugs so historical names resolve to the active current slug
    # (preventing end-dated slugs like `postal-rate-commission` from failing `guard:relationship-audience`).
    by_iri: dict[str, dict[str, Any]] = {}
    for row in raw_agencies:
        iri = _clean_str(row.get("resource_iri"))
        if iri:
            by_iri[iri] = dict(row)

    renamed_to: dict[str, str] = {}
    retired_slugs: set[str] = set()
    for ev in events:
        originals = [
            by_iri[iri]["slug"]
            for iri in (ev.get("originals") or ev.get("predecessors") or ())
            if iri in by_iri
        ]
        result_iri = _clean_str(ev.get("result"))
        succs = [
            by_iri[iri]["slug"]
            for iri in ([result_iri] if result_iri else (ev.get("successors") or ()))
            if iri in by_iri
        ]
        if len(originals) == 1 and len(succs) == 1 and originals[0] != succs[0]:
            renamed_to[originals[0]] = succs[0]
            retired_slugs.add(originals[0])
        elif originals and not succs:
            retired_slugs.update(originals)

    # Also inspect `current_successors` for any 1:1 successor when the row has no active standalone presence.
    for row in raw_agencies:
        slug = _clean_str(row.get("slug"))
        succs = [by_iri[iri]["slug"] for iri in (row.get("current_successors") or ()) if iri in by_iri]
        if len(succs) == 1 and succs[0] != slug and slug in retired_slugs:
            renamed_to[slug] = succs[0]

    def _active_slug(slug: str) -> str | None:
        cur = slug
        seen: set[str] = set()
        while cur in renamed_to and cur not in seen:
            seen.add(cur)
            cur = renamed_to[cur]
        if cur in retired_slugs:
            return None
        return cur

    valid_agencies: set[str] = set()
    ag_idx: dict[str, set[str]] = defaultdict(set)
    for row in raw_agencies:
        slug = _clean_str(row.get("slug"))
        if not slug:
            continue
        target = _active_slug(slug)
        if target is None:
            continue
        valid_agencies.add(target)
        for txt in (slug.replace("-", " "), _clean_str(row.get("name"))):
            if txt:
                for key in _org_key_variants(txt):
                    ag_idx[key].add(target)

    # Load CourtListener courts from `courts_rows` or `GOV-B/bundle/courts/court_entities.parquet`.
    if courts_rows is None:
        if courts_path is not None and courts_path.is_file():
            courts_list = pq.read_table(courts_path).to_pylist()
        else:
            courts_list = []
    else:
        courts_list = [dict(r) for r in courts_rows]

    valid_courts: set[str] = set()
    district_map: dict[tuple[str, str], str] = {}
    court_state_map: dict[str, str] = {}
    for row in courts_list:
        cid = _clean_str(row.get("id") or row.get("court_id") or row.get("source_identifier"))
        cname = _clean_str(row.get("full_name") or row.get("canonical_name"))
        in_use = _clean_str(row.get("in_use") or "t").lower()
        status = _clean_str(row.get("status") or ("active" if in_use in ("t", "true", "1", "") else "inactive")).lower()
        if not cid:
            continue
        valid_courts.add(cid)
        low = cname.lower()
        m = re.fullmatch(r"district court,\s*(?:([nsewmc]\.d\.|d\.)\s+)?(.+)", low)
        if m and status == "active":
            d_raw = re.sub(r"[^a-z]+", " ", (m.group(1) or "d")).strip()
            st_name = re.sub(r"[^a-z ]+", "", m.group(2)).strip()
            if st_name in STATE_ABBR and d_raw in _DISTRICT_DIR_MAP:
                district_map[(_DISTRICT_DIR_MAP[d_raw], st_name)] = cid
                court_state_map[cid] = STATE_ABBR[st_name]
        # Also map bankruptcy / district state prefixes (e.g. `flmd` -> `FL`, `cacd` -> `CA`, `nysd` -> `NY`).
        if cid not in court_state_map and len(cid) >= 3 and cid[:2] in _COURT_STATE_PREFIXES:
            if cid.endswith(("d", "b")) and cid not in ("uscfc", "armfor", "cavc", "scotus", "tax", "cit"):
                court_state_map[cid] = _COURT_STATE_PREFIXES[cid[:2]]

    return OfficeResolver(
        valid_agencies=frozenset(valid_agencies),
        agency_index={k: frozenset(v) for k, v in ag_idx.items()},
        valid_courts=frozenset(valid_courts),
        district_court_map=district_map,
        court_state_map=court_state_map,
    )


# --- Acquisition Fetch & Pin Verification ---------------------------------------------------------


def fetch_pinned_parquet(
    raw_dir: Path,
    *,
    pin: UpstreamPin = NOMINATIONS_UPSTREAM_PIN,
    user_agent: str = USER_AGENT,
    force: bool = False,
) -> dict[str, Any]:
    """Download and SHA-256-verify the pinned upstream ``nominations.parquet`` into ``raw_dir``."""
    raw_dir.mkdir(parents=True, exist_ok=True)
    target = raw_dir / pin.filename
    if not force and target.is_file():
        existing_size = target.stat().st_size
        existing_sha = sha256_file(target)
        if existing_size == pin.byte_size and existing_sha == pin.sha256:
            return {
                "path": f"raw/{pin.filename}",
                "family": pin.family,
                "url": pin.url,
                "sha256": existing_sha,
                "bytes": existing_size,
                "fetched_at": utc_now_iso(),
                "user_agent": user_agent,
                "cache_hit": True,
            }

    status, _headers, body = http_get_bytes(pin.url, user_agent=user_agent, timeout=120)
    if status != 200:
        raise RuntimeError(f"GET {pin.url} returned HTTP {status} (expected 200)")
    got_sha = sha256_bytes(body)
    if len(body) != pin.byte_size or got_sha != pin.sha256:
        raise ValueError(
            f"Pinned upstream mismatch for {pin.filename}: "
            f"got {len(body)} B / {got_sha}, expected {pin.byte_size} B / {pin.sha256}"
        )
    atomic_write_bytes(target, body)
    return {
        "path": f"raw/{pin.filename}",
        "family": pin.family,
        "url": pin.url,
        "sha256": got_sha,
        "bytes": len(body),
        "fetched_at": utc_now_iso(),
        "user_agent": user_agent,
        "cache_hit": False,
    }


def verify_raw_pin(raw_dir: Path, *, pin: UpstreamPin = NOMINATIONS_UPSTREAM_PIN) -> None:
    """Verify ``raw_dir / pin.filename`` against its pinned byte size and SHA-256."""
    target = raw_dir / pin.filename
    if not target.is_file():
        raise ValueError(f"Pinned upstream Parquet verification failed: missing {pin.filename}")
    size = target.stat().st_size
    digest = sha256_file(target)
    if size != pin.byte_size:
        raise ValueError(
            f"Pinned upstream Parquet verification failed: {pin.filename} size {size} != expected {pin.byte_size}"
        )
    if digest != pin.sha256:
        raise ValueError(
            f"Pinned upstream Parquet verification failed: {pin.filename} sha256 {digest} != expected {pin.sha256}"
        )


# --- Reference Loaders for Spine Overlap Linking --------------------------------------------------


def _extract_fjc_court_states(court_names: Iterable[str]) -> set[str]:
    states: set[str] = set()
    for cname in court_names:
        low = _norm_alnum(cname)
        for st_name, abbr in STATE_ABBR.items():
            if re.search(rf"\b{re.escape(st_name)}\b", low):
                states.add(abbr)
    return states


def _load_fjc_reference(
    fjc_dir: Path | None,
    *,
    p3_identifiers_path: Path | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Load live-spine FJC judges + appointment nomination/confirmation dates.

    When ``p3_identifiers_path`` (``P3/bundle/entity_identifiers.parquet``) is supplied, restricts
    FJC targets strictly to the live FJC NIDs present in the spine AND includes P3-only FJC judges
    (e.g. Court of Federal Claims judges absent from ``CL-SCDB/raw/fjc_judges.parquet``) so every
    emitted ``fjc`` link resolves cleanly to an active spine entity.
    """
    if fjc_dir is None and (p3_identifiers_path is None or not p3_identifiers_path.is_file()):
        return {}

    p3_fjc_labels: dict[str, str] | None = None
    if p3_identifiers_path is not None and p3_identifiers_path.is_file():
        con_p3 = duckdb.connect(":memory:")
        try:
            p3_rows = con_p3.execute(f"""
SELECT
  trim(CAST(source_identifier AS VARCHAR)) AS nid,
  MIN(trim(COALESCE(CAST(label_en AS VARCHAR), ''))) AS label_en
FROM read_parquet({_sql_literal(str(p3_identifiers_path))})
WHERE CAST(source_system AS VARCHAR) = 'fjc'
  AND trim(CAST(source_identifier AS VARCHAR)) NOT LIKE '999999%'
GROUP BY 1
ORDER BY 1
""").fetchall()
            p3_fjc_labels = {str(nid): str(label) for nid, label in p3_rows if nid}
        finally:
            con_p3.close()

    by_last: dict[str, list[dict[str, Any]]] = defaultdict(list)
    loaded_nids: set[str] = set()

    if fjc_dir is not None:
        judges_p = fjc_dir / "fjc_judges.parquet"
        appts_p = fjc_dir / "fjc_appointments.parquet"
        courts_p = fjc_dir / "fjc_courts.parquet"
        if judges_p.is_file() and appts_p.is_file() and courts_p.is_file():
            con = duckdb.connect(":memory:")
            try:
                rows = con.execute(f"""
SELECT
  trim(CAST(fj.nid AS VARCHAR)) AS nid,
  trim(COALESCE(CAST(fj.first_name AS VARCHAR), '')) AS fn,
  trim(COALESCE(CAST(fj.middle_name_raw AS VARCHAR), '')) AS mn,
  trim(COALESCE(CAST(fj.last_name AS VARCHAR), '')) AS ln,
  trim(COALESCE(CAST(fj.suffix_raw AS VARCHAR), '')) AS suf,
  TRY_CAST(trim(CAST(fj.birth_year_raw AS VARCHAR)) AS BIGINT) AS birth_year,
  TRY_CAST(trim(CAST(fj.death_year_raw AS VARCHAR)) AS BIGINT) AS death_year,
  list(DISTINCT CAST(fa.nomination_date AS VARCHAR)) FILTER (WHERE fa.nomination_date IS NOT NULL) AS nom_dates,
  list(DISTINCT CAST(fa.confirmation_date AS VARCHAR)) FILTER (WHERE fa.confirmation_date IS NOT NULL) AS conf_dates,
  list(DISTINCT YEAR(COALESCE(fa.nomination_date, fa.recess_appointment_date, fa.commission_date)))
    FILTER (WHERE COALESCE(fa.nomination_date, fa.recess_appointment_date, fa.commission_date) IS NOT NULL) AS appt_years,
  list(DISTINCT CAST(fc.court_name_raw AS VARCHAR)) FILTER (WHERE fc.court_name_raw IS NOT NULL) AS courts
FROM read_parquet({_sql_literal(str(judges_p))}) fj
LEFT JOIN read_parquet({_sql_literal(str(appts_p))}) fa
  ON trim(CAST(fj.nid AS VARCHAR)) = trim(CAST(fa.nid AS VARCHAR))
LEFT JOIN read_parquet({_sql_literal(str(courts_p))}) fc
  ON CAST(fa.court_label_id AS VARCHAR) = CAST(fc.court_label_id AS VARCHAR)
GROUP BY 1, 2, 3, 4, 5, 6, 7
ORDER BY 1
""").fetchall()
            finally:
                con.close()

            for nid, fn, mn, ln, suf, by, dy, nom_dates, conf_dates, appt_years, courts in rows:
                if not nid or nid.startswith("999999"):
                    continue
                if p3_fjc_labels is not None and nid not in p3_fjc_labels:
                    continue
                norm = sdp.normalize_structured_person_name(first_name=fn, middle_name=mn, last_name=ln, suffix=suf)
                if not norm.last:
                    continue
                loaded_nids.add(nid)
                court_list = list(courts or ())
                by_last[norm.last].append({
                    "nid": nid,
                    "display": " ".join(p for p in (fn, mn, ln, suf) if p),
                    "norm": norm,
                    "birth_year": int(by) if by is not None else None,
                    "death_year": int(dy) if dy is not None else None,
                    "nom_dates": frozenset(str(d)[:10] for d in (nom_dates or ()) if d),
                    "conf_dates": frozenset(str(d)[:10] for d in (conf_dates or ()) if d),
                    "appt_years": frozenset(int(y) for y in (appt_years or ()) if y is not None),
                    "courts": tuple(sorted(set(court_list))),
                    "court_states": frozenset(_extract_fjc_court_states(court_list)),
                    "is_p3_only": False,
                })

    # Include P3-only FJC judges (e.g. Court of Federal Claims judges in P3 absent from CL-SCDB raw FJC).
    if p3_fjc_labels is not None:
        for nid, label in sorted(p3_fjc_labels.items()):
            if nid in loaded_nids or not label or label.lower().startswith("fjc judge "):
                continue
            norm = sdp.normalize_person_name(label)
            if not norm.first or not norm.last or norm.is_non_person:
                continue
            by_last[norm.last].append({
                "nid": nid,
                "display": label,
                "norm": norm,
                "birth_year": None,
                "death_year": None,
                "nom_dates": frozenset(),
                "conf_dates": frozenset(),
                "appt_years": frozenset(),
                "courts": (),
                "court_states": frozenset(),
                "is_p3_only": True,
            })

    return by_last


def _load_bioguide_reference(p1_people_path: Path | None) -> dict[str, list[dict[str, Any]]]:
    """Load Bioguide legislators with birth year, term span, party, and state from ``P1/bundle/people.parquet``."""
    if p1_people_path is None or not p1_people_path.is_file():
        return {}

    schema_names = set(pq.read_schema(p1_people_path).names)
    party_expr = "CAST(latest_term_party AS VARCHAR)" if "latest_term_party" in schema_names else "CAST(NULL AS VARCHAR)"

    con = duckdb.connect(":memory:")
    try:
        rows = con.execute(f"""
SELECT
  trim(CAST(source_identifier AS VARCHAR)) AS bioguide_id,
  CAST(name_first AS VARCHAR) AS name_first,
  CAST(name_middle AS VARCHAR) AS name_middle,
  CAST(name_last AS VARCHAR) AS name_last,
  CAST(name_suffix AS VARCHAR) AS name_suffix,
  CAST(name_nickname AS VARCHAR) AS name_nickname,
  CAST(name_official_full AS VARCHAR) AS name_official_full,
  TRY_CAST(LEFT(CAST(birth_date AS VARCHAR), 4) AS BIGINT) AS birth_year,
  TRY_CAST(LEFT(CAST(first_term_start AS VARCHAR), 4) AS BIGINT) AS first_term_year,
  TRY_CAST(LEFT(CAST(latest_term_end AS VARCHAR), 4) AS BIGINT) AS last_term_year,
  CAST(latest_term_state AS VARCHAR) AS latest_term_state,
  {party_expr} AS latest_term_party
FROM read_parquet({_sql_literal(str(p1_people_path))})
WHERE trim(CAST(source_identifier AS VARCHAR)) NOT LIKE 'X999%'
ORDER BY 1
""").fetchall()
    finally:
        con.close()

    by_last: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for bio, fn, mn, ln, suf, nick, full, by, fyr, lyr, st, party in rows:
        if not bio:
            continue
        effective_mn = mn
        if not _clean_str(effective_mn) and _clean_str(full):
            full_norm = sdp.normalize_person_name(_clean_str(full))
            if full_norm.middle:
                effective_mn = full_norm.middle
        norm = sdp.normalize_structured_person_name(first_name=fn, middle_name=effective_mn, last_name=ln, suffix=suf)
        if not norm.last:
            continue
        display = _clean_str(full) or " ".join(p for p in (_clean_str(fn), _clean_str(mn), _clean_str(ln), _clean_str(suf)) if p)
        by_last[norm.last].append({
            "bioguide_id": bio,
            "display": display,
            "norm": norm,
            "nickname": _clean_str(nick).lower(),
            "birth_year": int(by) if by is not None else None,
            "first_term_year": int(fyr) if fyr is not None else None,
            "last_term_year": int(lyr) if lyr is not None else None,
            "state_abbr": _clean_str(st).upper(),
            "party": _clean_str(party),
        })
    return by_last


def _load_non_a3_reference(non_a3_path: Path | None) -> dict[str, list[dict[str, Any]]]:
    """Load non-Article-III federal judges from ``CL-SCDB/out/non_a3_people.parquet``."""
    if non_a3_path is None or not non_a3_path.is_file():
        return {}

    tbl = pq.read_table(
        non_a3_path,
        columns=[
            "anchor_identifier",
            "canonical_name",
            "birth_year",
            "min_start_year",
            "qualifying_courts",
            "judicial_bucket",
        ],
    )
    by_last: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in tbl.to_pylist():
        cl_id = _clean_str(row.get("anchor_identifier"))
        cname = _clean_str(row.get("canonical_name"))
        if not cl_id or not cname:
            continue
        norm = sdp.normalize_person_name(cname)
        if not norm.last:
            continue
        courts = frozenset(c.strip() for c in _clean_str(row.get("qualifying_courts")).split(",") if c.strip())
        court_states = frozenset(
            _COURT_STATE_PREFIXES[c[:2]]
            for c in courts
            if len(c) >= 3 and c[:2] in _COURT_STATE_PREFIXES and c.endswith(("d", "b"))
            and c not in ("uscfc", "armfor", "cavc", "scotus", "tax", "cit")
        )
        by_last[norm.last].append({
            "cl_id": cl_id,
            "display": cname,
            "norm": norm,
            "birth_year": int(row["birth_year"]) if row.get("birth_year") is not None else None,
            "min_start_year": int(row["min_start_year"]) if row.get("min_start_year") is not None else None,
            "courts": courts,
            "court_states": court_states,
            "bucket": _clean_str(row.get("judicial_bucket")),
        })
    return by_last


def _load_witness_reference(
    *,
    witness_people: Sequence[Mapping[str, Any]] | None = None,
    wit_decisions_path: Path | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Load ``lda_lobbyist`` hearing witness names for conservative overlap holding (never auto-merged)."""
    raw_items: list[tuple[str, str]] = []
    if witness_people is not None:
        for row in witness_people:
            lid = _clean_str(row.get("lda_lobbyist_id") or row.get("source_identifier"))
            name = _clean_str(row.get("canonical_name") or row.get("stated_name"))
            if lid and name:
                raw_items.append((lid, name))
    elif wit_decisions_path is not None and wit_decisions_path.is_file():
        con = duckdb.connect(":memory:")
        try:
            rows = con.execute(f"""
SELECT
  replace(trim(CAST(external_native_id AS VARCHAR)), 'lda_lobbyist:', '') AS lid,
  MIN(trim(CAST(stated_name AS VARCHAR))) AS stated_name
FROM read_parquet({_sql_literal(str(wit_decisions_path))})
WHERE decision = 'accepted'
  AND starts_with(trim(CAST(external_native_id AS VARCHAR)), 'lda_lobbyist:')
GROUP BY 1
ORDER BY 1
""").fetchall()
            raw_items = [(str(lid), str(name)) for lid, name in rows if lid and name]
        finally:
            con.close()

    by_last: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen: set[tuple[str, str]] = set()
    for lid, name in raw_items:
        norm = sdp.normalize_person_name(name)
        if not norm.last or (lid, norm.name_key) in seen:
            continue
        seen.add((lid, norm.name_key))
        by_last[norm.last].append({"lda_lobbyist_id": lid, "display": name, "norm": norm})
    return by_last


# --- Clustering & Spine Overlap Linking Engine ----------------------------------------------------


def _cluster_nominations(
    parsed_rows: Sequence[dict[str, Any]],
    stats: Counter[str],
) -> tuple[list[list[dict[str, Any]]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Cluster parsed civilian nominations using corroborated ``(first, last)`` + ``matcher.py`` anti-chaining.

    Returns ``(clusters, accepted_edge_records, cut_hold_rows)``.
    Each cluster is sorted chronologically by ``nomination_sort_key``; ``cluster[0]`` is the anchor.
    """
    by_nid = {r["nomination_id"]: r for r in parsed_rows}
    normalizer = matcher.load_default_normalizer()
    records_by_id = {
        r["nomination_id"]: matcher.project_person_record(
            matcher.PersonMatchInput(
                record_id=r["nomination_id"],
                system="senate_nomination",
                source_id=r["nomination_id"],
                name=r["nominee_name_clean"],
                org=r["organization"] or None,
                state=r["state_abbr"] or None,
                active_start_year=r["year"],
                active_end_year=r["year"],
            ),
            normalizer,
        )
        for r in parsed_rows
    }

    by_fl: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in parsed_rows:
        norm: sdp.NormalizedPersonName = row["norm"]
        by_fl[(norm.first, norm.last)].append(row)

    scored_pairs: list[matcher.ScoredCandidatePair] = []
    pair_reasons: dict[tuple[str, str], str] = {}
    known_negatives: set[tuple[tuple[str, str], tuple[str, str]]] = set()

    for _fl, group in sorted(by_fl.items()):
        if len(group) < 2:
            continue
        for i in range(len(group)):
            for j in range(i + 1, len(group)):
                u, v = group[i], group[j]
                nu: sdp.NormalizedPersonName = u["norm"]
                nv: sdp.NormalizedPersonName = v["norm"]
                if sdp.middle_names_conflict(nu.middle, nv.middle) or sdp.suffixes_conflict(nu.suffix, nv.suffix):
                    continue

                same_state = bool(u["state_norm"]) and u["state_norm"] == v["state_norm"]
                same_org = bool(u["org_norm"]) and u["org_norm"] == v["org_norm"]
                same_full_mid = bool(nu.middle) and len(nu.middle) > 1 and nu.middle == nv.middle
                same_mid_init = bool(nu.middle) and bool(nv.middle) and nu.middle[0] == nv.middle[0]
                same_suffix = bool(nu.suffix) and nu.suffix == nv.suffix
                suffix_asym = bool(nu.suffix) != bool(nv.suffix)

                if not (same_state or same_org or same_full_mid):
                    stats["intra_uncorroborated_pairs_split"] += 1
                    continue

                # Cross-organization suffix-asymmetry guard: prevents father/son collisions in the same
                # state (e.g. Robert M. Duncan USPS/TVA vs Robert M. Duncan, Jr. DOJ U.S. Attorney)
                # and feeds a hard cannot-link constraint into matcher.apply_anti_chaining_gate so
                # multi-Congress intermediate edges can never transitively merge the pair.
                if suffix_asym and not same_org:
                    stats["intra_suffix_asym_cross_org_blocked"] += 1
                    neg_pair = tuple(
                        sorted((("senate_nomination", u["nomination_id"]), ("senate_nomination", v["nomination_id"])))
                    )
                    known_negatives.add(neg_pair)
                    continue

                # Mega-department concurrent-confirmed guard: prevents merging distinct nominees in the
                # same Congress from different states to different posts in Department of State/DOJ/DOD/Judiciary
                # when no middle name or suffix is shared (e.g. concurrent ambassadors to Mexico vs Bosnia),
                # and feeds a hard cannot-link constraint into matcher.apply_anti_chaining_gate so prior-Congress
                # edges (e.g. 115-pn-2557 / 116-pn-129) can NEVER transitively chain the pair together!
                if (
                    same_org
                    and not same_state
                    and not same_full_mid
                    and u["org_norm"] in MEGA_DEPARTMENTS
                    and u["state_norm"]
                    and v["state_norm"]
                    and u["state_norm"] != v["state_norm"]
                    and not same_mid_init
                    and not same_suffix
                    and u["congress"] == v["congress"]
                    and u["role_core"] != v["role_core"]
                    and (u["is_confirmed"] or v["is_confirmed"])
                ):
                    stats["intra_mega_dept_concurrent_blocked"] += 1
                    neg_pair = tuple(
                        sorted((("senate_nomination", u["nomination_id"]), ("senate_nomination", v["nomination_id"])))
                    )
                    known_negatives.add(neg_pair)
                    continue

                reasons: list[str] = []
                weight = 12.0
                if same_state:
                    reasons.append("state")
                    weight += 2.0
                if same_org:
                    reasons.append("org")
                    weight += 1.5
                if same_full_mid:
                    reasons.append("full_middle")
                    weight += 2.5
                elif same_mid_init:
                    reasons.append("middle_initial")
                    weight += 1.0
                if same_suffix:
                    reasons.append("suffix")
                    weight += 1.0

                left_r, right_r = (u, v) if u["nomination_id"] < v["nomination_id"] else (v, u)
                ek = (left_r["nomination_id"], right_r["nomination_id"])
                pair_reasons[ek] = "+".join(reasons)
                scored_pairs.append(
                    matcher.ScoredCandidatePair(
                        left_id=left_r["nomination_id"],
                        right_id=right_r["nomination_id"],
                        left_system="senate_nomination",
                        left_source_id=left_r["nomination_id"],
                        right_system="senate_nomination",
                        right_source_id=right_r["nomination_id"],
                        match_weight=weight,
                        match_probability=0.999,
                        has_corroboration=True,
                    )
                )

    cfg = matcher.MatcherConfig(
        mode="dedupe_only",
        accept_weight_threshold=10.0,
        review_weight_threshold=8.0,
        bridge_min_margin=2.0,
        max_career_span_years=45,
    )
    accepted_matches, review_cuts, blocked_cl, components = matcher.apply_anti_chaining_gate(
        records_by_id,
        scored_pairs,
        known_negatives=frozenset(known_negatives),
        config=cfg,
    )
    stats["intra_scored_pairs"] = len(scored_pairs)
    stats["intra_accepted_pairs"] = len(accepted_matches)
    stats["intra_anti_chain_cuts"] = len(review_cuts)
    stats["intra_cannot_link_blocked"] = len(blocked_cl)

    cut_holds: list[dict[str, Any]] = []
    for item in review_cuts:
        left_id, right_id = sorted((item.left_source_id, item.right_source_id))
        cut_holds.append({
            "entity_kind": "person",
            "category": IDENTIFIER_CONFLICT_CATEGORY,
            "ruling": IDENTIFIER_CONFLICT_RULING,
            "reason": f"Anti-chaining gate cut candidate intra-nomination merge ({item.reason})",
            "left_source_system": "senate_nomination",
            "left_source_identifier": left_id,
            "right_source_system": "senate_nomination",
            "right_source_identifier": right_id,
            "proposed": "positive",
            "evidence_grade": None,
            "method_version": NOM_INTRA_METHOD,
            "locator": f"nominations.parquet#{left_id}<->{right_id}",
            "detail": item.detail,
        })

    in_component = {nid for comp in components for nid in comp}
    clusters: list[list[dict[str, Any]]] = []
    for comp in components:
        ordered = sorted((by_nid[nid] for nid in comp), key=lambda r: r["sort_key"])
        clusters.append(ordered)
    for row in parsed_rows:
        if row["nomination_id"] not in in_component:
            clusters.append([row])
    clusters.sort(key=lambda cl: cl[0]["sort_key"])

    edge_records = [
        {
            "left_id": m.left_source_id,
            "right_id": m.right_source_id,
            "weight": m.match_weight,
            "reason": pair_reasons.get((m.left_source_id, m.right_source_id), "corroborated"),
        }
        for m in accepted_matches
    ]
    return clusters, edge_records, cut_holds


def _choose_cluster_representative(cluster: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """Select the richest display-name nomination row inside a cluster deterministically."""
    return max(
        cluster,
        key=lambda r: (
            len(r["norm"].middle),
            len(r["norm"].suffix),
            len(r["nominee_name_clean"]),
            -r["sort_key"][0],
            -r["sort_key"][1],
            -r["sort_key"][2],
        ),
    )


def _first_name_compatible_strict(
    cn: sdp.NormalizedPersonName,
    tn: sdp.NormalizedPersonName,
    *,
    target_nickname: str = "",
    allow_prefix4: bool = False,
    allow_middle_as_given: bool = False,
) -> tuple[bool, bool]:
    """Check given-name compatibility without allowing conflicting single-letter first initials.

    Returns ``(is_compatible, is_exact_first)``.
    """
    if len(cn.first) == 1 and len(tn.first) == 1 and cn.first != tn.first:
        return False, False
    if len(cn.first) == 1 and len(tn.first) > 1 and cn.first != tn.first[0] and cn.effective_given != tn.first:
        return False, False
    if len(tn.first) == 1 and len(cn.first) > 1 and tn.first != cn.first[0] and tn.effective_given != cn.first:
        return False, False

    exact_first = (cn.first == tn.first) or (bool(target_nickname) and cn.first == target_nickname)
    if exact_first:
        return True, True

    nick_ok = (
        (
            bool(cn.effective_given)
            and bool(tn.effective_given)
            and sdp.given_names_compatible(cn.effective_given, tn.effective_given)
        )
        or (
            bool(target_nickname)
            and bool(cn.effective_given)
            and sdp.given_names_compatible(cn.effective_given, target_nickname)
        )
    )
    if nick_ok:
        return True, False

    if allow_middle_as_given:
        cn_mid_tokens = set(cn.middle.split()) if cn.middle else set()
        tn_mid_tokens = set(tn.middle.split()) if tn.middle else set()
        if len(tn.first) >= 4 and tn.first in cn_mid_tokens:
            return True, False
        if len(cn.first) >= 4 and cn.first in tn_mid_tokens:
            return True, False

    if allow_prefix4 and cn.first and tn.first:
        shorter, longer = (cn.first, tn.first) if len(cn.first) <= len(tn.first) else (tn.first, cn.first)
        if len(shorter) >= 4 and longer.startswith(shorter):
            return True, False

    return False, False


def _match_cluster_to_fjc(
    cluster: Sequence[dict[str, Any]],
    rep: Mapping[str, Any],
    fjc_by_last: Mapping[str, Sequence[Mapping[str, Any]]],
) -> tuple[Mapping[str, Any], str, str, str] | None:
    """Match a nominee cluster to at most one FJC Article III judge.

    Returns ``(fjc_record, match_tier, evidence_grade, detail)`` or ``None``.
    """
    cn: sdp.NormalizedPersonName = rep["norm"]
    cl_mids = {r["norm"].middle for r in cluster if r["norm"].middle}
    cl_sufs = {r["norm"].suffix for r in cluster if r["norm"].suffix}
    cl_states = {r["state_abbr"] for r in cluster if r["state_abbr"]}
    cl_orgs = {r["organization"] for r in cluster}
    cl_rec_dates = {r["received_date"].isoformat() for r in cluster if r["received_date"] is not None}
    cl_conf_dates = {
        r["latest_action_date"].isoformat()
        for r in cluster
        if r["latest_action_date"] is not None and r["is_confirmed"]
    }
    min_yr = min(r["year"] for r in cluster)
    max_yr = max(r["year"] for r in cluster)
    has_a3_jud = any(r["organization"] in ARTICLE_III_ORG_NAMES for r in cluster)
    has_ussc = "United States Sentencing Commission" in cl_orgs

    hits: list[tuple[Mapping[str, Any], str, str, str, int]] = []
    for fjc in fjc_by_last.get(cn.last, ()):
        fn: sdp.NormalizedPersonName = fjc["norm"]
        if any(sdp.suffixes_conflict(s, fn.suffix) for s in cl_sufs):
            continue
        if any(not _middle_compatible(m, fn.middle) for m in cl_mids):
            continue
        compat, exact_first = _first_name_compatible_strict(cn, fn)
        if not compat:
            continue

        by = fjc["birth_year"]
        dy = fjc["death_year"]
        if by is not None and (max_yr - by < 25 or min_yr - by > 95):
            continue
        if dy is not None and min_yr > dy + 1:
            continue
        if by is None and fjc["appt_years"]:
            if max(fjc["appt_years"]) < min_yr - 55 or min(fjc["appt_years"]) > max_yr + 40:
                continue

        date_hit = bool(cl_rec_dates & fjc["nom_dates"]) or bool(cl_conf_dates & fjc["conf_dates"])
        shared_mid = bool(fn.middle) and any(_middle_compatible(m, fn.middle) for m in cl_mids)
        same_court_state = bool(cl_states & fjc["court_states"])
        suffix_asym = bool(cl_sufs) != bool(fn.suffix)

        if date_hit:
            hits.append((fjc, "fjc_exact_date", "E2", "exact FJC nomination/confirmation date match", 0))
            continue

        if suffix_asym:
            # Never match across suffix asymmetry without an exact FJC date (blocks father/son pairs).
            continue

        if fjc.get("is_p3_only"):
            # P3-only FJC entries (Court of Federal Claims judges absent from CL-SCDB raw FJC tables)
            # carry no FJC nomination dates; restrict strictly to USCFC nominations with exact first name
            # AND either a confirmed USCFC nomination or shared middle name so unconfirmed future
            # namesakes cannot falsely link onto P3-only FJC judges.
            has_uscfc = any(r["office_object_identifier"] == "uscfc" for r in cluster)
            any_confirmed_uscfc = any(
                r["office_object_identifier"] == "uscfc" and r["is_confirmed"] for r in cluster
            )
            if has_uscfc and exact_first and (any_confirmed_uscfc or shared_mid):
                hits.append((
                    fjc,
                    "fjc_p3_judicial",
                    "E3",
                    "confirmed/corroborated USCFC nomination matching live P3 FJC judge by exact first/last + compatible middle/suffix",
                    1,
                ))
            continue

        if has_a3_jud and (exact_first or shared_mid) and (shared_mid or same_court_state):
            hits.append((
                fjc,
                "fjc_judicial_era",
                "E3",
                f"judicial nomination + {'shared_middle' if shared_mid else 'court_state'} + plausible era",
                1,
            ))
            continue

        # Non-judicial nominations of sitting/former/future FJC judges require strict exact first name
        # PLUS either Sentencing Commission membership (statutory judicial seats) or shared middle +
        # judicial-adjacent/court-state corroboration.
        if not exact_first:
            continue
        if has_ussc and (shared_mid or same_court_state):
            hits.append((
                fjc,
                "fjc_nonjudicial_ussc",
                "E3",
                "U.S. Sentencing Commission judicial seat + exact name + state/middle corroboration",
                2,
            ))
        elif shared_mid and same_court_state and (by is None or min_yr - by <= 85):
            hits.append((
                fjc,
                "fjc_nonjudicial_state_mid",
                "E4",
                "exact first + shared middle + matching FJC court state + plausible age",
                3,
            ))

    if not hits:
        return None
    # Prefer strongest tier when multiple candidates exist (e.g. exact date wins over un-dated father).
    best_rank = min(h[4] for h in hits)
    best = [h for h in hits if h[4] == best_rank]
    if len(best) != 1:
        return None
    fjc, tier, grade, detail, _rank = best[0]
    return fjc, tier, grade, detail


def _match_cluster_to_non_a3(
    cluster: Sequence[dict[str, Any]],
    rep: Mapping[str, Any],
    non_a3_by_last: Mapping[str, Sequence[Mapping[str, Any]]],
    resolver: OfficeResolver,
) -> tuple[Mapping[str, Any], str, str, str] | None:
    """Match a judicial nominee cluster to an existing ``non_article_iii_judge`` (``courtlistener_person``).

    Strictly requires a judicial nomination PLUS exact court match OR judicial-court state match
    (preventing non-judicial EPA/USPS/Commerce namesakes from colliding with bankruptcy/magistrate judges).
    """
    if not any(r["organization"] in JUDICIAL_ORG_NAMES for r in cluster):
        return None

    cn: sdp.NormalizedPersonName = rep["norm"]
    cl_mids = {r["norm"].middle for r in cluster if r["norm"].middle}
    cl_sufs = {r["norm"].suffix for r in cluster if r["norm"].suffix}
    cl_states = {r["state_abbr"] for r in cluster if r["state_abbr"]}
    cl_courts = {
        r["office_object_identifier"]
        for r in cluster
        if r["office_object_system"] == "courtlistener_court"
    }
    # Include `armfor` when role explicitly names U.S. Court of Appeals for the Armed Forces.
    if any("court of appeals for the armed forces" in _norm_alnum(r["role_text"]) for r in cluster):
        cl_courts = cl_courts | {"armfor"}

    min_yr = min(r["year"] for r in cluster)
    max_yr = max(r["year"] for r in cluster)

    hits: list[tuple[Mapping[str, Any], str, str, str]] = []
    for na in non_a3_by_last.get(cn.last, ()):
        nn: sdp.NormalizedPersonName = na["norm"]
        if any(sdp.suffixes_conflict(s, nn.suffix) for s in cl_sufs):
            continue
        if any(not _middle_compatible(m, nn.middle) for m in cl_mids):
            continue
        compat, exact_first = _first_name_compatible_strict(cn, nn)
        if not compat:
            continue
        by = na["birth_year"]
        if by is not None and (max_yr - by < 25 or min_yr - by > 95):
            continue
        sy = na["min_start_year"]
        if sy is not None and (sy < min_yr - 40 or sy > max_yr + 35):
            continue

        shared_courts = cl_courts & na["courts"]
        same_court_state = bool(cl_states & na["court_states"])
        # Also infer state from nomination's resolved court ID (e.g. `flnd` -> `FL` matches `flmd` -> `FL`).
        nom_court_states = {resolver.court_state_map[c] for c in cl_courts if c in resolver.court_state_map}
        same_jud_state = same_court_state or bool(nom_court_states & na["court_states"])

        if shared_courts:
            hits.append((
                na,
                "non_a3_exact_court",
                "E3",
                f"judicial nomination + exact court match ({','.join(sorted(shared_courts))})",
            ))
        elif exact_first and same_jud_state:
            hits.append((
                na,
                "non_a3_same_state_bench",
                "E4",
                f"judicial nomination + exact first + same federal bench state ({','.join(sorted(cl_states | nom_court_states))})",
            ))

    if len(hits) != 1:
        return None
    return hits[0]


def _presidential_party_for_nomination(row: Mapping[str, Any]) -> str:
    """Return the appointing President's party for a 108th–119th Congress Senate nomination."""
    dt = row.get("received_date") or row.get("latest_action_date")
    if isinstance(dt, date):
        if dt < date(2009, 1, 20):
            return "Republican"
        if dt < date(2017, 1, 20):
            return "Democrat"
        if dt < date(2021, 1, 20):
            return "Republican"
        if dt < date(2025, 1, 20):
            return "Democrat"
        return "Republican"
    cong = int(row.get("congress") or 0)
    if cong in (108, 109, 110, 115, 116, 119):
        return "Republican"
    if cong in (111, 112, 113, 114, 117, 118):
        return "Democrat"
    return ""


def _is_cabinet_or_diplomatic_nomination(row: Mapping[str, Any]) -> bool:
    """Return True for Cabinet/Cabinet-level, UNGA, or diplomatic-rank nominations."""
    if row["org_norm"] in CABINET_AND_DIPLOMATIC_ORGS:
        return True
    role_low = (row.get("role_text") or "").lower()
    if "ambassador" in role_low or "general assembly of the united nations" in role_low:
        return True
    return False


def _match_cluster_to_bioguide(
    cluster: Sequence[dict[str, Any]],
    rep: Mapping[str, Any],
    bio_by_last: Mapping[str, Sequence[Mapping[str, Any]]],
) -> tuple[tuple[Mapping[str, Any], str, str, str] | None, list[dict[str, Any]]]:
    """Match a nominee cluster to at most one existing ``bioguide`` legislator.

    Returns ``(match_or_none, held_bioguide_conflicts)``. When a post-service nomination has a blank
    middle name, the Bioguide legislator carries a middle name/initial, and the nomination is a
    non-Cabinet / non-UNGA / non-diplomatic-rank independent-commission appointment without suffix
    or appointing-party corroboration (e.g. ``119-pn-1255-4`` Michael Doyle at OSHRC vs retired
    Rep. Michael F. Doyle ``D000482``), the pair is conservatively held instead of auto-merged.
    """
    cn: sdp.NormalizedPersonName = rep["norm"]
    cl_mids = {r["norm"].middle for r in cluster if r["norm"].middle}
    cl_sufs = {r["norm"].suffix for r in cluster if r["norm"].suffix}
    cl_states = {r["state_abbr"] for r in cluster if r["state_abbr"]}
    min_yr = min(r["year"] for r in cluster)
    max_yr = max(r["year"] for r in cluster)
    is_cabinet_or_diplomatic = any(_is_cabinet_or_diplomatic_nomination(r) for r in cluster)
    anchor_nid = cluster[0]["nomination_id"]

    hits: list[tuple[Mapping[str, Any], str, str, str, int]] = []
    held_conflicts: list[dict[str, Any]] = []
    for bio in bio_by_last.get(cn.last, ()):
        bn: sdp.NormalizedPersonName = bio["norm"]
        if any(sdp.suffixes_conflict(s, bn.suffix) for s in cl_sufs):
            continue
        if any(not _middle_compatible(m, bn.middle) for m in cl_mids):
            continue

        by = bio["birth_year"]
        fyr = bio["first_term_year"]
        lyr = bio["last_term_year"]
        if by is not None:
            if max_yr - by < 25 or min_yr - by > 95:
                continue
        elif lyr is None:
            continue
        if lyr is not None and lyr < min_yr - 55:
            continue
        if fyr is not None and fyr > max_yr + 45:
            continue

        same_state = bool(bio["state_abbr"]) and bio["state_abbr"] in cl_states
        shared_mid = bool(bn.middle) and any(_middle_compatible(m, bn.middle) for m in cl_mids)
        shared_suf = bool(bn.suffix) and bn.suffix in cl_sufs
        suffix_asym = bool(cl_sufs) != bool(bn.suffix)

        # Guard father/son when nomination carries Jr. and senior legislator is >= 75y older without Jr.
        if cl_sufs & {"jr", "ii", "iii", "iv"} and not bn.suffix and by is not None and (min_yr - by) >= 75:
            continue

        compat, exact_first = _first_name_compatible_strict(
            cn,
            bn,
            target_nickname=bio["nickname"],
            allow_prefix4=same_state,
            allow_middle_as_given=same_state,
        )
        # Allow same-state 1-edit given-name variant ONLY with shared middle initial (e.g. Louis B. <-> Louie B.).
        if not compat and same_state and shared_mid and len(cn.first) >= 4 and len(bn.first) >= 4:
            if _edit_distance_le_1(cn.first, bn.first):
                compat = True
                exact_first = False
        if not compat:
            continue

        if same_state:
            # Conservative blank-middle post-service independent-commission guard (P0-3):
            # When a post-service nominee omits middle name, the Bioguide legislator carries a middle
            # name/initial, the appointment is neither Cabinet/Cabinet-level nor UNGA/diplomatic rank,
            # and neither generational suffix nor appointing-president party corroborates the match,
            # route the candidate pair to `held_candidates` rather than auto-merging.
            post_service = lyr is not None and min_yr > lyr
            bio_party = bio.get("party") or ""
            any_same_party = bool(bio_party) and any(
                _presidential_party_for_nomination(r) == bio_party for r in cluster
            )
            if (
                post_service
                and not cl_mids
                and bool(bn.middle)
                and not shared_suf
                and not is_cabinet_or_diplomatic
                and not any_same_party
            ):
                held_conflicts.append({
                    "entity_kind": "person",
                    "category": IDENTIFIER_CONFLICT_CATEGORY,
                    "ruling": IDENTIFIER_CONFLICT_RULING,
                    "reason": (
                        "Post-service blank-middle independent-commission nomination overlaps Bioguide "
                        "legislator carrying middle name without suffix or appointing-party corroboration; held"
                    ),
                    "left_source_system": "bioguide",
                    "left_source_identifier": bio["bioguide_id"],
                    "right_source_system": "senate_nomination",
                    "right_source_identifier": anchor_nid,
                    "proposed": "positive",
                    "evidence_grade": None,
                    "method_version": NOM_BIO_METHOD,
                    "locator": f"nominations.parquet#{anchor_nid}<->p1/people.parquet#bioguide={bio['bioguide_id']}",
                    "detail": (
                        f"nominee={rep['nominee_name_clean']!r} ({rep['state_abbr']}, {rep['organization']}, "
                        f"{min_yr}) vs bioguide:{bio['bioguide_id']} ({bio['display']!r}, party={bio_party!r}, "
                        f"terms={fyr}-{lyr})"
                    ),
                })
                continue

            tier = "bioguide_same_state_exact" if exact_first else "bioguide_same_state_variant"
            grade = "E3" if (exact_first or shared_mid) else "E4"
            hits.append((
                bio,
                tier,
                grade,
                f"same state ({bio['state_abbr']}) + {'exact' if exact_first else 'compatible'} name + plausible age/era",
                0 if not suffix_asym else 1,
            ))
        elif exact_first and shared_mid and not suffix_asym:
            # Cross-state mover (e.g. Scott P. Brown MA -> NH) requires exact first + shared middle + no suffix asymmetry.
            hits.append((
                bio,
                "bioguide_cross_state_mid",
                "E4",
                f"exact first + shared middle + plausible era across states ({','.join(sorted(cl_states))}~{bio['state_abbr']})",
                2,
            ))

    if not hits:
        return None, held_conflicts
    best_rank = min(h[4] for h in hits)
    best = [h for h in hits if h[4] == best_rank]
    if len(best) != 1:
        return None, held_conflicts
    bio, tier, grade, detail, _rank = best[0]
    return (bio, tier, grade, detail), held_conflicts


def _detect_witness_overlaps(
    cluster: Sequence[dict[str, Any]],
    rep: Mapping[str, Any],
    witness_by_last: Mapping[str, Sequence[Mapping[str, Any]]],
) -> list[Mapping[str, Any]]:
    """Detect conservative name-compatible overlaps against existing ``lda_lobbyist`` witnesses (for hold-only)."""
    cn: sdp.NormalizedPersonName = rep["norm"]
    cl_mids = {r["norm"].middle for r in cluster if r["norm"].middle}
    cl_sufs = {r["norm"].suffix for r in cluster if r["norm"].suffix}
    matches: list[Mapping[str, Any]] = []
    for wit in witness_by_last.get(cn.last, ()):
        wn: sdp.NormalizedPersonName = wit["norm"]
        if cn.first != wn.first:
            continue
        if any(sdp.suffixes_conflict(s, wn.suffix) for s in cl_sufs):
            continue
        if any(not _middle_compatible(m, wn.middle) for m in cl_mids):
            continue
        matches.append(wit)
    matches.sort(key=lambda w: int(w["lda_lobbyist_id"]) if w["lda_lobbyist_id"].isdigit() else w["lda_lobbyist_id"])
    return matches


# --- Bundle Builder -------------------------------------------------------------------------------


def _build_link_row(
    *,
    target_system: str,
    target_identifier: str,
    nom_row: Mapping[str, Any],
    evidence_grade: str,
    method_version: str,
    match_tier: str,
    target_name: str,
    rationale: str,
    locator: str,
) -> dict[str, Any]:
    left, right = sorted(((target_system, target_identifier), ("senate_nomination", nom_row["nomination_id"])))
    return {
        "entity_kind": "person",
        "target_system": target_system,
        "target_identifier": target_identifier,
        "nomination_id": nom_row["nomination_id"],
        "left_source_system": left[0],
        "left_source_identifier": left[1],
        "right_source_system": right[0],
        "right_source_identifier": right[1],
        "judgement": "positive",
        "evidence_grade": evidence_grade,
        "method_version": method_version,
        "match_tier": match_tier,
        "nominee_name": nom_row["nominee_name_clean"],
        "target_name": target_name,
        "nomination_state": nom_row["state_abbr"] or nom_row["state"],
        "nomination_org": nom_row["organization"],
        "nomination_year": int(nom_row["year"]),
        "rationale": rationale,
        "locator": locator,
        "audience": PUBLIC_AUDIENCE,
        "audience_ruling": NOM_AUDIENCE_RULING,
    }


def build_nominations_bundle(
    raw_dir: Path,
    output_dir: Path,
    *,
    bundles_root: Path | None = None,
    receipts_path: Path | None = None,
    raw_receipt: Mapping[str, Any] | None = None,
    verify_pin: bool = True,
    generated_at: str | None = None,
    fjc_dir: Path | None = None,
    p3_identifiers_path: Path | None = None,
    p1_people_path: Path | None = None,
    non_a3_people_path: Path | None = None,
    courts_path: Path | None = None,
    wit_decisions_path: Path | None = None,
    witness_people: Sequence[Mapping[str, Any]] | None = None,
    agency_rows: Sequence[Mapping[str, Any]] | None = None,
    courts_rows: Sequence[Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build deterministic NOMINATIONS Parquet outputs from ``raw_dir`` into ``output_dir``."""
    if verify_pin:
        verify_raw_pin(raw_dir)

    raw_parquet = raw_dir / NOMINATIONS_UPSTREAM_PIN.filename
    if not raw_parquet.is_file():
        raise FileNotFoundError(f"Missing raw nominations Parquet: {raw_parquet}")
    raw_sha = sha256_file(raw_parquet)

    # Resolve sibling acquisition paths cleanly from `bundles_root` when not explicitly overridden.
    inferred_root = bundles_root
    if inferred_root is None:
        candidate_parent = raw_dir.parent.parent
        if (candidate_parent / "CL-SCDB").is_dir() or (candidate_parent / "P1").is_dir():
            inferred_root = candidate_parent
    if inferred_root is not None:
        if fjc_dir is None and (inferred_root / "CL-SCDB" / "raw").is_dir():
            fjc_dir = inferred_root / "CL-SCDB" / "raw"
        if p3_identifiers_path is None and (inferred_root / "P3" / "bundle" / "entity_identifiers.parquet").is_file():
            p3_identifiers_path = inferred_root / "P3" / "bundle" / "entity_identifiers.parquet"
        if non_a3_people_path is None and (inferred_root / "CL-SCDB" / "out" / "non_a3_people.parquet").is_file():
            non_a3_people_path = inferred_root / "CL-SCDB" / "out" / "non_a3_people.parquet"
        if p1_people_path is None and (inferred_root / "P1" / "bundle" / "people.parquet").is_file():
            p1_people_path = inferred_root / "P1" / "bundle" / "people.parquet"
        if courts_path is None and (inferred_root / "GOV-B" / "bundle" / "courts" / "court_entities.parquet").is_file():
            courts_path = inferred_root / "GOV-B" / "bundle" / "courts" / "court_entities.parquet"
        if wit_decisions_path is None and (inferred_root / "WIT-S1" / "raw" / "person_identity_decisions.parquet").is_file():
            wit_decisions_path = inferred_root / "WIT-S1" / "raw" / "person_identity_decisions.parquet"

    stats: Counter[str] = Counter()
    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '2GB'")
        con.execute(f"""
CREATE TEMP VIEW raw_noms AS
SELECT
  CAST(nomination_id AS VARCHAR) AS nomination_id,
  CAST(congress AS VARCHAR) AS congress,
  CAST(number AS VARCHAR) AS number,
  CAST(part_number AS VARCHAR) AS part_number,
  CAST(description AS VARCHAR) AS description,
  CAST(organization AS VARCHAR) AS organization,
  CAST(received_date AS VARCHAR) AS received_date,
  CAST(is_civilian AS BOOLEAN) AS is_civilian,
  CAST(is_military AS BOOLEAN) AS is_military,
  CAST(latest_action_date AS VARCHAR) AS latest_action_date,
  CAST(latest_action_text AS VARCHAR) AS latest_action_text,
  CAST(update_date AS VARCHAR) AS update_date,
  CAST(detail_update_date AS VARCHAR) AS detail_update_date,
  CAST(list_update_date AS VARCHAR) AS list_update_date,
  CAST(source_revision_sha256 AS VARCHAR) AS source_revision_sha256
FROM read_parquet({_sql_literal(str(raw_parquet))})
""")
        stats["raw_rows"] = int(con.execute("SELECT COUNT(*) FROM raw_noms").fetchone()[0])
        con.execute("""
CREATE TEMP TABLE dedup_noms AS
SELECT * EXCLUDE (rn) FROM (
  SELECT *,
    ROW_NUMBER() OVER (
      PARTITION BY nomination_id
      ORDER BY update_date DESC NULLS LAST,
               detail_update_date DESC NULLS LAST,
               list_update_date DESC NULLS LAST,
               source_revision_sha256 DESC NULLS LAST
    ) AS rn
  FROM raw_noms
) WHERE rn = 1
""")
        stats["dedup_rows"] = int(con.execute("SELECT COUNT(*) FROM dedup_noms").fetchone()[0])

        # Validate EVERY deduped nomination_id against RefSpec SenateNominationIdKey.
        all_ids = [r[0] for r in con.execute("SELECT nomination_id FROM dedup_noms ORDER BY nomination_id").fetchall()]
        held_rows: list[dict[str, Any]] = []
        valid_ids: set[str] = set()
        for raw_nid in all_ids:
            canon_id, err = validate_senate_nomination_id(_clean_str(raw_nid))
            if canon_id is None:
                stats["grammar_misfits"] += 1
                held_rows.append({
                    "entity_kind": "person",
                    "category": GRAMMAR_MISFIT_CATEGORY,
                    "ruling": None,
                    "reason": f"nomination_id fails RefSpec SenateNominationIdKey grammar: {err}",
                    "left_source_system": "senate_nomination",
                    "left_source_identifier": _clean_str(raw_nid) or "<null>",
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "proposed": "identifier",
                    "evidence_grade": None,
                    "method_version": NOM_PEOPLE_METHOD,
                    "locator": f"nominations.parquet#{_clean_str(raw_nid) or '<null>'}",
                    "detail": f"raw nomination_id={raw_nid!r}",
                })
            else:
                valid_ids.add(canon_id)

        stats["military_dropped"] = int(
            con.execute("SELECT COUNT(*) FROM dedup_noms WHERE COALESCE(is_military, FALSE)").fetchone()[0]
        )
        stats["civilian_empty_desc_dropped"] = int(
            con.execute(
                "SELECT COUNT(*) FROM dedup_noms WHERE NOT COALESCE(is_military, FALSE) "
                "AND (description IS NULL OR TRIM(description) = '')"
            ).fetchone()[0]
        )
        stats["civilian_bulk_header_dropped"] = int(
            con.execute(
                "SELECT COUNT(*) FROM dedup_noms WHERE NOT COALESCE(is_military, FALSE) "
                "AND description IS NOT NULL AND TRIM(description) <> '' "
                "AND regexp_matches(TRIM(description), '(?i)^The following[- ]named\\b')"
            ).fetchone()[0]
        )

        filtered_rows = con.execute("""
SELECT
  nomination_id, congress, number, part_number,
  received_date, organization, latest_action_date, latest_action_text, description
FROM dedup_noms
WHERE NOT COALESCE(is_military, FALSE)
  AND description IS NOT NULL
  AND TRIM(description) <> ''
  AND NOT regexp_matches(TRIM(description), '(?i)^The following[- ]named\\b')
""").fetchall()
    finally:
        con.close()

    resolver = build_office_resolver(
        agency_rows=agency_rows,
        courts_rows=courts_rows,
        courts_path=courts_path,
    )

    parsed_rows: list[dict[str, Any]] = []
    for raw_nid, _cong, _num, _part, rec_dt_raw, org_raw, act_dt_raw, act_txt_raw, desc_raw in filtered_rows:
        nid = _clean_str(raw_nid)
        if nid not in valid_ids:
            continue
        key = SenateNominationIdKey.parse(nid)
        parsed = parse_nomination_description(desc_raw or "")
        if parsed is None:
            raise ValueError(f"NOM_RE failed to parse single-named civilian nomination {nid}: {desc_raw!r}")
        if parsed.normalized.is_non_person or sdp.is_non_person_or_error_name(parsed.nominee_name_clean):
            raise ValueError(
                f"Nomination {nid} flagged as non-person ({parsed.normalized.non_person_reason!r}): "
                f"{parsed.nominee_name_clean!r}"
            )
        if not parsed.normalized.first or not parsed.normalized.last:
            raise ValueError(f"Nomination {nid} missing first or last name: {parsed.nominee_name_clean!r}")

        org = _clean_str(org_raw)
        rec_dt = _parse_iso_date(rec_dt_raw)
        act_dt = _parse_iso_date(act_dt_raw)
        act_txt = _clean_str(act_txt_raw) or None
        is_conf = is_confirmed_nomination(act_txt)
        year = rec_dt.year if rec_dt is not None else (1787 + 2 * key.congress)
        obj_sys, obj_id, mention_text = resolver.resolve(org, parsed.role_text)

        if parsed.vice_predecessor_raw:
            stats["vice_predecessor_parsed"] += 1
        if is_conf:
            stats["confirmed_nominations"] += 1
        stats[f"office_resolved:{obj_sys}"] += 1

        parsed_rows.append({
            "nomination_id": nid,
            "sort_key": (key.congress, key.number, key.part_number or 0),
            "congress": key.congress,
            "number": key.number,
            "part_number": key.part_number,
            "received_date": rec_dt,
            "latest_action_date": act_dt,
            "is_confirmed": is_conf,
            "latest_action_text": act_txt,
            "organization": org,
            "org_norm": _norm_alnum(org),
            "year": year,
            "nominee_name_raw": parsed.nominee_name_raw,
            "nominee_name_clean": parsed.nominee_name_clean,
            "norm": parsed.normalized,
            "state": parsed.state,
            "state_norm": _norm_state_name(parsed.state),
            "state_abbr": parsed.state_abbr,
            "qualifier": parsed.qualifier,
            "verb": parsed.verb,
            "role_text": parsed.role_text,
            "role_core": parsed.role_core,
            "vice_predecessor_raw": parsed.vice_predecessor_raw,
            "office_object_system": obj_sys,
            "office_object_identifier": obj_id,
            "office_mention_text": mention_text,
        })

    parsed_rows.sort(key=lambda r: r["sort_key"])
    stats["civilian_single_named_parsed"] = len(parsed_rows)

    # Cluster nominations with strict anti-chaining.
    clusters, _edge_records, cut_holds = _cluster_nominations(parsed_rows, stats)
    held_rows.extend(cut_holds)
    stats["nominee_clusters_total"] = len(clusters)
    stats["intra_cluster_merges_all"] = len(parsed_rows) - len(clusters)

    # Load spine references for 1:1 overlap linking (FJC -> non-A3 -> Bioguide -> Witness hold).
    fjc_by_last = _load_fjc_reference(fjc_dir, p3_identifiers_path=p3_identifiers_path)
    non_a3_by_last = _load_non_a3_reference(non_a3_people_path)
    bio_by_last = _load_bioguide_reference(p1_people_path)
    witness_by_last = _load_witness_reference(
        witness_people=witness_people,
        wit_decisions_path=wit_decisions_path,
    )

    nom_intra_links: list[dict[str, Any]] = []
    nom_fjc_links: list[dict[str, Any]] = []
    nom_bio_links: list[dict[str, Any]] = []
    nom_non_a3_links: list[dict[str, Any]] = []
    exec_official_rows: list[dict[str, Any]] = []

    for cluster in clusters:
        anchor_row = cluster[0]
        anchor_nid = anchor_row["nomination_id"]
        rep = _choose_cluster_representative(cluster)

        fjc_hit = _match_cluster_to_fjc(cluster, rep, fjc_by_last) if fjc_by_last else None
        if fjc_hit is not None:
            fjc_rec, tier, grade, detail = fjc_hit
            fjc_nid = fjc_rec["nid"]
            stats["clusters_linked_fjc"] += 1
            stats["nominations_linked_fjc"] += len(cluster)
            stats[f"fjc_tier:{tier}"] += 1
            for nom_row in cluster:
                nom_row["cluster_anchor_nomination_id"] = anchor_nid
                nom_row["resolved_target_system"] = "fjc"
                nom_row["resolved_target_identifier"] = fjc_nid
                nom_fjc_links.append(
                    _build_link_row(
                        target_system="fjc",
                        target_identifier=fjc_nid,
                        nom_row=nom_row,
                        evidence_grade=grade,
                        method_version=NOM_FJC_METHOD,
                        match_tier=tier,
                        target_name=fjc_rec["display"],
                        rationale=(
                            f"Senate nomination {nom_row['nomination_id']} ({nom_row['nominee_name_clean']}, "
                            f"{nom_row['organization']}, {nom_row['year']}) links to FJC Article III judge "
                            f"fjc:{fjc_nid} ({fjc_rec['display']}): {detail}."
                        ),
                        locator=f"nominations.parquet#{nom_row['nomination_id']}->fjc_judges.parquet#nid={fjc_nid}",
                    )
                )
            continue

        non_a3_hit = _match_cluster_to_non_a3(cluster, rep, non_a3_by_last, resolver) if non_a3_by_last else None
        if non_a3_hit is not None:
            na_rec, tier, grade, detail = non_a3_hit
            cl_id = na_rec["cl_id"]
            stats["clusters_linked_non_a3"] += 1
            stats["nominations_linked_non_a3"] += len(cluster)
            stats[f"non_a3_tier:{tier}"] += 1
            for nom_row in cluster:
                nom_row["cluster_anchor_nomination_id"] = anchor_nid
                nom_row["resolved_target_system"] = "courtlistener_person"
                nom_row["resolved_target_identifier"] = cl_id
                nom_non_a3_links.append(
                    _build_link_row(
                        target_system="courtlistener_person",
                        target_identifier=cl_id,
                        nom_row=nom_row,
                        evidence_grade=grade,
                        method_version=NOM_NON_A3_METHOD,
                        match_tier=tier,
                        target_name=na_rec["display"],
                        rationale=(
                            f"Judicial Senate nomination {nom_row['nomination_id']} ({nom_row['nominee_name_clean']}, "
                            f"{nom_row['organization']}, {nom_row['year']}) links to non-Article-III federal judge "
                            f"courtlistener_person:{cl_id} ({na_rec['display']}): {detail}."
                        ),
                        locator=f"nominations.parquet#{nom_row['nomination_id']}->non_a3_people.parquet#person_id={cl_id}",
                    )
                )
            continue

        bio_hit, bio_holds = _match_cluster_to_bioguide(cluster, rep, bio_by_last) if bio_by_last else (None, [])
        if bio_holds:
            held_rows.extend(bio_holds)
            stats["bioguide_ambiguous_held"] += len(bio_holds)
        if bio_hit is not None:
            bio_rec, tier, grade, detail = bio_hit
            bio_id = bio_rec["bioguide_id"]
            stats["clusters_linked_bioguide"] += 1
            stats["nominations_linked_bioguide"] += len(cluster)
            stats[f"bioguide_tier:{tier}"] += 1
            for nom_row in cluster:
                nom_row["cluster_anchor_nomination_id"] = anchor_nid
                nom_row["resolved_target_system"] = "bioguide"
                nom_row["resolved_target_identifier"] = bio_id
                nom_bio_links.append(
                    _build_link_row(
                        target_system="bioguide",
                        target_identifier=bio_id,
                        nom_row=nom_row,
                        evidence_grade=grade,
                        method_version=NOM_BIO_METHOD,
                        match_tier=tier,
                        target_name=bio_rec["display"],
                        rationale=(
                            f"Senate nomination {nom_row['nomination_id']} ({nom_row['nominee_name_clean']}, "
                            f"{nom_row['state_abbr'] or nom_row['state']}, {nom_row['organization']}, {nom_row['year']}) "
                            f"links to legislator bioguide:{bio_id} ({bio_rec['display']}): {detail}."
                        ),
                        locator=f"nominations.parquet#{nom_row['nomination_id']}->p1/people.parquet#bioguide={bio_id}",
                    )
                )
            continue

        # Net-new `executive_official` entity anchored on earliest `senate_nomination` ID.
        stats["clusters_new_executive_official"] += 1
        stats["nominations_new_executive_official"] += len(cluster)
        for nom_row in cluster:
            nom_row["cluster_anchor_nomination_id"] = anchor_nid
            nom_row["resolved_target_system"] = "senate_nomination"
            nom_row["resolved_target_identifier"] = anchor_nid

        # Emit spanning-tree intra-source links from anchor nomination to each secondary nomination.
        for sec_row in cluster[1:]:
            same_st = bool(anchor_row["state_norm"]) and anchor_row["state_norm"] == sec_row["state_norm"]
            same_org = bool(anchor_row["org_norm"]) and anchor_row["org_norm"] == sec_row["org_norm"]
            same_mid = (
                bool(anchor_row["norm"].middle)
                and len(anchor_row["norm"].middle) > 1
                and anchor_row["norm"].middle == sec_row["norm"].middle
            )
            basis_parts = [
                p
                for p, ok in (("state", same_st), ("org", same_org), ("full_middle", same_mid))
                if ok
            ]
            basis = "+".join(basis_parts) if basis_parts else "transitive_cluster"
            nom_intra_links.append(
                _build_link_row(
                    target_system="senate_nomination",
                    target_identifier=anchor_nid,
                    nom_row=sec_row,
                    evidence_grade="E4",
                    method_version=NOM_INTRA_METHOD,
                    match_tier=f"intra_{basis}",
                    target_name=anchor_row["nominee_name_clean"],
                    rationale=(
                        f"Intra-nomination cluster merge: {sec_row['nomination_id']} ({sec_row['nominee_name_clean']}, "
                        f"{sec_row['state_abbr'] or sec_row['state']}, {sec_row['organization']}, {sec_row['year']}) "
                        f"~ anchor {anchor_nid} ({anchor_row['nominee_name_clean']}, "
                        f"{anchor_row['state_abbr'] or anchor_row['state']}, {anchor_row['organization']}, {anchor_row['year']}); "
                        f"corroborated via {basis} and cleared by matcher.py anti-chaining."
                    ),
                    locator=f"nominations.parquet#{anchor_nid}<->{sec_row['nomination_id']}",
                )
            )

        # Conservative overlap check against existing `lda_lobbyist` hearing witnesses:
        # NEVER auto-merge name-only; record cleanly in `held_candidates` while minting the executive official.
        wit_hits = _detect_witness_overlaps(cluster, rep, witness_by_last) if witness_by_last else []
        for wit in wit_hits:
            lid = wit["lda_lobbyist_id"]
            left_s, right_s = sorted((("lda_lobbyist", lid), ("senate_nomination", anchor_nid)))
            stats["witness_overlap_held"] += 1
            held_rows.append({
                "entity_kind": "person",
                "category": IDENTIFIER_CONFLICT_CATEGORY,
                "ruling": IDENTIFIER_CONFLICT_RULING,
                "reason": (
                    "Name-only overlap between Senate executive nominee and existing lda_lobbyist hearing witness; "
                    "not auto-merged without independent revolving-door corroboration"
                ),
                "left_source_system": left_s[0],
                "left_source_identifier": left_s[1],
                "right_source_system": right_s[0],
                "right_source_identifier": right_s[1],
                "proposed": "positive",
                "evidence_grade": None,
                "method_version": NOM_PEOPLE_METHOD,
                "locator": f"nominations.parquet#{anchor_nid}~lda_lobbyist:{lid}",
                "detail": (
                    f"{rep['nominee_name_clean']} ({anchor_nid}, {rep['state_abbr']}, {rep['organization']}, "
                    f"{rep['year']}) ~ witness lda_lobbyist:{lid} ({wit['display']})"
                ),
            })

        distinct_aliases = sorted(
            {r["nominee_name_clean"] for r in cluster if r["nominee_name_clean"] != rep["nominee_name_clean"]}
        )
        exec_official_rows.append({
            "anchor_system": "senate_nomination",
            "anchor_identifier": anchor_nid,
            "source_identifier_raw": anchor_nid,
            "canonical_name": rep["nominee_name_clean"],
            "normalized_person_key": rep["norm"].name_key or "",
            "aliases": distinct_aliases if distinct_aliases else None,
            "birth_year": None,
            "primary_role": EXEC_OFFICIAL_ROLE,
            "status": "active",
            "audience": PUBLIC_AUDIENCE,
            "audience_ruling": NOM_AUDIENCE_RULING,
            "nomination_count": len(cluster),
            "confirmed_count": sum(1 for r in cluster if r["is_confirmed"]),
            "min_congress": min(r["congress"] for r in cluster),
            "max_congress": max(r["congress"] for r in cluster),
            "states": ",".join(sorted({r["state_abbr"] for r in cluster if r["state_abbr"]})),
            "organizations": "; ".join(sorted({r["organization"] for r in cluster if r["organization"]})),
            "method_version": NOM_PEOPLE_METHOD,
            "locator": f"nominations.parquet#{anchor_nid}",
        })

    # Build confirmed-only `appointed_to` relationship edges & `org_mention` records.
    edge_rows: list[dict[str, Any]] = []
    mention_agg: dict[str, dict[str, Any]] = {}
    for row in parsed_rows:
        if not row["is_confirmed"]:
            continue
        valid_from = row["latest_action_date"]
        if valid_from is None:
            stats["confirmed_missing_date_held"] += 1
            held_rows.append({
                "entity_kind": "person",
                "category": UPSTREAM_HOLD_CATEGORY,
                "ruling": None,
                "reason": "Confirmed nomination has NULL latest_action_date; appointed_to edge withheld",
                "left_source_system": "senate_nomination",
                "left_source_identifier": row["nomination_id"],
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "edge",
                "evidence_grade": None,
                "method_version": NOM_APPOINTED_METHOD,
                "locator": f"nominations.parquet#{row['nomination_id']}",
                "detail": f"{row['nominee_name_clean']} ({row['organization']})",
            })
            continue

        nid = row["nomination_id"]
        obj_sys = row["office_object_system"]
        obj_id = row["office_object_identifier"]
        rec_dt = row["received_date"]
        first_obs = min(rec_dt, valid_from) if rec_dt is not None else valid_from
        last_obs = max(rec_dt, valid_from) if rec_dt is not None else valid_from

        role_detail = row["role_text"]
        if row["vice_predecessor_raw"]:
            role_detail = f"{role_detail}; vice {row['vice_predecessor_raw']}"

        r_key = relationship_key("senate_nomination", nid, APPOINTED_TO_TYPE, obj_sys, obj_id)
        r_id = relationship_id(r_key, APPOINTED_TO_ASSERTER, valid_from.isoformat())
        locator = f"spicy-regs:nominations@sha256:{raw_sha}#{nid}"
        is_direct_org = obj_sys in ("federal_agencies", "courtlistener_court")
        assertion_basis = "publisher_stated" if is_direct_org else "publisher_stated_name_endpoint"
        # Policy-compliant audience: unresolved `org_mention` endpoints stay `internal_evidence_only`
        # to satisfy `guard:relationship-audience`; resolved agencies/courts publish.
        edge_audience = PUBLIC_AUDIENCE if is_direct_org else INTERNAL_AUDIENCE

        edge_rows.append({
            "relationship_id": r_id,
            "relationship_key": r_key,
            "relationship_type": APPOINTED_TO_TYPE,
            "subject_kind": "person",
            "subject_system": "senate_nomination",
            "subject_identifier": nid,
            "object_kind": "organization",
            "object_system": obj_sys,
            "object_identifier": obj_id,
            "valid_from": valid_from,
            "valid_through": None,
            "validity_basis": APPOINTED_TO_VALIDITY_BASIS,
            "first_observed_on": first_obs,
            "last_observed_on": last_obs,
            "observation_count": 1,
            "role_detail": role_detail,
            "asserted_by": APPOINTED_TO_ASSERTER,
            "method_version": NOM_APPOINTED_METHOD,
            "evidence_locator": locator,
            "assertion_basis": assertion_basis,
            "audience": edge_audience,
        })
        stats[f"appointed_to_edges:{obj_sys}"] += 1
        stats[f"appointed_to_audience:{edge_audience}"] += 1

        if obj_sys == "org_mention":
            mtext = row["office_mention_text"] or row["organization"]
            norm_m = normalize_name(mtext) or _norm_alnum(mtext)
            if obj_id not in mention_agg:
                mention_agg[obj_id] = {
                    "mention_system": "org_mention",
                    "mention_identifier": obj_id,
                    "mention_family": APPOINTED_TO_MENTION_FAMILY,
                    "mention_text": mtext,
                    "normalized_text": norm_m,
                    "rule_version": NAME_RULE,
                    "edge_count": 0,
                    "locator": locator,
                }
            mention_agg[obj_id]["edge_count"] += 1

    stats["appointed_to_edges_total"] = len(edge_rows)
    stats["appointed_to_mentions_total"] = len(mention_agg)
    stats["nom_intra_links_total"] = len(nom_intra_links)
    stats["nom_fjc_links_total"] = len(nom_fjc_links)
    stats["nom_bio_links_total"] = len(nom_bio_links)
    stats["nom_non_a3_links_total"] = len(nom_non_a3_links)
    stats["held_candidates_total"] = len(held_rows)

    # Deterministic sorting on every output table.
    parsed_out_rows = [
        {
            "nomination_id": r["nomination_id"],
            "congress": r["congress"],
            "number": r["number"],
            "part_number": r["part_number"],
            "received_date": r["received_date"],
            "latest_action_date": r["latest_action_date"],
            "is_confirmed": r["is_confirmed"],
            "latest_action_text": r["latest_action_text"],
            "organization": r["organization"],
            "nominee_name_raw": r["nominee_name_raw"],
            "nominee_name_clean": r["nominee_name_clean"],
            "normalized_first": r["norm"].first,
            "normalized_middle": r["norm"].middle,
            "normalized_last": r["norm"].last,
            "normalized_suffix": r["norm"].suffix,
            "state": r["state"],
            "state_abbr": r["state_abbr"],
            "qualifier": r["qualifier"],
            "verb": r["verb"],
            "role_text": r["role_text"],
            "vice_predecessor_raw": r["vice_predecessor_raw"],
            "cluster_anchor_nomination_id": r["cluster_anchor_nomination_id"],
            "resolved_target_system": r["resolved_target_system"],
            "resolved_target_identifier": r["resolved_target_identifier"],
            "office_object_system": r["office_object_system"],
            "office_object_identifier": r["office_object_identifier"],
            "office_mention_text": r["office_mention_text"],
        }
        for r in parsed_rows
    ]
    nom_intra_links.sort(key=lambda r: (nomination_sort_key(r["target_identifier"]), nomination_sort_key(r["nomination_id"])))
    nom_fjc_links.sort(key=lambda r: (r["target_identifier"], nomination_sort_key(r["nomination_id"])))
    nom_bio_links.sort(key=lambda r: (r["target_identifier"], nomination_sort_key(r["nomination_id"])))
    nom_non_a3_links.sort(key=lambda r: (int(r["target_identifier"]) if r["target_identifier"].isdigit() else 0, r["target_identifier"], nomination_sort_key(r["nomination_id"])))
    exec_official_rows.sort(key=lambda r: nomination_sort_key(r["anchor_identifier"]))
    edge_rows.sort(key=lambda r: r["relationship_id"])
    mention_rows = sorted(mention_agg.values(), key=lambda r: r["mention_identifier"])
    held_rows.sort(
        key=lambda r: (
            r["category"],
            r["left_source_system"],
            r["left_source_identifier"],
            r["right_source_system"] or "",
            r["right_source_identifier"] or "",
        )
    )

    tables: Mapping[str, tuple[pa.Table, str]] = {
        "parsed_nominations": (_table_from_rows(parsed_out_rows, PARSED_NOMINATIONS_SCHEMA), OUTPUT_FILENAMES["parsed_nominations"]),
        "nom_intra_links": (_table_from_rows(nom_intra_links, NOM_LINK_SCHEMA), OUTPUT_FILENAMES["nom_intra_links"]),
        "nom_fjc_links": (_table_from_rows(nom_fjc_links, NOM_LINK_SCHEMA), OUTPUT_FILENAMES["nom_fjc_links"]),
        "nom_bio_links": (_table_from_rows(nom_bio_links, NOM_LINK_SCHEMA), OUTPUT_FILENAMES["nom_bio_links"]),
        "nom_non_a3_links": (_table_from_rows(nom_non_a3_links, NOM_LINK_SCHEMA), OUTPUT_FILENAMES["nom_non_a3_links"]),
        "executive_officials": (_table_from_rows(exec_official_rows, EXECUTIVE_OFFICIALS_SCHEMA), OUTPUT_FILENAMES["executive_officials"]),
        "appointed_to_edges": (_table_from_rows(edge_rows, APPOINTED_TO_EDGES_SCHEMA), OUTPUT_FILENAMES["appointed_to_edges"]),
        "appointed_to_mentions": (_table_from_rows(mention_rows, APPOINTED_TO_MENTIONS_SCHEMA), OUTPUT_FILENAMES["appointed_to_mentions"]),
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
        ts = generated_at or "2026-12-08T10:00:00Z"
        raw_entries: list[dict[str, Any]]
        if raw_receipt is not None:
            raw_entries = [dict(raw_receipt)]
        else:
            raw_entries = [{
                "path": relative_posix(raw_parquet, bundle_root),
                "family": NOMINATIONS_UPSTREAM_PIN.family,
                "url": NOMINATIONS_UPSTREAM_PIN.url,
                "sha256": raw_sha,
                "bytes": raw_parquet.stat().st_size,
                "fetched_at": ts,
                "user_agent": USER_AGENT,
            }]
        audit_receipts: list[dict[str, Any]] = []
        audit_dir = bundle_root / "audit"
        if audit_dir.is_dir():
            for akey, afile in sorted(AUDIT_FILENAMES.items()):
                apath = audit_dir / afile
                if apath.is_file():
                    audit_receipts.append({
                        "name": akey,
                        "path": relative_posix(apath, bundle_root),
                        "sha256": sha256_file(apath),
                        "bytes": apath.stat().st_size,
                    })
        receipts_doc = {
            "bundle": BUNDLE_NAME,
            "ticket": TICKET_ID,
            "generated_at": ts,
            "methods": {
                "nom_intra_links": NOM_INTRA_METHOD,
                "nom_fjc_links": NOM_FJC_METHOD,
                "nom_bio_links": NOM_BIO_METHOD,
                "nom_non_a3_links": NOM_NON_A3_METHOD,
                "executive_officials": NOM_PEOPLE_METHOD,
                "appointed_to_edges": NOM_APPOINTED_METHOD,
            },
            "audience_ruling": NOM_AUDIENCE_RULING,
            "files": raw_entries,
            "outputs": output_receipts,
            "audits": audit_receipts,
            "counts": dict(sorted(stats.items())),
        }
        atomic_write_json(receipts_path, receipts_doc)

    return {
        "counts": dict(sorted(stats.items())),
        "outputs": outputs_summary,
    }


# --- Bundle Loader & Integrator-Ready Landing -----------------------------------------------------


def load_nominations_bundle(
    source: Pins | Path,
    *,
    verify_receipts: bool = False,
) -> NominationsBundle | None:
    """Load the verified NOMINATIONS bundle from a ``Pins`` snapshot or local bundle directory."""
    if isinstance(source, Pins):
        present = [key for key in NOMINATIONS_PIN_KEYS.values() if key in source]
        if not present:
            return None
        if len(present) != len(NOMINATIONS_PIN_KEYS):
            missing = sorted(set(NOMINATIONS_PIN_KEYS.values()) - set(present))
            raise ValueError(f"NOMINATIONS pins incomplete; missing {missing}")
        receipts_doc = json.loads(source.bytes(NOMINATIONS_PIN_KEYS["receipts"]))
        outputs_by_name = {
            entry["name"]: entry
            for entry in receipts_doc.get("outputs", ())
            if isinstance(entry, Mapping) and "name" in entry
        }
        for table_key in OUTPUT_FILENAMES:
            pin_file = source[NOMINATIONS_PIN_KEYS[table_key]]
            rec = outputs_by_name.get(table_key)
            if rec is None or rec.get("sha256") != pin_file.sha256 or int(rec.get("bytes", -1)) != pin_file.byte_size:
                raise ValueError(
                    f"NOMINATIONS RECEIPTS.json output entry for {table_key!r} does not match pinned digest/size"
                )
        loaded = {key: source.table(NOMINATIONS_PIN_KEYS[key]) for key in OUTPUT_FILENAMES}
        sha_map = {key: source[NOMINATIONS_PIN_KEYS[key]].sha256 for key in OUTPUT_FILENAMES}
        name_map = {key: NOMINATIONS_PIN_KEYS[key] for key in OUTPUT_FILENAMES}
        fetched_at = _parse_iso_timestamp(source[NOMINATIONS_PIN_KEYS["parsed_nominations"]].fetched_at)
        return NominationsBundle(
            parsed_nominations=loaded["parsed_nominations"],
            nom_intra_links=loaded["nom_intra_links"],
            nom_fjc_links=loaded["nom_fjc_links"],
            nom_bio_links=loaded["nom_bio_links"],
            nom_non_a3_links=loaded["nom_non_a3_links"],
            executive_officials=loaded["executive_officials"],
            appointed_to_edges=loaded["appointed_to_edges"],
            appointed_to_mentions=loaded["appointed_to_mentions"],
            held_candidates=loaded["held_candidates"],
            sources=frozenset(sha_map.values()),
            source_sha_by_table=sha_map,
            source_name_by_table=name_map,
            fetched_at=fetched_at,
        )

    bundle_path = Path(source)
    out_dir = bundle_path / "out" if (bundle_path / "out").is_dir() else bundle_path
    receipts_path = (
        bundle_path / "RECEIPTS.json"
        if (bundle_path / "RECEIPTS.json").is_file()
        else out_dir.parent / "RECEIPTS.json"
    )
    fetched_at = datetime(2026, 12, 8, 10, 0, tzinfo=UTC)
    if receipts_path.is_file():
        receipts_doc = json.loads(receipts_path.read_text(encoding="utf-8"))
        if verify_receipts:
            all_entries = [
                *receipts_doc.get("files", ()),
                *receipts_doc.get("outputs", ()),
                *receipts_doc.get("audits", ()),
            ]
            if errs := verify_receipt_digests(receipts_path.parent, all_entries):
                raise ValueError(f"NOMINATIONS receipt verification failed: {'; '.join(errs)}")
        ts = receipts_doc.get("generated_at")
        if ts:
            fetched_at = _parse_iso_timestamp(ts)
    elif verify_receipts:
        raise FileNotFoundError(f"NOMINATIONS RECEIPTS.json not found near {bundle_path}")

    loaded = {}
    sha_map = {}
    name_map = {}
    for key, filename in OUTPUT_FILENAMES.items():
        body = (out_dir / filename).read_bytes()
        sha_map[key] = sha256_bytes(body)
        name_map[key] = NOMINATIONS_PIN_KEYS[key]
        loaded[key] = pq.read_table(io.BytesIO(body))

    return NominationsBundle(
        parsed_nominations=loaded["parsed_nominations"],
        nom_intra_links=loaded["nom_intra_links"],
        nom_fjc_links=loaded["nom_fjc_links"],
        nom_bio_links=loaded["nom_bio_links"],
        nom_non_a3_links=loaded["nom_non_a3_links"],
        executive_officials=loaded["executive_officials"],
        appointed_to_edges=loaded["appointed_to_edges"],
        appointed_to_mentions=loaded["appointed_to_mentions"],
        held_candidates=loaded["held_candidates"],
        sources=frozenset(sha_map.values()),
        source_sha_by_table=sha_map,
        source_name_by_table=name_map,
        fetched_at=fetched_at,
    )


def _claim_row(
    *,
    source_name: str,
    source_sha256: str,
    source_identifier: str,
    holder: tuple[str, str] | None,
    claim_source: str,
    locator: str,
) -> dict[str, Any]:
    claim_id = f"clm-{_sha16(source_name, locator, 'senate_nomination', source_identifier, *(holder or (None, None)), None)}"
    return {
        "claim_id": claim_id,
        "source_system": "senate_nomination",
        "source_identifier": source_identifier,
        "raw_value": source_identifier,
        "entity_kind": "person",
        "holder_system": holder[0] if holder else None,
        "holder_identifier": holder[1] if holder else None,
        "claim_source": claim_source,
        "upstream_status": None,
        "valid_from": None,
        "valid_through": None,
        "locator": locator,
        "source_sha256": source_sha256,
    }


def _resolve_target_audience(
    target_key: tuple[str, str],
    default_audience: str,
    default_ruling: str,
    person_audience_by_key: Mapping[tuple[str, str], str | tuple[str, str]] | None,
) -> tuple[str, str]:
    if person_audience_by_key is None:
        return default_audience, default_ruling
    entry = person_audience_by_key.get(target_key)
    if entry is None:
        return INTERNAL_AUDIENCE, default_ruling
    if isinstance(entry, tuple):
        return entry[0], entry[1]
    return entry, default_ruling


def nomination_ends(
    bundle: NominationsBundle,
    judge_services: Iterable[tuple[str, str, date, date | None]] = (),
) -> dict[str, AppointmentEnd | None]:
    """The end of each confirmed nomination's appointment, where a later nomination or a service record shows one."""
    ends: dict[str, AppointmentEnd | None] = dict(appointment_ends(bundle.parsed_nominations.to_pylist()))
    fjc_by_nom = {r["nomination_id"]: r["target_identifier"] for r in bundle.nom_fjc_links.to_pylist()}
    # A judge's own service record outranks what a later nomination implies, and may say they still serve.
    ends.update(judge_service_ends(
        [
            (r["subject_identifier"], fjc_by_nom[r["subject_identifier"]], r["valid_from"])
            for r in bundle.appointed_to_edges.to_pylist() if r["subject_identifier"] in fjc_by_nom
        ],
        judge_services,
    ))
    return ends


def _ended(edge: Mapping[str, Any], end: AppointmentEnd) -> dict[str, Any]:
    return {
        "valid_through": end.ended_by,
        "method_version": SUCCESSION_METHOD,
        "evidence_locator": f"{edge['evidence_locator']};ended-by={end.rule}:{end.evidence}",
    }


def gao_nominee_end(
    bundle: NominationsBundle, ends: Mapping[str, AppointmentEnd | None],
) -> Callable[[str, str, str, date], AppointmentEnd | None]:
    """Find the end of the appointment that a GAO vacancy record of a confirmed nominee repeats.

    GAO dates such a record from the nomination and never gives an end. It repeats the appointment of the
    same person at the same agency that the Senate confirmed soon after; two such appointments decide nothing.
    """
    confirmed: dict[tuple[str, str, str], list[tuple[date, str]]] = defaultdict(list)
    person_of: dict[str, str] = {}
    for r in bundle.parsed_nominations.to_pylist():
        person_of[r["nomination_id"]] = r["cluster_anchor_nomination_id"]
        if r["is_confirmed"] and r["latest_action_date"] is not None:
            office = r["cluster_anchor_nomination_id"], r["office_object_system"], r["office_object_identifier"]
            confirmed[office].append((r["latest_action_date"], r["nomination_id"]))

    def find(subject: str, system: str, identifier: str, nominated_on: date) -> AppointmentEnd | None:
        same = [
            nomination for confirmed_on, nomination in confirmed.get((person_of.get(subject, ""), system, identifier), ())
            if nominated_on <= confirmed_on <= nominated_on + CONFIRMATION_WINDOW
        ]
        return ends.get(same[0]) if len(same) == 1 else None

    return find


def end_base_appointments(
    relationships_path: Path,
    bundle: NominationsBundle,
    judge_services: Iterable[tuple[str, str, date, date | None]] = (),
) -> dict[str, int]:
    """End the open Senate appointments in a release's relationships, rewriting the table in place.

    A base snapshot built before the succession rules holds every confirmation open, and an incremental
    build copies its rows. GAO's record of a confirmed nominee ends with the appointment it repeats.
    Every other row keeps its values, and no row is added or removed. Returns the count for each rule.
    """
    from spicyentities.connectors.ferc_561_fed_boards import ASSERTER_FVRA_NOMINEE, FERC_FED_FVRA_METHOD_VERSION

    ends = nomination_ends(bundle, judge_services)
    gao_end = gao_nominee_end(bundle, ends)
    source = pq.ParquetFile(relationships_path)
    stats: Counter[str] = Counter()
    partial = relationships_path.with_name(relationships_path.name + ".partial")
    try:
        with pq.ParquetWriter(partial, source.schema_arrow, compression="zstd") as writer:
            for group in range(source.num_row_groups):
                table = source.read_row_group(group)
                mask = pc.and_(
                    pc.and_(
                        pc.is_in(table["method_version"], pa.array([NOM_APPOINTED_METHOD, FERC_FED_FVRA_METHOD_VERSION])),
                        pc.equal(table["asserted_by"], ASSERTER_FVRA_NOMINEE),
                    ),
                    pc.and_(pc.equal(table["relationship_type"], APPOINTED_TO_TYPE), pc.is_null(table["valid_through"])),
                )
                if pc.any(mask).as_py():
                    changed = {name: table[name].to_pylist() for name in ("valid_through", "method_version", "evidence_locator")}
                    at_rows = pc.indices_nonzero(mask)
                    for index, row in zip(at_rows.to_pylist(), table.take(at_rows).to_pylist(), strict=True):
                        gao = row["method_version"] == FERC_FED_FVRA_METHOD_VERSION
                        end = gao_end(
                            row["subject_identifier"], row["object_system"], row["object_identifier"], row["valid_from"]
                        ) if gao else ends.get(row["subject_identifier"])
                        stats[("gao:" if gao else "") + (end.rule if end else "none")] += 1
                        if end is not None:
                            for name, value in _ended(row, end).items():
                                changed[name][index] = value
                    for name, values in changed.items():
                        at = table.schema.get_field_index(name)
                        table = table.set_column(at, table.schema.field(at), pa.array(values, table.schema.field(at).type))
                writer.write_table(table)
        partial.replace(relationships_path)
    finally:
        source.close()
        partial.unlink(missing_ok=True)
    return dict(stats)


def build_nominations_landing(
    bundle: NominationsBundle,
    *,
    existing_fjc_nids: Iterable[str] | None = None,
    existing_bioguide_ids: Iterable[str] | None = None,
    existing_non_a3_ids: Iterable[str] | None = None,
    existing_org_identifiers: Iterable[tuple[str, str]] | None = None,
    reserved_identifiers: Iterable[tuple[str, str]] = (),
    person_audience_by_key: Mapping[tuple[str, str], str | tuple[str, str]] | None = None,
    judge_services: Iterable[tuple[str, str, date, date | None]] = (),
    actor: str = ACTOR,
) -> NominationsLanding:
    """Transform a loaded ``NominationsBundle`` into Integrator-ready landing & ``BulkRows`` objects.

    ``judge_services`` holds Federal Judicial Center service records as (nid, court, commission date,
    end date); with the later nominations in the bundle they date the end of ``appointed_to`` edges.
    """
    spine_fjc = frozenset(existing_fjc_nids) if existing_fjc_nids is not None else None
    spine_bio = frozenset(existing_bioguide_ids) if existing_bioguide_ids is not None else None
    spine_non_a3 = frozenset(existing_non_a3_ids) if existing_non_a3_ids is not None else None
    spine_orgs = frozenset(existing_org_identifiers) if existing_org_identifiers is not None else None

    result = NominationsLanding(sources=bundle.sources)
    seen_claim_ids: set[str] = set()
    attached_noms: set[str] = set()
    nom_person_audience: dict[str, str] = {}

    def _emit_spine_links(
        table: pa.Table,
        table_key: str,
        target_sys: str,
        allowed_targets: frozenset[str] | None,
        out_ids: list[dict[str, Any]],
        out_judgements: list[dict[str, Any]],
    ) -> None:
        src_name = bundle.source_name_by_table[table_key]
        src_sha = bundle.source_sha_by_table[table_key]
        for row in table.to_pylist():
            target_id = row["target_identifier"]
            nom_id, nom_err = validate_senate_nomination_id(row["nomination_id"])
            if nom_id is None:
                raise ValueError(f"Invalid nomination_id in {table_key}: {nom_err}")
            claim = _claim_row(
                source_name=src_name,
                source_sha256=src_sha,
                source_identifier=nom_id,
                holder=(target_sys, target_id),
                claim_source=row["method_version"],
                locator=row["locator"],
            )
            if claim["claim_id"] not in seen_claim_ids:
                seen_claim_ids.add(claim["claim_id"])
                result.bridge_claims.append(claim)
            if allowed_targets is not None and target_id not in allowed_targets:
                result.stats[f"{table_key}:target_not_in_spine"] += 1
                continue
            judg_aud, judg_ruling = _resolve_target_audience(
                (target_sys, target_id),
                row["audience"],
                row["audience_ruling"],
                person_audience_by_key,
            )
            attached_noms.add(nom_id)
            nom_person_audience[nom_id] = judg_aud
            out_ids.append({
                "entity_kind": "person",
                "target_system": target_sys,
                "target_identifier": target_id,
                "source_system": "senate_nomination",
                "source_identifier": nom_id,
                "valid_from": None,
                "valid_through": None,
                "method_version": row["method_version"],
                "locator": row["locator"],
                "source_name": src_name,
                "source_sha256": src_sha,
            })
            left, right = sorted(((target_sys, target_id), ("senate_nomination", nom_id)))
            out_judgements.append({
                "kind": "person",
                "left": left,
                "right": right,
                "judgement": "positive",
                "grade": row["evidence_grade"],
                "method": row["method_version"],
                "actor": actor,
                "created_at": bundle.fetched_at,
                "rationale": row["rationale"],
                "locator": row["locator"],
                "source": src_name,
                "audience": judg_aud,
                "audience_ruling": judg_ruling,
            })
            result.stats[f"{table_key}:ready"] += 1

    # 1-3. Spine overlap links (FJC, Bioguide, non-A3 judges).
    _emit_spine_links(
        bundle.nom_fjc_links, "nom_fjc_links", "fjc", spine_fjc, result.fjc_identifiers, result.fjc_judgements
    )
    _emit_spine_links(
        bundle.nom_bio_links, "nom_bio_links", "bioguide", spine_bio, result.bio_identifiers, result.bio_judgements
    )
    _emit_spine_links(
        bundle.nom_non_a3_links,
        "nom_non_a3_links",
        "courtlistener_person",
        spine_non_a3,
        result.non_a3_identifiers,
        result.non_a3_judgements,
    )

    # 4. Net-new `executive_official` entities via `land_people_bulk` + secondary `senate_nomination` IDs.
    exec_src_name = bundle.source_name_by_table["executive_officials"]
    exec_src_sha = bundle.source_sha_by_table["executive_officials"]
    intra_src_name = bundle.source_name_by_table["nom_intra_links"]
    intra_src_sha = bundle.source_sha_by_table["nom_intra_links"]

    bulk_cols = [
        "anchor_system",
        "anchor_identifier",
        "source_identifier_raw",
        "canonical_name",
        "aliases",
        "birth_year",
        "primary_role",
        "status",
        "audience",
        "locator",
    ]
    result.exec_candidates = bundle.executive_officials.select(bulk_cols)

    intra_rows = bundle.nom_intra_links.to_pylist()
    extra_id_rows = [
        {
            "anchor_system": "senate_nomination",
            "anchor_identifier": row["target_identifier"],
            "source_system": "senate_nomination",
            "source_identifier": row["nomination_id"],
        }
        for row in intra_rows
    ]
    result.exec_extra_identifiers = _table_from_rows(extra_id_rows, EXTRA_IDENTIFIERS_SCHEMA)

    nom_pattern = system_pattern("senate_nomination") or r"^[1-9][0-9]*-pn-[1-9][0-9]*(?:-[1-9][0-9]*)?$"
    all_reserved = set(reserved_identifiers) | {("senate_nomination", nid) for nid in attached_noms}
    people_landing = land_people_bulk(
        result.exec_candidates,
        patterns={"senate_nomination": nom_pattern},
        reserved=all_reserved,
        extra_identifiers=result.exec_extra_identifiers if result.exec_extra_identifiers.num_rows > 0 else None,
        allowed_roles=PERSON_PRIMARY_ROLES,
        default_audience=INTERNAL_AUDIENCE,
        source_sha256=exec_src_sha,
        method_version=NOM_PEOPLE_METHOD,
    )
    result.exec_people_landing = people_landing
    result.stats["executive_officials:admitted"] = people_landing.entities.num_rows
    result.stats["executive_officials:identifiers"] = people_landing.identifiers.num_rows
    result.stats["executive_officials:bulk_queue"] = len(people_landing.queue)

    admitted_anchors = dict(
        zip(
            people_landing.entities["anchor_identifier"].to_pylist(),
            people_landing.entities["audience"].to_pylist(),
            strict=True,
        )
    )
    admitted_nom_ids: set[str] = set()
    for anchor_id, nom_id in zip(
        people_landing.identifiers["anchor_identifier"].to_pylist(),
        people_landing.identifiers["source_identifier"].to_pylist(),
        strict=True,
    ):
        admitted_nom_ids.add(nom_id)
        nom_person_audience[nom_id] = admitted_anchors[anchor_id]

    # Emit intra-nomination judgements strictly for admitted `executive_official` clusters.
    for row in intra_rows:
        anchor_id = row["target_identifier"]
        sec_id = row["nomination_id"]
        if anchor_id not in admitted_anchors or sec_id not in admitted_nom_ids:
            continue
        left, right = sorted((("senate_nomination", anchor_id), ("senate_nomination", sec_id)))
        result.intra_judgements.append({
            "kind": "person",
            "left": left,
            "right": right,
            "judgement": "positive",
            "grade": row["evidence_grade"],
            "method": row["method_version"],
            "actor": actor,
            "created_at": bundle.fetched_at,
            "rationale": row["rationale"],
            "locator": row["locator"],
            "source": intra_src_name,
            "audience": admitted_anchors[anchor_id],
            "audience_ruling": row["audience_ruling"],
        })
        result.stats["nom_intra_links:ready"] += 1

    # Emit one L1 claim for EVERY admitted `senate_nomination` identifier (both primary and secondary).
    exec_claim_rows: list[dict[str, Any]] = []
    for anchor_id, nom_id, is_prim in zip(
        people_landing.identifiers["anchor_identifier"].to_pylist(),
        people_landing.identifiers["source_identifier"].to_pylist(),
        people_landing.identifiers["is_primary"].to_pylist(),
        strict=True,
    ):
        claim = _claim_row(
            source_name=exec_src_name if is_prim else intra_src_name,
            source_sha256=exec_src_sha if is_prim else intra_src_sha,
            source_identifier=nom_id,
            holder=None if is_prim else ("senate_nomination", anchor_id),
            claim_source=NOM_PEOPLE_METHOD if is_prim else NOM_INTRA_METHOD,
            locator=f"nominations.parquet#{nom_id}" if is_prim else f"nominations.parquet#{anchor_id}<->{nom_id}",
        )
        exec_claim_rows.append(claim)
    exec_claim_rows.sort(key=lambda r: r["claim_id"])
    result.exec_claims = _table_from_rows(exec_claim_rows, BUNDLE_CLAIMS_SCHEMA)

    # 5. Confirmed-only `appointed_to` edges & `org_mention` rows (with `source_sha256` & live audience check).
    edges_sha = bundle.source_sha_by_table["appointed_to_edges"]
    mentions_sha = bundle.source_sha_by_table["appointed_to_mentions"]
    ends = nomination_ends(bundle, judge_services)
    landed_edges: list[dict[str, Any]] = []
    used_mentions: set[str] = set()
    for row in bundle.appointed_to_edges.to_pylist():
        subj_id = row["subject_identifier"]
        if subj_id not in nom_person_audience:
            result.stats["appointed_to_edges:subject_not_landed"] += 1
            continue
        obj_sys = row["object_system"]
        obj_id = row["object_identifier"]
        subj_pub = nom_person_audience[subj_id] == PUBLIC_AUDIENCE
        obj_pub = (
            obj_sys in ("federal_agencies", "courtlistener_court")
            and (spine_orgs is None or (obj_sys, obj_id) in spine_orgs)
        )
        aud = PUBLIC_AUDIENCE if (subj_pub and obj_pub) else INTERNAL_AUDIENCE
        edge = {**row, "audience": aud, "source_sha256": edges_sha}
        end = ends.get(subj_id)
        if end is not None:
            edge |= _ended(row, end)
        result.stats[f"appointed_to_edges:end:{end.rule if end else 'none'}"] += 1
        landed_edges.append(edge)
        if obj_sys == "org_mention":
            used_mentions.add(obj_id)
        result.stats[f"appointed_to_edges:landed:{aud}"] += 1
    result.appointed_to_edges = _table_from_rows(landed_edges, APPOINTED_TO_EDGES_WITH_SHA_SCHEMA)

    landed_mentions = [
        {**row, "source_sha256": mentions_sha}
        for row in bundle.appointed_to_mentions.to_pylist()
        if row["mention_identifier"] in used_mentions
    ]
    result.appointed_to_mentions = _table_from_rows(landed_mentions, APPOINTED_TO_MENTIONS_WITH_SHA_SCHEMA)

    # 6. Held candidates queue rows + explicit rulings (never duplicating `people_landing.queue`).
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
        if row["ruling"]:
            result.held_decided[qid] = row["ruling"]
        result.stats[f"held_queue:{row['category']}"] += 1

    result.held_queue.sort(key=lambda r: r["queue_id"])
    result.bridge_claims.sort(key=lambda r: r["claim_id"])
    return result


# --- Stratified Blind-Audit Sampler & Precision Registry Export -----------------------------------


def _sample_stratified(
    rows: Sequence[Mapping[str, Any]],
    n: int,
    *,
    rng: random.Random,
    tier_key: str = "match_tier",
) -> list[dict[str, Any]]:
    """Draw a deterministic proportional stratified sample of size ``n`` across ``match_tier`` buckets."""
    if n >= len(rows):
        return [dict(r) for r in rows]
    by_tier: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    for row in rows:
        by_tier[str(row.get(tier_key, "default"))].append(row)

    tiers = sorted(by_tier)
    total = len(rows)
    # Allocate at least 1 per non-empty tier when possible, then proportional by remainder.
    quotas: dict[str, int] = {}
    if len(tiers) <= n:
        for t in tiers:
            quotas[t] = 1
        rem = n - len(tiers)
    else:
        for t in tiers:
            quotas[t] = 0
        rem = n

    if rem > 0:
        raw_shares = [(t, (len(by_tier[t]) - quotas[t]) * rem / max(1, total - sum(quotas.values()))) for t in tiers]
        for t, share in raw_shares:
            add = min(len(by_tier[t]) - quotas[t], int(share))
            quotas[t] += add
            rem -= add
        # Distribute remaining slots by largest fractional remainder (ties broken deterministically by tier name).
        remainders = sorted(
            ((share - int(share), len(by_tier[t]), t) for t, share in raw_shares if quotas[t] < len(by_tier[t])),
            key=lambda x: (-x[0], -x[1], x[2]),
        )
        for _frac, _sz, t in remainders:
            if rem <= 0:
                break
            quotas[t] += 1
            rem -= 1
        while rem > 0:
            for t in tiers:
                if rem <= 0:
                    break
                if quotas[t] < len(by_tier[t]):
                    quotas[t] += 1
                    rem -= 1

    sampled: list[dict[str, Any]] = []
    for t in tiers:
        pool = by_tier[t]
        k = quotas[t]
        if k <= 0:
            continue
        picked = sorted(rng.sample(pool, k), key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]))
        sampled.extend(dict(r) for r in picked)
    return sampled


def draw_audit_samples(
    bundle: NominationsBundle,
    *,
    seed: str = AUDIT_SAMPLE_SEED,
    n_intra: int = 30,
    n_fjc: int = 15,
    n_bio: int = 15,
) -> dict[str, list[dict[str, Any]]]:
    """Draw deterministic seeded stratified blind-audit samples for all Stream 3A strata."""
    rng_intra = random.Random(f"{seed}:nom_intra")
    rng_fjc = random.Random(f"{seed}:nom_fjc")
    rng_bio = random.Random(f"{seed}:nom_bio")

    intra_rows = sorted(
        bundle.nom_intra_links.to_pylist(),
        key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]),
    )
    fjc_rows = sorted(
        bundle.nom_fjc_links.to_pylist(),
        key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]),
    )
    bio_rows = sorted(
        bundle.nom_bio_links.to_pylist(),
        key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]),
    )
    nona3_rows = sorted(
        bundle.nom_non_a3_links.to_pylist(),
        key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]),
    )

    return {
        "nom_intra": _sample_stratified(intra_rows, n_intra, rng=rng_intra),
        "nom_fjc": _sample_stratified(fjc_rows, n_fjc, rng=rng_fjc),
        "nom_bio": _sample_stratified(bio_rows, n_bio, rng=rng_bio),
        "nom_nona3": [dict(r) for r in nona3_rows],
    }


def audit_registry_entries(*, optional: bool = True) -> tuple[PostEstimateAuditEntry, ...]:
    """Return digest-pinned ``PostEstimateAuditEntry`` objects for all Stream 3A merge-bearing strata."""
    entries: list[PostEstimateAuditEntry] = []
    for key in ("nom_intra", "nom_fjc", "nom_bio", "nom_nona3"):
        spec = PINNED_AUDIT_SPECS[key]
        if int(spec["N_h"]) < 1 or int(spec["n"]) < 1:
            continue
        stratum = str(spec["stratum"])
        n_h = int(spec["N_h"])
        n = int(spec["n"])
        successes = int(spec["successes"])
        census = bool(spec["census"])
        entries.append(
            PostEstimateAuditEntry(
                stratum=stratum,
                evidence_pin=str(spec["evidence_pin"]),
                N_h=n_h,
                n=n,
                successes=successes,
                census=census,
                optional=optional,
                expected_sha256=spec["expected_sha256"],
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
    """CLI entrypoint for fetching ``nominations.parquet`` and building the NOMINATIONS bundle."""
    parser = argparse.ArgumentParser(
        description="Fetch pinned nominations.parquet and build the NOMINATIONS acquisition bundle."
    )
    parser.add_argument(
        "--bundle-dir",
        type=Path,
        required=True,
        help="Target NOMINATIONS acquisition directory (creates raw/, out/, and RECEIPTS.json).",
    )
    parser.add_argument(
        "--bundles-root",
        type=Path,
        default=None,
        help="Root acquisitions directory containing sibling CL-SCDB/, P1/, GOV-B/, WIT-S1/ bundles.",
    )
    parser.add_argument(
        "--fetch",
        action="store_true",
        help="Download missing or unverified nominations.parquet from data.spicygov.ai with explicit User-Agent.",
    )
    parser.add_argument(
        "--force-fetch",
        action="store_true",
        help="Re-download nominations.parquet even if already cached with matching SHA-256.",
    )
    parser.add_argument(
        "--no-verify-pin",
        action="store_true",
        help="Skip upstream SHA-256 pin verification (intended only for synthetic test fixtures).",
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

    bundles_root = args.bundles_root.expanduser().resolve() if args.bundles_root is not None else None
    if bundles_root is None:
        try:
            bundles_root = default_bundles_root()
        except ValueError:
            bundles_root = bundle_dir.parent

    raw_receipt: dict[str, Any] | None = None
    if args.fetch or args.force_fetch:
        raw_receipt = fetch_pinned_parquet(raw_dir, force=args.force_fetch)

    summary = build_nominations_bundle(
        raw_dir,
        output_dir,
        bundles_root=bundles_root,
        receipts_path=receipts_path,
        raw_receipt=raw_receipt,
        verify_pin=not args.no_verify_pin,
        generated_at=args.generated_at,
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
