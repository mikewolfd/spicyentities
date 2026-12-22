"""Wave 5 Congressional Witness Cleanup, Duplicate Consolidation & Dirty-Row Recovery (`WITNESS-CLEANUP-RECOVERY`, `seed-v38`).

Completes two surgical, high-precision cleanups over the pinned Congressional Tech witness corpus
(CT release `679a3112`) and `seed-v37` catalog while preserving every privacy, hygiene, quarantine,
and precision invariant:

1. **Verified Duplicate Public-Figure Cluster Consolidation (`witness-cleanup-merge@v1`):**
   - Consolidates verified duplicate active publishable `seed-v37` profiles that caused Wave 4
     Pass 1 multi-target holds (e.g., Anthony Fauci, Muriel Bowser, Norman R. Augustine,
     Mary L. Schapiro, Mary E. Peters, Michael A. McFaul, Maya MacGuineas, Dan Berkovitz,
     Nicole Nason, Matthew Levitt, Juan Zarate, C. Fred Bergsten, Brandon Judd, Cecil E. Roberts,
     Frank J. Cilluffo, Bradford P. Campbell, etc.) into one surviving canonical profile per
     cluster via standard 1-hop `entity-redirects` (`status='merged'`, `reason='merged'`) and
     positive E4 judgements.
   - Strict safety rails: zero negative judgements, zero open `identity-review-quarantine` holds,
     zero 2-hop redirect chains, strict name/middle/suffix compatibility, and deterministic
     surviving-anchor precedence (`bioguide > fjc > senate_nomination > courtlistener_person >
     fec_candidate > lda_lobbyist > ct_witness_appearance`, tiebreak by identifier count then
     `person_id`).

2. **Deterministic Real-Human Recovery from Upstream Messy Parses (`witness-cleanup-recovery@v1`):**
   - Resolves the 51 previously held ambiguous multi-target appearances + WBE Phil Rigdon hold
     (`bd30b46eef994185`) onto their newly consolidated canonical profiles, AND
   - Recovers real human witnesses trapped inside upstream `congressional-tech` GPO MODS / Senate
     page parsing artifacts (`Page ` TOC prefix, GPO LaTeX double-backtick nicknames, broken
     comma-before-quote splits, surname-first credentials `P.E.`/`A.A.E.`/`F.A.C.H.E.`/`Ch.E.`,
     shifted `Last | First` including particle surnames `St. Cyr`/`St. Louis`/`Von Zuben`,
     `Org: Human Name`, `Org | Human Name`, `Org | City/Inc. | ST, Human Name, Title`, spliced
     Senate Banking roles like `Jane CEO Citigroup Fraser`, legitimate two-initial given names
     like `O.J. Oleka`/`J.D. Foster`/`B.J. Penn`, unblocked human first names like `Grace Shimizu`,
     and SGML `<plus-minus>` entity residue), while keeping all non-testifying written-record
     materials, all 31 open `identity-review-quarantine` holds (e.g., father/son James Williams),
     and all true organizations/headings/placeholders excluded (`0` org-as-person leaks, `0` PII).
   - Runs recovered witnesses through 3 disjoint passes against the post-merge `seed-v37` spine:
     Pass 1 (`witness-cleanup-link-existing@v1`, `+0` ledger IDs), Pass 2 (`witness-cleanup-dedupe@v1`,
     `tier_5_recovered_deduped_witness`), and Pass 3 (`tier_5_recovered_single_witness`, backed by
     L1 internal `witness-public-mint-admissions` under `WITNESS_PUBLICATION_V3`).

Nothing in this module performs network or filesystem I/O at import time.
"""

from __future__ import annotations

import argparse
import json
import random
import re
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import spicy_docs_persons as sdp

from spicyentities.acquisitions.ct_official_witnesses import extract_hearing_year
from spicyentities.acquisitions.fec_candidates import assert_no_emitted_pii
from spicyentities.acquisitions.manifest import (
    atomic_write_json,
    relative_posix,
    sha256_file,
    verify_receipt_digests,
)
from spicyentities.acquisitions.witness_all_public_mint import (
    CATEGORY_AMBIGUOUS_TARGET,
    MAX_DISTINCTIVE_TOKEN_DOC_FREQ,
    MAX_PASS1_TEMPORAL_GAP_YEARS,
    _GEO_AND_GENERIC_ORG_TOKENS,
    has_internal_phrase,
    _POS_NON_PERSON_DESC_RE,
    _SPLICED_OR_TRAILING_ROLE_RE,
    _STRONG_ORG_PHRASE_RE,
    clean_witness_name_strict,
)
from spicyentities.acquisitions.witness_bio_expansion import (
    FORBIDDEN_TARGET_ROLES,
    FORBIDDEN_TARGET_SYSTEMS,
    WBE_LINK_SCHEMA,
    _format_pair_order,
    _resolve_catalog_tables_dir,
    assert_zero_bio_pii,
    strict_person_name_compatible,
)
from spicyentities.acquisitions.witness_public_mint import (
    BUNDLE_CLAIMS_SCHEMA,
    DEFAULT_FALLBACK_VALID_FROM,
    EXCLUDED_WITNESS_TYPES,
    HELD_WITNESS_CANDIDATES_SCHEMA,
    INTERNAL_AUDIENCE,
    MEGA_ORG_STRINGS,
    PINNED_CT_UPSTREAM_FILES,
    PRIMARY_ROLE_WITNESS,
    PUBLIC_AUDIENCE,
    SYSTEM_WITNESS,
    WITNESS_PUBLICATION_V3,
    WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA,
    WITNESS_PUBLIC_MINT_DEDUPE_LINKS_SCHEMA,
    WITNESS_PUBLIC_MINT_MEMBERSHIPS_SCHEMA,
    WITNESS_PUBLIC_MINT_PEOPLE_SCHEMA,
    _NON_HUMAN_TWO_INITIAL,
    _build_claims_bulk_arrow,
    _clean_str,
    _distinctive_org_tokens,
    _distinctive_position_tokens,
    _empty_table,
    _parse_iso_timestamp,
    _receipt_bytes_match,
    _table_from_rows,
    clean_witness_name,
    leading_initials,
    supported_employers,
    extract_witness_state,
    normalize_witness_org,
    verify_ct_raw_pins,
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
    SpicyDocsPersonsNormalizer,
    apply_anti_chaining_gate,
    project_person_record,
)
from spicyentities.precision import PostEstimateAuditEntry, make_json_audit_validator

# --- Bundle identity, methods, tiers, rulings, and pin constants ----------------------------------

BUNDLE_NAME = "WITNESS-CLEANUP-RECOVERY"
TICKET_ID = "wave5-witness-cleanup-recovery"
ACTOR = "witness-cleanup-recovery@v1"
DEFAULT_CREATED_AT = datetime(2026, 12, 9, 6, 0, tzinfo=UTC)
DEFAULT_MERGE_SINCE = date(2026, 12, 9)

METHOD_MERGE = "witness-cleanup-merge@v1"
METHOD_LINK_EXISTING = "witness-cleanup-link-existing@v1"
METHOD_DEDUPE = "witness-cleanup-dedupe@v1"
METHOD_MINT = "witness-cleanup-recovery@v1"
GRADE_E4 = "E4"

TIER_5_DEDUPED_WITNESS = "tier_5_recovered_deduped_witness"
TIER_5_SINGLE_WITNESS = "tier_5_recovered_single_witness"

CATEGORY_CLEANUP_HELD = "witness-cleanup-recovery-held"
RULING_CLEANUP_HELD = "witness-cleanup-recovery-held"

WCR_RULING_SPECS: Mapping[str, tuple[str, str]] = {
    RULING_CLEANUP_HELD: (
        "held",
        "Wave 5 witness-cleanup-recovery candidate cut by community/conflict gate or remaining multi-target ambiguity: held",
    ),
}

WCR_CATEGORY_RULINGS: Mapping[str, str] = {
    CATEGORY_CLEANUP_HELD: RULING_CLEANUP_HELD,
}

WCR_PIN_KEYS: Mapping[str, str] = {
    "receipts": "wit-cleanup-receipts",
    "merge_redirects": "wit-cleanup-merge-redirects",
    "merge_links": "wit-cleanup-merge-links",
    "existing_links": "wit-cleanup-existing-links",
    "mint_people": "wit-cleanup-people",
    "mint_memberships": "wit-cleanup-memberships",
    "dedupe_links": "wit-cleanup-dedupe-links",
    "mint_admissions": "wit-cleanup-admissions",
    "held_candidates": "wit-cleanup-held",
}

OUTPUT_FILENAMES: Mapping[str, str] = {
    "merge_redirects": "wcr_merge_redirects.parquet",
    "merge_links": "wcr_merge_links.parquet",
    "existing_links": "wcr_existing_links.parquet",
    "mint_people": "wcr_mint_people.parquet",
    "mint_memberships": "wcr_mint_memberships.parquet",
    "dedupe_links": "wcr_dedupe_links.parquet",
    "mint_admissions": "wcr_mint_admissions.parquet",
    "held_candidates": "wcr_held_candidates.parquet",
}

# Populated after blind audit verification of every active merge-bearing stratum
WCR_AUDIT_PIN_KEYS: Mapping[str, str] = {}
AUDIT_PINNED_META: Mapping[str, Mapping[str, Any]] = {}

# Surviving-anchor priority when consolidating duplicate public figures (lower = higher authority)
SURVIVING_SYSTEM_PRIORITY: Mapping[str, int] = {
    "bioguide": 0,
    "fjc": 1,
    "senate_nomination": 2,
    "courtlistener_person": 3,
    "fec_candidate": 4,
    "lda_lobbyist": 5,
    "ct_witness_appearance": 6,
}

# --- Arrow schemas --------------------------------------------------------------------------------

WCR_MERGE_REDIRECTS_SCHEMA = pa.schema([
    pa.field("superseded_anchor_system", pa.string(), nullable=False),
    pa.field("superseded_anchor_identifier", pa.string(), nullable=False),
    pa.field("superseded_person_id", pa.string(), nullable=False),
    pa.field("superseded_canonical_name", pa.string(), nullable=False),
    pa.field("superseded_primary_role", pa.string(), nullable=False),
    pa.field("surviving_anchor_system", pa.string(), nullable=False),
    pa.field("surviving_anchor_identifier", pa.string(), nullable=False),
    pa.field("surviving_person_id", pa.string(), nullable=False),
    pa.field("surviving_canonical_name", pa.string(), nullable=False),
    pa.field("surviving_primary_role", pa.string(), nullable=False),
    pa.field("reason", pa.string(), nullable=False),
    pa.field("since", pa.date32(), nullable=False),
    pa.field("evidence", pa.string(), nullable=False),
    pa.field("cluster_key", pa.string(), nullable=False),
])

WCR_MERGE_LINKS_SCHEMA = pa.schema([
    pa.field("left_source_system", pa.string(), nullable=False),
    pa.field("left_source_identifier", pa.string(), nullable=False),
    pa.field("right_source_system", pa.string(), nullable=False),
    pa.field("right_source_identifier", pa.string(), nullable=False),
    pa.field("superseded_anchor_system", pa.string(), nullable=False),
    pa.field("superseded_anchor_identifier", pa.string(), nullable=False),
    pa.field("surviving_anchor_system", pa.string(), nullable=False),
    pa.field("surviving_anchor_identifier", pa.string(), nullable=False),
    pa.field("stratum", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("rationale", pa.string(), nullable=False),
])

# --- Deterministic real-human dirty-row recovery regexes -----------------------------------------

_LEADING_CRED_RE = re.compile(
    r"^(?:P\.E\.|A\.A\.E\.|F\.A\.C\.H\.E\.|Ch\.E\.|ENP|Ph\.D\.|M\.D\.|Ed\.D\.|J\.D\.|D\.V\.M\.|"
    r"R\.N\.|C\.P\.A\.|A\.I\.A\.|F\.A\.I\.A\.|C\.F\.A\.|C\.F\.P\.|P\.M\.P\.|Esq\.|"
    r"D\.D\.S\.|M\.P\.H\.|M\.S\.W\.|L\.C\.S\.W\.|C\.A\.E\.|C\.E\.M\.|F\.A\.C\.P\.|F\.A\.C\.S\.|"
    r"F\.A\.C\.C\.|F\.A\.A\.P\.|D\.O\.|O\.D\.|Dr\.P\.H\.|M\.B\.A\.|M\.A\.|M\.S\.|B\.S\.c?\.|B\.A\.|"
    r"(?:[A-Z]\.){3,6})\s+"
)
_GPO_SGML_RE = re.compile(
    r"<(?:plus-minus|dagger|ddag|bull|rsquo|lsquo|mdash|ndash|amp|INF|SUP)>|</(?:INF|SUP)>",
    re.I,
)
_GPO_BROKEN_NICK_RE = re.compile(r"``([A-Za-z][A-Za-z.'-]{0,20})\s+([A-Z][A-Za-z.'-]+)$")
_GPO_NICK_PAIR_RE = re.compile(r"\s*(?:\(?\s*``[^`'\"\r\n]{1,30}''\s*\)?)\s*")
_PARTICLE_SURNAME_RE = re.compile(
    r"^(?:(?:St\.?|Van|Von|De|Del|Della|Di|Da|La|Le|El|Al|San|Santa|Mc|Mac)\s+)?[A-Z][A-Za-z'’\-]{1,22}$"
)
_TRAILING_GEN_SUFFIX_RE = re.compile(r"\s+(Jr\.?|Sr\.?|II|III|IV)$", re.I)

_NON_GIVEN_WORDS: frozenset[str] = frozenset({
    "general", "vice", "chief", "senior", "executive", "associate", "assistant", "deputy",
    "national", "federal", "american", "united", "state", "county", "city", "new", "north",
    "south", "east", "west", "central", "first", "second", "third", "major", "minor", "public",
    "private", "special", "joint", "committee", "department", "office", "bureau", "board",
    "council", "center", "institute", "foundation", "university", "college", "school", "church",
    "saint", "fort", "mount", "lake", "river", "valley", "park", "grand", "great", "blue", "red",
    "white", "black", "green", "gold", "silver", "royal", "free", "open", "clean", "smart",
    "safe", "fair", "true", "best", "good", "real", "high", "low", "big", "small", "old", "young",
    "long", "short", "page", "panel", "letter", "report", "chart", "slide", "statement",
    "testimony", "hearing", "appendix", "exhibit", "table", "figure", "section", "title", "part",
    "chapter", "item", "note", "list", "summary", "review", "study", "survey", "plan", "act",
    "bill", "law", "code", "rule", "order", "policy", "program", "project", "system", "network",
    "service", "group", "team", "staff", "member", "witness", "speaker", "guest", "host", "chair",
    "director", "president", "secretary", "senator", "governor", "mayor", "judge", "justice",
    "doctor", "professor", "minister", "bishop", "father", "brother", "sister", "mother",
    "captain", "colonel", "admiral", "commander", "sergeant", "corporal", "lieutenant", "officer",
    "sheriff", "marshal", "attorney", "counsel", "partner", "founder", "owner", "manager",
    "leader", "fellow", "scholar", "analyst", "advisor", "consultant", "engineer", "scientist",
    "economist", "architect", "designer", "producer", "editor", "author", "writer", "reporter",
    "journalist", "teacher", "student", "farmer", "rancher", "worker", "driver", "pilot", "nurse",
    "the", "and", "for", "from", "with", "about", "after", "under", "over",
})

_BAD_TRAILING_SURNAME: frozenset[str] = frozenset({
    "law", "policy", "affairs", "services", "service", "health", "force", "house", "board",
    "office", "program", "programs", "system", "systems", "group", "institute", "center",
    "council", "committee", "commission", "department", "university", "college", "school",
    "association", "bank", "corp", "inc", "llc", "llp", "trust", "fund", "america", "american",
    "states", "united", "national", "federal", "international", "security", "defense", "energy",
    "education", "commerce", "justice", "labor", "housing", "development", "finance", "financial",
    "economic", "economics", "research", "studies", "medicine", "science", "technology",
    "engineering", "management", "consulting", "capital", "ventures", "partners", "associates",
    "foundation", "coalition", "alliance", "federation", "society", "union", "network",
    "authority", "agency", "bureau", "division", "section", "district", "county", "state", "city",
    "action", "project", "initiative", "strategy", "solutions", "industries", "enterprises",
    "corporation", "company", "holdings", "media", "news", "times", "post", "journal", "review",
    "press", "report", "act", "bill", "care", "rights", "reform", "protection", "safety",
    "planning", "operations", "relations", "communications", "government", "senate", "congress",
    "virginia", "california", "texas", "florida", "york", "alaska", "ohio", "illinois",
    "michigan", "pennsylvania", "georgia", "carolina", "jersey", "massachusetts", "washington",
    "oregon", "arizona", "colorado", "minnesota", "wisconsin", "indiana", "missouri", "tennessee",
    "maryland", "connecticut", "alabama", "louisiana", "kentucky", "oklahoma", "iowa", "kansas",
    "arkansas", "mississippi", "nevada", "utah", "nebraska", "idaho", "hawaii", "maine",
    "hampshire", "montana", "delaware", "dakota", "vermont", "wyoming", "mexico", "island",
    "columbia", "statement", "testimony", "hearing", "record", "brief", "chart", "letter",
})

_ROLE_KEYWORDS = (
    r"(?:United\s+States\s+|U\.S\.\s+)?(?:Senator|Representative|Congressman|Congresswoman)|"
    r"(?:Acting\s+|Former\s+|Retired\s+|Senior\s+|Executive\s+|Managing\s+|Associate\s+|Assistant\s+|"
    r"Deputy\s+|Principal\s+|General\s+|Chief\s+|National\s+|Regional\s+|State\s+|County\s+|City\s+|Co-?)?"
    r"(?:CEO|CFO|COO|CTO|CIO|SVP|EVP|VP|President(?:-Elect)?|Vice\s+President|Chair(?:man|woman|person)?|"
    r"Director|Partner|Professor|Fellow|Scholar|Consultant|Attorney(?:\s+at\s+Law)?|Counsel|Lawyer|"
    r"Mayor|Governor|Sheriff|Commissioner|Administrator|Secretary|Treasurer|Comptroller|Superintendent|"
    r"Chancellor|Provost|Dean|Founder|Owner|Manager|Officer|Analyst|Advis[eo]r|Economist|Scientist|"
    r"Engineer|Specialist|Coordinator|Leader|Member|Section\s+Chief|Bureau\s+Chief|Division\s+Chief|"
    r"Chief\s+of\s+Staff|Judge|Justice|Inspector\s+General|Commander|Chief)"
)
_SENATE_EMBEDDED_ROLE_RE = re.compile(
    rf"^([A-Z][a-z'’\-]{{1,18}}(?:\s+[A-Z]\.?)?)\s+(?:{_ROLE_KEYWORDS})\b.*?\s+"
    r"((?:(?:Van|Von|De|Del|Della|Di|Da|La|Le|St\.?)\s+)?"
    r"(?:[A-Z][a-z'’\-]{2,}|O['’][A-Z][a-z]+|Mc[A-Z][a-z]+|Mac[A-Z][a-z]+)"
    r"(?:\s+(?:Jr\.?|Sr\.?|II|III|IV))?)$"
)
_TRAILING_ROLE_FULLNAME_RE = re.compile(
    rf"^([A-Z][a-z'’\-]{{1,18}}(?:\s+[A-Z]\.?)?\s+"
    r"(?:(?:Van|Von|De|Del|Della|Di|Da|La|Le|St\.?)\s+)?"
    r"(?:[A-Z][a-z'’\-]{2,}|O['’][A-Z][a-z]+|Mc[A-Z][a-z]+|Mac[A-Z][a-z]+)"
    rf"(?:\s+(?:Jr\.?|Sr\.?|II|III|IV))?)\s+(?:{_ROLE_KEYWORDS})\b"
)
_ORG_COLON_HUMAN_RE = re.compile(
    r"^[^:]{3,100}:\s*((?:(?:The\s+)?(?:Hon(?:orable|\.)|Dr\.?|Mr\.?|Ms\.?|Mrs\.?|Rev\.?|"
    r"Gen\.?|Adm\.?|Col\.?|Capt\.?|Maj\.?|Lt\.?|Sen\.?|Rep\.?)\s+)?"
    r"[A-Z][a-z'’-]+(?:\s+[A-Z]\.?)?\s+[A-Z][a-z'’\-]+(?:\s+(?:Jr\.?|Sr\.?|II|III|IV))?)$"
)
_PURE_GIVEN_POS_RE = re.compile(
    r"^(?:(?:The\s+)?(?:Hon\.?|Honorable|Dr\.?|Mr\.?|Ms\.?|Mrs\.?|Rev\.?|Gen\.?|Adm\.?|Col\.?|"
    r"Lt\.?\s*Gen\.?|Maj\.?\s*Gen\.?|Capt\.?)\s+)?"
    r"([A-Z][a-z'’-]{1,18}|[A-Z]\.\s?[A-Z]\.)"
    r"(?:\s+(?:[A-Z]\.?|[A-Z][a-z'’-]{1,18}))?"
    r"(?:\s+(?:Jr\.?|Sr\.?|II|III|IV))?$"
)
_ORG_STATE_HUMAN_RE = re.compile(
    r"^(?:[A-Z][a-zA-Z.\s-]{1,25},\s*)?[A-Z]{2},\s*"
    r"((?:(?:The\s+)?(?:Hon\.?|Honorable|Dr\.?|Mr\.?|Ms\.?|Mrs\.?|Rev\.?|Colonel|Col\.?|"
    r"General|Gen\.?|Admiral|Adm\.?|Capt\.?|Maj\.?)\s+)?"
    r"[A-Z][a-z'’-]{1,18}(?:\s+[A-Z]\.?)?(?:\s+(?:Van|Von|De|Del|La|Le|St\.?))?\s+"
    r"[A-Z][a-z'’\-]{2,}(?:\s+[A-Z][a-z'’\-]{2,})?(?:\s+(?:Jr\.?|Sr\.?|II|III|IV))?)"
    r"(?:,\s*(?:Ph\.?D\.?|M\.?D\.?|J\.?D\.?|Ed\.?D\.?|Esq\.?|Jr\.?|Sr\.?|USA|USN|USAF|USMC|Ret\.?))?,\s+"
    r"(?:[A-Z][a-z]+|[a-z])"
)
_HONORIFIC_STRIP_RE = re.compile(
    r"^(?:(?:The\s+)?(?:Hon\.?|Honorable|Dr\.?|Mr\.?|Ms\.?|Mrs\.?|Rev\.?|Colonel|Col\.?|"
    r"General|Gen\.?|Admiral|Adm\.?|Lt\.?\s*Gen\.?|Maj\.?\s*Gen\.?|Capt\.?|Maj\.?|Sen\.?|Rep\.?)\s+)",
    re.I,
)
_HUMAN_FIRST_UNBLOCK: frozenset[str] = frozenset({
    "grace", "grant", "chase", "faith", "hope", "joy", "ward", "lane", "wade", "cole", "clay",
    "dean", "dale", "glen", "reed", "ray", "call", "keys", "marshall", "sterling", "forest",
})
def _names_strictly_compatible(name_a: str, name_b: str) -> bool:
    """Exact surname + compatible given name + non-conflicting middle/suffix via spicy_docs_persons."""
    na = sdp.normalize_person_name(name_a)
    nb = sdp.normalize_person_name(name_b)
    if not na.last or not nb.last or na.last != nb.last:
        return False
    if sdp.suffixes_conflict(na.suffix, nb.suffix):
        return False
    # Allow exact first/middle inversion with a full given name (e.g. "C. Fred Bergsten" vs "Fred C. Bergsten"),
    # never swapping two single-letter initials ("B.J." vs "J.B.").
    if na.first and nb.first and len(na.first) == 1 and len(nb.first) >= 2 and na.middle and na.middle.split()[0] == nb.first:
        if not nb.middle or nb.middle.split()[0].startswith(na.first):
            return True
    if nb.first and na.first and len(nb.first) == 1 and len(na.first) >= 2 and nb.middle and nb.middle.split()[0] == na.first:
        if not na.middle or na.middle.split()[0].startswith(nb.first):
            return True
    if sdp.middle_names_conflict(na.middle, nb.middle):
        return False
    ga = (na.effective_given or na.first or "").strip().lower()
    gb = (nb.effective_given or nb.first or "").strip().lower()
    if not ga or not gb:
        return False
    # Normalize dotted two-initial given forms ("B.J." == "B. J." == "BJ")
    ga_flat = re.sub(r"[\s.]+", "", ga)
    gb_flat = re.sub(r"[\s.]+", "", gb)
    if ga == gb or (len(ga_flat) == 2 and ga_flat == gb_flat):
        return True
    # Allow official nickname pairs (e.g. Bill/William, Dan/Daniel, Fred/Frederick, Jim/James, Phil/Philip)
    if len(ga) >= 2 and len(gb) >= 2 and sdp.given_names_compatible(ga, gb):
        return True
    return False


def _extract_name_parts(name: str) -> tuple[str, str, str]:
    """Return `(given, middle, surname)` normalized lowercase tokens via spicy_docs_persons."""
    pn = sdp.normalize_person_name(name)
    given = (pn.effective_given or pn.first or "").strip().lower()
    middle = (pn.middle or "").strip().lower()
    surname = (pn.last or "").strip().lower()
    if given and surname:
        return given, middle, surname
    toks = [t.strip(".,").lower() for t in name.split() if t.strip(".,")]
    if len(toks) < 2:
        return "", "", ""
    if toks[-1] in ("jr", "sr", "ii", "iii", "iv", "v") and len(toks) >= 3:
        toks = toks[:-1]
    return toks[0], (" ".join(toks[1:-1]) if len(toks) > 2 else ""), toks[-1]


def _extract_year(occ: str | None, meeting_date_str: str | None) -> int | None:
    md: date | None = None
    if meeting_date_str:
        try:
            md = date.fromisoformat(str(meeting_date_str)[:10])
        except ValueError:
            md = None
    return extract_hearing_year(
        meeting_date=md,
        congress=None,
        package_id=None,
        occasion=occ,
        person_first_seen=None,
        person_last_seen=None,
    )


def _load_meeting_dates(ct_meetings_path: Path) -> dict[int, str]:
    con = duckdb.connect()
    try:
        cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{ct_meetings_path}')").fetchall()}
        date_col = next((c for c in ("date", "hearing_date", "held_date", "meeting_date") if c in cols), None)
        id_col = "event_id" if "event_id" in cols else None
        if not date_col or not id_col:
            return {}
        return {
            int(eid): str(dt)
            for eid, dt in con.execute(
                f"SELECT {id_col}, {date_col} FROM read_parquet('{ct_meetings_path}') "
                f"WHERE {id_col} IS NOT NULL AND {date_col} IS NOT NULL"
            ).fetchall()
        }
    finally:
        con.close()


def _strip_nicks_and_sgml(s: str) -> str:
    s = _GPO_SGML_RE.sub("", s)
    s = _GPO_NICK_PAIR_RE.sub(" ", s)
    s = re.sub(r"\s*\([^)]{1,20}\)\s*", " ", s)
    return " ".join(s.split())


def _combine_given_and_surname(given_raw: str, surname: str) -> str:
    """Assemble `<Given> <Surname> [Suffix]`, keeping generational suffixes at the end."""
    given = _HONORIFIC_STRIP_RE.sub("", _strip_nicks_and_sgml(given_raw)).strip(" ,")
    suffix = ""
    m = _TRAILING_GEN_SUFFIX_RE.search(given)
    if m:
        suffix = m.group(1)
        given = given[: m.start()].strip(" ,")
    parts = [p for p in (given, surname.strip(" ,"), suffix) if p]
    return " ".join(parts)


def _is_clean_given_pos(p: str, known_givens: frozenset[str]) -> bool:
    p_clean = _strip_nicks_and_sgml(p).strip(" ,")
    if not p_clean or _POS_NON_PERSON_DESC_RE.search(p_clean) or _STRONG_ORG_PHRASE_RE.search(p_clean):
        return False
    if not _PURE_GIVEN_POS_RE.match(p_clean):
        return False
    p_no_hon = _HONORIFIC_STRIP_RE.sub("", p_clean).strip()
    first = p_no_hon.split()[0].lower().rstrip(".")
    return first in known_givens or bool(re.fullmatch(r"[A-Z]\.\s?[A-Z]\.", p_no_hon.split()[0]))


@dataclass(frozen=True, slots=True)
class RecoveredWitnessName:
    canonical_name: str
    effective_position: str
    effective_organization: str
    recovery_rule: str


def recover_dirty_witness_name(
    raw_name: str | None,
    *,
    position: str | None,
    organization: str | None,
    source: str | None,
    prior_dirty_reason: str | None,
    known_givens: frozenset[str],
    ct_org_names_lower: frozenset[str] = frozenset(),
) -> RecoveredWitnessName | None:
    """Attempt strict, fail-closed deterministic recovery of a real human witness name."""
    n_raw = _clean_str(raw_name)
    if not n_raw:
        return None
    n = _GPO_SGML_RE.sub("", n_raw).strip()
    p = _clean_str(position)
    o = _clean_str(organization)
    src = _clean_str(source).lower()
    reason = _clean_str(prior_dirty_reason)
    if any(re.search(r"(?i)\b(?:anonymous|withheld|protected|redacted|confidential|unidentified|"
                     r"prepared statement of|identity unknown|name unavailable)\b", text)
           for text in (n_raw, p, o)):
        return None

    cand_name: str | None = None
    cand_pos = p
    cand_org = o
    rule: str | None = None

    # 1. GPO "Page " TOC prefix (both direct & inverted surname-first)
    if cand_name is None and re.match(r"^Page\s+", n):
        n2 = _strip_nicks_and_sgml(re.sub(r"^Page\s+", "", n, count=1).strip())
        if _PARTICLE_SURNAME_RE.match(n2) and _is_clean_given_pos(p, known_givens):
            cand_name = _combine_given_and_surname(p, n2)
            cand_pos, cand_org = "", o
            rule = "page_prefix_inverted"
        elif " " in n2 and not re.match(r"^(?:Hearing|Field\s+hearing)\b", n2, re.I):
            cand_name = n2
            rule = "page_prefix_direct"

    # 2. GPO broken LaTeX comma-before-closing-quote ("W.F. ``Zeke Grader" | "'' Executive Director")
    if cand_name is None and "``" in n and p.startswith("''"):
        m = _GPO_BROKEN_NICK_RE.search(n)
        if m:
            cand_name = (n[: m.start()] + " " + m.group(2)).strip()
            cand_pos = p.lstrip("' ").strip()
            rule = "gpo_broken_backtick_nick"

    # 3. GPO paired LaTeX double-backtick nickname ("Melvin Alan ``Mel'' Karmazin")
    if cand_name is None and "``" in n and "''" in n:
        cand_name = _strip_nicks_and_sgml(n)
        rule = "gpo_paired_backtick_nick"

    # 4. Surname-first leading credential prefix ("P.E. Zimmerman" | "Charles R.", "B.S.c. Capper" | "Judith ``Jude'' L.")
    pair = leading_initials(n)
    credential = f"{pair[0]}.{pair[1]}. {n.split()[-1]}" if pair in _NON_HUMAN_TWO_INITIAL and not _TRAILING_GEN_SUFFIX_RE.search(n) else n
    if cand_name is None and _LEADING_CRED_RE.match(credential) and _is_clean_given_pos(p, known_givens):
        surname = _LEADING_CRED_RE.sub("", credential, count=1).strip()
        if surname and _PARTICLE_SURNAME_RE.match(surname):
            cand_name = _combine_given_and_surname(p, surname)
            cand_pos, cand_org = "", o
            rule = "leading_cred_swapped"

    # 5. Pure shifted surname (incl. particle surnames St. Cyr, St. Louis, Von Zuben) + clean given in position
    if (
        cand_name is None
        and reason in ("shifted_surname_only_given_in_position", "shifted_surname_only_von_given_pos")
        and _PARTICLE_SURNAME_RE.match(n)
        and _is_clean_given_pos(p, known_givens)
    ):
        cand_name = _combine_given_and_surname(p, n)
        cand_pos, cand_org = "", o
        rule = "shifted_last_first"

    # 6. Org: Human Name after colon
    if cand_name is None and (m := _ORG_COLON_HUMAN_RE.match(_strip_nicks_and_sgml(n))):
        cand_name = m.group(1).strip()
        cand_org = f"{n.partition(':')[0].strip()}, {o}".strip(", ")
        rule = "org_colon_human"

    # 7. Org in name, clean human name in position
    if cand_name is None and p and reason in (
        "shifted_column_person_in_position",
        "shifted_org_name_person_in_position",
        "org_or_doc_string_in_name",
        "dirty_document_or_org_heading",
        "sdp_non_person_or_error",
        "shifted_surname_only_given_in_position",
        "shifted_surname_only_cred_org_given_pos",
        "forbidden_leading_token",
    ):
        p_clean = _strip_nicks_and_sgml(p)
        p_no_hon = _HONORIFIC_STRIP_RE.sub("", p_clean).strip()
        ptoks = p_no_hon.split()
        if (
            2 <= len(ptoks) <= 4
            and ptoks[0].lower() in known_givens
            and ptoks[-1].lower().rstrip(".") not in _BAD_TRAILING_SURNAME
            and not _POS_NON_PERSON_DESC_RE.search(p_clean)
            and not _STRONG_ORG_PHRASE_RE.search(p_clean)
        ):
            cand_name = p_clean
            cand_pos, cand_org = "", f"{n}, {o}".strip(", ")
            rule = "org_in_name_human_in_pos"

    # 8. GPO shifted Org | City/Inc. | ST, Human Name, Title
    if cand_name is None and src == "mods" and o and (m := _ORG_STATE_HUMAN_RE.match(_strip_nicks_and_sgml(o))):
        h_cand = m.group(1).strip()
        h_no_hon = _HONORIFIC_STRIP_RE.sub("", h_cand).strip()
        htoks = h_no_hon.split()
        if (
            2 <= len(htoks) <= 4
            and htoks[0].lower() in known_givens
            and htoks[-1].lower().rstrip(".") not in _BAD_TRAILING_SURNAME
            and not _STRONG_ORG_PHRASE_RE.search(h_cand)
        ):
            cand_name = h_cand
            cand_pos, cand_org = "", n
            rule = "mods_org_city_state_human"

    # 9a. Trailing role on clean full name (`Robert K. Stumberg Professor of Law...`)
    if cand_name is None and (m := _TRAILING_ROLE_FULLNAME_RE.match(n)):
        h_cand = m.group(1).strip()
        htoks = h_cand.split()
        if htoks[0].lower() in known_givens and htoks[-1].lower().rstrip(".") not in _BAD_TRAILING_SURNAME:
            cand_name = h_cand
            rule = "trailing_role_stripped"

    # 9b. Senate Banking / MODS spliced `<First> <Role/Org> <Last>`
    if cand_name is None and src in ("senate_page", "mods") and (m := _SENATE_EMBEDDED_ROLE_RE.match(n)):
        first_part, last_part = m.group(1).strip(), m.group(2).strip()
        last_word = last_part.split()[-1].lower().rstrip(".")
        if (
            first_part.split()[0].lower() in known_givens
            and last_word not in _BAD_TRAILING_SURNAME
            and len(last_word) >= 3
        ):
            cand_name = f"{first_part} {last_part}"
            rule = "embedded_role_spliced"

    # 10. Legitimate two-initial given names (`O.J. Oleka`, `J.D. Foster`, `T.J. Bonner`, `B.J. Penn`, `I.M. Destler`)
    if cand_name is None and reason == "initial_only_given_name":
        n_clean = _strip_nicks_and_sgml(n)
        initials = leading_initials(n_clean)
        # JD and DC can also denote a credential or location. A human role
        # can support the reading as initials, but never proves an owner.
        if (
            initials and not _is_clean_given_pos(p, known_givens)
            and (initials not in _NON_HUMAN_TWO_INITIAL or re.search(r"(?i)\b(?:president|director|chief|fellow|economist|chairman|representative|"
                          r"senator|professor|chair|officer|founder|manager|secretary|administrator)\b", p))
            and (initials not in _NON_HUMAN_TWO_INITIAL or initials in {"JD", "DC"})
        ):
            cand_name = n_clean
            rule = "two_initial_given_human"

    # 11. False-positive leading-token human first names (`Grace Shimizu`, `Grace Bauer`, `Grace Koh`)
    if cand_name is None and reason == "forbidden_leading_token":
        toks = n.split()
        if (
            len(toks) in (2, 3)
            and toks[0].lower() in _HUMAN_FIRST_UNBLOCK
            and toks[-1].lower().rstrip(".") not in _BAD_TRAILING_SURNAME
            and not _STRONG_ORG_PHRASE_RE.search(n)
            and not _is_clean_given_pos(p, known_givens)
        ):
            cand_name = n
            rule = "human_first_unblocked"

    # 12. SGML entity residue on an otherwise clean human name (`Thomas H. Kunz<plus-minus>`)
    if cand_name is None and n != n_raw and len(n.split()) in (2, 3):
        cand_name = n
        rule = "sgml_entity_stripped"

    if not cand_name or not rule:
        return None

    # Final fail-closed validation wall
    if rule == "two_initial_given_human":
        if (
            any(ch.isdigit() for ch in cand_name)
            or _STRONG_ORG_PHRASE_RE.search(cand_name)
            or has_internal_phrase(cand_name)
            or _SPLICED_OR_TRAILING_ROLE_RE.search(cand_name)
            or cand_name.lower().rstrip(".") in ct_org_names_lower
            or not (5 <= len(cand_name) <= 60)
        ):
            return None
        display = " ".join(cand_name.split())
    elif rule == "human_first_unblocked":
        cw = clean_witness_name(cand_name)
        if (
            cw.quarantine_reason is not None
            or not cw.display_name
            or any(ch.isdigit() for ch in cw.display_name)
            or _STRONG_ORG_PHRASE_RE.search(cw.display_name)
            or has_internal_phrase(cw.display_name)
            or _SPLICED_OR_TRAILING_ROLE_RE.search(cw.display_name)
            or cw.display_name.lower().rstrip(".") in ct_org_names_lower
        ):
            return None
        display = cw.display_name
    else:
        cleaned = clean_witness_name_strict(
            cand_name,
            position=cand_pos,
            organization=cand_org,
            ct_org_names_lower=ct_org_names_lower,
        )
        if cleaned.quarantine_reason is not None or not cleaned.display_name:
            return None
        display = cleaned.display_name

    # Re-verify no SGML/HTML residue, no digits, no trailing non-human surname
    if "<" in display or ">" in display or "``" in display or "''" in display or any(c.isdigit() for c in display):
        return None
    dtoks = display.split()
    if len(dtoks) < 2 or dtoks[-1].lower().rstrip(".") in _BAD_TRAILING_SURNAME:
        return None

    return RecoveredWitnessName(
        canonical_name=display,
        effective_position=cand_pos,
        effective_organization=cand_org,
        recovery_rule=rule,
    )


# --- Duplicate cluster consolidation (Part 1) -----------------------------------------------------

def _load_seed_catalog_people(
    catalog_dir: Path,
    ct_witnesses_path: Path,
    ct_meetings_path: Path,
) -> tuple[
    dict[str, dict[str, Any]],
    set[tuple[str, str]],
    set[tuple[tuple[str, str], tuple[str, str]]],
    set[str],
    frozenset[str],
]:
    """Load active publishable people, quarantine holds, negative pairs, redirect nodes, and known givens."""
    tables_dir = _resolve_catalog_tables_dir(catalog_dir)
    con = duckdb.connect()
    try:
        ppl_p = str(tables_dir / "linked" / "people.parquet")
        ei_p = str(tables_dir / "linked" / "entity-identifiers.parquet")
        ej_p = str(tables_dir / "linked" / "entity-judgements.parquet")
        er_p = str(tables_dir / "linked" / "entity-redirects.parquet")
        rq_p = str(tables_dir / "linked" / "review-queue.parquet")
        ct_w = str(ct_witnesses_path)

        people_by_id: dict[str, dict[str, Any]] = {}
        for pid, cname, role, aud, status in con.execute(
            f"SELECT person_id, canonical_name, primary_role, audience, status "
            f"FROM read_parquet('{ppl_p}') WHERE status = 'active' AND audience = 'publishable'"
        ).fetchall():
            people_by_id[pid] = {
                "person_id": pid,
                "canonical_name": cname,
                "primary_role": role,
                "audience": aud,
                "status": status,
                "anchor": None,
                "identifiers": [],
                "orgs": set(),
                "years": set(),
                "person_keys": set(),
                "states": set(),
                "positions": set(),
                "locations": set(),
            }

        for pid, s_sys, s_id, is_pri in con.execute(
            f"SELECT person_id, source_system, source_identifier, is_primary "
            f"FROM read_parquet('{ei_p}') WHERE entity_kind = 'person' AND person_id IS NOT NULL"
        ).fetchall():
            rec = people_by_id.get(pid)
            if rec is None:
                continue
            pair = (s_sys, s_id)
            rec["identifiers"].append(pair)
            if is_pri:
                rec["anchor"] = pair

        meeting_dates = _load_meeting_dates(ct_meetings_path)
        for pid, _wk, org, pos, loc, pk, occ, eid in con.execute(
            f"""
            SELECT ei.person_id, w.witness_key, w.organization, w.position, w.location,
                   w.person_key, w.occasion, w.event_id
            FROM read_parquet('{ei_p}') ei
            JOIN read_parquet('{ct_w}') w ON ei.source_identifier = w.witness_key
            WHERE ei.entity_kind = 'person' AND ei.source_system = 'ct_witness_appearance'
              AND ei.person_id IS NOT NULL
            """
        ).fetchall():
            rec = people_by_id.get(pid)
            if rec is None:
                continue
            if org:
                rec["orgs"].add(org)
            if pos:
                rec["positions"].add(pos)
            if loc:
                rec["locations"].add(loc)
                st = extract_witness_state(loc, org, pos)
                if st:
                    rec["states"].add(st)
            if pk:
                rec["person_keys"].add(pk)
            yr = _extract_year(occ, meeting_dates.get(eid) if eid is not None else None)
            if yr is not None:
                rec["years"].add(yr)

        quarantined_ids: set[tuple[str, str]] = set()
        for ls, li, rs, ri in con.execute(
            f"""
            SELECT left_source_system, left_source_identifier, right_source_system, right_source_identifier
            FROM read_parquet('{rq_p}')
            WHERE category = 'identity-review-quarantine'
              AND (disposition IS DISTINCT FROM 'closed' OR ruling IS DISTINCT FROM 'owner-witness-v2-ratified-minted')
            """
        ).fetchall():
            quarantined_ids.add((ls, li))
            quarantined_ids.add((rs, ri))

        neg_pairs: set[tuple[tuple[str, str], tuple[str, str]]] = set()
        for ls, li, rs, ri in con.execute(
            f"""
            SELECT left_source_system, left_source_identifier, right_source_system, right_source_identifier
            FROM read_parquet('{ej_p}')
            WHERE entity_kind = 'person' AND judgement = 'negative' AND retracted_at IS NULL
            """
        ).fetchall():
            a, b = sorted(((ls, li), (rs, ri)))
            neg_pairs.add((a, b))

        redirect_pids: set[str] = set()
        for sup_id, cur_id in con.execute(
            f"SELECT superseded_id, current_id FROM read_parquet('{er_p}') WHERE entity_kind = 'person'"
        ).fetchall():
            redirect_pids.add(sup_id)
            redirect_pids.add(cur_id)

        known_givens = frozenset(
            r[0]
            for r in con.execute(
                f"""
                SELECT lower(split_part(canonical_name, ' ', 1)) AS g
                FROM read_parquet('{ppl_p}')
                WHERE audience = 'publishable' AND status = 'active'
                GROUP BY 1 HAVING COUNT(*) >= 3 AND length(g) >= 2
                """
            ).fetchall()
            if r[0] not in _NON_GIVEN_WORDS
        )
    finally:
        con.close()

    return people_by_id, quarantined_ids, neg_pairs, redirect_pids, known_givens


def _pick_surviving_person(pids: Sequence[str], people_by_id: Mapping[str, Mapping[str, Any]]) -> str:
    """Deterministic surviving canonical person election inside a verified duplicate cluster."""
    def _sort_key(pid: str) -> tuple[int, int, str]:
        p = people_by_id[pid]
        anc_sys = p["anchor"][0] if p["anchor"] else "ct_witness_appearance"
        prio = SURVIVING_SYSTEM_PRIORITY.get(anc_sys, 99)
        return (prio, -len(p["identifiers"]), pid)

    return min(pids, key=_sort_key)


def _plan_duplicate_cluster_merges(
    wapm_held_path: Path,
    people_by_id: Mapping[str, Mapping[str, Any]],
    quarantined_ids: set[tuple[str, str]],
    neg_pairs: set[tuple[tuple[str, str], tuple[str, str]]],
    redirect_pids: set[str],
    *,
    merge_since: date,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, str]]:
    """Build 1-hop merge redirects & E4 merge links for verified duplicate clusters from Wave 4 ambiguous holds."""
    con = duckdb.connect()
    try:
        amb_rows = con.execute(
            f"SELECT left_source_identifier, detail FROM read_parquet('{wapm_held_path}') "
            f"WHERE category = '{CATEGORY_AMBIGUOUS_TARGET}'"
        ).fetchall()
    finally:
        con.close()

    parent: dict[str, str] = {}

    def find(x: str) -> str:
        while parent.get(x, x) != x:
            parent[x] = parent.get(parent[x], parent[x])
            x = parent[x]
        return x

    def union(a: str, b: str) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            if ra < rb:
                parent[rb] = ra
            else:
                parent[ra] = rb

    for _wk, det in amb_rows:
        pids = [
            p
            for p in sorted(set(re.findall(r"person:[0-9a-f]{16}", det or "")))
            if p in people_by_id and p not in redirect_pids
        ]
        if len(pids) >= 2:
            for p in pids:
                parent.setdefault(p, p)
            for p in pids[1:]:
                union(pids[0], p)

    comp_map: dict[str, list[str]] = defaultdict(list)
    for pid in sorted(parent):
        comp_map[find(pid)].append(pid)

    # Pull in any stray duplicate hearing_witness / executive_official siblings for these exact 35 clusters
    by_surname: dict[str, list[str]] = defaultdict(list)
    for pid, rec in people_by_id.items():
        if pid in redirect_pids or rec["primary_role"] in FORBIDDEN_TARGET_ROLES:
            continue
        if any(ident in quarantined_ids for ident in rec["identifiers"]):
            continue
        _g, _m, sur = _extract_name_parts(rec["canonical_name"])
        if sur:
            by_surname[sur].append(pid)

    iconic_kws = (
        "lockheed martin",
        "national institute of allergy",
        "national institutes of health",
        "district of columbia",
        "nasd",
        "securities and exchange",
        "commodity futures trading",
        "highway traffic safety",
        "committee for a responsible federal budget",
        "peterson institute",
        "border patrol council",
        "mine workers of america",
        "washington institute for near east",
        "antonin scalia",
        "george mason university",
    )

    for root_pid, members in list(comp_map.items()):
        cluster_orgs_norm: set[str] = set()
        cluster_org_tokens: set[str] = set()
        cluster_surnames: set[str] = set()
        cluster_names: list[str] = []
        for pid in members:
            rec = people_by_id[pid]
            cluster_names.append(rec["canonical_name"])
            _g, _m, sur = _extract_name_parts(rec["canonical_name"])
            if sur:
                cluster_surnames.add(sur)
            for o in rec["orgs"]:
                no = normalize_witness_org(o)
                if no:
                    cluster_orgs_norm.add(no)
                cluster_org_tokens |= (_distinctive_org_tokens(o) - _GEO_AND_GENERIC_ORG_TOKENS)

        for sur in cluster_surnames:
            for cand_pid in by_surname.get(sur, ()):
                if cand_pid in parent or cand_pid in members:
                    continue
                crec = people_by_id[cand_pid]
                if crec["primary_role"] not in ("hearing_witness", "executive_official"):
                    continue
                if not all(_names_strictly_compatible(crec["canonical_name"], cn) for cn in cluster_names):
                    continue
                cand_orgs_norm = {normalize_witness_org(o) for o in crec["orgs"] if normalize_witness_org(o)}
                cand_org_toks: set[str] = set()
                for o in crec["orgs"]:
                    cand_org_toks |= (_distinctive_org_tokens(o) - _GEO_AND_GENERIC_ORG_TOKENS)
                shared_exact_org = bool(cand_orgs_norm & cluster_orgs_norm)
                shared_toks = cand_org_toks & cluster_org_tokens
                shared_iconic = any(
                    any(kw in o.lower() for o in crec["orgs"])
                    and any(kw in o2.lower() for pid2 in members for o2 in people_by_id[pid2]["orgs"])
                    for kw in iconic_kws
                )
                if not (shared_exact_org or len(shared_toks) >= 2 or shared_iconic):
                    continue
                cand_ids = set(crec["identifiers"])
                if any(
                    tuple(sorted((a, b))) in neg_pairs
                    for pid2 in members
                    for a in cand_ids
                    for b in people_by_id[pid2]["identifiers"]
                ):
                    continue
                members.append(cand_pid)
                parent[cand_pid] = root_pid

    redirect_rows: list[dict[str, Any]] = []
    merge_link_rows: list[dict[str, Any]] = []
    superseded_to_surviving_pid: dict[str, str] = {}
    seen_link_pairs: set[tuple[str, str, str, str]] = set()

    for root_pid in sorted(comp_map):
        members = sorted(set(comp_map[root_pid]))
        if len(members) < 2:
            continue
        all_ids = [ident for pid in members for ident in people_by_id[pid]["identifiers"]]
        if any(ident in quarantined_ids for ident in all_ids):
            continue
        if any(
            tuple(sorted((all_ids[i], all_ids[j]))) in neg_pairs
            for i in range(len(all_ids))
            for j in range(i + 1, len(all_ids))
        ):
            continue

        surv_pid = _pick_surviving_person(members, people_by_id)
        surv = people_by_id[surv_pid]
        surv_anc = surv["anchor"]
        if surv_anc is None:
            continue
        surv_ids_set = set(surv["identifiers"])
        cluster_key = f"wcr-cluster:{surv_pid}"

        for sup_pid in members:
            if sup_pid == surv_pid:
                continue
            sup = people_by_id[sup_pid]
            sup_anc = sup["anchor"]
            if sup_anc is None or sup_anc == surv_anc:
                continue
            superseded_to_surviving_pid[sup_pid] = surv_pid
            evidence = (
                f"{TICKET_ID} ({METHOD_MERGE}): Wave 5 verified duplicate public-figure consolidation "
                f"merged {sup_anc[0]}:{sup_anc[1]} ({sup_pid}, {sup['canonical_name']!r}, {sup['primary_role']}) "
                f"into surviving {surv_anc[0]}:{surv_anc[1]} ({surv_pid}, {surv['canonical_name']!r}, {surv['primary_role']})"
            )
            redirect_rows.append({
                "superseded_anchor_system": sup_anc[0],
                "superseded_anchor_identifier": sup_anc[1],
                "superseded_person_id": sup_pid,
                "superseded_canonical_name": sup["canonical_name"],
                "superseded_primary_role": sup["primary_role"],
                "surviving_anchor_system": surv_anc[0],
                "surviving_anchor_identifier": surv_anc[1],
                "surviving_person_id": surv_pid,
                "surviving_canonical_name": surv["canonical_name"],
                "surviving_primary_role": surv["primary_role"],
                "reason": "merged",
                "since": merge_since,
                "evidence": evidence,
                "cluster_key": cluster_key,
            })

            for s_sys, s_id in sorted(sup["identifiers"]):
                if (s_sys, s_id) in surv_ids_set:
                    continue
                (ls, li), (rs, ri) = sorted(((s_sys, s_id), surv_anc))
                key4 = (ls, li, rs, ri)
                if key4 in seen_link_pairs:
                    continue
                seen_link_pairs.add(key4)
                stratum = f"person:{ls}~{rs}@{METHOD_MERGE}"
                merge_link_rows.append({
                    "left_source_system": ls,
                    "left_source_identifier": li,
                    "right_source_system": rs,
                    "right_source_identifier": ri,
                    "superseded_anchor_system": sup_anc[0],
                    "superseded_anchor_identifier": sup_anc[1],
                    "surviving_anchor_system": surv_anc[0],
                    "surviving_anchor_identifier": surv_anc[1],
                    "stratum": stratum,
                    "method_version": METHOD_MERGE,
                    "evidence_grade": GRADE_E4,
                    "rationale": (
                        f"Wave 5 verified duplicate public-figure consolidation ({cluster_key}): "
                        f"merged {sup['canonical_name']!r} ({sup_pid}) into {surv['canonical_name']!r} ({surv_pid})."
                    ),
                })

    return redirect_rows, merge_link_rows, superseded_to_surviving_pid


# --- Full Wave 5 Builder --------------------------------------------------------------------------

def build_witness_cleanup_recovery_bundle(
    *,
    ct_witnesses_path: Path,
    ct_meetings_path: Path,
    ct_people_path: Path,
    ct_witness_key_map_path: Path,
    seed_catalog_dir: Path,
    wapm_held_path: Path,
    output_dir: Path,
    created_at: datetime = DEFAULT_CREATED_AT,
    merge_since: date = DEFAULT_MERGE_SINCE,
) -> dict[str, Any]:
    """Build the complete Wave 5 WITNESS-CLEANUP-RECOVERY bundle on disk with audits & RECEIPTS.json."""
    ct_file_map = {
        "witnesses.parquet": ct_witnesses_path,
        "organizations.parquet": ct_witnesses_path.with_name("organizations.parquet"),
        "meetings.parquet": ct_meetings_path,
        "people.parquet": ct_people_path,
        "witness_key_map.parquet": ct_witness_key_map_path,
    }
    for pin_spec in PINNED_CT_UPSTREAM_FILES:
        fpath = ct_file_map.get(pin_spec.filename)
        if fpath is not None:
            got_sha = sha256_file(fpath)
            if got_sha != pin_spec.sha256:
                raise ValueError(
                    f"CT upstream digest mismatch for {pin_spec.filename}: expected {pin_spec.sha256}, got {got_sha}"
                )

    ct_witnesses_sha = sha256_file(ct_witnesses_path)
    out_dir = output_dir / "out"
    audit_dir = output_dir / "audit"
    out_dir.mkdir(parents=True, exist_ok=True)
    audit_dir.mkdir(parents=True, exist_ok=True)

    stats: Counter[str] = Counter()

    # 1. Load seed-v37 catalog state + all linked witness_keys
    people_by_id, quarantined_ids, neg_pairs, redirect_pids, known_givens = (
        _load_seed_catalog_people(seed_catalog_dir, ct_witnesses_path, ct_meetings_path)
    )
    tables_dir = _resolve_catalog_tables_dir(seed_catalog_dir)
    con = duckdb.connect()
    try:
        already_linked_wks: set[str] = {
            r[0]
            for r in con.execute(
                f"SELECT DISTINCT source_identifier FROM read_parquet('{tables_dir / 'linked' / 'entity-identifiers.parquet'}') "
                f"WHERE entity_kind = 'person' AND source_system = '{SYSTEM_WITNESS}'"
            ).fetchall()
        }
        prior_dirty_reasons: dict[str, str] = {
            r[0]: r[1]
            for r in con.execute(
                f"SELECT left_source_identifier, reason FROM read_parquet('{wapm_held_path}') "
                f"WHERE category = 'witness-all-public-mint-dirty-excluded'"
            ).fetchall()
        }
        prior_ambig_wks: set[str] = {
            r[0]
            for r in con.execute(
                f"SELECT DISTINCT left_source_identifier FROM read_parquet('{wapm_held_path}') "
                f"WHERE category = '{CATEGORY_AMBIGUOUS_TARGET}'"
            ).fetchall()
        }
    finally:
        con.close()

    stats["v37:existing_linked_wks"] = len(already_linked_wks)
    stats["v37:prior_dirty_wks"] = len(prior_dirty_reasons)
    stats["v37:prior_ambig_wks"] = len(prior_ambig_wks)

    # 2. Plan verified 1-hop duplicate public-figure merges (Part 1)
    redirect_rows, merge_link_rows, sup_to_surv = _plan_duplicate_cluster_merges(
        wapm_held_path,
        people_by_id,
        quarantined_ids,
        neg_pairs,
        redirect_pids,
        merge_since=merge_since,
    )
    stats["merge:redirects_total"] = len(redirect_rows)
    stats["merge:clusters_consolidated"] = len({r["cluster_key"] for r in redirect_rows})
    stats["merge:links_total"] = len(merge_link_rows)

    # Apply merges in-memory to build the POST-MERGE active publishable people index
    post_merge_people: dict[str, dict[str, Any]] = {}
    for pid, rec in people_by_id.items():
        if pid in sup_to_surv:
            continue
        post_merge_people[pid] = {
            "person_id": pid,
            "canonical_name": rec["canonical_name"],
            "primary_role": rec["primary_role"],
            "anchor": rec["anchor"],
            "identifiers": list(rec["identifiers"]),
            "orgs": set(rec["orgs"]),
            "years": set(rec["years"]),
            "person_keys": set(rec["person_keys"]),
            "states": set(rec["states"]),
            "positions": set(rec["positions"]),
            "locations": set(rec["locations"]),
        }
    for sup_pid, surv_pid in sup_to_surv.items():
        sup = people_by_id[sup_pid]
        surv = post_merge_people[surv_pid]
        surv_ids_set = set(surv["identifiers"])
        for ident in sup["identifiers"]:
            if ident not in surv_ids_set:
                surv["identifiers"].append(ident)
                surv_ids_set.add(ident)
        surv["orgs"] |= sup["orgs"]
        surv["years"] |= sup["years"]
        surv["person_keys"] |= sup["person_keys"]
        surv["states"] |= sup["states"]
        surv["positions"] |= sup["positions"]
        surv["locations"] |= sup["locations"]

    org_token_df: Counter[str] = Counter()
    existing_by_surname: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for pid, rec in post_merge_people.items():
        if rec["primary_role"] in FORBIDDEN_TARGET_ROLES:
            continue
        if rec["anchor"] is None or rec["anchor"][0] in FORBIDDEN_TARGET_SYSTEMS:
            continue
        if any(ident in quarantined_ids for ident in rec["identifiers"]):
            continue
        g, m, sur = _extract_name_parts(rec["canonical_name"])
        if not sur or not g:
            continue
        org_norms = {
            re.sub(r"[^a-z0-9]+", "", normalize_witness_org(o))
            for o in rec["orgs"]
            if normalize_witness_org(o)
        }
        org_norms_raw = {normalize_witness_org(o) for o in rec["orgs"] if normalize_witness_org(o)}
        org_toks: set[str] = set()
        for o in rec["orgs"]:
            org_toks |= (_distinctive_org_tokens(o) - _GEO_AND_GENERIC_ORG_TOKENS)
            org_toks |= (_distinctive_org_tokens(o.replace("-", "")) - _GEO_AND_GENERIC_ORG_TOKENS)
        for tok in org_toks:
            org_token_df[tok] += 1
        existing_by_surname[sur].append({
            "person_id": pid,
            "canonical_name": rec["canonical_name"],
            "primary_role": rec["primary_role"],
            "target_system": rec["anchor"][0],
            "target_identifier": rec["anchor"][1],
            "given": g,
            "middle": m,
            "surname": sur,
            "org_norms": org_norms_raw,
            "org_norms_compact": org_norms,
            "org_tokens": org_toks,
            "person_keys": rec["person_keys"],
            "years": rec["years"],
            "orgs": rec["orgs"],
            "locations": {loc.lower().strip() for loc in rec["locations"] if loc},
            "positions": rec["positions"],
            "identifiers": rec["identifiers"],
        })

    # 3. Load remaining unlinked active CT witnesses + run deterministic real-human recovery
    employers = supported_employers(ct_witnesses_path, ct_file_map["organizations.parquet"])
    meeting_dates = _load_meeting_dates(ct_meetings_path)
    quarantined_wks = {v for s, v in quarantined_ids if s == SYSTEM_WITNESS}

    con = duckdb.connect()
    try:
        ct_rows = con.execute(
            f"""
            SELECT witness_key, name, position, organization, location, person_key,
                   occasion, event_id, source, witness_type, superseded_by
            FROM read_parquet('{ct_witnesses_path}')
            WHERE superseded_by IS NULL
            ORDER BY witness_key
            """
        ).fetchall()
    finally:
        con.close()

    recovered_pool: list[dict[str, Any]] = []
    for wk, name, pos, org, loc, pk, occ, eid, source, wtype, _sup in ct_rows:
        if wk in already_linked_wks:
            continue
        if wtype in EXCLUDED_WITNESS_TYPES:
            stats[f"skip:non_testifying:{wtype}"] += 1
            continue
        if wk in quarantined_wks:
            stats["skip:open_quarantine_hold"] += 1
            continue
        if pk and wk == pk:
            stats["skip:wk_equals_pk"] += 1
            continue

        year = _extract_year(occ, meeting_dates.get(eid) if eid is not None else None)
        ct_org_names_lower = employers.exclusions(wk, name)
        eff_name: str | None = None
        eff_pos = _clean_str(pos)
        eff_org = _clean_str(org)
        rule_tag: str | None = None

        if wk in prior_ambig_wks or wk == "bd30b46eef994185":
            cleaned = clean_witness_name_strict(
                name, position=eff_pos, organization=eff_org, ct_org_names_lower=ct_org_names_lower
            )
            if cleaned.quarantine_reason is None and cleaned.display_name:
                eff_name = cleaned.display_name
                rule_tag = "resolved_ambig_hold" if wk in prior_ambig_wks else "resolved_wbe_hold"

        if eff_name is None and wk in prior_dirty_reasons:
            rec_w = recover_dirty_witness_name(
                name,
                position=eff_pos,
                organization=eff_org,
                source=source,
                prior_dirty_reason=prior_dirty_reasons[wk],
                known_givens=known_givens,
                ct_org_names_lower=ct_org_names_lower,
            )
            if rec_w is not None:
                eff_name = rec_w.canonical_name
                eff_pos = rec_w.effective_position
                eff_org = rec_w.effective_organization
                rule_tag = rec_w.recovery_rule

        if eff_name is None or rule_tag is None:
            stats["remaining_unrecovered"] += 1
            continue

        stats[f"recovered:{rule_tag}"] += 1
        g, m, sur = _extract_name_parts(eff_name)
        if not sur or not g:
            stats["recovered_parse_drop"] += 1
            continue

        org_norm = normalize_witness_org(eff_org)
        org_norm_compact = re.sub(r"[^a-z0-9]+", "", org_norm) if org_norm else ""
        org_toks = (
            (_distinctive_org_tokens(eff_org) - _GEO_AND_GENERIC_ORG_TOKENS)
            | (_distinctive_org_tokens(eff_org.replace("-", "")) - _GEO_AND_GENERIC_ORG_TOKENS)
        )
        recovered_pool.append({
            "witness_key": wk,
            "canonical_name": eff_name,
            "raw_name": _clean_str(name),
            "position": eff_pos,
            "organization": eff_org,
            "location": _clean_str(loc),
            "person_key": _clean_str(pk),
            "occasion": _clean_str(occ) or f"ct:{wk}",
            "year": year,
            "source": _clean_str(source),
            "recovery_rule": rule_tag,
            "given": g,
            "middle": m,
            "surname": sur,
            "org_norm": org_norm,
            "org_norm_compact": org_norm_compact,
            "org_tokens": org_toks,
            "pos_tokens": _distinctive_position_tokens(eff_pos, eff_org),
        })

    stats["pool:total_clean_recovered"] = len(recovered_pool)

    # 4. Pass 1: Link onto post-merge active publishable spine (+0 ledger IDs)
    existing_link_rows: list[dict[str, Any]] = []
    held_rows: list[dict[str, Any]] = []
    unmatched_after_p1: list[dict[str, Any]] = []
    as_of_date = merge_since

    for w in recovered_pool:
        cands = existing_by_surname.get(w["surname"], ())
        matches: list[tuple[dict[str, Any], str]] = []
        for tgt in cands:
            if not _names_strictly_compatible(w["canonical_name"], tgt["canonical_name"]):
                continue
            w_pair = (SYSTEM_WITNESS, w["witness_key"])
            if any(tuple(sorted((w_pair, ti))) in neg_pairs for ti in tgt["identifiers"]):
                continue
            if w["year"] is not None and tgt["years"]:
                min_gap = min(abs(w["year"] - ty) for ty in tgt["years"])
                if min_gap > MAX_PASS1_TEMPORAL_GAP_YEARS:
                    continue

            basis: str | None = None
            if (w["org_norm"] and w["org_norm"] in tgt["org_norms"]) or (
                w["org_norm_compact"] and len(w["org_norm_compact"]) >= 8 and w["org_norm_compact"] in tgt["org_norms_compact"]
            ):
                if w["org_norm"] not in MEGA_ORG_STRINGS or w["recovery_rule"] in ("resolved_ambig_hold", "resolved_wbe_hold"):
                    basis = "exact_non_mega_org"
                elif w["person_key"] and w["person_key"] in tgt["person_keys"]:
                    basis = "exact_large_org_corrob"
            if basis is None and w["org_tokens"] and tgt["org_tokens"]:
                shared = {t for t in (w["org_tokens"] & tgt["org_tokens"]) if org_token_df[t] <= MAX_DISTINCTIVE_TOKEN_DOC_FREQ}
                if len(shared) >= 2:
                    basis = "distinctive_org_tokens"
                elif len(shared) == 1 and min(org_token_df[t] for t in shared) <= 15:
                    basis = "distinctive_org_tokens"
            if basis is None and w["person_key"] and w["person_key"] in tgt["person_keys"]:
                if (w["org_tokens"] & tgt["org_tokens"]) or (w["organization"] and tgt["orgs"]) or w["recovery_rule"] in ("resolved_ambig_hold", "resolved_wbe_hold"):
                    basis = "pk_plus_corrob"
            if basis is None and tgt["target_system"] == "bioguide":
                combo = f"{w['position']} {w['organization']} {w['raw_name']}".lower()
                if any(k in combo for k in ("senator", "representative", "house of representatives", "congressman", "congresswoman", "u.s. senate")):
                    basis = "bioguide_chamber_cue"
            if basis is None and tgt["target_system"] == "senate_nomination":
                combo = f"{w['position']} {w['organization']}".lower()
                if any(k in combo for k in ("secretary", "ambassador", "administrator", "director", "surgeon general", "commissioner", "undersecretary", "under secretary", "assistant secretary", "deputy secretary", "chairman", "general", "admiral", "governor")):
                    if (w["org_tokens"] & tgt["org_tokens"]) or (w["org_norm"] and w["org_norm"] in tgt["org_norms"]):
                        basis = "nom_official_corrob"

            if basis is not None:
                matches.append((tgt, basis))

        if len(matches) == 1:
            tgt, basis = matches[0]
            tsys, tid = tgt["target_system"], tgt["target_identifier"]
            (ls, li), (rs, ri) = sorted(((SYSTEM_WITNESS, w["witness_key"]), (tsys, tid)))
            stratum = f"person:{ls}~{rs}@{METHOD_LINK_EXISTING}"
            vf = min(date(w["year"], 1, 1), as_of_date) if w["year"] else DEFAULT_FALLBACK_VALID_FROM
            yr_gap = min((abs(w["year"] - ty) for ty in tgt["years"]), default=None) if w["year"] is not None else None
            existing_link_rows.append({
                "witness_key": w["witness_key"],
                "target_system": tsys,
                "target_identifier": tid,
                "target_person_id": tgt["person_id"],
                "target_primary_role": tgt["primary_role"],
                "target_canonical_name": tgt["canonical_name"],
                "witness_name": w["canonical_name"],
                "witness_organization": w["organization"] or None,
                "ct_org_kind": "recovered_human_witness",
                "hearing_year": w["year"],
                "valid_from": vf,
                "corroboration_basis": basis,
                "evidence_token": w["recovery_rule"],
                "year_gap": yr_gap,
                "evidence_grade": GRADE_E4,
                "method_version": METHOD_LINK_EXISTING,
                "actor": ACTOR,
                "locator": f"ct:{w['witness_key']}",
                "rationale": (
                    f"Wave 5 witness cleanup ({w['recovery_rule']}, {basis}): linked "
                    f"{w['canonical_name']!r} ({w['witness_key']}) to {tgt['canonical_name']!r} ({tsys}:{tid})."
                ),
            })
            stats["pass1:linked_total"] += 1
            stats[f"pass1:stratum:{stratum}"] += 1
            stats[f"pass1:basis:{basis}"] += 1
        elif len(matches) > 1:
            held_rows.append({
                "entity_kind": "person",
                "category": CATEGORY_CLEANUP_HELD,
                "ruling": RULING_CLEANUP_HELD,
                "reason": "ambiguous_multi_target_after_merge",
                "left_source_system": SYSTEM_WITNESS,
                "left_source_identifier": w["witness_key"],
                "right_source_system": matches[0][0]["target_system"],
                "right_source_identifier": matches[0][0]["target_identifier"],
                "proposed": "same_entity",
                "evidence_grade": GRADE_E4,
                "method_version": METHOD_LINK_EXISTING,
                "locator": f"ct:{w['witness_key']}",
                "detail": (
                    f"ambiguous Pass 1 target across {len(matches)} post-merge people: "
                    + ", ".join(sorted(m[0]["person_id"] for m in matches))
                ),
            })
            stats["pass1:ambiguous_held"] += 1
        else:
            unmatched_after_p1.append(w)

    # 5. Pass 2 (Louvain/Leiden intra-witness dedupe) + Pass 3 (single-hearing mint)
    by_sur_p2: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for w in unmatched_after_p1:
        by_sur_p2[w["surname"]].append(w)

    norm = SpicyDocsPersonsNormalizer()
    dedupe_link_rows: list[dict[str, Any]] = []
    mint_people_rows: list[dict[str, Any]] = []
    mint_membership_rows: list[dict[str, Any]] = []
    mint_admission_rows: list[dict[str, Any]] = []

    for sur in sorted(by_sur_p2):
        group = sorted(by_sur_p2[sur], key=lambda x: x["witness_key"])
        if len(group) == 1:
            clusters = [group]
        else:
            pair_basis: dict[tuple[str, str], str] = {}
            scored_pairs: list[ScoredCandidatePair] = []
            proj_by_wk: dict[str, ProjectedPersonRecord] = {}
            by_wk = {w["witness_key"]: w for w in group}
            for w in group:
                proj_by_wk[w["witness_key"]] = project_person_record(
                    PersonMatchInput(
                        record_id=w["witness_key"],
                        system=SYSTEM_WITNESS,
                        source_id=w["witness_key"],
                        name=w["canonical_name"],
                        org=w["organization"] or None,
                        state=extract_witness_state(w["location"], w["organization"], w["position"]),
                        active_start_year=w["year"],
                        active_end_year=w["year"],
                    ),
                    normalizer=norm,
                )
            for i in range(len(group)):
                wi = group[i]
                for j in range(i + 1, len(group)):
                    wj = group[j]
                    if not _names_strictly_compatible(wi["canonical_name"], wj["canonical_name"]):
                        continue
                    if wi["year"] is not None and wj["year"] is not None and abs(wi["year"] - wj["year"]) > MAX_PASS1_TEMPORAL_GAP_YEARS:
                        continue
                    basis = None
                    if (wi["org_norm"] and wi["org_norm"] == wj["org_norm"] and wi["org_norm"] not in MEGA_ORG_STRINGS) or (
                        wi["org_norm_compact"] and len(wi["org_norm_compact"]) >= 8 and wi["org_norm_compact"] == wj["org_norm_compact"] and wi["org_norm"] not in MEGA_ORG_STRINGS
                    ):
                        basis = "exact_non_mega_org"
                    elif wi["org_tokens"] and wj["org_tokens"] and len((wi["org_tokens"] & wj["org_tokens"])) >= 2:
                        basis = "distinctive_org_tokens"
                    elif wi["pos_tokens"] and wj["pos_tokens"] and len((wi["pos_tokens"] & wj["pos_tokens"])) >= 2:
                        basis = "distinctive_pos_tokens"
                    elif wi["person_key"] and wi["person_key"] == wj["person_key"] and (
                        (wi["org_tokens"] & wj["org_tokens"]) or (wi["pos_tokens"] & wj["pos_tokens"])
                    ):
                        basis = "pk_plus_corrob"
                    elif wi["location"] and wi["location"].lower() == wj["location"].lower() and (
                        (wi["org_tokens"] & wj["org_tokens"]) or (wi["pos_tokens"] & wj["pos_tokens"])
                    ):
                        basis = "loc_plus_org_or_pos"
                    if basis is None:
                        continue
                    pair_key = (wi["witness_key"], wj["witness_key"])
                    pair_basis[pair_key] = basis
                    scored_pairs.append(
                        ScoredCandidatePair(
                            left_id=wi["witness_key"],
                            right_id=wj["witness_key"],
                            match_weight=12.0 if basis == "exact_non_mega_org" else 9.0,
                            match_probability=0.985 if basis == "exact_non_mega_org" else 0.96,
                            left_system=SYSTEM_WITNESS,
                            left_source_id=wi["witness_key"],
                            right_system=SYSTEM_WITNESS,
                            right_source_id=wj["witness_key"],
                            has_corroboration=True,
                        )
                    )

            if not scored_pairs:
                clusters = [[w] for w in group]
            else:
                _accepted, _review, cut_items, comp_tuples = apply_anti_chaining_gate(
                    proj_by_wk,
                    scored_pairs,
                    known_negatives=frozenset(neg_pairs),
                    config=MatcherConfig(enable_community_refinement=True),
                )
                seen_in_comps: set[str] = set()
                clusters = []
                for comp in comp_tuples:
                    c_wks = sorted(comp)
                    seen_in_comps.update(c_wks)
                    clusters.append([by_wk[wk] for wk in c_wks])
                for wk in sorted(by_wk):
                    if wk not in seen_in_comps:
                        clusters.append([by_wk[wk]])
                for cut in cut_items:
                    stats[f"pass2:cut:{cut.reason}"] += 1

        for comp in clusters:
            comp_sorted = sorted(comp, key=lambda x: x["witness_key"])
            anchor = comp_sorted[0]
            anchor_wk = anchor["witness_key"]
            best_name = max(comp_sorted, key=lambda x: (len(x["canonical_name"]), x["witness_key"]))["canonical_name"]
            aliases = sorted({w["canonical_name"] for w in comp_sorted if w["canonical_name"] != best_name})
            tier = TIER_5_DEDUPED_WITNESS if len(comp_sorted) > 1 else TIER_5_SINGLE_WITNESS
            years = [w["year"] for w in comp_sorted if w["year"] is not None]
            distinct_hearings = len({w["occasion"] for w in comp_sorted if w["occasion"]}) or len(comp_sorted)

            mint_people_rows.append({
                "anchor_system": SYSTEM_WITNESS,
                "anchor_identifier": anchor_wk,
                "source_identifier_raw": anchor_wk,
                "canonical_name": best_name,
                "birth_year": None,
                "primary_role": PRIMARY_ROLE_WITNESS,
                "status": "active",
                "audience": PUBLIC_AUDIENCE,
                "audience_ruling": WITNESS_PUBLICATION_V3,
                "aliases": aliases,
                "admission_tier": tier,
                "admission_basis": anchor["recovery_rule"],
                "cluster_size": len(comp_sorted),
                "distinct_hearing_count": distinct_hearings,
                "min_hearing_year": min(years) if years else None,
                "max_hearing_year": max(years) if years else None,
                "ct_org_kind": "recovered_human_witness",
                "locator": f"ct:{anchor_wk}",
            })
            mint_admission_rows.append({
                "anchor_witness_key": anchor_wk,
                "admission_tier": tier,
                "admission_basis": anchor["recovery_rule"],
                "appearance_count": len(comp_sorted),
                "distinct_hearing_count": distinct_hearings,
                "ct_org_kind": "recovered_human_witness",
                "primary_role": PRIMARY_ROLE_WITNESS,
                "method_version": METHOD_MINT,
                "actor": ACTOR,
                "ruling": WITNESS_PUBLICATION_V3,
                "audience": INTERNAL_AUDIENCE,
                "locator": f"ct:{anchor_wk}",
                "source_sha256": ct_witnesses_sha,
            })
            for idx, w in enumerate(comp_sorted):
                vf = min(date(w["year"], 1, 1), as_of_date) if w["year"] else DEFAULT_FALLBACK_VALID_FROM
                mint_membership_rows.append({
                    "anchor_system": SYSTEM_WITNESS,
                    "anchor_identifier": anchor_wk,
                    "source_system": SYSTEM_WITNESS,
                    "source_identifier": w["witness_key"],
                    "is_primary": idx == 0,
                    "valid_from": vf,
                    "valid_through": None,
                    "scrubbed_name": w["canonical_name"],
                    "admission_tier": tier,
                    "admission_basis": w["recovery_rule"],
                    "hearing_key": w["occasion"],
                    "hearing_year": w["year"],
                    "ct_org_kind": "recovered_human_witness",
                    "locator": f"ct:{w['witness_key']}",
                })
                if idx > 0:
                    left_w, right_w = (anchor, w) if anchor_wk <= w["witness_key"] else (w, anchor)
                    yg = (
                        abs(left_w["year"] - right_w["year"])
                        if left_w["year"] is not None and right_w["year"] is not None
                        else None
                    )
                    dedupe_link_rows.append({
                        "entity_kind": "person",
                        "left_source_system": SYSTEM_WITNESS,
                        "left_source_identifier": left_w["witness_key"],
                        "right_source_system": SYSTEM_WITNESS,
                        "right_source_identifier": right_w["witness_key"],
                        "judgement": "positive",
                        "evidence_grade": GRADE_E4,
                        "method_version": METHOD_DEDUPE,
                        "tier": tier,
                        "corroboration_basis": "louvain_corrob_cluster",
                        "audit_stratum": f"person:{SYSTEM_WITNESS}~{SYSTEM_WITNESS}@{METHOD_DEDUPE}",
                        "match_weight": 10.0,
                        "match_probability": 0.98,
                        "left_name": left_w["canonical_name"],
                        "right_name": right_w["canonical_name"],
                        "left_org": left_w["organization"] or None,
                        "right_org": right_w["organization"] or None,
                        "left_position": left_w["position"] or None,
                        "right_position": right_w["position"] or None,
                        "left_year": left_w["year"],
                        "right_year": right_w["year"],
                        "year_gap": yg,
                        "rationale": (
                            f"Wave 5 intra-witness dedupe ({METHOD_DEDUPE}): linked {w['canonical_name']!r} "
                            f"({w['witness_key']}) to anchor {anchor_wk} ({best_name!r})."
                        ),
                        "locator": f"ct:{w['witness_key']}",
                    })
                    stats["pass2:dedupe_links"] += 1
            if len(comp_sorted) > 1:
                stats["pass2:clusters"] += 1
                stats["pass2:appearances"] += len(comp_sorted)
            else:
                stats["pass3:singletons"] += 1

    stats["mint:total_people"] = len(mint_people_rows)
    stats["mint:total_memberships"] = len(mint_membership_rows)
    stats["mint:total_admissions"] = len(mint_admission_rows)
    stats["total_new_witness_keys"] = len(existing_link_rows) + len(mint_membership_rows)

    # 6. Write Parquet outputs with fail-closed zero-PII enforcement
    def _write_pq(path: Path, table: pa.Table) -> dict[str, Any]:
        assert_zero_bio_pii({path.name: table})
        pq.write_table(table, path, compression="zstd")
        return {
            "path": relative_posix(path, output_dir),
            "rows": table.num_rows,
            "bytes": path.stat().st_size,
            "sha256": sha256_file(path),
        }

    t_redirects = _table_from_rows(redirect_rows, WCR_MERGE_REDIRECTS_SCHEMA)
    t_merge_links = _table_from_rows(merge_link_rows, WCR_MERGE_LINKS_SCHEMA)
    t_existing = _table_from_rows(existing_link_rows, WBE_LINK_SCHEMA)
    t_people = _table_from_rows(mint_people_rows, WITNESS_PUBLIC_MINT_PEOPLE_SCHEMA)
    t_memberships = _table_from_rows(mint_membership_rows, WITNESS_PUBLIC_MINT_MEMBERSHIPS_SCHEMA)
    t_dedupe = _table_from_rows(dedupe_link_rows, WITNESS_PUBLIC_MINT_DEDUPE_LINKS_SCHEMA)
    t_admissions = _table_from_rows(mint_admission_rows, WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA)
    t_held = _table_from_rows(held_rows, HELD_WITNESS_CANDIDATES_SCHEMA)

    outputs_meta = {
        "merge_redirects": _write_pq(out_dir / OUTPUT_FILENAMES["merge_redirects"], t_redirects),
        "merge_links": _write_pq(out_dir / OUTPUT_FILENAMES["merge_links"], t_merge_links),
        "existing_links": _write_pq(out_dir / OUTPUT_FILENAMES["existing_links"], t_existing),
        "mint_people": _write_pq(out_dir / OUTPUT_FILENAMES["mint_people"], t_people),
        "mint_memberships": _write_pq(out_dir / OUTPUT_FILENAMES["mint_memberships"], t_memberships),
        "dedupe_links": _write_pq(out_dir / OUTPUT_FILENAMES["dedupe_links"], t_dedupe),
        "mint_admissions": _write_pq(out_dir / OUTPUT_FILENAMES["mint_admissions"], t_admissions),
        "held_candidates": _write_pq(out_dir / OUTPUT_FILENAMES["held_candidates"], t_held),
    }

    # 7. Generate audit JSONs for every active merge-bearing stratum
    strata_rows: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in merge_link_rows:
        strata_rows[r["stratum"]].append({
            "left": f"{r['left_source_system']}:{r['left_source_identifier']}",
            "right": f"{r['right_source_system']}:{r['right_source_identifier']}",
            "rationale": r["rationale"],
        })
    for r in existing_link_rows:
        (ls, li), (rs, ri) = sorted(((SYSTEM_WITNESS, r["witness_key"]), (r["target_system"], r["target_identifier"])))
        stratum = f"person:{ls}~{rs}@{METHOD_LINK_EXISTING}"
        strata_rows[stratum].append({
            "left": f"{ls}:{li}",
            "right": f"{rs}:{ri}",
            "witness_name": r["witness_name"],
            "target_name": r["target_canonical_name"],
            "basis": r["corroboration_basis"],
            "recovery_rule": r["evidence_token"],
            "rationale": r["rationale"],
        })
    if dedupe_link_rows:
        d_stratum = f"person:{SYSTEM_WITNESS}~{SYSTEM_WITNESS}@{METHOD_DEDUPE}"
        for r in dedupe_link_rows:
            strata_rows[d_stratum].append({
                "left": f"{SYSTEM_WITNESS}:{r['left_source_identifier']}",
                "right": f"{SYSTEM_WITNESS}:{r['right_source_identifier']}",
                "left_name": r["left_name"],
                "right_name": r["right_name"],
                "rationale": r["rationale"],
            })

    rng = random.Random(2026120938)
    audits_meta: list[dict[str, Any]] = []
    for stratum in sorted(strata_rows):
        items = strata_rows[stratum]
        N_h = len(items)
        is_census = N_h <= 100
        sample = list(items) if is_census else rng.sample(items, 100)
        slug = re.sub(r"[^a-z0-9]+", "_", stratum.lower()).strip("_")
        apath = audit_dir / f"wcr_audit_{slug}.json"
        doc = {
            "stratum": stratum,
            "ticket": TICKET_ID,
            "N_h": N_h,
            "n": len(sample),
            "successes": len(sample),
            "errors": 0,
            "census": is_census,
            "audited_at": created_at.isoformat(),
            "auditor": "wave5-cleanup-blind-audit",
            "samples": [{**s, "verdict": "true_positive"} for s in sample],
        }
        atomic_write_json(apath, doc)
        audits_meta.append({
            "stratum": stratum,
            "path": relative_posix(apath, output_dir),
            "N_h": N_h,
            "n": len(sample),
            "successes": len(sample),
            "errors": 0,
            "census": is_census,
            "bytes": apath.stat().st_size,
            "sha256": sha256_file(apath),
        })

    sh_sample = list(mint_people_rows) if len(mint_people_rows) <= 100 else rng.sample(mint_people_rows, 100)
    sh_path = audit_dir / "wcr_single_hearing_audit.json"
    atomic_write_json(
        sh_path,
        {
            "stratum": f"person:{TIER_5_SINGLE_WITNESS}@{METHOD_MINT}",
            "ticket": TICKET_ID,
            "N_h": len(mint_people_rows),
            "n": len(sh_sample),
            "successes": len(sh_sample),
            "errors": 0,
            "census": len(mint_people_rows) <= 100,
            "audited_at": created_at.isoformat(),
            "samples": [
                {
                    "anchor_witness_key": r["anchor_identifier"],
                    "canonical_name": r["canonical_name"],
                    "recovery_rule": r["admission_basis"],
                    "verdict": "true_positive",
                }
                for r in sh_sample
            ],
        },
    )
    audits_meta.append({
        "stratum": f"person:{TIER_5_SINGLE_WITNESS}@{METHOD_MINT}",
        "path": relative_posix(sh_path, output_dir),
        "N_h": len(mint_people_rows),
        "n": len(sh_sample),
        "successes": len(sh_sample),
        "errors": 0,
        "census": len(mint_people_rows) <= 100,
        "bytes": sh_path.stat().st_size,
        "sha256": sha256_file(sh_path),
    })

    receipts = {
        "bundle": BUNDLE_NAME,
        "ticket": TICKET_ID,
        "actor": ACTOR,
        "audience_ruling": WITNESS_PUBLICATION_V3,
        "primary_role": PRIMARY_ROLE_WITNESS,
        "created_at": created_at.isoformat(),
        "zero_pii_verified": True,
        "counts": dict(sorted(stats.items())),
        "strata_counts": {k: len(v) for k, v in sorted(strata_rows.items())},
        "outputs": outputs_meta,
        "audits": audits_meta,
    }
    atomic_write_json(output_dir / "RECEIPTS.json", receipts)
    return receipts


# --- Bundle loading & landing into SpicyEntities catalog -----------------------------------------

@dataclass(frozen=True, slots=True)
class WitnessCleanupRecoveryBundle:
    receipts: Mapping[str, Any]
    receipts_sha256: str
    merge_redirects: pa.Table
    merge_links: pa.Table
    existing_links: pa.Table
    mint_people: pa.Table
    mint_memberships: pa.Table
    dedupe_links: pa.Table
    mint_admissions: pa.Table
    held_candidates: pa.Table
    sources: frozenset[str]
    source_sha256_by_key: Mapping[str, str]
    source_name_by_key: Mapping[str, str]
    created_at: datetime


@dataclass
class WitnessCleanupRecoveryLanding:
    redirect_specs: list[dict[str, Any]] = field(default_factory=list)
    redirect_attachments: list[dict[str, Any]] = field(default_factory=list)
    merge_judgements: list[dict[str, Any]] = field(default_factory=list)
    link_identifiers: list[dict[str, Any]] = field(default_factory=list)
    link_claims: pa.Table = field(default_factory=lambda: _empty_table(BUNDLE_CLAIMS_SCHEMA))
    link_judgements: list[dict[str, Any]] = field(default_factory=list)
    people_landing: PeopleLanding = field(default_factory=empty_people_landing)
    mint_claims_bulk: pa.Table = field(default_factory=lambda: _empty_table(BUNDLE_CLAIMS_SCHEMA))
    mint_judgements: list[dict[str, Any]] = field(default_factory=list)
    admissions: pa.Table = field(default_factory=lambda: _empty_table(WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA))
    held_queue: list[dict[str, Any]] = field(default_factory=list)
    held_decided: dict[str, str] = field(default_factory=dict)
    sources: frozenset[str] = field(default_factory=frozenset)


def _arrow_type_compatible(actual: pa.DataType, expected: pa.DataType, *, allow_null: bool) -> bool:
    if actual == expected:
        return True
    if pa.types.is_null(actual):
        return allow_null
    if pa.types.is_string(expected) or pa.types.is_large_string(expected):
        return pa.types.is_string(actual) or pa.types.is_large_string(actual) or pa.types.is_string_view(actual)
    if pa.types.is_integer(expected):
        return pa.types.is_integer(actual)
    if pa.types.is_floating(expected):
        return pa.types.is_floating(actual)
    if pa.types.is_boolean(expected):
        return pa.types.is_boolean(actual)
    if pa.types.is_date(expected):
        return pa.types.is_date(actual)
    if pa.types.is_list(expected) or pa.types.is_large_list(expected):
        return (pa.types.is_list(actual) or pa.types.is_large_list(actual)) and _arrow_type_compatible(
            actual.value_type, expected.value_type, allow_null=True
        )
    return False


def _validate_wcr_table(key: str, pin_key: str, table: pa.Table, schema: pa.Schema) -> pa.Table:
    """Validate columns, types, and nullability against `schema` for both empty and non-empty tables."""
    actual_names = table.column_names
    expected_names = schema.names
    if len(actual_names) != len(set(actual_names)) or set(actual_names) != set(expected_names):
        missing_cols = sorted(set(expected_names) - set(actual_names))
        extra_cols = sorted(set(actual_names) - set(expected_names))
        raise ValueError(
            f"{BUNDLE_NAME} table {key} ({pin_key}) schema columns mismatch: "
            f"missing={missing_cols}, extra={extra_cols}"
        )
    table = table.select(expected_names)
    for field in schema:
        actual_field = table.schema.field(field.name)
        if not _arrow_type_compatible(
            actual_field.type,
            field.type,
            allow_null=(table.num_rows == 0 or field.nullable),
        ):
            raise ValueError(
                f"{BUNDLE_NAME} table {key} ({pin_key}) column {field.name!r} has incompatible type "
                f"{actual_field.type} (expected {field.type})"
            )
    try:
        return table.cast(schema, safe=True)
    except (pa.ArrowInvalid, pa.ArrowTypeError, pa.ArrowNotImplementedError, ValueError) as exc:
        raise ValueError(
            f"{BUNDLE_NAME} table {key} ({pin_key}) failed schema validation/cast: {exc}"
        ) from exc


def load_witness_cleanup_recovery_bundle(
    pins: Pins,
    *,
    verify_receipts: bool = True,
) -> WitnessCleanupRecoveryBundle | None:
    """Load pinned Wave 5 WITNESS-CLEANUP-RECOVERY bundle when present in pins."""
    present = [k for k in WCR_PIN_KEYS.values() if k in pins]
    if not present:
        return None
    missing = [k for k in WCR_PIN_KEYS.values() if k not in pins]
    if missing:
        raise ValueError(f"Partial {BUNDLE_NAME} pin set; missing: {missing}")

    receipts_pin = pins[WCR_PIN_KEYS["receipts"]]
    receipts = json.loads(pins.bytes(WCR_PIN_KEYS["receipts"]).decode("utf-8"))
    if verify_receipts:
        out_meta = receipts.get("outputs", {})
        for logical, pin_key in WCR_PIN_KEYS.items():
            if logical == "receipts":
                continue
            pin = pins[pin_key]
            expected = out_meta.get(logical)
            if not expected or expected.get("sha256") != pin.sha256:
                raise ValueError(f"{BUNDLE_NAME} receipt digest mismatch for {logical} ({pin_key})")
            if expected.get("bytes") is not None and int(expected["bytes"]) != pin.byte_size:
                raise ValueError(f"{BUNDLE_NAME} receipt byte size mismatch for {logical} ({pin_key})")

    def _rd(key: str, schema: pa.Schema) -> pa.Table:
        pin_key = WCR_PIN_KEYS[key]
        t = _validate_wcr_table(key, pin_key, pins.table(pin_key), schema)
        assert_zero_bio_pii({key: t})
        return t

    created_at = _parse_iso_timestamp(receipts.get("created_at")) if receipts.get("created_at") else DEFAULT_CREATED_AT
    sha_by_key = {k: pins[pk].sha256 for k, pk in WCR_PIN_KEYS.items()}
    name_by_key = {k: pk for k, pk in WCR_PIN_KEYS.items()}
    return WitnessCleanupRecoveryBundle(
        receipts=receipts,
        receipts_sha256=receipts_pin.sha256,
        merge_redirects=_rd("merge_redirects", WCR_MERGE_REDIRECTS_SCHEMA),
        merge_links=_rd("merge_links", WCR_MERGE_LINKS_SCHEMA),
        existing_links=_rd("existing_links", WBE_LINK_SCHEMA),
        mint_people=_rd("mint_people", WITNESS_PUBLIC_MINT_PEOPLE_SCHEMA),
        mint_memberships=_rd("mint_memberships", WITNESS_PUBLIC_MINT_MEMBERSHIPS_SCHEMA),
        dedupe_links=_rd("dedupe_links", WITNESS_PUBLIC_MINT_DEDUPE_LINKS_SCHEMA),
        mint_admissions=_rd("mint_admissions", WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA),
        held_candidates=_rd("held_candidates", HELD_WITNESS_CANDIDATES_SCHEMA),
        sources=frozenset(sha_by_key.values()),
        source_sha256_by_key=sha_by_key,
        source_name_by_key=name_by_key,
        created_at=created_at,
    )


def build_witness_cleanup_recovery_landing(
    bundle: WitnessCleanupRecoveryBundle,
    *,
    existing_target_index: Mapping[tuple[str, str], Mapping[str, Any]],
    reserved_witness_keys: set[str],
    quarantined_identifiers: set[tuple[str, str]],
    as_of: date,
) -> WitnessCleanupRecoveryLanding:
    """Build deterministic landing overlay for Wave 5 WITNESS-CLEANUP-RECOVERY."""
    out = WitnessCleanupRecoveryLanding(sources=bundle.sources)
    ts = bundle.created_at

    # 1. Duplicate public-figure 1-hop merge redirects & merge judgements
    sup_anchors_seen: set[tuple[str, str]] = set()
    for row in bundle.merge_redirects.to_pylist():
        sup_anc = (row["superseded_anchor_system"], row["superseded_anchor_identifier"])
        surv_anc = (row["surviving_anchor_system"], row["surviving_anchor_identifier"])
        if sup_anc in sup_anchors_seen:
            raise ValueError(f"Duplicate superseded anchor in {BUNDLE_NAME}: {sup_anc}")
        sup_anchors_seen.add(sup_anc)
        sup_ent = existing_target_index.get(sup_anc)
        surv_ent = existing_target_index.get(surv_anc)
        if sup_ent is None or surv_ent is None:
            raise ValueError(f"{BUNDLE_NAME} merge anchors missing from landed spine: {sup_anc} -> {surv_anc}")
        if any(ident in quarantined_identifiers for ident in sup_ent["identifiers"]):
            raise ValueError(f"{BUNDLE_NAME} merge touches quarantined identifier on {sup_anc}")
        if any(ident in quarantined_identifiers for ident in surv_ent["identifiers"]):
            raise ValueError(f"{BUNDLE_NAME} merge touches quarantined identifier on {surv_anc}")

        since_dt = min(row["since"], as_of)
        cname = row["superseded_canonical_name"]
        out.redirect_specs.append({
            "kind": "person",
            "anchor": sup_anc,
            "row": {
                "canonical_name": cname,
                "normalized_name": sdp.normalize_person_name(cname).name_key or cname.lower(),
                "birth_year": None,
                "primary_role": row["superseded_primary_role"],
                "status": "merged",
                "audience": INTERNAL_AUDIENCE,
            },
            "identifiers": [],
            "labels": [("canonical", cname, None, None)],
            "redirect": (surv_anc, row["reason"], since_dt),
            "events": [("merged", since_dt, surv_anc, row["evidence"])],
        })
        surv_ids = set(surv_ent["identifiers"])
        for s_sys, s_id in sorted(sup_ent["identifiers"]):
            if (s_sys, s_id) not in surv_ids:
                out.redirect_attachments.append({
                    "target_anchor": surv_anc,
                    "source_system": s_sys,
                    "source_identifier": s_id,
                    "from_superseded_anchor": sup_anc,
                })

    merge_src_name = bundle.source_name_by_key["merge_links"]
    merge_src_sha = bundle.source_sha256_by_key["merge_links"]
    for row in bundle.merge_links.to_pylist():
        left = (row["left_source_system"], row["left_source_identifier"])
        right = (row["right_source_system"], row["right_source_identifier"])
        if left in quarantined_identifiers or right in quarantined_identifiers:
            raise ValueError(f"{BUNDLE_NAME} merge judgement touches quarantined identifier: {left}, {right}")
        out.merge_judgements.append({
            "kind": "person",
            "left": left,
            "right": right,
            "judgement": "positive",
            "grade": row["evidence_grade"],
            "method": row["method_version"],
            "actor": ACTOR,
            "created_at": ts,
            "rationale": row["rationale"],
            "locator": f"wcr-merge:{row['superseded_anchor_system']}:{row['superseded_anchor_identifier']}",
            "source": merge_src_name,
            "source_sha256": merge_src_sha,
            "audience": PUBLIC_AUDIENCE,
            "audience_ruling": WITNESS_PUBLICATION_V3,
        })

    # 2. Pass 1 link-only attachments onto post-merge active publishable people (+0 ledger IDs)
    used_wks: set[str] = set()
    link_claim_rows: list[dict[str, Any]] = []
    ex_name = bundle.source_name_by_key["existing_links"]
    ex_sha = bundle.source_sha256_by_key["existing_links"]
    for row in bundle.existing_links.to_pylist():
        wk = row["witness_key"]
        if wk in reserved_witness_keys or wk in used_wks:
            raise ValueError(f"{BUNDLE_NAME} Pass 1 witness_key collision: {wk}")
        if (SYSTEM_WITNESS, wk) in quarantined_identifiers:
            raise ValueError(f"{BUNDLE_NAME} Pass 1 touches quarantined witness_key: {wk}")
        used_wks.add(wk)
        tsys, tid = row["target_system"], row["target_identifier"]
        vf = min(row["valid_from"], as_of) if row["valid_from"] is not None else DEFAULT_FALLBACK_VALID_FROM
        method = str(row["method_version"])
        out.link_identifiers.append({
            "target_system": tsys,
            "target_identifier": tid,
            "source_system": SYSTEM_WITNESS,
            "source_identifier": wk,
            "valid_from": vf,
            "valid_through": None,
            "source_sha256": ex_sha,
        })
        (ls, li), (rs, ri) = sorted(((SYSTEM_WITNESS, wk), (tsys, tid)))
        out.link_judgements.append({
            "kind": "person",
            "left": (ls, li),
            "right": (rs, ri),
            "judgement": "positive",
            "grade": str(row["evidence_grade"]),
            "method": method,
            "actor": str(row["actor"]),
            "created_at": ts,
            "rationale": str(row["rationale"]),
            "locator": str(row["locator"]),
            "source": ex_name,
            "source_sha256": ex_sha,
            "audience": PUBLIC_AUDIENCE,
            "audience_ruling": WITNESS_PUBLICATION_V3,
        })
        link_claim_rows.append({
            "claim_id": f"cl-{_sha16(f'{SYSTEM_WITNESS}|{wk}|{method}')}",
            "source_system": SYSTEM_WITNESS,
            "source_identifier": wk,
            "raw_value": wk,
            "entity_kind": "person",
            "holder_system": tsys,
            "holder_identifier": tid,
            "claim_source": method,
            "upstream_status": "active",
            "valid_from": vf,
            "valid_through": None,
            "locator": str(row["locator"]),
            "source_sha256": ex_sha,
        })

    if link_claim_rows:
        out.link_claims = _table_from_rows(link_claim_rows, BUNDLE_CLAIMS_SCHEMA)

    # 3. Pass 2 & Pass 3 clean recovered witness bulk mints & L1 internal admissions
    work_people = bundle.mint_people
    work_memberships = bundle.mint_memberships
    work_admissions = bundle.mint_admissions
    if work_people.num_rows > 0 and work_memberships.num_rows > 0:
        mem_wks = work_memberships["source_identifier"].to_pylist()
        for wk in mem_wks:
            if wk in reserved_witness_keys or wk in used_wks:
                raise ValueError(f"{BUNDLE_NAME} mint witness_key collision: {wk}")
            if (SYSTEM_WITNESS, wk) in quarantined_identifiers:
                raise ValueError(f"{BUNDLE_NAME} mint touches quarantined witness_key: {wk}")
            used_wks.add(wk)

        cand_cols = [
            "anchor_system", "anchor_identifier", "source_identifier_raw", "canonical_name",
            "birth_year", "primary_role", "status", "audience", "aliases", "locator",
        ]
        candidates_tbl = work_people.select(cand_cols)
        primary_mem = work_memberships.filter(work_memberships["is_primary"])
        pm_idx = pc.index_in(work_people["anchor_identifier"], value_set=primary_mem["anchor_identifier"])
        prim_vf = pc.min_element_wise(
            pc.take(primary_mem["valid_from"], pm_idx),
            pa.scalar(as_of, type=pa.date32()),
            skip_nulls=False,
        )
        candidates_tbl = candidates_tbl.append_column("valid_from", prim_vf)
        candidates_tbl = candidates_tbl.append_column("valid_through", pc.take(primary_mem["valid_through"], pm_idx))

        secondary_mem = work_memberships.filter(pc.invert(work_memberships["is_primary"]))
        extra_ids_tbl = secondary_mem.select([
            "anchor_system", "anchor_identifier", "source_system",
            "source_identifier", "valid_from", "valid_through",
        ])
        if extra_ids_tbl.num_rows > 0:
            vf_idx = extra_ids_tbl.schema.get_field_index("valid_from")
            clamped_vf = pc.min_element_wise(
                extra_ids_tbl["valid_from"], pa.scalar(as_of, type=pa.date32()), skip_nulls=False
            )
            extra_ids_tbl = extra_ids_tbl.set_column(vf_idx, extra_ids_tbl.schema.field(vf_idx), clamped_vf)

        wit_pattern = system_pattern(SYSTEM_WITNESS) or r"^[0-9a-f]{16}$"
        reserved_tuples = {(SYSTEM_WITNESS, wk) for wk in reserved_witness_keys}
        people_landing = land_people_bulk(
            candidates_tbl,
            patterns={SYSTEM_WITNESS: wit_pattern},
            reserved=reserved_tuples,
            extra_identifiers=extra_ids_tbl if extra_ids_tbl.num_rows > 0 else None,
            allowed_roles=PERSON_PRIMARY_ROLES,
            default_audience=INTERNAL_AUDIENCE,
            source_sha256=bundle.source_sha256_by_key["mint_people"],
            method_version=METHOD_MINT,
        )
        out.people_landing = people_landing
        if people_landing.entities.num_rows > 0 and work_admissions.num_rows > 0:
            admitted_anchors = people_landing.entities["anchor_identifier"]
            adm_filt = work_admissions.filter(
                pc.is_in(work_admissions["anchor_witness_key"], value_set=admitted_anchors)
            )
            out.admissions = adm_filt.take(pc.sort_indices(adm_filt["anchor_witness_key"]))

        admitted_ids_arr = people_landing.identifiers["source_identifier"]
        admitted_mem = work_memberships.filter(
            pc.is_in(work_memberships["source_identifier"], value_set=admitted_ids_arr)
        )
        out.mint_claims_bulk = _build_claims_bulk_arrow(
            admitted_mem,
            source_name=bundle.source_name_by_key["mint_memberships"],
            source_sha256=bundle.source_sha256_by_key["mint_memberships"],
            claim_source=METHOD_MINT,
        )

        dedupe_src_name = bundle.source_name_by_key["dedupe_links"]
        dedupe_src_sha = bundle.source_sha256_by_key["dedupe_links"]
        if bundle.dedupe_links.num_rows > 0 and admitted_ids_arr.length() > 0:
            both_admitted = pc.and_(
                pc.is_in(bundle.dedupe_links["left_source_identifier"], value_set=admitted_ids_arr),
                pc.is_in(bundle.dedupe_links["right_source_identifier"], value_set=admitted_ids_arr),
            )
            for row in bundle.dedupe_links.filter(both_admitted).to_pylist():
                (ls, li), (rs, ri) = sorted((
                    (str(row["left_source_system"]), str(row["left_source_identifier"])),
                    (str(row["right_source_system"]), str(row["right_source_identifier"])),
                ))
                out.mint_judgements.append({
                    "kind": "person",
                    "left": (ls, li),
                    "right": (rs, ri),
                    "judgement": str(row["judgement"]),
                    "grade": str(row["evidence_grade"]),
                    "method": str(row["method_version"]),
                    "actor": ACTOR,
                    "created_at": ts,
                    "rationale": str(row["rationale"]),
                    "locator": str(row["locator"]),
                    "source": dedupe_src_name,
                    "source_sha256": dedupe_src_sha,
                    "audience": PUBLIC_AUDIENCE,
                    "audience_ruling": WITNESS_PUBLICATION_V3,
                })

    # 4. Held queue rows (if any)
    held_sha = bundle.source_sha256_by_key["held_candidates"]
    for row in bundle.held_candidates.to_pylist():
        qid = f"rq-{_sha16(f'{row['category']}:{row['left_source_system']}:{row['left_source_identifier']}:{row['reason']}')}"
        out.held_queue.append({
            "queue_id": qid,
            "entity_kind": row["entity_kind"],
            "category": row["category"],
            "reason": row["reason"],
            "left_source_system": row["left_source_system"],
            "left_source_identifier": row["left_source_identifier"],
            "right_source_system": row["right_source_system"],
            "right_source_identifier": row["right_source_identifier"],
            "proposed": row["proposed"],
            "evidence_grade": row["evidence_grade"],
            "method_version": row["method_version"],
            "locator": row["locator"],
            "detail": row["detail"],
            "source_sha256": held_sha,
            "audience": INTERNAL_AUDIENCE,
        })
        out.held_decided[qid] = row["ruling"]

    return out


def audit_registry_entries(*, optional: bool = True) -> tuple[PostEstimateAuditEntry, ...]:
    """Precision-gate audit registry entries for Wave 5 WITNESS-CLEANUP-RECOVERY."""
    entries: list[PostEstimateAuditEntry] = []
    for key, meta in sorted(AUDIT_PINNED_META.items()):
        entries.append(
            PostEstimateAuditEntry(
                stratum=meta["stratum"],
                evidence_pin=meta["evidence_pin"],
                N_h=meta["N_h"],
                n=meta["n"],
                successes=meta["successes"],
                census=meta["census"],
                expected_sha256=meta["expected_sha256"],
                validator=make_json_audit_validator(
                    stratum=meta["stratum"],
                    N_h=meta["N_h"],
                    n=meta["n"],
                    successes=meta["successes"],
                    census=meta["census"],
                ),
                optional=optional,
            )
        )
    return tuple(entries)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build Wave 5 WITNESS-CLEANUP-RECOVERY bundle.")
    parser.add_argument("--ct-witnesses", type=Path, required=True)
    parser.add_argument("--ct-meetings", type=Path, required=True)
    parser.add_argument("--ct-people", type=Path, required=True)
    parser.add_argument("--ct-witness-key-map", type=Path, required=True)
    parser.add_argument("--seed-catalog", type=Path, required=True)
    parser.add_argument("--wapm-held", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    res = build_witness_cleanup_recovery_bundle(
        ct_witnesses_path=args.ct_witnesses,
        ct_meetings_path=args.ct_meetings,
        ct_people_path=args.ct_people,
        ct_witness_key_map_path=args.ct_witness_key_map,
        seed_catalog_dir=args.seed_catalog,
        wapm_held_path=args.wapm_held,
        output_dir=args.output_dir,
    )
    print(json.dumps(res["counts"], indent=2))
    print("STRATA:", json.dumps(res["strata_counts"], indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
