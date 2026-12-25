"""Wave C connector for 6-State Lobbying Parquets (Frontier 1) & Senate Privately Sponsored Travel.

Consumes:
1. Frontier 1 ``state_lobbying`` Parquets (single pin ``state_lobbying`` or per-state pins
   ``state_lobbying:ca``, ``state_lobbying:tx``, ``state_lobbying:ny``, ``state_lobbying:fl``,
   ``state_lobbying:wa``, ``state_lobbying:il``, etc.) bridging directly into Wave 3D
   ``openstates`` (``ocd_person`` / ``ocd_organization``) and Wave 4A ``state_charters``
   (``state_charter``):
   - ``state_lobbies_for`` (lobbying firm -> client organization)
   - ``state_lobbyist_at`` (registered public state lobbyist -> lobbying firm / client)
   - ``state_lobbied_bill`` (lobbying client / firm -> state legislature ``ocd_organization`` /
     ``cisa_dotgov_org`` / ``state_legislature`` / ``org_mention`` with bill refs in ``role_detail``
     & ``evidence_locator`` — NEVER mints synthetic bills as ``organizations``!, P2-1)
   - ``state_official_dual_employment`` (corroborated ``ocd_person`` state official -> corporate/lobbying org)
2. Senate Privately Sponsored Travel (normalized ``senate_travel`` Parquet OR raw
   ``senate_travel_xml`` / ``giftruledata.zip`` archive acquired by ``spicy_docs.sources.senate_travel``):
   - ``sponsored_official_travel`` (corporate/foundation sponsor -> corroborated **Senate-only**
     ``bioguide`` or ``congressional_institution:us-senate``)

HARD STATUTORY, PRIVACY & DEDUP INVARIANTS:
1. Refuses all ``52 U.S.C. 30111(a)(4)`` donor/receipt tables, ``5 U.S.C. 13107``
   financial-disclosure tables, and personal PII columns fail-closed.
2. **Daniel Anderl Act & Senate-Only Chamber Guard (P1-6):**
   - Excludes ALL judicial people (``primary_role`` OR ``fjc``/``courtlistener_person``/``scdb_justice``)
     from BOTH OpenStates dual-employment AND Senate travel matching.
   - Restricts Senator matching strictly to Senate-confirmed legislators (``lis`` identifier OR
     ``source/bioguide-members-ref`` ``chamber = 'senate'``) so House Representatives never
     receive Senate Gift Rule travel edges (falling back safely to ``us-senate``).
   - Requires ``explicit_ocd in base_ocd_by_id`` fail-closed on ``state_official_dual_employment``.
   - Scrubs & validates ``lob_nm`` before minting ``state_lobbyist`` (rejecting placeholders,
     emails, and corporate/org strings).
3. **Exact PK Aggregation Across All Pins (P1-3)** & **Full-XML Case-Insensitive DOCTYPE/ENTITY Guard (P2-3)**.
"""

from __future__ import annotations

import re
import xml.etree.ElementTree as ET
import zipfile
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import spicy_docs_persons as sdp

from spicyentities.connector_engine import StatutoryWallViolationError
from spicyentities.connector_spec import (
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    verify_input_pin,
)
from spicyentities.connectors._wavec_common import (
    NATURAL_PERSON_ORG_PLACEHOLDERS,
    assert_local_file_pin,
    assert_no_forbidden_columns,
    assert_no_judicial_pii_in_rows,
    assert_statutory_walls_on_pin,
    build_validated_output,
    clamp_date_range,
    clean_text,
    compact_json,
    has_corporate_or_institutional_marker,
    is_natural_person_or_placeholder_org,
    match_corroborated_org,
    open_duckdb,
    parse_date,
    probe_base_orgs,
    probe_base_system_ids,
    register_parquet_literal,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier

STATE_LOBBYING_TRAVEL_METHOD_VERSION = "state-lobbying-travel-connector@1.0"
STATE_LOBBYING_TRAVEL_ACTOR = "connector:state-lobbying-travel"
ASSERTER_STATE_LOBBYING = "state-lobbying:filings"
ASSERTER_SENATE_TRAVEL = "senate:gift-rule-travel"
RULING_DUAL_EMP_AMBIGUOUS = "state-dual-employment-ambiguous-held"

ALLOWED_STATE_ORG_SPINE_SYSTEMS: frozenset[str] = frozenset({"state_charter", "sam", "sec"})
ALLOWED_TRAVEL_SPONSOR_SPINE_SYSTEMS: frozenset[str] = frozenset({"sam", "sec", "ipeds_unitid", "ror"})
ALLOWED_STATE_LOBBYING_TRAVEL_PINS: frozenset[str] = frozenset({
    "state_lobbying",
    "senate_travel",
    "senate_travel_xml",
})
ALLOWED_STATE_LOBBYING_TRAVEL_PREFIXES: tuple[str, ...] = ("state_lobbying:",)

_OCD_PERSON_RE = re.compile(
    r"^ocd-person/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
)
_BIOGUIDE_RE = re.compile(r"^[A-Z][0-9]{6}$")
_STATE_RE = re.compile(r"^[A-Z]{2}$")
_YEAR_RE = re.compile(r"((?:19|20)[0-9]{2})")
_EMAIL_RE = re.compile(r"[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}", re.I)
_CIVIC_CLIENT_TOKENS: frozenset[str] = frozenset({
    "project", "projects", "local", "county", "city", "state", "town", "village",
    "campus", "fund", "funds", "campaign", "action", "committee", "center", "centre",
    "group", "network", "club", "party", "caucus", "chapter", "branch", "voice",
    "voices", "watch", "initiative", "forum", "conservancy", "rights", "justice",
    "defense", "health", "energy", "water", "power", "bank", "credit", "church",
    "temple", "synagogue", "mosque", "media", "press", "news", "radio", "sports",
    "arts", "park", "parks", "trust", "chamber", "coalition", "council", "board",
    "union", "guild", "league", "society", "institute", "foundation", "association",
    "federation", "alliance", "organization", "commission", "authority", "district",
    "agency", "department", "office", "bureau", "pac", "afl", "cio", "seiu", "afscme",
    "ibew", "atu", "ufcw", "uaw", "nea", "aft", "naacp", "aclu", "aarp", "nra",
})


_NUM_ONLY_ORG_RE = re.compile(r"^[0-9$,.\s%+-]+$")
_TRAILING_PAREN_TAG_RE = re.compile(r"\s*\([^)]{1,120}\)\s*$")
_PRE_COMMA_PAREN_TAG_RE = re.compile(r"\s*\([^)]{1,80}\)(?=\s*,)")
# Case-sensitive uppercase acronym/abbreviation tags only (`(PCI)`, `(NYS)`, `(AOPA)`),
# NEVER folding geographic/subsidiary disambiguators like `(California)` vs `(Texas)`.
_TRAILING_ACRONYM_PAREN_RE = re.compile(r"\s*\([A-Z0-9.&-]{2,12}\)\s*$")
_CA_ENTITY_ID_PREFIX_RE = re.compile(r"^[CEFP][0-9]", re.I)
# Tokens that identify organizations, municipalities, firms, committees, or agencies rather than human lobbyists.
# Excludes common personal names/surnames (`austin`, `washington`, `house`, `law`, `power`, `bank`, `son`,
# `dewey`, `denver`, `press`), which are handled via contextual multi-word phrases and `sdp.non_person_reason`.
_NON_PERSON_LOBBYIST_TOKENS: frozenset[str] = frozenset({
    "city", "county", "town", "village", "borough", "municipality", "district",
    "authority", "commission", "committee", "council", "board", "department",
    "agency", "office", "bureau", "ministry", "government", "governmental",
    "public", "affairs", "group", "associates", "partners", "partnership",
    "advisors", "advisers", "management", "capital", "holdings", "holding",
    "ventures", "investments", "investors", "services", "solutions", "strategies",
    "consulting", "consultants", "advocacy", "advocates", "relations",
    "communications", "legislative", "policy", "politics", "political",
    "firm", "firms", "attorneys", "attorney", "counsel", "judges",
    "network", "center", "centre", "project", "projects", "plaza",
    "alliance", "coalition", "majority", "association", "assn", "foundation",
    "institute", "society", "federation", "league", "union", "guild", "chamber",
    "club", "party", "caucus", "campaign", "pac", "superpac", "action",
    "fund", "funds", "trust", "ranchcorp", "corp", "corporation", "inc",
    "incorporated", "llc", "llp", "pllc", "ltd", "limited", "plc", "company",
    "enterprises", "industries", "international", "national", "global",
    "citizens", "voters", "taxpayers", "friends", "consumers", "workers",
    "employees", "teachers", "nurses", "hospital", "hospitals", "health",
    "healthcare", "medical", "energy", "water", "bancorp",
    "financial", "insurance", "realty", "properties", "media",
    "technologies", "technology", "systems", "labs", "pharma", "pharmaceuticals",
    "therapeutics", "sons", "bros", "brothers", "wyeth", "ingelheim",
    "boehringer", "tejon", "honeywell", "brandberry", "brandeberry",
    "california", "colorado", "texas", "minnesota", "alameda",
    "modesto", "sacramento", "oakland", "seattle",
})
_NON_PERSON_LOBBYIST_PHRASES_RE = re.compile(
    r"(?i)(?:"
    r"\b(?:city|county|town|state|village|port)\s+of\b"
    r"|\b(?:yes|no)\s+on\b"
    r"|\bpublic\s+affairs\b"
    r"|\bgovernmental?\s+(?:affairs|relations)\b"
    r"|\b(?:law|legal)\s+(?:office|offices|firm|group|center|corp|partners)\b"
    r"|\bdewey\s+square\b"
    r"|\b(?:white|state|clearing|publishing)\s+house\b"
    r"|\bbank\s+of\b|\b(?:first|national|wells|chase|commerce|savings|federal)\s+bank\b"
    r"|\b(?:associated|university|printing)\s+press\b"
    r"|\bpower\s+(?:company|co\.?|corp\.?|authority|group|partners|grid)\b"
    r"|\bl\.?\s*l\.?\s*[cp]\.?(?=\s|$|,)"
    r"|\b(?:law|legal|attorneys?|counsel|associates?|group|partners?|firm|cpa)\b.*\bp\.?[ac]\.?(?=\s|$|,)"
    r"|\b&\s*sons?\b"
    r")"
)


def _self_loop_org_key(raw_name: object) -> str:
    """Punctuation- and acronym-folded org key for self-lobbying suppression across firm/client namespaces."""
    s = clean_text(raw_name)
    if not s:
        return ""
    s = _TRAILING_ACRONYM_PAREN_RE.sub("", s)
    s = s.replace(".", "")
    return normalize_name(s)


def _clean_lobbyist_person_name(raw_name: object) -> str:
    """Clean a registered lobbyist person name, stripping CO/TX/CA parenthetical employer/title tags."""
    cleaned = clean_text(raw_name)
    if not cleaned:
        return ""
    # Strip pre-comma title/firm parentheticals ("Willens (Vice President), Todd" -> "Willens, Todd")
    # and trailing employer/title parentheticals ("Gerber, Lynn (Americans For Prosperity)" -> "Gerber, Lynn").
    cleaned = _PRE_COMMA_PAREN_TAG_RE.sub("", cleaned).strip()
    while True:
        stripped = _TRAILING_PAREN_TAG_RE.sub("", cleaned).strip()
        if stripped != cleaned and len(stripped) >= 3 and ("," in stripped or len(stripped.split()) >= 2):
            cleaned = stripped
        else:
            break
    return cleaned


def _is_valid_state_lobbying_org(
    raw_name: object, *, lob_name: str = "", is_client: bool = False
) -> bool:
    """Reject placeholders, numeric/dollar values, personal names, and self-named solo lobbyists from org minting."""
    cleaned = clean_text(raw_name)
    if not cleaned or _NUM_ONLY_ORG_RE.fullmatch(cleaned) or is_natural_person_or_placeholder_org(cleaned):
        return False
    norm = normalize_name(cleaned)
    if not norm or len(norm) < 2 or norm.isdigit():
        return False
    if lob_name and norm == normalize_name(lob_name):
        return False
    if has_corporate_or_institutional_marker(cleaned) or sdp.non_person_reason(cleaned) == "organization":
        return True
    if is_client:
        toks = set(norm.split())
        if toks & _CIVIC_CLIENT_TOKENS:
            return True
        if len(toks) >= 3 and any(ch.isdigit() for ch in cleaned):
            return True
    return False
_XML_FORBIDDEN_DECL_RE = re.compile(rb"<!(?:DOCTYPE|ENTITY)\b", re.I)
_FORBIDDEN_PERSONAL_PII_COLS: frozenset[str] = frozenset({
    "home_address",
    "residential_address",
    "personal_email",
    "personal_phone",
    "home_phone",
    "ssn",
    "birth_date",
    "date_of_birth",
    "dob",
    "spouse_name",
})
_MAX_TRAVEL_XML_BYTES = 128 * 1024 * 1024


def _slug_id(value: str, *, max_len: int = 48) -> str:
    s = re.sub(r"[^a-z0-9_.-]+", "-", value.strip().lower()).strip("-._")
    return s[:max_len] or "unknown"


def _to_decimal(val: object) -> Decimal:
    if val is None:
        return Decimal("0")
    try:
        d = Decimal(str(val))
        return d if d > 0 else Decimal("0")
    except InvalidOperation:
        return Decimal("0")


def _is_valid_lobbyist_person_name(raw_name: object) -> bool:
    """Validate & scrub registered state lobbyist person names (P0-2 & P1-6)."""
    cleaned = _clean_lobbyist_person_name(raw_name)
    if not cleaned or len(cleaned) < 2:
        return False
    if _EMAIL_RE.search(cleaned):
        return False
    # Reject digits ("Abdul0786", "89881 FORD", "YES ON 1A") and ampersands ("S.C. JOHNSON & SON").
    if any(ch.isdigit() for ch in cleaned) or "&" in cleaned or "/" in cleaned:
        return False
    if _NON_PERSON_LOBBYIST_PHRASES_RE.search(cleaned):
        return False
    norm = normalize_name(cleaned)
    if not norm or norm.isdigit() or norm in NATURAL_PERSON_ORG_PLACEHOLDERS:
        return False
    # Never mint corporate/organization/governmental strings as a person!
    if has_corporate_or_institutional_marker(cleaned) or sdp.is_non_person_or_error_name(cleaned):
        return False
    toks = norm.split()
    if len(toks) < 2 or len(toks) > 6:
        return False
    if set(toks) & _NON_PERSON_LOBBYIST_TOKENS:
        return False
    return True


def _probe_base_openstates_people(
    base_tables: dict[str, Path],
    scratch_dir: Path | None = None,
) -> tuple[dict[str, tuple[str, str]], dict[tuple[str, str], list[str]]]:
    """Return ``(by_ocd_id -> (person_id, norm_name), by_name_state -> [ocd_person_id, ...])`` excluding judicial people."""
    people_path = base_tables.get("linked/people")
    ids_path = base_tables.get("linked/entity-identifiers")
    redir_path = base_tables.get("linked/entity-redirects")
    orgs_path = base_tables.get("linked/organizations")
    rels_path = base_tables.get("linked/entity-relationships")
    if (
        not people_path
        or not ids_path
        or not Path(people_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}, {}
    con = open_duckdb(scratch_dir)
    try:
        pcols = register_parquet_literal(con, "b_people", Path(people_path))
        register_parquet_literal(con, "b_ids", Path(ids_path))
        if redir_path and Path(redir_path).is_file():
            register_parquet_literal(con, "b_redir", Path(redir_path))
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.person_id"
            res_pid = "COALESCE(r.current_id, i.person_id)"
            org_redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
            res_oid = "COALESCE(r.current_id, i.org_id)"
        else:
            redir_join = ""
            res_pid = "i.person_id"
            org_redir_join = ""
            res_oid = "i.org_id"

        if "state" in pcols:
            rows = con.execute(
                f"""
                WITH res AS (
                    SELECT i.source_system, i.source_identifier, {res_pid} AS pid
                    FROM b_ids AS i
                    {redir_join}
                    WHERE i.entity_kind = 'person' AND i.person_id IS NOT NULL
                ),
                judicial AS (
                    SELECT person_id AS pid FROM b_people
                    WHERE primary_role IN ('judge', 'non_article_iii_judge')
                    UNION
                    SELECT pid FROM res
                    WHERE source_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
                )
                SELECT r.source_identifier, p.person_id, p.canonical_name, UPPER(COALESCE(p.state, ''))
                FROM res AS r
                JOIN b_people AS p ON p.person_id = r.pid
                WHERE r.source_system = 'ocd_person'
                  AND p.status IN ('active', 'inactive')
                  AND p.audience = 'publishable'
                  AND p.person_id NOT IN (SELECT pid FROM judicial)
                """
            ).fetchall()
        else:
            state_cte = "person_states AS (SELECT CAST(NULL AS VARCHAR) AS ocd_id, CAST('' AS VARCHAR) AS st WHERE FALSE)"
            if (
                orgs_path
                and rels_path
                and Path(orgs_path).is_file()
                and Path(rels_path).is_file()
            ):
                register_parquet_literal(con, "b_orgs", Path(orgs_path))
                register_parquet_literal(con, "b_rels", Path(rels_path))
                state_cte = f"""
                ocd_org_states AS (
                    SELECT i.source_identifier AS ocd_org_id, UPPER(TRIM(COALESCE(o.state, ''))) AS st
                    FROM b_ids AS i
                    {org_redir_join}
                    JOIN b_orgs AS o ON o.org_id = {res_oid}
                    WHERE i.entity_kind = 'organization'
                      AND i.source_system = 'ocd_organization'
                      AND LENGTH(TRIM(COALESCE(o.state, ''))) = 2
                ),
                person_states AS (
                    SELECT DISTINCT rel.subject_identifier AS ocd_id, oo.st
                    FROM b_rels AS rel
                    JOIN ocd_org_states AS oo ON oo.ocd_org_id = rel.object_identifier
                    WHERE rel.subject_system = 'ocd_person'
                      AND rel.object_system = 'ocd_organization'
                )
                """
            rows = con.execute(
                f"""
                WITH res AS (
                    SELECT i.source_system, i.source_identifier, {res_pid} AS pid
                    FROM b_ids AS i
                    {redir_join}
                    WHERE i.entity_kind = 'person' AND i.person_id IS NOT NULL
                ),
                judicial AS (
                    SELECT person_id AS pid FROM b_people
                    WHERE primary_role IN ('judge', 'non_article_iii_judge')
                    UNION
                    SELECT pid FROM res
                    WHERE source_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
                ),
                {state_cte}
                SELECT DISTINCT r.source_identifier, p.person_id, p.canonical_name, COALESCE(ps.st, '')
                FROM res AS r
                JOIN b_people AS p ON p.person_id = r.pid
                LEFT JOIN person_states AS ps ON ps.ocd_id = r.source_identifier
                WHERE r.source_system = 'ocd_person'
                  AND p.status IN ('active', 'inactive')
                  AND p.audience = 'publishable'
                  AND p.person_id NOT IN (SELECT pid FROM judicial)
                """
            ).fetchall()

        by_ocd: dict[str, tuple[str, str]] = {}
        by_name_state: dict[tuple[str, str], list[str]] = {}
        for ocd_id_raw, pid_raw, cname_raw, st_raw in rows:
            ocd_id = clean_text(ocd_id_raw)
            norm = normalize_name(clean_text(cname_raw))
            st = clean_text(st_raw).upper()
            by_ocd[ocd_id] = (str(pid_raw), norm)
            if norm and st:
                bucket = by_name_state.setdefault((norm, st), [])
                if ocd_id not in bucket:
                    bucket.append(ocd_id)
        return by_ocd, by_name_state
    finally:
        con.close()


# Official constitutional whole-legislature names for all 50 U.S. states, DC, and territories.
# Used both to validate existing CISA .gov whole-legislature organizations (never conflating single chambers,
# executive branches, caucuses, or commissions with a bicameral legislature) and to anchor deterministic
# Tier-2 `state_legislature` (`state-leg:us-<st>`) bodies when base_tables lacks an OpenStates or CISA anchor.
STATE_LEGISLATURE_OFFICIAL_NAMES: Mapping[str, str] = {
    "AL": "Alabama Legislature",
    "AK": "Alaska Legislature",
    "AZ": "Arizona State Legislature",
    "AR": "Arkansas General Assembly",
    "CA": "California State Legislature",
    "CO": "Colorado General Assembly",
    "CT": "Connecticut General Assembly",
    "DE": "Delaware General Assembly",
    "FL": "Florida Legislature",
    "GA": "Georgia General Assembly",
    "HI": "Hawaii State Legislature",
    "ID": "Idaho Legislature",
    "IL": "Illinois General Assembly",
    "IN": "Indiana General Assembly",
    "IA": "Iowa General Assembly",
    "KS": "Kansas Legislature",
    "KY": "Kentucky General Assembly",
    "LA": "Louisiana State Legislature",
    "ME": "Maine Legislature",
    "MD": "Maryland General Assembly",
    "MA": "General Court of Massachusetts",
    "MI": "Michigan Legislature",
    "MN": "Minnesota Legislature",
    "MS": "Mississippi Legislature",
    "MO": "Missouri General Assembly",
    "MT": "Montana Legislature",
    "NE": "Nebraska Legislature",
    "NV": "Nevada Legislature",
    "NH": "New Hampshire General Court",
    "NJ": "New Jersey Legislature",
    "NM": "New Mexico Legislature",
    "NY": "New York State Legislature",
    "NC": "North Carolina General Assembly",
    "ND": "North Dakota Legislative Assembly",
    "OH": "Ohio General Assembly",
    "OK": "Oklahoma Legislature",
    "OR": "Oregon Legislative Assembly",
    "PA": "Pennsylvania General Assembly",
    "RI": "Rhode Island General Assembly",
    "SC": "South Carolina General Assembly",
    "SD": "South Dakota Legislature",
    "TN": "Tennessee General Assembly",
    "TX": "Texas Legislature",
    "UT": "Utah State Legislature",
    "VT": "Vermont General Assembly",
    "VA": "Virginia General Assembly",
    "WA": "Washington State Legislature",
    "WV": "West Virginia Legislature",
    "WI": "Wisconsin Legislature",
    "WY": "Wyoming Legislature",
    "DC": "Council of the District of Columbia",
    "PR": "Legislative Assembly of Puerto Rico",
    "AS": "Legislature of American Samoa",
    "GU": "Guam Legislature",
    "MP": "Northern Mariana Islands Commonwealth Legislature",
    "VI": "Legislature of the Virgin Islands",
}

_STATE_NAME_BY_CODE: Mapping[str, str] = {
    "AL": "Alabama",
    "AK": "Alaska",
    "AZ": "Arizona",
    "AR": "Arkansas",
    "CA": "California",
    "CO": "Colorado",
    "CT": "Connecticut",
    "DE": "Delaware",
    "FL": "Florida",
    "GA": "Georgia",
    "HI": "Hawaii",
    "ID": "Idaho",
    "IL": "Illinois",
    "IN": "Indiana",
    "IA": "Iowa",
    "KS": "Kansas",
    "KY": "Kentucky",
    "LA": "Louisiana",
    "ME": "Maine",
    "MD": "Maryland",
    "MA": "Massachusetts",
    "MI": "Michigan",
    "MN": "Minnesota",
    "MS": "Mississippi",
    "MO": "Missouri",
    "MT": "Montana",
    "NE": "Nebraska",
    "NV": "Nevada",
    "NH": "New Hampshire",
    "NJ": "New Jersey",
    "NM": "New Mexico",
    "NY": "New York",
    "NC": "North Carolina",
    "ND": "North Dakota",
    "OH": "Ohio",
    "OK": "Oklahoma",
    "OR": "Oregon",
    "PA": "Pennsylvania",
    "RI": "Rhode Island",
    "SC": "South Carolina",
    "SD": "South Dakota",
    "TN": "Tennessee",
    "TX": "Texas",
    "UT": "Utah",
    "VT": "Vermont",
    "VA": "Virginia",
    "WA": "Washington",
    "WV": "West Virginia",
    "WI": "Wisconsin",
    "WY": "Wyoming",
    "DC": "District of Columbia",
    "PR": "Puerto Rico",
    "AS": "American Samoa",
    "GU": "Guam",
    "MP": "Northern Mariana Islands",
    "VI": "Virgin Islands",
}


def _accepted_whole_legislature_names(state_code: str) -> frozenset[str]:
    """Return normalized whole-legislature canonical names accepted for ``state_code``."""
    st = state_code.upper()
    official = STATE_LEGISLATURE_OFFICIAL_NAMES.get(st)
    st_name = _STATE_NAME_BY_CODE.get(st)
    if not official or not st_name:
        return frozenset()
    cands = {
        official,
        f"The {official}",
        f"{st_name} Legislature",
        f"The {st_name} Legislature",
        f"{st_name} State Legislature",
        f"The {st_name} State Legislature",
        f"{st} Legislature",
        f"{st} State Legislature",
    }
    if st == "MA":
        cands.add("Massachusetts General Court")
    elif st == "NH":
        cands.add("General Court of New Hampshire")
    return frozenset(normalize_name(c) for c in cands if normalize_name(c))


_EXTRA_CISA_LEGISLATURE_PORTALS: Mapping[str, tuple[str, ...]] = {
    "AL": ("dotgov:alaleg.gov",),
}


def _cisa_legislature_portal_rank(state_code: str, cisa_identifier: str) -> int | None:
    """Rank official whole-legislature .gov portal identifiers; return ``None`` for non-portal/chamber domains."""
    st_up = state_code.upper()
    st_low = st_up.lower()
    st_name = _STATE_NAME_BY_CODE.get(st_up, "")
    st_slug = re.sub(r"[^a-z]+", "", st_name.lower())
    ident = clean_text(cisa_identifier).lower()
    expected = (
        f"dotgov:{st_low}leg.gov",
        f"dotgov:{st_low}legis.gov",
        f"dotgov:{st_low}legislature.gov",
        f"dotgov:{st_low}ga.gov",
        f"dotgov:{st_slug}legislature.gov" if st_slug else "",
        f"dotgov:{st_slug}generalassembly.gov" if st_slug else "",
        f"dotgov:legis{st_low}.gov",
        f"dotgov:leg{st_low}.gov",
        *_EXTRA_CISA_LEGISLATURE_PORTALS.get(st_up, ()),
    )
    for rank, candidate in enumerate(expected):
        if candidate and ident == candidate:
            return rank
    return None


def resolve_base_state_legislatures(
    base_tables: Mapping[str, Path],
    *,
    as_of: date | None = None,
    scratch_dir: Path | None = None,
) -> dict[str, tuple[str, str]]:
    """Return ``state_code -> (source_system, source_identifier)`` for existing canonical state legislatures.

    Precedence per state (fail-closed, zero duplicate minting, zero single-chamber or executive conflation):
    1. Active publishable OpenStates ``ocd_organization`` with ``org_kind = 'state_legislative_body'``
       whose canonical name matches the state's exact whole-legislature name allowlist (rejecting
       single chambers such as Senate/Assembly/House and executive offices).
    2. Active publishable ``state_legislature`` (``state-leg:us-<st>``) already present in ``base_tables``.
    3. Active publishable ``cisa_dotgov_org`` whose canonical name matches the state's exact whole-legislature
       name allowlist AND whose domain is an official whole-legislature portal (e.g., ``dotgov:coleg.gov``
       for Colorado General Assembly).
    """
    orgs_path = base_tables.get("linked/organizations")
    ids_path = base_tables.get("linked/entity-identifiers")
    redir_path = base_tables.get("linked/entity-redirects")
    if (
        not orgs_path
        or not ids_path
        or not Path(orgs_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}
    con = open_duckdb(scratch_dir)
    try:
        ocols = register_parquet_literal(con, "b_orgs", Path(orgs_path))
        icols = register_parquet_literal(con, "b_ids", Path(ids_path))
        if redir_path and Path(redir_path).is_file():
            register_parquet_literal(con, "b_redir", Path(redir_path))
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.org_id"
            res_oid = "COALESCE(r.current_id, i.org_id)"
        else:
            redir_join = ""
            res_oid = "i.org_id"
        date_filter = ""
        if as_of is not None:
            as_of_lit = f"DATE '{as_of.isoformat()}'"
            clauses: list[str] = []
            if "valid_from" in icols:
                clauses.append(f"(i.valid_from IS NULL OR i.valid_from <= {as_of_lit})")
            if "valid_through" in icols:
                clauses.append(f"(i.valid_through IS NULL OR i.valid_through >= {as_of_lit})")
            if clauses:
                date_filter = "AND " + " AND ".join(clauses)
        id_aud_filter = "AND i.audience = 'publishable'" if "audience" in icols else ""
        org_kind_sel = "COALESCE(o.org_kind, '')" if "org_kind" in ocols else "''"
        canon_sel = "COALESCE(o.canonical_name, '')" if "canonical_name" in ocols else "''"
        rows = con.execute(
            f"""
            SELECT UPPER(COALESCE(o.state, '')) AS st,
                   i.source_system,
                   i.source_identifier,
                   {org_kind_sel} AS org_kind,
                   {canon_sel} AS canonical_name
            FROM b_ids AS i
            {redir_join}
            JOIN b_orgs AS o ON o.org_id = {res_oid}
            WHERE i.entity_kind = 'organization'
              AND i.source_system IN ('ocd_organization', 'state_legislature', 'cisa_dotgov_org')
              AND i.is_primary = TRUE
              AND o.status IN ('active', 'inactive')
              AND o.audience = 'publishable'
              {id_aud_filter}
              {date_filter}
            """
        ).fetchall()

        ocd_by_state: dict[str, set[str]] = {}
        sl_by_state: dict[str, set[str]] = {}
        cisa_by_state: dict[str, list[tuple[int, str]]] = {}

        for st_raw, sys_raw, ident_raw, kind_raw, cname_raw in rows:
            st_c = clean_text(st_raw).upper()
            ident = clean_text(ident_raw)
            if not _STATE_RE.fullmatch(st_c) or not ident:
                continue
            sys_name = str(sys_raw)
            if sys_name == "ocd_organization":
                if "org_kind" not in ocols or str(kind_raw) == "state_legislative_body":
                    clean_nm = clean_text(cname_raw)
                    accepted = _accepted_whole_legislature_names(st_c)
                    if clean_nm and accepted:
                        norm_name = normalize_name(clean_nm)
                        norm_no_the = normalize_name(re.sub(r"(?i)^the\s+", "", clean_nm))
                        if norm_name in accepted or norm_no_the in accepted:
                            ocd_by_state.setdefault(st_c, set()).add(ident)
                    elif not clean_nm:
                        ocd_by_state.setdefault(st_c, set()).add(ident)
            elif sys_name == "state_legislature":
                if ident == f"state-leg:us-{st_c.lower()}":
                    sl_by_state.setdefault(st_c, set()).add(ident)
            elif sys_name == "cisa_dotgov_org":
                accepted = _accepted_whole_legislature_names(st_c)
                if not accepted:
                    continue
                norm_name = normalize_name(clean_text(cname_raw))
                norm_no_the = normalize_name(re.sub(r"(?i)^the\s+", "", clean_text(cname_raw)))
                if norm_name in accepted or norm_no_the in accepted:
                    rank = _cisa_legislature_portal_rank(st_c, ident)
                    if rank is not None:
                        cisa_by_state.setdefault(st_c, []).append((rank, ident))

        resolved: dict[str, tuple[str, str]] = {}
        all_states = set(ocd_by_state) | set(sl_by_state) | set(cisa_by_state)
        for st_c in sorted(all_states):
            ocd_hits = ocd_by_state.get(st_c, set())
            if len(ocd_hits) == 1:
                resolved[st_c] = ("ocd_organization", next(iter(ocd_hits)))
                continue
            sl_hits = sl_by_state.get(st_c, set())
            if len(sl_hits) == 1:
                resolved[st_c] = ("state_legislature", next(iter(sl_hits)))
                continue
            cisa_hits = sorted(set(cisa_by_state.get(st_c, [])))
            if cisa_hits:
                resolved[st_c] = ("cisa_dotgov_org", cisa_hits[0][1])
        return resolved
    finally:
        con.close()


def resolve_state_legislature_endpoint(
    state_code: str,
    *,
    base_state_legs: Mapping[str, tuple[str, str]],
    entity_obs_by_key: dict[str, dict[str, Any]],
    source_sha256: str,
    evidence_locator: str,
) -> tuple[str, str, str | None, str]:
    """Resolve a state legislature endpoint to ``(system, identifier, mention_text, assertion_basis)``.

    Uses an existing ``ocd_organization`` / ``state_legislature`` / whole-legislature ``cisa_dotgov_org``
    anchor from ``base_state_legs`` when present (zero duplicate minting). Otherwise, for recognized
    U.S. states/territories in ``STATE_LEGISLATURE_OFFICIAL_NAMES``, mints one deterministic Tier-2
    ``state_legislature`` (``state-leg:us-<st>``) ``state_legislative_body`` entity so ``state_lobbied_bill``
    edges project cleanly to L4 without conflating chambers or executive branches. Falls back to
    ``org_mention`` only for unrecognized jurisdiction codes.
    """
    st = clean_text(state_code).upper()
    if st in base_state_legs:
        leg_sys, leg_id = base_state_legs[st]
        return leg_sys, leg_id, None, "publisher_stated"

    official_name = STATE_LEGISLATURE_OFFICIAL_NAMES.get(st)
    if official_name is not None:
        anchor_id = f"state-leg:us-{st.lower()}"
        if anchor_id not in entity_obs_by_key:
            entity_obs_by_key[anchor_id] = {
                "obs_key": anchor_id,
                "entity_kind": "organization",
                "anchor_system": "state_legislature",
                "anchor_identifier": anchor_id,
                "canonical_name": official_name,
                "normalized_name": normalize_name(official_name) or anchor_id,
                "role_or_kind": "state_legislative_body",
                "parent_anchor_system": None,
                "parent_anchor_identifier": None,
                "state": st,
                "country": "US",
                "birth_year": None,
                "status": "active",
                "audience": "publishable",
                "mint_tier": "tier2_ref",
                "source_sha256": source_sha256,
                "evidence_locator": evidence_locator,
            }
        return "state_legislature", anchor_id, None, "publisher_stated"

    leg_label = f"{st} State Legislature"
    return (
        "org_mention",
        mention_identifier("state-legislature", normalize_name(leg_label)),
        leg_label,
        "publisher_stated_name_endpoint",
    )


def _probe_base_state_legislatures(base_tables: dict[str, Path]) -> dict[str, str]:
    """Backward-compatible wrapper returning ``state_code -> ocd_organization_id`` for OpenStates bodies."""
    return {
        st: ident
        for st, (sys_name, ident) in resolve_base_state_legislatures(base_tables).items()
        if sys_name == "ocd_organization"
    }


def _probe_base_senators(base_tables: dict[str, Path]) -> tuple[dict[str, list[str]], set[str]]:
    """Return ``(norm_name -> [bioguide_id, ...], verified_senator_bioguides)`` strictly for **Senate** non-judicial legislators (P1-6)."""
    people_path = base_tables.get("linked/people")
    ids_path = base_tables.get("linked/entity-identifiers")
    redir_path = base_tables.get("linked/entity-redirects")
    if (
        not people_path
        or not ids_path
        or not Path(people_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}, set()

    con = open_duckdb()
    try:
        pcols = register_parquet_literal(con, "b_people", Path(people_path))
        register_parquet_literal(con, "b_ids", Path(ids_path))
        if redir_path and Path(redir_path).is_file():
            register_parquet_literal(con, "b_redir", Path(redir_path))
            redir_join = "LEFT JOIN b_redir AS r ON r.superseded_id = i.person_id"
            res_pid = "COALESCE(r.current_id, i.person_id)"
        else:
            redir_join = ""
            res_pid = "i.person_id"

        # Senate chamber verification via `lis` identifier OR `source/bioguide-members-ref` chamber='senate'
        # OR `linked/people.chamber = 'senate'` (never matching House Representatives!).
        bio_ref_path = base_tables.get("source/bioguide-members-ref")
        senate_bioguides_from_ref: set[str] = set()
        if bio_ref_path and Path(bio_ref_path).is_file():
            bcols = register_parquet_literal(con, "b_bioref", Path(bio_ref_path))
            if "bioguide_id" in bcols and "chamber" in bcols:
                for (bid,) in con.execute(
                    "SELECT DISTINCT UPPER(TRIM(CAST(bioguide_id AS VARCHAR))) FROM b_bioref "
                    "WHERE LOWER(TRIM(COALESCE(CAST(chamber AS VARCHAR), ''))) IN ('senate', 'sen')"
                ).fetchall():
                    if bid and _BIOGUIDE_RE.fullmatch(str(bid)):
                        senate_bioguides_from_ref.add(str(bid))

        chamber_col_sql = (
            "LOWER(TRIM(COALESCE(CAST(p.chamber AS VARCHAR), '')))"
            if "chamber" in pcols
            else "''"
        )
        rows = con.execute(
            f"""
            WITH res AS (
                SELECT i.source_system, i.source_identifier, {res_pid} AS pid
                FROM b_ids AS i
                {redir_join}
                WHERE i.entity_kind = 'person' AND i.person_id IS NOT NULL
            ),
            judicial AS (
                SELECT person_id AS pid FROM b_people
                WHERE primary_role IN ('judge', 'non_article_iii_judge')
                UNION
                SELECT pid FROM res
                WHERE source_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
            ),
            has_lis AS (
                SELECT DISTINCT pid FROM res WHERE source_system = 'lis'
            )
            SELECT UPPER(TRIM(r.source_identifier)) AS bioguide_id,
                   p.canonical_name,
                   (l.pid IS NOT NULL) AS is_lis_senator,
                   ({chamber_col_sql} IN ('senate', 'sen')) AS is_chamber_senator
            FROM res AS r
            JOIN b_people AS p ON p.person_id = r.pid
            LEFT JOIN has_lis AS l ON l.pid = p.person_id
            WHERE r.source_system = 'bioguide'
              AND p.status IN ('active', 'inactive')
              AND p.audience = 'publishable'
              AND p.person_id NOT IN (SELECT pid FROM judicial)
            """
        ).fetchall()

        by_name: dict[str, list[str]] = {}
        senator_bioguides: set[str] = set()
        for bio_raw, cname_raw, is_lis, is_chamber_sen in rows:
            bio = clean_text(bio_raw).upper()
            cname = clean_text(cname_raw)
            if not _BIOGUIDE_RE.fullmatch(bio) or not cname:
                continue
            # P1-6: STRICT Senate-only filter — House Representatives NEVER qualify!
            if not (bool(is_lis) or bool(is_chamber_sen) or bio in senate_bioguides_from_ref):
                continue
            senator_bioguides.add(bio)
            norm = normalize_name(cname)
            if norm:
                by_name.setdefault(norm, []).append(bio)
                toks = norm.split()
                if len(toks) >= 2:
                    rev_variants = [f"{toks[-1]} {toks[0]}"]
                    if len(toks) >= 3:
                        # Support real Senate GiftRule OfficeName variants like
                        # "CAPITO, SHELLEY MOORE" and "RISCH, JAMES E".
                        rev_variants.append(f"{toks[-1]} {' '.join(toks[:-1])}")
                        rev_variants.append(f"{toks[-1]} {toks[0]} {toks[1][0]}")
                    for rev in rev_variants:
                        if bio not in by_name.setdefault(rev, []):
                            by_name[rev].append(bio)
        return by_name, senator_bioguides
    finally:
        con.close()


def _parse_senate_travel_xml_or_zip(path: Path) -> list[dict[str, Any]]:
    """Safely parse Senate ``GiftRule`` XML or ``giftruledata.zip`` (P2-3: full-XML case-insensitive DOCTYPE/ENTITY guard!)."""
    raw = path.read_bytes()
    if path.suffix.lower() == ".zip" or raw[:2] == b"PK":
        with zipfile.ZipFile(path, "r") as zf:
            xml_members = [m for m in zf.infolist() if not m.is_dir() and m.filename.lower().endswith(".xml")]
            if not xml_members:
                raise ValueError(f"Senate travel ZIP contains no XML member: {path}")
            selected = next((m for m in xml_members if m.filename.lower() == "giftrule.xml"), xml_members[0])
            if selected.file_size > _MAX_TRAVEL_XML_BYTES:
                raise ValueError(f"Senate travel XML member exceeds max size: {selected.file_size}")
            xml_bytes = zf.read(selected)
    else:
        if len(raw) > _MAX_TRAVEL_XML_BYTES:
            raise ValueError(f"Senate travel XML exceeds max size: {len(raw)}")
        xml_bytes = raw

    # P2-3: Scan ENTIRE xml_bytes case-insensitively (catches late or lowercase <!doctype / <!entity)!
    if _XML_FORBIDDEN_DECL_RE.search(xml_bytes):
        raise ValueError("Senate travel XML refuses DOCTYPE/ENTITY declarations fail-closed")

    text = xml_bytes.decode("utf-8-sig")
    root = ET.fromstring(text)
    if root.tag != "GiftRule":
        raise ValueError(f"Senate travel XML root must be 'GiftRule', got {root.tag!r}")

    records: list[dict[str, Any]] = []
    for filer_el in root.findall("dbo.filer"):
        for office_el in filer_el.findall("dbo.Office"):
            office_name = clean_text(office_el.attrib.get("OfficeName"))
            for doc_el in office_el.findall("dbo.Document"):
                ryear = clean_text(doc_el.attrib.get("ReportingYear"))
                begin_d = clean_text(doc_el.attrib.get("BeginTravelDate"))
                end_d = clean_text(doc_el.attrib.get("EndTravelDate"))
                rec_d = clean_text(doc_el.attrib.get("DateReceived"))
                doc_sponsor = clean_text(
                    doc_el.attrib.get("SponsorName") or doc_el.attrib.get("Sponsor")
                )
                dest = clean_text(doc_el.attrib.get("Destination"))
                for rep_el in doc_el.findall("dbo.Reports"):
                    sponsor = clean_text(
                        rep_el.attrib.get("SponsorName")
                        or rep_el.attrib.get("Sponsor")
                        or doc_sponsor
                    )
                    records.append({
                        "document_id": clean_text(rep_el.attrib.get("DocURL") or doc_el.attrib.get("DocumentID")),
                        "doc_url": clean_text(rep_el.attrib.get("DocURL")),
                        "reporting_year": int(ryear) if ryear.isdigit() else None,
                        "begin_travel_date": begin_d,
                        "end_travel_date": end_d,
                        "date_received": rec_d,
                        "report_title": clean_text(rep_el.attrib.get("ReportTitle")),
                        "office_name": office_name,
                        "sponsor_name": sponsor,
                        "destination": dest,
                        "bioguide_id": None,
                    })
    return records


@dataclass(frozen=True, slots=True)
class StateLobbyingAndTravelConnector:
    """Declarative Wave C connector for 6-state lobbying disclosures & Senate privately sponsored travel."""

    name: str = "state_lobbying_and_travel"
    version: str = "wavec.1.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier2_ref"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Bridges 6-state public lobbying disclosures into OpenStates (ocd_person/ocd_organization) "
                "and state_charters without bare-name dual-employment merges or synthetic bill orgs; emits "
                "Senate privately sponsored official travel strictly to Senate-only bioguides or us-senate "
                "without minting junior staffers; refuses all 52 U.S.C., 5 U.S.C., and personal PII fields."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-wavec-state-lobbying-travel",
            review_doc_path="evaluation/visual-reviews/wavec-state-lobbying-travel.md",
            original_path="raw/senate-travel/giftruledata.zip",
            original_sha256="edff153e26ed2f57b783492884214eb97bfbdcd75e1427f82168e21c758e6000",
            locator_or_page="giftrule.xml#GiftRule/dbo.filer;7BjNuKvaSUiUS5IUnAYCKw.pdf#p1-p2;state_lobbying:WA,CO,MN,TX,CA,NY",
            viewed_image_path="artifacts/spicyentities-wavec-visual-reviews-20261224/plates/wavec-state-lobbying-travel-sample.png",
            sample_limits="Full XML audit of live Senate giftruledata.zip (2,000 docs) + visual inspection of 2-page Member RE-3 PDF 7BjNuKvaSUiUS5IUnAYCKw.pdf + reused Frontier 1 raw visual reviews across 6 states (WA, CO, MN, TX, CA, NY); documented giftrule.xml sponsor-in-PDF structural gap and extended Senator OfficeName middle-name matching.",
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#wavec-state-lobbying-travel"
    identifier_systems: tuple[str, ...] = (
        "state_lobbying_firm",
        "state_lobbying_client",
        "state_lobbyist",
        "state_legislature",
        "state_charter",
        "ocd_person",
        "ocd_organization",
        "cisa_dotgov_org",
        "bioguide",
        "congressional_institution",
        "sam",
        "sec",
        "ipeds_unitid",
        "ror",
    )
    relationship_types: tuple[str, ...] = (
        "state_lobbies_for",
        "state_lobbyist_at",
        "state_lobbied_bill",
        "state_official_dual_employment",
        "sponsored_official_travel",
    )
    asserters: tuple[str, ...] = (
        ASSERTER_STATE_LOBBYING,
        ASSERTER_SENATE_TRAVEL,
    )

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if not ctx.input_pins:
            raise ValueError(
                "StateLobbyingAndTravelConnector requires 'state_lobbying*' and/or 'senate_travel*'"
            )

        for pin_key, pin in ctx.input_pins.items():
            assert_statutory_walls_on_pin(
                pin_key,
                pin,
                connector_name=self.name,
                allowed_pin_keys=ALLOWED_STATE_LOBBYING_TRAVEL_PINS,
                allowed_pin_prefixes=ALLOWED_STATE_LOBBYING_TRAVEL_PREFIXES,
            )

        state_pins: list[ConnectorInputPin] = []
        if "state_lobbying" in ctx.input_pins:
            state_pins.append(ctx.input_pins["state_lobbying"])
        for k in sorted(ctx.input_pins):
            if k.startswith("state_lobbying:"):
                state_pins.append(ctx.input_pins[k])
        travel_pq_pin = ctx.input_pins.get("senate_travel")
        travel_xml_pin = ctx.input_pins.get("senate_travel_xml")

        used_pins: list[ConnectorInputPin] = []
        for pin in (*state_pins, travel_pq_pin, travel_xml_pin):
            if pin is not None:
                assert_local_file_pin(pin, connector_name=self.name)
                verify_input_pin(pin)
                used_pins.append(pin)

        base_tables_dict = dict(ctx.base_tables)
        by_ein, by_name_state, _ = probe_base_orgs(
            ctx.base_tables,
            allowed_systems=(ALLOWED_STATE_ORG_SPINE_SYSTEMS - {"state_charter"})
            | ALLOWED_TRAVEL_SPONSOR_SPINE_SYSTEMS,
            include_ein=False,
            scratch_dir=ctx.scratch_dir,
        )
        base_charters: dict[tuple[str, str], tuple[str, str, str, str]] = {}
        base_ocd_by_id, base_ocd_by_name_state = _probe_base_openstates_people(
            base_tables_dict, scratch_dir=ctx.scratch_dir
        )
        base_state_leg = resolve_base_state_legislatures(
            base_tables_dict, as_of=ctx.as_of, scratch_dir=ctx.scratch_dir
        )
        base_senators_by_name, verified_senator_bioguides = _probe_base_senators(base_tables_dict)
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        entity_obs_by_key: dict[str, dict[str, Any]] = {}
        rel_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        seen_dual_holds: set[str] = set()

        # Cross-pin exact PK accumulators (P1-3!)
        lobbies_for_pk: dict[tuple[str, str, str, str, date], dict[str, Any]] = {}
        lobbyist_at_pk: dict[tuple[str, str, str, date], dict[str, Any]] = {}
        bill_pk: dict[tuple[str, str, str, str, date], dict[str, Any]] = {}
        dual_pk: dict[tuple[str, str, str, date], dict[str, Any]] = {}
        trav_pk: dict[tuple[str, str, str, str, date], dict[str, Any]] = {}

        def _anchor_state_org(
            kind_prefix: str,
            anchor_sys: str,
            role_kind: str,
            state_code: str,
            native_id: str,
            org_name: str,
            charter_id: str | None,
            source_sha256: str,
            ev_locator: str,
        ) -> tuple[str, str]:
            # P0-3: Check hit[1] in ALLOWED_STATE_ORG_SPINE_SYSTEMS!
            if charter_id and ("state_charter", charter_id) in base_charters:
                hit = base_charters[("state_charter", charter_id)]
                if hit[1] in ALLOWED_STATE_ORG_SPINE_SYSTEMS:
                    return hit[1], hit[2]
            matched = match_corroborated_org(
                org_name,
                allowed_systems=ALLOWED_STATE_ORG_SPINE_SYSTEMS,
                state=state_code,
                by_ein=by_ein,
                by_name_state=by_name_state,
            )
            if matched is not None:
                return matched[0], matched[1]

            st_low = state_code.lower()
            ident_part = _slug_id(native_id) if native_id else _slug_id(normalize_name(org_name))
            anchor_id = f"{kind_prefix}:{st_low}:{ident_part}"
            if anchor_id not in entity_obs_by_key:
                entity_obs_by_key[anchor_id] = {
                    "obs_key": anchor_id,
                    "entity_kind": "organization",
                    "anchor_system": anchor_sys,
                    "anchor_identifier": anchor_id,
                    "canonical_name": org_name,
                    "normalized_name": normalize_name(org_name) or ident_part,
                    "role_or_kind": role_kind,
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": state_code,
                    "country": "US",
                    "birth_year": None,
                    "status": "active",
                    "audience": "publishable",
                    "mint_tier": "tier2_ref",
                    "source_sha256": source_sha256,
                    "evidence_locator": ev_locator,
                }
            return anchor_sys, anchor_id

        con = open_duckdb(ctx.scratch_dir)
        try:
            # First pass: collect only concrete charter IDs referenced by state_pins (avoids loading 16M charters!)
            cand_charter_ids: set[str] = set()
            pin_cols_cache: list[tuple[str, ConnectorInputPin, set[str]]] = []
            for p_idx, spin in enumerate(state_pins):
                vname = f"state_lob_{p_idx}"
                cols = register_parquet_literal(con, vname, Path(spin.path))
                assert_no_forbidden_columns(
                    cols,
                    connector_name=self.name,
                    view_name=vname,
                    extra_forbidden_cols=_FORBIDDEN_PERSONAL_PII_COLS,
                )
                pin_cols_cache.append((vname, spin, cols))
                for c_col in ("firm_state_charter_id", "client_state_charter_id", "state_charter_id"):
                    if c_col in cols:
                        for (cid_val,) in con.execute(
                            f"SELECT DISTINCT TRIM(CAST({c_col} AS VARCHAR)) FROM {vname} "
                            f"WHERE NULLIF(TRIM(CAST({c_col} AS VARCHAR)), '') IS NOT NULL"
                        ).fetchall():
                            if cid_val:
                                cand_charter_ids.add(str(cid_val))

            if cand_charter_ids:
                base_charters = probe_base_system_ids(
                    ctx.base_tables,
                    entity_kind="organization",
                    source_systems=("state_charter",),
                    candidate_ids=cand_charter_ids,
                    scratch_dir=ctx.scratch_dir,
                )

            as_of_year = ctx.as_of.year

            # 1. Frontier 1 State Lobbying Parquets (DuckDB SQL pre-aggregated per edge family for 5.66M+ scale!)
            for vname, spin, cols in pin_cols_cache:
                def _col_str(*candidates: str) -> str:
                    for c in candidates:
                        if c in cols:
                            return f"TRIM(COALESCE(CAST({c} AS VARCHAR), ''))"
                    return "''"

                def _col_date(*candidates: str) -> str:
                    for c in candidates:
                        if c in cols:
                            return f"TRY_CAST(SUBSTRING(TRIM(CAST({c} AS VARCHAR)), 1, 10) AS DATE)"
                    return "CAST(NULL AS DATE)"

                def _col_dec(*candidates: str) -> str:
                    for c in candidates:
                        if c in cols:
                            return (
                                f"GREATEST(COALESCE(TRY_CAST(REPLACE(REPLACE(TRIM(CAST({c} AS VARCHAR)), ',', ''), '$', '') "
                                f"AS DECIMAL(18,2)), 0), 0)"
                            )
                    return "CAST(0 AS DECIMAL(18,2))"

                st_raw_sql = _col_str("state_code", "state", "jurisdiction")
                st_norm_sql = (
                    f"CASE WHEN UPPER({st_raw_sql}) LIKE 'US-%' THEN SUBSTRING(UPPER({st_raw_sql}), 4, 2) "
                    f"ELSE UPPER({st_raw_sql}) END"
                )
                yr_raw_sql = _col_str("filing_year", "session_year", "year", "reporting_year")
                pstart_sql = _col_date("period_start", "effective_date", "filing_date", "report_date")
                pend_sql = _col_date("period_end", "termination_date", "report_date", "filing_date")

                if "filer_type" in cols and "filer_name" in cols:
                    firm_nm_sql = (
                        "CASE WHEN LOWER(TRIM(COALESCE(CAST(filer_type AS VARCHAR), ''))) = 'client' THEN '' "
                        f"ELSE {_col_str('firm_name', 'registrant_name', 'lobbyist_or_firm_name', 'filer_name')} END"
                    )
                    cli_nm_sql = (
                        "CASE WHEN LOWER(TRIM(COALESCE(CAST(filer_type AS VARCHAR), ''))) = 'client' "
                        f"THEN TRIM(COALESCE(CAST(filer_name AS VARCHAR), '')) "
                        f"ELSE {_col_str('client_name', 'client_or_employer_name', 'beneficial_client_name')} END"
                    )
                else:
                    firm_nm_sql = _col_str("firm_name", "registrant_name", "lobbyist_or_firm_name", "filer_name")
                    cli_nm_sql = _col_str("client_name", "client_or_employer_name", "beneficial_client_name")

                rec_id_sql = _col_str("record_id", "filing_id", "registration_id", "report_id")
                lvl_type_sql = _col_str("level_or_type")
                lob_id_sql = _col_str("lobbyist_id")
                lob_nm_sql = _col_str("lobbyist_name", "official_or_employee_name")
                firm_id_sql = _col_str("firm_id", "employer_or_firm_id", "registrant_id")
                cli_id_sql = _col_str("client_id", "client_or_employer_id")
                bill_sql = _col_str("bill_id", "bill_number", "bill_or_subject_id")
                pos_sql = _col_str("position", "bill_position", "position_norm")
                comp_sql = _col_dec("compensation_usd", "amount_usd", "total_amount", "compensation_amount")
                ocd_sql = _col_str("openstates_person_id", "ocd_person_id")
                dual_sql = _col_str("official_dual_role", "public_office_held", "public_office_or_description")
                fch_sql = _col_str("firm_state_charter_id")
                cch_sql = _col_str("client_state_charter_id", "state_charter_id")
                max_plausible_year = as_of_year + 5

                con.execute(
                    f"""
                    CREATE OR REPLACE TEMP VIEW _norm_lob AS
                    WITH base_r AS (
                        SELECT
                            {rec_id_sql} AS rec_id,
                            UPPER({lvl_type_sql}) AS lvl_type,
                            {st_norm_sql} AS st,
                            TRY_CAST(NULLIF(regexp_extract({yr_raw_sql}, '((?:19|20)[0-9]{{2}})', 1), '') AS INTEGER) AS yr_start,
                            TRY_CAST(NULLIF(regexp_extract({yr_raw_sql}, '(?:19|20)[0-9]{{2}}[^0-9]+((?:19|20)[0-9]{{2}})', 1), '') AS INTEGER) AS yr_end,
                            CASE
                                WHEN {pstart_sql} BETWEEN DATE '1970-01-01' AND make_date({max_plausible_year}, 12, 31)
                                THEN {pstart_sql}
                                ELSE CAST(NULL AS DATE)
                            END AS pstart,
                            CASE
                                WHEN {pend_sql} BETWEEN DATE '1970-01-01' AND make_date({max_plausible_year}, 12, 31)
                                THEN {pend_sql}
                                ELSE CAST(NULL AS DATE)
                            END AS pend,
                            {lob_id_sql} AS lob_id,
                            {lob_nm_sql} AS lob_nm,
                            {firm_id_sql} AS firm_id,
                            {firm_nm_sql} AS firm_nm,
                            {cli_id_sql} AS cli_id,
                            {cli_nm_sql} AS cli_nm,
                            {bill_sql} AS bill_id,
                            LOWER({pos_sql}) AS pos,
                            {comp_sql} AS comp_usd,
                            {ocd_sql} AS ocd_pid,
                            {dual_sql} AS dual_role,
                            {fch_sql} AS firm_charter,
                            {cch_sql} AS cli_charter
                        FROM {vname}
                    ),
                    dated AS (
                        SELECT
                            *,
                            LEAST(GREATEST(COALESCE(yr_start, EXTRACT(YEAR FROM pstart)::INTEGER, {as_of_year}), 1970), {max_plausible_year}) AS fy,
                            LEAST(GREATEST(COALESCE(yr_end, yr_start, EXTRACT(YEAR FROM pend)::INTEGER, EXTRACT(YEAR FROM pstart)::INTEGER, {as_of_year}), 1970), {max_plausible_year}) AS fy_end
                        FROM base_r
                        WHERE regexp_full_match(st, '^[A-Z]{{2}}$')
                    ),
                    bounded AS (
                        SELECT
                            *,
                            COALESCE(pstart, make_date(fy, 1, 1)) AS raw_from,
                            COALESCE(pend, make_date(fy_end, 12, 31)) AS raw_through
                        FROM dated
                    )
                    SELECT
                        COALESCE(NULLIF(rec_id, ''), st || ':' || CAST(fy AS VARCHAR)) AS rec_id,
                        lvl_type,
                        st,
                        fy,
                        LEAST(raw_from, raw_through) AS v_from,
                        GREATEST(raw_from, raw_through) AS v_through,
                        lob_id,
                        lob_nm,
                        firm_id,
                        firm_nm,
                        cli_id,
                        cli_nm,
                        bill_id,
                        pos,
                        comp_usd,
                        ocd_pid,
                        dual_role,
                        firm_charter,
                        cli_charter
                    FROM bounded
                    """
                )

                # (a) state_lobbies_for (DuckDB grouped!)
                # P0-2 / Gate A: Allowlist CA firm-client authorization forms (F602) when form type is populated,
                # exclude rows where client_or_employer_id == lobbyist_id or firm_id == client_id, and suppress
                # self-loops BEFORE committing any newly minted entity_obs so suppressed loops never mint orphans.
                for (
                    st, fy, v_from, v_through, firm_id, firm_nm, firm_ch, cli_id, cli_nm, cli_ch,
                    comp_sum, cnt, prim_rec,
                ) in con.execute(
                    """
                    SELECT
                        st, fy, v_from, MAX(v_through) AS v_through,
                        firm_id, firm_nm, firm_charter,
                        cli_id, cli_nm, cli_charter,
                        SUM(comp_usd) AS comp_sum,
                        COUNT(*) AS cnt,
                        MIN(rec_id) AS prim_rec
                    FROM _norm_lob
                    WHERE firm_nm <> '' AND cli_nm <> ''
                      AND NOT (st = 'CA' AND lvl_type <> '' AND lvl_type <> 'F602')
                      AND NOT (lob_id <> '' AND cli_id <> '' AND lob_id = cli_id)
                      AND NOT (firm_id <> '' AND cli_id <> '' AND firm_id = cli_id)
                    GROUP BY st, fy, v_from, firm_id, firm_nm, firm_charter, cli_id, cli_nm, cli_charter
                    """
                ).fetchall():
                    if not _is_valid_state_lobbying_org(firm_nm, is_client=False):
                        continue
                    if not _is_valid_state_lobbying_org(cli_nm, is_client=True):
                        continue
                    # Suppress self-lobbying across distinct slob-firm:/slob-client: namespaces BEFORE anchoring!
                    if _self_loop_org_key(firm_nm) == _self_loop_org_key(cli_nm):
                        continue
                    ev_base = (
                        f"spicy-regs:state_lobbying@sha256:{spin.sha256}"
                        f"#{compact_json({'record_id': str(prim_rec), 'state_code': str(st), 'year': int(fy)})}"
                    )
                    pre_obs_len = len(entity_obs_by_key)
                    firm_anchor = _anchor_state_org(
                        "slob-firm", "state_lobbying_firm", "state_lobbying_firm",
                        str(st), str(firm_id), str(firm_nm), str(firm_ch) or None,
                        spin.sha256, ev_base,
                    )
                    cli_anchor = _anchor_state_org(
                        "slob-client", "state_lobbying_client", "state_lobbying_client",
                        str(st), str(cli_id), str(cli_nm), str(cli_ch) or None,
                        spin.sha256, ev_base,
                    )
                    firm_canon = (entity_obs_by_key.get(firm_anchor[1]) or {}).get("canonical_name") or str(firm_nm)
                    cli_canon = (entity_obs_by_key.get(cli_anchor[1]) or {}).get("canonical_name") or str(cli_nm)
                    if firm_anchor == cli_anchor or _self_loop_org_key(firm_canon) == _self_loop_org_key(cli_canon):
                        # O(1) rollback of any newly inserted entity_obs so suppressed self-loops never leave orphans.
                        while len(entity_obs_by_key) > pre_obs_len:
                            entity_obs_by_key.popitem()
                        continue
                    lkey = (firm_anchor[0], firm_anchor[1], cli_anchor[0], cli_anchor[1], v_from)
                    cur = lobbies_for_pk.get(lkey)
                    comp_d = _to_decimal(comp_sum)
                    if cur is None:
                        lobbies_for_pk[lkey] = {
                            "state": str(st),
                            "fy": int(fy),
                            "v_through": v_through,
                            "comp_usd": comp_d,
                            "count": int(cnt),
                            "primary_rec": str(prim_rec),
                            "sha256": spin.sha256,
                        }
                    else:
                        cur["comp_usd"] += comp_d
                        cur["count"] += int(cnt)
                        if v_through > cur["v_through"]:
                            cur["v_through"] = v_through
                        if str(prim_rec) < cur["primary_rec"]:
                            cur["primary_rec"] = str(prim_rec)
                            cur["sha256"] = spin.sha256

                # (b) state_lobbyist_at (DuckDB grouped!)
                # P0-2: Restrict CA state_lobbyist minting strictly to individual lobbyist forms (F604/F615)
                # and reject entity ID prefixes (C/E/F/P); strip CO/TX parenthetical employer/title tags!
                for (
                    st, fy, v_from, v_through, lob_id, lob_nm,
                    firm_id, firm_nm, firm_ch, cli_id, cli_nm, cli_ch, cnt, prim_rec,
                ) in con.execute(
                    """
                    SELECT
                        st, fy, v_from, MAX(v_through) AS v_through,
                        lob_id, lob_nm,
                        firm_id, firm_nm, firm_charter,
                        CASE WHEN lob_id <> '' AND cli_id = lob_id THEN '' ELSE cli_id END AS cli_id,
                        cli_nm, cli_charter,
                        COUNT(*) AS cnt,
                        MIN(rec_id) AS prim_rec
                    FROM _norm_lob
                    WHERE lob_id <> '' AND lob_nm <> '' AND (firm_nm <> '' OR cli_nm <> '')
                      AND NOT (st = 'CA' AND lvl_type <> '' AND lvl_type NOT IN ('F604', 'F615'))
                      AND NOT (st = 'CA' AND regexp_matches(UPPER(lob_id), '^[CEFP][0-9]'))
                    GROUP BY st, fy, v_from, lob_id, lob_nm, firm_id, firm_nm, firm_charter,
                             CASE WHEN lob_id <> '' AND cli_id = lob_id THEN '' ELSE cli_id END,
                             cli_nm, cli_charter
                    """
                ).fetchall():
                    if str(st) == "CA" and _CA_ENTITY_ID_PREFIX_RE.match(str(lob_id)):
                        continue
                    clean_lob_nm = _clean_lobbyist_person_name(lob_nm)
                    if not _is_valid_lobbyist_person_name(clean_lob_nm):
                        continue
                    ev_base = (
                        f"spicy-regs:state_lobbying@sha256:{spin.sha256}"
                        f"#{compact_json({'record_id': str(prim_rec), 'state_code': str(st), 'year': int(fy)})}"
                    )
                    target_org: tuple[str, str] | None = None
                    if firm_nm and _is_valid_state_lobbying_org(firm_nm, lob_name=clean_lob_nm, is_client=False):
                        target_org = _anchor_state_org(
                            "slob-firm", "state_lobbying_firm", "state_lobbying_firm",
                            str(st), str(firm_id), str(firm_nm), str(firm_ch) or None,
                            spin.sha256, ev_base,
                        )
                    elif cli_nm and _is_valid_state_lobbying_org(cli_nm, lob_name=clean_lob_nm, is_client=True):
                        target_org = _anchor_state_org(
                            "slob-client", "state_lobbying_client", "state_lobbying_client",
                            str(st), str(cli_id), str(cli_nm), str(cli_ch) or None,
                            spin.sha256, ev_base,
                        )
                    if target_org is None:
                        continue
                    slob_id = f"slob-person:{str(st).lower()}:{_slug_id(str(lob_id))}"
                    if slob_id not in entity_obs_by_key:
                        entity_obs_by_key[slob_id] = {
                            "obs_key": slob_id,
                            "entity_kind": "person",
                            "anchor_system": "state_lobbyist",
                            "anchor_identifier": slob_id,
                            "canonical_name": clean_lob_nm,
                            "normalized_name": normalize_name(clean_lob_nm) or _slug_id(str(lob_id)),
                            "role_or_kind": "lobbyist",
                            "parent_anchor_system": None,
                            "parent_anchor_identifier": None,
                            "state": str(st),
                            "country": "US",
                            "birth_year": None,
                            "status": "active",
                            "audience": "publishable",
                            "mint_tier": "tier2_ref",
                            "source_sha256": spin.sha256,
                            "evidence_locator": ev_base,
                        }
                    lakey = (slob_id, target_org[0], target_org[1], v_from)
                    lacur = lobbyist_at_pk.get(lakey)
                    if lacur is None:
                        lobbyist_at_pk[lakey] = {
                            "state": str(st),
                            "fy": int(fy),
                            "v_through": v_through,
                            "count": int(cnt),
                            "primary_rec": str(prim_rec),
                            "sha256": spin.sha256,
                        }
                    else:
                        lacur["count"] += int(cnt)
                        if v_through > lacur["v_through"]:
                            lacur["v_through"] = v_through
                        if str(prim_rec) < lacur["primary_rec"]:
                            lacur["primary_rec"] = str(prim_rec)
                            lacur["sha256"] = spin.sha256

                # (c) state_lobbied_bill (DuckDB grouped — collapses 2.31M bill rows in <1s!)
                for (
                    st, fy, v_from, v_through,
                    firm_id, firm_nm, firm_ch, cli_id, cli_nm, cli_ch,
                    bills_list, pos_list, cnt, prim_rec,
                ) in con.execute(
                    """
                    SELECT
                        st, fy, v_from, MAX(v_through) AS v_through,
                        firm_id, firm_nm, firm_charter,
                        cli_id, cli_nm, cli_charter,
                        list_slice(LIST(DISTINCT bill_id ORDER BY bill_id), 1, 25) AS bills_list,
                        LIST(DISTINCT NULLIF(pos, '') ORDER BY NULLIF(pos, '')) AS pos_list,
                        COUNT(*) AS cnt,
                        MIN(rec_id) AS prim_rec
                    FROM _norm_lob
                    WHERE bill_id <> '' AND (cli_nm <> '' OR firm_nm <> '')
                    GROUP BY st, fy, v_from, firm_id, firm_nm, firm_charter, cli_id, cli_nm, cli_charter
                    """
                ).fetchall():
                    ev_base = (
                        f"spicy-regs:state_lobbying@sha256:{spin.sha256}"
                        f"#{compact_json({'record_id': str(prim_rec), 'state_code': str(st), 'year': int(fy)})}"
                    )
                    bill_actor: tuple[str, str] | None = None
                    if cli_nm and _is_valid_state_lobbying_org(cli_nm, is_client=True):
                        bill_actor = _anchor_state_org(
                            "slob-client", "state_lobbying_client", "state_lobbying_client",
                            str(st), str(cli_id), str(cli_nm), str(cli_ch) or None,
                            spin.sha256, ev_base,
                        )
                    elif firm_nm and _is_valid_state_lobbying_org(firm_nm, is_client=False):
                        bill_actor = _anchor_state_org(
                            "slob-firm", "state_lobbying_firm", "state_lobbying_firm",
                            str(st), str(firm_id), str(firm_nm), str(firm_ch) or None,
                            spin.sha256, ev_base,
                        )
                    if bill_actor is None:
                        continue
                    st_str = str(st)
                    leg_sys, leg_id, leg_mention, leg_basis = resolve_state_legislature_endpoint(
                        st_str,
                        base_state_legs=base_state_leg,
                        entity_obs_by_key=entity_obs_by_key,
                        source_sha256=spin.sha256,
                        evidence_locator=ev_base,
                    )
                    if bill_actor == (leg_sys, leg_id):
                        continue
                    b_set = {str(b) for b in (bills_list or ()) if b}
                    p_set = {str(p) for p in (pos_list or ()) if p}
                    bkey = (bill_actor[0], bill_actor[1], leg_sys, leg_id, v_from)
                    bcur = bill_pk.get(bkey)
                    if bcur is None:
                        bill_pk[bkey] = {
                            "state": st_str,
                            "fy": int(fy),
                            "leg_mention": leg_mention,
                            "leg_basis": leg_basis,
                            "bills": b_set,
                            "positions": p_set,
                            "v_through": v_through,
                            "count": int(cnt),
                            "primary_rec": str(prim_rec),
                            "sha256": spin.sha256,
                        }
                    else:
                        bcur["count"] += int(cnt)
                        if len(bcur["bills"]) < 25:
                            bcur["bills"].update(b_set)
                        bcur["positions"].update(p_set)
                        if v_through > bcur["v_through"]:
                            bcur["v_through"] = v_through
                        if str(prim_rec) < bcur["primary_rec"]:
                            bcur["primary_rec"] = str(prim_rec)
                            bcur["sha256"] = spin.sha256

                # (d) state_official_dual_employment (compact filtered subset!)
                for (
                    rec_id, st, fy, v_from, v_through, lob_nm,
                    firm_id, firm_nm, firm_ch, cli_id, cli_nm, cli_ch,
                    ocd_pid, dual_role,
                ) in con.execute(
                    """
                    SELECT
                        rec_id, st, fy, v_from, v_through, lob_nm,
                        firm_id, firm_nm, firm_charter,
                        cli_id, cli_nm, cli_charter,
                        ocd_pid, dual_role
                    FROM _norm_lob
                    WHERE (dual_role <> '' OR ocd_pid <> '')
                      AND (firm_nm <> '' OR cli_nm <> '')
                    """
                ).fetchall():
                    ev_base = (
                        f"spicy-regs:state_lobbying@sha256:{spin.sha256}"
                        f"#{compact_json({'record_id': str(rec_id), 'state_code': str(st), 'year': int(fy)})}"
                    )
                    clean_lob_nm = _clean_lobbyist_person_name(lob_nm)
                    target_org = None
                    if firm_nm and _is_valid_state_lobbying_org(firm_nm, lob_name=clean_lob_nm, is_client=False):
                        target_org = _anchor_state_org(
                            "slob-firm", "state_lobbying_firm", "state_lobbying_firm",
                            str(st), str(firm_id), str(firm_nm), str(firm_ch) or None,
                            spin.sha256, ev_base,
                        )
                    elif cli_nm and _is_valid_state_lobbying_org(cli_nm, lob_name=clean_lob_nm, is_client=True):
                        target_org = _anchor_state_org(
                            "slob-client", "state_lobbying_client", "state_lobbying_client",
                            str(st), str(cli_id), str(cli_nm), str(cli_ch) or None,
                            spin.sha256, ev_base,
                        )
                    if target_org is None:
                        continue
                    resolved_ocd: str | None = None
                    explicit_ocd = str(ocd_pid or "")
                    if explicit_ocd and _OCD_PERSON_RE.fullmatch(explicit_ocd):
                        if explicit_ocd in base_ocd_by_id:
                            resolved_ocd = explicit_ocd
                    elif clean_lob_nm:
                        norm_l = normalize_name(clean_lob_nm)
                        hits = base_ocd_by_name_state.get((norm_l, str(st)), [])
                        if len(hits) == 1:
                            resolved_ocd = hits[0]
                        elif len(hits) > 1:
                            hkey = f"{st}:{norm_l}"
                            if hkey not in seen_dual_holds:
                                seen_dual_holds.add(hkey)
                                handle = mention_identifier("state-dual-emp", hkey)
                                jq_rows.append({
                                    "record_kind": "review_queue",
                                    "entity_kind": "person",
                                    "left_source_system": "person_mention",
                                    "left_source_identifier": handle,
                                    "right_source_system": None,
                                    "right_source_identifier": None,
                                    "verdict_or_proposed": "positive",
                                    "evidence_grade": None,
                                    "method_version": STATE_LOBBYING_TRAVEL_METHOD_VERSION,
                                    "actor": STATE_LOBBYING_TRAVEL_ACTOR,
                                    "created_at": now_utc,
                                    "retracted_at": None,
                                    "rationale_or_detail": f"Ambiguous state official dual-employment match in {st} ({len(hits)} OpenStates candidates)",
                                    "audience": "internal_evidence_only",
                                    "category": "state-dual-employment-ambiguous",
                                    "reason": "Ambiguous multi-candidate OpenStates namesake held out of state_official_dual_employment",
                                    "locator": ev_base,
                                    "disposition": "held",
                                    "ruling": RULING_DUAL_EMP_AMBIGUOUS,
                                    "source_sha256": spin.sha256,
                                })
                    if resolved_ocd is not None:
                        dkey = (resolved_ocd, target_org[0], target_org[1], v_from)
                        dcur = dual_pk.get(dkey)
                        if dcur is None:
                            dual_pk[dkey] = {
                                "state": str(st),
                                "fy": int(fy),
                                "role": str(dual_role) or "state_official",
                                "v_through": v_through,
                                "count": 1,
                                "primary_rec": str(rec_id),
                                "sha256": spin.sha256,
                            }
                        else:
                            dcur["count"] += 1
                            if v_through > dcur["v_through"]:
                                dcur["v_through"] = v_through
                            if str(rec_id) < dcur["primary_rec"]:
                                dcur["primary_rec"] = str(rec_id)
                                dcur["sha256"] = spin.sha256

            # 2. Senate Privately Sponsored Travel -> sponsored_official_travel
            travel_records_by_pin: list[tuple[ConnectorInputPin, list[dict[str, Any]]]] = []
            if travel_pq_pin is not None:
                tcols = register_parquet_literal(con, "sen_travel", Path(travel_pq_pin.path))
                assert_no_forbidden_columns(
                    tcols,
                    connector_name=self.name,
                    view_name="sen_travel",
                    extra_forbidden_cols=_FORBIDDEN_PERSONAL_PII_COLS,
                )

                def _tcol(*candidates: str) -> str:
                    for c in candidates:
                        if c in tcols:
                            return c
                    return "NULL"

                trows = con.execute(
                    f"""
                    SELECT {_tcol('document_id', 'doc_url')},
                           {_tcol('doc_url')},
                           {_tcol('reporting_year')},
                           {_tcol('begin_travel_date')},
                           {_tcol('end_travel_date')},
                           {_tcol('date_received')},
                           {_tcol('report_title')},
                           {_tcol('office_name')},
                           {_tcol('sponsor_name', 'sponsor')},
                           {_tcol('sponsor_state')},
                           {_tcol('destination')},
                           {_tcol('bioguide_id')}
                    FROM sen_travel
                    """
                ).fetchall()
                travel_records_by_pin.append((
                    travel_pq_pin,
                    [
                        {
                            "document_id": clean_text(r[0]),
                            "doc_url": clean_text(r[1]),
                            "reporting_year": int(r[2]) if r[2] is not None else None,
                            "begin_travel_date": r[3],
                            "end_travel_date": r[4],
                            "date_received": r[5],
                            "report_title": clean_text(r[6]),
                            "office_name": clean_text(r[7]),
                            "sponsor_name": clean_text(r[8]),
                            "sponsor_state": clean_text(r[9]).upper() or None,
                            "destination": clean_text(r[10]),
                            "bioguide_id": clean_text(r[11]).upper() or None,
                        }
                        for r in trows
                    ],
                ))

            if travel_xml_pin is not None:
                travel_records_by_pin.append(
                    (travel_xml_pin, _parse_senate_travel_xml_or_zip(Path(travel_xml_pin.path)))
                )

            for tpin, trecs in travel_records_by_pin:
                for rec in trecs:
                    sponsor = clean_text(rec.get("sponsor_name"))
                    if not sponsor or is_natural_person_or_placeholder_org(sponsor):
                        continue
                    matched_spon = match_corroborated_org(
                        sponsor,
                        allowed_systems=ALLOWED_TRAVEL_SPONSOR_SPINE_SYSTEMS,
                        state=rec.get("sponsor_state"),
                        by_ein=by_ein,
                        by_name_state=by_name_state,
                    )
                    if matched_spon is None and not has_corporate_or_institutional_marker(sponsor):
                        continue
                    if matched_spon is not None:
                        subj_sys, subj_id, subj_mention, basis = (
                            matched_spon[0], matched_spon[1], None, "publisher_stated"
                        )
                    else:
                        subj_sys = "org_mention"
                        subj_id = mention_identifier("senate-travel-sponsor", normalize_name(sponsor))
                        subj_mention = sponsor
                        basis = "publisher_stated_name_endpoint"

                    # P1-6: Match strictly to Senate-only bioguides; NEVER match House Reps or judges!
                    bio_explicit = clean_text(rec.get("bioguide_id")).upper()
                    office_name = clean_text(rec.get("office_name"))
                    obj_kind = "organization"
                    obj_sys = "congressional_institution"
                    obj_id = "us-senate"
                    if (
                        bio_explicit
                        and _BIOGUIDE_RE.fullmatch(bio_explicit)
                        and bio_explicit in verified_senator_bioguides
                    ):
                        obj_kind, obj_sys, obj_id = "person", "bioguide", bio_explicit
                    elif office_name:
                        norm_off = normalize_name(office_name)
                        bio_hits = base_senators_by_name.get(norm_off, [])
                        if len(bio_hits) == 1:
                            obj_kind, obj_sys, obj_id = "person", "bioguide", bio_hits[0]

                    bdate = parse_date(rec.get("begin_travel_date"))
                    edate = parse_date(rec.get("end_travel_date"))
                    rdate = parse_date(rec.get("date_received"))
                    ryear = rec.get("reporting_year")
                    v_from = bdate or rdate or (date(int(ryear), 1, 1) if ryear else ctx.as_of)
                    v_through = edate or v_from
                    v_from, v_through = clamp_date_range(v_from, v_through)

                    doc_ref = clean_text(rec.get("doc_url") or rec.get("document_id")) or v_from.isoformat()
                    rtitle = clean_text(rec.get("report_title")) or "Reimbursed Travel"
                    tkey = (subj_sys, subj_id, obj_sys, obj_id, v_from)
                    cur = trav_pk.get(tkey)
                    if cur is None:
                        trav_pk[tkey] = {
                            "subj_mention": subj_mention,
                            "basis": basis,
                            "obj_kind": obj_kind,
                            "v_through": v_through,
                            "count": 1,
                            "primary_doc": doc_ref,
                            "report_title": rtitle,
                            "office_name": office_name,
                            "destination": clean_text(rec.get("destination")),
                            "sha256": tpin.sha256,
                        }
                    else:
                        cur["count"] += 1
                        if v_through > cur["v_through"]:
                            cur["v_through"] = v_through
                        if doc_ref < cur["primary_doc"]:
                            cur["primary_doc"] = doc_ref
                            cur["sha256"] = tpin.sha256
        finally:
            con.close()

        # Emit deduplicated cross-pin edges
        for (fsys, fid, csys, cid, v_from), rec in sorted(lobbies_for_pk.items()):
            f_canon = (entity_obs_by_key.get(fid) or {}).get("canonical_name")
            c_canon = (entity_obs_by_key.get(cid) or {}).get("canonical_name")
            if f_canon and c_canon and _self_loop_org_key(f_canon) == _self_loop_org_key(c_canon):
                continue
            ev_loc = (
                f"spicy-regs:state_lobbying@sha256:{rec['sha256']}"
                f"#{compact_json({'record_id': rec['primary_rec'], 'state_code': rec['state'], 'year': rec['fy']})}"
            )
            detail = f"state={rec['state']};year={rec['fy']};filings={rec['count']}" + (
                f";compensation_usd={rec['comp_usd']:.2f}" if rec["comp_usd"] > 0 else ""
            )
            rel_rows.append({
                "relationship_type": "state_lobbies_for",
                "subject_kind": "organization",
                "subject_system": fsys,
                "subject_identifier": fid,
                "subject_mention_text": None,
                "object_kind": "organization",
                "object_system": csys,
                "object_identifier": cid,
                "object_mention_text": None,
                "valid_from": v_from,
                "valid_through": rec["v_through"],
                "validity_basis": "filing_period",
                "first_observed_on": v_from,
                "last_observed_on": rec["v_through"],
                "observation_count": rec["count"],
                "role_detail": detail,
                "asserted_by": ASSERTER_STATE_LOBBYING,
                "method_version": STATE_LOBBYING_TRAVEL_METHOD_VERSION,
                "evidence_locator": ev_loc,
                "assertion_basis": "publisher_stated",
                "audience": "publishable",
                "source_sha256": rec["sha256"],
            })

        for (slob_id, osys, oid, v_from), rec in sorted(lobbyist_at_pk.items()):
            ev_loc = (
                f"spicy-regs:state_lobbying@sha256:{rec['sha256']}"
                f"#{compact_json({'record_id': rec['primary_rec'], 'state_code': rec['state'], 'year': rec['fy']})}"
            )
            rel_rows.append({
                "relationship_type": "state_lobbyist_at",
                "subject_kind": "person",
                "subject_system": "state_lobbyist",
                "subject_identifier": slob_id,
                "subject_mention_text": None,
                "object_kind": "organization",
                "object_system": osys,
                "object_identifier": oid,
                "object_mention_text": None,
                "valid_from": v_from,
                "valid_through": rec["v_through"],
                "validity_basis": "filing_period",
                "first_observed_on": v_from,
                "last_observed_on": rec["v_through"],
                "observation_count": rec["count"],
                "role_detail": f"state={rec['state']};year={rec['fy']};filings={rec['count']}",
                "asserted_by": ASSERTER_STATE_LOBBYING,
                "method_version": STATE_LOBBYING_TRAVEL_METHOD_VERSION,
                "evidence_locator": ev_loc,
                "assertion_basis": "publisher_stated",
                "audience": "publishable",
                "source_sha256": rec["sha256"],
            })

        for (asys, aid, leg_sys, leg_id, v_from), rec in sorted(bill_pk.items()):
            bills_sorted = sorted(rec["bills"])
            pos_str = ",".join(sorted(rec["positions"])[:4])
            ev_loc = (
                f"spicy-regs:state_lobbying@sha256:{rec['sha256']}"
                f"#{compact_json({'bills': bills_sorted[:8], 'record_id': rec['primary_rec'], 'state_code': rec['state'], 'year': rec['fy']})}"
            )
            detail = f"state={rec['state']};bills={','.join(bills_sorted[:8])};year={rec['fy']}" + (
                f";positions={pos_str}" if pos_str else ""
            )
            rel_rows.append({
                "relationship_type": "state_lobbied_bill",
                "subject_kind": "organization",
                "subject_system": asys,
                "subject_identifier": aid,
                "subject_mention_text": None,
                "object_kind": "organization",
                "object_system": leg_sys,
                "object_identifier": leg_id,
                "object_mention_text": rec["leg_mention"],
                "valid_from": v_from,
                "valid_through": rec["v_through"],
                "validity_basis": "filing_period",
                "first_observed_on": v_from,
                "last_observed_on": rec["v_through"],
                "observation_count": rec["count"],
                "role_detail": detail,
                "asserted_by": ASSERTER_STATE_LOBBYING,
                "method_version": STATE_LOBBYING_TRAVEL_METHOD_VERSION,
                "evidence_locator": ev_loc,
                "assertion_basis": rec["leg_basis"],
                "audience": "publishable",
                "source_sha256": rec["sha256"],
            })

        for (ocd_id, osys, oid, v_from), rec in sorted(dual_pk.items()):
            ev_loc = (
                f"spicy-regs:state_lobbying@sha256:{rec['sha256']}"
                f"#{compact_json({'ocd_person': ocd_id, 'record_id': rec['primary_rec'], 'state_code': rec['state'], 'year': rec['fy']})}"
            )
            rel_rows.append({
                "relationship_type": "state_official_dual_employment",
                "subject_kind": "person",
                "subject_system": "ocd_person",
                "subject_identifier": ocd_id,
                "subject_mention_text": None,
                "object_kind": "organization",
                "object_system": osys,
                "object_identifier": oid,
                "object_mention_text": None,
                "valid_from": v_from,
                "valid_through": rec["v_through"],
                "validity_basis": "filing_period",
                "first_observed_on": v_from,
                "last_observed_on": rec["v_through"],
                "observation_count": rec["count"],
                "role_detail": f"state={rec['state']};dual_role={rec['role'][:80]};year={rec['fy']}",
                "asserted_by": ASSERTER_STATE_LOBBYING,
                "method_version": STATE_LOBBYING_TRAVEL_METHOD_VERSION,
                "evidence_locator": ev_loc,
                "assertion_basis": "publisher_stated",
                "audience": "publishable",
                "source_sha256": rec["sha256"],
            })

        for (subj_sys, subj_id, obj_sys, obj_id, v_from), rec in sorted(trav_pk.items()):
            ev_loc = (
                f"spicy-regs:senate_travel@sha256:{rec['sha256']}"
                f"#{compact_json({'begin_travel_date': v_from.isoformat(), 'doc_ref': rec['primary_doc'], 'report_title': rec['report_title']})}"
            )
            detail_parts = [f"report_title={rec['report_title']}"]
            if rec["office_name"] and obj_sys == "congressional_institution":
                detail_parts.append(f"office={rec['office_name'][:60]}")
            if rec["destination"]:
                detail_parts.append(f"destination={rec['destination'][:60]}")
            rel_rows.append({
                "relationship_type": "sponsored_official_travel",
                "subject_kind": "organization",
                "subject_system": subj_sys,
                "subject_identifier": subj_id,
                "subject_mention_text": rec["subj_mention"],
                "object_kind": rec["obj_kind"],
                "object_system": obj_sys,
                "object_identifier": obj_id,
                "object_mention_text": None,
                "valid_from": v_from,
                "valid_through": rec["v_through"],
                "validity_basis": "stated",
                "first_observed_on": v_from,
                "last_observed_on": rec["v_through"],
                "observation_count": rec["count"],
                "role_detail": ";".join(detail_parts),
                "asserted_by": ASSERTER_SENATE_TRAVEL,
                "method_version": STATE_LOBBYING_TRAVEL_METHOD_VERSION,
                "evidence_locator": ev_loc,
                "assertion_basis": rec["basis"],
                "audience": "publishable",
                "source_sha256": rec["sha256"],
            })

        for row in rel_rows:
            if row["subject_system"] == "person_mention" or row["object_system"] == "person_mention":
                raise StatutoryWallViolationError(
                    "StateLobbyingAndTravelConnector privacy wall violation: person_mention emitted on rel_claim"
                )
        entity_obs_rows = [entity_obs_by_key[k] for k in sorted(entity_obs_by_key)]
        assert_no_judicial_pii_in_rows(entity_obs_rows, connector_name=self.name)
        assert_no_judicial_pii_in_rows(rel_rows, connector_name=self.name)

        rel_rows.sort(
            key=lambda r: (
                r["relationship_type"],
                r["subject_system"],
                r["subject_identifier"],
                r["object_system"],
                r["object_identifier"],
                r["asserted_by"],
                r["valid_from"],
            )
        )
        return build_validated_output(
            connector_name=self.name,
            entity_obs_rows=entity_obs_rows,
            rel_claim_rows=rel_rows,
            judgement_or_queue_rows=jq_rows,
            source_pins=used_pins,
        )


__all__ = [
    "ALLOWED_STATE_LOBBYING_TRAVEL_PINS",
    "ALLOWED_STATE_ORG_SPINE_SYSTEMS",
    "ALLOWED_TRAVEL_SPONSOR_SPINE_SYSTEMS",
    "ASSERTER_SENATE_TRAVEL",
    "ASSERTER_STATE_LOBBYING",
    "STATE_LOBBYING_TRAVEL_ACTOR",
    "STATE_LOBBYING_TRAVEL_METHOD_VERSION",
    "StateLobbyingAndTravelConnector",
]
