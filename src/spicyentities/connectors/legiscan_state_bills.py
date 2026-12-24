"""Declarative connector bridging LegiScan state bills, sponsors, and legislator crosswalks into SpicyEntities.

Consumes retained local LegiScan GAITS Pro Parquets (``legiscan_people_crosswalk.parquet`` or
``people/*.parquet``, ``bills/*.parquet``, ``bill_sponsors/*.parquet``) alongside Frontier 1
6-state lobbying bill positions (``state_lobbying_bill_positions.parquet``) and optional
OpenStates snapshots.

Delivers two verifiable, zero-PII signals without minting synthetic bill organizations or
duplicate person entities:
1. **Legislator External-ID Corroboration & Enrichment (``legiscan_person`` <-> ``ocd_person`` / ``bioguide``):**
   - Attaches ``legiscan_person`` (``ls-person:<people_id>``, multiplicity ``multiple`` across
     chamber/term/state-to-federal tenures) and missing non-colliding RefSpec-normalized
     ``votesmart`` / ``ballotpedia`` / ``opensecrets`` identifiers to corroborated publishable
     non-judicial base legislators via exact external-ID matches plus ``_person_match_compatible``
     (including the ``suffix`` column for generational conflict checks).
   - Positive person merge-bearing judgements are opt-in (``emit_judgements: bool = False``) so
     production builds stay green under ``precision_gate()`` until a digest-pinned blind audit
     covers all LegiScan strata.
   - Respects ``linked/review-queue`` open identity holds (``open_held_keys``) so already-held
     anchors never trigger Stage 4C ``identifier-conflict`` / ``e3-s13-held`` quarantine.
   - Zero bare-name or name+district auto-merges; cross-state external-ID collisions across ALL
     rows (deriving ``effective_state`` for ``US`` federal rows from district/Ballotpedia so
     state-vs-US and US-vs-US different-state homonyms are caught) AND intra-state
     incompatible-name collisions quarantine fail-closed to ``review_queue``; ``ftm_eid`` and
     ``bio_json`` are strictly excluded.
2. **State Lobbying <-> Canonical LegiScan Bill & Primary Sponsor Linkage:**
   - Runs in Phase 1B after Phase 1A ``openstates`` and ``state_lobbying_and_travel``; pushes
     base-org and Phase-1A ``slob-client``/``slob-firm`` semi-joins into bounded DuckDB (never
     materializing 10M+ base orgs or 8.6M state charters in Python RAM) and reuses existing
     Phase-1A anchors to avoid ``obs_conflict``.
   - Deterministically joins state lobbying bill positions to LegiScan bills on
     ``(state_code, session_window, session_special, canonical_prefix, canonical_num)`` with
     fail-closed 1-to-1 uniqueness (preventing cross-session ``HB 1`` and regular-vs-special
     ``SB 4`` collisions).
   - Emits enriched ``state_lobbied_bill`` edges targeting the corroborated state legislature
     (``ocd_organization`` / ``org_mention``, never synthetic bill organizations) and
     ``lobbied_bill_sponsored_by`` edges linking corporate lobbying actors strictly to
     corroborated publishable non-judicial elected primary sponsors (``ocd_person`` / ``bioguide``,
     ``sponsor_type_id = 1`` and ``committee_sponsor = 0``).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa

from spicyentities.connector_engine import (
    _NON_IDENTITY_HOLD_CATEGORIES,
    StatutoryWallViolationError,
)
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
    register_parquet_literal,
)
from spicyentities.connectors.openstates import (
    _GENERATIONAL_SUFFIXES,
    _person_match_compatible,
    _split_name_parts,
)
from spicyentities.connectors.state_lobbying_and_travel import (
    ALLOWED_STATE_ORG_SPINE_SYSTEMS,
    _probe_base_state_legislatures,
    _slug_id,
)
from spicyentities.names import normalize_name, normalized_sql
from spicyentities.relationships import mention_identifier

LEGISCAN_METHOD_VERSION = "legiscan-state-bills-connector@1.0"
LEGISCAN_ACTOR = "connector:legiscan-state-bills"
ASSERTER_LEGISCAN_BILLS = "legiscan:state-bills"
RULING_EXT_ID_COLLISION = "legiscan-external-id-collision-held"
RULING_BILL_AMBIGUOUS = "legiscan-bill-join-ambiguous-held"
RULING_OPENSTATES_CANDIDATE = "legiscan-openstates-candidate-held"

ALLOWED_LEGISCAN_PINS: frozenset[str] = frozenset({
    "legiscan_people",
    "legiscan_bills",
    "legiscan_sponsors",
    "state_lobbying_bill_positions",
    "openstates_people",
    "openstates_roles",
})
ALLOWED_LEGISCAN_PREFIXES: tuple[str, ...] = (
    "legiscan_people:",
    "legiscan_bills:",
    "legiscan_sponsors:",
    "state_lobbying_bill_positions:",
)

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

_STATE_RE = re.compile(r"^[A-Z]{2}$")
_US_DISTRICT_STATE_RE = re.compile(r"^[HS]D-([A-Z]{2})(?:-|$)")
_BIOGUIDE_RE = re.compile(r"^[A-Z][0-9]{6}$")
_OPENSECRETS_RE = re.compile(r"^N[0-9]{8}$")
_VOTESMART_RE = re.compile(r"^[1-9][0-9]*$")
_BALLOTPEDIA_RE = re.compile(r"^[^\s_](?:[^_\t\n\r]*[^\s_])?$")
_YEAR_RANGE_RE = re.compile(r"(19\d{2}|20\d{2})\s*[-–/]\s*(19\d{2}|20\d{2})")
_YEAR_SINGLE_RE = re.compile(r"\b(19\d{2}|20\d{2})\b")

# Strict legislative bill prefixes recognized across U.S. state legislatures.
_VALID_BILL_PREFIXES: frozenset[str] = frozenset({
    "A", "AB", "ACA", "ACR", "AJR", "AR",
    "B", "CA", "CB", "CR",
    "H", "HB", "HCR", "HF", "HJM", "HJR", "HM", "HP", "HR",
    "JR", "LB", "LD",
    "S", "SB", "SCA", "SCR", "SF", "SJM", "SJR", "SM", "SP", "SR",
})
_GENERIC_BILL_ID_PLACEHOLDERS: frozenset[str] = frozenset({
    "", "state bill", "bill", "legislation", "other", "n/a", "na", "none", "unknown",
})
_CO_EMBEDDED_BILL_RE = re.compile(r"^([A-Z]{1,5})(\d{2})-([A-Z]?)0*(\d{1,5})$")
_STD_BILL_CODE_RE = re.compile(r"^([A-Z]{1,5})(?:[\s.-]+|(?=[0-9]))0*(\d{1,5})(?:-?[A-Z])?$")
_DOTTED_PREFIX_RE = re.compile(r"^([A-Z])\.([A-Z])\.?\s*([0-9].*)$")
_LEGISCAN_BILL_NUM_RE = re.compile(r"^([A-Z]{1,5})0*(\d{1,5})$")
_PARENS_SUFFIX_RE = re.compile(r"\s*\(([^)]*)\)\s*$")
_SPECIAL_MARKER_RE = re.compile(r"(?i)\b(?:special|extraordinary|spec)\b")

_US_STATE_NAME_TO_ABBR: Mapping[str, str] = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR", "california": "CA",
    "colorado": "CO", "connecticut": "CT", "delaware": "DE", "district of columbia": "DC",
    "florida": "FL", "georgia": "GA", "hawaii": "HI", "idaho": "ID", "illinois": "IL",
    "indiana": "IN", "iowa": "IA", "kansas": "KS", "kentucky": "KY", "louisiana": "LA",
    "maine": "ME", "maryland": "MD", "massachusetts": "MA", "michigan": "MI", "minnesota": "MN",
    "mississippi": "MS", "missouri": "MO", "montana": "MT", "nebraska": "NE", "nevada": "NV",
    "new hampshire": "NH", "new jersey": "NJ", "new mexico": "NM", "new york": "NY",
    "north carolina": "NC", "north dakota": "ND", "ohio": "OH", "oklahoma": "OK", "oregon": "OR",
    "pennsylvania": "PA", "puerto rico": "PR", "rhode island": "RI", "south carolina": "SC",
    "south dakota": "SD", "tennessee": "TN", "texas": "TX", "utah": "UT", "vermont": "VT",
    "virginia": "VA", "washington": "WA", "west virginia": "WV", "wisconsin": "WI", "wyoming": "WY",
    "american samoa": "AS", "guam": "GU", "northern mariana islands": "MP", "u.s. virgin islands": "VI",
    "virgin islands": "VI",
}


def _open_bounded_duckdb(scratch_dir: Path | None = None) -> duckdb.DuckDBPyConnection:
    """Open a strictly bounded DuckDB connection (2GB RAM, 2 threads, scratch spill dir)."""
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 2")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    if scratch_dir is not None:
        scratch_dir.mkdir(parents=True, exist_ok=True)
        quoted = str(scratch_dir).replace("'", "''")
        con.execute(f"SET temp_directory = '{quoted}'")
    return con


def normalize_state_code(raw: object) -> str:
    """Normalize ``US-CO`` / ``co`` -> ``CO``; return empty string if invalid."""
    val = clean_text(raw).upper()
    if val.startswith("US-") and len(val) == 5:
        val = val[3:]
    return val if _STATE_RE.fullmatch(val) else ""


def derive_effective_state(state_code: str, district: object, ballotpedia: object = None) -> str:
    """Derive effective 2-letter U.S. state for every LegiScan row including ``state_abbr == 'US'``.

    When ``state_code == 'US'``, extracts the congressional delegation state from ``district``
    (``^[HS]D-([A-Z]{2})(?:-|$)``, e.g. ``HD-FL-17`` -> ``FL``, ``SD-PA`` -> ``PA``) and falls back
    to any Ballotpedia parenthetical state disambiguator (e.g. ``(Florida)`` -> ``FL``).
    """
    st = normalize_state_code(state_code)
    if not st:
        return ""
    if st != "US":
        return st
    dist = clean_text(district).upper()
    m_dist = _US_DISTRICT_STATE_RE.match(dist)
    if m_dist:
        cand = m_dist.group(1)
        if cand != "US":
            return cand
    bp = normalize_legiscan_external_id("ballotpedia", ballotpedia)
    if bp:
        m_par = _PARENS_SUFFIX_RE.search(bp)
        if m_par:
            inner = m_par.group(1).strip().lower()
            if inner in _US_STATE_NAME_TO_ABBR:
                return _US_STATE_NAME_TO_ABBR[inner]
            for st_name, abbr in _US_STATE_NAME_TO_ABBR.items():
                if inner.startswith(st_name + " ") or inner.endswith(" " + st_name):
                    return abbr
    return ""


def append_generational_suffix(name: str, suffix: object) -> str:
    """Append a valid generational suffix (``Jr.``, ``Sr.``, ``II``, ``III``, ``IV``, ``V``, ``VI``)
    from LegiScan's separate ``suffix`` column when absent from ``legislator_name``."""
    base = clean_text(name)
    suf_raw = clean_text(suffix)
    if not base or not suf_raw:
        return base
    suf_norm = normalize_name(suf_raw)
    if suf_norm not in _GENERATIONAL_SUFFIXES:
        return base
    _, existing_suf, _ = _split_name_parts(base)
    if existing_suf is not None:
        return base
    return f"{base} {suf_raw}"


def normalize_legiscan_external_id(scheme: str, raw: object) -> str:
    """Normalize a LegiScan external ID strictly to RefSpec grammar (empty string if invalid)."""
    if raw is None:
        return ""
    val = clean_text(raw)
    if not val:
        return ""
    if scheme == "bioguide":
        u = val.upper()
        return u if _BIOGUIDE_RE.fullmatch(u) else ""
    if scheme == "opensecrets":
        u = val.upper()
        return u if _OPENSECRETS_RE.fullmatch(u) else ""
    if scheme == "votesmart":
        if val.endswith(".0"):
            val = val[:-2]
        return val if _VOTESMART_RE.fullmatch(val) else ""
    if scheme == "ballotpedia":
        val = val.split("#", 1)[0].split("?", 1)[0].strip()
        if "ballotpedia.org/" in val.lower():
            val = re.split(r"ballotpedia\.org/", val, maxsplit=1, flags=re.IGNORECASE)[-1].strip("/")
        # RefSpec `ballotpedia-title` strictly forbids underscores and uses spaces.
        val = re.sub(r"\s+", " ", val.replace("_", " ")).strip()
        return val if _BALLOTPEDIA_RE.fullmatch(val) else ""
    return ""


def _ballotpedia_person_stem(bp_title: str) -> str:
    """Strip state/office disambiguator like ``(New York)`` from a Ballotpedia title."""
    return _PARENS_SUFFIX_RE.sub("", bp_title).strip()


def _explicit_suffix_conflict(name_a: str, name_b: str, *, bp_a: str = "", bp_b: str = "") -> bool:
    """Return True if two person records carry conflicting explicit generational suffixes."""
    sufs_a = {
        s
        for s in (
            _split_name_parts(name_a)[1],
            _split_name_parts(_ballotpedia_person_stem(bp_a))[1] if bp_a else None,
        )
        if s
    }
    sufs_b = {
        s
        for s in (
            _split_name_parts(name_b)[1],
            _split_name_parts(_ballotpedia_person_stem(bp_b))[1] if bp_b else None,
        )
        if s
    }
    return bool(sufs_a and sufs_b and not (sufs_a & sufs_b))


def _legiscan_claimants_compatible(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    """Return True iff two LegiScan person rows sharing an external ID are name- and suffix-compatible."""
    bp_a = a["ext_ids"]["ballotpedia"]
    bp_b = b["ext_ids"]["ballotpedia"]
    if _explicit_suffix_conflict(a["full_name"], b["full_name"], bp_a=bp_a, bp_b=bp_b):
        return False
    aliases_a = (_ballotpedia_person_stem(bp_a),) if bp_a else ()
    aliases_b = (_ballotpedia_person_stem(bp_b),) if bp_b else ()
    return _person_match_compatible(
        os_name=a["full_name"],
        os_aliases=aliases_a,
        os_birth_year=None,
        base_norm_name=b["full_name"],
        base_aliases=aliases_b,
        base_birth_year=None,
    )


def parse_reporting_year_window(raw: object) -> tuple[int, int] | None:
    """Parse reporting/session year strings like ``'2025-2026'``, ``'2025 - 2026'``, or ``'2025'``."""
    text = clean_text(raw)
    if not text:
        return None
    m_rng = _YEAR_RANGE_RE.search(text)
    if m_rng:
        y0, y1 = int(m_rng.group(1)), int(m_rng.group(2))
        if y0 <= y1 and (y1 - y0) <= 3:
            return y0, y1
        return None
    m_one = _YEAR_SINGLE_RE.search(text)
    if m_one:
        y = int(m_one.group(1))
        return y, y
    return None


def parse_legiscan_bill_number(raw: object) -> tuple[str, int] | None:
    """Normalize a LegiScan ``bill_number`` (e.g. ``'S00699'``, ``'HB1054'``, ``'HB1'``) -> ``(prefix, int_num)``."""
    val = clean_text(raw).upper()
    m = _LEGISCAN_BILL_NUM_RE.fullmatch(val)
    if not m:
        return None
    prefix, num_s = m.group(1), m.group(2)
    if prefix not in _VALID_BILL_PREFIXES:
        return None
    num = int(num_s)
    return (prefix, num) if num > 0 else None


def _parse_standard_bill_code(raw: str) -> tuple[str, int] | None:
    text = clean_text(raw).upper()
    if not text:
        return None
    # Normalize dotted chamber prefixes like "H.B. 123" -> "HB 123".
    m_dot = _DOTTED_PREFIX_RE.fullmatch(text)
    if m_dot:
        text = f"{m_dot.group(1)}{m_dot.group(2)} {m_dot.group(3)}"
    m = _STD_BILL_CODE_RE.fullmatch(text)
    if not m:
        return None
    prefix, num_s = m.group(1), m.group(2)
    if prefix not in _VALID_BILL_PREFIXES:
        return None
    num = int(num_s)
    return (prefix, num) if num > 0 else None


def parse_lobbying_bill_ref(
    state_code: str,
    bill_or_subject_id: object,
    bill_or_subject_text: object,
    reporting_year: object,
) -> tuple[str, int, int, int, int] | None:
    """Parse a state lobbying bill reference into ``(prefix, bill_num, y_start, y_end, is_special)``.

    Handles:
    - Colorado embedded-year & special-session codes (strictly when ``st == 'CO'``:
      ``HB20-1319``, ``SB25-B004`` -> exact year + special flag)
    - New York generic ``bill_or_subject_id = 'State Bill'`` with exact code in ``bill_or_subject_text``
      (``S7756``, ``A7822``, ``S699-D``, ``A3556-E``) while rejecting prose descriptions
    - Standard state bill codes (``HB 1``, ``AB10``, ``SB 5001``, ``SF 45``, ``H.B. 123``)
    - Rejects non-bill catch-alls (``OTHER25``, TX subject codes ``05`` / ``Other``) and missing session years.
    """
    st = normalize_state_code(state_code)
    if not st:
        return None
    raw_id = clean_text(bill_or_subject_id)
    raw_txt = clean_text(bill_or_subject_text)
    rep_window = parse_reporting_year_window(reporting_year)
    rep_special = 1 if _SPECIAL_MARKER_RE.search(clean_text(reporting_year)) else 0

    # 1. Colorado embedded-year format (F8: strictly scoped to st == 'CO'!).
    if st == "CO" and raw_id:
        m_co = _CO_EMBEDDED_BILL_RE.fullmatch(raw_id.upper())
        if m_co:
            prefix, yy_s, spec_letter, num_s = m_co.groups()
            if prefix in _VALID_BILL_PREFIXES:
                yy = int(yy_s)
                year = (1900 + yy) if yy >= 90 else (2000 + yy)
                num = int(num_s)
                if num > 0:
                    return (prefix, num, year, year, 1 if spec_letter else 0)

    # 2. Standard whole-string bill code in bill_or_subject_id (requires valid reporting_year window!).
    if rep_window is None:
        return None
    id_low = raw_id.lower()
    if raw_id and id_low not in _GENERIC_BILL_ID_PLACEHOLDERS:
        parsed = _parse_standard_bill_code(raw_id)
        if parsed is not None:
            return (parsed[0], parsed[1], rep_window[0], rep_window[1], rep_special)
        return None

    # 3. Generic bill_or_subject_id (e.g. NY 'State Bill') -> parse exact code in bill_or_subject_text.
    if raw_txt:
        parsed_txt = _parse_standard_bill_code(raw_txt)
        if parsed_txt is not None:
            return (parsed_txt[0], parsed_txt[1], rep_window[0], rep_window[1], rep_special)
    return None


def _probe_base_external_legislators(
    base_tables: Mapping[str, Path],
    *,
    scratch_dir: Path | None = None,
) -> tuple[
    dict[tuple[str, str], dict[str, Any]],
    dict[str, set[str]],
    dict[str, set[str]],
]:
    """Probe publishable non-judicial, non-held base legislators indexed by ``bioguide/opensecrets/votesmart/ballotpedia``.

    Excludes:
    - All judicial people (``primary_role IN ('judge', 'non_article_iii_judge')`` OR ``fjc`` /
      ``courtlistener_person`` / ``scdb_justice``) under the Daniel Anderl Act.
    - All people holding any open identity hold in ``linked/review-queue`` (matching
      ``connector_engine.py`` ``open_held_keys`` semantics excluding ``_NON_IDENTITY_HOLD_CATEGORIES``)
      so attaching ``legiscan_person`` never triggers Stage 4C ``identifier-conflict`` / ``e3-s13-held``.

    Returns:
    - ``by_ext_key``: ``(scheme, lookup_key) -> base person metadata`` (excluding multi-person collisions)
    - ``held_schemes_by_pid``: ``person_id -> set of schemes already held``
    - ``taken_ext_vals``: ``scheme -> set of normalized values already claimed by ANY base person``
    """
    people_path = base_tables.get("linked/people")
    ids_path = base_tables.get("linked/entity-identifiers")
    redir_path = base_tables.get("linked/entity-redirects")
    labels_path = base_tables.get("linked/entity-labels")
    rq_path = base_tables.get("linked/review-queue")
    if (
        not people_path
        or not ids_path
        or not Path(people_path).is_file()
        or not Path(ids_path).is_file()
    ):
        return {}, {}, {}

    con = _open_bounded_duckdb(scratch_dir)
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

        # F3: Mirror connector_engine.open_held_keys on linked/review-queue!
        if rq_path and Path(rq_path).is_file():
            register_parquet_literal(con, "b_rq", Path(rq_path))
            non_id_in = ", ".join(
                "'" + c.replace("'", "''") + "'" for c in sorted(_NON_IDENTITY_HOLD_CATEGORIES)
            )
            held_cte = f"""
            open_held_person_keys AS (
                SELECT DISTINCT left_source_system AS source_system, left_source_identifier AS source_identifier
                FROM b_rq
                WHERE entity_kind = 'person'
                  AND disposition = 'held'
                  AND COALESCE(category, '') NOT IN ({non_id_in})
                  AND left_source_system IS NOT NULL AND left_source_identifier IS NOT NULL
                UNION
                SELECT DISTINCT right_source_system AS source_system, right_source_identifier AS source_identifier
                FROM b_rq
                WHERE entity_kind = 'person'
                  AND disposition = 'held'
                  AND COALESCE(category, '') NOT IN ({non_id_in})
                  AND right_source_system IS NOT NULL AND right_source_identifier IS NOT NULL
            ),
            held_people AS (
                SELECT DISTINCT ri.resolved_person_id AS person_id
                FROM resolved_ids AS ri
                JOIN open_held_person_keys AS oh
                  ON oh.source_system = ri.source_system
                 AND oh.source_identifier = ri.source_identifier
            ),
            """
            held_filter = "AND p.person_id NOT IN (SELECT person_id FROM held_people)"
        else:
            held_cte = ""
            held_filter = ""

        aliases_by_pid: dict[str, list[str]] = {}
        if labels_path and Path(labels_path).is_file():
            register_parquet_literal(con, "b_labels", Path(labels_path))
            if redir_path and Path(redir_path).is_file():
                lbl_sql = (
                    "SELECT COALESCE(r.current_id, l.entity_id) AS pid, l.label "
                    "FROM b_labels AS l LEFT JOIN b_redir AS r ON r.superseded_id = l.entity_id "
                    "WHERE l.entity_kind = 'person' AND l.label IS NOT NULL"
                )
            else:
                lbl_sql = (
                    "SELECT entity_id AS pid, label FROM b_labels "
                    "WHERE entity_kind = 'person' AND label IS NOT NULL"
                )
            for pid_l, lbl in con.execute(lbl_sql).fetchall():
                if pid_l and lbl:
                    aliases_by_pid.setdefault(str(pid_l), []).append(str(lbl))

        byear_expr = "p.birth_year" if "birth_year" in pcols else "NULL::BIGINT AS birth_year"
        norm_expr = "p.normalized_name" if "normalized_name" in pcols else "p.canonical_name"

        # Record all schemes held per person + all claimed external values (even on judicial/held/inactive rows)
        # so secondary enrichment never attempts to attach an already-owned once_per_entity identifier!
        held_schemes_by_pid: dict[str, set[str]] = {}
        taken_ext_vals: dict[str, set[str]] = {}
        for pid_h, sys_h, val_h in con.execute(
            f"""
            SELECT {res_pid} AS pid, i.source_system, i.source_identifier
            FROM b_ids AS i
            {redir_join}
            WHERE i.entity_kind = 'person'
              AND i.person_id IS NOT NULL
              AND i.source_system IN ('bioguide', 'opensecrets', 'votesmart', 'ballotpedia', 'legiscan_person')
            """
        ).fetchall():
            pid_s = str(pid_h)
            sys_s = str(sys_h)
            held_schemes_by_pid.setdefault(pid_s, set()).add(sys_s)
            norm_v = normalize_legiscan_external_id(sys_s, val_h) if sys_s != "legiscan_person" else clean_text(val_h)
            if norm_v:
                lookup_v = norm_v.lower() if sys_s == "ballotpedia" else norm_v
                taken_ext_vals.setdefault(sys_s, set()).add(lookup_v)

        rows = con.execute(
            f"""
            WITH resolved_ids AS (
                SELECT i.source_system, i.source_identifier, i.is_primary,
                       {res_pid} AS resolved_person_id
                FROM b_ids AS i
                {redir_join}
                WHERE i.entity_kind = 'person' AND i.person_id IS NOT NULL
            ),
            judicial_people AS (
                SELECT person_id FROM b_people
                WHERE primary_role IN ('judge', 'non_article_iii_judge')
                UNION
                SELECT resolved_person_id AS person_id FROM resolved_ids
                WHERE source_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
            ),
            {held_cte}
            preferred_anchor AS (
                SELECT resolved_person_id AS person_id,
                       source_system AS prim_sys,
                       source_identifier AS prim_id,
                       ROW_NUMBER() OVER (
                           PARTITION BY resolved_person_id
                           ORDER BY CASE WHEN is_primary THEN 0 ELSE 1 END,
                                    CASE source_system
                                        WHEN 'ocd_person' THEN 0
                                        WHEN 'bioguide' THEN 1
                                        ELSE 2 END,
                                    source_system ASC, source_identifier ASC
                       ) AS rn
                FROM resolved_ids
                WHERE is_primary = TRUE OR source_system IN ('ocd_person', 'bioguide')
            ),
            pub_target AS (
                SELECT resolved_person_id AS person_id,
                       source_system AS target_sys,
                       source_identifier AS target_id,
                       ROW_NUMBER() OVER (
                           PARTITION BY resolved_person_id
                           ORDER BY CASE source_system WHEN 'ocd_person' THEN 0 WHEN 'bioguide' THEN 1 ELSE 2 END,
                                    source_identifier ASC
                       ) AS rn
                FROM resolved_ids
                WHERE source_system IN ('ocd_person', 'bioguide')
            )
            SELECT ri.source_system, ri.source_identifier, p.person_id,
                   p.canonical_name, {norm_expr} AS norm_name, p.primary_role, {byear_expr},
                   pa.prim_sys, pa.prim_id,
                   pt.target_sys, pt.target_id
            FROM resolved_ids AS ri
            JOIN b_people AS p ON p.person_id = ri.resolved_person_id
            JOIN preferred_anchor AS pa ON pa.person_id = p.person_id AND pa.rn = 1
            LEFT JOIN pub_target AS pt ON pt.person_id = p.person_id AND pt.rn = 1
            WHERE p.status IN ('active', 'inactive')
              AND p.audience = 'publishable'
              AND p.person_id NOT IN (SELECT person_id FROM judicial_people)
              {held_filter}
              AND ri.source_system IN ('bioguide', 'opensecrets', 'votesmart', 'ballotpedia')
            ORDER BY ri.source_system ASC, ri.source_identifier ASC, p.person_id ASC
            """
        ).fetchall()

        by_ext_key: dict[tuple[str, str], dict[str, Any]] = {}
        ambiguous_keys: set[tuple[str, str]] = set()
        for (
            sys_name,
            raw_ident,
            pid,
            cname,
            norm_name,
            role,
            byear,
            prim_sys,
            prim_id,
            target_sys,
            target_id,
        ) in rows:
            scheme = str(sys_name)
            norm_id = normalize_legiscan_external_id(scheme, raw_ident)
            if not norm_id:
                continue
            lookup_id = norm_id.lower() if scheme == "ballotpedia" else norm_id
            key = (scheme, lookup_id)
            if key in ambiguous_keys:
                continue
            pid_s = str(pid)
            existing = by_ext_key.get(key)
            if existing is not None:
                if existing["person_id"] != pid_s:
                    ambiguous_keys.add(key)
                    del by_ext_key[key]
                continue
            by_ext_key[key] = {
                "person_id": pid_s,
                "canonical_name": clean_text(cname),
                "normalized_name": clean_text(norm_name),
                "primary_role": clean_text(role),
                "birth_year": int(byear) if byear is not None else None,
                "primary_system": str(prim_sys),
                "primary_identifier": str(prim_id),
                "pub_target_system": str(target_sys) if target_sys else None,
                "pub_target_identifier": str(target_id) if target_id else None,
                "exact_base_identifier": clean_text(raw_ident),
                "aliases": tuple(sorted(set(aliases_by_pid.get(pid_s, ())))),
            }
        return by_ext_key, held_schemes_by_pid, taken_ext_vals
    finally:
        con.close()


def _probe_base_orgs_bounded(
    con: duckdb.DuckDBPyConnection,
    base_tables: Mapping[str, Path],
    *,
    needed_name_states: set[tuple[str, str]],
    needed_charter_ids: set[str],
    candidate_slob_ids: set[tuple[str, str]],
) -> tuple[
    dict[tuple[str, str], tuple[str, str]],
    dict[str, tuple[str, str]],
    set[tuple[str, str]],
]:
    """Bounded DuckDB semi-join against base orgs, state charters, and Phase-1A lobbying anchors (F5 & F6).

    Never materializes 10M+ base organizations or 8.6M state charters into Python RAM!
    Returns:
    - ``matched_name_state``: ``(norm_name, state) -> (primary_system, primary_identifier)``
      strictly for unique active/inactive publishable matches in ``ALLOWED_STATE_ORG_SPINE_SYSTEMS``.
    - ``matched_charters``: ``state_charter_id -> (primary_system, primary_identifier)``
      (only queried when ``needed_charter_ids`` is non-empty!).
    - ``existing_slob_anchors``: set of ``(source_system, source_identifier)`` already present
      in ``linked/entity-identifiers`` (e.g. materialized in Phase 1A by ``state_lobbying_and_travel``)
      so Phase-1B ``legiscan_state_bills`` reuses them without re-emitting conflicting ``entity_obs``.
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
        return {}, {}, set()

    register_parquet_literal(con, "b_orgs_semi", Path(orgs_path))
    register_parquet_literal(con, "b_ids_semi", Path(ids_path))
    if redir_path and Path(redir_path).is_file():
        register_parquet_literal(con, "b_redir_semi", Path(redir_path))
        redir_join = "LEFT JOIN b_redir_semi AS r ON r.superseded_id = i.org_id"
        res_oid = "COALESCE(r.current_id, i.org_id)"
    else:
        redir_join = ""
        res_oid = "i.org_id"

    allowed_in = ", ".join(f"'{s}'" for s in sorted(ALLOWED_STATE_ORG_SPINE_SYSTEMS))

    # 1. Semi-join distinct lobbying (norm_name, state) against base organizations inside DuckDB!
    matched_name_state: dict[tuple[str, str], tuple[str, str]] = {}
    if needed_name_states:
        ns_list = sorted(needed_name_states)
        con.register(
            "lob_need_orgs",
            pa.table({
                "norm_name": pa.array([r[0] for r in ns_list], type=pa.string()),
                "state": pa.array([r[1] for r in ns_list], type=pa.string()),
            }),
        )
        org_norm_sql = normalized_sql("o.canonical_name")
        rows = con.execute(
            f"""
            WITH matched_orgs AS (
                SELECT DISTINCT
                    n.norm_name,
                    n.state,
                    o.org_id
                FROM lob_need_orgs AS n
                JOIN b_orgs_semi AS o
                  ON UPPER(COALESCE(o.state, '')) = n.state
                 AND {org_norm_sql} = n.norm_name
                WHERE o.status IN ('active', 'inactive')
                  AND o.audience = 'publishable'
            ),
            org_prim AS (
                SELECT
                    m.norm_name,
                    m.state,
                    m.org_id,
                    i.source_system,
                    i.source_identifier
                FROM matched_orgs AS m
                JOIN b_ids_semi AS i
                  ON i.entity_kind = 'organization'
                 AND i.is_primary = TRUE
                 AND i.source_system IN ({allowed_in})
                 AND i.org_id = m.org_id
            ),
            uniq AS (
                SELECT norm_name, state
                FROM org_prim
                GROUP BY 1, 2
                HAVING COUNT(DISTINCT org_id) = 1
                   AND COUNT(DISTINCT source_system || ':' || source_identifier) = 1
            )
            SELECT DISTINCT p.norm_name, p.state, p.source_system, p.source_identifier
            FROM org_prim AS p
            JOIN uniq AS u ON u.norm_name = p.norm_name AND u.state = p.state
            """
        ).fetchall()
        for nm, st, ssys, sid in rows:
            matched_name_state[(str(nm), str(st))] = (str(ssys), str(sid))

    # 2. Semi-join explicit state_charter IDs ONLY when non-null charter IDs exist in lobbying pins!
    matched_charters: dict[str, tuple[str, str]] = {}
    if needed_charter_ids:
        con.register(
            "lob_need_charters",
            pa.table({"charter_id": pa.array(sorted(needed_charter_ids), type=pa.string())}),
        )
        crows = con.execute(
            f"""
            WITH ch_hits AS (
                SELECT DISTINCT c.charter_id, {res_oid} AS oid
                FROM lob_need_charters AS c
                JOIN b_ids_semi AS i
                  {redir_join}
                  ON i.entity_kind = 'organization'
                 AND i.source_system = 'state_charter'
                 AND i.source_identifier = c.charter_id
                WHERE i.org_id IS NOT NULL
            )
            SELECT h.charter_id, p.source_system, p.source_identifier
            FROM ch_hits AS h
            JOIN b_orgs_semi AS o ON o.org_id = h.oid
            JOIN b_ids_semi AS p
              ON p.entity_kind = 'organization'
             AND p.org_id = h.oid
             AND p.is_primary = TRUE
             AND p.source_system IN ({allowed_in})
            WHERE o.status IN ('active', 'inactive')
              AND o.audience = 'publishable'
            """
        ).fetchall()
        by_cid: dict[str, set[tuple[str, str]]] = {}
        for cid, ssys, sid in crows:
            by_cid.setdefault(str(cid), set()).add((str(ssys), str(sid)))
        for cid, vals in by_cid.items():
            if len(vals) == 1:
                matched_charters[cid] = next(iter(vals))

    # 3. F6: Semi-join Phase-1A state_lobbying_client / state_lobbying_firm anchors so we reuse them cleanly!
    existing_slob_anchors: set[tuple[str, str]] = set()
    if candidate_slob_ids:
        slob_list = sorted(candidate_slob_ids)
        con.register(
            "lob_cand_slob",
            pa.table({
                "source_system": pa.array([r[0] for r in slob_list], type=pa.string()),
                "source_identifier": pa.array([r[1] for r in slob_list], type=pa.string()),
            }),
        )
        srows = con.execute(
            f"""
            SELECT DISTINCT c.source_system, c.source_identifier
            FROM lob_cand_slob AS c
            JOIN b_ids_semi AS i
              {redir_join}
              ON i.entity_kind = 'organization'
             AND i.source_system = c.source_system
             AND i.source_identifier = c.source_identifier
            JOIN b_orgs_semi AS o ON o.org_id = {res_oid}
            WHERE o.status IN ('active', 'inactive')
              AND o.audience = 'publishable'
            """
        ).fetchall()
        existing_slob_anchors = {(str(s), str(i)) for s, i in srows}

    return matched_name_state, matched_charters, existing_slob_anchors


@dataclass(frozen=True, slots=True)
class LegiScanStateBillsConnector:
    """Declarative Phase-1B connector for LegiScan state bills, sponsors & legislator external-ID enrichment."""

    name: str = "legiscan_state_bills"
    version: str = "wavec.1.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier2_ref"
    # F1: Opt-in positive person judgements (default False) so production builds stay green under
    # precision_gate() until a digest-pinned blind audit clears all LegiScan person strata.
    emit_judgements: bool = False
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Corroborates LegiScan elected legislators (committee_sponsor=0) strictly via exact "
                "RefSpec-normalized external IDs (bioguide/opensecrets/votesmart/ballotpedia) with "
                "effective-state cross-state + intra-state incompatible-name collision quarantine, "
                "suffix-aware _person_match_compatible verification, open_held_keys avoidance, Daniel "
                "Anderl judicial exclusion, and zero bare-name merges; ignores bio_json personal links "
                "and ftm_eid; links corporate state lobbying positions to canonical LegiScan bills and "
                "corroborated public elected primary sponsors (ocd_person/bioguide) without minting "
                "synthetic bill orgs."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-ckyg",
            review_doc_path="evaluation/visual-reviews/legiscan-state-bills.md",
            original_path="legiscan-gaits-pro-2007-2027/parquet_consolidated/legiscan_people_crosswalk.parquet",
            original_sha256="a3c3e1635c65f1530524ade0c92d9d57d6076f8d3cbad180e37b921da5c08fa8",
            locator_or_page=(
                "legiscan_people_crosswalk.parquet#22830rows;"
                "bills/2025.parquet#206482rows;"
                "bill_sponsors/2025.parquet#1240018rows;"
                "state_lobbying_bill_positions.parquet#2307978rows"
            ),
            viewed_image_path="artifacts/spicyentities-fl-legiscan-20261224/plates/plate_01_legiscan_people_crosswalk.png",
            sample_limits=(
                "Full 22,830-row crosswalk + 206,482-row 2025 bills + 1,240,018-row 2025 sponsors + "
                "2,307,978-row state lobbying integrity/join audits paired with 3 high-res visual review "
                "PNG plates; corrected Ballotpedia underscore grammar, effective-state & intra-state "
                "votesmart collisions, suffix generational checks, ftm_eid exclusion, bio_json privacy "
                "exclusion, and CO/NY bill parsers."
            ),
            disposition="corrected",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#legiscan-state-bills"
    identifier_systems: tuple[str, ...] = (
        "legiscan_person",
        "ocd_person",
        "ocd_organization",
        "bioguide",
        "votesmart",
        "ballotpedia",
        "opensecrets",
        "state_lobbying_firm",
        "state_lobbying_client",
        "state_charter",
        "sam",
        "sec",
    )
    relationship_types: tuple[str, ...] = (
        "state_lobbied_bill",
        "lobbied_bill_sponsored_by",
    )
    asserters: tuple[str, ...] = (ASSERTER_LEGISCAN_BILLS,)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        if not ctx.input_pins:
            raise ValueError("LegiScanStateBillsConnector requires at least 'legiscan_people' pin")

        for pin_key, pin in ctx.input_pins.items():
            assert_statutory_walls_on_pin(
                pin_key,
                pin,
                connector_name=self.name,
                allowed_pin_keys=ALLOWED_LEGISCAN_PINS,
                allowed_pin_prefixes=ALLOWED_LEGISCAN_PREFIXES,
            )

        def _collect_pins(exact: str, prefix: str) -> list[ConnectorInputPin]:
            out: list[ConnectorInputPin] = []
            if exact in ctx.input_pins:
                out.append(ctx.input_pins[exact])
            for k in sorted(ctx.input_pins):
                if k.startswith(prefix):
                    out.append(ctx.input_pins[k])
            return out

        people_pins = _collect_pins("legiscan_people", "legiscan_people:")
        bill_pins = _collect_pins("legiscan_bills", "legiscan_bills:")
        sponsor_pins = _collect_pins("legiscan_sponsors", "legiscan_sponsors:")
        lobbying_pins = _collect_pins("state_lobbying_bill_positions", "state_lobbying_bill_positions:")
        os_people_pin = ctx.input_pins.get("openstates_people")
        os_roles_pin = ctx.input_pins.get("openstates_roles")

        if not people_pins:
            raise ValueError("LegiScanStateBillsConnector requires 'legiscan_people' (or 'legiscan_people:*')")

        used_pins: list[ConnectorInputPin] = []
        for pin in (*people_pins, *bill_pins, *sponsor_pins, *lobbying_pins, os_people_pin, os_roles_pin):
            if pin is not None:
                assert_local_file_pin(pin, connector_name=self.name)
                verify_input_pin(pin)
                used_pins.append(pin)

        base_tables_dict = dict(ctx.base_tables)
        by_ext_base, held_schemes_by_pid, taken_ext_vals = _probe_base_external_legislators(
            base_tables_dict, scratch_dir=ctx.scratch_dir
        )
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        entity_obs_by_key: dict[str, dict[str, Any]] = {}
        id_claims_by_key: dict[tuple[str, str, str], dict[str, Any]] = {}
        jq_rows: list[dict[str, Any]] = []
        rel_rows: list[dict[str, Any]] = []

        # ------------------------------------------------------------------
        # 1. Read LegiScan people (strictly excluding bio_json & ftm_eid; including suffix!)
        # ------------------------------------------------------------------
        con = _open_bounded_duckdb(ctx.scratch_dir)
        try:
            ls_people_by_id: dict[int, dict[str, Any]] = {}
            for idx, ppin in enumerate(people_pins):
                vname = f"ls_ppl_{idx}"
                cols = register_parquet_literal(con, vname, Path(ppin.path))
                assert_no_forbidden_columns(
                    cols,
                    connector_name=self.name,
                    view_name=vname,
                    extra_forbidden_cols=_FORBIDDEN_PERSONAL_PII_COLS,
                )

                def _pcol(*candidates: str) -> str:
                    for c in candidates:
                        if c in cols:
                            return c
                    return "NULL"

                # Explicitly DO NOT select bio_json, ftm_eid, or knowwho_pid; DO select suffix (F4)!
                rows = con.execute(
                    f"""
                    SELECT {_pcol('people_id')},
                           {_pcol('state_abbr', 'state')},
                           {_pcol('role')},
                           {_pcol('party')},
                           {_pcol('district')},
                           {_pcol('legislator_name', 'name')},
                           {_pcol('suffix')},
                           {_pcol('votesmart_id')},
                           {_pcol('ballotpedia')},
                           {_pcol('bioguide_id')},
                           {_pcol('opensecrets_id')},
                           {_pcol('committee_sponsor')},
                           {_pcol('first_seen_year')},
                           {_pcol('last_seen_year')}
                    FROM {vname}
                    WHERE {_pcol('people_id')} IS NOT NULL
                    ORDER BY {_pcol('people_id')} ASC
                    """
                ).fetchall()
                for (
                    pid_raw,
                    st_raw,
                    role_raw,
                    party_raw,
                    dist_raw,
                    name_raw,
                    suffix_raw,
                    vs_raw,
                    bp_raw,
                    bio_raw,
                    os_raw,
                    comm_raw,
                    fyr_raw,
                    lyr_raw,
                ) in rows:
                    try:
                        pid_int = int(pid_raw)
                    except (TypeError, ValueError):
                        continue
                    if pid_int <= 0:
                        continue
                    is_comm = bool(comm_raw) and int(comm_raw) != 0
                    if is_comm:
                        continue
                    role_c = clean_text(role_raw)
                    if role_c not in ("Rep", "Sen"):
                        continue
                    st_c = normalize_state_code(st_raw)
                    name_c = clean_text(name_raw)
                    if not st_c or not name_c:
                        continue

                    dist_c = clean_text(dist_raw)
                    ext_ids = {
                        "bioguide": normalize_legiscan_external_id("bioguide", bio_raw),
                        "opensecrets": normalize_legiscan_external_id("opensecrets", os_raw),
                        "votesmart": normalize_legiscan_external_id("votesmart", vs_raw),
                        "ballotpedia": normalize_legiscan_external_id("ballotpedia", bp_raw),
                    }
                    eff_state = derive_effective_state(st_c, dist_c, ext_ids["ballotpedia"])
                    full_name = append_generational_suffix(name_c, suffix_raw)
                    fyr = int(fyr_raw) if fyr_raw is not None else None
                    lyr = int(lyr_raw) if lyr_raw is not None else None

                    existing = ls_people_by_id.get(pid_int)
                    if existing is None:
                        ls_people_by_id[pid_int] = {
                            "people_id": pid_int,
                            "state": st_c,
                            "effective_state": eff_state,
                            "role": role_c,
                            "party": clean_text(party_raw),
                            "district": dist_c,
                            "name": name_c,
                            "full_name": full_name,
                            "suffix": clean_text(suffix_raw),
                            "ext_ids": ext_ids,
                            "first_seen_year": fyr,
                            "last_seen_year": lyr,
                            "sha256": ppin.sha256,
                        }
                    else:
                        for sc, v in ext_ids.items():
                            if v and not existing["ext_ids"][sc]:
                                existing["ext_ids"][sc] = v
                        if not existing["effective_state"] and eff_state:
                            existing["effective_state"] = eff_state
                        if not existing["suffix"] and clean_text(suffix_raw):
                            existing["suffix"] = clean_text(suffix_raw)
                            existing["full_name"] = append_generational_suffix(existing["name"], suffix_raw)
                        if fyr is not None and (existing["first_seen_year"] is None or fyr < existing["first_seen_year"]):
                            existing["first_seen_year"] = fyr
                        if lyr is not None and (existing["last_seen_year"] is None or lyr > existing["last_seen_year"]):
                            existing["last_seen_year"] = lyr

            # F2: Pre-scan ALL external-ID collisions:
            # (a) Cross-state collisions across effective_state (catching state-vs-US-diff-state like
            #     Tom Rooney IL vs US:FL, James Marshall PA vs US:GA, AND US-vs-US-diff-state like
            #     Patrick Murphy US:PA vs US:FL, AND state-vs-state like John Bear PA vs WY!)
            # (b) Intra-state incompatible-name collisions (e.g. Laura Jane Cohen vs Rozia Henson in VA;
            #     Angelique Ashby vs Catherine Blakespear in CA!).
            ext_eff_states: dict[tuple[str, str], set[str]] = {}
            ext_claimants: dict[tuple[str, str], list[int]] = {}
            for pid_int, pinfo in ls_people_by_id.items():
                for scheme, val in pinfo["ext_ids"].items():
                    if not val:
                        continue
                    lookup_v = val.lower() if scheme == "ballotpedia" else val
                    key = (scheme, lookup_v)
                    ext_claimants.setdefault(key, []).append(pid_int)
                    if pinfo["effective_state"]:
                        ext_eff_states.setdefault(key, set()).add(pinfo["effective_state"])

            collided_ext_reasons: dict[tuple[str, str], str] = {}
            for key, claimants in sorted(ext_claimants.items()):
                states = sorted(ext_eff_states.get(key, set()))
                if len(states) > 1:
                    collided_ext_reasons[key] = f"cross-effective-state ({','.join(states)})"
                    continue
                if len(claimants) > 1:
                    # Pairwise name & suffix compatibility check across all claimants sharing this ID.
                    sorted_c = sorted(claimants)
                    incompat_pair: tuple[str, str] | None = None
                    for i_idx in range(len(sorted_c)):
                        pa_info = ls_people_by_id[sorted_c[i_idx]]
                        for j_idx in range(i_idx + 1, len(sorted_c)):
                            pb_info = ls_people_by_id[sorted_c[j_idx]]
                            if not _legiscan_claimants_compatible(pa_info, pb_info):
                                incompat_pair = (pa_info["full_name"], pb_info["full_name"])
                                break
                        if incompat_pair is not None:
                            break
                    if incompat_pair is not None:
                        collided_ext_reasons[key] = (
                            f"incompatible-claimant-names ({incompat_pair[0]!r} vs {incompat_pair[1]!r})"
                        )

            for (scheme, lookup_v), reason_tag in sorted(collided_ext_reasons.items()):
                claimants = sorted(ext_claimants[(scheme, lookup_v)])
                states = sorted(ext_eff_states.get((scheme, lookup_v), set()))
                first_sha = ls_people_by_id[claimants[0]]["sha256"]
                handle = mention_identifier("legiscan-extid-collision", f"{scheme}|{lookup_v}")
                loc = (
                    f"legiscan:legiscan_people@sha256:{first_sha}"
                    f"#{compact_json({'people_ids': claimants[:8], 'scheme': scheme, 'states': states, 'value': lookup_v})}"
                )
                jq_rows.append({
                    "record_kind": "review_queue",
                    "entity_kind": "person",
                    "left_source_system": "person_mention",
                    "left_source_identifier": handle,
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "positive",
                    "evidence_grade": None,
                    "method_version": LEGISCAN_METHOD_VERSION,
                    "actor": LEGISCAN_ACTOR,
                    "created_at": now_utc,
                    "retracted_at": None,
                    "rationale_or_detail": (
                        f"LegiScan external ID collision ({reason_tag}): {scheme}={lookup_v} "
                        f"claimed by people_ids={claimants[:8]}"
                    ),
                    "audience": "internal_evidence_only",
                    "category": "legiscan-external-id-collision",
                    "reason": "Cross-state or incompatible-name LegiScan external ID collision quarantined fail-closed",
                    "locator": loc,
                    "disposition": "held",
                    "ruling": RULING_EXT_ID_COLLISION,
                    "source_sha256": first_sha,
                })

            # Match each LegiScan legislator against base publishable non-judicial, non-held legislators.
            # ls_person_to_base: people_id -> (pub_target_sys, pub_target_id, base_person_id, prim_sys, prim_id)
            ls_person_to_base: dict[int, tuple[str | None, str | None, str, str, str]] = {}
            seen_judgements: set[tuple[str, str, str, str]] = set()
            secondary_enrichment_by_base: dict[str, dict[str, set[tuple[str, str, str, str, int]]]] = {}

            for pid_int in sorted(ls_people_by_id):
                pinfo = ls_people_by_id[pid_int]
                ls_ident = f"ls-person:{pid_int}"
                bp_raw_clean = pinfo["ext_ids"]["ballotpedia"]
                os_aliases = (_ballotpedia_person_stem(bp_raw_clean),) if bp_raw_clean else ()
                hits: list[tuple[str, str, dict[str, Any]]] = []

                for scheme in ("bioguide", "opensecrets", "votesmart", "ballotpedia"):
                    val = pinfo["ext_ids"][scheme]
                    if not val:
                        continue
                    lookup_v = val.lower() if scheme == "ballotpedia" else val
                    if (scheme, lookup_v) in collided_ext_reasons:
                        continue
                    base_hit = by_ext_base.get((scheme, lookup_v))
                    if base_hit is None:
                        continue
                    # F4: Enforce explicit suffix conflict across full_name (with suffix column!) and Ballotpedia stem!
                    if _explicit_suffix_conflict(
                        pinfo["full_name"], base_hit["canonical_name"], bp_a=bp_raw_clean
                    ):
                        continue
                    if not _person_match_compatible(
                        os_name=pinfo["full_name"],
                        os_aliases=os_aliases,
                        os_birth_year=None,
                        base_norm_name=base_hit["normalized_name"] or base_hit["canonical_name"],
                        base_aliases=base_hit["aliases"],
                        base_birth_year=base_hit["birth_year"],
                    ):
                        continue
                    hits.append((scheme, val, base_hit))

                distinct_base_pids = {h[2]["person_id"] for h in hits}
                if len(distinct_base_pids) > 1:
                    handle = mention_identifier("legiscan-base-conflict", f"{pid_int}")
                    loc = (
                        f"legiscan:legiscan_people@sha256:{pinfo['sha256']}"
                        f"#{compact_json({'people_id': pid_int, 'state': pinfo['state']})}"
                    )
                    jq_rows.append({
                        "record_kind": "review_queue",
                        "entity_kind": "person",
                        "left_source_system": "person_mention",
                        "left_source_identifier": handle,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "positive",
                        "evidence_grade": None,
                        "method_version": LEGISCAN_METHOD_VERSION,
                        "actor": LEGISCAN_ACTOR,
                        "created_at": now_utc,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"LegiScan people_id={pid_int} ({pinfo['full_name']}, {pinfo['state']}) "
                            f"matched {len(distinct_base_pids)} conflicting base people via external IDs"
                        ),
                        "audience": "internal_evidence_only",
                        "category": "legiscan-external-id-collision",
                        "reason": "Conflicting multi-person external ID hits quarantined fail-closed",
                        "locator": loc,
                        "disposition": "held",
                        "ruling": RULING_EXT_ID_COLLISION,
                        "source_sha256": pinfo["sha256"],
                    })
                    continue

                if len(distinct_base_pids) != 1:
                    continue

                base_hit0 = hits[0][2]
                bpid = base_hit0["person_id"]
                prim_sys = base_hit0["primary_system"]
                prim_id = base_hit0["primary_identifier"]
                pub_sys = base_hit0["pub_target_system"]
                pub_id = base_hit0["pub_target_identifier"]
                ls_person_to_base[pid_int] = (pub_sys, pub_id, bpid, prim_sys, prim_id)

                loc = (
                    f"legiscan:legiscan_people@sha256:{pinfo['sha256']}"
                    f"#{compact_json({'people_id': pid_int, 'state': pinfo['state']})}"
                )
                # Attach legiscan_person (multiplicity='multiple') to corroborated base legislator.
                if ("person", "legiscan_person", ls_ident) not in id_claims_by_key:
                    id_claims_by_key[("person", "legiscan_person", ls_ident)] = {
                        "entity_kind": "person",
                        "anchor_system": prim_sys,
                        "anchor_identifier": prim_id,
                        "source_system": "legiscan_person",
                        "source_identifier": ls_ident,
                        "is_primary": False,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E3",
                        "method_version": LEGISCAN_METHOD_VERSION,
                        "source_sha256": pinfo["sha256"],
                        "evidence_locator": loc,
                    }

                # F1: Emit positive person judgements ONLY when emit_judgements=True (opt-in after audit)!
                if self.emit_judgements:
                    for scheme, _val, bhit in hits:
                        base_ext_ident = normalize_legiscan_external_id(scheme, bhit["exact_base_identifier"])
                        if not base_ext_ident:
                            continue
                        jkey = ("legiscan_person", ls_ident, scheme, base_ext_ident)
                        if jkey in seen_judgements:
                            continue
                        seen_judgements.add(jkey)
                        jloc = (
                            f"legiscan:legiscan_people@sha256:{pinfo['sha256']}"
                            f"#{compact_json({'people_id': pid_int, 'scheme': scheme, 'value': base_ext_ident})}"
                        )
                        jq_rows.append({
                            "record_kind": "judgement",
                            "entity_kind": "person",
                            "left_source_system": "legiscan_person",
                            "left_source_identifier": ls_ident,
                            "right_source_system": scheme,
                            "right_source_identifier": base_ext_ident,
                            "verdict_or_proposed": "positive",
                            "evidence_grade": "E3",
                            "method_version": LEGISCAN_METHOD_VERSION,
                            "actor": LEGISCAN_ACTOR,
                            "created_at": now_utc,
                            "retracted_at": None,
                            "rationale_or_detail": (
                                f"LegiScan people_id={pid_int} ({pinfo['state']} {pinfo['role']}) corroborated "
                                f"via {scheme}={base_ext_ident} ({pinfo['full_name']!r} ~ {bhit['canonical_name']!r})"
                            ),
                            "audience": "publishable",
                            "category": None,
                            "reason": None,
                            "locator": jloc,
                            "disposition": None,
                            "ruling": None,
                            "source_sha256": pinfo["sha256"],
                        })

                # Stage missing secondary external IDs for non-conflicting enrichment after all people_ids scanned.
                for sec_scheme in ("votesmart", "opensecrets", "ballotpedia"):
                    sec_val = pinfo["ext_ids"][sec_scheme]
                    if not sec_val:
                        continue
                    sec_lookup = sec_val.lower() if sec_scheme == "ballotpedia" else sec_val
                    if (sec_scheme, sec_lookup) in collided_ext_reasons:
                        continue
                    if sec_lookup in taken_ext_vals.get(sec_scheme, set()):
                        continue
                    if sec_scheme in ("votesmart", "opensecrets") and sec_scheme in held_schemes_by_pid.get(bpid, set()):
                        continue
                    secondary_enrichment_by_base.setdefault(bpid, {}).setdefault(sec_scheme, set()).add(
                        (sec_val, prim_sys, prim_id, pinfo["sha256"], pid_int)
                    )

            # Emit non-colliding secondary external-ID enrichment (respecting once_per_entity strictly!).
            snap_claimed_ext: dict[tuple[str, str], set[str]] = {}
            for bpid, scheme_map in secondary_enrichment_by_base.items():
                for sec_scheme, entries in scheme_map.items():
                    distinct_vals = {e[0] for e in entries}
                    if sec_scheme in ("votesmart", "opensecrets") and len(distinct_vals) > 1:
                        continue
                    for val in distinct_vals:
                        lk = val.lower() if sec_scheme == "ballotpedia" else val
                        snap_claimed_ext.setdefault((sec_scheme, lk), set()).add(bpid)

            for bpid in sorted(secondary_enrichment_by_base):
                for sec_scheme, entries in sorted(secondary_enrichment_by_base[bpid].items()):
                    distinct_vals = sorted({e[0] for e in entries})
                    if sec_scheme in ("votesmart", "opensecrets") and len(distinct_vals) != 1:
                        continue
                    for val in distinct_vals:
                        lk = val.lower() if sec_scheme == "ballotpedia" else val
                        if len(snap_claimed_ext.get((sec_scheme, lk), set())) != 1:
                            continue
                        chosen = min((e for e in entries if e[0] == val), key=lambda e: e[4])
                        _v, prim_sys, prim_id, sha_v, src_pid = chosen
                        ckey = ("person", sec_scheme, val)
                        if ckey not in id_claims_by_key:
                            eloc = (
                                f"legiscan:legiscan_people@sha256:{sha_v}"
                                f"#{compact_json({'enriched_scheme': sec_scheme, 'people_id': src_pid, 'value': val})}"
                            )
                            id_claims_by_key[ckey] = {
                                "entity_kind": "person",
                                "anchor_system": prim_sys,
                                "anchor_identifier": prim_id,
                                "source_system": sec_scheme,
                                "source_identifier": val,
                                "is_primary": False,
                                "valid_from": None,
                                "valid_through": None,
                                "audience": "publishable",
                                "evidence_grade": "E3",
                                "method_version": LEGISCAN_METHOD_VERSION,
                                "source_sha256": sha_v,
                                "evidence_locator": eloc,
                            }

            # Optional OpenStates review_queue candidates for unmatched state legislators (NEVER auto-merged!).
            if os_people_pin is not None and os_roles_pin is not None:
                self._queue_openstates_candidates(
                    con=con,
                    os_people_pin=os_people_pin,
                    os_roles_pin=os_roles_pin,
                    ls_people_by_id=ls_people_by_id,
                    matched_ls_ids=set(ls_person_to_base),
                    jq_rows=jq_rows,
                    now_utc=now_utc,
                )

            # ------------------------------------------------------------------
            # 2. Deterministic State Lobbying <-> LegiScan Bills & Primary Sponsors (F5: bounded semi-join!)
            # ------------------------------------------------------------------
            if bill_pins and lobbying_pins:
                self._extract_lobbying_bill_links(
                    con=con,
                    base_tables=base_tables_dict,
                    bill_pins=bill_pins,
                    sponsor_pins=sponsor_pins,
                    lobbying_pins=lobbying_pins,
                    ls_person_to_base=ls_person_to_base,
                    entity_obs_by_key=entity_obs_by_key,
                    rel_rows=rel_rows,
                    jq_rows=jq_rows,
                    as_of=ctx.as_of,
                    now_utc=now_utc,
                )
        finally:
            con.close()

        for row in rel_rows:
            if row["subject_system"] == "person_mention" or row["object_system"] == "person_mention":
                raise StatutoryWallViolationError(
                    "LegiScanStateBillsConnector privacy wall violation: person_mention emitted on rel_claim"
                )

        entity_obs_rows = [entity_obs_by_key[k] for k in sorted(entity_obs_by_key)]
        id_claim_rows = [id_claims_by_key[k] for k in sorted(id_claims_by_key)]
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
            id_claim_rows=id_claim_rows,
            rel_claim_rows=rel_rows,
            judgement_or_queue_rows=jq_rows,
            source_pins=used_pins,
        )

    def _queue_openstates_candidates(
        self,
        *,
        con: duckdb.DuckDBPyConnection,
        os_people_pin: ConnectorInputPin,
        os_roles_pin: ConnectorInputPin,
        ls_people_by_id: Mapping[int, dict[str, Any]],
        matched_ls_ids: set[int],
        jq_rows: list[dict[str, Any]],
        now_utc: datetime,
    ) -> None:
        """Emit strictly held review_queue candidates for 1-to-1 (state, chamber, district, term, name)
        OpenStates matches lacking shared external IDs — NEVER auto-merging! Enforces F4 suffix safety."""
        osp_cols = register_parquet_literal(con, "opt_os_ppl", Path(os_people_pin.path))
        assert_no_forbidden_columns(
            osp_cols,
            connector_name=self.name,
            view_name="opt_os_ppl",
            extra_forbidden_cols=_FORBIDDEN_PERSONAL_PII_COLS,
        )
        register_parquet_literal(con, "opt_os_roles", Path(os_roles_pin.path))

        unmatched_rows = []
        for pid_int, pinfo in ls_people_by_id.items():
            if pid_int in matched_ls_ids or pinfo["state"] == "US":
                continue
            ch = "upper" if pinfo["role"] == "Sen" else ("lower" if pinfo["role"] == "Rep" else "")
            m_dist = re.search(r"(\d+)$", pinfo["district"])
            if not ch or not m_dist:
                continue
            # F4: Use full_name (including suffix!) for exact match, and core tokens (without suffix)
            # for same-district generational homonym suppression!
            norm_full = normalize_name(pinfo["full_name"])
            core_toks, _, _ = _split_name_parts(pinfo["full_name"])
            core_nm = " ".join(core_toks)
            if not norm_full or not core_nm:
                continue
            unmatched_rows.append((
                pid_int,
                pinfo["state"],
                ch,
                int(m_dist.group(1)),
                norm_full,
                core_nm,
                pinfo["first_seen_year"] or 0,
                pinfo["last_seen_year"] or 9999,
            ))
        if not unmatched_rows:
            return

        ls_tbl = pa.table({
            "people_id": pa.array([r[0] for r in unmatched_rows], type=pa.int64()),
            "state": pa.array([r[1] for r in unmatched_rows], type=pa.string()),
            "chamber": pa.array([r[2] for r in unmatched_rows], type=pa.string()),
            "dist_num": pa.array([r[3] for r in unmatched_rows], type=pa.int64()),
            "norm_nm": pa.array([r[4] for r in unmatched_rows], type=pa.string()),
            "core_nm": pa.array([r[5] for r in unmatched_rows], type=pa.string()),
            "fyr": pa.array([r[6] for r in unmatched_rows], type=pa.int64()),
            "lyr": pa.array([r[7] for r in unmatched_rows], type=pa.int64()),
        })
        con.register("ls_unmatched_os", ls_tbl)
        os_norm_sql = normalized_sql("p.name")
        candidates = con.execute(
            f"""
            WITH os_clean AS (
                SELECT DISTINCT
                    p.ocd_person_id,
                    UPPER(TRIM(p.state_code)) AS state,
                    LOWER(TRIM(r.role_type)) AS chamber,
                    TRY_CAST(regexp_extract(COALESCE(r.district, ''), '([0-9]+)$', 1) AS BIGINT) AS dist_num,
                    {os_norm_sql} AS norm_nm,
                    COALESCE(TRY_CAST(LEFT(r.start_date, 4) AS BIGINT), 0) AS os_start,
                    COALESCE(TRY_CAST(LEFT(r.end_date, 4) AS BIGINT), 9999) AS os_end,
                    p.name AS os_name
                FROM opt_os_ppl AS p
                JOIN opt_os_roles AS r ON r.ocd_person_id = p.ocd_person_id
                WHERE r.role_kind <> 'committee_member'
                  AND LOWER(TRIM(COALESCE(r.role_type, ''))) IN ('upper', 'lower')
                  AND p.ocd_person_id IS NOT NULL
            ),
            ls_homonyms AS (
                SELECT state, chamber, dist_num, core_nm
                FROM ls_unmatched_os
                GROUP BY 1, 2, 3, 4
                HAVING COUNT(DISTINCT people_id) > 1
            ),
            pairs AS (
                SELECT l.people_id, o.ocd_person_id, l.state, l.chamber, l.dist_num, o.os_name
                FROM ls_unmatched_os AS l
                JOIN os_clean AS o
                  ON o.state = l.state
                 AND o.chamber = l.chamber
                 AND o.dist_num = l.dist_num
                 AND o.norm_nm = l.norm_nm
                 AND l.lyr >= o.os_start
                 AND o.os_end >= l.fyr
                LEFT JOIN ls_homonyms AS h
                  ON h.state = l.state AND h.chamber = l.chamber
                 AND h.dist_num = l.dist_num AND h.core_nm = l.core_nm
                WHERE h.state IS NULL
                GROUP BY 1, 2, 3, 4, 5, 6
            ),
            lc AS (SELECT people_id, COUNT(*) AS c_os FROM pairs GROUP BY 1),
            oc AS (SELECT ocd_person_id, COUNT(*) AS c_ls FROM pairs GROUP BY 1)
            SELECT p.people_id, p.ocd_person_id, p.state, p.chamber, p.dist_num, p.os_name
            FROM pairs AS p
            JOIN lc ON lc.people_id = p.people_id
            JOIN oc ON oc.ocd_person_id = p.ocd_person_id
            WHERE lc.c_os = 1 AND oc.c_ls = 1
            ORDER BY p.people_id ASC
            """
        ).fetchall()

        for pid_int, ocd_id, st, ch, dist_num, os_name in candidates:
            pinfo = ls_people_by_id[int(pid_int)]
            os_name_c = clean_text(os_name)
            if _explicit_suffix_conflict(
                pinfo["full_name"], os_name_c, bp_a=pinfo["ext_ids"]["ballotpedia"]
            ):
                continue
            handle = mention_identifier("legiscan-os-cand", f"{pid_int}|{ocd_id}")
            loc = (
                f"legiscan:legiscan_people@sha256:{pinfo['sha256']}"
                f"#{compact_json({'ocd_person': str(ocd_id), 'people_id': int(pid_int), 'state': st})}"
            )
            jq_rows.append({
                "record_kind": "review_queue",
                "entity_kind": "person",
                "left_source_system": "person_mention",
                "left_source_identifier": handle,
                "right_source_system": None,
                "right_source_identifier": None,
                "verdict_or_proposed": "positive",
                "evidence_grade": None,
                "method_version": LEGISCAN_METHOD_VERSION,
                "actor": LEGISCAN_ACTOR,
                "created_at": now_utc,
                "retracted_at": None,
                "rationale_or_detail": (
                    f"legiscan_person=ls-person:{pid_int}; candidate_ocd_person={ocd_id}; "
                    f"state={st}; chamber={ch}; district={dist_num}; name={pinfo['full_name']}"
                ),
                "audience": "internal_evidence_only",
                "category": "legiscan-openstates-candidate",
                "reason": "Structured state/chamber/district/term/name candidate held pending audit (zero bare-name auto-merge)",
                "locator": loc,
                "disposition": "held",
                "ruling": RULING_OPENSTATES_CANDIDATE,
                "source_sha256": pinfo["sha256"],
            })

    def _extract_lobbying_bill_links(
        self,
        *,
        con: duckdb.DuckDBPyConnection,
        base_tables: Mapping[str, Path],
        bill_pins: list[ConnectorInputPin],
        sponsor_pins: list[ConnectorInputPin],
        lobbying_pins: list[ConnectorInputPin],
        ls_person_to_base: Mapping[int, tuple[str | None, str | None, str, str, str]],
        entity_obs_by_key: dict[str, dict[str, Any]],
        rel_rows: list[dict[str, Any]],
        jq_rows: list[dict[str, Any]],
        as_of: date,
        now_utc: datetime,
    ) -> None:
        base_state_leg = _probe_base_state_legislatures(dict(base_tables))

        # Register unified bills view across all pinned bill partitions.
        bill_selects: list[str] = []
        for idx, bpin in enumerate(bill_pins):
            vname = f"ls_bills_{idx}"
            bcols = register_parquet_literal(con, vname, Path(bpin.path))
            assert_no_forbidden_columns(
                bcols,
                connector_name=self.name,
                view_name=vname,
                extra_forbidden_cols=_FORBIDDEN_PERSONAL_PII_COLS,
            )

            def _bcol(*cands: str, default: str = "NULL") -> str:
                for c in cands:
                    if c in bcols:
                        return c
                return default

            bill_selects.append(
                f"SELECT CAST({_bcol('bill_id')} AS BIGINT) AS bill_id, "
                f"CAST({_bcol('session_id')} AS BIGINT) AS session_id, "
                f"UPPER(TRIM(CAST({_bcol('state_abbr', 'state')} AS VARCHAR))) AS state_abbr, "
                f"CAST({_bcol('year_start')} AS INTEGER) AS year_start, "
                f"CAST({_bcol('year_end', 'year_start')} AS INTEGER) AS year_end, "
                f"COALESCE(CAST({_bcol('session_special', default='0')} AS INTEGER), 0) AS session_special, "
                f"UPPER(TRIM(CAST({_bcol('bill_number')} AS VARCHAR))) AS bill_number "
                f"FROM {vname} "
                f"WHERE {_bcol('bill_id')} IS NOT NULL AND {_bcol('bill_number')} IS NOT NULL"
            )
        con.execute("CREATE OR REPLACE TEMP VIEW all_ls_bills AS " + " UNION ALL ".join(bill_selects))
        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE ls_bills_norm AS
            SELECT DISTINCT
                bill_id,
                session_id,
                state_abbr,
                year_start,
                year_end,
                CASE WHEN session_special <> 0 THEN 1 ELSE 0 END AS is_special,
                bill_number,
                UPPER(regexp_extract(bill_number, '^([A-Z]{1,5})0*([0-9]{1,5})$', 1)) AS prefix,
                TRY_CAST(regexp_extract(bill_number, '^[A-Z]{1,5}0*([0-9]{1,5})$', 1) AS INTEGER) AS bill_num
            FROM all_ls_bills
            WHERE state_abbr IS NOT NULL AND LENGTH(state_abbr) = 2
              AND year_start IS NOT NULL AND year_end IS NOT NULL
              AND regexp_full_match(bill_number, '^[A-Z]{1,5}0*[0-9]{1,5}$')
            """
        )

        # Register unified primary sponsors view (strictly sponsor_type_id=1!).
        bill_primary_people: dict[int, list[int]] = {}
        bill_has_committee_sponsor: set[int] = set()
        if sponsor_pins:
            sp_selects: list[str] = []
            for idx, spin in enumerate(sponsor_pins):
                vname = f"ls_spon_{idx}"
                scols = register_parquet_literal(con, vname, Path(spin.path))
                assert_no_forbidden_columns(
                    scols,
                    connector_name=self.name,
                    view_name=vname,
                    extra_forbidden_cols=_FORBIDDEN_PERSONAL_PII_COLS,
                )
                comm_expr = "COALESCE(CAST(committee_sponsor AS INTEGER), 0)" if "committee_sponsor" in scols else "0"
                ord_expr = "COALESCE(CAST(sponsor_order AS INTEGER), 999)" if "sponsor_order" in scols else "1"
                sp_selects.append(
                    f"SELECT CAST(bill_id AS BIGINT) AS bill_id, "
                    f"CAST(people_id AS BIGINT) AS people_id, "
                    f"CAST(sponsor_type_id AS INTEGER) AS sponsor_type_id, "
                    f"{ord_expr} AS sponsor_order, "
                    f"{comm_expr} AS committee_sponsor "
                    f"FROM {vname} "
                    f"WHERE bill_id IS NOT NULL AND people_id IS NOT NULL AND CAST(sponsor_type_id AS INTEGER) = 1"
                )
            con.execute("CREATE OR REPLACE TEMP VIEW all_ls_primary_sponsors AS " + " UNION ALL ".join(sp_selects))

        # Pass 1: Collect aggregated matched rows across all lobbying pins & gather distinct org keys
        # so we run ONE bounded DuckDB semi-join against base orgs, charters & Phase-1A slob anchors (F5/F6)!
        per_pin_agg: list[tuple[ConnectorInputPin, list[tuple[Any, ...]]]] = []
        needed_name_states: set[tuple[str, str]] = set()
        needed_charter_ids: set[str] = set()
        candidate_slob_ids: set[tuple[str, str]] = set()
        seen_ambig_bills: set[tuple[str, str, int, int, int, int]] = set()

        for l_idx, lpin in enumerate(lobbying_pins):
            vname = f"lob_pos_{l_idx}"
            lcols = register_parquet_literal(con, vname, Path(lpin.path))
            assert_no_forbidden_columns(
                lcols,
                connector_name=self.name,
                view_name=vname,
                extra_forbidden_cols=_FORBIDDEN_PERSONAL_PII_COLS,
            )

            def _lcol(*cands: str, alias: str = "") -> str:
                for c in cands:
                    if c in lcols:
                        return f"{alias}.{c}" if alias else c
                return "NULL"

            jur_col = _lcol("jurisdiction", "state_code", "state")
            yr_col = _lcol("reporting_year", "session_year", "filing_year", "session", "year")
            bid_col = _lcol("bill_or_subject_id", "bill_id", "bill_number")
            btxt_col = _lcol("bill_or_subject_text", "bill_title", "subject_text")

            jur_l = _lcol("jurisdiction", "state_code", "state", alias="l")
            yr_l = _lcol("reporting_year", "session_year", "filing_year", "session", "year", alias="l")
            bid_l = _lcol("bill_or_subject_id", "bill_id", "bill_number", alias="l")
            btxt_l = _lcol("bill_or_subject_text", "bill_title", "subject_text", alias="l")
            pos_l = _lcol("position_norm", "position", "bill_position", "position_raw", alias="l")
            cli_l = _lcol("client_name", alias="l")
            firm_l = _lcol("firm_name", "registrant_name", alias="l")
            fid_l = _lcol("filing_id", "record_id", alias="l")
            rdate_l = _lcol("report_date", "period_start", "effective_date", alias="l")
            cch_l = _lcol("client_state_charter_id", "state_charter_id", alias="l")
            fch_l = _lcol("firm_state_charter_id", alias="l")

            distinct_keys = con.execute(
                f"""
                SELECT DISTINCT
                    COALESCE(CAST({jur_col} AS VARCHAR), '') AS raw_jur,
                    COALESCE(CAST({yr_col} AS VARCHAR), '') AS raw_yr,
                    COALESCE(CAST({bid_col} AS VARCHAR), '') AS raw_bid,
                    COALESCE(CAST({btxt_col} AS VARCHAR), '') AS raw_btxt
                FROM {vname}
                """
            ).fetchall()

            parsed_key_rows: list[tuple[str, str, str, str, str, str, int, int, int, int]] = []
            for raw_jur, raw_yr, raw_bid, raw_btxt in distinct_keys:
                st = normalize_state_code(raw_jur)
                if not st:
                    continue
                parsed = parse_lobbying_bill_ref(st, raw_bid, raw_btxt, raw_yr)
                if parsed is None:
                    continue
                prefix, bnum, y0, y1, is_spec = parsed
                parsed_key_rows.append((raw_jur, raw_yr, raw_bid, raw_btxt, st, prefix, bnum, y0, y1, is_spec))

            if not parsed_key_rows:
                continue

            con.register(
                "lob_parsed_keys",
                pa.table({
                    "raw_jur": pa.array([r[0] for r in parsed_key_rows], type=pa.string()),
                    "raw_yr": pa.array([r[1] for r in parsed_key_rows], type=pa.string()),
                    "raw_bid": pa.array([r[2] for r in parsed_key_rows], type=pa.string()),
                    "raw_btxt": pa.array([r[3] for r in parsed_key_rows], type=pa.string()),
                    "st": pa.array([r[4] for r in parsed_key_rows], type=pa.string()),
                    "prefix": pa.array([r[5] for r in parsed_key_rows], type=pa.string()),
                    "bill_num": pa.array([r[6] for r in parsed_key_rows], type=pa.int32()),
                    "y0": pa.array([r[7] for r in parsed_key_rows], type=pa.int32()),
                    "y1": pa.array([r[8] for r in parsed_key_rows], type=pa.int32()),
                    "is_spec": pa.array([r[9] for r in parsed_key_rows], type=pa.int32()),
                }),
            )

            con.execute(
                """
                CREATE OR REPLACE TEMP TABLE lob_key_matches AS
                SELECT
                    k.raw_jur, k.raw_yr, k.raw_bid, k.raw_btxt,
                    k.st, k.prefix, k.bill_num, k.y0, k.y1, k.is_spec,
                    COUNT(DISTINCT b.bill_id) AS n_bills,
                    MIN(b.bill_id) AS bill_id,
                    MIN(b.session_id) AS session_id,
                    MIN(b.year_start) AS ls_y0,
                    MAX(b.year_end) AS ls_y1,
                    MIN(b.bill_number) AS ls_bill_number
                FROM lob_parsed_keys AS k
                JOIN ls_bills_norm AS b
                  ON b.state_abbr = k.st
                 AND b.prefix = k.prefix
                 AND b.bill_num = k.bill_num
                 AND b.is_special = k.is_spec
                 AND (
                     (k.y0 = k.y1 AND b.year_start <= k.y0 AND k.y0 <= b.year_end)
                     OR (k.y0 < k.y1 AND b.year_start >= k.y0 AND b.year_end <= k.y1)
                 )
                GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10
                """
            )

            for st, prefix, bnum, y0, y1, is_spec, n_bills in con.execute(
                """
                SELECT DISTINCT st, prefix, bill_num, y0, y1, is_spec, n_bills
                FROM lob_key_matches
                WHERE n_bills > 1
                ORDER BY 1, 2, 3, 4
                """
            ).fetchall():
                akey = (str(st), str(prefix), int(bnum), int(y0), int(y1), int(is_spec))
                if akey in seen_ambig_bills:
                    continue
                seen_ambig_bills.add(akey)
                handle = mention_identifier(
                    "legiscan-bill-ambig", f"{st}|{prefix}{bnum}|{y0}-{y1}|spec={is_spec}"
                )
                loc = (
                    f"legiscan:legiscan_state_bills@sha256:{lpin.sha256}"
                    f"#{compact_json({'bill': f'{prefix}{bnum}', 'is_special': int(is_spec), 'state': st, 'years': f'{y0}-{y1}'})}"
                )
                jq_rows.append({
                    "record_kind": "review_queue",
                    "entity_kind": "organization",
                    "left_source_system": "org_mention",
                    "left_source_identifier": handle,
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "positive",
                    "evidence_grade": None,
                    "method_version": LEGISCAN_METHOD_VERSION,
                    "actor": LEGISCAN_ACTOR,
                    "created_at": now_utc,
                    "retracted_at": None,
                    "rationale_or_detail": (
                        f"Ambiguous state lobbying bill ref {st} {prefix}{bnum} ({y0}-{y1}, special={is_spec}) "
                        f"matched {int(n_bills)} distinct LegiScan bills; held fail-closed"
                    ),
                    "audience": "internal_evidence_only",
                    "category": "legiscan-bill-join-ambiguous",
                    "reason": "Multi-bill match within same state/session window held fail-closed",
                    "locator": loc,
                    "disposition": "held",
                    "ruling": RULING_BILL_AMBIGUOUS,
                    "source_sha256": lpin.sha256,
                })

            if sponsor_pins:
                sp_rows = con.execute(
                    """
                    SELECT DISTINCT s.bill_id, s.people_id, s.sponsor_order, s.committee_sponsor
                    FROM all_ls_primary_sponsors AS s
                    JOIN (SELECT DISTINCT bill_id FROM lob_key_matches WHERE n_bills = 1) AS mb
                      ON mb.bill_id = s.bill_id
                    ORDER BY s.bill_id ASC, s.sponsor_order ASC, s.people_id ASC
                    """
                ).fetchall()
                for b_id, p_id, _sord, is_comm in sp_rows:
                    b_int = int(b_id)
                    if int(is_comm) != 0:
                        bill_has_committee_sponsor.add(b_int)
                    else:
                        lst = bill_primary_people.setdefault(b_int, [])
                        p_int = int(p_id)
                        if p_int not in lst:
                            lst.append(p_int)

            agg_rows = con.execute(
                f"""
                SELECT
                    m.st,
                    m.bill_id,
                    m.session_id,
                    m.ls_y0,
                    m.ls_y1,
                    m.is_spec,
                    m.ls_bill_number,
                    TRIM(COALESCE(CAST({cli_l} AS VARCHAR), '')) AS client_nm,
                    TRIM(COALESCE(CAST({firm_l} AS VARCHAR), '')) AS firm_nm,
                    TRIM(COALESCE(CAST({cch_l} AS VARCHAR), '')) AS cli_charter,
                    TRIM(COALESCE(CAST({fch_l} AS VARCHAR), '')) AS firm_charter,
                    COUNT(*) AS n_filings,
                    MIN(TRY_CAST({rdate_l} AS DATE)) AS min_rdate,
                    MAX(TRY_CAST({rdate_l} AS DATE)) AS max_rdate,
                    MIN(COALESCE(CAST({fid_l} AS VARCHAR), '')) AS first_filing_id,
                    LIST(DISTINCT LOWER(TRIM(COALESCE(CAST({pos_l} AS VARCHAR), '')))) AS positions
                FROM {vname} AS l
                JOIN lob_key_matches AS m
                  ON m.n_bills = 1
                 AND COALESCE(CAST({jur_l} AS VARCHAR), '') = m.raw_jur
                 AND COALESCE(CAST({yr_l} AS VARCHAR), '') = m.raw_yr
                 AND COALESCE(CAST({bid_l} AS VARCHAR), '') = m.raw_bid
                 AND COALESCE(CAST({btxt_l} AS VARCHAR), '') = m.raw_btxt
                GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11
                ORDER BY 1, 2, 8, 9
                """
            ).fetchall()

            per_pin_agg.append((lpin, agg_rows))
            for row in agg_rows:
                st_c = str(row[0])
                cli_nm = clean_text(row[7])
                firm_nm = clean_text(row[8])
                cli_ch = clean_text(row[9])
                firm_ch = clean_text(row[10])
                if cli_ch:
                    needed_charter_ids.add(cli_ch)
                if firm_ch:
                    needed_charter_ids.add(firm_ch)
                if cli_nm:
                    norm_c = normalize_name(cli_nm)
                    if norm_c:
                        needed_name_states.add((norm_c, st_c))
                        candidate_slob_ids.add(("state_lobbying_client", f"slob-client:{st_c.lower()}:{_slug_id(norm_c)}"))
                if firm_nm:
                    norm_f = normalize_name(firm_nm)
                    if norm_f:
                        needed_name_states.add((norm_f, st_c))
                        candidate_slob_ids.add(("state_lobbying_firm", f"slob-firm:{st_c.lower()}:{_slug_id(norm_f)}"))

        # F5 & F6: Run ONE bounded DuckDB semi-join for base orgs, explicit charters, and Phase-1A slob anchors!
        matched_name_state, matched_charters, existing_slob_anchors = _probe_base_orgs_bounded(
            con,
            base_tables,
            needed_name_states=needed_name_states,
            needed_charter_ids=needed_charter_ids,
            candidate_slob_ids=candidate_slob_ids,
        )

        # Accumulators across all lobbying pins (exact PK deduplication!).
        lobbied_bill_pk: dict[tuple[str, str, str, str, date], dict[str, Any]] = {}
        sponsored_by_pk: dict[tuple[str, str, str, str, date], dict[str, Any]] = {}
        org_anchor_cache: dict[tuple[str, str, str, str, str], tuple[str, str] | None] = {}

        def _anchor_org(
            kind_prefix: str,
            anchor_sys: str,
            role_kind: str,
            state_code: str,
            org_name: str,
            charter_id: str | None,
            source_sha256: str,
            ev_locator: str,
        ) -> tuple[str, str] | None:
            ckey = (anchor_sys, state_code, org_name, charter_id or "", source_sha256)
            if ckey in org_anchor_cache:
                return org_anchor_cache[ckey]
            if is_natural_person_or_placeholder_org(org_name):
                org_anchor_cache[ckey] = None
                return None
            if charter_id and charter_id in matched_charters:
                res = matched_charters[charter_id]
                org_anchor_cache[ckey] = res
                return res
            norm_nm = normalize_name(org_name)
            if norm_nm and (norm_nm, state_code) in matched_name_state:
                res = matched_name_state[(norm_nm, state_code)]
                org_anchor_cache[ckey] = res
                return res
            # Privacy wall: NEVER mint an uncorroborated bare human name (e.g. "John Doe") as an org!
            if not has_corporate_or_institutional_marker(org_name):
                org_anchor_cache[ckey] = None
                return None
            ident_part = _slug_id(norm_nm)
            anchor_id = f"{kind_prefix}:{state_code.lower()}:{ident_part}"
            # F6: Reuse Phase-1A already-materialized slob-client/slob-firm anchor without re-emitting entity_obs!
            if (anchor_sys, anchor_id) in existing_slob_anchors:
                res = (anchor_sys, anchor_id)
                org_anchor_cache[ckey] = res
                return res
            if anchor_id not in entity_obs_by_key:
                entity_obs_by_key[anchor_id] = {
                    "obs_key": anchor_id,
                    "entity_kind": "organization",
                    "anchor_system": anchor_sys,
                    "anchor_identifier": anchor_id,
                    "canonical_name": org_name,
                    "normalized_name": norm_nm or ident_part,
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
            res = (anchor_sys, anchor_id)
            org_anchor_cache[ckey] = res
            return res

        for lpin, agg_rows in per_pin_agg:
            for (
                st,
                bill_id_raw,
                sess_id_raw,
                ls_y0_raw,
                ls_y1_raw,
                is_spec_raw,
                ls_bn_raw,
                cli_nm_raw,
                firm_nm_raw,
                cli_ch_raw,
                firm_ch_raw,
                n_filings_raw,
                min_rdate_raw,
                max_rdate_raw,
                first_fid_raw,
                positions_raw,
            ) in agg_rows:
                st_c = str(st)
                bill_id = int(bill_id_raw)
                sess_id = int(sess_id_raw)
                ls_y0 = int(ls_y0_raw)
                ls_y1 = int(ls_y1_raw)
                ls_bn = clean_text(ls_bn_raw)
                n_filings = int(n_filings_raw)
                first_fid = clean_text(first_fid_raw) or f"{st_c}:{bill_id}"

                cli_nm = clean_text(cli_nm_raw)
                firm_nm = clean_text(firm_nm_raw)
                actor_anchor: tuple[str, str] | None = None
                ev_org = (
                    f"legiscan:legiscan_state_bills@sha256:{lpin.sha256}"
                    f"#{compact_json({'bill_id': bill_id, 'filing_id': first_fid, 'state': st_c})}"
                )
                if cli_nm:
                    actor_anchor = _anchor_org(
                        "slob-client",
                        "state_lobbying_client",
                        "state_lobbying_client",
                        st_c,
                        cli_nm,
                        clean_text(cli_ch_raw) or None,
                        lpin.sha256,
                        ev_org,
                    )
                if actor_anchor is None and firm_nm:
                    actor_anchor = _anchor_org(
                        "slob-firm",
                        "state_lobbying_firm",
                        "state_lobbying_firm",
                        st_c,
                        firm_nm,
                        clean_text(firm_ch_raw) or None,
                        lpin.sha256,
                        ev_org,
                    )
                if actor_anchor is None:
                    continue

                # F8: Guard year bounds (1900..2100) before date construction!
                fallback_from = date(ls_y0, 1, 1) if 1900 <= ls_y0 <= 2100 else as_of
                fallback_through = date(ls_y1, 12, 31) if 1900 <= ls_y1 <= 2100 else fallback_from
                v_from = min_rdate_raw if isinstance(min_rdate_raw, date) else fallback_from
                v_through = max_rdate_raw if isinstance(max_rdate_raw, date) else fallback_through
                v_from, v_through = clamp_date_range(v_from, v_through)

                clean_pos = {
                    clean_text(p).lower()
                    for p in (positions_raw or ())
                    if clean_text(p) and clean_text(p).lower() not in ("", "null", "none")
                }
                bill_tag = f"{ls_bn}({ls_y0}{'S' if int(is_spec_raw) else ''})"
                comm_flag = 1 if bill_id in bill_has_committee_sponsor else 0

                # (1) state_lobbied_bill: lobbying org -> corroborated state legislature (NEVER synthetic bill org!)
                if st_c in base_state_leg:
                    leg_sys = "ocd_organization"
                    leg_id = base_state_leg[st_c]
                    leg_mention: str | None = None
                    leg_basis = "publisher_stated"
                else:
                    leg_sys = "org_mention"
                    leg_label = f"{st_c} State Legislature"
                    leg_id = mention_identifier("state-legislature", normalize_name(leg_label))
                    leg_mention = leg_label
                    leg_basis = "publisher_stated_name_endpoint"

                if actor_anchor != (leg_sys, leg_id):
                    bkey = (actor_anchor[0], actor_anchor[1], leg_sys, leg_id, v_from)
                    bcur = lobbied_bill_pk.get(bkey)
                    if bcur is None:
                        lobbied_bill_pk[bkey] = {
                            "state": st_c,
                            "session_ids": {sess_id},
                            "years": {ls_y0},
                            "bills": {bill_tag},
                            "bill_ids": {bill_id},
                            "positions": set(clean_pos),
                            "comm_sponsored": comm_flag,
                            "leg_mention": leg_mention,
                            "leg_basis": leg_basis,
                            "v_through": v_through,
                            "count": n_filings,
                            "primary_bill": bill_id,
                            "primary_fid": first_fid,
                            "sha256": lpin.sha256,
                        }
                    else:
                        bcur["count"] += n_filings
                        bcur["session_ids"].add(sess_id)
                        bcur["years"].add(ls_y0)
                        bcur["bills"].add(bill_tag)
                        bcur["bill_ids"].add(bill_id)
                        bcur["positions"].update(clean_pos)
                        bcur["comm_sponsored"] = max(bcur["comm_sponsored"], comm_flag)
                        if v_through > bcur["v_through"]:
                            bcur["v_through"] = v_through
                        if bill_id < bcur["primary_bill"]:
                            bcur["primary_bill"] = bill_id
                            bcur["primary_fid"] = first_fid
                            bcur["sha256"] = lpin.sha256

                # (2) lobbied_bill_sponsored_by: lobbying org -> corroborated public elected primary sponsor ONLY!
                for sp_pid in bill_primary_people.get(bill_id, ()):
                    resolved = ls_person_to_base.get(sp_pid)
                    if resolved is None:
                        continue
                    pub_sys, pub_id, _bpid, _ps, _pi = resolved
                    if pub_sys not in ("ocd_person", "bioguide") or not pub_id:
                        continue
                    skey = (actor_anchor[0], actor_anchor[1], pub_sys, pub_id, v_from)
                    scur = sponsored_by_pk.get(skey)
                    if scur is None:
                        sponsored_by_pk[skey] = {
                            "state": st_c,
                            "session_ids": {sess_id},
                            "years": {ls_y0},
                            "bills": {bill_tag},
                            "bill_ids": {bill_id},
                            "positions": set(clean_pos),
                            "v_through": v_through,
                            "count": n_filings,
                            "primary_bill": bill_id,
                            "primary_sp": sp_pid,
                            "sha256": lpin.sha256,
                        }
                    else:
                        scur["count"] += n_filings
                        scur["session_ids"].add(sess_id)
                        scur["years"].add(ls_y0)
                        scur["bills"].add(bill_tag)
                        scur["bill_ids"].add(bill_id)
                        scur["positions"].update(clean_pos)
                        if v_through > scur["v_through"]:
                            scur["v_through"] = v_through
                        if bill_id < scur["primary_bill"]:
                            scur["primary_bill"] = bill_id
                            scur["primary_sp"] = sp_pid
                            scur["sha256"] = lpin.sha256

        # Materialize deduplicated rel_claim rows.
        for (asys, aid, leg_sys, leg_id, v_from), rec in sorted(lobbied_bill_pk.items()):
            bills_s = sorted(rec["bills"])[:8]
            bids_s = sorted(rec["bill_ids"])[:8]
            sids_s = sorted(rec["session_ids"])[:4]
            yrs_s = sorted(rec["years"])
            pos_s = sorted(rec["positions"])[:4]
            ev_loc = (
                f"legiscan:legiscan_state_bills@sha256:{rec['sha256']}"
                f"#{compact_json({'bill_ids': bids_s, 'bills': bills_s, 'filing_id': rec['primary_fid'], 'session_ids': sids_s, 'state': rec['state']})}"
            )
            detail = (
                f"state={rec['state']};session={','.join(map(str, sids_s))};"
                f"year={yrs_s[0]};bills={','.join(bills_s)};"
                f"legiscan_bill_ids={','.join(map(str, bids_s))}"
                + (f";positions={','.join(pos_s)}" if pos_s else "")
                + (";committee_sponsored=1" if rec["comm_sponsored"] else "")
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
                "asserted_by": ASSERTER_LEGISCAN_BILLS,
                "method_version": LEGISCAN_METHOD_VERSION,
                "evidence_locator": ev_loc,
                "assertion_basis": rec["leg_basis"],
                "audience": "publishable",
                "source_sha256": rec["sha256"],
            })

        for (asys, aid, psys, pid, v_from), rec in sorted(sponsored_by_pk.items()):
            bills_s = sorted(rec["bills"])[:8]
            bids_s = sorted(rec["bill_ids"])[:8]
            sids_s = sorted(rec["session_ids"])[:4]
            yrs_s = sorted(rec["years"])
            pos_s = sorted(rec["positions"])[:4]
            ev_loc = (
                f"legiscan:legiscan_state_bills@sha256:{rec['sha256']}"
                f"#{compact_json({'bill_ids': bids_s, 'bills': bills_s, 'primary_sponsor_people_id': rec['primary_sp'], 'session_ids': sids_s, 'state': rec['state']})}"
            )
            detail = (
                f"state={rec['state']};session={','.join(map(str, sids_s))};"
                f"year={yrs_s[0]};bills={','.join(bills_s)};"
                f"legiscan_bill_ids={','.join(map(str, bids_s))}"
                + (f";positions={','.join(pos_s)}" if pos_s else "")
            )
            rel_rows.append({
                "relationship_type": "lobbied_bill_sponsored_by",
                "subject_kind": "organization",
                "subject_system": asys,
                "subject_identifier": aid,
                "subject_mention_text": None,
                "object_kind": "person",
                "object_system": psys,
                "object_identifier": pid,
                "object_mention_text": None,
                "valid_from": v_from,
                "valid_through": rec["v_through"],
                "validity_basis": "filing_period",
                "first_observed_on": v_from,
                "last_observed_on": rec["v_through"],
                "observation_count": rec["count"],
                "role_detail": detail,
                "asserted_by": ASSERTER_LEGISCAN_BILLS,
                "method_version": LEGISCAN_METHOD_VERSION,
                "evidence_locator": ev_loc,
                "assertion_basis": "publisher_stated",
                "audience": "publishable",
                "source_sha256": rec["sha256"],
            })


__all__ = [
    "ALLOWED_LEGISCAN_PINS",
    "ALLOWED_LEGISCAN_PREFIXES",
    "ASSERTER_LEGISCAN_BILLS",
    "LEGISCAN_ACTOR",
    "LEGISCAN_METHOD_VERSION",
    "LegiScanStateBillsConnector",
    "RULING_BILL_AMBIGUOUS",
    "RULING_EXT_ID_COLLISION",
    "RULING_OPENSTATES_CANDIDATE",
    "append_generational_suffix",
    "derive_effective_state",
    "normalize_legiscan_external_id",
    "normalize_state_code",
    "parse_legiscan_bill_number",
    "parse_lobbying_bill_ref",
    "parse_reporting_year_window",
]
