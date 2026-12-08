"""CourtListener + SCDB judicial identity acquisition & landing bundle builder (Wave 2, ss-szz0).

Acquires and verifies seven pinned upstream Parquet files from ``https://data.spicygov.ai/``
(FJC Judicial Careers, CourtListener Reference, and SCDB Supreme Court Justice Votes) and builds
deterministic, audit-verified judicial bridge and candidate tables:

1. **CourtListener -> FJC Article III Deterministic E1 Bridge** (``courtlistener-fjc-bridge@2026-12-03``):
   - Excludes CourtListener alias rows (``is_alias_of_id IS NOT NULL AND trim(is_alias_of_id) <> ''``).
   - Never reads or parses ``court_people_positions.appointer_id`` (a ``position_id``, never a ``person_id``).
   - Bridges ``court_people.fjc_id`` -> ``fjc_judges.jid_raw`` (defensively checking ``fjc_judges.nid``
     only when ``jid_raw`` has no match) -> canonical ``fjc`` entity ``nid``.
   - Validates every ``courtlistener_person`` identifier via ``refspec.spicyentities.CourtListenerPersonIdKey``.
   - Routes unmatched ``fjc_id`` rows (e.g. ``person_id='9692'``, ``fjc_id='9288'``) to ``held_candidates``
     under ``upstream-hold``.

2. **SCDB Supreme Court Deterministic E1 Bridge** (``scdb-scotus-bridge@2026-12-03``):
   - Strictly filters ``WHERE justice > 0`` (excludes sentinel ``justice = -99`` on legacy rows).
   - Strictly filters ``fjc_courts.court_name_raw = 'Supreme Court of the United States'`` (exact equality,
     never ``LIKE '%supreme%'``) and excludes ``clerk`` and ``NULL`` positions on CourtListener ``scotus``.
   - Deterministically maps all positive SCDB justice IDs onto FJC SCOTUS justices and validates every
     ``scdb_justice`` identifier via ``refspec.spicyentities.ScdbJusticeIdKey``.
   - Enforces ``once_per_entity`` on Charles Evans Hughes (``fjc='1382496'``):
     * ``scdb_justice='63'`` (``CEHughes1``, Associate Justice): ``valid_from=1910-10-10``, ``valid_through=1916-06-10``.
     * ``scdb_justice='75'`` (``CEHughes2``, Chief Justice): ``valid_from=1930-02-24``, ``valid_through=None``.

3. **Non-Article-III Federal Judges** (``courtlistener-non-a3@2026-12-03``):
   - Strictly non-alias, excluded from FJC-bridged rows, and excluded from un-FJC-tagged ``F``/``FD``
     Article III judges (``position_type IN ('jud', 'c-jud', 'ret-senior-jud', 'jus', 'ret-jus', 'c-jus', 'ass-jus')``).
   - Strictly allowlists federal non-Article-III judicial roles: Magistrate Judges (``FD``/``F``),
     Bankruptcy Judges (``FB``/``FBP``), Federal Special Courts (``FS``, excluding ``olc`` and ``fisc``),
     Military Appeals (``MA``), and exact-agency federal ALJs (``ad-law-jud`` with blank ``court_id`` and
     ``organization_name`` in ``FEDERAL_ALJ_AGENCIES``).
   - Applies BOTH:
     * the FJC-elevation anti-duplication guard (``spicy_docs_persons`` normalized name + plausible
       birth/service era against ``fjc_judges``, plus spine-wide ``existing_spine_people`` checking all
       existing ``fjc`` + ``bioguide`` spine people at landing time), and
     * the intra-CourtListener same-court duplicate guard (holding all members of colliding un-aliased
       same-court duplicate pairs in ``held_candidates`` under ``owner-cl-elevated-judge-held``),
     without suppressing 18th/19th-century historical namesakes.
   - Normalizes numeric suffixes (e.g. ``'3' -> 'III'``, ``'2' -> 'II'``) via
     ``spicy_docs_persons.normalize_structured_person_name``.
   - **Daniel Anderl Judicial Security Wall**: projects and emits ONLY official judicial identity
     (``courtlistener_person``, ``canonical_name``, 4-digit ``birth_year``, official ``min_start_year``,
     official federal ``qualifying_courts``, ``primary_role``, ``audience='publishable'``,
     ``audience_ruling='owner-federal-judicial-records@2026-12-08'``); zero personal, residential,
     financial, full-DOB, religion, or location fields are ever read or emitted.

Nothing in this module performs network or filesystem I/O at import time.
"""

from __future__ import annotations

import argparse
import io
import json
import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from refspec.spicyentities import CourtListenerPersonIdKey, KeyErrorDiagnostic, ScdbJusticeIdKey
from spicy_docs_persons import (
    given_names_compatible,
    middle_names_conflict,
    normalize_person_name,
    normalize_structured_person_name,
    suffixes_conflict,
)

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
from spicyentities.rulings import FEDERAL_JUDICIAL_RECORDS

DATA_BASE_URL = "https://data.spicygov.ai/"
BUNDLE_NAME = "CL-SCDB"
TICKET_ID = "ss-szz0"
ACTOR = "reconciler:ss-szz0"

CL_FJC_METHOD = "courtlistener-fjc-bridge@2026-12-03"
SCDB_SCOTUS_METHOD = "scdb-scotus-bridge@2026-12-03"
CL_NON_A3_METHOD = "courtlistener-non-a3@2026-12-03"

NON_A3_PRIMARY_ROLE = "non_article_iii_judge"
PUBLIC_AUDIENCE = "publishable"
INTERNAL_AUDIENCE = "internal_evidence_only"
JUDICIAL_AUDIENCE_RULING = FEDERAL_JUDICIAL_RECORDS

ELEVATED_HOLD_CATEGORY = "cl-elevated-judge-held"
ELEVATED_HOLD_RULING = "owner-cl-elevated-judge-held"
UPSTREAM_HOLD_CATEGORY = "upstream-hold"
GRAMMAR_MISFIT_CATEGORY = "grammar-misfit"
IDENTIFIER_CONFLICT_CATEGORY = "identifier-conflict"

SCOTUS_FJC_COURT_NAME = "Supreme Court of the United States"

# Exact federal agency allowlist for CourtListener `ad-law-jud` positions with blank `court_id`.
# Excludes all state/municipal ALJs (TX, NY, CA, etc.).
FEDERAL_ALJ_AGENCIES: frozenset[str] = frozenset({
    "Social Security Administration",
    "Office of the Solicitor, United States Department of Labor",
    "U.S. Equal Employment Opportunity Commission",
})

# Non-Article-III judicial position allowlist on CourtListener `(jurisdiction, position_type)`.
NON_A3_MAGISTRATE_JURISDICTIONS: frozenset[str] = frozenset({"FD", "F"})
NON_A3_MAGISTRATE_TYPES: frozenset[str] = frozenset({"mag", "c-mag"})

NON_A3_BANKRUPTCY_JURISDICTIONS: frozenset[str] = frozenset({"FB", "FBP"})
NON_A3_BANKRUPTCY_TYPES: frozenset[str] = frozenset({"jud", "c-jud", "ret-senior-jud", "act-jud"})

NON_A3_SPECIAL_JURISDICTIONS: frozenset[str] = frozenset({"FS"})
NON_A3_SPECIAL_EXCLUDED_COURTS: frozenset[str] = frozenset({"olc", "fisc"})
NON_A3_SPECIAL_TYPES: frozenset[str] = frozenset({
    "jud",
    "c-jud",
    "ret-senior-jud",
    "spec-tr-jud",
    "c-spec-tr-jud",
})

NON_A3_MILITARY_JURISDICTIONS: frozenset[str] = frozenset({"MA"})
NON_A3_MILITARY_TYPES: frozenset[str] = frozenset({"jud", "c-jud", "ret-senior-jud"})

# Un-FJC-tagged Article III positions to exclude strictly from non-A3 minting.
ARTICLE_III_JURISDICTIONS: frozenset[str] = frozenset({"F", "FD"})
ARTICLE_III_POSITION_TYPES: frozenset[str] = frozenset({
    "jud",
    "c-jud",
    "ret-senior-jud",
    "jus",
    "ret-jus",
    "c-jus",
    "ass-jus",
})

# Non-consecutive SCDB justice tenures: end-date the historical tenure so at most one SCDB ID
# is current at `as_of` and `guard:merge-gives-two-once-per-entity-values` passes with 0 violations.
# Keyed by `(fjc_nid, scdb_justice_id) -> (valid_from, valid_through)`.
NON_CONSECUTIVE_SCDB_TENURES: Mapping[tuple[str, str], tuple[date, date | None]] = {
    # Charles Evans Hughes (FJC 1382496): Associate Justice 1910-10-10..1916-06-10 (end-dated),
    # then Chief Justice 1930-02-24..None (current).
    ("1382496", "63"): (date(1910, 10, 10), date(1916, 6, 10)),
    ("1382496", "75"): (date(1930, 2, 24), None),
    # Defensive rule for John Rutledge (FJC 1387271) if SCDB ever emits JRutledge1 (2) beside JRutledge2 (9).
    ("1387271", "2"): (date(1789, 9, 26), date(1791, 3, 5)),
    ("1387271", "9"): (date(1795, 8, 12), None),
}

# Canonical display rendering for normalized generational suffixes from `spicy_docs_persons`.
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

CL_SCDB_PIN_KEYS: Mapping[str, str] = {
    "receipts": "cl-scdb-receipts",
    "cl_fjc_bridge": "cl-scdb-fjc-bridge",
    "scdb_scotus_bridge": "cl-scdb-scotus-bridge",
    "non_a3_people": "cl-scdb-non-a3-people",
    "held_candidates": "cl-scdb-held",
}

OUTPUT_FILENAMES: Mapping[str, str] = {
    "cl_fjc_bridge": "cl_fjc_bridge.parquet",
    "scdb_scotus_bridge": "scdb_scotus_bridge.parquet",
    "non_a3_people": "non_a3_people.parquet",
    "held_candidates": "held_candidates.parquet",
}


@dataclass(frozen=True, slots=True)
class UpstreamPin:
    """One digest-pinned upstream Parquet table from ``https://data.spicygov.ai/``."""

    filename: str
    family: str
    rel_url: str
    sha256: str
    byte_size: int
    expected_rows: int

    @property
    def url(self) -> str:
        return f"{DATA_BASE_URL}{self.rel_url}"


PINNED_UPSTREAM_FILES: tuple[UpstreamPin, ...] = (
    UpstreamPin(
        filename="fjc_judges.parquet",
        family="fjc-judicial-careers",
        rel_url="generations/fjc-judicial-careers/688feb4b20d744f41c57fbdc6c2b537099192a3d6fada3d518c850b21dc698e6/fjc_judges.parquet",
        sha256="4daa10d2d84b416cd46e454d8cbf61e3dbd499d1419fb16e5edc7e6e589feda4",
        byte_size=1_942_066,
        expected_rows=4_077,
    ),
    UpstreamPin(
        filename="fjc_appointments.parquet",
        family="fjc-judicial-careers",
        rel_url="generations/fjc-judicial-careers/688feb4b20d744f41c57fbdc6c2b537099192a3d6fada3d518c850b21dc698e6/fjc_appointments.parquet",
        sha256="17830f7c2d67b1cc5c83eec114031f89b2f3c66a4373f04fae1e6d16b88615dd",
        byte_size=953_344,
        expected_rows=4_777,
    ),
    UpstreamPin(
        filename="fjc_courts.parquet",
        family="fjc-judicial-careers",
        rel_url="generations/fjc-judicial-careers/688feb4b20d744f41c57fbdc6c2b537099192a3d6fada3d518c850b21dc698e6/fjc_courts.parquet",
        sha256="5d895535fe155095abcffb35b2986c490114806036f630a5170e40aed283c359",
        byte_size=15_412,
        expected_rows=159,
    ),
    UpstreamPin(
        filename="court_people.parquet",
        family="courtlistener-reference",
        rel_url="generations/courtlistener-reference/783c90b9f02f9a6ed68fa78e967921f9b730ff1af8956456ca74001181e9083d/court_people.parquet",
        sha256="87f47d54753ffc5b94e7ccfe7f057ae6c69f655b1dc85c287e23f0d7f06b3071",
        byte_size=722_190,
        expected_rows=16_191,
    ),
    UpstreamPin(
        filename="court_people_positions.parquet",
        family="courtlistener-reference",
        rel_url="generations/courtlistener-reference/783c90b9f02f9a6ed68fa78e967921f9b730ff1af8956456ca74001181e9083d/court_people_positions.parquet",
        sha256="93733156033cd82c0ddc842f8b1bdf659b358c87502cc3aa13f6d8b32bf21c30",
        byte_size=1_573_081,
        expected_rows=51_291,
    ),
    UpstreamPin(
        filename="court_courts.parquet",
        family="courtlistener-reference",
        rel_url="generations/courtlistener-reference/783c90b9f02f9a6ed68fa78e967921f9b730ff1af8956456ca74001181e9083d/court_courts.parquet",
        sha256="5bdc36b78700c8a09bfb701fbe74dd67e23b090f970a1dbc23606279f2dbd240",
        byte_size=166_640,
        expected_rows=3_361,
    ),
    UpstreamPin(
        filename="scdb_justice_votes.parquet",
        family="scdb-supreme-court",
        rel_url="generations/scdb-supreme-court/4929a2e245b58dc67f940472229f0d6360738af731d742c6c527887587b23c0c/scdb_justice_votes.parquet",
        sha256="d1c3a96e98248f97dfabec3e69e169383e382c91efca1faa2eb6f85017e8012a",
        byte_size=2_465_876,
        expected_rows=256_469,
    ),
)

# Explicit Arrow schemas for deterministic Parquet output & consumer validation.
CL_FJC_BRIDGE_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("fjc_nid", pa.string(), nullable=False),
    pa.field("fjc_jid_raw", pa.string(), nullable=False),
    pa.field("courtlistener_person_id", pa.string(), nullable=False),
    pa.field("matched_via", pa.string(), nullable=False),
    pa.field("left_source_system", pa.string(), nullable=False),
    pa.field("left_source_identifier", pa.string(), nullable=False),
    pa.field("right_source_system", pa.string(), nullable=False),
    pa.field("right_source_identifier", pa.string(), nullable=False),
    pa.field("judgement", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("valid_from", pa.date32(), nullable=True),
    pa.field("valid_through", pa.date32(), nullable=True),
    pa.field("rationale", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
    pa.field("audience_ruling", pa.string(), nullable=False),
    pa.field("source_dump_date", pa.string(), nullable=True),
])

SCDB_SCOTUS_BRIDGE_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("fjc_nid", pa.string(), nullable=False),
    pa.field("scdb_justice_id", pa.string(), nullable=False),
    pa.field("scdb_justice_name", pa.string(), nullable=False),
    pa.field("courtlistener_person_id", pa.string(), nullable=True),
    pa.field("left_source_system", pa.string(), nullable=False),
    pa.field("left_source_identifier", pa.string(), nullable=False),
    pa.field("right_source_system", pa.string(), nullable=False),
    pa.field("right_source_identifier", pa.string(), nullable=False),
    pa.field("judgement", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("valid_from", pa.date32(), nullable=True),
    pa.field("valid_through", pa.date32(), nullable=True),
    pa.field("min_term", pa.int64(), nullable=False),
    pa.field("max_term", pa.int64(), nullable=False),
    pa.field("vote_count", pa.int64(), nullable=False),
    pa.field("rationale", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
    pa.field("audience_ruling", pa.string(), nullable=False),
])

# Daniel Anderl Judicial Security Wall: ONLY official judicial identity columns.
NON_A3_PEOPLE_SCHEMA: pa.Schema = pa.schema([
    pa.field("anchor_system", pa.string(), nullable=False),
    pa.field("anchor_identifier", pa.string(), nullable=False),
    pa.field("source_identifier_raw", pa.string(), nullable=False),
    pa.field("canonical_name", pa.string(), nullable=False),
    pa.field("normalized_person_key", pa.string(), nullable=False),
    pa.field("birth_year", pa.int64(), nullable=True),
    pa.field("min_start_year", pa.int64(), nullable=True),
    pa.field("qualifying_courts", pa.string(), nullable=False),
    pa.field("primary_role", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
    pa.field("audience_ruling", pa.string(), nullable=False),
    pa.field("judicial_bucket", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
])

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


@dataclass(frozen=True, slots=True)
class CourtListenerScdbBundle:
    """Verified CL-SCDB acquisition bundle loaded from ``Pins`` or a local bundle directory."""

    cl_fjc_bridge: pa.Table
    scdb_scotus_bridge: pa.Table
    non_a3_people: pa.Table
    held_candidates: pa.Table
    sources: frozenset[str]
    source_sha_by_table: Mapping[str, str]
    source_name_by_table: Mapping[str, str]
    fetched_at: datetime


@dataclass(slots=True)
class CourtListenerScdbLanding:
    """Integrator-ready records for ``landing.py`` and ``_seed_data.py`` (``BulkRows``).

    - ``fjc_cl_identifiers`` / ``fjc_cl_judgements``: deterministic E1 bridges attaching
      ``courtlistener_person`` onto existing ``fjc`` entities. Each identifier dict carries
      ``target_system='fjc'`` and ``target_identifier=fjc_nid``; Integrator 2 MUST resolve the
      live entity anchor via ``idx.entity_of("person", (row["target_system"], row["target_identifier"]))``
      because former Members of Congress who became judges are anchored on ``bioguide`` rather than ``fjc``.
    - ``fjc_scdb_identifiers`` / ``fjc_scdb_judgements``: deterministic E1 bridges attaching
      ``scdb_justice`` onto existing ``fjc`` SCOTUS entities (with Hughes ``63`` end-dated
      ``1910-10-10``..``1916-06-10`` and ``75`` current ``1930-02-24``..``None``). Resolve live
      entity anchor via ``idx.entity_of("person", (row["target_system"], row["target_identifier"]))``.
    - ``non_a3_candidates``: ``BulkRows``-ready PyArrow table of ``non_article_iii_judge`` candidates
      for ``landing_people.land_people_bulk``.
    - ``non_a3_people_landing``: materialized ``PeopleLanding`` produced via
      ``landing_people.land_people_bulk``.
    - ``bridge_claims`` & ``non_a3_claims``: ``source/bundle-identifier-claims`` rows covering every
      bridged and minted identifier.
    - ``held_queue`` & ``held_decided``: ``linked/review-queue`` rows strictly for ``bundle.held_candidates``
      plus spine-overlap holds (NOT duplicating ``non_a3_people_landing.queue``), together with
      explicit rulings (``owner-cl-elevated-judge-held``).
    """

    fjc_cl_identifiers: list[dict[str, Any]] = field(default_factory=list)
    fjc_cl_judgements: list[dict[str, Any]] = field(default_factory=list)
    fjc_scdb_identifiers: list[dict[str, Any]] = field(default_factory=list)
    fjc_scdb_judgements: list[dict[str, Any]] = field(default_factory=list)
    non_a3_candidates: pa.Table = field(default_factory=lambda: _empty_table(NON_A3_PEOPLE_SCHEMA))
    non_a3_people_landing: PeopleLanding = field(default_factory=empty_people_landing)
    bridge_claims: list[dict[str, Any]] = field(default_factory=list)
    non_a3_claims: pa.Table = field(default_factory=lambda: _empty_table(BUNDLE_CLAIMS_SCHEMA))
    held_queue: list[dict[str, Any]] = field(default_factory=list)
    held_decided: dict[str, str] = field(default_factory=dict)
    sources: frozenset[str] = frozenset()
    stats: Counter[str] = field(default_factory=Counter)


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


def _sql_in_set(values: Iterable[str]) -> str:
    return ", ".join(_sql_literal(v) for v in sorted(values))


def _clean_str(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _alpha_only(value: str | None) -> str:
    return re.sub(r"[^A-Za-z]", "", value or "")


def _edit_distance_bounded(a: str, b: str, max_dist: int = 2) -> int:
    """Compute Levenshtein edit distance between ``a`` and ``b``; returns ``max_dist + 1`` when exceeding bound."""
    if abs(len(a) - len(b)) > max_dist:
        return max_dist + 1
    if a == b:
        return 0
    prev = list(range(len(b) + 1))
    for i, ch_a in enumerate(a, 1):
        curr = [i] + [0] * len(b)
        row_min = i
        for j, ch_b in enumerate(b, 1):
            cost = 0 if ch_a == ch_b else 1
            val = min(prev[j] + 1, curr[j - 1] + 1, prev[j - 1] + cost)
            curr[j] = val
            if val < row_min:
                row_min = val
        if row_min > max_dist:
            return max_dist + 1
        prev = curr
    return prev[-1]


def _extract_year(raw: str | None) -> int | None:
    text = _clean_str(raw)
    if not text:
        return None
    match = re.match(r"^([12][0-9]{3})(?:$|[-/])", text)
    if match is None:
        return None
    year = int(match.group(1))
    return year if 1650 <= year <= 2030 else None


def _parse_iso_timestamp(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00")).astimezone(UTC)


def _validate_cl_person_id(raw: str) -> tuple[str | None, str | None]:
    """Validate a CourtListener ``person_id`` via ``refspec.spicyentities.CourtListenerPersonIdKey``."""
    try:
        return CourtListenerPersonIdKey.parse(raw).canonical_id, None
    except KeyErrorDiagnostic as exc:
        return None, str(exc)


def _validate_scdb_justice_id(raw: str) -> tuple[str | None, str | None]:
    """Validate an SCDB ``justice`` ID via ``refspec.spicyentities.ScdbJusticeIdKey``."""
    try:
        return ScdbJusticeIdKey.parse(raw).canonical_id, None
    except KeyErrorDiagnostic as exc:
        return None, str(exc)


def format_judicial_canonical_name(
    *,
    first_name: str | None,
    middle_name: str | None,
    last_name: str | None,
    suffix: str | None,
) -> tuple[str, str]:
    """Return ``(canonical_name, normalized_person_key)`` for a structured CourtListener judge name.

    Normalizes numeric and lowercase CourtListener suffixes (``'3' -> 'III'``, ``'2' -> 'II'``,
    ``'4' -> 'IV'``, ``'jr' -> 'Jr.'``, ``'sr' -> 'Sr.'``) via ``spicy_docs_persons.normalize_structured_person_name``,
    and checks the trailing word of ``last_name`` so suffixes already embedded in ``last_name``
    (e.g. ``last_name='Smith Jr.'``, ``suffix='jr'``) are never duplicated.
    """
    norm = normalize_structured_person_name(
        first_name=first_name,
        middle_name=middle_name,
        last_name=last_name,
        suffix=suffix,
    )
    parts = [part for part in (_clean_str(first_name), _clean_str(middle_name), _clean_str(last_name)) if part]
    raw_suffix = _clean_str(suffix)
    if raw_suffix:
        display_suffix = _SUFFIX_DISPLAY.get(norm.suffix, raw_suffix)
        tail_tokens = parts[-1].split() if parts else []
        last_token = tail_tokens[-1].rstrip(".,").casefold() if tail_tokens else ""
        if display_suffix and last_token != display_suffix.rstrip(".").casefold():
            parts.append(display_suffix)
    canonical = " ".join(" ".join(parts).split())
    return canonical, norm.name_key or ""


def _middle_compatible_for_elevation(cl_middle: str, fjc_middle: str) -> bool:
    """Return True when two normalized middle-name strings are compatible for FJC-elevation detection.

    Uses ``spicy_docs_persons.middle_names_conflict`` and also recognizes a single-letter initial
    matching any hyphen- or space-separated component of a compound middle name (e.g. ``Y.`` vs
    ``Nin-Yuen`` for Judge Nina Nin-Yuen Wang).
    """
    if not middle_names_conflict(cl_middle, fjc_middle):
        return True
    cl_parts = [part for part in re.split(r"[\s-]+", cl_middle) if part]
    fjc_parts = [part for part in re.split(r"[\s-]+", fjc_middle) if part]
    if len(cl_parts) == 1 and len(cl_parts[0]) == 1 and any(fp.startswith(cl_parts[0]) for fp in fjc_parts):
        return True
    if len(fjc_parts) == 1 and len(fjc_parts[0]) == 1 and any(cp.startswith(fjc_parts[0]) for cp in cl_parts):
        return True
    return False


def _era_plausible_for_elevation(
    *,
    cl_birth_year: int | None,
    cl_start_year: int | None,
    fjc_birth_year: int | None,
    fjc_death_year: int | None,
    fjc_appt_year: int | None,
    max_service_age: int = 95,
) -> tuple[bool, str]:
    """Check whether a CourtListener non-A3 candidate and an existing spine/FJC person inhabit a plausible era.

    Avoids false suppression of 18th/19th-century namesakes (e.g. 1790 James Hawkins Peck or
    1774 John Boyle) while reliably flagging modern elevated magistrates, bankruptcy judges,
    special-court judges, and former Members of Congress.
    """
    if cl_birth_year is not None and fjc_birth_year is not None:
        ok = abs(cl_birth_year - fjc_birth_year) <= 5
        return ok, f"birth_year({cl_birth_year}~{fjc_birth_year})"
    if cl_start_year is not None and fjc_birth_year is not None:
        lo = fjc_birth_year + 22
        hi = fjc_death_year if fjc_death_year is not None else fjc_birth_year + max_service_age
        ok = lo <= cl_start_year <= hi
        return ok, f"service_start({cl_start_year} in [{lo},{hi}])"
    if cl_start_year is not None and fjc_appt_year is not None:
        ok = abs(cl_start_year - fjc_appt_year) <= 35
        return ok, f"appointment_era({cl_start_year}~{fjc_appt_year})"
    if cl_birth_year is None and cl_start_year is None:
        ok = (fjc_birth_year is not None and fjc_birth_year >= 1915) or (
            fjc_appt_year is not None and fjc_appt_year >= 1960
        )
        return ok, f"undated_cl_modern(birth={fjc_birth_year},appt={fjc_appt_year})"
    return False, "insufficient_era_overlap"


def fetch_pinned_parquets(
    raw_dir: Path,
    *,
    pins: Sequence[UpstreamPin] = PINNED_UPSTREAM_FILES,
    user_agent: str = USER_AGENT,
    force: bool = False,
) -> list[dict[str, Any]]:
    """Download and SHA-256-verify every pinned upstream Parquet into ``raw_dir``.

    Reuses already-cached files when their byte length and SHA-256 match the pin exactly
    unless ``force=True``. Refuses any non-200 HTTP response or digest/size mismatch.
    """
    raw_dir.mkdir(parents=True, exist_ok=True)
    receipts: list[dict[str, Any]] = []
    for pin in pins:
        target = raw_dir / pin.filename
        if not force and target.is_file():
            existing_size = target.stat().st_size
            existing_sha = sha256_file(target)
            if existing_size == pin.byte_size and existing_sha == pin.sha256:
                receipts.append({
                    "path": f"raw/{pin.filename}",
                    "family": pin.family,
                    "url": pin.url,
                    "sha256": existing_sha,
                    "bytes": existing_size,
                    "fetched_at": utc_now_iso(),
                    "user_agent": user_agent,
                    "cache_hit": True,
                })
                continue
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
        receipts.append({
            "path": f"raw/{pin.filename}",
            "family": pin.family,
            "url": pin.url,
            "sha256": got_sha,
            "bytes": len(body),
            "fetched_at": utc_now_iso(),
            "user_agent": user_agent,
            "cache_hit": False,
        })
    return receipts


def verify_raw_pins(raw_dir: Path, *, pins: Sequence[UpstreamPin] = PINNED_UPSTREAM_FILES) -> None:
    """Verify every pinned upstream Parquet in ``raw_dir`` against its pinned byte size and SHA-256."""
    errors: list[str] = []
    for pin in pins:
        target = raw_dir / pin.filename
        if not target.is_file():
            errors.append(f"missing {pin.filename}")
            continue
        size = target.stat().st_size
        digest = sha256_file(target)
        if size != pin.byte_size:
            errors.append(f"{pin.filename}: size {size} != expected {pin.byte_size}")
        elif digest != pin.sha256:
            errors.append(f"{pin.filename}: sha256 {digest} != expected {pin.sha256}")
    if errors:
        raise ValueError("Pinned upstream Parquet verification failed: " + "; ".join(errors))


def _register_safe_views(con: duckdb.DuckDBPyConnection, raw_dir: Path) -> None:
    """Register strictly column-projected views over the seven upstream Parquet tables.

    Structural guarantees:
    - ``court_people_positions`` NEVER selects ``appointer_id`` (or ``location_*``, ``school_id``, ``supervisor_id``).
    - ``court_people`` NEVER selects Daniel Anderl sensitive fields (``dob_city``, ``dob_state``,
      ``dob_country``, ``dod_*``, ``religion``, ``ftm_*``, ``gender``, ``has_photo``).
    """
    required = (
        "fjc_judges.parquet",
        "fjc_appointments.parquet",
        "fjc_courts.parquet",
        "court_people.parquet",
        "court_people_positions.parquet",
        "court_courts.parquet",
        "scdb_justice_votes.parquet",
    )
    missing = [name for name in required if not (raw_dir / name).is_file()]
    if missing:
        raise FileNotFoundError(f"Missing required raw Parquet file(s) in {raw_dir}: {', '.join(missing)}")

    con.execute(f"""
CREATE VIEW fjc_judges AS
SELECT
  CAST(nid AS VARCHAR) AS nid,
  CAST(jid_raw AS VARCHAR) AS jid_raw,
  CAST(first_name AS VARCHAR) AS first_name,
  CAST(middle_name_raw AS VARCHAR) AS middle_name_raw,
  CAST(last_name AS VARCHAR) AS last_name,
  CAST(suffix_raw AS VARCHAR) AS suffix_raw,
  CAST(birth_year_raw AS VARCHAR) AS birth_year_raw,
  CAST(death_year_raw AS VARCHAR) AS death_year_raw
FROM read_parquet({_sql_literal(str(raw_dir / "fjc_judges.parquet"))})
""")
    con.execute(f"""
CREATE VIEW fjc_appointments AS
SELECT
  CAST(nid AS VARCHAR) AS nid,
  CAST(service_ordinal AS INTEGER) AS service_ordinal,
  CAST(court_label_id AS VARCHAR) AS court_label_id,
  CAST(appointment_title_raw AS VARCHAR) AS appointment_title_raw,
  CAST(recess_appointment_date AS DATE) AS recess_appointment_date,
  CAST(commission_date AS DATE) AS commission_date
FROM read_parquet({_sql_literal(str(raw_dir / "fjc_appointments.parquet"))})
""")
    con.execute(f"""
CREATE VIEW fjc_courts AS
SELECT
  CAST(court_label_id AS VARCHAR) AS court_label_id,
  CAST(court_name_raw AS VARCHAR) AS court_name_raw
FROM read_parquet({_sql_literal(str(raw_dir / "fjc_courts.parquet"))})
""")
    con.execute(f"""
CREATE VIEW court_people AS
SELECT
  CAST(person_id AS VARCHAR) AS person_id,
  CAST(fjc_id AS VARCHAR) AS fjc_id,
  CAST(name_first AS VARCHAR) AS name_first,
  CAST(name_middle AS VARCHAR) AS name_middle,
  CAST(name_last AS VARCHAR) AS name_last,
  CAST(name_suffix AS VARCHAR) AS name_suffix,
  CAST(date_dob AS VARCHAR) AS date_dob,
  CAST(is_alias_of_id AS VARCHAR) AS is_alias_of_id,
  CAST(dump_date AS VARCHAR) AS dump_date
FROM read_parquet({_sql_literal(str(raw_dir / "court_people.parquet"))})
""")
    # NEVER select `appointer_id` (it is a position_id, not a person_id) or personal location fields.
    con.execute(f"""
CREATE VIEW court_people_positions AS
SELECT
  CAST(position_id AS VARCHAR) AS position_id,
  CAST(person_id AS VARCHAR) AS person_id,
  CAST(court_id AS VARCHAR) AS court_id,
  CAST(position_type AS VARCHAR) AS position_type,
  CAST(organization_name AS VARCHAR) AS organization_name,
  CAST(date_start AS VARCHAR) AS date_start,
  CAST(date_termination AS VARCHAR) AS date_termination
FROM read_parquet({_sql_literal(str(raw_dir / "court_people_positions.parquet"))})
""")
    con.execute(f"""
CREATE VIEW court_courts AS
SELECT
  CAST(court_id AS VARCHAR) AS court_id,
  CAST(jurisdiction AS VARCHAR) AS jurisdiction,
  CAST(full_name AS VARCHAR) AS full_name
FROM read_parquet({_sql_literal(str(raw_dir / "court_courts.parquet"))})
""")
    con.execute(f"""
CREATE VIEW scdb_justice_votes AS
SELECT
  CAST(justice AS BIGINT) AS justice,
  CAST(justice_name AS VARCHAR) AS justice_name,
  CAST(term AS BIGINT) AS term,
  CAST(date_decision AS DATE) AS date_decision
FROM read_parquet({_sql_literal(str(raw_dir / "scdb_justice_votes.parquet"))})
""")


def _build_cl_fjc_bridge(
    con: duckdb.DuckDBPyConnection,
    stats: Counter[str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], set[str], dict[str, str]]:
    """Build deterministic E1 CourtListener -> FJC Article III bridge rows and held rows.

    Returns ``(bridge_rows, held_rows, excluded_cl_person_ids, cl_person_by_fjc_nid)``.
    """
    alias_count = int(
        con.execute(
            "SELECT COUNT(*) FROM court_people WHERE is_alias_of_id IS NOT NULL AND trim(is_alias_of_id) <> ''"
        ).fetchone()[0]
    )
    stats["cl_alias_rows_excluded"] = alias_count

    fjc_by_jid: dict[str, list[tuple[str, str]]] = defaultdict(list)
    fjc_by_nid: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for nid, jid_raw in con.execute("SELECT trim(nid), trim(COALESCE(jid_raw, '')) FROM fjc_judges").fetchall():
        if jid_raw:
            fjc_by_jid[jid_raw].append((nid, jid_raw))
        if nid:
            fjc_by_nid[nid].append((nid, jid_raw))

    fjc_pattern = re.compile(system_pattern("fjc") or r"^[0-9]{4,10}$")

    raw_candidates = con.execute("""
SELECT
  trim(COALESCE(cp.person_id, '')) AS person_id,
  trim(cp.fjc_id) AS fjc_id,
  trim(COALESCE(cp.name_first, '')) AS name_first,
  trim(COALESCE(cp.name_last, '')) AS name_last,
  NULLIF(trim(COALESCE(cp.dump_date, '')), '') AS dump_date,
  (SELECT COUNT(*) FROM court_people_positions pos WHERE trim(pos.person_id) = trim(cp.person_id)) AS pos_count
FROM court_people cp
WHERE (cp.is_alias_of_id IS NULL OR trim(cp.is_alias_of_id) = '')
  AND cp.fjc_id IS NOT NULL AND trim(cp.fjc_id) <> ''
ORDER BY TRY_CAST(trim(cp.person_id) AS BIGINT) NULLS LAST, trim(COALESCE(cp.person_id, ''))
""").fetchall()
    stats["cl_non_alias_with_fjc_id"] = len(raw_candidates)

    held_rows: list[dict[str, Any]] = []
    excluded_cl_ids: set[str] = set()
    provisional: list[tuple[str, str, str, str, str, str | None]] = []
    nids_seen: dict[str, list[str]] = defaultdict(list)

    for raw_pid, raw_fjc_id, first_name, last_name, dump_date, pos_count in raw_candidates:
        if raw_pid:
            excluded_cl_ids.add(raw_pid)
        cl_id, cl_err = _validate_cl_person_id(raw_pid)
        if cl_id is None:
            stats["cl_fjc_grammar_misfits"] += 1
            safe_pid = raw_pid or "<null>"
            held_rows.append({
                "entity_kind": "person",
                "category": GRAMMAR_MISFIT_CATEGORY,
                "ruling": None,
                "reason": f"courtlistener_person value fails RefSpec CourtListenerPersonIdKey grammar: {cl_err}",
                "left_source_system": "courtlistener_person",
                "left_source_identifier": safe_pid,
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "identifier",
                "evidence_grade": None,
                "method_version": CL_FJC_METHOD,
                "locator": f"court_people.parquet#person_id={safe_pid}&fjc_id={raw_fjc_id}",
                "detail": f"raw person_id={raw_pid!r}, fjc_id={raw_fjc_id!r}",
            })
            continue

        jid_matches = fjc_by_jid.get(raw_fjc_id, [])
        nid_matches = [] if jid_matches else fjc_by_nid.get(raw_fjc_id, [])
        if len(jid_matches) == 1:
            matched_nid, matched_jid = jid_matches[0]
            matched_via = "jid_raw"
        elif not jid_matches and len(nid_matches) == 1:
            matched_nid, matched_jid = nid_matches[0]
            matched_via = "nid"
        elif len(jid_matches) > 1 or len(nid_matches) > 1:
            stats["cl_fjc_ambiguous_holds"] += 1
            held_rows.append({
                "entity_kind": "person",
                "category": IDENTIFIER_CONFLICT_CATEGORY,
                "ruling": None,
                "reason": "court_people.fjc_id matched multiple fjc_judges rows",
                "left_source_system": "courtlistener_person",
                "left_source_identifier": cl_id,
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "identifier",
                "evidence_grade": None,
                "method_version": CL_FJC_METHOD,
                "locator": f"court_people.parquet#person_id={cl_id}&fjc_id={raw_fjc_id}",
                "detail": f"fjc_id={raw_fjc_id!r} matched {len(jid_matches) or len(nid_matches)} FJC rows",
            })
            continue
        else:
            stats["cl_fjc_unmatched_holds"] += 1
            display = " ".join(p for p in (first_name, last_name) if p) or "<unnamed>"
            held_rows.append({
                "entity_kind": "person",
                "category": UPSTREAM_HOLD_CATEGORY,
                "ruling": None,
                "reason": (
                    "court_people.fjc_id does not match any fjc_judges.jid_raw or fjc_judges.nid; "
                    "held without guessing"
                ),
                "left_source_system": "courtlistener_person",
                "left_source_identifier": cl_id,
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "identifier",
                "evidence_grade": None,
                "method_version": CL_FJC_METHOD,
                "locator": f"court_people.parquet#person_id={cl_id}&fjc_id={raw_fjc_id}",
                "detail": f"{display}: court_people.fjc_id={raw_fjc_id!r}, positions={pos_count}",
            })
            continue

        if not fjc_pattern.fullmatch(matched_nid):
            stats["cl_fjc_grammar_misfits"] += 1
            held_rows.append({
                "entity_kind": "person",
                "category": GRAMMAR_MISFIT_CATEGORY,
                "ruling": None,
                "reason": "matched fjc_judges.nid fails the fjc definition grammar",
                "left_source_system": "courtlistener_person",
                "left_source_identifier": cl_id,
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "identifier",
                "evidence_grade": None,
                "method_version": CL_FJC_METHOD,
                "locator": f"court_people.parquet#person_id={cl_id}&fjc_id={raw_fjc_id}",
                "detail": f"matched fjc nid={matched_nid!r} fails grammar",
            })
            continue

        provisional.append((cl_id, raw_fjc_id, matched_nid, matched_jid or raw_fjc_id, matched_via, dump_date))
        nids_seen[matched_nid].append(cl_id)

    bridge_rows: list[dict[str, Any]] = []
    cl_person_by_fjc_nid: dict[str, str] = {}
    for cl_id, raw_fjc_id, matched_nid, matched_jid, matched_via, dump_date in provisional:
        if len(nids_seen[matched_nid]) > 1:
            stats["cl_fjc_duplicate_nid_holds"] += 1
            held_rows.append({
                "entity_kind": "person",
                "category": IDENTIFIER_CONFLICT_CATEGORY,
                "ruling": None,
                "reason": (
                    "multiple non-alias court_people rows bridge to the same fjc_judges.nid "
                    "(courtlistener_person is once_per_entity)"
                ),
                "left_source_system": "courtlistener_person",
                "left_source_identifier": cl_id,
                "right_source_system": "fjc",
                "right_source_identifier": matched_nid,
                "proposed": "positive",
                "evidence_grade": "E1",
                "method_version": CL_FJC_METHOD,
                "locator": f"court_people.parquet#person_id={cl_id}&fjc_id={raw_fjc_id}->fjc_judges.parquet#nid={matched_nid}",
                "detail": f"fjc nid={matched_nid} claimed by courtlistener_person={sorted(nids_seen[matched_nid])}",
            })
            continue

        cl_person_by_fjc_nid[matched_nid] = cl_id
        locator = f"court_people.parquet#person_id={cl_id}&fjc_id={raw_fjc_id}->fjc_judges.parquet#nid={matched_nid}"
        rationale = (
            f"Deterministic FJC census bridge: court_people.person_id={cl_id} carries fjc_id={raw_fjc_id}, "
            f"matching fjc_judges.{matched_via}={raw_fjc_id} for fjc nid={matched_nid}."
        )
        bridge_rows.append({
            "entity_kind": "person",
            "fjc_nid": matched_nid,
            "fjc_jid_raw": matched_jid,
            "courtlistener_person_id": cl_id,
            "matched_via": matched_via,
            "left_source_system": "courtlistener_person",
            "left_source_identifier": cl_id,
            "right_source_system": "fjc",
            "right_source_identifier": matched_nid,
            "judgement": "positive",
            "evidence_grade": "E1",
            "method_version": CL_FJC_METHOD,
            "valid_from": None,
            "valid_through": None,
            "rationale": rationale,
            "locator": locator,
            "audience": PUBLIC_AUDIENCE,
            "audience_ruling": JUDICIAL_AUDIENCE_RULING,
            "source_dump_date": dump_date,
        })

    bridge_rows.sort(key=lambda row: (int(row["courtlistener_person_id"]), row["fjc_nid"]))
    stats["cl_fjc_bridge_matched"] = len(bridge_rows)
    return bridge_rows, held_rows, excluded_cl_ids, cl_person_by_fjc_nid


def _build_scdb_scotus_bridge(
    con: duckdb.DuckDBPyConnection,
    cl_person_by_fjc_nid: Mapping[str, str],
    stats: Counter[str],
) -> list[dict[str, Any]]:
    """Build deterministic E1 SCDB Supreme Court -> FJC bridge rows.

    Strictly filters ``WHERE justice > 0`` (never emitting ``-99`` sentinels), strictly filters
    ``fjc_courts.court_name_raw = 'Supreme Court of the United States'``, excludes ``clerk`` and
    ``NULL`` positions on CourtListener ``scotus``, validates every ID via ``ScdbJusticeIdKey``,
    and applies non-consecutive tenure bounds (Charles Evans Hughes ``63`` end-dated, ``75`` current).
    """
    non_positive_rows = int(
        con.execute("SELECT COUNT(*) FROM scdb_justice_votes WHERE justice IS NULL OR justice <= 0").fetchone()[0]
    )
    stats["scdb_non_positive_vote_rows_excluded"] = non_positive_rows

    scdb_rows = con.execute("""
SELECT
  justice,
  MIN(trim(justice_name)) AS justice_name,
  COUNT(DISTINCT trim(justice_name)) AS name_variants,
  MIN(term) AS min_term,
  MAX(term) AS max_term,
  MIN(date_decision) AS min_date,
  MAX(date_decision) AS max_date,
  COUNT(*) AS vote_count
FROM scdb_justice_votes
WHERE justice > 0
GROUP BY justice
ORDER BY justice
""").fetchall()
    stats["scdb_positive_justices"] = len(scdb_rows)

    fjc_scotus_rows = con.execute(f"""
SELECT
  trim(fj.nid) AS nid,
  trim(COALESCE(fj.first_name, '')) AS first_name,
  trim(COALESCE(fj.middle_name_raw, '')) AS middle_name,
  trim(COALESCE(fj.last_name, '')) AS last_name,
  TRY_CAST(trim(fj.birth_year_raw) AS BIGINT) AS birth_year,
  TRY_CAST(trim(fj.death_year_raw) AS BIGINT) AS death_year,
  MIN(COALESCE(fa.recess_appointment_date, fa.commission_date)) AS first_appt
FROM fjc_appointments fa
JOIN fjc_courts fc ON fa.court_label_id = fc.court_label_id
JOIN fjc_judges fj ON fa.nid = fj.nid
WHERE fc.court_name_raw = {_sql_literal(SCOTUS_FJC_COURT_NAME)}
GROUP BY 1, 2, 3, 4, 5, 6
ORDER BY first_appt, nid
""").fetchall()
    stats["fjc_scotus_justices"] = len(fjc_scotus_rows)

    # Corroborate against CourtListener `scotus` positions strictly excluding `clerk` and NULL/blank position_type.
    cl_scotus_by_nid: dict[str, str] = {}
    cl_scotus_rows = con.execute("""
SELECT DISTINCT
  trim(cp.person_id) AS person_id,
  trim(fj.nid) AS fjc_nid
FROM court_people cp
JOIN court_people_positions pos ON trim(cp.person_id) = trim(pos.person_id)
JOIN fjc_judges fj ON trim(cp.fjc_id) = trim(fj.jid_raw) OR trim(cp.fjc_id) = trim(fj.nid)
WHERE trim(COALESCE(pos.court_id, '')) = 'scotus'
  AND (cp.is_alias_of_id IS NULL OR trim(cp.is_alias_of_id) = '')
  AND pos.position_type IS NOT NULL AND trim(pos.position_type) <> ''
  AND lower(trim(pos.position_type)) <> 'clerk'
ORDER BY TRY_CAST(trim(cp.person_id) AS BIGINT) NULLS LAST, trim(cp.person_id), trim(fj.nid)
""").fetchall()
    for cl_pid, fjc_nid in cl_scotus_rows:
        cl_id, _err = _validate_cl_person_id(cl_pid)
        if cl_id is not None and fjc_nid not in cl_scotus_by_nid:
            cl_scotus_by_nid[fjc_nid] = cl_id
    stats["cl_scotus_non_clerk_justices"] = len(cl_scotus_by_nid)

    matched_rows: list[dict[str, Any]] = []
    matched_nids: set[str] = set()
    for justice_int, jname, name_variants, min_term, max_term, min_date, max_date, vote_count in scdb_rows:
        if name_variants != 1:
            raise ValueError(f"SCDB justice={justice_int} has {name_variants} distinct justice_name values")
        scdb_id, scdb_err = _validate_scdb_justice_id(str(int(justice_int)))
        if scdb_id is None:
            raise ValueError(f"Invalid SCDB justice ID {justice_int!r}: {scdb_err}")

        match = re.fullmatch(r"([A-Za-z]+?)(\d*)", jname)
        if match is None:
            raise ValueError(f"Unexpected SCDB justice_name format: {jname!r} (justice={scdb_id})")
        base_name, _tenure_digit = match.groups()
        base_low = base_name.lower()

        exact_candidates: list[tuple[Any, ...]] = []
        fallback_candidates: list[tuple[Any, ...]] = []
        for fjc_row in fjc_scotus_rows:
            nid, fn, mn, ln, _birth_y, death_y, first_appt = fjc_row
            ln_clean = _alpha_only(ln).lower()
            if not ln_clean or not base_low.endswith(ln_clean):
                continue
            prefix_len = len(base_name) - len(ln_clean)
            if prefix_len <= 0:
                continue
            prefix = base_name[:prefix_len]
            surname_start = base_name[prefix_len]
            if not prefix.isupper() or not surname_start.isupper():
                continue
            if min_date is not None and first_appt is not None and min_date.year < first_appt.year - 1:
                continue
            if min_date is not None and death_y is not None and min_date.year > int(death_y) + 2:
                continue
            first_init = _alpha_only(fn)[:1].upper()
            mid_inits = "".join(_alpha_only(word)[:1].upper() for word in mn.split() if _alpha_only(word))
            valid_inits = {first_init, first_init + mid_inits}
            if mid_inits:
                valid_inits.add(first_init + mid_inits[0])
            if prefix in valid_inits:
                exact_candidates.append(fjc_row)
            elif prefix.startswith(first_init + mid_inits) or (
                mid_inits and prefix.startswith(first_init + mid_inits[0])
            ):
                fallback_candidates.append(fjc_row)

        chosen = exact_candidates if exact_candidates else fallback_candidates
        if len(chosen) != 1:
            raise ValueError(
                f"SCDB justice={scdb_id} ({jname}) did not resolve uniquely to an FJC SCOTUS justice "
                f"(exact={len(exact_candidates)}, fallback={len(fallback_candidates)})"
            )
        fjc_nid, fn, mn, ln, _by, _dy, first_appt = chosen[0]
        matched_nids.add(fjc_nid)

        tenure_bounds = NON_CONSECUTIVE_SCDB_TENURES.get((fjc_nid, scdb_id))
        valid_from: date | None = tenure_bounds[0] if tenure_bounds is not None else None
        valid_through: date | None = tenure_bounds[1] if tenure_bounds is not None else None

        cl_pid = cl_scotus_by_nid.get(fjc_nid) or cl_person_by_fjc_nid.get(fjc_nid)
        full_name = " ".join(part for part in (fn, mn, ln) if part)
        tenure_note = ""
        if valid_through is not None:
            tenure_note = f" Non-consecutive prior tenure end-dated {valid_from}..{valid_through} for once_per_entity."
        elif valid_from is not None:
            tenure_note = f" Current non-consecutive tenure from {valid_from} (valid_through=None)."
        rationale = (
            f"Deterministic SCDB-to-FJC Supreme Court bridge: SCDB justice={scdb_id} ({jname}, "
            f"terms {int(min_term)}-{int(max_term)}, {int(vote_count)} votes) matches FJC SCOTUS justice "
            f"nid={fjc_nid} ({full_name}, first SCOTUS appointment {first_appt}).{tenure_note}"
        )
        matched_rows.append({
            "entity_kind": "person",
            "fjc_nid": fjc_nid,
            "scdb_justice_id": scdb_id,
            "scdb_justice_name": jname,
            "courtlistener_person_id": cl_pid,
            "left_source_system": "fjc",
            "left_source_identifier": fjc_nid,
            "right_source_system": "scdb_justice",
            "right_source_identifier": scdb_id,
            "judgement": "positive",
            "evidence_grade": "E1",
            "method_version": SCDB_SCOTUS_METHOD,
            "valid_from": valid_from,
            "valid_through": valid_through,
            "min_term": int(min_term),
            "max_term": int(max_term),
            "vote_count": int(vote_count),
            "rationale": rationale,
            "locator": f"scdb_justice_votes.parquet#justice={scdb_id}&justice_name={jname}->fjc_judges.parquet#nid={fjc_nid}",
            "audience": PUBLIC_AUDIENCE,
            "audience_ruling": JUDICIAL_AUDIENCE_RULING,
        })

    # Enforce once_per_entity invariant: no FJC justice may hold two current (`valid_through IS NULL`) SCDB IDs.
    current_by_nid: dict[str, list[str]] = defaultdict(list)
    for row in matched_rows:
        if row["valid_through"] is None:
            current_by_nid[row["fjc_nid"]].append(row["scdb_justice_id"])
    clashes = {nid: ids for nid, ids in current_by_nid.items() if len(ids) > 1}
    if clashes:
        raise ValueError(
            f"SCDB once_per_entity violation: FJC justice(s) have multiple current scdb_justice IDs: {clashes}"
        )

    matched_rows.sort(key=lambda row: int(row["scdb_justice_id"]))
    stats["scdb_scotus_bridge_rows"] = len(matched_rows)
    stats["scdb_scotus_distinct_fjc_justices"] = len(matched_nids)
    return matched_rows


def _build_non_a3_federal_judges(
    con: duckdb.DuckDBPyConnection,
    excluded_cl_ids: set[str],
    stats: Counter[str],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Select clean Non-Article-III federal judges and apply FJC-elevation + intra-CL duplicate guards.

    Returns ``(admitted_non_a3_rows, held_rows)``.
    """
    a3_jur_in = _sql_in_set(ARTICLE_III_JURISDICTIONS)
    a3_types_in = _sql_in_set(ARTICLE_III_POSITION_TYPES)

    # 1. Identify un-FJC-tagged F/FD Article III judges to strictly exclude from non-A3 minting.
    untagged_a3_rows = con.execute(f"""
SELECT DISTINCT trim(cp.person_id) AS person_id
FROM court_people cp
JOIN court_people_positions pos ON trim(cp.person_id) = trim(pos.person_id)
JOIN court_courts cc ON trim(pos.court_id) = trim(cc.court_id)
WHERE (cp.is_alias_of_id IS NULL OR trim(cp.is_alias_of_id) = '')
  AND trim(COALESCE(cc.jurisdiction, '')) IN ({a3_jur_in})
  AND trim(COALESCE(pos.position_type, '')) IN ({a3_types_in})
""").fetchall()
    untagged_a3_ids = {row[0] for row in untagged_a3_rows if row[0] not in excluded_cl_ids}
    stats["cl_untagged_a3_excluded"] = len(untagged_a3_ids)

    all_excluded = excluded_cl_ids | untagged_a3_ids

    # 2. Query strictly allowlisted federal non-Article-III judicial positions.
    mag_jur_in = _sql_in_set(NON_A3_MAGISTRATE_JURISDICTIONS)
    mag_types_in = _sql_in_set(NON_A3_MAGISTRATE_TYPES)
    bk_jur_in = _sql_in_set(NON_A3_BANKRUPTCY_JURISDICTIONS)
    bk_types_in = _sql_in_set(NON_A3_BANKRUPTCY_TYPES)
    fs_jur_in = _sql_in_set(NON_A3_SPECIAL_JURISDICTIONS)
    fs_excl_courts_in = _sql_in_set(NON_A3_SPECIAL_EXCLUDED_COURTS)
    fs_types_in = _sql_in_set(NON_A3_SPECIAL_TYPES)
    ma_jur_in = _sql_in_set(NON_A3_MILITARY_JURISDICTIONS)
    ma_types_in = _sql_in_set(NON_A3_MILITARY_TYPES)
    alj_sql_in = _sql_in_set(FEDERAL_ALJ_AGENCIES)

    candidate_rows = con.execute(f"""
WITH qualifying_pos AS (
  SELECT
    trim(COALESCE(pos.person_id, '')) AS person_id,
    CASE
      WHEN trim(COALESCE(cc.jurisdiction, '')) IN ({mag_jur_in})
           AND trim(COALESCE(pos.position_type, '')) IN ({mag_types_in})
        THEN 'magistrate'
      WHEN trim(COALESCE(cc.jurisdiction, '')) IN ({bk_jur_in})
           AND trim(COALESCE(pos.position_type, '')) IN ({bk_types_in})
        THEN 'bankruptcy'
      WHEN trim(COALESCE(cc.jurisdiction, '')) IN ({fs_jur_in})
           AND trim(COALESCE(pos.court_id, '')) NOT IN ({fs_excl_courts_in})
           AND trim(COALESCE(pos.position_type, '')) IN ({fs_types_in})
        THEN 'federal_special'
      WHEN trim(COALESCE(cc.jurisdiction, '')) IN ({ma_jur_in})
           AND trim(COALESCE(pos.position_type, '')) IN ({ma_types_in})
        THEN 'military_appeals'
      WHEN trim(COALESCE(pos.position_type, '')) = 'ad-law-jud'
           AND (pos.court_id IS NULL OR trim(pos.court_id) = '')
           AND trim(COALESCE(pos.organization_name, '')) IN ({alj_sql_in})
        THEN 'federal_alj'
    END AS bucket,
    NULLIF(trim(pos.court_id), '') AS court_id,
    NULLIF(trim(pos.date_start), '') AS date_start
  FROM court_people_positions pos
  LEFT JOIN court_courts cc ON trim(pos.court_id) = trim(cc.court_id)
)
SELECT
  trim(COALESCE(cp.person_id, '')) AS person_id,
  cp.name_first,
  cp.name_middle,
  cp.name_last,
  cp.name_suffix,
  cp.date_dob,
  MIN(qp.date_start) AS min_start,
  list(DISTINCT qp.bucket ORDER BY qp.bucket) AS buckets,
  list(DISTINCT qp.court_id ORDER BY qp.court_id) FILTER (WHERE qp.court_id IS NOT NULL) AS courts,
  list(DISTINCT qp.court_id || '|' || COALESCE(qp.date_start, '') ORDER BY qp.court_id || '|' || COALESCE(qp.date_start, ''))
    FILTER (WHERE qp.court_id IS NOT NULL) AS court_starts
FROM court_people cp
JOIN qualifying_pos qp ON trim(COALESCE(cp.person_id, '')) = qp.person_id AND qp.bucket IS NOT NULL
WHERE (cp.is_alias_of_id IS NULL OR trim(cp.is_alias_of_id) = '')
GROUP BY 1, 2, 3, 4, 5, 6
ORDER BY TRY_CAST(trim(COALESCE(cp.person_id, '')) AS BIGINT) NULLS LAST, 1
""").fetchall()

    # 3. Build FJC-elevation lookup index over all `fjc_judges` + earliest appointment year.
    fjc_rows = con.execute("""
SELECT
  trim(fj.nid) AS nid,
  fj.first_name,
  fj.middle_name_raw,
  fj.last_name,
  fj.suffix_raw,
  TRY_CAST(trim(fj.birth_year_raw) AS BIGINT) AS birth_year,
  TRY_CAST(trim(fj.death_year_raw) AS BIGINT) AS death_year,
  MIN(YEAR(COALESCE(fa.recess_appointment_date, fa.commission_date))) AS min_appt_year
FROM fjc_judges fj
LEFT JOIN fjc_appointments fa ON trim(fj.nid) = trim(fa.nid)
GROUP BY 1, 2, 3, 4, 5, 6, 7
ORDER BY nid
""").fetchall()

    fjc_by_last: dict[str, list[tuple[tuple[Any, ...], Any]]] = defaultdict(list)
    for fjc_row in fjc_rows:
        norm_fjc = normalize_structured_person_name(
            first_name=fjc_row[1],
            middle_name=fjc_row[2],
            last_name=fjc_row[3],
            suffix=fjc_row[4],
        )
        if norm_fjc.last:
            fjc_by_last[norm_fjc.last].append((fjc_row, norm_fjc))

    post_fjc_candidates: list[dict[str, Any]] = []
    held_rows: list[dict[str, Any]] = []

    for raw_pid, fn, mn, ln, suf, dob, min_start, buckets, courts, court_starts in candidate_rows:
        if raw_pid in all_excluded:
            continue
        stats["cl_non_a3_raw_candidates"] += 1

        cl_id, cl_err = _validate_cl_person_id(raw_pid)
        if cl_id is None:
            stats["cl_non_a3_grammar_misfits"] += 1
            safe_pid = raw_pid or "<null>"
            held_rows.append({
                "entity_kind": "person",
                "category": GRAMMAR_MISFIT_CATEGORY,
                "ruling": None,
                "reason": f"courtlistener_person value fails RefSpec CourtListenerPersonIdKey grammar: {cl_err}",
                "left_source_system": "courtlistener_person",
                "left_source_identifier": safe_pid,
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "identifier",
                "evidence_grade": None,
                "method_version": CL_NON_A3_METHOD,
                "locator": f"court_people.parquet#person_id={safe_pid}",
                "detail": f"raw person_id={raw_pid!r}",
            })
            continue

        canonical_name, norm_key = format_judicial_canonical_name(
            first_name=fn,
            middle_name=mn,
            last_name=ln,
            suffix=suf,
        )
        cand_norm = normalize_structured_person_name(
            first_name=fn,
            middle_name=mn,
            last_name=ln,
            suffix=suf,
        )
        if not canonical_name or not norm_key or cand_norm.is_non_person:
            stats["cl_non_a3_invalid_name_holds"] += 1
            held_rows.append({
                "entity_kind": "person",
                "category": UPSTREAM_HOLD_CATEGORY,
                "ruling": None,
                "reason": "CourtListener non-A3 judge candidate has a blank or non-person name",
                "left_source_system": "courtlistener_person",
                "left_source_identifier": cl_id,
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "identifier",
                "evidence_grade": None,
                "method_version": CL_NON_A3_METHOD,
                "locator": f"court_people.parquet#person_id={cl_id}",
                "detail": f"canonical_name={canonical_name!r}, non_person_reason={cand_norm.non_person_reason!r}",
            })
            continue

        cl_birth_year = _extract_year(dob)
        cl_start_year = _extract_year(min_start)

        # FJC-Elevation Anti-Duplication Guard against raw `fjc_judges`.
        elevated_matches: list[tuple[str, str, str]] = []
        for fjc_row, norm_fjc in fjc_by_last.get(cand_norm.last, ()):
            fjc_nid, f_fn, f_mn, f_ln, f_suf, f_by, f_dy, f_appt = fjc_row
            era_ok, era_detail = _era_plausible_for_elevation(
                cl_birth_year=cl_birth_year,
                cl_start_year=cl_start_year,
                fjc_birth_year=int(f_by) if f_by is not None else None,
                fjc_death_year=int(f_dy) if f_dy is not None else None,
                fjc_appt_year=int(f_appt) if f_appt is not None else None,
            )
            if not era_ok:
                continue
            if suffixes_conflict(cand_norm.suffix, norm_fjc.suffix):
                continue
            if not _middle_compatible_for_elevation(cand_norm.middle, norm_fjc.middle):
                continue
            exact_fl = bool(cand_norm.first_last_key) and cand_norm.first_last_key == norm_fjc.first_last_key
            nick_ok = (
                bool(cand_norm.effective_given)
                and bool(norm_fjc.effective_given)
                and given_names_compatible(cand_norm.effective_given, norm_fjc.effective_given)
            )
            full_mid_first_init = (
                bool(cand_norm.middle)
                and len(cand_norm.middle) > 1
                and cand_norm.middle == norm_fjc.middle
                and bool(cand_norm.first)
                and bool(norm_fjc.first)
                and cand_norm.first[0] == norm_fjc.first[0]
            )
            if exact_fl or nick_ok or full_mid_first_init:
                fjc_display = " ".join(
                    p for p in (_clean_str(f_fn), _clean_str(f_mn), _clean_str(f_ln), _clean_str(f_suf)) if p
                )
                elevated_matches.append((fjc_nid, fjc_display, era_detail))

        if elevated_matches:
            stats["cl_non_a3_elevated_held"] += 1
            fjc_nid, fjc_display, era_detail = elevated_matches[0]
            extra_note = (
                f" (+{len(elevated_matches) - 1} other FJC match(es))" if len(elevated_matches) > 1 else ""
            )
            bucket_label = ",".join(buckets)
            held_rows.append({
                "entity_kind": "person",
                "category": ELEVATED_HOLD_CATEGORY,
                "ruling": ELEVATED_HOLD_RULING,
                "reason": (
                    "CourtListener non-Article-III judge candidate matches an existing FJC Article III judge "
                    "by normalized name and plausible service/birth era; held to prevent duplicate minting"
                ),
                "left_source_system": "courtlistener_person",
                "left_source_identifier": cl_id,
                "right_source_system": "fjc",
                "right_source_identifier": fjc_nid,
                "proposed": "positive",
                "evidence_grade": None,
                "method_version": CL_NON_A3_METHOD,
                "locator": f"court_people.parquet#person_id={cl_id}->fjc_judges.parquet#nid={fjc_nid}",
                "detail": (
                    f"{canonical_name} ({bucket_label}, start={cl_start_year}, birth={cl_birth_year}) "
                    f"~ FJC {fjc_nid} ({fjc_display}); {era_detail}{extra_note}"
                ),
            })
            continue

        court_list = list(courts) if courts else []
        court_start_pairs: dict[str, set[str]] = defaultdict(set)
        for token in (court_starts or ()):
            cid, start_s = token.split("|", 1)
            if start_s:
                court_start_pairs[cid].add(start_s)

        post_fjc_candidates.append({
            "row": {
                "anchor_system": "courtlistener_person",
                "anchor_identifier": cl_id,
                "source_identifier_raw": raw_pid,
                "canonical_name": canonical_name,
                "normalized_person_key": norm_key,
                "birth_year": cl_birth_year,
                "min_start_year": cl_start_year,
                "qualifying_courts": ",".join(court_list),
                "primary_role": NON_A3_PRIMARY_ROLE,
                "status": "active",
                "audience": PUBLIC_AUDIENCE,
                "audience_ruling": JUDICIAL_AUDIENCE_RULING,
                "judicial_bucket": ",".join(buckets),
                "method_version": CL_NON_A3_METHOD,
                "locator": f"court_people.parquet#person_id={cl_id}",
            },
            "norm": cand_norm,
            "buckets": list(buckets),
            "courts": court_list,
            "court_starts": court_start_pairs,
        })

    # 4. Intra-CourtListener same-court duplicate non-A3 judge guard (P0-2).
    # Group by (qualifying_court_id, norm.last) and hold ALL members of any colliding duplicate group
    # in `held_candidates` under `owner-cl-elevated-judge-held` so zero duplicate person IDs mint.
    by_court_last: dict[tuple[str, str], list[int]] = defaultdict(list)
    for idx, item in enumerate(post_fjc_candidates):
        last_key = item["norm"].last
        if not last_key:
            continue
        for cid in item["courts"]:
            by_court_last[(cid, last_key)].append(idx)

    dup_edges: dict[tuple[int, int], tuple[str, str]] = {}
    for (cid, _last_key), indices in sorted(by_court_last.items()):
        if len(indices) < 2:
            continue
        for i in range(len(indices)):
            for j in range(i + 1, len(indices)):
                idx_a, idx_b = sorted((indices[i], indices[j]))
                cand_a, cand_b = post_fjc_candidates[idx_a], post_fjc_candidates[idx_b]
                na, nb = cand_a["norm"], cand_b["norm"]
                if suffixes_conflict(na.suffix, nb.suffix):
                    continue
                given_match = (
                    (bool(na.first) and na.first == nb.first)
                    or (
                        bool(na.effective_given)
                        and bool(nb.effective_given)
                        and given_names_compatible(na.effective_given, nb.effective_given)
                    )
                )
                shared_starts = sorted(cand_a["court_starts"].get(cid, set()) & cand_b["court_starts"].get(cid, set()))
                exact_start_match = bool(shared_starts) and _middle_compatible_for_elevation(na.middle, nb.middle)
                if given_match or exact_start_match:
                    basis = (
                        f"same court={cid} + compatible given/surname"
                        if given_match
                        else f"same court={cid} + surname + exact date_start={shared_starts[0]}"
                    )
                    dup_edges.setdefault((idx_a, idx_b), (cid, basis))

    # Build connected components of intra-CL duplicates so every member is cleanly held.
    adj: dict[int, set[int]] = defaultdict(set)
    for idx_a, idx_b in dup_edges:
        adj[idx_a].add(idx_b)
        adj[idx_b].add(idx_a)

    dup_held_indices: set[int] = set()
    visited: set[int] = set()
    for start_idx in sorted(adj):
        if start_idx in visited:
            continue
        comp: list[int] = []
        stack = [start_idx]
        while stack:
            cur = stack.pop()
            if cur in visited:
                continue
            visited.add(cur)
            comp.append(cur)
            stack.extend(adj[cur] - visited)
        comp.sort(key=lambda idx: int(post_fjc_candidates[idx]["row"]["anchor_identifier"]))
        dup_held_indices.update(comp)
        anchor_idx = comp[0]
        anchor_row = post_fjc_candidates[anchor_idx]["row"]
        for peer_idx in comp[1:]:
            peer_row = post_fjc_candidates[peer_idx]["row"]
            edge_key = tuple(sorted((anchor_idx, peer_idx)))
            cid, basis = dup_edges.get(edge_key, (anchor_row["qualifying_courts"], "same-court duplicate component"))
            left_id, right_id = sorted(
                (anchor_row["anchor_identifier"], peer_row["anchor_identifier"]),
            )
            stats["cl_non_a3_intra_cl_dup_pairs"] += 1
            held_rows.append({
                "entity_kind": "person",
                "category": ELEVATED_HOLD_CATEGORY,
                "ruling": ELEVATED_HOLD_RULING,
                "reason": (
                    "Un-aliased intra-CourtListener same-court duplicate non-Article-III judge pair; "
                    "both records held to prevent duplicate person minting"
                ),
                "left_source_system": "courtlistener_person",
                "left_source_identifier": left_id,
                "right_source_system": "courtlistener_person",
                "right_source_identifier": right_id,
                "proposed": "positive",
                "evidence_grade": None,
                "method_version": CL_NON_A3_METHOD,
                "locator": f"court_people.parquet#person_id={left_id}<->person_id={right_id}&court={cid}",
                "detail": (
                    f"{anchor_row['canonical_name']} (id={anchor_row['anchor_identifier']}, start={anchor_row['min_start_year']}) "
                    f"<-> {peer_row['canonical_name']} (id={peer_row['anchor_identifier']}, start={peer_row['min_start_year']}); "
                    f"{basis}"
                ),
            })

    stats["cl_non_a3_intra_cl_dup_held"] = len(dup_held_indices)

    admitted: list[dict[str, Any]] = []
    for idx, item in enumerate(post_fjc_candidates):
        if idx in dup_held_indices:
            continue
        for bucket in item["buckets"]:
            stats[f"cl_non_a3_bucket:{bucket}"] += 1
        admitted.append(item["row"])

    admitted.sort(key=lambda row: int(row["anchor_identifier"]))
    stats["cl_non_a3_admitted"] = len(admitted)
    return admitted, held_rows


def build_courtlistener_scdb_bundle(
    raw_dir: Path,
    output_dir: Path,
    *,
    receipts_path: Path | None = None,
    raw_receipts: Sequence[Mapping[str, Any]] | None = None,
    verify_pins: bool = True,
) -> dict[str, Any]:
    """Build deterministic CL-SCDB Parquet outputs from ``raw_dir`` into ``output_dir``.

    When ``verify_pins=True`` (the default for live acquisitions), verifies every upstream Parquet
    in ``raw_dir`` against ``PINNED_UPSTREAM_FILES`` before reading a single row. When
    ``receipts_path`` is provided, writes an atomic ``RECEIPTS.json`` recording both upstream
    captures and derived output digests.
    """
    if verify_pins:
        verify_raw_pins(raw_dir)

    con = duckdb.connect(":memory:")
    stats: Counter[str] = Counter()
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '2GB'")
        _register_safe_views(con, raw_dir)

        cl_fjc_rows, fjc_held, excluded_cl_ids, cl_by_fjc = _build_cl_fjc_bridge(con, stats)
        scdb_rows = _build_scdb_scotus_bridge(con, cl_by_fjc, stats)
        non_a3_rows, non_a3_held = _build_non_a3_federal_judges(con, excluded_cl_ids, stats)
    finally:
        con.close()

    held_rows = sorted(
        [*fjc_held, *non_a3_held],
        key=lambda row: (
            row["category"],
            row["left_source_system"],
            row["left_source_identifier"],
            row["right_source_identifier"] or "",
        ),
    )
    stats["held_candidates_total"] = len(held_rows)

    tables: Mapping[str, tuple[pa.Table, str]] = {
        "cl_fjc_bridge": (_table_from_rows(cl_fjc_rows, CL_FJC_BRIDGE_SCHEMA), OUTPUT_FILENAMES["cl_fjc_bridge"]),
        "scdb_scotus_bridge": (
            _table_from_rows(scdb_rows, SCDB_SCOTUS_BRIDGE_SCHEMA),
            OUTPUT_FILENAMES["scdb_scotus_bridge"],
        ),
        "non_a3_people": (_table_from_rows(non_a3_rows, NON_A3_PEOPLE_SCHEMA), OUTPUT_FILENAMES["non_a3_people"]),
        "held_candidates": (
            _table_from_rows(held_rows, HELD_CANDIDATES_SCHEMA),
            OUTPUT_FILENAMES["held_candidates"],
        ),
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
        raw_entries: list[dict[str, Any]]
        if raw_receipts is not None:
            raw_entries = [dict(r) for r in raw_receipts]
        else:
            raw_entries = []
            for pin in PINNED_UPSTREAM_FILES:
                raw_path = raw_dir / pin.filename
                if raw_path.is_file():
                    raw_entries.append({
                        "path": relative_posix(raw_path, bundle_root),
                        "family": pin.family,
                        "url": pin.url,
                        "sha256": sha256_file(raw_path),
                        "bytes": raw_path.stat().st_size,
                        "fetched_at": utc_now_iso(),
                        "user_agent": USER_AGENT,
                    })
        receipts_doc = {
            "bundle": BUNDLE_NAME,
            "ticket": TICKET_ID,
            "generated_at": utc_now_iso(),
            "methods": {
                "cl_fjc_bridge": CL_FJC_METHOD,
                "scdb_scotus_bridge": SCDB_SCOTUS_METHOD,
                "non_a3_people": CL_NON_A3_METHOD,
            },
            "audience_ruling": JUDICIAL_AUDIENCE_RULING,
            "files": raw_entries,
            "outputs": output_receipts,
            "counts": dict(sorted(stats.items())),
        }
        atomic_write_json(receipts_path, receipts_doc)

    return {
        "counts": dict(sorted(stats.items())),
        "outputs": outputs_summary,
    }


def load_courtlistener_scdb_bundle(
    source: Pins | Path,
    *,
    verify_receipts: bool = False,
) -> CourtListenerScdbBundle | None:
    """Load the verified CL-SCDB bundle from a ``Pins`` snapshot or a local bundle directory.

    When ``source`` is a ``Pins`` snapshot:
    - Returns ``None`` if none of ``CL_SCDB_PIN_KEYS`` are pinned yet (graceful pre-pin fallback).
    - Raises ``ValueError`` if only a subset of ``CL_SCDB_PIN_KEYS`` are present or if
      ``RECEIPTS.json`` output digests disagree with the pinned Parquet files.

    When ``source`` is a ``Path``, accepts either the bundle root (containing ``out/`` and
    optionally ``RECEIPTS.json``) or the ``out/`` directory directly.
    """
    if isinstance(source, Pins):
        present = [key for key in CL_SCDB_PIN_KEYS.values() if key in source]
        if not present:
            return None
        if len(present) != len(CL_SCDB_PIN_KEYS):
            missing = sorted(set(CL_SCDB_PIN_KEYS.values()) - set(present))
            raise ValueError(f"CL-SCDB pins incomplete; missing {missing}")
        receipts_doc = json.loads(source.bytes(CL_SCDB_PIN_KEYS["receipts"]))
        outputs_by_name = {
            entry["name"]: entry
            for entry in receipts_doc.get("outputs", ())
            if isinstance(entry, Mapping) and "name" in entry
        }
        for table_key in OUTPUT_FILENAMES:
            pin_file = source[CL_SCDB_PIN_KEYS[table_key]]
            rec = outputs_by_name.get(table_key)
            if rec is None or rec.get("sha256") != pin_file.sha256 or int(rec.get("bytes", -1)) != pin_file.byte_size:
                raise ValueError(
                    f"CL-SCDB RECEIPTS.json output entry for {table_key!r} does not match pinned digest/size"
                )
        cl_fjc = source.table(CL_SCDB_PIN_KEYS["cl_fjc_bridge"])
        scdb = source.table(CL_SCDB_PIN_KEYS["scdb_scotus_bridge"])
        non_a3 = source.table(CL_SCDB_PIN_KEYS["non_a3_people"])
        held = source.table(CL_SCDB_PIN_KEYS["held_candidates"])
        sha_map = {
            "cl_fjc_bridge": source[CL_SCDB_PIN_KEYS["cl_fjc_bridge"]].sha256,
            "scdb_scotus_bridge": source[CL_SCDB_PIN_KEYS["scdb_scotus_bridge"]].sha256,
            "non_a3_people": source[CL_SCDB_PIN_KEYS["non_a3_people"]].sha256,
            "held_candidates": source[CL_SCDB_PIN_KEYS["held_candidates"]].sha256,
        }
        name_map = {
            "cl_fjc_bridge": CL_SCDB_PIN_KEYS["cl_fjc_bridge"],
            "scdb_scotus_bridge": CL_SCDB_PIN_KEYS["scdb_scotus_bridge"],
            "non_a3_people": CL_SCDB_PIN_KEYS["non_a3_people"],
            "held_candidates": CL_SCDB_PIN_KEYS["held_candidates"],
        }
        fetched_at = _parse_iso_timestamp(source[CL_SCDB_PIN_KEYS["cl_fjc_bridge"]].fetched_at)
        sources = frozenset(sha_map.values())
        return CourtListenerScdbBundle(
            cl_fjc_bridge=cl_fjc,
            scdb_scotus_bridge=scdb,
            non_a3_people=non_a3,
            held_candidates=held,
            sources=sources,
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
    fetched_at = datetime(2026, 12, 8, 0, 0, tzinfo=UTC)
    if receipts_path.is_file():
        receipts_doc = json.loads(receipts_path.read_text(encoding="utf-8"))
        if verify_receipts:
            all_entries = [*receipts_doc.get("files", ()), *receipts_doc.get("outputs", ())]
            if errs := verify_receipt_digests(receipts_path.parent, all_entries):
                raise ValueError(f"CL-SCDB receipt verification failed: {'; '.join(errs)}")
        ts = receipts_doc.get("generated_at")
        if ts:
            fetched_at = _parse_iso_timestamp(ts)
    elif verify_receipts:
        raise FileNotFoundError(f"CL-SCDB RECEIPTS.json not found near {bundle_path}")

    loaded: dict[str, pa.Table] = {}
    sha_map = {}
    name_map = {}
    for key, filename in OUTPUT_FILENAMES.items():
        path = out_dir / filename
        body = path.read_bytes()
        sha_map[key] = sha256_bytes(body)
        name_map[key] = CL_SCDB_PIN_KEYS[key]
        loaded[key] = pq.read_table(io.BytesIO(body))

    return CourtListenerScdbBundle(
        cl_fjc_bridge=loaded["cl_fjc_bridge"],
        scdb_scotus_bridge=loaded["scdb_scotus_bridge"],
        non_a3_people=loaded["non_a3_people"],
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
    source_system: str,
    source_identifier: str,
    raw_value: str,
    holder: tuple[str, str] | None,
    claim_source: str,
    locator: str,
    valid_from: date | None = None,
    valid_through: date | None = None,
    upstream_status: str | None = None,
) -> dict[str, Any]:
    claim_id = f"clm-{_sha16(source_name, locator, source_system, raw_value, *(holder or (None, None)), valid_from)}"
    return {
        "claim_id": claim_id,
        "source_system": source_system,
        "source_identifier": source_identifier,
        "raw_value": raw_value,
        "entity_kind": "person",
        "holder_system": holder[0] if holder else None,
        "holder_identifier": holder[1] if holder else None,
        "claim_source": claim_source,
        "upstream_status": upstream_status,
        "valid_from": valid_from,
        "valid_through": valid_through,
        "locator": locator,
        "source_sha256": source_sha256,
    }


def _normalize_spine_people(
    existing_spine_people: Iterable[tuple[str, str, str, int | None] | Mapping[str, Any]] | pa.Table | None,
) -> tuple[dict[str, list[tuple[str, str, str, int | None, Any]]], list[tuple[str, str, str, int | None, Any]]]:
    """Index existing ``fjc`` and ``bioguide`` spine people by normalized surname."""
    if existing_spine_people is None:
        return {}, []
    raw_items: Iterable[Any]
    if isinstance(existing_spine_people, pa.Table):
        required = {"source_system", "source_identifier", "canonical_name", "birth_year"}
        if missing := sorted(required - set(existing_spine_people.column_names)):
            raise ValueError(f"existing_spine_people Arrow table missing columns: {', '.join(missing)}")
        raw_items = existing_spine_people.select(
            ["source_system", "source_identifier", "canonical_name", "birth_year"]
        ).to_pylist()
    else:
        raw_items = existing_spine_people

    by_last: dict[str, list[tuple[str, str, str, int | None, Any]]] = defaultdict(list)
    fjc_all: list[tuple[str, str, str, int | None, Any]] = []
    seen: set[tuple[str, str]] = set()
    for item in raw_items:
        if isinstance(item, Mapping):
            sys_name = _clean_str(item.get("source_system"))
            sys_id = _clean_str(item.get("source_identifier"))
            cname = _clean_str(item.get("canonical_name"))
            by_raw = item.get("birth_year")
        else:
            sys_name, sys_id, cname, by_raw = item
            sys_name, sys_id, cname = _clean_str(sys_name), _clean_str(sys_id), _clean_str(cname)
        if sys_name not in ("fjc", "bioguide") or not sys_id or not cname:
            continue
        if (sys_name, sys_id) in seen:
            continue
        seen.add((sys_name, sys_id))
        birth_year = int(by_raw) if by_raw is not None and str(by_raw).strip() != "" else None
        norm = normalize_person_name(cname)
        if not norm.last:
            continue
        rec = (sys_name, sys_id, cname, birth_year, norm)
        by_last[norm.last].append(rec)
        if sys_name == "fjc":
            fjc_all.append(rec)

    # Sort each bucket deterministically: `fjc` before `bioguide`, then by identifier.
    for recs in by_last.values():
        recs.sort(key=lambda r: (0 if r[0] == "fjc" else 1, r[1]))
    fjc_all.sort(key=lambda r: r[1])
    return by_last, fjc_all


def _match_existing_spine_person(
    cand_row: Mapping[str, Any],
    *,
    spine_by_last: Mapping[str, Sequence[tuple[str, str, str, int | None, Any]]],
    spine_fjc_all: Sequence[tuple[str, str, str, int | None, Any]],
    bridged_fjc_nids: frozenset[str],
) -> tuple[str, str, str, str] | None:
    """Check whether a ``non_a3_people`` candidate matches an existing ``fjc`` or ``bioguide`` spine person.

    Returns ``(source_system, source_identifier, spine_canonical_name, match_detail)`` or ``None``.
    """
    cand_name = cand_row["canonical_name"]
    cand_norm = normalize_person_name(cand_name)
    if not cand_norm.last:
        return None
    cl_by = cand_row.get("birth_year")
    cl_sy = cand_row.get("min_start_year")
    courts = {c for c in _clean_str(cand_row.get("qualifying_courts")).split(",") if c}
    is_uscfc = "uscfc" in courts

    candidates: list[tuple[str, str, str, int | None, Any]] = list(spine_by_last.get(cand_norm.last, ()))
    if is_uscfc and len(cand_norm.last) >= 6:
        for rec in spine_fjc_all:
            if rec[4].last != cand_norm.last and len(rec[4].last) >= 6:
                if _edit_distance_bounded(cand_norm.last, rec[4].last, 2) <= 2:
                    candidates.append(rec)

    for sys_name, sys_id, spine_cname, spine_by, spine_norm in candidates:
        if suffixes_conflict(cand_norm.suffix, spine_norm.suffix):
            continue
        if not _middle_compatible_for_elevation(cand_norm.middle, spine_norm.middle):
            continue

        same_last = cand_norm.last == spine_norm.last
        exact_fl = same_last and bool(cand_norm.first_last_key) and cand_norm.first_last_key == spine_norm.first_last_key
        nick_ok = (
            same_last
            and bool(cand_norm.effective_given)
            and bool(spine_norm.effective_given)
            and given_names_compatible(cand_norm.effective_given, spine_norm.effective_given)
        )
        full_mid_init = (
            same_last
            and bool(cand_norm.middle)
            and len(cand_norm.middle) > 1
            and cand_norm.middle == spine_norm.middle
            and bool(cand_norm.first)
            and bool(spine_norm.first)
            and cand_norm.first[0] == spine_norm.first[0]
        )
        first_fuzzy_fjc = (
            sys_name == "fjc"
            and same_last
            and len(cand_norm.first) >= 4
            and len(spine_norm.first) >= 4
            and _edit_distance_bounded(cand_norm.first, spine_norm.first, 1) <= 1
            and bool(cand_norm.middle_initial)
            and cand_norm.middle_initial == spine_norm.middle_initial
        )
        uscfc_surname_fuzzy = (
            sys_name == "fjc"
            and is_uscfc
            and not same_last
            and len(cand_norm.last) >= 6
            and len(spine_norm.last) >= 6
            and _edit_distance_bounded(cand_norm.last, spine_norm.last, 2) <= 2
            and bool(cand_norm.first)
            and cand_norm.first == spine_norm.first
            and bool(cand_norm.middle_initial)
            and cand_norm.middle_initial == spine_norm.middle_initial
        )
        if not (exact_fl or nick_ok or full_mid_init or first_fuzzy_fjc or uscfc_surname_fuzzy):
            continue

        if sys_name == "fjc":
            if spine_by is None:
                # Undated FJC spine entries that were already bridged/cleared against `raw/fjc_judges.parquet`
                # already underwent exact birth/death/appointment era checks during bundle build; do not
                # falsely suppress historical namesakes (e.g. 1774 John Boyle, 1945 Charles R. Simpson).
                if sys_id in bridged_fjc_nids:
                    continue
                era_detail = "unbridged_spine_fjc"
            else:
                era_ok, era_detail = _era_plausible_for_elevation(
                    cl_birth_year=cl_by,
                    cl_start_year=cl_sy,
                    fjc_birth_year=spine_by,
                    fjc_death_year=None,
                    fjc_appt_year=None,
                    max_service_age=95,
                )
                if not era_ok:
                    continue
            match_kind = (
                "name_match"
                if (exact_fl or nick_ok or full_mid_init)
                else ("uscfc_fuzzy_surname" if uscfc_surname_fuzzy else "first_fuzzy")
            )
            return sys_name, sys_id, spine_cname, f"{match_kind}; {era_detail}"

        # `bioguide`: require birth_year + plausible era (max service start age 80 cleanly excludes
        # 18th/19th-century historical namesakes and father/son age-88 collisions while catching all
        # former Members of Congress who became non-A3 federal judges).
        if spine_by is None:
            continue
        era_ok, era_detail = _era_plausible_for_elevation(
            cl_birth_year=cl_by,
            cl_start_year=cl_sy,
            fjc_birth_year=spine_by,
            fjc_death_year=None,
            fjc_appt_year=None,
            max_service_age=80,
        )
        if not era_ok:
            continue
        return sys_name, sys_id, spine_cname, f"bioguide_spine_overlap; {era_detail}"

    return None


def _resolve_target_audience(
    fjc_nid: str,
    default_audience: str,
    default_ruling: str,
    fjc_audience_by_nid: Mapping[str, str | tuple[str, str]] | None,
) -> tuple[str, str]:
    """Derive judgement ``(audience, audience_ruling)`` from live target FJC entity audience when supplied."""
    if fjc_audience_by_nid is None:
        return default_audience, default_ruling
    entry = fjc_audience_by_nid.get(fjc_nid)
    if entry is None:
        return INTERNAL_AUDIENCE, default_ruling
    if isinstance(entry, tuple):
        return entry[0], entry[1]
    return entry, default_ruling


def build_courtlistener_scdb_landing(
    bundle: CourtListenerScdbBundle,
    *,
    existing_fjc_nids: Iterable[str] | None = None,
    reserved_identifiers: Iterable[tuple[str, str]] = (),
    existing_spine_people: Iterable[tuple[str, str, str, int | None] | Mapping[str, Any]] | pa.Table | None = None,
    fjc_audience_by_nid: Mapping[str, str | tuple[str, str]] | None = None,
    actor: str = ACTOR,
) -> CourtListenerScdbLanding:
    """Transform a loaded ``CourtListenerScdbBundle`` into Integrator-ready landing & BulkRows objects.

    Parameters
    ----------
    bundle:
        Verified ``CourtListenerScdbBundle`` from ``load_courtlistener_scdb_bundle``.
    existing_fjc_nids:
        Optional set of ``fjc`` NIDs present in the current spine. When provided, bridge rows whose
        ``fjc_nid`` is absent from the spine are counted under ``stats`` and excluded from
        ``fjc_cl_*`` / ``fjc_scdb_*`` so every emitted bridge attaches cleanly to a spine entity.
    reserved_identifiers:
        Existing ``(source_system, source_identifier)`` pairs already owned in the spine; combined
        with all bridged ``courtlistener_person`` IDs and passed to ``land_people_bulk`` so no
        bridged Article III judge can ever be double-minted as a non-A3 judge.
    existing_spine_people:
        Optional spine-wide ``(source_system, source_identifier, canonical_name, birth_year)`` rows
        (or Arrow table) for existing ``fjc`` and ``bioguide`` spine people. Any ``non_a3_people``
        candidate colliding with an existing ``fjc`` (including Wikidata-only USCFC/elevated judges
        absent from ``raw/fjc_judges.parquet``) or ``bioguide`` former Member of Congress is routed
        to ``held_queue`` under ``owner-cl-elevated-judge-held`` instead of being double-minted.
    fjc_audience_by_nid:
        Optional mapping ``fjc_nid -> (audience, audience_ruling)`` (or ``fjc_nid -> audience``) from
        the live spine so bridge judgements inherit the target FJC entity's audience, protecting
        ``guard:judgement-audience-within-participants``.
    actor:
        Judgement actor recorded on E1 bridge judgements (defaults to ``reconciler:ss-szz0``).
    """
    spine_fjc = frozenset(existing_fjc_nids) if existing_fjc_nids is not None else None
    result = CourtListenerScdbLanding(sources=bundle.sources)
    seen_claim_ids: set[str] = set()
    bridged_cl_reserved: set[tuple[str, str]] = set()
    bridged_fjc_nids: set[str] = set()

    # 1. CourtListener -> FJC Article III E1 bridge records.
    # NOTE (P1-4): Each record names `target_system='fjc'`, `target_identifier=fjc_nid`. Integrator 2
    # resolves the live entity anchor via `idx.entity_of("person", (row["target_system"], row["target_identifier"]))`
    # because former Members of Congress who became federal judges are anchored on `bioguide`, not `fjc`.
    cl_source_name = bundle.source_name_by_table["cl_fjc_bridge"]
    cl_source_sha = bundle.source_sha_by_table["cl_fjc_bridge"]
    for row in bundle.cl_fjc_bridge.to_pylist():
        fjc_nid = row["fjc_nid"]
        cl_id, cl_err = _validate_cl_person_id(row["courtlistener_person_id"])
        if cl_id is None:
            raise ValueError(f"Invalid courtlistener_person_id in cl_fjc_bridge bundle: {cl_err}")
        bridged_cl_reserved.add(("courtlistener_person", cl_id))
        bridged_fjc_nids.add(fjc_nid)

        claim = _claim_row(
            source_name=cl_source_name,
            source_sha256=cl_source_sha,
            source_system="courtlistener_person",
            source_identifier=cl_id,
            raw_value=cl_id,
            holder=("fjc", fjc_nid),
            claim_source=row["method_version"],
            locator=row["locator"],
            valid_from=row["valid_from"],
            valid_through=row["valid_through"],
        )
        if claim["claim_id"] not in seen_claim_ids:
            seen_claim_ids.add(claim["claim_id"])
            result.bridge_claims.append(claim)

        if spine_fjc is not None and fjc_nid not in spine_fjc:
            result.stats["cl_fjc_bridge:fjc_not_in_spine"] += 1
            continue

        judgement_aud, judgement_ruling = _resolve_target_audience(
            fjc_nid, row["audience"], row["audience_ruling"], fjc_audience_by_nid
        )
        result.fjc_cl_identifiers.append({
            "entity_kind": "person",
            "target_system": "fjc",
            "target_identifier": fjc_nid,
            "source_system": "courtlistener_person",
            "source_identifier": cl_id,
            "valid_from": row["valid_from"],
            "valid_through": row["valid_through"],
            "method_version": row["method_version"],
            "locator": row["locator"],
            "source_name": cl_source_name,
            "source_sha256": cl_source_sha,
        })
        left, right = sorted((("courtlistener_person", cl_id), ("fjc", fjc_nid)))
        result.fjc_cl_judgements.append({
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
            "source": cl_source_name,
            "audience": judgement_aud,
            "audience_ruling": judgement_ruling,
        })
        result.stats["cl_fjc_bridge:ready"] += 1

    # 2. SCDB Supreme Court -> FJC E1 bridge records (with Hughes once_per_entity validity bounds).
    scdb_source_name = bundle.source_name_by_table["scdb_scotus_bridge"]
    scdb_source_sha = bundle.source_sha_by_table["scdb_scotus_bridge"]
    current_scdb_by_fjc: dict[str, list[str]] = defaultdict(list)
    for row in bundle.scdb_scotus_bridge.to_pylist():
        fjc_nid = row["fjc_nid"]
        scdb_id, scdb_err = _validate_scdb_justice_id(row["scdb_justice_id"])
        if scdb_id is None:
            raise ValueError(f"Invalid scdb_justice_id in scdb_scotus_bridge bundle: {scdb_err}")
        if row["valid_through"] is None:
            current_scdb_by_fjc[fjc_nid].append(scdb_id)

        claim = _claim_row(
            source_name=scdb_source_name,
            source_sha256=scdb_source_sha,
            source_system="scdb_justice",
            source_identifier=scdb_id,
            raw_value=scdb_id,
            holder=("fjc", fjc_nid),
            claim_source=row["method_version"],
            locator=row["locator"],
            valid_from=row["valid_from"],
            valid_through=row["valid_through"],
            upstream_status="historical non-consecutive tenure" if row["valid_through"] is not None else None,
        )
        if claim["claim_id"] not in seen_claim_ids:
            seen_claim_ids.add(claim["claim_id"])
            result.bridge_claims.append(claim)

        if spine_fjc is not None and fjc_nid not in spine_fjc:
            result.stats["scdb_scotus_bridge:fjc_not_in_spine"] += 1
            continue

        judgement_aud, judgement_ruling = _resolve_target_audience(
            fjc_nid, row["audience"], row["audience_ruling"], fjc_audience_by_nid
        )
        result.fjc_scdb_identifiers.append({
            "entity_kind": "person",
            "target_system": "fjc",
            "target_identifier": fjc_nid,
            "source_system": "scdb_justice",
            "source_identifier": scdb_id,
            "valid_from": row["valid_from"],
            "valid_through": row["valid_through"],
            "method_version": row["method_version"],
            "locator": row["locator"],
            "source_name": scdb_source_name,
            "source_sha256": scdb_source_sha,
        })
        left, right = sorted((("fjc", fjc_nid), ("scdb_justice", scdb_id)))
        result.fjc_scdb_judgements.append({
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
            "source": scdb_source_name,
            "audience": judgement_aud,
            "audience_ruling": judgement_ruling,
        })
        result.stats["scdb_scotus_bridge:ready"] += 1

    if scdb_clashes := {nid: ids for nid, ids in current_scdb_by_fjc.items() if len(ids) > 1}:
        raise ValueError(f"SCDB once_per_entity guard failed on loaded bundle: {scdb_clashes}")

    # 3. Spine-wide anti-duplication guard (P0-1 + P1-3) over `non_a3_people` against existing `fjc` + `bioguide`.
    non_a3_source_name = bundle.source_name_by_table["non_a3_people"]
    non_a3_source_sha = bundle.source_sha_by_table["non_a3_people"]
    spine_by_last, spine_fjc_all = _normalize_spine_people(existing_spine_people)
    bridged_fjc_frozen = frozenset(bridged_fjc_nids)

    non_a3_rows = bundle.non_a3_people.to_pylist()
    surviving_non_a3_rows: list[dict[str, Any]] = []
    spine_held_queue_rows: list[tuple[dict[str, Any], str]] = []

    for row in non_a3_rows:
        if spine_by_last or spine_fjc_all:
            hit = _match_existing_spine_person(
                row,
                spine_by_last=spine_by_last,
                spine_fjc_all=spine_fjc_all,
                bridged_fjc_nids=bridged_fjc_frozen,
            )
            if hit is not None:
                spine_sys, spine_id, spine_cname, match_detail = hit
                pid = row["anchor_identifier"]
                left, right = sorted((("courtlistener_person", pid), (spine_sys, spine_id)))
                locator = f"court_people.parquet#person_id={pid}->spine#{spine_sys}:{spine_id}"
                queue_id = f"rq-{_sha16(ELEVATED_HOLD_CATEGORY, 'person', *left, *right, CL_NON_A3_METHOD, locator)}"
                spine_held_queue_rows.append(
                    (
                        {
                            "queue_id": queue_id,
                            "category": ELEVATED_HOLD_CATEGORY,
                            "reason": (
                                f"CourtListener non-Article-III judge candidate matches existing spine "
                                f"{spine_sys} person by normalized name and plausible era; held to prevent duplicate minting"
                            ),
                            "entity_kind": "person",
                            "left_source_system": left[0],
                            "left_source_identifier": left[1],
                            "right_source_system": right[0],
                            "right_source_identifier": right[1],
                            "proposed": "positive",
                            "evidence_grade": None,
                            "method_version": CL_NON_A3_METHOD,
                            "locator": locator,
                            "detail": (
                                f"{row['canonical_name']} ({row['judicial_bucket']}, courts={row.get('qualifying_courts', '')}, "
                                f"start={row.get('min_start_year')}, birth={row.get('birth_year')}) "
                                f"~ spine {spine_sys}:{spine_id} ({spine_cname}); {match_detail}"
                            ),
                            "source_sha256": non_a3_source_sha,
                        },
                        ELEVATED_HOLD_RULING,
                    )
                )
                result.stats[f"non_a3_people:spine_overlap_held:{spine_sys}"] += 1
                continue
        surviving_non_a3_rows.append(row)

    # 4. Non-Article-III federal judges (`BulkRows`-ready PyArrow table + `land_people_bulk`).
    bulk_cols = [
        "anchor_system",
        "anchor_identifier",
        "source_identifier_raw",
        "canonical_name",
        "birth_year",
        "primary_role",
        "status",
        "audience",
        "locator",
    ]
    surviving_table = _table_from_rows(surviving_non_a3_rows, NON_A3_PEOPLE_SCHEMA)
    result.non_a3_candidates = surviving_table.select(bulk_cols)

    cl_pattern = system_pattern("courtlistener_person") or r"^[1-9][0-9]*$"
    all_reserved = set(reserved_identifiers) | bridged_cl_reserved
    people_landing = land_people_bulk(
        result.non_a3_candidates,
        patterns={"courtlistener_person": cl_pattern},
        reserved=all_reserved,
        allowed_roles=PERSON_PRIMARY_ROLES,
        default_audience=INTERNAL_AUDIENCE,
        source_sha256=non_a3_source_sha,
        method_version=CL_NON_A3_METHOD,
    )
    result.non_a3_people_landing = people_landing
    result.stats["non_a3_people:admitted"] = people_landing.entities.num_rows
    result.stats["non_a3_people:bulk_queue"] = len(people_landing.queue)

    # Emit one L1 claim per admitted non-A3 courtlistener_person identifier.
    admitted_ids = set(people_landing.entities["anchor_identifier"].to_pylist())
    non_a3_claim_rows = [
        _claim_row(
            source_name=non_a3_source_name,
            source_sha256=non_a3_source_sha,
            source_system="courtlistener_person",
            source_identifier=row["anchor_identifier"],
            raw_value=row["source_identifier_raw"],
            holder=None,
            claim_source=row["method_version"],
            locator=row["locator"],
        )
        for row in surviving_non_a3_rows
        if row["anchor_identifier"] in admitted_ids
    ]
    non_a3_claim_rows.sort(key=lambda row: row["claim_id"])
    result.non_a3_claims = _table_from_rows(non_a3_claim_rows, BUNDLE_CLAIMS_SCHEMA)

    # 5. Held candidates queue rows + explicit rulings (`owner-cl-elevated-judge-held`, `upstream-hold`, etc.).
    # NOTE (P1-5): Strictly emits `bundle.held_candidates` + spine-overlap holds and does NOT duplicate
    # `people_landing.queue`, which `_seed_data.py` already collects via `*bulk_ppl_landing.queue`.
    held_source_sha = bundle.source_sha_by_table["held_candidates"]
    seen_queue_ids: set[str] = set()
    for row in bundle.held_candidates.to_pylist():
        left = (row["left_source_system"], row["left_source_identifier"])
        right = (
            (row["right_source_system"], row["right_source_identifier"])
            if row["right_source_system"] is not None and row["right_source_identifier"] is not None
            else None
        )
        if right is not None:
            left, right = sorted((left, right))
        queue_id = f"rq-{_sha16(row['category'], row['entity_kind'], *left, *(right or (None, None)), row['method_version'], row['locator'])}"
        if queue_id in seen_queue_ids:
            continue
        seen_queue_ids.add(queue_id)
        result.held_queue.append({
            "queue_id": queue_id,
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
            "source_sha256": held_source_sha,
        })
        if row["ruling"]:
            result.held_decided[queue_id] = row["ruling"]
        result.stats[f"held_queue:{row['category']}"] += 1

    for qrow, ruling in spine_held_queue_rows:
        if qrow["queue_id"] not in seen_queue_ids:
            seen_queue_ids.add(qrow["queue_id"])
            result.held_queue.append(qrow)
            result.held_decided[qrow["queue_id"]] = ruling
            result.stats[f"held_queue:{qrow['category']}"] += 1

    result.held_queue.sort(key=lambda row: row["queue_id"])
    result.bridge_claims.sort(key=lambda row: row["claim_id"])
    return result


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for fetching pinned upstream Parquets and building the CL-SCDB bundle."""
    parser = argparse.ArgumentParser(
        description="Fetch pinned FJC/CourtListener/SCDB Parquets and build the CL-SCDB judicial bundle."
    )
    parser.add_argument(
        "--bundle-dir",
        type=Path,
        required=True,
        help="Target CL-SCDB acquisition directory (creates raw/, out/, and RECEIPTS.json).",
    )
    parser.add_argument(
        "--fetch",
        action="store_true",
        help="Download missing or unverified upstream Parquets from data.spicygov.ai with explicit User-Agent.",
    )
    parser.add_argument(
        "--force-fetch",
        action="store_true",
        help="Re-download all seven upstream Parquets even if already cached with matching SHA-256.",
    )
    parser.add_argument(
        "--no-verify-pins",
        action="store_true",
        help="Skip upstream SHA-256 pin verification (intended only for synthetic test fixtures).",
    )
    args = parser.parse_args(argv)

    bundle_dir = args.bundle_dir.expanduser().resolve()
    raw_dir = bundle_dir / "raw"
    output_dir = bundle_dir / "out"
    receipts_path = bundle_dir / "RECEIPTS.json"

    raw_receipts: list[dict[str, Any]] | None = None
    if args.fetch or args.force_fetch:
        raw_receipts = fetch_pinned_parquets(raw_dir, force=args.force_fetch)

    summary = build_courtlistener_scdb_bundle(
        raw_dir,
        output_dir,
        receipts_path=receipts_path,
        raw_receipts=raw_receipts,
        verify_pins=not args.no_verify_pins,
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
