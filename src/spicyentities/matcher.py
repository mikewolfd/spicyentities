"""Splink (MIT, DuckDB backend) civic person matcher and clean-room anti-chaining graph gate (ss-oiux Pillar 4).

Architecture:
1. Normalized feature projection (`PersonMatchInput`, `NameNormalizer` protocol, `StdlibPersonNameNormalizer`):
   projects raw civic person records into structured name, suffix, initial, organization, geographic, and
   temporal features. Pluggable so `spicy_docs_persons` drops in cleanly once vendored in RefSpec.
2. Splink DuckDB Fellegi-Sunter scorer (`score_pairs_splink`):
   runs Splink (`DuckDBAPI`, PyArrow-native, MIT) with term-frequency adjustments on name/org columns,
   composite correlated comparison levels (bundling `effective_given + last + suffix` and `state + org_norm`),
   and disjunctive multi-pass blocking rules (never single-key blocking, never hard-DOB blocking — preserving
   corrupted-DOB cases like Heffernan `icpsr=4279`). Emits a deterministic `MatchRunManifest`.
3. Clean-room anti-chaining post-Splink graph gate (`apply_anti_chaining_gate`):
   replaces raw single-linkage connected components and arbitrary `OVERSIZE_FLAG_NODES` thresholds with:
   - Hard Cannot-Link Layer: refuses ledger negatives, `once_per_entity` system collisions, generational
     suffix conflicts (`Jr.` vs `Sr.`, `II` vs `III`), explicit middle-name/initial conflicts, impossible
     birth-year/temporal gaps (with corrupted-DOB tolerance strictly gated on exact multi-anchor
     corroboration, never name-only), and mixed-record / shared-ticket guards.
   - 1:1 Optimal Bipartite Assignment (`solve_bipartite_assignment`): maximum-weight Hungarian assignment for
     `link_only` runs between `once_per_entity` registries, with margin `delta` abstention routing competing
     targets to `review_queue` as `AMBIGUOUS`.
   - Articulation-Point / Bridge & Transitive Cannot-Link Gate (on every `|V| >= 3` component): iteratively
     cuts transitive cannot-link violations (`A~B`, `B~C`, `cannot_link(A, C)`) and low-margin or
     temporally implausible bridge edges (Tarjan's algorithm), routing cut edges to `review_queue`.
4. Ambiguity-aware sub-stratification (`assign_audit_stratum`):
   tags every accepted pair by `(match_weight_band x candidate_ambiguity)` so Wave 3B precision audits
   concentrate manual labels where ambiguity lives.
"""

from __future__ import annotations

import importlib.metadata
import json
import math
import re
import unicodedata
from collections import defaultdict, deque
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from hashlib import sha256
from typing import Any, Literal, Protocol

import duckdb
import pyarrow as pa
import spicy_docs_persons as sdp
import splink.comparison_level_library as cll
import splink.comparison_library as cl
from splink import DuckDBAPI, Linker, SettingsCreator, block_on
from splink.blocking_rule_library import CustomRule

from spicyentities.guards import PERSON_SYSTEMS, once_per_entity_systems

MATCHER_VERSION = "spicyentities-splink-person@1"

# Core registries whose IDs strictly denote one person each and may never merge two distinct values.
# Derived dynamically from RefSpec-backed guards.once_per_entity_systems() & guards.PERSON_SYSTEMS
# (includes bioguide, fjc, courtlistener_person, scdb_justice, nppes, sec_person, wikidata, etc.;
# excludes bonica_rid so DIME split-rid reconciliation stays opt-in).
DEFAULT_ONCE_PER_ENTITY_SYSTEMS: frozenset[str] = frozenset(
    (set(once_per_entity_systems()) & set(PERSON_SYSTEMS)) - {"bonica_rid"}
)

# Unambiguous generational suffixes (never middle initials).
_EXPLICIT_SUFFIX_MAP: Mapping[str, str] = {
    "jr": "jr",
    "junior": "jr",
    "sr": "sr",
    "senior": "sr",
    "2nd": "ii",
    "3rd": "iii",
    "4th": "iv",
    "5th": "v",
}

# Multi-character Roman numeral suffixes safe in trailing or comma-leading DIME position ("humphrey, iii hubert h").
_ROMAN_MULTI_SUFFIX_MAP: Mapping[str, str] = {
    "ii": "ii",
    "iii": "iii",
    "iv": "iv",
}

# Trailing-only suffixes that could collide with middle initials ("V.") or street/unit numbers if parsed mid-name.
_TRAILING_ONLY_SUFFIX_MAP: Mapping[str, str] = {
    "v": "v",
    "2": "ii",
    "3": "iii",
    "4": "iv",
}

_ALL_TRAILING_SUFFIX_MAP: Mapping[str, str] = {
    **_EXPLICIT_SUFFIX_MAP,
    **_ROMAN_MULTI_SUFFIX_MAP,
    **_TRAILING_ONLY_SUFFIX_MAP,
}

_HONORIFIC_TOKENS: frozenset[str] = frozenset({
    "hon",
    "honorable",
    "rep",
    "representative",
    "sen",
    "senator",
    "judge",
    "justice",
    "dr",
    "mr",
    "mrs",
    "ms",
    "miss",
    "rev",
    "reverend",
    "reverand",
    "prof",
    "professor",
    "gov",
    "governor",
    "amb",
    "ambassador",
    "gen",
    "col",
    "capt",
    "lt",
    "sgt",
    "hrm",
    "esq",
    "md",
    "phd",
    "jd",
})

_TICKET_ROLE_RE = re.compile(r"\b(vice\s+pres(?:ident)?|running\s+mate)\b", re.IGNORECASE)
_PAREN_RE = re.compile(r"\([^)]*\)")
_SURNAME_PARTICLES: frozenset[str] = frozenset({
    "van",
    "vander",
    "von",
    "de",
    "del",
    "della",
    "di",
    "da",
    "du",
    "la",
    "le",
    "st",
    "saint",
    "mc",
    "mac",
    "o",
    "san",
    "santa",
})

# Conservative US civic given-name canonicalization for blocking and soft comparison.
_NICKNAME_MAP: Mapping[str, str] = {
    "al": "albert",
    "alex": "alexander",
    "andy": "andrew",
    "barb": "barbara",
    "becky": "rebecca",
    "ben": "benjamin",
    "beth": "elizabeth",
    "bill": "william",
    "billy": "william",
    "bob": "robert",
    "bobby": "robert",
    "charlie": "charles",
    "chris": "christopher",
    "chuck": "charles",
    "cindy": "cynthia",
    "dan": "daniel",
    "danny": "daniel",
    "dave": "david",
    "deb": "deborah",
    "debbie": "deborah",
    "dick": "richard",
    "don": "donald",
    "ed": "edward",
    "eddie": "edward",
    "greg": "gregory",
    "jack": "john",
    "jeff": "jeffrey",
    "jerry": "gerald",
    "jim": "james",
    "jimmy": "james",
    "joe": "joseph",
    "joey": "joseph",
    "jon": "jonathan",
    "kate": "katherine",
    "kathy": "katherine",
    "ken": "kenneth",
    "larry": "lawrence",
    "liz": "elizabeth",
    "maggie": "margaret",
    "matt": "matthew",
    "mike": "michael",
    "nick": "nicholas",
    "pat": "patrick",
    "peggy": "margaret",
    "phil": "philip",
    "rick": "richard",
    "rob": "robert",
    "ron": "ronald",
    "sam": "samuel",
    "steve": "stephen",
    "sue": "susan",
    "ted": "edward",
    "tim": "timothy",
    "tom": "thomas",
    "tony": "anthony",
    "will": "william",
}


def _strip_accents_lower(text: str) -> str:
    nfd = unicodedata.normalize("NFD", unicodedata.normalize("NFC", text).lower())
    stripped = "".join(ch for ch in nfd if not unicodedata.combining(ch))
    return unicodedata.normalize("NFC", stripped)


def _clean_text_tokens(text: str) -> list[str]:
    cleaned = _strip_accents_lower(text)
    # Collapse internal apostrophes (`d'esposito` -> `desposito`) before tokenizing on non-alnum.
    cleaned = re.sub(r"['\u2019]", "", cleaned)
    cleaned = re.sub(r"[^\w\s]", " ", cleaned)
    cleaned = cleaned.replace("_", " ")
    return [tok for tok in cleaned.split() if tok]


def _normalize_org(org: str | None, chamber: str | None = None) -> str:
    parts = [p for p in (org, chamber) if p and p.strip()]
    if not parts:
        return ""
    tokens = _clean_text_tokens(" ".join(parts))
    return " ".join(tokens)


def _normalize_state(state: str | None) -> str:
    if not state:
        return ""
    return re.sub(r"[^A-Z]", "", state.strip().upper())[:2]


def _jaro_winkler(a: str, b: str) -> float:
    """Pure-Python Jaro-Winkler similarity in [0.0, 1.0] (used in post-Splink checks, zero extra deps)."""
    if a == b:
        return 1.0
    la, lb = len(a), len(b)
    if la == 0 or lb == 0:
        return 0.0
    match_dist = max(0, max(la, lb) // 2 - 1)
    a_matched = [False] * la
    b_matched = [False] * lb
    matches = 0
    for i in range(la):
        lo = max(0, i - match_dist)
        hi = min(lb, i + match_dist + 1)
        for j in range(lo, hi):
            if not b_matched[j] and a[i] == b[j]:
                a_matched[i] = True
                b_matched[j] = True
                matches += 1
                break
    if matches == 0:
        return 0.0
    transpositions = 0
    k = 0
    for i in range(la):
        if a_matched[i]:
            while not b_matched[k]:
                k += 1
            if a[i] != b[k]:
                transpositions += 1
            k += 1
    jaro = (matches / la + matches / lb + (matches - transpositions / 2) / matches) / 3.0
    prefix = 0
    for ca, cb in zip(a[:4], b[:4]):
        if ca == cb:
            prefix += 1
        else:
            break
    return jaro + 0.1 * prefix * (1.0 - jaro)


@dataclass(frozen=True, slots=True)
class NormalizedPersonName:
    """Structured civic person name projection produced by a `NameNormalizer`."""

    first: str
    middle: str
    effective_given: str
    given_canon: str
    last: str
    last_compact: str
    last_canon: str
    suffix: str
    is_initial_only_given: bool
    has_ticket_role_marker: bool = False
    is_non_person: bool = False
    all_tokens: tuple[str, ...] = ()

    @property
    def middle_initial(self) -> str:
        return self.middle[0] if self.middle else ""

    @property
    def full_name_key(self) -> str:
        parts = [p for p in (self.effective_given, self.last_compact, self.suffix) if p]
        return " ".join(parts)

    @property
    def given_prefix3(self) -> str:
        return self.given_canon[:3] if self.given_canon else ""

    @property
    def last_prefix4(self) -> str:
        return self.last_compact[:4] if self.last_compact else ""


class NameNormalizer(Protocol):
    """Pluggable name normalizer protocol (satisfied by stdlib default or vendored `spicy_docs_persons`)."""

    version: str

    def normalize(self, raw_name: str) -> NormalizedPersonName: ...


class StdlibPersonNameNormalizer:
    """Clean-room stdlib civic person name normalizer handling Bioguide, Voteview, FJC, DIME, and LDA formats."""

    version: str = "stdlib-person-name@1"

    def normalize(self, raw_name: str) -> NormalizedPersonName:
        text = (raw_name or "").strip()
        has_ticket_marker = bool(_TICKET_ROLE_RE.search(text))
        # Strip role phrases ("vice president", "vice pres") and parenthetical nicknames ("(Scoop)", "(Maggie)").
        no_role = _TICKET_ROLE_RE.sub(" ", text)
        no_paren = _PAREN_RE.sub(" ", no_role).strip()

        suffix = ""
        first = ""
        middle = ""
        last = ""

        if "," in no_paren:
            # Handle "LAST, FIRST MIDDLE, SUFFIX", "LAST, FIRST MIDDLE SUFFIX", or DIME "LAST, SUFFIX FIRST MIDDLE".
            parts = [p.strip() for p in no_paren.split(",") if p.strip()]
            raw_last_tokens = _clean_text_tokens(parts[0])

            # Trailing comma parts beyond part 1 (e.g. "BARTLETT, Dewey Follett, Sr." or "Smith, John V., Jr.")
            # sit in explicit suffix position.
            comma_suffix_tokens: list[str] = []
            for p in parts[2:]:
                comma_suffix_tokens.extend(_clean_text_tokens(p))
            for tok in comma_suffix_tokens:
                if tok in _ALL_TRAILING_SUFFIX_MAP:
                    if not suffix:
                        suffix = _ALL_TRAILING_SUFFIX_MAP[tok]

            # Filter honorifics from surname tokens; only pop trailing explicit/multi-Roman suffixes on surname.
            filtered_last = [tok for tok in raw_last_tokens if tok not in _HONORIFIC_TOKENS]
            while len(filtered_last) > 1 and filtered_last[-1] in _EXPLICIT_SUFFIX_MAP:
                tok = filtered_last.pop()
                if not suffix:
                    suffix = _EXPLICIT_SUFFIX_MAP[tok]

            # Process parts[1] (given + middle + optional leading/trailing suffix).
            # Never swallow single-letter middle initial "V." / "v" inside parts[1]!
            raw_given_part = parts[1] if len(parts) > 1 else ""
            given_tokens = [tok for tok in _clean_text_tokens(raw_given_part) if tok not in _HONORIFIC_TOKENS]

            # DIME comma-leading suffix (e.g. "humphrey, iii hubert h"): only explicit or multi-char Roman numerals.
            comma_leading_map = {**_EXPLICIT_SUFFIX_MAP, **_ROMAN_MULTI_SUFFIX_MAP}
            while len(given_tokens) > 1 and given_tokens[0] in comma_leading_map:
                tok = given_tokens.pop(0)
                if not suffix:
                    suffix = comma_leading_map[tok]

            # Trailing suffixes at the end of parts[1] (e.g. "barnard, david j jr jr", "jones, walter b iii").
            # Exclude single-letter "v" here so "Smith, John V." / "Smith, John V" keeps V as middle initial!
            while len(given_tokens) > 1 and given_tokens[-1] in comma_leading_map:
                tok = given_tokens.pop()
                if not suffix:
                    suffix = comma_leading_map[tok]

            last = " ".join(filtered_last)
            if given_tokens:
                first = given_tokens[0]
                if len(given_tokens) > 1:
                    middle = " ".join(given_tokens[1:])
        else:
            # Non-comma "FIRST [MIDDLE...] LAST [SUFFIX...]":
            # Only recognize generational suffixes in trailing position AFTER the surname (never mid-name, so
            # "John V. Smith" and "John V. Smith Jr." ALWAYS preserve "v" as middle initial!).
            raw_stripped = no_paren.strip()
            ends_with_period = raw_stripped.endswith(".")
            tokens = [tok for tok in _clean_text_tokens(raw_stripped) if tok not in _HONORIFIC_TOKENS]

            while len(tokens) >= 3:
                tail = tokens[-1]
                if tail in _EXPLICIT_SUFFIX_MAP or tail in _ROMAN_MULTI_SUFFIX_MAP:
                    tokens.pop()
                    if not suffix:
                        suffix = _ALL_TRAILING_SUFFIX_MAP[tail]
                elif tail in _TRAILING_ONLY_SUFFIX_MAP and not ends_with_period and not suffix:
                    # Bare "V" / "2" / "3" / "4" strictly at end without a trailing period (e.g. "John Smith V").
                    tokens.pop()
                    suffix = _TRAILING_ONLY_SUFFIX_MAP[tail]
                else:
                    break
                ends_with_period = False

            if len(tokens) == 1:
                last = tokens[0]
            elif len(tokens) >= 2:
                first = tokens[0]
                # Preserve leading surname particle ("Guy Adrian Vander Jagt" -> last="vander jagt").
                last_start = len(tokens) - 1
                while last_start > 1 and tokens[last_start - 1] in _SURNAME_PARTICLES:
                    last_start -= 1
                last = " ".join(tokens[last_start:])
                if last_start > 1:
                    middle = " ".join(tokens[1:last_start])

        # Effective given name: if first is a single-letter initial and middle has a full name ("J. Edgar Hoover"),
        # promote the first non-initial middle token to effective_given AND shift it out of middle so
        # "J. Edgar Hoover" vs "Edgar A. Hoover" does not produce a false middle_name_conflict (P1 #6).
        middle_parts = middle.split() if middle else []
        if len(first) == 1 and middle_parts and len(middle_parts[0]) > 1:
            effective_given = middle_parts[0]
            remaining_middle_parts = middle_parts[1:]
            middle = " ".join(remaining_middle_parts)
            is_initial_only = False
        else:
            effective_given = first
            remaining_middle_parts = middle_parts
            is_initial_only = bool(effective_given) and len(effective_given) == 1

        given_canon = _NICKNAME_MAP.get(effective_given, effective_given)
        last_compact = re.sub(r"\s+", "", last)
        last_canon = _NICKNAME_MAP.get(last_compact, last_compact)
        all_tokens = tuple(
            dict.fromkeys(
                t
                for t in (*first.split(), effective_given, *remaining_middle_parts, *last.split(), last_compact)
                if t
            )
        )

        return NormalizedPersonName(
            first=first,
            middle=middle,
            effective_given=effective_given,
            given_canon=given_canon,
            last=last,
            last_compact=last_compact,
            last_canon=last_canon,
            suffix=suffix,
            is_initial_only_given=is_initial_only,
            has_ticket_role_marker=has_ticket_marker,
            all_tokens=all_tokens,
        )


_DIME_LEADING_SUFFIX_RE = re.compile(
    r"^([^,]+),\s*(jr|sr|ii|iii|iv)\.?(?:,\s*|\s+)([A-Za-z].*)$",
    re.IGNORECASE,
)


def _canonical_given_via_sdp(token: str) -> str:
    """Canonicalize unambiguous nicknames via `spicy_docs_persons` without collapsing ambiguous nicknames.

    For unambiguous nicknames (`"bob"` -> `{"robert"}`), returns the unique formal target.
    For ambiguous nicknames (`"ted"` -> `{"edward", "theodore"}`, `"chris"` -> `{"christina", ...}`),
    keeps the folded token so sibling nicknames (`"ted"` vs `"ned"`) never falsely equate on `given_canon`.
    """
    if not token:
        return ""
    cands = sdp.canonical_given_names(token)
    if len(cands) == 1:
        return next(iter(cands))
    return token


class SpicyDocsPersonsNormalizer:
    """Default civic person-name normalizer delegating to vendored `spicy-docs-persons` (ss-oiux Wave 1).

    Preserves P0/P1 invariants:
    - Middle initial `"V."` stays in `middle` (`"John V. Smith"`, `"John V. Smith Jr."`, `"Smith, John V."`).
    - When `effective_given` promotes the leading middle token (`"J. Edgar Hoover"` -> `effective_given='edgar'`),
      the promoted token is shifted out of `middle` so `"J. Edgar Hoover"` vs `"Edgar A. Hoover"` never conflicts.
    - DIME comma-leading generational suffixes (`"humphrey, iii hubert h"`) and running-mate role markers
      (`"bentsen, lloyd m jr vice president"`) normalize cleanly while preserving `has_ticket_role_marker`.
    """

    version: str = f"spicy-docs-persons@{sdp.__version__}:{sdp.nickname_table_sha256()[:12]}"

    def normalize(self, raw_name: str) -> NormalizedPersonName:
        text = (raw_name or "").strip()
        has_ticket_marker = bool(_TICKET_ROLE_RE.search(text))
        prepped = _TICKET_ROLE_RE.sub(" ", text).strip()
        if m := _DIME_LEADING_SUFFIX_RE.match(prepped):
            prepped = f"{m.group(1)}, {m.group(3)}, {m.group(2)}"

        parsed = sdp.normalize_person_name(prepped)
        is_non_person = bool(parsed.is_non_person or sdp.is_non_person_or_error_name(prepped))

        first = parsed.first
        effective_given = parsed.effective_given
        middle_parts = parsed.middle.split() if parsed.middle else []
        if len(first) == 1 and middle_parts and middle_parts[0] == effective_given and len(effective_given) > 1:
            remaining_middle_parts = middle_parts[1:]
            middle = " ".join(remaining_middle_parts)
        else:
            remaining_middle_parts = middle_parts
            middle = parsed.middle

        last = parsed.last
        last_compact = re.sub(r"\s+", "", last)
        given_canon = _canonical_given_via_sdp(effective_given)
        last_canon = _canonical_given_via_sdp(last_compact)
        all_tokens = tuple(
            dict.fromkeys(
                t
                for t in (*first.split(), effective_given, *remaining_middle_parts, *last.split(), last_compact)
                if t
            )
        )

        return NormalizedPersonName(
            first=first,
            middle=middle,
            effective_given=effective_given,
            given_canon=given_canon,
            last=last,
            last_compact=last_compact,
            last_canon=last_canon,
            suffix=parsed.suffix,
            is_initial_only_given=parsed.is_initial_only_given,
            has_ticket_role_marker=has_ticket_marker,
            is_non_person=is_non_person,
            all_tokens=all_tokens,
        )


def load_default_normalizer() -> NameNormalizer:
    """Return the active person-name normalizer (`SpicyDocsPersonsNormalizer` backed by `spicy-docs-persons`)."""
    return SpicyDocsPersonsNormalizer()


@dataclass(frozen=True, slots=True)
class PersonMatchInput:
    """Normalized input record for civic person matching across Wave 2/3/4 registries."""

    record_id: str
    system: str
    source_id: str
    name: str
    org: str | None = None
    state: str | None = None
    chamber: str | None = None
    active_start_year: int | None = None
    active_end_year: int | None = None
    birth_year: int | None = None
    external_ids: Mapping[str, str] = field(default_factory=dict)
    once_per_entity_systems: frozenset[str] = field(default_factory=frozenset)
    is_mixed_record: bool = False
    is_shared_ticket: bool = False


@dataclass(frozen=True, slots=True)
class ProjectedPersonRecord:
    """Materialized feature projection of one `PersonMatchInput` row ready for Splink and graph gating."""

    record_id: str
    system: str
    source_id: str
    raw_name: str
    first: str
    middle: str
    middle_initial: str
    effective_given: str
    given_canon: str
    given_prefix3: str
    last: str
    last_compact: str
    last_canon: str
    last_prefix4: str
    full_name_key: str
    suffix: str
    is_initial_only_given: bool
    has_ticket_role_marker: bool
    is_non_person: bool
    all_tokens: tuple[str, ...]
    org_norm: str
    state: str
    active_start_year: int | None
    active_end_year: int | None
    birth_year: int | None
    shared_corrob_id: str | None
    shared_authority_id: str | None
    corroboration_keys: frozenset[tuple[str, str]]
    external_ids: Mapping[str, str]
    once_per_entity_systems: frozenset[str]
    is_mixed_record: bool
    is_shared_ticket: bool


_CORROB_BLOCK_PRIORITY: tuple[str, ...] = (
    "fec_candidate",
    "bioguide",
    "icpsr",
    "fjc",
    "courtlistener_person",
    "scdb_justice",
    "nppes",
    "sec_person",
)
_AUTH_PRIORITY: tuple[str, ...] = (
    "bioguide",
    "fjc",
    "courtlistener_person",
    "scdb_justice",
)


def project_person_record(
    record: PersonMatchInput,
    normalizer: NameNormalizer | None = None,
    *,
    once_per_entity_systems: frozenset[str] | None = None,
) -> ProjectedPersonRecord:
    """Project a `PersonMatchInput` into Splink + anti-chaining features."""
    norm = load_default_normalizer() if normalizer is None else normalizer
    parsed = norm.normalize(record.name)
    org_norm = _normalize_org(record.org, record.chamber)
    state = _normalize_state(record.state)
    norm_sys = record.system.strip().lower()
    norm_src_id = record.source_id.strip()
    norm_ext: dict[str, str] = {
        k.strip().lower(): v.strip()
        for k, v in record.external_ids.items()
        if k and k.strip() and v and v.strip()
    }
    rec_once = frozenset(s.strip().lower() for s in record.once_per_entity_systems if s and s.strip())
    effective_once = (
        (DEFAULT_ONCE_PER_ENTITY_SYSTEMS if once_per_entity_systems is None else once_per_entity_systems) | rec_once
    )

    # Include primary `(system, source_id)` alongside `external_ids` for multi-key corroboration and blocking (P1 #5).
    id_map: dict[str, str] = {**norm_ext}
    if norm_sys and norm_src_id:
        id_map.setdefault(norm_sys, norm_src_id)
    corrob_keys: set[tuple[str, str]] = set(norm_ext.items())
    if norm_sys and norm_src_id:
        corrob_keys.add((norm_sys, norm_src_id))

    # Optional secondary/primary blocking key; NEVER trusted without name/cannot-link verification.
    shared_corrob: str | None = None
    for key_sys in _CORROB_BLOCK_PRIORITY:
        if val := id_map.get(key_sys):
            shared_corrob = f"{key_sys}:{val}"
            break
    shared_authority: str | None = None
    ordered_auth = (*_AUTH_PRIORITY, *sorted(effective_once - set(_AUTH_PRIORITY)))
    for key_sys in ordered_auth:
        if key_sys in effective_once and (val := id_map.get(key_sys)):
            shared_authority = f"{key_sys}:{val}"
            break

    return ProjectedPersonRecord(
        record_id=record.record_id,
        system=norm_sys,
        source_id=norm_src_id,
        raw_name=record.name,
        first=parsed.first,
        middle=parsed.middle,
        middle_initial=parsed.middle_initial,
        effective_given=parsed.effective_given,
        given_canon=parsed.given_canon,
        given_prefix3=parsed.given_prefix3,
        last=parsed.last,
        last_compact=parsed.last_compact,
        last_canon=parsed.last_canon,
        last_prefix4=parsed.last_prefix4,
        full_name_key=parsed.full_name_key,
        suffix=parsed.suffix,
        is_initial_only_given=parsed.is_initial_only_given,
        has_ticket_role_marker=parsed.has_ticket_role_marker,
        is_non_person=parsed.is_non_person,
        all_tokens=parsed.all_tokens,
        org_norm=org_norm,
        state=state,
        active_start_year=record.active_start_year,
        active_end_year=record.active_end_year,
        birth_year=record.birth_year,
        shared_corrob_id=shared_corrob,
        shared_authority_id=shared_authority,
        corroboration_keys=frozenset(corrob_keys),
        external_ids=norm_ext,
        once_per_entity_systems=rec_once,
        is_mixed_record=record.is_mixed_record,
        is_shared_ticket=record.is_shared_ticket,
    )


def _records_to_arrow(records: Sequence[ProjectedPersonRecord]) -> pa.Table:
    return pa.table({
        "unique_id": pa.array([r.record_id for r in records], type=pa.string()),
        "system": pa.array([r.system for r in records], type=pa.string()),
        "source_id": pa.array([r.source_id for r in records], type=pa.string()),
        "effective_given": pa.array([r.effective_given or None for r in records], type=pa.string()),
        "given_canon": pa.array([r.given_canon or None for r in records], type=pa.string()),
        "given_prefix3": pa.array([r.given_prefix3 or None for r in records], type=pa.string()),
        "middle_initial": pa.array([r.middle_initial or None for r in records], type=pa.string()),
        "last_compact": pa.array([r.last_compact or None for r in records], type=pa.string()),
        "last_canon": pa.array([r.last_canon or None for r in records], type=pa.string()),
        "last_prefix4": pa.array([r.last_prefix4 or None for r in records], type=pa.string()),
        "full_name_key": pa.array([r.full_name_key or None for r in records], type=pa.string()),
        "suffix": pa.array([r.suffix or None for r in records], type=pa.string()),
        "org_norm": pa.array([r.org_norm or None for r in records], type=pa.string()),
        "state": pa.array([r.state or None for r in records], type=pa.string()),
        "birth_year": pa.array([r.birth_year for r in records], type=pa.int64()),
        "active_start_year": pa.array([r.active_start_year for r in records], type=pa.int64()),
        "active_end_year": pa.array([r.active_end_year for r in records], type=pa.int64()),
        "shared_corrob_id": pa.array([r.shared_corrob_id for r in records], type=pa.string()),
        "shared_authority_id": pa.array([r.shared_authority_id for r in records], type=pa.string()),
    })


@dataclass(frozen=True, slots=True)
class MatcherConfig:
    """Configuration for Splink Fellegi-Sunter scoring, anti-chaining graph gating, and audit stratification."""

    mode: Literal["dedupe_only", "link_only"] = "dedupe_only"
    accept_weight_threshold: float = 7.5
    review_weight_threshold: float = 2.5
    high_weight_threshold: float = 12.0
    bipartite_margin: float = 2.0
    high_margin: float = 4.0
    bridge_min_margin: float = 3.0
    max_birth_year_diff: int = 2
    corrupted_dob_max_diff: int = 12
    max_career_span_years: int = 65
    max_career_gap_years: int = 45
    once_per_entity_systems: frozenset[str] = DEFAULT_ONCE_PER_ENTITY_SYSTEMS
    enforce_bipartite_in_link_only: bool = True
    require_corroboration_for_auto_accept: bool = True
    train_em: bool = False
    min_em_records: int = 1_000
    em_seed: int = 42
    probability_two_random_records_match: float = 0.001
    term_frequency_adjustments: bool = True
    enable_community_refinement: bool = False
    community_min_component_size: int = 4
    community_resolution: float = 1.0
    community_min_modularity_gain: float = 1e-6
    community_min_split_modularity: float = 0.0
    community_min_internal_density_ratio: float = 0.25
    community_max_levels: int = 8
    community_max_iterations: int = 32


@dataclass(frozen=True, slots=True)
class ScoredCandidatePair:
    """One Splink-scored candidate pair prior to or after anti-chaining gating."""

    left_id: str
    right_id: str
    match_weight: float
    match_probability: float
    left_system: str
    left_source_id: str
    right_system: str
    right_source_id: str
    has_corroboration: bool = False


@dataclass(frozen=True, slots=True)
class AcceptedMatch:
    """An accepted match surviving Splink scoring + hard cannot-link + bipartite + anti-chaining gates."""

    left_id: str
    right_id: str
    left_system: str
    left_source_id: str
    right_system: str
    right_source_id: str
    match_weight: float
    match_probability: float
    audit_stratum: str
    margin: float | None = None
    competing_candidates: int = 0
    has_corroboration: bool = False


@dataclass(frozen=True, slots=True)
class ReviewQueueItem:
    """A candidate pair routed to human/blind review rather than auto-merged."""

    left_id: str
    right_id: str
    left_system: str
    left_source_id: str
    right_system: str
    right_source_id: str
    match_weight: float
    match_probability: float
    status: Literal[
        "AMBIGUOUS",
        "REVIEW",
        "CUT_BRIDGE",
        "CUT_TRANSITIVE_CONFLICT",
        "CUT_COMMUNITY",
        "BLOCKED_CANNOT_LINK",
    ]
    reason: str
    detail: str = ""
    # A transitive conflict can cut a different edge on the path.
    trigger_left_id: str | None = None
    trigger_right_id: str | None = None


@dataclass(frozen=True, slots=True)
class CommunityRefinementResult:
    """Result of deterministic pure-Python Louvain/Leiden modularity & connectedness refinement."""

    communities: tuple[tuple[str, ...], ...]
    cut_edges: tuple[tuple[str, str], ...]
    modularity_before: float
    modularity_after: float
    levels_run: int


@dataclass(frozen=True, slots=True)
class MatchRunManifest:
    """Deterministic provenance manifest emitted on every matcher run."""

    matcher_version: str
    splink_version: str
    duckdb_version: str
    normalizer_version: str
    mode: str
    config_digest: str
    term_frequency_adjustments: bool
    em_trained: bool
    accept_weight_threshold: float
    review_weight_threshold: float
    bipartite_margin: float
    bridge_min_margin: float
    input_left_count: int
    input_right_count: int
    scored_pairs_count: int
    accepted_count: int
    review_queue_count: int
    rejected_cannot_link_count: int
    cluster_count: int


@dataclass(slots=True)
class MatchResult:
    """Full output of `PersonMatcher.run(...)`."""

    accepted: list[AcceptedMatch]
    review_queue: list[ReviewQueueItem]
    rejected_cannot_link: list[ReviewQueueItem]
    clusters: list[tuple[str, ...]]
    scored_pairs: list[ScoredCandidatePair]
    manifest: MatchRunManifest


def _build_splink_settings(config: MatcherConfig) -> SettingsCreator:
    """Construct Splink 5.x settings with TF adjustments, composite correlated levels, and multi-pass blocking."""
    tf_full = (
        {"tf_adjustment_column": "full_name_key", "tf_adjustment_weight": 0.55}
        if config.term_frequency_adjustments
        else {}
    )
    tf_last = (
        {"tf_adjustment_column": "last_compact", "tf_adjustment_weight": 0.55}
        if config.term_frequency_adjustments
        else {}
    )
    tf_org = (
        {"tf_adjustment_column": "org_norm", "tf_adjustment_weight": 0.5}
        if config.term_frequency_adjustments
        else {}
    )

    # Composite correlated name comparison: bundles effective_given + given_canon + last_compact + suffix
    # into a single Fellegi-Sunter factor so correlated name components are never double-counted.
    name_comparison = cl.CustomComparison(
        output_column_name="name_composite",
        comparison_levels=[
            cll.NullLevel("last_compact"),
            cll.ExactMatchLevel("full_name_key").configure(
                m_probability=0.68,
                u_probability=0.0001,
                **tf_full,
            ),
            cll.And(
                cll.ExactMatchLevel("given_canon"),
                cll.ExactMatchLevel("last_compact"),
            ).configure(
                m_probability=0.16,
                u_probability=0.0003,
            ),
            cll.ColumnsReversedLevel("given_canon", "last_canon", symmetrical=True).configure(
                m_probability=0.04,
                u_probability=0.00015,
            ),
            cll.And(
                cll.JaroWinklerLevel("given_canon", 0.85),
                cll.JaroWinklerLevel("last_compact", 0.88),
            ).configure(
                m_probability=0.07,
                u_probability=0.0008,
            ),
            cll.ExactMatchLevel("last_compact").configure(
                m_probability=0.04,
                u_probability=0.008,
                **tf_last,
            ),
            cll.ElseLevel().configure(m_probability=0.01, u_probability=0.99065),
        ],
    )

    # Composite correlated context comparison: bundles once_per_entity authority key + state + org/chamber jointly.
    # Cross-system authority IDs (e.g. bioguide vs fjc) do NOT count as a mismatch penalty when state/org are null.
    context_comparison = cl.CustomComparison(
        output_column_name="context_composite",
        comparison_levels=[
            cll.CustomLevel(
                "(shared_authority_id_l IS NULL OR shared_authority_id_r IS NULL "
                "OR shared_authority_id_l <> shared_authority_id_r) "
                "AND (state_l IS NULL OR state_r IS NULL) "
                "AND (org_norm_l IS NULL OR org_norm_r IS NULL)",
                label_for_charts="Context null",
            ).configure(is_null_level=True),
            cll.ExactMatchLevel("shared_authority_id").configure(m_probability=0.35, u_probability=0.0001),
            cll.And(
                cll.ExactMatchLevel("state"),
                cll.ExactMatchLevel("org_norm"),
            ).configure(m_probability=0.45, u_probability=0.002),
            cll.ExactMatchLevel("org_norm").configure(
                m_probability=0.10,
                u_probability=0.012,
                **tf_org,
            ),
            cll.ExactMatchLevel("state").configure(m_probability=0.06, u_probability=0.04),
            cll.ElseLevel().configure(m_probability=0.04, u_probability=0.9459),
        ],
    )

    # Temporal comparison: never blocked on DOB (Heffernan icpsr=4279!), scores birth_year & active span jointly.
    temporal_comparison = cl.CustomComparison(
        output_column_name="temporal_composite",
        comparison_levels=[
            cll.CustomLevel(
                "(birth_year_l IS NULL OR birth_year_r IS NULL) AND "
                "(active_start_year_l IS NULL OR active_start_year_r IS NULL "
                "OR active_end_year_l IS NULL OR active_end_year_r IS NULL)",
                label_for_charts="Temporal null",
            ).configure(is_null_level=True),
            cll.ExactMatchLevel("birth_year").configure(m_probability=0.52, u_probability=0.015),
            cll.AbsoluteDifferenceLevel("birth_year", 2).configure(m_probability=0.08, u_probability=0.04),
            cll.CustomLevel(
                "active_start_year_l IS NOT NULL AND active_end_year_l IS NOT NULL "
                "AND active_start_year_r IS NOT NULL AND active_end_year_r IS NOT NULL "
                "AND active_start_year_l = active_start_year_r AND active_end_year_l = active_end_year_r",
                label_for_charts="Exact active span match",
            ).configure(m_probability=0.22, u_probability=0.015),
            cll.CustomLevel(
                "active_start_year_l IS NOT NULL AND active_end_year_l IS NOT NULL "
                "AND active_start_year_r IS NOT NULL AND active_end_year_r IS NOT NULL "
                "AND GREATEST(active_start_year_l, active_start_year_r) <= LEAST(active_end_year_l, active_end_year_r)",
                label_for_charts="Active span overlaps",
            ).configure(m_probability=0.12, u_probability=0.15),
            cll.ElseLevel().configure(m_probability=0.06, u_probability=0.78),
        ],
    )

    # Middle initial comparison: neutral when missing on either side; penalizes conflict.
    middle_comparison = cl.CustomComparison(
        output_column_name="middle_initial",
        comparison_levels=[
            cll.NullLevel("middle_initial"),
            cll.ExactMatchLevel("middle_initial").configure(m_probability=0.88, u_probability=0.08),
            cll.ElseLevel().configure(m_probability=0.12, u_probability=0.92),
        ],
    )

    # Disjunctive multi-pass blocking rules: never single-key, never hard-DOB blocking!
    blocking_rules = [
        block_on("last_compact", "given_prefix3"),
        block_on("last_prefix4", "given_canon"),
        block_on("last_compact", "state"),
        block_on("last_compact", "org_norm"),
        CustomRule("l.given_canon = r.last_canon AND l.last_canon = r.given_canon"),
        block_on("shared_corrob_id"),
    ]

    return SettingsCreator(
        link_type=config.mode,
        unique_id_column_name="unique_id",
        probability_two_random_records_match=config.probability_two_random_records_match,
        blocking_rules_to_generate_predictions=blocking_rules,
        comparisons=[name_comparison, context_comparison, temporal_comparison, middle_comparison],
        retain_matching_columns=False,
        retain_intermediate_calculation_columns=False,
    )


def _pair_key(
    left: tuple[str, str],
    right: tuple[str, str],
) -> tuple[tuple[str, str], tuple[str, str]]:
    nl = (left[0].strip().lower(), left[1].strip())
    nr = (right[0].strip().lower(), right[1].strip())
    return (nl, nr) if nl <= nr else (nr, nl)


def _canonicalize_negatives(
    known_negatives: Iterable[tuple[tuple[str, str], tuple[str, str]]],
) -> frozenset[tuple[tuple[str, str], tuple[str, str]]]:
    return frozenset(_pair_key(left, right) for left, right in known_negatives)


def _record_system_ids(rec: ProjectedPersonRecord) -> set[tuple[str, str]]:
    ids: set[tuple[str, str]] = set()
    if rec.system and rec.source_id:
        ids.add((rec.system.strip().lower(), rec.source_id.strip()))
    for k, v in rec.external_ids.items():
        if k and k.strip() and v and v.strip():
            ids.add((k.strip().lower(), v.strip()))
    return ids


def _has_active_span_overlap(u: ProjectedPersonRecord, v: ProjectedPersonRecord) -> bool:
    if (
        u.active_start_year is None
        or u.active_end_year is None
        or v.active_start_year is None
        or v.active_end_year is None
    ):
        return False
    return max(u.active_start_year, v.active_start_year) <= min(u.active_end_year, v.active_end_year)


def _has_non_name_corroboration(u: ProjectedPersonRecord, v: ProjectedPersonRecord) -> bool:
    """True when two records agree on at least one independent non-name civic cue (multi-key aware, P1 #5)."""
    if u.birth_year is not None and v.birth_year is not None and abs(u.birth_year - v.birth_year) <= 2:
        return True
    if u.state and v.state and u.state == v.state and u.org_norm and v.org_norm and u.org_norm == v.org_norm:
        return True
    if u.org_norm and v.org_norm and u.org_norm == v.org_norm and _has_active_span_overlap(u, v):
        return True
    if u.state and v.state and u.state == v.state and _has_active_span_overlap(u, v):
        return True
    if u.corroboration_keys & v.corroboration_keys:
        return True
    return False


def _has_exact_multi_anchor_corroboration(u: ProjectedPersonRecord, v: ProjectedPersonRecord) -> bool:
    """Strict corroboration required to tolerate a 3–12 year corrupted birth_year (Heffernan `icpsr=4279` rule)."""
    if u.is_initial_only_given or v.is_initial_only_given:
        return False
    if not u.last_compact or not u.given_canon:
        return False
    if u.last_compact != v.last_compact or u.given_canon != v.given_canon:
        return False
    # Must match on state AND org/chamber AND have overlapping active service years (never name-only!).
    if not (u.state and v.state and u.state == v.state):
        return False
    if not (u.org_norm and v.org_norm and u.org_norm == v.org_norm):
        return False
    return _has_active_span_overlap(u, v)


def _surnames_compatible(u: ProjectedPersonRecord, v: ProjectedPersonRecord) -> bool:
    """Check whether two records' surnames are compatible (exact, compact, reversed, fuzzy typo, or maiden-token)."""
    if not u.last_compact or not v.last_compact:
        return False
    if u.last_compact == v.last_compact:
        return True
    if _jaro_winkler(u.last_compact, v.last_compact) >= 0.88:
        return True
    # Reversed first/last ("nick, lalota" <-> "LALOTA, Nicholas").
    if u.given_canon == v.last_canon and u.last_canon == v.given_canon:
        return True
    # Married/maiden surname carried inside middle/given tokens ("arenholz, ashley hinson" <-> "HINSON, Ashley")
    # when given name ALSO matches!
    if u.given_canon and u.given_canon == v.given_canon:
        if u.last_compact in v.all_tokens or v.last_compact in u.all_tokens:
            return True
    return False


def _given_names_compatible(u: ProjectedPersonRecord, v: ProjectedPersonRecord) -> bool:
    """Check whether given names are compatible (exact, nickname via spicy_docs_persons, initial, reversed, or JW)."""
    if not u.given_canon or not v.given_canon:
        return False
    if u.given_canon == v.given_canon:
        return True
    if sdp.given_names_compatible(u.effective_given, v.effective_given, allow_nicknames=True, allow_initial=True):
        return True
    if u.given_canon == v.last_canon and u.last_canon == v.given_canon:
        return True
    if (len(u.given_canon) == 1 or len(v.given_canon) == 1) and u.given_canon[0] == v.given_canon[0]:
        return True
    if _jaro_winkler(u.given_canon, v.given_canon) >= 0.85:
        return True
    # Cultural/multi-part given name overlap ("amata, aumua" <-> "RADEWAGEN, Aumua Amata Coleman").
    u_g = {t for t in u.all_tokens if len(t) > 1}
    v_g = {t for t in v.all_tokens if len(t) > 1}
    if len(u_g & v_g) >= 2:
        return True
    return False


def check_cannot_link(
    u: ProjectedPersonRecord,
    v: ProjectedPersonRecord,
    *,
    known_negatives: frozenset[tuple[tuple[str, str], tuple[str, str]]] = frozenset(),
    config: MatcherConfig | None = None,
) -> tuple[str, str] | None:
    """Hard Cannot-Link Layer: return `(reason_code, detail)` if `(u, v)` can NEVER merge, else `None`."""
    cfg = MatcherConfig() if config is None else config

    # (a) Known ledger negative pairs across primary (system, source_id) AND all carried external_ids,
    # checking both directions so unsorted caller sets are handled safely (P0 #4).
    if known_negatives:
        u_ids = _record_system_ids(u)
        v_ids = _record_system_ids(v)
        for uid in sorted(u_ids):
            for vid in sorted(v_ids):
                pk = _pair_key(uid, vid)
                if pk in known_negatives or (uid, vid) in known_negatives or (vid, uid) in known_negatives:
                    return (
                        "ledger_negative_pair",
                        f"negated pair {pk[0][0]}:{pk[0][1]} != {pk[1][0]}:{pk[1][1]}",
                    )

    # (b) once_per_entity system collisions (both primary system and carried external_ids).
    once_systems = cfg.once_per_entity_systems | u.once_per_entity_systems | v.once_per_entity_systems
    u_once: dict[str, str] = {}
    v_once: dict[str, str] = {}
    if u.system in once_systems:
        u_once[u.system] = u.source_id
    if v.system in once_systems:
        v_once[v.system] = v.source_id
    for sys_name, val in u.external_ids.items():
        if sys_name in once_systems and val:
            u_once.setdefault(sys_name, val)
    for sys_name, val in v.external_ids.items():
        if sys_name in once_systems and val:
            v_once.setdefault(sys_name, val)
    for sys_name in sorted(set(u_once) & set(v_once)):
        if u_once[sys_name] != v_once[sys_name]:
            return (
                "once_per_entity_collision",
                f"distinct {sys_name} IDs ({u_once[sys_name]} != {v_once[sys_name]}) cannot merge",
            )

    # Re-issued bioguide guard: current `bioguide:X` vs retired `bioguide_previous:X` with identical code X
    # always denote two different people (e.g. W000790 Enid Greene Waldholtz vs Raphael Warnock).
    if {u.system, v.system} == {"bioguide", "bioguide_previous"} and u.source_id == v.source_id:
        return (
            "reissued_bioguide_collision",
            f"re-issued bioguide {u.source_id} (bioguide vs bioguide_previous) denotes distinct holders",
        )

    # (f) Mixed upstream record, non-person placeholder, or shared-ticket running-mate guard.
    if u.is_mixed_record or v.is_mixed_record:
        return ("mixed_upstream_record", f"mixed upstream record flagged ({u.record_id}, {v.record_id})")
    if u.is_non_person or v.is_non_person:
        return ("non_person_name_guard", f"non-person or placeholder name refused ({u.raw_name!r}, {v.raw_name!r})")
    if (u.is_shared_ticket or v.is_shared_ticket or u.has_ticket_role_marker or v.has_ticket_role_marker) and (
        u.last_compact != v.last_compact
    ):
        return (
            "shared_ticket_guard",
            f"shared ticket / running-mate marker with different surnames ({u.last_compact!r} != {v.last_compact!r})",
        )

    # (c) Generational suffix conflicts (Jr. vs Sr., II vs III, Jr. vs III, etc.).
    if u.suffix and v.suffix and u.suffix != v.suffix:
        return ("generational_suffix_conflict", f"conflicting suffixes ({u.suffix!r} != {v.suffix!r})")

    # Surname / given name incompatibility (blocks DIME wrong-person ICPSRs and shared-FEC running mates
    # that share an upstream key despite naming completely different people).
    if not _surnames_compatible(u, v):
        return ("incompatible_surname", f"surnames incompatible ({u.last!r} vs {v.last!r})")
    if not _given_names_compatible(u, v):
        return ("incompatible_given_name", f"given names incompatible ({u.effective_given!r} vs {v.effective_given!r})")

    # (d) Explicit middle-name / middle-initial conflicts (`John A. Smith` vs `John B. Smith`, `H. W.` vs `H. C.`).
    if u.middle_initial and v.middle_initial:
        # Ignore maiden/compound surname token carried in middle slot.
        u_mid_is_v_last = u.middle.replace(" ", "") == v.last_compact or v.last_compact in u.middle.split()
        v_mid_is_u_last = v.middle.replace(" ", "") == u.last_compact or u.last_compact in v.middle.split()
        if not (u_mid_is_v_last or v_mid_is_u_last):
            if u.middle_initial != v.middle_initial:
                return (
                    "middle_name_conflict",
                    f"conflicting middle initials ({u.middle_initial!r} != {v.middle_initial!r})",
                )
            if sdp.middle_names_conflict(u.middle, v.middle, allow_nicknames=True):
                u_mtoks = u.middle.split()
                v_mtoks = v.middle.split()
                # Tolerate minor single-token spelling typos (e.g. "micheal" vs "michael") when initials match.
                minor_typo = (
                    len(u_mtoks) == 1
                    and len(v_mtoks) == 1
                    and len(u_mtoks[0]) > 1
                    and len(v_mtoks[0]) > 1
                    and (
                        u_mtoks[0].startswith(v_mtoks[0])
                        or v_mtoks[0].startswith(u_mtoks[0])
                        or _jaro_winkler(u_mtoks[0], v_mtoks[0]) >= 0.88
                    )
                )
                if not minor_typo:
                    return (
                        "middle_name_conflict",
                        f"conflicting middle names ({u.middle!r} != {v.middle!r})",
                    )

    # (e) Impossible temporal / birth-year gaps (corrupted-DOB tolerance ONLY under exact multi-anchor corroboration).
    if u.birth_year is not None and v.birth_year is not None:
        diff = abs(u.birth_year - v.birth_year)
        if diff > cfg.corrupted_dob_max_diff:
            return (
                "temporal_birth_year_conflict",
                f"birth_year gap {diff} exceeds maximum {cfg.corrupted_dob_max_diff} ({u.birth_year} vs {v.birth_year})",
            )
        if diff > cfg.max_birth_year_diff and not _has_exact_multi_anchor_corroboration(u, v):
            return (
                "temporal_birth_year_conflict",
                f"birth_year gap {diff} ({u.birth_year} vs {v.birth_year}) without exact multi-anchor corroboration",
            )

    if u.birth_year is not None and v.active_end_year is not None and v.active_end_year < u.birth_year + 18:
        return (
            "temporal_impossibility",
            f"career ended ({v.active_end_year}) before adult age from birth_year {u.birth_year}",
        )
    if v.birth_year is not None and u.active_end_year is not None and u.active_end_year < v.birth_year + 18:
        return (
            "temporal_impossibility",
            f"career ended ({u.active_end_year}) before adult age from birth_year {v.birth_year}",
        )

    # Cross-record active career span plausibility works even with partial start/end fields (P0 #3).
    starts_uv = [y for y in (u.active_start_year, v.active_start_year) if y is not None]
    ends_uv = [y for y in (u.active_end_year, v.active_end_year) if y is not None]
    if starts_uv and ends_uv:
        total_span = max(ends_uv) - min(starts_uv)
        if total_span > cfg.max_career_span_years:
            return (
                "temporal_career_span_conflict",
                f"combined active span {total_span}y exceeds {cfg.max_career_span_years}y "
                f"({min(starts_uv)}..{max(ends_uv)})",
            )

    if (
        u.active_start_year is not None
        and u.active_end_year is not None
        and v.active_start_year is not None
        and v.active_end_year is not None
    ):
        gap = max(u.active_start_year, v.active_start_year) - min(u.active_end_year, v.active_end_year)
        same_birth = u.birth_year is not None and v.birth_year is not None and abs(u.birth_year - v.birth_year) <= 2
        if gap > cfg.max_career_gap_years and not same_birth:
            return (
                "temporal_career_gap_conflict",
                f"disjoint active gap {gap}y exceeds {cfg.max_career_gap_years}y without birth_year confirmation",
            )
        # Generational suffix asymmetry ("Sr." vs blank) with disjoint eras signals father/son (e.g. Walter B. Jones).
        if bool(u.suffix) != bool(v.suffix) and {u.suffix, v.suffix} <= {"", "sr", "jr"} and gap > 0:
            return (
                "generational_suffix_era_conflict",
                f"suffix asymmetry ({u.suffix!r} vs {v.suffix!r}) across disjoint active eras (gap={gap}y)",
            )

    return None


def _hungarian_max_weight(weights: list[list[float]]) -> list[int]:
    """Pure-Python O(n^3) exact Hungarian algorithm maximizing total weight on an `m x k` matrix.

    Returns `assign[row] = col` (or `-1` if unassigned). Non-existent edges should carry a large negative sentinel.
    """
    m = len(weights)
    if m == 0:
        return []
    k = len(weights[0])
    if k == 0:
        return [-1] * m
    transposed = False
    if m > k:
        weights = [[weights[r][c] for r in range(m)] for c in range(k)]
        m, k = k, m
        transposed = True

    # Convert maximization to minimization: cost = max_w - w.
    max_w = max(max(row) for row in weights)
    cost = [[max_w - w for w in row] for row in weights]

    u = [0.0] * (m + 1)
    v = [0.0] * (k + 1)
    p = [0] * (k + 1)
    way = [0] * (k + 1)

    for i in range(1, m + 1):
        p[0] = i
        j0 = 0
        minv = [math.inf] * (k + 1)
        used = [False] * (k + 1)
        while True:
            used[j0] = True
            i0 = p[j0]
            delta = math.inf
            j1 = 0
            row_i0 = cost[i0 - 1]
            for j in range(1, k + 1):
                if not used[j]:
                    cur = row_i0[j - 1] - u[i0] - v[j]
                    if cur < minv[j]:
                        minv[j] = cur
                        way[j] = j0
                    if minv[j] < delta:
                        delta = minv[j]
                        j1 = j
            for j in range(k + 1):
                if used[j]:
                    u[p[j]] += delta
                    v[j] -= delta
                else:
                    minv[j] -= delta
            j0 = j1
            if p[j0] == 0:
                break
        while True:
            j1 = way[j0]
            p[j0] = p[j1]
            j0 = j1
            if j0 == 0:
                break

    row_to_col = [-1] * m
    for j in range(1, k + 1):
        if p[j] > 0:
            row_to_col[p[j] - 1] = j - 1

    if not transposed:
        return row_to_col
    col_to_row = [-1] * k
    for r, c in enumerate(row_to_col):
        if c >= 0:
            col_to_row[c] = r
    return col_to_row


def solve_bipartite_assignment(
    edges: Sequence[ScoredCandidatePair],
    *,
    accept_weight_threshold: float,
    margin_delta: float,
) -> tuple[list[tuple[ScoredCandidatePair, float | None, int]], list[ReviewQueueItem]]:
    """Solve exact maximum-weight 1:1 bipartite assignment with margin `delta` abstention.

    Splits the bipartite candidate graph into connected components first so Hungarian runs in O(c^3) on small
    local ambiguity clusters rather than O(N^3) globally. Any chosen edge whose margin over its strongest
    competing incident candidate is `< margin_delta` abstains and routes to `review_queue` as `AMBIGUOUS`.
    """
    feasible = [e for e in edges if e.match_weight >= accept_weight_threshold]
    if not feasible:
        return [], []

    # Build bipartite adjacency (left nodes tagged 'L:', right nodes tagged 'R:' to prevent ID collision).
    by_left: dict[str, list[ScoredCandidatePair]] = defaultdict(list)
    by_right: dict[str, list[ScoredCandidatePair]] = defaultdict(list)
    all_by_left: dict[str, list[ScoredCandidatePair]] = defaultdict(list)
    all_by_right: dict[str, list[ScoredCandidatePair]] = defaultdict(list)

    for e in edges:
        all_by_left[e.left_id].append(e)
        all_by_right[e.right_id].append(e)
    for e in feasible:
        by_left[e.left_id].append(e)
        by_right[e.right_id].append(e)

    # Find connected bipartite components over feasible edges.
    visited_l: set[str] = set()
    visited_r: set[str] = set()
    accepted_with_meta: list[tuple[ScoredCandidatePair, float | None, int]] = []
    ambiguous_review: list[ReviewQueueItem] = []

    for start_l in sorted(by_left):
        if start_l in visited_l:
            continue
        comp_l: list[str] = []
        comp_r: list[str] = []
        q: deque[tuple[str, str]] = deque([("L", start_l)])
        visited_l.add(start_l)
        while q:
            side, nid = q.popleft()
            if side == "L":
                comp_l.append(nid)
                for e in by_left[nid]:
                    if e.right_id not in visited_r:
                        visited_r.add(e.right_id)
                        q.append(("R", e.right_id))
            else:
                comp_r.append(nid)
                for e in by_right[nid]:
                    if e.left_id not in visited_l:
                        visited_l.add(e.left_id)
                        q.append(("L", e.left_id))

        comp_l.sort()
        comp_r.sort()
        l_idx = {nid: i for i, nid in enumerate(comp_l)}
        r_idx = {nid: i for i, nid in enumerate(comp_r)}
        edge_lookup: dict[tuple[int, int], ScoredCandidatePair] = {}
        # Pad with dummy "unmatched" columns/rows of weight 0.0 so Hungarian only selects positive-gain edges
        # and never forces a bad match to complete a permutation.
        n_l, n_r = len(comp_l), len(comp_r)
        dim = n_l + n_r
        sentinel = -1e9
        mat = [[sentinel] * dim for _ in range(dim)]
        # Allow any left node to remain unmatched (weight 0.0) in its own dummy column, and vice versa.
        for i in range(n_l):
            mat[i][n_r + i] = 0.0
        for j in range(n_r):
            mat[n_l + j][j] = 0.0
        for i in range(n_l, dim):
            for j in range(n_r, dim):
                mat[i][j] = 0.0

        for lid in comp_l:
            i = l_idx[lid]
            for e in by_left[lid]:
                j = r_idx[e.right_id]
                # Shift by a positive baseline so every feasible edge beats dummy 0.0 cleanly.
                shifted = (e.match_weight - accept_weight_threshold) + 1.0
                if (i, j) not in edge_lookup or e.match_weight > edge_lookup[(i, j)].match_weight:
                    edge_lookup[(i, j)] = e
                    mat[i][j] = shifted

        assignment = _hungarian_max_weight(mat)
        for i in range(n_l):
            j = assignment[i]
            if 0 <= j < n_r and (i, j) in edge_lookup:
                chosen = edge_lookup[(i, j)]
                competing_l = [e for e in all_by_left[chosen.left_id] if e.right_id != chosen.right_id]
                competing_r = [e for e in all_by_right[chosen.right_id] if e.left_id != chosen.left_id]
                competing = competing_l + competing_r
                competing_count = len(competing)
                runner_up = max((e.match_weight for e in competing), default=None)
                margin = None if runner_up is None else chosen.match_weight - runner_up
                if margin is not None and margin < margin_delta:
                    ambiguous_review.append(ReviewQueueItem(
                        left_id=chosen.left_id,
                        right_id=chosen.right_id,
                        left_system=chosen.left_system,
                        left_source_id=chosen.left_source_id,
                        right_system=chosen.right_system,
                        right_source_id=chosen.right_source_id,
                        match_weight=chosen.match_weight,
                        match_probability=chosen.match_probability,
                        status="AMBIGUOUS",
                        reason="bipartite_margin_below_delta",
                        detail=(
                            f"1:1 margin {margin:.2f} < delta {margin_delta:.2f} "
                            f"(runner_up={runner_up:.2f}, competing={competing_count})"
                        ),
                    ))
                else:
                    accepted_with_meta.append((chosen, margin, competing_count))

    accepted_with_meta.sort(key=lambda item: (item[0].left_id, item[0].right_id))
    ambiguous_review.sort(key=lambda item: (item.left_id, item.right_id))
    return accepted_with_meta, ambiguous_review


def _connected_components(
    nodes: Iterable[str],
    edges: Mapping[tuple[str, str], ScoredCandidatePair],
) -> list[list[str]]:
    adj: dict[str, list[str]] = defaultdict(list)
    for u, v in edges:
        adj[u].append(v)
        adj[v].append(u)
    seen: set[str] = set()
    comps: list[list[str]] = []
    for node in sorted(nodes):
        if node in seen:
            continue
        comp: list[str] = []
        q: deque[str] = deque([node])
        seen.add(node)
        while q:
            cur = q.popleft()
            comp.append(cur)
            for nxt in sorted(adj[cur]):
                if nxt not in seen:
                    seen.add(nxt)
                    q.append(nxt)
        comps.append(sorted(comp))
    return comps


def _find_bridges(comp_nodes: Sequence[str], adj: Mapping[str, Sequence[str]]) -> list[tuple[str, str]]:
    """Strictly iterative Tarjan linear-time bridge-finding algorithm (zero recursion; safe on 10K+ chains, P0 #2)."""
    disc: dict[str, int] = {}
    low: dict[str, int] = {}
    bridges: list[tuple[str, str]] = []
    timer = 0

    for root in comp_nodes:
        if root in disc:
            continue
        disc[root] = low[root] = timer
        timer += 1
        # Explicit call stack: (node, parent, sorted_neighbors, next_neighbor_index)
        stack: list[tuple[str, str | None, list[str], int]] = [(root, None, sorted(adj[root]), 0)]
        while stack:
            u, parent, nbrs, idx = stack[-1]
            if idx < len(nbrs):
                stack[-1] = (u, parent, nbrs, idx + 1)
                v = nbrs[idx]
                if v == parent:
                    continue
                if v not in disc:
                    disc[v] = low[v] = timer
                    timer += 1
                    stack.append((v, u, sorted(adj[v]), 0))
                elif disc[v] < low[u]:
                    low[u] = disc[v]
            else:
                stack.pop()
                if parent is not None:
                    if low[u] < low[parent]:
                        low[parent] = low[u]
                    if low[u] > disc[parent]:
                        bridges.append((parent, u) if parent < u else (u, parent))
    return sorted(set(bridges))


def _shortest_path_edges(
    start: str,
    goal: str,
    adj: Mapping[str, Sequence[str]],
) -> list[tuple[str, str]]:
    """Return the edge list along a deterministic BFS shortest path from `start` to `goal`."""
    prev: dict[str, str | None] = {start: None}
    q: deque[str] = deque([start])
    while q:
        cur = q.popleft()
        if cur == goal:
            break
        for nxt in sorted(adj[cur]):
            if nxt not in prev:
                prev[nxt] = cur
                q.append(nxt)
    if goal not in prev:
        return []
    path_edges: list[tuple[str, str]] = []
    cur = goal
    while prev[cur] is not None:
        p = prev[cur]
        assert p is not None
        path_edges.append((p, cur) if p < cur else (cur, p))
        cur = p
    return path_edges


def _component_temporal_implausible(
    nodes: Sequence[str],
    records_by_id: Mapping[str, ProjectedPersonRecord],
    config: MatcherConfig,
) -> tuple[str, str, str] | None:
    """Return `(description, extreme_node_a, extreme_node_b)` if `nodes` spans an implausible birth/active range."""
    births = [(records_by_id[n].birth_year, n) for n in nodes if records_by_id[n].birth_year is not None]
    if len(births) >= 2:
        min_b, min_bn = min(births)
        max_b, max_bn = max(births)
        assert min_b is not None and max_b is not None
        if max_b - min_b > config.corrupted_dob_max_diff:
            return (
                f"birth_year spread {min_b}..{max_b} exceeds {config.corrupted_dob_max_diff}y",
                min_bn,
                max_bn,
            )
    starts = [(records_by_id[n].active_start_year, n) for n in nodes if records_by_id[n].active_start_year is not None]
    ends = [(records_by_id[n].active_end_year, n) for n in nodes if records_by_id[n].active_end_year is not None]
    if starts and ends:
        min_s, min_sn = min(starts)
        max_e, max_en = max(ends)
        assert min_s is not None and max_e is not None
        if max_e - min_s > config.max_career_span_years:
            return (
                f"active span {min_s}..{max_e} exceeds {config.max_career_span_years}y",
                min_sn,
                max_en,
            )
    return None


def _compute_partition_modularity(
    communities: Sequence[Sequence[str]],
    weights: Mapping[tuple[str, str], float],
    deg: Mapping[str, float],
    two_m: float,
    resolution: float,
) -> float:
    """Compute exact undirected modularity Q(P) with resolution gamma on the original graph."""
    if two_m <= 0.0:
        return 0.0
    comm_of: dict[str, int] = {}
    sigma_tot: list[float] = [0.0] * len(communities)
    sigma_in: list[float] = [0.0] * len(communities)
    for idx, comm in enumerate(communities):
        tot = 0.0
        for node in comm:
            comm_of[node] = idx
            tot += deg.get(node, 0.0)
        sigma_tot[idx] = tot
    for (u, v), w in weights.items():
        cu = comm_of.get(u)
        if cu is not None and cu == comm_of.get(v):
            sigma_in[cu] += 2.0 * w
    inv_2m = 1.0 / two_m
    total = 0.0
    for idx in range(len(communities)):
        s_tot = sigma_tot[idx]
        total += sigma_in[idx] - resolution * (s_tot * s_tot * inv_2m)
    return total * inv_2m


def _connected_subcomponents_in_set(
    nodes: Sequence[str],
    adj: Mapping[str, Sequence[str]],
) -> list[list[str]]:
    """Deterministic iterative BFS splitting `nodes` into connected sub-components of the induced subgraph."""
    node_set = set(nodes)
    seen: set[str] = set()
    comps: list[list[str]] = []
    for start in sorted(node_set):
        if start in seen:
            continue
        comp: list[str] = []
        q: deque[str] = deque([start])
        seen.add(start)
        while q:
            cur = q.popleft()
            comp.append(cur)
            for nxt in adj.get(cur, ()):
                if nxt in node_set and nxt not in seen:
                    seen.add(nxt)
                    q.append(nxt)
        comps.append(sorted(comp))
    return comps


def _leiden_refine_connected_communities(
    communities: Sequence[Sequence[str]],
    orig_weights: Mapping[tuple[str, str], float],
    orig_adj: Mapping[str, tuple[str, ...]],
    orig_deg: Mapping[str, float],
    two_m: float,
    config: MatcherConfig,
) -> tuple[list[tuple[str, ...]], bool]:
    """Phase 2 (Leiden well-connectedness refinement, Traag et al. 2019):

    1. Split every disconnected community via deterministic BFS on G[C] (eliminating Louvain's
       disconnected-community defect).
    2. For every community |C| >= 4, run iterative Tarjan `_find_bridges`: if a bridge splits C
       into two sub-communities of size >= 2 whose bridge weight is strictly below
       `community_min_internal_density_ratio * mean_internal_weight(C)` AND separating them yields
       `Q_after >= Q_before - 1e-4`, cut the bridge and split C iteratively.
    """
    refined: list[list[str]] = []
    did_split = False

    # Step 2a: Guarantee every community is connected in G_0.
    for comm in communities:
        if not comm:
            continue
        sub_comps = _connected_subcomponents_in_set(comm, orig_adj)
        if len(sub_comps) > 1:
            did_split = True
        refined.extend(sub_comps)

    # Step 2b: Weak-bridge splitting inside communities of size >= 4.
    resolution = config.community_resolution
    density_ratio = config.community_min_internal_density_ratio
    while True:
        q_before = _compute_partition_modularity(refined, orig_weights, orig_deg, two_m, resolution)
        split_in_pass = False
        for idx, comm in enumerate(refined):
            if len(comm) < 4:
                continue
            comm_set = set(comm)
            sub_adj: dict[str, list[str]] = {
                n: [nb for nb in orig_adj.get(n, ()) if nb in comm_set] for n in comm
            }
            bridges = _find_bridges(comm, sub_adj)
            if not bridges:
                continue
            comm_edges = [
                (ek, w)
                for ek, w in orig_weights.items()
                if ek[0] in comm_set and ek[1] in comm_set
            ]
            if len(comm_edges) < 2:
                continue

            best_cut: tuple[float, tuple[str, str], list[list[str]]] | None = None
            for b_ek in bridges:
                b_w = orig_weights[b_ek]
                other_weights = [w for ek, w in comm_edges if ek != b_ek]
                if not other_weights:
                    continue
                mean_internal = sum(other_weights) / len(other_weights)
                if b_w >= density_ratio * mean_internal:
                    continue

                cut_adj: dict[str, list[str]] = {
                    n: [
                        nb
                        for nb in sub_adj[n]
                        if not ((n == b_ek[0] and nb == b_ek[1]) or (n == b_ek[1] and nb == b_ek[0]))
                    ]
                    for n in comm
                }
                sub_parts = _connected_subcomponents_in_set(comm, cut_adj)
                if len(sub_parts) != 2 or min(len(p) for p in sub_parts) < 2:
                    continue

                trial_partition = [*refined[:idx], *sub_parts, *refined[idx + 1 :]]
                q_trial = _compute_partition_modularity(trial_partition, orig_weights, orig_deg, two_m, resolution)
                if q_trial >= q_before - 1e-4:
                    cand = (b_w, b_ek, sub_parts)
                    if best_cut is None or (cand[0], cand[1]) < (best_cut[0], best_cut[1]):
                        best_cut = cand

            if best_cut is not None:
                _, _, sub_parts = best_cut
                refined = [*refined[:idx], *sub_parts, *refined[idx + 1 :]]
                did_split = True
                split_in_pass = True
                break

        if not split_in_pass:
            break

    normalized = sorted((tuple(sorted(c)) for c in refined if c), key=lambda t: t[0])
    return normalized, did_split


def refine_components_louvain_leiden(
    comp_nodes: Sequence[str],
    comp_edges: Mapping[tuple[str, str], ScoredCandidatePair],
    records_by_id: Mapping[str, ProjectedPersonRecord],
    *,
    known_negatives: frozenset[tuple[tuple[str, str], tuple[str, str]]] = frozenset(),
    config: MatcherConfig | None = None,
) -> CommunityRefinementResult:
    """Zero-dependency pure-Python Louvain/Leiden modularity & connectedness refinement.

    Combines deterministic Louvain local moving (Blondel et al. 2008) with inline hard
    cannot-link & temporal-span enforcement, Leiden well-connectedness & weak-bridge refinement
    (Traag et al. 2019), and coarsening aggregation up to `config.community_max_levels`.
    100% stdlib Python (zero GPL/AGPL dependencies) and deterministic across input permutations.
    """
    cfg = MatcherConfig() if config is None else config
    norm_negatives = _canonicalize_negatives(known_negatives)
    sorted_nodes = tuple(sorted(set(comp_nodes)))
    if not sorted_nodes:
        return CommunityRefinementResult(
            communities=(),
            cut_edges=(),
            modularity_before=0.0,
            modularity_after=0.0,
            levels_run=0,
        )

    node_set = set(sorted_nodes)
    raw_weights: dict[tuple[str, str], float] = {}
    for (u, v), pair in comp_edges.items():
        if u == v or u not in node_set or v not in node_set:
            continue
        ek = (u, v) if u < v else (v, u)
        w = max(0.05, float(pair.match_weight) - cfg.review_weight_threshold + 1.0)
        prev = raw_weights.get(ek)
        if prev is None or w > prev:
            raw_weights[ek] = w

    orig_weights: dict[tuple[str, str], float] = dict(sorted(raw_weights.items()))
    if len(sorted_nodes) == 1 or not orig_weights:
        return CommunityRefinementResult(
            communities=tuple((n,) for n in sorted_nodes),
            cut_edges=(),
            modularity_before=0.0,
            modularity_after=0.0,
            levels_run=0,
        )

    orig_adj_lists: dict[str, list[str]] = {n: [] for n in sorted_nodes}
    orig_deg: dict[str, float] = {n: 0.0 for n in sorted_nodes}
    m = 0.0
    for (u, v), w in orig_weights.items():
        orig_adj_lists[u].append(v)
        orig_adj_lists[v].append(u)
        orig_deg[u] += w
        orig_deg[v] += w
        m += w
    two_m = 2.0 * m
    orig_adj: dict[str, tuple[str, ...]] = {n: tuple(sorted(nbrs)) for n, nbrs in orig_adj_lists.items()}

    gamma = cfg.community_resolution
    min_gain = cfg.community_min_modularity_gain
    modularity_before = _compute_partition_modularity([sorted_nodes], orig_weights, orig_deg, two_m, gamma)

    cl_cache: dict[tuple[str, str], bool] = {}

    def _pair_cannot_link(a: str, b: str) -> bool:
        if a == b:
            return False
        key = (a, b) if a < b else (b, a)
        cached = cl_cache.get(key)
        if cached is not None:
            return cached
        hit = check_cannot_link(
            records_by_id[key[0]],
            records_by_id[key[1]],
            known_negatives=norm_negatives,
            config=cfg,
        )
        blocked = hit is not None
        cl_cache[key] = blocked
        return blocked

    # Pre-index per-node temporal bounds for O(1) community temporal plausibility checks.
    node_birth: dict[str, int | None] = {n: records_by_id[n].birth_year for n in sorted_nodes}
    node_start: dict[str, int | None] = {n: records_by_id[n].active_start_year for n in sorted_nodes}
    node_end: dict[str, int | None] = {n: records_by_id[n].active_end_year for n in sorted_nodes}

    def _group_bounds(nodes: Iterable[str]) -> tuple[int | None, int | None, int | None, int | None]:
        min_b: int | None = None
        max_b: int | None = None
        min_s: int | None = None
        max_e: int | None = None
        for n in nodes:
            b = node_birth[n]
            if b is not None:
                if min_b is None or b < min_b:
                    min_b = b
                if max_b is None or b > max_b:
                    max_b = b
            s = node_start[n]
            if s is not None and (min_s is None or s < min_s):
                min_s = s
            e = node_end[n]
            if e is not None and (max_e is None or e > max_e):
                max_e = e
        return min_b, max_b, min_s, max_e

    def _merged_bounds_implausible(
        b1: tuple[int | None, int | None, int | None, int | None],
        b2: tuple[int | None, int | None, int | None, int | None],
    ) -> bool:
        min_b1, max_b1, min_s1, max_e1 = b1
        min_b2, max_b2, min_s2, max_e2 = b2
        lo_b = min_b1 if min_b2 is None else (min_b2 if min_b1 is None else (min_b1 if min_b1 < min_b2 else min_b2))
        hi_b = max_b1 if max_b2 is None else (max_b2 if max_b1 is None else (max_b1 if max_b1 > max_b2 else max_b2))
        if lo_b is not None and hi_b is not None and hi_b - lo_b > cfg.corrupted_dob_max_diff:
            return True
        lo_s = min_s1 if min_s2 is None else (min_s2 if min_s1 is None else (min_s1 if min_s1 < min_s2 else min_s2))
        hi_e = max_e1 if max_e2 is None else (max_e2 if max_e1 is None else (max_e1 if max_e1 > max_e2 else max_e2))
        if lo_s is not None and hi_e is not None and hi_e - lo_s > cfg.max_career_span_years:
            return True
        return False

    # Pre-check component-wide conflict graph once so conflict-free components (the common case in Stage 4c)
    # skip O(|A|*|B|) cannot-link loops inside every local move!
    conflict_neighbors: dict[str, set[str]] = defaultdict(set)
    for i in range(len(sorted_nodes)):
        ni = sorted_nodes[i]
        for j in range(i + 1, len(sorted_nodes)):
            nj = sorted_nodes[j]
            if _pair_cannot_link(ni, nj):
                conflict_neighbors[ni].add(nj)
                conflict_neighbors[nj].add(ni)
    has_any_cl_conflict = bool(conflict_neighbors)

    def _louvain_local_move(
        snodes_orig: Sequence[tuple[str, ...]],
        s_adj: Mapping[int, Mapping[int, float]],
        s_deg: Sequence[float],
    ) -> list[tuple[str, ...]]:
        """Phase 1: Deterministic Louvain local moving with inline hard cannot-link & temporal checks."""
        n_s = len(snodes_orig)
        s_bounds = [_group_bounds(group) for group in snodes_orig]
        s_conflicts: list[set[str]] = [
            set().union(*(conflict_neighbors[n] for n in group if n in conflict_neighbors))
            if has_any_cl_conflict
            else set()
            for group in snodes_orig
        ]
        comm_of: list[int] = list(range(n_s))
        comm_snodes: dict[int, set[int]] = {i: {i} for i in range(n_s)}
        comm_orig: dict[int, set[str]] = {i: set(snodes_orig[i]) for i in range(n_s)}
        comm_bounds: dict[int, tuple[int | None, int | None, int | None, int | None]] = {
            i: s_bounds[i] for i in range(n_s)
        }
        comm_min_id: dict[int, str] = {i: snodes_orig[i][0] for i in range(n_s)}
        sigma_tot: dict[int, float] = {i: s_deg[i] for i in range(n_s)}
        next_cid = n_s
        inv_m = 1.0 / m
        gamma_over_2m2 = gamma / (2.0 * m * m)

        for _ in range(max(1, cfg.community_max_iterations)):
            moved = False
            for i in range(n_s):
                c_old = comm_of[i]
                k_i = s_deg[i]
                if k_i <= 0.0:
                    continue
                nbrs = s_adj.get(i)
                if not nbrs:
                    continue

                k_to_comm: dict[int, float] = defaultdict(float)
                for nb, w in nbrs.items():
                    if nb != i:
                        k_to_comm[comm_of[nb]] += w

                k_i_old = k_to_comm.get(c_old, 0.0)
                sigma_old_minus_i = sigma_tot[c_old] - k_i

                candidates: list[tuple[int, float, float, str]] = []
                for c_new, k_i_new in k_to_comm.items():
                    if c_new == c_old:
                        continue
                    s_new = sigma_tot[c_new]
                    dq = (k_i_new - k_i_old) * inv_m - gamma_over_2m2 * k_i * (s_new - sigma_old_minus_i)
                    if dq > min_gain:
                        candidates.append((c_new, dq, s_new, comm_min_id[c_new]))

                if len(comm_snodes[c_old]) > 1:
                    dq_iso = (-k_i_old) * inv_m - gamma_over_2m2 * k_i * (-sigma_old_minus_i)
                    if dq_iso > min_gain:
                        candidates.append((-1, dq_iso, 0.0, snodes_orig[i][0]))

                if not candidates:
                    continue

                candidates.sort(key=lambda item: (-round(item[1], 12), item[3]))
                chosen_c: int | None = None
                i_conf = s_conflicts[i]
                i_bnd = s_bounds[i]
                for c_new, _dq, _s_new, _min_id in candidates:
                    if c_new == -1:
                        chosen_c = -1
                        break
                    if i_conf and not i_conf.isdisjoint(comm_orig[c_new]):
                        continue
                    if _merged_bounds_implausible(i_bnd, comm_bounds[c_new]):
                        continue
                    chosen_c = c_new
                    break

                if chosen_c is None:
                    continue

                comm_snodes[c_old].remove(i)
                sigma_tot[c_old] -= k_i
                comm_orig[c_old].difference_update(snodes_orig[i])
                if not comm_snodes[c_old]:
                    del comm_snodes[c_old]
                    del sigma_tot[c_old]
                    del comm_orig[c_old]
                    del comm_bounds[c_old]
                    del comm_min_id[c_old]
                else:
                    comm_min_id[c_old] = min(comm_orig[c_old])
                    comm_bounds[c_old] = _group_bounds(comm_orig[c_old])

                if chosen_c == -1:
                    chosen_c = next_cid
                    next_cid += 1
                    comm_snodes[chosen_c] = {i}
                    sigma_tot[chosen_c] = k_i
                    comm_orig[chosen_c] = set(snodes_orig[i])
                    comm_bounds[chosen_c] = i_bnd
                    comm_min_id[chosen_c] = snodes_orig[i][0]
                else:
                    comm_snodes[chosen_c].add(i)
                    sigma_tot[chosen_c] += k_i
                    comm_orig[chosen_c].update(snodes_orig[i])
                    cb = comm_bounds[chosen_c]
                    comm_bounds[chosen_c] = (
                        cb[0] if i_bnd[0] is None else (i_bnd[0] if cb[0] is None else min(cb[0], i_bnd[0])),
                        cb[1] if i_bnd[1] is None else (i_bnd[1] if cb[1] is None else max(cb[1], i_bnd[1])),
                        cb[2] if i_bnd[2] is None else (i_bnd[2] if cb[2] is None else min(cb[2], i_bnd[2])),
                        cb[3] if i_bnd[3] is None else (i_bnd[3] if cb[3] is None else max(cb[3], i_bnd[3])),
                    )
                    if snodes_orig[i][0] < comm_min_id[chosen_c]:
                        comm_min_id[chosen_c] = snodes_orig[i][0]
                comm_of[i] = chosen_c
                moved = True

            if not moved:
                break

        return sorted((tuple(sorted(nodes)) for nodes in comm_orig.values() if nodes), key=lambda t: t[0])

    cur_partition: list[tuple[str, ...]] = [(n,) for n in sorted_nodes]
    cur_q = _compute_partition_modularity(cur_partition, orig_weights, orig_deg, two_m, gamma)
    levels_run = 0
    any_leiden_split = False

    max_levels = max(1, cfg.community_max_levels)
    for level in range(max_levels):
        levels_run = level + 1
        node_to_s: dict[str, int] = {}
        for s_idx, group in enumerate(cur_partition):
            for n in group:
                node_to_s[n] = s_idx
        s_adj: dict[int, dict[int, float]] = {i: {} for i in range(len(cur_partition))}
        s_deg: list[float] = [sum(orig_deg[n] for n in group) for group in cur_partition]
        for (u, v), w in orig_weights.items():
            su, sv = node_to_s[u], node_to_s[v]
            if su != sv:
                s_adj[su][sv] = s_adj[su].get(sv, 0.0) + w
                s_adj[sv][su] = s_adj[sv].get(su, 0.0) + w

        moved_partition = _louvain_local_move(cur_partition, s_adj, s_deg)
        refined_partition, did_split = _leiden_refine_connected_communities(
            moved_partition, orig_weights, orig_adj, orig_deg, two_m, cfg
        )
        if did_split:
            any_leiden_split = True
        next_q = _compute_partition_modularity(refined_partition, orig_weights, orig_deg, two_m, gamma)

        if level == 0:
            cur_partition = refined_partition
            cur_q = next_q
            if len(cur_partition) <= 1:
                break
        else:
            if refined_partition == cur_partition or next_q <= cur_q + min_gain:
                if next_q > cur_q:
                    cur_partition = refined_partition
                    cur_q = next_q
                break
            cur_partition = refined_partition
            cur_q = next_q
            if len(cur_partition) <= 1:
                break

    if len(cur_partition) > 1 and not any_leiden_split and cur_q <= modularity_before + min_gain:
        whole_connected = len(_connected_subcomponents_in_set(sorted_nodes, orig_adj)) == 1
        whole_has_conflict = _component_temporal_implausible(sorted_nodes, records_by_id, cfg) is not None
        if whole_connected and not whole_has_conflict:
            for i in range(len(sorted_nodes)):
                for j in range(i + 1, len(sorted_nodes)):
                    if _pair_cannot_link(sorted_nodes[i], sorted_nodes[j]):
                        whole_has_conflict = True
                        break
                if whole_has_conflict:
                    break
        if whole_connected and not whole_has_conflict:
            cur_partition = [sorted_nodes]
            cur_q = modularity_before

    final_comm_of: dict[str, int] = {}
    for cid, comm in enumerate(cur_partition):
        for n in comm:
            final_comm_of[n] = cid
    cut_edges = tuple(
        ek for ek in sorted(orig_weights) if final_comm_of[ek[0]] != final_comm_of[ek[1]]
    )
    return CommunityRefinementResult(
        communities=tuple(cur_partition),
        cut_edges=cut_edges,
        modularity_before=modularity_before,
        modularity_after=cur_q,
        levels_run=levels_run,
    )


def assign_audit_stratum(
    match_weight: float,
    *,
    competing_candidates: int = 0,
    margin: float | None = None,
    has_corroboration: bool = False,
    high_weight_threshold: float = 12.0,
    high_margin: float = 4.0,
) -> str:
    """Assign an ambiguity-aware audit sub-stratum `(match_weight_band x candidate_ambiguity)`.

    Separating unambiguous high-weight matches from competing/ambiguous matches lets Wave 3B allocate
    tighter blind-audit samples to high-risk strata rather than diluting Kish `n_eff` uniformly.
    """
    is_high = match_weight >= high_weight_threshold
    is_ambiguous = competing_candidates > 0 and (margin is None or margin < high_margin)
    if is_high:
        return "high_ambiguous" if is_ambiguous else "high_unambiguous"
    if has_corroboration and not is_ambiguous:
        return "mid_corroborated"
    return "mid_ambiguous"


def apply_anti_chaining_gate(
    records_by_id: Mapping[str, ProjectedPersonRecord],
    scored_pairs: Sequence[ScoredCandidatePair],
    *,
    known_negatives: frozenset[tuple[tuple[str, str], tuple[str, str]]] = frozenset(),
    config: MatcherConfig | None = None,
) -> tuple[list[AcceptedMatch], list[ReviewQueueItem], list[ReviewQueueItem], list[tuple[str, ...]]]:
    """Run the complete clean-room post-Splink anti-chaining graph gate.

    Stages:
    1. Hard Cannot-Link Layer on every candidate pair.
    2. Threshold split + initial-only / uncorroborated safety check -> candidate accept vs review.
    3. Optimal 1:1 Bipartite Assignment with margin `delta` abstention (when `mode == 'link_only'`).
    4. Iterative Articulation-Point / Bridge & Transitive Cannot-Link Gate on every `|V| >= 3` component.
    5. Ambiguity-aware sub-stratification of surviving accepted pairs.
    """
    cfg = MatcherConfig() if config is None else config
    norm_negatives = _canonicalize_negatives(known_negatives)

    rejected_cannot_link: list[ReviewQueueItem] = []
    review_queue: list[ReviewQueueItem] = []
    feasible_all: list[ScoredCandidatePair] = []

    # Stage 1: Hard Cannot-Link Layer.
    for pair in sorted(scored_pairs, key=lambda p: (p.left_id, p.right_id)):
        u = records_by_id[pair.left_id]
        v = records_by_id[pair.right_id]
        cl_hit = check_cannot_link(u, v, known_negatives=norm_negatives, config=cfg)
        if cl_hit is not None:
            reason_code, detail = cl_hit
            rejected_cannot_link.append(ReviewQueueItem(
                left_id=pair.left_id,
                right_id=pair.right_id,
                left_system=pair.left_system,
                left_source_id=pair.left_source_id,
                right_system=pair.right_system,
                right_source_id=pair.right_source_id,
                match_weight=pair.match_weight,
                match_probability=pair.match_probability,
                status="BLOCKED_CANNOT_LINK",
                reason=reason_code,
                detail=detail,
            ))
            continue

        # Initial-only given name NEVER auto-accepts without independent non-name corroboration.
        if (u.is_initial_only_given or v.is_initial_only_given) and not pair.has_corroboration:
            if pair.match_weight >= cfg.review_weight_threshold:
                review_queue.append(ReviewQueueItem(
                    left_id=pair.left_id,
                    right_id=pair.right_id,
                    left_system=pair.left_system,
                    left_source_id=pair.left_source_id,
                    right_system=pair.right_system,
                    right_source_id=pair.right_source_id,
                    match_weight=pair.match_weight,
                    match_probability=pair.match_probability,
                    status="REVIEW",
                    reason="initial_only_given_uncorroborated",
                    detail="initial-only given name without non-name corroboration",
                ))
            continue

        # Name-only pairs across different registries require corroboration when configured.
        if cfg.require_corroboration_for_auto_accept and not pair.has_corroboration:
            if pair.match_weight >= cfg.review_weight_threshold:
                review_queue.append(ReviewQueueItem(
                    left_id=pair.left_id,
                    right_id=pair.right_id,
                    left_system=pair.left_system,
                    left_source_id=pair.left_source_id,
                    right_system=pair.right_system,
                    right_source_id=pair.right_source_id,
                    match_weight=pair.match_weight,
                    match_probability=pair.match_probability,
                    status="REVIEW",
                    reason="name_only_without_corroboration",
                    detail="name-only match routed to review rather than auto-accepted",
                ))
            continue

        if pair.match_weight >= cfg.review_weight_threshold:
            feasible_all.append(pair)

    # Stage 2 & 3: 1:1 Optimal Bipartite Assignment (link_only) or threshold filter (dedupe_only).
    candidate_edges: dict[tuple[str, str], ScoredCandidatePair] = {}
    edge_margin: dict[tuple[str, str], float | None] = {}
    edge_competing: dict[tuple[str, str], int] = {}

    if cfg.mode == "link_only" and cfg.enforce_bipartite_in_link_only:
        chosen_list, ambig_items = solve_bipartite_assignment(
            feasible_all,
            accept_weight_threshold=cfg.accept_weight_threshold,
            margin_delta=cfg.bipartite_margin,
        )
        review_queue.extend(ambig_items)
        chosen_keys: set[tuple[str, str]] = set()
        ambig_keys: set[tuple[str, str]] = {
            (r.left_id, r.right_id) if r.left_id < r.right_id else (r.right_id, r.left_id)
            for r in ambig_items
        }
        for pair, margin, comp_n in chosen_list:
            ek = (pair.left_id, pair.right_id) if pair.left_id < pair.right_id else (pair.right_id, pair.left_id)
            candidate_edges[ek] = pair
            edge_margin[ek] = margin
            edge_competing[ek] = comp_n
            chosen_keys.add(ek)
        # Route BOTH unchosen high-weight competing edges (P1 #2) and mid-band pairs to review_queue!
        for pair in feasible_all:
            ek = (pair.left_id, pair.right_id) if pair.left_id < pair.right_id else (pair.right_id, pair.left_id)
            if ek in chosen_keys or ek in ambig_keys:
                continue
            if pair.match_weight >= cfg.accept_weight_threshold:
                review_queue.append(ReviewQueueItem(
                    left_id=pair.left_id,
                    right_id=pair.right_id,
                    left_system=pair.left_system,
                    left_source_id=pair.left_source_id,
                    right_system=pair.right_system,
                    right_source_id=pair.right_source_id,
                    match_weight=pair.match_weight,
                    match_probability=pair.match_probability,
                    status="AMBIGUOUS",
                    reason="bipartite_unchosen_competing_edge",
                    detail=(
                        f"high-weight competing edge ({pair.match_weight:.2f} >= {cfg.accept_weight_threshold:.2f}) "
                        "not selected by 1:1 bipartite assignment"
                    ),
                ))
            else:
                review_queue.append(ReviewQueueItem(
                    left_id=pair.left_id,
                    right_id=pair.right_id,
                    left_system=pair.left_system,
                    left_source_id=pair.left_source_id,
                    right_system=pair.right_system,
                    right_source_id=pair.right_source_id,
                    match_weight=pair.match_weight,
                    match_probability=pair.match_probability,
                    status="REVIEW",
                    reason="below_accept_threshold",
                    detail=f"weight {pair.match_weight:.2f} in review band",
                ))
    else:
        # Compute per-node competing candidate weights for ambiguity tagging.
        incident_weights: dict[str, list[tuple[str, float]]] = defaultdict(list)
        for pair in feasible_all:
            incident_weights[pair.left_id].append((pair.right_id, pair.match_weight))
            incident_weights[pair.right_id].append((pair.left_id, pair.match_weight))

        for pair in feasible_all:
            ek = (pair.left_id, pair.right_id) if pair.left_id < pair.right_id else (pair.right_id, pair.left_id)
            if pair.match_weight >= cfg.accept_weight_threshold:
                candidate_edges[ek] = pair
                others = [
                    w for nbr, w in incident_weights[pair.left_id] if nbr != pair.right_id
                ] + [
                    w for nbr, w in incident_weights[pair.right_id] if nbr != pair.left_id
                ]
                edge_competing[ek] = len(others)
                edge_margin[ek] = None if not others else pair.match_weight - max(others)
            else:
                review_queue.append(ReviewQueueItem(
                    left_id=pair.left_id,
                    right_id=pair.right_id,
                    left_system=pair.left_system,
                    left_source_id=pair.left_source_id,
                    right_system=pair.right_system,
                    right_source_id=pair.right_source_id,
                    match_weight=pair.match_weight,
                    match_probability=pair.match_probability,
                    status="REVIEW",
                    reason="below_accept_threshold",
                    detail=f"weight {pair.match_weight:.2f} in review band",
                ))

    # Stage 4: Iterative Articulation-Point / Bridge & Transitive Cannot-Link Gate on |V| >= 3 clusters.
    active_nodes: set[str] = set()
    for u_id, v_id in candidate_edges:
        active_nodes.add(u_id)
        active_nodes.add(v_id)

    while True:
        cut_happened = False
        comps = _connected_components(active_nodes, candidate_edges)
        for comp in comps:
            if len(comp) < 3:
                continue

            comp_set = set(comp)
            adj: dict[str, list[str]] = defaultdict(list)
            comp_edges: list[tuple[str, str]] = []
            for ek in candidate_edges:
                if ek[0] in comp_set and ek[1] in comp_set:
                    adj[ek[0]].append(ek[1])
                    adj[ek[1]].append(ek[0])
                    comp_edges.append(ek)
            bridges = set(_find_bridges(comp, adj))

            # 4a. Transitive cannot-link check across ALL node pairs in the component.
            conflict_found: tuple[str, str, str, str] | None = None
            for i in range(len(comp)):
                u_rec = records_by_id[comp[i]]
                for j in range(i + 1, len(comp)):
                    v_rec = records_by_id[comp[j]]
                    cl_hit = check_cannot_link(u_rec, v_rec, known_negatives=norm_negatives, config=cfg)
                    if cl_hit is not None:
                        conflict_found = (comp[i], comp[j], cl_hit[0], cl_hit[1])
                        break
                if conflict_found is not None:
                    break

            if conflict_found is not None:
                c_u, c_v, cl_reason, cl_detail = conflict_found
                path_edges = _shortest_path_edges(c_u, c_v, adj) or comp_edges
                # Cut the weakest edge on the path (preferring a bridge if weights tie).
                cut_ek = min(
                    path_edges,
                    key=lambda ek: (candidate_edges[ek].match_weight, 0 if ek in bridges else 1, ek[0], ek[1]),
                )
                cut_pair = candidate_edges.pop(cut_ek)
                review_queue.append(ReviewQueueItem(
                    left_id=cut_pair.left_id,
                    right_id=cut_pair.right_id,
                    left_system=cut_pair.left_system,
                    left_source_id=cut_pair.left_source_id,
                    right_system=cut_pair.right_system,
                    right_source_id=cut_pair.right_source_id,
                    match_weight=cut_pair.match_weight,
                    match_probability=cut_pair.match_probability,
                    status="CUT_TRANSITIVE_CONFLICT",
                    reason=f"transitive_cannot_link:{cl_reason}",
                    trigger_left_id=c_u,
                    trigger_right_id=c_v,
                    detail=f"cut weakest bridge/edge preventing transitive merge of {c_u} and {c_v} ({cl_detail})",
                ))
                cut_happened = True
                break

            # 4b. Bridge / articulation-point gate (plus cycle fallback for 2-edge-connected temporal implausibility, P0 #3).
            temporal_problem = _component_temporal_implausible(comp, records_by_id, cfg)
            offending_bridges: list[tuple[float, tuple[str, str], str, str]] = []
            for b_ek in sorted(bridges):
                b_pair = candidate_edges[b_ek]
                # Compute sizes of the two subclusters separated by this bridge.
                sub_edges = {ek: p for ek, p in candidate_edges.items() if ek != b_ek and ek[0] in comp_set and ek[1] in comp_set}
                sub_comps = _connected_components(comp, sub_edges)
                sub_sizes = sorted(len(sc) for sc in sub_comps)
                joins_subclusters = len(sub_sizes) == 2 and sub_sizes[0] >= 2 and sub_sizes[1] >= 2

                # Check internal strength of the joined subclusters.
                internal_weights = [
                    candidate_edges[ek].match_weight for ek in comp_edges if ek != b_ek
                ]
                mean_internal = sum(internal_weights) / len(internal_weights) if internal_weights else b_pair.match_weight
                low_margin_bridge = b_pair.match_weight < cfg.accept_weight_threshold + cfg.bridge_min_margin
                weak_relative_bridge = joins_subclusters and (mean_internal - b_pair.match_weight >= cfg.bridge_min_margin)

                if temporal_problem is not None:
                    offending_bridges.append((
                        b_pair.match_weight,
                        b_ek,
                        "temporal_span_bridge_cut",
                        f"bridge creates implausible cluster span ({temporal_problem[0]})",
                    ))
                elif low_margin_bridge or weak_relative_bridge:
                    offending_bridges.append((
                        b_pair.match_weight,
                        b_ek,
                        "low_margin_bridge_cut",
                        (
                            f"articulation bridge weight {b_pair.match_weight:.2f} below "
                            f"margin gate (threshold+{cfg.bridge_min_margin:.1f}, subclusters={sub_sizes})"
                        ),
                    ))

            # If the component is temporally implausible and 2-edge-connected (no bridges), cut the weakest edge
            # along the path between the extreme-year nodes (mirroring Stage 4a cycle cutting; P0 #3).
            if not offending_bridges and temporal_problem is not None:
                desc, ext_a, ext_b = temporal_problem
                cycle_path = _shortest_path_edges(ext_a, ext_b, adj) or comp_edges
                weakest_ek = min(
                    cycle_path,
                    key=lambda ek: (candidate_edges[ek].match_weight, ek[0], ek[1]),
                )
                offending_bridges.append((
                    candidate_edges[weakest_ek].match_weight,
                    weakest_ek,
                    "temporal_span_cycle_cut",
                    f"cut weakest cycle edge between {ext_a} and {ext_b} ({desc})",
                ))

            if offending_bridges:
                offending_bridges.sort(key=lambda item: (item[0], item[1][0], item[1][1]))
                _, cut_ek, cut_reason, cut_detail = offending_bridges[0]
                cut_pair = candidate_edges.pop(cut_ek)
                review_queue.append(ReviewQueueItem(
                    left_id=cut_pair.left_id,
                    right_id=cut_pair.right_id,
                    left_system=cut_pair.left_system,
                    left_source_id=cut_pair.left_source_id,
                    right_system=cut_pair.right_system,
                    right_source_id=cut_pair.right_source_id,
                    match_weight=cut_pair.match_weight,
                    match_probability=cut_pair.match_probability,
                    status="CUT_BRIDGE",
                    reason=cut_reason,
                    detail=cut_detail,
                ))
                cut_happened = True
                break

        if not cut_happened:
            break

    # Stage 4c: Optional pure-Python Louvain/Leiden modularity & connectedness refinement
    # (opt-in via `enable_community_refinement=True`; default False preserves 100% legacy behavior).
    if cfg.enable_community_refinement and candidate_edges:
        ref_comps = _connected_components(active_nodes, candidate_edges)
        community_cuts = False
        for comp in ref_comps:
            if len(comp) < cfg.community_min_component_size:
                continue
            comp_set = set(comp)
            sub_edges = {
                ek: pair
                for ek, pair in candidate_edges.items()
                if ek[0] in comp_set and ek[1] in comp_set
            }
            res = refine_components_louvain_leiden(
                comp,
                sub_edges,
                records_by_id,
                known_negatives=norm_negatives,
                config=cfg,
            )
            split_threshold = max(cfg.community_min_modularity_gain, cfg.community_min_split_modularity)
            if len(res.communities) > 1 and (
                res.modularity_after > res.modularity_before + split_threshold
            ):
                for cut_ek in res.cut_edges:
                    cut_pair = candidate_edges.pop(cut_ek, None)
                    if cut_pair is None:
                        continue
                    review_queue.append(ReviewQueueItem(
                        left_id=cut_pair.left_id,
                        right_id=cut_pair.right_id,
                        left_system=cut_pair.left_system,
                        left_source_id=cut_pair.left_source_id,
                        right_system=cut_pair.right_system,
                        right_source_id=cut_pair.right_source_id,
                        match_weight=cut_pair.match_weight,
                        match_probability=cut_pair.match_probability,
                        status="CUT_COMMUNITY",
                        reason="louvain_leiden_community_split",
                        detail=(
                            f"Q {res.modularity_before:.4f}->{res.modularity_after:.4f} "
                            f"({len(res.communities)} communities)"
                        ),
                    ))
                    community_cuts = True

        # Final Stage 4a cannot-link verification asserting 0 remaining conflicts in every surviving cluster.
        if community_cuts:
            final_check_comps = _connected_components(active_nodes, candidate_edges)
            for comp in final_check_comps:
                if len(comp) < 2:
                    continue
                for i in range(len(comp)):
                    u_rec = records_by_id[comp[i]]
                    for j in range(i + 1, len(comp)):
                        v_rec = records_by_id[comp[j]]
                        cl_hit = check_cannot_link(u_rec, v_rec, known_negatives=norm_negatives, config=cfg)
                        if cl_hit is not None:
                            raise AssertionError(
                                f"Post-community refinement cannot-link violation {cl_hit[0]} "
                                f"between {comp[i]} and {comp[j]}"
                            )

    # Stage 5: Emit surviving accepted matches with ambiguity-aware audit sub-strata and final clusters.
    accepted: list[AcceptedMatch] = []
    for ek in sorted(candidate_edges):
        pair = candidate_edges[ek]
        margin = edge_margin.get(ek)
        comp_n = edge_competing.get(ek, 0)
        stratum = assign_audit_stratum(
            pair.match_weight,
            competing_candidates=comp_n,
            margin=margin,
            has_corroboration=pair.has_corroboration,
            high_weight_threshold=cfg.high_weight_threshold,
            high_margin=cfg.high_margin,
        )
        accepted.append(AcceptedMatch(
            left_id=pair.left_id,
            right_id=pair.right_id,
            left_system=pair.left_system,
            left_source_id=pair.left_source_id,
            right_system=pair.right_system,
            right_source_id=pair.right_source_id,
            match_weight=pair.match_weight,
            match_probability=pair.match_probability,
            audit_stratum=stratum,
            margin=margin,
            competing_candidates=comp_n,
            has_corroboration=pair.has_corroboration,
        ))

    final_clusters = [tuple(c) for c in _connected_components(records_by_id.keys(), candidate_edges)]
    review_queue.sort(key=lambda r: (r.status, r.left_id, r.right_id))
    rejected_cannot_link.sort(key=lambda r: (r.reason, r.left_id, r.right_id))
    return accepted, review_queue, rejected_cannot_link, final_clusters


class PersonMatcher:
    """Reusable Splink DuckDB Fellegi-Sunter + clean-room anti-chaining civic person matcher."""

    def __init__(
        self,
        *,
        config: MatcherConfig | None = None,
        normalizer: NameNormalizer | None = None,
        known_negatives: Iterable[tuple[tuple[str, str], tuple[str, str]]] = (),
    ) -> None:
        self.config = MatcherConfig() if config is None else config
        self.normalizer = load_default_normalizer() if normalizer is None else normalizer
        self.known_negatives: frozenset[tuple[tuple[str, str], tuple[str, str]]] = frozenset(
            _pair_key(left, right) for left, right in known_negatives
        )

    def _score_with_splink(
        self,
        left_proj: Sequence[ProjectedPersonRecord],
        right_proj: Sequence[ProjectedPersonRecord] | None = None,
    ) -> tuple[list[ScoredCandidatePair], dict[str, Any], bool]:
        """Run Splink 5.x on DuckDB over Arrow projections and return scored candidate pairs + model dict."""
        settings = _build_splink_settings(self.config)
        con = duckdb.connect(":memory:")
        # Single-threaded DuckDB during EM training keeps sampling and float reductions deterministic (P1 #3).
        con.execute(f"SET threads = {1 if self.config.train_em else 4}")
        con.execute("SET memory_limit = '2GB'")
        db_api = DuckDBAPI(connection=con)
        em_trained = False

        try:
            if self.config.mode == "link_only":
                if right_proj is None:
                    raise ValueError("link_only mode requires both `left` and `right` record sequences")
                if not left_proj or not right_proj:
                    return [], {}, False
                s_l = db_api.register(_records_to_arrow(left_proj), table_name="people_left", dataset_display_name="left")
                s_r = db_api.register(_records_to_arrow(right_proj), table_name="people_right", dataset_display_name="right")
                linker = Linker([s_l, s_r], settings, log_level="ERROR")
                records_by_id = {r.record_id: r for r in (*left_proj, *right_proj)}
            else:
                if len(left_proj) < 2:
                    return [], {}, False
                s_in = db_api.register(_records_to_arrow(left_proj), table_name="people_in")
                linker = Linker(s_in, settings, log_level="ERROR")
                records_by_id = {r.record_id: r for r in left_proj}

            if self.config.train_em:
                n_total = len(left_proj) + (len(right_proj) if right_proj else 0)
                if n_total >= self.config.min_em_records:
                    linker.training.estimate_u_using_random_sampling(
                        max_pairs=min(100_000, n_total * 20),
                        seed=self.config.em_seed,
                    )
                    # Train EM across two orthogonal blocking rules so each comparison's m-probabilities
                    # are estimated on pairs not blocked on that comparison itself (P1 #3).
                    for em_rule in (block_on("last_compact"), block_on("state", "org_norm")):
                        try:
                            linker.training.estimate_parameters_using_expectation_maximisation(
                                em_rule,
                                fix_u_probabilities=True,
                            )
                            em_trained = True
                        except Exception:  # noqa: BLE001
                            # If an orthogonal block has zero pairs in a slice, retain calibrated priors.
                            continue

            preds_arrow = linker.inference.predict().as_pyarrow_table()
            model_dict = linker.misc.save_model_to_json()
        finally:
            con.close()

        scored: list[ScoredCandidatePair] = []
        if preds_arrow.num_rows > 0:
            uid_l_col = preds_arrow["unique_id_l"].to_pylist()
            uid_r_col = preds_arrow["unique_id_r"].to_pylist()
            mw_col = preds_arrow["match_weight"].to_pylist()
            mp_col = preds_arrow["match_probability"].to_pylist()
            for uid_l, uid_r, mw, mp in zip(uid_l_col, uid_r_col, mw_col, mp_col, strict=True):
                if uid_l == uid_r:
                    continue
                u = records_by_id[uid_l]
                v = records_by_id[uid_r]
                scored.append(ScoredCandidatePair(
                    left_id=uid_l,
                    right_id=uid_r,
                    match_weight=float(mw),
                    match_probability=float(mp),
                    left_system=u.system,
                    left_source_id=u.source_id,
                    right_system=v.system,
                    right_source_id=v.source_id,
                    has_corroboration=_has_non_name_corroboration(u, v),
                ))

        scored.sort(key=lambda p: (p.left_id, p.right_id))
        return scored, model_dict, em_trained

    def run(
        self,
        records: Sequence[PersonMatchInput],
        *,
        right_records: Sequence[PersonMatchInput] | None = None,
    ) -> MatchResult:
        """Project records, score candidates in Splink DuckDB, apply anti-chaining gate, and emit manifest."""
        left_proj = [
            project_person_record(r, self.normalizer, once_per_entity_systems=self.config.once_per_entity_systems)
            for r in records
        ]
        right_proj = (
            [
                project_person_record(r, self.normalizer, once_per_entity_systems=self.config.once_per_entity_systems)
                for r in right_records
            ]
            if right_records is not None
            else None
        )
        all_proj = [*left_proj, *(right_proj or ())]
        records_by_id: dict[str, ProjectedPersonRecord] = {}
        for rec in all_proj:
            if rec.record_id in records_by_id:
                raise ValueError(f"Duplicate PersonMatchInput.record_id: {rec.record_id!r}")
            records_by_id[rec.record_id] = rec

        scored, model_dict, em_trained = self._score_with_splink(left_proj, right_proj)
        accepted, review_queue, rejected_cl, clusters = apply_anti_chaining_gate(
            records_by_id,
            scored,
            known_negatives=self.known_negatives,
            config=self.config,
        )

        # Strip volatile Splink random `linker_uid` and round floats to 8 decimals so config_digest is deterministic.
        def _canonicalize_json(obj: Any) -> Any:
            if isinstance(obj, float):
                return round(obj, 8)
            if isinstance(obj, dict):
                return {k: _canonicalize_json(v) for k, v in obj.items()}
            if isinstance(obj, list):
                return [_canonicalize_json(v) for v in obj]
            return obj

        stable_model = _canonicalize_json({k: v for k, v in model_dict.items() if k != "linker_uid"})
        manifest_payload = {
            "matcher_version": MATCHER_VERSION,
            "normalizer_version": self.normalizer.version,
            "mode": self.config.mode,
            "accept_weight_threshold": self.config.accept_weight_threshold,
            "review_weight_threshold": self.config.review_weight_threshold,
            "high_weight_threshold": self.config.high_weight_threshold,
            "bipartite_margin": self.config.bipartite_margin,
            "bridge_min_margin": self.config.bridge_min_margin,
            "once_per_entity_systems": sorted(self.config.once_per_entity_systems),
            "term_frequency_adjustments": self.config.term_frequency_adjustments,
            "em_trained": em_trained,
            "splink_model": stable_model,
        }
        if self.config.enable_community_refinement:
            manifest_payload["enable_community_refinement"] = True
            manifest_payload["community_min_component_size"] = self.config.community_min_component_size
            manifest_payload["community_resolution"] = self.config.community_resolution
            manifest_payload["community_min_modularity_gain"] = self.config.community_min_modularity_gain
            manifest_payload["community_min_split_modularity"] = self.config.community_min_split_modularity
            manifest_payload["community_min_internal_density_ratio"] = self.config.community_min_internal_density_ratio
            manifest_payload["community_max_levels"] = self.config.community_max_levels
            manifest_payload["community_max_iterations"] = self.config.community_max_iterations
        config_digest = sha256(
            json.dumps(manifest_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

        manifest = MatchRunManifest(
            matcher_version=MATCHER_VERSION,
            splink_version=importlib.metadata.version("splink"),
            duckdb_version=duckdb.__version__,
            normalizer_version=self.normalizer.version,
            mode=self.config.mode,
            config_digest=config_digest,
            term_frequency_adjustments=self.config.term_frequency_adjustments,
            em_trained=em_trained,
            accept_weight_threshold=self.config.accept_weight_threshold,
            review_weight_threshold=self.config.review_weight_threshold,
            bipartite_margin=self.config.bipartite_margin,
            bridge_min_margin=self.config.bridge_min_margin,
            input_left_count=len(left_proj),
            input_right_count=len(right_proj) if right_proj is not None else 0,
            scored_pairs_count=len(scored),
            accepted_count=len(accepted),
            review_queue_count=len(review_queue),
            rejected_cannot_link_count=len(rejected_cl),
            cluster_count=len(clusters),
        )
        return MatchResult(
            accepted=accepted,
            review_queue=review_queue,
            rejected_cannot_link=rejected_cl,
            clusters=clusters,
            scored_pairs=scored,
            manifest=manifest,
        )
