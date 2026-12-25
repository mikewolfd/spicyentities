"""Declarative Wave 3B connector for Catalyst PUDL SEC 10-K Exhibit 21 subsidiaries.

Hard structural, hygiene, and anti-bleed invariants:
1. **Strict Column Allowlist (`guard:pudl-no-eia-bleed`):** Projects ONLY primary SEC 10-K
   Exhibit 21 columns (`filename_sec10k`, `report_date`, `parent_company_cik`,
   `parent_company_name`, `subsidiary_company_name`, `subsidiary_company_location`,
   `fraction_owned`, optional `subsidiary_cik`). Hard-quarantines ALL EIA/FERC derived
   linkage columns (`company_id_eia`, `utility_id_eia`, `plant_id_eia`, `eia_*`, `ferc_*`)
   at Parquet projection time so upstream utility linker bleed (such as
   ``meta group inc <-> Cubico USA``) is never read or emitted.
2. **Deterministic HTML/OCR Garbage Filter:** Rejects blank strings, unbalanced parentheses
   (``'bermuda) ltd'``), raw HTML tags/entities, `< 3` ASCII letters (``'mg'``), boilerplate
   headers/footnotes (``'continued'``, ``'see note 1'``, ``'exhibit 21'``), and pure legal
   suffix or pure jurisdiction strings (``'LLC'``, ``'Delaware'``, ``'Cayman Islands'``),
   logging exact rejection counts by reason to ``ctx.scratch_dir / 'pudl_ex21_filter_stats.json'``.
3. **Bounded Filing-Period Dating (Coverage Ends 2023):** Every edge carries
   ``validity_basis='filing_period'``, ``valid_from=date(island_min_year, 1, 1)``, and
   ``valid_through=island_max_report_date`` — NEVER open-ended!
4. **Two-Tier Identity + Gaps-and-Islands Multi-Year Collapse:**
   - Verified non-self ``subsidiary_cik`` resolving to an active ``sec`` org ->
     ``pudl_ex21_subsidiary_of`` (``sec -> sec``, ``assertion_basis='publisher_stated'``).
   - Clean unlinked subsidiary strings (~98%) -> deterministic parent-CIK-scoped Tier-2
     ``ref_org`` keyed by ``pudl-ex21-sub:<sha16(parent_cik|norm_name|norm_jurisdiction)>``
     (``anchor_system='pudl_ex21_sub'``, ``mint_tier='tier2_ref'``,
     ``role_or_kind='sec_exhibit21_subsidiary'``) so unrelated parents' ``Holdings LLC``
     never collide or merge; falls back to ``org_mention`` when ``allow_tier2_mint=False``.
   - Multi-year contiguous filing spans (gap <= 1 calendar year) collapse via gaps-and-islands
     into one dated episode per ``(child, parent, island)``.
"""

from __future__ import annotations

import csv
import json
import math
import re
import tempfile
import unicodedata
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.connectors._io import (
    clean_text as _clean_text,
)
from spicyentities.connectors._io import (
    compact_json as _compact_json,
)
from spicyentities.connectors._io import (
    open_bounded_duckdb as _open_duckdb,
)
from spicyentities.connectors._io import (
    parse_iso_date,
)
from spicyentities.connectors._io import (
    register_parquet_view as _register_parquet_literal,
)
from spicyentities.connectors._io import (
    table_from_rows as _table_from_rows,
)
from spicyentities.names import normalize_name
from spicyentities.relationships import mention_identifier
from spicyentities.rulings import S8_CONFIRMED_PERSONS
from spicyentities.sec_owner_kind import PORTUGUESE_SA_TRAP_CIKS

PUDL_EX21_METHOD_VERSION = "pudl-ex21-connector@1.0"
PUDL_EX21_ACTOR = "connector:pudl-ex21"
PUDL_EX21_SUB_SYSTEM = "pudl_ex21_sub"
PUDL_EX21_SUB_KEY_RE = re.compile(r"^pudl-ex21-sub:[0-9a-f]{16}$")

CATEGORY_TRUNCATED_STUB = "pudl-ex21-truncated-stub"
CATEGORY_MUTUAL_COFILER_CYCLE = "pudl-ex21-mutual-cofiler-cycle"
# Registered rulings in rulings.RULINGS matching each queue category's disposition:
# - truncated parser-junk stubs are closed deterministically under pudl-ex21-html-garbage-filtered
# - bidirectional co-registrant 2-cycles are held cleanly on org_mention under e3-s11-upstream-held
RULING_TRUNCATED_STUB = "pudl-ex21-html-garbage-filtered"
RULING_MUTUAL_COFILER_CYCLE = "e3-s11-upstream-held"

ALLOWED_EX21_COLUMNS: tuple[str, ...] = (
    "filename_sec10k",
    "report_date",
    "parent_company_cik",
    "parent_company_name",
    "subsidiary_company_name",
    "subsidiary_company_location",
    "fraction_owned",
    "subsidiary_cik",
)
COLUMN_ALIASES: Mapping[str, str] = {
    "central_index_key": "parent_company_cik",
    "cik": "parent_company_cik",
    "company_name": "parent_company_name",
    "subsidiary_name": "subsidiary_company_name",
    "subsidiary_location": "subsidiary_company_location",
    "ownership_percentage": "fraction_owned",
}
_FORBIDDEN_COL_RE = re.compile(
    r"(?i)(?:^|_)eia(?:_|$)|(?:^|_)ferc[0-9]*(?:_|$)|^company_id_eia$|^utility_id_eia$|^plant_id_eia$"
)

_HTML_OR_ENTITY_RE = re.compile(
    r"(?i)<\s*/?\s*(?:tr|td|th|table|tbody|thead|p|br|div|span|font|b|i|u|a|sup|sub|li|ul|ol|xml|ix:[a-z0-9_-]+)\b"
    r"|&(?:nbsp|amp|lt|gt|quot|apos|mdash|ndash|#\d{1,6}|#x[0-9a-f]{1,6});"
)
_BOILERPLATE_PREFIX_RE = re.compile(
    r"(?i)^(?:"
    r"exhibit\s*21(?:\.[0-9]+)?\b"
    r"|subsidiaries\s+of\b"
    r"|list\s+of\s+subsidiaries\b"
    r"|name\s+of\s+subsidiar(?:y|ies)\b"
    r"|jurisdiction(?:\s+of)?\b"
    r"|state\s+or\s+(?:other\s+)?jurisdiction\b"
    r"|state\s+of\s+(?:incorporation|organization|formation)\b"
    r"|country\s+of\s+(?:incorporation|organization|formation)\b"
    r"|place\s+of\s+(?:incorporation|organization)\b"
    r"|page\s+[0-9]+\b"
    r"|continued\b"
    r"|see\s+note\b"
    r"|note\s+[0-9]+\b"
    r"|footnote\s+[0-9]+\b"
    r"|none(?:\s*$|\s*[\(\[\-\:\;\,\.])"
    r"|n/a(?:\s*$|\s*[\(\[\-\:\;\,\.])"
    r"|not\s+applicable\b"
    r"|total\s*$"
    r"|percentage\s+of\s+(?:voting|ownership)\b"
    r"|https?://"
    r"|www\."
    r")"
)
_ASCII_LETTER_RE = re.compile(r"[A-Za-z]")
_TOKEN_RE = re.compile(r"[a-z]+")
_ALNUM_TOKEN_RE = re.compile(r"[a-z0-9]+")
_CIK_DIGITS_RE = re.compile(r"^[0-9]{1,10}$")
# Collapse multi-word and dotted legal-form abbreviations without splitting mid-acronym
# (left anchor `(?<![A-Za-z0-9.])` and right anchor `(?![A-Za-z0-9])(?!\.[A-Za-z0-9])`
# protect "U.S.A.", "A.L.P. Inc", "A.B.V. Inc", "C.V.S. Inc", "G.E. Capital", "S.C. Johnson").
_MULTIWORD_LEGAL_SUFFIX_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9.])(?:"
    r"s\.?\s+de\s+r\.?l\.?(?:\s+de\s+c\.?v\.?)?"
    r"|s\.a\.?\s+r\.l\.?"
    r")(?![A-Za-z0-9])(?!\.[A-Za-z0-9])"
)
_DOTTED_LEGAL_SUFFIX_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9.])(?:"
    r"l\.l\.l\.p|l\.l\.c|l\.l\.p|l\.p|l\.c|"
    r"s\.a\.r\.l|s\.a\.s|s\.r\.l|s\.p\.a|s\.a|c\.v|b\.v|n\.v|r\.l|"
    r"p\.l\.c|p\.c|p\.a|n\.a|a\.g|k\.k|u\.s\.a"
    r")\.?(?![A-Za-z0-9])(?!\.[A-Za-z0-9])"
)

# Unambiguous trailing legal suffixes and dangling connectors stripped iteratively from the
# right edge only (preserving leading acronyms like "SCS Corporation", "PA Darby", or "A & A S.R.L.").
_TRAILING_LEGAL_SUFFIX_TOKENS: frozenset[str] = frozenset(
    {
        "inc",
        "incorporated",
        "llc",
        "lc",
        "pllc",
        "corp",
        "corporation",
        "ltd",
        "limited",
        "lp",
        "llp",
        "lllp",
        "plc",
        "co",
        "company",
        "companies",
        "sa",
        "nv",
        "bv",
        "ag",
        "gmbh",
        "mbh",
        "sarl",
        "sas",
        "srl",
        "pty",
        "pte",
        "spa",
        "oy",
        "kk",
        "cv",
        "ltda",
        "sro",
        "kft",
        "kg",
        "ulc",
        "spol",
        "rl",
        "pc",
        "pa",
        "na",
        "sderl",
        "sderldecv",
        "de",
        "of",
        "and",
    }
)
_LEADING_STRIP_TOKENS: frozenset[str] = frozenset(
    {
        "the",
        "of",
        "and",
        "de",
        "inc",
        "incorporated",
        "llc",
        "pllc",
        "corp",
        "corporation",
        "ltd",
        "limited",
        "lp",
        "llp",
        "lllp",
        "plc",
        "company",
        "companies",
        "gmbh",
        "sarl",
        "srl",
        "ltda",
        "mbh",
        "sderl",
        "sderldecv",
    }
)
GENERIC_CORPORATE_STUB_WORDS: frozenset[str] = frozenset(
    {
        "management",
        "systems",
        "group",
        "holdings",
        "services",
        "partners",
        "properties",
        "investments",
        "ventures",
        "capital",
        "enterprises",
        "industries",
        "international",
        "solutions",
        "technologies",
        "consulting",
        "financial",
        "development",
        "operations",
        "resources",
        "corp",
        "inc",
        "llc",
        # Singular forms of the same bare generic corporate nouns
        "holding",
        "system",
        "service",
        "partner",
        "property",
        "investment",
        "venture",
        "enterprise",
        "industry",
        "solution",
        "technology",
        "operation",
        "resource",
    }
)

_PURE_LEGAL_SUFFIX_TOKENS: frozenset[str] = frozenset(
    {
        "llc",
        "l",
        "lc",
        "inc",
        "incorporated",
        "corp",
        "corporation",
        "ltd",
        "limited",
        "lp",
        "llp",
        "lllp",
        "plc",
        "co",
        "company",
        "sa",
        "nv",
        "bv",
        "ag",
        "gmbh",
        "sarl",
        "sas",
        "srl",
        "pty",
        "pte",
        "spa",
        "ab",
        "as",
        "oy",
        "kk",
        "pc",
        "pa",
        "na",
        "fsb",
        "the",
        "of",
        "and",
        "in",
        "a",
        "de",
        "cv",
        "ltda",
        "sderl",
        "sderldecv",
    }
)
_PURE_JURISDICTION_TOKENS: frozenset[str] = frozenset(
    {
        "alabama",
        "alaska",
        "arizona",
        "arkansas",
        "california",
        "colorado",
        "connecticut",
        "delaware",
        "florida",
        "georgia",
        "hawaii",
        "idaho",
        "illinois",
        "indiana",
        "iowa",
        "kansas",
        "kentucky",
        "louisiana",
        "maine",
        "maryland",
        "massachusetts",
        "michigan",
        "minnesota",
        "mississippi",
        "missouri",
        "montana",
        "nebraska",
        "nevada",
        "hampshire",
        "jersey",
        "mexico",
        "york",
        "north",
        "south",
        "new",
        "west",
        "carolina",
        "dakota",
        "ohio",
        "oklahoma",
        "oregon",
        "pennsylvania",
        "rhode",
        "island",
        "tennessee",
        "texas",
        "utah",
        "vermont",
        "virginia",
        "washington",
        "wisconsin",
        "wyoming",
        "district",
        "columbia",
        "puerto",
        "rico",
        "usa",
        "us",
        "uk",
        "united",
        "states",
        "kingdom",
        "america",
        "bermuda",
        "cayman",
        "islands",
        "british",
        "virgin",
        "luxembourg",
        "ireland",
        "netherlands",
        "singapore",
        "hong",
        "kong",
        "canada",
        "ontario",
        "quebec",
        "alberta",
        "england",
        "wales",
        "scotland",
        "germany",
        "france",
        "switzerland",
        "japan",
        "china",
        "australia",
        "india",
        "brazil",
        "guernsey",
        "barbados",
        "bahamas",
        "panama",
        "mauritius",
        "cyprus",
        "malta",
        "belgium",
        "spain",
        "italy",
        "sweden",
        "norway",
        "denmark",
        "finland",
        "poland",
        "austria",
        "korea",
        "taiwan",
    }
)


def is_forbidden_eia_ferc_column(name: str) -> bool:
    """Return True if column belongs to quarantined PUDL EIA/FERC fuzzy linkage columns."""
    return bool(_FORBIDDEN_COL_RE.search(name.strip()))


def filter_allowed_ex21_columns(
    columns: Iterable[str],
) -> tuple[dict[str, str], list[str]]:
    """Return ``(canonical_to_source_col, quarantined_columns)`` enforcing strict allowlist."""
    allowed = set(ALLOWED_EX21_COLUMNS)
    selected: dict[str, str] = {}
    quarantined: list[str] = []
    for raw_col in columns:
        if is_forbidden_eia_ferc_column(raw_col):
            quarantined.append(raw_col)
            continue
        low = raw_col.strip().lower()
        canonical = low if low in allowed else COLUMN_ALIASES.get(low)
        if canonical is not None and canonical not in selected:
            selected[canonical] = raw_col
    return selected, sorted(quarantined)


def normalize_sec_cik(raw: object) -> str | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        text = str(raw)
    elif isinstance(raw, float):
        if not math.isfinite(raw) or not raw.is_integer():
            return None
        text = str(int(raw))
    else:
        text = _clean_text(raw)
        if text.endswith(".0") and text[:-2].isdigit():
            text = text[:-2]
    if not _CIK_DIGITS_RE.fullmatch(text) or int(text) <= 0:
        return None
    return text.zfill(10)


def _parse_date(raw: object) -> date | None:
    return parse_iso_date(raw, allow_compact_yyyymmdd=True)


def _parse_fraction(raw: object) -> float | None:
    if raw is None or isinstance(raw, bool):
        return None
    pct = False
    if isinstance(raw, (int, float)):
        val = float(raw)
    else:
        text = _clean_text(raw)
        if not text:
            return None
        pct = text.endswith("%")
        if pct:
            text = text[:-1].strip()
        try:
            val = float(text)
        except ValueError:
            return None
        if pct:
            val /= 100.0
    if not math.isfinite(val) or val <= 0.0:
        return None
    if not pct and 1.0 < val <= 100.0:
        val /= 100.0
    if val > 1.0:
        return None
    return round(val, 6)


def _has_unbalanced_parens(text: str) -> bool:
    depth = 0
    for ch in text:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth < 0:
                return True
    return depth != 0


def _fold_unicode_accents(text: str) -> str:
    """Apply NFD accent folding matching ``spicyentities.names.normalize_name()``."""
    if text.isascii():
        return text
    folded = unicodedata.normalize("NFD", unicodedata.normalize("NFC", text))
    return "".join(ch for ch in folded if not unicodedata.combining(ch))


def _collapse_legal_forms_lower(text: str) -> str:
    """Fold Unicode accents, lowercase, and collapse multi-word/dotted legal forms safely."""
    folded = _fold_unicode_accents(text).lower()
    collapsed = _MULTIWORD_LEGAL_SUFFIX_RE.sub(
        lambda m: re.sub(r"[^a-z]+", "", m.group(0)), folded
    )
    return _DOTTED_LEGAL_SUFFIX_RE.sub(
        lambda m: m.group(0).replace(".", ""), collapsed
    )


def stripped_ex21_core_tokens(raw_name: object) -> tuple[str, ...]:
    """Return alphanumeric core tokens after Unicode accent folding, punctuation, and legal-suffix stripping.

    Applies NFD accent folding (matching ``names.normalize_name()``), collapses multi-word
    and dotted legal forms (e.g. ``S. de R.L. de C.V.``, ``S.à r.l.``, ``L.L.C.``, ``P.C.``)
    with strict left/right anchors so acronyms like ``U.S.A.``, ``C.V.S.``, ``A.L.P.``,
    ``A.B.V.``, and ``G.E.`` are never split mid-acronym, and iteratively strips trailing
    legal suffixes plus leading articles / unambiguous leading legal fragments without
    mangling company prefixes such as ``SCS Corporation``, ``PA Darby``, or ``Ö Management, Inc.``.
    """
    text = _clean_text(raw_name)
    if not text:
        return ()
    collapsed = _collapse_legal_forms_lower(text)
    tokens = _ALNUM_TOKEN_RE.findall(collapsed)
    while tokens and tokens[-1] in _TRAILING_LEGAL_SUFFIX_TOKENS:
        tokens.pop()
    while tokens and tokens[0] in _LEADING_STRIP_TOKENS:
        tokens.pop(0)
    while tokens and tokens[-1] in _TRAILING_LEGAL_SUFFIX_TOKENS:
        tokens.pop()
    return tuple(tokens)


def is_truncated_ex21_stub(raw_name: object) -> bool:
    """Return True iff ``raw_name`` strips to an empty core or single generic corporate word."""
    text = _clean_text(raw_name)
    if not text:
        return False
    core = stripped_ex21_core_tokens(text)
    return not core or (len(core) == 1 and core[0] in GENERIC_CORPORATE_STUB_WORDS)


_USA_DOTTED_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9.])u\.s\.a\.?(?![A-Za-z0-9])(?!\.[A-Za-z0-9])"
)


def classify_ex21_subsidiary_name(raw_name: object) -> tuple[bool, str | None]:
    """Deterministic HTML/OCR garbage & truncated-stub filter matching ``spicy_docs.sources.pudl_ex21``."""
    text = _clean_text(raw_name)
    if not text:
        return False, "empty_or_blank"
    if _HTML_OR_ENTITY_RE.search(text):
        return False, "html_or_entity_markup"
    if _has_unbalanced_parens(text):
        return False, "unbalanced_parentheses"
    if _BOILERPLATE_PREFIX_RE.search(text):
        return False, "header_or_footnote_boilerplate"
    folded = _fold_unicode_accents(text)
    if len(folded) <= 2 or len(_ASCII_LETTER_RE.findall(folded)) < 3:
        return False, "too_short_or_few_letters"
    jur_probe = _USA_DOTTED_RE.sub("usa", folded.lower())
    tokens = _ALNUM_TOKEN_RE.findall(jur_probe)
    if not tokens:
        return False, "too_short_or_few_letters"
    if not any(
        tok not in _PURE_LEGAL_SUFFIX_TOKENS and tok not in _PURE_JURISDICTION_TOKENS
        for tok in tokens
    ):
        if any(tok in _PURE_JURISDICTION_TOKENS for tok in tokens):
            return False, "pure_legal_suffix_or_jurisdiction"
        return False, "truncated_generic_stub"
    core = stripped_ex21_core_tokens(text)
    if not core or (len(core) == 1 and core[0] in GENERIC_CORPORATE_STUB_WORDS):
        return False, "truncated_generic_stub"
    return True, None


def _build_truncated_stub_queue_row(
    *,
    parent_cik: str,
    stub_norm_key: str,
    sample_raw_stub: str,
    sample_filing: str | None,
    observation_count: int,
    now_utc: datetime,
    pin_sha: str,
) -> dict[str, Any]:
    handle = mention_identifier(
        CATEGORY_TRUNCATED_STUB, f"{parent_cik}|{stub_norm_key}"
    )
    locator = (
        f"spicy-regs:pudl_ex21_subsidiaries@sha256:{pin_sha}"
        f"#{_compact_json({'filing': sample_filing, 'parent_cik': parent_cik, 'reason': 'truncated_generic_stub', 'stub': sample_raw_stub})}"
    )
    return {
        "record_kind": "review_queue",
        "entity_kind": "organization",
        "left_source_system": "org_mention",
        "left_source_identifier": handle,
        "right_source_system": None,
        "right_source_identifier": None,
        "verdict_or_proposed": "rejected",
        "evidence_grade": None,
        "method_version": PUDL_EX21_METHOD_VERSION,
        "actor": PUDL_EX21_ACTOR,
        "created_at": now_utc,
        "retracted_at": None,
        "rationale_or_detail": (
            f"parent_cik={parent_cik}; raw_stub={sample_raw_stub}; "
            f"observation_count={observation_count}"
        ),
        "audience": "internal_evidence_only",
        "category": CATEGORY_TRUNCATED_STUB,
        "reason": (
            "Subsidiary name stripped to empty or single generic corporate word "
            "(truncated Exhibit 21 parser stub)"
        ),
        "locator": locator,
        "disposition": "closed",
        "ruling": RULING_TRUNCATED_STUB,
        "source_sha256": pin_sha,
    }


def _build_mutual_cofiler_cycle_queue_row(
    *,
    lo_cik: str,
    hi_cik: str,
    ab_episodes: int,
    ba_episodes: int,
    ab_filing: str | None,
    ba_filing: str | None,
    now_utc: datetime,
    pin_sha: str,
) -> dict[str, Any]:
    handle = mention_identifier(
        CATEGORY_MUTUAL_COFILER_CYCLE, f"{lo_cik}<->{hi_cik}"
    )
    locator = (
        f"spicy-regs:pudl_ex21_subsidiaries@sha256:{pin_sha}"
        f"#{_compact_json({'cik_a': lo_cik, 'cik_b': hi_cik, 'filing_ab': ab_filing, 'filing_ba': ba_filing, 'reason': 'mutual_cofiler_2cycle'})}"
    )
    return {
        "record_kind": "review_queue",
        "entity_kind": "organization",
        "left_source_system": "org_mention",
        "left_source_identifier": handle,
        "right_source_system": None,
        "right_source_identifier": None,
        "verdict_or_proposed": "unsure",
        "evidence_grade": None,
        "method_version": PUDL_EX21_METHOD_VERSION,
        "actor": PUDL_EX21_ACTOR,
        "created_at": now_utc,
        "retracted_at": None,
        "rationale_or_detail": (
            f"Mutual co-filer 2-cycle suppressed: sec:{lo_cik} <-> sec:{hi_cik} "
            f"(ab_episodes={ab_episodes}, ba_episodes={ba_episodes}, "
            f"filings=[{ab_filing or ''},{ba_filing or ''}])"
        ),
        "audience": "internal_evidence_only",
        "category": CATEGORY_MUTUAL_COFILER_CYCLE,
        "reason": (
            "Bidirectional pudl_ex21_subsidiary_of 2-cycle detected "
            "(co-registrant 10-K filing); both directions suppressed"
        ),
        "locator": locator,
        "disposition": "held",
        "ruling": RULING_MUTUAL_COFILER_CYCLE,
        "source_sha256": pin_sha,
    }


def make_parent_scoped_sub_key(
    parent_cik: str, norm_sub_name: str, norm_jurisdiction: str
) -> str:
    """Deterministic parent-CIK-scoped key ``pudl-ex21-sub:<sha16>`` preventing cross-parent collisions."""
    digest = sha256(
        f"{parent_cik}|{norm_sub_name}|{norm_jurisdiction}".encode()
    ).hexdigest()[:16]
    return f"pudl-ex21-sub:{digest}"


def _load_base_sec_context(
    base_tables: Mapping[str, Path],
    *,
    as_of: date,
    scratch_dir: Path | None = None,
) -> tuple[set[str] | None, set[str], set[str]]:
    """Return ``(active_pub_sec_or_none, all_sec_ciks, all_sec_person_ciks)`` from ``base_tables``."""
    base_blocked_persons = set(S8_CONFIRMED_PERSONS) | set(PORTUGUESE_SA_TRAP_CIKS)
    ids_path = base_tables.get("linked/entity-identifiers")
    if ids_path is None or not Path(ids_path).is_file():
        return None, set(), base_blocked_persons
    orgs_path = base_tables.get("linked/organizations")
    if scratch_dir is not None:
        Path(scratch_dir).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        dir=scratch_dir, prefix="pudl_ex21_base_"
    ) as tmp_dir_str:
        con = _open_duckdb(temp_dir=Path(tmp_dir_str) / "spill")
        try:
            _register_parquet_literal(con, "base_ids", Path(ids_path))
            all_sec: set[str] = set()
            all_sec_person: set[str] = set(base_blocked_persons)
            for sys_name, raw_id in con.execute(
                """
                SELECT DISTINCT source_system, TRIM(source_identifier)
                FROM base_ids
                WHERE source_system IN ('sec', 'sec_person')
                  AND source_identifier IS NOT NULL
                """
            ).fetchall():
                cik = normalize_sec_cik(raw_id)
                if cik is None:
                    continue
                if sys_name == "sec":
                    all_sec.add(cik)
                elif sys_name == "sec_person":
                    all_sec_person.add(cik)

            if orgs_path is not None and Path(orgs_path).is_file():
                _register_parquet_literal(con, "base_orgs", Path(orgs_path))
                rows = con.execute(
                    """
                    SELECT DISTINCT TRIM(i.source_identifier)
                    FROM base_ids AS i
                    JOIN base_orgs AS o ON o.org_id = i.org_id
                    WHERE i.entity_kind = 'organization'
                      AND i.source_system = 'sec'
                      AND i.audience = 'publishable'
                      AND (i.valid_from IS NULL OR i.valid_from <= ?)
                      AND (i.valid_through IS NULL OR i.valid_through >= ?)
                      AND o.status = 'active'
                      AND o.audience = 'publishable'
                    """,
                    [as_of, as_of],
                ).fetchall()
            else:
                rows = con.execute(
                    """
                    SELECT DISTINCT TRIM(source_identifier)
                    FROM base_ids
                    WHERE entity_kind = 'organization'
                      AND source_system = 'sec'
                      AND audience = 'publishable'
                      AND (valid_from IS NULL OR valid_from <= ?)
                      AND (valid_through IS NULL OR valid_through >= ?)
                    """,
                    [as_of, as_of],
                ).fetchall()
        finally:
            con.close()
    active_pub = {cik for (raw,) in rows if (cik := normalize_sec_cik(raw)) is not None}
    return active_pub, all_sec, all_sec_person


def _load_base_sec_ciks(
    base_tables: Mapping[str, Path], *, as_of: date
) -> set[str] | None:
    """Return active, publishable, in-period base SEC CIKs, or None when base_tables lacks identifiers."""
    active_pub, _, _ = _load_base_sec_context(base_tables, as_of=as_of)
    return active_pub


def _load_base_pudl_canonical(
    base_tables: Mapping[str, Path],
    *,
    scratch_dir: Path | None = None,
) -> dict[str, str]:
    """Return ``pudl_ex21_sub -> canonical_name`` already indexed in ``base_tables`` (1-hop redirect aware)."""
    b_ids_p = base_tables.get("linked/entity-identifiers")
    b_orgs_p = base_tables.get("linked/organizations")
    b_red_p = base_tables.get("linked/entity-redirects")
    if (
        not b_ids_p
        or not b_orgs_p
        or not Path(b_ids_p).is_file()
        or not Path(b_orgs_p).is_file()
    ):
        return {}
    if scratch_dir is not None:
        Path(scratch_dir).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        dir=scratch_dir, prefix="pudl_ex21_base_sub_"
    ) as tmp_dir_str:
        con = _open_duckdb(temp_dir=Path(tmp_dir_str) / "spill")
        try:
            _register_parquet_literal(con, "_b_ids_p21", Path(b_ids_p))
            _register_parquet_literal(con, "_b_orgs_p21", Path(b_orgs_p))
            b_org_cols = {
                str(r[0]).lower()
                for r in con.execute("DESCRIBE _b_orgs_p21").fetchall()
            }
            cname_expr = (
                "o.canonical_name" if "canonical_name" in b_org_cols else "''::VARCHAR"
            )
            if b_red_p and Path(b_red_p).is_file():
                _register_parquet_literal(con, "_b_red_p21", Path(b_red_p))
                red_j = "LEFT JOIN _b_red_p21 AS r ON r.superseded_id = i.org_id"
                res_o = "COALESCE(r.current_id, i.org_id)"
            else:
                red_j = ""
                res_o = "i.org_id"
            out: dict[str, str] = {}
            for sid_b, cname_b in con.execute(
                f"""
                SELECT i.source_identifier, {cname_expr}
                FROM _b_ids_p21 AS i
                {red_j}
                JOIN _b_orgs_p21 AS o ON o.org_id = {res_o}
                WHERE i.entity_kind = 'organization'
                  AND i.source_system = '{PUDL_EX21_SUB_SYSTEM}'
                """
            ).fetchall():
                if sid_b is not None:
                    out[str(sid_b)] = str(cname_b or "")
            return out
        finally:
            con.close()


def _iter_allowlisted_rows(path: Path) -> tuple[Iterable[dict[str, Any]], list[str]]:
    """Read ONLY allowlisted Exhibit 21 columns from Parquet or CSV (hard-quarantining EIA/FERC)."""
    path = Path(path)
    required = {"parent_company_cik", "report_date", "subsidiary_company_name"}

    if path.suffix.lower() == ".parquet":
        pf = pq.ParquetFile(path)
        canonical_to_source, quarantined = filter_allowed_ex21_columns(
            pf.schema_arrow.names
        )
        missing = sorted(required - set(canonical_to_source))
        if missing:
            raise ValueError(
                f"PUDL Ex-21 Parquet {path.name} missing required column(s): {missing}"
            )
        projected = list(canonical_to_source.values())
        assert not any(is_forbidden_eia_ferc_column(c) for c in projected)

        def _gen_pq() -> Iterable[dict[str, Any]]:
            for batch in pf.iter_batches(batch_size=16_384, columns=projected):
                cols = batch.to_pydict()
                for idx in range(batch.num_rows):
                    yield {
                        can: cols[src][idx] for can, src in canonical_to_source.items()
                    }

        return _gen_pq(), quarantined

    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            raise ValueError(f"PUDL Ex-21 CSV {path.name} has empty header")
        canonical_to_source, quarantined = filter_allowed_ex21_columns(
            reader.fieldnames
        )
        missing = sorted(required - set(canonical_to_source))
        if missing:
            raise ValueError(
                f"PUDL Ex-21 CSV {path.name} missing required column(s): {missing}"
            )

    def _gen_csv() -> Iterable[dict[str, Any]]:
        with path.open("r", encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            for row in reader:
                yield {can: row.get(src) for can, src in canonical_to_source.items()}

    return _gen_csv(), quarantined


def _collapse_gaps_and_islands(
    observations: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Collapse multi-year filings with gap <= 1 calendar year into contiguous bounded episodes."""
    by_year: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for obs in observations:
        by_year[obs["report_date"].year].append(obs)

    sorted_years = sorted(by_year)
    islands: list[list[int]] = []
    for yr in sorted_years:
        if not islands or yr - islands[-1][-1] > 1:
            islands.append([yr])
        else:
            islands[-1].append(yr)

    episodes: list[dict[str, Any]] = []
    for yr_span in islands:
        span_obs = [obs for yr in yr_span for obs in by_year[yr]]
        dates = [obs["report_date"] for obs in span_obs]
        min_dt = min(dates)
        max_dt = max(dates)
        # Prefer latest stated non-null fraction_owned within the island.
        frac = None
        for obs in sorted(
            span_obs,
            key=lambda r: (r["report_date"], r["filename_sec10k"] or ""),
            reverse=True,
        ):
            if obs["fraction_owned"] is not None:
                frac = obs["fraction_owned"]
                break
        filings = sorted(
            {obs["filename_sec10k"] for obs in span_obs if obs["filename_sec10k"]}
        )
        episodes.append(
            {
                "valid_from": date(yr_span[0], 1, 1),
                "valid_through": max_dt,  # Bounded filing_period — NEVER None / open-ended!
                "first_observed_on": min_dt,
                "last_observed_on": max_dt,
                "observation_count": len(span_obs),
                "fraction_owned": frac,
                "sample_filing": filings[-1] if filings else None,
                "years": [yr_span[0], yr_span[-1]],
            }
        )
    return episodes


@dataclass(frozen=True, slots=True)
class PudlEx21Connector:
    """Declarative Wave 3B connector for Catalyst PUDL SEC 10-K Exhibit 21 subsidiaries."""

    name: str = "pudl_ex21"
    version: str = "3b.1.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "hybrid"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=lambda: StatutoryWallAttestation(
            excludes_52_usc_30111_a_4=True,
            excludes_5_usc_13107=True,
            excludes_daniel_anderl_pii=True,
            ein_never_merge_key=True,
            private_individuals_internal=True,
            notes=(
                "Reads strictly allowlisted SEC 10-K Exhibit 21 corporate subsidiary columns; "
                "hard-quarantines all PUDL EIA/FERC fuzzy linkage columns (zero meta group inc <-> "
                "Cubico USA bleed); filters HTML/OCR garbage; emits bounded filing_period episodes only."
            ),
        )
    )
    raw_visual_review_ref: RawVisualReviewRef = field(
        default_factory=lambda: RawVisualReviewRef(
            ticket_id="ss-3b-pudl-ex21",
            review_doc_path="evaluation/visual-reviews/pudl-ex21-visual-review.md",
            original_path="raw/pudl/core_sec10k__assn_exhibit_21_subsidiaries_and_filings.parquet",
            original_sha256="0" * 64,
            locator_or_page="core_sec10k__assn_exhibit_21_subsidiaries_and_filings.parquet#sample:2023",
            viewed_image_path="evaluation/visual-reviews/pudl-ex21-sample.png",
            sample_limits=(
                "Pending live Catalyst PUDL 2023 raw-artifact visual review prior to 3-INT Step 5 admission; "
                "EIA/FERC bleed and HTML/OCR garbage rules verified against documented defects."
            ),
            disposition="unresolved_gap",
        )
    )
    lineage_entry_ref: str = "evaluation/lineage.md#pudl-sec-ex21"
    identifier_systems: tuple[str, ...] = ("sec", PUDL_EX21_SUB_SYSTEM)
    relationship_types: tuple[str, ...] = ("pudl_ex21_subsidiary_of",)
    asserters: tuple[str, ...] = ("sec:pudl-exhibit21",)

    def _extract_parquet_duckdb(
        self,
        ctx: ConnectorContext,
        pin: Any,
        pin_sha: str,
        base_sec_ciks: set[str] | None,
        all_base_sec_ciks: set[str],
        all_base_sec_person_ciks: set[str],
    ) -> ConnectorOutput:
        """Bounded-memory DuckDB + Arrow path for multi-million-row PUDL Exhibit 21 Parquet files."""
        path = Path(pin.path)
        pf = pq.ParquetFile(path)
        canonical_to_source, quarantined_cols = filter_allowed_ex21_columns(
            pf.schema_arrow.names
        )
        required = {"parent_company_cik", "report_date", "subsidiary_company_name"}
        missing = sorted(required - set(canonical_to_source))
        if missing:
            raise ValueError(
                f"PUDL Ex-21 Parquet {path.name} missing required column(s): {missing}"
            )
        projected = list(canonical_to_source.values())
        assert not any(is_forbidden_eia_ferc_column(c) for c in projected)

        ctx.scratch_dir.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            dir=ctx.scratch_dir, prefix="pudl_ex21_duck_"
        ) as duck_dir_str:
            duck_dir = Path(duck_dir_str)
            tmp_db = duck_dir / "pudl_ex21.duckdb"
            tmp_spill = duck_dir / "duckdb_spill"
            con = _open_duckdb(temp_dir=tmp_spill, db_path=tmp_db)
            try:
                _register_parquet_literal(con, "raw_pq", path)

                def _col_or_null(can: str) -> str:
                    src = canonical_to_source.get(can)
                    if src is None:
                        return f'NULL::VARCHAR AS "{can}"'
                    qsrc = '"' + src.replace('"', '""') + '"'
                    return f'{qsrc} AS "{can}"'

                proj_sql = ", ".join(_col_or_null(c) for c in ALLOWED_EX21_COLUMNS)
                con.execute(f"CREATE TEMP VIEW proj_pq AS SELECT {proj_sql} FROM raw_pq")

                total_rows = int(con.execute("SELECT COUNT(*) FROM proj_pq").fetchone()[0])

                # 1. Normalize distinct parent_company_cik values using exact Python normalize_sec_cik.
                raw_pciks = [
                    r[0]
                    for r in con.execute(
                        "SELECT DISTINCT CAST(parent_company_cik AS VARCHAR) FROM proj_pq WHERE parent_company_cik IS NOT NULL"
                    ).fetchall()
                ]
                pcik_keys: list[str] = []
                pcik_vals: list[str] = []
                for rv in raw_pciks:
                    norm = normalize_sec_cik(rv)
                    if norm is not None:
                        pcik_keys.append(rv)
                        pcik_vals.append(norm)
                con.register(
                    "map_pcik",
                    pa.table(
                        {
                            "raw_val": pa.array(pcik_keys, type=pa.string()),
                            "norm_cik": pa.array(pcik_vals, type=pa.string()),
                        }
                    ),
                )
                if base_sec_ciks is not None:
                    con.register(
                        "base_ciks",
                        pa.table(
                            {"cik": pa.array(sorted(base_sec_ciks), type=pa.string())}
                        ),
                    )
                    base_filter_sql = "m.norm_cik IN (SELECT cik FROM base_ciks)"
                else:
                    base_filter_sql = "TRUE"
                con.register(
                    "blocked_sub_ciks",
                    pa.table(
                        {
                            "cik": pa.array(
                                sorted(all_base_sec_ciks | all_base_sec_person_ciks),
                                type=pa.string(),
                            )
                        }
                    ),
                )

                # 2. Normalize distinct report_date values using exact Python _parse_date.
                raw_dates = [
                    r[0]
                    for r in con.execute(
                        "SELECT DISTINCT CAST(report_date AS VARCHAR) FROM proj_pq WHERE report_date IS NOT NULL"
                    ).fetchall()
                ]
                dt_keys: list[str] = []
                dt_vals: list[date] = []
                for rv in raw_dates:
                    pd_val = _parse_date(rv)
                    if pd_val is not None:
                        dt_keys.append(rv)
                        dt_vals.append(pd_val)
                con.register(
                    "map_dates",
                    pa.table(
                        {
                            "raw_val": pa.array(dt_keys, type=pa.string()),
                            "report_dt": pa.array(dt_vals, type=pa.date32()),
                        }
                    ),
                )

                # 3. Stage parent/date-valid rows (cuts 3.62M -> ~1.92M before name classification).
                con.execute(
                    f"""
                    CREATE TABLE stage_base AS
                    SELECT
                        m.norm_cik AS parent_cik,
                        ({base_filter_sql}) AS parent_in_base,
                        md.report_dt AS report_dt,
                        CAST(p.subsidiary_company_name AS VARCHAR) AS raw_sub_name,
                        CAST(p.subsidiary_company_location AS VARCHAR) AS raw_sub_loc,
                        CAST(p.fraction_owned AS VARCHAR) AS raw_frac,
                        CAST(p.filename_sec10k AS VARCHAR) AS raw_filing,
                        CAST(p.subsidiary_cik AS VARCHAR) AS raw_sub_cik
                    FROM proj_pq AS p
                    LEFT JOIN map_pcik AS m ON CAST(p.parent_company_cik AS VARCHAR) = m.raw_val
                    LEFT JOIN map_dates AS md ON CAST(p.report_date AS VARCHAR) = md.raw_val
                    """
                )

                # 4. Classify distinct subsidiary_company_name values matching base parents with exact Python rules.
                raw_snames = [
                    r[0]
                    for r in con.execute(
                        """
                        SELECT DISTINCT raw_sub_name
                        FROM stage_base
                        WHERE parent_cik IS NOT NULL AND parent_in_base AND report_dt IS NOT NULL
                          AND raw_sub_name IS NOT NULL
                        """
                    ).fetchall()
                ]
                sn_raw: list[str] = []
                sn_ok: list[bool] = []
                sn_reason: list[str | None] = []
                sn_clean: list[str | None] = []
                sn_norm: list[str | None] = []
                for rv in raw_snames:
                    ok, reason = classify_ex21_subsidiary_name(rv)
                    if not ok:
                        clean_rej = _clean_text(rv)
                        stub_norm = (
                            (normalize_name(clean_rej) or clean_rej.lower())
                            if reason == "truncated_generic_stub" and clean_rej
                            else None
                        )
                        sn_raw.append(rv)
                        sn_ok.append(False)
                        sn_reason.append(reason or "invalid_subsidiary_name")
                        sn_clean.append(
                            clean_rej if reason == "truncated_generic_stub" else None
                        )
                        sn_norm.append(stub_norm)
                    else:
                        clean_s = _clean_text(rv)
                        norm_s = normalize_name(clean_s)
                        if not norm_s:
                            sn_raw.append(rv)
                            sn_ok.append(False)
                            sn_reason.append("empty_normalized_name")
                            sn_clean.append(None)
                            sn_norm.append(None)
                        else:
                            sn_raw.append(rv)
                            sn_ok.append(True)
                            sn_reason.append(None)
                            sn_clean.append(clean_s)
                            sn_norm.append(norm_s)
                con.register(
                    "map_sub_name",
                    pa.table(
                        {
                            "raw_val": pa.array(sn_raw, type=pa.string()),
                            "is_clean": pa.array(sn_ok, type=pa.bool_()),
                            "reject_reason": pa.array(sn_reason, type=pa.string()),
                            "sub_name": pa.array(sn_clean, type=pa.string()),
                            "norm_sub": pa.array(sn_norm, type=pa.string()),
                        }
                    ),
                )

                # 5. Normalize distinct locations, fractions, and subsidiary CIKs.
                raw_locs = [
                    r[0]
                    for r in con.execute(
                        """
                        SELECT DISTINCT raw_sub_loc FROM stage_base
                        WHERE parent_cik IS NOT NULL AND parent_in_base AND report_dt IS NOT NULL
                          AND raw_sub_loc IS NOT NULL
                        """
                    ).fetchall()
                ]
                loc_raw: list[str] = []
                loc_clean: list[str | None] = []
                loc_norm: list[str] = []
                for rv in raw_locs:
                    cl = _clean_text(rv)
                    loc_raw.append(rv)
                    loc_clean.append(cl or None)
                    loc_norm.append(normalize_name(cl) if cl else "")
                con.register(
                    "map_loc",
                    pa.table(
                        {
                            "raw_val": pa.array(loc_raw, type=pa.string()),
                            "sub_loc": pa.array(loc_clean, type=pa.string()),
                            "norm_jur": pa.array(loc_norm, type=pa.string()),
                        }
                    ),
                )

                raw_fracs = [
                    r[0]
                    for r in con.execute(
                        """
                        SELECT DISTINCT raw_frac FROM stage_base
                        WHERE parent_cik IS NOT NULL AND parent_in_base AND report_dt IS NOT NULL
                          AND raw_frac IS NOT NULL
                        """
                    ).fetchall()
                ]
                fr_raw: list[str] = []
                fr_vals: list[float | None] = []
                for rv in raw_fracs:
                    fr_raw.append(rv)
                    fr_vals.append(_parse_fraction(rv))
                con.register(
                    "map_frac",
                    pa.table(
                        {
                            "raw_val": pa.array(fr_raw, type=pa.string()),
                            "frac": pa.array(fr_vals, type=pa.float64()),
                        }
                    ),
                )

                raw_sciks = [
                    r[0]
                    for r in con.execute(
                        """
                        SELECT DISTINCT raw_sub_cik FROM stage_base
                        WHERE parent_cik IS NOT NULL AND parent_in_base AND report_dt IS NOT NULL
                          AND raw_sub_cik IS NOT NULL
                        """
                    ).fetchall()
                ]
                sc_raw: list[str] = []
                sc_vals: list[str] = []
                for rv in raw_sciks:
                    nc = normalize_sec_cik(rv)
                    if nc is not None:
                        sc_raw.append(rv)
                        sc_vals.append(nc)
                con.register(
                    "map_scik",
                    pa.table(
                        {
                            "raw_val": pa.array(sc_raw, type=pa.string()),
                            "sub_cik": pa.array(sc_vals, type=pa.string()),
                        }
                    ),
                )

                # 6. Compute exact sequential rejection counts matching original Python cascade!
                rejection_counts: dict[str, int] = {}
                for reason_key, cnt in con.execute(
                    """
                    SELECT
                        CASE
                            WHEN s.parent_cik IS NULL THEN 'invalid_parent_cik'
                            WHEN NOT s.parent_in_base THEN 'parent_cik_not_in_base'
                            WHEN s.report_dt IS NULL THEN 'invalid_report_date'
                            WHEN s.raw_sub_name IS NULL THEN 'empty_or_blank'
                            WHEN NOT COALESCE(sn.is_clean, FALSE) THEN COALESCE(sn.reject_reason, 'empty_or_blank')
                            WHEN sc.sub_cik IS NOT NULL AND sc.sub_cik = s.parent_cik THEN 'self_cik_link'
                            ELSE NULL
                        END AS rej_reason,
                        COUNT(*) AS cnt
                    FROM stage_base AS s
                    LEFT JOIN map_sub_name AS sn ON s.raw_sub_name = sn.raw_val
                    LEFT JOIN map_scik AS sc ON s.raw_sub_cik = sc.raw_val
                    GROUP BY 1
                    """
                ).fetchall():
                    if reason_key is not None:
                        rejection_counts[str(reason_key)] = int(cnt)

                # 6b. Collect deduplicated truncated-stub review_queue candidates before dropping stage_base.
                now_utc = datetime(
                    ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC
                )
                jq_rows: list[dict[str, Any]] = []
                stub_queue_rows = con.execute(
                    """
                    WITH stub_obs AS (
                        SELECT
                            s.parent_cik,
                            s.report_dt,
                            sn.sub_name AS raw_stub,
                            sn.norm_sub AS stub_norm_key,
                            NULLIF(
                                TRIM(regexp_replace(
                                    regexp_replace(replace(COALESCE(s.raw_filing, ''), chr(160), ' '), '[[:cntrl:]]+', ' ', 'g'),
                                    '\\s+', ' ', 'g'
                                )),
                                ''
                            ) AS filename_sec10k
                        FROM stage_base AS s
                        JOIN map_sub_name AS sn
                          ON s.raw_sub_name = sn.raw_val
                         AND NOT sn.is_clean
                         AND sn.reject_reason = 'truncated_generic_stub'
                        WHERE s.parent_cik IS NOT NULL
                          AND s.parent_in_base
                          AND s.report_dt IS NOT NULL
                          AND sn.sub_name IS NOT NULL
                          AND sn.norm_sub IS NOT NULL
                    )
                    SELECT
                        parent_cik,
                        stub_norm_key,
                        arg_max(raw_stub, struct_pack(dt := report_dt, f := COALESCE(filename_sec10k, ''), n := raw_stub)) AS sample_raw_stub,
                        arg_max(filename_sec10k, struct_pack(dt := report_dt, f := COALESCE(filename_sec10k, ''), n := raw_stub)) AS sample_filing,
                        CAST(COUNT(*) AS BIGINT) AS obs_count
                    FROM stub_obs
                    GROUP BY parent_cik, stub_norm_key
                    ORDER BY parent_cik ASC, stub_norm_key ASC
                    """
                ).fetchall()
                for p_cik, st_norm, st_raw, st_filing, st_cnt in stub_queue_rows:
                    jq_rows.append(
                        _build_truncated_stub_queue_row(
                            parent_cik=str(p_cik),
                            stub_norm_key=str(st_norm),
                            sample_raw_stub=str(st_raw),
                            sample_filing=str(st_filing) if st_filing is not None else None,
                            observation_count=int(st_cnt),
                            now_utc=now_utc,
                            pin_sha=pin_sha,
                        )
                    )
                truncated_stub_queue_count = len(stub_queue_rows)

                # 7. Materialize clean observations with Case A vs Case B child_system / child_id
                # plus parent-scoped raw_sub_key and raw subsidiary_cik for subsidiary_cik id_claims.
                sub_sys_lit = PUDL_EX21_SUB_SYSTEM if ctx.allow_tier2_mint else "org_mention"
                case_a_sql = (
                    "sc.sub_cik IS NOT NULL AND sc.sub_cik IN (SELECT cik FROM base_ciks)"
                    if base_sec_ciks is not None
                    else "sc.sub_cik IS NOT NULL"
                )
                con.execute(
                    f"""
                    CREATE TABLE clean_obs AS
                    SELECT
                        s.parent_cik,
                        s.report_dt,
                        CAST(EXTRACT(YEAR FROM s.report_dt) AS INTEGER) AS report_year,
                        sn.sub_name,
                        sn.norm_sub,
                        ml.sub_loc,
                        COALESCE(ml.norm_jur, '') AS norm_jur,
                        mf.frac AS fraction_owned,
                        NULLIF(
                            TRIM(regexp_replace(
                                regexp_replace(replace(COALESCE(s.raw_filing, ''), chr(160), ' '), '[[:cntrl:]]+', ' ', 'g'),
                                '\\s+', ' ', 'g'
                            )),
                            ''
                        ) AS filename_sec10k,
                        sc.sub_cik AS sub_cik,
                        concat('pudl-ex21-sub:', substr(sha256(concat(s.parent_cik, '|', sn.norm_sub, '|', COALESCE(ml.norm_jur, ''))), 1, 16)) AS raw_sub_key,
                        CASE WHEN {case_a_sql} THEN 'sec' ELSE '{sub_sys_lit}' END AS child_system,
                        CASE WHEN {case_a_sql} THEN sc.sub_cik
                             ELSE concat('pudl-ex21-sub:', substr(sha256(concat(s.parent_cik, '|', sn.norm_sub, '|', COALESCE(ml.norm_jur, ''))), 1, 16))
                        END AS child_id,
                        CASE WHEN {case_a_sql} THEN 'publisher_stated' ELSE 'publisher_stated_name_endpoint' END AS assertion_basis
                    FROM stage_base AS s
                    JOIN map_sub_name AS sn ON s.raw_sub_name = sn.raw_val AND sn.is_clean
                    LEFT JOIN map_loc AS ml ON s.raw_sub_loc = ml.raw_val
                    LEFT JOIN map_frac AS mf ON s.raw_frac = mf.raw_val
                    LEFT JOIN map_scik AS sc ON s.raw_sub_cik = sc.raw_val
                    WHERE s.parent_cik IS NOT NULL
                      AND s.parent_in_base
                      AND s.report_dt IS NOT NULL
                      AND NOT (sc.sub_cik IS NOT NULL AND sc.sub_cik = s.parent_cik)
                    """
                )
                con.execute("DROP TABLE stage_base")

                # 8. Subsidiary metadata (latest report_date, deterministic tie-breaker including sub_loc).
                con.execute(
                    """
                    CREATE TABLE sub_meta AS
                    SELECT
                        child_id,
                        arg_max(parent_cik, struct_pack(dt := report_dt, f := COALESCE(filename_sec10k, ''), n := sub_name, loc := COALESCE(sub_loc, ''))) AS parent_cik,
                        arg_max(sub_name, struct_pack(dt := report_dt, f := COALESCE(filename_sec10k, ''), n := sub_name, loc := COALESCE(sub_loc, ''))) AS canonical_name,
                        arg_max(norm_sub, struct_pack(dt := report_dt, f := COALESCE(filename_sec10k, ''), n := sub_name, loc := COALESCE(sub_loc, ''))) AS normalized_name,
                        arg_max(sub_loc, struct_pack(dt := report_dt, f := COALESCE(filename_sec10k, ''), n := sub_name, loc := COALESCE(sub_loc, ''))) AS jurisdiction,
                        arg_max(filename_sec10k, struct_pack(dt := report_dt, f := COALESCE(filename_sec10k, ''), n := sub_name, loc := COALESCE(sub_loc, ''))) AS sample_filing
                    FROM clean_obs
                    WHERE child_system <> 'sec'
                    GROUP BY child_id
                    """
                )

                # 9. Gaps-and-islands collapse in DuckDB SQL (gap <= 1 calendar year -> contiguous island).
                con.execute(
                    """
                    CREATE TABLE episodes AS
                    WITH distinct_years AS (
                        SELECT DISTINCT parent_cik, child_system, child_id, report_year
                        FROM clean_obs
                    ),
                    year_islands AS (
                        SELECT
                            parent_cik,
                            child_system,
                            child_id,
                            report_year,
                            SUM(CASE WHEN prev_yr IS NULL OR report_year - prev_yr > 1 THEN 1 ELSE 0 END)
                                OVER (PARTITION BY parent_cik, child_system, child_id ORDER BY report_year) AS island_id
                        FROM (
                            SELECT
                                parent_cik,
                                child_system,
                                child_id,
                                report_year,
                                LAG(report_year) OVER (PARTITION BY parent_cik, child_system, child_id ORDER BY report_year) AS prev_yr
                            FROM distinct_years
                        )
                    )
                    SELECT
                        c.parent_cik,
                        c.child_system,
                        c.child_id,
                        MIN(c.assertion_basis) AS assertion_basis,
                        MAKE_DATE(MIN(c.report_year), 1, 1) AS valid_from,
                        MAX(c.report_dt) AS valid_through,
                        MIN(c.report_dt) AS first_observed_on,
                        MAX(c.report_dt) AS last_observed_on,
                        CAST(COUNT(*) AS BIGINT) AS observation_count,
                        arg_max(c.fraction_owned, struct_pack(dt := c.report_dt, f := COALESCE(c.filename_sec10k, ''), frac := c.fraction_owned))
                            FILTER (WHERE c.fraction_owned IS NOT NULL) AS fraction_owned,
                        MAX(c.filename_sec10k) AS sample_filing,
                        MIN(c.report_year) AS min_yr,
                        MAX(c.report_year) AS max_yr
                    FROM clean_obs AS c
                    JOIN year_islands AS yi
                      ON yi.parent_cik = c.parent_cik
                     AND yi.child_system = c.child_system
                     AND yi.child_id = c.child_id
                     AND yi.report_year = c.report_year
                    GROUP BY c.parent_cik, c.child_system, c.child_id, yi.island_id
                    """
                )

                # 9b. Detect & suppress bidirectional sec <-> sec mutual co-filer 2-cycles!
                con.execute(
                    """
                    CREATE TABLE mutual_cofiler_pairs AS
                    WITH sec_pairs AS (
                        SELECT
                            child_id AS sub_cik,
                            parent_cik AS obj_cik,
                            CAST(COUNT(*) AS BIGINT) AS ep_count,
                            MAX(sample_filing) AS sample_filing
                        FROM episodes
                        WHERE child_system = 'sec'
                          AND child_id <> parent_cik
                        GROUP BY child_id, parent_cik
                    )
                    SELECT
                        a.sub_cik AS lo_cik,
                        a.obj_cik AS hi_cik,
                        a.ep_count AS ab_episodes,
                        b.ep_count AS ba_episodes,
                        a.sample_filing AS ab_filing,
                        b.sample_filing AS ba_filing
                    FROM sec_pairs AS a
                    JOIN sec_pairs AS b
                      ON a.sub_cik = b.obj_cik
                     AND a.obj_cik = b.sub_cik
                     AND a.sub_cik < a.obj_cik
                    ORDER BY a.sub_cik ASC, a.obj_cik ASC
                    """
                )
                mutual_pair_rows = con.execute(
                    """
                    SELECT lo_cik, hi_cik, ab_episodes, ba_episodes, ab_filing, ba_filing
                    FROM mutual_cofiler_pairs
                    ORDER BY lo_cik ASC, hi_cik ASC
                    """
                ).fetchall()
                mutual_2cycle_pairs_suppressed = len(mutual_pair_rows)
                mutual_2cycle_episodes_suppressed = sum(
                    int(r[2]) + int(r[3]) for r in mutual_pair_rows
                )
                for lo_c, hi_c, ab_ep, ba_ep, ab_f, ba_f in mutual_pair_rows:
                    jq_rows.append(
                        _build_mutual_cofiler_cycle_queue_row(
                            lo_cik=str(lo_c),
                            hi_cik=str(hi_c),
                            ab_episodes=int(ab_ep),
                            ba_episodes=int(ba_ep),
                            ab_filing=str(ab_f) if ab_f is not None else None,
                            ba_filing=str(ba_f) if ba_f is not None else None,
                            now_utc=now_utc,
                            pin_sha=pin_sha,
                        )
                    )
                con.execute(
                    """
                    CREATE TABLE suppressed_mutual_directed AS
                    SELECT lo_cik AS child_id, hi_cik AS parent_cik FROM mutual_cofiler_pairs
                    UNION ALL
                    SELECT hi_cik AS child_id, lo_cik AS parent_cik FROM mutual_cofiler_pairs
                    """
                )
                con.execute(
                    """
                    DELETE FROM episodes AS e
                    WHERE e.child_system = 'sec'
                      AND EXISTS (
                          SELECT 1
                          FROM suppressed_mutual_directed AS s
                          WHERE s.child_id = e.child_id
                            AND s.parent_cik = e.parent_cik
                      )
                    """
                )

                sha_lit = pin_sha.replace("'", "''")
                method_lit = PUDL_EX21_METHOD_VERSION.replace("'", "''")

                # 10. Emit subsidiary_cik id_claims cleanly (zero once_per_entity collisions):
                # - Case A1: sub_cik already resolved to active sec -> attach unique pudl_ex21_sub key
                #   onto sec org (only when raw_sub_key is not separately minted in sub_meta and the
                #   directed sec->sec pair was not suppressed as a mutual co-filer 2-cycle).
                # - Case A2: valid non-self sub_cik not in base sec/sec_person -> attach 1:1 unique
                #   sec CIK onto the newly minted Tier-2 pudl_ex21_sub org.
                if ctx.allow_tier2_mint:
                    id_claim_tbl = (
                        con.execute(
                            f"""
                            WITH case_a1_pairs AS (
                                SELECT
                                    raw_sub_key,
                                    MIN(child_id) AS sec_cik,
                                    MIN(parent_cik) AS parent_cik,
                                    MAX(filename_sec10k) AS sample_filing
                                FROM clean_obs AS co
                                WHERE co.child_system = 'sec'
                                  AND co.raw_sub_key NOT IN (SELECT child_id FROM sub_meta)
                                  AND NOT EXISTS (
                                      SELECT 1
                                      FROM suppressed_mutual_directed AS smd
                                      WHERE smd.child_id = co.child_id
                                        AND smd.parent_cik = co.parent_cik
                                  )
                                GROUP BY raw_sub_key
                                HAVING COUNT(DISTINCT child_id) = 1
                            ),
                            case_a2_raw AS (
                                SELECT
                                    child_id AS sub_key,
                                    sub_cik,
                                    parent_cik,
                                    filename_sec10k
                                FROM clean_obs
                                WHERE child_system = '{PUDL_EX21_SUB_SYSTEM}'
                                  AND sub_cik IS NOT NULL
                                  AND sub_cik NOT IN (SELECT cik FROM blocked_sub_ciks)
                            ),
                            case_a2_by_key AS (
                                SELECT
                                    sub_key,
                                    MIN(sub_cik) AS sub_cik,
                                    MIN(parent_cik) AS parent_cik,
                                    MAX(filename_sec10k) AS sample_filing
                                FROM case_a2_raw
                                GROUP BY sub_key
                                HAVING COUNT(DISTINCT sub_cik) = 1
                            ),
                            case_a2_unique_cik AS (
                                SELECT sub_cik
                                FROM case_a2_by_key
                                GROUP BY sub_cik
                                HAVING COUNT(*) = 1
                            ),
                            case_a2_pairs AS (
                                SELECT k.sub_key, k.sub_cik, k.parent_cik, k.sample_filing
                                FROM case_a2_by_key AS k
                                JOIN case_a2_unique_cik AS u ON u.sub_cik = k.sub_cik
                            ),
                            combined AS (
                                SELECT
                                    'organization'::VARCHAR AS entity_kind,
                                    'sec'::VARCHAR AS anchor_system,
                                    sec_cik AS anchor_identifier,
                                    '{PUDL_EX21_SUB_SYSTEM}'::VARCHAR AS source_system,
                                    raw_sub_key AS source_identifier,
                                    FALSE AS is_primary,
                                    NULL::DATE AS valid_from,
                                    NULL::DATE AS valid_through,
                                    'publishable'::VARCHAR AS audience,
                                    'E2'::VARCHAR AS evidence_grade,
                                    '{method_lit}'::VARCHAR AS method_version,
                                    '{sha_lit}'::VARCHAR AS source_sha256,
                                    concat(
                                        'spicy-regs:pudl_ex21_subsidiaries@sha256:{sha_lit}#',
                                        CAST(json_object('filing', sample_filing, 'parent_cik', parent_cik, 'sub_key', raw_sub_key, 'subsidiary_cik', sec_cik) AS VARCHAR)
                                    ) AS evidence_locator
                                FROM case_a1_pairs
                                UNION ALL
                                SELECT
                                    'organization'::VARCHAR AS entity_kind,
                                    '{PUDL_EX21_SUB_SYSTEM}'::VARCHAR AS anchor_system,
                                    sub_key AS anchor_identifier,
                                    'sec'::VARCHAR AS source_system,
                                    sub_cik AS source_identifier,
                                    FALSE AS is_primary,
                                    NULL::DATE AS valid_from,
                                    NULL::DATE AS valid_through,
                                    'publishable'::VARCHAR AS audience,
                                    'E2'::VARCHAR AS evidence_grade,
                                    '{method_lit}'::VARCHAR AS method_version,
                                    '{sha_lit}'::VARCHAR AS source_sha256,
                                    concat(
                                        'spicy-regs:pudl_ex21_subsidiaries@sha256:{sha_lit}#',
                                        CAST(json_object('filing', sample_filing, 'parent_cik', parent_cik, 'sub_key', sub_key, 'subsidiary_cik', sub_cik) AS VARCHAR)
                                    ) AS evidence_locator
                                FROM case_a2_pairs
                            )
                            SELECT * FROM combined
                            ORDER BY anchor_system ASC, anchor_identifier ASC, source_system ASC, source_identifier ASC
                            """
                        )
                        .to_arrow_table()
                        .cast(ID_CLAIM_SCHEMA)
                    )
                else:
                    id_claim_tbl = ID_CLAIM_SCHEMA.empty_table()

                clean_rows, distinct_pairs = con.execute(
                    "SELECT COUNT(*), COUNT(DISTINCT (parent_cik, child_system, child_id)) FROM clean_obs"
                ).fetchone()
                stats_payload = {
                    "total_rows_read": total_rows,
                    "clean_rows_emitted": int(clean_rows),
                    "rejected_rows": sum(rejection_counts.values()),
                    "rejected_by_reason": dict(sorted(rejection_counts.items())),
                    "quarantined_columns": quarantined_cols,
                    "distinct_parent_child_pairs": int(distinct_pairs),
                    "subsidiary_cik_id_claims_emitted": int(id_claim_tbl.num_rows),
                    "truncated_stub_queue_rows": truncated_stub_queue_count,
                    "mutual_cofiler_2cycle_pairs_suppressed": mutual_2cycle_pairs_suppressed,
                    "mutual_cofiler_2cycle_episodes_suppressed": mutual_2cycle_episodes_suppressed,
                }
                (ctx.scratch_dir / "pudl_ex21_filter_stats.json").write_text(
                    json.dumps(stats_payload, indent=2, sort_keys=True) + "\n",
                    encoding="utf-8",
                )

                if ctx.allow_tier2_mint:
                    # Collect any existing pudl_ex21_sub anchors already in base_tables and any
                    # pudl_ex21_sub keys attached to an existing SEC CIK via case_a1 id_claims so we
                    # NEVER emit a competing label_kind='canonical' onto an existing org!
                    a1_claimed_sub_keys: set[str] = set()
                    if id_claim_tbl.num_rows > 0:
                        for row_ic in id_claim_tbl.to_pylist():
                            if row_ic["source_system"] == PUDL_EX21_SUB_SYSTEM:
                                a1_claimed_sub_keys.add(str(row_ic["source_identifier"]))
                    base_pudl_canonical: dict[str, str] = {}
                    b_ids_p = ctx.base_tables.get("linked/entity-identifiers")
                    b_orgs_p = ctx.base_tables.get("linked/organizations")
                    b_red_p = ctx.base_tables.get("linked/entity-redirects")
                    if b_ids_p and b_orgs_p and Path(b_ids_p).is_file() and Path(b_orgs_p).is_file():
                        _register_parquet_literal(con, "_b_ids_p21", Path(b_ids_p))
                        _register_parquet_literal(con, "_b_orgs_p21", Path(b_orgs_p))
                        _b_org_cols = {
                            str(r[0]).lower()
                            for r in con.execute("DESCRIBE _b_orgs_p21").fetchall()
                        }
                        _cname_expr = (
                            "o.canonical_name"
                            if "canonical_name" in _b_org_cols
                            else "''::VARCHAR"
                        )
                        if b_red_p and Path(b_red_p).is_file():
                            _register_parquet_literal(con, "_b_red_p21", Path(b_red_p))
                            _red_j = "LEFT JOIN _b_red_p21 AS r ON r.superseded_id = i.org_id"
                            _res_o = "COALESCE(r.current_id, i.org_id)"
                        else:
                            _red_j = ""
                            _res_o = "i.org_id"
                        for sid_b, cname_b in con.execute(
                            f"""
                            SELECT i.source_identifier, {_cname_expr}
                            FROM _b_ids_p21 AS i
                            {_red_j}
                            JOIN _b_orgs_p21 AS o ON o.org_id = {_res_o}
                            WHERE i.entity_kind = 'organization'
                              AND i.source_system = '{PUDL_EX21_SUB_SYSTEM}'
                            """
                        ).fetchall():
                            if sid_b is not None:
                                base_pudl_canonical[str(sid_b)] = str(cname_b or "")

                    con.register(
                        "_a1_claimed_subs",
                        pa.table({"child_id": pa.array(sorted(a1_claimed_sub_keys), type=pa.string())}),
                    )
                    con.register(
                        "_base_pudl_subs",
                        pa.table({
                            "child_id": pa.array(list(base_pudl_canonical.keys()), type=pa.string()),
                            "base_name": pa.array(list(base_pudl_canonical.values()), type=pa.string()),
                        }),
                    )

                    entity_obs_tbl = (
                        con.execute(
                            f"""
                            SELECT
                                concat('pudl_ex21:sub:', sm.child_id) AS obs_key,
                                'organization'::VARCHAR AS entity_kind,
                                '{PUDL_EX21_SUB_SYSTEM}'::VARCHAR AS anchor_system,
                                sm.child_id AS anchor_identifier,
                                sm.canonical_name,
                                sm.normalized_name,
                                'sec_exhibit21_subsidiary'::VARCHAR AS role_or_kind,
                                NULL::VARCHAR AS parent_anchor_system,
                                NULL::VARCHAR AS parent_anchor_identifier,
                                NULL::VARCHAR AS state,
                                NULL::VARCHAR AS country,
                                NULL::BIGINT AS birth_year,
                                'active'::VARCHAR AS status,
                                'publishable'::VARCHAR AS audience,
                                'tier2_ref'::VARCHAR AS mint_tier,
                                '{sha_lit}'::VARCHAR AS source_sha256,
                                concat(
                                    'spicy-regs:pudl_ex21_subsidiaries@sha256:{sha_lit}#',
                                    CAST(json_object('filing', sm.sample_filing, 'parent_cik', sm.parent_cik, 'sub_key', sm.child_id) AS VARCHAR)
                                ) AS evidence_locator
                            FROM sub_meta AS sm
                            ANTI JOIN _a1_claimed_subs AS a1 ON a1.child_id = sm.child_id
                            ORDER BY obs_key ASC
                            """
                        )
                        .to_arrow_table()
                        .cast(ENTITY_OBS_SCHEMA)
                    )
                    label_tbl = (
                        con.execute(
                            f"""
                            SELECT
                                'organization'::VARCHAR AS entity_kind,
                                '{PUDL_EX21_SUB_SYSTEM}'::VARCHAR AS anchor_system,
                                sm.child_id AS anchor_identifier,
                                CASE
                                    WHEN a1.child_id IS NOT NULL OR bp.child_id IS NOT NULL THEN 'alias'
                                    ELSE 'canonical'
                                END::VARCHAR AS label_kind,
                                sm.canonical_name AS label,
                                CAST(0 AS BIGINT) AS tenure,
                                NULL::DATE AS valid_from,
                                NULL::DATE AS valid_through,
                                '{sha_lit}'::VARCHAR AS source_sha256
                            FROM sub_meta AS sm
                            LEFT JOIN _a1_claimed_subs AS a1 ON a1.child_id = sm.child_id
                            LEFT JOIN _base_pudl_subs AS bp ON bp.child_id = sm.child_id
                            WHERE NOT (bp.child_id IS NOT NULL AND bp.base_name = sm.canonical_name)
                            ORDER BY anchor_identifier ASC, label_kind ASC, label ASC, tenure ASC
                            """
                        )
                        .to_arrow_table()
                        .cast(LABEL_CLAIM_SCHEMA)
                    )
                else:
                    entity_obs_tbl = ENTITY_OBS_SCHEMA.empty_table()
                    label_tbl = LABEL_CLAIM_SCHEMA.empty_table()

                rel_tbl = (
                    con.execute(
                        f"""
                        SELECT
                            'pudl_ex21_subsidiary_of'::VARCHAR AS relationship_type,
                            'organization'::VARCHAR AS subject_kind,
                            e.child_system AS subject_system,
                            e.child_id AS subject_identifier,
                            CASE WHEN e.child_system = 'org_mention' THEN sm.canonical_name ELSE NULL::VARCHAR END AS subject_mention_text,
                            'organization'::VARCHAR AS object_kind,
                            'sec'::VARCHAR AS object_system,
                            e.parent_cik AS object_identifier,
                            NULL::VARCHAR AS object_mention_text,
                            e.valid_from,
                            e.valid_through,
                            'filing_period'::VARCHAR AS validity_basis,
                            e.first_observed_on,
                            e.last_observed_on,
                            e.observation_count,
                            CASE
                                WHEN e.fraction_owned IS NOT NULL AND sm.jurisdiction IS NOT NULL
                                    THEN CAST(json_object('fraction_owned', e.fraction_owned, 'jurisdiction', sm.jurisdiction) AS VARCHAR)
                                WHEN e.fraction_owned IS NOT NULL
                                    THEN CAST(json_object('fraction_owned', e.fraction_owned) AS VARCHAR)
                                WHEN sm.jurisdiction IS NOT NULL
                                    THEN CAST(json_object('jurisdiction', sm.jurisdiction) AS VARCHAR)
                                ELSE NULL::VARCHAR
                            END AS role_detail,
                            'sec:pudl-exhibit21'::VARCHAR AS asserted_by,
                            '{method_lit}'::VARCHAR AS method_version,
                            concat(
                                'spicy-regs:pudl_ex21_subsidiaries@sha256:{sha_lit}#',
                                CAST(json_object(
                                    'child', e.child_id,
                                    'filing', e.sample_filing,
                                    'parent_cik', e.parent_cik,
                                    'years', json_array(e.min_yr, e.max_yr)
                                ) AS VARCHAR)
                            ) AS evidence_locator,
                            e.assertion_basis,
                            CASE WHEN e.child_system = 'org_mention' THEN 'internal_evidence_only' ELSE 'publishable' END AS audience,
                            '{sha_lit}'::VARCHAR AS source_sha256
                        FROM episodes AS e
                        LEFT JOIN sub_meta AS sm ON sm.child_id = e.child_id
                        ORDER BY e.child_system ASC, e.child_id ASC, e.parent_cik ASC, e.valid_from ASC
                        """
                    )
                    .to_arrow_table()
                    .cast(REL_CLAIM_SCHEMA)
                )
            finally:
                con.close()

        def _ensure_ascii_json_col(tbl: pa.Table, col_name: str, *, after_hash: bool = False) -> pa.Table:
            """Guarantee bit-exact ensure_ascii=True parity with CSV _compact_json on any non-ASCII strings."""
            if tbl.num_rows == 0 or col_name not in tbl.column_names:
                return tbl
            col = tbl[col_name]
            non_ascii = pc.invert(pc.fill_null(pc.string_is_ascii(col), True))
            if not pc.any(non_ascii).as_py():
                return tbl
            fixed: list[str | None] = []
            for v in col.to_pylist():
                if v is None or v.isascii():
                    fixed.append(v)
                elif after_hash and "#" in v:
                    prefix, frag = v.split("#", 1)
                    fixed.append(f"{prefix}#{_compact_json(json.loads(frag))}")
                else:
                    fixed.append(_compact_json(json.loads(v)))
            idx = tbl.schema.get_field_index(col_name)
            return tbl.set_column(idx, col_name, pa.array(fixed, type=pa.string()))

        entity_obs_tbl = _ensure_ascii_json_col(entity_obs_tbl, "evidence_locator", after_hash=True)
        id_claim_tbl = _ensure_ascii_json_col(id_claim_tbl, "evidence_locator", after_hash=True)
        rel_tbl = _ensure_ascii_json_col(rel_tbl, "role_detail", after_hash=False)
        rel_tbl = _ensure_ascii_json_col(rel_tbl, "evidence_locator", after_hash=True)

        jq_rows.sort(
            key=lambda r: (
                str(r["category"] or ""),
                str(r["left_source_identifier"]),
                str(r["locator"]),
            )
        )
        out = ConnectorOutput(
            entity_obs=entity_obs_tbl,
            id_claim=id_claim_tbl,
            rel_claim=rel_tbl,
            label_claim=label_tbl,
            judgement_or_queue=_table_from_rows(jq_rows, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=(pin,),
        )
        validate_arrow_table_schema(
            out.entity_obs, ENTITY_OBS_SCHEMA, label="pudl_ex21.entity_obs"
        )
        validate_arrow_table_schema(
            out.id_claim, ID_CLAIM_SCHEMA, label="pudl_ex21.id_claim"
        )
        validate_arrow_table_schema(
            out.rel_claim, REL_CLAIM_SCHEMA, label="pudl_ex21.rel_claim"
        )
        validate_arrow_table_schema(
            out.label_claim, LABEL_CLAIM_SCHEMA, label="pudl_ex21.label_claim"
        )
        validate_arrow_table_schema(
            out.judgement_or_queue,
            JUDGEMENT_OR_QUEUE_SCHEMA,
            label="pudl_ex21.judgement_or_queue",
        )
        return out

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        """Extract gaps-and-islands Exhibit 21 subsidiary episodes with EIA quarantine & garbage filtering."""
        if "pudl_ex21" not in ctx.input_pins:
            raise ValueError(
                "PudlEx21Connector requires pinned input 'pudl_ex21' in ctx.input_pins"
            )

        pin = ctx.input_pins["pudl_ex21"]
        pin_sha, _ = verify_input_pin(pin)
        base_sec_ciks, all_base_sec_ciks, all_base_sec_person_ciks = (
            _load_base_sec_context(
                ctx.base_tables, as_of=ctx.as_of, scratch_dir=ctx.scratch_dir
            )
        )

        if Path(pin.path).suffix.lower() == ".parquet":
            return self._extract_parquet_duckdb(
                ctx,
                pin,
                pin_sha,
                base_sec_ciks,
                all_base_sec_ciks,
                all_base_sec_person_ciks,
            )

        row_iter, quarantined_cols = _iter_allowlisted_rows(Path(pin.path))
        rejection_counts: Counter[str] = Counter()
        total_rows = 0
        clean_rows = 0
        now_utc = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)

        # Group observations by (parent_cik, child_system, child_id)
        grouped_obs: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(
            list
        )
        # Track deduplicated truncated-stub queue entries keyed by (parent_cik, stub_norm_key)
        truncated_stubs: dict[tuple[str, str], dict[str, Any]] = {}
        # Track canonical display name & jurisdiction for Tier-2 ref_org / org_mention endpoints
        sub_meta: dict[str, dict[str, Any]] = {}
        # Track Case A1 observations (parent_cik, child_cik, raw_sub_key, filename_sec10k)
        # and Case A2 (sub_key -> set of sub_cik)
        case_a1_obs: list[tuple[str, str, str, str | None]] = []
        case_a2_ciks: dict[str, set[str]] = defaultdict(set)
        case_a2_meta: dict[str, tuple[str, str | None]] = {}
        blocked_sub_ciks = all_base_sec_ciks | all_base_sec_person_ciks

        for raw in row_iter:
            total_rows += 1
            parent_cik = normalize_sec_cik(raw.get("parent_company_cik"))
            if parent_cik is None:
                rejection_counts["invalid_parent_cik"] += 1
                continue
            if base_sec_ciks is not None and parent_cik not in base_sec_ciks:
                rejection_counts["parent_cik_not_in_base"] += 1
                continue

            report_dt = _parse_date(raw.get("report_date"))
            if report_dt is None:
                rejection_counts["invalid_report_date"] += 1
                continue

            sub_name_raw = raw.get("subsidiary_company_name")
            is_clean, reject_reason = classify_ex21_subsidiary_name(sub_name_raw)
            if not is_clean:
                rejection_counts[reject_reason or "invalid_subsidiary_name"] += 1
                if reject_reason == "truncated_generic_stub":
                    clean_stub = _clean_text(sub_name_raw)
                    stub_norm = normalize_name(clean_stub) or clean_stub.lower()
                    if clean_stub and stub_norm:
                        stub_filing = _clean_text(raw.get("filename_sec10k")) or None
                        st_key = (parent_cik, stub_norm)
                        st_rank = (report_dt, stub_filing or "", clean_stub)
                        prev_st = truncated_stubs.get(st_key)
                        if prev_st is None:
                            truncated_stubs[st_key] = {
                                "sample_raw_stub": clean_stub,
                                "sample_filing": stub_filing,
                                "count": 1,
                                "rank": st_rank,
                            }
                        else:
                            prev_st["count"] += 1
                            if st_rank > prev_st["rank"]:
                                prev_st["sample_raw_stub"] = clean_stub
                                prev_st["sample_filing"] = stub_filing
                                prev_st["rank"] = st_rank
                continue

            sub_name = _clean_text(sub_name_raw)
            norm_sub = normalize_name(sub_name)
            if not norm_sub:
                rejection_counts["empty_normalized_name"] += 1
                continue

            sub_loc = _clean_text(raw.get("subsidiary_company_location"))
            norm_jur = normalize_name(sub_loc) if sub_loc else ""
            frac = _parse_fraction(raw.get("fraction_owned"))
            filename_sec10k = _clean_text(raw.get("filename_sec10k")) or None
            sub_cik = normalize_sec_cik(raw.get("subsidiary_cik"))

            # P1-8: Reject self-CIK rows fail-closed (never fall through to mint fake Tier-2 child ref_org!).
            if sub_cik is not None and sub_cik == parent_cik:
                rejection_counts["self_cik_link"] += 1
                continue

            raw_sub_key = make_parent_scoped_sub_key(parent_cik, norm_sub, norm_jur)
            # Case A: verified non-self subsidiary_cik resolving to active base SEC org (or standalone).
            case_a_ok = sub_cik is not None and (
                base_sec_ciks is None or sub_cik in base_sec_ciks
            )
            if case_a_ok and sub_cik is not None:
                child_system = "sec"
                child_id = sub_cik
                mention_text = None
                assertion_basis = "publisher_stated"
                case_a1_obs.append((parent_cik, sub_cik, raw_sub_key, filename_sec10k))
            else:
                # Case B: parent-CIK-scoped deterministic key preventing cross-parent name collisions!
                child_id = raw_sub_key
                if ctx.allow_tier2_mint:
                    child_system = PUDL_EX21_SUB_SYSTEM
                    mention_text = None
                    if sub_cik is not None and sub_cik not in blocked_sub_ciks:
                        case_a2_ciks[child_id].add(sub_cik)
                        prev_m = case_a2_meta.get(child_id)
                        if prev_m is None or (filename_sec10k or "") > (prev_m[1] or ""):
                            case_a2_meta[child_id] = (parent_cik, filename_sec10k)
                else:
                    child_system = "org_mention"
                    mention_text = sub_name
                assertion_basis = "publisher_stated_name_endpoint"
                existing = sub_meta.get(child_id)
                curr_rank = (report_dt, filename_sec10k or "", sub_name, sub_loc)
                if existing is None or curr_rank > existing["rank"]:
                    sub_meta[child_id] = {
                        "canonical_name": sub_name,
                        "normalized_name": norm_sub,
                        "jurisdiction": sub_loc or None,
                        "parent_cik": parent_cik,
                        "latest_report_date": report_dt,
                        "sample_filing": filename_sec10k,
                        "rank": curr_rank,
                    }

            clean_rows += 1
            grouped_obs[(parent_cik, child_system, child_id)].append(
                {
                    "report_date": report_dt,
                    "fraction_owned": frac,
                    "filename_sec10k": filename_sec10k,
                    "jurisdiction": sub_loc or None,
                    "mention_text": mention_text,
                    "assertion_basis": assertion_basis,
                }
            )

        # Collapse episodes first so bidirectional sec <-> sec mutual co-filer 2-cycles can be suppressed cleanly.
        episodes_by_key: dict[tuple[str, str, str], list[dict[str, Any]]] = {
            key: _collapse_gaps_and_islands(obs_list)
            for key, obs_list in grouped_obs.items()
        }
        sec_directed_pairs = {
            (child_id, parent_cik)
            for (parent_cik, child_system, child_id) in episodes_by_key
            if child_system == "sec" and child_id != parent_cik
        }
        suppressed_mutual_directed: set[tuple[str, str]] = {
            (child_id, parent_cik)
            for (child_id, parent_cik) in sec_directed_pairs
            if (parent_cik, child_id) in sec_directed_pairs
        }
        mutual_unordered_pairs = sorted(
            (lo, hi) for (lo, hi) in suppressed_mutual_directed if lo < hi
        )
        jq_rows_csv: list[dict[str, Any]] = []
        for (p_cik, st_norm), st_info in sorted(truncated_stubs.items()):
            jq_rows_csv.append(
                _build_truncated_stub_queue_row(
                    parent_cik=p_cik,
                    stub_norm_key=st_norm,
                    sample_raw_stub=st_info["sample_raw_stub"],
                    sample_filing=st_info["sample_filing"],
                    observation_count=st_info["count"],
                    now_utc=now_utc,
                    pin_sha=pin_sha,
                )
            )
        mutual_2cycle_episodes_suppressed_csv = 0
        for lo_c, hi_c in mutual_unordered_pairs:
            ab_eps = episodes_by_key.get((hi_c, "sec", lo_c), [])
            ba_eps = episodes_by_key.get((lo_c, "sec", hi_c), [])
            mutual_2cycle_episodes_suppressed_csv += len(ab_eps) + len(ba_eps)
            ab_filings = [e["sample_filing"] for e in ab_eps if e["sample_filing"]]
            ba_filings = [e["sample_filing"] for e in ba_eps if e["sample_filing"]]
            jq_rows_csv.append(
                _build_mutual_cofiler_cycle_queue_row(
                    lo_cik=lo_c,
                    hi_cik=hi_c,
                    ab_episodes=len(ab_eps),
                    ba_episodes=len(ba_eps),
                    ab_filing=max(ab_filings) if ab_filings else None,
                    ba_filing=max(ba_filings) if ba_filings else None,
                    now_utc=now_utc,
                    pin_sha=pin_sha,
                )
            )

        case_a1_ciks: dict[str, set[str]] = defaultdict(set)
        case_a1_meta: dict[str, tuple[str, str | None]] = {}
        for p_cik, s_cik, raw_sk, s_filing in case_a1_obs:
            if (s_cik, p_cik) in suppressed_mutual_directed:
                continue
            case_a1_ciks[raw_sk].add(s_cik)
            prev_m = case_a1_meta.get(raw_sk)
            if prev_m is None or (s_filing or "") > (prev_m[1] or ""):
                case_a1_meta[raw_sk] = (p_cik, s_filing)

        id_claim_rows: list[dict[str, Any]] = []
        if ctx.allow_tier2_mint:
            for raw_sub_key, ciks in sorted(case_a1_ciks.items()):
                if len(ciks) != 1 or raw_sub_key in sub_meta:
                    continue
                sec_cik = next(iter(ciks))
                p_cik, s_filing = case_a1_meta[raw_sub_key]
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": "sec",
                        "anchor_identifier": sec_cik,
                        "source_system": PUDL_EX21_SUB_SYSTEM,
                        "source_identifier": raw_sub_key,
                        "is_primary": False,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E2",
                        "method_version": PUDL_EX21_METHOD_VERSION,
                        "source_sha256": pin_sha,
                        "evidence_locator": (
                            f"spicy-regs:pudl_ex21_subsidiaries@sha256:{pin_sha}"
                            f"#{_compact_json({'filing': s_filing, 'parent_cik': p_cik, 'sub_key': raw_sub_key, 'subsidiary_cik': sec_cik})}"
                        ),
                    }
                )
            single_a2 = {
                sub_key: next(iter(ciks))
                for sub_key, ciks in case_a2_ciks.items()
                if len(ciks) == 1
            }
            a2_cik_counts = Counter(single_a2.values())
            for sub_key, sub_cik in sorted(single_a2.items()):
                if a2_cik_counts[sub_cik] != 1:
                    continue
                p_cik, s_filing = case_a2_meta[sub_key]
                id_claim_rows.append(
                    {
                        "entity_kind": "organization",
                        "anchor_system": PUDL_EX21_SUB_SYSTEM,
                        "anchor_identifier": sub_key,
                        "source_system": "sec",
                        "source_identifier": sub_cik,
                        "is_primary": False,
                        "valid_from": None,
                        "valid_through": None,
                        "audience": "publishable",
                        "evidence_grade": "E2",
                        "method_version": PUDL_EX21_METHOD_VERSION,
                        "source_sha256": pin_sha,
                        "evidence_locator": (
                            f"spicy-regs:pudl_ex21_subsidiaries@sha256:{pin_sha}"
                            f"#{_compact_json({'filing': s_filing, 'parent_cik': p_cik, 'sub_key': sub_key, 'subsidiary_cik': sub_cik})}"
                        ),
                    }
                )
            id_claim_rows.sort(
                key=lambda r: (
                    r["anchor_system"],
                    r["anchor_identifier"],
                    r["source_system"],
                    r["source_identifier"],
                )
            )

        # Write auditable filter stats receipt into ctx.scratch_dir.
        ctx.scratch_dir.mkdir(parents=True, exist_ok=True)
        stats_payload = {
            "total_rows_read": total_rows,
            "clean_rows_emitted": clean_rows,
            "rejected_rows": sum(rejection_counts.values()),
            "rejected_by_reason": dict(sorted(rejection_counts.items())),
            "quarantined_columns": quarantined_cols,
            "distinct_parent_child_pairs": len(grouped_obs),
            "subsidiary_cik_id_claims_emitted": len(id_claim_rows),
            "truncated_stub_queue_rows": len(truncated_stubs),
            "mutual_cofiler_2cycle_pairs_suppressed": len(mutual_unordered_pairs),
            "mutual_cofiler_2cycle_episodes_suppressed": mutual_2cycle_episodes_suppressed_csv,
        }
        (ctx.scratch_dir / "pudl_ex21_filter_stats.json").write_text(
            json.dumps(stats_payload, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )

        entity_obs_rows: list[dict[str, Any]] = []
        label_rows: list[dict[str, Any]] = []
        rel_rows: list[dict[str, Any]] = []
        emitted_tier2_keys: set[str] = set()
        a1_claimed_sub_keys = {
            str(r["source_identifier"])
            for r in id_claim_rows
            if r["source_system"] == PUDL_EX21_SUB_SYSTEM
        }
        base_pudl_canonical = (
            _load_base_pudl_canonical(ctx.base_tables, scratch_dir=ctx.scratch_dir)
            if ctx.allow_tier2_mint
            else {}
        )

        for (parent_cik, child_system, child_id), obs_list in sorted(
            grouped_obs.items()
        ):
            if (
                child_system == "sec"
                and (child_id, parent_cik) in suppressed_mutual_directed
            ):
                continue
            assertion_basis = obs_list[0]["assertion_basis"]
            # P2-2: deterministic canonical_name from latest report_date (not arbitrary input row order).
            mention_text = (
                sub_meta[child_id]["canonical_name"]
                if child_system == "org_mention"
                else None
            )
            episodes = episodes_by_key[(parent_cik, child_system, child_id)]

            if (
                child_system == PUDL_EX21_SUB_SYSTEM
                and child_id not in emitted_tier2_keys
            ):
                emitted_tier2_keys.add(child_id)
                meta = sub_meta[child_id]
                obs_loc = (
                    f"spicy-regs:pudl_ex21_subsidiaries@sha256:{pin_sha}"
                    f"#{_compact_json({'parent_cik': parent_cik, 'sub_key': child_id, 'filing': meta['sample_filing']})}"
                )
                if child_id not in a1_claimed_sub_keys:
                    entity_obs_rows.append(
                        {
                            "obs_key": f"pudl_ex21:sub:{child_id}",
                            "entity_kind": "organization",
                            "anchor_system": PUDL_EX21_SUB_SYSTEM,
                            "anchor_identifier": child_id,
                            "canonical_name": meta["canonical_name"],
                            "normalized_name": meta["normalized_name"],
                            "role_or_kind": "sec_exhibit21_subsidiary",
                            "parent_anchor_system": None,
                            "parent_anchor_identifier": None,
                            "state": None,
                            "country": None,
                            "birth_year": None,
                            "status": "active",
                            "audience": "publishable",
                            "mint_tier": "tier2_ref",
                            "source_sha256": pin_sha,
                            "evidence_locator": obs_loc,
                        }
                    )
                in_base = child_id in base_pudl_canonical
                if not (in_base and base_pudl_canonical[child_id] == meta["canonical_name"]):
                    lbl_kind = (
                        "alias"
                        if (child_id in a1_claimed_sub_keys or in_base)
                        else "canonical"
                    )
                    label_rows.append(
                        {
                            "entity_kind": "organization",
                            "anchor_system": PUDL_EX21_SUB_SYSTEM,
                            "anchor_identifier": child_id,
                            "label_kind": lbl_kind,
                            "label": meta["canonical_name"],
                            "tenure": 0,
                            "valid_from": None,
                            "valid_through": None,
                            "source_sha256": pin_sha,
                        }
                    )

            for ep in episodes:
                ev_locator = (
                    f"spicy-regs:pudl_ex21_subsidiaries@sha256:{pin_sha}"
                    f"#{_compact_json({'child': child_id, 'filing': ep['sample_filing'], 'parent_cik': parent_cik, 'years': ep['years']})}"
                )
                role_payload: dict[str, Any] = {}
                if ep["fraction_owned"] is not None:
                    role_payload["fraction_owned"] = ep["fraction_owned"]
                jur_val = (sub_meta.get(child_id) or {}).get("jurisdiction")
                if jur_val:
                    role_payload["jurisdiction"] = jur_val
                role_detail = _compact_json(role_payload) if role_payload else None
                rel_audience = (
                    "internal_evidence_only"
                    if child_system == "org_mention"
                    else "publishable"
                )

                rel_rows.append(
                    {
                        "relationship_type": "pudl_ex21_subsidiary_of",
                        "subject_kind": "organization",
                        "subject_system": child_system,
                        "subject_identifier": child_id,
                        "subject_mention_text": mention_text,
                        "object_kind": "organization",
                        "object_system": "sec",
                        "object_identifier": parent_cik,
                        "object_mention_text": None,
                        "valid_from": ep["valid_from"],
                        "valid_through": ep["valid_through"],
                        "validity_basis": "filing_period",
                        "first_observed_on": ep["first_observed_on"],
                        "last_observed_on": ep["last_observed_on"],
                        "observation_count": ep["observation_count"],
                        "role_detail": role_detail,
                        "asserted_by": "sec:pudl-exhibit21",
                        "method_version": PUDL_EX21_METHOD_VERSION,
                        "evidence_locator": ev_locator,
                        "assertion_basis": assertion_basis,
                        "audience": rel_audience,
                        "source_sha256": pin_sha,
                    }
                )

        entity_obs_rows.sort(key=lambda r: r["obs_key"])
        label_rows.sort(
            key=lambda r: (
                r["anchor_identifier"],
                r["label_kind"],
                r["label"],
                r["tenure"],
            )
        )
        rel_rows.sort(
            key=lambda r: (
                r["subject_system"],
                r["subject_identifier"],
                r["object_identifier"],
                r["valid_from"],
            )
        )

        jq_rows_csv.sort(
            key=lambda r: (
                str(r["category"] or ""),
                str(r["left_source_identifier"]),
                str(r["locator"]),
            )
        )

        out = ConnectorOutput(
            entity_obs=_table_from_rows(entity_obs_rows, ENTITY_OBS_SCHEMA),
            id_claim=_table_from_rows(id_claim_rows, ID_CLAIM_SCHEMA),
            rel_claim=_table_from_rows(rel_rows, REL_CLAIM_SCHEMA),
            label_claim=_table_from_rows(label_rows, LABEL_CLAIM_SCHEMA),
            judgement_or_queue=_table_from_rows(jq_rows_csv, JUDGEMENT_OR_QUEUE_SCHEMA),
            source_pins=(pin,),
        )
        validate_arrow_table_schema(
            out.entity_obs, ENTITY_OBS_SCHEMA, label="pudl_ex21.entity_obs"
        )
        validate_arrow_table_schema(
            out.id_claim, ID_CLAIM_SCHEMA, label="pudl_ex21.id_claim"
        )
        validate_arrow_table_schema(
            out.rel_claim, REL_CLAIM_SCHEMA, label="pudl_ex21.rel_claim"
        )
        validate_arrow_table_schema(
            out.label_claim, LABEL_CLAIM_SCHEMA, label="pudl_ex21.label_claim"
        )
        validate_arrow_table_schema(
            out.judgement_or_queue,
            JUDGEMENT_OR_QUEUE_SCHEMA,
            label="pudl_ex21.judgement_or_queue",
        )
        return out


__all__ = [
    "ALLOWED_EX21_COLUMNS",
    "CATEGORY_MUTUAL_COFILER_CYCLE",
    "CATEGORY_TRUNCATED_STUB",
    "GENERIC_CORPORATE_STUB_WORDS",
    "PUDL_EX21_ACTOR",
    "PUDL_EX21_METHOD_VERSION",
    "PUDL_EX21_SUB_KEY_RE",
    "PUDL_EX21_SUB_SYSTEM",
    "RULING_MUTUAL_COFILER_CYCLE",
    "RULING_TRUNCATED_STUB",
    "PudlEx21Connector",
    "classify_ex21_subsidiary_name",
    "filter_allowed_ex21_columns",
    "is_forbidden_eia_ferc_column",
    "is_truncated_ex21_stub",
    "make_parent_scoped_sub_key",
    "normalize_sec_cik",
    "stripped_ex21_core_tokens",
]
