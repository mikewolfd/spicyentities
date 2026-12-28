"""Wire-compatible R2 Entity Site-Shards exporter (`entity-connections/` + `entity-names/`).

Produces the exact gzipped columnar JSON shard format consumed by `spicygov.ai`
(`spicydash/src/utils/entities/connectionFiles.ts`), allowing entity connection
and search-prefix shards to be served directly from R2 under
`releases/<release-slug>/site-shards/` instead of bundled inside the GitHub Pages
site artifact.

Architecture & bounds:
- Streams `graph_nodes.parquet` and `projected_relationships` through a bounded-memory
  DuckDB session (explicit `memory_limit` and isolated spill `temp_directory`) rather
  than materializing millions of edges or entity dictionaries in Python RAM.
- Preserves exact 32-bit FNV-1a UTF-16 sharding (`8,192` `entity-connections/` files),
  bounded per-`(entity, direction, type, standing)` Top-60 truncation, exact standing
  counts, cross-file `places` deduplication for low-degree (`<= 12`) entities,
  fail-closed `derived_ultimate_controllers.parquet` attachment, and `entity-names/`
  3-character prefix + `examples` search indexes (`<= 1,500` names per prefix).
- Enforces fail-closed local path and symlink refusal, deterministic gzip output
  (`mtime=0`, RFC 1952 compatible with browser `DecompressionStream('gzip')`),
  atomic directory staging, and zero host/user absolute paths in emitted artifacts.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
from functools import lru_cache
import gzip
from hashlib import sha256
import io
import json
import math
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
from types import MappingProxyType
from typing import Any
import unicodedata
import urllib.parse

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

SITE_SHARDS_SCHEMA_VERSION = "spicyentities.site_shards.v1"
SITE_SHARDS_FORMAT = "entity-connections-columnar-v1"
SITE_SHARDS_HASH_ALGORITHM = "fnv1a-32-utf16"
SITE_SHARDS_DIRNAME = "site-shards"
CONNECTIONS_PREFIX = "entity-connections"
NAMES_PREFIX = "entity-names"
EXAMPLE_NAMES_FILE = "entity-names/examples"
MANIFEST_FILENAME = "manifest.json"

ENTITY_CONNECTION_FILES = 8192
MOST_CONNECTIONS_FILED = 60
FEW_CONNECTIONS = 12
MOST_NAMES_IN_A_FILE = 1500
EXAMPLES_COUNT = 6

CURRENT = 1
ASSUMED_OPEN = 2
CONFLICT = 4
NOTHING = -1

DEFAULT_GZIP_COMPRESSLEVEL = 6
DEFAULT_DUCKDB_MEMORY_LIMIT = "4GB"
_MAX_INFLIGHT_GZIP_WRITES = 64
_BATCH_SIZE = 100_000
_MAX_JS_SAFE_INT = (1 << 53) - 1

# R2 upload metadata contract for `*.json.gz` site-shards:
# MUST NOT set `ContentEncoding` (e.g. `gzip`) because `spicygov/deploy/atlas-data/worker.js`
# rejects `Content-Encoding` responses with HTTP 502 and `spicydash`'s `api.ts` sniffs raw
# gzip magic bytes (`1f 8b`) and decodes client-side via `DecompressionStream('gzip')`.
SITE_SHARDS_R2_UPLOAD_HEADERS: Mapping[str, str] = MappingProxyType(
    {
        "ContentType": "application/gzip",
        "CacheControl": "public, max-age=31536000, immutable",
    }
)
SITE_SHARDS_MANIFEST_R2_UPLOAD_HEADERS: Mapping[str, str] = MappingProxyType(
    {
        "ContentType": "application/json; charset=utf-8",
        "CacheControl": "public, max-age=31536000, immutable",
    }
)

ENTITY_ID_RE = re.compile(r"^(?:org|person|gov_unit|ref_org|ref_person):[A-Za-z0-9._-]{1,64}$")
SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._=-]{1,192}$")
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_DUCKDB_MEM_RE = re.compile(r"^\d+(?:[KMGT]i?B|B)$")
_UNSAFE_URL_CHARS_RE = re.compile(r"[\\\x00-\x1f\x7f\s]")
_UNSAFE_URL_ENCODED_RE = re.compile(r"%(?:2e|2f|5c)", re.IGNORECASE)
_SQL_TRIM_WS = r"E' \t\r\n'"
_MACOS_SYSTEM_ROOT_SYMLINKS: frozenset[Path] = frozenset({Path("/tmp"), Path("/var"), Path("/etc")})

VALID_CONTROL_STATUSES: frozenset[str] = frozenset(
    {
        "sole_majority",
        "blocking_minority_25",
        "cycle_solved_majority",
        "dispersed_or_cycle_unresolved",
    }
)

# ---------------------------------------------------------------------------
# Search-file prefix rules (spicydash/src/utils/entities/connectionFiles.ts)
# ---------------------------------------------------------------------------
_LETTERS_OF_A_NAME_FILE = 3
_MOST_WORDS_FILED = 3
_NAME_FILLER_WORDS: frozenset[str] = frozenset(
    {"the", "and", "for", "inc", "llc", "ltd", "corp", "company"}
)
_WORDS_STRIP_RE = re.compile(r"[\u0300-\u036f'\u2019.]")
_WORDS_SPLIT_RE = re.compile(r"[^a-z0-9]+")

# ---------------------------------------------------------------------------
# Standing rules (spicydash/src/utils/entities/standing.ts)
# ---------------------------------------------------------------------------
_START_ONLY_SOURCES: Mapping[str, str] = {
    "congress:nominations": "Confirmed",
}
_LIFETIME_POST_PATTERN = (
    r"\b(?:(?:District|Circuit) Judge|"
    r"(?:Chief )?Justice of the (?:Supreme Court|United States)|"
    r"Court of International Trade)\b"
)
_LIFETIME_POST_RE = re.compile(_LIFETIME_POST_PATTERN)

# ---------------------------------------------------------------------------
# Display normalization & connectionDetail rules
# (spicydash/src/utils/displayNormalization.ts + connectionDetail.ts)
# ---------------------------------------------------------------------------
_PRESERVED_ACRONYMS: frozenset[str] = frozenset(
    {
        "FCC", "EPA", "FDA", "FTC", "SEC", "FEC", "CBO", "CMS", "HHS",
        "DOJ", "DOD", "DOT", "DHS", "USDA", "OSHA", "NOAA", "NASA", "GSA",
        "IRS", "OMB", "OIRA", "FARA", "LDA", "FJC", "PAC", "JFC", "LLC",
        "LLP", "LP", "INC", "USA", "UK", "UN", "EU",
        "CEO", "CFO", "COO", "CIO", "CTO", "EVP", "SVP", "VP", "PHD", "RN",
        "II", "III", "IV", "VI", "VII", "VIII", "IX", "TV", "AI", "TVA",
        "AT&T", "IBM", "GE", "GM", "HP", "BP", "CVS", "AARP", "AFL-CIO", "NAACP",
        "SEIU", "UAW", "IBEW", "NRA", "AMA", "AHA", "ABA", "CPA", "CFR", "USC",
        "APA", "SCOTUS", "FERC", "NERC", "FDIC", "CFPB", "NLRB", "EEOC", "SBA",
        "SSA", "USPTO", "CFTC", "NRC", "NTSB", "FAA", "FEMA", "USPS", "NIH", "CDC",
        "OPM", "FHLB", "FHA", "USAA", "3M", "U.S.", "U.S.A.", "U.S.C.", "RCRA",
        "AOC", "ACA", "STL", "FBI", "CIA",
        "HCA", "AEP", "UPS", "AIG", "ADP", "CACI", "SAIC", "ITT", "AES", "MIT", "UCLA",
        "NSA", "DEA", "ATF", "TSA", "CBP", "BLM", "NPS", "FWS", "USFS", "HUD",
        "USAID", "DARPA", "NSF", "NNSA", "ERISA", "HIPAA", "FERPA",
        "FOIA", "NEPA", "FISA", "TARP",
        "NYS", "NYC", "NYU", "NYPD",
    }
)
_UNAMBIGUOUS_STATE_CODES: frozenset[str] = frozenset(
    {
        "AK", "AZ", "CA", "CT", "DC", "FL", "GA", "IA", "ID", "IL", "KS", "KY", "MN", "MT", "NC",
        "ND", "NH", "NJ", "NM", "NV", "NY", "PA", "PR", "RI", "SC", "SD", "TN", "TX", "UT", "VA",
        "VT", "WA", "WI", "WV", "WY",
    }
)
_AMBIGUOUS_STATE_CODES: frozenset[str] = frozenset(
    {
        "AL", "AR", "CO", "DE", "HI", "IN", "LA", "MA", "MD", "ME", "MI", "MO", "MS", "NE",
        "OH", "OK", "OR",
    }
)
_NAME_LIKE_STATE_CODES: frozenset[str] = frozenset({"AL", "CO", "MD"})
_WORD_LIKE_STATE_CODES: frozenset[str] = frozenset({"DE", "HI", "IN", "LA", "ME", "OR"})
_STATE_OFFICE_WORDS: frozenset[str] = frozenset(
    {
        "congress", "congressional", "delegation", "democratic", "democrats", "gop", "governor",
        "house", "legislature", "republican", "republicans", "senate", "victory",
    }
)
_DIRECTION_WORDS: frozenset[str] = frozenset(
    {
        "central", "east", "eastern", "mid", "north", "northeast", "northeastern", "northern",
        "northwest", "northwestern", "nw", "se", "south", "southeast", "southeastern", "southern",
        "southwest", "southwestern", "sw", "west", "western",
    }
)
_LOCAL_GOVERNMENT_RE = re.compile(
    r"\b(?:authority|borough|city|county|department|district|schools?|town|township|university|village)\b",
    re.IGNORECASE,
)
_ORGANIZATION_RE = re.compile(
    r"\b(?:assoc\w*|bank\w*|board|clinic|co|committee|congress|corp|council|county|dept|farms?|foundation|fund|inc|llc|lp|ltd|pac|party|senate|services?)\b",
    re.IGNORECASE,
)
_LOCAL_BRANCH_RE = re.compile(
    r"\b(?:church|club|health|hospital|housing|ministries|residences?|temple)\b",
    re.IGNORECASE,
)
_PRONOUN_US_CUES: frozenset[str] = frozenset(
    {
        "about", "among", "around", "behind", "between", "give", "help", "helps", "join", "keep",
        "keeps", "let", "protect", "protects", "save", "show", "teach", "teaches", "tell", "tells",
        "trust", "unite", "unites",
    }
)
_INFORMATION_TECHNOLOGY_CUES: frozenset[str] = frozenset(
    {
        "acquisition", "acquisitions", "company", "consulting", "dashboard", "department",
        "group", "infrastructure", "investments", "management", "modernization", "procurement",
        "professionals", "reform", "security", "services", "solutions", "spending", "staffing",
        "support", "systems", "workforce",
    }
)
_AFTER_STATE_WORDS: frozenset[str] = frozenset(
    {"fund", "inc", "llc", "lp", "opco", "pac", "pllc", "ssa", "state", "tc"}
)
_SAFE_MIXED_CASE_ACRONYMS: frozenset[str] = frozenset(
    {
        "AOC", "ACA", "STL", "CDC", "RCRA", "NASA", "IRS", "EPA",
        "FDA", "FEC", "CBO", "FBI", "CIA", "NSA", "OSHA", "NOAA", "FEMA",
        "FTC", "CFR", "USC", "SCOTUS", "FARA", "LDA", "FJC", "OIRA", "OMB",
        "CMS", "HHS", "LLC", "LLP", "PAC", "JFC", "USA", "USAID", "DARPA", "FERC",
        "FDIC", "CFPB", "NLRB", "EEOC", "USPTO", "CFTC", "NTSB", "USPS", "NIH", "FHLB",
        "FHA", "USAA", "IBM", "NNSA", "ATF", "TSA", "CBP", "ERISA",
        "HIPAA", "FERPA", "FOIA", "NEPA", "FISA",
    }
)
_MIXED_CASE_BRANDS: Mapping[str, str] = {
    "actblue": "ActBlue",
    "winred": "WinRed",
    "ebay": "eBay",
    "defazio": "DeFazio",
    "at&t": "AT&T",
    "usaa": "USAA",
    "3m": "3M",
    "u.s.": "U.S.",
    "u.s.c.": "U.S.C.",
}
_LOWER_CONNECTORS: frozenset[str] = frozenset(
    {
        "of", "and", "the", "for", "in", "on", "at", "to", "by", "with",
        "a", "an", "as", "or", "de", "del", "la", "von", "vs",
    }
)
_SUFFIX_MAP: Mapping[str, str] = {
    "jr": "Jr.", "jr.": "Jr.", "sr": "Sr.", "sr.": "Sr.",
    "ii": "II", "iii": "III", "iv": "IV", "v": "V",
    "esq": "Esq.", "esq.": "Esq.", "md": "M.D.", "phd": "Ph.D.",
    "llc": "LLC", "llp": "LLP", "inc": "Inc.", "inc.": "Inc.",
    "corp": "Corp.", "corp.": "Corp.", "co": "Co.", "co.": "Co.",
    "ltd": "Ltd.", "ltd.": "Ltd.",
}
_VOWELLESS_WORDS: frozenset[str] = frozenset(
    {
        "BLDG", "BLVD", "BRWN", "CNTR", "CTR", "DR", "FR", "FT", "GRP", "HLDG", "HRDY", "MFG",
        "MFR", "MGMT", "MGT", "MR", "MRS", "MS", "MSGR", "MT", "NG", "NTH", "PKG", "PVT", "RD",
        "SCH", "SGT", "SRB", "ST", "STS", "SVC", "SVCS", "TWP", "VLK", "VS", "WM",
    }
)
_VOWELLESS_ABBREV_RE = re.compile(r"^[B-DF-HJ-NP-TV-XZ]{2,5}$")
_ZIP_NEXT_RE = re.compile(r"^\d{5}(?:-\d{4})?\b")
_CITY_COUNTY_TOWN_OF_RE = re.compile(r"\b(?:city|county|town) of\b", re.IGNORECASE)
_OF_TAIL_RE = re.compile(r"\bof \S+$", re.IGNORECASE)
_ORDINAL_RE = re.compile(r"^\d+(?:st|nd|rd|th)$")
_OGE_TWO_WORD_RE = re.compile(r"^OGE [A-Z'\u2019-]+$", re.IGNORECASE)
_OGE_AGENCY_NEXT_RE = re.compile(r"^(?:energy|forms?|reports?|filings?)$")
_PARTY_STATE_RE = re.compile(r"^(?:([A-Z])-([A-Z]{2})|([A-Z]{2})-(\d{1,2}|AL))$")
_POSSESSIVE_RE = re.compile(r"^(.+)(['\u2019])s$", re.IGNORECASE)
_L3HARRIS_RE = re.compile(r"^[a-z]\d[a-z]{3,}$")
_DISTRICT_RE = re.compile(r"^([A-Z]{2})\d{1,2}$")
_INITIALISM_DOTS_RE = re.compile(r"^(?:[a-z]\.){2,}$|^(?:[a-z]\.){1,}[a-z]$", re.IGNORECASE)
_ET_AL_RE = re.compile(r"\bet\s+al\.?", re.IGNORECASE)
_SENTENCE_BREAK_RE = re.compile(r"[:\u2014\u2013?!]$")

_NORM_USA_RE = re.compile(r"\bU\.\s*S\.\s*A\.(?=$|[\s,;:])", re.IGNORECASE)
_NORM_USC_RE = re.compile(r"\bU\.\s*S\.\s*C\.(?=$|[\s,;:])", re.IGNORECASE)
_NORM_US_RE = re.compile(r"\bU\.\s*S\.(?=$|[\s,;:])", re.IGNORECASE)
_NORM_DOT_COMMA_RE = re.compile(r"\b(Inc|Corp|Co|Ltd)\.\.,", re.IGNORECASE)
_NORM_DOT_END_RE = re.compile(r"\b(Inc|Corp|Co|Ltd)\.\.(?=$|\s|,)", re.IGNORECASE)
_NORM_ET_AL_RE = re.compile(r"\bet\s+al\.(?=$|[\s,;:])", re.IGNORECASE)

_MIXED_ASCII_WORD_RE = re.compile(r"[A-Za-z]{2,8}")
_MIXED_BRAND_RE = re.compile(r"\b(?:actblue|winred)\b", re.IGNORECASE)
_MIXED_ACT_RE = re.compile(r"\b(cares|patriot)(?=\s+act\b)", re.IGNORECASE)
_MIXED_PAREN_ACT_RE = re.compile(r"\((rico|cobra)\)", re.IGNORECASE)
_MIXED_EXACT_ACT_RE = re.compile(r"^(rico|cobra)$", re.IGNORECASE)
_MIXED_CONTEXT_ACT_RE = re.compile(
    r"\b(rico|cobra)(?=\s+(?:act|statute|claim|claims|case|continuation|notice|coverage|subsidy|amendment|amendments)\b)",
    re.IGNORECASE,
)
_JR_SR_RE = re.compile(r"\b(jr|sr)\.?(?=$|,|\s)", re.IGNORECASE)
_ROMAN_SUFFIX_RE = re.compile(r"\b(iii|ii|iv)\b", re.IGNORECASE)

_JOBS_KEYWORD_RE = re.compile(
    r"(?:Associate|Assistant|Staff|General|Legislative|Leg|District|Director|Chief|Counsel|"
    r"Senior|Deputy|Special|Professional|Press|Policy|Communications|Intern|Executive|"
    r"Administrative|Member|Clerk|Research|Law|Attorney|Advisor|Adviser|Scheduler|Vice|President)\b"
)
_HEX_NOISE_RE = re.compile(r"^[0-9a-f]{10,}$", re.IGNORECASE)
_DIGIT_NOISE_RE = re.compile(r"^\d{5,}$")
_CCL_LINK_RE = re.compile(r"^ccl\s+candidate_committee_link$", re.IGNORECASE)
_FEC_DESIG_RE = re.compile(r"^designation\s+([A-Z])$", re.IGNORECASE)
_FEC_DESIG_MAP: Mapping[str, str] = {
    "P": "Principal campaign committee",
    "A": "Authorized committee",
    "U": "Unauthorized committee",
    "J": "Joint fundraising committee",
    "B": "Lobbyist or registrant PAC",
    "D": "Leadership PAC",
}
_TO_BE_ARTICLE_RE = re.compile(r"^(?:to\s+be\s+)?(?:an?\s+)(?=[A-Z])", re.IGNORECASE)
_TO_BE_RE = re.compile(r"^to\s+be\s+", re.IGNORECASE)
_NA_RE = re.compile(r"^n/?a$", re.IGNORECASE)
_NONE_RE = re.compile(r"^none$", re.IGNORECASE)

_PROVIDERS: Mapping[str, str] = {
    "snf": "Nursing home",
    "hospital": "Hospital",
    "hha": "Home health agency",
    "hospice": "Hospice",
    "rhc": "Rural health clinic",
    "fqhc": "Community health center",
}
_FUND_ROLES: Mapping[str, str] = {
    "adviser": "Adviser",
    "sub_adviser": "Sub-adviser",
    "custodian": "Custodian",
    "administrator": "Administrator",
    "transfer_agent": "Transfer agent",
}
_APPOINTMENTS: Mapping[str, str] = {
    "PAS": "a post that needs Senate confirmation",
    "PA": "a presidential appointment that needs no Senate vote",
    "NA": "a political appointment to a senior staff job",
    "SC": "a political appointment to a policy or support job",
}
_EMPTY_NOTES: frozenset[str] = frozenset(
    {
        "n",
        "parent_reciprocal",
        "parent_one_sided",
        "predecessor_status:inactive",
        "short_form_foreign_agent",
        "subcommittee",
    }
)
_FRACTION_OWNED_RE = re.compile(r'"fraction_owned":\s*([\d.]+)')
_KV_DETECT_RE = re.compile(r"(?:^|[;|])\s*[a-z][a-z0-9_]*=")
_KV_REPEAT_SPLIT_RE = re.compile(r"\|(?=[a-z][a-z0-9_]*=)")
_KV_PART_RE = re.compile(r"^\s*([a-z][a-z0-9_]*(?==)|former_poh)[=:](.*)$")
_KV_FIELD_START_RE = re.compile(r";(?=\s*(?:[a-z][a-z0-9_]*=|former_poh:))")
_LAST_WORD_RE = re.compile(r"\s+\S*$")
_RANGE_GTE_RE = re.compile(r"^>=\s*(\d+%)$")
_RANGE_SPAN_RE = re.compile(r"^(\d+%)\s*-\s*(\d+%)$")
_APPOINTMENT_POST_RE = re.compile(r"^([^;\[]+) \[(PAS|PA|NA|SC)\]$")
_TITLE_PREFIX_RE = re.compile(r"^title (?:\(inferred\) )?", re.IGNORECASE)
_RANK_SUFFIX_RE = re.compile(r"(?:^|;)\s*rank \d+$", re.IGNORECASE)
_ROLE_PREFIX_RE = re.compile(r"^(?:officer_or_director|officer|director|trustee|key_employee):\s*", re.IGNORECASE)
_PROC_PREFIX_RE = re.compile(r"^(?:NonProcurement|Reciprocal|Procurement):")
_PIPE_SEP_RE = re.compile(r"\s*\|\s*")
_SEMI_COLLAPSE_RE = re.compile(r"(?:\s*;)+\s*")
_SEMI_EDGE_RE = re.compile(r"^; |; $")
_WS_COLLAPSE_RE = re.compile(r"\s+")


class SiteShardsError(ValueError):
    """Fail-closed validation, privacy, or integrity error during site-shards export."""


# ---------------------------------------------------------------------------
# Pure wire-format primitives
# ---------------------------------------------------------------------------


def hash_text(text: str) -> int:
    """32-bit FNV-1a hash over UTF-16 code units, matching `spicydash/src/utils/siteData.ts`."""
    h = 0x811C9DC5
    if text.isascii():
        for b in text.encode("ascii"):
            h = ((h ^ b) * 0x01000193) & 0xFFFFFFFF
        return h
    raw = text.encode("utf-16-le")
    for idx in range(0, len(raw), 2):
        code_unit = raw[idx] | (raw[idx + 1] << 8)
        h = ((h ^ code_unit) * 0x01000193) & 0xFFFFFFFF
    return h


def shard_of(value: str, files: int = ENTITY_CONNECTION_FILES) -> str:
    """Zero-padded 4-hex shard identifier matching `shardOf(value, files)` in `siteData.ts`."""
    if not isinstance(files, int) or isinstance(files, bool) or files <= 0:
        raise ValueError(f"files must be a positive integer, got {files!r}")
    return f"{hash_text(value) % files:04x}"


def entity_connection_file_at(shard_index: int) -> str:
    """Logical site-file path (without `.json.gz`) for shard index `0 <= shard_index < 8192`."""
    if (
        not isinstance(shard_index, int)
        or isinstance(shard_index, bool)
        or shard_index < 0
        or shard_index >= ENTITY_CONNECTION_FILES
    ):
        raise ValueError(f"shard_index out of range [0, {ENTITY_CONNECTION_FILES}): {shard_index!r}")
    shard_hex = f"{shard_index:04x}"
    return f"{CONNECTIONS_PREFIX}/{shard_hex[:2]}/{shard_hex}"


def entity_connection_file_of(entity_id: str) -> str:
    """Logical site-file path (without `.json.gz`) holding `entity_id`."""
    shard_hex = shard_of(entity_id, ENTITY_CONNECTION_FILES)
    return f"{CONNECTIONS_PREFIX}/{shard_hex[:2]}/{shard_hex}"


def address_of(file_index: int, position: int) -> int:
    """Packed integer address `position * 8192 + file_index` matching `connectionFiles.ts`."""
    return position * ENTITY_CONNECTION_FILES + file_index


def is_valid_entity_id(value: Any) -> bool:
    """Return True iff `value` matches `ENTITY_ID_RE`."""
    return isinstance(value, str) and ENTITY_ID_RE.fullmatch(value) is not None


def is_tier2_reference_id(entity_id: str) -> bool:
    """Return True iff `entity_id` is a Tier-2 reference entity (`ref_org:` or `ref_person:`)."""
    return entity_id.startswith("ref_org:") or entity_id.startswith("ref_person:")


def trimmed_text(value: Any) -> str | None:
    """Exact port of `trimmedText` from `dossierHelpers.ts` (handling `date`/`datetime` from Parquet)."""
    if value is None:
        return None
    if hasattr(value, "isoformat") and not isinstance(value, str):
        text = value.isoformat()
        if len(text) >= 10 and "T" not in text:
            return text[:10]
        value = text
    s = str(value).strip()
    return s if s else None


def words_of(text: str) -> list[str]:
    """Exact port of `wordsOf` from `spicydash/src/utils/entities/connectionFiles.ts`."""
    normalized = unicodedata.normalize("NFKD", text).lower()
    stripped = _WORDS_STRIP_RE.sub("", normalized)
    return [part for part in _WORDS_SPLIT_RE.split(stripped) if part]


def name_prefixes_of(name: str) -> list[str]:
    """Return up to 3 distinct 3-character search-shard prefixes for `name` (in order)."""
    words = [
        w
        for w in words_of(name)
        if len(w) >= _LETTERS_OF_A_NAME_FILE and w not in _NAME_FILLER_WORDS
    ]
    seen: set[str] = set()
    out: list[str] = []
    for word in words[:_MOST_WORDS_FILED]:
        prefix = word[:_LETTERS_OF_A_NAME_FILE]
        if prefix not in seen:
            seen.add(prefix)
            out.append(prefix)
    return out


def name_files_of(name: str) -> list[str]:
    """Exact port of `nameFilesOf` from `spicydash/src/utils/entities/connectionFiles.ts`."""
    return [f"{NAMES_PREFIX}/{prefix}" for prefix in name_prefixes_of(name)]


def presidential_term_start(day: str) -> str:
    """Exact port of `presidentialTermStart` from `spicydash/src/utils/entities/standing.ts`."""
    year = int(day[:4])
    start = f"{year - ((year - 1) % 4)}-01-20"
    return start if day >= start else f"{year - 4}-01-20"


def may_have_ended(row: Mapping[str, Any]) -> bool:
    """Exact port of `mayHaveEnded` from `spicydash/src/utils/entities/standing.ts`."""
    if row.get("assumed_open"):
        return True
    from_date = trimmed_text(row.get("valid_from"))
    as_of = trimmed_text(row.get("as_of"))
    if not row.get("is_current") or trimmed_text(row.get("valid_through")) or not from_date or not as_of:
        return False
    if _LIFETIME_POST_RE.search(trimmed_text(row.get("role_detail")) or ""):
        return False
    asserted_by = trimmed_text(row.get("asserted_by"))
    if not asserted_by or asserted_by not in _START_ONLY_SOURCES:
        return False
    return from_date < presidential_term_start(as_of)


# ---------------------------------------------------------------------------
# Display normalization & connectionDetail parity
# ---------------------------------------------------------------------------


def _is_letter(ch: str) -> bool:
    if ch.isascii():
        return ("A" <= ch <= "Z") or ("a" <= ch <= "z")
    return unicodedata.category(ch)[0] == "L"


def _is_upper_letter(ch: str) -> bool:
    if ch.isascii():
        return "A" <= ch <= "Z"
    return unicodedata.category(ch) == "Lu"


def _is_lower_letter(ch: str) -> bool:
    if ch.isascii():
        return "a" <= ch <= "z"
    return unicodedata.category(ch) == "Ll"


def _is_letter_or_number(ch: str) -> bool:
    if ch.isascii():
        return ("A" <= ch <= "Z") or ("a" <= ch <= "z") or ("0" <= ch <= "9")
    return unicodedata.category(ch)[0] in ("L", "N")


def _split_token_affixes(token: str) -> tuple[str, str, str]:
    """Exact match to `/^([^\\p{L}\\p{N}]*)(.*?)([^\\p{L}\\p{N}]*)$/u`."""
    n = len(token)
    start = 0
    while start < n and not _is_letter_or_number(token[start]):
        start += 1
    if start == n:
        return token, "", ""
    end = n - 1
    while end >= start and not _is_letter_or_number(token[end]):
        end -= 1
    return token[:start], token[start : end + 1], token[end + 1 :]


def _bare_word(token: str) -> str:
    lower = token.lower()
    _, core, _ = _split_token_affixes(lower)
    return core


def _is_mostly_uppercase(text: str) -> bool:
    body = _ET_AL_RE.sub("", text)
    letters = 0
    uppers = 0
    if body.isascii():
        for ch in body:
            if "A" <= ch <= "Z":
                letters += 1
                uppers += 1
            elif "a" <= ch <= "z":
                letters += 1
    else:
        for ch in body:
            cat = unicodedata.category(ch)
            if cat[0] == "L":
                letters += 1
                if cat == "Lu":
                    uppers += 1
    return letters >= 3 and (uppers / letters) >= 0.72


def _is_mostly_lowercase(text: str) -> bool:
    letters = 0
    lowers = 0
    if text.isascii():
        for ch in text:
            if "a" <= ch <= "z":
                letters += 1
                lowers += 1
            elif "A" <= ch <= "Z":
                letters += 1
    else:
        for ch in text:
            cat = unicodedata.category(ch)
            if cat[0] == "L":
                letters += 1
                if cat == "Ll":
                    lowers += 1
    return letters >= 3 and (lowers / letters) >= 0.9


@dataclass(frozen=True, slots=True)
class _TitleCaseContext:
    is_first: bool
    is_last: bool
    prev: str
    next: str
    text: str
    lone_a_is_article: bool


def _is_state_code_after_place(code: str, prefix: str, suffix: str, ctx: _TitleCaseContext) -> bool:
    prev = _bare_word(ctx.prev)
    if ctx.is_last and prev == "of":
        return code in {"LA", "MI", "MO", "MS", "NE", "OH", "OK"}
    if code == "AL":
        return ctx.is_last and prev != "et" and _CITY_COUNTY_TOWN_OF_RE.search(ctx.text) is not None
    if code == "NE":
        return ctx.is_last and (
            prev == "avenue"
            or (_LOCAL_BRANCH_RE.search(ctx.text) is not None and _OF_TAIL_RE.search(ctx.text) is not None)
        )
    if code == "OK":
        return ctx.is_last and _LOCAL_GOVERNMENT_RE.search(ctx.text) is not None
    if code not in {"MI", "MO", "OH"}:
        return False
    if ctx.is_last:
        return _LOCAL_BRANCH_RE.search(ctx.text) is not None or (
            suffix.startswith(")") and not prefix.endswith("(")
        )
    nxt = _bare_word(ctx.next)
    if ctx.is_first:
        return nxt == "pac" or nxt == "state"
    if nxt not in _AFTER_STATE_WORDS or prev in {"and", "no", "re", ""} or ctx.prev.endswith("!"):
        return False
    return code == "MI" or prev == "of" or (" " in ctx.text.upper().split(f" {code}")[0])


def _is_state_code_in_organization_name(code: str, ctx: _TitleCaseContext) -> bool:
    prev = _bare_word(ctx.prev)
    nxt = _bare_word(ctx.next)
    is_nickname = code in {"AL", "CO", "MD"}
    names_office = nxt in {"senate", "congressional"} or (
        not is_nickname
        and (nxt in _STATE_OFFICE_WORDS or _ORDINAL_RE.match(nxt) is not None)
    )
    if names_office and code not in {"IN", "ME", "OR"}:
        return True
    if names_office and code == "OR" and ctx.is_first:
        return True
    if code == "OR" and ctx.is_last and prev in _DIRECTION_WORDS:
        return True
    if (
        ctx.is_last
        and prev in {"senate", "congress"}
        and not is_nickname
        and code not in _WORD_LIKE_STATE_CODES
    ):
        return True
    is_campaign_target = prev in {"for", "4"}
    if (
        is_campaign_target
        and not is_nickname
        and (ctx.is_last or nxt.isdigit())
        and code not in {"HI", "IN", "ME", "OR"}
    ):
        return True
    if code in _WORD_LIKE_STATE_CODES:
        return False
    if code != "CO" and prev in _DIRECTION_WORDS:
        return True
    if prev.upper() in _UNAMBIGUOUS_STATE_CODES or nxt.upper() in _UNAMBIGUOUS_STATE_CODES:
        return not is_nickname
    if code == "OK":
        return _ORGANIZATION_RE.search(ctx.text) is not None
    return (
        not is_nickname
        and code != "NE"
        and ctx.is_last
        and _LOCAL_GOVERNMENT_RE.search(ctx.text) is not None
    )


def _is_state_code_in_place_context(
    code: str, prefix: str, suffix: str, ctx: _TitleCaseContext
) -> bool:
    if prefix.endswith("(") and suffix.startswith(")"):
        return True
    if _ZIP_NEXT_RE.match(ctx.next) is not None:
        return True
    if prefix[:1] in {"/", "["} and suffix[:1] in {"/", "]"}:
        return True
    if (
        ctx.prev.endswith(",")
        and (ctx.is_last or suffix[:1] in {",", ";", ")"})
        and code not in _NAME_LIKE_STATE_CODES
    ):
        return True
    return _is_state_code_after_place(code, prefix, suffix, ctx) or _is_state_code_in_organization_name(
        code, ctx
    )


def _is_acronym_here(upper_core: str, prefix: str, suffix: str, ctx: _TitleCaseContext) -> bool:
    if upper_core == "SEC":
        return suffix != "." or not (ctx.next[:1].isdigit())
    if upper_core in _PRESERVED_ACRONYMS or upper_core in _UNAMBIGUOUS_STATE_CODES:
        return True
    if upper_core in _AMBIGUOUS_STATE_CODES:
        return _is_state_code_in_place_context(upper_core, prefix, suffix, ctx)
    in_parens = prefix.endswith("(") and suffix.startswith(")")
    if upper_core == "US":
        return _bare_word(ctx.prev) not in _PRONOUN_US_CUES and suffix[:1] not in {"?", "!"}
    if upper_core == "IT":
        return in_parens or _bare_word(ctx.next) in _INFORMATION_TECHNOLOGY_CUES
    if upper_core in {"GAO", "DOE"}:
        if in_parens or not ctx.prev:
            return suffix != ","
        return _bare_word(ctx.prev) in _LOWER_CONNECTORS
    if upper_core == "OGE":
        return (
            _OGE_TWO_WORD_RE.match(ctx.text.strip()) is None
            or _OGE_AGENCY_NEXT_RE.match(_bare_word(ctx.next)) is not None
        )
    if upper_core in {"CARES", "PATRIOT"}:
        return _bare_word(ctx.next) == "act"
    return _VOWELLESS_ABBREV_RE.match(upper_core) is not None and upper_core not in _VOWELLESS_WORDS


def _format_party_state_code(core: str) -> str | None:
    upper = core.upper()
    m = _PARTY_STATE_RE.match(upper)
    if not m:
        return None
    is_party = (m.group(1) in {"D", "R", "I", "L", "G"}) if m.group(1) else True
    code = m.group(2) or m.group(3)
    is_state = code in _UNAMBIGUOUS_STATE_CODES or code in _AMBIGUOUS_STATE_CODES
    return upper if (is_party and is_state) else None


def _is_letter_amp_chain(core: str) -> bool:
    """Exact match to `/^\\p{L}(?:&\\p{L})+$/u`."""
    if "&" not in core:
        return False
    parts = core.split("&")
    return len(parts) >= 2 and all(len(p) == 1 and _is_letter(p) for p in parts)


def _title_case_token(token: str, ctx: _TitleCaseContext) -> str:
    if not token:
        return token
    prefix, core, suffix = _split_token_affixes(token)
    if not core:
        return token

    upper_core = core.upper()
    lower_core = core.lower()

    if upper_core in _AMBIGUOUS_STATE_CODES and _is_state_code_in_place_context(
        upper_core, prefix, suffix, ctx
    ):
        return f"{prefix}{upper_core}{suffix}"
    if lower_core == "re" and _bare_word(ctx.prev) == "in":
        return f"{prefix}re{suffix}"

    if lower_core in _SUFFIX_MAP:
        if lower_core in {"co", "co."}:
            label = "Co." if (ctx.is_last or suffix == ".") else "Co"
            tail = "" if suffix == "." else suffix
            return f"{prefix}{label}{tail}"
        mapped = _SUFFIX_MAP[lower_core]
        tail = "" if (suffix == "." and mapped.endswith(".")) else suffix
        return f"{prefix}{mapped}{tail}"

    is_initial = lower_core == "a" and (suffix.startswith(".") or not ctx.lone_a_is_article)
    if (
        not ctx.is_first
        and not ctx.is_last
        and not is_initial
        and "(" not in prefix
        and ")" not in suffix
        and lower_core in _LOWER_CONNECTORS
    ):
        return f"{prefix}{lower_core}{suffix}"

    if lower_core in _MIXED_CASE_BRANDS:
        return f"{prefix}{_MIXED_CASE_BRANDS[lower_core]}{suffix}"
    with_dot = f"{lower_core}{suffix}"
    if with_dot in _MIXED_CASE_BRANDS:
        return f"{prefix}{_MIXED_CASE_BRANDS[with_dot]}"

    if _is_acronym_here(upper_core, prefix, suffix, ctx):
        return f"{prefix}{upper_core}{suffix}"

    poss = _POSSESSIVE_RE.match(core)
    if poss and _is_acronym_here(poss.group(1).upper(), prefix, suffix, ctx):
        return f"{prefix}{poss.group(1).upper()}{poss.group(2)}s{suffix}"

    if _L3HARRIS_RE.match(lower_core) is not None:
        return f"{prefix}{upper_core[:3]}{lower_core[3:]}{suffix}"

    dist = _DISTRICT_RE.match(upper_core)
    if dist and (dist.group(1) in _AMBIGUOUS_STATE_CODES or dist.group(1) in _UNAMBIGUOUS_STATE_CODES):
        return f"{prefix}{upper_core}{suffix}"

    if _is_letter_amp_chain(core):
        return f"{prefix}{upper_core}{suffix}"

    if "-" in core:
        party_state = _format_party_state_code(core)
        if party_state:
            return f"{prefix}{party_state}{suffix}"
        pieces = core.split("-")
        parts = [
            _title_case_token(
                p,
                _TitleCaseContext(
                    is_first=ctx.is_first and idx == 0,
                    is_last=ctx.is_last and idx == len(pieces) - 1,
                    prev="",
                    next="",
                    text=ctx.text,
                    lone_a_is_article=ctx.lone_a_is_article,
                ),
            )
            for idx, p in enumerate(pieces)
        ]
        return f"{prefix}{'-'.join(parts)}{suffix}"

    if "/" in core:
        pieces = core.split("/")
        if all(
            (p.upper() in _UNAMBIGUOUS_STATE_CODES or p.upper() in _AMBIGUOUS_STATE_CODES or p.isdigit())
            for p in pieces
        ):
            return f"{prefix}{upper_core}{suffix}"
        parts = [
            _title_case_token(
                p,
                _TitleCaseContext(
                    is_first=ctx.is_first and idx == 0,
                    is_last=False,
                    prev="",
                    next="",
                    text=ctx.text,
                    lone_a_is_article=ctx.lone_a_is_article,
                ),
            )
            for idx, p in enumerate(pieces)
        ]
        return f"{prefix}{'/'.join(parts)}{suffix}"

    if len(lower_core) >= 4 and lower_core.startswith("mc") and all(_is_letter(c) for c in lower_core[2:]):
        return f"{prefix}Mc{lower_core[2].upper()}{lower_core[3:]}{suffix}"

    if (
        len(lower_core) >= 4
        and lower_core[0] in {"o", "d"}
        and lower_core[1] in {"'", "\u2019"}
        and all(_is_letter(c) for c in lower_core[2:])
    ):
        return f"{prefix}{upper_core[:3]}{lower_core[3:]}{suffix}"

    if _INITIALISM_DOTS_RE.match(core) is not None:
        return f"{prefix}{upper_core}{suffix}"

    return f"{prefix}{lower_core[0].upper()}{lower_core[1:]}{suffix}"


def _title_case_words(text: str, *, is_title: bool) -> str:
    tokens = text.split(" ")
    body_text = " ".join(tokens[:-1])
    out: list[str] = []
    last_idx = len(tokens) - 1
    for i, token in enumerate(tokens):
        prev = tokens[i - 1] if i > 0 else ""
        nxt = tokens[i + 1] if i < last_idx else ""
        prev_bare = _bare_word(prev)
        out.append(
            _title_case_token(
                token,
                _TitleCaseContext(
                    is_first=(i == 0) or (is_title and _SENTENCE_BREAK_RE.search(prev) is not None),
                    is_last=(i == last_idx),
                    prev=prev,
                    next=nxt,
                    text=body_text if i == last_idx else text,
                    lone_a_is_article=(is_title or prev_bare in _LOWER_CONNECTORS or prev_bare == "is"),
                ),
            )
        )
    return " ".join(out)


def _normalize_punctuation_and_abbreviations(text: str) -> str:
    text = _NORM_USA_RE.sub("U.S.A.", text)
    text = _NORM_USC_RE.sub("U.S.C.", text)
    text = _NORM_US_RE.sub("U.S.", text)
    text = _NORM_DOT_COMMA_RE.sub(r"\1.,", text)
    text = _NORM_DOT_END_RE.sub(r"\1.", text)
    text = _NORM_ET_AL_RE.sub("et al.", text)
    return text


def _fix_mixed_case_acronyms(text: str) -> str:
    n = len(text)

    def _replace_word(match: re.Match[str]) -> str:
        start, end = match.span()
        if start > 0 and _is_letter_or_number(text[start - 1]):
            return match.group(0)
        if end < n and _is_letter_or_number(text[end]):
            return match.group(0)
        upper = match.group(0).upper()
        return upper if upper in _SAFE_MIXED_CASE_ACRONYMS else match.group(0)

    out = _MIXED_ASCII_WORD_RE.sub(_replace_word, text)
    out = _MIXED_BRAND_RE.sub(lambda m: _MIXED_CASE_BRANDS[m.group(0).lower()], out)
    out = _MIXED_ACT_RE.sub(lambda m: m.group(1).upper(), out)
    out = _MIXED_PAREN_ACT_RE.sub(lambda m: f"({m.group(1).upper()})", out)
    out = _MIXED_EXACT_ACT_RE.sub(lambda m: m.group(1).upper(), out)
    out = _MIXED_CONTEXT_ACT_RE.sub(lambda m: m.group(1).upper(), out)
    return out


def normalize_display_name(raw: str | None) -> str:
    """Exact port of `normalizeDisplayName` from `spicydash/src/utils/displayNormalization.ts`."""
    cleaned = _normalize_punctuation_and_abbreviations(
        _WS_COLLAPSE_RE.sub(" ", unicodedata.normalize("NFC", "" if raw is None else str(raw))).strip()
    )
    if not cleaned:
        return ""
    if not _is_mostly_uppercase(cleaned) and not _is_mostly_lowercase(cleaned):
        adjusted = _JR_SR_RE.sub(
            lambda m: "Jr." if m.group(0).lower().startswith("j") else "Sr.", cleaned
        )
        adjusted = _ROMAN_SUFFIX_RE.sub(lambda m: m.group(0).upper(), adjusted)
        return _fix_mixed_case_acronyms(adjusted)
    return _normalize_punctuation_and_abbreviations(
        _fix_mixed_case_acronyms(_title_case_words(cleaned, is_title=False))
    )


def _split_jobs_run_together(text: str) -> str:
    """Exact port of `JOBS_RUN_TOGETHER` replacement in `cleanRoleDetail`."""
    out: list[str] = []
    last = 0
    for m in _JOBS_KEYWORD_RE.finditer(text):
        pos = m.start()
        if pos >= 2 and _is_lower_letter(text[pos - 1]) and _is_lower_letter(text[pos - 2]):
            out.append(text[last:pos])
            out.append("; ")
            last = pos
    if not out:
        return text
    out.append(text[last:])
    return "".join(out)


def clean_role_detail(raw: str | None, person_name: str | None = None) -> str:
    """Exact port of `cleanRoleDetail` from `spicydash/src/utils/displayNormalization.ts`."""
    s = _WS_COLLAPSE_RE.sub(" ", "" if raw is None else str(raw)).strip()
    if not s or s in {"-", "\u2014"} or _NA_RE.match(s) or _NONE_RE.match(s):
        return ""
    if _HEX_NOISE_RE.match(s) or _DIGIT_NOISE_RE.match(s):
        return ""
    if _CCL_LINK_RE.match(s):
        return "Candidate committee link"
    fec_desig = _FEC_DESIG_RE.match(s)
    if fec_desig:
        code = fec_desig.group(1).upper()
        return _FEC_DESIG_MAP.get(code, f"FEC committee designation {code}")
    s = _split_jobs_run_together(s)
    s = _TO_BE_ARTICLE_RE.sub("", s, count=1)
    s = _TO_BE_RE.sub("", s, count=1)
    if s and "a" <= s[0] <= "z":
        s = s[0].upper() + s[1:]
    if (
        person_name
        and not any(ch.isspace() for ch in s)
        and s.lower() in re.split(r"[\s,]+", person_name.lower())
    ):
        return ""
    return normalize_display_name(s) if _is_mostly_uppercase(s) else s


def _parse_js_finite_number(value: str | None) -> float | None:
    if not value:
        return None
    try:
        num = float(value)
    except ValueError:
        return None
    return num if math.isfinite(num) else None


def _format_js_en_us_number(value: float, *, max_fraction_digits: int = 3) -> str:
    """Format a finite float matching JS `Number.prototype.toLocaleString('en-US')` (halfExpand)."""
    if value == 0.0:
        return "-0" if math.copysign(1.0, value) < 0 else "0"
    dec = Decimal(str(value))
    quant = Decimal("1") if max_fraction_digits == 0 else Decimal("1." + ("0" * max_fraction_digits))
    rounded = dec.quantize(quant, rounding=ROUND_HALF_UP)
    if rounded == 0:
        return "-0" if dec < 0 else "0"
    sign = "-" if rounded < 0 else ""
    abs_rounded = abs(rounded)
    text = format(abs_rounded, "f")
    if "." in text:
        int_part, frac_part = text.split(".", 1)
        frac_part = frac_part.rstrip("0")
        grouped = f"{int(int_part):,}"
        return f"{sign}{grouped}.{frac_part}" if frac_part else f"{sign}{grouped}"
    return f"{sign}{int(text):,}"


def _format_js_simple_number(value: float) -> str:
    """Match JS `String(Number(val))` for simple percentage numbers like `33.00` -> `'33'`."""
    if value == 0.0:
        return "0"
    if value.is_integer():
        return str(int(value))
    return f"{value:g}" if abs(value) < 1e15 else str(value)


def _quantity_of(value: str | None, one: str, many: str | None = None) -> str | None:
    many_label = f"{one}s" if many is None else many
    count = _parse_js_finite_number(value)
    if count is None:
        return None
    formatted = _format_js_en_us_number(count, max_fraction_digits=3)
    return f"{formatted} {one if count == 1 else many_label}"


def _dollars(value: str | None) -> str | None:
    amount = _parse_js_finite_number(value)
    if amount is None:
        return None
    formatted = _format_js_en_us_number(amount, max_fraction_digits=0)
    if formatted.startswith("-"):
        return f"-${formatted[1:]}"
    return f"${formatted}"


def _percent_owned(value: float) -> str | None:
    if not math.isfinite(value) or not (0 < value <= 100):
        return None
    return f"{_format_js_en_us_number(value, max_fraction_digits=1)}% owned"


def _period_of(fields: Mapping[str, str]) -> str | None:
    if fields.get("tax_year"):
        return f"in tax year {fields['tax_year']}"
    if fields.get("fiscal_year"):
        return f"in fiscal year {fields['fiscal_year']}"
    if fields.get("source_cycle"):
        return f"in the {fields['source_cycle']} election cycle"
    year = fields.get("year")
    if year is None:
        year = fields.get("filing_year")
    return f"in {year}" if year else None


def _joined(parts: Sequence[str | None], separator: str = ", ") -> str | None:
    filtered = [p for p in parts if p]
    return separator.join(filtered) if filtered else None


def _range_owned(rng: str) -> str | None:
    m_gte = _RANGE_GTE_RE.match(rng)
    if m_gte:
        return f"{m_gte.group(1)} or more owned"
    m_span = _RANGE_SPAN_RE.match(rng)
    if m_span:
        return f"{m_span.group(1)} to {m_span.group(2)} owned"
    return None


def _with_ellipsis(text: str, cut_at: int) -> str:
    """Mark a text that a release cut at ``cut_at``. A space at the cut is lost, so it can be one shorter."""
    if len(text) not in (cut_at - 1, cut_at):
        return text
    return f"{text if len(text) < cut_at else _LAST_WORD_RE.sub('', text)}…"


def _words_of_fields(fields: Mapping[str, str]) -> str | None:
    period = _period_of(fields)
    if fields.get("conviction_summary"):
        return _with_ellipsis(fields["conviction_summary"], 160)
    if fields.get("jurisdiction") == "CA-FED":
        office = fields.get("former_poh")
        return _joined([
            "Registered with the Government of Canada",
            f"formerly {_with_ellipsis(office, 149)}" if office else None,
        ])
    if fields.get("dual_role"):
        return _joined([fields.get("dual_role"), fields.get("state"), fields.get("year")])
    if fields.get("dedup_spend_usd"):
        filings = _quantity_of(fields.get("selected_filings"), "lobbying filing")
        amount = _dollars(fields.get("dedup_spend_usd"))
        if filings and amount:
            return _WS_COLLAPSE_RE.sub(" ", f"{filings} {period or ''} reporting {amount} in all")
        return None
    raw_amount = fields.get("total_cash_usd")
    if raw_amount is None:
        raw_amount = fields.get("total_usd")
    if raw_amount is None:
        raw_amount = fields.get("allocated_candidate_usd")
    amount = _dollars(raw_amount)
    if amount:
        gc = _parse_js_finite_number(fields.get("grant_count"))
        if gc is not None and gc > 1:
            items = _quantity_of(fields.get("grant_count"), "grant")
        else:
            items = _quantity_of(fields.get("tx_count"), "payment")
        return _joined([_joined([amount, period], " "), items])
    if fields.get("comment_count"):
        return _joined([_quantity_of(fields.get("comment_count"), "comment"), period], " ")
    if fields.get("filings"):
        return _joined([_joined([_quantity_of(fields.get("filings"), "filing"), period], " "), fields.get("state")])
    if fields.get("shared_opinion_clusters"):
        return _quantity_of(fields.get("shared_opinion_clusters"), "shared opinion")
    if fields.get("degree_levels") or fields.get("degree_details"):
        deg_detail = fields.get("degree_details")
        if deg_detail is None:
            deg_levels = fields.get("degree_levels")
            deg_detail = deg_levels.upper() if deg_levels is not None else None
        return _joined([deg_detail, fields.get("degree_year")])
    if fields.get("provider_type"):
        return _PROVIDERS.get(fields["provider_type"])
    if fields.get("plan_type"):
        contract = fields.get("contract")
        return _joined([fields.get("plan_type"), f"contract {contract}" if contract else None])
    if fields.get("range"):
        return _range_owned(fields["range"])
    if fields.get("role"):
        return _FUND_ROLES.get(fields["role"])
    return None


def _fields_of(text: str) -> tuple[str, dict[str, str]]:
    notes: list[str] = []
    fields: dict[str, str] = {}
    # A value can hold semicolons of its own, as the counts of a conviction do. Only a new field ends it.
    for part in _KV_FIELD_START_RE.split(text):
        m = _KV_PART_RE.match(part)
        if m:
            fields[m.group(1)] = re.sub(r"[;\s]+$", "", m.group(2)).strip()
        elif part.strip():
            notes.append(re.sub(r"(?:\s*;)+\s*$", "", part).strip())
    return "; ".join(notes), fields


@lru_cache(maxsize=65536)
def _connection_detail_cached(raw: str) -> str | None:
    text = _WS_COLLAPSE_RE.sub(" ", raw).strip()
    if not text or text.lower() in _EMPTY_NOTES:
        return None
    if text == "in_house":
        return "Own staff"
    if text.startswith("{"):
        m_frac = _FRACTION_OWNED_RE.search(text)
        if not m_frac:
            return None
        share = _parse_js_finite_number(m_frac.group(1))
        return _percent_owned(share * 100.0) if share is not None else None
    if _KV_DETECT_RE.search(text):
        repeats = [_fields_of(chunk) for chunk in _KV_REPEAT_SPLIT_RE.split(text)]
        note, fields = repeats[0]
        if note:
            pct_val = _parse_js_finite_number(fields.get("pct"))
            share_text = _percent_owned(pct_val) if pct_val is not None else None
            if note.endswith("OWNERSHIP INTEREST"):
                return share_text or "5% or more owned"
            pct_label = (
                f"{_format_js_simple_number(pct_val)}%"
                if (fields.get("pct") and pct_val is not None and pct_val < 100.0)
                else None
            )
            return _joined([clean_role_detail(note), pct_label])
        words = {_words_of_fields(rep_fields) for _, rep_fields in repeats}
        return next(iter(words)) if len(words) == 1 else None
    m_appt = _APPOINTMENT_POST_RE.match(text)
    if m_appt:
        return _joined([clean_role_detail(m_appt.group(1)), _APPOINTMENTS[m_appt.group(2)]])
    plain = _TITLE_PREFIX_RE.sub("", text, count=1)
    plain = _RANK_SUFFIX_RE.sub("", plain, count=1)
    plain = _ROLE_PREFIX_RE.sub("", plain, count=1)
    plain = _PROC_PREFIX_RE.sub("", plain, count=1)
    plain = _PIPE_SEP_RE.sub("; ", plain)
    plain = _SEMI_COLLAPSE_RE.sub("; ", plain)
    plain = _SEMI_EDGE_RE.sub("", plain)
    return clean_role_detail(plain) or None


def connection_detail(raw: Any) -> str | None:
    """Exact port of `connectionDetail` from `spicydash/src/utils/entities/connectionDetail.ts`."""
    if not isinstance(raw, str):
        return None
    return _connection_detail_cached(raw)


# ---------------------------------------------------------------------------
# Path, symlink, and gzip safety helpers
# ---------------------------------------------------------------------------


def validate_local_path_no_symlinks(
    raw: Path | str,
    *,
    label: str,
    expect_dir: bool = True,
) -> Path:
    """Validate a local path, rejecting blank strings, remote URIs, and symlinks across ancestors."""
    try:
        raw_str = os.fspath(raw)
    except TypeError as exc:
        raise SiteShardsError(f"{label} must be a local path, got {raw!r}") from exc
    if not isinstance(raw_str, str) or not raw_str.strip():
        raise SiteShardsError(f"{label} must be a non-empty local path")
    if "\x00" in raw_str:
        raise SiteShardsError(f"{label} must not contain NUL bytes")
    stripped = raw_str.strip()
    low = stripped.lower()
    parsed = urllib.parse.urlsplit(stripped)
    if (
        "://" in stripped
        or low.startswith(("file:", "md:", "motherduck:"))
        or (parsed.scheme and len(parsed.scheme) > 1)
    ):
        raise SiteShardsError(f"{label} must be a local path (remote URI refused): {raw_str!r}")
    candidate = Path(raw_str).absolute()
    for part in (candidate, *candidate.parents):
        if part.is_symlink():
            if (
                sys.platform == "darwin"
                and part != candidate
                and part in _MACOS_SYSTEM_ROOT_SYMLINKS
            ):
                continue
            raise SiteShardsError(f"Refusing symlink in {label}: {part}")
    if expect_dir and candidate.exists() and not candidate.is_dir():
        raise SiteShardsError(f"{label} exists and is not a directory: {candidate}")
    if not expect_dir and candidate.exists() and not candidate.is_file():
        raise SiteShardsError(f"{label} exists and is not a regular file: {candidate}")
    return candidate.resolve(strict=False)


def validate_relative_path(raw: Any, *, label: str) -> str:
    """Validate a safe POSIX relative path matching `spicydash/src/utils/entities/transport.ts`."""
    if not isinstance(raw, str) or not raw.strip():
        raise SiteShardsError(f"{label}: missing relative path")
    if "\x00" in raw or "\\" in raw or raw.startswith("/") or raw.endswith("/"):
        raise SiteShardsError(f"{label}: unsafe relative path {raw!r}")
    for seg in raw.split("/"):
        if not seg or seg in {".", ".."} or SAFE_SEGMENT_RE.fullmatch(seg) is None:
            raise SiteShardsError(f"{label}: invalid path segment {seg!r}")
    return raw


def _resolve_no_symlink_under(root: Path, rel_path: str, *, label: str) -> Path:
    clean_rel = validate_relative_path(rel_path, label=label)
    resolved_root = root.resolve(strict=True)
    cur = resolved_root
    for seg in clean_rel.split("/"):
        cur = cur / seg
        if cur.is_symlink():
            raise SiteShardsError(f"{label} {rel_path!r} traverses or targets a symlink")
    resolved = cur.resolve(strict=False)
    if not resolved.is_relative_to(resolved_root):
        raise SiteShardsError(f"{label} {rel_path!r} escapes root boundary")
    return resolved


def _validate_base_url(base_url: Any, *, label: str = "base_url") -> str:
    if not isinstance(base_url, str) or not base_url.strip():
        raise SiteShardsError(f"{label}: missing base URL")
    if _UNSAFE_URL_CHARS_RE.search(base_url):
        raise SiteShardsError(
            f"{label}: unsafe control, whitespace, or backslash character in URL {base_url!r}"
        )
    clean = base_url.rstrip("/")
    if "?" in clean or "#" in clean:
        raise SiteShardsError(f"{label}: query/fragment not allowed in base URL {clean!r}")
    parsed = urllib.parse.urlsplit(clean)
    is_local_http = parsed.scheme == "http" and parsed.hostname in {"127.0.0.1", "localhost"}
    if parsed.scheme != "https" and not is_local_http:
        raise SiteShardsError(f"{label}: URL must use HTTPS (or localhost HTTP), got {clean!r}")
    if not parsed.netloc or parsed.username or parsed.password:
        raise SiteShardsError(f"{label}: invalid host or forbidden credentials in {clean!r}")
    if parsed.query or parsed.fragment:
        raise SiteShardsError(f"{label}: query/fragment not allowed in base URL {clean!r}")
    if _UNSAFE_URL_ENCODED_RE.search(parsed.path) or any(
        seg in {".", ".."} for seg in parsed.path.split("/")
    ):
        raise SiteShardsError(f"{label}: unsafe path segment in base URL {clean!r}")
    return clean


def gzip_json_bytes(payload: Any, *, compresslevel: int = DEFAULT_GZIP_COMPRESSLEVEL) -> bytes:
    """Serialize `payload` as compact UTF-8 JSON and deterministic RFC-1952 gzip (`mtime=0`)."""
    if (
        not isinstance(compresslevel, int)
        or isinstance(compresslevel, bool)
        or not (1 <= compresslevel <= 9)
    ):
        raise ValueError(f"compresslevel must be an integer in [1, 9], got {compresslevel!r}")
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    buf = io.BytesIO()
    with gzip.GzipFile(
        filename="",
        mode="wb",
        fileobj=buf,
        compresslevel=compresslevel,
        mtime=0,
    ) as gz:
        gz.write(raw)
    return buf.getvalue()


def _write_gzip_shard(
    root: Path,
    rel_path: str,
    payload: Any,
    *,
    compresslevel: int,
) -> tuple[str, int, str]:
    gz_bytes = gzip_json_bytes(payload, compresslevel=compresslevel)
    digest = sha256(gz_bytes).hexdigest()
    dest = root / rel_path
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(gz_bytes)
    return rel_path, len(gz_bytes), digest


def _open_bounded_duckdb(
    temp_dir: Path,
    *,
    memory_limit: str | None = None,
    threads: int | None = None,
) -> duckdb.DuckDBPyConnection:
    if memory_limit is None:
        raw_mem = os.environ.get("SPICYENTITIES_EXPORT_DUCKDB_MEMORY_LIMIT")
        mem_limit = DEFAULT_DUCKDB_MEMORY_LIMIT if not raw_mem else raw_mem.strip()
    else:
        mem_limit = memory_limit.strip()
    if not _DUCKDB_MEM_RE.fullmatch(mem_limit):
        raise SiteShardsError(
            f"DuckDB memory_limit must be a valid byte size (e.g. '4GB', '512MB'), got {mem_limit!r}"
        )
    if threads is None:
        eff_threads = max(1, min(4, os.cpu_count() or 1))
    else:
        if not isinstance(threads, int) or isinstance(threads, bool) or threads < 1:
            raise SiteShardsError(f"threads must be a positive integer, got {threads!r}")
        eff_threads = threads
    clean_temp = validate_local_path_no_symlinks(
        temp_dir, label="site_shards DuckDB temp_dir", expect_dir=True
    )
    clean_temp.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(
        ":memory:",
        config={
            "threads": eff_threads,
            "memory_limit": mem_limit,
            "temp_directory": str(clean_temp),
            "preserve_insertion_order": True,
        },
    )


def _atomic_install_dir(staged_dir: Path, target_dir: Path) -> None:
    """Install `staged_dir` at `target_dir` atomically, refusing symlinks."""
    if target_dir.is_symlink():
        raise SiteShardsError(f"Refusing to overwrite symlink output_dir: {target_dir}")
    if not target_dir.exists():
        os.replace(staged_dir, target_dir)
        return
    if not target_dir.is_dir():
        raise SiteShardsError(f"output_dir exists and is not a directory: {target_dir}")
    backup = target_dir.parent / f".{target_dir.name}.old.{os.getpid()}.{os.urandom(4).hex()}"
    os.replace(target_dir, backup)
    try:
        os.replace(staged_dir, target_dir)
    except BaseException:
        if not target_dir.exists() and backup.exists():
            os.replace(backup, target_dir)
        raise
    shutil.rmtree(backup, ignore_errors=False)


# ---------------------------------------------------------------------------
# Derived ultimate controllers fail-closed validation
# ---------------------------------------------------------------------------


def _parse_and_validate_controllers(
    con: duckdb.DuckDBPyConnection,
    controllers_path: Path,
) -> dict[str, dict[str, Any]]:
    """Load and fail-closed validate `derived_ultimate_controllers.parquet` against `entities` and `pub_rel_raw`."""
    pf = pq.ParquetFile(controllers_path)
    if pf.metadata.num_rows == 0:
        return {}
    tbl = pf.read()
    rows = tbl.to_pylist()

    needed_ids: set[str] = set()
    needed_keys: set[str] = set()
    for row in rows:
        sid = str(row.get("subject_entity_id") or "").strip()
        if sid:
            needed_ids.add(sid)
        ucid = row.get("ultimate_controller_entity_id")
        if ucid is not None and str(ucid).strip():
            needed_ids.add(str(ucid).strip())
        cids = row.get("conduit_entity_ids")
        if isinstance(cids, list):
            for c in cids:
                if isinstance(c, str) and c.strip():
                    needed_ids.add(c.strip())
        keys = row.get("supporting_relationship_keys")
        if isinstance(keys, list):
            for k in keys:
                if isinstance(k, str) and k.strip():
                    needed_keys.add(k.strip())

    public_names: dict[str, str] = {}
    if needed_ids:
        con.register("_ctrl_ids", pa.table({"entity_id": list(needed_ids)}))
        try:
            for eid, cname in con.execute(
                "SELECT e.entity_id, e.canonical_name FROM entities e JOIN _ctrl_ids c ON e.entity_id = c.entity_id"
            ).fetchall():
                public_names[eid] = cname
        finally:
            con.unregister("_ctrl_ids")

    public_keys: set[str] = set()
    if needed_keys:
        con.register("_ctrl_keys", pa.table({"relationship_key": list(needed_keys)}))
        try:
            for (rk,) in con.execute(
                "SELECT DISTINCT p.relationship_key FROM pub_rel_raw p JOIN _ctrl_keys k ON p.relationship_key = k.relationship_key"
            ).fetchall():
                public_keys.add(rk)
        finally:
            con.unregister("_ctrl_keys")

    controllers: dict[str, dict[str, Any]] = {}
    for row in rows:
        subject_id = str(row.get("subject_entity_id") or "").strip()
        if subject_id not in public_names:
            continue
        if row.get("assertion_basis") != "derived":
            raise SiteShardsError(
                f"Fail-closed derived-table violation: expected assertion_basis='derived', got {row.get('assertion_basis')!r}"
            )
        if row.get("audience") != "publishable":
            raise SiteShardsError(
                f"Fail-closed privacy refusal: derived_ultimate_controllers row has audience={row.get('audience')!r}"
            )
        if not is_valid_entity_id(subject_id):
            raise SiteShardsError(f"Invalid subject_entity_id in derived_ultimate_controllers: {subject_id!r}")

        uc_raw = row.get("ultimate_controller_entity_id")
        uc_id = None if (uc_raw is None or str(uc_raw).strip() == "") else str(uc_raw).strip()
        if uc_id is not None:
            if not is_valid_entity_id(uc_id):
                raise SiteShardsError(f"Invalid ultimate_controller_entity_id: {uc_id!r}")
            if uc_id == subject_id:
                raise SiteShardsError("Invalid self-controller row in derived_ultimate_controllers")

        method_ver = row.get("method_version")
        if not isinstance(method_ver, str) or not method_ver.strip():
            raise SiteShardsError(
                "Fail-closed derived-table violation: derived_ultimate_controllers row is missing method_version"
            )

        alpha = row.get("alpha_threshold")
        if (
            not isinstance(alpha, (int, float))
            or isinstance(alpha, bool)
            or not math.isfinite(alpha)
            or alpha <= 0
            or alpha > 1
        ):
            raise SiteShardsError(f"Invalid alpha_threshold: {alpha!r}")

        share = row.get("integrated_ownership_share")
        if (
            not isinstance(share, (int, float))
            or isinstance(share, bool)
            or not math.isfinite(share)
            or share < 0
            or share > 1.000001
        ):
            raise SiteShardsError(f"Invalid integrated_ownership_share: {share!r}")

        status = str(row.get("control_status") or "")
        if status not in VALID_CONTROL_STATUSES:
            raise SiteShardsError(f"Invalid control_status: {status!r}")

        hop_count = row.get("hop_count")
        if (
            not isinstance(hop_count, int)
            or isinstance(hop_count, bool)
            or hop_count < 0
            or hop_count > _MAX_JS_SAFE_INT
        ):
            raise SiteShardsError(f"Invalid hop_count: {hop_count!r}")

        raw_conduits = row.get("conduit_entity_ids")
        if raw_conduits is None:
            raw_conduits = []
        if not isinstance(raw_conduits, list):
            raise SiteShardsError("conduit_entity_ids: expected list of strings")
        conduit_ids: list[str] = []
        for idx, cid_raw in enumerate(raw_conduits):
            if not isinstance(cid_raw, str) or not cid_raw.strip():
                raise SiteShardsError(f"conduit_entity_ids[{idx}]: expected non-empty string")
            cid = cid_raw.strip()
            if not is_valid_entity_id(cid) or cid == subject_id:
                raise SiteShardsError(f"Invalid conduit_entity_id: {cid!r}")
            conduit_ids.append(cid)

        raw_keys = row.get("supporting_relationship_keys")
        if raw_keys is None:
            raw_keys = []
        if not isinstance(raw_keys, list):
            raise SiteShardsError("supporting_relationship_keys: expected list of strings")
        supporting_keys: list[str] = []
        for idx, k_raw in enumerate(raw_keys):
            if not isinstance(k_raw, str) or not k_raw.strip():
                raise SiteShardsError(f"supporting_relationship_keys[{idx}]: expected non-empty string")
            supporting_keys.append(k_raw.strip())
        if uc_id is not None and len(supporting_keys) == 0:
            raise SiteShardsError(
                "Resolved derived ultimate controller is missing supporting_relationship_keys"
            )

        for ref_id in (uc_id, *conduit_ids):
            if ref_id is not None and ref_id not in public_names:
                raise SiteShardsError(
                    f"Fail-closed privacy refusal: {ref_id!r} controls {subject_id!r} but is not a public name"
                )
        for rk in supporting_keys:
            if rk not in public_keys:
                raise SiteShardsError(
                    f"Fail-closed integrity refusal: {rk!r} is not a public connection"
                )

        as_of_raw = row.get("as_of")
        as_of_str = None if as_of_raw is None else trimmed_text(as_of_raw)
        controllers[subject_id] = {
            "ultimateControllerEntityId": uc_id,
            "assertionBasis": "derived",
            "methodVersion": method_ver.strip(),
            "alphaThreshold": float(alpha),
            "integratedOwnershipShare": min(1.0, float(share)),
            "controlStatus": status,
            "hopCount": int(hop_count),
            "crossedCycleScc": bool(row.get("crossed_cycle_scc")),
            "weightsNormalized": bool(row.get("weights_normalized")),
            "conduitEntityIds": conduit_ids,
            "supportingRelationshipKeys": supporting_keys,
            "asOf": as_of_str,
            "audience": "publishable",
            "ultimateControllerName": public_names[uc_id] if uc_id is not None else None,
            "conduitNames": {cid: public_names[cid] for cid in conduit_ids},
        }

    return controllers


# ---------------------------------------------------------------------------
# DuckDB-backed streaming shard builder
# ---------------------------------------------------------------------------


def _build_projected_relationships_sql(
    part_paths: Sequence[Path],
    *,
    canonical_order: bool,
) -> tuple[str, list[str]]:
    """Build DuckDB SQL reading one or more `projected_relationships` Parquets with per-part schema projection."""
    unions: list[str] = []
    params: list[str] = []
    for idx, p in enumerate(part_paths):
        part_schema = pq.ParquetFile(p).schema_arrow
        col_types = {field.name: field.type for field in part_schema}

        def _str_col(
            name: str,
            *,
            required: bool = False,
            _types: Mapping[str, pa.DataType] = col_types,
            _part_idx: int = idx,
        ) -> str:
            if name not in _types:
                if required:
                    raise SiteShardsError(
                        f"projected_relationships[{_part_idx}] missing required column {name!r}"
                    )
                return f"NULL::VARCHAR AS {name}"
            t = _types[name]
            if pa.types.is_date(t) or pa.types.is_timestamp(t):
                return f"strftime({name}, '%Y-%m-%d') AS {name}"
            return f"CAST({name} AS VARCHAR) AS {name}"

        def _bool_col(name: str, *, _types: Mapping[str, pa.DataType] = col_types) -> str:
            if name not in _types:
                return f"FALSE AS {name}"
            return f"COALESCE(CAST({name} AS BOOLEAN), FALSE) AS {name}"

        def _int_col(name: str, *, _types: Mapping[str, pa.DataType] = col_types) -> str:
            if name not in _types:
                return f"NULL::BIGINT AS {name}"
            return f"TRY_CAST({name} AS BIGINT) AS {name}"

        select_cols = ", ".join(
            [
                _str_col("relationship_key"),
                _str_col("relationship_type", required=True),
                _str_col("subject_entity_id", required=True),
                _str_col("object_entity_id", required=True),
                _str_col("role_detail"),
                _str_col("valid_from"),
                _str_col("valid_through"),
                _bool_col("is_current"),
                _bool_col("assumed_open"),
                _str_col("asserted_by"),
                _int_col("episode_count"),
                _str_col("date_precision"),
                _bool_col("conflict"),
                _str_col("audience", required=True),
                _str_col("as_of"),
            ]
        )
        unions.append(
            f"SELECT {idx}::INTEGER AS _part_idx, (row_number() OVER () - 1)::BIGINT AS _row_idx, "
            f"{select_cols} FROM read_parquet(?)"
        )
        params.append(str(p))

    union_sql = " UNION ALL ".join(unions)
    order_clause = (
        "ORDER BY relationship_type ASC, subject_entity_id ASC, object_entity_id ASC, "
        "COALESCE(relationship_key, '') ASC, _part_idx ASC, _row_idx ASC"
        if canonical_order
        else "ORDER BY _part_idx ASC, _row_idx ASC"
    )
    sql = f"""
    CREATE TABLE pub_rel_raw AS
    SELECT
        (row_number() OVER ({order_clause}) - 1)::BIGINT AS _raw_seq,
        COALESCE(relationship_key, '') AS relationship_key,
        NULLIF(trim(relationship_type, {_SQL_TRIM_WS}), '') AS relationship_type,
        trim(COALESCE(subject_entity_id, ''), {_SQL_TRIM_WS}) AS subject_entity_id,
        trim(COALESCE(object_entity_id, ''), {_SQL_TRIM_WS}) AS object_entity_id,
        role_detail,
        NULLIF(trim(valid_from, {_SQL_TRIM_WS}), '') AS valid_from,
        NULLIF(trim(valid_through, {_SQL_TRIM_WS}), '') AS valid_through,
        is_current,
        assumed_open,
        NULLIF(trim(asserted_by, {_SQL_TRIM_WS}), '') AS asserted_by,
        CASE
            WHEN episode_count IS NOT NULL AND episode_count > 0 AND episode_count <= {_MAX_JS_SAFE_INT}
            THEN episode_count
            ELSE NULL
        END AS episode_count,
        NULLIF(trim(date_precision, {_SQL_TRIM_WS}), '') AS date_precision,
        conflict,
        NULLIF(trim(as_of, {_SQL_TRIM_WS}), '') AS as_of
    FROM ({union_sql})
    WHERE audience = 'publishable'
    """
    return sql, params


def _pack_single_connection_shard(
    release_id: str,
    shard_entities: list[tuple[int, str, str, int]],
    shard_edges: list[tuple[Any, ...]],
    controllers: Mapping[str, dict[str, Any]],
) -> dict[str, Any]:
    """Pack one `EntityConnectionFile` matching `packConnectionFile` in `entityConnectionPacker.ts`."""
    ids: list[str] = []
    names: list[str] = []
    groups_per_name: list[int] = []
    group_kinds: list[int] = []
    group_rows: list[int] = []
    group_counts: list[list[int] | int] = []
    kinds: list[list[str]] = []
    kind_numbers: dict[tuple[str, str], int] = {}
    others: list[str | int] = []
    other_names: list[str] = []
    places: list[int] = []
    states: list[int] = []
    froms: list[int] = []
    throughs: list[int] = []
    episodes: list[int] = []
    precisions: list[int] = []
    details: list[int] = []
    sources: list[int] = []
    texts: list[str] = []
    text_numbers: dict[str, int] = {}
    shard_controllers: dict[str, dict[str, Any]] = {}

    def _add_text(val: str | None) -> int:
        if val is None or val == "":
            return NOTHING
        existing = text_numbers.get(val)
        if existing is not None:
            return existing
        tid = len(texts)
        texts.append(val)
        text_numbers[val] = tid
        return tid

    edge_idx = 0
    num_edges = len(shard_edges)

    for pos, eid, cname, degree in shard_entities:
        ids.append(eid)
        names.append(cname)
        ctrl = controllers.get(eid)
        if ctrl is not None:
            shard_controllers[eid] = ctrl

        owner_few = degree <= FEW_CONNECTIONS
        entity_group_count = 0

        while edge_idx < num_edges and shard_edges[edge_idx][1] == pos:
            first_row = shard_edges[edge_idx]
            dir_bit = first_row[2]
            rel_type = first_row[3]
            c0, c1, c2, c3 = first_row[4], first_row[5], first_row[6], first_row[7]
            direction = "outgoing" if dir_bit == 0 else "incoming"

            kind_key = (rel_type, direction)
            kind_id = kind_numbers.get(kind_key)
            if kind_id is None:
                kind_id = len(kinds)
                kinds.append([rel_type, direction])
                kind_numbers[kind_key] = kind_id

            group_start = edge_idx
            while (
                edge_idx < num_edges
                and shard_edges[edge_idx][1] == pos
                and shard_edges[edge_idx][2] == dir_bit
                and shard_edges[edge_idx][3] == rel_type
            ):
                row = shard_edges[edge_idx]
                edge_idx += 1
                state = row[8]
                other_id = row[9]
                other_name = row[10]
                other_address = row[11]
                resolved_place = row[12]

                if owner_few:
                    others.append(other_address)
                    places.append(resolved_place)
                    if resolved_place != NOTHING:
                        continue
                else:
                    others.append(other_id)
                    other_names.append(other_name)

                states.append(state)
                froms.append(_add_text(row[13]))
                throughs.append(_add_text(row[14]))
                ep = row[15]
                episodes.append(ep if ep is not None else NOTHING)
                precisions.append(_add_text(row[16]))
                details.append(_add_text(connection_detail(row[17])))
                sources.append(_add_text(row[18]))

            n_rows = edge_idx - group_start
            total = c0 + c1 + c2 + c3
            group_kinds.append(kind_id)
            group_rows.append(n_rows)
            group_counts.append(0 if n_rows == total else [c0, c1, c2, c3])
            entity_group_count += 1

        groups_per_name.append(entity_group_count)

    return {
        "releaseId": release_id,
        "ids": ids,
        "names": names,
        "groupsPerName": groups_per_name,
        "groupKinds": group_kinds,
        "groupRows": group_rows,
        "groupCounts": group_counts,
        "kinds": kinds,
        "others": others,
        "otherNames": other_names,
        "places": places,
        "packed": {
            "states": states,
            "froms": froms,
            "throughs": throughs,
            "episodes": episodes,
            "precisions": precisions,
            "details": details,
            "sources": sources,
        },
        "texts": texts,
        "controllers": shard_controllers,
    }


def _drain_futures(
    pending: set[Future[tuple[str, int, str]]],
    shard_records: dict[str, tuple[int, str]],
    *,
    drain_all: bool = False,
) -> None:
    if not pending:
        return
    if drain_all:
        to_finish = list(pending)
        pending.clear()
        for fut in to_finish:
            rel_path, size, digest = fut.result()
            shard_records[rel_path] = (size, digest)
        return
    done = [fut for fut in pending if fut.done()]
    if not done:
        first = next(iter(pending))
        done = [first]
    for fut in done:
        pending.discard(fut)
        rel_path, size, digest = fut.result()
        shard_records[rel_path] = (size, digest)


def _compute_inventory_sha256(shard_records: Mapping[str, tuple[int, str]]) -> str:
    h = sha256()
    for rel_path in sorted(shard_records):
        size, digest = shard_records[rel_path]
        h.update(f"{rel_path}\t{size}\t{digest}\n".encode("utf-8"))
    return h.hexdigest()


def export_site_shards_from_parquets(
    *,
    release_id: str,
    nodes_path: Path | str,
    projected_relationships_paths: Sequence[Path | str],
    output_dir: Path | str,
    ultimate_controllers_path: Path | str | None = None,
    compresslevel: int = DEFAULT_GZIP_COMPRESSLEVEL,
    memory_limit: str | None = None,
    threads: int | None = None,
    temp_dir: Path | str | None = None,
    canonical_order: bool = True,
    allow_empty: bool = False,
    base_url: str | None = None,
    rel_prefix: str | None = None,
) -> dict[str, Any]:
    """Export wire-compatible `entity-connections/` and `entity-names/` gzipped shards + `manifest.json`.

    Streams inputs through a bounded DuckDB session and writes atomically via a sibling staging
    directory so partial or invalid exports never touch `output_dir`.
    """
    if not isinstance(release_id, str) or not release_id.strip():
        raise SiteShardsError("release_id must be a non-empty string")
    clean_release_id = release_id.strip()
    if (
        not isinstance(compresslevel, int)
        or isinstance(compresslevel, bool)
        or not (1 <= compresslevel <= 9)
    ):
        raise SiteShardsError(f"compresslevel must be an integer in [1, 9], got {compresslevel!r}")
    if not isinstance(canonical_order, bool):
        raise SiteShardsError(f"canonical_order must be a bool, got {canonical_order!r}")
    if not isinstance(allow_empty, bool):
        raise SiteShardsError(f"allow_empty must be a bool, got {allow_empty!r}")
    if not projected_relationships_paths:
        raise SiteShardsError("projected_relationships_paths must be non-empty")

    clean_nodes = validate_local_path_no_symlinks(nodes_path, label="nodes_path", expect_dir=False)
    if not clean_nodes.exists():
        raise FileNotFoundError(f"nodes_path does not exist: {clean_nodes}")

    clean_pr_paths: list[Path] = []
    for idx, raw_pr in enumerate(projected_relationships_paths):
        p = validate_local_path_no_symlinks(
            raw_pr, label=f"projected_relationships_paths[{idx}]", expect_dir=False
        )
        if not p.exists():
            raise FileNotFoundError(f"projected_relationships part does not exist: {p}")
        clean_pr_paths.append(p)

    clean_duc: Path | None = None
    if ultimate_controllers_path is not None:
        clean_duc = validate_local_path_no_symlinks(
            ultimate_controllers_path, label="ultimate_controllers_path", expect_dir=False
        )
        if not clean_duc.exists():
            raise FileNotFoundError(f"ultimate_controllers_path does not exist: {clean_duc}")

    clean_output = validate_local_path_no_symlinks(output_dir, label="output_dir", expect_dir=True)
    clean_output.parent.mkdir(parents=True, exist_ok=True)

    clean_base = _validate_base_url(base_url, label="base_url") if base_url is not None else None
    clean_rel_prefix = (
        validate_relative_path(rel_prefix, label="rel_prefix")
        if rel_prefix is not None
        else None
    )

    temp_parent: Path | None = None
    if temp_dir is not None:
        temp_parent = validate_local_path_no_symlinks(temp_dir, label="temp_dir", expect_dir=True)
        temp_parent.mkdir(parents=True, exist_ok=True)

    stage_root = Path(
        tempfile.mkdtemp(prefix=f".{clean_output.name}-stage-", dir=clean_output.parent)
    )
    try:
        with tempfile.TemporaryDirectory(
            prefix="site-shards-duckdb-",
            dir=temp_parent if temp_parent is not None else clean_output.parent,
        ) as duckdb_tmp_str:
            con = _open_bounded_duckdb(
                Path(duckdb_tmp_str),
                memory_limit=memory_limit,
                threads=threads,
            )
            try:
                # 1. Load & hash entities from full graph_nodes.parquet
                nodes_schema = pq.ParquetFile(clean_nodes).schema_arrow.names
                if "entity_id" not in nodes_schema or "canonical_name" not in nodes_schema:
                    raise SiteShardsError(
                        f"nodes_path must contain 'entity_id' and 'canonical_name', got {nodes_schema!r}"
                    )

                con.execute(
                    f"""
                    CREATE TABLE entities_raw AS
                    SELECT
                        (row_number() OVER () - 1)::BIGINT AS orig_idx,
                        trim(CAST(entity_id AS VARCHAR), {_SQL_TRIM_WS}) AS entity_id,
                        COALESCE(
                            NULLIF(trim(CAST(canonical_name AS VARCHAR), {_SQL_TRIM_WS}), ''),
                            trim(CAST(entity_id AS VARCHAR), {_SQL_TRIM_WS})
                        ) AS canonical_name
                    FROM read_parquet(?)
                    WHERE entity_id IS NOT NULL
                      AND regexp_full_match(
                          trim(CAST(entity_id AS VARCHAR), {_SQL_TRIM_WS}),
                          '^(?:org|person|gov_unit|ref_org|ref_person):[A-Za-z0-9._-]{{1,64}}$'
                      )
                    """,
                    [str(clean_nodes)],
                )
                con.execute(
                    """
                    CREATE TABLE entities_dedup AS
                    SELECT
                        min(orig_idx) AS orig_idx,
                        entity_id,
                        arg_max(canonical_name, orig_idx) AS canonical_name
                    FROM entities_raw
                    GROUP BY entity_id
                    """
                )
                con.execute("DROP TABLE entities_raw")

                # Check whether any canonical_name contains supplementary-plane code points
                # (>= U+10000): on BMP (U+0000..U+FFFF), UTF-8 byte order is mathematically
                # identical to JS UTF-16 code-unit order; divergence ONLY occurs when a
                # supplementary code point (surrogates 0xD800..0xDFFF in UTF-16) is compared
                # against U+E000..U+FFFF.
                supplementary_unicode_count = int(
                    con.execute(
                        "SELECT count(*) FROM entities_dedup WHERE regexp_matches(canonical_name, '[\\x{10000}-\\x{10FFFF}]')"
                    ).fetchone()[0]
                )
                if supplementary_unicode_count > 0:
                    con.execute(
                        "CREATE TABLE entity_sort_keys (orig_idx BIGINT, sort_key BLOB)"
                    )
                    cur_names = con.cursor()
                    try:
                        cur_names.execute("SELECT orig_idx, canonical_name FROM entities_dedup")
                        while True:
                            rows = cur_names.fetchmany(_BATCH_SIZE)
                            if not rows:
                                break
                            orig_ids = [r[0] for r in rows]
                            utf16_keys = [r[1].encode("utf-16-be") for r in rows]
                            batch_tbl = pa.table(
                                {
                                    "orig_idx": pa.array(orig_ids, type=pa.int64()),
                                    "sort_key": pa.array(utf16_keys, type=pa.binary()),
                                }
                            )
                            con.register("_sk_batch", batch_tbl)
                            con.execute("INSERT INTO entity_sort_keys SELECT * FROM _sk_batch")
                            con.unregister("_sk_batch")
                    finally:
                        cur_names.close()
                    con.execute(
                        """
                        CREATE TABLE entities AS
                        WITH hashed AS (
                            SELECT
                                (row_number() OVER (ORDER BY d.orig_idx ASC) - 1)::INTEGER AS pos,
                                d.orig_idx,
                                d.entity_id,
                                d.canonical_name,
                                k.sort_key,
                                (list_reduce(
                                    list_transform(string_split(d.entity_id, ''), c -> ascii(c)::UBIGINT),
                                    (acc, b) -> (xor(acc, b) * 16777619::UBIGINT) & 4294967295::UBIGINT,
                                    2166136261::UBIGINT
                                ) & 8191)::USMALLINT AS shard,
                                (starts_with(d.entity_id, 'ref_org:') OR starts_with(d.entity_id, 'ref_person:'))::TINYINT AS is_tier2
                            FROM entities_dedup d
                            JOIN entity_sort_keys k ON k.orig_idx = d.orig_idx
                        )
                        SELECT
                            pos,
                            entity_id,
                            canonical_name,
                            sort_key,
                            shard,
                            (row_number() OVER (PARTITION BY shard ORDER BY sort_key ASC, orig_idx ASC) - 1)::INTEGER AS pos_in_shard,
                            is_tier2
                        FROM hashed
                        """
                    )
                    con.execute("DROP TABLE entity_sort_keys")
                else:
                    con.execute(
                        """
                        CREATE TABLE entities AS
                        WITH hashed AS (
                            SELECT
                                (row_number() OVER (ORDER BY orig_idx ASC) - 1)::INTEGER AS pos,
                                orig_idx,
                                entity_id,
                                canonical_name,
                                canonical_name AS sort_key,
                                (list_reduce(
                                    list_transform(string_split(entity_id, ''), c -> ascii(c)::UBIGINT),
                                    (acc, b) -> (xor(acc, b) * 16777619::UBIGINT) & 4294967295::UBIGINT,
                                    2166136261::UBIGINT
                                ) & 8191)::USMALLINT AS shard,
                                (starts_with(entity_id, 'ref_org:') OR starts_with(entity_id, 'ref_person:'))::TINYINT AS is_tier2
                            FROM entities_dedup
                        )
                        SELECT
                            pos,
                            entity_id,
                            canonical_name,
                            sort_key,
                            shard,
                            (row_number() OVER (PARTITION BY shard ORDER BY sort_key ASC, orig_idx ASC) - 1)::INTEGER AS pos_in_shard,
                            is_tier2
                        FROM hashed
                        """
                    )
                con.execute("DROP TABLE entities_dedup")

                entity_count = int(con.execute("SELECT count(*) FROM entities").fetchone()[0])

                # 2. Load publishable projected_relationships and validate controllers fail-closed
                pr_sql, pr_params = _build_projected_relationships_sql(
                    clean_pr_paths, canonical_order=canonical_order
                )
                con.execute(pr_sql, pr_params)

                controllers: dict[str, dict[str, Any]] = {}
                if clean_duc is not None:
                    controllers = _parse_and_validate_controllers(con, clean_duc)

                # 3. Join endpoints, compute exact standing state bits, and assign dense seq
                lifetime_sql = _LIFETIME_POST_PATTERN.replace("'", "''")
                con.execute(
                    f"""
                    CREATE TABLE filed_edges AS
                    WITH joined AS (
                        SELECT
                            p._raw_seq,
                            s.pos AS s_pos,
                            o.pos AS o_pos,
                            p.relationship_type AS rel_type,
                            p.valid_from,
                            p.valid_through,
                            p.episode_count,
                            p.date_precision,
                            p.role_detail,
                            p.asserted_by,
                            (
                                (CASE WHEN p.is_current THEN {CURRENT} ELSE 0 END)
                                | (CASE
                                    WHEN p.assumed_open THEN {ASSUMED_OPEN}
                                    WHEN p.is_current
                                         AND p.valid_through IS NULL
                                         AND p.valid_from IS NOT NULL
                                         AND p.as_of IS NOT NULL
                                         AND p.asserted_by = 'congress:nominations'
                                         AND NOT regexp_matches(
                                             COALESCE(trim(p.role_detail, {_SQL_TRIM_WS}), ''),
                                             '{lifetime_sql}'
                                         )
                                         AND try_cast(substr(p.as_of, 1, 4) AS INTEGER) IS NOT NULL
                                         AND p.valid_from < (
                                             CASE
                                                 WHEN p.as_of >= printf(
                                                     '%04d-01-20',
                                                     CAST(substr(p.as_of, 1, 4) AS INTEGER)
                                                     - ((CAST(substr(p.as_of, 1, 4) AS INTEGER) - 1) % 4)
                                                 )
                                                 THEN printf(
                                                     '%04d-01-20',
                                                     CAST(substr(p.as_of, 1, 4) AS INTEGER)
                                                     - ((CAST(substr(p.as_of, 1, 4) AS INTEGER) - 1) % 4)
                                                 )
                                                 ELSE printf(
                                                     '%04d-01-20',
                                                     CAST(substr(p.as_of, 1, 4) AS INTEGER) - 4
                                                 )
                                             END
                                         )
                                    THEN {ASSUMED_OPEN}
                                    ELSE 0
                                END)
                                | (CASE WHEN p.conflict THEN {CONFLICT} ELSE 0 END)
                            )::UTINYINT AS state
                        FROM pub_rel_raw p
                        JOIN entities s ON s.entity_id = p.subject_entity_id
                        JOIN entities o ON o.entity_id = p.object_entity_id
                        WHERE p.relationship_type IS NOT NULL
                    )
                    SELECT
                        (row_number() OVER (ORDER BY _raw_seq ASC) - 1)::BIGINT AS seq,
                        s_pos,
                        o_pos,
                        rel_type,
                        state,
                        (state & 3)::UTINYINT AS standing,
                        valid_from,
                        valid_through,
                        episode_count,
                        date_precision,
                        role_detail,
                        asserted_by
                    FROM joined
                    """
                )
                con.execute("DROP TABLE pub_rel_raw")

                connection_count = int(con.execute("SELECT count(*) FROM filed_edges").fetchone()[0])
                if connection_count == 0 and not allow_empty:
                    raise SiteShardsError("None of the connections could be filed")

                # 4. Exact degrees, standing counts, Top-60 per (owner, direction, type, standing), and places
                con.execute(
                    """
                    CREATE TABLE entity_degrees AS
                    SELECT pos, count(*)::INTEGER AS degree
                    FROM (
                        SELECT s_pos AS pos FROM filed_edges
                        UNION ALL
                        SELECT o_pos AS pos FROM filed_edges
                    )
                    GROUP BY pos
                    """
                )
                connected_entity_count = int(
                    con.execute("SELECT count(*) FROM entity_degrees WHERE degree > 0").fetchone()[0]
                )

                con.execute(
                    """
                    CREATE VIEW directed_edges_v AS
                    SELECT
                        f.s_pos AS owner_pos,
                        f.o_pos AS other_pos,
                        0::UTINYINT AS dir_bit,
                        f.rel_type,
                        f.seq,
                        f.state,
                        f.standing,
                        et.sort_key AS other_sort_key
                    FROM filed_edges f
                    JOIN entities et ON et.pos = f.o_pos
                    UNION ALL
                    SELECT
                        f.o_pos AS owner_pos,
                        f.s_pos AS other_pos,
                        1::UTINYINT AS dir_bit,
                        f.rel_type,
                        f.seq,
                        f.state,
                        f.standing,
                        et.sort_key AS other_sort_key
                    FROM filed_edges f
                    JOIN entities et ON et.pos = f.s_pos
                    """
                )

                con.execute(
                    """
                    CREATE TABLE group_stats AS
                    SELECT
                        owner_pos,
                        dir_bit,
                        rel_type,
                        min(seq) AS group_first_seq,
                        count(*) FILTER (WHERE standing = 0)::INTEGER AS c0,
                        count(*) FILTER (WHERE standing = 1)::INTEGER AS c1,
                        count(*) FILTER (WHERE standing = 2)::INTEGER AS c2,
                        count(*) FILTER (WHERE standing = 3)::INTEGER AS c3
                    FROM directed_edges_v
                    GROUP BY owner_pos, dir_bit, rel_type
                    """
                )

                con.execute(
                    f"""
                    CREATE TABLE kept_directed AS
                    SELECT
                        d.owner_pos,
                        d.other_pos,
                        d.dir_bit,
                        d.rel_type,
                        d.seq,
                        d.state,
                        g.group_first_seq,
                        g.c0,
                        g.c1,
                        g.c2,
                        g.c3,
                        (row_number() OVER (
                            PARTITION BY d.owner_pos
                            ORDER BY d.dir_bit ASC, g.group_first_seq ASC, d.other_sort_key ASC, d.seq ASC
                        ) - 1)::INTEGER AS my_place
                    FROM (
                        SELECT *
                        FROM directed_edges_v
                        QUALIFY row_number() OVER (
                            PARTITION BY owner_pos, dir_bit, rel_type, standing
                            ORDER BY other_sort_key ASC, seq ASC
                        ) <= {MOST_CONNECTIONS_FILED}
                    ) d
                    JOIN group_stats g
                      ON g.owner_pos = d.owner_pos
                     AND g.dir_bit = d.dir_bit
                     AND g.rel_type = d.rel_type
                    """
                )
                con.execute("DROP TABLE group_stats")

                con.execute(
                    f"""
                    CREATE TABLE provided_places AS
                    SELECT k.seq, k.my_place AS other_place
                    FROM kept_directed k
                    JOIN entity_degrees ed_owner ON ed_owner.pos = k.owner_pos
                    JOIN entity_degrees ed_other ON ed_other.pos = k.other_pos
                    WHERE ed_other.degree <= {FEW_CONNECTIONS}
                      AND (ed_owner.degree > {FEW_CONNECTIONS} OR k.dir_bit = 0)
                    """
                )
                dup_places = int(
                    con.execute(
                        "SELECT count(*) - count(DISTINCT seq) FROM provided_places"
                    ).fetchone()[0]
                )
                if dup_places != 0:
                    raise SiteShardsError(
                        f"Internal integrity error: {dup_places} duplicate cross-file place providers"
                    )

                # 5. Stream all 8,192 entity-connections shards in lockstep + compress in thread pool
                shard_records: dict[str, tuple[int, str]] = {}
                max_workers = max(1, min(8, os.cpu_count() or 1))

                ent_cur = con.cursor()
                edge_cur = con.cursor()
                try:
                    ent_cur.execute(
                        """
                        SELECT
                            e.shard,
                            e.pos,
                            e.entity_id,
                            e.canonical_name,
                            COALESCE(d.degree, 0)::INTEGER AS degree
                        FROM entities e
                        LEFT JOIN entity_degrees d ON d.pos = e.pos
                        ORDER BY e.shard ASC, e.pos_in_shard ASC
                        """
                    )
                    edge_cur.execute(
                        f"""
                        SELECT
                            eo.shard AS owner_shard,
                            k.owner_pos,
                            k.dir_bit,
                            k.rel_type,
                            k.c0,
                            k.c1,
                            k.c2,
                            k.c3,
                            k.state,
                            et.entity_id AS other_id,
                            et.canonical_name AS other_name,
                            (et.pos_in_shard::BIGINT * {ENTITY_CONNECTION_FILES} + et.shard)::BIGINT AS other_address,
                            CASE
                                WHEN ed_o.degree <= {FEW_CONNECTIONS}
                                     AND (ed_t.degree > {FEW_CONNECTIONS} OR k.dir_bit = 1)
                                THEN COALESCE(pp.other_place, {NOTHING})
                                ELSE {NOTHING}
                            END AS resolved_place,
                            CASE
                                WHEN ed_o.degree <= {FEW_CONNECTIONS}
                                     AND (ed_t.degree > {FEW_CONNECTIONS} OR k.dir_bit = 1)
                                     AND pp.other_place IS NOT NULL
                                THEN NULL ELSE f.valid_from
                            END AS valid_from,
                            CASE
                                WHEN ed_o.degree <= {FEW_CONNECTIONS}
                                     AND (ed_t.degree > {FEW_CONNECTIONS} OR k.dir_bit = 1)
                                     AND pp.other_place IS NOT NULL
                                THEN NULL ELSE f.valid_through
                            END AS valid_through,
                            CASE
                                WHEN ed_o.degree <= {FEW_CONNECTIONS}
                                     AND (ed_t.degree > {FEW_CONNECTIONS} OR k.dir_bit = 1)
                                     AND pp.other_place IS NOT NULL
                                THEN NULL ELSE f.episode_count
                            END AS episode_count,
                            CASE
                                WHEN ed_o.degree <= {FEW_CONNECTIONS}
                                     AND (ed_t.degree > {FEW_CONNECTIONS} OR k.dir_bit = 1)
                                     AND pp.other_place IS NOT NULL
                                THEN NULL ELSE f.date_precision
                            END AS date_precision,
                            CASE
                                WHEN ed_o.degree <= {FEW_CONNECTIONS}
                                     AND (ed_t.degree > {FEW_CONNECTIONS} OR k.dir_bit = 1)
                                     AND pp.other_place IS NOT NULL
                                THEN NULL ELSE f.role_detail
                            END AS role_detail,
                            CASE
                                WHEN ed_o.degree <= {FEW_CONNECTIONS}
                                     AND (ed_t.degree > {FEW_CONNECTIONS} OR k.dir_bit = 1)
                                     AND pp.other_place IS NOT NULL
                                THEN NULL ELSE f.asserted_by
                            END AS asserted_by
                        FROM kept_directed k
                        JOIN entities eo ON eo.pos = k.owner_pos
                        JOIN entities et ON et.pos = k.other_pos
                        JOIN entity_degrees ed_o ON ed_o.pos = k.owner_pos
                        JOIN entity_degrees ed_t ON ed_t.pos = k.other_pos
                        LEFT JOIN provided_places pp ON pp.seq = k.seq
                        JOIN filed_edges f ON f.seq = k.seq
                        ORDER BY eo.shard ASC, eo.pos_in_shard ASC, k.my_place ASC
                        """
                    )

                    ent_buf: list[tuple[Any, ...]] = []
                    ent_pos_idx = 0
                    ent_eof = False
                    edge_buf: list[tuple[Any, ...]] = []
                    edge_pos_idx = 0
                    edge_eof = False

                    def _peek_ent() -> tuple[Any, ...] | None:
                        nonlocal ent_buf, ent_pos_idx, ent_eof
                        while ent_pos_idx >= len(ent_buf):
                            if ent_eof:
                                return None
                            ent_buf = ent_cur.fetchmany(_BATCH_SIZE)
                            ent_pos_idx = 0
                            if not ent_buf:
                                ent_eof = True
                                return None
                        return ent_buf[ent_pos_idx]

                    def _peek_edge() -> tuple[Any, ...] | None:
                        nonlocal edge_buf, edge_pos_idx, edge_eof
                        while edge_pos_idx >= len(edge_buf):
                            if edge_eof:
                                return None
                            edge_buf = edge_cur.fetchmany(_BATCH_SIZE)
                            edge_pos_idx = 0
                            if not edge_buf:
                                edge_eof = True
                                return None
                        return edge_buf[edge_pos_idx]

                    pending: set[Future[tuple[str, int, str]]] = set()
                    with ThreadPoolExecutor(max_workers=max_workers) as pool:
                        for shard_idx in range(ENTITY_CONNECTION_FILES):
                            shard_entities: list[tuple[int, str, str, int]] = []
                            while True:
                                row = _peek_ent()
                                if row is None or row[0] != shard_idx:
                                    break
                                ent_pos_idx += 1
                                shard_entities.append((row[1], row[2], row[3], row[4]))

                            shard_edges: list[tuple[Any, ...]] = []
                            while True:
                                erow = _peek_edge()
                                if erow is None or erow[0] != shard_idx:
                                    break
                                edge_pos_idx += 1
                                shard_edges.append(erow)

                            payload = _pack_single_connection_shard(
                                clean_release_id, shard_entities, shard_edges, controllers
                            )
                            rel_path = f"{entity_connection_file_at(shard_idx)}.json.gz"
                            pending.add(
                                pool.submit(
                                    _write_gzip_shard,
                                    stage_root,
                                    rel_path,
                                    payload,
                                    compresslevel=compresslevel,
                                )
                            )
                            if len(pending) >= _MAX_INFLIGHT_GZIP_WRITES:
                                _drain_futures(pending, shard_records)

                        _drain_futures(pending, shard_records, drain_all=True)
                finally:
                    ent_cur.close()
                    edge_cur.close()

                # Free edge tables before building entity-names shards to keep DuckDB memory low
                con.execute("DROP TABLE provided_places")
                con.execute("DROP TABLE kept_directed")
                con.execute("DROP VIEW directed_edges_v")
                con.execute("DROP TABLE filed_edges")

                # 6. Build entity-names/<prefix>.json.gz + entity-names/examples.json.gz
                con.execute(
                    "CREATE TABLE name_postings (prefix VARCHAR, pos INTEGER)"
                )
                names_cur = con.cursor()
                try:
                    names_cur.execute(
                        """
                        SELECT e.pos, e.canonical_name
                        FROM entities e
                        JOIN entity_degrees d ON d.pos = e.pos
                        WHERE d.degree > 0
                        """
                    )
                    while True:
                        batch = names_cur.fetchmany(_BATCH_SIZE)
                        if not batch:
                            break
                        prefixes_col: list[str] = []
                        pos_col: list[int] = []
                        for pos_val, cname in batch:
                            for pref in name_prefixes_of(cname):
                                prefixes_col.append(pref)
                                pos_col.append(pos_val)
                        if prefixes_col:
                            post_tbl = pa.table(
                                {
                                    "prefix": pa.array(prefixes_col, type=pa.string()),
                                    "pos": pa.array(pos_col, type=pa.int32()),
                                }
                            )
                            con.register("_np_batch", post_tbl)
                            con.execute("INSERT INTO name_postings SELECT * FROM _np_batch")
                            con.unregister("_np_batch")
                finally:
                    names_cur.close()

                with ThreadPoolExecutor(max_workers=max_workers) as pool:
                    pending = set()
                    ranked_names_cur = con.cursor()
                    try:
                        ranked_names_cur.execute(
                            f"""
                            SELECT prefix, entity_id, canonical_name, degree
                            FROM (
                                SELECT
                                    p.prefix,
                                    e.entity_id,
                                    e.canonical_name,
                                    e.sort_key,
                                    d.degree,
                                    row_number() OVER (
                                        PARTITION BY p.prefix
                                        ORDER BY d.degree DESC, e.is_tier2 ASC, e.entity_id ASC
                                    ) AS rnk
                                FROM name_postings p
                                JOIN entities e ON e.pos = p.pos
                                JOIN entity_degrees d ON d.pos = p.pos
                            )
                            WHERE rnk <= {MOST_NAMES_IN_A_FILE}
                            ORDER BY prefix ASC, sort_key ASC, entity_id ASC
                            """
                        )

                        cur_prefix: str | None = None
                        cur_ids: list[str] = []
                        cur_names: list[str] = []
                        cur_conns: list[int] = []

                        def _flush_name_shard() -> None:
                            nonlocal cur_prefix, cur_ids, cur_names, cur_conns
                            if cur_prefix is None:
                                return
                            rel_path = f"{NAMES_PREFIX}/{cur_prefix}.json.gz"
                            payload = {
                                "ids": cur_ids,
                                "names": cur_names,
                                "connections": cur_conns,
                            }
                            pending.add(
                                pool.submit(
                                    _write_gzip_shard,
                                    stage_root,
                                    rel_path,
                                    payload,
                                    compresslevel=compresslevel,
                                )
                            )
                            if len(pending) >= _MAX_INFLIGHT_GZIP_WRITES:
                                _drain_futures(pending, shard_records)
                            cur_prefix = None
                            cur_ids = []
                            cur_names = []
                            cur_conns = []

                        while True:
                            rows = ranked_names_cur.fetchmany(_BATCH_SIZE)
                            if not rows:
                                break
                            for pref, eid, cname, deg in rows:
                                if pref != cur_prefix:
                                    _flush_name_shard()
                                    cur_prefix = pref
                                cur_ids.append(eid)
                                cur_names.append(cname)
                                cur_conns.append(deg)
                        _flush_name_shard()
                    finally:
                        ranked_names_cur.close()

                    # Examples file: top 6 most-connected `org:` entities (degree DESC, id ASC)
                    example_rows = con.execute(
                        f"""
                        SELECT e.entity_id, e.canonical_name, d.degree
                        FROM entities e
                        JOIN entity_degrees d ON d.pos = e.pos
                        WHERE d.degree > 0 AND starts_with(e.entity_id, 'org:')
                        ORDER BY d.degree DESC, e.entity_id ASC
                        LIMIT {EXAMPLES_COUNT}
                        """
                    ).fetchall()
                    examples_payload = {
                        "ids": [r[0] for r in example_rows],
                        "names": [r[1] for r in example_rows],
                        "connections": [r[2] for r in example_rows],
                    }
                    pending.add(
                        pool.submit(
                            _write_gzip_shard,
                            stage_root,
                            f"{EXAMPLE_NAMES_FILE}.json.gz",
                            examples_payload,
                            compresslevel=compresslevel,
                        )
                    )
                    _drain_futures(pending, shard_records, drain_all=True)
            finally:
                con.close()

        # 7. Compute aggregate stats, write manifest.json, and atomically install output_dir
        conn_count_files = 0
        conn_bytes = 0
        largest_conn = 0
        name_count_files = 0
        name_bytes = 0
        largest_name = 0
        shards_json: dict[str, dict[str, Any]] = {}

        for rel_path in sorted(shard_records):
            size, digest = shard_records[rel_path]
            shards_json[rel_path] = {"bytes": size, "sha256": digest}
            if rel_path.startswith(f"{CONNECTIONS_PREFIX}/"):
                conn_count_files += 1
                conn_bytes += size
                if size > largest_conn:
                    largest_conn = size
            elif rel_path.startswith(f"{NAMES_PREFIX}/"):
                name_count_files += 1
                name_bytes += size
                if size > largest_name:
                    largest_name = size

        if conn_count_files != ENTITY_CONNECTION_FILES:
            raise SiteShardsError(
                f"Expected {ENTITY_CONNECTION_FILES} connection shards, emitted {conn_count_files}"
            )

        total_files = conn_count_files + name_count_files
        total_bytes = conn_bytes + name_bytes
        inventory_sha256 = _compute_inventory_sha256(shard_records)

        manifest_doc: dict[str, Any] = {
            "audience": "publishable",
            "compression": "gzip",
            "connectionBuckets": ENTITY_CONNECTION_FILES,
            "connectionCount": connection_count,
            "connectionShardCount": conn_count_files,
            "connectionsBytes": conn_bytes,
            "connectionsPrefix": CONNECTIONS_PREFIX,
            "connectedEntityCount": connected_entity_count,
            "controllerCount": len(controllers),
            "entityCount": entity_count,
            "examplesPath": f"{EXAMPLE_NAMES_FILE}.json.gz",
            "format": SITE_SHARDS_FORMAT,
            "gzipCompressLevel": compresslevel,
            "hashAlgorithm": SITE_SHARDS_HASH_ALGORITHM,
            "largestConnectionShardBytes": largest_conn,
            "largestNameShardBytes": largest_name,
            "nameShardCount": name_count_files,
            "namesBytes": name_bytes,
            "namesPrefix": NAMES_PREFIX,
            "releaseId": clean_release_id,
            "schemaVersion": SITE_SHARDS_SCHEMA_VERSION,
            "sha256": inventory_sha256,
            "shards": shards_json,
            "totalBytes": total_bytes,
            "totalFiles": total_files,
        }
        manifest_text = json.dumps(manifest_doc, ensure_ascii=False, separators=(",", ":"), sort_keys=True) + "\n"
        manifest_bytes_raw = manifest_text.encode("utf-8")
        manifest_sha256 = sha256(manifest_bytes_raw).hexdigest()
        manifest_bytes = len(manifest_bytes_raw)
        (stage_root / MANIFEST_FILENAME).write_bytes(manifest_bytes_raw)

        _atomic_install_dir(stage_root, clean_output)
    except BaseException:
        shutil.rmtree(stage_root, ignore_errors=True)
        raise

    summary: dict[str, Any] = {
        "schemaVersion": SITE_SHARDS_SCHEMA_VERSION,
        "audience": "publishable",
        "releaseId": clean_release_id,
        "format": SITE_SHARDS_FORMAT,
        "hashAlgorithm": SITE_SHARDS_HASH_ALGORITHM,
        "compression": "gzip",
        "gzipCompressLevel": compresslevel,
        "connectionsPrefix": CONNECTIONS_PREFIX,
        "namesPrefix": NAMES_PREFIX,
        "examplesPath": f"{EXAMPLE_NAMES_FILE}.json.gz",
        "connectionShardCount": conn_count_files,
        "nameShardCount": name_count_files,
        "totalFiles": total_files,
        "totalBytes": total_bytes,
        "connectionsBytes": conn_bytes,
        "namesBytes": name_bytes,
        "largestConnectionShardBytes": largest_conn,
        "largestNameShardBytes": largest_name,
        "entityCount": entity_count,
        "connectedEntityCount": connected_entity_count,
        "connectionCount": connection_count,
        "controllerCount": len(controllers),
        "sha256": inventory_sha256,
        "manifestSha256": manifest_sha256,
        "manifestBytes": manifest_bytes,
    }
    if clean_rel_prefix is not None:
        summary["relPrefix"] = clean_rel_prefix
    if clean_base is not None:
        summary["baseUrl"] = clean_base
    return summary


def export_site_shards(
    public_dir: Path | str,
    output_dir: Path | str | None = None,
    *,
    compresslevel: int = DEFAULT_GZIP_COMPRESSLEVEL,
    memory_limit: str | None = None,
    threads: int | None = None,
    temp_dir: Path | str | None = None,
    canonical_order: bool = True,
    allow_empty: bool = False,
) -> dict[str, Any]:
    """Export R2 entity site-shards from a local `publication.v2.json` public release directory.

    Reads `graphArtifacts.nodes`, `tables.projected_relationships.parts`, and optional
    `derivedTables.ultimate_controllers` strictly from verified local non-symlink paths under
    `public_dir`. Defaults `output_dir` to `<public_dir>/<prefix>/site-shards`.
    """
    if not isinstance(canonical_order, bool):
        raise SiteShardsError(f"canonical_order must be a bool, got {canonical_order!r}")
    if not isinstance(allow_empty, bool):
        raise SiteShardsError(f"allow_empty must be a bool, got {allow_empty!r}")
    clean_public = validate_local_path_no_symlinks(public_dir, label="public_dir", expect_dir=True)
    v2_path = _resolve_no_symlink_under(clean_public, "publication.v2.json", label="publication.v2.json")
    if not v2_path.is_file():
        raise FileNotFoundError(f"publication.v2.json not found in {clean_public}")

    manifest = json.loads(v2_path.read_text(encoding="utf-8"))
    if not isinstance(manifest, dict):
        raise SiteShardsError("publication.v2.json must be a JSON object")
    if manifest.get("schemaVersion") != "spicyentities.publication.v2":
        raise SiteShardsError(
            f"Unsupported publication schemaVersion: {manifest.get('schemaVersion')!r}"
        )
    privacy_audit = manifest.get("privacyAudit")
    if not isinstance(privacy_audit, dict) or privacy_audit.get("passed") is not True:
        raise SiteShardsError("Fail-closed privacy refusal: publication.v2.json privacyAudit.passed != true")

    release_id = manifest.get("releaseId")
    if not isinstance(release_id, str) or not release_id.strip():
        raise SiteShardsError("publication.v2.json missing releaseId")

    raw_prefix = manifest.get("prefix")
    rel_prefix = (
        validate_relative_path(raw_prefix, label="publication.v2.json.prefix")
        if isinstance(raw_prefix, str) and raw_prefix.strip()
        else None
    )
    raw_base_url = manifest.get("baseUrl")
    base_url = (
        _validate_base_url(raw_base_url, label="publication.v2.json.baseUrl")
        if isinstance(raw_base_url, str) and raw_base_url.strip()
        else None
    )

    graph_artifacts = manifest.get("graphArtifacts")
    if not isinstance(graph_artifacts, dict) or graph_artifacts.get("audience") != "publishable":
        raise SiteShardsError("publication.v2.json missing publishable graphArtifacts")
    nodes_pin = graph_artifacts.get("nodes")
    if not isinstance(nodes_pin, dict) or not isinstance(nodes_pin.get("path"), str):
        raise SiteShardsError("publication.v2.json missing graphArtifacts.nodes.path")
    nodes_path = _resolve_no_symlink_under(
        clean_public, nodes_pin["path"], label="graphArtifacts.nodes"
    )

    tables = manifest.get("tables")
    if not isinstance(tables, dict) or "projected_relationships" not in tables:
        raise SiteShardsError("publication.v2.json missing tables.projected_relationships")
    pr_entry = tables["projected_relationships"]
    if not isinstance(pr_entry, dict) or pr_entry.get("audience") != "publishable":
        raise SiteShardsError("Fail-closed privacy refusal: projected_relationships audience != 'publishable'")
    parts = pr_entry.get("parts")
    if not isinstance(parts, list) or not parts:
        raise SiteShardsError("publication.v2.json projected_relationships has empty parts[]")
    pr_paths: list[Path] = []
    for idx, part in enumerate(parts):
        if not isinstance(part, dict) or not isinstance(part.get("path"), str):
            raise SiteShardsError(f"projected_relationships.parts[{idx}] missing path")
        pr_paths.append(
            _resolve_no_symlink_under(
                clean_public, part["path"], label=f"projected_relationships.parts[{idx}]"
            )
        )

    duc_path: Path | None = None
    derived_tables = manifest.get("derivedTables")
    if isinstance(derived_tables, dict):
        if derived_tables.get("audience") != "publishable":
            raise SiteShardsError("Fail-closed privacy refusal: derivedTables audience != 'publishable'")
        uc_pin = derived_tables.get("ultimate_controllers")
        if isinstance(uc_pin, dict) and isinstance(uc_pin.get("path"), str):
            duc_path = _resolve_no_symlink_under(
                clean_public, uc_pin["path"], label="derivedTables.ultimate_controllers"
            )

    if output_dir is None:
        if rel_prefix is None:
            raise SiteShardsError("output_dir is required when publication.v2.json has no prefix")
        target_dir = _resolve_no_symlink_under(
            clean_public, f"{rel_prefix}/{SITE_SHARDS_DIRNAME}", label="site_shards output_dir"
        )
    else:
        target_dir = validate_local_path_no_symlinks(output_dir, label="output_dir", expect_dir=True)

    return export_site_shards_from_parquets(
        release_id=release_id.strip(),
        nodes_path=nodes_path,
        projected_relationships_paths=pr_paths,
        output_dir=target_dir,
        ultimate_controllers_path=duc_path,
        compresslevel=compresslevel,
        memory_limit=memory_limit,
        threads=threads,
        temp_dir=temp_dir,
        canonical_order=canonical_order,
        allow_empty=allow_empty,
        base_url=base_url,
        rel_prefix=rel_prefix,
    )


def build_site_shards_manifest_entry(
    release_id: str,
    summary: Mapping[str, Any],
    *,
    rel_prefix: str | None = None,
    base_url: str | None = None,
) -> dict[str, Any]:
    """Build the exact `siteShards` manifest block ready for embedding in `publication.v2.json`.

    Validates all required summary counts, SHA-256 digests, relative prefixes, and optional
    same-origin HTTPS URLs fail-closed with zero host filesystem paths.
    """
    if not isinstance(release_id, str) or not release_id.strip():
        raise SiteShardsError("release_id must be a non-empty string")
    clean_release_id = release_id.strip()

    if not isinstance(summary, Mapping):
        raise SiteShardsError("summary must be a mapping")
    summary_release_id = summary.get("releaseId")
    if summary_release_id is not None and str(summary_release_id).strip() != clean_release_id:
        raise SiteShardsError(
            f"release_id {clean_release_id!r} disagrees with summary.releaseId {summary_release_id!r}"
        )

    def _req_nonneg_int(key: str, *, min_val: int = 0) -> int:
        val = summary.get(key)
        if not isinstance(val, int) or isinstance(val, bool) or val < min_val:
            raise SiteShardsError(f"summary.{key} must be an integer >= {min_val}, got {val!r}")
        return val

    def _req_sha256(key: str) -> str:
        val = summary.get(key)
        if not isinstance(val, str) or HEX64_RE.fullmatch(val) is None:
            raise SiteShardsError(f"summary.{key} must be a 64-hex SHA-256 digest, got {val!r}")
        return val

    conn_shard_count = _req_nonneg_int("connectionShardCount", min_val=1)
    if conn_shard_count != ENTITY_CONNECTION_FILES:
        raise SiteShardsError(
            f"summary.connectionShardCount must be {ENTITY_CONNECTION_FILES}, got {conn_shard_count}"
        )
    name_shard_count = _req_nonneg_int("nameShardCount", min_val=1)
    total_files = _req_nonneg_int("totalFiles", min_val=2)
    if total_files != conn_shard_count + name_shard_count:
        raise SiteShardsError(
            f"summary.totalFiles ({total_files}) != connectionShardCount + nameShardCount ({conn_shard_count + name_shard_count})"
        )
    total_bytes = _req_nonneg_int("totalBytes", min_val=1)
    entity_count = _req_nonneg_int("entityCount", min_val=0)
    connection_count = _req_nonneg_int("connectionCount", min_val=0)
    inventory_sha256 = _req_sha256("sha256")
    manifest_sha256 = _req_sha256("manifestSha256")
    manifest_bytes = _req_nonneg_int("manifestBytes", min_val=1)

    conn_sub = validate_relative_path(
        summary.get("connectionsPrefix", CONNECTIONS_PREFIX), label="summary.connectionsPrefix"
    )
    names_sub = validate_relative_path(
        summary.get("namesPrefix", NAMES_PREFIX), label="summary.namesPrefix"
    )
    examples_sub = validate_relative_path(
        summary.get("examplesPath", f"{EXAMPLE_NAMES_FILE}.json.gz"), label="summary.examplesPath"
    )

    eff_rel_prefix_raw = rel_prefix if rel_prefix is not None else summary.get("relPrefix")
    if eff_rel_prefix_raw is not None:
        clean_rel_prefix = validate_relative_path(eff_rel_prefix_raw, label="rel_prefix")
        site_prefix = f"{clean_rel_prefix}/{SITE_SHARDS_DIRNAME}"
    else:
        site_prefix = SITE_SHARDS_DIRNAME

    eff_base_raw = base_url if base_url is not None else summary.get("baseUrl")
    clean_base = _validate_base_url(eff_base_raw, label="base_url") if eff_base_raw is not None else None
    site_base_url = f"{clean_base}/{site_prefix}" if clean_base is not None else None

    # `connectionsPrefix`, `namesPrefix`, `examplesPath`, and `manifestPath` stay strictly
    # relative to `baseUrl` (the release `site-shards` root) so callers such as
    # `spicydash/src/utils/entities/shardConfig.ts` join `${baseUrl}/${connectionsPrefix}/...`
    # with zero double-prefixing.
    manifest_pin: dict[str, Any] = {
        "path": MANIFEST_FILENAME,
        "sha256": manifest_sha256,
        "bytes": manifest_bytes,
    }
    if site_base_url is not None:
        manifest_pin["url"] = f"{site_base_url}/{MANIFEST_FILENAME}"

    entry: dict[str, Any] = {
        "audience": "publishable",
        "schemaVersion": SITE_SHARDS_SCHEMA_VERSION,
        "releaseId": clean_release_id,
        "format": str(summary.get("format", SITE_SHARDS_FORMAT)),
        "hashAlgorithm": str(summary.get("hashAlgorithm", SITE_SHARDS_HASH_ALGORITHM)),
        "compression": str(summary.get("compression", "gzip")),
        "prefix": site_prefix,
        "connectionsPrefix": conn_sub,
        "namesPrefix": names_sub,
        "examplesPath": examples_sub,
        "manifestPath": MANIFEST_FILENAME,
        "connectionBuckets": ENTITY_CONNECTION_FILES,
        "connectionShardCount": conn_shard_count,
        "nameShardCount": name_shard_count,
        "totalFiles": total_files,
        "totalBytes": total_bytes,
        "entityCount": entity_count,
        "connectionCount": connection_count,
        "sha256": inventory_sha256,
        "manifest": manifest_pin,
    }
    if site_base_url is not None:
        entry["baseUrl"] = site_base_url
        entry["connectionsUrl"] = f"{site_base_url}/{conn_sub}"
        entry["namesUrl"] = f"{site_base_url}/{names_sub}"
        entry["examplesUrl"] = f"{site_base_url}/{examples_sub}"
    return entry


__all__ = [
    "ASSUMED_OPEN",
    "CONFLICT",
    "CONNECTIONS_PREFIX",
    "CURRENT",
    "DEFAULT_GZIP_COMPRESSLEVEL",
    "ENTITY_CONNECTION_FILES",
    "ENTITY_ID_RE",
    "EXAMPLES_COUNT",
    "EXAMPLE_NAMES_FILE",
    "FEW_CONNECTIONS",
    "MANIFEST_FILENAME",
    "MOST_CONNECTIONS_FILED",
    "MOST_NAMES_IN_A_FILE",
    "NAMES_PREFIX",
    "NOTHING",
    "SITE_SHARDS_DIRNAME",
    "SITE_SHARDS_FORMAT",
    "SITE_SHARDS_HASH_ALGORITHM",
    "SITE_SHARDS_MANIFEST_R2_UPLOAD_HEADERS",
    "SITE_SHARDS_R2_UPLOAD_HEADERS",
    "SITE_SHARDS_SCHEMA_VERSION",
    "SiteShardsError",
    "address_of",
    "build_site_shards_manifest_entry",
    "clean_role_detail",
    "connection_detail",
    "entity_connection_file_at",
    "entity_connection_file_of",
    "export_site_shards",
    "export_site_shards_from_parquets",
    "gzip_json_bytes",
    "hash_text",
    "is_tier2_reference_id",
    "is_valid_entity_id",
    "may_have_ended",
    "name_files_of",
    "name_prefixes_of",
    "normalize_display_name",
    "presidential_term_start",
    "shard_of",
    "trimmed_text",
    "validate_local_path_no_symlinks",
    "validate_relative_path",
    "words_of",
]
