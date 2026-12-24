"""Statutory-agent & commercial mail-drop stoplist and dynamic high-fanout brake.

Aligned with USPS street canonicalization in ``enclave_core/address_classifier.py``
(``_STREET_SUFFIX_MAP``, ``_DIRECTIONAL_MAP``, ``_OCCUPANCY_MAP``, ``_PO_BOX_RE``,
``_TRAILING_OCCUPANCY_RE``) so building-level addresses normalize identically
across the Spicy stack.

Hard non-merge / non-blocking rule (``Bingham`` arXiv:2609.26171v1 +
``Block Purging`` OpenAlex:W3014295153):
- Any address matching ``SEED_STATUTORY_AGENT_ADDRESSES``, any ``PO_BOX`` /
  ``PMB`` / ``CMRA`` mail-drop, OR any ``(normalized_building_address, state)``
  shared by ``> FANOUT_THRESHOLD`` (20) distinct ``state_charter_id``s is
  flagged ``is_statutory_agent_address = True`` and FORBIDDEN as a blocking
  key, merge feature, or relationship edge.
- Any registered agent matching ``SEED_STATUTORY_AGENT_NAMES`` OR shared by
  ``> FANOUT_THRESHOLD`` (20) distinct ``state_charter_id``s is flagged
  ``is_statutory_agent_name = True`` and FORBIDDEN as a blocking/merge/edge key.

Exports read-only ``StoplistLookup`` plus Parquet writer/loader conforming to
``state_statutory_agent_stoplist.parquet`` so Stream 4B can consume mined
stoplists cleanly via ``ConnectorContext.input_pins``.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

FANOUT_THRESHOLD = 20

STOPLIST_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("entry_kind", pa.string(), nullable=False),
        pa.field("normalized_key", pa.string(), nullable=False),
        pa.field("distinct_charter_count", pa.int64(), nullable=False),
        pa.field("jurisdictions", pa.string(), nullable=False),
        pa.field("source_basis", pa.string(), nullable=False),
    ]
)

VALID_ENTRY_KINDS: frozenset[str] = frozenset({"agent_name", "address"})
VALID_SOURCE_BASES: frozenset[str] = frozenset(
    {"seed_known_ra", "dynamic_fanout_gt_20", "both", "mail_drop_pobox"}
)

# ---------------------------------------------------------------------------
# USPS Canonicalization Tables (1:1 parity with enclave_core/address_classifier.py)
# ---------------------------------------------------------------------------

_STREET_SUFFIX_MAP: Mapping[str, str] = {
    "ALLEY": "ALY",
    "AVENUE": "AVE",
    "AV": "AVE",
    "BOULEVARD": "BLVD",
    "BUILDING": "BLDG",
    "BYPASS": "BYP",
    "CAUSEWAY": "CSWY",
    "CENTER": "CTR",
    "CENTRE": "CTR",
    "CIRCLE": "CIR",
    "COURT": "CT",
    "COVE": "CV",
    "CREEK": "CRK",
    "CROSSING": "XING",
    "DRIVE": "DR",
    "ESTATE": "EST",
    "EXPRESSWAY": "EXPY",
    "EXTENSION": "EXT",
    "FREEWAY": "FWY",
    "GARDEN": "GDN",
    "GARDENS": "GDNS",
    "GATEWAY": "GTWY",
    "GLEN": "GLN",
    "GREEN": "GRN",
    "GROVE": "GRV",
    "HARBOR": "HBR",
    "HEIGHTS": "HTS",
    "HIGHWAY": "HWY",
    "HILL": "HL",
    "HILLS": "HLS",
    "HOLLOW": "HOLW",
    "JUNCTION": "JCT",
    "KNOLL": "KNL",
    "LAKE": "LK",
    "LANDING": "LNDG",
    "LANE": "LN",
    "LOOP": "LOOP",
    "MANOR": "MNR",
    "MEADOW": "MDW",
    "MEADOWS": "MDWS",
    "MOUNT": "MT",
    "MOUNTAIN": "MTN",
    "PARK": "PARK",
    "PARKWAY": "PKWY",
    "PASS": "PASS",
    "PATH": "PATH",
    "PIKE": "PIKE",
    "PLACE": "PL",
    "PLAZA": "PLZ",
    "POINT": "PT",
    "PORT": "PRT",
    "RIDGE": "RDG",
    "ROAD": "RD",
    "ROUTE": "RTE",
    "ROW": "ROW",
    "RUN": "RUN",
    "SHORE": "SHR",
    "SPRING": "SPG",
    "SPRINGS": "SPGS",
    "SQUARE": "SQ",
    "STATION": "STA",
    "STREET": "ST",
    "STR": "ST",
    "SUMMIT": "SMT",
    "TERRACE": "TER",
    "TERR": "TER",
    "TRACE": "TRCE",
    "TRACK": "TRAK",
    "TRAIL": "TRL",
    "TURNPIKE": "TPKE",
    "VALLEY": "VLY",
    "VIEW": "VW",
    "VILLAGE": "VLG",
    "VISTA": "VIS",
    "WALK": "WALK",
    "WAY": "WAY",
}
_CANON_STREET_SUFFIXES: frozenset[str] = frozenset(_STREET_SUFFIX_MAP.values())
_ALL_STREET_SUFFIX_TOKENS: frozenset[str] = (
    frozenset(_STREET_SUFFIX_MAP) | _CANON_STREET_SUFFIXES
)

_DIRECTIONAL_MAP: Mapping[str, str] = {
    "NORTH": "N",
    "SOUTH": "S",
    "EAST": "E",
    "WEST": "W",
    "NORTHEAST": "NE",
    "NORTHWEST": "NW",
    "SOUTHEAST": "SE",
    "SOUTHWEST": "SW",
}
_CARDINAL_DIRECTIONS: frozenset[str] = frozenset(_DIRECTIONAL_MAP.values())

_OCCUPANCY_MAP: Mapping[str, str] = {
    "SUITE": "STE",
    "SUITES": "STE",
    "STE": "STE",
    "FLOOR": "FL",
    "FLR": "FL",
    "FL": "FL",
    "OFFICE": "OFC",
    "OFC": "OFC",
    "ROOM": "RM",
    "RM": "RM",
    "DEPARTMENT": "DEPT",
    "DEPT": "DEPT",
    "BUILDING": "BLDG",
    "BLDG": "BLDG",
    "APARTMENT": "APT",
    "APT": "APT",
    "UNIT": "UNIT",
    "CONDO": "CONDO",
    "CONDOMINIUM": "CONDO",
    "PENTHOUSE": "PH",
    "PH": "PH",
    "LOT": "LOT",
    "TRAILER": "TRLR",
    "TRLR": "TRLR",
    "SPACE": "SPC",
    "SPC": "SPC",
    "NUMBER": "#",
    "NO": "#",
    "#": "#",
}

#: Anchored PO Box / PMB / CMRA pattern (preserves residential streets like "45 BOX ELDER RD").
_PO_BOX_RE = re.compile(
    r"(?:^|\b)(?:P\.?\s*O\.?\s*BOX|PO\s*BOX|POST\s+OFFICE\s+BOX|P\.?\s*O\.?\s*B\.?\s+\d|"
    r"PMB\b|PRIVATE\s+MAIL\s*BOX|CMRA\b|COMMERCIAL\s+MAIL\s+RECEIVING|"
    r"LOCK\s*BOX|DRAWER\s+#?[A-Z0-9]|MAIL\s*STOP\s+#?[A-Z0-9]|"
    r"PSC\s+\d+|APO\b|FPO\b|DPO\b|GENERAL\s+DELIVERY)(?:\b|$)|^\s*BOX\s+#?[0-9][A-Z0-9-]*\b",
    re.IGNORECASE,
)

_EMBEDDED_PO_BOX_RE = re.compile(
    r"(?:^|\b)(?:P\.?\s*O\.?\s*BOX|PO\s*BOX|BOX[\s.#-]*[0-9]|PMB[\s.#-]*[A-Z0-9]|CMRA\b)",
    re.IGNORECASE,
)

_TRAILING_OCCUPANCY_RE = re.compile(
    r"(?:,\s*|\s+)(?:"
    r"(?P<kw>STE|SUITES?|FLR?|FLOOR|OFC|OFFICE|RM|ROOM|DEPT|DEPARTMENT|"
    r"BLDG|BUILDING|APT|APARTMENT|UNIT|CONDO(?:MINIUM)?|PH|LOT|TRLR|TRAILER|SPC|SPACE|"
    r"NUMBER|NO|MS|MAIL\s*STOP)\b\.?\s*#?\s*(?P<oid>[A-Z0-9-]+)\.?|"
    r"PENTHOUSE(?:\s+#?[A-Z0-9-]+)?\b\.?|"
    r"\d+(?:ST|ND|RD|TH)\s+FL(?:OOR|\.)?(?:\b|$)|"
    r"#\s*[A-Z0-9-]+\.?"
    r")\s*$",
    re.IGNORECASE,
)

_LEADING_SPELLED_TOWER_RE = re.compile(
    r"^(?:ONE|TWO|THREE|FOUR|FIVE)\s+[A-Z0-9\s-]+\b"
    r"(?:PLAZA|TOWER|TOWERS|CENTER|CENTRE|SQUARE|EXCHANGE|FINANCIAL|LIBERTY|WORLD\s+TRADE|"
    r"CORPORATE|COMMERCE)\b|"
    r"^(?:ONE|TWO|THREE)\s+[A-Z]+\s+[A-Z]+\s+(?:PLACE|PL)\b",
    re.IGNORECASE,
)

_PLACEHOLDER_RE = re.compile(
    r"^(?:INFO(?:RMATION)?\s+REQUESTED|BEST\s+EFFORTS?|UNKNOWN|UNAVAILABLE|NOT\s+PROVIDED|"
    r"NONE|N/?A|REFUSED|REDACTED|ON\s+FILE|WITHHELD|NO\s+ADDRESS|ADDRESS\s+UNKNOWN|"
    r"PRIVATE|MISSING|TBD|XXX+|0+|[-./\s]+)$",
    re.IGNORECASE,
)

_LEGAL_SUFFIX_TOKENS: frozenset[str] = frozenset(
    {
        "INC",
        "INCORPORATED",
        "LLC",
        "PLLC",
        "LLP",
        "LP",
        "CORP",
        "CORPORATION",
        "CO",
        "COMPANY",
        "LTD",
        "LIMITED",
        "PC",
        "PA",
        "SC",
        "PLC",
        "NA",
    }
)

_US_STATES: frozenset[str] = frozenset(
    {
        "AL",
        "AK",
        "AZ",
        "AR",
        "CA",
        "CO",
        "CT",
        "DE",
        "FL",
        "GA",
        "HI",
        "ID",
        "IL",
        "IN",
        "IA",
        "KS",
        "KY",
        "LA",
        "ME",
        "MD",
        "MA",
        "MI",
        "MN",
        "MS",
        "MO",
        "MT",
        "NE",
        "NV",
        "NH",
        "NJ",
        "NM",
        "NY",
        "NC",
        "ND",
        "OH",
        "OK",
        "OR",
        "PA",
        "RI",
        "SC",
        "SD",
        "TN",
        "TX",
        "UT",
        "VT",
        "VA",
        "WA",
        "WV",
        "WI",
        "WY",
        "DC",
        "PR",
        "VI",
        "GU",
        "AS",
        "MP",
    }
)

_WS_RE = re.compile(r"\s+")
_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")

# ---------------------------------------------------------------------------
# Deterministic Seed Commercial Registered-Agent Names & Building Addresses
# ---------------------------------------------------------------------------

SEED_STATUTORY_AGENT_NAMES: frozenset[str] = frozenset(
    {
        "CT CORPORATION SYSTEM",
        "C T CORPORATION",
        "CT CORP",
        "CORPORATION SERVICE COMPANY",
        "CSC LAWYERS INCORPORATING",
        "CSC GLOBAL",
        "REGISTERED AGENTS INC",
        "A REGISTERED AGENT",
        "NORTHWEST REGISTERED AGENT",
        "INCORP SERVICES",
        "COGENCY GLOBAL",
        "COGENCY",
        "HARVARD BUSINESS SERVICES",
        "LEGALZOOM",
        "UNITED AGENT GROUP",
        "NATIONAL REGISTERED AGENTS",
        "NRAI",
        "PRENTICE HALL CORPORATION SYSTEM",
        "PARACORP",
        "PARASEC",
        "CAPITOL CORPORATE SERVICES",
        "AGENTS AND CORPORATIONS",
        "BUSINESS FILINGS INCORPORATED",
        "CORPORATE CREATIONS",
        "WOLTERS KLUWER",
        "VCORP SERVICES",
        "ROCKET LAWYER",
        "ZENBUSINESS",
        "INCFILE",
        "BIZEE",
        "REPUBLIC REGISTERED AGENT",
        "DELAWARE REGISTRY",
        "DELAWARE INCORPORATORS",
        "USA CORPORATE SERVICES",
        "AMERICAN INCORPORATORS",
        "RESIDENT AGENTS INC",
        "UNIVERSAL REGISTERED AGENTS",
        "GKL CORPORATE SEARCH",
        "UNITED CORPORATE SERVICES",
        "CORP2000",
        "REGISTERED AGENT SOLUTIONS",
        "RASI",
        "INTERTRUST",
        "TMF GROUP",
        "TRIDENT CORPORATE SERVICES",
        "VANGUARD CORPORATE SERVICES",
        "ANDERSON REGISTERED AGENTS",
        "WYOMING REGISTERED AGENT",
        "SECRETARY OF STATE",
    }
)

# Normalized USPS building keys: "<NORM_BUILDING_STREET> | <NORM_CITY> | <ST>" (no suite/unit).
SEED_STATUTORY_AGENT_ADDRESSES: frozenset[str] = frozenset(
    {
        "1209 ORANGE ST | WILMINGTON | DE",
        "251 LITTLE FALLS DR | WILMINGTON | DE",
        "160 GREENTREE DR | DOVER | DE",
        "8 THE GREEN | DOVER | DE",
        "1201 N MARKET ST | WILMINGTON | DE",
        "108 W 13TH ST | WILMINGTON | DE",
        "919 N MARKET ST | WILMINGTON | DE",
        "16192 COASTAL HWY | LEWES | DE",
        "850 NEW BURTON RD | DOVER | DE",
        "1000 N WEST ST | WILMINGTON | DE",
        "30 N GOULD ST | SHERIDAN | WY",
        "1309 COFFEEN AVE | SHERIDAN | WY",
        "1712 PIONEER AVE | CHEYENNE | WY",
        "28 LIBERTY ST | NEW YORK | NY",
        "80 STATE ST | ALBANY | NY",
        "99 WASHINGTON AVE | ALBANY | NY",
        "1999 BRYAN ST | DALLAS | TX",
        "211 E 7TH ST | AUSTIN | TX",
        "1201 HAYS ST | TALLAHASSEE | FL",
        "1200 S PINE ISLAND RD | PLANTATION | FL",
        "67 BURNSIDE AVE | EAST HARTFORD | CT",
        "225 ASYLUM ST | HARTFORD | CT",
        "330 N BRAND BLVD | GLENDALE | CA",
        "2710 GATEWAY OAKS DR | SACRAMENTO | CA",
        "780 COMMERCIAL ST SE | SALEM | OR",
        "7700 E ARAPAHOE RD | CENTENNIAL | CO",
        "1900 W LITTLETON BLVD | LITTLETON | CO",
    }
)


def _clean_text(raw: str | None) -> str:
    if raw is None:
        return ""
    s = _WS_RE.sub(" ", _CTRL_RE.sub(" ", str(raw).replace("\xa0", " "))).strip()
    while len(s) >= 2 and s[0] == '"' and s[-1] == '"':
        s = s[1:-1].strip()
    return "" if s == '"' else s


def normalize_state_code(raw: str | None) -> str | None:
    """Normalize a 2-letter US state/territory code (strips ``US-`` prefix, dots, whitespace)."""
    cleaned = _clean_text(raw)
    if not cleaned:
        return None
    norm = re.sub(r"[.\s]+", "", cleaned.upper())
    if norm.startswith("US-") and len(norm) == 5:
        norm = norm[3:]
    return norm if norm in _US_STATES else None


def is_mail_drop_or_po_box(raw: str | None) -> bool:
    """Return True iff ``raw`` carries an anchored PO Box, PMB, CMRA, or mail-drop cue."""
    cleaned = _clean_text(raw)
    if not cleaned:
        return False
    u = _WS_RE.sub(" ", cleaned.upper()).strip()
    return bool(_PO_BOX_RE.search(u) or _EMBEDDED_PO_BOX_RE.search(u))


def normalize_building_street(
    street1: str | None, street2: str | None = None
) -> tuple[str | None, bool]:
    """Canonicalize a street address to a USPS building key (stripping suite/floor/unit) and flag mail-drops.

    Aligned with ``enclave_core.address_classifier._normalize_building_street_fast``.
    Returns ``(canonical_building_street, is_mail_drop_or_po_box)``.
    """
    s1 = _clean_text(street1)
    s2 = _clean_text(street2)
    if not s1 or _PLACEHOLDER_RE.fullmatch(s1):
        return None, False
    s2_clean = s2 if s2 and not _PLACEHOLDER_RE.fullmatch(s2) else ""
    if s2_clean and _WS_RE.sub(" ", s2_clean.upper()) == _WS_RE.sub(" ", s1.upper()):
        s2_clean = ""
    combined = f"{s1} {s2_clean}".strip() if s2_clean else s1
    u = _WS_RE.sub(" ", combined.upper()).strip()

    if _PO_BOX_RE.search(u) or _EMBEDDED_PO_BOX_RE.search(u):
        m_num = re.search(r"(?:BOX|PMB|CMRA|DRAWER|LOCKBOX|PSC)\s*#?\s*([A-Z0-9-]+)", u)
        box_num = m_num.group(1) if m_num else re.sub(r"[^A-Z0-9]+", " ", u).strip()
        return f"PO BOX {box_num}".strip(), True

    # Strip trailing occupancy tokens safely without eating street names like "100 BUILDING RD".
    while True:
        m_occ = _TRAILING_OCCUPANCY_RE.search(u)
        if not m_occ:
            break
        prefix = u[: m_occ.start()].strip(" ,;")
        oid = (m_occ.group("oid") or "").upper().rstrip(".")
        if len(prefix.split()) < 2 or oid in _ALL_STREET_SUFFIX_TOKENS:
            break
        if prefix == u:
            break
        u = prefix

    u = re.sub(r"\b([NS])\.([EW])\.?", r"\1\2", u)
    u = re.sub(r"\.(?=\s|$|,)", "", u)
    tokens = re.sub(r"[^A-Z0-9 ]", " ", u).split()
    if not tokens:
        return None, False

    joined = " ".join(tokens)
    addr_num = tokens[0]
    if not (
        re.search(r"\d", addr_num)
        or _LEADING_SPELLED_TOWER_RE.match(joined)
        or (addr_num in ("ONE", "TWO", "THREE", "FOUR", "FIVE") and len(tokens) >= 2)
    ):
        return None, False
    rest = tokens[1:]
    if not rest:
        return None, False

    post_dir = ""
    if len(rest) >= 2 and (
        rest[-1] in _DIRECTIONAL_MAP or rest[-1] in _CARDINAL_DIRECTIONS
    ):
        post_dir = _DIRECTIONAL_MAP.get(rest[-1], rest[-1])
        rest = rest[:-1]

    post_type = ""
    # Preserve landmark "8 THE GREEN" (do not rewrite "THE GREEN" to "THE GRN" when preceded by "THE").
    if (
        len(rest) >= 2
        and rest[-1] in _STREET_SUFFIX_MAP
        and not (rest[-1] == "GREEN" and rest[-2] == "THE")
    ):
        post_type = _STREET_SUFFIX_MAP[rest[-1]]
        rest = rest[:-1]
    elif len(rest) >= 2 and rest[-1] in _CANON_STREET_SUFFIXES:
        post_type = rest[-1]
        rest = rest[:-1]

    pre_dir = ""
    if len(rest) >= 2 and (
        rest[0] in _DIRECTIONAL_MAP or rest[0] in _CARDINAL_DIRECTIONS
    ):
        pre_dir = _DIRECTIONAL_MAP.get(rest[0], rest[0])
        rest = rest[1:]

    pre_type = ""
    if len(rest) >= 2 and rest[0] in (
        "HIGHWAY",
        "HWY",
        "ROUTE",
        "RTE",
        "AVENUE",
        "AVE",
    ):
        pre_type = _STREET_SUFFIX_MAP.get(rest[0], rest[0])
        rest = rest[1:]

    building_tokens = [
        t
        for t in (addr_num, pre_dir, pre_type, " ".join(rest), post_type, post_dir)
        if t
    ]
    result = " ".join(building_tokens).strip()
    if not result or not re.search(r"[A-Z]", result):
        return None, False
    return result, False


def normalize_building_address_key(
    street1: str | None,
    city: str | None = None,
    state: str | None = None,
    *,
    street2: str | None = None,
) -> tuple[str | None, bool]:
    """Return canonical ``('<NORM_BUILDING_STREET> | <NORM_CITY> | <ST>', is_mail_drop_or_po_box)``.

    Also accepts an already-formatted ``'STREET | CITY | ST'`` string in ``street1``
    when ``city`` and ``state`` are omitted.
    """
    raw1 = _clean_text(street1)
    if not raw1:
        return None, False
    if city is None and state is None and "|" in raw1:
        parts = [p.strip() for p in raw1.split("|")]
        if len(parts) == 3:
            street1, city, state = parts[0], parts[1], parts[2]
        elif len(parts) == 2:
            street1, state = parts[0], parts[1]

    street_canon, is_mail_drop = normalize_building_street(street1, street2)
    if not street_canon:
        return None, is_mail_drop

    norm_city = _WS_RE.sub(
        " ", re.sub(r"[^A-Z0-9 ]+", " ", _clean_text(city).upper())
    ).strip()
    norm_state = normalize_state_code(state) or ""
    if norm_city and norm_state:
        return f"{street_canon} | {norm_city} | {norm_state}", is_mail_drop
    if norm_state:
        return f"{street_canon} | {norm_state}", is_mail_drop
    return street_canon, is_mail_drop


def normalize_agent_name(raw: str | None, *, strip_legal_suffixes: bool = False) -> str:
    """Normalize a registered-agent name deterministically (collapsing dotted initialisms like ``C.T.`` -> ``CT``)."""
    cleaned = _clean_text(raw)
    if not cleaned:
        return ""
    # Collapse single-letter dotted initialisms (e.g. "C.T." -> "CT") without mangling domain extensions like "LegalZoom.com".
    collapsed = re.sub(
        r"\b(?:[A-Za-z]\.){2,}", lambda m: m.group(0).replace(".", ""), cleaned.upper()
    )
    norm = _WS_RE.sub(" ", re.sub(r"[^A-Z0-9 ]+", " ", collapsed)).strip()
    if not norm:
        return ""
    if not strip_legal_suffixes:
        return norm
    tokens = norm.split()
    while len(tokens) > 1 and tokens[-1] in _LEGAL_SUFFIX_TOKENS:
        tokens.pop()
    return " ".join(tokens)


def _build_seed_name_index() -> tuple[frozenset[str], tuple[re.Pattern[str], ...]]:
    exact: set[str] = set()
    patterns: list[re.Pattern[str]] = []
    for seed in sorted(SEED_STATUTORY_AGENT_NAMES):
        full = normalize_agent_name(seed, strip_legal_suffixes=False)
        stripped = normalize_agent_name(seed, strip_legal_suffixes=True)
        for form in (full, stripped):
            if form:
                exact.add(form)
        # Match multi-word or distinctive brand names as word-boundary substrings
        # (e.g. "CT CORPORATION SYSTEM OF CONNECTICUT" or "NORTHWEST REGISTERED AGENT SERVICE INC").
        if stripped and (len(stripped.split()) >= 2 or len(stripped) >= 6):
            patterns.append(re.compile(rf"(?:^|\b){re.escape(stripped)}(?:\b|$)"))
    return frozenset(exact), tuple(patterns)


_SEED_AGENT_EXACT, _SEED_AGENT_SUBSTRING_PATTERNS = _build_seed_name_index()


def matches_seed_agent_name(raw: str | None) -> bool:
    """Return True iff ``raw`` matches a deterministic commercial registered-agent brand."""
    full = normalize_agent_name(raw, strip_legal_suffixes=False)
    if not full:
        return False
    stripped = normalize_agent_name(raw, strip_legal_suffixes=True)
    if full in _SEED_AGENT_EXACT or stripped in _SEED_AGENT_EXACT:
        return True
    return any(
        pat.search(full) or pat.search(stripped)
        for pat in _SEED_AGENT_SUBSTRING_PATTERNS
    )


def matches_seed_agent_address(
    street1: str | None = None,
    city: str | None = None,
    state: str | None = None,
    *,
    street2: str | None = None,
    normalized_key: str | None = None,
) -> bool:
    """Return True iff the address matches a known commercial RA hub OR any PO_BOX / PMB / CMRA."""
    if normalized_key is not None:
        key = _WS_RE.sub(" ", _clean_text(normalized_key).upper()).strip()
        if not key:
            return False
        if is_mail_drop_or_po_box(key):
            return True
        if key in SEED_STATUTORY_AGENT_ADDRESSES:
            return True
        re_norm, is_drop = normalize_building_address_key(key)
        return bool(is_drop or (re_norm and re_norm in SEED_STATUTORY_AGENT_ADDRESSES))

    key, is_drop = normalize_building_address_key(street1, city, state, street2=street2)
    return bool(is_drop or (key and key in SEED_STATUTORY_AGENT_ADDRESSES))


# ---------------------------------------------------------------------------
# Read-Only Consumer Lookup (Shared Contract with Stream 4B ER Cascade)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class StoplistEntry:
    """Single stoplist record matching ``state_statutory_agent_stoplist.parquet``."""

    entry_kind: str
    normalized_key: str
    distinct_charter_count: int
    jurisdictions: tuple[str, ...]
    source_basis: str


@dataclass(frozen=True, slots=True)
class StoplistLookup:
    """Read-only lookup combining deterministic seeds + dynamically mined ``>20``-fanout keys."""

    dynamic_agent_names: frozenset[str] = field(default_factory=frozenset)
    dynamic_addresses: frozenset[str] = field(default_factory=frozenset)
    entries: tuple[StoplistEntry, ...] = field(default_factory=tuple)
    fanout_threshold: int = FANOUT_THRESHOLD

    @classmethod
    def default_seed_only(cls) -> StoplistLookup:
        """Return a lookup populated strictly with deterministic seed names and addresses."""
        seed_entries: list[StoplistEntry] = []
        for name in sorted(SEED_STATUTORY_AGENT_NAMES):
            seed_entries.append(
                StoplistEntry(
                    entry_kind="agent_name",
                    normalized_key=normalize_agent_name(name),
                    distinct_charter_count=0,
                    jurisdictions=(),
                    source_basis="seed_known_ra",
                )
            )
        for addr in sorted(SEED_STATUTORY_AGENT_ADDRESSES):
            seed_entries.append(
                StoplistEntry(
                    entry_kind="address",
                    normalized_key=addr,
                    distinct_charter_count=0,
                    jurisdictions=(),
                    source_basis="seed_known_ra",
                )
            )
        return cls(entries=tuple(seed_entries))

    def is_statutory_agent_name(self, raw_name: str | None) -> bool:
        """Return True iff ``raw_name`` is a seed or dynamically mined statutory registered agent."""
        if not raw_name:
            return False
        if matches_seed_agent_name(raw_name):
            return True
        full = normalize_agent_name(raw_name, strip_legal_suffixes=False)
        stripped = normalize_agent_name(raw_name, strip_legal_suffixes=True)
        return full in self.dynamic_agent_names or stripped in self.dynamic_agent_names

    def is_statutory_agent_address(
        self,
        street1: str | None = None,
        city: str | None = None,
        state: str | None = None,
        *,
        street2: str | None = None,
        normalized_key: str | None = None,
    ) -> bool:
        """Return True iff address is a seed RA hub, PO_BOX/PMB/CMRA mail-drop, or dynamic >20-fanout building."""
        if matches_seed_agent_address(
            street1, city, state, street2=street2, normalized_key=normalized_key
        ):
            return True
        if normalized_key is not None:
            key = _WS_RE.sub(" ", _clean_text(normalized_key).upper()).strip()
            if key in self.dynamic_addresses:
                return True
            re_norm, is_drop = normalize_building_address_key(key)
            return bool(is_drop or (re_norm and re_norm in self.dynamic_addresses))
        key, is_drop = normalize_building_address_key(
            street1, city, state, street2=street2
        )
        return bool(is_drop or (key and key in self.dynamic_addresses))

    def is_forbidden_blocking_key(self, kind: str, value: str | None) -> bool:
        """Return True iff ``(kind, value)`` is forbidden as a blocking/merge/edge key."""
        if not value:
            return True
        if kind == "agent_name":
            return self.is_statutory_agent_name(value)
        if kind == "address":
            return self.is_statutory_agent_address(normalized_key=value)
        raise ValueError(
            f"Unsupported stoplist kind {kind!r}; expected 'agent_name' or 'address'"
        )

    def is_forbidden_merge_basis(
        self,
        *,
        shared_agent_name: str | None = None,
        shared_address_key: str | None = None,
        shared_street: str | None = None,
        shared_city: str | None = None,
        shared_state: str | None = None,
    ) -> bool:
        """Return True if a proposed merge relies on a stoplisted registered agent or mail-drop/RA address."""
        if shared_agent_name and self.is_statutory_agent_name(shared_agent_name):
            return True
        if shared_address_key and self.is_statutory_agent_address(
            normalized_key=shared_address_key
        ):
            return True
        if shared_street and self.is_statutory_agent_address(
            shared_street, shared_city, shared_state
        ):
            return True
        return False

    def merge_with(self, other: StoplistLookup) -> StoplistLookup:
        """Combine two read-only stoplists deterministically (preserving highest charter counts)."""
        by_key: dict[tuple[str, str], StoplistEntry] = {}
        for entry in (*self.entries, *other.entries):
            k = (entry.entry_kind, entry.normalized_key)
            prev = by_key.get(k)
            if prev is None:
                by_key[k] = entry
                continue
            jurs = tuple(sorted(set(prev.jurisdictions) | set(entry.jurisdictions)))
            cnt = max(prev.distinct_charter_count, entry.distinct_charter_count)
            bases = {prev.source_basis, entry.source_basis}
            if "both" in bases or ({"seed_known_ra", "dynamic_fanout_gt_20"} <= bases):
                basis = "both"
            elif "dynamic_fanout_gt_20" in bases:
                basis = "dynamic_fanout_gt_20"
            elif "mail_drop_pobox" in bases:
                basis = "mail_drop_pobox"
            else:
                basis = "seed_known_ra"
            by_key[k] = StoplistEntry(
                entry_kind=entry.entry_kind,
                normalized_key=entry.normalized_key,
                distinct_charter_count=cnt,
                jurisdictions=jurs,
                source_basis=basis,
            )
        merged_entries = tuple(
            sorted(by_key.values(), key=lambda e: (e.entry_kind, e.normalized_key))
        )
        dyn_names = frozenset(
            set(self.dynamic_agent_names)
            | set(other.dynamic_agent_names)
            | {
                e.normalized_key
                for e in merged_entries
                if e.entry_kind == "agent_name"
                and e.source_basis in {"dynamic_fanout_gt_20", "both"}
            }
        )
        dyn_addrs = frozenset(
            set(self.dynamic_addresses)
            | set(other.dynamic_addresses)
            | {
                e.normalized_key
                for e in merged_entries
                if e.entry_kind == "address"
                and e.source_basis
                in {"dynamic_fanout_gt_20", "both", "mail_drop_pobox"}
            }
        )
        return StoplistLookup(
            dynamic_agent_names=dyn_names,
            dynamic_addresses=dyn_addrs,
            entries=merged_entries,
            fanout_threshold=min(self.fanout_threshold, other.fanout_threshold),
        )

    def to_arrow(self) -> pa.Table:
        """Serialize stoplist entries to an Arrow table conforming to ``STOPLIST_SCHEMA``."""
        rows = [
            {
                "entry_kind": e.entry_kind,
                "normalized_key": e.normalized_key,
                "distinct_charter_count": int(e.distinct_charter_count),
                "jurisdictions": json.dumps(
                    list(e.jurisdictions), separators=(",", ":"), ensure_ascii=True
                ),
                "source_basis": e.source_basis,
            }
            for e in sorted(
                self.entries, key=lambda x: (x.entry_kind, x.normalized_key)
            )
        ]
        if not rows:
            return STOPLIST_SCHEMA.empty_table()
        return pa.Table.from_pylist(rows, schema=STOPLIST_SCHEMA)


# ---------------------------------------------------------------------------
# Dynamic High-Fanout Brake in DuckDB (COUNT(DISTINCT state_charter_id) > 20)
# ---------------------------------------------------------------------------


def _open_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 3")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    return con


def _register_parquet_literal(
    con: duckdb.DuckDBPyConnection, view_name: str, parquet_path: Path
) -> None:
    raw = str(parquet_path)
    if parquet_path.is_dir() or any(ch in raw for ch in "*?[]"):
        con.register(
            view_name, ds.dataset(parquet_path, format="parquet", partitioning=None)
        )
    else:
        con.register(view_name, con.read_parquet(raw, hive_partitioning=False))


def mine_statutory_agent_stoplist_duckdb(
    charter_source: pa.Table | Path | Iterable[Mapping[str, Any]],
    *,
    fanout_threshold: int = FANOUT_THRESHOLD,
    include_unobserved_seeds: bool = True,
) -> StoplistLookup:
    """Compute the dynamic ``> fanout_threshold`` (default 20) high-fanout brake in DuckDB and merge with seeds.

    Any ``(normalized_building_address, state)`` OR ``registered_agent_name_norm``
    shared by strictly more than ``fanout_threshold`` distinct ``state_charter_id``s
    is flagged in the resulting ``StoplistLookup`` (and ``state_statutory_agent_stoplist.parquet``).
    """
    if (
        not isinstance(fanout_threshold, int)
        or isinstance(fanout_threshold, bool)
        or fanout_threshold < 1
    ):
        raise ValueError(
            f"fanout_threshold must be a positive integer, got {fanout_threshold!r}"
        )

    con = _open_duckdb()
    try:
        if isinstance(charter_source, Path):
            _register_parquet_literal(con, "raw_charters", charter_source)
        elif isinstance(charter_source, pa.Table):
            con.register("raw_charters", charter_source)
        else:
            row_list = list(charter_source)
            if not row_list:
                return (
                    StoplistLookup.default_seed_only()
                    if include_unobserved_seeds
                    else StoplistLookup()
                )
            con.register("raw_charters", pa.Table.from_pylist(row_list))

        cols = {
            str(r[0]).lower() for r in con.execute("DESCRIBE raw_charters").fetchall()
        }
        if "state_charter_id" not in cols or "jurisdiction" not in cols:
            raise ValueError(
                "charter_source must contain 'state_charter_id' and 'jurisdiction' columns"
            )

        has_norm = "registered_agent_name_norm" in cols
        has_raw = "registered_agent_name_raw" in cols
        if has_norm and has_raw:
            agent_expr = (
                "COALESCE("
                "NULLIF(TRIM(CAST(registered_agent_name_raw AS VARCHAR)), ''), "
                "NULLIF(TRIM(CAST(registered_agent_name_norm AS VARCHAR)), '')"
                ") AS agent_val"
            )
        elif has_norm:
            agent_expr = "CAST(registered_agent_name_norm AS VARCHAR) AS agent_val"
        elif has_raw:
            agent_expr = "CAST(registered_agent_name_raw AS VARCHAR) AS agent_val"
        else:
            agent_expr = "NULL::VARCHAR AS agent_val"
        addr_cols = [
            c
            for c in (
                "registered_agent_address_norm",
                "principal_address_norm",
                "mailing_address_norm",
            )
            if c in cols
        ]

        # Extract canonical normalized (charter_id, jurisdiction, suffix-stripped agent key, addr_keys) cleanly.
        select_cols = [
            "CAST(state_charter_id AS VARCHAR) AS cid",
            "UPPER(TRIM(CAST(jurisdiction AS VARCHAR))) AS jur",
            agent_expr,
        ]
        for idx, c in enumerate(addr_cols):
            select_cols.append(f"CAST({c} AS VARCHAR) AS addr_{idx}")

        norm_name_rows: list[tuple[str, str, str]] = []
        norm_addr_rows: list[tuple[str, str, str, bool]] = []
        for row in con.execute(
            f"SELECT {', '.join(select_cols)} FROM raw_charters"
        ).fetchall():
            cid = str(row[0] or "").strip()
            jur = str(row[1] or "").strip().upper()
            if not cid or not jur:
                continue
            agent_val = row[2]
            if agent_val:
                # Group dynamic fanout by suffix-stripped normalized name so LLC/Inc/Corp variants combine cleanly!
                anorm = normalize_agent_name(str(agent_val), strip_legal_suffixes=True)
                if anorm:
                    norm_name_rows.append((cid, jur, anorm))
            seen_row_addrs: set[str] = set()
            for raw_addr in row[3:]:
                if not raw_addr:
                    continue
                akey, is_drop = normalize_building_address_key(str(raw_addr))
                if akey and akey not in seen_row_addrs:
                    seen_row_addrs.add(akey)
                    norm_addr_rows.append((cid, jur, akey, is_drop))

        name_counts: dict[str, tuple[int, tuple[str, ...]]] = {}
        if norm_name_rows:
            name_tbl = pa.table(
                {
                    "cid": pa.array([r[0] for r in norm_name_rows], type=pa.string()),
                    "jur": pa.array([r[1] for r in norm_name_rows], type=pa.string()),
                    "norm_key": pa.array(
                        [r[2] for r in norm_name_rows], type=pa.string()
                    ),
                }
            )
            con.register("norm_agents", name_tbl)
            for key, cnt, jurs in con.execute(
                """
                SELECT norm_key,
                       COUNT(DISTINCT cid) AS distinct_charters,
                       LIST(DISTINCT jur ORDER BY jur) AS jurisdictions
                FROM norm_agents
                GROUP BY norm_key
                """
            ).fetchall():
                name_counts[str(key)] = (int(cnt), tuple(str(j) for j in (jurs or ())))

        addr_counts: dict[str, tuple[int, tuple[str, ...], bool]] = {}
        if norm_addr_rows:
            addr_tbl = pa.table(
                {
                    "cid": pa.array([r[0] for r in norm_addr_rows], type=pa.string()),
                    "jur": pa.array([r[1] for r in norm_addr_rows], type=pa.string()),
                    "norm_key": pa.array(
                        [r[2] for r in norm_addr_rows], type=pa.string()
                    ),
                    "is_drop": pa.array(
                        [r[3] for r in norm_addr_rows], type=pa.bool_()
                    ),
                }
            )
            con.register("norm_addrs", addr_tbl)
            for key, cnt, jurs, any_drop in con.execute(
                """
                SELECT norm_key,
                       COUNT(DISTINCT cid) AS distinct_charters,
                       LIST(DISTINCT jur ORDER BY jur) AS jurisdictions,
                       BOOL_OR(is_drop) AS any_drop
                FROM norm_addrs
                GROUP BY norm_key
                """
            ).fetchall():
                addr_counts[str(key)] = (
                    int(cnt),
                    tuple(str(j) for j in (jurs or ())),
                    bool(any_drop),
                )
    finally:
        con.close()

    entries: dict[tuple[str, str], StoplistEntry] = {}
    dyn_names: set[str] = set()
    dyn_addrs: set[str] = set()

    if include_unobserved_seeds:
        for sname in sorted(SEED_STATUTORY_AGENT_NAMES):
            nk = normalize_agent_name(sname, strip_legal_suffixes=True)
            entries[("agent_name", nk)] = StoplistEntry(
                "agent_name", nk, 0, (), "seed_known_ra"
            )
        for saddr in sorted(SEED_STATUTORY_AGENT_ADDRESSES):
            entries[("address", saddr)] = StoplistEntry(
                "address", saddr, 0, (), "seed_known_ra"
            )

    for nk, (cnt, jurs) in name_counts.items():
        is_seed = matches_seed_agent_name(nk)
        is_dyn = cnt > fanout_threshold
        if not (is_seed or is_dyn):
            continue
        basis = (
            "both"
            if (is_seed and is_dyn)
            else ("dynamic_fanout_gt_20" if is_dyn else "seed_known_ra")
        )
        entries[("agent_name", nk)] = StoplistEntry("agent_name", nk, cnt, jurs, basis)
        if is_dyn:
            dyn_names.add(nk)

    for ak, (cnt, jurs, is_drop) in addr_counts.items():
        is_seed_addr = ak in SEED_STATUTORY_AGENT_ADDRESSES
        is_dyn = cnt > fanout_threshold
        if not (is_seed_addr or is_dyn or is_drop):
            continue
        if is_seed_addr and is_dyn:
            basis = "both"
        elif is_dyn:
            basis = "dynamic_fanout_gt_20"
        elif is_drop:
            basis = "mail_drop_pobox"
        else:
            basis = "seed_known_ra"
        entries[("address", ak)] = StoplistEntry("address", ak, cnt, jurs, basis)
        if is_dyn or is_drop:
            dyn_addrs.add(ak)

    return StoplistLookup(
        dynamic_agent_names=frozenset(dyn_names),
        dynamic_addresses=frozenset(dyn_addrs),
        entries=tuple(
            sorted(entries.values(), key=lambda e: (e.entry_kind, e.normalized_key))
        ),
        fanout_threshold=fanout_threshold,
    )


def write_stoplist_parquet(stoplist: StoplistLookup | pa.Table, path: Path) -> Path:
    """Write ``stoplist`` atomically to ``state_statutory_agent_stoplist.parquet`` format."""
    table = stoplist.to_arrow() if isinstance(stoplist, StoplistLookup) else stoplist
    if table.schema.names != STOPLIST_SCHEMA.names:
        raise ValueError(
            f"Stoplist table columns {table.schema.names!r} do not match {STOPLIST_SCHEMA.names!r}"
        )
    dest = Path(path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".parquet.tmp")
    pq.write_table(table.cast(STOPLIST_SCHEMA), tmp, compression="zstd")
    tmp.replace(dest)
    return dest


def load_stoplist_parquet(
    path: Path, *, fanout_threshold: int = FANOUT_THRESHOLD
) -> StoplistLookup:
    """Load a verified ``state_statutory_agent_stoplist.parquet`` into a read-only ``StoplistLookup`` (glob-safe)."""
    p = Path(path)
    if not p.is_file():
        raise FileNotFoundError(f"Statutory-agent stoplist Parquet missing: {p}")
    table = ds.dataset(p, format="parquet").to_table()
    if table.schema.names != STOPLIST_SCHEMA.names:
        raise ValueError(
            f"Stoplist Parquet {p.name} columns {table.schema.names!r} do not match {STOPLIST_SCHEMA.names!r}"
        )

    entries: list[StoplistEntry] = []
    dyn_names: set[str] = set()
    dyn_addrs: set[str] = set()
    for row in table.to_pylist():
        ekind = str(row["entry_kind"])
        nkey = str(row["normalized_key"])
        cnt = int(row["distinct_charter_count"])
        basis = str(row["source_basis"])
        if ekind not in VALID_ENTRY_KINDS:
            raise ValueError(f"Invalid stoplist entry_kind {ekind!r}")
        if basis not in VALID_SOURCE_BASES:
            raise ValueError(f"Invalid stoplist source_basis {basis!r}")
        raw_jurs = row["jurisdictions"]
        if isinstance(raw_jurs, str):
            parsed = (
                json.loads(raw_jurs)
                if raw_jurs.strip().startswith("[")
                else [j for j in raw_jurs.split(",") if j]
            )
            jurs = tuple(
                sorted({str(j).strip().upper() for j in parsed if str(j).strip()})
            )
        else:
            jurs = tuple(
                sorted(
                    {str(j).strip().upper() for j in (raw_jurs or ()) if str(j).strip()}
                )
            )
        entries.append(StoplistEntry(ekind, nkey, cnt, jurs, basis))
        if ekind == "agent_name" and basis in {"dynamic_fanout_gt_20", "both"}:
            dyn_names.add(nkey)
            stripped = normalize_agent_name(nkey, strip_legal_suffixes=True)
            if stripped:
                dyn_names.add(stripped)
        elif ekind == "address" and basis in {
            "dynamic_fanout_gt_20",
            "both",
            "mail_drop_pobox",
        }:
            dyn_addrs.add(nkey)

    return StoplistLookup(
        dynamic_agent_names=frozenset(dyn_names),
        dynamic_addresses=frozenset(dyn_addrs),
        entries=tuple(sorted(entries, key=lambda e: (e.entry_kind, e.normalized_key))),
        fanout_threshold=fanout_threshold,
    )


__all__ = [
    "FANOUT_THRESHOLD",
    "SEED_STATUTORY_AGENT_ADDRESSES",
    "SEED_STATUTORY_AGENT_NAMES",
    "STOPLIST_SCHEMA",
    "VALID_ENTRY_KINDS",
    "VALID_SOURCE_BASES",
    "StoplistEntry",
    "StoplistLookup",
    "is_mail_drop_or_po_box",
    "load_stoplist_parquet",
    "matches_seed_agent_address",
    "matches_seed_agent_name",
    "mine_statutory_agent_stoplist_duckdb",
    "normalize_agent_name",
    "normalize_building_address_key",
    "normalize_building_street",
    "normalize_state_code",
    "write_stoplist_parquet",
]
