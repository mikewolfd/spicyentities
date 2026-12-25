"""Stage 1 (Deterministic Blocking + Hard Exclusions + Block Purging) and
Stage 2 (Multi-Signal Features + CohesER Context + alpha-Core-Clique Contraction)
for the Wave 4B Context-Grounded AI Entity Resolution Cascade.

References:
- Block Purging: OpenAlex:W3014295153
- CohesER Context & alpha-Core-Clique Contraction: Tang et al. 2026 (arXiv:2612.06806v1)
- CorpFam Anti-Subsidiary Rule: Gupta 2026 (arXiv:2609.04269v1)
- Bingham Structural-Twin Floor: Bingham 2026 (arXiv:2609.26171v1)
- Lineage Independence (D7): evaluation/lineage.md

Decoupling invariant:
- Defines a read-only ``StoplistProvider`` protocol with built-in seed defaults
  and an optional Parquet loader (``SeedStoplistProvider.from_parquet``) so
  4-INT binds Stream 4A's mined ``state_statutory_agent_stoplist.parquet``
  without any Phase A cross-stream file overlap.
"""

from __future__ import annotations

import math
import re
import statistics
import tempfile
from collections import Counter, defaultdict
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, Protocol, runtime_checkable

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from spicyentities.guards import (
    CONTRIBUTION_TABLE_PATTERNS,
    DISCLOSURE_TABLE_PATTERNS,
    FEC_FILER_KINDS,
    NON_MERGE_KEY_SYSTEMS,
    once_per_entity_systems,
)
from spicyentities.matcher import StdlibPersonNameNormalizer
from spicyentities.names import normalize_name

EntityKind = Literal["person", "organization"]

# ---------------------------------------------------------------------------
# Feature Vocabulary (15 interpretable float64 features)
# ---------------------------------------------------------------------------

FEATURE_NAMES: tuple[str, ...] = (
    "name_idf_cosine",
    "name_jaro_winkler",
    "name_exact_norm",
    "legal_form_compat",
    "state_match",
    "zip5_match",
    "non_stoplist_addr_match",
    "domain_match",
    "temporal_overlap_ratio",
    "rare_token_jaccard",
    "alias_memory_match",
    "shared_publishable_parent_count",
    "shared_publishable_regulator_or_filing_hub",
    "neighborhood_adamic_adar",
    "independent_channel_count",
)

# ---------------------------------------------------------------------------
# Statutory Walls, Non-Merge Keys, Ownership Predicates & Shared Domains
# ---------------------------------------------------------------------------

JUDICIAL_SYSTEMS: frozenset[str] = frozenset(
    {"fjc", "courtlistener_person", "scdb_justice"}
)
JUDICIAL_ROLES: frozenset[str] = frozenset({"judge", "non_article_iii_judge"})
JUDICIAL_PII_RE = re.compile(
    r"(?i)(\b(home\s+address|residential\s+address|residence|street\s+address|personal\s+pii|"
    r"ssn|social\s+security|date\s+of\s+birth|dob\s*[:=]|apt\.?\s*[0-9]+|home_address|personal_phone)\b"
    r"|[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,})"
)

NON_MERGE_KEY_SYSTEMS_EXTENDED: frozenset[str] = frozenset(
    NON_MERGE_KEY_SYSTEMS
) | frozenset(
    {
        "ein",
        "cms_ccn",
        "opeid",
        "regulations_gov_agency",
        "dotgov_domain",
        "epa_frs",
        "epa_tri_facility",
        "registered_agent",
        "shared_address",
    }
)

# CorpFam anti-subsidiary ownership predicates (arXiv:2609.04269v1):
# parent-subsidiary edges MUST NEVER be proposed as identity merges.
OWNERSHIP_SUBSIDIARY_PREDICATES: frozenset[str] = frozenset(
    {
        "ultimate_parent",
        "gleif_direct_parent",
        "gleif_ultimate_parent",
        "pudl_ex21_subsidiary_of",
        "cms_direct_owner_of",
        "sec_adv_direct_owner_of",
        "sec_adv_indirect_owner_of",
        "controlled_by_exempt_org",
        "ror_parent_of",
    }
)

EXCLUDED_SHARED_DOMAINS: frozenset[str] = frozenset(
    {
        "aol.com",
        "bbb.org",
        "bloomberg.com",
        "blogspot.com",
        "candid.org",
        "charitynavigator.org",
        "crunchbase.com",
        "dnb.com",
        "facebook.com",
        "github.com",
        "gmail.com",
        "godaddy.com",
        "google.com",
        "guidestar.org",
        "hotmail.com",
        "icloud.com",
        "instagram.com",
        "irs.gov",
        "linkedin.com",
        "linktr.ee",
        "live.com",
        "msn.com",
        "opencorporates.com",
        "outlook.com",
        "propublica.org",
        "protonmail.com",
        "sam.gov",
        "sec.gov",
        "squarespace.com",
        "twitter.com",
        "usaspending.gov",
        "weebly.com",
        "wikidata.org",
        "wikipedia.org",
        "wixsite.com",
        "wordpress.com",
        "x.com",
        "yahoo.com",
        "yelp.com",
        "youtube.com",
        "zoominfo.com",
    }
)

# Single-token generic organization/person words excluded from Pass 1 exact name+state blocking.
GENERIC_SINGLE_TOKENS: frozenset[str] = frozenset(
    {
        "academy",
        "advisors",
        "agency",
        "alliance",
        "american",
        "associates",
        "association",
        "atlantic",
        "bank",
        "builders",
        "business",
        "capital",
        "center",
        "centre",
        "charity",
        "church",
        "coalition",
        "committee",
        "community",
        "company",
        "construction",
        "consulting",
        "council",
        "development",
        "energy",
        "enterprise",
        "enterprises",
        "equity",
        "family",
        "federal",
        "financial",
        "first",
        "foundation",
        "fund",
        "general",
        "global",
        "group",
        "health",
        "healthcare",
        "holding",
        "holdings",
        "hospital",
        "industries",
        "institute",
        "insurance",
        "international",
        "investment",
        "investments",
        "johnson",
        "jones",
        "law",
        "logistics",
        "management",
        "marketing",
        "media",
        "medical",
        "miller",
        "national",
        "network",
        "pacific",
        "partners",
        "partnership",
        "properties",
        "property",
        "realty",
        "research",
        "resources",
        "service",
        "services",
        "smith",
        "society",
        "solutions",
        "systems",
        "tech",
        "technologies",
        "technology",
        "trading",
        "trust",
        "union",
        "united",
        "university",
        "ventures",
        "williams",
    }
)

_LEGAL_SUFFIX_TOKENS: frozenset[str] = frozenset(
    {
        "co",
        "company",
        "corp",
        "corporation",
        "inc",
        "incorporated",
        "llc",
        "llp",
        "lp",
        "ltd",
        "limited",
        "na",
        "pa",
        "pc",
        "plc",
        "pllc",
        "sa",
        "sarl",
        "bv",
        "nv",
        "gmbh",
        "ag",
    }
)

_NONPROFIT_MARKERS: frozenset[str] = frozenset(
    {
        "501c3",
        "charity",
        "church",
        "foundation",
        "nonprofit",
        "notforprofit",
    }
)

_GOV_MARKERS: frozenset[str] = frozenset(
    {
        "authority",
        "borough",
        "bureau",
        "city",
        "commission",
        "county",
        "department",
        "district",
        "municipality",
        "state",
        "township",
        "village",
    }
)

# ---------------------------------------------------------------------------
# USPS Street Canonicalization & Seed Statutory-Agent Stoplist
# (Mirrors Wave 4 Contract Lock §1.3 & enclave_core/address_classifier.py)
# ---------------------------------------------------------------------------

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

_STREET_SUFFIX_MAP: Mapping[str, str] = {
    "AVENUE": "AVE",
    "AVE": "AVE",
    "BOULEVARD": "BLVD",
    "BLVD": "BLVD",
    "CIRCLE": "CIR",
    "COURT": "CT",
    "DRIVE": "DR",
    "DR": "DR",
    "EXPRESSWAY": "EXPY",
    "HIGHWAY": "HWY",
    "HWY": "HWY",
    "LANE": "LN",
    "LN": "LN",
    "PARKWAY": "PKWY",
    "PKWY": "PKWY",
    "PLACE": "PL",
    "PLAZA": "PLZ",
    "ROAD": "RD",
    "RD": "RD",
    "SQUARE": "SQ",
    "STREET": "ST",
    "ST": "ST",
    "TERRACE": "TER",
    "TRAIL": "TRL",
    "TURNPIKE": "TPKE",
    "WAY": "WAY",
}

_UNIT_SPLIT_RE = re.compile(
    r"\b(?:STE|SUITE|APT|APARTMENT|UNIT|FL|FLOOR|RM|ROOM|BLDG|BUILDING|DEPT|LOT|BOX|PMB|SPC)\b.*$|#.*$",
    re.IGNORECASE,
)

_PO_BOX_RE = re.compile(
    r"(?i)\b(?:P\.?\s*O\.?\s*BOX|POST\s+OFFICE\s+BOX|POB|PMB|CMRA|LOCK\s*BOX|MAIL\s*BOX|CALLER\s+BOX)\b"
)

SEED_STATUTORY_AGENT_NAMES: frozenset[str] = frozenset(
    {
        "agents and corporations",
        "american incorporators",
        "anderson registered agents",
        "bizee",
        "business filings incorporated",
        "c t corporation",
        "capitol corporate services",
        "cogency",
        "cogency global",
        "corp2000",
        "corporate creations",
        "corporation service company",
        "csc global",
        "csc lawyers incorporating",
        "ct corp",
        "ct corporation system",
        "delaware incorporators",
        "delaware registry",
        "gkl corporate search",
        "harvard business services",
        "incfile",
        "incorp services",
        "intertrust",
        "legalzoom",
        "national registered agents",
        "northwest registered agent",
        "nrai",
        "paracorp",
        "parasec",
        "prentice hall corporation system",
        "rasi",
        "registered agent solutions",
        "registered agents inc",
        "republic registered agent",
        "resident agents inc",
        "rocket lawyer",
        "secretary of state",
        "tmf group",
        "trident corporate services",
        "united agent group",
        "united corporate services",
        "universal registered agents",
        "usa corporate services",
        "vanguard corporate services",
        "vcorp services",
        "wolters kluwer",
        "wyoming registered agent",
        "zenbusiness",
    }
)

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


def is_po_box_or_cmra(text: str | None) -> bool:
    """Return True iff ``text`` represents a P.O. Box, PMB, CMRA, or mail drop."""
    return bool(text and _PO_BOX_RE.search(text))


def canonicalize_building_address_key(
    street: str | None,
    city: str | None = None,
    state: str | None = None,
) -> str:
    """Canonicalize an address to USPS building level ``STREET | CITY | STATE`` (without suite/box)."""
    if not street or not street.strip():
        return ""
    if is_po_box_or_cmra(street):
        return f"PO_BOX | {normalize_name(city).upper()} | {(state or '').strip().upper()[:2]}"
    base_street = _UNIT_SPLIT_RE.sub("", street).strip()
    raw_tokens = re.sub(r"[^A-Za-z0-9\s]", " ", base_street.upper()).split()
    if not raw_tokens:
        return ""
    norm_tokens: list[str] = []
    for idx, tok in enumerate(raw_tokens):
        if idx > 0 and tok in _DIRECTIONAL_MAP:
            norm_tokens.append(_DIRECTIONAL_MAP[tok])
        elif idx > 0 and tok in _STREET_SUFFIX_MAP:
            norm_tokens.append(_STREET_SUFFIX_MAP[tok])
        else:
            norm_tokens.append(tok)
    street_norm = " ".join(norm_tokens)
    city_norm = re.sub(r"[^A-Z0-9\s]", " ", (city or "").upper()).strip()
    city_norm = " ".join(city_norm.split())
    state_norm = re.sub(r"[^A-Z]", "", (state or "").upper())[:2]
    if city_norm or state_norm:
        return f"{street_norm} | {city_norm} | {state_norm}"
    return street_norm


def canonicalize_web_domain(raw_domain: str | None) -> str:
    """Return canonical lowercase corporate domain or ``''`` if invalid/shared/aggregator."""
    if not raw_domain or not raw_domain.strip():
        return ""
    s = raw_domain.strip().lower()
    s = re.sub(r"^https?://", "", s)
    s = s.split("/", 1)[0].split("?", 1)[0].split("#", 1)[0]
    s = s.split("@")[-1]
    s = s.split(":", 1)[0]
    if s.startswith("www."):
        s = s[4:]
    s = s.strip(".")
    if "." not in s or len(s) < 4:
        return ""
    # Reject shared social/aggregator/email/government portals.
    if s in EXCLUDED_SHARED_DOMAINS:
        return ""
    parts = s.split(".")
    if len(parts) >= 2:
        reg_domain = ".".join(parts[-2:])
        if reg_domain in EXCLUDED_SHARED_DOMAINS:
            return ""
    if s.endswith(".gov") or s.endswith(".mil"):
        return ""
    return s


@runtime_checkable
class StoplistProvider(Protocol):
    """Decoupled read-only stoplist interface satisfied by built-in seeds or 4A's mined Parquet."""

    def is_statutory_agent_address(self, building_address_key: str | None) -> bool: ...

    def is_statutory_agent_name(self, name: str | None) -> bool: ...

    def is_stoplisted_blocking_key(self, block_key: str) -> bool: ...


_SHORT_RA_ACRONYM_RE = re.compile(r"\b(?:nrai|rasi|bizee)\b")


def is_address_or_agent_field(field_name: str | None) -> bool:
    """Return True iff ``field_name`` is an address or registered-agent field (covering Stream 4A columns)."""
    fn = (field_name or "").strip().lower()
    return "addr" in fn or "agent" in fn


@dataclass(frozen=True, slots=True)
class SeedStoplistProvider:
    """Default ``StoplistProvider`` combining Wave 4 seed RAs/addresses with optional mined Parquet entries."""

    addresses: frozenset[str] = SEED_STATUTORY_AGENT_ADDRESSES
    agent_names: frozenset[str] = SEED_STATUTORY_AGENT_NAMES
    _long_agent_names: frozenset[str] = field(init=False, repr=False, compare=False)
    _first_token_max_len: dict[str, int] = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        long_names: set[str] = set()
        first_max: dict[str, int] = {}
        for seed in self.agent_names:
            if len(seed) >= 6 and seed == seed.strip() and "  " not in seed:
                long_names.add(seed)
                toks = seed.split(" ")
                first_tok = toks[0]
                tok_len = len(toks)
                if tok_len > first_max.get(first_tok, 0):
                    first_max[first_tok] = tok_len
        object.__setattr__(self, "_long_agent_names", frozenset(long_names))
        object.__setattr__(self, "_first_token_max_len", first_max)

    def is_statutory_agent_address(self, building_address_key: str | None) -> bool:
        if not building_address_key or not building_address_key.strip():
            return False
        raw = building_address_key.strip().upper()
        if raw.startswith("PO_BOX") or is_po_box_or_cmra(raw):
            return True
        if raw in self.addresses:
            return True
        # Also allow callers passing an unnormalized street|city|state string.
        if "|" in raw:
            parts = [p.strip() for p in raw.split("|")]
            if len(parts) >= 3:
                canon = canonicalize_building_address_key(parts[0], parts[1], parts[2])
                if canon in self.addresses:
                    return True
        return False

    def is_statutory_agent_name(self, name: str | None) -> bool:
        if not name or not name.strip():
            return False
        norm = normalize_name(name)
        if not norm:
            return False
        if norm in self.agent_names:
            return True
        stripped = strip_legal_suffixes(norm)
        if stripped in self.agent_names:
            return True
        if _SHORT_RA_ACRONYM_RE.search(norm):
            return True
        if not self._long_agent_names:
            return False
        tokens = norm.split(" ")
        n_tok = len(tokens)
        first_max = self._first_token_max_len
        long_names = self._long_agent_names
        for i in range(n_tok):
            max_k = first_max.get(tokens[i])
            if max_k is None:
                continue
            end = min(n_tok, i + max_k)
            phrase = tokens[i]
            if len(phrase) >= 6 and phrase in long_names:
                return True
            for j in range(i + 1, end):
                phrase = f"{phrase} {tokens[j]}"
                if len(phrase) >= 6 and phrase in long_names:
                    return True
        return False

    def is_stoplisted_blocking_key(self, block_key: str) -> bool:
        if not block_key:
            return False
        if block_key.startswith("addr:"):
            # Format: addr:<entity_kind>|<building_address_key>|<zip5>
            payload = block_key[len("addr:") :]
            parts = payload.split("|")
            if len(parts) >= 4:
                addr_key = f"{parts[1]} | {parts[2]} | {parts[3]}"
                return self.is_statutory_agent_address(addr_key)
            if len(parts) >= 2:
                return self.is_statutory_agent_address(parts[1])
        return False

    @classmethod
    def from_parquet(
        cls,
        path: Path,
        *,
        include_seeds: bool = True,
        min_fanout: int = 21,
    ) -> SeedStoplistProvider:
        """Load Stream 4A's ``state_statutory_agent_stoplist.parquet`` into a read-only provider."""
        tbl = pq.read_table(Path(path))
        rows = tbl.to_pylist()
        addrs: set[str] = (
            set(SEED_STATUTORY_AGENT_ADDRESSES) if include_seeds else set()
        )
        names: set[str] = set(SEED_STATUTORY_AGENT_NAMES) if include_seeds else set()
        for row in rows:
            kind = str(row.get("entry_kind") or "").strip().lower()
            key = str(row.get("normalized_key") or "").strip()
            basis = str(row.get("source_basis") or "").strip().lower()
            fanout = int(row.get("distinct_charter_count") or 0)
            if not key:
                continue
            if basis not in {"seed_known_ra", "both"} and fanout < min_fanout:
                continue
            if kind == "address":
                addrs.add(key.upper())
            elif kind == "agent_name":
                names.add(normalize_name(key))
        return cls(addresses=frozenset(addrs), agent_names=frozenset(names))


# ---------------------------------------------------------------------------
# Lineage Independence (evaluation/lineage.md D7)
# ---------------------------------------------------------------------------

# Undirected copy/sync graph directly reflecting evaluation/lineage.md D7:
# two sources connected in this graph count as ONE independent lineage channel.
LINEAGE_COPY_PAIRS: frozenset[frozenset[str]] = frozenset(
    {
        frozenset({"congress-legislators", "wikidata"}),
        frozenset({"congress-legislators", "wikidata_org"}),
        frozenset({"congress-legislators", "voteview"}),
        frozenset({"scorecard", "ipeds"}),
        frozenset({"scorecard", "ipeds_unitid"}),
        frozenset({"scorecard", "opeid"}),
        frozenset({"ipeds", "ipeds_unitid"}),
        frozenset({"ipeds", "opeid"}),
        frozenset({"ipeds_unitid", "opeid"}),
        frozenset({"ror", "wikidata"}),
        frozenset({"ror", "wikidata_org"}),
        frozenset({"wikidata", "wikidata_org"}),
        frozenset({"ofac", "sam_exclusions"}),
        frozenset({"ofac_uid", "sam_exclusion_id"}),
        frozenset({"ofac", "ofac_uid"}),
        frozenset({"sam_exclusions", "sam_exclusion_id"}),
        frozenset({"cms_pecos", "cms_medicare_provider"}),
        frozenset({"cms_pac_id", "cms_medicare_provider"}),
        frozenset({"cms_pecos", "cms_pac_id"}),
        frozenset({"irs990", "irs_bmf"}),
        frozenset({"irs990_part7", "irs_bmf"}),
        frozenset({"irs990_schedule_r", "irs_bmf"}),
        frozenset({"irs990_part7", "irs990_schedule_r"}),
        frozenset({"irs990", "irs990_part7"}),
        frozenset({"irs990", "irs990_schedule_r"}),
        frozenset({"sec", "pudl_ex21"}),
        frozenset({"sec", "pudl_ex21_sub"}),
        frozenset({"sec", "sec_adv"}),
        frozenset({"sec", "sec_crd"}),
        frozenset({"sec", "sec_adv_file"}),
        frozenset({"sec", "sec_dera"}),
        frozenset({"sec", "sec_s16"}),
        frozenset({"sec", "sec_person"}),
        frozenset({"pudl_ex21", "pudl_ex21_sub"}),
        frozenset({"sec_adv", "sec_crd"}),
        frozenset({"sec_adv", "sec_adv_file"}),
        frozenset({"fec_committee", "fec_deep"}),
        frozenset({"opm_plum", "senate_nomination"}),
        frozenset({"opm_plum_appointee", "senate_nomination"}),
        frozenset({"gleif_ra_entity", "fdic_cert"}),
        frozenset({"gleif_ra_entity", "sec"}),
        frozenset({"gleif_ra_entity", "state_charter"}),
        frozenset({"openstates", "wikidata"}),
        frozenset({"openstates", "ballotpedia"}),
        frozenset({"ocd_person", "wikidata"}),
        frozenset({"ocd_person", "ballotpedia"}),
    }
)

_SOURCE_CANON_ALIASES: Mapping[str, str] = {
    "congress_legislators": "congress-legislators",
    "congress-legislators": "congress-legislators",
    "college_scorecard": "scorecard",
    "college-scorecard": "scorecard",
    "ipeds_hd": "ipeds",
    "irs_eo": "irs_bmf",
    "irs_eo_bmf": "irs_bmf",
    "sec_edgar": "sec",
    "sam_gov": "sam",
    "sam_entities": "sam",
    "lda_filings": "lda",
    "senate_lda": "lda",
}


def canonicalize_lineage_source(source: str) -> str:
    """Canonicalize a source identifier for D7 lineage deduplication.

    Repeated Senate LDA filings by the same registrant (e.g. ``lda_registrant:12345#q1``
    and ``lda_registrant:12345#q2``) collapse to a single canonical source key
    ``lda_registrant:12345``.
    """
    raw = (source or "").strip().lower()
    if not raw:
        return ""
    # Strip fragment suffixes (#filing_id, @sha256:...) while keeping registrant scope.
    base = raw.split("#", 1)[0].split("@", 1)[0].strip()
    if base.startswith("lda_registrant:") or base.startswith("lda:"):
        parts = base.split(":")
        if len(parts) >= 2 and parts[1]:
            return f"lda_registrant:{parts[1]}"
        return "lda"
    return _SOURCE_CANON_ALIASES.get(base, base)


def _lineage_neighbors(src: str) -> set[str]:
    out: set[str] = set()
    for pair in LINEAGE_COPY_PAIRS:
        if src in pair:
            for other in pair:
                if other != src:
                    out.add(other)
    return out


def deduplicate_lineage_channels(sources: Iterable[str]) -> tuple[str, ...]:
    """Group ``sources`` into lineage-independent clusters per ``evaluation/lineage.md`` D7.

    Returns one canonical representative label per independent cluster (sorted deterministically).
    """
    canon_set: set[str] = set()
    for s in sources:
        c = canonicalize_lineage_source(s)
        if c:
            canon_set.add(c)
    if not canon_set:
        return ()

    # Connected components over the observed sources induced by LINEAGE_COPY_PAIRS
    # (note: we check direct copy edges and transitive 2-hop copies via shared intermediary
    # within the observed source set, plus same-LDA-registrant collapse).
    visited: set[str] = set()
    clusters: list[str] = []
    for node in sorted(canon_set):
        if node in visited:
            continue
        comp: list[str] = []
        stack = [node]
        visited.add(node)
        while stack:
            cur = stack.pop()
            comp.append(cur)
            nbrs = _lineage_neighbors(cur)
            # All same-registrant LDA keys share prefix `lda_registrant:<id>` (already collapsed),
            # and generic `lda` connects to `lda_registrant:*` if both appear for the same pair.
            for other in sorted(canon_set - visited):
                if (
                    other in nbrs
                    or (cur == "lda" and other.startswith("lda_registrant:"))
                    or (other == "lda" and cur.startswith("lda_registrant:"))
                ):
                    visited.add(other)
                    stack.append(other)
        clusters.append("+".join(sorted(comp)))
    return tuple(sorted(clusters))


# ---------------------------------------------------------------------------
# Statutory-Wall Locator Pattern Helpers
# ---------------------------------------------------------------------------


def _sql_like_to_regex(pattern: str) -> re.Pattern[str]:
    parts: list[str] = []
    for ch in pattern.lower():
        if ch == "%":
            parts.append(".*")
        elif ch == "_":
            parts.append(".")
        else:
            parts.append(re.escape(ch))
    return re.compile("^" + "".join(parts) + "$")


_CONTRIB_REGEXES: tuple[re.Pattern[str], ...] = tuple(
    _sql_like_to_regex(p) for p in CONTRIBUTION_TABLE_PATTERNS
)
_DISCLOSURE_REGEXES: tuple[re.Pattern[str], ...] = tuple(
    _sql_like_to_regex(p) for p in DISCLOSURE_TABLE_PATTERNS
)
_NAMED_CONTRIB_REGEXES: tuple[re.Pattern[str], ...] = tuple(
    _sql_like_to_regex(p) for p in CONTRIBUTION_TABLE_PATTERNS if p != "%8872%"
)


def _locator_segments(locator: str) -> tuple[list[str], list[str]]:
    """Extract normalized path segments (pre-fragment/pre-query) and query tokens from a locator."""
    raw = (locator or "").strip().lower()
    if not raw:
        return [], []
    # Strip scheme + authority (e.g. spicy-regs:table@sha256:...#id or https://host/path).
    no_scheme = re.sub(r"^[a-z][a-z0-9_+.-]*:(?://[^/]*/)?", "", raw)
    no_frag = no_scheme.split("#", 1)[0]
    no_digest = re.sub(r"@sha256:[0-9a-f]{64}", "", no_frag)
    normalized = no_digest.replace("-", "_")
    path_part, _, query_part = normalized.partition("?")
    path_segs = [seg for seg in re.split(r"[/]+", path_part) if seg]
    query_segs = (
        [seg for seg in re.split(r"[/?&=]+", query_part) if seg] if query_part else []
    )
    return path_segs, query_segs


def matches_statutory_wall_locator(locator: str | None) -> str | None:
    """Return statutory-wall violation reason if ``locator`` names a contribution or disclosure table."""
    if not locator or not locator.strip():
        return None
    path_segs, query_segs = _locator_segments(locator)
    for seg in path_segs:
        for rx in _CONTRIB_REGEXES:
            if rx.match(seg):
                return "statutory_wall_52_usc_30111_a_4"
        for rx in _DISCLOSURE_REGEXES:
            if rx.match(seg):
                return "statutory_wall_5_usc_13107"
    for seg in query_segs:
        for rx in _NAMED_CONTRIB_REGEXES:
            if rx.match(seg):
                return "statutory_wall_52_usc_30111_a_4"
        for rx in _DISCLOSURE_REGEXES:
            if rx.match(seg):
                return "statutory_wall_5_usc_13107"
    return None


# ---------------------------------------------------------------------------
# Text & Name Utilities
# ---------------------------------------------------------------------------


def strip_legal_suffixes(normalized_name: str) -> str:
    """Remove trailing corporate designators (``llc``, ``inc``, ``corp``, ...) without emptying the name."""
    tokens = normalized_name.split()
    while len(tokens) > 1 and tokens[-1] in _LEGAL_SUFFIX_TOKENS:
        tokens.pop()
    return " ".join(tokens)


def infer_legal_form(
    canonical_name: str, explicit: str | None = None, role_or_kind: str = ""
) -> str:
    """Classify an organization's coarse legal form for compatibility checks."""
    if explicit and explicit.strip():
        return explicit.strip().lower()
    rk = (role_or_kind or "").strip().lower()
    if rk in FEC_FILER_KINDS or "pac" in rk or "committee" in rk:
        return "political_committee"
    if "nonprofit" in rk or "exempt" in rk or "501c" in rk:
        return "nonprofit_501c3"
    if "gov" in rk or "agency" in rk or "court" in rk or "legislat" in rk:
        return "government"
    norm = normalize_name(canonical_name)
    tokens = set(norm.split())
    if tokens & _NONPROFIT_MARKERS:
        return "nonprofit_501c3"
    if tokens & _GOV_MARKERS:
        return "government"
    tok_list = norm.split()
    tail = tok_list[-1] if tok_list else ""
    if tail in {"llc", "pllc"}:
        return "llc"
    if tail in {
        "inc",
        "incorporated",
        "corp",
        "corporation",
        "co",
        "ltd",
        "limited",
        "plc",
        "sa",
        "nv",
        "bv",
        "gmbh",
    }:
        return "for_profit_corp"
    if tail in {"lp", "llp"}:
        return "partnership"
    if "trust" in tokens:
        return "trust"
    return "unknown"


def legal_form_compatibility(form_a: str, form_b: str) -> float:
    """Return ``+1.0`` on matching known forms, ``0.0`` if unknown, ``-1.0`` on incompatible forms."""
    a = (form_a or "unknown").strip().lower()
    b = (form_b or "unknown").strip().lower()
    if a == "unknown" or b == "unknown":
        return 0.0
    if a == b:
        return 1.0
    # Strict semantic conflicts: nonprofit vs for-profit, government vs commercial, political vs corporate.
    commercial = {"llc", "for_profit_corp", "partnership"}
    if (a == "nonprofit_501c3" and b in commercial) or (
        b == "nonprofit_501c3" and a in commercial
    ):
        return -1.0
    if (a == "government" and b != "government") or (
        b == "government" and a != "government"
    ):
        return -1.0
    if (a == "political_committee" and b != "political_committee") or (
        b == "political_committee" and a != "political_committee"
    ):
        return -1.0
    if (a == "trust" and b in commercial) or (b == "trust" and a in commercial):
        return -1.0
    # LLC vs corp is a soft difference (entity conversion happens, though distinct forms): 0.0.
    return 0.0


def jaro_winkler(a: str, b: str) -> float:
    """Pure-Python Jaro-Winkler similarity in ``[0.0, 1.0]``."""
    if a == b:
        return 1.0 if a else 0.0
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
    jaro = (
        matches / la + matches / lb + (matches - transpositions / 2.0) / matches
    ) / 3.0
    prefix = 0
    for ca, cb in zip(a[:4], b[:4], strict=False):
        if ca == cb:
            prefix += 1
        else:
            break
    return jaro + 0.1 * prefix * (1.0 - jaro)


# ---------------------------------------------------------------------------
# Entity Card, Evidence, Candidate Pair & Blocking Dataclasses
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class FieldEvidence:
    """One verified primary-source field locator attached to an entity card."""

    field_name: str
    source_system: str
    source_sha256: str
    evidence_locator: str
    value: str = ""
    registrant_scope: str | None = None

    @property
    def lineage_source_key(self) -> str:
        low_sys = self.source_system.lower()
        if low_sys.startswith("lda"):
            if self.registrant_scope:
                return f"lda_registrant:{self.registrant_scope}"
            m = re.search(r"registrant_id=([A-Za-z0-9_-]+)", self.evidence_locator)
            if m:
                return f"lda_registrant:{m.group(1)}"
        return self.source_system


@dataclass(frozen=True, slots=True)
class EntityCard:
    """Normalized publishable entity card fed into Stage 1 blocking and Stage 2 features."""

    card_id: str
    entity_kind: EntityKind
    source_system: str
    source_identifier: str
    canonical_name: str
    normalized_name: str = ""
    entity_id: str | None = None
    legal_form: str | None = None
    state: str | None = None
    city: str | None = None
    zip5: str | None = None
    street_address: str | None = None
    building_address_key: str | None = None
    registered_agent_name: str | None = None
    web_domain: str | None = None
    active_start_year: int | None = None
    active_end_year: int | None = None
    birth_year: int | None = None
    primary_role_or_kind: str = ""
    audience: str = "publishable"
    source_table: str = ""
    non_sensitive_anchors: Mapping[str, frozenset[str]] = field(default_factory=dict)
    alias_names: tuple[str, ...] = ()
    publishable_parents: frozenset[str] = frozenset()
    publishable_hubs: frozenset[str] = frozenset()
    publishable_neighbors: frozenset[str] = frozenset()
    evidence: tuple[FieldEvidence, ...] = ()
    link_degree: int = 0
    priority_domain: bool = False
    evidence_locator: str = ""
    source_sha256: str = ""

    def resolved_normalized_name(self) -> str:
        return (
            self.normalized_name.strip()
            if self.normalized_name.strip()
            else normalize_name(self.canonical_name)
        )

    def resolved_state(self) -> str:
        return re.sub(r"[^A-Z]", "", (self.state or "").upper())[:2]

    def resolved_zip5(self) -> str:
        digits = re.sub(r"[^0-9]", "", self.zip5 or "")
        return digits[:5] if len(digits) >= 5 else ""

    def resolved_building_address_key(self) -> str:
        if self.building_address_key and self.building_address_key.strip():
            return self.building_address_key.strip().upper()
        return canonicalize_building_address_key(
            self.street_address, self.city, self.state
        )

    def resolved_web_domain(self) -> str:
        return canonicalize_web_domain(self.web_domain)

    def resolved_legal_form(self) -> str:
        if self.entity_kind == "person":
            return "person"
        return infer_legal_form(
            self.canonical_name, self.legal_form, self.primary_role_or_kind
        )

    def all_anchor_map(self) -> dict[str, set[str]]:
        out: dict[str, set[str]] = defaultdict(set)
        if self.source_system and self.source_identifier:
            out[self.source_system].add(self.source_identifier)
        for sys_name, vals in self.non_sensitive_anchors.items():
            for v in vals:
                if v:
                    out[sys_name].add(v)
        return out

    def all_evidence(self) -> tuple[FieldEvidence, ...]:
        if self.evidence:
            return self.evidence
        if self.evidence_locator and self.source_sha256:
            return (
                FieldEvidence(
                    field_name="canonical_name",
                    source_system=self.source_system,
                    source_sha256=self.source_sha256,
                    evidence_locator=self.evidence_locator,
                    value=self.canonical_name,
                ),
            )
        return ()


@dataclass(frozen=True, slots=True)
class BlockingConfig:
    """Stage 1 deterministic multi-pass blocking and Block Purging parameters."""

    max_block_size: int = 50
    bm25_top_k: int = 10
    min_rare_token_idf: float = 4.0
    addr_min_token_overlap: float = 0.50
    bm25_k1: float = 1.5
    bm25_b: float = 0.75
    max_neighbor_degree: int = 250
    alpha_clique_mad: float = 2.5
    min_clique_similarity: float = 0.85


@dataclass(frozen=True, slots=True)
class PurgedBlock:
    """Audit record for a block purged by Block Purging (cardinality > 50 or stoplisted key)."""

    pass_name: str
    block_key: str
    cardinality: int
    reason: str


@dataclass(frozen=True, slots=True)
class ExclusionEvent:
    """Audit record for a card or candidate pair dropped by a fail-closed hard exclusion filter."""

    scope: Literal["card", "pair"]
    item_key: str
    reason: str


@dataclass(frozen=True, slots=True)
class CandidatePair:
    """One surviving candidate pair after Stage 1 blocking and hard exclusions."""

    pair_id: str
    left_id: str
    right_id: str
    entity_kind: EntityKind
    blocking_passes: tuple[str, ...]
    blocking_group: str
    has_e1_e2_anchor: bool = False


@dataclass(frozen=True, slots=True)
class BlockingResult:
    """Full output of Stage 1 deterministic blocking, Block Purging, and hard exclusions."""

    admitted_cards: Mapping[str, EntityCard]
    candidates: tuple[CandidatePair, ...]
    purged_blocks: tuple[PurgedBlock, ...]
    excluded_cards: tuple[ExclusionEvent, ...]
    excluded_pairs: tuple[ExclusionEvent, ...]
    token_idf: Mapping[str, float]
    stats: Mapping[str, int]


@dataclass(frozen=True, slots=True)
class PairFeatureRow:
    """Stage 2 feature vector and CohesER context metadata for a candidate pair."""

    pair_id: str
    left_id: str
    right_id: str
    entity_kind: EntityKind
    features: tuple[float, ...]
    feature_map: Mapping[str, float]
    independent_channels: tuple[str, ...]
    blocking_passes: tuple[str, ...]
    blocking_group: str
    has_e1_e2_anchor: bool = False
    is_stoplist_addr_suppressed: bool = False
    base_similarity: float = 0.0


@dataclass(frozen=True, slots=True)
class ContractedSuperRecord:
    """CohesER alpha-Core-Clique medoid super-record preserving all member evidence locators."""

    super_id: str
    medoid_card_id: str
    entity_kind: EntityKind
    member_card_ids: tuple[str, ...]
    preserved_locators: tuple[tuple[str, str], ...]
    min_intra_similarity: float
    block_key: str


@dataclass(frozen=True, slots=True)
class CliqueContractionResult:
    """Output of CohesER alpha-Core-Clique contraction across blocks."""

    super_records: tuple[ContractedSuperRecord, ...]
    card_to_super_id: Mapping[str, str]
    original_card_count: int
    super_record_count: int
    clique_count: int
    contraction_ratio: float


# ---------------------------------------------------------------------------
# Stage 1: Hard Fail-Closed Card & Pair Exclusion Filters
# ---------------------------------------------------------------------------

_PERSON_NORMALIZER = StdlibPersonNameNormalizer()


def check_card_exclusions(card: EntityCard) -> str | None:
    """Return exclusion reason if ``card`` violates any statutory wall, audience, or non-merge rule."""
    # 1. Audience wall: strictly publishable inputs only.
    if card.audience != "publishable":
        return "internal_evidence_only"

    # 2. Layer 1 & 2 statutory walls on source_system, source_table, evidence_locator, and all FieldEvidence.
    for loc in (
        card.source_system,
        card.source_table,
        card.evidence_locator,
        *(ev.source_system for ev in card.evidence),
        *(ev.evidence_locator for ev in card.evidence),
    ):
        wall = matches_statutory_wall_locator(loc)
        if wall is not None:
            return wall

    # 3. Daniel Anderl Judicial Security & Privacy Act wall.
    is_judicial = (
        card.source_system in JUDICIAL_SYSTEMS
        or card.primary_role_or_kind.strip().lower() in JUDICIAL_ROLES
        or bool(set(card.non_sensitive_anchors.keys()) & JUDICIAL_SYSTEMS)
    )
    if is_judicial:
        has_residential_field = bool(
            (card.street_address and card.street_address.strip())
            or (card.building_address_key and card.building_address_key.strip())
            or (card.zip5 and card.zip5.strip())
        )
        if has_residential_field:
            return "daniel_anderl_judicial_pii"
        for text in (
            card.canonical_name,
            card.evidence_locator,
            *card.alias_names,
            *(ev.evidence_locator for ev in card.evidence),
            *(ev.value for ev in card.evidence),
        ):
            if text and JUDICIAL_PII_RE.search(text):
                return "daniel_anderl_judicial_pii"

    # 4. Non-merge key systems cannot serve as entity identity anchors for merging.
    if card.source_system in NON_MERGE_KEY_SYSTEMS_EXTENDED:
        return f"non_merge_key_system:{card.source_system}"

    if not card.resolved_normalized_name():
        return "blank_normalized_name"

    return None


def _canonical_sys_pair(
    entity_kind: str,
    left_sys: str,
    left_id: str,
    right_sys: str,
    right_id: str,
) -> tuple[str, str, str, str, str]:
    a = (left_sys, left_id)
    b = (right_sys, right_id)
    (ls, li), (rs, ri) = (a, b) if a <= b else (b, a)
    return (entity_kind, ls, li, rs, ri)


def _canonical_unordered(a: str, b: str) -> tuple[str, str]:
    return (a, b) if a <= b else (b, a)


def check_pair_hard_exclusions(
    left: EntityCard,
    right: EntityCard,
    *,
    prior_negatives: frozenset[tuple[str, str, str, str, str]] = frozenset(),
    parent_subsidiary_pairs: frozenset[tuple[str, str]] = frozenset(),
    once_per_entity_set: frozenset[str] | None = None,
) -> str | None:
    """Return hard exclusion reason if ``(left, right)`` MUST be dropped before Stage 2."""
    if left.card_id == right.card_id:
        return "self_pair"

    # 1. Cross-kind person <-> organization wall.
    if left.entity_kind != right.entity_kind:
        return "cross_entity_kind"

    # 2. FEC filer wall: political committees & noncommittee filers never merge with corporate orgs.
    left_is_fec = (
        left.primary_role_or_kind in FEC_FILER_KINDS
        or left.source_system == "fec_committee"
    )
    right_is_fec = (
        right.primary_role_or_kind in FEC_FILER_KINDS
        or right.source_system == "fec_committee"
    )
    if left_is_fec != right_is_fec:
        return "fec_filer_wall"

    # 3. Prior active negative judgements (direct system-id pair or attached anchor cross-product).
    left_anchors = left.all_anchor_map()
    right_anchors = right.all_anchor_map()
    if prior_negatives:
        direct_key = _canonical_sys_pair(
            left.entity_kind,
            left.source_system,
            left.source_identifier,
            right.source_system,
            right.source_identifier,
        )
        if direct_key in prior_negatives:
            return "prior_negative_judgement"
        for l_sys, l_vals in left_anchors.items():
            for l_val in l_vals:
                for r_sys, r_vals in right_anchors.items():
                    for r_val in r_vals:
                        if (
                            _canonical_sys_pair(
                                left.entity_kind, l_sys, l_val, r_sys, r_val
                            )
                            in prior_negatives
                        ):
                            return "prior_negative_judgement"

    # 4. guards.once_per_entity_systems() collision check (+ same-state state_charter).
    ope_systems = (
        once_per_entity_set
        if once_per_entity_set is not None
        else frozenset(once_per_entity_systems())
    )
    shared_sys = set(left_anchors.keys()) & set(right_anchors.keys())
    for sys_name in shared_sys:
        if sys_name in ope_systems:
            combined = left_anchors[sys_name] | right_anchors[sys_name]
            if len(combined) > 1:
                return f"once_per_entity_collision:{sys_name}"
        elif sys_name == "state_charter":
            # Two distinct state charters within the same US-XX jurisdiction cannot be one entity.
            by_jur: dict[str, set[str]] = defaultdict(set)
            for val in left_anchors[sys_name] | right_anchors[sys_name]:
                jur = val.split("|", 1)[0] if "|" in val else ""
                by_jur[jur].add(val)
            if any(len(vals) > 1 for vals in by_jur.values()):
                return "once_per_entity_collision:state_charter"

    # 5. CorpFam anti-subsidiary rule (arXiv:2609.04269v1): NEVER merge parent and subsidiary!
    left_refs = {
        left.card_id,
        *([left.entity_id] if left.entity_id else []),
        *(f"{s}:{v}" for s, vals in left_anchors.items() for v in vals),
    }
    right_refs = {
        right.card_id,
        *([right.entity_id] if right.entity_id else []),
        *(f"{s}:{v}" for s, vals in right_anchors.items() for v in vals),
    }
    if (left.publishable_parents & right_refs) or (
        right.publishable_parents & left_refs
    ):
        return "corpfam_parent_subsidiary"
    if parent_subsidiary_pairs:
        for lr in left_refs:
            for rr in right_refs:
                if _canonical_unordered(lr, rr) in parent_subsidiary_pairs:
                    return "corpfam_parent_subsidiary"

    # 6. Person hard cannot-links (generational suffix, explicit middle conflict, impossible birth-year gap).
    if left.entity_kind == "person":
        pn_l = _PERSON_NORMALIZER.normalize(left.canonical_name)
        pn_r = _PERSON_NORMALIZER.normalize(right.canonical_name)
        if pn_l.has_ticket_role_marker or pn_r.has_ticket_role_marker:
            return "person_ticket_role_marker"
        if pn_l.suffix and pn_r.suffix and pn_l.suffix != pn_r.suffix:
            return f"person_suffix_conflict:{pn_l.suffix}_vs_{pn_r.suffix}"
        if pn_l.middle and pn_r.middle:
            if pn_l.middle[0] != pn_r.middle[0]:
                return f"person_middle_initial_conflict:{pn_l.middle[0]}_vs_{pn_r.middle[0]}"
            if (
                len(pn_l.middle) > 1
                and len(pn_r.middle) > 1
                and pn_l.middle != pn_r.middle
            ):
                return f"person_middle_name_conflict:{pn_l.middle}_vs_{pn_r.middle}"
        if left.birth_year is not None and right.birth_year is not None:
            if abs(left.birth_year - right.birth_year) > 2:
                return f"person_birth_year_gap:{left.birth_year}_vs_{right.birth_year}"
        if (
            left.active_start_year is not None
            and left.active_end_year is not None
            and right.active_start_year is not None
            and right.active_end_year is not None
        ):
            span = max(left.active_end_year, right.active_end_year) - min(
                left.active_start_year, right.active_start_year
            )
            if span > 65:
                return f"person_career_span_implausible:{span}"

    return None


def load_prior_negatives_from_parquet(
    path: Path,
    *,
    entity_kind: str | None = None,
    scratch_dir: Path | None = None,
) -> frozenset[tuple[str, str, str, str, str]]:
    """Load unretracted ``judgement = 'negative'`` pairs from ``prior/entity-judgements.parquet`` via DuckDB."""
    path = Path(path)
    if scratch_dir is not None:
        Path(scratch_dir).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        dir=scratch_dir, prefix="er_prior_neg_"
    ) as tmp_dir_str:
        spill_dir = Path(tmp_dir_str) / "spill"
        spill_dir.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(":memory:")
        try:
            con.execute("SET memory_limit = '2GB'")
            con.execute("SET threads = 3")
            con.execute("SET preserve_insertion_order = false")
            con.execute(
                f"SET temp_directory = '{str(spill_dir).replace(chr(39), chr(39) * 2)}'"
            )
            raw = str(path)
            if any(ch in raw for ch in "*?[]"):
                con.register("j_tbl", ds.dataset(path, format="parquet"))
            else:
                con.register("j_tbl", con.read_parquet(raw))
            kind_clause = ""
            params: list[Any] = []
            if entity_kind is not None:
                kind_clause = "AND entity_kind = ?"
                params.append(entity_kind)
            rows = con.execute(
                f"""
                SELECT DISTINCT
                    entity_kind,
                    left_source_system,
                    left_source_identifier,
                    right_source_system,
                    right_source_identifier
                FROM j_tbl
                WHERE retracted_at IS NULL
                  AND judgement = 'negative'
                  AND entity_kind IS NOT NULL
                  AND left_source_system IS NOT NULL
                  AND left_source_identifier IS NOT NULL
                  AND right_source_system IS NOT NULL
                  AND right_source_identifier IS NOT NULL
                  {kind_clause}
                """,
                params,
            ).fetchall()
        finally:
            con.close()
    negatives: set[tuple[str, str, str, str, str]] = set()
    for kind, ls, li, rs, ri in rows:
        k_s, ls_s, li_s, rs_s, ri_s = (
            str(kind),
            str(ls),
            str(li),
            str(rs),
            str(ri),
        )
        if k_s and ls_s and li_s and rs_s and ri_s:
            negatives.add(_canonical_sys_pair(k_s, ls_s, li_s, rs_s, ri_s))
    return frozenset(negatives)


def load_parent_subsidiary_pairs_from_parquet(
    path: Path,
    *,
    entity_identifiers_path: Path | None = None,
    candidate_entity_ids: Collection[str] | None = None,
    candidate_anchors: Collection[tuple[str, str]] | None = None,
    scratch_dir: Path | None = None,
) -> frozenset[tuple[str, str]]:
    """Load ownership/parent-subsidiary pairs via spillable DuckDB (never materializing 22M IDs in Python).

    When ``candidate_entity_ids`` and/or ``candidate_anchors`` are supplied, pushes a ``SEMI JOIN``
    filter inside DuckDB so only pairs touching the active candidate set are returned.
    """
    path = Path(path)
    has_cand_filter = (
        candidate_entity_ids is not None or candidate_anchors is not None
    )
    cand_eids = sorted({str(e) for e in (candidate_entity_ids or ()) if e})
    cand_ancs = sorted(
        {(str(s), str(i)) for s, i in (candidate_anchors or ()) if s and i}
    )
    if has_cand_filter and not cand_eids and not cand_ancs:
        return frozenset()

    if scratch_dir is not None:
        Path(scratch_dir).mkdir(parents=True, exist_ok=True)
    own_in = ", ".join(f"'{p}'" for p in sorted(OWNERSHIP_SUBSIDIARY_PREDICATES))
    with tempfile.TemporaryDirectory(
        dir=scratch_dir, prefix="er_corpfam_"
    ) as tmp_dir_str:
        spill_dir = Path(tmp_dir_str) / "spill"
        spill_dir.mkdir(parents=True, exist_ok=True)
        con = duckdb.connect(":memory:")
        try:
            con.execute("SET memory_limit = '2GB'")
            con.execute("SET threads = 3")
            con.execute("SET preserve_insertion_order = false")
            con.execute(
                f"SET temp_directory = '{str(spill_dir).replace(chr(39), chr(39) * 2)}'"
            )
            raw = str(path)
            if any(ch in raw for ch in "*?[]"):
                con.register("rels", ds.dataset(path, format="parquet"))
            else:
                con.register("rels", con.read_parquet(raw))
            r_cols = {
                str(r[0]).lower() for r in con.execute("DESCRIBE rels").fetchall()
            }

            aud_clause = (
                "AND (audience IS NULL OR audience = 'publishable')"
                if "audience" in r_cols
                else ""
            )
            s_eid_col = (
                "CAST(subject_entity_id AS VARCHAR)"
                if "subject_entity_id" in r_cols
                else "NULL::VARCHAR"
            )
            o_eid_col = (
                "CAST(object_entity_id AS VARCHAR)"
                if "object_entity_id" in r_cols
                else "NULL::VARCHAR"
            )
            s_sys_col = (
                "CAST(subject_system AS VARCHAR)"
                if "subject_system" in r_cols
                else "NULL::VARCHAR"
            )
            s_id_col = (
                "CAST(subject_identifier AS VARCHAR)"
                if "subject_identifier" in r_cols
                else "NULL::VARCHAR"
            )
            o_sys_col = (
                "CAST(object_system AS VARCHAR)"
                if "object_system" in r_cols
                else "NULL::VARCHAR"
            )
            o_id_col = (
                "CAST(object_identifier AS VARCHAR)"
                if "object_identifier" in r_cols
                else "NULL::VARCHAR"
            )

            con.execute(
                f"""
                CREATE TEMP TABLE _own_rels AS
                SELECT DISTINCT
                    {s_eid_col} AS s_eid,
                    {o_eid_col} AS o_eid,
                    {s_sys_col} AS s_sys,
                    {s_id_col} AS s_id,
                    {o_sys_col} AS o_sys,
                    {o_id_col} AS o_id
                FROM rels
                WHERE relationship_type IN ({own_in})
                  {aud_clause}
                """
            )
            if int(con.execute("SELECT COUNT(*) FROM _own_rels").fetchone()[0]) == 0:
                return frozenset()

            if (
                entity_identifiers_path is not None
                and Path(entity_identifiers_path).is_file()
            ):
                id_raw = str(entity_identifiers_path)
                if any(ch in id_raw for ch in "*?[]"):
                    con.register(
                        "b_ids",
                        ds.dataset(Path(entity_identifiers_path), format="parquet"),
                    )
                else:
                    con.register("b_ids", con.read_parquet(id_raw))
                id_cols = {
                    str(r[0]).lower()
                    for r in con.execute("DESCRIBE b_ids").fetchall()
                }
                eid_expr = (
                    "COALESCE(CAST(org_id AS VARCHAR), CAST(person_id AS VARCHAR))"
                    if ("org_id" in id_cols and "person_id" in id_cols)
                    else (
                        "CAST(org_id AS VARCHAR)"
                        if "org_id" in id_cols
                        else "CAST(person_id AS VARCHAR)"
                    )
                )
                # Resolve ONLY anchors appearing in _own_rels (never scanning 22M IDs into Python!).
                con.execute(
                    """
                    CREATE TEMP TABLE _own_ancs AS
                    SELECT DISTINCT s_sys AS sys, s_id AS ident
                    FROM _own_rels WHERE s_sys IS NOT NULL AND s_id IS NOT NULL
                    UNION
                    SELECT DISTINCT o_sys AS sys, o_id AS ident
                    FROM _own_rels WHERE o_sys IS NOT NULL AND o_id IS NOT NULL
                    """
                )
                con.execute(
                    f"""
                    CREATE TEMP TABLE _own_id_map AS
                    SELECT
                        i.source_system AS sys,
                        i.source_identifier AS ident,
                        MIN({eid_expr}) AS eid
                    FROM b_ids AS i
                    SEMI JOIN _own_ancs AS oa
                      ON oa.sys = i.source_system AND oa.ident = i.source_identifier
                    WHERE {eid_expr} IS NOT NULL
                    GROUP BY i.source_system, i.source_identifier
                    """
                )
                resolved_sql = """
                    SELECT
                        COALESCE(r.s_eid, ms.eid) AS s_eid,
                        COALESCE(r.o_eid, mo.eid) AS o_eid,
                        r.s_sys,
                        r.s_id,
                        r.o_sys,
                        r.o_id
                    FROM _own_rels AS r
                    LEFT JOIN _own_id_map AS ms ON ms.sys = r.s_sys AND ms.ident = r.s_id
                    LEFT JOIN _own_id_map AS mo ON mo.sys = r.o_sys AND mo.ident = r.o_id
                """
            else:
                resolved_sql = (
                    "SELECT s_eid, o_eid, s_sys, s_id, o_sys, o_id FROM _own_rels"
                )

            if has_cand_filter:
                filter_clauses: list[str] = []
                if cand_eids:
                    con.register(
                        "_cand_eids",
                        pa.table({"eid": pa.array(cand_eids, type=pa.string())}),
                    )
                    filter_clauses.append(
                        "s_eid IN (SELECT eid FROM _cand_eids) OR o_eid IN (SELECT eid FROM _cand_eids)"
                    )
                if cand_ancs:
                    con.register(
                        "_cand_ancs",
                        pa.table(
                            {
                                "sys": pa.array(
                                    [s for s, _ in cand_ancs], type=pa.string()
                                ),
                                "ident": pa.array(
                                    [i for _, i in cand_ancs], type=pa.string()
                                ),
                            }
                        ),
                    )
                    filter_clauses.append(
                        "EXISTS (SELECT 1 FROM _cand_ancs ca WHERE (ca.sys = s_sys AND ca.ident = s_id) OR (ca.sys = o_sys AND ca.ident = o_id))"
                    )
                where_cand = "WHERE " + " OR ".join(filter_clauses)
                rows = con.execute(
                    f"WITH res AS ({resolved_sql}) SELECT * FROM res {where_cand}"
                ).fetchall()
            else:
                rows = con.execute(resolved_sql).fetchall()
        finally:
            con.close()

    pairs: set[tuple[str, str]] = set()
    for s_eid, o_eid, s_sys, s_id, o_sys, o_id in rows:
        if s_sys and s_id and o_sys and o_id:
            pairs.add(_canonical_unordered(f"{s_sys}:{s_id}", f"{o_sys}:{o_id}"))
        if s_eid and o_eid and str(s_eid) != str(o_eid):
            pairs.add(_canonical_unordered(str(s_eid), str(o_eid)))
    return frozenset(pairs)


# ---------------------------------------------------------------------------
# Stage 1: Hybrid Multi-Pass Blocking + Block Purging
# ---------------------------------------------------------------------------


def _content_tokens(card: EntityCard) -> list[str]:
    norm = strip_legal_suffixes(card.resolved_normalized_name())
    return [tok for tok in norm.split() if tok]


def _is_generic_single_token(
    tokens: Sequence[str], token_idf: Mapping[str, float]
) -> bool:
    if len(tokens) == 0:
        return True
    if len(tokens) == 1:
        tok = tokens[0]
        if tok in GENERIC_SINGLE_TOKENS or len(tok) <= 3:
            return True
        if token_idf.get(tok, 0.0) < 2.5:
            return True
    return False


def _token_overlap_ratio(tokens_a: Sequence[str], tokens_b: Sequence[str]) -> float:
    sa, sb = set(tokens_a), set(tokens_b)
    if not sa or not sb:
        return 0.0
    denom = min(len(sa), len(sb))
    return len(sa & sb) / float(denom)


def _compute_token_idf(cards: Sequence[EntityCard]) -> dict[str, float]:
    """Compute smoothed corpus IDF ``ln((N + 1) / (df + 1)) + 1.0`` over stripped name tokens."""
    n_docs = len(cards)
    if n_docs == 0:
        return {}
    df: Counter[str] = Counter()
    for card in cards:
        for tok in set(_content_tokens(card)):
            df[tok] += 1
    return {
        tok: math.log((n_docs + 1.0) / (cnt + 1.0)) + 1.0 for tok, cnt in df.items()
    }


def _has_shared_e1_e2_anchor(left: EntityCard, right: EntityCard) -> bool:
    """Return True if both cards share an exact non-merge-excluded once_per_entity anchor."""
    ope = frozenset(once_per_entity_systems()) - NON_MERGE_KEY_SYSTEMS_EXTENDED
    la = left.all_anchor_map()
    ra = right.all_anchor_map()
    for sys_name in set(la.keys()) & set(ra.keys()):
        if sys_name in ope and (la[sys_name] & ra[sys_name]):
            return True
    return False


def run_stage1_blocking(
    cards: Sequence[EntityCard],
    *,
    stoplist: StoplistProvider | None = None,
    prior_negatives: frozenset[tuple[str, str, str, str, str]] = frozenset(),
    parent_subsidiary_pairs: frozenset[tuple[str, str]] = frozenset(),
    config: BlockingConfig | None = None,
) -> BlockingResult:
    """Execute Stage 1 hybrid 4-pass blocking, Block Purging (``> 50``), and hard exclusions."""
    cfg = BlockingConfig() if config is None else config
    stop: StoplistProvider = SeedStoplistProvider() if stoplist is None else stoplist
    ope_set = frozenset(once_per_entity_systems())

    admitted: dict[str, EntityCard] = {}
    excluded_cards: list[ExclusionEvent] = []
    for card in sorted(cards, key=lambda c: c.card_id):
        reason = check_card_exclusions(card)
        if reason is not None:
            excluded_cards.append(
                ExclusionEvent(scope="card", item_key=card.card_id, reason=reason)
            )
            continue
        admitted[card.card_id] = card

    card_list = list(admitted.values())
    token_idf = _compute_token_idf(card_list)
    card_tokens: dict[str, list[str]] = {
        c.card_id: _content_tokens(c) for c in card_list
    }
    avg_doc_len = (
        sum(len(toks) for toks in card_tokens.values()) / float(len(card_tokens))
        if card_tokens
        else 1.0
    )

    purged_blocks: list[PurgedBlock] = []
    pair_passes: dict[tuple[str, str], set[str]] = defaultdict(set)
    pair_group: dict[tuple[str, str], str] = {}

    def _emit_from_blocks(
        pass_name: str,
        blocks: Mapping[str, list[str]],
        *,
        pair_filter: Any = None,
    ) -> None:
        for bkey in sorted(blocks):
            members = sorted(set(blocks[bkey]))
            if len(members) < 2:
                continue
            if stop.is_stoplisted_blocking_key(bkey):
                purged_blocks.append(
                    PurgedBlock(
                        pass_name=pass_name,
                        block_key=bkey,
                        cardinality=len(members),
                        reason="stoplisted_blocking_key",
                    )
                )
                continue
            if len(members) > cfg.max_block_size:
                purged_blocks.append(
                    PurgedBlock(
                        pass_name=pass_name,
                        block_key=bkey,
                        cardinality=len(members),
                        reason=f"block_cardinality_gt_{cfg.max_block_size}",
                    )
                )
                continue
            for i in range(len(members)):
                u = members[i]
                for j in range(i + 1, len(members)):
                    v = members[j]
                    if pair_filter is not None and not pair_filter(u, v):
                        continue
                    ek = (u, v) if u < v else (v, u)
                    pair_passes[ek].add(pass_name)
                    pair_group.setdefault(ek, f"{pass_name}:{bkey}")

    # Pass 1: exact normalized_name (legal-suffix stripped) + state (excluding single-token generics).
    pass1_blocks: dict[str, list[str]] = defaultdict(list)
    for c in card_list:
        state = c.resolved_state()
        toks = card_tokens[c.card_id]
        if not state or _is_generic_single_token(toks, token_idf):
            continue
        bkey = f"{c.entity_kind}|{' '.join(toks)}|{state}"
        pass1_blocks[bkey].append(c.card_id)
    _emit_from_blocks("name_state", pass1_blocks)

    # Pass 2: BM25/TF-IDF top-K (K=10) rare name tokens (IDF >= 4.0) + jurisdiction/domain.
    rare_postings: dict[tuple[str, str, str], list[str]] = defaultdict(list)
    card_rare_tokens: dict[str, list[str]] = {}
    for c in card_list:
        rare = [
            t
            for t in card_tokens[c.card_id]
            if token_idf.get(t, 0.0) >= cfg.min_rare_token_idf
        ]
        card_rare_tokens[c.card_id] = rare
        if not rare:
            continue
        jur = c.resolved_state() or c.resolved_web_domain() or "__any__"
        for tok in set(rare):
            rare_postings[(c.entity_kind, jur, tok)].append(c.card_id)

    surviving_postings: dict[tuple[str, str, str], list[str]] = {}
    for pkey in sorted(rare_postings):
        members = sorted(set(rare_postings[pkey]))
        if len(members) > cfg.max_block_size:
            purged_blocks.append(
                PurgedBlock(
                    pass_name="bm25_rare_tokens",
                    block_key=f"rare:{pkey[0]}|{pkey[1]}|{pkey[2]}",
                    cardinality=len(members),
                    reason=f"block_cardinality_gt_{cfg.max_block_size}",
                )
            )
            continue
        if len(members) >= 2:
            surviving_postings[pkey] = members

    for c in card_list:
        rare = card_rare_tokens[c.card_id]
        if not rare:
            continue
        jur = c.resolved_state() or c.resolved_web_domain() or "__any__"
        scores: dict[str, float] = defaultdict(float)
        best_tok: dict[str, str] = {}
        for tok in set(rare):
            members = surviving_postings.get((c.entity_kind, jur, tok))
            if not members:
                continue
            idf = token_idf[tok]
            for other_id in members:
                if other_id == c.card_id:
                    continue
                other_toks = card_tokens[other_id]
                tf = other_toks.count(tok)
                dl = len(other_toks)
                denom = tf + cfg.bm25_k1 * (
                    1.0 - cfg.bm25_b + cfg.bm25_b * (dl / max(avg_doc_len, 1.0))
                )
                bm25_inc = idf * ((tf * (cfg.bm25_k1 + 1.0)) / max(denom, 1e-9))
                scores[other_id] += bm25_inc
                if other_id not in best_tok or idf > token_idf.get(
                    best_tok[other_id], 0.0
                ):
                    best_tok[other_id] = tok
        if scores:
            top_matches = sorted(scores.items(), key=lambda kv: (-kv[1], kv[0]))[
                : cfg.bm25_top_k
            ]
            for other_id, _ in top_matches:
                ek = (
                    (c.card_id, other_id)
                    if c.card_id < other_id
                    else (other_id, c.card_id)
                )
                pair_passes[ek].add("bm25_rare_tokens")
                pair_group.setdefault(
                    ek, f"bm25_rare_tokens:{c.entity_kind}|{jur}|{best_tok[other_id]}"
                )

    # Pass 3: non-stoplisted building_address_key + zip5 + token overlap >= 0.50.
    pass3_blocks: dict[str, list[str]] = defaultdict(list)
    stoplisted_addr_skips = 0
    for c in card_list:
        addr_key = c.resolved_building_address_key()
        zip5 = c.resolved_zip5()
        if not addr_key or not zip5:
            continue
        if (
            is_po_box_or_cmra(c.street_address)
            or stop.is_statutory_agent_address(addr_key)
            or stop.is_statutory_agent_name(c.registered_agent_name)
        ):
            stoplisted_addr_skips += 1
            continue
        # Preserve `addr:<kind>|<street>|<city>|<state>|<zip5>` so stoplist key check works too.
        clean_parts = [p.strip() for p in addr_key.split("|")]
        if len(clean_parts) == 3:
            bkey = f"addr:{c.entity_kind}|{clean_parts[0]}|{clean_parts[1]}|{clean_parts[2]}|{zip5}"
        else:
            bkey = f"addr:{c.entity_kind}|{addr_key}|{zip5}"
        pass3_blocks[bkey].append(c.card_id)
    _emit_from_blocks(
        "non_stoplist_addr_zip",
        pass3_blocks,
        pair_filter=lambda u, v: _token_overlap_ratio(card_tokens[u], card_tokens[v])
        >= cfg.addr_min_token_overlap,
    )

    # Pass 4: canonical non-shared corporate web domain.
    pass4_blocks: dict[str, list[str]] = defaultdict(list)
    for c in card_list:
        dom = c.resolved_web_domain()
        if not dom:
            continue
        bkey = f"{c.entity_kind}|{dom}"
        pass4_blocks[bkey].append(c.card_id)
    _emit_from_blocks("corporate_web_domain", pass4_blocks)

    # Apply hard fail-closed pair exclusions BEFORE Stage 2!
    candidates: list[CandidatePair] = []
    excluded_pairs: list[ExclusionEvent] = []
    for ek in sorted(pair_passes):
        u, v = ek
        left_c = admitted[u]
        right_c = admitted[v]
        excl = check_pair_hard_exclusions(
            left_c,
            right_c,
            prior_negatives=prior_negatives,
            parent_subsidiary_pairs=parent_subsidiary_pairs,
            once_per_entity_set=ope_set,
        )
        pid = f"{u}__{v}"
        if excl is not None:
            excluded_pairs.append(
                ExclusionEvent(scope="pair", item_key=pid, reason=excl)
            )
            continue
        candidates.append(
            CandidatePair(
                pair_id=pid,
                left_id=u,
                right_id=v,
                entity_kind=left_c.entity_kind,
                blocking_passes=tuple(sorted(pair_passes[ek])),
                blocking_group=pair_group[ek],
                has_e1_e2_anchor=_has_shared_e1_e2_anchor(left_c, right_c),
            )
        )

    stats = {
        "input_cards": len(cards),
        "admitted_cards": len(admitted),
        "excluded_cards": len(excluded_cards),
        "purged_blocks": len(purged_blocks),
        "stoplisted_addr_skips": stoplisted_addr_skips,
        "raw_blocked_pairs": len(pair_passes),
        "excluded_pairs": len(excluded_pairs),
        "surviving_candidates": len(candidates),
    }
    return BlockingResult(
        admitted_cards=admitted,
        candidates=tuple(candidates),
        purged_blocks=tuple(purged_blocks),
        excluded_cards=tuple(excluded_cards),
        excluded_pairs=tuple(excluded_pairs),
        token_idf=token_idf,
        stats=stats,
    )


# ---------------------------------------------------------------------------
# Stage 2: Multi-Signal Feature Extraction + CohesER Context
# ---------------------------------------------------------------------------


def _idf_cosine(
    tokens_a: Sequence[str], tokens_b: Sequence[str], token_idf: Mapping[str, float]
) -> float:
    if not tokens_a or not tokens_b:
        return 0.0
    ca, cb = Counter(tokens_a), Counter(tokens_b)
    wa = {t: cnt * token_idf.get(t, 1.0) for t, cnt in ca.items()}
    wb = {t: cnt * token_idf.get(t, 1.0) for t, cnt in cb.items()}
    dot = sum(wa[t] * wb[t] for t in set(wa) & set(wb))
    if dot <= 0.0:
        return 0.0
    na = math.sqrt(sum(v * v for v in wa.values()))
    nb = math.sqrt(sum(v * v for v in wb.values()))
    if na <= 0.0 or nb <= 0.0:
        return 0.0
    return min(1.0, max(0.0, dot / (na * nb)))


def _temporal_overlap(left: EntityCard, right: EntityCard) -> float:
    if (
        left.active_start_year is None
        or left.active_end_year is None
        or right.active_start_year is None
        or right.active_end_year is None
    ):
        return 0.0
    lo_l, hi_l = (
        min(left.active_start_year, left.active_end_year),
        max(left.active_start_year, left.active_end_year),
    )
    lo_r, hi_r = (
        min(right.active_start_year, right.active_end_year),
        max(right.active_start_year, right.active_end_year),
    )
    inter = max(0, min(hi_l, hi_r) - max(lo_l, lo_r) + 1)
    union = max(hi_l, hi_r) - min(lo_l, lo_r) + 1
    if union <= 0:
        return 0.0
    return inter / float(union)


def _alias_memory_match(left: EntityCard, right: EntityCard) -> float:
    """FIRME historical alias/DBA memory match without polluting current canonical names."""
    l_norm = strip_legal_suffixes(left.resolved_normalized_name())
    r_norm = strip_legal_suffixes(right.resolved_normalized_name())
    l_aliases = {
        strip_legal_suffixes(normalize_name(a))
        for a in left.alias_names
        if normalize_name(a)
    }
    r_aliases = {
        strip_legal_suffixes(normalize_name(a))
        for a in right.alias_names
        if normalize_name(a)
    }
    if (l_norm and l_norm in r_aliases) or (r_norm and r_norm in l_aliases):
        return 1.0
    if l_aliases & r_aliases:
        return 1.0
    return 0.0


def _collect_pair_independent_channels(
    left: EntityCard,
    right: EntityCard,
    *,
    name_idf_cosine: float,
    name_exact_norm: float,
    legal_form_compat: float,
    state_match: float,
    zip5_match: float,
    non_stoplist_addr_match: float,
    domain_match: float,
    alias_memory_match: float,
    shared_parents: int,
    shared_hubs: int,
    has_e1_e2_anchor: bool,
    stoplist: StoplistProvider,
) -> tuple[str, ...]:
    """Deduplicate agreeing evidence sources strictly per ``evaluation/lineage.md`` D7.

    Never mints synthetic ``channel:*`` pseudo-sources that bypass D7 deduplication on
    single-lineage pairs (e.g. ``ror + wikidata_org`` sharing an address stays ``1``),
    and requires non-contradictory corroborating attribute agreement before counting
    cross-source issuers as multiple independent corroborating channels.
    """
    raw_sources: list[str] = []
    for card in (left, right):
        evs = card.all_evidence()
        if evs:
            for ev in evs:
                if is_address_or_agent_field(ev.field_name):
                    if stoplist.is_statutory_agent_address(
                        ev.value
                    ) or stoplist.is_statutory_agent_name(ev.value):
                        continue
                raw_sources.append(ev.lineage_source_key)
        else:
            raw_sources.append(card.source_system)

    deduped = deduplicate_lineage_channels(raw_sources)
    if not deduped:
        return ()

    has_strong_corroboration = (
        has_e1_e2_anchor
        or non_stoplist_addr_match >= 1.0
        or domain_match >= 1.0
        or shared_parents > 0
        or shared_hubs > 0
    )
    has_explicit_conflict = (
        state_match < 0.0 or legal_form_compat < 0.0
    ) and not has_strong_corroboration
    if has_explicit_conflict:
        # Conflicting state/legal-form without strong corroboration cannot claim 2 independent channels.
        return (
            deduped[:1] if (name_exact_norm >= 1.0 or name_idf_cosine >= 0.85) else ()
        )

    has_corroboration = (
        has_strong_corroboration
        or zip5_match >= 1.0
        or (
            state_match >= 1.0
            and (
                name_exact_norm >= 1.0
                or name_idf_cosine >= 0.75
                or alias_memory_match >= 1.0
            )
        )
    )
    if not has_corroboration:
        # Bare name-only participation without corroborating signals counts as at most 1 channel.
        return (
            deduped[:1] if (name_exact_norm >= 1.0 or name_idf_cosine >= 0.75) else ()
        )

    return deduped


def compute_neighbor_degrees(cards: Mapping[str, EntityCard]) -> dict[str, int]:
    """Compute publishable neighbor degrees across all admitted cards for LDBC FinBench truncation."""
    deg: Counter[str] = Counter()
    for card in cards.values():
        if card.audience != "publishable":
            continue
        for nbr in card.publishable_neighbors:
            deg[nbr] += 1
    return dict(deg)


def extract_pair_features(
    left: EntityCard,
    right: EntityCard,
    *,
    pair_id: str,
    blocking_passes: tuple[str, ...] = (),
    blocking_group: str = "",
    has_e1_e2_anchor: bool = False,
    token_idf: Mapping[str, float] | None = None,
    neighbor_degrees: Mapping[str, int] | None = None,
    stoplist: StoplistProvider | None = None,
    config: BlockingConfig | None = None,
) -> PairFeatureRow:
    """Compute the 15-feature Stage 2 vector + CohesER publishable neighborhood features for one pair."""
    cfg = BlockingConfig() if config is None else config
    stop: StoplistProvider = SeedStoplistProvider() if stoplist is None else stoplist
    idf = token_idf or {}
    nbr_deg = neighbor_degrees or {}

    l_norm = strip_legal_suffixes(left.resolved_normalized_name())
    r_norm = strip_legal_suffixes(right.resolved_normalized_name())
    l_toks = l_norm.split()
    r_toks = r_norm.split()

    name_idf_cosine = _idf_cosine(l_toks, r_toks, idf)
    name_jaro_winkler = jaro_winkler(l_norm, r_norm)
    name_exact_norm = 1.0 if (l_norm and l_norm == r_norm) else 0.0
    legal_compat = legal_form_compatibility(
        left.resolved_legal_form(), right.resolved_legal_form()
    )

    ls, rs = left.resolved_state(), right.resolved_state()
    if ls and rs:
        state_match = 1.0 if ls == rs else -1.0
    else:
        state_match = 0.0

    # Non-stoplist physical address & zip5 features (FORCED 0.0 on stoplist, PO Box, or either side stoplisted RA!).
    l_addr = left.resolved_building_address_key()
    r_addr = right.resolved_building_address_key()
    addr_stoplisted = (
        is_po_box_or_cmra(left.street_address)
        or is_po_box_or_cmra(right.street_address)
        or stop.is_statutory_agent_address(l_addr)
        or stop.is_statutory_agent_address(r_addr)
        or stop.is_statutory_agent_name(left.registered_agent_name)
        or stop.is_statutory_agent_name(right.registered_agent_name)
    )
    if addr_stoplisted:
        non_stoplist_addr_match = 0.0
        zip5_match = 0.0
    else:
        non_stoplist_addr_match = (
            1.0 if (l_addr and r_addr and l_addr == r_addr) else 0.0
        )
        lz, rz = left.resolved_zip5(), right.resolved_zip5()
        zip5_match = 1.0 if (lz and rz and lz == rz) else 0.0

    ld, rd = left.resolved_web_domain(), right.resolved_web_domain()
    domain_match = 1.0 if (ld and rd and ld == rd) else 0.0

    temporal_overlap = _temporal_overlap(left, right)

    # Rare token Jaccard (tokens at or above rare IDF floor; fallback to median IDF if small fixture).
    if idf:
        rare_floor = (
            min(cfg.min_rare_token_idf, max(idf.values()))
            if max(idf.values()) < cfg.min_rare_token_idf
            else cfg.min_rare_token_idf
        )
    else:
        rare_floor = 0.0
    l_rare = {t for t in l_toks if idf.get(t, rare_floor) >= rare_floor}
    r_rare = {t for t in r_toks if idf.get(t, rare_floor) >= rare_floor}
    rare_union = l_rare | r_rare
    rare_token_jaccard = (
        (len(l_rare & r_rare) / float(len(rare_union))) if rare_union else 0.0
    )

    alias_match = _alias_memory_match(left, right)

    # CohesER publishable-only graph neighborhood features (LDBC FinBench deg <= 250 truncation).
    shared_parents = len(left.publishable_parents & right.publishable_parents)
    shared_hubs = len(left.publishable_hubs & right.publishable_hubs)
    shared_nbrs = left.publishable_neighbors & right.publishable_neighbors
    adamic_adar = 0.0
    for nbr in shared_nbrs:
        deg = nbr_deg.get(nbr, 2)
        if 2 <= deg <= cfg.max_neighbor_degree:
            adamic_adar += 1.0 / math.log(float(deg))

    ind_channels = _collect_pair_independent_channels(
        left,
        right,
        name_idf_cosine=name_idf_cosine,
        name_exact_norm=name_exact_norm,
        legal_form_compat=legal_compat,
        state_match=state_match,
        zip5_match=zip5_match,
        non_stoplist_addr_match=non_stoplist_addr_match,
        domain_match=domain_match,
        alias_memory_match=alias_match,
        shared_parents=shared_parents,
        shared_hubs=shared_hubs,
        has_e1_e2_anchor=has_e1_e2_anchor,
        stoplist=stop,
    )

    fmap = {
        "name_idf_cosine": float(name_idf_cosine),
        "name_jaro_winkler": float(name_jaro_winkler),
        "name_exact_norm": float(name_exact_norm),
        "legal_form_compat": float(legal_compat),
        "state_match": float(state_match),
        "zip5_match": float(zip5_match),
        "non_stoplist_addr_match": float(non_stoplist_addr_match),
        "domain_match": float(domain_match),
        "temporal_overlap_ratio": float(temporal_overlap),
        "rare_token_jaccard": float(rare_token_jaccard),
        "alias_memory_match": float(alias_match),
        "shared_publishable_parent_count": float(min(shared_parents, 10)),
        "shared_publishable_regulator_or_filing_hub": float(min(shared_hubs, 10)),
        "neighborhood_adamic_adar": float(min(adamic_adar, 20.0)),
        "independent_channel_count": float(len(ind_channels)),
    }
    vec = tuple(fmap[name] for name in FEATURE_NAMES)
    # Base card similarity used by CohesER alpha-Core-Clique contraction.
    base_sim = min(
        1.0,
        0.40 * name_idf_cosine
        + 0.25 * name_jaro_winkler
        + 0.10 * name_exact_norm
        + 0.10 * max(0.0, state_match)
        + 0.08 * non_stoplist_addr_match
        + 0.07 * domain_match,
    )
    return PairFeatureRow(
        pair_id=pair_id,
        left_id=left.card_id,
        right_id=right.card_id,
        entity_kind=left.entity_kind,
        features=vec,
        feature_map=fmap,
        independent_channels=ind_channels,
        blocking_passes=blocking_passes,
        blocking_group=blocking_group,
        has_e1_e2_anchor=has_e1_e2_anchor,
        is_stoplist_addr_suppressed=addr_stoplisted,
        base_similarity=base_sim,
    )


def extract_stage2_features(
    blocking_result: BlockingResult,
    *,
    stoplist: StoplistProvider | None = None,
    config: BlockingConfig | None = None,
) -> tuple[PairFeatureRow, ...]:
    """Extract Stage 2 multi-signal + CohesER features for all surviving Stage 1 candidate pairs."""
    cfg = BlockingConfig() if config is None else config
    stop: StoplistProvider = SeedStoplistProvider() if stoplist is None else stoplist
    nbr_deg = compute_neighbor_degrees(blocking_result.admitted_cards)
    rows: list[PairFeatureRow] = []
    for cand in blocking_result.candidates:
        left = blocking_result.admitted_cards[cand.left_id]
        right = blocking_result.admitted_cards[cand.right_id]
        rows.append(
            extract_pair_features(
                left,
                right,
                pair_id=cand.pair_id,
                blocking_passes=cand.blocking_passes,
                blocking_group=cand.blocking_group,
                has_e1_e2_anchor=cand.has_e1_e2_anchor,
                token_idf=blocking_result.token_idf,
                neighbor_degrees=nbr_deg,
                stoplist=stop,
                config=cfg,
            )
        )
    return tuple(rows)


# ---------------------------------------------------------------------------
# CohesER alpha-Core-Clique Contraction (arXiv:2612.06806v1)
# ---------------------------------------------------------------------------


def contract_alpha_core_cliques(
    cards: Mapping[str, EntityCard],
    feature_rows: Sequence[PairFeatureRow],
    *,
    alpha: float = 2.5,
    min_clique_similarity: float = 0.85,
    prior_negatives: frozenset[tuple[str, str, str, str, str]] = frozenset(),
    parent_subsidiary_pairs: frozenset[tuple[str, str]] = frozenset(),
) -> CliqueContractionResult:
    """Contract conflict-free cliques exceeding ``median + alpha * MAD`` into medoid super-records.

    Preserves 100% of member ``(source_sha256, evidence_locator)`` pairs on every super-record.
    """
    ope_set = frozenset(once_per_entity_systems())
    by_block: dict[str, list[PairFeatureRow]] = defaultdict(list)
    for row in feature_rows:
        by_block[row.blocking_group].append(row)

    assigned_cards: set[str] = set()
    super_records: list[ContractedSuperRecord] = []
    card_to_super: dict[str, str] = {}
    clique_count = 0

    for block_key in sorted(by_block):
        block_rows = by_block[block_key]
        sims = [r.base_similarity for r in block_rows]
        if not sims:
            continue
        med = statistics.median(sims)
        mad = statistics.median([abs(s - med) for s in sims])
        # Adaptive CohesER floor: median + alpha * MAD, clamped to [min_clique_similarity, 0.999].
        adaptive_floor = min(0.999, max(min_clique_similarity, med + alpha * mad))

        # Build conflict-free strong-edge adjacency inside this block.
        strong_adj: dict[str, set[str]] = defaultdict(set)
        edge_sim: dict[tuple[str, str], float] = {}
        for r in block_rows:
            if r.left_id in assigned_cards or r.right_id in assigned_cards:
                continue
            if r.base_similarity < adaptive_floor:
                continue
            if (
                r.feature_map["legal_form_compat"] < 0.0
                or r.feature_map["state_match"] < 0.0
            ):
                continue
            excl = check_pair_hard_exclusions(
                cards[r.left_id],
                cards[r.right_id],
                prior_negatives=prior_negatives,
                parent_subsidiary_pairs=parent_subsidiary_pairs,
                once_per_entity_set=ope_set,
            )
            if excl is not None:
                continue
            ek = _canonical_unordered(r.left_id, r.right_id)
            strong_adj[r.left_id].add(r.right_id)
            strong_adj[r.right_id].add(r.left_id)
            edge_sim[ek] = r.base_similarity

        # Deterministic greedy clique extraction (highest degree, then card_id).
        remaining = sorted(
            strong_adj.keys(), key=lambda cid: (-len(strong_adj[cid]), cid)
        )
        used_in_block: set[str] = set()
        for seed in remaining:
            if seed in used_in_block or seed in assigned_cards:
                continue
            clique = [seed]
            candidates = sorted(
                (
                    n
                    for n in strong_adj[seed]
                    if n not in used_in_block and n not in assigned_cards
                ),
                key=lambda cid: (-len(strong_adj[cid]), cid),
            )
            for cand in candidates:
                # Must be strongly adjacent to EVERY current clique member with zero hard conflicts.
                if not all(cand in strong_adj[m] for m in clique):
                    continue
                if any(
                    check_pair_hard_exclusions(
                        cards[cand],
                        cards[m],
                        prior_negatives=prior_negatives,
                        parent_subsidiary_pairs=parent_subsidiary_pairs,
                        once_per_entity_set=ope_set,
                    )
                    is not None
                    for m in clique
                ):
                    continue
                clique.append(cand)
            if len(clique) < 2:
                continue

            clique_sorted = tuple(sorted(clique))
            # Pick medoid: maximum sum of intra-clique similarities (tie-broken by card_id).
            medoid = max(
                clique_sorted,
                key=lambda cid: (
                    sum(
                        edge_sim[_canonical_unordered(cid, other)]
                        for other in clique_sorted
                        if other != cid
                    ),
                    # Invert card_id lexicographically by using tuple comparison below.
                ),
            )
            # Ensure deterministic tie-break on smallest card_id when sums match.
            best_score = sum(
                edge_sim[_canonical_unordered(medoid, other)]
                for other in clique_sorted
                if other != medoid
            )
            medoid = min(
                cid
                for cid in clique_sorted
                if math.isclose(
                    sum(
                        edge_sim[_canonical_unordered(cid, other)]
                        for other in clique_sorted
                        if other != cid
                    ),
                    best_score,
                    abs_tol=1e-12,
                )
            )
            min_sim = min(
                edge_sim[_canonical_unordered(clique_sorted[i], clique_sorted[j])]
                for i in range(len(clique_sorted))
                for j in range(i + 1, len(clique_sorted))
            )

            # Preserve ALL member primary-source (source_sha256, evidence_locator) pairs verbatim!
            locs: set[tuple[str, str]] = set()
            for cid in clique_sorted:
                c = cards[cid]
                for ev in c.all_evidence():
                    if ev.source_sha256 and ev.evidence_locator:
                        locs.add((ev.source_sha256, ev.evidence_locator))
                if c.source_sha256 and c.evidence_locator:
                    locs.add((c.source_sha256, c.evidence_locator))

            super_id = f"clique:{medoid}"
            super_records.append(
                ContractedSuperRecord(
                    super_id=super_id,
                    medoid_card_id=medoid,
                    entity_kind=cards[medoid].entity_kind,
                    member_card_ids=clique_sorted,
                    preserved_locators=tuple(sorted(locs)),
                    min_intra_similarity=min_sim,
                    block_key=block_key,
                )
            )
            clique_count += 1
            for cid in clique_sorted:
                used_in_block.add(cid)
                assigned_cards.add(cid)
                card_to_super[cid] = super_id

    # Singleton super-records for uncontracted cards.
    for cid in sorted(cards):
        if cid in assigned_cards:
            continue
        c = cards[cid]
        locs = {
            (ev.source_sha256, ev.evidence_locator)
            for ev in c.all_evidence()
            if ev.source_sha256 and ev.evidence_locator
        }
        if c.source_sha256 and c.evidence_locator:
            locs.add((c.source_sha256, c.evidence_locator))
        super_records.append(
            ContractedSuperRecord(
                super_id=cid,
                medoid_card_id=cid,
                entity_kind=c.entity_kind,
                member_card_ids=(cid,),
                preserved_locators=tuple(sorted(locs)),
                min_intra_similarity=1.0,
                block_key="",
            )
        )
        card_to_super[cid] = cid

    orig_n = len(cards)
    super_n = len(super_records)
    ratio = (orig_n / float(super_n)) if super_n > 0 else 1.0
    return CliqueContractionResult(
        super_records=tuple(super_records),
        card_to_super_id=card_to_super,
        original_card_count=orig_n,
        super_record_count=super_n,
        clique_count=clique_count,
        contraction_ratio=ratio,
    )


__all__ = [
    "EXCLUDED_SHARED_DOMAINS",
    "FEATURE_NAMES",
    "GENERIC_SINGLE_TOKENS",
    "JUDICIAL_PII_RE",
    "JUDICIAL_ROLES",
    "JUDICIAL_SYSTEMS",
    "LINEAGE_COPY_PAIRS",
    "NON_MERGE_KEY_SYSTEMS_EXTENDED",
    "OWNERSHIP_SUBSIDIARY_PREDICATES",
    "SEED_STATUTORY_AGENT_ADDRESSES",
    "SEED_STATUTORY_AGENT_NAMES",
    "BlockingConfig",
    "BlockingResult",
    "CandidatePair",
    "CliqueContractionResult",
    "ContractedSuperRecord",
    "EntityCard",
    "EntityKind",
    "ExclusionEvent",
    "FieldEvidence",
    "PairFeatureRow",
    "PurgedBlock",
    "SeedStoplistProvider",
    "StoplistProvider",
    "canonicalize_building_address_key",
    "canonicalize_lineage_source",
    "canonicalize_web_domain",
    "check_card_exclusions",
    "check_pair_hard_exclusions",
    "compute_neighbor_degrees",
    "contract_alpha_core_cliques",
    "deduplicate_lineage_channels",
    "extract_pair_features",
    "extract_stage2_features",
    "infer_legal_form",
    "is_address_or_agent_field",
    "is_po_box_or_cmra",
    "jaro_winkler",
    "legal_form_compatibility",
    "load_parent_subsidiary_pairs_from_parquet",
    "load_prior_negatives_from_parquet",
    "matches_statutory_wall_locator",
    "run_stage1_blocking",
    "strip_legal_suffixes",
]
