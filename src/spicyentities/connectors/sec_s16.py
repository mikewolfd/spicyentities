"""SEC Section 16 (15 U.S.C. § 78p) officers & directors connector (Wave 2B).

Implements the ratified ``SEC_SECTION16_OFFICERS_DIRECTORS`` policy over pinned
ACQ-RL4 standing role edges (``rl4_standing_role_edges.parquet``):

1. **4-tier owner classifier** reusing ``spicyentities.sec_owner_kind`` so:
   - ``entity`` (institutional ``sec_registrant`` corporations) -> ``publishable``;
   - ``trust`` (trusts, GRATs, estates, family LPs/foundations -> ``sec_reporting_trust``)
     -> strictly ``internal_evidence_only``;
   - ``person`` (natural-person ``sec_person`` insiders) -> promotes to ``publishable``
     ONLY when holding >= 1 non-self, valid-period ``director_of`` or ``officer_of``
     role at a publishable SEC issuer (and NOT quarantined/retired/rekinded), publishing
     only clean display name (with trailing ``/ST/`` tags stripped into ``label_claim``
     aliases), CIK, and official role metadata (zero residential addresses, SSNs,
     holdings, or trade dollar values);
   - ``unknown`` (held/ambiguous ``e3-s8-owner-kind-held``) -> strictly
     ``internal_evidence_only``, never promoted.
2. **Hard privacy wall for natural-person 10% owners, trusts, and free-text roles:**
   - ``ten_percent_owner_of`` with a ``sec_person`` subject OR ``sec_reporting_trust``
     subject MUST stay ``audience="internal_evidence_only"``, EVEN IF that same person
     is also a publishable officer or director at another company.
   - Institutional ``sec`` -> ``sec`` ``ten_percent_owner_of`` stays ``publishable``.
   - ``insider_other_role_of`` and ``former_insider_role_of`` stay strictly
     ``internal_evidence_only``.
3. **Corroborated revolving-door cross-link:**
   - Cross-links publishable ``sec_person`` profiles to already-publishable
     ``legislator``, ``executive_official``, ``lobbyist``, and ``hearing_witness``
     profiles ONLY via corroborated, non-ambiguous matches emitted into
     ``judgement_or_queue`` (refusing multi-target ties per Wave 1B Addendum #2; zero
     uncorroborated name-only merges; zero Daniel Anderl judicial links).
"""

from __future__ import annotations

import json
import re
from collections import defaultdict
from collections.abc import Mapping, Sequence, Set as AbstractSet
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds

from spicyentities.connector_engine import (
    _NON_IDENTITY_HOLD_CATEGORIES,
    ConnectorEngineError,
    StatutoryWallViolationError,
)
from spicyentities.connector_spec import (
    ENTITY_OBS_SCHEMA,
    ID_CLAIM_SCHEMA,
    JUDGEMENT_OR_QUEUE_SCHEMA,
    LABEL_CLAIM_SCHEMA,
    REL_CLAIM_SCHEMA,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    ExportTier,
    MintTier,
    RawVisualReviewRef,
    StatutoryWallAttestation,
    validate_arrow_table_schema,
    verify_input_pin,
)
from spicyentities.guards import CONTRIBUTION_TABLE_PATTERNS, DISCLOSURE_TABLE_PATTERNS
from spicyentities.names import normalize_name
from spicyentities.relationships import (
    ORG_TOKENS,
    RL4_ASSERTER,
    RL4_EDGES,
    RL4_ISSUERS,
    RL4_METHOD,
    WEAK_ORG_MARKERS,
    mention_identifier,
)
from spicyentities.rulings import S8_CONFIRMED_PERSONS, S8_REKINDED
from spicyentities.sec_owner_kind import (
    INTERNAL,
    KIND_CORP,
    KIND_SLASH_PERSON,
    KIND_TRUST,
    PUBLISHABLE,
    RL4_STANDING_EDGES_SHA256,
    US_STATE_POSTAL_CODES,
    classify_sec_owner,
    has_trust_or_family_marker,
    rl4_owner_org_classification,
)

# ---------------------------------------------------------------------------
# Policy Constants & Vocabularies
# ---------------------------------------------------------------------------

SEC_SECTION16_OFFICERS_DIRECTORS = "owner-sec-section16-officers-directors@2026-12-23"
SEC_S16_CROSSLINK_METHOD = "sec-s16-civic-crosslink@v1"
SEC_S16_CROSSLINK_CATEGORY = "sec-s16-civic-crosslink-review"
SEC_S16_CROSSLINK_RULING = "sec-s16-civic-crosslink-review"
SEC_S16_EXISTING_MERGE_CATEGORY = "sec-s16-existing-merge-2int"
SEC_S16_EXISTING_MERGE_RULING = "sec-s16-existing-merge-2int"
SEC_S16_BIO_PIN_KEY = "sec-s16-bio-corroboration"

OwnerTier = Literal["entity", "trust", "person", "unknown"]

_CIK_RE = re.compile(r"^\d{10}$")
_ORG_TOKENS_RE = re.compile(ORG_TOKENS, re.IGNORECASE)
_WEAK_ORG_MARKERS_RE = re.compile(WEAK_ORG_MARKERS, re.IGNORECASE)
_SLASH_STATE_SUFFIX_RE = re.compile(r"\s*/([A-Za-z]{2})/?$", re.IGNORECASE)
_OTHER_POINTER_RE = re.compile(r"see (remark|footnote|explanation|attached|exhibit|note)", re.IGNORECASE)
_OTHER_FORMER_RE = re.compile(r"former|retired|resigned|ceased", re.IGNORECASE)

_PII_FORBIDDEN_TEXT_RE = re.compile(
    r"(?i)(\b(?:home\s+address|residential\s+address|street\s+address|ssn|social\s+security|"
    r"date\s+of\s+birth|dob\s*[:=]|personal_phone)\b"
    r"|[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}"
    r"|\b\d{3}-\d{2}-\d{4}\b)"
)
_FORBIDDEN_RL4_COLUMNS: frozenset[str] = frozenset({
    "rptowner_street1",
    "rptowner_street2",
    "rptowner_city",
    "rptowner_state",
    "rptowner_zipcode",
    "street1",
    "street2",
    "home_address",
    "residential_address",
    "ssn",
    "shares_owned",
    "transaction_shares",
    "transaction_price",
    "trade_value_usd",
    "holdings_usd",
})

_CIVIC_CROSSLINK_ROLES: frozenset[str] = frozenset({
    "legislator",
    "executive_official",
    "lobbyist",
    "hearing_witness",
    "witness",
})
_JUDICIAL_ROLES: frozenset[str] = frozenset({"judge", "non_article_iii_judge"})
_JUDICIAL_SYSTEMS: frozenset[str] = frozenset({"fjc", "courtlistener_person", "scdb_justice"})
_CORROBORATING_ORG_REL_TYPES: frozenset[str] = frozenset({
    "testified_representing",
    "lobbied_for",
    "lobbyist_at",
    "appointed_to",
    "former_official_of",
    "director_of",
    "officer_of",
})

_HONORIFIC_TOKENS: frozenset[str] = frozenset({
    "mr",
    "mrs",
    "ms",
    "miss",
    "dr",
    "hon",
    "honorable",
    "rep",
    "sen",
    "senator",
    "representative",
    "amb",
    "ambassador",
    "gen",
    "adm",
    "gov",
    "governor",
    "prof",
    "professor",
    "rev",
    "sir",
    "esq",
    "md",
    "phd",
    "ph",
    "jd",
    "cpa",
    "cfa",
    "mba",
    "rn",
    "do",
    "dds",
})
_SUFFIX_TOKENS: frozenset[str] = frozenset({"jr", "sr", "ii", "iii", "iv", "v", "vi"})
_SURNAME_PARTICLES: frozenset[str] = frozenset({
    "de",
    "del",
    "della",
    "di",
    "da",
    "du",
    "la",
    "le",
    "st",
    "van",
    "von",
    "der",
    "den",
    "mc",
    "mac",
})
_RARE_SURNAME_MAX_FREQ = 3

# ---------------------------------------------------------------------------
# DuckDB & Glob-Safe Parquet Helpers
# ---------------------------------------------------------------------------


def _connect_bounded_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 3")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    return con


def _register_parquet_safe(con: duckdb.DuckDBPyConnection, view_name: str, path: Path) -> None:
    """Register a Parquet file or directory safely even when path contains glob metacharacters."""
    resolved = Path(path)
    if resolved.is_dir():
        con.register(view_name, ds.dataset(resolved, format="parquet", partitioning="hive"))
        return
    raw = str(resolved)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(resolved, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def _like_matches_any(value: str, patterns: Sequence[str]) -> bool:
    norm = value.lower().replace("-", "_")
    for pat in patterns:
        parts = [
            ".*" if ch == "%" else ("." if ch == "_" else re.escape(ch))
            for ch in pat.lower().replace("-", "_")
        ]
        if re.fullmatch("".join(parts), norm):
            return True
    return False


def _enforce_input_pin_statutory_wall(pin: ConnectorInputPin, *, connector_name: str) -> None:
    p = Path(pin.path)
    candidates = [pin.system, p.stem, p.name, *p.parts]
    for cand in candidates:
        if _like_matches_any(cand, CONTRIBUTION_TABLE_PATTERNS):
            raise StatutoryWallViolationError(
                f"Connector {connector_name!r}: 52 U.S.C. 30111(a)(4) statutory wall refuses input {cand!r}"
            )
        if _like_matches_any(cand, DISCLOSURE_TABLE_PATTERNS):
            raise StatutoryWallViolationError(
                f"Connector {connector_name!r}: 5 U.S.C. 13107 statutory wall refuses input {cand!r}"
            )


# ---------------------------------------------------------------------------
# Name Cleaning & Person-Name Parsing
# ---------------------------------------------------------------------------


def strip_sec_state_suffix(name: str) -> tuple[str, str | None]:
    """Strip a trailing SEC EDGAR `/ST/` or `/ST` state disambiguation tag.

    Returns ``(clean_display_name, raw_alias_or_none)``. ``raw_alias_or_none`` is
    non-None iff a valid US state/territory tag was stripped and the stripped name
    is non-empty.
    """
    raw = (name or "").strip()
    if not raw:
        return "", None
    match = _SLASH_STATE_SUFFIX_RE.search(raw)
    if not match:
        return raw, None
    code = match.group(1).upper()
    if code not in US_STATE_POSTAL_CODES:
        return raw, None
    cleaned = raw[: match.start()].strip()
    if not cleaned:
        return raw, None
    return cleaned, raw


@dataclass(frozen=True, slots=True)
class ParsedPersonName:
    """Normalized structural person name used for conservative cross-linking."""

    first: str
    middle: str  # empty string if absent
    last: str
    suffix: str  # empty string if absent

    @property
    def first_last(self) -> tuple[str, str]:
        return (self.first, self.last)


def _strip_affixes(tokens: list[str]) -> tuple[list[str], str]:
    cleaned = [t for t in tokens if t and t not in _HONORIFIC_TOKENS]
    suffix = ""
    while cleaned and cleaned[-1] in _SUFFIX_TOKENS:
        if not suffix:
            suffix = cleaned[-1]
        cleaned.pop()
    while cleaned and cleaned[0] in _HONORIFIC_TOKENS:
        cleaned.pop(0)
    return cleaned, suffix


def _is_comma_trailing_affix(raw_name: str) -> bool:
    """Return True when text after the comma contains only suffixes/credentials (e.g. ``'John Smith, Jr.'``)."""
    if "," not in raw_name:
        return False
    after_toks = normalize_name(raw_name.split(",", 1)[1]).split()
    return bool(after_toks) and all(
        t in _SUFFIX_TOKENS or t in _HONORIFIC_TOKENS or t in ("d", "m", "j") for t in after_toks
    )


def parse_person_name_western(raw_name: str) -> ParsedPersonName | None:
    """Parse ``First [Middle...] Last [Suffix]`` or ``Last, First [Middle...] [Suffix]``."""
    cleaned_raw, _ = strip_sec_state_suffix(raw_name)
    if not cleaned_raw:
        return None
    if "," in cleaned_raw and not _is_comma_trailing_affix(cleaned_raw):
        parts = [p.strip() for p in cleaned_raw.split(",", 1)]
        last_toks, last_suffix = _strip_affixes(normalize_name(parts[0]).split())
        rest_toks, rest_suffix = _strip_affixes(normalize_name(parts[1]).split())
        suffix = rest_suffix or last_suffix
        if not last_toks or not rest_toks:
            return None
        first = rest_toks[0]
        middle = " ".join(rest_toks[1:]) if len(rest_toks) > 1 else ""
        last = " ".join(last_toks)
        if len(first) < 2 or len(last) < 2:
            return None
        return ParsedPersonName(first=first, middle=middle, last=last, suffix=suffix)

    toks, suffix = _strip_affixes(normalize_name(cleaned_raw).split())
    if len(toks) < 2:
        return None
    first = toks[0]
    if len(toks) >= 3 and toks[-2] in _SURNAME_PARTICLES:
        last = f"{toks[-2]} {toks[-1]}"
        middle = " ".join(toks[1:-2])
    else:
        last = toks[-1]
        middle = " ".join(toks[1:-1])
    if len(first) < 2 or len(last) < 2:
        return None
    return ParsedPersonName(first=first, middle=middle, last=last, suffix=suffix)


def parse_sec_owner_name_candidates(raw_name: str) -> tuple[ParsedPersonName, ...]:
    """Return candidate parsed person names for an SEC EDGAR ``RPTOWNERNAME``.

    SEC EDGAR usually formats natural persons as ``LAST FIRST [MIDDLE] [SUFFIX]``
    (without comma), though ``LAST, FIRST [MIDDLE]`` and ``FIRST [MIDDLE] LAST``
    also appear. Comma-separated ``LAST, FIRST`` names yield one unambiguous parse;
    trailing-suffix commas (``FIRST LAST, JR.``) and unpunctuated names yield SEC
    order and Western order candidates so any cross-order collision with two
    distinct people is detected as a multi-target tie.
    """
    cleaned_raw, _ = strip_sec_state_suffix(raw_name)
    if not cleaned_raw:
        return ()
    if "," in cleaned_raw and not _is_comma_trailing_affix(cleaned_raw):
        parsed = parse_person_name_western(cleaned_raw)
        return (parsed,) if parsed is not None else ()

    toks, suffix = _strip_affixes(normalize_name(cleaned_raw).split())
    if len(toks) < 2:
        return ()

    candidates: list[ParsedPersonName] = []
    # Primary SEC EDGAR format: LAST FIRST [MIDDLE...] [SUFFIX]
    if len(toks) >= 3 and toks[0] in _SURNAME_PARTICLES:
        sec_last = f"{toks[0]} {toks[1]}"
        sec_first = toks[2]
        sec_mid = " ".join(toks[3:])
    else:
        sec_last = toks[0]
        sec_first = toks[1]
        sec_mid = " ".join(toks[2:])
    if len(sec_first) >= 2 and len(sec_last) >= 2:
        candidates.append(ParsedPersonName(first=sec_first, middle=sec_mid, last=sec_last, suffix=suffix))

    # Secondary Western format: FIRST [MIDDLE...] LAST [SUFFIX]
    western = parse_person_name_western(cleaned_raw)
    if western is not None and western not in candidates:
        candidates.append(western)
    return tuple(candidates)


def middle_and_suffix_compatibility(
    left: ParsedPersonName,
    right: ParsedPersonName,
) -> tuple[bool, bool, bool]:
    """Evaluate ``(is_compatible, exact_full_middle, exact_suffix_match)``.

    Fail-closed rules:
    - Conflicting generational suffixes (e.g. ``jr`` vs ``sr`` or ``ii`` vs ``iii``) -> incompatible.
    - If one side carries a generational suffix and the other lacks one -> ``exact_suffix_match = False``
      (never eligible for Rule (i) auto-proposal, preventing parent/child false merges).
    - Conflicting middle initials or incompatible full middle names (e.g. ``alan`` vs ``arthur``) -> incompatible.
    """
    if left.first != right.first or left.last != right.last:
        return False, False, False

    if left.suffix and right.suffix:
        if left.suffix != right.suffix:
            return False, False, False
        exact_suffix = True
    elif not left.suffix and not right.suffix:
        exact_suffix = True
    else:
        # One side carries Jr/Sr/II/III and the other omits it: cannot auto-merge!
        exact_suffix = False

    lm = left.middle.split()[0] if left.middle else ""
    rm = right.middle.split()[0] if right.middle else ""
    if lm and rm:
        if lm == rm:
            return True, len(lm) >= 2, exact_suffix
        if (len(lm) == 1 and rm.startswith(lm)) or (len(rm) == 1 and lm.startswith(rm)):
            return True, False, exact_suffix
        return False, False, False
    return True, False, exact_suffix


# ---------------------------------------------------------------------------
# 4-Tier Owner Classifier (Reusing spicyentities.sec_owner_kind)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SecS16OwnerDecision:
    """4-tier fail-closed classification for one SEC Section 16 reporting owner CIK."""

    owner_cik: str
    tier: OwnerTier  # entity | trust | person | unknown
    canonical_name: str
    raw_alias: str | None
    entity_kind: str | None  # organization | person | None
    source_system: str | None  # sec | sec_person | None
    org_kind: str | None  # sec_registrant | sec_reporting_trust | None
    base_audience: str  # publishable | internal_evidence_only
    reason: str


def classify_sec_s16_owner(
    owner_cik: str,
    owner_names: Sequence[str],
    rel_types: Sequence[str],
    *,
    known_issuer_ciks: AbstractSet[str],
    known_sec_org_ciks: AbstractSet[str],
    known_trust_org_ciks: AbstractSet[str] = frozenset(),
) -> SecS16OwnerDecision:
    """Classify an SEC reporting owner into the 4 fail-closed tiers ``entity|trust|person|unknown``.

    Reuses ``spicyentities.sec_owner_kind`` (``has_trust_or_family_marker``,
    ``rl4_owner_org_classification``, ``classify_sec_owner``) plus ``rulings.S8_REKINDED``,
    ``rulings.S8_CONFIRMED_PERSONS``, and ``relationships.ORG_TOKENS`` / ``WEAK_ORG_MARKERS``.
    """
    cik = (owner_cik or "").strip()
    cleaned_names = tuple(sorted({(n or "").strip() for n in owner_names if (n or "").strip()}))
    cleaned_rels = tuple(sorted({(r or "").strip() for r in rel_types if (r or "").strip()}))
    canonical_raw = cleaned_names[-1] if cleaned_names else ""

    if not _CIK_RE.fullmatch(cik) or not cleaned_names:
        return SecS16OwnerDecision(
            owner_cik=cik,
            tier="unknown",
            canonical_name=canonical_raw,
            raw_alias=None,
            entity_kind=None,
            source_system=None,
            org_kind=None,
            base_audience=INTERNAL,
            reason="invalid_cik_or_blank_name",
        )

    # Tier 1 (STRICT FAIL-CLOSED PRECEDENCE): Known base sec_reporting_trust OR Trust / GRAT /
    # Estate / Family private vehicle. Evaluated FIRST before ORG_TOKENS / classify_sec_owner so
    # base trusts without literal "Trust"/"Family" words (e.g. "Private Holding Co") NEVER leak!
    if cik in known_trust_org_ciks or any(has_trust_or_family_marker(n) for n in cleaned_names):
        return SecS16OwnerDecision(
            owner_cik=cik,
            tier="trust",
            canonical_name=canonical_raw,
            raw_alias=None,
            entity_kind="organization",
            source_system="sec",
            org_kind=KIND_TRUST,
            base_audience=INTERNAL,
            reason=(
                "known_base_trust_org"
                if cik in known_trust_org_ciks
                else "trust_grat_estate_or_family_vehicle"
            ),
        )

    # P1-3: Owner-confirmed natural persons (rulings.S8_CONFIRMED_PERSONS) classify directly as
    # tier="person" right after Tier 1 trust checks instead of falling into sec_owner_kind held/unknown.
    if cik in S8_CONFIRMED_PERSONS:
        clean_name, raw_alias = strip_sec_state_suffix(canonical_raw)
        return SecS16OwnerDecision(
            owner_cik=cik,
            tier="person",
            canonical_name=clean_name,
            raw_alias=raw_alias,
            entity_kind="person",
            source_system="sec_person",
            org_kind=None,
            base_audience=INTERNAL,
            reason="confirmed_natural_person_s8",
        )

    # Known owner-rekinded institutional organizations or strong ORG_TOKENS (already trust-checked above).
    if cik in S8_REKINDED or any(_ORG_TOKENS_RE.search(n) for n in cleaned_names):
        org_kind, audience = rl4_owner_org_classification(canonical_raw)
        tier: OwnerTier = "trust" if org_kind == KIND_TRUST else "entity"
        return SecS16OwnerDecision(
            owner_cik=cik,
            tier=tier,
            canonical_name=canonical_raw,
            raw_alias=None,
            entity_kind="organization",
            source_system="sec",
            org_kind=org_kind,
            base_audience=audience,
            reason="s8_rekinded_or_strong_org_token",
        )

    # Ambiguous or known-org candidate -> delegate verbatim to sec_owner_kind.classify_sec_owner().
    is_known_org = cik in known_issuer_ciks or cik in known_sec_org_ciks
    needs_owner_kind_triage = (
        is_known_org
        or len(cleaned_names) > 1
        or any(_WEAK_ORG_MARKERS_RE.search(n) for n in cleaned_names)
    )
    if needs_owner_kind_triage:
        res = classify_sec_owner(
            cik,
            cleaned_names,
            cleaned_rels,
            known_issuer_ciks=known_issuer_ciks,
            known_sec_org_ciks=known_sec_org_ciks,
        )
        if res.classification == KIND_TRUST:
            return SecS16OwnerDecision(
                owner_cik=cik,
                tier="trust",
                canonical_name=res.canonical_name or canonical_raw,
                raw_alias=None,
                entity_kind="organization",
                source_system="sec",
                org_kind=KIND_TRUST,
                base_audience=INTERNAL,
                reason=f"sec_owner_kind:{res.reason}",
            )
        if res.classification == KIND_CORP:
            return SecS16OwnerDecision(
                owner_cik=cik,
                tier="entity",
                canonical_name=res.canonical_name or canonical_raw,
                raw_alias=None,
                entity_kind="organization",
                source_system="sec",
                org_kind=KIND_CORP,
                base_audience=PUBLISHABLE,
                reason=f"sec_owner_kind:{res.reason}",
            )
        if res.classification == KIND_SLASH_PERSON:
            clean_name, raw_alias = strip_sec_state_suffix(res.canonical_name or canonical_raw)
            return SecS16OwnerDecision(
                owner_cik=cik,
                tier="person",
                canonical_name=clean_name,
                raw_alias=raw_alias,
                entity_kind="person",
                source_system="sec_person",
                org_kind=None,
                base_audience=INTERNAL,
                reason=f"sec_owner_kind:{res.reason}",
            )
        # KIND_HELD (`e3-s8-owner-kind-held`) -> unknown, NEVER promoted to publishable!
        return SecS16OwnerDecision(
            owner_cik=cik,
            tier="unknown",
            canonical_name=res.canonical_name or canonical_raw,
            raw_alias=None,
            entity_kind=None,
            source_system=None,
            org_kind=None,
            base_audience=INTERNAL,
            reason=f"sec_owner_kind:{res.reason}",
        )

    # Clean single-name natural person (no org/weak markers, valid 10-digit CIK).
    clean_name, raw_alias = strip_sec_state_suffix(canonical_raw)
    return SecS16OwnerDecision(
        owner_cik=cik,
        tier="person",
        canonical_name=clean_name,
        raw_alias=raw_alias,
        entity_kind="person",
        source_system="sec_person",
        org_kind=None,
        base_audience=INTERNAL,
        reason="clean_natural_person",
    )


def _classify_other_role(role_details: Sequence[str] | None) -> tuple[str | None, str | None]:
    """Apply E3 section 5 bucketing for SEC Form 3/4/5 'other' roles."""
    cleaned = sorted({(r or "").strip() for r in (role_details or ()) if (r or "").strip()})
    joined = "; ".join(cleaned)
    if not joined.strip(" '"):
        return None, None  # Bucket B (blank) -> held
    if _OTHER_POINTER_RE.search(joined):
        return None, None  # Bucket B (pointer to remarks) -> held
    if _OTHER_FORMER_RE.search(joined):
        return "former_insider_role_of", joined  # Bucket C
    return "insider_other_role_of", joined  # Bucket A


def _clean_role_detail(role_details: Sequence[str] | None) -> str | None:
    cleaned = sorted({
        (r or "").strip()
        for r in (role_details or ())
        if (r or "").strip() and not _PII_FORBIDDEN_TEXT_RE.search(r or "")
    })
    return "; ".join(cleaned) if cleaned else None


# ---------------------------------------------------------------------------
# Base Snapshot Index Loader (DuckDB-backed)
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class _BaseCivicState:
    publishable_issuer_ciks: set[str]
    known_sec_org_ciks: set[str]
    known_trust_org_ciks: set[str]
    known_nonpub_sec_org_ciks: set[str]
    issuer_cik_to_org_id: dict[str, str]
    quarantined_sec_person_ciks: set[str]
    existing_sec_person_ciks: set[str]
    sec_person_cik_to_person_id: dict[str, str]
    person_ids_with_sec_person: set[str]
    existing_sec_org_ciks: set[str]
    # All active publishable spine people (for collision detection across ALL roles)
    all_pub_people_by_fl: dict[tuple[str, str], dict[str, list[ParsedPersonName]]]
    surname_freq: dict[str, int]
    # Eligible civic cross-link targets (legislator, executive_official, lobbyist, hearing_witness)
    civic_people: dict[str, dict[str, Any]]
    # Existing negative judgements & open holds
    active_negative_pairs: set[tuple[str, str, str, str]]
    active_negative_entity_ids_by_sec_cik: dict[str, set[str]]
    open_held_keys: set[tuple[str, str]]


def _load_base_civic_state(ctx: ConnectorContext) -> _BaseCivicState:
    con = _connect_bounded_duckdb()
    try:
        required = ("linked/organizations", "linked/people", "linked/entity-identifiers")
        for alias in required:
            if alias not in ctx.base_tables:
                raise ConnectorEngineError(f"sec_s16 requires base table {alias!r}")

        _register_parquet_safe(con, "b_orgs", ctx.base_tables["linked/organizations"])
        _register_parquet_safe(con, "b_people", ctx.base_tables["linked/people"])
        _register_parquet_safe(con, "b_ids", ctx.base_tables["linked/entity-identifiers"])

        has_redirects = "linked/entity-redirects" in ctx.base_tables
        if has_redirects:
            _register_parquet_safe(con, "b_redirects", ctx.base_tables["linked/entity-redirects"])
        else:
            con.execute(
                "CREATE TEMP TABLE b_redirects (superseded_id VARCHAR, entity_kind VARCHAR, current_id VARCHAR)"
            )

        has_labels = "linked/entity-labels" in ctx.base_tables
        if has_labels:
            _register_parquet_safe(con, "b_labels", ctx.base_tables["linked/entity-labels"])
        else:
            con.execute(
                "CREATE TEMP TABLE b_labels (entity_id VARCHAR, label_kind VARCHAR, label VARCHAR, entity_kind VARCHAR, valid_from DATE, valid_through DATE)"
            )

        has_rels = "linked/entity-relationships" in ctx.base_tables
        if has_rels:
            _register_parquet_safe(con, "b_rels", ctx.base_tables["linked/entity-relationships"])
        else:
            con.execute(
                "CREATE TEMP TABLE b_rels (relationship_type VARCHAR, subject_system VARCHAR, subject_identifier VARCHAR, object_system VARCHAR, object_identifier VARCHAR)"
            )

        has_rq = "linked/review-queue" in ctx.base_tables
        if has_rq:
            _register_parquet_safe(con, "b_rq", ctx.base_tables["linked/review-queue"])
        else:
            con.execute(
                "CREATE TEMP TABLE b_rq (entity_kind VARCHAR, left_source_system VARCHAR, left_source_identifier VARCHAR, right_source_system VARCHAR, right_source_identifier VARCHAR, disposition VARCHAR)"
            )

        has_jdg = "linked/entity-judgements" in ctx.base_tables
        if has_jdg:
            _register_parquet_safe(con, "b_jdg", ctx.base_tables["linked/entity-judgements"])
        else:
            con.execute(
                "CREATE TEMP TABLE b_jdg (entity_kind VARCHAR, left_source_system VARCHAR, left_source_identifier VARCHAR, right_source_system VARCHAR, right_source_identifier VARCHAR, judgement VARCHAR, retracted_at TIMESTAMPTZ)"
            )

        as_of_iso = ctx.as_of.isoformat()

        # 1. SEC issuer & org CIKs in base (redirect-aware, preserving org_kind & audience walls!).
        sec_org_rows = con.execute(
            """
            SELECT
                i.source_identifier AS cik,
                COALESCE(r.current_id, i.org_id) AS org_id,
                o.org_kind,
                o.status,
                o.audience AS org_audience,
                i.audience AS id_audience,
                (i.valid_from IS NULL OR i.valid_from <= CAST(? AS DATE))
                  AND (i.valid_through IS NULL OR i.valid_through >= CAST(? AS DATE)) AS is_current_id
            FROM b_ids AS i
            LEFT JOIN b_redirects AS r ON r.superseded_id = i.org_id
            JOIN b_orgs AS o ON o.org_id = COALESCE(r.current_id, i.org_id)
            WHERE i.entity_kind = 'organization' AND i.source_system = 'sec'
            """,
            [as_of_iso, as_of_iso],
        ).fetchall()

        publishable_issuer_ciks: set[str] = set()
        known_sec_org_ciks: set[str] = set()
        known_trust_org_ciks: set[str] = set()
        known_nonpub_sec_org_ciks: set[str] = set()
        issuer_cik_to_org_id: dict[str, str] = {}
        existing_sec_org_ciks: set[str] = set()
        for cik, org_id, org_kind, status, org_aud, id_aud, is_curr_id in sec_org_rows:
            existing_sec_org_ciks.add(cik)
            if org_kind == KIND_TRUST:
                known_trust_org_ciks.add(cik)
                known_nonpub_sec_org_ciks.add(cik)
                continue
            if status in ("active", "inactive"):
                issuer_cik_to_org_id[cik] = org_id
                if org_aud == PUBLISHABLE and id_aud == PUBLISHABLE and is_curr_id:
                    known_sec_org_ciks.add(cik)
                    publishable_issuer_ciks.add(cik)
                else:
                    known_nonpub_sec_org_ciks.add(cik)

        # 2. Existing sec_person CIKs and quarantined/retired sec_person CIKs.
        sec_person_rows = con.execute(
            """
            SELECT
                i.source_identifier AS cik,
                COALESCE(r.current_id, i.person_id) AS person_id,
                p.status,
                (i.valid_from IS NULL OR i.valid_from <= CAST(? AS DATE))
                  AND (i.valid_through IS NULL OR i.valid_through >= CAST(? AS DATE)) AS is_current_id
            FROM b_ids AS i
            LEFT JOIN b_redirects AS r ON r.superseded_id = i.person_id
            LEFT JOIN b_people AS p ON p.person_id = COALESCE(r.current_id, i.person_id)
            WHERE i.entity_kind = 'person' AND i.source_system = 'sec_person'
            """,
            [as_of_iso, as_of_iso],
        ).fetchall()
        existing_sec_person_ciks: set[str] = set()
        sec_person_cik_to_person_id: dict[str, str] = {}
        person_ids_with_sec_person: set[str] = set()
        quarantined_sec_person_ciks: set[str] = set()
        for cik, pid, status, is_curr_id in sec_person_rows:
            existing_sec_person_ciks.add(cik)
            if pid:
                sec_person_cik_to_person_id[cik] = pid
                if is_curr_id:
                    person_ids_with_sec_person.add(pid)
            if status not in ("active", "inactive") or not is_curr_id:
                quarantined_sec_person_ciks.add(cik)

        # Open held review-queue rows.
        open_held_keys: set[tuple[str, str]] = set()
        for lsys, lid, rsys, rid in con.execute(
            """
            SELECT left_source_system, left_source_identifier, right_source_system, right_source_identifier
            FROM b_rq
            WHERE entity_kind = 'person' AND disposition = 'held'
            """
        ).fetchall():
            if lsys and lid:
                open_held_keys.add((lsys, lid))
                if lsys == "sec_person":
                    quarantined_sec_person_ciks.add(lid)
            if rsys and rid:
                open_held_keys.add((rsys, rid))
                if rsys == "sec_person":
                    quarantined_sec_person_ciks.add(rid)

        # 3. Surname corpus frequency across ALL active/inactive people in base.
        surname_freq: dict[str, int] = defaultdict(int)
        for (cname,) in con.execute(
            "SELECT canonical_name FROM b_people WHERE status IN ('active', 'inactive')"
        ).fetchall():
            parsed = parse_person_name_western(cname or "")
            if parsed is not None:
                surname_freq[parsed.last] += 1

        # 4. Identify judicial people (Daniel Anderl exclusion).
        judicial_person_ids: set[str] = {
            r[0]
            for r in con.execute(
                """
                SELECT DISTINCT COALESCE(r.current_id, i.person_id) AS person_id
                FROM b_ids AS i
                LEFT JOIN b_redirects AS r ON r.superseded_id = i.person_id
                WHERE i.entity_kind = 'person'
                  AND i.source_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
                UNION
                SELECT person_id FROM b_people
                WHERE primary_role IN ('judge', 'non_article_iii_judge')
                """
            ).fetchall()
        }

        # 5. All active publishable people (primary anchors + labels) for collision checks + civic targets.
        pub_people_rows = con.execute(
            """
            SELECT
                p.person_id,
                p.canonical_name,
                p.primary_role,
                i.source_system AS anchor_system,
                i.source_identifier AS anchor_identifier
            FROM b_people AS p
            JOIN b_ids AS i
              ON i.person_id = p.person_id
             AND i.entity_kind = 'person'
             AND i.is_primary = TRUE
             AND i.audience = 'publishable'
             AND (i.valid_from IS NULL OR i.valid_from <= CAST(? AS DATE))
             AND (i.valid_through IS NULL OR i.valid_through >= CAST(? AS DATE))
            WHERE p.status IN ('active', 'inactive') AND p.audience = 'publishable'
            """,
            [as_of_iso, as_of_iso],
        ).fetchall()

        labels_by_person: dict[str, list[str]] = defaultdict(list)
        for pid, lbl in con.execute(
            """
            SELECT entity_id, label
            FROM b_labels
            WHERE entity_kind = 'person'
              AND label_kind IN ('canonical', 'alias', 'former', 'short')
              AND (valid_from IS NULL OR valid_from <= CAST(? AS DATE))
              AND (valid_through IS NULL OR valid_through >= CAST(? AS DATE))
            """,
            [as_of_iso, as_of_iso],
        ).fetchall():
            if lbl:
                labels_by_person[pid].append(lbl)

        # Corroborated organization ties per person_id from base linked/entity-relationships.
        person_org_ties: dict[str, set[str]] = defaultdict(set)
        rel_rows = con.execute(
            """
            WITH p_idx AS (
                SELECT i.source_system, i.source_identifier, COALESCE(r.current_id, i.person_id) AS person_id
                FROM b_ids AS i
                LEFT JOIN b_redirects AS r ON r.superseded_id = i.person_id
                WHERE i.entity_kind = 'person'
            ),
            o_idx AS (
                SELECT i.source_system, i.source_identifier, COALESCE(r.current_id, i.org_id) AS org_id
                FROM b_ids AS i
                LEFT JOIN b_redirects AS r ON r.superseded_id = i.org_id
                WHERE i.entity_kind = 'organization'
            )
            SELECT DISTINCT p.person_id, o.org_id
            FROM b_rels AS rel
            JOIN p_idx AS p
              ON p.source_system = rel.subject_system AND p.source_identifier = rel.subject_identifier
            JOIN o_idx AS o
              ON o.source_system = rel.object_system AND o.source_identifier = rel.object_identifier
            WHERE rel.relationship_type IN (
                'testified_representing', 'lobbied_for', 'lobbyist_at',
                'appointed_to', 'former_official_of', 'director_of', 'officer_of'
            )
            """
        ).fetchall()
        for pid, oid in rel_rows:
            person_org_ties[pid].add(oid)

        all_pub_people_by_fl: dict[tuple[str, str], dict[str, list[ParsedPersonName]]] = defaultdict(
            lambda: defaultdict(list)
        )
        civic_people: dict[str, dict[str, Any]] = {}

        for pid, cname, role, anchor_sys, anchor_id in pub_people_rows:
            raw_names = [cname, *labels_by_person.get(pid, ())]
            parsed_set: list[ParsedPersonName] = []
            for rn in raw_names:
                p = parse_person_name_western(rn)
                if p is not None and p not in parsed_set:
                    parsed_set.append(p)
            for p in parsed_set:
                all_pub_people_by_fl[p.first_last][pid].append(p)

            if (
                role in _CIVIC_CROSSLINK_ROLES
                and pid not in judicial_person_ids
                and anchor_sys not in _JUDICIAL_SYSTEMS
                and anchor_sys != "sec_person"
            ):
                civic_people[pid] = {
                    "person_id": pid,
                    "canonical_name": cname,
                    "primary_role": role,
                    "anchor_system": anchor_sys,
                    "anchor_identifier": anchor_id,
                    "parsed_names": tuple(parsed_set),
                    "org_ties": frozenset(person_org_ties.get(pid, ())),
                }

        # 6. Unretracted negative judgements touching sec_person or civic people.
        active_negative_pairs: set[tuple[str, str, str, str]] = set()
        active_negative_entity_ids_by_sec_cik: dict[str, set[str]] = defaultdict(set)
        neg_rows = con.execute(
            """
            WITH p_idx AS (
                SELECT i.source_system, i.source_identifier, COALESCE(r.current_id, i.person_id) AS person_id
                FROM b_ids AS i
                LEFT JOIN b_redirects AS r ON r.superseded_id = i.person_id
                WHERE i.entity_kind = 'person'
            )
            SELECT
                j.left_source_system, j.left_source_identifier,
                j.right_source_system, j.right_source_identifier,
                pl.person_id AS left_pid, pr.person_id AS right_pid
            FROM b_jdg AS j
            LEFT JOIN p_idx AS pl
              ON pl.source_system = j.left_source_system AND pl.source_identifier = j.left_source_identifier
            LEFT JOIN p_idx AS pr
              ON pr.source_system = j.right_source_system AND pr.source_identifier = j.right_source_identifier
            WHERE j.entity_kind = 'person' AND j.retracted_at IS NULL AND j.judgement = 'negative'
            """
        ).fetchall()
        for lsys, lid, rsys, rid, lpid, rpid in neg_rows:
            active_negative_pairs.add((lsys, lid, rsys, rid))
            active_negative_pairs.add((rsys, rid, lsys, lid))
            if lsys == "sec_person" and rpid:
                active_negative_entity_ids_by_sec_cik[lid].add(rpid)
            if rsys == "sec_person" and lpid:
                active_negative_entity_ids_by_sec_cik[rid].add(lpid)

        return _BaseCivicState(
            publishable_issuer_ciks=publishable_issuer_ciks,
            known_sec_org_ciks=known_sec_org_ciks,
            known_trust_org_ciks=known_trust_org_ciks,
            known_nonpub_sec_org_ciks=known_nonpub_sec_org_ciks,
            issuer_cik_to_org_id=issuer_cik_to_org_id,
            quarantined_sec_person_ciks=quarantined_sec_person_ciks,
            existing_sec_person_ciks=existing_sec_person_ciks,
            sec_person_cik_to_person_id=sec_person_cik_to_person_id,
            person_ids_with_sec_person=person_ids_with_sec_person,
            existing_sec_org_ciks=existing_sec_org_ciks,
            all_pub_people_by_fl=all_pub_people_by_fl,
            surname_freq=surname_freq,
            civic_people=civic_people,
            active_negative_pairs=active_negative_pairs,
            active_negative_entity_ids_by_sec_cik=active_negative_entity_ids_by_sec_cik,
            open_held_keys=open_held_keys,
        )
    finally:
        con.close()


# ---------------------------------------------------------------------------
# Default Attestation & Visual Review Receipt
# ---------------------------------------------------------------------------


def _default_sec_s16_attestation() -> StatutoryWallAttestation:
    return StatutoryWallAttestation(
        excludes_52_usc_30111_a_4=True,
        excludes_5_usc_13107=True,
        excludes_daniel_anderl_pii=True,
        ein_never_merge_key=True,
        private_individuals_internal=True,
        notes=(
            "Ratified Section 16 (15 U.S.C. § 78p) officers & directors only; private natural-person "
            "10% owners and sec_reporting_trust/family vehicles stay strictly internal_evidence_only; "
            "zero residential addresses, SSNs, holdings, or trade dollar values read or emitted."
        ),
    )


def _default_sec_s16_visual_ref() -> RawVisualReviewRef:
    return RawVisualReviewRef(
        ticket_id="ss-sec-s16-wave2b",
        review_doc_path="evaluation/visual-reviews/acq-rl4-visual-review.md",
        original_path="acquisitions/ACQ-RL4/out/rl4_standing_role_edges.parquet",
        original_sha256=RL4_STANDING_EDGES_SHA256,
        locator_or_page="2025q4..2026q3 SUBMISSION.tsv & REPORTINGOWNER.tsv (15 sampled rows + full audit)",
        viewed_image_path="evaluation/visual-reviews/acq-rl4-sample.png",
        sample_limits="15 hand-read raw TSV rows across 2025q4, 2026q2, 2026q3 plus full vocabulary/join checks.",
        disposition="valid",
    )


# ---------------------------------------------------------------------------
# SecSection16Connector
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SecSection16Connector:
    """Declarative Wave 2B connector implementing ratified Section 16 (15 U.S.C. § 78p) policy."""

    name: str = "sec_s16"
    version: str = "1.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier1_minted"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=_default_sec_s16_attestation
    )
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=_default_sec_s16_visual_ref)
    lineage_entry_ref: str = "evaluation/lineage.md#sec-section16-officers-directors"
    identifier_systems: tuple[str, ...] = (
        "sec_person",
        "sec",
        "bioguide",
        "lda_lobbyist",
        "ct_witness_appearance",
        "senate_nomination",
    )
    relationship_types: tuple[str, ...] = (
        "director_of",
        "officer_of",
        "ten_percent_owner_of",
        "insider_other_role_of",
        "former_insider_role_of",
    )
    asserters: tuple[str, ...] = (RL4_ASSERTER,)
    edges_pin_key: str = RL4_EDGES
    issuers_pin_key: str = RL4_ISSUERS
    bio_corroboration_pin_key: str = SEC_S16_BIO_PIN_KEY
    input_pins: Mapping[str, ConnectorInputPin] = field(default_factory=dict)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        effective_pins: dict[str, ConnectorInputPin] = {**self.input_pins, **ctx.input_pins}
        if self.edges_pin_key not in effective_pins:
            raise ConnectorEngineError(
                f"Connector {self.name!r} requires input pin {self.edges_pin_key!r} in ctx.input_pins"
            )

        edges_pin = effective_pins[self.edges_pin_key]
        _enforce_input_pin_statutory_wall(edges_pin, connector_name=self.name)
        edges_sha, _ = verify_input_pin(edges_pin)
        used_pins: list[ConnectorInputPin] = [edges_pin]

        issuers_pin = effective_pins.get(self.issuers_pin_key)
        if issuers_pin is not None:
            _enforce_input_pin_statutory_wall(issuers_pin, connector_name=self.name)
            verify_input_pin(issuers_pin)
            used_pins.append(issuers_pin)

        bio_pin = effective_pins.get(self.bio_corroboration_pin_key)
        bio_sha: str | None = None
        if bio_pin is not None:
            _enforce_input_pin_statutory_wall(bio_pin, connector_name=self.name)
            bio_sha, _ = verify_input_pin(bio_pin)
            used_pins.append(bio_pin)

        base_state = _load_base_civic_state(ctx)

        con = _connect_bounded_duckdb()
        try:
            _register_parquet_safe(con, "rl4_edges", edges_pin.path)

            # Fail-closed column inspection: never consume residential address/holdings/trade tables.
            edge_cols = {
                str(r[0]).lower()
                for r in con.execute("DESCRIBE rl4_edges").fetchall()
            }
            if forbidden_cols := sorted(edge_cols & _FORBIDDEN_RL4_COLUMNS):
                raise StatutoryWallViolationError(
                    f"Connector {self.name!r}: forbidden PII/holdings/trade columns present: {forbidden_cols}"
                )

            known_issuer_ciks = set(base_state.publishable_issuer_ciks)
            if issuers_pin is not None:
                _register_parquet_safe(con, "rl4_issuers", issuers_pin.path)
                for (icik,) in con.execute("SELECT DISTINCT source_identifier FROM rl4_issuers").fetchall():
                    if (
                        icik
                        and _CIK_RE.fullmatch(icik)
                        and icik not in base_state.known_trust_org_ciks
                        and icik not in base_state.known_nonpub_sec_org_ciks
                    ):
                        known_issuer_ciks.add(icik)

            # Aggregate owner names and role types per reporting owner CIK (excluding self-edges).
            owner_agg_rows = con.execute(
                """
                SELECT
                    subject_identifier AS owner_cik,
                    list(DISTINCT owner_name ORDER BY owner_name) AS owner_names,
                    list(DISTINCT relationship_type ORDER BY relationship_type) AS rel_types
                FROM rl4_edges
                WHERE NOT COALESCE(self_edge, FALSE)
                GROUP BY subject_identifier
                ORDER BY subject_identifier
                """
            ).fetchall()

            # Read standing edges strictly projecting non-PII standing role columns.
            raw_edge_rows = con.execute(
                """
                SELECT
                    subject_identifier,
                    relationship_type,
                    object_identifier,
                    owner_name,
                    role_details,
                    first_seen,
                    last_seen,
                    first_filed,
                    last_filed,
                    form3_stated_start,
                    observation_count,
                    evidence_accessions,
                    asserted_by_quarters,
                    COALESCE(self_edge, FALSE) AS self_edge,
                    COALESCE(no_usable_period, FALSE) AS no_usable_period
                FROM rl4_edges
                WHERE NOT COALESCE(self_edge, FALSE)
                ORDER BY subject_identifier, object_identifier, relationship_type
                """
            ).fetchall()

            # Optional Rule (ii) issuer-specific biographical/Wikidata corroboration table.
            bio_corroborations: dict[tuple[str, str, str], str] = {}
            if bio_pin is not None:
                _register_parquet_safe(con, "bio_corr", bio_pin.path)
                for bcik, tsys, tid, bsource in con.execute(
                    """
                    SELECT sec_person_cik, target_system, target_identifier, corroboration_source
                    FROM bio_corr
                    WHERE NULLIF(TRIM(sec_person_cik), '') IS NOT NULL
                      AND NULLIF(TRIM(target_system), '') IS NOT NULL
                      AND NULLIF(TRIM(target_identifier), '') IS NOT NULL
                    """
                ).fetchall():
                    bio_corroborations[(bcik.strip(), tsys.strip(), tid.strip())] = (
                        (bsource or "biographical_corroboration").strip()
                    )
        finally:
            con.close()

        # Step 1: Run 4-tier classification on every reporting owner CIK.
        decisions: dict[str, SecS16OwnerDecision] = {}
        for owner_cik, owner_names, rel_types in owner_agg_rows:
            decisions[owner_cik] = classify_sec_s16_owner(
                owner_cik,
                owner_names or (),
                rel_types or (),
                known_issuer_ciks=known_issuer_ciks,
                known_sec_org_ciks=base_state.known_sec_org_ciks,
                known_trust_org_ciks=base_state.known_trust_org_ciks,
            )

        # Step 2: Determine which tier="person" (`sec_person`) owners hold >= 1 qualifying
        # officer_of or director_of role at a publishable SEC issuer, and collect their issuer org_ids.
        qualifying_pub_officers_directors: set[str] = set()
        sec_person_issuer_org_ids: dict[str, set[str]] = defaultdict(set)
        valid_edges: list[dict[str, Any]] = []

        for (
            owner_cik,
            raw_rel_type,
            issuer_cik,
            _owner_name,
            role_details,
            first_seen,
            last_seen,
            first_filed,
            last_filed,
            form3_stated_start,
            observation_count,
            evidence_accessions,
            asserted_by_quarters,
            self_edge,
            no_usable_period,
        ) in raw_edge_rows:
            if self_edge or no_usable_period:
                continue
            if not _CIK_RE.fullmatch(owner_cik or "") or not _CIK_RE.fullmatch(issuer_cik or ""):
                continue
            if owner_cik == issuer_cik:
                continue

            dec = decisions.get(owner_cik)
            if dec is None or dec.tier == "unknown" or dec.source_system is None or dec.entity_kind is None:
                continue

            valid_from = form3_stated_start if form3_stated_start is not None else first_seen
            valid_through = last_seen
            if valid_from is None or valid_through is None or valid_from > valid_through:
                continue
            obs_cnt = int(observation_count) if observation_count is not None else 0
            if obs_cnt < 1:
                continue

            if raw_rel_type == "other":
                landed_type, clean_detail = _classify_other_role(role_details)
                if landed_type is None:
                    continue
            elif raw_rel_type in ("director_of", "officer_of", "ten_percent_owner_of"):
                landed_type = raw_rel_type
                clean_detail = _clean_role_detail(role_details)
            else:
                continue

            issuer_is_pub = issuer_cik in base_state.publishable_issuer_ciks
            if (
                dec.tier == "person"
                and landed_type in ("director_of", "officer_of")
                and issuer_is_pub
                and owner_cik not in base_state.quarantined_sec_person_ciks
                and not _PII_FORBIDDEN_TEXT_RE.search(dec.canonical_name)
            ):
                qualifying_pub_officers_directors.add(owner_cik)
                if issuer_org_id := base_state.issuer_cik_to_org_id.get(issuer_cik):
                    sec_person_issuer_org_ids[owner_cik].add(issuer_org_id)

            acc_list = sorted({str(a) for a in (evidence_accessions or ()) if a})
            q_list = sorted({str(q) for q in (asserted_by_quarters or ()) if q})
            locator_payload = {
                "owner_cik": owner_cik,
                "issuer_cik": issuer_cik,
                "relationship": raw_rel_type,
                "accessions": len(acc_list),
                "first_accession": acc_list[0] if acc_list else None,
                "last_accession": acc_list[-1] if acc_list else None,
                "quarters": q_list,
            }
            valid_edges.append({
                "owner_cik": owner_cik,
                "decision": dec,
                "relationship_type": landed_type,
                "issuer_cik": issuer_cik,
                "issuer_is_pub": issuer_is_pub,
                "valid_from": valid_from,
                "valid_through": valid_through,
                "validity_basis": "stated" if form3_stated_start is not None else "observed_span",
                "first_observed_on": first_filed,
                "last_observed_on": last_filed,
                "observation_count": obs_cnt,
                "role_detail": clean_detail,
                "evidence_locator": (
                    f"sec-dera:insider_transactions_form345@sha256:{edges_sha}#"
                    + json.dumps(locator_payload, separators=(",", ":"), sort_keys=True)
                ),
            })

        # Step 3: Corroborated revolving-door cross-link (`sec_person` <-> publishable civic spine people).
        # Computed BEFORE emitting entity_obs so new Rule (i)/(ii) cross-linked sec_person CIKs attach
        # directly onto the matched civic spine entity via id_claim (avoiding a separate entity_obs and
        # ensuring guard:positive-judgement-applied sees both sides on the SAME entity_id!).
        id_claim_rows, jq_rows, attached_sec_person_ciks = self._build_civic_crosslinks(
            ctx=ctx,
            decisions=decisions,
            qualifying_pub_ciks=qualifying_pub_officers_directors,
            sec_person_issuer_org_ids=sec_person_issuer_org_ids,
            base_state=base_state,
            bio_corroborations=bio_corroborations,
            edges_sha=edges_sha,
            bio_sha=bio_sha,
        )

        # Step 4: Emit entity_obs and label_claim.
        entity_obs_rows: list[dict[str, Any]] = []
        label_claim_rows: list[dict[str, Any]] = []

        for cik in sorted(decisions):
            dec = decisions[cik]
            if dec.tier == "unknown" or dec.source_system is None or dec.entity_kind is None:
                continue
            if _PII_FORBIDDEN_TEXT_RE.search(dec.canonical_name):
                continue

            if dec.tier == "person":
                audience = PUBLISHABLE if cik in qualifying_pub_officers_directors else INTERNAL
                role_or_kind = "sec_insider"
            elif dec.tier == "trust":
                # HARD PRIVACY WALL: trusts, GRATs, estates, and family vehicles ALWAYS stay internal.
                audience = INTERNAL
                role_or_kind = KIND_TRUST
            elif cik in base_state.known_nonpub_sec_org_ciks:
                audience = INTERNAL
                role_or_kind = KIND_CORP
            else:
                audience = PUBLISHABLE
                role_or_kind = KIND_CORP

            norm_name = normalize_name(dec.canonical_name)
            if not norm_name:
                continue

            # P0-2: Skip standalone entity_obs when this new sec_person CIK is attached onto an
            # existing publishable civic spine entity via id_claim (both sides share one entity_id!).
            if not (dec.tier == "person" and cik in attached_sec_person_ciks):
                ruling_tag = (
                    f";audience_ruling={SEC_SECTION16_OFFICERS_DIRECTORS}"
                    if dec.tier == "person" and audience == PUBLISHABLE
                    else ""
                )
                entity_obs_rows.append({
                    "obs_key": f"sec_s16:{dec.source_system}:{cik}",
                    "entity_kind": dec.entity_kind,
                    "anchor_system": dec.source_system,
                    "anchor_identifier": cik,
                    "canonical_name": dec.canonical_name,
                    "normalized_name": norm_name,
                    "role_or_kind": role_or_kind,
                    "parent_anchor_system": None,
                    "parent_anchor_identifier": None,
                    "state": None,
                    "country": None,
                    "birth_year": None,
                    "status": "active",
                    "audience": audience,
                    "mint_tier": "tier1_minted",
                    "source_sha256": edges_sha,
                    "evidence_locator": f"rl4_standing_role_edges.parquet#owner_cik={cik}{ruling_tag}",
                })

            if dec.tier == "person" and dec.raw_alias and dec.raw_alias != dec.canonical_name:
                label_claim_rows.append({
                    "entity_kind": "person",
                    "anchor_system": "sec_person",
                    "anchor_identifier": cik,
                    "label_kind": "alias",
                    "label": dec.raw_alias,
                    "tenure": 0,
                    "valid_from": None,
                    "valid_through": None,
                    "source_sha256": edges_sha,
                })

        # Step 5: Emit rel_claim with fail-closed audience wall.
        rel_claim_rows: list[dict[str, Any]] = []
        trust_ciks = {cik for cik, d in decisions.items() if d.tier == "trust"} | base_state.known_trust_org_ciks
        for edge in valid_edges:
            dec = edge["decision"]
            owner_cik = edge["owner_cik"]
            rel_type = edge["relationship_type"]
            issuer_is_pub = edge["issuer_is_pub"]
            owner_is_nonpub_org = owner_cik in base_state.known_nonpub_sec_org_ciks or owner_cik in trust_ciks

            if rel_type in ("insider_other_role_of", "former_insider_role_of"):
                edge_audience = INTERNAL
            elif rel_type == "ten_percent_owner_of":
                # HARD PRIVACY WALL: natural-person sec_person AND trust/family-vehicle 10% owners
                # ALWAYS stay internal_evidence_only, EVEN IF the same person is an officer/director elsewhere!
                if dec.tier == "entity" and dec.source_system == "sec" and not owner_is_nonpub_org and issuer_is_pub:
                    edge_audience = PUBLISHABLE
                else:
                    edge_audience = INTERNAL
            elif rel_type in ("director_of", "officer_of"):
                if dec.tier == "person":
                    edge_audience = (
                        PUBLISHABLE
                        if (owner_cik in qualifying_pub_officers_directors and issuer_is_pub)
                        else INTERNAL
                    )
                elif dec.tier == "entity" and not owner_is_nonpub_org:
                    edge_audience = PUBLISHABLE if issuer_is_pub else INTERNAL
                else:
                    edge_audience = INTERNAL
            else:
                edge_audience = INTERNAL

            rel_claim_rows.append({
                "relationship_type": rel_type,
                "subject_kind": dec.entity_kind,
                "subject_system": dec.source_system,
                "subject_identifier": owner_cik,
                "subject_mention_text": None,
                "object_kind": "organization",
                "object_system": "sec",
                "object_identifier": edge["issuer_cik"],
                "object_mention_text": None,
                "valid_from": edge["valid_from"],
                "valid_through": edge["valid_through"],
                "validity_basis": edge["validity_basis"],
                "first_observed_on": edge["first_observed_on"],
                "last_observed_on": edge["last_observed_on"],
                "observation_count": edge["observation_count"],
                "role_detail": edge["role_detail"],
                "asserted_by": RL4_ASSERTER,
                "method_version": RL4_METHOD,
                "evidence_locator": edge["evidence_locator"],
                "assertion_basis": "publisher_stated",
                "audience": edge_audience,
                "source_sha256": edges_sha,
            })

        # Materialize strictly typed Arrow tables.
        entity_obs_tbl = (
            pa.Table.from_pylist(entity_obs_rows, schema=ENTITY_OBS_SCHEMA)
            if entity_obs_rows
            else ENTITY_OBS_SCHEMA.empty_table()
        )
        id_claim_tbl = (
            pa.Table.from_pylist(id_claim_rows, schema=ID_CLAIM_SCHEMA)
            if id_claim_rows
            else ID_CLAIM_SCHEMA.empty_table()
        )
        rel_claim_tbl = (
            pa.Table.from_pylist(rel_claim_rows, schema=REL_CLAIM_SCHEMA)
            if rel_claim_rows
            else REL_CLAIM_SCHEMA.empty_table()
        )
        label_claim_tbl = (
            pa.Table.from_pylist(label_claim_rows, schema=LABEL_CLAIM_SCHEMA)
            if label_claim_rows
            else LABEL_CLAIM_SCHEMA.empty_table()
        )
        jq_tbl = (
            pa.Table.from_pylist(jq_rows, schema=JUDGEMENT_OR_QUEUE_SCHEMA)
            if jq_rows
            else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
        )

        # Step 6: Fail-closed privacy wall self-check BEFORE returning!
        self._assert_section16_privacy_invariants(
            entity_obs=entity_obs_tbl,
            rel_claim=rel_claim_tbl,
            trust_ciks=trust_ciks,
        )
        for tbl_name, tbl, schema in (
            ("entity_obs", entity_obs_tbl, ENTITY_OBS_SCHEMA),
            ("id_claim", id_claim_tbl, ID_CLAIM_SCHEMA),
            ("rel_claim", rel_claim_tbl, REL_CLAIM_SCHEMA),
            ("label_claim", label_claim_tbl, LABEL_CLAIM_SCHEMA),
            ("judgement_or_queue", jq_tbl, JUDGEMENT_OR_QUEUE_SCHEMA),
        ):
            validate_arrow_table_schema(tbl, schema, label=f"{self.name}.{tbl_name}")

        return ConnectorOutput(
            entity_obs=entity_obs_tbl,
            id_claim=id_claim_tbl,
            rel_claim=rel_claim_tbl,
            label_claim=label_claim_tbl,
            judgement_or_queue=jq_tbl,
            source_pins=tuple(used_pins),
        )

    def _build_civic_crosslinks(
        self,
        *,
        ctx: ConnectorContext,
        decisions: Mapping[str, SecS16OwnerDecision],
        qualifying_pub_ciks: AbstractSet[str],
        sec_person_issuer_org_ids: Mapping[str, AbstractSet[str]],
        base_state: _BaseCivicState,
        bio_corroborations: Mapping[tuple[str, str, str], str],
        edges_sha: str,
        bio_sha: str | None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]], set[str]]:
        created_at = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)
        actor = f"connector:{self.name}@{self.version}"

        # Phase A: Gather compatible candidates per publishable sec_person CIK.
        # Check collisions against ALL active publishable spine people (every role!),
        # and also detect reverse multi-source collisions (>= 2 sec_person CIKs -> same person_id).
        cik_candidates: dict[str, dict[str, tuple[ParsedPersonName, bool, bool]]] = {}
        cik_all_pub_hits: dict[str, set[str]] = defaultdict(set)
        pid_to_ciks: dict[str, set[str]] = defaultdict(set)

        for cik in sorted(qualifying_pub_ciks):
            if ("sec_person", cik) in base_state.open_held_keys:
                continue
            dec = decisions[cik]
            parsed_cands = parse_sec_owner_name_candidates(dec.canonical_name)
            if not parsed_cands:
                continue

            compat_civic: dict[str, tuple[ParsedPersonName, bool, bool]] = {}
            for sec_parsed in parsed_cands:
                fl_bucket = base_state.all_pub_people_by_fl.get(sec_parsed.first_last)
                if not fl_bucket:
                    continue
                for pid, target_parses in fl_bucket.items():
                    best_compat = False
                    best_exact_mid = False
                    best_exact_suf = False
                    for tp in target_parses:
                        ok, exact_mid, exact_suf = middle_and_suffix_compatibility(sec_parsed, tp)
                        if ok:
                            best_compat = True
                            best_exact_mid = best_exact_mid or exact_mid
                            best_exact_suf = best_exact_suf or exact_suf
                    if not best_compat:
                        continue
                    cik_all_pub_hits[cik].add(pid)
                    if pid in base_state.civic_people:
                        prev = compat_civic.get(pid)
                        if prev is None or (best_exact_mid and not prev[1]):
                            compat_civic[pid] = (sec_parsed, best_exact_mid, best_exact_suf)

            if compat_civic:
                cik_candidates[cik] = compat_civic
                for pid in compat_civic:
                    pid_to_ciks[pid].add(cik)

        id_claim_rows: list[dict[str, Any]] = []
        jq_rows: list[dict[str, Any]] = []
        attached_sec_person_ciks: set[str] = set()

        for cik in sorted(cik_candidates):
            compat_civic = cik_candidates[cik]
            all_hits = cik_all_pub_hits[cik]
            # P0-3: Key held cross-link review_queue items on a person_mention handle so
            # sec_person:cik stays free to mint as its own standalone publishable officer/director!
            crosslink_handle = mention_identifier("sec-s16-crosslink", cik)

            # Multi-target tie across publishable spine people (Wave 1B Addendum #2: NEVER break ties!).
            # P1-2: Leave right_source_system/right_source_identifier NULL so innocent civic anchors
            # are never poisoned into connector_engine open_held_keys!
            if len(all_hits) > 1:
                sorted_pids = sorted(all_hits)
                jq_rows.append({
                    "record_kind": "review_queue",
                    "entity_kind": "person",
                    "left_source_system": "person_mention",
                    "left_source_identifier": crosslink_handle,
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "positive",
                    "evidence_grade": None,
                    "method_version": SEC_S16_CROSSLINK_METHOD,
                    "actor": actor,
                    "created_at": created_at,
                    "retracted_at": None,
                    "rationale_or_detail": (
                        f"sec_person={cik}; ambiguous multi-target namesake collision across {len(sorted_pids)} "
                        f"publishable spine people: {','.join(sorted_pids[:5])}"
                    ),
                    "audience": INTERNAL,
                    "category": SEC_S16_CROSSLINK_CATEGORY,
                    "reason": "multi-target namesake tie refused (Wave 1B Addendum #2)",
                    "locator": f"sec-dera:insider_transactions_form345@sha256:{edges_sha}#crosslink-tie:{cik}",
                    "disposition": "held",
                    "ruling": SEC_S16_CROSSLINK_RULING,
                    "source_sha256": edges_sha,
                })
                continue

            pid = next(iter(compat_civic))
            target_info = base_state.civic_people[pid]
            tsys = target_info["anchor_system"]
            tid = target_info["anchor_identifier"]

            # Reverse multi-source collision: >= 2 SEC CIKs match the same spine person -> hold!
            # P0-3 + P1-2: person_mention handle + right=None so neither sec_person nor civic anchor is poisoned.
            if len(pid_to_ciks[pid]) > 1:
                jq_rows.append({
                    "record_kind": "review_queue",
                    "entity_kind": "person",
                    "left_source_system": "person_mention",
                    "left_source_identifier": crosslink_handle,
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "positive",
                    "evidence_grade": None,
                    "method_version": SEC_S16_CROSSLINK_METHOD,
                    "actor": actor,
                    "created_at": created_at,
                    "retracted_at": None,
                    "rationale_or_detail": (
                        f"sec_person={cik}; ambiguous multi-CIK collision onto {pid} ({tsys}:{tid}; "
                        f"{len(pid_to_ciks[pid])} sec_person CIKs)"
                    ),
                    "audience": INTERNAL,
                    "category": SEC_S16_CROSSLINK_CATEGORY,
                    "reason": "multi-CIK namesake tie onto single spine person refused",
                    "locator": f"sec-dera:insider_transactions_form345@sha256:{edges_sha}#crosslink-multicik:{cik}:{pid}",
                    "disposition": "held",
                    "ruling": SEC_S16_CROSSLINK_RULING,
                    "source_sha256": edges_sha,
                })
                continue

            # Already attached to the exact same entity in base -> nothing to emit.
            if base_state.sec_person_cik_to_person_id.get(cik) == pid:
                continue

            # Respect active negative judgements and open holds in base.
            if (
                ("sec_person", cik, tsys, tid) in base_state.active_negative_pairs
                or pid in base_state.active_negative_entity_ids_by_sec_cik.get(cik, ())
                or (tsys, tid) in base_state.open_held_keys
            ):
                continue

            sec_parsed, exact_full_middle, exact_suffix = compat_civic[pid]
            surname_n = base_state.surname_freq.get(sec_parsed.last, 0)
            shared_orgs = sorted(sec_person_issuer_org_ids.get(cik, set()) & target_info["org_ties"])
            bio_source = bio_corroborations.get((cik, tsys, tid))

            # Rule (i): exact full middle name + exact suffix + rare surname (<= 3) + shared corporate/issuer tie.
            rule_i_ok = (
                exact_full_middle
                and exact_suffix
                and 0 < surname_n <= _RARE_SURNAME_MAX_FREQ
                and len(shared_orgs) >= 1
            )
            # Rule (ii): explicit issuer-specific biographical / Wikidata corroboration pin + exact suffix.
            rule_ii_ok = bio_source is not None and exact_suffix

            if rule_i_ok or rule_ii_ok:
                basis_parts: list[str] = []
                if rule_i_ok:
                    basis_parts.append(
                        f"rule_i:exact_middle+rare_surname(n={surname_n})+shared_org({','.join(shared_orgs[:3])})"
                    )
                if rule_ii_ok:
                    basis_parts.append(f"rule_ii:{bio_source}")
                basis_text = "; ".join(basis_parts)
                pin_sha = bio_sha if (rule_ii_ok and not rule_i_ok and bio_sha is not None) else edges_sha
                crosslink_loc = (
                    f"sec-dera:insider_transactions_form345@sha256:{edges_sha}#crosslink:{cik}:{tsys}:{tid}"
                )

                # P0-2: Existing base sec_person entity already minted in seed-v68 (or target already holds
                # another once_per_entity sec_person CIK) cannot be merged in-place without a 2-INT redirect!
                # Queue cleanly for 2-INT merge/promotion instead of emitting an unapplied cross-entity positive.
                if cik in base_state.existing_sec_person_ciks or pid in base_state.person_ids_with_sec_person:
                    jq_rows.append({
                        "record_kind": "review_queue",
                        "entity_kind": "person",
                        "left_source_system": "person_mention",
                        "left_source_identifier": crosslink_handle,
                        "right_source_system": None,
                        "right_source_identifier": None,
                        "verdict_or_proposed": "positive",
                        "evidence_grade": "E4",
                        "method_version": SEC_S16_CROSSLINK_METHOD,
                        "actor": actor,
                        "created_at": created_at,
                        "retracted_at": None,
                        "rationale_or_detail": (
                            f"sec_person={cik}; existing_base_merge_target={tsys}:{tid} ({pid}); {basis_text}"
                        ),
                        "audience": INTERNAL,
                        "category": SEC_S16_EXISTING_MERGE_CATEGORY,
                        "reason": "corroborated cross-link touches existing base sec_person; requires 2-INT redirect merge",
                        "locator": f"sec-dera:insider_transactions_form345@sha256:{edges_sha}#crosslink-existing:{cik}:{tsys}:{tid}",
                        "disposition": "held",
                        "ruling": SEC_S16_EXISTING_MERGE_RULING,
                        "source_sha256": pin_sha,
                    })
                    continue

                # P0-2: New sec_person CIK -> attach via id_claim directly onto the matched civic anchor
                # (and omit standalone entity_obs) so both sides share ONE entity_id and pass
                # guard:positive-judgement-applied cleanly inside connector_engine!
                attached_sec_person_ciks.add(cik)
                id_claim_rows.append({
                    "entity_kind": "person",
                    "anchor_system": tsys,
                    "anchor_identifier": tid,
                    "source_system": "sec_person",
                    "source_identifier": cik,
                    "is_primary": False,
                    "valid_from": None,
                    "valid_through": None,
                    "audience": PUBLISHABLE,
                    "evidence_grade": "E4",
                    "method_version": SEC_S16_CROSSLINK_METHOD,
                    "source_sha256": pin_sha,
                    "evidence_locator": crosslink_loc,
                })
                jq_rows.append({
                    "record_kind": "judgement",
                    "entity_kind": "person",
                    "left_source_system": "sec_person",
                    "left_source_identifier": cik,
                    "right_source_system": tsys,
                    "right_source_identifier": tid,
                    "verdict_or_proposed": "positive",
                    "evidence_grade": "E4",
                    "method_version": SEC_S16_CROSSLINK_METHOD,
                    "actor": actor,
                    "created_at": created_at,
                    "retracted_at": None,
                    "rationale_or_detail": basis_text,
                    "audience": PUBLISHABLE,
                    "category": None,
                    "reason": None,
                    "locator": crosslink_loc,
                    "disposition": None,
                    "ruling": None,
                    "source_sha256": pin_sha,
                })
            else:
                # Zero uncorroborated name-only merges: 1:1 exact-name hits route to held review_queue!
                # P0-3: Keyed on person_mention handle with right=None so sec_person:cik mints cleanly
                # as its own publishable officer/director AND (tsys, tid) is never poisoned in open_held_keys.
                jq_rows.append({
                    "record_kind": "review_queue",
                    "entity_kind": "person",
                    "left_source_system": "person_mention",
                    "left_source_identifier": crosslink_handle,
                    "right_source_system": None,
                    "right_source_identifier": None,
                    "verdict_or_proposed": "positive",
                    "evidence_grade": None,
                    "method_version": SEC_S16_CROSSLINK_METHOD,
                    "actor": actor,
                    "created_at": created_at,
                    "retracted_at": None,
                    "rationale_or_detail": (
                        f"sec_person={cik}; candidate_target={tsys}:{tid} ({pid}); "
                        f"1:1 compatible name match without Rule (i)/(ii) corroboration "
                        f"(exact_middle={exact_full_middle}, exact_suffix={exact_suffix}, "
                        f"surname_freq={surname_n}, shared_orgs={len(shared_orgs)})"
                    ),
                    "audience": INTERNAL,
                    "category": SEC_S16_CROSSLINK_CATEGORY,
                    "reason": "uncorroborated 1:1 exact-name match awaits blind audit",
                    "locator": f"sec-dera:insider_transactions_form345@sha256:{edges_sha}#crosslink-review:{cik}:{tsys}:{tid}",
                    "disposition": "held",
                    "ruling": SEC_S16_CROSSLINK_RULING,
                    "source_sha256": edges_sha,
                })

        return id_claim_rows, jq_rows, attached_sec_person_ciks

    @staticmethod
    def _assert_section16_privacy_invariants(
        *,
        entity_obs: pa.Table,
        rel_claim: pa.Table,
        trust_ciks: AbstractSet[str],
    ) -> None:
        """Fail-closed self-audit preventing private 10%-owner or family-trust publication leaks."""
        for row in entity_obs.to_pylist():
            if row["role_or_kind"] == KIND_TRUST and row["audience"] != INTERNAL:
                raise StatutoryWallViolationError(
                    f"sec_s16 privacy wall violation: sec_reporting_trust {row['anchor_identifier']} "
                    f"must stay {INTERNAL}, got {row['audience']!r}"
                )
        for row in rel_claim.to_pylist():
            if row["relationship_type"] == "ten_percent_owner_of":
                if row["subject_system"] == "sec_person" and row["audience"] != INTERNAL:
                    raise StatutoryWallViolationError(
                        f"sec_s16 privacy wall violation: natural-person ten_percent_owner_of "
                        f"({row['subject_identifier']} -> {row['object_identifier']}) must stay {INTERNAL}"
                    )
                if row["subject_identifier"] in trust_ciks and row["audience"] != INTERNAL:
                    raise StatutoryWallViolationError(
                        f"sec_s16 privacy wall violation: trust/family ten_percent_owner_of "
                        f"({row['subject_identifier']}) must stay {INTERNAL}"
                    )
            if row["subject_system"] == "sec" and row["subject_identifier"] in trust_ciks and row["audience"] != INTERNAL:
                raise StatutoryWallViolationError(
                    f"sec_s16 privacy wall violation: trust/family edge ({row['subject_identifier']}) must stay {INTERNAL}"
                )
            if row["relationship_type"] in ("insider_other_role_of", "former_insider_role_of") and row["audience"] != INTERNAL:
                raise StatutoryWallViolationError(
                    f"sec_s16 privacy wall violation: {row['relationship_type']} must stay {INTERNAL}"
                )


def promote_base_sec_section16(
    tables_dir: Path,
    *,
    as_of: date,
) -> dict[str, Any]:
    """Apply the ratified ``stream_2b.json`` ``existing_base_promotion_2int`` pass in-place on ``tables_dir``.

    Promotes qualifying existing ``sec_person`` officers/directors (active/inactive, non-superseded,
    non-quarantined, non-judicial across raw & redirected IDs, non-internal-witness, PII-clean,
    holding >= 1 non-self, valid-period ``director_of`` or ``officer_of`` edge from ``sec:forms345``
    against a ``publishable`` non-trust ``sec`` issuer), their directly owned valid ``sec_person``
    identifier rows, and their qualifying ``director_of``/``officer_of`` edges to ``publishable``
    under ``SEC_SECTION16_OFFICERS_DIRECTORS`` (``owner-sec-section16-officers-directors@2026-12-23``).

    Also strips EDGAR trailing ``/ST/`` state codes from promoted ``sec_insider`` ``canonical_name``
    values in both ``linked/people.parquet`` and current ``canonical`` rows of
    ``linked/entity-labels.parquet`` (guarding against PK collisions with historical canonical rows)
    so ``guard:canonical-label-agreement`` remains satisfied while raw ``/ST/`` aliases are preserved.

    Strictly preserves ALL ``sec_person`` ``ten_percent_owner_of`` edges, ``sec_reporting_trust``
    entities and edges (both subject & object, raw & redirected), ``insider_other_role_of``,
    ``former_insider_role_of``, and any entity touched by an open identity hold as
    ``internal_evidence_only`` (verified fail-closed before commit).
    """
    import os
    import pyarrow as pa
    import pyarrow.parquet as pq
    from spicyentities.names import normalize_name

    tables_root = Path(tables_dir)
    people_p = tables_root / "linked/people.parquet"
    orgs_p = tables_root / "linked/organizations.parquet"
    ids_p = tables_root / "linked/entity-identifiers.parquet"
    rels_p = tables_root / "linked/entity-relationships.parquet"
    labels_p = tables_root / "linked/entity-labels.parquet"
    redir_p = tables_root / "linked/entity-redirects.parquet"
    queue_p = tables_root / "linked/review-queue.parquet"

    as_of_iso = as_of.isoformat()
    non_id_cats_sql = ", ".join("'" + c.replace("'", "''") + "'" for c in sorted(_NON_IDENTITY_HOLD_CATEGORIES))
    con = _connect_bounded_duckdb()
    try:
        _register_parquet_safe(con, "b_people", people_p)
        _register_parquet_safe(con, "b_orgs", orgs_p)
        _register_parquet_safe(con, "b_ids", ids_p)
        _register_parquet_safe(con, "b_rels", rels_p)
        _register_parquet_safe(con, "b_labels", labels_p)
        _register_parquet_safe(con, "b_redirects", redir_p)
        _register_parquet_safe(con, "b_queue", queue_p)

        queue_cols = {str(r[0]).lower() for r in con.execute("DESCRIBE b_queue").fetchall()}
        right_sys_expr = "right_source_system" if "right_source_system" in queue_cols else "CAST(NULL AS VARCHAR)"
        right_id_expr = "right_source_identifier" if "right_source_identifier" in queue_cols else "CAST(NULL AS VARCHAR)"

        # 0. Trust org closure (mirrors guard:sec-section16-private-10pct-internal: raw + redirected either direction).
        con.execute(
            """
            CREATE TEMP TABLE trust_orgs AS
            SELECT o.org_id FROM b_orgs AS o WHERE o.org_kind = 'sec_reporting_trust'
            UNION
            SELECT COALESCE(r.current_id, o.org_id) AS org_id
            FROM b_orgs AS o
            LEFT JOIN b_redirects AS r ON r.superseded_id = o.org_id
            WHERE o.org_kind = 'sec_reporting_trust'
            UNION
            SELECT r.superseded_id AS org_id
            FROM b_orgs AS o
            JOIN b_redirects AS r ON r.current_id = o.org_id
            WHERE o.org_kind = 'sec_reporting_trust'
            """
        )

        # 1. Publishable non-trust SEC issuer CIKs (all valid-at-as_of identifier rows must be publishable).
        con.execute(
            """
            CREATE TEMP TABLE pub_sec_issuers AS
            SELECT i.source_identifier AS issuer_cik
            FROM b_ids AS i
            LEFT JOIN b_redirects AS r ON r.superseded_id = i.org_id
            JOIN b_orgs AS o ON o.org_id = COALESCE(r.current_id, i.org_id)
            LEFT JOIN trust_orgs AS tr_raw ON tr_raw.org_id = i.org_id
            LEFT JOIN trust_orgs AS tr_cur ON tr_cur.org_id = COALESCE(r.current_id, i.org_id)
            WHERE i.entity_kind = 'organization'
              AND i.source_system = 'sec'
              AND (i.valid_from IS NULL OR i.valid_from <= CAST(? AS DATE))
              AND (i.valid_through IS NULL OR i.valid_through >= CAST(? AS DATE))
            GROUP BY i.source_identifier
            HAVING MIN(CASE WHEN i.audience = 'publishable' THEN 1 ELSE 0 END) = 1
               AND MIN(CASE WHEN o.audience = 'publishable' AND o.status IN ('active', 'inactive') THEN 1 ELSE 0 END) = 1
               AND MAX(CASE WHEN tr_raw.org_id IS NOT NULL OR tr_cur.org_id IS NOT NULL THEN 1 ELSE 0 END) = 0
            """,
            [as_of_iso, as_of_iso],
        )

        # 2. Judicial person closure (Daniel Anderl: primary_role OR fjc/courtlistener_person/scdb_justice, raw + redirected).
        con.execute(
            """
            CREATE TEMP TABLE judicial_people AS
            WITH raw_j AS (
                SELECT person_id FROM b_people
                WHERE COALESCE(primary_role, '') IN ('judge', 'non_article_iii_judge')
                UNION
                SELECT person_id FROM b_ids
                WHERE entity_kind = 'person'
                  AND source_system IN ('fjc', 'courtlistener_person', 'scdb_justice')
                  AND person_id IS NOT NULL
            )
            SELECT person_id FROM raw_j
            UNION
            SELECT r.current_id AS person_id FROM raw_j AS j JOIN b_redirects AS r ON r.superseded_id = j.person_id
            UNION
            SELECT r.superseded_id AS person_id FROM raw_j AS j JOIN b_redirects AS r ON r.current_id = j.person_id
            """
        )

        # 3. Internal/quarantined witness person closure (any person holding ct_witness_appearance unless already publishable).
        con.execute(
            """
            CREATE TEMP TABLE internal_witness_people AS
            WITH raw_w AS (
                SELECT DISTINCT i.person_id
                FROM b_ids AS i
                LEFT JOIN b_redirects AS r ON r.superseded_id = i.person_id
                JOIN b_people AS p ON p.person_id = COALESCE(r.current_id, i.person_id)
                WHERE i.entity_kind = 'person'
                  AND i.source_system = 'ct_witness_appearance'
                  AND i.person_id IS NOT NULL
                  AND COALESCE(p.audience, '') <> 'publishable'
            )
            SELECT person_id FROM raw_w
            UNION
            SELECT r.current_id AS person_id FROM raw_w AS w JOIN b_redirects AS r ON r.superseded_id = w.person_id
            UNION
            SELECT r.superseded_id AS person_id FROM raw_w AS w JOIN b_redirects AS r ON r.current_id = w.person_id
            """
        )

        # 4. Open identity holds across ALL identity hold categories on EITHER left OR right side!
        con.execute(
            f"""
            CREATE TEMP TABLE held_identity_keys AS
            SELECT DISTINCT left_source_system AS source_system, left_source_identifier AS source_identifier
            FROM b_queue
            WHERE disposition = 'held'
              AND COALESCE(category, '') NOT IN ({non_id_cats_sql})
              AND left_source_system IS NOT NULL
              AND left_source_identifier IS NOT NULL
            UNION
            SELECT DISTINCT {right_sys_expr} AS source_system, {right_id_expr} AS source_identifier
            FROM b_queue
            WHERE disposition = 'held'
              AND COALESCE(category, '') NOT IN ({non_id_cats_sql})
              AND {right_sys_expr} IS NOT NULL
              AND {right_id_expr} IS NOT NULL
            """
        )
        con.execute(
            """
            CREATE TEMP TABLE held_identity_people AS
            WITH raw_hp AS (
                SELECT DISTINCT i.person_id
                FROM b_ids AS i
                JOIN held_identity_keys AS h
                  ON h.source_system = i.source_system
                 AND h.source_identifier = i.source_identifier
                WHERE i.entity_kind = 'person'
                  AND i.person_id IS NOT NULL
            )
            SELECT person_id FROM raw_hp
            UNION
            SELECT r.current_id AS person_id FROM raw_hp AS hp JOIN b_redirects AS r ON r.superseded_id = hp.person_id
            UNION
            SELECT r.superseded_id AS person_id FROM raw_hp AS hp JOIN b_redirects AS r ON r.current_id = hp.person_id
            """
        )

        # 5. Candidate qualifying sec_person entities: directly owned by active/inactive non-superseded person,
        #    valid at as_of, non-judicial, non-internal-witness, zero open identity holds, holding >= 1 non-self
        #    valid-period director_of or officer_of edge against a publishable non-trust SEC issuer.
        cand_rows = con.execute(
            """
            WITH sec_person_ids AS (
                SELECT DISTINCT
                    i.source_identifier AS owner_cik,
                    i.person_id AS person_id,
                    p.canonical_name AS canonical_name
                FROM b_ids AS i
                JOIN b_people AS p ON p.person_id = i.person_id
                LEFT JOIN b_redirects AS sup ON sup.superseded_id = i.person_id
                LEFT JOIN judicial_people AS jp ON jp.person_id = i.person_id
                LEFT JOIN internal_witness_people AS iwp ON iwp.person_id = i.person_id
                LEFT JOIN held_identity_people AS hp ON hp.person_id = i.person_id
                LEFT JOIN held_identity_keys AS hk
                  ON hk.source_system IN ('sec_person', 'sec')
                 AND hk.source_identifier = i.source_identifier
                WHERE i.entity_kind = 'person'
                  AND i.source_system = 'sec_person'
                  AND sup.superseded_id IS NULL
                  AND p.status IN ('active', 'inactive')
                  AND jp.person_id IS NULL
                  AND iwp.person_id IS NULL
                  AND hp.person_id IS NULL
                  AND hk.source_identifier IS NULL
                  AND (i.valid_from IS NULL OR i.valid_from <= CAST(? AS DATE))
                  AND (i.valid_through IS NULL OR i.valid_through >= CAST(? AS DATE))
            ),
            qual_edges AS (
                SELECT DISTINCT sp.person_id, sp.owner_cik, sp.canonical_name
                FROM b_rels AS e
                JOIN sec_person_ids AS sp ON sp.owner_cik = e.subject_identifier
                JOIN pub_sec_issuers AS iss ON iss.issuer_cik = e.object_identifier
                WHERE e.asserted_by = 'sec:forms345'
                  AND e.relationship_type IN ('director_of', 'officer_of')
                  AND e.subject_system = 'sec_person'
                  AND e.object_system = 'sec'
                  AND e.subject_identifier <> e.object_identifier
                  AND e.valid_from IS NOT NULL
                  AND (e.valid_through IS NULL OR e.valid_from <= e.valid_through)
            )
            SELECT DISTINCT person_id, owner_cik, canonical_name FROM qual_edges
            """,
            [as_of_iso, as_of_iso],
        ).fetchall()

        # Filter out any person whose canonical_name triggers _PII_FORBIDDEN_TEXT_RE.
        qual_records = [
            {"person_id": str(pid), "owner_cik": str(cik)}
            for pid, cik, cname in cand_rows
            if cname is not None and not _PII_FORBIDDEN_TEXT_RE.search(str(cname))
        ]
        qual_schema = pa.schema([
            pa.field("person_id", pa.string()),
            pa.field("owner_cik", pa.string()),
        ])
        con.register(
            "qualifying_sec_people",
            pa.Table.from_pylist(qual_records, schema=qual_schema)
            if qual_records
            else qual_schema.empty_table(),
        )

        # Compute clean /ST/-stripped canonical names strictly for promoted sec_insider rows,
        # skipping any rename that would collide with an existing canonical label PK (entity_id, label_kind, label, tenure).
        slash_rows = con.execute(
            """
            SELECT p.person_id, p.canonical_name
            FROM b_people AS p
            SEMI JOIN qualifying_sec_people AS q ON q.person_id = p.person_id
            WHERE p.primary_role = 'sec_insider'
              AND p.canonical_name LIKE '%/%'
            """
        ).fetchall()
        rename_candidates: list[tuple[str, str, str]] = []
        for pid, raw_name in slash_rows:
            cleaned, _raw_suffix = strip_sec_state_suffix(str(raw_name))
            if cleaned and cleaned != str(raw_name) and not _PII_FORBIDDEN_TEXT_RE.search(cleaned):
                rename_candidates.append((str(pid), cleaned, normalize_name(cleaned)))
        rename_records: list[dict[str, str]] = []
        for pid, cleaned, norm in rename_candidates:
            # Guard against PK collision with existing/historical canonical label rows at the same tenure.
            collision = con.execute(
                """
                SELECT COUNT(*)
                FROM b_labels AS cur
                JOIN b_labels AS other
                  ON other.entity_id = cur.entity_id
                 AND other.label_kind = 'canonical'
                 AND other.tenure = cur.tenure
                 AND other.label = ?
                 AND other.label <> cur.label
                WHERE cur.entity_id = ?
                  AND cur.entity_kind = 'person'
                  AND cur.label_kind = 'canonical'
                  AND (cur.valid_from IS NULL OR cur.valid_from <= CAST(? AS DATE))
                  AND (cur.valid_through IS NULL OR cur.valid_through >= CAST(? AS DATE))
                """,
                [cleaned, pid, as_of_iso, as_of_iso],
            ).fetchone()[0]
            if int(collision) == 0:
                rename_records.append({
                    "person_id": pid,
                    "new_canonical": cleaned,
                    "new_normalized": norm,
                })
        rename_schema = pa.schema([
            pa.field("person_id", pa.string()),
            pa.field("new_canonical", pa.string()),
            pa.field("new_normalized", pa.string()),
        ])
        con.register(
            "sec_renames",
            pa.Table.from_pylist(rename_records, schema=rename_schema)
            if rename_records
            else rename_schema.empty_table(),
        )

        # Build promoted linked/people, linked/entity-identifiers, linked/entity-labels, linked/entity-relationships.
        con.execute(
            """
            CREATE TEMP TABLE promoted_people AS
            SELECT
                p.person_id,
                COALESCE(rn.new_canonical, p.canonical_name) AS canonical_name,
                COALESCE(rn.new_normalized, p.normalized_name) AS normalized_name,
                p.birth_year,
                p.primary_role,
                p.status,
                CASE WHEN q.person_id IS NOT NULL THEN 'publishable' ELSE p.audience END AS audience
            FROM b_people AS p
            LEFT JOIN (SELECT DISTINCT person_id FROM qualifying_sec_people) AS q ON q.person_id = p.person_id
            LEFT JOIN sec_renames AS rn ON rn.person_id = p.person_id
            """
        )

        # Promote ONLY directly owned, qualifying, valid-at-as_of sec_person identifiers (never superseded/held/expired!).
        con.execute(
            """
            CREATE TEMP TABLE promoted_identifiers AS
            SELECT
                i.* EXCLUDE (audience),
                CASE
                    WHEN i.entity_kind = 'person'
                     AND i.source_system = 'sec_person'
                     AND q.person_id IS NOT NULL
                     AND (i.valid_from IS NULL OR i.valid_from <= CAST(? AS DATE))
                     AND (i.valid_through IS NULL OR i.valid_through >= CAST(? AS DATE))
                    THEN 'publishable'
                    ELSE i.audience
                END AS audience
            FROM b_ids AS i
            LEFT JOIN qualifying_sec_people AS q
              ON q.person_id = i.person_id
             AND q.owner_cik = i.source_identifier
            """,
            [as_of_iso, as_of_iso],
        )

        con.execute(
            """
            CREATE TEMP TABLE promoted_labels AS
            SELECT
                l.entity_id,
                l.label_kind,
                CASE
                    WHEN l.entity_kind = 'person'
                     AND l.label_kind = 'canonical'
                     AND rn.person_id IS NOT NULL
                     AND (l.valid_from IS NULL OR l.valid_from <= CAST(? AS DATE))
                     AND (l.valid_through IS NULL OR l.valid_through >= CAST(? AS DATE))
                    THEN rn.new_canonical
                    ELSE l.label
                END AS label,
                l.tenure,
                l.entity_kind,
                l.valid_from,
                l.valid_through
            FROM b_labels AS l
            LEFT JOIN sec_renames AS rn ON rn.person_id = l.entity_id
            """,
            [as_of_iso, as_of_iso],
        )

        # Eligible subject CIKs for relationship promotion: EVERY valid-at-as_of sec_person identifier row
        # and its owning person (raw + redirected) must be publishable (mirrors guard:relationship-audience).
        con.execute(
            """
            CREATE TEMP TABLE pub_sec_subjects AS
            SELECT i.source_identifier AS owner_cik
            FROM promoted_identifiers AS i
            LEFT JOIN b_redirects AS r ON r.superseded_id = i.person_id
            JOIN promoted_people AS p ON p.person_id = COALESCE(r.current_id, i.person_id)
            SEMI JOIN qualifying_sec_people AS q ON q.owner_cik = i.source_identifier
            WHERE i.entity_kind = 'person'
              AND i.source_system = 'sec_person'
              AND (i.valid_from IS NULL OR i.valid_from <= CAST(? AS DATE))
              AND (i.valid_through IS NULL OR i.valid_through >= CAST(? AS DATE))
            GROUP BY i.source_identifier
            HAVING MIN(CASE WHEN i.audience = 'publishable' AND p.audience = 'publishable' THEN 1 ELSE 0 END) = 1
            """,
            [as_of_iso, as_of_iso],
        )

        con.execute(
            """
            CREATE TEMP TABLE promoted_relationships AS
            SELECT
                e.* EXCLUDE (audience),
                CASE
                    WHEN e.asserted_by = 'sec:forms345'
                     AND e.relationship_type IN ('director_of', 'officer_of')
                     AND e.subject_system = 'sec_person'
                     AND e.object_system = 'sec'
                     AND e.subject_identifier <> e.object_identifier
                     AND e.valid_from IS NOT NULL
                     AND (e.valid_through IS NULL OR e.valid_from <= e.valid_through)
                     AND s.owner_cik IS NOT NULL
                     AND iss.issuer_cik IS NOT NULL
                    THEN 'publishable'
                    ELSE e.audience
                END AS audience
            FROM b_rels AS e
            LEFT JOIN pub_sec_subjects AS s ON s.owner_cik = e.subject_identifier
            LEFT JOIN pub_sec_issuers AS iss ON iss.issuer_cik = e.object_identifier
            """
        )

        # Fail-closed privacy self-audit mirroring guard:sec-section16-private-10pct-internal
        # (BOTH subject & object sides, raw & redirected!) BEFORE writing a single byte!
        leaks = con.execute(
            """
            SELECT
                (SELECT COUNT(*) FROM promoted_relationships
                 WHERE relationship_type = 'ten_percent_owner_of'
                   AND subject_system = 'sec_person'
                   AND audience <> 'internal_evidence_only') AS leak_10pct,
                (SELECT COUNT(*) FROM promoted_relationships
                 WHERE relationship_type IN ('insider_other_role_of', 'former_insider_role_of')
                   AND audience <> 'internal_evidence_only') AS leak_other_former,
                (SELECT COUNT(*) FROM b_orgs
                 WHERE org_kind = 'sec_reporting_trust'
                   AND audience <> 'internal_evidence_only') AS leak_trusts,
                (SELECT COUNT(*) FROM promoted_relationships AS e
                 LEFT JOIN promoted_identifiers AS si
                   ON si.entity_kind = 'organization'
                  AND si.source_system = e.subject_system
                  AND si.source_identifier = e.subject_identifier
                 LEFT JOIN b_redirects AS sr ON sr.superseded_id = si.org_id
                 LEFT JOIN trust_orgs AS st_raw ON st_raw.org_id = si.org_id
                 LEFT JOIN trust_orgs AS st_cur ON st_cur.org_id = COALESCE(sr.current_id, si.org_id)
                 LEFT JOIN promoted_identifiers AS oi
                   ON oi.entity_kind = 'organization'
                  AND oi.source_system = e.object_system
                  AND oi.source_identifier = e.object_identifier
                 LEFT JOIN b_redirects AS orr ON orr.superseded_id = oi.org_id
                 LEFT JOIN trust_orgs AS ot_raw ON ot_raw.org_id = oi.org_id
                 LEFT JOIN trust_orgs AS ot_cur ON ot_cur.org_id = COALESCE(orr.current_id, oi.org_id)
                 WHERE COALESCE(e.audience, '') <> 'internal_evidence_only'
                   AND (st_raw.org_id IS NOT NULL
                     OR st_cur.org_id IS NOT NULL
                     OR ot_raw.org_id IS NOT NULL
                     OR ot_cur.org_id IS NOT NULL)) AS leak_trust_edges
            """
        ).fetchone()
        if any(int(v) > 0 for v in leaks):
            raise StatutoryWallViolationError(
                f"promote_base_sec_section16 privacy self-audit failed: "
                f"leak_10pct={leaks[0]}, leak_other_former={leaks[1]}, "
                f"leak_trusts={leaks[2]}, leak_trust_edges={leaks[3]}"
            )

        stats_row = con.execute(
            """
            SELECT
                (SELECT COUNT(*) FROM b_people AS b JOIN promoted_people AS p USING (person_id)
                 WHERE b.audience <> 'publishable' AND p.audience = 'publishable') AS promoted_people,
                (SELECT COUNT(*) FROM promoted_people AS p
                 SEMI JOIN (SELECT DISTINCT person_id FROM b_ids WHERE source_system = 'sec_person') AS s
                   ON s.person_id = p.person_id
                 WHERE p.audience <> 'publishable') AS remaining_internal_sec_people,
                (SELECT COUNT(*) FROM promoted_identifiers
                 WHERE source_system = 'sec_person' AND audience = 'publishable') AS promoted_identifiers,
                (SELECT COUNT(*) FROM promoted_relationships
                 WHERE asserted_by = 'sec:forms345' AND subject_system = 'sec_person'
                   AND relationship_type = 'director_of' AND audience = 'publishable') AS promoted_director_of,
                (SELECT COUNT(*) FROM promoted_relationships
                 WHERE asserted_by = 'sec:forms345' AND subject_system = 'sec_person'
                   AND relationship_type = 'officer_of' AND audience = 'publishable') AS promoted_officer_of,
                (SELECT COUNT(*) FROM promoted_relationships
                 WHERE asserted_by = 'sec:forms345' AND subject_system = 'sec_person'
                   AND relationship_type = 'ten_percent_owner_of'
                   AND audience = 'internal_evidence_only') AS preserved_internal_10pct,
                (SELECT COUNT(*) FROM b_orgs
                 WHERE org_kind = 'sec_reporting_trust' AND audience = 'internal_evidence_only') AS preserved_internal_trusts
            """
        ).fetchone()

        def _rewrite_atomic(sql_name: str, target_path: Path) -> None:
            target_schema = pq.read_schema(target_path)
            tmp_path = target_path.with_name(f".{target_path.name}.s16promo.tmp")
            reader = con.execute(f"SELECT * FROM {sql_name}").to_arrow_reader(batch_size=65_536)
            with pq.ParquetWriter(tmp_path, target_schema, compression="zstd") as writer:
                wrote = False
                for batch in reader:
                    tbl = pa.Table.from_batches([batch]).select(target_schema.names).cast(target_schema)
                    writer.write_table(tbl, row_group_size=65_536)
                    wrote = True
                if not wrote:
                    writer.write_table(target_schema.empty_table())
            with tmp_path.open("rb") as h:
                os.fsync(h.fileno())
            os.replace(tmp_path, target_path)

        _rewrite_atomic("promoted_people", people_p)
        _rewrite_atomic("promoted_identifiers", ids_p)
        if rename_records:
            _rewrite_atomic("promoted_labels", labels_p)
        _rewrite_atomic("promoted_relationships", rels_p)

        return {
            "audience_ruling": SEC_SECTION16_OFFICERS_DIRECTORS,
            "promoted_people": int(stats_row[0]),
            "remaining_internal_sec_people": int(stats_row[1]),
            "promoted_identifiers": int(stats_row[2]),
            "promoted_director_of": int(stats_row[3]),
            "promoted_officer_of": int(stats_row[4]),
            "preserved_internal_10pct_sec_person": int(stats_row[5]),
            "preserved_internal_trusts": int(stats_row[6]),
            "canonical_slash_renames": len(rename_records),
        }
    finally:
        con.close()


__all__ = [
    "SEC_S16_BIO_PIN_KEY",
    "SEC_S16_CROSSLINK_CATEGORY",
    "SEC_S16_CROSSLINK_METHOD",
    "SEC_S16_CROSSLINK_RULING",
    "SEC_S16_EXISTING_MERGE_CATEGORY",
    "SEC_S16_EXISTING_MERGE_RULING",
    "SEC_SECTION16_OFFICERS_DIRECTORS",
    "OwnerTier",
    "ParsedPersonName",
    "SecS16OwnerDecision",
    "SecSection16Connector",
    "classify_sec_s16_owner",
    "middle_and_suffix_compatibility",
    "parse_person_name_western",
    "parse_sec_owner_name_candidates",
    "promote_base_sec_section16",
    "strip_sec_state_suffix",
]
