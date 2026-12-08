"""Deterministic, fail-closed classifier for SEC Forms 3/4/5 `sec-owner-kind` queue items (ss-szz0, seed-v32).

Classifies ambiguous SEC EDGAR reporting owners queued under `sec-owner-kind` using strict
fail-closed privacy precedence so **zero natural persons, zero trusts/GRATs, zero estates, and
zero family private vehicles** can ever be promoted to `publishable`:

1. **Trust / GRAT / Estate / Family Vehicle (`sec_reporting_trust`, `internal_evidence_only`,
   `e3-s8-trust-landed`):**
   Matches `rulings.TRUST_MARKERS`, trust instrument dates (`U/A/D`, `U/T/A`, `dtd.`), estate /
   fiduciary / split-interest vehicles (`ESTATE`, `REVOCABLE`, `IRREVOCABLE`, `FBO`, `F/B/O`,
   `CRUT`, `GRUT`, `CLAT`, `QPRT`, `UTMA`, `UGMA`), and family private vehicles (`Family
   Foundation`, `Family Limited Partnership`, `Family LP`, `Family Office`, `Family Partners`,
   `Family Partnership`, `Family Holdings`, `Family Capital`, `Family Investments`, `Family Group`,
   `Family LLC`). Evaluated FIRST so no trust/GRAT/estate/family vehicle ever leaks to `publishable`
   (e.g. `E.J. Elliott Family Limited Partnership`, `SMITH FAMILY CAPITAL`, `ESTATE OF JOHN DOE GROUP`).
2. **Natural-Person `/ST/` Suffix (`sec_person`, `internal_evidence_only`,
   `e3-s8-slash-person-landed`):**
   Single-name owner NOT in `known_issuer_ciks`/`known_sec_org_ciks`, with NO strong institutional
   corporate marker (bare `CO`, `BANK`, `NV` do NOT override Tier 2 — so `DAVID CO /CA/` classifies
   as `sec_person`, NEVER `publishable`), ending in a US state/territory SEC disambiguation tag
   `\\s*/[A-Z]{2}/?$` (case-insensitive; e.g. `JONES DAVID A /WI`, `POWER JOHN C /CA/`,
   `MCCONNELL JOHN P/OH`).
3. **Institutional Corporate Organizations (`sec_registrant`, `publishable`,
   `e3-s8-corp-landed`):**
   Matches either:
   (a) `owner_cik` already verified in `known_issuer_ciks` or `known_sec_org_ciks`, OR
   (b) single-name owner (`len(distinct_names) == 1`), NOT in `rulings.S8_CONFIRMED_PERSONS`,
       NO `officer_of` relationship in `rel_types`, carrying an unambiguous institutional/corporate
       legal entity marker (strong markers or context-validated `CO` / `BANK` / `NV`).
   **STRICTLY EXCLUDES** bare `SA` / `(SA)` (Portuguese-surname/tagged individuals), bare `SE`
   (`KIM SE`), bare `HOLDING` / `HOLDING II/III/IV` (`JOHN HOLDING II`, `HOLDING FRANK B JR`),
   2-token or middle-initialed `CO` / `BANK` / `NV` (`HENRY CO`, `ROBERT BANK`, `JONES JOHN NV`),
   and standalone `FOUNDATION`.
4. **Remainder (`held`, `internal_evidence_only`, `e3-s8-owner-kind-held`):**
   Multi-name individuals, `/ADV`, `/ FA`, trailing `/`, numeric-tag individuals (`02494`, `(RK2)`,
   `1962`, `(2026)`, `N/A`), non-family foundations, bare `SA` names, and any other ambiguous owner
   remain safely held in `review-queue`.

Exports shared `rl4_owner_org_classification(name)` and lockstep maps (`owner_kind_by_cik`,
`org_classification_by_cik`, and L1 `claims` matching `landing.py`'s exact `claim_id` recipe) so
Integrator 2 wires `relationships.py` and `landing.py` without privacy drift or missing L1 claims.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence, Set as AbstractSet
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from spicyentities.bundles import Pins, load_pins
from spicyentities.landing import _normalized_name, _sha16
from spicyentities.relationships import RL4_EDGES, RL4_ISSUERS, RL4_METHOD
from spicyentities.rulings import S8_CONFIRMED_PERSONS, TRUST_MARKERS

# --- Constants ------------------------------------------------------------------------------------

RL4_STANDING_EDGES_SHA256 = "f81ba9d50ee58b12b22309c49d7cf225383de52ddde87707e6a06373ad757972"
SEC_OWNER_KIND_CATEGORY = "sec-owner-kind"

INTERNAL = "internal_evidence_only"
PUBLISHABLE = "publishable"

KIND_CORP = "sec_registrant"
KIND_TRUST = "sec_reporting_trust"
KIND_SLASH_PERSON = "sec_person"
KIND_HELD = "held"

RULING_TRUST_LANDED = "e3-s8-trust-landed"
RULING_SLASH_PERSON_LANDED = "e3-s8-slash-person-landed"
RULING_CORP_LANDED = "e3-s8-corp-landed"
RULING_OWNER_KIND_HELD = "e3-s8-owner-kind-held"

_CIK_RE = re.compile(r"^\d{10}$")
_WORD_RE = re.compile(r"[A-Za-z0-9&']+")

# US states, DC, and territories used by SEC EDGAR disambiguation suffixes (/CA/, /WI, /OH, etc.).
US_STATE_POSTAL_CODES: frozenset[str] = frozenset({
    "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "FL", "GA",
    "HI", "ID", "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD",
    "MA", "MI", "MN", "MS", "MO", "MT", "NE", "NV", "NH", "NJ",
    "NM", "NY", "NC", "ND", "OH", "OK", "OR", "PA", "RI", "SC",
    "SD", "TN", "TX", "UT", "VT", "VA", "WA", "WV", "WI", "WY",
    "DC", "PR", "VI", "GU", "AS", "MP",
})

# Mandatory privacy guard regression CIKs: Portuguese-surname / `(SA)` natural persons that MUST
# NEVER be classified as `publishable` (`sec_registrant`).
PORTUGUESE_SA_TRAP_CIKS: Mapping[str, str] = {
    "0001033605": "SA THOMAS A",
    "0001647047": "Sa Neto Francisco",
    "0001901420": "de Sa Paul",
    "0002118042": "Sa Vieira Baiardi Juliana",
    "0002128119": "AGRAWAL SHANTANU (SA)",
}

# Tier 1: Trust, GRAT, dated trust agreement, estate/fiduciary vehicles, and family private vehicles.
_TRUST_BASE_RE = re.compile(TRUST_MARKERS)
_TRUST_EXTRA_RE = re.compile(
    r"(?:"
    r"\b(?:U/A/D|U/T/A|DTD\.?)\b"
    r"|\bfamily\s+(?:foundation|limited\s+partnership|l\.?p\.?|office|"
    r"partners?|partnership|holdings?|capital|investments?|group|llc|l\.?l\.?c\.?)\b"
    r"|\b(?:estate|revocable|irrevocable|f/?b/?o|crut|grut|clat|qprt|utma|ugma)\b"
    r")",
    re.IGNORECASE,
)

# Tier 2: SEC EDGAR trailing natural-person state disambiguation suffix (case-insensitive).
_SLASH_STATE_RE = re.compile(r"\s*/([A-Za-z]{2})/?$", re.IGNORECASE)

# Strong institutional / corporate markers (safe even when a state tag like `/IN/` or `/OH` appears,
# e.g. `LINCOLN NATIONAL LIFE INSURANCE CO /IN/`).
# CRITICAL PRIVACY INVARIANTS:
# - NEVER matches bare `SA` / `(SA)` or bare `SE` (drops `KIM SE`).
# - NEVER matches standalone `FOUNDATION`.
# - NEVER matches bare `HOLDING` or `HOLDING II/III/IV` (drops `JOHN HOLDING II`, `HOLDING FRANK B JR`).
# - NEVER matches bare `CO`, bare `BANK`, or bare `NV` here — those require context validation below
#   and NEVER override Tier 2 `/ST/` natural-person suffixes (so `DAVID CO /CA/` -> `sec_person`).
_STRONG_CORP_MARKER_RE = re.compile(
    r"(?:"
    r"\b(?:INSURANCE|MUTUAL|BANCORP|LIMITED\s+PARTNERSHIP|COOPERATIVE|"
    r"WORKERS\s+UNITED|SEIU|HOLDINGS|CAPITAL|VENTURES|INVESTMENTS|INVESTORS|"
    r"ADVISORS|ADVISERS|COMPANY|GROUP|PARTNERS|FINANCIAL|EQUITY|SECURITIES)\b"
    r"|\bLIFE\s+(?:&|AND)\s+(?:CASUALTY|HEALTH|ANNUITY)\b"
    r"|\bINVESTMENT\s+(?:BOARD|AUTHORITY|COUNCIL)\b"
    r"|\bHOLDING\s+(?:CO\.?|CORP\.?|COMPANY|GROUP|GMBH|AG|B\.?V\.?|N\.?V\.?|"
    r"S\.?A\.?R\.?L\.?|S\.A\s+R\.L\.?|S\.A\.|LLC|L\.?P\.?|LIMITED|INC\.?|LTD\.?|"
    r"SAS|SRL|PJSC|ULC)\b"
    r"|\b(?:LLP|L\.L\.P\.?|PLC|P\.L\.C\.?|GMBH|ULC|SLP|PJSC|P\.J\.S\.C\.?|"
    r"SICAV|ANSTALT|COMMV|SCSP)\b"
    r"|\bS\.A\.R\.L\.?|\bS\.A\s+R\.L\.?|\bSARL\b"
    r"|\bS\.A\.(?=\s|$|,|\))"
    r"|\bS\.R\.L\.?|\bS\.C\.A\.?|\bB\.V\.?|\bN\.V\.?"
    r"|\bA\.S\.(?=\s|$|,)|\bA/S(?=\s|$|,)"
    r"|\bUG\s+HAFTUNGSBESCHRANKT\b"
    r"|&\s*ASSOCIES\b"
    r"|\bCO\.(?=\s|$|,|\))"
    r"|&\s*CO(?=\s*(?:$|\(|KG\b))"
    r"|\b(?:AG|SPC)(?=\s*(?:$|\())"
    r"|\bBANK\s+OF\b"
    r"|\bBANK,?\s+N\.?A\.?\b"
    r")",
    re.IGNORECASE,
)

# Context-sensitive corporate markers (`CO`, `BANK`, `NV`): only admitted in Tier 3 when the name
# carries institutional token structure (blocking `HENRY CO`, `DAVID CO /CA/`, `ROBERT BANK`,
# `ROBERT A BANK`, `JONES JOHN NV`, `JONES JOHN A NV`).
_BARE_CO_RE = re.compile(r"\bCO(?=\s*(?:$|\(|OF\b|USA\b|KG\b|PJSC\b|P\.J\.S\.C\b|S\.A\b))", re.IGNORECASE)
_BARE_BANK_RE = re.compile(r"\bBANK\b", re.IGNORECASE)
_BARE_NV_RE = re.compile(r"\bNV(?=\s*(?:$|\())", re.IGNORECASE)


# --- Data structures ------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SecOwnerClassification:
    """Fail-closed classification result for one SEC reporting owner CIK."""

    owner_cik: str
    canonical_name: str | None
    owner_names: tuple[str, ...]
    rel_types: tuple[str, ...]
    classification: str  # sec_registrant | sec_reporting_trust | sec_person | held
    entity_kind: str | None  # organization | person | None
    source_system: str | None  # sec | sec_person | None
    org_kind: str | None  # sec_registrant | sec_reporting_trust | None
    primary_role: str | None  # sec_insider | None
    audience: str  # publishable | internal_evidence_only
    ruling: str
    disposition: str  # closed | held
    reason: str
    already_known_org: bool = False


@dataclass(slots=True)
class SecOwnerKindLanding:
    """Batch classification output over all `sec-owner-kind` items, ready for Integrator 2 wiring."""

    classifications: list[SecOwnerClassification] = field(default_factory=list)
    by_cik: dict[str, SecOwnerClassification] = field(default_factory=dict)
    org_specs: list[dict[str, Any]] = field(default_factory=list)
    person_specs: list[dict[str, Any]] = field(default_factory=list)
    claims: list[dict[str, Any]] = field(default_factory=list)
    decided_by_cik: dict[str, str] = field(default_factory=dict)
    # Lockstep maps for `relationships.py` (`'organization' | 'person' | 'ambiguous'`) and `landing.py`
    # (`cik -> (org_kind, audience)`) so edges, `sec-role-other`, and org audiences stay consistent.
    owner_kind_by_cik: dict[str, str] = field(default_factory=dict)
    org_classification_by_cik: dict[str, tuple[str, str]] = field(default_factory=dict)
    counts: dict[str, int] = field(default_factory=dict)


# --- Shared predicates & L1 claim helper ----------------------------------------------------------


def has_trust_or_family_marker(name: str) -> bool:
    """Return True iff `name` carries a trust, GRAT, dated trust, estate, or family vehicle marker."""
    return bool(_TRUST_BASE_RE.search(name) or _TRUST_EXTRA_RE.search(name))


def rl4_owner_org_classification(name: str) -> tuple[str, str]:
    """Shared RL4 organization owner classifier (`(org_kind, audience)`), usable by both
    `sec_owner_kind.py` and `landing.py` so family foundations/LPs, estates, trusts, and GRATs
    ALWAYS land `sec_reporting_trust` with `audience='internal_evidence_only'`."""
    if has_trust_or_family_marker(name):
        return KIND_TRUST, INTERNAL
    return KIND_CORP, PUBLISHABLE


def _word_tokens(name: str) -> list[str]:
    return _WORD_RE.findall(name)


def _has_single_letter_token(tokens: Sequence[str]) -> bool:
    return any(len(tok) == 1 and tok.isalpha() for tok in tokens)


def _match_corporate_marker(name: str) -> str | None:
    """Return the matched corporate marker string if `name` carries an unambiguous institutional
    corporate marker, else None.

    Enforces context guards on bare `CO`, `BANK`, and `NV` so natural-person surnames or unslashed
    state abbreviations (`HENRY CO`, `DAVID CO /CA/`, `ROBERT BANK`, `JONES JOHN NV`) never match.
    """
    if m := _STRONG_CORP_MARKER_RE.search(name):
        return m.group(0).upper()

    # Context-sensitive markers require no trailing `/ST` person suffix (handled in Tier 2) and
    # institutional token structure (no 2-token surname, no single-letter middle initial).
    if _match_slash_state_suffix(name) is not None:
        return None
    tokens = _word_tokens(name)

    if _BARE_BANK_RE.search(name):
        if len(tokens) >= 3 and not _has_single_letter_token(tokens):
            return "BANK"
        return None

    if _BARE_CO_RE.search(name):
        if len(tokens) >= 3 and not _has_single_letter_token(tokens):
            return "CO"
        return None

    if _BARE_NV_RE.search(name):
        # Unpunctuated trailing `NV` (unlike `N.V.`) can be a Nevada tag on a person (`JONES JOHN NV`).
        # Admit only with corporate punctuation (`&` or `(`) or >= 4 non-initial tokens.
        if "&" in name or "(" in name or (len(tokens) >= 4 and not _has_single_letter_token(tokens)):
            return "NV"
        return None

    return None


def has_corporate_marker(name: str) -> bool:
    """Return True iff `name` carries an unambiguous institutional/corporate marker (excludes bare SA/SE)."""
    return _match_corporate_marker(name) is not None


def _match_slash_state_suffix(name: str) -> str | None:
    """Return uppercase 2-letter US state/territory code if `name` ends with `/ST` or `/ST/`, else None."""
    match = _SLASH_STATE_RE.search(name)
    if match:
        code = match.group(1).upper()
        if code in US_STATE_POSTAL_CODES:
            return code
    return None


def make_rl4_owner_claim(
    cik: str,
    *,
    entity_kind: str,
    source_system: str,
    source_sha256: str = RL4_STANDING_EDGES_SHA256,
    method_version: str = RL4_METHOD,
) -> dict[str, Any]:
    """Build an L1 `source/bundle-identifier-claims` row matching `landing.py:423, 1824, 1851` verbatim."""
    locator = f"rl4_standing_role_edges.parquet owner_cik={cik}"
    claim_id = f"clm-{_sha16(RL4_EDGES, locator, source_system, cik, None, None, None)}"
    return {
        "claim_id": claim_id,
        "source_system": source_system,
        "source_identifier": cik,
        "raw_value": cik,
        "entity_kind": entity_kind,
        "holder_system": None,
        "holder_identifier": None,
        "claim_source": method_version,
        "upstream_status": None,
        "valid_from": None,
        "valid_through": None,
        "locator": locator,
        "source_sha256": source_sha256,
    }


# --- Core deterministic classifier ----------------------------------------------------------------


def classify_sec_owner(
    owner_cik: str,
    owner_names: Sequence[str],
    rel_types: Iterable[str],
    *,
    known_issuer_ciks: AbstractSet[str],
    known_sec_org_ciks: AbstractSet[str],
) -> SecOwnerClassification:
    """Classify one SEC Form 3/4/5 reporting owner under strict fail-closed privacy precedence.

    Canonical name matches `relationships.py:1013` (`MAX(owner_name)` over distinct non-blank names).

    Precedence order:
    1. Trust / GRAT / estate / family private vehicle -> `sec_reporting_trust`
       (`internal_evidence_only`, `e3-s8-trust-landed`). Never `publishable`.
    2. Natural-person `/ST/` suffix (single name, not a known org, no strong corporate marker) ->
       `sec_person` (`internal_evidence_only`, `e3-s8-slash-person-landed`). Never `publishable`.
    3. Institutional corporate organization -> `sec_registrant` (`publishable`, `e3-s8-corp-landed`)
       when either:
       (a) `owner_cik` is in `known_issuer_ciks` or `known_sec_org_ciks`, OR
       (b) single distinct name, NOT in `rulings.S8_CONFIRMED_PERSONS`, NO `officer_of` in
           `rel_types`, and `_match_corporate_marker(name)` succeeds.
    4. Remainder -> `held` (`internal_evidence_only`, `e3-s8-owner-kind-held`).
    """
    cik = (owner_cik or "").strip()
    cleaned_names = tuple(sorted({(n or "").strip() for n in owner_names if (n or "").strip()}))
    cleaned_rels = tuple(sorted({(r or "").strip() for r in rel_types if (r or "").strip()}))
    # Align with `relationships.py:1013` (`MAX(owner_name)`).
    canonical = cleaned_names[-1] if cleaned_names else None
    is_known_org = cik in known_issuer_ciks or cik in known_sec_org_ciks

    def _held(reason: str) -> SecOwnerClassification:
        return SecOwnerClassification(
            owner_cik=cik,
            canonical_name=canonical,
            owner_names=cleaned_names,
            rel_types=cleaned_rels,
            classification=KIND_HELD,
            entity_kind=None,
            source_system=None,
            org_kind=None,
            primary_role=None,
            audience=INTERNAL,
            ruling=RULING_OWNER_KIND_HELD,
            disposition="held",
            reason=reason,
            already_known_org=is_known_org,
        )

    if not _CIK_RE.fullmatch(cik) or not cleaned_names:
        return _held("invalid_cik_or_blank_name")

    # Precedence 1 (fail-closed privacy): Trust / GRAT / dated trust / estate / family vehicle.
    for name in cleaned_names:
        if has_trust_or_family_marker(name):
            return SecOwnerClassification(
                owner_cik=cik,
                canonical_name=canonical,
                owner_names=cleaned_names,
                rel_types=cleaned_rels,
                classification=KIND_TRUST,
                entity_kind="organization",
                source_system="sec",
                org_kind=KIND_TRUST,
                primary_role=None,
                audience=INTERNAL,
                ruling=RULING_TRUST_LANDED,
                disposition="closed",
                reason="trust_grat_estate_or_family_vehicle",
                already_known_org=is_known_org,
            )

    # Precedence 2: Natural-person SEC state disambiguation suffix `/ST` or `/ST/` (case-insensitive).
    # Only STRONG corporate markers override Tier 2 (so `DAVID CO /CA/` lands `sec_person`, while
    # `NATIONWIDE LIFE INSURANCE CO /OH` falls through to Tier 3 `sec_registrant`).
    if len(cleaned_names) == 1 and not is_known_org and not _STRONG_CORP_MARKER_RE.search(cleaned_names[0]):
        if state_code := _match_slash_state_suffix(cleaned_names[0]):
            return SecOwnerClassification(
                owner_cik=cik,
                canonical_name=cleaned_names[0],
                owner_names=cleaned_names,
                rel_types=cleaned_rels,
                classification=KIND_SLASH_PERSON,
                entity_kind="person",
                source_system="sec_person",
                org_kind=None,
                primary_role="sec_insider",
                audience=INTERNAL,
                ruling=RULING_SLASH_PERSON_LANDED,
                disposition="closed",
                reason=f"slash_state_person_suffix:{state_code}",
                already_known_org=False,
            )

    # Precedence 3(a): Verified SEC issuer or already-landed SEC organization CIK.
    if is_known_org:
        return SecOwnerClassification(
            owner_cik=cik,
            canonical_name=canonical,
            owner_names=cleaned_names,
            rel_types=cleaned_rels,
            classification=KIND_CORP,
            entity_kind="organization",
            source_system="sec",
            org_kind=KIND_CORP,
            primary_role=None,
            audience=PUBLISHABLE,
            ruling=RULING_CORP_LANDED,
            disposition="closed",
            reason="known_issuer_or_sec_org_cik",
            already_known_org=True,
        )

    # Precedence 3(b): Unambiguous institutional corporate entity marker.
    if len(cleaned_names) > 1:
        return _held("multiple_distinct_names")
    if cik in S8_CONFIRMED_PERSONS:
        return _held("confirmed_natural_person_s8")
    if "officer_of" in cleaned_rels:
        return _held("officer_of_without_known_org_cik")

    if marker := _match_corporate_marker(cleaned_names[0]):
        return SecOwnerClassification(
            owner_cik=cik,
            canonical_name=cleaned_names[0],
            owner_names=cleaned_names,
            rel_types=cleaned_rels,
            classification=KIND_CORP,
            entity_kind="organization",
            source_system="sec",
            org_kind=KIND_CORP,
            primary_role=None,
            audience=PUBLISHABLE,
            ruling=RULING_CORP_LANDED,
            disposition="closed",
            reason=f"corporate_marker:{marker}",
            already_known_org=False,
        )

    # Precedence 4: Fail-closed remainder stays safely held.
    return _held("unclassified_ambiguous_owner")


# --- Batch classification & spec/claim builders ---------------------------------------------------


def _spec_and_claim_for_classification(
    res: SecOwnerClassification,
    *,
    source_sha256: str,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """Build a `_seed_data` / `landing` entity spec and matching L1 claim for a newly minted owner."""
    if res.classification == KIND_HELD or res.canonical_name is None:
        return None, None
    if res.entity_kind == "organization":
        if res.already_known_org:
            return None, None  # Existing landed `sec` org entity already holds this CIK and its L1 claim
        anchor = ("sec", res.owner_cik)
        spec = {
            "kind": "organization",
            "anchor": anchor,
            "row": {
                "canonical_name": res.canonical_name,
                "org_kind": res.org_kind,
                "state": None,
                "country": None,
                "status": "active",
                "audience": res.audience,
            },
            "identifiers": [(*anchor, True, None, None)],
            "labels": [("canonical", res.canonical_name, None, None)],
            "parent": None,
            "events": [],
        }
        claim = make_rl4_owner_claim(
            res.owner_cik,
            entity_kind="organization",
            source_system="sec",
            source_sha256=source_sha256,
        )
        return spec, claim
    if res.entity_kind == "person":
        anchor = ("sec_person", res.owner_cik)
        spec = {
            "kind": "person",
            "anchor": anchor,
            "row": {
                "canonical_name": res.canonical_name,
                "normalized_name": _normalized_name(res.canonical_name),
                "birth_year": None,
                "primary_role": "sec_insider",
                "status": "active",
                "audience": INTERNAL,
            },
            "identifiers": [(*anchor, True, None, None)],
            "labels": [("canonical", res.canonical_name, None, None)],
        }
        claim = make_rl4_owner_claim(
            res.owner_cik,
            entity_kind="person",
            source_system="sec_person",
            source_sha256=source_sha256,
        )
        return spec, claim
    return None, None


def classify_sec_owners_from_edges(
    edges_table: Any,
    *,
    known_issuer_ciks: AbstractSet[str],
    known_sec_org_ciks: AbstractSet[str],
    target_ciks: AbstractSet[str] | None = None,
    source_sha256: str = RL4_STANDING_EDGES_SHA256,
) -> SecOwnerKindLanding:
    """Aggregate `owner_name`s and `relationship_type`s per CIK from RL4 standing edges and classify."""
    con = duckdb.connect()
    try:
        con.register("s", edges_table)
        if target_ciks is not None:
            cik_list = sorted(target_ciks)
            rows = con.execute(
                """
                SELECT
                  subject_identifier AS cik,
                  list(DISTINCT owner_name ORDER BY owner_name) AS names,
                  list(DISTINCT relationship_type ORDER BY relationship_type) AS rel_types
                FROM s
                WHERE NOT self_edge AND subject_identifier IN (SELECT UNNEST(?))
                GROUP BY subject_identifier
                ORDER BY subject_identifier
                """,
                [cik_list],
            ).fetchall()
        else:
            rows = con.execute(
                """
                SELECT
                  subject_identifier AS cik,
                  list(DISTINCT owner_name ORDER BY owner_name) AS names,
                  list(DISTINCT relationship_type ORDER BY relationship_type) AS rel_types
                FROM s
                WHERE NOT self_edge
                GROUP BY subject_identifier
                ORDER BY subject_identifier
                """
            ).fetchall()
    finally:
        con.close()

    out = SecOwnerKindLanding()
    found_ciks: set[str] = set()
    for cik, names, rels in rows:
        found_ciks.add(cik)
        res = classify_sec_owner(
            cik,
            names,
            rels,
            known_issuer_ciks=known_issuer_ciks,
            known_sec_org_ciks=known_sec_org_ciks,
        )
        out.classifications.append(res)
        out.by_cik[cik] = res
        out.decided_by_cik[cik] = res.ruling
        out.owner_kind_by_cik[cik] = res.entity_kind if res.entity_kind is not None else "ambiguous"
        if res.entity_kind == "organization" and res.org_kind is not None:
            out.org_classification_by_cik[cik] = (res.org_kind, res.audience)
        spec, claim = _spec_and_claim_for_classification(res, source_sha256=source_sha256)
        if spec is not None:
            if spec["kind"] == "organization":
                out.org_specs.append(spec)
            else:
                out.person_specs.append(spec)
        if claim is not None:
            out.claims.append(claim)

    if target_ciks is not None:
        if missing := sorted(set(target_ciks) - found_ciks):
            raise ValueError(f"Target sec-owner-kind CIKs missing from RL4 standing edges: {missing[:10]}")

    by_class = Counter(c.classification for c in out.classifications)
    by_ruling = Counter(c.ruling for c in out.classifications)
    by_audience = Counter(c.audience for c in out.classifications)
    out.counts = {
        "total": len(out.classifications),
        "publishable_corp": by_class.get(KIND_CORP, 0),
        "publishable_corp_known_org": sum(
            1 for c in out.classifications if c.classification == KIND_CORP and c.already_known_org
        ),
        "publishable_corp_new_org": sum(
            1 for c in out.classifications if c.classification == KIND_CORP and not c.already_known_org
        ),
        "internal_trust": by_class.get(KIND_TRUST, 0),
        "internal_slash_person": by_class.get(KIND_SLASH_PERSON, 0),
        "held": by_class.get(KIND_HELD, 0),
        "closed_total": sum(1 for c in out.classifications if c.disposition == "closed"),
        "claims": len(out.claims),
        "audience_publishable": by_audience.get(PUBLISHABLE, 0),
        "audience_internal": by_audience.get(INTERNAL, 0),
        **{f"ruling:{k}": v for k, v in sorted(by_ruling.items())},
    }
    return out


def classify_pinned_sec_owner_kind(
    pins: Pins | None = None,
    *,
    review_queue_path: Path,
    entity_identifiers_path: Path | None = None,
    known_sec_org_ciks: AbstractSet[str] | None = None,
) -> SecOwnerKindLanding:
    """Classify every `sec-owner-kind` row in `review_queue_path` using pinned `rl4-standing-edges`
    and `rl4-issuer-ciks` (digest-verified via `pins`)."""
    pins = load_pins() if pins is None else pins
    edges_pin = pins[RL4_EDGES]
    if edges_pin.sha256 != RL4_STANDING_EDGES_SHA256:
        raise ValueError(
            f"rl4-standing-edges sha256 {edges_pin.sha256} != expected {RL4_STANDING_EDGES_SHA256}"
        )

    rq = pq.read_table(review_queue_path, columns=["category", "left_source_identifier"]).to_pylist()
    target_ciks = frozenset(
        r["left_source_identifier"] for r in rq if r["category"] == SEC_OWNER_KIND_CATEGORY
    )

    issuers_tbl = pins.table(RL4_ISSUERS, columns=["source_identifier"])
    known_issuers = frozenset(issuers_tbl["source_identifier"].to_pylist())

    if known_sec_org_ciks is not None:
        known_orgs = frozenset(known_sec_org_ciks)
    elif entity_identifiers_path is not None:
        con = duckdb.connect()
        try:
            con.register("eid", pq.read_table(
                entity_identifiers_path,
                columns=["entity_kind", "source_system", "source_identifier"],
            ))
            known_orgs = frozenset(
                r[0]
                for r in con.execute(
                    "SELECT DISTINCT source_identifier FROM eid "
                    "WHERE entity_kind = 'organization' AND source_system = 'sec'"
                ).fetchall()
            )
        finally:
            con.close()
    else:
        known_orgs = frozenset()

    return classify_sec_owners_from_edges(
        pins.table(RL4_EDGES),
        known_issuer_ciks=known_issuers,
        known_sec_org_ciks=known_orgs,
        target_ciks=target_ciks,
        source_sha256=edges_pin.sha256,
    )
