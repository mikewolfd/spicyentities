"""Deterministic, fail-closed classifier for SEC Forms 3/4/5 `sec-owner-kind` queue items (ss-szz0, seed-v32).

Classifies ambiguous SEC EDGAR reporting owners queued under `sec-owner-kind` using strict
fail-closed privacy precedence so **zero natural persons, zero trusts/GRATs, and zero family
foundations/family partnerships** can ever be promoted to `publishable`:

1. **Trust / GRAT / Family Vehicle (`sec_reporting_trust`, `internal_evidence_only`,
   `e3-s8-trust-landed`):**
   Matches `rulings.TRUST_MARKERS`, trust instrument dates (`U/A/D`, `U/T/A`, `dtd.`), and
   family private vehicles (`Family Foundation`, `Family Limited Partnership`, `Family LP`,
   `Family Office`). Evaluated FIRST so no trust/GRAT/family vehicle ever leaks into corporate
   markers (e.g. `E.J. Elliott Family Limited Partnership` -> `sec_reporting_trust`, internal).
2. **Natural-Person `/ST/` Suffix (`sec_person`, `internal_evidence_only`,
   `e3-s8-slash-person-landed`):**
   Single-name owner NOT in `known_issuer_ciks`/`known_sec_org_ciks`, with NO institutional
   corporate marker, ending in a US state/territory SEC disambiguation tag `\\s*/[A-Z]{2}/?$`
   (e.g. `JONES DAVID A /WI`, `POWER JOHN C /CA/`, `MCCONNELL JOHN P/OH`).
3. **Institutional Corporate Organizations (`sec_registrant`, `publishable`,
   `e3-s8-corp-landed`):**
   Matches either:
   (a) `owner_cik` already verified in `known_issuer_ciks` or `known_sec_org_ciks`, OR
   (b) single-name owner (`len(distinct_names) == 1`), NOT in `rulings.S8_CONFIRMED_PERSONS`,
       NO `officer_of` relationship in `rel_types`, carrying an unambiguous institutional/corporate
       legal entity marker (`INSURANCE`, `MUTUAL`, `BANK`, `BANCORP`, `LIMITED PARTNERSHIP`, `LLP`,
       `PLC`, `GMBH`, `ULC`, `SLP`, `PJSC`, `SICAV`, `ANSTALT`, `COMMV`, `UG haftungsbeschrankt`,
       `S.a.r.l.`, `S.A.`, `S.r.l.`, `S.C.A.`, `SCSp`, `B.V.`, `N.V.`, trailing `NV`/`AG`/`A/S`/`SPC`,
       `COOPERATIVE`, `WORKERS UNITED`, `SEIU`, `HOLDINGS` / `HOLDING <legal-form>`, `CAPITAL`,
       `VENTURES`, `INVESTMENTS`, `INVESTORS`, `ADVISORS`, `ADVISERS`, `COMPANY`, `CO.`, `GROUP`,
       `PARTNERS`, `FINANCIAL`, `EQUITY`, `SECURITIES`, `INVESTMENT BOARD/AUTHORITY/COUNCIL`,
       `& Associes`).
   **STRICTLY EXCLUDES** bare `SA` / `(SA)` (protects Portuguese-surname/tagged individuals such as
   `SA THOMAS A`, `Sa Neto Francisco`, `de Sa Paul`, `Sa Vieira Baiardi Juliana`,
   `AGRAWAL SHANTANU (SA)`) and standalone `FOUNDATION` (keeps private foundations non-publishable).
4. **Remainder (`held`, `internal_evidence_only`, `e3-s8-owner-kind-held`):**
   Multi-name individuals, `/ADV`, `/ FA`, trailing `/`, numeric-tag individuals (`02494`, `(RK2)`,
   `1962`, `(2026)`, `N/A`), non-family foundations, bare `SA` names, and any other ambiguous owner
   remain safely held in `review-queue`.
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
from spicyentities.landing import _normalized_name
from spicyentities.relationships import RL4_EDGES, RL4_ISSUERS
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

# Tier 1: Trust, GRAT, dated trust agreement, and family private vehicles.
_TRUST_BASE_RE = re.compile(TRUST_MARKERS)
_TRUST_EXTRA_RE = re.compile(
    r"(?:"
    r"\b(?:U/A/D|U/T/A|DTD\.?)\b"
    r"|\bfamily\s+(?:foundation|limited\s+partnership|l\.?p\.?|office)\b"
    r")",
    re.IGNORECASE,
)

# Tier 2: SEC EDGAR trailing natural-person state disambiguation suffix (e.g. `/CA/`, `/WI`, `/OH`).
_SLASH_STATE_RE = re.compile(r"\s*/([A-Z]{2})/?$")

# Tier 3: Unambiguous institutional / corporate legal & entity markers.
# CRITICAL PRIVACY INVARIANTS:
# - NEVER matches bare `SA` or `(SA)` (only punctuated `S.A.` / `S.A. de C.V.` / `S.a.r.l.` / `S.C.A.`).
# - NEVER matches standalone `FOUNDATION` (keeps private foundations held or internal trust).
# - NEVER matches bare surname `HOLDING` without plural `HOLDINGS` or a legal/corporate suffix
#   (protects confirmed natural persons with surname Holding in `rulings.S8_CONFIRMED_PERSONS`).
_CORP_MARKER_RE = re.compile(
    r"(?:"
    # Core financial, insurance, banking, union, sovereign, and institutional entity nouns
    r"\b(?:INSURANCE|MUTUAL|BANK|BANCORP|LIMITED\s+PARTNERSHIP|COOPERATIVE|"
    r"WORKERS\s+UNITED|SEIU|HOLDINGS|CAPITAL|VENTURES|INVESTMENTS|INVESTORS|"
    r"ADVISORS|ADVISERS|COMPANY|GROUP|PARTNERS|FINANCIAL|EQUITY|SECURITIES)\b"
    r"|\bLIFE\s+(?:&|AND)\s+(?:CASUALTY|HEALTH|ANNUITY)\b"
    r"|\bINVESTMENT\s+(?:BOARD|AUTHORITY|COUNCIL)\b"
    r"|\bHOLDING\s+(?:CO\.?|CORP\.?|COMPANY|GROUP|GMBH|AG|B\.?V\.?|N\.?V\.?|"
    r"S\.?A\.?R\.?L\.?|S\.A\s+R\.L\.?|S\.A\.|LLC|L\.?P\.?|LIMITED|INC\.?|LTD\.?|"
    r"SAS|SRL|PJSC|ULC|II|III|IV)\b"
    # International and US legal entity designators (never bare SA!)
    r"|\b(?:LLP|L\.L\.P\.?|PLC|P\.L\.C\.?|GMBH|ULC|SLP|PJSC|P\.J\.S\.C\.?|"
    r"SICAV|ANSTALT|COMMV|SCSP)\b"
    r"|\bS\.A\.R\.L\.?|\bS\.A\s+R\.L\.?|\bSARL\b"
    r"|\bS\.A\.(?=\s|$|,|\))"
    r"|\bS\.R\.L\.?|\bS\.C\.A\.?|\bB\.V\.?|\bN\.V\.?"
    r"|\bA\.S\.(?=\s|$|,)|\bA/S(?=\s|$|,)"
    r"|\bUG\s+HAFTUNGSBESCHRANKT\b"
    r"|&\s*ASSOCIES\b"
    # Punctuated `CO.` or contextual `CO` (end-of-string, before state tag, parens, OF/USA/KG/etc.)
    r"|\bCO\.(?=\s|$|,|\))"
    r"|\bCO(?=\s*(?:$|/[A-Z]{2}/?$|\(|OF\b|USA\b|KG\b|PJSC\b|P\.J\.S\.C\b|S\.A\b))"
    # Trailing European / offshore designators (`NV`, `AG`, `SPC`, `SE`) anchored at end or before `(`
    r"|\b(?:NV|AG|SPC)(?=\s*(?:$|\())"
    r"|\bSE(?=\s*$)"
    r")",
    re.IGNORECASE,
)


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
    decided_by_cik: dict[str, str] = field(default_factory=dict)
    counts: dict[str, int] = field(default_factory=dict)


# --- Core deterministic classifier ----------------------------------------------------------------


def has_trust_or_family_marker(name: str) -> bool:
    """Return True iff `name` carries a trust, GRAT, dated trust agreement, or family vehicle marker."""
    return bool(_TRUST_BASE_RE.search(name) or _TRUST_EXTRA_RE.search(name))


def has_corporate_marker(name: str) -> bool:
    """Return True iff `name` carries an unambiguous institutional/corporate marker (excludes bare SA)."""
    return _CORP_MARKER_RE.search(name) is not None


def _match_slash_state_suffix(name: str) -> str | None:
    """Return the 2-letter US state/territory code if `name` ends with `/ST` or `/ST/`, else None."""
    match = _SLASH_STATE_RE.search(name)
    if match and match.group(1) in US_STATE_POSTAL_CODES:
        return match.group(1)
    return None


def classify_sec_owner(
    owner_cik: str,
    owner_names: Sequence[str],
    rel_types: Iterable[str],
    *,
    known_issuer_ciks: AbstractSet[str],
    known_sec_org_ciks: AbstractSet[str],
) -> SecOwnerClassification:
    """Classify one SEC Form 3/4/5 reporting owner under strict fail-closed privacy precedence.

    Precedence order:
    1. Trust / GRAT / family private vehicle -> `sec_reporting_trust` (`internal_evidence_only`,
       `e3-s8-trust-landed`). Never `publishable`.
    2. Natural-person `/ST/` suffix (single name, not a known org, no corporate marker) ->
       `sec_person` (`internal_evidence_only`, `e3-s8-slash-person-landed`). Never `publishable`.
    3. Institutional corporate organization -> `sec_registrant` (`publishable`, `e3-s8-corp-landed`)
       when either:
       (a) `owner_cik` is in `known_issuer_ciks` or `known_sec_org_ciks`, OR
       (b) single distinct name, NOT in `rulings.S8_CONFIRMED_PERSONS`, NO `officer_of` in
           `rel_types`, and `has_corporate_marker(name)` is True (strictly excluding bare `SA`).
    4. Remainder -> `held` (`internal_evidence_only`, `e3-s8-owner-kind-held`).
    """
    cik = (owner_cik or "").strip()
    cleaned_names = tuple(sorted({(n or "").strip() for n in owner_names if (n or "").strip()}))
    cleaned_rels = tuple(sorted({(r or "").strip() for r in rel_types if (r or "").strip()}))
    canonical = cleaned_names[0] if cleaned_names else None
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

    # Precedence 1 (fail-closed privacy): Trust / GRAT / dated trust / family foundation or LP.
    # Evaluated before corporate markers so e.g. `E.J. Elliott Family Limited Partnership` never
    # leaks to `publishable`.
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
                reason="trust_grat_or_family_vehicle",
                already_known_org=is_known_org,
            )

    # Precedence 2: Natural-person SEC state disambiguation suffix `/ST` or `/ST/`.
    if len(cleaned_names) == 1 and not is_known_org and not has_corporate_marker(cleaned_names[0]):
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
    # Multi-name owners, confirmed natural persons (`S8_CONFIRMED_PERSONS`), and corporate officers
    # (`officer_of` without a known issuer/org CIK) are strictly refused from `publishable`.
    if len(cleaned_names) > 1:
        return _held("multiple_distinct_names")
    if cik in S8_CONFIRMED_PERSONS:
        return _held("confirmed_natural_person_s8")
    if "officer_of" in cleaned_rels:
        return _held("officer_of_without_known_org_cik")

    match = _CORP_MARKER_RE.search(cleaned_names[0])
    if match is not None:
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
            reason=f"corporate_marker:{match.group(0).upper()}",
            already_known_org=False,
        )

    # Precedence 4: Fail-closed remainder stays safely held.
    return _held("unclassified_ambiguous_owner")


# --- Batch classification & spec builders ---------------------------------------------------------


def _spec_for_classification(res: SecOwnerClassification) -> dict[str, Any] | None:
    """Build a `_seed_data` / `landing` entity spec for a newly classified (unlanded) owner."""
    if res.classification == KIND_HELD or res.canonical_name is None:
        return None
    if res.entity_kind == "organization":
        if res.already_known_org:
            return None  # Existing landed `sec` org entity already holds this CIK
        anchor = ("sec", res.owner_cik)
        return {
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
    if res.entity_kind == "person":
        anchor = ("sec_person", res.owner_cik)
        return {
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
    return None


def classify_sec_owners_from_edges(
    edges_table: Any,
    *,
    known_issuer_ciks: AbstractSet[str],
    known_sec_org_ciks: AbstractSet[str],
    target_ciks: AbstractSet[str] | None = None,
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
        if (spec := _spec_for_classification(res)) is not None:
            if spec["kind"] == "organization":
                out.org_specs.append(spec)
            else:
                out.person_specs.append(spec)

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
    )
