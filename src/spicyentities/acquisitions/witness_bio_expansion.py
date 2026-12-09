"""Congressional Witness Bio-Signal & Verified 3B-A Expansion acquisition & landing bundle builder
(Wave 3, ``WITNESS-BIO-EXPANSION``, ``seed-v36``).

Expands congressional hearing witness linking and corroborated public minting using two read-only
upstream inputs while enforcing a hard **ZERO-PII wall** and keeping all 31 open quarantine holds,
statutory walls, and precision gates intact:

1. **Slice 3A — Link-Only Bridges onto Existing ``seed-v35`` Publishable People (``+0`` ledger IDs):**
   - **3A-1 (``bio_contact_hmac_bridge``, ``witness-bio-contact-hmac@v1``, ``E4``):** Unmatched
     clean CT ``witness_key`` shares an exact low-frequency (``<= 4`` distinct surnames across the
     corpus) ``email_hmac``, ``phone_hmac``, or ``address_hmac`` with an existing active
     ``publishable`` ``seed-v35`` ``ct_witness_appearance`` AND passes strict person-name,
     generational-suffix, middle-name, and temporal compatibility guards.
   - **3A-2 (``bio_domain_bar_orcid_bridge``, ``witness-bio-domain-bar-orcid@v1``, ``E4``):**
     Unmatched clean CT ``witness_key`` shares an exact ``orcid``, specific non-generic
     ``bar_admission``, or non-generic institutional ``work_email_domain`` with an existing active
     ``publishable`` ``seed-v35`` witness or spine person's organization (excluding vanity
     self-surname domains and FEC campaign committees) AND passes strict full-name & suffix guards.
   - **3A-3 (``bio_3ba_career_org_bridge``, ``witness-bio-3ba-career-org@v1``, ``E4``):**
     Unmatched clean CT ``witness_key`` from the verified ``3B-A`` disclosure cohort whose verified
     ``employment``/``fiduciary``/``represented_entity`` organization matches an existing active
     ``publishable`` ``seed-v35`` person's organization/affiliation via ``WITNESS-LINKS-V2``
     anti-mega-org / 2-token-overlap / state-mismatch guards, plus 1-hop propagation onto already
     linked Slice 3A targets on the same existing ``person_id``.

2. **Slice 3B — Corroborated Public Witness Mints (``+N`` net-new ``hearing_witness`` IDs, pinned in
   ``source/witness-public-mint-admissions`` under ``owner-witness-publication@2026-12-08-v3``):**
   - **3B-1 (``bio_hmac_repeat_cluster``, ``witness-bio-hmac-repeat-dedupe@v1``, ``E4``,
     ``tier_3b_bio_hmac_repeat``):** Two or more remaining unmatched clean ``witness_key``s bridged
     by low-frequency ``email_hmac``, ``phone_hmac``, ``address_hmac``, ``orcid``, specific
     ``bar_admission``, or non-generic ``work_email_domain`` + strict name compatibility, refined
     via zero-dep pure-Python Louvain/Leiden (``matcher.apply_anti_chaining_gate``) and component
     conflict checks, then minted as a corroborated multi-appearance public ``hearing_witness``.
   - **3B-2 (``bio_3ba_verified_disclosure_mint``, ``tier_3b_bio_3ba_disclosure``):** Remaining
     unmatched clean ``witness_key``s from the verified ``3B-A`` ``witness_career_claims`` /
     ``witness_grant_disclosures`` cohort passing ALL ``witness_public_mint.py`` hygiene, non-org,
     zero-PII, and quarantine filters, minted as corroborated public ``hearing_witness`` entities.

**ZERO-PII IRON WALL (HARD):**
``internal_dedupe_signals.parquet`` is strictly a read-only offline corroboration input. ZERO
HMAC hex strings, email addresses, phone numbers, street addresses, or raw bio/quote text may EVER
be written to any output table, admission receipt, justification, audit JSON, or public artifact.
Only non-PII method codes, ``witness_key``s, canonical human names, and redacted structural
evidence tokens (e.g. ``shared_contact_hmac:email``, ``shared_work_domain:harvard.edu``,
``verified_3ba_disclosure:federal_grant_contract``) are emitted, enforced by ``assert_zero_bio_pii``.

Nothing in this module performs network or filesystem I/O at import time.
"""

from __future__ import annotations

import argparse
import io
import json
import random
import re
import sys
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import spicy_docs_persons as sdp

from spicyentities.acquisitions.ct_official_witnesses import (
    CT_RELEASE,
    extract_hearing_year,
    validate_witness_key,
)
from spicyentities.acquisitions.fec_candidates import (
    assert_no_emitted_pii,
    redact_pii_for_detail,
)
from spicyentities.acquisitions.manifest import (
    atomic_write_bytes,
    atomic_write_json,
    relative_posix,
    sha256_bytes,
    sha256_file,
    utc_now_iso,
    verify_receipt_digests,
)
from spicyentities.acquisitions.witness_links_v2 import (
    FORBIDDEN_TARGET_ROLES,
    FORBIDDEN_TARGET_SYSTEMS,
    GENERIC_ORGS,
    _domain_brand_tokens,
    match_lda_org_strings,
    normalize_org_for_lda,
)
from spicyentities.acquisitions.witness_public_mint import (
    _CONSUMER_OR_GENERIC_EMAIL_DOMAINS,
    DEFAULT_FALLBACK_VALID_FROM,
    EXCLUDED_WITNESS_TYPES,
    HELD_WITNESS_CANDIDATES_SCHEMA,
    INTERNAL_AUDIENCE,
    MAX_WITNESS_CAREER_SPAN_YEARS,
    PINNED_CT_UPSTREAM_FILES,
    PRIMARY_ROLE_WITNESS,
    PUBLIC_AUDIENCE,
    SYSTEM_WITNESS,
    WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA,
    WITNESS_PUBLIC_MINT_DEDUPE_LINKS_SCHEMA,
    WITNESS_PUBLIC_MINT_MEMBERSHIPS_SCHEMA,
    WITNESS_PUBLIC_MINT_PEOPLE_SCHEMA,
    WITNESS_PUBLICATION_V3,
    CleanedWitnessName,
    _build_claims_bulk_arrow,
    _clean_str,
    _empty_table,
    _max_weight_spanning_forest,
    _parse_iso_timestamp,
    _receipt_bytes_match,
    _table_from_rows,
    clean_witness_name,
    load_challenge_negatives,
    verify_ct_raw_pins,
)
from spicyentities.bundles import Pins
from spicyentities.guards import PERSON_PRIMARY_ROLES, system_pattern
from spicyentities.landing import _sha16
from spicyentities.landing_people import PeopleLanding, empty_people_landing, land_people_bulk
from spicyentities.matcher import (
    MatcherConfig,
    PersonMatchInput,
    ScoredCandidatePair,
    SpicyDocsPersonsNormalizer,
    apply_anti_chaining_gate,
    project_person_record,
)
from spicyentities.precision import PostEstimateAuditEntry, make_json_audit_validator
from spicyentities.witness_v2 import MAX_TEMPORAL_GAP_YEARS

# --- Bundle identity, methods, tiers, rulings, and pin constants ----------------------------------

BUNDLE_NAME = "WITNESS-BIO-EXPANSION"
TICKET_ID = "wave3-witness-bio-expansion"
ACTOR = "witness-bio-expansion@v1"
METHOD_MINT = "witness-bio-expansion@v1"
DEFAULT_CREATED_AT = datetime(2026, 12, 9, 0, 0, tzinfo=UTC)

# Slice 3A link-only methods (E4, +0 ledger IDs)
METHOD_CONTACT_HMAC = "witness-bio-contact-hmac@v1"
METHOD_DOMAIN_BAR_ORCID = "witness-bio-domain-bar-orcid@v1"
METHOD_3BA_CAREER_ORG = "witness-bio-3ba-career-org@v1"

# Slice 3B-1 intra-witness dedupe method (E4)
METHOD_HMAC_REPEAT_DEDUPE = "witness-bio-hmac-repeat-dedupe@v1"

GRADE_BIO = "E4"

# Slice 3B admission tiers (backed by internal source/witness-public-mint-admissions under WITNESS_PUBLICATION_V3)
TIER_3B_BIO_HMAC_REPEAT = "tier_3b_bio_hmac_repeat"
TIER_3B_BIO_3BA_DISCLOSURE = "tier_3b_bio_3ba_disclosure"

WBE_ADMISSION_TIERS: frozenset[str] = frozenset({
    TIER_3B_BIO_HMAC_REPEAT,
    TIER_3B_BIO_3BA_DISCLOSURE,
})

# Review-queue categories & rulings
CATEGORY_BIO_COMMUNITY_CUT = "witness-bio-expansion-community-cut"
RULING_BIO_COMMUNITY_CUT = "witness-bio-expansion-community-cut"
CATEGORY_BIO_AMBIGUOUS_TARGET = "witness-bio-expansion-ambiguous-target"
RULING_BIO_AMBIGUOUS_TARGET = "witness-bio-expansion-ambiguous-target"

WBE_RULING_SPECS: Mapping[str, tuple[str, str]] = {
    RULING_BIO_COMMUNITY_CUT: (
        "held",
        "Intra-witness bio-signal candidate merge cut by pure-Python Louvain/Leiden community, bridge, "
        "or conflict gate (Wave 3 witness-bio-expansion@v1): held split",
    ),
    RULING_BIO_AMBIGUOUS_TARGET: (
        "held",
        "Bio-signal witness bridge matched multiple incompatible existing seed-v35 people "
        "(Wave 3 witness-bio-expansion@v1): held without merging distinct entities",
    ),
}

WBE_CATEGORY_RULINGS: Mapping[str, str] = {
    CATEGORY_BIO_COMMUNITY_CUT: RULING_BIO_COMMUNITY_CUT,
    CATEGORY_BIO_AMBIGUOUS_TARGET: RULING_BIO_AMBIGUOUS_TARGET,
}

# Max distinct surnames allowed on a single contact HMAC / address / bar / domain value.
MAX_CONTACT_SURNAME_FREQ = 4
MAX_BAR_COMMON_SURNAME_FREQ = 20
MAX_BRIDGE_TEMPORAL_GAP_YEARS = 25

# Domains excluded from institutional work_email_domain matching (consumer, mega-gov, congress).
_EXCLUDED_WORK_DOMAINS: frozenset[str] = _CONSUMER_OR_GENERIC_EMAIL_DOMAINS | frozenset({
    "house.gov",
    "mail.house.gov",
    "senate.gov",
    "congress.gov",
    "uscourts.gov",
    "us.army.mil",
    "us.navy.mil",
    "us.af.mil",
    "mail.mil",
    "gov",
    "mil",
    "edu",
    "org",
    "com",
    "net",
})

# Generic bar admission strings that carry no identifying jurisdiction or bar number.
_GENERIC_BAR_PHRASES: frozenset[str] = frozenset({
    "member of the bar",
    "state bar association",
    "member of the state bar",
    "member of the state bar association",
    "state bar member",
    "admitted to the bar",
    "admitted to the state bar",
    "member of the american bar",
    "state bar licenses",
    "state bar",
    "american bar association",
    "bar association",
    "member of bar",
})

# Requires >= 5 digits OR an explicit bar/registration/license number cue followed by >= 4 digits
# that are NOT a 4-digit calendar year (19xx/20xx), so admission years like "State Bar 1998" or
# "Admitted 2012" never bypass the surname frequency cap.
_BAR_NUMBER_RE = re.compile(
    r"(?:"
    r"\b\d{5,}\b"
    r"|(?:(?:\b(?:bar|reg(?:istration)?|lic(?:ense)?|attorney)\s*(?:no\.?|number|id|#)|#\s*|\bno\.?\s+)\s*:?\s*(?!(?:19|20)\d{2}\b)\d{4}\b)"
    r")",
    re.IGNORECASE,
)

# FEC campaign committee relationship types (NEVER used as institutional employer orgs!).
_FEC_CAMPAIGN_REL_TYPES: frozenset[str] = frozenset({
    "principal_campaign_committee",
    "authorized_committee",
    "joint_fundraising_participant",
    "leadership_pac_sponsor",
    "linked_candidate_committee",
})

# Regex guards for the hard ZERO-PII assertion.
_RAW_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_RAW_PHONE_RE = re.compile(r"(?<!\d)(?:\+?1[-.\s]?)?\(?\d{3}\)?[-.\s]\d{3}[-.\s]\d{4}(?!\d)")
_RAW_SSN_RE = re.compile(r"(?<!\d)\d{3}-\d{2}-\d{4}(?!\d)")
_RAW_HEX_HMAC_RE = re.compile(r"(?<![0-9a-fA-F])[0-9a-fA-F]{32,64}(?![0-9a-fA-F])")

# Pin keys in bundles.py / phase2.pin.json
WBE_PIN_KEYS: Mapping[str, str] = {
    "receipts": "wit-bio-exp-receipts",
    "contact_hmac_links": "wit-bio-exp-contact-hmac-links",
    "domain_bar_orcid_links": "wit-bio-exp-domain-bar-orcid-links",
    "career_org_links": "wit-bio-exp-3ba-career-org-links",
    "mint_people": "wit-bio-exp-mint-people",
    "mint_memberships": "wit-bio-exp-mint-memberships",
    "hmac_repeat_dedupe_links": "wit-bio-exp-hmac-repeat-dedupe-links",
    "mint_admissions": "wit-bio-exp-mint-admissions",
    "held_candidates": "wit-bio-exp-held",
}

OUTPUT_FILENAMES: Mapping[str, str] = {
    "contact_hmac_links": "wbe_contact_hmac_links.parquet",
    "domain_bar_orcid_links": "wbe_domain_bar_orcid_links.parquet",
    "career_org_links": "wbe_3ba_career_org_links.parquet",
    "mint_people": "wbe_mint_people.parquet",
    "mint_memberships": "wbe_mint_memberships.parquet",
    "hmac_repeat_dedupe_links": "wbe_hmac_repeat_dedupe_links.parquet",
    "mint_admissions": "wbe_mint_admissions.parquet",
    "held_candidates": "wbe_held_candidates.parquet",
}

# Strata constants (ordered left_source_system <= right_source_system)
STRATUM_CONTACT_HMAC_CT = f"person:{SYSTEM_WITNESS}~{SYSTEM_WITNESS}@{METHOD_CONTACT_HMAC}"
STRATUM_DOMAIN_BAR_ORCID_CT = f"person:{SYSTEM_WITNESS}~{SYSTEM_WITNESS}@{METHOD_DOMAIN_BAR_ORCID}"
STRATUM_DOMAIN_BAR_ORCID_LDA = f"person:{SYSTEM_WITNESS}~lda_lobbyist@{METHOD_DOMAIN_BAR_ORCID}"
STRATUM_3BA_CAREER_ORG_CT = f"person:{SYSTEM_WITNESS}~{SYSTEM_WITNESS}@{METHOD_3BA_CAREER_ORG}"
STRATUM_3BA_CAREER_ORG_LDA = f"person:{SYSTEM_WITNESS}~lda_lobbyist@{METHOD_3BA_CAREER_ORG}"
STRATUM_HMAC_REPEAT_DEDUPE = f"person:{SYSTEM_WITNESS}~{SYSTEM_WITNESS}@{METHOD_HMAC_REPEAT_DEDUPE}"

WBE_AUDIT_PIN_KEYS: Mapping[str, str] = {
    "contact_hmac_ct_audit": "wit-bio-exp-contact-hmac-audit",
    "domain_bar_orcid_ct_audit": "wit-bio-exp-domain-bar-orcid-ct-audit",
    "domain_bar_orcid_lda_audit": "wit-bio-exp-domain-bar-orcid-lda-audit",
    "career_org_ct_audit": "wit-bio-exp-3ba-career-org-ct-audit",
    "career_org_lda_audit": "wit-bio-exp-3ba-career-org-lda-audit",
    "hmac_repeat_dedupe_audit": "wit-bio-exp-hmac-repeat-dedupe-audit",
}

AUDIT_FILENAMES: Mapping[str, str] = {
    "contact_hmac_ct_audit": "wbe_contact_hmac_ct_audit.json",
    "domain_bar_orcid_ct_audit": "wbe_domain_bar_orcid_ct_audit.json",
    "domain_bar_orcid_lda_audit": "wbe_domain_bar_orcid_lda_audit.json",
    "career_org_ct_audit": "wbe_3ba_career_org_ct_audit.json",
    "career_org_lda_audit": "wbe_3ba_career_org_lda_audit.json",
    "hmac_repeat_dedupe_audit": "wbe_hmac_repeat_dedupe_audit.json",
}

# Digest-pinned from live WITNESS-BIO-EXPANSION bundle + 100% census blind audit (110/110 SAME, 0 errors, 0 PII).
AUDIT_PINNED_META: dict[str, dict[str, Any]] = {
    "contact_hmac_ct_audit": {
        "stratum": STRATUM_CONTACT_HMAC_CT,
        "evidence_pin": WBE_AUDIT_PIN_KEYS["contact_hmac_ct_audit"],
        "N_h": 36,
        "n": 36,
        "successes": 36,
        "census": True,
        "expected_sha256": "772455173e9e76019d6990074d9230a4881a69ea4bcca30c0bad2587ddf1b8e1",
    },
    "domain_bar_orcid_ct_audit": {
        "stratum": STRATUM_DOMAIN_BAR_ORCID_CT,
        "evidence_pin": WBE_AUDIT_PIN_KEYS["domain_bar_orcid_ct_audit"],
        "N_h": 26,
        "n": 26,
        "successes": 26,
        "census": True,
        "expected_sha256": "b9e193291cc1df3ebfa6263b2599b6d342a33c9951043fce7e203cbad136947c",
    },
    "domain_bar_orcid_lda_audit": {
        "stratum": STRATUM_DOMAIN_BAR_ORCID_LDA,
        "evidence_pin": WBE_AUDIT_PIN_KEYS["domain_bar_orcid_lda_audit"],
        "N_h": 2,
        "n": 2,
        "successes": 2,
        "census": True,
        "expected_sha256": "595d3142a440d5e6f0d9a3b68a083e082c6c6564d06c1b5cc5bb0113b615a6e9",
    },
    "career_org_ct_audit": {
        "stratum": STRATUM_3BA_CAREER_ORG_CT,
        "evidence_pin": WBE_AUDIT_PIN_KEYS["career_org_ct_audit"],
        "N_h": 26,
        "n": 26,
        "successes": 26,
        "census": True,
        "expected_sha256": "d8ba00127286ad573487778b2a929bb3c447806b1a7bc736c56c66b5be4275a1",
    },
    "career_org_lda_audit": {
        "stratum": STRATUM_3BA_CAREER_ORG_LDA,
        "evidence_pin": WBE_AUDIT_PIN_KEYS["career_org_lda_audit"],
        "N_h": 2,
        "n": 2,
        "successes": 2,
        "census": True,
        "expected_sha256": "7f80f0bdd68d8dd6f4584ec156f2ee6144980efe064e3e8c3048085d30274fd3",
    },
    "hmac_repeat_dedupe_audit": {
        "stratum": STRATUM_HMAC_REPEAT_DEDUPE,
        "evidence_pin": WBE_AUDIT_PIN_KEYS["hmac_repeat_dedupe_audit"],
        "N_h": 18,
        "n": 18,
        "successes": 18,
        "census": True,
        "expected_sha256": "3a902b66085d8317c009f17c9f9033c6050c61ffafa3056004ff17eaaacfcae1",
    },
}

# --- Explicit Zero-PII Arrow Link Schema (Slice 3A) -----------------------------------------------

WBE_LINK_SCHEMA: pa.Schema = pa.schema([
    pa.field("witness_key", pa.string(), nullable=False),
    pa.field("target_system", pa.string(), nullable=False),
    pa.field("target_identifier", pa.string(), nullable=False),
    pa.field("target_person_id", pa.string(), nullable=False),
    pa.field("target_primary_role", pa.string(), nullable=False),
    pa.field("target_canonical_name", pa.string(), nullable=False),
    pa.field("witness_name", pa.string(), nullable=False),
    pa.field("witness_organization", pa.string(), nullable=True),
    pa.field("ct_org_kind", pa.string(), nullable=True),
    pa.field("hearing_year", pa.int64(), nullable=True),
    pa.field("valid_from", pa.date32(), nullable=False),
    pa.field("corroboration_basis", pa.string(), nullable=False),
    pa.field("evidence_token", pa.string(), nullable=False),
    pa.field("year_gap", pa.int64(), nullable=True),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("actor", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("rationale", pa.string(), nullable=False),
])


# --- Data structures ------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RawBioSignal:
    """Strictly offline read-only dedupe signals for one ``witness_key``. NEVER serialized to disk."""

    witness_key: str
    email_hmacs: frozenset[str]
    phone_hmacs: frozenset[str]
    address_hmacs: frozenset[str]
    work_email_domains: frozenset[str]
    bar_admissions: frozenset[str]
    orcids: frozenset[str]
    work_city_states: frozenset[str]
    career_years: frozenset[int]


@dataclass(frozen=True, slots=True)
class WitnessRow:
    """Clean active CT witness appearance loaded from pinned CT release 679a3112."""

    witness_key: str
    raw_name: str
    cleaned: CleanedWitnessName
    organization: str | None
    position: str | None
    witness_type: str | None
    ct_org_name: str | None
    ct_org_kind: str | None
    hearing_key: str
    hearing_year: int | None
    valid_from: date
    locator: str


@dataclass(slots=True)
class ExistingPersonTarget:
    """Active publishable ``seed-v35`` person eligible to receive Slice 3A link-only bridges."""

    person_id: str
    canonical_name: str
    cleaned: CleanedWitnessName
    primary_role: str
    primary_anchor: tuple[str, str]
    witness_keys: list[str] = field(default_factory=list)
    witness_years: set[int] = field(default_factory=set)
    org_names: set[str] = field(default_factory=set)
    norm_orgs: set[str] = field(default_factory=set)


@dataclass(frozen=True, slots=True)
class WitnessBioExpansionBundle:
    """Verified, digest-checked ``WITNESS-BIO-EXPANSION`` acquisition bundle."""

    contact_hmac_links: pa.Table
    domain_bar_orcid_links: pa.Table
    career_org_links: pa.Table
    mint_people: pa.Table
    mint_memberships: pa.Table
    hmac_repeat_dedupe_links: pa.Table
    mint_admissions: pa.Table
    held_candidates: pa.Table
    receipts: dict[str, Any]
    source_sha_by_table: dict[str, str]
    source_name_by_table: dict[str, str]
    sources: frozenset[str]


@dataclass(slots=True)
class WitnessBioExpansionLanding:
    """Landed Slice 3A link-only attachments + Slice 3B BulkRows people/admissions/dedupe."""

    # Slice 3A link-only attachments onto existing seed-v35 people (+0 ledger IDs)
    link_identifiers: list[dict[str, Any]] = field(default_factory=list)
    link_judgements: list[dict[str, Any]] = field(default_factory=list)
    link_claims: pa.Table = field(default_factory=lambda: _empty_table(
        pa.schema([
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
    ))
    # Slice 3B corroborated net-new public witness mints
    people_landing: PeopleLanding = field(default_factory=empty_people_landing)
    admissions: pa.Table = field(default_factory=lambda: _empty_table(WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA))
    mint_claims_bulk: pa.Table = field(default_factory=lambda: _empty_table(
        pa.schema([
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
    ))
    mint_judgements: list[dict[str, Any]] = field(default_factory=list)
    held_queue: list[dict[str, Any]] = field(default_factory=list)
    held_decided: dict[str, str] = field(default_factory=dict)
    sources: frozenset[str] = field(default_factory=frozenset)
    stats: Counter[str] = field(default_factory=Counter)


# --- Name Compatibility, Signal Hygiene & Hard Zero-PII Verifier ----------------------------------


def strict_person_name_compatible(
    cl1: CleanedWitnessName | None,
    cl2: CleanedWitnessName | None,
    *,
    require_exact_given: bool = False,
) -> bool:
    """Enforce strict human-name compatibility (surname, given/nickname, middle, generational suffix,
    and ``F. Middle Last`` first-initial guard). Never merges initial-only given names."""
    if cl1 is None or cl2 is None:
        return False
    if cl1.quarantine_reason or cl2.quarantine_reason:
        return False
    n1, n2 = cl1.normalized, cl2.normalized
    if n1 is None or n2 is None:
        return False
    if not n1.last or not n2.last or n1.last != n2.last:
        return False
    if not n1.effective_given or not n2.effective_given:
        return False
    if len(n1.effective_given) <= 1 or len(n2.effective_given) <= 1:
        return False

    if require_exact_given:
        if n1.effective_given != n2.effective_given:
            return False
    else:
        if n1.effective_given != n2.effective_given and not sdp.given_names_compatible(
            n1.effective_given,
            n2.effective_given,
            allow_nicknames=True,
            allow_initial=False,
        ):
            return False

    # Protect `F. Middle Last` first-initial conflicts (`J. Robert Smith` vs `T. Robert Smith`).
    if len(n1.first) == 1 and len(n2.first) == 1 and n1.first != n2.first:
        return False
    if len(n1.first) == 1 and len(n2.first) > 1 and n2.first != n1.effective_given and n2.first[0] != n1.first:
        return False
    if len(n2.first) == 1 and len(n1.first) > 1 and n1.first != n2.effective_given and n1.first[0] != n2.first:
        return False

    if sdp.middle_names_conflict(n1.middle, n2.middle, allow_nicknames=True):
        return False
    if sdp.suffixes_conflict(n1.suffix, n2.suffix):
        return False
    return True


def _temporal_and_generation_ok(
    cl1: CleanedWitnessName,
    year1: int | None,
    cl2: CleanedWitnessName,
    year2: int | None,
    *,
    max_gap: int = MAX_BRIDGE_TEMPORAL_GAP_YEARS,
) -> tuple[bool, int | None]:
    """Check pairwise temporal bound and Jr/Sr father-son suffix-asymmetry guard."""
    if year1 is None or year2 is None:
        return True, None
    gap = abs(year1 - year2)
    if gap > max_gap:
        return False, gap
    s1 = (cl1.normalized.suffix if cl1.normalized else "") or ""
    s2 = (cl2.normalized.suffix if cl2.normalized else "") or ""
    if bool(s1) != bool(s2) and {s1, s2} <= {"", "sr", "jr"} and gap > 10:
        return False, gap
    return True, gap


def is_specific_bar_admission(bar: str, surname_freq: int) -> tuple[bool, bool]:
    """Classify a normalized ``bar_admission`` entry as ``(is_specific_low_freq, is_medium_freq_jurisdiction)``.

    Generic strings (``"member of the bar"``, ``"state bar association"``, etc.) always return
    ``(False, False)`` and are never trusted on their own.
    """
    b = bar.strip().lower()
    if not b or b in _GENERIC_BAR_PHRASES:
        return False, False
    if _BAR_NUMBER_RE.search(b):
        return True, False
    if surname_freq <= MAX_CONTACT_SURNAME_FREQ:
        return True, False
    if surname_freq <= MAX_BAR_COMMON_SURNAME_FREQ:
        return False, True
    return False, False


def is_non_generic_work_domain(domain: str) -> bool:
    """Return True iff ``domain`` is a non-consumer, non-.gov/.mil institutional domain."""
    d = domain.strip().lower()
    if not d or "." not in d:
        return False
    if d in _EXCLUDED_WORK_DOMAINS:
        return False
    if d.endswith(".gov") or d.endswith(".mil"):
        return False
    return True


def assert_zero_bio_pii(
    tables: Mapping[str, pa.Table],
    *,
    forbidden_hmacs: Iterable[str] = (),
    json_blobs: Mapping[str, str] | None = None,
) -> int:
    """Hard ZERO-PII verifier: scans EVERY emitted string/list-of-string cell and JSON blob.

    Raises ``ValueError`` if ANY raw HMAC hex token, email address, phone number, SSN, or
    forbidden PII marker appears in any output. Returns total PII violations (always ``0``).
    """
    hmac_set = {str(h).strip().lower() for h in forbidden_hmacs if h and len(str(h).strip()) >= 16}
    # Columns explicitly known to hold SHA-256 file digests (source_sha256) are exempt from generic hex check,
    # though still checked against the exact `hmac_set`!
    sha_columns = {"source_sha256", "sha256"}

    def _scan_text(text: str, where: str, *, allow_sha_hex: bool = False) -> None:
        if not text:
            return
        low = text.lower()
        if _RAW_EMAIL_RE.search(text):
            raise ValueError(f"ZERO-PII violation ({where}): raw email address detected")
        if _RAW_PHONE_RE.search(text):
            raise ValueError(f"ZERO-PII violation ({where}): raw phone number detected")
        if _RAW_SSN_RE.search(text):
            raise ValueError(f"ZERO-PII violation ({where}): raw SSN pattern detected")
        if hmac_set:
            for tok in _RAW_HEX_HMAC_RE.findall(low):
                if tok in hmac_set:
                    raise ValueError(f"ZERO-PII violation ({where}): raw upstream HMAC token leaked")
        if not allow_sha_hex and _RAW_HEX_HMAC_RE.search(text):
            raise ValueError(f"ZERO-PII violation ({where}): unexpected 32..64-hex token in non-SHA column")

    for tname, tbl in tables.items():
        if tbl.num_rows == 0:
            continue
        for field_obj in tbl.schema:
            cname = field_obj.name
            allow_sha = cname in sha_columns
            if pa.types.is_string(field_obj.type) or pa.types.is_large_string(field_obj.type):
                for idx, val in enumerate(tbl[cname].to_pylist()):
                    if val is None:
                        continue
                    sval = str(val)
                    _scan_text(sval, f"{tname}.{cname}[{idx}]", allow_sha_hex=allow_sha)
                    if cname in ("canonical_name", "witness_name", "scrubbed_name"):
                        assert_no_emitted_pii(sval, context=f"{tname}.{cname}[{idx}]")
            elif pa.types.is_list(field_obj.type) and (
                pa.types.is_string(field_obj.type.value_type)
                or pa.types.is_large_string(field_obj.type.value_type)
            ):
                for idx, lst in enumerate(tbl[cname].to_pylist()):
                    if not lst:
                        continue
                    for val in lst:
                        if val is None:
                            continue
                        sval = str(val)
                        _scan_text(sval, f"{tname}.{cname}[{idx}]", allow_sha_hex=allow_sha)
                        if cname == "aliases":
                            assert_no_emitted_pii(sval, context=f"{tname}.{cname}[{idx}]")

    for jname, jtext in (json_blobs or {}).items():
        _scan_text(jtext, f"json:{jname}", allow_sha_hex=True)

    return 0


# --- Read-Only Input Loaders ----------------------------------------------------------------------


def _resolve_catalog_tables_dir(catalog_dir: Path) -> Path:
    """Resolve ``data/tables`` directory from a DDK catalog dir (supports symlinks & direct tables dir)."""
    resolved = Path(catalog_dir).expanduser().resolve()
    if (resolved / "linked" / "people.parquet").is_file():
        return resolved
    if (resolved / "data" / "tables" / "linked" / "people.parquet").is_file():
        return resolved / "data" / "tables"
    if (resolved.parent / "data" / "tables" / "linked" / "people.parquet").is_file():
        return resolved.parent / "data" / "tables"
    raise FileNotFoundError(
        f"Cannot locate linked/people.parquet under catalog directory {catalog_dir} (resolved {resolved})"
    )


def load_internal_dedupe_signals_full(
    signals_path: Path,
) -> tuple[dict[str, RawBioSignal], set[str]]:
    """Load full-corpus ``internal_dedupe_signals.parquet`` strictly in memory (read-only).

    Returns ``(signals_by_wk, all_hmac_values_for_pii_leak_audit)``.
    """
    if not signals_path.is_file():
        raise FileNotFoundError(f"internal_dedupe_signals.parquet not found: {signals_path}")
    con = duckdb.connect()
    rows = con.execute(
        """
        SELECT witness_key, email_hmacs, phone_hmacs, address_hmacs,
               work_email_domains, bar_admissions, orcids, work_city_states, career_years
        FROM read_parquet(?)
        """,
        [str(signals_path)],
    ).fetchall()
    acc: dict[str, dict[str, set[Any]]] = {}
    all_hmacs: set[str] = set()
    for wk_raw, eh, ph, ah, doms, bars, orcs, cities, years in rows:
        wk = _clean_str(wk_raw)
        if not wk:
            continue
        bucket = acc.get(wk)
        if bucket is None:
            bucket = {
                "email_hmacs": set(),
                "phone_hmacs": set(),
                "address_hmacs": set(),
                "work_email_domains": set(),
                "bar_admissions": set(),
                "orcids": set(),
                "work_city_states": set(),
                "career_years": set(),
            }
            acc[wk] = bucket
        for key, vals, is_hmac, to_lower in (
            ("email_hmacs", eh, True, True),
            ("phone_hmacs", ph, True, True),
            ("address_hmacs", ah, True, True),
            ("work_email_domains", doms, False, True),
            ("bar_admissions", bars, False, True),
            ("orcids", orcs, False, False),
            ("work_city_states", cities, False, True),
        ):
            if not vals:
                continue
            for v in vals:
                if v is None:
                    continue
                sv = str(v).strip()
                if not sv:
                    continue
                if to_lower:
                    sv = sv.lower()
                bucket[key].add(sv)
                if is_hmac:
                    all_hmacs.add(sv)
        if years:
            for y in years:
                if y is not None:
                    bucket["career_years"].add(int(y))

    signals: dict[str, RawBioSignal] = {}
    for wk, b in acc.items():
        signals[wk] = RawBioSignal(
            witness_key=wk,
            email_hmacs=frozenset(b["email_hmacs"]),
            phone_hmacs=frozenset(b["phone_hmacs"]),
            address_hmacs=frozenset(b["address_hmacs"]),
            work_email_domains=frozenset(b["work_email_domains"]),
            bar_admissions=frozenset(b["bar_admissions"]),
            orcids=frozenset(b["orcids"]),
            work_city_states=frozenset(b["work_city_states"]),
            career_years=frozenset(b["career_years"]),
        )
    return signals, all_hmacs


def load_verified_3ba_cohort(
    career_claims_path: Path,
    grant_disclosures_path: Path,
) -> tuple[set[str], dict[str, set[str]], dict[str, set[str]]]:
    """Load verified ``3B-A`` witness keys, career organizations (employment/fiduciary/represented_entity),
    and redacted disclosure types (NEVER raw evidence quotes!)."""
    if not career_claims_path.is_file():
        raise FileNotFoundError(f"witness_career_claims.parquet not found: {career_claims_path}")
    if not grant_disclosures_path.is_file():
        raise FileNotFoundError(f"witness_grant_disclosures.parquet not found: {grant_disclosures_path}")

    con = duckdb.connect()
    cohort_wks: set[str] = set()
    career_orgs_by_wk: dict[str, set[str]] = defaultdict(set)
    disclosure_kinds_by_wk: dict[str, set[str]] = defaultdict(set)

    for wk_raw, ctype_raw, org_raw, norm_org_raw in con.execute(
        """
        SELECT witness_key, claim_type, organization, normalized_organization
        FROM read_parquet(?)
        """,
        [str(career_claims_path)],
    ).fetchall():
        wk = _clean_str(wk_raw)
        if not wk:
            continue
        cohort_wks.add(wk)
        disclosure_kinds_by_wk[wk].add("career_claims")
        ctype = _clean_str(ctype_raw)
        if ctype in ("employment", "fiduciary", "represented_entity"):
            for o in (norm_org_raw, org_raw):
                so = _clean_str(o)
                if so:
                    career_orgs_by_wk[wk].add(so)

    for wk_raw, dtype_raw in con.execute(
        """
        SELECT witness_key, disclosure_type
        FROM read_parquet(?)
        """,
        [str(grant_disclosures_path)],
    ).fetchall():
        wk = _clean_str(wk_raw)
        if not wk:
            continue
        cohort_wks.add(wk)
        dtype = _clean_str(dtype_raw) or "grant_disclosure"
        disclosure_kinds_by_wk[wk].add(dtype)

    return cohort_wks, dict(career_orgs_by_wk), dict(disclosure_kinds_by_wk)


def _format_3ba_disclosure_basis(kinds: Iterable[str]) -> str:
    """Return a clean redacted structural admission basis token for a verified 3B-A witness."""
    ks = set(kinds)
    has_career = "career_claims" in ks
    grant_kinds = sorted(k for k in ks if k != "career_claims")
    if has_career and grant_kinds:
        return "verified_3ba_disclosure:career_and_grant"
    if "federal_grant_contract" in ks:
        return "verified_3ba_disclosure:federal_grant_contract"
    if "foreign_grant_contract" in ks:
        return "verified_3ba_disclosure:foreign_grant_contract"
    if grant_kinds:
        return f"verified_3ba_disclosure:{grant_kinds[0]}"
    return "verified_3ba_disclosure:career_claims"


def _format_pair_order(
    sys1: str,
    id1: str,
    sys2: str,
    id2: str,
) -> tuple[str, str, str, str]:
    """Order ``(left_sys, left_id) < (right_sys, right_id)`` strictly (``guard:judgement-pair-order``)."""
    if (sys1, id1) == (sys2, id2):
        raise ValueError(f"Self-pair forbidden: {(sys1, id1)!r}")
    if (sys1, id1) < (sys2, id2):
        return sys1, id1, sys2, id2
    return sys2, id2, sys1, id1


def _pair_is_challenge_negative(
    sys1: str,
    id1: str,
    sys2: str,
    id2: str,
    challenge_negatives: frozenset[tuple[tuple[str, str], tuple[str, str]]],
) -> bool:
    if not challenge_negatives:
        return False
    a, b = (sys1.lower(), id1), (sys2.lower(), id2)
    pair = (a, b) if a <= b else (b, a)
    return pair in challenge_negatives


def _choose_cluster_canonical_name_wbe(apps: Sequence[WitnessRow]) -> tuple[str, list[str]]:
    """Choose the richest clean human display name + sorted unique non-PII aliases for a cluster."""
    counts: Counter[str] = Counter()
    for a in apps:
        dn = a.cleaned.display_name
        if dn:
            counts[dn] += 1
    ranked = sorted(
        counts.keys(),
        key=lambda n: (-len(n.split()), -len(n), -counts[n], n),
    )
    canonical = ranked[0]
    aliases = sorted(dn for dn in counts if dn != canonical)
    return canonical, aliases


# --- Main Bundle Builder --------------------------------------------------------------------------


def build_witness_bio_expansion_bundle(
    *,
    catalog_dir: Path,
    ct_raw_dir: Path,
    signals_path: Path,
    career_claims_path: Path,
    grant_disclosures_path: Path,
    output_dir: Path,
    p4_identifiers_path: Path | None = None,
    challenge_path: Path | None = None,
    verify_ct_pins: bool = True,
    created_at: datetime = DEFAULT_CREATED_AT,
) -> tuple[WitnessBioExpansionBundle, dict[str, Any]]:
    """Build the full ``WITNESS-BIO-EXPANSION`` acquisition bundle (Slices 3A & 3B) atomically."""
    tables_dir = _resolve_catalog_tables_dir(catalog_dir)
    ct_dir = Path(ct_raw_dir).expanduser().resolve()
    if verify_ct_pins:
        verify_ct_raw_pins(ct_dir, pins=PINNED_CT_UPSTREAM_FILES)

    out_root = Path(output_dir).expanduser().resolve()
    out_data_dir = out_root / "out"
    out_data_dir.mkdir(parents=True, exist_ok=True)

    stats: Counter[str] = Counter()
    con = duckdb.connect()

    # 1. Load open quarantine holds & quarantined person_ids from seed-v35 catalog
    rq_path = tables_dir / "linked" / "review-queue.parquet"
    people_path = tables_dir / "linked" / "people.parquet"
    idents_path = tables_dir / "linked" / "entity-identifiers.parquet"
    rels_path = tables_dir / "linked" / "entity-relationships.parquet"
    orgs_path = tables_dir / "linked" / "organizations.parquet"
    mentions_path = tables_dir / "source" / "relationship-mentions.parquet"

    quarantined_id_pairs: set[tuple[str, str]] = set(
        con.execute(
            """
            SELECT left_source_system, left_source_identifier FROM read_parquet(?)
            WHERE category = 'identity-review-quarantine'
              AND (disposition IS DISTINCT FROM 'closed' OR ruling IS DISTINCT FROM 'owner-witness-v2-ratified-minted')
            UNION
            SELECT right_source_system, right_source_identifier FROM read_parquet(?)
            WHERE category = 'identity-review-quarantine'
              AND (disposition IS DISTINCT FROM 'closed' OR ruling IS DISTINCT FROM 'owner-witness-v2-ratified-minted')
            """,
            [str(rq_path), str(rq_path)],
        ).fetchall()
    )
    open_quarantine_wks: frozenset[str] = frozenset(
        v for s, v in quarantined_id_pairs if s == SYSTEM_WITNESS and v
    )
    stats["quarantine:open_witness_keys"] = len(open_quarantine_wks)

    # 2. Load seed-v35 people & identifiers
    v35_people_meta: dict[str, tuple[str, str, str, str]] = {}
    for pid, cname, role, status, aud in con.execute(
        "SELECT person_id, canonical_name, primary_role, status, audience FROM read_parquet(?)",
        [str(people_path)],
    ).fetchall():
        v35_people_meta[pid] = (cname or "", role or "", status or "", aud or "")

    v35_all_wks: set[str] = set()
    v35_wk_to_pid: dict[str, str] = {}
    v35_id_to_pid: dict[tuple[str, str], str] = {}
    v35_pid_primary: dict[str, tuple[str, str]] = {}
    v35_pid_wks: dict[str, list[str]] = defaultdict(list)
    v35_pid_forbidden: set[str] = set()
    v35_active_bioguides: set[str] = set()
    quarantined_pids: set[str] = set()

    for pid, sys_name, sid, is_prim in con.execute(
        """
        SELECT person_id, source_system, source_identifier, is_primary
        FROM read_parquet(?)
        WHERE entity_kind = 'person'
        """,
        [str(idents_path)],
    ).fetchall():
        v35_id_to_pid[(sys_name, sid)] = pid
        if (sys_name, sid) in quarantined_id_pairs:
            quarantined_pids.add(pid)
        if sys_name in FORBIDDEN_TARGET_SYSTEMS:
            v35_pid_forbidden.add(pid)
        if is_prim:
            v35_pid_primary[pid] = (sys_name, sid)
        meta = v35_people_meta.get(pid)
        if meta is None:
            continue
        _, role, status, aud = meta
        if sys_name == SYSTEM_WITNESS:
            v35_all_wks.add(sid)
            v35_wk_to_pid[sid] = pid
            v35_pid_wks[pid].append(sid)
        elif sys_name == "bioguide" and status == "active" and aud == PUBLIC_AUDIENCE:
            v35_active_bioguides.add(sid)

    def _pid_is_eligible_target(pid: str) -> bool:
        if pid in quarantined_pids or pid in v35_pid_forbidden:
            return False
        meta = v35_people_meta.get(pid)
        if meta is None:
            return False
        _, role, status, aud = meta
        return status == "active" and aud == PUBLIC_AUDIENCE and role not in FORBIDDEN_TARGET_ROLES

    v35_pub_active_wks: set[str] = {
        wk for wk, pid in v35_wk_to_pid.items() if _pid_is_eligible_target(pid)
    }
    stats["v35:total_witness_keys"] = len(v35_all_wks)
    stats["v35:eligible_pub_witness_keys"] = len(v35_pub_active_wks)

    # 3. Load read-only upstream bio signals + 3B-A verified disclosures + challenge negatives
    signals_by_wk, all_raw_hmacs = load_internal_dedupe_signals_full(signals_path)
    cohort_3ba_wks, career_orgs_3ba, disclosure_kinds_3ba = load_verified_3ba_cohort(
        career_claims_path, grant_disclosures_path
    )
    challenge_negatives = load_challenge_negatives(challenge_path)
    stats["inputs:signals_distinct_wks"] = len(signals_by_wk)
    stats["inputs:3ba_distinct_wks"] = len(cohort_3ba_wks)
    stats["inputs:3ba_in_v35"] = len(cohort_3ba_wks & v35_all_wks)
    stats["inputs:3ba_unmatched_raw"] = len(cohort_3ba_wks - v35_all_wks)

    # 4. Load CT release 679a3112 witness rows & organizations
    ct_wit_p = ct_dir / "witnesses.parquet"
    ct_ppl_p = ct_dir / "people.parquet"
    ct_mtg_p = ct_dir / "meetings.parquet"
    ct_worg_p = ct_dir / "witness_organizations.parquet"
    ct_org_p = ct_dir / "organizations.parquet"

    ct_wk_org_info: dict[str, tuple[str | None, str | None, set[str]]] = {}
    wk_org_names: dict[str, set[str]] = defaultdict(set)
    wk_primary_org: dict[str, tuple[str | None, str | None]] = {}
    for wk_raw, dn_raw, raw_txt, okind in con.execute(
        """
        SELECT wo.witness_key, o.display_name, wo.raw_text, o.kind
        FROM read_parquet(?) AS wo
        LEFT JOIN read_parquet(?) AS o ON o.org_id = wo.org_id
        """,
        [str(ct_worg_p), str(ct_org_p)],
    ).fetchall():
        wk = _clean_str(wk_raw)
        if not wk:
            continue
        dn = _clean_str(dn_raw) or _clean_str(raw_txt)
        if dn:
            wk_org_names[wk].add(dn)
        if wk not in wk_primary_org:
            wk_primary_org[wk] = (dn or None, _clean_str(okind) or None)

    # Load all CT witnesses needed: signals + 3B-A + v35 witness_keys
    needed_ct_wks = set(signals_by_wk) | cohort_3ba_wks | v35_all_wks
    ct_rows_by_wk: dict[str, WitnessRow] = {}
    unmatched_eligible: dict[str, WitnessRow] = {}
    cleaned_cache: dict[str, CleanedWitnessName] = {}

    for (
        wk_raw,
        name_raw,
        org_raw,
        pos_raw,
        wtype_raw,
        bio_dir_raw,
        bio_mat_raw,
        sup_raw,
        pk_raw,
        ct_pname_raw,
        event_id,
        pkg_raw,
        occ_raw,
        mtg_date,
        mtg_congress,
        p_first_seen,
        p_last_seen,
        last_listed_on,
    ) in con.execute(
        """
        SELECT w.witness_key, w.name, w.organization, w.position, w.witness_type,
               w.bioguide_id, w.matched_bioguide_id, w.superseded_by, w.person_key,
               p.name AS ct_person_name, w.event_id, w.package_id, w.occasion,
               m.meeting_date, m.congress, p.first_seen_date, p.last_seen_date, w.last_listed_on
        FROM read_parquet(?) AS w
        LEFT JOIN read_parquet(?) AS p ON p.person_key = w.person_key
        LEFT JOIN read_parquet(?) AS m ON m.event_id = w.event_id
        """,
        [str(ct_wit_p), str(ct_ppl_p), str(ct_mtg_p)],
    ).fetchall():
        wk = _clean_str(wk_raw)
        if not wk or wk not in needed_ct_wks:
            continue
        try:
            wk_valid = validate_witness_key(wk)
        except Exception:  # noqa: BLE001
            continue
        raw_name = _clean_str(name_raw) or _clean_str(ct_pname_raw)
        cl = cleaned_cache.get(raw_name)
        if cl is None:
            cl = clean_witness_name(raw_name)
            cleaned_cache[raw_name] = cl
        h_year = extract_hearing_year(
            meeting_date=mtg_date if isinstance(mtg_date, date) else None,
            congress=int(mtg_congress) if mtg_congress is not None else None,
            package_id=_clean_str(pkg_raw) or None,
            occasion=_clean_str(occ_raw) or None,
            person_first_seen=p_first_seen if isinstance(p_first_seen, date) else None,
            person_last_seen=p_last_seen if isinstance(p_last_seen, date) else None,
            last_listed_on=last_listed_on if isinstance(last_listed_on, date) else None,
        )
        if isinstance(mtg_date, date):
            vf = mtg_date
        elif h_year is not None:
            vf = date(h_year, 1, 1)
        else:
            vf = DEFAULT_FALLBACK_VALID_FROM
        h_key = f"event:{event_id}" if event_id is not None else (
            f"pkg:{_clean_str(pkg_raw)}" if _clean_str(pkg_raw) else f"wk:{wk_valid}"
        )
        ct_oname, ct_okind = wk_primary_org.get(wk_valid, (None, None))
        wrow = WitnessRow(
            witness_key=wk_valid,
            raw_name=raw_name,
            cleaned=cl,
            organization=_clean_str(org_raw) or None,
            position=_clean_str(pos_raw) or None,
            witness_type=_clean_str(wtype_raw) or None,
            ct_org_name=ct_oname,
            ct_org_kind=ct_okind,
            hearing_key=h_key,
            hearing_year=h_year,
            valid_from=vf,
            locator=f"ct-release-{CT_RELEASE[:8]}/witnesses.parquet#witness_key={wk_valid}",
        )
        ct_rows_by_wk[wk_valid] = wrow

        # Evaluate unmatched eligibility
        if wk_valid in v35_all_wks:
            continue
        if wk_valid in open_quarantine_wks:
            stats["excluded:open_quarantine"] += 1
            continue
        if sup_raw is not None:
            stats["excluded:superseded"] += 1
            continue
        if pk_raw is None:
            stats["excluded:null_person_key"] += 1
            continue
        if (wrow.witness_type or "") in EXCLUDED_WITNESS_TYPES:
            stats["excluded:non_testifying"] += 1
            continue
        bio_dir = _clean_str(bio_dir_raw)
        bio_mat = _clean_str(bio_mat_raw)
        if (bio_dir and bio_dir in v35_active_bioguides) or (bio_mat and bio_mat in v35_active_bioguides):
            stats["excluded:active_bioguide"] += 1
            continue
        if cl.quarantine_reason is not None or cl.normalized is None or not cl.display_name:
            stats[f"excluded:dirty:{cl.quarantine_reason or 'empty'}"] += 1
            continue
        unmatched_eligible[wk_valid] = wrow

    stats["pool:unmatched_eligible_total"] = len(unmatched_eligible)
    stats["pool:unmatched_eligible_signals"] = len(set(unmatched_eligible) & set(signals_by_wk))
    stats["pool:unmatched_eligible_3ba"] = len(set(unmatched_eligible) & cohort_3ba_wks)

    # 5. Compute full-corpus distinct-surname frequency for EVERY dedupe signal value!
    surname_freq: dict[str, dict[str, set[str]]] = {
        k: defaultdict(set)
        for k in ("email_hmacs", "phone_hmacs", "address_hmacs", "work_email_domains", "bar_admissions", "orcids")
    }
    for wk, sig in signals_by_wk.items():
        wrow = ct_rows_by_wk.get(wk)
        sn = wrow.cleaned.normalized.last if (wrow and wrow.cleaned.normalized and wrow.cleaned.normalized.last) else ""
        if not sn:
            continue
        for field_name in surname_freq:
            for val in getattr(sig, field_name):
                surname_freq[field_name][val].add(sn)

    # Helper: pick deterministic target identifier on an existing seed-v35 person_id
    def _best_target_id_for_pid(
        pid: str,
        preferred_wks: Iterable[str] = (),
    ) -> tuple[str, str]:
        pref = sorted(w for w in preferred_wks if v35_wk_to_pid.get(w) == pid)
        if pref:
            return SYSTEM_WITNESS, pref[0]
        existing_wks = sorted(v35_pid_wks.get(pid, ()))
        if existing_wks:
            return SYSTEM_WITNESS, existing_wks[0]
        return v35_pid_primary[pid]

    def _make_3a_row(
        *,
        u: WitnessRow,
        target_pid: str,
        target_sys: str,
        target_id: str,
        basis: str,
        evidence_token: str,
        year_gap: int | None,
        method: str,
    ) -> dict[str, Any]:
        cname, role, _, _ = v35_people_meta[target_pid]
        rationale = f"{method}:{basis} ({evidence_token})"
        return {
            "witness_key": u.witness_key,
            "target_system": target_sys,
            "target_identifier": target_id,
            "target_person_id": target_pid,
            "target_primary_role": role,
            "target_canonical_name": cname,
            "witness_name": u.cleaned.display_name,
            "witness_organization": u.organization,
            "ct_org_kind": u.ct_org_kind,
            "hearing_year": u.hearing_year,
            "valid_from": u.valid_from,
            "corroboration_basis": basis,
            "evidence_token": evidence_token,
            "year_gap": year_gap,
            "evidence_grade": GRADE_BIO,
            "method_version": method,
            "actor": ACTOR,
            "locator": u.locator,
            "rationale": rationale,
        }

    # Build inverted indexes for existing eligible seed-v35 witnesses in signals_by_wk
    v35_sig_index: dict[str, dict[str, list[str]]] = {
        k: defaultdict(list)
        for k in ("email_hmacs", "phone_hmacs", "address_hmacs", "work_email_domains", "bar_admissions", "orcids")
    }
    for wk in sorted(v35_pub_active_wks):
        sig = signals_by_wk.get(wk)
        if sig is None:
            continue
        for field_name in v35_sig_index:
            for val in getattr(sig, field_name):
                v35_sig_index[field_name][val].append(wk)

    linked_wks: dict[str, str] = {}  # unmatched wk -> target seed-v35 person_id
    linked_target_id: dict[str, tuple[str, str]] = {}  # unmatched wk -> (target_sys, target_id)
    held_rows: list[dict[str, Any]] = []

    def _add_ambiguous_held(u: WitnessRow, method: str, cand_pids: Sequence[str], detail: str) -> None:
        held_rows.append({
            "entity_kind": "person",
            "category": CATEGORY_BIO_AMBIGUOUS_TARGET,
            "ruling": RULING_BIO_AMBIGUOUS_TARGET,
            "reason": f"matched {len(cand_pids)} incompatible existing seed-v35 people",
            "left_source_system": SYSTEM_WITNESS,
            "left_source_identifier": u.witness_key,
            "right_source_system": None,
            "right_source_identifier": None,
            "proposed": "identifier",
            "evidence_grade": GRADE_BIO,
            "method_version": method,
            "locator": u.locator,
            "detail": redact_pii_for_detail(detail),
        })

    # ==============================================================================================
    # SLICE 3A-1: bio_contact_hmac_bridge (email_hmac / phone_hmac / address_hmac <= 4 surnames)
    # ==============================================================================================
    contact_hmac_rows: list[dict[str, Any]] = []
    contact_priority = {"email": 3, "phone": 2, "address": 1}

    for wk in sorted(unmatched_eligible):
        sig = signals_by_wk.get(wk)
        if sig is None:
            continue
        u = unmatched_eligible[wk]
        # pid -> {kinds: set[str], matched_wks: set[str], min_gap: int | None}
        pid_hits: dict[str, dict[str, Any]] = {}
        for col, kind_tag in (
            ("email_hmacs", "email"),
            ("phone_hmacs", "phone"),
            ("address_hmacs", "address"),
        ):
            for val in getattr(sig, col):
                if len(surname_freq[col][val]) > MAX_CONTACT_SURNAME_FREQ:
                    continue
                for v_wk in v35_sig_index[col].get(val, ()):
                    v_row = ct_rows_by_wk.get(v_wk)
                    if v_row is None:
                        continue
                    if not strict_person_name_compatible(u.cleaned, v_row.cleaned):
                        continue
                    ok_temp, ygap = _temporal_and_generation_ok(
                        u.cleaned, u.hearing_year, v_row.cleaned, v_row.hearing_year
                    )
                    if not ok_temp:
                        continue
                    if _pair_is_challenge_negative(SYSTEM_WITNESS, wk, SYSTEM_WITNESS, v_wk, challenge_negatives):
                        continue
                    pid = v35_wk_to_pid[v_wk]
                    rec = pid_hits.setdefault(pid, {"kinds": set(), "wks": set(), "min_gap": None})
                    rec["kinds"].add(kind_tag)
                    rec["wks"].add(v_wk)
                    if ygap is not None and (rec["min_gap"] is None or ygap < rec["min_gap"]):
                        rec["min_gap"] = ygap

        if not pid_hits:
            continue

        chosen_pid: str | None = None
        if len(pid_hits) == 1:
            chosen_pid = next(iter(pid_hits))
        else:
            # Disambiguate strictly: strongest contact tier wins if unique; else check if all targets are
            # split clusters of the exact same witness (same canonical last + given, compatible orgs),
            # preferring the largest appearance count deterministically; otherwise abstain!
            best_score = max(
                (max(contact_priority[k] for k in info["kinds"]), len(info["kinds"]))
                for info in pid_hits.values()
            )
            top_pids = [
                pid
                for pid, info in pid_hits.items()
                if (max(contact_priority[k] for k in info["kinds"]), len(info["kinds"])) == best_score
            ]
            if len(top_pids) == 1:
                chosen_pid = top_pids[0]
            else:
                # Verify all top_pids share compatible names and are split hearing_witness records of the same person
                top_cl = [clean_witness_name(v35_people_meta[p][0]) for p in top_pids]
                all_same_person = all(
                    v35_people_meta[p][1] == PRIMARY_ROLE_WITNESS for p in top_pids
                ) and all(
                    strict_person_name_compatible(top_cl[0], other, require_exact_given=True)
                    for other in top_cl[1:]
                )
                if all_same_person:
                    chosen_pid = sorted(
                        top_pids,
                        key=lambda p: (
                            -len(v35_pid_wks.get(p, ())),
                            pid_hits[p]["min_gap"] if pid_hits[p]["min_gap"] is not None else 999,
                            p,
                        ),
                    )[0]
                else:
                    _add_ambiguous_held(
                        u,
                        METHOD_CONTACT_HMAC,
                        top_pids,
                        f"ambiguous contact_hmac target across {len(top_pids)} seed-v35 people",
                    )
                    stats["3A-1:ambiguous_held"] += 1
                    continue

        info = pid_hits[chosen_pid]
        kinds_sorted = sorted(info["kinds"], key=lambda k: (-contact_priority[k], k))
        t_sys, t_id = _best_target_id_for_pid(chosen_pid, info["wks"])
        basis = "contact_hmac_" + "+".join(kinds_sorted)
        ev_tok = "shared_contact_hmac:" + "+".join(kinds_sorted)
        contact_hmac_rows.append(
            _make_3a_row(
                u=u,
                target_pid=chosen_pid,
                target_sys=t_sys,
                target_id=t_id,
                basis=basis,
                evidence_token=ev_tok,
                year_gap=info["min_gap"],
                method=METHOD_CONTACT_HMAC,
            )
        )
        linked_wks[wk] = chosen_pid
        linked_target_id[wk] = (t_sys, t_id)
        stats["3A-1:contact_hmac_matched"] += 1
        stats[f"3A-1:basis:{basis}"] += 1

    # ==============================================================================================
    # Build v35 spine org & surname index ONCE for Slice 3A-2 (domain->spine) & Slice 3A-3 (3B-A org)
    # ==============================================================================================
    remaining_for_spine = {
        wk
        for wk in unmatched_eligible
        if wk not in linked_wks
        and (
            wk in cohort_3ba_wks
            or (
                wk in signals_by_wk
                and any(is_non_generic_work_domain(d) for d in signals_by_wk[wk].work_email_domains)
            )
        )
    }
    needed_surnames = {
        unmatched_eligible[wk].cleaned.normalized.last
        for wk in remaining_for_spine
        if unmatched_eligible[wk].cleaned.normalized and unmatched_eligible[wk].cleaned.normalized.last
    }

    v35_targets_by_sn: dict[str, list[ExistingPersonTarget]] = defaultdict(list)
    v35_target_by_pid: dict[str, ExistingPersonTarget] = {}
    for pid, (cname, role, status, aud) in v35_people_meta.items():
        if not _pid_is_eligible_target(pid):
            continue
        low = cname.lower()
        if not any(sn in low for sn in needed_surnames):
            continue
        cl = cleaned_cache.get(cname)
        if cl is None:
            cl = clean_witness_name(cname)
            cleaned_cache[cname] = cl
        if cl.quarantine_reason or cl.normalized is None or cl.normalized.last not in needed_surnames:
            continue
        prim = v35_pid_primary.get(pid)
        if prim is None:
            continue
        tgt = ExistingPersonTarget(
            person_id=pid,
            canonical_name=cname,
            cleaned=cl,
            primary_role=role,
            primary_anchor=prim,
            witness_keys=sorted(v35_pid_wks.get(pid, ())),
        )
        v35_targets_by_sn[cl.normalized.last].append(tgt)
        v35_target_by_pid[pid] = tgt

    # Populate organizations & hearing years for candidate v35 spine targets
    for wk, pid in v35_wk_to_pid.items():
        tgt = v35_target_by_pid.get(pid)
        if tgt is None:
            continue
        wrow = ct_rows_by_wk.get(wk)
        if wrow is not None:
            if wrow.organization:
                tgt.org_names.add(wrow.organization)
            if wrow.hearing_year is not None:
                tgt.witness_years.add(wrow.hearing_year)
        for o in wk_org_names.get(wk, ()):
            tgt.org_names.add(o)

    org_id_to_name: dict[str, str] = {
        oid: cname
        for oid, cname in con.execute(
            "SELECT org_id, canonical_name FROM read_parquet(?)", [str(orgs_path)]
        ).fetchall()
        if oid and cname
    }
    org_sid_to_name: dict[tuple[str, str], str] = {}
    for oid, sys_name, sid in con.execute(
        "SELECT org_id, source_system, source_identifier FROM read_parquet(?) WHERE entity_kind = 'organization'",
        [str(idents_path)],
    ).fetchall():
        nm = org_id_to_name.get(oid)
        if nm:
            org_sid_to_name[(sys_name, sid)] = nm

    if p4_identifiers_path is not None and p4_identifiers_path.is_file():
        for sys_name, sid, nm in con.execute(
            """
            SELECT source_system, source_identifier, name
            FROM read_parquet(?)
            WHERE source_system IN ('lda_registrant', 'lda_client')
            """,
            [str(p4_identifiers_path)],
        ).fetchall():
            if sid and nm:
                org_sid_to_name[(sys_name, str(sid))] = str(nm)

    mention_to_name: dict[str, str] = {
        mid: mtxt
        for mid, mtxt in con.execute(
            "SELECT mention_identifier, mention_text FROM read_parquet(?) WHERE mention_system = 'org_mention'",
            [str(mentions_path)],
        ).fetchall()
        if mid and mtxt
    }

    for ssys, sid, rtype, osys, oid in con.execute(
        """
        SELECT subject_system, subject_identifier, relationship_type, object_system, object_identifier
        FROM read_parquet(?)
        """,
        [str(rels_path)],
    ).fetchall():
        if rtype in _FEC_CAMPAIGN_REL_TYPES:
            continue
        pid = v35_id_to_pid.get((ssys, sid))
        if pid is None:
            continue
        tgt = v35_target_by_pid.get(pid)
        if tgt is None:
            continue
        nm = mention_to_name.get(oid) if osys == "org_mention" else org_sid_to_name.get((osys, oid))
        if nm:
            tgt.org_names.add(nm)

    for tgt in v35_target_by_pid.values():
        tgt.norm_orgs = {
            norm
            for o in tgt.org_names
            for norm in (normalize_org_for_lda(o),)
            if len(norm) >= 4 and norm not in GENERIC_ORGS
        }

    # ==============================================================================================
    # SLICE 3A-2: bio_domain_bar_orcid_bridge (orcid > bar_admission > institutional work_email_domain)
    # ==============================================================================================
    domain_bar_orcid_rows: list[dict[str, Any]] = []

    for wk in sorted(unmatched_eligible):
        if wk in linked_wks:
            continue
        sig = signals_by_wk.get(wk)
        if sig is None:
            continue
        u = unmatched_eligible[wk]
        # Candidate hits: pid -> (priority, basis, evidence_token, matched_wks, min_gap)
        # Priority: 4=orcid, 3=specific_bar, 2=shared_work_domain, 1=work_domain_matches_spine_org
        pid_best: dict[str, tuple[int, str, str, set[str], int | None]] = {}

        def _record_3a2(
            pid: str,
            prio: int,
            basis: str,
            ev_tok: str,
            m_wk: str | None,
            ygap: int | None,
        ) -> None:
            prev = pid_best.get(pid)
            if prev is None or prio > prev[0]:
                pid_best[pid] = (prio, basis, ev_tok, {m_wk} if m_wk else set(), ygap)
            elif prio == prev[0]:
                if m_wk:
                    prev[3].add(m_wk)
                if ygap is not None and (prev[4] is None or ygap < prev[4]):
                    pid_best[pid] = (prev[0], prev[1], prev[2], prev[3], ygap)

        # Sub-signal A: exact ORCID (witness-to-witness)
        for orcid in sorted(sig.orcids):
            for v_wk in v35_sig_index["orcids"].get(orcid, ()):
                v_row = ct_rows_by_wk.get(v_wk)
                if v_row is None or not strict_person_name_compatible(u.cleaned, v_row.cleaned):
                    continue
                ok_t, ygap = _temporal_and_generation_ok(u.cleaned, u.hearing_year, v_row.cleaned, v_row.hearing_year)
                if not ok_t or _pair_is_challenge_negative(SYSTEM_WITNESS, wk, SYSTEM_WITNESS, v_wk, challenge_negatives):
                    continue
                _record_3a2(v35_wk_to_pid[v_wk], 4, "shared_orcid", "shared_orcid", v_wk, ygap)

        # Sub-signal B: specific non-generic bar_admission (witness-to-witness)
        for bar in sorted(sig.bar_admissions):
            freq = len(surname_freq["bar_admissions"][bar])
            is_spec, is_med = is_specific_bar_admission(bar, freq)
            if not is_spec and not is_med:
                continue
            for v_wk in v35_sig_index["bar_admissions"].get(bar, ()):
                v_row = ct_rows_by_wk.get(v_wk)
                if v_row is None:
                    continue
                if not strict_person_name_compatible(u.cleaned, v_row.cleaned, require_exact_given=is_med):
                    continue
                ok_t, ygap = _temporal_and_generation_ok(u.cleaned, u.hearing_year, v_row.cleaned, v_row.hearing_year)
                if not ok_t or _pair_is_challenge_negative(SYSTEM_WITNESS, wk, SYSTEM_WITNESS, v_wk, challenge_negatives):
                    continue
                if is_med:
                    # Medium-frequency jurisdiction bar (5..20 surnames): require corroboration from
                    # >=2 overlapping career_years OR shared work_city_states OR org overlap.
                    v_sig = signals_by_wk.get(v_wk)
                    shared_yrs = len(sig.career_years & v_sig.career_years) if v_sig else 0
                    shared_city = bool(sig.work_city_states & v_sig.work_city_states) if v_sig else False
                    u_orgs = [
                        normalize_org_for_lda(o)
                        for o in (u.organization, u.ct_org_name)
                        if o and len(normalize_org_for_lda(o)) >= 4 and normalize_org_for_lda(o) not in GENERIC_ORGS
                    ]
                    v_orgs = {
                        normalize_org_for_lda(o)
                        for o in (v_row.organization, v_row.ct_org_name)
                        if o and len(normalize_org_for_lda(o)) >= 4 and normalize_org_for_lda(o) not in GENERIC_ORGS
                    }
                    org_ok = bool(u_orgs and v_orgs and match_lda_org_strings(u_orgs, v_orgs, role_tag="bar"))
                    if shared_yrs < 2 and not shared_city and not org_ok:
                        continue
                _record_3a2(v35_wk_to_pid[v_wk], 3, "shared_bar_admission", "shared_bar_admission", v_wk, ygap)

        # Sub-signal C: institutional work_email_domain (witness-to-witness)
        for dom in sorted(sig.work_email_domains):
            dom_freq = len(surname_freq["work_email_domains"][dom])
            non_gen = is_non_generic_work_domain(dom)
            allow_gov_org = (
                not non_gen
                and dom not in _EXCLUDED_WORK_DOMAINS
                and (dom.endswith(".gov") or dom.endswith(".mil"))
            )
            if not non_gen and not allow_gov_org:
                continue
            for v_wk in v35_sig_index["work_email_domains"].get(dom, ()):
                v_row = ct_rows_by_wk.get(v_wk)
                if v_row is None:
                    continue
                if not strict_person_name_compatible(u.cleaned, v_row.cleaned, require_exact_given=True):
                    continue
                ok_t, ygap = _temporal_and_generation_ok(
                    u.cleaned,
                    u.hearing_year,
                    v_row.cleaned,
                    v_row.hearing_year,
                    max_gap=15 if (dom_freq > MAX_CONTACT_SURNAME_FREQ or allow_gov_org) else MAX_BRIDGE_TEMPORAL_GAP_YEARS,
                )
                if not ok_t or _pair_is_challenge_negative(SYSTEM_WITNESS, wk, SYSTEM_WITNESS, v_wk, challenge_negatives):
                    continue
                if allow_gov_org or dom_freq > MAX_CONTACT_SURNAME_FREQ:
                    u_orgs = [
                        normalize_org_for_lda(o)
                        for o in (u.organization, u.ct_org_name)
                        if o and len(normalize_org_for_lda(o)) >= 4 and normalize_org_for_lda(o) not in GENERIC_ORGS
                    ]
                    v_orgs = {
                        normalize_org_for_lda(o)
                        for o in (v_row.organization, v_row.ct_org_name)
                        if o and len(normalize_org_for_lda(o)) >= 4 and normalize_org_for_lda(o) not in GENERIC_ORGS
                    }
                    if not (u_orgs and v_orgs and match_lda_org_strings(u_orgs, v_orgs, role_tag="dom")):
                        continue
                _record_3a2(v35_wk_to_pid[v_wk], 2, "shared_work_domain", f"shared_work_domain:{dom}", v_wk, ygap)

        # Sub-signal D: non-generic institutional work_email_domain -> existing seed-v35 spine org
        u_last = u.cleaned.normalized.last if u.cleaned.normalized else ""
        u_given = u.cleaned.normalized.effective_given if u.cleaned.normalized else ""
        valid_dom_brands = [
            (dom, brand)
            for dom in sorted(sig.work_email_domains)
            if is_non_generic_work_domain(dom)
            for brand in (_domain_brand_tokens(dom),)
            if brand and len(brand) >= 5 and brand != u_last and brand != u_given
        ]
        if valid_dom_brands and u_last in v35_targets_by_sn:
            for tgt in v35_targets_by_sn[u_last]:
                if not tgt.norm_orgs:
                    continue
                if not strict_person_name_compatible(u.cleaned, tgt.cleaned):
                    continue
                # Check temporal bound against target's known hearing years if available
                ygap = (
                    min(abs(u.hearing_year - y) for y in tgt.witness_years)
                    if (u.hearing_year is not None and tgt.witness_years)
                    else None
                )
                if ygap is not None and ygap > MAX_BRIDGE_TEMPORAL_GAP_YEARS:
                    continue
                matched_dom: str | None = None
                for dom, brand in valid_dom_brands:
                    for norm_o in tgt.norm_orgs:
                        toks = set(norm_o.split())
                        comp = norm_o.replace(" ", "")
                        if (len(brand) >= 6 and (brand in toks or brand == comp)) or (
                            len(brand) >= 8 and brand in comp
                        ):
                            matched_dom = dom
                            break
                    if matched_dom:
                        break
                if matched_dom:
                    t_sys, t_id = _best_target_id_for_pid(tgt.person_id)
                    if _pair_is_challenge_negative(SYSTEM_WITNESS, wk, t_sys, t_id, challenge_negatives):
                        continue
                    _record_3a2(
                        tgt.person_id,
                        1,
                        "work_domain_matches_org",
                        f"shared_work_domain:{matched_dom}",
                        None,
                        ygap,
                    )

        if not pid_best:
            continue

        # Select strictly unambiguous winner
        best_prio = max(v[0] for v in pid_best.values())
        top_pids = [p for p, v in pid_best.items() if v[0] == best_prio]
        if len(top_pids) == 1:
            chosen_pid = top_pids[0]
        else:
            top_cl = [clean_witness_name(v35_people_meta[p][0]) for p in top_pids]
            all_same = all(v35_people_meta[p][1] == PRIMARY_ROLE_WITNESS for p in top_pids) and all(
                strict_person_name_compatible(top_cl[0], other, require_exact_given=True) for other in top_cl[1:]
            )
            if all_same:
                chosen_pid = sorted(
                    top_pids,
                    key=lambda p: (
                        -len(v35_pid_wks.get(p, ())),
                        pid_best[p][4] if pid_best[p][4] is not None else 999,
                        p,
                    ),
                )[0]
            else:
                _add_ambiguous_held(
                    u,
                    METHOD_DOMAIN_BAR_ORCID,
                    top_pids,
                    f"ambiguous domain/bar/orcid target across {len(top_pids)} seed-v35 people",
                )
                stats["3A-2:ambiguous_held"] += 1
                continue

        _, basis, ev_tok, m_wks, ygap = pid_best[chosen_pid]
        t_sys, t_id = _best_target_id_for_pid(chosen_pid, m_wks)
        domain_bar_orcid_rows.append(
            _make_3a_row(
                u=u,
                target_pid=chosen_pid,
                target_sys=t_sys,
                target_id=t_id,
                basis=basis,
                evidence_token=ev_tok,
                year_gap=ygap,
                method=METHOD_DOMAIN_BAR_ORCID,
            )
        )
        linked_wks[wk] = chosen_pid
        linked_target_id[wk] = (t_sys, t_id)
        stats["3A-2:domain_bar_orcid_matched"] += 1
        stats[f"3A-2:basis:{basis}"] += 1

    # ==============================================================================================
    # SLICE 3A-3: bio_3ba_career_org_bridge (3B-A verified career orgs -> existing seed-v35 people)
    # ==============================================================================================
    career_org_rows: list[dict[str, Any]] = []
    # Also retain normalized 3B-A orgs for 1-hop propagation onto newly linked Slice 3A targets
    unm_3ba_norm_orgs: dict[str, list[str]] = {}
    for wk in sorted(cohort_3ba_wks):
        if wk not in unmatched_eligible:
            continue
        u = unmatched_eligible[wk]
        raw_orgs = set(career_orgs_3ba.get(wk, ()))
        if u.organization:
            raw_orgs.add(u.organization)
        for o in wk_org_names.get(wk, ()):
            raw_orgs.add(o)
        norms = sorted({
            norm
            for o in raw_orgs
            for norm in (normalize_org_for_lda(o),)
            if len(norm) >= 4 and norm not in GENERIC_ORGS
        })
        unm_3ba_norm_orgs[wk] = norms

    for wk in sorted(unm_3ba_norm_orgs):
        if wk in linked_wks:
            continue
        u = unmatched_eligible[wk]
        w_orgs = unm_3ba_norm_orgs[wk]
        if not w_orgs:
            continue
        u_last = u.cleaned.normalized.last if u.cleaned.normalized else ""
        pid_hits_3a3: dict[str, tuple[str, int | None]] = {}
        for tgt in v35_targets_by_sn.get(u_last, ()):
            if not tgt.norm_orgs:
                continue
            if not strict_person_name_compatible(u.cleaned, tgt.cleaned):
                continue
            ygap = (
                min(abs(u.hearing_year - y) for y in tgt.witness_years)
                if (u.hearing_year is not None and tgt.witness_years)
                else None
            )
            if ygap is not None and ygap > MAX_BRIDGE_TEMPORAL_GAP_YEARS:
                continue
            # Also check father/son suffix asymmetry against target canonical name
            ok_gen, _ = _temporal_and_generation_ok(
                u.cleaned, u.hearing_year, tgt.cleaned,
                min(tgt.witness_years, key=lambda y: abs(y - u.hearing_year)) if (u.hearing_year and tgt.witness_years) else None,
            )
            if not ok_gen:
                continue
            m = match_lda_org_strings(w_orgs, tgt.norm_orgs, role_tag="3ba_org")
            if m is None:
                continue
            t_sys, t_id = _best_target_id_for_pid(tgt.person_id)
            if _pair_is_challenge_negative(SYSTEM_WITNESS, wk, t_sys, t_id, challenge_negatives):
                continue
            pid_hits_3a3[tgt.person_id] = (m[0], ygap)

        if not pid_hits_3a3:
            continue
        if len(pid_hits_3a3) == 1:
            chosen_pid = next(iter(pid_hits_3a3))
        else:
            top_pids = list(pid_hits_3a3)
            top_cl = [clean_witness_name(v35_people_meta[p][0]) for p in top_pids]
            all_same = all(v35_people_meta[p][1] == PRIMARY_ROLE_WITNESS for p in top_pids) and all(
                strict_person_name_compatible(top_cl[0], other, require_exact_given=True) for other in top_cl[1:]
            )
            if all_same:
                chosen_pid = sorted(
                    top_pids,
                    key=lambda p: (
                        -len(v35_pid_wks.get(p, ())),
                        pid_hits_3a3[p][1] if pid_hits_3a3[p][1] is not None else 999,
                        p,
                    ),
                )[0]
            else:
                _add_ambiguous_held(
                    u,
                    METHOD_3BA_CAREER_ORG,
                    top_pids,
                    f"ambiguous 3ba_career_org target across {len(top_pids)} seed-v35 people",
                )
                stats["3A-3:ambiguous_held"] += 1
                continue

        basis, ygap = pid_hits_3a3[chosen_pid]
        t_sys, t_id = _best_target_id_for_pid(chosen_pid)
        career_org_rows.append(
            _make_3a_row(
                u=u,
                target_pid=chosen_pid,
                target_sys=t_sys,
                target_id=t_id,
                basis=basis,
                evidence_token="verified_3ba_org_match",
                year_gap=ygap,
                method=METHOD_3BA_CAREER_ORG,
            )
        )
        linked_wks[wk] = chosen_pid
        linked_target_id[wk] = (t_sys, t_id)
        stats["3A-3:3ba_career_org_matched"] += 1
        stats[f"3A-3:basis:{basis}"] += 1

    # ==============================================================================================
    # 1-Hop Transitive Propagation within Slice 3A (prevents minting duplicates of already-bridged
    # witnesses like Anna Gomez, Andrew deLaski, and Linda Miller!)
    # ==============================================================================================
    linked_sig_index: dict[str, dict[str, list[str]]] = {
        k: defaultdict(list)
        for k in ("email_hmacs", "phone_hmacs", "address_hmacs", "work_email_domains", "bar_admissions", "orcids")
    }
    linked_by_sn: dict[str, list[str]] = defaultdict(list)
    for lwk in sorted(linked_wks):
        lu = unmatched_eligible[lwk]
        if lu.cleaned.normalized and lu.cleaned.normalized.last:
            linked_by_sn[lu.cleaned.normalized.last].append(lwk)
        lsig = signals_by_wk.get(lwk)
        if lsig is not None:
            for field_name in linked_sig_index:
                for val in getattr(lsig, field_name):
                    linked_sig_index[field_name][val].append(lwk)

    for wk in sorted(unmatched_eligible):
        if wk in linked_wks:
            continue
        u = unmatched_eligible[wk]
        sig = signals_by_wk.get(wk)
        # Check contact HMAC propagation -> 3A-1
        prop_contact: dict[str, tuple[set[str], int | None]] = {}
        if sig is not None:
            for col, ktag in (("email_hmacs", "email"), ("phone_hmacs", "phone"), ("address_hmacs", "address")):
                for val in getattr(sig, col):
                    if len(surname_freq[col][val]) > MAX_CONTACT_SURNAME_FREQ:
                        continue
                    for lwk in linked_sig_index[col].get(val, ()):
                        lu = unmatched_eligible[lwk]
                        if not strict_person_name_compatible(u.cleaned, lu.cleaned):
                            continue
                        ok_t, ygap = _temporal_and_generation_ok(u.cleaned, u.hearing_year, lu.cleaned, lu.hearing_year)
                        if not ok_t:
                            continue
                        pid = linked_wks[lwk]
                        t_cl = clean_witness_name(v35_people_meta[pid][0])
                        if not strict_person_name_compatible(u.cleaned, t_cl):
                            continue
                        t_sys, t_id = linked_target_id[lwk]
                        if _pair_is_challenge_negative(SYSTEM_WITNESS, wk, t_sys, t_id, challenge_negatives):
                            continue
                        rec = prop_contact.setdefault(pid, (set(), ygap))
                        rec[0].add(ktag)
        if len(prop_contact) == 1:
            pid = next(iter(prop_contact))
            kinds_set, ygap = prop_contact[pid]
            kinds_sorted = sorted(kinds_set, key=lambda k: (-contact_priority[k], k))
            t_sys, t_id = _best_target_id_for_pid(pid)
            basis = "contact_hmac_" + "+".join(kinds_sorted)
            ev_tok = "shared_contact_hmac:" + "+".join(kinds_sorted)
            contact_hmac_rows.append(
                _make_3a_row(
                    u=u,
                    target_pid=pid,
                    target_sys=t_sys,
                    target_id=t_id,
                    basis=basis,
                    evidence_token=ev_tok,
                    year_gap=ygap,
                    method=METHOD_CONTACT_HMAC,
                )
            )
            linked_wks[wk] = pid
            linked_target_id[wk] = (t_sys, t_id)
            stats["3A-1:contact_hmac_matched"] += 1
            stats["3A-1:propagated_1hop"] += 1
            continue

        # Check specific bar_admission / orcid / work_domain propagation -> 3A-2
        prop_dbo: dict[str, tuple[str, str, int | None]] = {}
        if sig is not None:
            for bar in sorted(sig.bar_admissions):
                is_spec, _ = is_specific_bar_admission(bar, len(surname_freq["bar_admissions"][bar]))
                if not is_spec:
                    continue
                for lwk in linked_sig_index["bar_admissions"].get(bar, ()):
                    lu = unmatched_eligible[lwk]
                    if not strict_person_name_compatible(u.cleaned, lu.cleaned, require_exact_given=True):
                        continue
                    ok_t, ygap = _temporal_and_generation_ok(u.cleaned, u.hearing_year, lu.cleaned, lu.hearing_year)
                    if not ok_t:
                        continue
                    pid = linked_wks[lwk]
                    if not strict_person_name_compatible(u.cleaned, clean_witness_name(v35_people_meta[pid][0])):
                        continue
                    t_sys, t_id = _best_target_id_for_pid(pid)
                    if _pair_is_challenge_negative(SYSTEM_WITNESS, wk, t_sys, t_id, challenge_negatives):
                        continue
                    prop_dbo[pid] = ("shared_bar_admission", "shared_bar_admission", ygap)
            for dom in sorted(sig.work_email_domains):
                if not is_non_generic_work_domain(dom) or len(surname_freq["work_email_domains"][dom]) > MAX_CONTACT_SURNAME_FREQ:
                    continue
                for lwk in linked_sig_index["work_email_domains"].get(dom, ()):
                    lu = unmatched_eligible[lwk]
                    if not strict_person_name_compatible(u.cleaned, lu.cleaned, require_exact_given=True):
                        continue
                    ok_t, ygap = _temporal_and_generation_ok(u.cleaned, u.hearing_year, lu.cleaned, lu.hearing_year)
                    if not ok_t:
                        continue
                    pid = linked_wks[lwk]
                    if not strict_person_name_compatible(u.cleaned, clean_witness_name(v35_people_meta[pid][0])):
                        continue
                    t_sys, t_id = _best_target_id_for_pid(pid)
                    if _pair_is_challenge_negative(SYSTEM_WITNESS, wk, t_sys, t_id, challenge_negatives):
                        continue
                    prop_dbo.setdefault(pid, ("shared_work_domain", f"shared_work_domain:{dom}", ygap))
        if len(prop_dbo) == 1:
            pid = next(iter(prop_dbo))
            basis, ev_tok, ygap = prop_dbo[pid]
            t_sys, t_id = _best_target_id_for_pid(pid)
            domain_bar_orcid_rows.append(
                _make_3a_row(
                    u=u,
                    target_pid=pid,
                    target_sys=t_sys,
                    target_id=t_id,
                    basis=basis,
                    evidence_token=ev_tok,
                    year_gap=ygap,
                    method=METHOD_DOMAIN_BAR_ORCID,
                )
            )
            linked_wks[wk] = pid
            linked_target_id[wk] = (t_sys, t_id)
            stats["3A-2:domain_bar_orcid_matched"] += 1
            stats["3A-2:propagated_1hop"] += 1
            continue

        # Check 3B-A career org propagation onto a 3A-linked 3B-A witness (e.g. Linda Miller Audient Group)
        if wk in unm_3ba_norm_orgs and unm_3ba_norm_orgs[wk]:
            u_last = u.cleaned.normalized.last if u.cleaned.normalized else ""
            prop_3ba: dict[str, tuple[str, int | None]] = {}
            for lwk in linked_by_sn.get(u_last, ()):
                l_orgs = set(unm_3ba_norm_orgs.get(lwk, ()))
                if not l_orgs:
                    continue
                lu = unmatched_eligible[lwk]
                if not strict_person_name_compatible(u.cleaned, lu.cleaned, require_exact_given=True):
                    continue
                ok_t, ygap = _temporal_and_generation_ok(u.cleaned, u.hearing_year, lu.cleaned, lu.hearing_year)
                if not ok_t:
                    continue
                m = match_lda_org_strings(unm_3ba_norm_orgs[wk], l_orgs, role_tag="3ba_org")
                if m is None:
                    continue
                pid = linked_wks[lwk]
                if not strict_person_name_compatible(u.cleaned, clean_witness_name(v35_people_meta[pid][0])):
                    continue
                t_sys, t_id = _best_target_id_for_pid(pid)
                if _pair_is_challenge_negative(SYSTEM_WITNESS, wk, t_sys, t_id, challenge_negatives):
                    continue
                prop_3ba[pid] = (m[0], ygap)
            if len(prop_3ba) == 1:
                pid = next(iter(prop_3ba))
                basis, ygap = prop_3ba[pid]
                t_sys, t_id = _best_target_id_for_pid(pid)
                career_org_rows.append(
                    _make_3a_row(
                        u=u,
                        target_pid=pid,
                        target_sys=t_sys,
                        target_id=t_id,
                        basis=basis,
                        evidence_token="verified_3ba_org_match",
                        year_gap=ygap,
                        method=METHOD_3BA_CAREER_ORG,
                    )
                )
                linked_wks[wk] = pid
                linked_target_id[wk] = (t_sys, t_id)
                stats["3A-3:3ba_career_org_matched"] += 1
                stats["3A-3:propagated_1hop"] += 1

    # ==============================================================================================
    # SLICE 3B-1: bio_hmac_repeat_cluster (unmatched <-> unmatched via bio signals + Louvain/Leiden)
    # ==============================================================================================
    rem_sig_wks = sorted(wk for wk in unmatched_eligible if wk not in linked_wks and wk in signals_by_wk)
    rem_sig_index: dict[str, dict[str, list[str]]] = {
        k: defaultdict(list)
        for k in ("email_hmacs", "phone_hmacs", "address_hmacs", "work_email_domains", "bar_admissions", "orcids")
    }
    for wk in rem_sig_wks:
        sig = signals_by_wk[wk]
        for field_name in rem_sig_index:
            for val in getattr(sig, field_name):
                rem_sig_index[field_name][val].append(wk)

    # Candidate pairwise edges between remaining unmatched signal witnesses
    pair_evidence: dict[tuple[str, str], dict[str, Any]] = {}

    def _add_3b1_edge(u_wk: str, v_wk: str, weight: float, basis: str, ev_tok: str) -> None:
        a, b = (u_wk, v_wk) if u_wk < v_wk else (v_wk, u_wk)
        u, v = unmatched_eligible[a], unmatched_eligible[b]
        if not strict_person_name_compatible(u.cleaned, v.cleaned):
            return
        ok_t, ygap = _temporal_and_generation_ok(
            u.cleaned, u.hearing_year, v.cleaned, v.hearing_year, max_gap=MAX_TEMPORAL_GAP_YEARS
        )
        if not ok_t:
            return
        if _pair_is_challenge_negative(SYSTEM_WITNESS, a, SYSTEM_WITNESS, b, challenge_negatives):
            return
        rec = pair_evidence.get((a, b))
        if rec is None:
            pair_evidence[(a, b)] = {
                "weight": weight,
                "basis": basis,
                "tokens": {ev_tok},
                "year_gap": ygap,
            }
        else:
            rec["tokens"].add(ev_tok)
            if weight > rec["weight"]:
                rec["weight"] = weight
                rec["basis"] = basis

    for col, weight, basis_tag, ev_prefix, is_domain, is_bar in (
        ("email_hmacs", 18.0, "shared_contact_hmac_email", "shared_contact_hmac:email", False, False),
        ("phone_hmacs", 16.0, "shared_contact_hmac_phone", "shared_contact_hmac:phone", False, False),
        ("address_hmacs", 14.0, "shared_contact_hmac_address", "shared_contact_hmac:address", False, False),
        ("orcids", 20.0, "shared_orcid", "shared_orcid", False, False),
        ("bar_admissions", 13.0, "shared_bar_admission", "shared_bar_admission", False, True),
        ("work_email_domains", 12.0, "shared_work_domain", "shared_work_domain", True, False),
    ):
        for val, wk_list in rem_sig_index[col].items():
            if len(wk_list) < 2:
                continue
            freq = len(surname_freq[col][val])
            if is_domain:
                if not is_non_generic_work_domain(val) or freq > MAX_CONTACT_SURNAME_FREQ:
                    continue
                ev_tok = f"{ev_prefix}:{val}"
            elif is_bar:
                is_spec, _ = is_specific_bar_admission(val, freq)
                if not is_spec:
                    continue
                ev_tok = ev_prefix
            else:
                if col != "orcids" and freq > MAX_CONTACT_SURNAME_FREQ:
                    continue
                ev_tok = ev_prefix

            for i in range(len(wk_list)):
                for j in range(i + 1, len(wk_list)):
                    _add_3b1_edge(wk_list[i], wk_list[j], weight, basis_tag, ev_tok)

    # Run pure-Python Louvain/Leiden refinement via matcher.apply_anti_chaining_gate!
    normalizer = SpicyDocsPersonsNormalizer()
    involved_3b1_wks = sorted({w for pair in pair_evidence for w in pair})
    projected_3b1 = {}
    for wk in involved_3b1_wks:
        u = unmatched_eligible[wk]
        projected_3b1[wk] = project_person_record(
            PersonMatchInput(
                record_id=wk,
                system=SYSTEM_WITNESS,
                source_id=wk,
                name=u.cleaned.display_name,
                org=normalize_org_for_lda(u.organization) or None,
                active_start_year=(u.hearing_year - 5) if u.hearing_year is not None else None,
                active_end_year=(u.hearing_year + 5) if u.hearing_year is not None else None,
            ),
            normalizer=normalizer,
        )

    scored_3b1_pairs: list[ScoredCandidatePair] = []
    for (a, b), info in sorted(pair_evidence.items()):
        prob = min(0.9999, 1.0 / (1.0 + 2.0 ** (-info["weight"])))
        scored_3b1_pairs.append(
            ScoredCandidatePair(
                left_id=a,
                right_id=b,
                match_weight=float(info["weight"]),
                match_probability=prob,
                left_system=SYSTEM_WITNESS,
                left_source_id=a,
                right_system=SYSTEM_WITNESS,
                right_source_id=b,
                has_corroboration=True,
            )
        )

    minted_clusters_3b1: list[tuple[list[WitnessRow], list[tuple[str, str, float, str, str, int | None]]]] = []
    claimed_3b1_wks: set[str] = set()

    if scored_3b1_pairs:
        gate_cfg = MatcherConfig(
            mode="dedupe_only",
            accept_weight_threshold=11.0,
            review_weight_threshold=7.5,
            high_weight_threshold=14.0,
            bridge_min_margin=2.5,
            max_career_span_years=MAX_WITNESS_CAREER_SPAN_YEARS + 10,
            max_career_gap_years=MAX_TEMPORAL_GAP_YEARS - 10,
            require_corroboration_for_auto_accept=True,
            enable_community_refinement=True,
            community_min_component_size=4,
            community_resolution=1.0,
            community_min_modularity_gain=1e-6,
            community_min_split_modularity=0.35,
            community_min_internal_density_ratio=0.25,
        )
        accepted, review_queue, _rejected_cl, clusters = apply_anti_chaining_gate(
            projected_3b1,
            scored_3b1_pairs,
            known_negatives=challenge_negatives,
            config=gate_cfg,
        )
        for rq in review_queue:
            if rq.status in ("CUT_BRIDGE", "CUT_COMMUNITY", "CUT_TRANSITIVE_CONFLICT", "CANNOT_LINK"):
                left_id, right_id = sorted((rq.left_id, rq.right_id))
                stats[f"3B-1:matcher_cuts:{rq.status}"] += 1
                held_rows.append({
                    "entity_kind": "person",
                    "category": CATEGORY_BIO_COMMUNITY_CUT,
                    "ruling": RULING_BIO_COMMUNITY_CUT,
                    "reason": f"{rq.status}: {rq.reason}",
                    "left_source_system": SYSTEM_WITNESS,
                    "left_source_identifier": left_id,
                    "right_source_system": SYSTEM_WITNESS,
                    "right_source_identifier": right_id,
                    "proposed": "positive",
                    "evidence_grade": GRADE_BIO,
                    "method_version": METHOD_HMAC_REPEAT_DEDUPE,
                    "locator": unmatched_eligible[left_id].locator,
                    "detail": redact_pii_for_detail(f"bio-expansion community/conflict cut: {rq.status}"),
                })

        accepted_edge_map: dict[tuple[str, str], tuple[float, tuple[float, str, str, int | None]]] = {}
        for m in accepted:
            a, b = (m.left_id, m.right_id) if m.left_id < m.right_id else (m.right_id, m.left_id)
            pinfo = pair_evidence[(a, b)]
            ev_tok = "+".join(sorted(pinfo["tokens"]))
            meta = (float(pinfo["weight"]), pinfo["basis"], ev_tok, pinfo["year_gap"])
            accepted_edge_map[(a, b)] = (float(pinfo["weight"]), meta)

        for comp in clusters:
            if len(comp) < 2:
                continue
            comp_set = set(comp)
            comp_rows = [unmatched_eligible[w] for w in sorted(comp_set)]
            years = [r.hearing_year for r in comp_rows if r.hearing_year is not None]
            if years and (max(years) - min(years)) > MAX_WITNESS_CAREER_SPAN_YEARS:
                stats["3B-1:dropped_career_span"] += 1
                continue
            has_conflict = False
            for i in range(len(comp_rows)):
                for j in range(i + 1, len(comp_rows)):
                    if not strict_person_name_compatible(comp_rows[i].cleaned, comp_rows[j].cleaned):
                        has_conflict = True
                        break
                if has_conflict:
                    break
            if has_conflict:
                stats["3B-1:dropped_component_conflict"] += 1
                continue
            comp_edges = {
                ek: val
                for ek, val in accepted_edge_map.items()
                if ek[0] in comp_set and ek[1] in comp_set
            }
            mst = _max_weight_spanning_forest(sorted(comp_set), comp_edges)
            if len(mst) != len(comp_set) - 1:
                continue
            rich_mst = [
                (a, b, meta[0], meta[1], meta[2], meta[3])
                for (a, b), meta in mst
            ]
            minted_clusters_3b1.append((comp_rows, rich_mst))
            claimed_3b1_wks.update(comp_set)
            stats["3B-1:clusters_minted"] += 1
            stats["3B-1:appearances_minted"] += len(comp_rows)
            stats["3B-1:dedupe_links"] += len(rich_mst)

    # ==============================================================================================
    # SLICE 3B-2: bio_3ba_verified_disclosure_mint (remaining clean unmatched 3B-A witnesses)
    # ==============================================================================================
    minted_singletons_3b2: list[WitnessRow] = []
    for wk in sorted(cohort_3ba_wks):
        if wk in linked_wks or wk in claimed_3b1_wks:
            continue
        u = unmatched_eligible.get(wk)
        if u is None:
            continue
        minted_singletons_3b2.append(u)
        stats["3B-2:3ba_singletons_minted"] += 1

    # ==============================================================================================
    # Materialize Arrow Tables (Slice 3A + Slice 3B)
    # ==============================================================================================
    people_rows: list[dict[str, Any]] = []
    membership_rows: list[dict[str, Any]] = []
    dedupe_link_rows: list[dict[str, Any]] = []
    admission_rows: list[dict[str, Any]] = []

    # 3B-1 multi-appearance bio-signal clusters
    for comp_rows, rich_mst in sorted(minted_clusters_3b1, key=lambda item: item[0][0].witness_key):
        anchor_row = comp_rows[0]
        anchor_wk = anchor_row.witness_key
        canonical_name, aliases = _choose_cluster_canonical_name_wbe(comp_rows)
        distinct_hearings = len({r.hearing_key for r in comp_rows})
        years = [r.hearing_year for r in comp_rows if r.hearing_year is not None]
        ev_tokens = sorted({tok for _, _, _, _, tok, _ in rich_mst})
        adm_basis = f"bio_hmac_repeat:{ev_tokens[0]}" if ev_tokens else "bio_hmac_repeat:shared_bio_signal"
        rep_okind = next((r.ct_org_kind for r in comp_rows if r.ct_org_kind), None)

        people_rows.append({
            "anchor_system": SYSTEM_WITNESS,
            "anchor_identifier": anchor_wk,
            "source_identifier_raw": anchor_wk,
            "canonical_name": canonical_name,
            "birth_year": None,
            "primary_role": PRIMARY_ROLE_WITNESS,
            "status": "active",
            "audience": PUBLIC_AUDIENCE,
            "audience_ruling": WITNESS_PUBLICATION_V3,
            "aliases": aliases,
            "admission_tier": TIER_3B_BIO_HMAC_REPEAT,
            "admission_basis": adm_basis,
            "cluster_size": len(comp_rows),
            "distinct_hearing_count": distinct_hearings,
            "min_hearing_year": min(years) if years else None,
            "max_hearing_year": max(years) if years else None,
            "ct_org_kind": rep_okind,
            "locator": anchor_row.locator,
        })
        admission_rows.append({
            "anchor_witness_key": anchor_wk,
            "admission_tier": TIER_3B_BIO_HMAC_REPEAT,
            "admission_basis": adm_basis,
            "appearance_count": len(comp_rows),
            "distinct_hearing_count": distinct_hearings,
            "ct_org_kind": rep_okind,
            "primary_role": PRIMARY_ROLE_WITNESS,
            "method_version": METHOD_MINT,
            "actor": ACTOR,
            "ruling": WITNESS_PUBLICATION_V3,
            "audience": INTERNAL_AUDIENCE,
            "locator": anchor_row.locator,
            "source_sha256": "0" * 64,  # populated cleanly with CT witnesses digest below
        })
        for r in comp_rows:
            membership_rows.append({
                "anchor_system": SYSTEM_WITNESS,
                "anchor_identifier": anchor_wk,
                "source_system": SYSTEM_WITNESS,
                "source_identifier": r.witness_key,
                "is_primary": r.witness_key == anchor_wk,
                "valid_from": r.valid_from,
                "valid_through": None,
                "scrubbed_name": r.cleaned.display_name,
                "admission_tier": TIER_3B_BIO_HMAC_REPEAT,
                "admission_basis": adm_basis,
                "hearing_key": r.hearing_key,
                "hearing_year": r.hearing_year,
                "ct_org_kind": r.ct_org_kind,
                "locator": r.locator,
            })
        for a, b, w, basis, ev_tok, ygap in sorted(rich_mst):
            ua, ub = unmatched_eligible[a], unmatched_eligible[b]
            prob = min(0.9999, 1.0 / (1.0 + 2.0 ** (-w)))
            dedupe_link_rows.append({
                "entity_kind": "person",
                "left_source_system": SYSTEM_WITNESS,
                "left_source_identifier": a,
                "right_source_system": SYSTEM_WITNESS,
                "right_source_identifier": b,
                "judgement": "positive",
                "evidence_grade": GRADE_BIO,
                "method_version": METHOD_HMAC_REPEAT_DEDUPE,
                "tier": TIER_3B_BIO_HMAC_REPEAT,
                "corroboration_basis": basis,
                "audit_stratum": STRATUM_HMAC_REPEAT_DEDUPE,
                "match_weight": float(w),
                "match_probability": prob,
                "left_name": ua.cleaned.display_name,
                "right_name": ub.cleaned.display_name,
                "left_org": ua.organization,
                "right_org": ub.organization,
                "left_position": ua.position,
                "right_position": ub.position,
                "left_year": ua.hearing_year,
                "right_year": ub.hearing_year,
                "year_gap": ygap,
                "rationale": f"{METHOD_HMAC_REPEAT_DEDUPE}:{basis} ({ev_tok})",
                "locator": f"{ua.locator}|{ub.locator}",
            })

    # 3B-2 verified 3B-A disclosure singletons
    for u in sorted(minted_singletons_3b2, key=lambda r: r.witness_key):
        adm_basis = _format_3ba_disclosure_basis(disclosure_kinds_3ba.get(u.witness_key, ()))
        people_rows.append({
            "anchor_system": SYSTEM_WITNESS,
            "anchor_identifier": u.witness_key,
            "source_identifier_raw": u.witness_key,
            "canonical_name": u.cleaned.display_name,
            "birth_year": None,
            "primary_role": PRIMARY_ROLE_WITNESS,
            "status": "active",
            "audience": PUBLIC_AUDIENCE,
            "audience_ruling": WITNESS_PUBLICATION_V3,
            "aliases": [],
            "admission_tier": TIER_3B_BIO_3BA_DISCLOSURE,
            "admission_basis": adm_basis,
            "cluster_size": 1,
            "distinct_hearing_count": 1,
            "min_hearing_year": u.hearing_year,
            "max_hearing_year": u.hearing_year,
            "ct_org_kind": u.ct_org_kind,
            "locator": u.locator,
        })
        admission_rows.append({
            "anchor_witness_key": u.witness_key,
            "admission_tier": TIER_3B_BIO_3BA_DISCLOSURE,
            "admission_basis": adm_basis,
            "appearance_count": 1,
            "distinct_hearing_count": 1,
            "ct_org_kind": u.ct_org_kind,
            "primary_role": PRIMARY_ROLE_WITNESS,
            "method_version": METHOD_MINT,
            "actor": ACTOR,
            "ruling": WITNESS_PUBLICATION_V3,
            "audience": INTERNAL_AUDIENCE,
            "locator": u.locator,
            "source_sha256": "0" * 64,
        })
        membership_rows.append({
            "anchor_system": SYSTEM_WITNESS,
            "anchor_identifier": u.witness_key,
            "source_system": SYSTEM_WITNESS,
            "source_identifier": u.witness_key,
            "is_primary": True,
            "valid_from": u.valid_from,
            "valid_through": None,
            "scrubbed_name": u.cleaned.display_name,
            "admission_tier": TIER_3B_BIO_3BA_DISCLOSURE,
            "admission_basis": adm_basis,
            "hearing_key": u.hearing_key,
            "hearing_year": u.hearing_year,
            "ct_org_kind": u.ct_org_kind,
            "locator": u.locator,
        })

    # Populate `source_sha256` on admission rows with the pinned CT witnesses.parquet SHA-256
    ct_wit_sha = sha256_file(ct_wit_p)
    for r in admission_rows:
        r["source_sha256"] = ct_wit_sha

    # Sort all outputs deterministically
    contact_hmac_rows.sort(key=lambda r: r["witness_key"])
    domain_bar_orcid_rows.sort(key=lambda r: r["witness_key"])
    career_org_rows.sort(key=lambda r: r["witness_key"])
    people_rows.sort(key=lambda r: r["anchor_identifier"])
    membership_rows.sort(key=lambda r: (r["anchor_identifier"], r["source_identifier"]))
    dedupe_link_rows.sort(key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]))
    admission_rows.sort(key=lambda r: r["anchor_witness_key"])
    held_rows.sort(key=lambda r: (r["category"], r["left_source_identifier"], r["right_source_identifier"] or ""))

    tables: dict[str, pa.Table] = {
        "contact_hmac_links": _table_from_rows(contact_hmac_rows, WBE_LINK_SCHEMA),
        "domain_bar_orcid_links": _table_from_rows(domain_bar_orcid_rows, WBE_LINK_SCHEMA),
        "career_org_links": _table_from_rows(career_org_rows, WBE_LINK_SCHEMA),
        "mint_people": _table_from_rows(people_rows, WITNESS_PUBLIC_MINT_PEOPLE_SCHEMA),
        "mint_memberships": _table_from_rows(membership_rows, WITNESS_PUBLIC_MINT_MEMBERSHIPS_SCHEMA),
        "hmac_repeat_dedupe_links": _table_from_rows(dedupe_link_rows, WITNESS_PUBLIC_MINT_DEDUPE_LINKS_SCHEMA),
        "mint_admissions": _table_from_rows(admission_rows, WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA),
        "held_candidates": _table_from_rows(held_rows, HELD_WITNESS_CANDIDATES_SCHEMA),
    }

    # HARD INVARIANT: verify strict disjointness across all emitted witness_keys & zero quarantine overlap
    all_3a_wks = (
        set(r["witness_key"] for r in contact_hmac_rows)
        | set(r["witness_key"] for r in domain_bar_orcid_rows)
        | set(r["witness_key"] for r in career_org_rows)
    )
    all_3b_wks = {r["source_identifier"] for r in membership_rows}
    if all_3a_wks & all_3b_wks:
        raise ValueError(f"Slice 3A and 3B overlap on {len(all_3a_wks & all_3b_wks)} witness_keys")
    if (all_3a_wks | all_3b_wks) & v35_all_wks:
        raise ValueError("WITNESS-BIO-EXPANSION collided with existing seed-v35 witness_keys")
    if (all_3a_wks | all_3b_wks) & open_quarantine_wks:
        raise ValueError("WITNESS-BIO-EXPANSION touched an open quarantine witness_key")

    # HARD ZERO-PII GATE BEFORE WRITING ANY BYTE TO DISK!
    assert_zero_bio_pii(tables, forbidden_hmacs=all_raw_hmacs)

    # Write output Parquets atomically and build RECEIPTS.json
    output_entries: list[dict[str, Any]] = []
    source_sha_by_table: dict[str, str] = {}
    source_name_by_table: dict[str, str] = {}
    for key, fname in OUTPUT_FILENAMES.items():
        tbl = tables[key]
        buf = io.BytesIO()
        pq.write_table(tbl, buf, compression="zstd")
        payload = buf.getvalue()
        target_path = out_data_dir / fname
        atomic_write_bytes(target_path, payload)
        digest = sha256_bytes(payload)
        source_sha_by_table[key] = digest
        source_name_by_table[key] = WBE_PIN_KEYS[key]
        output_entries.append({
            "name": key,
            "path": relative_posix(target_path, out_root),
            "bytes": len(payload),
            "rows": tbl.num_rows,
            "sha256": digest,
        })

    # Count exact strata for transparency
    strata_counts: Counter[str] = Counter()
    for rows_list, method in (
        (contact_hmac_rows, METHOD_CONTACT_HMAC),
        (domain_bar_orcid_rows, METHOD_DOMAIN_BAR_ORCID),
        (career_org_rows, METHOD_3BA_CAREER_ORG),
    ):
        for r in rows_list:
            lsys, _, rsys, _ = _format_pair_order(SYSTEM_WITNESS, r["witness_key"], r["target_system"], r["target_identifier"])
            strata_counts[f"person:{lsys}~{rsys}@{method}"] += 1
    if dedupe_link_rows:
        strata_counts[STRATUM_HMAC_REPEAT_DEDUPE] = len(dedupe_link_rows)

    stats["slice3a:total_links"] = len(contact_hmac_rows) + len(domain_bar_orcid_rows) + len(career_org_rows)
    stats["slice3b:total_minted_people"] = len(people_rows)
    stats["slice3b:total_minted_memberships"] = len(membership_rows)
    stats["slice3b:total_dedupe_links"] = len(dedupe_link_rows)
    stats["slice3b:total_admissions"] = len(admission_rows)
    stats["total_new_witness_keys"] = len(all_3a_wks) + len(all_3b_wks)
    covered_3ba_after = len(cohort_3ba_wks & (v35_all_wks | all_3a_wks | all_3b_wks))
    stats["3ba:covered_after"] = covered_3ba_after

    receipts: dict[str, Any] = {
        "bundle": BUNDLE_NAME,
        "ticket": TICKET_ID,
        "actor": ACTOR,
        "audience_ruling": WITNESS_PUBLICATION_V3,
        "primary_role": PRIMARY_ROLE_WITNESS,
        "ct_release": CT_RELEASE,
        "generated_at": created_at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "zero_pii_verified": True,
        "methods": {
            "mint": METHOD_MINT,
            "contact_hmac": METHOD_CONTACT_HMAC,
            "domain_bar_orcid": METHOD_DOMAIN_BAR_ORCID,
            "career_org": METHOD_3BA_CAREER_ORG,
            "hmac_repeat_dedupe": METHOD_HMAC_REPEAT_DEDUPE,
        },
        "strata_counts": dict(sorted(strata_counts.items())),
        "inputs": [
            {
                "family": pin.family,
                "name": pin.filename,
                "bytes": pin.byte_size,
                "sha256": pin.sha256,
            }
            for pin in PINNED_CT_UPSTREAM_FILES
        ]
        + [
            {
                "family": "ct-witness-bio-full-prepass",
                "name": signals_path.name,
                "bytes": signals_path.stat().st_size,
                "sha256": sha256_file(signals_path),
            },
            {
                "family": "ct-witness-bio-3b-a",
                "name": career_claims_path.name,
                "bytes": career_claims_path.stat().st_size,
                "sha256": sha256_file(career_claims_path),
            },
            {
                "family": "ct-witness-bio-3b-a",
                "name": grant_disclosures_path.name,
                "bytes": grant_disclosures_path.stat().st_size,
                "sha256": sha256_file(grant_disclosures_path),
            },
        ],
        "outputs": output_entries,
        "audits": _collect_audit_receipts(out_root),
        "counts": dict(sorted(stats.items())),
    }

    receipts_json = json.dumps(receipts, indent=2, sort_keys=True) + "\n"
    assert_zero_bio_pii({}, forbidden_hmacs=all_raw_hmacs, json_blobs={"RECEIPTS.json": receipts_json})
    atomic_write_json(out_root / "RECEIPTS.json", receipts)

    bundle = WitnessBioExpansionBundle(
        contact_hmac_links=tables["contact_hmac_links"],
        domain_bar_orcid_links=tables["domain_bar_orcid_links"],
        career_org_links=tables["career_org_links"],
        mint_people=tables["mint_people"],
        mint_memberships=tables["mint_memberships"],
        hmac_repeat_dedupe_links=tables["hmac_repeat_dedupe_links"],
        mint_admissions=tables["mint_admissions"],
        held_candidates=tables["held_candidates"],
        receipts=receipts,
        source_sha_by_table=source_sha_by_table,
        source_name_by_table=source_name_by_table,
        sources=frozenset(source_sha_by_table.values()) | {sha256_bytes(receipts_json.encode("utf-8"))},
    )
    return bundle, receipts


# --- Bundle Verification, Loading & Landing Integration -------------------------------------------


def _collect_audit_receipts(bundle_root: Path) -> list[dict[str, Any]]:
    audit_dir = bundle_root / "audit"
    if not audit_dir.is_dir():
        return []
    entries: list[dict[str, Any]] = []
    for key, fname in sorted(AUDIT_FILENAMES.items()):
        fpath = audit_dir / fname
        if not fpath.is_file():
            continue
        raw = fpath.read_bytes()
        payload = json.loads(raw)
        entries.append({
            "name": key,
            "path": f"audit/{fname}",
            "bytes": len(raw),
            "sha256": sha256_bytes(raw),
            "stratum": payload.get("stratum"),
            "N_h": payload.get("N_h"),
            "n": payload.get("n"),
            "successes": payload.get("successes"),
            "errors": payload.get("errors"),
            "census": payload.get("census", False),
        })
    return entries


def refresh_receipts_with_audits(bundle_dir: Path) -> dict[str, Any]:
    """Update ``WITNESS-BIO-EXPANSION/RECEIPTS.json`` with finalized blind-audit digests."""
    root = Path(bundle_dir).expanduser().resolve()
    rpath = root / "RECEIPTS.json"
    receipts = json.loads(rpath.read_bytes())
    receipts["audits"] = _collect_audit_receipts(root)
    atomic_write_json(rpath, receipts)
    return receipts


def load_witness_bio_expansion_bundle(
    pins: Pins | Path,
    *,
    verify_receipts: bool = True,
) -> WitnessBioExpansionBundle | None:
    """Load and verify the pinned ``WITNESS-BIO-EXPANSION`` bundle from ``Pins`` or a local directory.

    Returns ``None`` cleanly when the bundle is not yet pinned (e.g. fixture-only builds).
    """
    if isinstance(pins, Pins):
        if WBE_PIN_KEYS["receipts"] not in pins:
            return None
        receipts_bytes = pins.bytes(WBE_PIN_KEYS["receipts"])
        receipts = json.loads(receipts_bytes)
        expected_outputs = {e["name"]: e for e in receipts.get("outputs", [])}
        tables: dict[str, pa.Table] = {}
        source_sha_by_table: dict[str, str] = {}
        source_name_by_table: dict[str, str] = {}
        for key in OUTPUT_FILENAMES:
            pin_key = WBE_PIN_KEYS[key]
            raw = pins.bytes(pin_key)
            digest = sha256_bytes(raw)
            if verify_receipts:
                exp = expected_outputs.get(key)
                if exp is None:
                    raise ValueError(f"WITNESS-BIO-EXPANSION RECEIPTS.json missing output key {key!r}")
                if exp.get("sha256") != digest or not _receipt_bytes_match(exp, len(raw)):
                    raise ValueError(f"WITNESS-BIO-EXPANSION pinned {pin_key!r} disagrees with RECEIPTS.json")
            tables[key] = pq.read_table(io.BytesIO(raw))
            source_sha_by_table[key] = digest
            source_name_by_table[key] = pin_key

        if verify_receipts:
            expected_audits = {e["name"]: e for e in receipts.get("audits", [])}
            for akey, apin in WBE_AUDIT_PIN_KEYS.items():
                if apin not in pins:
                    continue
                araw = pins.bytes(apin)
                exp_a = expected_audits.get(akey)
                if exp_a is None:
                    raise ValueError(f"WITNESS-BIO-EXPANSION RECEIPTS.json missing audit entry {akey!r}")
                if exp_a.get("sha256") != sha256_bytes(araw) or not _receipt_bytes_match(exp_a, len(araw)):
                    raise ValueError(f"WITNESS-BIO-EXPANSION pinned audit {apin!r} disagrees with RECEIPTS.json")

        return WitnessBioExpansionBundle(
            contact_hmac_links=tables["contact_hmac_links"],
            domain_bar_orcid_links=tables["domain_bar_orcid_links"],
            career_org_links=tables["career_org_links"],
            mint_people=tables["mint_people"],
            mint_memberships=tables["mint_memberships"],
            hmac_repeat_dedupe_links=tables["hmac_repeat_dedupe_links"],
            mint_admissions=tables["mint_admissions"],
            held_candidates=tables["held_candidates"],
            receipts=receipts,
            source_sha_by_table=source_sha_by_table,
            source_name_by_table=source_name_by_table,
            sources=frozenset(source_sha_by_table.values()) | {sha256_bytes(receipts_bytes)},
        )

    # Local directory path mode
    root = Path(pins).expanduser().resolve()
    rfile = root / "RECEIPTS.json"
    if not rfile.is_file():
        raise FileNotFoundError(f"WITNESS-BIO-EXPANSION RECEIPTS.json missing: {rfile}")
    receipts_bytes = rfile.read_bytes()
    receipts = json.loads(receipts_bytes)
    if verify_receipts:
        receipt_entries = [
            *receipts.get("outputs", ()),
            *receipts.get("audits", ()),
        ]
        errs = verify_receipt_digests(root, receipt_entries)
        if errs:
            raise ValueError(f"WITNESS-BIO-EXPANSION bundle digest verification failed: {errs}")
    tables = {}
    source_sha_by_table = {}
    source_name_by_table = {}
    for key, fname in OUTPUT_FILENAMES.items():
        fpath = root / "out" / fname
        raw = fpath.read_bytes()
        tables[key] = pq.read_table(io.BytesIO(raw))
        source_sha_by_table[key] = sha256_bytes(raw)
        source_name_by_table[key] = WBE_PIN_KEYS[key]
    return WitnessBioExpansionBundle(
        contact_hmac_links=tables["contact_hmac_links"],
        domain_bar_orcid_links=tables["domain_bar_orcid_links"],
        career_org_links=tables["career_org_links"],
        mint_people=tables["mint_people"],
        mint_memberships=tables["mint_memberships"],
        hmac_repeat_dedupe_links=tables["hmac_repeat_dedupe_links"],
        mint_admissions=tables["mint_admissions"],
        held_candidates=tables["held_candidates"],
        receipts=receipts,
        source_sha_by_table=source_sha_by_table,
        source_name_by_table=source_name_by_table,
        sources=frozenset(source_sha_by_table.values()) | {sha256_bytes(receipts_bytes)},
    )


def build_witness_bio_expansion_landing(
    bundle: WitnessBioExpansionBundle,
    *,
    existing_target_index: Mapping[tuple[str, str], Mapping[str, Any]],
    reserved_witness_keys: Iterable[str] = (),
    quarantined_identifiers: Iterable[tuple[str, str]] = (),
    as_of: date | None = None,
    created_at: datetime | None = None,
) -> WitnessBioExpansionLanding:
    """Convert a verified ``WitnessBioExpansionBundle`` into pure landing structures:
    - Slice 3A link-only attachments onto existing active publishable ``seed-v35`` entities (``+0`` IDs)
    - Slice 3B corroborated ``BulkRows`` net-new ``hearing_witness`` people, admissions, and dedupe links.
    """
    result = WitnessBioExpansionLanding(sources=bundle.sources)
    ts = created_at or _parse_iso_timestamp(bundle.receipts.get("generated_at"))
    reserved_wks: set[str] = set(reserved_witness_keys)
    q_ids: set[tuple[str, str]] = set(quarantined_identifiers)
    for sys_n, val in q_ids:
        if sys_n == SYSTEM_WITNESS:
            reserved_wks.add(val)

    # 1. Slice 3A link-only attachments (strictly validated against live existing_target_index)
    link_claim_rows: list[dict[str, Any]] = []
    seen_3a_wks: set[str] = set()
    seen_j_pairs: set[tuple[str, str, str, str]] = set()

    for table_key, tbl in (
        ("contact_hmac_links", bundle.contact_hmac_links),
        ("domain_bar_orcid_links", bundle.domain_bar_orcid_links),
        ("career_org_links", bundle.career_org_links),
    ):
        if tbl.num_rows == 0:
            continue
        src_sha = bundle.source_sha_by_table[table_key]
        src_name = bundle.source_name_by_table[table_key]
        for row in tbl.to_pylist():
            wk = str(row["witness_key"])
            t_sys = str(row["target_system"])
            t_id = str(row["target_identifier"])
            if wk in reserved_wks or wk in seen_3a_wks or (SYSTEM_WITNESS, wk) in q_ids:
                result.stats["slice3a:skipped_reserved"] += 1
                continue
            if (t_sys, t_id) in q_ids:
                result.stats["slice3a:skipped_quarantined_target"] += 1
                continue
            target_info = existing_target_index.get((t_sys, t_id))
            if target_info is None:
                result.stats["slice3a:skipped_missing_target"] += 1
                continue
            if (
                target_info["status"] != "active"
                or target_info["audience"] != PUBLIC_AUDIENCE
                or target_info["primary_role"] in FORBIDDEN_TARGET_ROLES
            ):
                result.stats["slice3a:skipped_ineligible_target"] += 1
                continue
            if any((s, v) in q_ids for s, v in target_info.get("identifiers", ())):
                result.stats["slice3a:skipped_quarantined_target_entity"] += 1
                continue
            if any(s in FORBIDDEN_TARGET_SYSTEMS for s, _ in target_info.get("identifiers", ())):
                result.stats["slice3a:skipped_forbidden_target_system"] += 1
                continue

            vf = row.get("valid_from")
            if as_of is not None and isinstance(vf, date) and vf > as_of:
                vf = as_of

            lsys, lid, rsys, rid = _format_pair_order(SYSTEM_WITNESS, wk, t_sys, t_id)
            if (lsys, lid, rsys, rid) in seen_j_pairs:
                continue
            seen_j_pairs.add((lsys, lid, rsys, rid))
            seen_3a_wks.add(wk)
            reserved_wks.add(wk)

            method = str(row["method_version"])
            result.link_identifiers.append({
                "target_system": t_sys,
                "target_identifier": t_id,
                "source_system": SYSTEM_WITNESS,
                "source_identifier": wk,
                "valid_from": vf,
                "valid_through": None,
                "source_sha256": src_sha,
            })
            result.link_judgements.append({
                "kind": "person",
                "left": (lsys, lid),
                "right": (rsys, rid),
                "judgement": "positive",
                "grade": str(row["evidence_grade"]),
                "method": method,
                "actor": str(row["actor"]),
                "created_at": ts,
                "rationale": str(row["rationale"]),
                "locator": str(row["locator"]),
                "source": src_name,
                "source_sha256": src_sha,
                "audience": PUBLIC_AUDIENCE,
                "audience_ruling": WITNESS_PUBLICATION_V3,
            })
            link_claim_rows.append({
                "claim_id": f"cl-{_sha16(f'{SYSTEM_WITNESS}|{wk}|{method}')}",
                "source_system": SYSTEM_WITNESS,
                "source_identifier": wk,
                "raw_value": wk,
                "entity_kind": "person",
                "holder_system": t_sys,
                "holder_identifier": t_id,
                "claim_source": method,
                "upstream_status": "active",
                "valid_from": vf,
                "valid_through": None,
                "locator": str(row["locator"]),
                "source_sha256": src_sha,
            })
            result.stats["slice3a:admitted_links"] += 1
            result.stats[f"slice3a:admitted:{method}"] += 1

    if link_claim_rows:
        result.link_claims = _table_from_rows(link_claim_rows, result.link_claims.schema)

    # 2. Slice 3B corroborated net-new public witness mints (with skip_nulls=False as_of clamping!)
    work_people = bundle.mint_people
    work_memberships = bundle.mint_memberships
    work_admissions = bundle.mint_admissions
    if work_memberships.num_rows > 0 and reserved_wks:
        res_arr = pa.array(sorted(reserved_wks), type=pa.string())
        hit_mask = pc.is_in(work_memberships["source_identifier"], value_set=res_arr)
        affected_anchors = set(
            work_memberships.filter(hit_mask)["anchor_identifier"].unique().to_pylist()
        )
        if affected_anchors:
            aff_arr = pa.array(sorted(affected_anchors), type=pa.string())
            keep_p = pc.invert(pc.is_in(work_people["anchor_identifier"], value_set=aff_arr))
            keep_m = pc.invert(pc.is_in(work_memberships["anchor_identifier"], value_set=aff_arr))
            keep_a = pc.invert(pc.is_in(work_admissions["anchor_witness_key"], value_set=aff_arr))
            work_people = work_people.filter(keep_p)
            work_memberships = work_memberships.filter(keep_m)
            work_admissions = work_admissions.filter(keep_a)
            result.stats["slice3b:dropped_reserved_clusters"] += len(affected_anchors)

    cand_cols = [
        "anchor_system",
        "anchor_identifier",
        "source_identifier_raw",
        "canonical_name",
        "birth_year",
        "primary_role",
        "status",
        "audience",
        "aliases",
        "locator",
    ]
    if work_people.num_rows > 0 and work_memberships.num_rows > 0:
        candidates_tbl = work_people.select(cand_cols)
        primary_mem = work_memberships.filter(work_memberships["is_primary"])
        pm_idx = pc.index_in(work_people["anchor_identifier"], value_set=primary_mem["anchor_identifier"])
        prim_vf = pc.take(primary_mem["valid_from"], pm_idx)
        if as_of is not None:
            prim_vf = pc.min_element_wise(prim_vf, pa.scalar(as_of, type=pa.date32()), skip_nulls=False)
        candidates_tbl = candidates_tbl.append_column("valid_from", prim_vf)
        candidates_tbl = candidates_tbl.append_column("valid_through", pc.take(primary_mem["valid_through"], pm_idx))

        secondary_mem = work_memberships.filter(pc.invert(work_memberships["is_primary"]))
        extra_ids_tbl = secondary_mem.select([
            "anchor_system",
            "anchor_identifier",
            "source_system",
            "source_identifier",
            "valid_from",
            "valid_through",
        ])
        if as_of is not None and extra_ids_tbl.num_rows > 0:
            vf_idx = extra_ids_tbl.schema.get_field_index("valid_from")
            clamped_vf = pc.min_element_wise(
                extra_ids_tbl["valid_from"], pa.scalar(as_of, type=pa.date32()), skip_nulls=False
            )
            extra_ids_tbl = extra_ids_tbl.set_column(vf_idx, extra_ids_tbl.schema.field(vf_idx), clamped_vf)

        wit_pattern = system_pattern(SYSTEM_WITNESS) or r"^[0-9a-f]{16}$"
        reserved_tuples = {(SYSTEM_WITNESS, wk) for wk in reserved_wks}
        people_landing = land_people_bulk(
            candidates_tbl,
            patterns={SYSTEM_WITNESS: wit_pattern},
            reserved=reserved_tuples,
            extra_identifiers=extra_ids_tbl if extra_ids_tbl.num_rows > 0 else None,
            allowed_roles=PERSON_PRIMARY_ROLES,
            default_audience=INTERNAL_AUDIENCE,
            source_sha256=bundle.source_sha_by_table["mint_people"],
            method_version=METHOD_MINT,
        )
        result.people_landing = people_landing
        result.stats["slice3b:admitted_people"] = people_landing.entities.num_rows
        result.stats["slice3b:admitted_identifiers"] = people_landing.identifiers.num_rows

        if people_landing.entities.num_rows > 0 and work_admissions.num_rows > 0:
            admitted_anchors = people_landing.entities["anchor_identifier"]
            adm_filt = work_admissions.filter(
                pc.is_in(work_admissions["anchor_witness_key"], value_set=admitted_anchors)
            )
            result.admissions = adm_filt.take(pc.sort_indices(adm_filt["anchor_witness_key"]))
        result.stats["slice3b:admitted_admissions"] = result.admissions.num_rows

        admitted_ids_arr = people_landing.identifiers["source_identifier"]
        admitted_mem = work_memberships.filter(
            pc.is_in(work_memberships["source_identifier"], value_set=admitted_ids_arr)
        )
        result.mint_claims_bulk = _build_claims_bulk_arrow(
            admitted_mem,
            source_name=bundle.source_name_by_table["mint_memberships"],
            source_sha256=bundle.source_sha_by_table["mint_memberships"],
            claim_source=METHOD_MINT,
        )

        # Slice 3B-1 intra-witness dedupe judgements
        if bundle.hmac_repeat_dedupe_links.num_rows > 0 and admitted_ids_arr.length() > 0:
            both_admitted = pc.and_(
                pc.is_in(bundle.hmac_repeat_dedupe_links["left_source_identifier"], value_set=admitted_ids_arr),
                pc.is_in(bundle.hmac_repeat_dedupe_links["right_source_identifier"], value_set=admitted_ids_arr),
            )
            admitted_dedupe = bundle.hmac_repeat_dedupe_links.filter(both_admitted)
            dedupe_src_name = sys.intern(bundle.source_name_by_table["hmac_repeat_dedupe_links"])
            dedupe_src_sha = sys.intern(bundle.source_sha_by_table["hmac_repeat_dedupe_links"])
            for row in admitted_dedupe.to_pylist():
                lsys, lid, rsys, rid = _format_pair_order(
                    str(row["left_source_system"]),
                    str(row["left_source_identifier"]),
                    str(row["right_source_system"]),
                    str(row["right_source_identifier"]),
                )
                method = str(row["method_version"])
                result.mint_judgements.append({
                    "kind": "person",
                    "left": (lsys, lid),
                    "right": (rsys, rid),
                    "judgement": str(row["judgement"]),
                    "grade": str(row["evidence_grade"]),
                    "method": method,
                    "actor": ACTOR,
                    "created_at": ts,
                    "rationale": str(row["rationale"]),
                    "locator": str(row["locator"]),
                    "source": dedupe_src_name,
                    "source_sha256": dedupe_src_sha,
                    "audience": PUBLIC_AUDIENCE,
                    "audience_ruling": WITNESS_PUBLICATION_V3,
                })
            result.stats["slice3b:admitted_dedupe_links"] = len(result.mint_judgements)

    # 3. Held candidates -> review_queue
    if bundle.held_candidates.num_rows > 0:
        held_src_sha = bundle.source_sha_by_table["held_candidates"]
        for row in bundle.held_candidates.to_pylist():
            qkey = (
                f"{row['category']}|{row['left_source_system']}|{row['left_source_identifier']}|"
                f"{row['right_source_system']}|{row['right_source_identifier']}|{row['method_version']}"
            )
            qid = f"rq-{_sha16(qkey)}"
            result.held_queue.append({
                "queue_id": qid,
                "category": str(row["category"]),
                "reason": str(row["reason"]),
                "entity_kind": str(row["entity_kind"]),
                "left_source_system": str(row["left_source_system"]),
                "left_source_identifier": str(row["left_source_identifier"]),
                "right_source_system": row["right_source_system"],
                "right_source_identifier": row["right_source_identifier"],
                "proposed": str(row["proposed"]),
                "evidence_grade": row["evidence_grade"],
                "method_version": str(row["method_version"]),
                "locator": str(row["locator"]),
                "detail": str(row["detail"]),
                "source_sha256": held_src_sha,
            })
            result.held_decided[qid] = str(row["ruling"])
        result.stats["held:queued"] = len(result.held_queue)

    return result


def audit_registry_entries(*, optional: bool = True) -> tuple[PostEstimateAuditEntry, ...]:
    """Return digest-pinned ``PostEstimateAuditEntry`` objects for every audited ``WITNESS-BIO-EXPANSION`` stratum."""
    entries: list[PostEstimateAuditEntry] = []
    for meta in AUDIT_PINNED_META.values():
        entries.append(
            PostEstimateAuditEntry(
                stratum=meta["stratum"],
                evidence_pin=meta["evidence_pin"],
                N_h=meta["N_h"],
                n=meta["n"],
                successes=meta["successes"],
                census=meta["census"],
                optional=optional,
                expected_sha256=meta["expected_sha256"],
                validator=make_json_audit_validator(
                    stratum=meta["stratum"],
                    N_h=meta["N_h"],
                    n=meta["n"],
                    successes=meta["successes"],
                    census=meta["census"],
                ),
            )
        )
    return tuple(entries)


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for building ``WITNESS-BIO-EXPANSION`` from parameterized local paths."""
    parser = argparse.ArgumentParser(
        description="Build the zero-PII WITNESS-BIO-EXPANSION acquisition bundle (Slices 3A & 3B)."
    )
    parser.add_argument("--catalog-dir", type=Path, required=True, help="Path to certified seed-v35 catalog.")
    parser.add_argument("--ct-raw-dir", type=Path, required=True, help="Path to CT release 679a3112 raw parquets.")
    parser.add_argument("--signals-path", type=Path, required=True, help="Path to internal_dedupe_signals.parquet.")
    parser.add_argument("--career-claims-path", type=Path, required=True, help="Path to 3B-A witness_career_claims.parquet.")
    parser.add_argument("--grant-disclosures-path", type=Path, required=True, help="Path to 3B-A witness_grant_disclosures.parquet.")
    parser.add_argument("--p4-identifiers-path", type=Path, default=None, help="Optional P4 entity_identifiers_candidates.parquet.")
    parser.add_argument("--challenge-path", type=Path, default=None, help="Optional evaluation/challenge.jsonl.")
    parser.add_argument("--output-dir", type=Path, required=True, help="Target WITNESS-BIO-EXPANSION bundle directory.")
    parser.add_argument("--no-verify-ct-pins", action="store_true", help="Skip CT upstream SHA-256 verification (tests only).")
    args = parser.parse_args(argv)

    _, receipts = build_witness_bio_expansion_bundle(
        catalog_dir=args.catalog_dir,
        ct_raw_dir=args.ct_raw_dir,
        signals_path=args.signals_path,
        career_claims_path=args.career_claims_path,
        grant_disclosures_path=args.grant_disclosures_path,
        p4_identifiers_path=args.p4_identifiers_path,
        challenge_path=args.challenge_path,
        output_dir=args.output_dir,
        verify_ct_pins=not args.no_verify_ct_pins,
    )
    print(json.dumps(receipts, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
