"""Org+Time-corroborated witness and public-person unification engine + offline benchmark.

Read-only, fail-closed candidate and judgement producer for unifying congressional hearing
witnesses (`ct_witness_appearance`) across cross-registry person-organization pools
(`opm_plum_appointee`, `sec_person`, `lda_lobbyist`, `senate_nomination`, `irs990_part7`,
`state_lobbyist`, plus pluggable `seed-v73` pools such as GSA FACA, IPEDS, Federal Reserve
Directors, FERC 561, GAO FVRA, and PCAOB Form AP).

Identity & Privacy Invariants (see ``AGENTS.md`` and ``guards.py``):
1. **Zero ledger writes / zero ID issuance:** This module NEVER imports ``Ledger``, NEVER
   mutates ``ledger/``, and NEVER mints or modifies any ``person:*`` identifier.
2. **Fail-closed privacy & ratification wall:** Default ``audience`` is strictly
   ``"internal_evidence_only"`` (any attempt to emit ``"publishable"`` raises ``ValueError``)
   and default ``emit_mode`` is ``"review_queue"`` so unratified strata never enter
   publishable judgements (respecting ``guard:witness-publication-ratified-only`` and
   ``guard:witness-positive-owner-only``). Private-citizen / ``internal_evidence_only``
   witnesses are never elevated to ``publishable``.
3. **Hard exclusions & prior-negative protection:** Excludes 100% of
   ``guards.WITNESS_REVISION_HOLDS``, ``guards.REPRESENTATION_HOLDS``, open
   ``identity-review-quarantine`` review-queue holds, Daniel Anderl judicial-to-nonprofit
   links, and SEC ``ten_percent_owner_of`` / ``sec_reporting_trust`` edges. Any candidate
   conflicting with an unretracted negative judgement routes to ``review_queue`` with
   ``category = "contradicts-negative"``.
4. **Strict Org+Time+1-to-1 corroboration (never merge on name alone):**
   - Full non-initial given name AND surname via ``spicy_docs_persons.normalize_person_name``
     (rejecting ``is_initial_only_given``, ``is_non_person``, single-token names, and any
     middle-name, generational-suffix, or birth-year conflict across canonical & alias labels).
   - Shared resolved canonical ``org_id`` via ``answers/projected-relationships`` (and optional
     ``linked/entity-relationships``) resolved through ``entity_resolution`` /
     ``entity_redirects``, excluding catch-all mentions and mega-chambers.
   - Verified dated tenure overlap / bounded gap (``overlap_or_gap_le_5y`` vs ``gap_6_to_20y``);
     undated endpoints (``date_precision == "unknown"`` or missing ``valid_from``) are never
     conflated with dated overlaps and route to their own lower-confidence review stratum.
   - Strict ``1-to-1`` uniqueness (``MHER`` homonym guard) within ``(org_id, window)`` and per
     target pool, plus union-find component-level consistency checking ``once_per_entity``
     schemes, middle names, suffixes, birth years, and negative judgements.
5. **Offline benchmark harness (zero CorpFam circularity):** Evaluates proposed strata against
   ``evaluation/challenge.jsonl`` (0 merged ``different`` pairs allowed) and the read-only local
   LittleSis enclave, computing point precision, one-sided 95% Wilson & Clopper-Pearson lower
   bounds, and flagging strata as ``ELIGIBLE_FOR_RATIFICATION`` vs ``HOLD_IN_REVIEW_QUEUE``.
"""

from __future__ import annotations

import argparse
import errno
import gzip
import json
import math
import os
import random
import re
import stat
import sys
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from fractions import Fraction
from hashlib import sha256
from pathlib import Path
from typing import Any, Literal

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import spicy_docs_persons as sdp

from spicyentities import guards
from spicyentities.connectors import _io as connector_io
from spicyentities.hearing_representation import AMBIGUOUS_LABELS as HEARING_AMBIGUOUS_LABELS
from spicyentities.names import (
    normalize_name,
    normalized_sql,
    registered_key,
    registered_sql,
)
from spicyentities.paths import REPO_ROOT
from spicyentities.precision import (
    ALPHA,
    THRESHOLD,
    beta_ppf,
    wilson_one_sided_lower,
)
from spicyentities.report import CHALLENGE_PATH, load_challenge

# --- Constants & Locked Schemas -------------------------------------------------------------------

ACTOR = "person-corroboration@v1"
EVIDENCE_GRADE = "E4"
DEFAULT_AUDIENCE = "internal_evidence_only"
DEFAULT_EMIT_MODE: Literal["review_queue", "internal_judgements", "publishable_ratified"] = "review_queue"
ALLOWED_EMIT_MODES: frozenset[str] = frozenset(
    {"review_queue", "internal_judgements", "publishable_ratified"}
)

# Owner-ratified Wave 2C witness strata (ss-0f84, 2026-12-25 A1 decision; 309/309 100%-census SAME).
RATIFIED_WAVE2C_STRATA: frozenset[str] = frozenset(
    f"person:ct_witness_appearance~{right_sys}@{mv}"
    for right_sys, mv, _ in guards.WAVE2C_RATIFIED_WITNESS_STRATA
)
RATIFIED_WAVE2C_FRAME_CAPS: Mapping[str, int] = {
    f"person:ct_witness_appearance~{right_sys}@{mv}": cap
    for right_sys, mv, cap in guards.WAVE2C_RATIFIED_WITNESS_STRATA
}

DEFAULT_TIGHT_GAP_YEARS = 5.0
DEFAULT_MAX_TEMPORAL_GAP_YEARS = 20.0
DEFAULT_AS_OF = date(2026, 12, 24)

WINDOW_TIER_TIGHT = "overlap_or_gap_le_5y"
WINDOW_TIER_BOUNDED = "gap_6_to_20y"
WINDOW_TIER_UNDATED = "undated_endpoint"
WINDOW_TIER_EXCEEDED = "gap_exceeds_max"

VERDICT_ELIGIBLE = "ELIGIBLE_FOR_RATIFICATION"
VERDICT_HOLD = "HOLD_IN_REVIEW_QUEUE"

# Review queue categories emitted by this engine.
CATEGORY_CONTRADICTS_NEGATIVE = "contradicts-negative"
CATEGORY_AMBIGUOUS = "person-corroboration-ambiguous"
CATEGORY_COMPONENT_CONFLICT = "person-corroboration-component-conflict"
CATEGORY_UNDATED = "person-corroboration-undated"
CATEGORY_TEMPORAL_GAP = "person-corroboration-temporal-gap"
CATEGORY_PROPOSED = "person-corroboration-proposed"

# Review queue categories & defaults for Wave 3 upstream witness org-affiliation matching (KILL-6 Part 2).
WITNESS_ORG_MATCH_METHOD_VERSION = "witness-org-affiliation-match@v1"
WITNESS_ORG_ALLOWED_EMIT_MODES: frozenset[str] = frozenset({"review_queue", "internal_candidates"})
WITNESS_ORG_ALLOWED_REL_TYPES: frozenset[str] = frozenset(
    {"listed_affiliation_at_hearing", "testified_representing"}
)
CATEGORY_WITNESS_ORG_CANDIDATE = "witness-org-affiliation-proposed"
CATEGORY_WITNESS_ORG_AMBIGUOUS = "witness-org-ambiguous-tie"
CATEGORY_WITNESS_ORG_DISPUTED_UEI = "witness-org-disputed-uei-hold"

# Judicial security guard (Daniel Anderl Judicial Security Act).
JUDICIAL_SYSTEMS: frozenset[str] = frozenset({"fjc", "courtlistener_person", "scdb_justice"})
JUDICIAL_PRIMARY_ROLES: frozenset[str] = frozenset({"judge", "non_article_iii_judge"})
JUDICIAL_DISALLOWED_RELATIONSHIPS: frozenset[str] = frozenset(
    {"nonprofit_officer_or_director_of", "political_org_director_of"}
)

# SEC Section 16 exclusions (never link private 10% owners or reporting trusts).
EXCLUDED_SEC_RELATIONSHIPS: frozenset[str] = frozenset(
    {"ten_percent_owner_of", "insider_other_role_of", "former_insider_role_of"}
)
EXCLUDED_SEC_ORG_KINDS: frozenset[str] = frozenset({"sec_reporting_trust"})

# Non-specific mega-chambers & branch catch-alls excluded from shared-org corroboration
# unless a specific committee or sub-agency org_id matches.
MEGA_CHAMBER_ORG_KINDS: frozenset[str] = frozenset({"legislative_body", "state_legislative_body"})
MEGA_CHAMBER_NORMALIZED_NAMES: frozenset[str] = frozenset(
    {
        "united states senate",
        "u s senate",
        "us senate",
        "united states house of representatives",
        "u s house of representatives",
        "us house of representatives",
        "u s house",
        "us house",
        "united states congress",
        "u s congress",
        "us congress",
        "united states government",
        "u s government",
        "united states executive branch",
        "united states federal judiciary",
        "united states house committee",
        "united states senate committee",
        "united states congressional committee",
    }
)

# Statuses excluded from active entity matching.
INACTIVE_ENTITY_STATUSES: frozenset[str] = frozenset({"split", "withdrawn", "rekinded"})

# Multi-token surname particles for EDGAR surname-first parsing.
_DOUBLE_PARTICLES: frozenset[tuple[str, str]] = frozenset(
    {
        ("van", "der"),
        ("van", "den"),
        ("van", "de"),
        ("de", "la"),
        ("de", "las"),
        ("de", "los"),
        ("del", "la"),
        ("da", "la"),
        ("di", "la"),
        ("st", "john"),
    }
)
_SINGLE_PARTICLES: frozenset[str] = frozenset(
    {
        "van",
        "von",
        "de",
        "del",
        "della",
        "di",
        "da",
        "du",
        "des",
        "la",
        "le",
        "lo",
        "st",
        "o",
        "mac",
        "mc",
        "san",
        "santa",
        "el",
        "al",
        "ben",
        "bin",
    }
)
_EDGAR_SLASH_SUFFIX_RE = re.compile(r"\s*/[A-Za-z0-9]{2,6}/\s*$")
_EDGAR_GENERATIONAL_SUFFIXES: frozenset[str] = frozenset({"jr", "sr", "ii", "iii", "iv", "v", "vi"})
_KNOWN_GIVEN_NAMES: frozenset[str] = frozenset(
    tok for pair in sdp.load_nickname_pairs() for tok in pair
)
_HONORIFIC_OR_TITLE_TOKENS: frozenset[str] = frozenset(sdp.HONORIFICS) | frozenset(sdp.LEADING_TITLES)
_ORG_NORM_PUNCT_RE = re.compile(r"[^a-z0-9]+")
_ORG_LEGAL_SUFFIX_RE = re.compile(
    r"\b(?:inc|incorporated|corp|corporation|co|company|llc|llp|lp|ltd|limited|plc|pc|pa|na|fsb|trust|holdings?|group)\b"
)
_METHOD_VERSION_RE = re.compile(guards.METHOD_VERSION_PATTERN)
_MEETING_OCCASION_RE = re.compile(r"^meeting:(\d+)$")

_BLIND_AUDIT_TRUE_VERDICTS: frozenset[str] = frozenset({"TRUE", "SAME"})
_BLIND_AUDIT_FALSE_VERDICTS: frozenset[str] = frozenset({"FALSE", "DIFFERENT"})
_BLIND_AUDIT_UNCERTAIN_VERDICTS: frozenset[str] = frozenset({"UNCERTAIN"})
_BLIND_AUDIT_MODES: frozenset[str] = frozenset(
    {"full_census", "census_unmatched_plus_littlesis", "blind_random_sample"}
)

# Exact 14-column PyArrow schema matching linked/entity-judgements.parquet and guards.JUDGEMENT_COLUMNS.
ENTITY_JUDGEMENTS_SCHEMA = pa.schema(
    [
        pa.field("judgement_id", pa.string(), nullable=False),
        pa.field("entity_kind", pa.string(), nullable=False),
        pa.field("left_source_system", pa.string(), nullable=False),
        pa.field("left_source_identifier", pa.string(), nullable=False),
        pa.field("right_source_system", pa.string(), nullable=False),
        pa.field("right_source_identifier", pa.string(), nullable=False),
        pa.field("judgement", pa.string(), nullable=False),
        pa.field("evidence_grade", pa.string(), nullable=False),
        pa.field("method_version", pa.string(), nullable=False),
        pa.field("actor", pa.string(), nullable=False),
        pa.field("created_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("retracted_at", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("rationale", pa.string(), nullable=True),
        pa.field("audience", pa.string(), nullable=False),
    ]
)

# Exact 16-column PyArrow schema matching linked/review-queue.parquet.
REVIEW_QUEUE_SCHEMA = pa.schema(
    [
        pa.field("queue_id", pa.string(), nullable=False),
        pa.field("category", pa.string(), nullable=False),
        pa.field("reason", pa.string(), nullable=False),
        pa.field("entity_kind", pa.string(), nullable=False),
        pa.field("left_source_system", pa.string(), nullable=False),
        pa.field("left_source_identifier", pa.string(), nullable=False),
        pa.field("right_source_system", pa.string(), nullable=True),
        pa.field("right_source_identifier", pa.string(), nullable=True),
        pa.field("proposed", pa.string(), nullable=False),
        pa.field("evidence_grade", pa.string(), nullable=True),
        pa.field("method_version", pa.string(), nullable=False),
        pa.field("locator", pa.string(), nullable=True),
        pa.field("detail", pa.string(), nullable=True),
        pa.field("source_sha256", pa.string(), nullable=False),
        pa.field("disposition", pa.string(), nullable=False),
        pa.field("ruling", pa.string(), nullable=False),
    ]
)

# Verify schema alignment with guards.JUDGEMENT_COLUMNS at import time.
assert tuple(ENTITY_JUDGEMENTS_SCHEMA.names) == guards.JUDGEMENT_COLUMNS


# --- Data Structures ------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class PersonOrgAffiliation:
    """One person-to-canonical-organization affiliation record for built-in or pluggable pools."""

    person_id: str
    source_system: str
    source_identifier: str
    org_id: str
    relationship_type: str
    valid_from: date | None = None
    valid_through: date | None = None
    is_current: bool = False
    date_precision: str = "exact_day"
    evidence_locator: str | None = None
    canonical_name: str | None = None
    birth_year: int | None = None
    primary_role: str | None = None
    audience: str = DEFAULT_AUDIENCE


@dataclass(frozen=True, slots=True)
class PersonOrgPool:
    """Declarative specification for a source or target person-organization pool.

    Works both for built-in catalog pools (backed by ``projected_relationships`` and optional
    ``entity_relationships``) and for pluggable ``seed-v73`` person-org affiliation tables
    (``GSA FACA``, ``IPEDS``, ``Fed Reserve Directors``, ``FERC 561``, ``GAO FVRA``,
    ``PCAOB Form AP``) passed via ``affiliations``.
    """

    pool_slug: str
    source_systems: tuple[str, ...] | None
    relationship_types: tuple[str, ...]
    excluded_relationship_types: tuple[str, ...] = ()
    excluded_org_kinds: tuple[str, ...] = ()
    edgar_surname_first: bool = False
    judicial_disallowed: bool = False
    affiliations: Sequence[PersonOrgAffiliation] | pa.Table | Path | None = None

    def __post_init__(self) -> None:
        if not re.fullmatch(r"[a-z0-9][a-z0-9_.-]*", self.pool_slug):
            raise ValueError(f"Invalid pool_slug {self.pool_slug!r}; must match [a-z0-9][a-z0-9_.-]*")


DEFAULT_WITNESS_POOL = PersonOrgPool(
    pool_slug="ct_witness",
    source_systems=("ct_witness_appearance",),
    relationship_types=(
        "testified_representing",
        "listed_affiliation_at_hearing",
        "employed_by",
        "fiduciary_of",
    ),
)

DEFAULT_TARGET_POOLS: tuple[PersonOrgPool, ...] = (
    PersonOrgPool(
        pool_slug="opm_plum",
        source_systems=("opm_plum_appointee",),
        relationship_types=("appointed_to",),
    ),
    PersonOrgPool(
        pool_slug="sec_s16",
        source_systems=("sec_person",),
        relationship_types=("director_of", "officer_of"),
        excluded_relationship_types=tuple(sorted(EXCLUDED_SEC_RELATIONSHIPS)),
        excluded_org_kinds=tuple(sorted(EXCLUDED_SEC_ORG_KINDS)),
        edgar_surname_first=True,
    ),
    PersonOrgPool(
        pool_slug="lda_lobbyist",
        source_systems=("lda_lobbyist",),
        relationship_types=("lobbyist_at", "lobbied_for", "former_official_of"),
    ),
    PersonOrgPool(
        pool_slug="senate_nom",
        source_systems=("senate_nomination",),
        relationship_types=("appointed_to",),
    ),
    PersonOrgPool(
        pool_slug="irs990_part7",
        source_systems=None,  # Any non-witness person system carrying nonprofit_officer_or_director_of
        relationship_types=("nonprofit_officer_or_director_of",),
        judicial_disallowed=True,
    ),
    PersonOrgPool(
        pool_slug="state_lobbyist",
        source_systems=("state_lobbyist",),
        relationship_types=("state_lobbyist_at", "canada_lobbyist_at"),
    ),
)

# Ready-to-use pool blueprints for Wave 3B `seed-v73` person-org tables.
SEED_V73_POOL_SPECS: Mapping[str, PersonOrgPool] = {
    "gsa_faca": PersonOrgPool(
        pool_slug="gsa_faca",
        source_systems=None,
        relationship_types=("faca_committee_member_of",),
    ),
    "ipeds": PersonOrgPool(
        pool_slug="ipeds",
        source_systems=None,
        relationship_types=("university_president_of",),
    ),
    "fed_reserve": PersonOrgPool(
        pool_slug="fed_reserve",
        source_systems=None,
        relationship_types=("fed_reserve_director_of",),
    ),
    "ferc_561": PersonOrgPool(
        pool_slug="ferc_561",
        source_systems=None,
        relationship_types=("utility_interlock_director_of",),
    ),
    "gao_fvra": PersonOrgPool(
        pool_slug="gao_fvra",
        source_systems=None,
        relationship_types=("appointed_to",),
    ),
    "pcaob_form_ap": PersonOrgPool(
        pool_slug="pcaob_form_ap",
        source_systems=None,
        relationship_types=("audited_by",),
    ),
}


@dataclass(frozen=True, slots=True)
class CatalogTables:
    """Read-only references to catalog tables (Parquet paths or in-memory PyArrow tables).

    Accepts either a compiled catalog ``tables/`` directory via ``CatalogTables.from_dir(...)``
    or individual PyArrow tables / paths for isolated unit testing.
    """

    people: Path | str | pa.Table
    entity_identifiers: Path | str | pa.Table
    entity_labels: Path | str | pa.Table
    entity_judgements: Path | str | pa.Table
    projected_relationships: Path | str | pa.Table
    review_queue: Path | str | pa.Table | None = None
    entity_relationships: Path | str | pa.Table | None = None
    organizations: Path | str | pa.Table | None = None
    entity_redirects: Path | str | pa.Table | None = None
    entity_resolution: Path | str | pa.Table | None = None
    witness_public_mint_admissions: Path | str | pa.Table | None = None
    ct_meetings: Path | str | pa.Table | None = None
    ct_witness_appearances: Path | str | pa.Table | None = None
    ct_detail: Path | str | pa.Table | None = None
    ct_sources: Path | str | pa.Table | None = None
    ct_links: Path | str | pa.Table | None = None

    @classmethod
    def from_dir(cls, catalog_tables_dir: Path | str) -> CatalogTables:
        root = Path(catalog_tables_dir)
        if (root / "tables").is_dir():
            root = root / "tables"

        def _req(rel: str) -> Path:
            p = root / rel
            connector_io._assert_no_intermediate_symlinks(root, p)
            if not p.is_file() and not p.is_symlink():
                raise FileNotFoundError(f"Required catalog table missing: {p}")
            return p

        def _opt(rel: str) -> Path | None:
            p = root / rel
            connector_io._assert_no_intermediate_symlinks(root, p)
            return p if (p.is_file() or p.is_symlink()) else None

        return cls(
            people=_req("linked/people.parquet"),
            entity_identifiers=_req("linked/entity-identifiers.parquet"),
            entity_labels=_req("linked/entity-labels.parquet"),
            entity_judgements=_req("linked/entity-judgements.parquet"),
            projected_relationships=_req("answers/projected-relationships.parquet"),
            review_queue=_opt("linked/review-queue.parquet"),
            entity_relationships=_opt("linked/entity-relationships.parquet"),
            organizations=_opt("linked/organizations.parquet"),
            entity_redirects=_opt("linked/entity-redirects.parquet"),
            entity_resolution=_opt("answers/entity-resolution.parquet"),
            witness_public_mint_admissions=_opt("source/witness-public-mint-admissions.parquet"),
            ct_meetings=_opt("source/ct-meetings.parquet"),
            ct_witness_appearances=_opt("source/ct-witness-appearances.parquet"),
        )


@dataclass(frozen=True, slots=True)
class CorroborationConfig:
    """Configuration for ``run_person_corroboration`` (fail-closed defaults).

    Defaults strictly to ``emit_mode="review_queue"`` and ``audience="internal_evidence_only"``.
    Promoting pairs to ``audience="publishable"`` requires explicit caller opt-in via
    ``emit_mode="publishable_ratified"``, which admits ONLY the 10 owner-ratified Wave 2C
    strata (``RATIFIED_WAVE2C_STRATA``) with ``actor == 'person-corroboration@v1'``,
    ``evidence_grade == 'E4'``, ``exclude_people_touching_holds=True``, and both endpoints
    publishable (holding all unratified strata and private/internal witnesses in ``review_queue``).
    """

    as_of: date = DEFAULT_AS_OF
    created_at: datetime = field(default_factory=lambda: datetime(2026, 12, 25, 0, 0, tzinfo=UTC))
    emit_mode: Literal["review_queue", "internal_judgements", "publishable_ratified"] = DEFAULT_EMIT_MODE
    audience: str = DEFAULT_AUDIENCE
    tight_gap_years: float = DEFAULT_TIGHT_GAP_YEARS
    max_temporal_gap_years: float = DEFAULT_MAX_TEMPORAL_GAP_YEARS
    source_pool: PersonOrgPool = DEFAULT_WITNESS_POOL
    target_pools: tuple[PersonOrgPool, ...] = DEFAULT_TARGET_POOLS
    extra_pools: tuple[PersonOrgPool, ...] = ()
    include_entity_relationships: bool = True
    exclude_people_touching_holds: bool = True
    actor: str = ACTOR
    evidence_grade: str = EVIDENCE_GRADE

    def __post_init__(self) -> None:
        if not isinstance(self.include_entity_relationships, bool):
            raise ValueError(
                f"include_entity_relationships must be bool, got {type(self.include_entity_relationships).__name__}"
            )
        if not isinstance(self.exclude_people_touching_holds, bool):
            raise ValueError(
                f"exclude_people_touching_holds must be bool, got {type(self.exclude_people_touching_holds).__name__}"
            )
        if self.emit_mode not in ALLOWED_EMIT_MODES:
            raise ValueError(
                f"Invalid emit_mode {self.emit_mode!r}; expected one of {sorted(ALLOWED_EMIT_MODES)}"
            )
        if self.emit_mode == "publishable_ratified":
            if self.audience not in (DEFAULT_AUDIENCE, "publishable"):
                raise ValueError(
                    f"Invalid audience {self.audience!r} for emit_mode='publishable_ratified'; "
                    f"expected {DEFAULT_AUDIENCE!r} or 'publishable'"
                )
            if self.actor != ACTOR:
                raise ValueError(
                    f"Fail-closed ratification invariant violated: emit_mode='publishable_ratified' "
                    f"requires actor={ACTOR!r}, got {self.actor!r}"
                )
            if self.evidence_grade != EVIDENCE_GRADE:
                raise ValueError(
                    f"Fail-closed ratification invariant violated: emit_mode='publishable_ratified' "
                    f"requires evidence_grade={EVIDENCE_GRADE!r}, got {self.evidence_grade!r}"
                )
            if not self.exclude_people_touching_holds:
                raise ValueError(
                    "Fail-closed ratification invariant violated: emit_mode='publishable_ratified' "
                    "requires exclude_people_touching_holds=True"
                )
        elif self.audience != DEFAULT_AUDIENCE:
            raise ValueError(
                f"Fail-closed privacy invariant violated: person_corroboration may only emit "
                f"audience={DEFAULT_AUDIENCE!r}, got {self.audience!r}"
            )
        if self.tight_gap_years < 0 or self.max_temporal_gap_years < self.tight_gap_years:
            raise ValueError(
                f"Invalid temporal bounds: tight_gap_years={self.tight_gap_years}, "
                f"max_temporal_gap_years={self.max_temporal_gap_years}"
            )
        if self.evidence_grade not in guards.EVIDENCE_GRADES:
            raise ValueError(f"Unknown REF-035 evidence_grade {self.evidence_grade!r}")
        if self.created_at.tzinfo is None:
            raise ValueError("created_at must be timezone-aware (UTC)")


@dataclass(frozen=True, slots=True)
class CorroborationProposal:
    """One surviving 1-to-1 Org+Time corroborated witness<->target person pair."""

    judgement_id: str
    pool_slug: str
    window_tier: str
    method_version: str
    witness_person_id: str
    target_person_id: str
    witness_system: str
    witness_identifier: str
    target_system: str
    target_identifier: str
    left_source_system: str
    left_source_identifier: str
    right_source_system: str
    right_source_identifier: str
    witness_name: str
    target_name: str
    name_match_kind: str
    shared_org_id: str
    shared_org_ids: tuple[str, ...]
    shared_org_name: str | None
    witness_relationship_types: tuple[str, ...]
    target_relationship_types: tuple[str, ...]
    temporal_gap_days: int
    temporal_gap_years: float
    witness_evidence_locator: str
    target_evidence_locator: str
    witness_audience: str
    target_audience: str
    effective_audience: str
    private_witness_guard: bool
    rationale_json: str


@dataclass(frozen=True, slots=True)
class QueueEntry:
    """One review-queue record (hold, ambiguity, undated stratum, conflict, or pending proposal)."""

    queue_id: str
    category: str
    reason: str
    left_source_system: str
    left_source_identifier: str
    right_source_system: str | None
    right_source_identifier: str | None
    proposed: str
    evidence_grade: str | None
    method_version: str
    locator: str | None
    detail: str | None
    source_sha256: str
    disposition: str = "open"
    ruling: str = "pending-review"


@dataclass(slots=True)
class CorroborationResult:
    """Outputs of ``run_person_corroboration`` (zero ledger writes)."""

    config: CorroborationConfig
    proposals: list[CorroborationProposal]
    queue_entries: list[QueueEntry]
    proposed_judgements: pa.Table
    judgements: pa.Table
    review_queue: pa.Table
    summary: dict[str, Any]

    def write_outputs(self, output_dir: Path | str) -> dict[str, str]:
        """Write Parquet and JSON summary artifacts strictly outside ``REPO_ROOT``."""
        out = Path(output_dir).resolve()
        repo_resolved = REPO_ROOT.resolve()
        if out == repo_resolved or repo_resolved in out.parents:
            raise ValueError(
                f"Refusing to write corroboration outputs inside repository root {repo_resolved}: {out}"
            )
        out.mkdir(parents=True, exist_ok=True)
        proposed_path = out / "proposed-judgements.parquet"
        judgements_path = out / "entity-judgements.parquet"
        queue_path = out / "review-queue.parquet"
        summary_path = out / "corroboration-summary.json"

        pq.write_table(self.proposed_judgements, proposed_path, compression="zstd")
        pq.write_table(self.judgements, judgements_path, compression="zstd")
        pq.write_table(self.review_queue, queue_path, compression="zstd")
        summary_path.write_text(
            json.dumps(self.summary, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        return {
            "proposed_judgements": str(proposed_path),
            "entity_judgements": str(judgements_path),
            "review_queue": str(queue_path),
            "summary": str(summary_path),
        }


# --- Name Normalization & Compatibility Helpers ---------------------------------------------------


def _normalize_org_text(text: str | None) -> str:
    if not text:
        return ""
    folded = _ORG_NORM_PUNCT_RE.sub(" ", text.lower()).strip()
    return folded


def _normalize_org_match_key(text: str | None) -> str:
    base = _normalize_org_text(text)
    if not base:
        return ""
    stripped = _ORG_LEGAL_SUFFIX_RE.sub(" ", base)
    collapsed = " ".join(stripped.split())
    return collapsed or base


def parse_person_name(
    raw: str | None,
    *,
    edgar_surname_first: bool = False,
) -> sdp.NormalizedPersonName:
    """Normalize a person name via ``spicy_docs_persons.normalize_person_name``.

    When ``edgar_surname_first=True`` (used for SEC Section 16 Form 4 ``sec_person`` names
    stored in EDGAR ``LAST [JR/III] FIRST [MIDDLE]`` format without commas):
    - Checks ``spicy_docs_persons.non_person_reason`` BEFORE inserting any comma so corporate
      names (e.g. ``ACME CAPITAL LLC``, ``VANGUARD GROUP INC /ADV/``) remain ``is_non_person=True``.
    - Never inverts strings carrying leading titles/honorifics (e.g. ``Dr. James Thomas``) or
      mixed-case 2-token strings whose first token is an unambiguous given name (e.g.
      ``Thomas James``), preventing ``FIRST LAST`` false swaps.
    - Preserves generational suffixes immediately after the surname (e.g. ``PHILLIPS JR CHARLES E``
      -> ``PHILLIPS JR, CHARLES E``; ``Ford III Henry`` -> ``Ford III, Henry``) and compound
      surname particles (``VAN DER``, ``DE LA``, etc.).
    """
    text = (raw or "").strip()
    if not text:
        return sdp.normalize_person_name("")
    if edgar_surname_first:
        cleaned = _EDGAR_SLASH_SUFFIX_RE.sub("", text).strip()
        if sdp.non_person_reason(text) is not None or sdp.non_person_reason(cleaned) is not None:
            return sdp.normalize_person_name(cleaned)
        raw_norm = sdp.normalize_person_name(cleaned)
        if raw_norm.is_non_person:
            return raw_norm
        if "," in cleaned:
            return raw_norm
        parts = cleaned.split()
        if len(parts) < 2:
            return raw_norm
        p0 = parts[0].lower().rstrip(".")
        if raw_norm.detected_titles or p0 in _HONORIFIC_OR_TITLE_TOKENS:
            return raw_norm
        # Guard against false-swapping mixed-case 2-token `FIRST LAST` strings like "Thomas James".
        if len(parts) == 2 and not cleaned.isupper() and p0 in _KNOWN_GIVEN_NAMES:
            return raw_norm
        p1 = parts[1].lower().rstrip(".")
        if len(parts) >= 4 and (p0, p1) in _DOUBLE_PARTICLES:
            sur_end = 3
        elif len(parts) >= 3 and p0 in _SINGLE_PARTICLES:
            sur_end = 2
        else:
            sur_end = 1
        # Include generational suffix attached directly to surname (e.g. `PHILLIPS JR CHARLES E`).
        if (
            sur_end < len(parts) - 1
            and parts[sur_end].lower().rstrip(".") in _EDGAR_GENERATIONAL_SUFFIXES
        ):
            sur_end += 1
        reordered = f"{' '.join(parts[:sur_end])}, {' '.join(parts[sur_end:])}"
        return sdp.normalize_person_name(reordered)
    return sdp.normalize_person_name(text)


def is_valid_corroboration_name(parsed: sdp.NormalizedPersonName) -> bool:
    """Return True iff ``parsed`` has a full non-initial given name AND surname."""
    if parsed.is_non_person or parsed.is_initial_only_given:
        return False
    if not parsed.first or not parsed.last or not parsed.effective_given:
        return False
    if len(parsed.effective_given) < 2 or len(parsed.last) < 2:
        return False
    if len(parsed.tokens) < 2:
        return False
    return True


def surnames_compatible(a: sdp.NormalizedPersonName, b: sdp.NormalizedPersonName) -> bool:
    """Return True iff two parsed person names share an exact or compound-hyphen surname."""
    if not a.last or not b.last:
        return False
    if a.last == b.last:
        return True
    if not a.family_tokens or not b.family_tokens:
        return False
    return (
        a.family_tokens[-1] == b.family_tokens[-1]
        and set(a.family_tokens).issubset(set(b.tokens))
        and set(b.family_tokens).issubset(set(a.tokens))
    )


def _given_names_match(a_given: str, b_given: str) -> tuple[bool, str]:
    """Compare normalized effective given names strictly via ``spicy_docs_persons.given_names_compatible``."""
    if not a_given or not b_given or len(a_given) < 2 or len(b_given) < 2:
        return False, "invalid_given"
    if a_given == b_given:
        return True, "exact_given_surname"
    if sdp.given_names_compatible(
        a_given,
        b_given,
        allow_nicknames=True,
        allow_initial=False,
        allow_prefix=False,
    ):
        return True, "nickname_given_surname"
    return False, "given_mismatch"


def check_name_pair_compatibility(
    a: sdp.NormalizedPersonName,
    b: sdp.NormalizedPersonName,
) -> tuple[bool, str]:
    """Check full pairwise name compatibility (given, surname, middle, suffix, leading initial)."""
    if not is_valid_corroboration_name(a) or not is_valid_corroboration_name(b):
        return False, "invalid_or_initial_only_name"
    if not surnames_compatible(a, b):
        return False, "surname_mismatch"
    given_ok, given_kind = _given_names_match(a.effective_given, b.effective_given)
    if not given_ok:
        return False, given_kind
    # Guard against `A. Michael Smith` vs `B. Michael Smith` where both carry a leading initial.
    if len(a.first) == 1 and len(b.first) == 1 and a.first != b.first:
        return False, "leading_initial_conflict"
    if sdp.middle_names_conflict(a.middle or None, b.middle or None):
        return False, "middle_name_conflict"
    if sdp.suffixes_conflict(a.suffix or None, b.suffix or None):
        return False, "suffix_conflict"
    return True, given_kind


def check_person_signal_conflicts(
    names_a: Sequence[sdp.NormalizedPersonName],
    names_b: Sequence[sdp.NormalizedPersonName],
    birth_year_a: int | None,
    birth_year_b: int | None,
) -> str | None:
    """Return a conflict tag if any non-empty middle, suffix, or birth_year conflicts across labels."""
    if birth_year_a is not None and birth_year_b is not None and abs(birth_year_a - birth_year_b) > 1:
        return "birth_year_conflict"
    middles_a = {n.middle for n in names_a if n.middle}
    middles_b = {n.middle for n in names_b if n.middle}
    for ma in middles_a:
        for mb in middles_b:
            if sdp.middle_names_conflict(ma, mb):
                return "label_middle_name_conflict"
    suffixes_a = {n.suffix for n in names_a if n.suffix}
    suffixes_b = {n.suffix for n in names_b if n.suffix}
    for sa in suffixes_a:
        for sb in suffixes_b:
            if sdp.suffixes_conflict(sa, sb):
                return "label_suffix_conflict"
    return None


# --- Temporal Window Helpers ----------------------------------------------------------------------


def _coerce_date(val: Any) -> date | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    if isinstance(val, str):
        s = val.strip()
        if not s:
            return None
        try:
            return date.fromisoformat(s[:10])
        except ValueError:
            return None
    return None


def _effective_interval(
    valid_from: date | None,
    valid_through: date | None,
    *,
    is_current: bool,
    date_precision: str | None,
    as_of: date,
) -> tuple[date, date] | None:
    """Return a verified ``(start, end)`` date interval, or ``None`` for undated/unknown endpoints."""
    if (date_precision or "").strip().lower() == "unknown":
        return None
    if valid_from is None:
        return None
    if valid_through is not None:
        end = max(valid_from, valid_through)
    elif is_current:
        end = max(valid_from, as_of)
    else:
        end = valid_from
    return (valid_from, end)


def interval_gap_days(
    a_start: date,
    a_end: date,
    b_start: date,
    b_end: date,
) -> int:
    """Return 0 if intervals overlap, else exact positive day gap between closest endpoints."""
    if a_start <= b_end and b_start <= a_end:
        return 0
    if a_end < b_start:
        return (b_start - a_end).days
    return (a_start - b_end).days


def min_interval_set_gap_days(
    intervals_a: Sequence[tuple[date, date]],
    intervals_b: Sequence[tuple[date, date]],
) -> int | None:
    """Minimum day gap between two non-empty sets of verified date intervals, or None if either empty."""
    if not intervals_a or not intervals_b:
        return None
    best: int | None = None
    for a_s, a_e in intervals_a:
        for b_s, b_e in intervals_b:
            g = interval_gap_days(a_s, a_e, b_s, b_e)
            if best is None or g < best:
                best = g
                if best == 0:
                    return 0
    return best


def classify_window_tier(
    gap_days: int | None,
    *,
    tight_gap_years: float = DEFAULT_TIGHT_GAP_YEARS,
    max_temporal_gap_years: float = DEFAULT_MAX_TEMPORAL_GAP_YEARS,
) -> tuple[str, float | None]:
    """Classify a gap in days into a distinct window stratum without conflating undated pairs."""
    if gap_days is None:
        return WINDOW_TIER_UNDATED, None
    gap_years = round(gap_days / 365.25, 2)
    if gap_years <= tight_gap_years:
        return WINDOW_TIER_TIGHT, gap_years
    if gap_years <= max_temporal_gap_years:
        return WINDOW_TIER_BOUNDED, gap_years
    return WINDOW_TIER_EXCEEDED, gap_years


# --- Internal Helpers (DuckDB/PyArrow Loading, Union-Find, Identifiers) ---------------------------


class _UnionFind:
    __slots__ = ("_parent",)

    def __init__(self) -> None:
        self._parent: dict[str, str] = {}

    def find(self, x: str) -> str:
        parent = self._parent
        if x not in parent:
            parent[x] = x
            return x
        root = x
        while parent[root] != root:
            root = parent[root]
        while parent[x] != root:
            nxt = parent[x]
            parent[x] = root
            x = nxt
        return root

    def union(self, a: str, b: str) -> str:
        ra, rb = self.find(a), self.find(b)
        if ra == rb:
            return ra
        if ra > rb:
            ra, rb = rb, ra
        self._parent[rb] = ra
        return ra


# Catches POSIX-Path-collapsed remote URI schemes (e.g. Path("s3://bucket/x") -> "s3:/bucket/x")
# while never colliding with single-character Windows drive letters.
_COLLAPSED_REMOTE_SCHEME_RE = re.compile(r"(?i)^\s*[a-z][a-z0-9+.-]+:/")


def _reject_remote_uri(path: Path | str) -> str:
    raw = connector_io._reject_remote_path(path)
    if _COLLAPSED_REMOTE_SCHEME_RE.match(raw):
        raise ValueError(f"Refusing remote URI path: {raw!r}")
    return raw


def _validate_local_parquet_file(src: Path | str) -> Path:
    """Validate ``src`` is a local, non-symlink regular file (rejecting remote URIs, symlinks, FIFOs, dirs)."""
    raw = _reject_remote_uri(src)
    p = Path(raw)
    if p.is_symlink():
        raise ValueError(f"Refusing symlink Parquet path: {p}")
    flags = os.O_RDONLY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    if hasattr(os, "O_NONBLOCK"):
        flags |= os.O_NONBLOCK
    try:
        fd = os.open(p, flags)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise ValueError(f"Refusing symlink Parquet path: {p}") from exc
        raise
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise ValueError(f"Refusing non-regular Parquet path: {p}")
    finally:
        os.close(fd)
    return p


def _register_source(con: duckdb.DuckDBPyConnection, name: str, src: Path | str | pa.Table) -> str:
    connector_io._validate_sql_identifier(name, label="view_name")
    if isinstance(src, pa.Table):
        con.register(name, src)
        return name
    p = _validate_local_parquet_file(src)
    connector_io.register_parquet_view(
        con,
        name,
        p,
        allow_dir=False,
        require_file=True,
        hive_partitioning=False,
        reject_symlinks=True,
    )
    return name


def _read_table(src: Path | str | pa.Table, columns: Sequence[str] | None = None) -> pa.Table:
    if isinstance(src, pa.Table):
        if columns is None:
            return src
        available = [c for c in columns if c in src.column_names]
        return src.select(available)
    p = _validate_local_parquet_file(src)
    pf = pq.ParquetFile(p)
    if columns is None:
        return pf.read()
    available = [c for c in columns if c in pf.schema_arrow.names]
    return pf.read(columns=available)


def _queue_id(
    category: str,
    left: tuple[str, str],
    right: tuple[str, str] | None,
    method_version: str,
) -> str:
    parts = [category, left[0], left[1], right[0] if right else "", right[1] if right else "", method_version]
    return "rq-" + sha256("|".join(parts).encode("utf-8")).hexdigest()[:16]


def _sha256_str(value: str) -> str:
    return sha256(value.encode("utf-8")).hexdigest()


def _method_version_for(pool_slug: str, window_tier: str) -> str:
    mv = f"person-corrob-{pool_slug}-{window_tier}@v1"
    if not _METHOD_VERSION_RE.fullmatch(mv):
        raise ValueError(f"Generated method_version {mv!r} violates guards.METHOD_VERSION_PATTERN")
    return mv


def _intervals_overlap_optional(
    a_from: date | None,
    a_through: date | None,
    b_from: date | None,
    b_through: date | None,
) -> bool:
    """Return True if two optional validity intervals overlap (NULL means unbounded)."""
    if a_through is not None and b_from is not None and a_through < b_from:
        return False
    if b_through is not None and a_from is not None and b_through < a_from:
        return False
    return True


def _is_excluded_org(org_id: str, org_name: str | None, org_kind: str | None) -> bool:
    if not org_id:
        return True
    if org_kind and org_kind in MEGA_CHAMBER_ORG_KINDS:
        return True
    if _normalize_org_text(org_name) in MEGA_CHAMBER_NORMALIZED_NAMES:
        return True
    return False


@dataclass(slots=True)
class _PersonProfile:
    person_id: str
    canonical_name: str
    birth_year: int | None
    primary_role: str | None
    status: str
    audience: str
    identifiers: dict[str, list[tuple[str, date | None, date | None, str]]] = field(
        default_factory=lambda: defaultdict(list)
    )
    labels: list[str] = field(default_factory=list)
    parsed_names_default: list[sdp.NormalizedPersonName] = field(default_factory=list)
    parsed_names_edgar: list[sdp.NormalizedPersonName] = field(default_factory=list)
    is_judicial: bool = False
    touches_revision_or_rep_hold: bool = False
    touches_quarantine_hold: bool = False


@dataclass(slots=True)
class _EdgeBundle:
    person_id: str
    org_id: str
    pool_slug: str
    # (source_system, source_identifier, relationship_type, valid_from, valid_through, is_current, date_precision, locator)
    edges: list[tuple[str, str, str, date | None, date | None, bool, str | None, str]] = field(
        default_factory=list
    )
    dated_intervals: list[tuple[date, date]] = field(default_factory=list)
    has_undated_only: bool = False
    had_native_dated_edge: bool = False
    date_fallback_sources: list[str] = field(default_factory=list)
    edge_date_fallback_by_idx: dict[int, str] = field(default_factory=dict)


@dataclass(slots=True)
class _PairCandidate:
    pool: PersonOrgPool
    witness_pid: str
    target_pid: str
    org_id: str
    org_name: str | None
    witness_system: str
    witness_id: str
    target_system: str
    target_id: str
    witness_name: str
    target_name: str
    name_match_kind: str
    witness_rels: tuple[str, ...]
    target_rels: tuple[str, ...]
    gap_days: int | None
    gap_years: float | None
    window_tier: str
    witness_locator: str
    target_locator: str
    witness_date_fallback: str | None = None


# --- Core Corroboration Engine --------------------------------------------------------------------


def _load_extra_affiliations(
    affiliations: Sequence[PersonOrgAffiliation] | pa.Table | Path | str,
) -> list[PersonOrgAffiliation]:
    if isinstance(affiliations, (Path, str)):
        p = _validate_local_parquet_file(affiliations)
        tbl = pq.ParquetFile(p).read()
        return _table_to_affiliations(tbl)
    if isinstance(affiliations, pa.Table):
        return _table_to_affiliations(affiliations)
    return list(affiliations)


def _table_to_affiliations(tbl: pa.Table) -> list[PersonOrgAffiliation]:
    out: list[PersonOrgAffiliation] = []
    for row in tbl.to_pylist():
        out.append(
            PersonOrgAffiliation(
                person_id=str(row["person_id"]),
                source_system=str(row["source_system"]),
                source_identifier=str(row["source_identifier"]),
                org_id=str(row["org_id"]),
                relationship_type=str(row["relationship_type"]),
                valid_from=_coerce_date(row.get("valid_from")),
                valid_through=_coerce_date(row.get("valid_through")),
                is_current=bool(row.get("is_current", False)),
                date_precision=str(row.get("date_precision") or "exact_day"),
                evidence_locator=row.get("evidence_locator"),
                canonical_name=row.get("canonical_name"),
                birth_year=int(row["birth_year"]) if row.get("birth_year") is not None else None,
                primary_role=row.get("primary_role"),
                audience=str(row.get("audience") or DEFAULT_AUDIENCE),
            )
        )
    return out


def _table_columns(src: Path | str | pa.Table) -> list[str]:
    if isinstance(src, pa.Table):
        return list(src.column_names)
    p = _validate_local_parquet_file(src)
    return list(pq.ParquetFile(p).schema_arrow.names)


def _coerce_event_id(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, int):
        return val
    if isinstance(val, float):
        if math.isfinite(val) and val.is_integer():
            return int(val)
        return None
    s = str(val).strip()
    if not s:
        return None
    try:
        return int(s)
    except ValueError:
        return None


def _load_verified_witness_hearing_dates(
    con: duckdb.DuckDBPyConnection,
    tables: CatalogTables,
    stats: Counter[str],
) -> dict[str, tuple[date, str]]:
    """Recover verified native hearing dates for undated witness appearances.

    Never fabricates dates and rejects ambiguous multi-date ``witness_key`` mappings fail-closed:
    1. Reads ``ct_meetings`` (e.g. ``source/ct-meetings.parquet``) ONLY when a native date column
       (``meeting_date`` / ``hearing_date`` / ``event_date`` / ``date``) is present and
       ``not_held`` is not true, joining via ``ct_witness_appearances`` (``event_id`` or
       ``occasion = 'meeting:<id>'``). Collects ALL candidate ``(date, provenance)`` entries per
       ``witness_key`` and commits ONLY when ``len(distinct_dates) == 1``.
    2. Optionally reads ``ct_detail`` (e.g. Congressional-Tech archive ``detail.parquet``) ONLY
       for rows with ``document_date IS NOT NULL`` and ``document_date_status == 'accepted'``,
       collecting ALL candidate ``(date, provenance)`` entries across ``package_id``,
       ``witness_keys``, and ``page_url`` and committing ONLY when ``len(distinct_dates) == 1``.
    """
    recovered: dict[str, tuple[date, str]] = {}

    w_cols: set[str] = set()
    wapp_registered = False
    if tables.ct_witness_appearances is not None:
        w_cols = set(_table_columns(tables.ct_witness_appearances))

    def _ensure_wapp_registered() -> None:
        nonlocal wapp_registered
        if not wapp_registered and tables.ct_witness_appearances is not None:
            _register_source(con, "v_ct_wapp", tables.ct_witness_appearances)
            wapp_registered = True

    # Stage 1: ct-meetings.parquet (+ ct-witness-appearances.parquet).
    meeting_dates_by_event: dict[int, date] = {}
    ambiguous_event_ids: set[int] = set()
    stage1_cands: dict[str, set[tuple[date, str]]] = defaultdict(set)
    stage1_ambiguous: set[str] = set()

    if tables.ct_meetings is not None:
        m_cols = set(_table_columns(tables.ct_meetings))
        date_col = next(
            (c for c in ("meeting_date", "hearing_date", "event_date", "date") if c in m_cols),
            None,
        )
        if date_col is None:
            stats["ct_meetings_missing_date_column"] += 1
        else:
            _register_source(con, "v_ct_meetings", tables.ct_meetings)
            quoted_date_col = f'"{date_col}"'
            has_not_held = "not_held" in m_cols
            not_held_sql = "AND COALESCE(not_held, FALSE) = FALSE" if has_not_held else ""
            if "event_id" in m_cols:
                event_candidates: dict[int, set[date]] = defaultdict(set)
                for raw_eid, raw_dt in con.execute(
                    f"""
                    SELECT event_id, {quoted_date_col}
                    FROM v_ct_meetings
                    WHERE event_id IS NOT NULL AND {quoted_date_col} IS NOT NULL {not_held_sql}
                    """
                ).fetchall():
                    eid = _coerce_event_id(raw_eid)
                    d = _coerce_date(raw_dt)
                    if eid is not None and d is not None and 1900 <= d.year <= 2100:
                        event_candidates[eid].add(d)
                for eid, dset in event_candidates.items():
                    if len(dset) == 1:
                        meeting_dates_by_event[eid] = next(iter(dset))
                    elif len(dset) > 1:
                        ambiguous_event_ids.add(eid)
                stats["ct_meetings_verified_dated_events"] = len(meeting_dates_by_event)

            if "witness_key" in m_cols:
                for wk, raw_dt in con.execute(
                    f"""
                    SELECT witness_key, {quoted_date_col}
                    FROM v_ct_meetings
                    WHERE witness_key IS NOT NULL AND {quoted_date_col} IS NOT NULL {not_held_sql}
                    """
                ).fetchall():
                    d = _coerce_date(raw_dt)
                    if d is not None and 1900 <= d.year <= 2100:
                        stage1_cands[str(wk)].add((d, "ct-meetings:witness_key"))

    if (
        tables.ct_witness_appearances is not None
        and "witness_key" in w_cols
        and (meeting_dates_by_event or ambiguous_event_ids)
    ):
        _ensure_wapp_registered()
        eid_expr = "event_id" if "event_id" in w_cols else "NULL AS event_id"
        occ_expr = "occasion" if "occasion" in w_cols else "NULL::VARCHAR AS occasion"
        for wk, raw_eid, occ in con.execute(
            f"SELECT witness_key, {eid_expr}, {occ_expr} FROM v_ct_wapp WHERE witness_key IS NOT NULL"
        ).fetchall():
            wk_s = str(wk)
            resolved_eid = _coerce_event_id(raw_eid)
            if resolved_eid is None and occ is not None:
                m = _MEETING_OCCASION_RE.fullmatch(str(occ).strip())
                if m:
                    resolved_eid = _coerce_event_id(m.group(1))
            if resolved_eid is None:
                continue
            if resolved_eid in ambiguous_event_ids:
                stage1_ambiguous.add(wk_s)
            elif resolved_eid in meeting_dates_by_event:
                stage1_cands[wk_s].add(
                    (meeting_dates_by_event[resolved_eid], f"ct-meetings:event_id={resolved_eid}")
                )

    for wk_s, cands in sorted(stage1_cands.items()):
        if wk_s in stage1_ambiguous:
            continue
        distinct_dates = {d for d, _ in cands}
        if len(distinct_dates) == 1:
            chosen_date, chosen_prov = sorted(cands)[0]
            recovered[wk_s] = (chosen_date, chosen_prov)
        else:
            stage1_ambiguous.add(wk_s)
    if stage1_ambiguous:
        stats["ct_meetings_ambiguous_witness_key_rejected"] = len(stage1_ambiguous)

    # Stage 2 (optional): CT archive detail.parquet (strictly document_date_status == 'accepted').
    if tables.ct_detail is not None:
        d_cols = set(_table_columns(tables.ct_detail))
        if "document_date" in d_cols and "document_date_status" in d_cols:
            _register_source(con, "v_ct_detail", tables.ct_detail)
            stage2_cands: dict[str, set[tuple[date, str]]] = defaultdict(set)
            has_wapp = tables.ct_witness_appearances is not None and "witness_key" in w_cols

            # 2a. package_id -> accepted document_date
            if has_wapp and "package_id" in w_cols and "package_id" in d_cols:
                _ensure_wapp_registered()
                for wk, pkg, raw_dt in con.execute(
                    """
                    SELECT DISTINCT w.witness_key, w.package_id, d.document_date
                    FROM v_ct_wapp w
                    JOIN v_ct_detail d ON d.package_id = w.package_id
                    WHERE w.witness_key IS NOT NULL
                      AND w.package_id IS NOT NULL
                      AND d.document_date IS NOT NULL
                      AND LOWER(COALESCE(d.document_date_status, '')) = 'accepted'
                    """
                ).fetchall():
                    d = _coerce_date(raw_dt)
                    if d is not None and 1900 <= d.year <= 2100:
                        stage2_cands[str(wk)].add((d, f"ct-detail:package_id={pkg}"))

            # 2b. detail.witness_keys array -> accepted document_date
            if "witness_keys" in d_cols:
                for wk, raw_dt in con.execute(
                    """
                    SELECT DISTINCT wk, document_date
                    FROM (
                        SELECT unnest(witness_keys) AS wk, document_date
                        FROM v_ct_detail
                        WHERE witness_keys IS NOT NULL
                          AND len(witness_keys) > 0
                          AND document_date IS NOT NULL
                          AND LOWER(COALESCE(document_date_status, '')) = 'accepted'
                    )
                    WHERE wk IS NOT NULL
                    """
                ).fetchall():
                    d = _coerce_date(raw_dt)
                    if d is not None and 1900 <= d.year <= 2100:
                        stage2_cands[str(wk)].add((d, "ct-detail:witness_keys"))

            # 2c. Senate page URL -> sources -> links -> detail (when supplied with required columns).
            if (
                has_wapp
                and tables.ct_sources is not None
                and tables.ct_links is not None
                and "page_url" in w_cols
                and "link_key" in d_cols
            ):
                s_cols = set(_table_columns(tables.ct_sources))
                l_cols = set(_table_columns(tables.ct_links))
                if {"url", "list_row"}.issubset(s_cols) and {"list_row", "link_key"}.issubset(l_cols):
                    _ensure_wapp_registered()
                    _register_source(con, "v_ct_sources", tables.ct_sources)
                    _register_source(con, "v_ct_links", tables.ct_links)
                    for wk, raw_dt in con.execute(
                        """
                        SELECT DISTINCT w.witness_key, d.document_date
                        FROM v_ct_wapp w
                        JOIN v_ct_sources s ON s.url = w.page_url
                        JOIN v_ct_links l ON l.list_row = s.list_row
                        JOIN v_ct_detail d ON d.link_key = l.link_key
                        WHERE w.witness_key IS NOT NULL
                          AND w.page_url IS NOT NULL
                          AND d.document_date IS NOT NULL
                          AND LOWER(COALESCE(d.document_date_status, '')) = 'accepted'
                        """
                    ).fetchall():
                        d = _coerce_date(raw_dt)
                        if d is not None and 1900 <= d.year <= 2100:
                            stage2_cands[str(wk)].add((d, "ct-detail:page_url"))
                else:
                    stats["ct_detail_sources_or_links_missing_columns"] += 1

            for wk_s, cands in sorted(stage2_cands.items()):
                if wk_s in recovered or wk_s in stage1_ambiguous:
                    continue
                distinct_dates = {d for d, _ in cands}
                if len(distinct_dates) == 1:
                    chosen_date, chosen_prov = sorted(cands)[0]
                    recovered[wk_s] = (chosen_date, chosen_prov)
                else:
                    stats["ct_detail_ambiguous_witness_key_rejected"] += 1

    stats["verified_fallback_witness_dates_indexed"] = len(recovered)
    return recovered


def _empty_judgements_table() -> pa.Table:
    return pa.Table.from_pylist([], schema=ENTITY_JUDGEMENTS_SCHEMA)


def _empty_queue_table() -> pa.Table:
    return pa.Table.from_pylist([], schema=REVIEW_QUEUE_SCHEMA)


def _proposals_to_judgements_table(
    proposals: Sequence[CorroborationProposal],
    config: CorroborationConfig,
) -> pa.Table:
    if not proposals:
        return _empty_judgements_table()
    rows = [
        {
            "judgement_id": p.judgement_id,
            "entity_kind": "person",
            "left_source_system": p.left_source_system,
            "left_source_identifier": p.left_source_identifier,
            "right_source_system": p.right_source_system,
            "right_source_identifier": p.right_source_identifier,
            "judgement": "positive",
            "evidence_grade": config.evidence_grade,
            "method_version": p.method_version,
            "actor": config.actor,
            "created_at": config.created_at,
            "retracted_at": None,
            "rationale": p.rationale_json,
            "audience": DEFAULT_AUDIENCE,
        }
        for p in proposals
    ]
    return pa.Table.from_pylist(rows, schema=ENTITY_JUDGEMENTS_SCHEMA)


def _queue_entries_to_table(entries: Sequence[QueueEntry]) -> pa.Table:
    if not entries:
        return _empty_queue_table()
    # Deduplicate deterministically by queue_id
    dedup: dict[str, QueueEntry] = {}
    for e in entries:
        dedup.setdefault(e.queue_id, e)
    rows = [
        {
            "queue_id": e.queue_id,
            "category": e.category,
            "reason": e.reason,
            "entity_kind": "person",
            "left_source_system": e.left_source_system,
            "left_source_identifier": e.left_source_identifier,
            "right_source_system": e.right_source_system,
            "right_source_identifier": e.right_source_identifier,
            "proposed": e.proposed,
            "evidence_grade": e.evidence_grade,
            "method_version": e.method_version,
            "locator": e.locator,
            "detail": e.detail,
            "source_sha256": e.source_sha256,
            "disposition": e.disposition,
            "ruling": e.ruling,
        }
        for _, e in sorted(dedup.items())
    ]
    return pa.Table.from_pylist(rows, schema=REVIEW_QUEUE_SCHEMA)


def run_person_corroboration(
    catalog: CatalogTables | Path | str,
    config: CorroborationConfig | None = None,
) -> CorroborationResult:
    """Run the read-only Org+Time witness & public-person unification engine.

    Never reads/writes ``ledger/``, never issues entity IDs, defaults to
    ``audience="internal_evidence_only"`` and ``emit_mode="review_queue"``.
    """
    cfg = config or CorroborationConfig()
    tables = CatalogTables.from_dir(catalog) if isinstance(catalog, (Path, str)) else catalog

    revision_holds = frozenset(guards.WITNESS_REVISION_HOLDS)
    representation_holds = frozenset(guards.REPRESENTATION_HOLDS)
    all_witness_key_holds = revision_holds | representation_holds
    catchall_mentions = frozenset(guards.EXCLUDED_CONGRESS_CATCHALL_MENTIONS.keys())
    once_per_entity_person = frozenset(
        s for s in guards.once_per_entity_systems() if s in guards.PERSON_SYSTEMS
    )
    time_scoped = frozenset(guards.TIME_SCOPED_SYSTEMS)

    all_target_pools: tuple[PersonOrgPool, ...] = (*cfg.target_pools, *cfg.extra_pools)
    pool_slugs_seen: set[str] = set()
    for pool in (cfg.source_pool, *all_target_pools):
        if pool.pool_slug in pool_slugs_seen:
            raise ValueError(f"Duplicate pool_slug {pool.pool_slug!r}")
        pool_slugs_seen.add(pool.pool_slug)

    stats: Counter[str] = Counter()
    con = duckdb.connect()

    try:
        # 1. Canonical entity resolution map (1-hop redirects + entity_resolution).
        person_current: dict[str, str] = {}
        org_current: dict[str, str] = {}
        retired_entities: set[str] = set()

        if tables.entity_resolution is not None:
            _register_source(con, "v_er", tables.entity_resolution)
            for eid, kind, status, res_status, curr_id in con.execute(
                """
                SELECT entity_id, entity_kind, status, resolution_status, current_entity_id
                FROM v_er
                WHERE entity_kind = 'person' OR (entity_kind = 'organization' AND current_entity_id <> entity_id)
                   OR status IN ('split', 'withdrawn', 'rekinded')
                """
            ).fetchall():
                if status in INACTIVE_ENTITY_STATUSES or res_status in ("split", "withdrawn"):
                    retired_entities.add(eid)
                if curr_id:
                    if kind == "person":
                        person_current[eid] = curr_id
                    elif kind == "organization":
                        org_current[eid] = curr_id
        if tables.entity_redirects is not None:
            _register_source(con, "v_redir", tables.entity_redirects)
            for sup_id, kind, curr_id in con.execute(
                "SELECT superseded_id, entity_kind, current_id FROM v_redir"
            ).fetchall():
                if kind == "person" and sup_id not in person_current:
                    person_current[sup_id] = curr_id
                elif kind == "organization" and sup_id not in org_current:
                    org_current[sup_id] = curr_id

        def _canon_person(pid: str | None) -> str | None:
            if not pid:
                return None
            c = person_current.get(pid, pid)
            return None if c in retired_entities else c

        def _canon_org(oid: str | None) -> str | None:
            if not oid:
                return None
            c = org_current.get(oid, oid)
            return None if c in retired_entities else c

        # 2. Load open identity-review-quarantine holds from review_queue.
        quarantined_keys: set[tuple[str, str]] = set()
        if tables.review_queue is not None:
            _register_source(con, "v_rq", tables.review_queue)
            for ls, li, rs, ri in con.execute(
                """
                SELECT left_source_system, left_source_identifier,
                       right_source_system, right_source_identifier
                FROM v_rq
                WHERE category = 'identity-review-quarantine'
                  AND (COALESCE(disposition, '') <> 'closed'
                       OR COALESCE(ruling, '') <> 'owner-witness-v2-ratified-minted')
                """
            ).fetchall():
                if ls and li:
                    quarantined_keys.add((str(ls), str(li)))
                if rs and ri:
                    quarantined_keys.add((str(rs), str(ri)))
        stats["open_quarantine_keys"] = len(quarantined_keys)

        # 3. Load person profiles (people.parquet).
        _register_source(con, "v_people", tables.people)
        profiles: dict[str, _PersonProfile] = {}
        for pid, cname, byear, prole, status, aud in con.execute(
            """
            SELECT person_id, canonical_name, birth_year, primary_role, status, audience
            FROM v_people
            """
        ).fetchall():
            cpid = _canon_person(pid)
            if not cpid or status in INACTIVE_ENTITY_STATUSES:
                continue
            if cpid not in profiles or pid == cpid:
                prof = _PersonProfile(
                    person_id=cpid,
                    canonical_name=str(cname or ""),
                    birth_year=int(byear) if byear is not None else None,
                    primary_role=str(prole) if prole else None,
                    status=str(status or "active"),
                    audience=str(aud or DEFAULT_AUDIENCE),
                )
                if prof.primary_role in JUDICIAL_PRIMARY_ROLES:
                    prof.is_judicial = True
                profiles[cpid] = prof
        stats["catalog_active_people"] = len(profiles)

        # 4. Load person identifiers (entity-identifiers.parquet): full 135,331 witness keys + all person systems.
        _register_source(con, "v_ids", tables.entity_identifiers)
        ident_to_person: dict[tuple[str, str], str] = {}
        witness_key_count = 0
        witness_people_set: set[str] = set()
        for sys_name, ident, pid, vf, vt, aud in con.execute(
            """
            SELECT source_system, source_identifier, person_id, valid_from, valid_through, audience
            FROM v_ids
            WHERE entity_kind = 'person' AND person_id IS NOT NULL
            """
        ).fetchall():
            cpid = _canon_person(pid)
            if not cpid:
                continue
            sys_s = str(sys_name)
            id_s = str(ident)
            ident_to_person[(sys_s, id_s)] = cpid
            if sys_s == "ct_witness_appearance":
                witness_key_count += 1
                witness_people_set.add(cpid)
            prof = profiles.get(cpid)
            if prof is None:
                continue
            prof.identifiers[sys_s].append((id_s, _coerce_date(vf), _coerce_date(vt), str(aud or DEFAULT_AUDIENCE)))
            if sys_s in JUDICIAL_SYSTEMS:
                prof.is_judicial = True
            if sys_s == "ct_witness_appearance" and id_s in all_witness_key_holds:
                prof.touches_revision_or_rep_hold = True
            if (sys_s, id_s) in quarantined_keys:
                prof.touches_quarantine_hold = True
        stats["witness_appearance_keys_indexed"] = witness_key_count
        stats["witness_people_indexed"] = len(witness_people_set)

        # 5. Load non-matching_alias person labels (entity-labels.parquet).
        _register_source(con, "v_labels", tables.entity_labels)
        for eid, lkind, lbl in con.execute(
            """
            SELECT entity_id, label_kind, label
            FROM v_labels
            WHERE entity_kind = 'person' AND LOWER(COALESCE(label_kind, '')) <> 'matching_alias'
              AND label IS NOT NULL AND TRIM(label) <> ''
            """
        ).fetchall():
            cpid = _canon_person(eid)
            if cpid and cpid in profiles:
                s_lbl = str(lbl).strip()
                if s_lbl and s_lbl not in profiles[cpid].labels:
                    profiles[cpid].labels.append(s_lbl)

        # 6. Load existing entity-judgements (via PyArrow to avoid DuckDB tz/pytz dependency).
        j_tbl = _read_table(
            tables.entity_judgements,
            columns=[
                "entity_kind",
                "left_source_system",
                "left_source_identifier",
                "right_source_system",
                "right_source_identifier",
                "judgement",
                "retracted_at",
            ],
        )
        existing_pos_uf = _UnionFind()
        existing_neg_key_pairs: set[tuple[tuple[str, str], tuple[str, str]]] = set()
        existing_neg_person_pairs: set[tuple[str, str]] = set()
        existing_pos_key_pairs: set[tuple[tuple[str, str], tuple[str, str]]] = set()

        for row in j_tbl.to_pylist():
            if row.get("entity_kind") != "person" or row.get("retracted_at") is not None:
                continue
            ls = str(row["left_source_system"])
            li = str(row["left_source_identifier"])
            rs = str(row["right_source_system"])
            ri = str(row["right_source_identifier"])
            pair_sorted = tuple(sorted(((ls, li), (rs, ri))))
            verdict = str(row["judgement"])
            lp = ident_to_person.get((ls, li))
            rp = ident_to_person.get((rs, ri))
            if verdict == "positive":
                existing_pos_key_pairs.add(pair_sorted)
                if lp and rp:
                    existing_pos_uf.union(lp, rp)
            elif verdict == "negative":
                existing_neg_key_pairs.add(pair_sorted)
                if lp and rp:
                    a_p, b_p = sorted((lp, rp))
                    existing_neg_person_pairs.add((a_p, b_p))
        stats["existing_active_negative_person_judgements"] = len(existing_neg_key_pairs)

        # 7. Load organization metadata (only orgs referenced in projected relationships or organizations).
        org_info: dict[str, tuple[str | None, str | None]] = {}
        needed_rel_types = set(cfg.source_pool.relationship_types)
        for tp in all_target_pools:
            needed_rel_types.update(tp.relationship_types)
        rel_types_sql = ", ".join("'" + r.replace("'", "''") + "'" for r in sorted(needed_rel_types))

        _register_source(con, "v_proj", tables.projected_relationships)

        # Build locator lookup from linked/entity-relationships when available.
        rel_locator_map: dict[str, str] = {}
        extra_unprojected_rows: list[tuple[Any, ...]] = []

        if cfg.include_entity_relationships and tables.entity_relationships is not None:
            _register_source(con, "v_raw_rels", tables.entity_relationships)
            for rkey, eloc in con.execute(
                f"""
                SELECT relationship_key, MIN(evidence_locator)
                FROM v_raw_rels
                WHERE subject_kind = 'person' AND object_kind = 'organization'
                  AND relationship_type IN ({rel_types_sql})
                  AND evidence_locator IS NOT NULL
                GROUP BY relationship_key
                """
            ).fetchall():
                if rkey and eloc:
                    rel_locator_map[str(rkey)] = str(eloc)

            # Capture any unprojected person->org edges (e.g. internal_evidence_only sec_person or raw affiliations)
            # whose subject and object identifiers resolve through entity_identifiers.
            extra_unprojected_rows = con.execute(
                f"""
                WITH proj_keys AS (
                    SELECT DISTINCT relationship_key FROM v_proj
                    WHERE subject_kind = 'person' AND object_kind = 'organization'
                      AND relationship_type IN ({rel_types_sql})
                ),
                org_idx AS (
                    SELECT source_system, source_identifier, org_id
                    FROM v_ids
                    WHERE entity_kind = 'organization' AND org_id IS NOT NULL
                )
                SELECT r.relationship_key, r.relationship_type,
                       r.subject_system, r.subject_identifier,
                       r.object_system, r.object_identifier,
                       oi.org_id AS resolved_org_id,
                       r.valid_from, r.valid_through,
                       r.validity_basis, r.evidence_locator
                FROM v_raw_rels r
                LEFT JOIN proj_keys pk ON pk.relationship_key = r.relationship_key
                JOIN org_idx oi
                  ON oi.source_system = r.object_system AND oi.source_identifier = r.object_identifier
                WHERE pk.relationship_key IS NULL
                  AND r.subject_kind = 'person' AND r.object_kind = 'organization'
                  AND r.relationship_type IN ({rel_types_sql})
                """
            ).fetchall()

        # Fetch projected person->org edges for all configured pools.
        proj_rows = con.execute(
            f"""
            SELECT relationship_key, relationship_type,
                   subject_system, subject_identifier, subject_entity_id,
                   object_system, object_identifier, object_entity_id,
                   valid_from, valid_through, is_current, date_precision, conflict
            FROM v_proj
            WHERE subject_kind = 'person' AND object_kind = 'organization'
              AND relationship_type IN ({rel_types_sql})
              AND subject_entity_id IS NOT NULL AND object_entity_id IS NOT NULL
            """
        ).fetchall()

        referenced_orgs: set[str] = set()
        for r in proj_rows:
            coid = _canon_org(r[7])
            if coid:
                referenced_orgs.add(coid)
        for r in extra_unprojected_rows:
            coid = _canon_org(r[6])
            if coid:
                referenced_orgs.add(coid)
        # Also include orgs from pluggable extra_pools.
        extra_pool_affs: dict[str, list[PersonOrgAffiliation]] = {}
        for tp in all_target_pools:
            if tp.affiliations is not None:
                affs = _load_extra_affiliations(tp.affiliations)
                extra_pool_affs[tp.pool_slug] = affs
                for a in affs:
                    coid = _canon_org(a.org_id)
                    if coid:
                        referenced_orgs.add(coid)

        if tables.organizations is not None and referenced_orgs:
            _register_source(con, "v_orgs", tables.organizations)
            ref_tbl = pa.table({"org_id": pa.array(sorted(referenced_orgs), type=pa.string())})
            con.register("v_ref_orgs", ref_tbl)
            for oid, oname, okind, ostatus in con.execute(
                """
                SELECT o.org_id, o.canonical_name, o.org_kind, o.status
                FROM v_orgs o
                JOIN v_ref_orgs r ON r.org_id = o.org_id
                """
            ).fetchall():
                if ostatus in INACTIVE_ENTITY_STATUSES:
                    retired_entities.add(oid)
                org_info[str(oid)] = (str(oname) if oname else None, str(okind) if okind else None)

        # 7b. Load verified native witness hearing dates from ct-meetings.parquet (and optional ct_detail).
        recovered_witness_dates = _load_verified_witness_hearing_dates(con, tables, stats)

        # 8. Populate source (witness) and target pool edge bundles keyed by (org_id, person_id).
        witness_bundles: dict[tuple[str, str], _EdgeBundle] = {}
        target_bundles: dict[str, dict[tuple[str, str], _EdgeBundle]] = {
            tp.pool_slug: {} for tp in all_target_pools
        }

        def _ensure_profile_for_external(aff: PersonOrgAffiliation) -> str | None:
            cpid = _canon_person(aff.person_id)
            if not cpid:
                return None
            if cpid not in profiles:
                prof = _PersonProfile(
                    person_id=cpid,
                    canonical_name=str(aff.canonical_name or ""),
                    birth_year=aff.birth_year,
                    primary_role=aff.primary_role,
                    status="active",
                    audience=aff.audience,
                )
                if prof.primary_role in JUDICIAL_PRIMARY_ROLES or aff.source_system in JUDICIAL_SYSTEMS:
                    prof.is_judicial = True
                profiles[cpid] = prof
            prof = profiles[cpid]
            if aff.canonical_name and not prof.canonical_name:
                prof.canonical_name = aff.canonical_name
            if not any(
                v == aff.source_identifier for v, _, _, _ in prof.identifiers.get(aff.source_system, ())
            ):
                prof.identifiers[aff.source_system].append(
                    (aff.source_identifier, aff.valid_from, aff.valid_through, aff.audience)
                )
            ident_to_person.setdefault((aff.source_system, aff.source_identifier), cpid)
            return cpid

        def _pool_accepts(
            pool: PersonOrgPool,
            subj_sys: str,
            rel_type: str,
            org_kind: str | None,
            *,
            is_witness_pool: bool,
        ) -> bool:
            if rel_type not in pool.relationship_types:
                return False
            if rel_type in pool.excluded_relationship_types:
                return False
            if pool.source_systems is not None:
                if subj_sys not in pool.source_systems:
                    return False
            elif not is_witness_pool and subj_sys in (cfg.source_pool.source_systems or ()):
                # Catch-all relationship pools (like irs990_part7 or seed-v73 pools) exclude witness self-edges.
                return False
            if org_kind and org_kind in pool.excluded_org_kinds:
                return False
            return True

        def _ingest_edge(
            *,
            subj_sys: str,
            subj_id: str,
            subj_pid: str,
            obj_sys: str,
            obj_id: str,
            org_id: str,
            rel_type: str,
            valid_from: date | None,
            valid_through: date | None,
            is_current: bool,
            date_precision: str | None,
            locator: str,
            conflict: bool,
        ) -> None:
            if conflict:
                stats["skipped_conflicted_edges"] += 1
                return
            if obj_sys == "org_mention" and obj_id in catchall_mentions:
                stats["skipped_catchall_org_mentions"] += 1
                return
            cpid = _canon_person(subj_pid)
            coid = _canon_org(org_id)
            if not cpid or not coid or cpid not in profiles:
                return
            oname, okind = org_info.get(coid, (None, None))
            if _is_excluded_org(coid, oname, okind):
                stats["skipped_mega_chamber_edges"] += 1
                return

            # Source (witness) pool ingestion
            if _pool_accepts(cfg.source_pool, subj_sys, rel_type, okind, is_witness_pool=True):
                if subj_id in all_witness_key_holds:
                    stats["excluded_witness_revision_or_rep_hold_edges"] += 1
                    return
                if (subj_sys, subj_id) in quarantined_keys:
                    stats["excluded_quarantined_witness_edges"] += 1
                    return
                prof = profiles[cpid]
                if cfg.exclude_people_touching_holds and (
                    prof.touches_revision_or_rep_hold or prof.touches_quarantine_hold
                ):
                    stats["excluded_witness_person_touching_hold"] += 1
                    return
                bkey = (coid, cpid)
                bundle = witness_bundles.get(bkey)
                if bundle is None:
                    bundle = _EdgeBundle(person_id=cpid, org_id=coid, pool_slug=cfg.source_pool.pool_slug)
                    witness_bundles[bkey] = bundle
                iv = _effective_interval(
                    valid_from,
                    valid_through,
                    is_current=is_current,
                    date_precision=date_precision,
                    as_of=cfg.as_of,
                )
                eff_vf = valid_from
                eff_vt = valid_through
                eff_dp = date_precision
                edge_fb_prov: str | None = None
                if iv is not None:
                    bundle.had_native_dated_edge = True
                    bundle.dated_intervals.append(iv)
                elif subj_sys == "ct_witness_appearance" and subj_id in recovered_witness_dates:
                    rec_date, rec_prov = recovered_witness_dates[subj_id]
                    eff_vf = rec_date
                    eff_vt = rec_date
                    eff_dp = "exact_day"
                    edge_fb_prov = rec_prov
                    bundle.dated_intervals.append((rec_date, rec_date))
                    if rec_prov not in bundle.date_fallback_sources:
                        bundle.date_fallback_sources.append(rec_prov)
                    stats["recovered_witness_edges_dated"] += 1
                    if rec_prov.startswith("ct-meetings:"):
                        stats["recovered_witness_edges_from_ct_meetings"] += 1
                    elif rec_prov.startswith("ct-detail:"):
                        stats["recovered_witness_edges_from_ct_detail"] += 1
                edge_idx = len(bundle.edges)
                bundle.edges.append(
                    (subj_sys, subj_id, rel_type, eff_vf, eff_vt, is_current, eff_dp, locator)
                )
                if edge_fb_prov is not None:
                    bundle.edge_date_fallback_by_idx[edge_idx] = edge_fb_prov
                return

            # Target pools ingestion
            for tp in all_target_pools:
                if tp.affiliations is not None:
                    continue
                if not _pool_accepts(tp, subj_sys, rel_type, okind, is_witness_pool=False):
                    continue
                if (subj_sys, subj_id) in quarantined_keys:
                    stats["excluded_quarantined_target_edges"] += 1
                    continue
                prof = profiles[cpid]
                if cfg.exclude_people_touching_holds and (
                    prof.touches_revision_or_rep_hold or prof.touches_quarantine_hold
                ):
                    stats["excluded_target_person_touching_hold"] += 1
                    continue
                if (tp.judicial_disallowed or rel_type in JUDICIAL_DISALLOWED_RELATIONSHIPS) and prof.is_judicial:
                    stats["excluded_judicial_security_act"] += 1
                    continue
                bkey = (coid, cpid)
                tb_map = target_bundles[tp.pool_slug]
                bundle = tb_map.get(bkey)
                if bundle is None:
                    bundle = _EdgeBundle(person_id=cpid, org_id=coid, pool_slug=tp.pool_slug)
                    tb_map[bkey] = bundle
                bundle.edges.append(
                    (subj_sys, subj_id, rel_type, valid_from, valid_through, is_current, date_precision, locator)
                )
                iv = _effective_interval(
                    valid_from,
                    valid_through,
                    is_current=is_current,
                    date_precision=date_precision,
                    as_of=cfg.as_of,
                )
                if iv is not None:
                    bundle.dated_intervals.append(iv)

        for r in proj_rows:
            rkey, rtype, ssys, sid, spid, osys, oid_val, oent, vf, vt, curr, dp, confl = r
            locator = rel_locator_map.get(str(rkey), f"projected:{rkey}")
            _ingest_edge(
                subj_sys=str(ssys),
                subj_id=str(sid),
                subj_pid=str(spid),
                obj_sys=str(osys),
                obj_id=str(oid_val),
                org_id=str(oent),
                rel_type=str(rtype),
                valid_from=_coerce_date(vf),
                valid_through=_coerce_date(vt),
                is_current=bool(curr),
                date_precision=str(dp) if dp is not None else None,
                locator=locator,
                conflict=bool(confl),
            )

        for r in extra_unprojected_rows:
            rkey, rtype, ssys, sid, osys, oid_val, resolved_org_id, vf, vt, vbasis, eloc = r
            spid = ident_to_person.get((str(ssys), str(sid)))
            if not spid:
                continue
            vbasis_norm = str(vbasis or "").strip().lower()
            dp = "unknown" if vbasis_norm == "unknown" else "exact_day"
            locator = str(eloc) if eloc else f"entity-relationships:{rkey}"
            _ingest_edge(
                subj_sys=str(ssys),
                subj_id=str(sid),
                subj_pid=spid,
                obj_sys=str(osys),
                obj_id=str(oid_val),
                org_id=str(resolved_org_id),
                rel_type=str(rtype),
                valid_from=_coerce_date(vf),
                valid_through=_coerce_date(vt),
                is_current=(vt is None and vbasis_norm == "stated"),
                date_precision=dp,
                locator=locator,
                conflict=False,
            )

        # Ingest pluggable external affiliation pools (`extra_pools` with `affiliations != None`).
        for tp in all_target_pools:
            if tp.pool_slug not in extra_pool_affs:
                continue
            tb_map = target_bundles[tp.pool_slug]
            for aff in extra_pool_affs[tp.pool_slug]:
                cpid = _ensure_profile_for_external(aff)
                coid = _canon_org(aff.org_id)
                if not cpid or not coid:
                    continue
                oname, okind = org_info.get(coid, (None, None))
                if _is_excluded_org(coid, oname, okind):
                    stats["skipped_mega_chamber_edges"] += 1
                    continue
                if not _pool_accepts(tp, aff.source_system, aff.relationship_type, okind, is_witness_pool=False):
                    continue
                if aff.source_system == "ct_witness_appearance" and aff.source_identifier in all_witness_key_holds:
                    stats["excluded_witness_revision_or_rep_hold_edges"] += 1
                    continue
                if (aff.source_system, aff.source_identifier) in quarantined_keys:
                    stats["excluded_quarantined_target_edges"] += 1
                    continue
                prof = profiles[cpid]
                if cfg.exclude_people_touching_holds and (
                    prof.touches_revision_or_rep_hold or prof.touches_quarantine_hold
                ):
                    stats["excluded_target_person_touching_hold"] += 1
                    continue
                if (
                    tp.judicial_disallowed or aff.relationship_type in JUDICIAL_DISALLOWED_RELATIONSHIPS
                ) and prof.is_judicial:
                    stats["excluded_judicial_security_act"] += 1
                    continue
                bkey = (coid, cpid)
                bundle = tb_map.get(bkey)
                if bundle is None:
                    bundle = _EdgeBundle(person_id=cpid, org_id=coid, pool_slug=tp.pool_slug)
                    tb_map[bkey] = bundle
                loc = aff.evidence_locator or f"pool:{tp.pool_slug}:{aff.source_system}:{aff.source_identifier}@{coid}"
                bundle.edges.append(
                    (
                        aff.source_system,
                        aff.source_identifier,
                        aff.relationship_type,
                        aff.valid_from,
                        aff.valid_through,
                        aff.is_current,
                        aff.date_precision,
                        loc,
                    )
                )
                iv = _effective_interval(
                    aff.valid_from,
                    aff.valid_through,
                    is_current=aff.is_current,
                    date_precision=aff.date_precision,
                    as_of=cfg.as_of,
                )
                if iv is not None:
                    bundle.dated_intervals.append(iv)

        # Finalize dated/undated markers and group bundles by org_id.
        witness_by_org: dict[str, list[_EdgeBundle]] = defaultdict(list)
        for bundle in witness_bundles.values():
            bundle.has_undated_only = len(bundle.dated_intervals) == 0
            witness_by_org[bundle.org_id].append(bundle)

        target_by_pool_org: dict[str, dict[str, list[_EdgeBundle]]] = {}
        for pool_slug, tb_map in target_bundles.items():
            by_org: dict[str, list[_EdgeBundle]] = defaultdict(list)
            for bundle in tb_map.values():
                bundle.has_undated_only = len(bundle.dated_intervals) == 0
                by_org[bundle.org_id].append(bundle)
            target_by_pool_org[pool_slug] = by_org

        stats["witness_org_bundles"] = len(witness_bundles)
        stats["witness_distinct_orgs"] = len(witness_by_org)

        def _profile_uses_edgar_surname_first(prof: _PersonProfile) -> bool:
            """Return True iff ``prof`` is purely an EDGAR ``sec_person`` profile with no non-SEC systems."""
            if not prof.identifiers.get("sec_person"):
                return False
            if any(sys_k != "sec_person" for sys_k in prof.identifiers):
                return False
            return prof.primary_role in (None, "sec_insider")

        # Lazily parse names ONLY for people who participate in a shared org!
        def _parsed_names(prof: _PersonProfile, *, edgar: bool) -> list[sdp.NormalizedPersonName]:
            use_edgar = bool(edgar and _profile_uses_edgar_surname_first(prof))
            cache = prof.parsed_names_edgar if use_edgar else prof.parsed_names_default
            if cache:
                return cache
            raw_list = [prof.canonical_name] + [lbl for lbl in prof.labels if lbl != prof.canonical_name]
            seen_keys: set[tuple[str, str, str, str]] = set()
            for raw in raw_list:
                if not raw:
                    continue
                p = parse_person_name(raw, edgar_surname_first=use_edgar)
                sig = (p.first, p.middle, p.last, p.suffix)
                if sig not in seen_keys:
                    seen_keys.add(sig)
                    cache.append(p)
            return cache

        def _best_edge_for_bundle(
            bundle: _EdgeBundle,
            other_intervals: Sequence[tuple[date, date]],
        ) -> tuple[str, str, str, str | None]:
            """Deterministically select the best (source_system, source_identifier, locator, date_fallback)."""
            ranked: list[tuple[int, int, int, str, str, str, str, int]] = []
            for idx, (ssys, sid, _rtype, vf, vt, curr, dp, loc) in enumerate(bundle.edges):
                iv = _effective_interval(vf, vt, is_current=curr, date_precision=dp, as_of=cfg.as_of)
                if iv is not None and other_intervals:
                    g = min(interval_gap_days(iv[0], iv[1], os, oe) for os, oe in other_intervals)
                    is_dated_rank = 0
                elif iv is not None:
                    g = 0
                    is_dated_rank = 0
                else:
                    g = 10**9
                    is_dated_rank = 1
                is_fallback_rank = 1 if idx in bundle.edge_date_fallback_by_idx else 0
                vf_str = vf.isoformat() if vf is not None else "9999-12-31"
                ranked.append((is_dated_rank, g, is_fallback_rank, vf_str, ssys, sid, loc, idx))
            ranked.sort()
            _, _, _, _, ssys, sid, loc, win_idx = ranked[0]
            return ssys, sid, loc, bundle.edge_date_fallback_by_idx.get(win_idx)

        # 9. Candidate generation (Gates 1-5) + MHER Intra-Org Homonym Tracking (Gate 6).
        queue_entries: list[QueueEntry] = []
        raw_dated_candidates: list[_PairCandidate] = []
        undated_counts_by_pool: Counter[str] = Counter()

        for tp in all_target_pools:
            by_org = target_by_pool_org[tp.pool_slug]
            shared_orgs = sorted(set(witness_by_org.keys()) & set(by_org.keys()))
            for org_id in shared_orgs:
                w_bundles = witness_by_org[org_id]
                t_bundles = by_org[org_id]
                org_name, _ = org_info.get(org_id, (None, None))

                # Index witnesses in this org by surname (canonical + alias labels).
                w_by_surname: dict[str, list[tuple[_EdgeBundle, sdp.NormalizedPersonName, bool]]] = defaultdict(list)
                for wb in w_bundles:
                    wprof = profiles[wb.person_id]
                    pnames = _parsed_names(wprof, edgar=cfg.source_pool.edgar_surname_first)
                    for idx_n, pn in enumerate(pnames):
                        if not is_valid_corroboration_name(pn):
                            if idx_n == 0:
                                stats["rejected_invalid_witness_name"] += 1
                            continue
                        w_by_surname[pn.last].append((wb, pn, idx_n > 0))
                        # Also index terminal family token for compound surnames.
                        if pn.family_tokens and pn.family_tokens[-1] != pn.last:
                            w_by_surname[pn.family_tokens[-1]].append((wb, pn, idx_n > 0))

                # Match each target bundle at this org against witnesses with matching surname.
                org_pool_matches: list[_PairCandidate] = []
                # Track all name-compatible people at this org (for MHER homonym detection, even across undated peers).
                w_compatible_targets_at_org: dict[str, set[str]] = defaultdict(set)
                t_compatible_witnesses_at_org: dict[str, set[str]] = defaultdict(set)
                # Track same-pool peers with compatible names at this org (e.g. 2 distinct witnesses with same name).
                for tb in t_bundles:
                    tprof = profiles[tb.person_id]
                    tpnames = _parsed_names(tprof, edgar=tp.edgar_surname_first)
                    valid_tpnames = [(idx_n, pn) for idx_n, pn in enumerate(tpnames) if is_valid_corroboration_name(pn)]
                    if not valid_tpnames:
                        stats["rejected_invalid_target_name"] += 1
                        continue

                    seen_w_for_t: dict[str, tuple[str, sdp.NormalizedPersonName, sdp.NormalizedPersonName]] = {}
                    for idx_tn, tpn in valid_tpnames:
                        cand_keys = {tpn.last}
                        if tpn.family_tokens:
                            cand_keys.add(tpn.family_tokens[-1])
                        for sk in cand_keys:
                            for wb, wpn, w_is_alias in w_by_surname.get(sk, ()):
                                if wb.person_id == tb.person_id:
                                    stats["skipped_already_same_person"] += 1
                                    continue
                                ok, match_kind = check_name_pair_compatibility(wpn, tpn)
                                if not ok:
                                    stats[f"rejected_name_{match_kind}"] += 1
                                    continue
                                if w_is_alias or idx_tn > 0:
                                    match_kind = "alias_label_match"
                                prev = seen_w_for_t.get(wb.person_id)
                                if prev is None or (
                                    prev[0] != "exact_given_surname" and match_kind == "exact_given_surname"
                                ):
                                    seen_w_for_t[wb.person_id] = (match_kind, wpn, tpn)

                    for w_pid, (match_kind, _wpn, _tpn) in seen_w_for_t.items():
                        wb = witness_bundles[(org_id, w_pid)]
                        wprof = profiles[w_pid]

                        # Already joined in existing active positive judgements -> skip cleanly.
                        if existing_pos_uf.find(w_pid) == existing_pos_uf.find(tb.person_id):
                            stats["skipped_already_positive_component"] += 1
                            continue

                        # Judicial security guard on witness side too (in case witness is a judge targeting nonprofit).
                        if (
                            tp.judicial_disallowed
                            or any(e[2] in JUDICIAL_DISALLOWED_RELATIONSHIPS for e in tb.edges)
                        ) and (wprof.is_judicial or tprof.is_judicial):
                            stats["excluded_judicial_security_act"] += 1
                            continue

                        # Cross-label middle-name, generational-suffix, and birth-year conflict guard.
                        w_all_names = _parsed_names(wprof, edgar=cfg.source_pool.edgar_surname_first)
                        t_all_names = _parsed_names(tprof, edgar=tp.edgar_surname_first)
                        sig_conflict = check_person_signal_conflicts(
                            w_all_names, t_all_names, wprof.birth_year, tprof.birth_year
                        )
                        if sig_conflict is not None:
                            stats[f"rejected_{sig_conflict}"] += 1
                            continue

                        # Select representative keys & evidence locators.
                        w_sys, w_id, w_loc, w_date_fb = _best_edge_for_bundle(wb, tb.dated_intervals)
                        t_sys, t_id, t_loc, _ = _best_edge_for_bundle(tb, wb.dated_intervals)
                        pair_sorted = tuple(sorted(((w_sys, w_id), (t_sys, t_id))))
                        left_side, right_side = pair_sorted

                        if pair_sorted in existing_pos_key_pairs:
                            stats["skipped_already_positive_pair"] += 1
                            continue

                        # Gate 2: Prior-negative contradiction -> explicit contradicts-negative hold!
                        p_pair = tuple(sorted((w_pid, tb.person_id)))
                        if pair_sorted in existing_neg_key_pairs or p_pair in existing_neg_person_pairs:
                            stats["held_contradicts_negative"] += 1
                            mv = _method_version_for(tp.pool_slug, "hold")
                            detail = json.dumps(
                                {
                                    "shared_org_id": org_id,
                                    "witness_person_id": w_pid,
                                    "target_person_id": tb.person_id,
                                    "reason": "existing_unretracted_negative_judgement",
                                },
                                sort_keys=True,
                                separators=(",", ":"),
                            )
                            queue_entries.append(
                                QueueEntry(
                                    queue_id=_queue_id(CATEGORY_CONTRADICTS_NEGATIVE, left_side, right_side, mv),
                                    category=CATEGORY_CONTRADICTS_NEGATIVE,
                                    reason="candidate conflicts with existing unretracted negative judgement",
                                    left_source_system=left_side[0],
                                    left_source_identifier=left_side[1],
                                    right_source_system=right_side[0],
                                    right_source_identifier=right_side[1],
                                    proposed="hold",
                                    evidence_grade=None,
                                    method_version=mv,
                                    locator=f"{w_loc} | {t_loc}",
                                    detail=detail,
                                    source_sha256=_sha256_str(f"{w_loc}|{t_loc}"),
                                )
                            )
                            continue

                        # Compute temporal window gap (strictly separating dated vs undated).
                        gap_days = min_interval_set_gap_days(wb.dated_intervals, tb.dated_intervals)
                        window_tier, gap_years = classify_window_tier(
                            gap_days,
                            tight_gap_years=cfg.tight_gap_years,
                            max_temporal_gap_years=cfg.max_temporal_gap_years,
                        )

                        # Record name-compatible edge for intra-org MHER homonym checks whenever
                        # window is plausible or undated (so an undated homonym still blocks false certainty!).
                        if window_tier != WINDOW_TIER_EXCEEDED:
                            w_compatible_targets_at_org[w_pid].add(tb.person_id)
                            t_compatible_witnesses_at_org[tb.person_id].add(w_pid)

                        if window_tier == WINDOW_TIER_UNDATED:
                            stats["held_undated_endpoint"] += 1
                            undated_counts_by_pool[tp.pool_slug] += 1
                            mv = _method_version_for(tp.pool_slug, WINDOW_TIER_UNDATED)
                            detail = json.dumps(
                                {
                                    "shared_org_id": org_id,
                                    "name_match_kind": match_kind,
                                    "window_tier": WINDOW_TIER_UNDATED,
                                    "witness_dated_edges": len(wb.dated_intervals),
                                    "target_dated_edges": len(tb.dated_intervals),
                                },
                                sort_keys=True,
                                separators=(",", ":"),
                            )
                            queue_entries.append(
                                QueueEntry(
                                    queue_id=_queue_id(CATEGORY_UNDATED, left_side, right_side, mv),
                                    category=CATEGORY_UNDATED,
                                    reason="undated endpoint (date_precision=unknown or null valid_from); lower-confidence review stratum",
                                    left_source_system=left_side[0],
                                    left_source_identifier=left_side[1],
                                    right_source_system=right_side[0],
                                    right_source_identifier=right_side[1],
                                    proposed="review",
                                    evidence_grade=None,
                                    method_version=mv,
                                    locator=f"{w_loc} | {t_loc}",
                                    detail=detail,
                                    source_sha256=_sha256_str(f"{w_loc}|{t_loc}"),
                                )
                            )
                            continue

                        if window_tier == WINDOW_TIER_EXCEEDED:
                            stats["held_temporal_gap_exceeded"] += 1
                            mv = _method_version_for(tp.pool_slug, WINDOW_TIER_EXCEEDED)
                            detail = json.dumps(
                                {
                                    "shared_org_id": org_id,
                                    "temporal_gap_years": gap_years,
                                    "max_temporal_gap_years": cfg.max_temporal_gap_years,
                                    "name_match_kind": match_kind,
                                },
                                sort_keys=True,
                                separators=(",", ":"),
                            )
                            queue_entries.append(
                                QueueEntry(
                                    queue_id=_queue_id(CATEGORY_TEMPORAL_GAP, left_side, right_side, mv),
                                    category=CATEGORY_TEMPORAL_GAP,
                                    reason=f"temporal gap {gap_years}y exceeds max {cfg.max_temporal_gap_years}y",
                                    left_source_system=left_side[0],
                                    left_source_identifier=left_side[1],
                                    right_source_system=right_side[0],
                                    right_source_identifier=right_side[1],
                                    proposed="hold",
                                    evidence_grade=None,
                                    method_version=mv,
                                    locator=f"{w_loc} | {t_loc}",
                                    detail=detail,
                                    source_sha256=_sha256_str(f"{w_loc}|{t_loc}"),
                                )
                            )
                            continue

                        org_pool_matches.append(
                            _PairCandidate(
                                pool=tp,
                                witness_pid=w_pid,
                                target_pid=tb.person_id,
                                org_id=org_id,
                                org_name=org_name,
                                witness_system=w_sys,
                                witness_id=w_id,
                                target_system=t_sys,
                                target_id=t_id,
                                witness_name=wprof.canonical_name,
                                target_name=tprof.canonical_name,
                                name_match_kind=match_kind,
                                witness_rels=tuple(sorted({e[2] for e in wb.edges})),
                                target_rels=tuple(sorted({e[2] for e in tb.edges})),
                                gap_days=gap_days,
                                gap_years=gap_years,
                                window_tier=window_tier,
                                witness_locator=w_loc,
                                target_locator=t_loc,
                                witness_date_fallback=w_date_fb,
                            )
                        )

                # Intra-org MHER homonym filter (Gate 6a): if either side has >= 2 compatible peers
                # at this (org_id, window) — including undated peers — force AMBIGUOUS -> review_queue!
                for cand in org_pool_matches:
                    w_deg = len(w_compatible_targets_at_org[cand.witness_pid])
                    t_deg = len(t_compatible_witnesses_at_org[cand.target_pid])
                    if w_deg >= 2 or t_deg >= 2:
                        stats["held_mher_intra_org_ambiguous"] += 1
                        left_side, right_side = sorted(
                            ((cand.witness_system, cand.witness_id), (cand.target_system, cand.target_id))
                        )
                        mv = _method_version_for(cand.pool.pool_slug, cand.window_tier)
                        detail = json.dumps(
                            {
                                "shared_org_id": cand.org_id,
                                "witness_compatible_targets_at_org": w_deg,
                                "target_compatible_witnesses_at_org": t_deg,
                                "temporal_gap_years": cand.gap_years,
                                "name_match_kind": cand.name_match_kind,
                            },
                            sort_keys=True,
                            separators=(",", ":"),
                        )
                        queue_entries.append(
                            QueueEntry(
                                queue_id=_queue_id(CATEGORY_AMBIGUOUS, left_side, right_side, mv),
                                category=CATEGORY_AMBIGUOUS,
                                reason=(
                                    f"MHER homonym guard: non-unique match within org {cand.org_id} "
                                    f"(witness_deg={w_deg}, target_deg={t_deg})"
                                ),
                                left_source_system=left_side[0],
                                left_source_identifier=left_side[1],
                                right_source_system=right_side[0],
                                right_source_identifier=right_side[1],
                                proposed="hold",
                                evidence_grade=None,
                                method_version=mv,
                                locator=f"{cand.witness_locator} | {cand.target_locator}",
                                detail=detail,
                                source_sha256=_sha256_str(f"{cand.witness_locator}|{cand.target_locator}"),
                            )
                        )
                    else:
                        raw_dated_candidates.append(cand)

        # 10. Aggregate multi-org corroborations per (pool_slug, witness_pid, target_pid)
        #     and enforce per-pool global 1-to-1 bipartite uniqueness (Gate 6b).
        grouped_by_pool_pair: dict[tuple[str, str, str], list[_PairCandidate]] = defaultdict(list)
        for cand in raw_dated_candidates:
            grouped_by_pool_pair[(cand.pool.pool_slug, cand.witness_pid, cand.target_pid)].append(cand)

        collapsed_candidates: list[tuple[_PairCandidate, tuple[str, ...]]] = []
        pool_w_targets: dict[tuple[str, str], set[str]] = defaultdict(set)
        pool_t_witnesses: dict[tuple[str, str], set[str]] = defaultdict(set)

        for (pslug, w_pid, t_pid), cands in sorted(grouped_by_pool_pair.items()):
            # Best corroborating org: smallest gap_days, exact name over nickname, lexicographic org_id.
            cands.sort(
                key=lambda c: (
                    c.gap_days if c.gap_days is not None else 10**9,
                    0 if c.name_match_kind == "exact_given_surname" else 1,
                    c.org_id,
                    c.witness_id,
                    c.target_id,
                )
            )
            best = cands[0]
            all_orgs = tuple(sorted({c.org_id for c in cands}))
            collapsed_candidates.append((best, all_orgs))
            pool_w_targets[(pslug, w_pid)].add(t_pid)
            pool_t_witnesses[(pslug, t_pid)].add(w_pid)

        post_bipartite: list[tuple[_PairCandidate, tuple[str, ...]]] = []
        for best, all_orgs in collapsed_candidates:
            w_deg = len(pool_w_targets[(best.pool.pool_slug, best.witness_pid)])
            t_deg = len(pool_t_witnesses[(best.pool.pool_slug, best.target_pid)])
            if w_deg >= 2 or t_deg >= 2:
                stats["held_mher_pool_bipartite_ambiguous"] += 1
                left_side, right_side = sorted(
                    ((best.witness_system, best.witness_id), (best.target_system, best.target_id))
                )
                mv = _method_version_for(best.pool.pool_slug, best.window_tier)
                detail = json.dumps(
                    {
                        "shared_org_ids": list(all_orgs),
                        "pool_slug": best.pool.pool_slug,
                        "witness_pool_degree": w_deg,
                        "target_pool_degree": t_deg,
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                )
                queue_entries.append(
                    QueueEntry(
                        queue_id=_queue_id(CATEGORY_AMBIGUOUS, left_side, right_side, mv),
                        category=CATEGORY_AMBIGUOUS,
                        reason=(
                            f"MHER 1-to-1 guard: non-unique bipartite match in pool {best.pool.pool_slug} "
                            f"(witness_deg={w_deg}, target_deg={t_deg})"
                        ),
                        left_source_system=left_side[0],
                        left_source_identifier=left_side[1],
                        right_source_system=right_side[0],
                        right_source_identifier=right_side[1],
                        proposed="hold",
                        evidence_grade=None,
                        method_version=mv,
                        locator=f"{best.witness_locator} | {best.target_locator}",
                        detail=detail,
                        source_sha256=_sha256_str(f"{best.witness_locator}|{best.target_locator}"),
                    )
                )
            else:
                post_bipartite.append((best, all_orgs))

        # Deduplicate across pools if the same unordered (witness_pid, target_pid) matched in >1 pool.
        by_person_pair: dict[tuple[str, str], tuple[_PairCandidate, tuple[str, ...]]] = {}
        for best, all_orgs in sorted(
            post_bipartite,
            key=lambda item: (
                item[0].gap_days if item[0].gap_days is not None else 10**9,
                0 if item[0].name_match_kind == "exact_given_surname" else 1,
                item[0].pool.pool_slug,
                item[0].witness_pid,
                item[0].target_pid,
            ),
        ):
            pp_key = tuple(sorted((best.witness_pid, best.target_pid)))
            if pp_key not in by_person_pair:
                by_person_pair[pp_key] = (best, all_orgs)
            else:
                stats["deduped_cross_pool_same_pair"] += 1

        pre_component = list(by_person_pair.values())

        # 11. Gate 7 — Component-Level Consistency Gate (once_per_entity, negative judgements, middle/suffix/birth_year).
        # Build union-find combining existing active positives + all surviving candidates.
        combined_uf = _UnionFind()
        for pid in profiles:
            root = existing_pos_uf.find(pid)
            if root != pid:
                combined_uf.union(pid, root)

        for best, _ in pre_component:
            combined_uf.union(best.witness_pid, best.target_pid)

        comp_members: dict[str, list[str]] = defaultdict(list)
        touched_roots = {combined_uf.find(best.witness_pid) for best, _ in pre_component}
        for pid in profiles:
            r = combined_uf.find(pid)
            if r in touched_roots:
                comp_members[r].append(pid)

        comp_rejection_reason: dict[str, tuple[str, str]] = {}
        for root, members in comp_members.items():
            # Check 1: prior negative judgement between any two members of the merged component.
            member_set = set(members)
            neg_hit = False
            for a_p, b_p in existing_neg_person_pairs:
                if a_p in member_set and b_p in member_set:
                    neg_hit = True
                    break
            if neg_hit:
                comp_rejection_reason[root] = (
                    CATEGORY_CONTRADICTS_NEGATIVE,
                    "component merge would unite people separated by an unretracted negative judgement",
                )
                continue

            # Check 2: once_per_entity identifier collisions across component members.
            ope_conflict: str | None = None
            for sys_name in sorted(once_per_entity_person):
                vals: list[tuple[str, date | None, date | None]] = []
                for m_pid in members:
                    for val, vf, vt, _aud in profiles[m_pid].identifiers.get(sys_name, ()):
                        vals.append((val, vf, vt))
                distinct_vals = {v for v, _, _ in vals}
                if len(distinct_vals) <= 1:
                    continue
                if sys_name in time_scoped:
                    # For time-scoped once_per_entity schemes (bioguide), reject overlapping distinct values.
                    for i in range(len(vals)):
                        for j in range(i + 1, len(vals)):
                            if vals[i][0] != vals[j][0] and _intervals_overlap_optional(
                                vals[i][1], vals[i][2], vals[j][1], vals[j][2]
                            ):
                                ope_conflict = f"overlapping once_per_entity {sys_name} values ({vals[i][0]} vs {vals[j][0]})"
                                break
                        if ope_conflict:
                            break
                else:
                    svals = sorted(distinct_vals)
                    ope_conflict = f"conflicting once_per_entity {sys_name} values ({svals[0]} vs {svals[1]})"
                if ope_conflict:
                    break
            if ope_conflict:
                comp_rejection_reason[root] = (CATEGORY_COMPONENT_CONFLICT, ope_conflict)
                continue

            # Check 3: intra-component middle-name, generational-suffix, and birth-year consistency.
            # (Only flag conflicts introduced between DIFFERENT pre-existing positive components!)
            sub_groups: dict[str, list[str]] = defaultdict(list)
            for m_pid in members:
                sub_groups[existing_pos_uf.find(m_pid)].append(m_pid)
            sub_keys = sorted(sub_groups.keys())
            sig_conflict_msg: str | None = None
            for i in range(len(sub_keys)):
                for j in range(i + 1, len(sub_keys)):
                    for pid_a in sub_groups[sub_keys[i]]:
                        pa_prof = profiles[pid_a]
                        edgar_a = _profile_uses_edgar_surname_first(pa_prof)
                        names_a = _parsed_names(pa_prof, edgar=edgar_a)
                        for pid_b in sub_groups[sub_keys[j]]:
                            pb_prof = profiles[pid_b]
                            edgar_b = _profile_uses_edgar_surname_first(pb_prof)
                            names_b = _parsed_names(pb_prof, edgar=edgar_b)
                            c_kind = check_person_signal_conflicts(
                                names_a, names_b, pa_prof.birth_year, pb_prof.birth_year
                            )
                            if c_kind is not None:
                                sig_conflict_msg = f"intra-component {c_kind} across merged person profiles"
                                break
                        if sig_conflict_msg:
                            break
                    if sig_conflict_msg:
                        break
                if sig_conflict_msg:
                    break
            if sig_conflict_msg:
                comp_rejection_reason[root] = (CATEGORY_COMPONENT_CONFLICT, sig_conflict_msg)

        # 12. Emit final surviving proposals (Gate 8) and queue entries.
        proposals: list[CorroborationProposal] = []
        seen_judgement_pairs: set[tuple[tuple[str, str], tuple[str, str]]] = set()

        for best, all_orgs in pre_component:
            root = combined_uf.find(best.witness_pid)
            left_side, right_side = sorted(
                ((best.witness_system, best.witness_id), (best.target_system, best.target_id))
            )
            mv = _method_version_for(best.pool.pool_slug, best.window_tier)

            if root in comp_rejection_reason:
                cat, why = comp_rejection_reason[root]
                stats[f"held_{cat}"] += 1
                detail = json.dumps(
                    {
                        "shared_org_ids": list(all_orgs),
                        "pool_slug": best.pool.pool_slug,
                        "conflict_reason": why,
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                )
                queue_entries.append(
                    QueueEntry(
                        queue_id=_queue_id(cat, left_side, right_side, mv),
                        category=cat,
                        reason=why,
                        left_source_system=left_side[0],
                        left_source_identifier=left_side[1],
                        right_source_system=right_side[0],
                        right_source_identifier=right_side[1],
                        proposed="hold",
                        evidence_grade=None,
                        method_version=mv,
                        locator=f"{best.witness_locator} | {best.target_locator}",
                        detail=detail,
                        source_sha256=_sha256_str(f"{best.witness_locator}|{best.target_locator}"),
                    )
                )
                continue

            pair_key = (left_side, right_side)
            if pair_key in seen_judgement_pairs:
                continue
            seen_judgement_pairs.add(pair_key)

            wprof = profiles[best.witness_pid]
            tprof = profiles[best.target_pid]
            # Check identifier-level audience as well as person-level audience (Privacy Wall).
            w_id_aud = next(
                (aud for val, _, _, aud in wprof.identifiers.get(best.witness_system, ()) if val == best.witness_id),
                wprof.audience,
            )
            t_id_aud = next(
                (aud for val, _, _, aud in tprof.identifiers.get(best.target_system, ()) if val == best.target_id),
                tprof.audience,
            )
            w_eff_aud = (
                "publishable"
                if (wprof.audience == "publishable" and w_id_aud == "publishable")
                else DEFAULT_AUDIENCE
            )
            t_eff_aud = (
                "publishable"
                if (tprof.audience == "publishable" and t_id_aud == "publishable")
                else DEFAULT_AUDIENCE
            )
            private_witness_guard = (w_eff_aud == DEFAULT_AUDIENCE) or (t_eff_aud == DEFAULT_AUDIENCE)
            if private_witness_guard:
                stats["proposals_touching_internal_evidence_only_entity"] += 1

            rationale_payload: dict[str, Any] = {
                "name_match_kind": best.name_match_kind,
                "pool_slug": best.pool.pool_slug,
                "private_witness_guard": private_witness_guard,
                "shared_org_id": best.org_id,
                "shared_org_ids": list(all_orgs),
                "target_audience": t_eff_aud,
                "target_evidence_locator": best.target_locator,
                "target_relationship_types": list(best.target_rels),
                "temporal_gap_years": best.gap_years,
                "window_tier": best.window_tier,
                "witness_audience": w_eff_aud,
                "witness_evidence_locator": best.witness_locator,
                "witness_relationship_types": list(best.witness_rels),
            }
            if best.witness_date_fallback is not None:
                rationale_payload["witness_date_fallback"] = best.witness_date_fallback
                stats["proposals_recovered_via_hearing_date_fallback"] += 1
            rationale_json = json.dumps(rationale_payload, sort_keys=True, separators=(",", ":"))
            jid = guards.judgement_id("person", left_side, right_side, cfg.created_at)

            proposal = CorroborationProposal(
                judgement_id=jid,
                pool_slug=best.pool.pool_slug,
                window_tier=best.window_tier,
                method_version=mv,
                witness_person_id=best.witness_pid,
                target_person_id=best.target_pid,
                witness_system=best.witness_system,
                witness_identifier=best.witness_id,
                target_system=best.target_system,
                target_identifier=best.target_id,
                left_source_system=left_side[0],
                left_source_identifier=left_side[1],
                right_source_system=right_side[0],
                right_source_identifier=right_side[1],
                witness_name=best.witness_name,
                target_name=best.target_name,
                name_match_kind=best.name_match_kind,
                shared_org_id=best.org_id,
                shared_org_ids=all_orgs,
                shared_org_name=best.org_name,
                witness_relationship_types=best.witness_rels,
                target_relationship_types=best.target_rels,
                temporal_gap_days=best.gap_days or 0,
                temporal_gap_years=best.gap_years or 0.0,
                witness_evidence_locator=best.witness_locator,
                target_evidence_locator=best.target_locator,
                witness_audience=w_eff_aud,
                target_audience=t_eff_aud,
                effective_audience=DEFAULT_AUDIENCE,
                private_witness_guard=private_witness_guard,
                rationale_json=rationale_json,
            )
            proposals.append(proposal)

            # In default emit_mode == "review_queue", clean proposals land in review_queue pending ratification!
            if cfg.emit_mode == "review_queue":
                queue_entries.append(
                    QueueEntry(
                        queue_id=_queue_id(CATEGORY_PROPOSED, left_side, right_side, mv),
                        category=CATEGORY_PROPOSED,
                        reason=(
                            f"Org+Time 1-to-1 corroborated pair ({best.pool.pool_slug}, "
                            f"{best.window_tier}, gap={best.gap_years}y) awaiting ratification"
                        ),
                        left_source_system=left_side[0],
                        left_source_identifier=left_side[1],
                        right_source_system=right_side[0],
                        right_source_identifier=right_side[1],
                        proposed="positive",
                        evidence_grade=cfg.evidence_grade,
                        method_version=mv,
                        locator=f"{best.witness_locator} | {best.target_locator}",
                        detail=rationale_json,
                        source_sha256=_sha256_str(f"{best.witness_locator}|{best.target_locator}"),
                        disposition="open",
                        ruling="pending-review",
                    )
                )

        proposed_judgements_tbl = _proposals_to_judgements_table(proposals, cfg)
        ratified_promoted_total = 0
        ratified_held_total = 0
        if cfg.emit_mode == "internal_judgements":
            emitted_judgements_tbl = proposed_judgements_tbl
        elif cfg.emit_mode == "publishable_ratified":
            promoted_tbl, held_tbl = ratify_publishable_strata(
                proposed_judgements_tbl,
                ratified_strata=RATIFIED_WAVE2C_STRATA,
                quarantined_keys=frozenset(quarantined_keys),
                negative_pairs=frozenset(existing_neg_key_pairs),
                allow_non_ratified_hold=True,
            )
            emitted_judgements_tbl = promoted_tbl
            ratified_promoted_total = promoted_tbl.num_rows
            ratified_held_total = held_tbl.num_rows
            # Route any unratified or private-witness proposals back to review_queue so nothing leaks.
            held_jids = set(held_tbl["judgement_id"].to_pylist()) if held_tbl.num_rows else set()
            for prop in proposals:
                if prop.judgement_id not in held_jids:
                    continue
                left_side = (prop.left_source_system, prop.left_source_identifier)
                right_side = (prop.right_source_system, prop.right_source_identifier)
                reason = (
                    f"Org+Time pair held from publishable_ratified emission "
                    f"(private_witness_guard={prop.private_witness_guard}, "
                    f"stratum={prop.left_source_system}~{prop.right_source_system}@{prop.method_version})"
                )
                queue_entries.append(
                    QueueEntry(
                        queue_id=_queue_id(CATEGORY_PROPOSED, left_side, right_side, prop.method_version),
                        category=CATEGORY_PROPOSED,
                        reason=reason,
                        left_source_system=left_side[0],
                        left_source_identifier=left_side[1],
                        right_source_system=right_side[0],
                        right_source_identifier=right_side[1],
                        proposed="positive",
                        evidence_grade=cfg.evidence_grade,
                        method_version=prop.method_version,
                        locator=f"{prop.witness_evidence_locator} | {prop.target_evidence_locator}",
                        detail=prop.rationale_json,
                        source_sha256=_sha256_str(
                            f"{prop.witness_evidence_locator}|{prop.target_evidence_locator}"
                        ),
                        disposition="open",
                        ruling="pending-review",
                    )
                )
        else:
            emitted_judgements_tbl = _empty_judgements_table()
        review_queue_tbl = _queue_entries_to_table(queue_entries)

        by_stratum: Counter[str] = Counter()
        by_pool: Counter[str] = Counter()
        by_window: Counter[str] = Counter()
        for p in proposals:
            left_sys, right_sys = sorted((p.witness_system, p.target_system))
            stratum_key = f"person:{left_sys}~{right_sys}@{p.method_version}"
            by_stratum[stratum_key] += 1
            by_pool[p.pool_slug] += 1
            by_window[p.window_tier] += 1

        queue_by_cat: Counter[str] = Counter(e.category for e in queue_entries)

        summary: dict[str, Any] = {
            "actor": cfg.actor,
            "audience": (
                "publishable_ratified_only"
                if cfg.emit_mode == "publishable_ratified"
                else DEFAULT_AUDIENCE
            ),
            "emit_mode": cfg.emit_mode,
            "ratification_ruling": (
                guards.WAVE2C_CORROB_RATIFICATION_RULING
                if cfg.emit_mode == "publishable_ratified"
                else None
            ),
            "as_of": cfg.as_of.isoformat(),
            "tight_gap_years": cfg.tight_gap_years,
            "max_temporal_gap_years": cfg.max_temporal_gap_years,
            "proposals_total": len(proposals),
            "emitted_judgements_total": emitted_judgements_tbl.num_rows,
            "emitted_publishable_ratified_total": ratified_promoted_total,
            "held_from_ratified_publication_total": ratified_held_total,
            "review_queue_total": review_queue_tbl.num_rows,
            "distinct_witness_people_unified": len({p.witness_person_id for p in proposals}),
            "distinct_target_people_unified": len({p.target_person_id for p in proposals}),
            "proposals_by_pool": dict(sorted(by_pool.items())),
            "proposals_by_window_tier": dict(sorted(by_window.items())),
            "proposals_by_stratum": dict(sorted(by_stratum.items())),
            "undated_review_by_pool": dict(sorted(undated_counts_by_pool.items())),
            "review_queue_by_category": dict(sorted(queue_by_cat.items())),
            "diagnostics": dict(sorted(stats.items())),
        }

        return CorroborationResult(
            config=cfg,
            proposals=proposals,
            queue_entries=queue_entries,
            proposed_judgements=proposed_judgements_tbl,
            judgements=emitted_judgements_tbl,
            review_queue=review_queue_tbl,
            summary=summary,
        )
    finally:
        con.close()


# --- Owner-Ratified Wave 2C Publishable Promotion Helper (ss-0f84) --------------------------------


def ratify_publishable_strata(
    proposals: pa.Table | CorroborationResult,
    *,
    ratified_strata: frozenset[str] = RATIFIED_WAVE2C_STRATA,
    quarantined_keys: frozenset[tuple[str, str]] = frozenset(),
    negative_pairs: frozenset[tuple[tuple[str, str], tuple[str, str]]] = frozenset(),
    allow_non_ratified_hold: bool = True,
    enforce_frame_caps: bool = True,
) -> tuple[pa.Table, pa.Table]:
    """Fail-closed promotion filter for the 10 owner-ratified Wave 2C witness strata.

    Returns ``(promoted_publishable_table, held_internal_table)`` in ``ENTITY_JUDGEMENTS_SCHEMA``:
    - Refuses (``ValueError``) any caller supplying a stratum outside ``RATIFIED_WAVE2C_STRATA``,
      non-boolean ``allow_non_ratified_hold`` / ``enforce_frame_caps``, or (when
      ``enforce_frame_caps=True``) any ratified stratum exceeding its audited census frame cap
      in ``RATIFIED_WAVE2C_FRAME_CAPS``.
    - Promotes a row to ``audience="publishable"`` ONLY when:
      1. ``entity_kind == "person"``, ``judgement == "positive"``, ``retracted_at is None``,
         ``actor == "person-corroboration@v1"``, ``evidence_grade == "E4"``,
         ``left_source_system == "ct_witness_appearance"``, and ``left < right``;
      2. Its stratum key ``person:<left>~<right>@<method_version>`` belongs to ``ratified_strata``;
      3. Neither endpoint touches ``guards.WITNESS_REVISION_HOLDS``, ``guards.REPRESENTATION_HOLDS``,
         ``quarantined_keys``, or ``negative_pairs``;
      4. Its JSON rationale confirms both ``witness_audience == "publishable"`` and
         ``target_audience == "publishable"`` with ``private_witness_guard is False`` (private-citizen /
         ``internal_evidence_only`` witnesses, missing keys, ``None``, ``0``, or ``""`` are NEVER promoted).
    - When ``allow_non_ratified_hold=False``, raises ``ValueError`` on the first ineligible row;
      otherwise keeps ineligible rows strictly in ``held_internal_table`` at
      ``audience="internal_evidence_only"``.
    """
    if not isinstance(allow_non_ratified_hold, bool):
        raise ValueError(
            f"allow_non_ratified_hold must be bool, got {type(allow_non_ratified_hold).__name__}"
        )
    if not isinstance(enforce_frame_caps, bool):
        raise ValueError(
            f"enforce_frame_caps must be bool, got {type(enforce_frame_caps).__name__}"
        )
    invalid_strata = set(ratified_strata) - set(RATIFIED_WAVE2C_STRATA)
    if invalid_strata:
        raise ValueError(
            f"Refusing unratified witness strata in ratify_publishable_strata: {sorted(invalid_strata)}"
        )

    tbl = proposals.proposed_judgements if isinstance(proposals, CorroborationResult) else proposals
    if tbl.num_rows == 0:
        return _empty_judgements_table(), _empty_judgements_table()

    revision_holds = frozenset(guards.WITNESS_REVISION_HOLDS)
    rep_holds = frozenset(guards.REPRESENTATION_HOLDS)
    all_witness_holds = revision_holds | rep_holds
    norm_neg_pairs = frozenset(tuple(sorted(pair)) for pair in negative_pairs)

    promoted_rows: list[dict[str, Any]] = []
    held_rows: list[dict[str, Any]] = []
    promoted_by_stratum: Counter[str] = Counter()

    for row in tbl.to_pylist():
        rejection: str | None = None
        ls = str(row.get("left_source_system") or "")
        li = str(row.get("left_source_identifier") or "")
        rs = str(row.get("right_source_system") or "")
        ri = str(row.get("right_source_identifier") or "")
        mv = str(row.get("method_version") or "")
        pair_sorted = tuple(sorted(((ls, li), (rs, ri))))
        stratum_key = f"person:{ls}~{rs}@{mv}"

        if row.get("entity_kind") != "person" or row.get("judgement") != "positive":
            rejection = "not an active positive person judgement"
        elif row.get("retracted_at") is not None:
            rejection = "retracted judgement cannot be promoted"
        elif row.get("actor") != ACTOR or row.get("evidence_grade") != EVIDENCE_GRADE:
            rejection = (
                f"actor/grade mismatch (got actor={row.get('actor')!r}, "
                f"grade={row.get('evidence_grade')!r}; expected {ACTOR!r}/{EVIDENCE_GRADE!r})"
            )
        elif ls != "ct_witness_appearance" or (ls, li) >= (rs, ri):
            rejection = f"invalid witness pair ordering ({ls}:{li} vs {rs}:{ri})"
        elif li in all_witness_holds:
            rejection = f"witness key {li!r} is in WITNESS_REVISION_HOLDS or REPRESENTATION_HOLDS"
        elif (ls, li) in quarantined_keys or (rs, ri) in quarantined_keys:
            rejection = f"pair touches an open quarantine hold ({ls}:{li} ~ {rs}:{ri})"
        elif pair_sorted in norm_neg_pairs:
            rejection = f"pair contradicts an existing negative judgement ({ls}:{li} ~ {rs}:{ri})"
        elif stratum_key not in ratified_strata:
            rejection = f"stratum {stratum_key!r} is not in ratified Wave 2C strata"
        else:
            raw_rat = row.get("rationale")
            try:
                rat = json.loads(raw_rat) if isinstance(raw_rat, str) else None
            except (TypeError, ValueError):
                rat = None
            if not isinstance(rat, Mapping):
                rejection = "missing or malformed JSON rationale"
            elif rat.get("private_witness_guard") is not False:
                rejection = (
                    f"private_witness_guard must be explicit False, got {rat.get('private_witness_guard')!r}"
                )
            elif rat.get("witness_audience") != "publishable" or rat.get("target_audience") != "publishable":
                rejection = (
                    f"participant audience not publishable "
                    f"(witness={rat.get('witness_audience')!r}, target={rat.get('target_audience')!r})"
                )

        if rejection is not None:
            if not allow_non_ratified_hold:
                raise ValueError(
                    f"Cannot promote judgement {row.get('judgement_id')!r} to publishable: {rejection}"
                )
            held_row = dict(row)
            held_row["audience"] = DEFAULT_AUDIENCE
            held_rows.append(held_row)
        else:
            pub_row = dict(row)
            pub_row["audience"] = "publishable"
            promoted_rows.append(pub_row)
            promoted_by_stratum[stratum_key] += 1

    if enforce_frame_caps:
        exceeded = [
            (sk, count, RATIFIED_WAVE2C_FRAME_CAPS[sk])
            for sk, count in sorted(promoted_by_stratum.items())
            if count > RATIFIED_WAVE2C_FRAME_CAPS[sk]
        ]
        if exceeded:
            detail = ", ".join(f"{sk} ({count} > audited cap {cap})" for sk, count, cap in exceeded)
            raise ValueError(
                f"Ratified Wave 2C strata exceeded audited census frame caps: {detail}; re-audit before promoting"
            )

    promoted_tbl = (
        pa.Table.from_pylist(promoted_rows, schema=ENTITY_JUDGEMENTS_SCHEMA)
        if promoted_rows
        else _empty_judgements_table()
    )
    held_tbl = (
        pa.Table.from_pylist(held_rows, schema=ENTITY_JUDGEMENTS_SCHEMA)
        if held_rows
        else _empty_judgements_table()
    )
    return promoted_tbl, held_tbl


# --- Wave 3 Upstream Witness Org-Affiliation Matching (KILL-6 Part 2) -----------------------------

_ORG_MATCH_LEGAL_ENDINGS: tuple[str, ...] = (" inc", " llc", " corp", " ltd", " llp")
_US_DEPT_PREFIX_RE = re.compile(
    r"^(?:the\s+)?(?:u\.?\s*s\.?|united\s+states)\s+department\s+of\s+(?:the\s+)?(.+)$",
    re.IGNORECASE,
)
_US_ORG_PREFIX_RE = re.compile(
    r"^(?:the\s+)?(?:u\.?\s*s\.?|united\s+states)\s+(.+)$",
    re.IGNORECASE,
)
_PERSONAL_CAPACITY_RE = re.compile(
    r"(?i)\b(?:personal\s+capacity|private\s+capacity|individual\s+capacity|"
    r"his\s+own\s+capacity|her\s+own\s+capacity|speaking\s+on\s+behalf\s+of|"
    r"representing\s+(?:himself|herself|themselves))\b"
)
_ACCOMPANIED_BY_TAIL_RE = re.compile(r"(?i)(?:[,;]\s*|\s+)accompanied\s+by\b.*$")
_COMMA_LEGAL_SUFFIX_RE = re.compile(
    r",\s*((?:inc|incorporated|l\.?l\.?c|l\.?l\.?p|l\.?p|corp|corporation|"
    r"ltd|limited|n\.?a|p\.?c|p\.?a|p\.?l\.?l\.?c|plc)\b\.?)",
    re.IGNORECASE,
)
_GEO_PROVINCE_KEYS: frozenset[str] = frozenset(
    {
        "ontario", "quebec", "british columbia", "alberta", "manitoba", "saskatchewan",
        "nova scotia", "new brunswick", "newfoundland", "prince edward island",
        "on", "qc", "bc", "ab", "mb", "sk", "ns", "nb", "nl", "pe",
    }
)
_GEO_COUNTRY_KEYS: frozenset[str] = frozenset(
    {
        "usa", "u s a", "united states", "u s", "us",
        "canada", "united kingdom", "u k", "uk", "england", "scotland", "wales", "ireland",
        "france", "germany", "italy", "spain", "netherlands", "belgium", "switzerland",
        "sweden", "norway", "denmark", "finland", "austria", "poland", "israel", "japan",
        "china", "south korea", "korea", "india", "australia", "new zealand", "mexico",
        "brazil", "singapore", "hong kong", "taiwan",
    }
)
_GEO_REGION_AND_COUNTRY_KEYS: frozenset[str] = _GEO_PROVINCE_KEYS | _GEO_COUNTRY_KEYS
_PARTNERSHIP_AND_OR_AMP_RE = re.compile(r"(?i)(?:^|\b)and(?:\b|$)|&")
_PARTNERSHIP_LEGAL_SUFFIX_RE = re.compile(
    r"(?i)\b(?:l\.?l\.?p|p\.?l\.?l\.?c|p\.?c|p\.?a|p\.?l\.?l\.?p)\b\.?$"
)

_US_STATE_NAMES_AND_ABBRS: frozenset[str] = frozenset(
    {
        "alabama", "alaska", "arizona", "arkansas", "california", "colorado", "connecticut",
        "delaware", "florida", "georgia", "hawaii", "idaho", "illinois", "indiana", "iowa",
        "kansas", "kentucky", "louisiana", "maine", "maryland", "massachusetts", "michigan",
        "minnesota", "mississippi", "missouri", "montana", "nebraska", "nevada", "new hampshire",
        "new jersey", "new mexico", "new york", "north carolina", "north dakota", "ohio",
        "oklahoma", "oregon", "pennsylvania", "rhode island", "south carolina", "south dakota",
        "tennessee", "texas", "utah", "vermont", "virginia", "washington", "west virginia",
        "wisconsin", "wyoming", "district of columbia", "puerto rico", "guam",
        "american samoa", "virgin islands", "u s virgin islands", "northern mariana islands",
        "al", "ak", "az", "ar", "ca", "co", "ct", "de", "fl", "ga", "hi", "id", "il", "in", "ia",
        "ks", "ky", "la", "me", "md", "ma", "mi", "mn", "ms", "mo", "mt", "ne", "nv", "nh", "nj",
        "nm", "ny", "nc", "nd", "oh", "ok", "or", "pa", "ri", "sc", "sd", "tn", "tx", "ut", "vt",
        "va", "wa", "wv", "wi", "wy", "dc", "d c", "pr", "gu", "vi", "as", "mp",
    }
)

_WITNESS_ORG_NOISE_AND_GEO_KEYS: frozenset[str] = (
    _US_STATE_NAMES_AND_ABBRS
    | MEGA_CHAMBER_NORMALIZED_NAMES
    | frozenset(
        {
            # Common bare city / geo pairs
            "washington dc", "washington d c", "new york ny", "new york new york",
            "new york city", "los angeles ca", "chicago il", "boston ma", "houston tx",
            "dallas tx", "atlanta ga", "san francisco ca", "seattle wa", "denver co",
            "miami fl", "philadelphia pa", "phoenix az", "detroit mi", "minneapolis mn",
            "united states", "u s", "us", "usa", "u s a", "america",
            # Credentials, honorifics, bare legal suffixes
            "m d", "md", "ph d", "phd", "j d", "jd", "esq", "jr", "sr", "cpa", "mba", "mph",
            "pe", "rn", "dvm", "dds", "ll m", "llm", "m s", "b s", "b a",
            "inc", "incorporated", "llc", "l l c", "llp", "l l p", "lp", "corp", "corporation",
            "ltd", "limited", "co", "company", "pc", "p c", "pa", "p a", "pllc", "plc", "na", "n a",
            # Unaffiliated citizens & congressional XML parser noise
            "themselves", "himself", "herself", "self", "myself", "private citizen", "citizen",
            "individual", "none", "unaffiliated", "independent", "retired", "unknown", "other",
            "prepared statement", "written statement", "oral statement", "statement",
            "to be introduced by", "introduced by", "panel", "witness", "witnesses",
            "senate", "house", "house of representatives", "congress", "members of congress",
            # Generic agency-less sub-offices & board titles
            "office of inspector general", "office of the inspector general", "inspector general",
            "office of general counsel", "office of the general counsel", "general counsel",
            "board of directors", "executive board", "executive committee", "advisory board",
            "advisory committee", "steering committee", "subcommittee", "committee",
            "department", "division", "bureau", "office", "agency", "administration",
        }
    )
)

# Standalone role/title segments skipped during comma-segment extraction.
_WITNESS_ORG_ROLE_ONLY_SEGMENTS: frozenset[str] = frozenset(
    {
        "president", "vice president", "senior vice president", "executive vice president",
        "chief executive officer", "ceo", "chief operating officer", "coo",
        "chief financial officer", "cfo", "chief technology officer", "cto",
        "chief legal officer", "chief counsel", "general counsel", "counsel", "senior counsel",
        "chairman", "chairwoman", "chairperson", "chair", "co chair", "vice chair", "vice chairman",
        "director", "executive director", "managing director", "deputy director", "associate director",
        "acting director", "senior director", "fellow", "senior fellow", "visiting fellow",
        "research fellow", "professor", "associate professor", "assistant professor",
        "distinguished professor", "clinical professor", "professor of law", "dean", "provost",
        "chancellor", "attorney", "partner", "managing partner", "founder", "co founder",
        "owner", "principal", "member", "board member", "trustee", "secretary", "treasurer",
        "governor", "lieutenant governor", "mayor", "senator", "representative", "congressman",
        "congresswoman", "judge", "justice", "commissioner", "administrator", "acting administrator",
        "deputy administrator", "chief of staff", "deputy secretary", "under secretary",
        "assistant secretary", "deputy assistant secretary", "special assistant", "senior advisor",
        "advisor", "consultant", "analyst", "senior analyst", "economist", "chief economist",
        "researcher", "scientist", "engineer", "physician", "doctor", "nurse", "teacher",
        "farmer", "rancher", "veteran", "student", "author", "journalist", "editor",
        "board of directors", "executive committee",
    }
)

# Institutional keywords distinguishing an organization from a bare "<City>, <State>" hometown.
_INSTITUTIONAL_CITY_STATE_KEYWORDS: frozenset[str] = frozenset(
    {
        "institute", "university", "college", "school", "academy", "foundation", "association",
        "corporation", "corp", "company", "inc", "llc", "llp", "ltd", "bank", "bancorp",
        "credit", "council", "commission", "department", "agency", "bureau", "authority",
        "board", "center", "centre", "union", "federation", "society", "coalition", "alliance",
        "group", "partners", "hospital", "clinic", "health", "healthcare", "medical", "museum",
        "library", "church", "tribe", "tribal", "nation", "community", "district", "port",
        "chamber", "league", "fund", "trust", "network", "system", "systems", "services",
        "solutions", "technologies", "technology", "industries", "energy", "power", "utilities",
        "utility", "electric", "gas", "water", "airlines", "railroad", "railway", "motors",
        "pharmaceuticals", "labs", "laboratories", "research", "press", "media", "broadcasting",
        "publishing", "tribune", "journal", "times", "post", "news", "police", "fire",
        "sheriff", "transit", "housing", "development", "economic", "environmental", "legal",
        "law", "defense", "alliance", "committee", "conference", "forum", "project", "program",
        "clinic", "center", "federation", "guild", "brotherhood", "order", "legion", "club",
        "action", "watch", "initiative", "campaign", "advocates", "advocacy", "cooperative",
        "coop", "mutual", "insurance", "financial", "capital", "ventures", "holdings",
        "manufacturing", "construction", "engineering", "consulting", "advisors", "communications",
        "telecom", "wireless", "semiconductor", "software", "bio", "biotech", "therapeutics",
        "city of", "county of", "state of", "town of", "village of", "borough of",
    }
)

_HEARING_ORG_ANCHOR_PRIORITY: Mapping[str, int] = {
    "federal_agencies": 0,
    "house_committee": 1,
    "courtlistener_court": 2,
    "congressional_institution": 3,
    "sec": 4,
    "sam": 5,
    "ipeds_unitid": 6,
    "ipeds_system": 7,
    "fdic_cert": 8,
    "ror": 9,
    "fec_committee": 10,
    "irs_eo_bmf": 11,
}

WITNESS_ORG_AFFILIATION_SCHEMA = pa.schema(
    [
        pa.field("candidate_id", pa.string(), nullable=False),
        pa.field("witness_person_id", pa.string(), nullable=False),
        pa.field("witness_key", pa.string(), nullable=False),
        pa.field("relationship_type", pa.string(), nullable=False),
        pa.field("matched_org_id", pa.string(), nullable=False),
        pa.field("matched_org_canonical_name", pa.string(), nullable=True),
        pa.field("object_system", pa.string(), nullable=True),
        pa.field("object_identifier", pa.string(), nullable=True),
        pa.field("match_tier", pa.string(), nullable=False),
        pa.field("raw_org_text", pa.string(), nullable=False),
        pa.field("matched_text", pa.string(), nullable=False),
        pa.field("source_field", pa.string(), nullable=False),
        pa.field("evidence_locator", pa.string(), nullable=False),
        pa.field("method_version", pa.string(), nullable=False),
        pa.field("actor", pa.string(), nullable=False),
        pa.field("audience", pa.string(), nullable=False),
    ]
)


def _witness_org_label_key(text: str | None) -> str:
    """Canonical Ring-1 organization lookup key (exact twin of ``resolver.label_key``)."""
    if not text:
        return ""
    return registered_key(normalize_name(text.replace("&", " and ")))


def _expand_legal_ending_keys(norm_k: str) -> tuple[str, ...]:
    """Expand a suffix-free organization key with legal forms without ever conflating two suffixes."""
    if not norm_k:
        return ()
    if norm_k.endswith(_ORG_MATCH_LEGAL_ENDINGS):
        return (norm_k,)
    return (norm_k, *(norm_k + ending for ending in _ORG_MATCH_LEGAL_ENDINGS))


def _has_institutional_geo_marker(raw_part: str, part_k: str) -> bool:
    """Return True iff ``part_k`` carries an institutional keyword, civic prefix, or all-caps acronym."""
    tokens = part_k.split()
    if any(tok in _INSTITUTIONAL_CITY_STATE_KEYWORDS for tok in tokens):
        return True
    for phrase in ("city of", "county of", "state of", "town of", "village of", "borough of"):
        if part_k.startswith(phrase + " "):
            return True
    stripped = raw_part.strip()
    if len(tokens) == 1 and stripped.replace("-", "").replace(".", "").isupper() and len(part_k) >= 3:
        return True
    return False


def _is_pure_geo_tail(trailing_parts: Sequence[str]) -> bool:
    """Return True iff ``trailing_parts`` is a 1-part ``<Region/Country>`` or 2-part
    ``<State/Province/Region>, <Country>``."""
    all_regions = _US_STATE_NAMES_AND_ABBRS | _GEO_REGION_AND_COUNTRY_KEYS
    if len(trailing_parts) == 1:
        return _witness_org_label_key(trailing_parts[0]) in all_regions
    if len(trailing_parts) == 2:
        k1 = _witness_org_label_key(trailing_parts[0])
        k2 = _witness_org_label_key(trailing_parts[1])
        return k1 in all_regions and k2 in _GEO_COUNTRY_KEYS
    return False


def _is_pure_city_state_geo(raw_s: str) -> bool:
    """Return True iff ``raw_s`` is a bare 2-part ``<City>, <Region/Country>`` or 3-part
    ``<City>, <State/Province>, <Country>`` geographic string lacking institutional markers."""
    if "," not in raw_s:
        return False
    parts = [p.strip() for p in raw_s.split(",") if p.strip()]
    if len(parts) not in (2, 3):
        return False
    if not _is_pure_geo_tail(parts[1:]):
        return False
    part0_k = _witness_org_label_key(parts[0])
    if not part0_k or part0_k in _WITNESS_ORG_NOISE_AND_GEO_KEYS:
        return True
    if len(part0_k.split()) > 4:
        return False
    if _has_institutional_geo_marker(parts[0], part0_k):
        return False
    return True


def _classify_witness_org_noise(raw_s: str, norm_k: str) -> str | None:
    """Return a noise/geo classification reason if ``raw_s`` must NEVER be org-matched, else None."""
    if not norm_k or len(norm_k) < 3:
        return "blank_or_too_short"
    if norm_k.replace(" ", "").isdigit():
        return "numeric_or_punctuation"
    if _PERSONAL_CAPACITY_RE.search(raw_s):
        return "personal_capacity"
    if norm_k in _WITNESS_ORG_NOISE_AND_GEO_KEYS:
        return "noise_state_chamber_cred"
    if _is_pure_city_state_geo(raw_s):
        return "pure_geo_city_state"
    return None


@dataclass(frozen=True, slots=True)
class WitnessOrgMatchConfig:
    """Fail-closed configuration for Wave 3 upstream witness org-affiliation matching."""

    as_of: date = DEFAULT_AS_OF
    emit_mode: Literal["review_queue", "internal_candidates"] = "review_queue"
    audience: str = DEFAULT_AUDIENCE
    include_comma_segments: bool = True
    include_wcc_prelinked: bool = True
    unreached_only: bool = True
    exclude_people_touching_holds: bool = True
    default_relationship_type: Literal["listed_affiliation_at_hearing", "testified_representing"] = (
        "listed_affiliation_at_hearing"
    )
    actor: str = ACTOR
    method_version: str = WITNESS_ORG_MATCH_METHOD_VERSION

    def __post_init__(self) -> None:
        for flag_name, flag_val in (
            ("include_comma_segments", self.include_comma_segments),
            ("include_wcc_prelinked", self.include_wcc_prelinked),
            ("unreached_only", self.unreached_only),
            ("exclude_people_touching_holds", self.exclude_people_touching_holds),
        ):
            if not isinstance(flag_val, bool):
                raise ValueError(f"{flag_name} must be bool, got {type(flag_val).__name__}")
        if self.audience != DEFAULT_AUDIENCE:
            raise ValueError(
                f"Fail-closed privacy invariant violated: match_witness_org_affiliations may only emit "
                f"audience={DEFAULT_AUDIENCE!r}, got {self.audience!r}"
            )
        if self.emit_mode not in WITNESS_ORG_ALLOWED_EMIT_MODES:
            raise ValueError(
                f"Invalid emit_mode {self.emit_mode!r}; expected one of "
                f"{sorted(WITNESS_ORG_ALLOWED_EMIT_MODES)}"
            )
        if self.default_relationship_type not in WITNESS_ORG_ALLOWED_REL_TYPES:
            raise ValueError(
                f"Invalid default_relationship_type {self.default_relationship_type!r}; "
                f"expected one of {sorted(WITNESS_ORG_ALLOWED_REL_TYPES)}"
            )
        if not _METHOD_VERSION_RE.fullmatch(self.method_version):
            raise ValueError(
                f"Invalid method_version {self.method_version!r}; must match guards.METHOD_VERSION_PATTERN"
            )


@dataclass(frozen=True, slots=True)
class WitnessOrgAffiliationCandidate:
    """One unambiguous 1-to-1 Ring-1 witness-to-organization affiliation candidate (internal_evidence_only)."""

    candidate_id: str
    witness_person_id: str
    witness_key: str
    relationship_type: str
    matched_org_id: str
    matched_org_canonical_name: str | None
    object_system: str | None
    object_identifier: str | None
    match_tier: str
    raw_org_text: str
    matched_text: str
    source_field: str
    evidence_locator: str
    method_version: str
    actor: str
    audience: str = DEFAULT_AUDIENCE


@dataclass(slots=True)
class WitnessOrgMatchResult:
    """Outputs of ``match_witness_org_affiliations`` (zero ledger writes, fail-closed internal default)."""

    config: WitnessOrgMatchConfig
    candidates: list[WitnessOrgAffiliationCandidate]
    queue_entries: list[QueueEntry]
    candidate_links: pa.Table
    emitted_links: pa.Table
    review_queue: pa.Table
    summary: dict[str, Any]

    def write_outputs(self, output_dir: Path | str) -> dict[str, str]:
        """Write Parquet and JSON summary artifacts strictly outside ``REPO_ROOT``."""
        out = Path(output_dir).resolve()
        repo_resolved = REPO_ROOT.resolve()
        if out == repo_resolved or repo_resolved in out.parents:
            raise ValueError(
                f"Refusing to write witness org-match outputs inside repository root {repo_resolved}: {out}"
            )
        out.mkdir(parents=True, exist_ok=True)
        cand_path = out / "witness-org-candidates.parquet"
        emitted_path = out / "witness-org-emitted.parquet"
        queue_path = out / "witness-org-review-queue.parquet"
        summary_path = out / "witness-org-summary.json"

        pq.write_table(self.candidate_links, cand_path, compression="zstd")
        pq.write_table(self.emitted_links, emitted_path, compression="zstd")
        pq.write_table(self.review_queue, queue_path, compression="zstd")
        summary_path.write_text(
            json.dumps(self.summary, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        return {
            "candidate_links": str(cand_path),
            "emitted_links": str(emitted_path),
            "review_queue": str(queue_path),
            "summary": str(summary_path),
        }


def _empty_witness_org_table() -> pa.Table:
    return pa.Table.from_pylist([], schema=WITNESS_ORG_AFFILIATION_SCHEMA)


def _candidates_to_table(candidates: Sequence[WitnessOrgAffiliationCandidate]) -> pa.Table:
    if not candidates:
        return _empty_witness_org_table()
    rows = [
        {
            "candidate_id": c.candidate_id,
            "witness_person_id": c.witness_person_id,
            "witness_key": c.witness_key,
            "relationship_type": c.relationship_type,
            "matched_org_id": c.matched_org_id,
            "matched_org_canonical_name": c.matched_org_canonical_name,
            "object_system": c.object_system,
            "object_identifier": c.object_identifier,
            "match_tier": c.match_tier,
            "raw_org_text": c.raw_org_text,
            "matched_text": c.matched_text,
            "source_field": c.source_field,
            "evidence_locator": c.evidence_locator,
            "method_version": c.method_version,
            "actor": c.actor,
            "audience": DEFAULT_AUDIENCE,
        }
        for c in candidates
    ]
    return pa.Table.from_pylist(rows, schema=WITNESS_ORG_AFFILIATION_SCHEMA)


def match_witness_org_affiliations(
    catalog: CatalogTables | Path | str,
    *,
    ct_witnesses: Path | str | pa.Table | None = None,
    ct_witness_organizations: Path | str | pa.Table | None = None,
    witness_career_claims: Path | str | pa.Table | None = None,
    config: WitnessOrgMatchConfig | None = None,
) -> WitnessOrgMatchResult:
    """Deterministic, fail-closed Wave 3 upstream witness org-affiliation matcher (KILL-6 Part 2).

    Resolves raw congressional hearing witness affiliation strings against active publishable
    Ring-1 canonical organizations without writing to ``ledger/`` or minting entity IDs:
    - Strictly ``1-to-1`` unambiguous Ring-1 canonical ``org_id`` resolution; multi-Ring-1
      homonym ties route to ``review_queue`` with ``ambiguous_org_tie`` (never guessing).
    - Strict exact/normalized corporate & federal-department matching plus optional non-geo
      comma-segment extraction (``include_comma_segments=True``), filtering blank, pure city/state,
      credential, legal-suffix, mega-chamber, personal-capacity, and parser-noise tokens.
    - Respects ``guards.WITNESS_REVISION_HOLDS``, ``guards.REPRESENTATION_HOLDS``, open
      ``identity-review-quarantine`` holds, and ``guards.DISPUTED_HEARING_UEIS``.
    - Defaults strictly to ``audience="internal_evidence_only"`` and ``emit_mode="review_queue"``
      (zero auto-promotion to ``publishable``).
    """
    cfg = config or WitnessOrgMatchConfig()
    tables = CatalogTables.from_dir(catalog) if isinstance(catalog, (Path, str)) else catalog
    if tables.organizations is None:
        raise ValueError("match_witness_org_affiliations requires catalog.organizations table")

    for ext_src in (ct_witnesses, ct_witness_organizations, witness_career_claims):
        if isinstance(ext_src, (Path, str)):
            _assert_no_corpfam_path(ext_src)
            _validate_local_parquet_file(ext_src)

    revision_holds = frozenset(guards.WITNESS_REVISION_HOLDS)
    representation_holds = frozenset(guards.REPRESENTATION_HOLDS)
    all_witness_holds = revision_holds | representation_holds
    disputed_ueis = frozenset(u.strip().upper() for u in guards.DISPUTED_HEARING_UEIS)

    stats: Counter[str] = Counter()
    con = duckdb.connect()

    try:
        # 1. Canonical entity resolution maps (1-hop redirects + entity_resolution).
        person_current: dict[str, str] = {}
        org_current: dict[str, str] = {}
        retired_entities: set[str] = set()

        if tables.entity_resolution is not None:
            _register_source(con, "v_er", tables.entity_resolution)
            for eid, kind, status, res_status, curr_id in con.execute(
                """
                SELECT entity_id, entity_kind, status, resolution_status, current_entity_id
                FROM v_er
                WHERE current_entity_id <> entity_id
                   OR status IN ('split', 'withdrawn', 'rekinded')
                   OR resolution_status IN ('split', 'withdrawn')
                """
            ).fetchall():
                if status in INACTIVE_ENTITY_STATUSES or res_status in ("split", "withdrawn"):
                    retired_entities.add(str(eid))
                if curr_id:
                    if kind == "person":
                        person_current[str(eid)] = str(curr_id)
                    elif kind == "organization":
                        org_current[str(eid)] = str(curr_id)
        if tables.entity_redirects is not None:
            _register_source(con, "v_redir", tables.entity_redirects)
            for sup_id, kind, curr_id in con.execute(
                "SELECT superseded_id, entity_kind, current_id FROM v_redir"
            ).fetchall():
                if kind == "person" and str(sup_id) not in person_current:
                    person_current[str(sup_id)] = str(curr_id)
                elif kind == "organization" and str(sup_id) not in org_current:
                    org_current[str(sup_id)] = str(curr_id)

        def _canon_person(pid: str | None) -> str | None:
            if not pid:
                return None
            c = person_current.get(pid, pid)
            return None if c in retired_entities else c

        def _canon_org(oid: str | None) -> str | None:
            if not oid:
                return None
            c = org_current.get(oid, oid)
            return None if c in retired_entities else c

        # 2. Load ALL open quarantine holds across all person systems (parity with run_person_corroboration
        #    and guard:witness-publication-ratified-only).
        quarantined_keys: set[tuple[str, str]] = set()
        quarantined_witness_keys: set[str] = set()
        if tables.review_queue is not None:
            _register_source(con, "v_rq", tables.review_queue)
            for ls, li, rs, ri in con.execute(
                """
                SELECT left_source_system, left_source_identifier,
                       right_source_system, right_source_identifier
                FROM v_rq
                WHERE category = 'identity-review-quarantine'
                  AND (COALESCE(disposition, '') <> 'closed'
                       OR COALESCE(ruling, '') <> 'owner-witness-v2-ratified-minted')
                """
            ).fetchall():
                if ls and li:
                    ls_s, li_s = str(ls), str(li)
                    quarantined_keys.add((ls_s, li_s))
                    if ls_s == "ct_witness_appearance":
                        quarantined_witness_keys.add(li_s)
                if rs and ri:
                    rs_s, ri_s = str(rs), str(ri)
                    quarantined_keys.add((rs_s, ri_s))
                    if rs_s == "ct_witness_appearance":
                        quarantined_witness_keys.add(ri_s)

        # 3. Load active witness people & ct_witness_appearance keys, applying hold exclusions.
        _register_source(con, "v_people", tables.people)
        _register_source(con, "v_ids", tables.entity_identifiers)
        _register_source(con, "v_proj", tables.projected_relationships)
        _register_source(con, "v_orgs", tables.organizations)
        _register_source(con, "v_labels", tables.entity_labels)

        inactive_people: set[str] = {
            str(r[0])
            for r in con.execute(
                "SELECT person_id FROM v_people WHERE status IN ('split', 'withdrawn', 'rekinded')"
            ).fetchall()
            if r[0]
        }
        retired_entities.update(inactive_people)

        all_wk_rows = con.execute(
            """
            SELECT DISTINCT source_identifier, person_id
            FROM v_ids
            WHERE entity_kind = 'person'
              AND person_id IS NOT NULL
              AND source_system = 'ct_witness_appearance'
            """
        ).fetchall()

        person_touches_hold: set[str] = set()
        if quarantined_keys:
            q_items = sorted(quarantined_keys)
            con.register(
                "v_quar_keys",
                pa.table(
                    {
                        "s": pa.array([s for s, _ in q_items], type=pa.string()),
                        "v": pa.array([v for _, v in q_items], type=pa.string()),
                    }
                ),
            )
            for (qpid,) in con.execute(
                """
                SELECT DISTINCT i.person_id
                FROM v_ids i
                JOIN v_quar_keys q ON q.s = i.source_system AND q.v = i.source_identifier
                WHERE i.entity_kind = 'person' AND i.person_id IS NOT NULL
                """
            ).fetchall():
                cqpid = _canon_person(str(qpid))
                if cqpid:
                    person_touches_hold.add(cqpid)

        all_witness_people: set[str] = set()
        for wk_raw, pid_raw in all_wk_rows:
            wk = str(wk_raw)
            cpid = _canon_person(str(pid_raw))
            if not cpid:
                continue
            all_witness_people.add(cpid)
            if wk in all_witness_holds or wk in quarantined_witness_keys:
                person_touches_hold.add(cpid)

        # Determine already-reached witness people in projected_relationships.
        reached_people: set[str] = set()
        for (spid,) in con.execute(
            """
            SELECT DISTINCT subject_entity_id
            FROM v_proj
            WHERE relationship_type IN (
                'testified_representing',
                'listed_affiliation_at_hearing',
                'employed_by',
                'fiduciary_of'
            )
              AND subject_entity_id IS NOT NULL
              AND (starts_with(object_entity_id, 'org:') OR starts_with(object_entity_id, 'ref_org:'))
            """
        ).fetchall():
            cpid = _canon_person(str(spid))
            if cpid and cpid in all_witness_people:
                reached_people.add(cpid)

        if cfg.unreached_only:
            target_people = all_witness_people - reached_people
        else:
            target_people = set(all_witness_people)

        # Filter witness keys to target scope and exclude holds.
        active_wk_to_pid: dict[str, str] = {}
        excluded_hold_people: set[str] = set()
        for wk_raw, pid_raw in all_wk_rows:
            wk = str(wk_raw)
            cpid = _canon_person(str(pid_raw))
            if not cpid or cpid not in target_people:
                continue
            if wk in all_witness_holds:
                stats["excluded_witness_revision_or_rep_hold_keys"] += 1
                excluded_hold_people.add(cpid)
                continue
            if wk in quarantined_witness_keys:
                stats["excluded_quarantined_witness_keys"] += 1
                excluded_hold_people.add(cpid)
                continue
            if cfg.exclude_people_touching_holds and cpid in person_touches_hold:
                stats["excluded_witness_person_touching_hold_keys"] += 1
                excluded_hold_people.add(cpid)
                continue
            active_wk_to_pid[wk] = cpid

        scoped_people = target_people - (excluded_hold_people if cfg.exclude_people_touching_holds else set())
        stats["total_witness_people"] = len(all_witness_people)
        stats["already_reached_witness_people"] = len(reached_people)
        stats["scoped_witness_people"] = len(scoped_people)
        stats["scoped_witness_keys"] = len(active_wk_to_pid)

        # 4. Identify DISPUTED_HEARING_UEIS canonical org_ids across ALL entity_identifiers!
        disp_sql = ", ".join(f"'{u}'" for u in sorted(disputed_ueis))
        disputed_org_ids: set[str] = set()
        for (oid_raw,) in con.execute(
            f"""
            SELECT DISTINCT org_id
            FROM v_ids
            WHERE entity_kind = 'organization'
              AND org_id IS NOT NULL
              AND source_system = 'sam'
              AND UPPER(TRIM(source_identifier)) IN ({disp_sql})
            """
        ).fetchall():
            coid = _canon_org(str(oid_raw))
            if coid:
                disputed_org_ids.add(coid)
        stats["disputed_hearing_uei_orgs_indexed"] = len(disputed_org_ids)

        # 5. Collect raw affiliation rows & optional WCC prelinked org IDs for scoped witness keys.
        # Record shape: (person_id, witness_key, raw_org_text, source_field, rel_type, locator)
        raw_affiliations: list[tuple[str, str, str, str, str, str]] = []
        # Prelinked WCC records: (person_id, witness_key, org_id, raw_org_text, locator)
        wcc_prelinked_rows: list[tuple[str, str, str, str, str]] = []

        if active_wk_to_pid:
            wk_tbl = pa.table(
                {
                    "witness_key": pa.array(sorted(active_wk_to_pid.keys()), type=pa.string()),
                }
            )
            con.register("v_scoped_wks", wk_tbl)

            # Determine effective ct_witnesses source (explicit param or fallback to catalog.ct_witness_appearances).
            eff_ct_witnesses = ct_witnesses
            if eff_ct_witnesses is None and tables.ct_witness_appearances is not None:
                wapp_cols = set(_table_columns(tables.ct_witness_appearances))
                if wapp_cols & {"organization", "on_behalf_of", "raw_text"}:
                    eff_ct_witnesses = tables.ct_witness_appearances

            if eff_ct_witnesses is not None:
                cw_cols = set(_table_columns(eff_ct_witnesses))
                if "witness_key" in cw_cols:
                    _register_source(con, "v_ct_wit_src", eff_ct_witnesses)
                    org_expr = "w.organization" if "organization" in cw_cols else "NULL::VARCHAR"
                    obh_expr = "w.on_behalf_of" if "on_behalf_of" in cw_cols else "NULL::VARCHAR"
                    raw_expr = "w.raw_text" if "raw_text" in cw_cols else "NULL::VARCHAR"
                    loc_expr = (
                        "COALESCE(w.source_locator, w.occasion, 'ct_witnesses:' || w.witness_key)"
                        if ("source_locator" in cw_cols and "occasion" in cw_cols)
                        else (
                            "COALESCE(w.source_locator, 'ct_witnesses:' || w.witness_key)"
                            if "source_locator" in cw_cols
                            else "'ct_witnesses:' || w.witness_key"
                        )
                    )
                    filter_parts = []
                    if "testified" in cw_cols:
                        filter_parts.append("COALESCE(w.testified, TRUE) = TRUE")
                    if "superseded_by" in cw_cols:
                        filter_parts.append("w.superseded_by IS NULL")
                    where_extra = (" AND " + " AND ".join(filter_parts)) if filter_parts else ""
                    for wk, org_s, obh_s, rt_s, loc_s in con.execute(
                        f"""
                        SELECT w.witness_key, {org_expr}, {obh_expr}, {raw_expr}, {loc_expr}
                        FROM v_ct_wit_src w
                        JOIN v_scoped_wks s ON s.witness_key = w.witness_key
                        WHERE 1=1 {where_extra}
                        """
                    ).fetchall():
                        wk_s = str(wk)
                        pid = active_wk_to_pid[wk_s]
                        loc_str = str(loc_s or f"ct_witnesses:{wk_s}")
                        if org_s and str(org_s).strip():
                            raw_affiliations.append(
                                (
                                    pid,
                                    wk_s,
                                    str(org_s).strip(),
                                    "organization",
                                    cfg.default_relationship_type,
                                    f"ct_witnesses:organization:{loc_str}",
                                )
                            )
                        if obh_s and str(obh_s).strip():
                            raw_affiliations.append(
                                (
                                    pid,
                                    wk_s,
                                    str(obh_s).strip(),
                                    "on_behalf_of",
                                    "testified_representing",
                                    f"ct_witnesses:on_behalf_of:{loc_str}",
                                )
                            )
                        if rt_s and str(rt_s).strip():
                            raw_affiliations.append(
                                (
                                    pid,
                                    wk_s,
                                    str(rt_s).strip(),
                                    "raw_text",
                                    cfg.default_relationship_type,
                                    f"ct_witnesses:raw_text:{loc_str}",
                                )
                            )

            if ct_witness_organizations is not None:
                cwo_cols = set(_table_columns(ct_witness_organizations))
                if {"witness_key", "raw_text"}.issubset(cwo_cols):
                    _register_source(con, "v_ct_worg_src", ct_witness_organizations)
                    field_expr = "wo.field" if "field" in cwo_cols else "'raw_text'"
                    for wk, raw_s, fld_s in con.execute(
                        f"""
                        SELECT DISTINCT wo.witness_key, wo.raw_text, {field_expr}
                        FROM v_ct_worg_src wo
                        JOIN v_scoped_wks s ON s.witness_key = wo.witness_key
                        WHERE wo.raw_text IS NOT NULL AND TRIM(wo.raw_text) <> ''
                        """
                    ).fetchall():
                        wk_s = str(wk)
                        pid = active_wk_to_pid[wk_s]
                        fld = str(fld_s or "raw_text")
                        rel_t = (
                            "testified_representing"
                            if fld == "on_behalf_of"
                            else cfg.default_relationship_type
                        )
                        raw_affiliations.append(
                            (
                                pid,
                                wk_s,
                                str(raw_s).strip(),
                                f"ct_witness_organizations.{fld}",
                                rel_t,
                                f"ct_witness_organizations:{wk_s}:{fld}",
                            )
                        )

            if witness_career_claims is not None:
                wcc_cols = set(_table_columns(witness_career_claims))
                if "witness_key" in wcc_cols:
                    _register_source(con, "v_wcc_src", witness_career_claims)
                    oid_expr = "c.spicyentities_org_id" if "spicyentities_org_id" in wcc_cols else "NULL::VARCHAR"
                    org_expr = "c.organization" if "organization" in wcc_cols else "NULL::VARCHAR"
                    cid_expr = "c.claim_id" if "claim_id" in wcc_cols else "c.witness_key"
                    for wk, pre_oid, org_s, cid in con.execute(
                        f"""
                        SELECT DISTINCT c.witness_key, {oid_expr}, {org_expr}, {cid_expr}
                        FROM v_wcc_src c
                        JOIN v_scoped_wks s ON s.witness_key = c.witness_key
                        """
                    ).fetchall():
                        wk_s = str(wk)
                        pid = active_wk_to_pid[wk_s]
                        org_text = str(org_s).strip() if org_s and str(org_s).strip() else ""
                        loc = f"witness_career_claims:{cid}"
                        if cfg.include_wcc_prelinked and pre_oid and str(pre_oid).strip():
                            coid = _canon_org(str(pre_oid).strip())
                            if coid:
                                wcc_prelinked_rows.append(
                                    (pid, wk_s, coid, org_text or coid, loc)
                                )
                        if org_text:
                            raw_affiliations.append(
                                (
                                    pid,
                                    wk_s,
                                    org_text,
                                    "witness_career_claims.organization",
                                    cfg.default_relationship_type,
                                    loc,
                                )
                            )

        # Deduplicate raw affiliation strings and generate exact normalized query keys for DuckDB semi-join.
        distinct_raw_strings = sorted({r[2] for r in raw_affiliations})
        stats["distinct_raw_org_strings"] = len(distinct_raw_strings)

        def _extract_string_variants(
            raw_s: str,
        ) -> tuple[
            str | None,  # noise_reason
            tuple[str, ...],  # exact_keys
            tuple[str, ...],  # the_stripped_keys (checked jointly with exact for ambiguity!)
            tuple[str, ...],  # us_dept_or_prefix_keys
            list[tuple[str, tuple[str, ...], tuple[str, ...]]],  # comma segments: (seg_raw, seg_keys, seg_alt_keys)
        ]:
            s_clean = raw_s.strip().rstrip(":;, ")
            k0 = _witness_org_label_key(s_clean)
            noise_reason = _classify_witness_org_noise(s_clean, k0)
            if noise_reason is not None:
                return noise_reason, (), (), (), []

            exact_keys = _expand_legal_ending_keys(k0)
            the_keys: tuple[str, ...] = ()
            if k0.startswith("the ") and len(k0) > 7:
                no_the = k0[4:].strip()
                if _classify_witness_org_noise(no_the, no_the) is None:
                    the_keys = _expand_legal_ending_keys(no_the)

            us_alt_set: list[str] = []
            m_dept = _US_DEPT_PREFIX_RE.match(s_clean)
            if m_dept:
                dept_body = m_dept.group(1).strip()
                for form in (f"{dept_body} Department", f"Department of {dept_body}"):
                    fk = _witness_org_label_key(form)
                    if fk and _classify_witness_org_noise(form, fk) is None:
                        for ek in _expand_legal_ending_keys(fk):
                            if ek not in us_alt_set:
                                us_alt_set.append(ek)
            m_pref = _US_ORG_PREFIX_RE.match(s_clean)
            if m_pref:
                rest_raw = m_pref.group(1).strip()
                rest_k = _witness_org_label_key(rest_raw)
                if (
                    len(rest_k) >= 10
                    and len(rest_k.split()) >= 2
                    and _classify_witness_org_noise(rest_raw, rest_k) is None
                ):
                    for ek in _expand_legal_ending_keys(rest_k):
                        if ek not in us_alt_set:
                            us_alt_set.append(ek)

            comma_segs: list[tuple[str, tuple[str, ...], tuple[str, ...]]] = []
            if cfg.include_comma_segments and "," in s_clean:
                # Strip trailing "accompanied by ..." and keep ", Inc." / ", LLC" / ", N.A." attached to their org.
                s_for_split = _ACCOMPANIED_BY_TAIL_RE.sub("", s_clean).strip().rstrip(":;, ")
                s_for_split = _COMMA_LEGAL_SUFFIX_RE.sub(r" \1", s_for_split)
                raw_parts = [p.strip().rstrip(":;, ") for p in s_for_split.split(",") if p.strip()]
                region_keys = _US_STATE_NAMES_AND_ABBRS | _GEO_REGION_AND_COUNTRY_KEYS
                for idx_seg, seg in enumerate(raw_parts):
                    if len(seg) < 4:
                        continue
                    sk = _witness_org_label_key(seg)
                    if not sk or sk in _WITNESS_ORG_ROLE_ONLY_SEGMENTS or sk in region_keys:
                        continue
                    if _classify_witness_org_noise(seg, sk) is not None:
                        continue
                    tokens = sk.split()
                    # Guard leading segment when EVERY trailing segment is a pure geo tail
                    # (e.g. "Toronto, Ontario, Canada" or "Salt Lake City, Utah, USA" after tail stripping).
                    if (
                        idx_seg == 0
                        and len(raw_parts) >= 2
                        and _is_pure_geo_tail(raw_parts[1:])
                        and len(tokens) <= 4
                        and not _has_institutional_geo_marker(seg, sk)
                    ):
                        continue
                    # Skip bare city segments (idx_seg >= 1) immediately followed by a US state,
                    # Canadian province, or country (e.g. "Toronto, Ontario, Canada" or
                    # "New York, New York" or "Washington, DC") unless the segment carries an
                    # explicit institutional keyword.
                    next_seg = raw_parts[idx_seg + 1] if idx_seg + 1 < len(raw_parts) else ""
                    next_k = _witness_org_label_key(next_seg) if next_seg else ""
                    if (
                        idx_seg >= 1
                        and next_k in region_keys
                        and len(tokens) <= 3
                        and not _has_institutional_geo_marker(seg, sk)
                    ):
                        continue
                    if len(tokens) == 1:
                        is_acronym = seg.replace("-", "").replace(".", "").isupper() and len(sk) >= 3
                        if not is_acronym:
                            # Reject single-token non-acronym surnames in hearing_representation.AMBIGUOUS_LABELS
                            # or inside 2+/4+/Oxford-comma law-firm partnership lists ("Skadden, Arps, Slate,
                            # Meagher & Flom", "Williams, Novins, and Lamont", "Emerson, Smith, & Jones",
                            # or any trailing partnership suffix like LLP/PLLC/P.C./P.A.).
                            if sk in HEARING_AMBIGUOUS_LABELS or len(sk) < 7:
                                continue
                            trailing_non_geo = [
                                t_seg
                                for t_seg in raw_parts[idx_seg + 1 :]
                                if _witness_org_label_key(t_seg) not in region_keys
                            ]
                            if any(
                                _PARTNERSHIP_AND_OR_AMP_RE.search(t_seg)
                                or _PARTNERSHIP_LEGAL_SUFFIX_RE.search(t_seg)
                                for t_seg in trailing_non_geo
                            ):
                                continue
                        seg_exact: tuple[str, ...] = (sk,)
                        seg_alts: list[str] = []
                    else:
                        seg_exact = _expand_legal_ending_keys(sk)
                        seg_alts = []
                        if sk.startswith("the ") and len(sk) > 7:
                            s_no_the = sk[4:].strip()
                            if (
                                s_no_the not in _WITNESS_ORG_ROLE_ONLY_SEGMENTS
                                and _classify_witness_org_noise(s_no_the, s_no_the) is None
                            ):
                                seg_alts.extend(_expand_legal_ending_keys(s_no_the))
                        m_sdept = _US_DEPT_PREFIX_RE.match(seg)
                        if m_sdept:
                            sd_body = m_sdept.group(1).strip()
                            sd_k = _witness_org_label_key(f"{sd_body} Department")
                            if sd_k and _classify_witness_org_noise(sd_k, sd_k) is None:
                                seg_alts.extend(_expand_legal_ending_keys(sd_k))
                    comma_segs.append((seg, seg_exact, tuple(dict.fromkeys(seg_alts))))

            return None, exact_keys, the_keys, tuple(us_alt_set), comma_segs

        parsed_strings: dict[str, tuple[str | None, tuple[str, ...], tuple[str, ...], tuple[str, ...], list[tuple[str, tuple[str, ...], tuple[str, ...]]]]] = {}
        all_query_keys: set[str] = set()
        for raw_s in distinct_raw_strings:
            pv = _extract_string_variants(raw_s)
            parsed_strings[raw_s] = pv
            if pv[0] is not None:
                continue
            all_query_keys.update(pv[1])
            all_query_keys.update(pv[2])
            all_query_keys.update(pv[3])
            for _, skeys, salts in pv[4]:
                all_query_keys.update(skeys)
                all_query_keys.update(salts)

        # 6. Build Ring-1 active publishable org lookup via one vectorized DuckDB semi-join!
        key_to_ring1_orgs: dict[str, set[str]] = defaultdict(set)
        ring1_org_meta: dict[str, tuple[str | None, str | None]] = {}
        wcc_valid_ring1_orgs: set[str] = set()

        # Register redirect map table in DuckDB for canonical org resolution.
        redir_items = sorted(org_current.items())
        con.register(
            "v_org_redir_map",
            pa.table(
                {
                    "sup_id": pa.array([k for k, _ in redir_items], type=pa.string()),
                    "curr_id": pa.array([v for _, v in redir_items], type=pa.string()),
                }
            ),
        )
        excluded_org_kinds_sql = ", ".join(
            f"'{k}'" for k in sorted(MEGA_CHAMBER_ORG_KINDS | EXCLUDED_SEC_ORG_KINDS)
        )
        mega_names_sql = ", ".join(f"'{n}'" for n in sorted(MEGA_CHAMBER_NORMALIZED_NAMES))

        # Materialize current canonical Ring-1 publishable organizations once inside DuckDB
        # (strictly CURRENT_STATUSES = ('active', 'inactive') and excluding redirected/superseded orgs).
        con.execute(
            f"""
            CREATE TEMP TABLE _ring1_orgs AS
            WITH pr_orgs AS (
                SELECT DISTINCT COALESCE(rm.curr_id, p.subject_entity_id) AS oid
                FROM v_proj p
                LEFT JOIN v_org_redir_map rm ON rm.sup_id = p.subject_entity_id
                WHERE p.audience = 'publishable'
                  AND (starts_with(p.subject_entity_id, 'org:') OR starts_with(p.subject_entity_id, 'ref_org:'))
                UNION
                SELECT DISTINCT COALESCE(rm.curr_id, p.object_entity_id) AS oid
                FROM v_proj p
                LEFT JOIN v_org_redir_map rm ON rm.sup_id = p.object_entity_id
                WHERE p.audience = 'publishable'
                  AND (starts_with(p.object_entity_id, 'org:') OR starts_with(p.object_entity_id, 'ref_org:'))
            ),
            non_sc_orgs AS (
                SELECT DISTINCT COALESCE(rm.curr_id, i.org_id) AS oid
                FROM v_ids i
                LEFT JOIN v_org_redir_map rm ON rm.sup_id = i.org_id
                WHERE i.entity_kind = 'organization'
                  AND i.org_id IS NOT NULL
                  AND i.source_system <> 'state_charter'
            )
            SELECT
                o.org_id,
                o.canonical_name,
                o.org_kind
            FROM v_orgs o
            WHERE o.audience = 'publishable'
              AND COALESCE(o.status, 'active') IN ('active', 'inactive')
              AND o.org_id NOT IN (SELECT sup_id FROM v_org_redir_map)
              AND COALESCE(o.org_kind, '') NOT IN ({excluded_org_kinds_sql})
              AND trim(regexp_replace(lower(COALESCE(o.canonical_name, '')), '[^a-z0-9]+', ' ', 'g'))
                  NOT IN ({mega_names_sql})
              AND (
                  starts_with(o.org_id, 'org:')
                  OR o.org_id IN (SELECT oid FROM pr_orgs)
                  OR o.org_id IN (SELECT oid FROM non_sc_orgs)
              )
            """
        )

        # Validate WCC prelinked org IDs against Ring-1 active publishable orgs.
        wcc_candidate_oids = sorted({r[2] for r in wcc_prelinked_rows})
        if wcc_candidate_oids:
            con.register("v_wcc_oids", pa.table({"oid": pa.array(wcc_candidate_oids, type=pa.string())}))
            for oid, cname, okind in con.execute(
                """
                SELECT r.org_id, r.canonical_name, r.org_kind
                FROM _ring1_orgs r
                JOIN v_wcc_oids w ON w.oid = r.org_id
                """
            ).fetchall():
                oid_s = str(oid)
                wcc_valid_ring1_orgs.add(oid_s)
                ring1_org_meta[oid_s] = (str(cname) if cname else None, str(okind) if okind else None)

        if all_query_keys:
            con.register(
                "v_query_keys",
                pa.table({"k": pa.array(sorted(all_query_keys), type=pa.string())}),
            )
            key_expr_o = registered_sql(normalized_sql("replace(COALESCE(o.canonical_name, ''), '&', ' and ')"))
            key_expr_l = registered_sql(normalized_sql("replace(COALESCE(l.label, ''), '&', ' and ')"))
            for k_val, oid, cname, okind in con.execute(
                f"""
                WITH hits AS (
                    SELECT {key_expr_o} AS k, COALESCE(rm.curr_id, o.org_id) AS org_id
                    FROM v_orgs o
                    LEFT JOIN v_org_redir_map rm ON rm.sup_id = o.org_id
                    WHERE o.audience = 'publishable'
                      AND COALESCE(o.status, 'active') NOT IN ('split', 'withdrawn', 'rekinded')
                      AND o.canonical_name IS NOT NULL
                      AND {key_expr_o} IN (SELECT k FROM v_query_keys)
                    UNION
                    SELECT {key_expr_l} AS k, COALESCE(rm.curr_id, l.entity_id) AS org_id
                    FROM v_labels l
                    LEFT JOIN v_org_redir_map rm ON rm.sup_id = l.entity_id
                    WHERE l.entity_kind = 'organization'
                      AND LOWER(COALESCE(l.label_kind, '')) <> 'matching_alias'
                      AND l.label IS NOT NULL
                      AND {key_expr_l} IN (SELECT k FROM v_query_keys)
                )
                SELECT DISTINCT h.k, r.org_id, r.canonical_name, r.org_kind
                FROM hits h
                JOIN _ring1_orgs r ON r.org_id = h.org_id
                """
            ).fetchall():
                oid_s = str(oid)
                key_to_ring1_orgs[str(k_val)].add(oid_s)
                ring1_org_meta[oid_s] = (str(cname) if cname else None, str(okind) if okind else None)

        def _lookup_owners(keys: Sequence[str]) -> set[str]:
            owners: set[str] = set()
            for k in keys:
                if k in key_to_ring1_orgs:
                    owners.update(key_to_ring1_orgs[k])
            return owners

        # Resolve each distinct raw org string deterministically.
        # Outcome shape: (status, matched_org_id_or_None, matched_text, tie_org_ids_tuple)
        string_outcomes: dict[str, tuple[str, str | None, str, tuple[str, ...]]] = {}
        for raw_s in distinct_raw_strings:
            noise_reason, exact_keys, the_keys, us_alt_keys, comma_segs = parsed_strings[raw_s]
            if noise_reason is not None:
                string_outcomes[raw_s] = ("noise_state_chamber_cred", None, "", ())
                continue

            exact_owners = _lookup_owners(exact_keys)
            the_owners = _lookup_owners(the_keys) if the_keys else set()
            combined_t1 = exact_owners | the_owners

            if len(combined_t1) >= 2:
                string_outcomes[raw_s] = (
                    "ambiguous_org_tie",
                    None,
                    raw_s.strip().rstrip(":;, "),
                    tuple(sorted(combined_t1)),
                )
                continue
            if len(exact_owners) == 1:
                oid = next(iter(exact_owners))
                string_outcomes[raw_s] = ("exact_or_norm_org", oid, raw_s.strip().rstrip(":;, "), (oid,))
                continue
            if len(the_owners) == 1:
                oid = next(iter(the_owners))
                string_outcomes[raw_s] = (
                    "strip_leading_the_or_us_dept",
                    oid,
                    raw_s.strip().rstrip(":;, "),
                    (oid,),
                )
                continue

            # Tier 2: U.S. Department / United States prefix normalization.
            if us_alt_keys:
                us_owners = _lookup_owners(us_alt_keys)
                if len(us_owners) == 1:
                    oid = next(iter(us_owners))
                    string_outcomes[raw_s] = (
                        "strip_leading_the_or_us_dept",
                        oid,
                        raw_s.strip().rstrip(":;, "),
                        (oid,),
                    )
                    continue
                if len(us_owners) >= 2:
                    string_outcomes[raw_s] = (
                        "ambiguous_org_tie",
                        None,
                        raw_s.strip().rstrip(":;, "),
                        tuple(sorted(us_owners)),
                    )
                    continue

            # Tier 3: Optional non-geo comma-segment extraction (fail-closed on multi-org ties).
            if cfg.include_comma_segments and comma_segs:
                seg_matched_orgs: dict[str, str] = {}
                seg_ambig_orgs: set[str] = set()
                for seg_raw, seg_exact, seg_alts in comma_segs:
                    seg_own = _lookup_owners(seg_exact) | _lookup_owners(seg_alts)
                    if len(seg_own) >= 2:
                        seg_ambig_orgs.update(seg_own)
                    elif len(seg_own) == 1:
                        oid = next(iter(seg_own))
                        seg_matched_orgs.setdefault(oid, seg_raw)
                if seg_ambig_orgs or len(seg_matched_orgs) >= 2:
                    all_ties = sorted(seg_ambig_orgs | set(seg_matched_orgs.keys()))
                    string_outcomes[raw_s] = (
                        "ambiguous_org_tie",
                        None,
                        raw_s.strip().rstrip(":;, "),
                        tuple(all_ties),
                    )
                    continue
                if len(seg_matched_orgs) == 1:
                    oid, seg_txt = next(iter(seg_matched_orgs.items()))
                    string_outcomes[raw_s] = ("comma_segment_unique_org", oid, seg_txt, (oid,))
                    continue

            string_outcomes[raw_s] = ("unmatched_org_str", None, "", ())

        # 7. Fetch preferred canonical (object_system, object_identifier) anchor for all matched org_ids.
        matched_oids = sorted(
            {
                outcome[1]
                for outcome in string_outcomes.values()
                if outcome[1] is not None
            }
            | wcc_valid_ring1_orgs
        )
        org_anchor: dict[str, tuple[str | None, str | None]] = {}
        if matched_oids:
            con.register("v_matched_oids", pa.table({"oid": pa.array(matched_oids, type=pa.string())}))
            anchors_by_oid: dict[str, list[tuple[int, int, str, str]]] = defaultdict(list)
            for oid, ssys, sid, is_prim in con.execute(
                """
                SELECT COALESCE(rm.curr_id, i.org_id) AS org_id,
                       i.source_system,
                       i.source_identifier,
                       COALESCE(i.is_primary, FALSE)
                FROM v_ids i
                LEFT JOIN v_org_redir_map rm ON rm.sup_id = i.org_id
                JOIN v_matched_oids m ON m.oid = COALESCE(rm.curr_id, i.org_id)
                WHERE i.entity_kind = 'organization'
                  AND i.audience = 'publishable'
                """
            ).fetchall():
                ssys_s = str(ssys)
                sid_s = str(sid)
                prio = _HEARING_ORG_ANCHOR_PRIORITY.get(ssys_s, 99)
                anchors_by_oid[str(oid)].append((prio, 0 if is_prim else 1, ssys_s, sid_s))
            for oid, items in anchors_by_oid.items():
                items.sort()
                org_anchor[oid] = (items[0][2], items[0][3])

        # 8. Emit candidates, disputed-UEI holds, ambiguous-tie holds, and person-level rollup.
        tier_priority = (
            "wcc_prelinked_dark_value",
            "exact_or_norm_org",
            "strip_leading_the_or_us_dept",
            "comma_segment_unique_org",
            "disputed_hearing_uei_held",
            "ambiguous_org_tie",
            "unmatched_org_str",
            "noise_state_chamber_cred",
            "no_org_string_blank",
        )
        tier_rank = {t: idx for idx, t in enumerate(tier_priority)}

        dedup_candidates: dict[tuple[str, str, str], WitnessOrgAffiliationCandidate] = {}
        queue_entries: list[QueueEntry] = []
        person_best_tier: dict[str, str] = {}

        def _record_person_tier(pid: str, tier: str) -> None:
            prev = person_best_tier.get(pid)
            if prev is None or tier_rank[tier] < tier_rank[prev]:
                person_best_tier[pid] = tier

        def _register_candidate_or_disputed(
            *,
            pid: str,
            wk: str,
            rel_type: str,
            oid: str,
            tier: str,
            raw_text: str,
            matched_text: str,
            source_field: str,
            locator: str,
        ) -> None:
            if oid in disputed_org_ids:
                stats["held_disputed_hearing_uei"] += 1
                _record_person_tier(pid, "disputed_hearing_uei_held")
                obj_sys, obj_id = org_anchor.get(oid, ("org_id", oid))
                detail = json.dumps(
                    {
                        "matched_org_id": oid,
                        "matched_org_canonical_name": ring1_org_meta.get(oid, (None, None))[0],
                        "match_tier": tier,
                        "raw_org_text": raw_text,
                        "source_field": source_field,
                        "reason": "DISPUTED_HEARING_UEIS",
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                )
                queue_entries.append(
                    QueueEntry(
                        queue_id=_queue_id(
                            CATEGORY_WITNESS_ORG_DISPUTED_UEI,
                            ("ct_witness_appearance", wk),
                            (obj_sys or "org_id", obj_id or oid),
                            cfg.method_version,
                        ),
                        category=CATEGORY_WITNESS_ORG_DISPUTED_UEI,
                        reason="candidate org holds a DISPUTED_HEARING_UEIS SAM UEI; held fail-closed",
                        left_source_system="ct_witness_appearance",
                        left_source_identifier=wk,
                        right_source_system=obj_sys or "org_id",
                        right_source_identifier=obj_id or oid,
                        proposed="hold",
                        evidence_grade=None,
                        method_version=cfg.method_version,
                        locator=locator,
                        detail=detail,
                        source_sha256=_sha256_str(f"{locator}|{oid}"),
                        disposition="open",
                        ruling="pending-review",
                    )
                )
                return

            _record_person_tier(pid, tier)
            cname = ring1_org_meta.get(oid, (None, None))[0]
            obj_sys, obj_id = org_anchor.get(oid, (None, None))
            cid = "woa-" + sha256(f"{wk}|{rel_type}|{oid}|{tier}".encode("utf-8")).hexdigest()[:16]
            cand = WitnessOrgAffiliationCandidate(
                candidate_id=cid,
                witness_person_id=pid,
                witness_key=wk,
                relationship_type=rel_type,
                matched_org_id=oid,
                matched_org_canonical_name=cname,
                object_system=obj_sys,
                object_identifier=obj_id,
                match_tier=tier,
                raw_org_text=raw_text,
                matched_text=matched_text,
                source_field=source_field,
                evidence_locator=locator,
                method_version=cfg.method_version,
                actor=cfg.actor,
                audience=DEFAULT_AUDIENCE,
            )
            dedup_key = (wk, rel_type, oid)
            prev = dedup_candidates.get(dedup_key)
            if prev is None or tier_rank[tier] < tier_rank[prev.match_tier]:
                dedup_candidates[dedup_key] = cand

        # Process WCC prelinked dark value first.
        for pid, wk, coid, raw_text, locator in sorted(wcc_prelinked_rows):
            if coid not in wcc_valid_ring1_orgs:
                stats["skipped_wcc_non_ring1_org"] += 1
                continue
            _register_candidate_or_disputed(
                pid=pid,
                wk=wk,
                rel_type=cfg.default_relationship_type,
                oid=coid,
                tier="wcc_prelinked_dark_value",
                raw_text=raw_text,
                matched_text=raw_text,
                source_field="witness_career_claims.spicyentities_org_id",
                locator=locator,
            )

        # Process raw affiliation strings.
        for pid, wk, raw_s, source_field, rel_type, locator in sorted(raw_affiliations):
            status, matched_oid, matched_text, tie_oids = string_outcomes[raw_s]
            if status in ("exact_or_norm_org", "strip_leading_the_or_us_dept", "comma_segment_unique_org"):
                assert matched_oid is not None
                _register_candidate_or_disputed(
                    pid=pid,
                    wk=wk,
                    rel_type=rel_type,
                    oid=matched_oid,
                    tier=status,
                    raw_text=raw_s,
                    matched_text=matched_text,
                    source_field=source_field,
                    locator=locator,
                )
            elif status == "ambiguous_org_tie":
                stats["held_ambiguous_org_tie_rows"] += 1
                _record_person_tier(pid, "ambiguous_org_tie")
                tie_hash = _sha256_str("|".join(tie_oids))[:16]
                detail = json.dumps(
                    {
                        "reason": "ambiguous_org_tie",
                        "raw_org_text": raw_s,
                        "source_field": source_field,
                        "candidate_org_ids": list(tie_oids[:10]),
                        "candidate_org_count": len(tie_oids),
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                )
                queue_entries.append(
                    QueueEntry(
                        queue_id=_queue_id(
                            CATEGORY_WITNESS_ORG_AMBIGUOUS,
                            ("ct_witness_appearance", wk),
                            ("org_tie", tie_hash),
                            cfg.method_version,
                        ),
                        category=CATEGORY_WITNESS_ORG_AMBIGUOUS,
                        reason=f"ambiguous_org_tie: matched {len(tie_oids)} Ring-1 canonical organizations",
                        left_source_system="ct_witness_appearance",
                        left_source_identifier=wk,
                        right_source_system="org_mention",
                        right_source_identifier=tie_hash,
                        proposed="hold",
                        evidence_grade=None,
                        method_version=cfg.method_version,
                        locator=locator,
                        detail=detail,
                        source_sha256=_sha256_str(f"{locator}|{raw_s}"),
                        disposition="open",
                        ruling="pending-review",
                    )
                )
            elif status == "noise_state_chamber_cred":
                stats["skipped_noise_or_geo_rows"] += 1
                _record_person_tier(pid, "noise_state_chamber_cred")
            else:
                stats["unmatched_org_rows"] += 1
                _record_person_tier(pid, "unmatched_org_str")

        candidates = sorted(
            dedup_candidates.values(),
            key=lambda c: (c.witness_person_id, c.witness_key, c.relationship_type, c.matched_org_id),
        )

        # In default emit_mode == "review_queue", queue every candidate link for audit!
        if cfg.emit_mode == "review_queue":
            for cand in candidates:
                detail = json.dumps(
                    {
                        "candidate_id": cand.candidate_id,
                        "witness_person_id": cand.witness_person_id,
                        "relationship_type": cand.relationship_type,
                        "matched_org_id": cand.matched_org_id,
                        "matched_org_canonical_name": cand.matched_org_canonical_name,
                        "match_tier": cand.match_tier,
                        "raw_org_text": cand.raw_org_text,
                        "matched_text": cand.matched_text,
                        "source_field": cand.source_field,
                        "audience": DEFAULT_AUDIENCE,
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                )
                queue_entries.append(
                    QueueEntry(
                        queue_id=_queue_id(
                            CATEGORY_WITNESS_ORG_CANDIDATE,
                            ("ct_witness_appearance", cand.witness_key),
                            (cand.object_system or "org_id", cand.object_identifier or cand.matched_org_id),
                            f"{cfg.method_version}:{cand.relationship_type}",
                        ),
                        category=CATEGORY_WITNESS_ORG_CANDIDATE,
                        reason=(
                            f"1-to-1 Ring-1 witness org affiliation candidate ({cand.match_tier}, "
                            f"{cand.relationship_type}) awaiting audit"
                        ),
                        left_source_system="ct_witness_appearance",
                        left_source_identifier=cand.witness_key,
                        right_source_system=cand.object_system or "org_id",
                        right_source_identifier=cand.object_identifier or cand.matched_org_id,
                        proposed="review",
                        evidence_grade=None,
                        method_version=cfg.method_version,
                        locator=cand.evidence_locator,
                        detail=detail,
                        source_sha256=_sha256_str(f"{cand.evidence_locator}|{cand.matched_org_id}"),
                        disposition="open",
                        ruling="pending-review",
                    )
                )

        person_rollup = {t: 0 for t in tier_priority}
        for pid in scoped_people:
            tier = person_best_tier.get(pid, "no_org_string_blank")
            person_rollup[tier] += 1

        cand_by_tier = Counter(c.match_tier for c in candidates)
        cand_by_rel = Counter(c.relationship_type for c in candidates)
        strict_people = (
            person_rollup["wcc_prelinked_dark_value"]
            + person_rollup["exact_or_norm_org"]
            + person_rollup["strip_leading_the_or_us_dept"]
        )
        total_matched_people = strict_people + person_rollup["comma_segment_unique_org"]

        candidate_links_tbl = _candidates_to_table(candidates)
        emitted_links_tbl = (
            candidate_links_tbl
            if cfg.emit_mode == "internal_candidates"
            else _empty_witness_org_table()
        )
        review_queue_tbl = _queue_entries_to_table(queue_entries)
        queue_by_cat = Counter(review_queue_tbl["category"].to_pylist()) if review_queue_tbl.num_rows else Counter()

        summary: dict[str, Any] = {
            "actor": cfg.actor,
            "audience": DEFAULT_AUDIENCE,
            "emit_mode": cfg.emit_mode,
            "method_version": cfg.method_version,
            "as_of": cfg.as_of.isoformat(),
            "include_comma_segments": cfg.include_comma_segments,
            "include_wcc_prelinked": cfg.include_wcc_prelinked,
            "unreached_only": cfg.unreached_only,
            "candidate_links_total": len(candidates),
            "emitted_links_total": emitted_links_tbl.num_rows,
            "review_queue_total": review_queue_tbl.num_rows,
            "distinct_witness_people_matched": len({c.witness_person_id for c in candidates}),
            "distinct_witness_people_strict": strict_people,
            "distinct_witness_people_with_comma": total_matched_people,
            "distinct_orgs_matched": len({c.matched_org_id for c in candidates}),
            "person_rollup": person_rollup,
            "candidates_by_tier": dict(sorted(cand_by_tier.items())),
            "candidates_by_relationship_type": dict(sorted(cand_by_rel.items())),
            "review_queue_by_category": dict(sorted(queue_by_cat.items())),
            "diagnostics": dict(sorted(stats.items())),
        }

        return WitnessOrgMatchResult(
            config=cfg,
            candidates=candidates,
            queue_entries=queue_entries,
            candidate_links=candidate_links_tbl,
            emitted_links=emitted_links_tbl,
            review_queue=review_queue_tbl,
            summary=summary,
        )
    finally:
        con.close()


# --- Offline Evaluation Harness (challenge.jsonl + Local LittleSis Enclave, Zero CorpFam!) --------


def _assert_no_corpfam_path(path: Path | str | None) -> None:
    if path is None:
        return
    raw_str = str(path).lower()
    resolved_str = str(Path(path).resolve()).lower()
    if "corpfam" in raw_str or "corpfam" in resolved_str:
        raise ValueError(
            f"Zero-circularity policy violated: person_corroboration evaluator MUST NEVER read CorpFam paths ({path})"
        )


def _clopper_pearson_one_sided_lower(successes: int, n: int, *, alpha: float = ALPHA) -> float:
    """Exact one-sided Clopper-Pearson lower bound at significance level ``alpha``."""
    if n <= 0:
        raise ValueError(f"n must be positive, got {n}")
    if successes <= 0:
        return 0.0
    if successes >= n:
        return float(alpha ** (1.0 / n))
    return float(beta_ppf(alpha, float(successes), float(n - successes + 1)))


def _log_comb(a: int, b: int) -> float:
    if b < 0 or b > a:
        return float("-inf")
    return math.lgamma(a + 1) - math.lgamma(b + 1) - math.lgamma(a - b + 1)


def _hypergeom_tail_gt_alpha(N: int, M: int, n: int, k: int, alpha: float) -> bool:
    """Return True iff ``P(X >= k | N, M, n) > alpha`` for ``X ~ Hypergeometric(N, M, n)``.

    Uses exact arbitrary-precision integer ``math.comb`` + rational comparison whenever
    ``N <= 5000`` or ``min(n, N - n) <= 500`` (zero float overflow or rounding error),
    falling back to log-gamma log-sum-exp for very large ``N`` and ``n``.
    """
    lo_x = max(0, n - (N - M))
    hi_x = min(n, M)
    if k <= lo_x:
        return True
    if k > hi_x:
        return False

    if N <= 5000 or min(n, N - n) <= 500:
        denom = math.comb(N, n)
        num = sum(math.comb(M, x) * math.comb(N - M, n - x) for x in range(k, hi_x + 1))
        alpha_frac = Fraction(str(alpha))
        return num * alpha_frac.denominator > alpha_frac.numerator * denom

    log_denom = _log_comb(N, n)
    log_alpha = math.log(alpha)
    # Sum upper-tail log-probabilities via log-sum-exp; stop early once past the mode and negligible.
    mode = (n + 1) * (M + 1) // (N + 2)
    log_terms: list[float] = []
    max_lp = float("-inf")
    for x in range(k, hi_x + 1):
        lp = _log_comb(M, x) + _log_comb(N - M, n - x) - log_denom
        log_terms.append(lp)
        if lp > max_lp:
            max_lp = lp
        elif x > mode and lp < max_lp - 40.0:
            break
    log_tail = max_lp + math.log(sum(math.exp(lp - max_lp) for lp in log_terms))
    return log_tail > log_alpha


def hypergeometric_lower_bound(
    N: int,
    n: int,
    k: int,
    *,
    alpha: float = ALPHA,
) -> float:
    """Exact one-sided ``(1 - alpha)`` finite-population hypergeometric lower bound on ``M / N``.

    Given a finite population of size ``N`` sampled without replacement ``n`` times with ``k``
    observed true positives (``0 <= k <= n <= N``), returns ``M_lb / N`` where ``M_lb`` is the
    smallest integer ``M`` in ``[k, N - (n - k)]`` satisfying ``P(X >= k | N, M, n) > alpha``.

    Properties:
    - When ``n == N`` (100% census), returns exact ``k / N`` (``1.0`` when ``k == N``).
    - Monotonically tightens toward Clopper-Pearson as ``N -> infinity`` with fixed ``(n, k)``.
    """
    if isinstance(N, bool) or not isinstance(N, int) or N < 1:
        raise ValueError(f"N must be a positive int, got {N!r}")
    if isinstance(n, bool) or not isinstance(n, int) or n < 1 or n > N:
        raise ValueError(f"n must be an int in [1, N={N}], got {n!r}")
    if isinstance(k, bool) or not isinstance(k, int) or k < 0 or k > n:
        raise ValueError(f"k must be an int in [0, n={n}], got {k!r}")
    if (
        isinstance(alpha, bool)
        or not isinstance(alpha, (int, float))
        or not math.isfinite(alpha)
        or not (0.0 < float(alpha) < 1.0)
    ):
        raise ValueError(f"alpha must be a finite float strictly in (0, 1), got {alpha!r}")
    alpha_f = float(alpha)

    if k == 0:
        return 0.0
    if n == N:
        return float(k / N)

    # Binary search for smallest M in [k, N - (n - k)] with P(X >= k | N, M, n) > alpha.
    lo = k
    hi = N - (n - k)
    while lo < hi:
        mid = (lo + hi) // 2
        if _hypergeom_tail_gt_alpha(N, mid, n, k, alpha_f):
            hi = mid
        else:
            lo = mid + 1
    return float(lo / N)


def evaluate_against_challenge(
    proposals_tbl: pa.Table,
    catalog: CatalogTables | Path | str,
    *,
    challenge_path: Path = CHALLENGE_PATH,
) -> dict[str, Any]:
    """Replay ``evaluation/challenge.jsonl`` over existing catalog + transitive closure of ``proposals_tbl``.

    Any merged ``expected == "different"`` person pair is a hard fail (`violations > 0`).
    """
    _assert_no_corpfam_path(challenge_path)
    tables = CatalogTables.from_dir(catalog) if isinstance(catalog, (Path, str)) else catalog
    items = [it for it in load_challenge(challenge_path) if it.get("entity_kind") == "person"]

    # Read existing active judgements FIRST so ALL active positive endpoints are resolved
    # before querying entity_identifiers (ensuring transitive existing-positive chains never drop).
    existing_j = _read_table(
        tables.entity_judgements,
        columns=[
            "entity_kind",
            "left_source_system",
            "left_source_identifier",
            "right_source_system",
            "right_source_identifier",
            "judgement",
            "retracted_at",
        ],
    )
    active_neg: set[tuple[tuple[str, str], tuple[str, str]]] = set()
    active_pos: set[tuple[tuple[str, str], tuple[str, str]]] = set()
    existing_pos_pairs: list[tuple[tuple[str, str], tuple[str, str]]] = []

    wanted_pairs: set[tuple[str, str]] = set()
    for it in items:
        wanted_pairs.add((it["left"]["system"], it["left"]["id"]))
        wanted_pairs.add((it["right"]["system"], it["right"]["id"]))
    prop_rows = proposals_tbl.to_pylist()
    for pr in prop_rows:
        wanted_pairs.add((str(pr["left_source_system"]), str(pr["left_source_identifier"])))
        wanted_pairs.add((str(pr["right_source_system"]), str(pr["right_source_identifier"])))

    for row in existing_j.to_pylist():
        if row.get("entity_kind") != "person" or row.get("retracted_at") is not None:
            continue
        left = (str(row["left_source_system"]), str(row["left_source_identifier"]))
        right = (str(row["right_source_system"]), str(row["right_source_identifier"]))
        pair = tuple(sorted((left, right)))
        if row["judgement"] == "positive":
            active_pos.add(pair)
            existing_pos_pairs.append((left, right))
            wanted_pairs.add(left)
            wanted_pairs.add(right)
        elif row["judgement"] == "negative":
            active_neg.add(pair)

    con = duckdb.connect()
    try:
        _register_source(con, "v_ids", tables.entity_identifiers)
        want_tbl = pa.table(
            {
                "s": pa.array([s for s, _ in sorted(wanted_pairs)], type=pa.string()),
                "v": pa.array([v for _, v in sorted(wanted_pairs)], type=pa.string()),
            }
        )
        con.register("v_want", want_tbl)

        hop: dict[str, str] = {}
        if tables.entity_redirects is not None:
            _register_source(con, "v_redir", tables.entity_redirects)
            for sup, cur in con.execute(
                "SELECT superseded_id, current_id FROM v_redir WHERE entity_kind = 'person'"
            ).fetchall():
                hop[str(sup)] = str(cur)

        key_to_entity: dict[tuple[str, str], str] = {}
        for s, v, pid in con.execute(
            """
            SELECT i.source_system, i.source_identifier, i.person_id
            FROM v_ids i
            JOIN v_want w ON w.s = i.source_system AND w.v = i.source_identifier
            WHERE i.entity_kind = 'person' AND i.person_id IS NOT NULL
            """
        ).fetchall():
            key_to_entity[(str(s), str(v))] = hop.get(str(pid), str(pid))
    finally:
        con.close()

    # Build closure over existing entities + ALL existing active positive judgements + proposed positives.
    uf = _UnionFind()
    for left, right in existing_pos_pairs:
        ea = key_to_entity.get(left, f"key:{left[0]}:{left[1]}")
        eb = key_to_entity.get(right, f"key:{right[0]}:{right[1]}")
        uf.union(ea, eb)

    # Record (node, stratum_key) first, then map to final roots AFTER all unions complete so
    # Union-Find reparenting never drops a violating stratum!
    proposed_nodes_with_strata: list[tuple[str, str]] = []
    for pr in prop_rows:
        if pr.get("entity_kind") != "person" or pr.get("judgement") != "positive" or pr.get("retracted_at") is not None:
            continue
        left = (str(pr["left_source_system"]), str(pr["left_source_identifier"]))
        right = (str(pr["right_source_system"]), str(pr["right_source_identifier"]))
        pair = tuple(sorted((left, right)))
        active_pos.add(pair)
        ea = key_to_entity.get(left, f"key:{left[0]}:{left[1]}")
        eb = key_to_entity.get(right, f"key:{right[0]}:{right[1]}")
        uf.union(ea, eb)
        left_sys, right_sys = sorted((left[0], right[0]))
        stratum_key = f"person:{left_sys}~{right_sys}@{pr['method_version']}"
        proposed_nodes_with_strata.append((ea, stratum_key))

    proposed_by_comp: dict[str, set[str]] = defaultdict(set)
    for node, stratum_key in proposed_nodes_with_strata:
        proposed_by_comp[uf.find(node)].add(stratum_key)

    violations: list[dict[str, Any]] = []
    violating_strata: set[str] = set()
    checked = 0
    for it in items:
        left = (it["left"]["system"], it["left"]["id"])
        right = (it["right"]["system"], it["right"]["id"])
        ea = key_to_entity.get(left)
        eb = key_to_entity.get(right)
        pair = tuple(sorted((left, right)))
        if ea is None or eb is None:
            node_a = ea if ea is not None else f"key:{left[0]}:{left[1]}"
            node_b = eb if eb is not None else f"key:{right[0]}:{right[1]}"
            if it["expected"] == "different":
                if uf.find(node_a) == uf.find(node_b):
                    violations.append({"item_id": it["item_id"], "category": it["category"], "violation": "merged"})
                    violating_strata.update(proposed_by_comp.get(uf.find(node_a), ()))
                elif pair in active_pos:
                    violations.append({"item_id": it["item_id"], "category": it["category"], "violation": "positive-judgement"})
            continue
        checked += 1
        same_comp = uf.find(ea) == uf.find(eb)
        if it["expected"] == "different":
            if same_comp:
                violations.append({"item_id": it["item_id"], "category": it["category"], "violation": "merged"})
                violating_strata.update(proposed_by_comp.get(uf.find(ea), ()))
            elif pair in active_pos:
                violations.append({"item_id": it["item_id"], "category": it["category"], "violation": "positive-judgement"})
            elif it.get("negative_required") and pair not in active_neg:
                violations.append({"item_id": it["item_id"], "category": it["category"], "violation": "negative-missing"})
        elif it["expected"] == "same":
            if not same_comp:
                violations.append({"item_id": it["item_id"], "category": it["category"], "violation": "split"})
            elif pair in active_neg:
                violations.append({"item_id": it["item_id"], "category": it["category"], "violation": "negative-judgement"})

    return {
        "challenge_path": str(challenge_path),
        "person_items_total": len(items),
        "person_items_landed": checked,
        "violations_count": len(violations),
        "passed": len(violations) == 0,
        "violating_strata": sorted(violating_strata),
        "violations": violations,
    }


def _parse_littlesis_birth_year(start_date: Any) -> int | None:
    if not isinstance(start_date, str) or len(start_date) < 4:
        return None
    prefix = start_date[:4]
    if prefix.isdigit():
        yr = int(prefix)
        if 1800 <= yr <= 2030:
            return yr
    return None


@dataclass(slots=True)
class _LittleSisPerson:
    entity_id: int
    name: str
    parsed: sdp.NormalizedPersonName
    middle: str | None
    suffix: str | None
    birth_year: int | None
    bioguide_id: str | None
    qid: str | None
    blurb: str
    org_ids: set[int] = field(default_factory=set)


@dataclass(slots=True)
class _LittleSisOrg:
    entity_id: int
    name: str
    match_keys: frozenset[str]
    sec_cik: str | None
    lda_registrant_id: str | None
    qid: str | None


def _load_littlesis_index(
    littlesis_dir: Path,
    *,
    target_surnames: frozenset[str],
) -> tuple[dict[str, list[_LittleSisPerson]], dict[int, _LittleSisOrg], dict[str, int]]:
    """Read local LittleSis entities.json.gz and relationships.json.gz strictly read-only.

    Filters Person indexing to ``target_surnames`` for fast memory-bounded evaluation while
    preserving exact LittleSis entity/org relationship coverage.
    """
    _assert_no_corpfam_path(littlesis_dir)
    ent_path = littlesis_dir / "entities.json.gz"
    rel_path = littlesis_dir / "relationships.json.gz"
    _assert_no_corpfam_path(ent_path)
    _assert_no_corpfam_path(rel_path)
    if not ent_path.is_file() or not rel_path.is_file():
        raise FileNotFoundError(
            f"LittleSis enclave files missing under {littlesis_dir} "
            "(expected entities.json.gz and relationships.json.gz)"
        )

    with gzip.open(ent_path, "rt", encoding="utf-8") as fh:
        raw_entities = json.load(fh)

    people_by_id: dict[int, _LittleSisPerson] = {}
    people_by_surname: dict[str, list[_LittleSisPerson]] = defaultdict(list)
    orgs_by_id: dict[int, _LittleSisOrg] = {}
    person_by_ext_id: dict[str, int] = {}

    for rec in raw_entities:
        attrs = rec.get("attributes") or {}
        eid = int(attrs["id"])
        pext_kind = attrs.get("primary_ext")
        exts = attrs.get("extensions") or {}

        if pext_kind == "Person":
            raw_name = str(attrs.get("name") or "").strip()
            pext = exts.get("Person") or {}
            parsed = sdp.normalize_person_name(raw_name)
            candidate_surnames = set()
            if parsed.last:
                candidate_surnames.add(parsed.last)
            if parsed.family_tokens:
                candidate_surnames.add(parsed.family_tokens[-1])
            p_last_raw = (pext.get("name_last") or "").strip()
            if p_last_raw:
                p_last_norm = sdp.normalize_person_name(f"Placeholder {p_last_raw}").last
                if p_last_norm:
                    candidate_surnames.add(p_last_norm)
            if target_surnames and not (candidate_surnames & target_surnames):
                continue

            mid_raw = (pext.get("name_middle") or "").strip() or parsed.middle or None
            suf_raw = (pext.get("name_suffix") or "").strip() or parsed.suffix or None
            suf_norm = sdp.normalize_suffix(suf_raw) if suf_raw else None
            bio = (exts.get("ElectedRepresentative") or {}).get("bioguide_id")
            bio_s = str(bio).strip().upper() if bio else None
            qid = attrs.get("qid")
            qid_s = str(qid).strip().upper() if qid else None
            blurb = " ".join(
                part
                for part in (str(attrs.get("blurb") or ""), str(attrs.get("summary") or "")[:400])
                if part
            ).lower()
            lsp = _LittleSisPerson(
                entity_id=eid,
                name=raw_name,
                parsed=parsed,
                middle=mid_raw.lower() if mid_raw else None,
                suffix=suf_norm or None,
                birth_year=_parse_littlesis_birth_year(attrs.get("start_date")),
                bioguide_id=bio_s,
                qid=qid_s,
                blurb=blurb,
            )
            people_by_id[eid] = lsp
            for sk in candidate_surnames:
                people_by_surname[sk].append(lsp)
            if bio_s:
                person_by_ext_id[f"bioguide:{bio_s}"] = eid
            if qid_s:
                person_by_ext_id[f"wikidata:{qid_s}"] = eid

        elif pext_kind == "Org":
            oname = str(attrs.get("name") or "").strip()
            aliases = attrs.get("aliases") or []
            mkeys = {_normalize_org_match_key(oname)}
            for al in aliases:
                if isinstance(al, str):
                    mk = _normalize_org_match_key(al)
                    if mk:
                        mkeys.add(mk)
            mkeys.discard("")
            sec_raw = (exts.get("PublicCompany") or {}).get("sec_cik")
            sec_cik = str(sec_raw).strip().zfill(10) if sec_raw and str(sec_raw).strip().isdigit() else None
            lda_raw = (exts.get("Org") or {}).get("lda_registrant_id")
            lda_id = str(lda_raw).strip() if lda_raw else None
            qid = attrs.get("qid")
            qid_s = str(qid).strip().upper() if qid else None
            orgs_by_id[eid] = _LittleSisOrg(
                entity_id=eid,
                name=oname,
                match_keys=frozenset(mkeys),
                sec_cik=sec_cik,
                lda_registrant_id=lda_id,
                qid=qid_s,
            )

    del raw_entities

    # Stream relationships to attach org_ids to indexed LittleSis Person records.
    if people_by_id:
        with gzip.open(rel_path, "rt", encoding="utf-8") as fh:
            raw_rels = json.load(fh)
        for rec in raw_rels:
            attrs = rec.get("attributes") or {}
            e1 = attrs.get("entity1_id")
            e2 = attrs.get("entity2_id")
            if e1 is None or e2 is None:
                continue
            i1, i2 = int(e1), int(e2)
            if i1 in people_by_id and i2 in orgs_by_id:
                people_by_id[i1].org_ids.add(i2)
            elif i2 in people_by_id and i1 in orgs_by_id:
                people_by_id[i2].org_ids.add(i1)
        del raw_rels

    return people_by_surname, orgs_by_id, person_by_ext_id


def _littlesis_org_matches_catalog(
    ls_org: _LittleSisOrg,
    *,
    cat_org_name_keys: frozenset[str],
    cat_sec_ciks: frozenset[str],
    cat_lda_regs: frozenset[str],
    cat_qids: frozenset[str],
) -> bool:
    if ls_org.sec_cik and ls_org.sec_cik in cat_sec_ciks:
        return True
    if ls_org.lda_registrant_id and ls_org.lda_registrant_id in cat_lda_regs:
        return True
    if ls_org.qid and ls_org.qid in cat_qids:
        return True
    if ls_org.match_keys & cat_org_name_keys:
        return True
    return False


def _littlesis_person_matches_side(
    lsp: _LittleSisPerson,
    side_parsed: sdp.NormalizedPersonName,
    side_birth_year: int | None,
) -> tuple[bool, bool]:
    """Return ``(compatible, explicit_bio_conflict)`` between a LittleSis Person and one catalog side."""
    if not surnames_compatible(lsp.parsed, side_parsed):
        return False, False
    g_ok, _ = _given_names_match(lsp.parsed.effective_given, side_parsed.effective_given)
    if not g_ok:
        return False, False
    if sdp.middle_names_conflict(lsp.middle, side_parsed.middle or None):
        return False, True
    if sdp.suffixes_conflict(lsp.suffix, side_parsed.suffix or None):
        return False, True
    if lsp.birth_year is not None and side_birth_year is not None and abs(lsp.birth_year - side_birth_year) > 1:
        return False, True
    return True, False


def evaluate_against_littlesis(
    proposals_tbl: pa.Table,
    catalog_tables_dir: CatalogTables | Path | str,
    littlesis_dir: Path | str,
    *,
    audit_sample_size: int = 50,
    seed: int = 20261225,
) -> dict[str, Any]:
    """Evaluate proposed witness-unification strata against the local offline LittleSis enclave.

    Strictly read-only; refuses any CorpFam path. Computes per-stratum point precision,
    one-sided 95% Wilson lower bound, one-sided 95% Clopper-Pearson lower bound, ratification
    eligibility (``LB >= 0.99``), and a stratified blind-audit review packet compatible with
    ``precision.make_json_audit_validator``.
    """
    ls_path = Path(littlesis_dir)
    _assert_no_corpfam_path(ls_path)
    tables = (
        CatalogTables.from_dir(catalog_tables_dir)
        if isinstance(catalog_tables_dir, (Path, str))
        else catalog_tables_dir
    )

    prop_rows = proposals_tbl.to_pylist()
    if not prop_rows:
        return {
            "littlesis_dir": str(ls_path),
            "proposals_evaluated": 0,
            "covered_total": 0,
            "confirmed_same_total": 0,
            "conflicts_total": 0,
            "unmatched_total": 0,
            "strata": {},
            "audit_packets": {},
        }

    # Resolve proposed identifiers to people, names, birth years, external IDs, and shared org metadata.
    wanted_keys: set[tuple[str, str]] = set()
    wanted_orgs: set[str] = set()
    parsed_rationales: list[dict[str, Any]] = []
    for row in prop_rows:
        wanted_keys.add((str(row["left_source_system"]), str(row["left_source_identifier"])))
        wanted_keys.add((str(row["right_source_system"]), str(row["right_source_identifier"])))
        rat = json.loads(row["rationale"]) if row.get("rationale") else {}
        parsed_rationales.append(rat)
        for oid in rat.get("shared_org_ids") or ([rat["shared_org_id"]] if rat.get("shared_org_id") else []):
            wanted_orgs.add(str(oid))

    con = duckdb.connect()
    try:
        _register_source(con, "v_ids", tables.entity_identifiers)
        _register_source(con, "v_people", tables.people)
        want_tbl = pa.table(
            {
                "s": pa.array([s for s, _ in sorted(wanted_keys)], type=pa.string()),
                "v": pa.array([v for _, v in sorted(wanted_keys)], type=pa.string()),
            }
        )
        con.register("v_want", want_tbl)
        key_to_pid: dict[tuple[str, str], str] = {}
        for s, v, pid in con.execute(
            """
            SELECT i.source_system, i.source_identifier, i.person_id
            FROM v_ids i JOIN v_want w ON w.s = i.source_system AND w.v = i.source_identifier
            WHERE i.entity_kind = 'person' AND i.person_id IS NOT NULL
            """
        ).fetchall():
            key_to_pid[(str(s), str(v))] = str(pid)

        needed_pids = sorted(set(key_to_pid.values()))
        pid_info: dict[str, dict[str, Any]] = {}
        if needed_pids:
            con.register("v_pids", pa.table({"pid": pa.array(needed_pids, type=pa.string())}))
            for pid, cname, byear, prole in con.execute(
                "SELECT p.person_id, p.canonical_name, p.birth_year, p.primary_role FROM v_people p JOIN v_pids x ON x.pid = p.person_id"
            ).fetchall():
                pid_info[str(pid)] = {
                    "canonical_name": str(cname or ""),
                    "birth_year": int(byear) if byear is not None else None,
                    "primary_role": str(prole) if prole else None,
                    "bioguides": set(),
                    "qids": set(),
                    "systems": set(),
                }
            for pid, s, v in con.execute(
                """
                SELECT i.person_id, i.source_system, i.source_identifier
                FROM v_ids i JOIN v_pids x ON x.pid = i.person_id
                WHERE i.entity_kind = 'person'
                """
            ).fetchall():
                info = pid_info[str(pid)]
                info["systems"].add(str(s))
                if s == "bioguide":
                    info["bioguides"].add(str(v).upper())
                elif s == "wikidata":
                    info["qids"].add(str(v).upper())

        org_meta: dict[str, dict[str, Any]] = {
            oid: {"name_keys": set(), "sec_ciks": set(), "lda_regs": set(), "qids": set(), "raw_name": ""}
            for oid in wanted_orgs
        }
        if wanted_orgs:
            con.register("v_oids", pa.table({"oid": pa.array(sorted(wanted_orgs), type=pa.string())}))
            if tables.organizations is not None:
                _register_source(con, "v_orgs", tables.organizations)
                for oid, oname in con.execute(
                    "SELECT o.org_id, o.canonical_name FROM v_orgs o JOIN v_oids x ON x.oid = o.org_id"
                ).fetchall():
                    if oname:
                        org_meta[str(oid)]["raw_name"] = str(oname)
                        mk = _normalize_org_match_key(str(oname))
                        if mk:
                            org_meta[str(oid)]["name_keys"].add(mk)
            _register_source(con, "v_labels", tables.entity_labels)
            for oid, lbl in con.execute(
                """
                SELECT l.entity_id, l.label
                FROM v_labels l JOIN v_oids x ON x.oid = l.entity_id
                WHERE l.entity_kind = 'organization' AND LOWER(COALESCE(l.label_kind, '')) <> 'matching_alias'
                """
            ).fetchall():
                mk = _normalize_org_match_key(str(lbl or ""))
                if mk:
                    org_meta[str(oid)]["name_keys"].add(mk)
            for oid, s, v in con.execute(
                """
                SELECT i.org_id, i.source_system, i.source_identifier
                FROM v_ids i JOIN v_oids x ON x.oid = i.org_id
                WHERE i.entity_kind = 'organization'
                  AND i.source_system IN ('sec', 'lda_registrant', 'wikidata_org')
                """
            ).fetchall():
                if s == "sec":
                    org_meta[str(oid)]["sec_ciks"].add(str(v).zfill(10))
                elif s == "lda_registrant":
                    org_meta[str(oid)]["lda_regs"].add(str(v))
                elif s == "wikidata_org":
                    org_meta[str(oid)]["qids"].add(str(v).upper())
    finally:
        con.close()

    # Determine target surnames for selective LittleSis indexing.
    pair_parsed: list[tuple[sdp.NormalizedPersonName, sdp.NormalizedPersonName, int | None, int | None, str | None, str | None]] = []
    target_surnames: set[str] = set()
    for row in prop_rows:
        ls, li = str(row["left_source_system"]), str(row["left_source_identifier"])
        rs, ri = str(row["right_source_system"]), str(row["right_source_identifier"])
        lpid = key_to_pid.get((ls, li))
        rpid = key_to_pid.get((rs, ri))
        linfo = pid_info.get(lpid or "", {})
        rinfo = pid_info.get(rpid or "", {})
        l_edgar = (
            ls == "sec_person"
            and linfo.get("systems", set()) <= {"sec_person"}
            and linfo.get("primary_role") in (None, "sec_insider")
        )
        r_edgar = (
            rs == "sec_person"
            and rinfo.get("systems", set()) <= {"sec_person"}
            and rinfo.get("primary_role") in (None, "sec_insider")
        )
        lp = parse_person_name(linfo.get("canonical_name"), edgar_surname_first=l_edgar)
        rp = parse_person_name(rinfo.get("canonical_name"), edgar_surname_first=r_edgar)
        for pn in (lp, rp):
            if pn.last:
                target_surnames.add(pn.last)
            if pn.family_tokens:
                target_surnames.add(pn.family_tokens[-1])
        pair_parsed.append((lp, rp, linfo.get("birth_year"), rinfo.get("birth_year"), lpid, rpid))

    ls_people_by_surname, ls_orgs_by_id, ls_person_by_ext = _load_littlesis_index(
        ls_path, target_surnames=frozenset(target_surnames)
    )

    # Evaluate each proposed pair against LittleSis.
    stratum_records: dict[str, list[dict[str, Any]]] = defaultdict(list)
    confirmed_same_total = 0
    conflicts_total = 0
    unmatched_total = 0

    for row, rat, (lp, rp, lby, rby, lpid, rpid) in zip(prop_rows, parsed_rationales, pair_parsed, strict=True):
        ls, rs = str(row["left_source_system"]), str(row["right_source_system"])
        left_sys, right_sys = sorted((ls, rs))
        mv = str(row["method_version"])
        stratum_key = f"person:{left_sys}~{right_sys}@{mv}"

        shared_orgs = [str(o) for o in (rat.get("shared_org_ids") or ([rat["shared_org_id"]] if rat.get("shared_org_id") else []))]
        org_name_keys: set[str] = set()
        org_sec_ciks: set[str] = set()
        org_lda_regs: set[str] = set()
        org_qids: set[str] = set()
        for oid in shared_orgs:
            om = org_meta.get(oid)
            if om:
                org_name_keys.update(om["name_keys"])
                org_sec_ciks.update(om["sec_ciks"])
                org_lda_regs.update(om["lda_regs"])
                org_qids.update(om["qids"])
        f_name_keys = frozenset(org_name_keys)
        f_sec = frozenset(org_sec_ciks)
        f_lda = frozenset(org_lda_regs)
        f_qids = frozenset(org_qids)

        # Gather candidate LittleSis Person objects for this surname.
        cand_ls_map: dict[int, _LittleSisPerson] = {}
        for pn in (lp, rp):
            for sk in {pn.last, *(pn.family_tokens[-1:] if pn.family_tokens else ())}:
                for lsp in ls_people_by_surname.get(sk, ()):
                    cand_ls_map[lsp.entity_id] = lsp

        # Also check external bioguide/wikidata IDs if present.
        l_ext_ls_ids: set[int] = set()
        r_ext_ls_ids: set[int] = set()
        for pid_cur, dst_set in ((lpid, l_ext_ls_ids), (rpid, r_ext_ls_ids)):
            info = pid_info.get(pid_cur or "", {})
            for bg in info.get("bioguides", ()):
                if f"bioguide:{bg}" in ls_person_by_ext:
                    dst_set.add(ls_person_by_ext[f"bioguide:{bg}"])
            for q in info.get("qids", ()):
                if f"wikidata:{q}" in ls_person_by_ext:
                    dst_set.add(ls_person_by_ext[f"wikidata:{q}"])

        same_org_both: list[int] = []
        only_left_org: list[int] = []
        only_right_org: list[int] = []
        same_ext_both = sorted(l_ext_ls_ids & r_ext_ls_ids)

        for lsp in cand_ls_map.values():
            org_linked = any(
                _littlesis_org_matches_catalog(
                    ls_orgs_by_id[oid],
                    cat_org_name_keys=f_name_keys,
                    cat_sec_ciks=f_sec,
                    cat_lda_regs=f_lda,
                    cat_qids=f_qids,
                )
                for oid in lsp.org_ids
                if oid in ls_orgs_by_id
            )
            if not org_linked and f_name_keys:
                # Check if LittleSis blurb explicitly names the organization (e.g. "CEO of Netflix").
                org_linked = any(len(mk) >= 6 and mk in lsp.blurb for mk in f_name_keys)

            l_ok, l_conf = _littlesis_person_matches_side(lsp, lp, lby)
            r_ok, r_conf = _littlesis_person_matches_side(lsp, rp, rby)

            if org_linked:
                if l_ok and r_ok:
                    same_org_both.append(lsp.entity_id)
                elif l_ok and r_conf:
                    only_left_org.append(lsp.entity_id)
                elif r_ok and l_conf:
                    only_right_org.append(lsp.entity_id)

        verdict: str
        ls_evidence: dict[str, Any] = {}
        if l_ext_ls_ids and r_ext_ls_ids and not (l_ext_ls_ids & r_ext_ls_ids):
            verdict = "conflict"
            conflicts_total += 1
            ls_evidence = {
                "reason": "distinct_littlesis_external_ids",
                "left_ls_ids": sorted(l_ext_ls_ids),
                "right_ls_ids": sorted(r_ext_ls_ids),
            }
        elif same_ext_both:
            verdict = "confirmed_same"
            confirmed_same_total += 1
            ls_evidence = {"reason": "shared_littlesis_external_id", "littlesis_person_ids": same_ext_both}
        elif only_left_org or only_right_org:
            # Fail-closed for the >= 0.99 ratification gate: ANY org-linked biographical conflict
            # on either side (even alongside a same_org_both match) marks the pair as "conflict".
            verdict = "conflict"
            conflicts_total += 1
            ls_evidence = {
                "reason": "org_linked_biographical_conflict",
                "same_org_both": sorted(same_org_both),
                "only_left_org": sorted(only_left_org),
                "only_right_org": sorted(only_right_org),
            }
        elif same_org_both:
            verdict = "confirmed_same"
            confirmed_same_total += 1
            ls_evidence = {"reason": "org_linked_person_match", "littlesis_person_ids": sorted(same_org_both)}
        else:
            verdict = "unmatched"
            unmatched_total += 1
            ls_evidence = {"reason": "no_littlesis_org_person_coverage"}

        stratum_records[stratum_key].append(
            {
                "judgement_id": row["judgement_id"],
                "left": f"{ls}:{row['left_source_identifier']}",
                "right": f"{rs}:{row['right_source_identifier']}",
                "left_name": pid_info.get(lpid or "", {}).get("canonical_name", ""),
                "right_name": pid_info.get(rpid or "", {}).get("canonical_name", ""),
                "shared_org_ids": shared_orgs,
                "verdict": verdict,
                "littlesis_evidence": ls_evidence,
            }
        )

    # Aggregate per-stratum statistics, Wilson/Clopper-Pearson 95% lower bounds, and audit packets.
    strata_report: dict[str, Any] = {}
    audit_packets: dict[str, Any] = {}
    rng = random.Random(seed)

    for stratum_key in sorted(stratum_records.keys()):
        recs = stratum_records[stratum_key]
        n_total = len(recs)
        n_same = sum(1 for r in recs if r["verdict"] == "confirmed_same")
        n_conf = sum(1 for r in recs if r["verdict"] == "conflict")
        n_unmatched = sum(1 for r in recs if r["verdict"] == "unmatched")
        n_covered = n_same + n_conf

        if n_covered > 0:
            point = n_same / n_covered
            wilson_lb = wilson_one_sided_lower(point, float(n_covered), alpha=ALPHA)
            cp_lb = _clopper_pearson_one_sided_lower(n_same, n_covered, alpha=ALPHA)
        else:
            point = None
            wilson_lb = None
            cp_lb = None

        # LittleSis is strictly a non-random external pre-screening check (biased toward prominent
        # officials). Never treat partial LittleSis matches (`n_unmatched > 0`) as an i.i.d. random
        # sample for promotion, and never apply finite-pop hypergeometric promotion without an
        # independent blind audit receipt.
        eligible = bool(
            n_covered > 0
            and n_unmatched == 0
            and n_conf == 0
            and wilson_lb is not None
            and cp_lb is not None
            and wilson_lb >= THRESHOLD
            and cp_lb >= THRESHOLD
        )
        status = VERDICT_ELIGIBLE if eligible else VERDICT_HOLD
        hold_reason: str | None = None
        if not eligible:
            if n_conf > 0:
                hold_reason = "littlesis_biographical_conflict"
            elif n_unmatched > 0:
                hold_reason = "non_random_littlesis_prescreen_unmatched_unaudited"
            else:
                hold_reason = "below_infinite_pop_threshold_needs_blind_audit_receipt"

        strata_report[stratum_key] = {
            "N_h": n_total,
            "precheck_sampling_model": "non_random_external_prescreen",
            "littlesis_is_iid_sample": False,
            "littlesis_covered": n_covered,
            "littlesis_confirmed_same": n_same,
            "littlesis_conflicts": n_conf,
            "littlesis_unmatched": n_unmatched,
            "coverage_rate": round(n_covered / n_total, 4) if n_total else 0.0,
            "point_precision": round(point, 6) if point is not None else None,
            "wilson_lb_95": round(wilson_lb, 6) if wilson_lb is not None else None,
            "clopper_pearson_lb_95": round(cp_lb, 6) if cp_lb is not None else None,
            "hypergeometric_lb_95": None,
            "eligible_for_ratification": eligible,
            "status": status,
            "hold_reason": hold_reason,
            "conflict_examples": [r for r in recs if r["verdict"] == "conflict"][:10],
            "confirmed_judgement_ids": sorted(r["judgement_id"] for r in recs if r["verdict"] == "confirmed_same"),
            "unmatched_judgement_ids": sorted(r["judgement_id"] for r in recs if r["verdict"] == "unmatched"),
        }

        # Deterministic stratified blind-audit review packet compatible with precision.make_json_audit_validator.
        sample_n = min(n_total, max(1, audit_sample_size))
        sorted_recs = sorted(recs, key=lambda r: r["judgement_id"])
        sampled = sorted_recs if sample_n == n_total else rng.sample(sorted_recs, sample_n)
        audit_packets[stratum_key] = {
            "stratum": stratum_key,
            "N_h": n_total,
            "n": sample_n,
            "successes": n_same if (sample_n == n_total and n_covered == n_total) else 0,
            "errors": n_conf if (sample_n == n_total and n_covered == n_total) else sample_n,
            "census": sample_n == n_total,
            "audit_status": "littlesis_prescreen_complete_needs_blind_receipt" if (sample_n == n_total and n_covered == n_total) else "pending_blind_human_audit",
            "seed": seed,
            "items": [
                {
                    "judgement_id": r["judgement_id"],
                    "left": r["left"],
                    "right": r["right"],
                    "left_name": r["left_name"],
                    "right_name": r["right_name"],
                    "shared_org_ids": r["shared_org_ids"],
                    "littlesis_precheck": r["verdict"],
                    "blind_verdict": None,
                }
                for r in sampled
            ],
        }

    return {
        "littlesis_dir": str(ls_path),
        "sampling_model": "non_random_external_prescreen",
        "proposals_evaluated": len(prop_rows),
        "covered_total": confirmed_same_total + conflicts_total,
        "confirmed_same_total": confirmed_same_total,
        "conflicts_total": conflicts_total,
        "unmatched_total": unmatched_total,
        "threshold": THRESHOLD,
        "alpha": ALPHA,
        "strata": strata_report,
        "audit_packets": audit_packets,
    }


def _load_blind_audit_receipt(
    blind_audit: Mapping[str, Any] | Path | str | None,
) -> Mapping[str, Any] | None:
    if blind_audit is None:
        return None
    if isinstance(blind_audit, (Path, str)):
        raw_path = _reject_remote_uri(blind_audit)
        p = Path(raw_path)
        _assert_no_corpfam_path(p)
        if p.is_symlink():
            raise ValueError(f"Refusing symlink blind audit receipt: {p}")
        flags = os.O_RDONLY
        if hasattr(os, "O_NOFOLLOW"):
            flags |= os.O_NOFOLLOW
        if hasattr(os, "O_NONBLOCK"):
            flags |= os.O_NONBLOCK
        try:
            fd = os.open(p, flags)
        except OSError as exc:
            if exc.errno == errno.ELOOP:
                raise ValueError(f"Refusing symlink blind audit receipt: {p}") from exc
            raise
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode):
                raise ValueError(f"Refusing non-regular blind audit receipt path: {p}")
            with os.fdopen(fd, "rb") as fh:
                fd = -1
                payload_bytes = fh.read()
        finally:
            if fd >= 0:
                os.close(fd)
        try:
            raw = json.loads(payload_bytes.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError, RecursionError) as exc:
            raise ValueError(f"Invalid blind audit receipt JSON in {p}: {exc}") from exc
        if not isinstance(raw, Mapping):
            raise ValueError(f"Blind audit receipt must be a JSON object: {p}")
        return raw
    if not isinstance(blind_audit, Mapping):
        raise ValueError(
            f"blind_audit must be a Mapping, Path, str, or None; got {type(blind_audit).__name__}"
        )
    return blind_audit


def _evaluate_stratum_blind_audit(
    *,
    stratum_key: str,
    stratum_jids: set[str],
    receipt_entry: Mapping[str, Any],
    ls_info: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Validate one stratum's blind audit receipt and compute exact finite-pop hypergeometric LB.

    Fail-closed rules:
    - Every audited ``judgement_id`` must be a ``str`` present in ``stratum_jids`` with no duplicates.
    - Every ``verdict`` must be a ``str`` in ``TRUE``/``SAME``, ``FALSE``/``DIFFERENT``, or ``UNCERTAIN``
      (non-strings such as JSON booleans ``true``/``false`` are refused fail-closed).
      Both ``FALSE``/``DIFFERENT`` and ``UNCERTAIN`` count conservatively as non-successes!
    - ``full_census`` requires 100% coverage of ``stratum_jids``.
    - ``census_unmatched_plus_littlesis`` requires LittleSis precheck with ``0`` conflicts AND
      100% blind audit coverage of every unmatched ``judgement_id`` in the stratum (if a
      LittleSis-confirmed row is also blind-audited, the blind verdict overrides conservatively).
    - ``blind_random_sample`` requires ``sampling_frame == "full_stratum"`` (never restricted to
      non-random LittleSis matches!).
    - Threshold comparison ``meets_threshold = bool(hg_lb >= THRESHOLD)`` uses the exact unrounded
      ``hg_lb``; rounded values are strictly for display.
    """
    N_h = len(stratum_jids)
    raw_mode = receipt_entry.get("mode")
    if not isinstance(raw_mode, str) or raw_mode.strip() not in _BLIND_AUDIT_MODES:
        return {
            "valid": False,
            "error": f"Invalid blind audit mode {raw_mode!r}; expected one of {sorted(_BLIND_AUDIT_MODES)}",
        }
    mode = raw_mode.strip()
    items = receipt_entry.get("items")
    if not isinstance(items, Sequence) or isinstance(items, (str, bytes)):
        return {"valid": False, "error": "Blind audit receipt entry missing 'items' list"}

    verdicts_by_jid: dict[str, str] = {}
    for item in items:
        if not isinstance(item, Mapping):
            return {"valid": False, "error": "Blind audit item must be an object"}
        raw_jid = item.get("judgement_id")
        if not isinstance(raw_jid, str) or not raw_jid.strip():
            return {
                "valid": False,
                "error": f"Audited judgement_id must be a non-empty str, got {raw_jid!r}",
            }
        jid = raw_jid
        if jid not in stratum_jids:
            return {
                "valid": False,
                "error": f"Audited judgement_id {jid!r} does not belong to stratum {stratum_key!r}",
            }
        if jid in verdicts_by_jid:
            return {"valid": False, "error": f"Duplicate audited judgement_id {jid!r} in stratum {stratum_key!r}"}
        raw_verdict = item.get("verdict")
        if not isinstance(raw_verdict, str):
            return {
                "valid": False,
                "error": f"Blind verdict must be a str, got {raw_verdict!r} ({type(raw_verdict).__name__}) for {jid!r}",
            }
        raw_v = raw_verdict.strip().upper()
        if raw_v in _BLIND_AUDIT_TRUE_VERDICTS:
            verdicts_by_jid[jid] = "TRUE"
        elif raw_v in _BLIND_AUDIT_FALSE_VERDICTS:
            verdicts_by_jid[jid] = "FALSE"
        elif raw_v in _BLIND_AUDIT_UNCERTAIN_VERDICTS:
            verdicts_by_jid[jid] = "UNCERTAIN"
        else:
            return {"valid": False, "error": f"Invalid blind verdict {raw_verdict!r} for {jid!r}"}

    audited_ids = set(verdicts_by_jid.keys())
    n_audited = len(audited_ids)
    if n_audited == 0:
        return {"valid": False, "error": "Blind audit receipt contains 0 adjudicated items"}

    n_true_audited = sum(1 for v in verdicts_by_jid.values() if v == "TRUE")
    n_false_audited = sum(1 for v in verdicts_by_jid.values() if v == "FALSE")
    n_uncertain_audited = sum(1 for v in verdicts_by_jid.values() if v == "UNCERTAIN")

    if mode == "full_census":
        if audited_ids != stratum_jids:
            missing = len(stratum_jids - audited_ids)
            return {
                "valid": False,
                "error": f"full_census incomplete: missing {missing} of {N_h} stratum judgement_ids",
            }
        n_eff = N_h
        k_eff = n_true_audited
        census = True
    elif mode == "census_unmatched_plus_littlesis":
        if ls_info is None:
            return {
                "valid": False,
                "error": "census_unmatched_plus_littlesis requires LittleSis precheck report",
            }
        if int(ls_info.get("littlesis_conflicts", 0)) > 0:
            return {"valid": False, "error": "LittleSis conflicts > 0 block census_unmatched_plus_littlesis"}
        ls_unmatched_ids = set(ls_info.get("unmatched_judgement_ids") or ())
        ls_confirmed_ids = set(ls_info.get("confirmed_judgement_ids") or ())
        if ls_unmatched_ids | ls_confirmed_ids != stratum_jids:
            return {"valid": False, "error": "LittleSis partition does not match stratum judgement_ids"}
        missing_unmatched = ls_unmatched_ids - audited_ids
        if missing_unmatched:
            return {
                "valid": False,
                "error": f"census_unmatched_plus_littlesis missing {len(missing_unmatched)} unmatched rows",
            }
        # Combine: every audited row uses its blind verdict; remaining LittleSis-confirmed rows count as TRUE.
        ls_only_confirmed = ls_confirmed_ids - audited_ids
        n_eff = N_h
        k_eff = len(ls_only_confirmed) + n_true_audited
        census = True
    else:  # blind_random_sample
        raw_frame = receipt_entry.get("sampling_frame")
        frame = raw_frame.strip() if isinstance(raw_frame, str) else ""
        if frame != "full_stratum":
            return {
                "valid": False,
                "error": (
                    f"blind_random_sample requires sampling_frame='full_stratum' (got {raw_frame!r}); "
                    "non-random LittleSis subsets cannot serve as random samples"
                ),
            }
        n_eff = n_audited
        k_eff = n_true_audited
        census = n_eff == N_h

    point = k_eff / n_eff
    hg_lb = hypergeometric_lower_bound(N_h, n_eff, k_eff, alpha=ALPHA)
    w_lb = wilson_one_sided_lower(point, float(n_eff), alpha=ALPHA)
    cp_lb = _clopper_pearson_one_sided_lower(k_eff, n_eff, alpha=ALPHA)
    meets_threshold = bool(hg_lb >= THRESHOLD)
    return {
        "valid": True,
        "mode": mode,
        "census": census,
        "N_h": N_h,
        "n_audited_blind": n_audited,
        "n_effective": n_eff,
        "k_effective": k_eff,
        "errors_effective": n_eff - k_eff,
        "blind_true": n_true_audited,
        "blind_false": n_false_audited,
        "blind_uncertain": n_uncertain_audited,
        "meets_threshold": meets_threshold,
        "point_precision": round(point, 6),
        "hypergeometric_lb_95": round(hg_lb, 6),
        "wilson_lb_95": round(w_lb, 6),
        "clopper_pearson_lb_95": round(cp_lb, 6),
    }


def evaluate_against_benchmarks(
    proposals_tbl: pa.Table,
    catalog_tables_dir: CatalogTables | Path | str,
    *,
    challenge_path: Path = CHALLENGE_PATH,
    littlesis_dir: Path | str | None = None,
    blind_audit: Mapping[str, Any] | Path | str | None = None,
    audit_sample_size: int = 50,
    seed: int = 20261225,
) -> dict[str, Any]:
    """Run the complete offline benchmark suite: ``challenge.jsonl`` + optional ``LittleSis`` + optional blind audit.

    Promotion rules (fail-closed):
    - Zero ``challenge.jsonl`` violations and zero LittleSis biographical conflicts required.
    - Non-random LittleSis precheck alone NEVER promotes a stratum with unaudited unmatched rows
      (``littlesis_unmatched > 0``) or finite-pop hypergeometric bounds.
    - An independent blind audit receipt (``full_census``, ``census_unmatched_plus_littlesis``, or
      ``blind_random_sample`` over ``sampling_frame == 'full_stratum'``) promotes a stratum when
      exact one-sided 95% finite-population ``hypergeometric_lb_95 >= 0.99`` (``1.0000`` at 100%
      census with 0 errors), ``0`` LittleSis conflicts, and ``0`` challenge violations.
    """
    _assert_no_corpfam_path(challenge_path)
    _assert_no_corpfam_path(littlesis_dir)
    audit_receipt = _load_blind_audit_receipt(blind_audit)

    challenge_report = evaluate_against_challenge(
        proposals_tbl,
        catalog_tables_dir,
        challenge_path=challenge_path,
    )
    littlesis_report = (
        evaluate_against_littlesis(
            proposals_tbl,
            catalog_tables_dir,
            littlesis_dir,
            audit_sample_size=audit_sample_size,
            seed=seed,
        )
        if littlesis_dir is not None
        else None
    )

    # Index actual proposed judgement_ids per stratum for tamper-proof receipt verification.
    stratum_jids: dict[str, set[str]] = defaultdict(set)
    for pr in proposals_tbl.to_pylist():
        left_sys, right_sys = sorted((str(pr["left_source_system"]), str(pr["right_source_system"])))
        sk = f"person:{left_sys}~{right_sys}@{pr['method_version']}"
        stratum_jids[sk].add(str(pr["judgement_id"]))

    # Normalize blind audit receipt into per-stratum entries.
    receipt_by_stratum: dict[str, Mapping[str, Any]] = {}
    if audit_receipt is not None:
        if isinstance(audit_receipt.get("strata"), Mapping):
            for sk, entry in audit_receipt["strata"].items():
                if isinstance(entry, Mapping):
                    receipt_by_stratum[str(sk)] = entry
        elif "stratum" in audit_receipt:
            receipt_by_stratum[str(audit_receipt["stratum"])] = audit_receipt

    # Combine verdicts: any challenge violation or LittleSis conflict immediately forces HOLD.
    combined_strata: dict[str, Any] = {}
    challenge_ok = bool(challenge_report["passed"])
    all_strata = sorted(
        set(stratum_jids.keys())
        | (set(littlesis_report["strata"].keys()) if littlesis_report is not None else set())
    )

    pooled_N = 0
    pooled_n = 0
    pooled_k = 0
    all_strata_audited = bool(all_strata)

    for sk in all_strata:
        jids = stratum_jids.get(sk, set())
        ls_info = littlesis_report["strata"].get(sk) if littlesis_report is not None else None
        base_entry: dict[str, Any] = (
            {k: v for k, v in ls_info.items() if k not in ("confirmed_judgement_ids", "unmatched_judgement_ids")}
            if ls_info is not None
            else {
                "N_h": len(jids),
                "precheck_sampling_model": "none",
                "littlesis_is_iid_sample": False,
                "littlesis_covered": 0,
                "littlesis_confirmed_same": 0,
                "littlesis_conflicts": 0,
                "littlesis_unmatched": len(jids),
                "hypergeometric_lb_95": None,
                "eligible_for_ratification": False,
                "status": VERDICT_HOLD,
                "hold_reason": "no_audit_evidence",
            }
        )
        ls_conflicts = int(base_entry.get("littlesis_conflicts", 0))

        if sk in receipt_by_stratum:
            audit_eval = _evaluate_stratum_blind_audit(
                stratum_key=sk,
                stratum_jids=jids,
                receipt_entry=receipt_by_stratum[sk],
                ls_info=ls_info,
            )
            base_entry["blind_audit"] = audit_eval
            if audit_eval.get("valid"):
                meets_threshold = bool(audit_eval.get("meets_threshold", False))
                base_entry["point_precision"] = audit_eval["point_precision"]
                base_entry["hypergeometric_lb_95"] = audit_eval["hypergeometric_lb_95"]
                base_entry["meets_threshold"] = meets_threshold
                base_entry["wilson_lb_95"] = audit_eval["wilson_lb_95"]
                base_entry["clopper_pearson_lb_95"] = audit_eval["clopper_pearson_lb_95"]
                eligible = bool(challenge_ok and ls_conflicts == 0 and meets_threshold)
                base_entry["challenge_passed"] = challenge_ok
                base_entry["eligible_for_ratification"] = eligible
                base_entry["status"] = VERDICT_ELIGIBLE if eligible else VERDICT_HOLD
                base_entry["hold_reason"] = (
                    None
                    if eligible
                    else (
                        "challenge_violation"
                        if not challenge_ok
                        else ("littlesis_biographical_conflict" if ls_conflicts > 0 else "hypergeometric_lb_below_threshold")
                    )
                )
                pooled_N += int(audit_eval["N_h"])
                pooled_n += int(audit_eval["n_effective"])
                pooled_k += int(audit_eval["k_effective"])
            else:
                all_strata_audited = False
                base_entry["challenge_passed"] = challenge_ok
                base_entry["eligible_for_ratification"] = False
                base_entry["status"] = VERDICT_HOLD
                base_entry["hold_reason"] = f"invalid_blind_audit_receipt: {audit_eval.get('error')}"
        else:
            all_strata_audited = False
            eligible = bool(challenge_ok and ls_conflicts == 0 and base_entry.get("eligible_for_ratification", False))
            base_entry["challenge_passed"] = challenge_ok
            base_entry["eligible_for_ratification"] = eligible
            base_entry["status"] = VERDICT_ELIGIBLE if eligible else VERDICT_HOLD
            if not challenge_ok:
                base_entry["hold_reason"] = "challenge_violation"

        combined_strata[sk] = base_entry

    littlesis_conflicts_total = sum(
        int(v.get("littlesis_conflicts", 0)) for v in combined_strata.values()
    )
    all_strata_eligible = bool(combined_strata) and all(
        bool(v["eligible_for_ratification"]) for v in combined_strata.values()
    )

    pooled_audit: dict[str, Any] | None = None
    if pooled_N > 0 and pooled_n > 0:
        p_pt = pooled_k / pooled_n
        pooled_hg_lb = hypergeometric_lower_bound(pooled_N, pooled_n, pooled_k, alpha=ALPHA)
        pooled_audit = {
            "all_strata_audited": all_strata_audited,
            "all_strata_eligible": all_strata_eligible,
            "all_challenge_passed": challenge_ok,
            "littlesis_conflicts_total": littlesis_conflicts_total,
            "N_total": pooled_N,
            "n_effective_total": pooled_n,
            "k_effective_total": pooled_k,
            "errors_total": pooled_n - pooled_k,
            "meets_threshold": bool(pooled_hg_lb >= THRESHOLD),
            "point_precision": round(p_pt, 6),
            "hypergeometric_lb_95": round(pooled_hg_lb, 6),
            "wilson_lb_95": round(wilson_one_sided_lower(p_pt, float(pooled_n), alpha=ALPHA), 6),
            "clopper_pearson_lb_95": round(_clopper_pearson_one_sided_lower(pooled_k, pooled_n, alpha=ALPHA), 6),
        }

    return {
        "challenge": challenge_report,
        "littlesis": littlesis_report,
        "strata": combined_strata,
        "pooled_blind_audit": pooled_audit,
        "all_challenge_passed": challenge_ok,
        "eligible_strata": sorted(sk for sk, v in combined_strata.items() if v["eligible_for_ratification"]),
        "held_strata": sorted(sk for sk, v in combined_strata.items() if not v["eligible_for_ratification"]),
    }


# --- CLI Entrypoint -------------------------------------------------------------------------------


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m spicyentities.person_corroboration",
        description="Read-only Org+Time witness & public-person unification engine + offline benchmark.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_run = sub.add_parser("run", help="Run read-only witness corroboration replay against a catalog tables dir.")
    p_run.add_argument("--catalog-tables", type=Path, required=True, help="Path to compiled catalog tables/ directory.")
    p_run.add_argument("--output-dir", type=Path, required=True, help="Output directory (must be outside repo).")
    p_run.add_argument("--as-of", type=str, default=DEFAULT_AS_OF.isoformat(), help="Effective as_of date (YYYY-MM-DD).")
    p_run.add_argument(
        "--emit-mode",
        choices=sorted(ALLOWED_EMIT_MODES),
        default=DEFAULT_EMIT_MODE,
        help="Default 'review_queue' keeps entity-judgements empty pending ratification.",
    )
    p_run.add_argument("--tight-gap-years", type=float, default=DEFAULT_TIGHT_GAP_YEARS)
    p_run.add_argument("--max-gap-years", type=float, default=DEFAULT_MAX_TEMPORAL_GAP_YEARS)
    p_run.add_argument("--littlesis-dir", type=Path, default=None, help="Optional local LittleSis enclave dir.")
    p_run.add_argument("--blind-audit", type=Path, default=None, help="Optional blind audit JSON receipt.")
    p_run.add_argument("--ct-meetings", type=Path, default=None, help="Optional ct-meetings.parquet override.")
    p_run.add_argument(
        "--ct-witness-appearances",
        type=Path,
        default=None,
        help="Optional ct-witness-appearances / witnesses.parquet override.",
    )
    p_run.add_argument("--ct-detail", type=Path, default=None, help="Optional CT archive detail.parquet.")
    p_run.add_argument("--ct-sources", type=Path, default=None, help="Optional CT archive sources.parquet.")
    p_run.add_argument("--ct-links", type=Path, default=None, help="Optional CT archive links.parquet.")
    p_run.add_argument("--challenge", type=Path, default=CHALLENGE_PATH, help="Path to evaluation/challenge.jsonl.")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.command == "run":
        cfg = CorroborationConfig(
            as_of=date.fromisoformat(args.as_of),
            emit_mode=args.emit_mode,
            tight_gap_years=args.tight_gap_years,
            max_temporal_gap_years=args.max_gap_years,
        )
        tables = CatalogTables.from_dir(args.catalog_tables)
        if any(
            opt is not None
            for opt in (args.ct_meetings, args.ct_witness_appearances, args.ct_detail, args.ct_sources, args.ct_links)
        ):
            tables = CatalogTables(
                people=tables.people,
                entity_identifiers=tables.entity_identifiers,
                entity_labels=tables.entity_labels,
                entity_judgements=tables.entity_judgements,
                projected_relationships=tables.projected_relationships,
                review_queue=tables.review_queue,
                entity_relationships=tables.entity_relationships,
                organizations=tables.organizations,
                entity_redirects=tables.entity_redirects,
                entity_resolution=tables.entity_resolution,
                witness_public_mint_admissions=tables.witness_public_mint_admissions,
                ct_meetings=args.ct_meetings or tables.ct_meetings,
                ct_witness_appearances=args.ct_witness_appearances or tables.ct_witness_appearances,
                ct_detail=args.ct_detail or tables.ct_detail,
                ct_sources=args.ct_sources or tables.ct_sources,
                ct_links=args.ct_links or tables.ct_links,
            )
        result = run_person_corroboration(tables, cfg)
        written = result.write_outputs(args.output_dir)
        bench = evaluate_against_benchmarks(
            result.proposed_judgements,
            tables,
            challenge_path=args.challenge,
            littlesis_dir=args.littlesis_dir,
            blind_audit=args.blind_audit,
        )
        bench_path = Path(args.output_dir).resolve() / "benchmark-report.json"
        bench_path.write_text(json.dumps(bench, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        written["benchmark_report"] = str(bench_path)
        print(
            json.dumps(
                {
                    "summary": result.summary,
                    "benchmark": {
                        "all_challenge_passed": bench["all_challenge_passed"],
                        "challenge_violations": bench["challenge"]["violations_count"],
                        "eligible_strata": bench["eligible_strata"],
                        "held_strata": bench["held_strata"],
                        "strata": bench["strata"],
                    },
                    "written": written,
                },
                indent=2,
                sort_keys=True,
            )
        )
        return 0 if bench["all_challenge_passed"] else 1
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
