"""Full Registered Senate LDA Lobbyists & Revolving Door acquisition bundle builder (Wave 3B, ss-uwj0).

Acquires and verifies two digest-pinned upstream Senate Lobbying Disclosure Act (LDA) Parquet tables
from ``https://data.spicygov.ai/`` (``lobbying_activity_lobbyists.parquet`` and
``lobbying_filings.parquet``) and builds deterministic, audit-verified civic person resolution,
former-Member-of-Congress linking, multi-anchor redirect plans, and revolving-door relationship
tables:

1. **Aggregate & Filter Junk/Error Lobbyist Names**:
   - Validates every ``lobbyist_id`` via ``refspec.spicyentities.LdaLobbyistIdKey`` (``^[1-9][0-9]*$``).
   - Filters non-person, placeholder, and registered-in-error lobbyist entries into
     ``error_lobbyists.parquet`` (queued as ``category='lda-error-lobbyist-name'``):
     * ``spicy_docs_persons.is_non_person_or_error_name`` hits,
     * part-level placeholders (``first_name`` or ``last_name`` in
       ``{"n/a","na","none","non","null","x","-","deleted","removed","error",""}``; never matches
       ``\\bblank\\b`` on full names, protecting real lobbyists such as ``3283 HELEN BLANK``),
     * explicit error/non-lobbyist markers (``(REGISTERED IN ERROR)``, ``(ADDED AS AN ERROR)``,
       ``NO LOBBYING NO LOBBYING``, ``IN ERROR)``, ``(NOT AN EMPLOYEE)``, ``(CONTINUED)``,
       ``NEVER A LOBBYIST``, ``DID NOT LOBBY``, etc.),
     * while preserving real people with maiden-name parens (``(FORMERLY SALVAGNO)``,
       ``(FORMERLY BONICELLI)``) and contractor annotations (``JOE (CONTRACTOR) BARTON``).
   - **Pre-filtered ``covered_position`` aggregation**: filters ``N/A`` / ``None`` /
     ``Not applicable`` / ``-`` / blank strings *before* aggregating across filings per
     ``lobbyist_id`` so lobbyists whose modal filing omitted their covered position still retain
     their substantive revolving-door disclosure.

2. **Per-Registrant-Aware Anti-Chaining Deduplication**:
   - Because ``99.92%`` of ``lobbyist_id``s and ``100%`` of ``client_id``s are issued per registrant,
     multi-ID same-person groups are corroborated via normalized ``client_name`` (joined from
     ``lobbying_filings.parquet``), corpus-frequency-gated distinctive ``covered_position``, full
     spelled-out middle name (``len >= 2``, excluding initials/titles/suffixes), and normalized
     ``registrant_name``.
   - All candidate pairs pass through ``spicyentities.matcher.apply_anti_chaining_gate`` enforcing
     hard cannot-link rules (middle-name conflicts, generational suffix conflicts, suffix-era
     asymmetry, ledger negatives, temporal spans) and iterative Tarjan bridge / transitive conflict
     cutting. Uncorroborated name-only pairs remain strictly split.
   - Surviving clusters emit a deterministic maximum-weight spanning forest (``k - 1`` directly
     corroborated edges per cluster of size ``k``) split into two ambiguity-aware strata:
     * ``lda-lobbyist-dedupe-corrob@v1`` (``high_unambiguous``: shared client, distinctive covered
       position, or registrant),
     * ``lda-lobbyist-dedupe-midname@v1`` (``mid_corroborated``: exact given + exact last + exact
       full middle name ``len >= 2`` + matching suffix + compatible career years).
   - **Intermediary-client alias stratum** (``lda-lobbyist-dedupe-alias@v1``, ``alias_corroborated``):
     a pair the two strata above leave split is scored again when its two sides name the same client
     through an intermediary (``BRIDGE STREET GROUP, LLC ON BEHALF OF SAVE OUR STANDARDS`` vs
     ``SAVE OUR STANDARDS``; ``client_tails`` reads the parenthetical form the v1 normalizer deletes,
     and only the innermost tail of a nested chain counts). One shared client is not enough on its
     own: the pair also needs a **firm chain** (one side's registrant is the *intermediary* firm the
     other side's filings name, ``firms_match`` by exact token set), a **distinctive
     covered-position overlap** (canonicalized tokens, boilerplate removed, at least two shared
     tokens or one whose corpus frequency is at most 10), or a **second** shared client. Pairs
     without that corroboration stay split and are counted, never merged. It is additive by
     construction: it re-runs the same anti-chaining gate over the v1 accepted edges plus the new
     candidates, drops any candidate that would cut a v1 edge, never touches a cluster carrying a
     former-Member-of-Congress link, and routes every gate cut to ``held_candidates`` under the
     existing ``owner-lda-dedupe-cut-held`` ruling.

3. **Former Members of Congress Linking (``bioguide ~ lda_lobbyist``) & 1-Hop ``RedirectPlan``s**:
   - Strict self-MoC regex (excluding staffer cues, boss names, state legislators, and private
     representatives) + middle/suffix compatibility + ``[25, 100]``y lobbying age filter links
     1:1 to active ``bioguide`` legislators (``lda-lobbyist-bioguide-moc@v1``) while routing
     multi-candidate ambiguous matches (e.g. Robert Livingston ``L000370``/``L000371``) cleanly to
     ``held_candidates.parquet``.
   - At landing time (``build_lda_lobbyists_landing``), detects every multi-anchor collision against
     the live spine and ``Ledger`` (``bioguide <-> witness-lobbyist`` and intra-LDA
     ``witness <-> witness``), applies survivor priority
     ``bioguide > fjc > courtlistener_person > senate_nomination > lowest numeric existing lda_lobbyist``,
     emits explicit 1-hop ``witness_v2.RedirectPlan`` descriptors and retired ``status='merged'``
     person specs, enforces ``wit-quarantine`` audience taint for any entity holding a
     ``ct_witness_appearance`` identifier, and lands all net-new canonical lobbyists column-wise via
     ``landing_people.land_people_bulk``.

4. **High-Precision Revolving-Door ``former_official_of`` Edges**:
   - Applies a strict federal official allowlist (White House/EOP, Former MoC, Congressional
     Committees, Congressional Offices/Leadership/CBO/GAO/CRS, Executive Agencies, Federal
     Judiciary), excluding bare private titles, pointers, party/campaign committees, state/local-only
     roles, and ambiguous strings.
   - Resolves targets to verified ``federal_agencies`` or ``house_committee`` IDs when unambiguous,
     else ``org_mention`` (``mention_family='lda-covered-office'``), preserving verbatim
     ``covered_position`` in ``role_detail`` with ``asserted_by='lda:covered-position'`` and
     ``evidence_locator='spicy-regs:lobbying_activity_lobbyists@sha256:<sha>#<lobbyist_id>'``.

Nothing in this module performs network or filesystem I/O at import time.
"""

from __future__ import annotations

import argparse
import io
import json
import random
import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import spicy_docs_persons as sdp
from refspec.spicyentities import KeyErrorDiagnostic, LdaLobbyistIdKey

from spicyentities.acquisitions.manifest import (
    USER_AGENT,
    atomic_write_bytes,
    atomic_write_json,
    http_get_bytes,
    relative_posix,
    sha256_bytes,
    sha256_file,
    utc_now_iso,
    verify_receipt_digests,
)
from spicyentities.acquisitions.lda_review import pair_key, read_review, receipt_fields, reviewed_rows
from spicyentities.bundles import PIN_PATH, Pins
from spicyentities.guards import (
    PERSON_PRIMARY_ROLES,
    relationship_id,
    relationship_key,
    system_pattern,
)
from spicyentities.landing import _sha16
from spicyentities.landing_people import PeopleLanding, empty_people_landing, land_people_bulk
from spicyentities.ledger import Ledger
from spicyentities.matcher import (
    MatcherConfig,
    PersonMatchInput,
    ScoredCandidatePair,
    apply_anti_chaining_gate,
    project_person_record,
)
from spicyentities.names import NAME_RULE, normalize_name
from spicyentities.precision import LDA_ALIAS_AUDIT, PostEstimateAuditEntry, make_json_audit_validator
from spicyentities.rulings import PUBLIC_FEDERAL_RECORDS
from spicyentities.witness_v2 import DEFAULT_MERGE_SINCE, RedirectPlan

# --- Bundle constants, method versions, strata, and pinned upstream URLs --------------------------

DATA_BASE_URL = "https://data.spicygov.ai/"
BUNDLE_NAME = "LDA-LOBBYISTS"
TICKET_ID = "ss-uwj0"
ACTOR = "reconciler:ss-uwj0"
DEFAULT_CREATED_AT = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)

LOBBYING_GENERATION = "74a1717bc40c0f4f1b779891dffa06ca8da20f63b5bbec2402f872010fee78f6"
LDA_LOBBYISTS_SHA256 = "9c108cc39a4c2466dd99f60e3b9050ab7fca52a05c858dd1f4effdbabac3c992"
LDA_FILINGS_SHA256 = "7a0f03e1d68de33806236cfea7f34ff8d58d9f70925475af657622f255f4690f"

METHOD_LOBBYIST_LANDING = "lda-lobbyists@v1"
METHOD_DEDUPE_CORROB = "lda-lobbyist-dedupe-corrob@v1"
METHOD_DEDUPE_MIDNAME = "lda-lobbyist-dedupe-midname@v1"
METHOD_DEDUPE_ALIAS = "lda-lobbyist-dedupe-alias@v1"
METHOD_BIOGUIDE_MOC = "lda-lobbyist-bioguide-moc@v1"
METHOD_COVERED_POSITION = "lda-covered-position@v1"

STRATUM_CORROB = f"person:lda_lobbyist~lda_lobbyist@{METHOD_DEDUPE_CORROB}"
STRATUM_MIDNAME = f"person:lda_lobbyist~lda_lobbyist@{METHOD_DEDUPE_MIDNAME}"
STRATUM_ALIAS = f"person:lda_lobbyist~lda_lobbyist@{METHOD_DEDUPE_ALIAS}"
STRATUM_BIO_MOC = f"person:bioguide~lda_lobbyist@{METHOD_BIOGUIDE_MOC}"

ASSERTER_COVERED_POSITION = "lda:covered-position"
MENTION_FAMILY_COVERED_OFFICE = "lda-covered-office"
LOBBYIST_PRIMARY_ROLE = "lobbyist"
PUBLIC_AUDIENCE = "publishable"
INTERNAL_AUDIENCE = "internal_evidence_only"
AUDIENCE_RULING = PUBLIC_FEDERAL_RECORDS
MERGE_SINCE = DEFAULT_MERGE_SINCE

CATEGORY_ERROR_NAME = "lda-error-lobbyist-name"
RULING_ERROR_NAME = "owner-lda-error-lobbyist-closed"
CATEGORY_MOC_AMBIGUOUS = "lda-bioguide-moc-ambiguous"
RULING_MOC_AMBIGUOUS = "owner-lda-bioguide-moc-held"
CATEGORY_DEDUPE_CUT = "lda-dedupe-anti-chain-cut"
RULING_DEDUPE_CUT = "owner-lda-dedupe-cut-held"

LDA_PIN_KEYS: Mapping[str, str] = {
    "receipts": "lda-lobbyists-receipts",
    "people": "lda-lobbyists-people",
    "memberships": "lda-lobbyists-memberships",
    "dedupe_corrob": "lda-lobbyists-dedupe-corrob",
    "dedupe_midname": "lda-lobbyists-dedupe-midname",
    "dedupe_alias": "lda-lobbyists-dedupe-alias",
    "bioguide_moc": "lda-lobbyists-bioguide-moc",
    "error_lobbyists": "lda-lobbyists-errors",
    "held_candidates": "lda-lobbyists-held",
    "former_official_edges": "lda-lobbyists-former-official-edges",
    "former_official_mentions": "lda-lobbyists-former-official-mentions",
}

OUTPUT_FILENAMES: Mapping[str, str] = {
    "people": "lda_lobbyist_people.parquet",
    "memberships": "lda_lobbyist_memberships.parquet",
    "dedupe_corrob": "lda_dedupe_corrob.parquet",
    "dedupe_midname": "lda_dedupe_midname.parquet",
    "dedupe_alias": "lda_dedupe_alias.parquet",
    "bioguide_moc": "lda_bioguide_moc.parquet",
    "error_lobbyists": "error_lobbyists.parquet",
    "held_candidates": "held_candidates.parquet",
    "former_official_edges": "former_official_edges.parquet",
    "former_official_mentions": "former_official_mentions.parquet",
}

# Pinned audit metadata (populated after building live bundle and completing all 95 blind audits).
AUDIT_PIN_CORROB = "lda-audit-corrob-high"
AUDIT_PIN_MIDNAME = "lda-audit-full-mid"
AUDIT_PIN_BIO_MOC = "lda-audit-bio-moc"

AUDIT_FILENAMES: Mapping[str, str] = {
    "corrob_high": "lda_corrob_high_audit.json",
    "full_mid": "lda_full_mid_audit.json",
    "bio_moc": "lda_bio_moc_audit.json",
    "alias": "lda_alias_audit.json",
}

# A size of 0 draws a census: every row of the frame, for a stratum small enough to read in full.
AUDIT_SAMPLE_SIZES: Mapping[str, int] = {
    "corrob_high": 62,
    "full_mid": 18,
    "bio_moc": 15,
    "alias": 0,
}

AUDIT_SAMPLE_SEEDS: Mapping[str, str] = {
    "corrob_high": "ss-uwj0-3b-lda-corrob-high-2026-12-08",
    "full_mid": "ss-uwj0-3b-lda-full-mid-2026-12-08",
    "bio_moc": "ss-uwj0-3b-lda-bio-moc-2026-12-08",
    "alias": "ss-uwj0-3b-lda-alias-census",
}

# Digest-pinned audit expectations for all 95 blind-audited pairs (3 strata under LDA-LOBBYISTS/audit/).
AUDIT_PINNED_META: Mapping[str, Mapping[str, Any]] = {
    "corrob_high": {
        "stratum": STRATUM_CORROB,
        "evidence_pin": AUDIT_PIN_CORROB,
        "N_h": 7909,
        "n": 62,
        "successes": 62,
        "expected_sha256": "bbfb132bd9ee06c7e3a6adc7936407d7e92cb529cd4a585117f4e335455b2c6a",
    },
    "full_mid": {
        "stratum": STRATUM_MIDNAME,
        "evidence_pin": AUDIT_PIN_MIDNAME,
        "N_h": 1622,
        "n": 18,
        "successes": 18,
        "expected_sha256": "4b045b1cbe0947c37697dd730edbde5566a8ff50717795b7c27f0494899ac36b",
    },
    "bio_moc": {
        "stratum": STRATUM_BIO_MOC,
        "evidence_pin": AUDIT_PIN_BIO_MOC,
        "N_h": 474,
        "n": 15,
        "successes": 15,
        "expected_sha256": "f15e03613234ca29b719a8541b3bf04cdf472a159d4ce199694dfb0a3aa0d9bf",
    },
}

# Survivor priority for multi-anchor merge resolution (lower integer wins).
SURVIVOR_SYSTEM_PRIORITY: Mapping[str, int] = {
    "bioguide": 0,
    "fjc": 1,
    "courtlistener_person": 2,
    "senate_nomination": 3,
    "lda_lobbyist": 4,
    "ct_witness_appearance": 5,
}


@dataclass(frozen=True, slots=True)
class UpstreamPin:
    """One digest-pinned upstream Parquet table from ``https://data.spicygov.ai/``."""

    filename: str
    family: str
    rel_url: str
    sha256: str
    byte_size: int
    expected_rows: int

    @property
    def url(self) -> str:
        return f"{DATA_BASE_URL}{self.rel_url}"


PINNED_UPSTREAM_FILES: tuple[UpstreamPin, ...] = (
    UpstreamPin(
        filename="lobbying_activity_lobbyists.parquet",
        family="lobbying-filings",
        rel_url=f"generations/lobbying-filings/{LOBBYING_GENERATION}/lobbying_activity_lobbyists.parquet",
        sha256=LDA_LOBBYISTS_SHA256,
        byte_size=197_563_078,
        expected_rows=10_538_885,
    ),
    UpstreamPin(
        filename="lobbying_filings.parquet",
        family="lobbying-filings",
        rel_url=f"generations/lobbying-filings/{LOBBYING_GENERATION}/lobbying_filings.parquet",
        sha256=LDA_FILINGS_SHA256,
        byte_size=370_307_310,
        expected_rows=2_004_993,
    ),
)

# --- Explicit Arrow schemas for deterministic Parquet I/O -----------------------------------------

LDA_PEOPLE_SCHEMA: pa.Schema = pa.schema([
    pa.field("anchor_system", pa.string(), nullable=False),
    pa.field("anchor_identifier", pa.string(), nullable=False),
    pa.field("source_identifier_raw", pa.string(), nullable=False),
    pa.field("canonical_name", pa.string(), nullable=False),
    pa.field("birth_year", pa.int64(), nullable=True),
    pa.field("primary_role", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
    pa.field("audience_ruling", pa.string(), nullable=False),
    pa.field("aliases", pa.list_(pa.string()), nullable=False),
    pa.field("bioguide_id", pa.string(), nullable=True),
    pa.field("cluster_size", pa.int64(), nullable=False),
    pa.field("min_filing_year", pa.int64(), nullable=True),
    pa.field("max_filing_year", pa.int64(), nullable=True),
    pa.field("filing_count", pa.int64(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
])

LDA_MEMBERSHIPS_SCHEMA: pa.Schema = pa.schema([
    pa.field("anchor_system", pa.string(), nullable=False),
    pa.field("anchor_identifier", pa.string(), nullable=False),
    pa.field("source_system", pa.string(), nullable=False),
    pa.field("source_identifier", pa.string(), nullable=False),
    pa.field("is_primary", pa.bool_(), nullable=False),
    pa.field("valid_from", pa.date32(), nullable=True),
    pa.field("valid_through", pa.date32(), nullable=True),
    pa.field("raw_name", pa.string(), nullable=False),
    pa.field("bioguide_id", pa.string(), nullable=True),
    pa.field("locator", pa.string(), nullable=False),
])

LDA_DEDUPE_CORROB_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("left_source_system", pa.string(), nullable=False),
    pa.field("left_source_identifier", pa.string(), nullable=False),
    pa.field("right_source_system", pa.string(), nullable=False),
    pa.field("right_source_identifier", pa.string(), nullable=False),
    pa.field("judgement", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("audit_stratum", pa.string(), nullable=False),
    pa.field("match_weight", pa.float64(), nullable=False),
    pa.field("left_name", pa.string(), nullable=False),
    pa.field("right_name", pa.string(), nullable=False),
    pa.field("left_years", pa.string(), nullable=False),
    pa.field("right_years", pa.string(), nullable=False),
    pa.field("shared_clients", pa.string(), nullable=False),
    pa.field("shared_covered_positions", pa.string(), nullable=False),
    pa.field("shared_registrants", pa.string(), nullable=False),
    pa.field("rationale", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
])

# A directly reviewed career link has no model score. Preserve prior tables byte for byte.
LDA_DEDUPE_ALIAS_SCHEMA = pa.schema([
    field.with_nullable(True) if field.name == "match_weight" else field for field in LDA_DEDUPE_CORROB_SCHEMA
])

LDA_DEDUPE_MIDNAME_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("left_source_system", pa.string(), nullable=False),
    pa.field("left_source_identifier", pa.string(), nullable=False),
    pa.field("right_source_system", pa.string(), nullable=False),
    pa.field("right_source_identifier", pa.string(), nullable=False),
    pa.field("judgement", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("audit_stratum", pa.string(), nullable=False),
    pa.field("match_weight", pa.float64(), nullable=False),
    pa.field("left_name", pa.string(), nullable=False),
    pa.field("right_name", pa.string(), nullable=False),
    pa.field("left_years", pa.string(), nullable=False),
    pa.field("right_years", pa.string(), nullable=False),
    pa.field("shared_middle_name", pa.string(), nullable=False),
    pa.field("year_gap", pa.int64(), nullable=False),
    pa.field("year_span", pa.int64(), nullable=False),
    pa.field("left_registrants", pa.string(), nullable=False),
    pa.field("right_registrants", pa.string(), nullable=False),
    pa.field("rationale", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
])

LDA_BIOGUIDE_MOC_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("left_source_system", pa.string(), nullable=False),
    pa.field("left_source_identifier", pa.string(), nullable=False),
    pa.field("right_source_system", pa.string(), nullable=False),
    pa.field("right_source_identifier", pa.string(), nullable=False),
    pa.field("judgement", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("bioguide_id", pa.string(), nullable=False),
    pa.field("lda_lobbyist_id", pa.string(), nullable=False),
    pa.field("bioguide_name", pa.string(), nullable=False),
    pa.field("lda_name", pa.string(), nullable=False),
    pa.field("bioguide_birth_year", pa.int64(), nullable=True),
    pa.field("min_filing_year", pa.int64(), nullable=True),
    pa.field("max_filing_year", pa.int64(), nullable=True),
    pa.field("covered_position", pa.string(), nullable=False),
    pa.field("rationale", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
])

ERROR_LOBBYISTS_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("category", pa.string(), nullable=False),
    pa.field("ruling", pa.string(), nullable=False),
    pa.field("reason", pa.string(), nullable=False),
    pa.field("left_source_system", pa.string(), nullable=False),
    pa.field("left_source_identifier", pa.string(), nullable=False),
    pa.field("raw_name", pa.string(), nullable=False),
    pa.field("first_name", pa.string(), nullable=True),
    pa.field("middle_name", pa.string(), nullable=True),
    pa.field("last_name", pa.string(), nullable=True),
    pa.field("suffix", pa.string(), nullable=True),
    pa.field("filing_count", pa.int64(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("detail", pa.string(), nullable=False),
])

HELD_CANDIDATES_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("category", pa.string(), nullable=False),
    pa.field("ruling", pa.string(), nullable=False),
    pa.field("reason", pa.string(), nullable=False),
    pa.field("left_source_system", pa.string(), nullable=False),
    pa.field("left_source_identifier", pa.string(), nullable=False),
    pa.field("right_source_system", pa.string(), nullable=True),
    pa.field("right_source_identifier", pa.string(), nullable=True),
    pa.field("proposed", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=True),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("detail", pa.string(), nullable=False),
])

FORMER_OFFICIAL_EDGES_SCHEMA: pa.Schema = pa.schema([
    pa.field("relationship_id", pa.string(), nullable=False),
    pa.field("relationship_key", pa.string(), nullable=False),
    pa.field("relationship_type", pa.string(), nullable=False),
    pa.field("subject_kind", pa.string(), nullable=False),
    pa.field("subject_system", pa.string(), nullable=False),
    pa.field("subject_identifier", pa.string(), nullable=False),
    pa.field("object_kind", pa.string(), nullable=False),
    pa.field("object_system", pa.string(), nullable=False),
    pa.field("object_identifier", pa.string(), nullable=False),
    pa.field("valid_from", pa.date32(), nullable=False),
    pa.field("valid_through", pa.date32(), nullable=True),
    pa.field("validity_basis", pa.string(), nullable=False),
    pa.field("first_observed_on", pa.date32(), nullable=True),
    pa.field("last_observed_on", pa.date32(), nullable=True),
    pa.field("observation_count", pa.int64(), nullable=False),
    pa.field("role_detail", pa.string(), nullable=True),
    pa.field("asserted_by", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("evidence_locator", pa.string(), nullable=False),
    pa.field("assertion_basis", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
    pa.field("source_sha256", pa.string(), nullable=False),
    pa.field("covered_bucket", pa.string(), nullable=False),
])

FORMER_OFFICIAL_MENTIONS_SCHEMA: pa.Schema = pa.schema([
    pa.field("mention_system", pa.string(), nullable=False),
    pa.field("mention_identifier", pa.string(), nullable=False),
    pa.field("mention_family", pa.string(), nullable=False),
    pa.field("mention_text", pa.string(), nullable=False),
    pa.field("normalized_text", pa.string(), nullable=False),
    pa.field("rule_version", pa.string(), nullable=False),
    pa.field("edge_count", pa.int64(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("source_sha256", pa.string(), nullable=False),
])

BUNDLE_CLAIMS_SCHEMA: pa.Schema = pa.schema([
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

# --- Junk/error name filtering & normalization rules ----------------------------------------------

PLACEHOLDER_NAME_PARTS: frozenset[str] = frozenset({
    "n/a",
    "na",
    "n a",
    "n/ a",
    "n /a",
    "n / a",
    "none",
    "non",
    "null",
    "x",
    "-",
    "deleted",
    "removed",
    "error",
    "",
})

_NA_PLACEHOLDER_PART_RE = re.compile(r"(?i)^\s*n\s*/?\s*a\b")

ERROR_NAME_MARKER_RE = re.compile(
    r"(?i)(?:"
    r"\bregistered\s+in\s+error\b|"
    r"\badded\s+(?:as\s+an?\s+|in\s+)error\b|"
    r"\blisted\s+in\s+error\b|"
    r"\bentered\s+in\s+error\b|"
    r"\bin\s+error\b|"
    r"\bno\s+lobbying\b|"
    r"\bnot\s+an?\s+employee\b|"
    r"^\s*\(\s*continued\s*\)\s*$|"
    r"\*{2,}\s*continued\s*\*{2,}|"
    r"\bnever\s+(?:a\s+)?lobbyist\b|"
    r"\bnever\s+lobbied\b|"
    r"\bdid\s+not\s+lobby\b|"
    r"\bnever\s+employed\b|"
    r"\bnever\s+should\s+have\s+been\s+listed\b|"
    r"\bnon-employee\s+listed\b|"
    r"\bnot\s+applicable\b|"
    r"\bnot\s+available\b|"
    r"\bno\s+one\s+w\b|"
    r"\bothers\s+(?:w\s+)?less\s+than\b|"
    r"\bvacant\s+position\b|"
    r"\bfara\s+exemption\b|"
    r"\bexpenses\s+of\s+\$|"
    r"\berror\)"
    r")"
)

EXACT_JUNK_FIRST_LAST: frozenset[tuple[str, str]] = frozenset({
    ("tbd", "tbd"),
    ("unknown", "unknown"),
    ("self", "self"),
    ("ditto", "ditto"),
    ("see", "see note"),
    ("lobbyist", "inactive"),
    ("no", "change"),
    ("the", "group"),
    ("wexler", "group"),
    ("accord", "group"),
    ("steel", "steel manufacturers assoc."),
    ("stuntz", "stuntz"),
    ("gregor", "lobbyist"),
    ("reid", "lobbyist"),
})

_CONTRACTOR_PAREN_RE = re.compile(r"(?i)\(\s*(?:contractor|contract\s+lobbyist|continued)\s*\)")

_BAD_MIDDLE_TOKENS: frozenset[str] = frozenset({
    "jr", "sr", "ii", "iii", "iv", "v", "vi", "esq", "md", "phd", "jd", "dr",
    "mr", "ms", "mrs", "none", "na", "null", "contractor", "de", "del", "la",
    "van", "von", "st", "mac", "mc", "the", "of", "and",
})

_ORG_CORP_SUFFIX_RE = re.compile(
    r"(?i)\b(?:inc(?:orporated)?|llc|l\.l\.c\.|llp|l\.l\.p\.|lp|l\.p\.|corp(?:oration)?|"
    r"co(?:mpany)?|ltd|limited|pllc|pc|p\.c\.|pa|p\.a\.|plc|na|n\.a\.|fka|dba|the)\b\.?"
)

_ORG_PLACEHOLDER_NORM: frozenset[str] = frozenset({
    "", "na", "n a", "none", "self", "unknown", "various", "not applicable", "individual", "tbd",
})

NA_COVERED_POSITION_RE = re.compile(
    r"(?i)^(?:"
    r"n\s*/?\s*a/?|"
    r"none(?:\s+(?:applicable|listed|known|reported|held|disclosed|previously|at\s+this\s+time|\(?\s*n/?a\s*\)?))?|"
    r"not\s+applicable|"
    r"no\s+(?:covered\s+(?:official\s+)?positions?|prior\s+covered\s+positions?|previous\s+covered\s+positions?|government\s+positions?|positions?)?|"
    r"no|nil|null|blank|yes|x+|[-–—\.\s_/,;:0`'\"]+|"
    r"non\s*-?\s*covered(?:\s+official)?|"
    r"not\s+a\s+covered(?:\s+official)?|"
    r"does\s+not\s+apply"
    r")[\.\s]*$"
)

_COV_ABBREV_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\bu\.?\s*s\.?\b"), "us"),
    (re.compile(r"\bunited\s+states\b"), "us"),
    (re.compile(r"\bsen\.?\b"), "senator"),
    (re.compile(r"\brep\.?\b"), "representative"),
    (re.compile(r"\bcong\.?\b"), "congressman"),
    (re.compile(r"\bcomm\.?\b"), "committee"),
    (re.compile(r"\bsubcomm\.?\b"), "subcommittee"),
    (re.compile(r"\bdept\.?\b"), "department"),
    (re.compile(r"\bleg\.?\b"), "legislative"),
    (re.compile(r"\basst\.?\b"), "assistant"),
    (re.compile(r"\bdir\.?\b"), "director"),
    (re.compile(r"\bdep\.?\b"), "deputy"),
    (re.compile(r"\bsr\.?\b"), "senior"),
    (re.compile(r"\bsec\.?\b"), "secretary"),
    (re.compile(r"\badmin\.?\b"), "administrative"),
    (re.compile(r"\bexec\.?\b"), "executive"),
    (re.compile(r"\bofc\.?\b"), "office"),
    (re.compile(r"\bcos\b"), "chief of staff"),
    (re.compile(r"\bld\b"), "legislative director"),
    (re.compile(r"\bla\b"), "legislative assistant"),
    (re.compile(r"\baa\b"), "administrative assistant"),
    (re.compile(r"\bformer\b|\bfmr\b"), ""),
)

_GENERIC_COV_FOR_CORROB_RE = re.compile(
    r"(?i)^(?:president|vice president|vp|partner|principal|principle|lobbyist|consultant|ceo|"
    r"associate|director|attorney|counsel|manager|chairman|chair|member|staff|owner|shareholder|"
    r"advocate|of counsel|senior advisor|general counsel|chief of staff|legislative director|"
    r"legislative assistant|staff assistant|press secretary|communications director|policy advisor|"
    r"policy director|special assistant|executive director|managing director|senior counsel|"
    r"deputy chief of staff|see page \d+|see above|see prior.*|terminated|retired|none|n a|"
    r"us senate|us house|us congress|house staff|senate staff|congressional staff|white house|"
    r"department of \w+|us senator|us representative|congressman|member of congress)$"
)

_GENERIC_FED_BIO_STOPWORDS: frozenset[str] = frozenset({
    "of", "to", "for", "and", "the", "in", "at", "on", "us", "rep", "sen", "senator",
    "representative", "congressman", "congresswoman", "house", "senate", "congress", "staff",
    "director", "assistant", "legislative", "chief", "counsel", "senior", "deputy", "office",
    "committee", "subcommittee", "former", "advisor", "adviser", "policy", "member", "president",
    "vice", "partner", "lobbyist", "consultant", "manager", "associate", "principal", "attorney",
    "government", "relations", "affairs", "federal", "public", "executive", "special",
    "administrative", "leg", "asst", "dir", "dep", "sec", "comm", "cmte", "dept", "united",
    "states", "correspondent", "aide", "clerk", "intern", "fellow", "professional", "floor",
    "majority", "minority", "press", "secretary", "communications", "district", "state",
})

# --- Strict Former Member of Congress regexes -----------------------------------------------------

STRICT_STAFFER_CUE_RE = re.compile(
    r"(?i)\b(?:"
    r"chief\s+(?:of\s+)?staff|chie\w*\s+of\s+staff|cheif\s+of\s+staff|cos|deputy\s+chief|"
    r"leg(?:islative|\.)?\s*(?:dir(?:ector|\.)?|asst\.?|assistant|aide|correspondent|counsel|fellow|intern|staff)|"
    r"staff\s*(?:dir(?:ector|\.)?|asst\.?|assistant|member|counsel|aide|attorney|advisor|writer|secretary|economist|chief)|"
    r"staffer|professional\s+staff|committee\s+staff|personal\s+staff|senate\s+staff|house\s+staff|congressional\s+staff|"
    r"admin(?:istrative|\.)?\s*(?:asst\.?|assistant|dir(?:ector|\.)?)|"
    r"exec(?:utive|\.)?\s*(?:asst\.?|assistant|dir(?:ector|\.)?)|"
    r"special\s+(?:asst\.?|assistant|counsel|advisor)|personal\s+(?:asst\.?|assistant)|research\s+(?:asst\.?|assistant)|"
    r"(?:general|senior|sr\.?|deputy|tax|health|trade|legal|chief|assistant|associate|majority|minority|floor)\s+counsel|"
    r"counsel\s*(?:to|for|,|-|:|at)|"
    r"press\s+sec(?:retary|\.)?|comm(?:unications?|\.)?\s*dir(?:ector|\.)?|"
    r"policy\s*(?:dir(?:ector|\.)?|advisor|analyst|coordinator|counsel)|"
    r"senior\s+(?:advisor|policy|aide|leg(?:islative|\.)?|asst\.?|assistant|counsel|fellow|associate)|"
    r"sr\.?\s+(?:advisor|policy|aide|l\.?a\.?|l\.?d\.?|asst\.?|assistant|counsel)|"
    r"(?:district|state|field|regional|projects?|outreach|coalitions?|floor|operations?|political|finance|national\s+security|budget|communications)\s+(?:dir(?:ector|\.)?|rep(?:resentative|\.)?|advisor|coord(?:inator|\.)?|manager)|"
    r"scheduler|office\s+(?:of|manager|dir(?:ector|\.)?)|intern|fellow|clerk|page|aide|assistant\s+to|advisor\s+to|"
    r"dir(?:ector|\.)?\s+(?:of|for|,|-)|manager|coordinator|analyst|economist|speechwriter|spokes(?:person|man|woman)|"
    r"campaign|liaison|caseworker|constituent|receptionist|secretary\s+to|deputy\s+dir(?:ector|\.)?|deputy\s+press|"
    r"subcommittee|committee|parliamentarian|sergeant\s+at\s+arms|chaplain|historian|doorkeeper|librarian|"
    r"whip\s+(?:staff|aide|asst\.?|assistant|dir(?:ector|\.)?|counsel|advisor|office)|"
    r"leadership\s+(?:staff|aide|advisor|dir(?:ector|\.)?|counsel|office)|"
    r"l\.?a\.?|l\.?d\.?|l\.?c\.?|a\.?a\.?|"
    r"(?:for|to|with|under)\s+(?:the\s+)?(?:former\s+)?(?:u\.?\s*s\.?\s*)?(?:sen(?:ator|\.)?|rep(?:resentative|\.)?|cong(?:ress(?:man|woman|person)|\.)?|member\s+of\s+congress|house\s+member|speaker|majority\s+leader|minority\s+leader)|"
    r"(?:state|virginia|texas|california|florida|new\s+york|ohio|illinois|michigan|georgia|pennsylvania|north\s+carolina|massachusetts|new\s+jersey|indiana|arizona|colorado|maryland|minnesota|missouri|wisconsin|alabama|louisiana|kentucky|oklahoma|oregon|connecticut|iowa|utah|nevada|arkansas|kansas|mississippi|nebraska|idaho|hawaii|maine|montana|delaware|vermont|wyoming|alaska|rhode\s+island|south\s+dakota|north\s+dakota|new\s+mexico|west\s+virginia|new\s+hampshire|south\s+carolina|tennessee|washington)\s+(?:senator|rep(?:resentative)?|house|senate|assembly|legislat)"
    r")\b"
)

STRICT_SELF_MOC_RE = re.compile(
    r"(?i)^(?:former\s+|fmr\.?\s+|retired\s+|ret\.?\s+|hon\.?\s+)?(?:"
    r"(?:u\.?\s*s\.?\s*|united\s+states\s+)?senator(?:\s*(?:,|from|for|-|–|—|\(|\[|\d|$).*)|"
    r"(?:u\.?\s*s\.?\s*|united\s+states\s+)sen\.?(?:\s*(?:,|from|for|-|–|—|\(|\[|\d|$).*)|"
    r"(?:u\.?\s*s\.?\s*|united\s+states\s+)?congress(?:man|woman|person)(?:\s*(?:,|from|for|-|–|—|\(|\[|\d|$).*)|"
    r"(?:u\.?\s*s\.?\s*|united\s+states\s+)rep(?:resentative)?(?:\s*(?:,|from|for|in\s+congress|to\s+congress|-|–|—|\(|\[|\d|$).*)|"
    r"member\s+of\s+(?:the\s+)?(?:u\.?\s*s\.?\s*|united\s+states\s+)?(?:congress|senate|house\s+of\s+representatives|house)(?:\s*(?:,|from|for|-|–|—|\(|\[|\d|$).*)|"
    r"member\s*[,;:\-]\s*(?:the\s+)?(?:u\.?\s*s\.?\s*|united\s+states\s+)?(?:congress|senate|house\s+of\s+representatives|house)(?:\s*.*)|"
    r"(?:u\.?\s*s\.?\s*|united\s+states\s+)senate\s+member(?:\s*.*)|"
    r"(?:u\.?\s*s\.?\s*|united\s+states\s+)?house\s+(?:member|representative)(?:\s*(?:,|from|for|-|–|—|\(|\[|\d|$).*)|"
    r"(?:u\.?\s*s\.?\s*|united\s+states\s+)?house\s+of\s+representatives\s*[-–—:,]\s*(?:member|representative)(?:\s*.*)|"
    r"(?:u\.?\s*s\.?\s*)?delegate\s+to\s+(?:the\s+)?(?:u\.?\s*s\.?\s*)?(?:congress|house)(?:\s*.*)"
    r")$"
)

_NON_CONG_REP_RE = re.compile(
    r"(?i)\b(?:trade|sales|special|permanent|alternate|personal|customer|field|union|state|"
    r"un|u\.n\.|nato|oecd|wto|government|washington|federal|regional|account|client|"
    r"authorized|legal|patient|public)\s+rep(?:resentative)?\b"
)

_NAMED_OFFICIAL_AFTER_TITLE_RE = re.compile(
    r"(?i)^(?:former\s+|fmr\.?\s+|hon\.?\s+)?(?:u\.?\s*s\.?\s*|united\s+states\s+)?"
    r"(?:senator|sen\.?|congress(?:man|woman|person)|rep(?:resentative)?)\s+"
    r"([A-Z][a-zA-Z\.'-]+(?:\s+[A-Z][a-zA-Z\.'-]+){0,3})"
)

_NON_PERSON_AFTER_MOC_TITLE: frozenset[str] = frozenset({
    "from", "for", "of", "in", "to", "at", "ret", "retired", "u", "us", "united",
    "congress", "house", "senate", "district", "state", "member", "republican", "democrat",
    "california", "texas", "florida", "new", "ohio", "illinois", "michigan", "georgia",
    "pennsylvania", "north", "south", "west", "virginia", "massachusetts", "indiana",
    "arizona", "colorado", "maryland", "minnesota", "missouri", "wisconsin", "alabama",
    "louisiana", "kentucky", "oklahoma", "oregon", "connecticut", "iowa", "utah", "nevada",
    "arkansas", "kansas", "mississippi", "nebraska", "idaho", "hawaii", "maine", "montana",
    "delaware", "vermont", "wyoming", "alaska", "rhode", "tennessee", "washington",
    "ca", "tx", "fl", "ny", "oh", "il", "mi", "ga", "pa", "nc", "ma", "nj", "in", "az",
    "co", "md", "mn", "mo", "wi", "al", "la", "ky", "ok", "or", "ct", "ia", "ut", "nv",
    "ar", "ks", "ms", "ne", "id", "hi", "me", "mt", "de", "vt", "wy", "ak", "ri", "sd",
    "nd", "nm", "wv", "nh", "sc", "tn", "wa", "dc", "pr", "gu", "vi", "as", "mp",
})

# --- High-Precision Federal Covered-Position Allowlist & Target Org Resolvers ---------------------

POINTER_COVERED_RE = re.compile(
    r"(?i)^(?:"
    r"see\s+(?:page|pg|p\.|above|below|prior|previous|attached|attachment|addendum|continuation|"
    r"line|filing|report|ld-?\d|original|registration|item|section|form|list|notes?|history|"
    r"details|other|supplement)|"
    r"(?:\*\s*)?(?:ceased|terminated|no\s+longer|not\s+a|non-?covered|inactive|retired|left|"
    r"withdrawn|removed|deleted|never\s+held|same\s+as\s+(?:above|prior|previous)|refer\s+to|"
    r"attached|continued|on\s+file|previously\s+(?:reported|filed|listed|disclosed)|please\s+see|"
    r"per\s+prior|no\s+lobbying\s+contacts)\b"
    r")"
)

BARE_PRIVATE_TITLE_RE = re.compile(
    r"(?i)^(?:(?:senior|sr\.?|executive|exec\.?|managing|associate|assistant|asst\.?|deputy|"
    r"vice|chief|general|group|regional|national|global|federal|government|governmental|public|"
    r"regulatory|legislative|external|corporate|legal|tax|health|policy|political|communications|"
    r"grassroots|media|state|local|washington|dc|d\.c\.|contract|in-?house)\s+){0,3}"
    r"(?:president|vice\s+president|vp|svp|evp|avp|ceo|cfo|coo|cto|cio|cmo|partner|principal|"
    r"principle|lobbyist|consultant|attorney|lawyer|counsel|of\s+counsel|counselor|director|"
    r"manager|associate|advisor|adviser|analyst|specialist|coordinator|representative|officer|"
    r"chairman|chairwoman|chairperson|chair|vice\s+chair|member|founder|co-?founder|owner|"
    r"proprietor|shareholder|share\s+holder|stockholder|advocate|agent|contractor|employee|"
    r"intern|fellow|assistant|aide|clerk|secretary|treasurer|comptroller|controller|accountant|"
    r"economist|engineer|scientist|physician|doctor|professor|researcher|writer|editor|"
    r"spokesperson|spokesman|spokeswoman|liaison|strategist|planner|administrator|superintendent|"
    r"executive|staff|staffer|professional|paralegal|government\s+relations|public\s+affairs|"
    r"external\s+affairs|regulatory\s+affairs|legislative\s+affairs|federal\s+affairs|"
    r"government\s+affairs|governmental\s+affairs|public\s+policy)"
    r"(?:\s*(?:,|/|&|\band\b|-|of|for)\s*(?:ceo|cfo|coo|president|chairman|partner|principal|"
    r"government|governmental|public|federal|external|legislative|regulatory|corporate|legal|"
    r"policy|washington|dc|d\.c\.|national|state|local|affairs|relations|advocacy|practice|"
    r"group|services|consulting|strategies|solutions|lobbying|operations|strategy|communications|"
    r"development|management|programs|research|outreach|pac|board))*"
    r"[\.\s]*$"
)

STATE_LOCAL_ONLY_RE = re.compile(
    r"(?i)\b(?:state\s+(?:senator|senate|representative|house|assembly|legislat\w*|governor|"
    r"attorney\s+general|treasurer|secretary\s+of\s+state|comptroller|auditor|department|"
    r"agency|commission|board)|governor\s+of\s+|lt\.?\s+governor|lieutenant\s+governor|"
    r"mayor\s+of|city\s+council|county\s+(?:commissioner|supervisor|executive|attorney)|"
    r"municipal|commonwealth\s+of|general\s+assembly|borough\s+president)\b"
)

PARTY_CAMPAIGN_ONLY_RE = re.compile(
    r"(?i)\b(?:nrcc|dccc|dscc|rscc|nrsc|rnc|dnc|pac|political\s+action\s+committee|campaign\s+committee)\b"
)

WHITE_HOUSE_EOP_RE = re.compile(
    r"(?i)\b(?:"
    r"white\s+house|executive\s+office\s+of\s+the\s+president|\beop\b|\bomb\b|"
    r"office\s+of\s+management\s+(?:and|&)\s+budget|"
    r"\bnsc\b|national\s+security\s+council|\bnec\b|national\s+economic\s+council|"
    r"(?<!senate\s)(?<!sen\.\s)\bdpc\b|domestic\s+policy\s+council|\bustr\b|"
    r"(?:u\.?\s*s\.?\s*|united\s+states\s+)?trade\s+rep(?:resentative|\.)?|"
    r"\bceq\b|council\s+on\s+environmental\s+quality|"
    r"council\s+of\s+economic\s+advis[eo]rs|\bostp\b|"
    r"office\s+of\s+science\s+(?:and|&)\s+technology\s+policy|\bondcp\b|"
    r"office\s+of\s+national\s+drug\s+control\s+policy|"
    r"office\s+of\s+the\s+vice\s+president|\bovp\b|"
    r"vice\s+president(?:'s)?\s+(?:office|staff|counsel|chief|advisor|assistant)|"
    r"(?:deputy\s+|special\s+)?assistant\s+to\s+the\s+president|"
    r"counsel(?:or)?\s+to\s+the\s+president|presidential\s+(?:personnel|advisor|assistant|appointee)|"
    r"west\s+wing|first\s+lady|cabinet\s+affairs"
    r")(?:\b|(?<=\.)(?=\W|$))"
)

CONG_COMMITTEE_RE = re.compile(
    r"(?i)\b(?:"
    r"(?:u\.?\s*s\.?\s*|united\s+states\s+)?(?:senate|house|congressional|joint)\s+(?:select\s+|special\s+|permanent\s+|standing\s+)?(?:sub)?comm(?:ittee|\.)?|"
    r"(?:sub)?committee\s+on\s+(?:appropriations|armed\s+services|banking|budget|commerce|"
    r"education|energy|environment|ethics|finance|financial\s+services|foreign\s+(?:affairs|relations)|"
    r"health|homeland\s+security|house\s+administration|indian\s+affairs|intelligence|judiciary|"
    r"natural\s+resources|oversight|rules|science|small\s+business|standards|transportation|"
    r"veterans|ways\s+(?:and|&)\s+means|agriculture|aging|economic|taxation|printing|library|"
    r"government\s+(?:affairs|reform|operations)|governmental\s+affairs|public\s+works|interior|"
    r"merchant\s+marine|post\s+office|resources|international\s+relations|national\s+security|"
    r"labor|human\s+resources)|"
    r"(?:house|senate)\s+(?:ways\s+(?:and|&)\s+means|energy\s+(?:and|&)\s+commerce|"
    r"financial\s+services|appropriations|armed\s+services|judiciary|finance|banking|commerce|"
    r"budget|agriculture|foreign\s+(?:affairs|relations)|homeland\s+security|intelligence|"
    r"oversight|transportation|veterans|small\s+business|natural\s+resources|education|rules|"
    r"science|ethics|environment\s+(?:and|&)\s+public\s+works|help\s+comm|epw|hsgac|hasc|sasc|"
    r"hfac|sfrc|hfsc|hvac|svac|hpsci|ssci)|"
    r"jct|joint\s+committee\s+on\s+taxation|joint\s+economic\s+committee|"
    r"ways\s+(?:and|&)\s+means|energy\s+(?:and|&)\s+commerce|"
    r"hsgac|hasc|sasc|hpsci|ssci|hfsc|hfac|sfrc"
    r")(?:\b|(?<=\.)(?=\W|$))"
)

CONG_OFFICE_RE = re.compile(
    r"(?i)\b(?:"
    r"u\.?\s*s\.?\s*senate|united\s+states\s+senate|"
    r"u\.?\s*s\.?\s*house(?:\s+of\s+representatives)?|united\s+states\s+house(?:\s+of\s+representatives)?|"
    r"(?<!state\s)house\s+of\s+representatives|u\.?\s*s\.?\s*congress|united\s+states\s+congress|"
    r"(?:senate|house)\s+(?:majority|minority)\s+(?:leader|whip|conference|caucus|policy|office|staff|floor|counsel|leadership)|"
    r"speaker\s+of\s+the\s+house|office\s+of\s+the\s+speaker|"
    r"(?:house|senate)\s+(?:republican|democratic)\s+(?:conference|caucus|policy|steering)|"
    r"senate\s+dpc|senate\s+dpcc|\bsdpc\b|"
    r"(?<!state\s)(?:u\.?\s*s\.?\s*)?(?:senator|congressman|congresswoman|congressperson)\s+[A-Z]|"
    r"(?<!state\s)(?:u\.?\s*s\.?\s*)?sen\.\s+[A-Za-z]|"
    r"(?<!state\s)(?:u\.?\s*s\.?\s*)?rep\.\s+[A-Z][a-zA-Z\.'-]+|"
    r"(?<!state\s)(?:u\.?\s*s\.?\s*)?cong\.\s+[A-Za-z]|"
    r"office\s+of\s+(?:the\s+)?(?<!state\s)(?:u\.?\s*s\.?\s*)?(?<!state\s)(?:sen(?:ator|\.)?|rep(?:resentative|\.)?|cong(?:ress(?:man|woman|person)?|\.)?)|"
    r"(?:chief\s+of\s+staff|leg(?:islative|\.)?\s*(?:dir(?:ector|\.)?|asst\.?|assistant|aide|correspondent|counsel)|"
    r"press\s+sec(?:retary|\.)?|comm(?:unications|\.)?\s*dir(?:ector|\.)?|district\s+dir(?:ector|\.)?|"
    r"state\s+dir(?:ector|\.)?|scheduler|floor\s+(?:dir|asst|assistant|counsel)|policy\s+(?:dir|advisor)|"
    r"sr\.?\s+l\.?a\.?|counsel|staff\s+dir(?:ector|\.)?|professional\s+staff|staff\s+asst\.?|staff\s+assistant|"
    r"admin(?:istrative)?\s+asst\.?|aide|staffer).{0,45}(?<!state\s)\b(?:sen(?:ator|\.)?|rep(?:\.|resentative)?|cong(?:ress(?:man|woman|person)?|\.)?|"
    r"u\.?\s*s\.?\s*house|u\.?\s*s\.?\s*senate|capitol\s+hill)(?:\b|(?<=\.)(?=\W|$))|"
    r"(?:senate|house|congressional)\s+(?:staff|office|aide|counsel|fellow|intern|clerk|leadership|"
    r"budget|parliamentarian|sergeant\s+at\s+arms|secretary\s+of\s+the\s+senate|legislative)|"
    r"cbo|congressional\s+budget\s+office|gao|government\s+accountability\s+office|"
    r"general\s+accounting\s+office|crs|congressional\s+research\s+service|"
    r"architect\s+of\s+the\s+capitol|library\s+of\s+congress|gpo|"
    r"government\s+(?:printing|publishing)\s+office|capitol\s+police|medpac|macpac|"
    r"helsinki\s+commission|u\.?s\.?-china\s+economic"
    r")(?:\b|(?<=\.)(?=\W|$))"
)

EXEC_AGENCY_RE = re.compile(
    r"(?i)\b(?:"
    r"(?<!state\s)(?:u\.?\s*s\.?\s*|united\s+states\s+)?dep(?:artmen)?t\.?\s+of\s+(?:the\s+)?"
    r"(?:agriculture|commerce|defense|education|energy|health\s+(?:and|&)\s+human\s+services|"
    r"homeland\s+security|housing\s+(?:and|&)\s+urban\s+development|interior|justice|labor|"
    r"state|transportation|treasury|veterans\s+affairs|war|navy|army|air\s+force)|"
    r"(?:defense|justice|state(?!\s+dep(?:artmen)?t\.?\s+of\b)|treasury|commerce|agriculture|labor|energy|education|interior|"
    r"transportation|health\s+(?:and|&)\s+human\s+services|homeland\s+security|"
    r"housing\s+(?:and|&)\s+urban\s+development|veterans\s+affairs)\s+dep(?:artmen)?t\.?|"
    r"usda|dod|doj|hhs|dhs|hud|usaid|epa|fda|fcc|ftc|ferc|fdic|cfpb|cftc|cms|cdc|nih|fema|tsa|"
    r"cbp|uscis|faa|fhwa|nhtsa|noaa|nist|uspto|sba|ssa|opm|gsa|nasa|nsf|nrc|eeoc|nlrb|osha|irs|"
    r"fbi|dea|cia|odni|usitc|ntia|pbgc|usps|ncua|fhfa|occ|ots|ofheo|"
    r"(?:u\.?\s*s\.?\s*)?sec\s+(?:commissioner|chairman|chair|counsel|director|enforcement|staff)|"
    r"u\.?\s*s\.?\s*sec\b|securities\s+(?:and|&)\s+exchange\s+commission|"
    r"environmental\s+protection\s+agency|food\s+(?:and|&)\s+drug\s+administration|"
    r"federal\s+communications\s+commission|federal\s+trade\s+commission|"
    r"federal\s+energy\s+regulatory\s+commission|federal\s+aviation\s+administration|"
    r"federal\s+deposit\s+insurance|federal\s+reserve\s+(?:board|bank|system)|"
    r"internal\s+revenue\s+service|small\s+business\s+administration|"
    r"social\s+security\s+administration|general\s+services\s+administration|"
    r"office\s+of\s+personnel\s+management|centers\s+for\s+medicare|centers\s+for\s+disease|"
    r"national\s+institutes\s+of\s+health|national\s+aeronautics|national\s+science\s+foundation|"
    r"nuclear\s+regulatory\s+commission|commodity\s+futures\s+trading|"
    r"consumer\s+(?:product\s+safety|financial\s+protection)|equal\s+employment\s+opportunity|"
    r"national\s+labor\s+relations|occupational\s+safety|export-?import\s+bank|"
    r"overseas\s+private\s+investment|international\s+trade\s+commission|"
    r"surface\s+transportation\s+board|federal\s+election\s+commission|"
    r"federal\s+maritime\s+commission|federal\s+housing\s+finance|national\s+oceanic|"
    r"patent\s+(?:and|&)\s+trademark|bureau\s+of\s+land\s+management|bureau\s+of\s+reclamation|"
    r"bureau\s+of\s+indian\s+affairs|fish\s+(?:and|&)\s+wildlife|national\s+park\s+service|"
    r"u\.?\s*s\.?\s*forest\s+service|u\.?\s*s\.?\s*(?:army|navy|air\s+force|coast\s+guard|marine\s+corps)|"
    r"pentagon|joint\s+chiefs\s+of\s+staff|u\.?\s*s\.?\s*(?:embassy|mission\s+to|ambassador)|"
    r"ambassador\s+to|office\s+of\s+the\s+secretary\s+of\s+(?:defense|state|treasury|energy|"
    r"commerce|health|homeland|transportation|agriculture|interior|labor|education|veterans|housing)|"
    r"(?:secretary|deputy\s+secretary|under\s*secretary|assistant\s+secretary)\s+of\s+(?:the\s+)?"
    r"(?:defense|state|treasury|energy|commerce|health|homeland|transportation|agriculture|interior|"
    r"labor|education|veterans|housing|army|navy|air\s+force)|"
    r"federal\s+emergency\s+management|transportation\s+security\s+administration|"
    r"customs\s+(?:and|&)\s+border|immigration\s+(?:and|&)\s+customs|citizenship\s+(?:and|&)\s+immigration|"
    r"federal\s+highway|federal\s+railroad|federal\s+transit|federal\s+motor\s+carrier|"
    r"maritime\s+administration|national\s+highway\s+traffic|pipeline\s+(?:and|&)\s+hazardous|"
    r"national\s+transportation\s+safety|federal\s+bureau\s+of\s+investigation|"
    r"drug\s+enforcement|bureau\s+of\s+alcohol|u\.?\s*s\.?\s*marshals|"
    r"office\s+of\s+the\s+comptroller\s+of\s+the\s+currency|millennium\s+challenge|peace\s+corps|"
    r"agency\s+for\s+international\s+development|u\.?\s*s\.?\s*postal\s+service|"
    r"tennessee\s+valley\s+authority|pension\s+benefit\s+guaranty|mine\s+safety\s+(?:and|&)\s+health|"
    r"national\s+telecommunications|bureau\s+of\s+industry\s+(?:and|&)\s+security|"
    r"international\s+trade\s+administration|census\s+bureau|economic\s+development\s+administration|"
    r"minority\s+business\s+development|national\s+nuclear\s+security|"
    r"health\s+resources\s+(?:and|&)\s+services|substance\s+abuse|indian\s+health\s+service|"
    r"administration\s+for\s+children|office\s+of\s+the\s+surgeon\s+general|"
    r"national\s+credit\s+union|farm\s+credit\s+administration|merit\s+systems\s+protection|"
    r"federal\s+labor\s+relations|office\s+of\s+government\s+ethics|office\s+of\s+special\s+counsel|"
    r"defense\s+logistics|darpa|missile\s+defense|national\s+geospatial|national\s+reconnaissance|"
    r"defense\s+intelligence|national\s+security\s+agency|central\s+intelligence\s+agency|"
    r"u\.?\s*s\.?\s*attorney(?:'s)?\s+office|solicitor\s+general|assistant\s+u\.?\s*s\.?\s*attorney|"
    r"schedule\s+c|senior\s+executive\s+service|executive\s+level\s+(?:i|ii|iii|iv|v)"
    r")(?:\b|(?<=\.)(?=\W|$))"
)

FED_JUDICIARY_RE = re.compile(
    r"(?i)\b(?:"
    r"u\.?\s*s\.?\s*supreme\s+court|supreme\s+court\s+of\s+the\s+united\s+states|"
    r"u\.?\s*s\.?\s*(?:court\s+of\s+appeals|district\s+court|bankruptcy\s+court|tax\s+court|"
    r"court\s+of\s+federal\s+claims|court\s+of\s+international\s+trade|magistrate\s+judge|"
    r"district\s+judge|circuit\s+judge)|"
    r"administrative\s+office\s+of\s+(?:the\s+)?(?:u\.?\s*s\.?\s*|united\s+states\s+)?courts|"
    r"federal\s+judicial\s+center|judicial\s+conference\s+of\s+the\s+united\s+states|"
    r"federal\s+(?:judge|district\s+judge|circuit\s+judge|magistrate|bankruptcy\s+judge|administrative\s+law\s+judge)"
    r")\b"
)

# Priority order when one lobbyist_id lists multiple substantive covered positions.
_FEDERAL_BUCKET_PRIORITY: Mapping[str, int] = {
    "former_moc": 1,
    "white_house_eop": 2,
    "congressional_committee": 3,
    "congressional_office": 4,
    "executive_agency": 5,
    "federal_judiciary": 6,
}

# Ordered `(regex, federal_agencies_slug)` resolver rules (most specific sub-agencies first).
_AGENCY_RESOLVE_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    # White House / EOP
    (re.compile(r"(?i)\b(?:office\s+of\s+management\s+(?:and|&)\s+budget|omb)\b"), "management-and-budget-office"),
    (re.compile(r"(?i)\b(?:ustr|(?:u\.?\s*s\.?\s*|united\s+states\s+)?trade\s+rep(?:resentative|\.)?)(?:\b|(?<=\.)(?=\W|$))"), "trade-representative-office-of-united-states"),
    (re.compile(r"(?i)\b(?:national\s+security\s+council|nsc)\b"), "national-security-council"),
    (re.compile(r"(?i)\b(?:national\s+economic\s+council|nec)\b"), "national-economic-council"),
    (re.compile(r"(?i)\b(?:council\s+on\s+environmental\s+quality|ceq)\b"), "council-on-environmental-quality"),
    (re.compile(r"(?i)\b(?:office\s+of\s+science\s+(?:and|&)\s+technology\s+policy|ostp)\b"), "science-and-technology-policy-office"),
    (re.compile(r"(?i)\b(?:office\s+of\s+national\s+drug\s+control\s+policy|ondcp)\b"), "office-of-national-drug-control-policy"),
    (re.compile(r"(?i)\bcounsel\s+to\s+the\s+president\b"), "counsel-to-the-president"),
    (re.compile(r"(?i)\b(?:white\s+house|west\s+wing|assistant\s+to\s+the\s+president|presidential\s+personnel)\b"), "the-white-house-office"),
    (re.compile(r"(?i)\b(?:executive\s+office\s+of\s+the\s+president|eop)\b"), "executive-office-of-the-president"),
    # Legislative-branch agencies
    (re.compile(r"(?i)\b(?:congressional\s+budget\s+office|cbo)\b"), "congressional-budget-office"),
    (re.compile(r"(?i)\b(?:government\s+accountability\s+office|general\s+accounting\s+office|gao)\b"), "government-accountability-office"),
    (re.compile(r"(?i)\b(?:library\s+of\s+congress|congressional\s+research\s+service|crs)\b"), "library-of-congress"),
    (re.compile(r"(?i)\barchitect\s+of\s+the\s+capitol\b"), "architect-of-the-capitol"),
    (re.compile(r"(?i)\b(?:government\s+(?:printing|publishing)\s+office|gpo)\b"), "government-publishing-office"),
    (re.compile(r"(?i)\bu\.?s\.?-china\s+economic\b"), "u-s-china-economic-and-security-review-commission"),
    # Judiciary agency
    (re.compile(r"(?i)\badministrative\s+office\s+of\s+(?:the\s+)?(?:u\.?\s*s\.?\s*|united\s+states\s+)?courts\b"), "administrative-office-of-united-states-courts"),
    # Independent & sub-cabinet agencies (checked before parent cabinet departments!)
    (re.compile(r"(?i)\b(?:environmental\s+protection\s+agency|epa)\b"), "environmental-protection-agency"),
    (re.compile(r"(?i)\b(?:food\s+(?:and|&)\s+drug\s+administration|fda)\b"), "food-and-drug-administration"),
    (re.compile(r"(?i)\b(?:centers\s+for\s+medicare|cms)\b"), "centers-for-medicare-medicaid-services"),
    (re.compile(r"(?i)\b(?:centers\s+for\s+disease|cdc)\b"), "centers-for-disease-control-and-prevention"),
    (re.compile(r"(?i)\b(?:national\s+institutes\s+of\s+health|nih)\b"), "national-institutes-of-health"),
    (re.compile(r"(?i)\bhealth\s+resources\s+(?:and|&)\s+services\b"), "health-resources-and-services-administration"),
    (re.compile(r"(?i)\bsubstance\s+abuse\b"), "substance-abuse-and-mental-health-services-administration"),
    (re.compile(r"(?i)\bindian\s+health\s+service\b"), "indian-health-service"),
    (re.compile(r"(?i)\badministration\s+for\s+children\b"), "children-and-families-administration"),
    (re.compile(r"(?i)\b(?:federal\s+communications\s+commission|fcc)\b"), "federal-communications-commission"),
    (re.compile(r"(?i)\b(?:federal\s+trade\s+commission|ftc)\b"), "federal-trade-commission"),
    (re.compile(r"(?i)\b(?:securities\s+(?:and|&)\s+exchange\s+commission|u\.?\s*s\.?\s*sec\b|sec\s+(?:commissioner|chairman|chair|counsel|director|enforcement|staff))\b"), "securities-and-exchange-commission"),
    (re.compile(r"(?i)\b(?:commodity\s+futures\s+trading|cftc)\b"), "commodity-futures-trading-commission"),
    (re.compile(r"(?i)\b(?:consumer\s+financial\s+protection|cfpb)\b"), "consumer-financial-protection-bureau"),
    (re.compile(r"(?i)\bconsumer\s+product\s+safety\b"), "consumer-product-safety-commission"),
    (re.compile(r"(?i)\b(?:federal\s+energy\s+regulatory\s+commission|ferc)\b"), "federal-energy-regulatory-commission"),
    (re.compile(r"(?i)\b(?:federal\s+aviation\s+administration|faa)\b"), "federal-aviation-administration"),
    (re.compile(r"(?i)\b(?:federal\s+highway\s+administration|fhwa)\b"), "federal-highway-administration"),
    (re.compile(r"(?i)\bfederal\s+railroad\s+administration\b"), "federal-railroad-administration"),
    (re.compile(r"(?i)\bfederal\s+transit\s+administration\b"), "federal-transit-administration"),
    (re.compile(r"(?i)\b(?:national\s+highway\s+traffic|nhtsa)\b"), "national-highway-traffic-safety-administration"),
    (re.compile(r"(?i)\bmaritime\s+administration\b"), "maritime-administration"),
    (re.compile(r"(?i)\bsurface\s+transportation\s+board\b"), "surface-transportation-board"),
    (re.compile(r"(?i)\bnational\s+transportation\s+safety\b"), "national-transportation-safety-board"),
    (re.compile(r"(?i)\b(?:federal\s+deposit\s+insurance|fdic)\b"), "federal-deposit-insurance-corporation"),
    (re.compile(r"(?i)\b(?:office\s+of\s+the\s+comptroller\s+of\s+the\s+currency|\bocc\b)\b"), "comptroller-of-the-currency"),
    (re.compile(r"(?i)\b(?:federal\s+housing\s+finance\s+agency|fhfa)\b"), "federal-housing-finance-agency"),
    (re.compile(r"(?i)\bfederal\s+reserve\s+(?:board|bank|system)\b"), "federal-reserve-system"),
    (re.compile(r"(?i)\b(?:internal\s+revenue\s+service|irs)\b"), "internal-revenue-service"),
    (re.compile(r"(?i)\b(?:small\s+business\s+administration|sba)\b"), "small-business-administration"),
    (re.compile(r"(?i)\b(?:social\s+security\s+administration|ssa)\b"), "social-security-administration"),
    (re.compile(r"(?i)\b(?:general\s+services\s+administration|gsa)\b"), "general-services-administration"),
    (re.compile(r"(?i)\b(?:office\s+of\s+personnel\s+management|opm)\b"), "personnel-management-office"),
    (re.compile(r"(?i)\b(?:u\.?\s*s\.?\s*postal\s+service|usps)\b"), "postal-service"),
    (re.compile(r"(?i)\b(?:national\s+aeronautics|nasa)\b"), "national-aeronautics-and-space-administration"),
    (re.compile(r"(?i)\b(?:national\s+science\s+foundation|nsf)\b"), "national-science-foundation"),
    (re.compile(r"(?i)\b(?:nuclear\s+regulatory\s+commission|nrc)\b"), "nuclear-regulatory-commission"),
    (re.compile(r"(?i)\b(?:national\s+nuclear\s+security)\b"), "national-nuclear-security-administration"),
    (re.compile(r"(?i)\b(?:national\s+oceanic|noaa)\b"), "national-oceanic-and-atmospheric-administration"),
    (re.compile(r"(?i)\b(?:patent\s+(?:and|&)\s+trademark|uspto)\b"), "patent-and-trademark-office"),
    (re.compile(r"(?i)\b(?:national\s+telecommunications|ntia)\b"), "national-telecommunications-and-information-administration"),
    (re.compile(r"(?i)\b(?:nist|national\s+institute\s+of\s+standards)\b"), "national-institute-of-standards-and-technology"),
    (re.compile(r"(?i)\bbureau\s+of\s+industry\s+(?:and|&)\s+security\b"), "industry-and-security-bureau"),
    (re.compile(r"(?i)\binternational\s+trade\s+administration\b"), "international-trade-administration"),
    (re.compile(r"(?i)\bcensus\s+bureau\b"), "census-bureau"),
    (re.compile(r"(?i)\beconomic\s+development\s+administration\b"), "economic-development-administration"),
    (re.compile(r"(?i)\bminority\s+business\s+development\b"), "minority-business-development-agency"),
    (re.compile(r"(?i)\b(?:federal\s+emergency\s+management|fema)\b"), "federal-emergency-management-agency"),
    (re.compile(r"(?i)\b(?:transportation\s+security\s+administration|tsa)\b"), "transportation-security-administration"),
    (re.compile(r"(?i)\b(?:customs\s+(?:and|&)\s+border|cbp)\b"), "u-s-customs-and-border-protection"),
    (re.compile(r"(?i)\bimmigration\s+(?:and|&)\s+customs\b"), "u-s-immigration-and-customs-enforcement"),
    (re.compile(r"(?i)\b(?:citizenship\s+(?:and|&)\s+immigration|uscis)\b"), "u-s-citizenship-and-immigration-services"),
    (re.compile(r"(?i)\bu\.?\s*s\.?\s*coast\s+guard\b"), "coast-guard"),
    (re.compile(r"(?i)\b(?:federal\s+bureau\s+of\s+investigation|fbi)\b"), "federal-bureau-of-investigation"),
    (re.compile(r"(?i)\b(?:drug\s+enforcement|dea)\b"), "drug-enforcement-administration"),
    (re.compile(r"(?i)\bbureau\s+of\s+alcohol\b"), "alcohol-tobacco-firearms-and-explosives-bureau"),
    (re.compile(r"(?i)\b(?:central\s+intelligence\s+agency|cia)\b"), "central-intelligence-agency"),
    (re.compile(r"(?i)\bdefense\s+intelligence\b"), "defense-intelligence-agency"),
    (re.compile(r"(?i)\bnational\s+geospatial\b"), "national-geospatial-intelligence-agency"),
    (re.compile(r"(?i)\b(?:odni|director\s+of\s+national\s+intelligence)\b"), "national-intelligence-office-of-the-national-director"),
    (re.compile(r"(?i)\bdefense\s+logistics\b"), "defense-logistics-agency"),
    (re.compile(r"(?i)\b(?:agency\s+for\s+international\s+development|usaid)\b"), "agency-for-international-development"),
    (re.compile(r"(?i)\bexport-?import\s+bank\b"), "export-import-bank"),
    (re.compile(r"(?i)\b(?:international\s+trade\s+commission|usitc)\b"), "international-trade-commission"),
    (re.compile(r"(?i)\bmillennium\s+challenge\b"), "millennium-challenge-corporation"),
    (re.compile(r"(?i)\boverseas\s+private\s+investment\b"), "overseas-private-investment-corporation"),
    (re.compile(r"(?i)\bpeace\s+corps\b"), "peace-corps"),
    (re.compile(r"(?i)\b(?:equal\s+employment\s+opportunity|eeoc)\b"), "equal-employment-opportunity-commission"),
    (re.compile(r"(?i)\b(?:national\s+labor\s+relations|nlrb)\b"), "national-labor-relations-board"),
    (re.compile(r"(?i)\b(?:occupational\s+safety|osha)\b"), "occupational-safety-and-health-administration"),
    (re.compile(r"(?i)\bmine\s+safety\s+(?:and|&)\s+health\b"), "mine-safety-and-health-administration"),
    (re.compile(r"(?i)\b(?:pension\s+benefit\s+guaranty|pbgc)\b"), "pension-benefit-guaranty-corporation"),
    (re.compile(r"(?i)\bfederal\s+election\s+commission\b"), "federal-election-commission"),
    (re.compile(r"(?i)\bfederal\s+maritime\s+commission\b"), "federal-maritime-commission"),
    (re.compile(r"(?i)\b(?:national\s+credit\s+union|ncua)\b"), "national-credit-union-administration"),
    (re.compile(r"(?i)\bfarm\s+credit\s+administration\b"), "farm-credit-administration"),
    (re.compile(r"(?i)\bfederal\s+labor\s+relations\b"), "federal-labor-relations-authority"),
    (re.compile(r"(?i)\bmerit\s+systems\s+protection\b"), "merit-systems-protection-board"),
    (re.compile(r"(?i)\boffice\s+of\s+government\s+ethics\b"), "government-ethics-office"),
    (re.compile(r"(?i)\boffice\s+of\s+special\s+counsel\b"), "special-counsel-office"),
    (re.compile(r"(?i)\btennessee\s+valley\s+authority\b"), "tennessee-valley-authority"),
    (re.compile(r"(?i)\bbureau\s+of\s+land\s+management\b"), "land-management-bureau"),
    (re.compile(r"(?i)\bbureau\s+of\s+reclamation\b"), "reclamation-bureau"),
    (re.compile(r"(?i)\bbureau\s+of\s+indian\s+affairs\b"), "indian-affairs-bureau"),
    (re.compile(r"(?i)\bfish\s+(?:and|&)\s+wildlife\b"), "fish-and-wildlife-service"),
    (re.compile(r"(?i)\bnational\s+park\s+service\b"), "national-park-service"),
    (re.compile(r"(?i)\bu\.?\s*s\.?\s*forest\s+service\b"), "forest-service"),
    (re.compile(r"(?i)\bcorps\s+of\s+engineers\b"), "engineers-corps"),
    (re.compile(r"(?i)\b(?:department\s+of\s+the\s+army|u\.?\s*s\.?\s*army)\b"), "army-department"),
    (re.compile(r"(?i)\b(?:department\s+of\s+the\s+navy|u\.?\s*s\.?\s*navy)\b"), "navy-department"),
    (re.compile(r"(?i)\b(?:department\s+of\s+the\s+air\s+force|u\.?\s*s\.?\s*air\s+force)\b"), "air-force-department"),
    # Cabinet Departments
    (re.compile(r"(?i)\b(?:(?<!state\s)dep(?:artmen)?t\.?\s+of\s+defense|defense\s+dep(?:artmen)?t\.?|dod|pentagon|secretary\s+of\s+defense)(?:\b|(?<=\.)(?=\W|$))"), "defense-department"),
    (re.compile(r"(?i)\b(?:(?<!state\s)dep(?:artmen)?t\.?\s+of\s+justice|justice\s+dep(?:artmen)?t\.?|doj|u\.?\s*s\.?\s*attorney|solicitor\s+general)(?:\b|(?<=\.)(?=\W|$))"), "justice-department"),
    (re.compile(r"(?i)\b(?:(?<!state\s)dep(?:artmen)?t\.?\s+of\s+state|state(?!\s+dep(?:artmen)?t\.?\s+of\b)\s+dep(?:artmen)?t\.?|secretary\s+of\s+state|u\.?\s*s\.?\s*ambassador|u\.?\s*s\.?\s*embassy)(?:\b|(?<=\.)(?=\W|$))"), "state-department"),
    (re.compile(r"(?i)\b(?:(?<!state\s)dep(?:artmen)?t\.?\s+of\s+(?:the\s+)?treasury|treasury\s+dep(?:artmen)?t\.?|secretary\s+of\s+(?:the\s+)?treasury)(?:\b|(?<=\.)(?=\W|$))"), "treasury-department"),
    (re.compile(r"(?i)\b(?:(?<!state\s)dep(?:artmen)?t\.?\s+of\s+commerce|commerce\s+dep(?:artmen)?t\.?|secretary\s+of\s+commerce)(?:\b|(?<=\.)(?=\W|$))"), "commerce-department"),
    (re.compile(r"(?i)\b(?:(?<!state\s)dep(?:artmen)?t\.?\s+of\s+agriculture|agriculture\s+dep(?:artmen)?t\.?|usda|secretary\s+of\s+agriculture)(?:\b|(?<=\.)(?=\W|$))"), "agriculture-department"),
    (re.compile(r"(?i)\b(?:(?<!state\s)dep(?:artmen)?t\.?\s+of\s+labor|labor\s+dep(?:artmen)?t\.?|secretary\s+of\s+labor)(?:\b|(?<=\.)(?=\W|$))"), "labor-department"),
    (re.compile(r"(?i)\b(?:(?<!state\s)dep(?:artmen)?t\.?\s+of\s+energy|energy\s+dep(?:artmen)?t\.?|secretary\s+of\s+energy)(?:\b|(?<=\.)(?=\W|$))"), "energy-department"),
    (re.compile(r"(?i)\b(?:(?<!state\s)dep(?:artmen)?t\.?\s+of\s+education|education\s+dep(?:artmen)?t\.?|secretary\s+of\s+education)(?:\b|(?<=\.)(?=\W|$))"), "education-department"),
    (re.compile(r"(?i)\b(?:(?<!state\s)dep(?:artmen)?t\.?\s+of\s+(?:the\s+)?interior|interior\s+dep(?:artmen)?t\.?|secretary\s+of\s+(?:the\s+)?interior)(?:\b|(?<=\.)(?=\W|$))"), "interior-department"),
    (re.compile(r"(?i)\b(?:(?<!state\s)dep(?:artmen)?t\.?\s+of\s+transportation|transportation\s+dep(?:artmen)?t\.?|secretary\s+of\s+transportation)(?:\b|(?<=\.)(?=\W|$))"), "transportation-department"),
    (re.compile(r"(?i)\b(?:(?<!state\s)dep(?:artmen)?t\.?\s+of\s+health\s+(?:and|&)\s+human\s+services|health\s+(?:and|&)\s+human\s+services|hhs)(?:\b|(?<=\.)(?=\W|$))"), "health-and-human-services-department"),
    (re.compile(r"(?i)\b(?:(?<!state\s)dep(?:artmen)?t\.?\s+of\s+homeland\s+security|homeland\s+security\s+dep(?:artmen)?t\.?|dhs)(?:\b|(?<=\.)(?=\W|$))"), "homeland-security-department"),
    (re.compile(r"(?i)\b(?:(?<!state\s)dep(?:artmen)?t\.?\s+of\s+housing\s+(?:and|&)\s+urban\s+development|housing\s+(?:and|&)\s+urban\s+development|hud)(?:\b|(?<=\.)(?=\W|$))"), "housing-and-urban-development-department"),
    (re.compile(r"(?i)\b(?:(?<!state\s)dep(?:artmen)?t\.?\s+of\s+veterans\s+affairs|veterans\s+affairs\s+dep(?:artmen)?t\.?)(?:\b|(?<=\.)(?=\W|$))"), "veterans-affairs-department"),
)

# Standing / select / joint congressional committee resolution -> `house_committee` codes.
_COMMITTEE_RESOLVE_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    # Joint committees
    (re.compile(r"(?i)\b(?:joint\s+committee\s+on\s+taxation|jct)\b"), "jstx00"),
    (re.compile(r"(?i)\bjoint\s+economic\s+committee\b"), "jsec00"),
    (re.compile(r"(?i)\bjoint\s+committee\s+on\s+printing\b"), "jspr00"),
    (re.compile(r"(?i)\bjoint\s+committee\s+on\s+the\s+library\b"), "jslc00"),
    # House committees (unambiguous House-specific names or explicit House chamber)
    (re.compile(r"(?i)\bways\s+(?:and|&)\s+means\b"), "hswm00"),
    (re.compile(r"(?i)\benergy\s+(?:and|&)\s+commerce\b"), "hsif00"),
    (re.compile(r"(?i)\b(?:house\s+financial\s+services|hfsc|committee\s+on\s+financial\s+services)\b"), "hsba00"),
    (re.compile(r"(?i)\b(?:house\s+armed\s+services|hasc)\b"), "hsas00"),
    (re.compile(r"(?i)\b(?:house\s+appropriations)\b"), "hsap00"),
    (re.compile(r"(?i)\b(?:house\s+agriculture)\b"), "hsag00"),
    (re.compile(r"(?i)\b(?:house\s+budget)\b"), "hsbu00"),
    (re.compile(r"(?i)\b(?:house\s+education\s+(?:and|&)\s+(?:the\s+)?(?:workforce|labor))\b"), "hsed00"),
    (re.compile(r"(?i)\b(?:house\s+(?:foreign\s+affairs|international\s+relations)|hfac)\b"), "hsfa00"),
    (re.compile(r"(?i)\b(?:house\s+(?:oversight|government\s+reform))\b"), "hsgo00"),
    (re.compile(r"(?i)\b(?:committee\s+on\s+house\s+administration|house\s+administration\s+comm)\b"), "hsha00"),
    (re.compile(r"(?i)\b(?:house\s+homeland\s+security)\b"), "hshm00"),
    (re.compile(r"(?i)\b(?:house\s+(?:natural\s+)?resources)\b"), "hsii00"),
    (re.compile(r"(?i)\b(?:house\s+judiciary)\b"), "hsju00"),
    (re.compile(r"(?i)\b(?:house\s+(?:transportation\s+(?:and|&)\s+infrastructure|public\s+works))\b"), "hspw00"),
    (re.compile(r"(?i)\b(?:house\s+rules)\b"), "hsru00"),
    (re.compile(r"(?i)\b(?:house\s+small\s+business)\b"), "hssm00"),
    (re.compile(r"(?i)\b(?:house\s+(?:ethics|standards\s+of\s+official\s+conduct))\b"), "hsso00"),
    (re.compile(r"(?i)\b(?:house\s+science)\b"), "hssy00"),
    (re.compile(r"(?i)\b(?:house\s+veterans(?:'|s)?\s+affairs|hvac)\b"), "hsvr00"),
    (re.compile(r"(?i)\b(?:house\s+(?:permanent\s+select\s+)?(?:committee\s+on\s+)?intelligence|hpsci)\b"), "hlig00"),
    # Senate committees
    (re.compile(r"(?i)\b(?:senate\s+finance)\b"), "ssfi00"),
    (re.compile(r"(?i)\b(?:senate\s+appropriations)\b"), "ssap00"),
    (re.compile(r"(?i)\b(?:senate\s+armed\s+services|sasc)\b"), "ssas00"),
    (re.compile(r"(?i)\b(?:senate\s+agriculture)\b"), "ssaf00"),
    (re.compile(r"(?i)\b(?:senate\s+banking)\b"), "ssbk00"),
    (re.compile(r"(?i)\b(?:senate\s+budget)\b"), "ssbu00"),
    (re.compile(r"(?i)\b(?:senate\s+commerce)\b"), "sscm00"),
    (re.compile(r"(?i)\b(?:senate\s+energy\s+(?:and|&)\s+natural\s+resources)\b"), "sseg00"),
    (re.compile(r"(?i)\b(?:senate\s+environment\s+(?:and|&)\s+public\s+works|epw\b)\b"), "ssev00"),
    (re.compile(r"(?i)\b(?:senate\s+foreign\s+relations|sfrc)\b"), "ssfr00"),
    (re.compile(r"(?i)\b(?:senate\s+(?:homeland\s+security|governmental\s+affairs)|hsgac)\b"), "ssga00"),
    (re.compile(r"(?i)\b(?:senate\s+(?:health,?\s+education|help\s+comm|labor\s+(?:and|&)\s+human\s+resources))\b"), "sshr00"),
    (re.compile(r"(?i)\b(?:senate\s+judiciary)\b"), "ssju00"),
    (re.compile(r"(?i)\b(?:senate\s+rules)\b"), "ssra00"),
    (re.compile(r"(?i)\b(?:senate\s+small\s+business)\b"), "sssb00"),
    (re.compile(r"(?i)\b(?:senate\s+veterans(?:'|s)?\s+affairs|svac)\b"), "ssva00"),
    (re.compile(r"(?i)\b(?:senate\s+(?:select\s+)?(?:committee\s+on\s+)?intelligence|ssci)\b"), "slin00"),
    (re.compile(r"(?i)\b(?:senate\s+(?:select\s+)?(?:committee\s+on\s+)?ethics)\b"), "slet00"),
    (re.compile(r"(?i)\b(?:senate\s+)?(?:committee\s+on\s+)?indian\s+affairs\b"), "slia00"),
    (re.compile(r"(?i)\b(?:senate\s+(?:special\s+)?(?:committee\s+on\s+)?aging)\b"), "spag00"),
)

# --- Dataclasses for bundle loading & landing output ----------------------------------------------


@dataclass(slots=True)
class LdaLobbyistsBundle:
    """Loaded, digest-verified ``LDA-LOBBYISTS`` acquisition bundle tables."""

    people: pa.Table
    memberships: pa.Table
    dedupe_corrob: pa.Table
    dedupe_midname: pa.Table
    dedupe_alias: pa.Table
    bioguide_moc: pa.Table
    error_lobbyists: pa.Table
    held_candidates: pa.Table
    former_official_edges: pa.Table
    former_official_mentions: pa.Table
    sources: frozenset[str]
    source_sha_by_table: Mapping[str, str]
    source_name_by_table: Mapping[str, str]
    fetched_at: datetime
    alias_decided_at: datetime | None
    previous_public_person_ids: frozenset[str]
    dedupe_neighbors: Mapping[str, list[tuple[str, str]]]


@dataclass(slots=True)
class LdaLobbyistsLanding:
    """Integrator-ready landing records, ``BulkRows`` tables, and 1-hop ``RedirectPlan``s for Wave 3B."""

    people_landing: PeopleLanding = field(default_factory=empty_people_landing)
    claims_bulk: pa.Table = field(default_factory=lambda: _empty_table(BUNDLE_CLAIMS_SCHEMA))
    existing_attachments: list[dict[str, Any]] = field(default_factory=list)
    redirect_plans: list[RedirectPlan] = field(default_factory=list)
    retired_specs: list[dict[str, Any]] = field(default_factory=list)
    entity_audience_overrides: dict[tuple[str, str], str] = field(default_factory=dict)
    judgements: list[dict[str, Any]] = field(default_factory=list)
    relationships_bulk: pa.Table = field(default_factory=lambda: _empty_table(FORMER_OFFICIAL_EDGES_SCHEMA))
    mentions_bulk: pa.Table = field(default_factory=lambda: _empty_table(FORMER_OFFICIAL_MENTIONS_SCHEMA))
    held_queue: list[dict[str, Any]] = field(default_factory=list)
    held_decided: dict[str, str] = field(default_factory=dict)
    sources: frozenset[str] = field(default_factory=frozenset)
    stats: Counter[str] = field(default_factory=Counter)


# --- Small utilities ------------------------------------------------------------------------------


def _empty_table(schema: pa.Schema) -> pa.Table:
    return pa.table([pa.array([], type=f.type) for f in schema], schema=schema)


def _table_from_rows(rows: Sequence[Mapping[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return _empty_table(schema)
    arrays = [pa.array([row.get(f.name) for row in rows], type=f.type) for f in schema]
    return pa.table(arrays, schema=schema)


def _write_parquet_deterministic(table: pa.Table, path: Path) -> tuple[str, int]:
    """Serialize a PyArrow table atomically with deterministic Parquet settings."""
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="zstd", use_dictionary=True, write_statistics=True)
    body = buf.getvalue()
    atomic_write_bytes(path, body)
    return sha256_bytes(body), len(body)


def _clean_str(value: Any) -> str:
    if value is None:
        return ""
    s = str(value).replace("\u00e2\u20ac\u2039", "")
    s = re.sub(r"[\u200b\ufeff\u00a0]+", " ", s)
    return re.sub(r"\s+", " ", s).strip()


def validate_lda_lobbyist_id(raw: Any) -> tuple[str | None, str | None]:
    """Validate and canonicalize an ``lda_lobbyist`` ID via ``refspec.spicyentities.LdaLobbyistIdKey``."""
    cleaned = _clean_str(raw)
    if not cleaned:
        return None, "blank lobbyist_id"
    try:
        key = LdaLobbyistIdKey.parse(cleaned)
        return key.lobbyist_id, None
    except KeyErrorDiagnostic as exc:
        return None, str(exc)


def _normalize_org_for_corrob(raw: str) -> str:
    s = _clean_str(raw).lower()
    s = re.sub(r"\([^)]*\)", " ", s)
    s = s.replace("&", " and ")
    s = _ORG_CORP_SUFFIX_RE.sub(" ", s)
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    if s in _ORG_PLACEHOLDER_NORM or len(s) < 3:
        return ""
    return s


_ON_BEHALF_RE = re.compile(r"\bon behalf of\b", re.I)


def _concurrent_firm_hold(
    a: Mapping[str, Any],
    b: Mapping[str, Any],
    shared_clients: frozenset[str],
    shared_covs: frozenset[str],
    shared_regs: frozenset[str],
    shared_full_mid: bool,
) -> str | None:
    """Why two same-named lobbyists must stay split, or ``None`` when the guard does not apply.

    Fires only on exactly one shared client with no other corroboration, when both sides are
    multi-client, work overlapping years at competing firms, and neither the client nor the
    surname bridges them (Lauren Page Flynn at Brownstein vs Lauren M. Flynn at K&L Gates).
    """
    if len(shared_clients) != 1 or shared_covs or shared_regs or shared_full_mid:
        return None
    sole_cl = next(iter(shared_clients))
    is_in_house_bridge = sole_cl in a["norm_regs"] or sole_cl in b["norm_regs"]
    surname_tok = a["pn"].last
    surname_in_reg = bool(surname_tok) and any(
        surname_tok in reg.split() for reg in (a["norm_regs"] | b["norm_regs"])
    )
    overlap_years = len(a["active_years"] & b["active_years"])
    both_multi_client = len(a["norm_clients"]) >= 3 and len(b["norm_clients"]) >= 3
    disjoint_fed_bios = (
        bool(a["fed_cov_tokens"])
        and bool(b["fed_cov_tokens"])
        and not (a["fed_cov_tokens"] & b["fed_cov_tokens"])
    )
    if not is_in_house_bridge and not surname_in_reg and both_multi_client and (
        overlap_years >= 3 or (overlap_years >= 2 and disjoint_fed_bios)
    ):
        return (
            f"single shared client {sole_cl!r} across {overlap_years} overlapping years at "
            f"competing multi-client registrants (disjoint_fed_bios={disjoint_fed_bios})"
        )
    return None


def client_tails(raw: str) -> frozenset[str]:
    """The client names behind an intermediary: the innermost ``on behalf of`` tails.

    ``_normalize_org_for_corrob`` keeps an inline ``on behalf of`` inside the normalized name and
    deletes a parenthetical one, so an intermediary filing (``BRIDGE STREET GROUP, LLC ON BEHALF OF
    SAVE OUR STANDARDS``) never corroborates against the direct client (``SAVE OUR STANDARDS``).
    The tail names the same client, so it is an alias of it. Only the innermost tail counts: an
    outer tail of a nested chain (``ISG ON BEHALF OF THE WASHINGTON GROUP ON BEHALF OF REAL ESTATE
    ROUNDTABLE``) still names an intermediary, and counting it would let one client pass as two.
    """
    out: set[str] = set()
    low = _clean_str(raw).lower()
    for match in _ON_BEHALF_RE.finditer(low):
        tail_raw = low[match.end():]
        if _ON_BEHALF_RE.search(tail_raw):
            continue
        tail = _normalize_org_for_corrob(tail_raw)
        if tail:
            out.add(tail)
    return frozenset(out)


def client_names_of(raw: str) -> frozenset[str]:
    """The client names a filing names: its innermost tails, or the whole name when it names none."""
    tails = client_tails(raw)
    if tails:
        return tails
    whole = _normalize_org_for_corrob(raw)
    return frozenset({whole}) if whole else frozenset()


_ORG_ALIAS_SPLIT_RE = re.compile(r"(?i)\b(?:dba|fka|a/k/a|aka)\b")


def org_variants(raw: str) -> frozenset[str]:
    """Normalized spellings of a firm: each ``dba``/``fka``/``aka`` part, not the glued whole.

    ``_normalize_org_for_corrob`` deletes the ``dba`` token in place, gluing a firm's legal and
    trade names into one string that matches neither spelling.
    """
    out: set[str] = set()
    for part in _ORG_ALIAS_SPLIT_RE.split(_clean_str(raw).lower()):
        norm = _normalize_org_for_corrob(part)
        if norm:
            out.add(norm)
    return frozenset(out)


def client_heads(raw: str) -> frozenset[str]:
    """The intermediary firm a client string names, as normalized firm spellings."""
    low = _clean_str(raw).lower()
    match = _ON_BEHALF_RE.search(low)
    if not match:
        return frozenset()
    return org_variants(low[: match.start()])


_FIRM_NOISE = frozenset({
    "llc", "llp", "lp", "inc", "corp", "co", "ltd", "plc", "l", "c", "p", "a",
    "the", "and", "mr", "ms", "mrs",
})


def _firm_tokens(name: str) -> frozenset[str]:
    return frozenset(t for t in name.split() if t not in _FIRM_NOISE)


def firms_match(a: str, b: str) -> bool:
    """The same firm spelled differently: identical token sets once legal-suffix and honorific noise is out.

    ``TRIPACER STRATEGIC CONSULTING L.L.C.`` and ``TRIPACER STRATEGIC CONSULTING LLC`` are one firm;
    ``MR ARTHUR E CAMERON`` and ``ARTHUR E CAMERON`` are one. Containment is deliberately not enough:
    generic two-token LDA firm names (``public affairs``, ``government relations``) are strict
    subsets of dozens of unrelated registrants.
    """
    ta, tb = _firm_tokens(a), _firm_tokens(b)
    if len(ta) < 2 or len(tb) < 2:
        return False
    return ta == tb


_COV_TOKEN_RE = re.compile(r"[a-z]{3,}")


def covered_position_tokens(texts: Iterable[str]) -> frozenset[str]:
    """Canonicalized covered-position word tokens, without the boilerplate every bio carries."""
    out: set[str] = set()
    for text in texts:
        canon = canonicalize_covered_position(text)
        out.update(t for t in _COV_TOKEN_RE.findall(canon) if t not in _GENERIC_FED_BIO_STOPWORDS)
    return frozenset(out)


def is_na_covered_position(raw: str | None) -> bool:
    """Return True if a raw ``covered_position`` string carries no substantive position."""
    cleaned = _clean_str(raw)
    return (not cleaned) or bool(NA_COVERED_POSITION_RE.fullmatch(cleaned))


def canonicalize_covered_position(raw: str | None) -> str:
    """Canonicalize a substantive ``covered_position`` string for exact/clause corroboration."""
    cleaned = _clean_str(raw)
    if not cleaned or NA_COVERED_POSITION_RE.fullmatch(cleaned):
        return ""
    low = re.sub(r"[^a-z0-9\s]+", " ", cleaned.lower())
    low = re.sub(r"\s+", " ", low).strip()
    for pat, rep in _COV_ABBREV_RULES:
        low = pat.sub(rep, low)
    return re.sub(r"\s+", " ", low).strip()


def classify_junk_lobbyist_name(
    first_name: str | None,
    middle_name: str | None,
    last_name: str | None,
    suffix: str | None,
) -> tuple[bool, str | None]:
    """Return ``(is_junk, reason)`` for a Senate LDA lobbyist name.

    Strictly preserves real lobbyists with surname ``BLANK`` (e.g. ``3283 HELEN BLANK``),
    surname ``SEE``, maiden-name parens (``(FORMERLY SALVAGNO)``), and contractor tags.
    """
    fn = _clean_str(first_name)
    mn = _clean_str(middle_name)
    ln = _clean_str(last_name)
    suf = _clean_str(suffix)
    full = " ".join(p for p in (fn, mn, ln, suf) if p)
    fl = " ".join(p for p in (fn, ln) if p)
    fn_low = fn.lower().strip(".")
    ln_low = ln.lower().strip(".")

    if sdp.is_non_person_or_error_name(full) or sdp.is_non_person_or_error_name(fl):
        return True, "spicy_docs_persons non-person or error name"
    if (
        fn_low in PLACEHOLDER_NAME_PARTS
        or ln_low in PLACEHOLDER_NAME_PARTS
        or bool(_NA_PLACEHOLDER_PART_RE.match(fn))
        or bool(_NA_PLACEHOLDER_PART_RE.match(ln))
    ):
        return True, f"placeholder or missing name part (first={fn!r}, last={ln!r})"
    if fn.startswith("*") or ln.startswith("*"):
        return True, f"asterisk note marker in lobbyist name ({full!r})"
    if ERROR_NAME_MARKER_RE.search(full):
        return True, "explicit error or non-lobbyist marker in lobbyist name"
    if (fn_low, ln.lower()) in EXACT_JUNK_FIRST_LAST:
        return True, f"placeholder or firm entry ({full!r})"
    return False, None


def is_self_moc_clause(clause: str, lobbyist_last_norm: str = "") -> bool:
    """Return True iff a single ``covered_position`` clause identifies the lobbyist as a former Member of Congress."""
    cl = _clean_str(clause)
    if not cl or STRICT_STAFFER_CUE_RE.search(cl):
        return False
    if not STRICT_SELF_MOC_RE.match(cl):
        return False
    if _NON_CONG_REP_RE.search(cl):
        return False
    if m := _NAMED_OFFICIAL_AFTER_TITLE_RE.match(cl):
        after_words = [re.sub(r"[^a-z]", "", w.lower()) for w in m.group(1).split()]
        after_words = [w for w in after_words if w]
        if after_words and after_words[0] not in _NON_PERSON_AFTER_MOC_TITLE:
            if not lobbyist_last_norm or (
                lobbyist_last_norm not in "".join(after_words) and lobbyist_last_norm not in after_words
            ):
                return False
    return True


def _extract_self_moc_clauses(substantive_covs: Sequence[str], lobbyist_last_norm: str) -> list[str]:
    hits: list[str] = []
    for raw in substantive_covs:
        for cl in re.split(r"[;\n]+", raw):
            cl_s = _clean_str(cl)
            if cl_s and is_self_moc_clause(cl_s, lobbyist_last_norm):
                hits.append(cl_s)
    return hits


def classify_covered_position_bucket(raw: str, lobbyist_last_norm: str = "") -> str | None:
    """Classify one substantive ``covered_position`` string into the high-precision federal allowlist or None."""
    s = _clean_str(raw)
    if not s or NA_COVERED_POSITION_RE.fullmatch(s):
        return None
    if POINTER_COVERED_RE.search(s):
        return None
    if BARE_PRIVATE_TITLE_RE.match(s):
        return None

    has_wh = bool(WHITE_HOUSE_EOP_RE.search(s))
    has_comm = bool(CONG_COMMITTEE_RE.search(s))
    has_office = bool(CONG_OFFICE_RE.search(s))
    has_exec = bool(EXEC_AGENCY_RE.search(s))
    has_jud = bool(FED_JUDICIARY_RE.search(s))
    is_moc = any(is_self_moc_clause(cl, lobbyist_last_norm) for cl in re.split(r"[;\n]+", s) if _clean_str(cl))

    if STATE_LOCAL_ONLY_RE.search(s) and not (has_wh or has_comm or has_office or has_exec or has_jud or is_moc):
        return None
    if PARTY_CAMPAIGN_ONLY_RE.search(s) and not (has_wh or has_comm or has_office or has_exec or has_jud or is_moc):
        return None

    if is_moc:
        return "former_moc"
    if has_wh:
        return "white_house_eop"
    if has_comm:
        return "congressional_committee"
    if has_office:
        return "congressional_office"
    if has_exec:
        return "executive_agency"
    if has_jud:
        return "federal_judiciary"
    return None


def _mention_id(normalized_text: str) -> str:
    return f"{MENTION_FAMILY_COVERED_OFFICE}:{sha256(normalized_text.encode('utf-8')).hexdigest()[:16]}"


def resolve_covered_position_target(
    raw: str,
    bucket: str,
    *,
    valid_agencies: frozenset[str],
    valid_committees: frozenset[str],
    valid_congressional_institutions: frozenset[str] = frozenset(),
) -> tuple[str, str, str | None]:
    """Resolve a federal ``covered_position`` to ``(object_system, object_identifier, mention_text_or_None)``.

    Prefers verified ``house_committee`` / ``federal_agencies`` / ``congressional_institution``
    identifiers when unambiguous, falling back cleanly to deterministic ``org_mention``
    (``lda-covered-office:<sha16>``).
    """
    s = _clean_str(raw)

    def _mention(label: str) -> tuple[str, str, str]:
        norm = normalize_name(label)
        if not norm:
            norm = normalize_name(bucket.replace("_", " "))
        return "org_mention", _mention_id(norm), label

    if bucket == "former_moc":
        has_senate = bool(re.search(r"(?i)\b(?:senate\b|senator\b|sen(?:\.|\b))", s))
        has_house = bool(
            re.search(r"(?i)\b(?:house\b|rep(?:\.|resentative\b|\b)|congress(?:man|woman|person)\b|cong(?:\.|\b)|delegate\b)", s)
        )
        if has_house and not has_senate:
            if "u-s-house-of-representatives" in valid_agencies:
                return "federal_agencies", "u-s-house-of-representatives", None
            if "us-house-of-representatives" in valid_congressional_institutions:
                return "congressional_institution", "us-house-of-representatives", None
        if has_senate and not has_house:
            if "us-senate" in valid_congressional_institutions:
                return "congressional_institution", "us-senate", None
            return _mention("United States Senate")
        if "us-congress" in valid_congressional_institutions:
            return "congressional_institution", "us-congress", None
        return _mention("United States Congress")

    if bucket == "congressional_committee":
        for pat, code in _COMMITTEE_RESOLVE_RULES:
            if pat.search(s) and code in valid_committees:
                return "house_committee", code, None
        # Fall back to canonical chamber-level committee mention rather than noisy personal title.
        if re.search(r"(?i)\bsenate\b", s):
            return _mention("United States Senate Committee")
        if re.search(r"(?i)\bhouse\b", s):
            return _mention("United States House Committee")
        return _mention("United States Congressional Committee")

    # Check verified federal_agencies rules (covers White House/EOP, CBO/GAO/LOC/AOC/GPO, Executive Agencies, AOUSC).
    for pat, slug in _AGENCY_RESOLVE_RULES:
        if pat.search(s) and slug in valid_agencies:
            return "federal_agencies", slug, None

    if bucket == "white_house_eop":
        if "the-white-house-office" in valid_agencies and re.search(r"(?i)\bwhite\s+house\b", s):
            return "federal_agencies", "the-white-house-office", None
        if "executive-office-of-the-president" in valid_agencies:
            return "federal_agencies", "executive-office-of-the-president", None
        return _mention("Executive Office of the President")

    if bucket == "congressional_office":
        has_senate = bool(re.search(r"(?i)(?<!state\s)\b(?:senate\b|senator\b|sen(?:\.|\b)|sdpc\b)", s))
        has_house = bool(
            re.search(
                r"(?i)(?<!state\s)\b(?:house\b|rep(?:\.|resentative\b|\b)|congress(?:man|woman|person)\b|cong(?:\.|\b)|speaker\b)",
                s,
            )
        )
        if has_house and not has_senate:
            if "u-s-house-of-representatives" in valid_agencies:
                return "federal_agencies", "u-s-house-of-representatives", None
            if "us-house-of-representatives" in valid_congressional_institutions:
                return "congressional_institution", "us-house-of-representatives", None
        if has_senate and not has_house:
            if "us-senate" in valid_congressional_institutions:
                return "congressional_institution", "us-senate", None
            return _mention("United States Senate")
        if "us-congress" in valid_congressional_institutions:
            return "congressional_institution", "us-congress", None
        return _mention("United States Congress")

    if bucket == "federal_judiciary":
        if re.search(r"(?i)\bsupreme\s+court\b", s):
            return _mention("Supreme Court of the United States")
        return _mention("United States Federal Judiciary")

    # Executive agency fallback when sub-unit/schedule-C string didn't match a specific agency slug.
    return _mention("United States Executive Branch")


def _render_canonical_name(
    first_name: str | None,
    middle_name: str | None,
    last_name: str | None,
    suffix: str | None,
) -> str:
    """Render a clean human-readable canonical name from LDA structured fields."""
    raw = " ".join(p for p in (_clean_str(first_name), _clean_str(middle_name), _clean_str(last_name), _clean_str(suffix)) if p)
    return raw


def _choose_cluster_canonical_name(members: Sequence[Mapping[str, Any]]) -> tuple[str, list[str]]:
    """Pick the most informative canonical name across a cluster and return distinct aliases."""
    def _score(rec: Mapping[str, Any]) -> tuple[int, int, int, int, int]:
        has_mid = 1 if rec["full_mid"] else 0
        has_any_mid = 1 if rec["mn_raw"] else 0
        has_annotation = 1 if _CONTRACTOR_PAREN_RE.search(rec["full"]) else 0
        return (has_annotation, -has_mid, -has_any_mid, -int(rec["row_count"]), int(rec["lid"]))

    best = min(members, key=_score)
    canonical = best["full"]
    aliases = sorted({rec["full"] for rec in members if rec["full"] and rec["full"] != canonical})
    return canonical, aliases


# --- Upstream acquisition (download & SHA-256 verification) ---------------------------------------


def fetch_pinned_parquets(
    raw_dir: Path,
    *,
    force: bool = False,
    pins: Sequence[UpstreamPin] = PINNED_UPSTREAM_FILES,
    timeout: int = 300,
) -> list[dict[str, Any]]:
    """Download and digest-verify the pinned Senate LDA Parquet files into ``raw_dir``."""
    raw_dir = raw_dir.expanduser().resolve()
    raw_dir.mkdir(parents=True, exist_ok=True)
    receipts: list[dict[str, Any]] = []
    for pin in pins:
        target = raw_dir / pin.filename
        cache_hit = False
        if not force and target.is_file() and target.stat().st_size == pin.byte_size:
            if sha256_file(target) == pin.sha256:
                cache_hit = True
        if not cache_hit:
            status, _headers, body = http_get_bytes(pin.url, timeout=timeout, user_agent=USER_AGENT)
            if status != 200:
                raise RuntimeError(f"GET {pin.url} returned HTTP {status}")
            actual_sha = sha256_bytes(body)
            if len(body) != pin.byte_size or actual_sha != pin.sha256:
                raise ValueError(
                    f"Digest/size mismatch for {pin.filename}: got ({actual_sha}, {len(body)} B), "
                    f"expected ({pin.sha256}, {pin.byte_size} B)"
                )
            atomic_write_bytes(target, body)
        receipts.append({
            "path": f"raw/{pin.filename}",
            "family": pin.family,
            "url": pin.url,
            "sha256": pin.sha256,
            "bytes": pin.byte_size,
            "cache_hit": cache_hit,
            "fetched_at": utc_now_iso(),
            "user_agent": USER_AGENT,
        })
    return receipts


# --- Spine reference loaders (zero hardcoded paths) -----------------------------------------------


def load_spine_reference_from_dir(
    spine_linked_dir: Path,
) -> tuple[list[dict[str, Any]], frozenset[str], frozenset[str], frozenset[tuple[tuple[str, str], tuple[str, str]]]]:
    """Load active ``bioguide`` people (with labels), ``federal_agencies`` slugs, ``house_committee``
    codes, and active negative person judgements from a compiled catalog ``tables/linked`` directory.
    """
    spine_linked_dir = spine_linked_dir.expanduser().resolve()
    people_pq = spine_linked_dir / "people.parquet"
    orgs_pq = spine_linked_dir / "organizations.parquet"
    ids_pq = spine_linked_dir / "entity-identifiers.parquet"
    labels_pq = spine_linked_dir / "entity-labels.parquet"
    judg_pq = spine_linked_dir / "entity-judgements.parquet"

    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '2GB'")
        bio_rows = con.execute(
            f"""
SELECT
  i.source_identifier AS bioguide_id,
  p.person_id,
  p.canonical_name,
  p.birth_year,
  p.audience,
  list(DISTINCT l.label) AS labels
FROM read_parquet('{ids_pq.as_posix()}') AS i
JOIN read_parquet('{people_pq.as_posix()}') AS p USING (person_id)
LEFT JOIN read_parquet('{labels_pq.as_posix()}') AS l
  ON l.entity_id = p.person_id AND l.entity_kind = 'person'
WHERE i.source_system = 'bioguide' AND i.valid_through IS NULL AND p.status IN ('active', 'inactive')
GROUP BY 1, 2, 3, 4, 5
ORDER BY 1
"""
        ).fetchall()
        bioguide_people = [
            {
                "bioguide_id": r[0],
                "person_id": r[1],
                "canonical_name": r[2],
                "birth_year": r[3],
                "audience": r[4],
                "labels": [x for x in (r[5] or ()) if x],
            }
            for r in bio_rows
        ]
        agencies = frozenset(
            r[0]
            for r in con.execute(
                f"""
SELECT DISTINCT i.source_identifier
FROM read_parquet('{ids_pq.as_posix()}') AS i
JOIN read_parquet('{orgs_pq.as_posix()}') AS o USING (org_id)
WHERE i.source_system = 'federal_agencies' AND o.status IN ('active', 'inactive')
"""
            ).fetchall()
        )
        committees = frozenset(
            r[0]
            for r in con.execute(
                f"""
SELECT DISTINCT i.source_identifier
FROM read_parquet('{ids_pq.as_posix()}') AS i
JOIN read_parquet('{orgs_pq.as_posix()}') AS o USING (org_id)
WHERE i.source_system = 'house_committee' AND o.status IN ('active', 'inactive')
"""
            ).fetchall()
        )
        negatives: set[tuple[tuple[str, str], tuple[str, str]]] = set()
        if judg_pq.is_file():
            for a_sys, a_id, b_sys, b_id in con.execute(
                f"""
SELECT left_source_system, left_source_identifier, right_source_system, right_source_identifier
FROM read_parquet('{judg_pq.as_posix()}')
WHERE entity_kind = 'person' AND judgement = 'negative' AND retracted_at IS NULL
"""
            ).fetchall():
                negatives.add(((a_sys, a_id), (b_sys, b_id)))
        return bioguide_people, agencies, committees, frozenset(negatives)
    finally:
        con.close()


# --- Core deterministic bundle builder ------------------------------------------------------------


def _year_range_str(min_y: int | None, max_y: int | None) -> str:
    if min_y is None and max_y is None:
        return "unknown"
    if min_y == max_y:
        return str(min_y)
    return f"{min_y or '?'}..{max_y or '?'}"


def _build_bioguide_index(
    bioguide_people: Sequence[Mapping[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    by_last: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in sorted(bioguide_people, key=lambda r: str(r["bioguide_id"])):
        bio_id = _clean_str(row.get("bioguide_id"))
        cname = _clean_str(row.get("canonical_name"))
        if not bio_id or not cname:
            continue
        labels = [cname, *(_clean_str(x) for x in (row.get("labels") or ()) if _clean_str(x))]
        norms = [sdp.normalize_person_name(nm) for nm in dict.fromkeys(labels)]
        entry = {
            "bioguide_id": bio_id,
            "canonical_name": cname,
            "birth_year": int(row["birth_year"]) if row.get("birth_year") is not None else None,
            "norms": norms,
        }
        for last in sorted({n.last for n in norms if n.last}):
            by_last[last].append(entry)
    return by_last


def _match_bioguide_candidates(
    rec: Mapping[str, Any],
    bio_by_last: Mapping[str, Sequence[Mapping[str, Any]]],
) -> list[tuple[Mapping[str, Any], str]]:
    """Return all compatible ``(bioguide_entry, matched_bio_suffix)`` candidates for a self-MoC LDA record."""
    pn = rec["pn"]
    if not pn.last or not pn.effective_given:
        return []
    alt_givens = {pn.effective_given}
    nick = _clean_str(rec.get("nick"))
    if nick:
        nk = re.sub(r"[^a-z]+", "", nick.lower())
        if len(nk) >= 2:
            alt_givens.add(nk)
    for pm in re.findall(r"\([^)]+\)", rec["full_clean"]):
        pt = re.sub(r"[^a-z]+", "", pm.lower())
        if len(pt) >= 2 and pt not in ("contractor", "formerly"):
            alt_givens.add(pt)

    min_y = rec.get("min_y")
    max_y = rec.get("max_y")
    matches: list[tuple[Mapping[str, Any], str]] = []
    seen: set[str] = set()
    for bio in bio_by_last.get(pn.last, ()):
        bio_id = bio["bioguide_id"]
        if bio_id in seen:
            continue
        by = bio["birth_year"]
        if by is not None and min_y is not None and max_y is not None:
            if (max_y - by) < 25 or (min_y - by) > 100:
                continue
        for bn in bio["norms"]:
            if bn.last != pn.last:
                continue
            if sdp.suffixes_conflict(rec["suf_clean"] or None, bn.suffix or None):
                continue
            if sdp.middle_names_conflict(rec["mn_raw"] or None, bn.middle or None, allow_nicknames=True):
                continue
            given_ok = any(
                sdp.given_names_compatible(g, bn.effective_given, allow_nicknames=True, allow_initial=False)
                for g in alt_givens
                if len(g) >= 2
            )
            mid_as_given_ok = (
                (len(pn.effective_given) >= 2 and bool(bn.middle) and pn.effective_given in bn.middle.split())
                or (len(bn.effective_given) >= 2 and bool(rec["mn_raw"]) and bn.effective_given in rec["mn_raw"].split())
            )
            if given_ok or mid_as_given_ok:
                seen.add(bio_id)
                matches.append((bio, bn.suffix or ""))
                break
    return matches


def _firm_chain(direct: Mapping[str, Any], indirect: Mapping[str, Any]) -> set[str]:
    """Match the intermediary to a registrant on a filing for that same client."""
    return {
        f"{reg} ~ {head}"
        for name, head in indirect["client_head_pairs"]
        for client, registrant in direct["engagements"]
        if name in client_names_of(client)
        for reg in org_variants(registrant)
        if firms_match(reg, head)
    }


def build_lda_lobbyists_bundle(
    raw_dir: Path,
    output_dir: Path,
    *,
    bioguide_people: Sequence[Mapping[str, Any]] = (),
    valid_agencies: Iterable[str] = (),
    valid_committees: Iterable[str] = (),
    valid_congressional_institutions: Iterable[str] = (),
    known_negatives: Iterable[tuple[tuple[str, str], tuple[str, str]]] = (),
    receipts_path: Path | None = None,
    raw_receipts: Sequence[Mapping[str, Any]] | None = None,
    verify_pins: bool = True,
    max_cov_df_for_corrob: int = 20,
    max_midname_gap_years: int = 15,
    max_midname_span_years: int = 45,
) -> dict[str, Any]:
    """Build all deterministic ``LDA-LOBBYISTS`` output Parquets and ``RECEIPTS.json`` from raw inputs."""
    raw_dir = raw_dir.expanduser().resolve()
    output_dir = output_dir.expanduser().resolve()
    output_dir.mkdir(parents=True, exist_ok=True)

    lob_path = raw_dir / "lobbying_activity_lobbyists.parquet"
    fil_path = raw_dir / "lobbying_filings.parquet"
    for p in (lob_path, fil_path):
        if not p.is_file():
            raise FileNotFoundError(f"Required raw LDA Parquet missing: {p}")

    lob_sha = sha256_file(lob_path)
    fil_sha = sha256_file(fil_path)
    if verify_pins:
        for pin, actual_sha, path in (
            (PINNED_UPSTREAM_FILES[0], lob_sha, lob_path),
            (PINNED_UPSTREAM_FILES[1], fil_sha, fil_path),
        ):
            actual_bytes = path.stat().st_size
            if actual_sha != pin.sha256 or actual_bytes != pin.byte_size:
                raise ValueError(
                    f"Upstream pin mismatch for {pin.filename}: got ({actual_sha}, {actual_bytes} B), "
                    f"expected ({pin.sha256}, {pin.byte_size} B)"
                )

    # Both passes must see the same negative decisions, including generator inputs.
    negatives = frozenset(known_negatives)

    # Stage 1: Aggregate all per-lobbyist_id records in DuckDB (fast, columnar, low-memory).
    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '4GB'")
        profiles_rows = con.execute(
            f"""
WITH joined AS (
  SELECT
    TRIM(CAST(l.lobbyist_id AS VARCHAR)) AS lid,
    NULLIF(TRIM(CAST(l.first_name AS VARCHAR)), '') AS first_name,
    NULLIF(TRIM(CAST(l.middle_name AS VARCHAR)), '') AS middle_name,
    NULLIF(TRIM(CAST(l.last_name AS VARCHAR)), '') AS last_name,
    NULLIF(TRIM(CAST(l.suffix AS VARCHAR)), '') AS suffix,
    NULLIF(TRIM(CAST(l.nickname AS VARCHAR)), '') AS nickname,
    NULLIF(TRIM(CAST(l.covered_position AS VARCHAR)), '') AS covered_position,
    CAST(f.filing_year AS BIGINT) AS filing_year,
    CAST(TRY_CAST(f.dt_posted AS TIMESTAMPTZ) AS DATE) AS posted_date,
    NULLIF(TRIM(CAST(f.registrant_name AS VARCHAR)), '') AS registrant_name,
    NULLIF(TRIM(CAST(f.client_name AS VARCHAR)), '') AS client_name
  FROM read_parquet('{lob_path.as_posix()}') AS l
  LEFT JOIN read_parquet('{fil_path.as_posix()}') AS f USING (filing_uuid)
)
SELECT
  lid,
  MIN(first_name) AS first_name,
  MIN(middle_name) AS middle_name,
  MIN(last_name) AS last_name,
  MIN(suffix) AS suffix,
  MIN(nickname) AS nickname,
  COUNT(*) AS filing_count,
  MIN(filing_year) AS min_year,
  MAX(filing_year) AS max_year,
  MIN(posted_date) AS first_posted,
  MAX(posted_date) AS last_posted,
  list(DISTINCT filing_year) FILTER (WHERE filing_year IS NOT NULL) AS active_years,
  list(DISTINCT registrant_name) FILTER (WHERE registrant_name IS NOT NULL) AS reg_names,
  list(DISTINCT (client_name, registrant_name)) FILTER (WHERE client_name IS NOT NULL) AS engagements
FROM joined
GROUP BY lid
ORDER BY TRY_CAST(lid AS BIGINT) NULLS LAST, lid
"""
        ).fetchall()

        cov_counts_rows = con.execute(
            f"""
SELECT
  TRIM(CAST(l.lobbyist_id AS VARCHAR)) AS lid,
  TRIM(CAST(l.covered_position AS VARCHAR)) AS covered_position,
  COUNT(*) AS obs_count,
  MIN(CAST(TRY_CAST(f.dt_posted AS TIMESTAMPTZ) AS DATE)) AS first_obs,
  MAX(CAST(TRY_CAST(f.dt_posted AS TIMESTAMPTZ) AS DATE)) AS last_obs,
  MIN(CAST(f.filing_year AS BIGINT)) AS min_y,
  MAX(CAST(f.filing_year AS BIGINT)) AS max_y
FROM read_parquet('{lob_path.as_posix()}') AS l
LEFT JOIN read_parquet('{fil_path.as_posix()}') AS f USING (filing_uuid)
WHERE l.covered_position IS NOT NULL AND TRIM(CAST(l.covered_position AS VARCHAR)) <> ''
GROUP BY 1, 2
"""
        ).fetchall()
    finally:
        con.close()

    # Pre-filter N/A / None / Not applicable / - / blank BEFORE aggregating covered_position per lobbyist_id!
    cov_by_lid: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for lid_raw, cov_raw, obs_n, first_obs, last_obs, cov_min_y, cov_max_y in cov_counts_rows:
        cleaned_cov = _clean_str(cov_raw)
        if is_na_covered_position(cleaned_cov):
            continue
        cov_by_lid[lid_raw].append({
            "raw": cleaned_cov,
            "obs_count": int(obs_n),
            "first_obs": first_obs,
            "last_obs": last_obs,
            "min_y": int(cov_min_y) if cov_min_y is not None else None,
            "max_y": int(cov_max_y) if cov_max_y is not None else None,
        })

    # Validate grammar and separate clean lobbyists vs junk/error entries.
    clean: dict[str, dict[str, Any]] = {}
    error_rows: list[dict[str, Any]] = []
    invalid_id_count = 0

    for (
        lid_raw, fn, mn, ln, suf, nick, filing_count, min_y, max_y,
        first_posted, last_posted, active_years_raw, reg_names, engagements,
    ) in profiles_rows:
        lid, id_err = validate_lda_lobbyist_id(lid_raw)
        full_raw = _render_canonical_name(fn, mn, ln, suf)
        if lid is None:
            invalid_id_count += 1
            error_rows.append({
                "entity_kind": "person",
                "category": CATEGORY_ERROR_NAME,
                "ruling": RULING_ERROR_NAME,
                "reason": f"invalid lda_lobbyist grammar: {id_err}",
                "left_source_system": "lda_lobbyist",
                "left_source_identifier": _clean_str(lid_raw) or "<null>",
                "raw_name": full_raw or "<blank>",
                "first_name": fn,
                "middle_name": mn,
                "last_name": ln,
                "suffix": suf,
                "filing_count": int(filing_count),
                "method_version": METHOD_LOBBYIST_LANDING,
                "locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{lob_sha}#{lid_raw or '<null>'}",
                "detail": f"grammar validation failed: {id_err}",
            })
            continue

        is_junk, junk_reason = classify_junk_lobbyist_name(fn, mn, ln, suf)
        if is_junk:
            error_rows.append({
                "entity_kind": "person",
                "category": CATEGORY_ERROR_NAME,
                "ruling": RULING_ERROR_NAME,
                "reason": junk_reason or "junk/error lobbyist name",
                "left_source_system": "lda_lobbyist",
                "left_source_identifier": lid,
                "raw_name": full_raw or "<blank>",
                "first_name": fn,
                "middle_name": mn,
                "last_name": ln,
                "suffix": suf,
                "filing_count": int(filing_count),
                "method_version": METHOD_LOBBYIST_LANDING,
                "locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{lob_sha}#{lid}",
                "detail": f"excluded junk/error lobbyist name: {full_raw!r} ({junk_reason})",
            })
            continue

        full_clean = _clean_str(_CONTRACTOR_PAREN_RE.sub(" ", full_raw))
        pn = sdp.normalize_person_name(full_clean)
        mn_raw = re.sub(r"[^a-z\s]+", " ", _clean_str(mn).lower()).strip()
        if not mn_raw and pn.middle:
            mn_raw = pn.middle
        mn_toks = [t for t in mn_raw.split() if t and t not in _BAD_MIDDLE_TOKENS]
        full_mid = mn_toks[0] if (mn_toks and len(mn_toks[0]) >= 2) else ""

        suf_clean = _clean_str(suf).lower().strip(".")
        if not suf_clean and pn.suffix:
            suf_clean = pn.suffix

        client_names = {client for client, _ in engagements or ()}
        norm_clients = frozenset(c for c in map(_normalize_org_for_corrob, client_names) if c)
        norm_regs = frozenset(r for r in (_normalize_org_for_corrob(x) for x in (reg_names or ())) if r)
        client_name_set: set[str] = set()
        client_head_pairs: set[tuple[str, str]] = set()
        for x in client_names:
            names_here = client_names_of(x)
            client_name_set |= names_here
            heads_here = client_heads(x)
            for name_here in names_here:
                for head_here in heads_here:
                    client_head_pairs.add((name_here, head_here))
        cov_entries = sorted(cov_by_lid.get(lid, ()), key=lambda c: (-c["obs_count"], c["raw"]))
        substantive_covs = [c["raw"] for c in cov_entries]
        canon_covs: set[str] = set()
        for raw_c in substantive_covs:
            cc = canonicalize_covered_position(raw_c)
            if cc:
                canon_covs.add(cc)
                for cl in re.split(r"[;\n]+", raw_c):
                    cc2 = canonicalize_covered_position(cl)
                    if cc2 and len(cc2.split()) >= 2:
                        canon_covs.add(cc2)

        clean[lid] = {
            "lid": lid,
            "fn": fn,
            "mn": mn,
            "ln": ln,
            "suf": suf,
            "nick": nick,
            "full": full_raw,
            "full_clean": full_clean,
            "pn": pn,
            "mn_raw": mn_raw,
            "full_mid": full_mid,
            "suf_clean": suf_clean,
            "row_count": int(filing_count),
            "min_y": int(min_y) if min_y is not None else None,
            "max_y": int(max_y) if max_y is not None else None,
            "active_years": frozenset(int(y) for y in (active_years_raw or ()) if y is not None),
            "first_posted": first_posted,
            "last_posted": last_posted,
            "reg_names_raw": sorted({x for x in (reg_names or ()) if x}),
            "norm_clients": norm_clients,
            "norm_regs": norm_regs,
            "client_names": frozenset(client_name_set),
            "client_head_pairs": frozenset(client_head_pairs),
            "engagements": engagements or (),
            "cov_tokens": covered_position_tokens(substantive_covs),
            "cov_entries": cov_entries,
            "substantive_covs": substantive_covs,
            "canon_covs": frozenset(canon_covs),
            "fed_cov_tokens": frozenset(
                tok
                for raw_c in substantive_covs
                if classify_covered_position_bucket(raw_c, pn.last) is not None
                for tok in re.findall(r"[a-z]{3,}", raw_c.lower())
                if tok not in _GENERIC_FED_BIO_STOPWORDS
            ),
        }

    # Stage 2: Corpus-frequency gating on covered_position & per-registrant-aware anti-chaining dedupe.
    cov_name_df: dict[str, set[tuple[str, str]]] = defaultdict(set)
    cov_token_df: dict[str, set[tuple[str, str]]] = defaultdict(set)
    for rec in clean.values():
        fl_key = (rec["pn"].effective_given, rec["pn"].last)
        for cc in rec["canon_covs"]:
            cov_name_df[cc].add(fl_key)
        for token in rec["cov_tokens"]:
            cov_token_df[token].add(fl_key)

    for rec in clean.values():
        rec["dist_covs"] = frozenset(
            cc
            for cc in rec["canon_covs"]
            if len(cov_name_df[cc]) <= max_cov_df_for_corrob
            and len(cc) >= 8
            and len(cc.split()) >= 2
            and not _GENERIC_COV_FOR_CORROB_RE.fullmatch(cc)
        )

    by_last: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for rec in sorted(clean.values(), key=lambda r: int(r["lid"])):
        if rec["pn"].last and rec["pn"].effective_given:
            by_last[rec["pn"].last].append(rec)

    scored_pairs: list[ScoredCandidatePair] = []
    pair_meta: dict[tuple[str, str], dict[str, Any]] = {}
    alias_pairs: list[ScoredCandidatePair] = []
    alias_meta: dict[tuple[str, str], dict[str, Any]] = {}
    concurrent_firm_held: list[tuple[str, str, str]] = []
    alias_uncorroborated = 0
    uncorroborated_name_only_pairs = 0
    hard_conflict_pre_count = 0

    for _last, grp in sorted(by_last.items()):
        if len(grp) < 2:
            continue
        n = len(grp)
        for i in range(n):
            a = grp[i]
            a_eg = a["pn"].effective_given
            if len(a_eg) < 2:
                continue
            for j in range(i + 1, n):
                b = grp[j]
                b_eg = b["pn"].effective_given
                if len(b_eg) < 2:
                    continue
                exact_eg = a_eg == b_eg
                if not exact_eg and not sdp.given_names_compatible(a_eg, b_eg, allow_nicknames=True, allow_initial=False):
                    continue

                if sdp.suffixes_conflict(a["suf_clean"] or None, b["suf_clean"] or None) or sdp.middle_names_conflict(
                    a["mn_raw"] or None, b["mn_raw"] or None, allow_nicknames=True
                ):
                    hard_conflict_pre_count += 1
                    continue

                shared_clients = a["norm_clients"] & b["norm_clients"]
                shared_regs = a["norm_regs"] & b["norm_regs"]
                shared_covs = a["dist_covs"] & b["dist_covs"]
                shared_full_mid = (
                    exact_eg
                    and bool(a["full_mid"])
                    and a["full_mid"] == b["full_mid"]
                    and a["suf_clean"] == b["suf_clean"]
                )

                if a["min_y"] is not None and a["max_y"] is not None and b["min_y"] is not None and b["max_y"] is not None:
                    gap = max(0, max(a["min_y"], b["min_y"]) - min(a["max_y"], b["max_y"]))
                    span = max(a["max_y"], b["max_y"]) - min(a["min_y"], b["min_y"])
                else:
                    gap = 0
                    span = 0

                # Concurrent competing-firm single-client guard (prevents merging two different lobbyists
                # with the same name working concurrently at two competing multi-client K Street firms that
                # happen to share 1 client, e.g. Lauren Page Flynn at Brownstein vs Lauren M. Flynn at K&L Gates,
                # or William Smith Jr. at Sextons Creek vs William Smith at Cornerstone).
                hold_reason = _concurrent_firm_hold(a, b, shared_clients, shared_covs, shared_regs, shared_full_mid)
                if hold_reason is not None:
                    u_h, v_h = sorted((a["lid"], b["lid"]))
                    concurrent_firm_held.append((u_h, v_h, hold_reason))
                    continue

                # For nickname pairs (non-exact effective_given), require client or distinctive covered_position.
                if exact_eg:
                    has_corrob_high = bool(shared_clients or shared_covs or shared_regs)
                else:
                    has_corrob_high = bool(shared_clients or shared_covs)

                has_mid_only = (
                    (not has_corrob_high)
                    and shared_full_mid
                    and gap <= max_midname_gap_years
                    and span <= max_midname_span_years
                )

                if not (has_corrob_high or has_mid_only):
                    if exact_eg:
                        uncorroborated_name_only_pairs += 1
                    # Intermediary-client alias corroboration: the pair v1 leaves split shares a client
                    # that one side names through an intermediary (`X ON BEHALF OF Y`). Additive stratum.
                    # One shared client is not enough on its own: the pair also needs a firm chain (one
                    # side's registrant is the intermediary firm the other side's filings name), a
                    # distinctive covered-position overlap, or a second shared client.
                    shared_names = a["client_names"] & b["client_names"]
                    if shared_names:
                        # The firm chain must come from a filing for one of the shared clients: an
                        # intermediary named on an unrelated engagement is a coincidence, not a link.
                        chain = sorted(_firm_chain(a, b) | _firm_chain(b, a))
                        shared_tokens = a["cov_tokens"] & b["cov_tokens"]
                        distinctive = sorted(
                            token
                            for token in shared_tokens
                            if len(cov_token_df[token]) <= max_cov_df_for_corrob
                        )
                        career = distinctive if len(distinctive) >= 2 else []
                        if not (chain or career):
                            # Two shared clients alone must not merge two people whose federal careers
                            # have nothing in common.
                            disjoint_fed_bios = (
                                bool(a["fed_cov_tokens"])
                                and bool(b["fed_cov_tokens"])
                                and not (a["fed_cov_tokens"] & b["fed_cov_tokens"])
                            )
                            if len(shared_names) < 2 or disjoint_fed_bios:
                                alias_uncorroborated += 1
                                continue
                        u_a, v_a = (
                            (a["lid"], b["lid"]) if int(a["lid"]) < int(b["lid"]) else (b["lid"], a["lid"])
                        )
                        w_alias = 13.0 + 3.0 + min(len(shared_names), 3) * 0.5
                        if shared_full_mid:
                            w_alias += 1.5
                        if not exact_eg:
                            w_alias -= 1.0
                        alias_pairs.append(ScoredCandidatePair(
                            left_id=u_a,
                            right_id=v_a,
                            match_weight=w_alias,
                            match_probability=1.0 / (1.0 + 2.0 ** (-w_alias)),
                            left_system="lda_lobbyist",
                            left_source_id=u_a,
                            right_system="lda_lobbyist",
                            right_source_id=v_a,
                            has_corroboration=True,
                        ))
                        alias_meta[(u_a, v_a)] = {
                            "shared_alias_clients": sorted(shared_names)[:5],
                            "firm_chain": chain[:3],
                            "career_overlap": career[:5],
                            "shared_full_mid": a["full_mid"] if shared_full_mid else "",
                            "gap": gap,
                            "span": span,
                        }
                    continue

                if has_corrob_high:
                    w = 13.0
                    if shared_clients:
                        w += 3.0 + min(len(shared_clients), 3) * 0.5
                    if shared_covs:
                        w += 3.0
                    if shared_regs:
                        w += 2.0
                    if shared_full_mid:
                        w += 1.5
                    if not exact_eg:
                        w -= 1.0
                    stratum_kind = "corrob_high"
                else:
                    w = 10.5 + (1.0 if gap == 0 else 0.0)
                    stratum_kind = "mid_only"

                u, v = (a["lid"], b["lid"]) if int(a["lid"]) < int(b["lid"]) else (b["lid"], a["lid"])
                scored_pairs.append(
                    ScoredCandidatePair(
                        left_id=u,
                        right_id=v,
                        match_weight=w,
                        match_probability=1.0 / (1.0 + 2.0 ** (-w)),
                        left_system="lda_lobbyist",
                        left_source_id=u,
                        right_system="lda_lobbyist",
                        right_source_id=v,
                        has_corroboration=True,
                    )
                )
                pair_meta[(u, v)] = {
                    "kind": stratum_kind,
                    "exact_eg": exact_eg,
                    "shared_clients": sorted(shared_clients)[:5],
                    "shared_covs": sorted(shared_covs)[:3],
                    "shared_regs": sorted(shared_regs)[:3],
                    "shared_full_mid": a["full_mid"] if shared_full_mid else "",
                    "gap": gap,
                    "span": span,
                }

    # Project active candidate records and run `matcher.py`'s clean-room anti-chaining graph gate!
    active_ids = sorted({p.left_id for p in scored_pairs} | {p.right_id for p in scored_pairs}, key=int)
    proj_by_id = {
        lid: project_person_record(
            PersonMatchInput(
                record_id=lid,
                system="lda_lobbyist",
                source_id=lid,
                name=clean[lid]["full_clean"],
                active_start_year=clean[lid]["min_y"],
                active_end_year=clean[lid]["max_y"],
            )
        )
        for lid in active_ids
    }
    matcher_cfg = MatcherConfig(
        mode="dedupe_only",
        accept_weight_threshold=7.5,
        review_weight_threshold=2.5,
        high_weight_threshold=12.0,
        bridge_min_margin=2.5,
        max_career_span_years=55,
        max_career_gap_years=35,
        require_corroboration_for_auto_accept=True,
    )
    accepted_pairs, gate_review_queue, gate_cannot_link, _gate_clusters = apply_anti_chaining_gate(
        proj_by_id,
        scored_pairs,
        known_negatives=negatives,
        config=matcher_cfg,
    )

    # Extract deterministic maximum-weight spanning forest (k - 1 directly corroborated edges per cluster).
    uf: dict[str, str] = {}

    def _uf_find(x: str) -> str:
        while uf.get(x, x) != x:
            uf[x] = uf.get(uf[x], uf[x])
            x = uf[x]
        return x

    def _edge_key(m: Any) -> tuple[str, str]:
        return (m.left_id, m.right_id) if int(m.left_id) < int(m.right_id) else (m.right_id, m.left_id)

    sorted_acc = sorted(
        accepted_pairs,
        key=lambda m: (
            0 if pair_meta[_edge_key(m)]["kind"] == "corrob_high" else 1,
            -m.match_weight,
            int(_edge_key(m)[0]),
            int(_edge_key(m)[1]),
        ),
    )

    corrob_rows: list[dict[str, Any]] = []
    midname_rows: list[dict[str, Any]] = []
    for m in sorted_acc:
        u, v = _edge_key(m)
        ru, rv = _uf_find(u), _uf_find(v)
        if ru == rv:
            continue
        uf[max(ru, rv, key=int)] = min(ru, rv, key=int)
        meta = pair_meta[(u, v)]
        a, b = clean[u], clean[v]
        # Canonical lexical pair ordering for `entity_judgements` (same system => lexical identifier order).
        left_id, right_id = sorted((u, v))
        locator = f"spicy-regs:lobbying_activity_lobbyists@sha256:{lob_sha}#{left_id}~{right_id}"
        if meta["kind"] == "corrob_high":
            cues: list[str] = []
            if meta["shared_clients"]:
                cues.append(f"shared_clients={'; '.join(meta['shared_clients'])}")
            if meta["shared_covs"]:
                cues.append(f"shared_covered_positions={'; '.join(meta['shared_covs'])}")
            if meta["shared_regs"]:
                cues.append(f"shared_registrants={'; '.join(meta['shared_regs'])}")
            corrob_rows.append({
                "entity_kind": "person",
                "left_source_system": "lda_lobbyist",
                "left_source_identifier": left_id,
                "right_source_system": "lda_lobbyist",
                "right_source_identifier": right_id,
                "judgement": "positive",
                "evidence_grade": "E5",
                "method_version": METHOD_DEDUPE_CORROB,
                "audit_stratum": "high_unambiguous",
                "match_weight": float(m.match_weight),
                "left_name": clean[left_id]["full"],
                "right_name": clean[right_id]["full"],
                "left_years": _year_range_str(clean[left_id]["min_y"], clean[left_id]["max_y"]),
                "right_years": _year_range_str(clean[right_id]["min_y"], clean[right_id]["max_y"]),
                "shared_clients": " | ".join(meta["shared_clients"]),
                "shared_covered_positions": " | ".join(meta["shared_covs"]),
                "shared_registrants": " | ".join(meta["shared_regs"]),
                "rationale": (
                    f"Per-registrant Senate LDA dedupe ({METHOD_DEDUPE_CORROB}, weight={m.match_weight:.2f}): "
                    f"lda_lobbyist:{left_id} ({clean[left_id]['full']}) ~ lda_lobbyist:{right_id} "
                    f"({clean[right_id]['full']}); {'; '.join(cues)}"
                ),
                "locator": locator,
            })
        else:
            midname_rows.append({
                "entity_kind": "person",
                "left_source_system": "lda_lobbyist",
                "left_source_identifier": left_id,
                "right_source_system": "lda_lobbyist",
                "right_source_identifier": right_id,
                "judgement": "positive",
                "evidence_grade": "E5",
                "method_version": METHOD_DEDUPE_MIDNAME,
                "audit_stratum": "mid_corroborated",
                "match_weight": float(m.match_weight),
                "left_name": clean[left_id]["full"],
                "right_name": clean[right_id]["full"],
                "left_years": _year_range_str(clean[left_id]["min_y"], clean[left_id]["max_y"]),
                "right_years": _year_range_str(clean[right_id]["min_y"], clean[right_id]["max_y"]),
                "shared_middle_name": meta["shared_full_mid"],
                "year_gap": int(meta["gap"]),
                "year_span": int(meta["span"]),
                "left_registrants": " | ".join(clean[left_id]["reg_names_raw"][:3]),
                "right_registrants": " | ".join(clean[right_id]["reg_names_raw"][:3]),
                "rationale": (
                    f"Per-registrant Senate LDA full-middle-name dedupe ({METHOD_DEDUPE_MIDNAME}, "
                    f"weight={m.match_weight:.2f}): lda_lobbyist:{left_id} ({clean[left_id]['full']}) ~ "
                    f"lda_lobbyist:{right_id} ({clean[right_id]['full']}); shared middle={meta['shared_full_mid']!r}, "
                    f"gap={meta['gap']}y, span={meta['span']}y"
                ),
                "locator": locator,
            })

    corrob_rows.sort(key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]))
    midname_rows.sort(key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]))

    # Record anti-chaining cuts and concurrent competing-firm single-client holds in held_candidates.
    held_rows: list[dict[str, Any]] = []
    for left_id, right_id, why in concurrent_firm_held:
        held_rows.append({
            "entity_kind": "person",
            "category": CATEGORY_DEDUPE_CUT,
            "ruling": RULING_DEDUPE_CUT,
            "reason": "CONCURRENT_COMPETING_FIRM: single-client multi-year competing-firm overlap",
            "left_source_system": "lda_lobbyist",
            "left_source_identifier": left_id,
            "right_source_system": "lda_lobbyist",
            "right_source_identifier": right_id,
            "proposed": "positive",
            "evidence_grade": None,
            "method_version": METHOD_DEDUPE_CORROB,
            "locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{lob_sha}#concurrent:{left_id}~{right_id}",
            "detail": (
                f"{clean[left_id]['full']} ({_year_range_str(clean[left_id]['min_y'], clean[left_id]['max_y'])}) "
                f"vs {clean[right_id]['full']} ({_year_range_str(clean[right_id]['min_y'], clean[right_id]['max_y'])}); "
                f"{why}"
            ),
        })
    for item in gate_review_queue:
        left_id, right_id = sorted((item.left_source_id, item.right_source_id))
        held_rows.append({
            "entity_kind": "person",
            "category": CATEGORY_DEDUPE_CUT,
            "ruling": RULING_DEDUPE_CUT,
            "reason": f"{item.status}: {item.reason}",
            "left_source_system": "lda_lobbyist",
            "left_source_identifier": left_id,
            "right_source_system": "lda_lobbyist",
            "right_source_identifier": right_id,
            "proposed": "positive",
            "evidence_grade": None,
            "method_version": METHOD_DEDUPE_CORROB,
            "locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{lob_sha}#cut:{left_id}~{right_id}",
            "detail": (
                f"{clean[left_id]['full']} ({_year_range_str(clean[left_id]['min_y'], clean[left_id]['max_y'])}) "
                f"vs {clean[right_id]['full']} ({_year_range_str(clean[right_id]['min_y'], clean[right_id]['max_y'])}); "
                f"{item.detail}"
            ),
        })
    # Stage 3: Former Members of Congress linking (`bioguide ~ lda_lobbyist`).
    bio_by_last = _build_bioguide_index(bioguide_people)
    raw_moc_1to1: dict[str, tuple[Mapping[str, Any], str, str]] = {}  # lid -> (bio_entry, bio_suf, cov_clause)
    moc_ambiguous_count = 0

    for lid in sorted(clean, key=int):
        rec = clean[lid]
        moc_hits = _extract_self_moc_clauses(rec["substantive_covs"], rec["pn"].last)
        if not moc_hits:
            continue
        cands = _match_bioguide_candidates(rec, bio_by_last)
        if len(cands) == 1:
            bio_entry, bio_suf = cands[0]
            raw_moc_1to1[lid] = (bio_entry, bio_suf, moc_hits[0])
        elif len(cands) > 1:
            moc_ambiguous_count += 1
            cand_desc = ", ".join(
                f"{c[0]['bioguide_id']} ({c[0]['canonical_name']}, b.{c[0]['birth_year']})" for c in cands
            )
            held_rows.append({
                "entity_kind": "person",
                "category": CATEGORY_MOC_AMBIGUOUS,
                "ruling": RULING_MOC_AMBIGUOUS,
                "reason": f"ambiguous former Member of Congress match ({len(cands)} bioguide candidates)",
                "left_source_system": "lda_lobbyist",
                "left_source_identifier": lid,
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "positive",
                "evidence_grade": None,
                "method_version": METHOD_BIOGUIDE_MOC,
                "locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{lob_sha}#moc:{lid}",
                "detail": (
                    f"{rec['full']} ({_year_range_str(rec['min_y'], rec['max_y'])}, cov={moc_hits[0]!r}) "
                    f"matches {len(cands)} bioguides: {cand_desc}"
                ),
            })

    # Guard against father/son suffix conflicts within the same target bioguide (e.g. Trent Lott Sr. vs Jr.).
    lids_by_bio: dict[str, list[str]] = defaultdict(list)
    for lid, (bio_entry, _bsuf, _cov) in raw_moc_1to1.items():
        lids_by_bio[bio_entry["bioguide_id"]].append(lid)

    moc_1to1: dict[str, tuple[Mapping[str, Any], str]] = {}
    for bio_id, lids in sorted(lids_by_bio.items()):
        suffixes_present = {clean[lid]["suf_clean"] for lid in lids if clean[lid]["suf_clean"]}
        has_sr_jr_clash = "sr" in suffixes_present and "jr" in suffixes_present
        for lid in sorted(lids, key=int):
            bio_entry, bio_suf, cov_clause = raw_moc_1to1[lid]
            if has_sr_jr_clash and clean[lid]["suf_clean"] == "jr" and bio_suf != "jr":
                moc_ambiguous_count += 1
                held_rows.append({
                    "entity_kind": "person",
                    "category": CATEGORY_MOC_AMBIGUOUS,
                    "ruling": RULING_MOC_AMBIGUOUS,
                    "reason": "generational suffix conflict (jr vs sr) on target bioguide former MoC",
                    "left_source_system": "bioguide",
                    "left_source_identifier": bio_id,
                    "right_source_system": "lda_lobbyist",
                    "right_source_identifier": lid,
                    "proposed": "positive",
                    "evidence_grade": None,
                    "method_version": METHOD_BIOGUIDE_MOC,
                    "locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{lob_sha}#moc-suffix:{lid}",
                    "detail": (
                        f"lda_lobbyist:{lid} ({clean[lid]['full']}, suf='jr', cov={cov_clause!r}) conflicts "
                        f"with sr lobbyist ID(s) targeting {bio_id} ({bio_entry['canonical_name']})"
                    ),
                })
                continue
            moc_1to1[lid] = (bio_entry, cov_clause)

    bioguide_moc_rows: list[dict[str, Any]] = []
    for lid in sorted(moc_1to1, key=int):
        bio_entry, cov_clause = moc_1to1[lid]
        rec = clean[lid]
        bio_id = bio_entry["bioguide_id"]
        bioguide_moc_rows.append({
            "entity_kind": "person",
            "left_source_system": "bioguide",
            "left_source_identifier": bio_id,
            "right_source_system": "lda_lobbyist",
            "right_source_identifier": lid,
            "judgement": "positive",
            "evidence_grade": "E4",
            "method_version": METHOD_BIOGUIDE_MOC,
            "bioguide_id": bio_id,
            "lda_lobbyist_id": lid,
            "bioguide_name": bio_entry["canonical_name"],
            "lda_name": rec["full"],
            "bioguide_birth_year": bio_entry["birth_year"],
            "min_filing_year": rec["min_y"],
            "max_filing_year": rec["max_y"],
            "covered_position": cov_clause,
            "rationale": (
                f"Former Member of Congress link ({METHOD_BIOGUIDE_MOC}): lda_lobbyist:{lid} "
                f"({rec['full']}, {_year_range_str(rec['min_y'], rec['max_y'])}, covered_position={cov_clause!r}) "
                f"1:1 matched to bioguide:{bio_id} ({bio_entry['canonical_name']}, b.{bio_entry['birth_year']})"
            ),
            "locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{lob_sha}#{lid}",
        })
    bioguide_moc_rows.sort(key=lambda r: (r["bioguide_id"], int(r["lda_lobbyist_id"])))

    # Stage 3b: Intermediary-client alias corroboration (additive stratum).
    # A v1-uncorroborated same-name pair whose two sides name the same client through an intermediary
    # (`X ON BEHALF OF Y` vs `Y`) is scored again here. The v1 gate already accepted its edges, so a
    # new edge may only add clusters: it never cuts a v1 edge, and it never touches a cluster that
    # carries a former-Member-of-Congress link.
    alias_rows: list[dict[str, Any]] = []
    alias_candidates_excluded = 0
    alias_gate_cuts = 0
    # The automatic proposal forest is disposable. Do not reuse a compressed
    # parent pointer after removing a held link, including within mixed groups.
    moc_linked_roots = {_uf_find(lid) for lid in moc_1to1}
    prior_forest = uf.copy()
    if alias_pairs:
        v1_scored_by_key = {_edge_key(p): p for p in scored_pairs}
        v1_edge_keys = {_edge_key(m) for m in accepted_pairs}
        v1_edge_pairs = [v1_scored_by_key[k] for k in sorted(v1_edge_keys) if k in v1_scored_by_key]
        candidates = [
            p
            for p in alias_pairs
            if _uf_find(p.left_id) != _uf_find(p.right_id)
            and _uf_find(p.left_id) not in moc_linked_roots
            and _uf_find(p.right_id) not in moc_linked_roots
        ]
        alias_candidates_excluded = len(alias_pairs) - len(candidates)
        for p in candidates:
            for lid in (p.left_id, p.right_id):
                if lid not in proj_by_id:
                    proj_by_id[lid] = project_person_record(
                        PersonMatchInput(
                            record_id=lid,
                            system="lda_lobbyist",
                            source_id=lid,
                            name=clean[lid]["full_clean"],
                            active_start_year=clean[lid]["min_y"],
                            active_end_year=clean[lid]["max_y"],
                        )
                    )
        alias_keys = {_edge_key(p) for p in candidates}
        alias_accepted: list[Any] = []
        refused: list[tuple[Any, str]] = []
        while candidates:
            acc2, rev2, cannot2, _clusters2 = apply_anti_chaining_gate(
                proj_by_id,
                v1_edge_pairs + candidates,
                known_negatives=negatives,
                config=matcher_cfg,
            )
            lost = v1_edge_keys - {_edge_key(m) for m in acc2}
            if not lost:
                alias_accepted = [m for m in acc2 if _edge_key(m) in alias_keys]
                for item in (*rev2, *cannot2):
                    if _edge_key(item) not in alias_keys:
                        continue
                    alias_gate_cuts += 1
                    left_id, right_id = sorted((item.left_id, item.right_id))
                    held_rows.append({
                        "entity_kind": "person",
                        "category": CATEGORY_DEDUPE_CUT,
                        "ruling": RULING_DEDUPE_CUT,
                        "reason": f"{item.status}: {item.reason}",
                        "left_source_system": "lda_lobbyist",
                        "left_source_identifier": left_id,
                        "right_source_system": "lda_lobbyist",
                        "right_source_identifier": right_id,
                        "proposed": "positive",
                        "evidence_grade": None,
                        "method_version": METHOD_DEDUPE_ALIAS,
                        "locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{lob_sha}#cut:{left_id}~{right_id}",
                        "detail": (
                            f"{clean[left_id]['full']} ({_year_range_str(clean[left_id]['min_y'], clean[left_id]['max_y'])}) "
                            f"vs {clean[right_id]['full']} ({_year_range_str(clean[right_id]['min_y'], clean[right_id]['max_y'])}); "
                            f"{item.detail}"
                        ),
                    })
                break
            # A candidate would cut a v1 edge: drop every candidate in the affected components and retry.
            # Components come from the pre-cut edge set, so a lost edge's endpoints are still connected
            # to the candidates that caused the cut.
            comp_parent: dict[str, str] = {}

            def _comp_find(x: str) -> str:
                while comp_parent.get(x, x) != x:
                    comp_parent[x] = comp_parent.get(comp_parent[x], comp_parent[x])
                    x = comp_parent[x]
                return x

            for m in (*v1_edge_pairs, *candidates):
                ra, rb = _comp_find(m.left_id), _comp_find(m.right_id)
                if ra != rb:
                    comp_parent[rb] = ra
            bad_roots = {_comp_find(node) for ek in lost for node in ek}
            kept = [
                p
                for p in candidates
                if _comp_find(p.left_id) not in bad_roots and _comp_find(p.right_id) not in bad_roots
            ]

            def _why_for(pair: ScoredCandidatePair) -> str:
                root = _comp_find(pair.left_id)
                for ek in sorted(lost):
                    if _comp_find(ek[0]) == root or _comp_find(ek[1]) == root:
                        return (
                            "would cut an accepted "
                            f"{METHOD_DEDUPE_CORROB}/{METHOD_DEDUPE_MIDNAME} edge ({ek[0]}~{ek[1]})"
                        )
                return f"would cut an accepted {METHOD_DEDUPE_CORROB}/{METHOD_DEDUPE_MIDNAME} edge"

            if len(kept) == len(candidates):
                # No candidate could be isolated: refuse the whole remaining set rather than cut a v1 edge.
                refused.extend((p, _why_for(p)) for p in candidates)
                candidates = []
            else:
                refused.extend((p, _why_for(p)) for p in candidates if p not in kept)
                candidates = kept
        for p, why in refused:
            alias_gate_cuts += 1
            left_id, right_id = sorted((p.left_id, p.right_id))
            held_rows.append({
                "entity_kind": "person",
                "category": CATEGORY_DEDUPE_CUT,
                "ruling": RULING_DEDUPE_CUT,
                "reason": f"REFUSED_V1_PROTECTION: {why}",
                "left_source_system": "lda_lobbyist",
                "left_source_identifier": left_id,
                "right_source_system": "lda_lobbyist",
                "right_source_identifier": right_id,
                "proposed": "positive",
                "evidence_grade": None,
                "method_version": METHOD_DEDUPE_ALIAS,
                "locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{lob_sha}#cut:{left_id}~{right_id}",
                "detail": (
                    f"{clean[left_id]['full']} ({_year_range_str(clean[left_id]['min_y'], clean[left_id]['max_y'])}) "
                    f"vs {clean[right_id]['full']} ({_year_range_str(clean[right_id]['min_y'], clean[right_id]['max_y'])}); "
                    f"{why}"
                ),
            })

        for m in sorted(
            alias_accepted, key=lambda m: (-m.match_weight, int(_edge_key(m)[0]), int(_edge_key(m)[1]))
        ):
            u, v = _edge_key(m)
            ru, rv = _uf_find(u), _uf_find(v)
            if ru == rv:
                continue
            uf[max(ru, rv, key=int)] = min(ru, rv, key=int)
            meta = alias_meta[(u, v)]
            left_id, right_id = sorted((u, v))
            cues = [f"shared_clients_via_intermediary={'; '.join(meta['shared_alias_clients'])}"]
            if meta["firm_chain"]:
                cues.append(f"firm_chain={'; '.join(meta['firm_chain'])}")
            if meta["career_overlap"]:
                cues.append(f"covered_position_overlap={'; '.join(meta['career_overlap'])}")
            alias_rows.append({
                "entity_kind": "person",
                "left_source_system": "lda_lobbyist",
                "left_source_identifier": left_id,
                "right_source_system": "lda_lobbyist",
                "right_source_identifier": right_id,
                "judgement": "positive",
                "evidence_grade": "E5",
                "method_version": METHOD_DEDUPE_ALIAS,
                "audit_stratum": "alias_corroborated",
                "match_weight": float(m.match_weight),
                "left_name": clean[left_id]["full"],
                "right_name": clean[right_id]["full"],
                "left_years": _year_range_str(clean[left_id]["min_y"], clean[left_id]["max_y"]),
                "right_years": _year_range_str(clean[right_id]["min_y"], clean[right_id]["max_y"]),
                "shared_clients": " | ".join(meta["shared_alias_clients"]),
                "shared_covered_positions": "",
                "shared_registrants": "",
                "rationale": (
                    f"Intermediary-client alias dedupe ({METHOD_DEDUPE_ALIAS}, weight={m.match_weight:.2f}): "
                    f"lda_lobbyist:{left_id} ({clean[left_id]['full']}) ~ lda_lobbyist:{right_id} "
                    f"({clean[right_id]['full']}); {'; '.join(cues)}"
                ),
                "locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{lob_sha}#{left_id}~{right_id}",
            })
        alias_rows.sort(key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]))

    review_fields: dict[str, Any] = {}
    preferred_anchors: set[str] = set()
    if verify_pins:
        review_raw = (PIN_PATH.parent / "lda-review.json").read_bytes()
        review = read_review(review_raw)
        alias_rows, pending = reviewed_rows(alias_rows, review, clean, lob_sha, fil_sha)
        uf = prior_forest
        for row in alias_rows:
            left, right = row["left_source_identifier"], row["right_source_identifier"]
            ru, rv = _uf_find(left), _uf_find(right)
            if ru == rv or ru in moc_linked_roots or rv in moc_linked_roots:
                raise ValueError(f"Unexpected existing link or member of Congress in {pair_key(row)}")
            uf[max(ru, rv, key=int)] = min(ru, rv, key=int)
        for (ls, left), (rs, right) in negatives:
            if ls == rs == "lda_lobbyist" and _uf_find(left) == _uf_find(right):
                raise ValueError(f"Reviewed links contradict negative {left}~{right}")
        for row in pending:
            left, right = row["left_source_identifier"], row["right_source_identifier"]
            if _uf_find(left) == _uf_find(right):
                raise ValueError(f"Held LDA pair merged transitively: {pair_key(row)}")
            held_rows.append({
                "entity_kind": "person", "category": CATEGORY_DEDUPE_CUT, "ruling": RULING_DEDUPE_CUT,
                "reason": "UNVERIFIED: " + review["held"][pair_key(row)],
                "left_source_system": "lda_lobbyist", "left_source_identifier": left,
                "right_source_system": "lda_lobbyist", "right_source_identifier": right,
                "proposed": "positive", "evidence_grade": None, "method_version": METHOD_DEDUPE_ALIAS,
                "locator": row["locator"], "detail": row["rationale"],
            })
        preferred_anchors = set(review["retain_anchors"])
        review_fields = receipt_fields(review)

    # Form canonical clusters from the spanning forest + propagate unambiguous bioguide links per cluster.
    clusters_by_root: dict[str, list[str]] = defaultdict(list)
    for lid in sorted(clean, key=int):
        clusters_by_root[_uf_find(lid)].append(lid)

    # Also unite distinct intra-LDA clusters that both link 1:1 to the EXACT same bioguide_id!
    # (They share the same bioguide anchor at landing time, without fabricating uncorroborated intra-LDA edges.)
    cluster_bio: dict[str, str | None] = {}
    for root, lids in sorted(clusters_by_root.items(), key=lambda x: int(x[0])):
        bios = sorted({moc_1to1[lid][0]["bioguide_id"] for lid in lids if lid in moc_1to1})
        if len(bios) == 1:
            cluster_bio[root] = bios[0]
        elif len(bios) > 1:
            # Should never happen under anti-chaining; fail-safe: detach MoC links for this cluster.
            cluster_bio[root] = None
            for lid in lids:
                moc_1to1.pop(lid, None)
            bioguide_moc_rows = [r for r in bioguide_moc_rows if r["lda_lobbyist_id"] not in set(lids)]
        else:
            cluster_bio[root] = None

    # Emit canonical people & membership tables.
    people_rows: list[dict[str, Any]] = []
    membership_rows: list[dict[str, Any]] = []
    for root in sorted(clusters_by_root, key=int):
        lids = sorted(clusters_by_root[root], key=int)
        # A reviewed historic employer can have a lower number than the established group.
        preferred = preferred_anchors.intersection(lids)
        if len(preferred) > 1:
            raise ValueError(f"Conflicting retained LDA anchors {sorted(preferred)}")
        anchor_lid = next(iter(preferred), lids[0])
        members = [clean[lid] for lid in lids]
        canonical_name, aliases = _choose_cluster_canonical_name(members)
        min_years = [m["min_y"] for m in members if m["min_y"] is not None]
        max_years = [m["max_y"] for m in members if m["max_y"] is not None]
        total_filings = sum(m["row_count"] for m in members)
        bio_id = cluster_bio[root]

        people_rows.append({
            "anchor_system": "lda_lobbyist",
            "anchor_identifier": anchor_lid,
            "source_identifier_raw": anchor_lid,
            "canonical_name": canonical_name,
            "birth_year": None,
            "primary_role": LOBBYIST_PRIMARY_ROLE,
            "status": "active",
            "audience": PUBLIC_AUDIENCE,
            "audience_ruling": AUDIENCE_RULING,
            "aliases": aliases,
            "bioguide_id": bio_id,
            "cluster_size": len(lids),
            "min_filing_year": min(min_years) if min_years else None,
            "max_filing_year": max(max_years) if max_years else None,
            "filing_count": total_filings,
            "locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{lob_sha}#{anchor_lid}",
        })
        for lid in lids:
            membership_rows.append({
                "anchor_system": "lda_lobbyist",
                "anchor_identifier": anchor_lid,
                "source_system": "lda_lobbyist",
                "source_identifier": lid,
                "is_primary": lid == anchor_lid,
                "valid_from": None,
                "valid_through": None,
                "raw_name": clean[lid]["full"],
                "bioguide_id": bio_id,
                "locator": f"spicy-regs:lobbying_activity_lobbyists@sha256:{lob_sha}#{lid}",
            })

    # Stage 4: High-Precision Revolving-Door `former_official_of` Edges & Mentions.
    agencies_set = frozenset(valid_agencies)
    comms_set = frozenset(valid_committees)
    cong_inst_set = frozenset(valid_congressional_institutions)
    edge_agg: dict[tuple[str, str, str], dict[str, Any]] = {}
    bucket_counts: Counter[str] = Counter()
    excluded_cov_counts: Counter[str] = Counter()
    substantive_ids_total = 0

    for lid in sorted(clean, key=int):
        rec = clean[lid]
        cov_entries = rec["cov_entries"]
        if not cov_entries:
            continue
        substantive_ids_total += 1
        # Classify every substantive covered_position entry for this lobbyist_id.
        classified: list[tuple[int, str, dict[str, Any]]] = []
        excl_reasons_for_id: list[str] = []
        for entry in cov_entries:
            bucket = classify_covered_position_bucket(entry["raw"], rec["pn"].last)
            if bucket is not None:
                classified.append((_FEDERAL_BUCKET_PRIORITY[bucket], bucket, entry))
            else:
                s = entry["raw"]
                if POINTER_COVERED_RE.search(s):
                    excl_reasons_for_id.append("pointer")
                elif BARE_PRIVATE_TITLE_RE.match(s):
                    excl_reasons_for_id.append("bare_private")
                elif STATE_LOCAL_ONLY_RE.search(s):
                    excl_reasons_for_id.append("state_local")
                elif PARTY_CAMPAIGN_ONLY_RE.search(s):
                    excl_reasons_for_id.append("party_campaign")
                else:
                    excl_reasons_for_id.append("ambiguous_unclassified")

        if not classified:
            excluded_cov_counts[excl_reasons_for_id[0] if excl_reasons_for_id else "ambiguous_unclassified"] += 1
            continue

        # Best federal bucket for summary stats (highest priority bucket on this lobbyist_id).
        classified.sort(key=lambda t: (t[0], -t[2]["obs_count"], t[2]["raw"]))
        primary_bucket = classified[0][1]
        bucket_counts[primary_bucket] += 1

        # Emit deduplicated edges per `(lobbyist_id, object_system, object_identifier)`.
        for _prio, bucket, entry in classified:
            obj_sys, obj_id, mention_text = resolve_covered_position_target(
                entry["raw"],
                bucket,
                valid_agencies=agencies_set,
                valid_committees=comms_set,
                valid_congressional_institutions=cong_inst_set,
            )
            ekey = (lid, obj_sys, obj_id)
            obs_n = entry["obs_count"]
            f_obs = entry["first_obs"] or (date(entry["min_y"], 1, 1) if entry["min_y"] else None) or rec["first_posted"] or date(1999, 1, 1)
            l_obs = entry["last_obs"] or (date(entry["max_y"], 12, 31) if entry["max_y"] else None) or rec["last_posted"] or f_obs
            if f_obs > l_obs:
                f_obs, l_obs = l_obs, f_obs
            cur = edge_agg.get(ekey)
            if cur is None:
                edge_agg[ekey] = {
                    "lid": lid,
                    "obj_sys": obj_sys,
                    "obj_id": obj_id,
                    "mention_text": mention_text,
                    "bucket": bucket,
                    "best_prio": _FEDERAL_BUCKET_PRIORITY[bucket],
                    "best_obs": obs_n,
                    "role_detail": entry["raw"],
                    "obs_total": obs_n,
                    "first_obs": f_obs,
                    "last_obs": l_obs,
                }
            else:
                cur["obs_total"] += obs_n
                if f_obs < cur["first_obs"]:
                    cur["first_obs"] = f_obs
                if l_obs > cur["last_obs"]:
                    cur["last_obs"] = l_obs
                if (_FEDERAL_BUCKET_PRIORITY[bucket], -obs_n, entry["raw"]) < (
                    cur["best_prio"], -cur["best_obs"], cur["role_detail"]
                ):
                    cur["best_prio"] = _FEDERAL_BUCKET_PRIORITY[bucket]
                    cur["best_obs"] = obs_n
                    cur["bucket"] = bucket
                    cur["role_detail"] = entry["raw"]

    edge_rows: list[dict[str, Any]] = []
    mention_agg: dict[str, dict[str, Any]] = {}
    target_sys_counts: Counter[str] = Counter()

    for (lid, obj_sys, obj_id), agg in sorted(edge_agg.items(), key=lambda item: (int(item[0][0]), item[0][1], item[0][2])):
        valid_from = agg["first_obs"]
        valid_through = agg["last_obs"]
        rkey = relationship_key("lda_lobbyist", lid, "former_official_of", obj_sys, obj_id)
        rid = relationship_id(rkey, ASSERTER_COVERED_POSITION, valid_from.isoformat())
        locator = f"spicy-regs:lobbying_activity_lobbyists@sha256:{lob_sha}#{lid}"
        assertion_basis = "publisher_stated_name_endpoint" if obj_sys == "org_mention" else "derived"
        edge_rows.append({
            "relationship_id": rid,
            "relationship_key": rkey,
            "relationship_type": "former_official_of",
            "subject_kind": "person",
            "subject_system": "lda_lobbyist",
            "subject_identifier": lid,
            "object_kind": "organization",
            "object_system": obj_sys,
            "object_identifier": obj_id,
            "valid_from": valid_from,
            "valid_through": valid_through,
            "validity_basis": "observed_span",
            "first_observed_on": valid_from,
            "last_observed_on": valid_through,
            "observation_count": int(agg["obs_total"]),
            "role_detail": agg["role_detail"],
            "asserted_by": ASSERTER_COVERED_POSITION,
            "method_version": METHOD_COVERED_POSITION,
            "evidence_locator": locator,
            "assertion_basis": assertion_basis,
            "audience": INTERNAL_AUDIENCE,
            "source_sha256": lob_sha,
            "covered_bucket": agg["bucket"],
        })
        target_sys_counts[obj_sys] += 1
        if obj_sys == "org_mention":
            mtext = agg["mention_text"] or agg["bucket"]
            mnorm = normalize_name(mtext)
            mcur = mention_agg.get(obj_id)
            if mcur is None:
                mention_agg[obj_id] = {
                    "mention_system": "org_mention",
                    "mention_identifier": obj_id,
                    "mention_family": MENTION_FAMILY_COVERED_OFFICE,
                    "mention_text": mtext,
                    "normalized_text": mnorm,
                    "rule_version": NAME_RULE,
                    "edge_count": 1,
                    "locator": locator,
                    "source_sha256": lob_sha,
                }
            else:
                mcur["edge_count"] += 1

    mention_rows = [mention_agg[k] for k in sorted(mention_agg)]
    error_rows.sort(key=lambda r: (r["left_source_identifier"], r["locator"]))
    held_rows.sort(key=lambda r: (r["category"], r["left_source_identifier"], r["locator"]))

    # Serialize all deterministic output Parquet tables.
    tables_by_key: dict[str, pa.Table] = {
        "people": _table_from_rows(people_rows, LDA_PEOPLE_SCHEMA),
        "memberships": _table_from_rows(membership_rows, LDA_MEMBERSHIPS_SCHEMA),
        "dedupe_corrob": _table_from_rows(corrob_rows, LDA_DEDUPE_CORROB_SCHEMA),
        "dedupe_midname": _table_from_rows(midname_rows, LDA_DEDUPE_MIDNAME_SCHEMA),
        "dedupe_alias": _table_from_rows(alias_rows, LDA_DEDUPE_ALIAS_SCHEMA),
        "bioguide_moc": _table_from_rows(bioguide_moc_rows, LDA_BIOGUIDE_MOC_SCHEMA),
        "error_lobbyists": _table_from_rows(error_rows, ERROR_LOBBYISTS_SCHEMA),
        "held_candidates": _table_from_rows(held_rows, HELD_CANDIDATES_SCHEMA),
        "former_official_edges": _table_from_rows(edge_rows, FORMER_OFFICIAL_EDGES_SCHEMA),
        "former_official_mentions": _table_from_rows(mention_rows, FORMER_OFFICIAL_MENTIONS_SCHEMA),
    }

    output_receipts: list[dict[str, Any]] = []
    bundle_root = receipts_path.parent if receipts_path is not None else output_dir.parent
    for key, filename in OUTPUT_FILENAMES.items():
        tbl = tables_by_key[key]
        out_path = output_dir / filename
        digest, nbytes = _write_parquet_deterministic(tbl, out_path)
        output_receipts.append({
            "name": key,
            "path": relative_posix(out_path, bundle_root),
            "sha256": digest,
            "bytes": nbytes,
            "rows": tbl.num_rows,
        })

    if raw_receipts is None:
        raw_receipts = [
            {
                "path": relative_posix(lob_path, bundle_root),
                "family": "lobbying-filings",
                "url": PINNED_UPSTREAM_FILES[0].url,
                "sha256": lob_sha,
                "bytes": lob_path.stat().st_size,
                "user_agent": USER_AGENT,
            },
            {
                "path": relative_posix(fil_path, bundle_root),
                "family": "lobbying-filings",
                "url": PINNED_UPSTREAM_FILES[1].url,
                "sha256": fil_sha,
                "bytes": fil_path.stat().st_size,
                "user_agent": USER_AGENT,
            },
        ]

    counts_summary: dict[str, int] = {
        "raw_distinct_lobbyist_ids": len(profiles_rows),
        "invalid_grammar_ids": invalid_id_count,
        "error_lobbyists_excluded": len(error_rows),
        "clean_lobbyist_ids": len(clean),
        "canonical_clusters": len(people_rows),
        "multi_id_clusters": sum(1 for r in people_rows if r["cluster_size"] > 1),
        "collapsed_secondary_ids": len(clean) - len(people_rows),
        "uncorroborated_name_only_pairs_kept_split": uncorroborated_name_only_pairs,
        "hard_cannot_link_pre_conflicts": hard_conflict_pre_count,
        "anti_chain_gate_cannot_link_rejected": len(gate_cannot_link),
        "anti_chain_gate_review_cuts": len(gate_review_queue),
        "dedupe_corrob_judgements": len(corrob_rows),
        "dedupe_midname_judgements": len(midname_rows),
        "dedupe_alias_judgements": len(alias_rows),
        "dedupe_alias_candidates": len(alias_pairs),
        "dedupe_alias_candidates_excluded": alias_candidates_excluded,
        "dedupe_alias_uncorroborated_kept_split": alias_uncorroborated,
        "dedupe_alias_gate_cuts": alias_gate_cuts,
        "bioguide_moc_links": len(bioguide_moc_rows),
        "bioguide_moc_unique_legislators": len({r["bioguide_id"] for r in bioguide_moc_rows}),
        "bioguide_moc_ambiguous_held": moc_ambiguous_count,
        "held_candidates_total": len(held_rows),
        "substantive_covered_position_ids": substantive_ids_total,
        "former_official_federal_ids": sum(bucket_counts.values()),
        "former_official_edges_total": len(edge_rows),
        "former_official_mentions_total": len(mention_rows),
        **{f"former_official_bucket:{k}": int(v) for k, v in sorted(bucket_counts.items())},
        **{f"former_official_target:{k}": int(v) for k, v in sorted(target_sys_counts.items())},
        **{f"covered_position_excluded:{k}": int(v) for k, v in sorted(excluded_cov_counts.items())},
    }

    manifest_payload: dict[str, Any] = {
        "bundle": BUNDLE_NAME,
        "ticket": TICKET_ID,
        "audience_ruling": AUDIENCE_RULING,
        "generated_at": utc_now_iso(),
        **review_fields,
        "methods": {
            "lobbyist_landing": METHOD_LOBBYIST_LANDING,
            "dedupe_corrob": METHOD_DEDUPE_CORROB,
            "dedupe_midname": METHOD_DEDUPE_MIDNAME,
            "dedupe_alias": METHOD_DEDUPE_ALIAS,
            "bioguide_moc": METHOD_BIOGUIDE_MOC,
            "covered_position": METHOD_COVERED_POSITION,
        },
        "counts": counts_summary,
        "files": list(raw_receipts),
        "outputs": output_receipts,
    }
    if receipts_path is not None:
        atomic_write_json(receipts_path, manifest_payload)
        errs = verify_receipt_digests(bundle_root, [*manifest_payload["files"], *manifest_payload["outputs"]])
        if errs:
            raise ValueError(f"LDA-LOBBYISTS receipt verification failed: {errs}")

    return manifest_payload


# --- Bundle loader (from Pins or bundle directory) ------------------------------------------------


# IDs include creation time. Preserve it only for the exact LDA tables in the
# accepted 2026-12-08 bundle. The receipt generation time dates the build.
_ORIGINAL_DECIDED_AT = datetime(2026, 12, 8, 11, 17, 37, tzinfo=UTC)
_ORIGINAL_DECISION_SHA256 = {
    "dedupe_corrob": "323a22bd51a6e6b71060b00f655805df24a75f32ca1b4b3a11a4d3e0f21053c2",
    "dedupe_midname": "7580baf3b1b3eeb5377daa78f11ce95924d2261160ad139cbf7b3f9dd77eae5d",
    "bioguide_moc": "fe30c48fe238bc7472e182831c18a6f4f73997ca667f3633397d47d0ba90e3a4",
}
# publication.v1.json for the reviewed seed-v42 public export.
_PREVIOUS_PUBLIC_SHA256 = "95b83c1f752d3e9b812b74582dcee1afe829b59515f40c3ab0a68e0918a91517"


def _walk_dedupe(
    neighbors: Mapping[str, list[tuple[str, str]]], roots: Iterable[str],
) -> dict[str, str]:
    """Follow the accepted forest from known members, recording the incoming edge at each step."""
    queue = sorted(set(roots), key=int)
    methods = dict.fromkeys(queue, METHOD_BIOGUIDE_MOC)
    for lid in queue:
        for other, method in neighbors.get(lid, ()):
            if other not in methods:
                methods[other] = method
                queue.append(other)
    return methods


def _checked_dedupe_graph(tables: Mapping[str, pa.Table]) -> dict[str, list[tuple[str, str]]]:
    """Require one connected tree of positive decisions per membership group, including singletons."""
    import pyarrow.compute as pc

    people, memberships = tables["people"], tables["memberships"]
    for systems in (people["anchor_system"], memberships["anchor_system"], memberships["source_system"]):
        if len(systems) and (systems.null_count or not pc.all(pc.equal(systems, "lda_lobbyist")).as_py()):
            raise ValueError("LDA-LOBBYISTS unexpected person or membership system")

    # Check every person and membership column-wise. Materialize only the
    # non-singleton groups, where an actual dedupe decision is required.
    ids, anchors = memberships["source_identifier"], memberships["anchor_identifier"]
    primary = memberships["is_primary"]
    declared = people["anchor_identifier"]
    counts = pc.value_counts(anchors)
    positions = pc.index_in(declared, value_set=counts.field("values"))
    if (pc.count_distinct(ids).as_py() != len(ids)
            or pc.count_distinct(declared).as_py() != len(declared)
            or len(counts) != len(declared) or positions.null_count
            or not people["cluster_size"].equals(pc.take(counts.field("counts"), positions))
            or not primary.equals(pc.equal(ids, anchors))
            or pc.sum(primary, min_count=0).as_py() != len(declared)):
        raise ValueError("LDA-LOBBYISTS membership groups disagree with the people table")
    roots = declared.filter(pc.greater(people["cluster_size"], 1)).to_pylist()
    secondary = memberships.select(["source_identifier", "anchor_identifier"]).filter(pc.invert(primary))
    owners = dict(zip(secondary["source_identifier"].to_pylist(),
                      secondary["anchor_identifier"].to_pylist(), strict=True))
    owners.update((lid, lid) for lid in roots)

    neighbors: dict[str, list[tuple[str, str]]] = defaultdict(list)
    edges = 0
    for key, method in (("dedupe_corrob", METHOD_DEDUPE_CORROB), ("dedupe_midname", METHOD_DEDUPE_MIDNAME),
                        ("dedupe_alias", METHOD_DEDUPE_ALIAS)):
        table = tables[key]
        if not table.num_rows:
            continue
        for column, expected in (("entity_kind", "person"), ("judgement", "positive"), ("method_version", method),
                                 ("left_source_system", "lda_lobbyist"), ("right_source_system", "lda_lobbyist")):
            if table[column].null_count or not pc.all(pc.equal(table[column], expected)).as_py():
                raise ValueError(f"LDA-LOBBYISTS {key} contains an invalid {column}")
        edges += table.num_rows
        for a, b in zip(table["left_source_identifier"].to_pylist(), table["right_source_identifier"].to_pylist(),
                        strict=True):
            if a == b or a not in owners or b not in owners or owners[a] != owners[b]:
                raise ValueError(f"LDA-LOBBYISTS {key} edge {a}~{b} disagrees with memberships")
            neighbors[a].append((b, method))
            neighbors[b].append((a, method))

    # With all edges inside groups, full reachability and exactly k-1 edges per
    # group (in aggregate) also rule out duplicate edges and cycles.
    if edges != secondary.num_rows or len(_walk_dedupe(neighbors, roots)) != len(owners):
        raise ValueError("LDA-LOBBYISTS dedupe decisions do not span the declared memberships")
    return dict(neighbors)


def load_lda_lobbyists_bundle(
    source: Pins | Path,
    *,
    verify_receipts: bool = True,
) -> LdaLobbyistsBundle:
    """Load and verify LDA-LOBBYISTS output Parquets from pins or a local directory."""
    loaded: dict[str, pa.Table] = {}
    sha_map: dict[str, str] = {}
    name_map: dict[str, str] = {}
    if isinstance(source, Path):
        source = source.expanduser().resolve()
        receipts_payload = json.loads((source / "RECEIPTS.json").read_bytes())
    else:
        receipts_payload = json.loads(source.bytes(LDA_PIN_KEYS["receipts"]))
    outputs = receipts_payload.get("outputs", ())
    declared = {entry["name"]: entry for entry in outputs}
    if verify_receipts and len(declared) != len(outputs):
        raise ValueError("LDA-LOBBYISTS RECEIPTS.json contains duplicate output names")

    for key, fname in OUTPUT_FILENAMES.items():
        if isinstance(source, Path):
            path = source / "out" / fname
            if key == "dedupe_alias" and not path.is_file():
                continue  # Pre-alias directories can still be inspected.
            body = path.read_bytes()
            name = f"LDA-LOBBYISTS/out/{fname}"
        else:
            if key == "dedupe_alias" and key not in LDA_PIN_KEYS:
                continue
            name = LDA_PIN_KEYS[key]
            body = source.bytes(name)
        digest = sha256_bytes(body)
        if verify_receipts and key in declared:
            expected = declared[key]
            if digest != expected["sha256"] or len(body) != expected["bytes"]:
                raise ValueError(f"LDA-LOBBYISTS {name!r} disagrees with RECEIPTS.json for {key!r}")
        loaded[key] = pq.read_table(io.BytesIO(body))
        sha_map[key] = digest
        name_map[key] = name

    alias_count = (receipts_payload.get("counts") or {}).get("dedupe_alias_judgements", 0)
    if "dedupe_alias" not in loaded:
        if alias_count:
            raise ValueError(
                f"LDA-LOBBYISTS RECEIPTS.json reports {alias_count} dedupe_alias judgements but the alias "
                "table is not available here; pin it together with the rebuilt bundle"
            )
        loaded["dedupe_alias"] = _empty_table(LDA_DEDUPE_CORROB_SCHEMA)
    if alias_count != loaded["dedupe_alias"].num_rows:
        raise ValueError("LDA-LOBBYISTS dedupe_alias judgement count disagrees with RECEIPTS.json")
    if verify_receipts:
        if declared.keys() != name_map.keys():
            raise ValueError(
                "LDA-LOBBYISTS RECEIPTS.json and the loaded tables disagree: "
                f"declared but not loaded={sorted(declared.keys() - name_map.keys())}, "
                f"loaded but not declared={sorted(name_map.keys() - declared.keys())}"
            )
        for key, entry in declared.items():
            if loaded[key].num_rows != entry["rows"]:
                raise ValueError(f"LDA-LOBBYISTS {key} row count disagrees with RECEIPTS.json")

    generated = receipts_payload.get("generated_at")
    fetched_at = datetime.fromisoformat(generated) if generated else DEFAULT_CREATED_AT
    alias_decided_at = None
    if alias_count:
        ts = receipts_payload.get("alias_decided_at")
        if ts is not None:
            alias_decided_at = datetime.fromisoformat(ts)
        if (alias_decided_at is None and not isinstance(source, Path)) or (
            alias_decided_at is not None and alias_decided_at.tzinfo != UTC
        ):
            raise ValueError("LDA-LOBBYISTS alias_decided_at must be a UTC decision time")

    # Only the pinned decision receipt can carry forward a previous public ID.
    # Directory replays and unverified bundles never extend publication rights.
    prior_public: frozenset[str] = frozenset()
    if alias_count and isinstance(source, Pins) and verify_receipts:
        previous = receipts_payload.get("previous_public_person_ids", [])
        if not isinstance(previous, list) or any(
            not isinstance(pid, str) or not re.fullmatch(r"person:[0-9a-f]{16}", pid) for pid in previous
        ):
            raise ValueError("LDA-LOBBYISTS invalid previous_public_person_ids")
        if previous and receipts_payload.get("previous_public_sha256") != _PREVIOUS_PUBLIC_SHA256:
            raise ValueError("LDA-LOBBYISTS previous_public_sha256 does not identify the reviewed export")
        prior_public = frozenset(previous)

    return LdaLobbyistsBundle(
        **loaded,
        sources=frozenset(sha_map.values()),
        source_sha_by_table=sha_map,
        source_name_by_table=name_map,
        fetched_at=fetched_at,
        alias_decided_at=alias_decided_at,
        previous_public_person_ids=prior_public,
        dedupe_neighbors=_checked_dedupe_graph(loaded),
    )


# --- Multi-anchor redirect detection, privacy checks, & BulkRows landing --------------------------


def _survivor_sort_key(
    anchor: tuple[str, str],
    all_identifiers: Sequence[tuple[str, str]],
) -> tuple[int, int, str]:
    """Deterministic survival ordering:
    ``bioguide`` > ``fjc`` > ``courtlistener_person`` > ``senate_nomination`` > lowest numeric ``lda_lobbyist``.
    """
    best_prio = SURVIVOR_SYSTEM_PRIORITY.get(anchor[0], 99)
    best_num = int(anchor[1]) if (anchor[0] == "lda_lobbyist" and anchor[1].isdigit()) else 0
    for sys_name, val in all_identifiers:
        p = SURVIVOR_SYSTEM_PRIORITY.get(sys_name, 99)
        if p < best_prio:
            best_prio = p
            best_num = int(val) if (sys_name == "lda_lobbyist" and val.isdigit()) else 0
        elif p == best_prio and sys_name == "lda_lobbyist" and val.isdigit():
            n = int(val)
            if best_num == 0 or n < best_num:
                best_num = n
    return (best_prio, best_num, f"{anchor[0]}:{anchor[1]}")


def _build_claims_bulk_arrow(
    memberships: pa.Table,
    *,
    source_name: str,
    source_sha256: str,
    claim_source: str = METHOD_LOBBYIST_LANDING,
) -> pa.Table:
    """Build L1 ``source/bundle-identifier-claims`` column-wise in DuckDB/PyArrow with minimal Python heap."""
    if memberships.num_rows == 0:
        return _empty_table(BUNDLE_CLAIMS_SCHEMA)
    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '2GB'")
        con.register("m", memberships.select(["source_system", "source_identifier", "locator"]))
        src_name_sql = source_name.replace("'", "''")
        src_sha_sql = source_sha256.replace("'", "''")
        cs_sql = claim_source.replace("'", "''")
        tbl = con.execute(
            f"""
SELECT
  'clm-' || substr(
    sha256(
      '{src_name_sql}' || '|' || locator || '|' || source_system || '|' || source_identifier
      || '|' || '' || '|' || '' || '|' || ''
    ), 1, 16
  ) AS claim_id,
  source_system,
  source_identifier,
  source_identifier AS raw_value,
  'person' AS entity_kind,
  CAST(NULL AS VARCHAR) AS holder_system,
  CAST(NULL AS VARCHAR) AS holder_identifier,
  '{cs_sql}' AS claim_source,
  CAST(NULL AS VARCHAR) AS upstream_status,
  CAST(NULL AS DATE) AS valid_from,
  CAST(NULL AS DATE) AS valid_through,
  locator,
  '{src_sha_sql}' AS source_sha256
FROM m
ORDER BY claim_id
"""
        ).to_arrow_table()
        # Enforce exact non-nullable schema fields.
        arrays = [tbl[f.name].cast(f.type) for f in BUNDLE_CLAIMS_SCHEMA]
        return pa.table(arrays, schema=BUNDLE_CLAIMS_SCHEMA)
    finally:
        con.close()


def build_lda_lobbyists_landing(
    bundle: LdaLobbyistsBundle,
    *,
    existing_spine_entities: Sequence[Mapping[str, Any]] = (),
    ledger: Ledger | None = None,
    open_quarantine_lda_ids: Iterable[str] = (),
    merge_since: date = MERGE_SINCE,
    actor: str = ACTOR,
) -> LdaLobbyistsLanding:
    """Transform a verified ``LdaLobbyistsBundle`` into Integrator-ready ``BulkRows``,
    1-hop ``RedirectPlan``s, privacy-verified judgements, and ``former_official_of`` relationships.

    Parameters
    ----------
    bundle:
        Verified ``LdaLobbyistsBundle`` loaded via ``load_lda_lobbyists_bundle``.
    existing_spine_entities:
        Existing active spine person descriptors (one dict per person entity) with keys:
        ``anchor`` (``tuple[str, str]``), ``person_id`` (optional str), ``canonical_name`` (str),
        ``primary_role`` (str), ``audience`` (str), and ``identifiers`` (sequence of
        ``(source_system, source_identifier)`` tuples).
    ledger:
        Optional live ``Ledger`` used to resolve ``superseded_id`` and ``current_id`` on
        ``RedirectPlan``s (and verify zero multi-anchor collisions).
    open_quarantine_lda_ids:
        ``lda_lobbyist`` IDs appearing in currently held ``owner-witness-quarantine-held`` rows.
        Any surviving entity holding a ``ct_witness_appearance`` identifier that touches one of
        these IDs (or merges an already-``internal_evidence_only`` witness) stays strictly
        ``internal_evidence_only``. Standalone public LDA lobbyists with NO
        ``ct_witness_appearance`` identifier publish cleanly under ``PUBLIC_FEDERAL_RECORDS``.
    merge_since:
        Effective date of emitted 1-hop ``RedirectPlan``s and ``merged`` lifecycle events
        (defaults to ``date(2026, 11, 21) <= as_of = 2026-11-22``).
    actor:
        Actor string recorded on emitted judgements.
    """
    result = LdaLobbyistsLanding(sources=bundle.sources)
    open_q_lids = frozenset(open_quarantine_lda_ids)

    # Index ONLY existing spine entities that can interact with Wave 3B (`bioguide`, `lda_lobbyist`,
    # `ct_witness_appearance`, or higher-priority survivor systems), keeping Python heap tiny (< 50 MiB).
    relevant_systems = frozenset({"bioguide", "lda_lobbyist", "ct_witness_appearance"})
    existing_by_anchor: dict[tuple[str, str], dict[str, Any]] = {}
    existing_anchor_by_ident: dict[tuple[str, str], tuple[str, str]] = {}
    existing_lda_idents: set[tuple[str, str]] = set()
    existing_bio_ids: list[str] = []
    existing_lda_ids: list[str] = []

    for ent in existing_spine_entities:
        anchor = tuple(ent["anchor"])
        raw_idents = ent.get("identifiers", ())
        has_relevant = anchor[0] in relevant_systems or any(x[0] in relevant_systems for x in raw_idents)
        if not has_relevant:
            continue
        idents = [tuple(x[:2]) for x in raw_idents]
        if anchor not in idents:
            idents.append(anchor)
        rec = {
            "anchor": anchor,
            "person_id": ent.get("person_id")
            or (ledger.by_anchor.get(("person", anchor[0], anchor[1])) if ledger is not None else None),
            "canonical_name": ent.get("canonical_name", ""),
            "primary_role": ent.get("primary_role", "hearing_witness"),
            "audience": ent.get("audience", INTERNAL_AUDIENCE),
            "identifiers": idents,
            "has_witness_appearance": any(s == "ct_witness_appearance" for s, _ in idents),
        }
        existing_by_anchor[anchor] = rec
        for s_sys, s_id in idents:
            if s_sys in ("bioguide", "lda_lobbyist"):
                existing_anchor_by_ident[(s_sys, s_id)] = anchor
            if s_sys == "bioguide":
                existing_bio_ids.append(s_id)
            elif s_sys == "lda_lobbyist":
                existing_lda_idents.add((s_sys, s_id))
                existing_lda_ids.append(s_id)

    # Use DuckDB columnar join to identify ONLY the Wave 3B clusters touching an existing spine entity
    # (~1.8K clusters out of ~78.7K), so 97%+ of clusters never allocate Python dicts!
    touched_cluster_lids: dict[str, list[str]] = defaultdict(list)
    touched_cluster_bio: dict[str, str | None] = {}
    touched_lid_to_locator: dict[str, str] = {}

    if existing_bio_ids or existing_lda_ids:
        con = duckdb.connect(":memory:")
        try:
            con.execute("SET threads = 4")
            con.execute("SET memory_limit = '2GB'")
            con.register(
                "m",
                bundle.memberships.select(["anchor_identifier", "source_identifier", "bioguide_id", "locator"]),
            )
            con.register("ex_bio", pa.table({"bioguide_id": pa.array(sorted(set(existing_bio_ids)), type=pa.string())}))
            con.register("ex_lda", pa.table({"source_identifier": pa.array(sorted(set(existing_lda_ids)), type=pa.string())}))
            touched_rows = con.execute(
                """
WITH touched_anc AS (
  SELECT DISTINCT m.anchor_identifier
  FROM m
  LEFT JOIN ex_bio AS b ON b.bioguide_id = m.bioguide_id
  LEFT JOIN ex_lda AS l ON l.source_identifier = m.source_identifier
  WHERE b.bioguide_id IS NOT NULL OR l.source_identifier IS NOT NULL
)
SELECT m.anchor_identifier, m.source_identifier, m.bioguide_id, m.locator
FROM m
JOIN touched_anc USING (anchor_identifier)
"""
            ).fetchall()
        finally:
            con.close()
        for anc, sid, bio, loc in touched_rows:
            touched_cluster_lids[anc].append(sid)
            touched_lid_to_locator[sid] = loc
            if bio:
                touched_cluster_bio[anc] = bio
            else:
                touched_cluster_bio.setdefault(anc, None)

    # Unite ONLY touched Wave 3B clusters with the existing spine entities they touch.
    uf_ent: dict[str, str] = {}

    def _u_find(node: str) -> str:
        while uf_ent.get(node, node) != node:
            uf_ent[node] = uf_ent.get(uf_ent[node], uf_ent[node])
            node = uf_ent[node]
        return node

    def _u_union(a: str, b: str) -> None:
        ra, rb = _u_find(a), _u_find(b)
        if ra != rb:
            if ra < rb:
                uf_ent[rb] = ra
            else:
                uf_ent[ra] = rb

    touched_existing_anchors: set[tuple[str, str]] = set()
    for anc, lids in touched_cluster_lids.items():
        cnode = f"C:{anc}"
        bio = touched_cluster_bio.get(anc)
        if bio and ("bioguide", bio) in existing_anchor_by_ident:
            ex_anc = existing_anchor_by_ident[("bioguide", bio)]
            touched_existing_anchors.add(ex_anc)
            _u_union(cnode, f"E:{ex_anc[0]}:{ex_anc[1]}")
        for lid in lids:
            if ("lda_lobbyist", lid) in existing_anchor_by_ident:
                ex_anc = existing_anchor_by_ident[("lda_lobbyist", lid)]
                touched_existing_anchors.add(ex_anc)
                _u_union(cnode, f"E:{ex_anc[0]}:{ex_anc[1]}")

    groups_existing: dict[str, set[tuple[str, str]]] = defaultdict(set)
    groups_clusters: dict[str, set[str]] = defaultdict(set)
    for anc in touched_cluster_lids:
        groups_clusters[_u_find(f"C:{anc}")].add(anc)
    for ex_anc in touched_existing_anchors:
        root = _u_find(f"E:{ex_anc[0]}:{ex_anc[1]}")
        if root in groups_clusters:
            groups_existing[root].add(ex_anc)

    attached_cluster_anchors: set[str] = set()
    attached_lda_idents: set[tuple[str, str]] = set()
    internal_idents: set[tuple[str, str]] = set()
    mem_source_name = bundle.source_name_by_table["memberships"]
    mem_source_sha = bundle.source_sha_by_table["memberships"]

    # Record any existing internal spine entity's identifiers so judgements touching them stay internal.
    for ex_anc, ent_rec in existing_by_anchor.items():
        if ent_rec["audience"] != PUBLIC_AUDIENCE:
            for ident in ent_rec["identifiers"]:
                internal_idents.add(ident)

    pending_absorbed: list[tuple[tuple[str, str], tuple[str, str], str, str | None]] = []

    # A lobbyist may touch both an alias edge and an older edge. Use the edge
    # by which we reached them from a known person, including a direct MoC link.
    attachment_methods: dict[str, str] = {}
    if touched_cluster_lids:
        roots = set(existing_lda_ids)
        for bio_id, lid in zip(bundle.bioguide_moc["bioguide_id"].to_pylist(),
                               bundle.bioguide_moc["lda_lobbyist_id"].to_pylist(), strict=True):
            if ("bioguide", bio_id) in existing_anchor_by_ident:
                roots.add(lid)
        attachment_methods = _walk_dedupe(bundle.dedupe_neighbors, roots)

    # Previously public LDA IDs remain searchable only across reviewed alias
    # merges with two verified public endpoints. Never promote an internal,
    # quarantined or unreviewed retirement, even if its target is public.
    reviewed_members = _walk_dedupe(
        bundle.dedupe_neighbors, bundle.dedupe_alias["left_source_identifier"].to_pylist()
    ) if bundle.previous_public_person_ids else {}
    public_targets: set[tuple[str, str]] = set()

    def _retired_audience(source: tuple[str, str], target: tuple[str, str], old: str, new: str) -> str:
        if (source[0] == "lda_lobbyist" and source[1] in reviewed_members and target in public_targets
                and old in bundle.previous_public_person_ids and new in bundle.previous_public_person_ids):
            return PUBLIC_AUDIENCE
        return INTERNAL_AUDIENCE

    for root in sorted(groups_existing):
        touched_ex = sorted(
            groups_existing[root],
            key=lambda anc: _survivor_sort_key(anc, existing_by_anchor[anc]["identifiers"]),
        )
        touched_clusters = sorted(groups_clusters[root], key=int)
        attached_cluster_anchors.update(touched_clusters)

        surviving_anchor = touched_ex[0]
        surviving_ent = existing_by_anchor[surviving_anchor]
        superseded_anchors = touched_ex[1:]

        all_group_lids: set[str] = set()
        for anc in touched_clusters:
            all_group_lids.update(touched_cluster_lids[anc])
        for ex_anc in touched_ex:
            for s, v in existing_by_anchor[ex_anc]["identifiers"]:
                if s == "lda_lobbyist":
                    all_group_lids.add(v)

        # Privacy / quarantine taint rule:
        # Any surviving entity holding a `ct_witness_appearance` identifier that merges an internal witness
        # or touches an open `owner-witness-quarantine-held` lda_lobbyist ID stays strictly `internal_evidence_only`.
        group_has_wit = any(existing_by_anchor[ex_anc]["has_witness_appearance"] for ex_anc in touched_ex)
        group_any_internal = any(existing_by_anchor[ex_anc]["audience"] != PUBLIC_AUDIENCE for ex_anc in touched_ex)
        group_tainted_q = bool(all_group_lids & open_q_lids)
        if group_has_wit and (group_any_internal or group_tainted_q):
            final_aud = INTERNAL_AUDIENCE
        elif group_any_internal and not group_has_wit and surviving_ent["audience"] != PUBLIC_AUDIENCE:
            final_aud = INTERNAL_AUDIENCE
        else:
            final_aud = surviving_ent["audience"]

        if reviewed_members and not group_tainted_q and not group_any_internal and final_aud == PUBLIC_AUDIENCE:
            public_targets.add(surviving_anchor)
        if final_aud != surviving_ent["audience"]:
            result.entity_audience_overrides[surviving_anchor] = final_aud

        if final_aud != PUBLIC_AUDIENCE:
            for ex_anc in touched_ex:
                for ident in existing_by_anchor[ex_anc]["identifiers"]:
                    internal_idents.add(ident)
            for lid in all_group_lids:
                internal_idents.add(("lda_lobbyist", lid))
        else:
            for ex_anc in touched_ex:
                for ident in existing_by_anchor[ex_anc]["identifiers"]:
                    internal_idents.discard(ident)
            for lid in all_group_lids:
                internal_idents.discard(("lda_lobbyist", lid))

        for lid in all_group_lids:
            attached_lda_idents.add(("lda_lobbyist", lid))

        if superseded_anchors:
            current_pid = surviving_ent["person_id"] or f"unresolved:{surviving_anchor[0]}:{surviving_anchor[1]}"
            merged_anchors_tuple = tuple(superseded_anchors)
            for sup_anc in superseded_anchors:
                sup_ent = existing_by_anchor[sup_anc]
                sup_pid = sup_ent["person_id"] or f"unresolved:{sup_anc[0]}:{sup_anc[1]}"
                evidence = (
                    f"{TICKET_ID} ({METHOD_LOBBYIST_LANDING}, {actor}): Wave 3B LDA lobbyist resolution "
                    f"merged previously issued {sup_anc[0]}:{sup_anc[1]} ({sup_pid}, {sup_ent['canonical_name']!r}) "
                    f"into surviving {surviving_anchor[0]}:{surviving_anchor[1]} ({current_pid}, "
                    f"{surviving_ent['canonical_name']!r})"
                )
                plan = RedirectPlan(
                    superseded_id=sup_pid,
                    current_id=current_pid,
                    surviving_anchor=surviving_anchor,
                    merged_anchors=merged_anchors_tuple,
                    reason="merged",
                    superseded_anchor=sup_anc,
                    since=merge_since,
                    evidence=evidence,
                )
                result.redirect_plans.append(plan)
                result.retired_specs.append({
                    "kind": "person",
                    "anchor": sup_anc,
                    "row": {
                        "canonical_name": sup_ent["canonical_name"],
                        "normalized_name": normalize_name(sup_ent["canonical_name"]),
                        "birth_year": None,
                        "primary_role": sup_ent["primary_role"],
                        "status": "merged",
                        "audience": _retired_audience(sup_anc, surviving_anchor, sup_pid, current_pid),
                    },
                    "identifiers": [],
                    "labels": [("canonical", sup_ent["canonical_name"], None, None)],
                    "redirect": (surviving_anchor, "merged", merge_since),
                    "events": [("merged", merge_since, surviving_anchor, evidence)],
                })
                result.stats[f"redirects:{surviving_anchor[0]}<-{sup_anc[0]}"] += 1

                for s_sys, s_id in sorted(sup_ent["identifiers"]):
                    if (s_sys, s_id) not in set(surviving_ent["identifiers"]):
                        result.existing_attachments.append({
                            "entity_kind": "person",
                            "target_anchor": surviving_anchor,
                            "source_system": s_sys,
                            "source_identifier": s_id,
                            "from_superseded_anchor": sup_anc,
                            "method_version": METHOD_LOBBYIST_LANDING,
                            "locator": touched_lid_to_locator.get(s_id, f"redirect:{sup_anc[0]}:{sup_anc[1]}"),
                            "source_name": mem_source_name,
                            "source_sha256": mem_source_sha,
                        })

        already_on_group_ex = {
            ident
            for ex_anc in touched_ex
            for ident in existing_by_anchor[ex_anc]["identifiers"]
        }
        for lid in sorted(all_group_lids, key=int):
            if ("lda_lobbyist", lid) not in already_on_group_ex:
                attach_method = attachment_methods[lid]
                result.existing_attachments.append({
                    "entity_kind": "person",
                    "target_anchor": surviving_anchor,
                    "source_system": "lda_lobbyist",
                    "source_identifier": lid,
                    "from_superseded_anchor": None,
                    "method_version": attach_method,
                    "locator": touched_lid_to_locator[lid],
                    "source_name": mem_source_name,
                    "source_sha256": mem_source_sha,
                })
                if ledger is not None and ("lda_lobbyist", lid) not in existing_anchor_by_ident:
                    # A standalone anchor absorbed into a spine-attached cluster: it is not an existing
                    # spine entity here, but it already holds an issued ledger ID, so retire that ID into
                    # the survivor instead of letting it leave the spine.
                    sup_pid = ledger.by_anchor.get(("person", "lda_lobbyist", lid))
                    if sup_pid is not None and sup_pid != surviving_ent["person_id"]:
                        pending_absorbed.append(
                            (("lda_lobbyist", lid), surviving_anchor, sup_pid, surviving_ent["person_id"])
                        )

    result.stats["clusters:attached_to_existing_spine"] = len(attached_cluster_anchors)
    result.stats["redirects:total"] = len(result.redirect_plans)
    result.stats["existing_attachments:total"] = len(result.existing_attachments)

    # Columnar `land_people_bulk` for all net-new canonical lobbyist clusters (touching 0 existing entities)!
    # Operations stay strictly columnar in PyArrow/DuckDB so Python tracemalloc stays lean (< 50 MiB).
    import pyarrow.compute as pc

    if attached_cluster_anchors:
        attached_arr = pa.array(sorted(attached_cluster_anchors), type=pa.string())
        keep_people_mask = pc.invert(pc.is_in(bundle.people["anchor_identifier"], value_set=attached_arr))
        net_new_people = bundle.people.filter(keep_people_mask)
        keep_mem_mask = pc.invert(pc.is_in(bundle.memberships["anchor_identifier"], value_set=attached_arr))
        net_new_memberships = bundle.memberships.filter(keep_mem_mask)
    else:
        net_new_people = bundle.people
        net_new_memberships = bundle.memberships

    # Scan secondary members only. An unissued primary can still recover
    # an issued member's ID through Ledger.resolve.
    secondary_mem = net_new_memberships.filter(pc.invert(net_new_memberships["is_primary"]))
    if ledger is not None and secondary_mem.num_rows:
        if reviewed_members:
            reviewed = pc.is_in(net_new_people["anchor_identifier"], value_set=pa.array(list(reviewed_members)))
            public = net_new_people["anchor_identifier"].filter(pc.and_(reviewed, pc.and_(
                pc.equal(net_new_people["audience"], PUBLIC_AUDIENCE),
                pc.equal(net_new_people["status"], "active"),
            )))
            public_targets.update(("lda_lobbyist", lid) for lid in public.to_pylist())
            if open_q_lids:
                held = net_new_memberships.filter(pc.is_in(
                    net_new_memberships["source_identifier"], value_set=pa.array(list(open_q_lids), pa.string())
                ))
                public_targets.difference_update(("lda_lobbyist", lid) for lid in held["anchor_identifier"].to_pylist())
        for anc, sid in zip(
            secondary_mem["anchor_identifier"].to_pylist(),
            secondary_mem["source_identifier"].to_pylist(),
            strict=True,
        ):
            sup_pid = ledger.by_anchor.get(("person", "lda_lobbyist", sid))
            if sup_pid is None:
                continue
            current_pid = ledger.by_anchor.get(("person", "lda_lobbyist", anc))
            if sup_pid != current_pid:
                pending_absorbed.append((("lda_lobbyist", sid), ("lda_lobbyist", anc), sup_pid, current_pid))

    if pending_absorbed:
        sup_lids = sorted({sup[0][1] for sup in pending_absorbed}, key=int)
        name_mask = pc.is_in(bundle.memberships["source_identifier"], value_set=pa.array(sup_lids, type=pa.string()))
        name_rows = bundle.memberships.filter(name_mask)
        name_by_lid = dict(
            zip(name_rows["source_identifier"].to_pylist(), name_rows["raw_name"].to_pylist(), strict=True)
        )
        recovered: dict[tuple[str, str], str] = {}
        for sup_anchor, surviving_anchor, sup_pid, current_pid in sorted(pending_absorbed, key=lambda t: int(t[0][1])):
            # Direct claims reserve IDs before identifier recovery. Leave the
            # lowest issued member available when the chosen anchor is new.
            if current_pid is None:
                current_pid = recovered.setdefault(surviving_anchor, sup_pid)
                if current_pid == sup_pid:
                    continue
            sup_name = name_by_lid.get(sup_anchor[1], sup_anchor[1])
            evidence = (
                f"{TICKET_ID} ({METHOD_LOBBYIST_LANDING}, {actor}): Wave 3B LDA lobbyist resolution merged "
                f"previously issued {sup_anchor[0]}:{sup_anchor[1]} ({sup_pid}, {sup_name!r}) into surviving "
                f"{surviving_anchor[0]}:{surviving_anchor[1]} "
                f"({current_pid})"
            )
            result.redirect_plans.append(RedirectPlan(
                superseded_id=sup_pid,
                current_id=current_pid,
                surviving_anchor=surviving_anchor,
                merged_anchors=(sup_anchor,),
                reason="merged",
                superseded_anchor=sup_anchor,
                since=merge_since,
                evidence=evidence,
            ))
            result.retired_specs.append({
                "kind": "person",
                "anchor": sup_anchor,
                "row": {
                    "canonical_name": sup_name,
                    "normalized_name": normalize_name(sup_name),
                    "birth_year": None,
                    "primary_role": LOBBYIST_PRIMARY_ROLE,
                    "status": "merged",
                    "audience": _retired_audience(sup_anchor, surviving_anchor, sup_pid, current_pid),
                },
                "identifiers": [],
                "labels": [("canonical", sup_name, None, None)],
                "redirect": (surviving_anchor, "merged", merge_since),
                "events": [("merged", merge_since, surviving_anchor, evidence)],
                "absorbed_ledger_anchor": True,
            })
            result.stats["redirects:absorbed_ledger_anchor"] += 1
        result.stats["redirects:total"] = len(result.redirect_plans)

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
    candidates_tbl = net_new_people.select(cand_cols)
    extra_ids_tbl = secondary_mem.select([
        "anchor_system",
        "anchor_identifier",
        "source_system",
        "source_identifier",
        "valid_from",
        "valid_through",
    ])

    lda_pattern = system_pattern("lda_lobbyist") or r"^[1-9][0-9]*$"
    # Pass ONLY lda_lobbyist reserved identifiers (~2.3K tuples instead of all ~200K spine identifiers!).
    reserved_lda = existing_lda_idents | attached_lda_idents
    people_landing = land_people_bulk(
        candidates_tbl,
        patterns={"lda_lobbyist": lda_pattern},
        reserved=reserved_lda,
        extra_identifiers=extra_ids_tbl if extra_ids_tbl.num_rows > 0 else None,
        allowed_roles=PERSON_PRIMARY_ROLES,
        default_audience=INTERNAL_AUDIENCE,
        source_sha256=bundle.source_sha_by_table["people"],
        method_version=METHOD_LOBBYIST_LANDING,
    )
    result.people_landing = people_landing
    result.stats["net_new_people:admitted"] = people_landing.entities.num_rows
    result.stats["net_new_people:identifiers"] = people_landing.identifiers.num_rows
    result.stats["net_new_people:bulk_queue"] = len(people_landing.queue)

    # Build columnar L1 claims covering EVERY clean admitted `lda_lobbyist` identifier!
    result.claims_bulk = _build_claims_bulk_arrow(
        bundle.memberships,
        source_name=mem_source_name,
        source_sha256=mem_source_sha,
    )
    result.stats["claims_bulk:total"] = result.claims_bulk.num_rows

    # Emit judgements for every Wave 3B stratum with exact participant-bounded audience!
    # Every net-new standalone lobbyist publishes under PUBLIC_FEDERAL_RECORDS; any identifier in
    # `internal_idents` (e.g. an internal witness entity or quarantined witness merge) stays internal.
    def _judgement_audience(left: tuple[str, str], right: tuple[str, str]) -> str:
        if left in internal_idents or right in internal_idents:
            return INTERNAL_AUDIENCE
        return PUBLIC_AUDIENCE

    for tbl_key, tbl in (
        ("dedupe_corrob", bundle.dedupe_corrob),
        ("dedupe_midname", bundle.dedupe_midname),
        ("dedupe_alias", bundle.dedupe_alias),
        ("bioguide_moc", bundle.bioguide_moc),
    ):
        if tbl_key not in bundle.source_name_by_table:
            # The pin manifest does not carry this table yet; say so rather than dropping it silently.
            result.stats[f"judgements:{tbl_key}:not_pinned"] += 1
            continue
        if tbl.num_rows == 0:
            continue
        src_name = bundle.source_name_by_table[tbl_key]
        decided_at = bundle.fetched_at
        if tbl_key == "dedupe_alias" and bundle.alias_decided_at is not None:
            decided_at = bundle.alias_decided_at
        elif bundle.source_sha_by_table[tbl_key] == _ORIGINAL_DECISION_SHA256.get(tbl_key):
            decided_at = _ORIGINAL_DECIDED_AT
        ls_col = tbl["left_source_system"].to_pylist()
        li_col = tbl["left_source_identifier"].to_pylist()
        rs_col = tbl["right_source_system"].to_pylist()
        ri_col = tbl["right_source_identifier"].to_pylist()
        jdg_col = tbl["judgement"].to_pylist()
        grd_col = tbl["evidence_grade"].to_pylist()
        mth_col = tbl["method_version"].to_pylist()
        rat_col = tbl["rationale"].to_pylist()
        loc_col = tbl["locator"].to_pylist()
        for ls, li, rs, ri, jdg, grd, mth, rat, loc in zip(
            ls_col, li_col, rs_col, ri_col, jdg_col, grd_col, mth_col, rat_col, loc_col, strict=True
        ):
            left, right = sorted(((ls, li), (rs, ri)))
            aud = _judgement_audience(left, right)
            result.judgements.append({
                "kind": "person",
                "left": left,
                "right": right,
                "judgement": jdg,
                "grade": grd,
                "method": mth,
                "actor": actor,
                "created_at": decided_at,
                "rationale": rat,
                "locator": loc,
                "source": src_name,
                "audience": aud,
                "audience_ruling": AUDIENCE_RULING,
            })
            result.stats[f"judgements:{tbl_key}:{aud}"] += 1

    # Pass through `former_official_of` edges (dropping bundle-only helper column `covered_bucket` for linked table)
    # and `source/relationship-mentions` column-wise.
    linked_edge_cols = [f.name for f in FORMER_OFFICIAL_EDGES_SCHEMA if f.name != "covered_bucket"]
    result.relationships_bulk = bundle.former_official_edges.select(linked_edge_cols)
    result.mentions_bulk = bundle.former_official_mentions
    result.stats["relationships:former_official_of"] = result.relationships_bulk.num_rows
    result.stats["mentions:lda_covered_office"] = result.mentions_bulk.num_rows

    # Emit review-queue rows for closed error lobbyists + held MoC ambiguous / anti-chaining cuts.
    seen_qids: set[str] = set()
    err_sha = bundle.source_sha_by_table["error_lobbyists"]
    for row in bundle.error_lobbyists.to_pylist():
        left = (row["left_source_system"], row["left_source_identifier"])
        qid = f"rq-{_sha16(row['category'], row['entity_kind'], *left, None, None, row['method_version'], row['locator'])}"
        if qid in seen_qids:
            continue
        seen_qids.add(qid)
        result.held_queue.append({
            "queue_id": qid,
            "category": row["category"],
            "reason": row["reason"],
            "entity_kind": row["entity_kind"],
            "left_source_system": left[0],
            "left_source_identifier": left[1],
            "right_source_system": None,
            "right_source_identifier": None,
            "proposed": "identifier",
            "evidence_grade": None,
            "method_version": row["method_version"],
            "locator": row["locator"],
            "detail": row["detail"],
            "source_sha256": err_sha,
        })
        result.held_decided[qid] = row["ruling"]
        result.stats[f"queue:{row['category']}"] += 1

    held_sha = bundle.source_sha_by_table["held_candidates"]
    for row in bundle.held_candidates.to_pylist():
        left = (row["left_source_system"], row["left_source_identifier"])
        right = (
            (row["right_source_system"], row["right_source_identifier"])
            if row["right_source_system"] is not None and row["right_source_identifier"] is not None
            else None
        )
        if right is not None:
            left, right = sorted((left, right))
        qid = f"rq-{_sha16(row['category'], row['entity_kind'], *left, *(right or (None, None)), row['method_version'], row['locator'])}"
        if qid in seen_qids:
            continue
        seen_qids.add(qid)
        result.held_queue.append({
            "queue_id": qid,
            "category": row["category"],
            "reason": row["reason"],
            "entity_kind": row["entity_kind"],
            "left_source_system": left[0],
            "left_source_identifier": left[1],
            "right_source_system": right[0] if right else None,
            "right_source_identifier": right[1] if right else None,
            "proposed": row["proposed"],
            "evidence_grade": row["evidence_grade"],
            "method_version": row["method_version"],
            "locator": row["locator"],
            "detail": row["detail"],
            "source_sha256": held_sha,
        })
        result.held_decided[qid] = row["ruling"]
        result.stats[f"queue:{row['category']}"] += 1

    result.held_queue.sort(key=lambda r: r["queue_id"])
    return result


# --- Stratified blind-audit sampling & precision registry entries ---------------------------------


def draw_blind_audit_samples(
    bundle: LdaLobbyistsBundle,
    *,
    sizes: Mapping[str, int] = AUDIT_SAMPLE_SIZES,
    seeds: Mapping[str, str] = AUDIT_SAMPLE_SEEDS,
) -> dict[str, list[dict[str, Any]]]:
    """Draw deterministic seeded random audit samples for all 3 Wave 3B merge-bearing strata."""
    out: dict[str, list[dict[str, Any]]] = {}
    configs = (
        ("corrob_high", bundle.dedupe_corrob, lambda r: (r["left_source_identifier"], r["right_source_identifier"])),
        ("full_mid", bundle.dedupe_midname, lambda r: (r["left_source_identifier"], r["right_source_identifier"])),
        ("alias", bundle.dedupe_alias, lambda r: (r["left_source_identifier"], r["right_source_identifier"])),
        ("bio_moc", bundle.bioguide_moc, lambda r: (r["bioguide_id"], int(r["lda_lobbyist_id"]))),
    )
    for key, tbl, sort_fn in configs:
        n_req = int(sizes[key])
        rows = sorted(tbl.to_pylist(), key=sort_fn)
        if n_req == 0:
            out[key] = rows
            continue
        if n_req > len(rows):
            raise ValueError(f"Audit sample size {n_req} exceeds frame size {len(rows)} for {key!r}")
        rng = random.Random(seeds[key])
        picked = sorted(rng.sample(rows, n_req), key=sort_fn)
        out[key] = picked
    return out


def audit_registry_entries(
    *,
    optional: bool = True,
    overrides: Mapping[str, Mapping[str, Any]] | None = None,
) -> tuple[PostEstimateAuditEntry, ...]:
    """Return the digest-pinned ``PostEstimateAuditEntry`` objects for Wave 3B precision gating."""
    entries: list[PostEstimateAuditEntry] = []
    for key in ("corrob_high", "full_mid", "bio_moc"):
        meta = dict(AUDIT_PINNED_META[key])
        if overrides and key in overrides:
            meta.update(overrides[key])
        stratum = str(meta["stratum"])
        N_h = int(meta["N_h"])
        n = int(meta["n"])
        successes = int(meta["successes"])
        expected_sha = meta.get("expected_sha256")
        entries.append(
            PostEstimateAuditEntry(
                stratum=stratum,
                evidence_pin=str(meta["evidence_pin"]),
                N_h=N_h,
                n=n,
                successes=successes,
                census=False,
                optional=optional,
                expected_sha256=str(expected_sha) if expected_sha else None,
                validator=make_json_audit_validator(
                    stratum=stratum,
                    N_h=N_h,
                    n=n,
                    successes=successes,
                    census=False,
                ),
            )
        )
    entries.append(replace(LDA_ALIAS_AUDIT, optional=optional))
    return tuple(entries)


# --- CLI entrypoint -------------------------------------------------------------------------------


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for fetching pinned LDA Parquets and building the ``LDA-LOBBYISTS`` bundle."""
    parser = argparse.ArgumentParser(
        description="Fetch pinned Senate LDA Parquets and build the LDA-LOBBYISTS resolution bundle."
    )
    parser.add_argument(
        "--bundle-dir",
        type=Path,
        required=True,
        help="Target LDA-LOBBYISTS acquisition directory (creates raw/, out/, and RECEIPTS.json).",
    )
    parser.add_argument(
        "--spine-dir",
        type=Path,
        default=None,
        help="Optional compiled catalog tables/linked directory for bioguide, federal_agencies, and house_committee lookup.",
    )
    parser.add_argument(
        "--fetch",
        action="store_true",
        help="Download missing or unverified upstream Parquets from data.spicygov.ai with explicit User-Agent.",
    )
    parser.add_argument(
        "--force-fetch",
        action="store_true",
        help="Re-download upstream Parquets even if already cached with matching SHA-256.",
    )
    parser.add_argument(
        "--no-verify-pins",
        action="store_true",
        help="Skip upstream SHA-256 pin verification (intended only for synthetic test fixtures).",
    )
    args = parser.parse_args(argv)

    bundle_dir = args.bundle_dir.expanduser().resolve()
    raw_dir = bundle_dir / "raw"
    output_dir = bundle_dir / "out"
    receipts_path = bundle_dir / "RECEIPTS.json"

    raw_receipts: list[dict[str, Any]] | None = None
    if args.fetch or args.force_fetch:
        raw_receipts = fetch_pinned_parquets(raw_dir, force=args.force_fetch)

    bioguide_people: list[dict[str, Any]] = []
    valid_agencies: frozenset[str] = frozenset()
    valid_committees: frozenset[str] = frozenset()
    known_negatives: frozenset[tuple[tuple[str, str], tuple[str, str]]] = frozenset()
    if args.spine_dir is not None:
        bioguide_people, valid_agencies, valid_committees, known_negatives = load_spine_reference_from_dir(
            args.spine_dir
        )

    summary = build_lda_lobbyists_bundle(
        raw_dir,
        output_dir,
        bioguide_people=bioguide_people,
        valid_agencies=valid_agencies,
        valid_committees=valid_committees,
        known_negatives=known_negatives,
        receipts_path=receipts_path,
        raw_receipts=raw_receipts,
        verify_pins=not args.no_verify_pins,
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
