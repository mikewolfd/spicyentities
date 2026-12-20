"""Corroborated Public Witness Mint acquisition & landing bundle builder (Wave 2B, `seed-v35`).

Mints corroborated public congressional hearing witnesses (``ct_witness_appearance``, ALWAYS CT
``witness_key``, NEVER ``person_key``) cleanly without relaxing any statutory or quarantine wall:

1. **Frozen Option A Scope (Default; Option B available via ``--include-1h-institutional``):**
   - **Tier 2C (``tier_2c_public_official``):** Non-nominee / unlinked public-official witnesses
     (``ct_org_kind IN {'federal_agency', 'government', 'judicial', 'congressional',
     'state_local_government', 'tribal_or_native_american'}`` OR ``witness_type IN
     {'Government - Federal', 'Government - State', 'Government - Local'}`` OR military rank).
   - **Tier 2D (``tier_2d_repeat_witness`` & ``tier_2d_bio_corroborated``):** Disambiguated repeat
     (``>= 2`` active distinct hearings on ``superseded_by IS NULL``) non-official civic witnesses
     and Stream 1A canary bio-corroborated witnesses.
   - **Tier 2E (``tier_2e_institutional_1h``, opt-in ``include_1h_institutional=True``):** Clean
     1-hearing institutional witnesses with a verified ``witness_organizations`` organization.

2. **Hygiene, Zero-PII & Anti-Collision Safety Gates:**
   - Strictly filters ``superseded_by IS NULL``, ``person_key IS NOT NULL``, and
     ``COALESCE(witness_type, '') NOT IN ('record_material', 'statement_for_record', 'member_statement')``.
   - Excludes every ``witness_key`` already in ``seed-v34``, every held quarantine ``witness_key``,
     every sitting Member matching an active publishable ``bioguide``, and every Stream 2A
     ``WITNESS-LINKS-V2`` key when present (plus full ``reserved_witness_keys`` cluster
     re-anchoring & MST hub partitioning inside ``build_witness_public_mint_landing()``).
   - Strips trailing academic/professional credentials (``Ed. D.``, ``Ph.D.``, ``M.D.``, ``Esq.``,
     military retirement suffixes) BEFORE ``spicy_docs_persons.normalize_person_name()`` so valid
     witnesses like ``Annette Parker Ed. D.`` and ``LaVerne Council`` are preserved cleanly while
     multi-person, document-heading, org-string, and embedded-PII entries are held with redacted
     detail in ``held_witness_candidates.parquet`` (zero digits or PII in emitted public names/aliases).

3. **Intra-Witness Disambiguation via Pure-Python Louvain/Leiden (``matcher.py``):**
   - NEVER trusts CT ``person_key`` as a merge key or ``ct_witness_appearance`` identifier (``REF-085``).
   - Requires explicit non-name corroboration (specific org / sub-unit-corroborated agency / bridged
     federal agency lineage / full spelled-out middle name / state + distinctive public role /
     ``internal_evidence_only`` bio dedupe signals) with ``MAX_TEMPORAL_GAP_YEARS = 20`` pairwise and
     ``MAX_WITNESS_CAREER_SPAN_YEARS = 45`` per cluster.
   - Runs ``spicyentities.matcher.apply_anti_chaining_gate(..., enable_community_refinement=True)``
     plus component-level conflict enforcement (zero suffix/middle/temporal conflicts) and emits
     deterministic maximum-weight spanning trees (strict ``left < right``) across two audited strata:
     ``witness-public-mint-official-dedupe@v1`` (Tier 2C) and ``witness-public-mint-repeat-dedupe@v1`` (Tier 2D).

4. **Pinned Fail-Closed ``witness_public_mint_admissions.parquet`` & ``BulkRows`` Landing:**
   - Emits one ``internal_evidence_only`` admission receipt row per minted anchor ``witness_key``
     so Integrator 3's ``guards.py`` semi-join admits single-appearance public officials cleanly
     without weakening ``guard:judgement-pair-order`` or quarantine holds.
   - Streams all net-new entities, identifiers, labels, and L1 claims via ``landing_people.land_people_bulk``
     and DuckDB/Arrow (``tracemalloc < 50 MiB`` peak).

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
from refspec.spicyentities import KeyErrorDiagnostic

from spicyentities.acquisitions.ct_official_witnesses import (
    CT_RELEASE,
    PINNED_UPSTREAM_FILES as CT_ALL_UPSTREAM_PINS,
    CatalogReference,
    UpstreamPin,
    build_catalog_reference,
    extract_hearing_year,
    has_military_rank,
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
from spicyentities.bundles import Pins
from spicyentities.guards import PERSON_PRIMARY_ROLES, system_pattern
from spicyentities.landing import _sha16
from spicyentities.landing_people import PeopleLanding, empty_people_landing, land_people_bulk
from spicyentities.matcher import (
    MatcherConfig,
    PersonMatchInput,
    ProjectedPersonRecord,
    ScoredCandidatePair,
    SpicyDocsPersonsNormalizer,
    apply_anti_chaining_gate,
    project_person_record,
)
from spicyentities.precision import PostEstimateAuditEntry, make_json_audit_validator
from spicyentities.witness_v2 import MAX_TEMPORAL_GAP_YEARS

# --- Bundle identity, rulings, strata, and pin constants ------------------------------------------

BUNDLE_NAME = "WITNESS-PUBLIC-MINT"
TICKET_ID = "wave2b-witness-public-mint"
ACTOR = "witness-public-mint@v1"
DEFAULT_CREATED_AT = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)

SYSTEM_WITNESS = "ct_witness_appearance"
PRIMARY_ROLE_WITNESS = "hearing_witness"
PUBLIC_AUDIENCE = "publishable"
INTERNAL_AUDIENCE = "internal_evidence_only"
WITNESS_PUBLICATION_V3 = "owner-witness-publication@2026-12-08-v3"

METHOD_MINT = "witness-public-mint@v1"
METHOD_OFFICIAL_DEDUPE = "witness-public-mint-official-dedupe@v1"
METHOD_REPEAT_DEDUPE = "witness-public-mint-repeat-dedupe@v1"

GRADE_DEDUPE = "E4"
STRATUM_OFFICIAL_DEDUPE = f"person:{SYSTEM_WITNESS}~{SYSTEM_WITNESS}@{METHOD_OFFICIAL_DEDUPE}"
STRATUM_REPEAT_DEDUPE = f"person:{SYSTEM_WITNESS}~{SYSTEM_WITNESS}@{METHOD_REPEAT_DEDUPE}"

# Admission tier constants (matching `wave2_spec.md` Section 2.4).
TIER_2C_PUBLIC_OFFICIAL = "tier_2c_public_official"
TIER_2D_REPEAT_WITNESS = "tier_2d_repeat_witness"
TIER_2D_BIO_CORROBORATED = "tier_2d_bio_corroborated"
TIER_2E_INSTITUTIONAL_1H = "tier_2e_institutional_1h"

# Review-queue categories & rulings (Integrator 3 wires these into `rulings.py`).
CATEGORY_DIRTY_EXCLUDED = "witness-public-mint-dirty-excluded"
RULING_DIRTY_EXCLUDED = "witness-public-mint-dirty-excluded"
CATEGORY_COMMUNITY_CUT = "witness-public-mint-community-cut"
RULING_COMMUNITY_CUT = "witness-public-mint-community-cut"

WPM_RULING_SPECS: Mapping[str, tuple[str, str]] = {
    RULING_DIRTY_EXCLUDED: (
        "closed",
        "CT witness appearance carries a non-person, multi-person, document-heading, or embedded-PII name "
        "(Wave 2B witness-public-mint@v1): excluded without minting",
    ),
    RULING_COMMUNITY_CUT: (
        "held",
        "Intra-witness candidate merge cut by pure-Python Louvain/Leiden community, bridge, or conflict gate "
        "(Wave 2B witness-public-mint@v1): held split",
    ),
}

WPM_CATEGORY_RULINGS: Mapping[str, str] = {
    CATEGORY_DIRTY_EXCLUDED: RULING_DIRTY_EXCLUDED,
    CATEGORY_COMMUNITY_CUT: RULING_COMMUNITY_CUT,
}

# Only the 6 CT release Parquets are consumed by `witness_public_mint.py`.
PINNED_CT_UPSTREAM_FILES: tuple[UpstreamPin, ...] = tuple(
    pin for pin in CT_ALL_UPSTREAM_PINS if pin.family.startswith("ct-release-")
)

WPM_PIN_KEYS: Mapping[str, str] = {
    "receipts": "wit-public-mint-receipts",
    "people": "wit-public-mint-people",
    "memberships": "wit-public-mint-memberships",
    "dedupe_links": "wit-public-mint-dedupe-links",
    "admissions": "wit-public-mint-admissions",
    "held_candidates": "wit-public-mint-held",
}

OUTPUT_FILENAMES: Mapping[str, str] = {
    "people": "witness_public_mint_people.parquet",
    "memberships": "witness_public_mint_memberships.parquet",
    "dedupe_links": "witness_public_mint_dedupe_links.parquet",
    "admissions": "witness_public_mint_admissions.parquet",
    "held_candidates": "held_witness_candidates.parquet",
}

WPM_AUDIT_PIN_KEYS: Mapping[str, str] = {
    "official_dedupe_audit": "wit-public-mint-official-dedupe-audit",
    "repeat_dedupe_audit": "wit-public-mint-repeat-dedupe-audit",
}

AUDIT_FILENAMES: Mapping[str, str] = {
    "official_dedupe_audit": "wpm_official_dedupe_audit.json",
    "repeat_dedupe_audit": "wpm_repeat_dedupe_audit.json",
}

AUDIT_SAMPLE_SEED = "wave2b-witness-public-mint-audit-2026-12-08-v2"
AUDIT_SCHEMA_VERSION = "witness-public-mint-precision-audit@1"
AUDIT_OFFICIAL_DEDUPE_N = 75
AUDIT_REPEAT_DEDUPE_N = 100
AUDIT_SINGLE_OFFICIAL_SPOTCHECK_N = 30

# Digest-pinned from live WITNESS-PUBLIC-MINT Round 2 bundle + genuine 175-pair blind audit (2026-12-08).
OFFICIAL_DEDUPE_AUDIT_SHA256: str = "a1ed6af6ea53bbdc7af8a3fa5dac145387585c0c0b4124285019bbf86293646d"
REPEAT_DEDUPE_AUDIT_SHA256: str = "0438d8101220203ca8cba034abd0f019eb8b7a4b0f688bfb2d7f488db778de69"

AUDIT_PINNED_META: dict[str, dict[str, Any]] = {
    "official_dedupe_audit": {
        "stratum": STRATUM_OFFICIAL_DEDUPE,
        "evidence_pin": WPM_AUDIT_PIN_KEYS["official_dedupe_audit"],
        "N_h": 15064,
        "n": AUDIT_OFFICIAL_DEDUPE_N,
        "successes": 75,
        "census": False,
        "expected_sha256": OFFICIAL_DEDUPE_AUDIT_SHA256,
    },
    "repeat_dedupe_audit": {
        "stratum": STRATUM_REPEAT_DEDUPE,
        "evidence_pin": WPM_AUDIT_PIN_KEYS["repeat_dedupe_audit"],
        "N_h": 17462,
        "n": AUDIT_REPEAT_DEDUPE_N,
        "successes": 100,
        "census": False,
        "expected_sha256": REPEAT_DEDUPE_AUDIT_SHA256,
    },
}

# Temporal bounds: `MAX_TEMPORAL_GAP_YEARS = 20` pairwise (from `witness_v2`), 45y max component career span.
MAX_WITNESS_CAREER_SPAN_YEARS = 45
DEFAULT_FALLBACK_VALID_FROM = date(1995, 1, 1)

# Non-testifying witness types excluded globally (NULL witness_type is a normal testifying witness!).
EXCLUDED_WITNESS_TYPES: frozenset[str] = frozenset({
    "record_material",
    "statement_for_record",
    "member_statement",
})

# Tier 2C Public-Official eligibility criteria (matching `wave2_spec.md` Section 2.2).
PUBLIC_OFFICIAL_CT_ORG_KINDS: frozenset[str] = frozenset({
    "federal_agency",
    "government",
    "judicial",
    "congressional",
    "state_local_government",
    "tribal_or_native_american",
})
PUBLIC_OFFICIAL_WITNESS_TYPES: frozenset[str] = frozenset({
    "Government - Federal",
    "Government - State",
    "Government - Local",
})

# --- Explicit Arrow output schemas ----------------------------------------------------------------

# Exact 13-column schema from `wave2_spec.md` Section 2.4 (`guards.py` semi-join contract).
WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA: pa.Schema = pa.schema([
    pa.field("anchor_witness_key", pa.string(), nullable=False),
    pa.field("admission_tier", pa.string(), nullable=False),
    pa.field("admission_basis", pa.string(), nullable=False),
    pa.field("appearance_count", pa.int64(), nullable=False),
    pa.field("distinct_hearing_count", pa.int64(), nullable=False),
    pa.field("ct_org_kind", pa.string(), nullable=True),
    pa.field("primary_role", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("actor", pa.string(), nullable=False),
    pa.field("ruling", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
    pa.field("source_sha256", pa.string(), nullable=False),
])

WITNESS_PUBLIC_MINT_PEOPLE_SCHEMA: pa.Schema = pa.schema([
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
    pa.field("admission_tier", pa.string(), nullable=False),
    pa.field("admission_basis", pa.string(), nullable=False),
    pa.field("cluster_size", pa.int64(), nullable=False),
    pa.field("distinct_hearing_count", pa.int64(), nullable=False),
    pa.field("min_hearing_year", pa.int64(), nullable=True),
    pa.field("max_hearing_year", pa.int64(), nullable=True),
    pa.field("ct_org_kind", pa.string(), nullable=True),
    pa.field("locator", pa.string(), nullable=False),
])

WITNESS_PUBLIC_MINT_MEMBERSHIPS_SCHEMA: pa.Schema = pa.schema([
    pa.field("anchor_system", pa.string(), nullable=False),
    pa.field("anchor_identifier", pa.string(), nullable=False),
    pa.field("source_system", pa.string(), nullable=False),
    pa.field("source_identifier", pa.string(), nullable=False),
    pa.field("is_primary", pa.bool_(), nullable=False),
    pa.field("valid_from", pa.date32(), nullable=False),
    pa.field("valid_through", pa.date32(), nullable=True),
    pa.field("scrubbed_name", pa.string(), nullable=False),
    pa.field("admission_tier", pa.string(), nullable=False),
    pa.field("admission_basis", pa.string(), nullable=False),
    pa.field("hearing_key", pa.string(), nullable=False),
    pa.field("hearing_year", pa.int64(), nullable=True),
    pa.field("ct_org_kind", pa.string(), nullable=True),
    pa.field("locator", pa.string(), nullable=False),
])

WITNESS_PUBLIC_MINT_DEDUPE_LINKS_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("left_source_system", pa.string(), nullable=False),
    pa.field("left_source_identifier", pa.string(), nullable=False),
    pa.field("right_source_system", pa.string(), nullable=False),
    pa.field("right_source_identifier", pa.string(), nullable=False),
    pa.field("judgement", pa.string(), nullable=False),
    pa.field("evidence_grade", pa.string(), nullable=False),
    pa.field("method_version", pa.string(), nullable=False),
    pa.field("tier", pa.string(), nullable=False),
    pa.field("corroboration_basis", pa.string(), nullable=False),
    pa.field("audit_stratum", pa.string(), nullable=False),
    pa.field("match_weight", pa.float64(), nullable=False),
    pa.field("match_probability", pa.float64(), nullable=False),
    pa.field("left_name", pa.string(), nullable=False),
    pa.field("right_name", pa.string(), nullable=False),
    pa.field("left_org", pa.string(), nullable=True),
    pa.field("right_org", pa.string(), nullable=True),
    pa.field("left_position", pa.string(), nullable=True),
    pa.field("right_position", pa.string(), nullable=True),
    pa.field("left_year", pa.int64(), nullable=True),
    pa.field("right_year", pa.int64(), nullable=True),
    pa.field("year_gap", pa.int64(), nullable=True),
    pa.field("rationale", pa.string(), nullable=False),
    pa.field("locator", pa.string(), nullable=False),
])

HELD_WITNESS_CANDIDATES_SCHEMA: pa.Schema = pa.schema([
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

# Earlier bundles and subsequent passes share the original held schema.
# Keep the extra audit columns local to the pass that makes graph cuts.
_TRIGGER_FIELDS = (
    pa.field("trigger_left_witness_key", pa.string(), nullable=True),
    pa.field("trigger_right_witness_key", pa.string(), nullable=True),
    pa.field("trigger_left_hearing_date", pa.date32(), nullable=True),
    pa.field("trigger_right_hearing_date", pa.date32(), nullable=True),
    pa.field("trigger_left_year_basis", pa.string(), nullable=True),
    pa.field("trigger_right_year_basis", pa.string(), nullable=True),
)
_CUT_SCHEMA = pa.schema([*HELD_WITNESS_CANDIDATES_SCHEMA, *_TRIGGER_FIELDS])


def _held_with_triggers(rows: list[dict[str, Any]]) -> pa.Table:
    for row in rows:
        for column in _TRIGGER_FIELDS:
            row.setdefault(column.name, None)
    return _table_from_rows(rows, _CUT_SCHEMA)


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

# --- Hygiene, Trailing Credential Stripper & Org Normalization Patterns ---------------------------

_EMBEDDED_PII_RAW_RE = re.compile(
    r"(?i)(?:"
    r"@|"
    r"https?://|www\.|"
    r"\b\d{3}[-.\s]\d{3}[-.\s]\d{4}\b|"
    r"\b\d{3}-\d{2}-\d{4}\b|"
    r"\b\d{5,}\b|"
    r"\bP\.?\s*O\.?\s*BOX\b|"
    r"\b\d{1,5}\s+[A-Z0-9.'-]+\s+(?:STREET|ST\.?|AVENUE|AVE\.?|BOULEVARD|BLVD\.?|ROAD|RD\.?|DRIVE|DR\.?|LANE|LN\.?)\b"
    r")"
)

# Multi-person & document/org heading blocklist (NEVER bans bare "council" -> protects LaVerne Council!).
_MULTI_PERSON_RE = re.compile(
    r"(?i)(?:"
    r"\b(?:and|with|accompanied\s+by)\s+(?:the\s+hon\.?|hon\.?|mr\.?|mrs\.?|ms\.?|dr\.?|sen\.?|rep\.?|gen\.?|adm\.?|col\.?|maj\.?|lt\.?|capt\.?|cmdr\.?)\b"
    r"|\b(?:and|accompanied\s+by)\b"
    r"|&"
    r"|;\s*[A-Z][a-z]+\s+[A-Z][a-z]+"
    r")"
)

_DIRTY_DOC_ORG_RE = re.compile(
    r"(?i)(?:"
    r"\bsubcommittee\b|"
    r"\bstatements?\s+of\b|"
    r"\btestimony\s+of\b|"
    r"\bletter\s+from\b|"
    r"\breport\s+from\b|"
    r"\bprepared\s+statement\b|"
    r"\bopening\s+statement\b|"
    r"\bdissenting\s+statement\b|"
    r"\bsupplemental\s+statement\b|"
    r"\bpanel\s+\d|"
    r"\bwitnesses--continued\b|"
    r"\bbuilding\s+council\b|"
    r"\bveterans\s+council\b|"
    r"\bcouncil\s+(?:of|on)\b|"
    r"\bof\s+america\b|"
    r"\bport\s+of\b|"
    r"\bfor\s+the\b|"
    r"\bfor\s+our\b|"
    r"\bpartners\b|"
    r"\bbankers\b|"
    r"\bspace\s+transportation\b|"
    r"^(?:committee\s+on|department\s+of|office\s+of|nomination\s+of|pending\s+nominations?|accompanying\s+|federal\s+witnesses\b|local\s+witnesses\b|ranking\s+member\b|u\.?s\.?\s+(?:green|house|senate|department|chamber))\b|"
    r"\bto\s+be\s+(?:an?\s+|the\s+)?(?:administrator|assistant|associate|chair|chief|commissioner|controller|deputy|director|general|governor|inspector|judge|member|secretary|under)\b|"
    r"\bto\s+be\b|"
    r"\bnominations?\b|"
    r"^(?:dated|page|part\s+\d|article|articles|hearing\s+held|listening\s+session|resolution|memorandum|memo|report|table|chart|exhibit|appendix|attachment|internet\s+address|program\s+year|class\s+action|recommendations?\s+for|various|unknown|panel|witnesses?)\b|"
    r"\b(?:fact\s+sheet|resource\s+guide|hearing\s+held|members?\s+of\s+the\s+\d|congressman\s+of\s+the|senator\s+from|nominee\s+for|acting\s+assistant\s+secretary|chief\s+administrator|congressional\s+delegation)\b|"
    r"\b(?:report|memorandum|memo|article|articles|brochure|chart|table|agreement|settlement|minutes|transcript|schedule|agenda|statement|testimony|comments|remarks|briefing|summary|guide|plan|proposal|act|bill|resolution|treaty|nominations?|witnesses?)\s*$"
    r")"
)

# Shifted-column org rows where `position` starts with a legal entity suffix (e.g. "Inc.", "LLC ...")
# or carries a bullet splice ("Federal Aviation Administration •Heather Krause" / "<bullet>").
_SHIFTED_LEGAL_POS_RE = re.compile(
    r"(?i)^\s*(?:inc\.?|incorporated|llc|l\.l\.c\.|llp|l\.l\.p\.|corp\.?|corporation|"
    r"ltd\.?|limited|p\.?c\.?|pllc|l\.?p\.)(?:\b|$)"
)
_SHIFTED_BULLET_POS_RE = re.compile(r"(?i)(?:•|<bullet>)")

# Leading "INVITED - " / "Invited:" hearing-roster status prefix (stripped before honorific prefix stripping).
_LEADING_INVITED_RE = re.compile(r"(?i)^invited\s*[-–—:]\s*")

_ORG_ENTITY_NAME_RE = re.compile(
    r"(?i)\b(?:"
    r"association|coalition|corporation|company|inc\.|llc|llp|foundation|institute|"
    r"university|college|hospital|federation|commission|authority|administration|"
    r"department|agency|bureau|committee|board\s+of|center\s+for|chamber\s+of|"
    r"society\s+of|alliance|consortium|network|partnership|veterans\s+of\s+america|"
    r"farm\s+bureau|labor\s+union|workers\s+union|school\s+district|city\s+of|county\s+of|state\s+of|"
    r"leadership\s+council|industry\s+council|advisory\s+board|oversight\s+board|review\s+board|"
    r"research\s+service|accountability\s+office|accounting\s+office|american\s+legion|"
    r"trade\s+representative|veterans['’]?\s+homes|federal\s+sources|reflection\s+group|"
    r"mental\s+illness\s+research|property\s+trust"
    r")\b"
)

# Catches CT HTML parser title/place splices embedded BETWEEN given name and surname
# (e.g. "Douglas President Holtz-Eakin", "Gerald CEO Archipelago Putnam", "Bill CEO McQueary Henry",
# "Bob Principal Americas Cyber Leader Sydow", "Juan Carlos Senior Advisor Zarate",
# "Hilda Gay of Somerset Legg", "Mark of Canton Rey") while leaving real surnames at the END
# of a name ("Kathryn Judge", "Mara Mayor", "Wayne Justice", "LaVerne Council", "Charles A. Vice") untouched!
_EMBEDDED_MID_ROLE_RE = re.compile(
    r"^[A-Za-z.'-]{2,}(?:\s+[A-Za-z.'-]{1,12})?\s+"
    r"(?:"
    r"(?i:(?:(?:Adjunct|Associate|Assistant|Senior|Section|Vice|Co-?|Managing|Executive|Principal|Chief|Acting|Former|Deputy|General|National|Americas)\s+){0,2}"
    r"(?:President(?:-Elect)?|Director|Chairman|Chairwoman|Chair|Chief|Fellow|Professor|"
    r"Partner|Principal|Founder|CEO|CFO|COO|CTO|CIO|Member|Comptroller|Leader|Administrator|"
    r"Commissioner|Secretary|Advisor|Adviser|Counsel|Counselor|Attorney|Economist|"
    r"Manager|Officer|Analyst|Scientist|Engineer|Superintendent|Commandant)"
    r"(?:\s+[A-Za-z.'-]{2,}){0,4})"
    r"|of\s+[A-Z][a-zA-Z.'-]+(?:\s+[A-Z][a-zA-Z.'-]+)?"
    r")\s+"
    r"[A-Za-z][A-Za-z.'-]{1,}(?:\s+(?:Jr\.?|Sr\.?|II|III|IV))?$"
)

_TRAILING_TITLE_RE = re.compile(
    r"(?i)(?:\s*[–—-]\s*(?:Commander|Chief|Director|Chairman|Secretary|President)"
    r"|(?:\s+|\.)(?:Acting\s+Director|Deputy\s+Director|Chief\s+Actuary|Master\s+Sergeant|Commander|Director))\s*$"
)

_BAD_QUOTE_OR_PUNCT_RE = re.compile(r"``|''|[:;]|\"[^\"]*\s[^\"]*\"|<[^>]+>")

# Leading military rank / civic honorific prefixes stripped BEFORE normalizing display name.
_LEADING_PREFIX_RE = re.compile(
    r"^(?:"
    r"(?:(?:U\.?S\.?\s+)?(?:Air\s+Force|Army|Navy|Marine\s+Corps|Coast\s+Guard)\s+)?"
    r"(?:Lieutenant\s+General|Lt\.?\s*Gen\.?|LTG\.?|"
    r"Major\s+General|Maj\.?\s*Gen\.?|MG\b|"
    r"Brigadier\s+General|Brig\.?\s*Gen\.?|BG\b|BGen\.?|"
    r"General|Gen\.|Gen(?=\s+[A-Z])|"
    r"Vice\s+Admiral|Vice\s+Adm\.|VADM\.?|"
    r"Rear\s+Admiral(?:\s*\((?:Upper|Lower)\s+Half\))?|Rear\s+Adminral|Read\s+Admiral|Rear\s+Adm\.|RADM\.?|RDML\.?|"
    r"Admiral|Adm\.|ADM\b|"
    r"Lieutenant\s+Colonel|Lt\.?\s*Col\.?|LTC\.?|"
    r"Colonel|Col\.?(?=\s+[A-Z])|COL\b|"
    r"Lieutenant\s+Commander|Lt\.?\s*Cmdr\.?|"
    r"Commander|Cmdr\.|CDR\b|"
    r"Captain|Capt\.|CAPT\b|"
    r"Master\s+Chief\s+Special\s+Warfare\s+Operator(?:\s*\(SEAL\))?|"
    r"Master\s+Chief\s+Petty\s+Officer|Chief\s+Master\s+Sergeant|Master\s+Gunnery\s+Sergeant|"
    r"Master\s+Chief|Battalion\s+Chief|Section\s+Chief|Deputy\s+Chief|Acting\s+Comptroller|"
    r"Command\s+Sergeant\s+Major|Sergeant\s+Major|Sgt\.?\s*Maj\.?|"
    r"Sergeant\s+First\s+Class|First\s+Class|First\s+Sergeant|Master\s+Sergeant|Staff\s+Sergeant|Sergeant|Sgt\.|"
    r"Special\s+Agent(?:\s+in\s+Charge)?|"
    r"Attorney\s+General|"
    r"Maj\.|Major(?=\s+[A-Z][a-z]+\s+(?!Jr\.?$|Sr\.?$|II$|III$|IV$|V$)[A-Z])|"
    r"YN[123]|HM[123]|PO[123]|E-?[1-9]|"
    r"The\s+Most\s+Reverend|Most\s+Reverend|His\s+Excellency|"
    r"The\s+Honorable|Honorable|Hon\.|"
    r"Ambassador|Amb\.|Governor|Gov\.|Mayor|Judge|Justice|Sheriff|Reverend|Rev\.|"
    r"Professor|Prof\.|Doctor|Dr\.|Rabbi|Bishop|Pastor|Father|Fr\.|"
    r"(?:Chairman|Chairwoman|Chairperson|Managing\s+Director|Secretary|Director|Commissioner|Administrator|Supervisor|Chief|Officer|Manager)(?=\s+[A-Z][a-zA-Z.'-]+\s+[A-Z])|"
    r"Mr\.|Mrs\.|Ms\.|Miss)"
    r")(?:\s*\(Ret\.?\))?\s+",
    re.IGNORECASE,
)

# Parenthetical military/retirement tags stripped before trailing credential stripping.
_TRAILING_MIL_PAREN_RE = re.compile(
    r"\s*\(\s*(?:U\.?S\.?(?:A\.?F\.?|N\.?|M\.?C\.?|C\.?G\.?|A\.?R\.?|A\.?)|"
    r"Ret\.?|Retired|USAR|ANG|ARNG|SEAL|P)(?:[\s,./-]*(?:Ret\.?|Retired|U\.?S\.?A\.?F?\.?|U\.?S\.?N\.?|U\.?S\.?M\.?C\.?|U\.?S\.?C\.?G\.?|Army|Navy|Air\s+Force|Marines?))*\s*\)",
    re.IGNORECASE,
)

# Trailing academic/professional credentials & military branch/retirement suffixes (strict word boundaries!).
# Short 2-letter tokens that can collide with real surnames ("Ma", "Pe", "Pt") are stripped case-sensitively
# by `_TRAILING_CRED_UPPER_RE` below so "Fiona Ma" / "Yo-Yo Ma" are NEVER corrupted.
_TRAILING_CRED_RE = re.compile(
    r"(?:[\s,]+)(?:"
    r"Ph\.?\s*D\.?|Ed\.?\s*D\.?|M\.?\s*D\.?|J\.?\s*D\.?|D\.?\s*D\.?\s*S\.?|D\.?\s*V\.?\s*M\.?|"
    r"D\.?\s*O\.?|D\.?\s*P\.?\s*M\.?|D\.?\s*P\.?\s*T\.?|M\.?\s*P\.?\s*H\.?|M\.?\s*P\.?\s*P\.?|"
    r"M\.?\s*B\.?\s*A\.?|M\.?\s*S\.?\s*W\.?|M\.?\s*P\.?\s*A\.?|M\.?\s*S\.?\s*N\.?|"
    r"M\.?\s*H\.?\s*S\.?\s*A\.?|P\.?\s*W\.?\s*L\.?\s*F\.?|R\.?\s*E\.?\s*H\.?\s*S\.?|"
    r"R\.?\s*Ph\.?|L\.?\s*C\.?\s*S\.?\s*W\.?(?:-C)?|A\.?\s*I\.?\s*C\.?\s*P\.?|"
    r"F\.?\s*A\.?\s*C\.?\s*[SPC]\.?|F\.?\s*A\.?\s*A\.?\s*P\.?|"
    r"C\.?\s*P\.?\s*A\.?|C\.?\s*F\.?\s*A\.?|C\.?\s*C\.?\s*M\.?|P\.?\s*L\.?\s*S\.?|"
    r"L\.?\s*P\.?\s*N\.?|Pharm\.?\s*D\.?|Psy\.?\s*D\.?|Dr\.?\s*P\.?\s*H\.?|OB/GYN|Esq\.?|Esquire|"
    r"U\.?S\.?A\.?F\.?|U\.?S\.?N\.?|U\.?S\.?M\.?C\.?|U\.?S\.?C\.?G\.?|U\.?S\.?A\.?|USAR|USNR|"
    r"Retired|Ret\.?"
    r")\s*$",
    re.IGNORECASE,
)

# Case-sensitive ALL-CAPS short 2-letter credentials (only stripped when >= 2 name tokens remain before them!).
_TRAILING_CRED_UPPER_RE = re.compile(
    r"(?:[\s,]+)(?:M\.?\s*A\.?|M\.?\s*S\.?|P\.?\s*E\.?|P\.?\s*T\.?|R\.?\s*N\.?)\s*$"
)

_ORDINAL_SUFFIX_CLEAN_RE: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?i)\b2nd\b"), "II"),
    (re.compile(r"(?i)\b3rd\b"), "III"),
    (re.compile(r"(?i)\b4th\b"), "IV"),
)

_PAREN_NICK_RE = re.compile(r"\s*\([^)]*\)")
_QUOTE_SINGLE_WORD_RE = re.compile(r'\s*"[A-Za-z][A-Za-z.\'-]{0,20}"\s*')
_UNPAIRED_QUOTE_NICK_RE = re.compile(r'\s+["\u201c][A-Za-z][A-Za-z.\'-]{0,20}(?=\s+[A-Za-z])')

# --- Organization & Corroboration Normalization Constants -----------------------------------------

_ORG_LEGAL_SUFFIX_RE = re.compile(
    r"(?i)(?:,\s*|\s+)(?:inc\.?|incorporated|llc|l\.l\.c\.|llp|l\.l\.p\.|corp\.?|corporation|"
    r"co\.?|company|ltd\.?|limited|p\.?c\.?|p\.?a\.?|pllc|l\.p\.)$"
)
_ORG_TRAILING_LOC_RE = re.compile(
    r",\s*(?:[A-Z][a-zA-Z.\s]+,\s*(?:[A-Z]{2}|D\.?C\.?)|Washington,?\s*D\.?C\.?)\s*$"
)
_ORG_PAREN_ACRONYM_RE = re.compile(r"\s*\([A-Za-z0-9&.\-\s]{2,16}\)")

_ORG_STOP_TOKENS: frozenset[str] = frozenset({
    "the", "of", "for", "and", "in", "on", "at", "to", "by", "from", "with", "as",
    "a", "an", "us", "u", "s", "united", "states", "national", "american", "federal",
    "office", "department", "division", "bureau", "board", "committee", "commission",
    "council", "center", "institute", "foundation", "association", "society", "group",
    "service", "services", "program", "programs", "agency", "authority", "system",
    "systems", "policy", "public", "international", "global", "regional", "state",
    "city", "county", "inc", "llc", "llp", "corp", "co", "ltd", "former", "acting",
})

# Generic or overly broad org strings that NEVER corroborate on their own (without middle/sub-unit proof).
GENERIC_ORGS: frozenset[str] = frozenset({
    "", "none", "self", "retired", "citizen", "private citizen", "individual", "independent",
    "consultant", "attorney", "lawyer", "professor", "veteran", "student", "parent", "farmer",
    "congress", "u s congress", "united states congress", "senate", "u s senate",
    "united states senate", "house of representatives", "u s house of representatives",
    "united states house of representatives", "white house", "executive office of the president",
    "washington", "washington dc", "district of columbia", "dc",
    # All 50 US states (bare or "state of ...")
    "alabama", "alaska", "arizona", "arkansas", "california", "colorado", "connecticut",
    "delaware", "florida", "georgia", "hawaii", "idaho", "illinois", "indiana", "iowa",
    "kansas", "kentucky", "louisiana", "maine", "maryland", "massachusetts", "michigan",
    "minnesota", "mississippi", "missouri", "montana", "nebraska", "nevada", "new hampshire",
    "new jersey", "new mexico", "new york", "north carolina", "north dakota", "ohio",
    "oklahoma", "oregon", "pennsylvania", "rhode island", "south carolina", "south dakota",
    "tennessee", "texas", "utah", "vermont", "virginia", "west virginia", "wisconsin", "wyoming",
})

def _normalize_org_text(raw_org: str | None) -> str:
    """Core org text normalizer shared by `normalize_witness_org()` and `MEGA_ORG_STRINGS` construction."""
    s = " ".join(str(raw_org).split()) if raw_org is not None else ""
    if not s:
        return ""
    s = _ORG_TRAILING_LOC_RE.sub("", s)
    s = _ORG_PAREN_ACRONYM_RE.sub(" ", s)
    s = _ORG_LEGAL_SUFFIX_RE.sub("", s).strip()
    s = s.lower().replace("&", " and ")
    s = re.sub(r"\bu\.?\s*s\.?\b", "united states", s)
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    if s.startswith("the "):
        s = s[4:].strip()
    return s


# Mega-departments & military branches (100K+ personnel): require middle initial/name OR sub-unit/position overlap!
# Every entry is passed through `_normalize_org_text()` so zero dead `"u s ..."` entries can ever exist,
# and covers all 3 canonical forms ("united states department of X", "department of X", inverted CT "X department")
# for all 15 federal Cabinet departments + all 6 military branches.
_CABINET_DEPARTMENT_CORES: tuple[str, ...] = (
    "defense",
    "veterans affairs",
    "justice",
    "homeland security",
    "health and human services",
    "state",
    "agriculture",
    "interior",
    "the interior",
    "treasury",
    "the treasury",
    "commerce",
    "energy",
    "labor",
    "transportation",
    "education",
    "housing and urban development",
)

_MILITARY_BRANCH_CORES: tuple[str, ...] = (
    "army",
    "navy",
    "air force",
    "marine corps",
    "coast guard",
    "space force",
)

_RAW_MEGA_ORG_STRINGS: set[str] = {
    "dod", "usda", "doj", "dhs", "hhs", "va", "dos", "doi", "dot", "doe", "dol", "doc", "hud",
    "usaf", "usn", "usmc", "uscg", "ussf",
    "veterans affairs", "homeland security", "health and human services",
    "united states armed forces", "armed forces", "department of the armed forces",
    "united states marines", "marines",
}
for _dept in _CABINET_DEPARTMENT_CORES:
    _RAW_MEGA_ORG_STRINGS.add(f"department of {_dept}")
    _RAW_MEGA_ORG_STRINGS.add(f"united states department of {_dept}")
    _bare = _dept.removeprefix("the ").strip()
    _RAW_MEGA_ORG_STRINGS.add(f"{_bare} department")
    _RAW_MEGA_ORG_STRINGS.add(f"united states {_bare} department")
for _branch in _MILITARY_BRANCH_CORES:
    _RAW_MEGA_ORG_STRINGS.add(_branch)
    _RAW_MEGA_ORG_STRINGS.add(f"united states {_branch}")
    _RAW_MEGA_ORG_STRINGS.add(f"department of the {_branch}")
    _RAW_MEGA_ORG_STRINGS.add(f"united states department of the {_branch}")
    _RAW_MEGA_ORG_STRINGS.add(f"{_branch} department")

MEGA_ORG_STRINGS: frozenset[str] = frozenset(_normalize_org_text(s) for s in _RAW_MEGA_ORG_STRINGS if _normalize_org_text(s))

_SINGLE_WORD_US_STATES: tuple[str, ...] = (
    "alabama", "alaska", "arizona", "arkansas", "california", "colorado", "connecticut",
    "delaware", "florida", "georgia", "hawaii", "idaho", "illinois", "indiana", "iowa",
    "kansas", "kentucky", "louisiana", "maine", "maryland", "massachusetts", "michigan",
    "minnesota", "mississippi", "missouri", "montana", "nebraska", "nevada", "ohio",
    "oklahoma", "oregon", "pennsylvania", "tennessee", "texas", "utah", "vermont",
    "virginia", "washington", "wisconsin", "wyoming",
)

GENERIC_TOKEN_PAIRS: frozenset[frozenset[str]] = frozenset({
    frozenset({"air", "force"}),
    frozenset({"space", "force"}),
    frozenset({"credit", "union"}),
    frozenset({"credit", "unions"}),
    frozenset({"school", "law"}),
    frozenset({"medical", "center"}),
    frozenset({"health", "care"}),
    frozenset({"health", "system"}),
    frozenset({"indian", "health"}),
    frozenset({"health", "human"}),
    frozenset({"general", "inspector"}),
    frozenset({"environmental", "protection"}),
    frozenset({"emergency", "management"}),
    frozenset({"consumer", "protection"}),
    frozenset({"real", "estate"}),
    frozenset({"human", "rights"}),
    frozenset({"civil", "rights"}),
    frozenset({"public", "health"}),
    frozenset({"mental", "health"}),
    frozenset({"higher", "education"}),
    frozenset({"small", "business"}),
    frozenset({"law", "enforcement"}),
    frozenset({"police", "department"}),
    frozenset({"fire", "department"}),
    frozenset({"school", "district"}),
    frozenset({"state", "university"}),
    frozenset({"veterans", "affairs"}),
    frozenset({"homeland", "security"}),
    frozenset({"national", "guard"}),
    frozenset({"marine", "corps"}),
    frozenset({"coast", "guard"}),
    frozenset({"attorney", "general"}),
    frozenset({"district", "attorney"}),
    frozenset({"new", "york"}),
    frozenset({"los", "angeles"}),
    frozenset({"san", "francisco"}),
    frozenset({"san", "diego"}),
    frozenset({"san", "antonio"}),
    frozenset({"new", "orleans"}),
    frozenset({"new", "jersey"}),
    frozenset({"new", "mexico"}),
    frozenset({"new", "hampshire"}),
    frozenset({"north", "carolina"}),
    frozenset({"south", "carolina"}),
    frozenset({"north", "dakota"}),
    frozenset({"south", "dakota"}),
    frozenset({"west", "virginia"}),
    frozenset({"rhode", "island"}),
    frozenset({"las", "vegas"}),
    frozenset({"salt", "lake"}),
    frozenset({"kansas", "city"}),
    frozenset({"saint", "louis"}),
    frozenset({"fort", "worth"}),
    frozenset({"palm", "beach"}),
    frozenset({"orange", "county"}),
    frozenset({"cook", "county"}),
    frozenset({"king", "county"}),
    *(frozenset({st, "university"}) for st in _SINGLE_WORD_US_STATES),
})

_POSITION_STOP_TOKENS: frozenset[str] = frozenset({
    "the", "of", "for", "and", "in", "on", "at", "to", "by", "from", "with", "as",
    "a", "an", "us", "u", "s", "united", "states", "senior", "deputy", "assistant",
    "associate", "acting", "former", "chief", "executive", "vice", "president",
    "director", "chair", "chairman", "chairwoman", "chairperson", "member", "officer",
    "manager", "head", "lead", "special", "general", "counsel", "fellow", "professor",
    "secretary", "under", "principal", "staff", "advisor", "adviser", "representative",
    "dr", "mr", "ms", "hon", "office", "department", "division", "bureau", "committee",
    "board", "commission", "national", "federal", "state", "local", "public", "policy",
    "affairs", "operations", "management", "administration", "program", "programs",
    "service", "services", "center", "institute", "agency", "inc", "llc",
    "washington", "district", "columbia",
    # Exclude mega-department / military branch self-tokens so "U.S. Army" / "U.S. Space Force" never self-corroborate.
    "army", "navy", "marine", "marines", "corps", "force", "forces", "guard", "coast", "space",
    "defense", "veterans", "justice", "homeland", "security", "health", "human",
    "agriculture", "interior", "treasury", "commerce", "energy", "labor",
    "transportation", "education", "housing", "urban", "development", "military", "armed",
})

# Distinctive public-official / career roles that corroborate when combined with same state (or full middle).
_DISTINCTIVE_ROLE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("comptroller_general", re.compile(r"\bcomptroller\s+general\b", re.IGNORECASE)),
    ("surgeon_general", re.compile(r"\bsurgeon\s+general\b", re.IGNORECASE)),
    ("inspector_general", re.compile(r"\binspector\s+general\b", re.IGNORECASE)),
    ("attorney_general", re.compile(r"\battorney\s+general\b", re.IGNORECASE)),
    ("solicitor_general", re.compile(r"\bsolicitor\s+general\b", re.IGNORECASE)),
    ("postmaster_general", re.compile(r"\bpostmaster\s+general\b", re.IGNORECASE)),
    ("governor", re.compile(r"\b(?:lieutenant\s+)?governor\b", re.IGNORECASE)),
    ("mayor", re.compile(r"\bmayor\b", re.IGNORECASE)),
    ("secretary_of_state", re.compile(r"\bsecretary\s+of\s+state\b", re.IGNORECASE)),
    ("state_treasurer", re.compile(r"\b(?:state\s+)?treasurer\b", re.IGNORECASE)),
    ("insurance_commissioner", re.compile(r"\binsurance\s+commissioner\b", re.IGNORECASE)),
    ("police_chief", re.compile(r"\b(?:chief\s+of\s+police|police\s+chief|police\s+commissioner)\b", re.IGNORECASE)),
    ("sheriff", re.compile(r"\bsheriff\b", re.IGNORECASE)),
    ("district_attorney", re.compile(r"\b(?:district|prosecuting|county|city)\s+attorney\b", re.IGNORECASE)),
    ("tribal_leader", re.compile(r"\b(?:tribal|principal\s+chief|governor\s+of\s+the\s+pueblo|nation\s+chairman|nation\s+president)\b", re.IGNORECASE)),
    ("superintendent", re.compile(r"\bsuperintendent\b", re.IGNORECASE)),
    ("port_authority", re.compile(r"\bport\s+authority\b", re.IGNORECASE)),
    ("adjutant_general", re.compile(r"\badjutant\s+general\b", re.IGNORECASE)),
    ("chief_of_staff_mil", re.compile(r"\bchief\s+of\s+(?:staff\s+of\s+the\s+(?:army|air\s+force)|naval\s+operations)\b", re.IGNORECASE)),
    ("commandant", re.compile(r"\bcommandant\b", re.IGNORECASE)),
)

_CONSUMER_OR_GENERIC_EMAIL_DOMAINS: frozenset[str] = frozenset({
    "gmail.com", "yahoo.com", "hotmail.com", "outlook.com", "aol.com", "icloud.com",
    "me.com", "mac.com", "comcast.net", "verizon.net", "att.net", "msn.com", "live.com",
    "protonmail.com", "sbcglobal.net", "bellsouth.net", "cox.net", "earthlink.net",
    "mail.house.gov", "house.gov", "senate.gov",
})

_US_STATE_NAME_TO_CODE: Mapping[str, str] = {
    "alabama": "AL", "alaska": "AK", "arizona": "AZ", "arkansas": "AR", "california": "CA",
    "colorado": "CO", "connecticut": "CT", "delaware": "DE", "florida": "FL", "georgia": "GA",
    "hawaii": "HI", "idaho": "ID", "illinois": "IL", "indiana": "IN", "iowa": "IA",
    "kansas": "KS", "kentucky": "KY", "louisiana": "LA", "maine": "ME", "maryland": "MD",
    "massachusetts": "MA", "michigan": "MI", "minnesota": "MN", "mississippi": "MS", "missouri": "MO",
    "montana": "MT", "nebraska": "NE", "nevada": "NV", "new hampshire": "NH", "new jersey": "NJ",
    "new mexico": "NM", "new york": "NY", "north carolina": "NC", "north dakota": "ND", "ohio": "OH",
    "oklahoma": "OK", "oregon": "OR", "pennsylvania": "PA", "rhode island": "RI", "south carolina": "SC",
    "south dakota": "SD", "tennessee": "TN", "texas": "TX", "utah": "UT", "vermont": "VT",
    "virginia": "VA", "washington": "WA", "west virginia": "WV", "wisconsin": "WI", "wyoming": "WY",
    "district of columbia": "DC", "puerto rico": "PR", "guam": "GU", "virgin islands": "VI",
}
_VALID_STATE_CODES: frozenset[str] = frozenset(_US_STATE_NAME_TO_CODE.values())
_WASHINGTON_NON_WA_RE = re.compile(
    r"(?i)\b(?:washington,?\s*d\.?c\.?|george\s+washington|washington\s+(?:post|times|examiner|institute|legal|center|office|bureau|hospital|metro|area|university\s+in\s+st))\b"
)
_STATE_CODE_TAIL_RE = re.compile(r"(?:,\s*|\()([A-Z]{2})(?:\)|\s*$|\s+\d{5})")
_STATE_NAME_COMBINED_RE = re.compile(
    r"\b(" + "|".join(re.escape(k) for k in sorted(_US_STATE_NAME_TO_CODE, key=len, reverse=True)) + r")\b"
)
_STATE_WA_EXPLICIT_RE = re.compile(r"\b(?:state\s+of\s+washington|washington\s+state)\b")
_WASHINGTON_DC_RE = re.compile(r"\bWashington,?\s*D\.?C\.?\b", re.IGNORECASE)
_DISTINCTIVE_ROLES_COMBINED_RE = re.compile(
    "|".join(f"(?P<{label}>{rx.pattern})" for label, rx in _DISTINCTIVE_ROLE_PATTERNS),
    re.IGNORECASE,
)


# --- Data structures ------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CleanedWitnessName:
    """Result of hygiene checking, credential stripping, and PII validation on one witness ``name``."""

    raw_name: str
    display_name: str | None
    normalized: sdp.NormalizedPersonName | None
    quarantine_reason: str | None = None


@dataclass(frozen=True, slots=True)
class InternalDedupeSignal:
    """Strictly ``internal_evidence_only`` bio dedupe signals keyed by ``witness_key`` (never emitted publicly!)."""

    witness_key: str
    email_hmacs: frozenset[str]
    phone_hmacs: frozenset[str]
    address_hmacs: frozenset[str]
    orcids: frozenset[str]
    bar_admissions: frozenset[str]
    work_email_domains: frozenset[str]


@dataclass(slots=True)
class WitnessAppearance:
    """Normalized, hygiene-checked CT witness appearance record ready for intra-witness clustering."""

    witness_key: str
    person_key: str
    raw_name: str
    display_name: str
    normalized: sdp.NormalizedPersonName
    last_compact: str
    given_canon: str
    rank: str | None
    position: str | None
    organization: str | None
    on_behalf_of: str | None
    location: str | None
    witness_type: str | None
    ct_org_id: str | None
    ct_org_kind: str | None
    ct_org_name: str | None
    bridged_se_org_id: str | None
    norm_org: str
    org_tokens: frozenset[str]
    pos_tokens: frozenset[str]
    distinctive_roles: frozenset[str]
    state: str | None
    hearing_key: str
    hearing_year: int | None
    valid_from: date
    is_public_official: bool
    official_basis: str | None
    is_bio_corroborated: bool
    is_1h_institutional: bool
    signal: InternalDedupeSignal | None
    locator: str
    hearing_date: date | None = None
    year_basis: str = "unknown"


def _trigger_evidence(left: str | None, right: str | None, appearances: Mapping[str, WitnessAppearance]) -> dict:
    if left is None and right is None:
        return {}
    if not left or not right or left == right:
        raise ValueError("Incomplete witness conflict trigger")
    result = {}
    for side, key in (("left", left), ("right", right)):
        app = appearances[key]
        result[f"trigger_{side}_witness_key"] = key
        result[f"trigger_{side}_hearing_date"] = app.hearing_date
        result[f"trigger_{side}_year_basis"] = app.year_basis
    return result


@dataclass(frozen=True, slots=True)
class WitnessPublicMintBundle:
    """Verified ``WITNESS-PUBLIC-MINT`` acquisition bundle loaded from ``Pins`` or a local directory."""

    people: pa.Table
    memberships: pa.Table
    dedupe_links: pa.Table
    admissions: pa.Table
    held_candidates: pa.Table
    sources: frozenset[str]
    source_sha_by_table: Mapping[str, str]
    source_name_by_table: Mapping[str, str]
    audit_sha_by_name: Mapping[str, str]
    fetched_at: datetime


@dataclass(slots=True)
class WitnessPublicMintLanding:
    """Integrator-ready ``BulkRows`` landing + pinned admissions + judgements + L1 claims."""

    people_landing: PeopleLanding = field(default_factory=empty_people_landing)
    admissions: pa.Table = field(default_factory=lambda: _empty_table(WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA))
    claims_bulk: pa.Table = field(default_factory=lambda: _empty_table(BUNDLE_CLAIMS_SCHEMA))
    judgements: list[dict[str, Any]] = field(default_factory=list)
    held_queue: list[dict[str, Any]] = field(default_factory=list)
    held_decided: dict[str, str] = field(default_factory=dict)
    sources: frozenset[str] = field(default_factory=frozenset)
    stats: Counter[str] = field(default_factory=Counter)


# --- Small helpers --------------------------------------------------------------------------------


def _empty_table(schema: pa.Schema) -> pa.Table:
    return pa.table([pa.array([], type=f.type) for f in schema], schema=schema)


def _table_from_rows(rows: Sequence[Mapping[str, Any]], schema: pa.Schema) -> pa.Table:
    if not rows:
        return _empty_table(schema)
    arrays = [pa.array([row[f.name] for row in rows], type=f.type) for f in schema]
    return pa.table(arrays, schema=schema)


def _clean_str(val: Any) -> str:
    if val is None:
        return ""
    return str(val).strip()


def _parse_iso_timestamp(text: str | None) -> datetime:
    if not text:
        return DEFAULT_CREATED_AT
    parsed = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _receipt_bytes_match(exp: Mapping[str, Any], actual_len: int) -> bool:
    """Strictly verify receipt ``bytes`` field is an int matching ``actual_len`` (rejects ``None`` & ``bool``)."""
    raw_bytes = exp.get("bytes")
    return isinstance(raw_bytes, int) and not isinstance(raw_bytes, bool) and raw_bytes == actual_len


def _given_canon_sdp(token: str) -> str:
    if not token:
        return ""
    cands = sdp.canonical_given_names(token)
    if len(cands) == 1:
        return next(iter(cands))
    return token


# --- Hygiene, Trailing Credential Stripper & Zero-PII Name Cleaner --------------------------------


def _smart_title_case_if_all_caps(name: str) -> str:
    letters = [ch for ch in name if ch.isalpha()]
    if not letters:
        return name
    if sum(1 for ch in letters if ch.isupper()) / len(letters) < 0.85:
        return name
    parts = name.split()
    out: list[str] = []
    for tok in parts:
        up = tok.upper().rstrip(".,")
        if up in {"II", "III", "IV", "V", "VI", "JR", "SR"}:
            if up == "JR":
                out.append("Jr.")
            elif up == "SR":
                out.append("Sr.")
            else:
                out.append(up)
        elif len(up) == 1 and tok.endswith("."):
            out.append(up + ".")
        else:
            out.append(tok.title())
    return " ".join(out)


def _dedup_consecutive_name_tokens(text: str) -> str:
    """Collapse consecutive duplicated tokens caused by CT parser errors
    (e.g. 'Thomas S. Blanton Blanton' -> 'Thomas S. Blanton', 'Jainey Jainey Bavishi' -> 'Jainey Bavishi',
    'Edward R. Reese, Jr. Jr' -> 'Edward R. Reese, Jr.') while preserving 2-token names ('Hassan Hassan')
    and legitimate short repeated leading given names ('Chi Chi Wu').
    """
    toks = text.split()
    if len(toks) < 3:
        return text
    out: list[str] = []
    for idx, tok in enumerate(toks):
        if out:
            prev_key = re.sub(r"[^a-z]", "", out[-1].lower())
            cur_key = re.sub(r"[^a-z]", "", tok.lower())
            if prev_key and prev_key == cur_key:
                # Preserve short <=3-char repeated leading given names like "Chi Chi Wu".
                if idx == 1 and len(cur_key) <= 3 and "." not in tok and "." not in out[-1]:
                    out.append(tok)
                else:
                    continue
            else:
                out.append(tok)
        else:
            out.append(tok)
    return " ".join(out)


_NON_HUMAN_TWO_INITIAL: frozenset[str] = frozenset({
    "US", "UK", "UN", "EU", "DC", "NY", "CA", "TX", "FL", "PA", "MD", "VA", "PH", "DR", "MR",
    "MS", "ST", "PE", "RN", "JD", "DO", "OD", "MA", "BA", "BS",
})


_TWO_INITIAL_GIVEN_RE = re.compile(
    r"^([A-Z])\.?\s*([A-Z])\.?\s+(?:[A-Z][a-z'’-]{2,}|(?:Mc|Mac|O['’]|De|La|Van|Von)[A-Z][a-z]+)"
    r"(?:\s+(?:Jr\.?|Sr\.?|II|III|IV))?$"
)


def leading_initials(name: str) -> str | None:
    """Recognize a pair of initials for screening only. Keep the source spelling."""
    match = _TWO_INITIAL_GIVEN_RE.fullmatch(name)
    return "".join(match.groups()) if match else None


@dataclass(frozen=True)
class EmployerEvidence:
    repeated: frozenset[str] = frozenset()
    reversed_listings: frozenset[str] = frozenset()

    def exclusions(self, witness_key: str, name: str | None) -> frozenset[str]:
        if witness_key in self.reversed_listings:
            return self.repeated | {_clean_str(name).lower().rstrip(".")}
        return self.repeated


def supported_employers(witnesses: Path, organizations: Path | None = None) -> EmployerEvidence:
    """Only independent speakers at different hearings support a global employer exclusion.

    The mirror of a person and employer within one hearing can identify a
    reversed listing locally. Representing someone never proves employment.
    """
    with duckdb.connect() as con:
        columns = set(con.read_parquet(str(witnesses)).columns)
        if not {"organization", "name", "witness_key", "position"} <= columns:
            return EmployerEvidence()
        ids = [f"nullif(trim(cast({key} as varchar)), '')" for key in ("event_id", "package_id") if key in columns]
        if not ids:
            return EmployerEvidence()
        active = "WHERE superseded_by IS NULL" if "superseded_by" in columns else ""
        con.execute(f"""
            CREATE TEMP TABLE listings AS
            SELECT witness_key, coalesce({', '.join(ids)}) hearing, lower(trim(organization)) employer,
                   nullif(lower(trim(name)), '') speaker, trim(position) job
            FROM read_parquet(?) {active}
        """, [str(witnesses)])
        repeated = con.execute("""
            SELECT employer FROM listings
            WHERE length(employer) >= 4 AND hearing IS NOT NULL AND speaker IS NOT NULL
              AND NOT regexp_matches(speaker, '(^| )(of|for|inc|association|consortium|council|llc)( |$)')
            GROUP BY employer HAVING count(DISTINCT hearing) >= 2 AND count(DISTINCT speaker) >= 2
        """).fetchall()
        reversed_rows = con.execute("""
            SELECT a.witness_key FROM listings a JOIN listings b
              ON a.hearing = b.hearing AND lower(a.job) = b.speaker
              AND (a.speaker = b.employer OR a.speaker = lower(b.job))
            WHERE a.witness_key <> b.witness_key AND nullif(a.employer, '') IS NULL
              AND nullif(b.employer, '') IS NOT NULL AND a.speaker <> lower(a.job)
        """).fetchall()
        # A name in the position field and an empty employer can also
        # indicate an inversion. Test these two signals on this row only.
        if organizations is not None:
            reversed_rows += con.execute("""
                SELECT a.witness_key FROM listings a
                SEMI JOIN read_parquet(?) b ON rtrim(a.speaker, '.') = rtrim(lower(trim(b.display_name)), '.')
                WHERE nullif(a.employer, '') IS NULL
                  AND regexp_full_match(a.job, '[A-Z][a-zA-Z-]+ [A-Z][a-zA-Z-]+')
                  AND NOT regexp_matches(lower(a.job), 'president|chief|officer|manager|director|consultant|counsel|secretary|senator|member|judge|chair|advisor|professor')
            """, [str(organizations)]).fetchall()
    return EmployerEvidence(frozenset(row[0].rstrip(".") for row in repeated), frozenset(row[0] for row in reversed_rows))


def clean_witness_name(raw_name: str | None) -> CleanedWitnessName:
    """Apply strict dirty/org/multi-person/PII hygiene checks and trailing credential stripping
    BEFORE ``spicy_docs_persons.normalize_person_name()``.

    Preserves real witnesses such as ``Annette Parker Ed. D.`` (strips ``Ed. D.`` -> ``Annette Parker``)
    and ``LaVerne Council`` (never bans bare ``"council"``), while refusing embedded PII, multi-person
    rows, org strings, document headings, and unnormalizable/initial-only/single-token names.
    """
    raw = _clean_str(raw_name)
    if not raw:
        return CleanedWitnessName(raw_name="", display_name=None, normalized=None, quarantine_reason="blank_name")

    if _EMBEDDED_PII_RAW_RE.search(raw):
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason="embedded_pii_or_url",
        )

    if _BAD_QUOTE_OR_PUNCT_RE.search(raw):
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason="dirty_punctuation_or_multi_person",
        )

    if _MULTI_PERSON_RE.search(raw):
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason="multi_person_name",
        )

    if _DIRTY_DOC_ORG_RE.search(raw):
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason="dirty_document_or_org_heading",
        )

    # Strip leading "INVITED - " roster tag, parenthetical military/retirement suffixes, and trailing footnotes.
    cleaned = _LEADING_INVITED_RE.sub("", raw).strip()
    cleaned = _TRAILING_MIL_PAREN_RE.sub("", cleaned).strip()
    cleaned = re.sub(r",?\s*\bOB/GYN\b\.?", "", cleaned, flags=re.IGNORECASE).strip()

    if "/" in cleaned:
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason="dirty_slash_in_name",
        )

    # Strip leading military rank / civic honorific prefixes iteratively (max 3 passes).
    for _ in range(3):
        nxt = _LEADING_PREFIX_RE.sub("", cleaned).strip()
        if nxt == cleaned or not nxt:
            break
        cleaned = nxt

    # Strip trailing footnote markers (*, †, ‡) and parenthetical notes before credential stripping.
    cleaned = _PAREN_NICK_RE.sub("", cleaned).strip().rstrip("*†‡ ")

    # Strip trailing credentials & military branch/retirement tokens iteratively (max 6 passes).
    # Short 2-letter uppercase credentials (MA, MS, PE, PT, RN) are stripped case-sensitively ONLY when
    # at least 2 name tokens remain before them so surnames like "Fiona Ma" are never harmed.
    for _ in range(6):
        nxt = _TRAILING_CRED_RE.sub("", cleaned).strip().rstrip(",*†‡ ").strip()
        if nxt == cleaned:
            if m_up := _TRAILING_CRED_UPPER_RE.search(cleaned):
                cand = cleaned[: m_up.start()].strip().rstrip(",").strip()
                if len(cand.split()) >= 2:
                    nxt = cand
        if nxt == cleaned or not nxt:
            break
        cleaned = nxt

    # Convert ordinal generational suffixes (2nd -> II, 3rd -> III, 4th -> IV) before zero-digit gate.
    for rx, rep in _ORDINAL_SUFFIX_CLEAN_RE:
        cleaned = rx.sub(rep, cleaned)

    # Strip trailing titles (`– Commander`, `Acting Director`, `.Deputy Director`) when 2+ name tokens remain.
    if m_tt := _TRAILING_TITLE_RE.search(cleaned):
        candidate_trim = cleaned[: m_tt.start()].strip()
        if len(candidate_trim.split()) >= 2:
            cleaned = candidate_trim

    # Strip quoted single-word nicknames (`J.E. "Eddie" Guerra`, `Withelma "T" Ortiz`, `Len “Loni” Anderson`)
    # and broken unpaired-quote nicknames (`Michael "Mac McCurry` -> `Michael McCurry`).
    cleaned = _QUOTE_SINGLE_WORD_RE.sub(" ", cleaned)
    cleaned = re.sub(r'\s*[\u201c\u201d][A-Za-z][A-Za-z.\'-]{0,20}[\u201c\u201d]\s*', " ", cleaned)
    if (cleaned.count('"') % 2 == 1) or ("\u201c" in cleaned and "\u201d" not in cleaned):
        cleaned = _UNPAIRED_QUOTE_NICK_RE.sub("", cleaned)
    cleaned = cleaned.replace('"', "").replace("\u201c", "").replace("\u201d", "")
    cleaned = re.sub(r"\s+", " ", cleaned).strip().strip(",.-–—*†‡ ")
    cleaned = _dedup_consecutive_name_tokens(cleaned)

    if not cleaned:
        return CleanedWitnessName(raw_name=raw, display_name=None, normalized=None, quarantine_reason="empty_after_strip")

    # Reject single-token names (including hyphenated surnames like "Corrigan-Curay") BEFORE sdp!
    if " " not in cleaned:
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason="single_token_name",
        )

    if _EMBEDDED_MID_ROLE_RE.match(cleaned):
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason="embedded_role_in_name",
        )

    if re.search(r"\d", cleaned):
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason="digits_in_cleaned_name",
        )

    if _DIRTY_DOC_ORG_RE.search(cleaned) or _ORG_ENTITY_NAME_RE.search(cleaned):
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason="org_or_doc_string_in_name",
        )

    if len(cleaned) > 65 or len(cleaned.split()) > 6:
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason="excessive_name_length",
        )

    if sdp.is_non_person_or_error_name(cleaned):
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason="sdp_non_person_or_error",
        )

    norm = sdp.normalize_person_name(cleaned)
    if norm.is_non_person:
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason="sdp_non_person_parsed",
        )
    if not norm.effective_given or not norm.last or len(norm.last) < 2:
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason="incomplete_given_or_last",
        )
    if norm.is_initial_only_given or leading_initials(cleaned) in _NON_HUMAN_TWO_INITIAL:
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason="initial_only_given_name",
        )

    display = _smart_title_case_if_all_caps(cleaned)
    display = re.sub(r"\s+", " ", display).strip().strip(",")
    try:
        assert_no_emitted_pii(display, context="witness_public_mint_name")
    except ValueError:
        return CleanedWitnessName(
            raw_name=raw,
            display_name=None,
            normalized=None,
            quarantine_reason="failed_zero_pii_assertion",
        )

    return CleanedWitnessName(raw_name=raw, display_name=display, normalized=norm, quarantine_reason=None)


# --- Organization, Role & State Feature Extraction ------------------------------------------------


def normalize_witness_org(raw_org: str | None) -> str:
    """Normalize a witness organization string for corroborated matching (strips legal suffixes & city/state tails)."""
    s = _normalize_org_text(raw_org)
    if not s:
        return ""
    if s.startswith("state of ") and s[9:].strip() in GENERIC_ORGS:
        return s[9:].strip()
    if s.startswith("commonwealth of ") and s[16:].strip() in GENERIC_ORGS:
        return s[16:].strip()
    if s.startswith("of ") and s[3:].strip() in GENERIC_ORGS:
        return s[3:].strip()
    return s


def _distinctive_org_tokens(norm_org: str) -> frozenset[str]:
    if not norm_org or norm_org in GENERIC_ORGS or norm_org in MEGA_ORG_STRINGS:
        return frozenset()
    toks = {t for t in norm_org.split() if len(t) >= 3 and t not in _ORG_STOP_TOKENS and not t.isdigit()}
    if len(toks) == 2 and frozenset(toks) in GENERIC_TOKEN_PAIRS:
        return frozenset()
    return frozenset(toks)


def _distinctive_position_tokens(position: str | None, org: str | None) -> frozenset[str]:
    text = f"{position or ''} {org or ''}".lower()
    text = re.sub(r"[^a-z]+", " ", text)
    return frozenset(t for t in text.split() if len(t) >= 4 and t not in _POSITION_STOP_TOKENS)


def _extract_distinctive_roles(position: str | None, org: str | None) -> frozenset[str]:
    text = f"{position or ''} {org or ''}"
    if not text.strip():
        return frozenset()
    found: set[str] = set()
    for m in _DISTINCTIVE_ROLES_COMBINED_RE.finditer(text):
        if m.lastgroup:
            found.add(m.lastgroup)
    return frozenset(found)


def extract_witness_state(
    location: str | None,
    organization: str | None,
    position: str | None,
) -> str | None:
    """Extract canonical 2-letter US state code with strict ``Washington, DC`` / ``George Washington`` guard."""
    for idx, field_text in enumerate((location, organization, position)):
        txt = _clean_str(field_text)
        if not txt:
            continue
        cleaned = _WASHINGTON_NON_WA_RE.sub(" ", txt)
        if idx == 0 and _WASHINGTON_DC_RE.search(txt):
            return "DC"
        m = _STATE_CODE_TAIL_RE.search(cleaned)
        if m and m.group(1) in _VALID_STATE_CODES:
            return m.group(1)
        low = re.sub(r"[^a-z]+", " ", cleaned.lower()).strip()
        for sm in _STATE_NAME_COMBINED_RE.finditer(low):
            name = sm.group(1)
            if name == "washington" and idx > 0:
                if _STATE_WA_EXPLICIT_RE.search(low):
                    return "WA"
                continue
            return _US_STATE_NAME_TO_CODE[name]
    return None


def classify_public_official(
    ct_org_kind: str | None,
    witness_type: str | None,
    rank: str | None,
    raw_name: str,
) -> tuple[bool, str | None]:
    """Return ``(is_public_official, admission_basis)`` for Tier 2C eligibility."""
    if ct_org_kind in PUBLIC_OFFICIAL_CT_ORG_KINDS:
        return True, f"ct_org_kind:{ct_org_kind}"
    if has_military_rank(rank, raw_name):
        return True, "military_rank"
    if witness_type in PUBLIC_OFFICIAL_WITNESS_TYPES:
        return True, f"witness_type:{witness_type}"
    return False, None


# --- Internal Dedupe Signals & Stream 2A Exclusions Loaders ---------------------------------------


def load_internal_dedupe_signals(signals_path: Path | None) -> dict[str, InternalDedupeSignal]:
    """Load strictly ``internal_evidence_only`` bio dedupe signals keyed by ``witness_key``.

    Feature values (HMACs, work email domains, ORCIDs) are NEVER copied into any public output column
    or judgement rationale.
    """
    if signals_path is None or not signals_path.is_file():
        return {}
    tbl = pq.read_table(signals_path)
    out: dict[str, InternalDedupeSignal] = {}
    for row in tbl.to_pylist():
        wk = _clean_str(row.get("witness_key"))
        if not wk:
            continue
        domains = frozenset(
            d.strip().lower()
            for d in (row.get("work_email_domains") or ())
            if d and d.strip().lower() not in _CONSUMER_OR_GENERIC_EMAIL_DOMAINS
            and not d.strip().lower().endswith(".gov")
        )
        eh = frozenset(str(x).strip() for x in (row.get("email_hmacs") or ()) if x and str(x).strip())
        ph = frozenset(str(x).strip() for x in (row.get("phone_hmacs") or ()) if x and str(x).strip())
        ah = frozenset(str(x).strip() for x in (row.get("address_hmacs") or ()) if x and str(x).strip())
        orc = frozenset(str(x).strip() for x in (row.get("orcids") or ()) if x and str(x).strip())
        bars = frozenset(str(x).strip().lower() for x in (row.get("bar_admissions") or ()) if x and str(x).strip())
        prev = out.get(wk)
        if prev is None:
            out[wk] = InternalDedupeSignal(wk, eh, ph, ah, orc, bars, domains)
        else:
            out[wk] = InternalDedupeSignal(
                wk,
                prev.email_hmacs | eh,
                prev.phone_hmacs | ph,
                prev.address_hmacs | ah,
                prev.orcids | orc,
                prev.bar_admissions | bars,
                prev.work_email_domains | domains,
            )
    return out


def load_witness_links_v2_keys(links_dir: Path | None) -> frozenset[str]:
    """Load all ``witness_key`` values already linked by Stream 2A ``WITNESS-LINKS-V2`` (if materialized)."""
    if links_dir is None:
        return frozenset()
    root = Path(links_dir).expanduser().resolve()
    out_dir = root / "out"
    if not (root / "RECEIPTS.json").is_file() or not out_dir.is_dir():
        return frozenset()
    wks: set[str] = set()
    for pfile in sorted(out_dir.glob("*.parquet")):
        schema = pq.read_schema(pfile)
        if "witness_key" not in schema.names:
            continue
        col = pq.read_table(pfile, columns=["witness_key"])["witness_key"].to_pylist()
        wks.update(str(v).strip() for v in col if v and str(v).strip())
    return frozenset(wks)


def load_challenge_negatives(challenge_path: Path | None) -> frozenset[tuple[tuple[str, str], tuple[str, str]]]:
    """Load known person negative pairs from ``evaluation/challenge.jsonl`` (when provided)."""
    if challenge_path is None or not challenge_path.is_file():
        return frozenset()
    negs: set[tuple[tuple[str, str], tuple[str, str]]] = set()
    for line in challenge_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        item = json.loads(line)
        if item.get("entity_kind") == "person" and item.get("expected") == "different":
            left = (str(item["left"]["system"]).lower(), str(item["left"]["id"]))
            right = (str(item["right"]["system"]).lower(), str(item["right"]["id"]))
            negs.add((left, right) if left <= right else (right, left))
    return frozenset(negs)


# --- Pairwise Intra-Witness Corroboration, Scoring & Spanning Forest ------------------------------


def _corroborate_and_score_pair(
    u: WitnessAppearance,
    v: WitnessAppearance,
    *,
    catalog_ref: CatalogReference | None,
) -> tuple[float, str] | None:
    """Return ``(match_weight, corroboration_basis)`` if ``(u, v)`` is a valid corroborated intra-witness
    merge candidate, or ``None`` if forbidden or uncorroborated (NEVER name-only!).
    """
    if u.last_compact != v.last_compact or not u.last_compact:
        return None

    un, vn = u.normalized, v.normalized
    # Given-name compatibility (exact or nickname; NO single-letter initial matching).
    exact_given = un.effective_given == vn.effective_given
    if not exact_given:
        if not sdp.given_names_compatible(
            un.effective_given,
            vn.effective_given,
            allow_nicknames=True,
            allow_initial=False,
        ):
            return None

    # Protect `F. Middle Last` first-initial conflicts (`J. Robert Smith` vs `T. Robert Smith`).
    if len(un.first) == 1 and len(vn.first) == 1 and un.first != vn.first:
        return None
    if len(un.first) == 1 and len(vn.first) > 1 and vn.first == un.effective_given:
        pass  # `J. Robert Smith` <-> `Robert Smith` is compatible.
    elif len(un.first) == 1 and len(vn.first) > 1 and vn.first[0] != un.first:
        return None
    if len(vn.first) == 1 and len(un.first) > 1 and un.first == vn.effective_given:
        pass
    elif len(vn.first) == 1 and len(un.first) > 1 and un.first[0] != vn.first:
        return None

    # Hard middle-name and generational-suffix guards.
    if sdp.middle_names_conflict(un.middle, vn.middle, allow_nicknames=True):
        return None
    if sdp.suffixes_conflict(un.suffix, vn.suffix):
        return None

    # Pairwise temporal bound (`MAX_TEMPORAL_GAP_YEARS = 20`) + suffix asymmetry father/son guard.
    year_gap: int | None = None
    if u.hearing_year is not None and v.hearing_year is not None:
        year_gap = abs(u.hearing_year - v.hearing_year)
        if year_gap > MAX_TEMPORAL_GAP_YEARS:
            return None
        if bool(un.suffix) != bool(vn.suffix) and {un.suffix, vn.suffix} <= {"", "sr", "jr"} and year_gap > 10:
            return None

    # Same-hearing guard: if two un-superseded rows appear in the exact same hearing, require identical
    # exact given name AND identical non-empty org (prevents merging father/son testifying together!).
    if u.hearing_key == v.hearing_key:
        if not (exact_given and u.norm_org and u.norm_org == v.norm_org and u.norm_org not in GENERIC_ORGS):
            return None

    # Evaluate middle-name match strength.
    same_full_middle = bool(
        un.middle
        and vn.middle
        and len(un.middle) >= 3
        and un.middle == vn.middle
    )
    same_mid_initial = bool(
        un.middle_initial
        and vn.middle_initial
        and un.middle_initial == vn.middle_initial
    )
    shared_pos_tokens = u.pos_tokens & v.pos_tokens
    shared_roles = u.distinctive_roles & v.distinctive_roles
    same_non_dc_state = bool(u.state and v.state and u.state == v.state and u.state != "DC")
    same_any_state = bool(u.state and v.state and u.state == v.state)

    # Evaluate independent non-name corroboration cues in descending strength order.
    basis: str | None = None
    corrob_weight = 0.0

    # Cue 1: Internal bio dedupe signals (exact HMAC/ORCID/bar admission match; zero signal value emitted!).
    if u.signal is not None and v.signal is not None:
        if (
            (u.signal.email_hmacs & v.signal.email_hmacs)
            or (u.signal.phone_hmacs & v.signal.phone_hmacs)
            or (u.signal.address_hmacs & v.signal.address_hmacs)
            or (u.signal.orcids & v.signal.orcids)
            or (u.signal.bar_admissions & v.signal.bar_admissions)
        ):
            basis = "corroborated_bio_signal"
            corrob_weight = 10.0

    # Pre-normalize CT org names on BOTH sides so mega-departments & generic orgs are checked symmetrically.
    u_ct_norm = normalize_witness_org(u.ct_org_name)
    v_ct_norm = normalize_witness_org(v.ct_org_name)
    both_orgs_mega = (
        u.norm_org in MEGA_ORG_STRINGS
        or v.norm_org in MEGA_ORG_STRINGS
        or u_ct_norm in MEGA_ORG_STRINGS
        or v_ct_norm in MEGA_ORG_STRINGS
    )
    both_orgs_generic = (
        u.norm_org in GENERIC_ORGS
        or v.norm_org in GENERIC_ORGS
        or u_ct_norm in GENERIC_ORGS
        or v_ct_norm in GENERIC_ORGS
    )
    has_role_or_middle = bool(
        same_mid_initial or same_full_middle or len(shared_pos_tokens) >= 1 or bool(shared_roles)
    )

    # Cue 2: Same CT `org_id` (mega-departments require middle match OR sub-unit/position overlap!).
    if basis is None and u.ct_org_id and u.ct_org_id == v.ct_org_id:
        if not both_orgs_generic:
            if not both_orgs_mega:
                basis = "same_ct_org"
                corrob_weight = 7.0
            elif has_role_or_middle:
                basis = "same_mega_org_with_role_or_middle"
                corrob_weight = 6.5

    # Cue 3: Exact normalized non-generic organization string match.
    if basis is None and u.norm_org and len(u.norm_org) >= 5 and u.norm_org == v.norm_org:
        if not both_orgs_generic:
            if not both_orgs_mega:
                basis = "exact_norm_org"
                corrob_weight = 7.0
            elif has_role_or_middle:
                basis = "exact_mega_org_with_role_or_middle"
                corrob_weight = 6.5

    # Cue 4: High-Jaccard distinctive org token overlap (>= 2 core tokens, Jaccard >= 0.65, non-generic pair).
    # When only 2 core tokens overlap across different `ct_org_kind` values (e.g. nonprofit vs federal agency),
    # require shared middle initial/name or an INDEPENDENT distinctive position/role token outside `shared_ot`.
    if basis is None and u.org_tokens and v.org_tokens:
        shared_ot = u.org_tokens & v.org_tokens
        if len(shared_ot) >= 2 and frozenset(shared_ot) not in GENERIC_TOKEN_PAIRS:
            has_indep_corrob = bool(
                same_mid_initial
                or same_full_middle
                or bool(shared_roles)
                or len(shared_pos_tokens - shared_ot) >= 1
            )
            if len(shared_ot) == 2 and u.ct_org_kind != v.ct_org_kind and not has_indep_corrob:
                pass
            else:
                union_ot = u.org_tokens | v.org_tokens
                jacc = len(shared_ot) / len(union_ot)
                if jacc >= 0.65 or (len(shared_ot) >= 3 and (shared_ot == u.org_tokens or shared_ot == v.org_tokens)):
                    basis = "org_token_overlap"
                    corrob_weight = 6.5

    # Cue 5: Bridged live federal agency lineage (requires middle match OR sub-unit/position overlap!).
    if basis is None and catalog_ref is not None and u.bridged_se_org_id and v.bridged_se_org_id:
        rel = catalog_ref.org_lineage_relation(u.bridged_se_org_id, v.bridged_se_org_id)
        if rel is not None and (same_mid_initial or same_full_middle or len(shared_pos_tokens) >= 1 or bool(shared_roles)):
            basis = f"bridged_agency_{rel}"
            corrob_weight = 6.0 if rel == "exact" else 4.5

    # Cue 6: Same work email domain from Stream 1A internal bio signals.
    if basis is None and u.signal is not None and v.signal is not None:
        if u.signal.work_email_domains & v.signal.work_email_domains:
            basis = "corroborated_work_domain"
            corrob_weight = 6.0

    # Cue 7: Exact given + matching full spelled-out middle name (len >= 3) + career/state/role/temporal corroboration.
    if basis is None and exact_given and same_full_middle:
        if same_non_dc_state or bool(shared_roles) or len(shared_pos_tokens) >= 1 or (
            u.ct_org_kind is not None and u.ct_org_kind == v.ct_org_kind and (year_gap is None or year_gap <= 10)
        ):
            basis = "full_middle_corroborated"
            corrob_weight = 5.5

    # Cue 8: Same state (or matching official title like Comptroller General) + distinctive public-official role.
    if basis is None and shared_roles and exact_given:
        if "comptroller_general" in shared_roles or "surgeon_general" in shared_roles or "postmaster_general" in shared_roles:
            basis = "unique_federal_office_title"
            corrob_weight = 6.5
        elif same_non_dc_state and (year_gap is None or year_gap <= 15):
            basis = "state_and_official_role"
            corrob_weight = 5.0
        elif same_any_state and same_mid_initial and (year_gap is None or year_gap <= 15):
            basis = "state_role_and_middle"
            corrob_weight = 5.0

    if basis is None:
        return None

    # Compute transparent Fellegi-Sunter-style log-odds weight (flat within [0..20y] so single careers never
    # split artificially into early/late temporal sub-communities).
    weight = 8.0 if exact_given else 6.5
    if same_full_middle:
        weight += 3.5
    elif same_mid_initial:
        weight += 1.0
    if un.suffix and un.suffix == vn.suffix:
        weight += 1.5
    weight += corrob_weight
    if len(shared_pos_tokens) >= 2:
        weight += 0.5

    return weight, basis


def _max_weight_spanning_forest(
    nodes: Sequence[str],
    edges: Mapping[tuple[str, str], tuple[float, Any]],
) -> list[tuple[tuple[str, str], Any]]:
    """Deterministic Kruskal maximum-weight spanning forest over canonical ``(u < v)`` edges."""
    parent = {n: n for n in nodes}

    def find(x: str) -> str:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    ranked = sorted(edges.items(), key=lambda item: (-item[1][0], item[0][0], item[0][1]))
    chosen: list[tuple[tuple[str, str], Any]] = []
    for (u, v), (_w, meta) in ranked:
        ru, rv = find(u), find(v)
        if ru != rv:
            parent[rv] = ru
            chosen.append(((u, v), meta))
    chosen.sort(key=lambda item: item[0])
    return chosen


def _filter_intra_witness_component_conflicts(
    comp_nodes: Sequence[str],
    comp_edges: dict[tuple[str, str], tuple[float, Any]],
    apps_by_wk: Mapping[str, WitnessAppearance],
) -> tuple[list[tuple[str, ...]], list[tuple[tuple[str, str], str]]]:
    """Iterative component-level consistency gate (mirroring ``witness_v2.filter_component_conflicts``).

    Guarantees ZERO intra-cluster ``sdp.suffixes_conflict``, ZERO intra-cluster
    ``sdp.middle_names_conflict``, and ``max_hearing_year - min_hearing_year <= MAX_WITNESS_CAREER_SPAN_YEARS``
    by cutting the weakest edge on any offending component until fixed point.
    """
    active_edges = dict(comp_edges)
    cut_log: list[tuple[tuple[str, str], str]] = []

    while True:
        # Build connected components over remaining edges.
        adj: dict[str, list[str]] = {n: [] for n in comp_nodes}
        for u, v in active_edges:
            adj[u].append(v)
            adj[v].append(u)
        seen: set[str] = set()
        comps: list[list[str]] = []
        for n in sorted(comp_nodes):
            if n in seen:
                continue
            cur_comp: list[str] = []
            stack = [n]
            seen.add(n)
            while stack:
                x = stack.pop()
                cur_comp.append(x)
                for nb in sorted(adj[x]):
                    if nb not in seen:
                        seen.add(nb)
                        stack.append(nb)
            comps.append(sorted(cur_comp))

        conflict_cut = False
        for comp in comps:
            if len(comp) < 2:
                continue
            reason: str | None = None
            for i in range(len(comp)):
                ai = apps_by_wk[comp[i]].normalized
                for j in range(i + 1, len(comp)):
                    aj = apps_by_wk[comp[j]].normalized
                    if sdp.suffixes_conflict(ai.suffix, aj.suffix):
                        reason = "component_suffix_conflict"
                        break
                    if sdp.middle_names_conflict(ai.middle, aj.middle, allow_nicknames=True):
                        reason = "component_middle_conflict"
                        break
                if reason is not None:
                    break
            if reason is None:
                yrs = [apps_by_wk[wk].hearing_year for wk in comp if apps_by_wk[wk].hearing_year is not None]
                if yrs and (max(yrs) - min(yrs) > MAX_WITNESS_CAREER_SPAN_YEARS):
                    reason = "component_career_span_conflict"
            if reason is not None:
                cset = set(comp)
                sub_eks = [ek for ek in active_edges if ek[0] in cset and ek[1] in cset]
                if not sub_eks:
                    continue
                weakest = min(sub_eks, key=lambda ek: (active_edges[ek][0], ek[0], ek[1]))
                active_edges.pop(weakest)
                cut_log.append((weakest, reason))
                conflict_cut = True
                break
        if not conflict_cut:
            return [tuple(c) for c in comps], cut_log


# --- Upstream Pin Verification & Bundle Builder ---------------------------------------------------


def verify_ct_raw_pins(raw_dir: Path, *, pins: Sequence[UpstreamPin] = PINNED_CT_UPSTREAM_FILES) -> None:
    """Verify the 6 pinned CT release Parquets in ``raw_dir`` against exact byte size and SHA-256."""
    errors: list[str] = []
    for pin in pins:
        target = raw_dir / pin.filename
        if not target.is_file():
            errors.append(f"missing {pin.filename}")
            continue
        size = target.stat().st_size
        digest = sha256_file(target)
        if size != pin.byte_size:
            errors.append(f"{pin.filename}: size {size} != expected {pin.byte_size}")
        elif digest != pin.sha256:
            errors.append(f"{pin.filename}: sha256 {digest} != expected {pin.sha256}")
    if errors:
        raise ValueError("Pinned CT Parquet verification failed: " + "; ".join(errors))


def _choose_cluster_canonical_name(apps: Sequence[WitnessAppearance]) -> tuple[str, list[str]]:
    """Select the cleanest, richest zero-PII canonical name across a witness cluster."""
    name_counts = Counter(a.display_name for a in apps)
    best = max(
        apps,
        key=lambda a: (
            1 if (len(a.normalized.middle) >= 2 and " " not in a.normalized.middle and len(a.display_name.split()) <= 4) else 0,
            1 if (a.normalized.middle and " " not in a.normalized.middle and len(a.display_name.split()) <= 4) else 0,
            1 if a.normalized.suffix else 0,
            name_counts[a.display_name],
            a.hearing_year or 0,
            a.display_name,
        ),
    )
    canonical = best.display_name
    assert_no_emitted_pii(canonical, context="cluster_canonical_name")
    aliases = sorted({a.display_name for a in apps if a.display_name != canonical})
    for al in aliases:
        assert_no_emitted_pii(al, context="cluster_alias")
    return canonical, aliases


def _choose_cluster_admission(
    apps: Sequence[WitnessAppearance],
    *,
    distinct_hearings: int,
    include_1h_institutional: bool,
) -> tuple[str | None, str | None, str | None]:
    """Determine ``(admission_tier, admission_basis, representative_ct_org_kind)`` for one cluster."""
    officials = [a for a in apps if a.is_public_official]
    if officials:
        basis_counts = Counter(a.official_basis for a in officials if a.official_basis)
        top_basis = min(basis_counts.items(), key=lambda kv: (-kv[1], kv[0]))[0]
        okind_counts = Counter(a.ct_org_kind for a in officials if a.ct_org_kind in PUBLIC_OFFICIAL_CT_ORG_KINDS)
        rep_okind = min(okind_counts.items(), key=lambda kv: (-kv[1], kv[0]))[0] if okind_counts else (
            next((a.ct_org_kind for a in officials if a.ct_org_kind), None)
        )
        return TIER_2C_PUBLIC_OFFICIAL, top_basis, rep_okind

    all_okind_counts = Counter(a.ct_org_kind for a in apps if a.ct_org_kind)
    rep_okind = min(all_okind_counts.items(), key=lambda kv: (-kv[1], kv[0]))[0] if all_okind_counts else None

    if distinct_hearings >= 2:
        return TIER_2D_REPEAT_WITNESS, f"repeat_hearings:{distinct_hearings}", rep_okind

    if any(a.is_bio_corroborated for a in apps):
        return TIER_2D_BIO_CORROBORATED, "bio_corroborated", rep_okind

    if include_1h_institutional and any(a.is_1h_institutional for a in apps):
        return TIER_2E_INSTITUTIONAL_1H, f"institutional_1h:{rep_okind or 'org'}", rep_okind

    return None, None, rep_okind


def build_witness_public_mint_bundle(
    raw_dir: Path,
    output_dir: Path,
    *,
    catalog_ref: CatalogReference | None = None,
    catalog_linked_dir: Path | None = None,
    witness_links_v2_dir: Path | None = None,
    dedupe_signals_path: Path | None = None,
    challenge_path: Path | None = None,
    extra_excluded_witness_keys: Iterable[str] = (),
    include_1h_institutional: bool = False,
    receipts_path: Path | None = None,
    verify_pins: bool = True,
    generated_at: str | None = None,
) -> dict[str, Any]:
    """Build deterministic ``WITNESS-PUBLIC-MINT`` Parquets, pinned admissions table, and ``RECEIPTS.json``."""
    raw_dir = Path(raw_dir).expanduser().resolve()
    output_dir = Path(output_dir).expanduser().resolve()
    if verify_pins:
        verify_ct_raw_pins(raw_dir)

    if catalog_ref is None and catalog_linked_dir is not None:
        catalog_ref = build_catalog_reference(catalog_linked_dir)

    stats: Counter[str] = Counter()
    wit_path = raw_dir / "witnesses.parquet"
    ppl_path = raw_dir / "people.parquet"
    mtg_path = raw_dir / "meetings.parquet"
    worg_path = raw_dir / "witness_organizations.parquet"
    org_path = raw_dir / "organizations.parquet"
    oid_path = raw_dir / "organization_ids.parquet"
    witnesses_sha = sha256_file(wit_path)

    signals_by_wk = load_internal_dedupe_signals(dedupe_signals_path)
    stats["signals:loaded_witness_keys"] = len(signals_by_wk)

    wl2_wks = load_witness_links_v2_keys(witness_links_v2_dir)
    stats["exclusions:witness_links_v2_keys"] = len(wl2_wks)

    known_negatives = load_challenge_negatives(challenge_path)
    existing_wks = catalog_ref.existing_witness_keys if catalog_ref is not None else frozenset()
    held_quarantine_wks = catalog_ref.held_quarantine_witness_keys if catalog_ref is not None else frozenset()
    active_bioguides = catalog_ref.active_publishable_bioguides if catalog_ref is not None else {}
    excluded_wks = existing_wks | held_quarantine_wks | wl2_wks | frozenset(
        str(k).strip() for k in extra_excluded_witness_keys if k and str(k).strip()
    )

    # 1. Read CT tables via DuckDB (strict `superseded_by IS NULL` and `COALESCE(witness_type, '') NOT IN ...`).
    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '2GB'")

        all_ct_person_keys: frozenset[str] = frozenset(
            str(r[0])
            for r in con.execute(
                f"SELECT person_key FROM read_parquet('{ppl_path.as_posix()}') WHERE person_key IS NOT NULL"
            ).fetchall()
        )

        ct_org_to_se_org: dict[str, str] = {}
        if catalog_ref is not None and oid_path.is_file():
            for ct_oid, scheme, val in con.execute(
                f"SELECT org_id, scheme, value FROM read_parquet('{oid_path.as_posix()}') "
                "WHERE scheme IN ('fr_agency', 'wikidata')"
            ).fetchall():
                sct, sval = str(ct_oid), str(val)
                if scheme == "fr_agency" and sval in catalog_ref.fr_agency_to_se_org:
                    ct_org_to_se_org[sct] = catalog_ref.fr_agency_to_se_org[sval]
                elif scheme == "wikidata" and sct not in ct_org_to_se_org and sval in catalog_ref.wikidata_to_se_org:
                    ct_org_to_se_org[sct] = catalog_ref.wikidata_to_se_org[sval]

        total_rows, superseded_rows = con.execute(
            f"SELECT COUNT(*), COUNT(*) FILTER (WHERE superseded_by IS NOT NULL) "
            f"FROM read_parquet('{wit_path.as_posix()}')"
        ).fetchone()
        stats["witnesses:total_raw"] = int(total_rows)
        stats["witnesses:excluded_superseded"] = int(superseded_rows)

        raw_rows = con.execute(f"""
            SELECT
                w.witness_key,
                w.person_key,
                w.name,
                w.rank,
                w.position,
                w.organization,
                w.on_behalf_of,
                w.location,
                w.witness_type,
                w.bioguide_id,
                w.matched_bioguide_id,
                w.event_id,
                w.package_id,
                w.occasion,
                m.meeting_date,
                m.congress,
                p.first_seen_date,
                p.last_seen_date,
                w.last_listed_on,
                wo.org_id AS ct_org_id,
                o.kind AS ct_org_kind,
                o.display_name AS ct_org_name
            FROM read_parquet('{wit_path.as_posix()}') w
            LEFT JOIN read_parquet('{mtg_path.as_posix()}') m ON m.event_id = w.event_id
            LEFT JOIN read_parquet('{ppl_path.as_posix()}') p ON p.person_key = w.person_key
            LEFT JOIN (
                SELECT witness_key, MIN(org_id) AS org_id
                FROM read_parquet('{worg_path.as_posix()}')
                WHERE field = 'organization'
                GROUP BY witness_key
            ) wo ON wo.witness_key = w.witness_key
            LEFT JOIN read_parquet('{org_path.as_posix()}') o ON o.org_id = wo.org_id
            WHERE w.superseded_by IS NULL
            ORDER BY w.witness_key
        """).fetchall()
    finally:
        con.close()

    # 2. Apply hard exclusions, REF-085 check, hygiene/PII filter, and feature projection.
    apps_by_wk: dict[str, WitnessAppearance] = {}
    held_rows: list[dict[str, Any]] = []
    seen_wks: set[str] = set()

    for row in raw_rows:
        (
            wk_raw, pk_raw, name_raw, rank_raw, pos_raw, org_raw, obo_raw, loc_raw,
            wtype_raw, bio_dir_raw, bio_mat_raw, event_id, pkg_raw, occ_raw,
            meeting_date, congress, p_first_seen, p_last_seen, last_listed_on,
            ct_oid_raw, ct_okind_raw, ct_oname_raw,
        ) = row

        wk = _clean_str(wk_raw)
        pk = _clean_str(pk_raw) or None
        wtype = _clean_str(wtype_raw) or None

        if wtype in EXCLUDED_WITNESS_TYPES:
            stats["witnesses:excluded_non_testifying_type"] += 1
            continue
        if pk is None:
            stats["witnesses:excluded_null_person_key"] += 1
            continue
        if wk in excluded_wks:
            if wk in held_quarantine_wks:
                stats["witnesses:excluded_quarantine_held"] += 1
            elif wk in wl2_wks:
                stats["witnesses:excluded_witness_links_v2"] += 1
            else:
                stats["witnesses:excluded_existing_spine"] += 1
            continue

        bio_dir = _clean_str(bio_dir_raw)
        bio_mat = _clean_str(bio_mat_raw)
        if (bio_dir and bio_dir in active_bioguides) or (bio_mat and bio_mat in active_bioguides):
            stats["witnesses:excluded_active_bioguide"] += 1
            continue

        try:
            wk_valid = validate_witness_key(wk)
        except KeyErrorDiagnostic:
            stats["witnesses:excluded_invalid_witness_key"] += 1
            continue
        if wk_valid == pk or wk_valid in all_ct_person_keys:
            raise ValueError(
                f"guard:no-person-key-as-witness-key violation: witness_key={wk_valid!r} equals a CT person_key"
            )
        if wk_valid in seen_wks:
            continue
        seen_wks.add(wk_valid)

        locator = f"ct-release-{CT_RELEASE[:8]}/witnesses.parquet#witness_key={wk_valid}"
        pos_pre = _clean_str(pos_raw)
        if pos_pre and (_SHIFTED_LEGAL_POS_RE.search(pos_pre) or _SHIFTED_BULLET_POS_RE.search(pos_pre)):
            reason = "shifted_column_org_or_bullet_splice"
            stats[f"held_dirty:{reason}"] += 1
            held_rows.append({
                "entity_kind": "person",
                "category": CATEGORY_DIRTY_EXCLUDED,
                "ruling": RULING_DIRTY_EXCLUDED,
                "reason": reason,
                "left_source_system": SYSTEM_WITNESS,
                "left_source_identifier": wk_valid,
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "identifier",
                "evidence_grade": None,
                "method_version": METHOD_MINT,
                "locator": locator,
                "detail": (
                    f"excluded shifted-column org/bullet witness row: "
                    f"name={redact_pii_for_detail(name_raw)!r}, pos={redact_pii_for_detail(pos_pre)[:80]!r}"
                ),
            })
            continue

        cleaned = clean_witness_name(name_raw)
        if cleaned.normalized is None or cleaned.display_name is None:
            reason = cleaned.quarantine_reason or "dirty_witness_name"
            stats[f"held_dirty:{reason}"] += 1
            held_rows.append({
                "entity_kind": "person",
                "category": CATEGORY_DIRTY_EXCLUDED,
                "ruling": RULING_DIRTY_EXCLUDED,
                "reason": reason,
                "left_source_system": SYSTEM_WITNESS,
                "left_source_identifier": wk_valid,
                "right_source_system": None,
                "right_source_identifier": None,
                "proposed": "identifier",
                "evidence_grade": None,
                "method_version": METHOD_MINT,
                "locator": locator,
                "detail": f"excluded dirty/non-person/PII witness name: {redact_pii_for_detail(name_raw)!r}",
            })
            continue

        rank = _clean_str(rank_raw) or None
        pos = _clean_str(pos_raw) or None
        org_txt = _clean_str(org_raw) or None
        obo_txt = _clean_str(obo_raw) or None
        loc_txt = _clean_str(loc_raw) or None
        ct_oid = _clean_str(ct_oid_raw) or None
        ct_okind = _clean_str(ct_okind_raw) or None
        ct_oname = _clean_str(ct_oname_raw) or None

        hyear = extract_hearing_year(
            meeting_date=meeting_date,
            congress=congress,
            package_id=_clean_str(pkg_raw) or None,
            occasion=_clean_str(occ_raw) or None,
            person_first_seen=p_first_seen,
            person_last_seen=p_last_seen,
            last_listed_on=last_listed_on,
        )
        if isinstance(meeting_date, date):
            valid_from = meeting_date
        elif hyear is not None and 1789 <= hyear <= 2100:
            valid_from = date(hyear, 1, 1)
        elif isinstance(last_listed_on, date):
            valid_from = last_listed_on
        else:
            valid_from = DEFAULT_FALLBACK_VALID_FROM

        if event_id is not None:
            hearing_key = f"event:{event_id}"
        elif _clean_str(pkg_raw):
            hearing_key = f"pkg:{_clean_str(pkg_raw)}"
        elif _clean_str(occ_raw):
            hearing_key = f"occ:{_clean_str(occ_raw)}"
        else:
            hearing_key = f"wk:{wk_valid}"

        is_off, off_basis = classify_public_official(ct_okind, wtype, rank, _clean_str(name_raw))
        sig = signals_by_wk.get(wk_valid)
        is_1h_inst = bool(ct_oid is not None and ct_okind not in (None, "citizen"))

        norm_org = normalize_witness_org(org_txt or ct_oname or obo_txt)
        org_tokens = _distinctive_org_tokens(norm_org)
        if not org_tokens and ct_oname:
            org_tokens = _distinctive_org_tokens(normalize_witness_org(ct_oname))
        if not org_tokens and obo_txt:
            org_tokens = _distinctive_org_tokens(normalize_witness_org(obo_txt))

        norm = cleaned.normalized
        last_compact = re.sub(r"\s+", "", norm.last)
        apps_by_wk[wk_valid] = WitnessAppearance(
            witness_key=wk_valid,
            person_key=pk,
            raw_name=_clean_str(name_raw),
            display_name=cleaned.display_name,
            normalized=norm,
            last_compact=last_compact,
            given_canon=_given_canon_sdp(norm.effective_given),
            rank=rank,
            position=pos,
            organization=org_txt,
            on_behalf_of=obo_txt,
            location=loc_txt,
            witness_type=wtype,
            ct_org_id=ct_oid,
            ct_org_kind=ct_okind,
            ct_org_name=ct_oname,
            bridged_se_org_id=ct_org_to_se_org.get(ct_oid) if ct_oid else None,
            norm_org=norm_org,
            org_tokens=org_tokens,
            pos_tokens=_distinctive_position_tokens(pos, org_txt),
            distinctive_roles=_extract_distinctive_roles(pos, org_txt),
            state=extract_witness_state(loc_txt, org_txt, pos),
            hearing_key=hearing_key,
            hearing_year=hyear,
            hearing_date=meeting_date if isinstance(meeting_date, date) else None,
            year_basis=("meeting_date" if meeting_date else "congress" if congress else
                        "package_congress" if extract_hearing_year(
                            meeting_date=None, congress=None, package_id=_clean_str(pkg_raw),
                            occasion=_clean_str(occ_raw), person_first_seen=None, person_last_seen=None,
                        ) is not None else "person_first_seen" if p_first_seen else
                        "person_last_seen" if p_last_seen else "last_listed_on" if last_listed_on else "unknown"),
            valid_from=valid_from,
            is_public_official=is_off,
            official_basis=off_basis,
            is_bio_corroborated=(sig is not None),
            is_1h_institutional=is_1h_inst,
            signal=sig,
            locator=locator,
        )

    stats["witnesses:clean_unlinked_pool"] = len(apps_by_wk)

    # 3. Surname-blocked corroborated intra-witness disambiguation with pure-Python Louvain/Leiden (`matcher.py`).
    by_surname: dict[str, list[WitnessAppearance]] = defaultdict(list)
    for app in apps_by_wk.values():
        by_surname[app.last_compact].append(app)

    normalizer = SpicyDocsPersonsNormalizer()
    # Point-in-time witness appearances project a +-5y active window so `matcher.py` suffix-asymmetry
    # (`gap > 0`) aligns with >10y generational separation, `max_career_gap_years=10` enforces `<= 20y`
    # pairwise gap, and `max_career_span_years=55` enforces `<= 45y` total career span.
    matcher_cfg = MatcherConfig(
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

    all_clusters: list[tuple[str, ...]] = []
    accepted_edges_global: dict[tuple[str, str], tuple[float, float, str, str]] = {}

    for _surname, block in sorted(by_surname.items()):
        if len(block) == 1:
            all_clusters.append((block[0].witness_key,))
            continue

        block_sorted = sorted(block, key=lambda a: a.witness_key)
        # Bucket by exact + canonical given names inside surname block so huge surnames (`smith`, 1K+ rows)
        # NEVER compare incompatible first names (`adam` vs `zack`).
        by_given_bucket: dict[str, list[WitnessAppearance]] = defaultdict(list)
        for app in block_sorted:
            g_keys = {app.normalized.effective_given} | set(sdp.canonical_given_names(app.normalized.effective_given))
            for gk in g_keys:
                if gk:
                    by_given_bucket[gk].append(app)

        scored_pairs: list[ScoredCandidatePair] = []
        pair_basis: dict[tuple[str, str], str] = {}
        seen_pair_keys: set[tuple[str, str]] = set()
        for bucket_apps in by_given_bucket.values():
            nb = len(bucket_apps)
            if nb < 2:
                continue
            for i in range(nb):
                u = bucket_apps[i]
                for j in range(i + 1, nb):
                    v = bucket_apps[j]
                    ek = (u.witness_key, v.witness_key) if u.witness_key < v.witness_key else (v.witness_key, u.witness_key)
                    if ek in seen_pair_keys:
                        continue
                    seen_pair_keys.add(ek)
                    scored = _corroborate_and_score_pair(u, v, catalog_ref=catalog_ref)
                    if scored is None:
                        continue
                    weight, basis = scored
                    prob = 1.0 / (1.0 + 2.0 ** (-weight))
                    scored_pairs.append(
                        ScoredCandidatePair(
                            left_id=ek[0],
                            right_id=ek[1],
                            match_weight=weight,
                            match_probability=prob,
                            left_system=SYSTEM_WITNESS,
                            left_source_id=ek[0],
                            right_system=SYSTEM_WITNESS,
                            right_source_id=ek[1],
                            has_corroboration=True,
                        )
                    )
                    pair_basis[ek] = basis

        if not scored_pairs:
            for a in block_sorted:
                all_clusters.append((a.witness_key,))
            continue

        # Only pass nodes touched by >=1 candidate edge to `apply_anti_chaining_gate`; emit untouched singletons directly.
        touched_wks: set[str] = set()
        for sp in scored_pairs:
            touched_wks.add(sp.left_id)
            touched_wks.add(sp.right_id)
        for a in block_sorted:
            if a.witness_key not in touched_wks:
                all_clusters.append((a.witness_key,))

        records_by_id: dict[str, ProjectedPersonRecord] = {
            wk: project_person_record(
                PersonMatchInput(
                    record_id=wk,
                    system=SYSTEM_WITNESS,
                    source_id=wk,
                    name=apps_by_wk[wk].display_name,
                    org=apps_by_wk[wk].norm_org or None,
                    state=apps_by_wk[wk].state,
                    active_start_year=(apps_by_wk[wk].hearing_year - 5) if apps_by_wk[wk].hearing_year is not None else None,
                    active_end_year=(apps_by_wk[wk].hearing_year + 5) if apps_by_wk[wk].hearing_year is not None else None,
                ),
                normalizer=normalizer,
            )
            for wk in sorted(touched_wks)
        }

        accepted, review_queue, _rejected_cl, clusters = apply_anti_chaining_gate(
            records_by_id,
            scored_pairs,
            known_negatives=known_negatives,
            config=matcher_cfg,
        )

        # Record community / bridge / transitive cuts cleanly into `held_witness_candidates`.
        for rq in review_queue:
            if rq.status in ("CUT_COMMUNITY", "CUT_BRIDGE", "CUT_TRANSITIVE_CONFLICT"):
                left_id, right_id = sorted((rq.left_id, rq.right_id))
                stats[f"matcher_cuts:{rq.status}"] += 1
                held_rows.append({
                    "entity_kind": "person",
                    "category": CATEGORY_COMMUNITY_CUT,
                    "ruling": RULING_COMMUNITY_CUT,
                    "reason": f"{rq.status}:{rq.reason}",
                    "left_source_system": SYSTEM_WITNESS,
                    "left_source_identifier": left_id,
                    "right_source_system": SYSTEM_WITNESS,
                    "right_source_identifier": right_id,
                    "proposed": "positive",
                    "evidence_grade": GRADE_DEDUPE,
                    "method_version": METHOD_MINT,
                    "locator": f"ct-release-{CT_RELEASE[:8]}/witnesses.parquet#{left_id}<->{right_id}",
                    "detail": rq.detail,
                    **_trigger_evidence(rq.trigger_left_id, rq.trigger_right_id, apps_by_wk),
                })

        block_acc_edges: dict[tuple[str, str], tuple[float, Any]] = {}
        for m in accepted:
            ek = (m.left_id, m.right_id) if m.left_id < m.right_id else (m.right_id, m.left_id)
            basis = pair_basis.get(ek, "corroborated")
            block_acc_edges[ek] = (m.match_weight, (m.match_weight, m.match_probability, basis, m.audit_stratum))

        # Component-level consistency pass (suffixes, middles, career span <= 45y).
        for comp in clusters:
            if len(comp) == 1:
                all_clusters.append(comp)
                continue
            cset = set(comp)
            sub_edges = {ek: val for ek, val in block_acc_edges.items() if ek[0] in cset and ek[1] in cset}
            clean_comps, conflict_cuts = _filter_intra_witness_component_conflicts(comp, sub_edges, apps_by_wk)
            cut_set = {ek for ek, _r in conflict_cuts}
            for ek, reason in conflict_cuts:
                stats[f"component_conflict_cuts:{reason}"] += 1
                held_rows.append({
                    "entity_kind": "person",
                    "category": CATEGORY_COMMUNITY_CUT,
                    "ruling": RULING_COMMUNITY_CUT,
                    "reason": reason,
                    "left_source_system": SYSTEM_WITNESS,
                    "left_source_identifier": ek[0],
                    "right_source_system": SYSTEM_WITNESS,
                    "right_source_identifier": ek[1],
                    "proposed": "positive",
                    "evidence_grade": GRADE_DEDUPE,
                    "method_version": METHOD_MINT,
                    "locator": f"ct-release-{CT_RELEASE[:8]}/witnesses.parquet#{ek[0]}<->{ek[1]}",
                    "detail": f"cut edge preventing intra-cluster {reason}",
                })
            for cc in clean_comps:
                all_clusters.append(cc)
                if len(cc) >= 2:
                    cc_set = set(cc)
                    for ek, (_w, meta) in sub_edges.items():
                        if ek not in cut_set and ek[0] in cc_set and ek[1] in cc_set:
                            accepted_edges_global[ek] = meta

    # 4. Select admitted clusters (Option A: Tier 2C + Tier 2D; Option B adds Tier 2E) & emit tables.
    people_rows: list[dict[str, Any]] = []
    membership_rows: list[dict[str, Any]] = []
    dedupe_link_rows: list[dict[str, Any]] = []
    admission_rows: list[dict[str, Any]] = []

    for comp in sorted(all_clusters, key=lambda c: c[0]):
        comp_apps = [apps_by_wk[wk] for wk in comp]
        distinct_hearings = len({a.hearing_key for a in comp_apps})
        tier, basis, rep_okind = _choose_cluster_admission(
            comp_apps,
            distinct_hearings=distinct_hearings,
            include_1h_institutional=include_1h_institutional,
        )
        if tier is None or basis is None:
            stats["deferred:1h_non_official_clusters"] += 1
            stats["deferred:1h_non_official_appearances"] += len(comp)
            continue

        anchor_wk = comp[0]
        anchor_app = apps_by_wk[anchor_wk]
        canonical_name, aliases = _choose_cluster_canonical_name(comp_apps)
        yrs = [a.hearing_year for a in comp_apps if a.hearing_year is not None]
        min_yr = min(yrs) if yrs else None
        max_yr = max(yrs) if yrs else None

        stats[f"admitted_clusters:{tier}"] += 1
        stats[f"admitted_appearances:{tier}"] += len(comp)
        if len(comp) == 1:
            stats[f"admitted_singletons:{tier}"] += 1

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
            "admission_tier": tier,
            "admission_basis": basis,
            "cluster_size": len(comp),
            "distinct_hearing_count": distinct_hearings,
            "min_hearing_year": min_yr,
            "max_hearing_year": max_yr,
            "ct_org_kind": rep_okind,
            "locator": anchor_app.locator,
        })

        admission_rows.append({
            "anchor_witness_key": anchor_wk,
            "admission_tier": tier,
            "admission_basis": basis,
            "appearance_count": len(comp),
            "distinct_hearing_count": distinct_hearings,
            "ct_org_kind": rep_okind,
            "primary_role": PRIMARY_ROLE_WITNESS,
            "method_version": METHOD_MINT,
            "actor": ACTOR,
            "ruling": WITNESS_PUBLICATION_V3,
            "audience": INTERNAL_AUDIENCE,
            "locator": anchor_app.locator,
            "source_sha256": witnesses_sha,
        })

        for wk in comp:
            a = apps_by_wk[wk]
            membership_rows.append({
                "anchor_system": SYSTEM_WITNESS,
                "anchor_identifier": anchor_wk,
                "source_system": SYSTEM_WITNESS,
                "source_identifier": wk,
                "is_primary": wk == anchor_wk,
                "valid_from": a.valid_from,
                "valid_through": None,
                "scrubbed_name": a.display_name,
                "admission_tier": tier,
                "admission_basis": basis,
                "hearing_key": a.hearing_key,
                "hearing_year": a.hearing_year,
                "ct_org_kind": a.ct_org_kind,
                "locator": a.locator,
            })

        if len(comp) >= 2:
            cset = set(comp)
            sub_for_mst = {
                ek: (meta[0], meta)
                for ek, meta in accepted_edges_global.items()
                if ek[0] in cset and ek[1] in cset
            }
            mst = _max_weight_spanning_forest(comp, sub_for_mst)
            if len(mst) != len(comp) - 1:
                raise AssertionError(f"Spanning tree invariant failed for {anchor_wk}: {len(mst)} != {len(comp) - 1}")
            is_official_stratum = tier == TIER_2C_PUBLIC_OFFICIAL
            method_ver = METHOD_OFFICIAL_DEDUPE if is_official_stratum else METHOD_REPEAT_DEDUPE
            tier_tag = "tier_2c" if is_official_stratum else "tier_2d"

            for (u_wk, v_wk), (weight, prob, corr_basis, audit_stratum) in mst:
                assert u_wk < v_wk, f"Strict left < right invariant violated: {u_wk} >= {v_wk}"
                au, av = apps_by_wk[u_wk], apps_by_wk[v_wk]
                ygap = (
                    abs(au.hearing_year - av.hearing_year)
                    if (au.hearing_year is not None and av.hearing_year is not None)
                    else None
                )
                rat = (
                    f"CT witness appearances {u_wk} ({au.display_name}, {au.hearing_year or 'undated'}) and "
                    f"{v_wk} ({av.display_name}, {av.hearing_year or 'undated'}) represent one congressional "
                    f"witness [{corr_basis}, weight={weight:.2f}]."
                )
                dedupe_link_rows.append({
                    "entity_kind": "person",
                    "left_source_system": SYSTEM_WITNESS,
                    "left_source_identifier": u_wk,
                    "right_source_system": SYSTEM_WITNESS,
                    "right_source_identifier": v_wk,
                    "judgement": "positive",
                    "evidence_grade": GRADE_DEDUPE,
                    "method_version": method_ver,
                    "tier": tier_tag,
                    "corroboration_basis": corr_basis,
                    "audit_stratum": audit_stratum,
                    "match_weight": float(weight),
                    "match_probability": float(prob),
                    "left_name": au.display_name,
                    "right_name": av.display_name,
                    "left_org": au.organization or au.ct_org_name,
                    "right_org": av.organization or av.ct_org_name,
                    "left_position": au.position,
                    "right_position": av.position,
                    "left_year": au.hearing_year,
                    "right_year": av.hearing_year,
                    "year_gap": ygap,
                    "rationale": rat,
                    "locator": f"ct-release-{CT_RELEASE[:8]}/witnesses.parquet#{u_wk}<->{v_wk}",
                })
                stats[f"dedupe_links:{tier_tag}"] += 1
                stats[f"dedupe_links_basis:{corr_basis}"] += 1

    # Deterministic sorting across all 5 output tables.
    people_rows.sort(key=lambda r: r["anchor_identifier"])
    membership_rows.sort(key=lambda r: (r["anchor_identifier"], r["source_identifier"]))
    dedupe_link_rows.sort(key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]))
    admission_rows.sort(key=lambda r: r["anchor_witness_key"])
    held_rows.sort(
        key=lambda r: (
            r["category"],
            r["left_source_identifier"],
            r["right_source_identifier"] or "",
            r["locator"],
        )
    )

    stats["minted_people_total"] = len(people_rows)
    stats["minted_memberships_total"] = len(membership_rows)
    stats["minted_admissions_total"] = len(admission_rows)
    stats["dedupe_links_total"] = len(dedupe_link_rows)
    stats["held_candidates_total"] = len(held_rows)

    tables: Mapping[str, tuple[pa.Table, str]] = {
        "people": (_table_from_rows(people_rows, WITNESS_PUBLIC_MINT_PEOPLE_SCHEMA), OUTPUT_FILENAMES["people"]),
        "memberships": (
            _table_from_rows(membership_rows, WITNESS_PUBLIC_MINT_MEMBERSHIPS_SCHEMA),
            OUTPUT_FILENAMES["memberships"],
        ),
        "dedupe_links": (
            _table_from_rows(dedupe_link_rows, WITNESS_PUBLIC_MINT_DEDUPE_LINKS_SCHEMA),
            OUTPUT_FILENAMES["dedupe_links"],
        ),
        "admissions": (
            _table_from_rows(admission_rows, WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA),
            OUTPUT_FILENAMES["admissions"],
        ),
        "held_candidates": (
            _held_with_triggers(held_rows),
            OUTPUT_FILENAMES["held_candidates"],
        ),
    }

    output_dir.mkdir(parents=True, exist_ok=True)
    bundle_root = receipts_path.parent if receipts_path is not None else output_dir.parent
    output_receipts: list[dict[str, Any]] = []

    for key, (table, filename) in tables.items():
        out_path = output_dir / filename
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="zstd")
        payload = buf.getvalue()
        atomic_write_bytes(out_path, payload)
        output_receipts.append({
            "name": key,
            "path": relative_posix(out_path, bundle_root),
            "sha256": sha256_bytes(payload),
            "bytes": len(payload),
            "rows": table.num_rows,
        })

    # Record input Parquet digests cleanly (without hardcoding user paths).
    input_receipts: list[dict[str, Any]] = []
    for pin in PINNED_CT_UPSTREAM_FILES:
        pfile = raw_dir / pin.filename
        if pfile.is_file():
            input_receipts.append({
                "name": pin.filename,
                "family": pin.family,
                "sha256": sha256_file(pfile),
                "bytes": pfile.stat().st_size,
            })

    ts = generated_at or utc_now_iso()
    manifest_payload: dict[str, Any] = {
        "bundle": BUNDLE_NAME,
        "ticket": TICKET_ID,
        "actor": ACTOR,
        "ct_release": CT_RELEASE,
        "audience_ruling": WITNESS_PUBLICATION_V3,
        "primary_role": PRIMARY_ROLE_WITNESS,
        "include_1h_institutional": bool(include_1h_institutional),
        "generated_at": ts,
        "methods": {
            "mint": METHOD_MINT,
            "official_dedupe": METHOD_OFFICIAL_DEDUPE,
            "repeat_dedupe": METHOD_REPEAT_DEDUPE,
        },
        "strata": {
            "official_dedupe": STRATUM_OFFICIAL_DEDUPE,
            "repeat_dedupe": STRATUM_REPEAT_DEDUPE,
        },
        "counts": dict(sorted(stats.items())),
        "inputs": input_receipts,
        "outputs": output_receipts,
        "audits": _collect_audit_receipts(bundle_root),
    }

    if receipts_path is not None:
        atomic_write_json(receipts_path, manifest_payload)
        errs = verify_receipt_digests(
            bundle_root,
            [*manifest_payload["outputs"], *manifest_payload["audits"]],
        )
        if errs:
            raise ValueError(f"WITNESS-PUBLIC-MINT receipt verification failed: {errs}")

    return manifest_payload


def _collect_audit_receipts(bundle_root: Path) -> list[dict[str, Any]]:
    """Collect digest receipts for materialized audit JSON files under ``bundle_root / 'audit'``."""
    audit_dir = bundle_root / "audit"
    if not audit_dir.is_dir():
        return []
    entries: list[dict[str, Any]] = []
    for audit_key, filename in sorted(AUDIT_FILENAMES.items()):
        apath = audit_dir / filename
        if not apath.is_file():
            continue
        raw = apath.read_bytes()
        doc = json.loads(raw)
        entries.append({
            "name": audit_key,
            "path": relative_posix(apath, bundle_root),
            "sha256": sha256_bytes(raw),
            "bytes": len(raw),
            "stratum": doc.get("stratum"),
            "N_h": doc.get("N_h"),
            "n": doc.get("n"),
            "successes": doc.get("successes"),
            "errors": doc.get("errors"),
        })
    return entries


def refresh_receipts_with_audits(bundle_dir: Path) -> dict[str, Any]:
    """Update ``RECEIPTS.json``'s ``audits`` section after writing audit JSONs and re-verify all digests."""
    bundle_root = bundle_dir.expanduser().resolve()
    receipts_file = bundle_root / "RECEIPTS.json"
    if not receipts_file.is_file():
        raise FileNotFoundError(f"WITNESS-PUBLIC-MINT RECEIPTS.json missing: {receipts_file}")
    payload = json.loads(receipts_file.read_text(encoding="utf-8"))
    payload["audits"] = _collect_audit_receipts(bundle_root)
    atomic_write_json(receipts_file, payload)
    errs = verify_receipt_digests(
        bundle_root,
        [*payload.get("outputs", ()), *payload.get("audits", ())],
    )
    if errs:
        raise ValueError(f"WITNESS-PUBLIC-MINT receipt verification failed after audit refresh: {errs}")
    return payload


# --- Receipt-Strict Fail-Closed Bundle Loader -----------------------------------------------------


def load_witness_public_mint_bundle(
    source: Pins | Path,
    *,
    verify_receipts: bool = True,
) -> WitnessPublicMintBundle | None:
    """Load and strictly verify ``WITNESS-PUBLIC-MINT`` from ``Pins`` or a local directory.

    Fail-closed contract (mirrors ``fec_candidates.load_fec_candidates_bundle``):
    - On ``Pins``: returns ``None`` if ZERO pins are present; raises ``ValueError`` on partial pins
      (data, admissions, receipts, and both audit pins must be paired together).
    - On BOTH ``Pins`` and ``Path`` when ``verify_receipts=True``: EVERY required output table key
      must appear in ``RECEIPTS.json['outputs']`` with exact ``sha256`` and integer ``bytes``;
      audit entries must likewise match when pinned or present on disk.
    """
    loaded: dict[str, pa.Table] = {}
    sha_map: dict[str, str] = {}
    name_map: dict[str, str] = {}
    audit_sha_map: dict[str, str] = {}
    fetched_at = DEFAULT_CREATED_AT

    if isinstance(source, Pins):
        all_required_pins = (*WPM_PIN_KEYS.values(), *WPM_AUDIT_PIN_KEYS.values())
        present = [key for key in all_required_pins if key in source]
        if not present:
            return None
        if len(present) != len(all_required_pins):
            missing = sorted(set(all_required_pins) - set(present))
            raise ValueError(
                f"WITNESS-PUBLIC-MINT pins incomplete (data + admissions + audit pins must be paired); missing {missing}"
            )

        receipts_payload = json.loads(source.bytes(WPM_PIN_KEYS["receipts"]))
        if ts := receipts_payload.get("generated_at"):
            fetched_at = _parse_iso_timestamp(str(ts))

        by_out_name = {
            entry["name"]: entry
            for entry in receipts_payload.get("outputs", ())
            if isinstance(entry, Mapping) and "name" in entry
        }
        for key in OUTPUT_FILENAMES:
            pin_key = WPM_PIN_KEYS[key]
            body = source.bytes(pin_key)
            actual_sha = sha256_bytes(body)
            if verify_receipts:
                if key not in by_out_name:
                    raise ValueError(
                        f"WITNESS-PUBLIC-MINT RECEIPTS.json missing required output key {key!r}"
                    )
                exp = by_out_name[key]
                if actual_sha != exp.get("sha256") or not _receipt_bytes_match(exp, len(body)):
                    raise ValueError(
                        f"WITNESS-PUBLIC-MINT pin {pin_key!r} disagrees with RECEIPTS.json for {key!r}"
                    )
            loaded[key] = pq.read_table(io.BytesIO(body))
            sha_map[key] = actual_sha
            name_map[key] = pin_key

        by_audit_name = {
            entry["name"]: entry
            for entry in receipts_payload.get("audits", ())
            if isinstance(entry, Mapping) and "name" in entry
        }
        for akey, apin_key in WPM_AUDIT_PIN_KEYS.items():
            abody = source.bytes(apin_key)
            asha = sha256_bytes(abody)
            if verify_receipts:
                if akey not in by_audit_name:
                    raise ValueError(
                        f"WITNESS-PUBLIC-MINT RECEIPTS.json missing required audit key {akey!r}"
                    )
                exp = by_audit_name[akey]
                if asha != exp.get("sha256") or not _receipt_bytes_match(exp, len(abody)):
                    raise ValueError(
                        f"WITNESS-PUBLIC-MINT audit pin {apin_key!r} disagrees with RECEIPTS.json for {akey!r}"
                    )
            audit_sha_map[akey] = asha
    else:
        bundle_dir = Path(source).expanduser().resolve()
        receipts_file = bundle_dir / "RECEIPTS.json"
        if not receipts_file.is_file():
            raise FileNotFoundError(f"WITNESS-PUBLIC-MINT RECEIPTS.json missing: {receipts_file}")
        receipts_payload = json.loads(receipts_file.read_text(encoding="utf-8"))
        if ts := receipts_payload.get("generated_at"):
            fetched_at = _parse_iso_timestamp(str(ts))

        by_out_name = {
            entry["name"]: entry
            for entry in receipts_payload.get("outputs", ())
            if isinstance(entry, Mapping) and "name" in entry
        }
        if verify_receipts:
            for key in OUTPUT_FILENAMES:
                if key not in by_out_name:
                    raise ValueError(
                        f"WITNESS-PUBLIC-MINT RECEIPTS.json missing required output key {key!r}"
                    )
            errs = verify_receipt_digests(
                bundle_dir,
                [*receipts_payload.get("outputs", ()), *receipts_payload.get("audits", ())],
            )
            if errs:
                raise ValueError(f"WITNESS-PUBLIC-MINT bundle digest verification failed: {errs}")

        out_dir = bundle_dir / "out"
        for key, fname in OUTPUT_FILENAMES.items():
            body = (out_dir / fname).read_bytes()
            actual_sha = sha256_bytes(body)
            if verify_receipts:
                exp = by_out_name[key]
                if actual_sha != exp.get("sha256") or not _receipt_bytes_match(exp, len(body)):
                    raise ValueError(
                        f"WITNESS-PUBLIC-MINT file out/{fname} disagrees with RECEIPTS.json for {key!r}"
                    )
            loaded[key] = pq.read_table(io.BytesIO(body))
            sha_map[key] = actual_sha
            name_map[key] = WPM_PIN_KEYS[key]

        audit_dir = bundle_dir / "audit"
        by_audit_name = {
            entry["name"]: entry
            for entry in receipts_payload.get("audits", ())
            if isinstance(entry, Mapping) and "name" in entry
        }
        for akey, afname in AUDIT_FILENAMES.items():
            apath = audit_dir / afname
            if apath.is_file():
                abody = apath.read_bytes()
                asha = sha256_bytes(abody)
                if verify_receipts:
                    if akey not in by_audit_name:
                        raise ValueError(
                            f"WITNESS-PUBLIC-MINT RECEIPTS.json missing audit entry for existing audit/{afname}"
                        )
                    exp = by_audit_name[akey]
                    if asha != exp.get("sha256") or not _receipt_bytes_match(exp, len(abody)):
                        raise ValueError(
                            f"WITNESS-PUBLIC-MINT audit/{afname} disagrees with RECEIPTS.json for {akey!r}"
                        )
                audit_sha_map[akey] = asha

    return WitnessPublicMintBundle(
        people=loaded["people"],
        memberships=loaded["memberships"],
        dedupe_links=loaded["dedupe_links"],
        admissions=loaded["admissions"],
        held_candidates=loaded["held_candidates"],
        sources=frozenset(sha_map.values()),
        source_sha_by_table=sha_map,
        source_name_by_table=name_map,
        audit_sha_by_name=audit_sha_map,
        fetched_at=fetched_at,
    )


# --- Columnar BulkRows Landing, Re-Anchoring & L1 Claims ------------------------------------------


def _build_claims_bulk_arrow(
    memberships: pa.Table,
    *,
    source_name: str,
    source_sha256: str,
    claim_source: str = METHOD_MINT,
) -> pa.Table:
    """Build L1 ``source/bundle-identifier-claims`` column-wise in DuckDB/Arrow (< 50 MiB peak)."""
    if memberships.num_rows == 0:
        return _empty_table(BUNDLE_CLAIMS_SCHEMA)
    con = duckdb.connect(":memory:")
    try:
        con.execute("SET threads = 4")
        con.execute("SET memory_limit = '2GB'")
        con.register(
            "m",
            memberships.select([
                "anchor_system",
                "anchor_identifier",
                "source_system",
                "source_identifier",
                "is_primary",
                "valid_from",
                "locator",
            ]),
        )
        src_name_sql = source_name.replace("'", "''")
        src_sha_sql = source_sha256.replace("'", "''")
        cs_sql = claim_source.replace("'", "''")
        tbl = con.execute(
            f"""
SELECT
  'clm-' || substr(
    sha256(
      '{src_name_sql}' || '|' || locator || '|' || source_system || '|' || source_identifier
      || '|' || CASE WHEN is_primary THEN '' ELSE anchor_system END
      || '|' || CASE WHEN is_primary THEN '' ELSE anchor_identifier END
      || '|' || COALESCE(CAST(valid_from AS VARCHAR), '')
    ), 1, 16
  ) AS claim_id,
  source_system,
  source_identifier,
  source_identifier AS raw_value,
  'person' AS entity_kind,
  CASE WHEN is_primary THEN CAST(NULL AS VARCHAR) ELSE anchor_system END AS holder_system,
  CASE WHEN is_primary THEN CAST(NULL AS VARCHAR) ELSE anchor_identifier END AS holder_identifier,
  '{cs_sql}' AS claim_source,
  CAST(NULL AS VARCHAR) AS upstream_status,
  CAST(valid_from AS DATE) AS valid_from,
  CAST(NULL AS DATE) AS valid_through,
  locator,
  '{src_sha_sql}' AS source_sha256
FROM m
ORDER BY claim_id
"""
        ).to_arrow_table()
        arrays = [tbl[f.name].cast(f.type) for f in BUNDLE_CLAIMS_SCHEMA]
        return pa.table(arrays, schema=BUNDLE_CLAIMS_SCHEMA)
    finally:
        con.close()


def build_witness_public_mint_landing(
    bundle: WitnessPublicMintBundle,
    *,
    existing_spine_entities: Sequence[Mapping[str, Any]] = (),
    reserved_witness_keys: Iterable[str] = (),
    actor: str = ACTOR,
    as_of: date | None = None,
) -> WitnessPublicMintLanding:
    """Transform a verified ``WitnessPublicMintBundle`` into Integrator-ready ``BulkRows``,
    synchronized ``admissions``, positive judgements, and L1 claims (``tracemalloc < 50 MiB`` peak).

    Handles ``reserved_witness_keys`` (including Stream 2A links & held quarantine keys) via full
    cluster re-anchoring and MST hub partitioning (exact P1-2 pattern from ``fec_candidates.py``):
    - ZERO unreserved ``witness_key``s are silently dropped.
    - ZERO multi-ID entities are ever emitted with 0 positive judgements.
    - ``result.admissions`` stays 1:1 synchronized with admitted ``people_landing.entities`` anchors
      (ZERO reserved/quarantined anchors in ``result.admissions``).
    """
    result = WitnessPublicMintLanding(sources=bundle.sources)

    reserved_wks: set[str] = {str(k).strip() for k in reserved_witness_keys if k and str(k).strip()}
    for ent in existing_spine_entities:
        anchor = tuple(ent["anchor"])
        if anchor[0] == SYSTEM_WITNESS:
            reserved_wks.add(anchor[1])
        for ident in ent.get("identifiers", ()):
            if ident[0] == SYSTEM_WITNESS:
                reserved_wks.add(ident[1])

    work_people = bundle.people
    work_memberships = bundle.memberships
    work_admissions = bundle.admissions

    # 1. Re-anchor & MST-partition any net-new cluster colliding with `reserved_wks`.
    if reserved_wks and work_memberships.num_rows > 0:
        res_arr = pa.array(sorted(reserved_wks), type=pa.string())
        res_mask = pc.is_in(work_memberships["source_identifier"], value_set=res_arr)
        overlap_count = int(pc.sum(res_mask).as_py() or 0)
    else:
        overlap_count = 0

    if overlap_count > 0:
        affected_anchors = sorted(set(work_memberships.filter(res_mask)["anchor_identifier"].to_pylist()))
        aff_arr = pa.array(affected_anchors, type=pa.string())
        keep_ppl_mask = pc.invert(pc.is_in(work_people["anchor_identifier"], value_set=aff_arr))
        keep_mem_mask = pc.invert(pc.is_in(work_memberships["anchor_identifier"], value_set=aff_arr))
        keep_adm_mask = pc.invert(pc.is_in(work_admissions["anchor_witness_key"], value_set=aff_arr))

        unaffected_people = work_people.filter(keep_ppl_mask)
        unaffected_memberships = work_memberships.filter(keep_mem_mask)
        unaffected_admissions = work_admissions.filter(keep_adm_mask)

        aff_people_by_anc = {
            r["anchor_identifier"]: r
            for r in work_people.filter(pc.invert(keep_ppl_mask)).to_pylist()
        }
        aff_adm_by_anc = {
            r["anchor_witness_key"]: r
            for r in work_admissions.filter(pc.invert(keep_adm_mask)).to_pylist()
        }
        aff_mems_by_anc: dict[str, list[dict[str, Any]]] = defaultdict(list)
        aff_member_wks: set[str] = set()
        for mr in work_memberships.filter(pc.invert(keep_mem_mask)).to_pylist():
            aff_mems_by_anc[mr["anchor_identifier"]].append(mr)
            aff_member_wks.add(mr["source_identifier"])

        # Surviving undirected adjacency over unreserved members of affected clusters from dedupe_links.
        surv_adj: dict[str, set[str]] = defaultdict(set)
        if bundle.dedupe_links.num_rows > 0:
            for li, ri in zip(
                bundle.dedupe_links["left_source_identifier"].to_pylist(),
                bundle.dedupe_links["right_source_identifier"].to_pylist(),
                strict=True,
            ):
                if li in aff_member_wks and ri in aff_member_wks and li not in reserved_wks and ri not in reserved_wks:
                    surv_adj[li].add(ri)
                    surv_adj[ri].add(li)

        rebuilt_people_rows: list[dict[str, Any]] = []
        rebuilt_mem_rows: list[dict[str, Any]] = []
        rebuilt_adm_rows: list[dict[str, Any]] = []

        for orig_anc in affected_anchors:
            orig_ppl = aff_people_by_anc.get(orig_anc)
            orig_adm = aff_adm_by_anc.get(orig_anc)
            orig_mems = aff_mems_by_anc.get(orig_anc, [])
            surv_by_wk = {m["source_identifier"]: m for m in orig_mems if m["source_identifier"] not in reserved_wks}
            result.stats["net_new_people:reserved_member_skipped"] += len(orig_mems) - len(surv_by_wk)
            if not surv_by_wk:
                continue

            # Partition surviving unreserved members into connected components under surviving dedupe edges.
            visited: set[str] = set()
            for start_wk in sorted(surv_by_wk):
                if start_wk in visited:
                    continue
                comp: list[str] = []
                stack = [start_wk]
                visited.add(start_wk)
                while stack:
                    cur = stack.pop()
                    comp.append(cur)
                    for nb in sorted(surv_adj.get(cur, ())):
                        if nb in surv_by_wk and nb not in visited:
                            visited.add(nb)
                            stack.append(nb)
                comp.sort()
                new_anc = comp[0]
                best_mem = max(
                    (surv_by_wk[w] for w in comp),
                    key=lambda m: (len(m["scrubbed_name"] or ""), int(m["hearing_year"] or 0), m["source_identifier"]),
                )
                canon_name = best_mem["scrubbed_name"]
                comp_aliases = sorted({
                    surv_by_wk[w]["scrubbed_name"]
                    for w in comp
                    if surv_by_wk[w]["scrubbed_name"] and surv_by_wk[w]["scrubbed_name"] != canon_name
                })
                comp_hearings = len({surv_by_wk[w]["hearing_key"] for w in comp})
                comp_years = [int(surv_by_wk[w]["hearing_year"]) for w in comp if surv_by_wk[w]["hearing_year"] is not None]
                tier = orig_ppl["admission_tier"] if orig_ppl else surv_by_wk[new_anc]["admission_tier"]
                basis = orig_ppl["admission_basis"] if orig_ppl else surv_by_wk[new_anc]["admission_basis"]
                okind = orig_ppl["ct_org_kind"] if orig_ppl else surv_by_wk[new_anc]["ct_org_kind"]
                src_sha = orig_adm["source_sha256"] if orig_adm else bundle.source_sha_by_table["people"]

                # P1-1: Never admit a stale 1-hearing `tier_2d_repeat_witness` singleton after reserved splits,
                # and always recompute `repeat_hearings:{comp_hearings}` for surviving multi-hearing sub-clusters.
                if tier == TIER_2D_REPEAT_WITNESS:
                    if comp_hearings < 2:
                        has_official_kind = any(
                            surv_by_wk[w]["ct_org_kind"] in PUBLIC_OFFICIAL_CT_ORG_KINDS for w in comp
                        )
                        has_bio_member = any(
                            surv_by_wk[w]["admission_tier"] == TIER_2D_BIO_CORROBORATED for w in comp
                        )
                        if has_official_kind:
                            tier = TIER_2C_PUBLIC_OFFICIAL
                            off_kind = next(
                                surv_by_wk[w]["ct_org_kind"]
                                for w in comp
                                if surv_by_wk[w]["ct_org_kind"] in PUBLIC_OFFICIAL_CT_ORG_KINDS
                            )
                            okind = off_kind
                            basis = f"ct_org_kind:{off_kind}"
                        elif has_bio_member:
                            tier = TIER_2D_BIO_CORROBORATED
                            basis = "bio_corroborated"
                        else:
                            result.stats["net_new_people:dropped_sub_repeat_singleton"] += 1
                            continue
                    else:
                        basis = f"repeat_hearings:{comp_hearings}"

                rebuilt_people_rows.append({
                    "anchor_system": SYSTEM_WITNESS,
                    "anchor_identifier": new_anc,
                    "source_identifier_raw": new_anc,
                    "canonical_name": canon_name,
                    "birth_year": orig_ppl["birth_year"] if orig_ppl else None,
                    "primary_role": orig_ppl["primary_role"] if orig_ppl else PRIMARY_ROLE_WITNESS,
                    "status": orig_ppl["status"] if orig_ppl else "active",
                    "audience": orig_ppl["audience"] if orig_ppl else PUBLIC_AUDIENCE,
                    "audience_ruling": orig_ppl["audience_ruling"] if orig_ppl else WITNESS_PUBLICATION_V3,
                    "aliases": comp_aliases,
                    "admission_tier": tier,
                    "admission_basis": basis,
                    "cluster_size": len(comp),
                    "distinct_hearing_count": comp_hearings,
                    "min_hearing_year": min(comp_years) if comp_years else None,
                    "max_hearing_year": max(comp_years) if comp_years else None,
                    "ct_org_kind": okind,
                    "locator": surv_by_wk[new_anc]["locator"],
                })
                rebuilt_adm_rows.append({
                    "anchor_witness_key": new_anc,
                    "admission_tier": tier,
                    "admission_basis": basis,
                    "appearance_count": len(comp),
                    "distinct_hearing_count": comp_hearings,
                    "ct_org_kind": okind,
                    "primary_role": orig_adm["primary_role"] if orig_adm else PRIMARY_ROLE_WITNESS,
                    "method_version": orig_adm["method_version"] if orig_adm else METHOD_MINT,
                    "actor": orig_adm["actor"] if orig_adm else actor,
                    "ruling": orig_adm["ruling"] if orig_adm else WITNESS_PUBLICATION_V3,
                    "audience": INTERNAL_AUDIENCE,
                    "locator": surv_by_wk[new_anc]["locator"],
                    "source_sha256": src_sha,
                })
                for w in comp:
                    m = surv_by_wk[w]
                    rebuilt_mem_rows.append({
                        "anchor_system": SYSTEM_WITNESS,
                        "anchor_identifier": new_anc,
                        "source_system": m["source_system"],
                        "source_identifier": w,
                        "is_primary": w == new_anc,
                        "valid_from": m["valid_from"],
                        "valid_through": m["valid_through"],
                        "scrubbed_name": m["scrubbed_name"],
                        "admission_tier": tier,
                        "admission_basis": basis,
                        "hearing_key": m["hearing_key"],
                        "hearing_year": m["hearing_year"],
                        "ct_org_kind": m["ct_org_kind"],
                        "locator": m["locator"],
                    })
                result.stats["net_new_people:reanchored_subclusters"] += 1

        if rebuilt_people_rows:
            work_people = pa.concat_tables([unaffected_people, _table_from_rows(rebuilt_people_rows, work_people.schema)])
            work_memberships = pa.concat_tables([
                unaffected_memberships,
                _table_from_rows(rebuilt_mem_rows, work_memberships.schema),
            ])
            work_admissions = pa.concat_tables([
                unaffected_admissions,
                _table_from_rows(rebuilt_adm_rows, work_admissions.schema),
            ])
        else:
            work_people = unaffected_people
            work_memberships = unaffected_memberships
            work_admissions = unaffected_admissions

    # 2. Columnar `land_people_bulk` with primary `valid_from` projected cleanly onto `candidates_tbl` (`0` NULLs!).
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
    candidates_tbl = work_people.select(cand_cols)
    if work_people.num_rows > 0 and work_memberships.num_rows > 0:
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
        extra_ids_tbl = extra_ids_tbl.set_column(
            vf_idx, extra_ids_tbl.schema.field(vf_idx), clamped_vf
        )
    wit_pattern = system_pattern(SYSTEM_WITNESS) or r"^[0-9a-f]{16}$"
    reserved_tuples = {(SYSTEM_WITNESS, wk) for wk in reserved_wks}

    people_landing = land_people_bulk(
        candidates_tbl,
        patterns={SYSTEM_WITNESS: wit_pattern},
        reserved=reserved_tuples,
        extra_identifiers=extra_ids_tbl if extra_ids_tbl.num_rows > 0 else None,
        allowed_roles=PERSON_PRIMARY_ROLES,
        default_audience=INTERNAL_AUDIENCE,
        source_sha256=bundle.source_sha_by_table["people"],
        method_version=METHOD_MINT,
    )
    result.people_landing = people_landing
    result.stats["net_new_people:admitted"] = people_landing.entities.num_rows
    result.stats["net_new_people:identifiers"] = people_landing.identifiers.num_rows
    result.stats["net_new_people:labels"] = people_landing.labels.num_rows
    result.stats["net_new_people:bulk_queue"] = len(people_landing.queue)

    # Synchronize `admissions` strictly 1:1 with admitted anchors (never leaking reserved/rejected anchors).
    if people_landing.entities.num_rows > 0 and work_admissions.num_rows > 0:
        admitted_anchors_arr = people_landing.entities["anchor_identifier"]
        adm_filtered = work_admissions.filter(
            pc.is_in(work_admissions["anchor_witness_key"], value_set=admitted_anchors_arr)
        )
        sort_idx = pc.sort_indices(adm_filtered["anchor_witness_key"])
        result.admissions = adm_filtered.take(sort_idx)
    else:
        result.admissions = _empty_table(WITNESS_PUBLIC_MINT_ADMISSIONS_SCHEMA)
    result.stats["admissions:admitted"] = result.admissions.num_rows

    # 3. Columnar L1 claims filtered strictly to admitted net-new identifiers.
    admitted_ids_arr = people_landing.identifiers["source_identifier"]
    admitted_mem = work_memberships.filter(
        pc.is_in(work_memberships["source_identifier"], value_set=admitted_ids_arr)
    )
    result.claims_bulk = _build_claims_bulk_arrow(
        admitted_mem,
        source_name=bundle.source_name_by_table["memberships"],
        source_sha256=bundle.source_sha_by_table["memberships"],
        claim_source=METHOD_MINT,
    )
    result.stats["claims_bulk:total"] = result.claims_bulk.num_rows

    # 4. Positive intra-witness merge judgements (only when BOTH endpoints landed on an admitted entity).
    #    Filter column-wise in Arrow and stream small batches with `sys.intern` on repeated low-cardinality
    #    strings so peak Python tracemalloc stays well below 50 MiB even at 33k+ dedupe edges.
    dedupe_src_name = sys.intern(bundle.source_name_by_table["dedupe_links"])
    dedupe_src_sha = sys.intern(bundle.source_sha_by_table["dedupe_links"])
    actor_i = sys.intern(actor)
    if bundle.dedupe_links.num_rows > 0:
        if admitted_ids_arr.length() > 0:
            both_admitted = pc.and_(
                pc.is_in(bundle.dedupe_links["left_source_identifier"], value_set=admitted_ids_arr),
                pc.is_in(bundle.dedupe_links["right_source_identifier"], value_set=admitted_ids_arr),
            )
            admitted_dedupe = bundle.dedupe_links.filter(both_admitted)
            skipped_unadmitted = bundle.dedupe_links.num_rows - admitted_dedupe.num_rows
        else:
            admitted_dedupe = bundle.dedupe_links.slice(0, 0)
            skipped_unadmitted = bundle.dedupe_links.num_rows
        if skipped_unadmitted:
            result.stats["dedupe_links:skipped_unadmitted"] += skipped_unadmitted
        dedupe_proj = admitted_dedupe.select([
            "left_source_system",
            "left_source_identifier",
            "right_source_system",
            "right_source_identifier",
            "judgement",
            "evidence_grade",
            "method_version",
            "rationale",
            "locator",
        ])
        for batch in dedupe_proj.to_batches(max_chunksize=2048):
            for ls, li, rs, ri, jdg, grd, mth, rat, loc in zip(
                batch.column(0).to_pylist(),
                batch.column(1).to_pylist(),
                batch.column(2).to_pylist(),
                batch.column(3).to_pylist(),
                batch.column(4).to_pylist(),
                batch.column(5).to_pylist(),
                batch.column(6).to_pylist(),
                batch.column(7).to_pylist(),
                batch.column(8).to_pylist(),
                strict=True,
            ):
                ls_i = sys.intern(ls)
                rs_i = sys.intern(rs)
                left = (ls_i, li)
                right = (rs_i, ri)
                if left > right:
                    left, right = right, left
                result.judgements.append({
                    "kind": "person",
                    "left": left,
                    "right": right,
                    "judgement": sys.intern(jdg),
                    "grade": sys.intern(grd),
                    "method": sys.intern(mth),
                    "actor": actor_i,
                    "created_at": bundle.fetched_at,
                    "rationale": rat,
                    "locator": loc,
                    "source": dedupe_src_name,
                    "source_sha256": dedupe_src_sha,
                    "audience": PUBLIC_AUDIENCE,
                    "audience_ruling": WITNESS_PUBLICATION_V3,
                })
                result.stats["dedupe_links:ready"] += 1

    # 5. Held / closed review-queue rows bound with `source_sha256` (streamed in Arrow batches).
    held_sha = sys.intern(bundle.source_sha_by_table["held_candidates"])
    seen_qids: set[str] = set()
    if bundle.held_candidates.num_rows > 0:
        held_proj = bundle.held_candidates.select([
            "entity_kind",
            "category",
            "ruling",
            "reason",
            "left_source_system",
            "left_source_identifier",
            "right_source_system",
            "right_source_identifier",
            "proposed",
            "evidence_grade",
            "method_version",
            "locator",
            "detail",
        ])
        for batch in held_proj.to_batches(max_chunksize=2048):
            for ek, cat, rul, rsn, ls, li, rs, ri, prop, grd, mth, loc, det in zip(
                batch.column(0).to_pylist(),
                batch.column(1).to_pylist(),
                batch.column(2).to_pylist(),
                batch.column(3).to_pylist(),
                batch.column(4).to_pylist(),
                batch.column(5).to_pylist(),
                batch.column(6).to_pylist(),
                batch.column(7).to_pylist(),
                batch.column(8).to_pylist(),
                batch.column(9).to_pylist(),
                batch.column(10).to_pylist(),
                batch.column(11).to_pylist(),
                batch.column(12).to_pylist(),
                strict=True,
            ):
                ls_i = sys.intern(ls)
                left_t = (ls_i, li)
                right_t = (sys.intern(rs), ri) if (rs is not None and ri is not None) else None
                if right_t is not None and left_t > right_t:
                    left_t, right_t = right_t, left_t
                cat_i = sys.intern(cat)
                ek_i = sys.intern(ek)
                mth_i = sys.intern(mth)
                qid = f"rq-{_sha16(cat_i, ek_i, *left_t, *(right_t or (None, None)), mth_i, loc)}"
                if qid in seen_qids:
                    continue
                seen_qids.add(qid)
                result.held_queue.append({
                    "queue_id": qid,
                    "category": cat_i,
                    "reason": sys.intern(rsn),
                    "entity_kind": ek_i,
                    "left_source_system": left_t[0],
                    "left_source_identifier": left_t[1],
                    "right_source_system": right_t[0] if right_t else None,
                    "right_source_identifier": right_t[1] if right_t else None,
                    "proposed": sys.intern(prop),
                    "evidence_grade": sys.intern(grd) if grd is not None else None,
                    "method_version": mth_i,
                    "locator": loc,
                    "detail": det,
                    "source_sha256": held_sha,
                })
                result.held_decided[qid] = sys.intern(rul)
                result.stats[f"queue:{cat_i}"] += 1

    result.held_queue.sort(key=lambda r: r["queue_id"])
    return result


# --- Stratified Blind-Audit Sampler & Precision Gate Registry Entries -----------------------------


def draw_blind_audit_samples(
    bundle: WitnessPublicMintBundle,
    *,
    official_n: int = AUDIT_OFFICIAL_DEDUPE_N,
    repeat_n: int = AUDIT_REPEAT_DEDUPE_N,
    single_official_n: int = AUDIT_SINGLE_OFFICIAL_SPOTCHECK_N,
    seed: str = AUDIT_SAMPLE_SEED,
) -> dict[str, list[dict[str, Any]]]:
    """Draw deterministic seeded blind-audit SRS samples:
    - ``official_dedupe_audit`` (default ``n = 75`` from Tier 2C intra-witness edges)
    - ``repeat_dedupe_audit`` (default ``n = 100`` from Tier 2D intra-witness edges)
    - ``single_official_spotcheck`` (default ``n = 30`` single-appearance Tier 2C minted officials)
    """
    all_links = sorted(
        bundle.dedupe_links.to_pylist(),
        key=lambda r: (r["method_version"], r["left_source_identifier"], r["right_source_identifier"]),
    )
    tier_2c_pool = [r for r in all_links if r["method_version"] == METHOD_OFFICIAL_DEDUPE]
    tier_2d_pool = [r for r in all_links if r["method_version"] == METHOD_REPEAT_DEDUPE]

    if official_n > len(tier_2c_pool):
        raise ValueError(f"Tier 2C audit quota {official_n} exceeds pool size {len(tier_2c_pool)}")
    if repeat_n > len(tier_2d_pool):
        raise ValueError(f"Tier 2D audit quota {repeat_n} exceeds pool size {len(tier_2d_pool)}")

    rng_2c = random.Random(f"{seed}:official_dedupe")
    picked_2c = sorted(
        rng_2c.sample(tier_2c_pool, official_n),
        key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]),
    )

    rng_2d = random.Random(f"{seed}:repeat_dedupe")
    picked_2d = sorted(
        rng_2d.sample(tier_2d_pool, repeat_n),
        key=lambda r: (r["left_source_identifier"], r["right_source_identifier"]),
    )

    single_official_pool = sorted(
        [
            r
            for r in bundle.people.to_pylist()
            if r["admission_tier"] == TIER_2C_PUBLIC_OFFICIAL and int(r["cluster_size"]) == 1
        ],
        key=lambda r: r["anchor_identifier"],
    )
    n_spot = min(single_official_n, len(single_official_pool))
    rng_spot = random.Random(f"{seed}:single_official_spotcheck")
    picked_spot = sorted(
        rng_spot.sample(single_official_pool, n_spot),
        key=lambda r: r["anchor_identifier"],
    )

    return {
        "official_dedupe_audit": picked_2c,
        "repeat_dedupe_audit": picked_2d,
        "single_official_spotcheck": picked_spot,
    }


def audit_registry_entries(
    *,
    optional: bool = True,
    overrides: Mapping[str, Mapping[str, Any]] | None = None,
) -> tuple[PostEstimateAuditEntry, ...]:
    """Return digest-pinned ``PostEstimateAuditEntry`` objects for Wave 2B precision gating."""
    entries: list[PostEstimateAuditEntry] = []
    for key in ("official_dedupe_audit", "repeat_dedupe_audit"):
        meta = dict(AUDIT_PINNED_META[key])
        if overrides and key in overrides:
            meta.update(overrides[key])
        n_h = int(meta["N_h"])
        n = int(meta["n"])
        if n_h < 1 or n < 1:
            continue
        stratum = str(meta["stratum"])
        successes = int(meta["successes"])
        census = bool(meta.get("census", False))
        expected_sha = meta.get("expected_sha256")
        entries.append(
            PostEstimateAuditEntry(
                stratum=stratum,
                evidence_pin=str(meta["evidence_pin"]),
                N_h=n_h,
                n=n,
                successes=successes,
                census=census,
                optional=optional,
                expected_sha256=str(expected_sha) if expected_sha else None,
                validator=make_json_audit_validator(
                    stratum=stratum,
                    N_h=n_h,
                    n=n,
                    successes=successes,
                    census=census,
                ),
            )
        )
    return tuple(entries)


# --- CLI Entrypoint -------------------------------------------------------------------------------


def run_cli(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for building the corroborated ``WITNESS-PUBLIC-MINT`` bundle."""
    parser = argparse.ArgumentParser(
        description="Build the corroborated WITNESS-PUBLIC-MINT bundle and witness_public_mint_admissions.parquet."
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        required=True,
        help="Directory holding the 6 pinned CT release Parquets (e.g. CT-OFFICIALS/raw).",
    )
    parser.add_argument(
        "--bundle-dir",
        type=Path,
        required=True,
        help="Target WITNESS-PUBLIC-MINT acquisition directory (creates out/ and RECEIPTS.json).",
    )
    parser.add_argument(
        "--catalog-linked-dir",
        type=Path,
        default=None,
        help="Optional read-only seed-v34 catalog or linked/ directory for exclusions and federal org bridge.",
    )
    parser.add_argument(
        "--witness-links-v2-dir",
        type=Path,
        default=None,
        help="Optional WITNESS-LINKS-V2 directory whose linked witness_keys are excluded (auto-checked if sibling exists).",
    )
    parser.add_argument(
        "--dedupe-signals-path",
        type=Path,
        default=None,
        help="Optional Stream 1A internal_dedupe_signals.parquet path (internal_evidence_only).",
    )
    parser.add_argument(
        "--challenge-jsonl",
        type=Path,
        default=None,
        help="Optional evaluation/challenge.jsonl path for known person negatives.",
    )
    parser.add_argument(
        "--include-1h-institutional",
        action="store_true",
        default=False,
        help="Opt-in Option B: also admit clean 1-hearing institutional witnesses with valid CT organizations.",
    )
    parser.add_argument(
        "--no-verify-pins",
        action="store_true",
        help="Skip upstream CT SHA-256 pin verification (synthetic test fixtures only).",
    )
    parser.add_argument(
        "--generated-at",
        type=str,
        default=None,
        help="Optional deterministic ISO-8601 UTC timestamp for RECEIPTS.json.",
    )
    args = parser.parse_args(argv)

    bundle_dir = args.bundle_dir.expanduser().resolve()
    wl2_dir = args.witness_links_v2_dir
    if wl2_dir is None:
        sibling = bundle_dir.parent / "WITNESS-LINKS-V2"
        if (sibling / "RECEIPTS.json").is_file():
            wl2_dir = sibling

    manifest = build_witness_public_mint_bundle(
        args.raw_dir,
        bundle_dir / "out",
        catalog_linked_dir=args.catalog_linked_dir,
        witness_links_v2_dir=wl2_dir,
        dedupe_signals_path=args.dedupe_signals_path,
        challenge_path=args.challenge_jsonl,
        include_1h_institutional=args.include_1h_institutional,
        receipts_path=bundle_dir / "RECEIPTS.json",
        verify_pins=not args.no_verify_pins,
        generated_at=args.generated_at,
    )
    print(json.dumps(manifest["counts"], indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(run_cli())
