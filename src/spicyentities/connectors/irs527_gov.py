"""IRS Section 527 governance & related-entities connector (Wave 2B).

Operates strictly on Form 8871 governance tables from ``spicygov/irs-527``:
- ``irs527_directors.parquet`` (192.7K rows -> ``political_org_director_of``)
- ``irs527_related_entities.parquet`` (65.2K rows -> ``affiliated_organization`` /
  ``connected_organization``)
- Optional ``irs527_form8871.parquet`` (78.8K rows -> filing dates & ``related_entity_bypass``)

Hard fail-closed guarantees:
1. **HARD STATUTORY WALL (``52 U.S.C. 30111(a)(4)``):** Explicitly refuses ANY input
   pin, path, basename, or Parquet schema matching ``irs527_contribution*``,
   ``irs527_form8872*``, ``irs527_expenditure*``, or any ``guards.CONTRIBUTION_TABLE_PATTERNS``
   / ``DISCLOSURE_TABLE_PATTERNS`` with ``StatutoryWallViolationError``.
2. **Literal placeholder & PII hygiene:** Strips literal ``"same"`` / ``"same as ..."`` /
   ``"no@email"`` / ``"none"`` / ``"n/a"`` / ``"see attached"`` / blank-date placeholders
   safely; NEVER reads or emits ``entity_address_*``, ``mailing_address_*``, or ``email_address``.
3. **Zero unvetted private individual mints & zero bare-EIN merges:**
   - Never emits ``entity_obs`` or ``id_claim`` rows.
   - Binds 527 filer organizations ONLY on unique ``(ein, normalized_name)`` agreement
     with an active publishable org in ``base``.
   - Binds ``irs527_directors`` person edges ONLY to corroborated already-publishable
     non-judicial civic people (holding ambiguous multi-person namesakes in ``review_queue``).
   - Emits ``irs527_related_entities`` org-to-org ``connected_organization`` /
     ``affiliated_organization`` links strictly on corroborated publishable targets
     (uncorroborated target names emit as ``org_mention`` with ``audience="internal_evidence_only"``).
"""

from __future__ import annotations

import json
import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds

from spicyentities.connector_engine import ConnectorEngineError, StatutoryWallViolationError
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
from spicyentities.names import normalize_name, normalized_sql, registered_sql
from spicyentities.relationships import mention_identifier

# ---------------------------------------------------------------------------
# Constants, Statutory Wall Patterns & Placeholder Hygiene
# ---------------------------------------------------------------------------

IRS527_DIRECTOR_REL_TYPE = "political_org_director_of"
IRS527_AFFILIATED_REL_TYPE = "affiliated_organization"
IRS527_CONNECTED_REL_TYPE = "connected_organization"

IRS527_DIRECTORS_ASSERTER = "irs527:directors"
IRS527_RELATED_ASSERTER = "irs527:related-entities"
IRS527_METHOD = "irs527-gov@v1"

IRS527_NAMESAKE_CATEGORY = "irs527-director-namesake-ambiguous"
IRS527_NAMESAKE_RULING = "irs527-director-namesake-ambiguous"

# Stream 2B additions to CONTRIBUTION_TABLE_PATTERNS (mirrored in stream_2b.json for 2-INT).
IRS527_FORBIDDEN_TABLE_PATTERNS: tuple[str, ...] = (
    "irs527_contribution%",
    "irs527_form8872%",
    "irs527_expenditure%",
    "%8872%",
)
_IRS527_FORBIDDEN_COLUMNS: frozenset[str] = frozenset({
    "contributor_name",
    "contributor_address_1",
    "contributor_employer",
    "contributor_occupation",
    "contribution_amount",
    "contribution_date",
    "sched_a_id",
    "sched_b_id",
    "total_sched_a",
    "total_sched_b",
    "expenditure_amount",
    "recipient_amount",
})

# Default live generation digest from publication.v2.json (`irs527_directors.parquet`).
IRS527_DIRECTORS_LIVE_SHA256 = (
    "dbbbc5665213f8ac5365ac5df2a78030dac877efd63c9c7972849de8a1b695a7"
)

_ALLOWED_PERSON_ROLES: frozenset[str] = frozenset({
    "legislator",
    "executive_official",
    "lobbyist",
    "hearing_witness",
    "witness",
    "federal_candidate",
    "candidate",
    "sec_insider",
})
_ALLOWED_PERSON_SYSTEMS: frozenset[str] = frozenset({
    "bioguide",
    "lda_lobbyist",
    "ct_witness_appearance",
    "fec_candidate",
    "senate_nomination",
    "sec_person",
})
_JUDICIAL_ROLES: frozenset[str] = frozenset({"judge", "non_article_iii_judge"})
_JUDICIAL_SYSTEMS: frozenset[str] = frozenset({"fjc", "courtlistener_person", "scdb_justice"})
_ALLOWED_ORG_SYSTEMS: frozenset[str] = frozenset({
    "fec_committee",
    "sam",
    "sec",
    "ipeds_unitid",
    "ipeds_system",
    "fdic_cert",
    "ror",
    "federal_agencies",
})
_CORROBORATING_ORG_REL_TYPES: tuple[str, ...] = (
    "testified_representing",
    "lobbied_for",
    "lobbyist_at",
    "director_of",
    "officer_of",
    "appointed_to",
    "former_official_of",
)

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

_PLACEHOLDER_EXACT: frozenset[str] = frozenset({
    "",
    "same",
    "same as above",
    "same as mailing",
    "same as mailing address",
    "same as organization",
    "same as org",
    "same as committee",
    "same as custodian",
    "no email",
    "no@email",
    "no@email.com",
    "none",
    "none listed",
    "none applicable",
    "n a",
    "na",
    "n/a",
    "not applicable",
    "see attached",
    "see schedule",
    "see list",
    "see form",
    "unknown",
    "tbd",
    "null",
    "blank",
    "self",
})
_EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+(?:\.[A-Za-z]{2,})?$")
_CONNECTED_REL_RE = re.compile(r"\bconnected\b", re.IGNORECASE)
_NOT_CONNECTED_RE = re.compile(r"\b(?:not|non|un)\s*[-]?\s*connected\b", re.IGNORECASE)
_TRUTHY_BYPASS: frozenset[str] = frozenset({"1", "true", "t", "y", "yes"})
_MIN_VALID_DATE = date(1950, 1, 1)


# ---------------------------------------------------------------------------
# Helpers: Statutory Wall, Placeholder Cleaning, Bounded DuckDB, Name Parsing
# ---------------------------------------------------------------------------


def _connect_bounded_duckdb() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit = '2GB'")
    con.execute("SET threads = 3")
    con.execute("SET preserve_insertion_order = false")
    con.execute("SET TimeZone = 'UTC'")
    return con


def _register_parquet_safe(con: duckdb.DuckDBPyConnection, view_name: str, path: Path) -> None:
    """Register a Parquet file or partitioned directory safely regardless of glob metacharacters."""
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


def enforce_irs527_statutory_wall(
    input_pins: dict[str, ConnectorInputPin] | Any,
    *,
    connector_name: str = "irs527_gov",
) -> None:
    """Fail-closed 52 U.S.C. 30111(a)(4) / 5 U.S.C. 13107 gate over ALL provided pins."""
    all_contrib_patterns = (*CONTRIBUTION_TABLE_PATTERNS, *IRS527_FORBIDDEN_TABLE_PATTERNS)
    for key, pin in input_pins.items():
        p = Path(pin.path)
        candidates = [
            str(key),
            str(pin.system),
            p.stem,
            p.name,
            *p.parts,
        ]
        for cand in candidates:
            if _like_matches_any(cand, all_contrib_patterns):
                raise StatutoryWallViolationError(
                    f"Connector {connector_name!r}: 52 U.S.C. 30111(a)(4) statutory wall refuses "
                    f"IRS 527 contribution/Form 8872/expenditure input {cand!r}"
                )
            if _like_matches_any(cand, DISCLOSURE_TABLE_PATTERNS):
                raise StatutoryWallViolationError(
                    f"Connector {connector_name!r}: 5 U.S.C. 13107 statutory wall refuses disclosure input {cand!r}"
                )


def clean_irs527_text(value: str | None) -> str | None:
    """Strip literal ``'same'``, ``'no@email'``, email tokens, and blank/N/A placeholders."""
    if value is None:
        return None
    cleaned = " ".join(str(value).split()).strip()
    if not cleaned:
        return None
    lowered = cleaned.lower()
    if lowered in _PLACEHOLDER_EXACT or _EMAIL_RE.fullmatch(cleaned):
        return None
    norm = normalize_name(cleaned)
    if norm in _PLACEHOLDER_EXACT:
        return None
    if norm.startswith("same as ") or norm == "same":
        return None
    return cleaned


def parse_safe_irs527_date(value: Any, *, max_valid_date: date) -> date | None:
    """Parse an IRS 527 date/timestamp safely, rejecting blank/zero/out-of-range placeholders."""
    if value is None:
        return None
    if isinstance(value, datetime):
        parsed = value.date()
    elif isinstance(value, date):
        parsed = value
    else:
        raw = str(value).strip()
        if not raw or raw in ("00000000", "0000-00-00", "9999-12-31", "same", "none", "n/a"):
            return None
        parsed = None
        # Handle ISO-8601 date/timestamp prefix (YYYY-MM-DD...)
        if len(raw) >= 10 and raw[4] == "-" and raw[7] == "-":
            try:
                parsed = date.fromisoformat(raw[:10])
            except ValueError:
                parsed = None
        # Handle compact YYYYMMDD
        if parsed is None and len(raw) == 8 and raw.isdigit():
            try:
                parsed = date(int(raw[0:4]), int(raw[4:6]), int(raw[6:8]))
            except ValueError:
                parsed = None
        if parsed is None:
            return None
    if parsed < _MIN_VALID_DATE or parsed > max_valid_date:
        return None
    return parsed


def _strip_affixes(tokens: list[str]) -> tuple[list[str], str]:
    cleaned = [t for t in tokens if t]
    suffix = ""
    while cleaned and cleaned[0] in _HONORIFIC_TOKENS:
        cleaned.pop(0)
    while cleaned and (cleaned[-1] in _SUFFIX_TOKENS or cleaned[-1] in _HONORIFIC_TOKENS):
        tok = cleaned.pop()
        if tok in _SUFFIX_TOKENS and not suffix:
            suffix = tok
    cleaned = [t for t in cleaned if t not in _HONORIFIC_TOKENS]
    return cleaned, suffix


@dataclass(frozen=True, slots=True)
class Parsed527Name:
    first: str
    middle: str
    last: str
    suffix: str

    @property
    def first_last(self) -> tuple[str, str]:
        return (self.first, self.last)


def _is_comma_trailing_affix(raw_name: str) -> bool:
    if "," not in raw_name:
        return False
    after_toks = normalize_name(raw_name.split(",", 1)[1]).split()
    return bool(after_toks) and all(
        t in _SUFFIX_TOKENS or t in _HONORIFIC_TOKENS or t in ("d", "m", "j") for t in after_toks
    )


def parse_527_person_name(raw_name: str | None) -> Parsed527Name | None:
    cleaned = clean_irs527_text(raw_name)
    if cleaned is None:
        return None
    if "," in cleaned and not _is_comma_trailing_affix(cleaned):
        parts = [p.strip() for p in cleaned.split(",", 1)]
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
        return Parsed527Name(first=first, middle=middle, last=last, suffix=suffix)

    # Strip any trailing credential comma segment (e.g. ", Esq." or ", Ph.D.") before tokenizing.
    core_text = cleaned.split(",", 1)[0] if _is_comma_trailing_affix(cleaned) else cleaned
    suffix_from_comma = ""
    if _is_comma_trailing_affix(cleaned):
        _, suffix_from_comma = _strip_affixes(normalize_name(cleaned.split(",", 1)[1]).split())
    toks, suffix = _strip_affixes(normalize_name(core_text).split())
    suffix = suffix or suffix_from_comma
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
    return Parsed527Name(first=first, middle=middle, last=last, suffix=suffix)


def _names_compatible(
    left: Parsed527Name,
    right: Parsed527Name,
) -> tuple[bool, bool, bool, bool]:
    if left.first != right.first or left.last != right.last:
        return False, False, False, False

    if left.suffix and right.suffix:
        if left.suffix != right.suffix:
            return False, False, False, False
        exact_suffix = True
    elif not left.suffix and not right.suffix:
        exact_suffix = True
    else:
        exact_suffix = False

    lm = left.middle.split()[0] if left.middle else ""
    rm = right.middle.split()[0] if right.middle else ""
    if lm and rm:
        if lm == rm:
            return True, len(lm) >= 2, True, exact_suffix
        if (len(lm) == 1 and rm.startswith(lm)) or (len(rm) == 1 and lm.startswith(rm)):
            return True, False, True, exact_suffix
        return False, False, False, False
    return True, False, False, exact_suffix


def classify_related_entity_predicate(entity_relationship: str | None) -> tuple[str, str | None]:
    """Classify an IRS 527 related-entity relationship text into ``connected_organization`` or ``affiliated_organization``."""
    clean_rel = clean_irs527_text(entity_relationship)
    if clean_rel and _CONNECTED_REL_RE.search(clean_rel) and not _NOT_CONNECTED_RE.search(clean_rel):
        return IRS527_CONNECTED_REL_TYPE, clean_rel
    return IRS527_AFFILIATED_REL_TYPE, clean_rel


# ---------------------------------------------------------------------------
# Default Attestation & Visual Review Receipt
# ---------------------------------------------------------------------------


def _default_irs527_attestation() -> StatutoryWallAttestation:
    return StatutoryWallAttestation(
        excludes_52_usc_30111_a_4=True,
        excludes_5_usc_13107=True,
        excludes_daniel_anderl_pii=True,
        ein_never_merge_key=True,
        private_individuals_internal=True,
        notes=(
            "IRS Section 527 Form 8871 governance only (irs527_directors, irs527_related_entities, "
            "irs527_form8871); irs527_contribution*, irs527_form8872*, and irs527_expenditure* are "
            "refused fail-closed under 52 U.S.C. 30111(a)(4); zero address reads, zero person minting."
        ),
    )


def _default_irs527_visual_ref() -> RawVisualReviewRef:
    return RawVisualReviewRef(
        ticket_id="ss-irs527-gov-wave2b",
        review_doc_path="artifacts/spicyentities-wave2-visual-reviews-20261223/VISUAL-REVIEW.md",
        original_path="corpora/spicyregs/raw/objects/sha256/62/628a4b3d6fb3360b61c00cf0cead0c0c0c6b50a0517c7c8b8472305246ee943d",
        original_sha256="628a4b3d6fb3360b61c00cf0cead0c0c0c6b50a0517c7c8b8472305246ee943d",
        locator_or_page="FullDataFile.txt#L1,L2,L3,L4,L8,L16647,L30445,L157279,L307198 (Types 1, D, R)",
        viewed_image_path="artifacts/spicyentities-wave2-visual-reviews-20261223/images/02_irs527_gov.png",
        sample_limits=(
            "Visually inspected PolOrgsFullData.zip FullDataFile.txt Types 1, D, R (148 upstream isql-truncated lines "
            "quarantined by ss-gmq1; 5 empty bypass indicators; Type 1/D street/email PII strictly excluded; zero Type 2/A/B reads)."
        ),
        disposition="corrected",
    )


# ---------------------------------------------------------------------------
# Irs527GovernanceConnector
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Irs527GovernanceConnector:
    """IRS Section 527 Form 8871 directors & related-entities governance connector (Wave 2B)."""

    name: str = "irs527_gov"
    version: str = "1.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "tier1_minted"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=_default_irs527_attestation
    )
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=_default_irs527_visual_ref)
    lineage_entry_ref: str = "evaluation/lineage.md#irs-527-governance"
    identifier_systems: tuple[str, ...] = (
        "bioguide",
        "lda_lobbyist",
        "ct_witness_appearance",
        "fec_candidate",
        "senate_nomination",
        "sec_person",
        "fec_committee",
        "sam",
        "sec",
        "ipeds_unitid",
        "ipeds_system",
        "fdic_cert",
        "ror",
        "federal_agencies",
    )
    relationship_types: tuple[str, ...] = (
        IRS527_DIRECTOR_REL_TYPE,
        IRS527_AFFILIATED_REL_TYPE,
        IRS527_CONNECTED_REL_TYPE,
    )
    asserters: tuple[str, ...] = (
        IRS527_DIRECTORS_ASSERTER,
        IRS527_RELATED_ASSERTER,
    )
    directors_pin_key: str = "irs527-directors"
    related_pin_key: str = "irs527-related-entities"
    form8871_pin_key: str = "irs527-form8871"
    input_pins: Mapping[str, ConnectorInputPin] = field(default_factory=dict)

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        effective_pins: dict[str, ConnectorInputPin] = {**self.input_pins, **ctx.input_pins}
        # 1. HARD STATUTORY WALL FIRST — refuse ANY contribution / Form 8872 / expenditure pin immediately!
        enforce_irs527_statutory_wall(effective_pins, connector_name=self.name)

        directors_pin = effective_pins.get(self.directors_pin_key)
        related_pin = effective_pins.get(self.related_pin_key)
        form8871_pin = effective_pins.get(self.form8871_pin_key)

        if directors_pin is None and related_pin is None:
            raise ConnectorEngineError(
                f"Connector {self.name!r} requires at least one of {self.directors_pin_key!r} or "
                f"{self.related_pin_key!r} in ctx.input_pins"
            )

        used_pins: list[ConnectorInputPin] = []
        directors_sha: str | None = None
        related_sha: str | None = None
        if directors_pin is not None:
            directors_sha, _ = verify_input_pin(directors_pin)
            used_pins.append(directors_pin)
        if related_pin is not None:
            related_sha, _ = verify_input_pin(related_pin)
            used_pins.append(related_pin)
        if form8871_pin is not None:
            verify_input_pin(form8871_pin)
            used_pins.append(form8871_pin)

        for alias in ("linked/organizations", "linked/people", "linked/entity-identifiers"):
            if alias not in ctx.base_tables:
                raise ConnectorEngineError(f"Connector {self.name!r} requires base table {alias!r}")

        max_valid_date = ctx.as_of + timedelta(days=366)
        created_at = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)
        actor = f"connector:{self.name}@{self.version}"

        con = _connect_bounded_duckdb()
        try:
            # Verify schemas of allowed inputs do not smuggle Form 8872 / Schedule A / Schedule B columns.
            for pin_label, pin_obj in (
                ("raw_directors", directors_pin),
                ("raw_related", related_pin),
                ("raw_form8871", form8871_pin),
            ):
                if pin_obj is None:
                    continue
                _register_parquet_safe(con, pin_label, pin_obj.path)
                cols = {str(r[0]).lower() for r in con.execute(f"DESCRIBE {pin_label}").fetchall()}
                if bad_cols := sorted(cols & _IRS527_FORBIDDEN_COLUMNS):
                    raise StatutoryWallViolationError(
                        f"Connector {self.name!r}: 52 U.S.C. 30111(a)(4) statutory wall refuses "
                        f"contribution/8872 columns {bad_cols} in {pin_obj.path.name!r}"
                    )

            # Load frozen base snapshot tables.
            _register_parquet_safe(con, "b_orgs", ctx.base_tables["linked/organizations"])
            _register_parquet_safe(con, "b_people", ctx.base_tables["linked/people"])
            _register_parquet_safe(con, "b_ids", ctx.base_tables["linked/entity-identifiers"])

            if "linked/entity-redirects" in ctx.base_tables:
                _register_parquet_safe(con, "b_redirects", ctx.base_tables["linked/entity-redirects"])
            else:
                con.execute(
                    "CREATE TEMP TABLE b_redirects (superseded_id VARCHAR, entity_kind VARCHAR, current_id VARCHAR)"
                )

            if "linked/entity-labels" in ctx.base_tables:
                _register_parquet_safe(con, "b_labels", ctx.base_tables["linked/entity-labels"])
            else:
                con.execute(
                    "CREATE TEMP TABLE b_labels (entity_id VARCHAR, label_kind VARCHAR, label VARCHAR, entity_kind VARCHAR, valid_from DATE, valid_through DATE)"
                )

            if "linked/entity-relationships" in ctx.base_tables:
                _register_parquet_safe(con, "b_rels", ctx.base_tables["linked/entity-relationships"])
            else:
                con.execute(
                    "CREATE TEMP TABLE b_rels (relationship_type VARCHAR, subject_system VARCHAR, subject_identifier VARCHAR, object_system VARCHAR, object_identifier VARCHAR)"
                )

            as_of_iso = ctx.as_of.isoformat()
            allowed_org_sys_sql = ", ".join(f"'{s}'" for s in sorted(_ALLOWED_ORG_SYSTEMS))

            # 1. Corroborated publishable 527 filer orgs: unique active EIN + normalized org label!
            con.execute(
                f"""
                CREATE TEMP TABLE pub_ein_orgs AS
                WITH active_ein_map AS (
                    SELECT i.source_identifier AS ein, COALESCE(r.current_id, i.org_id) AS org_id
                    FROM b_ids AS i
                    LEFT JOIN b_redirects AS r ON r.superseded_id = i.org_id
                    JOIN b_orgs AS o ON o.org_id = COALESCE(r.current_id, i.org_id)
                    WHERE i.entity_kind = 'organization'
                      AND i.source_system = 'ein'
                      AND o.status IN ('active', 'inactive')
                      AND (i.valid_from IS NULL OR i.valid_from <= CAST(? AS DATE))
                      AND (i.valid_through IS NULL OR i.valid_through >= CAST(? AS DATE))
                    GROUP BY 1, 2
                ),
                unique_eins AS (
                    SELECT ein, MIN(org_id) AS org_id
                    FROM active_ein_map
                    GROUP BY ein
                    HAVING COUNT(DISTINCT org_id) = 1
                ),
                pub_anchors AS (
                    SELECT
                        COALESCE(r.current_id, i.org_id) AS org_id,
                        i.source_system AS anchor_system,
                        i.source_identifier AS anchor_identifier
                    FROM b_ids AS i
                    LEFT JOIN b_redirects AS r ON r.superseded_id = i.org_id
                    WHERE i.entity_kind = 'organization'
                      AND i.is_primary = TRUE
                      AND i.audience = 'publishable'
                      AND i.source_system IN ({allowed_org_sys_sql})
                      AND (i.valid_from IS NULL OR i.valid_from <= CAST(? AS DATE))
                      AND (i.valid_through IS NULL OR i.valid_through >= CAST(? AS DATE))
                    QUALIFY ROW_NUMBER() OVER (PARTITION BY COALESCE(r.current_id, i.org_id) ORDER BY i.source_system, i.source_identifier) = 1
                ),
                org_labels AS (
                    SELECT org_id, {normalized_sql('canonical_name')} AS norm_label,
                           {registered_sql(normalized_sql('canonical_name'))} AS reg_label
                    FROM b_orgs
                    WHERE status IN ('active', 'inactive') AND audience = 'publishable'
                    UNION ALL
                    SELECT entity_id AS org_id, {normalized_sql('label')} AS norm_label,
                           {registered_sql(normalized_sql('label'))} AS reg_label
                    FROM b_labels
                    WHERE entity_kind = 'organization'
                      AND label_kind IN ('canonical', 'dba', 'alias', 'former', 'short')
                      AND (valid_from IS NULL OR valid_from <= CAST(? AS DATE))
                      AND (valid_through IS NULL OR valid_through >= CAST(? AS DATE))
                )
                SELECT
                    u.ein,
                    u.org_id,
                    pa.anchor_system,
                    pa.anchor_identifier,
                    UPPER(TRIM(COALESCE(o.state, ''))) AS org_state,
                    list(DISTINCT ol.norm_label) FILTER (WHERE ol.norm_label <> '') AS norm_labels,
                    list(DISTINCT ol.reg_label) FILTER (WHERE ol.reg_label <> '') AS reg_labels
                FROM unique_eins AS u
                JOIN b_orgs AS o ON o.org_id = u.org_id
                JOIN pub_anchors AS pa ON pa.org_id = u.org_id
                JOIN org_labels AS ol ON ol.org_id = u.org_id
                WHERE o.status IN ('active', 'inactive') AND o.audience = 'publishable'
                GROUP BY u.ein, u.org_id, pa.anchor_system, pa.anchor_identifier, o.state
                """,
                [as_of_iso, as_of_iso, as_of_iso, as_of_iso, as_of_iso, as_of_iso],
            )

            # 2. Unique-name publishable spine orgs (for related-entity target corroboration; zero bare-EIN merge!).
            unique_pub_org_by_label: dict[str, tuple[str, str, str]] = {}
            label_org_rows = con.execute(
                f"""
                WITH all_active_labels AS (
                    SELECT org_id, {normalized_sql('canonical_name')} AS norm_label
                    FROM b_orgs
                    WHERE status IN ('active', 'inactive')
                    UNION
                    SELECT entity_id AS org_id, {normalized_sql('label')} AS norm_label
                    FROM b_labels
                    WHERE entity_kind = 'organization'
                      AND label_kind IN ('canonical', 'dba', 'alias', 'former', 'short')
                      AND (valid_from IS NULL OR valid_from <= CAST(? AS DATE))
                      AND (valid_through IS NULL OR valid_through >= CAST(? AS DATE))
                ),
                unique_labels AS (
                    SELECT norm_label, MIN(org_id) AS org_id
                    FROM all_active_labels
                    WHERE norm_label <> '' AND array_length(string_split(norm_label, ' ')) >= 2
                    GROUP BY norm_label
                    HAVING COUNT(DISTINCT org_id) = 1
                ),
                pub_anchors AS (
                    SELECT
                        COALESCE(r.current_id, i.org_id) AS org_id,
                        i.source_system AS anchor_system,
                        i.source_identifier AS anchor_identifier
                    FROM b_ids AS i
                    LEFT JOIN b_redirects AS r ON r.superseded_id = i.org_id
                    WHERE i.entity_kind = 'organization'
                      AND i.is_primary = TRUE
                      AND i.audience = 'publishable'
                      AND i.source_system IN ({allowed_org_sys_sql})
                      AND (i.valid_from IS NULL OR i.valid_from <= CAST(? AS DATE))
                      AND (i.valid_through IS NULL OR i.valid_through >= CAST(? AS DATE))
                    QUALIFY ROW_NUMBER() OVER (PARTITION BY COALESCE(r.current_id, i.org_id) ORDER BY i.source_system, i.source_identifier) = 1
                )
                SELECT ul.norm_label, ul.org_id, pa.anchor_system, pa.anchor_identifier
                FROM unique_labels AS ul
                JOIN b_orgs AS o ON o.org_id = ul.org_id
                JOIN pub_anchors AS pa ON pa.org_id = ul.org_id
                WHERE o.status IN ('active', 'inactive') AND o.audience = 'publishable'
                """,
                [as_of_iso, as_of_iso, as_of_iso, as_of_iso],
            ).fetchall()
            for norm_lbl, oid, asys, aid in label_org_rows:
                unique_pub_org_by_label[norm_lbl] = (oid, asys, aid)

            # 3. Form 8871 filing metadata (dates, bypass flag, organization_name) if provided.
            form8871_meta: dict[str, dict[str, Any]] = {}
            if form8871_pin is not None:
                f8871_cols = {str(r[0]).lower() for r in con.execute("DESCRIBE raw_form8871").fetchall()}
                est_expr = "established_date" if "established_date" in f8871_cols else "NULL"
                mat_expr = "material_change_date" if "material_change_date" in f8871_cols else "NULL"
                bypass_expr = "related_entity_bypass" if "related_entity_bypass" in f8871_cols else "NULL"
                obs_expr = "observed_at" if "observed_at" in f8871_cols else "NULL"
                org_expr = "organization_name" if "organization_name" in f8871_cols else "NULL"
                for fid, ein, oname, est_d, mat_d, bypass, obs_at in con.execute(
                    f"""
                    SELECT
                        form_id_number, ein, {org_expr}, {est_expr}, {mat_expr}, {bypass_expr}, {obs_expr}
                    FROM raw_form8871
                    WHERE NULLIF(TRIM(COALESCE(form_id_number, '')), '') IS NOT NULL
                    """
                ).fetchall():
                    bypass_flag = str(bypass or "").strip().lower() in _TRUTHY_BYPASS
                    form8871_meta[str(fid).strip()] = {
                        "ein": str(ein or "").strip(),
                        "org_name": clean_irs527_text(oname),
                        "established_date": parse_safe_irs527_date(est_d, max_valid_date=max_valid_date),
                        "material_change_date": parse_safe_irs527_date(mat_d, max_valid_date=max_valid_date),
                        "observed_date": parse_safe_irs527_date(obs_at, max_valid_date=max_valid_date),
                        "related_entity_bypass": bypass_flag,
                    }

            # Load pub_ein_orgs into compact Python map for fast corroborated filer lookup.
            pub_ein_orgs: dict[str, dict[str, Any]] = {}
            for ein, oid, asys, aid, ostate, nlabels, rlabels in con.execute(
                "SELECT ein, org_id, anchor_system, anchor_identifier, org_state, norm_labels, reg_labels FROM pub_ein_orgs"
            ).fetchall():
                pub_ein_orgs[ein] = {
                    "org_id": oid,
                    "anchor_system": asys,
                    "anchor_identifier": aid,
                    "org_state": ostate or "",
                    "norm_labels": frozenset(nlabels or ()),
                    "reg_labels": frozenset(rlabels or ()),
                }

            def _resolve_filer_org(ein_raw: str | None, org_name_raw: str | None, form_id: str) -> dict[str, Any] | None:
                ein_clean = re.sub(r"[^0-9]", "", str(ein_raw or ""))
                if len(ein_clean) != 9:
                    return None
                org_info = pub_ein_orgs.get(ein_clean)
                if org_info is None:
                    return None
                cand_names: list[str] = []
                if cleaned_child := clean_irs527_text(org_name_raw):
                    cand_names.append(cleaned_child)
                fmeta = form8871_meta.get(form_id)
                if fmeta and fmeta["org_name"]:
                    cand_names.append(fmeta["org_name"])
                for cn in cand_names:
                    norm_cn = normalize_name(cn)
                    if norm_cn in org_info["norm_labels"] or _registered_py(norm_cn) in org_info["reg_labels"]:
                        return org_info
                return None

            rel_claim_rows: list[dict[str, Any]] = []
            jq_rows: list[dict[str, Any]] = []

            # ------------------------------------------------------------------
            # Stream A: irs527_directors -> political_org_director_of
            # ------------------------------------------------------------------
            if directors_pin is not None and directors_sha is not None:
                all_pub_fl_pids, all_pub_fml_pids, eligible_people = self._load_publishable_people(
                    con, as_of_iso=as_of_iso
                )

                # Project ONLY governance columns (NEVER entity_address_*!) and semi-join to unique-EIN orgs in SQL.
                dir_rows = con.execute(
                    """
                    SELECT
                        d.form_id_number, d.director_id, d.org_name, d.ein,
                        d.entity_name, d.entity_title, d.observed_at
                    FROM raw_directors AS d
                    SEMI JOIN pub_ein_orgs AS o
                      ON o.ein = regexp_replace(COALESCE(d.ein, ''), '[^0-9]', '', 'g')
                    WHERE NULLIF(TRIM(COALESCE(d.entity_name, '')), '') IS NOT NULL
                    ORDER BY d.ein, d.form_id_number, d.director_id
                    """
                ).fetchall()

                # Collapse multiple Form 8871 filings per (person_anchor, filer_org_anchor).
                director_episodes: dict[tuple[str, str, str, str], dict[str, Any]] = {}
                ambiguous_dir_queue: dict[tuple[str, str], dict[str, Any]] = {}

                for fid_raw, dir_id_raw, org_name_raw, ein_raw, ename_raw, etitle_raw, obs_raw in dir_rows:
                    form_id = str(fid_raw or "").strip()
                    director_id = str(dir_id_raw or "").strip()
                    filer = _resolve_filer_org(ein_raw, org_name_raw, form_id)
                    if filer is None:
                        continue

                    parsed = parse_527_person_name(ename_raw)
                    if parsed is None:
                        continue

                    fl_bucket = all_pub_fl_pids.get(parsed.first_last)
                    if not fl_bucket:
                        continue

                    compat_all_pids: list[str] = []
                    compat_eligible: list[tuple[str, bool, bool, bool]] = []
                    for pid, target_parses in fl_bucket.items():
                        best_ok = False
                        best_exact_mid = False
                        best_mid_init = False
                        best_exact_suf = False
                        for tp in target_parses:
                            ok, exact_mid, mid_init, exact_suf = _names_compatible(parsed, tp)
                            if ok:
                                best_ok = True
                                best_exact_mid = best_exact_mid or exact_mid
                                best_mid_init = best_mid_init or mid_init
                                best_exact_suf = best_exact_suf or exact_suf
                        if not best_ok:
                            continue
                        compat_all_pids.append(pid)
                        if pid in eligible_people:
                            compat_eligible.append((pid, best_exact_mid, best_mid_init, best_exact_suf))

                    if not compat_eligible:
                        continue

                    ein_clean = re.sub(r"[^0-9]", "", str(ein_raw or ""))
                    if len(compat_all_pids) > 1:
                        norm_pn = normalize_name(clean_irs527_text(ename_raw) or "")
                        qkey = (ein_clean, norm_pn)
                        if qkey not in ambiguous_dir_queue:
                            sorted_pids = sorted(compat_all_pids)
                            # P1-2: Leave right_source_system/right_source_identifier NULL so innocent
                            # publishable civic anchors are never poisoned into open_held_keys!
                            ambiguous_dir_queue[qkey] = {
                                "record_kind": "review_queue",
                                "entity_kind": "person",
                                "left_source_system": "person_mention",
                                "left_source_identifier": mention_identifier("irs527-director", norm_pn),
                                "right_source_system": None,
                                "right_source_identifier": None,
                                "verdict_or_proposed": "positive",
                                "evidence_grade": None,
                                "method_version": IRS527_METHOD,
                                "actor": actor,
                                "created_at": created_at,
                                "retracted_at": None,
                                "rationale_or_detail": (
                                    f"ambiguous multi-person namesake ({ename_raw!r} at 527 EIN {ein_clean}, "
                                    f"form {form_id}): matched {len(sorted_pids)} publishable people "
                                    f"[{','.join(sorted_pids[:5])}]"
                                ),
                                "audience": "internal_evidence_only",
                                "category": IRS527_NAMESAKE_CATEGORY,
                                "reason": "ambiguous multi-person namesake in IRS 527 directors held",
                                "locator": (
                                    f"spicy-regs:irs527_directors@sha256:{directors_sha}#"
                                    + json.dumps(
                                        {"ein": ein_clean, "form_id_number": form_id, "director_id": director_id},
                                        separators=(",", ":"),
                                        sort_keys=True,
                                    )
                                ),
                                "disposition": "held",
                                "ruling": IRS527_NAMESAKE_RULING,
                                "source_sha256": directors_sha,
                            }
                        continue

                    pid, exact_full_mid, mid_init_match, exact_suf = compat_eligible[0]
                    pinfo = eligible_people[pid]

                    has_org_tie = filer["org_id"] in pinfo["org_ties"]
                    has_state_tie = bool(filer["org_state"]) and filer["org_state"] in pinfo["states"]
                    first_mid_tok = parsed.middle.split()[0] if parsed.middle else ""
                    fml_unique = (
                        len(all_pub_fml_pids.get((parsed.first, first_mid_tok, parsed.last), ())) == 1
                        if exact_full_mid
                        else False
                    )
                    corroborated = (
                        (exact_full_mid and exact_suf and fml_unique)
                        or (mid_init_match and exact_suf and has_state_tie)
                        or (has_org_tie and exact_suf)
                    )
                    if not corroborated:
                        continue

                    # Derive filing dates safely (stripping blank/placeholder dates).
                    fmeta = form8871_meta.get(form_id)
                    obs_d = parse_safe_irs527_date(obs_raw, max_valid_date=max_valid_date)
                    if obs_d is None and fmeta is not None:
                        obs_d = fmeta["observed_date"]
                    cand_dates = [
                        d
                        for d in (
                            fmeta["established_date"] if fmeta else None,
                            fmeta["material_change_date"] if fmeta else None,
                            obs_d,
                        )
                        if d is not None
                    ]
                    if not cand_dates:
                        continue
                    row_min_d = min(cand_dates)
                    row_max_d = max(cand_dates)
                    clean_title = clean_irs527_text(etitle_raw)

                    ep_key = (
                        pinfo["anchor_system"],
                        pinfo["anchor_identifier"],
                        filer["anchor_system"],
                        filer["anchor_identifier"],
                    )
                    ep = director_episodes.get(ep_key)
                    if ep is None:
                        director_episodes[ep_key] = {
                            "ein": ein_clean,
                            "valid_from": row_min_d,
                            "valid_through": row_max_d,
                            "first_observed_on": obs_d or row_min_d,
                            "last_observed_on": obs_d or row_max_d,
                            "observation_count": 1,
                            "titles": {clean_title} if clean_title else set(),
                            "form_id_number": form_id,
                            "director_id": director_id,
                        }
                    else:
                        ep["valid_from"] = min(ep["valid_from"], row_min_d)
                        ep["valid_through"] = max(ep["valid_through"], row_max_d)
                        if obs_d is not None:
                            ep["first_observed_on"] = min(ep["first_observed_on"], obs_d)
                            ep["last_observed_on"] = max(ep["last_observed_on"], obs_d)
                        ep["observation_count"] += 1
                        if clean_title:
                            ep["titles"].add(clean_title)
                        if form_id > ep["form_id_number"]:
                            ep["form_id_number"] = form_id
                            ep["director_id"] = director_id

                for ep_key in sorted(director_episodes):
                    subj_sys, subj_id, obj_sys, obj_id = ep_key
                    ep = director_episodes[ep_key]
                    loc_payload = {
                        "ein": ep["ein"],
                        "form_id_number": ep["form_id_number"],
                        "director_id": ep["director_id"],
                    }
                    role_detail = " | ".join(sorted(ep["titles"])) if ep["titles"] else None
                    rel_claim_rows.append({
                        "relationship_type": IRS527_DIRECTOR_REL_TYPE,
                        "subject_kind": "person",
                        "subject_system": subj_sys,
                        "subject_identifier": subj_id,
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": obj_sys,
                        "object_identifier": obj_id,
                        "object_mention_text": None,
                        "valid_from": ep["valid_from"],
                        "valid_through": ep["valid_through"],
                        "validity_basis": "observed_span",
                        "first_observed_on": ep["first_observed_on"],
                        "last_observed_on": ep["last_observed_on"],
                        "observation_count": ep["observation_count"],
                        "role_detail": role_detail,
                        "asserted_by": IRS527_DIRECTORS_ASSERTER,
                        "method_version": IRS527_METHOD,
                        "evidence_locator": (
                            f"spicy-regs:irs527_directors@sha256:{directors_sha}#"
                            + json.dumps(loc_payload, separators=(",", ":"), sort_keys=True)
                        ),
                        "assertion_basis": "publisher_stated",
                        "audience": "publishable",
                        "source_sha256": directors_sha,
                    })

                jq_rows.extend(ambiguous_dir_queue[k] for k in sorted(ambiguous_dir_queue))

            # ------------------------------------------------------------------
            # Stream B: irs527_related_entities -> affiliated / connected orgs
            # ------------------------------------------------------------------
            if related_pin is not None and related_sha is not None:
                # Project ONLY non-address governance columns and semi-join to unique-EIN orgs in SQL.
                rel_rows = con.execute(
                    """
                    SELECT
                        r.form_id_number, r.entity_id, r.org_name, r.ein,
                        r.entity_name, r.entity_relationship, r.observed_at
                    FROM raw_related AS r
                    SEMI JOIN pub_ein_orgs AS o
                      ON o.ein = regexp_replace(COALESCE(r.ein, ''), '[^0-9]', '', 'g')
                    WHERE NULLIF(TRIM(COALESCE(r.entity_name, '')), '') IS NOT NULL
                    ORDER BY r.ein, r.form_id_number, r.entity_id
                    """
                ).fetchall()

                related_episodes: dict[tuple[str, str, str, str, str], dict[str, Any]] = {}
                for fid_raw, ent_id_raw, org_name_raw, ein_raw, rel_org_raw, rel_type_raw, obs_raw in rel_rows:
                    form_id = str(fid_raw or "").strip()
                    entity_id = str(ent_id_raw or "").strip()

                    # Drop related_entity_bypass = TRUE filings.
                    fmeta = form8871_meta.get(form_id)
                    if fmeta is not None and fmeta["related_entity_bypass"]:
                        continue

                    filer = _resolve_filer_org(ein_raw, org_name_raw, form_id)
                    if filer is None:
                        continue

                    clean_target = clean_irs527_text(rel_org_raw)
                    if clean_target is None:
                        continue
                    norm_target = normalize_name(clean_target)
                    if not norm_target:
                        continue

                    # Reject self-referential related entity naming the filer itself.
                    if norm_target in filer["norm_labels"] or _registered_py(norm_target) in filer["reg_labels"]:
                        continue

                    predicate, clean_rel_detail = classify_related_entity_predicate(rel_type_raw)

                    # Corroborate target against unique active publishable spine orgs (zero bare-EIN merge!).
                    corroborated_target = unique_pub_org_by_label.get(norm_target)
                    if corroborated_target is not None:
                        target_oid, obj_sys, obj_id = corroborated_target
                        if target_oid == filer["org_id"]:
                            continue  # Prevent self-loop after resolution!
                        obj_mention_text = None
                        assertion_basis = "publisher_stated"
                        audience = "publishable"
                    else:
                        obj_sys = "org_mention"
                        obj_id = mention_identifier("irs527-related-org", norm_target)
                        obj_mention_text = clean_target
                        assertion_basis = "publisher_stated_name_endpoint"
                        audience = "internal_evidence_only"

                    obs_d = parse_safe_irs527_date(obs_raw, max_valid_date=max_valid_date)
                    if obs_d is None and fmeta is not None:
                        obs_d = fmeta["observed_date"]
                    cand_dates = [
                        d
                        for d in (
                            fmeta["established_date"] if fmeta else None,
                            fmeta["material_change_date"] if fmeta else None,
                            obs_d,
                        )
                        if d is not None
                    ]
                    if not cand_dates:
                        continue
                    row_min_d = min(cand_dates)
                    row_max_d = max(cand_dates)
                    ein_clean = re.sub(r"[^0-9]", "", str(ein_raw or ""))

                    ep_key = (
                        filer["anchor_system"],
                        filer["anchor_identifier"],
                        predicate,
                        obj_sys,
                        obj_id,
                    )
                    ep = related_episodes.get(ep_key)
                    if ep is None:
                        related_episodes[ep_key] = {
                            "ein": ein_clean,
                            "valid_from": row_min_d,
                            "valid_through": row_max_d,
                            "first_observed_on": obs_d or row_min_d,
                            "last_observed_on": obs_d or row_max_d,
                            "observation_count": 1,
                            "rel_details": {clean_rel_detail} if clean_rel_detail else set(),
                            "obj_mention_text": obj_mention_text,
                            "assertion_basis": assertion_basis,
                            "audience": audience,
                            "form_id_number": form_id,
                            "entity_id": entity_id,
                        }
                    else:
                        ep["valid_from"] = min(ep["valid_from"], row_min_d)
                        ep["valid_through"] = max(ep["valid_through"], row_max_d)
                        if obs_d is not None:
                            ep["first_observed_on"] = min(ep["first_observed_on"], obs_d)
                            ep["last_observed_on"] = max(ep["last_observed_on"], obs_d)
                        ep["observation_count"] += 1
                        if clean_rel_detail:
                            ep["rel_details"].add(clean_rel_detail)
                        if form_id > ep["form_id_number"]:
                            ep["form_id_number"] = form_id
                            ep["entity_id"] = entity_id

                for ep_key in sorted(related_episodes):
                    subj_sys, subj_id, predicate, obj_sys, obj_id = ep_key
                    ep = related_episodes[ep_key]
                    loc_payload = {
                        "ein": ep["ein"],
                        "form_id_number": ep["form_id_number"],
                        "entity_id": ep["entity_id"],
                    }
                    role_detail = " | ".join(sorted(ep["rel_details"])) if ep["rel_details"] else None
                    rel_claim_rows.append({
                        "relationship_type": predicate,
                        "subject_kind": "organization",
                        "subject_system": subj_sys,
                        "subject_identifier": subj_id,
                        "subject_mention_text": None,
                        "object_kind": "organization",
                        "object_system": obj_sys,
                        "object_identifier": obj_id,
                        "object_mention_text": ep["obj_mention_text"],
                        "valid_from": ep["valid_from"],
                        "valid_through": ep["valid_through"],
                        "validity_basis": "observed_span",
                        "first_observed_on": ep["first_observed_on"],
                        "last_observed_on": ep["last_observed_on"],
                        "observation_count": ep["observation_count"],
                        "role_detail": role_detail,
                        "asserted_by": IRS527_RELATED_ASSERTER,
                        "method_version": IRS527_METHOD,
                        "evidence_locator": (
                            f"spicy-regs:irs527_related_entities@sha256:{related_sha}#"
                            + json.dumps(loc_payload, separators=(",", ":"), sort_keys=True)
                        ),
                        "assertion_basis": ep["assertion_basis"],
                        "audience": ep["audience"],
                        "source_sha256": related_sha,
                    })
        finally:
            con.close()

        entity_obs_tbl = ENTITY_OBS_SCHEMA.empty_table()
        id_claim_tbl = ID_CLAIM_SCHEMA.empty_table()
        rel_claim_tbl = (
            pa.Table.from_pylist(rel_claim_rows, schema=REL_CLAIM_SCHEMA)
            if rel_claim_rows
            else REL_CLAIM_SCHEMA.empty_table()
        )
        label_claim_tbl = LABEL_CLAIM_SCHEMA.empty_table()
        jq_tbl = (
            pa.Table.from_pylist(jq_rows, schema=JUDGEMENT_OR_QUEUE_SCHEMA)
            if jq_rows
            else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
        )

        # Fail-closed post-build verification: zero person mints, zero judicial subjects, exact Arrow schemas.
        if entity_obs_tbl.num_rows != 0:
            raise StatutoryWallViolationError(
                f"Connector {self.name!r}: IRS 527 governance must NEVER mint entities"
            )
        for row in rel_claim_rows:
            if row["subject_system"] in _JUDICIAL_SYSTEMS:
                raise StatutoryWallViolationError(
                    f"Connector {self.name!r}: Daniel Anderl violation — judicial subject {row['subject_system']} forbidden"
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

    @staticmethod
    def _load_publishable_people(
        con: duckdb.DuckDBPyConnection,
        *,
        as_of_iso: str,
    ) -> tuple[
        dict[tuple[str, str], dict[str, list[Parsed527Name]]],
        dict[tuple[str, str, str], set[str]],
        dict[str, dict[str, Any]],
    ]:
        judicial_person_ids: set[str] = {
            r[0]
            for r in con.execute(
                """
                SELECT DISTINCT COALESCE(r.current_id, i.person_id)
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
            WHERE p.status IN ('active', 'inactive')
              AND p.audience = 'publishable'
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

        rel_types_sql = ", ".join(f"'{r}'" for r in _CORROBORATING_ORG_REL_TYPES)
        person_org_ties: dict[str, set[str]] = defaultdict(set)
        person_states: dict[str, set[str]] = defaultdict(set)
        for pid, oid, ostate in con.execute(
            f"""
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
            SELECT DISTINCT p.person_id, o.org_id, UPPER(TRIM(COALESCE(org.state, '')))
            FROM b_rels AS rel
            JOIN p_idx AS p
              ON p.source_system = rel.subject_system AND p.source_identifier = rel.subject_identifier
            JOIN o_idx AS o
              ON o.source_system = rel.object_system AND o.source_identifier = rel.object_identifier
            LEFT JOIN b_orgs AS org ON org.org_id = o.org_id
            WHERE rel.relationship_type IN ({rel_types_sql})
            """
        ).fetchall():
            person_org_ties[pid].add(oid)
            if ostate and len(ostate) == 2:
                person_states[pid].add(ostate)

        all_pub_fl_pids: dict[tuple[str, str], dict[str, list[Parsed527Name]]] = defaultdict(
            lambda: defaultdict(list)
        )
        all_pub_fml_pids: dict[tuple[str, str, str], set[str]] = defaultdict(set)
        eligible_people: dict[str, dict[str, Any]] = {}

        for pid, cname, role, anchor_sys, anchor_id in pub_people_rows:
            parses: list[Parsed527Name] = []
            for rn in (cname, *labels_by_person.get(pid, ())):
                p = parse_527_person_name(rn)
                if p is not None and p not in parses:
                    parses.append(p)
            for p in parses:
                all_pub_fl_pids[p.first_last][pid].append(p)
                if p.middle:
                    first_mid = p.middle.split()[0]
                    if len(first_mid) >= 2:
                        all_pub_fml_pids[(p.first, first_mid, p.last)].add(pid)

            if (
                pid not in judicial_person_ids
                and role not in _JUDICIAL_ROLES
                and role in _ALLOWED_PERSON_ROLES
                and anchor_sys in _ALLOWED_PERSON_SYSTEMS
                and anchor_sys not in _JUDICIAL_SYSTEMS
            ):
                eligible_people[pid] = {
                    "person_id": pid,
                    "canonical_name": cname,
                    "primary_role": role,
                    "anchor_system": anchor_sys,
                    "anchor_identifier": anchor_id,
                    "parsed_names": tuple(parses),
                    "org_ties": frozenset(person_org_ties.get(pid, ())),
                    "states": frozenset(person_states.get(pid, ())),
                }

        return all_pub_fl_pids, all_pub_fml_pids, eligible_people


def _registered_py(norm_key: str) -> str:
    for full, short in ((" corporation", " corp"), (" incorporated", " inc"), (" l l c", " llc")):
        if norm_key.endswith(full):
            return norm_key.removesuffix(full) + short
    return norm_key


__all__ = [
    "IRS527_AFFILIATED_REL_TYPE",
    "IRS527_CONNECTED_REL_TYPE",
    "IRS527_DIRECTOR_REL_TYPE",
    "IRS527_DIRECTORS_ASSERTER",
    "IRS527_DIRECTORS_LIVE_SHA256",
    "IRS527_FORBIDDEN_TABLE_PATTERNS",
    "IRS527_METHOD",
    "IRS527_NAMESAKE_CATEGORY",
    "IRS527_NAMESAKE_RULING",
    "IRS527_RELATED_ASSERTER",
    "Irs527GovernanceConnector",
    "Parsed527Name",
    "classify_related_entity_predicate",
    "clean_irs527_text",
    "enforce_irs527_statutory_wall",
    "parse_527_person_name",
    "parse_safe_irs527_date",
]
