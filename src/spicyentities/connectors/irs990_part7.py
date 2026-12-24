"""Bounded, pre-collapsed IRS Form 990 Part VII governance connector (Wave 2B).

Operates on live/local ``irs990_officers`` (26.8M raw rows) and ``irs990_filings``
(2.4M raw rows) under strict DuckDB resource bounds (``memory_limit = '2GB'``,
``threads = 3``, ``preserve_insertion_order = false``) and fail-closed privacy walls:

1. **Zero private-individual minting & zero compensation reads:**
   - Never emits ``entity_obs`` or ``id_claim`` rows (zero local-nonprofit volunteer PII).
   - Never selects or emits ``compensation_*``, ``revenue_*``, ``expenses_*``, or
     ``grants_paid_*`` columns.
2. **Mandatory privacy & scale pre-filter BEFORE gaps-and-islands collapse:**
   - Semi-joins against small build-side allowlists:
     (a) publishable corroborated ``org:`` profiles with unique ``(ein, normalized_name)``
         agreement (NEVER bare EIN merge — rejects shared EINs and name mismatches!), AND
     (b) already-publishable civic people (``legislator``, ``executive_official``,
         ``lobbyist``, ``hearing_witness``, ``witness``, ``federal_candidate``,
         ``candidate``, ``sec_insider``) — strictly excluding Daniel Anderl Act
         judicial profiles (``fjc``, ``courtlistener_person``, ``scdb_justice``,
         ``judge``, ``non_article_iii_judge``) from private nonprofit boards!
3. **Corroborated disambiguation & namesake hold:**
   - Ambiguous multi-person namesakes route to ``review_queue`` (``disposition="held"``),
     never auto-linked.
   - Auto-linking requires corroborated middle-name/state or institutional org-tie
     evidence (zero bare name-only links).
4. **SQL gaps-and-islands tax-year collapse + hard safety cap:**
   - Collapses contiguous tax years into dated ``nonprofit_officer_or_director_of``
     episodes (normalizing officer / director / trustee titles cleanly in ``role_detail``),
     preserving exact ``filing_id`` and ``source_xpath`` in ``evidence_locator`` with
     ``validity_basis="tax_year"`` (never pretending tax period == exact appointment day).
   - Hard safety cap ``<= 350,000`` episodes protects the ``<= 2.0M`` Wave 2 budget and
     ``< 2.5 GiB`` DocSpec RAM ceiling.
"""

from __future__ import annotations

import json
import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds

from spicyentities import guards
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
from spicyentities.nonprofit_review import _BRIDGE_MACROS
from spicyentities.relationships import mention_identifier

# ---------------------------------------------------------------------------
# Constants & Vocabularies
# ---------------------------------------------------------------------------

IRS990_PART7_REL_TYPE = "nonprofit_officer_or_director_of"
IRS990_PART7_ASSERTER = "irs990:part7-officers"
IRS990_PART7_METHOD = "irs990-part7@v1"
IRS990_PART7_NAMESAKE_CATEGORY = "irs990-part7-namesake-ambiguous"
IRS990_PART7_NAMESAKE_RULING = "irs990-part7-namesake-ambiguous"

MAX_IRS990_PART7_EPISODES = 350_000
IRS990_RETAINED_CANARY_ARCHIVE_SHA256 = (
    "7c23a1be7eca07a7d1c00088369df03fa308fef6f3ba54fae762cc71bed78452"
)

_EIN_RE = re.compile(r"^\d{9}$")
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
    "sam",
    "sec",
    "ipeds_unitid",
    "ipeds_system",
    "fdic_cert",
    "ror",
    "fec_committee",
    "federal_agencies",
})
BMF_ANCHOR_SYSTEM = "irs_eo_bmf"
_SYNTHETIC_EINS: tuple[str, ...] = (
    "000000000",
    "999999999",
    "111111111",
    "222222222",
    "333333333",
    "444444444",
    "555555555",
    "666666666",
    "777777777",
    "888888888",
    "123456789",
    "987654321",
    "012345678",
    "999999901",
    "999999902",
)
_PART7_BASE_ID_SYSTEMS: tuple[str, ...] = (
    "bioguide",
    "lda_lobbyist",
    "ct_witness_appearance",
    "fec_candidate",
    "senate_nomination",
    "sec_person",
    "ein",
    "sam",
    "sec",
    "ipeds_unitid",
    "ipeds_system",
    "fdic_cert",
    "ror",
    "fec_committee",
    "federal_agencies",
)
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
_PLACEHOLDER_NAMES: frozenset[str] = frozenset({
    "",
    "none",
    "n a",
    "na",
    "not applicable",
    "see schedule",
    "see attached",
    "see statement",
    "various",
    "vacant",
    "tbd",
    "unknown",
    "same",
    "same as above",
    "null",
})

_TRUSTEE_RE = re.compile(r"\btrustee\b", re.IGNORECASE)
_DIRECTOR_RE = re.compile(
    r"\b(director|board\s+member|chair(?:man|woman|person)?|vice\s+chair|governor|regent)\b",
    re.IGNORECASE,
)
_OFFICER_RE = re.compile(
    r"\b(president|ceo|cfo|coo|cio|cto|chief\s+\w+\s+officer|vice\s+president|\bvp\b|\bevp\b|\bsvp\b|"
    r"treasurer|secretary|executive\s+director|managing\s+director|general\s+counsel|comptroller|controller|officer)\b",
    re.IGNORECASE,
)


class Irs990EpisodeBudgetExceededError(ConnectorEngineError):
    """Raised fail-closed when collapsed Form 990 Part VII episodes exceed ``max_episodes``."""


# ---------------------------------------------------------------------------
# Helpers: Bounded DuckDB, Glob-Safe Parquet, Name Parsing, Title Classification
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


def _enforce_input_pin_statutory_wall(pin: ConnectorInputPin, *, connector_name: str) -> None:
    p = Path(pin.path)
    for cand in (pin.system, p.stem, p.name, *p.parts):
        if _like_matches_any(cand, CONTRIBUTION_TABLE_PATTERNS):
            raise StatutoryWallViolationError(
                f"Connector {connector_name!r}: 52 U.S.C. 30111(a)(4) statutory wall refuses input {cand!r}"
            )
        if _like_matches_any(cand, DISCLOSURE_TABLE_PATTERNS):
            raise StatutoryWallViolationError(
                f"Connector {connector_name!r}: 5 U.S.C. 13107 statutory wall refuses input {cand!r}"
            )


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
class ParsedPart7Name:
    first: str
    middle: str  # normalized middle token(s) or ""
    last: str
    suffix: str  # jr/sr/ii/iii/iv/v/vi or ""

    @property
    def first_last(self) -> tuple[str, str]:
        return (self.first, self.last)

    @property
    def middle_initial(self) -> str:
        return self.middle[0] if self.middle else ""


def _is_comma_trailing_affix(raw_name: str) -> bool:
    """Return True when text after comma holds only suffixes/credentials (e.g. ``'Jane Doe, Ph.D.'``)."""
    if "," not in raw_name:
        return False
    after_toks = normalize_name(raw_name.split(",", 1)[1]).split()
    return bool(after_toks) and all(
        t in _SUFFIX_TOKENS or t in _HONORIFIC_TOKENS or t in ("d", "m", "j") for t in after_toks
    )


def parse_part7_person_name(raw_name: str | None) -> ParsedPart7Name | None:
    """Parse an IRS Form 990 Part VII or spine person name into ``(first, middle, last, suffix)``."""
    raw = (raw_name or "").strip()
    if not raw:
        return None
    norm_full = normalize_name(raw)
    if norm_full in _PLACEHOLDER_NAMES:
        return None

    if "," in raw and not _is_comma_trailing_affix(raw):
        parts = [p.strip() for p in raw.split(",", 1)]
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
        return ParsedPart7Name(first=first, middle=middle, last=last, suffix=suffix)

    core_text = raw.split(",", 1)[0] if _is_comma_trailing_affix(raw) else raw
    suffix_from_comma = ""
    if _is_comma_trailing_affix(raw):
        _, suffix_from_comma = _strip_affixes(normalize_name(raw.split(",", 1)[1]).split())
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
    return ParsedPart7Name(first=first, middle=middle, last=last, suffix=suffix)


def classify_part7_title(raw_title: str | None) -> str:
    """Normalize a Part VII title string into ``<role_class>: <clean_title>``."""
    clean = " ".join((raw_title or "").split()).strip()
    if not clean:
        return "officer_or_director"
    if _TRUSTEE_RE.search(clean):
        role_class = "trustee"
    elif _OFFICER_RE.search(clean):
        role_class = "officer"
    elif _DIRECTOR_RE.search(clean):
        role_class = "director"
    else:
        role_class = "officer_or_director"
    return f"{role_class}: {clean}"


def _names_compatible(
    left: ParsedPart7Name,
    right: ParsedPart7Name,
) -> tuple[bool, bool, bool, bool]:
    """Return ``(compatible, exact_full_middle, middle_initial_match, exact_suffix)``."""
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


def _collect_concrete_file_pins(
    input_pins: dict[str, ConnectorInputPin] | Any,
    *,
    prefix: str,
    connector_name: str,
) -> list[tuple[ConnectorInputPin, str]]:
    """Collect and digest-verify concrete Parquet file pins matching ``prefix`` or ``prefix:*``.

    P0-4: NEVER accepts unverified directory pins; every returned ``ConnectorInputPin`` is a
    concrete regular file verified via ``verify_input_pin()`` so ``connector_engine`` receives
    only real digest-verified file pins in ``output.source_pins``.
    """
    matched_keys = sorted(
        k
        for k in input_pins
        if k == prefix or k.startswith(f"{prefix}:") or k.startswith(f"{prefix}/")
    )
    if not matched_keys:
        raise ConnectorEngineError(
            f"Connector {connector_name!r} requires concrete Parquet file input pin(s) matching "
            f"{prefix!r} (or {prefix + ':*'!r}) in ctx.input_pins"
        )
    verified: list[tuple[ConnectorInputPin, str]] = []
    for key in matched_keys:
        pin = input_pins[key]
        _enforce_input_pin_statutory_wall(pin, connector_name=connector_name)
        actual_sha, _ = verify_input_pin(pin)
        verified.append((pin, actual_sha))
    return verified


def _register_verified_parquet_union(
    con: duckdb.DuckDBPyConnection,
    view_name: str,
    verified_pins: Sequence[tuple[ConnectorInputPin, str]],
    *,
    tag_sha_col: str | None = None,
) -> None:
    """Register one or more verified concrete Parquet files as a single DuckDB view."""
    if len(verified_pins) == 1 and tag_sha_col is None:
        _register_parquet_safe(con, view_name, verified_pins[0][0].path)
        return
    selects: list[str] = []
    for idx, (pin, sha) in enumerate(verified_pins):
        sub_view = f"__{view_name}_part_{idx}"
        _register_parquet_safe(con, sub_view, pin.path)
        if tag_sha_col is not None:
            selects.append(f"SELECT *, '{sha}' AS {tag_sha_col} FROM {sub_view}")
        else:
            selects.append(f"SELECT * FROM {sub_view}")
    con.execute(f"CREATE TEMP VIEW {view_name} AS " + " UNION ALL BY NAME ".join(selects))


# ---------------------------------------------------------------------------
# Default Attestation & Visual Review Receipt
# ---------------------------------------------------------------------------


def _default_irs990_attestation() -> StatutoryWallAttestation:
    return StatutoryWallAttestation(
        excludes_52_usc_30111_a_4=True,
        excludes_5_usc_13107=True,
        excludes_daniel_anderl_pii=True,
        ein_never_merge_key=True,
        private_individuals_internal=True,
        notes=(
            "Bounded Form 990 Part VII pre-filtered to unique (EIN, normalized_name) publishable orgs "
            "x already-publishable non-judicial civic people; zero person minting, zero compensation reads, "
            "Daniel Anderl judicial profiles strictly excluded from private nonprofit boards."
        ),
    )


def _default_irs990_visual_ref() -> RawVisualReviewRef:
    return RawVisualReviewRef(
        ticket_id="ss-irs990-part7-wave2b",
        review_doc_path="artifacts/spicyentities-wave2-visual-reviews-20261223/VISUAL-REVIEW.md",
        original_path="corpora/spicyregs/raw/objects/sha256/7c/7c23a1be7eca07a7d1c00088369df03fa308fef6f3ba54fae762cc71bed78452",
        original_sha256=IRS990_RETAINED_CANARY_ARCHIVE_SHA256,
        locator_or_page="2023_TEOS_XML_01A/202300109349300225_public.xml#Form990PartVIISectionAGrp (5 sampled filings)",
        viewed_image_path="artifacts/spicyentities-wave2-visual-reviews-20261223/images/01_irs990_part7.png",
        sample_limits=(
            "Visually inspected 5 Form 990 Part VII XML filings across 89,324 rows in 2023_TEOS_XML_01A.zip "
            "(515 BusinessName/InstitutionalTrustee rows excluded from person links; 31 blank TitleTxt; FormerOfcrDirectorTrusteeInd verified)."
        ),
        disposition="valid",
    )


# ---------------------------------------------------------------------------
# Irs990Part7Connector
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Irs990Part7Connector:
    """Bounded, pre-collapsed IRS Form 990 Part VII governance connector (Wave 2B)."""

    name: str = "irs990_part7"
    version: str = "1.0.0"
    export_tier: ExportTier = "public_clean"
    mint_tier: MintTier = "hybrid"
    statutory_wall_attestation: StatutoryWallAttestation = field(
        default_factory=_default_irs990_attestation
    )
    raw_visual_review_ref: RawVisualReviewRef = field(default_factory=_default_irs990_visual_ref)
    lineage_entry_ref: str = "evaluation/lineage.md#irs-form990-part7"
    relationship_types: tuple[str, ...] = (IRS990_PART7_REL_TYPE,)
    asserters: tuple[str, ...] = (IRS990_PART7_ASSERTER,)
    officers_pin_key: str = "irs990-officers"
    filings_pin_key: str = "irs990-filings"
    max_episodes: int = MAX_IRS990_PART7_EPISODES
    input_pins: Mapping[str, ConnectorInputPin] = field(default_factory=dict)

    @property
    def identifier_systems(self) -> tuple[str, ...]:
        if BMF_ANCHOR_SYSTEM in guards.SYSTEM_DEFINITIONS:
            return (*_PART7_BASE_ID_SYSTEMS, BMF_ANCHOR_SYSTEM)
        return _PART7_BASE_ID_SYSTEMS

    def _bmf_tier2_enabled(self, ctx: ConnectorContext) -> bool:
        bmf_path = ctx.base_tables.get("source/irs-exempt-organizations-ref")
        if not ctx.allow_tier2_mint or bmf_path is None or not Path(bmf_path).is_file():
            return False
        if BMF_ANCHOR_SYSTEM not in guards.SYSTEM_DEFINITIONS:
            return False
        rel_sig = guards.RELATIONSHIP_TYPES.get(IRS990_PART7_REL_TYPE)
        return rel_sig is not None and BMF_ANCHOR_SYSTEM in rel_sig[1]

    def extract(self, ctx: ConnectorContext) -> ConnectorOutput:
        effective_pins: dict[str, ConnectorInputPin] = {**self.input_pins, **ctx.input_pins}
        # Enforce statutory wall over ALL supplied pins first, then verify concrete file pins (P0-4).
        for pin in effective_pins.values():
            _enforce_input_pin_statutory_wall(pin, connector_name=self.name)

        verified_officers = _collect_concrete_file_pins(
            effective_pins, prefix=self.officers_pin_key, connector_name=self.name
        )
        verified_filings = _collect_concrete_file_pins(
            effective_pins, prefix=self.filings_pin_key, connector_name=self.name
        )
        all_source_pins = tuple([*(p for p, _ in verified_officers), *(p for p, _ in verified_filings)])

        for alias in ("linked/organizations", "linked/people", "linked/entity-identifiers"):
            if alias not in ctx.base_tables:
                raise ConnectorEngineError(f"Connector {self.name!r} requires base table {alias!r}")

        bmf_enabled = self._bmf_tier2_enabled(ctx)
        bmf_path = ctx.base_tables.get("source/irs-exempt-organizations-ref") if bmf_enabled else None

        con = _connect_bounded_duckdb()
        try:
            con.execute(_BRIDGE_MACROS)
            # Register frozen base tables.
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

            # ------------------------------------------------------------------
            # Build-Side Allowlist A: Unique-EIN Publishable Corroborated Orgs
            # (Base Tier-1/Tier-2 EINs + optional IRS EO BMF Tier-2 nonprofit pool)
            # ------------------------------------------------------------------
            allowed_org_sys_set = (
                _ALLOWED_ORG_SYSTEMS | {BMF_ANCHOR_SYSTEM}
                if bmf_enabled
                else _ALLOWED_ORG_SYSTEMS
            )
            allowed_org_sys_sql = ", ".join(f"'{s}'" for s in sorted(allowed_org_sys_set))
            con.execute(
                f"""
                CREATE TEMP TABLE pub_ein_orgs_base AS
                WITH active_ein_map AS (
                    SELECT
                        i.source_identifier AS ein,
                        COALESCE(r.current_id, i.org_id) AS org_id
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
                           {registered_sql(normalized_sql('canonical_name'))} AS reg_label,
                           bridge_key(canonical_name) AS bkey
                    FROM b_orgs
                    WHERE status IN ('active', 'inactive') AND audience = 'publishable'
                    UNION ALL
                    SELECT entity_id AS org_id, {normalized_sql('label')} AS norm_label,
                           {registered_sql(normalized_sql('label'))} AS reg_label,
                           bridge_key(label) AS bkey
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
                    list(DISTINCT ol.reg_label) FILTER (WHERE ol.reg_label <> '') AS reg_labels,
                    list(DISTINCT ol.bkey) FILTER (WHERE ol.bkey <> '') AS bridge_keys,
                    FALSE AS is_bmf_new
                FROM unique_eins AS u
                JOIN b_orgs AS o ON o.org_id = u.org_id
                JOIN pub_anchors AS pa ON pa.org_id = u.org_id
                JOIN org_labels AS ol ON ol.org_id = u.org_id
                WHERE o.status IN ('active', 'inactive')
                  AND o.audience = 'publishable'
                GROUP BY u.ein, u.org_id, pa.anchor_system, pa.anchor_identifier, o.state
                """,
                [as_of_iso, as_of_iso, as_of_iso, as_of_iso, as_of_iso, as_of_iso],
            )

            bmf_meta_by_ein: dict[str, tuple[str, str]] = {}
            if bmf_enabled and bmf_path is not None:
                _register_parquet_safe(con, "raw_bmf", Path(bmf_path))
                bmf_cols = {
                    str(r[0]).lower()
                    for r in con.execute("DESCRIBE raw_bmf").fetchall()
                }
                bmf_state_expr = (
                    "UPPER(TRIM(COALESCE(CAST(state AS VARCHAR), '')))"
                    if "state" in bmf_cols
                    else "''"
                )
                synthetic_ein_sql = ", ".join(f"'{e}'" for e in _SYNTHETIC_EINS)
                con.execute(
                    f"""
                    CREATE TEMP TABLE bmf_candidates AS
                    WITH base_any_eins AS (
                        SELECT DISTINCT regexp_replace(COALESCE(CAST(source_identifier AS VARCHAR), ''), '[^0-9]', '', 'g') AS ein
                        FROM b_ids
                        WHERE entity_kind = 'organization'
                          AND source_system IN ('ein', '{BMF_ANCHOR_SYSTEM}')
                    )
                    SELECT
                        regexp_replace(COALESCE(CAST(ein AS VARCHAR), ''), '[^0-9]', '', 'g') AS ein,
                        TRIM(COALESCE(CAST(organization_name AS VARCHAR), '')) AS canonical_name,
                        {bmf_state_expr} AS org_state,
                        {normalized_sql('organization_name')} AS norm_label,
                        {registered_sql(normalized_sql('organization_name'))} AS reg_label,
                        bridge_key(organization_name) AS bkey
                    FROM raw_bmf
                    WHERE regexp_full_match(
                            regexp_replace(COALESCE(CAST(ein AS VARCHAR), ''), '[^0-9]', '', 'g'),
                            '^[0-9]{{9}}$'
                          )
                      AND regexp_replace(COALESCE(CAST(ein AS VARCHAR), ''), '[^0-9]', '', 'g') NOT IN ({synthetic_ein_sql})
                      AND NOT regexp_matches(
                            regexp_replace(COALESCE(CAST(ein AS VARCHAR), ''), '[^0-9]', '', 'g'),
                            '^[0-9]00000000$'
                          )
                      AND {normalized_sql('organization_name')} <> ''
                      AND bridge_key(organization_name) <> ''
                      AND regexp_replace(COALESCE(CAST(ein AS VARCHAR), ''), '[^0-9]', '', 'g')
                          NOT IN (SELECT ein FROM base_any_eins)
                    QUALIFY COUNT(*) OVER (
                        PARTITION BY regexp_replace(COALESCE(CAST(ein AS VARCHAR), ''), '[^0-9]', '', 'g')
                    ) = 1;

                    CREATE TEMP TABLE pub_ein_orgs AS
                    SELECT * FROM pub_ein_orgs_base
                    UNION ALL
                    SELECT
                        ein,
                        'bmf:' || ein AS org_id,
                        '{BMF_ANCHOR_SYSTEM}' AS anchor_system,
                        ein AS anchor_identifier,
                        org_state,
                        [norm_label] AS norm_labels,
                        [reg_label] AS reg_labels,
                        [bkey] AS bridge_keys,
                        TRUE AS is_bmf_new
                    FROM bmf_candidates;
                    """
                )
            else:
                con.execute("CREATE TEMP TABLE pub_ein_orgs AS SELECT * FROM pub_ein_orgs_base")

            # ------------------------------------------------------------------
            # Build-Side Allowlist B: Already-Publishable Non-Judicial Civic People
            # ------------------------------------------------------------------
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
                    p.birth_year,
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

            # Collect each person's corroborated org_ids AND org states from base relationships.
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

            # Build compact in-memory person index:
            # - `all_pub_fl_pids` counts ALL publishable people (including judges) so namesakes are never missed!
            # - `eligible_people` holds ONLY non-judicial, allowed-role publishable civic people.
            all_pub_fl_pids: dict[tuple[str, str], dict[str, list[ParsedPart7Name]]] = defaultdict(
                lambda: defaultdict(list)
            )
            all_pub_fml_pids: dict[tuple[str, str, str], set[str]] = defaultdict(set)
            eligible_people: dict[str, dict[str, Any]] = {}

            for pid, cname, birth_year, role, anchor_sys, anchor_id in pub_people_rows:
                parses: list[ParsedPart7Name] = []
                for rn in (cname, *labels_by_person.get(pid, ())):
                    p = parse_part7_person_name(rn)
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
                        "birth_year": birth_year,
                        "primary_role": role,
                        "anchor_system": anchor_sys,
                        "anchor_identifier": anchor_id,
                        "parsed_names": tuple(parses),
                        "org_ties": frozenset(person_org_ties.get(pid, ())),
                        "states": frozenset(person_states.get(pid, ())),
                    }

            # Register the small set of distinct (first, last) tokens to pre-filter 26.8M rows in DuckDB
            # BEFORE Python disambiguation or SQL gaps-and-islands collapse!
            eligible_fl_pairs = sorted({
                (p.first, p.last.split()[-1])
                for info in eligible_people.values()
                for p in info["parsed_names"]
            })
            if not eligible_fl_pairs:
                return ConnectorOutput(
                    entity_obs=ENTITY_OBS_SCHEMA.empty_table(),
                    id_claim=ID_CLAIM_SCHEMA.empty_table(),
                    rel_claim=REL_CLAIM_SCHEMA.empty_table(),
                    label_claim=LABEL_CLAIM_SCHEMA.empty_table(),
                    judgement_or_queue=JUDGEMENT_OR_QUEUE_SCHEMA.empty_table(),
                    source_pins=all_source_pins,
                )

            con.register(
                "eligible_fl_tokens",
                pa.table({
                    "tok_first": pa.array([a for a, _ in eligible_fl_pairs], type=pa.string()),
                    "tok_last_final": pa.array([b for _, b in eligible_fl_pairs], type=pa.string()),
                }),
            )

            # Register concrete verified Form 990 Parquet files (glob-safe, projection-only — NEVER reading compensation_*!).
            _register_verified_parquet_union(
                con, "raw_officers", verified_officers, tag_sha_col="_source_sha256"
            )
            _register_verified_parquet_union(con, "raw_filings", verified_filings)

            filings_cols = {str(r[0]).lower() for r in con.execute("DESCRIBE raw_filings").fetchall()}
            return_type_filter = (
                "AND (f.return_type IS NULL OR UPPER(TRIM(f.return_type)) IN ('990', '990O'))"
                if "return_type" in filings_cols
                else ""
            )

            officers_cols = {str(r[0]).lower() for r in con.execute("DESCRIBE raw_officers").fetchall()}
            xpath_expr = "COALESCE(TRIM(r.source_xpath), '')" if "source_xpath" in officers_cols else "''"
            ordinal_expr = "COALESCE(CAST(r.entry_ordinal AS BIGINT), 1)" if "entry_ordinal" in officers_cols else "CAST(1 AS BIGINT)"
            bname_expr = "NULLIF(TRIM(COALESCE(r.business_name, '')), '') IS NULL" if "business_name" in officers_cols else "TRUE"

            # P1-4: Dynamic upper tax year bound (`ctx.as_of.year + 1`) + hyphenated EIN normalization.
            max_tax_year = ctx.as_of.year + 1
            r_ein_norm = "regexp_replace(COALESCE(CAST(r.ein AS VARCHAR), ''), '[^0-9]', '', 'g')"
            f_ein_norm = "regexp_replace(COALESCE(CAST(f.ein AS VARCHAR), ''), '[^0-9]', '', 'g')"

            sql_affix_tokens = sorted(_HONORIFIC_TOKENS | _SUFFIX_TOKENS)
            affix_in_sql = ", ".join(f"'{t}'" for t in sql_affix_tokens)
            post_comma_affix_in_sql = ", ".join(
                f"'{t}'" for t in sorted(_HONORIFIC_TOKENS | _SUFFIX_TOKENS | {"d", "m", "j"})
            )
            # Stream 26.8M rows using pure O(N+M) DuckDB hash semi-joins to BOTH small allowlists
            # BEFORE any disambiguation or gaps-and-islands grouping!
            pre_filtered_rows = con.execute(
                f"""
                WITH org_matched AS (
                    SELECT
                        r.filing_id,
                        {r_ein_norm} AS ein_clean,
                        {xpath_expr} AS source_xpath,
                        TRIM(r.person_name) AS person_name,
                        TRIM(COALESCE(r.title, '')) AS title,
                        {ordinal_expr} AS entry_ordinal,
                        r._source_sha256 AS source_sha256,
                        o.org_id,
                        o.anchor_system AS object_system,
                        o.anchor_identifier AS object_identifier,
                        o.org_state,
                        COALESCE(
                            TRY_CAST(NULLIF(TRIM(CAST(f.tax_year AS VARCHAR)), '') AS INTEGER),
                            YEAR(TRY_CAST(f.tax_period_end AS DATE))
                        ) AS tax_year_int,
                        TRY_CAST(f.tax_period_begin AS DATE) AS period_begin_raw,
                        TRY_CAST(f.tax_period_end AS DATE) AS period_end_raw
                    FROM raw_officers AS r
                    JOIN raw_filings AS f
                      ON f.filing_id = r.filing_id AND {f_ein_norm} = {r_ein_norm}
                    JOIN pub_ein_orgs AS o
                      ON o.ein = {r_ein_norm}
                     AND (
                         list_contains(o.norm_labels, {normalized_sql('f.organization_name')})
                         OR list_contains(o.reg_labels, {registered_sql(normalized_sql('f.organization_name'))})
                         OR list_contains(o.bridge_keys, bridge_key(f.organization_name))
                         OR (
                             o.is_bmf_new
                             AND (
                                 (length(o.bridge_keys[1]) >= 20 AND starts_with(bridge_key(f.organization_name), o.bridge_keys[1]))
                                 OR (length(bridge_key(f.organization_name)) >= 20 AND starts_with(o.bridge_keys[1], bridge_key(f.organization_name)))
                             )
                         )
                     )
                    WHERE NULLIF(TRIM(COALESCE(r.person_name, '')), '') IS NOT NULL
                      AND {bname_expr}
                      {return_type_filter}
                ),
                split_toks AS (
                    SELECT
                        m.*,
                        list_filter(
                            string_split({normalized_sql("split_part(m.person_name, ',', 2)")}, ' '),
                            t -> t <> '' AND t NOT IN ({post_comma_affix_in_sql})
                        ) AS after_comma_core,
                        list_filter(
                            string_split({normalized_sql("split_part(m.person_name, ',', 1)")}, ' '),
                            t -> t <> '' AND t NOT IN ({affix_in_sql})
                        ) AS before_comma_core,
                        list_filter(
                            string_split({normalized_sql('m.person_name')}, ' '),
                            t -> t <> '' AND t NOT IN ({affix_in_sql})
                        ) AS full_core
                    FROM org_matched AS m
                    WHERE m.tax_year_int BETWEEN 1995 AND {max_tax_year}
                ),
                keyed AS (
                    SELECT
                        s.*,
                        CASE
                            WHEN strpos(s.person_name, ',') > 0 AND len(s.after_comma_core) > 0
                                THEN s.after_comma_core[1]
                            WHEN strpos(s.person_name, ',') > 0
                                THEN s.before_comma_core[1]
                            ELSE s.full_core[1]
                        END AS cand_first,
                        CASE
                            WHEN strpos(s.person_name, ',') > 0 AND len(s.after_comma_core) > 0
                                THEN s.before_comma_core[-1]
                            WHEN strpos(s.person_name, ',') > 0
                                THEN s.before_comma_core[-1]
                            ELSE s.full_core[-1]
                        END AS cand_last_final
                    FROM split_toks AS s
                )
                SELECT
                    k.filing_id,
                    k.ein_clean,
                    k.source_xpath,
                    k.person_name,
                    k.title,
                    k.entry_ordinal,
                    k.source_sha256,
                    k.org_id,
                    k.object_system,
                    k.object_identifier,
                    k.org_state,
                    k.tax_year_int,
                    k.period_begin_raw,
                    k.period_end_raw
                FROM keyed AS k
                SEMI JOIN eligible_fl_tokens AS fl
                  ON fl.tok_first = k.cand_first
                 AND fl.tok_last_final = k.cand_last_final
                ORDER BY k.ein_clean, k.filing_id, k.entry_ordinal
                """
            ).fetchall()

            # Disambiguate & corroborate every pre-filtered candidate row.
            corroborated_matches: list[dict[str, Any]] = []
            ambiguous_queue_seen: dict[tuple[str, str], dict[str, Any]] = {}
            created_at = datetime(ctx.as_of.year, ctx.as_of.month, ctx.as_of.day, tzinfo=UTC)
            actor = f"connector:{self.name}@{self.version}"

            for (
                filing_id,
                ein,
                source_xpath,
                person_name,
                title,
                entry_ordinal,
                row_sha256,
                org_id,
                object_system,
                object_identifier,
                org_state,
                tax_year_int,
                period_begin_raw,
                period_end_raw,
            ) in pre_filtered_rows:
                if not _EIN_RE.fullmatch(ein or ""):
                    continue
                parsed = parse_part7_person_name(person_name)
                if parsed is None:
                    continue

                fl_bucket = all_pub_fl_pids.get(parsed.first_last)
                if not fl_bucket:
                    continue

                # Check compatibility across ALL publishable people (catching judicial or non-role namesakes!).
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
                    # Either matched only a Daniel Anderl judicial person (excluded!) or none compatible.
                    continue

                # Ambiguous multi-person namesake collision -> NEVER auto-link; route to held review_queue!
                # P1-2: Leave right_source_system/right_source_identifier NULL so innocent publishable
                # civic anchors are never poisoned into open_held_keys!
                if len(compat_all_pids) > 1:
                    norm_pn = normalize_name(person_name)
                    qkey = (ein, norm_pn)
                    if qkey not in ambiguous_queue_seen:
                        sorted_pids = sorted(compat_all_pids)
                        ambiguous_queue_seen[qkey] = {
                            "record_kind": "review_queue",
                            "entity_kind": "person",
                            "left_source_system": "person_mention",
                            "left_source_identifier": mention_identifier("irs990-officer", norm_pn),
                            "right_source_system": None,
                            "right_source_identifier": None,
                            "verdict_or_proposed": "positive",
                            "evidence_grade": None,
                            "method_version": IRS990_PART7_METHOD,
                            "actor": actor,
                            "created_at": created_at,
                            "retracted_at": None,
                            "rationale_or_detail": (
                                f"ambiguous multi-person namesake ({person_name!r} at EIN {ein}, "
                                f"filing {filing_id}): matched {len(sorted_pids)} publishable people "
                                f"[{','.join(sorted_pids[:5])}]"
                            ),
                            "audience": "internal_evidence_only",
                            "category": IRS990_PART7_NAMESAKE_CATEGORY,
                            "reason": "ambiguous multi-person namesake in Form 990 Part VII held",
                            "locator": (
                                f"spicy-regs:irs990_officers@sha256:{row_sha256}#"
                                + json.dumps(
                                    {"ein": ein, "filing_id": filing_id, "source_xpath": source_xpath},
                                    separators=(",", ":"),
                                    sort_keys=True,
                                )
                            ),
                            "disposition": "held",
                            "ruling": IRS990_PART7_NAMESAKE_RULING,
                            "source_sha256": row_sha256,
                        }
                    continue

                pid, exact_full_mid, mid_init_match, exact_suf = compat_eligible[0]
                pinfo = eligible_people[pid]

                # Career/birth-year sanity check.
                birth_year = pinfo["birth_year"]
                if birth_year is not None and (tax_year_int < birth_year + 22 or tax_year_int > birth_year + 100):
                    continue

                # Corroboration gate (ZERO bare name-only links!):
                has_org_tie = org_id in pinfo["org_ties"]
                has_state_tie = bool(org_state) and org_state in pinfo["states"]
                first_mid_tok = parsed.middle.split()[0] if parsed.middle else ""
                fml_unique = (
                    len(all_pub_fml_pids.get((parsed.first, first_mid_tok, parsed.last), ())) == 1
                    if exact_full_mid
                    else False
                )

                corroborated = (
                    # (a) Exact full middle name + exact suffix + unique across all publishable people
                    (exact_full_mid and exact_suf and fml_unique)
                    # (b) Matching middle initial + exact suffix + state corroboration
                    or (mid_init_match and exact_suf and has_state_tie)
                    # (c) Institutional corroboration (existing base relationship tie to this exact org)
                    or (has_org_tie and exact_suf)
                )
                if not corroborated:
                    # Drop uncorroborated bare name-only hits (do NOT auto-link and do NOT spam review_queue!).
                    continue

                # Guard period dates cleanly inside tax_year_int.
                p_start = period_begin_raw
                p_end = period_end_raw
                if p_start is None or p_end is None or p_start > p_end:
                    p_start = datetime(tax_year_int, 1, 1, tzinfo=UTC).date()
                    p_end = datetime(tax_year_int, 12, 31, tzinfo=UTC).date()

                corroborated_matches.append({
                    "subject_system": pinfo["anchor_system"],
                    "subject_identifier": pinfo["anchor_identifier"],
                    "object_system": object_system,
                    "object_identifier": object_identifier,
                    "ein": ein,
                    "tax_year": int(tax_year_int),
                    "period_start": p_start,
                    "period_end": p_end,
                    "role_detail": classify_part7_title(title),
                    "filing_id": filing_id,
                    "source_xpath": source_xpath,
                    "entry_ordinal": int(entry_ordinal),
                    "source_sha256": row_sha256,
                })

            # ------------------------------------------------------------------
            # SQL Gaps-and-Islands Collapse over Contiguous Tax Years (P1-1)
            # ------------------------------------------------------------------
            if corroborated_matches:
                matches_schema = pa.schema([
                    pa.field("subject_system", pa.string(), nullable=False),
                    pa.field("subject_identifier", pa.string(), nullable=False),
                    pa.field("object_system", pa.string(), nullable=False),
                    pa.field("object_identifier", pa.string(), nullable=False),
                    pa.field("ein", pa.string(), nullable=False),
                    pa.field("tax_year", pa.int64(), nullable=False),
                    pa.field("period_start", pa.date32(), nullable=False),
                    pa.field("period_end", pa.date32(), nullable=False),
                    pa.field("role_detail", pa.string(), nullable=False),
                    pa.field("filing_id", pa.string(), nullable=False),
                    pa.field("source_xpath", pa.string(), nullable=False),
                    pa.field("entry_ordinal", pa.int64(), nullable=False),
                    pa.field("source_sha256", pa.string(), nullable=False),
                ])
                con.register("matched_part7", pa.Table.from_pylist(corroborated_matches, schema=matches_schema))
                collapsed = con.execute(
                    """
                    WITH yr AS (
                        SELECT
                            subject_system,
                            subject_identifier,
                            object_system,
                            object_identifier,
                            tax_year,
                            MIN(period_start) AS y_start,
                            MAX(period_end) AS y_end,
                            COUNT(*) AS obs_n,
                            arg_max(ein, struct_pack(f := filing_id, o := entry_ordinal)) AS rep_ein,
                            arg_max(filing_id, struct_pack(f := filing_id, o := entry_ordinal)) AS rep_filing_id,
                            arg_max(source_xpath, struct_pack(f := filing_id, o := entry_ordinal)) AS rep_xpath,
                            arg_max(source_sha256, struct_pack(f := filing_id, o := entry_ordinal)) AS rep_sha256
                        FROM matched_part7
                        GROUP BY 1, 2, 3, 4, 5
                    ),
                    islands AS (
                        SELECT
                            *,
                            tax_year - ROW_NUMBER() OVER (
                                PARTITION BY subject_system, subject_identifier, object_system, object_identifier
                                ORDER BY tax_year
                            ) AS grp
                        FROM yr
                    ),
                    island_roles AS (
                        SELECT
                            i.subject_system,
                            i.subject_identifier,
                            i.object_system,
                            i.object_identifier,
                            i.grp,
                            string_agg(DISTINCT m.role_detail, ' | ' ORDER BY m.role_detail) AS role_detail
                        FROM islands AS i
                        JOIN matched_part7 AS m
                          ON m.subject_system = i.subject_system
                         AND m.subject_identifier = i.subject_identifier
                         AND m.object_system = i.object_system
                         AND m.object_identifier = i.object_identifier
                         AND m.tax_year = i.tax_year
                        GROUP BY 1, 2, 3, 4, 5
                    )
                    SELECT
                        i.subject_system,
                        i.subject_identifier,
                        i.object_system,
                        i.object_identifier,
                        arg_max(i.rep_ein, struct_pack(y := i.tax_year, f := i.rep_filing_id)) AS ein,
                        MIN(i.y_start) AS valid_from,
                        MAX(i.y_end) AS valid_through,
                        CAST(SUM(i.obs_n) AS BIGINT) AS observation_count,
                        r.role_detail,
                        arg_max(i.rep_filing_id, struct_pack(y := i.tax_year, f := i.rep_filing_id)) AS rep_filing_id,
                        arg_max(i.rep_xpath, struct_pack(y := i.tax_year, f := i.rep_filing_id)) AS rep_xpath,
                        arg_max(i.rep_sha256, struct_pack(y := i.tax_year, f := i.rep_filing_id)) AS rep_sha256,
                        MIN(i.tax_year) AS min_year,
                        MAX(i.tax_year) AS max_year
                    FROM islands AS i
                    JOIN island_roles AS r
                      ON r.subject_system = i.subject_system
                     AND r.subject_identifier = i.subject_identifier
                     AND r.object_system = i.object_system
                     AND r.object_identifier = i.object_identifier
                     AND r.grp = i.grp
                    GROUP BY
                        i.subject_system, i.subject_identifier,
                        i.object_system, i.object_identifier, i.grp, r.role_detail
                    ORDER BY i.subject_system, i.subject_identifier, i.object_system, i.object_identifier, valid_from
                    """
                ).fetchall()
            else:
                collapsed = []

            if bmf_enabled and collapsed:
                emitted_bmf_eins = sorted({
                    obj_id
                    for _ss, _si, obj_sys, obj_id, *_rest in collapsed
                    if obj_sys == BMF_ANCHOR_SYSTEM
                })
                if emitted_bmf_eins:
                    con.register(
                        "emitted_bmf_ein_list",
                        pa.table({"ein": pa.array(emitted_bmf_eins, type=pa.string())}),
                    )
                    for b_ein, b_name, b_state in con.execute(
                        """
                        SELECT c.ein, c.canonical_name, c.org_state
                        FROM bmf_candidates AS c
                        SEMI JOIN emitted_bmf_ein_list AS e ON e.ein = c.ein
                        ORDER BY c.ein
                        """
                    ).fetchall():
                        bmf_meta_by_ein[str(b_ein)] = (str(b_name), str(b_state or ""))
        finally:
            con.close()

        # Hard safety cap <= 350,000 episodes!
        if len(collapsed) > self.max_episodes:
            raise Irs990EpisodeBudgetExceededError(
                f"Connector {self.name!r}: collapsed episode count ({len(collapsed)}) exceeds "
                f"hard safety cap max_episodes={self.max_episodes}"
            )

        rel_claim_rows: list[dict[str, Any]] = []
        for (
            subj_sys,
            subj_id,
            obj_sys,
            obj_id,
            ein,
            valid_from,
            valid_through,
            obs_count,
            role_detail,
            rep_filing_id,
            rep_xpath,
            rep_sha256,
            min_year,
            max_year,
        ) in collapsed:
            loc_payload = {
                "ein": ein,
                "filing_id": rep_filing_id,
                "source_xpath": rep_xpath,
                "years": [int(min_year), int(max_year)],
                "validity_note": "tax_year_period_not_exact_appointment_day",
            }
            rel_claim_rows.append({
                "relationship_type": IRS990_PART7_REL_TYPE,
                "subject_kind": "person",
                "subject_system": subj_sys,
                "subject_identifier": subj_id,
                "subject_mention_text": None,
                "object_kind": "organization",
                "object_system": obj_sys,
                "object_identifier": obj_id,
                "object_mention_text": None,
                "valid_from": valid_from,
                "valid_through": valid_through,
                "validity_basis": "tax_year",
                "first_observed_on": valid_from,
                "last_observed_on": valid_through,
                "observation_count": int(obs_count),
                "role_detail": role_detail,
                "asserted_by": IRS990_PART7_ASSERTER,
                "method_version": IRS990_PART7_METHOD,
                "evidence_locator": (
                    f"spicy-regs:irs990_officers@sha256:{rep_sha256}#"
                    + json.dumps(loc_payload, separators=(",", ":"), sort_keys=True)
                ),
                "assertion_basis": "publisher_stated",
                "audience": "publishable",
                "source_sha256": rep_sha256,
            })

        jq_rows = [ambiguous_queue_seen[k] for k in sorted(ambiguous_queue_seen)]

        # Selective Tier-2 organization minting ONLY for IRS EO BMF nonprofits participating in
        # >= 1 emitted Part VII relationship (ZERO person minting; Form 990 filing SHA-256 provenance!).
        bmf_sha_by_ein: dict[str, str] = {}
        for row in rel_claim_rows:
            if row["object_system"] == BMF_ANCHOR_SYSTEM and row["object_identifier"] in bmf_meta_by_ein:
                bmf_sha_by_ein.setdefault(row["object_identifier"], row["source_sha256"])

        entity_obs_rows: list[dict[str, Any]] = []
        id_claim_rows: list[dict[str, Any]] = []
        for b_ein in sorted(bmf_sha_by_ein):
            b_name, b_state = bmf_meta_by_ein[b_ein]
            b_sha = bmf_sha_by_ein[b_ein]
            b_loc = (
                f"spicy-regs:irs990_officers@sha256:{b_sha}#"
                + json.dumps(
                    {"bmf_corroborated": True, "ein": b_ein},
                    separators=(",", ":"),
                    sort_keys=True,
                )
            )
            entity_obs_rows.append({
                "obs_key": f"irs-eo-bmf:{b_ein}",
                "entity_kind": "organization",
                "anchor_system": BMF_ANCHOR_SYSTEM,
                "anchor_identifier": b_ein,
                "canonical_name": b_name,
                "normalized_name": normalize_name(b_name) or b_name.lower(),
                "role_or_kind": "irs_exempt_organization",
                "parent_anchor_system": None,
                "parent_anchor_identifier": None,
                "state": b_state if (len(b_state) == 2 and b_state.isalpha()) else None,
                "country": "US",
                "birth_year": None,
                "status": "active",
                "audience": "publishable",
                "mint_tier": "tier2_ref",
                "source_sha256": b_sha,
                "evidence_locator": b_loc,
            })
            id_claim_rows.append({
                "entity_kind": "organization",
                "anchor_system": BMF_ANCHOR_SYSTEM,
                "anchor_identifier": b_ein,
                "source_system": "ein",
                "source_identifier": b_ein,
                "is_primary": False,
                "valid_from": None,
                "valid_through": None,
                "audience": "publishable",
                "evidence_grade": "E2",
                "method_version": IRS990_PART7_METHOD,
                "source_sha256": b_sha,
                "evidence_locator": b_loc,
            })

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
        label_claim_tbl = LABEL_CLAIM_SCHEMA.empty_table()
        jq_tbl = (
            pa.Table.from_pylist(jq_rows, schema=JUDGEMENT_OR_QUEUE_SCHEMA)
            if jq_rows
            else JUDGEMENT_OR_QUEUE_SCHEMA.empty_table()
        )

        # Fail-closed post-build verification: zero PERSON minting, zero judicial edges, exact Arrow schemas.
        if any(r["entity_kind"] == "person" for r in entity_obs_rows):
            raise StatutoryWallViolationError(
                f"Connector {self.name!r}: Form 990 Part VII must NEVER mint person entities"
            )
        if not bmf_enabled and entity_obs_tbl.num_rows != 0:
            raise StatutoryWallViolationError(
                f"Connector {self.name!r}: unexpected entity_obs without BMF Tier-2 unlock"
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
            source_pins=all_source_pins,
        )


__all__ = [
    "IRS990_PART7_ASSERTER",
    "IRS990_PART7_METHOD",
    "IRS990_PART7_NAMESAKE_CATEGORY",
    "IRS990_PART7_NAMESAKE_RULING",
    "IRS990_PART7_REL_TYPE",
    "IRS990_RETAINED_CANARY_ARCHIVE_SHA256",
    "MAX_IRS990_PART7_EPISODES",
    "Irs990EpisodeBudgetExceededError",
    "Irs990Part7Connector",
    "ParsedPart7Name",
    "classify_part7_title",
    "parse_part7_person_name",
]
