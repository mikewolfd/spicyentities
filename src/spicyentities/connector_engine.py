"""Streaming DuckDB/Arrow connector execution engine for SpicyEntities.

Runs one or more declarative ``ConnectorSpec`` implementations against a
fail-closed ``VerifiedBaseSnapshot`` (e.g., frozen ``seed-v68``) and a
read-only Tier-1 ``Ledger`` / ``LedgerIndex``, enforcing:

1. Registration & attestation gates (export tier, all 5 statutory-wall flags,
   visual review receipt SHA-256, lineage ref, registered vocabularies),
2. Input pin digest verification, strict 5-table Arrow schema validation, and
   vectorized DuckDB Layer 1/2 statutory-wall & Daniel Anderl judicial checks,
3. Deterministic two-tier identity routing (existing base anchors -> read-only
   Tier-1 ``Ledger`` / ``LedgerIndex`` lookup raising ``UnissuedAnchorError``
   on missing anchors; Tier-2 ``tier2_ref`` via ``ledger.mint_reference_id()``),
4. Fail-closed conflict quarantine with **NO grade-based multi-target
   tie-breaking** (Wave 0T Addendum #2): REF-035 ``evidence_grade`` only orders
   corroborating claims for the SAME target; multi-target ties, unresolved
   anchors, open ``disposition='held'`` queue rows, or unretracted ``negative``
   judgements targeting that entity refuse auto-assignment and route to
   ``linked/review-queue`` (``disposition='held'``),
5. DuckDB/Arrow merge into L0/L1/L2/L3 + ``provenance/l1_holder_index.parquet``
   with verbatim preservation of ``prior/entity-judgements.parquet`` and
   ``prior/review-queue.parquet`` and bit-identical zero-connector parity.
"""

from __future__ import annotations

import contextlib
import gc
import hashlib
import json
import logging
import os
import shutil
import tempfile
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, fields as dataclass_fields, is_dataclass, replace
from datetime import UTC, date, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any
from uuid import uuid4

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq
import spicy_docs_persons

from spicyentities import _seed_data, irs_roster
from spicyentities.base_snapshot import (
    L1_HOLDER_INDEX_SCHEMA,
    VerifiedBaseSnapshot,
)
from spicyentities.connector_spec import (
    CONNECTOR_SCHEMAS,
    ENTITY_OBS_MINT_TIERS,
    ConnectorContext,
    ConnectorInputPin,
    ConnectorOutput,
    ConnectorSpec,
    is_hex64,
    is_safe_relative_path,
    validate_arrow_table_schema,
    validate_connector_registration,
    verify_input_pin,
)
from spicyentities.guards import (
    ASSERTION_BASES,
    AUDIENCES,
    CONTRIBUTION_TABLE_PATTERNS,
    CURRENT_STATUSES,
    DEFAULT_LOCATOR_NAMESPACE,
    DIRECT_ANCHOR_EVIDENCE_GRADE,
    DIRECT_ANCHOR_METHOD_VERSION,
    DISCLOSURE_TABLE_PATTERNS,
    ENTITY_KINDS,
    EVIDENCE_GRADE_CONFIDENCE,
    EVIDENCE_GRADE_RANK,
    EVIDENCE_GRADES,
    IMMUTABLE_VERDICT_COLUMNS,
    JUDGEMENTS,
    LABEL_KINDS,
    LOCATOR_NAMESPACES,
    MATCH_IDENTIFIER_SYSTEMS,
    MENTION_IDENTIFIER_PATTERN,
    MENTION_SYSTEMS,
    METHOD_VERSION_PATTERN,
    NON_MERGE_KEY_SYSTEMS,
    PERSON_PRIMARY_ROLES,
    RELATIONSHIP_ASSERTERS,
    RELATIONSHIP_AUDIENCE_RULES,
    RELATIONSHIP_TYPES,
    SEED_LOCATOR_PATTERN,
    SYSTEM_DEFINITIONS,
    SYSTEM_KINDS,
    VALIDITY_BASES,
    WITNESS_REVISION_HOLDS,
    disputed_hearing_target,
    once_per_entity_systems,
    system_pattern,
)
from spicyentities.ledger import (
    Anchor,
    Ledger,
    LedgerIndex,
    head_path_for,
    lookup_ledger_anchors,
    mint_reference_ids_batch,
)
from spicyentities.names import NAME_RULE, normalized_sql
from spicyentities.rulings import RULINGS

# Statutorily forbidden predicate/asserter patterns mirroring guards.py & publish_public.py.
_FORBIDDEN_ASSERTER_PATTERNS: tuple[str, ...] = (
    "%contribut%",
    "%receipt%",
    "%itcont%",
    "%indiv%",
    "%donor%",
    "%donation%",
    "dime%",
    "%financial_disclosure%",
    "%disclosure%",
    "oge%",
)
_FORBIDDEN_PREDICATE_PATTERNS: tuple[str, ...] = (
    "%contribut%",
    "%donor%",
    "%donation%",
    "%financial_disclosure%",
    "%disclosure%",
    "%receipt%",
    "%itcont%",
    "%small_donor%",
    "%campaign_gift%",
)

# Daniel Anderl Judicial Security & Privacy Act: residential / personal PII indicators refused on judicial records.
_JUDICIAL_ROLES: tuple[str, ...] = ("judge", "non_article_iii_judge")
_JUDICIAL_SYSTEMS: tuple[str, ...] = ("fjc", "courtlistener_person", "scdb_justice")
_JUDICIAL_PII_PATTERN = (
    r"(?i)(\b(home\s+address|residential\s+address|residence|street\s+address|personal\s+pii|"
    r"ssn|social\s+security|date\s+of\s+birth|dob\s*[:=]|apt\.?\s*[0-9]+|home_address|personal_phone)\b"
    r"|[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,})"
)

# Quarantined conflict queue defaults (registered in rulings.RULINGS with disposition='held').
_CONFLICT_CATEGORY = "identifier-conflict"
_CONFLICT_RULING = "e3-s13-held"

# Review-queue categories holding edge/date/cycle/disclosure anomalies rather than
# disputing an entity anchor's identity or identifier ownership. These must not
# poison Addendum #2 identity holds (`open_held_keys` / `open_held_obs_keys`).
_NON_IDENTITY_HOLD_CATEGORIES: frozenset[str] = frozenset({
    "usaspending-parent-cycle",
    "ror-parent-cycle-quarantined",
    "ror-parent-cycle-held",
    "sec-role-other",
    "sec-role-no-period",
    "lda-filing-after-termination",
    "lda-termination-before-first-period",
    "fara-inverted-dates",
    "fara-inverted-dates-held",
    "sam-excl-inverted-dates",
    "sam-excl-inverted-dates-held",
    "oira-unmapped-agency-code",
    "oira-unmapped-agency-held",
    "oira-requestor-uncorroborated",
    "oira-requestor-uncorroborated-held",
    "gsa-iolp-inverted-lease-dates",
    "gsa-iolp-inverted-dates-held",
    "gsa-iolp-uncorroborated-lessor",
    "gsa-iolp-lessor-uncorroborated-held",
    "ct-disclosure-hearing-hold",
    "ct-disclosure-dated-employment-gap",
    "ct-disclosure-invalid-dates",
    "ct-disclosure-passage-unverified",
    "ct-disclosure-matcher-proposal",
    "ct-disclosure-unverified-held",
    "schedule-r-ein-hygiene",
    "schedule-r-unsupported-anchor",
    "cross-connector-name-state",
    "state-charter-merger-cycle",
    # Wave C non-identity hold categories (aligned with wavec_registry.WAVEC_NON_IDENTITY_HOLD_CATEGORIES).
    "irs990-self-grant",
    "lda-target-agency-unmapped",
    "reg-comments-agency-unmapped",
    "legiscan-bill-join-ambiguous",
})

# `relationship-source-conflict` (including `[held-same-name]` parent edges) stays
# in `open_held_keys` to block automatic cross-entity `id_claim`/positive merges,
# but must not block an anchor from being minted as its own distinct entity_obs.
_OBS_MINT_EXEMPT_HOLD_CATEGORIES: frozenset[str] = _NON_IDENTITY_HOLD_CATEGORIES | frozenset({
    "relationship-source-conflict",
})


logger = logging.getLogger(__name__)

PHASE_CACHE_SCHEMA_VERSION = "spicyentities.phase_cache.v1"
PHASE_CACHE_MANIFEST_FILENAME = "manifest.json"


class ConnectorEngineError(ValueError):
    """Base error raised by ``connector_engine`` when a fail-closed gate rejects execution."""


class ConnectorRegistrationError(ConnectorEngineError):
    """Raised when a connector fails registration, export tier, visual-review, or vocabulary checks."""


class StatutoryWallViolationError(ConnectorEngineError):
    """Raised when a connector violates Layer 1/2 statutory walls, EIN rules, or Daniel Anderl protections."""


class PhaseCacheCorruptionError(ConnectorEngineError):
    """Raised when a content-addressed phase cache entry is corrupt, mismatched, or contains a symlink."""

    def __init__(self, message: str, *, is_symlink_violation: bool = False) -> None:
        self.is_symlink_violation = is_symlink_violation
        super().__init__(message)


class UnissuedAnchorError(ConnectorEngineError):
    """Raised when Tier-1 entity anchors are absent from the read-only ledger.

    ``run_connectors()`` never mutates the ledger. Issue the reported ``unissued_anchors``
    in Phase B (``python -m spicyentities.ledger issue-seed``) and re-run.
    """

    def __init__(self, unissued_anchors: Sequence[Anchor], message: str | None = None) -> None:
        self.unissued_anchors: tuple[Anchor, ...] = tuple(sorted(set(unissued_anchors)))
        preview = ", ".join(f"{kind}:{sys_name}:{ident}" for kind, sys_name, ident in self.unissued_anchors[:20])
        more = f" (+{len(self.unissued_anchors) - 20} more)" if len(self.unissued_anchors) > 20 else ""
        super().__init__(
            message
            or f"Unissued Tier-1 anchor(s) ({len(self.unissued_anchors)}): {preview}{more}. "
            "Ledger is strictly read-only inside run_connectors(); run Phase B `ledger issue-seed` first."
        )


@dataclass(frozen=True, slots=True)
class EngineOptions:
    """Execution controls for ``run_connectors()``."""

    as_of: date
    include_enclave_sources: bool = False
    allow_tier2_mint: bool = True
    run_precision_gate: bool = True
    two_phase: bool = True
    run_phase2_reconciliation: bool = False
    org_audit_receipts: Any = None
    input_pins: Mapping[str, ConnectorInputPin] | None = None
    connector_input_pins: Mapping[str, Mapping[str, ConnectorInputPin]] | None = None
    phase_cache_dir: Path | None = None
    fail_on_corrupt_phase_cache: bool = False
    allow_synthetic_calibration: bool = False
    require_calibration_provenance: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.as_of, date) or isinstance(self.as_of, datetime):
            raise ConnectorEngineError(
                f"EngineOptions.as_of must be a datetime.date (not datetime), got {type(self.as_of).__name__}"
            )
        for flag_name in (
            "include_enclave_sources",
            "allow_tier2_mint",
            "run_precision_gate",
            "two_phase",
            "run_phase2_reconciliation",
            "fail_on_corrupt_phase_cache",
            "allow_synthetic_calibration",
            "require_calibration_provenance",
        ):
            if not isinstance(getattr(self, flag_name), bool):
                raise ConnectorEngineError(
                    f"EngineOptions.{flag_name} must be a bool, got {type(getattr(self, flag_name)).__name__}"
                )
        if self.input_pins is not None and not isinstance(self.input_pins, Mapping):
            raise ConnectorEngineError(
                f"EngineOptions.input_pins must be a Mapping or None, got {type(self.input_pins).__name__}"
            )
        if self.connector_input_pins is not None and not isinstance(self.connector_input_pins, Mapping):
            raise ConnectorEngineError(
                "EngineOptions.connector_input_pins must be a Mapping or None, "
                f"got {type(self.connector_input_pins).__name__}"
            )
        if self.phase_cache_dir is not None:
            if isinstance(self.phase_cache_dir, str):
                if not self.phase_cache_dir.strip():
                    raise ConnectorEngineError(
                        "EngineOptions.phase_cache_dir must be a non-empty path"
                    )
                object.__setattr__(self, "phase_cache_dir", Path(self.phase_cache_dir))
            elif not isinstance(self.phase_cache_dir, Path):
                raise ConnectorEngineError(
                    "EngineOptions.phase_cache_dir must be a Path, str, or None, "
                    f"got {type(self.phase_cache_dir).__name__}"
                )


@dataclass(frozen=True, slots=True)
class EngineBuildResult:
    """Materialized L0/L1/L2/L3 + prior/* outputs ready for DocSpec L4 materialization."""

    tables_dir: Path
    source_specs: tuple[dict[str, Any], ...]
    connector_summaries: tuple[dict[str, Any], ...]
    l1_holder_index_path: Path
    phase_cache_events: tuple[dict[str, Any], ...] = ()

    @property
    def prior_judgements_path(self) -> Path:
        return self.tables_dir.parent / "prior/entity-judgements.parquet"

    @property
    def prior_review_queue_path(self) -> Path:
        return self.tables_dir.parent / "prior/review-queue.parquet"


# ---------------------------------------------------------------------------
# Internal Helpers (DuckDB registration, SQL fragments, literal copying)
# ---------------------------------------------------------------------------


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql_in(values: Sequence[str]) -> str:
    return ", ".join(_sql_quote(v) for v in values)


def _like_any(expr: str, patterns: Sequence[str]) -> str:
    return "(" + " OR ".join(f"lower(COALESCE({expr}, '')) LIKE {_sql_quote(p.lower())}" for p in patterns) + ")"


def _locator_table_sql(col: str) -> str:
    """DuckDB SQL equivalent of ``guards._LOCATOR_TABLE`` (also extracts ``ns:table#key`` forms)."""
    return (
        f"replace(regexp_replace(regexp_replace(lower(COALESCE({col}, '')), "
        r"'(?s)^seed:([a-z0-9_-]+)(#.*)?$', '\1'), "
        r"'(?s)^[a-z][a-z-]*:([a-z0-9_-]+)(@.*|#.*)?$', '\1'), '-', '_')"
    )


def _like_any_path_segments(expr: str, patterns: Sequence[str], *, include_query_seps: bool = False) -> str:
    """Match SQL LIKE patterns against both the start of ``expr`` and any delimited path/query segment."""
    clauses: list[str] = []
    seps = ("/", "?", "&", "=") if include_query_seps else ("/",)
    for pat in patterns:
        p = pat.lower()
        clauses.append(f"lower(COALESCE({expr}, '')) LIKE {_sql_quote(p)}")
        if not p.startswith("%"):
            for sep in seps:
                clauses.append(f"lower(COALESCE({expr}, '')) LIKE {_sql_quote('%' + sep + p)}")
    return "(" + " OR ".join(clauses) + ")"


def _statutory_locator_with_query_sql(col: str) -> str:
    """Strip scheme+authority FIRST, then strip strictly ``@sha256:<64-hex>`` and ``#fragment``
    while keeping ``/`` path segments and ``?query`` parameters intact (so ``https://user@host/...``,
    ``dir@v1/...``, ``/data/fec_receipts/part-0.parquet``, and ``?table=fec_receipts`` cannot bypass)."""
    return (
        f"replace(regexp_replace(regexp_replace(regexp_replace(lower(TRIM(COALESCE({col}, ''))), "
        r"'^[a-z][a-z0-9_+.-]*:(?://[^/]*/)?', ''), "
        r"'(?s)#.*$', ''), "
        r"'@sha256:[0-9a-f]{64}', ''), '-', '_')"
    )


def _statutory_locator_path_sql(col: str) -> str:
    """Pre-fragment/pre-query path component (scheme+authority and strict ``@sha256:<64-hex>`` stripped)
    so numeric IDs/digests containing ``8872`` inside ``#owner_cik=0001188727`` never false-positive
    against ``%8872%``, while path segments like ``/data/fec_receipts/part-0.parquet`` stay checked."""
    return f"regexp_replace({_statutory_locator_with_query_sql(col)}, '(?s)\\?.*$', '')"


def _statutory_locator_target_sql(col: str) -> str:
    """Basename of ``_statutory_locator_path_sql(col)`` after the last ``/``."""
    return f"regexp_replace({_statutory_locator_path_sql(col)}, '^.*/', '')"


def _grade_rank_sql(expr: str) -> str:
    whens = " ".join(f"WHEN {_sql_quote(g)} THEN {r}" for g, r in EVIDENCE_GRADE_RANK.items())
    return f"CASE {expr} {whens} END"


def _grade_conf_sql(expr: str) -> str:
    whens = " ".join(f"WHEN {_sql_quote(g)} THEN CAST({c} AS DOUBLE)" for g, c in EVIDENCE_GRADE_CONFIDENCE.items())
    return f"CASE {expr} {whens} END"


def _created_at_iso_sql(col: str) -> str:
    """Format a UTC TIMESTAMPTZ column identically to Python ``datetime.isoformat()``."""
    return (
        f"CASE WHEN CAST(extract('microsecond' FROM ({col} AT TIME ZONE 'UTC')) AS BIGINT) % 1000000 = 0 "
        f"THEN strftime({col} AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%S+00:00') "
        f"ELSE strftime({col} AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%S.%f+00:00') END"
    )


def _register_parquet(con: duckdb.DuckDBPyConnection, view_name: str, path: Path) -> None:
    raw = str(path)
    if any(ch in raw for ch in "*?[]"):
        con.register(view_name, ds.dataset(path, format="parquet"))
    else:
        con.register(view_name, con.read_parquet(raw))


def _copy_file_verbatim(src: Path, dst: Path) -> None:
    dst.parent.mkdir(parents=True, exist_ok=True)
    with src.open("rb") as reader, dst.open("wb") as writer:
        while chunk := reader.read(1 << 20):
            writer.write(chunk)
        writer.flush()
        os.fsync(writer.fileno())


def _write_aligned_parquet(table: pa.Table, target_schema: pa.Schema, dst: Path) -> None:
    """Align ``table`` to ``target_schema`` and write deterministically with ZSTD."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    aligned = table.select(target_schema.names).cast(target_schema)
    pq.write_table(aligned, dst, compression="zstd", row_group_size=65_536)
    with dst.open("rb") as handle:
        os.fsync(handle.fileno())


def _write_query_aligned_parquet(
    con: duckdb.DuckDBPyConnection,
    sql: str,
    target_schema: pa.Schema,
    dst: Path,
) -> None:
    """Stream a DuckDB query into a ZSTD Parquet file matching ``target_schema`` in bounded memory."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    reader = con.execute(sql).to_arrow_reader(batch_size=65_536)
    with pq.ParquetWriter(dst, target_schema, compression="zstd") as writer:
        wrote_any = False
        for batch in reader:
            tbl = pa.Table.from_batches([batch]).select(target_schema.names).cast(target_schema)
            writer.write_table(tbl, row_group_size=65_536)
            wrote_any = True
        if not wrote_any:
            writer.write_table(target_schema.empty_table())
    with dst.open("rb") as handle:
        os.fsync(handle.fileno())


def _tagged_schema(base_schema: pa.Schema) -> pa.Schema:
    return pa.schema([
        *list(base_schema),
        pa.field("_connector_name", pa.string(), nullable=False),
        pa.field("_connector_version", pa.string(), nullable=False),
        pa.field("_export_tier", pa.string(), nullable=False),
    ])


def _register_spilled_parquet_view(
    con: duckdb.DuckDBPyConnection,
    view_name: str,
    paths: Sequence[Path],
    base_schema: pa.Schema,
) -> None:
    """Register zero or more spilled connector Parquet files in DuckDB without holding them in RAM."""
    schema = _tagged_schema(base_schema)
    if not paths:
        con.register(view_name, schema.empty_table())
        return
    if any(any(ch in str(p) for ch in "*?[]") for p in paths):
        con.register(view_name, ds.dataset([str(p) for p in paths], format="parquet", schema=schema))
    else:
        path_list = ", ".join(_sql_quote(str(p)) for p in paths)
        con.execute(f"CREATE TEMP VIEW {view_name} AS SELECT * FROM read_parquet([{path_list}])")


def _lookup_tier1_anchors(
    ledger: Ledger | LedgerIndex | Path,
    anchors: Iterable[Anchor],
) -> dict[Anchor, str]:
    """Read-only Tier-1 anchor lookup supporting ``Ledger``, ``LedgerIndex``, or a ledger ``Path``."""
    unique = list(dict.fromkeys(anchors))
    if not unique:
        return {}
    if isinstance(ledger, LedgerIndex):
        return ledger.lookup(unique)
    if isinstance(ledger, Ledger):
        return {a: ledger.by_anchor[a] for a in unique if a in ledger.by_anchor}
    if isinstance(ledger, Path):
        return lookup_ledger_anchors(unique, path=ledger)
    raise TypeError(f"Unsupported ledger type {type(ledger).__name__}; expected Ledger, LedgerIndex, or Path")


def _media_type_for_path(path: Path) -> str:
    return {
        ".parquet": "application/vnd.apache.parquet",
        ".jsonl": "application/jsonl",
        ".json": "application/json",
        ".csv": "text/csv",
        ".tsv": "text/tab-separated-values",
        ".md": "text/markdown",
        ".txt": "text/plain",
        ".xml": "application/xml",
    }.get(path.suffix.lower(), "application/octet-stream")


def _with_tag_columns(
    table: pa.Table,
    *,
    connector_name: str,
    connector_version: str,
    export_tier: str,
) -> pa.Table:
    n = table.num_rows
    return (
        table
        .append_column("_connector_name", pa.repeat(connector_name, n))
        .append_column("_connector_version", pa.repeat(connector_version, n))
        .append_column("_export_tier", pa.repeat(export_tier, n))
    )


def _concat_tagged_tables(tables: Sequence[pa.Table], base_schema: pa.Schema) -> pa.Table:
    tagged_schema = pa.schema([
        *list(base_schema),
        pa.field("_connector_name", pa.string(), nullable=False),
        pa.field("_connector_version", pa.string(), nullable=False),
        pa.field("_export_tier", pa.string(), nullable=False),
    ])
    if not tables:
        return tagged_schema.empty_table()
    return pa.concat_tables([t.cast(tagged_schema) for t in tables], promote_options="none")


# ---------------------------------------------------------------------------
# Stage 2: Vectorized DuckDB Contract & Statutory Wall Layer 1/2 Checks
# ---------------------------------------------------------------------------


def _build_grammar_violation_sql(system_col: str, id_col: str, *, include_mentions: bool) -> str:
    whens: list[str] = []
    for sys_name in sorted(SYSTEM_DEFINITIONS):
        pat = system_pattern(sys_name)
        if pat:
            whens.append(
                f"WHEN {_sql_quote(sys_name)} THEN NOT regexp_full_match(COALESCE({id_col}, ''), {_sql_quote(pat)})"
            )
    if include_mentions:
        for sys_name in sorted(MENTION_SYSTEMS):
            whens.append(
                f"WHEN {_sql_quote(sys_name)} THEN NOT regexp_full_match(COALESCE({id_col}, ''), {_sql_quote(MENTION_IDENTIFIER_PATTERN)})"
            )
    return f"CASE {system_col} {' '.join(whens)} ELSE FALSE END" if whens else "FALSE"


def _validate_connector_output_duckdb(
    connector: ConnectorSpec,
    output: ConnectorOutput,
    *,
    allowed_source_shas: frozenset[str],
    allow_tier2_mint: bool,
) -> None:
    """Run fail-closed Arrow schema, vocabulary, grammar, and Layer 1/2 statutory wall checks in DuckDB."""
    cname = connector.name
    for attr_name, expected_schema in CONNECTOR_SCHEMAS.items():
        validate_arrow_table_schema(
            getattr(output, attr_name),
            expected_schema,
            label=f"{cname}.{attr_name}",
        )

    con = duckdb.connect(":memory:", config={"threads": 3})
    try:
        con.execute("SET memory_limit = '2GB'")
        con.execute("SET preserve_insertion_order = false")
        con.execute("SET TimeZone = 'UTC'")
        con.register("c_obs", output.entity_obs)
        con.register("c_id", output.id_claim)
        con.register("c_rel", output.rel_claim)
        con.register("c_lbl", output.label_claim)
        con.register("c_jq", output.judgement_or_queue)
        con.register(
            "allowed_shas",
            pa.table({"sha256": pa.array(sorted(allowed_source_shas), type=pa.string())}),
        )
        con.register(
            "sys_kinds",
            pa.table({
                "system": pa.array(list(SYSTEM_KINDS.keys()), type=pa.string()),
                "kind": pa.array(list(SYSTEM_KINDS.values()), type=pa.string()),
                "is_mention": pa.array([s in MENTION_SYSTEMS for s in SYSTEM_KINDS], type=pa.bool_()),
            }),
        )

        def _fail_if(count_sql: str, message: str, *, statutory: bool = False) -> None:
            cnt = int(con.execute(count_sql).fetchone()[0])
            if cnt > 0:
                exc_cls = StatutoryWallViolationError if statutory else ConnectorEngineError
                raise exc_cls(f"Connector {cname!r}: {message} ({cnt} row(s))")

        # --- Statutory Wall Layer 1/2 checks across ALL tables ---
        # Scope ONLY the bare numeric '%8872%' pattern to pre-fragment/pre-query path components;
        # check ALL named contribution & disclosure table patterns across path segments AND ?query.
        # Group identical pre-fragment locators once before regex/LIKE evaluation (100% exact count,
        # 80x+ faster on multi-million-row connectors like pudl_ex21 and state_charters).
        named_contrib_patterns = tuple(p for p in CONTRIBUTION_TABLE_PATTERNS if p != "%8872%")
        for tbl_name, loc_col in (
            ("c_obs", "evidence_locator"),
            ("c_id", "evidence_locator"),
            ("c_rel", "evidence_locator"),
            ("c_jq", "locator"),
        ):
            pre_key = (
                f"CASE WHEN strpos(COALESCE({loc_col}, ''), '://') > 0 "
                f"THEN COALESCE({loc_col}, '') "
                f"ELSE split_part(COALESCE({loc_col}, ''), '#', 1) END"
            )
            con.execute(
                f"CREATE OR REPLACE TEMP TABLE __loc_parsed AS "
                f"WITH __grp AS MATERIALIZED ("
                f"  SELECT {pre_key} AS __raw_loc, COUNT(*) AS __cnt FROM {tbl_name} GROUP BY 1"
                f"), __lwq AS MATERIALIZED ("
                f"  SELECT {_statutory_locator_with_query_sql('__raw_loc')} AS __loc_wq, __cnt FROM __grp"
                f") "
                f"SELECT __loc_wq, "
                f"       regexp_replace(__loc_wq, '(?s)\\?.*$', '') AS __loc_path, "
                f"       regexp_replace(regexp_replace(__loc_wq, '(?s)\\?.*$', ''), '^.*/', '') AS __loc_strip, "
                f"       __cnt "
                f"FROM __lwq"
            )
            _fail_if(
                f"SELECT COALESCE(SUM(__cnt), 0) FROM __loc_parsed "
                f"WHERE {_like_any_path_segments('__loc_path', CONTRIBUTION_TABLE_PATTERNS)} "
                f"   OR {_like_any_path_segments('__loc_wq', named_contrib_patterns, include_query_seps=True)} "
                f"   OR {_like_any('__loc_strip', CONTRIBUTION_TABLE_PATTERNS)}",
                f"52 U.S.C. 30111(a)(4) statutory wall violation: contribution table in {tbl_name}.{loc_col}",
                statutory=True,
            )
            _fail_if(
                f"SELECT COALESCE(SUM(__cnt), 0) FROM __loc_parsed "
                f"WHERE {_like_any_path_segments('__loc_path', DISCLOSURE_TABLE_PATTERNS)} "
                f"   OR {_like_any_path_segments('__loc_wq', DISCLOSURE_TABLE_PATTERNS, include_query_seps=True)} "
                f"   OR {_like_any('__loc_strip', DISCLOSURE_TABLE_PATTERNS)}",
                f"5 U.S.C. 13107 statutory wall violation: financial disclosure table in {tbl_name}.{loc_col}",
                statutory=True,
            )

        # Relationship statutory checks (contribution/disclosure predicates, asserters, FEC+person_mention).
        _fail_if(
            f"SELECT COUNT(*) FROM c_rel WHERE {_like_any('relationship_type', _FORBIDDEN_PREDICATE_PATTERNS)}",
            "statutory wall violation: forbidden relationship_type predicate",
            statutory=True,
        )
        _fail_if(
            f"SELECT COUNT(*) FROM c_rel WHERE {_like_any('asserted_by', _FORBIDDEN_ASSERTER_PATTERNS)}",
            "statutory wall violation: forbidden asserted_by source",
            statutory=True,
        )
        _fail_if(
            "SELECT COUNT(*) FROM c_rel "
            "WHERE lower(asserted_by) LIKE 'fec:%' "
            "AND (subject_system = 'person_mention' OR object_system = 'person_mention')",
            "52 U.S.C. 30111(a)(4) statutory wall violation: FEC edge with person_mention endpoint",
            statutory=True,
        )

        # EIN never merge key / never primary anchor.
        non_merge_in = _sql_in(NON_MERGE_KEY_SYSTEMS)
        _fail_if(
            f"SELECT COUNT(*) FROM c_obs WHERE anchor_system IN ({non_merge_in})",
            f"EIN/non-merge-key system cannot be an entity_obs anchor_system ({NON_MERGE_KEY_SYSTEMS})",
            statutory=True,
        )
        _fail_if(
            f"SELECT COUNT(*) FROM c_id WHERE anchor_system IN ({non_merge_in}) "
            f"OR (source_system IN ({non_merge_in}) AND is_primary)",
            "EIN/non-merge-key system cannot be an id_claim anchor_system or primary identifier",
            statutory=True,
        )
        _fail_if(
            f"SELECT COUNT(*) FROM c_lbl WHERE anchor_system IN ({non_merge_in})",
            "EIN/non-merge-key system cannot be a label_claim anchor_system",
            statutory=True,
        )
        _fail_if(
            f"SELECT COUNT(*) FROM c_jq "
            f"WHERE record_kind = 'judgement' AND verdict_or_proposed = 'positive' AND retracted_at IS NULL "
            f"AND (left_source_system IN ({non_merge_in}) OR right_source_system IN ({non_merge_in}))",
            "EIN/non-merge-key system forbidden in positive merge judgements",
            statutory=True,
        )

        # Daniel Anderl Judicial Security & Privacy Act checks on judicial entities/labels/edges.
        jud_roles_in = _sql_in(_JUDICIAL_ROLES)
        jud_sys_in = _sql_in(_JUDICIAL_SYSTEMS)
        _fail_if(
            f"SELECT COUNT(*) FROM c_obs "
            f"WHERE (role_or_kind IN ({jud_roles_in}) OR anchor_system IN ({jud_sys_in})) "
            f"AND (regexp_matches(canonical_name, {_sql_quote(_JUDICIAL_PII_PATTERN)}) "
            f"     OR regexp_matches(evidence_locator, {_sql_quote(_JUDICIAL_PII_PATTERN)}))",
            "Daniel Anderl Judicial Security Act violation: personal/residential PII marker on judicial entity_obs",
            statutory=True,
        )
        _fail_if(
            f"SELECT COUNT(*) FROM c_lbl "
            f"WHERE anchor_system IN ({jud_sys_in}) "
            f"AND regexp_matches(label, {_sql_quote(_JUDICIAL_PII_PATTERN)})",
            "Daniel Anderl Judicial Security Act violation: personal/residential PII marker on judicial label_claim",
            statutory=True,
        )

        # --- entity_obs contract checks ---
        if output.entity_obs.num_rows > 0:
            _fail_if(
                "SELECT COUNT(*) FROM c_obs WHERE TRIM(obs_key) = '' OR TRIM(canonical_name) = '' "
                "OR TRIM(normalized_name) = '' OR TRIM(role_or_kind) = '' OR TRIM(evidence_locator) = ''",
                "entity_obs has blank obs_key, canonical_name, normalized_name, role_or_kind, or evidence_locator",
            )
            _fail_if(
                "SELECT COUNT(*) FROM (SELECT obs_key FROM c_obs GROUP BY obs_key HAVING COUNT(*) > 1)",
                "entity_obs contains duplicate obs_key values",
            )
            _fail_if(
                f"SELECT COUNT(*) FROM c_obs WHERE entity_kind NOT IN ({_sql_in(ENTITY_KINDS)}) "
                f"OR status NOT IN ({_sql_in(CURRENT_STATUSES)}) "
                f"OR audience NOT IN ({_sql_in(AUDIENCES)}) "
                f"OR mint_tier NOT IN ({_sql_in(tuple(sorted(ENTITY_OBS_MINT_TIERS)))})",
                "entity_obs contains invalid entity_kind, non-current status, audience, or mint_tier",
            )
            if connector.mint_tier == "tier1_minted":
                _fail_if(
                    "SELECT COUNT(*) FROM c_obs WHERE mint_tier <> 'tier1_minted'",
                    "connector declared mint_tier='tier1_minted' but emitted non-tier1 entity_obs",
                )
            elif connector.mint_tier == "tier2_ref":
                _fail_if(
                    "SELECT COUNT(*) FROM c_obs WHERE mint_tier <> 'tier2_ref'",
                    "connector declared mint_tier='tier2_ref' but emitted non-tier2 entity_obs",
                )
            if not allow_tier2_mint:
                _fail_if(
                    "SELECT COUNT(*) FROM c_obs WHERE mint_tier = 'tier2_ref'",
                    "tier2_ref entity_obs refused because EngineOptions.allow_tier2_mint=False",
                )
            _fail_if(
                f"SELECT COUNT(*) FROM c_obs WHERE entity_kind = 'person' "
                f"AND role_or_kind NOT IN ({_sql_in(PERSON_PRIMARY_ROLES)})",
                "entity_obs person row has unregistered primary_role",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_obs AS o "
                "LEFT JOIN sys_kinds AS sk ON sk.system = o.anchor_system AND NOT sk.is_mention "
                "WHERE sk.system IS NULL OR sk.kind <> o.entity_kind",
                "entity_obs anchor_system unregistered, mention-only, or mismatched with entity_kind",
            )
            _fail_if(
                f"SELECT COUNT(*) FROM c_obs WHERE {_build_grammar_violation_sql('anchor_system', 'anchor_identifier', include_mentions=False)}",
                "entity_obs anchor_identifier violates RefSpec/local system grammar",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_obs "
                "WHERE (parent_anchor_system IS NULL) <> (parent_anchor_identifier IS NULL) "
                "OR (parent_anchor_system IS NOT NULL AND entity_kind <> 'organization')",
                "entity_obs parent_anchor columns must both be set/null and only on organizations",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_obs AS o "
                "LEFT JOIN sys_kinds AS sk ON sk.system = o.parent_anchor_system AND NOT sk.is_mention "
                "WHERE o.parent_anchor_system IS NOT NULL AND (sk.system IS NULL OR sk.kind <> 'organization')",
                "entity_obs parent_anchor_system unregistered or non-organization",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_obs WHERE source_sha256 NOT IN (SELECT sha256 FROM allowed_shas)",
                "entity_obs references unpinned source_sha256",
            )

        # --- id_claim contract checks ---
        if output.id_claim.num_rows > 0:
            _fail_if(
                f"SELECT COUNT(*) FROM c_id WHERE entity_kind NOT IN ({_sql_in(ENTITY_KINDS)}) "
                f"OR audience NOT IN ({_sql_in(AUDIENCES)}) "
                f"OR evidence_grade NOT IN ({_sql_in(EVIDENCE_GRADES)})",
                "id_claim contains invalid entity_kind, audience, or evidence_grade",
            )
            _fail_if(
                f"SELECT COUNT(*) FROM c_id WHERE NOT regexp_full_match(method_version, {_sql_quote(METHOD_VERSION_PATTERN)})",
                "id_claim method_version violates METHOD_VERSION_PATTERN",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_id WHERE TRIM(evidence_locator) = '' "
                "OR strpos(evidence_locator, chr(30)) > 0 OR strpos(evidence_locator, chr(31)) > 0",
                "id_claim evidence_locator is blank or contains forbidden control separators",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_id WHERE valid_from IS NOT NULL AND valid_through IS NOT NULL AND valid_from > valid_through",
                "id_claim has valid_from > valid_through",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_id AS c "
                "LEFT JOIN sys_kinds AS sa ON sa.system = c.anchor_system AND NOT sa.is_mention "
                "LEFT JOIN sys_kinds AS ss ON ss.system = c.source_system AND NOT ss.is_mention "
                "WHERE sa.system IS NULL OR sa.kind <> c.entity_kind "
                "OR ss.system IS NULL OR ss.kind <> c.entity_kind",
                "id_claim anchor_system or source_system unregistered, mention-only, or mismatched with entity_kind",
            )
            _fail_if(
                f"SELECT COUNT(*) FROM c_id WHERE {_build_grammar_violation_sql('anchor_system', 'anchor_identifier', include_mentions=False)} "
                f"OR {_build_grammar_violation_sql('source_system', 'source_identifier', include_mentions=False)}",
                "id_claim identifier violates RefSpec/local system grammar",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_id WHERE source_sha256 NOT IN (SELECT sha256 FROM allowed_shas)",
                "id_claim references unpinned source_sha256",
            )

        # --- rel_claim contract checks ---
        if output.rel_claim.num_rows > 0:
            declared_rels = connector.relationship_types
            declared_asserters = connector.asserters
            if not declared_rels:
                raise ConnectorEngineError(
                    f"Connector {cname!r} emitted rel_claim rows without declaring relationship_types"
                )
            if not declared_asserters:
                raise ConnectorEngineError(
                    f"Connector {cname!r} emitted rel_claim rows without declaring asserters"
                )
            _fail_if(
                f"SELECT COUNT(*) FROM c_rel WHERE relationship_type NOT IN ({_sql_in(declared_rels)})",
                "rel_claim emitted undeclared relationship_type",
            )
            _fail_if(
                f"SELECT COUNT(*) FROM c_rel WHERE asserted_by NOT IN ({_sql_in(declared_asserters)})",
                "rel_claim emitted undeclared asserted_by",
            )
            _fail_if(
                f"SELECT COUNT(*) FROM c_rel WHERE validity_basis NOT IN ({_sql_in(VALIDITY_BASES)}) "
                f"OR assertion_basis NOT IN ({_sql_in(ASSERTION_BASES)}) "
                f"OR audience NOT IN ({_sql_in(AUDIENCES)}) "
                f"OR subject_kind NOT IN ({_sql_in(ENTITY_KINDS)}) "
                f"OR object_kind NOT IN ({_sql_in(ENTITY_KINDS)})",
                "rel_claim contains invalid vocabulary value",
            )
            _fail_if(
                f"SELECT COUNT(*) FROM c_rel WHERE NOT regexp_full_match(method_version, {_sql_quote(METHOD_VERSION_PATTERN)})",
                "rel_claim method_version violates METHOD_VERSION_PATTERN",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_rel "
                "WHERE (valid_through IS NOT NULL AND valid_from > valid_through) "
                "OR (first_observed_on IS NOT NULL AND last_observed_on IS NOT NULL AND first_observed_on > last_observed_on) "
                "OR observation_count < 1",
                "rel_claim has invalid date order or observation_count < 1",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_rel WHERE subject_system = object_system AND subject_identifier = object_identifier",
                "rel_claim contains endpoint self-loop",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_rel AS r "
                "LEFT JOIN sys_kinds AS s ON s.system = r.subject_system AND s.kind = r.subject_kind "
                "LEFT JOIN sys_kinds AS o ON o.system = r.object_system AND o.kind = r.object_kind "
                "WHERE s.system IS NULL OR o.system IS NULL",
                "rel_claim endpoint system unregistered or mismatched with subject_kind/object_kind",
            )
            # Signature check (enforces Daniel Anderl official-judicial-only relationship wall too).
            sig_rows = [
                (rtype, subj, obj)
                for rtype, (subjs, objs) in RELATIONSHIP_TYPES.items()
                for subj in subjs
                for obj in objs
            ]
            con.register(
                "rel_sigs",
                pa.table({
                    "relationship_type": pa.array([r[0] for r in sig_rows], type=pa.string()),
                    "subject_system": pa.array([r[1] for r in sig_rows], type=pa.string()),
                    "object_system": pa.array([r[2] for r in sig_rows], type=pa.string()),
                }),
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_rel AS r "
                "LEFT JOIN rel_sigs AS s ON s.relationship_type = r.relationship_type "
                "  AND s.subject_system = r.subject_system AND s.object_system = r.object_system "
                "WHERE s.relationship_type IS NULL",
                "rel_claim violates guards.RELATIONSHIP_TYPES signature (or judicial Daniel Anderl signature wall)",
                statutory=True,
            )
            _fail_if(
                f"SELECT COUNT(*) FROM c_rel WHERE {_build_grammar_violation_sql('subject_system', 'subject_identifier', include_mentions=True)} "
                f"OR {_build_grammar_violation_sql('object_system', 'object_identifier', include_mentions=True)}",
                "rel_claim endpoint identifier violates RefSpec/local/mention grammar",
            )
            mentions_in = _sql_in(tuple(sorted(MENTION_SYSTEMS)))
            _fail_if(
                f"SELECT COUNT(*) FROM c_rel "
                f"WHERE (subject_system IN ({mentions_in}) AND NULLIF(TRIM(COALESCE(subject_mention_text, '')), '') IS NULL) "
                f"   OR (subject_system NOT IN ({mentions_in}) AND subject_mention_text IS NOT NULL) "
                f"   OR (object_system IN ({mentions_in}) AND NULLIF(TRIM(COALESCE(object_mention_text, '')), '') IS NULL) "
                f"   OR (object_system NOT IN ({mentions_in}) AND object_mention_text IS NOT NULL)",
                "rel_claim mention_text must be non-blank iff the endpoint uses a mention system",
            )
            # Evidence locator grammar matching guards:guard:relationship-evidence.
            asserter_tables_case = " ".join(
                f"WHEN {_sql_quote(a)} THEN {_sql_quote(tbl)}"
                for a, tbl in sorted(RELATIONSHIP_ASSERTERS.items())
                if tbl is not None
            )
            ns_case = " ".join(
                f"WHEN {_sql_quote(a)} THEN {_sql_quote(ns)}"
                for a, ns in sorted(LOCATOR_NAMESPACES.items())
            )
            loc_tbl = _locator_table_sql("evidence_locator")
            ns_expr = f"CASE asserted_by {ns_case} ELSE {_sql_quote(DEFAULT_LOCATOR_NAMESPACE)} END"
            _fail_if(
                f"SELECT COUNT(*) FROM c_rel "
                f"WHERE TRIM(evidence_locator) = '' "
                f"   OR strpos(evidence_locator, chr(30)) > 0 OR strpos(evidence_locator, chr(31)) > 0 "
                f"   OR (asserted_by = 'seed:constructed' AND NOT regexp_matches(evidence_locator, {_sql_quote(SEED_LOCATOR_PATTERN)})) "
                f"   OR (asserted_by <> 'seed:constructed' AND ("
                f"        NOT regexp_matches(evidence_locator, '^[^:#]+:[a-z0-9_]+@sha256:[0-9a-f]{{64}}#.+$') "
                f"        OR split_part(evidence_locator, ':', 1) <> ({ns_expr}) "
                f"        OR {loc_tbl} <> CASE asserted_by {asserter_tables_case} END))",
                "rel_claim evidence_locator violates asserter publisher namespace/table contract",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_rel WHERE source_sha256 NOT IN (SELECT sha256 FROM allowed_shas)",
                "rel_claim references unpinned source_sha256",
            )

        # --- label_claim contract checks ---
        if output.label_claim.num_rows > 0:
            _fail_if(
                f"SELECT COUNT(*) FROM c_lbl WHERE entity_kind NOT IN ({_sql_in(ENTITY_KINDS)}) "
                f"OR label_kind NOT IN ({_sql_in(LABEL_KINDS)}) "
                f"OR TRIM(label) = '' OR tenure < 0 "
                f"OR (valid_from IS NOT NULL AND valid_through IS NOT NULL AND valid_from > valid_through)",
                "label_claim has invalid entity_kind, label_kind, blank label, negative tenure, or inverted dates",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_lbl AS l "
                "LEFT JOIN sys_kinds AS sk ON sk.system = l.anchor_system AND NOT sk.is_mention "
                "WHERE sk.system IS NULL OR sk.kind <> l.entity_kind",
                "label_claim anchor_system unregistered, mention-only, or mismatched with entity_kind",
            )
            _fail_if(
                f"SELECT COUNT(*) FROM c_lbl WHERE {_build_grammar_violation_sql('anchor_system', 'anchor_identifier', include_mentions=False)}",
                "label_claim anchor_identifier violates RefSpec/local grammar",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_lbl WHERE source_sha256 NOT IN (SELECT sha256 FROM allowed_shas)",
                "label_claim references unpinned source_sha256",
            )

        # --- judgement_or_queue contract checks ---
        if output.judgement_or_queue.num_rows > 0:
            _fail_if(
                f"SELECT COUNT(*) FROM c_jq WHERE record_kind NOT IN ('judgement', 'review_queue') "
                f"OR entity_kind NOT IN ({_sql_in(ENTITY_KINDS)}) "
                f"OR audience NOT IN ({_sql_in(AUDIENCES)}) "
                f"OR TRIM(actor) = '' OR TRIM(locator) = '' "
                f"OR (retracted_at IS NOT NULL AND created_at > retracted_at)",
                "judgement_or_queue has invalid record_kind, entity_kind, audience, blank actor/locator, or inverted timestamps",
            )
            _fail_if(
                f"SELECT COUNT(*) FROM c_jq WHERE NOT regexp_full_match(method_version, {_sql_quote(METHOD_VERSION_PATTERN)})",
                "judgement_or_queue method_version violates METHOD_VERSION_PATTERN",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_jq WHERE source_sha256 NOT IN (SELECT sha256 FROM allowed_shas)",
                "judgement_or_queue references unpinned source_sha256",
            )
            # Judgement-specific checks.
            _fail_if(
                f"SELECT COUNT(*) FROM c_jq WHERE record_kind = 'judgement' AND ("
                f"  right_source_system IS NULL OR right_source_identifier IS NULL "
                f"  OR verdict_or_proposed NOT IN ({_sql_in(JUDGEMENTS)}) "
                f"  OR evidence_grade IS NULL OR evidence_grade NOT IN ({_sql_in(EVIDENCE_GRADES)}) "
                f"  OR (left_source_system = right_source_system AND left_source_identifier = right_source_identifier))",
                "judgement row missing right side, invalid verdict/evidence_grade, or self-pair",
            )
            _fail_if(
                "SELECT COUNT(*) FROM c_jq AS j "
                "LEFT JOIN sys_kinds AS sl ON sl.system = j.left_source_system AND sl.kind = j.entity_kind "
                "LEFT JOIN sys_kinds AS sr ON sr.system = j.right_source_system AND sr.kind = j.entity_kind "
                "WHERE j.record_kind = 'judgement' AND (sl.system IS NULL OR sr.system IS NULL)",
                "judgement side system unregistered or mismatched with entity_kind",
            )
            _fail_if(
                f"SELECT COUNT(*) FROM c_jq WHERE record_kind = 'judgement' AND ("
                f"  {_build_grammar_violation_sql('left_source_system', 'left_source_identifier', include_mentions=True)} "
                f"  OR {_build_grammar_violation_sql('right_source_system', 'right_source_identifier', include_mentions=True)})",
                "judgement identifier violates RefSpec/local/mention grammar",
            )
            # Review-queue-specific checks (P2-2: validate verdict_or_proposed non-blank + rulings.RULINGS parity).
            con.register(
                "valid_rulings",
                pa.table({
                    "ruling": pa.array(list(RULINGS.keys()), type=pa.string()),
                    "expected_disposition": pa.array([r.disposition for r in RULINGS.values()], type=pa.string()),
                }),
            )
            _fail_if(
                f"SELECT COUNT(*) FROM c_jq AS q "
                f"LEFT JOIN valid_rulings AS vr ON vr.ruling = q.ruling "
                f"WHERE q.record_kind = 'review_queue' AND ("
                f"  NULLIF(TRIM(COALESCE(q.verdict_or_proposed, '')), '') IS NULL "
                f"  OR NULLIF(TRIM(COALESCE(q.category, '')), '') IS NULL "
                f"  OR NULLIF(TRIM(COALESCE(q.reason, '')), '') IS NULL "
                f"  OR q.disposition NOT IN ('held', 'closed') "
                f"  OR NULLIF(TRIM(COALESCE(q.ruling, '')), '') IS NULL "
                f"  OR vr.ruling IS NULL "
                f"  OR vr.expected_disposition <> q.disposition "
                f"  OR (q.evidence_grade IS NOT NULL AND q.evidence_grade NOT IN ({_sql_in(EVIDENCE_GRADES)})) "
                f"  OR ((q.right_source_system IS NULL) <> (q.right_source_identifier IS NULL)))",
                "review_queue row missing required fields, unregistered ruling, or ruling/disposition mismatch",
            )
    finally:
        con.close()


# ---------------------------------------------------------------------------
# Zero-Connector Fast Path
# ---------------------------------------------------------------------------


def _active_base_matches_sql(as_of_sql: str) -> str:
    """Return the active ``base_matches`` SELECT query matching ``guard:match-agrees-with-index`` at ``as_of_sql``."""
    match_sys_sql = (
        "CASE bm.source_system "
        + " ".join(
            f"WHEN {_sql_quote(reg)} THEN {_sql_quote(sys_k)}"
            for reg, sys_k in MATCH_IDENTIFIER_SYSTEMS.items()
        )
        + " ELSE bm.source_system END"
    )
    return f"""
        SELECT bm.match_id, bm.entity_id, bm.entity_kind, bm.source_system, bm.source_key,
               bm.match_method, bm.confidence, bm.override_id, bm.judgement_id,
               bm.evidence_grade, bm.method_version
        FROM base_matches AS bm
        WHERE EXISTS (
            SELECT 1
            FROM base_identifiers AS bi
            LEFT JOIN base_redirects AS br
              ON br.superseded_id = COALESCE(bi.person_id, bi.org_id)
            WHERE bi.entity_kind = bm.entity_kind
              AND bi.source_system = {match_sys_sql}
              AND bi.source_identifier = bm.source_key
              AND COALESCE(br.current_id, COALESCE(bi.person_id, bi.org_id)) = bm.entity_id
              AND (bi.valid_from IS NULL OR bi.valid_from <= {as_of_sql})
              AND (bi.valid_through IS NULL OR bi.valid_through >= {as_of_sql})
        )
    """


def _run_zero_connectors(
    base: VerifiedBaseSnapshot,
    *,
    output_dir: Path,
    as_of: date | None = None,
) -> EngineBuildResult:
    """Copy frozen base snapshot L0/L1/L2/L3 + prior/* + l1_holder_index byte-for-byte.

    When ``as_of`` differs from ``base.manifest.as_of``, retires expired or re-issued
    ``linked/entity-matches`` rows using the same ``guard:match-agrees-with-index`` predicate
    as Stage 4D while preserving all other tables verbatim.
    """
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    stage_dir = output_dir.parent / f".{output_dir.name}.{uuid4().hex[:10]}.tmp"
    stage_dir.mkdir(parents=True)
    as_of_changed = as_of is not None and as_of.isoformat() != base.manifest.as_of[:10]
    try:
        for alias, src_path in sorted(base.tables.items()):
            if alias == "linked/entity-matches" and as_of_changed:
                continue
            _copy_file_verbatim(src_path, stage_dir / "tables" / f"{alias}.parquet")
        if as_of_changed and "linked/entity-matches" in base.tables:
            assert as_of is not None
            as_of_sql = f"DATE {_sql_quote(as_of.isoformat())}"
            con = duckdb.connect(":memory:")
            try:
                _register_parquet(con, "base_matches", base.tables["linked/entity-matches"])
                _register_parquet(con, "base_identifiers", base.tables["linked/entity-identifiers"])
                _register_parquet(con, "base_redirects", base.tables["linked/entity-redirects"])
                _write_query_aligned_parquet(
                    con,
                    _active_base_matches_sql(as_of_sql),
                    pq.read_schema(base.tables["linked/entity-matches"]),
                    stage_dir / "tables/linked/entity-matches.parquet",
                )
            finally:
                con.close()
        _copy_file_verbatim(base.prior_judgements, stage_dir / "prior/entity-judgements.parquet")
        _copy_file_verbatim(base.prior_review_queue, stage_dir / "prior/review-queue.parquet")
        _copy_file_verbatim(base.l1_holder_index, stage_dir / "provenance/l1_holder_index.parquet")
        _copy_file_verbatim(base.seed_manifest, stage_dir / "provenance/seed-manifest.json")
        _commit_stage_dir(stage_dir, output_dir)
    except BaseException:
        shutil.rmtree(stage_dir, ignore_errors=True)
        raise

    return EngineBuildResult(
        tables_dir=output_dir / "tables",
        source_specs=tuple(dict(spec) for spec in base.manifest.source_specs),
        connector_summaries=(),
        l1_holder_index_path=output_dir / "provenance/l1_holder_index.parquet",
    )


def _commit_stage_dir(stage_dir: Path, output_dir: Path) -> None:
    if output_dir.exists():
        if output_dir.is_symlink() or not output_dir.is_dir():
            raise ConnectorEngineError(f"Output path exists and is not a directory: {output_dir}")
        if any(output_dir.iterdir()):
            raise FileExistsError(f"Output directory already exists and is non-empty: {output_dir}")
        output_dir.rmdir()
    os.replace(stage_dir, output_dir)


# ---------------------------------------------------------------------------
# Main Engine Entrypoint
# ---------------------------------------------------------------------------


def _resolve_connector_input_pins(
    connector_name: str,
    *,
    global_pins: Mapping[str, ConnectorInputPin],
    per_connector_pins: Mapping[str, Mapping[str, ConnectorInputPin]],
) -> dict[str, ConnectorInputPin]:
    """Resolve input pins for one connector.

    Per-connector scoped pins isolate strict allowlist connectors (such as ``fec_deep``) from
    unrelated global pins; connectors without a scoped entry inherit ``global_pins``.
    """
    selected = per_connector_pins.get(connector_name, global_pins)
    resolved: dict[str, ConnectorInputPin] = {}
    for key, pin in selected.items():
        if not isinstance(key, str) or not key.strip():
            raise ConnectorEngineError(f"Connector {connector_name!r}: invalid input_pins key {key!r}")
        if not isinstance(pin, ConnectorInputPin):
            raise ConnectorEngineError(
                f"Connector {connector_name!r}: input_pins[{key!r}] must be ConnectorInputPin, "
                f"got {type(pin).__name__}"
            )
        resolved[key] = pin
    return resolved


# Two-phase cross-connector orchestration ordering (J0-1):
# Phase 0 (1A): authoritative spine/ID-minters (sec_edgar_spine, gleif_rr, cms-owners,
#               sec-capital-markets, irs990-schedule-r, openstates, usac_erate, epa_tri, Wave 2...)
# Phase 1 (1B): downstream cross-linkers consuming Phase-1A CIKs, GLEIF RA IDs & spine orgs
#               (pudl_ex21, state_charters, odf_state_charters_enclave, and all 8 Wave C connectors)
# Phase 2:      post-Wave-3/4A/Wave-C full-catalog reconciliation & ER cascade
#               (cross-connector-reconcile, er-cascade)
_PHASE1B_CONNECTOR_NAMES: frozenset[str] = frozenset(
    {
        "sec-capital-markets",
        "pudl_ex21",
        "state_charters",
        "odf_state_charters_enclave",
        "legiscan_state_bills",
        "irs990_grants",
        "lobbying_targets",
        "rulemaking_comments",
        "cms_open_payments",
        "fec_institutional",
        "courtlistener_institutional",
        "civic_oversight_and_vendors",
        "state_lobbying_and_travel",
        # seed-v73 Wave 3B + Wave 3C downstream cross-linkers (consume Phase-0 spine & Tier-0 bridges)
        "faa_aircraft",
        "fcc_broadcast_323",
        "nrc_reactors",
        "gsa_faca",
        "dol_olms_persuaders",
        "ferc_561_fed_boards",
        "canada_lobbying",
        "enforcement_tracker",
        "state_lobbying_40",
        "regional_state_charters",
        "cc_by_nc_sources",
    }
)
_PHASE1C_CONNECTOR_NAMES: frozenset[str] = frozenset({"legiscan_state_bills"})
_PHASE2_CONNECTOR_NAMES: frozenset[str] = frozenset(
    {"cross-connector-reconcile", "er-cascade"}
)


def connector_phase(connector: ConnectorSpec | str) -> int:
    """Return execution phase ``0`` (1A spine/ID-minter), ``1`` (1B cross-linkers), or ``2`` (reconcile/ER).

    Non-ID-minting judgement/reconciliation connectors (``identifier_systems == ()``) execute in
    Phase 2 alongside ``er-cascade`` so concurrent ``open_held_keys`` quarantine stays intact
    while Phase 1A spine/ID-minters always materialize ahead of Phase 1B & Phase 2.
    """
    name = connector if isinstance(connector, str) else connector.name
    if name in _PHASE2_CONNECTOR_NAMES:
        return 2
    if name in _PHASE1B_CONNECTOR_NAMES:
        return 1
    if not isinstance(connector, str) and not connector.identifier_systems:
        return 2
    return 0


def _propagate_shared_per_connector_pins(
    per_connector_pins: Mapping[str, Mapping[str, ConnectorInputPin]],
) -> dict[str, dict[str, ConnectorInputPin]]:
    """Propagate shared live GLEIF pins from ``gleif_rr`` to ``sec-capital-markets`` and ``banks-fdic-lei-sam``."""
    out: dict[str, dict[str, ConnectorInputPin]] = {
        k: dict(v) for k, v in per_connector_pins.items()
    }
    gleif_pins = out.get("gleif_rr")
    if gleif_pins:
        for target_conn, shared_keys in (
            ("sec-capital-markets", ("gleif_lei2", "gleif_rr")),
            ("banks-fdic-lei-sam", ("gleif_lei2",)),
        ):
            for key in shared_keys:
                if key in gleif_pins and key not in out.get(target_conn, {}):
                    out.setdefault(target_conn, {})[key] = gleif_pins[key]
    return out


def _make_intermediate_base_snapshot(
    original_base: VerifiedBaseSnapshot,
    phase_dir: Path,
    phase_res: EngineBuildResult,
) -> VerifiedBaseSnapshot:
    """Wrap an intermediate phase output as a ``VerifiedBaseSnapshot`` for the next phase.

    Preserves the ORIGINAL ``prior_judgements``, ``prior_review_queue``, and ``seed_manifest``
    verbatim while exposing the newly materialized ``tables/``, ``l1_holder_index.parquet``,
    and accumulated ``source_specs``!
    """
    next_tables = MappingProxyType(
        {
            alias: phase_res.tables_dir / f"{alias}.parquet"
            for alias in sorted(original_base.tables)
        }
    )
    next_manifest = replace(
        original_base.manifest,
        source_specs=tuple(dict(s) for s in phase_res.source_specs),
    )
    return VerifiedBaseSnapshot(
        snapshot_dir=phase_dir,
        manifest=next_manifest,
        catalog_dir=original_base.catalog_dir,
        tables=next_tables,
        prior_judgements=original_base.prior_judgements,
        prior_review_queue=original_base.prior_review_queue,
        l1_holder_index=phase_res.l1_holder_index_path,
        seed_manifest=original_base.seed_manifest,
    )


def _merge_input_pins(
    options: EngineOptions,
    input_pins: Mapping[str, ConnectorInputPin] | None,
    connector_input_pins: Mapping[str, Mapping[str, ConnectorInputPin]] | None,
) -> tuple[dict[str, ConnectorInputPin], dict[str, dict[str, ConnectorInputPin]]]:
    """Merge global and per-connector pins from ``EngineOptions`` and explicit call arguments."""
    merged_global_pins: dict[str, ConnectorInputPin] = {}
    if options.input_pins:
        merged_global_pins.update(options.input_pins)
    if input_pins is not None:
        if not isinstance(input_pins, Mapping):
            raise ConnectorEngineError(
                f"input_pins must be a Mapping or None, got {type(input_pins).__name__}"
            )
        merged_global_pins.update(input_pins)

    merged_per_connector_pins: dict[str, dict[str, ConnectorInputPin]] = {}
    if options.connector_input_pins:
        for cname, cmap in options.connector_input_pins.items():
            if not isinstance(cmap, Mapping):
                raise ConnectorEngineError(
                    f"options.connector_input_pins[{cname!r}] must be a Mapping, "
                    f"got {type(cmap).__name__}"
                )
            merged_per_connector_pins[cname] = dict(cmap)
    if connector_input_pins is not None:
        if not isinstance(connector_input_pins, Mapping):
            raise ConnectorEngineError(
                "connector_input_pins must be a Mapping or None, "
                f"got {type(connector_input_pins).__name__}"
            )
        for cname, cmap in connector_input_pins.items():
            if not isinstance(cmap, Mapping):
                raise ConnectorEngineError(
                    f"connector_input_pins[{cname!r}] must be a Mapping, "
                    f"got {type(cmap).__name__}"
                )
            merged_per_connector_pins.setdefault(cname, {}).update(cmap)
    merged_per_connector_pins = _propagate_shared_per_connector_pins(
        merged_per_connector_pins
    )
    return merged_global_pins, merged_per_connector_pins


def partition_connector_phases(
    connectors: Sequence[ConnectorSpec],
    *,
    two_phase: bool = True,
) -> list[tuple[tuple[int, int], list[ConnectorSpec]]]:
    """Group connectors into deterministic execution phases ``(0,0), (1,0), (1,1), (2,0)``."""
    if not connectors:
        return []
    if not two_phase:
        return [((0, 0), list(connectors))]
    buckets: dict[tuple[int, int], list[ConnectorSpec]] = {
        (0, 0): [],
        (1, 0): [],
        (1, 1): [],
        (2, 0): [],
    }
    for conn in connectors:
        sub = 1 if conn.name in _PHASE1C_CONNECTOR_NAMES else 0
        buckets[(connector_phase(conn), sub)].append(conn)
    return [(bkey, grp) for bkey, grp in sorted(buckets.items()) if grp]


_SYSTEM_SYMLINK_ROOTS: frozenset[Path] = frozenset({Path("/var"), Path("/tmp"), Path("/etc")})
_CONNECTOR_OUTPUT_ONLY_ATTRS: frozenset[str] = frozenset(
    {"last_result", "last_stats", "last_verified_merge_proposals", "extract_calls"}
)


def _reject_symlinks_on_cache_path(path: Path, *, label: str) -> None:
    """Refuse symlinks on ``path`` or any existing ancestor component (allowing macOS system roots)."""
    if path.is_symlink():
        raise PhaseCacheCorruptionError(
            f"{label}: symbolic link refused: {path}",
            is_symlink_violation=True,
        )
    probe = path
    chain: list[Path] = []
    while True:
        chain.append(probe)
        parent = probe.parent
        if parent == probe:
            break
        probe = parent
    for candidate in reversed(chain):
        if candidate in _SYSTEM_SYMLINK_ROOTS:
            continue
        if candidate.is_symlink():
            raise PhaseCacheCorruptionError(
                f"{label}: symbolic link ancestor refused at {candidate} (in {path})",
                is_symlink_violation=True,
            )


def resolve_ledger_head_sha256(ledger: Ledger | LedgerIndex | Path) -> str:
    """Resolve the verified 64-hex ``head_sha256`` from a ``Ledger``, ``LedgerIndex``, or ledger ``Path``."""
    if isinstance(ledger, (Ledger, LedgerIndex)):
        head_sha = getattr(ledger, "head_sha256", None)
        if not is_hex64(head_sha):
            raise ConnectorEngineError(
                f"Ledger object has missing or malformed head_sha256: {head_sha!r}"
            )
        return str(head_sha)
    if isinstance(ledger, (Path, str)):
        ledger_path = Path(ledger)
        head_file = head_path_for(ledger_path)
        if head_file.is_symlink() or not head_file.is_file():
            raise ConnectorEngineError(
                f"Ledger head pin missing or symlinked for {ledger_path}: {head_file}"
            )
        try:
            doc = json.loads(head_file.read_bytes().decode("utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ConnectorEngineError(
                f"Failed to read ledger head pin {head_file}: {exc}"
            ) from exc
        if not isinstance(doc, Mapping):
            raise ConnectorEngineError(f"Ledger head pin {head_file} must be a JSON object")
        seq = doc.get("seq")
        head_sha = doc.get("sha256")
        if (
            isinstance(seq, bool)
            or not isinstance(seq, int)
            or seq < 0
            or not is_hex64(head_sha)
        ):
            raise ConnectorEngineError(
                f"Ledger head pin {head_file} is malformed: seq={seq!r}, sha256={head_sha!r}"
            )
        return str(head_sha)
    raise ConnectorEngineError(
        f"Unsupported ledger type {type(ledger).__name__}; expected Ledger, LedgerIndex, or Path"
    )


def _is_blind_audit_receipt(value: Any) -> bool:
    return (
        value is not None
        and hasattr(value, "stratum")
        and hasattr(value, "expected_sha256")
        and hasattr(value, "method_version")
        and hasattr(value, "frame_N_h")
        and hasattr(value, "sample_n")
        and hasattr(value, "successes")
        and hasattr(value, "reviewer_family")
        and hasattr(value, "bound_method")
    )


def _serialize_blind_audit_receipt(receipt: Any) -> dict[str, Any]:
    """Deterministically serialize ALL 7 semantic fields + digest of a ``BlindAuditReceipt``."""
    return {
        "__type__": "BlindAuditReceipt",
        "stratum": str(receipt.stratum),
        "method_version": str(receipt.method_version),
        "expected_sha256": str(receipt.expected_sha256),
        "frame_N_h": int(receipt.frame_N_h),
        "sample_n": int(receipt.sample_n),
        "successes": int(receipt.successes),
        "reviewer_family": str(receipt.reviewer_family),
        "bound_method": str(receipt.bound_method),
    }


def _extract_receipt_digests(receipts: Any) -> list[dict[str, Any]]:
    """Extract deterministically sorted semantic payloads from ``BlindAuditReceipt`` instance(s)."""
    if receipts is None:
        return []
    items: list[Any]
    if isinstance(receipts, Mapping):
        items = list(receipts.values())
    elif isinstance(receipts, (list, tuple, set, frozenset)):
        items = list(receipts)
    else:
        items = [receipts]
    records: list[dict[str, Any]] = []
    for item in items:
        if _is_blind_audit_receipt(item):
            records.append(_serialize_blind_audit_receipt(item))
    records.sort(
        key=lambda r: (
            r["stratum"],
            r["method_version"],
            r["expected_sha256"],
            r["frame_N_h"],
            r["sample_n"],
            r["successes"],
            r["reviewer_family"],
            r["bound_method"],
        )
    )
    return records


def _pin_digest_tuple(cname: str, pin_key: str, pin: ConnectorInputPin) -> tuple[str, ...]:
    """Canonical content-addressed tuple for one ``ConnectorInputPin`` (no directory paths/mtimes)."""
    return (
        cname,
        pin_key,
        pin.system,
        pin.provenance,
        pin.sha256,
        pin.scope,
        pin.observed_at,
        pin.source_url or "",
        Path(pin.path).suffix.lower(),
    )


def _connector_excluded_config_fields(value: Any) -> frozenset[str]:
    """Return any opt-in config field names excluded from ``_connector_config_digest``."""
    raw = getattr(type(value), "CACHE_KEY_EXCLUDED_CONFIG_FIELDS", ())
    if isinstance(raw, (tuple, list, set, frozenset)):
        return frozenset(name for name in raw if isinstance(name, str) and name)
    return frozenset()


def _canonicalize_config_value(value: Any, *, _seen: set[int]) -> Any:
    """Recursively serialize any connector configuration value into canonical JSON-compatible data."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return f"__float__:{value!r}"
        return value
    if isinstance(value, (date, datetime)):
        return {"__date__": value.isoformat()}
    if isinstance(value, Path):
        return {"__path_suffix__": value.suffix.lower(), "__path_name__": value.name}
    if isinstance(value, bytes):
        return {"__bytes_sha256__": hashlib.sha256(value).hexdigest(), "__len__": len(value)}
    if isinstance(value, ConnectorInputPin):
        return {
            "__type__": "ConnectorInputPin",
            "system": value.system,
            "provenance": value.provenance,
            "sha256": value.sha256,
            "scope": value.scope,
            "observed_at": value.observed_at,
            "source_url": value.source_url or "",
            "suffix": Path(value.path).suffix.lower(),
        }
    if _is_blind_audit_receipt(value):
        return _serialize_blind_audit_receipt(value)
    # Stage 3 CalibrationArtifact
    if hasattr(value, "artifact_sha256") and hasattr(value, "recompute_sha256"):
        return {
            "__type__": type(value).__name__,
            "artifact_sha256": str(getattr(value, "artifact_sha256", "")),
            "gate_passed": bool(getattr(value, "gate_passed", False)),
            "max_ece_threshold": float(getattr(value, "max_ece_threshold", 0.0)),
        }

    obj_id = id(value)
    if obj_id in _seen:
        return f"__cycle__:{type(value).__qualname__}"
    _seen.add(obj_id)
    try:
        if isinstance(value, Mapping):
            return {
                str(k): _canonicalize_config_value(v, _seen=_seen)
                for k, v in sorted(value.items(), key=lambda kv: str(kv[0]))
            }
        if isinstance(value, (set, frozenset)):
            encoded = [_canonicalize_config_value(item, _seen=_seen) for item in value]
            encoded.sort(key=lambda x: json.dumps(x, sort_keys=True, separators=(",", ":")))
            return {"__set__": encoded}
        if isinstance(value, (list, tuple)):
            return [_canonicalize_config_value(item, _seen=_seen) for item in value]
        if is_dataclass(value) and not isinstance(value, type):
            excluded = _connector_excluded_config_fields(value)
            data: dict[str, Any] = {"__dataclass__": f"{type(value).__module__}.{type(value).__qualname__}"}
            for f in dataclass_fields(value):
                if (
                    not f.init
                    or f.name.startswith("_")
                    or f.name in _CONNECTOR_OUTPUT_ONLY_ATTRS
                    or f.name in excluded
                ):
                    continue
                data[f.name] = _canonicalize_config_value(getattr(value, f.name), _seen=_seen)
            return data
        if hasattr(value, "__dict__"):
            excluded = _connector_excluded_config_fields(value)
            data = {"__object__": f"{type(value).__module__}.{type(value).__qualname__}"}
            for attr_name in sorted(vars(value).keys()):
                if (
                    attr_name.startswith("_")
                    or attr_name in _CONNECTOR_OUTPUT_ONLY_ATTRS
                    or attr_name in excluded
                ):
                    continue
                attr_val = getattr(value, attr_name)
                if callable(attr_val):
                    continue
                data[attr_name] = _canonicalize_config_value(attr_val, _seen=_seen)
            return data
        return {"__repr__": f"{type(value).__module__}.{type(value).__qualname__}:{value!r}"}
    finally:
        _seen.discard(obj_id)


def _connector_config_digest(connector: ConnectorSpec) -> str:
    """Compute a deterministic fingerprint across ALL execution-affecting connector attributes."""
    seen: set[int] = set()
    cfg_payload = _canonicalize_config_value(connector, _seen=seen)
    raw = json.dumps(
        cfg_payload,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _scan_embedded_pins_and_receipts(
    value: Any,
    *,
    prefix: str,
    pins_out: list[tuple[str, ConnectorInputPin]],
    receipts_out: list[Any],
    _seen: set[int],
) -> None:
    """Recursively discover all ``ConnectorInputPin`` and ``BlindAuditReceipt`` instances on a connector."""
    if value is None or isinstance(value, (bool, int, float, str, bytes, date, datetime, Path)):
        return
    if isinstance(value, ConnectorInputPin):
        pins_out.append((prefix, value))
        return
    if _is_blind_audit_receipt(value):
        receipts_out.append(value)
        return

    obj_id = id(value)
    if obj_id in _seen:
        return
    _seen.add(obj_id)
    try:
        if isinstance(value, Mapping):
            for k in sorted(value.keys(), key=str):
                _scan_embedded_pins_and_receipts(
                    value[k],
                    prefix=f"{prefix}.{k}",
                    pins_out=pins_out,
                    receipts_out=receipts_out,
                    _seen=_seen,
                )
            return
        if isinstance(value, (list, tuple, set, frozenset)):
            items = list(value)
            if isinstance(value, (set, frozenset)):
                items.sort(key=repr)
            for idx, item in enumerate(items):
                _scan_embedded_pins_and_receipts(
                    item,
                    prefix=f"{prefix}[{idx}]",
                    pins_out=pins_out,
                    receipts_out=receipts_out,
                    _seen=_seen,
                )
            return
        if is_dataclass(value) and not isinstance(value, type):
            excluded = _connector_excluded_config_fields(value)
            for f in dataclass_fields(value):
                if (
                    not f.init
                    or f.name.startswith("_")
                    or f.name in _CONNECTOR_OUTPUT_ONLY_ATTRS
                    or f.name in excluded
                ):
                    continue
                _scan_embedded_pins_and_receipts(
                    getattr(value, f.name),
                    prefix=f"{prefix}.{f.name}",
                    pins_out=pins_out,
                    receipts_out=receipts_out,
                    _seen=_seen,
                )
            return
        if hasattr(value, "__dict__"):
            excluded = _connector_excluded_config_fields(value)
            for attr_name in sorted(vars(value).keys()):
                if (
                    attr_name.startswith("_")
                    or attr_name in _CONNECTOR_OUTPUT_ONLY_ATTRS
                    or attr_name in excluded
                ):
                    continue
                attr_val = getattr(value, attr_name)
                if callable(attr_val):
                    continue
                _scan_embedded_pins_and_receipts(
                    attr_val,
                    prefix=f"{prefix}.{attr_name}",
                    pins_out=pins_out,
                    receipts_out=receipts_out,
                    _seen=_seen,
                )
    finally:
        _seen.discard(obj_id)


def _collect_phase_input_pins(
    connectors: Sequence[ConnectorSpec],
    *,
    global_pins: Mapping[str, ConnectorInputPin],
    per_connector_pins: Mapping[str, Mapping[str, ConnectorInputPin]],
) -> tuple[list[list[str]], list[ConnectorInputPin], list[Any]]:
    """Collect sorted pin digest tuples (NEVER paths/mtimes), concrete pins, and receipts for a phase."""
    digest_records: set[tuple[str, ...]] = set()
    concrete_pins: list[ConnectorInputPin] = []
    seen_pin_ids: set[tuple[str, str, str, str, str]] = set()
    concrete_receipts: list[Any] = []
    seen_receipt_ids: set[tuple[str, str, str]] = set()

    def _record_pin(cname: str, pin_key: str, pin: ConnectorInputPin) -> None:
        digest_records.add(_pin_digest_tuple(cname, pin_key, pin))
        dedup_key = (pin.system, str(pin.path), pin.sha256, pin.observed_at, pin.source_url or "")
        if dedup_key not in seen_pin_ids:
            seen_pin_ids.add(dedup_key)
            concrete_pins.append(pin)

    for conn in sorted(connectors, key=lambda c: c.name):
        resolved = _resolve_connector_input_pins(
            conn.name,
            global_pins=global_pins,
            per_connector_pins=per_connector_pins,
        )
        for pkey, pin in sorted(resolved.items()):
            _record_pin(conn.name, pkey, pin)

        embedded_pins: list[tuple[str, ConnectorInputPin]] = []
        embedded_receipts: list[Any] = []
        _scan_embedded_pins_and_receipts(
            conn,
            prefix="__attr__",
            pins_out=embedded_pins,
            receipts_out=embedded_receipts,
            _seen=set(),
        )
        for attr_path, pin in embedded_pins:
            _record_pin(conn.name, attr_path, pin)
        for rec in embedded_receipts:
            rkey = (str(rec.stratum), str(rec.expected_sha256), str(getattr(rec, "receipt_path", "")))
            if rkey not in seen_receipt_ids:
                seen_receipt_ids.add(rkey)
                concrete_receipts.append(rec)

    sorted_digests = [list(rec) for rec in sorted(digest_records)]
    return sorted_digests, concrete_pins, concrete_receipts


def _verify_blind_audit_receipt_file_on_hit(receipt: Any) -> None:
    """Re-verify attached ``BlindAuditReceipt`` on-disk file bytes and SHA-256 on cache hit."""
    rpath_raw = getattr(receipt, "receipt_path", None)
    if rpath_raw is None:
        return
    rpath = Path(rpath_raw)
    _reject_symlinks_on_cache_path(rpath, label=f"BlindAuditReceipt({receipt.stratum!r})")
    if not rpath.is_file():
        raise ConnectorEngineError(
            f"BlindAuditReceipt({receipt.stratum!r}) file missing on cache hit: {rpath}"
        )
    expected_sha = getattr(receipt, "expected_sha256", "")
    with rpath.open("rb") as fh:
        actual_sha = hashlib.file_digest(fh, "sha256").hexdigest()
    if actual_sha != expected_sha:
        raise ConnectorEngineError(
            f"BlindAuditReceipt({receipt.stratum!r}) SHA-256 mismatch on cache hit for {rpath}: "
            f"expected {expected_sha[:12]}, got {actual_sha[:12]}"
        )


def compute_phase_key(
    *,
    phase_index: int,
    prior_key: str,
    connectors: Sequence[ConnectorSpec],
    global_pins: Mapping[str, ConnectorInputPin],
    per_connector_pins: Mapping[str, Mapping[str, ConnectorInputPin]],
    as_of: date,
    ledger_head_sha256: str | None = None,
    phase_bucket: tuple[int, int] = (0, 0),
    include_enclave_sources: bool = False,
    allow_tier2_mint: bool = True,
    run_precision_gate: bool = True,
    is_last_phase: bool = False,
    schema_version: str = PHASE_CACHE_SCHEMA_VERSION,
) -> tuple[str, list[list[str]], list[ConnectorInputPin]]:
    """Compute a strict deterministic SHA-256 phase key over content digests, ledger head & controls.

    Never uses filenames, row counts, or filesystem timestamps alone.
    Returns ``(phase_key_hex64, sorted_input_pin_digests, concrete_phase_pins)``.
    """
    if isinstance(phase_index, bool) or not isinstance(phase_index, int) or phase_index < 0:
        raise ConnectorEngineError(f"phase_index must be a non-negative int, got {phase_index!r}")
    if not isinstance(prior_key, str) or not is_hex64(prior_key):
        raise ConnectorEngineError(
            f"prior_key must be a 64-char lowercase hex SHA-256, got {prior_key!r}"
        )
    if not isinstance(as_of, date) or isinstance(as_of, datetime):
        raise ConnectorEngineError(f"as_of must be a datetime.date, got {as_of!r}")
    if ledger_head_sha256 is not None and not is_hex64(ledger_head_sha256):
        raise ConnectorEngineError(
            f"ledger_head_sha256 must be a 64-char lowercase hex SHA-256 or None, "
            f"got {ledger_head_sha256!r}"
        )

    conn_entries = sorted(
        [
            [c.name, c.version, _connector_config_digest(c)]
            for c in connectors
        ]
    )
    input_pin_digests, concrete_pins, _ = _collect_phase_input_pins(
        connectors,
        global_pins=global_pins,
        per_connector_pins=per_connector_pins,
    )
    payload = {
        "schema_version": schema_version,
        "phase_index": phase_index,
        "phase_bucket": [int(phase_bucket[0]), int(phase_bucket[1])],
        "prior_phase_key_or_base_lock_sha256": prior_key,
        "ledger_head_sha256": ledger_head_sha256 or "",
        "connector_names_and_versions": conn_entries,
        "spicy_docs_persons_version": spicy_docs_persons.__version__,
        "input_pin_digests_sorted": input_pin_digests,
        "as_of_iso": as_of.isoformat(),
        "engine_flags": {
            "include_enclave_sources": bool(include_enclave_sources),
            "allow_tier2_mint": bool(allow_tier2_mint),
            "run_precision_gate": bool(run_precision_gate),
            "is_last_phase": bool(is_last_phase),
        },
        "legislative_body_agency_slugs": sorted(_seed_data.LEGISLATIVE_BODY_AGENCY_SLUGS),
    }
    raw = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest(), input_pin_digests, concrete_pins


@dataclass(frozen=True, slots=True)
class PlannedPhase:
    """Single deterministic execution phase computed by ``plan_connector_phases()``."""

    phase_index: int
    phase_bucket: tuple[int, int]
    phase_key: str
    prior_key: str
    is_last_phase: bool
    run_precision_gate: bool
    connectors: tuple[ConnectorSpec, ...]
    input_pin_digests: tuple[tuple[str, ...], ...]
    concrete_pins: tuple[ConnectorInputPin, ...]
    concrete_receipts: tuple[Any, ...]


def _resolve_effective_connectors(
    connectors: Sequence[ConnectorSpec],
    *,
    options: EngineOptions,
) -> list[ConnectorSpec]:
    """Expand ``options.run_phase2_reconciliation`` identically for planning and execution."""
    effective_connectors: list[ConnectorSpec] = list(connectors)
    existing_reconcilers = [
        c for c in effective_connectors if c.name == "cross-connector-reconcile"
    ]
    if existing_reconcilers:
        if options.org_audit_receipts is not None:
            for rec_conn in existing_reconcilers:
                cur_receipts = getattr(rec_conn, "org_audit_receipts", None)
                if cur_receipts is None:
                    rec_conn.org_audit_receipts = options.org_audit_receipts  # type: ignore[attr-defined]
                elif cur_receipts != options.org_audit_receipts:
                    raise ConnectorEngineError(
                        "Conflicting org_audit_receipts supplied on both EngineOptions "
                        "and explicit CrossConnectorReconciler connector"
                    )
    elif options.run_phase2_reconciliation:
        from spicyentities.er_cascade.runner import CrossConnectorReconciler

        effective_connectors.append(
            CrossConnectorReconciler(org_audit_receipts=options.org_audit_receipts)
        )
    return effective_connectors


def plan_connector_phases(
    *,
    base_lock_sha256: str,
    connectors: Sequence[ConnectorSpec],
    options: EngineOptions,
    ledger: Ledger | LedgerIndex | Path | None = None,
    ledger_head_sha256: str | None = None,
    input_pins: Mapping[str, ConnectorInputPin] | None = None,
    connector_input_pins: Mapping[str, Mapping[str, ConnectorInputPin]] | None = None,
) -> tuple[PlannedPhase, ...]:
    """Shared deterministic phase planner used by BOTH ``run_connectors()`` and ``release_runner.plan_release()``.

    Guarantees identical ``run_phase2_reconciliation`` expansion, shared GLEIF pin propagation,
    phase bucketing, ledger head binding, and SHA-256 ``phase_key`` chaining across plan & run.
    """
    if not is_hex64(base_lock_sha256):
        raise ConnectorEngineError(
            f"base_lock_sha256 must be a 64-char lowercase hex SHA-256, got {base_lock_sha256!r}"
        )
    resolved_ledger_head = ledger_head_sha256
    if ledger is not None:
        from_ledger = resolve_ledger_head_sha256(ledger)
        if resolved_ledger_head is not None and resolved_ledger_head != from_ledger:
            raise ConnectorEngineError(
                f"Conflicting ledger_head_sha256 ({resolved_ledger_head[:12]}) vs "
                f"resolved ledger ({from_ledger[:12]})"
            )
        resolved_ledger_head = from_ledger
    elif resolved_ledger_head is not None and not is_hex64(resolved_ledger_head):
        raise ConnectorEngineError(
            f"ledger_head_sha256 must be 64 lowercase hex chars, got {resolved_ledger_head!r}"
        )

    effective_connectors = _resolve_effective_connectors(connectors, options=options)
    if not effective_connectors:
        return ()

    merged_global_pins, merged_per_connector_pins = _merge_input_pins(
        options, input_pins, connector_input_pins
    )
    phase_buckets = partition_connector_phases(
        effective_connectors, two_phase=options.two_phase
    )

    planned: list[PlannedPhase] = []
    prior_key = base_lock_sha256
    for idx, (bkey, group) in enumerate(phase_buckets):
        is_last = idx == len(phase_buckets) - 1
        phase_run_precision = options.run_precision_gate if is_last else False
        phase_key, input_pin_digests, concrete_pins = compute_phase_key(
            phase_index=idx,
            prior_key=prior_key,
            connectors=group,
            global_pins=merged_global_pins,
            per_connector_pins=merged_per_connector_pins,
            as_of=options.as_of,
            ledger_head_sha256=resolved_ledger_head,
            phase_bucket=bkey,
            include_enclave_sources=options.include_enclave_sources,
            allow_tier2_mint=options.allow_tier2_mint,
            run_precision_gate=phase_run_precision,
            is_last_phase=is_last,
        )
        _, _, concrete_receipts = _collect_phase_input_pins(
            group,
            global_pins=merged_global_pins,
            per_connector_pins=merged_per_connector_pins,
        )
        planned.append(
            PlannedPhase(
                phase_index=idx,
                phase_bucket=bkey,
                phase_key=phase_key,
                prior_key=prior_key,
                is_last_phase=is_last,
                run_precision_gate=phase_run_precision,
                connectors=tuple(group),
                input_pin_digests=tuple(tuple(row) for row in input_pin_digests),
                concrete_pins=tuple(concrete_pins),
                concrete_receipts=tuple(concrete_receipts),
            )
        )
        prior_key = phase_key
    return tuple(planned)


def _expected_phase_cache_files(table_aliases: Sequence[str]) -> tuple[str, ...]:
    files = [f"tables/{alias}.parquet" for alias in sorted(set(table_aliases))]
    files.extend(
        (
            "prior/entity-judgements.parquet",
            "prior/review-queue.parquet",
            "provenance/l1_holder_index.parquet",
            "provenance/seed-manifest.json",
        )
    )
    return tuple(sorted(files))


def _assert_safe_cache_file(root: Path, rel_path: str, *, label: str) -> Path:
    """Resolve ``rel_path`` strictly under ``root``, refusing any symlink or escape fail-closed."""
    if not is_safe_relative_path(rel_path):
        raise PhaseCacheCorruptionError(f"{label}: unsafe relative path {rel_path!r}")
    root_resolved = root.resolve(strict=True)
    current = root_resolved
    for part in rel_path.split("/"):
        current = current / part
        if current.is_symlink():
            raise PhaseCacheCorruptionError(
                f"{label}: symbolic link refused inside phase cache at {rel_path!r}",
                is_symlink_violation=True,
            )
    if not current.is_file():
        raise PhaseCacheCorruptionError(f"{label}: missing regular file at {rel_path!r}")
    resolved = current.resolve(strict=True)
    if not resolved.is_relative_to(root_resolved):
        raise PhaseCacheCorruptionError(
            f"{label}: path escapes phase cache directory: {rel_path!r}",
            is_symlink_violation=True,
        )
    return resolved


def _scan_dir_for_symlinks_and_files(root: Path, *, label: str) -> set[str]:
    """Walk ``root`` refusing ANY symlink anywhere and returning all regular relative POSIX paths."""
    found: set[str] = set()
    stack: list[tuple[Path, str]] = [(root, "")]
    while stack:
        cur_dir, rel_prefix = stack.pop()
        for entry in sorted(cur_dir.iterdir(), key=lambda p: p.name):
            rel = f"{rel_prefix}/{entry.name}" if rel_prefix else entry.name
            if entry.is_symlink():
                raise PhaseCacheCorruptionError(
                    f"{label}: symbolic link refused inside phase cache at {rel!r}",
                    is_symlink_violation=True,
                )
            if entry.is_dir():
                stack.append((entry, rel))
            elif entry.is_file():
                found.add(rel)
            else:
                raise PhaseCacheCorruptionError(
                    f"{label}: unsupported non-regular entry inside phase cache at {rel!r}"
                )
    return found


def _compute_manifest_receipt_sha256(manifest: Mapping[str, Any]) -> str:
    body = {k: v for k, v in manifest.items() if k != "receiptSha256"}
    raw = json.dumps(
        body,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _collect_connector_external_sidecars(connector: ConnectorSpec) -> tuple[Path, ...]:
    """Return validated, symlink-free declared external sidecar paths for ``connector``."""
    fn = getattr(connector, "external_sidecar_targets", None)
    if not callable(fn):
        return ()
    raw_targets = fn()
    if raw_targets is None:
        return ()
    if isinstance(raw_targets, (Path, str)) or not isinstance(raw_targets, Sequence):
        raise ConnectorEngineError(
            f"Connector {connector.name!r}.external_sidecar_targets() must return a sequence of Paths"
        )
    targets: list[Path] = []
    seen_names: set[str] = set()
    for raw in raw_targets:
        if not isinstance(raw, (Path, str)):
            raise ConnectorEngineError(
                f"Connector {connector.name!r}.external_sidecar_targets() yielded non-Path "
                f"{type(raw).__name__}"
            )
        p = Path(raw)
        if not p.name or p.name in (".", "..") or "/" in p.name or "\\" in p.name:
            raise ConnectorEngineError(
                f"Connector {connector.name!r} declared invalid external sidecar filename: {p!r}"
            )
        if p.name in seen_names:
            raise ConnectorEngineError(
                f"Connector {connector.name!r} declared duplicate external sidecar filename: {p.name!r}"
            )
        seen_names.add(p.name)
        _reject_symlinks_on_cache_path(
            p, label=f"external_sidecar[{connector.name}:{p.name}]"
        )
        targets.append(p)
    return tuple(sorted(targets, key=lambda item: item.name))


def _hash_external_sidecars(
    connectors: Sequence[ConnectorSpec],
    *,
    label: str,
) -> dict[str, list[dict[str, Any]]]:
    """Hash every declared connector external sidecar file (recording filename/sha256/size_bytes only, never host paths)."""
    recorded: dict[str, list[dict[str, Any]]] = {}
    for conn in sorted(connectors, key=lambda c: c.name):
        targets = _collect_connector_external_sidecars(conn)
        if not targets:
            continue
        entries: list[dict[str, Any]] = []
        for target in targets:
            _reject_symlinks_on_cache_path(
                target, label=f"{label}:external_sidecar[{conn.name}:{target.name}]"
            )
            if not target.is_file():
                raise PhaseCacheCorruptionError(
                    f"{label}: declared external sidecar for {conn.name!r} missing after extract: "
                    f"{target.name!r}"
                )
            size_bytes = int(target.stat().st_size)
            with target.open("rb") as fh:
                digest = hashlib.file_digest(fh, "sha256").hexdigest()
            entries.append(
                {
                    "filename": target.name,
                    "sha256": digest,
                    "size_bytes": size_bytes,
                }
            )
        recorded[conn.name] = entries
    return recorded


def verify_phase_cache_external_sidecars(
    connectors: Sequence[ConnectorSpec],
    manifest: Mapping[str, Any],
    *,
    label: str = "phase_cache",
) -> tuple[bool, str | None]:
    """Verify declared connector external sidecars against sealed ``manifest['external_sidecars']``.

    Returns ``(True, None)`` iff every declared external sidecar exists on disk as a regular
    non-symlink file matching its sealed ``{filename, sha256, size_bytes}`` (zero-copy cache HIT).
    Raises ``PhaseCacheCorruptionError(is_symlink_violation=True)`` fail-closed on any symlink.
    Returns ``(False, reason)`` when a declared target is missing or mismatched (forcing a clean
    cache MISS so ``extract()`` regenerates and verifies the sidecar at its target directory).
    """
    raw_recorded = manifest.get("external_sidecars")
    recorded_map: Mapping[str, Any] = raw_recorded if isinstance(raw_recorded, Mapping) else {}
    for conn in sorted(connectors, key=lambda c: c.name):
        targets = _collect_connector_external_sidecars(conn)
        if not targets:
            continue
        recorded_entries = recorded_map.get(conn.name)
        if not isinstance(recorded_entries, list):
            return (
                False,
                f"connector {conn.name!r} has no sealed external_sidecars in phase cache manifest",
            )
        by_name: dict[str, Mapping[str, Any]] = {}
        for item in recorded_entries:
            if isinstance(item, Mapping) and isinstance(item.get("filename"), str):
                by_name[item["filename"]] = item
        declared_names = {p.name for p in targets}
        if set(by_name.keys()) != declared_names:
            return (
                False,
                f"connector {conn.name!r} external_sidecars inventory differs "
                f"(sealed={sorted(by_name)}, declared={sorted(declared_names)})",
            )
        for target in targets:
            _reject_symlinks_on_cache_path(
                target, label=f"{label}:external_sidecar[{conn.name}:{target.name}]"
            )
            if not target.exists() or not target.is_file():
                return (
                    False,
                    f"external sidecar missing on disk for {conn.name!r}: {target.name!r}",
                )
            rec = by_name[target.name]
            actual_size = int(target.stat().st_size)
            if actual_size != rec.get("size_bytes"):
                return (
                    False,
                    f"external sidecar size mismatch for {conn.name!r}:{target.name!r} "
                    f"(expected {rec.get('size_bytes')}, got {actual_size})",
                )
            with target.open("rb") as fh:
                actual_sha = hashlib.file_digest(fh, "sha256").hexdigest()
            if actual_sha != rec.get("sha256"):
                return (
                    False,
                    f"external sidecar sha256 mismatch for {conn.name!r}:{target.name!r}",
                )
    return True, None


def _seal_phase_cache_entry(
    tmp_phase_dir: Path,
    phase_dir: Path,
    *,
    phase_key: str,
    phase_index: int,
    phase_bucket: tuple[int, int],
    prior_key: str,
    as_of: date,
    connectors: Sequence[ConnectorSpec],
    input_pin_digests: Sequence[Sequence[str]],
    phase_res: EngineBuildResult,
    expected_table_aliases: Sequence[str],
) -> dict[str, Any]:
    """Hash every flushed phase artifact with ``file_digest``, write ``manifest.json``, and atomically commit."""
    expected_files = _expected_phase_cache_files(expected_table_aliases)
    actual_files = _scan_dir_for_symlinks_and_files(
        tmp_phase_dir, label=f"phase_cache[{phase_key[:12]}]"
    )
    expected_set = set(expected_files)
    if actual_files != expected_set:
        missing = sorted(expected_set - actual_files)
        extra = sorted(actual_files - expected_set)
        raise PhaseCacheCorruptionError(
            f"Phase cache staging mismatch for {phase_key[:12]}: "
            f"missing={missing[:5]}, extra={extra[:5]}"
        )

    files_meta: dict[str, dict[str, Any]] = {}
    for rel_path in expected_files:
        fpath = _assert_safe_cache_file(
            tmp_phase_dir, rel_path, label=f"phase_cache[{phase_key[:12]}]"
        )
        byte_size = fpath.stat().st_size
        with fpath.open("rb") as fh:
            digest = hashlib.file_digest(fh, "sha256").hexdigest()
        files_meta[rel_path] = {"bytes": int(byte_size), "sha256": digest}

    external_sidecars = _hash_external_sidecars(
        connectors, label=f"phase_cache[{phase_key[:12]}]"
    )

    manifest: dict[str, Any] = {
        "schemaVersion": PHASE_CACHE_SCHEMA_VERSION,
        "phaseKey": phase_key,
        "phaseIndex": int(phase_index),
        "phaseBucket": [int(phase_bucket[0]), int(phase_bucket[1])],
        "priorKey": prior_key,
        "asOf": as_of.isoformat(),
        "connectors": [
            {"name": c.name, "version": c.version}
            for c in sorted(connectors, key=lambda item: item.name)
        ],
        "inputPinDigests": [list(entry) for entry in input_pin_digests],
        "connectorSummaries": [dict(s) for s in phase_res.connector_summaries],
        "sourceSpecs": [dict(s) for s in phase_res.source_specs],
        "files": files_meta,
    }
    if external_sidecars:
        manifest["external_sidecars"] = external_sidecars
    manifest["receiptSha256"] = _compute_manifest_receipt_sha256(manifest)

    manifest_path = tmp_phase_dir / PHASE_CACHE_MANIFEST_FILENAME
    manifest_bytes = (
        json.dumps(manifest, indent=2, sort_keys=True, allow_nan=False) + "\n"
    ).encode("utf-8")
    with manifest_path.open("wb") as fh:
        fh.write(manifest_bytes)
        fh.flush()
        os.fsync(fh.fileno())

    replaced_backup: Path | None = None
    if phase_dir.exists() or phase_dir.is_symlink():
        if phase_dir.is_symlink():
            raise PhaseCacheCorruptionError(
                f"Refusing to replace symlinked phase cache entry: {phase_dir}",
                is_symlink_violation=True,
            )
        replaced_backup = (
            phase_dir.parent / f".replaced.{phase_key[:16]}.{uuid4().hex[:8]}"
        )
        os.replace(phase_dir, replaced_backup)
    try:
        os.replace(tmp_phase_dir, phase_dir)
    except BaseException:
        if (
            replaced_backup is not None
            and replaced_backup.exists()
            and not phase_dir.exists()
        ):
            os.replace(replaced_backup, phase_dir)
        raise
    if replaced_backup is not None:
        shutil.rmtree(replaced_backup, ignore_errors=True)
    return manifest


def verify_phase_cache_entry(
    phase_dir: Path,
    *,
    expected_phase_key: str,
    expected_table_aliases: Sequence[str],
    phase_cache_root: Path | None = None,
) -> dict[str, Any]:
    """Fail-closed verification of a cached phase directory (symlink refusal + exact bytes + SHA-256)."""
    phase_dir = Path(phase_dir)
    if phase_cache_root is not None:
        cache_root = Path(phase_cache_root)
        if cache_root.is_symlink():
            raise PhaseCacheCorruptionError(
                f"Phase cache root is a symbolic link (refused): {cache_root}",
                is_symlink_violation=True,
            )
    if phase_dir.is_symlink():
        raise PhaseCacheCorruptionError(
            f"Phase cache entry is a symbolic link (refused): {phase_dir}",
            is_symlink_violation=True,
        )
    if not phase_dir.is_dir():
        raise PhaseCacheCorruptionError(f"Phase cache entry missing or not a directory: {phase_dir}")
    if phase_cache_root is not None:
        root_res = Path(phase_cache_root).resolve(strict=True)
        entry_res = phase_dir.resolve(strict=True)
        if not entry_res.is_relative_to(root_res):
            raise PhaseCacheCorruptionError(
                f"Phase cache entry escapes phase_cache_dir: {phase_dir}",
                is_symlink_violation=True,
            )

    label = f"phase_cache[{expected_phase_key[:12]}]"
    present_files = _scan_dir_for_symlinks_and_files(phase_dir, label=label)
    if PHASE_CACHE_MANIFEST_FILENAME not in present_files:
        raise PhaseCacheCorruptionError(
            f"{label}: missing {PHASE_CACHE_MANIFEST_FILENAME} in {phase_dir}"
        )

    manifest_path = _assert_safe_cache_file(
        phase_dir, PHASE_CACHE_MANIFEST_FILENAME, label=label
    )
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PhaseCacheCorruptionError(
            f"{label}: failed to parse {PHASE_CACHE_MANIFEST_FILENAME}: {exc}"
        ) from exc
    if not isinstance(manifest, dict):
        raise PhaseCacheCorruptionError(
            f"{label}: {PHASE_CACHE_MANIFEST_FILENAME} root must be a JSON object"
        )
    if manifest.get("schemaVersion") != PHASE_CACHE_SCHEMA_VERSION:
        raise PhaseCacheCorruptionError(
            f"{label}: unexpected schemaVersion {manifest.get('schemaVersion')!r}"
        )
    if manifest.get("phaseKey") != expected_phase_key:
        raise PhaseCacheCorruptionError(
            f"{label}: manifest phaseKey {manifest.get('phaseKey')!r} != expected {expected_phase_key!r}"
        )

    recorded_receipt_sha = manifest.get("receiptSha256")
    if not is_hex64(recorded_receipt_sha):
        raise PhaseCacheCorruptionError(f"{label}: missing or malformed receiptSha256")
    recomputed_receipt_sha = _compute_manifest_receipt_sha256(manifest)
    if recorded_receipt_sha != recomputed_receipt_sha:
        raise PhaseCacheCorruptionError(
            f"{label}: manifest receiptSha256 mismatch "
            f"(recorded={recorded_receipt_sha[:12]}, recomputed={recomputed_receipt_sha[:12]})"
        )

    files_meta = manifest.get("files")
    if not isinstance(files_meta, Mapping):
        raise PhaseCacheCorruptionError(f"{label}: manifest files must be a JSON object")

    expected_files = _expected_phase_cache_files(expected_table_aliases)
    expected_set = set(expected_files)
    listed_set = set(files_meta.keys())
    if listed_set != expected_set:
        missing = sorted(expected_set - listed_set)
        extra = sorted(listed_set - expected_set)
        raise PhaseCacheCorruptionError(
            f"{label}: manifest file inventory mismatch (missing={missing[:5]}, extra={extra[:5]})"
        )
    actual_non_manifest = present_files - {PHASE_CACHE_MANIFEST_FILENAME}
    if actual_non_manifest != expected_set:
        missing = sorted(expected_set - actual_non_manifest)
        extra = sorted(actual_non_manifest - expected_set)
        raise PhaseCacheCorruptionError(
            f"{label}: on-disk cache files differ from manifest (missing={missing[:5]}, extra={extra[:5]})"
        )

    for rel_path in expected_files:
        meta = files_meta[rel_path]
        if not isinstance(meta, Mapping):
            raise PhaseCacheCorruptionError(f"{label}: malformed file entry for {rel_path!r}")
        exp_bytes = meta.get("bytes")
        exp_sha = meta.get("sha256")
        if (
            isinstance(exp_bytes, bool)
            or not isinstance(exp_bytes, int)
            or exp_bytes < 0
            or not is_hex64(exp_sha)
        ):
            raise PhaseCacheCorruptionError(
                f"{label}: invalid bytes/sha256 metadata for {rel_path!r}"
            )
        fpath = _assert_safe_cache_file(phase_dir, rel_path, label=label)
        actual_bytes = fpath.stat().st_size
        if actual_bytes != exp_bytes:
            raise PhaseCacheCorruptionError(
                f"{label}: byte size mismatch for {rel_path!r} "
                f"(expected {exp_bytes}, got {actual_bytes})"
            )
        with fpath.open("rb") as fh:
            actual_sha = hashlib.file_digest(fh, "sha256").hexdigest()
        if actual_sha != exp_sha:
            raise PhaseCacheCorruptionError(
                f"{label}: SHA-256 mismatch for {rel_path!r} "
                f"(expected {exp_sha[:12]}, got {actual_sha[:12]})"
            )

    for list_field in ("connectorSummaries", "sourceSpecs"):
        val = manifest.get(list_field)
        if not isinstance(val, list) or not all(isinstance(item, dict) for item in val):
            raise PhaseCacheCorruptionError(
                f"{label}: manifest {list_field!r} must be a list of JSON objects"
            )

    if "external_sidecars" in manifest:
        ext_sc = manifest["external_sidecars"]
        if not isinstance(ext_sc, Mapping):
            raise PhaseCacheCorruptionError(
                f"{label}: manifest 'external_sidecars' must be a JSON object"
            )
        for cname, entries in ext_sc.items():
            if not isinstance(cname, str) or not cname.strip() or not isinstance(entries, list):
                raise PhaseCacheCorruptionError(
                    f"{label}: malformed external_sidecars entry for connector {cname!r}"
                )
            for item in entries:
                if not isinstance(item, Mapping):
                    raise PhaseCacheCorruptionError(
                        f"{label}: external_sidecars item for {cname!r} must be a JSON object"
                    )
                fname = item.get("filename")
                sha = item.get("sha256")
                sz = item.get("size_bytes")
                if (
                    not isinstance(fname, str)
                    or not fname
                    or "/" in fname
                    or "\\" in fname
                    or fname in (".", "..")
                    or not is_hex64(sha)
                    or isinstance(sz, bool)
                    or not isinstance(sz, int)
                    or sz < 0
                ):
                    raise PhaseCacheCorruptionError(
                        f"{label}: invalid external_sidecars metadata for {cname!r}: {item!r}"
                    )

    return manifest


def _materialize_verified_phase_to_output(
    phase_dir: Path,
    manifest: Mapping[str, Any],
    output_dir: Path,
) -> None:
    """Copy verified cached phase artifacts atomically into ``output_dir`` (leaving cache immutable)."""
    output_dir.parent.mkdir(parents=True, exist_ok=True)
    stage_dir = output_dir.parent / f".{output_dir.name}.{uuid4().hex[:10]}.tmp"
    stage_dir.mkdir(parents=True)
    try:
        for rel_path in sorted(manifest["files"].keys()):
            src = _assert_safe_cache_file(phase_dir, rel_path, label="phase_cache_materialize")
            _copy_file_verbatim(src, stage_dir / rel_path)
        _commit_stage_dir(stage_dir, output_dir)
    except BaseException:
        shutil.rmtree(stage_dir, ignore_errors=True)
        raise


def _quarantine_and_remove_corrupt_phase_dir(phase_dir: Path, cache_root: Path, phase_key: str) -> None:
    """Atomically move aside and remove a content-corrupted phase cache entry before clean rebuild."""
    if phase_dir.is_symlink():
        raise PhaseCacheCorruptionError(
            f"Refusing to remove symlinked phase cache entry: {phase_dir}",
            is_symlink_violation=True,
        )
    corrupt_tmp = cache_root / f".corrupt.{phase_key[:16]}.{uuid4().hex[:8]}"
    try:
        os.replace(phase_dir, corrupt_tmp)
    except FileNotFoundError:
        return
    if corrupt_tmp.is_dir() and not corrupt_tmp.is_symlink():
        shutil.rmtree(corrupt_tmp, ignore_errors=True)
    else:
        corrupt_tmp.unlink(missing_ok=True)


def _is_fixture_base_snapshot(base: VerifiedBaseSnapshot) -> bool:
    """Return True iff ``base.seed_manifest`` explicitly flags ``fixtureOnly: true``."""
    try:
        doc = json.loads(base.seed_manifest.read_bytes().decode("utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return False
    return isinstance(doc, Mapping) and doc.get("fixtureOnly") is True


def run_connectors(
    base: VerifiedBaseSnapshot,
    connectors: Sequence[ConnectorSpec],
    *,
    output_dir: Path,
    ledger: Ledger | LedgerIndex | Path,
    options: EngineOptions,
    input_pins: Mapping[str, ConnectorInputPin] | None = None,
    connector_input_pins: Mapping[str, Mapping[str, ConnectorInputPin]] | None = None,
    phase_cache_dir: Path | None = None,
) -> EngineBuildResult:
    """Execute declarative connectors fail-closed against ``base`` using DuckDB/Arrow.

    - Supports clean multi-phase cross-connector spine orchestration (``options.two_phase=True``):
      Phase 1A spine/ID-minters materialize into an intermediate snapshot before Phase 1B
      downstream cross-linkers (``pudl_ex21``, ``state_charters``) and Phase 2 reconcilers
      (``cross-connector-reconcile``, ``er-cascade``) execute over the FULL catalog.
    - Supports optional content-addressed resumable phase caching via ``phase_cache_dir``
      (or ``options.phase_cache_dir``; default ``None`` preserves exact legacy behavior).
    - Never mutates ``ledger``; missing Tier-1 anchors raise ``UnissuedAnchorError``.
    - Enforces registration, export-tier, statutory-wall, Daniel Anderl, visual-review,
      synthetic-calibration ban, and REF-035 no-grade-based multi-target tie-breaking gates fail-closed.
    - Guarantees bit-identical zero-connector parity when ``connectors`` is empty.
    """
    output_dir = Path(output_dir)
    if not isinstance(base, VerifiedBaseSnapshot):
        raise ConnectorEngineError(f"Expected VerifiedBaseSnapshot, got {type(base).__name__}")
    if not isinstance(options, EngineOptions):
        raise ConnectorEngineError(f"Expected EngineOptions, got {type(options).__name__}")
    if not isinstance(options.as_of, date) or isinstance(options.as_of, datetime):
        raise ConnectorEngineError(
            f"EngineOptions.as_of must be a datetime.date (not datetime), got {options.as_of!r}"
        )

    if phase_cache_dir is not None:
        if isinstance(phase_cache_dir, str):
            if not phase_cache_dir.strip():
                raise ConnectorEngineError("phase_cache_dir must be a non-empty path")
            resolved_arg_cache: Path | None = Path(phase_cache_dir)
        elif isinstance(phase_cache_dir, Path):
            resolved_arg_cache = phase_cache_dir
        else:
            raise ConnectorEngineError(
                f"phase_cache_dir must be a Path, str, or None, got {type(phase_cache_dir).__name__}"
            )
    else:
        resolved_arg_cache = None

    if resolved_arg_cache is not None and options.phase_cache_dir is not None:
        if resolved_arg_cache != options.phase_cache_dir:
            raise ConnectorEngineError(
                "Conflicting phase_cache_dir supplied on both EngineOptions and run_connectors()"
            )
    effective_phase_cache_dir = (
        resolved_arg_cache if resolved_arg_cache is not None else options.phase_cache_dir
    )

    effective_connectors = _resolve_effective_connectors(connectors, options=options)

    # Fast-path zero-connector parity: byte-copy L0/L1/L2/L3 + prior/* untouched (retiring
    # expired/re-issued base_matches when options.as_of advances past base.manifest.as_of).
    if not effective_connectors:
        return _run_zero_connectors(base, output_dir=output_dir, as_of=options.as_of)

    # ------------------------------------------------------------------
    # Stage 1: Registration, Attestation & Synthetic-Calibration Gate (fail-closed)
    # ------------------------------------------------------------------
    is_fixture_snapshot = _is_fixture_base_snapshot(base)
    seen_names: set[str] = set()
    for connector in effective_connectors:
        violations = validate_connector_registration(
            connector,
            include_enclave_sources=options.include_enclave_sources,
            allow_tier2_mint=options.allow_tier2_mint,
        )
        if violations:
            if any("statutory_wall_attestation" in v for v in violations):
                raise StatutoryWallViolationError("; ".join(violations))
            raise ConnectorRegistrationError("; ".join(violations))
        if connector.name in seen_names:
            raise ConnectorRegistrationError(f"Duplicate connector name: {connector.name!r}")
        seen_names.add(connector.name)

        # Fail-closed ban on synthetic/unit-test ErCascade calibration provenance in GA/engine runs.
        if (
            connector.name == "er-cascade"
            or hasattr(connector, "calibration_source")
            or hasattr(connector, "allow_synthetic_calibration")
        ):
            from spicyentities.er_cascade.runner import validate_calibration_provenance

            raw_allow_synth = getattr(connector, "allow_synthetic_calibration", False)
            if not isinstance(raw_allow_synth, bool):
                raise ConnectorRegistrationError(
                    f"Connector {connector.name!r}.allow_synthetic_calibration must be a bool, "
                    f"got {type(raw_allow_synth).__name__}"
                )
            raw_req_prov = getattr(connector, "require_calibration_provenance", False)
            if not isinstance(raw_req_prov, bool):
                raise ConnectorRegistrationError(
                    f"Connector {connector.name!r}.require_calibration_provenance must be a bool, "
                    f"got {type(raw_req_prov).__name__}"
                )
            if raw_allow_synth and not options.allow_synthetic_calibration:
                raise ConnectorRegistrationError(
                    f"Connector {connector.name!r} sets allow_synthetic_calibration=True, "
                    "which is refused unless EngineOptions.allow_synthetic_calibration=True."
                )
            effective_require_prov = (
                options.require_calibration_provenance
                or raw_req_prov
                or (not is_fixture_snapshot)
            )
            try:
                validate_calibration_provenance(
                    calibration_artifact=getattr(connector, "calibration_artifact", None),
                    calibration_source=getattr(connector, "calibration_source", None),
                    calibration_artifact_pin=getattr(connector, "calibration_artifact_pin", None),
                    allow_synthetic_calibration=(
                        options.allow_synthetic_calibration and raw_allow_synth
                    ),
                    require_calibration_provenance=effective_require_prov,
                )
            except ValueError as exc:
                raise ConnectorRegistrationError(str(exc)) from exc

    if effective_phase_cache_dir is None:
        phase_buckets = partition_connector_phases(
            effective_connectors, two_phase=options.two_phase
        )
        if len(phase_buckets) == 1:
            return _run_connectors_single_phase(
                base,
                phase_buckets[0][1],
                output_dir=output_dir,
                ledger=ledger,
                options=options,
                input_pins=input_pins,
                connector_input_pins=connector_input_pins,
            )

        with tempfile.TemporaryDirectory(prefix="spicyentities-phases-") as phase_root_str:
            phase_root = Path(phase_root_str)
            cur_base = base
            all_summaries: list[dict[str, Any]] = []
            last_res: EngineBuildResult | None = None
            for idx, (_bkey, group) in enumerate(phase_buckets):
                is_last = idx == len(phase_buckets) - 1
                phase_out = output_dir if is_last else (phase_root / f"phase_{idx}")
                phase_opts = replace(
                    options,
                    run_precision_gate=(options.run_precision_gate if is_last else False),
                    two_phase=False,
                    run_phase2_reconciliation=False,
                    phase_cache_dir=None,
                )
                res = _run_connectors_single_phase(
                    cur_base,
                    group,
                    output_dir=phase_out,
                    ledger=ledger,
                    options=phase_opts,
                    input_pins=input_pins,
                    connector_input_pins=connector_input_pins,
                )
                all_summaries.extend(res.connector_summaries)
                last_res = res
                if not is_last:
                    cur_base = _make_intermediate_base_snapshot(base, phase_out, res)
            assert last_res is not None
            return EngineBuildResult(
                tables_dir=last_res.tables_dir,
                source_specs=last_res.source_specs,
                connector_summaries=tuple(all_summaries),
                l1_holder_index_path=last_res.l1_holder_index_path,
            )

    # ------------------------------------------------------------------
    # Resumable Content-Addressed Phase Cache Orchestration
    # ------------------------------------------------------------------
    _reject_symlinks_on_cache_path(effective_phase_cache_dir, label="phase_cache_dir")
    if effective_phase_cache_dir.exists() and not effective_phase_cache_dir.is_dir():
        raise ConnectorEngineError(
            f"phase_cache_dir exists and is not a directory: {effective_phase_cache_dir}"
        )
    effective_phase_cache_dir.mkdir(parents=True, exist_ok=True)

    planned_phases = plan_connector_phases(
        base_lock_sha256=base.manifest.lock_sha256,
        connectors=effective_connectors,
        options=replace(options, run_phase2_reconciliation=False),
        ledger=ledger,
        input_pins=input_pins,
        connector_input_pins=connector_input_pins,
    )
    expected_table_aliases = tuple(sorted(base.tables.keys()))
    cur_base = base
    all_summaries = []
    cache_events: list[dict[str, Any]] = []
    last_res = None
    last_phase_dir: Path | None = None
    last_manifest: dict[str, Any] | None = None

    for plan in planned_phases:
        phase_dir = effective_phase_cache_dir / plan.phase_key
        cache_status = "miss"
        verified_manifest: dict[str, Any] | None = None

        if phase_dir.exists() or phase_dir.is_symlink():
            try:
                verified_manifest = verify_phase_cache_entry(
                    phase_dir,
                    expected_phase_key=plan.phase_key,
                    expected_table_aliases=expected_table_aliases,
                    phase_cache_root=effective_phase_cache_dir,
                )
                # Always verify pinned input bytes & attached audit receipt files on cache hit.
                for pin in plan.concrete_pins:
                    verify_input_pin(pin)
                for receipt in plan.concrete_receipts:
                    _verify_blind_audit_receipt_file_on_hit(receipt)
                # Verify any declared external sidecar files (e.g. Ring-2 state_charters Parquet):
                # intact match -> zero-copy cache HIT; missing/mismatched -> force clean cache MISS!
                sidecars_ok, sidecar_reason = verify_phase_cache_external_sidecars(
                    plan.connectors,
                    verified_manifest,
                    label=f"phase_cache[{plan.phase_key[:12]}]",
                )
                if sidecars_ok:
                    cache_status = "hit"
                else:
                    logger.info(
                        "Phase %d (%s) external sidecar check missed (%s); rebuilding cleanly.",
                        plan.phase_index,
                        plan.phase_key[:12],
                        sidecar_reason,
                    )
                    verified_manifest = None
                    cache_status = "miss"
            except PhaseCacheCorruptionError as exc:
                if exc.is_symlink_violation or options.fail_on_corrupt_phase_cache:
                    raise
                logger.warning(
                    "Phase cache verification failed for phase %d (%s); rebuilding cleanly: %s",
                    plan.phase_index,
                    plan.phase_key[:12],
                    exc,
                )
                _quarantine_and_remove_corrupt_phase_dir(
                    phase_dir, effective_phase_cache_dir, plan.phase_key
                )
                verified_manifest = None
                cache_status = "rebuilt_after_corruption"

        if verified_manifest is not None:
            res = EngineBuildResult(
                tables_dir=phase_dir / "tables",
                source_specs=tuple(dict(s) for s in verified_manifest["sourceSpecs"]),
                connector_summaries=tuple(
                    dict(s) for s in verified_manifest["connectorSummaries"]
                ),
                l1_holder_index_path=phase_dir / "provenance/l1_holder_index.parquet",
            )
            phase_manifest = verified_manifest
        else:
            tmp_phase_dir = (
                effective_phase_cache_dir / f".{plan.phase_key}.{uuid4().hex[:10]}.tmp"
            )
            phase_opts = replace(
                options,
                run_precision_gate=plan.run_precision_gate,
                two_phase=False,
                run_phase2_reconciliation=False,
                phase_cache_dir=None,
            )
            try:
                res = _run_connectors_single_phase(
                    cur_base,
                    plan.connectors,
                    output_dir=tmp_phase_dir,
                    ledger=ledger,
                    options=phase_opts,
                    input_pins=input_pins,
                    connector_input_pins=connector_input_pins,
                )
                phase_manifest = _seal_phase_cache_entry(
                    tmp_phase_dir,
                    phase_dir,
                    phase_key=plan.phase_key,
                    phase_index=plan.phase_index,
                    phase_bucket=plan.phase_bucket,
                    prior_key=plan.prior_key,
                    as_of=options.as_of,
                    connectors=plan.connectors,
                    input_pin_digests=plan.input_pin_digests,
                    phase_res=res,
                    expected_table_aliases=expected_table_aliases,
                )
                res = EngineBuildResult(
                    tables_dir=phase_dir / "tables",
                    source_specs=res.source_specs,
                    connector_summaries=res.connector_summaries,
                    l1_holder_index_path=phase_dir / "provenance/l1_holder_index.parquet",
                )
            except BaseException:
                shutil.rmtree(tmp_phase_dir, ignore_errors=True)
                raise

        cache_events.append(
            {
                "phaseIndex": plan.phase_index,
                "phaseBucket": [int(plan.phase_bucket[0]), int(plan.phase_bucket[1])],
                "phaseKey": plan.phase_key,
                "priorKey": plan.prior_key,
                "status": cache_status,
                "connectors": [c.name for c in plan.connectors],
                "cacheDir": str(phase_dir),
            }
        )
        all_summaries.extend(res.connector_summaries)
        last_res = res
        last_phase_dir = phase_dir
        last_manifest = phase_manifest
        if not plan.is_last_phase:
            cur_base = _make_intermediate_base_snapshot(base, phase_dir, res)

    assert last_res is not None and last_phase_dir is not None and last_manifest is not None
    _materialize_verified_phase_to_output(last_phase_dir, last_manifest, output_dir)
    return EngineBuildResult(
        tables_dir=output_dir / "tables",
        source_specs=last_res.source_specs,
        connector_summaries=tuple(all_summaries),
        l1_holder_index_path=output_dir / "provenance/l1_holder_index.parquet",
        phase_cache_events=tuple(cache_events),
    )


def _run_connectors_single_phase(
    base: VerifiedBaseSnapshot,
    connectors: Sequence[ConnectorSpec],
    *,
    output_dir: Path,
    ledger: Ledger | LedgerIndex | Path,
    options: EngineOptions,
    input_pins: Mapping[str, ConnectorInputPin] | None = None,
    connector_input_pins: Mapping[str, Mapping[str, ConnectorInputPin]] | None = None,
) -> EngineBuildResult:
    """Execute one phase of already-validated declarative connectors against ``base``."""
    # ------------------------------------------------------------------
    # Stage 2: Extract + Pin Verification + Schema & Statutory Layer 1/2
    # ------------------------------------------------------------------
    # P2-2: exclude bulk IRS EO BMF roster digests so connectors can never cite them as provenance.
    irs_roster_base_shas = frozenset(
        spec["sha256"]
        for spec in base.manifest.source_specs
        if is_hex64(spec.get("sha256"))
        and (
            spec.get("system") in (irs_roster.ORGANIZATIONS, irs_roster.REGION_FILES)
            or spec.get("provenance") == irs_roster.PROVENANCE
        )
    )
    base_source_shas = frozenset(
        spec["sha256"]
        for spec in base.manifest.source_specs
        if is_hex64(spec.get("sha256")) and spec["sha256"] not in irs_roster_base_shas
    )
    with contextlib.ExitStack() as run_stack:
        spill_root = Path(run_stack.enter_context(tempfile.TemporaryDirectory(prefix="spicyentities-conn-spill-")))
        obs_files: list[Path] = []
        id_files: list[Path] = []
        rel_files: list[Path] = []
        lbl_files: list[Path] = []
        jq_files: list[Path] = []

        new_originals_rows: list[dict[str, Any]] = []
        new_acquisitions_rows: list[dict[str, Any]] = []
        new_source_specs: list[dict[str, Any]] = []
        seen_pin_shas: set[str] = set(base_source_shas)
        connector_summaries: list[dict[str, Any]] = []

        merged_global_pins, merged_per_connector_pins = _merge_input_pins(
            options, input_pins, connector_input_pins
        )

        with tempfile.TemporaryDirectory(prefix="spicyentities-connectors-") as run_scratch:
            run_scratch_path = Path(run_scratch)
            for conn_idx, connector in enumerate(connectors):
                conn_scratch = run_scratch_path / connector.name
                conn_scratch.mkdir(parents=True, exist_ok=True)
                resolved_pins = _resolve_connector_input_pins(
                    connector.name,
                    global_pins=merged_global_pins,
                    per_connector_pins=merged_per_connector_pins,
                )
                ctx = ConnectorContext(
                    as_of=options.as_of,
                    base_tables=base.tables,
                    scratch_dir=conn_scratch,
                    include_enclave_sources=options.include_enclave_sources,
                    allow_tier2_mint=options.allow_tier2_mint,
                    base_release_id=base.manifest.source_release_id,
                    base_lock_sha256=base.manifest.lock_sha256,
                    input_pins=resolved_pins,
                )
                output = connector.extract(ctx)
                if not isinstance(output, ConnectorOutput):
                    raise ConnectorEngineError(
                        f"Connector {connector.name!r}.extract() must return ConnectorOutput, "
                        f"got {type(output).__name__}"
                    )

                # Verify every declared input pin's bytes and SHA-256.
                conn_pin_shas: set[str] = set()
                for pin_idx, pin in enumerate(output.source_pins, start=1):
                    if not isinstance(pin, ConnectorInputPin):
                        raise ConnectorEngineError(
                            f"Connector {connector.name!r}: invalid source_pins entry {pin!r}"
                        )
                    actual_sha, byte_size = verify_input_pin(pin)
                    if pin.system in (irs_roster.ORGANIZATIONS, irs_roster.REGION_FILES) or actual_sha in irs_roster_base_shas:
                        raise StatutoryWallViolationError(
                            f"Connector {connector.name!r}: IRS EO BMF bulk roster source ({pin.system!r}) "
                            "cannot be pinned as identifier provenance"
                        )
                    conn_pin_shas.add(actual_sha)
                    observed_dt = datetime.fromisoformat(pin.observed_at).astimezone(UTC)
                    if actual_sha not in seen_pin_shas:
                        seen_pin_shas.add(actual_sha)
                        pin_path = Path(pin.path)
                        storage_loc = f"sources/{connector.name}-{pin.system}-{actual_sha[:12]}{pin_path.suffix}"
                        new_originals_rows.append({
                            "sha256": actual_sha,
                            "byte_size": byte_size,
                            "media_type": _media_type_for_path(pin_path),
                            "first_seen_at": observed_dt,
                            "storage_locator": storage_loc,
                        })
                        new_acquisitions_rows.append({
                            "acquisition_id": f"acq-conn-{connector.name}-{pin_idx:03d}-{actual_sha[:12]}",
                            "sha256": actual_sha,
                            "publisher_system": pin.system,
                            "source_url": pin.source_url,
                            "http_status": None,
                            "provenance": pin.provenance,
                            "publisher_date_text": None,
                            "fetched_at": observed_dt if pin.source_url else None,
                        })
                        spec_entry: dict[str, Any] = {
                            "system": pin.system,
                            "provenance": pin.provenance,
                            "path": storage_loc,
                            "sha256": actual_sha,
                            "observedAt": pin.observed_at,
                            "scope": pin.scope,
                        }
                        if pin.source_url is not None:
                            spec_entry["sourceUrl"] = pin.source_url
                        new_source_specs.append(spec_entry)

                # Run DuckDB contract & statutory Layer 1/2 gate on this connector's 5 Arrow tables.
                _validate_connector_output_duckdb(
                    connector,
                    output,
                    allowed_source_shas=base_source_shas | conn_pin_shas,
                    allow_tier2_mint=options.allow_tier2_mint,
                )

                for attr_name, bucket in (
                    ("entity_obs", obs_files),
                    ("id_claim", id_files),
                    ("rel_claim", rel_files),
                    ("label_claim", lbl_files),
                    ("judgement_or_queue", jq_files),
                ):
                    tbl = getattr(output, attr_name)
                    if tbl.num_rows > 0:
                        tagged = _with_tag_columns(
                            tbl,
                            connector_name=connector.name,
                            connector_version=connector.version,
                            export_tier=connector.export_tier,
                        )
                        spill_path = spill_root / f"{conn_idx:03d}_{attr_name}.parquet"
                        pq.write_table(tagged, spill_path, compression="zstd", row_group_size=65_536)
                        bucket.append(spill_path)
                        del tagged

                connector_summaries.append({
                    "name": connector.name,
                    "version": connector.version,
                    "export_tier": connector.export_tier,
                    "mint_tier": connector.mint_tier,
                    "lineage_entry_ref": connector.lineage_entry_ref,
                    "raw_visual_review_ticket": connector.raw_visual_review_ref.ticket_id,
                    "source_pins": len(output.source_pins),
                    "entity_obs_rows": output.entity_obs.num_rows,
                    "id_claim_rows": output.id_claim.num_rows,
                    "rel_claim_rows": output.rel_claim.num_rows,
                    "label_claim_rows": output.label_claim.num_rows,
                    "judgement_or_queue_rows": output.judgement_or_queue.num_rows,
                })
                del output
                pa.default_memory_pool().release_unused()
                gc.collect()

        # ------------------------------------------------------------------
        # Stage 3 & 4: DuckDB Two-Tier Resolution, Addendum #2 Conflict
        # Quarantine & Full L0/L1/L2/L3 Streaming Merge
        # ------------------------------------------------------------------
        as_of_sql = f"DATE {_sql_quote(options.as_of.isoformat())}"
        once_systems = once_per_entity_systems()
        once_in = _sql_in(once_systems) if once_systems else "''"
        mentions_in = _sql_in(tuple(sorted(MENTION_SYSTEMS)))
        witness_holds_in = _sql_in(WITNESS_REVISION_HOLDS) if WITNESS_REVISION_HOLDS else "''"
        pub_rel_types_in = _sql_in(tuple(sorted(RELATIONSHIP_AUDIENCE_RULES))) if RELATIONSHIP_AUDIENCE_RULES else "''"

        output_dir.parent.mkdir(parents=True, exist_ok=True)
        stage_dir = output_dir.parent / f".{output_dir.name}.{uuid4().hex[:10]}.tmp"
        stage_dir.mkdir(parents=True)
        duck_tmp_dir_path = run_stack.enter_context(tempfile.TemporaryDirectory(prefix="spicyentities-engine-duck-"))

        con = duckdb.connect(str(Path(duck_tmp_dir_path) / "engine.duckdb"), config={"threads": 3})
        try:
            con.execute("SET TimeZone = 'UTC'")
            con.execute("SET memory_limit = '6GB'")
            con.execute("SET preserve_insertion_order = false")
            con.execute(f"SET temp_directory = {_sql_quote(duck_tmp_dir_path)}")
            con.execute("SET max_temp_directory_size = '30GB'")
            flushed_aliases: set[str] = set()

            # Register base L0/L1/L2/L3 tables + l1_holder_index.
            _register_parquet(con, "base_originals", base.tables["original/originals"])
            _register_parquet(con, "base_acquisitions", base.tables["original/acquisitions"])
            _register_parquet(con, "base_claims", base.tables["source/bundle-identifier-claims"])
            _register_parquet(con, "base_mentions", base.tables["source/relationship-mentions"])
            _register_parquet(con, "base_people", base.tables["linked/people"])
            _register_parquet(con, "base_orgs", base.tables["linked/organizations"])
            _register_parquet(con, "base_identifiers", base.tables["linked/entity-identifiers"])
            _register_parquet(con, "base_matches", base.tables["linked/entity-matches"])
            _register_parquet(con, "base_labels", base.tables["linked/entity-labels"])
            _register_parquet(con, "base_relationships", base.tables["linked/entity-relationships"])
            _register_parquet(con, "base_judgements", base.tables["linked/entity-judgements"])
            _register_parquet(con, "base_redirects", base.tables["linked/entity-redirects"])
            _register_parquet(con, "base_review_queue", base.tables["linked/review-queue"])
            _register_parquet(con, "base_l1_holders", base.l1_holder_index)

            # Register spilled connector Parquet tables (zero multi-connector Arrow RAM pileup).
            _register_spilled_parquet_view(con, "conn_obs", obs_files, CONNECTOR_SCHEMAS["entity_obs"])
            _register_spilled_parquet_view(con, "conn_id", id_files, CONNECTOR_SCHEMAS["id_claim"])
            _register_spilled_parquet_view(con, "conn_rel", rel_files, CONNECTOR_SCHEMAS["rel_claim"])
            _register_spilled_parquet_view(con, "conn_lbl", lbl_files, CONNECTOR_SCHEMAS["label_claim"])
            _register_spilled_parquet_view(con, "conn_jq", jq_files, CONNECTOR_SCHEMAS["judgement_or_queue"])

            # Base anchor resolution (1-hop redirect aware).
            con.execute(
                """
                CREATE TEMP VIEW base_anchor_res AS
                SELECT
                    i.entity_kind,
                    i.source_system,
                    i.source_identifier,
                    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id
                FROM base_identifiers AS i
                LEFT JOIN base_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
                """
            )

            # Normalize connector review_queue rows and connector judgements BEFORE entity minting & claim resolution
            # so open holds and active negatives protect both new entity_obs anchors and id_claim assignments (P1-3).
            con.execute(
                """
                CREATE TEMP TABLE conn_queue_norm AS
                SELECT
                    'rq-' || substr(sha256(concat_ws('|',
                        category,
                        entity_kind,
                        left_source_system,
                        left_source_identifier,
                        COALESCE(right_source_system, 'None'),
                        COALESCE(right_source_identifier, 'None'),
                        method_version,
                        locator
                    )), 1, 16) AS queue_id,
                    category,
                    reason,
                    entity_kind,
                    left_source_system,
                    left_source_identifier,
                    right_source_system,
                    right_source_identifier,
                    verdict_or_proposed AS proposed,
                    evidence_grade,
                    method_version,
                    locator,
                    rationale_or_detail AS detail,
                    source_sha256,
                    disposition,
                    ruling
                FROM conn_jq
                WHERE record_kind = 'review_queue'
                """
            )

            con.execute(
                f"""
                CREATE TEMP TABLE conn_judgements_norm AS
                WITH ordered AS (
                    SELECT
                        entity_kind,
                        CASE WHEN (left_source_system < right_source_system)
                               OR (left_source_system = right_source_system AND left_source_identifier < right_source_identifier)
                             THEN left_source_system ELSE right_source_system END AS ls,
                        CASE WHEN (left_source_system < right_source_system)
                               OR (left_source_system = right_source_system AND left_source_identifier < right_source_identifier)
                             THEN left_source_identifier ELSE right_source_identifier END AS li,
                        CASE WHEN (left_source_system < right_source_system)
                               OR (left_source_system = right_source_system AND left_source_identifier < right_source_identifier)
                             THEN right_source_system ELSE left_source_system END AS rs,
                        CASE WHEN (left_source_system < right_source_system)
                               OR (left_source_system = right_source_system AND left_source_identifier < right_source_identifier)
                             THEN right_source_identifier ELSE left_source_identifier END AS ri,
                        verdict_or_proposed AS judgement,
                        evidence_grade,
                        method_version,
                        actor,
                        created_at,
                        retracted_at,
                        rationale_or_detail AS rationale,
                        CASE WHEN _export_tier = 'enclave_only' THEN 'internal_evidence_only' ELSE audience END AS requested_audience,
                        locator,
                        source_sha256,
                        _connector_name
                    FROM conn_jq
                    WHERE record_kind = 'judgement'
                )
                SELECT
                    'jdg-' || substr(sha256(
                        entity_kind || '|' || ls || '|' || li || '|' || rs || '|' || ri || '|' || {_created_at_iso_sql('created_at')}
                    ), 1, 16) AS judgement_id,
                    entity_kind,
                    ls AS left_source_system,
                    li AS left_source_identifier,
                    rs AS right_source_system,
                    ri AS right_source_identifier,
                    judgement,
                    evidence_grade,
                    method_version,
                    actor,
                    created_at,
                    retracted_at,
                    rationale,
                    requested_audience,
                    locator,
                    source_sha256,
                    _connector_name
                FROM ordered
                """
            )

            # Enforce semantic verdict immutability on existing base judgements (guard:judgement-history-preserved).
            verdict_same = " AND ".join(
                f"(c.{col} IS NOT DISTINCT FROM p.{col})" for col in IMMUTABLE_VERDICT_COLUMNS
            )
            immut_violations = con.execute(
                f"""
                SELECT COUNT(*) FROM base_judgements AS p
                JOIN conn_judgements_norm AS c ON c.judgement_id = p.judgement_id
                WHERE NOT ({verdict_same})
                   OR {_grade_rank_sql('c.evidence_grade')} > {_grade_rank_sql('p.evidence_grade')}
                   OR NOT (p.retracted_at IS NULL OR (c.retracted_at IS NOT DISTINCT FROM p.retracted_at))
                """
            ).fetchone()[0]
            if immut_violations:
                raise ConnectorEngineError(
                    f"Connector judgement violates semantic verdict immutability on {immut_violations} existing judgement(s)"
                )

            # All open held identity/identifier review-queue keys (both base AND incoming connector review_queue rows),
            # excluding ONLY explicit non-identity edge/date/cycle/disclosure categories (fail-closed on category allowlist).
            non_id_cats_in = ", ".join(_sql_quote(c) for c in sorted(_NON_IDENTITY_HOLD_CATEGORIES))
            obs_exempt_cats_in = ", ".join(_sql_quote(c) for c in sorted(_OBS_MINT_EXEMPT_HOLD_CATEGORIES))
            con.execute(
                f"""
                CREATE TEMP VIEW open_held_keys AS
                WITH open_q AS (
                    SELECT entity_kind, left_source_system, left_source_identifier, right_source_system, right_source_identifier
                    FROM base_review_queue
                    WHERE disposition = 'held'
                      AND COALESCE(category, '') NOT IN ({non_id_cats_in})
                    UNION ALL
                    SELECT entity_kind, left_source_system, left_source_identifier, right_source_system, right_source_identifier
                    FROM conn_queue_norm
                    WHERE disposition = 'held'
                      AND COALESCE(category, '') NOT IN ({non_id_cats_in})
                )
                SELECT DISTINCT entity_kind, left_source_system AS source_system, left_source_identifier AS source_identifier
                FROM open_q
                UNION
                SELECT DISTINCT entity_kind, right_source_system AS source_system, right_source_identifier AS source_identifier
                FROM open_q
                WHERE right_source_system IS NOT NULL AND right_source_identifier IS NOT NULL
                """
            )
            con.execute(
                f"""
                CREATE TEMP VIEW open_held_obs_keys AS
                WITH open_q AS (
                    SELECT entity_kind, left_source_system, left_source_identifier, right_source_system, right_source_identifier
                    FROM base_review_queue
                    WHERE disposition = 'held'
                      AND COALESCE(category, '') NOT IN ({obs_exempt_cats_in})
                    UNION ALL
                    SELECT entity_kind, left_source_system, left_source_identifier, right_source_system, right_source_identifier
                    FROM conn_queue_norm
                    WHERE disposition = 'held'
                      AND COALESCE(category, '') NOT IN ({obs_exempt_cats_in})
                )
                SELECT DISTINCT entity_kind, left_source_system AS source_system, left_source_identifier AS source_identifier
                FROM open_q
                UNION
                SELECT DISTINCT entity_kind, right_source_system AS source_system, right_source_identifier AS source_identifier
                FROM open_q
                WHERE right_source_system IS NOT NULL AND right_source_identifier IS NOT NULL
                """
            )

            # All unretracted negative judgement pairs (symmetric) from base + incoming connectors.
            con.execute(
                """
                CREATE TEMP VIEW active_negatives AS
                WITH raw_neg AS (
                    SELECT entity_kind, left_source_system, left_source_identifier, right_source_system, right_source_identifier
                    FROM base_judgements WHERE retracted_at IS NULL AND judgement = 'negative'
                    UNION ALL
                    SELECT entity_kind, left_source_system, left_source_identifier, right_source_system, right_source_identifier
                    FROM conn_judgements_norm WHERE retracted_at IS NULL AND judgement = 'negative'
                )
                SELECT DISTINCT entity_kind,
                       left_source_system AS src_system, left_source_identifier AS src_identifier,
                       right_source_system AS opp_system, right_source_identifier AS opp_identifier
                FROM raw_neg
                UNION
                SELECT DISTINCT entity_kind,
                       right_source_system AS src_system, right_source_identifier AS src_identifier,
                       left_source_system AS opp_system, left_source_identifier AS opp_identifier
                FROM raw_neg
                """
            )

            # Check conflicting duplicate entity_obs rows across connectors for the same anchor.
            # Disagreements on mint_tier, canonical_name, effective audience, any person primary_role,
            # or sec_reporting_trust classification are hard conflicts; multiple connectors observing
            # the same organization with identical mint_tier, canonical_name, and effective audience
            # may carry distinct descriptive org_kind labels and resolve deterministically.
            obs_conflict = con.execute(
                """
                SELECT COUNT(*) FROM (
                    SELECT entity_kind, anchor_system, anchor_identifier
                    FROM conn_obs
                    GROUP BY entity_kind, anchor_system, anchor_identifier
                    HAVING MIN(mint_tier) <> MAX(mint_tier)
                        OR MIN(canonical_name) <> MAX(canonical_name)
                        OR MIN(CASE WHEN _export_tier = 'enclave_only' THEN 'internal_evidence_only' ELSE audience END)
                           <> MAX(CASE WHEN _export_tier = 'enclave_only' THEN 'internal_evidence_only' ELSE audience END)
                        OR (entity_kind = 'person' AND MIN(role_or_kind) <> MAX(role_or_kind))
                        OR (BOOL_OR(role_or_kind = 'sec_reporting_trust') AND MIN(role_or_kind) <> MAX(role_or_kind))
                )
                """
            ).fetchone()[0]
            if obs_conflict:
                raise ConnectorEngineError(
                    f"Conflicting entity_obs definitions across connectors for {obs_conflict} anchor(s)"
                )

            # Deduplicate distinct entity_obs anchors using out-of-core spillable scalar MIN(struct)
            # instead of unspillable QUALIFY ROW_NUMBER() window buffers on 10M+ rows.
            con.execute(
                """
                CREATE TABLE _obs_keyed AS
                SELECT
                    ROW_NUMBER() OVER () AS _rn,
                    CASE
                        WHEN role_or_kind IN ('usaspending_parent_unregistered', 'unregistered_organization') THEN 1
                        ELSE 0
                    END AS _kind_prio,
                    entity_kind,
                    anchor_system,
                    anchor_identifier,
                    canonical_name,
                    normalized_name,
                    role_or_kind,
                    parent_anchor_system,
                    parent_anchor_identifier,
                    state,
                    country,
                    birth_year,
                    status,
                    CASE WHEN _export_tier = 'enclave_only' THEN 'internal_evidence_only' ELSE audience END AS audience,
                    mint_tier,
                    source_sha256,
                    evidence_locator,
                    _connector_name,
                    _connector_version,
                    _export_tier,
                    obs_key
                FROM conn_obs
                """
            )
            con.execute(
                """
                CREATE TABLE _obs_winners AS
                SELECT MIN(struct_pack(kp := _kind_prio, cn := _connector_name, ok := obs_key, rn := _rn)).rn AS win_rn
                FROM _obs_keyed
                GROUP BY entity_kind, anchor_system, anchor_identifier
                """
            )
            con.execute(
                """
                CREATE TABLE dedup_obs AS
                SELECT
                    k.entity_kind,
                    k.anchor_system,
                    k.anchor_identifier,
                    k.canonical_name,
                    k.normalized_name,
                    k.role_or_kind,
                    k.parent_anchor_system,
                    k.parent_anchor_identifier,
                    k.state,
                    k.country,
                    k.birth_year,
                    k.status,
                    k.audience,
                    k.mint_tier,
                    k.source_sha256,
                    k.evidence_locator,
                    k._connector_name,
                    k._connector_version,
                    k._export_tier
                FROM _obs_keyed AS k
                JOIN _obs_winners AS w ON w.win_rn = k._rn
                """
            )
            con.execute("DROP TABLE _obs_winners")
            con.execute("DROP TABLE _obs_keyed")

            # P1-3(b): Quarantine new entity_obs anchors present in open_held_obs_keys OR contested by a competing id_claim.
            con.execute(
                """
                CREATE TABLE obs_blocked_new AS
                SELECT
                    o.*,
                    CASE
                        WHEN oh.source_identifier IS NOT NULL
                            THEN 'open held review_queue row blocks minting new entity_obs anchor'
                        WHEN EXISTS (
                            SELECT 1 FROM conn_id AS c
                            WHERE c.entity_kind = o.entity_kind
                              AND c.source_system = o.anchor_system
                              AND c.source_identifier = o.anchor_identifier
                              AND (c.anchor_system <> o.anchor_system OR c.anchor_identifier <> o.anchor_identifier)
                        )
                            THEN 'entity_obs anchor contested by competing id_claim targeting another anchor'
                        ELSE NULL
                    END AS block_reason
                FROM dedup_obs AS o
                LEFT JOIN base_anchor_res AS b
                  ON b.entity_kind = o.entity_kind
                 AND b.source_system = o.anchor_system
                 AND b.source_identifier = o.anchor_identifier
                LEFT JOIN open_held_obs_keys AS oh
                  ON oh.entity_kind = o.entity_kind
                 AND oh.source_system = o.anchor_system
                 AND oh.source_identifier = o.anchor_identifier
                WHERE b.entity_id IS NULL
                """
            )
            con.execute("DROP TABLE dedup_obs")
            con.execute(
                """
                CREATE TEMP TABLE blocked_obs_keys AS
                SELECT DISTINCT entity_kind, anchor_system, anchor_identifier
                FROM obs_blocked_new
                WHERE block_reason IS NOT NULL
                """
            )

            con.execute(
                f"""
                CREATE TEMP TABLE quarantined_obs_queue AS
                SELECT
                    'rq-' || substr(sha256(concat_ws('|',
                        {_sql_quote(_CONFLICT_CATEGORY)},
                        o.entity_kind,
                        o.anchor_system,
                        o.anchor_identifier,
                        'None',
                        'None',
                        o._connector_name || '@' || o._connector_version,
                        o.evidence_locator
                    )), 1, 16) AS queue_id,
                    {_sql_quote(_CONFLICT_CATEGORY)} AS category,
                    o.block_reason AS reason,
                    o.entity_kind,
                    o.anchor_system AS left_source_system,
                    o.anchor_identifier AS left_source_identifier,
                    CAST(NULL AS VARCHAR) AS right_source_system,
                    CAST(NULL AS VARCHAR) AS right_source_identifier,
                    'identifier' AS proposed,
                    CAST(NULL AS VARCHAR) AS evidence_grade,
                    o._connector_name || '@' || o._connector_version AS method_version,
                    o.evidence_locator AS locator,
                    'entity_obs=' || o.canonical_name || '; mint_tier=' || o.mint_tier AS detail,
                    o.source_sha256,
                    'held' AS disposition,
                    {_sql_quote(_CONFLICT_RULING)} AS ruling
                FROM obs_blocked_new AS o
                WHERE o.block_reason IS NOT NULL
                QUALIFY ROW_NUMBER() OVER (PARTITION BY queue_id ORDER BY o.evidence_locator ASC) = 1
                """
            )

            # Separate unblocked new anchors into Tier-1 (lookup in read-only ledger) vs Tier-2 (mint_reference_id).
            new_tier1_rows = con.execute(
                """
                SELECT entity_kind, anchor_system, anchor_identifier
                FROM obs_blocked_new
                WHERE block_reason IS NULL AND mint_tier = 'tier1_minted'
                ORDER BY entity_kind, anchor_system, anchor_identifier
                """
            ).fetchall()
            new_tier1_anchors: list[Anchor] = [(k, s, i) for k, s, i in new_tier1_rows]
            resolved_tier1 = _lookup_tier1_anchors(ledger, new_tier1_anchors)
            missing_tier1 = [a for a in new_tier1_anchors if a not in resolved_tier1]
            if missing_tier1:
                raise UnissuedAnchorError(missing_tier1)

            # Stream Tier-2 reference ID minting in bounded 65K batches directly to Parquet (zero multi-million Python dict RAM!).
            anchor_schema = pa.schema([
                pa.field("entity_kind", pa.string(), nullable=False),
                pa.field("source_system", pa.string(), nullable=False),
                pa.field("source_identifier", pa.string(), nullable=False),
                pa.field("entity_id", pa.string(), nullable=False),
            ])
            minted_anchors_pq = Path(duck_tmp_dir_path) / "newly_minted_anchors.parquet"
            with pq.ParquetWriter(minted_anchors_pq, anchor_schema, compression="zstd") as awriter:
                if resolved_tier1:
                    t1_items = list(resolved_tier1.items())
                    awriter.write_table(
                        pa.table({
                            "entity_kind": pa.array([a[0] for a, _ in t1_items], type=pa.string()),
                            "source_system": pa.array([a[1] for a, _ in t1_items], type=pa.string()),
                            "source_identifier": pa.array([a[2] for a, _ in t1_items], type=pa.string()),
                            "entity_id": pa.array([eid for _, eid in t1_items], type=pa.string()),
                        }, schema=anchor_schema)
                    )
                t2_reader = con.execute(
                    """
                    SELECT entity_kind, anchor_system, anchor_identifier
                    FROM obs_blocked_new
                    WHERE block_reason IS NULL AND mint_tier = 'tier2_ref'
                    """
                ).to_arrow_reader(batch_size=65_536)
                wrote_any = bool(resolved_tier1)
                for batch in t2_reader:
                    if batch.num_rows == 0:
                        continue
                    ks = batch.column(0).to_pylist()
                    ss = batch.column(1).to_pylist()
                    ids = batch.column(2).to_pylist()
                    eids = mint_reference_ids_batch(ks, ss, ids)
                    awriter.write_table(
                        pa.table({
                            "entity_kind": pa.array(ks, type=pa.string()),
                            "source_system": pa.array(ss, type=pa.string()),
                            "source_identifier": pa.array(ids, type=pa.string()),
                            "entity_id": pa.array(eids, type=pa.string()),
                        }, schema=anchor_schema)
                    )
                    wrote_any = True
                if not wrote_any:
                    awriter.write_table(anchor_schema.empty_table())
            con.execute(
                f"CREATE TEMP VIEW newly_minted_anchors AS SELECT * FROM read_parquet({_sql_quote(str(minted_anchors_pq))})"
            )

            # Unified anchor -> entity_id table across base + newly resolved entity_obs.
            con.execute(
                """
                CREATE TEMP VIEW all_anchor_res AS
                SELECT entity_kind, source_system, source_identifier, entity_id FROM base_anchor_res
                UNION ALL
                SELECT entity_kind, source_system, source_identifier, entity_id FROM newly_minted_anchors
                """
            )

            # Resolve unblocked new entity_obs rows (only anchors NOT already in base_anchor_res become new spine entities).
            # Semi-join parent lookup strictly to referenced parent anchors so 20M+ org builds
            # never materialize an unfiltered 22M-row hash table for parent_org_id resolution.
            con.execute(
                """
                CREATE TABLE new_entities AS
                WITH needed_parents AS (
                    SELECT DISTINCT
                        parent_anchor_system AS source_system,
                        parent_anchor_identifier AS source_identifier
                    FROM obs_blocked_new
                    WHERE block_reason IS NULL
                      AND parent_anchor_system IS NOT NULL
                      AND parent_anchor_identifier IS NOT NULL
                ),
                scoped_parents AS (
                    SELECT a.source_system, a.source_identifier, a.entity_id
                    FROM all_anchor_res AS a
                    SEMI JOIN needed_parents AS np
                      ON np.source_system = a.source_system
                     AND np.source_identifier = a.source_identifier
                    WHERE a.entity_kind = 'organization'
                )
                SELECT
                    m.entity_id,
                    o.entity_kind,
                    o.anchor_system,
                    o.anchor_identifier,
                    o.canonical_name,
                    o.normalized_name,
                    o.role_or_kind,
                    o.parent_anchor_system,
                    o.parent_anchor_identifier,
                    p.entity_id AS parent_org_id,
                    o.state,
                    o.country,
                    o.birth_year,
                    o.status,
                    o.audience,
                    o.mint_tier,
                    o.source_sha256,
                    o.evidence_locator,
                    o._connector_name,
                    o._connector_version
                FROM obs_blocked_new AS o
                JOIN newly_minted_anchors AS m
                  ON m.entity_kind = o.entity_kind
                 AND m.source_system = o.anchor_system
                 AND m.source_identifier = o.anchor_identifier
                LEFT JOIN scoped_parents AS p
                  ON p.source_system = o.parent_anchor_system
                 AND p.source_identifier = o.parent_anchor_identifier
                WHERE o.block_reason IS NULL
                """
            )
            con.execute("DROP TABLE obs_blocked_new")
            con.execute("CHECKPOINT")

            # Validate parent_anchor resolution and acyclicity.
            bad_parents = con.execute(
                "SELECT COUNT(*) FROM new_entities WHERE parent_anchor_system IS NOT NULL AND parent_org_id IS NULL"
            ).fetchone()[0]
            if bad_parents:
                raise ConnectorEngineError(
                    f"{bad_parents} new organization entity_obs row(s) reference an unresolved parent_anchor"
                )

            # Combined entity spine view (people + organizations, base + new).
            con.execute(
                """
                CREATE TEMP TABLE merged_people AS
                SELECT person_id, canonical_name, normalized_name, birth_year, primary_role, status, audience
                FROM base_people
                UNION ALL
                SELECT
                    entity_id AS person_id,
                    canonical_name,
                    normalized_name,
                    birth_year,
                    role_or_kind AS primary_role,
                    status,
                    audience
                FROM new_entities
                WHERE entity_kind = 'person'
                  AND entity_id NOT IN (SELECT person_id FROM base_people)
                """
            )
            legislative_slugs = tuple(sorted(_seed_data.LEGISLATIVE_BODY_AGENCY_SLUGS))
            if legislative_slugs:
                legislative_slugs_in = _sql_in(legislative_slugs)
                base_orgs_select = f"""
                WITH legislative_body_base_ids AS (
                    SELECT DISTINCT entity_id
                    FROM base_anchor_res
                    WHERE entity_kind = 'organization'
                      AND source_system = 'federal_agencies'
                      AND source_identifier IN ({legislative_slugs_in})
                )
                SELECT
                    b.org_id,
                    b.canonical_name,
                    CASE
                        WHEN b.org_kind = 'federal_agency' AND lb.entity_id IS NOT NULL
                            THEN 'legislative_body'
                        ELSE b.org_kind
                    END AS org_kind,
                    b.parent_org_id,
                    b.state,
                    b.country,
                    b.status,
                    b.audience
                FROM base_orgs AS b
                LEFT JOIN legislative_body_base_ids AS lb ON lb.entity_id = b.org_id
                """
            else:
                base_orgs_select = """
                SELECT org_id, canonical_name, org_kind, parent_org_id, state, country, status, audience
                FROM base_orgs
                """
            con.execute(
                f"""
                CREATE TABLE merged_orgs AS
                {base_orgs_select}
                UNION ALL
                SELECT
                    entity_id AS org_id,
                    canonical_name,
                    role_or_kind AS org_kind,
                    parent_org_id,
                    state,
                    country,
                    status,
                    audience
                FROM new_entities
                WHERE entity_kind = 'organization'
                  AND entity_id NOT IN (SELECT org_id FROM base_orgs)
                """
            )

            # Check parent hierarchy acyclicity on merged_orgs.
            parent_cycles = con.execute(
                """
                WITH RECURSIVE up(org_id, ancestor, depth) AS (
                    SELECT org_id, parent_org_id, 1 FROM merged_orgs WHERE parent_org_id IS NOT NULL
                    UNION ALL
                    SELECT up.org_id, o.parent_org_id, up.depth + 1
                    FROM up
                    JOIN merged_orgs AS o ON o.org_id = up.ancestor
                    WHERE o.parent_org_id IS NOT NULL AND up.depth < 64
                )
                SELECT COUNT(DISTINCT org_id) FROM up WHERE org_id = ancestor OR depth >= 64
                """
            ).fetchone()[0]
            if parent_cycles:
                raise ConnectorEngineError(f"Organization parent_org_id cycle detected ({parent_cycles} org(s))")

            con.execute(
                """
                CREATE TEMP VIEW merged_spine AS
                SELECT 'person' AS entity_kind, person_id AS entity_id, status, audience, canonical_name FROM merged_people
                UNION ALL
                SELECT 'organization' AS entity_kind, org_id AS entity_id, status, audience, canonical_name FROM merged_orgs
                """
            )

            # ------------------------------------------------------------------
            # Stage 4A: Addendum #2 — Identifier Claim Resolution & Fail-Closed
            # Quarantine (NO grade-based multi-target tie-breaking!)
            # ------------------------------------------------------------------
            # P1-3(b): join all_anchor_res (not base_anchor_res) so both existing base owners AND
            # newly minted entity_obs anchors participate in multi-target conflict detection.
            # Semi-join all_anchor_res strictly to keys referenced in conn_id to bound RAM at 22M+ anchors.
            con.execute(
                f"""
                CREATE TEMP TABLE id_claim_candidates AS
                WITH needed_id_keys AS (
                    SELECT DISTINCT entity_kind, anchor_system AS source_system, anchor_identifier AS source_identifier
                    FROM conn_id
                    UNION
                    SELECT DISTINCT entity_kind, source_system, source_identifier
                    FROM conn_id
                ),
                scoped_anchors AS (
                    SELECT ar.entity_kind, ar.source_system, ar.source_identifier, ar.entity_id
                    FROM all_anchor_res AS ar
                    SEMI JOIN needed_id_keys AS nk
                      ON nk.entity_kind = ar.entity_kind
                     AND nk.source_system = ar.source_system
                     AND nk.source_identifier = ar.source_identifier
                )
                SELECT
                    c.entity_kind,
                    c.anchor_system,
                    c.anchor_identifier,
                    c.source_system,
                    c.source_identifier,
                    c.is_primary,
                    c.valid_from,
                    c.valid_through,
                    CASE WHEN c._export_tier = 'enclave_only' THEN 'internal_evidence_only' ELSE c.audience END AS requested_audience,
                    c.evidence_grade,
                    {_grade_rank_sql('c.evidence_grade')} AS grade_rank,
                    c.method_version,
                    c.source_sha256,
                    c.evidence_locator,
                    c._connector_name,
                    a.entity_id AS target_id,
                    b.entity_id AS existing_owner_id
                FROM conn_id AS c
                LEFT JOIN scoped_anchors AS a
                  ON a.entity_kind = c.entity_kind
                 AND a.source_system = c.anchor_system
                 AND a.source_identifier = c.anchor_identifier
                LEFT JOIN scoped_anchors AS b
                  ON b.entity_kind = c.entity_kind
                 AND b.source_system = c.source_system
                 AND b.source_identifier = c.source_identifier
                """
            )

            # Evaluate EVERY key K = (entity_kind, source_system, source_identifier) fail-closed!
            con.execute(
                f"""
                CREATE TEMP TABLE id_claim_key_status AS
                WITH key_targets AS (
                    -- All candidate target_ids from active connector claims for key K
                    SELECT entity_kind, source_system, source_identifier, target_id
                    FROM id_claim_candidates
                    WHERE target_id IS NOT NULL
                    UNION
                    -- Existing owner (base OR newly minted entity_obs) of key K participates in conflict detection!
                    SELECT entity_kind, source_system, source_identifier, existing_owner_id AS target_id
                    FROM id_claim_candidates
                    WHERE existing_owner_id IS NOT NULL
                    UNION
                    -- Contested new entity_obs anchor also counts as a competing target for K (P1-3b)!
                    SELECT
                        entity_kind,
                        anchor_system AS source_system,
                        anchor_identifier AS source_identifier,
                        'obs_contested:' || entity_kind || ':' || anchor_system || ':' || anchor_identifier AS target_id
                    FROM blocked_obs_keys
                ),
                target_counts AS (
                    SELECT
                        c.entity_kind,
                        c.source_system,
                        c.source_identifier,
                        COUNT(*) FILTER (WHERE c.target_id IS NULL) AS unresolved_count,
                        (SELECT COUNT(DISTINCT kt.target_id)
                         FROM key_targets AS kt
                         WHERE kt.entity_kind = c.entity_kind
                           AND kt.source_system = c.source_system
                           AND kt.source_identifier = c.source_identifier) AS distinct_target_count,
                        (SELECT MIN(kt.target_id)
                         FROM key_targets AS kt
                         WHERE kt.entity_kind = c.entity_kind
                           AND kt.source_system = c.source_system
                           AND kt.source_identifier = c.source_identifier) AS single_target_id,
                        (SELECT string_agg(DISTINCT kt.target_id, ', ' ORDER BY kt.target_id)
                         FROM key_targets AS kt
                         WHERE kt.entity_kind = c.entity_kind
                           AND kt.source_system = c.source_system
                           AND kt.source_identifier = c.source_identifier) AS all_targets_csv
                    FROM id_claim_candidates AS c
                    GROUP BY c.entity_kind, c.source_system, c.source_identifier
                ),
                -- P1-3(a): Detect unretracted negative judgements between K and ANY identifier of any candidate
                -- target_id (in all_anchor_res OR another same-batch id_claim_candidates row targeting the same entity!).
                neg_hits AS (
                    SELECT DISTINCT
                        c.entity_kind,
                        c.source_system,
                        c.source_identifier
                    FROM id_claim_candidates AS c
                    JOIN active_negatives AS n
                      ON n.entity_kind = c.entity_kind
                     AND n.src_system = c.source_system
                     AND n.src_identifier = c.source_identifier
                    JOIN all_anchor_res AS opp
                      ON opp.entity_kind = n.entity_kind
                     AND opp.source_system = n.opp_system
                     AND opp.source_identifier = n.opp_identifier
                    WHERE c.target_id IS NOT NULL AND opp.entity_id = c.target_id
                    UNION
                    SELECT DISTINCT
                        c1.entity_kind,
                        c1.source_system,
                        c1.source_identifier
                    FROM id_claim_candidates AS c1
                    JOIN id_claim_candidates AS c2
                      ON c2.entity_kind = c1.entity_kind
                     AND c2.target_id = c1.target_id
                     AND (c2.source_system <> c1.source_system OR c2.source_identifier <> c1.source_identifier)
                    JOIN active_negatives AS n
                      ON n.entity_kind = c1.entity_kind
                     AND n.src_system = c1.source_system
                     AND n.src_identifier = c1.source_identifier
                     AND n.opp_system = c2.source_system
                     AND n.opp_identifier = c2.source_identifier
                    WHERE c1.target_id IS NOT NULL
                ),
                -- Only keys passing the 4 primary Addendum #2 checks compete for a target's once_per_entity slot
                -- (quarantined multi-target / unresolved / held / negative claims must never poison a valid claim!).
                prelim_eligible_keys AS (
                    SELECT
                        tc.entity_kind,
                        tc.source_system,
                        tc.source_identifier,
                        tc.single_target_id AS target_id
                    FROM target_counts AS tc
                    LEFT JOIN open_held_keys AS oh
                      ON oh.entity_kind = tc.entity_kind
                     AND oh.source_system = tc.source_system
                     AND oh.source_identifier = tc.source_identifier
                    LEFT JOIN neg_hits AS nh
                      ON nh.entity_kind = tc.entity_kind
                     AND nh.source_system = tc.source_system
                     AND nh.source_identifier = tc.source_identifier
                    WHERE tc.distinct_target_count = 1
                      AND tc.unresolved_count = 0
                      AND oh.source_identifier IS NULL
                      AND nh.source_identifier IS NULL
                ),
                prelim_intervals AS (
                    SELECT
                        p.entity_kind,
                        p.source_system,
                        p.source_identifier,
                        p.target_id,
                        MIN(COALESCE(c.valid_from, DATE '0001-01-01')) AS eff_from,
                        MAX(COALESCE(c.valid_through, DATE '9999-12-31')) AS eff_through
                    FROM prelim_eligible_keys AS p
                    JOIN id_claim_candidates AS c
                      ON c.entity_kind = p.entity_kind
                     AND c.source_system = p.source_system
                     AND c.source_identifier = p.source_identifier
                    WHERE p.source_system IN ({once_in})
                    GROUP BY p.entity_kind, p.source_system, p.source_identifier, p.target_id
                ),
                batch_once_multi AS (
                    SELECT DISTINCT a.entity_kind, a.source_system, a.source_identifier
                    FROM prelim_intervals AS a
                    JOIN prelim_intervals AS b
                      ON b.entity_kind = a.entity_kind
                     AND b.source_system = a.source_system
                     AND b.target_id = a.target_id
                     AND b.source_identifier <> a.source_identifier
                    WHERE a.eff_through >= b.eff_from
                      AND b.eff_through >= a.eff_from
                ),
                once_hits AS (
                    SELECT DISTINCT c.entity_kind, c.source_system, c.source_identifier
                    FROM id_claim_candidates AS c
                    WHERE c.target_id IS NOT NULL
                      AND c.source_system IN ({once_in})
                      AND (
                        EXISTS (
                            SELECT 1 FROM base_identifiers AS bi
                            LEFT JOIN base_redirects AS br ON br.superseded_id = COALESCE(bi.person_id, bi.org_id)
                            WHERE bi.entity_kind = c.entity_kind
                              AND bi.source_system = c.source_system
                              AND COALESCE(br.current_id, COALESCE(bi.person_id, bi.org_id)) = c.target_id
                              AND bi.source_identifier <> c.source_identifier
                              AND COALESCE(bi.valid_through, DATE '9999-12-31') >= COALESCE(c.valid_from, DATE '0001-01-01')
                              AND COALESCE(c.valid_through, DATE '9999-12-31') >= COALESCE(bi.valid_from, DATE '0001-01-01')
                        )
                        OR EXISTS (
                            SELECT 1 FROM new_entities AS ne
                            WHERE ne.entity_kind = c.entity_kind
                              AND ne.entity_id = c.target_id
                              AND ne.anchor_system = c.source_system
                              AND ne.anchor_identifier <> c.source_identifier
                        )
                        OR EXISTS (
                            SELECT 1 FROM batch_once_multi AS bm
                            WHERE bm.entity_kind = c.entity_kind
                              AND bm.source_system = c.source_system
                              AND bm.source_identifier = c.source_identifier
                        )
                      )
                ),
                -- Non-current target entity check (guard:index-names-current-entities): current identifiers at as_of
                -- cannot be attached to split/withdrawn/merged entities.
                noncurrent_hits AS (
                    SELECT DISTINCT c.entity_kind, c.source_system, c.source_identifier
                    FROM id_claim_candidates AS c
                    JOIN merged_spine AS s ON s.entity_kind = c.entity_kind AND s.entity_id = c.target_id
                    WHERE c.target_id IS NOT NULL
                      AND s.status NOT IN ('active', 'inactive')
                      AND (c.valid_from IS NULL OR c.valid_from <= {as_of_sql})
                      AND (c.valid_through IS NULL OR c.valid_through >= {as_of_sql})
                )
                SELECT
                    tc.entity_kind,
                    tc.source_system,
                    tc.source_identifier,
                    tc.unresolved_count,
                    tc.distinct_target_count,
                    tc.single_target_id,
                    tc.all_targets_csv,
                    (oh.source_identifier IS NOT NULL) AS has_open_hold,
                    (nh.source_identifier IS NOT NULL) AS has_negative,
                    (och.source_identifier IS NOT NULL) AS has_once_conflict,
                    CASE
                        WHEN tc.distinct_target_count > 1
                            THEN 'multi-target positive claim conflict (REF-035 evidence_grade never breaks ties across distinct targets)'
                        WHEN tc.unresolved_count > 0
                            THEN 'unresolved anchor present in positive claim set for key'
                        WHEN oh.source_identifier IS NOT NULL
                            THEN 'open held review_queue row blocks auto-assignment'
                        WHEN nh.source_identifier IS NOT NULL
                            THEN 'unretracted negative judgement targets candidate entity'
                        WHEN och.source_identifier IS NOT NULL
                            THEN 'once_per_entity conflict on target entity'
                        WHEN nch.source_identifier IS NOT NULL
                            THEN 'current identifier cannot be assigned to non-current entity'
                        ELSE NULL
                    END AS quarantine_reason
                FROM target_counts AS tc
                LEFT JOIN open_held_keys AS oh
                  ON oh.entity_kind = tc.entity_kind
                 AND oh.source_system = tc.source_system
                 AND oh.source_identifier = tc.source_identifier
                LEFT JOIN neg_hits AS nh
                  ON nh.entity_kind = tc.entity_kind
                 AND nh.source_system = tc.source_system
                 AND nh.source_identifier = tc.source_identifier
                LEFT JOIN once_hits AS och
                  ON och.entity_kind = tc.entity_kind
                 AND och.source_system = tc.source_system
                 AND och.source_identifier = tc.source_identifier
                LEFT JOIN noncurrent_hits AS nch
                  ON nch.entity_kind = tc.entity_kind
                 AND nch.source_system = tc.source_system
                 AND nch.source_identifier = tc.source_identifier
                """
            )

            # Admitted id_claims: ONLY keys where quarantine_reason IS NULL (single unambiguous target,
            # zero unresolved claims, zero open holds, zero unretracted negatives, zero once_per_entity conflicts).
            # For corroborating claims targeting the SAME target_id, order by REF-035 grade_rank (E1..E5).
            con.execute(
                """
                CREATE TEMP TABLE admitted_id_claims AS
                SELECT
                    c.entity_kind,
                    c.source_system,
                    c.source_identifier,
                    c.target_id AS entity_id,
                    c.anchor_system,
                    c.anchor_identifier,
                    c.is_primary,
                    c.valid_from,
                    c.valid_through,
                    c.requested_audience,
                    c.evidence_grade,
                    c.method_version,
                    c.source_sha256,
                    c.evidence_locator,
                    c.existing_owner_id
                FROM id_claim_candidates AS c
                JOIN id_claim_key_status AS ks
                  ON ks.entity_kind = c.entity_kind
                 AND ks.source_system = c.source_system
                 AND ks.source_identifier = c.source_identifier
                WHERE ks.quarantine_reason IS NULL
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY c.entity_kind, c.source_system, c.source_identifier
                    ORDER BY c.grade_rank ASC, c.is_primary DESC, c.method_version ASC, c.evidence_locator ASC
                ) = 1
                """
            )

            # Quarantined id_claims -> review_queue rows (disposition='held', ruling='e3-s13-held').
            con.execute(
                f"""
                CREATE TEMP TABLE quarantined_id_claim_queue AS
                SELECT
                    'rq-' || substr(sha256(concat_ws('|',
                        {_sql_quote(_CONFLICT_CATEGORY)},
                        c.entity_kind,
                        c.source_system,
                        c.source_identifier,
                        c.anchor_system,
                        c.anchor_identifier,
                        c.method_version,
                        c.evidence_locator
                    )), 1, 16) AS queue_id,
                    {_sql_quote(_CONFLICT_CATEGORY)} AS category,
                    ks.quarantine_reason AS reason,
                    c.entity_kind,
                    c.source_system AS left_source_system,
                    c.source_identifier AS left_source_identifier,
                    c.anchor_system AS right_source_system,
                    c.anchor_identifier AS right_source_identifier,
                    'identifier' AS proposed,
                    c.evidence_grade,
                    c.method_version,
                    c.evidence_locator AS locator,
                    'targets=[' || COALESCE(ks.all_targets_csv, '') || ']; unresolved='
                        || CAST(ks.unresolved_count AS VARCHAR) AS detail,
                    c.source_sha256,
                    'held' AS disposition,
                    {_sql_quote(_CONFLICT_RULING)} AS ruling
                FROM id_claim_candidates AS c
                JOIN id_claim_key_status AS ks
                  ON ks.entity_kind = c.entity_kind
                 AND ks.source_system = c.source_system
                 AND ks.source_identifier = c.source_identifier
                WHERE ks.quarantine_reason IS NOT NULL
                QUALIFY ROW_NUMBER() OVER (PARTITION BY queue_id ORDER BY c.evidence_locator ASC) = 1
                """
            )

            # ------------------------------------------------------------------
            # Stage 4B: Build merged entity_identifiers (base + new_entities primary
            # anchors + admitted_id_claims) with least-public audience narrowing.
            # ------------------------------------------------------------------
            con.execute(
                f"""
                CREATE TABLE new_entity_primary_ids AS
                SELECT
                    ne.entity_kind,
                    ne.anchor_system AS source_system,
                    ne.anchor_identifier AS source_identifier,
                    CASE WHEN ne.entity_kind = 'person' THEN ne.entity_id ELSE NULL END AS person_id,
                    CASE WHEN ne.entity_kind = 'organization' THEN ne.entity_id ELSE NULL END AS org_id,
                    TRUE AS is_primary,
                    CAST(NULL AS DATE) AS valid_from,
                    CAST(NULL AS DATE) AS valid_through,
                    CASE
                        WHEN ne.audience = 'publishable'
                         AND NOT (ne.anchor_system = 'ct_witness_appearance'
                                  AND ne.anchor_identifier IN ({witness_holds_in}))
                        THEN 'publishable'
                        ELSE 'internal_evidence_only'
                    END AS audience
                FROM new_entities AS ne
                """
            )

            con.execute(
                f"""
                CREATE TEMP TABLE admitted_secondary_ids AS
                SELECT
                    a.entity_kind,
                    a.source_system,
                    a.source_identifier,
                    CASE WHEN a.entity_kind = 'person' THEN a.entity_id ELSE NULL END AS person_id,
                    CASE WHEN a.entity_kind = 'organization' THEN a.entity_id ELSE NULL END AS org_id,
                    -- Existing entity already has a primary anchor; new entity primary anchor is handled above.
                    FALSE AS is_primary,
                    a.valid_from,
                    a.valid_through,
                    CASE
                        WHEN a.requested_audience = 'publishable'
                         AND s.audience = 'publishable'
                         AND NOT (a.source_system = 'ct_witness_appearance'
                                  AND a.source_identifier IN ({witness_holds_in}))
                        THEN 'publishable'
                        ELSE 'internal_evidence_only'
                    END AS audience
                FROM admitted_id_claims AS a
                JOIN merged_spine AS s ON s.entity_kind = a.entity_kind AND s.entity_id = a.entity_id
                WHERE a.existing_owner_id IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM new_entity_primary_ids AS np
                      WHERE np.entity_kind = a.entity_kind
                        AND np.source_system = a.source_system
                        AND np.source_identifier = a.source_identifier
                  )
                """
            )

            con.execute(
                """
                CREATE TABLE merged_identifiers AS
                SELECT entity_kind, source_system, source_identifier, person_id, org_id, is_primary, valid_from, valid_through, audience
                FROM base_identifiers
                UNION ALL
                SELECT entity_kind, source_system, source_identifier, person_id, org_id, is_primary, valid_from, valid_through, audience
                FROM new_entity_primary_ids
                UNION ALL
                SELECT entity_kind, source_system, source_identifier, person_id, org_id, is_primary, valid_from, valid_through, audience
                FROM admitted_secondary_ids
                """
            )
            con.execute("DROP TABLE IF EXISTS new_entity_primary_ids")
            con.execute("DROP TABLE IF EXISTS admitted_secondary_ids")
            con.execute("CHECKPOINT")

            con.execute(
                """
                CREATE TEMP VIEW merged_anchor_res AS
                SELECT
                    i.entity_kind,
                    i.source_system,
                    i.source_identifier,
                    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id,
                    i.valid_from,
                    i.valid_through,
                    i.audience AS id_audience
                FROM merged_identifiers AS i
                LEFT JOIN base_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
                """
            )

            # ------------------------------------------------------------------
            # Stage 4C: Judgement Admission & Quarantine (Addendum #2 on mention
            # & cross-system positive judgements + immutability + one-per-pair)
            # ------------------------------------------------------------------
            con.execute(
                f"""
                CREATE TEMP TABLE conn_judgements_eval AS
                WITH j_res AS (
                    SELECT
                        j.*,
                        (j.left_source_system IN ({mentions_in})) AS l_is_mention,
                        (j.right_source_system IN ({mentions_in})) AS r_is_mention,
                        l.entity_id AS left_entity_id,
                        r.entity_id AS right_entity_id
                    FROM conn_judgements_norm AS j
                    LEFT JOIN merged_anchor_res AS l
                      ON l.entity_kind = j.entity_kind
                     AND l.source_system = j.left_source_system
                     AND l.source_identifier = j.left_source_identifier
                    LEFT JOIN merged_anchor_res AS r
                      ON r.entity_kind = j.entity_kind
                     AND r.source_system = j.right_source_system
                     AND r.source_identifier = j.right_source_identifier
                ),
                -- Existing active mention resolutions in base + incoming connector positives for multi-target check.
                mention_targets AS (
                    SELECT
                        bj.entity_kind,
                        bj.left_source_system AS m_sys,
                        bj.left_source_identifier AS m_id,
                        ar.entity_id AS target_id
                    FROM base_judgements AS bj
                    JOIN merged_anchor_res AS ar
                      ON ar.entity_kind = bj.entity_kind
                     AND ar.source_system = bj.right_source_system
                     AND ar.source_identifier = bj.right_source_identifier
                    WHERE bj.retracted_at IS NULL AND bj.judgement = 'positive'
                      AND bj.left_source_system IN ({mentions_in})
                    UNION
                    SELECT
                        bj.entity_kind,
                        bj.right_source_system AS m_sys,
                        bj.right_source_identifier AS m_id,
                        ar.entity_id AS target_id
                    FROM base_judgements AS bj
                    JOIN merged_anchor_res AS ar
                      ON ar.entity_kind = bj.entity_kind
                     AND ar.source_system = bj.left_source_system
                     AND ar.source_identifier = bj.left_source_identifier
                    WHERE bj.retracted_at IS NULL AND bj.judgement = 'positive'
                      AND bj.right_source_system IN ({mentions_in})
                    UNION
                    SELECT
                        jr.entity_kind,
                        CASE WHEN jr.l_is_mention THEN jr.left_source_system ELSE jr.right_source_system END AS m_sys,
                        CASE WHEN jr.l_is_mention THEN jr.left_source_identifier ELSE jr.right_source_identifier END AS m_id,
                        CASE WHEN jr.l_is_mention THEN jr.right_entity_id ELSE jr.left_entity_id END AS target_id
                    FROM j_res AS jr
                    WHERE jr.retracted_at IS NULL AND jr.judgement = 'positive'
                      AND (jr.l_is_mention <> jr.r_is_mention)
                ),
                mention_stats AS (
                    SELECT
                        entity_kind,
                        m_sys,
                        m_id,
                        COUNT(DISTINCT target_id) FILTER (WHERE target_id IS NOT NULL) AS distinct_targets,
                        COUNT(*) FILTER (WHERE target_id IS NULL) AS unresolved_count
                    FROM mention_targets
                    GROUP BY entity_kind, m_sys, m_id
                ),
                -- Pairs already having an active unretracted judgement in base.
                base_active_pairs AS (
                    SELECT entity_kind, left_source_system, left_source_identifier, right_source_system, right_source_identifier,
                           judgement_id, judgement
                    FROM base_judgements
                    WHERE retracted_at IS NULL
                ),
                -- Pairs with conflicting active verdicts inside the incoming connector batch itself.
                batch_conflicting_pairs AS (
                    SELECT entity_kind, left_source_system, left_source_identifier, right_source_system, right_source_identifier
                    FROM j_res
                    WHERE retracted_at IS NULL
                    GROUP BY entity_kind, left_source_system, left_source_identifier, right_source_system, right_source_identifier
                    HAVING COUNT(DISTINCT judgement) > 1
                )
                SELECT
                    jr.*,
                    {_grade_rank_sql('jr.evidence_grade')} AS grade_rank,
                    CASE
                        -- Exact existing base judgement_id already verified immutable above -> skip duplicate insert.
                        WHEN EXISTS (SELECT 1 FROM base_judgements AS bj WHERE bj.judgement_id = jr.judgement_id)
                            THEN 'skip_existing'
                        -- Conflicting active verdicts for the same pair in this batch.
                        WHEN jr.retracted_at IS NULL AND EXISTS (
                            SELECT 1 FROM batch_conflicting_pairs AS bcp
                            WHERE bcp.entity_kind = jr.entity_kind
                              AND bcp.left_source_system = jr.left_source_system
                              AND bcp.left_source_identifier = jr.left_source_identifier
                              AND bcp.right_source_system = jr.right_source_system
                              AND bcp.right_source_identifier = jr.right_source_identifier
                        )
                            THEN 'quarantine:conflicting active judgements in batch for pair'
                        -- Pair already has a different active judgement in base.
                        WHEN jr.retracted_at IS NULL AND EXISTS (
                            SELECT 1 FROM base_active_pairs AS bp
                            WHERE bp.entity_kind = jr.entity_kind
                              AND bp.left_source_system = jr.left_source_system
                              AND bp.left_source_identifier = jr.left_source_identifier
                              AND bp.right_source_system = jr.right_source_system
                              AND bp.right_source_identifier = jr.right_source_identifier
                        )
                            THEN 'quarantine:active judgement already exists for pair'
                        -- Active positive judgement checks (Addendum #2 fail-closed!).
                        WHEN jr.retracted_at IS NULL AND jr.judgement = 'positive' AND (
                            EXISTS (
                                SELECT 1 FROM open_held_keys AS oh
                                WHERE oh.entity_kind = jr.entity_kind
                                  AND ((oh.source_system = jr.left_source_system AND oh.source_identifier = jr.left_source_identifier)
                                    OR (oh.source_system = jr.right_source_system AND oh.source_identifier = jr.right_source_identifier))
                            )
                        )
                            THEN 'quarantine:open held review_queue row blocks positive judgement'
                        WHEN jr.retracted_at IS NULL AND jr.judgement = 'positive' AND (
                            EXISTS (
                                SELECT 1 FROM active_negatives AS n
                                WHERE n.entity_kind = jr.entity_kind
                                  AND n.src_system = jr.left_source_system AND n.src_identifier = jr.left_source_identifier
                                  AND n.opp_system = jr.right_source_system AND n.opp_identifier = jr.right_source_identifier
                            )
                            OR (
                                (jr.l_is_mention <> jr.r_is_mention)
                                AND (CASE WHEN jr.l_is_mention THEN jr.right_entity_id ELSE jr.left_entity_id END) IS NOT NULL
                                AND EXISTS (
                                    SELECT 1 FROM active_negatives AS n
                                    JOIN merged_anchor_res AS opp
                                      ON opp.entity_kind = n.entity_kind
                                     AND opp.source_system = n.opp_system
                                     AND opp.source_identifier = n.opp_identifier
                                    WHERE n.entity_kind = jr.entity_kind
                                      AND n.src_system = (CASE WHEN jr.l_is_mention THEN jr.left_source_system ELSE jr.right_source_system END)
                                      AND n.src_identifier = (CASE WHEN jr.l_is_mention THEN jr.left_source_identifier ELSE jr.right_source_identifier END)
                                      AND opp.entity_id = (CASE WHEN jr.l_is_mention THEN jr.right_entity_id ELSE jr.left_entity_id END)
                                )
                            )
                            OR (
                                NOT jr.l_is_mention AND NOT jr.r_is_mention
                                AND jr.left_entity_id IS NOT NULL AND jr.right_entity_id IS NOT NULL
                                AND EXISTS (
                                    SELECT 1 FROM active_negatives AS n
                                    JOIN merged_anchor_res AS nl
                                      ON nl.entity_kind = n.entity_kind AND nl.source_system = n.src_system AND nl.source_identifier = n.src_identifier
                                    JOIN merged_anchor_res AS nr
                                      ON nr.entity_kind = n.entity_kind AND nr.source_system = n.opp_system AND nr.source_identifier = n.opp_identifier
                                    WHERE n.entity_kind = jr.entity_kind
                                      AND nl.entity_id = jr.left_entity_id AND nr.entity_id = jr.right_entity_id
                                )
                            )
                        )
                            THEN 'quarantine:unretracted negative judgement blocks positive judgement'
                        -- Mention positive: must resolve cleanly to exactly 1 target, zero unresolved.
                        WHEN jr.retracted_at IS NULL AND jr.judgement = 'positive' AND (jr.l_is_mention <> jr.r_is_mention) AND (
                            EXISTS (
                                SELECT 1 FROM mention_stats AS ms
                                WHERE ms.entity_kind = jr.entity_kind
                                  AND ms.m_sys = CASE WHEN jr.l_is_mention THEN jr.left_source_system ELSE jr.right_source_system END
                                  AND ms.m_id = CASE WHEN jr.l_is_mention THEN jr.left_source_identifier ELSE jr.right_source_identifier END
                                  AND (ms.distinct_targets > 1 OR ms.unresolved_count > 0)
                            )
                        )
                            THEN 'quarantine:multi-target or unresolved mention positive judgement conflict'
                        -- P1-3(c): Unconditional endpoint-existence and non-double-mention constraints (guard:identity-targets-resolve)
                        -- apply REGARDLESS of retracted_at for positive, unsure, and negative judgements!
                        WHEN jr.l_is_mention AND jr.r_is_mention
                            THEN 'quarantine:both sides of judgement are mention systems'
                        WHEN jr.judgement = 'positive' AND NOT jr.l_is_mention AND NOT jr.r_is_mention
                             AND (jr.left_entity_id IS NULL OR jr.right_entity_id IS NULL)
                            THEN 'quarantine:positive judgement references unindexed side'
                        WHEN jr.judgement = 'positive' AND (jr.l_is_mention <> jr.r_is_mention)
                             AND (CASE WHEN jr.l_is_mention THEN jr.right_entity_id ELSE jr.left_entity_id END) IS NULL
                            THEN 'quarantine:mention positive judgement has unindexed target side'
                        -- Active non-mention positive: both sides must resolve to the SAME entity (guard:positive-judgement-applied).
                        WHEN jr.retracted_at IS NULL AND jr.judgement = 'positive' AND NOT jr.l_is_mention AND NOT jr.r_is_mention
                             AND jr.left_entity_id <> jr.right_entity_id
                            THEN 'quarantine:non-mention positive judgement endpoints belong to distinct entities'
                        -- Unsure requires both sides indexed (or one mention side opposite one indexed side).
                        WHEN jr.judgement = 'unsure' AND NOT jr.l_is_mention AND NOT jr.r_is_mention
                             AND (jr.left_entity_id IS NULL OR jr.right_entity_id IS NULL)
                            THEN 'quarantine:unsure judgement references unindexed side'
                        WHEN jr.judgement = 'unsure' AND (jr.l_is_mention <> jr.r_is_mention)
                             AND (CASE WHEN jr.l_is_mention THEN jr.right_entity_id ELSE jr.left_entity_id END) IS NULL
                            THEN 'quarantine:mention unsure judgement has unindexed target side'
                        -- Negative requires at least one side indexed (guard:identity-targets-resolve) and cannot contradict
                        -- two sides already assigned to the same entity (guard:merge-across-negative-judgement).
                        WHEN jr.judgement = 'negative' AND jr.left_entity_id IS NULL AND jr.right_entity_id IS NULL
                            THEN 'quarantine:negative judgement has neither side indexed'
                        WHEN jr.retracted_at IS NULL AND jr.judgement = 'negative'
                             AND jr.left_entity_id IS NOT NULL AND jr.right_entity_id IS NOT NULL
                             AND jr.left_entity_id = jr.right_entity_id
                            THEN 'quarantine:negative judgement contradicts existing same-entity assignment'
                        ELSE 'admit'
                    END AS eval_status
                FROM j_res AS jr
                """
            )

            # Admitted judgements with least-public audience narrowing (P0-1: guard:judgement-audience-within-participants
            # forbids publishable mention judgements because mention keys are never in entity_identifiers).
            con.execute(
                """
                CREATE TEMP TABLE admitted_judgements AS
                SELECT
                    j.judgement_id,
                    j.entity_kind,
                    j.left_source_system,
                    j.left_source_identifier,
                    j.right_source_system,
                    j.right_source_identifier,
                    j.judgement,
                    j.evidence_grade,
                    j.method_version,
                    j.actor,
                    j.created_at,
                    j.retracted_at,
                    j.rationale,
                    CASE
                        WHEN j.requested_audience = 'publishable'
                         AND j.retracted_at IS NULL
                         AND j.judgement = 'positive'
                         AND NOT j.l_is_mention
                         AND NOT j.r_is_mention
                         AND sl.audience = 'publishable'
                         AND sr.audience = 'publishable'
                        THEN 'publishable'
                        ELSE 'internal_evidence_only'
                    END AS audience
                FROM conn_judgements_eval AS j
                LEFT JOIN merged_spine AS sl ON sl.entity_kind = j.entity_kind AND sl.entity_id = j.left_entity_id
                LEFT JOIN merged_spine AS sr ON sr.entity_kind = j.entity_kind AND sr.entity_id = j.right_entity_id
                WHERE j.eval_status = 'admit'
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY
                        CASE
                            WHEN j.retracted_at IS NULL
                            THEN j.entity_kind || '|' || j.left_source_system || '|' || j.left_source_identifier
                                 || '|' || j.right_source_system || '|' || j.right_source_identifier
                            ELSE j.judgement_id
                        END
                    ORDER BY j.grade_rank ASC, j.created_at ASC, j.judgement_id ASC
                ) = 1
                """
            )

            # Prevent duplicate active pairs within the incoming batch itself (keep strongest if identical pair+verdict,
            # or quarantine if conflicting verdicts within batch).
            con.execute(
                f"""
                CREATE TEMP TABLE quarantined_judgement_queue AS
                SELECT
                    'rq-' || substr(sha256(concat_ws('|',
                        {_sql_quote(_CONFLICT_CATEGORY)},
                        j.entity_kind,
                        j.left_source_system,
                        j.left_source_identifier,
                        j.right_source_system,
                        j.right_source_identifier,
                        j.method_version,
                        j.locator
                    )), 1, 16) AS queue_id,
                    {_sql_quote(_CONFLICT_CATEGORY)} AS category,
                    substr(j.eval_status, 12) AS reason,
                    j.entity_kind,
                    j.left_source_system,
                    j.left_source_identifier,
                    j.right_source_system,
                    j.right_source_identifier,
                    j.judgement AS proposed,
                    j.evidence_grade,
                    j.method_version,
                    j.locator,
                    COALESCE(j.rationale, j.eval_status) AS detail,
                    j.source_sha256,
                    'held' AS disposition,
                    {_sql_quote(_CONFLICT_RULING)} AS ruling
                FROM conn_judgements_eval AS j
                WHERE starts_with(j.eval_status, 'quarantine:')
                QUALIFY ROW_NUMBER() OVER (PARTITION BY queue_id ORDER BY j.locator ASC) = 1
                """
            )

            con.execute(
                """
                CREATE TEMP TABLE merged_judgements AS
                SELECT
                    judgement_id, entity_kind, left_source_system, left_source_identifier,
                    right_source_system, right_source_identifier, judgement, evidence_grade,
                    method_version, actor, created_at, retracted_at, rationale, audience
                FROM base_judgements
                UNION ALL
                SELECT
                    judgement_id, entity_kind, left_source_system, left_source_identifier,
                    right_source_system, right_source_identifier, judgement, evidence_grade,
                    method_version, actor, created_at, retracted_at, rationale, audience
                FROM admitted_judgements
                """
            )

            # Merge review_queue preserving ALL base rows verbatim + connector queue rows + quarantined rows.
            con.execute(
                """
                CREATE TABLE merged_review_queue AS
                WITH combined AS (
                    SELECT *, 0 AS _prio FROM base_review_queue
                    UNION ALL
                    SELECT *, 1 AS _prio FROM conn_queue_norm
                    UNION ALL
                    SELECT *, 2 AS _prio FROM quarantined_obs_queue
                    UNION ALL
                    SELECT *, 3 AS _prio FROM quarantined_id_claim_queue
                    UNION ALL
                    SELECT *, 4 AS _prio FROM quarantined_judgement_queue
                )
                SELECT
                    queue_id, category, reason, entity_kind, left_source_system, left_source_identifier,
                    right_source_system, right_source_identifier, proposed, evidence_grade,
                    method_version, locator, detail, source_sha256, disposition, ruling
                FROM combined
                QUALIFY ROW_NUMBER() OVER (PARTITION BY queue_id ORDER BY _prio ASC) = 1
                """
            )

            # Flush review_queue immediately and drop completed judgement/queue intermediates to cap RAM.
            _write_query_aligned_parquet(
                con,
                "SELECT * FROM merged_review_queue",
                pq.read_schema(base.tables["linked/review-queue"]),
                stage_dir / "tables/linked/review-queue.parquet",
            )
            flushed_aliases.add("linked/review-queue")
            for _tmp_tbl in (
                "merged_review_queue",
                "quarantined_obs_queue",
                "quarantined_id_claim_queue",
                "quarantined_judgement_queue",
                "conn_judgements_eval",
                "admitted_judgements",
                "conn_queue_norm",
                "conn_judgements_norm",
                "id_claim_candidates",
                "id_claim_key_status",
                "new_entity_primary_ids",
                "admitted_secondary_ids",
            ):
                con.execute(f"DROP TABLE IF EXISTS {_tmp_tbl}")

            # ------------------------------------------------------------------
            # Stage 4D: Entity Matches (for newly admitted current identifiers
            # & newly minted current entities; agrees with entity-identifiers)
            # ------------------------------------------------------------------
            con.execute(
                f"""
                CREATE TABLE new_matches AS
                SELECT
                    ROW_NUMBER() OVER () AS _rn,
                    t.*
                FROM (
                    SELECT
                        'm-' || ne.anchor_system || '-' || substr(sha256(
                            ne.entity_kind || '|' || ne.anchor_system || '|' || ne.anchor_identifier || '|' || ne.entity_id
                        ), 1, 16) AS match_id,
                        ne.entity_id,
                        ne.entity_kind,
                        ne.anchor_system AS source_system,
                        ne.anchor_identifier AS source_key,
                        'direct_anchor' AS match_method,
                        CAST(1.0 AS DOUBLE) AS confidence,
                        CAST(NULL AS VARCHAR) AS override_id,
                        CAST(NULL AS VARCHAR) AS judgement_id,
                        {_sql_quote(DIRECT_ANCHOR_EVIDENCE_GRADE)} AS evidence_grade,
                        {_sql_quote(DIRECT_ANCHOR_METHOD_VERSION)} AS method_version
                    FROM new_entities AS ne
                    WHERE ne.status IN ('active', 'inactive')
                    UNION ALL
                    SELECT
                        'm-' || a.source_system || '-' || substr(sha256(
                            a.entity_kind || '|' || a.source_system || '|' || a.source_identifier || '|' || a.entity_id
                        ), 1, 16) AS match_id,
                        a.entity_id,
                        a.entity_kind,
                        a.source_system,
                        a.source_identifier AS source_key,
                        'connector_claim' AS match_method,
                        {_grade_conf_sql('a.evidence_grade')} AS confidence,
                        CAST(NULL AS VARCHAR) AS override_id,
                        CAST(NULL AS VARCHAR) AS judgement_id,
                        a.evidence_grade,
                        a.method_version
                    FROM admitted_id_claims AS a
                    JOIN merged_spine AS s ON s.entity_kind = a.entity_kind AND s.entity_id = a.entity_id
                    WHERE a.existing_owner_id IS NULL
                      AND s.status IN ('active', 'inactive')
                      AND (a.valid_from IS NULL OR a.valid_from <= {as_of_sql})
                      AND (a.valid_through IS NULL OR a.valid_through >= {as_of_sql})
                      AND NOT EXISTS (
                          SELECT 1 FROM new_entities AS ne
                          WHERE ne.entity_kind = a.entity_kind
                            AND ne.anchor_system = a.source_system
                            AND ne.anchor_identifier = a.source_identifier
                      )
                ) AS t
                """
            )
            con.execute(
                """
                CREATE TABLE _nm_winners AS
                SELECT MIN(_rn) AS win_rn
                FROM new_matches
                GROUP BY match_id
                """
            )

            # Stream merged entity-matches directly to Parquet via out-of-core spillable ANTI JOIN (zero 11M window buffer!).
            # Filter base_matches to identifiers current at options.as_of targeting the same resolved entity
            # so advancing as_of cleanly retires expired or re-issued matches (guard:match-agrees-with-index).
            _write_query_aligned_parquet(
                con,
                f"""
                WITH active_base_matches AS (
                    {_active_base_matches_sql(as_of_sql)}
                )
                SELECT match_id, entity_id, entity_kind, source_system, source_key,
                       match_method, confidence, override_id, judgement_id, evidence_grade, method_version
                FROM active_base_matches
                UNION ALL
                SELECT m.match_id, m.entity_id, m.entity_kind, m.source_system, m.source_key,
                       m.match_method, m.confidence, m.override_id, m.judgement_id, m.evidence_grade, m.method_version
                FROM new_matches AS m
                JOIN _nm_winners AS w ON w.win_rn = m._rn
                ANTI JOIN active_base_matches AS b ON b.match_id = m.match_id
                """,
                pq.read_schema(base.tables["linked/entity-matches"]),
                stage_dir / "tables/linked/entity-matches.parquet",
            )
            flushed_aliases.add("linked/entity-matches")
            for _tmp_tbl in ("_nm_winners", "new_matches", "admitted_id_claims"):
                con.execute(f"DROP TABLE IF EXISTS {_tmp_tbl}")
            con.execute("CHECKPOINT")

            # ------------------------------------------------------------------
            # Stage 4E: Entity Labels (base + new entity canonical + label_claim)
            # ------------------------------------------------------------------
            # Skip labels whose anchor was legitimately quarantined in blocked_obs_keys
            # while still refusing any genuinely unknown/dangling label_claim anchor.
            con.execute(
                """
                CREATE TABLE resolved_label_claims AS
                SELECT
                    ar.entity_id,
                    s.audience AS entity_audience,
                    l.label_kind,
                    l.label,
                    l.tenure,
                    l.entity_kind,
                    l.valid_from,
                    l.valid_through,
                    l._export_tier
                FROM conn_lbl AS l
                LEFT JOIN blocked_obs_keys AS ob
                  ON ob.entity_kind = l.entity_kind
                 AND ob.anchor_system = l.anchor_system
                 AND ob.anchor_identifier = l.anchor_identifier
                LEFT JOIN merged_anchor_res AS ar
                  ON ar.entity_kind = l.entity_kind
                 AND ar.source_system = l.anchor_system
                 AND ar.source_identifier = l.anchor_identifier
                LEFT JOIN merged_spine AS s
                  ON s.entity_kind = ar.entity_kind
                 AND s.entity_id = ar.entity_id
                WHERE ob.anchor_identifier IS NULL
                """
            )
            unresolved_labels = con.execute(
                "SELECT COUNT(*) FROM resolved_label_claims WHERE entity_id IS NULL"
            ).fetchone()[0]
            if unresolved_labels:
                raise ConnectorEngineError(
                    f"{unresolved_labels} label_claim row(s) reference an unresolved anchor"
                )
            # P1-2: linked/entity-labels carries no audience column; an enclave_only label targeting a
            # publishable entity would leak enclave text directly into public entity_labels!
            enclave_pub_labels = con.execute(
                """
                SELECT COUNT(*) FROM resolved_label_claims
                WHERE _export_tier = 'enclave_only' AND entity_audience = 'publishable'
                """
            ).fetchone()[0]
            if enclave_pub_labels:
                raise StatutoryWallViolationError(
                    f"enclave_only label_claim cannot target publishable entity ({enclave_pub_labels} row(s))"
                )

            con.execute(
                """
                CREATE TABLE _lbl_combined AS
                SELECT ROW_NUMBER() OVER () AS _rn, t.*
                FROM (
                    SELECT entity_id, label_kind, label, tenure, entity_kind, valid_from, valid_through, 0 AS _prio
                    FROM base_labels
                    UNION ALL
                    SELECT
                        entity_id,
                        'canonical' AS label_kind,
                        canonical_name AS label,
                        CAST(0 AS BIGINT) AS tenure,
                        entity_kind,
                        CAST(NULL AS DATE) AS valid_from,
                        CAST(NULL AS DATE) AS valid_through,
                        1 AS _prio
                    FROM new_entities
                    UNION ALL
                    SELECT entity_id, label_kind, label, tenure, entity_kind, valid_from, valid_through, 2 AS _prio
                    FROM resolved_label_claims
                ) AS t
                """
            )
            con.execute(
                """
                CREATE TABLE _lbl_winners AS
                SELECT MIN(struct_pack(
                    p := _prio,
                    vf := COALESCE(CAST(valid_from AS VARCHAR), ''),
                    vt := COALESCE(CAST(valid_through AS VARCHAR), ''),
                    rn := _rn
                )).rn AS win_rn
                FROM _lbl_combined
                GROUP BY entity_id, label_kind, label, tenure
                """
            )
            con.execute(
                """
                CREATE TABLE merged_labels AS
                SELECT c.entity_id, c.label_kind, c.label, c.tenure, c.entity_kind, c.valid_from, c.valid_through
                FROM _lbl_combined AS c
                JOIN _lbl_winners AS w ON w.win_rn = c._rn
                """
            )
            con.execute("DROP TABLE _lbl_winners")
            con.execute("DROP TABLE _lbl_combined")

            # Verify label tenures remain disjoint (guard:label-tenures-disjoint).
            label_overlap = con.execute(
                """
                SELECT COUNT(*) FROM merged_labels AS a
                JOIN merged_labels AS b
                  ON b.entity_id = a.entity_id
                 AND b.label_kind = a.label_kind
                 AND b.label = a.label
                 AND b.tenure > a.tenure
                WHERE COALESCE(a.valid_through, DATE '9999-12-31') >= COALESCE(b.valid_from, DATE '0001-01-01')
                  AND COALESCE(b.valid_through, DATE '9999-12-31') >= COALESCE(a.valid_from, DATE '0001-01-01')
                """
            ).fetchone()[0]
            if label_overlap:
                raise ConnectorEngineError(f"label_claim introduces {label_overlap} overlapping label tenure(s)")

            # Verify each entity still has exactly one current canonical label matching canonical_name.
            bad_canonical_labels = con.execute(
                f"""
                SELECT COUNT(*) FROM merged_spine AS s
                LEFT JOIN (
                    SELECT entity_kind, entity_id, MIN(label) AS label, COUNT(*) AS n
                    FROM merged_labels
                    WHERE label_kind = 'canonical'
                      AND (valid_from IS NULL OR valid_from <= {as_of_sql})
                      AND (valid_through IS NULL OR valid_through >= {as_of_sql})
                    GROUP BY entity_kind, entity_id
                ) AS l ON l.entity_kind = s.entity_kind AND l.entity_id = s.entity_id
                WHERE l.n IS NULL OR l.n <> 1 OR l.label <> s.canonical_name
                """
            ).fetchone()[0]
            if bad_canonical_labels:
                raise ConnectorEngineError(
                    f"label_claim violates canonical-label agreement on {bad_canonical_labels} entity(ies)"
                )

            # Flush entity-labels immediately and drop label tables before Stage 4F (1M+ relationships).
            _write_query_aligned_parquet(
                con,
                "SELECT * FROM merged_labels",
                pq.read_schema(base.tables["linked/entity-labels"]),
                stage_dir / "tables/linked/entity-labels.parquet",
            )
            flushed_aliases.add("linked/entity-labels")
            for _tmp_tbl in ("merged_labels", "resolved_label_claims", "blocked_obs_keys"):
                con.execute(f"DROP TABLE IF EXISTS {_tmp_tbl}")
            con.execute("CHECKPOINT")

            # ------------------------------------------------------------------
            # Stage 4F: Entity Relationships + Relationship Mentions (DuckDB key/ID
            # derivation + least-public audience narrowing)
            # ------------------------------------------------------------------
            # Scope pub_rel_endpoints strictly to (source_system, source_identifier) keys referenced
            # by incoming conn_rel so millions of unrelated Tier-2 org anchors (e.g. 8.6M state charters)
            # never inflate the two pub_rel_endpoints hash joins in net_new_relationships.
            con.execute(
                """
                CREATE TEMP TABLE _rel_endpoint_keys AS
                SELECT subject_system AS source_system, subject_identifier AS source_identifier
                FROM conn_rel
                UNION
                SELECT object_system AS source_system, object_identifier AS source_identifier
                FROM conn_rel
                """
            )
            con.execute(
                f"""
                CREATE TABLE pub_rel_endpoints AS
                WITH direct_pub AS (
                    SELECT i.source_system, i.source_identifier
                    FROM merged_anchor_res AS i
                    SEMI JOIN _rel_endpoint_keys AS rk
                      ON rk.source_system = i.source_system AND rk.source_identifier = i.source_identifier
                    JOIN merged_spine AS s ON s.entity_kind = i.entity_kind AND s.entity_id = i.entity_id
                    WHERE (i.valid_from IS NULL OR i.valid_from <= {as_of_sql})
                      AND (i.valid_through IS NULL OR i.valid_through >= {as_of_sql})
                    GROUP BY i.source_system, i.source_identifier
                    HAVING MIN(COALESCE(s.audience, '')) = 'publishable'
                       AND MAX(COALESCE(s.audience, '')) = 'publishable'
                       AND MIN(COALESCE(i.id_audience, '')) = 'publishable'
                       AND MAX(COALESCE(i.id_audience, '')) = 'publishable'
                ),
                mention_j AS (
                    SELECT right_source_system AS source_system, right_source_identifier AS source_identifier,
                           left_source_system AS other_system, left_source_identifier AS other_identifier
                    FROM merged_judgements
                    WHERE retracted_at IS NULL AND judgement = 'positive'
                      AND right_source_system IN ({mentions_in})
                    UNION ALL
                    SELECT left_source_system, left_source_identifier, right_source_system, right_source_identifier
                    FROM merged_judgements
                    WHERE retracted_at IS NULL AND judgement = 'positive'
                      AND left_source_system IN ({mentions_in})
                ),
                mention_pub AS (
                    SELECT m.source_system, m.source_identifier
                    FROM mention_j AS m
                    SEMI JOIN _rel_endpoint_keys AS rk
                      ON rk.source_system = m.source_system AND rk.source_identifier = m.source_identifier
                    JOIN merged_anchor_res AS i
                      ON i.source_system = m.other_system AND i.source_identifier = m.other_identifier
                    JOIN merged_spine AS s ON s.entity_kind = i.entity_kind AND s.entity_id = i.entity_id
                    WHERE (i.valid_from IS NULL OR i.valid_from <= {as_of_sql})
                      AND (i.valid_through IS NULL OR i.valid_through >= {as_of_sql})
                    GROUP BY m.source_system, m.source_identifier
                    HAVING MIN(COALESCE(s.audience, '')) = 'publishable'
                       AND MAX(COALESCE(s.audience, '')) = 'publishable'
                       AND MIN(COALESCE(i.id_audience, '')) = 'publishable'
                       AND MAX(COALESCE(i.id_audience, '')) = 'publishable'
                )
                SELECT source_system, source_identifier FROM direct_pub
                UNION
                SELECT source_system, source_identifier FROM mention_pub
                """
            )
            con.execute("DROP TABLE IF EXISTS _rel_endpoint_keys")

            # Optional precision gate (production snapshots only, mirroring build.py:1964) before flushing/dropping
            # spine & judgement tables ahead of 1M+ relationship processing.
            seed_manifest_doc = json.loads(base.seed_manifest.read_bytes())
            is_fixture_snapshot = bool(seed_manifest_doc.get("fixtureOnly"))
            if options.run_precision_gate and not is_fixture_snapshot:
                from spicyentities.precision import precision_gate

                person_pos_judgements = con.execute(
                    """
                    SELECT
                        judgement_id, entity_kind, left_source_system, left_source_identifier,
                        right_source_system, right_source_identifier, judgement, evidence_grade,
                        method_version, actor, created_at, retracted_at, rationale, audience
                    FROM merged_judgements
                    WHERE entity_kind = 'person' AND retracted_at IS NULL AND judgement = 'positive'
                    """
                ).to_arrow_table().to_pylist()
                precision_gate(judgements=person_pos_judgements)
                del person_pos_judgements

            # Flush spine, identifiers, and judgements before Stage 4F so DuckDB only holds compact pub_rel_endpoints.
            for _early_alias, _early_tbl in (
                ("linked/people", "merged_people"),
                ("linked/organizations", "merged_orgs"),
                ("linked/entity-identifiers", "merged_identifiers"),
                ("linked/entity-judgements", "merged_judgements"),
            ):
                _write_query_aligned_parquet(
                    con,
                    f"SELECT * FROM {_early_tbl}",
                    pq.read_schema(base.tables[_early_alias]),
                    stage_dir / "tables" / f"{_early_alias}.parquet",
                )
                flushed_aliases.add(_early_alias)
            for _tmp_tbl in (
                "merged_people",
                "merged_orgs",
                "merged_identifiers",
                "merged_judgements",
            ):
                con.execute(f"DROP TABLE IF EXISTS {_tmp_tbl}")
            con.execute("DROP VIEW IF EXISTS newly_minted_anchors")
            con.execute("CHECKPOINT")

            # Deduplicate incoming conn_rel via scalar MIN(struct) over row numbers (fully out-of-core spillable,
            # avoiding DuckDB's unspillable per-group ORDER BY FIRST() buffers on 1M+ wide relationship rows).
            con.execute(
                """
                CREATE TABLE _rel_keyed AS
                SELECT
                    ROW_NUMBER() OVER () AS _rn,
                    (r.subject_system || ':' || replace(replace(r.subject_identifier, '%', '%25'), '|', '%7C')
                     || '|' || r.relationship_type || '|'
                     || r.object_system || ':' || replace(replace(r.object_identifier, '%', '%25'), '|', '%7C')) AS relationship_key,
                    r.*
                FROM conn_rel AS r
                """
            )
            con.execute(
                """
                CREATE TABLE _rel_winners AS
                SELECT MIN(struct_pack(loc := COALESCE(evidence_locator, ''), rn := _rn)).rn AS win_rn
                FROM _rel_keyed
                GROUP BY relationship_key, asserted_by, valid_from
                """
            )

            # P2-2: Deduplicate against base_relationships BEFORE aggregating mention edge_count,
            # while promoting previously internal_evidence_only base edges when a public_clean connector
            # newly anchors BOTH endpoints as publishable (e.g. Wave 2A LDA / Wave 2D USAspending parents)
            # under all statutory and least-public narrowing rules!
            con.execute(
                f"""
                CREATE TABLE net_new_relationships AS
                WITH scored AS (
                    SELECT
                        COALESCE(
                            br.relationship_id,
                            'rel-' || substr(sha256(
                                k.relationship_key || chr(31) || k.asserted_by || chr(31) || strftime(k.valid_from, '%Y-%m-%d')
                            ), 1, 16)
                        ) AS relationship_id,
                        k.relationship_key,
                        k.relationship_type,
                        k.subject_kind,
                        k.subject_system,
                        k.subject_identifier,
                        k.object_kind,
                        k.object_system,
                        k.object_identifier,
                        k.valid_from,
                        k.valid_through,
                        k.validity_basis,
                        k.first_observed_on,
                        k.last_observed_on,
                        k.observation_count,
                        k.role_detail,
                        k.asserted_by,
                        k.method_version,
                        k.evidence_locator,
                        k.assertion_basis,
                        CASE
                            WHEN k._export_tier = 'enclave_only' THEN 'internal_evidence_only'
                            WHEN k.audience <> 'publishable' THEN 'internal_evidence_only'
                            WHEN k.relationship_type NOT IN ({pub_rel_types_in}) THEN 'internal_evidence_only'
                            WHEN k.relationship_type = 'ten_percent_owner_of' AND k.subject_system = 'sec_person' THEN 'internal_evidence_only'
                            WHEN {disputed_hearing_target('k')} THEN 'internal_evidence_only'
                            WHEN ps.source_identifier IS NOT NULL AND po.source_identifier IS NOT NULL THEN 'publishable'
                            ELSE 'internal_evidence_only'
                        END AS audience,
                        k.source_sha256,
                        k.subject_mention_text,
                        k.object_mention_text,
                        (br.relationship_id IS NULL) AS _is_net_new,
                        br.audience AS _base_audience,
                        br.valid_through AS _base_valid_through,
                        br.method_version AS _base_method_version,
                        br.role_detail AS _base_role_detail
                    FROM _rel_keyed AS k
                    SEMI JOIN _rel_winners AS w ON w.win_rn = k._rn
                    LEFT JOIN base_relationships AS br
                      ON br.relationship_key = k.relationship_key
                     AND br.asserted_by = k.asserted_by
                     AND br.valid_from = k.valid_from
                    LEFT JOIN pub_rel_endpoints AS ps
                      ON ps.source_system = k.subject_system AND ps.source_identifier = k.subject_identifier
                    LEFT JOIN pub_rel_endpoints AS po
                      ON po.source_system = k.object_system AND po.source_identifier = k.object_identifier
                )
                SELECT
                    relationship_id, relationship_key, relationship_type,
                    subject_kind, subject_system, subject_identifier,
                    object_kind, object_system, object_identifier,
                    valid_from, valid_through, validity_basis,
                    first_observed_on, last_observed_on, observation_count,
                    role_detail, asserted_by, method_version, evidence_locator,
                    assertion_basis, audience, source_sha256,
                    subject_mention_text, object_mention_text, _is_net_new
                FROM scored
                WHERE _is_net_new
                   OR (_base_audience = 'internal_evidence_only' AND audience = 'publishable')
                   -- The base holds an appointment open and its own publisher now states an end.
                   -- Evidence less public than the base row never replaces it.
                   OR (relationship_type = 'appointed_to'
                       AND _base_valid_through IS NULL AND valid_through IS NOT NULL
                       AND (audience = 'publishable' OR _base_audience = 'internal_evidence_only'))
                   -- OPM's newest Plum Book restates every appointment it lists, so its dates replace the ones an
                   -- older extract left, such as a planned term end stored as a departure.
                   OR (relationship_type = 'appointed_to'
                       AND asserted_by = 'opm:plum-book' AND method_version LIKE 'opm-plum-connector@%'
                       AND _base_method_version LIKE 'opm-plum-connector@%'
                       AND valid_through IS DISTINCT FROM _base_valid_through
                       AND (audience = 'publishable' OR _base_audience = 'internal_evidence_only'))
                   -- Releases before seed-v74 cut a conviction's text. The same text, now whole, replaces it.
                   OR (relationship_type = 'lobbyist_conviction_recorded'
                       AND length(role_detail) > length(_base_role_detail)
                       AND starts_with(role_detail, _base_role_detail)
                       AND (audience = 'publishable' OR _base_audience = 'internal_evidence_only'))
                """
            )

            # Stream merged_relationships directly to Parquet without double-materializing 1M+ rows in RAM.
            _write_query_aligned_parquet(
                con,
                """
                SELECT
                    br.relationship_id, br.relationship_key, br.relationship_type,
                    br.subject_kind, br.subject_system, br.subject_identifier,
                    br.object_kind, br.object_system, br.object_identifier,
                    br.valid_from, br.valid_through, br.validity_basis,
                    br.first_observed_on, br.last_observed_on, br.observation_count,
                    br.role_detail, br.asserted_by, br.method_version, br.evidence_locator,
                    br.assertion_basis, br.audience, br.source_sha256
                FROM base_relationships AS br
                ANTI JOIN (
                    SELECT relationship_key, asserted_by, valid_from
                    FROM net_new_relationships
                    WHERE NOT _is_net_new
                ) AS prom
                  ON prom.relationship_key = br.relationship_key
                 AND prom.asserted_by = br.asserted_by
                 AND prom.valid_from = br.valid_from
                UNION ALL
                SELECT
                    relationship_id, relationship_key, relationship_type,
                    subject_kind, subject_system, subject_identifier,
                    object_kind, object_system, object_identifier,
                    valid_from, valid_through, validity_basis,
                    first_observed_on, last_observed_on, observation_count,
                    role_detail, asserted_by, method_version, evidence_locator,
                    assertion_basis, audience, source_sha256
                FROM net_new_relationships
                """,
                pq.read_schema(base.tables["linked/entity-relationships"]),
                stage_dir / "tables/linked/entity-relationships.parquet",
            )
            flushed_aliases.add("linked/entity-relationships")
            for _tmp_tbl in ("_rel_keyed", "_rel_winners", "pub_rel_endpoints"):
                con.execute(f"DROP TABLE IF EXISTS {_tmp_tbl}")
            con.execute("CHECKPOINT")

            # Extract mention endpoints strictly from deduplicated net-new rows (_is_net_new) -> source/relationship-mentions.
            con.execute(
                f"""
                CREATE TEMP TABLE new_mentions AS
                WITH raw_m AS (
                    SELECT
                        subject_system AS mention_system,
                        subject_identifier AS mention_identifier,
                        subject_mention_text AS mention_text,
                        evidence_locator AS locator,
                        source_sha256
                    FROM net_new_relationships
                    WHERE _is_net_new AND subject_system IN ({mentions_in})
                    UNION ALL
                    SELECT
                        object_system AS mention_system,
                        object_identifier AS mention_identifier,
                        object_mention_text AS mention_text,
                        evidence_locator AS locator,
                        source_sha256
                    FROM net_new_relationships
                    WHERE _is_net_new AND object_system IN ({mentions_in})
                )
                SELECT
                    mention_system,
                    mention_identifier,
                    split_part(mention_identifier, ':', 1) AS mention_family,
                    MIN(mention_text) AS mention_text,
                    {normalized_sql('MIN(mention_text)')} AS normalized_text,
                    {_sql_quote(NAME_RULE)} AS rule_version,
                    CAST(COUNT(*) AS BIGINT) AS edge_count,
                    MIN(locator) AS locator,
                    MIN(source_sha256) AS source_sha256
                FROM raw_m
                GROUP BY mention_system, mention_identifier
                """
            )

            con.execute(
                """
                CREATE TABLE merged_mentions AS
                WITH combined AS (
                    SELECT *, 0 AS _prio FROM base_mentions
                    UNION ALL
                    SELECT *, 1 AS _prio FROM new_mentions
                ),
                summed AS (
                    SELECT
                        mention_system,
                        mention_identifier,
                        SUM(edge_count) AS total_edge_count
                    FROM combined
                    GROUP BY mention_system, mention_identifier
                )
                SELECT
                    c.mention_system,
                    c.mention_identifier,
                    c.mention_family,
                    c.mention_text,
                    c.normalized_text,
                    c.rule_version,
                    CAST(s.total_edge_count AS BIGINT) AS edge_count,
                    c.locator,
                    c.source_sha256
                FROM combined AS c
                JOIN summed AS s
                  ON s.mention_system = c.mention_system
                 AND s.mention_identifier = c.mention_identifier
                QUALIFY ROW_NUMBER() OVER (
                    PARTITION BY c.mention_system, c.mention_identifier
                    ORDER BY c._prio ASC
                ) = 1
                """
            )

            # Flush relationship-mentions and drop relationship intermediates before Stage 4G.
            _write_query_aligned_parquet(
                con,
                "SELECT * FROM merged_mentions",
                pq.read_schema(base.tables["source/relationship-mentions"]),
                stage_dir / "tables/source/relationship-mentions.parquet",
            )
            flushed_aliases.add("source/relationship-mentions")
            for _tmp_tbl in ("merged_mentions", "new_mentions", "net_new_relationships"):
                con.execute(f"DROP TABLE IF EXISTS {_tmp_tbl}")
            con.execute("CHECKPOINT")

            # ------------------------------------------------------------------
            # Stage 4G: L0 (originals + acquisitions), L1 (bundle-identifier-claims)
            # & provenance/l1_holder_index.parquet
            # ------------------------------------------------------------------
            orig_schema = pq.read_schema(base.tables["original/originals"])
            acq_schema = pq.read_schema(base.tables["original/acquisitions"])
            new_orig_tbl = (
                pa.Table.from_pylist(new_originals_rows, schema=orig_schema)
                if new_originals_rows
                else orig_schema.empty_table()
            )
            new_acq_tbl = (
                pa.Table.from_pylist(new_acquisitions_rows, schema=acq_schema)
                if new_acquisitions_rows
                else acq_schema.empty_table()
            )
            con.register("new_originals", new_orig_tbl)
            con.register("new_acquisitions", new_acq_tbl)

            con.execute(
                """
                CREATE TEMP TABLE merged_originals AS
                WITH combined AS (
                    SELECT *, 0 AS _prio FROM base_originals
                    UNION ALL
                    SELECT *, 1 AS _prio FROM new_originals
                )
                SELECT sha256, byte_size, media_type, first_seen_at, storage_locator
                FROM combined
                QUALIFY ROW_NUMBER() OVER (PARTITION BY sha256 ORDER BY _prio ASC) = 1
                """
            )
            con.execute(
                """
                CREATE TEMP TABLE merged_acquisitions AS
                WITH combined AS (
                    SELECT *, 0 AS _prio FROM base_acquisitions
                    UNION ALL
                    SELECT *, 1 AS _prio FROM new_acquisitions
                )
                SELECT acquisition_id, sha256, publisher_system, source_url, http_status,
                       provenance, publisher_date_text, fetched_at
                FROM combined
                QUALIFY ROW_NUMBER() OVER (PARTITION BY acquisition_id ORDER BY _prio ASC) = 1
                """
            )

            # L1 bundle-identifier-claims for EVERY new entity anchor + EVERY connector id_claim.
            # Materialize on disk in 3 small spillable steps so 9.5M+ Tier-2 entity claims never
            # double-buffer wide locator strings alongside base_claims in DuckDB RAM.
            con.execute(
                """
                CREATE TABLE _new_l1_raw AS
                SELECT ROW_NUMBER() OVER () AS _rn, * FROM (
                    SELECT
                        'clm-' || substr(sha256(concat_ws('|',
                            ne._connector_name || '@' || ne._connector_version,
                            ne.evidence_locator,
                            ne.anchor_system,
                            ne.anchor_identifier,
                            ne.anchor_system,
                            ne.anchor_identifier
                        )), 1, 16) AS claim_id,
                        ne.anchor_system AS source_system,
                        ne.anchor_identifier AS source_identifier,
                        ne.anchor_identifier AS raw_value,
                        ne.entity_kind,
                        ne.anchor_system AS holder_system,
                        ne.anchor_identifier AS holder_identifier,
                        ne._connector_name || '@' || ne._connector_version AS claim_source,
                        CAST(NULL AS VARCHAR) AS upstream_status,
                        CAST(NULL AS DATE) AS valid_from,
                        CAST(NULL AS DATE) AS valid_through,
                        ne.evidence_locator AS locator,
                        ne.source_sha256
                    FROM new_entities AS ne
                    UNION ALL
                    SELECT
                        'clm-' || substr(sha256(concat_ws('|',
                            c.method_version,
                            c.evidence_locator,
                            c.source_system,
                            c.source_identifier,
                            c.anchor_system,
                            c.anchor_identifier,
                            COALESCE(CAST(c.valid_from AS VARCHAR), 'None')
                        )), 1, 16) AS claim_id,
                        c.source_system,
                        c.source_identifier,
                        c.source_identifier AS raw_value,
                        c.entity_kind,
                        c.anchor_system AS holder_system,
                        c.anchor_identifier AS holder_identifier,
                        c.method_version AS claim_source,
                        CAST(NULL AS VARCHAR) AS upstream_status,
                        c.valid_from,
                        c.valid_through,
                        c.evidence_locator AS locator,
                        c.source_sha256
                    FROM conn_id AS c
                )
                """
            )
            con.execute("DROP TABLE IF EXISTS new_entities")
            con.execute("CHECKPOINT")
            con.execute(
                """
                CREATE TABLE _new_l1_winners AS
                SELECT MIN(struct_pack(
                    vf := COALESCE(CAST(valid_from AS VARCHAR), ''),
                    vt := COALESCE(CAST(valid_through AS VARCHAR), ''),
                    loc := COALESCE(locator, ''),
                    rn := _rn
                )).rn AS win_rn
                FROM _new_l1_raw
                GROUP BY claim_id
                """
            )
            con.execute(
                """
                CREATE TABLE new_l1_claims AS
                SELECT
                    n.claim_id, n.source_system, n.source_identifier, n.raw_value, n.entity_kind,
                    n.holder_system, n.holder_identifier, n.claim_source, n.upstream_status,
                    n.valid_from, n.valid_through, n.locator, n.source_sha256
                FROM _new_l1_raw AS n
                SEMI JOIN _new_l1_winners AS w ON w.win_rn = n._rn
                ANTI JOIN (SELECT claim_id FROM base_claims) AS b ON b.claim_id = n.claim_id
                """
            )
            con.execute("DROP TABLE IF EXISTS _new_l1_raw")
            con.execute("DROP TABLE IF EXISTS _new_l1_winners")
            con.execute("CHECKPOINT")

            _write_query_aligned_parquet(
                con,
                """
                SELECT
                    claim_id, source_system, source_identifier, raw_value, entity_kind,
                    holder_system, holder_identifier, claim_source, upstream_status,
                    valid_from, valid_through, locator, source_sha256
                FROM base_claims
                UNION ALL
                SELECT
                    claim_id, source_system, source_identifier, raw_value, entity_kind,
                    holder_system, holder_identifier, claim_source, upstream_status,
                    valid_from, valid_through, locator, source_sha256
                FROM new_l1_claims
                """,
                pq.read_schema(base.tables["source/bundle-identifier-claims"]),
                stage_dir / "tables/source/bundle-identifier-claims.parquet",
            )
            flushed_aliases.add("source/bundle-identifier-claims")

            # Stream updated provenance/l1_holder_index.parquet (strictly base_l1_holders UNION new_l1_claims;
            # NEVER scans source/irs-exempt-organizations-ref!).
            l1_holders_sql = """
                SELECT source_system, source_identifier, source_sha256
                FROM base_l1_holders
                UNION
                SELECT source_system, source_identifier, source_sha256
                FROM new_l1_claims
                ORDER BY source_system, source_identifier, source_sha256
            """

            # ------------------------------------------------------------------
            # Stage 4H: Materialize remaining L0/L1/L2/L3 + prior/* + provenance/*
            # ------------------------------------------------------------------
            merged_sql_tables: dict[str, str] = {
                "original/originals": "merged_originals",
                "original/acquisitions": "merged_acquisitions",
                "source/bundle-identifier-claims": "merged_claims",
                "source/relationship-mentions": "merged_mentions",
                "linked/people": "merged_people",
                "linked/organizations": "merged_orgs",
                "linked/entity-identifiers": "merged_identifiers",
                "linked/entity-matches": "merged_matches",
                "linked/entity-labels": "merged_labels",
                "linked/entity-relationships": "merged_relationships",
                "linked/entity-judgements": "merged_judgements",
                "linked/review-queue": "merged_review_queue",
            }

            for alias, base_path in sorted(base.tables.items()):
                if alias in flushed_aliases:
                    continue
                dst_path = stage_dir / "tables" / f"{alias}.parquet"
                sql_table = merged_sql_tables.get(alias)
                if sql_table is None:
                    _copy_file_verbatim(base_path, dst_path)
                else:
                    target_schema = pq.read_schema(base_path)
                    _write_query_aligned_parquet(con, f"SELECT * FROM {sql_table}", target_schema, dst_path)

            for _tmp_tbl in ("merged_originals", "merged_acquisitions", "merged_review_queue"):
                con.execute(f"DROP TABLE IF EXISTS {_tmp_tbl}")
            con.execute("CHECKPOINT")

            # Copy prior comparands verbatim so guard:judgement-history-preserved and
            # guard:settled-queue-rows-preserved compare against the frozen base snapshot!
            _copy_file_verbatim(base.prior_judgements, stage_dir / "prior/entity-judgements.parquet")
            _copy_file_verbatim(base.prior_review_queue, stage_dir / "prior/review-queue.parquet")

            # Write updated l1_holder_index.parquet & seed-manifest.json.
            _write_query_aligned_parquet(
                con,
                l1_holders_sql,
                L1_HOLDER_INDEX_SCHEMA,
                stage_dir / "provenance/l1_holder_index.parquet",
            )
            _copy_file_verbatim(base.seed_manifest, stage_dir / "provenance/seed-manifest.json")

            _commit_stage_dir(stage_dir, output_dir)
        except BaseException:
            shutil.rmtree(stage_dir, ignore_errors=True)
            raise
        finally:
            con.close()

    merged_source_specs = (*(dict(s) for s in base.manifest.source_specs), *new_source_specs)
    return EngineBuildResult(
        tables_dir=output_dir / "tables",
        source_specs=merged_source_specs,
        connector_summaries=tuple(connector_summaries),
        l1_holder_index_path=output_dir / "provenance/l1_holder_index.parquet",
    )


__all__ = [
    "PHASE_CACHE_MANIFEST_FILENAME",
    "PHASE_CACHE_SCHEMA_VERSION",
    "ConnectorEngineError",
    "ConnectorRegistrationError",
    "EngineBuildResult",
    "EngineOptions",
    "PhaseCacheCorruptionError",
    "PlannedPhase",
    "StatutoryWallViolationError",
    "UnissuedAnchorError",
    "compute_phase_key",
    "connector_phase",
    "partition_connector_phases",
    "plan_connector_phases",
    "resolve_ledger_head_sha256",
    "run_connectors",
    "verify_phase_cache_entry",
    "verify_phase_cache_external_sidecars",
]
