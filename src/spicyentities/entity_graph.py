"""Build the directed entity network, compact CSR Parquet, and Six-Degrees BiBFS (ss-yceh).

`links` is the current, undisputed graph (including E5 `assumed_open` SEC roles labeled via
`certainty`). `strict_links` is the opt-in view excluding `assumed_open` inferences.
`entity_facts` retains the complete evidence, including historical and disputed assertions.
The views share the same compressed sparse row (CSR) tables. Never infer a reverse assertion.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from hashlib import file_digest, sha256
import heapq
import json
import math
import os
from pathlib import Path
import re
import sys
import tempfile
from types import MappingProxyType
from typing import Any, Literal
import weakref

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import ddk_sidecar, publish_public, schema_contract
from .guards import _sql_key
from .paths import REPO_ROOT
from .statutory_agent_stoplist import matches_seed_agent_name

# Canonical schema-contract-derived constants (ss-np0z + ss-mmpu; zero duplicate hardcoded literals).
_CONTRACT_OWNERSHIP_ORIENTATION: Mapping[str, str] = schema_contract.ownership_predicate_orientation()
_CONTRACT_SCC_PREDICATES: frozenset[str] = schema_contract.scc_ownership_predicates()

# Exact 15 equity-ownership predicates (11 child_to_parent + 4 parent_to_child) quarantined by
# oriented Tarjan SCC. Excludes cms_managing_control_of and succession predicates.
OWNERSHIP_SCC_ORIENTATION: Mapping[str, str] = MappingProxyType(
    {
        pred: _CONTRACT_OWNERSHIP_ORIENTATION[pred]
        for pred in sorted(_CONTRACT_SCC_PREDICATES)
    }
)
OWNERSHIP_SCC_PREDICATES: tuple[str, ...] = tuple(OWNERSHIP_SCC_ORIENTATION.keys())

# Child -> parent equity ownership predicates (11 predicates, derived from schema_contract.v1.json).
# Derived alpha-ICON ultimate_controller rows live strictly in derived_ultimate_controllers.parquet
# and never enter projected_relationships or csr_edges.
PARENT_PREDICATES: tuple[str, ...] = tuple(
    pred
    for pred, orientation in OWNERSHIP_SCC_ORIENTATION.items()
    if orientation == "child_to_parent"
)

RELATIONSHIP_FAMILIES: tuple[str, ...] = schema_contract.relationship_families()
GRAPH_FAMILY_SHARDS_DIR = "graph"
FAMILY_SHARD_MAX_BYTES = 64 * 1024 * 1024  # Aligned with 64 MiB v2 shard cap

_FAMILY_PREDICATES: Mapping[str, frozenset[str]] = schema_contract.family_predicates()
_PREDICATE_TO_FAMILY: Mapping[str, str] = schema_contract.predicate_to_family()
_PREDICATE_TEMPORALITY: Mapping[str, str] = schema_contract.predicate_temporality()
PERIODIC_FILING_PREDICATES: frozenset[str] = frozenset(
    pred for pred, temp in _PREDICATE_TEMPORALITY.items() if temp == "periodic_filing"
)
GRANTS_PAYMENTS_PREDICATES: frozenset[str] = _FAMILY_PREDICATES["grants_payments"]
_FORBIDDEN_INTERNAL_TABLES: frozenset[str] = schema_contract.forbidden_internal_tables()
_FORBIDDEN_TABLE_PREFIXES: tuple[str, ...] = schema_contract.forbidden_table_prefixes()

# Periodic filing predicates where the reporting/filing entity is the object endpoint
# (e.g. SEC Exhibit 21: subject=subsidiary, object=10-K parent filer).
_OBJECT_FILER_PERIODIC_PREDICATES: frozenset[str] = frozenset(
    {
        "pudl_ex21_subsidiary_of",
    }
)


def classify_relationship_family(rel_type: str) -> str | None:
    """Classify a standing ``relationship_type`` into one of the 6 canonical CSR families (or ``None``).

    Authoritative lookup uses ``schema_contract.v1.json`` (100% of ``guards.RELATIONSHIP_TYPES``);
    ambiguous substrings like ``grant``, ``payment``, or ``vendor`` are never guessed by fallback.
    """
    norm = rel_type.strip().lower()
    explicit = _PREDICATE_TO_FAMILY.get(norm)
    if explicit is not None:
        return explicit
    if norm.startswith(("fara_", "lobby")):
        return "lobbying_fara"
    if any(tok in norm for tok in ("sanction", "exclusion", "excluded", "debar", "ofac")):
        return "sanctions_exclusions"
    if any(tok in norm for tok in ("owner", "parent", "subsidiary", "chow")):
        return "ownership_control"
    if any(tok in norm for tok in ("director", "officer", "manager", "fiduciary", "trustee", "chair")):
        return "boards_leadership"
    return None


PUBLICATION_V2_SCHEMA_VERSION = "spicyentities.publication.v2"
GRAPH_SCHEMA_VERSION = "2"
SUPPORTED_GRAPH_SCHEMA_VERSIONS: frozenset[str] = frozenset({"1", "2"})
CSR_VERSION = "2"
CSR_ORDERING = "current_first"
SIX_DEGREES_SQL_PATH = REPO_ROOT / "sql" / "six_degrees.sql"

HUB_CLASSES: tuple[str, ...] = schema_contract.hub_classes()
CONDUIT_HUB_CLASSES: frozenset[str] = frozenset(schema_contract.conduit_hub_classes())

CSR_MIN_VALID_DATE = date(1900, 1, 1)
CSR_MAX_FUTURE_YEARS = 10

GrantBridgeMode = Literal["none", "civic_bridges", "2core_100k", "2core_all"]
GRANT_BRIDGE_MODES: tuple[str, ...] = ("none", "civic_bridges", "2core_100k", "2core_all")
DEFAULT_RECENT_CIVIC_MONTHS = 36
MAX_RECENT_CIVIC_MONTHS = 1200  # 100-year upper bound preventing calendar overflow
DEFAULT_GRANT_BRIDGE_MIN_USD = 100_000.0
RECENT_CIVIC_CSR_SCOPE = "recent_36m_civic"

# Strict KILL-4 DAF conduit pattern complementing classify_hub_class(daf_conduit) so
# opt-in grant-bridge CSR exports never introduce DAF pass-through shortcuts.
_STRICT_DAF_CONDUIT_RE = re.compile(
    r"(fidelity.*charitable|schwab.*charitable|vanguard.*charitable|"
    r"national\s+philanthropic\s+trust|american\s+endowment\s+foundation|"
    r"renaissance\s+charitable|goldman\s+sachs\s+philanthropy|"
    r"morgan\s+stanley.*gift|donor.?advised|dafgiving|charitable\s+gift\s+fund|"
    r"ayco\s+charitable|national\s+christian\s+charitable|jewish\s+communal\s+fund|"
    r"silicon\s+valley\s+community\s+foundation|greater\s+kansas\s+city\s+community|"
    r"benevity|american\s+online\s+giving|blackbaud\s+giving|network\s+for\s+good|"
    r"bright\s+funds|charities\s+aid\s+foundation|yourcause|uk\s+online\s+giving|"
    r"paypal\s+giving|cybergrants|frontstream|tides\s+foundation|"
    r"amalgamated\s+charitable|impactassets|bank\s+of\s+america\s+charitable|"
    r"bny\s+mellon\s+charitable|jp\s+morgan\s+charitable|u\.s\.\s+charitable\s+gift|"
    r"raymond\s+james\s+charitable|edward\s+jones\s+charitable|"
    r"ameriprise.*charitable|thrivent\s+charitable)",
    re.IGNORECASE,
)

HUB_PENALTY_MODES: tuple[str, ...] = ("0", "log", "0.5", "1.0")
HubPenaltyMode = Literal["log", "0", "0.5", "1.0", "none", "sqrt", "ra"]
_HUB_PENALTY_ALIASES: Mapping[str, str] = {
    "0": "0",
    "none": "0",
    "log": "log",
    "0.5": "0.5",
    "sqrt": "0.5",
    "1.0": "1.0",
    "ra": "1.0",
}

_GOV_CHAMBER_ORG_KINDS: frozenset[str] = frozenset(
    {
        "legislative_body",
        "state_legislative_body",
        "federal_agency",
        "court",
        "congressional_committee",
        "state_legislative_committee",
    }
)
_DAF_ORG_KINDS: frozenset[str] = frozenset(
    {"irs990_grantor", "irs990_grant_recipient", "irs_exempt_organization"}
)
_DAF_NAME_RE = re.compile(
    r"\b(charitable\s+(gift\s+)?fund|charitable\s+endowment|giving\s+fund|giving\s+foundation|"
    r"philanthropic\s+trust|endowment\s+foundation|donor\s+advised|network\s+for\s+good|"
    r"charities\s+aid\s+foundation)\b",
    re.IGNORECASE,
)


def normalize_hub_penalty_mode(mode: str) -> str:
    """Normalize a ``hub_penalty_mode`` (canonical ``'0'|'log'|'0.5'|'1.0'`` or alias ``'none'|'sqrt'|'ra'``)."""
    if not isinstance(mode, str):
        raise ValueError(f"Unsupported hub_penalty_mode {mode!r}; expected a string")
    canonical = _HUB_PENALTY_ALIASES.get(mode.strip().lower())
    if canonical is None:
        raise ValueError(
            f"Unsupported hub_penalty_mode {mode!r}; expected one of {sorted(_HUB_PENALTY_ALIASES)}"
        )
    return canonical


def _node_hub_cost(deg: int, canonical_mode: str) -> float:
    """Return intermediate-node additive cost for canonical ``hub_penalty_mode``."""
    if canonical_mode == "0":
        return 0.0
    if canonical_mode == "log":
        return math.log2(max(deg, 2))
    if canonical_mode == "0.5":
        return math.sqrt(1.0 + max(deg, 1))
    if canonical_mode == "1.0":
        return float(1 + max(deg, 1))
    raise ValueError(f"Unsupported canonical hub_penalty_mode {canonical_mode!r}")


def classify_hub_class(
    *,
    entity_kind: int,
    org_kind: str | None,
    canonical_name: str,
    total_degree: int,
    link_degree: int,
    granted_to_degree: int = 0,
    gleif_fund_active_degree: int = 0,
    state_corp_mgr_degree: int = 0,
) -> str:
    """Classify an entity's conduit ``hub_class`` deterministically in priority order.

    Natural persons (``entity_kind == 0``) always classify as ``"none"``.
    Priority order:
      1. ``"gov_chamber"``
      2. ``"daf_conduit"``
      3. ``"fund_custodian"``
      4. ``"registered_agent"``
      5. ``"none"``
    """
    if entity_kind == 0:
        return "none"
    ok = (org_kind or "").strip().lower()
    if ok in _GOV_CHAMBER_ORG_KINDS and max(total_degree, link_degree) >= 500:
        return "gov_chamber"
    if ok in _DAF_ORG_KINDS and (
        (
            granted_to_degree >= 500
            and (granted_to_degree / max(total_degree, 1)) >= 0.80
            and bool(_DAF_NAME_RE.search(canonical_name or ""))
        )
        or granted_to_degree >= 5_000
    ):
        return "daf_conduit"
    if gleif_fund_active_degree >= 250 and (gleif_fund_active_degree / max(link_degree, 1)) >= 0.75:
        return "fund_custodian"
    if (state_corp_mgr_degree >= 100 and matches_seed_agent_name(canonical_name)) or (
        ok == "state_registered_entity"
        and total_degree >= 500
        and matches_seed_agent_name(canonical_name)
    ):
        return "registered_agent"
    return "none"


# Edge flags bitmask (graph_topology.parquet `flags: uint8`), derived from schema_contract.v1.json
_CONTRACT_EDGE_FLAGS: Mapping[str, int] = schema_contract.edge_flags()
FLAG_IS_CURRENT = _CONTRACT_EDGE_FLAGS["is_current"]            # bit0 (1)
FLAG_ASSUMED_OPEN = _CONTRACT_EDGE_FLAGS["assumed_open"]        # bit1 (2)
FLAG_SOURCE_CONFLICT = _CONTRACT_EDGE_FLAGS["source_conflict"]  # bit2 (4)
FLAG_CYCLE_QUARANTINED = _CONTRACT_EDGE_FLAGS["cycle_quarantined"]  # bit3 (8)
FLAG_CONFLICT = _CONTRACT_EDGE_FLAGS["conflict"]                # bit4 (16; bit2 | bit3)
FLAG_IS_LINK = _CONTRACT_EDGE_FLAGS["is_link"]                  # bit5 (32; bit0 & !bit4)
FLAG_IS_STRICT_LINK = _CONTRACT_EDGE_FLAGS["is_strict_link"]    # bit6 (64; bit5 & !bit1)
FLAG_RESERVED_BIT7 = _CONTRACT_EDGE_FLAGS["forbidden_reserved"]  # bit7 (128)
HARD_NEVER_TRAVERSE_MASK = _CONTRACT_EDGE_FLAGS["hard_never_traverse_mask"]  # 156


def _add_years_clamped(d: date, years: int) -> date:
    target_year = d.year + years
    try:
        return d.replace(year=target_year)
    except ValueError:
        return d.replace(year=target_year, day=28)


def _subtract_months_clamped(d: date, months: int) -> date:
    if not _is_non_bool_int(months) or months < 0:
        raise ValueError(f"Expected non-negative integer months, got {months!r}")
    total_months = (d.year * 12 + (d.month - 1)) - months
    year, month0 = divmod(total_months, 12)
    month = month0 + 1
    day = d.day
    while True:
        try:
            return date(year, month, day)
        except ValueError:
            day -= 1


def _coerce_date_value(value: Any, *, field_name: str, allow_iso_str: bool = True) -> date | None:
    """Coerce ``date`` / ``datetime`` (and optionally ISO ``str``) to ``date`` fail-closed."""
    if value is None:
        return None
    if isinstance(value, bool):
        raise TypeError(f"{field_name}: expected date/datetime, got bool {value!r}")
    # Check datetime BEFORE date because datetime is a subclass of date in Python.
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if allow_iso_str and isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return date.fromisoformat(text)
        except ValueError:
            try:
                return datetime.fromisoformat(text.replace("Z", "+00:00")).date()
            except ValueError as exc:
                raise ValueError(f"{field_name}: invalid ISO date string {value!r}") from exc
    raise TypeError(f"{field_name}: unsupported date value {value!r} ({type(value).__name__})")


def _scrub_sentinel_date(value: date | None, *, as_of: date | None) -> date | None:
    """Scrub absurd ancient (< 1900-01-01) or far-future (> as_of + 10y) sentinel dates to None."""
    if value is None:
        return None
    if value < CSR_MIN_VALID_DATE:
        return None
    if as_of is not None and value > _add_years_clamped(as_of, CSR_MAX_FUTURE_YEARS):
        return None
    return value


def _estimate_csr_array_bytes(num_nodes: int, num_edges: int) -> int:
    """Exact browser CSR TypedArray byte footprint (spicydash graphCore.ts:276)."""
    return (num_nodes + 1) * 4 + num_nodes * 10 + num_edges * 2 * 12


def latest_filing_active(
    edges: pa.Table,
    *,
    as_of: date | datetime | None = None,
    cadence_tolerance_days: int = 0,
) -> pa.Table:
    """Tag source-cadence periodic freshness (``latest_filing_active: bool``) on an edge table.

    Applies strictly to ``periodic_filing`` predicates from ``schema_contract.predicate_temporality()``
    (standing and ``dated_event`` predicates always receive ``False``) and fails closed on every
    conflict/quarantine indicator (``conflict``, ``source_conflict``, ``cycle_quarantined``,
    ``(flags & HARD_NEVER_TRAVERSE_MASK) != 0``, and ``NULL`` flags). Scrubs sentinel dates
    (``< 1900-01-01`` or ``> as_of + 10 years``) prior to period aggregation; rows with scrubbed
    sentinel dates can never be marked active even when ``is_current=True``.

    Valid control against zombie edges:
      - When a source ``(predicate, asserted_by)`` advances to a newer completed filing period
        ``T2 > T1``, any edge with ``valid_through < T2 - cadence_tolerance_days`` is deactivated
        (even if ``is_current=True``).
      - When the same filer ``(predicate, asserted_by, filer_entity)`` files a newer period
        ``T_filer > vt`` omitting an earlier edge, that earlier edge is deactivated even if
        ``T_filer > as_of`` or within ``cadence_tolerance_days``. For object-as-filer periodic
        predicates (e.g. ``pudl_ex21_subsidiary_of``), ``filer_entity`` keys on ``object_entity_id``
        / ``dst_index`` rather than the subsidiary subject.
    """
    if not _is_non_bool_int(cadence_tolerance_days) or cadence_tolerance_days < 0:
        raise ValueError(
            f"cadence_tolerance_days must be a non-negative integer, got {cadence_tolerance_days!r}"
        )
    resolved_as_of = _coerce_date_value(as_of, field_name="as_of", allow_iso_str=False)

    cols = set(edges.column_names)
    pred_col = "relationship_type" if "relationship_type" in cols else ("kind" if "kind" in cols else None)
    if pred_col is None:
        raise ValueError("latest_filing_active requires a 'relationship_type' or 'kind' column")
    if "valid_through" not in cols:
        raise ValueError("latest_filing_active requires a 'valid_through' column")

    n_rows = edges.num_rows
    if n_rows == 0:
        flag_arr = pa.array([], type=pa.bool_())
        if "latest_filing_active" in cols:
            return edges.set_column(
                edges.schema.get_field_index("latest_filing_active"),
                "latest_filing_active",
                flag_arr,
            )
        return edges.append_column("latest_filing_active", flag_arr)

    if resolved_as_of is None and "as_of" in cols:
        as_of_vals = [
            coerced
            for raw_ao in edges["as_of"].to_pylist()
            if (coerced := _coerce_date_value(raw_ao, field_name="as_of", allow_iso_str=True)) is not None
        ]
        if as_of_vals:
            resolved_as_of = max(as_of_vals)

    preds = edges[pred_col].to_pylist()
    raw_vts = [
        _coerce_date_value(vt, field_name="valid_through", allow_iso_str=True)
        for vt in edges["valid_through"].to_pylist()
    ]
    sources = edges["asserted_by"].to_pylist() if "asserted_by" in cols else [""] * n_rows
    is_currents = edges["is_current"].to_pylist() if "is_current" in cols else [False] * n_rows
    conflicts = edges["conflict"].to_pylist() if "conflict" in cols else [False] * n_rows
    src_conflicts = edges["source_conflict"].to_pylist() if "source_conflict" in cols else [False] * n_rows
    cyc_quars = edges["cycle_quarantined"].to_pylist() if "cycle_quarantined" in cols else [False] * n_rows
    raw_flags = edges["flags"].to_pylist() if "flags" in cols else None

    subj_col = (
        "subject_entity_id"
        if "subject_entity_id" in cols
        else ("src_index" if "src_index" in cols else None)
    )
    obj_col = (
        "object_entity_id"
        if "object_entity_id" in cols
        else ("dst_index" if "dst_index" in cols else None)
    )
    subjects = edges[subj_col].to_pylist() if subj_col is not None else [None] * n_rows
    objects = edges[obj_col].to_pylist() if obj_col is not None else [None] * n_rows

    def _is_row_excluded(idx: int) -> bool:
        # Fail closed on True OR NULL conflict/quarantine flags and hard-never-traverse bits.
        c = conflicts[idx]
        if c is None or bool(c):
            return True
        sc_flag = src_conflicts[idx]
        if sc_flag is None or bool(sc_flag):
            return True
        cq_flag = cyc_quars[idx]
        if cq_flag is None or bool(cq_flag):
            return True
        if raw_flags is not None:
            fval = raw_flags[idx]
            if fval is None or isinstance(fval, bool) or (int(fval) & HARD_NEVER_TRAVERSE_MASK) != 0:
                return True
        return False

    excluded_rows = [_is_row_excluded(i) for i in range(n_rows)]
    scrubbed_vts: list[date | None] = [
        _scrub_sentinel_date(vt, as_of=resolved_as_of) for vt in raw_vts
    ]
    had_sentinel_vts: list[bool] = [
        raw_vt is not None and scrubbed_vt is None
        for raw_vt, scrubbed_vt in zip(raw_vts, scrubbed_vts, strict=True)
    ]

    # Pass 1: Compute per-(predicate, source) latest observed period (preferring completed <= as_of
    # when present so sparse early-filed next-quarter rows do not wipe out the latest completed
    # corpus period for other filers) AND per-(predicate, source, filer) latest observed period
    # across ALL non-excluded, non-sentinel valid periods.
    source_latest_completed: dict[tuple[str, str], date] = {}
    source_latest_any: dict[tuple[str, str], date] = {}
    entity_latest: dict[tuple[str, str, Any], date] = {}

    for i in range(n_rows):
        pred = preds[i]
        if excluded_rows[i] or not isinstance(pred, str) or pred not in PERIODIC_FILING_PREDICATES:
            continue
        vt = scrubbed_vts[i]
        if vt is None:
            continue
        src_str = str(sources[i]) if sources[i] is not None else ""
        src_key = (pred, src_str)
        prev_any = source_latest_any.get(src_key)
        if prev_any is None or vt > prev_any:
            source_latest_any[src_key] = vt
        if resolved_as_of is None or vt <= resolved_as_of:
            prev_comp = source_latest_completed.get(src_key)
            if prev_comp is None or vt > prev_comp:
                source_latest_completed[src_key] = vt
        filer = objects[i] if (pred in _OBJECT_FILER_PERIODIC_PREDICATES and obj_col is not None) else subjects[i]
        if filer is not None:
            ent_key = (pred, src_str, filer)
            prev_ent = entity_latest.get(ent_key)
            if prev_ent is None or vt > prev_ent:
                entity_latest[ent_key] = vt

    tol = timedelta(days=cadence_tolerance_days)
    out_flags: list[bool] = []
    for i in range(n_rows):
        pred = preds[i]
        if excluded_rows[i] or not isinstance(pred, str) or pred not in PERIODIC_FILING_PREDICATES:
            out_flags.append(False)
            continue
        if had_sentinel_vts[i]:
            out_flags.append(False)
            continue
        src_str = str(sources[i]) if sources[i] is not None else ""
        filer = objects[i] if (pred in _OBJECT_FILER_PERIODIC_PREDICATES and obj_col is not None) else subjects[i]
        ent_max = entity_latest.get((pred, src_str, filer)) if filer is not None else None
        src_key = (pred, src_str)
        src_max = source_latest_completed.get(src_key) or source_latest_any.get(src_key)
        vt = scrubbed_vts[i]
        # Valid control: a strictly newer filer period or newer source period deactivates stale
        # rows unconditionally (even when is_current=True).
        if vt is not None and ent_max is not None and vt < ent_max:
            out_flags.append(False)
            continue
        if vt is not None and src_max is not None and vt < (src_max - tol):
            out_flags.append(False)
            continue
        is_cur = is_currents[i]
        if is_cur is not None and bool(is_cur):
            out_flags.append(True)
            continue
        if vt is None or src_max is None:
            out_flags.append(False)
            continue
        out_flags.append(vt >= (src_max - tol))

    flag_arr = pa.array(out_flags, type=pa.bool_())
    if "latest_filing_active" in cols:
        return edges.set_column(
            edges.schema.get_field_index("latest_filing_active"),
            "latest_filing_active",
            flag_arr,
        )
    return edges.append_column("latest_filing_active", flag_arr)

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_SAFE_PART_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._=-]{1,128}$")
_REQUIRED_GRAPH_TABLES = ("projected_relationships", "people", "organizations")

GRAPH_TOPOLOGY_SCHEMA = pa.schema(
    [
        pa.field("edge_idx", pa.int32(), nullable=False),
        pa.field("src_idx", pa.int32(), nullable=False),
        pa.field("dst_idx", pa.int32(), nullable=False),
        pa.field("rel_type_id", pa.int16(), nullable=False),
        pa.field("flags", pa.uint8(), nullable=False),
        pa.field("valid_from", pa.date32(), nullable=True),
        pa.field("valid_through", pa.date32(), nullable=True),
        pa.field("episode_count", pa.int32(), nullable=False),
    ]
)

GRAPH_NODES_SCHEMA = pa.schema(
    [
        pa.field("node_idx", pa.int32(), nullable=False),
        pa.field("entity_id", pa.string(), nullable=False),
        pa.field("entity_kind", pa.int8(), nullable=False),
        pa.field("out_offset", pa.int32(), nullable=False),
        pa.field("out_degree", pa.int32(), nullable=False),
        pa.field("in_degree", pa.int32(), nullable=False),
        pa.field("link_degree", pa.int32(), nullable=False),
        pa.field("strict_degree", pa.int32(), nullable=False),
        pa.field("canonical_name", pa.string(), nullable=False),
    ]
)

GRAPH_NODES_LEGACY_SCHEMA = pa.schema(
    [
        pa.field("node_idx", pa.int32(), nullable=False),
        pa.field("node", pa.string(), nullable=False),
        pa.field("entity_id", pa.string(), nullable=False),
        pa.field("entity_kind", pa.int8(), nullable=False),
        pa.field("out_offset", pa.int32(), nullable=False),
        pa.field("out_degree", pa.int32(), nullable=False),
        pa.field("in_degree", pa.int32(), nullable=False),
        pa.field("link_degree", pa.int32(), nullable=False),
        pa.field("strict_degree", pa.int32(), nullable=False),
        pa.field("canonical_name", pa.string(), nullable=False),
    ]
)

GRAPH_NODES_ACTIVE_SCHEMA = pa.schema(
    [
        pa.field("node_idx", pa.int32(), nullable=False),
        pa.field("entity_id", pa.string(), nullable=False),
        pa.field("entity_kind", pa.int8(), nullable=False),
        pa.field("out_offset", pa.int32(), nullable=False),
        pa.field("current_out_degree", pa.int32(), nullable=False),
        pa.field("out_degree", pa.int32(), nullable=False),
        pa.field("in_degree", pa.int32(), nullable=False),
        pa.field("link_degree", pa.int32(), nullable=False),
        pa.field("strict_degree", pa.int32(), nullable=False),
        pa.field("hub_class", pa.string(), nullable=False),
        pa.field("canonical_name", pa.string(), nullable=False),
    ]
)

_CSR_ROW_GROUP_SIZE = 65_536
_CSR_ZSTD_LEVEL = 6
_INT32_MAX = (1 << 31) - 1
_INT16_MAX = (1 << 15) - 1


@dataclass(frozen=True, slots=True)
class _GraphTablePartPin:
    """One verified Parquet part pin from a v1 or v2 publication manifest."""

    part_id: str
    local_path: Path | None
    sha256: str
    size: int
    rows: int
    partition_values: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class _GraphTablePin:
    """Unified single-part (v1) or multi-part (v2) public table pin."""

    table_name: str
    sha256: str
    size: int
    rows: int
    audience: str
    parts: tuple[_GraphTablePartPin, ...]
    partition_keys: tuple[str, ...] = ()
    local_path: Path | None = None


@dataclass(frozen=True, slots=True)
class _LoadedPublicRelease:
    """Unified validated local publication release supporting v1 and v2 manifests."""

    schema_version: str
    release_id: str
    lock_sha256: str
    published_at: str
    tables: Mapping[str, _GraphTablePin]


def _is_non_bool_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _safe_v2_rel_path(raw: Any, *, label: str) -> str:
    """Validate a relative path inside public_dir (allows Hive key=value segments, bans traversal)."""
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"{label}: missing relative path")
    if "\x00" in raw or "\\" in raw or raw.startswith("/") or raw.endswith("/"):
        raise ValueError(f"{label}: unsafe relative path {raw!r}")
    segments = raw.split("/")
    for seg in segments:
        if seg in ("", ".", "..") or not _SAFE_PART_SEGMENT_RE.fullmatch(seg):
            raise ValueError(f"{label}: invalid path segment {seg!r} in {raw!r}")
    return raw


def _is_forbidden_table_name(name: str) -> bool:
    low = name.strip().lower()
    alt = low.replace("-", "_")
    if low in _FORBIDDEN_INTERNAL_TABLES or alt in _FORBIDDEN_INTERNAL_TABLES:
        return True
    return any(
        low.startswith(pref) or alt.startswith(pref)
        for pref in _FORBIDDEN_TABLE_PREFIXES
    )


def _parse_local_publication_v2(manifest: Mapping[str, Any], *, public_dir: Path) -> _LoadedPublicRelease:
    """Fail-closed local parser for `spicyentities.publication.v2` with multi-part `parts[]`."""
    if not isinstance(manifest, Mapping):
        raise ValueError("publication.v2.json must be a JSON object")
    if manifest.get("schemaVersion") != PUBLICATION_V2_SCHEMA_VERSION:
        raise ValueError(
            f"Unsupported publication schemaVersion {manifest.get('schemaVersion')!r}; "
            f"expected {PUBLICATION_V2_SCHEMA_VERSION!r}"
        )
    audit = manifest.get("privacyAudit")
    if not isinstance(audit, Mapping) or audit.get("passed") is not True:
        raise ValueError(
            "Fail-closed privacy refusal: publication.v2.json is missing privacyAudit.passed == true"
        )
    release_id = manifest.get("releaseId")
    lock_sha256 = manifest.get("lockSha256")
    published_at = manifest.get("publishedAt")
    if not isinstance(release_id, str) or not release_id.strip():
        raise ValueError("publication.v2.json missing valid releaseId")
    if not isinstance(lock_sha256, str) or not _HEX64_RE.fullmatch(lock_sha256):
        raise ValueError(f"publication.v2.json has invalid lockSha256: {lock_sha256!r}")
    if not isinstance(published_at, str) or not published_at.strip():
        raise ValueError("publication.v2.json missing valid publishedAt")

    raw_tables = manifest.get("tables")
    if not isinstance(raw_tables, Mapping) or not raw_tables:
        raise ValueError("publication.v2.json missing non-empty tables mapping")

    for name in sorted(raw_tables):
        if _is_forbidden_table_name(str(name)):
            raise ValueError(
                f"Fail-closed privacy refusal: forbidden internal table {name!r} in publication.v2.json"
            )

    missing_required = [name for name in _REQUIRED_GRAPH_TABLES if name not in raw_tables]
    if missing_required:
        raise ValueError(
            f"publication.v2.json is missing required graph table(s): {', '.join(missing_required)}"
        )

    resolved_public_dir = public_dir.resolve(strict=True)
    parsed_tables: dict[str, _GraphTablePin] = {}

    for name, entry in raw_tables.items():
        if not isinstance(entry, Mapping):
            raise ValueError(f"{name}: table entry must be a JSON object")
        audience = entry.get("audience")
        if audience != "publishable":
            raise ValueError(
                f"Fail-closed privacy refusal: table {name!r} has audience={audience!r}, expected 'publishable'"
            )
        t_rows = entry.get("rows")
        t_bytes = entry.get("bytes")
        if not _is_non_bool_int(t_rows) or t_rows < 0:
            raise ValueError(f"{name}: invalid row count {t_rows!r}")
        if not _is_non_bool_int(t_bytes) or t_bytes <= 0:
            raise ValueError(f"{name}: invalid byte size {t_bytes!r}")

        raw_pkeys = entry.get("partitionKeys", [])
        if not isinstance(raw_pkeys, list) or not all(isinstance(k, str) for k in raw_pkeys):
            raise ValueError(f"{name}: partitionKeys must be a list of strings")
        if len(set(raw_pkeys)) != len(raw_pkeys):
            raise ValueError(f"{name}: duplicate key in partitionKeys {raw_pkeys!r}")
        partition_keys = tuple(raw_pkeys)
        expected_pkey_set = set(partition_keys)

        raw_parts = entry.get("parts")
        if not isinstance(raw_parts, list) or not raw_parts:
            raise ValueError(f"{name}: publication.v2 table must declare non-empty parts[]")

        seen_part_ids: set[str] = set()
        seen_paths: set[str] = set()
        seen_pvals: set[tuple[tuple[str, str], ...]] = set()
        parts: list[_GraphTablePartPin] = []
        for idx, part in enumerate(raw_parts):
            if not isinstance(part, Mapping):
                raise ValueError(f"{name}.parts[{idx}]: part entry must be a JSON object")
            part_id = part.get("partId")
            if not isinstance(part_id, str) or not part_id.strip():
                raise ValueError(f"{name}.parts[{idx}]: missing partId")
            if part_id in seen_part_ids:
                raise ValueError(f"{name}: duplicate partId {part_id!r} across parts[]")
            seen_part_ids.add(part_id)
            p_sha = part.get("sha256")
            if not isinstance(p_sha, str) or not _HEX64_RE.fullmatch(p_sha):
                raise ValueError(f"{name}.parts[{idx}]: invalid sha256 {p_sha!r}")
            p_bytes = part.get("bytes")
            p_rows = part.get("rows")
            if not _is_non_bool_int(p_bytes) or p_bytes <= 0:
                raise ValueError(f"{name}.parts[{idx}]: invalid byte size {p_bytes!r}")
            if not _is_non_bool_int(p_rows) or p_rows < 0:
                raise ValueError(f"{name}.parts[{idx}]: invalid row count {p_rows!r}")

            raw_pvals = part.get("partitionValues", {})
            if not isinstance(raw_pvals, Mapping):
                raise ValueError(f"{name}.parts[{idx}]: partitionValues must be a JSON object")
            pvals = {str(k): str(v) for k, v in raw_pvals.items()}
            if partition_keys and set(pvals.keys()) != expected_pkey_set:
                raise ValueError(
                    f"{name}.parts[{idx}]: partitionValues keys {sorted(pvals)} != partitionKeys {sorted(expected_pkey_set)}"
                )
            pval_key = tuple(sorted(pvals.items()))
            if pval_key in seen_pvals:
                raise ValueError(f"{name}: duplicate partitionValues {pvals!r} across parts[]")
            seen_pvals.add(pval_key)

            rel_path = _safe_v2_rel_path(part.get("path"), label=f"{name}.parts[{idx}].path")
            if rel_path in seen_paths:
                raise ValueError(f"{name}: duplicate path {rel_path!r} across parts[]")
            seen_paths.add(rel_path)
            cand = (resolved_public_dir / rel_path).resolve()
            if not cand.is_relative_to(resolved_public_dir):
                raise ValueError(f"{name}.parts[{idx}]: local path escapes public_dir: {rel_path!r}")
            local_path = cand if cand.is_file() else None

            parts.append(
                _GraphTablePartPin(
                    part_id=part_id,
                    local_path=local_path,
                    sha256=p_sha,
                    size=p_bytes,
                    rows=p_rows,
                    partition_values=pvals,
                )
            )

        if sum(p.rows for p in parts) != t_rows:
            raise ValueError(
                f"{name}: sum of part rows ({sum(p.rows for p in parts)}) != table rows ({t_rows})"
            )
        if sum(p.size for p in parts) != t_bytes:
            raise ValueError(
                f"{name}: sum of part bytes ({sum(p.size for p in parts)}) != table bytes ({t_bytes})"
            )

        top_sha = entry.get("sha256")
        if top_sha is not None:
            if not isinstance(top_sha, str) or not _HEX64_RE.fullmatch(top_sha):
                raise ValueError(f"{name}: invalid top-level sha256 {top_sha!r}")
            if len(parts) == 1 and top_sha != parts[0].sha256:
                raise ValueError(f"{name}: top-level sha256 differs from single part sha256")
            table_sha = top_sha
        elif len(parts) == 1:
            table_sha = parts[0].sha256
        else:
            digest_input = "\n".join(f"{p.part_id}:{p.sha256}:{p.size}:{p.rows}" for p in parts)
            table_sha = sha256(digest_input.encode("utf-8")).hexdigest()

        parsed_tables[name] = _GraphTablePin(
            table_name=name,
            sha256=table_sha,
            size=t_bytes,
            rows=t_rows,
            audience=audience,
            parts=tuple(parts),
            partition_keys=partition_keys,
            local_path=parts[0].local_path if len(parts) == 1 else None,
        )

    return _LoadedPublicRelease(
        schema_version=PUBLICATION_V2_SCHEMA_VERSION,
        release_id=release_id,
        lock_sha256=lock_sha256,
        published_at=published_at,
        tables=parsed_tables,
    )


def _wrap_v1_publication(pub: ddk_sidecar.ValidatedPublication) -> _LoadedPublicRelease:
    wrapped_tables: dict[str, _GraphTablePin] = {}
    for name, entry in pub.tables.items():
        part = _GraphTablePartPin(
            part_id="single",
            local_path=entry.local_path,
            sha256=entry.sha256,
            size=entry.size,
            rows=entry.rows,
            partition_values={},
        )
        wrapped_tables[name] = _GraphTablePin(
            table_name=entry.table_name,
            sha256=entry.sha256,
            size=entry.size,
            rows=entry.rows,
            audience="publishable",
            parts=(part,),
            partition_keys=(),
            local_path=entry.local_path,
        )
    return _LoadedPublicRelease(
        schema_version=publish_public.SCHEMA_VERSION,
        release_id=pub.release_id,
        lock_sha256=pub.lock_sha256,
        published_at=pub.published_at,
        tables=wrapped_tables,
    )


def _load_public_release(public_dir: Path) -> _LoadedPublicRelease:
    """Load `publication.v2.json` locally when present; else fall back to `publication.v1.json`."""
    pdir = Path(public_dir).resolve(strict=True)
    v2_path = pdir / "publication.v2.json"
    if v2_path.is_symlink() or v2_path.is_file():
        resolved_v2 = v2_path.resolve()
        if not resolved_v2.is_relative_to(pdir):
            raise ValueError(f"publication.v2.json escapes public_dir: {v2_path!r}")
        if not resolved_v2.is_file():
            raise FileNotFoundError(f"Missing publication.v2.json target: {v2_path}")
        raw = json.loads(resolved_v2.read_text(encoding="utf-8"))
        return _parse_local_publication_v2(raw, public_dir=pdir)
    v1_pub = ddk_sidecar.load_publication_manifest(public_dir=pdir, verify_local_export=False)
    return _wrap_v1_publication(v1_pub)


def _read_verified_parquet_part(
    *,
    table_name: str,
    local_path: Path | None,
    expected_size: int,
    expected_sha256: str,
    expected_rows: int,
    columns: list[str] | None,
    optional_columns: Sequence[str] = (),
) -> pa.Table:
    if local_path is None or not local_path.is_file():
        raise FileNotFoundError(f"Missing local public table {table_name}")
    data = local_path.read_bytes()
    if len(data) != expected_size or sha256(data).hexdigest() != expected_sha256:
        raise ValueError(f"{table_name}: public file does not match its pin")
    pf = pq.ParquetFile(pa.BufferReader(data))
    avail = set(pf.schema_arrow.names)
    read_cols = columns
    drop_audience = False
    missing_opt: list[str] = []
    if columns is not None:
        present_opt = [c for c in optional_columns if c in avail and c not in columns]
        missing_opt = [c for c in optional_columns if c not in avail and c not in columns]
        read_cols = [*columns, *present_opt]
        if "audience" not in read_cols:
            read_cols = [*read_cols, "audience"]
            drop_audience = True
    table = pf.read(columns=read_cols)
    if table.num_rows != expected_rows:
        raise ValueError(f"{table_name}: row count differs from publication")
    if "audience" not in table.column_names:
        raise ValueError(f"{table_name}: missing audience column")
    if table["audience"].null_count or pc.any(pc.not_equal(table["audience"], "publishable")).as_py():
        raise ValueError(f"{table_name}: non-publishable row")
    if drop_audience:
        table = table.drop(["audience"])
    for opt_col in missing_opt:
        table = table.append_column(opt_col, pa.nulls(table.num_rows, type=pa.string()))
    return table


def _public_table(
    entry: ddk_sidecar.ValidatedPublicTable | _GraphTablePin,
    columns: list[str] | None = None,
    *,
    optional_columns: Sequence[str] = (),
) -> pa.Table:
    """Verify only the public inputs we consume, decoding the same bytes we hash."""
    if isinstance(entry, ddk_sidecar.ValidatedPublicTable):
        return _read_verified_parquet_part(
            table_name=entry.table_name,
            local_path=entry.local_path,
            expected_size=entry.size,
            expected_sha256=entry.sha256,
            expected_rows=entry.rows,
            columns=columns,
            optional_columns=optional_columns,
        )
    if entry.audience != "publishable":
        raise ValueError(f"{entry.table_name}: non-publishable table audience {entry.audience!r}")
    if not entry.parts:
        raise ValueError(f"{entry.table_name}: table has no parts")
    if sum(p.size for p in entry.parts) != entry.size:
        raise ValueError(f"{entry.table_name}: part byte sizes do not sum to table bytes")
    if sum(p.rows for p in entry.parts) != entry.rows:
        raise ValueError(f"{entry.table_name}: part row counts do not sum to table rows")

    part_tables = [
        _read_verified_parquet_part(
            table_name=entry.table_name,
            local_path=part.local_path,
            expected_size=part.size,
            expected_sha256=part.sha256,
            expected_rows=part.rows,
            columns=columns,
            optional_columns=optional_columns,
        )
        for part in entry.parts
    ]
    combined = (
        part_tables[0]
        if len(part_tables) == 1
        else pa.concat_tables(part_tables, promote_options="none")
    )
    if combined.num_rows != entry.rows:
        raise ValueError(f"{entry.table_name}: row count differs from publication")
    return combined


def _components(adjacency: dict[int, list[int]]) -> dict[int, int]:
    # The pinned RefSpec Atlas builder runs iterative Tarjan and reports only
    # multi-node components. A self-parent is also a cycle in the entity graph.
    from refspec.atlas.vocabulary_pack_build import _iterative_tarjan_sccs

    component = {v: v for v, neighbors in adjacency.items() if v in neighbors}
    for nodes in _iterative_tarjan_sccs(adjacency):
        label = min(nodes)
        component.update(dict.fromkeys(nodes, label))
    return component


def _cycle_edges(con: duckdb.DuckDBPyConnection) -> pa.Table:
    """Audit all equity-ownership assertions and the as-of graph via oriented Tarjan SCC.

    Reads all 15 canonical SCC ownership predicates (11 ``child_to_parent`` + 4 ``parent_to_child``)
    from ``OWNERSHIP_SCC_ORIENTATION`` (derived from ``schema_contract.v1.json``). Every
    ``parent_to_child`` edge is normalized to canonical ``(child -> parent)`` direction before
    iterative Tarjan SCC so single-source and cross-source equity cycles are quarantined without
    false positives, while managerial control and succession predicates remain excluded.
    """
    parents = con.execute(
        """
        SELECT edge_index, src_index, dst_index, kind, is_current FROM numbered
        WHERE kind IN (SELECT unnest(?))
    """,
        [list(OWNERSHIP_SCC_PREDICATES)],
    ).fetchall()
    all_edges: dict[int, list[int]] = defaultdict(list)
    current_edges: dict[int, list[int]] = defaultdict(list)
    normalized: list[tuple[int, int, int, bool]] = []
    for edge, src, dst, kind, current in parents:
        orientation = OWNERSHIP_SCC_ORIENTATION[kind]
        if orientation == "parent_to_child":
            child, parent = dst, src
        elif orientation == "child_to_parent":
            child, parent = src, dst
        else:  # pragma: no cover - fail-closed guard against contract drift
            raise ValueError(f"Unsupported SCC ownership orientation {orientation!r} for {kind!r}")
        is_cur = bool(current)
        normalized.append((edge, child, parent, is_cur))
        all_edges[child].append(parent)
        if is_cur:
            current_edges[child].append(parent)
    overall = _components(all_edges)
    active = _components(current_edges)

    flags = []
    for edge, child, parent, current in normalized:
        # Boundary edges into and out of cyclic components are still sound.
        if child not in overall or overall[child] != overall.get(parent):
            continue
        current_cycle = current and child in active and active[child] == active.get(parent)
        flags.append({"edge_index": edge, "cycle_component": overall[child], "current_cycle": current_cycle})
    return pa.Table.from_pylist(
        flags,
        schema=pa.schema([("edge_index", pa.int64()), ("cycle_component", pa.int64()), ("current_cycle", pa.bool_())]),
    )


def _write_graph(
    con: duckdb.DuckDBPyConnection,
    publication: ddk_sidecar.ValidatedPublication | _LoadedPublicRelease,
    *,
    include_names: bool = False,
) -> None:
    entry = publication.tables["projected_relationships"]
    facts = _public_table(entry)
    violations = publish_public._relationship_statutory_violations(facts, entry.table_name)
    if violations:
        raise ValueError("\n".join(violations))
    for flag in ("is_current", "conflict", "assumed_open"):
        if not pa.types.is_boolean(facts[flag].type) or facts[flag].null_count:
            raise ValueError(f"Expected explicit boolean {flag} on every relationship")
    people_cols = ["person_id", "canonical_name", "audience"] if include_names else ["person_id", "audience"]
    org_cols = ["org_id", "canonical_name", "audience"] if include_names else ["org_id", "audience"]
    org_opt_cols = ("org_kind",) if include_names else ()
    con.register("projected", facts)
    con.register("people", _public_table(publication.tables["people"], people_cols))
    con.register(
        "organizations",
        _public_table(publication.tables["organizations"], org_cols, optional_columns=org_opt_cols),
    )
    if con.execute(
        """
        SELECT count(DISTINCT relationship_key) <> count(*) OR count(as_of) <> count(*)
            OR count(DISTINCT as_of) > 1 OR count(nullif(trim(relationship_key), '')) <> count(*)
        FROM projected
    """
    ).fetchone()[0]:
        raise ValueError("Expected unique relationship keys and one as_of date")
    if con.execute(
        f"""
        SELECT 1 FROM projected
        WHERE relationship_key IS DISTINCT FROM ({_sql_key()}) LIMIT 1
    """
    ).fetchone():
        raise ValueError("Relationship evidence disagrees with directed source identifiers")
    con.execute(
        """
        CREATE TEMP TABLE endpoints AS
        SELECT row_number() OVER (ORDER BY node) - 1 AS node_index, node FROM (
            SELECT subject_kind || ':' || subject_entity_id AS node FROM projected
            UNION
            SELECT object_kind || ':' || object_entity_id FROM projected
        )
    """
    )
    if con.execute(
        """
        SELECT node FROM endpoints ANTI JOIN (
            SELECT 'person:' || person_id AS node FROM people
            UNION ALL SELECT 'organization:' || org_id FROM organizations
        ) USING(node) LIMIT 1
    """
    ).fetchone():
        raise ValueError("Relationship endpoint outside public people and organizations")
    con.execute(
        """
        CREATE TEMP TABLE numbered AS
        SELECT row_number() OVER (ORDER BY s.node_index, d.node_index, relationship_type, relationship_key) - 1
                AS edge_index,
            s.node_index AS src_index, d.node_index AS dst_index,
            relationship_type AS kind, relationship_key AS evidence, is_current, conflict AS source_conflict,
            as_of, valid_from, valid_through, assumed_open, episode_count, asserted_by, role_detail,
            subject_system, subject_identifier, object_system, object_identifier
        FROM projected
        JOIN endpoints s ON s.node = subject_kind || ':' || subject_entity_id
        JOIN endpoints d ON d.node = object_kind || ':' || object_entity_id
    """
    )
    con.register("cycles", _cycle_edges(con))
    con.execute(
        """
        CREATE TABLE csr_edges AS
        WITH annotated AS (
            SELECT numbered.*, cycle_component, coalesce(current_cycle, false) AS current_cycle,
                cycle_component IS NOT NULL AND (NOT is_current OR current_cycle) AS cycle_quarantined
            FROM numbered LEFT JOIN cycles USING (edge_index)
        )
        SELECT *, source_conflict OR cycle_quarantined AS conflict
        FROM annotated ORDER BY edge_index;

        CREATE TABLE csr_nodes AS
        WITH degrees AS (
            SELECT node_index, node, count(edge_index) AS degree
            FROM endpoints LEFT JOIN csr_edges ON node_index = src_index
            GROUP BY node_index, node
        ), offsets AS (
            SELECT *, sum(degree) OVER (ORDER BY node_index)::BIGINT AS edge_end FROM degrees
        )
        SELECT node_index, node, edge_end - degree AS edge_start, edge_end FROM offsets ORDER BY node_index;

        CREATE VIEW entity_facts AS
        SELECT s.node AS src, d.node AS dst, e.*
        FROM csr_edges e
        JOIN csr_nodes s ON s.node_index = e.src_index
        JOIN csr_nodes d ON d.node_index = e.dst_index;

        CREATE VIEW links AS
        SELECT 'entities' AS network,
            CASE WHEN assumed_open THEN 'assumed_open' ELSE 'verified_current' END AS certainty,
            *
        FROM entity_facts WHERE is_current AND NOT conflict;

        CREATE VIEW strict_links AS
        SELECT * FROM links WHERE NOT assumed_open;

        CREATE VIEW adjacency AS
        SELECT network, src, list(DISTINCT dst ORDER BY dst) AS neighbors FROM links GROUP BY network, src;
    """
    )
    if con.execute("SELECT count(*) FROM entity_facts").fetchone()[0] != entry.rows:
        raise ValueError("Graph lost or duplicated a relationship")
    con.execute(
        """
        CREATE TABLE graph_source AS
        SELECT
            ? AS release_id,
            ? AS lock_sha256,
            ? AS relationships_sha256,
            ? AS parent_predicates,
            ? AS ownership_scc_predicates
    """,
        [
            publication.release_id,
            publication.lock_sha256,
            entry.sha256,
            list(PARENT_PREDICATES),
            list(OWNERSHIP_SCC_PREDICATES),
        ],
    )


def _validate_topology_flags(flags_col: pa.ChunkedArray | pa.Array) -> None:
    """Enforce exact bitmask invariants on `graph_topology.flags` before write."""
    if flags_col.null_count:
        raise ValueError("graph_topology.flags contains nulls")
    if len(flags_col) == 0:
        return
    u8 = flags_col.cast(pa.uint8())
    if pc.any(pc.not_equal(pc.bit_wise_and(u8, pa.scalar(128, type=pa.uint8())), 0)).as_py():
        raise ValueError("graph_topology.flags has reserved bit7 set")

    bit_current = pc.not_equal(pc.bit_wise_and(u8, pa.scalar(FLAG_IS_CURRENT, type=pa.uint8())), 0)
    bit_assumed = pc.not_equal(pc.bit_wise_and(u8, pa.scalar(FLAG_ASSUMED_OPEN, type=pa.uint8())), 0)
    bit_src_or_cyc = pc.not_equal(
        pc.bit_wise_and(u8, pa.scalar(FLAG_SOURCE_CONFLICT | FLAG_CYCLE_QUARANTINED, type=pa.uint8())), 0
    )
    bit_conflict = pc.not_equal(pc.bit_wise_and(u8, pa.scalar(FLAG_CONFLICT, type=pa.uint8())), 0)
    bit_link = pc.not_equal(pc.bit_wise_and(u8, pa.scalar(FLAG_IS_LINK, type=pa.uint8())), 0)
    bit_strict = pc.not_equal(pc.bit_wise_and(u8, pa.scalar(FLAG_IS_STRICT_LINK, type=pa.uint8())), 0)

    if pc.any(pc.not_equal(bit_conflict, bit_src_or_cyc)).as_py():
        raise ValueError("Bitmask invariant violated: (flags & 16) != 0 must match (flags & 12) != 0")
    expected_link = pc.and_(bit_current, pc.invert(bit_conflict))
    if pc.any(pc.not_equal(bit_link, expected_link)).as_py():
        raise ValueError(
            "Bitmask invariant violated: (flags & 32) != 0 must match (flags & 1) != 0 and (flags & 16) == 0"
        )
    expected_strict = pc.and_(bit_link, pc.invert(bit_assumed))
    if pc.any(pc.not_equal(bit_strict, expected_strict)).as_py():
        raise ValueError(
            "Bitmask invariant violated: (flags & 64) != 0 must match (flags & 32) != 0 and (flags & 2) == 0"
        )


def _sha256_file_and_size(path: Path) -> tuple[str, int]:
    """Stream-hash a file on disk (no full-file byte copy in RAM) and return ``(sha256_hex, size_bytes)``."""
    size = path.stat().st_size
    with path.open("rb") as fh:
        digest = file_digest(fh, "sha256").hexdigest()
    return digest, size


def _open_non_symlink_parquet(path: Path | str, *, label: str) -> pa.Table:
    """Read a Parquet file while failing closed if the target path is a symlink."""
    raw_path = Path(path)
    if raw_path.is_symlink():
        raise ValueError(f"Refusing symlink {label}: {raw_path}")
    if not raw_path.is_file():
        raise FileNotFoundError(f"Missing {label}: {raw_path}")
    return pq.read_table(raw_path)


def _parse_nonneg_int_meta(meta: Mapping[bytes, bytes], key: bytes, *, label: str) -> int:
    raw = meta.get(key)
    if raw is None:
        raise ValueError(f"{label}: missing required Parquet metadata {key.decode('utf-8')!r}")
    text = raw.decode("utf-8", errors="strict").strip()
    if not text or not text.isdigit():
        raise ValueError(f"{label}: invalid integer metadata {key.decode('utf-8')!r}={text!r}")
    return int(text)


def _validate_current_first_ordering(
    topo: pa.Table,
    *,
    label: str = "graph_topology",
) -> None:
    """Verify within every ``src_idx`` slice that active links ``(flags & 32) != 0`` precede historical edges."""
    if topo.num_rows <= 1:
        return
    src = topo["src_idx"].combine_chunks()
    flags = topo["flags"].combine_chunks().cast(pa.uint8())
    is_link = pc.not_equal(pc.bit_wise_and(flags, pa.scalar(FLAG_IS_LINK, type=pa.uint8())), 0)
    same_src = pc.equal(src.slice(1), src.slice(0, topo.num_rows - 1))
    bad_transition = pc.and_(
        same_src,
        pc.and_(pc.invert(is_link.slice(0, topo.num_rows - 1)), is_link.slice(1)),
    )
    if pc.any(bad_transition).as_py():
        raise ValueError(f"{label}: violates csr-v2 current_first ordering (active link after non-link)")


def validate_csr_directory(
    nodes: pa.Table | Path | str,
    topo: pa.Table | Path | str,
    *,
    require_v2_metadata: bool = True,
) -> dict[str, Any]:
    """Fail-closed CSR directory & sentinel invariant verifier (Dead-End #33).

    Enforces:
      1. Symlink refusal when given filesystem paths.
      2. Exact schema match (`GRAPH_NODES_SCHEMA` or `GRAPH_NODES_ACTIVE_SCHEMA`, `GRAPH_TOPOLOGY_SCHEMA`)
         and valid `flags` bitmask (bit 7 strictly 0).
      3. Metadata pin agreement (`spicyentities.csr_node_count == N`, `spicyentities.csr_edge_count == E`).
      4. Dense `node_idx == 0..N-1`, non-blank `entity_id` (no fake blank sentinel row!),
         contiguous `out_offset[0] == 0`, `out_offset[i] + out_degree[i] == out_offset[i + 1]`,
         and terminal sentinel `out_offset[N - 1] + out_degree[N - 1] == E`.
      5. Dense `edge_idx == 0..E-1`, in-range `src_idx`/`dst_idx`, exact slice ownership `src_idx == i`,
         `current_out_degree` prefix/suffix current-first split (or `current_first` ordering check),
         strict `entity_id ASC` + active-only edges on active scope, and closed `HUB_CLASSES` values.
    """
    nodes_tbl = (
        _open_non_symlink_parquet(nodes, label="CSR nodes Parquet")
        if isinstance(nodes, (str, Path))
        else nodes
    )
    topo_tbl = (
        _open_non_symlink_parquet(topo, label="CSR topology Parquet")
        if isinstance(topo, (str, Path))
        else topo
    )

    def _matches_schema(tbl: pa.Table, expected: pa.Schema, *, strict_nullability: bool) -> bool:
        bare = tbl.schema.remove_metadata()
        if strict_nullability:
            return bare == expected
        if [(f.name, f.type) for f in bare] != [(f.name, f.type) for f in expected]:
            return False
        for field_spec in expected:
            if not field_spec.nullable and tbl[field_spec.name].null_count:
                raise ValueError(f"CSR column {field_spec.name!r} contains nulls")
        return True

    if not _matches_schema(topo_tbl, GRAPH_TOPOLOGY_SCHEMA, strict_nullability=require_v2_metadata):
        raise ValueError(f"CSR topology schema mismatch: got {topo_tbl.schema.remove_metadata()}")
    if _matches_schema(nodes_tbl, GRAPH_NODES_ACTIVE_SCHEMA, strict_nullability=require_v2_metadata):
        schema_kind = "active"
    elif _matches_schema(nodes_tbl, GRAPH_NODES_SCHEMA, strict_nullability=require_v2_metadata) or _matches_schema(
        nodes_tbl, GRAPH_NODES_LEGACY_SCHEMA, strict_nullability=require_v2_metadata
    ):
        schema_kind = "full"
    else:
        raise ValueError(f"CSR nodes schema mismatch: got {nodes_tbl.schema.remove_metadata()}")

    _validate_topology_flags(topo_tbl["flags"])

    nodes_meta = nodes_tbl.schema.metadata or {}
    topo_meta = topo_tbl.schema.metadata or {}
    for label, meta in (("graph_nodes", nodes_meta), ("graph_topology", topo_meta)):
        raw_gsv = meta.get(b"spicyentities.graph_schema_version")
        if raw_gsv is not None:
            gsv = raw_gsv.decode("utf-8", errors="strict")
            if gsv not in SUPPORTED_GRAPH_SCHEMA_VERSIONS:
                raise ValueError(f"{label}: unsupported graph_schema_version {gsv!r}")

    has_v2_meta = any(
        k in nodes_meta or k in topo_meta
        for k in (
            b"spicyentities.csr_version",
            b"spicyentities.csr_node_count",
            b"spicyentities.csr_edge_count",
        )
    )
    n_rows = nodes_tbl.num_rows
    e_rows = topo_tbl.num_rows
    csr_version_str = (
        topo_meta.get(b"spicyentities.csr_version")
        or nodes_meta.get(b"spicyentities.csr_version")
        or b"1"
    ).decode("utf-8", errors="strict")
    nodes_scope = nodes_meta.get(b"spicyentities.csr_scope")
    topo_scope = topo_meta.get(b"spicyentities.csr_scope")
    if nodes_scope is not None and topo_scope is not None and nodes_scope != topo_scope:
        raise ValueError(
            f"CSR scope mismatch between nodes ({nodes_scope!r}) and topology ({topo_scope!r})"
        )
    csr_scope_str = (topo_scope or nodes_scope or schema_kind.encode("utf-8")).decode("utf-8", errors="strict")

    if require_v2_metadata or has_v2_meta:
        if require_v2_metadata:
            expected_gsv = GRAPH_SCHEMA_VERSION.encode("utf-8")
            expected_cv = CSR_VERSION.encode("utf-8")
            expected_ord = CSR_ORDERING.encode("utf-8")
            allowed_scopes = (
                {b"active", RECENT_CIVIC_CSR_SCOPE.encode("utf-8")}
                if schema_kind == "active"
                else {b"full"}
            )
            for label, meta in (("graph_nodes", nodes_meta), ("graph_topology", topo_meta)):
                raw_gsv = meta.get(b"spicyentities.graph_schema_version")
                if raw_gsv != expected_gsv:
                    raise ValueError(
                        f"{label}: expected spicyentities.graph_schema_version={GRAPH_SCHEMA_VERSION!r}, got {raw_gsv!r}"
                    )
                raw_cv = meta.get(b"spicyentities.csr_version")
                if raw_cv != expected_cv:
                    raise ValueError(
                        f"{label}: expected spicyentities.csr_version={CSR_VERSION!r}, got {raw_cv!r}"
                    )
                raw_ord = meta.get(b"spicyentities.csr_ordering")
                if raw_ord != expected_ord:
                    raise ValueError(
                        f"{label}: expected spicyentities.csr_ordering={CSR_ORDERING!r}, got {raw_ord!r}"
                    )
                raw_scope = meta.get(b"spicyentities.csr_scope")
                if raw_scope not in allowed_scopes:
                    raise ValueError(
                        f"{label}: expected spicyentities.csr_scope in {sorted(s.decode() for s in allowed_scopes)!r}, "
                        f"got {raw_scope!r}"
                    )
        n_meta_nodes = _parse_nonneg_int_meta(nodes_meta, b"spicyentities.csr_node_count", label="graph_nodes")
        e_meta_nodes = _parse_nonneg_int_meta(nodes_meta, b"spicyentities.csr_edge_count", label="graph_nodes")
        n_meta_topo = _parse_nonneg_int_meta(topo_meta, b"spicyentities.csr_node_count", label="graph_topology")
        e_meta_topo = _parse_nonneg_int_meta(topo_meta, b"spicyentities.csr_edge_count", label="graph_topology")
        if n_rows != n_meta_nodes or n_rows != n_meta_topo:
            raise ValueError(
                f"CSR node count mismatch: table={n_rows}, nodes_meta={n_meta_nodes}, topo_meta={n_meta_topo}"
            )
        if e_rows != e_meta_nodes or e_rows != e_meta_topo:
            raise ValueError(
                f"CSR edge count mismatch: table={e_rows}, nodes_meta={e_meta_nodes}, topo_meta={e_meta_topo}"
            )

    if n_rows == 0:
        if e_rows != 0:
            raise ValueError(f"CSR sentinel invariant violated: 0 nodes cannot own {e_rows} edges")
        return {
            "nodes": 0,
            "edges": 0,
            "schema": schema_kind,
            "csr_version": csr_version_str,
            "csr_scope": csr_scope_str,
        }

    # Check non-null, non-blank entity_id on every row (strictly refuses fake blank sentinel rows!).
    entity_ids = nodes_tbl["entity_id"].combine_chunks()
    if entity_ids.null_count:
        raise ValueError("CSR nodes.entity_id contains nulls")
    if not pc.all(pc.greater(pc.utf8_length(pc.utf8_trim_whitespace(entity_ids)), 0)).as_py():
        raise ValueError("CSR nodes.entity_id contains blank or fake sentinel row")

    # Dense node_idx == 0..N-1.
    node_idx = nodes_tbl["node_idx"].combine_chunks()
    if node_idx.null_count:
        raise ValueError("CSR nodes.node_idx contains nulls")
    expected_node_idx = pa.array(range(n_rows), type=pa.int32())
    if not node_idx.equals(expected_node_idx):
        raise ValueError("CSR nodes.node_idx must be strictly dense 0..N-1")

    # Contiguous out_offset / out_degree tiling + terminal sentinel out_offset[N-1] + out_degree[N-1] == E.
    out_offset = nodes_tbl["out_offset"].combine_chunks()
    out_degree = nodes_tbl["out_degree"].combine_chunks()
    if out_offset.null_count or out_degree.null_count:
        raise ValueError("CSR nodes.out_offset/out_degree contains nulls")
    if pc.any(pc.less(out_degree, 0)).as_py():
        raise ValueError("CSR nodes.out_degree contains negative values")
    if out_offset[0].as_py() != 0:
        raise ValueError(f"CSR out_offset[0] must be 0, got {out_offset[0].as_py()}")
    off64 = out_offset.cast(pa.int64())
    deg64 = out_degree.cast(pa.int64())
    ends64 = pc.add(off64, deg64)
    if n_rows > 1 and not ends64.slice(0, n_rows - 1).equals(off64.slice(1)):
        raise ValueError("CSR out_offset[i] + out_degree[i] != out_offset[i + 1]")
    terminal_sentinel = ends64[n_rows - 1].as_py()
    if terminal_sentinel != e_rows:
        raise ValueError(
            f"CSR terminal sentinel invariant violated: out_offset[N-1] + out_degree[N-1] = "
            f"{terminal_sentinel} != E ({e_rows})"
        )

    # Validate hub_class closed enum when present.
    if "hub_class" in nodes_tbl.column_names:
        hub_col = nodes_tbl["hub_class"].combine_chunks()
        if hub_col.null_count:
            raise ValueError("CSR nodes.hub_class contains nulls")
        valid_hubs = pa.array(HUB_CLASSES, type=pa.string())
        if not pc.all(pc.is_in(hub_col, value_set=valid_hubs)).as_py():
            raise ValueError(f"CSR nodes.hub_class contains value outside {HUB_CLASSES!r}")

    # Strict entity_id ASC and scope-specific inclusion invariants on active & recent_36m_civic scopes.
    is_recent_civic_scope = csr_scope_str == RECENT_CIVIC_CSR_SCOPE
    if schema_kind == "active" or csr_scope_str == "active" or is_recent_civic_scope:
        if n_rows > 1 and not pc.all(pc.less(entity_ids.slice(0, n_rows - 1), entity_ids.slice(1))).as_py():
            raise ValueError(
                f"{'Recent-civic' if is_recent_civic_scope else 'Active'} CSR nodes must be sorted strictly by entity_id ASC"
            )
        if is_recent_civic_scope:
            in_deg_col = nodes_tbl["in_degree"].combine_chunks()
            if in_deg_col.null_count:
                raise ValueError("CSR nodes.in_degree contains nulls")
            tot_deg64 = pc.add(deg64, in_deg_col.cast(pa.int64()))
            if not pc.all(pc.greater(tot_deg64, 0)).as_py():
                raise ValueError("Recent-civic CSR nodes must all have out_degree + in_degree > 0")
            if e_rows == 0:
                raise ValueError("Recent-civic CSR directory with N > 0 nodes cannot have 0 edges")
        else:
            link_deg_col = nodes_tbl["link_degree"].combine_chunks()
            if link_deg_col.null_count or not pc.all(pc.greater(link_deg_col, 0)).as_py():
                raise ValueError("Active CSR nodes must all have link_degree > 0")
            if e_rows == 0:
                raise ValueError("Active CSR directory with N > 0 nodes cannot have 0 active edges")

    # Validate edge arrays, self-loop suppression (src_idx != dst_idx), and slice ownership.
    if e_rows > 0:
        edge_idx = topo_tbl["edge_idx"].combine_chunks()
        src_idx = topo_tbl["src_idx"].combine_chunks()
        dst_idx = topo_tbl["dst_idx"].combine_chunks()
        if edge_idx.null_count or src_idx.null_count or dst_idx.null_count:
            raise ValueError("CSR topology edge_idx/src_idx/dst_idx contains nulls")
        if not edge_idx.equals(pa.array(range(e_rows), type=pa.int32())):
            raise ValueError("CSR topology.edge_idx must be strictly dense 0..E-1")
        if (
            pc.any(pc.less(src_idx, 0)).as_py()
            or pc.any(pc.greater_equal(src_idx, n_rows)).as_py()
            or pc.any(pc.less(dst_idx, 0)).as_py()
            or pc.any(pc.greater_equal(dst_idx, n_rows)).as_py()
        ):
            raise ValueError("CSR topology src_idx/dst_idx out of bounds [0, N-1]")
        if pc.any(pc.equal(src_idx, dst_idx)).as_py():
            raise ValueError("CSR topology contains self-loop edge (src_idx == dst_idx)")
        if e_rows > 1 and pc.any(pc.greater(src_idx.slice(0, e_rows - 1), src_idx.slice(1))).as_py():
            raise ValueError("CSR topology.src_idx must be non-decreasing")
        non_empty_mask = pc.greater(deg64, 0)
        nz_nodes = pc.filter(node_idx, non_empty_mask)
        if len(nz_nodes) > 0:
            nz_starts = pc.filter(off64, non_empty_mask)
            nz_last = pc.subtract(pc.filter(ends64, non_empty_mask), 1)
            if not pc.take(src_idx, nz_starts).equals(nz_nodes) or not pc.take(src_idx, nz_last).equals(nz_nodes):
                raise ValueError("CSR topology src_idx disagrees with nodes out_offset/out_degree slices")

        flags_u8 = topo_tbl["flags"].combine_chunks().cast(pa.uint8())
        is_link_bool = pc.not_equal(pc.bit_wise_and(flags_u8, pa.scalar(FLAG_IS_LINK, type=pa.uint8())), 0)
        if csr_scope_str == "active" and not pc.all(is_link_bool).as_py():
            raise ValueError("Active CSR topology contains non-link edge ((flags & 32) == 0)")
        if is_recent_civic_scope and pc.any(
            pc.not_equal(pc.bit_wise_and(flags_u8, pa.scalar(HARD_NEVER_TRAVERSE_MASK, type=pa.uint8())), 0)
        ).as_py():
            raise ValueError("Recent-civic CSR topology contains conflicted or quarantined edge")

    # Validate current_out_degree prefix/suffix current-first split when present.
    if "current_out_degree" in nodes_tbl.column_names:
        cur_out = nodes_tbl["current_out_degree"].combine_chunks()
        if cur_out.null_count:
            raise ValueError("CSR nodes.current_out_degree contains nulls")
        cur64 = cur_out.cast(pa.int64())
        if pc.any(pc.less(cur64, 0)).as_py() or pc.any(pc.greater(cur64, deg64)).as_py():
            raise ValueError("CSR nodes.current_out_degree must satisfy 0 <= current_out_degree <= out_degree")
        if e_rows > 0:
            flags_u8 = topo_tbl["flags"].combine_chunks().cast(pa.uint8())
            is_link_i64 = pc.not_equal(
                pc.bit_wise_and(flags_u8, pa.scalar(FLAG_IS_LINK, type=pa.uint8())), 0
            ).cast(pa.int64())
            pref = pa.concat_arrays([pa.array([0], type=pa.int64()), pc.cumulative_sum(is_link_i64)])
            mid64 = pc.add(off64, cur64)
            pref_start = pc.take(pref, off64)
            pref_mid = pc.take(pref, mid64)
            pref_end = pc.take(pref, ends64)
            if not pc.subtract(pref_mid, pref_start).equals(cur64):
                raise ValueError(
                    "CSR current_out_degree invariant violated: non-link edge found inside current prefix"
                )
            if pc.any(pc.not_equal(pc.subtract(pref_end, pref_mid), 0)).as_py():
                raise ValueError(
                    "CSR current_out_degree invariant violated: active link edge found inside historical suffix"
                )
    elif (
        require_v2_metadata
        or csr_version_str == CSR_VERSION
        or topo_meta.get(b"spicyentities.graph_schema_version") == GRAPH_SCHEMA_VERSION.encode("utf-8")
        or topo_meta.get(b"spicyentities.csr_ordering") == CSR_ORDERING.encode("utf-8")
    ):
        _validate_current_first_ordering(topo_tbl, label="graph_topology")

    return {
        "nodes": n_rows,
        "edges": e_rows,
        "schema": schema_kind,
        "csr_version": csr_version_str,
        "csr_scope": csr_scope_str,
    }


def export_csr_parquet(
    public_dir: Path,
    output_dir: Path,
    *,
    emit_family_shards: bool = True,
    emit_active_csr: bool = False,
    emit_recent_civic_csr: bool = False,
    recent_civic_months: int = DEFAULT_RECENT_CIVIC_MONTHS,
    grant_bridge_mode: GrantBridgeMode = "civic_bridges",
    grant_bridge_min_usd: float = DEFAULT_GRANT_BRIDGE_MIN_USD,
    include_latest_filing_active: bool = False,
    max_family_shard_bytes: int = FAMILY_SHARD_MAX_BYTES,
    drop_redundant_node_column: bool = True,
) -> dict[str, Any]:
    """Export compact ``csr-v2`` CSR Parquet files: full, 6 family shards, and opt-in active / recent civic CSR.

    Shares `_write_graph()` and `_cycle_edges()` so 15-predicate oriented Tarjan SCC quarantine,
    `source_conflict`, `assumed_open`, `links`, and `strict_links` semantics are guaranteed identical
    to DuckDB builds. Suppresses contractual self-loops (`subject_entity_id == object_entity_id`)
    strictly at CSR export while leaving L3/L4 `projected_relationships` untouched, scrubs absurd
    sentinel dates (`< 1900-01-01` or `> as_of + 10 years`) to `NULL` in CSR `valid_from`/`valid_through`,
    orders adjacency slices current-first (`(flags & 32) != 0` before historical/conflicted edges),
    computes deterministic `hub_class` tags, and verifies Dead-End `#33` directory sentinels fail-closed
    prior to atomic file install.

    By default (`drop_redundant_node_column=True`, ``ss-f48a``), full ``graph_nodes.parquet`` omits
    the redundant ``node`` column (``GRAPH_NODES_SCHEMA``, ~27% smaller) because all live readers
    consume ``entity_id`` + ``entity_kind`` natively. Pass ``drop_redundant_node_column=False`` to
    emit the legacy 10-column ``GRAPH_NODES_LEGACY_SCHEMA`` with ``node``.

    When ``emit_active_csr=True``, emits lean ``graph_topology_active.parquet`` and
    ``graph_nodes_active.parquet``. When ``emit_recent_civic_csr=True``, additionally emits
    ``graph_topology_recent_36m_civic.parquet`` and ``graph_nodes_recent_36m_civic.parquet``
    implementing the KILL-4 ``B2`` / ``C3`` / ``A3`` recent-civic + non-DAF grant-bridge CSR
    (``grant_bridge_mode`` in ``"none" | "civic_bridges" | "2core_100k" | "2core_all"``).
    """
    for flag_name, flag_val in (
        ("emit_family_shards", emit_family_shards),
        ("emit_active_csr", emit_active_csr),
        ("emit_recent_civic_csr", emit_recent_civic_csr),
        ("include_latest_filing_active", include_latest_filing_active),
        ("drop_redundant_node_column", drop_redundant_node_column),
    ):
        if not isinstance(flag_val, bool):
            raise ValueError(f"{flag_name} must be a bool, got {flag_val!r}")
    if grant_bridge_mode not in GRANT_BRIDGE_MODES:
        raise ValueError(
            f"Unsupported grant_bridge_mode {grant_bridge_mode!r}; expected one of {GRANT_BRIDGE_MODES!r}"
        )
    if (
        not _is_non_bool_int(recent_civic_months)
        or recent_civic_months <= 0
        or recent_civic_months > MAX_RECENT_CIVIC_MONTHS
    ):
        raise ValueError(
            f"recent_civic_months must be an integer in [1, {MAX_RECENT_CIVIC_MONTHS}], got {recent_civic_months!r}"
        )
    if (
        not isinstance(grant_bridge_min_usd, (int, float))
        or isinstance(grant_bridge_min_usd, bool)
        or not math.isfinite(grant_bridge_min_usd)
        or grant_bridge_min_usd < 0
    ):
        raise ValueError(
            f"grant_bridge_min_usd must be a finite non-negative number, got {grant_bridge_min_usd!r}"
        )
    if not _is_non_bool_int(max_family_shard_bytes) or max_family_shard_bytes <= 0:
        raise ValueError(
            f"max_family_shard_bytes must be a positive integer, got {max_family_shard_bytes!r}"
        )

    resolved_out = Path(output_dir).resolve()
    if resolved_out.is_relative_to(REPO_ROOT):
        raise ValueError("Write CSR Parquet artifacts outside the source repository")
    release = _load_public_release(public_dir)

    with duckdb.connect(":memory:", config={"threads": 2, "enable_external_access": False}) as con:
        _write_graph(con, release, include_names=True)

        bad_ep = con.execute(
            "SELECT count(*) FROM csr_edges WHERE episode_count IS NULL OR episode_count < 1 OR episode_count > ?",
            [_INT32_MAX],
        ).fetchone()[0]
        if bad_ep:
            raise ValueError("Expected non-null positive int32 episode_count on every relationship")

        self_loops_suppressed = int(
            con.execute("SELECT count(*)::BIGINT FROM csr_edges WHERE src_index = dst_index").fetchone()[0]
        )

        # Suppress self-loops strictly at CSR export (preserving all contractual L3/L4 rows)
        # and densely re-index nodes participating in at least one non-self-loop edge.
        con.execute(
            """
            CREATE TEMP TABLE full_node_map AS
            WITH non_loop_nodes AS (
                SELECT DISTINCT u AS orig_node_idx
                FROM (
                    SELECT src_index AS u FROM csr_edges WHERE src_index <> dst_index
                    UNION ALL
                    SELECT dst_index AS u FROM csr_edges WHERE src_index <> dst_index
                )
            )
            SELECT
                (row_number() OVER (ORDER BY n.node_index ASC) - 1)::INT AS new_node_idx,
                n.node_index::INT AS orig_node_idx,
                n.node::VARCHAR AS node
            FROM non_loop_nodes nl
            JOIN csr_nodes n ON n.node_index = nl.orig_node_idx
            ORDER BY new_node_idx ASC
        """
        )

        edge_count, node_count = con.execute(
            """
            SELECT
                (SELECT count(*) FROM csr_edges WHERE src_index <> dst_index),
                (SELECT count(*) FROM full_node_map)
        """
        ).fetchone()
        if edge_count > _INT32_MAX or node_count > _INT32_MAX:
            raise ValueError(f"Graph exceeds int32 CSR limits (nodes={node_count}, edges={edge_count})")

        as_of_row = con.execute("SELECT min(as_of) FROM csr_edges").fetchone()
        as_of_val = as_of_row[0] if as_of_row and as_of_row[0] is not None else None
        as_of_str = as_of_val.isoformat() if as_of_val is not None else ""

        sentinel_dates_scrubbed = int(
            con.execute(
                """
                SELECT
                    coalesce(sum(
                        (CASE WHEN valid_from IS NOT NULL
                               AND (valid_from < DATE '1900-01-01' OR valid_from > (as_of + INTERVAL 10 YEAR)::DATE)
                              THEN 1 ELSE 0 END)
                        + (CASE WHEN valid_through IS NOT NULL
                                 AND (valid_through < DATE '1900-01-01' OR valid_through > (as_of + INTERVAL 10 YEAR)::DATE)
                                THEN 1 ELSE 0 END)
                    ), 0)::BIGINT
                FROM csr_edges
                WHERE src_index <> dst_index
            """
            ).fetchone()[0]
        )

        vocab = [
            row[0]
            for row in con.execute(
                "SELECT DISTINCT kind FROM csr_edges WHERE src_index <> dst_index ORDER BY kind"
            ).fetchall()
        ]
        if len(vocab) > _INT16_MAX:
            raise ValueError(f"Relationship type vocabulary exceeds int16 limit ({len(vocab)})")
        vocab_table = pa.table(
            {
                "kind": pa.array(vocab, type=pa.string()),
                "rel_type_id": pa.array(range(len(vocab)), type=pa.int16()),
            }
        )
        con.register("rel_type_vocab", vocab_table)

        # csr-v2 current-first edge ordering within each src_idx: active links ((flags & 32) != 0) first.
        # Filters self-loops (src_index <> dst_index) and scrubs absurd sentinel dates to NULL.
        con.execute(
            """
            CREATE TEMP TABLE csr_topology_ext AS
            WITH raw_edges AS (
                SELECT
                    e.edge_index::INT AS orig_edge_idx,
                    ms.new_node_idx::INT AS src_idx,
                    md.new_node_idx::INT AS dst_idx,
                    v.rel_type_id::SMALLINT AS rel_type_id,
                    (
                        (CASE WHEN e.is_current THEN 1 ELSE 0 END)
                        | (CASE WHEN e.assumed_open THEN 2 ELSE 0 END)
                        | (CASE WHEN e.source_conflict THEN 4 ELSE 0 END)
                        | (CASE WHEN e.cycle_quarantined THEN 8 ELSE 0 END)
                        | (CASE WHEN e.conflict THEN 16 ELSE 0 END)
                        | (CASE WHEN e.is_current AND NOT e.conflict THEN 32 ELSE 0 END)
                        | (CASE WHEN e.is_current AND NOT e.conflict AND NOT e.assumed_open THEN 64 ELSE 0 END)
                    )::UTINYINT AS flags,
                    CASE
                        WHEN e.valid_from < DATE '1900-01-01'
                          OR e.valid_from > (e.as_of + INTERVAL 10 YEAR)::DATE
                        THEN NULL
                        ELSE e.valid_from::DATE
                    END AS valid_from,
                    CASE
                        WHEN e.valid_through < DATE '1900-01-01'
                          OR e.valid_through > (e.as_of + INTERVAL 10 YEAR)::DATE
                        THEN NULL
                        ELSE e.valid_through::DATE
                    END AS valid_through,
                    e.episode_count::INT AS episode_count
                FROM csr_edges e
                JOIN full_node_map ms ON ms.orig_node_idx = e.src_index
                JOIN full_node_map md ON md.orig_node_idx = e.dst_index
                JOIN rel_type_vocab v ON v.kind = e.kind
                WHERE e.src_index <> e.dst_index
            )
            SELECT
                (row_number() OVER (
                    ORDER BY
                        src_idx ASC,
                        CASE WHEN (flags & 32) <> 0 THEN 0 ELSE 1 END ASC,
                        dst_idx ASC,
                        rel_type_id ASC,
                        orig_edge_idx ASC
                ) - 1)::INT AS edge_idx,
                orig_edge_idx,
                src_idx,
                dst_idx,
                rel_type_id,
                flags,
                valid_from,
                valid_through,
                episode_count
            FROM raw_edges
            ORDER BY edge_idx ASC
        """
        )
        con.execute(
            """
            CREATE TEMP VIEW csr_topology AS
            SELECT
                edge_idx,
                src_idx,
                dst_idx,
                rel_type_id,
                flags,
                valid_from,
                valid_through,
                episode_count
            FROM csr_topology_ext
        """
        )

        # Verify CSR dense ordering invariant before exporting.
        if con.execute(
            """
            SELECT count(*) FROM (
                SELECT edge_idx, (row_number() OVER () - 1)::INT AS pos FROM csr_topology
            ) WHERE edge_idx <> pos
        """
        ).fetchone()[0]:
            raise ValueError("CSR topology ordering disagreed with dense edge_idx 0..E-1")

        base_meta = {
            b"spicyentities.graph_schema_version": GRAPH_SCHEMA_VERSION.encode("utf-8"),
            b"spicyentities.csr_version": CSR_VERSION.encode("utf-8"),
            b"spicyentities.csr_ordering": CSR_ORDERING.encode("utf-8"),
            b"spicyentities.release_id": release.release_id.encode("utf-8"),
            b"spicyentities.lock_sha256": release.lock_sha256.encode("utf-8"),
            b"spicyentities.as_of": as_of_str.encode("utf-8"),
        }
        topo_meta = {
            **base_meta,
            b"spicyentities.csr_node_count": str(node_count).encode("utf-8"),
            b"spicyentities.csr_edge_count": str(edge_count).encode("utf-8"),
            b"spicyentities.csr_scope": b"full",
            b"spicyentities.rel_type_vocab": json.dumps(vocab).encode("utf-8"),
            b"spicyentities.parent_predicates": json.dumps(list(PARENT_PREDICATES)).encode("utf-8"),
            b"spicyentities.ownership_scc_predicates": json.dumps(list(OWNERSHIP_SCC_PREDICATES)).encode("utf-8"),
        }
        topo_raw = con.execute("SELECT * FROM csr_topology ORDER BY edge_idx ASC").to_arrow_table()
        topo_table = topo_raw.cast(GRAPH_TOPOLOGY_SCHEMA).replace_schema_metadata(topo_meta)
        _validate_topology_flags(topo_table["flags"])

        con.execute(
            """
            CREATE TEMP TABLE entity_names AS
            SELECT
                'person:' || person_id AS node,
                person_id AS entity_id,
                0::TINYINT AS entity_kind,
                NULL::VARCHAR AS org_kind,
                coalesce(canonical_name, '') AS canonical_name
            FROM people
            UNION ALL
            SELECT
                'organization:' || org_id AS node,
                org_id AS entity_id,
                1::TINYINT AS entity_kind,
                org_kind::VARCHAR AS org_kind,
                coalesce(canonical_name, '') AS canonical_name
            FROM organizations
        """
        )

        node_select_assembled = "" if drop_redundant_node_column else "\n                    n.node::VARCHAR AS node,"
        node_select_final = "" if drop_redundant_node_column else "\n                node,"
        target_nodes_schema = GRAPH_NODES_SCHEMA if drop_redundant_node_column else GRAPH_NODES_LEGACY_SCHEMA
        nodes_raw = con.execute(
            f"""
            WITH out_deg AS (
                SELECT src_idx AS node_idx, count(*)::INT AS out_degree
                FROM csr_topology
                GROUP BY src_idx
            ),
            in_deg AS (
                SELECT dst_idx AS node_idx, count(*)::INT AS in_degree
                FROM csr_topology
                GROUP BY dst_idx
            ),
            link_deg AS (
                SELECT u AS node_idx, count(*)::INT AS link_degree
                FROM (
                    SELECT src_idx AS u FROM csr_topology WHERE (flags & 32) <> 0
                    UNION ALL
                    SELECT dst_idx AS u FROM csr_topology WHERE (flags & 32) <> 0
                )
                GROUP BY u
            ),
            strict_deg AS (
                SELECT u AS node_idx, count(*)::INT AS strict_degree
                FROM (
                    SELECT src_idx AS u FROM csr_topology WHERE (flags & 64) <> 0
                    UNION ALL
                    SELECT dst_idx AS u FROM csr_topology WHERE (flags & 64) <> 0
                )
                GROUP BY u
            ),
            assembled AS (
                SELECT
                    n.new_node_idx::INT AS node_idx,{node_select_assembled}
                    en.entity_id::VARCHAR AS entity_id,
                    en.entity_kind::TINYINT AS entity_kind,
                    coalesce(o.out_degree, 0)::INT AS out_degree,
                    coalesce(i.in_degree, 0)::INT AS in_degree,
                    coalesce(ld.link_degree, 0)::INT AS link_degree,
                    coalesce(sd.strict_degree, 0)::INT AS strict_degree,
                    en.canonical_name::VARCHAR AS canonical_name
                FROM full_node_map n
                JOIN entity_names en ON en.node = n.node
                LEFT JOIN out_deg o ON o.node_idx = n.new_node_idx
                LEFT JOIN in_deg i ON i.node_idx = n.new_node_idx
                LEFT JOIN link_deg ld ON ld.node_idx = n.new_node_idx
                LEFT JOIN strict_deg sd ON sd.node_idx = n.new_node_idx
            )
            SELECT
                node_idx,{node_select_final}
                entity_id,
                entity_kind,
                (coalesce(sum(out_degree) OVER (ORDER BY node_idx), 0) - out_degree)::INT AS out_offset,
                out_degree,
                in_degree,
                link_degree,
                strict_degree,
                canonical_name
            FROM assembled
            ORDER BY node_idx ASC
        """
        ).to_arrow_table()
        if nodes_raw.num_rows != node_count:
            raise ValueError(
                f"CSR node join mismatch: expected {node_count} nodes, got {nodes_raw.num_rows}"
            )
        nodes_meta = {
            **base_meta,
            b"spicyentities.csr_node_count": str(node_count).encode("utf-8"),
            b"spicyentities.csr_edge_count": str(edge_count).encode("utf-8"),
            b"spicyentities.csr_scope": b"full",
        }
        nodes_table = nodes_raw.cast(target_nodes_schema).replace_schema_metadata(nodes_meta)
        validate_csr_directory(nodes_table, topo_table)

        # Shared hub_class & DAF-conduit classification table across all full-graph nodes whenever
        # active or recent_36m_civic CSR is requested.
        excluded_daf_full_idxs: list[int] = []
        if emit_active_csr or emit_recent_civic_csr:
            granted_rtid = vocab.index("granted_to") if "granted_to" in vocab else -1
            gleif_fund_rtids = [
                rtid for rtid, kind in enumerate(vocab) if kind in ("gleif_subfund_of", "gleif_fund_managed_by")
            ]
            state_mgr_rtid = (
                vocab.index("state_corporate_manager_of") if "state_corporate_manager_of" in vocab else -1
            )
            hub_feat_tbl = con.execute(
                """
                WITH full_tot AS (
                    SELECT u AS full_node_idx, count(*)::INT AS total_degree
                    FROM (
                        SELECT src_idx AS u FROM csr_topology
                        UNION ALL
                        SELECT dst_idx AS u FROM csr_topology
                    )
                    GROUP BY u
                ),
                full_link AS (
                    SELECT u AS full_node_idx, count(*)::INT AS link_degree
                    FROM (
                        SELECT src_idx AS u FROM csr_topology WHERE (flags & 32) <> 0
                        UNION ALL
                        SELECT dst_idx AS u FROM csr_topology WHERE (flags & 32) <> 0
                    )
                    GROUP BY u
                ),
                granted_deg AS (
                    SELECT u AS full_node_idx, count(*)::INT AS granted_to_degree
                    FROM (
                        SELECT src_idx AS u FROM csr_topology WHERE rel_type_id = ?
                        UNION ALL
                        SELECT dst_idx AS u FROM csr_topology WHERE rel_type_id = ?
                    )
                    GROUP BY u
                ),
                granted_out AS (
                    SELECT src_idx AS full_node_idx, count(*)::INT AS granted_out_degree
                    FROM csr_topology
                    WHERE rel_type_id = ? AND (flags & 156) = 0
                    GROUP BY src_idx
                ),
                gleif_fund_deg AS (
                    SELECT u AS full_node_idx, count(*)::INT AS gleif_fund_active_degree
                    FROM (
                        SELECT src_idx AS u FROM csr_topology
                        WHERE (flags & 32) <> 0 AND rel_type_id IN (SELECT unnest(?)::SMALLINT)
                        UNION ALL
                        SELECT dst_idx AS u FROM csr_topology
                        WHERE (flags & 32) <> 0 AND rel_type_id IN (SELECT unnest(?)::SMALLINT)
                    )
                    GROUP BY u
                ),
                state_mgr_deg AS (
                    SELECT u AS full_node_idx, count(*)::INT AS state_corp_mgr_degree
                    FROM (
                        SELECT src_idx AS u FROM csr_topology WHERE rel_type_id = ?
                        UNION ALL
                        SELECT dst_idx AS u FROM csr_topology WHERE rel_type_id = ?
                    )
                    GROUP BY u
                )
                SELECT
                    m.new_node_idx::INT AS full_node_idx,
                    en.entity_kind::TINYINT AS entity_kind,
                    en.org_kind::VARCHAR AS org_kind,
                    en.canonical_name::VARCHAR AS canonical_name,
                    coalesce(ft.total_degree, 0)::INT AS total_degree,
                    coalesce(fl.link_degree, 0)::INT AS link_degree,
                    coalesce(gd.granted_to_degree, 0)::INT AS granted_to_degree,
                    coalesce(go.granted_out_degree, 0)::INT AS granted_out_degree,
                    coalesce(gfd.gleif_fund_active_degree, 0)::INT AS gleif_fund_active_degree,
                    coalesce(smd.state_corp_mgr_degree, 0)::INT AS state_corp_mgr_degree
                FROM full_node_map m
                JOIN entity_names en ON en.node = m.node
                LEFT JOIN full_tot ft ON ft.full_node_idx = m.new_node_idx
                LEFT JOIN full_link fl ON fl.full_node_idx = m.new_node_idx
                LEFT JOIN granted_deg gd ON gd.full_node_idx = m.new_node_idx
                LEFT JOIN granted_out go ON go.full_node_idx = m.new_node_idx
                LEFT JOIN gleif_fund_deg gfd ON gfd.full_node_idx = m.new_node_idx
                LEFT JOIN state_mgr_deg smd ON smd.full_node_idx = m.new_node_idx
                ORDER BY m.new_node_idx ASC
            """,
                [
                    granted_rtid,
                    granted_rtid,
                    granted_rtid,
                    gleif_fund_rtids,
                    gleif_fund_rtids,
                    state_mgr_rtid,
                    state_mgr_rtid,
                ],
            ).to_arrow_table()

            f_idxs = hub_feat_tbl["full_node_idx"].to_pylist()
            e_kinds = hub_feat_tbl["entity_kind"].to_pylist()
            o_kinds = hub_feat_tbl["org_kind"].to_pylist()
            c_names = hub_feat_tbl["canonical_name"].to_pylist()
            t_degs = hub_feat_tbl["total_degree"].to_pylist()
            l_degs = hub_feat_tbl["link_degree"].to_pylist()
            g_degs = hub_feat_tbl["granted_to_degree"].to_pylist()
            go_degs = hub_feat_tbl["granted_out_degree"].to_pylist()
            gf_degs = hub_feat_tbl["gleif_fund_active_degree"].to_pylist()
            sm_degs = hub_feat_tbl["state_corp_mgr_degree"].to_pylist()

            full_hub_classes: list[str] = []
            for fidx, ek, ok, cn, td, ld, gd, god, gfd, smd in zip(
                f_idxs, e_kinds, o_kinds, c_names, t_degs, l_degs, g_degs, go_degs, gf_degs, sm_degs, strict=True
            ):
                hc = (
                    "none"
                    if (ek == 0 or (td < 100 and ld < 250))
                    else classify_hub_class(
                        entity_kind=ek,
                        org_kind=ok,
                        canonical_name=cn,
                        total_degree=td,
                        link_degree=ld,
                        granted_to_degree=gd,
                        gleif_fund_active_degree=gfd,
                        state_corp_mgr_degree=smd,
                    )
                )
                full_hub_classes.append(hc)
                if hc == "daf_conduit" or (ek == 1 and god >= 50 and bool(_STRICT_DAF_CONDUIT_RE.search(cn or ""))):
                    excluded_daf_full_idxs.append(fidx)

            con.register(
                "full_hub_class_map",
                pa.table(
                    {
                        "full_node_idx": pa.array(f_idxs, type=pa.int32()),
                        "hub_class": pa.array(full_hub_classes, type=pa.string()),
                    }
                ),
            )
            del hub_feat_tbl

        def _assemble_scoped_active_csr(
            *,
            edge_src_table: str,
            scope: str,
            extra_meta: Mapping[bytes, bytes] | None = None,
        ) -> tuple[pa.Table, pa.Table, int, int]:
            """Build, validate, and return `(nodes_table, topo_table, node_count, edge_count)`
            using `GRAPH_NODES_ACTIVE_SCHEMA` + `GRAPH_TOPOLOGY_SCHEMA` with current-first ordering."""
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE _scoped_node_map AS
                WITH scoped_full_ids AS (
                    SELECT DISTINCT u AS old_node_idx
                    FROM (
                        SELECT src_idx AS u FROM {edge_src_table}
                        UNION ALL
                        SELECT dst_idx AS u FROM {edge_src_table}
                    )
                )
                SELECT
                    (row_number() OVER (ORDER BY en.entity_id ASC, en.entity_kind ASC) - 1)::INT AS new_node_idx,
                    a.old_node_idx::INT AS old_node_idx,
                    en.entity_id::VARCHAR AS entity_id,
                    en.entity_kind::TINYINT AS entity_kind,
                    coalesce(hc.hub_class, 'none')::VARCHAR AS hub_class,
                    en.canonical_name::VARCHAR AS canonical_name
                FROM scoped_full_ids a
                JOIN full_node_map m ON m.new_node_idx = a.old_node_idx
                JOIN entity_names en ON en.node = m.node
                LEFT JOIN full_hub_class_map hc ON hc.full_node_idx = a.old_node_idx
                ORDER BY new_node_idx ASC
            """
            )
            con.execute(
                f"""
                CREATE OR REPLACE TEMP TABLE _scoped_topo AS
                SELECT
                    (row_number() OVER (
                        ORDER BY
                            ms.new_node_idx ASC,
                            CASE WHEN (t.flags & 32) <> 0 THEN 0 ELSE 1 END ASC,
                            md.new_node_idx ASC,
                            t.rel_type_id ASC,
                            t.edge_idx ASC
                    ) - 1)::INT AS edge_idx,
                    ms.new_node_idx::INT AS src_idx,
                    md.new_node_idx::INT AS dst_idx,
                    t.rel_type_id::SMALLINT AS rel_type_id,
                    t.flags::UTINYINT AS flags,
                    t.valid_from::DATE AS valid_from,
                    t.valid_through::DATE AS valid_through,
                    t.episode_count::INT AS episode_count
                FROM {edge_src_table} t
                JOIN _scoped_node_map ms ON ms.old_node_idx = t.src_idx
                JOIN _scoped_node_map md ON md.old_node_idx = t.dst_idx
                ORDER BY edge_idx ASC
            """
            )
            s_node_count, s_edge_count = con.execute(
                "SELECT (SELECT count(*) FROM _scoped_node_map), (SELECT count(*) FROM _scoped_topo)"
            ).fetchone()
            scope_meta_common = {
                **base_meta,
                b"spicyentities.csr_node_count": str(s_node_count).encode("utf-8"),
                b"spicyentities.csr_edge_count": str(s_edge_count).encode("utf-8"),
                b"spicyentities.csr_scope": scope.encode("utf-8"),
                **(dict(extra_meta) if extra_meta else {}),
            }
            s_topo_meta = {
                **scope_meta_common,
                b"spicyentities.rel_type_vocab": json.dumps(vocab).encode("utf-8"),
                b"spicyentities.parent_predicates": json.dumps(list(PARENT_PREDICATES)).encode("utf-8"),
                b"spicyentities.ownership_scc_predicates": json.dumps(list(OWNERSHIP_SCC_PREDICATES)).encode("utf-8"),
            }
            s_topo_tbl = (
                con.execute("SELECT * FROM _scoped_topo ORDER BY edge_idx ASC")
                .to_arrow_table()
                .cast(GRAPH_TOPOLOGY_SCHEMA)
                .replace_schema_metadata(s_topo_meta)
            )
            _validate_topology_flags(s_topo_tbl["flags"])

            s_nodes_raw = con.execute(
                """
                WITH sc_out AS (
                    SELECT
                        src_idx AS node_idx,
                        count(*)::INT AS out_degree,
                        coalesce(sum(CASE WHEN (flags & 32) <> 0 THEN 1 ELSE 0 END), 0)::INT AS current_out_degree
                    FROM _scoped_topo
                    GROUP BY src_idx
                ),
                sc_in AS (
                    SELECT dst_idx AS node_idx, count(*)::INT AS in_degree
                    FROM _scoped_topo
                    GROUP BY dst_idx
                ),
                sc_link AS (
                    SELECT u AS node_idx, count(*)::INT AS link_degree
                    FROM (
                        SELECT src_idx AS u FROM _scoped_topo WHERE (flags & 32) <> 0
                        UNION ALL
                        SELECT dst_idx AS u FROM _scoped_topo WHERE (flags & 32) <> 0
                    )
                    GROUP BY u
                ),
                sc_strict AS (
                    SELECT u AS node_idx, count(*)::INT AS strict_degree
                    FROM (
                        SELECT src_idx AS u FROM _scoped_topo WHERE (flags & 64) <> 0
                        UNION ALL
                        SELECT dst_idx AS u FROM _scoped_topo WHERE (flags & 64) <> 0
                    )
                    GROUP BY u
                ),
                assembled AS (
                    SELECT
                        m.new_node_idx::INT AS node_idx,
                        m.entity_id::VARCHAR AS entity_id,
                        m.entity_kind::TINYINT AS entity_kind,
                        coalesce(so.out_degree, 0)::INT AS out_degree,
                        coalesce(so.current_out_degree, 0)::INT AS current_out_degree,
                        coalesce(si.in_degree, 0)::INT AS in_degree,
                        coalesce(sl.link_degree, 0)::INT AS link_degree,
                        coalesce(sst.strict_degree, 0)::INT AS strict_degree,
                        m.hub_class::VARCHAR AS hub_class,
                        m.canonical_name::VARCHAR AS canonical_name
                    FROM _scoped_node_map m
                    LEFT JOIN sc_out so ON so.node_idx = m.new_node_idx
                    LEFT JOIN sc_in si ON si.node_idx = m.new_node_idx
                    LEFT JOIN sc_link sl ON sl.node_idx = m.new_node_idx
                    LEFT JOIN sc_strict sst ON sst.node_idx = m.new_node_idx
                )
                SELECT
                    node_idx,
                    entity_id,
                    entity_kind,
                    (coalesce(sum(out_degree) OVER (ORDER BY node_idx), 0) - out_degree)::INT AS out_offset,
                    current_out_degree,
                    out_degree,
                    in_degree,
                    link_degree,
                    strict_degree,
                    hub_class,
                    canonical_name
                FROM assembled
                ORDER BY node_idx ASC
            """
            ).to_arrow_table()
            s_nodes_tbl = s_nodes_raw.cast(GRAPH_NODES_ACTIVE_SCHEMA).replace_schema_metadata(scope_meta_common)
            validate_csr_directory(s_nodes_tbl, s_topo_tbl)
            return s_nodes_tbl, s_topo_tbl, int(s_node_count), int(s_edge_count)

        act_topo_table: pa.Table | None = None
        act_nodes_table: pa.Table | None = None
        if emit_active_csr:
            con.execute(
                """
                CREATE TEMP VIEW _active_edges_src AS
                SELECT * FROM csr_topology WHERE (flags & 32) <> 0
            """
            )
            act_nodes_table, act_topo_table, _, _ = _assemble_scoped_active_csr(
                edge_src_table="_active_edges_src",
                scope="active",
            )

        rc_topo_table: pa.Table | None = None
        rc_nodes_table: pa.Table | None = None
        rc_cutoff_str = ""
        rc_grant_edges = 0
        rc_civic_edges = 0
        rc_est_csr_bytes = 0
        if emit_recent_civic_csr:
            cutoff_date = (
                _subtract_months_clamped(as_of_val, recent_civic_months)
                if as_of_val is not None
                else None
            )
            rc_cutoff_str = cutoff_date.isoformat() if cutoff_date is not None else ""
            grant_rtids = [rtid for rtid, kind in enumerate(vocab) if kind in GRANTS_PAYMENTS_PREDICATES]
            con.register(
                "excluded_daf_nodes",
                pa.table({"node_idx": pa.array(sorted(set(excluded_daf_full_idxs)), type=pa.int32())}),
            )

            lfa_edge_idxs: list[int] = []
            if include_latest_filing_active and edge_count > 0:
                lfa_input = con.execute(
                    """
                    SELECT
                        t.edge_idx,
                        e.kind AS relationship_type,
                        e.asserted_by,
                        e.src_index AS src_index,
                        e.dst_index AS dst_index,
                        e.is_current,
                        e.conflict,
                        e.source_conflict,
                        e.cycle_quarantined,
                        t.flags,
                        e.valid_through,
                        e.as_of
                    FROM csr_topology_ext t
                    JOIN csr_edges e ON e.edge_index = t.orig_edge_idx
                """
                ).to_arrow_table()
                lfa_tagged = latest_filing_active(lfa_input, as_of=as_of_val)
                lfa_edge_idxs = [
                    int(eidx)
                    for eidx, active_flag in zip(
                        lfa_tagged["edge_idx"].to_pylist(),
                        lfa_tagged["latest_filing_active"].to_pylist(),
                        strict=True,
                    )
                    if active_flag
                ]
            con.register(
                "_lfa_active_edges",
                pa.table({"edge_idx": pa.array(lfa_edge_idxs, type=pa.int32())}),
            )

            # Enriched non-conflict edge pool with grant flag and strict boundary-anchored / JSON
            # monetary parser (total_cash_usd | total_usd; rejects <= 0 / NaN / inf; fails closed
            # on NULL for cash-thresholded 2core_100k bridges).
            con.execute(
                """
                CREATE TEMP TABLE _rc_pool AS
                WITH parsed AS (
                    SELECT
                        t.edge_idx,
                        t.src_idx,
                        t.dst_idx,
                        t.rel_type_id,
                        t.flags,
                        t.valid_from,
                        t.valid_through,
                        t.episode_count,
                        (t.rel_type_id IN (SELECT unnest(?)::SMALLINT)) AS is_grant,
                        (lfa.edge_idx IS NOT NULL) AS is_latest_filing_active,
                        CASE
                            WHEN e.role_detail IS NULL OR trim(e.role_detail) = '' THEN NULL
                            WHEN left(trim(e.role_detail), 1) = '{' AND json_valid(e.role_detail) THEN
                                CASE
                                    WHEN json_type(e.role_detail, '$.total_cash_usd') IN ('UBIGINT', 'BIGINT', 'DOUBLE', 'VARCHAR')
                                    THEN TRY_CAST(json_extract_string(e.role_detail, '$.total_cash_usd') AS DOUBLE)
                                    WHEN json_type(e.role_detail, '$.total_usd') IN ('UBIGINT', 'BIGINT', 'DOUBLE', 'VARCHAR')
                                    THEN TRY_CAST(json_extract_string(e.role_detail, '$.total_usd') AS DOUBLE)
                                    ELSE NULL
                                END
                            ELSE
                                TRY_CAST(
                                    NULLIF(
                                        regexp_extract(
                                            e.role_detail,
                                            '(?:^|[;\\s,])(?:total_cash_usd|total_usd)=([^;\\s,]+)',
                                            1
                                        ),
                                        ''
                                    ) AS DOUBLE
                                )
                        END AS raw_usd
                    FROM csr_topology_ext t
                    JOIN csr_edges e ON e.edge_index = t.orig_edge_idx
                    LEFT JOIN _lfa_active_edges lfa ON lfa.edge_idx = t.edge_idx
                    WHERE (t.flags & 156) = 0
                )
                SELECT
                    edge_idx,
                    src_idx,
                    dst_idx,
                    rel_type_id,
                    flags,
                    valid_from,
                    valid_through,
                    episode_count,
                    is_grant,
                    is_latest_filing_active,
                    CASE
                        WHEN raw_usd IS NOT NULL AND isfinite(raw_usd) AND raw_usd > 0
                        THEN raw_usd
                        ELSE NULL
                    END AS cash_usd
                FROM parsed
            """,
                [grant_rtids],
            )

            # Civic (non-grant) base: active is_link=1 OR valid_through >= cutoff_date (plus optional latest_filing_active).
            con.execute(
                """
                CREATE TEMP TABLE _rc_civic_edges AS
                SELECT
                    edge_idx, src_idx, dst_idx, rel_type_id, flags,
                    valid_from, valid_through, episode_count, is_grant
                FROM _rc_pool
                WHERE NOT is_grant
                  AND (
                      (flags & 32) <> 0
                      OR (?::DATE IS NOT NULL AND valid_through IS NOT NULL AND valid_through >= ?::DATE)
                      OR is_latest_filing_active
                  )
            """,
                [cutoff_date, cutoff_date],
            )
            con.execute(
                """
                CREATE TEMP TABLE _rc_civic_nodes AS
                SELECT src_idx AS node_idx FROM _rc_civic_edges
                UNION
                SELECT dst_idx AS node_idx FROM _rc_civic_edges
            """
            )

            if grant_bridge_mode == "none":
                con.execute("CREATE TEMP TABLE _rc_selected AS SELECT * FROM _rc_civic_edges")
            elif grant_bridge_mode == "civic_bridges":
                # KILL-4 B2: all-time non-conflict non-DAF grants with BOTH endpoints already in civic_nodes (0 new nodes).
                con.execute(
                    """
                    CREATE TEMP TABLE _rc_selected AS
                    SELECT * FROM _rc_civic_edges
                    UNION ALL
                    SELECT
                        g.edge_idx, g.src_idx, g.dst_idx, g.rel_type_id, g.flags,
                        g.valid_from, g.valid_through, g.episode_count, g.is_grant
                    FROM _rc_pool g
                    WHERE g.is_grant
                      AND g.src_idx NOT IN (SELECT node_idx FROM excluded_daf_nodes)
                      AND g.dst_idx NOT IN (SELECT node_idx FROM excluded_daf_nodes)
                      AND g.src_idx IN (SELECT node_idx FROM _rc_civic_nodes)
                      AND g.dst_idx IN (SELECT node_idx FROM _rc_civic_nodes)
                """
                )
            else:
                # KILL-4 C3 ("2core_100k") or A3 ("2core_all"): iterative 2-core leaf pruning on grant-only nodes.
                # Fail CLOSED on cash_usd IS NULL in 2core_100k (strictly requires verified positive cash_usd >= min).
                min_usd_filter = (
                    "AND g.cash_usd IS NOT NULL AND g.cash_usd >= ?::DOUBLE"
                    if grant_bridge_mode == "2core_100k"
                    else ""
                )
                seed_params: list[Any] = [cutoff_date, cutoff_date]
                if grant_bridge_mode == "2core_100k":
                    seed_params.append(float(grant_bridge_min_usd))
                con.execute(
                    f"""
                    CREATE TEMP TABLE _rc_kcore_cur AS
                    SELECT * FROM _rc_civic_edges
                    UNION ALL
                    SELECT
                        g.edge_idx, g.src_idx, g.dst_idx, g.rel_type_id, g.flags,
                        g.valid_from, g.valid_through, g.episode_count, g.is_grant
                    FROM _rc_pool g
                    WHERE g.is_grant
                      AND (
                          (g.flags & 32) <> 0
                          OR (?::DATE IS NOT NULL AND g.valid_through IS NOT NULL AND g.valid_through >= ?::DATE)
                          OR g.is_latest_filing_active
                      )
                      AND g.src_idx NOT IN (SELECT node_idx FROM excluded_daf_nodes)
                      AND g.dst_idx NOT IN (SELECT node_idx FROM excluded_daf_nodes)
                      {min_usd_filter}
                """,
                    seed_params,
                )
                # Guaranteed finite termination: each continuing step strictly shrinks row count.
                while True:
                    n_before = int(con.execute("SELECT count(*) FROM _rc_kcore_cur").fetchone()[0])
                    if n_before == 0:
                        break
                    con.execute(
                        """
                        CREATE OR REPLACE TEMP TABLE _rc_kcore_deg AS
                        WITH undirected AS (
                            SELECT src_idx AS a, dst_idx AS b, is_grant FROM _rc_kcore_cur
                            UNION ALL
                            SELECT dst_idx AS a, src_idx AS b, is_grant FROM _rc_kcore_cur
                        )
                        SELECT
                            a AS node_idx,
                            count(DISTINCT b) AS nbr_deg,
                            bool_or(NOT is_grant) AS has_civic
                        FROM undirected
                        GROUP BY a
                    """
                    )
                    con.execute(
                        """
                        CREATE OR REPLACE TEMP TABLE _rc_kcore_next AS
                        SELECT e.*
                        FROM _rc_kcore_cur e
                        JOIN _rc_kcore_deg du ON du.node_idx = e.src_idx
                        JOIN _rc_kcore_deg dv ON dv.node_idx = e.dst_idx
                        WHERE NOT e.is_grant
                           OR ((du.has_civic OR du.nbr_deg >= 2) AND (dv.has_civic OR dv.nbr_deg >= 2))
                    """
                    )
                    n_after = int(con.execute("SELECT count(*) FROM _rc_kcore_next").fetchone()[0])
                    con.execute("DROP TABLE _rc_kcore_cur; ALTER TABLE _rc_kcore_next RENAME TO _rc_kcore_cur;")
                    if n_after == n_before:
                        break
                con.execute("CREATE TEMP TABLE _rc_selected AS SELECT * FROM _rc_kcore_cur")

            rc_grant_edges = int(
                con.execute("SELECT count(*) FILTER (WHERE is_grant) FROM _rc_selected").fetchone()[0]
            )
            rc_extra_meta = {
                b"spicyentities.recent_civic_months": str(recent_civic_months).encode("utf-8"),
                b"spicyentities.grant_bridge_mode": grant_bridge_mode.encode("utf-8"),
                b"spicyentities.recent_civic_cutoff": rc_cutoff_str.encode("utf-8"),
            }
            rc_nodes_table, rc_topo_table, rc_n_cnt, rc_e_cnt = _assemble_scoped_active_csr(
                edge_src_table="_rc_selected",
                scope=RECENT_CIVIC_CSR_SCOPE,
                extra_meta=rc_extra_meta,
            )
            rc_civic_edges = rc_e_cnt - rc_grant_edges
            rc_est_csr_bytes = _estimate_csr_array_bytes(rc_n_cnt, rc_e_cnt)

        link_edge_count, strict_link_edge_count, conflict_edge_count, cycle_quarantined_count = (
            con.execute(
                """
                SELECT
                    coalesce(sum(CASE WHEN (flags & 32) <> 0 THEN 1 ELSE 0 END), 0)::BIGINT,
                    coalesce(sum(CASE WHEN (flags & 64) <> 0 THEN 1 ELSE 0 END), 0)::BIGINT,
                    coalesce(sum(CASE WHEN (flags & 16) <> 0 THEN 1 ELSE 0 END), 0)::BIGINT,
                    coalesce(sum(CASE WHEN (flags & 8) <> 0 THEN 1 ELSE 0 END), 0)::BIGINT
                FROM csr_topology
            """
            ).fetchone()
        )

    resolved_out.mkdir(parents=True, exist_ok=True)
    topo_path = resolved_out / "graph_topology.parquet"
    nodes_path = resolved_out / "graph_nodes.parquet"
    act_topo_path = resolved_out / "graph_topology_active.parquet"
    act_nodes_path = resolved_out / "graph_nodes_active.parquet"
    rc_topo_path = resolved_out / "graph_topology_recent_36m_civic.parquet"
    rc_nodes_path = resolved_out / "graph_nodes_recent_36m_civic.parquet"

    def _write_topology_parquet(tbl: pa.Table, dest: Path) -> None:
        pq.write_table(
            tbl,
            dest,
            compression="zstd",
            compression_level=_CSR_ZSTD_LEVEL,
            row_group_size=_CSR_ROW_GROUP_SIZE,
            data_page_version="1.0",
            use_dictionary=["rel_type_id", "flags", "valid_from", "valid_through", "episode_count"],
            column_encoding={
                "edge_idx": "DELTA_BINARY_PACKED",
                "src_idx": "DELTA_BINARY_PACKED",
                "dst_idx": "DELTA_BINARY_PACKED",
            },
            write_statistics=True,
            write_page_index=True,
        )

    def _write_active_nodes_parquet(tbl: pa.Table, dest: Path) -> None:
        pq.write_table(
            tbl,
            dest,
            compression="zstd",
            compression_level=_CSR_ZSTD_LEVEL,
            row_group_size=_CSR_ROW_GROUP_SIZE,
            data_page_version="1.0",
            use_dictionary=[
                "entity_kind",
                "current_out_degree",
                "out_degree",
                "in_degree",
                "link_degree",
                "strict_degree",
                "hub_class",
            ],
            column_encoding={
                "node_idx": "DELTA_BINARY_PACKED",
                "out_offset": "DELTA_BINARY_PACKED",
            },
            write_statistics=True,
            write_page_index=True,
        )

    family_rel_ids: dict[str, list[int]] = {fam: [] for fam in RELATIONSHIP_FAMILIES}
    if emit_family_shards:
        for rtid, kind in enumerate(vocab):
            fam = classify_relationship_family(kind)
            if fam is not None:
                family_rel_ids[fam].append(rtid)

    nodes_rows = nodes_table.num_rows
    topo_rows = topo_table.num_rows
    act_nodes_rows = act_nodes_table.num_rows if act_nodes_table is not None else 0
    act_topo_rows = act_topo_table.num_rows if act_topo_table is not None else 0
    rc_nodes_rows = rc_nodes_table.num_rows if rc_nodes_table is not None else 0
    rc_topo_rows = rc_topo_table.num_rows if rc_topo_table is not None else 0

    family_shards_result: dict[str, dict[str, Any]] = {}
    active_result: dict[str, dict[str, Any]] | None = None
    recent_civic_result: dict[str, Any] | None = None
    with tempfile.TemporaryDirectory(dir=resolved_out) as work:
        staged_topo = Path(work) / "graph_topology.parquet"
        staged_nodes = Path(work) / "graph_nodes.parquet"
        _write_topology_parquet(topo_table, staged_topo)
        pq.write_table(
            nodes_table,
            staged_nodes,
            compression="zstd",
            compression_level=_CSR_ZSTD_LEVEL,
            row_group_size=_CSR_ROW_GROUP_SIZE,
            data_page_version="1.0",
            use_dictionary=["entity_kind", "out_degree", "in_degree", "link_degree", "strict_degree"],
            column_encoding={
                "node_idx": "DELTA_BINARY_PACKED",
                "out_offset": "DELTA_BINARY_PACKED",
            },
            write_statistics=True,
            write_page_index=True,
        )
        del nodes_table
        topo_sha, topo_size = _sha256_file_and_size(staged_topo)
        nodes_sha, nodes_size = _sha256_file_and_size(staged_nodes)

        staged_act_topo: Path | None = None
        staged_act_nodes: Path | None = None
        act_topo_size = 0
        act_nodes_size = 0
        act_topo_sha = ""
        act_nodes_sha = ""
        if emit_active_csr and act_topo_table is not None and act_nodes_table is not None:
            staged_act_topo = Path(work) / "graph_topology_active.parquet"
            staged_act_nodes = Path(work) / "graph_nodes_active.parquet"
            _write_topology_parquet(act_topo_table, staged_act_topo)
            _write_active_nodes_parquet(act_nodes_table, staged_act_nodes)
            act_topo_table = None
            act_nodes_table = None
            act_topo_sha, act_topo_size = _sha256_file_and_size(staged_act_topo)
            act_nodes_sha, act_nodes_size = _sha256_file_and_size(staged_act_nodes)

        staged_rc_topo: Path | None = None
        staged_rc_nodes: Path | None = None
        rc_topo_size = 0
        rc_nodes_size = 0
        rc_topo_sha = ""
        rc_nodes_sha = ""
        if emit_recent_civic_csr and rc_topo_table is not None and rc_nodes_table is not None:
            staged_rc_topo = Path(work) / "graph_topology_recent_36m_civic.parquet"
            staged_rc_nodes = Path(work) / "graph_nodes_recent_36m_civic.parquet"
            _write_topology_parquet(rc_topo_table, staged_rc_topo)
            _write_active_nodes_parquet(rc_nodes_table, staged_rc_nodes)
            rc_topo_table = None
            rc_nodes_table = None
            rc_topo_sha, rc_topo_size = _sha256_file_and_size(staged_rc_topo)
            rc_nodes_sha, rc_nodes_size = _sha256_file_and_size(staged_rc_nodes)

        # Build, validate, write, stream-hash, and release each family shard one at a time
        # to avoid holding all 6 Arrow tables or raw Parquet byte buffers concurrently in RAM.
        staged_families: list[tuple[str, Path, Path, int, str, int]] = []
        if emit_family_shards:
            shards_dir = resolved_out / GRAPH_FAMILY_SHARDS_DIR
            shards_dir.mkdir(parents=True, exist_ok=True)
            for fam in RELATIONSHIP_FAMILIES:
                rtids = family_rel_ids[fam]
                if topo_table.num_rows > 0 and rtids:
                    mask = pc.is_in(topo_table["rel_type_id"], value_set=pa.array(rtids, type=pa.int16()))
                    sub = topo_table.filter(mask)
                    if sub.num_rows > 0:
                        dense_idx = pa.array(range(sub.num_rows), type=pa.int32())
                        sub = sub.set_column(0, "edge_idx", dense_idx)
                else:
                    sub = GRAPH_TOPOLOGY_SCHEMA.empty_table()
                fam_meta = {
                    **topo_meta,
                    b"spicyentities.csr_edge_count": str(sub.num_rows).encode("utf-8"),
                    b"spicyentities.csr_scope": f"family:{fam}".encode("utf-8"),
                    b"spicyentities.relationship_family": fam.encode("utf-8"),
                }
                fam_tbl = sub.cast(GRAPH_TOPOLOGY_SCHEMA).replace_schema_metadata(fam_meta)
                del sub
                _validate_topology_flags(fam_tbl["flags"])
                _validate_current_first_ordering(fam_tbl, label=f"graph_topology_{fam}")
                f_rows = fam_tbl.num_rows
                fname = f"graph_topology_{fam}.parquet"
                staged_f = Path(work) / fname
                _write_topology_parquet(fam_tbl, staged_f)
                del fam_tbl
                f_sha, f_size = _sha256_file_and_size(staged_f)
                if f_size > max_family_shard_bytes:
                    raise ValueError(
                        f"CSR family shard {fam!r} ({f_size} bytes) exceeds "
                        f"max_family_shard_bytes ({max_family_shard_bytes})"
                    )
                staged_families.append((fam, staged_f, shards_dir / fname, f_size, f_sha, f_rows))

        del topo_table

        os.replace(staged_topo, topo_path)
        os.replace(staged_nodes, nodes_path)
        if staged_act_topo is not None and staged_act_nodes is not None:
            os.replace(staged_act_topo, act_topo_path)
            os.replace(staged_act_nodes, act_nodes_path)
            active_result = {
                "topology": {
                    "path": str(act_topo_path),
                    "rel_path": "graph_topology_active.parquet",
                    "rows": act_topo_rows,
                    "bytes": act_topo_size,
                    "sha256": act_topo_sha,
                },
                "nodes": {
                    "path": str(act_nodes_path),
                    "rel_path": "graph_nodes_active.parquet",
                    "rows": act_nodes_rows,
                    "bytes": act_nodes_size,
                    "sha256": act_nodes_sha,
                },
            }
        if staged_rc_topo is not None and staged_rc_nodes is not None:
            os.replace(staged_rc_topo, rc_topo_path)
            os.replace(staged_rc_nodes, rc_nodes_path)
            recent_civic_result = {
                "topology": {
                    "path": str(rc_topo_path),
                    "rel_path": "graph_topology_recent_36m_civic.parquet",
                    "rows": rc_topo_rows,
                    "bytes": rc_topo_size,
                    "sha256": rc_topo_sha,
                },
                "nodes": {
                    "path": str(rc_nodes_path),
                    "rel_path": "graph_nodes_recent_36m_civic.parquet",
                    "rows": rc_nodes_rows,
                    "bytes": rc_nodes_size,
                    "sha256": rc_nodes_sha,
                },
                "recent_civic_months": recent_civic_months,
                "grant_bridge_mode": grant_bridge_mode,
                "cutoff_date": rc_cutoff_str,
                "civic_edges": int(rc_civic_edges),
                "grant_edges": int(rc_grant_edges),
                "estimated_csr_bytes": int(rc_est_csr_bytes),
                "daf_conduits_excluded": len(set(excluded_daf_full_idxs)),
            }
        for fam, staged_f, final_f, f_size, f_sha, f_rows in staged_families:
            os.replace(staged_f, final_f)
            family_shards_result[fam] = {
                "path": str(final_f),
                "rel_path": f"{GRAPH_FAMILY_SHARDS_DIR}/graph_topology_{fam}.parquet",
                "rows": f_rows,
                "bytes": f_size,
                "sha256": f_sha,
            }

    return {
        "schema_version": GRAPH_SCHEMA_VERSION,
        "csr_version": CSR_VERSION,
        "csr_ordering": CSR_ORDERING,
        "release_id": release.release_id,
        "lock_sha256": release.lock_sha256,
        "as_of": as_of_str,
        "rel_type_vocab": vocab,
        "parent_predicates": list(PARENT_PREDICATES),
        "ownership_scc_predicates": list(OWNERSHIP_SCC_PREDICATES),
        "nodes": {
            "path": str(nodes_path),
            "rows": nodes_rows,
            "bytes": nodes_size,
            "sha256": nodes_sha,
        },
        "topology": {
            "path": str(topo_path),
            "rows": topo_rows,
            "bytes": topo_size,
            "sha256": topo_sha,
            "link_edges": int(link_edge_count),
            "strict_link_edges": int(strict_link_edge_count),
            "conflict_edges": int(conflict_edge_count),
            "cycle_quarantined_edges": int(cycle_quarantined_count),
            "self_loops_suppressed": int(self_loops_suppressed),
            "sentinel_dates_scrubbed": int(sentinel_dates_scrubbed),
        },
        **({"family_shards": family_shards_result} if emit_family_shards else {}),
        **({"active": active_result} if active_result is not None else {}),
        **({"recent_36m_civic": recent_civic_result} if recent_civic_result is not None else {}),
    }


def _col_memoryview(col: pa.ChunkedArray, fmt: str) -> memoryview:
    if len(col) == 0 or col.num_chunks == 0:
        return memoryview(b"").cast(fmt)
    arr = col.chunk(0)
    buf = arr.buffers()[1]
    if buf is None:
        return memoryview(b"").cast(fmt)
    return memoryview(buf).cast(fmt)[: len(arr)]


class CsrGraphIndex:
    """Zero-copy Arrow-backed undirected CSR index for `< 25 ms` Six-Degrees BiBFS."""

    __slots__ = (
        "_adj_table",
        "_off_table",
        "_is_conduit_arr",
        "dir_mv",
        "edge_mv",
        "entity_to_idx",
        "flag_mv",
        "hub_classes",
        "idx_to_entity",
        "is_conduit_mv",
        "link_deg_mv",
        "num_edges",
        "num_nodes",
        "off_mv",
        "adj_deg_mv",
        "signature",
        "strict_deg_mv",
        "v_mv",
    )

    def __init__(
        self,
        *,
        adj_table: pa.Table,
        off_table: pa.Table,
        num_nodes: int,
        num_edges: int,
        signature: tuple[int, ...],
    ) -> None:
        self._adj_table = adj_table
        self._off_table = off_table
        self.num_nodes = num_nodes
        self.num_edges = num_edges
        self.signature = signature
        self.v_mv = _col_memoryview(adj_table["v"], "i")
        self.edge_mv = _col_memoryview(adj_table["edge_idx"], "i")
        self.dir_mv = _col_memoryview(adj_table["dir"], "b")
        self.flag_mv = _col_memoryview(adj_table["flags"], "B")
        self.off_mv = _col_memoryview(off_table["off"], "i")
        self.adj_deg_mv = _col_memoryview(off_table["adj_deg"], "i")
        self.strict_deg_mv = _col_memoryview(off_table["strict_degree"], "i")
        self.link_deg_mv = _col_memoryview(off_table["link_degree"], "i")
        if "hub_class" in off_table.column_names:
            raw_hc = off_table["hub_class"].to_pylist()
            self.hub_classes: list[str] = [str(hc) if hc is not None else "none" for hc in raw_hc]
        else:
            self.hub_classes = ["none"] * num_nodes
        self._is_conduit_arr = pa.array(
            [1 if hc in CONDUIT_HUB_CLASSES else 0 for hc in self.hub_classes],
            type=pa.uint8(),
        )
        self.is_conduit_mv = (
            memoryview(self._is_conduit_arr.buffers()[1]).cast("B")[: len(self._is_conduit_arr)]
            if len(self._is_conduit_arr) > 0
            else memoryview(b"").cast("B")
        )
        if "entity_id" in off_table.column_names:
            eids = off_table["entity_id"].to_pylist()
            self.idx_to_entity: list[str] | None = eids
            self.entity_to_idx: dict[str, int] | None = {str(eid): idx for idx, eid in enumerate(eids)}
        else:
            self.idx_to_entity = None
            self.entity_to_idx = None

    def iter_neighbors(self, u: int, flag_mask: int) -> list[tuple[int, int, int]]:
        """Return deduplicated `(v, min_edge_idx, dir)` neighbors allowed by `flag_mask`."""
        start = self.off_mv[u]
        end = start + self.adj_deg_mv[u]
        v_mv = self.v_mv
        e_mv = self.edge_mv
        d_mv = self.dir_mv
        f_mv = self.flag_mv
        out: list[tuple[int, int, int]] = []
        last_v = -1
        for idx in range(start, end):
            if f_mv[idx] & flag_mask:
                nb = v_mv[idx]
                if nb != last_v:
                    last_v = nb
                    out.append((nb, e_mv[idx], d_mv[idx]))
        return out


_CSR_INDEX_CACHE: weakref.WeakKeyDictionary[duckdb.DuckDBPyConnection, CsrGraphIndex] = (
    weakref.WeakKeyDictionary()
)


def _graph_nodes_has_hub_class(con: duckdb.DuckDBPyConnection) -> bool:
    cols = {str(row[0]).lower() for row in con.execute("DESCRIBE graph_nodes").fetchall()}
    return "hub_class" in cols


def _graph_signature(con: duckdb.DuckDBPyConnection, *, has_hub_class: bool) -> tuple[int, ...]:
    hash_expr = (
        "hash(node_idx, entity_id, strict_degree, link_degree, coalesce(hub_class, 'none'))"
        if has_hub_class
        else "hash(node_idx, entity_id, strict_degree, link_degree)"
    )
    row = con.execute(
        f"""
        SELECT
            n.n_cnt, n.n_xor, n.n_hsum,
            t.e_cnt, t.e_xor, t.e_hsum, t.e_bit7
        FROM (
            SELECT
                count(*)::BIGINT AS n_cnt,
                coalesce(bit_xor({hash_expr}), 0)::UBIGINT AS n_xor,
                coalesce(
                    sum(({hash_expr} & 2147483647::UBIGINT)::HUGEINT), 0
                )::HUGEINT AS n_hsum
            FROM graph_nodes
        ) n,
        (
            SELECT
                count(*)::BIGINT AS e_cnt,
                coalesce(bit_xor(hash(edge_idx, src_idx, dst_idx, flags)), 0)::UBIGINT AS e_xor,
                coalesce(
                    sum((hash(edge_idx, src_idx, dst_idx, flags) & 2147483647::UBIGINT)::HUGEINT), 0
                )::HUGEINT AS e_hsum,
                coalesce(sum(CASE WHEN flags IS NULL OR (flags & 128) <> 0 THEN 1 ELSE 0 END), 0)::BIGINT AS e_bit7
            FROM graph_topology
        ) t
    """
    ).fetchone()
    if int(row[6]) > 0:
        raise ValueError(
            f"graph_topology.flags has NULL or reserved bit7 set on {int(row[6])} row(s)"
        )
    return (1 if has_hub_class else 0, *(int(v) for v in row[:6]))


def load_csr_index(con: duckdb.DuckDBPyConnection) -> CsrGraphIndex:
    """Load or retrieve a cached zero-copy undirected CSR index for `graph_nodes`/`graph_topology`."""
    has_hub_class = _graph_nodes_has_hub_class(con)
    sig = _graph_signature(con, has_hub_class=has_hub_class)
    cached = _CSR_INDEX_CACHE.get(con)
    if cached is not None and cached.signature == sig:
        return cached

    # Defense-in-depth: mask out source_conflict|cycle_quarantined|conflict|bit7 (4|8|16|128 = 156).
    adj_table = (
        con.execute(
            """
            SELECT u::INT AS u, v::INT AS v, edge_idx::INT AS edge_idx, dir::TINYINT AS dir, flags::UTINYINT AS flags
            FROM (
                SELECT src_idx AS u, dst_idx AS v, edge_idx, 1::TINYINT AS dir, flags
                FROM graph_topology
                WHERE (flags & 32) <> 0 AND (flags & 156) = 0 AND src_idx <> dst_idx
                UNION ALL
                SELECT dst_idx AS u, src_idx AS v, edge_idx, -1::TINYINT AS dir, flags
                FROM graph_topology
                WHERE (flags & 32) <> 0 AND (flags & 156) = 0 AND src_idx <> dst_idx
            )
            ORDER BY u ASC, v ASC, edge_idx ASC
        """
        )
        .to_arrow_table()
        .combine_chunks()
    )

    hub_select = (
        "coalesce(n.hub_class, 'none')::VARCHAR AS hub_class"
        if has_hub_class
        else "'none'::VARCHAR AS hub_class"
    )
    off_table = (
        con.execute(
            f"""
            WITH degs AS (
                SELECT u AS node_idx, count(*)::INT AS adj_deg
                FROM (
                    SELECT src_idx AS u FROM graph_topology WHERE (flags & 32) <> 0 AND (flags & 156) = 0 AND src_idx <> dst_idx
                    UNION ALL
                    SELECT dst_idx AS u FROM graph_topology WHERE (flags & 32) <> 0 AND (flags & 156) = 0 AND src_idx <> dst_idx
                )
                GROUP BY u
            )
            SELECT
                n.node_idx::INT AS node_idx,
                n.entity_id::VARCHAR AS entity_id,
                (coalesce(sum(d.adj_deg) OVER (ORDER BY n.node_idx), 0) - coalesce(d.adj_deg, 0))::INT AS off,
                coalesce(d.adj_deg, 0)::INT AS adj_deg,
                n.strict_degree::INT AS strict_degree,
                n.link_degree::INT AS link_degree,
                {hub_select}
            FROM graph_nodes n
            LEFT JOIN degs d ON d.node_idx = n.node_idx
            ORDER BY n.node_idx ASC
        """
        )
        .to_arrow_table()
        .combine_chunks()
    )

    index = CsrGraphIndex(
        adj_table=adj_table,
        off_table=off_table,
        num_nodes=sig[1],
        num_edges=sig[4],
        signature=sig,
    )
    _CSR_INDEX_CACHE[con] = index
    return index


def register_six_degrees_macro(con: duckdb.DuckDBPyConnection) -> None:
    """Register the declarative `six_degrees(...)` DuckDB table macro from `sql/six_degrees.sql`."""
    con.execute(SIX_DEGREES_SQL_PATH.read_text(encoding="utf-8"))


def _reconstruct_shortest_dag_paths(
    *,
    s_idx: int,
    t_idx: int,
    d_f: int,
    d_b: int,
    meet_nodes: set[int],
    fwd_parents: list[dict[int, list[tuple[int, int, int]]]],
    bwd_parents: list[dict[int, list[tuple[int, int, int]]]],
    node_deg: memoryview,
    max_paths: int,
    penalty_mode: str,
) -> dict[tuple[int, ...], tuple[int, float, tuple[int, ...], tuple[int, ...]]]:
    """Extract top `max_paths` shortest paths of exact length `L = d_f + d_b` via exact A* over the DAG."""
    total_hops = d_f + d_b
    # Build forward-directed layered DAG from layer 0 (s_idx) -> layer total_hops (t_idx).
    # Layer k stores adjacency: u -> list of (v, edge_idx, dir) moving from s_idx toward t_idx.
    dag_out: list[dict[int, list[tuple[int, int, int]]]] = [defaultdict(list) for _ in range(total_hops)]

    # Trace backward from meet_nodes to s_idx along fwd_parents.
    active = set(meet_nodes)
    for k in range(d_f, 0, -1):
        prev_active: set[int] = set()
        pmap = fwd_parents[k]
        out_k = dag_out[k - 1]
        for child in active:
            for parent, e_idx, direction in pmap[child]:
                out_k[parent].append((child, e_idx, direction))
                prev_active.add(parent)
        active = prev_active

    # Trace forward from meet_nodes to t_idx along bwd_parents.
    # Each bwd_parents[k][child] stores (parent_closer_to_t, e_idx, dir_from_s_to_t).
    active = set(meet_nodes)
    for k in range(d_b, 0, -1):
        next_active: set[int] = set()
        pmap = bwd_parents[k]
        out_layer = dag_out[d_f + (d_b - k)]
        for node in active:
            for parent, e_idx, direction in pmap[node]:
                out_layer[node].append((parent, e_idx, direction))
                next_active.add(parent)
        active = next_active

    # Compute exact minimum remaining intermediate-node weight from layer k node u to layer total_hops.
    min_rem: list[dict[int, float]] = [{} for _ in range(total_hops + 1)]
    min_rem[total_hops][t_idx] = 0.0
    for k in range(total_hops - 1, -1, -1):
        nxt_rem = min_rem[k + 1]
        cur_rem = min_rem[k]
        for u, edges in dag_out[k].items():
            best_child = min(nxt_rem[v] for v, _, _ in edges if v in nxt_rem)
            node_w = _node_hub_cost(node_deg[u], penalty_mode) if 0 < k < total_hops else 0.0
            cur_rem[u] = node_w + best_child

    if s_idx not in min_rem[0]:
        return {}

    # Exact A* search: f = g_so_far + min_rem[k][u] where g_so_far excludes current node u's weight.
    # Ordering by (f_est, nodes, ...) lets unweighted mode ("0") terminate early in exact node_indices order.
    heap: list[tuple[float, tuple[int, ...], tuple[int, ...], int, tuple[int, ...], float]] = [
        (min_rem[0][s_idx], (s_idx,), (), 0, (), 0.0)
    ]
    found: dict[tuple[int, ...], tuple[int, float, tuple[int, ...], tuple[int, ...]]] = {}
    cutoff_weight: float | None = None
    cutoff_nodes: tuple[int, ...] | None = None

    while heap:
        f_est, nodes, edges, depth, dirs, g_before = heapq.heappop(heap)
        if cutoff_weight is not None and f_est > cutoff_weight + 1e-9:
            break
        if penalty_mode == "0" and cutoff_nodes is not None and nodes > cutoff_nodes:
            break
        u = nodes[-1]
        if depth == total_hops:
            if u == t_idx:
                prev = found.get(nodes)
                if prev is None or edges < prev[2]:
                    found[nodes] = (total_hops, g_before, edges, dirs)
                if len(found) >= max_paths and cutoff_weight is None:
                    # Set cutoff at the max_paths-th distinct path's exact weight (keep ties!).
                    weights = sorted(v[1] for v in found.values())
                    cutoff_weight = weights[max_paths - 1]
                    if penalty_mode == "0":
                        cutoff_nodes = sorted(found)[max_paths - 1]
            continue

        node_w = _node_hub_cost(node_deg[u], penalty_mode) if depth > 0 else 0.0
        g_next = g_before + node_w
        nxt_rem = min_rem[depth + 1]
        for v, e_idx, direction in dag_out[depth].get(u, ()):
            if v in nodes or v not in nxt_rem:
                continue
            heapq.heappush(
                heap,
                (g_next + nxt_rem[v], (*nodes, v), (*edges, e_idx), depth + 1, (*dirs, direction), g_next),
            )
    return found


def _enumerate_longer_length_paths(
    *,
    index: CsrGraphIndex,
    s_idx: int,
    t_idx: int,
    target_len: int,
    flag_mask: int,
    hub_cap: int,
    block_conduits: bool,
    node_deg: memoryview,
    penalty_mode: str,
    found: dict[tuple[int, ...], tuple[int, float, tuple[int, ...], tuple[int, ...]]],
) -> None:
    """Enumerate all valid simple paths of exact length `target_len` using edge-balanced frontier pruning."""
    is_conduit = index.is_conduit_mv
    fwd_reach: list[set[int]] = [{s_idx}]
    bwd_reach: list[set[int]] = [{t_idx}]
    # Store reverse reach maps (child -> set of parents in previous layer) for O(|useful|) pruning.
    fwd_rev: list[dict[int, list[tuple[int, int, int]]]] = [{}]
    bwd_rev: list[dict[int, list[tuple[int, int, int]]]] = [{}]

    d_f = 0
    d_b = 0
    while d_f + d_b < target_len:
        f_exp = [
            u
            for u in fwd_reach[d_f]
            if u != t_idx and (d_f == 0 or (node_deg[u] <= hub_cap and (not block_conduits or is_conduit[u] == 0)))
        ]
        b_exp = [
            u
            for u in bwd_reach[d_b]
            if u != s_idx and (d_b == 0 or (node_deg[u] <= hub_cap and (not block_conduits or is_conduit[u] == 0)))
        ]
        if not f_exp or not b_exp:
            return
        # Edge-Balanced frontier choice using effective traversable degree (strict_deg or link_deg).
        f_work = sum(node_deg[u] for u in f_exp)
        b_work = sum(node_deg[u] for u in b_exp)
        if f_work <= b_work:
            nxt: set[int] = set()
            rev_map: dict[int, list[tuple[int, int, int]]] = defaultdict(list)
            for u in f_exp:
                for nb, e_idx, direction in index.iter_neighbors(u, flag_mask):
                    if nb == s_idx:
                        continue
                    nxt.add(nb)
                    rev_map[nb].append((u, e_idx, direction))
            if not nxt:
                return
            fwd_reach.append(nxt)
            fwd_rev.append(rev_map)
            d_f += 1
        else:
            nxt = set()
            rev_map = defaultdict(list)
            for u in b_exp:
                for nb, e_idx, direction in index.iter_neighbors(u, flag_mask):
                    if nb == t_idx:
                        continue
                    nxt.add(nb)
                    # Walking from t toward s reverses edge direction relative to s -> t.
                    rev_map[nb].append((u, e_idx, -direction))
            if not nxt:
                return
            bwd_reach.append(nxt)
            bwd_rev.append(rev_map)
            d_b += 1

    can_meet = {
        m
        for m in (fwd_reach[d_f] & bwd_reach[d_b])
        if d_f == 0 or d_b == 0 or (node_deg[m] <= hub_cap and (not block_conduits or is_conduit[m] == 0))
    }
    if not can_meet:
        return

    # Backward-prune fwd and bwd reach graphs to ONLY nodes/edges that reach `can_meet`.
    fwd_out: list[dict[int, list[tuple[int, int, int]]]] = [defaultdict(list) for _ in range(d_f)]
    active = set(can_meet)
    for k in range(d_f, 0, -1):
        prev_active: set[int] = set()
        rmap = fwd_rev[k]
        out_k = fwd_out[k - 1]
        for child in active:
            for parent, e_idx, direction in rmap.get(child, ()):
                out_k[parent].append((child, e_idx, direction))
                prev_active.add(parent)
        active = prev_active
    if s_idx not in active:
        return

    bwd_out: list[dict[int, list[tuple[int, int, int]]]] = [defaultdict(list) for _ in range(d_b)]
    active = set(can_meet)
    for k in range(d_b, 0, -1):
        prev_active = set()
        rmap = bwd_rev[k]
        out_k = bwd_out[k - 1]
        for child in active:
            for parent, e_idx, direction in rmap.get(child, ()):
                out_k[parent].append((child, e_idx, direction))
                prev_active.add(parent)
        active = prev_active
    if t_idx not in active:
        return

    # Enumerate simple walks inside the pruned subgraph only.
    f_walks: list[tuple[tuple[int, ...], tuple[int, ...], tuple[int, ...], float]] = [
        ((s_idx,), (), (), 0.0)
    ]
    for k in range(d_f):
        nxt_walks: list[tuple[tuple[int, ...], tuple[int, ...], tuple[int, ...], float]] = []
        out_k = fwd_out[k]
        for nodes, edges, dirs, cost in f_walks:
            u = nodes[-1]
            step_w = _node_hub_cost(node_deg[u], penalty_mode) if k > 0 else 0.0
            for v, e_idx, direction in out_k.get(u, ()):
                if v in nodes:
                    continue
                nxt_walks.append(((*nodes, v), (*edges, e_idx), (*dirs, direction), cost + step_w))
        f_walks = nxt_walks
        if not f_walks:
            return

    b_walks: list[tuple[tuple[int, ...], tuple[int, ...], tuple[int, ...], float]] = [
        ((t_idx,), (), (), 0.0)
    ]
    for k in range(d_b):
        nxt_walks = []
        out_k = bwd_out[k]
        for nodes, edges, dirs, cost in b_walks:
            u = nodes[-1]
            step_w = _node_hub_cost(node_deg[u], penalty_mode) if k > 0 else 0.0
            for v, e_idx, direction in out_k.get(u, ()):
                if v in nodes:
                    continue
                nxt_walks.append(((*nodes, v), (*edges, e_idx), (*dirs, direction), cost + step_w))
        b_walks = nxt_walks
        if not b_walks:
            return

    f_by_m: dict[int, list[tuple[tuple[int, ...], tuple[int, ...], tuple[int, ...], float]]] = defaultdict(list)
    for w in f_walks:
        f_by_m[w[0][-1]].append(w)

    b_by_m: dict[int, list[tuple[tuple[int, ...], tuple[int, ...], tuple[int, ...], float]]] = defaultdict(list)
    for w in b_walks:
        b_by_m[w[0][-1]].append(w)

    for m in can_meet:
        flist = f_by_m.get(m)
        blist = b_by_m.get(m)
        if not flist or not blist:
            continue
        meet_w = _node_hub_cost(node_deg[m], penalty_mode) if (d_f > 0 and d_b > 0) else 0.0
        for fn, fe, fd, fc in flist:
            f_prefix = set(fn[:-1])
            for bn, be, bd, bc in blist:
                if not f_prefix.isdisjoint(bn[:-1]):
                    continue
                full_nodes = fn + bn[-2::-1]
                full_edges = fe + be[::-1]
                full_dirs = fd + bd[::-1]
                weight = fc + bc + meet_w
                prev = found.get(full_nodes)
                if prev is None or full_edges < prev[2]:
                    found[full_nodes] = (target_len, weight, full_edges, full_dirs)


def _search_single_tier(
    *,
    index: CsrGraphIndex,
    s_idx: int,
    t_idx: int,
    tier: int,
    hub_cap: int,
    block_conduits: bool,
    max_hops: int,
    flag_mask: int,
    node_deg: memoryview,
    penalty_mode: str,
    max_paths: int,
) -> list[tuple[int, int, float, list[int], list[int], list[int]]]:
    """Run Edge-Balanced BiBFS for one tier (`hub_cap` + optional conduit exclusion)."""
    adj_deg = index.adj_deg_mv
    off_mv = index.off_mv
    v_mv = index.v_mv
    e_mv = index.edge_mv
    d_mv = index.dir_mv
    f_mv = index.flag_mv
    is_conduit = index.is_conduit_mv

    # Stage 1: Visited-pruned node-only Edge-Balanced BiBFS to find shortest distance L*.
    fwd_dist: dict[int, int] = {s_idx: 0}
    bwd_dist: dict[int, int] = {t_idx: 0}
    fwd_layers: list[set[int]] = [{s_idx}]
    bwd_layers: list[set[int]] = [{t_idx}]
    fwd_parents: list[dict[int, list[tuple[int, int, int]]]] = [{}]
    bwd_parents: list[dict[int, list[tuple[int, int, int]]]] = [{}]

    d_f = 0
    d_b = 0
    meet_nodes: set[int] = set()

    while d_f + d_b < max_hops:
        f_exp = [
            u
            for u in fwd_layers[d_f]
            if u != t_idx and (d_f == 0 or (node_deg[u] <= hub_cap and (not block_conduits or is_conduit[u] == 0)))
        ]
        b_exp = [
            u
            for u in bwd_layers[d_b]
            if u != s_idx and (d_b == 0 or (node_deg[u] <= hub_cap and (not block_conduits or is_conduit[u] == 0)))
        ]
        if not f_exp or not b_exp:
            return []
        # Edge-Balanced frontier choice (Cerf et al. 2410.22186v1): expand smaller cumulative
        # effective traversable degree (strict_deg or link_deg).
        f_work = sum(node_deg[u] for u in f_exp)
        b_work = sum(node_deg[u] for u in b_exp)

        if f_work <= b_work:
            next_depth = d_f + 1
            nxt_layer: set[int] = set()
            pmap: dict[int, list[tuple[int, int, int]]] = defaultdict(list)
            for u in f_exp:
                start = off_mv[u]
                end = start + adj_deg[u]
                last_v = -1
                for idx in range(start, end):
                    if f_mv[idx] & flag_mask:
                        nb = v_mv[idx]
                        if nb == last_v:
                            continue
                        last_v = nb
                        prev_d = fwd_dist.get(nb)
                        if prev_d is not None and prev_d < next_depth:
                            continue
                        if prev_d is None:
                            fwd_dist[nb] = next_depth
                            nxt_layer.add(nb)
                        pmap[nb].append((u, e_mv[idx], d_mv[idx]))
            if not nxt_layer:
                return []
            fwd_layers.append(nxt_layer)
            fwd_parents.append(pmap)
            d_f = next_depth
            b_front = bwd_layers[d_b]
            meets = {
                m
                for m in (nxt_layer & b_front)
                if d_f == 0 or d_b == 0 or (node_deg[m] <= hub_cap and (not block_conduits or is_conduit[m] == 0))
            }
            if meets:
                meet_nodes = meets
                break
        else:
            next_depth = d_b + 1
            nxt_layer = set()
            pmap = defaultdict(list)
            for u in b_exp:
                start = off_mv[u]
                end = start + adj_deg[u]
                last_v = -1
                for idx in range(start, end):
                    if f_mv[idx] & flag_mask:
                        nb = v_mv[idx]
                        if nb == last_v:
                            continue
                        last_v = nb
                        prev_d = bwd_dist.get(nb)
                        if prev_d is not None and prev_d < next_depth:
                            continue
                        if prev_d is None:
                            bwd_dist[nb] = next_depth
                            nxt_layer.add(nb)
                        # Direction relative to s -> t is opposite of walking from t -> s.
                        pmap[nb].append((u, e_mv[idx], -d_mv[idx]))
            if not nxt_layer:
                return []
            bwd_layers.append(nxt_layer)
            bwd_parents.append(pmap)
            d_b = next_depth
            f_front = fwd_layers[d_f]
            meets = {
                m
                for m in (f_front & nxt_layer)
                if d_f == 0 or d_b == 0 or (node_deg[m] <= hub_cap and (not block_conduits or is_conduit[m] == 0))
            }
            if meets:
                meet_nodes = meets
                break

    if not meet_nodes:
        return []

    shortest_hops = d_f + d_b
    found = _reconstruct_shortest_dag_paths(
        s_idx=s_idx,
        t_idx=t_idx,
        d_f=d_f,
        d_b=d_b,
        meet_nodes=meet_nodes,
        fwd_parents=fwd_parents,
        bwd_parents=bwd_parents,
        node_deg=node_deg,
        max_paths=max_paths,
        penalty_mode=penalty_mode,
    )

    # Stage 2: Only if fewer than max_paths shortest paths exist AND shorter than max_hops.
    if len(found) < max_paths and shortest_hops < max_hops:
        for target_len in range(shortest_hops + 1, max_hops + 1):
            _enumerate_longer_length_paths(
                index=index,
                s_idx=s_idx,
                t_idx=t_idx,
                target_len=target_len,
                flag_mask=flag_mask,
                hub_cap=hub_cap,
                block_conduits=block_conduits,
                node_deg=node_deg,
                penalty_mode=penalty_mode,
                found=found,
            )
            if len(found) >= max_paths:
                break

    ranked = sorted(
        found.items(),
        key=lambda item: (item[1][0], round(item[1][1], 12), item[0]),
    )[:max_paths]
    return [
        (tier, hops, weight, list(nodes), list(edges), list(dirs))
        for nodes, (hops, weight, edges, dirs) in ranked
    ]


def _path_conduit_telemetry(nodes: Sequence[int], hub_classes: Sequence[str]) -> tuple[int, list[str]]:
    """Return ``(conduit_hop_count, conduit_hub_classes)`` for intermediate nodes ``nodes[1:-1]``."""
    conduits = [hub_classes[n] for n in nodes[1:-1] if hub_classes[n] in CONDUIT_HUB_CLASSES]
    return len(conduits), conduits


def find_shortest_paths(
    con: duckdb.DuckDBPyConnection,
    src_entity_id: str,
    dst_entity_id: str,
    *,
    max_hops: int = 6,
    include_assumed_open: bool = False,
    tier1_hub_cap: int = 250,
    tier2_hub_cap: int = 5000,
    max_paths: int = 5,
    hub_penalty_mode: HubPenaltyMode = "log",
    index: CsrGraphIndex | None = None,
) -> list[dict[str, Any]]:
    """Two-Tier Edge-Balanced Hub-Capped BiBFS over `graph_nodes`/`graph_topology`.

    Guarantees exact parity with `sql/six_degrees.sql` (`strict_links` default `(flags & 64) <> 0`,
    opt-in `include_assumed_open` `(flags & 32) <> 0`, never traversing `conflict` or
    `cycle_quarantined` edges, allowing arrival/departure at hubs and conduits while blocking
    Tier-1 expansion through hubs `> tier1_hub_cap` or tagged conduits `hub_class != 'none'`,
    and supporting parameterized intermediate-node hub penalty `hub_penalty_mode`).
    """
    canonical_mode = normalize_hub_penalty_mode(hub_penalty_mode)
    if max_hops < 0 or max_paths <= 0:
        return []
    csr = index if index is not None else load_csr_index(con)
    if csr.entity_to_idx is not None:
        s_idx_opt = csr.entity_to_idx.get(src_entity_id)
        t_idx_opt = csr.entity_to_idx.get(dst_entity_id)
        if s_idx_opt is None or t_idx_opt is None:
            return []
        s_idx, t_idx = s_idx_opt, t_idx_opt
    else:
        rows = con.execute(
            "SELECT entity_id, node_idx FROM graph_nodes WHERE entity_id IN (?, ?)",
            [src_entity_id, dst_entity_id],
        ).fetchall()
        ep_map = {str(eid): int(nidx) for eid, nidx in rows}
        if src_entity_id not in ep_map or dst_entity_id not in ep_map:
            return []
        s_idx = ep_map[src_entity_id]
        t_idx = ep_map[dst_entity_id]

    if s_idx == t_idx:
        return [
            {
                "tier": 1,
                "hops": 0,
                "path_weight": 0.0,
                "node_indices": [s_idx],
                "edge_indices": [],
                "edge_dirs": [],
                "entity_ids": [src_entity_id],
                "conduit_hop_count": 0,
                "conduit_hub_classes": [],
            }
        ]
    if max_hops == 0:
        return []

    flag_mask = FLAG_IS_LINK if include_assumed_open else FLAG_IS_STRICT_LINK
    node_deg = csr.link_deg_mv if include_assumed_open else csr.strict_deg_mv

    results = _search_single_tier(
        index=csr,
        s_idx=s_idx,
        t_idx=t_idx,
        tier=1,
        hub_cap=tier1_hub_cap,
        block_conduits=True,
        max_hops=max_hops,
        flag_mask=flag_mask,
        node_deg=node_deg,
        penalty_mode=canonical_mode,
        max_paths=max_paths,
    )
    if not results:
        results = _search_single_tier(
            index=csr,
            s_idx=s_idx,
            t_idx=t_idx,
            tier=2,
            hub_cap=tier2_hub_cap,
            block_conduits=False,
            max_hops=max_hops,
            flag_mask=flag_mask,
            node_deg=node_deg,
            penalty_mode=canonical_mode,
            max_paths=max_paths,
        )
    if not results:
        return []

    hub_classes = csr.hub_classes
    if csr.idx_to_entity is not None:
        idx_to_entity = csr.idx_to_entity
        out: list[dict[str, Any]] = []
        for tier, hops, weight, nodes, edges, dirs in results:
            c_cnt, c_classes = _path_conduit_telemetry(nodes, hub_classes)
            out.append(
                {
                    "tier": tier,
                    "hops": hops,
                    "path_weight": weight,
                    "node_indices": nodes,
                    "edge_indices": edges,
                    "edge_dirs": dirs,
                    "entity_ids": [idx_to_entity[n] for n in nodes],
                    "conduit_hop_count": c_cnt,
                    "conduit_hub_classes": c_classes,
                }
            )
        return out

    unique_nodes = sorted({n for _, _, _, nodes, _, _ in results for n in nodes})
    id_rows = con.execute(
        "SELECT node_idx, entity_id FROM graph_nodes WHERE node_idx IN (SELECT unnest(?)::INT)",
        [unique_nodes],
    ).fetchall()
    node_to_entity = {int(nidx): str(eid) for nidx, eid in id_rows}

    out = []
    for tier, hops, weight, nodes, edges, dirs in results:
        c_cnt, c_classes = _path_conduit_telemetry(nodes, hub_classes)
        out.append(
            {
                "tier": tier,
                "hops": hops,
                "path_weight": weight,
                "node_indices": nodes,
                "edge_indices": edges,
                "edge_dirs": dirs,
                "entity_ids": [node_to_entity[n] for n in nodes],
                "conduit_hop_count": c_cnt,
                "conduit_hub_classes": c_classes,
            }
        )
    return out


def query_links(
    con: duckdb.DuckDBPyConnection,
    *,
    include_assumed_open: bool = True,
    kind: str | None = None,
) -> list[dict[str, object]]:
    """Query current, undisputed links with an explicit certainty tier and optional strict filter."""
    view = "links" if include_assumed_open else "strict_links"
    clauses: list[str] = []
    params: list[object] = []
    if kind is not None:
        clauses.append("kind = ?")
        params.append(kind)
    where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
    cursor = con.execute(f"SELECT * FROM {view}{where} ORDER BY edge_index", params)
    cols = [desc[0] for desc in cursor.description]
    return [dict(zip(cols, row, strict=True)) for row in cursor.fetchall()]


def build_graph(public_dir: Path, output: Path) -> None:
    """Build a fresh, standalone DuckDB sidecar without modifying the public release."""
    if output.resolve().is_relative_to(REPO_ROOT) or output.resolve().is_relative_to(public_dir.resolve()):
        raise ValueError("Write the graph outside the source repository and public export")
    if output.exists():
        raise FileExistsError(output)
    publication = _load_public_release(public_dir)
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as work:
        staged = Path(work) / "graph.duckdb"
        with duckdb.connect(str(staged), config={"threads": 2, "enable_external_access": False}) as con:
            _write_graph(con, publication)
        os.link(staged, output)  # Install only a complete database and never replace another build.


def _run_shortest_path_cli(args: argparse.Namespace) -> None:
    if args.csr_dir is not None:
        if args.active:
            nodes_path = args.csr_dir / "graph_nodes_active.parquet"
            topo_path = args.csr_dir / "graph_topology_active.parquet"
        else:
            nodes_path = args.csr_dir / "graph_nodes.parquet"
            topo_path = args.csr_dir / "graph_topology.parquet"
    elif args.nodes is not None and args.topology is not None:
        nodes_path = args.nodes
        topo_path = args.topology
    else:
        raise ValueError("Provide either --csr-dir or both --nodes and --topology")

    nodes_tbl = _open_non_symlink_parquet(nodes_path, label="CSR nodes Parquet")
    topo_tbl = _open_non_symlink_parquet(topo_path, label="CSR topology Parquet")
    validate_csr_directory(nodes_tbl, topo_tbl, require_v2_metadata=False)
    hub_penalty_mode = normalize_hub_penalty_mode(getattr(args, "hub_penalty_mode", "log"))

    with duckdb.connect(":memory:", config={"threads": 2, "enable_external_access": False}) as con:
        con.register("graph_nodes", nodes_tbl)
        con.register("graph_topology", topo_tbl)
        if args.use_sql:
            register_six_degrees_macro(con)
            rows = con.execute(
                """
                SELECT
                    tier, hops, path_weight, node_indices, edge_indices, edge_dirs,
                    conduit_hop_count, conduit_hub_classes
                FROM six_degrees(
                    ?, ?, max_hops := ?, include_assumed_open := ?,
                    tier1_hub_cap := ?, tier2_hub_cap := ?, max_paths := ?,
                    hub_penalty_mode := ?
                )
            """,
                [
                    args.src,
                    args.dst,
                    args.max_hops,
                    args.include_assumed_open,
                    args.tier1_hub_cap,
                    args.tier2_hub_cap,
                    args.max_paths,
                    hub_penalty_mode,
                ],
            ).fetchall()
            unique_nodes = sorted({int(n) for r in rows for n in r[3]})
            node_to_entity: dict[int, str] = {}
            if unique_nodes:
                id_rows = con.execute(
                    "SELECT node_idx, entity_id FROM graph_nodes WHERE node_idx IN (SELECT unnest(?)::INT)",
                    [unique_nodes],
                ).fetchall()
                node_to_entity = {int(nidx): str(eid) for nidx, eid in id_rows}
            paths = [
                {
                    "tier": int(r[0]),
                    "hops": int(r[1]),
                    "path_weight": float(r[2]),
                    "node_indices": [int(n) for n in r[3]],
                    "edge_indices": [int(e) for e in r[4]],
                    "edge_dirs": [int(d) for d in r[5]],
                    "entity_ids": [node_to_entity[int(n)] for n in r[3]],
                    "conduit_hop_count": int(r[6]),
                    "conduit_hub_classes": [str(c) for c in r[7]],
                }
                for r in rows
            ]
        else:
            paths = find_shortest_paths(
                con,
                args.src,
                args.dst,
                max_hops=args.max_hops,
                include_assumed_open=args.include_assumed_open,
                tier1_hub_cap=args.tier1_hub_cap,
                tier2_hub_cap=args.tier2_hub_cap,
                max_paths=args.max_paths,
                hub_penalty_mode=hub_penalty_mode,
            )
    print(json.dumps({"src": args.src, "dst": args.dst, "paths": paths}, indent=2))


def main(argv: Sequence[str] | None = None) -> None:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    subcommands = {"build-duckdb", "export-csr", "shortest-path"}

    if raw_argv and raw_argv[0] not in subcommands and raw_argv[0] not in ("-h", "--help"):
        legacy = argparse.ArgumentParser(description=__doc__)
        legacy.add_argument("--public-dir", required=True, type=Path)
        legacy.add_argument("--output", required=True, type=Path)
        args = legacy.parse_args(raw_argv)
        build_graph(args.public_dir, args.output)
        return

    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    p_build = sub.add_parser("build-duckdb", help="Build standalone DuckDB entity graph sidecar.")
    p_build.add_argument("--public-dir", required=True, type=Path)
    p_build.add_argument("--output", required=True, type=Path)

    p_export = sub.add_parser("export-csr", help="Export compact CSR graph_topology/graph_nodes Parquet.")
    p_export.add_argument("--public-dir", required=True, type=Path)
    p_export.add_argument("--output-dir", "--output", dest="output_dir", required=True, type=Path)
    p_export.add_argument(
        "--emit-active-csr",
        action="store_true",
        help="Also emit opt-in lean graph_topology_active.parquet and graph_nodes_active.parquet.",
    )
    p_export.add_argument(
        "--emit-recent-civic-csr",
        action="store_true",
        help="Also emit opt-in graph_topology_recent_36m_civic.parquet and graph_nodes_recent_36m_civic.parquet.",
    )
    p_export.add_argument(
        "--grant-bridge-mode",
        choices=GRANT_BRIDGE_MODES,
        default="civic_bridges",
        help="Grant bridge inclusion mode for recent_36m_civic CSR export.",
    )
    p_export.add_argument(
        "--recent-civic-months",
        type=int,
        default=DEFAULT_RECENT_CIVIC_MONTHS,
        help="Recency lookback window in months for recent_36m_civic CSR export.",
    )
    p_export.add_argument(
        "--drop-redundant-node-column",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Omit redundant 'node' column from full graph_nodes.parquet (default True; pass --no-drop-redundant-node-column for legacy schema).",
    )

    p_path = sub.add_parser("shortest-path", help="Find Six-Degrees shortest paths over CSR Parquet.")
    p_path.add_argument("--csr-dir", type=Path, default=None)
    p_path.add_argument("--active", action="store_true", help="Load graph_nodes_active/graph_topology_active from --csr-dir.")
    p_path.add_argument("--nodes", type=Path, default=None)
    p_path.add_argument("--topology", type=Path, default=None)
    p_path.add_argument("--src", required=True, type=str)
    p_path.add_argument("--dst", required=True, type=str)
    p_path.add_argument("--max-hops", type=int, default=6)
    p_path.add_argument("--include-assumed-open", action="store_true")
    p_path.add_argument("--tier1-hub-cap", type=int, default=250)
    p_path.add_argument("--tier2-hub-cap", type=int, default=5000)
    p_path.add_argument("--max-paths", type=int, default=5)
    p_path.add_argument("--hub-penalty-mode", type=str, default="log")
    p_path.add_argument("--use-sql", action="store_true")

    args = parser.parse_args(raw_argv)
    if args.command == "build-duckdb":
        build_graph(args.public_dir, args.output)
    elif args.command == "export-csr":
        result = export_csr_parquet(
            args.public_dir,
            args.output_dir,
            emit_active_csr=args.emit_active_csr,
            emit_recent_civic_csr=args.emit_recent_civic_csr,
            grant_bridge_mode=args.grant_bridge_mode,
            recent_civic_months=args.recent_civic_months,
            drop_redundant_node_column=args.drop_redundant_node_column,
        )
        print(json.dumps(result, indent=2))
    elif args.command == "shortest-path":
        _run_shortest_path_cli(args)


if __name__ == "__main__":
    main()
