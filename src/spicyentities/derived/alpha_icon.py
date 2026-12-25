"""Cycle-safe derived ultimate corporate controller solver (alpha-ICON, arXiv:2109.07181v2).

Strictly isolated from ``spicyentities.entity_graph._cycle_edges``:
- Reads read-only from ``projected_relationships.parquet`` filtering strictly to
  ``is_current = TRUE AND NOT conflict AND NOT cycle_quarantined`` (and ``audience = 'publishable'``,
  never re-ingesting ``assertion_basis = 'derived'`` rows).
- Separates **direct** equity-control predicates (derived from ``schema_contract.v1.json``'s
  ``scc_ownership_predicates()`` minus multi-hop indirect, top-level regulatory parent, academic,
  and umbrella-subfund predicates — covering ``cms_direct_owner_of``, ``sec_adv_direct_owner_of``,
  ``pudl_ex21_subsidiary_of``, ``gleif_direct_parent``, ``controlled_by_exempt_org``,
  ``bank_holding_subsidiary_of``, and ``telecom_holding_subsidiary_of``) from
  **transitive ultimate-parent** assertions (``gleif_ultimate_parent``, ``ultimate_parent``) so
  direct and transitive edges are never summed into ``row_sum = 2.0`` ties.
- Decomposes the directed direct-ownership graph into Tarjan SCCs in linear ``O(V + E)`` time,
  solves cyclic cross-shareholding SCCs via bounded Neumann series
  ``W^int = (I - W_SCC)^-1 W_ext`` (``eps < 1e-6``, max 100 iterations, dual delta + internal-mass
  certification, row-stochastic normalization with ``weights_normalized = TRUE`` when direct stakes
  exceed 100%), propagates integrated ownership bottom-up across the condensed DAG in reverse
  topological order, applies unambiguous transitive ultimate-parent fallback when direct chains
  lack a resolved majority or terminate at an intermediate entity, and selects
  ``ultimate_controller_entity_id`` at threshold ``alpha = 0.50`` (with ``blocking_minority_25``
  fallback at ``0.25``).
- Writes ONLY to dedicated ``derived_ultimate_controllers.parquet`` carrying CONSTANT
  ``assertion_basis = 'derived'``, full ``conduit_entity_ids`` holding-shell paths (never containing
  the subject itself), and non-empty ``supporting_relationship_keys[]`` lineage for every resolved
  controller.
"""

from __future__ import annotations

import json
import math
import re
from array import array
from collections import deque
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from spicyentities.schema_contract import (
    ownership_predicate_orientation as _contract_ownership_orientation,
    scc_ownership_predicates as _contract_scc_predicates,
)

ALPHA_ICON_METHOD_VERSION = "alpha-icon@v1"
CONSTANT_ASSERTION_BASIS = "derived"
CONTROL_STATUSES: frozenset[str] = frozenset(
    {
        "sole_majority",
        "blocking_minority_25",
        "cycle_solved_majority",
        "dispersed_or_cycle_unresolved",
    }
)

# Forbidden output filenames to enforce strict isolation from primary/projected relationship tables.
FORBIDDEN_OUTPUT_NAMES: frozenset[str] = frozenset(
    {
        "projected_relationships.parquet",
        "projected-relationships.parquet",
        "entity_relationships.parquet",
        "entity-relationships.parquet",
    }
)

# Weighted direct equity predicates whose stakes are parsed from role_detail.
WEIGHTED_DIRECT_PREDICATES: frozenset[str] = frozenset(
    {
        "cms_direct_owner_of",
        "sec_adv_direct_owner_of",
        "pudl_ex21_subsidiary_of",
    }
)

# Unweighted direct corporate equity-control predicates (weight = 1.0).
# Every SCC predicate in schema_contract.v1.json MUST belong to exactly one of the four
# explicit partition sets below (fail-closed against future schema_contract additions).
UNWEIGHTED_DIRECT_PREDICATES: frozenset[str] = frozenset(
    {
        "bank_holding_subsidiary_of",
        "controlled_by_exempt_org",
        "gleif_direct_parent",
        "telecom_holding_subsidiary_of",
    }
)

# Strictly separate DIRECT ownership predicates from TRANSITIVE ultimate-parent predicates (P0-2).
TRANSITIVE_ULTIMATE_PREDICATES: frozenset[str] = frozenset(
    {
        "gleif_ultimate_parent",
        "ultimate_parent",
    }
)

# SCC-quarantined predicates from schema_contract.v1.json that intentionally stay outside
# alpha-ICON's direct corporate equity matrix W_dir (preserving exact (I - W_dir)^-1 W_ext):
# - cms_indirect_owner_of / sec_adv_indirect_owner_of: multi-hop indirect disclosures (overlap
#   direct edges on 11,373 CMS + 7,264 SEC ADV children in seed-v72; mixing into W_dir would
#   double-count stakes across hops into row_sum > 1.0)
# - cms_ma_parent_of / epa_tri_parent_of: top-level regulatory parent-org / facility-parent
#   assertions rather than 1-hop direct equity transition stakes
# - ror_parent_of: academic/research institutional affiliation hierarchy (multi-parent consortia)
# - gleif_subfund_of: umbrella-fund compartment membership isolated from corporate consolidation
ALPHA_ICON_EXCLUDED_SCC_PREDICATES: frozenset[str] = frozenset(
    {
        "cms_indirect_owner_of",
        "sec_adv_indirect_owner_of",
        "cms_ma_parent_of",
        "epa_tri_parent_of",
        "ror_parent_of",
        "gleif_subfund_of",
    }
)


def _normalize_alpha_icon_orientation(contract_orientation: str) -> str:
    """Translate canonical schema_contract orientation to alpha-ICON's edge orientation vocabulary."""
    if contract_orientation == "child_to_parent":
        return "child_to_parent"
    if contract_orientation == "parent_to_child":
        return "owner_to_child"
    raise ValueError(
        f"Unsupported alpha-ICON ownership orientation from schema_contract: {contract_orientation!r}"
    )


def _build_alpha_icon_predicate_tables() -> tuple[
    frozenset[str],
    frozenset[str],
    Mapping[str, str],
]:
    """Derive DIRECT_PREDICATES, CONTROLLING_UNWEIGHTED_PREDICATES, and PREDICATE_ORIENTATION
    directly from canonical ``schema_contract.v1.json`` fail-closed."""
    scc_preds = _contract_scc_predicates()
    orientations = _contract_ownership_orientation()

    named_sets = (
        ("WEIGHTED_DIRECT_PREDICATES", WEIGHTED_DIRECT_PREDICATES),
        ("UNWEIGHTED_DIRECT_PREDICATES", UNWEIGHTED_DIRECT_PREDICATES),
        ("TRANSITIVE_ULTIMATE_PREDICATES", TRANSITIVE_ULTIMATE_PREDICATES),
        ("ALPHA_ICON_EXCLUDED_SCC_PREDICATES", ALPHA_ICON_EXCLUDED_SCC_PREDICATES),
    )
    for idx, (name_a, set_a) in enumerate(named_sets):
        for name_b, set_b in named_sets[idx + 1 :]:
            overlap = sorted(set_a & set_b)
            if overlap:
                raise RuntimeError(
                    f"alpha_icon predicate partition overlap between {name_a} and {name_b}: {overlap}"
                )

    partitioned = (
        WEIGHTED_DIRECT_PREDICATES
        | UNWEIGHTED_DIRECT_PREDICATES
        | TRANSITIVE_ULTIMATE_PREDICATES
        | ALPHA_ICON_EXCLUDED_SCC_PREDICATES
    )
    unclassified = sorted(scc_preds - partitioned)
    if unclassified:
        raise RuntimeError(
            "alpha_icon schema_contract drift: unclassified SCC predicate(s) must be assigned to "
            "WEIGHTED_DIRECT_PREDICATES, UNWEIGHTED_DIRECT_PREDICATES, "
            f"TRANSITIVE_ULTIMATE_PREDICATES, or ALPHA_ICON_EXCLUDED_SCC_PREDICATES: {unclassified}"
        )
    unknown = sorted(partitioned - scc_preds)
    if unknown:
        raise RuntimeError(
            f"alpha_icon predicate(s) missing from schema_contract SCC set: {unknown}"
        )

    direct = WEIGHTED_DIRECT_PREDICATES | UNWEIGHTED_DIRECT_PREDICATES
    controlling_unweighted = UNWEIGHTED_DIRECT_PREDICATES | TRANSITIVE_ULTIMATE_PREDICATES
    admitted = direct | TRANSITIVE_ULTIMATE_PREDICATES

    missing_orient = sorted(admitted - set(orientations))
    if missing_orient:
        raise RuntimeError(
            f"alpha_icon admitted predicate(s) missing orientation in schema_contract: {missing_orient}"
        )

    orientation_map = MappingProxyType(
        {
            pred: _normalize_alpha_icon_orientation(orientations[pred])
            for pred in sorted(admitted)
        }
    )
    return direct, controlling_unweighted, orientation_map


# Derived from canonical schema_contract.v1.json (never hardcoded):
# - 'child_to_parent': subject_entity_id is owned/child, object_entity_id is owner/parent
# - 'owner_to_child':  subject_entity_id is owner/parent, object_entity_id is owned/child
(
    DIRECT_PREDICATES,
    CONTROLLING_UNWEIGHTED_PREDICATES,
    PREDICATE_ORIENTATION,
) = _build_alpha_icon_predicate_tables()

SEC_ADV_OWNERSHIP_CODE_WEIGHTS: Mapping[str, float] = {
    "E": 0.75,
    "D": 0.50,
    "C": 0.25,
    "B": 0.10,
    "A": 0.05,
    "NA": 0.025,
}

DERIVED_ULTIMATE_CONTROLLERS_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("subject_entity_id", pa.string(), nullable=False),
        pa.field("ultimate_controller_entity_id", pa.string(), nullable=True),
        pa.field("assertion_basis", pa.string(), nullable=False),
        pa.field("method_version", pa.string(), nullable=False),
        pa.field("alpha_threshold", pa.float64(), nullable=False),
        pa.field("integrated_ownership_share", pa.float64(), nullable=False),
        pa.field("control_status", pa.string(), nullable=False),
        pa.field("hop_count", pa.int32(), nullable=False),
        pa.field("crossed_cycle_scc", pa.bool_(), nullable=False),
        pa.field("weights_normalized", pa.bool_(), nullable=False),
        pa.field("conduit_entity_ids", pa.list_(pa.string()), nullable=False),
        pa.field("supporting_relationship_keys", pa.list_(pa.string()), nullable=False),
        pa.field("as_of", pa.date32(), nullable=False),
        pa.field("audience", pa.string(), nullable=False),
    ]
)

# P1-7: explicit keyed CMS percentage regex + general inequality threshold stripper + strict <= 100% bound.
_EXPLICIT_PCT_RE = re.compile(
    r"(?:percentage_ownership|pct|percent|ownership)\s*[:=]\s*([0-9]+(?:\.[0-9]+)?)",
    re.IGNORECASE,
)
_CMS_THRESHOLD_TEXT_RE = re.compile(
    r"(?:(?:less|more|greater)\s+than|at\s+least|under|over)\s+[0-9]+(?:\.[0-9]+)?\s*%"
    r"|\b[0-9]+(?:\.[0-9]+)?\s*%\s+or\s+(?:greater|more|less)\b",
    re.IGNORECASE,
)
_BARE_PCT_RE = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s*%")
_FRAC_RE = re.compile(r"fraction_owned\s*[:=]\s*([0-9]+(?:\.[0-9]+)?)", re.IGNORECASE)

# P1-5: SEC ADV Schedule A/B code regex MUST match keyed ownership_code/code or full-string bare code ONLY!
_ADV_KEYED_CODE_RE = re.compile(
    r'(?:ownership_code|code)\s*[:=]\s*"?(NA|[A-E])"?\b',
    re.IGNORECASE,
)
_ADV_BARE_FULL_RE = re.compile(r"^(NA|[A-E])$", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class AlphaIconConfig:
    """Configuration parameters for exact alpha-ICON integrated control derivation."""

    alpha_threshold: float = 0.50
    blocking_minority_threshold: float = 0.25
    convergence_eps: float = 1e-6
    max_neumann_iters: int = 100
    min_share_prune: float = 1e-9
    output_batch_size: int = 65_536

    def __post_init__(self) -> None:
        if not (0.0 < self.blocking_minority_threshold < self.alpha_threshold <= 1.0):
            raise ValueError(
                "Expected 0 < blocking_minority_threshold < alpha_threshold <= 1.0"
            )
        if not (0.0 < self.convergence_eps < 0.1) or self.max_neumann_iters < 1:
            raise ValueError("Invalid Neumann convergence parameters")


def _try_parse_json_detail(role_detail: str | None) -> Mapping[str, Any] | None:
    if not role_detail:
        return None
    s = role_detail.strip()
    if not s.startswith("{"):
        return None
    try:
        parsed = json.loads(s)
        return parsed if isinstance(parsed, Mapping) else None
    except ValueError:
        return None


def _validated_pct_to_weight(raw_val: object) -> float | None:
    try:
        val = float(raw_val)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    if not math.isfinite(val) or val <= 0.0 or val > 100.0:
        return None
    return val / 100.0


def extract_ownership_weight(
    relationship_type: str,
    role_detail: str | None,
) -> tuple[str, float] | None:
    """Return ``(orientation, weight_in_0_1)`` for an admitted ownership predicate, or None."""
    orientation = PREDICATE_ORIENTATION.get(relationship_type)
    if orientation is None:
        return None

    if relationship_type in CONTROLLING_UNWEIGHTED_PREDICATES:
        return orientation, 1.0

    parsed = _try_parse_json_detail(role_detail)
    if relationship_type == "pudl_ex21_subsidiary_of":
        if parsed is not None and parsed.get("fraction_owned") is not None:
            try:
                val = float(parsed["fraction_owned"])
                if math.isfinite(val) and 0.0 < val <= 1.0:
                    return orientation, val
                if math.isfinite(val) and 1.0 < val <= 100.0:
                    return orientation, val / 100.0
            except (TypeError, ValueError):
                pass
        if role_detail:
            m = _FRAC_RE.search(role_detail)
            if m:
                val = float(m.group(1))
                if 0.0 < val <= 1.0:
                    return orientation, val
                if 1.0 < val <= 100.0:
                    return orientation, val / 100.0
        # Default 1.0 for 10-K Exhibit 21 "significant subsidiary" unless stated < 1.0.
        return orientation, 1.0

    if relationship_type == "cms_direct_owner_of":
        if parsed is not None:
            for key in ("percentage_ownership", "pct", "percent"):
                if parsed.get(key) is not None:
                    w = _validated_pct_to_weight(parsed[key])
                    if w is not None:
                        return orientation, w
                    return None
        if role_detail:
            m = _EXPLICIT_PCT_RE.search(role_detail)
            if m:
                w = _validated_pct_to_weight(m.group(1))
                return (orientation, w) if w is not None else None
            cleaned = _CMS_THRESHOLD_TEXT_RE.sub("", role_detail)
            m2 = _BARE_PCT_RE.search(cleaned)
            if m2:
                w = _validated_pct_to_weight(m2.group(1))
                return (orientation, w) if w is not None else None
        return None

    if relationship_type == "sec_adv_direct_owner_of":
        if parsed is not None:
            raw_code = parsed.get("ownership_code")
            if raw_code is None:
                raw_code = parsed.get("code")
            if raw_code is not None:
                code = str(raw_code).strip().upper()
                if code in SEC_ADV_OWNERSHIP_CODE_WEIGHTS:
                    return orientation, SEC_ADV_OWNERSHIP_CODE_WEIGHTS[code]
                return None
        if role_detail:
            m = _ADV_KEYED_CODE_RE.search(role_detail)
            if m:
                code = m.group(1).upper()
                if code in SEC_ADV_OWNERSHIP_CODE_WEIGHTS:
                    return orientation, SEC_ADV_OWNERSHIP_CODE_WEIGHTS[code]
            m_bare = _ADV_BARE_FULL_RE.fullmatch(role_detail.strip())
            if m_bare:
                code = m_bare.group(1).upper()
                if code in SEC_ADV_OWNERSHIP_CODE_WEIGHTS:
                    return orientation, SEC_ADV_OWNERSHIP_CODE_WEIGHTS[code]
        return None

    return None


def _iterative_tarjan_sccs_int(
    num_nodes: int,
    row_offsets: array,
    col_targets: array,
) -> list[list[int]]:
    """Iterative Tarjan SCC over CSR integer graph; emits SCCs in reverse topological order (owners first!)."""
    index_arr = array("i", [-1]) * num_nodes
    lowlink = array("i", [0]) * num_nodes
    on_stack = bytearray(num_nodes)
    tarjan_stack: list[int] = []
    sccs: list[list[int]] = []
    next_index = 0

    call_nodes: list[int] = []
    call_cursors: list[int] = []

    for start in range(num_nodes):
        if index_arr[start] != -1:
            continue
        index_arr[start] = lowlink[start] = next_index
        next_index += 1
        tarjan_stack.append(start)
        on_stack[start] = 1
        call_nodes.append(start)
        call_cursors.append(row_offsets[start])

        while call_nodes:
            v = call_nodes[-1]
            cursor = call_cursors[-1]
            end = row_offsets[v + 1]
            if cursor < end:
                call_cursors[-1] = cursor + 1
                w = col_targets[cursor]
                if index_arr[w] == -1:
                    index_arr[w] = lowlink[w] = next_index
                    next_index += 1
                    tarjan_stack.append(w)
                    on_stack[w] = 1
                    call_nodes.append(w)
                    call_cursors.append(row_offsets[w])
                elif on_stack[w]:
                    iw = index_arr[w]
                    lowlink[v] = min(lowlink[v], iw)
            else:
                call_nodes.pop()
                call_cursors.pop()
                if call_nodes:
                    parent = call_nodes[-1]
                    lowlink[parent] = min(lowlink[parent], lowlink[v])
                if lowlink[v] == index_arr[v]:
                    comp: list[int] = []
                    while True:
                        w = tarjan_stack.pop()
                        on_stack[w] = 0
                        comp.append(w)
                        if w == v:
                            break
                    sccs.append(comp)
    return sccs


def _load_ownership_edges(
    source: Path | pa.Table,
    *,
    as_of_override: date | None = None,
) -> tuple[
    list[str],
    dict[int, list[tuple[int, float, str]]],
    dict[int, list[tuple[int, str]]],
    date,
    int,
]:
    """Read eligible current, undisputed, publishable edges separated into direct vs transitive ultimate."""
    if isinstance(source, pa.Table):
        batches = source.to_batches(max_chunksize=65_536)
        schema_names = set(source.column_names)
    else:
        src_path = Path(source)
        if not src_path.is_file():
            raise FileNotFoundError(
                f"Missing projected_relationships input: {src_path}"
            )
        pf = pq.ParquetFile(src_path)
        schema_names = set(pf.schema_arrow.names)
        batches = pf.iter_batches(batch_size=65_536)

    required = {
        "relationship_key",
        "relationship_type",
        "subject_entity_id",
        "object_entity_id",
        "is_current",
        "conflict",
        "audience",
    }
    missing = sorted(required - schema_names)
    if missing:
        raise ValueError(
            f"projected_relationships input missing required column(s): {missing}"
        )

    has_role_detail = "role_detail" in schema_names
    has_cycle_q = "cycle_quarantined" in schema_names
    has_assertion_basis = "assertion_basis" in schema_names
    has_as_of = "as_of" in schema_names

    node_to_idx: dict[str, int] = {}
    idx_to_node: list[str] = []

    direct_pair_weights: dict[tuple[int, int], float] = {}
    direct_pair_keys: dict[tuple[int, int], list[str]] = {}
    trans_pair_keys: dict[tuple[int, int], list[str]] = {}

    observed_as_of: date | None = as_of_override
    admitted_edge_rows = 0

    for batch in batches:
        cols = batch.to_pydict()
        n = batch.num_rows
        rel_types = cols["relationship_type"]
        rel_keys = cols["relationship_key"]
        subjs = cols["subject_entity_id"]
        objs = cols["object_entity_id"]
        currents = cols["is_current"]
        conflicts = cols["conflict"]
        audiences = cols["audience"]
        role_details = cols["role_detail"] if has_role_detail else None
        cycle_qs = cols["cycle_quarantined"] if has_cycle_q else None
        bases = cols["assertion_basis"] if has_assertion_basis else None
        as_ofs = cols["as_of"] if has_as_of else None

        for i in range(n):
            if observed_as_of is None and as_ofs is not None and as_ofs[i] is not None:
                observed_as_of = as_ofs[i]
            if not currents[i] or conflicts[i]:
                continue
            if cycle_qs is not None and cycle_qs[i]:
                continue
            if audiences[i] != "publishable":
                continue
            if bases is not None and bases[i] == CONSTANT_ASSERTION_BASIS:
                continue

            rtype = rel_types[i]
            weighted = extract_ownership_weight(
                rtype, role_details[i] if role_details is not None else None
            )
            if weighted is None:
                continue
            orientation, weight = weighted
            if weight <= 0.0:
                continue

            s_id = subjs[i]
            o_id = objs[i]
            if not s_id or not o_id or s_id == o_id:
                continue
            owned_id, owner_id = (
                (s_id, o_id) if orientation == "child_to_parent" else (o_id, s_id)
            )

            u = node_to_idx.get(owned_id)
            if u is None:
                u = len(idx_to_node)
                node_to_idx[owned_id] = u
                idx_to_node.append(owned_id)
            v = node_to_idx.get(owner_id)
            if v is None:
                v = len(idx_to_node)
                node_to_idx[owner_id] = v
                idx_to_node.append(owner_id)

            admitted_edge_rows += 1
            pair = (u, v)
            rk = str(rel_keys[i])
            if rtype in TRANSITIVE_ULTIMATE_PREDICATES:
                tlist = trans_pair_keys.get(pair)
                if tlist is None:
                    trans_pair_keys[pair] = [rk]
                elif rk not in tlist:
                    tlist.append(rk)
            else:
                prev_w = direct_pair_weights.get(pair)
                if prev_w is None or weight > prev_w:
                    direct_pair_weights[pair] = weight
                klist = direct_pair_keys.get(pair)
                if klist is None:
                    direct_pair_keys[pair] = [rk]
                elif rk not in klist:
                    klist.append(rk)

    direct_adj: dict[int, list[tuple[int, float, str]]] = {}
    for (u, v), w in direct_pair_weights.items():
        keys = direct_pair_keys[(u, v)]
        key_blob = keys[0] if len(keys) == 1 else "\x1f".join(sorted(keys))
        direct_adj.setdefault(u, []).append((v, w, key_blob))

    transitive_ult: dict[int, list[tuple[int, str]]] = {}
    for (u, v), keys in trans_pair_keys.items():
        key_blob = keys[0] if len(keys) == 1 else "\x1f".join(sorted(keys))
        transitive_ult.setdefault(u, []).append((v, key_blob))

    resolved_as_of = observed_as_of or datetime.now(tz=UTC).date()
    return idx_to_node, direct_adj, transitive_ult, resolved_as_of, admitted_edge_rows


def _build_csr_from_edges(
    num_nodes: int,
    edges_iter: Iterable[tuple[int, int, float, str]],
) -> tuple[array, array, array, list[str], bytearray]:
    """Build compact CSR arrays with row-stochastic normalization (flagging weights_normalized)."""
    out_edges: list[list[tuple[int, float, str]]] = [[] for _ in range(num_nodes)]
    for u, v, w, rk in edges_iter:
        if u != v and w > 0.0:
            out_edges[u].append((v, w, rk))

    row_offsets = array("i", [0]) * (num_nodes + 1)
    total_edges = 0
    for u in range(num_nodes):
        total_edges += len(out_edges[u])
        row_offsets[u + 1] = total_edges

    col_targets = array("i", [0]) * total_edges
    col_weights = array("d", [0.0]) * total_edges
    edge_keys: list[str] = [""] * total_edges
    direct_normalized = bytearray(num_nodes)

    pos = 0
    for u in range(num_nodes):
        lst = out_edges[u]
        if not lst:
            continue
        row_sum = 0.0
        for _, w, _ in lst:
            row_sum += w
        scale = 1.0
        if row_sum > 1.0 + 1e-12:
            scale = 1.0 / row_sum
            direct_normalized[u] = 1
        for v, w, rk in lst:
            col_targets[pos] = v
            col_weights[pos] = w * scale
            edge_keys[pos] = rk
            pos += 1
        out_edges[u] = []

    return row_offsets, col_targets, col_weights, edge_keys, direct_normalized


def _unpack_keys(blob: str) -> list[str]:
    return blob.split("\x1f") if "\x1f" in blob else [blob]


def _solve_from_csr(
    idx_to_node: Sequence[str],
    row_offsets: array,
    col_targets: array,
    col_weights: array,
    edge_keys: Sequence[str],
    direct_normalized: bytearray,
    *,
    as_of: date,
    config: AlphaIconConfig,
    transitive_ult: Mapping[int, Sequence[tuple[int, str]]] | None = None,
    output_path: Path | None = None,
    return_table: bool = True,
) -> tuple[pa.Table | None, dict[str, Any]]:
    """Core linear-time Tarjan SCC + Neumann series + DAG propagation solver over direct CSR + transitive fallback."""
    num_nodes = len(idx_to_node)
    sccs = _iterative_tarjan_sccs_int(num_nodes, row_offsets, col_targets)

    single_root = array("i", [-1]) * num_nodes
    single_hop = array("i", [0]) * num_nodes
    crossed_cycle = bytearray(num_nodes)
    prop_normalized = bytearray(direct_normalized)
    unresolved_cycle = bytearray(num_nodes)
    sparse_dist: dict[int, dict[int, float]] = {}

    cyclic_scc_count = 0
    cyclic_node_count = 0
    max_neumann_iters_used = 0

    eps = config.convergence_eps
    max_iters = config.max_neumann_iters
    prune = config.min_share_prune

    for comp in sccs:
        csize = len(comp)
        if csize == 1:
            u = comp[0]
            start = row_offsets[u]
            end = row_offsets[u + 1]
            deg = end - start
            if deg == 0:
                single_root[u] = u
                single_hop[u] = 0
                continue

            if deg == 1:
                v = col_targets[start]
                w = col_weights[start]
                if prop_normalized[v]:
                    prop_normalized[u] = 1
                if crossed_cycle[v]:
                    crossed_cycle[u] = 1
                if unresolved_cycle[v]:
                    unresolved_cycle[u] = 1
                vr = single_root[v]
                if vr >= 0 and abs(w - 1.0) <= 1e-12:
                    single_root[u] = vr
                    single_hop[u] = single_hop[v] + 1
                    continue

            acc: dict[int, float] = {}
            for pos in range(start, end):
                v = col_targets[pos]
                w = col_weights[pos]
                if prop_normalized[v]:
                    prop_normalized[u] = 1
                if crossed_cycle[v]:
                    crossed_cycle[u] = 1
                vr = single_root[v]
                if vr >= 0:
                    acc[vr] = acc.get(vr, 0.0) + w
                else:
                    vdist = sparse_dist.get(v)
                    if vdist:
                        for root_idx, share in vdist.items():
                            contrib = w * share
                            if contrib >= prune:
                                acc[root_idx] = acc.get(root_idx, 0.0) + contrib
            w_sum = 0.0
            for pos in range(start, end):
                w_sum += col_weights[pos]
            residual = 1.0 - w_sum
            if residual > 1e-9:
                acc[u] = acc.get(u, 0.0) + residual
            sparse_dist[u] = acc
            continue

        # Non-trivial cyclic SCC (|comp| >= 2): Exact bounded Neumann series
        cyclic_scc_count += 1
        cyclic_node_count += csize
        comp_pos = {node: idx for idx, node in enumerate(comp)}
        internal_adj: list[list[tuple[int, float]]] = [[] for _ in range(csize)]
        w_ext: list[dict[int, float]] = [{} for _ in range(csize)]
        scc_has_norm = False

        for local_i, u in enumerate(comp):
            crossed_cycle[u] = 1
            if direct_normalized[u]:
                scc_has_norm = True
            start = row_offsets[u]
            end = row_offsets[u + 1]
            for pos in range(start, end):
                v = col_targets[pos]
                w = col_weights[pos]
                local_j = comp_pos.get(v)
                if local_j is not None:
                    internal_adj[local_i].append((local_j, w))
                else:
                    if prop_normalized[v]:
                        scc_has_norm = True
                    vr = single_root[v]
                    if vr >= 0:
                        w_ext[local_i][vr] = w_ext[local_i].get(vr, 0.0) + w
                    else:
                        vdist = sparse_dist.get(v)
                        if vdist:
                            for root_idx, share in vdist.items():
                                contrib = w * share
                                if contrib >= prune:
                                    w_ext[local_i][root_idx] = (
                                        w_ext[local_i].get(root_idx, 0.0) + contrib
                                    )

        if scc_has_norm:
            for u in comp:
                prop_normalized[u] = 1

        if not any(bool(d) for d in w_ext):
            for u in comp:
                unresolved_cycle[u] = 1
                sparse_dist[u] = {}
            continue

        x_mat: list[dict[int, float]] = [dict(d) for d in w_ext]
        delta: list[dict[int, float]] = [dict(d) for d in w_ext]
        internal_mass: list[float] = [1.0] * csize
        converged = False
        iters_done = 0

        for it in range(1, max_iters + 1):
            iters_done = it
            next_delta: list[dict[int, float]] = [{} for _ in range(csize)]
            next_mass: list[float] = [0.0] * csize
            max_row_delta = 0.0
            max_mass = 0.0
            for local_i in range(csize):
                edges_i = internal_adj[local_i]
                if not edges_i:
                    continue
                row_d = next_delta[local_i]
                mass_i = 0.0
                for local_j, w_ij in edges_i:
                    mass_i += w_ij * internal_mass[local_j]
                    dj = delta[local_j]
                    if not dj:
                        continue
                    for root_idx, val in dj.items():
                        contrib = w_ij * val
                        if contrib >= prune:
                            row_d[root_idx] = row_d.get(root_idx, 0.0) + contrib
                next_mass[local_i] = mass_i
                max_mass = max(max_mass, mass_i)
                row_norm = sum(row_d.values())
                max_row_delta = max(max_row_delta, row_norm)
                if row_d:
                    xi = x_mat[local_i]
                    for root_idx, val in row_d.items():
                        xi[root_idx] = xi.get(root_idx, 0.0) + val
            delta = next_delta
            internal_mass = next_mass
            if max_row_delta < eps and max_mass < eps:
                converged = True
                break

        max_neumann_iters_used = max(max_neumann_iters_used, iters_done)

        for local_i, u in enumerate(comp):
            if not converged:
                unresolved_cycle[u] = 1
                sparse_dist[u] = {}
            else:
                sparse_dist[u] = {
                    r: min(1.0, v) for r, v in x_mat[local_i].items() if v >= prune
                }

    has_multi_keys = any("\x1f" in k for k in edge_keys)
    trans_map = transitive_ult or {}

    def _direct_majority_controller(node_idx: int) -> int | None:
        """Return node_idx's resolved direct majority controller if any, else None."""
        if (
            row_offsets[node_idx] == row_offsets[node_idx + 1]
            or unresolved_cycle[node_idx]
        ):
            return None
        sr = single_root[node_idx]
        if sr >= 0 and sr != node_idx:
            return sr
        dist = sparse_dist.get(node_idx) or {}
        best_o: int | None = None
        best_s = 0.0
        second_s = 0.0
        for oi, sh in dist.items():
            if oi == node_idx:
                continue
            if sh > best_s:
                second_s = best_s
                best_s = sh
                best_o = oi
            elif sh > second_s:
                second_s = sh
        if (
            best_o is not None
            and best_s >= config.alpha_threshold - 1e-12
            and abs(best_s - second_s) > 1e-9
        ):
            return best_o
        return None

    def _trace_lineage(
        subject_idx: int, controller_idx: int
    ) -> tuple[int, list[str], list[str]]:
        """Trace dominant contributing paths from subject_idx -> controller_idx (excluding subject from conduits!)."""
        if single_root[subject_idx] == controller_idx and single_root[subject_idx] >= 0:
            pos = row_offsets[subject_idx]
            nxt = col_targets[pos]
            rk0 = edge_keys[pos]
            if nxt == controller_idx and not has_multi_keys:
                return 1, [], [rk0]
            conduits: list[str] = []
            keys: list[str] = (
                rk0.split("\x1f") if (has_multi_keys and "\x1f" in rk0) else [rk0]
            )
            hops = 1
            cur = nxt
            while cur != controller_idx:
                if cur != subject_idx:
                    conduits.append(idx_to_node[cur])
                pos = row_offsets[cur]
                nxt = col_targets[pos]
                rk_blob = edge_keys[pos]
                if has_multi_keys and "\x1f" in rk_blob:
                    keys.extend(rk_blob.split("\x1f"))
                else:
                    keys.append(rk_blob)
                hops += 1
                cur = nxt
            return hops, conduits, keys

        visited: set[int] = {subject_idx}
        queue: deque[tuple[int, int]] = deque([(subject_idx, 0)])
        conduit_set: set[str] = set()
        key_set: set[str] = set()
        min_hops: int | None = None

        while queue:
            cur, depth = queue.popleft()
            start = row_offsets[cur]
            end = row_offsets[cur + 1]
            for pos in range(start, end):
                nxt = col_targets[pos]
                reaches = False
                if nxt == controller_idx:
                    reaches = True
                    if min_hops is None:
                        min_hops = depth + 1
                else:
                    nr = single_root[nxt]
                    if nr == controller_idx:
                        reaches = True
                    elif nr == -1:
                        nd = sparse_dist.get(nxt)
                        if nd is not None and nd.get(controller_idx, 0.0) >= prune:
                            reaches = True
                if not reaches:
                    continue
                rk_blob = edge_keys[pos]
                if has_multi_keys and "\x1f" in rk_blob:
                    key_set.update(rk_blob.split("\x1f"))
                else:
                    key_set.add(rk_blob)
                # P1-6: NEVER insert subject_entity_id into its own conduit_entity_ids!
                if nxt != controller_idx and nxt != subject_idx:
                    conduit_set.add(idx_to_node[nxt])
                if nxt != controller_idx and nxt not in visited:
                    visited.add(nxt)
                    queue.append((nxt, depth + 1))

        return (
            (min_hops if min_hops is not None else 1),
            sorted(conduit_set),
            sorted(key_set),
        )

    def _resolve_transitive_ultimate(
        subject_idx: int,
        trans_edges: Sequence[tuple[int, str]],
    ) -> tuple[int | None, int, list[str], list[str], bool, bool]:
        """Resolve transitive ultimate-parent assertions without conflicting with direct edges (P0-2).

        Returns ``(resolved_ctrl_idx_or_none, hops, conduits, supporting_keys, crossed_cyc, weights_norm)``.
        """
        resolved_targets: dict[int, list[tuple[int, str]]] = {}
        all_keys: set[str] = set()
        for target_idx, rk_blob in trans_edges:
            all_keys.update(_unpack_keys(rk_blob))
            if target_idx == subject_idx:
                continue
            upstream = _direct_majority_controller(target_idx)
            final_ctrl = (
                upstream
                if (upstream is not None and upstream != subject_idx)
                else target_idx
            )
            resolved_targets.setdefault(final_ctrl, []).append((target_idx, rk_blob))

        if len(resolved_targets) != 1:
            return None, 0, [], sorted(all_keys), False, False

        final_ctrl, entries = next(iter(resolved_targets.items()))
        conduits: set[str] = set()
        keys: set[str] = set()
        min_hops: int | None = None
        any_cyc = False
        any_norm = False

        for target_idx, rk_blob in entries:
            keys.update(_unpack_keys(rk_blob))
            if target_idx == final_ctrl:
                min_hops = 1 if min_hops is None else min(min_hops, 1)
            else:
                if target_idx != subject_idx:
                    conduits.add(idx_to_node[target_idx])
                up_hops, up_conduits, up_keys = _trace_lineage(target_idx, final_ctrl)
                for c in up_conduits:
                    if c != idx_to_node[subject_idx]:
                        conduits.add(c)
                keys.update(up_keys)
                total_h = 1 + up_hops
                min_hops = total_h if min_hops is None else min(min_hops, total_h)
                if crossed_cycle[target_idx]:
                    any_cyc = True
                if prop_normalized[target_idx]:
                    any_norm = True

        return (
            final_ctrl,
            (min_hops or 1),
            sorted(conduits),
            sorted(keys),
            any_cyc,
            any_norm,
        )

    writer: pq.ParquetWriter | None = None
    out_tables: list[pa.Table] = []
    if output_path is not None:
        out_path = Path(output_path)
        if out_path.name.lower() in FORBIDDEN_OUTPUT_NAMES:
            raise ValueError(
                f"Refused to write derived alpha-ICON output to forbidden primary/projected table {out_path.name!r}"
            )
        out_path.parent.mkdir(parents=True, exist_ok=True)
        writer = pq.ParquetWriter(
            out_path, DERIVED_ULTIMATE_CONTROLLERS_SCHEMA, compression="zstd"
        )

    status_counts = {
        "sole_majority": 0,
        "blocking_minority_25": 0,
        "cycle_solved_majority": 0,
        "dispersed_or_cycle_unresolved": 0,
    }
    emitted_subjects = 0

    buf_subject: list[str] = []
    buf_ctrl: list[str | None] = []
    buf_share: list[float] = []
    buf_status: list[str] = []
    buf_hops: list[int] = []
    buf_cycle: list[bool] = []
    buf_norm: list[bool] = []
    buf_conduits: list[list[str]] = []
    buf_keys: list[list[str]] = []

    def _flush() -> None:
        if not buf_subject:
            return
        n_rows = len(buf_subject)
        batch_tbl = pa.table(
            {
                "subject_entity_id": pa.array(buf_subject, type=pa.string()),
                "ultimate_controller_entity_id": pa.array(buf_ctrl, type=pa.string()),
                "assertion_basis": pa.repeat(CONSTANT_ASSERTION_BASIS, n_rows),
                "method_version": pa.repeat(ALPHA_ICON_METHOD_VERSION, n_rows),
                "alpha_threshold": pa.repeat(
                    pa.scalar(config.alpha_threshold, type=pa.float64()), n_rows
                ),
                "integrated_ownership_share": pa.array(buf_share, type=pa.float64()),
                "control_status": pa.array(buf_status, type=pa.string()),
                "hop_count": pa.array(buf_hops, type=pa.int32()),
                "crossed_cycle_scc": pa.array(buf_cycle, type=pa.bool_()),
                "weights_normalized": pa.array(buf_norm, type=pa.bool_()),
                "conduit_entity_ids": pa.array(
                    buf_conduits, type=pa.list_(pa.string())
                ),
                "supporting_relationship_keys": pa.array(
                    buf_keys, type=pa.list_(pa.string())
                ),
                "as_of": pa.repeat(pa.scalar(as_of, type=pa.date32()), n_rows),
                "audience": pa.repeat("publishable", n_rows),
            },
            schema=DERIVED_ULTIMATE_CONTROLLERS_SCHEMA,
        )
        if writer is not None:
            writer.write_table(batch_tbl)
        if return_table:
            out_tables.append(batch_tbl)
        buf_subject.clear()
        buf_ctrl.clear()
        buf_share.clear()
        buf_status.clear()
        buf_hops.clear()
        buf_cycle.clear()
        buf_norm.clear()
        buf_conduits.clear()
        buf_keys.clear()

    def _emit_row(
        subj_id: str,
        ctrl_id: str | None,
        share: float,
        status: str,
        hops: int,
        is_cyc: bool,
        is_norm: bool,
        conduits: list[str],
        keys: list[str],
    ) -> None:
        nonlocal emitted_subjects
        emitted_subjects += 1
        status_counts[status] += 1
        buf_subject.append(subj_id)
        buf_ctrl.append(ctrl_id)
        buf_share.append(share)
        buf_status.append(status)
        buf_hops.append(hops)
        buf_cycle.append(is_cyc)
        buf_norm.append(is_norm)
        buf_conduits.append(conduits)
        buf_keys.append(keys)

    try:
        alpha = config.alpha_threshold
        alpha25 = config.blocking_minority_threshold
        batch_cap = config.output_batch_size

        for u in range(num_nodes):
            has_direct = row_offsets[u] < row_offsets[u + 1]
            t_edges = trans_map.get(u)
            if not has_direct and not t_edges:
                continue

            subj_str = idx_to_node[u]

            # Case 1: Only transitive ultimate-parent assertions exist for u (e.g. SAM ultimate_parent only).
            if not has_direct and t_edges:
                t_ctrl, t_hops, t_conduits, t_keys, t_cyc, t_norm = (
                    _resolve_transitive_ultimate(u, t_edges)
                )
                if t_ctrl is None:
                    _emit_row(
                        subj_str,
                        None,
                        0.0,
                        "dispersed_or_cycle_unresolved",
                        0,
                        t_cyc,
                        t_norm,
                        [],
                        t_keys,
                    )
                else:
                    t_status = "cycle_solved_majority" if t_cyc else "sole_majority"
                    _emit_row(
                        subj_str,
                        idx_to_node[t_ctrl],
                        1.0,
                        t_status,
                        t_hops,
                        t_cyc,
                        t_norm,
                        t_conduits,
                        t_keys,
                    )
                if len(buf_subject) >= batch_cap:
                    _flush()
                continue

            # Case 2: Direct ownership edges exist for u -> evaluate direct graph first.
            is_cyc = bool(crossed_cycle[u])
            is_norm = bool(prop_normalized[u])
            d_ctrl_idx: int | None = None
            d_share = 0.0
            d_status = "dispersed_or_cycle_unresolved"
            d_hops = 0
            d_conduits: list[str] = []
            d_keys: list[str] = []

            sr = single_root[u]
            if sr >= 0 and sr != u and not unresolved_cycle[u]:
                d_ctrl_idx = sr
                d_share = 1.0
                d_hops, d_conduits, d_keys = _trace_lineage(u, sr)
                d_status = "cycle_solved_majority" if is_cyc else "sole_majority"
            else:
                dist = sparse_dist.get(u) or {}
                best_owner: int | None = None
                best_share = 0.0
                second_share = 0.0
                for owner_idx, share in dist.items():
                    if owner_idx == u:
                        continue
                    if share > best_share:
                        second_share = best_share
                        best_share = share
                        best_owner = owner_idx
                    elif share > second_share:
                        second_share = share

                tied = best_owner is not None and abs(best_share - second_share) <= 1e-9
                if (
                    unresolved_cycle[u]
                    or best_owner is None
                    or best_share < alpha25 - 1e-12
                    or tied
                ):
                    direct_keys_set: set[str] = set()
                    for pos in range(row_offsets[u], row_offsets[u + 1]):
                        direct_keys_set.update(_unpack_keys(edge_keys[pos]))
                    d_ctrl_idx = None
                    d_share = round(min(1.0, best_share), 8)
                    d_status = "dispersed_or_cycle_unresolved"
                    d_keys = sorted(direct_keys_set)
                else:
                    d_ctrl_idx = best_owner
                    d_share = round(min(1.0, best_share), 8)
                    d_status = (
                        ("cycle_solved_majority" if is_cyc else "sole_majority")
                        if best_share >= alpha - 1e-12
                        else "blocking_minority_25"
                    )
                    d_hops, d_conduits, d_keys = _trace_lineage(u, best_owner)

            # P0-2: Apply transitive ultimate-parent assertion ONLY when:
            #  (a) direct graph did NOT resolve a majority controller, OR
            #  (b) direct chain terminated at an intermediate entity (no outgoing direct parent)
            #      that differs from an unambiguous publisher-stated ultimate parent on u, OR
            #  (c) direct controller d_ctrl_idx itself has an unambiguous transitive ultimate parent!
            used_transitive = False
            if t_edges:
                direct_is_majority = d_status in {
                    "sole_majority",
                    "cycle_solved_majority",
                }
                t_ctrl, t_hops, t_conduits, t_keys, t_cyc, t_norm = (
                    _resolve_transitive_ultimate(u, t_edges)
                )
                if t_ctrl is not None and (
                    not direct_is_majority
                    or (
                        d_ctrl_idx is not None
                        and d_ctrl_idx != t_ctrl
                        and row_offsets[d_ctrl_idx] == row_offsets[d_ctrl_idx + 1]
                    )
                ):
                    final_cyc = t_cyc
                    final_status = (
                        "cycle_solved_majority" if final_cyc else "sole_majority"
                    )
                    _emit_row(
                        subj_str,
                        idx_to_node[t_ctrl],
                        1.0,
                        final_status,
                        t_hops,
                        final_cyc,
                        t_norm,
                        t_conduits,
                        t_keys,
                    )
                    used_transitive = True

            if (
                not used_transitive
                and d_ctrl_idx is not None
                and d_status in {"sole_majority", "cycle_solved_majority"}
                and row_offsets[d_ctrl_idx] == row_offsets[d_ctrl_idx + 1]
                and d_ctrl_idx in trans_map
            ):
                # Follow transitive ultimate parent of intermediate direct root d_ctrl_idx (e.g. GLEIF direct + SAM ultimate)
                t_ctrl, t_hops, t_conduits, t_keys, t_cyc, t_norm = (
                    _resolve_transitive_ultimate(d_ctrl_idx, trans_map[d_ctrl_idx])
                )
                if t_ctrl is not None and t_ctrl != u:
                    merged_conduits = sorted(
                        {
                            c
                            for c in (*d_conduits, idx_to_node[d_ctrl_idx], *t_conduits)
                            if c != subj_str and c != idx_to_node[t_ctrl]
                        }
                    )
                    merged_keys = sorted(set(d_keys) | set(t_keys))
                    final_cyc = is_cyc or t_cyc
                    final_norm = is_norm or t_norm
                    final_status = (
                        "cycle_solved_majority" if final_cyc else "sole_majority"
                    )
                    _emit_row(
                        subj_str,
                        idx_to_node[t_ctrl],
                        d_share,
                        final_status,
                        d_hops + t_hops,
                        final_cyc,
                        final_norm,
                        merged_conduits,
                        merged_keys,
                    )
                    used_transitive = True

            if not used_transitive:
                _emit_row(
                    subj_str,
                    idx_to_node[d_ctrl_idx] if d_ctrl_idx is not None else None,
                    d_share,
                    d_status,
                    d_hops,
                    is_cyc,
                    is_norm,
                    d_conduits,
                    d_keys,
                )

            if len(buf_subject) >= batch_cap:
                _flush()

        _flush()
    finally:
        if writer is not None:
            writer.close()

    result_table: pa.Table | None = None
    if return_table:
        result_table = (
            pa.concat_tables(out_tables, promote_options="none")
            if out_tables
            else DERIVED_ULTIMATE_CONTROLLERS_SCHEMA.empty_table()
        )

    stats = {
        "nodes": num_nodes,
        "owned_subjects": emitted_subjects,
        "cyclic_sccs": cyclic_scc_count,
        "cyclic_nodes": cyclic_node_count,
        "max_neumann_iters_used": max_neumann_iters_used,
        "status_counts": status_counts,
        "method_version": ALPHA_ICON_METHOD_VERSION,
        "assertion_basis": CONSTANT_ASSERTION_BASIS,
    }
    return result_table, stats


def compute_alpha_icon(
    projected_relationships: Path | pa.Table,
    output_path: Path | None = None,
    *,
    config: AlphaIconConfig | None = None,
    as_of: date | None = None,
    return_table: bool = True,
) -> tuple[pa.Table | None, dict[str, Any]]:
    """Compute derived ``ultimate_controller`` table from ``projected_relationships`` (read-only).

    Never mutates ``projected_relationships`` and never writes to ``projected_relationships.parquet``
    or ``entity_relationships.parquet`` (enforcing strict isolation from ``entity_graph._cycle_edges``).
    """
    cfg = config or AlphaIconConfig()
    idx_to_node, direct_adj, transitive_ult, resolved_as_of, admitted_edge_rows = (
        _load_ownership_edges(
            projected_relationships,
            as_of_override=as_of,
        )
    )
    if not idx_to_node:
        empty = DERIVED_ULTIMATE_CONTROLLERS_SCHEMA.empty_table()
        if output_path is not None:
            out_path = Path(output_path)
            if out_path.name.lower() in FORBIDDEN_OUTPUT_NAMES:
                raise ValueError(f"Refused forbidden output filename {out_path.name!r}")
            out_path.parent.mkdir(parents=True, exist_ok=True)
            pq.write_table(empty, out_path, compression="zstd")
        return (empty if return_table else None), {
            "nodes": 0,
            "admitted_edge_rows": 0,
            "owned_subjects": 0,
            "cyclic_sccs": 0,
            "cyclic_nodes": 0,
            "max_neumann_iters_used": 0,
            "status_counts": {k: 0 for k in sorted(CONTROL_STATUSES)},
            "method_version": ALPHA_ICON_METHOD_VERSION,
            "assertion_basis": CONSTANT_ASSERTION_BASIS,
        }

    def _edge_stream():
        for u, lst in direct_adj.items():
            for v, w, rk in lst:
                yield u, v, w, rk

    row_offsets, col_targets, col_weights, edge_keys, direct_normalized = (
        _build_csr_from_edges(
            len(idx_to_node),
            _edge_stream(),
        )
    )
    direct_adj.clear()
    table, stats = _solve_from_csr(
        idx_to_node,
        row_offsets,
        col_targets,
        col_weights,
        edge_keys,
        direct_normalized,
        as_of=resolved_as_of,
        config=cfg,
        transitive_ult=transitive_ult,
        output_path=output_path,
        return_table=return_table,
    )
    stats["admitted_edge_rows"] = admitted_edge_rows
    return table, stats


__all__ = [
    "ALPHA_ICON_EXCLUDED_SCC_PREDICATES",
    "ALPHA_ICON_METHOD_VERSION",
    "CONSTANT_ASSERTION_BASIS",
    "CONTROLLING_UNWEIGHTED_PREDICATES",
    "CONTROL_STATUSES",
    "DERIVED_ULTIMATE_CONTROLLERS_SCHEMA",
    "DIRECT_PREDICATES",
    "FORBIDDEN_OUTPUT_NAMES",
    "PREDICATE_ORIENTATION",
    "SEC_ADV_OWNERSHIP_CODE_WEIGHTS",
    "TRANSITIVE_ULTIMATE_PREDICATES",
    "UNWEIGHTED_DIRECT_PREDICATES",
    "WEIGHTED_DIRECT_PREDICATES",
    "AlphaIconConfig",
    "_build_csr_from_edges",
    "_solve_from_csr",
    "compute_alpha_icon",
    "extract_ownership_weight",
]
