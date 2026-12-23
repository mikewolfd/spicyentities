"""Cycle-safe derived ultimate corporate controller solver (alpha-ICON, arXiv:2109.07181v2).

Strictly isolated from ``spicyentities.entity_graph._cycle_edges``:
- Reads read-only from ``projected_relationships.parquet`` filtering strictly to
  ``is_current = TRUE AND NOT conflict AND NOT cycle_quarantined`` (and ``audience = 'publishable'``,
  never re-ingesting ``assertion_basis = 'derived'`` rows).
- Decomposes the directed ownership graph into Tarjan SCCs in linear ``O(V + E)`` time,
  solves cyclic cross-shareholding SCCs via bounded Neumann series
  ``W^int = (I - W_SCC)^-1 W_ext`` (``eps < 1e-6``, max 100 iterations, row-stochastic
  normalization with ``weights_normalized = TRUE`` when direct stakes exceed 100%),
  propagates integrated ownership bottom-up across the condensed DAG in reverse topological
  order, and selects ``ultimate_controller_entity_id`` at threshold ``alpha = 0.50``
  (with ``blocking_minority_25`` fallback at ``0.25``).
- Writes ONLY to dedicated ``derived_ultimate_controllers.parquet`` carrying CONSTANT
  ``assertion_basis = 'derived'``, full ``conduit_entity_ids`` holding-shell paths, and
  non-empty ``supporting_relationship_keys[]`` lineage for every resolved controller.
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
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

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

# Edge orientation in projected_relationships:
# - 'child_to_parent': subject_entity_id is owned/child, object_entity_id is owner/parent
# - 'owner_to_child':  subject_entity_id is owner/parent, object_entity_id is owned/child
PREDICATE_ORIENTATION: Mapping[str, str] = {
    "cms_direct_owner_of": "owner_to_child",
    "sec_adv_direct_owner_of": "owner_to_child",
    "pudl_ex21_subsidiary_of": "child_to_parent",
    "gleif_direct_parent": "child_to_parent",
    "gleif_ultimate_parent": "child_to_parent",
    "ultimate_parent": "child_to_parent",
    "controlled_by_exempt_org": "child_to_parent",
}

CONTROLLING_UNWEIGHTED_PREDICATES: frozenset[str] = frozenset(
    {
        "gleif_direct_parent",
        "gleif_ultimate_parent",
        "ultimate_parent",
        "controlled_by_exempt_org",
    }
)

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

_EXPLICIT_PCT_RE = re.compile(r"(?:percentage_ownership|pct|percent|ownership)\s*[:=]\s*([0-9]+(?:\.[0-9]+)?)", re.IGNORECASE)
_CMS_THRESHOLD_TEXT_RE = re.compile(r"\b5\s*%\s*or\s+greater\b", re.IGNORECASE)
_BARE_PCT_RE = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s*%")
_FRAC_RE = re.compile(r"fraction_owned\s*[:=]\s*([0-9]+(?:\.[0-9]+)?)", re.IGNORECASE)
_ADV_CODE_RE = re.compile(r"(?:ownership_code|code)\s*[:=]\s*\"?(NA|[A-E])\"?\b|\b(NA|[A-E])\b", re.IGNORECASE)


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
                if math.isfinite(val) and val > 0.0:
                    return orientation, val / 100.0 if val > 1.0 else val
            except (TypeError, ValueError):
                pass
        if role_detail:
            m = _FRAC_RE.search(role_detail)
            if m:
                val = float(m.group(1))
                if val > 0.0:
                    return orientation, val / 100.0 if val > 1.0 else val
        # Default 1.0 for 10-K Exhibit 21 "significant subsidiary" unless stated < 1.0.
        return orientation, 1.0

    if relationship_type == "cms_direct_owner_of":
        if parsed is not None and parsed.get("percentage_ownership") is not None:
            try:
                val = float(parsed["percentage_ownership"])
                if math.isfinite(val) and val > 0.0:
                    return orientation, val / 100.0
            except (TypeError, ValueError):
                pass
        if role_detail:
            m = _EXPLICIT_PCT_RE.search(role_detail)
            if m:
                val = float(m.group(1))
                if val > 0.0:
                    return orientation, val / 100.0
            cleaned = _CMS_THRESHOLD_TEXT_RE.sub("", role_detail)
            m2 = _BARE_PCT_RE.search(cleaned)
            if m2:
                val = float(m2.group(1))
                if val > 0.0:
                    return orientation, val / 100.0
        return None

    if relationship_type == "sec_adv_direct_owner_of":
        if parsed is not None and parsed.get("ownership_code") is not None:
            code = str(parsed["ownership_code"]).strip().upper()
            if code in SEC_ADV_OWNERSHIP_CODE_WEIGHTS:
                return orientation, SEC_ADV_OWNERSHIP_CODE_WEIGHTS[code]
        if role_detail:
            m = _ADV_CODE_RE.search(role_detail)
            if m:
                code = (m.group(1) or m.group(2) or "").upper()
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

    # Manual call stack: (node, edge_cursor)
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
    date,
    int,
]:
    """Read eligible current, undisputed, non-quarantined publishable ownership edges."""
    if isinstance(source, pa.Table):
        batches = source.to_batches(max_chunksize=65_536)
        schema_names = set(source.column_names)
    else:
        src_path = Path(source)
        if not src_path.is_file():
            raise FileNotFoundError(f"Missing projected_relationships input: {src_path}")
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
        raise ValueError(f"projected_relationships input missing required column(s): {missing}")

    has_role_detail = "role_detail" in schema_names
    has_cycle_q = "cycle_quarantined" in schema_names
    has_assertion_basis = "assertion_basis" in schema_names
    has_as_of = "as_of" in schema_names

    node_to_idx: dict[str, int] = {}
    idx_to_node: list[str] = []
    # Deduplicate (owned_idx, owner_idx) keeping max weight and all supporting keys.
    pair_weights: dict[tuple[int, int], float] = {}
    pair_keys: dict[tuple[int, int], list[str]] = {}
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
            weighted = extract_ownership_weight(rtype, role_details[i] if role_details is not None else None)
            if weighted is None:
                continue
            orientation, weight = weighted
            if weight <= 0.0:
                continue

            s_id = subjs[i]
            o_id = objs[i]
            if not s_id or not o_id or s_id == o_id:
                continue
            owned_id, owner_id = (s_id, o_id) if orientation == "child_to_parent" else (o_id, s_id)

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
            prev_w = pair_weights.get(pair)
            if prev_w is None or weight > prev_w:
                pair_weights[pair] = weight
            rk = str(rel_keys[i])
            klist = pair_keys.get(pair)
            if klist is None:
                pair_keys[pair] = [rk]
            elif rk not in klist:
                klist.append(rk)

    adj: dict[int, list[tuple[int, float, str]]] = {}
    for (u, v), w in pair_weights.items():
        # Store primary key (or '\x1f'-joined multi-predicate keys unpacked during trace)
        keys = pair_keys[(u, v)]
        key_blob = keys[0] if len(keys) == 1 else "\x1f".join(sorted(keys))
        adj.setdefault(u, []).append((v, w, key_blob))

    resolved_as_of = observed_as_of or datetime.now(tz=UTC).date()
    return idx_to_node, adj, resolved_as_of, admitted_edge_rows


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
        out_edges[u] = []  # Release list memory immediately

    return row_offsets, col_targets, col_weights, edge_keys, direct_normalized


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
    output_path: Path | None = None,
    return_table: bool = True,
) -> tuple[pa.Table | None, dict[str, Any]]:
    """Core linear-time Tarjan SCC + Neumann series + DAG propagation solver over compact CSR."""
    num_nodes = len(idx_to_node)
    sccs = _iterative_tarjan_sccs_int(num_nodes, row_offsets, col_targets)

    # Compact representation per node u:
    # - Fast path (single 100% owner chain): single_root[u] >= 0, single_hop[u] >= 0
    #   (root nodes have single_root[u] = u, single_hop[u] = 0).
    # - General sparse map (fractional / multi-owner / cyclic): single_root[u] = -1,
    #   sparse_dist[u] = dict[owner_idx, integrated_share].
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
                # Ultimate root entity (no parents above u).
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
                    # O(1) zero-allocation tree fast-path!
                    single_root[u] = vr
                    single_hop[u] = single_hop[v] + 1
                    continue

            # General DAG propagation: I[u] = sum_{v} w_{uv} * I[v]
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
            # Residual free-float share retained by u itself if sum(w) < 1 (used only by children of u,
            # excluded when selecting u's OWN external ultimate controller!).
            # Specifically: if u has external owners summing to < 1, u's own residual is NOT an external owner of u,
            # but for a child of u, u itself holds (1 - sum(w)) of u's voting rights.
            w_sum = 0.0
            for pos in range(start, end):
                w_sum += col_weights[pos]
            residual = 1.0 - w_sum
            if residual > 1e-9:
                acc[u] = acc.get(u, 0.0) + residual
            sparse_dist[u] = acc
            continue

        # --- Non-trivial cyclic SCC (|comp| >= 2): Exact bounded Neumann series ---
        # W^int = (I - W_SCC)^-1 W_ext = sum_{k=0}^{max_iters} W_SCC^k W_ext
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
            row_sum = 0.0
            for pos in range(start, end):
                v = col_targets[pos]
                w = col_weights[pos]
                row_sum += w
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
                                    w_ext[local_i][root_idx] = w_ext[local_i].get(root_idx, 0.0) + contrib
            # Any residual free-float (< 1.0) on a cyclic node stays dispersed (not an external controller).
            _ = row_sum

        if scc_has_norm:
            for u in comp:
                prop_normalized[u] = 1

        # Check if ANY external weight exists out of the SCC.
        has_any_external = any(bool(d) for d in w_ext)
        if not has_any_external:
            for u in comp:
                unresolved_cycle[u] = 1
                sparse_dist[u] = {}
            continue

        # Neumann increment iteration: delta^(0) = W_ext; delta^(k+1) = W_SCC * delta^(k); X += delta.
        # Also track internal_mass^(k) = W_SCC^k * 1 so convergence certifies total omitted tail < eps.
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
                # Clamp tiny floating-point overshoot <= 1.0 cleanly.
                cleaned = {r: min(1.0, v) for r, v in x_mat[local_i].items() if v >= prune}
                sparse_dist[u] = cleaned

    # Fast check: avoid scanning for '\x1f' delimiter on every single edge when no multi-predicate edges exist.
    has_multi_keys = any("\x1f" in k for k in edge_keys)

    # --- Stream output batches (zero peak RAM blowup on multi-million-edge graphs!) ---
    def _trace_lineage(subject_idx: int, controller_idx: int) -> tuple[int, list[str], list[str]]:
        """Trace dominant contributing paths from subject_idx -> controller_idx for conduits & edge keys."""
        # Fast-path O(depth) chain walk when subject_idx is on the single-owner fast path.
        if single_root[subject_idx] == controller_idx and single_root[subject_idx] >= 0:
            pos = row_offsets[subject_idx]
            nxt = col_targets[pos]
            rk0 = edge_keys[pos]
            if nxt == controller_idx and not has_multi_keys:
                return 1, [], [rk0]
            conduits: list[str] = []
            keys: list[str] = rk0.split("\x1f") if (has_multi_keys and "\x1f" in rk0) else [rk0]
            hops = 1
            cur = nxt
            while cur != controller_idx:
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

        # General BFS over contributing edges reaching controller_idx.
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
                if "\x1f" in rk_blob:
                    key_set.update(rk_blob.split("\x1f"))
                else:
                    key_set.add(rk_blob)
                if nxt != controller_idx:
                    conduit_set.add(idx_to_node[nxt])
                    if nxt not in visited:
                        visited.add(nxt)
                        queue.append((nxt, depth + 1))

        return (min_hops if min_hops is not None else 1), sorted(conduit_set), sorted(key_set)

    # Batch writer / collector
    writer: pq.ParquetWriter | None = None
    out_tables: list[pa.Table] = []
    if output_path is not None:
        out_path = Path(output_path)
        if out_path.name.lower() in FORBIDDEN_OUTPUT_NAMES:
            raise ValueError(
                f"Refused to write derived alpha-ICON output to forbidden primary/projected table {out_path.name!r}"
            )
        out_path.parent.mkdir(parents=True, exist_ok=True)
        writer = pq.ParquetWriter(out_path, DERIVED_ULTIMATE_CONTROLLERS_SCHEMA, compression="zstd")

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
                "alpha_threshold": pa.repeat(pa.scalar(config.alpha_threshold, type=pa.float64()), n_rows),
                "integrated_ownership_share": pa.array(buf_share, type=pa.float64()),
                "control_status": pa.array(buf_status, type=pa.string()),
                "hop_count": pa.array(buf_hops, type=pa.int32()),
                "crossed_cycle_scc": pa.array(buf_cycle, type=pa.bool_()),
                "weights_normalized": pa.array(buf_norm, type=pa.bool_()),
                "conduit_entity_ids": pa.array(buf_conduits, type=pa.list_(pa.string())),
                "supporting_relationship_keys": pa.array(buf_keys, type=pa.list_(pa.string())),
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

    try:
        alpha = config.alpha_threshold
        alpha25 = config.blocking_minority_threshold
        batch_cap = config.output_batch_size

        for u in range(num_nodes):
            # Only emit derived rows for entities that actually have >= 1 direct owner edge!
            if row_offsets[u] == row_offsets[u + 1]:
                continue

            emitted_subjects += 1
            is_cyc = bool(crossed_cycle[u])
            is_norm = bool(prop_normalized[u])

            sr = single_root[u]
            if sr >= 0 and sr != u and not unresolved_cycle[u]:
                hops, conduits, keys = _trace_lineage(u, sr)
                status = "cycle_solved_majority" if is_cyc else "sole_majority"
                status_counts[status] += 1
                buf_subject.append(idx_to_node[u])
                buf_ctrl.append(idx_to_node[sr])
                buf_share.append(1.0)
                buf_status.append(status)
                buf_hops.append(hops)
                buf_cycle.append(is_cyc)
                buf_norm.append(is_norm)
                buf_conduits.append(conduits)
                buf_keys.append(keys)
            else:
                dist = sparse_dist.get(u) or {}
                # Exclude self u when choosing u's external ultimate controller!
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
                if unresolved_cycle[u] or best_owner is None or best_share < alpha25 - 1e-12 or tied:
                    status = "dispersed_or_cycle_unresolved"
                    status_counts[status] += 1
                    # Include u's own direct edge keys as provenance for unresolved status
                    direct_keys: list[str] = []
                    for pos in range(row_offsets[u], row_offsets[u + 1]):
                        rk_blob = edge_keys[pos]
                        if "\x1f" in rk_blob:
                            direct_keys.extend(rk_blob.split("\x1f"))
                        else:
                            direct_keys.append(rk_blob)
                    buf_subject.append(idx_to_node[u])
                    buf_ctrl.append(None)
                    buf_share.append(round(min(1.0, best_share), 8))
                    buf_status.append(status)
                    buf_hops.append(0)
                    buf_cycle.append(is_cyc)
                    buf_norm.append(is_norm)
                    buf_conduits.append([])
                    buf_keys.append(sorted(set(direct_keys)))
                else:
                    if best_share >= alpha - 1e-12:
                        status = "cycle_solved_majority" if is_cyc else "sole_majority"
                    else:
                        status = "blocking_minority_25"
                    hops, conduits, keys = _trace_lineage(u, best_owner)
                    status_counts[status] += 1
                    buf_subject.append(idx_to_node[u])
                    buf_ctrl.append(idx_to_node[best_owner])
                    buf_share.append(round(min(1.0, best_share), 8))
                    buf_status.append(status)
                    buf_hops.append(hops)
                    buf_cycle.append(is_cyc)
                    buf_norm.append(is_norm)
                    buf_conduits.append(conduits)
                    buf_keys.append(keys)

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
    idx_to_node, adj, resolved_as_of, admitted_edge_rows = _load_ownership_edges(
        projected_relationships,
        as_of_override=as_of,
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
        for u, lst in adj.items():
            for v, w, rk in lst:
                yield u, v, w, rk

    row_offsets, col_targets, col_weights, edge_keys, direct_normalized = _build_csr_from_edges(
        len(idx_to_node),
        _edge_stream(),
    )
    adj.clear()
    table, stats = _solve_from_csr(
        idx_to_node,
        row_offsets,
        col_targets,
        col_weights,
        edge_keys,
        direct_normalized,
        as_of=resolved_as_of,
        config=cfg,
        output_path=output_path,
        return_table=return_table,
    )
    stats["admitted_edge_rows"] = admitted_edge_rows
    return table, stats


__all__ = [
    "ALPHA_ICON_METHOD_VERSION",
    "CONSTANT_ASSERTION_BASIS",
    "CONTROLLING_UNWEIGHTED_PREDICATES",
    "CONTROL_STATUSES",
    "DERIVED_ULTIMATE_CONTROLLERS_SCHEMA",
    "FORBIDDEN_OUTPUT_NAMES",
    "PREDICATE_ORIENTATION",
    "SEC_ADV_OWNERSHIP_CODE_WEIGHTS",
    "AlphaIconConfig",
    "_build_csr_from_edges",
    "_solve_from_csr",
    "compute_alpha_icon",
    "extract_ownership_weight",
]
