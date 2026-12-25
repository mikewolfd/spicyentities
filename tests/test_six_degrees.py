"""Comprehensive tests for `sql/six_degrees.sql` and `entity_graph.find_shortest_paths`."""

from __future__ import annotations

from datetime import date
import json
import math
from pathlib import Path
import random
import time

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import entity_graph as eg


def _build_csr_con(
    num_nodes: int,
    edges: list[tuple[int, int, int, int]],
    *,
    extra_degree_override: dict[int, tuple[int, int]] | None = None,
    hub_class_override: dict[int, str] | None = None,
) -> duckdb.DuckDBPyConnection:
    """Create an in-memory DuckDB connection with `graph_nodes` and `graph_topology` tables.

    Each edge tuple is `(src_idx, dst_idx, rel_type_id, flags)`.
    `extra_degree_override` optionally sets `(link_degree, strict_degree)` for specific nodes
    (useful to test hub thresholds cleanly without materializing thousands of dummy leaves).
    When `hub_class_override` is provided, creates `graph_nodes` with `GRAPH_NODES_ACTIVE_SCHEMA`
    (omitting the legacy `node` column and adding `current_out_degree` + `hub_class`).
    """
    sorted_edges = sorted(
        edges,
        key=lambda e: (e[0], 0 if (e[3] & eg.FLAG_IS_LINK) else 1, e[1], e[2]),
    )
    out_counts = [0] * num_nodes
    cur_out_counts = [0] * num_nodes
    in_counts = [0] * num_nodes
    link_degs = [0] * num_nodes
    strict_degs = [0] * num_nodes

    topo_rows = []
    for edge_idx, (src, dst, rel_type_id, flags) in enumerate(sorted_edges):
        out_counts[src] += 1
        in_counts[dst] += 1
        if flags & eg.FLAG_IS_LINK:
            cur_out_counts[src] += 1
            link_degs[src] += 1
            link_degs[dst] += 1
        if flags & eg.FLAG_IS_STRICT_LINK:
            strict_degs[src] += 1
            strict_degs[dst] += 1
        topo_rows.append(
            {
                "edge_idx": edge_idx,
                "src_idx": src,
                "dst_idx": dst,
                "rel_type_id": rel_type_id,
                "flags": flags,
                "valid_from": date(2025, 1, 1),
                "valid_through": None,
                "episode_count": 1,
            }
        )

    if extra_degree_override:
        for nidx, (ldeg, sdeg) in extra_degree_override.items():
            link_degs[nidx] = ldeg
            strict_degs[nidx] = sdeg

    node_rows = []
    offset = 0
    for i in range(num_nodes):
        eid = f"org:{i:016x}"
        if hub_class_override is not None:
            node_rows.append(
                {
                    "node_idx": i,
                    "entity_id": eid,
                    "entity_kind": 1,
                    "out_offset": offset,
                    "current_out_degree": cur_out_counts[i],
                    "out_degree": out_counts[i],
                    "in_degree": in_counts[i],
                    "link_degree": link_degs[i],
                    "strict_degree": strict_degs[i],
                    "hub_class": hub_class_override.get(i, "none"),
                    "canonical_name": f"Entity {i}",
                }
            )
        else:
            node_rows.append(
                {
                    "node_idx": i,
                    "node": f"organization:{eid}",
                    "entity_id": eid,
                    "entity_kind": 1,
                    "out_offset": offset,
                    "out_degree": out_counts[i],
                    "in_degree": in_counts[i],
                    "link_degree": link_degs[i],
                    "strict_degree": strict_degs[i],
                    "canonical_name": f"Entity {i}",
                }
            )
        offset += out_counts[i]

    topo_tbl = pa.Table.from_pylist(topo_rows, schema=eg.GRAPH_TOPOLOGY_SCHEMA)
    eg._validate_topology_flags(topo_tbl["flags"])
    nodes_schema = eg.GRAPH_NODES_ACTIVE_SCHEMA if hub_class_override is not None else eg.GRAPH_NODES_SCHEMA
    nodes_tbl = pa.Table.from_pylist(node_rows, schema=nodes_schema)

    con = duckdb.connect(":memory:", config={"enable_external_access": False})
    con.register("_nodes_src", nodes_tbl)
    con.register("_topo_src", topo_tbl)
    con.execute("CREATE TABLE graph_nodes AS SELECT * FROM _nodes_src")
    con.execute("CREATE TABLE graph_topology AS SELECT * FROM _topo_src")
    con.unregister("_nodes_src")
    con.unregister("_topo_src")
    eg.register_six_degrees_macro(con)
    return con


def _run_both(
    con: duckdb.DuckDBPyConnection,
    src_idx: int,
    dst_idx: int,
    *,
    max_hops: int = 6,
    include_assumed_open: bool = False,
    tier1_hub_cap: int = 250,
    tier2_hub_cap: int = 5000,
    max_paths: int = 5,
    hub_penalty_mode: str = "log",
) -> list[dict]:
    """Run BOTH `sql/six_degrees.sql` and `find_shortest_paths` and assert 100% parity."""
    src_id = f"org:{src_idx:016x}"
    dst_id = f"org:{dst_idx:016x}"
    sql_rows = con.execute(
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
            src_id,
            dst_id,
            max_hops,
            include_assumed_open,
            tier1_hub_cap,
            tier2_hub_cap,
            max_paths,
            hub_penalty_mode,
        ],
    ).fetchall()
    py_rows = eg.find_shortest_paths(
        con,
        src_id,
        dst_id,
        max_hops=max_hops,
        include_assumed_open=include_assumed_open,
        tier1_hub_cap=tier1_hub_cap,
        tier2_hub_cap=tier2_hub_cap,
        max_paths=max_paths,
        hub_penalty_mode=hub_penalty_mode,
    )

    sql_norm = [
        (
            int(r[0]),
            int(r[1]),
            round(float(r[2]), 10),
            list(r[3]),
            list(r[4]),
            list(r[5]),
            int(r[6]),
            list(r[7]),
        )
        for r in sql_rows
    ]
    py_norm = [
        (
            r["tier"],
            r["hops"],
            round(r["path_weight"], 10),
            r["node_indices"],
            r["edge_indices"],
            r["edge_dirs"],
            r["conduit_hop_count"],
            r["conduit_hub_classes"],
        )
        for r in py_rows
    ]
    assert py_norm == sql_norm, (
        f"SQL vs Python mismatch ({src_idx} -> {dst_idx}, mode={hub_penalty_mode}):\n"
        f"PY:  {py_norm}\nSQL: {sql_norm}"
    )
    return py_rows


STRICT = eg.FLAG_IS_CURRENT | eg.FLAG_IS_LINK | eg.FLAG_IS_STRICT_LINK  # 97
ASSUMED = eg.FLAG_IS_CURRENT | eg.FLAG_ASSUMED_OPEN | eg.FLAG_IS_LINK  # 35
SRC_CONFLICT = eg.FLAG_IS_CURRENT | eg.FLAG_SOURCE_CONFLICT | eg.FLAG_CONFLICT  # 21
CYC_QUAR = eg.FLAG_IS_CURRENT | eg.FLAG_CYCLE_QUARANTINED | eg.FLAG_CONFLICT  # 25
HISTORICAL = 0


def test_strict_links_default_vs_include_assumed_open() -> None:
    # 0 -> 1 (strict), 1 -> 4 (assumed_open) [2 hops via assumed_open]
    # 0 -> 2 -> 3 -> 4 (all strict) [3 hops via strict_links]
    edges = [
        (0, 1, 0, STRICT),
        (1, 4, 1, ASSUMED),
        (0, 2, 0, STRICT),
        (2, 3, 0, STRICT),
        (3, 4, 0, STRICT),
    ]
    with _build_csr_con(5, edges) as con:
        strict_res = _run_both(con, 0, 4, include_assumed_open=False)
        assert len(strict_res) == 1
        assert strict_res[0]["hops"] == 3
        assert strict_res[0]["node_indices"] == [0, 2, 3, 4]

        open_res = _run_both(con, 0, 4, include_assumed_open=True)
        assert len(open_res) == 2
        assert open_res[0]["hops"] == 2
        assert open_res[0]["node_indices"] == [0, 1, 4]
        assert open_res[1]["hops"] == 3
        assert open_res[1]["node_indices"] == [0, 2, 3, 4]


def test_never_traverses_conflict_cycle_quarantined_or_historical_edges() -> None:
    edges = [
        (0, 1, 0, SRC_CONFLICT),
        (1, 4, 0, STRICT),
        (0, 2, 0, CYC_QUAR),
        (2, 4, 0, STRICT),
        (0, 3, 0, HISTORICAL),
        (3, 4, 0, STRICT),
    ]
    with _build_csr_con(5, edges) as con:
        assert _run_both(con, 0, 4, include_assumed_open=False) == []
        assert _run_both(con, 0, 4, include_assumed_open=True) == []


def test_hub_capping_allows_arrival_and_departure_blocks_passthrough() -> None:
    # Node 2 is Tier-2 hub (deg 300: >250, <=5000)
    # Node 3 is Megahub (deg 6000: >5000)
    # Node 4 is Megahub 2 (deg 6000: >5000)
    # Edges: 0 -> 1 -> 3 (arrival at megahub via low-deg 1)
    #        0 -> 3 -> 5 (passthrough megahub -> MUST be blocked in Tier 1 & Tier 2)
    #        0 -> 2 -> 6 (passthrough Tier-2 hub -> blocked in Tier 1, allowed in Tier 2)
    #        3 -> 4 (direct 1-hop edge between two megahubs -> allowed in Tier 1!)
    edges = [
        (0, 1, 0, STRICT),
        (1, 3, 0, STRICT),
        (0, 3, 0, STRICT),
        (3, 5, 0, STRICT),
        (0, 2, 0, STRICT),
        (2, 6, 0, STRICT),
        (3, 4, 0, STRICT),
    ]
    overrides = {2: (300, 300), 3: (6000, 6000), 4: (6000, 6000)}
    with _build_csr_con(7, edges, extra_degree_override=overrides) as con:
        # Arrival AT megahub 3 allowed in Tier 1 (1-hop direct and 2-hop via low-deg 1)
        arr = _run_both(con, 0, 3)
        assert [p["tier"] for p in arr] == [1, 1]
        assert [p["node_indices"] for p in arr] == [[0, 3], [0, 1, 3]]

        # Departure FROM megahub 3 allowed in Tier 1
        dep = _run_both(con, 3, 0)
        assert [p["tier"] for p in dep] == [1, 1]
        assert [p["node_indices"] for p in dep] == [[3, 0], [3, 1, 0]]

        # Direct 1-hop between two megahubs 3 -> 4 allowed in Tier 1
        direct_megahubs = _run_both(con, 3, 4)
        assert len(direct_megahubs) == 1
        assert direct_megahubs[0]["tier"] == 1
        assert direct_megahubs[0]["hops"] == 1
        assert direct_megahubs[0]["path_weight"] == 0.0

        # Pass-through megahub 3 (0 -> 3 -> 5) BLOCKED in BOTH Tier 1 and Tier 2!
        assert _run_both(con, 0, 5) == []

        # Pass-through Tier-2 hub 2 (0 -> 2 -> 6) falls back cleanly to Tier 2!
        t2 = _run_both(con, 0, 6)
        assert len(t2) == 1
        assert t2[0]["tier"] == 2
        assert t2[0]["hops"] == 2
        assert t2[0]["node_indices"] == [0, 2, 6]
        assert math.isclose(t2[0]["path_weight"], math.log2(300), rel_tol=1e-12)


def test_tier1_preferred_over_tier2_and_log2_degree_ranking() -> None:
    # 0 -> 1 -> 5 (2 hops through Tier-2 hub 1, deg=500)
    # 0 -> 2 -> 3 -> 4 -> 5 (4 hops through Tier-1 low-deg nodes)
    edges = [
        (0, 1, 0, STRICT),
        (1, 5, 0, STRICT),
        (0, 2, 0, STRICT),
        (2, 3, 0, STRICT),
        (3, 4, 0, STRICT),
        (4, 5, 0, STRICT),
    ]
    with _build_csr_con(6, edges, extra_degree_override={1: (500, 500)}) as con:
        res = _run_both(con, 0, 5)
        assert len(res) == 1
        assert res[0]["tier"] == 1
        assert res[0]["hops"] == 4
        assert res[0]["node_indices"] == [0, 2, 3, 4, 5]

    # Within same tier & hop count, lower sum(log2(greatest(deg, 2))) wins!
    # 0 -> 1(deg=100) -> 4 vs 0 -> 2(deg=16) -> 4 vs 0 -> 3(deg=2) -> 4
    edges2 = [
        (0, 1, 0, STRICT), (1, 4, 0, STRICT),
        (0, 2, 0, STRICT), (2, 4, 0, STRICT),
        (0, 3, 0, STRICT), (3, 4, 0, STRICT),
    ]
    with _build_csr_con(5, edges2, extra_degree_override={1: (100, 100), 2: (16, 16), 3: (2, 2)}) as con:
        ranked = _run_both(con, 0, 4)
        assert [p["node_indices"] for p in ranked] == [[0, 3, 4], [0, 2, 4], [0, 1, 4]]
        assert math.isclose(ranked[0]["path_weight"], math.log2(2))
        assert math.isclose(ranked[1]["path_weight"], math.log2(16))
        assert math.isclose(ranked[2]["path_weight"], math.log2(100))


def test_edge_dirs_parallel_edges_zero_hop_and_edge_cases() -> None:
    # 0 -> 1 (+1), 2 -> 1 (-1), 2 -> 3 (+1), 4 -> 3 (-1)
    # Plus parallel edges between 0 and 1: rel_type 0 is ASSUMED (smaller edge_idx), rel_type 1 is STRICT.
    edges = [
        (0, 1, 0, ASSUMED),  # edge_idx = 0
        (0, 1, 1, STRICT),   # edge_idx = 1
        (2, 1, 0, STRICT),   # edge_idx = 2
        (2, 3, 0, STRICT),   # edge_idx = 3
        (4, 3, 0, STRICT),   # edge_idx = 4
    ]
    with _build_csr_con(5, edges, extra_degree_override={0: (9000, 9000)}) as con:
        strict_res = _run_both(con, 0, 4, include_assumed_open=False)
        assert len(strict_res) == 1
        assert strict_res[0]["node_indices"] == [0, 1, 2, 3, 4]
        assert strict_res[0]["edge_indices"] == [1, 2, 3, 4]
        assert strict_res[0]["edge_dirs"] == [1, -1, 1, -1]

        # With include_assumed_open=True, deduplicates parallel (0, 1) picking smaller edge_idx=0!
        open_res = _run_both(con, 0, 4, include_assumed_open=True)
        assert len(open_res) == 1
        assert open_res[0]["edge_indices"] == [0, 2, 3, 4]
        assert open_res[0]["edge_dirs"] == [1, -1, 1, -1]

        # 0-hop self path works even on megahub & max_hops=0
        zero = _run_both(con, 0, 0, max_hops=0)
        assert len(zero) == 1
        assert zero[0]["tier"] == 1
        assert zero[0]["hops"] == 0
        assert zero[0]["path_weight"] == 0.0
        assert zero[0]["node_indices"] == [0]
        assert zero[0]["edge_indices"] == []
        assert zero[0]["edge_dirs"] == []

        # Boundary conditions: max_hops=0 (s!=t), max_hops=-1, max_paths=0, missing entity
        assert _run_both(con, 0, 4, max_hops=0) == []
        assert _run_both(con, 0, 4, max_hops=-1) == []
        assert _run_both(con, 0, 4, max_paths=0) == []
        assert eg.find_shortest_paths(con, "org:missing", f"org:{0:016x}") == []
        assert con.execute("SELECT * FROM six_degrees('org:missing', ?)", [f"org:{0:016x}"]).fetchall() == []


def test_randomized_sql_vs_python_100pct_parity() -> None:
    """Fuzz 25 diverse random graphs with hubs, parallel edges, cycles, and mixed flags for exact parity."""
    rng = random.Random(20261223)
    flag_choices = [STRICT, STRICT, STRICT, ASSUMED, SRC_CONFLICT, CYC_QUAR, HISTORICAL]

    for trial in range(25):
        n = rng.randint(8, 16)
        m = rng.randint(n, n * 3)
        edges = []
        for _ in range(m):
            u = rng.randrange(n)
            v = rng.randrange(n)
            rel_t = rng.randrange(4)
            flg = rng.choice(flag_choices)
            edges.append((u, v, rel_t, flg))
        # Ensure occasional artificial hub degrees to exercise Tier 1 / Tier 2 boundaries
        overrides = {}
        if trial % 3 == 0:
            overrides[rng.randrange(n)] = (10, 10)
            overrides[rng.randrange(n)] = (25, 25)
        with _build_csr_con(n, edges, extra_degree_override=overrides) as con:
            for _ in range(6):
                s = rng.randrange(n)
                t = rng.randrange(n)
                max_hops = rng.choice([1, 2, 3, 4, 6])
                inc_open = rng.choice([False, True])
                max_paths = rng.choice([1, 3, 5])
                _run_both(
                    con,
                    s,
                    t,
                    max_hops=max_hops,
                    include_assumed_open=inc_open,
                    tier1_hub_cap=4,
                    tier2_hub_cap=12,
                    max_paths=max_paths,
                )


def test_asymmetric_hub_fanout_speed_and_cache_invalidation() -> None:
    # Build asymmetric graph: low-deg chain 0 -> 1 -> 2 -> 3 -> 4 -> 5,
    # where node 5 is a real hub connected to 3,500 leaf nodes (6..3505).
    num_nodes = 3506
    edges = [
        (0, 1, 0, STRICT),
        (1, 2, 0, STRICT),
        (2, 3, 0, STRICT),
        (3, 4, 0, STRICT),
        (4, 5, 0, STRICT),
        *[(5, i, 1, STRICT) for i in range(6, num_nodes)],
    ]
    with _build_csr_con(num_nodes, edges) as con:
        idx = eg.load_csr_index(con)
        src_id = f"org:{0:016x}"
        dst_id = f"org:{5:016x}"
        t0 = time.perf_counter()
        res = eg.find_shortest_paths(con, src_id, dst_id, max_hops=6, max_paths=5, index=idx)
        elapsed_ms = (time.perf_counter() - t0) * 1000
        assert len(res) == 1
        assert res[0]["hops"] == 5
        assert res[0]["node_indices"] == [0, 1, 2, 3, 4, 5]
        assert elapsed_ms < 25.0, f"Asymmetric hub BiBFS took {elapsed_ms:.2f} ms (budget < 25 ms)"

        # Verify reverse direction (starting FROM hub 5 to low-deg 0) is also fast and exact!
        t1 = time.perf_counter()
        res_rev = eg.find_shortest_paths(con, dst_id, src_id, max_hops=6, max_paths=5, index=idx)
        elapsed_rev_ms = (time.perf_counter() - t1) * 1000
        assert len(res_rev) == 1
        assert res_rev[0]["node_indices"] == [5, 4, 3, 2, 1, 0]
        assert elapsed_rev_ms < 25.0

        # Verify cache invalidation when graph_topology mutates on the same connection
        con.execute("UPDATE graph_topology SET flags = 21 WHERE src_idx = 2 AND dst_idx = 3")
        assert eg.find_shortest_paths(con, src_id, dst_id, max_hops=6) == []


def test_csr_cache_invalidates_on_same_cardinality_replacement_and_flag_swap() -> None:
    """P1 regression: row-content fingerprints must detect same-(|V|,|E|,sums) table swaps."""
    # (a) Chain 0-1-2-3-4 (plus isolated 5): |V|=6, |E|=4, sum(flags)=388, sum(strict_deg)=8, sum(link_deg)=8
    chain_edges = [(0, 1, 0, STRICT), (1, 2, 0, STRICT), (2, 3, 0, STRICT), (3, 4, 0, STRICT)]
    # Disconnected pairs 0-1-2 and 3-4-5: IDENTICAL |V|=6, |E|=4, sum(flags)=388, sum(strict_deg)=8, sum(link_deg)=8!
    disconn_edges = [(0, 1, 0, STRICT), (1, 2, 0, STRICT), (3, 4, 0, STRICT), (4, 5, 0, STRICT)]

    with _build_csr_con(6, chain_edges) as con:
        src = f"org:{0:016x}"
        dst = f"org:{4:016x}"
        p_chain = eg.find_shortest_paths(con, src, dst)
        assert len(p_chain) == 1 and p_chain[0]["node_indices"] == [0, 1, 2, 3, 4]

        # Replace graph_nodes & graph_topology in place on the SAME DuckDB connection!
        with _build_csr_con(6, disconn_edges) as tmp_con:
            n_tbl = tmp_con.execute("SELECT * FROM graph_nodes").to_arrow_table()
            t_tbl = tmp_con.execute("SELECT * FROM graph_topology").to_arrow_table()
        con.register("_n_new", n_tbl)
        con.register("_t_new", t_tbl)
        con.execute("CREATE OR REPLACE TABLE graph_nodes AS SELECT * FROM _n_new")
        con.execute("CREATE OR REPLACE TABLE graph_topology AS SELECT * FROM _t_new")
        con.unregister("_n_new")
        con.unregister("_t_new")

        # Must NOT return stale cached path from the chain graph!
        assert eg.find_shortest_paths(con, src, dst) == []
        assert _run_both(con, 0, 4) == []
        assert _run_both(con, 3, 5)[0]["node_indices"] == [3, 4, 5]

    # (b) Sum-preserving flag swap (STRICT <-> ASSUMED) on same-(|V|, |E|, flag-sum) graph!
    # Initially 0-1 is STRICT (97) and 2-3 is ASSUMED (35); sum(flags)=132, sum(strict_deg)=2, sum(link_deg)=4.
    swap_edges = [(0, 1, 0, STRICT), (2, 3, 0, ASSUMED)]
    with _build_csr_con(4, swap_edges) as con:
        assert len(eg.find_shortest_paths(con, f"org:{0:016x}", f"org:{1:016x}")) == 1
        assert eg.find_shortest_paths(con, f"org:{2:016x}", f"org:{3:016x}") == []

        # Swap STRICT <-> ASSUMED across the two edges and update node strict_degrees identically
        con.execute(
            """
            UPDATE graph_topology
            SET flags = CASE WHEN src_idx = 0 THEN ?::UTINYINT ELSE ?::UTINYINT END
        """,
            [ASSUMED, STRICT],
        )
        con.execute(
            """
            UPDATE graph_nodes
            SET strict_degree = CASE WHEN node_idx IN (0, 1) THEN 0 ELSE 1 END
        """
        )

        # Must detect the swap despite identical counts and identical column sums!
        assert eg.find_shortest_paths(con, f"org:{0:016x}", f"org:{1:016x}") == []
        assert len(eg.find_shortest_paths(con, f"org:{2:016x}", f"org:{3:016x}")) == 1
        assert _run_both(con, 0, 1) == []
        assert _run_both(con, 2, 3)[0]["node_indices"] == [2, 3]


def test_cli_shortest_path_sql_and_python_emit_identical_json_schema(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """P2-2 regression: CLI `--use-sql` must emit `entity_ids` matching default Python BiBFS JSON."""
    edges = [(0, 1, 0, STRICT), (1, 2, 0, STRICT), (2, 3, 0, STRICT)]
    with _build_csr_con(4, edges) as con:
        nodes_tbl = con.execute("SELECT * FROM graph_nodes").to_arrow_table()
        topo_tbl = con.execute("SELECT * FROM graph_topology").to_arrow_table()
    csr_dir = tmp_path / "csr"
    csr_dir.mkdir()
    pq.write_table(nodes_tbl, csr_dir / "graph_nodes.parquet")
    pq.write_table(topo_tbl, csr_dir / "graph_topology.parquet")

    src = f"org:{0:016x}"
    dst = f"org:{3:016x}"
    eg.main(["shortest-path", "--csr-dir", str(csr_dir), "--src", src, "--dst", dst])
    py_payload = json.loads(capsys.readouterr().out)
    eg.main(["shortest-path", "--csr-dir", str(csr_dir), "--src", src, "--dst", dst, "--use-sql"])
    sql_payload = json.loads(capsys.readouterr().out)

    assert py_payload.keys() == sql_payload.keys()
    assert len(py_payload["paths"]) == len(sql_payload["paths"]) == 1
    assert py_payload["paths"][0].keys() == sql_payload["paths"][0].keys()
    assert py_payload["paths"][0] == sql_payload["paths"][0]
    assert sql_payload["paths"][0]["entity_ids"] == [f"org:{i:016x}" for i in range(4)]
    assert sql_payload["paths"][0]["conduit_hop_count"] == 0
    assert sql_payload["paths"][0]["conduit_hub_classes"] == []


def test_tier1_excludes_tagged_conduits_preserves_conduit_endpoints_and_surfaces_tier2_telemetry() -> None:
    """Tagged conduits (hub_class != 'none') are blocked as Tier-1 intermediates even when degree <= tier1_hub_cap,
    preserved when they are endpoints, and surfaced with explicit telemetry in Tier-2 fallback."""
    # Graph:
    #   0 -> 1(daf_conduit, deg=4) -> 5  (2-hop conduit path — blocked in Tier 1!)
    #   0 -> 2 -> 3 -> 5                 (3-hop conduit-free path — preferred in Tier 1!)
    #   0 -> 4(fund_custodian, deg=5) -> 6(gov_chamber, deg=8) -> 7  (ONLY path to 7 -> Tier 2 with 2 conduits!)
    #   4 -> 8(registered_agent, deg=3)  (direct 1-hop between two conduits -> allowed in Tier 1!)
    edges = [
        (0, 1, 0, STRICT),
        (1, 5, 0, STRICT),
        (0, 2, 0, STRICT),
        (2, 3, 0, STRICT),
        (3, 5, 0, STRICT),
        (0, 4, 0, STRICT),
        (4, 6, 0, STRICT),
        (6, 7, 0, STRICT),
        (4, 8, 0, STRICT),
    ]
    hub_classes = {
        1: "daf_conduit",
        4: "fund_custodian",
        6: "gov_chamber",
        8: "registered_agent",
    }
    with _build_csr_con(9, edges, hub_class_override=hub_classes) as con:
        # 0 -> 5: Tier 1 skips low-degree daf_conduit node 1 and chooses 3-hop [0, 2, 3, 5].
        p_0_5 = _run_both(con, 0, 5)
        assert len(p_0_5) == 1
        assert p_0_5[0]["tier"] == 1
        assert p_0_5[0]["hops"] == 3
        assert p_0_5[0]["node_indices"] == [0, 2, 3, 5]
        assert p_0_5[0]["conduit_hop_count"] == 0
        assert p_0_5[0]["conduit_hub_classes"] == []

        # 0 -> 7: No conduit-free path exists -> Tier 2 fallback surfaces BOTH intermediate conduits in exact order!
        p_0_7 = _run_both(con, 0, 7)
        assert len(p_0_7) == 1
        assert p_0_7[0]["tier"] == 2
        assert p_0_7[0]["hops"] == 3
        assert p_0_7[0]["node_indices"] == [0, 4, 6, 7]
        assert p_0_7[0]["conduit_hop_count"] == 2
        assert p_0_7[0]["conduit_hub_classes"] == ["fund_custodian", "gov_chamber"]

        # Reverse direction 7 -> 0 reverses intermediate conduit order to ["gov_chamber", "fund_custodian"]!
        p_7_0 = _run_both(con, 7, 0)
        assert len(p_7_0) == 1
        assert p_7_0[0]["tier"] == 2
        assert p_7_0[0]["conduit_hop_count"] == 2
        assert p_7_0[0]["conduit_hub_classes"] == ["gov_chamber", "fund_custodian"]

        # Conduit endpoints are ALWAYS preserved in Tier 1 (conduit_hop_count == 0 when conduit is src or dst)!
        p_0_1 = _run_both(con, 0, 1)
        assert [p["node_indices"] for p in p_0_1] == [[0, 1], [0, 2, 3, 5, 1]]
        assert all(p["tier"] == 1 and p["conduit_hop_count"] == 0 and p["conduit_hub_classes"] == [] for p in p_0_1)
        p_4_8 = _run_both(con, 4, 8)
        assert len(p_4_8) == 1 and p_4_8[0]["tier"] == 1 and p_4_8[0]["conduit_hop_count"] == 0
        # Departing from conduit 1 -> 5 -> 3 -> 2 -> 0 works in Tier 1 when not re-traversing any conduit!
        p_1_3 = _run_both(con, 1, 3)
        assert len(p_1_3) >= 1 and p_1_3[0]["tier"] == 1 and p_1_3[0]["conduit_hop_count"] == 0

        # Mutating hub_class on node 1 back to 'none' MUST invalidate CSR cache immediately!
        con.execute("UPDATE graph_nodes SET hub_class = 'none' WHERE node_idx = 1")
        p_0_5_after = _run_both(con, 0, 5)
        assert p_0_5_after[0]["tier"] == 1
        assert p_0_5_after[0]["hops"] == 2
        assert p_0_5_after[0]["node_indices"] == [0, 1, 5]


def test_parameterized_hub_penalty_modes_and_aliases_exact_sql_python_parity() -> None:
    """All 4 hub_penalty_mode values ('0'/'none', 'log', '0.5'/'sqrt', '1.0'/'ra') match exact formulas & SQL parity."""
    # Three 2-hop paths 0 -> {1(deg=100), 2(deg=15), 3(deg=3)} -> 4
    # Plus two 3-hop paths to test additive multi-hop sums:
    #   Path A: 0 -> 1(deg=100) -> 5(deg=2) -> 6  (sum degs = 102)
    #   Path B: 0 -> 2(deg=15)  -> 3(deg=15) -> 6 (sum degs = 30)
    # Notice:
    #   - under '0'/'none': both cost 0.0 -> lexicographical node_indices breaks tie: [0, 1, 5, 6] FIRST!
    #   - under 'log': log2(100)+log2(2) = 7.6439 vs 2*log2(15) = 7.8138 -> [0, 1, 5, 6] STILL wins!
    #   - under '0.5'/'sqrt': sqrt(101)+sqrt(3) = 11.7819 vs 2*sqrt(16) = 8.0 -> [0, 2, 3, 6] WINS!
    #   - under '1.0'/'ra': 101+3 = 104.0 vs 16+16 = 32.0 -> [0, 2, 3, 6] WINS decisively!
    edges = [
        (0, 1, 0, STRICT),
        (1, 5, 0, STRICT),
        (5, 6, 0, STRICT),
        (0, 2, 0, STRICT),
        (2, 3, 0, STRICT),
        (3, 6, 0, STRICT),
    ]
    overrides = {1: (100, 100), 5: (2, 2), 2: (15, 15), 3: (15, 15)}
    with _build_csr_con(7, edges, extra_degree_override=overrides) as con:
        for alias in ("0", "none"):
            res = _run_both(con, 0, 6, hub_penalty_mode=alias)
            assert [p["node_indices"] for p in res] == [[0, 1, 5, 6], [0, 2, 3, 6]]
            assert res[0]["path_weight"] == 0.0 and res[1]["path_weight"] == 0.0

        res_log = _run_both(con, 0, 6, hub_penalty_mode="log")
        assert [p["node_indices"] for p in res_log] == [[0, 1, 5, 6], [0, 2, 3, 6]]
        assert math.isclose(res_log[0]["path_weight"], math.log2(100) + math.log2(2), rel_tol=1e-12)
        assert math.isclose(res_log[1]["path_weight"], 2 * math.log2(15), rel_tol=1e-12)

        for alias in ("0.5", "sqrt"):
            res = _run_both(con, 0, 6, hub_penalty_mode=alias)
            assert [p["node_indices"] for p in res] == [[0, 2, 3, 6], [0, 1, 5, 6]]
            assert math.isclose(res[0]["path_weight"], 2 * math.sqrt(16.0), rel_tol=1e-12)
            assert math.isclose(res[1]["path_weight"], math.sqrt(101.0) + math.sqrt(3.0), rel_tol=1e-12)

        for alias in ("1.0", "ra"):
            res = _run_both(con, 0, 6, hub_penalty_mode=alias)
            assert [p["node_indices"] for p in res] == [[0, 2, 3, 6], [0, 1, 5, 6]]
            assert math.isclose(res[0]["path_weight"], 32.0, rel_tol=1e-12)
            assert math.isclose(res[1]["path_weight"], 104.0, rel_tol=1e-12)

        # Invalid mode AND NULL mode raise cleanly in both Python and SQL.
        with pytest.raises(ValueError, match="Unsupported hub_penalty_mode"):
            eg.find_shortest_paths(con, f"org:{0:016x}", f"org:{6:016x}", hub_penalty_mode="bogus")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="Unsupported hub_penalty_mode"):
            eg.find_shortest_paths(con, f"org:{0:016x}", f"org:{6:016x}", hub_penalty_mode=None)  # type: ignore[arg-type]
        with pytest.raises(duckdb.Error, match="Unsupported hub_penalty_mode"):
            con.execute(
                "SELECT * FROM six_degrees(?, ?, hub_penalty_mode := 'bogus')",
                [f"org:{0:016x}", f"org:{6:016x}"],
            ).fetchall()
        with pytest.raises(duckdb.Error, match="Unsupported hub_penalty_mode"):
            con.execute(
                "SELECT * FROM six_degrees(?, ?, hub_penalty_mode := NULL)",
                [f"org:{0:016x}", f"org:{6:016x}"],
            ).fetchall()


def test_load_csr_index_and_sql_fail_closed_on_bit7_and_defense_in_depth_conflict_mask() -> None:
    """P1-2: load_csr_index and sql/six_degrees.sql both fail closed on reserved bit 7 (128)
    and never traverse edges carrying conflict/quarantine bits (4|8|16) even if link bits are forged."""
    edges = [(0, 1, 0, STRICT), (1, 2, 0, STRICT)]
    with _build_csr_con(3, edges) as con:
        # 1. Defense-in-depth (flags & 156) = 0: forged link+conflict edge (97 | 16 = 113) is NEVER traversed!
        con.execute("UPDATE graph_topology SET flags = 113::UTINYINT WHERE src_idx = 0 AND dst_idx = 1")
        assert _run_both(con, 0, 2, include_assumed_open=False) == []
        assert _run_both(con, 0, 2, include_assumed_open=True) == []

        # 2. Reserved bit 7 (128 | 97 = 225) fails closed in BOTH load_csr_index AND six_degrees SQL!
        con.execute("UPDATE graph_topology SET flags = 225::UTINYINT WHERE src_idx = 0 AND dst_idx = 1")
        with pytest.raises(ValueError, match="reserved bit7"):
            eg.load_csr_index(con)
        with pytest.raises(ValueError, match="reserved bit7"):
            eg.find_shortest_paths(con, f"org:{0:016x}", f"org:{2:016x}")
        with pytest.raises(duckdb.Error, match="reserved bit7"):
            con.execute(
                "SELECT * FROM six_degrees(?, ?)",
                [f"org:{0:016x}", f"org:{2:016x}"],
            ).fetchall()


def test_edge_balanced_frontier_uses_effective_strict_degree_not_raw_adj_degree() -> None:
    """In strict mode, node 0 has 1 strict edge + 400 assumed_open edges (adj_deg=401, strict_deg=1)
    while node 3 has 80 strict edges (adj_deg=80, strict_deg=80). Edge-Balanced BiBFS must expand
    from node 0 FIRST (f_work=1 < b_work=80) rather than expanding node 3's 80 strict leaves."""
    # Chain: 0 -> 1 -> 2 -> 3 (all STRICT)
    # 0 also has 400 ASSUMED edges to nodes 4..403
    # 3 also has 80 STRICT edges to nodes 404..483
    edges = [
        (0, 1, 0, STRICT),
        (1, 2, 0, STRICT),
        (2, 3, 0, STRICT),
        *[(0, i, 1, ASSUMED) for i in range(4, 404)],
        *[(3, i, 2, STRICT) for i in range(404, 484)],
    ]
    with _build_csr_con(484, edges) as con:
        idx = eg.load_csr_index(con)
        assert idx.adj_deg_mv[0] == 401 and idx.strict_deg_mv[0] == 1
        assert idx.adj_deg_mv[3] == 81 and idx.strict_deg_mv[3] == 81
        res = _run_both(con, 0, 3, include_assumed_open=False, hub_penalty_mode="1.0")
        assert len(res) == 1
        assert res[0]["node_indices"] == [0, 1, 2, 3]


def test_randomized_sql_vs_python_parity_across_all_penalty_modes_and_conduits() -> None:
    """Fuzz random graphs with mixed hub_class tags across all 4 hub_penalty_modes for 100% SQL/Python parity."""
    rng = random.Random(20261225)
    flag_choices = [STRICT, STRICT, STRICT, ASSUMED, SRC_CONFLICT, CYC_QUAR, HISTORICAL]
    modes = ("0", "log", "0.5", "1.0")
    conduit_choices = ("none", "none", "none", "none", "daf_conduit", "gov_chamber", "fund_custodian", "registered_agent")

    for trial in range(16):
        n = rng.randint(8, 14)
        m = rng.randint(n, n * 3)
        edges = [(rng.randrange(n), rng.randrange(n), rng.randrange(4), rng.choice(flag_choices)) for _ in range(m)]
        overrides = {rng.randrange(n): (10, 10)} if trial % 2 == 0 else None
        hc_map = {i: rng.choice(conduit_choices) for i in range(n)}
        with _build_csr_con(n, edges, extra_degree_override=overrides, hub_class_override=hc_map) as con:
            for mode in modes:
                s = rng.randrange(n)
                t = rng.randrange(n)
                _run_both(
                    con,
                    s,
                    t,
                    max_hops=rng.choice([2, 4, 6]),
                    include_assumed_open=rng.choice([False, True]),
                    tier1_hub_cap=5,
                    tier2_hub_cap=15,
                    max_paths=rng.choice([1, 3, 5]),
                    hub_penalty_mode=mode,
                )
