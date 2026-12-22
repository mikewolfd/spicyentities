"""Build the directed entity network from a local SpicyEntities public export (ss-yceh).

`links` is the current, undisputed graph (including E5 `assumed_open` SEC roles labeled via
`certainty`). `strict_links` is the opt-in view excluding `assumed_open` inferences.
`entity_facts` retains the complete evidence, including historical and disputed assertions.
The views share the same compressed sparse row (CSR) tables. Never infer a reverse assertion.
"""

from __future__ import annotations

import argparse
import os
import tempfile
from collections import defaultdict
from hashlib import sha256
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from . import ddk_sidecar, publish_public
from .guards import _sql_key
from .paths import REPO_ROOT

# Child -> parent. Register new ownership predicates here so cycles spanning
# multiple sources are caught together. Other relationships can be reciprocal.
PARENT_PREDICATES = ("ultimate_parent",)


def _public_table(entry: ddk_sidecar.ValidatedPublicTable, columns: list[str] | None = None) -> pa.Table:
    """Verify only the public inputs we consume, decoding the same bytes we hash."""
    if entry.local_path is None:
        raise FileNotFoundError(f"Missing local public table {entry.table_name}")
    data = entry.local_path.read_bytes()
    if len(data) != entry.size or sha256(data).hexdigest() != entry.sha256:
        raise ValueError(f"{entry.table_name}: public file does not match its pin")
    table = pq.ParquetFile(pa.BufferReader(data)).read(columns=columns)
    if table.num_rows != entry.rows:
        raise ValueError(f"{entry.table_name}: row count differs from publication")
    if table["audience"].null_count or pc.any(pc.not_equal(table["audience"], "publishable")).as_py():
        raise ValueError(f"{entry.table_name}: non-publishable row")
    return table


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
    """Audit all assertions and the as-of graph separately, including disputed rows."""
    parents = con.execute("""
        SELECT edge_index, src_index, dst_index, is_current FROM numbered
        WHERE kind IN (SELECT unnest(?))
    """, [list(PARENT_PREDICATES)]).fetchall()
    all_edges = defaultdict(list)
    current_edges = defaultdict(list)
    for _, src, dst, current in parents:
        all_edges[src].append(dst)
        if current:
            current_edges[src].append(dst)
    overall = _components(all_edges)
    active = _components(current_edges)

    flags = []
    for edge, src, dst, current in parents:
        # Boundary edges into and out of cyclic components are still sound.
        if src not in overall or overall[src] != overall.get(dst):
            continue
        current_cycle = current and src in active and active[src] == active.get(dst)
        flags.append({"edge_index": edge, "cycle_component": overall[src], "current_cycle": current_cycle})
    return pa.Table.from_pylist(
        flags,
        schema=pa.schema([("edge_index", pa.int64()), ("cycle_component", pa.int64()), ("current_cycle", pa.bool_())]),
    )


def _write_graph(con: duckdb.DuckDBPyConnection, publication: ddk_sidecar.ValidatedPublication) -> None:
    entry = publication.tables["projected_relationships"]
    facts = _public_table(entry)
    violations = publish_public._relationship_statutory_violations(facts, entry.table_name)
    if violations:
        raise ValueError("\n".join(violations))
    for flag in ("is_current", "conflict", "assumed_open"):
        if not pa.types.is_boolean(facts[flag].type) or facts[flag].null_count:
            raise ValueError(f"Expected explicit boolean {flag} on every relationship")
    con.register("projected", facts)
    con.register("people", _public_table(publication.tables["people"], ["person_id", "audience"]))
    con.register("organizations", _public_table(publication.tables["organizations"], ["org_id", "audience"]))
    if con.execute("""
        SELECT count(DISTINCT relationship_key) <> count(*) OR count(as_of) <> count(*)
            OR count(DISTINCT as_of) > 1 OR count(nullif(trim(relationship_key), '')) <> count(*)
        FROM projected
    """).fetchone()[0]:
        raise ValueError("Expected unique relationship keys and one as_of date")
    if con.execute(f"""
        SELECT 1 FROM projected
        WHERE relationship_key IS DISTINCT FROM ({_sql_key()}) LIMIT 1
    """).fetchone():
        raise ValueError("Relationship evidence disagrees with directed source identifiers")
    con.execute("""
        CREATE TEMP TABLE endpoints AS
        SELECT row_number() OVER (ORDER BY node) - 1 AS node_index, node FROM (
            SELECT subject_kind || ':' || subject_entity_id AS node FROM projected
            UNION
            SELECT object_kind || ':' || object_entity_id FROM projected
        )
    """)
    if con.execute("""
        SELECT node FROM endpoints ANTI JOIN (
            SELECT 'person:' || person_id AS node FROM people
            UNION ALL SELECT 'organization:' || org_id FROM organizations
        ) USING(node) LIMIT 1
    """).fetchone():
        raise ValueError("Relationship endpoint outside public people and organizations")
    con.execute("""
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
    """)
    con.register("cycles", _cycle_edges(con))
    con.execute("""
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
    """)
    if con.execute("SELECT count(*) FROM entity_facts").fetchone()[0] != entry.rows:
        raise ValueError("Graph lost or duplicated a relationship")
    con.execute("""
        CREATE TABLE graph_source AS
        SELECT ? AS release_id, ? AS lock_sha256, ? AS relationships_sha256, ? AS parent_predicates
    """, [publication.release_id, publication.lock_sha256, entry.sha256, list(PARENT_PREDICATES)])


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
    publication = ddk_sidecar.load_publication_manifest(public_dir=public_dir, verify_local_export=False)
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as work:
        staged = Path(work) / "graph.duckdb"
        with duckdb.connect(str(staged), config={"threads": 2, "enable_external_access": False}) as con:
            _write_graph(con, publication)
        os.link(staged, output)  # Install only a complete database and never replace another build.


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--public-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    build_graph(args.public_dir, args.output)


if __name__ == "__main__":
    main()
