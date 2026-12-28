"""Regression tests for the directed SpicyEntities graph (ss-yceh)."""

from __future__ import annotations

import json
from datetime import date
from hashlib import sha256
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import entity_graph as graph
from tests.test_ddk_sidecar import _build_realistic_12_table_export


def _replace(public_dir: Path, name: str, rows: list[dict]) -> None:
    manifest_path = public_dir / "publication.v1.json"
    manifest = json.loads(manifest_path.read_text())
    entry = manifest["tables"][name]
    file = public_dir / entry["path"]
    pq.write_table(pa.Table.from_pylist(rows, schema=pq.read_schema(file)), file)
    entry.update(rows=len(rows), bytes=file.stat().st_size, sha256=sha256(file.read_bytes()).hexdigest())
    manifest_path.write_text(json.dumps(manifest))


def _edge(
    src: int,
    dst: int,
    *,
    current: bool = True,
    disputed: bool = False,
    assumed_open: bool = False,
    kind: str = "ultimate_parent",
    system: str = "sam",
    asserter: str = "usaspending:recipient-profile",
) -> dict:
    return {
        "relationship_key": f"{system}:{src}|{kind}|{system}:{dst}",
        "relationship_type": kind,
        "as_of": date(2026, 12, 7),
        "subject_kind": "organization",
        "subject_entity_id": f"org:{src:016x}",
        "subject_system": system,
        "subject_identifier": str(src),
        "object_kind": "organization",
        "object_entity_id": f"org:{dst:016x}",
        "object_system": system,
        "object_identifier": str(dst),
        "valid_from": date(2026, 1, 1),
        "valid_through": None if current else date(2026, 10, 1),
        "asserted_by": asserter,
        "is_current": current,
        "conflict": disputed,
        "assumed_open": assumed_open,
        "episode_count": 1,
        "audience": "publishable",
    }


def test_graph_quarantines_only_cyclic_parent_edges_and_keeps_every_assertion(tmp_path: Path) -> None:
    root, manifest = _build_realistic_12_table_export(tmp_path)
    orgs = [{"org_id": f"org:{i:016x}", "audience": "publishable"} for i in range(1, 13)]
    _replace(root, "organizations", orgs)
    edges = [
        _edge(1, 2), _edge(2, 3), _edge(3, 1),  # current three-way loop
        _edge(4, 1), _edge(3, 5),               # incoming and outgoing boundary
        _edge(3, 1, kind="connected_organization"),  # parallel non-hierarchy
        _edge(6, 7, current=False), _edge(7, 6),     # reversal
        _edge(8, 9, current=False), _edge(9, 8, current=False, disputed=True),
        _edge(10, 10), _edge(11, 12, disputed=True),
    ]
    _replace(root, "projected_relationships", list(reversed(edges)))
    output = tmp_path / "graph.duckdb"
    graph.build_graph(root, output)
    with duckdb.connect(str(output), read_only=True, config={"enable_external_access": False}) as con:
        assert con.execute("SELECT lock_sha256 FROM graph_source").fetchone() == (manifest["lockSha256"],)
        assert con.execute("SELECT count(*) FROM entity_facts").fetchone() == (len(edges),)
        assert con.execute("SELECT count(DISTINCT cycle_component), sum(current_cycle), sum(cycle_quarantined)"
                           " FROM entity_facts").fetchone() == (4, 4, 7)
        assert con.execute("SELECT count(*) FROM entity_facts WHERE cycle_quarantined AND NOT conflict").fetchone() == (0,)
        assert con.execute("SELECT count(*) FROM entity_facts WHERE current_cycle AND NOT cycle_quarantined").fetchone() == (0,)
        assert {key for key, in con.execute("SELECT evidence FROM links WHERE network = 'entities'").fetchall()} == {
            edges[i]["relationship_key"] for i in (3, 4, 5, 7)
        }
        assert con.execute("SELECT src, dst, current_cycle, cycle_quarantined FROM links WHERE subject_identifier='7'").fetchone() == (
            "organization:org:0000000000000007", "organization:org:0000000000000006", False, False
        )
        assert con.execute("SELECT neighbors FROM adjacency WHERE src = 'organization:org:0000000000000007'").fetchone() == (
            ["organization:org:0000000000000006"],
        )
        assert not con.execute("SELECT * FROM adjacency WHERE src = 'organization:org:0000000000000006'").fetchall()
        # A CSR reader must recover all directed edges and their original attributes,
        # including parallel assertions and nodes without outgoing edges.
        nodes = con.execute("SELECT node, edge_start, edge_end FROM csr_nodes ORDER BY node_index").fetchall()
        csr = con.execute("SELECT dst_index, evidence, is_current, source_conflict FROM csr_edges ORDER BY edge_index").fetchall()
        assert nodes[0][1] == 0 and nodes[-1][2] == len(csr) == len(edges)
        assert [row[1] for row in nodes[1:]] == [row[2] for row in nodes[:-1]]
        assert {
            (node, nodes[dst][0], key, current, conflict)
            for node, start, end in nodes for dst, key, current, conflict in csr[start:end]
        } == {
            ("organization:" + e["subject_entity_id"], "organization:" + e["object_entity_id"],
             e["relationship_key"], e["is_current"], e["conflict"]) for e in edges
        }
    with pytest.raises(FileExistsError):
        graph.build_graph(root, output)


def test_tarjan_is_iterative_and_handles_nested_cycles_and_cross_edges() -> None:
    n = 5000
    edges = {i: [i + 1] for i in range(n)}
    edges[n] = [n - 2]
    edges[4].append(2)
    edges[n - 1].append(n - 2)
    assert graph._components(edges) == {2: 2, 3: 2, 4: 2, n - 2: n - 2, n - 1: n - 2, n: n - 2}


def test_acyclic_release_and_failed_refresh_leave_prior_graph_intact(tmp_path: Path) -> None:
    root, manifest = _build_realistic_12_table_export(tmp_path)
    prior = tmp_path / "prior.duckdb"
    graph.build_graph(root, prior)
    with duckdb.connect(str(prior), read_only=True) as con:
        assert con.execute("SELECT kind, cycle_component FROM links").fetchall() == [("committee_member", None)]
    target = tmp_path / "next.duckdb"
    (root / manifest["tables"]["projected_relationships"]["path"]).write_bytes(b"changed")
    with pytest.raises(ValueError, match="does not match its pin"):
        graph.build_graph(root, target)
    assert not target.exists() and prior.exists()


@pytest.mark.parametrize(("changes", "error"), [
    ({"audience": "internal_evidence_only"}, "non-publishable"),
    ({"relationship_key": _edge(1, 3)["relationship_key"]}, "directed source identifiers"),
    ({"subject_entity_id": "org:9999999999999999"}, "outside public"),
    ({"relationship_type": "individual_contribution"}, "forbidden or unregistered"),
    ({"relationship_type": "former_insider_role_of"}, "forbidden or unregistered"),
    ({"conflict": None}, "explicit boolean"),
    ({"is_current": None}, "explicit boolean"),
    ({"assumed_open": None}, "explicit boolean"),
    ({"as_of": date(2025, 12, 7)}, "one as_of"),
    ({"relationship_key": _edge(1, 2)["relationship_key"]}, "unique relationship"),
])
def test_graph_refuses_inconsistent_release(tmp_path: Path, changes: dict, error: str) -> None:
    root, _ = _build_realistic_12_table_export(tmp_path)
    _replace(root, "projected_relationships", [_edge(1, 2), _edge(2, 1) | changes])
    with pytest.raises(ValueError, match=error):
        graph.build_graph(root, tmp_path / "graph.duckdb")
    assert not (tmp_path / "graph.duckdb").exists()


def test_graph_preserves_assumed_open_sec_links_with_certainty_and_strict_view(tmp_path: Path) -> None:
    """S1a: links retains public SEC assumed_open edges with explicit certainty='assumed_open',
    while strict_links and query_links(include_assumed_open=False) offer an opt-in strict subset."""
    root, _ = _build_realistic_12_table_export(tmp_path)
    orgs = [{"org_id": f"org:{i:016x}", "audience": "publishable"} for i in range(1, 5)]
    _replace(root, "organizations", orgs)
    edges = [
        _edge(1, 2, kind="ultimate_parent", assumed_open=False),
        _edge(2, 3, kind="director_of", system="sec", asserter="sec:forms345", assumed_open=True),
        _edge(3, 4, kind="ten_percent_owner_of", system="sec", asserter="sec:forms345", assumed_open=True),
        _edge(4, 1, kind="officer_of", system="sec", asserter="sec:forms345", current=False, assumed_open=False),
    ]
    _replace(root, "projected_relationships", edges)
    output = tmp_path / "graph.duckdb"
    graph.build_graph(root, output)
    with duckdb.connect(str(output), read_only=True, config={"enable_external_access": False}) as con:
        rows = con.execute("SELECT kind, certainty, assumed_open FROM links ORDER BY kind").fetchall()
        assert rows == [
            ("director_of", "assumed_open", True),
            ("ten_percent_owner_of", "assumed_open", True),
            ("ultimate_parent", "verified_current", False),
        ]
        strict = con.execute("SELECT kind, certainty FROM strict_links ORDER BY kind").fetchall()
        assert strict == [("ultimate_parent", "verified_current")]
        all_links = graph.query_links(con)
        assert [(r["kind"], r["certainty"]) for r in sorted(all_links, key=lambda r: str(r["kind"]))] == [
            ("director_of", "assumed_open"),
            ("ten_percent_owner_of", "assumed_open"),
            ("ultimate_parent", "verified_current"),
        ]
        strict_only = graph.query_links(con, include_assumed_open=False)
        assert [(r["kind"], r["certainty"]) for r in strict_only] == [("ultimate_parent", "verified_current")]
        sec_only = graph.query_links(con, include_assumed_open=True, kind="director_of")
        assert [(r["kind"], r["certainty"]) for r in sec_only] == [("director_of", "assumed_open")]
        assert graph.query_links(con, include_assumed_open=False, kind="director_of") == []


def test_unobserved_day_cannot_create_cycle_or_competition(tmp_path: Path) -> None:
    """Port commit 7e3bdc8 regression into entity_graph DuckDB views, CSR bitmask, and Six-Degrees.

    Fixture:
      - a -> b (historical / unobserved-gap, is_current=False)
      - b -> a (current, is_current=True)
      - a -> d (current, is_current=True)
    Overall all-time SCC marks {a->b, b->a}, quarantining historical a->b (`flags & 8 != 0`),
    while valid current parent edges b->a and a->d MUST remain unquarantined strict_links
    (`current_cycle=False`, `cycle_quarantined=False`, `conflict=False`, `flags & 64 != 0`).
    """
    root, _ = _build_realistic_12_table_export(tmp_path)
    orgs = [
        {"org_id": f"org:{i:016x}", "canonical_name": name, "audience": "publishable"}
        for i, name in ((1, "Org A"), (2, "Org B"), (4, "Org D"))
    ]
    _replace(root, "organizations", orgs)
    edge_ab = _edge(1, 2, current=False, kind="ultimate_parent")
    edge_ba = _edge(2, 1, current=True, kind="ultimate_parent")
    edge_ad = _edge(1, 4, current=True, kind="ultimate_parent")
    _replace(root, "projected_relationships", [edge_ab, edge_ba, edge_ad])

    # 1. Verify DuckDB views (entity_facts, links, strict_links)
    duckdb_out = tmp_path / "graph.duckdb"
    graph.build_graph(root, duckdb_out)
    with duckdb.connect(str(duckdb_out), read_only=True, config={"enable_external_access": False}) as con:
        facts = {
            row[0]: row[1:]
            for row in con.execute(
                """
                SELECT evidence, is_current, cycle_component, current_cycle, cycle_quarantined, conflict
                FROM entity_facts
            """
            ).fetchall()
        }
        # Overall SCC marks {a->b, b->a} with the same cycle_component; a->d has NULL cycle_component.
        ab_comp = facts[edge_ab["relationship_key"]][1]
        ba_comp = facts[edge_ba["relationship_key"]][1]
        ad_comp = facts[edge_ad["relationship_key"]][1]
        assert ab_comp is not None and ab_comp == ba_comp
        assert ad_comp is None

        # Historical a->b is quarantined; current b->a and a->d are NOT quarantined or conflicted.
        assert facts[edge_ab["relationship_key"]] == (False, ab_comp, False, True, True)
        assert facts[edge_ba["relationship_key"]] == (True, ba_comp, False, False, False)
        assert facts[edge_ad["relationship_key"]] == (True, None, False, False, False)

        link_keys = {k for k, in con.execute("SELECT evidence FROM links").fetchall()}
        strict_keys = {k for k, in con.execute("SELECT evidence FROM strict_links").fetchall()}
        assert link_keys == strict_keys == {edge_ba["relationship_key"], edge_ad["relationship_key"]}

    # 2. Verify CSR Parquet flags bitmask AND Six-Degrees BiBFS (SQL + Python parity)
    csr_dir = tmp_path / "csr"
    meta = graph.export_csr_parquet(root, csr_dir)
    assert meta["topology"]["rows"] == 3
    assert meta["topology"]["cycle_quarantined_edges"] == 1
    assert meta["topology"]["strict_link_edges"] == 2

    nodes_tbl = pq.read_table(csr_dir / "graph_nodes.parquet")
    topo_tbl = pq.read_table(csr_dir / "graph_topology.parquet")
    with duckdb.connect(":memory:", config={"enable_external_access": False}) as con:
        con.register("graph_nodes", nodes_tbl)
        con.register("graph_topology", topo_tbl)
        edge_flags = {
            (s, d): flg
            for s, d, flg in con.execute(
                """
                SELECT sn.entity_id, dn.entity_id, t.flags
                FROM graph_topology t
                JOIN graph_nodes sn ON sn.node_idx = t.src_idx
                JOIN graph_nodes dn ON dn.node_idx = t.dst_idx
            """
            ).fetchall()
        }
        org_a = f"org:{1:016x}"
        org_b = f"org:{2:016x}"
        org_d = f"org:{4:016x}"

        # a->b: cycle_quarantined (bit3=8) + conflict (bit4=16), NOT link/strict_link
        f_ab = edge_flags[(org_a, org_b)]
        assert (f_ab & graph.FLAG_CYCLE_QUARANTINED) != 0
        assert (f_ab & graph.FLAG_CONFLICT) != 0
        assert (f_ab & graph.FLAG_IS_LINK) == 0
        assert (f_ab & graph.FLAG_IS_STRICT_LINK) == 0

        # b->a and a->d: valid current strict_links (bit0|bit5|bit6), NOT quarantined or conflicted
        for pair in ((org_b, org_a), (org_a, org_d)):
            flg = edge_flags[pair]
            assert (flg & graph.FLAG_CYCLE_QUARANTINED) == 0
            assert (flg & graph.FLAG_CONFLICT) == 0
            assert (flg & graph.FLAG_IS_LINK) != 0
            assert (flg & graph.FLAG_IS_STRICT_LINK) != 0

        # Six-Degrees MUST traverse b -> a -> d via valid current strict_links (never a->b)
        graph.register_six_degrees_macro(con)
        sql_paths = con.execute("SELECT * FROM six_degrees(?, ?)", [org_b, org_d]).fetchall()
        py_paths = graph.find_shortest_paths(con, org_b, org_d)
        assert len(sql_paths) == len(py_paths) == 1
        assert py_paths[0]["tier"] == 1
        assert py_paths[0]["hops"] == 2
        assert py_paths[0]["entity_ids"] == [org_b, org_a, org_d]
        assert py_paths[0]["edge_dirs"] == [1, 1]
        assert list(sql_paths[0][3]) == py_paths[0]["node_indices"]
        assert list(sql_paths[0][4]) == py_paths[0]["edge_indices"]
        assert list(sql_paths[0][5]) == py_paths[0]["edge_dirs"]


def test_export_csr_parquet_schema_bitmask_metadata_and_degrees(tmp_path: Path) -> None:
    root, manifest = _build_realistic_12_table_export(tmp_path)
    people = [
        {"person_id": f"person:{1:016x}", "canonical_name": "Jane Legislator", "audience": "publishable"},
    ]
    orgs = [
        {"org_id": f"org:{i:016x}", "canonical_name": f"Org {i}", "audience": "publishable"}
        for i in range(1, 7)
    ]
    _replace(root, "people", people)
    _replace(root, "organizations", orgs)
    person_edge = {
        "relationship_key": "bioguide:P1|committee_member|sam:1",
        "relationship_type": "committee_member",
        "as_of": date(2026, 12, 7),
        "subject_kind": "person",
        "subject_entity_id": f"person:{1:016x}",
        "subject_system": "bioguide",
        "subject_identifier": "P1",
        "object_kind": "organization",
        "object_entity_id": f"org:{1:016x}",
        "object_system": "sam",
        "object_identifier": "1",
        "valid_from": date(2025, 1, 3),
        "valid_through": None,
        "asserted_by": "congress:committee-membership",
        "is_current": True,
        "conflict": False,
        "assumed_open": False,
        "episode_count": 2,
        "audience": "publishable",
    }
    edges = [
        person_edge,
        _edge(1, 2, kind="director_of", system="sec", asserter="sec:forms345", assumed_open=True),
        _edge(2, 3, kind="ultimate_parent", current=True, disputed=True),
        _edge(3, 4, kind="ultimate_parent", current=True),
        _edge(4, 3, kind="ultimate_parent", current=True),  # current 2-cycle with 3->4
        _edge(5, 6, kind="connected_organization", current=False),
    ]
    _replace(root, "projected_relationships", edges)

    csr_dir = tmp_path / "csr_out"
    res = graph.export_csr_parquet(root, csr_dir)
    topo_path = csr_dir / "graph_topology.parquet"
    nodes_path = csr_dir / "graph_nodes.parquet"
    assert Path(res["topology"]["path"]) == topo_path.resolve()
    assert Path(res["nodes"]["path"]) == nodes_path.resolve()

    topo_schema = pq.read_schema(topo_path)
    nodes_schema = pq.read_schema(nodes_path)
    assert topo_schema.remove_metadata() == graph.GRAPH_TOPOLOGY_SCHEMA
    assert nodes_schema.remove_metadata() == graph.GRAPH_NODES_SCHEMA

    meta = {k.decode(): v.decode() for k, v in topo_schema.metadata.items()}
    assert meta["spicyentities.graph_schema_version"] == "2"
    assert meta["spicyentities.csr_version"] == "2"
    assert meta["spicyentities.csr_ordering"] == "current_first"
    assert meta["spicyentities.csr_scope"] == "full"
    assert meta["spicyentities.csr_node_count"] == "7"
    assert meta["spicyentities.csr_edge_count"] == str(len(edges))
    assert meta["spicyentities.release_id"] == manifest["releaseId"]
    assert meta["spicyentities.lock_sha256"] == manifest["lockSha256"]
    assert meta["spicyentities.as_of"] == "2026-12-07"
    assert json.loads(meta["spicyentities.rel_type_vocab"]) == [
        "committee_member",
        "connected_organization",
        "director_of",
        "ultimate_parent",
    ]
    assert json.loads(meta["spicyentities.parent_predicates"]) == list(graph.PARENT_PREDICATES)
    assert json.loads(meta["spicyentities.ownership_scc_predicates"]) == list(graph.OWNERSHIP_SCC_PREDICATES)
    assert len(graph.PARENT_PREDICATES) == 11
    assert len(graph.OWNERSHIP_SCC_PREDICATES) == 15
    assert "bank_holding_subsidiary_of" in graph.PARENT_PREDICATES
    assert "telecom_holding_subsidiary_of" in graph.PARENT_PREDICATES
    assert "bank_holding_parent_of" not in graph.PARENT_PREDICATES
    assert "telecom_holding_parent_of" not in graph.PARENT_PREDICATES

    topo = pq.read_table(topo_path)
    nodes = pq.read_table(nodes_path)
    assert topo.num_rows == len(edges)
    assert nodes.num_rows == 7  # 1 person + 6 orgs

    # Check exact CSR offset tiling & sorting
    offsets = nodes["out_offset"].to_pylist()
    out_degs = nodes["out_degree"].to_pylist()
    assert offsets[0] == 0
    for i in range(len(offsets) - 1):
        assert offsets[i] + out_degs[i] == offsets[i + 1]
    assert offsets[-1] + out_degs[-1] == topo.num_rows

    # Check person vs organization entity_kind + canonical_name + strict/link degrees
    node_rows = {r["entity_id"]: r for r in nodes.to_pylist()}
    assert node_rows[f"person:{1:016x}"]["entity_kind"] == 0
    assert node_rows[f"person:{1:016x}"]["canonical_name"] == "Jane Legislator"
    assert node_rows[f"person:{1:016x}"]["strict_degree"] == 1
    assert node_rows[f"person:{1:016x}"]["link_degree"] == 1
    # org 1 has 1 strict incoming (person->org1) + 1 assumed_open outgoing (org1->org2)
    assert node_rows[f"org:{1:016x}"]["entity_kind"] == 1
    assert node_rows[f"org:{1:016x}"]["strict_degree"] == 1
    assert node_rows[f"org:{1:016x}"]["link_degree"] == 2
    # org 3 & 4 have only disputed/cyclic edges -> 0 link_degree and 0 strict_degree
    assert node_rows[f"org:{3:016x}"]["link_degree"] == 0
    assert node_rows[f"org:{4:016x}"]["strict_degree"] == 0

    # Verify bitmask validator rejects malformed flag combinations
    for bad_flag in (16, 4, 8, 32, 33, 64, 99, 128):
        with pytest.raises(ValueError, match="Bitmask invariant|reserved bit7"):
            graph._validate_topology_flags(pa.array([bad_flag], type=pa.uint8()))

    # Refuse exporting inside REPO_ROOT
    with pytest.raises(ValueError, match="outside the source repository"):
        graph.export_csr_parquet(root, graph.REPO_ROOT / "bad-csr-out")


def test_export_csr_parquet_handles_empty_relationships(tmp_path: Path) -> None:
    root, _ = _build_realistic_12_table_export(tmp_path)
    _replace(root, "projected_relationships", [])
    csr_dir = tmp_path / "empty_csr"
    res = graph.export_csr_parquet(root, csr_dir)
    assert res["topology"]["rows"] == 0
    assert res["nodes"]["rows"] == 0
    assert res["rel_type_vocab"] == []
    assert pq.read_table(csr_dir / "graph_topology.parquet").schema.remove_metadata() == graph.GRAPH_TOPOLOGY_SCHEMA
    assert pq.read_table(csr_dir / "graph_nodes.parquet").schema.remove_metadata() == graph.GRAPH_NODES_SCHEMA


def _build_v2_multipart_export(root: Path) -> tuple[Path, Path, dict]:
    """Convert a realistic v1 export into a multi-part `publication.v2.json` fixture."""
    v1_root, v1_manifest = _build_realistic_12_table_export(root / "v1_src")
    orgs = [
        {"org_id": f"org:{i:016x}", "canonical_name": f"Org {i}", "org_kind": "federal_agency" if i <= 2 else "corporation", "audience": "publishable"}
        for i in range(1, 6)
    ]
    _replace(v1_root, "organizations", orgs)
    edges = [
        _edge(1, 2, kind="ultimate_parent"),
        _edge(2, 3, kind="ultimate_parent"),
        _edge(3, 4, kind="connected_organization"),
        _edge(4, 5, kind="director_of", system="sec", asserter="sec:forms345", assumed_open=True),
    ]
    _replace(v1_root, "projected_relationships", edges)

    v2_root = root / "v2_export"
    prefix = v1_manifest["prefix"]
    rel_dir = v2_root / prefix
    rel_dir.mkdir(parents=True, exist_ok=True)

    # Read schemas from v1
    people_tbl = pq.read_table(v1_root / v1_manifest["tables"]["people"]["path"])
    orgs_tbl = pq.read_table(v1_root / v1_manifest["tables"]["organizations"]["path"])
    rels_tbl = pq.read_table(v1_root / v1_manifest["tables"]["projected_relationships"]["path"])

    def write_part(rel_path: str, table: pa.Table, part_id: str, pvals: dict[str, str]) -> dict:
        dest = v2_root / rel_path
        dest.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(table, dest)
        raw = dest.read_bytes()
        return {
            "partId": part_id,
            "partitionValues": pvals,
            "path": rel_path,
            "url": f"https://data.spicygov.ai/spicyentities/{rel_path}",
            "sha256": sha256(raw).hexdigest(),
            "bytes": len(raw),
            "rows": table.num_rows,
            "rowGroups": 1,
        }

    # People: 1 part
    p_part = write_part(f"{prefix}/people.parquet", people_tbl, "single", {})
    # Organizations: 2 sharded parts by (org_kind, shard_bucket)
    org_parts = [
        write_part(
            f"{prefix}/organizations/org_kind=federal_agency/shard_bucket=00/part-00.parquet",
            orgs_tbl.slice(0, 2),
            "org_kind=federal_agency/shard_bucket=00",
            {"org_kind": "federal_agency", "shard_bucket": "00"},
        ),
        write_part(
            f"{prefix}/organizations/org_kind=corporation/shard_bucket=00/part-01.parquet",
            orgs_tbl.slice(2, 3),
            "org_kind=corporation/shard_bucket=00",
            {"org_kind": "corporation", "shard_bucket": "00"},
        ),
    ]
    # Projected relationships: 3 sharded parts across relationship_type and shard_bucket
    rel_parts = [
        write_part(
            f"{prefix}/projected_relationships/relationship_type=ultimate_parent/shard_bucket=00/part-00.parquet",
            rels_tbl.slice(0, 1),
            "relationship_type=ultimate_parent/shard_bucket=00",
            {"relationship_type": "ultimate_parent", "shard_bucket": "00"},
        ),
        write_part(
            f"{prefix}/projected_relationships/relationship_type=ultimate_parent/shard_bucket=01/part-01.parquet",
            rels_tbl.slice(1, 1),
            "relationship_type=ultimate_parent/shard_bucket=01",
            {"relationship_type": "ultimate_parent", "shard_bucket": "01"},
        ),
        write_part(
            f"{prefix}/projected_relationships/relationship_type=other/shard_bucket=00/part-02.parquet",
            rels_tbl.slice(2, 2),
            "relationship_type=other/shard_bucket=00",
            {"relationship_type": "other", "shard_bucket": "00"},
        ),
    ]

    v2_manifest = {
        "schemaVersion": "spicyentities.publication.v2",
        "releaseId": v1_manifest["releaseId"],
        "lockSha256": v1_manifest["lockSha256"],
        "publishedAt": v1_manifest["publishedAt"],
        "baseUrl": v1_manifest["baseUrl"],
        "prefix": prefix,
        "privacyAudit": v1_manifest["privacyAudit"],
        "tables": {
            "people": {
                "audience": "publishable",
                "rows": people_tbl.num_rows,
                "bytes": p_part["bytes"],
                "partitionKeys": [],
                "path": p_part["path"],
                "sha256": p_part["sha256"],
                "parts": [p_part],
            },
            "organizations": {
                "audience": "publishable",
                "rows": orgs_tbl.num_rows,
                "bytes": sum(p["bytes"] for p in org_parts),
                "partitionKeys": ["org_kind", "shard_bucket"],
                "parts": org_parts,
            },
            "projected_relationships": {
                "audience": "publishable",
                "rows": rels_tbl.num_rows,
                "bytes": sum(p["bytes"] for p in rel_parts),
                "partitionKeys": ["relationship_type", "shard_bucket"],
                "parts": rel_parts,
            },
        },
    }
    (v2_root / "publication.v2.json").write_text(json.dumps(v2_manifest, indent=2), encoding="utf-8")
    return v1_root, v2_root, v2_manifest


def test_publication_v2_multipart_parts_build_and_csr_export(tmp_path: Path) -> None:
    v1_root, v2_root, v2_manifest = _build_v2_multipart_export(tmp_path)
    # Build DuckDB sidecar from v2 multi-part release
    db_out = tmp_path / "v2.duckdb"
    graph.build_graph(v2_root, db_out)
    with duckdb.connect(str(db_out), read_only=True, config={"enable_external_access": False}) as con:
        assert con.execute("SELECT lock_sha256 FROM graph_source").fetchone() == (v2_manifest["lockSha256"],)
        assert con.execute("SELECT count(*) FROM entity_facts").fetchone() == (4,)
        assert con.execute("SELECT count(*) FROM links").fetchone() == (4,)
        assert con.execute("SELECT count(*) FROM strict_links").fetchone() == (3,)

    # Export CSR Parquet from v2 multi-part release & compare with v1 source export
    csr_v2 = tmp_path / "csr_v2"
    csr_v1 = tmp_path / "csr_v1"
    res_v2 = graph.export_csr_parquet(v2_root, csr_v2)
    res_v1 = graph.export_csr_parquet(v1_root, csr_v1)
    assert res_v2["topology"]["sha256"] == res_v1["topology"]["sha256"]
    assert res_v2["nodes"]["sha256"] == res_v1["nodes"]["sha256"]
    assert pq.read_table(csr_v2 / "graph_topology.parquet").equals(pq.read_table(csr_v1 / "graph_topology.parquet"))
    assert pq.read_table(csr_v2 / "graph_nodes.parquet").equals(pq.read_table(csr_v1 / "graph_nodes.parquet"))
    assert res_v2["topology"]["strict_link_edges"] == 3
    assert res_v2["topology"]["link_edges"] == 4


def test_publication_v2_fail_closed_validation(tmp_path: Path) -> None:
    def fresh_v2(name: str) -> tuple[Path, dict]:
        sub = tmp_path / name
        sub.mkdir()
        _, v2_r, man = _build_v2_multipart_export(sub)
        return v2_r, man

    # 1. Privacy audit missing/false
    v2_root, m = fresh_v2("bad_audit")
    m["privacyAudit"]["passed"] = False
    (v2_root / "publication.v2.json").write_text(json.dumps(m))
    with pytest.raises(ValueError, match="privacyAudit.passed"):
        graph.export_csr_parquet(v2_root, tmp_path / "out_audit")

    # 2. Forbidden internal table listed in manifest
    v2_root, m = fresh_v2("forbidden_tbl")
    m["tables"]["review_queue"] = m["tables"]["people"]
    (v2_root / "publication.v2.json").write_text(json.dumps(m))
    with pytest.raises(ValueError, match="forbidden internal table"):
        graph.export_csr_parquet(v2_root, tmp_path / "out_forbidden")

    # 3. Duplicate partitionValues across parts[]
    v2_root, m = fresh_v2("dup_pvals")
    m["tables"]["projected_relationships"]["parts"][1]["partitionValues"] = dict(
        m["tables"]["projected_relationships"]["parts"][0]["partitionValues"]
    )
    (v2_root / "publication.v2.json").write_text(json.dumps(m))
    with pytest.raises(ValueError, match="duplicate partitionValues"):
        graph.export_csr_parquet(v2_root, tmp_path / "out_dup")

    # 4. Path traversal in part path
    v2_root, m = fresh_v2("traversal")
    m["tables"]["people"]["parts"][0]["path"] = "../escape.parquet"
    (v2_root / "publication.v2.json").write_text(json.dumps(m))
    with pytest.raises(ValueError, match="invalid path segment"):
        graph.export_csr_parquet(v2_root, tmp_path / "out_trav")

    # 5. Sum of part rows != table rows
    v2_root, m = fresh_v2("bad_sum_rows")
    m["tables"]["projected_relationships"]["rows"] += 1
    (v2_root / "publication.v2.json").write_text(json.dumps(m))
    with pytest.raises(ValueError, match="sum of part rows"):
        graph.export_csr_parquet(v2_root, tmp_path / "out_rows")

    # 6. Tampered bytes in part #2 (SHA-256 mismatch)
    v2_root, m = fresh_v2("tampered_part2")
    part2_path = v2_root / m["tables"]["projected_relationships"]["parts"][1]["path"]
    part2_path.write_bytes(part2_path.read_bytes() + b"x")
    with pytest.raises(ValueError, match="does not match its pin"):
        graph.export_csr_parquet(v2_root, tmp_path / "out_tamper")

    # 7. Non-publishable row hidden inside part #2 (with updated pin!)
    v2_root, m = fresh_v2("internal_row_part2")
    part2 = m["tables"]["projected_relationships"]["parts"][1]
    part2_path = v2_root / part2["path"]
    tbl = pq.read_table(part2_path)
    bad_rows = tbl.to_pylist()
    bad_rows[0]["audience"] = "internal_evidence_only"
    pq.write_table(pa.Table.from_pylist(bad_rows, schema=tbl.schema), part2_path)
    raw = part2_path.read_bytes()
    old_bytes = part2["bytes"]
    part2["bytes"] = len(raw)
    part2["sha256"] = sha256(raw).hexdigest()
    m["tables"]["projected_relationships"]["bytes"] += len(raw) - old_bytes
    (v2_root / "publication.v2.json").write_text(json.dumps(m))
    with pytest.raises(ValueError, match="non-publishable row"):
        graph.export_csr_parquet(v2_root, tmp_path / "out_internal")

    # 8. Symlinked publication.v2.json escaping public_dir
    v2_root, m = fresh_v2("symlink_manifest")
    external_manifest = tmp_path / "external_publication.v2.json"
    external_manifest.write_text(json.dumps(m))
    (v2_root / "publication.v2.json").unlink()
    (v2_root / "publication.v2.json").symlink_to(external_manifest)
    with pytest.raises(ValueError, match="escapes public_dir"):
        graph.export_csr_parquet(v2_root, tmp_path / "out_symlink")

    # 9. Duplicate partId across parts[]
    v2_root, m = fresh_v2("dup_part_id")
    m["tables"]["projected_relationships"]["parts"][1]["partId"] = (
        m["tables"]["projected_relationships"]["parts"][0]["partId"]
    )
    (v2_root / "publication.v2.json").write_text(json.dumps(m))
    with pytest.raises(ValueError, match="duplicate partId"):
        graph.export_csr_parquet(v2_root, tmp_path / "out_dup_pid")

    # 10. Duplicate path across parts[]
    v2_root, m = fresh_v2("dup_path")
    m["tables"]["projected_relationships"]["parts"][1]["path"] = (
        m["tables"]["projected_relationships"]["parts"][0]["path"]
    )
    (v2_root / "publication.v2.json").write_text(json.dumps(m))
    with pytest.raises(ValueError, match="duplicate path"):
        graph.export_csr_parquet(v2_root, tmp_path / "out_dup_path")

    # 11. partitionValues keys mismatching declared partitionKeys
    v2_root, m = fresh_v2("bad_pkey_match")
    m["tables"]["projected_relationships"]["parts"][0]["partitionValues"] = {
        "relationship_type": "ultimate_parent"
    }
    (v2_root / "publication.v2.json").write_text(json.dumps(m))
    with pytest.raises(ValueError, match="partitionValues keys"):
        graph.export_csr_parquet(v2_root, tmp_path / "out_bad_pkey")


def test_cli_legacy_and_subcommands(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _, v2_root, _ = _build_v2_multipart_export(tmp_path)

    # 1. Legacy `--public-dir ... --output ...`
    legacy_db = tmp_path / "legacy.duckdb"
    graph.main(["--public-dir", str(v2_root), "--output", str(legacy_db)])
    assert legacy_db.is_file()

    # 2. Subcommand `build-duckdb`
    sub_db = tmp_path / "sub.duckdb"
    graph.main(["build-duckdb", "--public-dir", str(v2_root), "--output", str(sub_db)])
    assert sub_db.is_file()

    # 3. Subcommand `export-csr`
    csr_dir = tmp_path / "cli_csr"
    graph.main(["export-csr", "--public-dir", str(v2_root), "--output-dir", str(csr_dir)])
    export_payload = json.loads(capsys.readouterr().out)
    assert export_payload["topology"]["rows"] == 4
    assert (csr_dir / "graph_topology.parquet").is_file()
    assert (csr_dir / "graph_nodes.parquet").is_file()

    # 4. Subcommand `shortest-path` (Python BiBFS AND --use-sql parity)
    src = f"org:{1:016x}"
    dst = f"org:{4:016x}"
    graph.main(["shortest-path", "--csr-dir", str(csr_dir), "--src", src, "--dst", dst])
    py_out = json.loads(capsys.readouterr().out)
    graph.main(["shortest-path", "--csr-dir", str(csr_dir), "--src", src, "--dst", dst, "--use-sql"])
    sql_out = json.loads(capsys.readouterr().out)
    assert len(py_out["paths"]) == len(sql_out["paths"]) == 1
    assert py_out["paths"][0]["hops"] == sql_out["paths"][0]["hops"] == 3
    assert py_out["paths"][0]["node_indices"] == sql_out["paths"][0]["node_indices"]
    assert py_out["paths"][0]["edge_indices"] == sql_out["paths"][0]["edge_indices"]
    assert py_out["paths"][0]["edge_dirs"] == sql_out["paths"][0]["edge_dirs"]


def test_csr_cache_invalidates_when_graph_nodes_entity_id_changes(tmp_path: Path) -> None:
    """Blind-review P1 regression: mutating graph_nodes.entity_id (keeping node_idx & degrees identical)
    MUST invalidate load_csr_index(con) cache and return the new entity_ids."""
    _, v2_root, _ = _build_v2_multipart_export(tmp_path)
    csr_dir = tmp_path / "csr_cache_inv"
    graph.export_csr_parquet(v2_root, csr_dir)

    nodes_tbl = pq.read_table(csr_dir / "graph_nodes.parquet")
    topo_tbl = pq.read_table(csr_dir / "graph_topology.parquet")
    src_old = f"org:{1:016x}"
    dst_old = f"org:{4:016x}"
    src_new = f"org:{101:016x}"
    dst_new = f"org:{104:016x}"

    con = duckdb.connect(":memory:", config={"threads": 2, "enable_external_access": False})
    try:
        con.register("graph_nodes", nodes_tbl)
        con.register("graph_topology", topo_tbl)
        idx1 = graph.load_csr_index(con)
        paths1 = graph.find_shortest_paths(con, src_old, dst_old, max_hops=6)
        assert len(paths1) == 1 and paths1[0]["entity_ids"][0] == src_old and paths1[0]["entity_ids"][-1] == dst_old

        # Replace entity_id values while keeping node_idx, strict_degree, link_degree identical!
        renamed_eids = [
            src_new if eid == src_old else (dst_new if eid == dst_old else eid)
            for eid in nodes_tbl["entity_id"].to_pylist()
        ]
        eid_col_idx = nodes_tbl.schema.get_field_index("entity_id")
        nodes_tbl2 = nodes_tbl.set_column(eid_col_idx, "entity_id", pa.array(renamed_eids, type=pa.string()))
        con.register("graph_nodes", nodes_tbl2)

        idx2 = graph.load_csr_index(con)
        assert idx2 is not idx1
        assert idx2.signature != idx1.signature
        assert graph.find_shortest_paths(con, src_old, dst_old, max_hops=6) == []
        paths2 = graph.find_shortest_paths(con, src_new, dst_new, max_hops=6)
        assert len(paths2) == 1 and paths2[0]["entity_ids"][0] == src_new and paths2[0]["entity_ids"][-1] == dst_new
    finally:
        con.close()


def test_ci_invariant_every_guard_relationship_type_maps_to_explicit_disjoint_6_family() -> None:
    """CI gate: 100% of guards.RELATIONSHIP_TYPES (all 99) explicitly map into one of 6 pairwise-disjoint families."""
    from spicyentities import guards

    assert graph.RELATIONSHIP_FAMILIES == (
        "lobbying_fara",
        "boards_leadership",
        "ownership_control",
        "grants_payments",
        "sanctions_exclusions",
        "revolving_door_hearings",
    )
    assert set(graph._FAMILY_PREDICATES) == set(graph.RELATIONSHIP_FAMILIES)

    # All 6 family predicate sets must be strictly pairwise disjoint.
    seen: dict[str, str] = {}
    for fam in graph.RELATIONSHIP_FAMILIES:
        for pred in graph._FAMILY_PREDICATES[fam]:
            assert pred not in seen, f"Duplicate predicate {pred!r} in {seen[pred]!r} and {fam!r}"
            seen[pred] = fam

    # Every single registered guards.RELATIONSHIP_TYPES predicate must be explicitly listed.
    assert len(guards.RELATIONSHIP_TYPES) == 102
    for pred in sorted(guards.RELATIONSHIP_TYPES):
        fam = graph.classify_relationship_family(pred)
        assert fam is not None, f"Unmapped guards.RELATIONSHIP_TYPES predicate: {pred!r}"
        assert fam in graph.RELATIONSHIP_FAMILIES
        assert pred in graph._FAMILY_PREDICATES[fam], (
            f"Predicate {pred!r} relied on substring fallback instead of explicit _FAMILY_PREDICATES[{fam!r}]"
        )

    # Verify exact 5 grant/payment predicates moved OUT of ownership_control INTO grants_payments.
    moved = (
        "granted_to",
        "paid_vendor",
        "pharma_payment_to_hospital",
        "manufactures_covered_drug",
        "election_vendor_paid_by",
    )
    for pred in moved:
        assert graph.classify_relationship_family(pred) == "grants_payments"
        assert pred not in graph._FAMILY_PREDICATES["ownership_control"]

    # Verify all 12 locked seed-v73 predicates (with user-approved *_subsidiary_of renames).
    expected_v73 = {
        "bank_holding_subsidiary_of": "ownership_control",
        "telecom_holding_subsidiary_of": "ownership_control",
        "broadcast_licensee_of": "ownership_control",
        "nuclear_licensee_of": "ownership_control",
        "utility_interlock_director_of": "boards_leadership",
        "fed_reserve_director_of": "boards_leadership",
        "university_president_of": "boards_leadership",
        "audited_by": "boards_leadership",
        "plan_service_provider_for": "boards_leadership",
        "union_persuader_for": "lobbying_fara",
        "faca_committee_member_of": "revolving_door_hearings",
        "enforcement_action_against": "sanctions_exclusions",
    }
    for pred, expected_fam in expected_v73.items():
        assert graph.classify_relationship_family(pred) == expected_fam

    # No ambiguous 'grant'/'payment'/'vendor' substring fallback!
    for ambiguous in ("custom_grant_award", "mystery_payment_link", "other_vendor_contract"):
        assert graph.classify_relationship_family(ambiguous) is None


def test_graph_nodes_drops_redundant_node_column_by_default_and_reduces_bytes(tmp_path: Path) -> None:
    """ss-f48a: full graph_nodes.parquet omits redundant 'node' column by default (-25%+ bytes) while preserving opt-in legacy schema."""
    root, _ = _build_realistic_12_table_export(tmp_path)
    n_orgs = 3_000
    # Use realistic high-entropy 16-hex entity IDs matching production ledger hashes (not compressible sequential integers).
    org_ids = [f"org:{sha256(f'entity-{i}'.encode()).hexdigest()[:16]}" for i in range(n_orgs)]
    orgs = [
        {
            "org_id": eid,
            "canonical_name": f"Civic Organization {i:04d}",
            "org_kind": "corporation",
            "audience": "publishable",
        }
        for i, eid in enumerate(org_ids)
    ]
    edges = [
        {
            **_edge(i + 1, i + 2),
            "subject_entity_id": org_ids[i],
            "object_entity_id": org_ids[i + 1],
        }
        for i in range(n_orgs - 1)
    ]
    _replace(root, "organizations", orgs)
    _replace(root, "projected_relationships", edges)

    # 1. Default export drops redundant 'node' column (9-column GRAPH_NODES_SCHEMA).
    lean_dir = tmp_path / "csr_lean"
    lean_res = graph.export_csr_parquet(root, lean_dir)
    lean_nodes = pq.read_table(lean_dir / "graph_nodes.parquet")
    lean_topo = pq.read_table(lean_dir / "graph_topology.parquet")
    assert lean_nodes.schema.remove_metadata() == graph.GRAPH_NODES_SCHEMA
    assert "node" not in lean_nodes.column_names
    v_lean = graph.validate_csr_directory(lean_dir / "graph_nodes.parquet", lean_dir / "graph_topology.parquet")
    assert v_lean["schema"] == "full"
    assert v_lean["nodes"] == n_orgs

    # Verify BiBFS and six_degrees SQL macro operate identically without 'node' column!
    with duckdb.connect(":memory:", config={"enable_external_access": False}) as con:
        con.register("graph_nodes", lean_nodes)
        con.register("graph_topology", lean_topo)
        paths = graph.find_shortest_paths(con, org_ids[0], org_ids[3], max_hops=5)
        assert len(paths) == 1
        assert paths[0]["hops"] == 3
        graph.register_six_degrees_macro(con)
        sql_rows = con.execute(
            "SELECT hops FROM six_degrees(?, ?, max_hops := 5)",
            [org_ids[0], org_ids[3]],
        ).fetchall()
        assert sql_rows == [(3,)]

    # 2. Explicit opt-in drop_redundant_node_column=False preserves 10-column GRAPH_NODES_LEGACY_SCHEMA.
    legacy_dir = tmp_path / "csr_legacy"
    legacy_res = graph.export_csr_parquet(root, legacy_dir, drop_redundant_node_column=False)
    legacy_nodes = pq.read_table(legacy_dir / "graph_nodes.parquet")
    assert legacy_nodes.schema.remove_metadata() == graph.GRAPH_NODES_LEGACY_SCHEMA
    assert "node" in legacy_nodes.column_names
    v_legacy = graph.validate_csr_directory(legacy_dir / "graph_nodes.parquet", legacy_dir / "graph_topology.parquet")
    assert v_legacy["schema"] == "full"

    # 3. Measure exact byte reduction from dropping redundant 'node' column.
    lean_bytes = lean_res["nodes"]["bytes"]
    legacy_bytes = legacy_res["nodes"]["bytes"]
    reduction_pct = (legacy_bytes - lean_bytes) / legacy_bytes * 100.0
    assert lean_bytes < legacy_bytes
    assert reduction_pct >= 25.0, (
        f"Expected >= 25% graph_nodes byte reduction, got {reduction_pct:.1f}% ({legacy_bytes} -> {lean_bytes})"
    )

    # 4. Strict bool validation on drop_redundant_node_column.
    with pytest.raises(ValueError, match="drop_redundant_node_column must be a bool"):
        graph.export_csr_parquet(root, tmp_path / "csr_bad", drop_redundant_node_column="yes")  # type: ignore[arg-type]


