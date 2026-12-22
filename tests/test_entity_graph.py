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
