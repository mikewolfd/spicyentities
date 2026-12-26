"""Comprehensive tests for csr-v2 current-first ordering, lean active CSR, hub_class,
Dead-End #33 sentinel validation, 6-family shards, and v73 RefSpec guards/predicates."""

from __future__ import annotations

from datetime import date, datetime
import json
from pathlib import Path
import re

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities import entity_graph as graph
from spicyentities import guards
from spicyentities.rulings import PUBLIC_FEDERAL_RECORDS
from tests.test_ddk_sidecar import _build_realistic_12_table_export
from tests.test_entity_graph import _edge, _replace


def test_csr_v2_current_first_ordering_active_csr_encoding_and_6_family_shards(tmp_path: Path) -> None:
    """Verify csr-v2 current-first edge ordering, lean active CSR (sorted strictly by entity_id ASC,
    no `node` col, no dictionary encoding on entity_id/canonical_name), and all 6 family shards."""
    root, manifest = _build_realistic_12_table_export(tmp_path)
    people = [
        {"person_id": f"person:{1:016x}", "canonical_name": "Ada Senator", "audience": "publishable"},
        {"person_id": f"person:{2:016x}", "canonical_name": "Inactive Person", "audience": "publishable"},
    ]
    # Deliberately mix org IDs so entity_id ASC differs from node ('organization:org:...' vs 'person:person:...')
    orgs = [
        {"org_id": f"org:{i:016x}", "canonical_name": f"Org {i}", "org_kind": "corporation", "audience": "publishable"}
        for i in range(1, 9)
    ]
    _replace(root, "people", people)
    _replace(root, "organizations", orgs)

    person_active = {
        "relationship_key": "bioguide:P1|committee_member|sam:1",
        "relationship_type": "committee_member",
        "as_of": date(2026, 12, 25),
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
        "asserted_by": "congress:committee-assignments",
        "is_current": True,
        "conflict": False,
        "assumed_open": False,
        "episode_count": 1,
        "audience": "publishable",
    }
    person_inactive = {
        "relationship_key": "bioguide:P2|committee_member|sam:8",
        "relationship_type": "committee_member",
        "as_of": date(2026, 12, 25),
        "subject_kind": "person",
        "subject_entity_id": f"person:{2:016x}",
        "subject_system": "bioguide",
        "subject_identifier": "P2",
        "object_kind": "organization",
        "object_entity_id": f"org:{8:016x}",
        "object_system": "sam",
        "object_identifier": "8",
        "valid_from": date(2020, 1, 1),
        "valid_through": date(2021, 1, 1),
        "asserted_by": "congress:committee-assignments",
        "is_current": False,
        "conflict": False,
        "assumed_open": False,
        "episode_count": 1,
        "audience": "publishable",
    }
    # Give org:1 BOTH historical/disputed edges to LOWER dst IDs AND active edges to HIGHER dst IDs
    # to prove current-first ordering puts (flags & 32) != 0 strictly BEFORE (flags & 32) == 0!
    edges = [
        person_active,
        person_inactive,
        _edge(1, 2, kind="ultimate_parent", current=False),                        # historical (flags & 32 == 0)
        _edge(1, 3, kind="ultimate_parent", current=True, disputed=True),          # conflicted (flags & 32 == 0)
        _edge(1, 4, kind="bank_holding_subsidiary_of", current=True),              # active ownership_control
        _edge(1, 5, kind="granted_to", current=True),                              # active grants_payments
        _edge(1, 6, kind="enforcement_action_against", current=True),              # active sanctions_exclusions
        _edge(4, 5, kind="union_persuader_for", current=True),                     # active lobbying_fara
        _edge(5, 6, kind="audited_by", current=True),                              # active boards_leadership
        _edge(6, 7, kind="paid_vendor", current=True, assumed_open=True),          # active link (assumed_open)
    ]
    for e in edges:
        e["as_of"] = date(2026, 12, 25)
    _replace(root, "projected_relationships", edges)

    csr_dir = tmp_path / "csr_v2_out"
    res = graph.export_csr_parquet(root, csr_dir, emit_active_csr=True)

    assert res["schema_version"] == "2"
    assert res["csr_version"] == "2"
    assert res["csr_ordering"] == "current_first"

    # 1. Verify full CSR current-first ordering and sentinel validation.
    full_nodes_path = csr_dir / "graph_nodes.parquet"
    full_topo_path = csr_dir / "graph_topology.parquet"
    v_full = graph.validate_csr_directory(full_nodes_path, full_topo_path)
    assert v_full["schema"] == "full"
    assert v_full["csr_version"] == "2"
    assert v_full["csr_scope"] == "full"

    full_nodes = pq.read_table(full_nodes_path)
    full_topo = pq.read_table(full_topo_path)
    assert full_nodes.schema.remove_metadata() == graph.GRAPH_NODES_SCHEMA
    assert "node" not in full_nodes.column_names  # ss-f48a: redundant 'node' column retired by default

    # For org:1, its outgoing slice in full_topo MUST list active links BEFORE historical/disputed edges.
    org1_row = next(r for r in full_nodes.to_pylist() if r["entity_id"] == f"org:{1:016x}")
    org1_edges = full_topo.slice(org1_row["out_offset"], org1_row["out_degree"]).to_pylist()
    org1_is_link = [(r["flags"] & graph.FLAG_IS_LINK) != 0 for r in org1_edges]
    assert org1_is_link == [True, True, True, False, False], f"Expected active-first slice, got {org1_is_link}"

    # 2. Verify all 6 canonical family shards (including grants_payments separated from ownership_control).
    assert set(res["family_shards"]) == set(graph.RELATIONSHIP_FAMILIES)
    assert res["family_shards"]["grants_payments"]["rows"] == 2  # granted_to + paid_vendor
    assert res["family_shards"]["ownership_control"]["rows"] == 3  # 2 ultimate_parent + bank_holding_subsidiary_of
    assert res["family_shards"]["sanctions_exclusions"]["rows"] == 1
    assert res["family_shards"]["lobbying_fara"]["rows"] == 1
    assert res["family_shards"]["boards_leadership"]["rows"] == 1
    assert res["family_shards"]["revolving_door_hearings"]["rows"] == 2
    for fam, info in res["family_shards"].items():
        fpath = Path(info["path"])
        assert fpath.is_file()
        ftbl = pq.read_table(fpath)
        fmeta = ftbl.schema.metadata or {}
        assert fmeta[b"spicyentities.csr_version"] == b"2"
        assert fmeta[b"spicyentities.csr_ordering"] == b"current_first"
        assert fmeta[b"spicyentities.csr_scope"] == f"family:{fam}".encode("utf-8")
        assert fmeta[b"spicyentities.csr_edge_count"] == str(ftbl.num_rows).encode("utf-8")
        assert fmeta[b"spicyentities.relationship_family"] == fam.encode("utf-8")

    # 3. Verify lean Active CSR (`graph_nodes_active.parquet` & `graph_topology_active.parquet`).
    assert "active" in res
    act_nodes_path = csr_dir / "graph_nodes_active.parquet"
    act_topo_path = csr_dir / "graph_topology_active.parquet"
    assert Path(res["active"]["nodes"]["path"]) == act_nodes_path.resolve()
    assert Path(res["active"]["topology"]["path"]) == act_topo_path.resolve()
    assert res["active"]["nodes"]["rel_path"] == "graph_nodes_active.parquet"
    assert res["active"]["topology"]["rel_path"] == "graph_topology_active.parquet"

    v_act = graph.validate_csr_directory(act_nodes_path, act_topo_path)
    assert v_act["schema"] == "active"
    assert v_act["csr_version"] == "2"
    assert v_act["csr_scope"] == "active"

    act_nodes = pq.read_table(act_nodes_path)
    act_topo = pq.read_table(act_topo_path)
    assert act_nodes.schema.remove_metadata() == graph.GRAPH_NODES_ACTIVE_SCHEMA
    assert "node" not in act_nodes.column_names
    assert "current_out_degree" in act_nodes.column_names
    assert "hub_class" in act_nodes.column_names

    # Inactive entities (person:2, org:2, org:3, org:8) MUST be excluded from active CSR!
    act_eids = act_nodes["entity_id"].to_pylist()
    assert act_eids == sorted(act_eids)  # strictly sorted entity_id ASC!
    assert len(act_eids) == len(set(act_eids))
    assert f"person:{2:016x}" not in act_eids
    assert f"org:{2:016x}" not in act_eids
    assert f"org:{3:016x}" not in act_eids
    assert f"org:{8:016x}" not in act_eids
    assert set(act_eids) == {
        f"org:{1:016x}",
        f"org:{4:016x}",
        f"org:{5:016x}",
        f"org:{6:016x}",
        f"org:{7:016x}",
        f"person:{1:016x}",
    }
    assert act_topo.num_rows == 7  # 10 total - 1 historical person - 1 historical org - 1 disputed org
    for row in act_nodes.to_pylist():
        assert row["current_out_degree"] == row["out_degree"]
        assert row["link_degree"] > 0
        assert row["hub_class"] in graph.HUB_CLASSES

    # Verify Parquet physical encodings on graph_nodes_active.parquet:
    # NEVER dictionary-encode entity_id or canonical_name; DELTA_BINARY_PACKED on node_idx & out_offset!
    pf = pq.ParquetFile(act_nodes_path)
    rg0 = pf.metadata.row_group(0)
    col_encodings = {
        rg0.column(i).path_in_schema: set(rg0.column(i).encodings)
        for i in range(rg0.num_columns)
    }
    for no_dict_col in ("entity_id", "canonical_name"):
        assert not (col_encodings[no_dict_col] & {"RLE_DICTIONARY", "PLAIN_DICTIONARY"}), (
            f"{no_dict_col} must NEVER be dictionary-encoded, got {col_encodings[no_dict_col]}"
        )
    assert "DELTA_BINARY_PACKED" in col_encodings["node_idx"]
    assert "DELTA_BINARY_PACKED" in col_encodings["out_offset"]

    # 4. Verify active CSR works identically for Python & SQL across all 4 hub_penalty_modes!
    with duckdb.connect(":memory:", config={"enable_external_access": False}) as con:
        con.register("graph_nodes", act_nodes)
        con.register("graph_topology", act_topo)
        graph.register_six_degrees_macro(con)
        for mode in ("0", "log", "0.5", "1.0"):
            py_p = graph.find_shortest_paths(con, f"person:{1:016x}", f"org:{6:016x}", hub_penalty_mode=mode)
            sql_p = con.execute(
                "SELECT tier, hops, path_weight, node_indices, edge_indices, edge_dirs, conduit_hop_count, conduit_hub_classes "
                "FROM six_degrees(?, ?, hub_penalty_mode := ?)",
                [f"person:{1:016x}", f"org:{6:016x}", mode],
            ).fetchall()
            assert len(py_p) == len(sql_p) >= 1
            assert py_p[0]["node_indices"] == list(sql_p[0][3])

    # 5. Verify CLI `--active --hub-penalty-mode ra` emits identical JSON for Python and `--use-sql`.
    import io
    from contextlib import redirect_stdout

    buf_py = io.StringIO()
    with redirect_stdout(buf_py):
        graph.main(
            [
                "shortest-path",
                "--csr-dir",
                str(csr_dir),
                "--active",
                "--src",
                f"person:{1:016x}",
                "--dst",
                f"org:{6:016x}",
                "--hub-penalty-mode",
                "ra",
            ]
        )
    buf_sql = io.StringIO()
    with redirect_stdout(buf_sql):
        graph.main(
            [
                "shortest-path",
                "--csr-dir",
                str(csr_dir),
                "--active",
                "--src",
                f"person:{1:016x}",
                "--dst",
                f"org:{6:016x}",
                "--hub-penalty-mode",
                "ra",
                "--use-sql",
            ]
        )
    assert json.loads(buf_py.getvalue()) == json.loads(buf_sql.getvalue())

    # 6. Verify default emit_active_csr=False omits active artifacts cleanly.
    csr_no_act = tmp_path / "csr_no_active"
    res_no_act = graph.export_csr_parquet(root, csr_no_act)
    assert "active" not in res_no_act
    assert not (csr_no_act / "graph_nodes_active.parquet").exists()
    assert not (csr_no_act / "graph_topology_active.parquet").exists()


def test_export_csr_parquet_empty_active_graph_when_all_edges_historical(tmp_path: Path) -> None:
    root, _ = _build_realistic_12_table_export(tmp_path)
    orgs = [{"org_id": f"org:{i:016x}", "canonical_name": f"Org {i}", "audience": "publishable"} for i in (1, 2)]
    _replace(root, "organizations", orgs)
    _replace(root, "projected_relationships", [_edge(1, 2, current=False)])

    csr_dir = tmp_path / "csr_hist_only"
    res = graph.export_csr_parquet(root, csr_dir, emit_active_csr=True)
    assert res["nodes"]["rows"] == 2
    assert res["topology"]["rows"] == 1
    assert res["active"]["nodes"]["rows"] == 0
    assert res["active"]["topology"]["rows"] == 0
    assert graph.validate_csr_directory(
        csr_dir / "graph_nodes_active.parquet",
        csr_dir / "graph_topology_active.parquet",
    )["nodes"] == 0


def test_validate_csr_directory_fail_closed_dead_end_33_corruptions(tmp_path: Path) -> None:
    """Dead-End #33 negative suite: every structural, sentinel, ordering, enum, flag, and symlink corruption fails closed."""
    root, _ = _build_realistic_12_table_export(tmp_path)
    orgs = [{"org_id": f"org:{i:016x}", "canonical_name": f"Org {i}", "audience": "publishable"} for i in range(1, 5)]
    _replace(root, "organizations", orgs)
    _replace(
        root,
        "projected_relationships",
        [
            _edge(1, 2, current=True),
            _edge(1, 3, current=False),
            _edge(2, 4, current=True),
        ],
    )
    csr_dir = tmp_path / "csr_valid"
    graph.export_csr_parquet(root, csr_dir, emit_active_csr=True)
    act_nodes = pq.read_table(csr_dir / "graph_nodes_active.parquet")
    act_topo = pq.read_table(csr_dir / "graph_topology_active.parquet")
    full_nodes = pq.read_table(csr_dir / "graph_nodes.parquet")
    full_topo = pq.read_table(csr_dir / "graph_topology.parquet")

    # 1. Symlink refusal on file paths
    sym_nodes = tmp_path / "sym_nodes.parquet"
    sym_nodes.symlink_to(csr_dir / "graph_nodes_active.parquet")
    with pytest.raises(ValueError, match="Refusing symlink"):
        graph.validate_csr_directory(sym_nodes, csr_dir / "graph_topology_active.parquet")
    sym_topo = tmp_path / "sym_topo.parquet"
    sym_topo.symlink_to(csr_dir / "graph_topology_active.parquet")
    with pytest.raises(ValueError, match="Refusing symlink"):
        graph.validate_csr_directory(csr_dir / "graph_nodes_active.parquet", sym_topo)

    # 2. Fake blank sentinel row (node_idx = N, entity_id = "") MUST fail closed!
    blank_row = {
        "node_idx": act_nodes.num_rows,
        "entity_id": "",
        "entity_kind": 1,
        "out_offset": act_topo.num_rows,
        "current_out_degree": 0,
        "out_degree": 0,
        "in_degree": 0,
        "link_degree": 0,
        "strict_degree": 0,
        "hub_class": "none",
        "canonical_name": "",
    }
    bad_sentinel_nodes = pa.concat_tables(
        [act_nodes, pa.Table.from_pylist([blank_row], schema=graph.GRAPH_NODES_ACTIVE_SCHEMA)]
    ).replace_schema_metadata(
        {**(act_nodes.schema.metadata or {}), b"spicyentities.csr_node_count": str(act_nodes.num_rows + 1).encode()}
    )
    bad_sentinel_topo = act_topo.replace_schema_metadata(
        {**(act_topo.schema.metadata or {}), b"spicyentities.csr_node_count": str(act_nodes.num_rows + 1).encode()}
    )
    with pytest.raises(ValueError, match="blank or fake sentinel row"):
        graph.validate_csr_directory(bad_sentinel_nodes, bad_sentinel_topo)

    # 3. Terminal sentinel out_offset[N-1] + out_degree[N-1] != E
    rows = act_nodes.to_pylist()
    rows[-1]["out_degree"] += 1
    bad_term = pa.Table.from_pylist(rows, schema=graph.GRAPH_NODES_ACTIVE_SCHEMA).replace_schema_metadata(
        act_nodes.schema.metadata
    )
    with pytest.raises(ValueError, match="terminal sentinel"):
        graph.validate_csr_directory(bad_term, act_topo)

    # 4. Non-contiguous out_offset[i] + out_degree[i] != out_offset[i+1]
    rows = act_nodes.to_pylist()
    rows[1]["out_offset"] += 1
    bad_gap = pa.Table.from_pylist(rows, schema=graph.GRAPH_NODES_ACTIVE_SCHEMA).replace_schema_metadata(
        act_nodes.schema.metadata
    )
    with pytest.raises(ValueError, match="out_offset"):
        graph.validate_csr_directory(bad_gap, act_topo)

    # 5. csr_edge_count metadata mismatch
    bad_meta_topo = act_topo.replace_schema_metadata(
        {**(act_topo.schema.metadata or {}), b"spicyentities.csr_edge_count": b"999"}
    )
    with pytest.raises(ValueError, match="edge count mismatch"):
        graph.validate_csr_directory(act_nodes, bad_meta_topo)

    # 6. Missing v2 metadata fails when require_v2_metadata=True
    with pytest.raises(ValueError, match="graph_schema_version"):
        graph.validate_csr_directory(act_nodes.replace_schema_metadata({}), act_topo.replace_schema_metadata({}))

    # 7. current_out_degree > out_degree
    rows = act_nodes.to_pylist()
    rows[0]["current_out_degree"] = rows[0]["out_degree"] + 1
    bad_cur = pa.Table.from_pylist(rows, schema=graph.GRAPH_NODES_ACTIVE_SCHEMA).replace_schema_metadata(
        act_nodes.schema.metadata
    )
    with pytest.raises(ValueError, match="current_out_degree"):
        graph.validate_csr_directory(bad_cur, act_topo)

    # 8. current_out_degree prefix/suffix violation (active edge placed inside historical suffix)
    rows = act_nodes.to_pylist()
    rows[0]["current_out_degree"] = 0  # node 0 has 1 active outgoing edge!
    bad_split = pa.Table.from_pylist(rows, schema=graph.GRAPH_NODES_ACTIVE_SCHEMA).replace_schema_metadata(
        act_nodes.schema.metadata
    )
    with pytest.raises(ValueError, match="historical suffix"):
        graph.validate_csr_directory(bad_split, act_topo)

    # 9. Full graph violating current_first ordering (historical before active for same src_idx)
    ft_rows = full_topo.to_pylist()
    # org:1 is node 0 and has [active (flags=97), historical (flags=0)] -> swap them!
    ft_rows[0]["flags"], ft_rows[1]["flags"] = ft_rows[1]["flags"], ft_rows[0]["flags"]
    bad_order_topo = pa.Table.from_pylist(ft_rows, schema=graph.GRAPH_TOPOLOGY_SCHEMA).replace_schema_metadata(
        full_topo.schema.metadata
    )
    with pytest.raises(ValueError, match="current_first"):
        graph.validate_csr_directory(full_nodes, bad_order_topo)

    # 10. Invalid hub_class value
    rows = act_nodes.to_pylist()
    rows[0]["hub_class"] = "super_megahub"
    bad_hc = pa.Table.from_pylist(rows, schema=graph.GRAPH_NODES_ACTIVE_SCHEMA).replace_schema_metadata(
        act_nodes.schema.metadata
    )
    with pytest.raises(ValueError, match="hub_class"):
        graph.validate_csr_directory(bad_hc, act_topo)

    # 11. Active nodes not sorted strictly by entity_id ASC
    rows = act_nodes.to_pylist()
    rows[0]["entity_id"], rows[1]["entity_id"] = rows[1]["entity_id"], rows[0]["entity_id"]
    bad_sort = pa.Table.from_pylist(rows, schema=graph.GRAPH_NODES_ACTIVE_SCHEMA).replace_schema_metadata(
        act_nodes.schema.metadata
    )
    with pytest.raises(ValueError, match="sorted strictly by entity_id ASC"):
        graph.validate_csr_directory(bad_sort, act_topo)

    # 12. Reserved flags bit 7 (128) set
    at_rows = act_topo.to_pylist()
    at_rows[0]["flags"] = 128 | at_rows[0]["flags"]
    bad_bit7 = pa.Table.from_pylist(at_rows, schema=graph.GRAPH_TOPOLOGY_SCHEMA).replace_schema_metadata(
        act_topo.schema.metadata
    )
    with pytest.raises(ValueError, match="reserved bit7"):
        graph.validate_csr_directory(act_nodes, bad_bit7)

    # 13. P1-1: Missing/altered graph_schema_version, csr_version, csr_ordering, or csr_scope under require_v2_metadata=True
    for bad_key, bad_val, match in (
        (b"spicyentities.graph_schema_version", None, "graph_schema_version"),
        (b"spicyentities.graph_schema_version", b"1", "graph_schema_version"),
        (b"spicyentities.csr_version", None, "csr_version"),
        (b"spicyentities.csr_version", b"1", "csr_version"),
        (b"spicyentities.csr_ordering", None, "csr_ordering"),
        (b"spicyentities.csr_ordering", b"unsorted", "csr_ordering"),
        (b"spicyentities.csr_scope", None, "csr_scope"),
        (b"spicyentities.csr_scope", b"active", "csr_scope"),  # mismatched on full schema!
    ):
        fm = dict(full_topo.schema.metadata or {})
        nm = dict(full_nodes.schema.metadata or {})
        if bad_val is None:
            fm.pop(bad_key, None)
            nm.pop(bad_key, None)
        else:
            fm[bad_key] = bad_val
            nm[bad_key] = bad_val
        with pytest.raises(ValueError, match=match):
            graph.validate_csr_directory(
                full_nodes.replace_schema_metadata(nm),
                full_topo.replace_schema_metadata(fm),
                require_v2_metadata=True,
            )

    # 14. P1-1: Inverted [historical, active] edge order on v2 full topology MUST still fail
    # even when spicyentities.csr_ordering is stripped and require_v2_metadata=False!
    fm_no_ord = dict(full_topo.schema.metadata or {})
    nm_no_ord = dict(full_nodes.schema.metadata or {})
    fm_no_ord.pop(b"spicyentities.csr_ordering", None)
    nm_no_ord.pop(b"spicyentities.csr_ordering", None)
    with pytest.raises(ValueError, match="current_first"):
        graph.validate_csr_directory(
            full_nodes.replace_schema_metadata(nm_no_ord),
            bad_order_topo.replace_schema_metadata(fm_no_ord),
            require_v2_metadata=False,
        )

    # 15. P2-3: Active CSR with an isolated link_degree == 0 node fails closed!
    iso_row = {
        "node_idx": act_nodes.num_rows,
        "entity_id": f"org:{999:016x}",
        "entity_kind": 1,
        "out_offset": act_topo.num_rows,
        "current_out_degree": 0,
        "out_degree": 0,
        "in_degree": 0,
        "link_degree": 0,
        "strict_degree": 0,
        "hub_class": "none",
        "canonical_name": "Isolated Org",
    }
    bad_iso_nodes = pa.concat_tables(
        [act_nodes, pa.Table.from_pylist([iso_row], schema=graph.GRAPH_NODES_ACTIVE_SCHEMA)]
    ).replace_schema_metadata(
        {**(act_nodes.schema.metadata or {}), b"spicyentities.csr_node_count": str(act_nodes.num_rows + 1).encode()}
    )
    bad_iso_topo = act_topo.replace_schema_metadata(
        {**(act_topo.schema.metadata or {}), b"spicyentities.csr_node_count": str(act_nodes.num_rows + 1).encode()}
    )
    with pytest.raises(ValueError, match="link_degree > 0"):
        graph.validate_csr_directory(bad_iso_nodes, bad_iso_topo)

    # 16. P1-2: CLI shortest-path validates CSR directory on load (refuses bit-7 AND corrupt sentinel!)
    bad_cli_dir = tmp_path / "bad_cli_bit7"
    bad_cli_dir.mkdir()
    pq.write_table(act_nodes, bad_cli_dir / "graph_nodes_active.parquet")
    pq.write_table(bad_bit7, bad_cli_dir / "graph_topology_active.parquet")
    for extra_args in ([], ["--use-sql"]):
        with pytest.raises(ValueError, match="reserved bit7"):
            graph.main(
                [
                    "shortest-path",
                    "--csr-dir",
                    str(bad_cli_dir),
                    "--active",
                    "--src",
                    f"org:{1:016x}",
                    "--dst",
                    f"org:{2:016x}",
                    *extra_args,
                ]
            )

    bad_cli_sent = tmp_path / "bad_cli_sentinel"
    bad_cli_sent.mkdir()
    pq.write_table(bad_term.replace_schema_metadata({}), bad_cli_sent / "graph_nodes_active.parquet")
    pq.write_table(act_topo.replace_schema_metadata({}), bad_cli_sent / "graph_topology_active.parquet")
    with pytest.raises(ValueError, match="terminal sentinel"):
        graph.main(
            [
                "shortest-path",
                "--csr-dir",
                str(bad_cli_sent),
                "--active",
                "--src",
                f"org:{1:016x}",
                "--dst",
                f"org:{2:016x}",
            ]
        )


def test_classify_hub_class_rules_boundaries_and_priority_order() -> None:
    """Verify exact deterministic hub_class rules and priority order from Contract §2.3B."""
    # Natural persons ALWAYS classify as 'none'.
    assert (
        graph.classify_hub_class(
            entity_kind=0,
            org_kind="legislative_body",
            canonical_name="Schwab Charitable Fund",
            total_degree=100_000,
            link_degree=100_000,
            granted_to_degree=50_000,
            gleif_fund_active_degree=50_000,
            state_corp_mgr_degree=50_000,
        )
        == "none"
    )

    # 1. gov_chamber (>= 500 degree on qualifying org_kind; small agency < 500 stays 'none').
    assert (
        graph.classify_hub_class(
            entity_kind=1, org_kind="federal_agency", canonical_name="OFAC", total_degree=500, link_degree=500
        )
        == "gov_chamber"
    )
    assert (
        graph.classify_hub_class(
            entity_kind=1, org_kind="federal_agency", canonical_name="Small Board", total_degree=499, link_degree=499
        )
        == "none"
    )

    # 2. daf_conduit (DAF name + granted_to >= 500 & ratio >= 0.80, OR granted_to >= 5000).
    assert (
        graph.classify_hub_class(
            entity_kind=1,
            org_kind="irs990_grantor",
            canonical_name="Schwab Charitable Fund",
            total_degree=600,
            link_degree=600,
            granted_to_degree=500,
        )
        == "daf_conduit"
    )
    # Ratio < 0.80 with < 5000 grants -> 'none'
    assert (
        graph.classify_hub_class(
            entity_kind=1,
            org_kind="irs990_grantor",
            canonical_name="Schwab Charitable Fund",
            total_degree=1000,
            link_degree=1000,
            granted_to_degree=500,
        )
        == "none"
    )
    # >= 5000 granted_to on exempt org even without matching regex -> 'daf_conduit'
    assert (
        graph.classify_hub_class(
            entity_kind=1,
            org_kind="irs_exempt_organization",
            canonical_name="Mega Clearinghouse Inc",
            total_degree=5000,
            link_degree=5000,
            granted_to_degree=5000,
        )
        == "daf_conduit"
    )

    # 3. fund_custodian (>= 250 active gleif fund edges & >= 0.75 of link_degree; operating parent stays 'none').
    assert (
        graph.classify_hub_class(
            entity_kind=1,
            org_kind="corporation",
            canonical_name="Custody Bank of Japan, Ltd.",
            total_degree=300,
            link_degree=300,
            gleif_fund_active_degree=250,
        )
        == "fund_custodian"
    )
    assert (
        graph.classify_hub_class(
            entity_kind=1,
            org_kind="corporation",
            canonical_name="Siemens AG",
            total_degree=1000,
            link_degree=1000,
            gleif_fund_active_degree=250,
        )
        == "none"
    )

    # 4. registered_agent (stoplist match + state_corp_mgr >= 100 OR state_registered_entity + total >= 500).
    assert (
        graph.classify_hub_class(
            entity_kind=1,
            org_kind="corporation",
            canonical_name="CT CORPORATION SYSTEM",
            total_degree=100,
            link_degree=100,
            state_corp_mgr_degree=100,
        )
        == "registered_agent"
    )
    assert (
        graph.classify_hub_class(
            entity_kind=1,
            org_kind="state_registered_entity",
            canonical_name="Corporation Service Company",
            total_degree=500,
            link_degree=500,
        )
        == "registered_agent"
    )
    assert (
        graph.classify_hub_class(
            entity_kind=1,
            org_kind="corporation",
            canonical_name="Acme Manufacturing LLC",
            total_degree=200,
            link_degree=200,
            state_corp_mgr_degree=150,
        )
        == "none"
    )

    # Priority: gov_chamber beats daf_conduit / fund_custodian / registered_agent.
    assert (
        graph.classify_hub_class(
            entity_kind=1,
            org_kind="federal_agency",
            canonical_name="CT CORPORATION SYSTEM",
            total_degree=600,
            link_degree=600,
            gleif_fund_active_degree=550,
            state_corp_mgr_degree=200,
        )
        == "gov_chamber"
    )


def test_export_csr_parquet_end_to_end_tags_gov_chamber_and_blocks_in_tier1(tmp_path: Path) -> None:
    """End-to-end check: a federal_agency with >= 500 edges gets hub_class='gov_chamber' in
    graph_nodes_active.parquet and is skipped in Tier 1 while bridged in Tier 2."""
    root, _ = _build_realistic_12_table_export(tmp_path)
    # Node 1 is a federal_agency with 500 outgoing edges to orgs 2..501.
    orgs = [
        {"org_id": f"org:{1:016x}", "canonical_name": "Dept of Testing", "org_kind": "federal_agency", "audience": "publishable"},
        *[
            {"org_id": f"org:{i:016x}", "canonical_name": f"Org {i}", "org_kind": "corporation", "audience": "publishable"}
            for i in range(2, 502)
        ],
    ]
    _replace(root, "organizations", orgs)
    edges = [_edge(1, i, kind="enforcement_action_against") for i in range(2, 502)]
    _replace(root, "projected_relationships", edges)

    csr_dir = tmp_path / "csr_hub_e2e"
    graph.export_csr_parquet(root, csr_dir, emit_active_csr=True)
    act_nodes = pq.read_table(csr_dir / "graph_nodes_active.parquet")
    act_topo = pq.read_table(csr_dir / "graph_topology_active.parquet")
    by_eid = {r["entity_id"]: r for r in act_nodes.to_pylist()}
    assert by_eid[f"org:{1:016x}"]["hub_class"] == "gov_chamber"
    assert by_eid[f"org:{2:016x}"]["hub_class"] == "none"

    with duckdb.connect(":memory:", config={"enable_external_access": False}) as con:
        con.register("graph_nodes", act_nodes)
        con.register("graph_topology", act_topo)
        # org:2 -> org:1(gov_chamber, deg=500) -> org:3: Tier 1 blocks (even with tier1_hub_cap=1000!),
        # so Tier 2 handles it with explicit conduit telemetry!
        paths = graph.find_shortest_paths(
            con, f"org:{2:016x}", f"org:{3:016x}", tier1_hub_cap=1000, tier2_hub_cap=5000
        )
        assert len(paths) == 1
        assert paths[0]["tier"] == 2
        assert paths[0]["conduit_hop_count"] == 1
        assert paths[0]["conduit_hub_classes"] == ["gov_chamber"]


def test_v73_guards_systems_non_merge_keys_and_predicates_integrity() -> None:
    """Verify all 14 v73 RefSpec systems (6 once_per_entity + 8 NON_MERGE_KEY_SYSTEMS) and 12 v73 predicates."""
    expected_v73_systems = {
        "cage": ("cage", "multiple", True, "1ABC9", "bad!"),
        "duns": ("duns", "multiple", True, "123456789", "12345"),
        "fed_rssd": ("fed-rssd", "once_per_entity", False, "1039502", "0"),
        "permid": ("permid", "once_per_entity", False, "4295905573", "123"),
        "qcc": ("qcc", "multiple", True, "Q123456789", "X123456789"),
        "nrc_docket": ("nrc-docket", "multiple", True, "05000247", "99999999"),
        "faa_n_number": ("faa-n-number", "multiple", True, "N12345", "N00000"),
        "fcc_facility_id": ("fcc-facility-id", "multiple", True, "123456", "0"),
        "pcaob_firm_id": ("pcaob-firm-id", "once_per_entity", False, "42", "0"),
        "olms_file_num": ("olms-file-num", "multiple", True, "C-12345", "BAD-XYZ"),
        "faca_committee_id": ("faca-committee-id", "once_per_entity", False, "12345", "0"),
        "ncua_charter": ("ncua-charter", "once_per_entity", False, "5536", "0"),
        "ferc_cid": ("ferc-cid", "once_per_entity", False, "C001234", "X001234"),
        "dol_ebsa_ein_pn": ("dol-ebsa-ein-pn", "multiple", True, "123456789-001", "123456789"),
    }
    once = set(guards.once_per_entity_systems())
    recovery = set(guards.anchor_recovery_systems())
    non_merge = set(guards.NON_MERGE_KEY_SYSTEMS)

    for sys_name, (refspec_stem, mult, is_non_merge, good_val, bad_val) in expected_v73_systems.items():
        assert guards.SYSTEM_DEFINITIONS[sys_name] == refspec_stem
        assert guards.SYSTEM_KINDS[sys_name] == "organization"
        assert sys_name not in guards.PERSON_SYSTEMS
        assert guards.system_multiplicity(sys_name) == mult
        pat = guards.system_pattern(sys_name)
        assert pat is not None and re.fullmatch(pat, good_val), f"{sys_name}: {good_val!r} failed {pat!r}"
        assert not re.fullmatch(pat, bad_val), f"{sys_name}: {bad_val!r} unexpectedly matched {pat!r}"
        if is_non_merge:
            assert sys_name in non_merge
            assert sys_name not in once
            assert sys_name not in recovery
        else:
            assert sys_name not in non_merge
            assert sys_name in once
            assert sys_name in recovery

    # All 12 v73 predicates registered with valid endpoint systems, audience rules, asserters, and locator namespaces.
    all_valid_systems = set(guards.SYSTEM_DEFINITIONS) | set(guards.MENTION_SYSTEMS)
    v73_predicates = (
        "bank_holding_subsidiary_of",
        "telecom_holding_subsidiary_of",
        "broadcast_licensee_of",
        "nuclear_licensee_of",
        "utility_interlock_director_of",
        "fed_reserve_director_of",
        "university_president_of",
        "audited_by",
        "plan_service_provider_for",
        "union_persuader_for",
        "faca_committee_member_of",
        "enforcement_action_against",
    )
    for pred in v73_predicates:
        assert pred in guards.RELATIONSHIP_TYPES
        subjs, objs = guards.RELATIONSHIP_TYPES[pred]
        assert subjs and objs
        for s in (*subjs, *objs):
            assert s in all_valid_systems, f"{pred}: unregistered endpoint system {s!r}"
        assert guards.RELATIONSHIP_AUDIENCE_RULES[pred] == PUBLIC_FEDERAL_RECORDS

    v73_asserters = {
        "fed:nic-relationships": ("fed_nic_relationships", "fed-nic"),
        "fcc:bdc-provider-ids": ("fcc_bdc_providers", "fcc"),
        "fcc:form323-ownership": ("fcc_form323_ownership", "fcc"),
        "nrc:operating-reactors": ("nrc_operating_reactors", "nrc"),
        "ferc:form561-interlocks": ("ferc_form561_interlocks", "ferc"),
        "fed:reserve-bank-directors": ("fed_reserve_directors", "fed"),
        "nces:ipeds-hd": ("ipeds_directory", "ipeds"),
        "pcaob:form-ap": ("pcaob_form_ap", "pcaob"),
        "dol:ebsa-form5500-sch-c": ("dol_form5500_schedule_c", "dol-ebsa"),
        "dol:olms-persuaders": ("dol_olms_persuaders", "dol-olms"),
        "gsa:faca-members": ("gsa_faca_members", "gsa-faca"),
        "federal:agency-enforcement": ("agency_enforcement_actions", "agency-enforcement"),
    }
    for asserter, (tbl_name, ns) in v73_asserters.items():
        assert guards.RELATIONSHIP_ASSERTERS[asserter] == tbl_name
        assert guards.LOCATOR_NAMESPACES[asserter] == ns

    # Cross-source OWNERSHIP_SCC_PREDICATES cycle test with bank_holding_subsidiary_of & telecom_holding_subsidiary_of (child -> parent).
    with duckdb.connect(":memory:") as con:
        con.register(
            "numbered",
            pa.table(
                {
                    "edge_index": [0, 1, 2],
                    "src_index": [0, 1, 2],
                    "dst_index": [1, 2, 0],
                    "kind": ["bank_holding_subsidiary_of", "telecom_holding_subsidiary_of", "gleif_direct_parent"],
                    "is_current": [True, True, True],
                }
            ),
        )
        cyc = graph._cycle_edges(con).to_pylist()
        assert {r["edge_index"]: r["current_cycle"] for r in cyc} == {0: True, 1: True, 2: True}

    # Verify ODCS guard rules compile cleanly without errors.
    rules = guards.entity_resolution_guards()
    assert any(r["name"] == "guard:non-merge-key-positive" for r in rules)
    assert any(r["name"] == "guard:identifier-grammar" for r in rules)


def test_oriented_15_predicate_tarjan_scc_and_exclusions() -> None:
    """ss-mmpu: _cycle_edges normalizes parent_to_child -> (child -> parent) across all 15 SCC
    predicates, catches cross-source cycles, avoids false positives on consistent corroboration,
    and excludes cms_managing_control_of and succession predicates."""
    assert len(graph.OWNERSHIP_SCC_PREDICATES) == 15
    assert len(graph.PARENT_PREDICATES) == 11
    parent_to_child = {
        p for p, o in graph.OWNERSHIP_SCC_ORIENTATION.items() if o == "parent_to_child"
    }
    assert parent_to_child == {
        "cms_direct_owner_of",
        "cms_indirect_owner_of",
        "sec_adv_direct_owner_of",
        "sec_adv_indirect_owner_of",
    }
    for excluded in (
        "cms_managing_control_of",
        "cms_chow_successor_of",
        "ror_successor_of",
        "state_charter_merged_into",
    ):
        assert excluded not in graph.OWNERSHIP_SCC_ORIENTATION

    # Build a synthetic multi-component test fixture:
    # 1. Pure parent_to_child 2-cycle: 0 --cms_direct_owner_of--> 1 AND 1 --cms_indirect_owner_of--> 0
    #    Normalized: 1->0 and 0->1 => LIVE CYCLE (edges 0, 1).
    # 2. Cross-source TRUE cycle (same raw direction, opposite orientations!):
    #    2 --sec_adv_direct_owner_of--> 3 (parent_to_child => 3->2)
    #    2 --gleif_direct_parent--> 3     (child_to_parent => 2->3)
    #    => LIVE CYCLE (edges 2, 3)!
    # 3. Cross-source CONSISTENT corroboration (opposite raw direction, SAME canonical direction!):
    #    4 --cms_direct_owner_of--> 5     (parent_to_child => 5->4)
    #    5 --controlled_by_exempt_org--> 4 (child_to_parent => 5->4)
    #    => ACYCLIC! 0 false positives (edges 4, 5 MUST NOT be flagged)!
    # 4. Excluded predicates in bidirectional pairs MUST NOT be flagged as equity SCCs:
    #    6 <-> 7 via cms_managing_control_of, 8 <-> 9 via cms_chow_successor_of,
    #    10 <-> 11 via ror_successor_of, 12 <-> 13 via state_charter_merged_into.
    # 5. Historical reversal across mixed orientations:
    #    14 --sec_adv_indirect_owner_of--> 15 (current=False => 15->14)
    #    14 --epa_tri_parent_of--> 15         (current=True  => 14->15)
    #    => All-time cycle (edges 14, 15 in same component), current_cycle=False!
    rows = [
        # 1. parent_to_child live cycle
        (0, 0, 1, "cms_direct_owner_of", True),
        (1, 1, 0, "cms_indirect_owner_of", True),
        # 2. cross-source live cycle
        (2, 2, 3, "sec_adv_direct_owner_of", True),
        (3, 2, 3, "gleif_direct_parent", True),
        # 3. cross-source consistent corroboration (ACYCLIC!)
        (4, 4, 5, "cms_direct_owner_of", True),
        (5, 5, 4, "controlled_by_exempt_org", True),
        # 4. excluded predicates (NEVER quarantined!)
        (6, 6, 7, "cms_managing_control_of", True),
        (7, 7, 6, "cms_managing_control_of", True),
        (8, 8, 9, "cms_chow_successor_of", True),
        (9, 9, 8, "cms_chow_successor_of", True),
        (10, 10, 11, "ror_successor_of", True),
        (11, 11, 10, "ror_successor_of", True),
        (12, 12, 13, "state_charter_merged_into", True),
        (13, 13, 12, "state_charter_merged_into", True),
        # 5. historical reversal across mixed orientations
        (14, 14, 15, "sec_adv_indirect_owner_of", False),
        (15, 14, 15, "epa_tri_parent_of", True),
    ]
    with duckdb.connect(":memory:") as con:
        con.register(
            "numbered",
            pa.table(
                {
                    "edge_index": [r[0] for r in rows],
                    "src_index": [r[1] for r in rows],
                    "dst_index": [r[2] for r in rows],
                    "kind": [r[3] for r in rows],
                    "is_current": [r[4] for r in rows],
                }
            ),
        )
        flagged = {r["edge_index"]: (r["cycle_component"], r["current_cycle"]) for r in graph._cycle_edges(con).to_pylist()}

    assert set(flagged.keys()) == {0, 1, 2, 3, 14, 15}
    assert flagged[0][1] is True and flagged[1][1] is True and flagged[0][0] == flagged[1][0]
    assert flagged[2][1] is True and flagged[3][1] is True and flagged[2][0] == flagged[3][0]
    assert flagged[14][1] is False and flagged[15][1] is False and flagged[14][0] == flagged[15][0]
    # Consistent corroboration (4, 5) and excluded predicates (6..13) have ZERO false positives!
    for clean_idx in range(4, 14):
        assert clean_idx not in flagged


def test_export_csr_suppresses_self_loops_and_scrubs_sentinel_dates(tmp_path: Path) -> None:
    """ss-mmpu + ss-eizz: contractual LDA in_house self-loops are suppressed strictly at CSR export
    (kept intact in projected_relationships and DuckDB build_graph), validate_csr_directory rejects
    forged self-loops, and absurd sentinel dates (< 1900-01-01 or > as_of + 10y) scrub to NULL."""
    root, _ = _build_realistic_12_table_export(tmp_path)
    orgs = [
        {"org_id": f"org:{i:016x}", "canonical_name": f"Org {i}", "org_kind": "corporation", "audience": "publishable"}
        for i in range(1, 6)
    ]
    _replace(root, "organizations", orgs)
    as_of = date(2026, 12, 24)
    in_house_loop_active = _edge(1, 1, kind="lobbies_for", current=True)
    in_house_loop_only_node = _edge(5, 5, kind="lobbies_for", current=False)
    ancient_sentinel = _edge(1, 2, kind="cms_managing_control_of", current=True)
    ancient_sentinel["valid_from"] = date(1800, 1, 1)
    ancient_sentinel["valid_through"] = None
    future_sentinel = _edge(2, 3, kind="excluded_by_agency", current=False)
    future_sentinel["valid_from"] = date(2020, 1, 1)
    future_sentinel["valid_through"] = date(2103, 2, 7)
    boundary_kept = _edge(3, 4, kind="excluded_by_agency", current=True)
    boundary_kept["valid_from"] = date(1900, 1, 1)
    boundary_kept["valid_through"] = date(2036, 12, 24)  # exact as_of + 10y -> KEPT!
    just_over_boundary = _edge(4, 1, kind="cms_managing_control_of", current=False)
    just_over_boundary["valid_from"] = date(1899, 12, 31)  # < 1900-01-01 -> NULL!
    just_over_boundary["valid_through"] = date(2099, 12, 31)  # > as_of + 10y -> NULL!

    edges = [
        in_house_loop_active,
        in_house_loop_only_node,
        ancient_sentinel,
        future_sentinel,
        boundary_kept,
        just_over_boundary,
    ]
    for e in edges:
        e["as_of"] = as_of
    _replace(root, "projected_relationships", edges)

    # 1. DuckDB build_graph preserves all 6 L4 assertions including both contractual self-loops.
    db_path = tmp_path / "full.duckdb"
    graph.build_graph(root, db_path)
    with duckdb.connect(str(db_path), read_only=True) as con:
        assert con.execute("SELECT count(*) FROM entity_facts").fetchone()[0] == 6

    # 2. CSR export suppresses both self-loops (and drops self-loop-only orphan org:5), scrubs 4 sentinel date values!
    csr_dir = tmp_path / "csr_clean"
    res = graph.export_csr_parquet(root, csr_dir, emit_recent_civic_csr=True, grant_bridge_mode="none")
    assert res["topology"]["rows"] == 4
    assert res["topology"]["self_loops_suppressed"] == 2
    assert res["topology"]["sentinel_dates_scrubbed"] == 4  # 1800-01-01, 2103-02-07, 1899-12-31, 2099-12-31
    assert res["nodes"]["rows"] == 4  # org:5 (self-loop-only) cleanly omitted!

    full_nodes = pq.read_table(csr_dir / "graph_nodes.parquet")
    full_topo = pq.read_table(csr_dir / "graph_topology.parquet")
    assert f"org:{5:016x}" not in full_nodes["entity_id"].to_pylist()
    assert all(s != d for s, d in zip(full_topo["src_idx"].to_pylist(), full_topo["dst_idx"].to_pylist(), strict=True))

    # Verify exact scrubbed vs preserved dates on exported full CSR topology.
    by_pair = {
        (full_nodes["entity_id"][s].as_py(), full_nodes["entity_id"][d].as_py()): (vf, vt)
        for s, d, vf, vt in zip(
            full_topo["src_idx"].to_pylist(),
            full_topo["dst_idx"].to_pylist(),
            full_topo["valid_from"].to_pylist(),
            full_topo["valid_through"].to_pylist(),
            strict=True,
        )
    }
    assert by_pair[(f"org:{1:016x}", f"org:{2:016x}")] == (None, None)
    assert by_pair[(f"org:{2:016x}", f"org:{3:016x}")] == (date(2020, 1, 1), None)
    assert by_pair[(f"org:{3:016x}", f"org:{4:016x}")] == (date(1900, 1, 1), date(2036, 12, 24))
    assert by_pair[(f"org:{4:016x}", f"org:{1:016x}")] == (None, None)

    # Corrupted future sentinel dates (2103-02-07, 2099-12-31) on non-current edges MUST NOT sneak into recent_36m_civic!
    rc_topo = pq.read_table(csr_dir / "graph_topology_recent_36m_civic.parquet")
    assert rc_topo.num_rows == 2  # only the 2 active is_link=1 edges (1->2 and 3->4)!

    # 3. validate_csr_directory MUST fail closed if a forged self-loop (src_idx == dst_idx) is injected!
    forged_rows = full_topo.to_pylist()
    forged_rows[0]["dst_idx"] = forged_rows[0]["src_idx"]
    forged_topo = pa.Table.from_pylist(forged_rows, schema=graph.GRAPH_TOPOLOGY_SCHEMA).replace_schema_metadata(
        full_topo.schema.metadata
    )
    with pytest.raises(ValueError, match="self-loop"):
        graph.validate_csr_directory(full_nodes, forged_topo)


def test_opt_in_recent_36m_civic_csr_and_kill4_grant_bridge_modes(tmp_path: Path) -> None:
    """ss-eizz + KILL-4: verify opt-in recent_36m_civic CSR export across all 4 grant_bridge_mode
    regimes ('none', 'civic_bridges', '2core_100k', '2core_all'), DAF conduit exclusion, and
    validate_csr_directory fail-closed checks."""
    root, _ = _build_realistic_12_table_export(tmp_path)
    as_of = date(2026, 12, 24)
    # Entities:
    #  1, 2: active civic edge (1 --committee_member/lobbies_for--> 2)
    #  3: recent 36m non-current civic edge (2 --testified_representing/lobbied_for--> 3, vt=2025-06-30)
    #  4: old (>36m) civic edge (3 --lobbied_for--> 4, vt=2022-01-01 -> EXCLUDED!)
    #  5: conflicted recent civic edge (1 --lobbies_for--> 5, conflict=True -> EXCLUDED!)
    #  6: grant-only Foundation F1 ($250K grants to civic org 1 & civic org 3 -> 2-hop bridge in 2core_100k & 2core_all!)
    #  7: grant-only dead-end leaf receiving $500K ONLY from F1 -> PRUNED by 2-core!
    #  8: grant-only Foundation F2 ($20K small grants to civic org 1 & civic org 3 -> pruned in 2core_100k, KEPT in 2core_all!)
    #  9: grant-only intermediate in 2-step dead-end chain F1 -> 9 -> 10 ($200K each) -> BOTH 9 and 10 pruned iteratively by 2-core!
    # 10: terminal leaf in 2-step dead-end chain
    # 11: Strict DAF conduit ("Schwab Charitable Fund") with 50 outgoing grants -> EXCLUDED from all grant-bridge modes!
    # 12..61: 50 dummy recipients for DAF 11 (out-degree=50 threshold)
    orgs = [
        {"org_id": f"org:{i:016x}", "canonical_name": f"Civic Org {i}", "org_kind": "corporation", "audience": "publishable"}
        for i in range(1, 11)
    ] + [
        {"org_id": f"org:{11:016x}", "canonical_name": "Schwab Charitable Fund", "org_kind": "irs990_grantor", "audience": "publishable"},
        *[
            {"org_id": f"org:{i:016x}", "canonical_name": f"DAF Recip {i}", "org_kind": "corporation", "audience": "publishable"}
            for i in range(12, 62)
        ],
    ]
    _replace(root, "organizations", orgs)

    def _grant(src: int, dst: int, *, vt: date, usd: int, current: bool = False) -> dict:
        e = _edge(src, dst, kind="granted_to", current=current, asserter="irs990:schedule-i-grants")
        e["valid_through"] = vt
        e["role_detail"] = f"total_cash_usd={usd}"
        return e

    civic_active = _edge(1, 2, kind="lobbies_for", current=True)
    civic_recent = _edge(2, 3, kind="lobbied_for", current=False)
    civic_recent["valid_through"] = date(2025, 6, 30)  # within 36m of 2026-12-24
    civic_old = _edge(3, 4, kind="lobbied_for", current=False)
    civic_old["valid_through"] = date(2022, 1, 1)  # >36m -> excluded
    civic_conflict = _edge(1, 5, kind="lobbies_for", current=True, disputed=True)

    # All-time direct civic-to-civic grant (1 -> 3, old 2021 date -> included in B2 civic_bridges!)
    direct_civic_grant_old = _grant(1, 3, vt=date(2021, 12, 31), usd=15_000)
    # 2-hop major ($250K) grant bridge: 6 -> 1 and 6 -> 3
    f1_to_1 = _grant(6, 1, vt=date(2025, 12, 31), usd=250_000)
    f1_to_3 = _grant(6, 3, vt=date(2025, 12, 31), usd=250_000)
    # Dead-end leaf from F1 ($500K): 6 -> 7 (MUST be pruned by 2-core!)
    f1_to_leaf = _grant(6, 7, vt=date(2025, 12, 31), usd=500_000)
    # 2-step dead-end chain: 6 -> 9 -> 10 ($200K each, MUST both be pruned iteratively!)
    f1_to_chain = _grant(6, 9, vt=date(2025, 12, 31), usd=200_000)
    chain_to_leaf = _grant(9, 10, vt=date(2025, 12, 31), usd=200_000)
    # 2-hop small ($20K < $100K) grant bridge: 8 -> 1 and 8 -> 3 (excluded in 2core_100k, kept in 2core_all!)
    f2_to_1 = _grant(8, 1, vt=date(2025, 12, 31), usd=20_000)
    f2_to_3 = _grant(8, 3, vt=date(2025, 12, 31), usd=20_000)
    # Strict DAF conduit 11 giving $1M to civic orgs 1 and 3 plus 48 dummy recipients (total 50 grants -> EXCLUDED!)
    daf_grants = [
        _grant(11, 1, vt=date(2025, 12, 31), usd=1_000_000),
        _grant(11, 3, vt=date(2025, 12, 31), usd=1_000_000),
        *[_grant(11, i, vt=date(2025, 12, 31), usd=200_000) for i in range(12, 60)],
    ]

    all_edges = [
        civic_active,
        civic_recent,
        civic_old,
        civic_conflict,
        direct_civic_grant_old,
        f1_to_1,
        f1_to_3,
        f1_to_leaf,
        f1_to_chain,
        chain_to_leaf,
        f2_to_1,
        f2_to_3,
        *daf_grants,
    ]
    for e in all_edges:
        e["as_of"] = as_of
    _replace(root, "projected_relationships", all_edges)

    # Default emit_recent_civic_csr=False MUST NOT emit recent_36m_civic artifacts!
    d_default = tmp_path / "csr_default"
    res_def = graph.export_csr_parquet(root, d_default)
    assert "recent_36m_civic" not in res_def
    assert not (d_default / "graph_topology_recent_36m_civic.parquet").exists()

    # 1. grant_bridge_mode="none": strictly civic_active + civic_recent (nodes {1, 2, 3}, 2 edges).
    d_none = tmp_path / "csr_none"
    res_none = graph.export_csr_parquet(root, d_none, emit_recent_civic_csr=True, grant_bridge_mode="none")
    rc_none = res_none["recent_36m_civic"]
    assert rc_none["civic_edges"] == 2
    assert rc_none["grant_edges"] == 0
    assert rc_none["nodes"]["rows"] == 3
    assert rc_none["daf_conduits_excluded"] == 1
    assert graph.validate_csr_directory(
        d_none / "graph_nodes_recent_36m_civic.parquet",
        d_none / "graph_topology_recent_36m_civic.parquet",
    )["csr_scope"] == "recent_36m_civic"

    # 2. grant_bridge_mode="civic_bridges" (B2 default): +1 direct all-time civic grant (1->3), 0 new nodes!
    d_b2 = tmp_path / "csr_b2"
    res_b2 = graph.export_csr_parquet(root, d_b2, emit_recent_civic_csr=True, grant_bridge_mode="civic_bridges")
    rc_b2 = res_b2["recent_36m_civic"]
    assert rc_b2["nodes"]["rows"] == 3  # 0 new nodes!
    assert rc_b2["civic_edges"] == 2
    assert rc_b2["grant_edges"] == 1  # direct_civic_grant_old (1 -> 3), DAF 11 excluded!
    b2_nodes = pq.read_table(d_b2 / "graph_nodes_recent_36m_civic.parquet")
    b2_topo = pq.read_table(d_b2 / "graph_topology_recent_36m_civic.parquet")
    assert set(b2_nodes["entity_id"].to_pylist()) == {f"org:{1:016x}", f"org:{2:016x}", f"org:{3:016x}"}
    # Verify org:1 has current_out_degree=1 (active 1->2 first!) and out_degree=2 (recent/bridge 1->3 second!)
    b2_by_eid = {r["entity_id"]: r for r in b2_nodes.to_pylist()}
    assert b2_by_eid[f"org:{1:016x}"]["current_out_degree"] == 1
    assert b2_by_eid[f"org:{1:016x}"]["out_degree"] == 2
    assert b2_by_eid[f"org:{3:016x}"]["link_degree"] == 0  # recent-event-only node permitted in recent_36m_civic!

    # 3. grant_bridge_mode="2core_100k" (C3): keeps F1 (org:6) 2-hop >= $100K bridge (6->1, 6->3);
    #    prunes dead-end leaves 7, 9, 10; excludes < $100K F2 (org:8); excludes DAF 11!
    d_c3 = tmp_path / "csr_c3"
    res_c3 = graph.export_csr_parquet(root, d_c3, emit_recent_civic_csr=True, grant_bridge_mode="2core_100k")
    rc_c3 = res_c3["recent_36m_civic"]
    c3_eids = set(pq.read_table(d_c3 / "graph_nodes_recent_36m_civic.parquet")["entity_id"].to_pylist())
    assert c3_eids == {f"org:{1:016x}", f"org:{2:016x}", f"org:{3:016x}", f"org:{6:016x}"}
    assert rc_c3["civic_edges"] == 2
    assert rc_c3["grant_edges"] == 2  # f1_to_1 + f1_to_3 only!
    assert rc_c3["estimated_csr_bytes"] == graph._estimate_csr_array_bytes(4, 4)

    # 4. grant_bridge_mode="2core_all" (A3): keeps BOTH F1 (org:6) and small F2 (org:8) 2-hop bridges;
    #    still prunes dead-end leaves 7, 9, 10 and excludes DAF 11!
    d_a3 = tmp_path / "csr_a3"
    res_a3 = graph.export_csr_parquet(root, d_a3, emit_recent_civic_csr=True, grant_bridge_mode="2core_all")
    rc_a3 = res_a3["recent_36m_civic"]
    a3_eids = set(pq.read_table(d_a3 / "graph_nodes_recent_36m_civic.parquet")["entity_id"].to_pylist())
    assert a3_eids == {f"org:{1:016x}", f"org:{2:016x}", f"org:{3:016x}", f"org:{6:016x}", f"org:{8:016x}"}
    assert rc_a3["civic_edges"] == 2
    assert rc_a3["grant_edges"] == 4  # f1_to_1, f1_to_3, f2_to_1, f2_to_3

    # 5. Fail-closed parameter validation & validate_csr_directory negative check on recent_36m_civic!
    with pytest.raises(ValueError, match="Unsupported grant_bridge_mode"):
        graph.export_csr_parquet(root, tmp_path / "bad_mode", emit_recent_civic_csr=True, grant_bridge_mode="raw_all")  # type: ignore[arg-type]
    # Injecting a conflicted edge (flags=21) into recent_36m_civic topology MUST fail validate_csr_directory!
    bad_rows = b2_topo.to_pylist()
    bad_rows[-1]["flags"] = graph.FLAG_IS_CURRENT | graph.FLAG_SOURCE_CONFLICT | graph.FLAG_CONFLICT
    bad_rc_topo = pa.Table.from_pylist(bad_rows, schema=graph.GRAPH_TOPOLOGY_SCHEMA).replace_schema_metadata(
        b2_topo.schema.metadata
    )
    with pytest.raises(ValueError, match="conflicted or quarantined"):
        graph.validate_csr_directory(b2_nodes, bad_rc_topo)


def test_latest_filing_active_periodic_freshness_and_zombie_edge_valid_control() -> None:
    """ss-eizz: latest_filing_active tags the latest observed period per periodic_filing predicate
    and deactivates zombie edges omitted by a newer filing period from the same source or filer."""
    as_of = date(2026, 12, 24)
    tbl = pa.table(
        {
            "relationship_type": [
                # 1. sec_13f_manager_of (periodic_filing): Q2 vs Q3 (completed <= as_of)
                "sec_13f_manager_of",  # 0: MgrA -> FundX in Q3 (latest) -> True
                "sec_13f_manager_of",  # 1: MgrA -> FundY in Q2 (omitted in Q3!) -> False (ZOMBIE CONTROL!)
                "sec_13f_manager_of",  # 2: DeadMgr -> FundZ in Q2 (stopped filing!) -> False (ZOMBIE CONTROL!)
                "sec_13f_manager_of",  # 3: Conflicted Q3 edge -> False
                "sec_13f_manager_of",  # 4: Corrupted sentinel 2099-12-31 -> False (must NOT poison Q3!)
                # 2. lobbies_for (periodic_filing): early Q4 by FirmA omitting Q3 edge, while FirmB only filed Q3
                "lobbies_for",  # 5: FirmA -> Client1 in Q3 (omitted by FirmA's early Q4!) -> False (ZOMBIE CONTROL!)
                "lobbies_for",  # 6: FirmA -> Client2 in Q4 (is_current=True) -> True
                "lobbies_for",  # 7: FirmB -> Client3 in Q3 (FirmB hasn't filed Q4 yet; Q3 = latest completed!) -> True
                "lobbies_for",  # 8: FirmC -> Client4 in Q2 (stale prior completed period) -> False
                # 3. Non-periodic predicates: standing & dated_event -> always False!
                "gleif_direct_parent",      # 9: standing -> False
                "testified_representing",   # 10: dated_event -> False
                # 4. Separate source (asserted_by) for same predicate maintains independent cadence
                "sec_13f_manager_of",  # 11: alt source whose latest period is 2026-06-30 -> True
            ],
            "asserted_by": [
                "sec:dera-13f",
                "sec:dera-13f",
                "sec:dera-13f",
                "sec:dera-13f",
                "sec:dera-13f",
                "lda:filing",
                "lda:filing",
                "lda:filing",
                "lda:filing",
                "gleif:rr-cdf",
                "congressional-tech:witness-appearances",
                "sec:dera-13f-alt",
            ],
            "subject_entity_id": [
                "org:mgr_a",
                "org:mgr_a",
                "org:dead_mgr",
                "org:mgr_c",
                "org:mgr_bad",
                "org:firm_a",
                "org:firm_a",
                "org:firm_b",
                "org:firm_c",
                "org:child",
                "person:wit",
                "org:mgr_alt",
            ],
            "is_current": [
                False,
                False,
                False,
                False,
                False,
                False,
                True,
                False,
                False,
                True,
                False,
                False,
            ],
            "conflict": [
                False,
                False,
                False,
                True,
                False,
                False,
                False,
                False,
                False,
                False,
                False,
                False,
            ],
            "valid_through": [
                date(2026, 9, 30),
                date(2026, 6, 30),
                date(2026, 6, 30),
                date(2026, 9, 30),
                date(2099, 12, 31),
                date(2026, 9, 30),
                date(2026, 12, 31),
                date(2026, 9, 30),
                date(2026, 6, 30),
                None,
                date(2026, 9, 30),
                date(2026, 6, 30),
            ],
            "as_of": [as_of] * 12,
        }
    )
    tagged = graph.latest_filing_active(tbl)
    assert tagged["latest_filing_active"].to_pylist() == [
        True,   # 0: MgrA Q3
        False,  # 1: MgrA Q2 omitted in Q3 (zombie deactivated!)
        False,  # 2: DeadMgr Q2 lapsed (zombie deactivated!)
        False,  # 3: conflicted Q3
        False,  # 4: sentinel 2099-12-31 scrubbed & ignored
        False,  # 5: FirmA Q3 omitted by FirmA's early Q4 (zombie deactivated!)
        True,   # 6: FirmA Q4 active
        True,   # 7: FirmB Q3 latest completed period
        False,  # 8: FirmC Q2 stale
        False,  # 9: standing predicate excluded
        False,  # 10: dated_event predicate excluded
        True,   # 11: independent source latest period
    ]

    # Verify fiscal-year-end staggered cadence_tolerance_days=365 STILL enforces per-filer zombie deactivation!
    fy_tbl = pa.table(
        {
            "relationship_type": ["pudl_ex21_subsidiary_of"] * 3,
            "asserted_by": ["sec:pudl-exhibit21"] * 3,
            "subject_entity_id": ["org:corp_a", "org:corp_a", "org:corp_b"],
            "is_current": [False, False, False],
            "conflict": [False, False, False],
            "valid_through": [date(2023, 10, 1), date(2022, 10, 1), date(2023, 1, 1)],
            "as_of": [as_of] * 3,
        }
    )
    fy_tagged = graph.latest_filing_active(fy_tbl, cadence_tolerance_days=365)
    # Corp A's FY2022 omitted edge (2022-10-01) is deactivated even though within 365d,
    # while Corp B's FY2023 (2023-01-01) stays active!
    assert fy_tagged["latest_filing_active"].to_pylist() == [True, False, True]


def test_export_csr_self_loop_only_release_and_latest_filing_active_in_recent_civic(tmp_path: Path) -> None:
    """Verify 100%-self-loop release exports cleanly as empty CSR, and include_latest_filing_active=True
    admits lagged periodic filings (>36m) while keeping omitted zombie periods excluded."""
    # 1. Self-loop-only release -> 0 nodes, 0 edges, self_loops_suppressed == 1 (all scopes valid!).
    root_loop, _ = _build_realistic_12_table_export(tmp_path / "loop_only")
    _replace(
        root_loop,
        "organizations",
        [{"org_id": f"org:{1:016x}", "canonical_name": "Solo Self Filer", "audience": "publishable"}],
    )
    solo_loop = _edge(1, 1, kind="lobbies_for", current=True)
    solo_loop["as_of"] = date(2026, 12, 24)
    _replace(root_loop, "projected_relationships", [solo_loop])
    res_loop = graph.export_csr_parquet(
        root_loop, tmp_path / "csr_loop", emit_active_csr=True, emit_recent_civic_csr=True
    )
    assert res_loop["nodes"]["rows"] == 0
    assert res_loop["topology"]["rows"] == 0
    assert res_loop["topology"]["self_loops_suppressed"] == 1
    assert res_loop["active"]["nodes"]["rows"] == 0
    assert res_loop["recent_36m_civic"]["nodes"]["rows"] == 0

    # 2. Lagged periodic filing (>36m, e.g. pudl_ex21_subsidiary_of at 2023-10-01 vs as_of 2026-12-24):
    #    excluded by default recent_36m_civic, admitted when include_latest_filing_active=True,
    #    while omitted earlier period (2022-10-01) for the SAME parent filer (object=org:2) stays excluded!
    root_lfa, _ = _build_realistic_12_table_export(tmp_path / "lfa_rc")
    _replace(
        root_lfa,
        "organizations",
        [
            {"org_id": f"org:{i:016x}", "canonical_name": f"Corp {i}", "audience": "publishable"}
            for i in range(1, 5)
        ],
    )
    # Parent filer is org:2 (object); Sub1 (org:1) is in FY2023 (2023-10-01);
    # divested Sub3 (org:3) was in FY2022 (2022-10-01) and omitted in FY2023!
    e_latest = _edge(1, 2, kind="pudl_ex21_subsidiary_of", current=False, asserter="sec:pudl-exhibit21")
    e_latest["valid_through"] = date(2023, 10, 1)
    e_latest["as_of"] = date(2026, 12, 24)
    e_zombie = _edge(3, 2, kind="pudl_ex21_subsidiary_of", current=False, asserter="sec:pudl-exhibit21")
    e_zombie["valid_through"] = date(2022, 10, 1)
    e_zombie["as_of"] = date(2026, 12, 24)
    _replace(root_lfa, "projected_relationships", [e_latest, e_zombie])

    res_no_lfa = graph.export_csr_parquet(
        root_lfa, tmp_path / "csr_no_lfa", emit_recent_civic_csr=True, grant_bridge_mode="none"
    )
    assert res_no_lfa["recent_36m_civic"]["topology"]["rows"] == 0

    res_with_lfa = graph.export_csr_parquet(
        root_lfa,
        tmp_path / "csr_with_lfa",
        emit_recent_civic_csr=True,
        grant_bridge_mode="none",
        include_latest_filing_active=True,
    )
    assert res_with_lfa["recent_36m_civic"]["topology"]["rows"] == 1
    assert set(
        pq.read_table(tmp_path / "csr_with_lfa" / "graph_nodes_recent_36m_civic.parquet")["entity_id"].to_pylist()
    ) == {f"org:{1:016x}", f"org:{2:016x}"}


def test_e2e_mixed_orientation_scc_propagates_to_duckdb_and_csr_flags(tmp_path: Path) -> None:
    """E2E build_graph() + export_csr_parquet() mixed-orientation cycle quarantine test:
    parent_to_child (cms_direct_owner_of) + child_to_parent (gleif_direct_parent) cycle propagates
    FLAG_CYCLE_QUARANTINED into full CSR and excludes edges from active & recent_36m_civic CSR,
    while consistent cross-source corroboration stays unquarantined strict_link."""
    root, _ = _build_realistic_12_table_export(tmp_path)
    orgs = [
        {"org_id": f"org:{i:016x}", "canonical_name": f"Org {i}", "audience": "publishable"}
        for i in range(1, 5)
    ]
    _replace(root, "organizations", orgs)
    # 1 -> 2 via cms_direct_owner_of (parent_to_child => 2->1)
    # 1 -> 2 via gleif_direct_parent (child_to_parent => 1->2)
    # => TRUE cross-source 2-cycle {1, 2}!
    # 3 -> 4 via cms_direct_owner_of (parent_to_child => 4->3)
    # 4 -> 3 via gleif_direct_parent (child_to_parent => 4->3)
    # => CONSISTENT corroboration (both 4->3), ACYCLIC!
    e_cyc_cms = _edge(1, 2, kind="cms_direct_owner_of", current=True, asserter="cms:pecos-owners")
    e_cyc_gleif = _edge(1, 2, kind="gleif_direct_parent", current=True, asserter="gleif:rr-cdf")
    e_ok_cms = _edge(3, 4, kind="cms_direct_owner_of", current=True, asserter="cms:pecos-owners")
    e_ok_gleif = _edge(4, 3, kind="gleif_direct_parent", current=True, asserter="gleif:rr-cdf")
    _replace(root, "projected_relationships", [e_cyc_cms, e_cyc_gleif, e_ok_cms, e_ok_gleif])

    # 1. DuckDB build_graph: cycle quarantined + graph_source records ownership_scc_predicates
    db_path = tmp_path / "mixed_scc.duckdb"
    graph.build_graph(root, db_path)
    with duckdb.connect(str(db_path), read_only=True) as con:
        src_row = con.execute("SELECT parent_predicates, ownership_scc_predicates FROM graph_source").fetchone()
        assert list(src_row[0]) == list(graph.PARENT_PREDICATES)
        assert list(src_row[1]) == list(graph.OWNERSHIP_SCC_PREDICATES)
        facts = {
            r[0]: (r[1], r[2])
            for r in con.execute("SELECT evidence, cycle_quarantined, conflict FROM entity_facts").fetchall()
        }
        assert facts[e_cyc_cms["relationship_key"]] == (True, True)
        assert facts[e_cyc_gleif["relationship_key"]] == (True, True)
        assert facts[e_ok_cms["relationship_key"]] == (False, False)
        assert facts[e_ok_gleif["relationship_key"]] == (False, False)
        link_keys = {r[0] for r in con.execute("SELECT evidence FROM strict_links").fetchall()}
        assert link_keys == {e_ok_cms["relationship_key"], e_ok_gleif["relationship_key"]}

    # 2. CSR export: FLAG_CYCLE_QUARANTINED set on full CSR; quarantined edges omitted from active & recent_36m_civic!
    csr_dir = tmp_path / "csr_mixed_scc"
    res = graph.export_csr_parquet(root, csr_dir, emit_active_csr=True, emit_recent_civic_csr=True)
    assert res["topology"]["cycle_quarantined_edges"] == 2
    assert res["topology"]["strict_link_edges"] == 2
    assert res["active"]["topology"]["rows"] == 2
    assert res["recent_36m_civic"]["topology"]["rows"] == 2

    full_nodes = pq.read_table(csr_dir / "graph_nodes.parquet")
    full_topo = pq.read_table(csr_dir / "graph_topology.parquet")
    eids = full_nodes["entity_id"].to_pylist()
    for s, d, flg in zip(
        full_topo["src_idx"].to_pylist(),
        full_topo["dst_idx"].to_pylist(),
        full_topo["flags"].to_pylist(),
        strict=True,
    ):
        pair = (eids[s], eids[d])
        if pair == (f"org:{1:016x}", f"org:{2:016x}"):
            assert (flg & graph.FLAG_CYCLE_QUARANTINED) != 0
            assert (flg & graph.FLAG_CONFLICT) != 0
            assert (flg & graph.FLAG_IS_LINK) == 0
        else:
            assert (flg & graph.FLAG_CYCLE_QUARANTINED) == 0
            assert (flg & graph.FLAG_IS_STRICT_LINK) != 0


def test_2core_parallel_edges_deep_chain_monetary_parser_and_single_family_self_loop(tmp_path: Path) -> None:
    """Verify:
    1. Two parallel grant edges between the same pair (X, A) still leave X at distinct neighbor_deg==1 -> pruned!
    2. Dead-end grant chain of length 70 (>64) peels completely to fixed point via while True.
    3. 2core_100k monetary parser: boundary-anchored total_usd=/total_cash_usd= + JSON numeric/string,
       rejects <=0 / NaN / inf / malformed / NULL / non-monetary manufactures_covered_drug (fail-closed!).
    4. Single-family 100%-self-loop (E_family == 0 while overall E > 0) produces valid 0-row family shard.
    5. Leap-day as_of = date(2024, 2, 29) sentinel scrub preserves 2034-02-28 and scrubs 2034-03-01.
    """
    # Part A: 2-core parallel edges, 70-node deep chain, monetary edge cases, and single-family self-loop
    root, _ = _build_realistic_12_table_export(tmp_path / "p_a")
    as_of = date(2026, 12, 24)
    # 1, 2: civic edge (ownership_control)
    # 3: parallel-edge grant-only leaf with TWO grant edges (granted_to + paid_vendor) ONLY to civic org 1 -> MUST prune!
    # 4: JSON-numeric bridge ($250K to 1 and 2) -> KEPT in 2core_100k!
    # 5: JSON-string + total_usd= bridge ($150K paid_vendor to 1, $125K JSON string to 2) -> KEPT in 2core_100k!
    # 6: bad-amount bridge (NULL, negative, 0, NaN, subtotal_usd=500000, malformed JSON, manufactures_covered_drug) -> ALL EXCLUDED in 2core_100k!
    # 7: lagged grant bridge (>36m, 2022-12-31) admitted ONLY when include_latest_filing_active=True!
    # 10..79: 70-node dead-end grant-only chain attached to org 1 (10 -> 1, 11 -> 10, ..., 79 -> 78) -> ALL 70 pruned!
    orgs = [
        {"org_id": f"org:{i:016x}", "canonical_name": f"Org {i}", "audience": "publishable"}
        for i in (*range(1, 8), *range(10, 80))
    ]
    _replace(root, "organizations", orgs)

    def _g(src: int, dst: int, *, kind: str = "granted_to", detail: str | None, vt: date = date(2025, 12, 31)) -> dict:
        e = _edge(src, dst, kind=kind, current=False, asserter="irs990:schedule-i-grants")
        e["valid_through"] = vt
        e["role_detail"] = detail
        e["as_of"] = as_of
        return e

    civic = _edge(1, 2, kind="ultimate_parent", current=True)
    civic["as_of"] = as_of
    # Single-family 100%-self-loop in lobbying_fara (overall E > 0, lobbying_fara E == 0!)
    solo_lobby_loop = _edge(1, 1, kind="lobbies_for", current=True)
    solo_lobby_loop["as_of"] = as_of

    edges = [
        civic,
        solo_lobby_loop,
        # Parallel edges from grant-only org 3 to SAME single civic neighbor org 1 (distinct nbr_deg == 1!)
        _g(3, 1, kind="granted_to", detail="total_cash_usd=200000"),
        _g(3, 1, kind="paid_vendor", detail="total_usd=300000.00"),
        # Valid JSON numeric bridge (org 4 <-> 1, 2)
        _g(4, 1, kind="granted_to", detail='{"total_cash_usd": 250000}'),
        _g(4, 2, kind="granted_to", detail='{"total_cash_usd": 175000.5}'),
        # Valid boundary-anchored total_usd= & JSON string bridge (org 5 <-> 1, 2)
        _g(5, 1, kind="paid_vendor", detail="payer_domain=fec;total_usd=150000.00;tx_count=2"),
        _g(5, 2, kind="election_vendor_paid_by", detail='{"total_usd": "125000.50"}'),
        # Fail-closed bad/NULL/negative/0/NaN/prefix-spoof/non-monetary edges on org 6 -> NONE survive 2core_100k!
        _g(6, 1, kind="granted_to", detail=None),
        _g(6, 2, kind="paid_vendor", detail="subtotal_usd=500000"),
        _g(6, 1, kind="election_vendor_paid_by", detail="total_usd=-200000"),
        _g(6, 2, kind="granted_to", detail='{"total_cash_usd": "NaN"}'),
        _g(6, 1, kind="pharma_payment_to_hospital", detail='{"total_cash_usd": 0}'),
        _g(6, 2, kind="pharma_payment_to_hospital", detail="{malformed"),
        _g(6, 1, kind="manufactures_covered_drug", detail="ndc=12345"),
        _g(6, 2, kind="manufactures_covered_drug", detail=None),
        # 70-node dead-end grant-only chain (requires 70 peeling passes > old 64 cap!)
        _g(10, 1, kind="granted_to", detail="total_cash_usd=250000"),
        *[_g(i + 1, i, kind="granted_to", detail="total_cash_usd=250000") for i in range(10, 79)],
    ]
    _replace(root, "projected_relationships", edges)

    out_dir = tmp_path / "csr_2core_edge"
    res = graph.export_csr_parquet(root, out_dir, emit_recent_civic_csr=True, grant_bridge_mode="2core_100k")
    # Single-family 100%-self-loop check: lobbying_fara shard has 0 rows while overall E > 0!
    assert res["topology"]["self_loops_suppressed"] == 1
    assert res["topology"]["rows"] == len(edges) - 1
    assert res["family_shards"]["lobbying_fara"]["rows"] == 0
    assert pq.read_table(out_dir / "graph" / "graph_topology_lobbying_fara.parquet").num_rows == 0

    # 2core_100k keeps ONLY civic {1, 2} + valid $100K+ bridges {4, 5}!
    # Parallel-edge leaf 3, bad-amount org 6, and ALL 70 chain nodes 10..79 are pruned!
    rc_nodes = pq.read_table(out_dir / "graph_nodes_recent_36m_civic.parquet")
    assert set(rc_nodes["entity_id"].to_pylist()) == {
        f"org:{1:016x}",
        f"org:{2:016x}",
        f"org:{4:016x}",
        f"org:{5:016x}",
    }
    assert res["recent_36m_civic"]["civic_edges"] == 1
    assert res["recent_36m_civic"]["grant_edges"] == 4

    # 2core_all still prunes parallel-edge leaf 3 and 70-node chain 10..79!
    out_all = tmp_path / "csr_2core_all_edge"
    res_all = graph.export_csr_parquet(root, out_all, emit_recent_civic_csr=True, grant_bridge_mode="2core_all")
    all_eids = set(pq.read_table(out_all / "graph_nodes_recent_36m_civic.parquet")["entity_id"].to_pylist())
    assert f"org:{3:016x}" not in all_eids
    assert all(f"org:{i:016x}" not in all_eids for i in range(10, 80))
    assert {f"org:{1:016x}", f"org:{2:016x}", f"org:{4:016x}", f"org:{5:016x}", f"org:{6:016x}"} == all_eids
    assert res_all["recent_36m_civic"]["civic_edges"] == 1

    # Part B: Grant symmetry for include_latest_filing_active=True on lagged >36m granted_to bridge!
    root_glfa, _ = _build_realistic_12_table_export(tmp_path / "p_glfa")
    _replace(
        root_glfa,
        "organizations",
        [{"org_id": f"org:{i:016x}", "canonical_name": f"GOrg {i}", "audience": "publishable"} for i in range(1, 5)],
    )
    gciv = _edge(1, 2, kind="ultimate_parent", current=True)
    gciv["as_of"] = as_of
    # Foundation 3 gave $250K grants to 1 and 2 in lagged latest period 2022-12-31 (>36m before 2026-12-24)
    g1 = _g(3, 1, kind="granted_to", detail="total_cash_usd=250000", vt=date(2022, 12, 31))
    g2 = _g(3, 2, kind="granted_to", detail="total_cash_usd=250000", vt=date(2022, 12, 31))
    _replace(root_glfa, "projected_relationships", [gciv, g1, g2])
    r_no = graph.export_csr_parquet(
        root_glfa, tmp_path / "g_no", emit_recent_civic_csr=True, grant_bridge_mode="2core_100k", include_latest_filing_active=False
    )
    assert r_no["recent_36m_civic"]["grant_edges"] == 0
    r_yes = graph.export_csr_parquet(
        root_glfa, tmp_path / "g_yes", emit_recent_civic_csr=True, grant_bridge_mode="2core_100k", include_latest_filing_active=True
    )
    assert r_yes["recent_36m_civic"]["grant_edges"] == 2

    # Part C: Leap-day as_of = date(2024, 2, 29) sentinel scrub boundary (2034-02-28 kept, 2034-03-01 scrubbed!)
    root_leap, _ = _build_realistic_12_table_export(tmp_path / "p_leap")
    _replace(
        root_leap,
        "organizations",
        [{"org_id": f"org:{i:016x}", "canonical_name": f"Leap {i}", "audience": "publishable"} for i in range(1, 4)],
    )
    e_ok = _edge(1, 2, kind="excluded_by_agency", current=True)
    e_ok["as_of"] = date(2024, 2, 29)
    e_ok["valid_through"] = date(2034, 2, 28)  # exact leap-day + 10y -> KEPT
    e_bad = _edge(2, 3, kind="excluded_by_agency", current=True)
    e_bad["as_of"] = date(2024, 2, 29)
    e_bad["valid_through"] = date(2034, 3, 1)  # +1d over -> SCRUBBED
    _replace(root_leap, "projected_relationships", [e_ok, e_bad])
    res_leap = graph.export_csr_parquet(root_leap, tmp_path / "csr_leap")
    assert res_leap["topology"]["sentinel_dates_scrubbed"] == 1
    leap_topo = pq.read_table(tmp_path / "csr_leap" / "graph_topology.parquet")
    assert leap_topo["valid_through"].to_pylist() == [date(2034, 2, 28), None]


def test_latest_filing_active_hardening_and_export_csr_param_validation(tmp_path: Path) -> None:
    """Verify all hardened latest_filing_active edge cases (is_current stale/sentinel zombie prevention,
    source_conflict/cycle_quarantined/flags/NULL conflict exclusion, datetime & ISO str dates,
    pudl_ex21_subsidiary_of object-as-filer omission) and strict export_csr_parquet parameter checks."""
    as_of = date(2026, 12, 24)

    # 1. is_current=True stale/sentinel zombie prevention + conflict/quarantine/NULL flags fail-closed!
    tbl = pa.table(
        {
            "relationship_type": ["sec_13f_manager_of"] * 8,
            "asserted_by": ["sec:dera-13f"] * 8,
            "subject_entity_id": [
                "org:a",  # 0: Q3 normal latest -> True
                "org:b",  # 1: stale Q2 mistakenly marked is_current=True -> False!
                "org:c",  # 2: sentinel 2099-12-31 mistakenly marked is_current=True -> False!
                "org:d",  # 3: source_conflict=True (even at Q4 2026-12-31 -> must NOT advance latest!) -> False!
                "org:e",  # 4: cycle_quarantined=True -> False!
                "org:f",  # 5: conflict=None (NULL fail-closed!) -> False!
                "org:g",  # 6: flags has FLAG_CONFLICT (bit4) -> False!
                "org:h",  # 7: genuinely open (valid_through=None, is_current=True, clean) -> True!
            ],
            "is_current": [False, True, True, True, False, False, False, True],
            "conflict": [False, False, False, False, False, None, False, False],
            "source_conflict": [False, False, False, True, False, False, False, False],
            "cycle_quarantined": [False, False, False, False, True, False, False, False],
            "flags": [0, 97, 97, 21, 25, 0, 16, 97],
            "valid_through": [
                date(2026, 9, 30),
                date(2026, 6, 30),
                date(2099, 12, 31),
                date(2026, 12, 31),
                date(2026, 9, 30),
                date(2026, 9, 30),
                date(2026, 9, 30),
                None,
            ],
        }
    )
    res = graph.latest_filing_active(tbl, as_of=datetime(2026, 12, 24, 15, 30))
    assert res["latest_filing_active"].to_pylist() == [True, False, False, False, False, False, False, True]

    # 2. datetime & ISO string valid_through support + fail-closed on malformed date string & bad as_of!
    dt_tbl = pa.table(
        {
            "relationship_type": ["sec_13f_manager_of", "sec_13f_manager_of"],
            "asserted_by": ["sec:dera-13f", "sec:dera-13f"],
            "subject_entity_id": ["org:x", "org:y"],
            "valid_through": [datetime(2026, 9, 30, 23, 59), datetime(2026, 6, 30, 0, 0)],
        }
    )
    assert graph.latest_filing_active(dt_tbl, as_of=as_of)["latest_filing_active"].to_pylist() == [True, False]

    iso_tbl = pa.table(
        {
            "relationship_type": ["sec_13f_manager_of", "sec_13f_manager_of"],
            "asserted_by": ["sec:dera-13f", "sec:dera-13f"],
            "subject_entity_id": ["org:x", "org:y"],
            "valid_through": ["2026-09-30T12:00:00Z", "2026-06-30"],
        }
    )
    assert graph.latest_filing_active(iso_tbl, as_of=as_of)["latest_filing_active"].to_pylist() == [True, False]

    bad_iso = pa.table(
        {
            "relationship_type": ["sec_13f_manager_of"],
            "valid_through": ["not-a-date"],
        }
    )
    with pytest.raises(ValueError, match="invalid ISO date string"):
        graph.latest_filing_active(bad_iso, as_of=as_of)

    for bad_as_of in ("2026-12-24", 20261224, True):
        with pytest.raises(TypeError, match="as_of"):
            graph.latest_filing_active(iso_tbl, as_of=bad_as_of)  # type: ignore[arg-type]

    # 3. Object-as-filer periodic predicate (pudl_ex21_subsidiary_of: subject=sub, object=10-K parent):
    #    Parent P files FY2023 (2023-10-01) listing Sub1 and omitting divested Sub2 (from FY2022 2022-10-01);
    #    Parent Q files FY2023 (2023-01-01) listing Sub3. Even with cadence_tolerance_days=365,
    #    divested Sub2 MUST be deactivated because object=ParentP advanced to 2023-10-01!
    ex21_tbl = pa.table(
        {
            "relationship_type": ["pudl_ex21_subsidiary_of"] * 3,
            "asserted_by": ["sec:pudl-exhibit21"] * 3,
            "subject_entity_id": ["org:sub1", "org:sub2_divested", "org:sub3"],
            "object_entity_id": ["org:parent_p", "org:parent_p", "org:parent_q"],
            "valid_through": [date(2023, 10, 1), date(2022, 10, 1), date(2023, 1, 1)],
        }
    )
    assert graph.latest_filing_active(ex21_tbl, as_of=as_of, cadence_tolerance_days=365)[
        "latest_filing_active"
    ].to_pylist() == [True, False, True]

    # 4. Strict parameter validation in export_csr_parquet()
    root, _ = _build_realistic_12_table_export(tmp_path / "param_check")
    out = tmp_path / "param_out"
    for kwargs, match in (
        ({"emit_family_shards": 1}, "emit_family_shards must be a bool"),
        ({"emit_active_csr": "yes"}, "emit_active_csr must be a bool"),
        ({"emit_recent_civic_csr": 1}, "emit_recent_civic_csr must be a bool"),
        ({"include_latest_filing_active": 0}, "include_latest_filing_active must be a bool"),
        ({"recent_civic_months": 0}, "recent_civic_months must be an integer"),
        ({"recent_civic_months": -5}, "recent_civic_months must be an integer"),
        ({"recent_civic_months": 1201}, "recent_civic_months must be an integer"),
        ({"recent_civic_months": True}, "recent_civic_months must be an integer"),
        ({"max_family_shard_bytes": 0}, "max_family_shard_bytes must be a positive integer"),
        ({"max_family_shard_bytes": -100}, "max_family_shard_bytes must be a positive integer"),
        ({"max_family_shard_bytes": True}, "max_family_shard_bytes must be a positive integer"),
        ({"max_family_shard_bytes": None}, "max_family_shard_bytes must be a positive integer"),
        ({"grant_bridge_min_usd": float("nan")}, "grant_bridge_min_usd"),
        ({"grant_bridge_min_usd": -1.0}, "grant_bridge_min_usd"),
    ):
        with pytest.raises(ValueError, match=match):
            graph.export_csr_parquet(root, out, **kwargs)  # type: ignore[arg-type]
