"""Comprehensive tests for csr-v2 current-first ordering, lean active CSR, hub_class,
Dead-End #33 sentinel validation, 6-family shards, and v73 RefSpec guards/predicates."""

from __future__ import annotations

from datetime import date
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
        _edge(1, 4, kind="bank_holding_parent_of", current=True),                  # active ownership_control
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
    res = graph.export_csr_parquet(root, csr_dir)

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
    assert "node" in full_nodes.column_names  # 100% backward compatible!

    # For org:1, its outgoing slice in full_topo MUST list active links BEFORE historical/disputed edges.
    org1_row = next(r for r in full_nodes.to_pylist() if r["entity_id"] == f"org:{1:016x}")
    org1_edges = full_topo.slice(org1_row["out_offset"], org1_row["out_degree"]).to_pylist()
    org1_is_link = [(r["flags"] & graph.FLAG_IS_LINK) != 0 for r in org1_edges]
    assert org1_is_link == [True, True, True, False, False], f"Expected active-first slice, got {org1_is_link}"

    # 2. Verify all 6 canonical family shards (including grants_payments separated from ownership_control).
    assert set(res["family_shards"]) == set(graph.RELATIONSHIP_FAMILIES)
    assert res["family_shards"]["grants_payments"]["rows"] == 2  # granted_to + paid_vendor
    assert res["family_shards"]["ownership_control"]["rows"] == 3  # 2 ultimate_parent + bank_holding_parent_of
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

    # 6. Verify emit_active_csr=False omits active artifacts cleanly.
    csr_no_act = tmp_path / "csr_no_active"
    res_no_act = graph.export_csr_parquet(root, csr_no_act, emit_active_csr=False)
    assert "active" not in res_no_act
    assert not (csr_no_act / "graph_nodes_active.parquet").exists()
    assert not (csr_no_act / "graph_topology_active.parquet").exists()


def test_export_csr_parquet_empty_active_graph_when_all_edges_historical(tmp_path: Path) -> None:
    root, _ = _build_realistic_12_table_export(tmp_path)
    orgs = [{"org_id": f"org:{i:016x}", "canonical_name": f"Org {i}", "audience": "publishable"} for i in (1, 2)]
    _replace(root, "organizations", orgs)
    _replace(root, "projected_relationships", [_edge(1, 2, current=False)])

    csr_dir = tmp_path / "csr_hist_only"
    res = graph.export_csr_parquet(root, csr_dir)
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
    graph.export_csr_parquet(root, csr_dir)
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
    graph.export_csr_parquet(root, csr_dir)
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
        "bank_holding_parent_of",
        "telecom_holding_parent_of",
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

    # Cross-source PARENT_PREDICATES cycle test with bank_holding_parent_of & telecom_holding_parent_of (child -> parent).
    with duckdb.connect(":memory:") as con:
        con.register(
            "numbered",
            pa.table(
                {
                    "edge_index": [0, 1, 2],
                    "src_index": [0, 1, 2],
                    "dst_index": [1, 2, 0],
                    "kind": ["bank_holding_parent_of", "telecom_holding_parent_of", "gleif_direct_parent"],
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
