"""Tests for streaming DuckDB `search_entities` export and composite sharding (`search_export.py`)."""

from __future__ import annotations

import os
from collections.abc import Sequence
from datetime import date
from pathlib import Path

import ddk.publication as dp
import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from spicyentities import publish_public as pp
from spicyentities import search_export as se


def _empty_orgs() -> pa.Table:
    return pa.table(
        {
            "org_id": pa.array([], type=pa.string()),
            "canonical_name": pa.array([], type=pa.string()),
            "org_kind": pa.array([], type=pa.string()),
            "state": pa.array([], type=pa.string()),
            "country": pa.array([], type=pa.string()),
            "status": pa.array([], type=pa.string()),
            "audience": pa.array([], type=pa.string()),
        }
    )


def _empty_people() -> pa.Table:
    return pa.table(
        {
            "person_id": pa.array([], type=pa.string()),
            "canonical_name": pa.array([], type=pa.string()),
            "normalized_name": pa.array([], type=pa.string()),
            "primary_role": pa.array([], type=pa.string()),
            "status": pa.array([], type=pa.string()),
            "audience": pa.array([], type=pa.string()),
        }
    )


def _empty_labels() -> pa.Table:
    return pa.table(
        {
            "entity_id": pa.array([], type=pa.string()),
            "label_kind": pa.array([], type=pa.string()),
            "label": pa.array([], type=pa.string()),
            "tenure": pa.array([], type=pa.int64()),
            "entity_kind": pa.array([], type=pa.string()),
        }
    )


def _empty_identifiers() -> pa.Table:
    return pa.table(
        {
            "entity_kind": pa.array([], type=pa.string()),
            "source_system": pa.array([], type=pa.string()),
            "source_identifier": pa.array([], type=pa.string()),
            "person_id": pa.array([], type=pa.string()),
            "org_id": pa.array([], type=pa.string()),
            "audience": pa.array([], type=pa.string()),
        }
    )


def _empty_redirects() -> pa.Table:
    return pa.table(
        {
            "superseded_id": pa.array([], type=pa.string()),
            "entity_kind": pa.array([], type=pa.string()),
            "current_id": pa.array([], type=pa.string()),
            "reason": pa.array([], type=pa.string()),
            "since": pa.array([], type=pa.date32()),
        }
    )


def _rich_synthetic_tables() -> tuple[pa.Table, pa.Table, pa.Table, pa.Table, pa.Table]:
    """Build rich 5-source fixture exercising NULLs, special chars, whitespace, dedup, and enrichment."""
    orgs = pa.table(
        {
            "org_id": [
                "org:0000000000000003",
                "org:0000000000000001",
                "org:0000000000000002",
                "org:0000000000000004",
            ],
            "canonical_name": [
                "Gamma & Sons 'Quoted' \\ Path",
                "  Alpha Corp  ",
                None,
                "   \t\n\u00a0  ",
            ],
            "org_kind": ["nonprofit", "corporation", "   ", "corporation"],
            "state": ["CA", "DC", None, "NY"],
            "country": ["US", "US", "  ", None],
            "status": ["active", "active", None, "inactive"],
            "audience": ["publishable"] * 4,
        }
    )
    people = pa.table(
        {
            "person_id": [
                "person:0000000000000002",
                "person:0000000000000001",
                "person:0000000000000003",
            ],
            "canonical_name": ["Pelosi, Nancy", "Jane Doe", None],
            "normalized_name": ["nancy pelosi", "jane doe", "alias only"],
            "primary_role": ["legislator", "\t ", "lobbyist"],
            "status": ["active", None, "former"],
            "audience": ["publishable"] * 3,
        }
    )

    prefix_overhead = len("org:0000000000000001@alias@@0")
    exact_1000_utf8 = "é" * (1000 - prefix_overhead)
    over_1001_utf8 = "é" * (1001 - prefix_overhead)
    labels = pa.table(
        {
            "entity_id": [
                "org:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000002",
                "org:0000000000000002",
                "org:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000001",
                "person:0000000000000001",
                "person:0000000000000002",
                None,
                "org:0000000000000001",
                "org:0000000000000001",
            ],
            "label_kind": [
                "canonical",
                "canonical",
                "dba",
                "dba",
                "dba",
                "alias",
                "alias",
                "former",
                "alias",
                "alias",
                None,
                "alias",
            ],
            "label": [
                "Alpha Corp",
                "Alpha Corp",
                "Beta Trading",
                "Beta Trading",
                "CAFE @ MAIN: 100%",
                exact_1000_utf8,
                over_1001_utf8,
                "Smith, Jane",
                "Speaker — Nancy",
                "Dropped Null Eid",
                "Dropped Null Kind",
                None,
            ],
            "tenure": pa.array([0, 1, None, None, 0, 0, 0, None, 2, 0, 0, 0], type=pa.int64()),
            "entity_kind": [
                "organization",
                "organization",
                "organization",
                "organization",
                "organization",
                "organization",
                "organization",
                "person",
                "",
                "organization",
                "organization",
                "organization",
            ],
        }
    )

    # Identifiers: multi-scheme out-of-order, shared bare value across schemes, invalid '@', blank,
    # and overlong member_key (ek@ss@sv > 1000 chars while sv itself <= 1000 chars -> still enriches!).
    near_limit_val = "V" * 990
    identifiers = pa.table(
        {
            "entity_kind": [
                "organization",
                "organization",
                "organization",
                "organization",
                "organization",
                "organization",
                "organization",
                "person",
                "person",
            ],
            "source_system": [
                "sam",
                "ein",
                "cik",
                "bad@sys",
                "   ",
                "longsys",
                "dup",
                "bioguide",
                "fec",
            ],
            "source_identifier": [
                "UEI12345",
                "123456789",
                "123456789",  # same bare value as ein -> dedup preserving first occurrence
                "IGNORED",
                "IGNORED2",
                near_limit_val,  # len('organization@longsys@' + 990*'V') = 1011 > 1000 -> droppedOverlongKeys, still enriches!
                "org:0000000000000001",  # bare value equals holder -> deduped against index 0
                "P000197",
                "H8CA05035",
            ],
            "person_id": [
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                "person:0000000000000002",
                "person:0000000000000002",
            ],
            "org_id": [
                "org:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000003",
                "org:0000000000000001",
                None,
                None,
            ],
            "audience": ["publishable"] * 9,
        }
    )

    redirects = pa.table(
        {
            "superseded_id": ["org:0000000000000004", "person:0000000000000003"],
            "entity_kind": ["organization", ""],
            "current_id": ["org:0000000000000001", "person:0000000000000002"],
            "reason": ["merged", None],
            "since": pa.array([date(2025, 6, 15), None], type=pa.date32()),
        }
    )
    return orgs, labels, people, identifiers, redirects


def _assert_parquet_layout(
    path: Path,
    *,
    expect_dict_cols: Sequence[str] = (),
    max_rg_rows: int = se.SEARCH_PARQUET_ROW_GROUP_SIZE,
    max_rg_bytes: int = se.SEARCH_PARQUET_ROW_GROUP_MAX_BYTES,
) -> None:
    pf = pq.ParquetFile(path)
    meta = pf.metadata
    assert pf.schema_arrow == pp.SEARCH_ENTITIES_SCHEMA
    seen_dict_cols: set[str] = set()
    for rg_i in range(meta.num_row_groups):
        rg = meta.row_group(rg_i)
        assert rg.num_rows <= max_rg_rows
        if rg.num_rows > 1:
            assert rg.total_byte_size <= max_rg_bytes
        for col_i in range(rg.num_columns):
            cm = rg.column(col_i)
            assert cm.compression == "ZSTD"
            if rg.num_rows > 0:
                assert cm.has_offset_index is True, f"{path.name} rg={rg_i} col={cm.path_in_schema} missing OffsetIndex"
                st = cm.statistics if cm.is_stats_set else None
                if st is not None and st.has_min_max:
                    assert cm.has_column_index is True, f"{path.name} rg={rg_i} col={cm.path_in_schema} missing ColumnIndex"
            if cm.has_dictionary_page:
                seen_dict_cols.add(cm.path_in_schema)
                assert cm.path_in_schema not in se.SEARCH_NO_DICTIONARY_COLUMNS, (
                    f"High-cardinality column {cm.path_in_schema!r} must never be dictionary-encoded"
                )
                dict_bytes = cm.data_page_offset - cm.dictionary_page_offset
                assert dict_bytes < 64 * 1024, f"Bloated dictionary page {dict_bytes} B on {cm.path_in_schema!r}"
    for col in expect_dict_cols:
        assert col in seen_dict_cols, f"Expected low-cardinality column {col!r} to be dictionary-encoded"


def test_schema_and_constants_match_publish_public() -> None:
    """search_export constants and schema match publish_public verbatim without circular imports."""
    assert se.SEARCH_ENTITIES_SCHEMA == pp.SEARCH_ENTITIES_SCHEMA
    assert se.SEARCH_ENTITIES_SORT_KEYS == pp.SEARCH_ENTITIES_SORT_KEYS
    assert se.SEARCH_ENTITIES_SOURCES == pp.SEARCH_ENTITIES_SOURCES
    assert se.SEARCH_ENTITIES_KEY_ENCODING == pp.SEARCH_ENTITIES_KEY_ENCODING
    assert se.SEARCH_PARQUET_COMPRESSION == pp.SEARCH_PARQUET_COMPRESSION
    assert se.SEARCH_PARQUET_COMPRESSION_LEVEL == pp.SEARCH_PARQUET_COMPRESSION_LEVEL
    assert se.SEARCH_PARQUET_ROW_GROUP_SIZE == pp.SEARCH_PARQUET_ROW_GROUP_SIZE
    assert se.SEARCH_PARQUET_ROW_GROUP_MAX_BYTES == pp.SEARCH_PARQUET_ROW_GROUP_MAX_BYTES
    assert se.SEARCH_PARQUET_WRITE_PAGE_INDEX == pp.SEARCH_PARQUET_WRITE_PAGE_INDEX
    assert se.SEARCH_PARQUET_WRITE_BATCH_SIZE == 128


def test_duckdb_export_exact_row_column_type_parity_with_legacy_builder(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """100% row-for-row, column-for-column, type-for-type, and stats parity for Arrow and Parquet inputs."""
    orgs, labels, people, identifiers, redirects = _rich_synthetic_tables()

    # Legacy pure-Python reference output
    legacy_tbl, legacy_stats = pp.build_search_entities_table(
        orgs,
        labels,
        people,
        entity_identifiers=identifiers,
        entity_redirects=redirects,
    )
    legacy_written = pp._write_search_entities_parquet(legacy_tbl, tmp_path / "legacy")

    # Force multi-bucket enrichment partitioning even on small synthetic inputs to exercise hash sharding.
    monkeypatch.setattr(se, "_ENRICHMENT_ROWS_PER_BUCKET", 2)

    # 1. Arrow table inputs
    arrow_out = tmp_path / "duckdb_arrow"
    stale_file = arrow_out / "part-deadbeef0000.parquet"
    arrow_out.mkdir(parents=True, exist_ok=True)
    stale_file.write_bytes(b"stale")
    res_arrow = se.write_search_entities_duckdb(
        orgs,
        labels,
        people,
        arrow_out,
        entity_identifiers=identifiers,
        entity_redirects=redirects,
    )
    assert not stale_file.exists()
    assert res_arrow["stats"] == legacy_stats
    assert res_arrow["rows"] == legacy_written["rows"] == legacy_tbl.num_rows
    assert res_arrow["rowsBySource"] == legacy_stats["rowsBySource"]
    assert res_arrow["buildStats"] == {
        "droppedOverlongKeys": legacy_stats["droppedOverlongKeys"],
        "droppedInvalidRows": legacy_stats["droppedInvalidRows"],
        "dedupedRows": legacy_stats["dedupedRows"],
    }
    assert res_arrow["sortKey"] == list(pp.SEARCH_ENTITIES_SORT_KEYS)
    assert res_arrow["filename"] == f"part-{res_arrow['sha256'][:12]}.parquet"

    arrow_tbl = pq.read_table(res_arrow["path"])
    assert arrow_tbl.schema == legacy_tbl.schema
    assert arrow_tbl.equals(legacy_tbl)

    # 2. Parquet path inputs
    pq_in_dir = tmp_path / "inputs"
    pq_in_dir.mkdir()
    p_orgs = pq_in_dir / "organizations.parquet"
    p_labels = pq_in_dir / "entity_labels.parquet"
    p_people = pq_in_dir / "people.parquet"
    p_idents = pq_in_dir / "entity_identifiers.parquet"
    p_redir = pq_in_dir / "entity_redirects.parquet"
    pq.write_table(orgs, p_orgs)
    pq.write_table(labels, p_labels)
    pq.write_table(people, p_people)
    pq.write_table(identifiers, p_idents)
    pq.write_table(redirects, p_redir)

    res_pq = se.write_search_entities_duckdb(
        p_orgs,
        p_labels,
        p_people,
        tmp_path / "duckdb_parquet",
        entity_identifiers=p_idents,
        entity_redirects=p_redir,
    )
    assert res_pq["stats"] == legacy_stats
    assert res_pq["sha256"] == res_arrow["sha256"]
    assert res_pq["path"].read_bytes() == res_arrow["path"].read_bytes()

    pq_tbl = pq.read_table(res_pq["path"])
    assert pq_tbl.schema == legacy_tbl.schema
    assert pq_tbl.equals(legacy_tbl)

    # 3. Verify DuckDB EXCEPT parity == 0 in both directions and publish_public audit passes cleanly.
    con = duckdb.connect()
    try:
        d1 = con.execute(
            f"SELECT COUNT(*) FROM (SELECT * FROM read_parquet('{res_pq['path'].as_posix()}') "
            f"EXCEPT SELECT * FROM read_parquet('{legacy_written['path'].as_posix()}'))"
        ).fetchone()[0]
        d2 = con.execute(
            f"SELECT COUNT(*) FROM (SELECT * FROM read_parquet('{legacy_written['path'].as_posix()}') "
            f"EXCEPT SELECT * FROM read_parquet('{res_pq['path'].as_posix()}'))"
        ).fetchone()[0]
        assert d1 == 0 and d2 == 0
    finally:
        con.close()

    _assert_parquet_layout(res_pq["path"])
    pub_orgs = pc.unique(orgs["org_id"])
    pub_people = pc.unique(people["person_id"])
    pub_entities = pc.unique(pa.chunked_array([pub_orgs, pub_people]))
    n_aud, violations = pp._audit_search_entities_parquet(
        res_pq["path"],
        pub_orgs_arr=pub_orgs,
        pub_people_arr=pub_people,
        pub_entities_arr=pub_entities,
        orgs_rows=orgs.num_rows,
        people_rows=people.num_rows,
        labels_rows=labels.num_rows,
        identifiers_rows=identifiers.num_rows,
        redirects_rows=redirects.num_rows,
        require_zstd_and_sort=True,
    )
    assert n_aud == legacy_tbl.num_rows
    assert violations == []


def test_duckdb_export_minimal_columns_and_string_bool_tenure_variants(tmp_path: Path) -> None:
    """Missing optional columns and string/bool/missing tenure variants match legacy builder 100%."""
    orgs = pa.table(
        {
            "org_id": ["org:0000000000000001"],
            "canonical_name": ["Minimal Org"],
            "audience": ["publishable"],
        }
    )
    people = pa.table(
        {
            "person_id": ["person:0000000000000001"],
            "canonical_name": ["Minimal Person"],
            "audience": ["publishable"],
        }
    )

    # Variant A: string-typed tenure with NULL vs "" collision, floats, whitespace integers, and invalid strings
    str_labels = pa.table(
        {
            "entity_id": [
                "org:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000001",
                "person:0000000000000001",
            ],
            "label_kind": ["alias", "alias", "former", "dba", "alias"],
            "label": ["Dup", "Dup", "FloatTenure", "SpacedInt", "TextTenure"],
            "tenure": pa.array([None, "", "1.5", " 42 ", "not-an-int"], type=pa.string()),
        }
    )
    leg_a, leg_a_stats = pp.build_search_entities_table(orgs, str_labels, people)
    res_a = se.write_search_entities_duckdb(orgs, str_labels, people, tmp_path / "var_a")
    assert res_a["stats"] == leg_a_stats
    assert pq.read_table(res_a["path"]).equals(leg_a)

    # Variant B: bool-typed tenure + missing entity_kind column
    bool_labels = pa.table(
        {
            "entity_id": ["org:0000000000000001", "person:0000000000000001"],
            "label_kind": ["alias", "alias"],
            "label": ["BoolOrg", "BoolPerson"],
            "tenure": pa.array([True, None], type=pa.bool_()),
        }
    )
    leg_b, leg_b_stats = pp.build_search_entities_table(orgs, bool_labels, people)
    res_b = se.write_search_entities_duckdb(orgs, bool_labels, people, tmp_path / "var_b")
    assert res_b["stats"] == leg_b_stats
    assert pq.read_table(res_b["path"]).equals(leg_b)

    # Variant C: no tenure column, minimal redirects without since/reason/entity_kind, self-redirect
    no_tenure_labels = pa.table(
        {
            "entity_id": ["org:0000000000000001"],
            "label_kind": ["alias"],
            "label": ["NoTenure"],
        }
    )
    min_redirects = pa.table(
        {
            "superseded_id": ["org:0000000000000001"],
            "current_id": ["org:0000000000000001"],
        }
    )
    leg_c, leg_c_stats = pp.build_search_entities_table(
        orgs, no_tenure_labels, people, entity_redirects=min_redirects
    )
    res_c = se.write_search_entities_duckdb(
        orgs, no_tenure_labels, people, tmp_path / "var_c", entity_redirects=min_redirects
    )
    assert res_c["stats"] == leg_c_stats
    assert pq.read_table(res_c["path"]).equals(leg_c)


def test_duckdb_export_empty_tables_and_all_dropped_labels(tmp_path: Path) -> None:
    """Zero-row inputs and all-invalid/overlong labels export cleanly with exact schema."""
    res_empty = se.write_search_entities_duckdb(
        _empty_orgs(),
        _empty_labels(),
        _empty_people(),
        tmp_path / "empty_single",
        entity_identifiers=_empty_identifiers(),
        entity_redirects=_empty_redirects(),
    )
    assert res_empty["rows"] == 0
    assert res_empty["stats"]["rowsTotal"] == 0
    tbl_empty = pq.read_table(res_empty["path"])
    assert tbl_empty.num_rows == 0
    assert tbl_empty.schema == pp.SEARCH_ENTITIES_SCHEMA

    res_sharded_empty = se.write_search_entities_sharded(
        _empty_orgs(),
        _empty_labels(),
        _empty_people(),
        tmp_path / "empty_sharded",
    )
    assert res_sharded_empty["rows"] == 0
    assert res_sharded_empty["shardCount"] == 0
    assert res_sharded_empty["shards"] == []

    # All labels dropped (null/overlong) while orgs remain valid
    orgs = pa.table(
        {
            "org_id": ["org:0000000000000001"],
            "canonical_name": ["Solo Org"],
            "audience": ["publishable"],
        }
    )
    dropped_labels = pa.table(
        {
            "entity_id": [None, "org:0000000000000001"],
            "label_kind": ["alias", "alias"],
            "label": ["NullEid", "X" * 1005],
            "tenure": pa.array([0, 0], type=pa.int64()),
        }
    )
    leg, leg_stats = pp.build_search_entities_table(orgs, dropped_labels, _empty_people())
    res = se.write_search_entities_duckdb(orgs, dropped_labels, _empty_people(), tmp_path / "all_dropped_lbl")
    assert res["stats"] == leg_stats
    assert pq.read_table(res["path"]).equals(leg)


def test_duckdb_export_privacy_and_invariant_fail_closed(tmp_path: Path) -> None:
    """Every privacy leak, missing audience, bad spine ID, duplicate key, or >16 MiB row fails closed."""
    pub_orgs = pa.table(
        {
            "org_id": ["org:0000000000000001"],
            "canonical_name": ["Alpha Corp"],
            "audience": ["publishable"],
        }
    )
    pub_people = pa.table(
        {
            "person_id": ["person:0000000000000001"],
            "canonical_name": ["Adams, John"],
            "audience": ["publishable"],
        }
    )
    empty_lbl = _empty_labels()

    # 1. Non-publishable audience on orgs / people / identifiers / labels
    priv_orgs = pub_orgs.set_column(2, "audience", pa.array(["internal_evidence_only"]))
    with pytest.raises(pp.PrivacyAuditError, match="audience != 'publishable'"):
        se.write_search_entities_duckdb(priv_orgs, empty_lbl, pub_people, tmp_path / "c1")

    with pytest.raises(pp.PrivacyAuditError, match="required 'audience' column is missing"):
        se.write_search_entities_duckdb(pub_orgs.drop_columns(["audience"]), empty_lbl, pub_people, tmp_path / "c2")

    with pytest.raises(pp.PrivacyAuditError, match="required 'audience' column is missing"):
        se.write_search_entities_duckdb(pub_orgs, empty_lbl, pub_people.drop_columns(["audience"]), tmp_path / "c3")

    priv_lbl = pa.table(
        {
            "entity_id": ["org:0000000000000001"],
            "label_kind": ["alias"],
            "label": ["Secret"],
            "audience": ["internal_evidence_only"],
        }
    )
    with pytest.raises(pp.PrivacyAuditError, match="audience != 'publishable'"):
        se.write_search_entities_duckdb(pub_orgs, priv_lbl, pub_people, tmp_path / "c4")

    # 2. Non-publishable entity references in labels / identifiers / redirects
    leaked_lbl = pa.table(
        {
            "entity_id": ["person:9999999999999999"],
            "label_kind": ["canonical"],
            "label": ["Private Citizen"],
        }
    )
    with pytest.raises(pp.PrivacyAuditError, match="non-publishable entity_id"):
        se.write_search_entities_duckdb(pub_orgs, leaked_lbl, pub_people, tmp_path / "c5")

    leaked_id_p = pa.table(
        {
            "entity_kind": ["person"],
            "source_system": ["bioguide"],
            "source_identifier": ["X000001"],
            "person_id": ["person:9999999999999999"],
            "org_id": [None],
        }
    )
    with pytest.raises(pp.PrivacyAuditError, match="non-publishable person_id"):
        se.write_search_entities_duckdb(
            pub_orgs, empty_lbl, pub_people, tmp_path / "c6", entity_identifiers=leaked_id_p
        )

    leaked_id_o = pa.table(
        {
            "entity_kind": ["organization"],
            "source_system": ["ein"],
            "source_identifier": ["000000000"],
            "person_id": [None],
            "org_id": ["org:9999999999999999"],
        }
    )
    with pytest.raises(pp.PrivacyAuditError, match="non-publishable org_id"):
        se.write_search_entities_duckdb(
            pub_orgs, empty_lbl, pub_people, tmp_path / "c7", entity_identifiers=leaked_id_o
        )

    null_holder_id = pa.table(
        {
            "entity_kind": ["organization"],
            "source_system": ["ein"],
            "source_identifier": ["123456789"],
            "person_id": [None],
            "org_id": [None],
        }
    )
    with pytest.raises(pp.PrivacyAuditError, match="non-publishable holder"):
        se.write_search_entities_duckdb(
            pub_orgs, empty_lbl, pub_people, tmp_path / "c8", entity_identifiers=null_holder_id
        )

    leaked_rd_sup = pa.table(
        {"superseded_id": ["org:9999999999999999"], "current_id": ["org:0000000000000001"]}
    )
    with pytest.raises(pp.PrivacyAuditError, match="non-publishable superseded_id"):
        se.write_search_entities_duckdb(
            pub_orgs, empty_lbl, pub_people, tmp_path / "c9", entity_redirects=leaked_rd_sup
        )

    leaked_rd_cur = pa.table(
        {"superseded_id": ["org:0000000000000001"], "current_id": ["org:9999999999999999"]}
    )
    with pytest.raises(pp.PrivacyAuditError, match="non-publishable current_id"):
        se.write_search_entities_duckdb(
            pub_orgs, empty_lbl, pub_people, tmp_path / "c10", entity_redirects=leaked_rd_cur
        )

    # 3. Duplicate spine IDs & duplicate entity_identifiers member_key
    dup_orgs = pa.table(
        {
            "org_id": ["org:0000000000000001", "org:0000000000000001"],
            "canonical_name": ["A", "B"],
            "audience": ["publishable", "publishable"],
        }
    )
    with pytest.raises(pp.PrivacyAuditError, match="duplicate entity ID"):
        se.write_search_entities_duckdb(dup_orgs, empty_lbl, pub_people, tmp_path / "c11")

    dup_idents = pa.table(
        {
            "entity_kind": ["organization", "organization"],
            "source_system": ["ein", "ein"],
            "source_identifier": ["123456789", "123456789"],
            "person_id": [None, None],
            "org_id": ["org:0000000000000001", "org:0000000000000001"],
        }
    )
    c12 = tmp_path / "c12"
    with pytest.raises(pp.PrivacyAuditError, match="duplicate \\(source_id, member_key\\)"):
        se.write_search_entities_duckdb(pub_orgs, empty_lbl, pub_people, c12, entity_identifiers=dup_idents)
    assert list(c12.glob("*")) == []  # staged .tmp cleaned up on failure

    # 4. Oversized row text (> 16 MiB) fails closed
    huge_orgs = pa.table(
        {
            "org_id": ["org:0000000000000001"],
            "canonical_name": ["A" * (6 * 1024 * 1024)],  # title + summary + body = 18 MiB > 16 MiB
            "audience": ["publishable"],
        }
    )
    c13 = tmp_path / "c13"
    with pytest.raises(pp.PrivacyAuditError, match="row text size exceeds"):
        se.write_search_entities_duckdb(huge_orgs, empty_lbl, pub_people, c13)
    assert list(c13.glob("*")) == []


def test_selective_dictionary_bounded_row_groups_and_long_string_page_index(tmp_path: Path) -> None:
    """Enforces selective dicts, <= 32,768 rows/RG, uncompressed byte cap, and 100% OffsetIndex."""
    # 1. Row-count cap (40,000 rows -> 2 row groups of 32,768 + 7,232) & selective dict check
    n = 40_000
    orgs = pa.table(
        {
            "org_id": [f"org:{i:016d}" for i in reversed(range(n))],
            "canonical_name": [f"Organization Number {i}" for i in reversed(range(n))],
            "org_kind": [["corporation", "nonprofit"][i % 2] for i in range(n)],
            "state": [["CA", "NY", "DC", "TX"][i % 4] for i in range(n)],
            "status": ["active"] * n,
            "audience": ["publishable"] * n,
        }
    )
    written = se.write_search_entities_duckdb(orgs, _empty_labels(), _empty_people(), tmp_path / "rg_rows")
    assert written["rowGroups"] == 2
    assert written["maxRowGroupRows"] == se.SEARCH_PARQUET_ROW_GROUP_SIZE
    assert written["maxRowGroupUncompressedBytes"] <= se.SEARCH_PARQUET_ROW_GROUP_MAX_BYTES
    _assert_parquet_layout(
        written["path"],
        expect_dict_cols=(
            "source_id",
            "entity_kinds.list.element",
            "org_kinds.list.element",
            "states.list.element",
            "org_kind",
            "state",
            "status",
        ),
    )
    pf = pq.ParquetFile(written["path"])
    mk_idx = pf.schema_arrow.names.index("member_key")
    assert pf.metadata.row_group(0).column(mk_idx).statistics.max < pf.metadata.row_group(1).column(mk_idx).statistics.min

    # 2. Uncompressed byte cap + >4096-byte string (PyArrow kDefaultMaxStatisticsSize asymmetry)
    wide_n = 200
    wide_orgs = pa.table(
        {
            "org_id": [f"org:{i:016d}" for i in range(wide_n)],
            "canonical_name": [
                ("zzz-long-" + ("Z" * 5_000)) if i == 0 else (f"Wide Org {i:04d} " + ("X" * 400))
                for i in range(wide_n)
            ],
            "org_kind": ["corporation"] * wide_n,
            "state": ["CA"] * wide_n,
            "audience": ["publishable"] * wide_n,
        }
    )
    byte_cap = 32 * 1024
    written_wide = se.write_search_entities_duckdb(
        wide_orgs,
        _empty_labels(),
        _empty_people(),
        tmp_path / "rg_bytes",
        max_row_group_bytes=byte_cap,
    )
    assert written_wide["rowGroups"] > 1
    assert written_wide["maxRowGroupUncompressedBytes"] <= byte_cap
    _assert_parquet_layout(written_wide["path"], max_rg_bytes=byte_cap)
    # Confirm publish_public._check_sorted_and_stats accepts >4096-byte body with OffsetIndex intact
    assert (
        pp._check_sorted_and_stats(
            written_wide["path"],
            pq.read_table(written_wide["path"]),
            pp.SEARCH_ENTITIES_SORT_KEYS,
            written_wide["filename"],
            max_row_group_rows=se.SEARCH_PARQUET_ROW_GROUP_SIZE,
            max_row_group_bytes=byte_cap,
        )
        == []
    )


def test_write_search_entities_sharded_unique_partitions_size_cap_and_union_parity(tmp_path: Path) -> None:
    """Sharded writer emits unique (source_id, shard_bucket) <= max_shard_bytes shards with lossless union parity."""
    n_orgs = 3_500
    n_people = 1_500
    orgs = pa.table(
        {
            "org_id": [f"org:{i:016x}" for i in reversed(range(n_orgs))],
            "canonical_name": [f"Synthetic Organization {i:05d} " + (f"Desc-{i * 7919 % 99991:05d} " * 4) for i in reversed(range(n_orgs))],
            "org_kind": [["corporation", "nonprofit", "trade_association"][i % 3] for i in range(n_orgs)],
            "state": [["CA", "NY", "TX", "DC", "VA"][i % 5] for i in range(n_orgs)],
            "country": ["US"] * n_orgs,
            "status": ["active"] * n_orgs,
            "audience": ["publishable"] * n_orgs,
        }
    )
    people = pa.table(
        {
            "person_id": [f"person:{i:016x}" for i in reversed(range(n_people))],
            "canonical_name": [f"Person_{i:05d}, Example {i * 104729 % 999983}" for i in reversed(range(n_people))],
            "normalized_name": [f"example person_{i:05d}" for i in reversed(range(n_people))],
            "primary_role": [["lobbyist", "legislator", "witness"][i % 3] for i in range(n_people)],
            "status": ["active"] * n_people,
            "audience": ["publishable"] * n_people,
        }
    )
    labels = pa.table(
        {
            "entity_id": [f"org:{i:016x}" for i in range(0, n_orgs, 2)],
            "label_kind": ["dba" if i % 4 == 0 else "alias" for i in range(0, n_orgs, 2)],
            "label": [f"Alias Name {i:05d} Holding LLC" for i in range(0, n_orgs, 2)],
            "tenure": pa.array([i % 3 for i in range(0, n_orgs, 2)], type=pa.int64()),
            "entity_kind": ["organization"] * (n_orgs // 2),
        }
    )
    identifiers = pa.table(
        {
            "entity_kind": ["organization"] * n_orgs + ["person"] * n_people,
            "source_system": ["ein"] * n_orgs + ["bioguide"] * n_people,
            "source_identifier": [f"{100000000 + i}" for i in range(n_orgs)]
            + [f"B{i:06d}" for i in range(n_people)],
            "person_id": [None] * n_orgs + [f"person:{i:016x}" for i in range(n_people)],
            "org_id": [f"org:{i:016x}" for i in range(n_orgs)] + [None] * n_people,
            "audience": ["publishable"] * (n_orgs + n_people),
        }
    )
    redirects = pa.table(
        {
            "superseded_id": ["org:0000000000000001", "org:0000000000000002"],
            "entity_kind": ["organization", "organization"],
            "current_id": ["org:0000000000000000", "org:0000000000000000"],
            "reason": ["merged", "renamed"],
            "since": pa.array([date(2026, 1, 1), date(2026, 2, 1)], type=pa.date32()),
        }
    )

    single_dir = tmp_path / "single"
    sharded_dir = tmp_path / "sharded"
    sharded_dir.mkdir(parents=True, exist_ok=True)
    stale_flat = sharded_dir / "part-000000000000.parquet"
    stale_flat.write_bytes(b"stale-flat")
    stale_nested_dir = sharded_dir / "source_id=stale_source" / "shard_bucket=99"
    stale_nested_dir.mkdir(parents=True, exist_ok=True)
    stale_nested = stale_nested_dir / "part-deadbeef0000.parquet"
    stale_nested.write_bytes(b"stale-nested")
    dataset_sidecar = sharded_dir / "dataset.json"
    dataset_sidecar.write_text('{"keep": true}\n', encoding="utf-8")

    single = se.write_search_entities_duckdb(
        orgs,
        labels,
        people,
        single_dir,
        entity_identifiers=identifiers,
        entity_redirects=redirects,
    )

    # Small cap (96 KiB) forces multi-bucket splitting across multiple sources AND exercises fallback splitting.
    max_shard_bytes = 96 * 1024
    sharded = se.write_search_entities_sharded(
        orgs,
        labels,
        people,
        sharded_dir,
        entity_identifiers=identifiers,
        entity_redirects=redirects,
        max_shard_bytes=max_shard_bytes,
    )
    assert not stale_flat.exists()
    assert not stale_nested.exists()
    assert not (sharded_dir / "source_id=stale_source").exists()
    assert dataset_sidecar.is_file()  # unrelated files untouched
    assert sharded["partitionKeys"] == ["source_id", "shard_bucket"]
    assert sharded["rows"] == single["rows"]
    assert sharded["stats"] == single["stats"]
    assert sharded["shardCount"] > 5  # at least one source split into >= 2 buckets
    assert sharded["maxShardActualBytes"] <= max_shard_bytes

    seen_partitions: set[tuple[str, str]] = set()
    prev_max_by_source: dict[str, str] = {}
    buckets_by_source: dict[str, list[str]] = {}
    for entry in sharded["shards"]:
        pvals = entry["partitionValues"]
        assert set(pvals) == {"source_id", "shard_bucket"}
        pkey = (pvals["source_id"], pvals["shard_bucket"])
        assert pkey not in seen_partitions, f"Duplicate partition tuple {pkey!r}"
        seen_partitions.add(pkey)

        buckets_by_source.setdefault(entry["sourceId"], []).append(entry["shardBucket"])
        assert entry["bytes"] <= max_shard_bytes
        assert entry["partId"] == f"source_id={entry['sourceId']}/shard_bucket={entry['shardBucket']}"
        assert entry["filename"] == f"part-{entry['sha256'][:12]}.parquet"
        assert pp._SEARCH_PART_FILENAME_RE.fullmatch(entry["filename"]) is not None
        expected_path = (
            sharded_dir
            / f"source_id={entry['sourceId']}"
            / f"shard_bucket={entry['shardBucket']}"
            / entry["filename"]
        )
        assert entry["path"] == expected_path
        assert entry["path"].is_file()
        assert entry["minMemberKey"] <= entry["maxMemberKey"]
        if entry["sourceId"] in prev_max_by_source:
            assert prev_max_by_source[entry["sourceId"]] < entry["minMemberKey"]
        prev_max_by_source[entry["sourceId"]] = entry["maxMemberKey"]

        _assert_parquet_layout(entry["path"])
        # Validate DDK ExternalParquetObjectSpec partition_values & Hive remote_key compatibility
        spec = dp.ExternalParquetObjectSpec(
            table_name="search_entities",
            remote_key=f"spicyentities/releases/test/search_entities/{entry['partId']}/{entry['filename']}",
            sha256=entry["sha256"],
            size=entry["bytes"],
            rows=entry["rows"],
            partition_values=pvals,
        )
        assert dict(spec.partition_values) == pvals

    # Sequential 2-digit zero-padded buckets starting at "00" per non-empty source
    for src, buckets in buckets_by_source.items():
        assert buckets == [f"{i:02d}" for i in range(len(buckets))], f"Non-sequential buckets for {src}: {buckets}"
    assert len(buckets_by_source["organizations"]) >= 2

    # Lossless union parity vs single-file DuckDB output (both DuckDB EXCEPT and sorted Arrow equality)
    con = duckdb.connect()
    try:
        glob_path = (sharded_dir / "source_id=*" / "shard_bucket=*" / "part-*.parquet").as_posix()
        d1 = con.execute(
            f"SELECT COUNT(*) FROM (SELECT * FROM read_parquet('{glob_path}', hive_partitioning=false) "
            f"EXCEPT SELECT * FROM read_parquet('{single['path'].as_posix()}'))"
        ).fetchone()[0]
        d2 = con.execute(
            f"SELECT COUNT(*) FROM (SELECT * FROM read_parquet('{single['path'].as_posix()}') "
            f"EXCEPT SELECT * FROM read_parquet('{glob_path}', hive_partitioning=false))"
        ).fetchone()[0]
        assert d1 == 0 and d2 == 0
    finally:
        con.close()

    union_tbl = pa.concat_tables([pq.read_table(s["path"]) for s in sharded["shards"]])
    single_tbl = pq.read_table(single["path"])
    assert union_tbl.schema == single_tbl.schema
    assert union_tbl.equals(single_tbl)


def test_write_search_entities_sharded_single_huge_row_terminates_cleanly(tmp_path: Path) -> None:
    """A single row exceeding max_shard_bytes terminates cleanly (solo and mixed) without recursion loops."""
    # High-entropy-like non-repeating payload so even ZSTD-3 output exceeds tight max_shard_bytes.
    huge_payload = "".join(f"{(i * 2654435761) & 0xFFFFFFFF:08x}" for i in range(8_000))  # 64 KiB incompressible hex

    # 1. Solo 1-row org exceeding max_shard_bytes
    solo_orgs = pa.table(
        {
            "org_id": ["org:0000000000000001"],
            "canonical_name": [huge_payload],
            "audience": ["publishable"],
        }
    )
    cap = 16 * 1024
    res_solo = se.write_search_entities_sharded(
        solo_orgs,
        _empty_labels(),
        _empty_people(),
        tmp_path / "solo_huge",
        max_shard_bytes=cap,
    )
    assert res_solo["shardCount"] == 1
    assert res_solo["rows"] == 1
    assert res_solo["shards"][0]["rows"] == 1
    assert res_solo["shards"][0]["bytes"] > cap
    assert res_solo["shards"][0]["partId"] == "source_id=organizations/shard_bucket=00"
    _assert_parquet_layout(res_solo["shards"][0]["path"])

    # 2. Mixed table: normal small rows + 1 huge row -> isolates huge row into its own 1-row shard cleanly
    mixed_orgs = pa.table(
        {
            "org_id": [f"org:{i:016d}" for i in range(12)],
            "canonical_name": [huge_payload if i == 5 else f"Small Org {i:02d}" for i in range(12)],
            "audience": ["publishable"] * 12,
        }
    )
    res_mixed = se.write_search_entities_sharded(
        mixed_orgs,
        _empty_labels(),
        _empty_people(),
        tmp_path / "mixed_huge",
        max_shard_bytes=cap,
    )
    assert res_mixed["rows"] == 12
    assert res_mixed["shardCount"] >= 2
    for shard in res_mixed["shards"]:
        if shard["rows"] > 1:
            assert shard["bytes"] <= cap
    single_mixed = se.write_search_entities_duckdb(
        mixed_orgs,
        _empty_labels(),
        _empty_people(),
        tmp_path / "mixed_single",
    )
    union_tbl = pa.concat_tables([pq.read_table(s["path"]) for s in res_mixed["shards"]])
    assert union_tbl.equals(pq.read_table(single_mixed["path"]))


def test_write_search_entities_sharded_partial_empty_sources_and_stale_pruning(tmp_path: Path) -> None:
    """Sharded mode emits only non-empty sources and prunes stale source/bucket dirs on rewrite."""
    orgs = pa.table(
        {
            "org_id": ["org:0000000000000001", "org:0000000000000002"],
            "canonical_name": ["Alpha Org", "Beta Org"],
            "org_kind": ["corporation", "nonprofit"],
            "state": ["CA", "NY"],
            "audience": ["publishable", "publishable"],
        }
    )
    people = pa.table(
        {
            "person_id": ["person:0000000000000001"],
            "canonical_name": ["Doe, Jane"],
            "primary_role": ["lobbyist"],
            "audience": ["publishable"],
        }
    )
    out_dir = tmp_path / "partial_sharded"
    # Seed a stale source directory that should be pruned once the new 2-source write commits.
    stale_lbl_dir = out_dir / "source_id=entity_labels" / "shard_bucket=00"
    stale_lbl_dir.mkdir(parents=True, exist_ok=True)
    (stale_lbl_dir / "part-111111111111.parquet").write_bytes(b"old-labels")

    res = se.write_search_entities_sharded(
        orgs,
        _empty_labels(),
        people,
        out_dir,
        entity_identifiers=None,
        entity_redirects=None,
    )
    assert res["rows"] == 3
    assert res["shardCount"] == 2
    assert [s["partId"] for s in res["shards"]] == [
        "source_id=organizations/shard_bucket=00",
        "source_id=people/shard_bucket=00",
    ]
    assert not (out_dir / "source_id=entity_labels").exists()

    single = se.write_search_entities_duckdb(orgs, _empty_labels(), people, tmp_path / "partial_single")
    union_tbl = pa.concat_tables([pq.read_table(s["path"]) for s in res["shards"]])
    assert union_tbl.equals(pq.read_table(single["path"]))


def test_glob_metacharacter_paths_temp_dir_and_input_parquet(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Paths containing glob metacharacters (`dir[1]`) work cleanly for temp_directory and input Parquets."""
    orgs, labels, people, identifiers, redirects = _rich_synthetic_tables()
    legacy_tbl, legacy_stats = pp.build_search_entities_table(
        orgs,
        labels,
        people,
        entity_identifiers=identifiers,
        entity_redirects=redirects,
    )

    # Exercise multi-bucket enrichment inside a glob-metacharacter temp_directory AND input directory.
    monkeypatch.setattr(se, "_ENRICHMENT_ROWS_PER_BUCKET", 2)
    in_dir = tmp_path / "inputs[1]"
    in_dir.mkdir(parents=True, exist_ok=True)
    spill_parent = tmp_path / "dir[1]"
    spill_parent.mkdir(parents=True, exist_ok=True)

    p_orgs = in_dir / "organizations.parquet"
    p_labels = in_dir / "entity_labels.parquet"
    p_people = in_dir / "people.parquet"
    p_idents = in_dir / "entity_identifiers.parquet"
    p_redir = in_dir / "entity_redirects.parquet"
    pq.write_table(orgs, p_orgs)
    pq.write_table(labels, p_labels)
    pq.write_table(people, p_people)
    pq.write_table(identifiers, p_idents)
    pq.write_table(redirects, p_redir)

    res_single = se.write_search_entities_duckdb(
        p_orgs,
        p_labels,
        p_people,
        tmp_path / "out_single[1]",
        entity_identifiers=p_idents,
        entity_redirects=p_redir,
        temp_directory=spill_parent,
    )
    assert res_single["stats"] == legacy_stats
    assert pq.read_table(res_single["path"]).equals(legacy_tbl)

    res_sharded = se.write_search_entities_sharded(
        p_orgs,
        p_labels,
        p_people,
        tmp_path / "out_sharded[1]",
        entity_identifiers=p_idents,
        entity_redirects=p_redir,
        temp_directory=spill_parent,
    )
    assert res_sharded["stats"] == legacy_stats
    union_tbl = pa.concat_tables([pq.read_table(s["path"]) for s in res_sharded["shards"]])
    assert union_tbl.equals(legacy_tbl)


def test_missing_required_columns_fail_closed(tmp_path: Path) -> None:
    """Missing required columns on non-empty tables raise KeyError instead of silently dropping rows."""
    pub_orgs = pa.table(
        {
            "org_id": ["org:0000000000000001"],
            "canonical_name": ["Alpha Corp"],
            "audience": ["publishable"],
        }
    )
    pub_people = pa.table(
        {
            "person_id": ["person:0000000000000001"],
            "canonical_name": ["Doe, Jane"],
            "audience": ["publishable"],
        }
    )
    pub_labels = pa.table(
        {
            "entity_id": ["org:0000000000000001"],
            "label_kind": ["alias"],
            "label": ["Alpha"],
        }
    )
    pub_redirects = pa.table(
        {
            "superseded_id": ["org:0000000000000001"],
            "current_id": ["org:0000000000000001"],
        }
    )

    for col in ("org_id", "canonical_name"):
        out = tmp_path / f"missing_org_{col}"
        with pytest.raises(KeyError, match=col):
            se.write_search_entities_duckdb(pub_orgs.drop_columns([col]), _empty_labels(), pub_people, out)
        assert list(out.glob("*")) == []

    for col in ("person_id", "canonical_name"):
        out = tmp_path / f"missing_ppl_{col}"
        with pytest.raises(KeyError, match=col):
            se.write_search_entities_duckdb(pub_orgs, _empty_labels(), pub_people.drop_columns([col]), out)
        assert list(out.glob("*")) == []

    for col in ("entity_id", "label_kind", "label"):
        out = tmp_path / f"missing_lbl_{col}"
        with pytest.raises(KeyError, match=col):
            se.write_search_entities_duckdb(pub_orgs, pub_labels.drop_columns([col]), pub_people, out)
        assert list(out.glob("*")) == []

    for col in ("superseded_id", "current_id"):
        out = tmp_path / f"missing_rd_{col}"
        with pytest.raises(KeyError, match=col):
            se.write_search_entities_duckdb(
                pub_orgs,
                _empty_labels(),
                pub_people,
                out,
                entity_redirects=pub_redirects.drop_columns([col]),
            )
        assert list(out.glob("*")) == []


def test_ring1_entity_centric_search_export_single_and_sharded_parity(tmp_path: Path) -> None:
    """Ring-1 entity-centric mode emits only Ring-1 orgs + all people, folds non-matching_alias aliases into body,
    preserves exact 27-column SEARCH_ENTITIES_SCHEMA, and matches single vs sharded 100%."""
    orgs = pa.table(
        {
            "org_id": [
                "org:0000000000000001",      # Ring 1: Tier-1 org:*
                "ref_org:1000000000000001",  # Ring 1: ref_org with non-state_charter (EIN)
                "ref_org:1000000000000002",  # Ring 1: ref_org with state_charter only, but degree>=1 in projected_relationships
                "ref_org:2000000000000001",  # Ring 2: cold state_charter-only degree==0 -> EXCLUDED
                "ref_org:2000000000000002",  # Ring 2: no identifiers, degree==0 -> EXCLUDED
            ],
            "canonical_name": [
                "Alpha Holdings Corp",
                "Beacon Research Institute",
                "Graph Linked Charter LLC",
                "Cold Charter One LLC",
                "Cold Unlinked Ref Org",
            ],
            "org_kind": [
                "corporation",
                "nonprofit",
                "state_registered_entity",
                "state_registered_entity",
                "state_registered_entity",
            ],
            "state": ["DE", "MA", "CT", "CT", "WY"],
            "country": ["US"] * 5,
            "status": ["active"] * 5,
            "audience": ["publishable"] * 5,
        }
    )
    people = pa.table(
        {
            "person_id": ["person:0000000000000001"],
            "canonical_name": ["Doe, Jane"],
            "normalized_name": ["jane doe"],
            "primary_role": ["legislator"],
            "status": ["active"],
            "audience": ["publishable"],
        }
    )
    labels = pa.table(
        {
            "entity_id": [
                "org:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000001",
                "org:0000000000000001",
                "person:0000000000000001",
                "person:0000000000000001",
            ],
            "label_kind": ["canonical", "dba", "dba", "former", "matching_alias", "alias", "matching_alias"],
            "label": [
                "Alpha Holdings Corp",       # canonical -> MUST NOT duplicate canonical_name in body
                "alpha holdings corp",       # case-insensitive duplicate of canonical_name -> MUST NOT duplicate
                "Alpha Global Ventures",
                "Old Alpha Systems",
                "SECRET_MATCHING_ALIAS_ORG",
                "J. Q. Doe",
                "SECRET_MATCHING_ALIAS_PERSON",
            ],
            "tenure": pa.array([0, 0, 0, 1, 0, 0, 0], type=pa.int64()),
            "entity_kind": ["organization"] * 5 + ["person", "person"],
        }
    )
    identifiers = pa.table(
        {
            "entity_kind": ["organization", "organization", "organization", "organization", "person"],
            "source_system": ["sam", "ein", "state_charter", "state_charter", "bioguide"],
            "source_identifier": ["SAM0001", "123456789", "US-CT|7777", "US-CT|9999", "D000001"],
            "person_id": [None, None, None, None, "person:0000000000000001"],
            "org_id": [
                "org:0000000000000001",
                "ref_org:1000000000000001",
                "ref_org:1000000000000002",
                "ref_org:2000000000000001",
                None,
            ],
            "audience": ["publishable"] * 5,
        }
    )
    projected = pa.table(
        {
            "subject_entity_id": ["ref_org:1000000000000002"],
            "object_entity_id": ["org:0000000000000001"],
            "relationship_type": ["subsidiary_of"],
            "audience": ["publishable"],
        }
    )

    # Test both ring1_entity_centric=True and ring1_only=True + sources=SEARCH_ENTITIES_RING1_SOURCES
    single = se.write_search_entities_duckdb(
        orgs,
        labels,
        people,
        tmp_path / "ring1_single",
        entity_identifiers=identifiers,
        projected_relationships=projected,
        ring1_entity_centric=True,
    )
    sharded = se.write_search_entities_sharded(
        orgs,
        labels,
        people,
        tmp_path / "ring1_sharded",
        entity_identifiers=identifiers,
        projected_relationships=projected,
        sources=se.SEARCH_ENTITIES_RING1_SOURCES,
        ring1_only=True,
    )

    assert single["ring1Only"] is True
    assert sharded["ring1Only"] is True
    assert single["sources"] == ["organizations", "people"]
    assert sharded["sources"] == ["organizations", "people"]
    assert single["keyEncoding"] == {"organizations": "raw", "people": "raw"}
    assert sharded["keyEncoding"] == {"organizations": "raw", "people": "raw"}
    assert single["rows"] == sharded["rows"] == 4  # 3 Ring-1 orgs + 1 person
    assert single["rowsBySource"] == {
        "entity_identifiers": 0,
        "entity_labels": 0,
        "entity_redirects": 0,
        "organizations": 3,
        "people": 1,
    }
    assert sharded["rowsBySource"] == single["rowsBySource"]

    tbl_single = pq.read_table(single["path"])
    tbl_sharded = pa.concat_tables([pq.read_table(s["path"]) for s in sharded["shards"]])
    assert tbl_single.schema == pp.SEARCH_ENTITIES_SCHEMA
    assert tbl_sharded.schema == pp.SEARCH_ENTITIES_SCHEMA
    assert tbl_single.equals(tbl_sharded)

    rows_by_id = {r["entity_id"]: r for r in tbl_single.to_pylist()}
    assert set(rows_by_id) == {
        "org:0000000000000001",
        "ref_org:1000000000000001",
        "ref_org:1000000000000002",
        "person:0000000000000001",
    }
    # Aliases folded into body; canonical_name NOT duplicated; matching_alias strictly excluded; identifiers preserved!
    org1 = rows_by_id["org:0000000000000001"]
    assert org1["body"].lower().count("alpha holdings corp") == 1
    assert "Alpha Global Ventures" in org1["body"]
    assert "Old Alpha Systems" in org1["body"]
    assert "SECRET_MATCHING_ALIAS_ORG" not in org1["body"]
    assert org1["identifier_schemes"] == ["sam"]
    assert "sam:SAM0001" in org1["identifiers"]

    p1 = rows_by_id["person:0000000000000001"]
    assert "J. Q. Doe" in p1["body"]
    assert "SECRET_MATCHING_ALIAS_PERSON" not in p1["body"]
    assert p1["identifier_schemes"] == ["bioguide"]
    assert "bioguide:D000001" in p1["identifiers"]

    # P0 #2b: Recursive redirect closure brings cold ref_orgs linked via multi-hop redirects into Ring 1!
    redirects = pa.table(
        {
            "superseded_id": ["ref_org:2000000000000002", "ref_org:2000000000000001"],
            "entity_kind": ["organization", "organization"],
            "current_id": ["ref_org:2000000000000001", "org:0000000000000001"],
            "reason": ["merged", "merged"],
            "since": pa.array([date(2025, 1, 1), date(2026, 1, 1)], type=pa.date32()),
        }
    )
    closed_single = se.write_search_entities_duckdb(
        orgs,
        labels,
        people,
        tmp_path / "ring1_closed_single",
        entity_identifiers=identifiers,
        entity_redirects=redirects,
        projected_relationships=projected,
        ring1_entity_centric=True,
    )
    closed_sharded = se.write_search_entities_sharded(
        orgs,
        labels,
        people,
        tmp_path / "ring1_closed_sharded",
        entity_identifiers=identifiers,
        entity_redirects=redirects,
        projected_relationships=projected,
        ring1_entity_centric=True,
    )
    assert closed_single["rows"] == closed_sharded["rows"] == 6  # all 5 orgs (2 via 2-hop redirect closure) + 1 person
    assert pq.read_table(closed_single["path"]).equals(
        pa.concat_tables([pq.read_table(s["path"]) for s in closed_sharded["shards"]])
    )

    # P1 #6: Strict bool validation and missing projected_relationships columns fail closed
    with pytest.raises(ValueError, match="ring1_only must be a bool"):
        se.write_search_entities_duckdb(orgs, labels, people, tmp_path / "bad_b1", ring1_only="false")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="ring1_entity_centric must be a bool"):
        se.write_search_entities_duckdb(orgs, labels, people, tmp_path / "bad_b2", ring1_entity_centric="true")  # type: ignore[arg-type]
    bad_proj = pa.table({"subject_entity_id": ["org:0000000000000001"], "audience": ["publishable"]})
    with pytest.raises(KeyError, match="object_entity_id"):
        se.write_search_entities_duckdb(
            orgs, labels, people, tmp_path / "bad_proj", projected_relationships=bad_proj, ring1_only=True
        )

    # Invalid sources validation fails closed
    with pytest.raises(ValueError, match="non-empty"):
        se.write_search_entities_duckdb(orgs, labels, people, tmp_path / "bad_empty", sources=[])
    with pytest.raises(ValueError, match="Unknown search_entities source"):
        se.write_search_entities_duckdb(orgs, labels, people, tmp_path / "bad_src", sources=["bogus"])


def test_ring1_3hop_redirect_chain_cycle_and_disconnected_ring2_exclusion(tmp_path: Path) -> None:
    """KILL-3 tiny-graph redirect closure captures a 4-hop chain, a TRUE directed cycle (A <-> B),
    and self-loops (A -> A) touching Ring-1, excludes disconnected Ring-2 redirect cycles/self-loops,
    and preserves 0 matching_alias leaks."""
    orgs = pa.table(
        {
            "org_id": [
                "org:0000000000000001",      # Ring-1 seed (org:*) — anchor of 4-hop chain
                "org:0000000000000002",      # Ring-1 seed (org:*) — member A of true directed cycle A <-> B
                "org:0000000000000003",      # Ring-1 seed (org:*) — self-loop C -> C
                "ref_org:3000000000000001",  # Hop 1 -> org:1
                "ref_org:3000000000000002",  # Hop 2 -> ref_org:3001
                "ref_org:3000000000000003",  # Hop 3 -> ref_org:3002
                "ref_org:3000000000000004",  # Hop 4 -> ref_org:3003 (4-hop chain!)
                "ref_org:3000000000000005",  # Member B of true directed cycle (org:2 -> 3005 -> org:2)
                "ref_org:4000000000000001",  # Disconnected Ring-2 cycle A <-> B -> MUST stay excluded!
                "ref_org:4000000000000002",  # Disconnected Ring-2 cycle B <-> A -> MUST stay excluded!
                "ref_org:4000000000000003",  # Disconnected Ring-2 self-loop -> MUST stay excluded!
            ],
            "canonical_name": [
                "Root Anchor Corp",
                "Cycle Anchor A Corp",
                "Self Loop Anchor Corp",
                "Hop One LLC",
                "Hop Two LLC",
                "Hop Three LLC",
                "Hop Four LLC",
                "Cycle Peer B LLC",
                "Isolated Cold Cycle A LLC",
                "Isolated Cold Cycle B LLC",
                "Isolated Self Loop LLC",
            ],
            "org_kind": ["corporation"] * 3 + ["state_registered_entity"] * 8,
            "state": ["DE"] * 11,
            "country": ["US"] * 11,
            "status": ["active"] * 11,
            "audience": ["publishable"] * 11,
        }
    )
    people = pa.table(
        {
            "person_id": ["person:0000000000000001"],
            "canonical_name": ["Smith, Alex"],
            "primary_role": ["witness"],
            "status": ["active"],
            "audience": ["publishable"],
        }
    )
    labels = pa.table(
        {
            "entity_id": [
                "ref_org:3000000000000003",
                "ref_org:3000000000000003",
                "ref_org:4000000000000001",
            ],
            "label_kind": ["former", "matching_alias", "dba"],
            "label": [
                "Hop Three Original Name",
                "NEVER_LEAK_MATCHING_ALIAS",
                "Isolated Cold Alias",
            ],
            "tenure": pa.array([0, 0, 0], type=pa.int64()),
            "entity_kind": ["organization", "organization", "organization"],
        }
    )
    redirects = pa.table(
        {
            "superseded_id": [
                # 4-hop chain into Ring-1 root anchor
                "ref_org:3000000000000004",
                "ref_org:3000000000000003",
                "ref_org:3000000000000002",
                "ref_org:3000000000000001",
                # True directed cycle (org:2 -> 3005 -> org:2) with unique superseded_id
                "org:0000000000000002",
                "ref_org:3000000000000005",
                # Self-loop on Ring-1 anchor (org:3 -> org:3)
                "org:0000000000000003",
                # Disconnected Ring-2 true directed cycle (4001 -> 4002 -> 4001) & self-loop (4003 -> 4003)
                "ref_org:4000000000000001",
                "ref_org:4000000000000002",
                "ref_org:4000000000000003",
            ],
            "entity_kind": ["organization"] * 10,
            "current_id": [
                "ref_org:3000000000000003",
                "ref_org:3000000000000002",
                "ref_org:3000000000000001",
                "org:0000000000000001",
                "ref_org:3000000000000005",
                "org:0000000000000002",
                "org:0000000000000003",
                "ref_org:4000000000000002",
                "ref_org:4000000000000001",
                "ref_org:4000000000000003",
            ],
            "reason": ["merged"] * 10,
            "since": pa.array([date(2026, 1, 1)] * 10, type=pa.date32()),
        }
    )

    res_single = se.write_search_entities_duckdb(
        orgs,
        labels,
        people,
        tmp_path / "r1_3hop_single",
        entity_redirects=redirects,
        ring1_only=True,
    )
    res_sharded = se.write_search_entities_sharded(
        orgs,
        labels,
        people,
        tmp_path / "r1_3hop_sharded",
        entity_redirects=redirects,
        ring1_only=True,
    )
    assert res_single["rows"] == res_sharded["rows"] == 9  # 8 closed Ring-1 orgs + 1 person (3 cold excluded!)
    tbl_single = pq.read_table(res_single["path"])
    tbl_sharded = pa.concat_tables([pq.read_table(s["path"]) for s in res_sharded["shards"]])
    assert tbl_single.equals(tbl_sharded)

    by_id = {r["entity_id"]: r for r in tbl_single.to_pylist()}
    assert set(by_id) == {
        "org:0000000000000001",
        "org:0000000000000002",
        "org:0000000000000003",
        "ref_org:3000000000000001",
        "ref_org:3000000000000002",
        "ref_org:3000000000000003",
        "ref_org:3000000000000004",
        "ref_org:3000000000000005",
        "person:0000000000000001",
    }
    assert "Hop Three Original Name" in by_id["ref_org:3000000000000003"]["body"]
    assert "NEVER_LEAK_MATCHING_ALIAS" not in by_id["ref_org:3000000000000003"]["body"]


def test_duckdb_config_validation_rejects_bool_threads_and_empty_memory_limit(tmp_path: Path) -> None:
    """WARNING 7: Reject bool/non-positive threads and empty memory_limit upfront before DuckDB connect."""
    orgs = pa.table(
        {
            "org_id": ["org:0000000000000001"],
            "canonical_name": ["Acme Corp"],
            "org_kind": ["corporation"],
            "state": ["DE"],
            "country": ["US"],
            "status": ["active"],
            "audience": ["publishable"],
        }
    )
    people = pa.table(
        {
            "person_id": ["person:0000000000000001"],
            "canonical_name": ["Smith, Alex"],
            "primary_role": ["witness"],
            "status": ["active"],
            "audience": ["publishable"],
        }
    )
    labels = pa.table(
        {
            "entity_id": pa.array([], type=pa.string()),
            "label_kind": pa.array([], type=pa.string()),
            "label": pa.array([], type=pa.string()),
            "tenure": pa.array([], type=pa.int64()),
            "entity_kind": pa.array([], type=pa.string()),
        }
    )

    for bad_threads in (True, False, 0, -2, 1.5):
        with pytest.raises(ValueError, match="threads must be a positive integer"):
            se.write_search_entities_duckdb(orgs, labels, people, tmp_path / "d1", threads=bad_threads)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="threads must be a positive integer"):
            se.write_search_entities_sharded(orgs, labels, people, tmp_path / "s1", threads=bad_threads)  # type: ignore[arg-type]

    for bad_mem in ("", "   ", 512):
        with pytest.raises(ValueError, match="memory_limit must be a non-empty string"):
            se.write_search_entities_duckdb(orgs, labels, people, tmp_path / "d2", memory_limit=bad_mem)  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="memory_limit must be a non-empty string"):
            se.write_search_entities_sharded(orgs, labels, people, tmp_path / "s2", memory_limit=bad_mem)  # type: ignore[arg-type]

    # Verify _configure_duckdb_connection closes the DuckDB handle if SET fails on invalid size syntax
    with pytest.raises(duckdb.Error):
        se._configure_duckdb_connection(tmp_path, memory_limit="not-a-valid-size", threads=1)


def test_live_release_parity_if_env_configured(tmp_path: Path) -> None:
    """Optional live-release parity smoke check enabled via SPICYENTITIES_LIVE_RELEASE_DIR."""
    live_env = os.environ.get("SPICYENTITIES_LIVE_RELEASE_DIR")
    if not live_env:
        pytest.skip("Set SPICYENTITIES_LIVE_RELEASE_DIR to run live release parity check")

    live_dir = Path(live_env).resolve(strict=True)
    live_pq = next((live_dir / "search_entities").glob("part-*.parquet"))
    res = se.write_search_entities_duckdb(
        organizations=live_dir / "organizations.parquet",
        entity_labels=live_dir / "entity_labels.parquet",
        people=live_dir / "people.parquet",
        search_dir=tmp_path / "single",
        entity_identifiers=live_dir / "entity_identifiers.parquet",
        entity_redirects=live_dir / "entity_redirects.parquet",
    )
    assert pq.ParquetFile(res["path"]).schema_arrow == pq.ParquetFile(live_pq).schema_arrow
    assert res["rows"] == pq.ParquetFile(live_pq).metadata.num_rows
    _assert_parquet_layout(res["path"])

    con = duckdb.connect(str(tmp_path / "diff.duckdb"))
    try:
        con.execute(f"SET temp_directory = '{(tmp_path / 'diff_spill').as_posix()}'")
        con.execute("SET preserve_insertion_order = false")
        con.execute("SET enable_progress_bar = false")
        con.execute("SET memory_limit = '1GB'")
        con.execute("SET threads = 2")
        for src in se.SEARCH_ENTITIES_SOURCES_ORDERED:
            d1 = con.execute(
                f"SELECT COUNT(*) FROM ("
                f"SELECT * FROM read_parquet('{res['path'].as_posix()}') WHERE source_id = '{src}' "
                f"EXCEPT SELECT * FROM read_parquet('{live_pq.as_posix()}') WHERE source_id = '{src}')"
            ).fetchone()[0]
            d2 = con.execute(
                f"SELECT COUNT(*) FROM ("
                f"SELECT * FROM read_parquet('{live_pq.as_posix()}') WHERE source_id = '{src}' "
                f"EXCEPT SELECT * FROM read_parquet('{res['path'].as_posix()}') WHERE source_id = '{src}')"
            ).fetchone()[0]
            assert d1 == 0 and d2 == 0, f"Parity mismatch on {src}: new-live={d1}, live-new={d2}"
    finally:
        con.close()
