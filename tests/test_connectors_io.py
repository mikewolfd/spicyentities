"""Unit tests for the zero-dependency shared connector I/O module (`connectors._io`)."""

from __future__ import annotations

import ast
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from spicyentities.connectors import _io
from spicyentities.connectors._io import (
    DEFAULT_DUCKDB_MEMORY_LIMIT,
    DEFAULT_DUCKDB_THREADS,
    DEFAULT_DUCKDB_TIMEZONE,
    clean_text,
    compact_json,
    open_bounded_duckdb,
    parse_date,
    parse_iso_date,
    register_parquet_glob,
    register_parquet_union,
    register_parquet_view,
    table_from_rows,
)


def _write_parquet(path: Path, rows: list[dict[str, object]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)
    return path


def test_io_has_zero_internal_package_imports() -> None:
    """_io.py must import only stdlib, duckdb, and pyarrow (prevents circular imports)."""
    source = Path(_io.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    internal_imports: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "spicyentities" or alias.name.startswith("spicyentities."):
                    internal_imports.append(alias.name)
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                internal_imports.append(f".{node.module or ''}")
            elif node.module and (
                node.module == "spicyentities" or node.module.startswith("spicyentities.")
            ):
                internal_imports.append(node.module)
    assert internal_imports == []


def test_open_bounded_duckdb_defaults_and_spill_directory(tmp_path: Path) -> None:
    spill = tmp_path / "spill's dir" / "duckdb-tmp"
    con = open_bounded_duckdb(temp_dir=spill)
    try:
        assert spill.is_dir()
        assert int(con.execute("SELECT current_setting('threads')").fetchone()[0]) == DEFAULT_DUCKDB_THREADS
        assert con.execute("SELECT current_setting('preserve_insertion_order')").fetchone()[0] is False
        assert con.execute("SELECT current_setting('TimeZone')").fetchone()[0] == DEFAULT_DUCKDB_TIMEZONE
        temp_setting = str(con.execute("SELECT current_setting('temp_directory')").fetchone()[0])
        assert temp_setting == str(spill)
        mem = str(con.execute("SELECT current_setting('memory_limit')").fetchone()[0])
        assert DEFAULT_DUCKDB_MEMORY_LIMIT.rstrip("B") in mem.replace(" ", "").upper() or "1.8" in mem or "2.0" in mem
    finally:
        con.close()


def test_open_bounded_duckdb_positional_temp_dir_and_custom_limits(tmp_path: Path) -> None:
    spill = tmp_path / "pos-spill"
    con = open_bounded_duckdb(spill, memory_limit="512MB", threads=1, preserve_insertion_order=True)
    try:
        assert spill.is_dir()
        assert int(con.execute("SELECT current_setting('threads')").fetchone()[0]) == 1
        assert con.execute("SELECT current_setting('preserve_insertion_order')").fetchone()[0] is True
        assert str(con.execute("SELECT current_setting('temp_directory')").fetchone()[0]) == str(spill)
    finally:
        con.close()


def test_open_bounded_duckdb_on_disk_db_path_and_validation(tmp_path: Path) -> None:
    db_file = tmp_path / "work" / "scratch.duckdb"
    con = open_bounded_duckdb(db_path=db_file, threads=2)
    try:
        con.execute("CREATE TABLE t AS SELECT 42 AS v")
        assert con.execute("SELECT v FROM t").fetchone() == (42,)
    finally:
        con.close()
    assert db_file.is_file()

    # Re-opening with the same db_path recreates cleanly without stale tables.
    con2 = open_bounded_duckdb(db_path=db_file, threads=2)
    try:
        tables = con2.execute("SHOW TABLES").fetchall()
        assert tables == []
    finally:
        con2.close()

    with pytest.raises(ValueError, match="threads"):
        open_bounded_duckdb(threads=0)
    with pytest.raises(ValueError, match="threads"):
        open_bounded_duckdb(threads=True)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="memory_limit"):
        open_bounded_duckdb(memory_limit="   ")
    with pytest.raises(ValueError, match="timezone"):
        open_bounded_duckdb(timezone="")
    with pytest.raises(ValueError, match="remote URI"):
        open_bounded_duckdb(temp_dir="s3://bucket/tmp")


def test_register_parquet_view_handles_glob_metacharacters_and_guards(tmp_path: Path) -> None:
    weird_file = _write_parquet(tmp_path / "dir[1]" / "file?a*b.parquet", [{"id": 1, "name": "Acme"}])
    normal_file = _write_parquet(tmp_path / "plain.parquet", [{"id": 2, "name": "Beta"}])
    dir_root = tmp_path / "partitioned"
    _write_parquet(dir_root / "year=2025" / "part.parquet", [{"id": 3, "name": "Gamma"}])

    con = open_bounded_duckdb(threads=1)
    try:
        register_parquet_view(con, "weird_v", weird_file)
        assert con.execute("SELECT id, name FROM weird_v").fetchall() == [(1, "Acme")]

        register_parquet_view(con, "plain_v", normal_file, require_file=True, hive_partitioning=False)
        assert con.execute("SELECT id, name FROM plain_v").fetchall() == [(2, "Beta")]

        with pytest.raises(ValueError, match="allow_dir=False"):
            register_parquet_view(con, "dir_refused", dir_root)
        with pytest.raises(ValueError, match="non-file"):
            register_parquet_view(con, "dir_req_file", dir_root, require_file=True)

        register_parquet_view(con, "dir_hive", dir_root, allow_dir=True, hive_partitioning=True)
        assert con.execute("SELECT id, name, year FROM dir_hive").fetchall() == [(3, "Gamma", 2025)]

        register_parquet_view(con, "dir_flat", dir_root, allow_dir=True, hive_partitioning=False)
        cols = [r[0] for r in con.execute("DESCRIBE dir_flat").fetchall()]
        assert cols == ["id", "name"]

        link = tmp_path / "link.parquet"
        link.symlink_to(normal_file)
        with pytest.raises(ValueError, match="symlink"):
            register_parquet_view(con, "sym_v", link, reject_symlinks=True)

        with pytest.raises(ValueError, match="remote URI"):
            register_parquet_view(con, "rem_v", "https://example.com/a.parquet")
        with pytest.raises(ValueError, match="Invalid view_name"):
            register_parquet_view(con, "bad; DROP TABLE x", normal_file)
    finally:
        con.close()


def test_register_parquet_union_with_and_without_tag_col(tmp_path: Path) -> None:
    p1 = _write_parquet(tmp_path / "part[0].parquet", [{"id": 1, "a": "x"}])
    p2 = _write_parquet(tmp_path / "part[1].parquet", [{"id": 2, "b": "y"}])

    con = open_bounded_duckdb(threads=1)
    try:
        register_parquet_union(
            con,
            "combined",
            [(p1, "sha_one"), (p2, "sha_two")],
            tag_col="source_sha256",
            require_file=True,
        )
        rows = con.execute("SELECT id, a, b, source_sha256 FROM combined ORDER BY id").fetchall()
        assert rows == [(1, "x", None, "sha_one"), (2, None, "y", "sha_two")]

        register_parquet_union(con, "single_untagged", [(p1, None)], require_file=True)
        assert con.execute("SELECT id, a FROM single_untagged").fetchall() == [(1, "x")]

        with pytest.raises(ValueError, match="at least one source"):
            register_parquet_union(con, "empty_u", [])
        with pytest.raises(ValueError, match="Invalid tag_col"):
            register_parquet_union(con, "bad_tag", [(p1, "s")], tag_col="1bad")
    finally:
        con.close()


def test_register_parquet_glob_safe_expansion_and_guards(tmp_path: Path) -> None:
    root = tmp_path / "data[v1]"
    _write_parquet(root / "a.parquet", [{"id": 1}])
    _write_parquet(root / "b.parquet", [{"id": 2}])
    outside = _write_parquet(tmp_path / "outside.parquet", [{"id": 99}])

    con = open_bounded_duckdb(threads=1)
    try:
        matched = register_parquet_glob(con, "glob_v", root, "*.parquet")
        assert [p.name for p in matched] == ["a.parquet", "b.parquet"]
        assert con.execute("SELECT id FROM glob_v ORDER BY id").fetchall() == [(1,), (2,)]

        # union_by_name across mismatched schemas
        _write_parquet(root / "c.parquet", [{"id": 3, "extra": "ok"}])
        register_parquet_glob(con, "glob_union", root, "*.parquet", union_by_name=True)
        assert con.execute("SELECT id, extra FROM glob_union ORDER BY id").fetchall() == [
            (1, None),
            (2, None),
            (3, "ok"),
        ]

        # Traversal & absolute patterns refused fail-closed
        with pytest.raises(ValueError, match="unsafe traversal"):
            register_parquet_glob(con, "bad_trav", root, "../*.parquet")
        with pytest.raises(ValueError, match="unsafe traversal"):
            register_parquet_glob(con, "bad_abs", root, "/tmp/*.parquet")
        with pytest.raises(FileNotFoundError, match="No Parquet files matched"):
            register_parquet_glob(con, "no_match", root, "*.nope")

        # Symlink inside glob refused fail-closed by default
        (root / "z_link.parquet").symlink_to(outside)
        with pytest.raises(ValueError, match="symlink"):
            register_parquet_glob(con, "sym_glob", root, "*.parquet")
    finally:
        con.close()


def test_clean_text_edge_cases() -> None:
    assert clean_text(None) == ""
    assert clean_text("") == ""
    assert clean_text("   \t\n\r  ") == ""
    assert clean_text("Acme\xa0\xa0Corp\x00\x1f\x7fLLC") == "Acme Corp LLC"
    assert clean_text("  Müller\u2003&\u00a0Söhne\t\nGmbH  ") == "Müller & Söhne GmbH"
    assert clean_text(12345) == "12345"
    assert clean_text("Кириллица  テスト") == "Кириллица テスト"


def test_compact_json_determinism_and_ensure_ascii() -> None:
    payload = {"z": 1, "a": "café", "nested": {"b": True, "a": None}}
    ascii_out = compact_json(payload)
    assert ascii_out == '{"a":"caf\\u00e9","nested":{"a":null,"b":true},"z":1}'
    assert compact_json({"a": "café", "nested": {"a": None, "b": True}, "z": 1}) == ascii_out

    utf8_out = compact_json(payload, ensure_ascii=False)
    assert utf8_out == '{"a":"café","nested":{"a":null,"b":true},"z":1}'


def test_parse_iso_date_and_parse_date_edge_cases() -> None:
    assert parse_iso_date(None) is None
    assert parse_iso_date("") is None
    assert parse_iso_date("   ") is None
    assert parse_iso_date("not-a-date") is None
    assert parse_iso_date("2024-02-30") is None
    assert parse_iso_date(date(2024, 5, 1)) == date(2024, 5, 1)
    assert parse_iso_date(datetime(2024, 5, 1, 14, 30, tzinfo=UTC)) == date(2024, 5, 1)
    assert parse_iso_date("2024-05-01T14:30:00Z") == date(2024, 5, 1)
    assert parse_iso_date("  2024-05-01\xa0") == date(2024, 5, 1)

    # Compact YYYYMMDD is opt-in only (preserves strict ISO parity for non-EDGAR connectors)
    assert parse_iso_date("20240501") is None
    assert parse_iso_date("20240501", allow_compact_yyyymmdd=True) == date(2024, 5, 1)
    assert parse_iso_date("20249999", allow_compact_yyyymmdd=True) is None

    # Bounds
    assert parse_iso_date("0010-12-06", min_year=1800, max_year=2100) is None
    assert parse_iso_date("2200-01-01", min_year=1800, max_year=2100) is None
    assert parse_iso_date("1824-01-01", min_year=1800, max_year=2100) == date(1824, 1, 1)
    assert parse_iso_date("2027-06-01", min_year=1900, max_date=date(2026, 12, 24)) is None
    assert parse_iso_date(date(1699, 12, 31), min_date=date(1700, 1, 1)) is None
    assert parse_iso_date(date(1700, 1, 1), min_date=date(1700, 1, 1)) == date(1700, 1, 1)

    # Extra formats: Plum US slash with timestamp & SEC DERA %d-%b-%Y
    assert (
        parse_iso_date("1/5/2025 00:00:00", extra_formats=("%m/%d/%Y",), split_extra_on_space=True)
        == date(2025, 1, 5)
    )
    assert (
        parse_iso_date("15-Jan-2024", extra_formats=("%d-%b-%Y", "%m/%d/%Y"), uppercase_extra=True)
        == date(2024, 1, 15)
    )

    # parse_date calendar formats
    assert parse_date(None) is None
    assert parse_date("") is None
    assert parse_date("2024-07-04T00:00:00Z") == date(2024, 7, 4)
    assert parse_date("07/04/2024") == date(2024, 7, 4)
    assert parse_date("2024/07/04") == date(2024, 7, 4)
    assert parse_date("20240704") is None
    assert parse_date(datetime(2024, 7, 4, 9, 0, tzinfo=UTC)) == date(2024, 7, 4)
    assert parse_date("1999-01-01", min_date=date(2000, 1, 1)) is None


def test_table_from_rows_empty_nonempty_and_chunked() -> None:
    schema = pa.schema([pa.field("id", pa.int64()), pa.field("label", pa.string())])

    empty = table_from_rows([], schema)
    assert empty.schema.equals(schema)
    assert empty.num_rows == 0

    rows = [{"id": i, "label": f"row-{i}"} for i in range(7)]
    tbl = table_from_rows(rows, schema)
    assert tbl.schema.equals(schema)
    assert tbl.to_pylist() == rows

    chunked = table_from_rows(tuple(rows), schema, chunk_size=3)
    assert chunked.schema.equals(schema)
    assert chunked.to_pylist() == rows

    with pytest.raises(ValueError, match="chunk_size"):
        table_from_rows(rows, schema, chunk_size=0)
