"""Streaming DuckDB SQL + PyArrow exporter for unified `search_entities` Parquet packs.

Replaces the pure-Python `build_search_entities_table()` materialization loop with a
bounded-memory DuckDB SQL pipeline streamed directly into PyArrow `ParquetWriter`:

- **100% row/column/type/error parity** with `publish_public.build_search_entities_table()`
  and `_write_search_entities_parquet()` for single-file `publication.v1` output
  (`write_search_entities_duckdb()`).
- **Composite `(source_id, shard_bucket)` sharding** (`write_search_entities_sharded()`)
  emitting size-bounded `<= 64 MiB` Parquet shards with unique DDK / DocSpec
  `partition_values` ready for Wave 1C `publication.v2`.
- **Selective Parquet dictionary policy** (`use_dictionary` restricted to verified
  low-cardinality columns with 48 KiB page limit, never on high-cardinality text/ID/list
  columns), `write_page_index=True`, `write_batch_size=128`, ZSTD level 3, and bounded
  row groups (`<= 32,768` rows and `<= 32 MiB` uncompressed).
- **Bounded RSS (`< 2 GiB`)**: streams one `source_id` at a time in lexicographical
  `(source_id, member_key)` order, spilling DuckDB work to a temp directory if needed and
  buffering at most one row group in Python RAM.
"""

from __future__ import annotations

import os
import tempfile
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Any, BinaryIO

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.parquet as pq

TableInput = Path | str | pa.Table

SEARCH_ENTITIES_SORT_KEYS: tuple[str, ...] = ("source_id", "member_key")
SEARCH_ENTITIES_SOURCES_ORDERED: tuple[str, ...] = (
    "entity_identifiers",
    "entity_labels",
    "entity_redirects",
    "organizations",
    "people",
)
SEARCH_ENTITIES_SOURCES: frozenset[str] = frozenset(SEARCH_ENTITIES_SOURCES_ORDERED)
SEARCH_ENTITIES_RING1_SOURCES: tuple[str, ...] = ("organizations", "people")
SEARCH_ENTITIES_KEY_ENCODING: Mapping[str, str] = {
    "organizations": "raw",
    "people": "raw",
    "entity_labels": "at",
    "entity_identifiers": "at",
    "entity_redirects": "raw",
}

SEARCH_RING1_ALIAS_MAX_COUNT = 32
SEARCH_RING1_ALIAS_MAX_CHARS = 4_096

SEARCH_PARQUET_COMPRESSION = "zstd"
SEARCH_PARQUET_COMPRESSION_LEVEL = 3
SEARCH_PARQUET_ROW_GROUP_SIZE = 32_768
SEARCH_PARQUET_ROW_GROUP_MAX_BYTES = 32 * 1024 * 1024
SEARCH_PARQUET_WRITE_STATISTICS = True
SEARCH_PARQUET_WRITE_PAGE_INDEX = True
SEARCH_PARQUET_WRITE_BATCH_SIZE = 128
SEARCH_SHARD_MAX_BYTES = 64 * 1024 * 1024

PARQUET_DICTIONARY_MAX_DISTINCT = 4_096
PARQUET_DICTIONARY_MAX_RATIO = 0.25
PARQUET_DICTIONARY_PAGE_SIZE_LIMIT = 48 * 1024

SEARCH_MAX_KEY_CHARS = 1_000
SEARCH_MAX_LIST_ELEMENTS = 4_096
SEARCH_MAX_ROW_TEXT_BYTES = 16 * 1024 * 1024

DEFAULT_DUCKDB_STREAM_BATCH_ROWS = 8_192
DEFAULT_DUCKDB_MEMORY_LIMIT = "512MB"
_ENRICHMENT_ROWS_PER_BUCKET = 400_000

# Exact 27-column schema matching publish_public.SEARCH_ENTITIES_SCHEMA.
SEARCH_ENTITIES_SCHEMA = pa.schema(
    [
        pa.field("source_id", pa.string(), nullable=False),
        pa.field("member_key", pa.string(), nullable=False),
        pa.field("title", pa.string(), nullable=True),
        pa.field("summary", pa.string(), nullable=True),
        pa.field("body", pa.string(), nullable=True),
        pa.field("entity_kinds", pa.list_(pa.string()), nullable=False),
        pa.field("org_kinds", pa.list_(pa.string()), nullable=False),
        pa.field("states", pa.list_(pa.string()), nullable=False),
        pa.field("identifier_schemes", pa.list_(pa.string()), nullable=False),
        pa.field("identifiers", pa.list_(pa.string()), nullable=False),
        pa.field("entity_id", pa.string(), nullable=False),
        pa.field("org_id", pa.string(), nullable=True),
        pa.field("person_id", pa.string(), nullable=True),
        pa.field("canonical_name", pa.string(), nullable=True),
        pa.field("org_kind", pa.string(), nullable=True),
        pa.field("state", pa.string(), nullable=True),
        pa.field("primary_role", pa.string(), nullable=True),
        pa.field("status", pa.string(), nullable=True),
        pa.field("entity_kind", pa.string(), nullable=True),
        pa.field("label_kind", pa.string(), nullable=True),
        pa.field("label", pa.string(), nullable=True),
        pa.field("tenure", pa.int64(), nullable=True),
        pa.field("source_system", pa.string(), nullable=True),
        pa.field("source_identifier", pa.string(), nullable=True),
        pa.field("superseded_id", pa.string(), nullable=True),
        pa.field("current_id", pa.string(), nullable=True),
        pa.field("reason", pa.string(), nullable=True),
    ]
)

# High-cardinality columns in SEARCH_ENTITIES_SCHEMA that MUST NEVER be dictionary-encoded.
SEARCH_NO_DICTIONARY_COLUMNS: frozenset[str] = frozenset(
    {
        "member_key",
        "title",
        "summary",
        "body",
        "identifiers",
        "identifiers.list.element",
        "entity_id",
        "org_id",
        "person_id",
        "canonical_name",
        "label",
        "source_identifier",
        "superseded_id",
        "current_id",
    }
)

# Exact 29 Unicode codepoints matching Python str.isspace() and PyArrow utf8_trim_whitespace.
_PYTHON_WHITESPACE_CODEPOINTS: tuple[int, ...] = tuple(
    cp for cp in range(0x110000) if chr(cp).isspace()
)
_SQL_WHITESPACE_EXPR: str = " || ".join(f"chr({cp})" for cp in _PYTHON_WHITESPACE_CODEPOINTS)

_SOURCE_ENTITY_KIND_TOKEN: Mapping[str, str] = {
    "entity_identifiers": "identifier",
    "entity_labels": "label",
    "entity_redirects": "redirect",
    "organizations": "organization",
    "people": "person",
}


def _privacy_audit_error(message: str) -> Exception:
    """Return an instance of `publish_public.PrivacyAuditError` without a top-level import cycle."""
    from spicyentities.publish_public import PrivacyAuditError

    return PrivacyAuditError(message)


class _HashingFileSink:
    """Sequential write-only file wrapper computing SHA-256 and byte count on write."""

    def __init__(self, fh: BinaryIO) -> None:
        self._fh = fh
        self._hasher = sha256()
        self.bytes_written = 0

    def write(self, data: Any) -> int:
        mv = memoryview(data).cast("B")
        total = len(mv)
        offset = 0
        while offset < total:
            written = self._fh.write(mv[offset:])
            if written is None or written <= 0:
                raise OSError(f"Short write to staged Parquet sink ({offset}/{total} bytes written)")
            self._hasher.update(mv[offset : offset + written])
            self.bytes_written += written
            offset += written
        return total

    def tell(self) -> int:
        return self._fh.tell()

    def flush(self) -> None:
        self._fh.flush()

    def seekable(self) -> bool:
        return False

    def writable(self) -> bool:
        return True

    def readable(self) -> bool:
        return False

    @property
    def closed(self) -> bool:
        return self._fh.closed

    @property
    def hexdigest(self) -> str:
        return self._hasher.hexdigest()


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _col_varchar(schema: pa.Schema | None, col: str) -> str:
    if schema is not None and col in schema.names:
        return f'CAST("{col}" AS VARCHAR)'
    return "NULL::VARCHAR"


def _empty_search_entities_table() -> pa.Table:
    return pa.table(
        {field.name: pa.array([], type=field.type) for field in SEARCH_ENTITIES_SCHEMA},
        schema=SEARCH_ENTITIES_SCHEMA,
    )


def _normalize_batch(batch: pa.RecordBatch) -> pa.RecordBatch:
    """Align a DuckDB Arrow RecordBatch to exact `SEARCH_ENTITIES_SCHEMA` (zero-copy for lists)."""
    cols: list[pa.Array] = []
    for idx, field in enumerate(SEARCH_ENTITIES_SCHEMA):
        col = batch.column(idx)
        if pa.types.is_list(field.type):
            if col.type != field.type:
                val_type = field.type.value_type
                values = col.values if col.values.type == val_type else col.values.cast(val_type)
                mask = col.is_null() if col.null_count else None
                col = pa.ListArray.from_arrays(col.offsets, values, type=field.type, mask=mask)
        elif col.type != field.type:
            col = col.cast(field.type)
        cols.append(col)
    return pa.RecordBatch.from_arrays(cols, schema=SEARCH_ENTITIES_SCHEMA)


def _validate_stream_batch(
    batch: pa.RecordBatch,
    expected_source_id: str,
    prev_member_key: str | None,
) -> str | None:
    """Fail-closed per-batch validation of keys, ordering, uniqueness, and 16 MiB row text cap."""
    n = batch.num_rows
    if n == 0:
        return prev_member_key

    sid_col = batch.column(0)
    mk_col = batch.column(1)
    if sid_col.null_count > 0 or mk_col.null_count > 0:
        raise _privacy_audit_error("search_entities produced NULL source_id or member_key")
    if pc.any(pc.not_equal(sid_col, expected_source_id)).as_py():
        raise _privacy_audit_error(f"search_entities stream produced unexpected source_id outside {expected_source_id!r}")

    mk_lens = pc.utf8_length(mk_col)
    if pc.any(pc.or_kleene(pc.less(mk_lens, 1), pc.greater(mk_lens, SEARCH_MAX_KEY_CHARS))).as_py():
        raise _privacy_audit_error(
            f"search_entities produced member_key outside 1..{SEARCH_MAX_KEY_CHARS} characters"
        )

    first_mk = mk_col[0].as_py()
    if prev_member_key is not None:
        if first_mk == prev_member_key:
            raise _privacy_audit_error("search_entities contains duplicate (source_id, member_key) identity")
        if first_mk < prev_member_key:
            raise _privacy_audit_error(
                f"search_entities stream out of ascending member_key order in {expected_source_id!r}"
            )

    if n > 1:
        prev_slice = mk_col.slice(0, n - 1)
        next_slice = mk_col.slice(1)
        if pc.any(pc.equal(next_slice, prev_slice)).as_py():
            raise _privacy_audit_error("search_entities contains duplicate (source_id, member_key) identity")
        if pc.any(pc.less(next_slice, prev_slice)).as_py():
            raise _privacy_audit_error(
                f"search_entities batch out of ascending member_key order in {expected_source_id!r}"
            )

    row_bytes: pa.Array | None = None
    for col_idx in (2, 3, 4):  # title, summary, body
        b = pc.fill_null(pc.binary_length(batch.column(col_idx)), 0).cast(pa.int64())
        row_bytes = b if row_bytes is None else pc.add(row_bytes, b)
    if row_bytes is not None and pc.any(pc.greater(row_bytes, SEARCH_MAX_ROW_TEXT_BYTES)).as_py():
        raise _privacy_audit_error(
            f"search_entities row text size exceeds {SEARCH_MAX_ROW_TEXT_BYTES} bytes"
        )

    return mk_col[n - 1].as_py()


def _dict_eligible(
    non_null: int,
    n_distinct: int,
    uniq_nbytes: int,
    *,
    max_distinct: int = PARQUET_DICTIONARY_MAX_DISTINCT,
    max_ratio: float = PARQUET_DICTIONARY_MAX_RATIO,
    max_unique_bytes: int = PARQUET_DICTIONARY_PAGE_SIZE_LIMIT,
) -> bool:
    if non_null <= 0:
        return False
    cap = min(max_distinct, int(max_ratio * non_null))
    if cap < 1:
        return False
    return 1 <= n_distinct <= cap and uniq_nbytes <= max_unique_bytes


def _arrow_string_array_nbytes(n_distinct: int, total_utf8_bytes: int) -> int:
    if n_distinct <= 0:
        return 0
    return (n_distinct + 1) * 4 + total_utf8_bytes


def _arrow_int64_array_nbytes(n_distinct: int) -> int:
    return n_distinct * 8 if n_distinct > 0 else 0


@dataclass(slots=True)
class _PreparedSearchContext:
    """Validated DuckDB session holding views, counts, and per-source SQL queries."""

    con: duckdb.DuckDBPyConnection
    spill_dir: Path
    schemas: dict[str, pa.Schema | None]
    active_sources: tuple[str, ...]
    ring1_only: bool
    rows_by_source: dict[str, int]
    dropped_overlong: int
    dropped_invalid: int
    deduped_rows: int
    valid_ident_count: int
    valid_label_count: int
    has_raw_labels: bool = False
    ring1_ids_path: Path | None = None
    ring1_ids_registered: bool = False
    active_orgs_path: Path | None = None
    active_orgs_registered: bool = False
    enrichment_paths: tuple[Path, ...] = ()
    enrichment_registered: bool = False
    enrichment_ready: bool = False
    alias_enrichment_paths: tuple[Path, ...] = ()
    alias_enrichment_registered: bool = False
    alias_enrichment_ready: bool = False

    @property
    def rows_total(self) -> int:
        return sum(self.rows_by_source.values())

    def stats_dict(self) -> dict[str, Any]:
        return {
            "rowsTotal": self.rows_total,
            "rowsBySource": dict(self.rows_by_source),
            "droppedOverlongKeys": self.dropped_overlong,
            "droppedInvalidRows": self.dropped_invalid,
            "dedupedRows": self.deduped_rows,
        }


def _resolve_active_sources(
    sources: Sequence[str] | None,
    *,
    ring1_only: bool,
    ring1_entity_centric: bool,
) -> tuple[tuple[str, ...], bool]:
    if not isinstance(ring1_only, bool):
        raise ValueError("ring1_only must be a bool")
    if not isinstance(ring1_entity_centric, bool):
        raise ValueError("ring1_entity_centric must be a bool")
    effective_ring1 = ring1_only or ring1_entity_centric
    if sources is None:
        raw_sources: Sequence[str] = (
            SEARCH_ENTITIES_RING1_SOURCES if effective_ring1 else SEARCH_ENTITIES_SOURCES_ORDERED
        )
    else:
        raw_sources = sources
    if isinstance(raw_sources, str):
        raise ValueError("sources must be a sequence of source_id strings, not a bare string")
    unique_sources = sorted(set(raw_sources))
    if not unique_sources:
        raise ValueError("sources must be a non-empty subset of SEARCH_ENTITIES_SOURCES")
    invalid = [s for s in unique_sources if s not in SEARCH_ENTITIES_SOURCES]
    if invalid:
        raise ValueError(f"Unknown search_entities source(s): {invalid}")
    ordered = tuple(s for s in SEARCH_ENTITIES_SOURCES_ORDERED if s in unique_sources)
    return ordered, effective_ring1


_GLOB_METACHARS = frozenset("*?[]")


def _has_glob_metachars(path: Path) -> bool:
    s = path.as_posix()
    return any(ch in _GLOB_METACHARS for ch in s)


def _register_parquet_files(
    con: duckdb.DuckDBPyConnection,
    view_name: str,
    raw_reg_name: str,
    paths: Sequence[Path],
) -> bool:
    """Bind literal Parquet path(s) to a DuckDB TEMP VIEW without glob expansion.

    DuckDB expands `*`, `?`, `[`, `]` in `read_parquet(...)` paths (even inside an explicit
    list). Whenever any path contains a glob metacharacter, registers a `pyarrow.dataset`
    directly so literal paths such as `dir[1]/file.parquet` read cleanly without globbing.
    Returns True if registered via `pyarrow.dataset` under `raw_reg_name`.
    """
    if not paths:
        raise ValueError(f"Cannot register empty Parquet path list for {view_name!r}")
    if any(_has_glob_metachars(p) for p in paths):
        dset = ds.dataset([p.as_posix() for p in paths], format="parquet")
        con.register(raw_reg_name, dset)
        con.execute("SET disabled_optimizers = 'join_filter_pushdown'")
        con.execute(f"CREATE TEMP VIEW {view_name} AS SELECT * FROM {raw_reg_name}")
        return True
    if len(paths) == 1:
        source_sql = f"read_parquet({_sql_quote(paths[0].as_posix())})"
    else:
        path_list_sql = ", ".join(_sql_quote(p.as_posix()) for p in paths)
        source_sql = f"read_parquet([{path_list_sql}])"
    con.execute(f"CREATE TEMP VIEW {view_name} AS SELECT * FROM {source_sql}")
    return False


def _require_columns(schema: pa.Schema | None, required: Sequence[str], label: str) -> None:
    """Fail closed with KeyError when any required column is absent from a non-empty input table."""
    present = set(schema.names) if schema is not None else set()
    missing = [col for col in required if col not in present]
    if missing:
        raise KeyError(f"search_entities builder refused {label}: missing required column(s): {missing}")


def _register_source(
    con: duckdb.DuckDBPyConnection,
    name: str,
    source: TableInput | None,
) -> pa.Schema | None:
    if source is None:
        return None
    if isinstance(source, pa.Table):
        con.register(f"__raw_{name}", source)
        con.execute("SET disabled_optimizers = 'join_filter_pushdown'")
        con.execute(f"CREATE TEMP VIEW __src_{name} AS SELECT * FROM __raw_{name}")
        return source.schema
    path = Path(source).resolve(strict=True)
    schema = pq.read_schema(path)
    _register_parquet_files(con, f"__src_{name}", f"__raw_{name}", (path,))
    return schema


def _assert_publishable_sql(
    con: duckdb.DuckDBPyConnection,
    name: str,
    schema: pa.Schema | None,
    *,
    require_column: bool,
) -> int:
    if schema is None:
        return 0
    row_count = int(con.execute(f"SELECT COUNT(*) FROM __src_{name}").fetchone()[0])
    if row_count == 0:
        return 0
    if "audience" not in schema.names:
        if require_column:
            raise _privacy_audit_error(
                f"search_entities builder refused {name}: required 'audience' column is missing"
            )
        return row_count
    has_bad = con.execute(
        f"SELECT EXISTS(SELECT 1 FROM __src_{name} WHERE audience IS NULL OR CAST(audience AS VARCHAR) != 'publishable')"
    ).fetchone()[0]
    if has_bad:
        raise _privacy_audit_error(
            f"search_entities builder refused {name}: contains row(s) with audience != 'publishable'"
        )
    return row_count


def _assert_valid_spine_ids_sql(
    con: duckdb.DuckDBPyConnection,
    view_name: str,
    col_name: str,
    label: str,
    row_count: int,
) -> None:
    if row_count == 0:
        return
    null_cnt, bad_len_cnt, distinct_cnt = con.execute(
        f"""
        SELECT
          COUNT(*) FILTER (WHERE "{col_name}" IS NULL),
          COUNT(*) FILTER (
            WHERE "{col_name}" IS NOT NULL
              AND (
                length(_se_trim(CAST("{col_name}" AS VARCHAR))) < 1
                OR length(CAST("{col_name}" AS VARCHAR)) > {SEARCH_MAX_KEY_CHARS}
              )
          ),
          COUNT(DISTINCT CAST("{col_name}" AS VARCHAR))
        FROM {view_name}
        """
    ).fetchone()
    if int(null_cnt) > 0:
        raise _privacy_audit_error(f"search_entities builder refused {label}: NULL entity ID present")
    if int(bad_len_cnt) > 0:
        raise _privacy_audit_error(
            f"search_entities builder refused {label}: blank or over-{SEARCH_MAX_KEY_CHARS}-char entity ID present"
        )
    if int(distinct_cnt) != row_count:
        raise _privacy_audit_error(f"search_entities builder refused {label}: duplicate entity ID present")


def _build_tenure_sql(lbl_schema: pa.Schema) -> tuple[str, str, str]:
    if "tenure" not in lbl_schema.names:
        return "TRUE", "''::VARCHAR", "NULL::BIGINT"
    ftype = lbl_schema.field("tenure").type
    is_null = '"tenure" IS NULL'
    as_str = "COALESCE(CAST(\"tenure\" AS VARCHAR), '')"
    if pa.types.is_integer(ftype):
        as_int = 'CAST("tenure" AS BIGINT)'
    elif pa.types.is_boolean(ftype) or pa.types.is_null(ftype):
        as_int = "NULL::BIGINT"
    else:
        as_int = (
            'CASE WHEN "tenure" IS NOT NULL '
            "AND regexp_full_match(_se_trim(CAST(\"tenure\" AS VARCHAR)), '^[+-]?[0-9]+$') "
            'THEN TRY_CAST(_se_trim(CAST("tenure" AS VARCHAR)) AS BIGINT) '
            "ELSE NULL::BIGINT END"
        )
    return is_null, as_str, as_int


def _prepare_search_context(
    con: duckdb.DuckDBPyConnection,
    spill_dir: Path,
    organizations: TableInput,
    entity_labels: TableInput,
    people: TableInput,
    entity_identifiers: TableInput | None,
    entity_redirects: TableInput | None,
    *,
    active_sources: tuple[str, ...] = SEARCH_ENTITIES_SOURCES_ORDERED,
    ring1_only: bool = False,
    projected_relationships: TableInput | None = None,
) -> _PreparedSearchContext:
    # Register pure-ASCII Unicode-exact whitespace trim macros matching Python str.strip() & PyArrow.
    # Printable ASCII boundaries (33..126) bypass the 29-char Unicode loop (~14x faster, 100% equivalent).
    con.execute(
        f"""
        CREATE TEMP MACRO _se_trim(s) AS CASE
          WHEN s IS NULL OR s = '' THEN s
          WHEN ascii(s) BETWEEN 33 AND 126 AND ascii(s[-1]) BETWEEN 33 AND 126 THEN s
          ELSE trim(s, {_SQL_WHITESPACE_EXPR})
        END
        """
    )
    con.execute("CREATE TEMP MACRO _se_clean_text(s) AS NULLIF(_se_trim(s), '')")
    con.execute(
        f"""
        CREATE TEMP MACRO _se_clean_tok(s) AS CASE
          WHEN s IS NULL THEN NULL::VARCHAR
          WHEN length(_se_trim(s)) BETWEEN 1 AND {SEARCH_MAX_KEY_CHARS} THEN _se_trim(s)
          ELSE NULL::VARCHAR
        END
        """
    )
    con.execute(
        f"""
        CREATE TEMP MACRO _se_singleton_list(s) AS CASE
          WHEN s IS NOT NULL AND length(_se_trim(s)) > 0 AND length(s) <= {SEARCH_MAX_KEY_CHARS}
          THEN [s]
          ELSE []::VARCHAR[]
        END
        """
    )

    schemas: dict[str, pa.Schema | None] = {
        "organizations": _register_source(con, "organizations", organizations),
        "entity_labels": _register_source(con, "entity_labels", entity_labels),
        "people": _register_source(con, "people", people),
        "entity_identifiers": _register_source(con, "entity_identifiers", entity_identifiers),
        "entity_redirects": _register_source(con, "entity_redirects", entity_redirects),
        "projected_relationships": _register_source(con, "projected_relationships", projected_relationships),
    }

    # 1. Fail-closed audience checks (exact precedence matching build_search_entities_table)
    n_orgs = _assert_publishable_sql(con, "organizations", schemas["organizations"], require_column=True)
    n_labels_in = _assert_publishable_sql(con, "entity_labels", schemas["entity_labels"], require_column=False)
    n_people = _assert_publishable_sql(con, "people", schemas["people"], require_column=True)
    n_id_in = _assert_publishable_sql(con, "entity_identifiers", schemas["entity_identifiers"], require_column=False)
    n_rd_in = _assert_publishable_sql(con, "entity_redirects", schemas["entity_redirects"], require_column=False)
    n_proj_in = _assert_publishable_sql(
        con, "projected_relationships", schemas["projected_relationships"], require_column=False
    )

    # 2. Required column & spine ID validation
    if n_orgs > 0:
        _require_columns(schemas["organizations"], ("org_id", "canonical_name"), "organizations")
    if n_people > 0:
        _require_columns(schemas["people"], ("person_id", "canonical_name"), "people")
    _assert_valid_spine_ids_sql(con, "__src_organizations", "org_id", "organizations", n_orgs)
    _assert_valid_spine_ids_sql(con, "__src_people", "person_id", "people", n_people)

    org_id_view_expr = _col_varchar(schemas["organizations"], "org_id")
    person_id_view_expr = _col_varchar(schemas["people"], "person_id")
    con.execute(f"CREATE TEMP VIEW __pub_orgs AS SELECT {org_id_view_expr} AS org_id FROM __src_organizations")
    con.execute(f"CREATE TEMP VIEW __pub_people AS SELECT {person_id_view_expr} AS person_id FROM __src_people")
    con.execute(
        """
        CREATE TEMP VIEW __pub_entities AS
        SELECT org_id AS entity_id FROM __pub_orgs
        UNION ALL
        SELECT person_id AS entity_id FROM __pub_people
        """
    )

    dropped_invalid = 0
    dropped_overlong = 0
    deduped_rows = 0

    # 3. Prepare raw views + run ONE unified privacy check against __pub_entities (builds the 21.48M
    #    entity hash table ONCE instead of 3-4 separate spilled NOT IN passes at 512MB!).
    id_kept = 0
    valid_ident_count = 0
    id_schema = schemas["entity_identifiers"]
    lbl_kept = 0
    lbl_schema = schemas["entity_labels"]
    rd_kept = 0
    rd_schema = schemas["entity_redirects"]

    if id_schema is not None and n_id_in > 0:
        ek_e = _col_varchar(id_schema, "entity_kind")
        ss_e = _col_varchar(id_schema, "source_system")
        sv_e = _col_varchar(id_schema, "source_identifier")
        pid_e = _col_varchar(id_schema, "person_id")
        oid_e = _col_varchar(id_schema, "org_id")
        con.execute(
            f"""
            CREATE TEMP VIEW __ident_raw AS
            SELECT
              {ek_e} AS ek,
              {ss_e} AS ss,
              {sv_e} AS sv,
              {pid_e} AS pid,
              {oid_e} AS oid,
              CASE
                WHEN {ek_e} = 'person'
                  OR ({pid_e} IS NOT NULL AND {pid_e} != '' AND ({oid_e} IS NULL OR {oid_e} = ''))
                THEN {pid_e}
                ELSE {oid_e}
              END AS holder
            FROM __src_entity_identifiers
            """
        )
        # Check person_id against tiny __pub_people first (fits in RAM, preserves exact error precedence).
        if "person_id" in id_schema.names:
            bad_p = [
                r[0]
                for r in con.execute(
                    """
                    SELECT DISTINCT pid FROM __ident_raw
                    WHERE pid IS NOT NULL AND pid NOT IN (SELECT person_id FROM __pub_people)
                    ORDER BY pid ASC LIMIT 5
                    """
                ).fetchall()
            ]
            if bad_p:
                raise _privacy_audit_error(
                    f"search_entities builder refused entity_identifiers referencing non-publishable person_id(s): {bad_p}"
                )

    eid_e = ""
    if lbl_schema is not None and n_labels_in > 0:
        _require_columns(lbl_schema, ("entity_id", "label_kind", "label"), "entity_labels")
        eid_e = _col_varchar(lbl_schema, "entity_id")

    sup_e = ""
    cur_e = ""
    if rd_schema is not None and n_rd_in > 0:
        _require_columns(rd_schema, ("superseded_id", "current_id"), "entity_redirects")
        _assert_valid_spine_ids_sql(
            con, "__src_entity_redirects", "superseded_id", "entity_redirects.superseded_id", n_rd_in
        )
        sup_e = _col_varchar(rd_schema, "superseded_id")
        cur_e = _col_varchar(rd_schema, "current_id")

    # Single unified hash-join privacy check across entity_identifiers.org_id, entity_labels.entity_id,
    # and entity_redirects.(superseded_id, current_id) against __pub_orgs U __pub_people.
    ref_parts: list[str] = []
    if id_schema is not None and n_id_in > 0 and "org_id" in id_schema.names:
        ref_parts.append("SELECT 1 AS src_ord, oid AS ref_id FROM __ident_raw WHERE oid IS NOT NULL")
    if lbl_schema is not None and n_labels_in > 0:
        ref_parts.append(f"SELECT 2 AS src_ord, {eid_e} AS ref_id FROM __src_entity_labels WHERE {eid_e} IS NOT NULL")
    if rd_schema is not None and n_rd_in > 0:
        ref_parts.append(f"SELECT 3 AS src_ord, {sup_e} AS ref_id FROM __src_entity_redirects")
        ref_parts.append(f"SELECT 4 AS src_ord, {cur_e} AS ref_id FROM __src_entity_redirects WHERE {cur_e} IS NOT NULL")

    bad_by_src: dict[int, list[str]] = {1: [], 2: [], 3: [], 4: []}
    if ref_parts:
        refs_union = " UNION ALL ".join(ref_parts)
        for src_ord, ref_id in con.execute(
            f"""
            WITH pub_ent AS (
              SELECT org_id AS entity_id, TRUE AS is_org FROM __pub_orgs
              UNION ALL
              SELECT person_id AS entity_id, FALSE AS is_org FROM __pub_people
            ),
            refs AS ({refs_union})
            SELECT DISTINCT r.src_ord, r.ref_id
            FROM refs r
            LEFT JOIN pub_ent p ON p.entity_id = r.ref_id
            WHERE p.entity_id IS NULL OR (r.src_ord = 1 AND NOT p.is_org)
            ORDER BY r.src_ord ASC, r.ref_id ASC
            LIMIT 20
            """
        ).fetchall():
            lst = bad_by_src[int(src_ord)]
            if len(lst) < 5:
                lst.append(ref_id)

    # Enforce exact fail-closed error precedence: identifiers -> labels -> redirects.
    if id_schema is not None and n_id_in > 0:
        if bad_by_src[1]:
            raise _privacy_audit_error(
                f"search_entities builder refused entity_identifiers referencing non-publishable org_id(s): {bad_by_src[1]}"
            )
        # Since every non-null pid is in __pub_people and every non-null oid is in __pub_orgs,
        # holder can only fail when holder IS NULL (when both columns exist) or non-publishable otherwise.
        if "person_id" in id_schema.names and "org_id" in id_schema.names:
            bad_holder_row = con.execute("SELECT holder FROM __ident_raw WHERE holder IS NULL LIMIT 1").fetchone()
        else:
            bad_holder_row = con.execute(
                """
                SELECT holder FROM __ident_raw
                WHERE holder IS NULL OR holder NOT IN (SELECT entity_id FROM __pub_entities)
                LIMIT 1
                """
            ).fetchone()
        if bad_holder_row is not None:
            raise _privacy_audit_error(
                f"search_entities builder refused entity_identifiers referencing non-publishable holder: {bad_holder_row[0]!r}"
            )

        con.execute(
            """
            CREATE TEMP VIEW __ident_valid AS
            SELECT
              ek, ss, sv, pid, oid, holder,
              (ek || '@' || ss || '@' || sv) AS member_key
            FROM __ident_raw
            WHERE ek IS NOT NULL AND ss IS NOT NULL AND sv IS NOT NULL
              AND length(_se_trim(ek)) > 0
              AND length(_se_trim(ss)) > 0
              AND length(_se_trim(sv)) > 0
              AND NOT contains(ek, '@')
              AND NOT contains(ss, '@')
              AND NOT contains(sv, '@')
            """
        )
        if "entity_identifiers" in active_sources or not ring1_only:
            valid_ident_count, id_kept = (
                int(v)
                for v in con.execute(
                    f"""
                    SELECT
                      COUNT(*),
                      COUNT(*) FILTER (WHERE length(member_key) BETWEEN 1 AND {SEARCH_MAX_KEY_CHARS})
                    FROM __ident_valid
                    """
                ).fetchone()
            )
            dropped_invalid += n_id_in - valid_ident_count
            dropped_overlong += valid_ident_count - id_kept
        else:
            # Ring-1 entity-centric mode never emits entity_identifiers rows; exact Ring-1 ident count
            # is computed directly inside _ensure_ident_enrichment after SEMI JOIN pruning!
            valid_ident_count = n_id_in

    # 4. entity_labels valid/deduped views + exact counts
    need_full_labels_dedup = "entity_labels" in active_sources
    if lbl_schema is not None and n_labels_in > 0:
        if bad_by_src[2]:
            raise _privacy_audit_error(
                f"search_entities builder refused entity_labels referencing non-publishable entity_id(s): {bad_by_src[2]}"
            )
        lkind_e = _col_varchar(lbl_schema, "label_kind")
        lbl_e = _col_varchar(lbl_schema, "label")
        if "entity_kind" in lbl_schema.names:
            ekind_e = _col_varchar(lbl_schema, "entity_kind")
        else:
            ekind_e = (
                f"CASE WHEN {eid_e} IS NOT NULL AND starts_with({eid_e}, 'person:') THEN 'person' "
                f"WHEN {eid_e} IS NOT NULL AND starts_with({eid_e}, 'org:') THEN 'organization' "
                "ELSE NULL::VARCHAR END"
            )
        t_is_null_e, t_str_e, t_int_e = _build_tenure_sql(lbl_schema)

        lbl_exp_filter = ""
        if "export_public" in lbl_schema.names:
            lbl_exp_filter = " AND COALESCE(TRY_CAST(TRIM(CAST(lbl_export_public AS VARCHAR)) AS BOOLEAN), FALSE) = TRUE"
            lbl_exp_select = ", export_public AS lbl_export_public"
        else:
            lbl_exp_select = ""

        con.execute(
            f"""
            CREATE TEMP VIEW __labels_base AS
            SELECT
              {eid_e} AS eid,
              {lkind_e} AS lkind,
              {lbl_e} AS lbl,
              {ekind_e} AS ekind,
              ({t_is_null_e}) AS tenure_is_null,
              ({t_str_e}) AS tenure_s,
              ({t_int_e}) AS tenure_int{lbl_exp_select}
            FROM __src_entity_labels
            """
        )
        if need_full_labels_dedup:
            con.execute(
                f"""
                CREATE TEMP VIEW __labels_valid AS
                SELECT
                  eid, lkind, lbl, ekind, tenure_is_null, tenure_s, tenure_int,
                  (eid || '@' || lkind || '@' || lbl || '@' || tenure_s) AS member_key
                FROM __labels_base
                WHERE eid IS NOT NULL
                  AND length(_se_trim(eid)) > 0
                  AND length(eid) <= {SEARCH_MAX_KEY_CHARS}
                  AND lkind IS NOT NULL
                  AND lower(_se_trim(lkind)) <> 'matching_alias'
                  AND lbl IS NOT NULL{lbl_exp_filter}
                """
            )
            con.execute(
                f"""
                CREATE TEMP VIEW __labels_len_ok AS
                SELECT * FROM __labels_valid
                WHERE length(member_key) BETWEEN 1 AND {SEARCH_MAX_KEY_CHARS}
                """
            )
            lbl_valid_cnt, lbl_len_ok_cnt, lbl_kept = (
                int(v)
                for v in con.execute(
                    f"""
                    SELECT
                      COUNT(*),
                      COUNT(*) FILTER (WHERE length(member_key) BETWEEN 1 AND {SEARCH_MAX_KEY_CHARS}),
                      COUNT(DISTINCT CASE WHEN length(member_key) BETWEEN 1 AND {SEARCH_MAX_KEY_CHARS} THEN member_key END)
                    FROM __labels_valid
                    """
                ).fetchone()
            )
            lbl_deduped = lbl_len_ok_cnt - lbl_kept
            if lbl_deduped == 0:
                con.execute(
                    """
                    CREATE TEMP VIEW __labels_deduped AS
                    SELECT member_key, eid, lkind, lbl, ekind, tenure_int
                    FROM __labels_len_ok
                    """
                )
            else:
                con.execute(
                    """
                    CREATE TEMP VIEW __labels_deduped AS
                    SELECT member_key, eid, lkind, lbl, ekind, tenure_int
                    FROM __labels_len_ok
                    QUALIFY row_number() OVER (
                      PARTITION BY member_key
                      ORDER BY
                        eid ASC NULLS LAST,
                        lkind ASC NULLS LAST,
                        lbl ASC NULLS LAST,
                        tenure_is_null ASC NULLS LAST,
                        tenure_s ASC NULLS LAST,
                        ekind ASC NULLS LAST,
                        tenure_int ASC NULLS LAST
                    ) = 1
                    """
                )
            dropped_invalid += n_labels_in - lbl_valid_cnt
            dropped_overlong += lbl_valid_cnt - lbl_len_ok_cnt
            deduped_rows += lbl_deduped

    # 5. entity_redirects privacy error checks
    if rd_schema is not None and n_rd_in > 0:
        if bad_by_src[3]:
            raise _privacy_audit_error(
                f"search_entities builder refused entity_redirects with non-publishable superseded_id(s): {bad_by_src[3]}"
            )
        has_null_cur = con.execute(f"SELECT 1 FROM __src_entity_redirects WHERE {cur_e} IS NULL LIMIT 1").fetchone()
        if has_null_cur is not None or bad_by_src[4]:
            bad_cur = ([None] if has_null_cur is not None else []) + bad_by_src[4]
            raise _privacy_audit_error(
                f"search_entities builder refused entity_redirects with non-publishable current_id(s): {bad_cur[:5]}"
            )
        rd_kept = n_rd_in

    # 6. Ring-1 organization filter (when ring1_only=True):
    #    Keep org:* OR orgs with degree >= 1 in projected_relationships OR orgs with any non-state_charter identifier,
    #    recursively closed under entity_redirects via tiny-graph closure + spillable materialized Parquet
    #    (avoids unspillable 5M-row WITH RECURSIVE OOM at 512MB and eliminates view re-evaluation!).
    ring1_ids_path: Path | None = None
    ring1_ids_registered = False
    active_orgs_path: Path | None = None
    active_orgs_registered = False
    if ring1_only:
        seed_parts = [
            "SELECT CAST(org_id AS VARCHAR) AS id FROM __src_organizations WHERE starts_with(CAST(org_id AS VARCHAR), 'org:')",
            "SELECT person_id AS id FROM __pub_people WHERE person_id IS NOT NULL",
        ]
        if n_proj_in > 0:
            proj_schema = schemas["projected_relationships"]
            _require_columns(proj_schema, ("subject_entity_id", "object_entity_id"), "projected_relationships")
            subj_e = _col_varchar(proj_schema, "subject_entity_id")
            obj_e = _col_varchar(proj_schema, "object_entity_id")
            seed_parts.append(f"SELECT {subj_e} AS id FROM __src_projected_relationships WHERE {subj_e} IS NOT NULL")
            seed_parts.append(f"SELECT {obj_e} AS id FROM __src_projected_relationships WHERE {obj_e} IS NOT NULL")
        if id_schema is not None and n_id_in > 0:
            seed_parts.append(
                "SELECT oid AS id FROM __ident_raw WHERE oid IS NOT NULL AND ss IS NOT NULL AND ss <> 'state_charter'"
            )
        seed_union_sql = " UNION ALL ".join(seed_parts)
        ring1_ids_path = spill_dir / "ring1_closed_ids.parquet"
        if rd_schema is not None and n_rd_in > 0:
            sup_e = _col_varchar(rd_schema, "superseded_id")
            cur_e = _col_varchar(rd_schema, "current_id")
            seed_pq = spill_dir / "ring1_seed.parquet"
            con.execute(
                f"""
                COPY (
                    SELECT DISTINCT id FROM ({seed_union_sql})
                    WHERE id IS NOT NULL AND id <> ''
                ) TO {_sql_quote(seed_pq.as_posix())} (FORMAT PARQUET, COMPRESSION LZ4)
                """
            )
            seed_reg = _register_parquet_files(con, "__ring1_seed_raw", "__raw_ring1_seed", (seed_pq,))
            con.execute(
                f"""
                CREATE TEMP TABLE __rd_edges AS
                SELECT {sup_e} AS src, {cur_e} AS dst
                FROM __src_entity_redirects
                WHERE {sup_e} IS NOT NULL AND {cur_e} IS NOT NULL AND {sup_e} <> {cur_e}
                UNION
                SELECT {cur_e} AS src, {sup_e} AS dst
                FROM __src_entity_redirects
                WHERE {sup_e} IS NOT NULL AND {cur_e} IS NOT NULL AND {sup_e} <> {cur_e}
                """
            )
            # Run WITH RECURSIVE strictly on the tiny entity_redirects graph seeded by (seed ∩ V(rd_edges)).
            con.execute(
                """
                CREATE TEMP TABLE __rd_closed_ids AS
                WITH RECURSIVE closed(id) AS (
                    SELECT DISTINCT e.src AS id
                    FROM __rd_edges e
                    SEMI JOIN __ring1_seed_raw s ON s.id = e.src
                    UNION
                    SELECT e.dst AS id
                    FROM closed c
                    JOIN __rd_edges e ON e.src = c.id
                )
                SELECT DISTINCT id FROM closed WHERE id IS NOT NULL AND id <> ''
                """
            )
            con.execute(
                f"""
                COPY (
                    SELECT id FROM __ring1_seed_raw
                    UNION
                    SELECT id FROM __rd_closed_ids
                ) TO {_sql_quote(ring1_ids_path.as_posix())} (FORMAT PARQUET, COMPRESSION LZ4)
                """
            )
            con.execute("DROP TABLE IF EXISTS __rd_closed_ids")
            con.execute("DROP TABLE IF EXISTS __rd_edges")
            con.execute("DROP VIEW IF EXISTS __ring1_seed_raw")
            if seed_reg:
                con.unregister("__raw_ring1_seed")
            seed_pq.unlink(missing_ok=True)
        else:
            con.execute(
                f"""
                COPY (
                    SELECT DISTINCT id FROM ({seed_union_sql})
                    WHERE id IS NOT NULL AND id <> ''
                ) TO {_sql_quote(ring1_ids_path.as_posix())} (FORMAT PARQUET, COMPRESSION LZ4)
                """
            )
        ring1_ids_registered = _register_parquet_files(
            con, "__ring1_closed_ids", "__raw_ring1_closed_ids", (ring1_ids_path,)
        )

        if n_orgs > 0:
            active_orgs_path = spill_dir / "active_organizations.parquet"
            con.execute(
                f"""
                COPY (
                    SELECT o.*
                    FROM __src_organizations o
                    SEMI JOIN __ring1_closed_ids r ON r.id = CAST(o.org_id AS VARCHAR)
                    ORDER BY CAST(o.org_id AS VARCHAR) ASC NULLS LAST
                ) TO {_sql_quote(active_orgs_path.as_posix())} (FORMAT PARQUET, COMPRESSION LZ4)
                """
            )
            active_orgs_registered = _register_parquet_files(
                con, "__active_organizations", "__raw_active_organizations", (active_orgs_path,)
            )
        else:
            con.execute("CREATE TEMP VIEW __active_organizations AS SELECT * FROM __src_organizations")
        n_orgs_emitted = int(con.execute("SELECT COUNT(*) FROM __active_organizations").fetchone()[0])
    else:
        con.execute("CREATE TEMP VIEW __active_organizations AS SELECT * FROM __src_organizations")
        n_orgs_emitted = n_orgs

    active_set = set(active_sources)
    all_counts = {
        "entity_identifiers": id_kept,
        "entity_labels": lbl_kept,
        "entity_redirects": rd_kept,
        "organizations": n_orgs_emitted,
        "people": n_people,
    }
    rows_by_source = {s: (all_counts[s] if s in active_set else 0) for s in SEARCH_ENTITIES_SOURCES_ORDERED}
    return _PreparedSearchContext(
        con=con,
        spill_dir=spill_dir,
        schemas=schemas,
        active_sources=active_sources,
        ring1_only=ring1_only,
        rows_by_source=rows_by_source,
        dropped_overlong=dropped_overlong,
        dropped_invalid=dropped_invalid,
        deduped_rows=deduped_rows,
        valid_ident_count=valid_ident_count,
        valid_label_count=lbl_kept,
        has_raw_labels=bool(lbl_schema is not None and n_labels_in > 0),
        ring1_ids_path=ring1_ids_path,
        ring1_ids_registered=ring1_ids_registered,
        active_orgs_path=active_orgs_path,
        active_orgs_registered=active_orgs_registered,
    )


def _ensure_ident_enrichment(ctx: _PreparedSearchContext) -> None:
    if ctx.enrichment_ready:
        return
    if ctx.valid_ident_count == 0:
        ctx.con.execute(
            """
            CREATE TEMP VIEW __entity_ident_enrichment AS
            SELECT
              NULL::VARCHAR AS holder,
              []::VARCHAR[] AS identifier_schemes,
              []::VARCHAR[] AS extra_identifiers
            WHERE FALSE
            """
        )
    else:
        max_extra = SEARCH_MAX_LIST_ELEMENTS - 1
        est_count = (ctx.valid_ident_count + 2) // 3 if ctx.ring1_only else ctx.valid_ident_count
        n_buckets = max(1, min(16, (est_count + _ENRICHMENT_ROWS_PER_BUCKET - 1) // _ENRICHMENT_ROWS_PER_BUCKET))

        def _agg_ident_sql(src_view: str) -> str:
            return f"""
              WITH grouped AS (
                SELECT
                  holder,
                  COUNT(*) AS n_rows,
                  ANY_VALUE(ss) AS one_ss,
                  ANY_VALUE(sv) AS one_sv,
                  list(struct_pack(ss := ss, sv := sv)) AS raw_pairs
                FROM {src_view}
                GROUP BY holder
              ),
              prepared AS (
                SELECT
                  holder,
                  n_rows,
                  _se_clean_tok(holder) AS holder_tok,
                  CASE
                    WHEN n_rows = 1 THEN
                      CASE WHEN _se_clean_tok(one_ss) IS NOT NULL THEN [_se_clean_tok(one_ss)] ELSE []::VARCHAR[] END
                    ELSE
                      list_transform(
                        list_sort(
                          list_distinct(
                            list_filter(
                              list_transform(raw_pairs, p -> p.ss),
                              s -> _se_clean_tok(s) IS NOT NULL
                            )
                          )
                        ),
                        s -> _se_clean_tok(s)
                      )
                  END AS schemes_trimmed,
                  CASE WHEN n_rows = 1 THEN _se_clean_tok(one_ss || ':' || one_sv) ELSE NULL::VARCHAR END AS one_t1,
                  CASE WHEN n_rows = 1 THEN _se_clean_tok(one_sv) ELSE NULL::VARCHAR END AS one_t2,
                  CASE
                    WHEN n_rows > 1 THEN
                      flatten(
                        list_transform(
                          list_sort(raw_pairs),
                          p -> [_se_clean_tok(p.ss || ':' || p.sv), _se_clean_tok(p.sv)]
                        )
                      )
                    ELSE NULL
                  END AS raw_toks
                FROM grouped
              )
              SELECT
                holder,
                CASE
                  WHEN n_rows = 1 THEN schemes_trimmed
                  ELSE list_filter(
                    schemes_trimmed,
                    (x, i) -> x IS NOT NULL AND list_position(schemes_trimmed, x) = i
                  )[:{SEARCH_MAX_LIST_ELEMENTS}]
                END AS identifier_schemes,
                CASE
                  WHEN n_rows = 1 THEN
                    CASE
                      WHEN one_t1 IS NOT NULL AND (holder_tok IS NULL OR one_t1 != holder_tok)
                        AND one_t2 IS NOT NULL AND (holder_tok IS NULL OR one_t2 != holder_tok) AND one_t2 != one_t1
                      THEN [one_t1, one_t2]
                      WHEN one_t1 IS NOT NULL AND (holder_tok IS NULL OR one_t1 != holder_tok)
                      THEN [one_t1]
                      WHEN one_t2 IS NOT NULL AND (holder_tok IS NULL OR one_t2 != holder_tok)
                      THEN [one_t2]
                      ELSE []::VARCHAR[]
                    END
                  ELSE list_filter(
                    raw_toks,
                    (x, i) -> x IS NOT NULL
                      AND (holder_tok IS NULL OR x != holder_tok)
                      AND list_position(raw_toks, x) = i
                  )[:{max_extra}]
                END AS extra_identifiers
              FROM prepared
            """

        enr_paths: list[Path] = []
        if n_buckets == 1:
            enr_path = ctx.spill_dir / "ident_enrichment_0000.parquet"
            if ctx.ring1_only:
                ctx.con.execute(
                    """
                    CREATE OR REPLACE TEMP VIEW __ident_enr_src AS
                    SELECT i.holder, i.ss, i.sv
                    FROM __ident_valid i
                    SEMI JOIN __ring1_closed_ids r ON r.id = i.holder
                    """
                )
                src_view = "__ident_enr_src"
            else:
                src_view = "__ident_valid"
            ctx.con.execute(
                f"COPY ({_agg_ident_sql(src_view)}) TO {_sql_quote(enr_path.as_posix())} (FORMAT PARQUET, COMPRESSION LZ4)"
            )
            if ctx.ring1_only:
                ctx.con.execute("DROP VIEW IF EXISTS __ident_enr_src")
            enr_paths.append(enr_path)
        else:
            # Single-pass hash partitioning into per-bucket LZ4 Parquet files (scans Ring-1 idents ONCE
            # instead of n_buckets times -> 16x less scan I/O at 512MB!).
            buckets_dir = ctx.spill_dir / "ident_buckets"
            buckets_dir.mkdir(parents=True, exist_ok=True)
            semi_join = "SEMI JOIN __ring1_closed_ids r ON r.id = i.holder" if ctx.ring1_only else ""
            try:
                ctx.con.execute(
                    f"""
                    COPY (
                      SELECT
                        i.holder,
                        i.ss,
                        i.sv,
                        CAST(hash(i.holder) % {n_buckets} AS INTEGER) AS b
                      FROM __ident_valid i
                      {semi_join}
                    ) TO {_sql_quote(buckets_dir.as_posix())} (FORMAT PARQUET, COMPRESSION LZ4, PARTITION_BY (b))
                    """
                )
                bucket_dirs = sorted(p for p in buckets_dir.glob("b=*") if p.is_dir())
                for idx, b_dir in enumerate(bucket_dirs):
                    b_files = sorted(b_dir.glob("*.parquet"))
                    if not b_files:
                        continue
                    enr_path = ctx.spill_dir / f"ident_enrichment_{idx:04d}.parquet"
                    reg_b = _register_parquet_files(ctx.con, "__ident_bucket_cur", "__raw_ident_bucket_cur", b_files)
                    try:
                        ctx.con.execute(
                            f"COPY ({_agg_ident_sql('__ident_bucket_cur')}) TO {_sql_quote(enr_path.as_posix())} (FORMAT PARQUET, COMPRESSION LZ4)"
                        )
                    finally:
                        ctx.con.execute("DROP VIEW IF EXISTS __ident_bucket_cur")
                        if reg_b:
                            ctx.con.unregister("__raw_ident_bucket_cur")
                        for bf in b_files:
                            bf.unlink(missing_ok=True)
                        try:
                            b_dir.rmdir()
                        except OSError:
                            pass
                    enr_paths.append(enr_path)
            finally:
                if buckets_dir.exists():
                    for leftover in sorted(buckets_dir.rglob("*"), reverse=True):
                        if leftover.is_file():
                            leftover.unlink(missing_ok=True)
                        elif leftover.is_dir():
                            try:
                                leftover.rmdir()
                            except OSError:
                                pass
                    try:
                        buckets_dir.rmdir()
                    except OSError:
                        pass

        if not enr_paths:
            ctx.con.execute(
                """
                CREATE TEMP VIEW __entity_ident_enrichment AS
                SELECT
                  NULL::VARCHAR AS holder,
                  []::VARCHAR[] AS identifier_schemes,
                  []::VARCHAR[] AS extra_identifiers
                WHERE FALSE
                """
            )
        else:
            ctx.enrichment_paths = tuple(enr_paths)
            ctx.enrichment_registered = _register_parquet_files(
                ctx.con,
                "__entity_ident_enrichment",
                "__raw_ident_enrichment",
                enr_paths,
            )
    ctx.enrichment_ready = True


def _ensure_alias_enrichment(ctx: _PreparedSearchContext) -> None:
    """Build per-entity alias text in a single pass over pre-filtered non-canonical, non-matching_alias labels."""
    if ctx.alias_enrichment_ready:
        return
    if not ctx.ring1_only or not ctx.has_raw_labels:
        ctx.con.execute(
            """
            CREATE TEMP VIEW __entity_alias_enrichment AS
            SELECT
              NULL::VARCHAR AS eid,
              NULL::VARCHAR AS alias_text
            WHERE FALSE
            """
        )
    else:
        org_id_e = _col_varchar(ctx.schemas["organizations"], "org_id")
        ppl_id_e = _col_varchar(ctx.schemas["people"], "person_id")
        org_cname = _col_varchar(ctx.schemas["organizations"], "canonical_name")
        ppl_cname = _col_varchar(ctx.schemas["people"], "canonical_name")
        lbl_cols = {str(r[0]).lower() for r in ctx.con.execute("DESCRIBE __labels_base").fetchall()}
        alias_exp_filter = (
            " AND COALESCE(TRY_CAST(TRIM(CAST(lbl_export_public AS VARCHAR)) AS BOOLEAN), FALSE) = TRUE"
            if "lbl_export_public" in lbl_cols
            else ""
        )
        alias_path = ctx.spill_dir / "alias_enrichment.parquet"
        ctx.con.execute(
            f"""
            COPY (
              WITH filtered_lbls AS (
                SELECT
                  eid,
                  _se_clean_text(lbl) AS lbl_clean
                FROM __labels_base
                WHERE eid IS NOT NULL
                  AND length(_se_trim(eid)) > 0
                  AND length(eid) <= {SEARCH_MAX_KEY_CHARS}
                  AND lkind IS NOT NULL
                  AND lower(_se_trim(lkind)) NOT IN ('matching_alias', 'canonical')
                  AND lbl IS NOT NULL
                  AND length(eid || '@' || lkind || '@' || lbl || '@' || tenure_s) BETWEEN 1 AND {SEARCH_MAX_KEY_CHARS}{alias_exp_filter}
              ),
              ring1_names AS (
                SELECT {org_id_e} AS eid, lower(_se_clean_text({org_cname})) AS cname_lower
                FROM __active_organizations
                UNION ALL
                SELECT {ppl_id_e} AS eid, lower(_se_clean_text({ppl_cname})) AS cname_lower
                FROM __src_people
              ),
              clean_lbls AS (
                SELECT DISTINCT
                  l.eid,
                  l.lbl_clean
                FROM filtered_lbls l
                JOIN ring1_names r ON r.eid = l.eid
                WHERE l.lbl_clean IS NOT NULL
                  AND (r.cname_lower IS NULL OR lower(l.lbl_clean) != r.cname_lower)
              ),
              ranked AS (
                SELECT
                  eid,
                  lbl_clean,
                  row_number() OVER (PARTITION BY eid ORDER BY lbl_clean ASC) AS rn
                FROM clean_lbls
              )
              SELECT
                eid,
                left(
                  string_agg(lbl_clean, ' | ' ORDER BY lbl_clean ASC),
                  {SEARCH_RING1_ALIAS_MAX_CHARS}
                ) AS alias_text
              FROM ranked
              WHERE rn <= {SEARCH_RING1_ALIAS_MAX_COUNT}
              GROUP BY eid
            ) TO {_sql_quote(alias_path.as_posix())} (FORMAT PARQUET, COMPRESSION LZ4)
            """
        )
        ctx.alias_enrichment_paths = (alias_path,)
        ctx.alias_enrichment_registered = _register_parquet_files(
            ctx.con,
            "__entity_alias_enrichment",
            "__raw_alias_enrichment",
            (alias_path,),
        )
    ctx.alias_enrichment_ready = True


def _drop_ident_enrichment(ctx: _PreparedSearchContext) -> None:
    if ctx.enrichment_ready:
        ctx.con.execute("DROP VIEW IF EXISTS __entity_ident_enrichment")
        if ctx.enrichment_registered:
            ctx.con.unregister("__raw_ident_enrichment")
            ctx.enrichment_registered = False
        for enr_path in ctx.enrichment_paths:
            enr_path.unlink(missing_ok=True)
        ctx.enrichment_paths = ()
        ctx.enrichment_ready = False
    if ctx.alias_enrichment_ready:
        ctx.con.execute("DROP VIEW IF EXISTS __entity_alias_enrichment")
        if ctx.alias_enrichment_registered:
            ctx.con.unregister("__raw_alias_enrichment")
            ctx.alias_enrichment_registered = False
        for alias_path in ctx.alias_enrichment_paths:
            alias_path.unlink(missing_ok=True)
        ctx.alias_enrichment_paths = ()
        ctx.alias_enrichment_ready = False
    if ctx.active_orgs_path is not None:
        ctx.con.execute("DROP VIEW IF EXISTS __active_organizations")
        if ctx.active_orgs_registered:
            ctx.con.unregister("__raw_active_organizations")
            ctx.active_orgs_registered = False
        ctx.active_orgs_path.unlink(missing_ok=True)
        ctx.active_orgs_path = None
    if ctx.ring1_ids_path is not None:
        ctx.con.execute("DROP VIEW IF EXISTS __ring1_closed_ids")
        if ctx.ring1_ids_registered:
            ctx.con.unregister("__raw_ring1_closed_ids")
            ctx.ring1_ids_registered = False
        ctx.ring1_ids_path.unlink(missing_ok=True)
        ctx.ring1_ids_path = None


def _source_query_sql(
    ctx: _PreparedSearchContext,
    source_id: str,
    *,
    key_lo: str | None = None,
    key_hi: str | None = None,
) -> str:
    """Return the exact `SEARCH_ENTITIES_SCHEMA`-ordered SQL query for one `source_id`."""
    if source_id == "entity_identifiers":
        return f"""
        WITH base AS (
          SELECT
            ek, ss, sv, pid, oid, holder, member_key,
            (ss || ':' || sv) AS scheme_val,
            _se_clean_tok(holder) AS t0,
            _se_clean_tok(ss || ':' || sv) AS t1,
            _se_clean_tok(sv) AS t2,
            _se_clean_tok(ss) AS scheme_tok
          FROM __ident_valid
          WHERE length(member_key) BETWEEN 1 AND {SEARCH_MAX_KEY_CHARS}
        )
        SELECT
          'entity_identifiers'::VARCHAR AS source_id,
          member_key,
          scheme_val AS title,
          (ss || ' identifier ' || sv || ' (' || ek || ')')::VARCHAR AS summary,
          (scheme_val || ' ' || sv || ' ' || ek || ' ' || holder)::VARCHAR AS body,
          ['identifier']::VARCHAR[] AS entity_kinds,
          []::VARCHAR[] AS org_kinds,
          []::VARCHAR[] AS states,
          CASE WHEN scheme_tok IS NOT NULL THEN [scheme_tok] ELSE []::VARCHAR[] END AS identifier_schemes,
          list_filter(
            [
              t0,
              CASE WHEN t1 IS NOT NULL AND (t0 IS NULL OR t1 != t0) THEN t1 ELSE NULL::VARCHAR END,
              CASE WHEN t2 IS NOT NULL AND (t0 IS NULL OR t2 != t0) AND (t1 IS NULL OR t2 != t1) THEN t2 ELSE NULL::VARCHAR END
            ],
            x -> x IS NOT NULL
          ) AS identifiers,
          holder AS entity_id,
          oid AS org_id,
          pid AS person_id,
          NULL::VARCHAR AS canonical_name,
          NULL::VARCHAR AS org_kind,
          NULL::VARCHAR AS state,
          NULL::VARCHAR AS primary_role,
          NULL::VARCHAR AS status,
          ek AS entity_kind,
          NULL::VARCHAR AS label_kind,
          NULL::VARCHAR AS label,
          NULL::BIGINT AS tenure,
          ss AS source_system,
          sv AS source_identifier,
          NULL::VARCHAR AS superseded_id,
          NULL::VARCHAR AS current_id,
          NULL::VARCHAR AS reason
        FROM base
        ORDER BY member_key ASC NULLS LAST
        """

    if source_id == "entity_labels":
        return """
        SELECT
          'entity_labels'::VARCHAR AS source_id,
          member_key,
          (lbl || ' (' || lkind || ' label)')::VARCHAR AS title,
          (lkind || ' ' || COALESCE(NULLIF(ekind, ''), 'entity') || ' label for ' || eid)::VARCHAR AS summary,
          (lbl || ' \u2014 ' || lkind || ' ' || COALESCE(NULLIF(ekind, ''), 'entity') || ' label for ' || eid)::VARCHAR AS body,
          ['label']::VARCHAR[] AS entity_kinds,
          _se_singleton_list(lkind) AS org_kinds,
          []::VARCHAR[] AS states,
          []::VARCHAR[] AS identifier_schemes,
          _se_singleton_list(eid) AS identifiers,
          eid AS entity_id,
          NULL::VARCHAR AS org_id,
          NULL::VARCHAR AS person_id,
          NULL::VARCHAR AS canonical_name,
          NULL::VARCHAR AS org_kind,
          NULL::VARCHAR AS state,
          NULL::VARCHAR AS primary_role,
          NULL::VARCHAR AS status,
          ekind AS entity_kind,
          lkind AS label_kind,
          lbl AS label,
          tenure_int AS tenure,
          NULL::VARCHAR AS source_system,
          NULL::VARCHAR AS source_identifier,
          NULL::VARCHAR AS superseded_id,
          NULL::VARCHAR AS current_id,
          NULL::VARCHAR AS reason
        FROM __labels_deduped
        ORDER BY member_key ASC NULLS LAST
        """

    if source_id == "entity_redirects":
        rd_schema = ctx.schemas["entity_redirects"]
        return f"""
        WITH base AS (
          SELECT
            {_col_varchar(rd_schema, 'superseded_id')} AS sup_id,
            {_col_varchar(rd_schema, 'current_id')} AS cur_id,
            {_col_varchar(rd_schema, 'entity_kind')} AS ek,
            {_col_varchar(rd_schema, 'reason')} AS rsn,
            {_col_varchar(rd_schema, 'since')} AS sn
          FROM __src_entity_redirects
        ),
        toks AS (
          SELECT
            *,
            _se_clean_tok(sup_id) AS t0,
            _se_clean_tok(cur_id) AS t1
          FROM base
        )
        SELECT
          'entity_redirects'::VARCHAR AS source_id,
          sup_id AS member_key,
          (sup_id || ' -> ' || cur_id)::VARCHAR AS title,
          (
            'Superseded '
            || COALESCE(NULLIF(ek, ''), 'entity')
            || ' ('
            || COALESCE(NULLIF(rsn, ''), 'redirected')
            || ') -> '
            || cur_id
          )::VARCHAR AS summary,
          (
            sup_id || ' superseded by ' || cur_id || ' ('
            || COALESCE(NULLIF(ek, ''), 'entity') || ', '
            || COALESCE(NULLIF(rsn, ''), 'redirected')
            || CASE WHEN sn IS NOT NULL AND sn != '' THEN ', since ' || sn || ')' ELSE ')' END
          )::VARCHAR AS body,
          ['redirect']::VARCHAR[] AS entity_kinds,
          []::VARCHAR[] AS org_kinds,
          []::VARCHAR[] AS states,
          []::VARCHAR[] AS identifier_schemes,
          list_filter(
            [
              t0,
              CASE WHEN t1 IS NOT NULL AND (t0 IS NULL OR t1 != t0) THEN t1 ELSE NULL::VARCHAR END
            ],
            x -> x IS NOT NULL
          ) AS identifiers,
          sup_id AS entity_id,
          NULL::VARCHAR AS org_id,
          NULL::VARCHAR AS person_id,
          NULL::VARCHAR AS canonical_name,
          NULL::VARCHAR AS org_kind,
          NULL::VARCHAR AS state,
          NULL::VARCHAR AS primary_role,
          NULL::VARCHAR AS status,
          ek AS entity_kind,
          NULL::VARCHAR AS label_kind,
          NULL::VARCHAR AS label,
          NULL::BIGINT AS tenure,
          NULL::VARCHAR AS source_system,
          NULL::VARCHAR AS source_identifier,
          sup_id AS superseded_id,
          cur_id AS current_id,
          rsn AS reason
        FROM toks
        ORDER BY member_key ASC NULLS LAST
        """

    if source_id == "organizations":
        org_schema = ctx.schemas["organizations"]
        org_id_expr = _col_varchar(org_schema, "org_id")
        org_range_preds: list[str] = []
        enr_range_preds: list[str] = []
        alias_range_preds: list[str] = []
        if key_lo is not None:
            q_lo = _sql_quote(key_lo)
            org_range_preds.append(f"{org_id_expr} >= {q_lo}")
            enr_range_preds.append(f"holder >= {q_lo}")
            alias_range_preds.append(f"eid >= {q_lo}")
        if key_hi is not None:
            q_hi = _sql_quote(key_hi)
            org_range_preds.append(f"{org_id_expr} < {q_hi}")
            enr_range_preds.append(f"holder < {q_hi}")
            alias_range_preds.append(f"eid < {q_hi}")
        org_where = ("WHERE " + " AND ".join(org_range_preds)) if org_range_preds else ""
        enr_sub = (
            f"(SELECT * FROM __entity_ident_enrichment WHERE {' AND '.join(enr_range_preds)})"
            if enr_range_preds
            else "__entity_ident_enrichment"
        )
        alias_sub = (
            f"(SELECT * FROM __entity_alias_enrichment WHERE {' AND '.join(alias_range_preds)})"
            if alias_range_preds
            else "__entity_alias_enrichment"
        )
        if ctx.ring1_only:
            body_expr = (
                "NULLIF(concat_ws(' ', c.c_clean, c.ok_clean, c.st_clean, c.ctry_clean, c.stat_clean, "
                "CASE WHEN a.alias_text IS NOT NULL AND (c.c_clean IS NULL OR lower(a.alias_text) != lower(c.c_clean)) "
                "THEN a.alias_text ELSE NULL::VARCHAR END), '')"
            )
            alias_join = f"LEFT JOIN {alias_sub} a ON c.oid = a.eid"
        else:
            body_expr = "NULLIF(concat_ws(' ', c.c_clean, c.ok_clean, c.st_clean, c.ctry_clean, c.stat_clean), '')"
            alias_join = ""
        return f"""
        WITH base AS (
          SELECT
            {org_id_expr} AS oid,
            {_col_varchar(org_schema, 'canonical_name')} AS cname,
            {_col_varchar(org_schema, 'org_kind')} AS okind,
            {_col_varchar(org_schema, 'state')} AS st,
            {_col_varchar(org_schema, 'country')} AS ctry,
            {_col_varchar(org_schema, 'status')} AS stat
          FROM __active_organizations
          {org_where}
        ),
        clean AS (
          SELECT
            b.*,
            _se_clean_text(b.cname) AS c_clean,
            _se_clean_text(b.okind) AS ok_clean,
            _se_clean_text(b.st) AS st_clean,
            _se_clean_text(b.ctry) AS ctry_clean,
            _se_clean_text(b.stat) AS stat_clean,
            NULLIF(concat_ws(', ', _se_clean_text(b.okind), _se_clean_text(b.st)), '') AS meta_parts
          FROM base b
        )
        SELECT
          'organizations'::VARCHAR AS source_id,
          c.oid AS member_key,
          c.cname AS title,
          CASE
            WHEN c.c_clean IS NOT NULL AND c.meta_parts IS NOT NULL THEN c.c_clean || ' (' || c.meta_parts || ')'
            WHEN c.c_clean IS NOT NULL THEN c.c_clean
            ELSE c.meta_parts
          END AS summary,
          {body_expr} AS body,
          ['organization']::VARCHAR[] AS entity_kinds,
          _se_singleton_list(c.okind) AS org_kinds,
          _se_singleton_list(c.st) AS states,
          COALESCE(e.identifier_schemes, []::VARCHAR[]) AS identifier_schemes,
          list_prepend(_se_trim(c.oid), COALESCE(e.extra_identifiers, []::VARCHAR[])) AS identifiers,
          c.oid AS entity_id,
          c.oid AS org_id,
          NULL::VARCHAR AS person_id,
          c.cname AS canonical_name,
          c.okind AS org_kind,
          c.st AS state,
          NULL::VARCHAR AS primary_role,
          c.stat AS status,
          NULL::VARCHAR AS entity_kind,
          NULL::VARCHAR AS label_kind,
          NULL::VARCHAR AS label,
          NULL::BIGINT AS tenure,
          NULL::VARCHAR AS source_system,
          NULL::VARCHAR AS source_identifier,
          NULL::VARCHAR AS superseded_id,
          NULL::VARCHAR AS current_id,
          NULL::VARCHAR AS reason
        FROM clean c
        LEFT JOIN {enr_sub} e ON c.oid = e.holder
        {alias_join}
        ORDER BY member_key ASC NULLS LAST
        """

    if source_id == "people":
        ppl_schema = ctx.schemas["people"]
        if ctx.ring1_only:
            alias_arg = (
                ", CASE WHEN a.alias_text IS NOT NULL AND (c.c_clean IS NULL OR lower(a.alias_text) != lower(c.c_clean)) "
                "THEN a.alias_text ELSE NULL::VARCHAR END"
            )
            alias_join = "LEFT JOIN __entity_alias_enrichment a ON c.pid = a.eid"
        else:
            alias_arg = ""
            alias_join = ""
        return f"""
        WITH base AS (
          SELECT
            {_col_varchar(ppl_schema, 'person_id')} AS pid,
            {_col_varchar(ppl_schema, 'canonical_name')} AS cname,
            {_col_varchar(ppl_schema, 'normalized_name')} AS nname,
            {_col_varchar(ppl_schema, 'primary_role')} AS prole,
            {_col_varchar(ppl_schema, 'status')} AS stat
          FROM __src_people
        ),
        clean AS (
          SELECT
            b.*,
            _se_clean_text(b.cname) AS c_clean,
            _se_clean_text(b.nname) AS n_clean,
            _se_clean_text(b.prole) AS r_clean,
            _se_clean_text(b.stat) AS stat_clean
          FROM base b
        )
        SELECT
          'people'::VARCHAR AS source_id,
          c.pid AS member_key,
          c.cname AS title,
          CASE
            WHEN c.c_clean IS NOT NULL AND c.r_clean IS NOT NULL THEN c.c_clean || ' (' || c.r_clean || ')'
            WHEN c.c_clean IS NOT NULL THEN c.c_clean
            ELSE c.r_clean
          END AS summary,
          NULLIF(
            concat_ws(
              ' ',
              c.c_clean,
              CASE
                WHEN c.n_clean IS NOT NULL AND (c.c_clean IS NULL OR lower(c.n_clean) != lower(c.c_clean))
                THEN c.n_clean
                ELSE NULL::VARCHAR
              END,
              c.r_clean,
              c.stat_clean{alias_arg}
            ),
            ''
          ) AS body,
          ['person']::VARCHAR[] AS entity_kinds,
          _se_singleton_list(c.prole) AS org_kinds,
          []::VARCHAR[] AS states,
          COALESCE(e.identifier_schemes, []::VARCHAR[]) AS identifier_schemes,
          list_prepend(_se_trim(c.pid), COALESCE(e.extra_identifiers, []::VARCHAR[])) AS identifiers,
          c.pid AS entity_id,
          NULL::VARCHAR AS org_id,
          c.pid AS person_id,
          c.cname AS canonical_name,
          NULL::VARCHAR AS org_kind,
          NULL::VARCHAR AS state,
          c.prole AS primary_role,
          c.stat AS status,
          NULL::VARCHAR AS entity_kind,
          NULL::VARCHAR AS label_kind,
          NULL::VARCHAR AS label,
          NULL::BIGINT AS tenure,
          NULL::VARCHAR AS source_system,
          NULL::VARCHAR AS source_identifier,
          NULL::VARCHAR AS superseded_id,
          NULL::VARCHAR AS current_id,
          NULL::VARCHAR AS reason
        FROM clean c
        LEFT JOIN __entity_ident_enrichment e ON c.pid = e.holder
        {alias_join}
        ORDER BY member_key ASC NULLS LAST
        """

    raise ValueError(f"Unknown search_entities source_id: {source_id!r}")


def _query_str_col_stats(con: duckdb.DuckDBPyConnection, parts_sql: Sequence[str]) -> tuple[int, int, int]:
    """Compute (non_null_count, distinct_count, arrow_uniq_nbytes) over union of VARCHAR single-column queries."""
    if not parts_sql:
        return 0, 0, 0
    union_sql = " UNION ALL ".join(f"({p})" for p in parts_sql)
    row = con.execute(
        f"""
        WITH vals AS ({union_sql}),
        non_null AS (SELECT v FROM vals WHERE v IS NOT NULL),
        uniq AS (SELECT DISTINCT v FROM non_null)
        SELECT
          (SELECT COUNT(*) FROM non_null),
          (SELECT COUNT(*) FROM uniq),
          COALESCE((SELECT SUM(strlen(v)) FROM uniq), 0)
        """
    ).fetchone()
    non_null, n_distinct, utf8_bytes = int(row[0]), int(row[1]), int(row[2])
    return non_null, n_distinct, _arrow_string_array_nbytes(n_distinct, utf8_bytes)


def _select_dictionary_columns_sql(
    ctx: _PreparedSearchContext,
    sources: Sequence[str] = SEARCH_ENTITIES_SOURCES_ORDERED,
) -> list[str]:
    """Select Parquet leaf columns eligible for low-cardinality dictionary encoding via DuckDB SQL.

    Mirrors `publish_public._select_dictionary_columns()` without materializing the full table:
    excludes all high-cardinality ID/name/text/identifier columns and enforces
    `n_distinct <= min(4096, int(0.25 * non_null))` and `uniq_nbytes <= 48 KiB`.
    """
    active = [s for s in sources if ctx.rows_by_source.get(s, 0) > 0]
    total_rows = sum(ctx.rows_by_source[s] for s in active)
    if total_rows == 0:
        return []

    con = ctx.con
    selected: list[str] = []

    # 1. source_id
    sid_utf8 = sum(len(s.encode("utf-8")) for s in active)
    if _dict_eligible(total_rows, len(active), _arrow_string_array_nbytes(len(active), sid_utf8)):
        selected.append("source_id")

    # 2. entity_kinds.list.element
    ek_tokens = [_SOURCE_ENTITY_KIND_TOKEN[s] for s in active]
    ek_utf8 = sum(len(t.encode("utf-8")) for t in ek_tokens)
    if _dict_eligible(total_rows, len(ek_tokens), _arrow_string_array_nbytes(len(ek_tokens), ek_utf8)):
        selected.append("entity_kinds.list.element")

    # 3. org_kinds.list.element
    org_kinds_parts: list[str] = []
    if "organizations" in active and ctx.schemas["organizations"] is not None and "org_kind" in ctx.schemas["organizations"].names:
        org_kinds_parts.append(
            f"SELECT CAST(org_kind AS VARCHAR) AS v FROM __active_organizations "
            f"WHERE org_kind IS NOT NULL AND length(_se_trim(CAST(org_kind AS VARCHAR))) > 0 "
            f"AND length(CAST(org_kind AS VARCHAR)) <= {SEARCH_MAX_KEY_CHARS}"
        )
    if "people" in active and ctx.schemas["people"] is not None and "primary_role" in ctx.schemas["people"].names:
        org_kinds_parts.append(
            f"SELECT CAST(primary_role AS VARCHAR) AS v FROM __src_people "
            f"WHERE primary_role IS NOT NULL AND length(_se_trim(CAST(primary_role AS VARCHAR))) > 0 "
            f"AND length(CAST(primary_role AS VARCHAR)) <= {SEARCH_MAX_KEY_CHARS}"
        )
    if "entity_labels" in active:
        org_kinds_parts.append(
            f"SELECT lkind AS v FROM __labels_deduped "
            f"WHERE lkind IS NOT NULL AND length(_se_trim(lkind)) > 0 AND length(lkind) <= {SEARCH_MAX_KEY_CHARS}"
        )
    if _dict_eligible(*_query_str_col_stats(con, org_kinds_parts)):
        selected.append("org_kinds.list.element")

    # 4. states.list.element
    states_parts: list[str] = []
    if "organizations" in active and ctx.schemas["organizations"] is not None and "state" in ctx.schemas["organizations"].names:
        states_parts.append(
            f"SELECT CAST(state AS VARCHAR) AS v FROM __active_organizations "
            f"WHERE state IS NOT NULL AND length(_se_trim(CAST(state AS VARCHAR))) > 0 "
            f"AND length(CAST(state AS VARCHAR)) <= {SEARCH_MAX_KEY_CHARS}"
        )
    if _dict_eligible(*_query_str_col_stats(con, states_parts)):
        selected.append("states.list.element")

    # 5. identifier_schemes.list.element
    scheme_parts: list[str] = []
    if "entity_identifiers" in active:
        scheme_parts.append(
            f"SELECT _se_clean_tok(ss) AS v FROM __ident_valid "
            f"WHERE length(member_key) BETWEEN 1 AND {SEARCH_MAX_KEY_CHARS}"
        )
    if ("organizations" in active or "people" in active) and ctx.valid_ident_count > 0:
        _ensure_ident_enrichment(ctx)
        if "organizations" in active:
            scheme_parts.append(
                "SELECT unnest(identifier_schemes) AS v FROM __entity_ident_enrichment e "
                "SEMI JOIN __active_organizations o ON CAST(o.org_id AS VARCHAR) = e.holder"
            )
        if "people" in active:
            scheme_parts.append(
                "SELECT unnest(identifier_schemes) AS v FROM __entity_ident_enrichment e "
                "SEMI JOIN __pub_people p ON p.person_id = e.holder"
            )
    if scheme_parts:
        if _dict_eligible(*_query_str_col_stats(con, scheme_parts)):
            selected.append("identifier_schemes.list.element")

    # 6. Scalar low-cardinality columns
    if "organizations" in active and ctx.schemas["organizations"] is not None:
        if "org_kind" in ctx.schemas["organizations"].names:
            if _dict_eligible(
                *_query_str_col_stats(con, ["SELECT CAST(org_kind AS VARCHAR) AS v FROM __active_organizations"])
            ):
                selected.append("org_kind")
        if "state" in ctx.schemas["organizations"].names:
            if _dict_eligible(
                *_query_str_col_stats(con, ["SELECT CAST(state AS VARCHAR) AS v FROM __active_organizations"])
            ):
                selected.append("state")

    if "people" in active and ctx.schemas["people"] is not None and "primary_role" in ctx.schemas["people"].names:
        if _dict_eligible(
            *_query_str_col_stats(con, ["SELECT CAST(primary_role AS VARCHAR) AS v FROM __src_people"])
        ):
            selected.append("primary_role")

    status_parts: list[str] = []
    if "organizations" in active and ctx.schemas["organizations"] is not None and "status" in ctx.schemas["organizations"].names:
        status_parts.append("SELECT CAST(status AS VARCHAR) AS v FROM __active_organizations")
    if "people" in active and ctx.schemas["people"] is not None and "status" in ctx.schemas["people"].names:
        status_parts.append("SELECT CAST(status AS VARCHAR) AS v FROM __src_people")
    if _dict_eligible(*_query_str_col_stats(con, status_parts)):
        selected.append("status")

    ek_scalar_parts: list[str] = []
    if "entity_identifiers" in active:
        ek_scalar_parts.append(
            f"SELECT ek AS v FROM __ident_valid WHERE length(member_key) BETWEEN 1 AND {SEARCH_MAX_KEY_CHARS}"
        )
    if "entity_labels" in active:
        ek_scalar_parts.append("SELECT ekind AS v FROM __labels_deduped")
    if "entity_redirects" in active and ctx.schemas["entity_redirects"] is not None and "entity_kind" in ctx.schemas["entity_redirects"].names:
        ek_scalar_parts.append("SELECT CAST(entity_kind AS VARCHAR) AS v FROM __src_entity_redirects")
    if _dict_eligible(*_query_str_col_stats(con, ek_scalar_parts)):
        selected.append("entity_kind")

    if "entity_labels" in active:
        if _dict_eligible(*_query_str_col_stats(con, ["SELECT lkind AS v FROM __labels_deduped"])):
            selected.append("label_kind")
        t_row = con.execute(
            """
            SELECT
              COUNT(tenure_int),
              COUNT(DISTINCT tenure_int)
            FROM __labels_deduped
            """
        ).fetchone()
        t_nn, t_dist = int(t_row[0]), int(t_row[1])
        if _dict_eligible(t_nn, t_dist, _arrow_int64_array_nbytes(t_dist)):
            selected.append("tenure")

    if "entity_identifiers" in active:
        if _dict_eligible(
            *_query_str_col_stats(
                con,
                [f"SELECT ss AS v FROM __ident_valid WHERE length(member_key) BETWEEN 1 AND {SEARCH_MAX_KEY_CHARS}"],
            )
        ):
            selected.append("source_system")

    if "entity_redirects" in active and ctx.schemas["entity_redirects"] is not None and "reason" in ctx.schemas["entity_redirects"].names:
        if _dict_eligible(
            *_query_str_col_stats(con, ["SELECT CAST(reason AS VARCHAR) AS v FROM __src_entity_redirects"])
        ):
            selected.append("reason")

    # Belt-and-suspenders guard: never emit any excluded high-cardinality column.
    return [c for c in selected if c not in SEARCH_NO_DICTIONARY_COLUMNS]


class _StreamingBoundedParquetWriter:
    """Streaming PyArrow Parquet writer enforcing bounded row groups, page indexes, and hash-on-write."""

    def __init__(
        self,
        staged_path: Path,
        *,
        dict_cols: Sequence[str],
        max_row_group_rows: int = SEARCH_PARQUET_ROW_GROUP_SIZE,
        max_row_group_bytes: int = SEARCH_PARQUET_ROW_GROUP_MAX_BYTES,
        write_batch_size: int = SEARCH_PARQUET_WRITE_BATCH_SIZE,
        compression: str = SEARCH_PARQUET_COMPRESSION,
        compression_level: int = SEARCH_PARQUET_COMPRESSION_LEVEL,
    ) -> None:
        if max_row_group_rows < 1:
            raise ValueError("max_row_group_rows must be >= 1")
        if max_row_group_bytes < 1:
            raise ValueError("max_row_group_bytes must be >= 1")
        if write_batch_size < 1:
            raise ValueError("write_batch_size must be >= 1")

        self.staged_path = staged_path
        self.max_row_group_rows = max_row_group_rows
        self.max_row_group_bytes = max_row_group_bytes
        self.target_arrow_bytes = (
            max(1, int(max_row_group_bytes * 0.92)) if max_row_group_bytes >= 1024 else max_row_group_bytes
        )
        self.staged_path.parent.mkdir(parents=True, exist_ok=True)
        self._raw_fh = self.staged_path.open("wb")
        self._sink = _HashingFileSink(self._raw_fh)
        self._writer = pq.ParquetWriter(
            self._sink,
            SEARCH_ENTITIES_SCHEMA,
            compression=compression,
            compression_level=compression_level,
            use_dictionary=list(dict_cols),
            dictionary_pagesize_limit=PARQUET_DICTIONARY_PAGE_SIZE_LIMIT,
            write_statistics=SEARCH_PARQUET_WRITE_STATISTICS,
            write_page_index=SEARCH_PARQUET_WRITE_PAGE_INDEX,
            write_batch_size=write_batch_size,
        )
        self._pending_batches: list[pa.RecordBatch] = []
        self._pending_rows = 0
        self._pending_bytes = 0
        self.rows_written = 0
        self.row_groups_written = 0
        self.last_rg_compressed_bytes = 0
        self._closed = False

    @property
    def bytes_written(self) -> int:
        return self._sink.bytes_written

    @property
    def hexdigest(self) -> str:
        return self._sink.hexdigest

    @property
    def has_pending(self) -> bool:
        return self._pending_rows > 0

    def _flush_pending(self) -> None:
        if not self._pending_batches:
            return
        rg_table = pa.Table.from_batches(self._pending_batches, schema=SEARCH_ENTITIES_SCHEMA)
        before = self._sink.bytes_written
        self._writer.write_table(rg_table, row_group_size=rg_table.num_rows)
        self.last_rg_compressed_bytes = self._sink.bytes_written - before
        self.rows_written += rg_table.num_rows
        self.row_groups_written += 1
        self._pending_batches.clear()
        self._pending_rows = 0
        self._pending_bytes = 0

    def append_batch(self, batch: pa.RecordBatch) -> None:
        n = batch.num_rows
        if n == 0:
            return
        offset = 0
        while offset < n:
            if self._pending_rows >= self.max_row_group_rows or self._pending_bytes >= self.target_arrow_bytes:
                self._flush_pending()

            rem_rows = self.max_row_group_rows - self._pending_rows
            rem_bytes = self.target_arrow_bytes - self._pending_bytes
            take = min(rem_rows, n - offset)
            sub = batch.slice(offset, take)
            sub_bytes = sub.nbytes

            if self._pending_rows == 0:
                while take > 1 and sub_bytes > self.target_arrow_bytes:
                    est = max(1, int(take * (self.target_arrow_bytes / sub_bytes) * 0.9))
                    take = min(take // 2, est) if est >= take else est
                    sub = batch.slice(offset, take)
                    sub_bytes = sub.nbytes
                self._pending_batches.append(sub)
                self._pending_rows += take
                self._pending_bytes += sub_bytes
                offset += take
                if self._pending_rows >= self.max_row_group_rows or self._pending_bytes >= self.target_arrow_bytes:
                    self._flush_pending()
            else:
                if sub_bytes > rem_bytes:
                    while take > 1 and sub_bytes > rem_bytes:
                        est = max(1, int(take * (rem_bytes / sub_bytes) * 0.9))
                        take = min(take // 2, est) if est >= take else est
                        sub = batch.slice(offset, take)
                        sub_bytes = sub.nbytes
                    if sub_bytes > rem_bytes:
                        # Even 1 additional row would push past target_arrow_bytes; flush current RG first.
                        self._flush_pending()
                        continue
                self._pending_batches.append(sub)
                self._pending_rows += take
                self._pending_bytes += sub_bytes
                offset += take

    def flush(self) -> None:
        self._flush_pending()

    def close(self) -> tuple[str, int]:
        if self._closed:
            return self._sink.hexdigest, self._sink.bytes_written
        try:
            if self._pending_batches:
                self._flush_pending()
            elif self.rows_written == 0:
                self._writer.write_table(_empty_search_entities_table())
            self._writer.close()
            self._raw_fh.flush()
            self._raw_fh.close()
            self._closed = True
            return self._sink.hexdigest, self._sink.bytes_written
        except BaseException:
            self.abort()
            raise

    def abort(self) -> None:
        if not self._closed:
            try:
                self._writer.close()
            except Exception:
                pass
            try:
                self._raw_fh.close()
            except Exception:
                pass
            self._closed = True
        try:
            self.staged_path.unlink(missing_ok=True)
        except OSError:
            pass


def _iter_source_batches(
    ctx: _PreparedSearchContext,
    source_id: str,
    *,
    stream_batch_rows: int = DEFAULT_DUCKDB_STREAM_BATCH_ROWS,
) -> Iterator[pa.RecordBatch]:
    """Stream validated, schema-normalized Arrow RecordBatches for one `source_id`."""
    row_cnt = ctx.rows_by_source.get(source_id, 0)
    if row_cnt == 0:
        return
    if source_id in ("organizations", "people"):
        _ensure_ident_enrichment(ctx)
        if ctx.ring1_only:
            _ensure_alias_enrichment(ctx)

    # For large organizations exports (>1M rows), stream in contiguous ascending org_id quantile ranges
    # so LEFT JOIN + ORDER BY stays well inside the default 512MB DuckDB memory budget without heavy spill.
    ranges: list[tuple[str | None, str | None]] = [(None, None)]
    if source_id == "organizations" and row_cnt > 1_000_000:
        n_chunks = max(2, min(16, (row_cnt + 750_000 - 1) // 750_000))
        probs = ", ".join(f"{i / n_chunks:.6f}" for i in range(1, n_chunks))
        org_id_expr = _col_varchar(ctx.schemas["organizations"], "org_id")
        raw_cuts = ctx.con.execute(
            f"SELECT quantile_disc({org_id_expr}, [{probs}]) FROM __active_organizations"
        ).fetchone()[0]
        cuts = sorted({str(c) for c in (raw_cuts or []) if c is not None})
        if cuts:
            ranges = [(None, cuts[0])]
            for idx in range(len(cuts) - 1):
                ranges.append((cuts[idx], cuts[idx + 1]))
            ranges.append((cuts[-1], None))

    prev_mk: str | None = None
    for key_lo, key_hi in ranges:
        sql = _source_query_sql(ctx, source_id, key_lo=key_lo, key_hi=key_hi)
        rel = ctx.con.sql(sql)
        reader = rel.to_arrow_reader(batch_size=stream_batch_rows)
        try:
            for raw_batch in reader:
                if raw_batch.num_rows == 0:
                    continue
                batch = _normalize_batch(raw_batch)
                prev_mk = _validate_stream_batch(batch, source_id, prev_mk)
                yield batch
        finally:
            del reader, rel
            pa.default_memory_pool().release_unused()


def _validate_duckdb_config(
    *,
    memory_limit: str | None,
    threads: int | None,
) -> tuple[str, int]:
    if memory_limit is not None:
        if not isinstance(memory_limit, str) or not memory_limit.strip():
            raise ValueError(f"memory_limit must be a non-empty string or None, got {memory_limit!r}")
        eff_mem = memory_limit.strip()
    else:
        eff_mem = DEFAULT_DUCKDB_MEMORY_LIMIT
    if threads is not None:
        if not isinstance(threads, int) or isinstance(threads, bool) or threads < 1:
            raise ValueError(f"threads must be a positive integer or None, got {threads!r}")
        eff_threads = threads
    else:
        eff_threads = min(2, max(1, os.cpu_count() or 1))
    return eff_mem, eff_threads


def _configure_duckdb_connection(
    temp_dir: Path,
    *,
    memory_limit: str | None,
    threads: int | None,
) -> duckdb.DuckDBPyConnection:
    eff_mem, eff_threads = _validate_duckdb_config(memory_limit=memory_limit, threads=threads)
    db_path = temp_dir / "work.duckdb"
    con = duckdb.connect(str(db_path))
    try:
        con.execute(f"SET temp_directory = {_sql_quote(temp_dir.as_posix())}")
        con.execute("SET preserve_insertion_order = false")
        con.execute("SET enable_progress_bar = false")
        con.execute(f"SET memory_limit = {_sql_quote(eff_mem)}")
        con.execute(f"SET threads = {eff_threads}")
    except BaseException:
        con.close()
        raise
    return con


def _inspect_parquet_footer(path: Path) -> tuple[int, int, int, int]:
    """Return (num_rows, num_row_groups, max_rg_rows, max_rg_uncompressed_bytes) from Parquet footer."""
    meta = pq.ParquetFile(path).metadata
    num_rgs = meta.num_row_groups
    max_rg_rows = max((meta.row_group(i).num_rows for i in range(num_rgs)), default=0)
    max_rg_uncompressed = max((meta.row_group(i).total_byte_size for i in range(num_rgs)), default=0)
    return meta.num_rows, num_rgs, max_rg_rows, max_rg_uncompressed


def write_search_entities_duckdb(
    organizations: TableInput,
    entity_labels: TableInput,
    people: TableInput,
    search_dir: Path | str,
    *,
    entity_identifiers: TableInput | None = None,
    entity_redirects: TableInput | None = None,
    projected_relationships: TableInput | None = None,
    sources: Sequence[str] | None = None,
    ring1_only: bool = False,
    ring1_entity_centric: bool = False,
    max_row_group_rows: int = SEARCH_PARQUET_ROW_GROUP_SIZE,
    max_row_group_bytes: int = SEARCH_PARQUET_ROW_GROUP_MAX_BYTES,
    write_batch_size: int = SEARCH_PARQUET_WRITE_BATCH_SIZE,
    stream_batch_rows: int = DEFAULT_DUCKDB_STREAM_BATCH_ROWS,
    memory_limit: str | None = None,
    threads: int | None = None,
    temp_directory: Path | str | None = None,
) -> dict[str, Any]:
    """Stream-build unified `search_entities/part-<sha12>.parquet` via DuckDB + PyArrow.

    Accepts either Parquet file paths or in-memory `pyarrow.Table` objects, enforces every
    fail-closed privacy/key/text invariant from `publish_public.build_search_entities_table()`,
    streams one `source_id` at a time in deterministic `(source_id, member_key)` order into a
    single bounded-RG ZSTD-3 Parquet file with selective dictionaries and page indexes, and
    returns the metadata dictionary expected by `publish_public.export_public_release()`.

    When `ring1_only=True` or `ring1_entity_centric=True`, restricts `organizations` to Ring-1
    entities (all `org:*`, projected graph endpoints, and orgs with any non-`state_charter`
    identifier), keeps all `people`, folds non-`matching_alias` aliases into `body`, and
    defaults `sources` to `SEARCH_ENTITIES_RING1_SOURCES = ("organizations", "people")`.
    """
    active_sources, effective_ring1 = _resolve_active_sources(
        sources, ring1_only=ring1_only, ring1_entity_centric=ring1_entity_centric
    )
    _validate_duckdb_config(memory_limit=memory_limit, threads=threads)
    out_dir = Path(search_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    staged = out_dir / ".part.parquet.tmp"

    tmp_ctx = (
        tempfile.TemporaryDirectory(prefix="spicyentities-search-duckdb-", dir=str(temp_directory))
        if temp_directory is not None
        else tempfile.TemporaryDirectory(prefix="spicyentities-search-duckdb-")
    )
    with tmp_ctx as spill_dir:
        spill_path = Path(spill_dir)
        con = _configure_duckdb_connection(spill_path, memory_limit=memory_limit, threads=threads)
        writer: _StreamingBoundedParquetWriter | None = None
        try:
            ctx = _prepare_search_context(
                con,
                spill_path,
                organizations,
                entity_labels,
                people,
                entity_identifiers,
                entity_redirects,
                active_sources=active_sources,
                ring1_only=effective_ring1,
                projected_relationships=projected_relationships,
            )
            dict_cols = _select_dictionary_columns_sql(ctx, sources=active_sources)
            writer = _StreamingBoundedParquetWriter(
                staged,
                dict_cols=dict_cols,
                max_row_group_rows=max_row_group_rows,
                max_row_group_bytes=max_row_group_bytes,
                write_batch_size=write_batch_size,
            )

            for source_id in active_sources:
                for batch in _iter_source_batches(ctx, source_id, stream_batch_rows=stream_batch_rows):
                    writer.append_batch(batch)

            _drop_ident_enrichment(ctx)
            digest, file_bytes = writer.close()
            writer = None

            filename = f"part-{digest[:12]}.parquet"
            dest = out_dir / filename
            os.replace(staged, dest)
            for stale in out_dir.glob("part-*.parquet"):
                if stale.name != filename:
                    stale.unlink(missing_ok=True)

            num_rows, num_rgs, max_rg_rows, max_rg_uncompressed = _inspect_parquet_footer(dest)
            stats = ctx.stats_dict()
            return {
                "path": dest,
                "filename": filename,
                "sha256": digest,
                "bytes": file_bytes,
                "rows": num_rows,
                "rowGroups": num_rgs,
                "maxRowGroupRows": max_rg_rows,
                "maxRowGroupUncompressedBytes": max_rg_uncompressed,
                "sortKey": list(SEARCH_ENTITIES_SORT_KEYS),
                "sources": list(active_sources),
                "keyEncoding": {s: SEARCH_ENTITIES_KEY_ENCODING[s] for s in active_sources},
                "ring1Only": effective_ring1,
                "rowsBySource": dict(stats["rowsBySource"]),
                "buildStats": {
                    "droppedOverlongKeys": stats["droppedOverlongKeys"],
                    "droppedInvalidRows": stats["droppedInvalidRows"],
                    "dedupedRows": stats["dedupedRows"],
                },
                "stats": stats,
            }
        except BaseException:
            if writer is not None:
                writer.abort()
            else:
                staged.unlink(missing_ok=True)
            raise
        finally:
            con.close()


@dataclass(slots=True)
class _StagedShard:
    staged_path: Path
    source_id: str
    sha256: str
    bytes: int
    rows: int
    row_groups: int
    max_rg_rows: int
    max_rg_uncompressed: int
    min_member_key: str
    max_member_key: str


def _split_oversized_shard(
    shard: _StagedShard,
    *,
    stage_dir: Path,
    dict_cols: Sequence[str],
    max_shard_bytes: int,
    max_row_group_rows: int,
    max_row_group_bytes: int,
    write_batch_size: int,
    split_seq: list[int],
) -> list[_StagedShard]:
    """Recursively split a finalized staged shard that exceeded `max_shard_bytes` into smaller shards."""
    if shard.bytes <= max_shard_bytes or shard.rows <= 1:
        return [shard]

    half_rows = max(1, shard.rows // 2)
    eff_rg_rows = min(max_row_group_rows, half_rows)
    eff_rg_bytes = min(max_row_group_bytes, max(1024, int(max_shard_bytes * 0.70)))

    pf = pq.ParquetFile(shard.staged_path)
    out_parts: list[_StagedShard] = []
    targets = [half_rows, shard.rows - half_rows]
    target_idx = 0
    written_in_half = 0

    def _open_half() -> _StreamingBoundedParquetWriter:
        split_seq[0] += 1
        p = stage_dir / f".shard-{shard.source_id}-split-{split_seq[0]:06d}.parquet.tmp"
        return _StreamingBoundedParquetWriter(
            p,
            dict_cols=dict_cols,
            max_row_group_rows=eff_rg_rows,
            max_row_group_bytes=eff_rg_bytes,
            write_batch_size=write_batch_size,
        )

    writer: _StreamingBoundedParquetWriter | None = _open_half()
    min_mk: str | None = None
    max_mk: str | None = None
    try:
        for batch in pf.iter_batches(batch_size=min(DEFAULT_DUCKDB_STREAM_BATCH_ROWS, eff_rg_rows)):
            norm = _normalize_batch(batch)
            offset = 0
            while offset < norm.num_rows:
                rem = targets[target_idx] - written_in_half
                if rem <= 0 and target_idx == 0:
                    assert writer is not None
                    dig, b_cnt = writer.close()
                    r_cnt, rg_cnt, m_rows, m_uncomp = _inspect_parquet_footer(writer.staged_path)
                    assert min_mk is not None and max_mk is not None
                    out_parts.append(
                        _StagedShard(
                            staged_path=writer.staged_path,
                            source_id=shard.source_id,
                            sha256=dig,
                            bytes=b_cnt,
                            rows=r_cnt,
                            row_groups=rg_cnt,
                            max_rg_rows=m_rows,
                            max_rg_uncompressed=m_uncomp,
                            min_member_key=min_mk,
                            max_member_key=max_mk,
                        )
                    )
                    target_idx = 1
                    written_in_half = 0
                    min_mk = None
                    max_mk = None
                    writer = _open_half()
                    rem = targets[target_idx]

                take = min(rem, norm.num_rows - offset)
                sub = norm.slice(offset, take)
                mk_col = sub.column(1)
                if min_mk is None:
                    min_mk = mk_col[0].as_py()
                max_mk = mk_col[take - 1].as_py()
                assert writer is not None
                writer.append_batch(sub)
                written_in_half += take
                offset += take

        assert writer is not None
        dig, b_cnt = writer.close()
        r_cnt, rg_cnt, m_rows, m_uncomp = _inspect_parquet_footer(writer.staged_path)
        assert min_mk is not None and max_mk is not None
        out_parts.append(
            _StagedShard(
                staged_path=writer.staged_path,
                source_id=shard.source_id,
                sha256=dig,
                bytes=b_cnt,
                rows=r_cnt,
                row_groups=rg_cnt,
                max_rg_rows=m_rows,
                max_rg_uncompressed=m_uncomp,
                min_member_key=min_mk,
                max_member_key=max_mk,
            )
        )
        writer = None
    except BaseException:
        if writer is not None:
            writer.abort()
        for part in out_parts:
            part.staged_path.unlink(missing_ok=True)
        raise
    finally:
        shard.staged_path.unlink(missing_ok=True)

    result: list[_StagedShard] = []
    try:
        for part in out_parts:
            result.extend(
                _split_oversized_shard(
                    part,
                    stage_dir=stage_dir,
                    dict_cols=dict_cols,
                    max_shard_bytes=max_shard_bytes,
                    max_row_group_rows=max_row_group_rows,
                    max_row_group_bytes=max_row_group_bytes,
                    write_batch_size=write_batch_size,
                    split_seq=split_seq,
                )
            )
    except BaseException:
        for part in out_parts:
            part.staged_path.unlink(missing_ok=True)
        for part in result:
            part.staged_path.unlink(missing_ok=True)
        raise
    return result


def write_search_entities_sharded(
    organizations: TableInput,
    entity_labels: TableInput,
    people: TableInput,
    search_dir: Path | str,
    *,
    entity_identifiers: TableInput | None = None,
    entity_redirects: TableInput | None = None,
    projected_relationships: TableInput | None = None,
    sources: Sequence[str] | None = None,
    ring1_only: bool = False,
    ring1_entity_centric: bool = False,
    max_shard_bytes: int = SEARCH_SHARD_MAX_BYTES,
    max_row_group_rows: int = SEARCH_PARQUET_ROW_GROUP_SIZE,
    max_row_group_bytes: int = SEARCH_PARQUET_ROW_GROUP_MAX_BYTES,
    write_batch_size: int = SEARCH_PARQUET_WRITE_BATCH_SIZE,
    stream_batch_rows: int = DEFAULT_DUCKDB_STREAM_BATCH_ROWS,
    memory_limit: str | None = None,
    threads: int | None = None,
    temp_directory: Path | str | None = None,
) -> dict[str, Any]:
    """Stream-build composite `(source_id, shard_bucket)` Parquet shards (`<= max_shard_bytes` each).

    Emits Hive-nested shards at
    `source_id=<source_id>/shard_bucket=<shard_bucket>/part-<sha12>.parquet` with 2-digit
    zero-padded `shard_bucket` (`"00"`, `"01"`, ..., widening naturally past 99), unique DDK
    and DocSpec `partition_values` (`partition_keys=("source_id", "shard_bucket")`),
    `"partId": "source_id=<source_id>/shard_bucket=<shard_bucket>"`, contiguous non-overlapping
    ascending `member_key` ranges, selective dictionaries, `write_page_index=True`,
    `write_batch_size=128`, ZSTD-3, and lossless union parity with
    `write_search_entities_duckdb()`.
    """
    active_sources, effective_ring1 = _resolve_active_sources(
        sources, ring1_only=ring1_only, ring1_entity_centric=ring1_entity_centric
    )
    _validate_duckdb_config(memory_limit=memory_limit, threads=threads)
    if max_shard_bytes < 1:
        raise ValueError("max_shard_bytes must be >= 1")
    if max_row_group_rows < 1:
        raise ValueError("max_row_group_rows must be >= 1")
    if max_row_group_bytes < 1:
        raise ValueError("max_row_group_bytes must be >= 1")

    out_dir = Path(search_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    # Bound per-RG uncompressed size so even 1:1 incompressible data fits inside max_shard_bytes.
    eff_rg_bytes = (
        min(max_row_group_bytes, max(4_096, int(max_shard_bytes * 0.75)))
        if max_shard_bytes < max_row_group_bytes
        else max_row_group_bytes
    )

    tmp_ctx = (
        tempfile.TemporaryDirectory(prefix="spicyentities-search-sharded-", dir=str(temp_directory))
        if temp_directory is not None
        else tempfile.TemporaryDirectory(prefix="spicyentities-search-sharded-")
    )
    staged_shards: list[_StagedShard] = []
    with tmp_ctx as spill_dir:
        spill_path = Path(spill_dir)
        con = _configure_duckdb_connection(spill_path, memory_limit=memory_limit, threads=threads)
        active_writer: _StreamingBoundedParquetWriter | None = None
        try:
            ctx = _prepare_search_context(
                con,
                spill_path,
                organizations,
                entity_labels,
                people,
                entity_identifiers,
                entity_redirects,
                active_sources=active_sources,
                ring1_only=effective_ring1,
                projected_relationships=projected_relationships,
            )

            split_seq = [0]
            raw_shard_seq = 0
            for source_id in active_sources:
                if ctx.rows_by_source.get(source_id, 0) == 0:
                    continue

                source_dict_cols = _select_dictionary_columns_sql(ctx, sources=(source_id,))
                source_staged: list[_StagedShard] = []

                def _open_shard() -> _StreamingBoundedParquetWriter:
                    nonlocal raw_shard_seq
                    raw_shard_seq += 1
                    p = out_dir / f".shard-{source_id}-{raw_shard_seq:06d}.parquet.tmp"
                    return _StreamingBoundedParquetWriter(
                        p,
                        dict_cols=source_dict_cols,
                        max_row_group_rows=max_row_group_rows,
                        max_row_group_bytes=eff_rg_bytes,
                        write_batch_size=write_batch_size,
                    )

                active_writer = _open_shard()
                shard_min_mk: str | None = None
                shard_max_mk: str | None = None
                max_rg_compressed = 0

                def _finalize_current_shard() -> None:
                    nonlocal active_writer, shard_min_mk, shard_max_mk, max_rg_compressed
                    assert active_writer is not None
                    dig, b_cnt = active_writer.close()
                    r_cnt, rg_cnt, m_rows, m_uncomp = _inspect_parquet_footer(active_writer.staged_path)
                    assert shard_min_mk is not None and shard_max_mk is not None
                    raw_shard = _StagedShard(
                        staged_path=active_writer.staged_path,
                        source_id=source_id,
                        sha256=dig,
                        bytes=b_cnt,
                        rows=r_cnt,
                        row_groups=rg_cnt,
                        max_rg_rows=m_rows,
                        max_rg_uncompressed=m_uncomp,
                        min_member_key=shard_min_mk,
                        max_member_key=shard_max_mk,
                    )
                    active_writer = None
                    shard_min_mk = None
                    shard_max_mk = None
                    max_rg_compressed = 0
                    source_staged.extend(
                        _split_oversized_shard(
                            raw_shard,
                            stage_dir=out_dir,
                            dict_cols=source_dict_cols,
                            max_shard_bytes=max_shard_bytes,
                            max_row_group_rows=max_row_group_rows,
                            max_row_group_bytes=eff_rg_bytes,
                            write_batch_size=write_batch_size,
                            split_seq=split_seq,
                        )
                    )

                for batch in _iter_source_batches(ctx, source_id, stream_batch_rows=stream_batch_rows):
                    assert active_writer is not None
                    # Rotate shard proactively before adding another batch once flushed compressed bytes
                    # plus an estimated next RG and footer headroom would exceed max_shard_bytes.
                    if active_writer.row_groups_written > 0:
                        max_rg_compressed = max(max_rg_compressed, active_writer.last_rg_compressed_bytes)
                        avg_rg_compressed = active_writer.bytes_written // active_writer.row_groups_written
                        est_next_rg = max(max_rg_compressed, avg_rg_compressed)
                        footer_headroom = min(
                            max(1, max_shard_bytes // 4),
                            max(
                                8 * 1024,
                                int(active_writer.bytes_written * 0.04)
                                + active_writer.row_groups_written * 8 * 1024,
                            ),
                        )
                        if active_writer.bytes_written + est_next_rg + footer_headroom > max_shard_bytes:
                            _finalize_current_shard()
                            active_writer = _open_shard()

                    mk_col = batch.column(1)
                    if shard_min_mk is None:
                        shard_min_mk = mk_col[0].as_py()
                    shard_max_mk = mk_col[batch.num_rows - 1].as_py()
                    active_writer.append_batch(batch)
                    if active_writer.row_groups_written > 0:
                        max_rg_compressed = max(max_rg_compressed, active_writer.last_rg_compressed_bytes)

                assert active_writer is not None
                if active_writer.rows_written > 0 or active_writer.has_pending:
                    _finalize_current_shard()
                else:
                    active_writer.abort()
                    active_writer = None

                staged_shards.extend(source_staged)

            _drop_ident_enrichment(ctx)

            # Assign sequential 2-digit zero-padded shard_bucket per source_id (widening past 99),
            # commit all new Hive-nested shards via os.replace() first, then clean up stale outputs.
            bucket_by_source: dict[str, int] = {}
            planned_commits: list[tuple[_StagedShard, str, str, str, Path]] = []
            new_paths: set[Path] = set()
            seen_partitions: set[tuple[str, str]] = set()
            for shard in staged_shards:
                b_idx = bucket_by_source.get(shard.source_id, 0)
                bucket_by_source[shard.source_id] = b_idx + 1
                shard_bucket = f"{b_idx:02d}"
                pkey = (shard.source_id, shard_bucket)
                if pkey in seen_partitions:
                    raise RuntimeError(f"Duplicate shard partition tuple generated: {pkey!r}")
                seen_partitions.add(pkey)
                part_id = f"source_id={shard.source_id}/shard_bucket={shard_bucket}"
                filename = f"part-{shard.sha256[:12]}.parquet"
                dest = out_dir / f"source_id={shard.source_id}" / f"shard_bucket={shard_bucket}" / filename
                planned_commits.append((shard, shard_bucket, part_id, filename, dest))
                new_paths.add(dest.resolve())

            shard_entries: list[dict[str, Any]] = []
            for shard, shard_bucket, part_id, filename, dest in planned_commits:
                dest.parent.mkdir(parents=True, exist_ok=True)
                os.replace(shard.staged_path, dest)
                shard_entries.append(
                    {
                        "path": dest,
                        "filename": filename,
                        "partId": part_id,
                        "sourceId": shard.source_id,
                        "shardBucket": shard_bucket,
                        "partitionValues": {
                            "source_id": shard.source_id,
                            "shard_bucket": shard_bucket,
                        },
                        "sha256": shard.sha256,
                        "bytes": shard.bytes,
                        "rows": shard.rows,
                        "rowGroups": shard.row_groups,
                        "maxRowGroupRows": shard.max_rg_rows,
                        "maxRowGroupUncompressedBytes": shard.max_rg_uncompressed,
                        "minMemberKey": shard.min_member_key,
                        "maxMemberKey": shard.max_member_key,
                        "sortKey": list(SEARCH_ENTITIES_SORT_KEYS),
                    }
                )
            staged_shards.clear()

            # Unlink stale Parquet files and prune now-empty shard dirs ONLY after new commits land.
            for stale in out_dir.rglob("part-*.parquet"):
                if stale.resolve() not in new_paths:
                    stale.unlink(missing_ok=True)
            for source_dir in sorted(out_dir.glob("source_id=*")):
                if not source_dir.is_dir():
                    continue
                for bucket_dir in sorted(source_dir.glob("shard_bucket=*")):
                    if bucket_dir.is_dir():
                        try:
                            bucket_dir.rmdir()
                        except OSError:
                            pass
                try:
                    source_dir.rmdir()
                except OSError:
                    pass

            stats = ctx.stats_dict()
            return {
                "searchDir": out_dir.resolve(),
                "partitionKeys": ["source_id", "shard_bucket"],
                "sortKey": list(SEARCH_ENTITIES_SORT_KEYS),
                "sources": list(active_sources),
                "keyEncoding": {s: SEARCH_ENTITIES_KEY_ENCODING[s] for s in active_sources},
                "ring1Only": effective_ring1,
                "maxShardBytes": max_shard_bytes,
                "shardCount": len(shard_entries),
                "rows": sum(s["rows"] for s in shard_entries),
                "bytes": sum(s["bytes"] for s in shard_entries),
                "rowGroups": sum(s["rowGroups"] for s in shard_entries),
                "maxShardActualBytes": max((s["bytes"] for s in shard_entries), default=0),
                "maxRowGroupRows": max((s["maxRowGroupRows"] for s in shard_entries), default=0),
                "maxRowGroupUncompressedBytes": max(
                    (s["maxRowGroupUncompressedBytes"] for s in shard_entries), default=0
                ),
                "compression": SEARCH_PARQUET_COMPRESSION,
                "compressionLevel": SEARCH_PARQUET_COMPRESSION_LEVEL,
                "writePageIndex": SEARCH_PARQUET_WRITE_PAGE_INDEX,
                "writeBatchSize": write_batch_size,
                "shards": shard_entries,
                "rowsBySource": dict(stats["rowsBySource"]),
                "buildStats": {
                    "droppedOverlongKeys": stats["droppedOverlongKeys"],
                    "droppedInvalidRows": stats["droppedInvalidRows"],
                    "dedupedRows": stats["dedupedRows"],
                },
                "stats": stats,
            }
        except BaseException:
            if active_writer is not None:
                active_writer.abort()
            for shard in staged_shards:
                shard.staged_path.unlink(missing_ok=True)
            for leftover in out_dir.glob(".shard-*.parquet.tmp"):
                leftover.unlink(missing_ok=True)
            raise
        finally:
            con.close()
