"""Zero-dependency shared I/O, DuckDB, Parquet, and normalizer helpers for connectors.

Design invariants:
- **Zero internal ``spicyentities`` imports**: imports Python stdlib, ``duckdb``,
  and ``pyarrow`` only, preventing circular imports with ``guards.py``,
  ``connector_engine.py``, and ``connector_spec.py``.
- **Bounded DuckDB sessions**: validates all inputs before touching disk, refuses
  remote URIs and symlinked database/spill paths, enforces deterministic UTC
  timezone, disabled insertion-order retention, memory/thread bounds, and
  explicit spill ``temp_directory`` creation whenever ``temp_dir`` is supplied.
- **Glob-metacharacter & URI safety**: registers literal Parquet paths safely
  even when paths contain ``*?[]`` characters, refuses all DuckDB remote URI
  schemes (RFC 3986 ``<scheme>://`` and ``md:``/``motherduck:``) fail-closed,
  validates SQL identifiers, rejects symlinked directory children when
  ``reject_symlinks=True``, and confines explicit glob expansion strictly under
  a validated root directory.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

DEFAULT_DUCKDB_MEMORY_LIMIT = "2GB"
DEFAULT_DUCKDB_THREADS = 3
DEFAULT_DUCKDB_TIMEZONE = "UTC"
DEFAULT_ARROW_CHUNK_SIZE = 100_000
DEFAULT_DATE_FORMATS: tuple[str, ...] = ("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d")
# Database/spreadsheet epoch sentinels that never represent real civic observation or validity dates.
SENTINEL_DATES: frozenset[date] = frozenset(
    {
        date(1753, 1, 1),   # SQL Server DATETIME minimum
        date(1899, 12, 30), # Excel / COM OLE Automation epoch
    }
)


def sanitize_sentinel_date(
    value: date | None,
    *,
    max_date: date | None = None,
) -> date | None:
    """Return ``None`` for known database/epoch sentinel dates or dates strictly after ``max_date``."""
    if value is None or value in SENTINEL_DATES:
        return None
    if max_date is not None and value > max_date:
        return None
    return value

_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_WS_RE = re.compile(r"\s+")
_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
# Blocks all RFC 3986 multi-char schemes (http/https/s3/s3a/s3n/r2/gs/gcs/hf/az/
# abfs/abfss/ftp/file/etc.) plus MotherDuck (`md:` / `motherduck:`), ignoring
# leading whitespace while never colliding with 1-char Windows drive letters.
_REMOTE_SCHEME_RE = re.compile(r"(?i)^\s*(?:[a-z][a-z0-9+.-]+://|(?:md|motherduck):)")
_GLOB_METACHARS = "*?[]"


def rewrite_row_groups(path: Path, change: Callable[[pa.Table], pa.Table]) -> None:
    """Replace a Parquet file with ``change`` applied to one row group at a time, or leave it whole on an error."""
    source = pq.ParquetFile(path)
    partial = path.with_name(path.name + ".partial")
    try:
        with pq.ParquetWriter(partial, source.schema_arrow, compression="zstd") as writer:
            for group in range(source.num_row_groups):
                writer.write_table(change(source.read_row_group(group)))
        partial.replace(path)
    finally:
        source.close()
        partial.unlink(missing_ok=True)


def _escape_sql_literal(value: str) -> str:
    return value.replace("'", "''")


def _validate_sql_identifier(name: str, *, label: str = "SQL identifier") -> str:
    if not isinstance(name, str) or not _SQL_IDENT_RE.fullmatch(name):
        raise ValueError(f"Invalid {label}: {name!r}")
    return name


def _require_bool(value: object, *, label: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{label} must be a bool, got {value!r}")
    return value


def _reject_remote_path(path: Path | str) -> str:
    if not isinstance(path, (Path, str)):
        raise ValueError(f"Path must be a Path or str, got {type(path).__name__}")
    raw = str(path)
    if _REMOTE_SCHEME_RE.match(raw):
        raise ValueError(f"Refusing remote URI path: {raw!r}")
    return raw


def _assert_no_dir_symlinks(root: Path) -> None:
    """Walk ``root`` and refuse any symlinked descendant or target escaping ``root``."""
    root_resolved = root.resolve()
    for child in sorted(root.rglob("*")):
        if child.is_symlink():
            raise ValueError(f"Refusing symlink inside Parquet directory: {child}")
        if not child.resolve().is_relative_to(root_resolved):
            raise ValueError(
                f"Refusing Parquet directory entry escaping root {root_resolved}: {child}"
            )


def _assert_no_intermediate_symlinks(root: Path, candidate: Path) -> None:
    """Verify no intermediate path component strictly between ``root`` and ``candidate`` is a symlink."""
    rel_parts = candidate.relative_to(root).parts
    cur = root
    for part in rel_parts[:-1]:
        cur = cur / part
        if cur.is_symlink():
            raise ValueError(f"Refusing symlink directory in Parquet path: {cur}")


def open_bounded_duckdb(
    temp_dir: Path | str | None = None,
    *,
    memory_limit: str | None = DEFAULT_DUCKDB_MEMORY_LIMIT,
    threads: int | None = DEFAULT_DUCKDB_THREADS,
    preserve_insertion_order: bool = False,
    timezone: str | None = DEFAULT_DUCKDB_TIMEZONE,
    db_path: Path | str | None = None,
) -> duckdb.DuckDBPyConnection:
    """Open a bounded, deterministic DuckDB connection with optional spill directory.

    Validates all arguments, remote URI prohibitions, and symlink refusals before
    performing any filesystem mutations or opening DuckDB.

    Args:
        temp_dir: Optional directory for DuckDB disk spill (``SET temp_directory``).
            Created automatically if missing; symlinks and existing files are refused.
        memory_limit: DuckDB ``memory_limit`` string (e.g. ``'2GB'``, ``'900MB'``),
            or ``None`` to leave DuckDB's default unchanged.
        threads: Positive integer worker-thread cap, or ``None`` to leave default.
        preserve_insertion_order: Strict ``bool`` controlling DuckDB insertion-order
            retention (defaults to ``False`` to avoid unnecessary memory buffering).
        timezone: Session timezone (defaults to ``'UTC'``), or ``None`` to skip.
        db_path: Optional on-disk DuckDB database path (recreated cleanly if present;
            symlinks and existing directories are refused); defaults to ``':memory:'``.
    """
    _require_bool(preserve_insertion_order, label="preserve_insertion_order")
    if threads is not None and (
        isinstance(threads, bool) or not isinstance(threads, int) or threads < 1
    ):
        raise ValueError(f"threads must be a positive integer or None, got {threads!r}")
    if memory_limit is not None:
        if not isinstance(memory_limit, str) or not memory_limit.strip():
            raise ValueError("memory_limit must be a non-empty string or None")
    if timezone is not None:
        if not isinstance(timezone, str) or not timezone.strip():
            raise ValueError("timezone must be a non-empty string or None")

    target: Path | None = None
    target_wal: Path | None = None
    if db_path is not None:
        raw_db = _reject_remote_path(db_path)
        if not raw_db.strip():
            raise ValueError("db_path must be a non-empty local path or None")
        target = Path(raw_db)
        target_wal = Path(f"{target}.wal")
        if target.is_symlink():
            raise ValueError(f"Refusing symlink db_path: {target}")
        if target_wal.is_symlink():
            raise ValueError(f"Refusing symlink db_path WAL: {target_wal}")
        if target.is_dir():
            raise ValueError(f"Refusing directory db_path: {target}")

    spill_dir: Path | None = None
    if temp_dir is not None:
        raw_temp = _reject_remote_path(temp_dir)
        if not raw_temp.strip():
            raise ValueError("temp_dir must be a non-empty local path or None")
        spill_dir = Path(raw_temp)
        if spill_dir.is_symlink():
            raise ValueError(f"Refusing symlink temp_dir: {spill_dir}")
        if spill_dir.exists() and not spill_dir.is_dir():
            raise ValueError(f"temp_dir exists and is not a directory: {spill_dir}")

    # All validation passed — safe to mutate filesystem and open DuckDB.
    if target is not None and target_wal is not None:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.unlink(missing_ok=True)
        target_wal.unlink(missing_ok=True)
        con = duckdb.connect(str(target))
    else:
        con = duckdb.connect(":memory:")

    try:
        if memory_limit is not None:
            con.execute(f"SET memory_limit = '{_escape_sql_literal(memory_limit.strip())}'")
        if threads is not None:
            con.execute(f"SET threads = {threads}")
        order_flag = "true" if preserve_insertion_order else "false"
        con.execute(f"SET preserve_insertion_order = {order_flag}")
        if timezone is not None:
            con.execute(f"SET TimeZone = '{_escape_sql_literal(timezone.strip())}'")
        if spill_dir is not None:
            spill_dir.mkdir(parents=True, exist_ok=True)
            con.execute(f"SET temp_directory = '{_escape_sql_literal(str(spill_dir))}'")
    except Exception:
        con.close()
        if target is not None:
            target.unlink(missing_ok=True)
        if target_wal is not None:
            target_wal.unlink(missing_ok=True)
        raise
    return con


def register_parquet_view(
    con: duckdb.DuckDBPyConnection,
    view_name: str,
    path: Path | str,
    *,
    allow_dir: bool = False,
    require_file: bool = False,
    hive_partitioning: bool = True,
    reject_symlinks: bool = False,
    root_dir: Path | str | None = None,
) -> None:
    """Register a concrete local Parquet file (or directory) safely as a DuckDB view.

    Avoids DuckDB glob expansion when literal paths contain ``*?[]`` by routing
    those paths through PyArrow ``ds.dataset(..., format="parquet")``.

    Symlink semantics when ``reject_symlinks=True``:
    - For a single file without ``root_dir``, checks the leaf path itself (so
      macOS system-root ``/tmp`` and ``/var`` symlink prefixes do not cause
      spurious failures).
    - When ``root_dir`` is supplied, also enforces strict containment under
      ``root_dir.resolve()`` and rejects any intermediate symlink directory
      between ``root_dir`` and ``path``.
    - For a directory (``allow_dir=True``), refuses both a symlinked directory
      root and any symlinked descendant file/subdirectory or escaping target.
    """
    _validate_sql_identifier(view_name, label="view_name")
    _require_bool(allow_dir, label="allow_dir")
    _require_bool(require_file, label="require_file")
    _require_bool(hive_partitioning, label="hive_partitioning")
    _require_bool(reject_symlinks, label="reject_symlinks")

    raw = _reject_remote_path(path)
    resolved = Path(raw)

    if reject_symlinks and resolved.is_symlink():
        raise ValueError(f"Refusing symlink Parquet path: {resolved}")

    if root_dir is not None:
        root = Path(_reject_remote_path(root_dir))
        if reject_symlinks and root.is_symlink():
            raise ValueError(f"Refusing symlink Parquet root_dir: {root}")
        if reject_symlinks and resolved.is_relative_to(root):
            _assert_no_intermediate_symlinks(root, resolved)
        root_resolved = root.resolve()
        if not resolved.resolve().is_relative_to(root_resolved):
            raise ValueError(
                f"Refusing Parquet path escaping root_dir {root_resolved}: {resolved}"
            )

    if require_file and not resolved.is_file():
        raise ValueError(f"Refusing non-file / unverified directory Parquet path: {resolved}")

    if resolved.is_dir():
        if not allow_dir:
            raise ValueError(f"Refusing directory Parquet path when allow_dir=False: {resolved}")
        if reject_symlinks:
            _assert_no_dir_symlinks(resolved)
        partitioning = "hive" if hive_partitioning else None
        con.register(view_name, ds.dataset(resolved, format="parquet", partitioning=partitioning))
        return

    if any(ch in raw for ch in _GLOB_METACHARS):
        con.register(view_name, ds.dataset(resolved, format="parquet"))
    elif hive_partitioning:
        con.register(view_name, con.read_parquet(raw))
    else:
        con.register(view_name, con.read_parquet(raw, hive_partitioning=False))


def register_parquet_union(
    con: duckdb.DuckDBPyConnection,
    view_name: str,
    sources: Sequence[tuple[Path | str, str | None]],
    *,
    tag_col: str | None = None,
    allow_dir: bool = False,
    require_file: bool = False,
    hive_partitioning: bool = True,
    reject_symlinks: bool = False,
    root_dir: Path | str | None = None,
) -> None:
    """Register one or more concrete Parquet paths as an idempotent ``UNION ALL BY NAME`` view."""
    _validate_sql_identifier(view_name, label="view_name")
    _require_bool(allow_dir, label="allow_dir")
    _require_bool(require_file, label="require_file")
    _require_bool(hive_partitioning, label="hive_partitioning")
    _require_bool(reject_symlinks, label="reject_symlinks")
    if tag_col is not None:
        _validate_sql_identifier(tag_col, label="tag_col")
    if not sources:
        raise ValueError(f"register_parquet_union({view_name!r}) requires at least one source")

    if len(sources) == 1 and tag_col is None:
        register_parquet_view(
            con,
            view_name,
            sources[0][0],
            allow_dir=allow_dir,
            require_file=require_file,
            hive_partitioning=hive_partitioning,
            reject_symlinks=reject_symlinks,
            root_dir=root_dir,
        )
        return

    selects: list[str] = []
    for idx, (src_path, tag_value) in enumerate(sources):
        sub_view = f"__{view_name}_part_{idx}"
        register_parquet_view(
            con,
            sub_view,
            src_path,
            allow_dir=allow_dir,
            require_file=require_file,
            hive_partitioning=hive_partitioning,
            reject_symlinks=reject_symlinks,
            root_dir=root_dir,
        )
        if tag_col is not None:
            if tag_value is None:
                selects.append(f"SELECT *, CAST(NULL AS VARCHAR) AS {tag_col} FROM {sub_view}")
            else:
                quoted = _escape_sql_literal(tag_value)
                selects.append(f"SELECT *, '{quoted}' AS {tag_col} FROM {sub_view}")
        else:
            selects.append(f"SELECT * FROM {sub_view}")

    con.execute(f"CREATE OR REPLACE TEMP VIEW {view_name} AS " + " UNION ALL BY NAME ".join(selects))


def register_parquet_glob(
    con: duckdb.DuckDBPyConnection,
    view_name: str,
    root_dir: Path | str,
    pattern: str = "*.parquet",
    *,
    union_by_name: bool = False,
    hive_partitioning: bool = False,
    reject_symlinks: bool = True,
) -> tuple[Path, ...]:
    """Safely expand a Parquet glob strictly inside ``root_dir`` and register as a DuckDB view.

    Expands ``pattern`` in Python via ``Path.glob`` (never interpolating raw glob strings
    into DuckDB SQL), enforces containment under ``root_dir.resolve()``, rejects symlinks
    (including intermediate directories) when ``reject_symlinks=True``, fails closed when
    zero files match, and preserves uniform ``hive_partitioning`` schema extraction across
    single-file and multi-file matches.
    """
    _validate_sql_identifier(view_name, label="view_name")
    _require_bool(union_by_name, label="union_by_name")
    _require_bool(hive_partitioning, label="hive_partitioning")
    _require_bool(reject_symlinks, label="reject_symlinks")

    raw_root = _reject_remote_path(root_dir)
    if not isinstance(pattern, str) or not pattern or _REMOTE_SCHEME_RE.match(pattern):
        raise ValueError(f"Invalid Parquet glob pattern: {pattern!r}")
    pat_path = Path(pattern)
    if pat_path.is_absolute() or ".." in pat_path.parts:
        raise ValueError(f"Refusing unsafe traversal or absolute glob pattern: {pattern!r}")

    root = Path(raw_root)
    if reject_symlinks and root.is_symlink():
        raise ValueError(f"Refusing symlink Parquet glob root: {root}")
    if not root.is_dir():
        raise FileNotFoundError(f"Parquet glob root directory does not exist: {root}")

    root_resolved = root.resolve()
    matched: list[Path] = []
    for candidate in sorted(root.glob(pattern)):
        if reject_symlinks and candidate.is_symlink():
            raise ValueError(f"Refusing symlink in Parquet glob match: {candidate}")
        if not candidate.is_file():
            continue
        if reject_symlinks:
            _assert_no_intermediate_symlinks(root, candidate)
        if not candidate.resolve().is_relative_to(root_resolved):
            raise ValueError(
                f"Refusing Parquet glob match escaping root {root_resolved}: {candidate}"
            )
        matched.append(candidate)

    if not matched:
        raise FileNotFoundError(f"No Parquet files matched {pattern!r} under {root}")

    partitioning = "hive" if hive_partitioning else None
    partition_base = str(root) if hive_partitioning else None

    if union_by_name and len(matched) > 1:
        selects: list[str] = []
        for idx, file_path in enumerate(matched):
            sub_view = f"__{view_name}_glob_{idx}"
            con.register(
                sub_view,
                ds.dataset(
                    [file_path],
                    format="parquet",
                    partitioning=partitioning,
                    partition_base_dir=partition_base,
                ),
            )
            selects.append(f"SELECT * FROM {sub_view}")
        con.execute(
            f"CREATE OR REPLACE TEMP VIEW {view_name} AS " + " UNION ALL BY NAME ".join(selects)
        )
    else:
        con.register(
            view_name,
            ds.dataset(
                matched,
                format="parquet",
                partitioning=partitioning,
                partition_base_dir=partition_base,
            ),
        )

    return tuple(matched)


def clean_text(value: object) -> str:
    """Replace NBSP and ASCII control characters with spaces, collapse whitespace, and strip."""
    if value is None:
        return ""
    return _WS_RE.sub(" ", _CTRL_RE.sub(" ", str(value).replace("\xa0", " "))).strip()


def compact_json(payload: Mapping[str, Any], *, ensure_ascii: bool = True) -> str:
    """Serialize ``payload`` deterministically with sorted keys and compact separators."""
    _require_bool(ensure_ascii, label="ensure_ascii")
    return json.dumps(
        payload,
        separators=(",", ":"),
        sort_keys=True,
        ensure_ascii=ensure_ascii,
    )


def _apply_date_bounds(
    parsed: date,
    *,
    min_year: int | None = None,
    max_year: int | None = None,
    min_date: date | None = None,
    max_date: date | None = None,
) -> date | None:
    if parsed in SENTINEL_DATES:
        return None
    if min_year is not None and parsed.year < min_year:
        return None
    if max_year is not None and parsed.year > max_year:
        return None
    if min_date is not None and parsed < min_date:
        return None
    if max_date is not None and parsed > max_date:
        return None
    return parsed


def parse_iso_date(
    value: object,
    *,
    allow_compact_yyyymmdd: bool = False,
    extra_formats: Sequence[str] = (),
    split_extra_on_space: bool = False,
    uppercase_extra: bool = False,
    min_year: int | None = None,
    max_year: int | None = None,
    min_date: date | None = None,
    max_date: date | None = None,
) -> date | None:
    """Parse ISO-8601 (``YYYY-MM-DD``) dates or timestamps with optional fallback formats and bounds.

    Unlike Python 3.11+ ``date.fromisoformat()``, bare 8-digit ``YYYYMMDD`` strings
    are deliberately rejected unless ``allow_compact_yyyymmdd=True`` so non-EDGAR
    connectors never misparse numeric identifiers as calendar dates.

    Returns ``None`` on ``None``, blank, unparseable, or out-of-bounds inputs.
    """
    _require_bool(allow_compact_yyyymmdd, label="allow_compact_yyyymmdd")
    _require_bool(split_extra_on_space, label="split_extra_on_space")
    _require_bool(uppercase_extra, label="uppercase_extra")

    if value is None:
        return None

    parsed: date | None = None
    if isinstance(value, datetime):
        parsed = value.date()
    elif isinstance(value, date):
        parsed = value
    else:
        text = clean_text(value)
        if not text:
            return None
        if allow_compact_yyyymmdd and len(text) == 8 and text.isdigit():
            try:
                parsed = date(int(text[:4]), int(text[4:6]), int(text[6:8]))
            except ValueError:
                return None
        elif len(text) >= 10 and text[4] == "-" and text[7] == "-":
            try:
                parsed = date.fromisoformat(text[:10])
            except ValueError:
                return None
        elif extra_formats:
            candidate = text.split(" ", 1)[0] if split_extra_on_space else text
            if uppercase_extra:
                candidate = candidate.upper()
            for fmt in extra_formats:
                try:
                    parsed = datetime.strptime(candidate, fmt).date()
                    break
                except ValueError:
                    continue
            if parsed is None:
                return None
        else:
            return None

    return _apply_date_bounds(
        parsed,
        min_year=min_year,
        max_year=max_year,
        min_date=min_date,
        max_date=max_date,
    )


def parse_date(
    value: object,
    *,
    formats: Sequence[str] = DEFAULT_DATE_FORMATS,
    min_date: date | None = None,
    max_date: date | None = None,
) -> date | None:
    """Parse calendar date strings against explicit ``strptime`` formats (default ISO + US slash).

    Supports full strings longer than 10 characters (e.g. ``'15-Jan-2024'`` with
    ``'%d-%b-%Y'``), space-delimited timestamps (e.g. ``'1/5/2025 00:00:00'``),
    and ISO/slash timestamp prefixes (e.g. ``'2024-07-04T00:00:00Z'``).
    """
    if value is None:
        return None

    parsed: date | None = None
    if isinstance(value, datetime):
        parsed = value.date()
    elif isinstance(value, date):
        parsed = value
    else:
        raw = clean_text(value)
        if not raw:
            return None
        candidates: list[str] = [raw]
        first_token = raw.split(" ", 1)[0]
        if first_token != raw:
            candidates.append(first_token)
        head10 = raw[:10]
        if head10 not in candidates:
            candidates.append(head10)

        for fmt in formats:
            for cand in candidates:
                try:
                    parsed = datetime.strptime(cand, fmt).date()
                    break
                except ValueError:
                    continue
            if parsed is not None:
                break
        if parsed is None:
            return None

    return _apply_date_bounds(parsed, min_date=min_date, max_date=max_date)


def table_from_rows(
    rows: Sequence[Mapping[str, Any]],
    schema: pa.Schema,
    *,
    chunk_size: int = DEFAULT_ARROW_CHUNK_SIZE,
) -> pa.Table:
    """Build a strictly typed PyArrow table matching ``schema`` in bounded chunks."""
    if isinstance(chunk_size, bool) or not isinstance(chunk_size, int) or chunk_size < 1:
        raise ValueError(f"chunk_size must be a positive integer, got {chunk_size!r}")
    n = len(rows)
    if n == 0:
        return schema.empty_table()
    if n <= chunk_size:
        return pa.Table.from_pylist(
            rows if isinstance(rows, list) else list(rows),
            schema=schema,
        )
    parts = [
        pa.Table.from_pylist(list(rows[i : i + chunk_size]), schema=schema)
        for i in range(0, n, chunk_size)
    ]
    return pa.concat_tables(parts)


__all__ = [
    "DEFAULT_ARROW_CHUNK_SIZE",
    "DEFAULT_DATE_FORMATS",
    "DEFAULT_DUCKDB_MEMORY_LIMIT",
    "DEFAULT_DUCKDB_THREADS",
    "DEFAULT_DUCKDB_TIMEZONE",
    "SENTINEL_DATES",
    "clean_text",
    "compact_json",
    "open_bounded_duckdb",
    "parse_date",
    "parse_iso_date",
    "register_parquet_glob",
    "register_parquet_union",
    "register_parquet_view",
    "sanitize_sentinel_date",
    "table_from_rows",
]
