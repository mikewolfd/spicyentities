"""Zero-dependency shared I/O, DuckDB, Parquet, and normalizer helpers for connectors.

Design invariants:
- **Zero internal ``spicyentities`` imports**: imports Python stdlib, ``duckdb``,
  and ``pyarrow`` only, preventing circular imports with ``guards.py``,
  ``connector_engine.py``, and ``connector_spec.py``.
- **Bounded DuckDB sessions**: enforces deterministic UTC timezone, disabled
  insertion-order retention, memory/thread bounds, and explicit spill
  ``temp_directory`` creation whenever ``temp_dir`` is supplied.
- **Glob-metacharacter & URI safety**: registers literal Parquet paths safely
  even when paths contain ``*?[]`` characters, refuses remote URI schemes
  fail-closed, validates SQL identifiers, and confines explicit glob expansion
  strictly under a validated root directory with symlink rejection.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.dataset as ds

DEFAULT_DUCKDB_MEMORY_LIMIT = "2GB"
DEFAULT_DUCKDB_THREADS = 3
DEFAULT_DUCKDB_TIMEZONE = "UTC"
DEFAULT_ARROW_CHUNK_SIZE = 100_000
DEFAULT_DATE_FORMATS: tuple[str, ...] = ("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d")

_CTRL_RE = re.compile(r"[\x00-\x1f\x7f]+")
_WS_RE = re.compile(r"\s+")
_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_REMOTE_SCHEME_RE = re.compile(r"(?i)^(?:https?|s3|r2|gs|ftp)://")
_GLOB_METACHARS = "*?[]"


def _escape_sql_literal(value: str) -> str:
    return value.replace("'", "''")


def _validate_sql_identifier(name: str, *, label: str = "SQL identifier") -> str:
    if not isinstance(name, str) or not _SQL_IDENT_RE.fullmatch(name):
        raise ValueError(f"Invalid {label}: {name!r}")
    return name


def _reject_remote_path(path: Path | str) -> str:
    raw = str(path)
    if _REMOTE_SCHEME_RE.match(raw):
        raise ValueError(f"Refusing remote URI path: {raw!r}")
    return raw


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

    Args:
        temp_dir: Optional directory for DuckDB disk spill (``SET temp_directory``).
            Created automatically if missing.
        memory_limit: DuckDB ``memory_limit`` string (e.g. ``'2GB'``, ``'900MB'``),
            or ``None`` to leave DuckDB's default unchanged.
        threads: Positive integer worker-thread cap, or ``None`` to leave default.
        preserve_insertion_order: Whether DuckDB preserves insertion order (defaults
            to ``False`` to avoid unnecessary memory buffering).
        timezone: Session timezone (defaults to ``'UTC'``), or ``None`` to skip.
        db_path: Optional on-disk DuckDB database path (recreated cleanly if present);
            defaults to ``':memory:'``.
    """
    if threads is not None and (
        isinstance(threads, bool) or not isinstance(threads, int) or threads < 1
    ):
        raise ValueError(f"threads must be a positive integer or None, got {threads!r}")
    if memory_limit is not None and not memory_limit.strip():
        raise ValueError("memory_limit must be a non-empty string or None")
    if timezone is not None and not timezone.strip():
        raise ValueError("timezone must be a non-empty string or None")

    if db_path is not None:
        target = Path(_reject_remote_path(db_path))
        target.parent.mkdir(parents=True, exist_ok=True)
        target.unlink(missing_ok=True)
        Path(f"{target}.wal").unlink(missing_ok=True)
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
        if temp_dir is not None:
            spill_dir = Path(_reject_remote_path(temp_dir))
            spill_dir.mkdir(parents=True, exist_ok=True)
            con.execute(f"SET temp_directory = '{_escape_sql_literal(str(spill_dir))}'")
    except Exception:
        con.close()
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
) -> None:
    """Register a concrete local Parquet file (or directory) safely as a DuckDB view.

    Avoids DuckDB glob expansion when literal paths contain ``*?[]`` by routing
    those paths through PyArrow ``ds.dataset(..., format="parquet")``.
    """
    _validate_sql_identifier(view_name, label="view_name")
    raw = _reject_remote_path(path)
    resolved = Path(raw)

    if reject_symlinks and resolved.is_symlink():
        raise ValueError(f"Refusing symlink Parquet path: {resolved}")
    if require_file and not resolved.is_file():
        raise ValueError(f"Refusing non-file / unverified directory Parquet path: {resolved}")

    if resolved.is_dir():
        if not allow_dir:
            raise ValueError(f"Refusing directory Parquet path when allow_dir=False: {resolved}")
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
) -> None:
    """Register one or more concrete Parquet paths as a single ``UNION ALL BY NAME`` view."""
    _validate_sql_identifier(view_name, label="view_name")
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
        )
        if tag_col is not None:
            if tag_value is None:
                selects.append(f"SELECT *, CAST(NULL AS VARCHAR) AS {tag_col} FROM {sub_view}")
            else:
                quoted = _escape_sql_literal(tag_value)
                selects.append(f"SELECT *, '{quoted}' AS {tag_col} FROM {sub_view}")
        else:
            selects.append(f"SELECT * FROM {sub_view}")

    con.execute(f"CREATE TEMP VIEW {view_name} AS " + " UNION ALL BY NAME ".join(selects))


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
    when ``reject_symlinks=True``, and fails closed when zero files match.
    """
    _validate_sql_identifier(view_name, label="view_name")
    raw_root = _reject_remote_path(root_dir)
    if not pattern or _REMOTE_SCHEME_RE.match(pattern):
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
            # Verify no intermediate path component under root is a symlink.
            rel_parts = candidate.relative_to(root).parts
            cur = root
            for part in rel_parts[:-1]:
                cur = cur / part
                if cur.is_symlink():
                    raise ValueError(f"Refusing symlink directory in Parquet glob match: {cur}")
        if not candidate.resolve().is_relative_to(root_resolved):
            raise ValueError(f"Refusing Parquet glob match escaping root {root_resolved}: {candidate}")
        matched.append(candidate)

    if not matched:
        raise FileNotFoundError(f"No Parquet files matched {pattern!r} under {root}")

    if len(matched) == 1:
        register_parquet_view(
            con,
            view_name,
            matched[0],
            require_file=True,
            hive_partitioning=hive_partitioning,
            reject_symlinks=reject_symlinks,
        )
    elif union_by_name:
        register_parquet_union(
            con,
            view_name,
            [(p, None) for p in matched],
            require_file=True,
            hive_partitioning=hive_partitioning,
            reject_symlinks=reject_symlinks,
        )
    else:
        partitioning = "hive" if hive_partitioning else None
        con.register(view_name, ds.dataset(matched, format="parquet", partitioning=partitioning))

    return tuple(matched)


def clean_text(value: object) -> str:
    """Replace NBSP and ASCII control characters with spaces, collapse whitespace, and strip."""
    if value is None:
        return ""
    return _WS_RE.sub(" ", _CTRL_RE.sub(" ", str(value).replace("\xa0", " "))).strip()


def compact_json(payload: Mapping[str, Any], *, ensure_ascii: bool = True) -> str:
    """Serialize ``payload`` deterministically with sorted keys and compact separators."""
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

    Returns ``None`` on ``None``, blank, unparseable, or out-of-bounds inputs.
    """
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
    """Parse calendar date strings against explicit ``strptime`` formats (default ISO + US slash)."""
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
        head = raw[:10]
        for fmt in formats:
            try:
                parsed = datetime.strptime(head, fmt).date()
                break
            except ValueError:
                continue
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
    if chunk_size < 1:
        raise ValueError(f"chunk_size must be >= 1, got {chunk_size}")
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
    "clean_text",
    "compact_json",
    "open_bounded_duckdb",
    "parse_date",
    "parse_iso_date",
    "register_parquet_glob",
    "register_parquet_union",
    "register_parquet_view",
    "table_from_rows",
]
