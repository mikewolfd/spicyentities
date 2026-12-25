"""Read a sealed public SpicyEntities snapshot. No SQL, paths or time travel from tool callers."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import date
import hashlib
from itertools import combinations
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import threading
import time
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

import spicy_docs_persons as persons

from .names import NAME_RULE, normalize_name, registered_key

if TYPE_CHECKING:
    import duckdb

_STANDALONE_MENTION_SYSTEMS: Mapping[str, str] = MappingProxyType(
    {"org_mention": "organization", "person_mention": "person"}
)
try:
    from .guards import MENTION_SYSTEMS as MENTION_SYSTEMS
except ModuleNotFoundError as exc:
    if exc.name not in {
        f"{__package__}.guards",
        "spicyentities.guards",
        "guards",
    } and not (exc.name or "").startswith("spicyentities."):
        raise
    MENTION_SYSTEMS = _STANDALONE_MENTION_SYSTEMS

FORMAT_V1 = "spicyentities.resolver.v1"
FORMAT_V2 = "spicyentities.resolver.v2"
SUPPORTED_FORMATS = frozenset({FORMAT_V1, FORMAT_V2})
FORMAT = FORMAT_V2
RUNTIME = [NAME_RULE, persons.__version__, persons.nickname_table_sha256()]
DATABASE = "resolver.sqlite3"
SEAL = "resolver.json"
TENURE_NULL_SENTINEL = -1

class PackError(RuntimeError):
    """Raised when a sealed resolver pack, manifest, or Parquet shard fails integrity or schema checks."""


# These are equivalent only when the query omits the legal form. Never merge two suffixes.
_ENDINGS = (" inc", " llc", " corp", " ltd", " llp")
_HIGH_DF_STOP_TOKENS = frozenset({
    "of", "the", "and", "inc", "llc", "corp", "for", "co", "in", "a", "to", "ltd", "llp",
    "company", "incorporated", "corporation", "limited", "association", "services", "group",
    "foundation", "center", "fund", "trust", "holdings", "partners", "management",
})
_MAX_HITS = 64
_SEARCH_MAX_LIMIT = 100
_BM25_UNFILTERED_CAP = 500
_BM25_FILTERED_CAP = 2000
_BM25_ALIAS_UNFILTERED_CAP = 200
_BM25_ALIAS_FILTERED_CAP = 500
_BM25_DEFER_MIN_DF = 100_000
_BM25_DEFER_FRACTION = 0.02
_BM25_DEFER_SINGLE_MAX_DF = 10_000
_TERM_DF_CACHE_MAX = 65_536
_PROGRESS_HANDLER_OPS = 10_000
_V1_FIELDS = (
    "e.id AS entity_id, CASE WHEN e.current='' THEN e.id ELSE e.current END AS current_entity_id, "
    "e.successors, e.name AS canonical_name, e.kind AS entity_kind, e.role, e.state, e.status AS entity_status"
)
_V2_FIELDS = (
    "e.rowid AS owner_rowid, e.id AS id_blob, e.current_id AS current_id_blob, e.successors, "
    "e.name AS canonical_name, e.kind_id, e.role_id, e.state, e.status_id, e.authority_count"
)

_PREFIX_TO_TAG: dict[str, int] = {
    "org": 1,
    "person": 2,
    "gov_unit": 3,
    "ref_org": 4,
    "ref_person": 5,
}
_TAG_TO_PREFIX: dict[int, str] = {v: k for k, v in _PREFIX_TO_TAG.items()}
_ESCAPE_TAG = 0xFF
_HEX16_RE = re.compile(r"^[0-9a-f]{16}$")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_SAFE_ZST_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*\.zst$")
_GLOB_METACHARS = frozenset("*?[]")


def pack_entity_id(entity_id: str) -> bytes:
    """Encode a canonical SpicyEntities ID into a 9-byte BLOB (or 0xFF + UTF-8 escape)."""
    prefix, sep, suffix = entity_id.partition(":")
    tag = _PREFIX_TO_TAG.get(prefix)
    if sep and tag is not None and _HEX16_RE.fullmatch(suffix):
        return bytes([tag]) + bytes.fromhex(suffix)
    return bytes([_ESCAPE_TAG]) + entity_id.encode("utf-8")


def unpack_entity_id(blob: bytes | memoryview) -> str:
    """Decode a packed entity_id BLOB back to its exact canonical string."""
    raw = bytes(blob)
    if not raw:
        raise PackError("Empty entity_id BLOB")
    tag = raw[0]
    if tag == _ESCAPE_TAG:
        try:
            return raw[1:].decode("utf-8")
        except UnicodeDecodeError as exc:
            raise PackError("Corrupt escaped UTF-8 entity_id BLOB") from exc
    prefix = _TAG_TO_PREFIX.get(tag)
    if prefix is None or len(raw) != 9:
        raise PackError(f"Corrupt packed entity_id BLOB: tag={tag}, len={len(raw)}")
    return f"{prefix}:{raw[1:].hex()}"


def pack_date(value: date | str | int | None) -> int | None:
    """Encode an ISO date into an integer YYYYMMDD (or None)."""
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError(f"Invalid date value: {value!r}")
    if isinstance(value, date):
        return value.year * 10000 + value.month * 100 + value.day
    if isinstance(value, int):
        if not 10000101 <= value <= 99991231:
            raise ValueError(f"Invalid YYYYMMDD integer date: {value!r}")
        return value
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return None
        parsed = date.fromisoformat(stripped)
        return parsed.year * 10000 + parsed.month * 100 + parsed.day
    raise ValueError(f"Unsupported date value: {value!r}")


def unpack_date(value: int | str | None) -> str | None:
    """Decode an integer YYYYMMDD date back to ISO YYYY-MM-DD (or None)."""
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        year = value // 10000
        month = (value // 100) % 100
        day = value % 100
        return f"{year:04d}-{month:02d}-{day:02d}"
    raise PackError(f"Unsupported packed date value: {value!r}")


def label_key(label: str) -> str:
    return registered_key(normalize_name(label.replace("&", " and ")))


def _extract_legal_ending(key: str) -> str | None:
    for ending in _ENDINGS:
        if key.endswith(ending):
            return ending
    return None


def _fts_quote_token(token: str) -> str:
    return '"' + token.replace('"', "") + '"'


def _is_fts5_phrase_error(exc: sqlite3.OperationalError) -> bool:
    return "phrase queries are not supported" in str(exc).lower()


def digest(path: Path) -> str:
    with path.open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


def _identity(path: Path) -> tuple[int, ...]:
    s = path.lstat()
    if not stat.S_ISREG(s.st_mode):
        raise PackError("Expected a regular resolver file")
    return s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns


def _validate_compressed_meta(raw: Any) -> dict[str, Any] | None:
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise PackError("Invalid compressed metadata in resolver seal")
    codec = raw.get("codec")
    rel_path = raw.get("path")
    size = raw.get("bytes")
    sha = raw.get("sha256")
    if (
        codec != "zstd"
        or not isinstance(rel_path, str)
        or ".." in rel_path
        or not _SAFE_ZST_NAME_RE.fullmatch(rel_path)
        or not isinstance(size, int)
        or isinstance(size, bool)
        or size <= 0
        or not isinstance(sha, str)
        or not _HEX64_RE.fullmatch(sha)
    ):
        raise PackError("Invalid compressed metadata in resolver seal")
    return {"codec": codec, "path": rel_path, "bytes": size, "sha256": sha}


class Resolver:
    """One local read-only connection. Pin the seal digest independently of the pack directory."""

    def __init__(self, directory: Path, *, seal_sha256: str):
        self._directory = Path(directory).absolute()
        self._db_path = self._directory / DATABASE
        self._seal = self._directory / SEAL
        self._lock = threading.Lock()
        self._files = self._snapshot()
        raw = self._seal.read_bytes()
        if hashlib.sha256(raw).hexdigest() != seal_sha256:
            raise PackError("Unexpected resolver seal")
        try:
            meta = json.loads(raw)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise PackError("Corrupt resolver seal JSON") from exc
        if not isinstance(meta, Mapping):
            raise PackError("Corrupt resolver seal JSON")
        fmt = meta.get("format")
        if (
            fmt not in SUPPORTED_FORMATS
            or meta.get("runtime") != RUNTIME
            or meta.get("privacy") != "publishable"
            or self._db_path.stat().st_size != meta.get("bytes")
            or digest(self._db_path) != meta.get("sha256")
        ):
            raise PackError("Resolver contents or runtime disagree with seal")
        self.format: str = fmt
        self._is_v2: bool = fmt == FORMAT_V2
        self.compressed: dict[str, Any] | None = _validate_compressed_meta(meta.get("compressed"))
        try:
            self.release_id = meta["releaseId"]
            self.as_of = date.fromisoformat(meta["asOf"])
            self.publication_sha256 = meta["publicationSha256"]
        except (KeyError, TypeError, ValueError) as exc:
            raise PackError("Resolver seal missing or invalid required metadata") from exc
        if not isinstance(self.release_id, str) or not isinstance(self.publication_sha256, str):
            raise PackError("Resolver seal missing or invalid required metadata")

        self._kind_to_id: dict[str, int] = {}
        self._id_to_kind: dict[int, str] = {}
        self._status_to_id: dict[str, int] = {}
        self._id_to_status: dict[int, str] = {}
        self._system_to_id: dict[str, int] = {}
        self._id_to_system: dict[int, str] = {}
        self._role_to_id: dict[str, int] = {}
        self._id_to_role: dict[int, str] = {}
        self._label_kind_to_id: dict[str, int] = {}
        self._id_to_label_kind: dict[int, str] = {}
        self._chamber_system_ids: tuple[int, ...] = ()
        self._org_doc_count: int = 0
        self._org_avgdl: float = 1.0
        self._term_df_cache: dict[str, int] = {}

        self._con = sqlite3.connect(
            self._db_path.as_uri() + "?mode=ro&immutable=1", uri=True, check_same_thread=False
        )
        try:
            try:
                self._con.execute("PRAGMA query_only=ON")
                self._con.execute("PRAGMA trusted_schema=OFF")
                self._con.execute("PRAGMA mmap_size=2147483648")
                snap_rows = self._con.execute("SELECT * FROM snapshot").fetchall()
            except sqlite3.Error as exc:
                raise PackError("Corrupt resolver SQLite database or snapshot table") from exc
            if snap_rows != [
                (self.format, self.release_id, self.as_of.isoformat(), self.publication_sha256)
            ]:
                raise PackError("Resolver publication mismatch")
            if self._is_v2:
                self._load_v2_dicts()
            self._con.row_factory = sqlite3.Row
            self._check()
        except BaseException:
            self._con.close()
            raise

    def _load_v2_dicts(self) -> None:
        for table, fwd, rev in (
            ("kind_dict", self._kind_to_id, self._id_to_kind),
            ("status_dict", self._status_to_id, self._id_to_status),
            ("system_dict", self._system_to_id, self._id_to_system),
            ("role_dict", self._role_to_id, self._id_to_role),
            ("label_kind_dict", self._label_kind_to_id, self._id_to_label_kind),
        ):
            try:
                rows = self._con.execute(f"SELECT id, name FROM {table}").fetchall()
            except sqlite3.Error as exc:
                raise PackError(f"Resolver v2 pack missing or corrupt dictionary table: {table}") from exc
            for dict_id, name in rows:
                fwd[name] = dict_id
                rev[dict_id] = name
        self._chamber_system_ids = tuple(
            sorted(
                self._system_to_id[s]
                for s in ("lis", "house_history")
                if s in self._system_to_id
            )
        )
        try:
            meta_rows = dict(self._con.execute("SELECT key, value FROM meta").fetchall())
            self._org_doc_count = int(meta_rows["org_doc_count"])
            self._org_avgdl = float(meta_rows["org_avgdl"])
        except (sqlite3.Error, KeyError, ValueError, TypeError) as exc:
            raise PackError("Resolver v2 pack missing or invalid BM25 meta statistics") from exc
        if self._org_doc_count < 0 or not math.isfinite(self._org_avgdl) or self._org_avgdl <= 0.0:
            raise PackError("Resolver v2 pack has invalid BM25 meta statistics")

    def _snapshot(self):
        if self._directory.is_symlink() or set(os.listdir(self._directory)) != {SEAL, DATABASE}:
            raise PackError("Expected a closed resolver directory")
        return _identity(self._db_path), _identity(self._seal)

    def _check(self):
        if self._snapshot() != self._files:
            raise PackError("Resolver changed after verification")

    def close(self) -> None:
        with self._lock:
            self._con.close()

    def __enter__(self) -> Resolver:
        return self

    def __exit__(self, *args) -> None:
        self.close()

    def _hydrate_v2_entity(self, row: sqlite3.Row) -> dict[str, Any]:
        entity_id = unpack_entity_id(row["id_blob"])
        cur_blob = row["current_id_blob"]
        if cur_blob is None:
            current_entity_id: str | None = entity_id
        elif len(cur_blob) == 0:
            current_entity_id = None
        else:
            current_entity_id = unpack_entity_id(cur_blob)
        role_id = row["role_id"]
        try:
            auth_count = int(row["authority_count"])
            entity_kind = self._id_to_kind[row["kind_id"]]
            role = None if role_id is None else self._id_to_role[role_id]
            entity_status = self._id_to_status[row["status_id"]]
        except (KeyError, ValueError, TypeError) as exc:
            raise PackError("Corrupt resolver v2 entity row or dictionary reference") from exc
        return {
            "entity_id": entity_id,
            "current_entity_id": current_entity_id,
            "successors": row["successors"],
            "canonical_name": row["canonical_name"],
            "entity_kind": entity_kind,
            "role": role,
            "state": row["state"],
            "entity_status": entity_status,
            "authority_rank": float(math.log1p(max(0, auth_count))),
        }

    def _hydrate_v2_label_row(self, row: sqlite3.Row, *, include_chambers: bool = False) -> dict[str, Any]:
        data = self._hydrate_v2_entity(row)
        raw_label = row["label"]
        tenure = row["tenure"]
        try:
            label_kind = self._id_to_label_kind[row["label_kind_id"]]
        except KeyError as exc:
            raise PackError("Corrupt resolver v2 label_kind dictionary reference") from exc
        data.update(
            {
                "label": data["canonical_name"] if raw_label is None else raw_label,
                "label_kind": label_kind,
                "tenure": None if tenure == TENURE_NULL_SENTINEL else tenure,
                "valid_from": unpack_date(row["start"]),
                "valid_through": unpack_date(row["end"]),
            }
        )
        if include_chambers:
            raw_chambers = row["chambers"]
            if raw_chambers:
                try:
                    names = [
                        self._id_to_system[int(tok)]
                        for tok in str(raw_chambers).split(",")
                        if tok
                    ]
                except (KeyError, ValueError) as exc:
                    raise PackError("Corrupt resolver v2 chamber system dictionary reference") from exc
                data["chambers"] = ",".join(names)
            else:
                data["chambers"] = None
        return data

    def _v2_filter_clause(
        self, kind: str | None, state: str | None, role: str | None
    ) -> tuple[bool, str, list[Any]]:
        """Build v2 SQL WHERE fragments. Returns (possible, sql_clause, bindings)."""
        filters: list[str] = []
        bindings: list[Any] = []
        if kind is not None:
            kind_id = self._kind_to_id.get(kind)
            if kind_id is None:
                return False, "", []
            filters.append(" AND e.kind_id = ?")
            bindings.append(kind_id)
        if state is not None:
            filters.append(" AND e.state = ?")
            bindings.append(state.upper())
        if role is not None:
            role_id = self._role_to_id.get(role)
            if role_id is None:
                return False, "", []
            filters.append(" AND e.role_id = ?")
            bindings.append(role_id)
        return True, "".join(filters), bindings

    def _fetch_active_owner(
        self,
        current_id: str,
        *,
        kind: str | None,
        state: str | None,
        role: str | None,
    ) -> dict[str, Any] | None:
        if not self._is_v2:
            filters: list[str] = []
            bindings: list[Any] = []
            for column, value in (("kind", kind), ("state", state.upper() if state else None), ("role", role)):
                if value:
                    filters.append(f" AND e.{column} = ?")
                    bindings.append(value)
            owner = self._con.execute(
                f"SELECT {_V1_FIELDS} FROM entity e WHERE e.id=?" + "".join(filters),
                [current_id, *bindings],
            ).fetchone()
            if owner is None or owner["current_entity_id"] != current_id:
                return None
            return dict(owner)
        possible, criteria, bindings = self._v2_filter_clause(kind, state, role)
        if not possible:
            return None
        owner = self._con.execute(
            f"SELECT {_V2_FIELDS} FROM entity e WHERE e.id = ?" + criteria,
            [pack_entity_id(current_id), *bindings],
        ).fetchone()
        if owner is None or owner["current_id_blob"] is not None:
            return None
        return self._hydrate_v2_entity(owner)

    def _has_unfiltered_exact_label(self, key: str, *, entity_kind: str | None) -> bool:
        """Lightweight O(log N) existence check for live/redirected exact org/gov_unit labels ignoring filters.

        Excludes split/withdrawn entities (current_id = X'' in v2, current IS NULL in v1) so retired
        non-resolvable entities never trigger false Dead-End #26 pre-withholding on filtered searches.
        """
        if not self._is_v2:
            if entity_kind in (None, "organization"):
                keys = [key] if key.endswith(_ENDINGS) else [key] + [key + suffix for suffix in _ENDINGS]
                marks = ",".join("?" for _ in keys)
                if self._con.execute(
                    f"""SELECT 1 FROM label l JOIN entity e ON e.rowid = l.owner
                        WHERE l.k IN ({marks}) AND e.kind = 'organization' AND e.current IS NOT NULL LIMIT 1""",
                    keys,
                ).fetchone():
                    return True
            if entity_kind in (None, "gov_unit"):
                if self._con.execute(
                    """SELECT 1 FROM label l JOIN entity e ON e.rowid = l.owner
                       WHERE l.k = ? AND e.kind = 'gov_unit' AND e.current IS NOT NULL LIMIT 1""",
                    [key],
                ).fetchone():
                    return True
            return False

        if entity_kind in (None, "organization"):
            org_kind_id = self._kind_to_id.get("organization")
            if org_kind_id is not None:
                keys = [key] if key.endswith(_ENDINGS) else [key] + [key + suffix for suffix in _ENDINGS]
                marks = ",".join("?" for _ in keys)
                if self._con.execute(
                    f"""SELECT 1 FROM label l JOIN entity e ON e.rowid = l.owner
                        WHERE l.k IN ({marks}) AND e.kind_id = ?
                          AND (e.current_id IS NULL OR e.current_id <> X'') LIMIT 1""",
                    [*keys, org_kind_id],
                ).fetchone():
                    return True
        if entity_kind in (None, "gov_unit"):
            gov_kind_id = self._kind_to_id.get("gov_unit")
            if gov_kind_id is not None:
                if self._con.execute(
                    """SELECT 1 FROM label l JOIN entity e ON e.rowid = l.owner
                       WHERE l.k = ? AND e.kind_id = ?
                         AND (e.current_id IS NULL OR e.current_id <> X'') LIMIT 1""",
                    [key, gov_kind_id],
                ).fetchone():
                    return True
        return False

    def _fetch_stage0_exact_rows(
        self,
        text: str,
        key: str,
        *,
        kind: str | None,
        state: str | None,
        role: str | None,
        max_hits: int,
        truncate_on_overflow: bool = False,
    ) -> tuple[list[dict[str, Any]], bool]:
        """Run Stage-0 exact label lookup (and person_name FTS5 + PersonMentionIndex) for v1 or v2.

        Returns (rows, overflowed). When `truncate_on_overflow=True`, preserves up to `max_hits`
        rows and signals `overflowed=True` instead of discarding hits.
        """
        hits: list[dict[str, Any]] = []
        overflowed = False
        if not self._is_v2:
            filters: list[str] = []
            bindings: list[Any] = []
            for column, value in (("kind", kind), ("state", state.upper() if state else None), ("role", role)):
                if value:
                    filters.append(f" AND e.{column} = ?")
                    bindings.append(value)
            ties = "".join(filters) + f" LIMIT {max_hits + 1}"
            columns = (
                f"{_V1_FIELDS}, coalesce(l.label,e.name) AS label, l.label_kind, "
                "l.tenure, l.start AS valid_from, l.end AS valid_through"
            )
            if kind == "gov_unit":
                hits.extend(
                    dict(r)
                    for r in self._con.execute(
                        f"SELECT {columns} FROM label l JOIN entity e ON e.rowid=l.owner WHERE l.k=?" + ties,
                        [key, *bindings],
                    )
                )
            if kind in (None, "organization"):
                keys = [key] if key.endswith(_ENDINGS) else [key] + [key + suffix for suffix in _ENDINGS]
                marks = ",".join("?" for _ in keys)
                hits.extend(
                    dict(r)
                    for r in self._con.execute(
                        f"""SELECT {columns} FROM label l JOIN entity e ON e.rowid=l.owner
                            WHERE l.k IN ({marks}) AND e.kind='organization'""" + ties,
                        keys + bindings,
                    )
                )
            if kind in (None, "person"):
                person_hits, p_overflow = self._fetch_v1_person_rows(
                    text, columns, ties, bindings, max_hits, truncate_on_overflow=truncate_on_overflow
                )
                if p_overflow:
                    if not truncate_on_overflow:
                        return [], True
                    overflowed = True
                hits.extend(person_hits)
            if len(hits) > max_hits:
                if truncate_on_overflow:
                    return hits[:max_hits], True
                return [], True
            return hits, overflowed

        # --- v2 path ---
        possible, criteria, bindings = self._v2_filter_clause(kind, state, role)
        if not possible:
            return [], False
        ties = f"{criteria} LIMIT {max_hits + 1}"
        v2_label_cols = (
            f"{_V2_FIELDS}, l.label, l.label_kind_id, l.tenure, l.start, l.end"
        )
        if kind == "gov_unit":
            raw_rows = self._con.execute(
                f"SELECT {v2_label_cols} FROM label l JOIN entity e ON e.rowid = l.owner WHERE l.k = ?" + ties,
                [key, *bindings],
            ).fetchall()
            hits.extend(self._hydrate_v2_label_row(r) for r in raw_rows)
        if kind in (None, "organization"):
            org_kind_id = self._kind_to_id.get("organization")
            if org_kind_id is not None:
                keys = [key] if key.endswith(_ENDINGS) else [key] + [key + suffix for suffix in _ENDINGS]
                marks = ",".join("?" for _ in keys)
                org_criteria = criteria if kind == "organization" else f" AND e.kind_id = ?{criteria}"
                org_bindings = bindings if kind == "organization" else [org_kind_id, *bindings]
                raw_rows = self._con.execute(
                    f"""SELECT {v2_label_cols} FROM label l JOIN entity e ON e.rowid = l.owner
                        WHERE l.k IN ({marks}){org_criteria} LIMIT {max_hits + 1}""",
                    keys + org_bindings,
                ).fetchall()
                hits.extend(self._hydrate_v2_label_row(r) for r in raw_rows)
        if kind in (None, "person"):
            person_hits, p_overflow = self._fetch_v2_person_rows(
                text, kind, criteria, bindings, max_hits, truncate_on_overflow=truncate_on_overflow
            )
            if p_overflow:
                if not truncate_on_overflow:
                    return [], True
                overflowed = True
            hits.extend(person_hits)
        if len(hits) > max_hits:
            if truncate_on_overflow:
                return hits[:max_hits], True
            return [], True
        return hits, overflowed

    def _fetch_v1_person_rows(
        self,
        text: str,
        columns: str,
        ties: str,
        bindings: list[Any],
        max_hits: int,
        *,
        truncate_on_overflow: bool = False,
    ) -> tuple[list[dict[str, Any]], bool]:
        expr = _person_fts_expr(text)
        if not expr:
            return [], False
        try:
            rows = self._con.execute(
                f"""SELECT {columns},
                        (SELECT group_concat(system) FROM identifier i WHERE i.owner=l.owner
                         AND i.system IN ('lis','house_history')) AS chambers
                    FROM person_name f JOIN label l ON f.rowid=l.rowid
                    JOIN entity e ON e.rowid=l.owner WHERE person_name MATCH ? AND e.kind='person'""" + ties,
                [expr] + bindings,
            ).fetchall()
        except sqlite3.OperationalError as exc:
            if _is_fts5_phrase_error(exc):
                return [], False
            raise
        overflowed = len(rows) > max_hits
        if overflowed:
            if not truncate_on_overflow:
                return [], True
            rows = rows[:max_hits]
        return [dict(r) for r in _resolve_people(text, [dict(r) for r in rows])], overflowed

    def _fetch_v2_person_rows(
        self,
        text: str,
        kind: str | None,
        criteria: str,
        bindings: list[Any],
        max_hits: int,
        *,
        truncate_on_overflow: bool = False,
    ) -> tuple[list[dict[str, Any]], bool]:
        person_kind_id = self._kind_to_id.get("person")
        if person_kind_id is None:
            return [], False
        expr = _person_fts_expr(text)
        if not expr:
            return [], False
        person_criteria = criteria if kind == "person" else f" AND e.kind_id = ?{criteria}"
        person_bindings = bindings if kind == "person" else [person_kind_id, *bindings]
        try:
            matched_rows = self._con.execute(
                f"""SELECT f.rowid AS owner
                    FROM person_name f
                    JOIN entity e ON e.rowid = f.rowid
                    WHERE person_name MATCH ?{person_criteria}
                    LIMIT {max_hits + 1}""",
                [expr, *person_bindings],
            ).fetchall()
        except sqlite3.OperationalError as exc:
            if _is_fts5_phrase_error(exc):
                return [], False
            raise
        if not matched_rows:
            return [], False
        overflowed = len(matched_rows) > max_hits
        if overflowed:
            if not truncate_on_overflow:
                return [], True
            matched_rows = matched_rows[:max_hits]
        owners = [int(r["owner"]) for r in matched_rows]
        marks = ",".join("?" for _ in owners)
        if self._chamber_system_ids:
            chamber_list = ",".join(str(cid) for cid in self._chamber_system_ids)
            chamber_sql = (
                f"(SELECT group_concat(system_id) FROM identifier i "
                f"WHERE i.owner = e.rowid AND i.system_id IN ({chamber_list})) AS chambers"
            )
        else:
            chamber_sql = "NULL AS chambers"
        hydrated = [
            self._hydrate_v2_label_row(r, include_chambers=True)
            for r in self._con.execute(
                f"""SELECT {_V2_FIELDS}, pl.label, pl.label_kind_id, pl.tenure, pl.start, pl.end,
                           {chamber_sql}
                    FROM entity e
                    JOIN person_label pl ON pl.owner = e.rowid
                    WHERE e.rowid IN ({marks})""",
                owners,
            ).fetchall()
        ]
        return _resolve_people(text, hydrated), overflowed

    def resolve(
        self,
        query_text: str | None = None,
        *,
        entity_kind: str | None = None,
        state: str | None = None,
        as_of_date: str | None = None,
        role: str | None = None,
        source_system: str | None = None,
        source_identifier: str | None = None,
        limit: int = 5,
        timeout: float = 1.0,
    ) -> dict[str, Any]:
        """Resolve one name or exact source identifier against this release's effective date."""
        if (
            entity_kind not in (None, "organization", "person", "gov_unit")
            or not isinstance(limit, int)
            or isinstance(limit, bool)
            or not 1 <= limit <= 25
        ):
            raise ValueError("Invalid entity_kind or limit")
        for value, size in ((query_text, 256), (source_identifier, 256), (source_system, 64), (role, 64), (state, 2)):
            if value is not None and (not isinstance(value, str) or not value.strip() or len(value) > size or "\0" in value):
                raise ValueError("Invalid resolver input")
        if (source_system is None) != (source_identifier is None) or query_text is None and source_system is None:
            raise ValueError("Supply query_text or a complete source identifier")
        if as_of_date is not None and date.fromisoformat(as_of_date) != self.as_of:
            raise ValueError(f"Snapshot only covers {self.as_of.isoformat()}")
        deadline = time.monotonic() + timeout
        if timeout <= 0 or not self._lock.acquire(timeout=timeout):
            raise TimeoutError("Resolver deadline exceeded")
        try:
            self._check()
            self._con.set_progress_handler(lambda: int(time.monotonic() >= deadline), _PROGRESS_HANDLER_OPS)
            try:
                result = self._lookup(query_text, entity_kind, state, role, source_system, source_identifier, limit)
            except sqlite3.OperationalError as exc:
                if exc.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT:
                    raise TimeoutError("Resolver deadline exceeded") from exc
                raise
            finally:
                self._con.set_progress_handler(None, 0)
            self._check()
            if time.monotonic() >= deadline:
                raise TimeoutError("Resolver deadline exceeded")
            return {"release_id": self.release_id, "as_of_date": self.as_of.isoformat(), **result}
        finally:
            self._lock.release()

    def _lookup_exact_identifier(
        self, system: str, identifier: str, kind: str | None, state: str | None, role: str | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        if system in MENTION_SYSTEMS:
            return [], "mention_key_not_assignable"
        if not self._is_v2:
            filters: list[str] = []
            bindings: list[Any] = []
            for column, value in (("kind", kind), ("state", state.upper() if state else None), ("role", role)):
                if value:
                    filters.append(f" AND e.{column} = ?")
                    bindings.append(value)
            ties = "".join(filters) + f" LIMIT {_MAX_HITS + 1}"
            if system == "entity_id":
                sql = f"SELECT {_V1_FIELDS} FROM entity e WHERE e.id=?"
                params = [identifier]
            else:
                sql = f"""SELECT {_V1_FIELDS}, i.start AS valid_from, i.end AS valid_through
                          FROM identifier i JOIN entity e ON e.rowid=i.owner
                          WHERE i.system=? AND i.value=?"""
                params = [system, identifier]
            rows = [dict(r) for r in self._con.execute(sql + ties, params + bindings).fetchall()]
        else:
            possible, criteria, bindings = self._v2_filter_clause(kind, state, role)
            if not possible:
                return [], "no_current_identifier"
            ties = f"{criteria} LIMIT {_MAX_HITS + 1}"
            if system == "entity_id":
                raw_rows = self._con.execute(
                    f"SELECT {_V2_FIELDS} FROM entity e WHERE e.id = ?" + ties,
                    [pack_entity_id(identifier), *bindings],
                ).fetchall()
                rows = [self._hydrate_v2_entity(r) for r in raw_rows]
            else:
                system_id = self._system_to_id.get(system)
                if system_id is None:
                    return [], "no_current_identifier"
                raw_rows = self._con.execute(
                    f"""SELECT {_V2_FIELDS}, i.start, i.end
                        FROM identifier i JOIN entity e ON e.rowid = i.owner
                        WHERE i.system_id = ? AND i.value = ?""" + ties,
                    [system_id, identifier, *bindings],
                ).fetchall()
                rows = []
                for r in raw_rows:
                    item = self._hydrate_v2_entity(r)
                    item["valid_from"] = unpack_date(r["start"])
                    item["valid_through"] = unpack_date(r["end"])
                    rows.append(item)
        if not rows:
            return [], "no_current_identifier"
        if len(rows) > _MAX_HITS:
            return [], "too_many_candidates"
        return rows, None

    def _lookup(self, text, kind, state, role, system, identifier, limit):
        nil = {"verdict": "ABSTAIN", "entity_id": None}
        ids = None
        hits: list[dict[str, Any]] = []
        if system is not None:
            hits, err = self._lookup_exact_identifier(system, identifier, kind, state, role)
            if err is not None:
                return {**nil, "reason": err}
            ids = {r["current_entity_id"] for r in hits}

        if text is not None:
            key = label_key(text)
            if not key:
                return {**nil, "reason": "empty_name"}
            hits, overflowed = self._fetch_stage0_exact_rows(
                text, key, kind=kind, state=state, role=role, max_hits=_MAX_HITS
            )
            if overflowed:
                return {**nil, "reason": "too_many_candidates"}
            if ids is not None:
                hits = [r for r in hits if r["current_entity_id"] in ids]

        candidates: dict[str, dict[str, Any]] = {}
        for row in sorted(
            hits,
            key=lambda r: (
                r["entity_id"] != r["current_entity_id"],
                r["entity_id"],
                r["label"] if text else "",
            ),
        ):
            data = dict(row)
            data.pop("chambers", None)
            current = data["current_entity_id"]
            if current is None or current in candidates:
                continue
            # A name can be shared by several retired records of one person.
            # Keep the matched label as evidence and answer with the active owner.
            if text and current != data["entity_id"]:
                owner = self._fetch_active_owner(current, kind=kind, state=state, role=role)
                if owner is None:
                    continue
                data["matched_entity_id"] = data["entity_id"]
                data.update(owner)
            _finalize_candidate_fields(data, system=system, identifier=identifier)
            candidates.setdefault(current, data)
        if not candidates:
            return {**nil, "reason": "no_supported_match" if not ids else "conflicting_or_retired"}
        # MHER homonym guard: >= 2 distinct active entities sharing exact name without
        # disambiguating context ALWAYS return AMBIGUOUS (never auto-promoted via authority prior).
        if len(candidates) > 1:
            ordered = list(candidates.values())
            if self._is_v2:
                ordered.sort(key=lambda c: (-float(c.get("authority_rank", 0.0)), c["current_entity_id"]))
            return {
                "verdict": "AMBIGUOUS",
                "entity_id": None,
                "candidate_count": len(ordered),
                "candidates": ordered[:limit],
            }
        return {
            "verdict": "MATCH",
            "confidence": "exact_identifier" if ids else "unique_supported_name",
            **next(iter(candidates.values())),
        }

    def search(
        self,
        query_text: str,
        *,
        entity_kind: str | None = None,
        state: str | None = None,
        as_of_date: str | None = None,
        role: str | None = None,
        limit: int = 10,
        timeout: float = 1.0,
        beta: float = 0.25,
        ood_raw_bm25_max: float = -0.5,
    ) -> dict[str, Any]:
        """Ranked entity search: Stage-0 exact pinned above exact-token-first BM25 + authority prior.

        OOD abstention is thresholded strictly on unmodified `raw_bm25` (before adding `beta * authority_rank`)
        and token coverage. Never mutates emitted `raw_bm25`.
        """
        if (
            entity_kind not in (None, "organization", "person", "gov_unit")
            or not isinstance(limit, int)
            or isinstance(limit, bool)
            or not 1 <= limit <= _SEARCH_MAX_LIMIT
        ):
            raise ValueError("Invalid entity_kind or limit")
        for value, size in ((query_text, 256), (role, 64), (state, 2)):
            if value is not None and (not isinstance(value, str) or not value.strip() or len(value) > size or "\0" in value):
                raise ValueError("Invalid resolver search input")
        if not isinstance(query_text, str):
            raise ValueError("query_text must be a non-empty string")
        if not isinstance(beta, (int, float)) or isinstance(beta, bool) or not math.isfinite(beta) or beta < 0.0:
            raise ValueError("beta must be a finite non-negative number")
        if (
            not isinstance(ood_raw_bm25_max, (int, float))
            or isinstance(ood_raw_bm25_max, bool)
            or not math.isfinite(ood_raw_bm25_max)
            or ood_raw_bm25_max > 0.0
        ):
            raise ValueError("ood_raw_bm25_max must be a finite number <= 0.0")
        if as_of_date is not None and date.fromisoformat(as_of_date) != self.as_of:
            raise ValueError(f"Snapshot only covers {self.as_of.isoformat()}")
        deadline = time.monotonic() + timeout
        if timeout <= 0 or not self._lock.acquire(timeout=timeout):
            raise TimeoutError("Resolver deadline exceeded")
        try:
            self._check()
            self._con.set_progress_handler(lambda: int(time.monotonic() >= deadline), _PROGRESS_HANDLER_OPS)
            try:
                result = self._search_impl(
                    query_text,
                    entity_kind=entity_kind,
                    state=state,
                    role=role,
                    limit=limit,
                    beta=float(beta),
                    ood_raw_bm25_max=float(ood_raw_bm25_max),
                )
            except sqlite3.OperationalError as exc:
                if exc.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT:
                    raise TimeoutError("Resolver deadline exceeded") from exc
                raise
            finally:
                self._con.set_progress_handler(None, 0)
            self._check()
            if time.monotonic() >= deadline:
                raise TimeoutError("Resolver deadline exceeded")
            return {"release_id": self.release_id, "as_of_date": self.as_of.isoformat(), **result}
        finally:
            self._lock.release()

    def _search_impl(
        self,
        query_text: str,
        *,
        entity_kind: str | None,
        state: str | None,
        role: str | None,
        limit: int,
        beta: float,
        ood_raw_bm25_max: float,
    ) -> dict[str, Any]:
        key = label_key(query_text)
        if not key:
            return {"verdict": "ABSTAIN", "reason": "empty_name", "ambiguous": False, "results": []}

        query_ending = _extract_legal_ending(key)
        oversample = min(200, max(limit * 4, 32))

        # --- Stage 0: Exact label match (plus gov_unit exact when entity_kind is None) & PersonMentionIndex ---
        # Dead-End #26 (Pre-Withholding Invariant): probe unfiltered exact org/gov_unit presence first so
        # a caller filter (e.g. state/role) that withholds an exact match never silently falls through
        # into unrelated fuzzy BM25 results (even when >= 2 homonyms exist).
        unfiltered_exact_exists = False
        if (state is not None or role is not None) and entity_kind in (None, "organization", "gov_unit"):
            unfiltered_exact_exists = self._has_unfiltered_exact_label(key, entity_kind=entity_kind)

        stage0_raw, stage0_overflow = self._fetch_stage0_exact_rows(
            query_text,
            key,
            kind=entity_kind,
            state=state,
            role=role,
            max_hits=oversample,
            truncate_on_overflow=True,
        )
        if entity_kind is None:
            gov_raw, gov_overflow = self._fetch_stage0_exact_rows(
                query_text,
                key,
                kind="gov_unit",
                state=state,
                role=role,
                max_hits=oversample,
                truncate_on_overflow=True,
            )
            stage0_raw.extend(gov_raw)
            stage0_overflow = stage0_overflow or gov_overflow

        by_current: dict[str, dict[str, Any]] = {}
        stage0_exact_ids: set[str] = set()

        for row in sorted(
            stage0_raw,
            key=lambda r: (
                r["entity_id"] != r["current_entity_id"],
                r["entity_id"],
                r.get("label") or "",
            ),
        ):
            data = dict(row)
            data.pop("chambers", None)
            current = data["current_entity_id"]
            if current is None or current in by_current:
                continue
            if current != data["entity_id"]:
                owner = self._fetch_active_owner(current, kind=entity_kind, state=state, role=role)
                if owner is None:
                    continue
                data["matched_entity_id"] = data["entity_id"]
                data.update(owner)
            auth = float(data.get("authority_rank", 0.0))
            matched_lbl_key = label_key(data.get("label") or data["canonical_name"])
            is_exact_stage = data["entity_kind"] != "person" or matched_lbl_key == key
            stage = "exact" if is_exact_stage else "person_mention"
            _finalize_candidate_fields(data, system=None, identifier=None)
            data["authority_rank"] = auth
            data["match_stage"] = stage
            data["raw_bm25"] = None
            data["combined_score"] = float(beta * auth)
            by_current[current] = data
            if stage == "exact":
                stage0_exact_ids.add(current)

        # If an exact org match exists in the pack but was withheld by caller filters (state/role),
        # do NOT fall through to fuzzy BM25 over unrelated entities.
        if unfiltered_exact_exists and not by_current:
            return {"verdict": "ABSTAIN", "reason": "no_supported_match", "ambiguous": False, "results": []}

        # --- Stage 1: Cached-DF Exact Okapi BM25 Org + Alias Search (v2 only) ---
        # Short-circuit immediately when Stage-0 already filled `limit` OR found an exact hit on a >=3-token query
        # (cuts Stage-0 search() latency from ~41ms to ~0.013ms with zero Recall@10 regression!).
        tokens = list(dict.fromkeys(tok for tok in key.split() if tok))
        stage0_short_circuit = len(by_current) >= limit or (len(stage0_exact_ids) >= 1 and len(tokens) >= 3)
        if self._is_v2 and entity_kind in (None, "organization") and not stage0_short_circuit:
            self._search_org_bm25(
                tokens=tokens,
                query_ending=query_ending,
                state=state,
                role=role,
                limit=limit,
                oversample=oversample,
                beta=beta,
                ood_raw_bm25_max=ood_raw_bm25_max,
                by_current=by_current,
            )

        if not by_current:
            return {"verdict": "ABSTAIN", "reason": "no_supported_match", "ambiguous": False, "results": []}

        _STAGE_TIER = {
            "exact": 0,
            "person_mention": 1,
            "bm25_and": 2,
            "bm25_partial": 3,
            "bm25_prefix": 4,
        }
        ordered = sorted(
            by_current.values(),
            key=lambda c: (
                _STAGE_TIER[c["match_stage"]],
                -float(c["combined_score"]),
                float(c["raw_bm25"]) if c["raw_bm25"] is not None else 0.0,
                c["current_entity_id"],
            ),
        )

        # MHER homonym ambiguity flag: True when Stage 0 overflowed, >= 2 active Stage-0 exact hits collide,
        # or top candidates share the exact same normalized matched surface name (canonical or DBA alias).
        ambiguous = stage0_overflow or len(stage0_exact_ids) >= 2
        if not ambiguous and len(ordered) >= 2:
            if ordered[0]["match_stage"] == ordered[1]["match_stage"]:
                surf0 = label_key(ordered[0].get("matched_label") or ordered[0]["canonical_name"])
                surf1 = label_key(ordered[1].get("matched_label") or ordered[1]["canonical_name"])
                if surf0 == surf1:
                    ambiguous = True

        return {
            "verdict": "AMBIGUOUS" if ambiguous else "MATCH",
            "ambiguous": ambiguous,
            "result_count": len(ordered),
            "results": ordered[:limit],
        }

    def _get_term_dfs(self, tokens: Sequence[str]) -> dict[str, int]:
        """Return document frequencies from build-time `term_df` (`df=1` default for absent rare terms)."""
        missing = list(dict.fromkeys(t for t in tokens if t not in self._term_df_cache))
        if missing:
            found: dict[str, int] = {}
            for i in range(0, len(missing), 900):
                chunk = missing[i : i + 900]
                marks = ",".join("?" for _ in chunk)
                for term, df_val in self._con.execute(
                    f"SELECT term, df FROM term_df WHERE term IN ({marks})",
                    chunk,
                ).fetchall():
                    found[term] = int(df_val)
            if len(self._term_df_cache) + len(missing) > _TERM_DF_CACHE_MAX:
                self._term_df_cache.clear()
            for t in missing:
                self._term_df_cache[t] = found.get(t, 1)
        return {t: self._term_df_cache[t] for t in tokens}

    def _compute_okapi_bm25(
        self,
        query_tokens: Sequence[str],
        doc_key: str,
        term_dfs: Mapping[str, int],
        *,
        use_prefix: bool = False,
        k1: float = 1.2,
        b: float = 0.75,
    ) -> float:
        """Exact Okapi BM25 score (negative value; more negative = stronger match)."""
        doc_toks = doc_key.split()
        dl = len(doc_toks)
        if dl == 0 or self._org_doc_count <= 0:
            return 0.0
        n_docs = self._org_doc_count
        avgdl = self._org_avgdl
        norm = k1 * (1.0 - b + b * (dl / avgdl))
        k1_plus_1 = k1 + 1.0
        score = 0.0
        if not use_prefix:
            for qt in query_tokens:
                tf = doc_toks.count(qt)
                if tf == 0:
                    continue
                df = term_dfs.get(qt, 1)
                idf = math.log(max(1e-6, (n_docs - df + 0.5) / (df + 0.5)) + 1.0)
                score -= idf * ((tf * k1_plus_1) / (tf + norm))
        else:
            for qt in query_tokens:
                hits = [dt for dt in doc_toks if dt.startswith(qt)]
                if not hits:
                    continue
                tf = len(hits)
                df = max(term_dfs.get(dt, 1) for dt in hits)
                idf = math.log(max(1e-6, (n_docs - df + 0.5) / (df + 0.5)) + 1.0)
                score -= idf * ((tf * k1_plus_1) / (tf + norm))
        return score

    def _search_org_bm25(
        self,
        *,
        tokens: list[str],
        query_ending: str | None,
        state: str | None,
        role: str | None,
        limit: int,
        oversample: int,
        beta: float,
        ood_raw_bm25_max: float,
        by_current: dict[str, dict[str, Any]],
    ) -> None:
        org_kind_id = self._kind_to_id.get("organization")
        if org_kind_id is None or not tokens or self._org_doc_count <= 0:
            return

        filter_parts: list[str] = []
        filter_bindings: list[Any] = []
        if state is not None:
            filter_parts.append("e.state = ?")
            filter_bindings.append(state.upper())
        if role is not None:
            role_id = self._role_to_id.get(role)
            if role_id is None:
                return
            filter_parts.append("e.role_id = ?")
            filter_bindings.append(role_id)
        has_filters = bool(filter_parts)
        cap = _BM25_FILTERED_CAP if has_filters else _BM25_UNFILTERED_CAP
        alias_cap = _BM25_ALIAS_FILTERED_CAP if has_filters else _BM25_ALIAS_UNFILTERED_CAP

        n_tokens = len(tokens)
        token_set = set(tokens)
        term_dfs = self._get_term_dfs(tokens)

        # Precompute Okapi BM25 constants & per-query-token IDFs once per search().
        n_docs = self._org_doc_count
        avgdl = self._org_avgdl
        k1 = 1.2
        k1_plus_1 = k1 + 1.0
        b = 0.75
        base_norm = k1 * (1.0 - b)
        len_scale = (k1 * b) / avgdl
        query_idfs: tuple[tuple[str, float], ...] = tuple(
            (
                qt,
                math.log(max(1e-6, (n_docs - term_dfs.get(qt, 1) + 0.5) / (term_dfs.get(qt, 1) + 0.5)) + 1.0),
            )
            for qt in tokens
        )
        defer_df_threshold = max(_BM25_DEFER_MIN_DF, int(_BM25_DEFER_FRACTION * n_docs))

        # Lightweight tuple cursor avoids allocating sqlite3.Row + 10 columns for discarded candidates.
        # Unfiltered path pushes LIMIT inside the FTS5 subquery (sub-4ms p99); filtered path applies
        # LIMIT after state/role filtering so small states/roles are never starved by high-authority peers.
        cur = self._con.cursor()
        cur.row_factory = None
        if has_filters:
            filter_and = " AND ".join(filter_parts)
            canon_sql = (
                "SELECT e.rowid, e.name, e.authority_count "
                "FROM org_name "
                "JOIN entity e ON e.rowid = org_name.rowid "
                f"WHERE org_name MATCH ? AND {filter_and} "
                "LIMIT ?"
            )
            alias_sql = (
                "SELECT m.owner, m.label, e.authority_count "
                "FROM org_alias_name "
                "JOIN org_alias_map m ON m.rowid = org_alias_name.rowid "
                "JOIN entity e ON e.rowid = m.owner "
                f"WHERE org_alias_name MATCH ? AND {filter_and} "
                "LIMIT ?"
            )
        else:
            canon_sql = (
                "SELECT e.rowid, e.name, e.authority_count "
                "FROM (SELECT rowid AS f_rowid FROM org_name WHERE org_name MATCH ? LIMIT ?) t "
                "JOIN entity e ON e.rowid = t.f_rowid"
            )
            alias_sql = (
                "SELECT m.owner, m.label, e.authority_count "
                "FROM (SELECT rowid AS a_rowid FROM org_alias_name WHERE org_alias_name MATCH ? LIMIT ?) t "
                "JOIN org_alias_map m ON m.rowid = t.a_rowid "
                "JOIN entity e ON e.rowid = m.owner"
            )

        def _fetch_fts_candidates(expr: str) -> tuple[list[tuple[int, str, int]], list[tuple[int, str, int]]]:
            canon_params = [expr, *filter_bindings, cap] if has_filters else [expr, cap]
            alias_params = [expr, *filter_bindings, alias_cap] if has_filters else [expr, alias_cap]
            try:
                c_rows = cur.execute(canon_sql, canon_params).fetchall()
                a_rows = cur.execute(alias_sql, alias_params).fetchall()
            except sqlite3.OperationalError as exc:
                if _is_fts5_phrase_error(exc):
                    return [], []
                raise
            return c_rows, a_rows

        def _hydrate_winners(
            winners: list[tuple[int, float, str | None, str]],
        ) -> list[tuple[sqlite3.Row, float, str | None, str]]:
            if not winners:
                return []
            owner_ids = [w[0] for w in winners]
            marks = ",".join("?" for _ in owner_ids)
            by_rowid = {
                int(r["owner_rowid"]): r
                for r in self._con.execute(
                    f"SELECT {_V2_FIELDS} FROM entity e WHERE e.rowid IN ({marks})",
                    owner_ids,
                ).fetchall()
            }
            return [
                (by_rowid[oid], raw_bm25, alias_label, doc_key)
                for oid, raw_bm25, alias_label, doc_key in winners
                if oid in by_rowid
            ]

        def _score_candidates(
            canon_rows: list[tuple[int, str, int]],
            alias_rows: list[tuple[int, str, int]],
            *,
            required_deferred: tuple[str, ...] = (),
            require_min_tokens: int | None = None,
            use_prefix: bool = False,
        ) -> dict[int, tuple[int, float, str | None, str, float]]:
            score_dfs = term_dfs
            if use_prefix:
                prefix_doc_toks: set[str] = set()
                for _, cname, _ in canon_rows:
                    for dt in label_key(cname).split():
                        if any(dt.startswith(qt) for qt in tokens):
                            prefix_doc_toks.add(dt)
                for _, albl, _ in alias_rows:
                    for dt in label_key(albl).split():
                        if any(dt.startswith(qt) for qt in tokens):
                            prefix_doc_toks.add(dt)
                if prefix_doc_toks:
                    score_dfs = self._get_term_dfs(sorted(prefix_doc_toks))

            best_by_owner: dict[int, tuple[int, float, str | None, str, float]] = {}

            def _consider(owner_id: int, doc_text: str, auth_count: int, alias_label: str | None) -> None:
                doc_key = label_key(doc_text)
                if not doc_key:
                    return
                doc_toks = doc_key.split()
                dl = len(doc_toks)
                if dl == 0:
                    return
                if required_deferred:
                    for dt in required_deferred:
                        if dt not in doc_toks:
                            return
                if require_min_tokens is not None:
                    if len(token_set.intersection(doc_toks)) < require_min_tokens:
                        return
                if not use_prefix:
                    norm = base_norm + len_scale * dl
                    raw_bm25 = 0.0
                    for qt, idf in query_idfs:
                        tf = doc_toks.count(qt)
                        if tf:
                            raw_bm25 -= idf * ((tf * k1_plus_1) / (tf + norm))
                else:
                    raw_bm25 = self._compute_okapi_bm25(tokens, doc_key, score_dfs, use_prefix=True)
                # Dead-End #31: OOD abstention thresholded strictly on UNMODIFIED raw_bm25
                # BEFORE adding beta * authority_rank!
                if not math.isfinite(raw_bm25) or raw_bm25 >= 0.0 or raw_bm25 > ood_raw_bm25_max:
                    return
                if query_ending is not None:
                    matched_ending = _extract_legal_ending(doc_key)
                    if matched_ending is not None and matched_ending != query_ending:
                        return
                auth = math.log1p(auth_count if auth_count > 0 else 0)
                combined = (-raw_bm25) + beta * auth
                prev = best_by_owner.get(owner_id)
                if prev is None or (
                    raw_bm25 < prev[1]
                    or (raw_bm25 == prev[1] and alias_label is None and prev[2] is not None)
                    or (
                        raw_bm25 == prev[1]
                        and alias_label is not None
                        and prev[2] is not None
                        and alias_label < prev[2]
                    )
                ):
                    best_by_owner[owner_id] = (owner_id, raw_bm25, alias_label, doc_key, combined)

            for oid, cname, auth_cnt in canon_rows:
                _consider(oid, cname, auth_cnt, None)
            for oid, albl, auth_cnt in alias_rows:
                _consider(oid, albl, auth_cnt, albl)
            return best_by_owner

        def _exec_and_match(
            m_toks: Sequence[str],
            *,
            use_prefix: bool = False,
        ) -> list[tuple[sqlite3.Row, float, str | None, str]]:
            """Run bounded unordered FTS5 AND on org_name + org_alias_name, deferring ultra-high-DF
            tokens (e.g. 'llc', 'inc', 'of', 'and') from SQLite's linear posting scan to exact Python checks."""
            if not has_filters and not use_prefix and len(m_toks) >= 2:
                low_df = [t for t in m_toks if term_dfs.get(t, 1) < defer_df_threshold]
                deferred = tuple(t for t in m_toks if term_dfs.get(t, 1) >= defer_df_threshold)
                can_defer = bool(deferred) and (
                    len(low_df) >= 2
                    or (len(low_df) == 1 and term_dfs.get(low_df[0], 1) <= _BM25_DEFER_SINGLE_MAX_DF)
                )
            else:
                low_df = list(m_toks)
                deferred = ()
                can_defer = False

            if can_defer:
                slim_expr = " AND ".join(_fts_quote_token(t) for t in low_df)
                canon_rows, alias_rows = _fetch_fts_candidates(slim_expr)
                best_by_owner = _score_candidates(canon_rows, alias_rows, required_deferred=deferred)
                # Safety fallback: only if the selective query saturated `cap` and filtered down below `limit`,
                # run the full AND expression so high-DF suffix queries never starve.
                if (len(canon_rows) >= cap or len(alias_rows) >= alias_cap) and len(best_by_owner) < limit:
                    full_expr = " AND ".join(_fts_quote_token(t) for t in m_toks)
                    canon_full, alias_full = _fetch_fts_candidates(full_expr)
                    extra = _score_candidates(canon_full, alias_full)
                    for oid, item in extra.items():
                        prev = best_by_owner.get(oid)
                        if prev is None or item[1] < prev[1]:
                            best_by_owner[oid] = item
            else:
                q_terms = [f"{_fts_quote_token(t)}*" if use_prefix else _fts_quote_token(t) for t in m_toks]
                expr = " AND ".join(q_terms)
                canon_rows, alias_rows = _fetch_fts_candidates(expr)
                if not canon_rows and not alias_rows:
                    return []
                best_by_owner = _score_candidates(canon_rows, alias_rows, use_prefix=use_prefix)

            if not best_by_owner:
                return []
            ranked = sorted(best_by_owner.values(), key=lambda item: (-item[4], item[1], item[0]))
            return _hydrate_winners([(oid, s, lbl, dk) for oid, s, lbl, dk, _ in ranked[:oversample]])

        def _exec_or_match(
            expr: str, *, require_min_tokens: int | None = None
        ) -> list[tuple[sqlite3.Row, float, str | None, str]]:
            canon_rows, alias_rows = _fetch_fts_candidates(expr)
            if not canon_rows and not alias_rows:
                return []
            best_by_owner = _score_candidates(
                canon_rows, alias_rows, require_min_tokens=require_min_tokens
            )
            if not best_by_owner:
                return []
            ranked = sorted(best_by_owner.values(), key=lambda item: (-item[4], item[1], item[0]))
            return _hydrate_winners([(oid, s, lbl, dk) for oid, s, lbl, dk, _ in ranked[:oversample]])

        def _admit_scored(
            scored_rows: list[tuple[sqlite3.Row, float, str | None, str]],
            stage: str,
            *,
            require_min_name_tokens: int | None = None,
        ) -> int:
            added = 0
            for row, raw_bm25, alias_label, matched_name_key in scored_rows:
                if raw_bm25 >= 0.0 or raw_bm25 > ood_raw_bm25_max:
                    continue

                data = self._hydrate_v2_entity(row)
                current = data["current_entity_id"]
                if current is None or current in by_current:
                    continue

                # Follow redirect to active owner if matched on a merged/retired org record.
                if current != data["entity_id"]:
                    owner = self._fetch_active_owner(current, kind="organization", state=state, role=role)
                    if owner is None:
                        continue
                    data["matched_entity_id"] = data["entity_id"]
                    data.update(owner)

                cand_key = label_key(data["canonical_name"])
                # Legal-Form Conflict Guard: never match a conflicting explicit legal form.
                if query_ending is not None:
                    matched_ending = _extract_legal_ending(matched_name_key)
                    if matched_ending is not None and matched_ending != query_ending:
                        continue
                    if matched_ending is None:
                        cand_ending = _extract_legal_ending(cand_key)
                        if cand_ending is not None and cand_ending != query_ending:
                            continue

                if require_min_name_tokens is not None:
                    # Enforce min-should-match strictly on the SINGLE matched surface field (never cross-field union).
                    if len(token_set.intersection(matched_name_key.split())) < require_min_name_tokens:
                        continue

                auth = float(data["authority_rank"])
                combined = float((-raw_bm25) + beta * auth)
                _finalize_candidate_fields(data, system=None, identifier=None)
                data["authority_rank"] = auth
                data["match_stage"] = stage
                data["raw_bm25"] = raw_bm25  # strictly unmodified!
                data["combined_score"] = combined
                if alias_label is not None:
                    data["matched_label"] = alias_label
                by_current[current] = data
                added += 1
            return added

        try:
            # Stage 1a: Exact-token AND BM25 over org_name + org_alias_name.
            stage1a_scored = _exec_and_match(tokens)
            stage1a_owners = {int(r["owner_rowid"]) for r, _, _, _ in stage1a_scored}
            stage1a_added = _admit_scored(stage1a_scored, "bm25_and")

            # Stage 1b: Partial min-should-match >= ceil(0.75 * n) ONLY for n >= 4 when Stage-1a found 0 hits
            # and Stage-0 did not already fill `limit`.
            if stage1a_added == 0 and len(by_current) < limit and n_tokens >= 4:
                min_req = math.ceil(0.75 * n_tokens)
                if n_tokens <= 7:
                    best_partial: dict[int, tuple[sqlite3.Row, float, str | None, str, float]] = {}
                    for comb in combinations(tokens, min_req):
                        if all(t in _HIGH_DF_STOP_TOKENS for t in comb):
                            continue
                        for row, raw_bm25, alias_label, doc_key in _exec_and_match(comb):
                            owner_id = int(row["owner_rowid"])
                            if owner_id in stage1a_owners:
                                continue
                            auth = math.log1p(max(0, int(row["authority_count"])))
                            combined = (-raw_bm25) + beta * auth
                            prev = best_partial.get(owner_id)
                            if prev is None or raw_bm25 < prev[1]:
                                best_partial[owner_id] = (row, raw_bm25, alias_label, doc_key, combined)
                    if best_partial:
                        ordered_partial = sorted(
                            best_partial.values(),
                            key=lambda item: (-item[4], item[1], int(item[0]["owner_rowid"])),
                        )
                        _admit_scored(
                            [(r, s, lbl, dk) for r, s, lbl, dk, _ in ordered_partial[:oversample]],
                            "bm25_partial",
                        )
                else:
                    # Pigeonhole Principle: any doc matching >= min_req of n tokens misses at most k = n - min_req
                    # tokens, so it MUST contain at least one of the (k + 1) rarest query tokens!
                    k_miss = n_tokens - min_req
                    rarest = sorted(tokens, key=lambda t: (term_dfs.get(t, 1), t))[: k_miss + 1]
                    if rarest and not all(t in _HIGH_DF_STOP_TOKENS for t in rarest):
                        or_expr = " OR ".join(_fts_quote_token(t) for t in rarest)
                        _admit_scored(
                            _exec_or_match(or_expr, require_min_tokens=min_req),
                            "bm25_partial",
                            require_min_name_tokens=min_req,
                        )

            # Stage 1c: Prefix AND fallback (`"t1"* AND "t2"*`) ONLY if Stage 0 + 1a + 1b yielded 0 hits
            # and every token is >= 4 chars (prevents 3-char "law*"/"med*" prefix storms and keeps OOD at 0 FPs).
            if (
                not by_current
                and 1 <= n_tokens <= 4
                and all(len(t) >= 4 for t in tokens)
                and not all(t in _HIGH_DF_STOP_TOKENS for t in tokens)
            ):
                _admit_scored(_exec_and_match(tokens, use_prefix=True), "bm25_prefix")
        finally:
            cur.close()


def _finalize_candidate_fields(
    data: dict[str, Any], *, system: str | None, identifier: str | None
) -> None:
    data["current_successor_entity_ids"] = (data.pop("successors") or "").split()
    if data["entity_kind"] == "organization":
        data["org_kind"] = data.pop("role")
    elif data["entity_kind"] == "gov_unit":
        data["unit_kind"] = data.pop("role")
    if system:
        data.update(source_system=system, source_identifier=identifier)


def _person_fts_expr(text: str) -> str | None:
    name = persons.normalize_person_name(text)
    if not (name.first and name.last and not name.is_initial_only_given and not name.is_non_person):
        return None
    variants = {name.first, *persons.canonical_given_names(name.first), *persons.nicknames_for(name.first)}
    terms = [normalize_name(x) for x in sorted(variants)]
    terms = [x for x in terms if x and " " not in x]
    surname = normalize_name(name.last).split()
    if not (terms and surname):
        return None
    return (
        "("
        + " OR ".join(_fts_quote_token(t) for t in terms)
        + ") AND "
        + " AND ".join(_fts_quote_token(t) for t in surname)
    )


def _roles(row: Mapping[str, Any]) -> tuple[str, ...]:
    roles = [row["role"]]
    if row["role"] == "legislator":
        schemes = (row["chambers"] or "").split(",")
        if "lis" in schemes:
            roles.append("sen")
        if "house_history" in schemes:
            roles.append("rep")
    return tuple(roles)


def _resolve_people(text: str, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not rows:
        return []
    by_owner: dict[str, list[dict[str, Any]]] = defaultdict(list)
    query = persons.normalize_person_name(text)
    for row in rows:
        label = persons.normalize_person_name(row["label"])
        # The roster permits missing middle/suffix data. For an open query, require actual
        # supporting evidence when callers supply either qualifier.
        if (query.middle and not label.middle) or (query.suffix and query.suffix != label.suffix):
            continue
        by_owner[row["entity_id"]].append(row)
    if not by_owner:
        return []
    roster = persons.PersonMentionIndex([
        persons.PersonRosterEntry(
            entity_id=eid,
            full_name=items[0]["canonical_name"],
            roles=_roles(items[0]),
            aliases=tuple(sorted({item["label"] for item in items})),
        )
        for eid, items in by_owner.items()
    ])
    match = roster.resolve_mention(text)
    if match.status == persons.LinkStatus.NIL:
        return []
    keep = [match.entity_id] if match.status == persons.LinkStatus.MATCHED else match.candidates
    return [
        min(by_owner[eid], key=lambda r: (label_key(r["label"]) != label_key(text), r["label"]))
        for eid in keep
    ]


def _sql_quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _has_glob_metachars(path: Path) -> bool:
    s = path.as_posix()
    return any(ch in _GLOB_METACHARS for ch in s)


def _safe_local_rel_path(root: Path, rel_str: str, *, label: str) -> Path:
    if not isinstance(rel_str, str) or not rel_str.strip():
        raise PackError(f"Invalid public path for {label}")
    rel = Path(rel_str)
    if rel.is_absolute() or ".." in rel.parts or rel.as_posix() != rel_str:
        raise PackError(f"Unsafe public path for {label}: {rel_str!r}")
    cand = root / rel
    if cand.is_symlink() or cand.resolve() != cand:
        raise PackError(f"Symlink or path escape refused for {label}: {rel_str!r}")
    if not cand.is_file():
        raise FileNotFoundError(f"Missing public table file for {label}: {cand}")
    return cand


class ParquetRing2ExactIdLookup:
    """Read-only exact-ID companion lookup over publication.v2 (or v1) Parquet shards for Ring-2 cold charters.

    Strictly external to `Resolver`'s closed `{SEAL, DATABASE}` directory.
    Verifies every accessed Parquet shard lazily against its pinned manifest SHA-256 and byte size
    (cached by `(path, _identity(path))`, re-checked on every query to defeat TOCTOU tampering).
    """

    def __init__(
        self,
        public_dir: Path,
        *,
        publication_sha256: str | None = None,
        verify_files: bool = True,
    ) -> None:
        if not isinstance(verify_files, bool):
            raise ValueError("verify_files must be a bool")
        self._root = Path(public_dir).resolve(strict=True)
        self._verify_files = verify_files
        self._verified_identities: dict[Path, tuple[int, ...]] = {}
        self._lock = threading.Lock()
        self._con: duckdb.DuckDBPyConnection | None = None

        manifest_path, manifest_bytes, manifest_sha = self._locate_manifest(publication_sha256)
        self._manifest_path = manifest_path
        self.publication_sha256 = manifest_sha
        try:
            manifest = json.loads(manifest_bytes)
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise PackError(f"Corrupt publication manifest JSON: {manifest_path.name}") from exc
        if not isinstance(manifest, Mapping):
            raise PackError(f"Corrupt publication manifest JSON: {manifest_path.name}")
        expected_schema = (
            "spicyentities.publication.v2"
            if manifest_path.name == "publication.v2.json"
            else "spicyentities.publication.v1"
        )
        schema_version = manifest.get("schemaVersion")
        if schema_version != expected_schema:
            raise PackError(
                f"Manifest {manifest_path.name} schemaVersion mismatch: got {schema_version!r}, expected {expected_schema!r}"
            )
        if not isinstance(manifest.get("privacyAudit"), Mapping) or manifest["privacyAudit"].get("passed") is not True:
            raise PackError("Expected an audited public release")
        release_id = manifest.get("releaseId")
        if not isinstance(release_id, str) or not release_id.strip():
            raise PackError("Publication manifest missing releaseId")
        self.schema_version: str = schema_version
        self.release_id: str = release_id

        raw_tables = manifest.get("tables")
        if not isinstance(raw_tables, Mapping):
            raise PackError("Publication manifest missing tables mapping")

        # Parse and unconditionally validate table part metadata for required + optional lookup tables.
        # Each part tuple is (path, expected_bytes, expected_sha256, partition_values).
        self._table_parts: dict[str, list[tuple[Path, int, str, dict[str, str]]]] = {}
        wanted = ("organizations", "people", "entity_resolution", "entity_identifiers")
        optional = ("government_units", "government_unit_codes")
        for name in wanted + optional:
            if name not in raw_tables:
                if name in wanted:
                    raise PackError(f"Publication manifest missing required table: {name}")
                continue
            entry = raw_tables[name]
            if not isinstance(entry, Mapping) or entry.get("audience") != "publishable":
                raise PackError(f"Invalid or non-publishable table entry: {name}")
            parts: list[tuple[Path, int, str, dict[str, str]]] = []
            if schema_version == "spicyentities.publication.v2":
                raw_parts = entry.get("parts")
                if not isinstance(raw_parts, list) or not raw_parts:
                    raise PackError(f"Publication v2 table {name!r} missing parts[]")
                for idx, part in enumerate(raw_parts):
                    if not isinstance(part, Mapping):
                        raise PackError(f"Invalid part metadata for {name}.parts[{idx}]")
                    p_bytes = part.get("bytes")
                    p_sha = part.get("sha256")
                    if (
                        not isinstance(p_bytes, int)
                        or isinstance(p_bytes, bool)
                        or p_bytes <= 0
                        or not isinstance(p_sha, str)
                        or not _HEX64_RE.fullmatch(p_sha)
                    ):
                        raise PackError(f"Invalid bytes/sha256 metadata for {name}.parts[{idx}]")
                    p_path = _safe_local_rel_path(self._root, part.get("path"), label=f"{name}.parts[{idx}]")
                    raw_pvals = part.get("partitionValues")
                    if raw_pvals is not None and not isinstance(raw_pvals, Mapping):
                        raise PackError(f"Invalid partitionValues for {name}.parts[{idx}]")
                    pvals = {str(k): str(v) for k, v in (raw_pvals or {}).items()}
                    parts.append((p_path, p_bytes, p_sha, pvals))
            else:
                p_bytes = entry.get("bytes")
                p_sha = entry.get("sha256")
                if (
                    not isinstance(p_bytes, int)
                    or isinstance(p_bytes, bool)
                    or p_bytes <= 0
                    or not isinstance(p_sha, str)
                    or not _HEX64_RE.fullmatch(p_sha)
                ):
                    raise PackError(f"Invalid bytes/sha256 metadata for {name}")
                p_path = _safe_local_rel_path(self._root, entry.get("path"), label=name)
                parts.append((p_path, p_bytes, p_sha, {}))
            self._table_parts[name] = parts

        self.as_of: date = self._read_as_of()

    def _locate_manifest(self, expected_sha256: str | None) -> tuple[Path, bytes, str]:
        candidates = [self._root / "publication.v2.json", self._root / "publication.v1.json"]
        existing: list[tuple[Path, bytes, str]] = []
        for cand in candidates:
            if not cand.exists() and not cand.is_symlink():
                continue
            if cand.is_symlink() or cand.resolve() != cand:
                raise PackError(f"Symlink or path escape refused for manifest: {cand}")
            data = cand.read_bytes()
            sha = hashlib.sha256(data).hexdigest()
            if expected_sha256 is not None and sha == expected_sha256:
                return cand, data, sha
            existing.append((cand, data, sha))
        if expected_sha256 is not None:
            raise PackError("Unexpected publication digest")
        if not existing:
            raise FileNotFoundError(f"No publication.v2.json or publication.v1.json in {self._root}")
        return existing[0]

    def _ensure_con(self) -> duckdb.DuckDBPyConnection:
        if self._con is None:
            import duckdb

            con = duckdb.connect(":memory:", config={"threads": 1})
            self._con = con
        return self._con

    def _verify_part_unlocked(self, p_path: Path, expected_bytes: int, expected_sha: str) -> Path:
        """Lazily verify a Parquet shard against pinned size/sha256, caching by file identity (TOCTOU-safe)."""
        if p_path.is_symlink() or p_path.resolve() != p_path:
            raise PackError(f"Symlink or path escape refused for {p_path.name}")
        if not self._verify_files:
            return p_path
        ident = _identity(p_path)
        if self._verified_identities.get(p_path) == ident:
            return p_path
        if p_path.stat().st_size != expected_bytes or digest(p_path) != expected_sha:
            raise PackError(f"Checksum mismatch for {p_path.name}")
        if _identity(p_path) != ident:
            raise PackError(f"File changed during verification: {p_path.name}")
        self._verified_identities[p_path] = ident
        return p_path

    def _parquet_relation_sql(
        self, con: duckdb.DuckDBPyConnection, reg_name: str, paths: list[Path]
    ) -> str:
        if any(_has_glob_metachars(p) for p in paths):
            import pyarrow.dataset as ds

            con.register(reg_name, ds.dataset([p.as_posix() for p in paths], format="parquet"))
            return reg_name
        if len(paths) == 1:
            return f"read_parquet({_sql_quote(paths[0].as_posix())})"
        quoted = ", ".join(_sql_quote(p.as_posix()) for p in paths)
        return f"read_parquet([{quoted}], union_by_name=true)"

    def _read_as_of(self) -> date:
        with self._lock:
            con = self._ensure_con()
            er_paths = self._select_parts("entity_resolution")
            src = self._parquet_relation_sql(con, "__r2_er_asof", er_paths)
            dates = con.execute(f"SELECT DISTINCT as_of FROM {src}").fetchall()
            if len(dates) != 1 or not isinstance(dates[0][0], date):
                raise PackError("Expected one release date in entity_resolution")
            return dates[0][0]

    def _select_parts(self, table: str, *, entity_kind: str | None = None) -> list[Path]:
        parts = self._table_parts.get(table, [])
        selected: list[Path] = []
        for p_path, p_bytes, p_sha, pvals in parts:
            if entity_kind is not None and pvals.get("entity_kind") not in (None, entity_kind):
                continue
            selected.append(self._verify_part_unlocked(p_path, p_bytes, p_sha))
        return selected

    def close(self) -> None:
        with self._lock:
            if self._con is not None:
                self._con.close()
                self._con = None

    def __enter__(self) -> ParquetRing2ExactIdLookup:
        return self

    def __exit__(self, *args) -> None:
        self.close()

    def resolve_exact_id(
        self,
        *,
        source_system: str,
        source_identifier: str,
        entity_kind: str | None = None,
        state: str | None = None,
        role: str | None = None,
        as_of_date: str | None = None,
        limit: int = 5,
    ) -> dict[str, Any]:
        """Resolve an exact source identifier (or entity_id) directly against pinned Parquet shards."""
        if (
            entity_kind not in (None, "organization", "person", "gov_unit")
            or not isinstance(limit, int)
            or isinstance(limit, bool)
            or not 1 <= limit <= 25
        ):
            raise ValueError("Invalid entity_kind or limit")
        for value, size in ((source_identifier, 256), (source_system, 64), (role, 64), (state, 2)):
            if value is not None and (not isinstance(value, str) or not value.strip() or len(value) > size or "\0" in value):
                raise ValueError("Invalid ring-2 lookup input")
        if as_of_date is not None and date.fromisoformat(as_of_date) != self.as_of:
            raise ValueError(f"Snapshot only covers {self.as_of.isoformat()}")

        base = {"release_id": self.release_id, "as_of_date": self.as_of.isoformat()}
        nil = {**base, "verdict": "ABSTAIN", "entity_id": None}
        if source_system in MENTION_SYSTEMS:
            return {**nil, "reason": "mention_key_not_assignable"}

        with self._lock:
            con = self._ensure_con()
            matches = self._query_matches(
                con,
                source_system=source_system,
                source_identifier=source_identifier,
                entity_kind=entity_kind,
                state=state.upper() if state else None,
                role=role,
            )

        if matches is None:
            return {**nil, "reason": "too_many_candidates"}
        if not matches:
            return {**nil, "reason": "no_current_identifier"}

        candidates: dict[str, dict[str, Any]] = {}
        for row in sorted(
            matches,
            key=lambda r: (r["entity_id"] != r["current_entity_id"], r["entity_id"]),
        ):
            current = row["current_entity_id"]
            if current is None or current in candidates:
                continue
            data = dict(row)
            _finalize_candidate_fields(data, system=source_system, identifier=source_identifier)
            data["ring"] = 2
            candidates[current] = data

        if not candidates:
            return {**nil, "reason": "conflicting_or_retired"}
        if len(candidates) > 1:
            return {
                **base,
                "verdict": "AMBIGUOUS",
                "entity_id": None,
                "candidate_count": len(candidates),
                "candidates": list(candidates.values())[:limit],
            }
        return {
            **base,
            "verdict": "MATCH",
            "confidence": "exact_identifier",
            **next(iter(candidates.values())),
        }

    def _query_matches(
        self,
        con: duckdb.DuckDBPyConnection,
        *,
        source_system: str,
        source_identifier: str,
        entity_kind: str | None,
        state: str | None,
        role: str | None,
    ) -> list[dict[str, Any]] | None:
        id_hits: list[tuple[str, str, str | None, str | None]] = []
        if source_system == "entity_id":
            inferred_kind = entity_kind
            if inferred_kind is None:
                if source_identifier.startswith(("org:", "ref_org:")):
                    inferred_kind = "organization"
                elif source_identifier.startswith(("person:", "ref_person:")):
                    inferred_kind = "person"
                elif source_identifier.startswith("gov_unit:"):
                    inferred_kind = "gov_unit"
            kinds_to_check = [inferred_kind] if inferred_kind is not None else ["organization", "person", "gov_unit"]
            for k in kinds_to_check:
                id_hits.append((source_identifier, k, None, None))
        else:
            if entity_kind in (None, "organization", "person"):
                ident_paths = self._select_parts("entity_identifiers", entity_kind=entity_kind)
                if ident_paths:
                    ident_src = self._parquet_relation_sql(con, "__r2_ident", ident_paths)
                    cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {ident_src}").fetchall()}
                    aud_clause = " AND audience = 'publishable'" if "audience" in cols else ""
                    kind_clause = " AND entity_kind = ?" if entity_kind is not None else ""
                    params: list[Any] = [source_system, source_identifier, self.as_of, self.as_of]
                    if entity_kind is not None:
                        params.append(entity_kind)
                    rows = con.execute(
                        f"""SELECT
                                CASE WHEN org_id IS NULL THEN person_id
                                     WHEN person_id IS NULL THEN org_id END AS eid,
                                entity_kind,
                                valid_from::VARCHAR AS vf,
                                valid_through::VARCHAR AS vt
                            FROM {ident_src}
                            WHERE source_system = ? AND source_identifier = ?
                              AND (valid_from IS NULL OR valid_from <= ?)
                              AND (valid_through IS NULL OR valid_through >= ?)
                              {aud_clause}{kind_clause}
                            LIMIT {_MAX_HITS + 1}""",
                        params,
                    ).fetchall()
                    if len(rows) > _MAX_HITS:
                        return None
                    for eid, ek, vf, vt in rows:
                        if eid is not None and ek is not None:
                            id_hits.append((eid, ek, vf, vt))
            if entity_kind in (None, "gov_unit") and "government_unit_codes" in self._table_parts:
                guc_paths = self._select_parts("government_unit_codes")
                if guc_paths:
                    guc_src = self._parquet_relation_sql(con, "__r2_guc", guc_paths)
                    cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {guc_src}").fetchall()}
                    aud_clause = " AND audience = 'publishable'" if "audience" in cols else ""
                    rows = con.execute(
                        f"""SELECT gov_unit_id, 'gov_unit', valid_from::VARCHAR, valid_through::VARCHAR
                            FROM {guc_src}
                            WHERE source_system = ? AND source_identifier = ?
                              AND (valid_from IS NULL OR valid_from <= ?)
                              AND (valid_through IS NULL OR valid_through >= ?)
                              {aud_clause}
                            LIMIT {_MAX_HITS + 1}""",
                        [source_system, source_identifier, self.as_of, self.as_of],
                    ).fetchall()
                    if len(rows) > _MAX_HITS:
                        return None
                    for eid, ek, vf, vt in rows:
                        if eid is not None:
                            id_hits.append((eid, ek, vf, vt))

        if not id_hits:
            return []
        if len(id_hits) > _MAX_HITS:
            return None

        # Hydrate entity + resolution rows for the matched (eid, kind) pairs.
        by_kind: dict[str, list[tuple[str, str | None, str | None]]] = defaultdict(list)
        for eid, ek, vf, vt in id_hits:
            by_kind[ek].append((eid, vf, vt))

        er_paths = self._select_parts("entity_resolution")
        er_src = self._parquet_relation_sql(con, "__r2_er", er_paths)
        all_eids = sorted({eid for eid, _, _, _ in id_hits})
        er_marks = ",".join("?" for _ in all_eids)
        er_map: dict[tuple[str, str], tuple[str, str, str | None]] = {}
        for eid, ek, status, cur_id, succ in con.execute(
            f"""SELECT entity_id, entity_kind, status, current_entity_id, current_successor_entity_ids
                FROM {er_src}
                WHERE entity_id IN ({er_marks}) AND audience = 'publishable'""",
            all_eids,
        ).fetchall():
            er_map[(eid, ek)] = (status, cur_id, succ)

        results: list[dict[str, Any]] = []
        table_specs = {
            "organization": ("organizations", "org_id", "org_kind", "state"),
            "person": ("people", "person_id", "primary_role", None),
            "gov_unit": ("government_units", "gov_unit_id", "unit_kind", None),
        }
        for ek, pairs in by_kind.items():
            tname, id_col, role_col, state_col = table_specs[ek]
            if tname not in self._table_parts:
                continue
            t_paths = self._select_parts(tname)
            t_src = self._parquet_relation_sql(con, f"__r2_{tname}", t_paths)
            eids = sorted({eid for eid, _, _ in pairs})
            marks = ",".join("?" for _ in eids)
            state_expr = state_col if state_col else "NULL::VARCHAR"
            entity_map: dict[str, tuple[str, str | None, str | None]] = {}
            for eid, cname, rval, sval in con.execute(
                f"""SELECT {id_col}, canonical_name, {role_col}, {state_expr}
                    FROM {t_src}
                    WHERE {id_col} IN ({marks}) AND audience = 'publishable'""",
                eids,
            ).fetchall():
                entity_map[eid] = (cname, rval, sval)

            for eid, vf, vt in pairs:
                ent = entity_map.get(eid)
                res = er_map.get((eid, ek))
                if ent is None or res is None:
                    continue
                cname, rval, sval = ent
                status, cur_id, succ = res
                if state is not None and (sval or "").upper() != state:
                    continue
                if role is not None and rval != role:
                    continue
                item: dict[str, Any] = {
                    "entity_id": eid,
                    "current_entity_id": cur_id,
                    "successors": succ,
                    "canonical_name": cname,
                    "entity_kind": ek,
                    "role": rval,
                    "state": sval,
                    "entity_status": status,
                }
                if source_system != "entity_id":
                    item["valid_from"] = vf
                    item["valid_through"] = vt
                results.append(item)
        return results
