"""Read a sealed public SpicyEntities snapshot. No SQL, paths or time travel from tool callers."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping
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
from typing import Any

import duckdb
import pyarrow.dataset as ds
import spicy_docs_persons as persons

from .guards import MENTION_SYSTEMS
from .names import NAME_RULE, normalize_name, registered_key

FORMAT_V1 = "spicyentities.resolver.v1"
FORMAT_V2 = "spicyentities.resolver.v2"
SUPPORTED_FORMATS = frozenset({FORMAT_V1, FORMAT_V2})
FORMAT = FORMAT_V2
RUNTIME = [NAME_RULE, persons.__version__, persons.nickname_table_sha256()]
DATABASE = "resolver.sqlite3"
SEAL = "resolver.json"
TENURE_NULL_SENTINEL = -1

# These are equivalent only when the query omits the legal form. Never merge two suffixes.
_ENDINGS = (" inc", " llc", " corp", " ltd", " llp")
_MAX_HITS = 64
_SEARCH_MAX_LIMIT = 100
_V1_FIELDS = (
    "e.id AS entity_id, CASE WHEN e.current='' THEN e.id ELSE e.current END AS current_entity_id, "
    "e.successors, e.name AS canonical_name, e.kind AS entity_kind, e.role, e.state, e.status AS entity_status"
)
_V2_FIELDS = (
    "e.rowid AS owner_rowid, e.id AS id_blob, e.current_id AS current_id_blob, e.successors, "
    "e.name AS canonical_name, e.kind_id, e.role_id, e.state, e.status_id, e.authority_rank"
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
        raise ValueError("Empty entity_id BLOB")
    tag = raw[0]
    if tag == _ESCAPE_TAG:
        return raw[1:].decode("utf-8")
    prefix = _TAG_TO_PREFIX.get(tag)
    if prefix is None or len(raw) != 9:
        raise ValueError(f"Corrupt packed entity_id BLOB: tag={tag}, len={len(raw)}")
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
    raise ValueError(f"Unsupported packed date value: {value!r}")


def label_key(label: str) -> str:
    return registered_key(normalize_name(label.replace("&", " and ")))


def _extract_legal_ending(key: str) -> str | None:
    for ending in _ENDINGS:
        if key.endswith(ending):
            return ending
    return None


def _fts_quote_token(token: str) -> str:
    return '"' + token.replace('"', "") + '"'


def digest(path: Path) -> str:
    with path.open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


def _identity(path: Path) -> tuple[int, ...]:
    s = path.lstat()
    if not stat.S_ISREG(s.st_mode):
        raise ValueError("Expected a regular resolver file")
    return s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns


def _validate_compressed_meta(raw: Any) -> dict[str, Any] | None:
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise ValueError("Invalid compressed metadata in resolver seal")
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
        raise ValueError("Invalid compressed metadata in resolver seal")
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
            raise ValueError("Unexpected resolver seal")
        meta = json.loads(raw)
        fmt = meta.get("format")
        if (
            fmt not in SUPPORTED_FORMATS
            or meta.get("runtime") != RUNTIME
            or meta.get("privacy") != "publishable"
            or self._db_path.stat().st_size != meta.get("bytes")
            or digest(self._db_path) != meta.get("sha256")
        ):
            raise ValueError("Resolver contents or runtime disagree with seal")
        self.format: str = fmt
        self._is_v2: bool = fmt == FORMAT_V2
        self.compressed: dict[str, Any] | None = _validate_compressed_meta(meta.get("compressed"))
        self.release_id = meta["releaseId"]
        self.as_of = date.fromisoformat(meta["asOf"])
        self.publication_sha256 = meta["publicationSha256"]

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

        self._con = sqlite3.connect(
            self._db_path.as_uri() + "?mode=ro&immutable=1", uri=True, check_same_thread=False
        )
        try:
            self._con.execute("PRAGMA query_only=ON")
            self._con.execute("PRAGMA trusted_schema=OFF")
            self._con.execute("PRAGMA mmap_size=134217728")
            if self._con.execute("SELECT * FROM snapshot").fetchall() != [
                (self.format, self.release_id, self.as_of.isoformat(), self.publication_sha256)
            ]:
                raise ValueError("Resolver publication mismatch")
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
            for dict_id, name in self._con.execute(f"SELECT id, name FROM {table}").fetchall():
                fwd[name] = dict_id
                rev[dict_id] = name
        self._chamber_system_ids = tuple(
            sorted(
                self._system_to_id[s]
                for s in ("lis", "house_history")
                if s in self._system_to_id
            )
        )

    def _snapshot(self):
        if self._directory.is_symlink() or set(os.listdir(self._directory)) != {SEAL, DATABASE}:
            raise ValueError("Expected a closed resolver directory")
        return _identity(self._db_path), _identity(self._seal)

    def _check(self):
        if self._snapshot() != self._files:
            raise ValueError("Resolver changed after verification")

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
        current_entity_id = entity_id if cur_blob is None else unpack_entity_id(cur_blob)
        role_id = row["role_id"]
        return {
            "entity_id": entity_id,
            "current_entity_id": current_entity_id,
            "successors": row["successors"],
            "canonical_name": row["canonical_name"],
            "entity_kind": self._id_to_kind[row["kind_id"]],
            "role": None if role_id is None else self._id_to_role[role_id],
            "state": row["state"],
            "entity_status": self._id_to_status[row["status_id"]],
            "authority_rank": float(row["authority_rank"]),
        }

    def _hydrate_v2_label_row(self, row: sqlite3.Row, *, include_chambers: bool = False) -> dict[str, Any]:
        data = self._hydrate_v2_entity(row)
        raw_label = row["label"]
        tenure = row["tenure"]
        data.update(
            {
                "label": data["canonical_name"] if raw_label is None else raw_label,
                "label_kind": self._id_to_label_kind[row["label_kind_id"]],
                "tenure": None if tenure == TENURE_NULL_SENTINEL else tenure,
                "valid_from": unpack_date(row["start"]),
                "valid_through": unpack_date(row["end"]),
            }
        )
        if include_chambers:
            raw_chambers = row["chambers"]
            if raw_chambers:
                names = [
                    self._id_to_system[int(tok)]
                    for tok in str(raw_chambers).split(",")
                    if tok
                ]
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
        """Lightweight O(log N) existence check for exact org/gov_unit labels ignoring caller filters."""
        if not self._is_v2:
            if entity_kind in (None, "organization"):
                keys = [key] if key.endswith(_ENDINGS) else [key] + [key + suffix for suffix in _ENDINGS]
                marks = ",".join("?" for _ in keys)
                if self._con.execute(
                    f"""SELECT 1 FROM label l JOIN entity e ON e.rowid = l.owner
                        WHERE l.k IN ({marks}) AND e.kind = 'organization' LIMIT 1""",
                    keys,
                ).fetchone():
                    return True
            if entity_kind in (None, "gov_unit"):
                if self._con.execute(
                    """SELECT 1 FROM label l JOIN entity e ON e.rowid = l.owner
                       WHERE l.k = ? AND e.kind = 'gov_unit' LIMIT 1""",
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
                        WHERE l.k IN ({marks}) AND e.kind_id = ? LIMIT 1""",
                    [*keys, org_kind_id],
                ).fetchone():
                    return True
        if entity_kind in (None, "gov_unit"):
            gov_kind_id = self._kind_to_id.get("gov_unit")
            if gov_kind_id is not None:
                if self._con.execute(
                    """SELECT 1 FROM label l JOIN entity e ON e.rowid = l.owner
                       WHERE l.k = ? AND e.kind_id = ? LIMIT 1""",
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
        rows = self._con.execute(
            f"""SELECT {columns},
                    (SELECT group_concat(system) FROM identifier i WHERE i.owner=l.owner
                     AND i.system IN ('lis','house_history')) AS chambers
                FROM person_name f JOIN label l ON f.rowid=l.rowid
                JOIN entity e ON e.rowid=l.owner WHERE person_name MATCH ? AND e.kind='person'""" + ties,
            [expr] + bindings,
        ).fetchall()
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
        matched_rows = self._con.execute(
            f"""SELECT f.rowid AS owner
                FROM person_name f
                JOIN entity e ON e.rowid = f.rowid
                WHERE person_name MATCH ?{person_criteria}
                LIMIT {max_hits + 1}""",
            [expr, *person_bindings],
        ).fetchall()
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
            self._con.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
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
            self._con.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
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

        # --- Stage 1: Real-BM25 Org Search (`org_name` FTS5 `detail=full`, v2 only) ---
        if self._is_v2 and entity_kind in (None, "organization"):
            self._search_org_bm25(
                key=key,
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
        # or top candidates share the exact same normalized canonical name.
        ambiguous = stage0_overflow or len(stage0_exact_ids) >= 2
        if not ambiguous and len(ordered) >= 2:
            if (
                ordered[0]["match_stage"] == ordered[1]["match_stage"]
                and label_key(ordered[0]["canonical_name"]) == label_key(ordered[1]["canonical_name"])
            ):
                ambiguous = True

        return {
            "verdict": "AMBIGUOUS" if ambiguous else "MATCH",
            "ambiguous": ambiguous,
            "result_count": len(ordered),
            "results": ordered[:limit],
        }

    def _search_org_bm25(
        self,
        *,
        key: str,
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
        if org_kind_id is None:
            return
        possible, criteria, bindings = self._v2_filter_clause("organization", state, role)
        if not possible:
            return

        # Deduplicate query tokens while preserving order so FTS5 never double-counts repeated terms.
        tokens = list(dict.fromkeys(tok for tok in key.split() if tok))
        if not tokens:
            return
        n_tokens = len(tokens)
        quoted = [_fts_quote_token(tok) for tok in tokens]
        token_set = set(tokens)

        def _admit_rows(
            rows: list[sqlite3.Row],
            stage: str,
            *,
            require_min_name_tokens: int | None = None,
        ) -> int:
            added = 0
            for row in rows:
                raw_score = row["raw_bm25"]
                if raw_score is None or not math.isfinite(raw_score):
                    continue
                raw_bm25 = float(raw_score)
                # Dead-End #31: OOD abstention thresholded strictly on UNMODIFIED raw_bm25
                # BEFORE adding beta * authority_rank!
                if raw_bm25 >= 0.0 or raw_bm25 > ood_raw_bm25_max:
                    continue

                data = self._hydrate_v2_entity(row)
                matched_name_key = label_key(data["canonical_name"])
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
                    cand_ending = _extract_legal_ending(cand_key)
                    if cand_ending is not None and cand_ending != query_ending:
                        continue
                    matched_ending = _extract_legal_ending(matched_name_key)
                    if matched_ending is not None and matched_ending != query_ending:
                        continue

                if require_min_name_tokens is not None:
                    cand_toks = set(cand_key.split()) | set(matched_name_key.split())
                    if len(token_set & cand_toks) < require_min_name_tokens:
                        continue

                auth = float(data["authority_rank"])
                combined = float((-raw_bm25) + beta * auth)
                _finalize_candidate_fields(data, system=None, identifier=None)
                data["authority_rank"] = auth
                data["match_stage"] = stage
                data["raw_bm25"] = raw_bm25  # strictly unmodified!
                data["combined_score"] = combined
                by_current[current] = data
                added += 1
            return added

        # Stage 1a: Exact-token AND BM25 (all n tokens must match in org_name).
        and_expr = " AND ".join(quoted)
        and_rows = self._con.execute(
            f"""SELECT {_V2_FIELDS}, bm25(org_name) AS raw_bm25
                FROM org_name f
                JOIN entity e ON e.rowid = f.rowid
                WHERE org_name MATCH ?{criteria}
                ORDER BY raw_bm25 ASC
                LIMIT ?""",
            [and_expr, *bindings, oversample],
        ).fetchall()
        stage1a_owners = {int(r["owner_rowid"]) for r in and_rows}
        _admit_rows(and_rows, "bm25_and")

        # Stage 1b: Partial min-should-match >= ceil(0.75 * n) ONLY for n >= 4 when more hits needed.
        if n_tokens >= 4 and len(by_current) < limit:
            min_req = math.ceil(0.75 * n_tokens)
            if n_tokens <= 7:
                # For 4 <= n <= 7, min_req == n - 1, so there are only n pure AND clauses with each
                # token appearing at most once -> zero token-repetition BM25 inflation and zero IN-loop scan.
                best_by_owner: dict[int, sqlite3.Row] = {}
                for comb in combinations(quoted, min_req):
                    clause_expr = " AND ".join(comb)
                    clause_rows = self._con.execute(
                        f"""SELECT {_V2_FIELDS}, bm25(org_name) AS raw_bm25
                            FROM org_name f
                            JOIN entity e ON e.rowid = f.rowid
                            WHERE org_name MATCH ?{criteria}
                            ORDER BY raw_bm25 ASC
                            LIMIT ?""",
                        [clause_expr, *bindings, oversample],
                    ).fetchall()
                    for row in clause_rows:
                        owner_id = int(row["owner_rowid"])
                        if owner_id in stage1a_owners:
                            continue
                        prev = best_by_owner.get(owner_id)
                        if prev is None or float(row["raw_bm25"]) < float(prev["raw_bm25"]):
                            best_by_owner[owner_id] = row
                if best_by_owner:
                    partial_rows = sorted(best_by_owner.values(), key=lambda r: float(r["raw_bm25"]))
                    _admit_rows(partial_rows[:oversample], "bm25_partial")
            else:
                or_expr = " OR ".join(quoted)
                partial_rows = self._con.execute(
                    f"""SELECT {_V2_FIELDS}, bm25(org_name) AS raw_bm25
                        FROM org_name f
                        JOIN entity e ON e.rowid = f.rowid
                        WHERE org_name MATCH ?{criteria}
                        ORDER BY raw_bm25 ASC
                        LIMIT ?""",
                    [or_expr, *bindings, oversample],
                ).fetchall()
                _admit_rows(partial_rows, "bm25_partial", require_min_name_tokens=min_req)

        # Stage 1c: Prefix AND fallback (`"t1"* AND "t2"*`) ONLY if Stage 0 + 1a + 1b yielded 0 hits
        # and every token is at least 3 chars (prevents short-prefix spam and keeps OOD at 0 FPs).
        if not by_current and 1 <= n_tokens <= 4 and all(len(t) >= 3 for t in tokens) and any(len(t) >= 4 for t in tokens):
            pref_expr = " AND ".join(f"{q}*" for q in quoted)
            pref_rows = self._con.execute(
                f"""SELECT {_V2_FIELDS}, bm25(org_name) AS raw_bm25
                    FROM org_name f
                    JOIN entity e ON e.rowid = f.rowid
                    WHERE org_name MATCH ?{criteria}
                    ORDER BY raw_bm25 ASC
                    LIMIT ?""",
                [pref_expr, *bindings, oversample],
            ).fetchall()
            _admit_rows(pref_rows, "bm25_prefix")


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
        raise ValueError(f"Invalid public path for {label}")
    rel = Path(rel_str)
    if rel.is_absolute() or ".." in rel.parts or rel.as_posix() != rel_str:
        raise ValueError(f"Unsafe public path for {label}: {rel_str!r}")
    cand = root / rel
    if cand.is_symlink() or cand.resolve() != cand:
        raise ValueError(f"Symlink or path escape refused for {label}: {rel_str!r}")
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
        manifest = json.loads(manifest_bytes)
        expected_schema = (
            "spicyentities.publication.v2"
            if manifest_path.name == "publication.v2.json"
            else "spicyentities.publication.v1"
        )
        schema_version = manifest.get("schemaVersion")
        if schema_version != expected_schema:
            raise ValueError(
                f"Manifest {manifest_path.name} schemaVersion mismatch: got {schema_version!r}, expected {expected_schema!r}"
            )
        if not isinstance(manifest.get("privacyAudit"), Mapping) or manifest["privacyAudit"].get("passed") is not True:
            raise ValueError("Expected an audited public release")
        self.schema_version: str = schema_version
        self.release_id: str = manifest["releaseId"]

        raw_tables = manifest.get("tables")
        if not isinstance(raw_tables, Mapping):
            raise ValueError("Publication manifest missing tables mapping")

        # Parse and unconditionally validate table part metadata for required + optional lookup tables.
        # Each part tuple is (path, expected_bytes, expected_sha256, partition_values).
        self._table_parts: dict[str, list[tuple[Path, int, str, dict[str, str]]]] = {}
        wanted = ("organizations", "people", "entity_resolution", "entity_identifiers")
        optional = ("government_units", "government_unit_codes")
        for name in wanted + optional:
            if name not in raw_tables:
                if name in wanted:
                    raise ValueError(f"Publication manifest missing required table: {name}")
                continue
            entry = raw_tables[name]
            if not isinstance(entry, Mapping) or entry.get("audience") != "publishable":
                raise ValueError(f"Invalid or non-publishable table entry: {name}")
            parts: list[tuple[Path, int, str, dict[str, str]]] = []
            if schema_version == "spicyentities.publication.v2":
                raw_parts = entry.get("parts")
                if not isinstance(raw_parts, list) or not raw_parts:
                    raise ValueError(f"Publication v2 table {name!r} missing parts[]")
                for idx, part in enumerate(raw_parts):
                    if not isinstance(part, Mapping):
                        raise ValueError(f"Invalid part metadata for {name}.parts[{idx}]")
                    p_bytes = part.get("bytes")
                    p_sha = part.get("sha256")
                    if (
                        not isinstance(p_bytes, int)
                        or isinstance(p_bytes, bool)
                        or p_bytes <= 0
                        or not isinstance(p_sha, str)
                        or not _HEX64_RE.fullmatch(p_sha)
                    ):
                        raise ValueError(f"Invalid bytes/sha256 metadata for {name}.parts[{idx}]")
                    p_path = _safe_local_rel_path(self._root, part.get("path"), label=f"{name}.parts[{idx}]")
                    raw_pvals = part.get("partitionValues")
                    if raw_pvals is not None and not isinstance(raw_pvals, Mapping):
                        raise ValueError(f"Invalid partitionValues for {name}.parts[{idx}]")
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
                    raise ValueError(f"Invalid bytes/sha256 metadata for {name}")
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
                raise ValueError(f"Symlink or path escape refused for manifest: {cand}")
            data = cand.read_bytes()
            sha = hashlib.sha256(data).hexdigest()
            if expected_sha256 is not None and sha == expected_sha256:
                return cand, data, sha
            existing.append((cand, data, sha))
        if expected_sha256 is not None:
            raise ValueError("Unexpected publication digest")
        if not existing:
            raise FileNotFoundError(f"No publication.v2.json or publication.v1.json in {self._root}")
        return existing[0]

    def _ensure_con(self) -> duckdb.DuckDBPyConnection:
        if self._con is None:
            con = duckdb.connect(":memory:", config={"threads": 1})
            self._con = con
        return self._con

    def _verify_part_unlocked(self, p_path: Path, expected_bytes: int, expected_sha: str) -> Path:
        """Lazily verify a Parquet shard against pinned size/sha256, caching by file identity (TOCTOU-safe)."""
        if p_path.is_symlink() or p_path.resolve() != p_path:
            raise ValueError(f"Symlink or path escape refused for {p_path.name}")
        if not self._verify_files:
            return p_path
        ident = _identity(p_path)
        if self._verified_identities.get(p_path) == ident:
            return p_path
        if p_path.stat().st_size != expected_bytes or digest(p_path) != expected_sha:
            raise ValueError(f"Checksum mismatch for {p_path.name}")
        if _identity(p_path) != ident:
            raise ValueError(f"File changed during verification: {p_path.name}")
        self._verified_identities[p_path] = ident
        return p_path

    def _parquet_relation_sql(
        self, con: duckdb.DuckDBPyConnection, reg_name: str, paths: list[Path]
    ) -> str:
        if any(_has_glob_metachars(p) for p in paths):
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
                raise ValueError("Expected one release date in entity_resolution")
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
