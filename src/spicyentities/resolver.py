"""Read a sealed public SpicyEntities snapshot. No SQL, paths or time travel from tool callers."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import stat
import threading
import time
from collections import defaultdict
from datetime import date
from pathlib import Path
from typing import Any

import spicy_docs_persons as persons

from .guards import MENTION_SYSTEMS
from .names import NAME_RULE, normalize_name, registered_key

FORMAT = "spicyentities.resolver.v1"
RUNTIME = [NAME_RULE, persons.__version__, persons.nickname_table_sha256()]
DATABASE = "resolver.sqlite3"
SEAL = "resolver.json"
# These are equivalent only when the query omits the legal form. Never merge two suffixes.
_ENDINGS = (" inc", " llc", " corp", " ltd", " llp")
_MAX_HITS = 64
_FIELDS = """e.id AS entity_id, CASE WHEN e.current='' THEN e.id ELSE e.current END AS current_entity_id, e.successors, e.name AS canonical_name,
             e.kind AS entity_kind, e.role, e.state, e.status AS entity_status"""


def label_key(label: str) -> str:
    return registered_key(normalize_name(label.replace("&", " and ")))


def digest(path: Path) -> str:
    with path.open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


def _identity(path: Path) -> tuple[int, ...]:
    s = path.lstat()
    if not stat.S_ISREG(s.st_mode):
        raise ValueError("Expected a regular resolver file")
    return s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns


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
        if (meta["format"] != FORMAT or meta["runtime"] != RUNTIME or meta["privacy"] != "publishable"
                or self._db_path.stat().st_size != meta["bytes"] or digest(self._db_path) != meta["sha256"]):
            raise ValueError("Resolver contents or runtime disagree with seal")
        self.release_id = meta["releaseId"]
        self.as_of = date.fromisoformat(meta["asOf"])
        self.publication_sha256 = meta["publicationSha256"]
        self._con = sqlite3.connect(
            self._db_path.as_uri() + "?mode=ro&immutable=1", uri=True, check_same_thread=False
        )
        try:
            self._con.execute("PRAGMA query_only=ON")
            self._con.execute("PRAGMA trusted_schema=OFF")
            self._con.execute("PRAGMA mmap_size=134217728")
            if self._con.execute("SELECT * FROM snapshot").fetchall() != [
                (FORMAT, self.release_id, self.as_of.isoformat(), self.publication_sha256)
            ]:
                raise ValueError("Resolver publication mismatch")
            self._con.row_factory = sqlite3.Row
            self._check()
        except BaseException:
            self._con.close()
            raise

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

    def resolve(
        self, query_text: str | None = None, *, entity_kind: str | None = None, state: str | None = None,
        as_of_date: str | None = None, role: str | None = None, source_system: str | None = None,
        source_identifier: str | None = None, limit: int = 5, timeout: float = 1.0,
    ) -> dict[str, Any]:
        """Resolve one name or exact source identifier against this release's effective date."""
        if entity_kind not in (None, "organization", "person", "gov_unit") or type(limit) is not int or not 1 <= limit <= 25:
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

    def _lookup(self, text, kind, state, role, system, identifier, limit):
        filters = []
        bindings = []
        for column, value in (("kind", kind), ("state", state.upper() if state else None), ("role", role)):
            if value:
                filters.append(f" AND e.{column} = ?")
                bindings.append(value)
        criteria = "".join(filters)
        ties = f"{criteria} LIMIT {_MAX_HITS + 1}"
        nil = {"verdict": "ABSTAIN", "entity_id": None}
        ids = None
        if system is not None:
            if system in MENTION_SYSTEMS:
                return {**nil, "reason": "mention_key_not_assignable"}
            if system == "entity_id":
                sql = f"SELECT {_FIELDS} FROM entity e WHERE e.id=?"
                params = [identifier]
            else:
                sql = f"""SELECT {_FIELDS}, i.start AS valid_from, i.end AS valid_through
                          FROM identifier i JOIN entity e ON e.rowid=i.owner
                          WHERE i.system=? AND i.value=?"""
                params = [system, identifier]
            hits = self._con.execute(sql + ties, params + bindings).fetchall()
            if not hits:
                return {**nil, "reason": "no_current_identifier"}
            if len(hits) > _MAX_HITS:
                return {**nil, "reason": "too_many_candidates"}
            ids = {r["current_entity_id"] for r in hits}

        if text is not None:
            key = label_key(text)
            if not key:
                return {**nil, "reason": "empty_name"}
            hits = []
            columns = f"{_FIELDS}, coalesce(l.label,e.name) AS label, l.label_kind, l.tenure, l.start AS valid_from, l.end AS valid_through"
            if kind == "gov_unit":
                hits.extend(self._con.execute(
                    f"SELECT {columns} FROM label l JOIN entity e ON e.rowid=l.owner WHERE l.k=?" + ties,
                    [key, *bindings],
                ))
            if kind in (None, "organization"):
                keys = [key] if key.endswith(_ENDINGS) else [key] + [key + suffix for suffix in _ENDINGS]
                marks = ",".join("?" for _ in keys)
                hits.extend(self._con.execute(
                    f"""SELECT {columns} FROM label l JOIN entity e ON e.rowid=l.owner
                        WHERE l.k IN ({marks}) AND e.kind='organization'""" + ties, keys + bindings
                ))
            if kind in (None, "person"):
                name = persons.normalize_person_name(text)
                if name.first and name.last and not name.is_initial_only_given and not name.is_non_person:
                    # FTS retrieves only plausible full names. PersonMentionIndex decides on the whole shortlist.
                    variants = {name.first, *persons.canonical_given_names(name.first), *persons.nicknames_for(name.first)}
                    terms = [normalize_name(x) for x in sorted(variants)]
                    terms = [x for x in terms if x and " " not in x]
                    surname = normalize_name(name.last).split()
                    if terms and surname:
                        expr = "(" + " OR ".join(f'"{t}"' for t in terms) + ") AND " + " AND ".join(f'"{t}"' for t in surname)
                        rows = self._con.execute(
                            f"""SELECT {columns},
                                    (SELECT group_concat(system) FROM identifier i WHERE i.owner=l.owner
                                     AND i.system IN ('lis','house_history')) AS chambers
                                FROM person_name f JOIN label l ON f.rowid=l.rowid
                                JOIN entity e ON e.rowid=l.owner WHERE person_name MATCH ? AND e.kind='person'""" + ties,
                            [expr] + bindings,
                        ).fetchall()
                        if len(rows) > _MAX_HITS:
                            return {**nil, "reason": "too_many_candidates"}
                        hits.extend(_resolve_people(text, rows))
            if len(hits) > _MAX_HITS:
                return {**nil, "reason": "too_many_candidates"}
            if ids is not None:
                hits = [r for r in hits if r["current_entity_id"] in ids]

        candidates = {}
        for row in sorted(hits, key=lambda r: (
            r["entity_id"] != r["current_entity_id"], r["entity_id"], r["label"] if text else ""
        )):
            data = dict(row)
            data.pop("chambers", None)
            current = data["current_entity_id"]
            if current is None or current in candidates:
                continue
            # A name can be shared by several retired records of one person.
            # Keep the matched label as evidence and answer with the active owner.
            if text and current != data["entity_id"]:
                owner = self._con.execute(
                    f"SELECT {_FIELDS} FROM entity e WHERE e.id=?" + criteria, [current, *bindings],
                ).fetchone()
                if owner is None or owner["current_entity_id"] != current:
                    continue
                data["matched_entity_id"] = data["entity_id"]
                data.update(dict(owner))
            data["current_successor_entity_ids"] = (data.pop("successors") or "").split()
            if data["entity_kind"] == "organization":
                data["org_kind"] = data.pop("role")
            elif data["entity_kind"] == "gov_unit":
                data["unit_kind"] = data.pop("role")
            if system:
                data.update(source_system=system, source_identifier=identifier)
            candidates.setdefault(current, data)
        if not candidates:
            return {**nil, "reason": "no_supported_match" if not ids else "conflicting_or_retired"}
        if len(candidates) > 1:
            return {"verdict": "AMBIGUOUS", "entity_id": None, "candidate_count": len(candidates),
                    "candidates": list(candidates.values())[:limit]}
        return {"verdict": "MATCH", "confidence": "exact_identifier" if ids else "unique_supported_name",
                **next(iter(candidates.values()))}


def _roles(row: sqlite3.Row) -> tuple[str, ...]:
    roles = [row["role"]]
    if row["role"] == "legislator":
        schemes = (row["chambers"] or "").split(",")
        if "lis" in schemes:
            roles.append("sen")
        if "house_history" in schemes:
            roles.append("rep")
    return tuple(roles)


def _resolve_people(text: str, rows: list[sqlite3.Row]) -> list[sqlite3.Row]:
    if not rows:
        return []
    by_owner = defaultdict(list)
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
        persons.PersonRosterEntry(entity_id=eid, full_name=items[0]["canonical_name"],
                                  roles=_roles(items[0]),
                                  aliases=tuple(sorted({item["label"] for item in items})))
        for eid, items in by_owner.items()
    ])
    match = roster.resolve_mention(text)
    if match.status == persons.LinkStatus.NIL:
        return []
    keep = [match.entity_id] if match.status == persons.LinkStatus.MATCHED else match.candidates
    return [min(by_owner[eid], key=lambda r: (label_key(r["label"]) != label_key(text), r["label"]))
            for eid in keep]
