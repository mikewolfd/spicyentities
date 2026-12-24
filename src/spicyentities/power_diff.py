"""Incremental release changelog engine (``TG-RAG`` / ``WorldDB`` leaf-diff style) for SpicyEntities.

Compares two SpicyEntities releases (``prev_source`` -> ``curr_source``) across any combination of
local ``publication.v1/v2`` Parquet exports, remote HTTPS Range ``publication.v1/v2`` manifests,
or remote Iceberg pointers (``iceberg_scan``), producing a deterministic
``spicyentities.power_diff.v1`` structured diff and optional Markdown digest.

Security & isolation invariants:
- Pure-local diffs run on a hardened DuckDB connection (``allowed_paths`` +
  ``enable_external_access=false`` + ``lock_configuration=true``).
- Pure-remote diffs run on a hardened remote DuckDB connection
  (``disabled_filesystems='LocalFileSystem'`` + ``allow_persistent_secrets=false`` +
  ``lock_configuration=true``) with no-redirect URL preflight.
- Mixed-mode diffs (one side local, one side remote) NEVER open a shared unconstrained DuckDB
  connection: each side reads strictly on its own isolated hardened connection into Arrow tables,
  and the set diff runs on a third locked in-memory DuckDB connection
  (``enable_external_access=false`` + ``lock_configuration=true``).

Privacy invariant (fail-closed): every queried table on both releases enforces
``audience = 'publishable'`` via positive allowlists. Private individuals and
``internal_evidence_only`` entities, redirects, edges, and episode locators never appear in diffs.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import sys
import tempfile
from collections import defaultdict
from collections.abc import Collection, Mapping, Sequence
from hashlib import sha256
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import duckdb
import pyarrow as pa

from .dossier import (
    DEFAULT_USER_AGENT,
    DossierSource,
    _make_hardened_local_connection,
    _make_hardened_remote_connection,
    _open_source,
    _parse_split_ids,
    _SourceHandle,
    _sql_lit,
    _to_iso_date,
    classify_power_diff_bucket,
)

SCHEMA_VERSION = "spicyentities.power_diff.v1"
POWER_DIFF_INDEX_SCHEMA_VERSION = "spicyentities.power_diff_index.v1"
POWER_DIFF_DIR = "power_diff"
MAX_POWER_DIFF_HISTORY = 256
MAX_POWER_DIFF_JSON_BYTES = 16 * 1024 * 1024
MAX_RELEASE_ID_CHARS = 256
_SAFE_FILENAME_SLUG_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,55}$")
_SAFE_PATH_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
_NON_SLUG_CHARS_RE = re.compile(r"[^A-Za-z0-9_-]+")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")

_EMPTY_ENTITIES_SCHEMA = pa.schema(
    [
        ("entity_id", pa.string()),
        ("entity_kind", pa.string()),
        ("canonical_name", pa.string()),
        ("role_or_kind", pa.string()),
    ]
)
_EMPTY_EDGES_SCHEMA = pa.schema(
    [
        ("relationship_key", pa.string()),
        ("relationship_type", pa.string()),
        ("subject_kind", pa.string()),
        ("subject_entity_id", pa.string()),
        ("object_kind", pa.string()),
        ("object_entity_id", pa.string()),
        ("valid_from", pa.date32()),
        ("valid_through", pa.date32()),
        ("is_current", pa.bool_()),
        ("assumed_open", pa.bool_()),
        ("conflict", pa.bool_()),
        ("asserted_by", pa.string()),
    ]
)

MCP_TOOL_SCHEMAS: dict[str, dict[str, Any]] = {
    "get_power_diff": {
        "name": "get_power_diff",
        "description": (
            "Compute a deterministic publishable changelog (added/redirected/split entities; "
            "added/ended/reopened/newly-conflicted relationships with verbatim primary-source "
            "locators) between two SpicyEntities releases."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "prev_release_url": {
                    "type": "string",
                    "description": "HTTPS URL to previous publication.v1/v2.json or Iceberg current.json.",
                },
                "curr_release_url": {
                    "type": "string",
                    "description": "HTTPS URL to current publication.v1/v2.json or Iceberg current.json.",
                },
                "entity_ids": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional allowlist of canonical entity IDs to scope the diff.",
                },
                "relationship_types": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Optional allowlist of relationship_type predicates to scope the diff.",
                },
                "limit_per_category": {
                    "type": "integer",
                    "default": 100,
                    "minimum": 1,
                    "maximum": 5000,
                },
            },
            "additionalProperties": False,
        },
    }
}


def _open_same_domain_connection(prev: _SourceHandle, curr: _SourceHandle) -> duckdb.DuckDBPyConnection:
    """Open a locked DuckDB connection when prev and curr share the same security domain."""
    if prev.read_mode == "local_parquet" and curr.read_mode == "local_parquet":
        allowed = sorted(set(prev.local_allowed_paths()) | set(curr.local_allowed_paths()))
        return _make_hardened_local_connection(allowed)
    ua = curr.source.user_agent.strip() or prev.source.user_agent.strip() or DEFAULT_USER_AGENT
    return _make_hardened_remote_connection(ua)


def _open_memory_only_connection() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:", config={"threads": 4})
    con.execute("SET enable_external_access = false")
    con.execute("SET lock_configuration = true")
    return con


def _release_as_of(con: duckdb.DuckDBPyConnection, handle: _SourceHandle) -> str | None:
    for tbl in ("entity_resolution", "projected_relationships"):
        if not handle.has_table(tbl):
            continue
        expr = handle.table_expr(tbl, con=con)
        if expr is None:
            continue
        cols = handle.table_columns(tbl, con=con)
        if "as_of" not in cols:
            continue
        aud = handle.audience_predicate(tbl, con=con)
        row = con.execute(f"SELECT max(as_of) FROM {expr} WHERE {aud}").fetchone()
        if row and row[0] is not None:
            return _to_iso_date(row[0])
    return handle.published_at[:10] if handle.published_at else None


def _all_publishable_entities_sql(
    con: duckdb.DuckDBPyConnection,
    handle: _SourceHandle,
    *,
    entity_filter_sql: str,
) -> str | None:
    """Build a UNION ALL query yielding (entity_id, entity_kind, canonical_name, role_or_kind)."""
    branches: list[str] = []

    if handle.has_table("people"):
        expr = handle.table_expr("people", con=con)
        if expr is not None:
            aud = handle.audience_predicate("people", con=con)
            where = f"{aud}"
            if entity_filter_sql:
                where += f" AND person_id {entity_filter_sql}"
            branches.append(
                f"SELECT person_id AS entity_id, 'person' AS entity_kind, "
                f"       canonical_name, primary_role AS role_or_kind "
                f"FROM {expr} WHERE {where}"
            )

    if handle.has_table("organizations"):
        expr = handle.table_expr("organizations", con=con)
        if expr is not None:
            aud = handle.audience_predicate("organizations", con=con)
            where = f"{aud}"
            if entity_filter_sql:
                where += f" AND org_id {entity_filter_sql}"
            branches.append(
                f"SELECT org_id AS entity_id, 'organization' AS entity_kind, "
                f"       canonical_name, org_kind AS role_or_kind "
                f"FROM {expr} WHERE {where}"
            )

    if handle.has_table("government_units"):
        expr = handle.table_expr("government_units", con=con)
        if expr is not None:
            aud = handle.audience_predicate("government_units", con=con)
            where = f"{aud}"
            if entity_filter_sql:
                where += f" AND gov_unit_id {entity_filter_sql}"
            branches.append(
                f"SELECT gov_unit_id AS entity_id, 'gov_unit' AS entity_kind, "
                f"       canonical_name, unit_kind AS role_or_kind "
                f"FROM {expr} WHERE {where}"
            )

    if not branches:
        return None
    return " UNION ALL ".join(branches)


def _diff_entities_added_sql(
    diff_con: duckdb.DuckDBPyConnection,
    prev_rel_sql: str | None,
    curr_rel_sql: str | None,
) -> list[dict[str, Any]]:
    if curr_rel_sql is None:
        return []
    if prev_rel_sql is None:
        rows = diff_con.execute(
            f"SELECT entity_id, entity_kind, canonical_name, role_or_kind "
            f"FROM ({curr_rel_sql}) c ORDER BY entity_kind ASC, entity_id ASC"
        ).fetchall()
    else:
        rows = diff_con.execute(
            f"WITH prev_ent AS (SELECT DISTINCT entity_id FROM ({prev_rel_sql})), "
            f"     curr_ent AS ({curr_rel_sql}) "
            f"SELECT c.entity_id, c.entity_kind, c.canonical_name, c.role_or_kind "
            f"FROM curr_ent c "
            f"ANTI JOIN prev_ent p ON p.entity_id = c.entity_id "
            f"ORDER BY c.entity_kind ASC, c.entity_id ASC"
        ).fetchall()
    return [
        {
            "entity_id": str(r[0]),
            "entity_kind": str(r[1]),
            "canonical_name": r[2],
            "role_or_kind": r[3],
        }
        for r in rows
    ]


def _load_publishable_redirects(
    con: duckdb.DuckDBPyConnection,
    handle: _SourceHandle,
) -> dict[str, tuple[str, str | None, str | None]]:
    """Return superseded_id -> (current_id, reason, since_iso) strictly via positive allowlist."""
    redirects: dict[str, tuple[str, str | None, str | None]] = {}

    pub_id_sql: str | None = None
    if handle.has_table("entity_resolution"):
        res_expr = handle.table_expr("entity_resolution", con=con)
        if res_expr is not None:
            res_aud = handle.audience_predicate("entity_resolution", con=con)
            pub_id_sql = f"SELECT DISTINCT entity_id FROM {res_expr} WHERE {res_aud}"
    else:
        ent_sql = _all_publishable_entities_sql(con, handle, entity_filter_sql="")
        if ent_sql is not None:
            pub_id_sql = f"SELECT DISTINCT entity_id FROM ({ent_sql})"

    # Fail closed: if neither entity_resolution nor publishable entity tables exist, emit zero redirects!
    if pub_id_sql is None:
        return {}

    if handle.has_table("entity_redirects"):
        redir_expr = handle.table_expr("entity_redirects", con=con)
        if redir_expr is not None:
            redir_aud = handle.audience_predicate("entity_redirects", alias="r", con=con)
            rows = con.execute(
                f"WITH pub_ids AS ({pub_id_sql}) "
                f"SELECT r.superseded_id, r.current_id, r.reason, r.since "
                f"FROM {redir_expr} r "
                f"JOIN pub_ids ps ON ps.entity_id = r.superseded_id "
                f"JOIN pub_ids pc ON pc.entity_id = r.current_id "
                f"WHERE {redir_aud}"
            ).fetchall()
            for sup_id, cur_id, reason, since in rows:
                if sup_id and cur_id:
                    redirects[str(sup_id)] = (
                        str(cur_id),
                        str(reason) if reason is not None else None,
                        _to_iso_date(since),
                    )

    if handle.has_table("entity_resolution"):
        res_expr = handle.table_expr("entity_resolution", con=con)
        if res_expr is not None:
            res_aud = handle.audience_predicate("entity_resolution", alias="e", con=con)
            rows = con.execute(
                f"WITH pub_ids AS ({pub_id_sql}) "
                f"SELECT e.entity_id, e.current_entity_id, e.status "
                f"FROM {res_expr} e "
                f"JOIN pub_ids pc ON pc.entity_id = e.current_entity_id "
                f"WHERE e.resolution_status = 'redirected' "
                f"  AND e.current_entity_id IS NOT NULL "
                f"  AND e.current_entity_id <> e.entity_id "
                f"  AND {res_aud}"
            ).fetchall()
            for sup_id, cur_id, status in rows:
                sup_s = str(sup_id)
                if sup_s not in redirects:
                    redirects[sup_s] = (
                        str(cur_id),
                        str(status) if status is not None else "redirected",
                        None,
                    )

    return redirects


def _diff_entities_redirected(
    prev_con: duckdb.DuckDBPyConnection,
    curr_con: duckdb.DuckDBPyConnection,
    prev: _SourceHandle,
    curr: _SourceHandle,
    *,
    entity_ids_set: set[str] | None,
) -> list[dict[str, Any]]:
    prev_redirs = _load_publishable_redirects(prev_con, prev)
    curr_redirs = _load_publishable_redirects(curr_con, curr)

    added_or_changed: list[dict[str, Any]] = []
    for sup_id in sorted(curr_redirs):
        cur_id, reason, since = curr_redirs[sup_id]
        if entity_ids_set is not None and sup_id not in entity_ids_set and cur_id not in entity_ids_set:
            continue
        prev_entry = prev_redirs.get(sup_id)
        if prev_entry is None or prev_entry[0] != cur_id:
            added_or_changed.append(
                {
                    "superseded_id": sup_id,
                    "current_id": cur_id,
                    "reason": reason,
                    "since": since,
                }
            )
    added_or_changed.sort(key=lambda r: (r["superseded_id"], r["current_id"]))
    return added_or_changed


def _load_publishable_splits(
    con: duckdb.DuckDBPyConnection,
    handle: _SourceHandle,
) -> dict[str, tuple[str, list[str]]]:
    """Return mapping entity_id -> (entity_kind, sorted_publishable_successors)."""
    if not handle.has_table("entity_resolution"):
        return {}
    res_expr = handle.table_expr("entity_resolution", con=con)
    if res_expr is None:
        return {}
    aud = handle.audience_predicate("entity_resolution", con=con)
    rows = con.execute(
        f"SELECT entity_id, entity_kind, successor_entity_ids, current_successor_entity_ids "
        f"FROM {res_expr} WHERE resolution_status = 'split' AND {aud}"
    ).fetchall()
    if not rows:
        return {}

    raw_map: dict[str, tuple[str, list[str]]] = {}
    all_succs: set[str] = set()
    for eid, ekind, succ, curr_succ in rows:
        parsed = _parse_split_ids(curr_succ if curr_succ is not None else succ)
        raw_map[str(eid)] = (str(ekind), parsed)
        all_succs.update(parsed)

    pub_succs: set[str] = set()
    if all_succs:
        slist = sorted(all_succs)
        ph = ", ".join(["?"] * len(slist))
        prows = con.execute(
            f"SELECT entity_id FROM {res_expr} WHERE entity_id IN ({ph}) AND {aud}",
            slist,
        ).fetchall()
        pub_succs = {str(r[0]) for r in prows}

    return {
        eid: (ekind, sorted(s for s in succs if s in pub_succs))
        for eid, (ekind, succs) in raw_map.items()
    }


def _diff_entities_split(
    prev_con: duckdb.DuckDBPyConnection,
    curr_con: duckdb.DuckDBPyConnection,
    prev: _SourceHandle,
    curr: _SourceHandle,
    *,
    entity_ids_set: set[str] | None,
) -> list[dict[str, Any]]:
    prev_splits = _load_publishable_splits(prev_con, prev)
    curr_splits = _load_publishable_splits(curr_con, curr)

    results: list[dict[str, Any]] = []
    for eid in sorted(curr_splits):
        ekind, succs = curr_splits[eid]
        if entity_ids_set is not None and eid not in entity_ids_set and not (set(succs) & entity_ids_set):
            continue
        prev_entry = prev_splits.get(eid)
        if prev_entry is None or prev_entry[1] != succs:
            results.append(
                {
                    "entity_id": eid,
                    "entity_kind": ekind,
                    "split_successors": succs,
                }
            )
    results.sort(key=lambda r: (r["entity_id"],))
    return results


def _publishable_edge_query(
    con: duckdb.DuckDBPyConnection,
    handle: _SourceHandle,
    *,
    include_assumed_open: bool,
    entity_ids: list[str] | None,
    relationship_types: list[str] | None,
) -> str | None:
    """Build SQL selecting publishable edges whose BOTH endpoints are verified publishable (fail-closed)."""
    if not handle.has_table("projected_relationships"):
        return None
    pfilter = (
        {"relationship_type": set(relationship_types)}
        if relationship_types
        else None
    )
    pr_expr = handle.table_expr("projected_relationships", partition_filter=pfilter, con=con)
    if pr_expr is None:
        return None
    pr_aud = handle.audience_predicate("projected_relationships", alias="r", con=con)

    # Strict fail-closed positive allowlist: NEVER emit edges when entity tables are absent!
    ent_sql = _all_publishable_entities_sql(con, handle, entity_filter_sql="")
    if ent_sql is None:
        return None

    clauses = [pr_aud]
    if not include_assumed_open:
        clauses.append("NOT coalesce(r.assumed_open, false)")
    if relationship_types is not None:
        if not relationship_types:
            return None
        rt_lits = ", ".join(_sql_lit(rt) for rt in relationship_types)
        clauses.append(f"r.relationship_type IN ({rt_lits})")
    if entity_ids is not None:
        if not entity_ids:
            return None
        e_lits = ", ".join(_sql_lit(eid) for eid in entity_ids)
        clauses.append(f"(r.subject_entity_id IN ({e_lits}) OR r.object_entity_id IN ({e_lits}))")

    where_sql = " AND ".join(clauses)
    return (
        f"SELECT r.relationship_key, r.relationship_type, "
        f"       r.subject_kind, r.subject_entity_id, "
        f"       r.object_kind, r.object_entity_id, "
        f"       r.valid_from, r.valid_through, "
        f"       coalesce(r.is_current, false) AS is_current, "
        f"       coalesce(r.assumed_open, false) AS assumed_open, "
        f"       coalesce(r.conflict, false) AS conflict, "
        f"       r.asserted_by "
        f"FROM {pr_expr} r "
        f"SEMI JOIN (SELECT DISTINCT entity_id FROM ({ent_sql})) ps ON ps.entity_id = r.subject_entity_id "
        f"SEMI JOIN (SELECT DISTINCT entity_id FROM ({ent_sql})) po ON po.entity_id = r.object_entity_id "
        f"WHERE {where_sql}"
    )


def _fetch_entity_names_for_diff(
    prev_con: duckdb.DuckDBPyConnection,
    curr_con: duckdb.DuckDBPyConnection,
    curr: _SourceHandle,
    prev: _SourceHandle,
    entity_ids_by_kind: Mapping[str, set[str]],
) -> dict[str, dict[str, Any]]:
    """Resolve publishable entity summaries preferring curr and falling back to prev."""
    resolved: dict[str, dict[str, Any]] = {}

    def _fill(con: duckdb.DuckDBPyConnection, handle: _SourceHandle, remaining: Mapping[str, set[str]]) -> None:
        org_ids = sorted(remaining.get("organization", set()))
        if org_ids and handle.has_table("organizations"):
            expr = handle.table_expr("organizations", con=con)
            if expr is not None:
                aud = handle.audience_predicate("organizations", con=con)
                ph = ", ".join(["?"] * len(org_ids))
                for oid, cname, okind in con.execute(
                    f"SELECT org_id, canonical_name, org_kind FROM {expr} WHERE org_id IN ({ph}) AND {aud}",
                    org_ids,
                ).fetchall():
                    resolved[str(oid)] = {
                        "entity_id": str(oid),
                        "entity_kind": "organization",
                        "canonical_name": cname,
                        "role_or_kind": okind,
                    }

        person_ids = sorted(remaining.get("person", set()))
        if person_ids and handle.has_table("people"):
            expr = handle.table_expr("people", con=con)
            if expr is not None:
                aud = handle.audience_predicate("people", con=con)
                ph = ", ".join(["?"] * len(person_ids))
                for pid, cname, prole in con.execute(
                    f"SELECT person_id, canonical_name, primary_role FROM {expr} WHERE person_id IN ({ph}) AND {aud}",
                    person_ids,
                ).fetchall():
                    resolved[str(pid)] = {
                        "entity_id": str(pid),
                        "entity_kind": "person",
                        "canonical_name": cname,
                        "role_or_kind": prole,
                    }

        gov_ids = sorted(remaining.get("gov_unit", set()))
        if gov_ids and handle.has_table("government_units"):
            expr = handle.table_expr("government_units", con=con)
            if expr is not None:
                aud = handle.audience_predicate("government_units", con=con)
                ph = ", ".join(["?"] * len(gov_ids))
                for gid, cname, ukind in con.execute(
                    f"SELECT gov_unit_id, canonical_name, unit_kind FROM {expr} WHERE gov_unit_id IN ({ph}) AND {aud}",
                    gov_ids,
                ).fetchall():
                    resolved[str(gid)] = {
                        "entity_id": str(gid),
                        "entity_kind": "gov_unit",
                        "canonical_name": cname,
                        "role_or_kind": ukind,
                    }

    _fill(curr_con, curr, entity_ids_by_kind)
    missing: dict[str, set[str]] = defaultdict(set)
    for kind, ids in entity_ids_by_kind.items():
        for eid in ids:
            if eid not in resolved:
                missing[kind].add(eid)
    if missing:
        _fill(prev_con, prev, missing)
    return resolved


def _fetch_diff_episode_locators(
    con: duckdb.DuckDBPyConnection,
    handle: _SourceHandle,
    relationship_keys: Collection[str],
    *,
    relationship_types: Collection[str] | None = None,
) -> dict[str, set[str]]:
    keys = sorted({k for k in relationship_keys if k})
    if not keys or not handle.has_table("relationship_episodes"):
        return {}
    pfilter = (
        {"relationship_type": set(relationship_types)}
        if relationship_types
        else None
    )
    expr = handle.table_expr("relationship_episodes", partition_filter=pfilter, con=con)
    if expr is None:
        return {}
    aud = handle.audience_predicate("relationship_episodes", con=con)
    ph = ", ".join(["?"] * len(keys))
    rows = con.execute(
        f"SELECT relationship_key, evidence_locator "
        f"FROM {expr} "
        f"WHERE relationship_key >= ? AND relationship_key <= ? "
        f"  AND relationship_key IN ({ph}) AND {aud}",
        [keys[0], keys[-1], *keys],
    ).fetchall()
    out: dict[str, set[str]] = defaultdict(set)
    for rkey, loc in rows:
        if loc is not None and str(loc).strip():
            out[str(rkey)].add(str(loc))
    return out


def _execute_power_diff_queries(
    *,
    prev_con: duckdb.DuckDBPyConnection,
    curr_con: duckdb.DuckDBPyConnection,
    diff_con: duckdb.DuckDBPyConnection,
    prev_handle: _SourceHandle,
    curr_handle: _SourceHandle,
    mixed_mode: bool,
    include_assumed_open: bool,
    norm_entity_ids: list[str] | None,
    norm_rel_types: list[str] | None,
    entity_ids_set: set[str] | None,
    limit_per_category: int,
    diff_id: str,
) -> dict[str, Any]:
    prev_as_of = _release_as_of(prev_con, prev_handle)
    curr_as_of = _release_as_of(curr_con, curr_handle)

    filter_sql = ""
    if norm_entity_ids is not None:
        if not norm_entity_ids:
            entities_added_all: list[dict[str, Any]] = []
        else:
            lits = ", ".join(_sql_lit(eid) for eid in norm_entity_ids)
            filter_sql = f"IN ({lits})"
            entities_added_all = []
    else:
        entities_added_all = []

    if norm_entity_ids is None or norm_entity_ids:
        prev_ent_sql = _all_publishable_entities_sql(prev_con, prev_handle, entity_filter_sql=filter_sql)
        curr_ent_sql = _all_publishable_entities_sql(curr_con, curr_handle, entity_filter_sql=filter_sql)
        if mixed_mode:
            prev_ent_tbl = (
                prev_con.execute(prev_ent_sql).to_arrow_table()
                if prev_ent_sql is not None
                else pa.Table.from_pylist([], schema=_EMPTY_ENTITIES_SCHEMA)
            )
            curr_ent_tbl = (
                curr_con.execute(curr_ent_sql).to_arrow_table()
                if curr_ent_sql is not None
                else pa.Table.from_pylist([], schema=_EMPTY_ENTITIES_SCHEMA)
            )
            diff_con.register("__prev_entities", prev_ent_tbl)
            diff_con.register("__curr_entities", curr_ent_tbl)
            entities_added_all = _diff_entities_added_sql(
                diff_con,
                "SELECT * FROM __prev_entities",
                "SELECT * FROM __curr_entities",
            )
        else:
            entities_added_all = _diff_entities_added_sql(diff_con, prev_ent_sql, curr_ent_sql)

    entities_redirected_all = _diff_entities_redirected(
        prev_con, curr_con, prev_handle, curr_handle, entity_ids_set=entity_ids_set
    )
    entities_split_all = _diff_entities_split(
        prev_con, curr_con, prev_handle, curr_handle, entity_ids_set=entity_ids_set
    )

    prev_edge_sql = _publishable_edge_query(
        prev_con,
        prev_handle,
        include_assumed_open=include_assumed_open,
        entity_ids=norm_entity_ids,
        relationship_types=norm_rel_types,
    )
    curr_edge_sql = _publishable_edge_query(
        curr_con,
        curr_handle,
        include_assumed_open=include_assumed_open,
        entity_ids=norm_entity_ids,
        relationship_types=norm_rel_types,
    )

    raw_added: list[dict[str, Any]] = []
    raw_ended: list[dict[str, Any]] = []
    raw_reopened: list[dict[str, Any]] = []
    raw_conflicted: list[dict[str, Any]] = []

    if prev_edge_sql is not None or curr_edge_sql is not None:
        if mixed_mode:
            prev_e_tbl = (
                prev_con.execute(prev_edge_sql).to_arrow_table()
                if prev_edge_sql is not None
                else pa.Table.from_pylist([], schema=_EMPTY_EDGES_SCHEMA)
            )
            curr_e_tbl = (
                curr_con.execute(curr_edge_sql).to_arrow_table()
                if curr_edge_sql is not None
                else pa.Table.from_pylist([], schema=_EMPTY_EDGES_SCHEMA)
            )
            diff_con.register("__prev_edges", prev_e_tbl)
            diff_con.register("__curr_edges", curr_e_tbl)
            p_sql = "SELECT * FROM __prev_edges"
            c_sql = "SELECT * FROM __curr_edges"
        else:
            empty_edges = (
                "SELECT NULL::VARCHAR AS relationship_key, NULL::VARCHAR AS relationship_type, "
                "NULL::VARCHAR AS subject_kind, NULL::VARCHAR AS subject_entity_id, "
                "NULL::VARCHAR AS object_kind, NULL::VARCHAR AS object_entity_id, "
                "NULL::DATE AS valid_from, NULL::DATE AS valid_through, "
                "FALSE AS is_current, FALSE AS assumed_open, FALSE AS conflict, "
                "NULL::VARCHAR AS asserted_by WHERE FALSE"
            )
            p_sql = prev_edge_sql or empty_edges
            c_sql = curr_edge_sql or empty_edges

        diff_rows = diff_con.execute(
            f"WITH prev_e AS ({p_sql}), curr_e AS ({c_sql}) "
            f"SELECT "
            f"  coalesce(c.relationship_key, p.relationship_key) AS rkey, "
            f"  coalesce(c.relationship_type, p.relationship_type) AS rtype, "
            f"  coalesce(c.subject_kind, p.subject_kind) AS skind, "
            f"  coalesce(c.subject_entity_id, p.subject_entity_id) AS sid, "
            f"  coalesce(c.object_kind, p.object_kind) AS okind, "
            f"  coalesce(c.object_entity_id, p.object_entity_id) AS oid, "
            f"  p.relationship_key IS NOT NULL AS in_prev, "
            f"  c.relationship_key IS NOT NULL AS in_curr, "
            f"  p.valid_from AS p_vf, p.valid_through AS p_vt, "
            f"  coalesce(p.is_current, false) AS p_cur, "
            f"  coalesce(p.conflict, false) AS p_conf, "
            f"  p.asserted_by AS p_ab, "
            f"  c.valid_from AS c_vf, c.valid_through AS c_vt, "
            f"  coalesce(c.is_current, false) AS c_cur, "
            f"  coalesce(c.assumed_open, false) AS c_aopen, "
            f"  coalesce(c.conflict, false) AS c_conf, "
            f"  c.asserted_by AS c_ab "
            f"FROM prev_e p "
            f"FULL OUTER JOIN curr_e c ON c.relationship_key = p.relationship_key "
            f"WHERE (p.relationship_key IS NULL) "
            f"   OR (c.relationship_key IS NULL AND coalesce(p.is_current, false)) "
            f"   OR (coalesce(p.is_current, false) <> coalesce(c.is_current, false)) "
            f"   OR (coalesce(c.conflict, false) AND NOT coalesce(p.conflict, false)) "
            f"ORDER BY rtype ASC, rkey ASC"
        ).fetchall()

        for row in diff_rows:
            (
                rkey,
                rtype,
                skind,
                sid,
                okind,
                oid,
                in_prev,
                in_curr,
                _p_vf,
                p_vt,
                p_cur,
                p_conf,
                p_ab,
                c_vf,
                c_vt,
                c_cur,
                c_aopen,
                c_conf,
                c_ab,
            ) = row
            base_meta = {
                "relationship_key": str(rkey),
                "relationship_type": str(rtype),
                "_subject_kind": str(skind),
                "_subject_id": str(sid),
                "_object_kind": str(okind),
                "_object_id": str(oid),
            }
            if not in_prev and in_curr:
                raw_added.append(
                    {
                        **base_meta,
                        "valid_from": _to_iso_date(c_vf),
                        "valid_through": _to_iso_date(c_vt),
                        "is_current": bool(c_cur),
                        "assumed_open": bool(c_aopen),
                        "conflict": bool(c_conf),
                        "asserted_by": str(c_ab) if c_ab is not None else None,
                    }
                )
                if c_conf:
                    raw_conflicted.append(
                        {
                            **base_meta,
                            "valid_from": _to_iso_date(c_vf),
                            "valid_through": _to_iso_date(c_vt),
                            "asserted_by": str(c_ab) if c_ab is not None else None,
                        }
                    )
            elif in_prev and not in_curr:
                if p_cur:
                    raw_ended.append(
                        {
                            **base_meta,
                            "prev_valid_through": _to_iso_date(p_vt),
                            "curr_valid_through": None,
                            "conflict": False,
                            "asserted_by": str(p_ab) if p_ab is not None else None,
                        }
                    )
            else:
                if c_conf and not p_conf:
                    raw_conflicted.append(
                        {
                            **base_meta,
                            "valid_from": _to_iso_date(c_vf),
                            "valid_through": _to_iso_date(c_vt),
                            "asserted_by": str(c_ab) if c_ab is not None else None,
                        }
                    )
                if p_cur and not c_cur:
                    raw_ended.append(
                        {
                            **base_meta,
                            "prev_valid_through": _to_iso_date(p_vt),
                            "curr_valid_through": _to_iso_date(c_vt),
                            "conflict": bool(c_conf),
                            "asserted_by": str(c_ab or p_ab) if (c_ab or p_ab) is not None else None,
                        }
                    )
                elif not p_cur and c_cur:
                    raw_reopened.append(
                        {
                            **base_meta,
                            "prev_valid_through": _to_iso_date(p_vt),
                            "curr_valid_through": _to_iso_date(c_vt),
                            "valid_from": _to_iso_date(c_vf),
                            "assumed_open": bool(c_aopen),
                            "conflict": bool(c_conf),
                            "asserted_by": str(c_ab) if c_ab is not None else None,
                        }
                    )

    raw_added.sort(key=lambda r: (r["relationship_type"], r["relationship_key"]))
    raw_ended.sort(key=lambda r: (r["relationship_type"], r["relationship_key"]))
    raw_reopened.sort(key=lambda r: (r["relationship_type"], r["relationship_key"]))
    raw_conflicted.sort(key=lambda r: (r["relationship_type"], r["relationship_key"]))

    # Build full per-bucket lists BEFORE top-level slicing so alphabetically earlier predicates
    # NEVER starve ownership / lobbying / sanctions_exclusions buckets!
    raw_buckets: dict[str, list[tuple[str, dict[str, Any]]]] = {
        "ownership": [],
        "leadership": [],
        "lobbying": [],
        "sanctions_exclusions": [],
    }
    for change_kind, rlist in (
        ("added", raw_added),
        ("ended", raw_ended),
        ("reopened", raw_reopened),
        ("newly_conflicted", raw_conflicted),
    ):
        for item in rlist:
            bname = classify_power_diff_bucket(item["relationship_type"])
            if bname is not None:
                raw_buckets[bname].append((change_kind, item))

    bucket_totals = {bname: len(entries) for bname, entries in raw_buckets.items()}
    kept_bucket_raw: dict[str, list[tuple[str, dict[str, Any]]]] = {}
    for bname, entries in raw_buckets.items():
        entries.sort(key=lambda pair: (pair[0], pair[1]["relationship_type"], pair[1]["relationship_key"]))
        kept_bucket_raw[bname] = entries[:limit_per_category]

    kept_added = raw_added[:limit_per_category]
    kept_ended = raw_ended[:limit_per_category]
    kept_reopened = raw_reopened[:limit_per_category]
    kept_conflicted = raw_conflicted[:limit_per_category]

    # Collect endpoints and keys from BOTH top-level slices AND per-bucket slices!
    needed_entities: dict[str, set[str]] = defaultdict(set)
    curr_rkeys: set[str] = set()
    prev_rkeys: set[str] = set()
    touched_rtypes: set[str] = set()

    def _register_for_enrichment(item: dict[str, Any], *, is_ended: bool) -> None:
        needed_entities[item["_subject_kind"]].add(item["_subject_id"])
        needed_entities[item["_object_kind"]].add(item["_object_id"])
        touched_rtypes.add(item["relationship_type"])
        curr_rkeys.add(item["relationship_key"])
        if is_ended:
            prev_rkeys.add(item["relationship_key"])

    for item in kept_added:
        _register_for_enrichment(item, is_ended=False)
    for item in kept_ended:
        _register_for_enrichment(item, is_ended=True)
    for item in kept_reopened:
        _register_for_enrichment(item, is_ended=False)
    for item in kept_conflicted:
        _register_for_enrichment(item, is_ended=False)
    for entries in kept_bucket_raw.values():
        for ckind, item in entries:
            _register_for_enrichment(item, is_ended=(ckind == "ended"))

    entity_map = _fetch_entity_names_for_diff(prev_con, curr_con, curr_handle, prev_handle, needed_entities)
    curr_locs = _fetch_diff_episode_locators(
        curr_con,
        curr_handle,
        curr_rkeys,
        relationship_types=touched_rtypes if touched_rtypes else None,
    )
    prev_locs = _fetch_diff_episode_locators(
        prev_con,
        prev_handle,
        prev_rkeys,
        relationship_types=touched_rtypes if touched_rtypes else None,
    )

    all_locators: set[str] = set()

    def _enrich_edge(item: dict[str, Any], *, include_prev_locs: bool = False) -> dict[str, Any] | None:
        subj = entity_map.get(item["_subject_id"])
        obj = entity_map.get(item["_object_id"])
        # Fail-closed defense in depth: never emit an edge with unverified/non-publishable endpoint!
        if subj is None or obj is None:
            return None
        rkey = item["relationship_key"]
        loc_set = set(curr_locs.get(rkey, ()))
        if include_prev_locs:
            loc_set.update(prev_locs.get(rkey, ()))
        locs = sorted(loc_set)
        all_locators.update(locs)
        clean = {k: v for k, v in item.items() if not k.startswith("_")}
        clean["subject"] = dict(subj)
        clean["object"] = dict(obj)
        clean["locators"] = locs
        return clean

    edges_added = [e for r in kept_added if (e := _enrich_edge(r)) is not None]
    edges_ended = [e for r in kept_ended if (e := _enrich_edge(r, include_prev_locs=True)) is not None]
    edges_reopened = [e for r in kept_reopened if (e := _enrich_edge(r)) is not None]
    edges_newly_conflicted = [e for r in kept_conflicted if (e := _enrich_edge(r)) is not None]

    buckets: dict[str, list[dict[str, Any]]] = {
        "ownership": [],
        "leadership": [],
        "lobbying": [],
        "sanctions_exclusions": [],
    }
    for bname, entries in kept_bucket_raw.items():
        for ckind, item in entries:
            enriched = _enrich_edge(item, include_prev_locs=(ckind == "ended"))
            if enriched is not None:
                buckets[bname].append({"change_kind": ckind, **enriched})

    return {
        "schema_version": SCHEMA_VERSION,
        "diff_id": diff_id,
        "rollup_granularity": "release",
        "prev_release": {
            "release_id": prev_handle.release_id,
            "lock_sha256": prev_handle.lock_sha256,
            "published_at": prev_handle.published_at,
            "as_of": prev_as_of,
        },
        "curr_release": {
            "release_id": curr_handle.release_id,
            "lock_sha256": curr_handle.lock_sha256,
            "published_at": curr_handle.published_at,
            "as_of": curr_as_of,
        },
        "summary": {
            "entities_added": len(entities_added_all),
            "entities_redirected": len(entities_redirected_all),
            "entities_split": len(entities_split_all),
            "edges_added": len(raw_added),
            "edges_ended": len(raw_ended),
            "edges_reopened": len(raw_reopened),
            "edges_newly_conflicted": len(raw_conflicted),
            "leadership_changes": bucket_totals["leadership"],
            "ownership_changes": bucket_totals["ownership"],
            "lobbying_changes": bucket_totals["lobbying"],
            "sanctions_exclusions_changes": bucket_totals["sanctions_exclusions"],
        },
        "entities_added": entities_added_all[:limit_per_category],
        "entities_redirected": entities_redirected_all[:limit_per_category],
        "entities_split": entities_split_all[:limit_per_category],
        "edges_added": edges_added,
        "edges_ended": edges_ended,
        "edges_reopened": edges_reopened,
        "edges_newly_conflicted": edges_newly_conflicted,
        "buckets": buckets,
        "locators": sorted(all_locators),
        "privacy": {
            "audience": "publishable",
            "contains_private_individuals": False,
            "statutory_notice": curr_handle.statutory_notice,
        },
    }


@contextlib.contextmanager
def _acquire_handles_in_order(
    first: _SourceHandle,
    second: _SourceHandle,
) -> Any:
    """Acquire handle locks in deterministic id() order, deduplicating identical handles."""
    handles = [first] if first is second else sorted((first, second), key=id)
    with contextlib.ExitStack() as stack:
        for h in handles:
            stack.enter_context(h.lock)
        yield


def power_diff(
    prev_source: DossierSource,
    curr_source: DossierSource,
    *,
    include_assumed_open: bool = False,
    entity_ids: Sequence[str] | None = None,
    relationship_types: Sequence[str] | None = None,
    limit_per_category: int = 500,
) -> dict[str, Any]:
    """Compute a deterministic ``spicyentities.power_diff.v1`` diff between two releases."""
    if limit_per_category < 1:
        raise ValueError("limit_per_category must be >= 1")

    norm_entity_ids = (
        sorted({str(e).strip() for e in entity_ids if str(e).strip()})
        if entity_ids is not None
        else None
    )
    norm_rel_types = (
        sorted({str(r).strip() for r in relationship_types if str(r).strip()})
        if relationship_types is not None
        else None
    )
    entity_ids_set = set(norm_entity_ids) if norm_entity_ids is not None else None

    prev_handle = _open_source(prev_source)
    curr_handle = _open_source(curr_source)

    # Preserve None vs [] distinctly in diff_id hash input!
    diff_key_payload = json.dumps(
        {
            "prev_lock": prev_handle.lock_sha256,
            "curr_lock": curr_handle.lock_sha256,
            "prev_release": prev_handle.release_id,
            "curr_release": curr_handle.release_id,
            "include_assumed_open": bool(include_assumed_open),
            "entity_ids": norm_entity_ids,
            "relationship_types": norm_rel_types,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    diff_id = sha256(diff_key_payload).hexdigest()[:16]

    prev_is_local = prev_handle.read_mode == "local_parquet"
    curr_is_local = curr_handle.read_mode == "local_parquet"
    mixed_mode = prev_is_local != curr_is_local

    if mixed_mode:
        # Strict trust-domain isolation: local side reads on hardened local connection,
        # remote side reads on hardened remote connection (disabled_filesystems='LocalFileSystem'),
        # and diff joins run on a third memory-only locked connection!
        diff_con = _open_memory_only_connection()
        try:
            with _acquire_handles_in_order(prev_handle, curr_handle):
                return _execute_power_diff_queries(
                    prev_con=prev_handle.con,
                    curr_con=curr_handle.con,
                    diff_con=diff_con,
                    prev_handle=prev_handle,
                    curr_handle=curr_handle,
                    mixed_mode=True,
                    include_assumed_open=include_assumed_open,
                    norm_entity_ids=norm_entity_ids,
                    norm_rel_types=norm_rel_types,
                    entity_ids_set=entity_ids_set,
                    limit_per_category=limit_per_category,
                    diff_id=diff_id,
                )
        finally:
            diff_con.close()

    shared_con = _open_same_domain_connection(prev_handle, curr_handle)
    try:
        with _acquire_handles_in_order(prev_handle, curr_handle):
            return _execute_power_diff_queries(
                prev_con=shared_con,
                curr_con=shared_con,
                diff_con=shared_con,
                prev_handle=prev_handle,
                curr_handle=curr_handle,
                mixed_mode=False,
                include_assumed_open=include_assumed_open,
                norm_entity_ids=norm_entity_ids,
                norm_rel_types=norm_rel_types,
                entity_ids_set=entity_ids_set,
                limit_per_category=limit_per_category,
                diff_id=diff_id,
            )
    finally:
        shared_con.close()


def _fmt_entity(obj: Mapping[str, Any] | None) -> str:
    if not obj:
        return "`unknown`"
    name = obj.get("canonical_name")
    eid = obj.get("entity_id") or "unknown"
    if name:
        return f"{name} (`{eid}`)"
    return f"`{eid}`"


def render_power_diff_markdown(diff: Mapping[str, Any]) -> str:
    """Render a deterministic GitHub-Flavored Markdown changelog from ``power_diff()`` output."""
    prev_rel = diff.get("prev_release") or {}
    curr_rel = diff.get("curr_release") or {}
    summary = diff.get("summary") or {}
    privacy = diff.get("privacy") or {}

    lines: list[str] = [
        f"# SpicyEntities Power Diff (`{diff.get('diff_id', '')}`)",
        "",
        f"- **Granularity:** `{diff.get('rollup_granularity', 'release')}`",
        f"- **Previous Release:** `{prev_rel.get('release_id', '')}` (as of `{prev_rel.get('as_of') or 'n/a'}`)",
        f"- **Current Release:** `{curr_rel.get('release_id', '')}` (as of `{curr_rel.get('as_of') or 'n/a'}`)",
        "",
        "## Summary",
        "",
        "| Category | Count |",
        "| --- | ---: |",
        f"| Entities Added | {summary.get('entities_added', 0)} |",
        f"| Entities Redirected | {summary.get('entities_redirected', 0)} |",
        f"| Entities Split | {summary.get('entities_split', 0)} |",
        f"| Edges Added | {summary.get('edges_added', 0)} |",
        f"| Edges Ended | {summary.get('edges_ended', 0)} |",
        f"| Edges Reopened | {summary.get('edges_reopened', 0)} |",
        f"| Edges Newly Conflicted | {summary.get('edges_newly_conflicted', 0)} |",
        f"| Ownership Changes | {summary.get('ownership_changes', 0)} |",
        f"| Leadership Changes | {summary.get('leadership_changes', 0)} |",
        f"| Lobbying Changes | {summary.get('lobbying_changes', 0)} |",
        f"| Sanctions & Exclusions Changes | {summary.get('sanctions_exclusions_changes', 0)} |",
        "",
    ]

    def _add_entity_added_section(items: Sequence[Mapping[str, Any]]) -> None:
        if not items:
            return
        lines.extend(["## Entities Added", ""])
        for it in items:
            lines.append(
                f"- **{it.get('canonical_name') or it.get('entity_id')}** (`{it.get('entity_id')}`, "
                f"{it.get('entity_kind')}, role/kind: `{it.get('role_or_kind') or 'n/a'}`)"
            )
        lines.append("")

    def _add_redirect_section(items: Sequence[Mapping[str, Any]]) -> None:
        if not items:
            return
        lines.extend(["## Entities Redirected", ""])
        for it in items:
            since = f", since `{it.get('since')}`" if it.get("since") else ""
            reason = f" ({it.get('reason')})" if it.get("reason") else ""
            lines.append(f"- `{it.get('superseded_id')}` -> `{it.get('current_id')}`{reason}{since}")
        lines.append("")

    def _add_split_section(items: Sequence[Mapping[str, Any]]) -> None:
        if not items:
            return
        lines.extend(["## Entities Split", ""])
        for it in items:
            succs = ", ".join(f"`{s}`" for s in (it.get("split_successors") or ()))
            lines.append(f"- `{it.get('entity_id')}` ({it.get('entity_kind')}) -> {succs}")
        lines.append("")

    def _add_edge_section(title: str, items: Sequence[Mapping[str, Any]], detail_fn: Any) -> None:
        if not items:
            return
        lines.extend([f"## {title}", ""])
        for it in items:
            subj = _fmt_entity(it.get("subject"))
            obj = _fmt_entity(it.get("object"))
            rtype = it.get("relationship_type")
            detail = detail_fn(it)
            locs = it.get("locators") or ()
            loc_str = f" | locators: {', '.join(f'`{loc}`' for loc in locs)}" if locs else ""
            lines.append(f"- {subj} --`{rtype}`--> {obj} ({detail}){loc_str}")
        lines.append("")

    _add_entity_added_section(diff.get("entities_added") or ())
    _add_redirect_section(diff.get("entities_redirected") or ())
    _add_split_section(diff.get("entities_split") or ())

    _add_edge_section(
        "Edges Added",
        diff.get("edges_added") or (),
        lambda it: (
            f"valid_from=`{it.get('valid_from') or 'n/a'}`, "
            f"valid_through=`{it.get('valid_through') or 'open'}`"
            + (", conflict=true" if it.get("conflict") else "")
            + (", assumed_open=true" if it.get("assumed_open") else "")
        ),
    )
    _add_edge_section(
        "Edges Ended",
        diff.get("edges_ended") or (),
        lambda it: (
            f"prev_valid_through=`{it.get('prev_valid_through') or 'open'}`, "
            f"curr_valid_through=`{it.get('curr_valid_through') or 'removed'}`"
            + (", conflict=true" if it.get("conflict") else "")
        ),
    )
    _add_edge_section(
        "Edges Reopened",
        diff.get("edges_reopened") or (),
        lambda it: (
            f"prev_valid_through=`{it.get('prev_valid_through') or 'n/a'}`, "
            f"curr_valid_through=`{it.get('curr_valid_through') or 'open'}`"
            + (", conflict=true" if it.get("conflict") else "")
        ),
    )
    _add_edge_section(
        "Edges Newly Conflicted",
        diff.get("edges_newly_conflicted") or (),
        lambda it: (
            f"valid_from=`{it.get('valid_from') or 'n/a'}`, "
            f"valid_through=`{it.get('valid_through') or 'open'}`"
        ),
    )

    lines.extend(
        [
            "## Privacy & Provenance",
            "",
            f"- **Audience:** `{privacy.get('audience', 'publishable')}` "
            f"(contains_private_individuals=`{privacy.get('contains_private_individuals', False)}`)",
            f"- **Statutory Notice:** {privacy.get('statutory_notice', '')}",
        ]
    )
    return "\n".join(lines).rstrip() + "\n"


def _validate_release_id(raw: Any, *, label: str) -> str:
    """Validate a SpicyEntities release identifier (e.g. ``urn:spicyentities:release:...`` or slug)."""
    if not isinstance(raw, str):
        raise ValueError(f"Invalid {label}: expected non-empty string release_id, got {raw!r}")
    if (
        not raw
        or len(raw) > MAX_RELEASE_ID_CHARS
        or any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in raw)
    ):
        raise ValueError(f"Invalid {label}: release_id {raw!r} must be non-empty without whitespace or control chars")
    return raw


def _extract_required_release_id(
    entry: Mapping[str, Any],
    *,
    camel_key: str,
    snake_key: str,
    label: str,
) -> str:
    values: list[str] = []
    for key in (camel_key, snake_key):
        if key in entry and entry[key] is not None:
            values.append(_validate_release_id(entry[key], label=f"{label}.{key}"))
    if not values:
        raise ValueError(f"Missing {label}.{camel_key}/{snake_key}")
    if len(values) == 2 and values[0] != values[1]:
        raise ValueError(f"Conflicting {label}.{camel_key} ({values[0]!r}) and {label}.{snake_key} ({values[1]!r})")
    return values[0]


def _safe_release_filename_slug(release_id: str) -> str:
    """Derive a deterministic, collision-resistant filename slug (<= 56 chars, ``[A-Za-z0-9._-]``).

    Preserves short safe slugs verbatim while hashing colon-delimited URNs or long IDs into
    ``<readable-prefix>-<sha256[:12]>`` so ``<prev>__to__<curr>.v1.json`` always fits <= 126 chars
    and matches ``ddk_sidecar._SAFE_PART_RE`` and ``spicy_regs._REMOTE_PATH_RE``.
    """
    rid = _validate_release_id(release_id, label="release_id")
    if _SAFE_FILENAME_SLUG_RE.fullmatch(rid) and ".." not in rid:
        return rid
    digest12 = sha256(rid.encode("utf-8")).hexdigest()[:12]
    cleaned = _NON_SLUG_CHARS_RE.sub("-", rid).strip("-_")
    prefix = cleaned[:43].rstrip("-_")
    return f"{prefix}-{digest12}" if prefix else f"rel-{digest12}"


def _validate_safe_rel_prefix(rel_prefix: str) -> str:
    clean = rel_prefix.strip("/")
    if not clean:
        return ""
    if "\\" in clean:
        raise ValueError(f"Invalid rel_prefix {rel_prefix!r}: backslash refused")
    for seg in clean.split("/"):
        if seg in ("", ".", "..") or not _SAFE_PATH_SEGMENT_RE.fullmatch(seg):
            raise ValueError(f"Invalid rel_prefix segment {seg!r} in {rel_prefix!r}")
    return clean


def _validate_base_http_url(base_url: str) -> tuple[str, tuple[str, str]]:
    if not isinstance(base_url, str) or not base_url.strip():
        raise ValueError("base_url must be a non-empty HTTP(S) URL")
    clean = base_url.strip().rstrip("/")
    parsed = urlsplit(clean)
    if (
        parsed.scheme not in ("https", "http")
        or not parsed.netloc
        or parsed.username is not None
        or parsed.password is not None
        or "@" in parsed.netloc
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError(f"Invalid base_url for power_diff artifacts: {base_url!r}")
    return clean, (parsed.scheme.lower(), parsed.netloc.lower())


def _validate_history_diff_path(raw_path: Any, *, clean_prefix: str, label: str) -> str:
    if not isinstance(raw_path, str) or not raw_path or raw_path.startswith("/") or "\\" in raw_path:
        raise ValueError(f"Invalid {label}.path {raw_path!r}: relative POSIX path required")
    segments = raw_path.split("/")
    for seg in segments:
        if seg in ("", ".", "..") or not _SAFE_PATH_SEGMENT_RE.fullmatch(seg):
            raise ValueError(f"Invalid {label}.path {raw_path!r}: unsafe or traversal segment {seg!r}")
    allowed_prefixes = (
        (f"{clean_prefix}/{POWER_DIFF_DIR}/", f"{POWER_DIFF_DIR}/")
        if clean_prefix
        else (f"{POWER_DIFF_DIR}/",)
    )
    if not raw_path.startswith(allowed_prefixes):
        raise ValueError(
            f"Invalid {label}.path {raw_path!r}: must stay under {allowed_prefixes!r}"
        )
    if not raw_path.endswith(".json") or raw_path.endswith("/index.json") or raw_path == "index.json":
        raise ValueError(f"Invalid {label}.path {raw_path!r}: diff artifact must end with '.json' (not index.json)")
    return raw_path


def _validate_history_diff_url(
    raw_url: Any,
    *,
    clean_base: str,
    base_origin: tuple[str, str],
    rel_path: str,
    label: str,
) -> str:
    expected_url = f"{clean_base}/{rel_path}"
    if raw_url is None:
        return expected_url
    if not isinstance(raw_url, str) or not raw_url.strip() or raw_url != raw_url.strip():
        raise ValueError(f"Invalid {label}.url: expected non-empty same-origin URL string, got {raw_url!r}")
    parsed = urlsplit(raw_url)
    if (
        (parsed.scheme.lower(), parsed.netloc.lower()) != base_origin
        or parsed.username is not None
        or parsed.password is not None
        or "@" in parsed.netloc
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError(f"Fail-closed URL refusal: {label}.url {raw_url!r} violates same-origin invariants")
    if raw_url != expected_url:
        raise ValueError(f"Fail-closed URL refusal: {label}.url {raw_url!r} != expected {expected_url!r}")
    return raw_url


def write_power_diff_artifacts(
    prev_source: DossierSource,
    curr_source: DossierSource,
    output_dir: Path,
    *,
    rel_prefix: str,
    base_url: str,
    existing_history: Sequence[Mapping[str, Any]] | None = None,
    include_assumed_open: bool = False,
    limit_per_category: int = 500,
) -> dict[str, Any]:
    """Compute and atomically write static publishable ``power_diff`` JSON + ``index.json`` artifacts.

    Returns a dict with ``powerDiff`` (ready for ``publication.v2.json``), ``diff`` (the
    computed ``spicyentities.power_diff.v1`` document), and ``written_files`` (``Path -> sha256``).
    """
    clean_prefix = _validate_safe_rel_prefix(rel_prefix)
    clean_base, base_origin = _validate_base_http_url(base_url)

    diff = power_diff(
        prev_source,
        curr_source,
        include_assumed_open=include_assumed_open,
        limit_per_category=limit_per_category,
    )
    if diff.get("schema_version") != SCHEMA_VERSION:
        raise ValueError(f"Unexpected power_diff schema_version: {diff.get('schema_version')!r}")
    privacy = diff.get("privacy")
    if (
        not isinstance(privacy, Mapping)
        or privacy.get("audience") != "publishable"
        or privacy.get("contains_private_individuals") is not False
    ):
        raise ValueError("Fail-closed privacy refusal: power_diff artifact must be publishable with zero private individuals")

    raw_prev_rel = (diff.get("prev_release") or {}).get("release_id")
    raw_curr_rel = (diff.get("curr_release") or {}).get("release_id")
    prev_rel = _validate_release_id(
        raw_prev_rel.strip() if isinstance(raw_prev_rel, str) else raw_prev_rel,
        label="prev_release.release_id",
    )
    curr_rel = _validate_release_id(
        raw_curr_rel.strip() if isinstance(raw_curr_rel, str) else raw_curr_rel,
        label="curr_release.release_id",
    )
    prev_slug = _safe_release_filename_slug(prev_rel)
    curr_slug = _safe_release_filename_slug(curr_rel)

    diff_filename = f"{prev_slug}__to__{curr_slug}.v1.json"
    diff_rel = f"{clean_prefix}/{POWER_DIFF_DIR}/{diff_filename}" if clean_prefix else f"{POWER_DIFF_DIR}/{diff_filename}"
    index_rel = f"{clean_prefix}/{POWER_DIFF_DIR}/index.json" if clean_prefix else f"{POWER_DIFF_DIR}/index.json"

    diff_bytes = (json.dumps(diff, indent=2, sort_keys=True) + "\n").encode("utf-8")
    if len(diff_bytes) > MAX_POWER_DIFF_JSON_BYTES:
        raise ValueError(
            f"power_diff artifact ({len(diff_bytes)} bytes) exceeds cap ({MAX_POWER_DIFF_JSON_BYTES} bytes)"
        )
    diff_sha = sha256(diff_bytes).hexdigest()

    latest_pin: dict[str, Any] = {
        "path": diff_rel,
        "url": f"{clean_base}/{diff_rel}",
        "sha256": diff_sha,
        "bytes": len(diff_bytes),
        "prevReleaseId": prev_rel,
        "currReleaseId": curr_rel,
    }

    published_at = (diff.get("curr_release") or {}).get("published_at")
    latest_index_entry: dict[str, Any] = {
        "diff_id": diff["diff_id"],
        "prev_release_id": prev_rel,
        "curr_release_id": curr_rel,
        "prevReleaseId": prev_rel,
        "currReleaseId": curr_rel,
        **({"published_at": published_at} if isinstance(published_at, str) and published_at else {}),
        "path": diff_rel,
        "url": f"{clean_base}/{diff_rel}",
        "sha256": diff_sha,
        "bytes": len(diff_bytes),
    }

    history_pins: list[dict[str, Any]] = [dict(latest_pin)]
    index_entries: list[dict[str, Any]] = [latest_index_entry]
    seen_pairs: set[tuple[str, str]] = {(prev_rel, curr_rel)}
    if existing_history is not None:
        for idx, item in enumerate(existing_history):
            label = f"existing_history[{idx}]"
            if not isinstance(item, Mapping):
                raise ValueError(f"Invalid {label}: expected mapping, got {type(item).__name__}")
            if "audience" in item and item["audience"] != "publishable":
                raise ValueError(f"Fail-closed privacy refusal: {label}.audience != 'publishable'")
            p_id = _extract_required_release_id(
                item, camel_key="prevReleaseId", snake_key="prev_release_id", label=label
            )
            c_id = _extract_required_release_id(
                item, camel_key="currReleaseId", snake_key="curr_release_id", label=label
            )
            p_path = _validate_history_diff_path(item.get("path"), clean_prefix=clean_prefix, label=label)
            p_url = _validate_history_diff_url(
                item.get("url"),
                clean_base=clean_base,
                base_origin=base_origin,
                rel_path=p_path,
                label=label,
            )
            p_sha = item.get("sha256")
            if not isinstance(p_sha, str) or not _HEX64_RE.fullmatch(p_sha):
                raise ValueError(f"Invalid {label}.sha256: {p_sha!r}")
            p_bytes = item.get("bytes")
            if (
                isinstance(p_bytes, bool)
                or not isinstance(p_bytes, int)
                or p_bytes <= 0
                or p_bytes > MAX_POWER_DIFF_JSON_BYTES
            ):
                raise ValueError(
                    f"Invalid {label}.bytes: expected int in 1..{MAX_POWER_DIFF_JSON_BYTES}, got {p_bytes!r}"
                )
            if (p_id, c_id) in seen_pairs or len(history_pins) >= MAX_POWER_DIFF_HISTORY:
                continue
            seen_pairs.add((p_id, c_id))
            pin = {
                "path": p_path,
                "url": p_url,
                "sha256": p_sha,
                "bytes": p_bytes,
                "prevReleaseId": p_id,
                "currReleaseId": c_id,
            }
            history_pins.append(pin)
            hist_pub_at = item.get("published_at")
            index_entries.append(
                {
                    **({"diff_id": str(item["diff_id"])} if isinstance(item.get("diff_id"), str) and item["diff_id"] else {}),
                    "prev_release_id": p_id,
                    "curr_release_id": c_id,
                    **({"published_at": hist_pub_at} if isinstance(hist_pub_at, str) and hist_pub_at else {}),
                    **pin,
                }
            )

    index_doc: dict[str, Any] = {
        "schema_version": POWER_DIFF_INDEX_SCHEMA_VERSION,
        "audience": "publishable",
        "latest": latest_index_entry,
        "diffs": index_entries,
        "entries": index_entries,
    }
    index_bytes = (json.dumps(index_doc, indent=2, sort_keys=True) + "\n").encode("utf-8")
    if len(index_bytes) > MAX_POWER_DIFF_JSON_BYTES:
        raise ValueError(
            f"power_diff index ({len(index_bytes)} bytes) exceeds cap ({MAX_POWER_DIFF_JSON_BYTES} bytes)"
        )
    index_sha = sha256(index_bytes).hexdigest()

    pd_dir = Path(output_dir) / POWER_DIFF_DIR
    pd_dir.mkdir(parents=True, exist_ok=True)
    diff_path = pd_dir / diff_filename
    index_path = pd_dir / "index.json"
    with tempfile.TemporaryDirectory(prefix=".power-diff-", dir=pd_dir) as work:
        staged_diff = Path(work) / diff_filename
        staged_index = Path(work) / "index.json"
        staged_diff.write_bytes(diff_bytes)
        staged_index.write_bytes(index_bytes)
        os.replace(staged_diff, diff_path)
        os.replace(staged_index, index_path)

    power_diff_block: dict[str, Any] = {
        "audience": "publishable",
        "latest": latest_pin,
        "index": {
            "path": index_rel,
            "url": f"{clean_base}/{index_rel}",
            "sha256": index_sha,
            "bytes": len(index_bytes),
        },
        "history": history_pins,
    }
    return {
        "powerDiff": power_diff_block,
        "diff": diff,
        "written_files": {
            diff_path.resolve(): diff_sha,
            index_path.resolve(): index_sha,
        },
    }


def _source_from_cli_arg(
    raw: str,
    *,
    user_agent: str,
    allow_insecure_http: bool,
) -> DossierSource:
    text = raw.strip()
    low = text.lower()
    if low.startswith(("https://", "http://")):
        if low.endswith("/current.json") or low.endswith("current.json"):
            return DossierSource(
                iceberg_pointer_url=text,
                user_agent=user_agent,
                allow_insecure_http=allow_insecure_http,
            )
        return DossierSource(
            publication_url=text,
            user_agent=user_agent,
            allow_insecure_http=allow_insecure_http,
        )
    return DossierSource(
        public_dir=Path(text),
        user_agent=user_agent,
        allow_insecure_http=allow_insecure_http,
    )


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m spicyentities.power_diff",
        description="Compute an incremental publishable changelog between two SpicyEntities releases.",
    )
    parser.add_argument("--prev", required=True, help="Previous release directory, publication URL, or Iceberg pointer URL")
    parser.add_argument("--curr", required=True, help="Current release directory, publication URL, or Iceberg pointer URL")
    parser.add_argument(
        "--entity-id",
        action="append",
        dest="entity_ids",
        default=None,
        help="Filter diff to specific entity ID(s) (repeatable)",
    )
    parser.add_argument(
        "--relationship-type",
        action="append",
        dest="relationship_types",
        default=None,
        help="Filter diff to specific relationship_type(s) (repeatable)",
    )
    parser.add_argument("--include-assumed-open", action="store_true", help="Include assumed_open edges")
    parser.add_argument("--limit-per-category", type=int, default=500)
    parser.add_argument("--user-agent", default=DEFAULT_USER_AGENT)
    parser.add_argument(
        "--allow-insecure-http",
        action="store_true",
        help="Allow plain http:// URLs (for local loopback testing only)",
    )
    parser.add_argument(
        "--format",
        choices=("json", "markdown"),
        default="json",
        dest="output_format",
        help="Output format (default: json)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_arg_parser()
    args = parser.parse_args(argv)
    prev_src = _source_from_cli_arg(
        args.prev,
        user_agent=args.user_agent,
        allow_insecure_http=bool(args.allow_insecure_http),
    )
    curr_src = _source_from_cli_arg(
        args.curr,
        user_agent=args.user_agent,
        allow_insecure_http=bool(args.allow_insecure_http),
    )
    diff = power_diff(
        prev_src,
        curr_src,
        include_assumed_open=bool(args.include_assumed_open),
        entity_ids=args.entity_ids,
        relationship_types=args.relationship_types,
        limit_per_category=args.limit_per_category,
    )
    if args.output_format == "markdown":
        print(render_power_diff_markdown(diff), end="")
    else:
        print(json.dumps(diff, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
