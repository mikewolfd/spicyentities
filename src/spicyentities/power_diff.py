"""Incremental release changelog engine (``TG-RAG`` / ``WorldDB`` leaf-diff style) for SpicyEntities.

Compares two SpicyEntities releases (``prev_source`` -> ``curr_source``) across any combination of
local ``publication.v1/v2`` Parquet exports, remote HTTPS Range ``publication.v1/v2`` manifests,
or remote Iceberg pointers (``iceberg_scan``), producing a deterministic
``spicyentities.power_diff.v1`` structured diff and optional Markdown digest.

Privacy invariant (fail-closed): every queried table on both releases enforces
``audience = 'publishable'``. Private individuals and ``internal_evidence_only`` entities,
redirects, edges, and episode locators are excluded fail-closed and never appear in diffs.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import defaultdict
from collections.abc import Collection, Mapping, Sequence
from hashlib import sha256
from pathlib import Path
from typing import Any

import duckdb

from .dossier import (
    DEFAULT_USER_AGENT,
    DossierSource,
    _open_source,
    _parse_split_ids,
    _SourceHandle,
    _sql_lit,
    _to_iso_date,
    classify_power_diff_bucket,
)

SCHEMA_VERSION = "spicyentities.power_diff.v1"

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


def _open_diff_connection(prev: _SourceHandle, curr: _SourceHandle) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection hardened for the exact read modes of prev and curr."""
    if prev.read_mode == "local_parquet" and curr.read_mode == "local_parquet":
        allowed = sorted(set(prev.local_allowed_paths()) | set(curr.local_allowed_paths()))
        con = duckdb.connect(":memory:", config={"threads": 4})
        allowed_sql = "[" + ", ".join(_sql_lit(p) for p in allowed) + "]"
        con.execute(f"SET allowed_paths = {allowed_sql}")
        con.execute("SET enable_external_access = false")
        con.execute("SET lock_configuration = true")
        return con

    ua = curr.source.user_agent.strip() or prev.source.user_agent.strip() or DEFAULT_USER_AGENT
    con = duckdb.connect(
        ":memory:",
        config={
            "threads": 4,
            "custom_user_agent": ua,
        },
    )
    con.execute("LOAD httpfs")
    con.execute("SET http_keep_alive = true")
    con.execute("SET enable_http_metadata_cache = true")
    if prev.read_mode == "iceberg_scan" or curr.read_mode == "iceberg_scan":
        con.execute("LOAD iceberg")
    return con


def _release_as_of(con: duckdb.DuckDBPyConnection, handle: _SourceHandle) -> str | None:
    for tbl in ("entity_resolution", "projected_relationships"):
        if not handle.has_table(tbl):
            continue
        expr = handle.table_expr(tbl)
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
) -> tuple[str, list[Any]] | None:
    """Build a UNION ALL query yielding (entity_id, entity_kind, canonical_name, role_or_kind)."""
    branches: list[str] = []
    params: list[Any] = []

    if handle.has_table("people"):
        expr = handle.table_expr("people")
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
        expr = handle.table_expr("organizations")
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
        expr = handle.table_expr("government_units")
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
    return " UNION ALL ".join(branches), params


def _diff_entities_added(
    con: duckdb.DuckDBPyConnection,
    prev: _SourceHandle,
    curr: _SourceHandle,
    *,
    entity_ids: list[str] | None,
) -> list[dict[str, Any]]:
    filter_sql = ""
    if entity_ids is not None:
        if not entity_ids:
            return []
        lits = ", ".join(_sql_lit(eid) for eid in entity_ids)
        filter_sql = f"IN ({lits})"

    curr_q = _all_publishable_entities_sql(con, curr, entity_filter_sql=filter_sql)
    if curr_q is None:
        return []
    curr_sql, _ = curr_q

    prev_q = _all_publishable_entities_sql(con, prev, entity_filter_sql=filter_sql)
    if prev_q is None:
        rows = con.execute(
            f"SELECT entity_id, entity_kind, canonical_name, role_or_kind "
            f"FROM ({curr_sql}) c ORDER BY entity_kind ASC, entity_id ASC"
        ).fetchall()
    else:
        prev_sql, _ = prev_q
        rows = con.execute(
            f"WITH prev_ent AS (SELECT DISTINCT entity_id FROM ({prev_sql})), "
            f"     curr_ent AS ({curr_sql}) "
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
    """Return mapping superseded_id -> (current_id, reason, since_iso) for publishable entities only."""
    redirects: dict[str, tuple[str, str | None, str | None]] = {}

    pub_res_sql: str | None = None
    if handle.has_table("entity_resolution"):
        res_expr = handle.table_expr("entity_resolution")
        if res_expr is not None:
            res_aud = handle.audience_predicate("entity_resolution", con=con)
            pub_res_sql = f"SELECT entity_id FROM {res_expr} WHERE {res_aud}"

    if handle.has_table("entity_redirects"):
        redir_expr = handle.table_expr("entity_redirects")
        if redir_expr is not None:
            redir_aud = handle.audience_predicate("entity_redirects", alias="r", con=con)
            if pub_res_sql is not None:
                rows = con.execute(
                    f"WITH pub_ids AS ({pub_res_sql}) "
                    f"SELECT r.superseded_id, r.current_id, r.reason, r.since "
                    f"FROM {redir_expr} r "
                    f"JOIN pub_ids ps ON ps.entity_id = r.superseded_id "
                    f"JOIN pub_ids pc ON pc.entity_id = r.current_id "
                    f"WHERE {redir_aud}"
                ).fetchall()
            else:
                rows = con.execute(
                    f"SELECT r.superseded_id, r.current_id, r.reason, r.since "
                    f"FROM {redir_expr} r WHERE {redir_aud}"
                ).fetchall()
            for sup_id, cur_id, reason, since in rows:
                if sup_id and cur_id:
                    redirects[str(sup_id)] = (
                        str(cur_id),
                        str(reason) if reason is not None else None,
                        _to_iso_date(since),
                    )

    # Also inspect entity_resolution for redirected rows not listed in entity_redirects.
    if handle.has_table("entity_resolution"):
        res_expr = handle.table_expr("entity_resolution")
        if res_expr is not None:
            res_aud = handle.audience_predicate("entity_resolution", alias="e", con=con)
            rows = con.execute(
                f"WITH pub_ids AS (SELECT entity_id FROM {res_expr} WHERE {handle.audience_predicate('entity_resolution', con=con)}) "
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
    con: duckdb.DuckDBPyConnection,
    prev: _SourceHandle,
    curr: _SourceHandle,
    *,
    entity_ids_set: set[str] | None,
) -> list[dict[str, Any]]:
    prev_redirs = _load_publishable_redirects(con, prev)
    curr_redirs = _load_publishable_redirects(con, curr)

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
    res_expr = handle.table_expr("entity_resolution")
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
    con: duckdb.DuckDBPyConnection,
    prev: _SourceHandle,
    curr: _SourceHandle,
    *,
    entity_ids_set: set[str] | None,
) -> list[dict[str, Any]]:
    prev_splits = _load_publishable_splits(con, prev)
    curr_splits = _load_publishable_splits(con, curr)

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
    """Build SQL selecting publishable edges whose endpoints are ALSO publishable."""
    if not handle.has_table("projected_relationships"):
        return None
    pfilter = (
        {"relationship_type": set(relationship_types)}
        if relationship_types
        else None
    )
    pr_expr = handle.table_expr("projected_relationships", partition_filter=pfilter)
    if pr_expr is None:
        return None
    pr_aud = handle.audience_predicate("projected_relationships", alias="r", con=con)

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

    # Defense-in-depth: semi-join BOTH endpoints against publishable entity tables so a malformed
    # projected_relationships row referencing an internal_evidence_only entity can NEVER leak!
    ent_q = _all_publishable_entities_sql(con, handle, entity_filter_sql="")
    if ent_q is not None:
        ent_sql, _ = ent_q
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

    return (
        f"SELECT r.relationship_key, r.relationship_type, "
        f"       r.subject_kind, r.subject_entity_id, "
        f"       r.object_kind, r.object_entity_id, "
        f"       r.valid_from, r.valid_through, "
        f"       coalesce(r.is_current, false) AS is_current, "
        f"       coalesce(r.assumed_open, false) AS assumed_open, "
        f"       coalesce(r.conflict, false) AS conflict, "
        f"       r.asserted_by "
        f"FROM {pr_expr} r WHERE {where_sql}"
    )


def _fetch_entity_names_for_diff(
    con: duckdb.DuckDBPyConnection,
    curr: _SourceHandle,
    prev: _SourceHandle,
    entity_ids_by_kind: Mapping[str, set[str]],
) -> dict[str, dict[str, Any]]:
    """Resolve publishable entity summaries preferring curr and falling back to prev."""
    resolved: dict[str, dict[str, Any]] = {}

    def _fill(handle: _SourceHandle, remaining: Mapping[str, set[str]]) -> None:
        org_ids = sorted(remaining.get("organization", set()))
        if org_ids and handle.has_table("organizations"):
            expr = handle.table_expr("organizations")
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
            expr = handle.table_expr("people")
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
            expr = handle.table_expr("government_units")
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

    _fill(curr, entity_ids_by_kind)
    missing: dict[str, set[str]] = defaultdict(set)
    for kind, ids in entity_ids_by_kind.items():
        for eid in ids:
            if eid not in resolved:
                missing[kind].add(eid)
    if missing:
        _fill(prev, missing)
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
    expr = handle.table_expr("relationship_episodes", partition_filter=pfilter)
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

    norm_entity_ids = sorted({str(e).strip() for e in entity_ids if str(e).strip()}) if entity_ids is not None else None
    norm_rel_types = (
        sorted({str(r).strip() for r in relationship_types if str(r).strip()})
        if relationship_types is not None
        else None
    )
    entity_ids_set = set(norm_entity_ids) if norm_entity_ids is not None else None

    prev_handle = _open_source(prev_source)
    curr_handle = _open_source(curr_source)

    diff_key_payload = json.dumps(
        {
            "prev_lock": prev_handle.lock_sha256,
            "curr_lock": curr_handle.lock_sha256,
            "prev_release": prev_handle.release_id,
            "curr_release": curr_handle.release_id,
            "include_assumed_open": bool(include_assumed_open),
            "entity_ids": norm_entity_ids or [],
            "relationship_types": norm_rel_types or [],
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    diff_id = sha256(diff_key_payload).hexdigest()[:16]

    con = _open_diff_connection(prev_handle, curr_handle)
    try:
        prev_as_of = _release_as_of(con, prev_handle)
        curr_as_of = _release_as_of(con, curr_handle)

        entities_added_all = _diff_entities_added(
            con, prev_handle, curr_handle, entity_ids=norm_entity_ids
        )
        entities_redirected_all = _diff_entities_redirected(
            con, prev_handle, curr_handle, entity_ids_set=entity_ids_set
        )
        entities_split_all = _diff_entities_split(
            con, prev_handle, curr_handle, entity_ids_set=entity_ids_set
        )

        # Edge diffing via DuckDB FULL OUTER JOIN on relationship_key.
        prev_edge_sql = _publishable_edge_query(
            con,
            prev_handle,
            include_assumed_open=include_assumed_open,
            entity_ids=norm_entity_ids,
            relationship_types=norm_rel_types,
        )
        curr_edge_sql = _publishable_edge_query(
            con,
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

            diff_rows = con.execute(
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
                                "asserted_by": str(p_ab) if p_ab is not None else None,
                            }
                        )
                else:
                    # Present in both prev and curr.
                    if c_conf and not p_conf:
                        raw_conflicted.append(
                            {
                                **base_meta,
                                "valid_from": _to_iso_date(c_vf),
                                "valid_through": _to_iso_date(c_vt),
                                "asserted_by": str(c_ab) if c_ab is not None else None,
                            }
                        )
                    if p_cur and not c_cur and not c_conf:
                        raw_ended.append(
                            {
                                **base_meta,
                                "prev_valid_through": _to_iso_date(p_vt),
                                "curr_valid_through": _to_iso_date(c_vt),
                                "asserted_by": str(c_ab or p_ab) if (c_ab or p_ab) is not None else None,
                            }
                        )
                    elif not p_cur and c_cur and not c_conf:
                        raw_reopened.append(
                            {
                                **base_meta,
                                "prev_valid_through": _to_iso_date(p_vt),
                                "curr_valid_through": _to_iso_date(c_vt),
                                "valid_from": _to_iso_date(c_vf),
                                "assumed_open": bool(c_aopen),
                                "asserted_by": str(c_ab) if c_ab is not None else None,
                            }
                        )

        # Deterministic sort BEFORE truncation.
        raw_added.sort(key=lambda r: (r["relationship_type"], r["relationship_key"]))
        raw_ended.sort(key=lambda r: (r["relationship_type"], r["relationship_key"]))
        raw_reopened.sort(key=lambda r: (r["relationship_type"], r["relationship_key"]))
        raw_conflicted.sort(key=lambda r: (r["relationship_type"], r["relationship_key"]))

        # Compute full bucket totals BEFORE truncation.
        bucket_counts: dict[str, int] = {
            "ownership": 0,
            "leadership": 0,
            "lobbying": 0,
            "sanctions_exclusions": 0,
        }
        all_change_entries: list[tuple[str, dict[str, Any]]] = [
            *[("added", r) for r in raw_added],
            *[("ended", r) for r in raw_ended],
            *[("reopened", r) for r in raw_reopened],
            *[("newly_conflicted", r) for r in raw_conflicted],
        ]
        for _, item in all_change_entries:
            bname = classify_power_diff_bucket(item["relationship_type"])
            if bname is not None:
                bucket_counts[bname] += 1

        # Slice top-level lists to limit_per_category before resolving names/locators.
        kept_added = raw_added[:limit_per_category]
        kept_ended = raw_ended[:limit_per_category]
        kept_reopened = raw_reopened[:limit_per_category]
        kept_conflicted = raw_conflicted[:limit_per_category]

        # Collect endpoints and keys needed for enrichment.
        needed_entities: dict[str, set[str]] = defaultdict(set)
        curr_rkeys: set[str] = set()
        prev_rkeys: set[str] = set()
        touched_rtypes: set[str] = set()

        for item in (*kept_added, *kept_ended, *kept_reopened, *kept_conflicted):
            needed_entities[item["_subject_kind"]].add(item["_subject_id"])
            needed_entities[item["_object_kind"]].add(item["_object_id"])
            touched_rtypes.add(item["relationship_type"])
            curr_rkeys.add(item["relationship_key"])
        for item in kept_ended:
            prev_rkeys.add(item["relationship_key"])

        entity_map = _fetch_entity_names_for_diff(con, curr_handle, prev_handle, needed_entities)
        curr_locs = _fetch_diff_episode_locators(
            con,
            curr_handle,
            curr_rkeys,
            relationship_types=touched_rtypes if touched_rtypes else None,
        )
        prev_locs = _fetch_diff_episode_locators(
            con,
            prev_handle,
            prev_rkeys,
            relationship_types=touched_rtypes if touched_rtypes else None,
        )

        def _endpoint_obj(kind: str, eid: str) -> dict[str, Any]:
            found = entity_map.get(eid)
            if found is not None:
                return dict(found)
            return {
                "entity_id": eid,
                "entity_kind": kind,
                "canonical_name": None,
                "role_or_kind": None,
            }

        all_locators: set[str] = set()

        def _enrich_edge(item: dict[str, Any], *, include_prev_locs: bool = False) -> dict[str, Any]:
            rkey = item["relationship_key"]
            loc_set = set(curr_locs.get(rkey, ()))
            if include_prev_locs:
                loc_set.update(prev_locs.get(rkey, ()))
            locs = sorted(loc_set)
            all_locators.update(locs)
            clean = {k: v for k, v in item.items() if not k.startswith("_")}
            clean["subject"] = _endpoint_obj(item["_subject_kind"], item["_subject_id"])
            clean["object"] = _endpoint_obj(item["_object_kind"], item["_object_id"])
            clean["locators"] = locs
            return clean

        edges_added = [_enrich_edge(r) for r in kept_added]
        edges_ended = [_enrich_edge(r, include_prev_locs=True) for r in kept_ended]
        edges_reopened = [_enrich_edge(r) for r in kept_reopened]
        edges_newly_conflicted = [_enrich_edge(r) for r in kept_conflicted]

        buckets: dict[str, list[dict[str, Any]]] = {
            "ownership": [],
            "leadership": [],
            "lobbying": [],
            "sanctions_exclusions": [],
        }
        for change_kind, enriched_list in (
            ("added", edges_added),
            ("ended", edges_ended),
            ("reopened", edges_reopened),
            ("newly_conflicted", edges_newly_conflicted),
        ):
            for edge in enriched_list:
                bname = classify_power_diff_bucket(edge["relationship_type"])
                if bname is not None:
                    buckets[bname].append({"change_kind": change_kind, **edge})

        for bname in buckets:
            buckets[bname].sort(
                key=lambda r: (r["change_kind"], r["relationship_type"], r["relationship_key"])
            )
            buckets[bname] = buckets[bname][:limit_per_category]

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
                "leadership_changes": bucket_counts["leadership"],
                "ownership_changes": bucket_counts["ownership"],
                "lobbying_changes": bucket_counts["lobbying"],
                "sanctions_exclusions_changes": bucket_counts["sanctions_exclusions"],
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
    finally:
        con.close()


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
        ),
    )
    _add_edge_section(
        "Edges Reopened",
        diff.get("edges_reopened") or (),
        lambda it: (
            f"prev_valid_through=`{it.get('prev_valid_through') or 'n/a'}`, "
            f"curr_valid_through=`{it.get('curr_valid_through') or 'open'}`"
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
