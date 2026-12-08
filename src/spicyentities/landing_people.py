"""Column-wise Arrow/DuckDB landing for bulk person registries (ss-oiux Pillar 3).

Mirrors `landing_registrants.py` for people so Wave 2/3/4 acquisitions (~200K–220K civic
people: lobbyists, federal candidates, executive officials, non-Article III judges) stream
directly through DuckDB and PyArrow into `linked/people`, `linked/entity-identifiers`,
`linked/entity-labels`, and `entity_names` without allocating multi-GB Python `list[dict]` heaps.

Contract parity with `_seed_data.py`:
- Output Arrow tables enforce the exact column names, Arrow types, and non-nullability of the
  compiled `linked/people`, `linked/entity-identifiers`, and `linked/entity-labels` Parquet tables.
- Normalized names are computed in DuckDB with `names.normalized_sql` (`name-normalize@2`), matching
  Python `names.normalize_name`.
- Label tenures (`tenure`) are numbered deterministically in DuckDB using the exact same ordering as
  `_seed_data.py` (`valid_from IS NOT NULL, valid_from`).
- Every person defaults to `internal_evidence_only`; `publishable` must be passed explicitly.
- Invalid rows (grammar misfits, blank/unnormalizable names, unknown `primary_role` outside
  `guards.PERSON_PRIMARY_ROLES`) are routed to `queue`, never silently minted.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import duckdb
import pyarrow as pa

from spicyentities.guards import AUDIENCES, PERSON_PRIMARY_ROLES, STATUSES
from spicyentities.landing import _sha16
from spicyentities.names import normalized_sql

# Exact Arrow schemas matching `datamap/linked/linked.odcs.json` and live `seed-v31` Parquet files.
PEOPLE_SCHEMA: pa.Schema = pa.schema([
    pa.field("person_id", pa.string(), nullable=False),
    pa.field("canonical_name", pa.string(), nullable=False),
    pa.field("normalized_name", pa.string(), nullable=False),
    pa.field("birth_year", pa.int64(), nullable=True),
    pa.field("primary_role", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
])

IDENTIFIERS_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("source_system", pa.string(), nullable=False),
    pa.field("source_identifier", pa.string(), nullable=False),
    pa.field("person_id", pa.string(), nullable=True),
    pa.field("org_id", pa.string(), nullable=True),
    pa.field("is_primary", pa.bool_(), nullable=False),
    pa.field("valid_from", pa.date32(), nullable=True),
    pa.field("valid_through", pa.date32(), nullable=True),
])

ENTITY_NAMES_SCHEMA: pa.Schema = pa.schema([
    pa.field("person_id", pa.string(), nullable=False),
    pa.field("canonical_name", pa.string(), nullable=False),
    pa.field("normalized_name", pa.string(), nullable=False),
    pa.field("name_kind", pa.string(), nullable=False),
])

LABELS_SCHEMA: pa.Schema = pa.schema([
    pa.field("entity_id", pa.string(), nullable=False),
    pa.field("label_kind", pa.string(), nullable=False),
    pa.field("label", pa.string(), nullable=False),
    pa.field("tenure", pa.int64(), nullable=False),
    pa.field("entity_kind", pa.string(), nullable=False),
    pa.field("valid_from", pa.date32(), nullable=True),
    pa.field("valid_through", pa.date32(), nullable=True),
])

_PRE_ENTITIES_SCHEMA: pa.Schema = pa.schema([
    pa.field("anchor_system", pa.string(), nullable=False),
    pa.field("anchor_identifier", pa.string(), nullable=False),
    pa.field("canonical_name", pa.string(), nullable=False),
    pa.field("normalized_name", pa.string(), nullable=False),
    pa.field("birth_year", pa.int64(), nullable=True),
    pa.field("primary_role", pa.string(), nullable=False),
    pa.field("status", pa.string(), nullable=False),
    pa.field("audience", pa.string(), nullable=False),
])

_PRE_IDENTIFIERS_SCHEMA: pa.Schema = pa.schema([
    pa.field("anchor_system", pa.string(), nullable=False),
    pa.field("anchor_identifier", pa.string(), nullable=False),
    pa.field("source_system", pa.string(), nullable=False),
    pa.field("source_identifier", pa.string(), nullable=False),
    pa.field("is_primary", pa.bool_(), nullable=False),
    pa.field("valid_from", pa.date32(), nullable=True),
    pa.field("valid_through", pa.date32(), nullable=True),
])

_PRE_NAMES_SCHEMA: pa.Schema = pa.schema([
    pa.field("anchor_system", pa.string(), nullable=False),
    pa.field("anchor_identifier", pa.string(), nullable=False),
    pa.field("canonical_name", pa.string(), nullable=False),
    pa.field("normalized_name", pa.string(), nullable=False),
    pa.field("name_kind", pa.string(), nullable=False),
])

_PRE_LABELS_SCHEMA: pa.Schema = pa.schema([
    pa.field("anchor_system", pa.string(), nullable=False),
    pa.field("anchor_identifier", pa.string(), nullable=False),
    pa.field("label_kind", pa.string(), nullable=False),
    pa.field("label", pa.string(), nullable=False),
    pa.field("valid_from", pa.date32(), nullable=True),
    pa.field("valid_through", pa.date32(), nullable=True),
])


def _empty_table(schema: pa.Schema) -> pa.Table:
    return pa.table([pa.array([], type=f.type) for f in schema], schema=schema)


def _enforce_schema(table: pa.Table, schema: pa.Schema) -> pa.Table:
    """Cast columns to `schema` types and enforce non-nullability flags strictly."""
    arrays: list[pa.Array | pa.ChunkedArray] = []
    for f in schema:
        col = table[f.name] if f.name in table.column_names else pa.nulls(table.num_rows, f.type)
        if col.type != f.type:
            col = col.cast(f.type)
        if not f.nullable and col.null_count > 0:
            raise ValueError(f"Column {f.name!r} is non-nullable in target schema but has {col.null_count} nulls")
        arrays.append(col)
    return pa.table(arrays, schema=schema)


def _sql_in(values: Sequence[str]) -> str:
    return ", ".join("'" + v.replace("'", "''") + "'" for v in values)


@dataclass(slots=True)
class PeopleLanding:
    """Columnar Arrow tables keyed by `(anchor_system, anchor_identifier)` prior to ledger ID resolution."""

    entities: pa.Table
    identifiers: pa.Table
    entity_names: pa.Table
    labels: pa.Table
    sources: frozenset[str] = frozenset()
    queue: list[dict[str, Any]] = field(default_factory=list)
    stats: Counter[str] = field(default_factory=Counter)


@dataclass(slots=True)
class MaterializedPeopleBulk:
    """Ledger-resolved Arrow tables ready to attach to `BulkRows` for linked person tables."""

    people: pa.Table
    entity_identifiers: pa.Table
    entity_names: pa.Table
    entity_labels: pa.Table
    sources: frozenset[str] = frozenset()


def empty_people_landing(sources: frozenset[str] = frozenset()) -> PeopleLanding:
    """Return an empty `PeopleLanding` with exact Arrow schemas."""
    return PeopleLanding(
        entities=_empty_table(_PRE_ENTITIES_SCHEMA),
        identifiers=_empty_table(_PRE_IDENTIFIERS_SCHEMA),
        entity_names=_empty_table(_PRE_NAMES_SCHEMA),
        labels=_empty_table(_PRE_LABELS_SCHEMA),
        sources=sources,
    )


def empty_materialized_people_bulk(sources: frozenset[str] = frozenset()) -> MaterializedPeopleBulk:
    """Return an empty `MaterializedPeopleBulk` with exact linked-table Arrow schemas."""
    return MaterializedPeopleBulk(
        people=_empty_table(PEOPLE_SCHEMA),
        entity_identifiers=_empty_table(IDENTIFIERS_SCHEMA),
        entity_names=_empty_table(ENTITY_NAMES_SCHEMA),
        entity_labels=_empty_table(LABELS_SCHEMA),
        sources=sources,
    )


def land_people_bulk(
    candidates: pa.Table,
    *,
    patterns: Mapping[str, str],
    reserved: Iterable[tuple[str, str]] = (),
    extra_identifiers: pa.Table | None = None,
    allowed_roles: Sequence[str] = PERSON_PRIMARY_ROLES,
    default_audience: str = "internal_evidence_only",
    source_sha256: str = "",
    method_version: str = "bulk-people@v1",
) -> PeopleLanding:
    """Validate and land candidate civic people column-wise in DuckDB/PyArrow.

    Required columns on `candidates`: `anchor_system`, `anchor_identifier`, `canonical_name`, `primary_role`.
    Optional columns on `candidates`: `birth_year` (int64), `status` (defaults `'active'`),
    `audience` (defaults `default_audience`), `aliases` (`list<string>`), `valid_from` (date32),
    `valid_through` (date32), `locator` (string), `source_identifier_raw` (string).
    """
    required = {"anchor_system", "anchor_identifier", "canonical_name", "primary_role"}
    if missing := sorted(required - set(candidates.column_names)):
        raise ValueError(f"land_people_bulk candidates missing required columns: {', '.join(missing)}")
    if default_audience not in AUDIENCES:
        raise ValueError(f"default_audience must be one of {AUDIENCES}, got {default_audience!r}")
    if candidates.num_rows == 0:
        return empty_people_landing(frozenset({source_sha256}) if source_sha256 else frozenset())

    con = duckdb.connect(":memory:")
    con.execute("SET threads = 4")
    con.execute("SET memory_limit = '2GB'")

    cols = set(candidates.column_names)
    con.register("raw_cand", candidates)

    res_sys: list[str] = []
    res_id: list[str] = []
    for sys_name, val in reserved:
        res_sys.append(sys_name)
        res_id.append(val)
    con.register(
        "reserved",
        pa.table({
            "anchor_system": pa.array(res_sys, type=pa.string()),
            "anchor_identifier": pa.array(res_id, type=pa.string()),
        }),
    )
    con.register(
        "grammar",
        pa.table({
            "anchor_system": pa.array(list(patterns.keys()), type=pa.string()),
            "pattern": pa.array(list(patterns.values()), type=pa.string()),
        }),
    )

    birth_expr = "CAST(c.birth_year AS BIGINT)" if "birth_year" in cols else "CAST(NULL AS BIGINT)"
    status_expr = "COALESCE(NULLIF(TRIM(CAST(c.status AS VARCHAR)), ''), 'active')" if "status" in cols else "'active'"
    aud_expr = (
        f"COALESCE(NULLIF(TRIM(CAST(c.audience AS VARCHAR)), ''), '{default_audience}')"
        if "audience" in cols
        else f"'{default_audience}'"
    )
    vf_expr = "CAST(c.valid_from AS DATE)" if "valid_from" in cols else "CAST(NULL AS DATE)"
    vt_expr = "CAST(c.valid_through AS DATE)" if "valid_through" in cols else "CAST(NULL AS DATE)"
    loc_expr = (
        "COALESCE(NULLIF(TRIM(CAST(c.locator AS VARCHAR)), ''), c.anchor_system || ':' || c.anchor_identifier)"
        if "locator" in cols
        else "c.anchor_system || ':' || c.anchor_identifier"
    )
    raw_id_expr = (
        "COALESCE(CAST(c.source_identifier_raw AS VARCHAR), CAST(c.anchor_identifier AS VARCHAR))"
        if "source_identifier_raw" in cols
        else "CAST(c.anchor_identifier AS VARCHAR)"
    )
    has_aliases = "aliases" in cols
    aliases_expr = "CAST(c.aliases AS VARCHAR[])" if has_aliases else "CAST(NULL AS VARCHAR[])"

    norm_expr = normalized_sql("NULLIF(TRIM(CAST(c.canonical_name AS VARCHAR)), '')")
    roles_in = _sql_in(tuple(allowed_roles))
    statuses_in = _sql_in(STATUSES)
    audiences_in = _sql_in(AUDIENCES)

    con.execute(f"""
CREATE TEMP TABLE staged AS
WITH base AS (
  SELECT
    CAST(c.anchor_system AS VARCHAR) AS anchor_system,
    CAST(c.anchor_identifier AS VARCHAR) AS anchor_identifier,
    {raw_id_expr} AS source_identifier_raw,
    NULLIF(TRIM(CAST(c.canonical_name AS VARCHAR)), '') AS canonical_name,
    NULLIF({norm_expr}, '') AS normalized_name,
    {birth_expr} AS birth_year,
    NULLIF(TRIM(CAST(c.primary_role AS VARCHAR)), '') AS primary_role,
    {status_expr} AS status,
    {aud_expr} AS audience,
    {vf_expr} AS valid_from,
    {vt_expr} AS valid_through,
    {loc_expr} AS locator,
    {aliases_expr} AS aliases,
    (g.pattern IS NULL OR regexp_full_match(CAST(c.anchor_identifier AS VARCHAR), g.pattern)) AS grammar_ok,
    (r.anchor_identifier IS NOT NULL) AS owned
  FROM raw_cand AS c
  LEFT JOIN grammar AS g ON g.anchor_system = CAST(c.anchor_system AS VARCHAR)
  LEFT JOIN reserved AS r
    ON r.anchor_system = CAST(c.anchor_system AS VARCHAR)
   AND r.anchor_identifier = CAST(c.anchor_identifier AS VARCHAR)
)
SELECT *,
  (primary_role IS NOT NULL AND primary_role IN ({roles_in})) AS role_ok,
  (status IS NOT NULL AND status IN ({statuses_in})) AS status_ok,
  (audience IS NOT NULL AND audience IN ({audiences_in})) AS audience_ok,
  ROW_NUMBER() OVER (
    PARTITION BY anchor_system, anchor_identifier
    ORDER BY canonical_name NULLS LAST, primary_role NULLS LAST, locator
  ) AS dedup_rn
FROM base
""")

    con.execute("""
CREATE TEMP TABLE admitted AS
SELECT *
FROM staged
WHERE dedup_rn = 1
  AND NOT owned
  AND grammar_ok
  AND canonical_name IS NOT NULL
  AND normalized_name IS NOT NULL
  AND role_ok
  AND status_ok
  AND audience_ok
""")

    entities = _enforce_schema(
        con.execute("""
SELECT
  anchor_system, anchor_identifier, canonical_name, normalized_name,
  birth_year, primary_role, status, audience
FROM admitted
ORDER BY anchor_system, anchor_identifier
""").to_arrow_table(),
        _PRE_ENTITIES_SCHEMA,
    )

    if extra_identifiers is not None and extra_identifiers.num_rows > 0:
        con.register("extra_ids_raw", extra_identifiers)
        ex_cols = set(extra_identifiers.column_names)
        ex_vf = "CAST(e.valid_from AS DATE)" if "valid_from" in ex_cols else "CAST(NULL AS DATE)"
        ex_vt = "CAST(e.valid_through AS DATE)" if "valid_through" in ex_cols else "CAST(NULL AS DATE)"
        identifiers_sql = f"""
WITH primary_ids AS (
  SELECT
    anchor_system, anchor_identifier,
    anchor_system AS source_system, anchor_identifier AS source_identifier,
    TRUE AS is_primary, valid_from, valid_through
  FROM admitted
),
secondary_ids AS (
  SELECT DISTINCT
    a.anchor_system, a.anchor_identifier,
    CAST(e.source_system AS VARCHAR) AS source_system,
    CAST(e.source_identifier AS VARCHAR) AS source_identifier,
    FALSE AS is_primary,
    {ex_vf} AS valid_from,
    {ex_vt} AS valid_through
  FROM extra_ids_raw AS e
  JOIN admitted AS a
    ON a.anchor_system = CAST(e.anchor_system AS VARCHAR)
   AND a.anchor_identifier = CAST(e.anchor_identifier AS VARCHAR)
  LEFT JOIN grammar AS g ON g.anchor_system = CAST(e.source_system AS VARCHAR)
  LEFT JOIN reserved AS r
    ON r.anchor_system = CAST(e.source_system AS VARCHAR)
   AND r.anchor_identifier = CAST(e.source_identifier AS VARCHAR)
  WHERE r.anchor_identifier IS NULL
    AND (g.pattern IS NULL OR regexp_full_match(CAST(e.source_identifier AS VARCHAR), g.pattern))
    AND NOT (CAST(e.source_system AS VARCHAR) = a.anchor_system
         AND CAST(e.source_identifier AS VARCHAR) = a.anchor_identifier)
)
SELECT * FROM primary_ids
UNION ALL
SELECT * FROM secondary_ids
ORDER BY source_system, source_identifier, anchor_system, anchor_identifier
"""
    else:
        identifiers_sql = """
SELECT
  anchor_system, anchor_identifier,
  anchor_system AS source_system, anchor_identifier AS source_identifier,
  TRUE AS is_primary, valid_from, valid_through
FROM admitted
ORDER BY source_system, source_identifier, anchor_system, anchor_identifier
"""
    identifiers = _enforce_schema(con.execute(identifiers_sql).to_arrow_table(), _PRE_IDENTIFIERS_SCHEMA)

    if has_aliases:
        alias_norm = normalized_sql("NULLIF(TRIM(a_val), '')")
        labels_sql = """
WITH alias_rows AS (
  SELECT DISTINCT
    a.anchor_system, a.anchor_identifier,
    'alias' AS label_kind,
    NULLIF(TRIM(t.a_val), '') AS label,
    CAST(NULL AS DATE) AS valid_from,
    CAST(NULL AS DATE) AS valid_through
  FROM admitted AS a, UNNEST(a.aliases) AS t(a_val)
  WHERE a.aliases IS NOT NULL
)
SELECT anchor_system, anchor_identifier, 'canonical' AS label_kind, canonical_name AS label,
  valid_from, valid_through
FROM admitted
UNION ALL
SELECT ar.anchor_system, ar.anchor_identifier, ar.label_kind, ar.label, ar.valid_from, ar.valid_through
FROM alias_rows AS ar
JOIN admitted AS a USING (anchor_system, anchor_identifier)
WHERE ar.label IS NOT NULL AND ar.label <> a.canonical_name
ORDER BY anchor_system, anchor_identifier, label_kind, label
"""
        names_sql = f"""
WITH alias_names AS (
  SELECT DISTINCT
    a.anchor_system, a.anchor_identifier,
    NULLIF(TRIM(t.a_val), '') AS canonical_name,
    NULLIF({alias_norm}, '') AS normalized_name,
    'alias' AS name_kind
  FROM admitted AS a, UNNEST(a.aliases) AS t(a_val)
  WHERE a.aliases IS NOT NULL
)
SELECT anchor_system, anchor_identifier, canonical_name, normalized_name, 'canonical' AS name_kind
FROM admitted
UNION ALL
SELECT an.anchor_system, an.anchor_identifier, an.canonical_name, an.normalized_name, an.name_kind
FROM alias_names AS an
JOIN admitted AS a USING (anchor_system, anchor_identifier)
WHERE an.canonical_name IS NOT NULL AND an.normalized_name IS NOT NULL
  AND an.canonical_name <> a.canonical_name
ORDER BY anchor_system, anchor_identifier, name_kind, normalized_name, canonical_name
"""
    else:
        labels_sql = """
SELECT anchor_system, anchor_identifier, 'canonical' AS label_kind, canonical_name AS label,
  valid_from, valid_through
FROM admitted
ORDER BY anchor_system, anchor_identifier, label_kind, label
"""
        names_sql = """
SELECT anchor_system, anchor_identifier, canonical_name, normalized_name, 'canonical' AS name_kind
FROM admitted
ORDER BY anchor_system, anchor_identifier, name_kind, normalized_name, canonical_name
"""

    labels = _enforce_schema(con.execute(labels_sql).to_arrow_table(), _PRE_LABELS_SCHEMA)
    entity_names = _enforce_schema(con.execute(names_sql).to_arrow_table(), _PRE_NAMES_SCHEMA)

    sources = frozenset({source_sha256}) if source_sha256 else frozenset()
    landing = PeopleLanding(
        entities=entities,
        identifiers=identifiers,
        entity_names=entity_names,
        labels=labels,
        sources=sources,
    )

    # Only rejected candidate rows touch Python dicts for linked/review-queue.
    rejected_rows = con.execute("""
SELECT
  anchor_system, anchor_identifier, source_identifier_raw, locator, primary_role,
  CASE
    WHEN NOT grammar_ok THEN 'grammar-misfit'
    WHEN canonical_name IS NULL OR normalized_name IS NULL THEN 'upstream-hold'
    WHEN NOT role_ok THEN 'invalid-primary-role'
    ELSE 'upstream-hold'
  END AS category,
  CASE
    WHEN NOT grammar_ok THEN 'value fails the ' || anchor_system || ' definition grammar'
    WHEN canonical_name IS NULL THEN 'the person record has a blank canonical_name'
    WHEN normalized_name IS NULL THEN 'the person canonical_name normalizes to empty'
    WHEN NOT role_ok THEN 'primary_role outside closed PERSON_PRIMARY_ROLES list: ' || COALESCE(primary_role, 'NULL')
    WHEN NOT status_ok THEN 'status outside closed STATUSES list'
    ELSE 'audience outside closed AUDIENCES list'
  END AS reason
FROM staged
WHERE dedup_rn = 1 AND NOT owned
  AND (NOT grammar_ok OR canonical_name IS NULL OR normalized_name IS NULL OR NOT role_ok OR NOT status_ok OR NOT audience_ok)
ORDER BY anchor_system, anchor_identifier
""").fetchall()
    for sys_name, val, raw_val, locator, _role, category, reason in rejected_rows:
        landing.queue.append({
            "queue_id": f"rq-{_sha16(category, 'person', sys_name, val, None, None, method_version, locator)}",
            "category": category,
            "reason": reason,
            "entity_kind": "person",
            "left_source_system": sys_name,
            "left_source_identifier": val,
            "right_source_system": None,
            "right_source_identifier": None,
            "proposed": "identifier",
            "evidence_grade": None,
            "method_version": method_version,
            "locator": locator,
            "detail": f"raw {raw_val!r}",
            "source_sha256": source_sha256,
        })

    for sys_name, total, owned_n, bad_g, unnamed_n, bad_role, minted_n in con.execute("""
SELECT
  anchor_system,
  COUNT(*) FILTER (WHERE dedup_rn = 1),
  COUNT(*) FILTER (WHERE dedup_rn = 1 AND owned),
  COUNT(*) FILTER (WHERE dedup_rn = 1 AND NOT owned AND NOT grammar_ok),
  COUNT(*) FILTER (WHERE dedup_rn = 1 AND NOT owned AND (canonical_name IS NULL OR normalized_name IS NULL)),
  COUNT(*) FILTER (WHERE dedup_rn = 1 AND NOT owned AND NOT role_ok),
  COUNT(*) FILTER (WHERE dedup_rn = 1 AND NOT owned AND grammar_ok
                     AND canonical_name IS NOT NULL AND normalized_name IS NOT NULL
                     AND role_ok AND status_ok AND audience_ok)
FROM staged
GROUP BY 1 ORDER BY 1
""").fetchall():
        landing.stats[f"{sys_name}: candidate records"] = total
        landing.stats[f"{sys_name}: already owned in the spine (not minted)"] = owned_n
        landing.stats[f"{sys_name}: grammar misfits"] = bad_g
        landing.stats[f"{sys_name}: blank or unnormalizable names"] = unnamed_n
        landing.stats[f"{sys_name}: invalid primary_role"] = bad_role
        landing.stats[f"{sys_name}: entities minted"] = minted_n

    con.close()
    return landing


def materialize_people_bulk(
    landing: PeopleLanding,
    id_by_anchor: Mapping[tuple[str, str], str] | pa.Table,
) -> MaterializedPeopleBulk:
    """Attach ledger-issued `person:<16 hex>` IDs column-wise in DuckDB/PyArrow with zero Python row dicts.

    `id_by_anchor` may be either:
    - a `pa.Table` with columns `anchor_system`, `anchor_identifier`, `person_id` (zero-Python path), or
    - a `Mapping[(anchor_system, anchor_identifier), person_id]` (e.g. `ledger.resolve(...)` output).
    """
    if landing.entities.num_rows == 0:
        return empty_materialized_people_bulk(landing.sources)

    if isinstance(id_by_anchor, pa.Table):
        required = {"anchor_system", "anchor_identifier", "person_id"}
        if missing := sorted(required - set(id_by_anchor.column_names)):
            raise ValueError(f"id_by_anchor Arrow table missing columns: {', '.join(missing)}")
        anchor_ids = id_by_anchor.select(["anchor_system", "anchor_identifier", "person_id"])
    else:
        systems = landing.entities["anchor_system"].to_pylist()
        identifiers = landing.entities["anchor_identifier"].to_pylist()
        resolved_ids: list[str] = []
        missing_anchors: list[tuple[str, str]] = []
        for sys_name, ident in zip(systems, identifiers, strict=True):
            pid = id_by_anchor.get((sys_name, ident))
            if pid is None:
                missing_anchors.append((sys_name, ident))
            else:
                resolved_ids.append(pid)
        if missing_anchors:
            sample = missing_anchors[:5]
            raise KeyError(f"No person_id issued for {len(missing_anchors)} bulk people anchor(s), e.g. {sample}")
        anchor_ids = pa.table({
            "anchor_system": landing.entities["anchor_system"],
            "anchor_identifier": landing.entities["anchor_identifier"],
            "person_id": pa.array(resolved_ids, type=pa.string()),
        })

    con = duckdb.connect(":memory:")
    con.execute("SET threads = 4")
    con.execute("SET memory_limit = '2GB'")
    con.register("anchor_ids", anchor_ids)
    con.register("pre_entities", landing.entities)
    con.register("pre_ids", landing.identifiers)
    con.register("pre_names", landing.entity_names)
    con.register("pre_labels", landing.labels)

    missing_count = con.execute("""
SELECT COUNT(*)
FROM pre_entities AS e
LEFT JOIN anchor_ids AS a USING (anchor_system, anchor_identifier)
WHERE a.person_id IS NULL
""").fetchone()[0]
    if missing_count:
        con.close()
        raise KeyError(f"No person_id issued for {missing_count} bulk people anchor(s)")

    people = _enforce_schema(
        con.execute("""
SELECT
  a.person_id,
  e.canonical_name,
  e.normalized_name,
  e.birth_year,
  e.primary_role,
  e.status,
  e.audience
FROM pre_entities AS e
JOIN anchor_ids AS a USING (anchor_system, anchor_identifier)
ORDER BY a.person_id
""").to_arrow_table(),
        PEOPLE_SCHEMA,
    )

    entity_identifiers = _enforce_schema(
        con.execute("""
SELECT
  'person' AS entity_kind,
  i.source_system,
  i.source_identifier,
  a.person_id,
  CAST(NULL AS VARCHAR) AS org_id,
  i.is_primary,
  i.valid_from,
  i.valid_through
FROM pre_ids AS i
JOIN anchor_ids AS a USING (anchor_system, anchor_identifier)
ORDER BY entity_kind, i.source_system, i.source_identifier
""").to_arrow_table(),
        IDENTIFIERS_SCHEMA,
    )

    entity_names = _enforce_schema(
        con.execute("""
SELECT
  a.person_id,
  n.canonical_name,
  n.normalized_name,
  n.name_kind
FROM pre_names AS n
JOIN anchor_ids AS a USING (anchor_system, anchor_identifier)
ORDER BY a.person_id, n.name_kind, n.normalized_name, n.canonical_name
""").to_arrow_table(),
        ENTITY_NAMES_SCHEMA,
    )

    entity_labels = _enforce_schema(
        con.execute("""
SELECT
  a.person_id AS entity_id,
  l.label_kind,
  l.label,
  CAST(ROW_NUMBER() OVER (
    PARTITION BY a.person_id, l.label_kind, l.label
    ORDER BY l.valid_from IS NOT NULL, l.valid_from
  ) - 1 AS BIGINT) AS tenure,
  'person' AS entity_kind,
  l.valid_from,
  l.valid_through
FROM pre_labels AS l
JOIN anchor_ids AS a USING (anchor_system, anchor_identifier)
ORDER BY entity_id, l.label_kind, l.label, tenure
""").to_arrow_table(),
        LABELS_SCHEMA,
    )

    con.close()
    return MaterializedPeopleBulk(
        people=people,
        entity_identifiers=entity_identifiers,
        entity_names=entity_names,
        entity_labels=entity_labels,
        sources=landing.sources,
    )
