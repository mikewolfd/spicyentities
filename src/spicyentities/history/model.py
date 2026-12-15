"""Project trusted source-reader SQL into private, source-keyed history batches.

Readers verify inputs, filter restricted records and apply endpoint audience
bounds before calling this helper. They supply stable native keys (including
element_id for repeated fields), never positional ranks. The projection keeps
every occurrence. A partition writer can then compare payloads sharing a
fact_id before collapsing copies or holding conflicts. It must not infer an
owner, a date or continuous membership from repeated observations.
"""

from spicyentities import guards
from spicyentities.names import normalized_sql

_REQUIRED = (
    "source", "source_version", "source_system", "source_id", "record_id",
    "kind", "role", "locator", "source_sha256",
)
_OPTIONAL = (
    "audience", "value", "field_path", "element_id", "source_path", "method_version",
    "supersedes", "scope", "date_basis", "precision", "raw_time", "end_basis",
    "event_id", "event_type", "event_status", "participant_role",
    "relationship_type", "object_system", "object_id", "episode_anchor",
    "address_type", "address_line1", "address_line2", "city", "region", "postal_code", "country",
)
_DATES = ("observed_on", "observed_through", "valid_from", "valid_through")
_DERIVED = ("record_key", "fact_id", "normalized_value", "relationship_key", "episode_id", "revision_id")
SCHEMA = {
    **dict.fromkeys(_REQUIRED + _OPTIONAL, "VARCHAR"),
    **dict.fromkeys(_DATES, "DATE"),
    "captured_at": "TIMESTAMPTZ",
    **dict.fromkeys(_DERIVED, "VARCHAR"),
}


def _blank(column: str) -> str:
    # RE2's ASCII whitespace class omits vertical tab and Unicode separators.
    return rf"regexp_full_match({column}, '[\s\p{{Z}}\x0b\x{{85}}]*')"


def _relationship_check() -> str:
    """Match the existing allowed endpoint triples and original evidence locators."""
    endpoints = ", ".join(
        repr((kind, subject, obj))
        for kind, (subjects, objects) in guards.RELATIONSHIP_TYPES.items()
        for subject in subjects for obj in objects
    )
    # source_sha256 may pin the containing Parquet, not the underlying original.
    patterns = []
    for asserter, table in guards.RELATIONSHIP_ASSERTERS.items():
        namespace = guards.LOCATOR_NAMESPACES.get(asserter, guards.DEFAULT_LOCATOR_NAMESPACE)
        pattern = (f"(?s){namespace}:{table}@sha256:[a-f0-9]{{64}}#.+"
                   if table else guards.SEED_LOCATOR_PATTERN)
        patterns.append(f"WHEN '{asserter}' THEN regexp_full_match(locator, '{pattern}')")
    prohibited = guards._like_any(guards._LOCATOR_TABLE,
                                  guards.CONTRIBUTION_TABLE_PATTERNS + guards.DISCLOSURE_TABLE_PATTERNS)
    return f"""
        (relationship_type, source_system, object_system) IN ({endpoints})
        AND object_id IS NOT NULL AND NOT {_blank("object_id")}
        AND CASE source {' '.join(patterns)} ELSE false END
        AND NOT {prohibited}
    """


def _cast(name: str) -> str:
    col = f'"{name}"'
    if name in _DATES:
        # DuckDB accepts partial dates, trailing times and infinity as DATE.
        return f"""CASE WHEN {col} IS NULL THEN NULL
            WHEN regexp_full_match({col}, '[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}')
                 AND NOT starts_with({col}, '0000-') THEN CAST({col} AS DATE)
            ELSE error('invalid history {name}') END AS {col}"""
    if name == "captured_at":
        return """CASE
            WHEN captured_at IS NULL THEN NULL
            WHEN typeof(captured_at) IN ('TIMESTAMP', 'TIMESTAMP_NS', 'TIMESTAMP_MS', 'TIMESTAMP_S')
                THEN timezone('UTC', captured_at::TIMESTAMP)
            WHEN typeof(captured_at) = 'TIMESTAMP WITH TIME ZONE'
                OR regexp_matches(captured_at::VARCHAR, '[ T][0-9]{2}:[0-9]{2}(:[0-9]{2}([.][0-9]+)?)?(Z|[+-][0-9]{2}(:?[0-9]{2})?)$')
                THEN captured_at::TIMESTAMPTZ
            ELSE error('history captured_at requires an explicit UTC offset')
        END AS captured_at"""
    if name == "audience":
        return "CASE WHEN _has_audience THEN audience ELSE 'internal_evidence_only' END AS audience"
    if name == "field_path":
        return "coalesce(field_path, kind::VARCHAR) AS field_path"
    if name == "episode_anchor":
        return ("CASE WHEN relationship_type IS NOT NULL THEN coalesce(episode_anchor, record_id::VARCHAR) "
                "END AS episode_anchor")
    return f"CAST({col} AS {SCHEMA[name]}) AS {col}"


def history_sql(select_sql: str) -> str:
    """Return a DuckDB SELECT suitable for COPY or Arrow batch streaming.

    Required columns are listed in _REQUIRED. Omitted audience means internal
    evidence only. Use raw_time for partial dates and DATE or YYYY-MM-DD for
    exact days. Capture strings require Z or a numeric offset. A typed timestamp
    without a time zone denotes UTC. Events require event_id and participant_role.
    For standing relationships use the registered asserter as source and a
    native episode_anchor shared across revisions (defaults to record_id).
    Use a different anchor when a membership resumes after a break.
    """
    # A zero-row union adds missing optional columns without a schema query.
    defaults = ", ".join(f'NULL::VARCHAR AS "{c}"' for c in (*_OPTIONAL, *_DATES))
    projected = ",\n".join(_cast(c) for c in SCHEMA if c not in _DERIVED)
    output = ", ".join(f'"{c}"' for c in SCHEMA if c not in ("episode_id", "revision_id"))
    missing = " OR ".join(f"{c} IS NULL OR {_blank(c)}" for c in (*_REQUIRED, "field_path"))
    invalid_date = " OR ".join(f"NOT isfinite({c})" for c in (*_DATES, "captured_at"))
    # JSON arrays retain component boundaries and distinguish null from "".
    # Use only short native keys, not the payload, as inputs to identity hashes.
    return f"""
WITH supplied AS (
    SELECT *, list_contains(list_transform(struct_keys(_history_input), k -> lower(k)), 'audience') AS _has_audience
    FROM ({select_sql.strip().removesuffix(';')}
    ) AS _history_input
    UNION ALL BY NAME SELECT {defaults}, NULL AS captured_at WHERE false
), typed AS (
    SELECT {projected} FROM supplied
), checked AS (
    SELECT *, source_system AS subject_system, source_id AS subject_identifier,
           object_id AS object_identifier, locator AS evidence_locator
    FROM typed
), identities AS (
    SELECT *,
        sha256(to_json([source, source_system, source_id, record_id])) AS record_key,
        {guards._sql_key()} AS relationship_key
    FROM checked
    WHERE CASE
        WHEN {missing} THEN error('missing history identity or evidence')
        WHEN NOT regexp_full_match(source_sha256, '[0-9a-fA-F]{{64}}') THEN error('invalid source_sha256')
        WHEN audience IS NULL OR audience NOT IN {guards.AUDIENCES!r} THEN error('invalid history audience')
        WHEN {invalid_date} OR observed_on > observed_through OR valid_from > valid_through
            THEN error('invalid history dates')
        WHEN (event_id IS NULL) <> (participant_role IS NULL)
            OR {_blank("event_id")} OR {_blank("participant_role")}
            OR (event_id IS NULL AND (event_type IS NOT NULL OR event_status IS NOT NULL))
            THEN error('invalid history event participant')
        WHEN relationship_type IS NULL AND (object_id IS NOT NULL OR object_system IS NOT NULL)
            THEN error('missing relationship type')
        WHEN relationship_type IS NOT NULL AND (({_relationship_check()}) IS NOT TRUE OR {_blank("episode_anchor")})
            THEN error('invalid history relationship or evidence')
        ELSE true END
), facts AS (
    SELECT *,
        sha256(to_json([record_key, source_version, source_path, kind, role, field_path,
                        element_id, event_id, participant_role, relationship_key, episode_anchor])) AS fact_id,
        nullif({normalized_sql('value')}, '') AS normalized_value,
        CASE WHEN relationship_key IS NOT NULL
            THEN sha256(to_json([source, relationship_key, episode_anchor])) END AS episode_id
    FROM identities
)
SELECT {output}, episode_id, sha256(to_json([episode_id, fact_id, source_sha256])) AS revision_id
FROM facts
"""
