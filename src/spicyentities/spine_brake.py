"""Fail-closed spine churn brake protecting entity identity stability across releases (ss-5flh).

Compares a prior accepted release's spine (`people`, `organizations`, and `answers/entity-resolution`)
against a candidate release before selection or publication.

Pure additive growth (new entities) and non-identity metadata updates (e.g., audience promotions or
canonical display-name updates) incur 0.0% spine churn. Any unexplained vanishing, unexplained
merge/redirect, or unexplained split refuses the release immediately; caused churn (backed by
`entity-redirects` plus `entity-lifecycle-events` or current positive `entity-judgements`) is bounded
by `DEFAULT_MAX_SPINE_CHURN_PCT` (2.0%, overridable via `SPICYENTITIES_MAX_SPINE_CHURN_PCT` or the
`max_churn_pct` argument for explicit audited migrations).
"""

from __future__ import annotations

import math
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa

DEFAULT_MAX_SPINE_CHURN_PCT: float = 0.02
SPINE_CHURN_ENV_VAR: str = "SPICYENTITIES_MAX_SPINE_CHURN_PCT"
SPINE_CHURN_GUARD_NAME: str = "guard:spine-churn-brake"
TIER2_PROMOTION_REASON: str = "tier2_promotion"

_SAMPLE_LIMIT = 10

_EMPTY_IDENTIFIERS_SCHEMA = pa.schema([
    ("entity_kind", pa.string()),
    ("source_system", pa.string()),
    ("source_identifier", pa.string()),
    ("person_id", pa.string()),
    ("org_id", pa.string()),
])


class SpineChurnError(ValueError):
    """Raised when candidate release spine churn violates the fail-closed release brake."""

    def __init__(self, message: str, *, report: Mapping[str, Any]) -> None:
        super().__init__(message)
        self.report: dict[str, Any] = dict(report)


def resolve_max_spine_churn_pct(
    max_churn_pct: float | None = None,
    *,
    environ: Mapping[str, str] | None = None,
) -> float:
    """Resolve and validate the maximum allowed caused spine churn ratio in [0.0, 1.0]."""
    raw: Any = max_churn_pct
    source = "max_churn_pct"
    if raw is None:
        env = os.environ if environ is None else environ
        env_val = (env.get(SPINE_CHURN_ENV_VAR) or "").strip()
        if not env_val:
            return DEFAULT_MAX_SPINE_CHURN_PCT
        raw = env_val
        source = SPINE_CHURN_ENV_VAR
    try:
        value = float(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid {source} value {raw!r}: expected a number in [0.0, 1.0]") from exc
    if not math.isfinite(value) or value < 0.0 or value > 1.0:
        raise ValueError(f"Invalid {source} value {value!r}: must be finite and within [0.0, 1.0]")
    return value


def _spine_churn_ctes() -> str:
    """Shared ANSI SQL CTEs classifying every prior spine entity against the candidate release."""
    return """
WITH RECURSIVE
prior_members AS (
  SELECT person_id AS entity_id, CAST('person' AS VARCHAR) AS entity_kind, status
  FROM prior_people
  UNION ALL
  SELECT org_id AS entity_id, CAST('organization' AS VARCHAR) AS entity_kind, status
  FROM prior_organizations
),
prior_spine AS (
  SELECT
    COALESCE(m.entity_id, r.entity_id) AS entity_id,
    COALESCE(m.entity_kind, r.entity_kind) AS entity_kind,
    COALESCE(r.status, m.status) AS status,
    COALESCE(
      r.current_entity_id,
      CASE WHEN r.entity_id IS NULL AND m.status IN ('active', 'inactive') THEN m.entity_id END
    ) AS current_entity_id,
    r.successor_entity_ids,
    r.current_successor_entity_ids,
    (m.entity_id IS NOT NULL) AS in_member_table,
    (r.entity_id IS NOT NULL) AS in_resolution_table
  FROM prior_members AS m
  FULL OUTER JOIN prior_entity_resolution AS r ON r.entity_id = m.entity_id
),
current_members AS (
  SELECT person_id AS entity_id, CAST('person' AS VARCHAR) AS entity_kind, status
  FROM current_people
  UNION ALL
  SELECT org_id AS entity_id, CAST('organization' AS VARCHAR) AS entity_kind, status
  FROM current_organizations
),
current_spine AS (
  SELECT
    COALESCE(m.entity_id, r.entity_id) AS entity_id,
    COALESCE(m.entity_kind, r.entity_kind) AS entity_kind,
    COALESCE(r.status, m.status) AS status,
    COALESCE(
      r.current_entity_id,
      CASE WHEN r.entity_id IS NULL AND m.status IN ('active', 'inactive') THEN m.entity_id END
    ) AS current_entity_id,
    r.successor_entity_ids,
    r.current_successor_entity_ids,
    (m.entity_id IS NOT NULL) AS in_member_table,
    (r.entity_id IS NOT NULL) AS in_resolution_table
  FROM current_members AS m
  FULL OUTER JOIN current_entity_resolution AS r ON r.entity_id = m.entity_id
),
changed_merges AS (
  SELECT p.entity_id AS superseded_id, c.current_entity_id AS target_id
  FROM prior_spine AS p
  JOIN current_spine AS c ON c.entity_id = p.entity_id
  WHERE (
    p.current_entity_id IS NOT NULL
    AND c.current_entity_id IS NOT NULL
    AND c.current_entity_id <> p.current_entity_id
  ) OR (
    p.current_entity_id IS NULL
    AND c.current_entity_id IS NOT NULL
    AND c.current_entity_id <> p.entity_id
  )
),
merge_ids AS (
  SELECT superseded_id AS entity_id FROM changed_merges
  UNION
  SELECT target_id AS entity_id FROM changed_merges
),
prior_relevant_ids AS (
  SELECT DISTINCT i.entity_kind, i.source_system, i.source_identifier, COALESCE(i.person_id, i.org_id) AS entity_id
  FROM prior_entity_identifiers AS i
  JOIN merge_ids AS m ON m.entity_id = COALESCE(i.person_id, i.org_id)
),
current_target_ids AS (
  SELECT DISTINCT i.entity_kind, i.source_system, i.source_identifier, COALESCE(i.person_id, i.org_id) AS entity_id
  FROM current_entity_identifiers AS i
  JOIN (SELECT DISTINCT target_id AS entity_id FROM changed_merges) AS m
    ON m.entity_id = COALESCE(i.person_id, i.org_id)
),
merge_target_ids AS (
  -- Target identifiers must be owned by target_id in prior_entity_identifiers, OR owned by target_id
  -- in current_entity_identifiers ONLY when not previously owned by superseded_id (blocks intra-entity spoof).
  SELECT cm.superseded_id, cm.target_id, i.entity_kind, i.source_system, i.source_identifier
  FROM changed_merges AS cm
  JOIN prior_relevant_ids AS i ON i.entity_id = cm.target_id
  UNION
  SELECT cm.superseded_id, cm.target_id, i.entity_kind, i.source_system, i.source_identifier
  FROM changed_merges AS cm
  JOIN current_target_ids AS i ON i.entity_id = cm.target_id
  WHERE NOT EXISTS (
    SELECT 1 FROM prior_relevant_ids AS ps
    WHERE ps.entity_id = cm.superseded_id
      AND ps.entity_kind = i.entity_kind
      AND ps.source_system = i.source_system
      AND ps.source_identifier = i.source_identifier
  )
),
merge_judgement_pairs AS (
  SELECT DISTINCT s.entity_id AS superseded_id, t.target_id
  FROM current_entity_judgements AS j
  JOIN prior_relevant_ids AS s
    ON s.entity_kind = j.entity_kind
   AND s.source_system = j.left_source_system
   AND s.source_identifier = j.left_source_identifier
  JOIN merge_target_ids AS t
    ON t.superseded_id = s.entity_id
   AND t.entity_kind = j.entity_kind
   AND t.source_system = j.right_source_system
   AND t.source_identifier = j.right_source_identifier
  WHERE j.retracted_at IS NULL
    AND j.judgement = 'positive'
  UNION
  SELECT DISTINCT s.entity_id AS superseded_id, t.target_id
  FROM current_entity_judgements AS j
  JOIN prior_relevant_ids AS s
    ON s.entity_kind = j.entity_kind
   AND s.source_system = j.right_source_system
   AND s.source_identifier = j.right_source_identifier
  JOIN merge_target_ids AS t
    ON t.superseded_id = s.entity_id
   AND t.entity_kind = j.entity_kind
   AND t.source_system = j.left_source_system
   AND t.source_identifier = j.left_source_identifier
  WHERE j.retracted_at IS NULL
    AND j.judgement = 'positive'
),
split_candidates AS (
  SELECT
    p.entity_id,
    p.status AS p_status,
    c.status AS c_status,
    p.successor_entity_ids AS p_succ,
    c.successor_entity_ids AS c_succ,
    p.current_successor_entity_ids AS p_curr_succ,
    c.current_successor_entity_ids AS c_curr_succ
  FROM prior_spine AS p
  JOIN current_spine AS c ON c.entity_id = p.entity_id
  WHERE c.current_successor_entity_ids IS DISTINCT FROM p.current_successor_entity_ids
     OR c.successor_entity_ids IS DISTINCT FROM p.successor_entity_ids
     OR (c.status = 'split' AND p.status IS DISTINCT FROM 'split')
     OR (p.status = 'split' AND c.status IS DISTINCT FROM 'split')
),
prior_direct_split_tokens AS (
  SELECT DISTINCT entity_id, tok
  FROM (
    SELECT entity_id, UNNEST(regexp_split_to_array(TRIM(p_succ), '\\s+')) AS tok
    FROM split_candidates
    WHERE p_succ IS NOT NULL AND TRIM(p_succ) <> ''
  ) AS t
  WHERE tok <> ''
),
current_direct_split_tokens AS (
  SELECT DISTINCT entity_id, tok
  FROM (
    SELECT entity_id, UNNEST(regexp_split_to_array(TRIM(c_succ), '\\s+')) AS tok
    FROM split_candidates
    WHERE c_succ IS NOT NULL AND TRIM(c_succ) <> ''
  ) AS t
  WHERE tok <> ''
),
prior_curr_split_tokens AS (
  SELECT DISTINCT entity_id, tok
  FROM (
    SELECT entity_id, UNNEST(regexp_split_to_array(TRIM(p_curr_succ), '\\s+')) AS tok
    FROM split_candidates
    WHERE p_curr_succ IS NOT NULL AND TRIM(p_curr_succ) <> ''
  ) AS t
  WHERE tok <> ''
),
current_curr_split_tokens AS (
  SELECT DISTINCT entity_id, tok
  FROM (
    SELECT entity_id, UNNEST(regexp_split_to_array(TRIM(c_curr_succ), '\\s+')) AS tok
    FROM split_candidates
    WHERE c_curr_succ IS NOT NULL AND TRIM(c_curr_succ) <> ''
  ) AS t
  WHERE tok <> ''
),
new_direct_split_tokens AS (
  SELECT ct.entity_id, ct.tok
  FROM current_direct_split_tokens AS ct
  WHERE NOT EXISTS (
    SELECT 1 FROM prior_direct_split_tokens AS pt
    WHERE pt.entity_id = ct.entity_id AND pt.tok = ct.tok
  )
),
new_curr_split_tokens AS (
  SELECT ct.entity_id, ct.tok
  FROM current_curr_split_tokens AS ct
  WHERE NOT EXISTS (
    SELECT 1 FROM prior_curr_split_tokens AS pt
    WHERE pt.entity_id = ct.entity_id AND pt.tok = ct.tok
  )
),
split_walk(root_id, node_id, depth) AS (
  -- Hop 1: direct lifecycle edges from split_candidates (enforce split when c_status='split').
  SELECT DISTINCT
    sc.entity_id AS root_id,
    ev.related_entity_id AS node_id,
    1 AS depth
  FROM split_candidates AS sc
  JOIN current_entity_lifecycle_events AS ev
    ON ev.entity_id = sc.entity_id
  WHERE ev.related_entity_id IS NOT NULL
    AND (
      ev.event_kind = 'split'
      OR (
        COALESCE(sc.c_status, '') <> 'split'
        AND ev.event_kind IN ('deactivated', 'merged')
      )
    )
  UNION
  -- Hops 2..8: transitive succession walk mirroring entity_resolution.sql (depth <= 8).
  SELECT
    w.root_id,
    ev.related_entity_id AS node_id,
    w.depth + 1 AS depth
  FROM split_walk AS w
  JOIN current_entity_lifecycle_events AS ev
    ON ev.entity_id = w.node_id
  WHERE w.depth < 8
    AND ev.related_entity_id IS NOT NULL
    AND ev.event_kind IN ('split', 'deactivated', 'merged')
),
unbacked_split_entities AS (
  -- Direct successor_entity_ids additions must be backed by a 1-hop lifecycle event (depth = 1).
  SELECT DISTINCT ndt.entity_id
  FROM new_direct_split_tokens AS ndt
  WHERE NOT EXISTS (
    SELECT 1 FROM split_walk AS w
    WHERE w.root_id = ndt.entity_id
      AND w.node_id = ndt.tok
      AND w.depth = 1
  )
  UNION
  -- Walked current_successor_entity_ids additions must be reachable via bounded 8-hop split_walk.
  SELECT DISTINCT nct.entity_id
  FROM new_curr_split_tokens AS nct
  WHERE NOT EXISTS (
    SELECT 1 FROM split_walk AS w
    WHERE w.root_id = nct.entity_id
      AND w.node_id = nct.tok
  )
),
unexplained_wiped_split_entities AS (
  -- Prior split status or direct successor tokens must not be silently wiped/dropped,
  -- and current_successor_entity_ids tokens must not vanish without a lifecycle step on that token.
  SELECT entity_id FROM split_candidates
  WHERE (p_status = 'split' AND COALESCE(c_status, '') <> 'split')
     OR (c_status = 'split' AND (c_succ IS NULL OR TRIM(c_succ) = ''))
     OR (p_succ IS NOT NULL AND TRIM(p_succ) <> '' AND (c_succ IS NULL OR TRIM(c_succ) = ''))
     OR (p_curr_succ IS NOT NULL AND TRIM(p_curr_succ) <> '' AND (c_curr_succ IS NULL OR TRIM(c_curr_succ) = ''))
  UNION
  SELECT pt.entity_id
  FROM prior_direct_split_tokens AS pt
  WHERE NOT EXISTS (
    SELECT 1 FROM current_direct_split_tokens AS ct
    WHERE ct.entity_id = pt.entity_id AND ct.tok = pt.tok
  )
  UNION
  SELECT pt.entity_id
  FROM prior_curr_split_tokens AS pt
  WHERE NOT EXISTS (
    SELECT 1 FROM current_curr_split_tokens AS ct
    WHERE ct.entity_id = pt.entity_id AND ct.tok = pt.tok
  )
    AND NOT EXISTS (
      SELECT 1 FROM current_entity_lifecycle_events AS ev
      WHERE ev.entity_id = pt.tok
        AND ev.event_kind IN ('merged', 'split', 'deactivated')
        AND ev.related_entity_id IS NOT NULL
    )
),
tier2_promotion_candidates AS (
  SELECT
    rd.superseded_id AS entity_id,
    rd.entity_kind,
    rd.current_id AS target_id
  FROM current_entity_redirects AS rd
  WHERE rd.reason = 'tier2_promotion'
    AND rd.superseded_id IS NOT NULL
    AND rd.current_id IS NOT NULL
    AND rd.superseded_id <> rd.current_id
    AND (
      (
        rd.entity_kind = 'organization'
        AND regexp_full_match(rd.superseded_id, '^ref_org:[0-9a-f]{16}$')
        AND regexp_full_match(rd.current_id, '^org:[0-9a-f]{16}$')
      ) OR (
        rd.entity_kind = 'person'
        AND regexp_full_match(rd.superseded_id, '^ref_person:[0-9a-f]{16}$')
        AND regexp_full_match(rd.current_id, '^person:[0-9a-f]{16}$')
      )
    )
),
tier2_promotion_unique AS (
  SELECT
    c.entity_id,
    c.entity_kind,
    c.target_id
  FROM tier2_promotion_candidates AS c
  WHERE NOT EXISTS (
    SELECT 1
    FROM current_entity_redirects AS rd
    WHERE rd.superseded_id = c.entity_id
      AND (
        rd.current_id IS DISTINCT FROM c.target_id
        OR rd.reason IS DISTINCT FROM 'tier2_promotion'
        OR rd.entity_kind IS DISTINCT FROM c.entity_kind
      )
  )
),
verified_tier2_promotions AS (
  SELECT DISTINCT
    u.entity_id,
    u.entity_kind,
    u.target_id
  FROM tier2_promotion_unique AS u
  JOIN prior_spine AS p
    ON p.entity_id = u.entity_id
   AND p.entity_kind = u.entity_kind
  JOIN current_spine AS t
    ON t.entity_id = u.target_id
   AND t.entity_kind = u.entity_kind
  WHERE t.in_member_table
    AND t.in_resolution_table
    AND t.status IN ('active', 'inactive')
    AND t.current_entity_id = t.entity_id
    AND (
      p.current_entity_id = p.entity_id
      OR p.current_entity_id = u.target_id
    )
),
classified AS (
  SELECT
    p.entity_id,
    CASE
      WHEN c.entity_id IS NULL
        OR (p.in_member_table AND NOT c.in_member_table)
        OR (p.in_resolution_table AND NOT c.in_resolution_table)
        OR (
          p.current_entity_id IS NOT NULL
          AND c.current_entity_id IS NULL
          AND COALESCE(c.status, '') <> 'split'
          AND c.current_successor_entity_ids IS NULL
          AND c.successor_entity_ids IS NULL
        )
      THEN
        CASE
          WHEN EXISTS (
            SELECT 1 FROM verified_tier2_promotions AS vp
            WHERE vp.entity_id = p.entity_id
          ) AND (
            c.entity_id IS NULL
            OR (
              c.in_resolution_table
              AND COALESCE(c.status, '') <> 'split'
              AND c.successor_entity_ids IS NULL
              AND c.current_successor_entity_ids IS NULL
              AND EXISTS (
                SELECT 1 FROM verified_tier2_promotions AS vp
                WHERE vp.entity_id = p.entity_id
                  AND vp.target_id = c.current_entity_id
              )
            )
          )
          THEN 'accounted_promotion'
          WHEN EXISTS (
            SELECT 1 FROM current_entity_redirects AS rd
            WHERE rd.superseded_id = p.entity_id
              AND rd.reason IN ('merged', 'duplicate', 'rekinded')
          ) AND NOT EXISTS (
            SELECT 1 FROM current_entity_redirects AS rd_bad
            WHERE rd_bad.superseded_id = p.entity_id
              AND (rd_bad.reason IS NULL OR rd_bad.reason NOT IN ('merged', 'duplicate', 'rekinded'))
          ) OR EXISTS (
            SELECT 1 FROM current_entity_lifecycle_events AS ev
            WHERE ev.entity_id = p.entity_id
              AND ev.event_kind IN ('merged', 'split', 'duplicate', 'withdrawn', 'deactivated', 'rekinded')
          )
          THEN 'caused_vanished'
          ELSE 'unexplained_vanished'
        END

      WHEN (
        p.current_entity_id IS NOT NULL
        AND c.current_entity_id IS NOT NULL
        AND c.current_entity_id <> p.current_entity_id
      ) OR (
        p.current_entity_id IS NULL
        AND c.current_entity_id IS NOT NULL
      )
      THEN
        CASE
          WHEN COALESCE(c.status, '') <> 'split'
            AND c.successor_entity_ids IS NULL
            AND c.current_successor_entity_ids IS NULL
            AND EXISTS (
              SELECT 1 FROM verified_tier2_promotions AS vp
              WHERE vp.entity_id = p.entity_id
                AND vp.target_id = c.current_entity_id
            )
          THEN 'accounted_promotion'
          WHEN c.current_entity_id <> p.entity_id
            AND EXISTS (
              SELECT 1 FROM current_entity_redirects AS rd
              WHERE rd.superseded_id = p.entity_id
                AND rd.current_id = c.current_entity_id
                AND rd.superseded_id <> rd.current_id
                AND rd.reason IN ('merged', 'duplicate', 'rekinded')
            ) AND (
              EXISTS (
                SELECT 1 FROM current_entity_lifecycle_events AS ev
                WHERE ev.entity_id = p.entity_id
                  AND ev.event_kind IN ('merged', 'duplicate', 'rekinded')
                  AND ev.related_entity_id IS NOT NULL
                  AND ev.related_entity_id = c.current_entity_id
              ) OR EXISTS (
                SELECT 1 FROM merge_judgement_pairs AS mp
                WHERE mp.superseded_id = p.entity_id
                  AND mp.target_id = c.current_entity_id
              )
            )
          THEN 'caused_merged'
          ELSE 'unexplained_merged'
        END

      WHEN c.current_successor_entity_ids IS DISTINCT FROM p.current_successor_entity_ids
        OR c.successor_entity_ids IS DISTINCT FROM p.successor_entity_ids
        OR (c.status = 'split' AND p.status IS DISTINCT FROM 'split')
        OR (p.status = 'split' AND c.status IS DISTINCT FROM 'split')
      THEN
        CASE
          WHEN NOT EXISTS (
            SELECT 1 FROM unexplained_wiped_split_entities AS w
            WHERE w.entity_id = p.entity_id
          ) AND NOT EXISTS (
            SELECT 1 FROM unbacked_split_entities AS u
            WHERE u.entity_id = p.entity_id
          ) AND (
            (
              c.status = 'split'
              AND EXISTS (
                SELECT 1 FROM current_entity_lifecycle_events AS ev
                WHERE ev.entity_id = p.entity_id
                  AND ev.event_kind = 'split'
                  AND ev.related_entity_id IS NOT NULL
              )
            ) OR (
              COALESCE(c.status, '') <> 'split'
              AND EXISTS (
                SELECT 1 FROM current_entity_lifecycle_events AS ev
                WHERE ev.entity_id = p.entity_id
                  AND ev.event_kind IN ('split', 'deactivated', 'merged')
                  AND ev.related_entity_id IS NOT NULL
              )
            )
          )
          THEN 'caused_split'
          ELSE 'unexplained_split'
        END

      ELSE 'unchanged'
    END AS churn_category
  FROM prior_spine AS p
  LEFT JOIN current_spine AS c ON c.entity_id = p.entity_id
),
promoted_removed AS (
  SELECT cl.entity_id AS prior_id, vp.target_id
  FROM classified AS cl
  JOIN verified_tier2_promotions AS vp ON vp.entity_id = cl.entity_id
  LEFT JOIN current_spine AS c ON c.entity_id = cl.entity_id
  WHERE cl.churn_category = 'accounted_promotion'
    AND c.entity_id IS NULL
),
promoted_collapsed AS (
  SELECT COALESCE(SUM(
    CASE
      WHEN EXISTS (SELECT 1 FROM prior_spine AS ps WHERE ps.entity_id = grp.target_id)
      THEN grp.cnt
      ELSE grp.cnt - 1
    END
  ), 0) AS n
  FROM (
    SELECT target_id, COUNT(*) AS cnt
    FROM promoted_removed
    GROUP BY target_id
  ) AS grp
)
"""


def spine_churn_classification_sql() -> str:
    """Return SQL that classifies every prior spine entity into its churn category."""
    return (_spine_churn_ctes() + "\nSELECT entity_id, churn_category FROM classified\n").strip()


def spine_churn_guard_sql(max_churn_pct: float = DEFAULT_MAX_SPINE_CHURN_PCT) -> str:
    """Return a zero-counter SQL guard (`guard:spine-churn-brake`) over prior/current spine views.

    Returns 0 when unexplained churn is zero AND caused churn and net spine shrinkage stay within
    `max_churn_pct`; returns > 0 otherwise. Verified Tier-2 promotions (`accounted_promotion`) are
    exempt from unexplained and caused churn counts.
    """
    threshold = resolve_max_spine_churn_pct(max_churn_pct)
    return (
        _spine_churn_ctes()
        + f"""
, counts AS (
  SELECT
    (SELECT COUNT(*) FROM prior_spine) AS prior_n,
    (SELECT COUNT(*) FROM current_spine) AS current_n,
    (SELECT n FROM promoted_collapsed) AS promoted_collapsed_n,
    COUNT(*) FILTER (WHERE churn_category IN ('unexplained_vanished', 'unexplained_merged', 'unexplained_split')) AS unexplained_n,
    COUNT(*) FILTER (WHERE churn_category IN ('caused_vanished', 'caused_merged', 'caused_split')) AS caused_n
  FROM classified
)
SELECT
  unexplained_n
  + CASE
      WHEN prior_n > 0 AND (CAST(caused_n AS DOUBLE) / CAST(prior_n AS DOUBLE)) > CAST({threshold!r} AS DOUBLE)
      THEN caused_n
      ELSE 0
    END
  + CASE
      WHEN prior_n > 0
       AND (prior_n - current_n - promoted_collapsed_n) > 0
       AND (CAST(prior_n - current_n - promoted_collapsed_n AS DOUBLE) / CAST(prior_n AS DOUBLE)) > CAST({threshold!r} AS DOUBLE)
      THEN prior_n - current_n - promoted_collapsed_n
      ELSE 0
    END
  AS violations
FROM counts
"""
    ).strip()


def _resolve_tables_dir(data_dir: Path | str) -> Path:
    root = Path(data_dir)
    tables = root / "tables"
    return tables if tables.is_dir() else root


def _require_parquet(tables_dir: Path, rel: str, label: str) -> Path:
    path = tables_dir / rel
    if not path.is_file():
        raise FileNotFoundError(f"Missing {label} Parquet table for spine churn brake: {path}")
    return path


def _register_release_views(con: duckdb.DuckDBPyConnection, prior_tables: Path, current_tables: Path) -> None:
    required_prior = {
        "prior_people": "linked/people.parquet",
        "prior_organizations": "linked/organizations.parquet",
        "prior_entity_resolution": "answers/entity-resolution.parquet",
    }
    required_current = {
        "current_people": "linked/people.parquet",
        "current_organizations": "linked/organizations.parquet",
        "current_entity_resolution": "answers/entity-resolution.parquet",
        "current_entity_redirects": "linked/entity-redirects.parquet",
        "current_entity_lifecycle_events": "linked/entity-lifecycle-events.parquet",
        "current_entity_judgements": "linked/entity-judgements.parquet",
    }
    for view, rel in required_prior.items():
        path = _require_parquet(prior_tables, rel, f"prior {rel}")
        con.register(view, con.read_parquet(str(path)))
    for view, rel in required_current.items():
        path = _require_parquet(current_tables, rel, f"current {rel}")
        con.register(view, con.read_parquet(str(path)))

    for view, tables_dir in (("prior_entity_identifiers", prior_tables), ("current_entity_identifiers", current_tables)):
        id_path = tables_dir / "linked/entity-identifiers.parquet"
        if id_path.is_file():
            con.register(view, con.read_parquet(str(id_path)))
        else:
            con.register(view, _EMPTY_IDENTIFIERS_SCHEMA.empty_table())


def check_spine_churn(
    prior_data_dir: Path | str,
    current_data_dir: Path | str,
    *,
    max_churn_pct: float | None = None,
    environ: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Compare prior vs candidate release spines via DuckDB and raise `SpineChurnError` on brake trips."""
    threshold = resolve_max_spine_churn_pct(max_churn_pct, environ=environ)
    prior_root = Path(prior_data_dir)
    current_root = Path(current_data_dir)
    prior_tables = _resolve_tables_dir(prior_root)
    current_tables = _resolve_tables_dir(current_root)

    con = duckdb.connect()
    try:
        _register_release_views(con, prior_tables, current_tables)

        counts_sql = (
            _spine_churn_ctes()
            + """
SELECT
  (SELECT COUNT(*) FROM prior_spine) AS prior_spine_count,
  (SELECT COUNT(*) FROM current_spine) AS current_spine_count,
  (SELECT COUNT(*) FROM current_spine AS c LEFT JOIN prior_spine AS p ON p.entity_id = c.entity_id WHERE p.entity_id IS NULL) AS added_count,
  (SELECT n FROM promoted_collapsed) AS promoted_collapsed_count,
  COUNT(*) FILTER (WHERE churn_category = 'unexplained_vanished') AS unexplained_vanished,
  COUNT(*) FILTER (WHERE churn_category = 'unexplained_merged') AS unexplained_merged,
  COUNT(*) FILTER (WHERE churn_category = 'unexplained_split') AS unexplained_split,
  COUNT(*) FILTER (WHERE churn_category = 'caused_vanished') AS caused_vanished,
  COUNT(*) FILTER (WHERE churn_category = 'caused_merged') AS caused_merged,
  COUNT(*) FILTER (WHERE churn_category = 'caused_split') AS caused_split,
  COUNT(*) FILTER (WHERE churn_category = 'accounted_promotion') AS accounted_promotions
FROM classified
"""
        )
        row = con.execute(counts_sql).fetchone()
        assert row is not None
        (
            prior_count,
            current_count,
            added_count,
            promoted_collapsed_count,
            unexplained_vanished,
            unexplained_merged,
            unexplained_split,
            caused_vanished,
            caused_merged,
            caused_split,
            accounted_promotions,
        ) = (int(v) for v in row)

        samples_sql = (
            _spine_churn_ctes()
            + f"""
, ranked AS (
  SELECT
    churn_category,
    entity_id,
    ROW_NUMBER() OVER (PARTITION BY churn_category ORDER BY entity_id) AS rn
  FROM classified
  WHERE churn_category <> 'unchanged'
)
SELECT churn_category, entity_id
FROM ranked
WHERE rn <= {_SAMPLE_LIMIT}
ORDER BY churn_category, entity_id
"""
        )
        samples: dict[str, list[str]] = {
            "unexplained_vanished": [],
            "unexplained_merged": [],
            "unexplained_split": [],
            "caused_vanished": [],
            "caused_merged": [],
            "caused_split": [],
            "accounted_promotion": [],
        }
        for category, entity_id in con.execute(samples_sql).fetchall():
            if category in samples:
                samples[category].append(str(entity_id))
    finally:
        con.close()

    unexplained_total = unexplained_vanished + unexplained_merged + unexplained_split
    caused_total = caused_vanished + caused_merged + caused_split
    total_churn = unexplained_total + caused_total
    shrinkage_count = max(0, prior_count - current_count - promoted_collapsed_count)

    def _ratio(n: int) -> float:
        return (n / prior_count) if prior_count > 0 else 0.0

    unexplained_pct = _ratio(unexplained_total)
    caused_pct = _ratio(caused_total)
    total_churn_pct = _ratio(total_churn)
    shrinkage_pct = _ratio(shrinkage_count)
    accounted_promotion_pct = _ratio(accounted_promotions)

    reasons: list[str] = []
    if unexplained_total > 0:
        offenders = (
            samples["unexplained_vanished"]
            + samples["unexplained_merged"]
            + samples["unexplained_split"]
        )[:_SAMPLE_LIMIT]
        reasons.append(
            f"unexplained spine churn detected ({unexplained_total}/{prior_count} = {unexplained_pct:.2%}: "
            f"vanished={unexplained_vanished}, merged={unexplained_merged}, split={unexplained_split}; "
            f"sample={offenders})"
        )
    if caused_pct > threshold:
        reasons.append(
            f"caused spine churn {caused_total}/{prior_count} ({caused_pct:.2%}) exceeds "
            f"max_spine_churn_pct={threshold:.2%} (vanished={caused_vanished}, merged={caused_merged}, "
            f"split={caused_split}; set {SPINE_CHURN_ENV_VAR} for explicit audited migrations)"
        )
    if shrinkage_pct > threshold:
        reasons.append(
            f"net spine shrinkage {shrinkage_count}/{prior_count} ({shrinkage_pct:.2%}) exceeds "
            f"max_spine_churn_pct={threshold:.2%} (prior={prior_count}, current={current_count}; "
            f"set {SPINE_CHURN_ENV_VAR} for explicit audited migrations)"
        )

    passed = len(reasons) == 0
    report: dict[str, Any] = {
        "guard": SPINE_CHURN_GUARD_NAME,
        "ok": passed,
        "passed": passed,
        "status": "passed" if passed else "failed",
        "priorDataDir": str(prior_root),
        "currentDataDir": str(current_root),
        "maxSpineChurnPct": threshold,
        "priorSpineCount": prior_count,
        "currentSpineCount": current_count,
        "addedCount": added_count,
        "spineShrinkageCount": shrinkage_count,
        "spineShrinkagePct": shrinkage_pct,
        "unexplainedVanishedCount": unexplained_vanished,
        "unexplainedMergedCount": unexplained_merged,
        "unexplainedSplitCount": unexplained_split,
        "unexplainedChurnCount": unexplained_total,
        "unexplainedChurnPct": unexplained_pct,
        "causedVanishedCount": caused_vanished,
        "causedMergedCount": caused_merged,
        "causedSplitCount": caused_split,
        "causedChurnCount": caused_total,
        "causedChurnPct": caused_pct,
        "accountedPromotionCount": accounted_promotions,
        "accountedPromotionPct": accounted_promotion_pct,
        "totalChurnCount": total_churn,
        "totalChurnPct": total_churn_pct,
        "samples": {
            "unexplainedVanished": samples["unexplained_vanished"],
            "unexplainedMerged": samples["unexplained_merged"],
            "unexplainedSplit": samples["unexplained_split"],
            "causedVanished": samples["caused_vanished"],
            "causedMerged": samples["caused_merged"],
            "causedSplit": samples["caused_split"],
            "accountedPromotions": samples["accounted_promotion"],
        },
        "reasons": reasons,
    }
    if not passed:
        raise SpineChurnError(f"{SPINE_CHURN_GUARD_NAME} refused release: {'; '.join(reasons)}", report=report)
    return report
