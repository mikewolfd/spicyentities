-- Every issued entity ID and how it answers at $as_of: current entities as themselves,
-- merged and duplicate IDs through their one-hop redirect, split and withdrawn IDs with
-- no current entity (split IDs list their successors from lifecycle events), and who it is
-- today: the current entities reached by walking its dated succession events.
WITH RECURSIVE unit_changes AS (
  SELECT gov_unit_id, successor_id, event_kind
  FROM government_unit_events
  WHERE effective_on <= CAST($as_of AS DATE)
),
spine AS (
  SELECT person_id AS entity_id, CAST('person' AS VARCHAR) AS entity_kind, status, audience FROM people
  UNION ALL
  SELECT org_id AS entity_id, CAST('organization' AS VARCHAR) AS entity_kind, status, audience FROM organizations
  UNION ALL
  SELECT u.gov_unit_id, 'gov_unit',
    CASE WHEN u.valid_from > CAST($as_of AS DATE) THEN 'withdrawn'
         WHEN c.branches > 1 THEN 'split'
         WHEN c.branches = 1 THEN 'merged'
         WHEN u.valid_through < CAST($as_of AS DATE) THEN 'withdrawn'
         ELSE 'active' END,
    u.audience
  FROM government_units u
  LEFT JOIN (SELECT gov_unit_id, COUNT(DISTINCT successor_id) AS branches
             FROM unit_changes WHERE event_kind <> 'rename' GROUP BY gov_unit_id) c
    ON c.gov_unit_id = u.gov_unit_id
),
successors AS (
  SELECT entity_id, string_agg(related_entity_id, ' ' ORDER BY related_entity_id) AS successor_entity_ids
  FROM (SELECT DISTINCT entity_id, related_entity_id FROM entity_lifecycle_events
        WHERE event_kind = 'split' AND related_entity_id IS NOT NULL
        UNION ALL SELECT DISTINCT gov_unit_id, successor_id FROM unit_changes WHERE event_kind <> 'rename') AS split
  GROUP BY entity_id
),
-- Succession steps in effect at $as_of: merged, split, and a transfer (deactivated) into a named entity.
step AS (
  SELECT DISTINCT entity_id, related_entity_id FROM entity_lifecycle_events
  WHERE event_kind IN ('merged', 'split', 'deactivated') AND related_entity_id IS NOT NULL
    AND effective_on <= CAST($as_of AS DATE)
  UNION ALL
  SELECT DISTINCT gov_unit_id, successor_id FROM unit_changes WHERE event_kind <> 'rename'
),
-- Bounded at 8 hops (the deepest chain is 2). A walk the bound cuts short (or a cycle) lists the entity it stopped at,
-- which still has a step onward, so guard:succession-walk-terminates refuses it instead of losing a branch.
walk(origin, entity_id, hops) AS (
  SELECT entity_id, related_entity_id, 1 FROM step
  UNION ALL
  SELECT walk.origin, step.related_entity_id, walk.hops + 1 FROM walk JOIN step ON step.entity_id = walk.entity_id
  WHERE walk.hops < 8
),
walked AS (
  SELECT origin AS entity_id, string_agg(entity_id, ' ' ORDER BY entity_id) AS current_successor_entity_ids
  FROM (SELECT DISTINCT walk.origin, walk.entity_id FROM walk
        LEFT JOIN (SELECT DISTINCT entity_id FROM step) AS onward ON onward.entity_id = walk.entity_id
        WHERE onward.entity_id IS NULL OR walk.hops = 8) AS ended
  GROUP BY origin
)
SELECT
  s.entity_id,
  s.entity_kind,
  s.status,
  CASE
    WHEN s.status IN ('active', 'inactive') THEN 'current'
    WHEN s.status IN ('merged', 'duplicate', 'rekinded') THEN 'redirected'
    ELSE s.status
  END AS resolution_status,
  CASE
    WHEN s.status IN ('active', 'inactive') THEN s.entity_id
    WHEN s.entity_kind = 'gov_unit' AND s.status = 'merged' THEN w.current_successor_entity_ids
    WHEN s.status IN ('merged', 'duplicate', 'rekinded') THEN r.current_id
  END AS current_entity_id,
  CASE WHEN s.status = 'split' THEN x.successor_entity_ids END AS successor_entity_ids,
  COALESCE(w.current_successor_entity_ids, renamed.gov_unit_id) AS current_successor_entity_ids,
  CASE
    WHEN s.audience = 'publishable' AND (r.superseded_id IS NULL OR r.current_audience = 'publishable')
      THEN 'publishable'
    ELSE 'internal_evidence_only'
  END AS audience,
  CAST($as_of AS DATE) AS as_of
-- walked uses WITH RECURSIVE (unknown cardinality to DataFusion), so place it on the build side of a RIGHT JOIN
-- instead of spine LEFT JOIN walked (which built a 991K-row hash table on spine). All three small lookups (r, x, w)
-- now build tiny (<600-row) hash tables while spine streams past.
FROM walked AS w
RIGHT JOIN (
  spine AS s
  -- Redirect targets are resolved over the (small) redirect table, never by a second pass over the spine.
  LEFT JOIN (
    SELECT d.superseded_id, d.current_id, c.audience AS current_audience
    FROM entity_redirects AS d LEFT JOIN spine AS c ON c.entity_id = d.current_id
  ) AS r ON r.superseded_id = s.entity_id
  LEFT JOIN (SELECT DISTINCT gov_unit_id FROM unit_changes WHERE event_kind='rename') AS renamed
    ON renamed.gov_unit_id = s.entity_id
  LEFT JOIN successors AS x ON x.entity_id = s.entity_id
) ON w.entity_id = s.entity_id
