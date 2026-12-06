-- Every issued entity ID and how it answers at $as_of: current entities as themselves,
-- merged and duplicate IDs through their one-hop redirect, split and withdrawn IDs with
-- no current entity (split IDs list their successors from lifecycle events).
WITH spine AS (
  SELECT person_id AS entity_id, CAST('person' AS VARCHAR) AS entity_kind, status, audience FROM people
  UNION ALL
  SELECT org_id AS entity_id, CAST('organization' AS VARCHAR) AS entity_kind, status, audience FROM organizations
),
successors AS (
  SELECT entity_id, string_agg(related_entity_id, ' ' ORDER BY related_entity_id) AS successor_entity_ids
  FROM (SELECT DISTINCT entity_id, related_entity_id FROM entity_lifecycle_events
        WHERE event_kind = 'split' AND related_entity_id IS NOT NULL) AS split
  GROUP BY entity_id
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
    WHEN s.status IN ('merged', 'duplicate', 'rekinded') THEN r.current_id
  END AS current_entity_id,
  CASE WHEN s.status = 'split' THEN x.successor_entity_ids END AS successor_entity_ids,
  COALESCE(r.current_audience, s.audience) AS audience,
  CAST($as_of AS DATE) AS as_of
FROM spine AS s
-- Redirect targets are resolved over the (small) redirect table, never by a second pass over the spine.
LEFT JOIN (
  SELECT d.superseded_id, d.current_id, c.audience AS current_audience
  FROM entity_redirects AS d LEFT JOIN spine AS c ON c.entity_id = d.current_id
) AS r ON r.superseded_id = s.entity_id
LEFT JOIN successors AS x ON x.entity_id = s.entity_id
