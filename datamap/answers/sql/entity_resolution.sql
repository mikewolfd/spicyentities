-- Every issued entity ID and the entity that answers for it: itself when current, its one-hop redirect otherwise.
WITH spine AS (
  SELECT person_id AS entity_id, CAST('person' AS VARCHAR) AS entity_kind, status, audience FROM people
  UNION ALL
  SELECT org_id AS entity_id, CAST('organization' AS VARCHAR) AS entity_kind, status, audience FROM organizations
)
SELECT
  s.entity_id,
  s.entity_kind,
  s.status,
  COALESCE(r.current_id, s.entity_id) AS current_entity_id,
  COALESCE(c.audience, s.audience) AS audience
FROM spine AS s
LEFT JOIN entity_redirects AS r ON r.superseded_id = s.entity_id
LEFT JOIN spine AS c ON c.entity_id = r.current_id
