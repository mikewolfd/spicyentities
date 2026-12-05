-- Standing relationships projected to current entities at $as_of: one row per relationship key whose two
-- endpoints resolve. An identifier resolves when current at $as_of (one redirect hop); a mention key resolves
-- only through a current positive judgement whose other side is such an identifier, in any system. Two hash joins
-- resolve each episode's ends (direct endpoints through the index narrowed to the systems edges name; mentions
-- through the few judgements naming one, looked up in the full index), then two aggregations; no recursion.
WITH edge_systems AS (
  SELECT subject_system AS source_system FROM entity_relationships
  UNION
  SELECT object_system FROM entity_relationships
),
idx AS (
  SELECT i.source_system, i.source_identifier,
    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id
  FROM entity_identifiers AS i
  LEFT JOIN entity_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
  WHERE i.source_system IN (SELECT source_system FROM edge_systems)
    AND (i.valid_from IS NULL OR i.valid_from <= CAST($as_of AS DATE))
    AND (i.valid_through IS NULL OR i.valid_through >= CAST($as_of AS DATE))
),
-- A mention resolves through a current positive judgement whose other side is an identifier current at $as_of
-- (one redirect hop) in ANY system: the judgements naming a mention are few, so they drive the lookup into the
-- full index (a committee or agency target need not be an edge system).
mention_judgement AS (
  SELECT j.right_source_system AS source_system, j.right_source_identifier AS source_identifier,
    j.left_source_system AS other_system, j.left_source_identifier AS other_identifier
  FROM entity_judgements AS j
  WHERE j.retracted_at IS NULL AND j.judgement = 'positive' AND j.right_source_system IN ('org_mention', 'person_mention')
  UNION ALL
  SELECT j.left_source_system, j.left_source_identifier, j.right_source_system, j.right_source_identifier
  FROM entity_judgements AS j
  WHERE j.retracted_at IS NULL AND j.judgement = 'positive' AND j.left_source_system IN ('org_mention', 'person_mention')
),
-- One row per (mention, entity): two judgements naming two identifiers of one entity must not double its episodes (R4).
mention AS (
  SELECT DISTINCT m.source_system, m.source_identifier,
    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id
  FROM mention_judgement AS m
  JOIN entity_identifiers AS i ON i.source_system = m.other_system AND i.source_identifier = m.other_identifier
  LEFT JOIN entity_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
  WHERE (i.valid_from IS NULL OR i.valid_from <= CAST($as_of AS DATE))
    AND (i.valid_through IS NULL OR i.valid_through >= CAST($as_of AS DATE))
),
endpoint AS (
  SELECT source_system, source_identifier, entity_id FROM idx
  UNION ALL
  SELECT source_system, source_identifier, entity_id FROM mention
),
-- Resolve each episode's endpoints first (all episodes of a key share them), so only resolvable edges aggregate.
resolved AS (
  SELECT e.*, s.entity_id AS subject_entity_id, o.entity_id AS object_entity_id
  FROM entity_relationships AS e
  JOIN endpoint AS s ON s.source_system = e.subject_system AND s.source_identifier = e.subject_identifier
  JOIN endpoint AS o ON o.source_system = e.object_system AND o.source_identifier = e.object_identifier
),
-- One row per (key, asserter): its span, whether as_of falls in an episode, and its episodes.
per_asserter AS (
  SELECT relationship_key, asserted_by,
    MIN(relationship_type) AS relationship_type,
    MIN(subject_kind) AS subject_kind, MIN(subject_system) AS subject_system,
    MIN(subject_identifier) AS subject_identifier, MIN(subject_entity_id) AS subject_entity_id,
    MIN(object_kind) AS object_kind, MIN(object_system) AS object_system,
    MIN(object_identifier) AS object_identifier, MIN(object_entity_id) AS object_entity_id,
    MIN(valid_from) AS span_from,
    MAX(COALESCE(valid_through, DATE '9999-12-31')) AS span_through,
    MAX(CASE WHEN valid_from <= CAST($as_of AS DATE)
              AND (valid_through IS NULL OR valid_through >= CAST($as_of AS DATE)) THEN 1 ELSE 0 END) AS current_flag,
    -- Owner rule E5 (R12): a standing role whose source states no end (SEC Forms 3/4/5) stays current for ten
    -- years past its last-seen filing; such keys say so (assumed_open). The asserter list is guards.OPEN_ENDED_ROLES.
    MAX(CASE WHEN asserted_by IN ('sec:forms345') AND valid_from <= CAST($as_of AS DATE)
              AND COALESCE(last_observed_on, valid_through) >= CAST($as_of AS DATE) - INTERVAL '10 years'
             THEN 1 ELSE 0 END) AS assumed_flag,
    COUNT(*) AS episodes,
    MAX(role_detail) AS role_detail,
    MIN(audience) AS edge_audience
  FROM resolved
  GROUP BY relationship_key, asserted_by
),
per_key AS (
  SELECT relationship_key,
    MIN(relationship_type) AS relationship_type,
    MIN(subject_kind) AS subject_kind, MIN(subject_system) AS subject_system,
    MIN(subject_identifier) AS subject_identifier, MIN(subject_entity_id) AS subject_entity_id,
    MIN(object_kind) AS object_kind, MIN(object_system) AS object_system,
    MIN(object_identifier) AS object_identifier, MIN(object_entity_id) AS object_entity_id,
    MAX(role_detail) AS role_detail,
    MIN(span_from) AS valid_from,
    CASE WHEN MAX(span_through) < DATE '9999-12-31' THEN MAX(span_through) END AS valid_through,
    MAX(current_flag) = 1 OR MAX(assumed_flag) = 1 AS is_current,
    MAX(current_flag) = 0 AND MAX(assumed_flag) = 1 AS assumed_open,
    array_to_string(array_sort(array_agg(asserted_by)), '; ') AS asserted_by,
    SUM(episodes) AS episode_count,
    COUNT(*) > 1 AND (MIN(span_from) <> MAX(span_from) OR MIN(span_through) <> MAX(span_through)) AS conflict,
    MIN(edge_audience) AS edge_audience
  FROM per_asserter
  GROUP BY relationship_key
),
aud AS (
  SELECT person_id AS entity_id, audience FROM people
  UNION ALL
  SELECT org_id AS entity_id, audience FROM organizations
)
SELECT
  k.relationship_key,
  CAST($as_of AS DATE) AS as_of,
  k.relationship_type,
  k.subject_kind,
  k.subject_system,
  k.subject_identifier,
  k.subject_entity_id,
  k.object_kind,
  k.object_system,
  k.object_identifier,
  k.object_entity_id,
  k.role_detail,
  k.valid_from,
  k.valid_through,
  k.is_current,
  k.assumed_open,
  k.asserted_by,
  k.episode_count,
  k.conflict,
  CASE WHEN k.edge_audience = 'publishable' AND sa.audience = 'publishable' AND oa.audience = 'publishable'
       THEN 'publishable' ELSE 'internal_evidence_only' END AS audience
FROM per_key AS k
LEFT JOIN aud AS sa ON sa.entity_id = k.subject_entity_id
LEFT JOIN aud AS oa ON oa.entity_id = k.object_entity_id
