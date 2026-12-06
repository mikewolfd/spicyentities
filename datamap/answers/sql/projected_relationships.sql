-- Standing relationships projected to current entities at $as_of: one row per relationship key whose two
-- endpoints resolve. An identifier resolves when current at $as_of (one redirect hop); a mention key resolves
-- only through a current positive judgement whose other side is such an identifier, in any system. One hash join
-- resolves both ends of every episode (direct endpoints through the index narrowed to the identifiers edges name;
-- mentions through the few judgements naming one, looked up in the full index), then aggregations; no recursion.
WITH endpoint_keys AS (
  SELECT subject_system AS source_system, subject_identifier AS source_identifier FROM entity_relationships
  UNION
  SELECT object_system, object_identifier FROM entity_relationships
),
-- The index narrowed to the identifiers edges name (RL5 put the whole sam scheme on edges: narrowing by system
-- alone hashed ~0.8M UEIs and exhausted the 512 MB pool).
idx AS (
  SELECT i.source_system, i.source_identifier,
    COALESCE(r.current_id, COALESCE(i.person_id, i.org_id)) AS entity_id
  FROM endpoint_keys AS k
  JOIN entity_identifiers AS i ON i.source_system = k.source_system AND i.source_identifier = k.source_identifier
  LEFT JOIN entity_redirects AS r ON r.superseded_id = COALESCE(i.person_id, i.org_id)
  WHERE (i.valid_from IS NULL OR i.valid_from <= CAST($as_of AS DATE))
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
-- Since RL5 the per-side MIN in `paired` already collapses a duplicate (mention, entity) row, so this DISTINCT is
-- defense-in-depth behind the MIN pairing (F8): kept so the CTE states its own grain, and so a later pairing that
-- drops the MIN cannot reintroduce the double count.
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
-- Resolve each episode's endpoints first, so only resolvable edges aggregate. Both ends go through ONE join against
-- ONE copy of endpoint and pair back by relationship_id (the primary key): joining endpoint once per side inlined it
-- twice (two key aggregates, two identifier hash tables), peaked at ~470 MB of the 512 MB pool, and the spill that
-- followed hung DocSpec until the job timeout in ~1 of 6 RL5 builds. One copy peaks at ~350 MB; same rows.
ends AS (
  SELECT relationship_id, 0 AS side, subject_system AS source_system, subject_identifier AS source_identifier
  FROM entity_relationships
  UNION ALL
  SELECT relationship_id, 1, object_system, object_identifier FROM entity_relationships
),
paired AS (
  SELECT n.relationship_id,
    MIN(CASE WHEN n.side = 0 THEN p.entity_id END) AS subject_entity_id,
    MIN(CASE WHEN n.side = 1 THEN p.entity_id END) AS object_entity_id
  FROM ends AS n
  JOIN endpoint AS p ON p.source_system = n.source_system AND p.source_identifier = n.source_identifier
  GROUP BY n.relationship_id
),
resolved AS (
  SELECT e.*, pr.subject_entity_id, pr.object_entity_id
  FROM paired AS pr
  JOIN entity_relationships AS e ON e.relationship_id = pr.relationship_id
  WHERE pr.subject_entity_id IS NOT NULL AND pr.object_entity_id IS NOT NULL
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
    -- years past its most recent filing on or before $as_of; such keys say so (assumed_open). The asserter list is
    -- guards.OPEN_ENDED_ROLES. A filing after $as_of is not yet seen (F4), and an earlier filing still qualifies
    -- when a later one falls after $as_of (G4). Over a role's filings that is "first filing <= $as_of <= last
    -- filing + 10 years" exactly when no two consecutive filings lie more than 10 years apart, which the landing
    -- verifies against the per-filing bundle (relationships.open_window_refusal) before any edge lands.
    -- A role the filer states is over (guards.CLOSED_ROLE_TYPES, E3 section 5) is never assumed open.
    MAX(CASE WHEN asserted_by IN ('sec:forms345') AND relationship_type NOT IN ('former_insider_role_of')
              AND valid_from <= CAST($as_of AS DATE)
              AND COALESCE(first_observed_on, valid_from) <= CAST($as_of AS DATE)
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
-- E3 section 3 (owner rulings 2026-12-05): one asserter is preferred for what is current, per type. USAspending's
-- recipient profile names a child's current ultimate parent whenever it names one; the candidate's own Form 2
-- (fec:candidate-master) names the current principal campaign committee. A key of that type and subject the preferred
-- asserter does not assert is then not current (nor assumed open); it stays as dated history.
-- Read from the edges themselves (a few thousand rows), never a second pass over the aggregated keys.
preferred AS (
  SELECT DISTINCT relationship_type, subject_system, subject_identifier FROM entity_relationships
  WHERE (relationship_type = 'ultimate_parent' AND asserted_by = 'usaspending:recipient-profile')
     OR (relationship_type = 'principal_campaign_committee' AND asserted_by = 'fec:candidate-master'
         AND valid_from <= CAST($as_of AS DATE)
         AND (valid_through IS NULL OR valid_through >= CAST($as_of AS DATE)))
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
  k.is_current AND pf.subject_identifier IS NULL AS is_current,
  k.assumed_open AND pf.subject_identifier IS NULL AS assumed_open,
  k.asserted_by,
  k.episode_count,
  k.conflict,
  CASE WHEN k.edge_audience = 'publishable' AND sa.audience = 'publishable' AND oa.audience = 'publishable'
       THEN 'publishable' ELSE 'internal_evidence_only' END AS audience
FROM per_key AS k
LEFT JOIN aud AS sa ON sa.entity_id = k.subject_entity_id
LEFT JOIN aud AS oa ON oa.entity_id = k.object_entity_id
LEFT JOIN preferred AS pf ON pf.relationship_type = k.relationship_type
  AND pf.subject_system = k.subject_system AND pf.subject_identifier = k.subject_identifier
  AND NOT (k.relationship_type = 'ultimate_parent' AND k.asserted_by LIKE '%usaspending:recipient-profile%')
  AND NOT (k.relationship_type = 'principal_campaign_committee' AND k.asserted_by LIKE '%fec:candidate-master%')
-- E3 section 2, rule B: a committee naming itself as its connected organization carries no information, so once its
-- mention resolves (another committee named the same organization) that self-reference projects no edge.
WHERE NOT (k.relationship_type = 'connected_organization' AND k.subject_entity_id = k.object_entity_id)
